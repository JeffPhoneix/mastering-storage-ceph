// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_BLK_KERNELDEVICE_H
#define CEPH_BLK_KERNELDEVICE_H

#include <atomic>

#include "include/types.h"
#include "include/interval_set.h"
#include "common/config_obs.h"
#include "common/Thread.h"
#include "include/utime.h"

#include "aio/aio.h"
#include "BlockDevice.h"
#include "extblkdev/ExtBlkDevPlugin.h"

// 单次异步写的字节上限按页向下对齐，超长写据此切片。
#define RW_IO_MAX (INT_MAX & CEPH_PAGE_MASK)

enum {
  l_blk_kernel_device_first = 1000,
  l_blk_kernel_device_discard_op,
  l_blk_kernel_discard_threads,
  l_blk_kernel_device_last,
};

// 将块设备接口接到内核文件描述符，同时接收排序与丢弃配置变更。
class KernelDevice : public BlockDevice,
                     public md_config_obs_t {
protected:
  // 保存打开时使用的路径，正常关闭后清空。
  std::string path;
private:
  // 两组描述符分别走直接访问和页缓存，组内按写入寿命提示索引。
  std::vector<int> fd_directs, fd_buffereds;
  // 内核设置提示失败后统一退回未指定寿命的槽位。
  bool enable_wrt = true;
  // 分别记录是否启用异步队列和直接访问，异步写还受单次缓冲选项限制。
  bool aio, dio;

  // 首次识别成功后复用插件引用，关闭设备时释放。
  ExtBlkDevInterfaceRef ebd_impl;  // structure for retrieving compression state from extended block device

  // 保存整盘的内核名称，未能解析时可为空。
  std::string devname;  ///< kernel dev name (/sys/block/$devname), if any

  ceph::mutex debug_lock = ceph::make_mutex("KernelDevice::debug_lock");
  interval_set<uint64_t> debug_inflight;

  // 完成线程通知上层前置位，同步写成功也置位，由刷盘者原子清除。
  std::atomic<bool> io_since_flush = {false};
  // 自动模式在提交时结合设备是否旋转决定要不要按偏移排序。
  enum class sort_io_t : uint8_t { AUTO, ON, OFF };
  // 配置观察者发布新模式，每批提交只取一次快照。
  std::atomic<sort_io_t> sort_io_mode = {sort_io_t::AUTO};  ///< bdev_sort_io
  // 串行化检查标志到同步返回的全程，防止后来的刷盘者过早返回。
  ceph::mutex flush_mutex = ceph::make_mutex("KernelDevice::flush_mutex");

  // 每台设备独占一个异步后端，打开时传入直接访问描述符。
  std::unique_ptr<io_queue_t> io_queue;
  // 工作线程逐批通知上层归还区间，独立于普通读写完成回调。
  aio_callback_t discard_callback;
  // 回调第一参数指向创建者，第二参数由工作线程临时提供。
  void *discard_callback_priv;
  // 关闭路径发出退出请求，完成线程在轮询边界检查。
  bool aio_stop;
  // 排空者睡眠前置位，工作线程发现队列为空时据此广播。
  bool need_notify = false;
  std::unique_ptr<PerfCounters> logger;

  // 保护线程列表、停止请求、待领区间和在处理批次数。
  ceph::mutex discard_lock = ceph::make_mutex("KernelDevice::discard_lock");
  // 工作线程等新区间或退出信号，排空者等共享队列和在途批次都清空。
  ceph::condition_variable discard_cond;
  // 已领走且尚未结束回调的批次数，多个线程可各持一批。
  int discard_running = 0;
  // 尚未被线程领取的设备字节区间，邻接区间可合并。
  interval_set<uint64_t> discard_queued;

  // 每台设备用一个完成线程收割结果并通知对应上下文。
  struct AioCompletionThread : public Thread {
    // 借用所属设备，设备关闭时先等待本线程退出。
    KernelDevice *bdev;
    // 构造只绑定设备，待后端初始化成功才启动线程。
    explicit AioCompletionThread(KernelDevice *b) : bdev(b) {}
    // 线程入口将整个轮询周期交给设备实现。
    void *entry() override {
      bdev->_aio_thread();
      return NULL;
    }
  } aio_thread;

  // 每个丢弃线程独立领一批区间，在共享锁外访问设备。
  struct DiscardThread : public Thread {
    // 借用提供队列、描述符和回调的设备。
    KernelDevice *bdev;
    // 缩容时在丢弃锁内标记，若无人接手仍须处理队列余量。
    bool stop = false;
    // 新线程从所属设备取得共享队列。
    explicit DiscardThread(KernelDevice *b) : bdev(b) {
    }
    // 传入自身以区分单线程退出与整个线程池停止。
    void *entry() override {
      bdev->_discard_thread(this);
      return NULL;
    }
  };
  // 记录仍可接收工作的线程，移出的对象由缩容路径等待并删除。
  std::vector<DiscardThread*> discard_threads;

  std::atomic_int injecting_crash;

  // 派生类在容量和设备属性就绪后补充初始化，可返回负值阻止启动。
  virtual int _post_open() { return 0; }  // hook for child implementations
  // 后台线程停止而描述符仍可用时执行派生类清理。
  virtual void  _pre_close() { }  // hook for child implementations

  // 按上下文汇总完成结果，最后一项负责回调或唤醒。
  void _aio_thread();
  // 领取区间、执行丢弃并把处理过的批次交还上层。
  void _discard_thread(DiscardThread* thr);
  // 只有接收整组区间进入共享队列才返回真。
  bool _queue_discard(interval_set<uint64_t> &to_release);
  // 按设备字节范围发出丢弃请求，分片时遇到错误即停。
  int _discard(uint64_t offset, uint64_t len);

  // 初始化所选队列并启动完成线程，失败时向打开路径返回错误。
  int _aio_start();
  // 用首块读取唤醒轮询者，等待退出后关闭队列。
  void _aio_stop();
  // 在配置锁内将字符串转换为提交路径所读的原子模式。
  void _update_sort_io(const ConfigProxy& conf);

  // 按能力和配置增减线程，显式停止时目标数强制为零。
  void _discard_update_threads(bool discard_stop = false);
  // 请求所有丢弃线程退出并等待其结束。
  void _discard_stop();
  // 取锁查看当前是否还有登记在册的丢弃线程。
  bool _discard_started();

  void _aio_log_start(IOContext *ioc, uint64_t offset, uint64_t length);
  void _aio_log_finish(IOContext *ioc, uint64_t offset, uint64_t length);

  // 循环写完向量中的字节，成功后标记设备需要刷盘。
  int _sync_write(uint64_t off, ceph::buffer::list& bl, bool buffered, int write_hint);

  // 在默认直接访问描述符上尝试整文件写锁，忙时按配置重试。
  int _lock();

  // 读出覆盖目标的完整块，仅向调用者复制请求的字节。
  int direct_read_unaligned(uint64_t off, uint64_t len, char *buf);

  // stalled aio debugging
  aio_list_t debug_queue;
  ceph::mutex debug_queue_lock = ceph::make_mutex("KernelDevice::debug_queue_lock");
  aio_t *debug_oldest = nullptr;
  utime_t debug_stall_since;
  void debug_aio_link(aio_t& aio);
  void debug_aio_unlink(aio_t& aio);

  // 先确定寿命提示是否可用，再按缓冲方式选择描述符。
  int choose_fd(bool buffered, int write_hint) const;

  // 为读取分配对齐内存，命中预留大页时在上下文中禁止缓存。
  ceph::unique_leakable_ptr<buffer::raw> create_custom_aligned(size_t len, IOContext* ioc) const;

public:
  // 分别接收普通完成和丢弃回调及其私有参数，设备标签用于区分计数器。
  KernelDevice(CephContext* cct, aio_callback_t cb, void *cbpriv, aio_callback_t d_cb,
    void *d_cbpriv, const char* dev_name = "");
  // 注销配置观察者，已打开的设备需由调用方先关闭。
  ~KernelDevice();

  // 提交当前上下文的待发链表，完成由回调或等待路径确认。
  void aio_submit(IOContext *ioc) override;
  // 等待排队区间和工作线程已领取的批次全部处理完。
  void discard_drain() override;
  // 与调用方交换尚未领取的区间，不影响工作线程的本地批次。
  void swap_discard_queued(interval_set<uint64_t>& other) override;
  int collect_metadata(const std::string& prefix, std::map<std::string,std::string> *pm) const override;
  // 取打开时解析的整盘名，缺失时保持输出参数不变。
  int get_devname(std::string *s) const override {
    // 无名称时用错误码区分查询失败和有效名称。
    if (devname.empty()) {
      return -ENOENT;
    }
    *s = devname;
    return 0;
  }
  // 将整盘下的原始设备加入集合，名称未知时不追加。
  int get_devices(std::set<std::string> *ls) const override;
  // 重新查询容量并向下对齐到配置块大小，单位为字节。
  int refresh_size() override;

  // 通过已绑定插件查询物理用量，未绑定时返回负的 ENOENT。
  int get_ebd_state(ExtBlkDevState &state) const override;
  // 尝试识别扩展设备并输出插件标识，成功后的引用可复用。
  int detect_ebd(std::string& id) override;

  // 按整块同步读取，成功才将数据追加到输出链表。
  int read(uint64_t off, uint64_t len, ceph::buffer::list *pbl,
	   IOContext *ioc,
	   bool buffered) override;
  // 准备直接读取并共享输出缓冲，异步路径须提交并等待后才能使用内容。
  int aio_read(uint64_t off, uint64_t len, ceph::buffer::list *pbl,
	       IOContext *ioc) override;
  // 向调用者内存读取任意有效字节范围，必要时内部对齐。
  int read_random(uint64_t off, uint64_t len, char *buf, bool buffered) override;

  // 同步写入整块范围，写完仍需由调用者按持久性要求刷盘。
  int write(uint64_t off, ceph::buffer::list& bl, bool buffered, int write_hint = WRITE_LIFE_NOT_SET) override;
  // 直接异步写可接管输入缓冲，缓冲写则在当前线程执行。
  int aio_write(uint64_t off, ceph::buffer::list& bl,
		IOContext *ioc,
		bool buffered,
		int write_hint = WRITE_LIFE_NOT_SET) override;
  // 对已观察到的完成执行数据同步，不代替等待在途请求。
  int flush() override;

  // 真表示回调接手区间释放，强制选项仅绕过配置开关。
  bool try_discard(interval_set<uint64_t> &to_release,
                   bool async = true,
                   bool force = false) override;

  void collect_alerts(osd_alert_list_t& alerts, const std::string& device_name) override;

  // for managing buffered readers/writers
  // 对块对齐范围建议内核丢弃页缓存，不改变分配器的空间归属。
  int invalidate_cache(uint64_t off, uint64_t len) override;
  // 打开两组描述符，探测容量和能力后启动后台处理。
  int open(const std::string& path) override;
  // 停止后台线程再关闭全部描述符，调用方须先结束业务提交。
  void close() override;

  // config observer bits
  // 声明支持在线变更的丢弃和排序配置键。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 根据变更集合独立调整线程数和后续批次的排序模式。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override;
};

#endif
