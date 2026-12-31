// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
  *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_BLK_BLOCKDEVICE_H
#define CEPH_BLK_BLOCKDEVICE_H

#include <atomic>
#include <condition_variable>
#include <list>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <vector>
#include <queue>

#include "acconfig.h"
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"
#include "extblkdev/ExtBlkDevInterface.h"
#include "osd/osd_types.h"

#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
#include "aio/aio.h"
#endif
#include "include/ceph_assert.h"
#include "include/buffer.h"
#include "include/interval_set.h"
// 自动探测用此标记匹配符号链接目标的文件名开头。
#define SPDK_PREFIX "spdk:"

// 写入寿命提示在 Linux 上区分文件描述符，其他平台的提示都映射到同一个槽位。
#if defined(__linux__)
#if !defined(F_SET_FILE_RW_HINT)
#define F_LINUX_SPECIFIC_BASE 1024
#define F_SET_FILE_RW_HINT         (F_LINUX_SPECIFIC_BASE + 14)
#endif
// These values match Linux definition
// https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/include/uapi/linux/fcntl.h#n56
#define  WRITE_LIFE_NOT_SET  	0 	// No hint information set
#define  WRITE_LIFE_NONE  	1       // No hints about write life time
#define  WRITE_LIFE_SHORT  	2       // Data written has a short life time
#define  WRITE_LIFE_MEDIUM  	3    	// Data written has a medium life time
#define  WRITE_LIFE_LONG  	4       // Data written has a long life time
#define  WRITE_LIFE_EXTREME  	5     	// Data written has an extremely long life time
#define  WRITE_LIFE_MAX  	6
#else
// On systems don't have WRITE_LIFE_* only use one FD 
// And all files are created equal
#define  WRITE_LIFE_NOT_SET  	0 	// No hint information set
#define  WRITE_LIFE_NONE  	0       // No hints about write life time
#define  WRITE_LIFE_SHORT  	0       // Data written has a short life time
#define  WRITE_LIFE_MEDIUM  	0    	// Data written has a medium life time
#define  WRITE_LIFE_LONG  	0       // Data written has a long life time
#define  WRITE_LIFE_EXTREME  	0    	// Data written has an extremely long life time
#define  WRITE_LIFE_MAX  	1
#endif

// 区分请求是否经由系统缓冲路径，与 BlueStore 自身的读缓存策略分开。
enum struct blk_access_mode_t {
  // 请求直接访问设备。
  DIRECT,
  // 允许使用系统页缓存。
  BUFFERED
};
// 将调用方的 buffered 开关映射到对应访问模式。
blk_access_mode_t buffermode(bool buffered);
std::ostream& operator<<(std::ostream& os, const blk_access_mode_t buffered);

// 同一上下文汇集一批请求，调用方须保持它存活到完成通知或等待结束。
/// track in-flight io
struct IOContext {
  // 同一批读请求共用缓存决策标志。
  enum {
    // 内核读命中预分配大页池时置位，避免上层缓存长期占住池中缓冲区。
    FLAG_DONT_CACHE = 1
  };

private:
  // 保护等待端检查在途数到睡眠的过程，不负责串行化请求提交。
  ceph::mutex lock = ceph::make_mutex("IOContext::lock");
  // 由等待模式下最后一个完成的请求通知所有等待者。
  ceph::condition_variable cond;
  // 初值表示未记录错误，允许上报的异步读错误由完成端写入。
  int r = 0;

public:
  // 借用调用方的 Ceph 上下文供本批请求使用。
  CephContext* cct;
  // 非空时作为完成回调的第二个参数，空指针选择条件变量通知。
  void *priv;
  // SPDK 用首尾指针串接待提交任务，另按分配和归还的缓冲段数更新 total_nseg。
#ifdef HAVE_SPDK
  void *nvme_task_first = nullptr;
  void *nvme_task_last = nullptr;
  std::atomic_int total_nseg = {0};
#endif

  // 内核提交时把待提交节点移到运行链表，完成后节点仍可保留对数据的引用。
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
  std::list<aio_t> pending_aios;    ///< not yet submitted
  std::list<aio_t> running_aios;    ///< submitting or submitted
#endif
  // 后端准备好但尚未移交执行的请求数，一次写入可能拆成多项。
  std::atomic_int num_pending = {0};
  // 提交端先计入整批请求，完成端逐项扣减，最后一项负责通知。
  std::atomic_int num_running = {0};
  // 开启后内核后端可将预期的设备错误转换为 -EIO 交给上层。
  bool allow_eio;
  // 从零开始累积本批请求的标志，供上层决定是否缓存读结果。
  uint32_t flags = 0;               // FLAG_*

  // 由调用方选择通知方式，默认不把设备错误作为可恢复结果返回。
  explicit IOContext(CephContext* cct, void *p, bool allow_eio = false)
    : cct(cct), priv(p), allow_eio(allow_eio)
    {}

  // no copying
  // 请求描述符会引用原上下文，复制会破坏完成端与计数器的对应关系。
  IOContext(const IOContext& other) = delete;
  // 禁止用另一批请求的状态覆盖当前等待对象。
  IOContext &operator=(const IOContext& other) = delete;

  // 只检查是否还需要提交，返回假时仍可能有请求在执行。
  bool has_pending_aios() {
    return num_pending.load();
  }
  // 在途数归零后可显式释放运行链表持有的缓冲区引用。
  void release_running_aios();
  // priv 为空时在提交后等待完成，写入持久化还需另行刷盘。
  void aio_wait();
  // 提供成本估算所用的数量，内核请求应在提交移走链表前统计。
  uint64_t get_num_ios() const;

  // 等待模式下每完成一项调用一次，回调模式由后端自行扣减计数。
  void try_aio_wake() {
    // 本次完成必须对应一个已计入在途数的请求。
    assert(num_running >= 1);

    // 与等待端在同一把锁下完成扣减和通知，防止等待端错过归零事件。
    std::lock_guard l(lock);
    // 只有扣减前剩一项的完成者才能发出本次归零通知。
    if (num_running.fetch_sub(1) == 1) {

      // we might have some pending IOs submitted after the check
      // as there is no lock protection for aio_submit.
      // Hence we might have false conditional trigger.
      // aio_wait has to handle that hence do not care here.
      // 通知只提示重新检查计数，提交端仍可能在等待者醒来前追加请求。
      cond.notify_all();
    }
  }

  // 完成端在通知上层前写入本批结果，后写的值会覆盖旧值。
  void set_return_value(int _r) {
    r = _r;
  }

  // 等待结束后读取结果，单凭在途数归零无法判断读操作是否成功。
  int get_return_value() const {
    return r;
  }

  // 只要本批设置过禁用缓存标志，BlueStore 就应跳过读缓存填充。
  bool skip_cache() const {
    return flags & FLAG_DONT_CACHE;
  }
};


// 为 BlueStore 和 BlueFS 提供按字节寻址的设备接口，空间分配由上层负责。
class BlockDevice {
public:
  // 设备借用此上下文读取后端选择和运行参数。
  CephContext* cct;
  // 首参是注册时的私有指针，次参按回调种类传请求私有指针或丢弃区间集合。
  typedef void (*aio_callback_t)(void *handle, void *aio);
  virtual void collect_alerts(osd_alert_list_t& alerts, const std::string& device_name);

private:
  // 为延迟回收队列预留的锁，与单批请求的等待锁分开。
  ceph::mutex ioc_reap_lock = ceph::make_mutex("BlockDevice::ioc_reap_lock");
  // 预留存放待回收上下文指针，此处没有自动释放指针所指对象的逻辑。
  std::vector<IOContext*> ioc_reap_queue;
  // 预留的回收计数不参与判断单批请求是否完成。
  std::atomic_int ioc_reap_count = {0};
  // 枚举中只包含当前构建启用的后端和一个无法选择的占位值。
  enum class block_device_t {
    // 探测或名称匹配失败时使用，不能据此创建设备。
    unknown,
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
    aio,
#endif
#if defined(HAVE_SPDK)
    spdk,
#endif
  };
  std::queue <ceph::mono_clock::time_point> stalled_read_event_queue;
  ceph::mutex stalled_read_event_queue_lock = ceph::make_mutex("BlockDevice::stalled_read_event_queue_lock");
  size_t trim_stalled_read_event_queue(mono_clock::time_point cur_time);
  // 未配置类型时根据路径特征和已编入的后端选择实现。
  static block_device_t detect_device_type(const std::string& path);
  // 只解析显式后端名称，无法匹配时返回未知类型。
  static block_device_t device_type_from_name(const std::string& blk_dev_name);
  // 构造选定的实现，未知类型会触发终止而不会自动降级。
  static BlockDevice *create_with_type(block_device_t device_type,
    CephContext* cct, const std::string& path, aio_callback_t cb,
    void *cbpriv, aio_callback_t d_cb, void *d_cbpriv, const char* dev_name);

protected:
  // 以字节保存设备容量，扩容刷新时可原子更新该值。
  std::atomic<uint64_t> size = 0;
  // 以字节表示普通读写的对齐粒度，打开设备前的零值不能参与取模。
  uint64_t block_size = 0;
  // 设备建议的单次 I/O 字节数，零表示尚无建议值。
  uint64_t optimal_io_size = 0;
  // 记录设备丢弃能力，运行配置仍可禁止实际丢弃。
  bool support_discard = false;
  // 未探明介质时按旋转设备处理，供上层选择相应参数。
  bool rotational = true;
  // 默认在打开时要求独占，BlueFS 共享设备时可提前关闭此要求。
  bool lock_exclusive = true;

  // HM-SMR specific properties.  In HM-SMR drives the LBA space is divided into
  // fixed-size zones.  Typically, the first few zones are randomly writable;
  // they form a conventional region of the drive.  The remaining zones must be
  // written sequentially and they must be reset before rewritten.  For example,
  // a 14 TB HGST HSH721414AL drive has 52156 zones each of size is 256 MiB.
  // The zones 0-523 are randomly writable and they form the conventional region
  // of the drive.  The zones 524-52155 are sequential zones.
  // 记录可随机写的常规区域大小，仅在分区式叠瓦设备上查询。
  uint64_t conventional_region_size = 0;
  // 记录顺序写区域的单区大小，普通设备保持零值。
  uint64_t zone_size = 0;
  void add_stalled_read_event();

public:
  // 普通请求批次归零时由后端调用，等待模式可不注册。
  aio_callback_t aio_callback;
  // 原样传回普通完成回调的首参，用来定位发起请求的上层实例。
  void *aio_callback_priv;
  // 只保存上下文和普通回调，设备资源留给具体后端打开。
  BlockDevice(CephContext* cct, aio_callback_t cb, void *cbpriv)
  : cct(cct),
    aio_callback(cb),
    aio_callback_priv(cbpriv)
 {}
  // 允许调用方通过基类指针销毁具体后端对象。
  virtual ~BlockDevice() = default;

  // 返回由调用方管理的未打开设备，普通完成与丢弃完成分别注册回调和私有参数。
  static BlockDevice *create(
    CephContext* cct, const std::string& path, aio_callback_t cb, void *cbpriv, aio_callback_t d_cb,
    void *d_cbpriv, const char* dev_name = "");
  // 上层据此决定是否按 BlueStore 设备标签布局访问介质。
  virtual bool supported_bdev_label() { return true; }
  // 返回当前介质判断，供上层区分机械盘和固态盘策略。
  virtual bool is_rotational() { return rotational; }

  // HM-SMR-specific calls
  // 默认设备不支持主机管理的叠瓦分区操作。
  virtual bool is_smr() const { return false; }
  // 查询单区大小前必须确认后端支持叠瓦分区。
  virtual uint64_t get_zone_size() const {
    ceph_assert(is_smr());
    return zone_size;
  }
  // 仅叠瓦后端能提供允许随机写入的区域大小。
  virtual uint64_t get_conventional_region_size() const {
    ceph_assert(is_smr());
    return conventional_region_size;
  }
  // 重置所有顺序区的实际操作须由支持该能力的后端实现。
  virtual void reset_all_zones() {
    ceph_assert(is_smr());
  }
  // 单区复用前的重置由后端实现，基类只检查设备类型。
  virtual void reset_zone(uint64_t zone) {
    ceph_assert(is_smr());
  }
  // 基类不枚举分区，即便通过类型检查也只返回空集合。
  virtual std::vector<uint64_t> get_zones() {
    ceph_assert(is_smr());
    return std::vector<uint64_t>();
  }

  // 将本批待提交项交给后端，调用方须串行安排同一上下文的入队和提交。
  virtual void aio_submit(IOContext *ioc) = 0;

  // BlueFS 与 BlueStore 共享设备时在打开前调用，避免再次申请独占锁。
  void set_no_exclusive_lock() {
    lock_exclusive = false;
  }
  
  // 返回当前已知的设备字节数，不会主动重新探测容量。
  uint64_t get_size() const { return size; }
  // 扩容时由具体后端重读容量，默认实现返回成功但不修改大小。
  virtual int refresh_size() { return 0; }
  // 返回设备读写对齐字节数，上层分配单元可以更大。
  uint64_t get_block_size() const { return block_size; }
  // 返回建议的请求大小，不能替代强制的块对齐要求。
  uint64_t get_optimal_io_size() const { return optimal_io_size; }
  // 仅报告设备能力，是否异步接管区间要看丢弃调用的返回值。
  bool is_discard_supported() const { return support_discard; }

  // 查询精简配置设备的空间利用状态，缺少扩展实现时返回未找到。
  /// hook to provide utilization of thinly-provisioned device
  virtual int get_ebd_state(ExtBlkDevState &state) const {
    return -ENOENT;
  }
  // 由后端探测扩展设备标识，默认没有可用标识。
  virtual int detect_ebd(std::string& id) {
    return -ENOENT;
  }

  virtual int collect_metadata(const std::string& prefix, std::map<std::string,std::string> *pm) const = 0;

  // 默认无法给出设备名，调用方须检查返回码再使用输出。
  virtual int get_devname(std::string *out) const {
    return -ENOENT;
  }
  // 向现有集合追加可解析的设备名，成功返回也可能没有新增项。
  virtual int get_devices(std::set<std::string> *ls) const {
    std::string s;
    // 只在后端成功填入名称时插入，集合会合并重复名称。
    if (get_devname(&s) == 0) {
      ls->insert(s);
    }
    return 0;
  }
  // 默认不支持查询设备所在的 NUMA 节点。
  virtual int get_numa_node(int *node) const {
    return -EOPNOTSUPP;
  }

  // 同步读取对齐的字节区间到缓冲链，上下文携带错误策略和缓存标志。
  virtual int read(
    uint64_t off,
    uint64_t len,
    ceph::buffer::list *pbl,
    IOContext *ioc,
    bool buffered) = 0;
  // 将指定字节范围读入调用方内存，内核直接读可借助中间缓冲区处理未对齐范围。
  virtual int read_random(
    uint64_t off,
    uint64_t len,
    char *buf,
    bool buffered) = 0;
  // 从指定字节偏移同步写入整条缓冲链，默认不指定数据寿命。
  virtual int write(
    uint64_t off,
    ceph::buffer::list& bl,
    bool buffered,
    int write_hint = WRITE_LIFE_NOT_SET) = 0;

  // 异步读可先把目标缓冲区挂入输出链，调用方须等完成并检查结果后再使用数据。
  virtual int aio_read(
    uint64_t off,
    uint64_t len,
    ceph::buffer::list *pbl,
    IOContext *ioc) = 0;
  // 准备按设备偏移写入的数据，内核缓冲写可能同步完成而没有待提交项。
  virtual int aio_write(
    uint64_t off,
    ceph::buffer::list& bl,
    IOContext *ioc,
    bool buffered,
    int write_hint = WRITE_LIFE_NOT_SET) = 0;
  // 在写完成后请求后端刷盘，内核路径按需同步，当前 SPDK 实现直接返回成功。
  virtual int flush() = 0;
  // 仅异步入队成功才返回真并移交空间归还责任，force 可绕过配置开关但仍要求设备支持丢弃。
  virtual bool try_discard(interval_set<uint64_t> &to_release,
                           bool async=true,
                           bool force=false) { return false; }
  // 等待后端排队和执行中的丢弃全部结束，便于上层安全拆除分配器。
  virtual void discard_drain() { return; }
  // 内核后端可交换尚未取走的丢弃区间，默认实现清空传入集合。
  virtual void swap_discard_queued(interval_set<uint64_t>& other)  { other.clear(); }
  // for managing buffered readers/writers
  // 请求失效指定字节范围的系统缓存，内核后端要求范围按块对齐。
  virtual int invalidate_cache(uint64_t off, uint64_t len) = 0;
  // 打开路径并初始化设备参数，失败时由调用方处理错误并销毁对象。
  virtual int open(const std::string& path) = 0;
  // 由具体后端停止设备工作线程并关闭已打开的资源。
  virtual void close() = 0;

  // 为大页池提供独立的原始缓冲区类型标记。
  struct hugepaged_raw_marker_t {};

  // 按入队和工作线程取走的字节数记账，取走后即扣除，无需等待丢弃完成。
  std::atomic<size_t> discard_queue_bytes = 0;
  // 内核队列按合并后的区间数更新此值，与在执行的工作线程数分开。
  std::atomic<uint64_t> discard_queue_length = 0;

protected:
  // 校验普通块请求的对齐、非空和容量边界，随机读另行处理未对齐范围。
  bool is_valid_io(uint64_t off, uint64_t len) const;
};

#endif //CEPH_BLK_BLOCKDEVICE_H
