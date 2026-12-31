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

#include <libgen.h>
#include <unistd.h>

#include "BlockDevice.h"

#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
#include "kernel/KernelDevice.h"
#endif

#if defined(HAVE_SPDK)
#include "spdk/NVMEDevice.h"
#endif

#include "common/debug.h"
#include "common/EventTrace.h"
#include "common/errno.h"
#include "include/compat.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bdev
#undef dout_prefix
#define dout_prefix *_dout << "bdev "

using std::string;
using ceph::mono_clock;


// 将读写请求的缓存选择转换为设备访问模式。
blk_access_mode_t buffermode(bool buffered) 
{
  return buffered ? blk_access_mode_t::BUFFERED : blk_access_mode_t::DIRECT;
}

std::ostream& operator<<(std::ostream& os, const blk_access_mode_t buffered) 
{
  os << (buffered == blk_access_mode_t::BUFFERED ? "(buffered)" : "(direct)");
  return os;
}



// 等待走条件变量通知的在途请求，尚未提交的请求不会让这里阻塞。
void IOContext::aio_wait()
{
  // 与完成端共用这把锁，避免在检查计数和进入等待之间漏掉最后一次通知。
  std::unique_lock l(lock);
  // see _aio_thread for waker logic
  // 提交端不持有这把锁，唤醒后可能已有新请求计入在途数。
  while (num_running.load() > 0) {
    dout(10) << __func__ << " " << this
	     << " waiting for " << num_running.load() << " aios to complete"
	     << dendl;
    // 等待期间释放锁，让完成端扣减计数，返回时重新持锁检查。
    cond.wait(l);
  }
  dout(20) << __func__ << " " << this << " done" << dendl;
}

// 按后端统计当前请求或分段数，BlueStore 在计算事务成本时另加一份固定开销。
uint64_t IOContext::get_num_ios() const
{
  // this is about the simplest model for transaction cost you can
  // imagine.  there is some fixed overhead cost by saying there is a
  // minimum of one "io".  and then we have some cost per "io" that is
  // a configurable (with different hdd and ssd defaults), and add
  // that to the bytes value.
  // 内核路径只数待提交链表，SPDK 路径累加当前占用的段数，两者都允许为零。
  uint64_t ios = 0;
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
  ios += pending_aios.size();
#endif
#ifdef HAVE_SPDK
  ios += total_nseg;
#endif
  return ios;
}

// 清理仍由上下文持有的内核请求，解除这些请求对缓冲区的引用。
void IOContext::release_running_aios()
{
  // 完成端还可能访问在途描述符，必须先确认最后一项已完成。
  ceph_assert(!num_running);
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
  // release aio contexts (including pinned buffers).
  running_aios.clear();
#endif
}

// 自动探测优先识别链接目标文件名以 spdk: 开头的路径，其余优先使用已编入的内核后端。
BlockDevice::block_device_t
BlockDevice::detect_device_type(const std::string& path)
{
  // 未编入内核后端且未命中 SPDK 时只能返回未知类型，路径是否能打开留给后端检查。
#if defined(HAVE_SPDK)
  if (NVMEDevice::support(path)) {
    return block_device_t::spdk;
  }
#endif
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
  return block_device_t::aio;
#else
  return block_device_t::unknown;
#endif
}

// 显式配置只匹配已编入的 aio 或 spdk 小写名称，不再探测路径。
BlockDevice::block_device_t
BlockDevice::device_type_from_name(const std::string& blk_dev_name)
{
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
  if (blk_dev_name == "aio") {
    return block_device_t::aio;
  }
#endif
#if defined(HAVE_SPDK)
  if (blk_dev_name == "spdk") {
    return block_device_t::spdk;
  }
#endif
  // 拼写错误与后端未编入都会交给工厂的默认分支处理。
  return block_device_t::unknown;
}

// 按已选类型构造设备对象，调用方还需单独打开路径。
BlockDevice* BlockDevice::create_with_type(block_device_t device_type,
  CephContext* cct, const std::string& path, aio_callback_t cb,
  void *cbpriv, aio_callback_t d_cb, void *d_cbpriv, const char* dev_name)
{

  // 内核设备同时接收普通完成回调、丢弃回调和设备名，SPDK 只接收普通完成回调及其参数。
  switch (device_type) {
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
  case block_device_t::aio:
    return new KernelDevice(cct, cb, cbpriv, d_cb, d_cbpriv, dev_name);
#endif
#if defined(HAVE_SPDK)
  case block_device_t::spdk:
    return new NVMEDevice(cct, cb, cbpriv);
#endif
  default:
    // 无可用实现时直接终止，调用方无法通过检查空指针改用其他后端。
    ceph_abort_msg("unsupported device");
    return nullptr;
  }
}

// 为 BlueStore 或 BlueFS 选择设备后端并绑定上层完成通知。
BlockDevice *BlockDevice::create(
    CephContext* cct, const string& path, aio_callback_t cb,
    void *cbpriv, aio_callback_t d_cb, void *d_cbpriv, const char* dev_name)
{
  // 读取显式指定的设备类型，空串表示允许自动选择。
  const string blk_dev_name = cct->_conf.get_val<string>("bdev_type");
  block_device_t device_type = block_device_t::unknown;
  // 只有未指定类型时，路径的链接目标才会参与选择。
  if (blk_dev_name.empty()) {
    device_type = detect_device_type(path);
  } else {
    // 保留显式选择的失败结果，防止配置错误时悄悄切换到内核设备。
    device_type = device_type_from_name(blk_dev_name);
  }
  // 原样传递两组回调及各自的私有参数，由选定的后端接收。
  return create_with_type(device_type, cct, path, cb, cbpriv, d_cb, d_cbpriv, dev_name);
}

// 按设备块大小校验字节区间，调用前必须已取得非零块大小。
bool BlockDevice::is_valid_io(uint64_t off, uint64_t len) const {
  // 起点和长度都要对齐且长度非零，末端可恰好等于容量，求和假定没有无符号回绕。
  bool ret = (off % block_size == 0 &&
    len % block_size == 0 &&
    len > 0 &&
    off < size &&
    off + len <= size);

  // 校验失败时记录原始范围和设备几何参数，由调用处决定如何处置。
  if (!ret) {
    derr << __func__ << " " << std::hex
         << off << "~" << len
         << " block_size " << block_size
         << " size " << size
         << std::dec << dendl;
  }
  return ret;
}

size_t BlockDevice::trim_stalled_read_event_queue(mono_clock::time_point cur_time) {
  std::lock_guard lock(stalled_read_event_queue_lock);
  auto warn_duration = std::chrono::seconds(cct->_conf->bdev_stalled_read_warn_lifetime);
  while (!stalled_read_event_queue.empty() && 
    ((stalled_read_event_queue.front() < cur_time - warn_duration) ||
      (stalled_read_event_queue.size() > cct->_conf->bdev_stalled_read_warn_threshold))) {
      stalled_read_event_queue.pop();
  }
  return stalled_read_event_queue.size();
}

void BlockDevice::add_stalled_read_event() {
  if (!cct->_conf->bdev_stalled_read_warn_threshold) {
    return;
  }
  auto cur_time = mono_clock::now();
  {
    std::lock_guard lock(stalled_read_event_queue_lock);
    stalled_read_event_queue.push(cur_time);
  }
  trim_stalled_read_event_queue(cur_time);
}

void BlockDevice::collect_alerts(osd_alert_list_t& alerts, const std::string& device_name) {
  if (cct->_conf->bdev_stalled_read_warn_threshold) {
    size_t qsize = trim_stalled_read_event_queue(mono_clock::now());
    if (qsize >= cct->_conf->bdev_stalled_read_warn_threshold) {
      std::ostringstream ss;
      ss << "observed stalled read indications in "
        << device_name << " device";
      alerts.emplace(device_name + "_DEVICE_STALLED_READ_ALERT", ss.str());
    }
  }
  if (support_discard && cct->_conf->bdev_enable_discard) {
    size_t current_discarded_bytes = discard_queue_bytes.load();
    uint64_t current_discard_queue_items = discard_queue_length.load();

    size_t discard_bytes_warn_threshold = static_cast<size_t>(0.8 * cct->_conf->bdev_discard_max_bytes);
    uint64_t discard_items_warn_threshold =
      static_cast<uint64_t>(0.8 * cct->_conf->bdev_async_discard_max_pending);

    bool discard_queue_overload =
      (current_discarded_bytes >= discard_bytes_warn_threshold) ||
      (cct->_conf->bdev_async_discard_max_pending > 0 &&
       current_discard_queue_items >= discard_items_warn_threshold);

    if (discard_queue_overload) {
      std::ostringstream ss;
      ss << "Slow discard on " << device_name
         << ", queue: " << current_discard_queue_items
	 << " items " << byte_u_t(current_discarded_bytes);
      alerts.emplace(device_name + "_DEVICE_DISCARD_QUEUE", ss.str());
    }
  }
}

