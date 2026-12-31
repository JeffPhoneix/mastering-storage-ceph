// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "acconfig.h"

#include "include/types.h"
#include "aio/aio.h"

#include <list>
#include <memory>
#include <vector>

// 将环、锁和文件注册表留在实现文件，头文件只需持有指针。
struct ioring_data;

// 把设备层的向量读写请求转换为提交项，再从完成项找回原请求。
struct ioring_queue_t final : public io_queue_t {
  // 每个队列独占一份环状态，实际内核资源由 init 和 shutdown 配对管理。
  std::unique_ptr<ioring_data> d;
  // 创建提交环时请求的槽位数，单位为请求条目。
  unsigned iodepth = 0;
  // 为真时请求内核轮询设备完成情况。
  bool hipri = false;
  // 为真时请求内核线程轮询提交队列。
  bool sq_thread = false;

  // 批次用链表半开区间表示，节点地址要保持到完成项被取回。
  typedef std::list<aio_t>::iterator aio_iter;

  // Returns true if arch is x86-64 and kernel supports io_uring
  // 用普通小环探测基本能力，未编入 liburing 时固定返回假。
  static bool supported();

  // 构造时只保存深度和两种轮询选项，设备打开后才能注册文件。
  ioring_queue_t(unsigned iodepth_, bool hipri_, bool sq_thread_);
  // 析构释放私有对象，已初始化的队列须先显式关闭。
  ~ioring_queue_t() final;

  // 按传入顺序注册直接访问描述符，失败返回负值。
  int init(std::vector<int> &fds) final;
  // 完成线程退出后撤销监听、文件注册和环映射。
  void shutdown() final;

  // 尝试提交一批请求，返回值可能小于区间长度，本实现不执行退避重试。
  int submit_batch(aio_iter begin, aio_iter end,
                   void *priv, int *retries, int submit_retries, int initial_delay_us) final;
  // 最多交回指定个数的请求指针，等待毫秒数耗尽返回零，等待失败返回负值。
  int get_next_completed(int timeout_ms, aio_t **paio, int max) final;
};
