// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_COMMON_OUTPUTDATASOCKET_H
#define CEPH_COMMON_OUTPUTDATASOCKET_H

#include "common/ceph_mutex.h"
#include "common/Thread.h"
#include "include/common_fwd.h"
#include "include/buffer.h"

#include <string>
#include <vector>

// 一个后台线程串行服务本地读者，生产者只向共享队列追加记录。
class OutputDataSocket : public Thread
{
public:
  // 借用上下文并设置待发字节上限，监听需另调 init。
  OutputDataSocket(CephContext *cct, uint64_t _backlog);
  // 销毁前通知工作线程退出。
  ~OutputDataSocket() override;

  // 成功表示已经监听并启动线程，尚可没有读者。
  bool init(const std::string &path);
  
  // 复制缓冲链入队，超限时整条丢弃且不向调用者返回状态。
  void append_output(ceph::buffer::list& bl);

protected:
  // 派生类可填写每次连接都先于积压记录发送的前缀。
  virtual void init_connection(ceph::buffer::list& bl) {}
  // 同时通知等待连接和等待数据的两条路径。
  void shutdown();

  // 成功时交出读写端，失败时返回非空错误串。
  std::string create_shutdown_pipe(int *pipe_rd, int *pipe_wr);
  // 仅在绑定和监听都成功后交出监听描述符。
  std::string bind_and_listen(const std::string &sock_path, int *fd);

  // 在线程中同时轮询新连接和退出管道。
  void *entry() override;
  // 接管一个连接直到写失败或停机，外层忽略返回值。
  bool do_accept();

  // 先写连接前缀，再分批发送队列中的记录。
  void handle_connection(int fd);
  // 释放本次接收的连接描述符。
  void close_connection(int fd);

  // 写失败返回负值，并把失败记录及余项放回共享队列。
  int dump_data(int fd);

  // 日志使用的外部上下文须覆盖线程寿命。
  CephContext *m_cct;
  // 按队列中正文的字节数限制新记录，分隔符另写。
  uint64_t data_max_backlog;
  // 保存绑定路径供停机时解除目录项。
  std::string m_path;
  // 仅用于接收连接，发送使用独立描述符。
  int m_sock_fd;
  // 工作线程轮询的退出信号读端。
  int m_shutdown_rd_fd;
  // 停机方写入一个字节，关闭后置为负值。
  int m_shutdown_wr_fd;
  // 在队列锁下检查停机标志，避免停机后再次睡眠。
  bool going_down;

  // 只统计共享队列，已移到发送线程的批次不计入。
  uint64_t data_size;
  // 超限丢弃的日志节流计数，输出提示后重新从一计。
  uint32_t skipped;

  // 每项保留一条记录的缓冲链，供单个读者消费。
  std::vector<ceph::buffer::list> data;

  // 串行化入队、批量取走、失败回填和停机标志更新。
  ceph::mutex m_lock = ceph::make_mutex("OutputDataSocket::m_lock");
  // 唤醒已接入且正在等待下一批数据的线程。
  ceph::condition_variable cond;
  // 每条正文后追加的字节串，由派生类设置。
  ceph::buffer::list delim;
};

#endif
