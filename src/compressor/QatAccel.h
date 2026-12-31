/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Intel Corporation
 *
 * Author: Qiaowei Ren <qiaowei.ren@intel.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_QATACCEL_H
#define CEPH_QATACCEL_H

#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

#include "include/buffer.h"

// 只暴露会话指针，把 QATzip 的结构定义留在实现文件。
extern "C" struct QzSession_S; // typedef struct QzSession_S QzSession_T;

// 为独占指针配套释放库内资源和会话结构。
struct QzSessionDeleter {
  // 即使新建会话未能完成配置，也会经此路径清理。
  void operator() (struct QzSession_S *session);
};

// zlib 实现共享这个加速器，每次编解码独占一个会话。
class QatAccel {
 public:
  // 会话在空闲池与当前调用之间移动，同一时刻只有一个所有者。
  using session_ptr = std::unique_ptr<struct QzSession_S, QzSessionDeleter>;
  // 构造时不连接设备。
  QatAccel();
  // 调用结束且借出的会话归还后才能销毁加速器。
  ~QatAccel();

  // 首次只接受 zlib，成功表示已记下格式参数，会话按需建立。
  bool init(const std::string &alg);

  // 逐段生成带 gzip 封装的数据，并向调用方交回解码窗口参数。
  int compress(const bufferlist &in, bufferlist &out, std::optional<int32_t> &compressor_message);
  // 以整个输入表的长度为解压范围。
  int decompress(const bufferlist &in, bufferlist &out, std::optional<int32_t> compressor_message);
  // 长度限制送入库的字节数，复制输入时会将迭代器推进到表尾。
  int decompress(bufferlist::const_iterator &p, size_t compressed_len, bufferlist &dst, std::optional<int32_t> compressor_message);

 private:
  // get a session from the pool or create a new one. returns null if session init fails
  // 池空时直接新建，不等待其他调用归还。
  session_ptr get_session();

  // 允许作用域结束时直接在锁内归还会话。
  friend struct cached_session_t;
  // 只存空闲会话，配置上限不限制同时借出的数量。
  std::vector<session_ptr> sessions;
  // 取出、归还及首次设置算法共用此锁，编解码在锁外进行。
  std::mutex mutex;
  // 空串表示尚未选定算法，首次初始化后供新会话读取。
  std::string alg_name;
  // 写入压缩消息的 zlib 窗口参数同时指示 gzip 封装。
  int windowBits;
};

#endif
