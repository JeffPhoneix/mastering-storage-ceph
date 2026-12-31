// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_SETTINGS_H
#define CEPH_JOURNAL_SETTINGS_H

#include "include/int_types.h"

namespace journal {

// 同一日志实例的进度写回、单条容量和落后客户端策略。
struct Settings {
  // 按秒合并提交位置更新，显式刷写可提前触发。
  double commit_interval = 5;         ///< commit position throttle (in secs)
  // 业务载荷字节上限，零时仍受对象大小扣除封装后的空间限制。
  uint64_t max_payload_bytes = 0;     ///< 0 implies object size limit
  // 活动组超过客户端位置组加此值时可发起断开，非正值关闭检查。
  int max_concurrent_object_sets = 0; ///< 0 implies no limit
  // 按客户端标识豁免落后断开检查，仍参与正常回收边界计算。
  std::set<std::string> ignored_laggy_clients;
                                      ///< clients that mustn't be disconnected
};

} // namespace journal

#endif // # CEPH_JOURNAL_SETTINGS_H
