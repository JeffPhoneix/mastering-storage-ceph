// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <string>

#include "common/ceph_time.h"
#include "include/ceph_fs.h" // for ceph_mon_subscribe_item
#include "include/types.h"

// mon subscriptions
// 按主题跟踪本地订阅意图和已交给发送路径的进度，调用方负责串行访问。
class MonSub
{
public:
  // @returns true if there is any "new" subscriptions
  // 仅待发集合非空时才有内容可封装。
  bool have_new() const;
  // 返回待发快照，之后清表不会改变已经构造的消息。
  auto get_subs() const {
    return sub_new;
  }
  // get the requested start epoch for a subscription
  // search first in "new" subs - subs that have not yet been sent
  // but requested and going to be sent, then in "sent" subs.
  // if not found, return 0
  // 同名记录并存时以尚未发出的要求为准。
  version_t get_start(const std::string& what) const {
    if (auto i = sub_new.find(what); i != sub_new.end()) {
      return i->second.start;
    }
    // 没有新要求时读取已发送记录中随收图推进的起点。
    if (auto i = sub_sent.find(what); i != sub_sent.end()) {
      return i->second.start;
    }
    // 零也可表示明确请求最新全图，调用方不能据此断言未订阅。
    return 0;
  }
  // 判断旧协议续订时刻是否已过，实际发送还要检查待发项。
  bool need_renew() const;
  // change the status of "new" subscriptions to "sent"
  // 交给发送路径后即可记账，无需等监视器应答。
  void renewed();
  // the peer acked the subscription request
  // 用对端给出的秒数推算下次续订时刻。
  void acked(uint32_t interval);
  // 消费者报告已取得的版本，满足起点才结束单次订阅或推进持续订阅。
  void got(const std::string& what, version_t version);
  // revert the status of subscriptions from "sent" to "new"
  // @returns true if there is any pending "new" subscriptions
  // 重连时补回旧会话的需求，返回合并后是否有内容要发。
  bool reload();
  // add a new subscription
  // 起点和标志均参与去重，返回真表示写入了待发项。
  bool want(const std::string& what, version_t start, unsigned flags);
  // increment the requested subscription start point. If you do increase
  // the value, apply the passed-in flags as well; otherwise do nothing.
  // 只在首次登记或起点严格增大时采用新标志。
  bool inc_want(const std::string& what, version_t start, unsigned flags);
  // cancel a subscription
  // 删除本地两份记录，已排队的消息仍可能送达。
  void unwant(const std::string& what);
private:
  // my subs, and current versions
  // 主题到最近发送状态的映射，起点可由消费者继续推进。
  std::map<std::string,ceph_mon_subscribe_item> sub_sent;
  // unsent new subs
  // 同一主题至多保留一份待发送的起点和标志。
  std::map<std::string,ceph_mon_subscribe_item> sub_new;
  // 用单调时间衡量续订间隔，避免受系统校时影响。
  using time_point = ceph::coarse_mono_time;
  // 记录发送时间和判断零值使用同一时钟。
  using clock = typename time_point::clock;
  // 尚未被确认的一批请求的首次发送时间，零表示没有计时起点。
  time_point renew_sent;
  // 上次有效回执推算的续订阈值，收到回执前为默认时间点。
  time_point renew_after;
};
