// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include <functional>
#include <tuple>
#include <utility>
#include <vector>

class Message;

namespace crimson::osd {

// Call send(osd, msg) for every message before returning, without chaining:
// ECCommon counts on an op's whole batch going out before the next op's.
// See: https://tracker.ceph.com/issues/84447
// PG 用此入口在下一笔操作开始发送前发起本批全部发送。
template <typename SendFunc>
void send_all_in_order(
  std::vector<std::pair<int, Message*>>& messages,
  SendFunc&& send)
{
  // 保留队列中的目标和消息顺序，同一目标也可出现多次。
  for (auto& [osd, msg] : messages) {
    // PG 的回调把裸指针接入 MessageURef，这里不等待发送完成。
    std::ignore = std::invoke(send, osd, msg);
  }
  // 全批交给回调后清空槽位，避免再次发送同一批消息。
  messages.clear();
}

} // namespace crimson::osd
