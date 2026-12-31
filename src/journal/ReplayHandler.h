// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_REPLAY_HANDLER_H
#define CEPH_JOURNAL_REPLAY_HANDLER_H

namespace journal {

// 播放器通过此接口提示上层取数或结束本轮回放。
struct ReplayHandler {
  // 收到可用通知后由调用者尝试出队，通知本身不携带载荷。
  virtual void handle_entries_available() = 0;
  // 报告播放器结束状态，已交付条目的业务完成另行确认。
  virtual void handle_complete(int r) = 0;
  // 允许通过接口指针析构派生的回放接收者。
  virtual ~ReplayHandler() {}
};

} // namespace journal

#endif // CEPH_JOURNAL_REPLAY_HANDLER_H
