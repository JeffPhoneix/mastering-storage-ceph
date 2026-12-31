// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_POLICY_H
#define CEPH_LIBRBD_JOURNAL_POLICY_H

class Context;

namespace librbd {

namespace journal {

// 镜像可分别约束日志打开、事件追加和取得独占锁后的标签分配。
struct Policy {
  // 允许镜像经基类指针释放具体策略。
  virtual ~Policy() {
  }

  // 返回真时即使日志已就绪也禁止追加。
  virtual bool append_disabled() const = 0;
  // 返回真时独占锁取得流程跳过常规日志打开。
  virtual bool journal_disabled() const = 0;
  // 日志打开后按策略建立写入时期，完成时通知持锁流程。
  virtual void allocate_tag_on_lock(Context *on_finish) = 0;
};

} // namespace journal
} // namespace librbd

#endif // CEPH_LIBRBD_JOURNAL_POLICY_H
