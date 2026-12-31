// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_DISABLED_POLICY_H
#define CEPH_LIBRBD_JOURNAL_DISABLED_POLICY_H

#include "librbd/journal/Policy.h"

namespace librbd {

struct ImageCtx;

namespace journal {

// 供无需打开日志的镜像操作使用，例如移入回收站。
class DisabledPolicy : public Policy {
public:
  // 阻止普通写路径向日志追加事件。
  bool append_disabled() const override {
    return true;
  }
  // 让取得独占锁的流程跳过日志初始化。
  bool journal_disabled() const override {
    return true;
  }
  // 禁用时不应进入分配阶段，误入会直接终止进程。
  void allocate_tag_on_lock(Context *on_finish) override {
    ceph_abort();
  }
};

} // namespace journal
} // namespace librbd

#endif // CEPH_LIBRBD_JOURNAL_DISABLED_POLICY_H
