// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_STANDARD_POLICY_H
#define CEPH_LIBRBD_JOURNAL_STANDARD_POLICY_H

#include "librbd/journal/Policy.h"

namespace librbd {

struct ImageCtx;

namespace journal {

// 镜像默认日志策略允许常规追加，并在取得独占锁后检查标签属主。
template<typename ImageCtxT = ImageCtx>
class StandardPolicy : public Policy {
public:
  // 借用安装此策略的镜像上下文，调用时再取当前日志。
  StandardPolicy(ImageCtxT *image_ctx) : m_image_ctx(image_ctx) {
  }

  // 返回假表示策略不禁止追加，实际写入仍取决于日志状态。
  bool append_disabled() const override {
    return false;
  }
  // 允许有日志特性的镜像打开日志，此处不改变镜像特性位。
  bool journal_disabled() const override {
    return false;
  }
  // 日志打开后异步为本次持锁分配标签，非本地主端返回权限错误。
  void allocate_tag_on_lock(Context *on_finish) override;

private:
  // 通过所属镜像访问已打开的日志及回调队列。
  ImageCtxT *m_image_ctx;
};

} // namespace journal
} // namespace librbd

extern template class librbd::journal::StandardPolicy<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_JOURNAL_STANDARD_POLICY_H
