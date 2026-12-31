// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_TYPE_TRAITS_H
#define CEPH_LIBRBD_JOURNAL_TYPE_TRAITS_H

struct ContextWQ;

namespace journal {
class Future;
class Journaler;
class ReplayEntry;
}

namespace librbd {
namespace journal {

// 集中指定镜像日志模板所使用的底层日志和异步接口类型。
template <typename ImageCtxT>
struct TypeTraits {
  // 负责打开日志、访问元数据和管理标签的实例。
  typedef ::journal::Journaler Journaler;
  // 一次追加的完成凭据，供上层等待日志写入安全。
  typedef ::journal::Future Future;
  // 携带回放数据及提交标识，处理成功后据此推进提交位置。
  typedef ::journal::ReplayEntry ReplayEntry;
  // 承接异步完成通知的上下文工作队列。
  typedef ::ContextWQ ContextWQ;
};

} // namespace journal
} // namespace librbd

#endif // CEPH_LIBRBD_JOURNAL_TYPE_TRAITS_H
