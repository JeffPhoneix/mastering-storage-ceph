// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_CANCELABLE_REQUEST_H
#define CEPH_RBD_MIRROR_CANCELABLE_REQUEST_H

#include "common/RefCountedObj.h"
#include "include/Context.h"

namespace rbd {
namespace mirror {

// 引导请求允许停止路径另持一份引用，取消和异步完成可以交错。
class CancelableRequest : public RefCountedObject {
public:
  // 复制请求名并把集群上下文传给引用计数基类。
  CancelableRequest(const std::string& name, CephContext *cct,
                    Context *on_finish)
    : RefCountedObject(cct), m_name(name), m_cct(cct),
      m_on_finish(on_finish) {
  }

  // 派生类负责启动工作并最终交回请求持有的引用。
  virtual void send() = 0;
  // 默认取消没有副作用，具体请求自行决定在哪个阶段响应取消。
  virtual void cancel() {}

protected:
  // 取消本身不替代完成通知，最终结果仍由派生类传入。
  virtual void finish(int r) {
    // 没有集群上下文时跳过日志，仍须完成并释放引用。
    if (m_cct) {
      lsubdout(m_cct, rbd_mirror, 20) << m_name << "::finish: r=" << r << dendl;
    }
    // 允许调用方只发起工作而不接收结果。
    if (m_on_finish) {
      // 回调可以释放调用方额外持有的引用，此时请求仍有自身引用。
      m_on_finish->complete(r);
    }
    // 归还请求自身的引用，最后一个持有者退出时才析构。
    put();
  }

private:
  // 请求类型名用于区分不同派生请求的完成日志。
  const std::string m_name;
  // 借用的上下文可为空，完成时据此决定是否记录日志。
  CephContext *m_cct;
  // 可选的单次完成回调由最终收尾路径消费。
  Context *m_on_finish;
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_CANCELABLE_REQUEST_H
