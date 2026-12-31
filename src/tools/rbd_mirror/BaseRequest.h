// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_BASE_REQUEST_H
#define CEPH_RBD_MIRROR_BASE_REQUEST_H

#include "include/Context.h"

namespace rbd {
namespace mirror {

// 日志和快照的准备请求共用一次性完成路径，派生类负责汇合各退出分支。
class BaseRequest  {
public:
  // 构造时接管完成通知，默认收尾要求提供有效回调。
  BaseRequest(Context *on_finish) : m_on_finish(on_finish) {
  }
  // 经基类指针自删时也要释放派生请求持有的资源。
  virtual ~BaseRequest() {}

  // 派生类从这里发起首步，最终结果由完成回调传递。
  virtual void send() = 0;

protected:
  // 成功和失败都只能进入一次，返回后请求本身已失效。
  virtual void finish(int r) {
    // 先把结果交给上层，使其能在请求释放前继续状态机。
    m_on_finish->complete(r);
    // 回调返回即销毁请求，调用方不能再沿原指针访问它。
    delete this;
  }

private:
  // 保存从发起到终止期间唯一的完成接收者。
  Context *m_on_finish;
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_BASE_REQUEST_H
