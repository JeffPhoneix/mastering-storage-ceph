// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MANAGED_LOCK_REACQUIRE_REQUEST_H
#define CEPH_LIBRBD_MANAGED_LOCK_REACQUIRE_REQUEST_H

#include "include/rados/librados.hpp"
#include "include/int_types.h"
#include <string>

class Context;

namespace librbd {

class Watcher;

namespace managed_lock {

// 在已有锁记录上更换观察句柄对应的 cookie，失败恢复由 ManagedLock 安排。
template <typename ImageCtxT>
class ReacquireRequest {
public:

  // 创建待发送的更新请求，调用方应提供当前持锁标识和拟替换的新标识。
  static ReacquireRequest *create(librados::IoCtx& ioctx,
                                  const std::string& oid,
                                  const std::string& old_cookie,
                                  const std::string &new_cookie,
                                  bool exclusive,
                                  Context *on_finish) {
    // 新旧标识同时传入，供对象类核对原记录后替换。
    return new ReacquireRequest(ioctx, oid, old_cookie, new_cookie, exclusive,
                                on_finish);
  }

  // 构造时保存两份标识，提交前不修改上层持锁状态。
  ReacquireRequest(librados::IoCtx& ioctx, const std::string& oid,
                   const std::string& old_cookie,
                   const std::string &new_cookie, bool exclusive,
                   Context *on_finish);

  // 异步发出一次更新，完成通知后请求自行销毁。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * SET_COOKIE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 借用原持锁连接，对象类据此识别请求方实体。
  librados::IoCtx& m_ioctx;
  // 需要更新锁记录的目标对象名副本。
  std::string m_oid;
  // 与请求方实体一起定位现有锁记录的旧 cookie。
  std::string m_old_cookie;
  // 拟写入的 cookie，来自上层当前的观察句柄。
  std::string m_new_cookie;
  // 真表示校验独占锁，假表示校验共享锁。
  bool m_exclusive;
  // 接收原始更新结果，供上层决定切换标识或释放后重取。
  Context *m_on_finish;

  // 在一次对象写操作内校验并替换锁标识。
  void set_cookie();
  // 将不支持更新和其他错误一并保留给调用者。
  void handle_set_cookie(int r);

};

} // namespace managed_lock
} // namespace librbd

#endif // CEPH_LIBRBD_MANAGED_LOCK_REACQUIRE_REQUEST_H
