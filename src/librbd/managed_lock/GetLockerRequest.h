// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MANAGED_LOCK_GET_LOCKER_REQUEST_H
#define CEPH_LIBRBD_MANAGED_LOCK_GET_LOCKER_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados_fwd.hpp"
#include <string>

class Context;

namespace librbd {

struct ImageCtx;

namespace managed_lock {

struct Locker;

// 异步读取指定对象的 RBD 锁，只向调用方交付一条可识别的持有者记录。
template <typename ImageCtxT = ImageCtx>
class GetLockerRequest {
public:
  // 调用方提供可写的 locker 并保持其有效至回调，失败时不能采用其中的字段。
  static GetLockerRequest* create(librados::IoCtx& ioctx,
                                  const std::string& oid, bool exclusive,
                                  Locker *locker, Context *on_finish) {
    return new GetLockerRequest(ioctx, oid, exclusive, locker, on_finish);
  }

  // 启动一次查询，请求在完成通知后自行销毁。
  void send();

private:
  // 借用调用方的池和命名空间上下文读取锁对象。
  librados::IoCtx &m_ioctx;
  // 从同一连接取得日志上下文，随连接使用。
  CephContext *m_cct;
  // 保存对象名副本，异步查询始终针对这个对象。
  std::string m_oid;
  // 真表示期望独占锁，假表示期望共享锁。
  bool m_exclusive;
  // 指向外部结果槽，句柄可能在地址校验前就已写入。
  Locker *m_locker;
  // 接收查锁状态，调用方据此区分无锁、不可接管及读取故障。
  Context *m_on_finish;

  // 保存对象类返回的编码数据，直到完成回调解码。
  bufferlist m_out_bl;

  // 绑定读取目标、期望模式及结果去向，构造时尚未发出请求。
  GetLockerRequest(librados::IoCtx& ioctx, const std::string& oid,
                   bool exclusive, Locker *locker, Context *on_finish);

  // 读取固定锁名下的完整持有者集合。
  void send_get_lockers();
  // 校验标签、模式和首条记录的身份后才报告成功。
  void handle_get_lockers(int r);

  // 将查询状态交给上层，输出记录仍归调用方所有。
  void finish(int r);

};

} // namespace managed_lock
} // namespace librbd

extern template class librbd::managed_lock::GetLockerRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MANAGED_LOCK_GET_LOCKER_REQUEST_H
