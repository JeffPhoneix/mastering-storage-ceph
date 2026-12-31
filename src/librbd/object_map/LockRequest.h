// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_LOCK_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_LOCK_REQUEST_H

#include "include/buffer.h"
#include "cls/lock/cls_lock_types.h"
#include <map>

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 尝试取得 HEAD 映射对象的独占锁，锁冲突时可清除一轮旧持有者。
template <typename ImageCtxT = ImageCtx>
class LockRequest {
public:
  // 创建供刷新流程使用的一次性加锁请求。
  static LockRequest* create(ImageCtxT &image_ctx, Context *on_finish) {
    return new LockRequest(image_ctx, on_finish);
  }
  // 保存镜像引用和刷新回调，初始允许一次破锁尝试。
  LockRequest(ImageCtxT &image_ctx, Context *on_finish);

  // 先直接申请锁，遇到占用再查询持有者。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>         /------------------------------------- BREAK_LOCKS * * *
   *    |            |                                        ^             *
   *    |            |                                        |             *
   *    |            |                                        |             *
   *    |            v   (EBUSY && !broke_lock)               |             *
   *    \---------> LOCK_OBJECT_MAP * * * * * * * * * * * > GET_LOCK_INFO * *
   *                 |  *       ^                             *             *
   *                 |  *       *                             *             *
   *                 |  *       *  (ENOENT)                   *             *
   *                 |  *       * * * * * * * * * * * * * * * *             *
   *                 |  *                                                   *
   *                 |  * (other errors)                                    *
   *                 |  *                                                   *
   *                 v  v                         (other errors)            *
   *               <finish> < * * * * * * * * * * * * * * * * * * * * * * * *
   *
   * @endverbatim
   */

  // 借用镜像 ID 和元数据池连接来定位 HEAD 映射。
  ImageCtxT &m_image_ctx;
  // 结束时唤醒加载流程，零返回码也可能来自已忽略的锁错误。
  Context *m_on_finish;

  // 破锁操作一旦返回即置真，限制再次遇忙时的重试。
  bool m_broke_lock;
  // 按持有者身份和凭据索引锁信息，破锁时使用键中的两项。
  std::map<rados::cls::lock::locker_id_t,
           rados::cls::lock::locker_info_t> m_lockers;
  // 跨异步读取保存锁查询的原始回复。
  bufferlist m_out_bl;

  // 对 HEAD 映射提交对象类独占锁请求。
  void send_lock();
  // 识别重复持锁、可调查的占用和无需重试的错误。
  Context *handle_lock(int *ret_val);

  // 读取同一对象上指定锁名的持有者列表。
  void send_get_lock_info();
  // 查询目标消失时重试加锁，否则解码并准备破锁。
  Context *handle_get_lock_info(int *ret_val);

  // 按查询到的客户端和凭据合并提交破锁操作。
  void send_break_locks();
  // 破锁成功或目标消失时再申请一次独占锁。
  Context *handle_break_locks(int *ret_val);
};

} // namespace object_map
} // namespace librbd

extern template class librbd::object_map::LockRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_LOCK_REQUEST_H
