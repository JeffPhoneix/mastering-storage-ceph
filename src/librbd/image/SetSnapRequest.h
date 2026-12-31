// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_SNAP_SET_REQUEST_H
#define CEPH_LIBRBD_IMAGE_SNAP_SET_REQUEST_H

#include "cls/rbd/cls_rbd_client.h"
#include <string>

class Context;

namespace librbd {

template <typename> class ExclusiveLock;
class ImageCtx;
template <typename> class ObjectMap;

namespace image {

template <typename> class RefreshParentRequest;

// 在 HEAD 与快照之间切换本地读视图，并协调写阻塞和父镜像替换。
template <typename ImageCtxT = ImageCtx>
class SetSnapRequest {
public:
  // 由镜像状态机提供目标版本和完成通知，发送后请求负责自身生命周期。
  static SetSnapRequest *create(ImageCtxT &image_ctx, uint64_t snap_id,
                                Context *on_finish) {
    return new SetSnapRequest(image_ctx, snap_id, on_finish);
  }

  // 释放未移交或被换出的资源，析构前必须已解除本次写阻塞。
  ~SetSnapRequest();

  // 目标为 HEAD 时准备独占锁，目标为快照时先阻塞写入。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    | (set snap)
   *    |-----------> BLOCK_WRITES
   *    |                 |
   *    |                 v
   *    |             SHUTDOWN_EXCLUSIVE_LOCK (skip if lock inactive
   *    |                 |                    or disabled)
   *    |                 v
   *    |             REFRESH_PARENT (skip if no parent
   *    |                 |           or refresh not needed)
   *    |                 v
   *    |             OPEN_OBJECT_MAP (skip if map disabled)
   *    |                 |
   *    |                 v
   *    |              <apply>
   *    |                 |
   *    |                 v
   *    |             FINALIZE_REFRESH_PARENT (skip if no parent
   *    |                 |                    or refresh not needed)
   *    |                 v
   *    |             <finish>
   *    |
   *    \-----------> INIT_EXCLUSIVE_LOCK (skip if active or
   *                      |                disabled)
   *                      v
   *                  REFRESH_PARENT (skip if no parent
   *                      |           or refresh not needed)
   *                      v
   *                   <apply>
   *                      |
   *                      v
   *                  FINALIZE_REFRESH_PARENT (skip if no parent
   *                      |                    or refresh not needed)
   *                      v
   *                  <finish>
   *
   * @endverbatim
   */

  // 记住目标编号，异步等待后仍按该编号查找快照。
  SetSnapRequest(ImageCtxT &image_ctx, uint64_t snap_id, Context *on_finish);

  // 借用整个切换期间保持打开的镜像上下文。
  ImageCtxT &m_image_ctx;
  // 目标快照编号，CEPH_NOSNAP 表示返回 HEAD。
  uint64_t m_snap_id;
  // 返回非空完成对象时由状态回调适配器结束请求。
  Context *m_on_finish;

  // 保存待安装的 HEAD 锁或待释放的旧锁引用。
  ExclusiveLock<ImageCtxT> *m_exclusive_lock;
  // 应用前保存候选快照映射，交换后负责释放旧映射。
  ObjectMap<ImageCtxT> *m_object_map;
  // 可空的父镜像子请求，跨越准备、交换和旧父清理三个阶段。
  RefreshParentRequest<ImageCtxT> *m_refresh_parent;

  // 记录是否欠调度器一次解除阻塞，独立于阻塞回调是否成功。
  bool m_writes_blocked;

  // 登记写阻塞并等待先前写入排空。
  void send_block_writes();
  // 阻塞成功后复查快照，缺失时退出并恢复写入。
  Context *handle_block_writes(int *result);

  // 返回 HEAD 时按只读状态和特性决定是否初始化锁。
  void send_init_exclusive_lock();
  // 初始化失败停止切换，成功后检查目标父镜像。
  Context *handle_init_exclusive_lock(int *result);

  // 若有旧锁，异步关闭后才能进入快照视图。
  Context *send_shut_down_exclusive_lock(int *result);
  // 关闭失败时保留错误并撤销写阻塞。
  Context *handle_shut_down_exclusive_lock(int *result);

  // 按目标版本的父信息及迁移关系决定是否更换父镜像。
  Context *send_refresh_parent(int *result);
  // 父镜像就绪后区分 HEAD 直接应用和快照映射加载。
  Context *handle_refresh_parent(int *result);

  // 仅为启用对象映射的目标快照发起加载。
  Context *send_open_object_map(int *result);
  // 映射不可用仍可切换，最终状态取决于应用结果。
  Context *handle_open_object_map(int *result);

  // 应用后异步清理换出的父镜像，未更换时直接收尾。
  Context *send_finalize_refresh_parent(int *result);
  // 父请求结束后释放本次写阻塞并交还完成对象。
  Context *handle_finalize_refresh_parent(int *result);

  // 在两把锁内发布目标读版本、父镜像及对象映射。
  int apply();
  // 仅撤销本请求登记的那一次阻塞。
  void finalize();
  // 无需继续异步等待的 HEAD 路径直接以成功结束。
  void send_complete();
};

} // namespace image
} // namespace librbd

extern template class librbd::image::SetSnapRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_SNAP_SET_REQUEST_H
