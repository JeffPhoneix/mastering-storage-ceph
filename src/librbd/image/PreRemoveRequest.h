// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_PRE_REMOVE_REQUEST_H
#define CEPH_LIBRBD_IMAGE_PRE_REMOVE_REQUEST_H

#include "include/rados/librados.hpp"
#include "include/buffer.h"
#include "librbd/ImageCtx.h"
#include <list>
#include <map>

class Context;

namespace librbd {
namespace image {

// 在已打开的镜像上检查删除条件，期间可能实际删除回收站快照。
template <typename ImageCtxT>
class PreRemoveRequest {
public:

  // 创建预检请求，镜像仍由调用方负责关闭。
  static PreRemoveRequest *create(ImageCtxT *image_ctx, bool force,
                                  Context *on_finish) {
    return new PreRemoveRequest(image_ctx, force, on_finish);
  }

  // 保存强制标志和通知对象，尚未修改独占锁策略。
  PreRemoveRequest(ImageCtxT *image_ctx, bool force, Context *on_finish)
    : m_image_ctx(image_ctx), m_force(force), m_on_finish(on_finish) {
  }

  // 启动预检，完成时不会自动释放成功取得的镜像独占锁。
  void send();

private:
  /**
   * @verbatim
   *
   *       <start>
   *          |   (skip if
   *          v    not needed)   (error)
   *  ACQUIRE EXCLUSIVE LOCK  * * * * * * > SHUT DOWN EXCLUSIVE LOCK
   *          |                                |
   *          v                                |
   *   CHECK IMAGE WATCHERS <------------------/
   *          |
   *          v
   *     CHECK GROUP
   *          |
   *          |   /------\
   *          |   |      |
   *          v   v      |
   *    REMOVE SNAPS ----/
   *          |
   *          v
   *      <finish>
   *
   * @endverbatim
   */

  // 借用待删除镜像，预检结束后仍供上层裁剪或关闭。
  ImageCtxT* m_image_ctx;
  // 允许取锁失败后关闭锁组件继续检查，不能绕过快照限制。
  bool m_force;
  // 接收预检结果，删除请求还会转换子引用错误。
  Context* m_on_finish;

  // 跨取锁或关闭回调定位同一锁组件，关闭完成后放回引用。
  decltype(m_image_ctx->exclusive_lock) m_exclusive_lock = nullptr;

  // 接收镜像头中组成员信息的编码数据。
  bufferlist m_out_bl;
  // 保存过滤自身和复制实例后仍占用镜像的监听者。
  std::list<obj_watch_t> m_watchers;

  // 以快照编号排序的待清理副本，避免异步删除期间持有原表迭代器。
  std::map<uint64_t, SnapInfo> m_snap_infos;
  // 零表示未记录错误，遇到子引用时暂存错误并继续遍历。
  int m_ret_val = 0;

  // 替换锁策略后异步申请独占所有权。
  void acquire_exclusive_lock();
  // 同时核实完成状态和实际所有权。
  void handle_exclusive_lock(int r);

  // 强制路径下停止本地独占锁组件。
  void shut_down_exclusive_lock();
  // 释放锁引用并检查组件是否已从镜像摘除。
  void handle_shut_down_exclusive_lock(int r);

  // 拒绝未获准忽略的迁移中镜像。
  void validate_image_removal();
  // 将快照分为可清理、可忽略和阻止删除三类。
  void check_image_snaps();

  // 查询过滤后的其他镜像使用者。
  void list_image_watchers();
  // 查询出错时停止，避免把失败当成空列表。
  void handle_list_image_watchers(int r);

  // 有剩余监听者就拒绝删除。
  void check_image_watchers();

  // 新格式镜像需要检查是否仍属于组。
  void check_group();
  // 解码组引用并兼容不支持查询的服务端。
  void handle_check_group(int r);

  // 每次提交一个回收站快照删除请求。
  void remove_snapshot();
  // 忙时暂存子引用错误，已消失时继续下一项。
  void handle_remove_snapshot(int r);

  // 返回优先保留的错误并回收预检请求。
  void finish(int r);

};

} // namespace image
} // namespace librbd

extern template class librbd::image::PreRemoveRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_PRE_REMOVE_REQUEST_H
