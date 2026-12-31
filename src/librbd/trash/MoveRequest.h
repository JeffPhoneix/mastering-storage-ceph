// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_TRASH_MOVE_REQUEST_H
#define CEPH_LIBRBD_TRASH_MOVE_REQUEST_H

#include "include/common_fwd.h"
#include "include/utime.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

namespace trash {

// 先为镜像建立回收站记录，再撤下原名的两个查找入口，保留镜像数据。
template <typename ImageCtxT = librbd::ImageCtx>
class MoveRequest {
public:
  // 返回待发送的请求，最终回调后由请求自行释放。
  static MoveRequest* create(librados::IoCtx& io_ctx,
                             const std::string& image_id,
                             const cls::rbd::TrashImageSpec& trash_image_spec,
                             Context* on_finish) {
    return new MoveRequest(io_ctx, image_id, trash_image_spec, on_finish);
  }

  // 复制标识和条目内容，调用方需让元数据上下文在异步操作期间保持有效。
  MoveRequest(librados::IoCtx& io_ctx, const std::string& image_id,
              const cls::rbd::TrashImageSpec& trash_image_spec,
              Context* on_finish)
    : m_io_ctx(io_ctx), m_image_id(image_id),
      m_trash_image_spec(trash_image_spec), m_on_finish(on_finish),
      m_cct(reinterpret_cast<CephContext *>(io_ctx.cct())) {
  }

  // 启动一次移入流程，镜像访问检查和完成后的通知由调用方安排。
  void send();

private:
  /*
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * TRASH_ADD
   *    |
   *    v
   * REMOVE_ID
   *    |
   *    v
   * DIRECTORY_REMOVE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用同一池和命名空间的上下文访问回收站、名称对象和目录。
  librados::IoCtx &m_io_ctx;
  // 回收站按镜像 ID 索引，删除目录项时还要用它核对原名。
  std::string m_image_id;
  // 保存来源、原名和初始状态，普通移入以删除时刻加延迟秒数算出截止时刻。
  cls::rbd::TrashImageSpec m_trash_image_spec;
  // 串行步骤结束或中途失败时只完成一次。
  Context *m_on_finish;

  // 从元数据上下文借用，供各阶段记录日志。
  CephContext *m_cct;

  // 按 ID 登记条目，先留下按 ID 找回镜像的依据。
  void trash_add();
  // 同一 ID 已登记时继续清理，其他写入错误终止移入。
  void handle_trash_add(int r);

  // 按原名删除保存镜像 ID 的独立对象。
  void remove_id();
  // 名称对象已不存在时仍需检查目录。
  void handle_remove_id(int r);

  // 携带原名和 ID 请求删除目录的双向映射。
  void directory_remove();
  // 将目录查找缺失视为已清理，保留映射冲突等错误。
  void handle_directory_remove(int r);

  // 把本次移入结果交还调用方并销毁请求。
  void finish(int r);

};

} // namespace trash
} // namespace librbd

extern template class librbd::trash::MoveRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_TRASH_MOVE_REQUEST_H
