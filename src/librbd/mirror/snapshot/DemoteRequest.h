// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_DEMOTE_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_DEMOTE_REQUEST_H

#include "include/buffer.h"

#include <string>
#include <set>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 快照模式降级先限制普通客户端写入，再创建主端交接快照。
template <typename ImageCtxT = librbd::ImageCtx>
class DemoteRequest {
public:
  // 返回一次性请求，由外层降级流程提供完成回调。
  static DemoteRequest *create(ImageCtxT *image_ctx,
                               const std::string& global_image_id,
                               Context *on_finish) {
    return new DemoteRequest(image_ctx, global_image_id, on_finish);
  }

  // 借用镜像并复制用于快照命名的全局标识。
  DemoteRequest(ImageCtxT *image_ctx, const std::string& global_image_id,
                Context *on_finish)
    : m_image_ctx(image_ctx), m_global_image_id(global_image_id),
      m_on_finish(on_finish) {
  }

  // 从设置非主特性开始异步降级。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * ENABLE_NON_PRIMARY_FEATURE
   *    |
   *    v
   * CREATE_SNAPSHOT
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 目标镜像的头对象和快照操作入口。
  ImageCtxT *m_image_ctx;
  // 交接快照沿用原镜像的跨站标识。
  std::string m_global_image_id;
  // 将特性更新或快照创建的结果交回外层。
  Context *m_on_finish;

  // 在头对象上单独置位非主特性。
  void enable_non_primary_feature();
  // 确认写入成功后才允许标记交接点。
  void handle_enable_non_primary_feature(int r);

  // 即使没有发送对端也创建降级主快照。
  void create_snapshot();
  // 返回创建结果，不对先前写入的特性作补偿。
  void handle_create_snapshot(int r);

  // 完成调用者的回调并销毁请求。
  void finish(int r);

};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::DemoteRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_DEMOTE_REQUEST_H
