// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_MAP_UPDATE_REQUEST_H
#define CEPH_RBD_MIRROR_IMAGE_MAP_UPDATE_REQUEST_H

#include "cls/rbd/cls_rbd_types.h"
#include "include/rados/librados.hpp"

class Context;

namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {
namespace image_map {

// 把一组归属更新和删除拆成串行提交的对象写请求。
template<typename ImageCtxT = librbd::ImageCtx>
class UpdateRequest {
public:
  // accepts an image map for updation and a collection of
  // global image ids to purge.
  // 调用方交入两组变更，所有批次共用一个结果回调。
  static UpdateRequest *create(librados::IoCtx &ioctx,
                               std::map<std::string, cls::rbd::MirrorImageMap> &&update_mapping,
                               std::set<std::string> &&remove_global_image_ids, Context *on_finish) {
    return new UpdateRequest(ioctx, std::move(update_mapping), std::move(remove_global_image_ids),
                             on_finish);
  }

  // 开始消耗待写集合，两者均为空时可同步完成。
  void send();

private:
  /**
   * @verbatim
   *
   *     <start>
   *        |       . . . . . . . .
   *        v       v             . MAX_UPDATE
   *  UPDATE_IMAGE_MAP. . . . . . .
   *        |
   *        v
   *    <finish>
   *
   * @endverbatim
   */
  // 请求自行保存待写数据，不依赖调用方容器的后续寿命。
  UpdateRequest(librados::IoCtx &ioctx,
                std::map<std::string, cls::rbd::MirrorImageMap> &&update_mapping,
                std::set<std::string> &&remove_global_image_ids, Context *on_finish);

  // 借用目标命名空间的上下文，写入领导者对象。
  librados::IoCtx &m_ioctx;
  // 按全局 ID 存放尚未编入写操作的归属记录。
  std::map<std::string, cls::rbd::MirrorImageMap> m_update_mapping;
  // 尚待编入删除操作的全局 ID，和更新共享批次限额。
  std::set<std::string> m_remove_global_image_ids;
  // 全部完成或任一批首次报错时通知调用方一次。
  Context *m_on_finish;

  // 优先组装更新，剩余名额用于删除。
  void update_image_map();
  // 当前批次成功后继续，失败则终止余下批次。
  void handle_update_image_map(int r);

  // 回传整组结果后销毁请求。
  void finish(int r);
};

} // namespace image_map
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_MAP_UPDATE_REQUEST_H
