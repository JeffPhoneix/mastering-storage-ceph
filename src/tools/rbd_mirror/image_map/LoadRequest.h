// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_MAP_LOAD_REQUEST_H
#define CEPH_RBD_MIRROR_IMAGE_MAP_LOAD_REQUEST_H

#include "cls/rbd/cls_rbd_types.h"
#include "include/rados/librados.hpp"

class Context;

namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {
namespace image_map {

// 为 ImageMap 初始化加载实例归属，并清除目录中查不到的旧映射。
template<typename ImageCtxT = librbd::ImageCtx>
class LoadRequest {
public:
  // 调用方提供空结果表并保持其有效至回调，只有成功时才可采纳结果。
  static LoadRequest *create(librados::IoCtx &ioctx,
                             std::map<std::string, cls::rbd::MirrorImageMap> *image_mapping,
                             Context *on_finish) {
    return new LoadRequest(ioctx, image_mapping, on_finish);
  }

  // 启动异步加载，请求在最终回调后自行销毁。
  void send();

private:
  /**
   * @verbatim
   *
   *     <start>
   *        |     . . . . . . . .
   *        v     v             . MAX_RETURN
   *  IMAGE_MAP_LIST. . . . . . .
   *        |
   *        v
   *  MIRROR_IMAGE_LIST
   *        |
   *        v
   *  CLEANUP_IMAGE_MAP
   *        |
   *        v
   *    <finish>
   *
   * @endverbatim
   */
  // 绑定同一命名空间的读写上下文和加载结果接收方。
  LoadRequest(librados::IoCtx &ioctx,
              std::map<std::string, cls::rbd::MirrorImageMap> *image_mapping,
              Context *on_finish);

  // 借用调用方的上下文，两个列表和清理写入都使用它。
  librados::IoCtx &m_ioctx;
  // 由加载回调持有，按全局镜像 ID 保存实例归属和映射时间。
  std::map<std::string, cls::rbd::MirrorImageMap> *m_image_mapping;
  // 接收读页、解码或清理的最终状态。
  Context *m_on_finish;

  // 保存已读目录页的全局 ID，供末页之后判定映射是否保留。
  std::set<std::string> m_global_image_ids;

  // 串行读取时复用的单页编码结果。
  bufferlist m_out_bl;
  // 两个列表共用的排他游标，初值为空，切换列表时不会自动清空。
  std::string m_start_after;

  // 请求领导者对象上的一页归属记录。
  void image_map_list();
  // 解码并合并映射页，读完再转入目录查询。
  void handle_image_map_list(int r);

  // 从镜像目录请求一页本地 ID 和全局 ID。
  void mirror_image_list();
  // 收集全局 ID，按本地 ID 续读或结束扫描。
  void handle_mirror_image_list(int r);

  // 从内存表移除缺失项并按需异步删除持久化记录。
  void cleanup_image_map();

  // 完成调用方上下文并结束自身生命周期。
  void finish(int r);
};

} // namespace image_map
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_MAP_LOAD_REQUEST_H
