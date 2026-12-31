// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_GET_MIRROR_IMAGE_ID_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_GET_MIRROR_IMAGE_ID_REQUEST_H

#include "include/buffer.h"
#include "include/rados/librados_fwd.hpp"
#include <string>

namespace librbd { struct ImageCtx; }

struct Context;

namespace rbd {
namespace mirror {
namespace image_replayer {

// 在指定池的镜像关系表中将全局标识解析为池内标识。
template <typename ImageCtxT = librbd::ImageCtx>
class GetMirrorImageIdRequest {
public:
  // 两端准备流程各传自己的池和结果槽。
  static GetMirrorImageIdRequest *create(librados::IoCtx &io_ctx,
                                         const std::string &global_image_id,
                                         std::string *image_id,
                                         Context *on_finish) {
    return new GetMirrorImageIdRequest(io_ctx, global_image_id, image_id,
                                       on_finish);
  }

  // 保存查询键的副本，借用池上下文和输出地址直到完成。
  GetMirrorImageIdRequest(librados::IoCtx &io_ctx,
                           const std::string &global_image_id,
                           std::string *image_id,
                           Context *on_finish)
    : m_io_ctx(io_ctx), m_global_image_id(global_image_id),
      m_image_id(image_id), m_on_finish(on_finish) {
  }

  // 发起一次异步查找，缺失以 ENOENT 返回。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_IMAGE_ID
   *    |
   *    v
   * <finish>

   * @endverbatim
   */

  // 决定查询哪一端的镜像关系表。
  librados::IoCtx &m_io_ctx;
  // 跨集群保持一致的查找键。
  std::string m_global_image_id;
  // 调用方提供的池内标识输出，仅在成功时使用。
  std::string *m_image_id;
  // 接收读取或解码的最终结果。
  Context *m_on_finish;

  // 保留异步对象读取的响应直到回调解码。
  bufferlist m_out_bl;

  // 向镜像关系对象提交反查操作。
  void get_image_id();
  // 从成功的响应中取出池内标识。
  void handle_get_image_id(int r);

  // 通知调用方后释放本次查询。
  void finish(int r);

};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::GetMirrorImageIdRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_GET_MIRROR_IMAGE_ID_REQUEST_H
