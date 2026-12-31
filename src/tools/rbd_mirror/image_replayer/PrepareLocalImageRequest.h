// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_PREPARE_LOCAL_IMAGE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_PREPARE_LOCAL_IMAGE_REQUEST_H

#include "include/buffer.h"
#include "include/rados/librados_fwd.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/mirror/Types.h"
#include <string>

struct Context;

namespace librbd {
struct ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {
namespace image_replayer {

template <typename> class StateBuilder;

// 探测本地副本并为可用镜像建立对应模式的回放状态。
template <typename ImageCtxT = librbd::ImageCtx>
class PrepareLocalImageRequest {
public:
  // 名称与构建器分别写回，名称缺失仍可能取得有效构建器。
  static PrepareLocalImageRequest *create(
      librados::IoCtx &io_ctx,
      const std::string &global_image_id,
      std::string *local_image_name,
      StateBuilder<ImageCtxT>** state_builder,
      librbd::asio::ContextWQ *work_queue,
      Context *on_finish) {
    return new PrepareLocalImageRequest(io_ctx, global_image_id,
                                        local_image_name, state_builder,
                                        work_queue, on_finish);
  }

  // 保留跨回调使用的查询键和调用方输出槽。
  PrepareLocalImageRequest(
      librados::IoCtx &io_ctx,
      const std::string &global_image_id,
      std::string *local_image_name,
      StateBuilder<ImageCtxT>** state_builder,
      librbd::asio::ContextWQ *work_queue,
      Context *on_finish)
    : m_io_ctx(io_ctx), m_global_image_id(global_image_id),
      m_local_image_name(local_image_name), m_state_builder(state_builder),
      m_work_queue(work_queue), m_on_finish(on_finish) {
  }

  // 从本地镜像关系表开始查找。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_LOCAL_IMAGE_ID
   *    |
   *    v
   * GET_LOCAL_IMAGE_NAME
   *    |
   *    v
   * GET_MIRROR_INFO
   *    |
   *    | (if the image mirror state is CREATING)
   *    v
   * TRASH_MOVE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用的本地池上下文，同时用于目录查询和残留清理。
  librados::IoCtx &m_io_ctx;
  // 两端共用的镜像身份，也是清理时的查找键。
  std::string m_global_image_id;
  // 调用方暂存名称的地址，目录项缺失时写入空串。
  std::string *m_local_image_name;
  // 成功后由上层持有并继续填充远端状态。
  StateBuilder<ImageCtxT>** m_state_builder;
  // 供镜像信息查询和回收站操作调度回调。
  librbd::asio::ContextWQ *m_work_queue;
  // 将本地准备结果交回启动请求。
  Context *m_on_finish;

  // 目录反查的编码结果，保留到异步完成。
  bufferlist m_out_bl;
  // 由全局标识反查出的本地镜像标识。
  std::string m_local_image_id;
  // 用其状态决定是否清理，用其模式选择构建器。
  cls::rbd::MirrorImage m_mirror_image;
  // 本地角色，供上层阻止向主镜像回放。
  librbd::mirror::PromotionState m_promotion_state;
  // 日志模式用它核对本地副本所跟随的站点。
  std::string m_primary_mirror_uuid;

  // 查找本地池内标识。
  void get_local_image_id();
  // 标识有效才可反查目录名。
  void handle_get_local_image_id(int r);

  // 从本地目录读取可显示的名称。
  void get_local_image_name();
  // 将无目录项与不可继续的读取错误分开。
  void handle_get_local_image_name(int r);

  // 按标识探测镜像模式及主从关系。
  void get_mirror_info();
  // 处理创建残留和禁用过渡态，再发布可用状态。
  void handle_get_mirror_info(int r);

  // 尝试移走仍标记为创建中的副本。
  void move_to_trash();
  // 将清理结束统一报告为本地缺失。
  void handle_move_to_trash(int r);

  // 完成通知后请求自行销毁。
  void finish(int r);

};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::PrepareLocalImageRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_PREPARE_LOCAL_IMAGE_REQUEST_H
