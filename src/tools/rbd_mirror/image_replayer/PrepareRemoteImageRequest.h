// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_PREPARE_REMOTE_IMAGE_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_PREPARE_REMOTE_IMAGE_REQUEST_H

#include "include/buffer_fwd.h"
#include "include/rados/librados_fwd.hpp"
#include "cls/journal/cls_journal_types.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"
#include "librbd/mirror/Types.h"
#include "tools/rbd_mirror/Types.h"
#include <string>

namespace journal { class Journaler; }
namespace journal { struct CacheManagerHandler; }
namespace librbd { struct ImageCtx; }
namespace librbd { namespace journal { struct MirrorPeerClientMeta; } }

struct Context;

namespace rbd {
namespace mirror {

template <typename> struct Threads;

namespace image_replayer {

template <typename> class StateBuilder;

// 查明远端镜像模式，为日志回放恢复客户端状态或为快照回放补齐对等端信息。
template <typename ImageCtxT = librbd::ImageCtx>
class PrepareRemoteImageRequest {
public:
  // 依据镜像上下文类型选取日志实现。
  typedef librbd::journal::TypeTraits<ImageCtxT> TypeTraits;
  // 远端日志访问对象，成功时移交给日志构建器。
  typedef typename TypeTraits::Journaler Journaler;
  // 镜像客户端载荷，包含本地镜像标识和同步状态。
  typedef librbd::journal::MirrorPeerClientMeta MirrorPeerClientMeta;

  // 接受本地探测留下的构建器，也允许从空槽开始。
  static PrepareRemoteImageRequest *create(
      Threads<ImageCtxT> *threads,
      librados::IoCtx &local_io_ctx,
      librados::IoCtx &remote_io_ctx,
      const std::string &global_image_id,
      const std::string &local_mirror_uuid,
      const RemotePoolMeta& remote_pool_meta,
      ::journal::CacheManagerHandler *cache_manager_handler,
      StateBuilder<ImageCtxT>** state_builder,
      Context *on_finish) {
    return new PrepareRemoteImageRequest(threads, local_io_ctx, remote_io_ctx,
                                         global_image_id, local_mirror_uuid,
                                         remote_pool_meta,
                                         cache_manager_handler, state_builder,
                                         on_finish);
  }

  // 保存本地站点身份与远端池信息供异步配对。
  PrepareRemoteImageRequest(
      Threads<ImageCtxT> *threads,
      librados::IoCtx &local_io_ctx,
      librados::IoCtx &remote_io_ctx,
      const std::string &global_image_id,
      const std::string &local_mirror_uuid,
      const RemotePoolMeta& remote_pool_meta,
      ::journal::CacheManagerHandler *cache_manager_handler,
      StateBuilder<ImageCtxT>** state_builder,
      Context *on_finish)
    : m_threads(threads),
      m_local_io_ctx(local_io_ctx),
      m_remote_io_ctx(remote_io_ctx),
      m_global_image_id(global_image_id),
      m_local_mirror_uuid(local_mirror_uuid),
      m_remote_pool_meta(remote_pool_meta),
      m_cache_manager_handler(cache_manager_handler),
      m_state_builder(state_builder),
      m_on_finish(on_finish) {
  }

  // 在查找远端镜像前先补齐已知的站点身份。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_REMOTE_IMAGE_ID
   *    |
   *    v
   * GET_REMOTE_MIRROR_INFO
   *    |
   *    | (journal)
   *    \-----------> GET_CLIENT
   *    |                 |
   *    |                 v (skip if not needed)
   *    |             REGISTER_CLIENT
   *    |                 |
   *    |                 |
   *    |/----------------/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 提供回调队列以及日志定时器和配套锁。
  Threads<ImageCtxT> *m_threads;
  // 从本地集群上下文读取镜像服务配置。
  librados::IoCtx &m_local_io_ctx;
  // 访问远端镜像关系和日志所在的池。
  librados::IoCtx &m_remote_io_ctx;
  // 两端共用的目录映射键。
  std::string m_global_image_id;
  // 在远端日志中标识本地客户端。
  std::string m_local_mirror_uuid;
  // 远端站点身份及其登记的对等端标识。
  RemotePoolMeta m_remote_pool_meta;
  // 传给日志访问对象的缓存管理接口。
  ::journal::CacheManagerHandler *m_cache_manager_handler;
  // 与本地探测共享的构建器输出槽。
  StateBuilder<ImageCtxT>** m_state_builder;
  // 向启动请求报告配对或注册结果。
  Context *m_on_finish;

  // 预留的响应缓冲区，当前查询由子请求接收响应。
  bufferlist m_out_bl;
  // 远端池内标识，模式准备完成后才写入构建器。
  std::string m_remote_image_id;
  // 远端镜像记录，决定能否沿用本地模式。
  cls::rbd::MirrorImage m_mirror_image;
  // 读取前角色未知，成功后供启动请求判断远端是否为主。
  librbd::mirror::PromotionState m_promotion_state =
    librbd::mirror::PROMOTION_STATE_UNKNOWN;
  // 接收远端查询返回的主站点身份。
  std::string m_primary_mirror_uuid;

  // journal-based mirroring
  // 注册或解码失败时由本请求清理，成功时随构建器存续。
  Journaler *m_remote_journaler = nullptr;
  // 远端保存的客户端连接状态和编码载荷。
  cls::journal::Client m_client;

  // 反查源镜像在远端池中的标识。
  void get_remote_image_id();
  // 找到标识后继续查镜像关系。
  void handle_get_remote_image_id(int r);

  // 获取远端模式、角色和启用状态。
  void get_mirror_info();
  // 检查模式冲突并选择是否访问日志。
  void handle_get_mirror_info(int r);

  // 以本地站点身份读取已有日志客户端。
  void get_client();
  // 区分未注册、损坏和可以沿用的记录。
  void handle_get_client(int r);

  // 仅在远端缺少记录时登记本地客户端。
  void register_client();
  // 注册成功后按已连接状态交接。
  void handle_register_client(int r);

  // 将访问对象、连接状态和镜像客户端载荷一并交给日志构建器。
  void finalize_journal_state_builder(cls::journal::ClientState client_state,
                                      const MirrorPeerClientMeta& client_meta);
  // 补齐快照模式所需的远端身份与角色。
  void finalize_snapshot_state_builder();

  // 失败时回收尚未移交的日志对象并通知上层。
  void finish(int r);
};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::PrepareRemoteImageRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_PREPARE_REMOTE_IMAGE_REQUEST_H
