// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_BOOTSTRAP_REQUEST_H
#define RBD_MIRROR_IMAGE_REPLAYER_BOOTSTRAP_REQUEST_H

#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/mirror/Types.h"
#include "tools/rbd_mirror/CancelableRequest.h"
#include "tools/rbd_mirror/Types.h"
#include <string>

class Context;

namespace journal { class CacheManagerHandler; }
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

class ProgressContext;

template <typename> class ImageSync;
template <typename> class InstanceWatcher;
struct PoolMetaCache;
template <typename> struct Threads;

namespace image_replayer {

template <typename> class StateBuilder;

// 为单个全局镜像配对两端状态，按模式准备持续回放所需的资源。
template <typename ImageCtxT = librbd::ImageCtx>
class BootstrapRequest : public CancelableRequest {
public:
  // 与同步子请求共用阶段通知接口。
  typedef rbd::mirror::ProgressContext ProgressContext;

  // 返回尚未发送的请求，构建器和重同步标志写回调用方。
  static BootstrapRequest* create(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& local_io_ctx,
      librados::IoCtx& remote_io_ctx,
      InstanceWatcher<ImageCtxT>* instance_watcher,
      const std::string& global_image_id,
      const std::string& local_mirror_uuid,
      const RemotePoolMeta& remote_pool_meta,
      ::journal::CacheManagerHandler* cache_manager_handler,
      PoolMetaCache* pool_meta_cache,
      ProgressContext* progress_ctx,
      StateBuilder<ImageCtxT>** state_builder,
      bool* do_resync,
      Context* on_finish) {
    return new BootstrapRequest(
      threads, local_io_ctx, remote_io_ctx, instance_watcher, global_image_id,
      local_mirror_uuid, remote_pool_meta, cache_manager_handler,
      pool_meta_cache, progress_ctx, state_builder, do_resync, on_finish);
  }

  // 借用两端池上下文和服务对象，直到启动准备结束。
  BootstrapRequest(
      Threads<ImageCtxT>* threads,
      librados::IoCtx& local_io_ctx,
      librados::IoCtx& remote_io_ctx,
      InstanceWatcher<ImageCtxT>* instance_watcher,
      const std::string& global_image_id,
      const std::string& local_mirror_uuid,
      const RemotePoolMeta& remote_pool_meta,
      ::journal::CacheManagerHandler* cache_manager_handler,
      PoolMetaCache* pool_meta_cache,
      ProgressContext* progress_ctx,
      StateBuilder<ImageCtxT>** state_builder,
      bool* do_resync,
      Context* on_finish);

  // 仅在持有同步子请求期间报告正在同步。
  bool is_syncing() const;

  // 从本地目录查找开始，最终通过构造时传入的回调交接。
  void send() override;
  // 记住停止意图，并向已发布的同步请求转发取消。
  void cancel() override;

  // 返回锁内复制的名称，查明名称前可用全局标识代替。
  std::string get_local_image_name() const;

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v                                           (error)
   * PREPARE_LOCAL_IMAGE  * * * * * * * * * * * * * * * * * *
   *    |                                                   *
   *    v                                           (error) *
   * PREPARE_REMOTE_IMAGE * * * * * * * * * * * * * * * * * *
   *    |                                                   *
   *    v                                           (error) *
   * OPEN_REMOTE_IMAGE  * * * * * * * * * * * * * * * * * * *
   *    |                                                   *
   *    |                                                   *
   *    \----> CREATE_LOCAL_IMAGE * * * * * * * * * * * *   *
   *    |         |       ^                             *   *
   *    |         |       .                             *   *
   *    |         v       . (image DNE)                 *   *
   *    \----> OPEN_LOCAL_IMAGE * * * * * * * * * * * * *   *
   *              |                                     *   *
   *              |                                     *   *
   *              v                                     *   *
   *           PREPARE_REPLAY * * * * * * * * * * * * * *   *
   *              |                                     *   *
   *              |                                     *   *
   *              v (skip if not needed)                *   *
   *           IMAGE_SYNC * * * * * * * * * * * * * * * *   *
   *              |                                     *   *
   *              |                                     *   *
   *    /---------/                                     *   *
   *    |                                               *   *
   *    v                                               *   *
   * CLOSE_REMOTE_IMAGE < * * * * * * * * * * * * * * * *   *
   *    |                                                   *
   *    v                                                   *
   * <finish> < * * * * * * * * * * * * * * * * * * * * * * *
   *
   * @endverbatim
   */
  // 使用镜像服务的工作队列衔接异步操作。
  Threads<ImageCtxT>* m_threads;
  // 本地池承载待写入的副本。
  librados::IoCtx &m_local_io_ctx;
  // 远端池用于查找并打开复制源。
  librados::IoCtx &m_remote_io_ctx;
  // 由同步请求经实例监听器协调同步资格。
  InstanceWatcher<ImageCtxT> *m_instance_watcher;
  // 两端目录共用的关联键，各池内部镜像标识可以不同。
  std::string m_global_image_id;
  // 本地镜像站点在远端日志中登记客户端时使用的身份。
  std::string m_local_mirror_uuid;
  // 保存远端站点和对等端信息供角色与关联检查使用。
  RemotePoolMeta m_remote_pool_meta;
  // 传给远端日志读取器的缓存管理接口。
  ::journal::CacheManagerHandler *m_cache_manager_handler;
  // 克隆时查本地父池的站点标识，用于识别远端同步快照。
  PoolMetaCache* m_pool_meta_cache;
  // 可空的阶段通知接收者，不保存复制断点。
  ProgressContext *m_progress_ctx;
  // 调用方持有的输出槽，两端准备请求共同填充同一个模式构建器。
  StateBuilder<ImageCtxT>** m_state_builder;
  // 向上层单独传递重同步请求，即使准备返回成功也要检查。
  bool *m_do_resync;

  // 串行化名称发布、取消和同步请求引用的取得与撤销。
  mutable ceph::mutex m_lock;
  // 取消先于同步请求创建时，由同步入口检查这个标记。
  bool m_canceled = false;

  // 默认成功，跨远端关闭回调保留准备或同步错误。
  int m_ret_val = 0;

  // 状态查询可见的名称，只在锁内替换。
  std::string m_local_image_name;
  // 本地查询独占的暂存区，回调成功后才发布。
  std::string m_prepare_local_image_name;

  // 模式检查给出的同步需求，与同步请求是否在途分开记录。
  bool m_syncing = false;
  // 非空时持有额外引用，允许停止路径调用取消。
  ImageSync<ImageCtxT> *m_image_sync = nullptr;

  // 依据全局标识探测已有副本。
  void prepare_local_image();
  // 容许本地缺失，成功时发布查到的名称。
  void handle_prepare_local_image(int r);

  // 补齐远端身份、镜像模式和角色。
  void prepare_remote_image();
  // 根据两端主从关系决定能否使用该复制源。
  void handle_prepare_remote_image(int r);

  // 按远端池内标识打开源镜像。
  void open_remote_image();
  // 源可用后选择创建或打开本地副本。
  void handle_open_remote_image(int r);

  // 按回放策略打开本地镜像，有独占锁对象时显式请求接管。
  void open_local_image();
  // 区分本地消失、角色变化与其他打开错误。
  void handle_open_local_image(int r);

  // 将创建方式交给已选定的镜像模式。
  void create_local_image();
  // 新建成功也要经过本地打开和角色检查。
  void handle_create_local_image(int r);

  // 请求模式实现检查本地状态和同步需求。
  void prepare_replay();
  // 优先处理重同步与断连，再决定是否启动数据同步。
  void handle_prepare_replay(int r);

  // 在允许取消的窗口内发布同步子请求。
  void image_sync();
  // 撤销同步引用并释放同步点处理器。
  void handle_image_sync(int r);

  // 按回放模式决定是否保留远端句柄。
  void close_remote_image();
  // 以先前保存的业务结果结束准备。
  void handle_close_remote_image(int r);

  // 向可选接收者报告当前阶段。
  void update_progress(const std::string &description);
};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::BootstrapRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_BOOTSTRAP_REQUEST_H
