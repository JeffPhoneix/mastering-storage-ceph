// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/compat.h"
#include "BootstrapRequest.h"
#include "CreateImageRequest.h"
#include "OpenImageRequest.h"
#include "OpenLocalImageRequest.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "journal/Journaler.h"
#include "journal/Settings.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/internal.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/journal/Types.h"
#include "tools/rbd_mirror/BaseRequest.h"
#include "tools/rbd_mirror/ImageSync.h"
#include "tools/rbd_mirror/ProgressContext.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_replayer/PrepareLocalImageRequest.h"
#include "tools/rbd_mirror/image_replayer/PrepareRemoteImageRequest.h"
#include "tools/rbd_mirror/image_replayer/journal/StateBuilder.h"
#include "tools/rbd_mirror/image_replayer/journal/SyncPointHandler.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::" \
                           << "BootstrapRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {

using librbd::util::create_context_callback;
using librbd::util::unique_lock_name;

// 把两端池和输出槽绑定到同一轮启动，完成回调由可取消请求基类管理。
template <typename I>
BootstrapRequest<I>::BootstrapRequest(
    Threads<I>* threads,
    librados::IoCtx& local_io_ctx,
    librados::IoCtx& remote_io_ctx,
    InstanceWatcher<I>* instance_watcher,
    const std::string& global_image_id,
    const std::string& local_mirror_uuid,
    const RemotePoolMeta& remote_pool_meta,
    ::journal::CacheManagerHandler* cache_manager_handler,
    PoolMetaCache* pool_meta_cache,
    ProgressContext* progress_ctx,
    StateBuilder<I>** state_builder,
    bool* do_resync,
    Context* on_finish)
  : CancelableRequest("rbd::mirror::image_replayer::BootstrapRequest",
		      reinterpret_cast<CephContext*>(local_io_ctx.cct()),
                      on_finish),
    m_threads(threads),
    m_local_io_ctx(local_io_ctx),
    m_remote_io_ctx(remote_io_ctx),
    m_instance_watcher(instance_watcher),
    // 复制身份信息，后续异步查找不依赖调用者的字符串引用。
    m_global_image_id(global_image_id),
    m_local_mirror_uuid(local_mirror_uuid),
    m_remote_pool_meta(remote_pool_meta),
    m_cache_manager_handler(cache_manager_handler),
    m_pool_meta_cache(pool_meta_cache),
    m_progress_ctx(progress_ctx),
    // 将模式状态和重同步决定直接交给 ImageReplayer 持有。
    m_state_builder(state_builder),
    m_do_resync(do_resync),
    m_lock(ceph::make_mutex(unique_lock_name("BootstrapRequest::m_lock",
                                             this))) {
  dout(10) << dendl;
}

// 状态查询只观察已发布的同步对象。
template <typename I>
bool BootstrapRequest<I>::is_syncing() const {
  // 与同步完成时的清空操作互斥，避免读到已释放的引用。
  std::lock_guard locker{m_lock};
  return (m_image_sync != nullptr);
}

// 先探测本地，以便远端检查能识别已有副本的模式和角色。
template <typename I>
void BootstrapRequest<I>::send() {
  // 清除上一轮的重同步决定，避免本轮提前结束时误触发重建。
  *m_do_resync = false;

  prepare_local_image();
}

// 取消只在同步入口及在途同步中生效，其他阶段仍由原回调收尾。
template <typename I>
void BootstrapRequest<I>::cancel() {
  dout(10) << dendl;

  // 与同步入口共用锁，使取消不会落在检查标志与发布指针之间。
  std::lock_guard locker{m_lock};
  m_canceled = true;

  // 指针非空时，完成回调尚不能在锁内释放本请求持有的引用。
  if (m_image_sync != nullptr) {
    m_image_sync->cancel();
  }
}

// 在锁内复制名称，避免状态上报与本地查找回调同时访问字符串。
template <typename I>
std::string BootstrapRequest<I>::get_local_image_name() const {
  std::unique_lock locker{m_lock};
  return m_local_image_name;
}

// 查询本地副本的目录名和镜像元数据。
template <typename I>
void BootstrapRequest<I>::prepare_local_image() {
  dout(10) << dendl;
  // 先通报查找阶段，具体名称仍待目录返回。
  update_progress("PREPARE_LOCAL_IMAGE");

  {
    // 锁内设置占位名称，离开作用域后再发起异步查询。
    std::unique_lock locker{m_lock};
    m_local_image_name = m_global_image_id;
  }

  // 本轮首次探测必须从空槽开始，由查到模式的一端创建构建器。
  ceph_assert(*m_state_builder == nullptr);
  // 让查询回调写完暂存名称后再向状态读取者发布。
  auto ctx = create_context_callback<
    BootstrapRequest, &BootstrapRequest<I>::handle_prepare_local_image>(this);
  // 传入本地池和全局标识，查找不依赖可能变更的镜像名。
  auto req = image_replayer::PrepareLocalImageRequest<I>::create(
    m_local_io_ctx, m_global_image_id, &m_prepare_local_image_name,
    m_state_builder, m_threads->work_queue, ctx);
  // 发送后由本地准备回调决定是否继续。
  req->send();
}

// 本地不存在时仍可从远端元数据确定创建方式。
template <typename I>
void BootstrapRequest<I>::handle_prepare_local_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 成功必须已选定模式，失败则可能没有构建器。
  ceph_assert(r < 0 || *m_state_builder != nullptr);
  // 缺失只说明本地准备未找到所需记录，仍需核实远端。
  if (r == -ENOENT) {
    dout(10) << "local image does not exist" << dendl;
  } else if (r < 0) {
    // 其他错误不能据此推断应新建副本。
    derr << "error preparing local image for replay: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // image replayer will detect the name change (if any) at next
  // status update
  // 查找成功且名称有效时才在同一把锁下替换占位值。
  if (r >= 0 && !m_prepare_local_image_name.empty()) {
    std::unique_lock locker{m_lock};
    m_local_image_name = m_prepare_local_image_name;
  }

  // 让远端检查复用已有构建器或在本地缺失时补建。
  prepare_remote_image();
}

// 用同一全局标识查远端，同时提供本地站点的日志客户端身份。
template <typename I>
void BootstrapRequest<I>::prepare_remote_image() {
  dout(10) << dendl;
  update_progress("PREPARE_REMOTE_IMAGE");

  // 角色判定等待远端准备完成，不能仅凭本地记录开始回放。
  Context *ctx = create_context_callback<
    BootstrapRequest, &BootstrapRequest<I>::handle_prepare_remote_image>(this);
  // 远端请求可在构建器中留下日志读取器和客户端状态。
  auto req = image_replayer::PrepareRemoteImageRequest<I>::create(
    m_threads, m_local_io_ctx, m_remote_io_ctx, m_global_image_id,
    m_local_mirror_uuid, m_remote_pool_meta, m_cache_manager_handler,
    m_state_builder, ctx);
  // 即使已收到取消也继续探测，让上层有机会识别远端断链。
  req->send();
}

// 合并两端探测结果，先判定本地角色，再判定远端缺失和来源资格。
template <typename I>
void BootstrapRequest<I>::handle_prepare_remote_image(int r) {
  dout(10) << "r=" << r << dendl;

  auto state_builder = *m_state_builder;
  // 已有构建器时，远端准备即使失败也应填好站点身份。
  ceph_assert(state_builder == nullptr ||
              !state_builder->remote_mirror_uuid.empty());

  // 本地已是主镜像时优先通知上层停止启动，避免反向写入。
  if (state_builder != nullptr && state_builder->is_local_primary()) {
    dout(5) << "local image is primary" << dendl;
    finish(-ENOMSG);
    return;
  } else if (r == -ENOENT || state_builder == nullptr) {
    // 没有构建器也进入缺失分支，即使传回的错误并非 ENOENT。
    dout(10) << "remote image does not exist";
    if (state_builder != nullptr) {
      *_dout << ": "
             << "local_image_id=" << state_builder->local_image_id  << ", "
             << "remote_image_id=" << state_builder->remote_image_id << ", "
             << "is_linked=" << state_builder->is_linked();
    }
    *_dout << dendl;

    // TODO need to support multiple remote images
    // 只有已知远端标识为空且本地为空或确有关联，才发出断链信号。
    if (state_builder != nullptr &&
        state_builder->remote_image_id.empty() &&
        (state_builder->local_image_id.empty() ||
         state_builder->is_linked())) {
      // both images doesn't exist or local image exists and is non-primary
      // and linked to the missing remote image
      // 上层先标记删除，停机时还会核对本地标识再决定是否移入回收站。
      finish(-ENOLINK);
    } else {
      // 普通缺失不授权删除一个无法确认关联的本地副本。
      finish(-ENOENT);
    }
    return;
  } else if (r < 0) {
    // 其余远端准备错误按原码交给启动路径。
    derr << "error preparing remote image for replay: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 非主源仍可能包含已关联副本尚未回放的降级事件。
  if (!state_builder->is_remote_primary()) {
    ceph_assert(!state_builder->remote_image_id.empty());
    // 没有本地副本时不能用非主源建立新关系。
    if (state_builder->local_image_id.empty()) {
      dout(10) << "local image does not exist and remote image is not primary"
               << dendl;
      finish(-EREMOTEIO);
      return;
    } else if (!state_builder->is_linked()) {
      // 已有副本若与该非主源没有关联，也不能接收其降级事件。
      dout(10) << "local image is unlinked and remote image is not primary"
               << dendl;
      finish(-EREMOTEIO);
      return;
    }
    // if the local image is linked to the remote image, we ignore that
    // the remote image is not primary so that we can replay demotion
  }

  // 通过角色检查后才占用远端镜像句柄。
  open_remote_image();
}

// 打开源镜像供本地创建、同步或后续快照回放使用。
template <typename I>
void BootstrapRequest<I>::open_remote_image() {
  ceph_assert(*m_state_builder != nullptr);
  auto remote_image_id = (*m_state_builder)->remote_image_id;
  dout(15) << "remote_image_id=" << remote_image_id << dendl;

  update_progress("OPEN_REMOTE_IMAGE");

  auto ctx = create_context_callback<
    BootstrapRequest<I>,
    &BootstrapRequest<I>::handle_open_remote_image>(this);
  ceph_assert(*m_state_builder != nullptr);
  // 传入 false 以非只读方式打开，句柄写入构建器供后续阶段复用。
  OpenImageRequest<I> *request = OpenImageRequest<I>::create(
    m_remote_io_ctx, &(*m_state_builder)->remote_image_ctx, remote_image_id,
    false, ctx);
  // 等异步打开成功后再读取源镜像属性。
  request->send();
}

// 按本地标识是否存在选择下一步。
template <typename I>
void BootstrapRequest<I>::handle_open_remote_image(int r) {
  dout(15) << "r=" << r << dendl;

  ceph_assert(*m_state_builder != nullptr);
  // 打开失败时子请求已清空输出槽，无需再关闭源句柄。
  if (r < 0) {
    derr << "failed to open remote image: " << cpp_strerror(r) << dendl;
    ceph_assert((*m_state_builder)->remote_image_ctx == nullptr);
    finish(r);
    return;
  }

  // 未查到本地标识时先按远端属性创建副本。
  if ((*m_state_builder)->local_image_id.empty()) {
    create_local_image();
    return;
  }

  // 已有标识也必须经本地打开流程验证可接管性。
  open_local_image();
}

// 用专门的本地请求安装回放策略并检查写入资格。
template <typename I>
void BootstrapRequest<I>::open_local_image() {
  ceph_assert(*m_state_builder != nullptr);
  auto local_image_id = (*m_state_builder)->local_image_id;

  dout(15) << "local_image_id=" << local_image_id << dendl;

  update_progress("OPEN_LOCAL_IMAGE");

  Context *ctx = create_context_callback<
    BootstrapRequest<I>, &BootstrapRequest<I>::handle_open_local_image>(
      this);
  // 将本地句柄直接写入构建器，后续准备会使用同一个上下文。
  OpenLocalImageRequest<I> *request = OpenLocalImageRequest<I>::create(
    m_local_io_ctx, &(*m_state_builder)->local_image_ctx, local_image_id,
    m_threads->work_queue, ctx);
  // 接管结果以回调为准，指针暂时非空并不表示已通过角色检查。
  request->send();
}

// 决定本地打开失败后是补建副本还是结束启动。
template <typename I>
void BootstrapRequest<I>::handle_open_local_image(int r) {
  dout(15) << "r=" << r << dendl;

  ceph_assert(*m_state_builder != nullptr);
  auto local_image_ctx = (*m_state_builder)->local_image_ctx;
  // 失败路径必须已撤回句柄，避免后续误用半打开的镜像。
  ceph_assert((r >= 0 && local_image_ctx != nullptr) ||
              (r < 0 && local_image_ctx == nullptr));

  // 探测与打开之间本地记录可能消失，此时回到创建阶段。
  if (r == -ENOENT) {
    dout(10) << "local image missing" << dendl;
    create_local_image();
    return;
  } else if (r == -EREMOTEIO) {
    // 单独保留角色冲突错误，等远端资源处理完再通知上层。
    dout(10) << "local image is primary -- skipping image replay" << dendl;
    m_ret_val = r;
    close_remote_image();
    return;
  } else if (r < 0) {
    // 其他失败也需先保存原始原因，再进入远端收尾。
    derr << "failed to open local image: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_remote_image();
    return;
  }

  // 本地已可供回放，继续检查模式特有的同步状态。
  prepare_replay();
}

// 让日志或快照实现分别判断重同步与本轮同步需求。
template <typename I>
void BootstrapRequest<I>::prepare_replay() {
  dout(10) << dendl;
  update_progress("PREPARE_REPLAY");

  ceph_assert(*m_state_builder != nullptr);
  auto ctx = create_context_callback<
    BootstrapRequest<I>, &BootstrapRequest<I>::handle_prepare_replay>(this);
  // 两个输出分别决定上层重建和当前请求内的数据同步。
  auto request = (*m_state_builder)->create_prepare_replay_request(
    m_local_mirror_uuid, m_progress_ctx, m_do_resync, &m_syncing, ctx);
  request->send();
}

// 按优先级消费准备结果，只有普通同步需求会在此启动 ImageSync。
template <typename I>
void BootstrapRequest<I>::handle_prepare_replay(int r) {
  dout(10) << "r=" << r << dendl;

  // 检查失败时忽略尚未确认的输出标志。
  if (r < 0) {
    derr << "failed to prepare local replay: " << cpp_strerror(r) << dendl;
    // 保留模式检查的错误，关闭阶段不能把它改成成功。
    m_ret_val = r;
    close_remote_image();
    return;
  } else if (*m_do_resync) {
    // 上层会检查重同步标记并在停机阶段处置旧副本。
    dout(10) << "local image resync requested" << dendl;
    close_remote_image();
    return;
  } else if ((*m_state_builder)->is_disconnected()) {
    // 断连时跳过数据同步，把进一步判断留给远端日志初始化。
    dout(10) << "client flagged disconnected -- skipping bootstrap" << dendl;
    // The caller is expected to detect disconnect initializing remote journal.
    m_ret_val = 0;
    close_remote_image();
    return;
  } else if (m_syncing) {
    // 日志客户端处于同步态且本地标签指向该远端时，先补齐镜像数据。
    dout(10) << "local image still syncing to remote image" << dendl;
    image_sync();
    return;
  }

  // 无需同步时直接按模式交还远端资源。
  close_remote_image();
}

// 交由模式实现建立本地镜像及其关联记录。
template <typename I>
void BootstrapRequest<I>::create_local_image() {
  dout(10) << dendl;
  update_progress("CREATE_LOCAL_IMAGE");

  ceph_assert(*m_state_builder != nullptr);
  auto ctx = create_context_callback<
    BootstrapRequest<I>,
    &BootstrapRequest<I>::handle_create_local_image>(this);
  // 克隆时借助父池元数据检查是否仍有面向本端的同步快照。
  auto request = (*m_state_builder)->create_local_image_request(
    m_threads, m_local_io_ctx, m_global_image_id, m_pool_meta_cache,
    m_progress_ctx, ctx);
  // 由模式请求完成登记与创建后，再尝试打开新副本。
  request->send();
}

// 创建后仍须打开并检查角色，快照模式允许镜像不支持独占锁。
template <typename I>
void BootstrapRequest<I>::handle_create_local_image(int r) {
  dout(15) << "r=" << r << dendl;

  // 创建失败时源镜像已打开，需经过统一收尾。
  if (r < 0) {
    if (r == -ENOENT) {
      dout(10) << "parent image does not exist" << dendl;
    } else {
      derr << "failed to create local image: " << cpp_strerror(r) << dendl;
    }
    // 保留包括父镜像缺失在内的创建错误。
    m_ret_val = r;
    close_remote_image();
    return;
  }

  // 使用创建请求写回的本地标识重新打开。
  open_local_image();
}

// 串行检查取消并发布可供停止路径访问的同步对象。
template <typename I>
void BootstrapRequest<I>::image_sync() {
  // 持锁直到额外引用就绪，避免取消线程漏掉新建请求。
  std::unique_lock locker{m_lock};
  // 若停止先到，释放锁后再进入可能触发上层回调的关闭路径。
  if (m_canceled) {
    locker.unlock();

    // 用取消码结束这一轮，不创建同步点处理器。
    m_ret_val = -ECANCELED;
    dout(10) << "request canceled" << dendl;
    close_remote_image();
    return;
  }

  dout(15) << dendl;
  // 每轮最多允许一个在途同步请求。
  ceph_assert(m_image_sync == nullptr);

  auto state_builder = *m_state_builder;
  // 由日志模式提供同步点读写接口，供复制过程记录进度。
  auto sync_point_handler = state_builder->create_sync_point_handler();

  Context *ctx = create_context_callback<
    BootstrapRequest<I>, &BootstrapRequest<I>::handle_image_sync>(this);
  // 把两端已打开的镜像和同步点接口交给 ImageSync。
  m_image_sync = ImageSync<I>::create(
    m_threads, state_builder->local_image_ctx, state_builder->remote_image_ctx,
    m_local_mirror_uuid, sync_point_handler, m_instance_watcher,
    m_progress_ctx, ctx);
  // 另持一份引用直到完成回调，锁外上报进度和发送请求。
  m_image_sync->get();
  locker.unlock();

  update_progress("IMAGE_SYNC");
  // 发送前锁已释放，取消可能先于发送到达子请求。
  m_image_sync->send();
}

// 同步结束后先撤销可取消对象，再交还远端资源。
template <typename I>
void BootstrapRequest<I>::handle_image_sync(int r) {
  dout(15) << "r=" << r << dendl;

  {
    // 与取消和状态查询互斥，在同一临界区释放引用并清空指针。
    std::lock_guard locker{m_lock};
    m_image_sync->put();
    m_image_sync = nullptr;

    // 同步子请求已结束，构建器可销毁本轮同步点接口。
    (*m_state_builder)->destroy_sync_point_handler();
  }

  // 取消与复制失败均保留负返回码，成功沿用默认值。
  if (r < 0) {
    if (r == -ECANCELED) {
      dout(10) << "request canceled" << dendl;
    } else {
      derr << "failed to sync remote image: " << cpp_strerror(r) << dendl;
    }
    m_ret_val = r;
  }

  // 同步完成仍须根据持续回放的需求决定源句柄去留。
  close_remote_image();
}

// 快照回放继续使用远端镜像，日志回放可以在此关闭它。
template <typename I>
void BootstrapRequest<I>::close_remote_image() {
  // 需要保留句柄时即使准备失败也交由上层通过构建器收尾。
  if ((*m_state_builder)->replay_requires_remote_image()) {
    finish(m_ret_val);
    return;
  }

  dout(15) << dendl;

  update_progress("CLOSE_REMOTE_IMAGE");

  // 关闭完成回调负责最终通知，避免提交关闭后提前结束。
  auto ctx = create_context_callback<
    BootstrapRequest<I>,
    &BootstrapRequest<I>::handle_close_remote_image>(this);
  ceph_assert(*m_state_builder != nullptr);
  // 让构建器管理远端句柄的撤回。
  (*m_state_builder)->close_remote_image(ctx);
}

// 关闭异常只记日志，不覆盖先前的准备或同步结果。
template <typename I>
void BootstrapRequest<I>::handle_close_remote_image(int r) {
  dout(15) << "r=" << r << dendl;

  // 当前关闭请求会吸收底层错误，此分支仅处理构建器另行返回的失败。
  if (r < 0) {
    derr << "error encountered closing remote image: " << cpp_strerror(r)
         << dendl;
  }

  // 将保存的结果送回 ImageReplayer 的启动回调。
  finish(m_ret_val);
}

// 报告阶段名称，复制断点另由同步点接口维护。
template <typename I>
void BootstrapRequest<I>::update_progress(const std::string &description) {
  dout(15) << description << dendl;

  // 未提供进度接收者时不影响请求推进。
  if (m_progress_ctx) {
    m_progress_ctx->update_progress(description);
  }
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::BootstrapRequest<librbd::ImageCtx>;
