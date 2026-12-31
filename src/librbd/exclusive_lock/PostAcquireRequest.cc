// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/exclusive_lock/PostAcquireRequest.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_types.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/ImageWatcher.h"
#include "librbd/Journal.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/image/RefreshRequest.h"
#include "librbd/journal/Policy.h"
#include "librbd/PluginRegistry.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::exclusive_lock::PostAcquireRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace exclusive_lock {

using util::create_async_context_callback;
using util::create_context_callback;
using util::create_rados_callback;

// 为同一次底层取锁绑定持锁阶段通知与最终完成通知。
template <typename I>
PostAcquireRequest<I>* PostAcquireRequest<I>::create(I &image_ctx,
                                                     Context *on_acquire,
                                                     Context *on_finish) {
  return new PostAcquireRequest(image_ctx, on_acquire, on_finish);
}

// 保留可直接触发的中间回调，把最终回调转到镜像工作队列。
template <typename I>
PostAcquireRequest<I>::PostAcquireRequest(I &image_ctx, Context *on_acquire,
                                          Context *on_finish)
  : m_image_ctx(image_ctx),
    m_on_acquire(on_acquire),
    m_on_finish(create_async_context_callback(image_ctx, on_finish)),
    // 两种资源均按需创建，尚未启用时用空指针表示。
    m_object_map(nullptr), m_journal(nullptr), m_error_result(0) {
}

// 覆盖尚未发布资源就因刷新或打开映射失败而退出的路径。
template <typename I>
PostAcquireRequest<I>::~PostAcquireRequest() {
  // 已发布时已通知镜像状态机，只有此前退出才需补发。
  if (!m_prepare_lock_completed) {
    // 解除取锁准备对后续镜像动作的阻塞。
    m_image_ctx.state->handle_prepare_lock_complete();
  }
  // 中间通知若尚未发出就直接销毁，避免误报持锁阶段已就绪。
  delete m_on_acquire;
}

// 先确认本地元数据仍能反映新持锁者应启用的特性。
template <typename I>
void PostAcquireRequest<I>::send() {
  // 后续是否打开对象映射和日志取决于刷新结果。
  send_refresh();
}

// 只在镜像状态记录了待刷新变化时重新加载元数据。
template <typename I>
void PostAcquireRequest<I>::send_refresh() {
  // 若本地视图仍有效，就无需再次读取镜像头。
  if (!m_image_ctx.state->is_refresh_required()) {
    // 使用现有特性位决定是否加载对象映射。
    send_open_object_map();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PostAcquireRequest<I>;
  // 通过工作队列接收刷新结果，避免沿刷新内部的持锁栈继续。
  Context *ctx = create_async_context_callback(
    m_image_ctx, create_context_callback<klass, &klass::handle_refresh>(this));

  // ImageState is blocked waiting for lock to complete -- safe to directly
  // refresh
  // 标明当前正在取锁且允许刷新父镜像，避免将刷新排到自身后面。
  image::RefreshRequest<I> *req = image::RefreshRequest<I>::create(
    m_image_ctx, true, false, ctx);
  // 直接启动刷新，由回调决定能否继续初始化。
  req->send();
}

// 区分可延后处理的动态禁锁和导致本次接管失败的刷新错误。
template <typename I>
void PostAcquireRequest<I>::handle_refresh(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 取锁期间发现特性被关闭时，本次刷新暂留锁特性并提示稍后重试。
  if (r == -ERESTART) {
    // next issued IO or op will (re)-refresh the image and shut down lock
    ldout(cct, 5) << "exclusive lock dynamically disabled" << dendl;
    // 本轮仍继续初始化，由后续请求触发重新刷新和关闭。
    r = 0;
  // 其他刷新失败意味着不能依据当前视图接管资源。
  } else if (r < 0) {
    lderr(cct) << "failed to refresh image: " << cpp_strerror(r) << dendl;
    // 先记录刷新错误，使回滚和最终通知保留同一原因。
    save_result(r);
    // 此时尚未发布资源，撤销入口后由析构补完准备动作。
    revert();
    // 结束请求，跳过映射、日志和插件初始化。
    finish();
    return;
  }

  // 刷新可用后先准备日志回放可能依赖的映射。
  send_open_object_map();
}

// 通知锁管理器进入持锁准备阶段，随后决定是否启动日志回放。
template <typename I>
void PostAcquireRequest<I>::send_open_journal() {
  // alert caller that we now own the exclusive lock
  // 独占锁由此进入可接受内部操作的阶段，尚未解除此前的读写限制。
  m_on_acquire->complete(0);
  // 完成操作已消费回调，析构时不得再次销毁。
  m_on_acquire = nullptr;

  bool journal_enabled;
  {
    // 共享持有镜像锁，在同一视图中读取特性与日志策略。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    // 镜像启用日志且当前策略未禁用日志才需要打开。
    journal_enabled = (m_image_ctx.test_features(RBD_FEATURE_JOURNALING,
                                                 m_image_ctx.image_lock) &&
                       !m_image_ctx.get_journal_policy()->journal_disabled());
  }
  // 不使用日志时仍要发布可能已打开的对象映射。
  if (!journal_enabled) {
    // 先让镜像看到映射并结束准备状态。
    apply();
    // 跳过日志打开与标签分配，直接通知插件。
    send_process_plugin_acquire_lock();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PostAcquireRequest<I>;
  // 由打开回调判断日志是否已经可用。
  Context *ctx = create_context_callback<klass, &klass::handle_open_journal>(
    this);
  // 创建本轮持锁使用的日志实例，暂由请求保留。
  m_journal = m_image_ctx.create_journal();

  // journal playback requires object map (if enabled) and itself
  // 回放可能访问镜像上的映射和日志，必须先发布两者。
  apply();

  // 打开日志并等待其达到稳定状态，再决定是否分配标签。
  m_journal->open(ctx);
}

// 根据打开结果选择继续初始化或逆序清理。
template <typename I>
void PostAcquireRequest<I>::handle_open_journal(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 保存打开错误，后续关闭结果不可替代它。
  save_result(r);
  // 日志已发布，打开失败也要执行关闭流程。
  if (r < 0) {
    lderr(cct) << "failed to open journal: " << cpp_strerror(r) << dendl;
    // 从日志开始清理，再关闭回放可能访问的映射。
    send_close_journal();
    return;
  }

  // 打开成功后由策略确定本次写入的日志标签。
  send_allocate_journal_tag();
}

// 把持锁时的标签分配交给镜像当前的日志策略。
template <typename I>
void PostAcquireRequest<I>::send_allocate_journal_tag() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  // 共享持锁访问策略，防止调用期间策略被替换。
  std::shared_lock image_locker{m_image_ctx.image_lock};
  using klass = PostAcquireRequest<I>;
  // 将当前日志传给回调适配器，标签结果交回本请求。
  Context *ctx = create_context_callback<
    klass, &klass::handle_allocate_journal_tag>(this, m_journal);
  // 标准策略会检查本地标签所有权，再决定是否分配本地标签。
  m_image_ctx.get_journal_policy()->allocate_tag_on_lock(ctx);
}

// 只有策略完成标签准备才允许插件进入持锁状态。
template <typename I>
void PostAcquireRequest<I>::handle_allocate_journal_tag(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 保留策略返回的首个错误，例如本地无标签所有权。
  save_result(r);
  // 标签申请失败时尚未执行插件的持锁钩子。
  if (r < 0) {
    lderr(cct) << "failed to allocate journal tag: " << cpp_strerror(r)
               << dendl;
    // 直接关闭日志，无需先回退插件。
    send_close_journal();
    return;
  }

  // 标签准备就绪，继续等待插件初始化。
  send_process_plugin_acquire_lock();
}

// 汇集本轮持锁涉及的全部插件回调。
template <typename I>
void PostAcquireRequest<I>::send_process_plugin_acquire_lock() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PostAcquireRequest<I>;
  // 将插件汇总结果接到提交或回退分支。
  Context *ctx = create_context_callback<
    klass, &klass::handle_process_plugin_acquire_lock>(this);
  // 注册表逐个调用持锁钩子，等所有子回调完成再通知本请求。
  m_image_ctx.plugin_registry->acquired_exclusive_lock(ctx);
}

// 插件初始化是报告接管成功前的最后一步。
template <typename I>
void PostAcquireRequest<I>::handle_process_plugin_acquire_lock(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 先保存插件错误，供后续清理完成后上报。
  save_result(r);
  // 部分插件可能已经成功，不能直接丢弃底层资源。
  if (r < 0) {
    lderr(cct) << "failed to process plugins: " << cpp_strerror(r)
               << dendl;
    // 先调用释放钩子，让插件在日志和映射仍可用时回退。
    send_process_plugin_release_lock();
    return;
  }

  // 成功交回控制权后，独占锁才会通知其他客户端并解除读写限制。
  finish();
}

// 为失败的插件初始化发起配对清理。
template <typename I>
void PostAcquireRequest<I>::send_process_plugin_release_lock() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PostAcquireRequest<I>;
  // 汇总释放结果后再开始关闭底层资源。
  Context *ctx = create_context_callback<
    klass, &klass::handle_process_plugin_release_lock>(this);
  // 注册表对所有钩子发起释放准备，覆盖已部分成功的插件。
  m_image_ctx.plugin_registry->prerelease_exclusive_lock(ctx);
}

// 插件回退失败也要继续关闭日志和对象映射。
template <typename I>
void PostAcquireRequest<I>::handle_process_plugin_release_lock(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 已记录的插件初始化错误优先于清理错误。
  save_result(r);
  // 释放钩子错误仅作记录，不在这里提前返回。
  if (r < 0) {
    lderr(cct) << "failed to release plugins: " << cpp_strerror(r)
               << dendl;
  }
  // 插件钩子已全部返回，可转入日志清理。
  send_close_journal();
}

// 在回滚链上先结束日志活动，再处理对象映射。
template <typename I>
void PostAcquireRequest<I>::send_close_journal() {
  // 未启用日志的插件失败路径没有日志需要关闭。
  if (m_journal == nullptr) {
    // 直接检查是否存在待关闭的映射。
    send_close_object_map();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PostAcquireRequest<I>;
  // 等日志关闭回调到达后才进入映射清理。
  Context *ctx = create_context_callback<klass, &klass::handle_close_journal>(
    this);
  // 关闭日志时还会移除对象分派链上的日志层。
  m_journal->close(ctx);
}

// 保留原始接管错误并继续回退映射。
template <typename I>
void PostAcquireRequest<I>::handle_close_journal(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 关闭结果按首错规则合并，不会冲掉较早的故障。
  save_result(r);
  // 关闭失败也不能跳过映射和引用清理。
  if (r < 0) {
    lderr(cct) << "failed to close journal: " << cpp_strerror(r) << dendl;
  }

  // 日志阶段已经结束，继续处理仍挂在镜像上的映射。
  send_close_object_map();
}

// 按镜像特性准备当前可写版本的对象映射。
template <typename I>
void PostAcquireRequest<I>::send_open_object_map() {
  // 未启用对象映射时不创建空映射占位。
  if (!m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP)) {
    // 没有对象映射也可独立进入日志初始化。
    send_open_journal();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PostAcquireRequest<I>;
  // 将映射加载结果接到降级或回滚判断。
  Context *ctx = create_context_callback<klass, &klass::handle_open_object_map>(
    this);

  // 无快照标识选中镜像当前版本，不加载某个历史快照的映射。
  m_object_map = m_image_ctx.create_object_map(CEPH_NOSNAP);
  // 异步打开映射，等待锁定和加载路径返回。
  m_object_map->open(ctx);
}

// 映射过大允许无映射继续，其他打开错误终止本次接管。
template <typename I>
void PostAcquireRequest<I>::handle_open_object_map(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 打开失败的实例不能发布给镜像或用于回放。
  if (r < 0) {
    lderr(cct) << "failed to open object map: " << cpp_strerror(r) << dendl;
    // 归还创建时取得的引用，并清空指针防止回滚重复归还。
    m_object_map->put();
    m_object_map = nullptr;

    // 对象数量超限且已成功标记映射无效时返回 -EFBIG，允许不带映射继续。
    if (r != -EFBIG) {
      // 其余错误必须传回锁管理器，不能静默降级。
      save_result(r);
      // 撤销资源入口，此时尚未触发中间持锁通知。
      revert();
      // 提前结束，由析构回收未消费的中间回调。
      finish();
      return;
    }
  }

  // 映射可用或允许降级时均继续判断日志策略。
  send_open_journal();
}

// 回滚的最后一个异步阶段负责关闭当前版本的对象映射。
template <typename I>
void PostAcquireRequest<I>::send_close_object_map() {
  // 未创建映射或此前已因过大而丢弃时可直接收尾。
  if (m_object_map == nullptr) {
    // 即使映射为空也要撤回可能已发布的日志并归还引用。
    revert();
    // 回传此前保存的错误，不再等待映射回调。
    finish();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << dendl;

  using klass = PostAcquireRequest<I>;
  // 将关闭结果交给最终撤销路径。
  Context *ctx = create_context_callback<
    klass, &klass::handle_close_object_map>(this);
  // 当前版本的映射会等待在途更新结束后再请求解除映射锁。
  m_object_map->close(ctx);
}

// 映射关闭回调到达后完成本地资源回滚。
template <typename I>
void PostAcquireRequest<I>::handle_close_object_map(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 关闭映射的错误只记录，不替换引发回退的错误。
  if (r < 0) {
    lderr(cct) << "failed to close object map: " << cpp_strerror(r) << dendl;
  }

  // 先断开镜像上的入口并归还引用。
  revert();
  // 通知上层接管失败，由锁管理器处理底层锁。
  finish();
}

// 在一个写临界区发布成对资源，再结束镜像准备动作。
template <typename I>
void PostAcquireRequest<I>::apply() {
  {
    // 排除并发读取和替换，避免读者看到只更新了一半的资源。
    std::unique_lock image_locker{m_image_ctx.image_lock};
    // 确认没有旧映射会被覆盖，未启用时发布空指针。
    ceph_assert(m_image_ctx.object_map == nullptr);
    m_image_ctx.object_map = m_object_map;

    // 同样要求旧日志已经移除，回放将使用此次安装的实例。
    ceph_assert(m_image_ctx.journal == nullptr);
    m_image_ctx.journal = m_journal;
  }

  // 先记下已完成，避免请求析构时再次结束同一动作。
  m_prepare_lock_completed = true;
  // 离开镜像写锁后恢复状态队列，此时日志打开仍可能尚未开始。
  m_image_ctx.state->handle_prepare_lock_complete();
}

// 接管失败时撤回镜像资源，并释放本请求持有的引用。
template <typename I>
void PostAcquireRequest<I>::revert() {
  // 独占镜像锁，使读取者不能在清空入口期间取得待释放实例。
  std::unique_lock image_locker{m_image_ctx.image_lock};
  // 先同时断开两个入口，再归还非空资源的引用。
  m_image_ctx.object_map = nullptr;
  m_image_ctx.journal = nullptr;

  // 仅已成功保留的映射需要归还，过大降级路径已提前清空。
  if (m_object_map) {
    m_object_map->put();
  }
  // 日志未启用或尚未创建时无需归还。
  if (m_journal) {
    m_journal->put();
  }

  // 只有已记录接管错误的路径才允许撤销资源。
  ceph_assert(m_error_result < 0);
}

// 向独占锁异步报告最终结果并销毁一次性请求。
template <typename I>
void PostAcquireRequest<I>::finish() {
  // 工作队列将收到成功或最先保存的失败结果。
  m_on_finish->complete(m_error_result);
  // 析构负责补齐提前退出时未完成的准备动作。
  delete this;
}

} // namespace exclusive_lock
} // namespace librbd

template class librbd::exclusive_lock::PostAcquireRequest<librbd::ImageCtx>;
