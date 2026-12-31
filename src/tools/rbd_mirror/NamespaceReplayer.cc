// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "NamespaceReplayer.h"
#include "common/Formatter.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/Utils.h"
#include "librbd/api/Config.h"
#include "librbd/api/Mirror.h"
#include "librbd/asio/ContextWQ.h"
#include "ServiceDaemon.h"
#include "Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::NamespaceReplayer: " \
                           << this << " " << __func__ << ": "

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

namespace rbd {
namespace mirror {

using ::operator<<;

namespace {

const std::string SERVICE_DAEMON_LOCAL_COUNT_KEY("image_local_count");
const std::string SERVICE_DAEMON_REMOTE_COUNT_KEY("image_remote_count");

} // anonymous namespace

// 为同一镜像关系隔离两端命名空间，后续组件共用这对上下文。
template <typename I>
NamespaceReplayer<I>::NamespaceReplayer(
    const std::string &local_name,
    const std::string &remote_name,
    librados::IoCtx &local_io_ctx, librados::IoCtx &remote_io_ctx,
    const std::string &local_mirror_uuid,
    const std::string& local_mirror_peer_uuid,
    const RemotePoolMeta& remote_pool_meta,
    Threads<I> *threads,
    Throttler<I> *image_sync_throttler,
    Throttler<I> *image_deletion_throttler,
    ServiceDaemon<I> *service_daemon,
    journal::CacheManagerHandler *cache_manager_handler,
    PoolMetaCache* pool_meta_cache) :
  m_local_namespace_name(local_name),
  m_remote_namespace_name(remote_name),
  // 分开保存本地池身份、本地配置的对等端身份和远端轮询结果。
  m_local_mirror_uuid(local_mirror_uuid),
  m_local_mirror_peer_uuid(local_mirror_peer_uuid),
  m_remote_pool_meta(remote_pool_meta),
  // 线程和两种限流额度由池层提供，多个命名空间共享。
  m_threads(threads), m_image_sync_throttler(image_sync_throttler),
  m_image_deletion_throttler(image_deletion_throttler),
  m_service_daemon(service_daemon),
  m_cache_manager_handler(cache_manager_handler),
  m_pool_meta_cache(pool_meta_cache),
  m_lock(ceph::make_mutex(librbd::util::unique_lock_name(
      "rbd::mirror::NamespaceReplayer " + local_name, this))),
  // 本地监听器清空来源 UUID，远端监听器保留它。
  m_local_pool_watcher_listener(this, true),
  m_remote_pool_watcher_listener(this, false),
  m_image_map_listener(this) {
  dout(10) << "local_name=" << local_name
           << ", remote_name="  << remote_name
           << ", local_mirror_uuid=" << m_local_mirror_uuid
           << dendl;

  // 先复制再设命名空间，避免改变池线程枚举其他空间时使用的上下文。
  m_local_io_ctx.dup(local_io_ctx);
  m_local_io_ctx.set_namespace(local_name);
  // 远端使用映射后的名称，两端无需同名。
  m_remote_io_ctx.dup(remote_io_ctx);
  m_remote_io_ctx.set_namespace(remote_name);
}

// 任一活动组件报告封禁就让池层停止当前连接。
template <typename I>
bool NamespaceReplayer<I>::is_blocklisted() const {
  // 锁内检查可选观察器，避免与退出领导角色时释放指针交错。
  std::lock_guard locker{m_lock};
  // 实例始终参与检查，跟随者可以没有两侧目录观察器。
  return m_instance_replayer->is_blocklisted() ||
         (m_local_pool_watcher &&
          m_local_pool_watcher->is_blocklisted()) ||
         (m_remote_pool_watcher &&
          m_remote_pool_watcher->is_blocklisted());
}

// 初始化只建立接收任务所需的实例服务。
template <typename I>
void NamespaceReplayer<I>::init(Context *on_finish) {
  dout(20) << dendl;

  // 持锁登记完成回调，防止启停过程覆盖同一个槽位。
  std::lock_guard locker{m_lock};

  // 此前的初始化或关闭必须已交还回调。
  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;

  // 先建立本地状态写入路径，再逐步接入远端和实例。
  init_local_status_updater();
}


// 根据是否已持有分配表选择完整退出或直接停止实例。
template <typename I>
void NamespaceReplayer<I>::shut_down(Context *on_finish) {
  dout(20) << dendl;

  {
    // 持锁保存唯一的关闭回调并检查领导资源。
    std::lock_guard locker{m_lock};

    ceph_assert(m_on_finish == nullptr);
    m_on_finish = on_finish;

    // 跟随者没有分配表，可以直接停止所持镜像。
    if (!m_image_map) {
      stop_instance_replayer();
      return;
    }
  }

  // 领导资源清退后重新取锁，继续同一条实例关闭链。
  auto ctx = new LambdaContext(
      [this] (int r) {
        std::lock_guard locker{m_lock};
        stop_instance_replayer();
      });
  // 锁外发起释放，内部关闭删除器时需要再次取锁。
  handle_release_leader(ctx);
}

template <typename I>
void NamespaceReplayer<I>::print_status(Formatter *f)
{
  dout(20) << dendl;

  ceph_assert(f);

  std::lock_guard locker{m_lock};

  f->open_object_section("namespace_replayer_status");
  f->dump_string("local_namespace", m_local_namespace_name);
  f->dump_string("remote_namespace", m_remote_namespace_name);

  m_instance_replayer->print_status(f);

  if (m_image_deleter) {
    f->open_object_section("image_deleter");
    m_image_deleter->print_status(f);
    f->close_section();
  }

  f->close_section(); // namespace_replayer_status
}

// 恢复本命名空间内已分配镜像的回放。
template <typename I>
void NamespaceReplayer<I>::start()
{
  dout(20) << dendl;

  // 持锁保持实例管理器有效，启动由它逐镜像发起。
  std::lock_guard locker{m_lock};

  m_instance_replayer->start();
}

// 手动暂停回放，仍保留分配和实例通信能力。
template <typename I>
void NamespaceReplayer<I>::stop()
{
  dout(20) << dendl;

  // 锁内交给实例管理器异步停止，此入口不等待结束。
  std::lock_guard locker{m_lock};

  m_instance_replayer->stop();
}

// 对已分配的镜像重新发起回放。
template <typename I>
void NamespaceReplayer<I>::restart()
{
  dout(20) << dendl;

  // 保护实例指针，重启时由实例层清除手动暂停标志。
  std::lock_guard locker{m_lock};

  m_instance_replayer->restart();
}

// 将刷新请求下发给本实例管理的镜像。
template <typename I>
void NamespaceReplayer<I>::flush()
{
  dout(20) << dendl;

  // 持锁调用实例层，避免同时拆除回放管理器。
  std::lock_guard locker{m_lock};

  m_instance_replayer->flush();
}

// 把目录变化转换为按来源维护的全局镜像集合。
template <typename I>
void NamespaceReplayer<I>::handle_update(const std::string &mirror_uuid,
                                         ImageIds &&added_image_ids,
                                         ImageIds &&removed_image_ids) {
  // 锁内核对分配表并使用观察器，防止清退时指针被释放。
  std::lock_guard locker{m_lock};

  // 没有可用分配表时丢弃本轮通知。
  if (!m_image_map) {
    dout(20) << "not leader" << dendl;
    return;
  }

  dout(10) << "mirror_uuid=" << mirror_uuid << ", "
           << "added_count=" << added_image_ids.size() << ", "
           << "removed_count=" << removed_image_ids.size() << dendl;

  // 监听器已推进目录基准，此处读取全量计数而非增量大小。
  m_service_daemon->add_or_update_namespace_attribute(
    m_local_io_ctx.get_id(), m_local_io_ctx.get_namespace(),
    SERVICE_DAEMON_LOCAL_COUNT_KEY, m_local_pool_watcher->get_image_count());
  // 本地首次通知可能早于远端观察器创建。
  if (m_remote_pool_watcher) {
    m_service_daemon->add_or_update_namespace_attribute(
      m_local_io_ctx.get_id(), m_local_io_ctx.get_namespace(),
      SERVICE_DAEMON_REMOTE_COUNT_KEY,
      m_remote_pool_watcher->get_image_count());
  }

  std::set<std::string> added_global_image_ids;
  // 各池的镜像编号可以不同，分配只按全局 ID 去重。
  for (auto& image_id : added_image_ids) {
    added_global_image_ids.insert(image_id.global_id);
  }

  std::set<std::string> removed_global_image_ids;
  // 删除集合单独构造，保留同一全局 ID 同批先删后加的可能。
  for (auto& image_id : removed_image_ids) {
    removed_global_image_ids.insert(image_id.global_id);
  }

  // 交给分配表先撤销旧来源再加入新来源，后续才可能通知实例。
  m_image_map->update_images(mirror_uuid,
                             std::move(added_global_image_ids),
                             std::move(removed_global_image_ids));
}

// 池取得领导权后先恢复实例路由，再启动全局分配。
template <typename I>
void NamespaceReplayer<I>::handle_acquire_leader(Context *on_finish) {
  dout(10) << dendl;

  // 把本实例设为同步请求的目标，并恢复挂起的通知。
  m_instance_watcher->handle_acquire_leader();

  // 完成回调沿分配表、两侧目录和删除器逐级传递。
  init_image_map(on_finish);
}

// 停止承担领导职责，保留跟随者仍需的实例通道。
template <typename I>
void NamespaceReplayer<I>::handle_release_leader(Context *on_finish) {
  dout(10) << dendl;

  // 清空领导目标并以 ESTALE 排空本空间的同步限流请求。
  m_instance_watcher->handle_release_leader();
  // 从最后建立的删除器开始回收领导组件。
  shut_down_image_deleter(on_finish);
}

// 将池级领导变更转给本命名空间的实例通道。
template <typename I>
void NamespaceReplayer<I>::handle_update_leader(
    const std::string &leader_instance_id) {
  dout(10) << "leader_instance_id=" << leader_instance_id << dendl;

  // 新目标非空时，实例观察器可继续发送挂起的请求。
  m_instance_watcher->handle_update_leader(leader_instance_id);
}

// 把新增成员纳入当前命名空间的镜像分配。
template <typename I>
void NamespaceReplayer<I>::handle_instances_added(
    const std::vector<std::string> &instance_ids) {
  dout(10) << "instance_ids=" << instance_ids << dendl;

  // 持锁检查和使用同一张分配表。
  std::lock_guard locker{m_lock};

  // 跟随者或尚未建表的实例无需更新分配。
  if (!m_image_map) {
    return;
  }

  // 将整批新成员交给分配策略。
  m_image_map->update_instances_added(instance_ids);
}

// 让分配策略感知哪些实例已离开。
template <typename I>
void NamespaceReplayer<I>::handle_instances_removed(
    const std::vector<std::string> &instance_ids) {
  dout(10) << "instance_ids=" << instance_ids << dendl;

  // 与分配表关闭回调互斥，避免向已释放的表提交变更。
  std::lock_guard locker{m_lock};

  // 本实例无表时不承担重新分配。
  if (!m_image_map) {
    return;
  }

  // 由分配策略处理离开实例所持的镜像。
  m_image_map->update_instances_removed(instance_ids);
}

// 创建本地状态写入器作为实例初始化的第一步。
template <typename I>
void NamespaceReplayer<I>::init_local_status_updater() {
  dout(10) << dendl;

  // 调用者已持有命名空间锁，且不能重复创建写入器。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_local_status_updater);

  // 空来源标识表示向本地命名空间维护本地状态。
  m_local_status_updater.reset(MirrorStatusUpdater<I>::create(
    m_local_io_ctx, m_threads, ""));
  auto ctx = create_context_callback<
    NamespaceReplayer<I>,
    &NamespaceReplayer<I>::handle_init_local_status_updater>(this);

  // 结果回调决定能否继续建立远端写入路径。
  m_local_status_updater->init(ctx);
}

// 本地写入器初始化失败时尚无更早的组件需要回滚。
template <typename I>
void NamespaceReplayer<I>::handle_init_local_status_updater(int r) {
  dout(10) << "r=" << r << dendl;

  // 重新取锁后才可撤销成员或推进初始化。
  std::lock_guard locker{m_lock};

  // 第一阶段失败直接结束本次初始化。
  if (r < 0) {
    derr << "error initializing local mirror status updater: "
         << cpp_strerror(r) << dendl;

    // 先释放失败对象，避免上层接到错误后仍有残留引用。
    m_local_status_updater.reset();
    ceph_assert(m_on_finish != nullptr);
    // 将原始错误交给工作队列，清空槽位避免重复完成。
    m_threads->work_queue->queue(m_on_finish, r);
    m_on_finish = nullptr;
    return;
  }

  // 本地状态可用后，再建立对等端的状态更新通道。
  init_remote_status_updater();
}

// 为远端状态写入绑定本地池镜像身份。
template <typename I>
void NamespaceReplayer<I>::init_remote_status_updater() {
  dout(10) << dendl;

  // 在同一初始化链内检查远端写入器尚未创建。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_remote_status_updater);

  // 远端用本地镜像 UUID 区分状态来自哪个站点。
  m_remote_status_updater.reset(MirrorStatusUpdater<I>::create(
    m_remote_io_ctx, m_threads, m_local_mirror_uuid));
  auto ctx = create_context_callback<
    NamespaceReplayer<I>,
    &NamespaceReplayer<I>::handle_init_remote_status_updater>(this);
  // 等远端初始化结果返回后才创建使用它的实例组件。
  m_remote_status_updater->init(ctx);
}

// 远端状态启动失败要先撤销已成功的本地写入器。
template <typename I>
void NamespaceReplayer<I>::handle_init_remote_status_updater(int r) {
  dout(10) << "r=" << r << dendl;

  // 在锁内保存失败原因或进入下一阶段。
  std::lock_guard locker{m_lock};

  // 本阶段失败的对象可直接释放，前一阶段需异步关闭。
  if (r < 0) {
    derr << "error initializing remote mirror status updater: "
         << cpp_strerror(r) << dendl;

    m_remote_status_updater.reset();
    // 保留原始错误，清理完成后再答复池层。
    m_ret_val = r;
    // 回滚到唯一已启动的本地写入器。
    shut_down_local_status_updater();
    return;
  }

  // 两侧状态路径均就绪，可以初始化逐镜像任务管理器。
  init_instance_replayer();
}

// 为本地实例建立按全局 ID 管理镜像的回放器。
template <typename I>
void NamespaceReplayer<I>::init_instance_replayer() {
  dout(10) << dendl;

  // 持锁确保实例管理器只创建一次。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_instance_replayer);

  // 传入本地状态写入器及日志缓存、跨池身份查询接口。
  m_instance_replayer.reset(InstanceReplayer<I>::create(
      m_local_io_ctx, m_local_mirror_uuid, m_threads, m_service_daemon,
      m_local_status_updater.get(), m_cache_manager_handler,
      m_pool_meta_cache));
  auto ctx = create_context_callback<NamespaceReplayer<I>,
      &NamespaceReplayer<I>::handle_init_instance_replayer>(this);

  // 此时尚未开放实例通知，先等待管理器初始化。
  m_instance_replayer->init(ctx);
}

// 实例管理器成功后须先登记对等端再开放任务入口。
template <typename I>
void NamespaceReplayer<I>::handle_init_instance_replayer(int r) {
  dout(10) << "r=" << r << dendl;

  // 持锁串行处理失败回滚和成功登记。
  std::lock_guard locker{m_lock};

  // 未启动的管理器不走正常停止链。
  if (r < 0) {
    derr << "error initializing instance replayer: " << cpp_strerror(r)
         << dendl;

    m_instance_replayer.reset();
    // 保存失败码并从最近建立的远端写入器开始回滚。
    m_ret_val = r;
    shut_down_remote_status_updater();
    return;
  }

  // 将本地对等端配置与远端访问上下文、身份及状态通道配对。
  m_instance_replayer->add_peer({m_local_mirror_peer_uuid, m_remote_io_ctx,
                                 m_remote_pool_meta,
                                 m_remote_status_updater.get()});

  // 确保收到接管请求时已经能为镜像提供对等端。
  init_instance_watcher();
}

// 创建接收镜像分配通知和协调同步额度的实例观察器。
template <typename I>
void NamespaceReplayer<I>::init_instance_watcher() {
  dout(10) << dendl;

  // 在锁内保证只有一个接收本命名空间任务的观察器。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_instance_watcher);

  // 观察器借用实例管理器和池内共享的同步限流器。
  m_instance_watcher.reset(InstanceWatcher<I>::create(
      m_local_io_ctx, *m_threads->asio_engine, m_instance_replayer.get(),
      m_image_sync_throttler));
  auto ctx = create_context_callback<NamespaceReplayer<I>,
      &NamespaceReplayer<I>::handle_init_instance_watcher>(this);

  // 等实例通信初始化完成后再向池层公布此命名空间。
  m_instance_watcher->init(ctx);
}

// 以实例通道就绪作为跟随者初始化的完成条件。
template <typename I>
void NamespaceReplayer<I>::handle_init_instance_watcher(int r) {
  dout(10) << "r=" << r << dendl;

  // 锁内决定交付成功还是沿实例管理器回滚。
  std::lock_guard locker{m_lock};

  // 通道未建成时无需先注销实例观察器。
  if (r < 0) {
    derr << "error initializing instance watcher: " << cpp_strerror(r)
         << dendl;

    // 释放失败对象并保存原错误以跨越后续关闭回调。
    m_instance_watcher.reset();
    m_ret_val = r;
    // 此时实例管理器已经启动，需要异步关闭。
    shut_down_instance_replayer();
    return;
  }

  // 初始化完成只表示可以接收任务，尚未等待任何镜像追平。
  ceph_assert(m_on_finish != nullptr);
  // 排队交还回调并释放启停共用槽。
  m_threads->work_queue->queue(m_on_finish);
  m_on_finish = nullptr;
}

// 停止逐镜像回放并等待实例层在途操作结束。
template <typename I>
void NamespaceReplayer<I>::stop_instance_replayer() {
  dout(10) << dendl;

  // 此时仍持有实例通道，先让依赖它的回放停止。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 将完成处理移到工作队列，避免同步完成重入命名空间锁。
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<NamespaceReplayer<I>,
      &NamespaceReplayer<I>::handle_stop_instance_replayer>(this));

  // 提供非空回调使实例层在各镜像停止后继续等待在途操作。
  m_instance_replayer->stop(ctx);
}

// 停止请求返回后继续注销实例通道。
template <typename I>
void NamespaceReplayer<I>::handle_stop_instance_replayer(int r) {
  dout(10) << "r=" << r << dendl;

  // 停止失败只记录，不中断后续资源回收。
  if (r < 0) {
    derr << "error stopping instance replayer: " << cpp_strerror(r) << dendl;
  }

  // 重新持锁衔接观察器关闭阶段。
  std::lock_guard locker{m_lock};

  // 镜像停止阶段已返回，可以撤销实例消息入口。
  shut_down_instance_watcher();
}

// 在释放实例管理器前注销借用它的观察器。
template <typename I>
void NamespaceReplayer<I>::shut_down_instance_watcher() {
  dout(10) << dendl;

  // 只有成功启动过的实例观察器才进入这一步。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_instance_watcher);

  // 通过队列把重取命名空间锁的动作移出当前调用栈。
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<NamespaceReplayer<I>,
      &NamespaceReplayer<I>::handle_shut_down_instance_watcher>(this));

  // 注销完成前保留观察器成员。
  m_instance_watcher->shut_down(ctx);
}

// 实例通道关闭后撤销它对实例管理器的依赖。
template <typename I>
void NamespaceReplayer<I>::handle_shut_down_instance_watcher(int r) {
  dout(10) << "r=" << r << dendl;

  // 注销错误不覆盖初始化链已保存的返回值。
  if (r < 0) {
    derr << "error shutting instance watcher down: " << cpp_strerror(r)
         << dendl;
  }

  // 持锁移除实例入口，随后才能销毁任务管理器。
  std::lock_guard locker{m_lock};

  m_instance_watcher.reset();

  // 将剩余实例任务的清理交给管理器。
  shut_down_instance_replayer();
}

// 正常停机和实例观察器初始化失败共用此关闭入口。
template <typename I>
void NamespaceReplayer<I>::shut_down_instance_replayer() {
  dout(10) << dendl;

  // 仅对已启动且仍受成员持有的管理器发起关闭。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_instance_replayer);

  // 让回收管理器的回调异步运行，避免在关闭调用栈中销毁它。
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<NamespaceReplayer<I>,
      &NamespaceReplayer<I>::handle_shut_down_instance_replayer>(this));

  // 等待实例层清理完成，期间保留两端状态通道。
  m_instance_replayer->shut_down(ctx);
}

// 实例任务退出后按远端、本地的顺序关闭状态服务。
template <typename I>
void NamespaceReplayer<I>::handle_shut_down_instance_replayer(int r) {
  dout(10) << "r=" << r << dendl;

  // 管理器关闭失败仍继续回收状态对象。
  if (r < 0) {
    derr << "error shutting instance replayer down: " << cpp_strerror(r)
         << dendl;
  }

  // 锁内移除管理器，解除它对状态写入器的借用。
  std::lock_guard locker{m_lock};

  m_instance_replayer.reset();

  // 对等端已不再被管理器使用，先关远端写入器。
  shut_down_remote_status_updater();
}

// 关闭远端命名空间的状态维护任务。
template <typename I>
void NamespaceReplayer<I>::shut_down_remote_status_updater() {
  dout(10) << dendl;

  // 此步骤要求远端写入器曾经初始化成功。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_remote_status_updater);

  // 异步接收关闭结果，返回后才重取锁释放写入器。
  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      NamespaceReplayer<I>,
      &NamespaceReplayer<I>::handle_shut_down_remote_status_updater>(this));
  // 在远端结束前继续持有本地写入器。
  m_remote_status_updater->shut_down(ctx);
}

// 回收远端写入器并汇入最后的本地清理阶段。
template <typename I>
void NamespaceReplayer<I>::handle_shut_down_remote_status_updater(int r) {
  dout(10) << "r=" << r << dendl;

  // 远端关闭错误仅记录，不能跳过本地关闭。
  if (r < 0) {
    derr << "error shutting remote mirror status updater down: "
         << cpp_strerror(r) << dendl;
  }

  // 持锁撤销远端对象，后续路径只需本地写入器。
  std::lock_guard locker{m_lock};
  m_remote_status_updater.reset();

  // 正常关闭与初始化回滚都在此汇合。
  shut_down_local_status_updater();
}

// 最后停止最早建立的本地状态写入器。
template <typename I>
void NamespaceReplayer<I>::shut_down_local_status_updater() {
  dout(10) << dendl;

  // 进入最后阶段时仍须持有有效的本地写入器。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_local_status_updater);

  // 最终清理回调经队列执行，避免当前锁内同步重入。
  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      NamespaceReplayer<I>,
      &NamespaceReplayer<I>::handle_shut_down_local_status_updater>(this));

  // 本地状态服务返回后才可交还启停回调。
  m_local_status_updater->shut_down(ctx);
}

// 核对所有组件均已清退，再一次性交付启停结果。
template <typename I>
void NamespaceReplayer<I>::handle_shut_down_local_status_updater(int r) {
  dout(10) << "r=" << r << dendl;

  // 本地清理错误也只记录，返回值由此前的初始化结果决定。
  if (r < 0) {
    derr << "error shutting local mirror status updater down: "
         << cpp_strerror(r) << dendl;
  }

  // 持锁完成最终释放和回调槽复位。
  std::lock_guard locker{m_lock};

  m_local_status_updater.reset();

  // 领导组件和实例组件均不能在命名空间完成后继续存活。
  ceph_assert(!m_image_map);
  ceph_assert(!m_image_deleter);
  ceph_assert(!m_local_pool_watcher);
  ceph_assert(!m_remote_pool_watcher);
  ceph_assert(!m_instance_watcher);
  ceph_assert(!m_instance_replayer);

  // 这里交付的是最初的启停回调，正常关闭沿用零值。
  ceph_assert(m_on_finish != nullptr);
  // 排队时复制保存的错误码，随后清空本轮状态。
  m_threads->work_queue->queue(m_on_finish, m_ret_val);
  m_on_finish = nullptr;
  m_ret_val = 0;
}

// 用本实例 ID 建立领导角色的镜像分配表。
template <typename I>
void NamespaceReplayer<I>::init_image_map(Context *on_finish) {
  dout(10) << dendl;

  // 初始化期间由局部指针持有，未就绪的表不接收目录差异。
  auto image_map = ImageMap<I>::create(m_local_io_ctx, m_threads,
                                       m_instance_watcher->get_instance_id(),
                                       m_image_map_listener);

  // 将表指针和领导权回调一起带到初始化结果处理处。
  auto ctx = new LambdaContext(
      [this, image_map, on_finish](int r) {
        handle_init_image_map(r, image_map, on_finish);
      });
  // 从工作队列继续初始化，避免直接嵌入分配表的调用栈。
  image_map->init(create_async_context_callback(
    m_threads->work_queue, ctx));
}

// 按初始化结果选择关闭临时表或发布可用的分配表。
template <typename I>
void NamespaceReplayer<I>::handle_init_image_map(int r, ImageMap<I> *image_map,
                                                 Context *on_finish) {
  dout(10) << "r=" << r << dendl;
  // 初始化可能只完成一部分，失败仍需调用表的关闭接口。
  if (r < 0) {
    derr << "failed to init image map: " << cpp_strerror(r) << dendl;
    // 捕获原始错误，等待表关闭后再删除并答复池层。
    on_finish = new LambdaContext([image_map, on_finish, r](int) {
        delete image_map;
        on_finish->complete(r);
      });
    // 将临时表的最后清理交给包装后的回调。
    image_map->shut_down(on_finish);
    return;
  }

  // 只有成功初始化的表才转入成员所有权。
  ceph_assert(!m_image_map);
  m_image_map.reset(image_map);

  // 分配表就绪后再允许本地目录事件进入。
  init_local_pool_watcher(on_finish);
}

// 建立本地目录订阅，作为领导阶段的第一侧目录。
template <typename I>
void NamespaceReplayer<I>::init_local_pool_watcher(Context *on_finish) {
  dout(10) << dendl;

  // 持锁安装观察器，确保通知回查计数时可见。
  std::lock_guard locker{m_lock};
  ceph_assert(!m_local_pool_watcher);
  // 本地监听器会在交给分配表前把来源 UUID 归为空串。
  m_local_pool_watcher.reset(PoolWatcher<I>::create(
      m_threads, m_local_io_ctx, m_local_mirror_uuid,
      m_local_pool_watcher_listener));

  // ensure the initial set of local images is up-to-date
  // after acquiring the leader role
  // 回调保留池层等待的领导权结果。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_init_local_pool_watcher(r, on_finish);
    });
  // 通过队列接收首轮注册或扫描结果。
  m_local_pool_watcher->init(create_async_context_callback(
    m_threads->work_queue, ctx));
}

// 本地目录初始化出错时本次接管不能继续。
template <typename I>
void NamespaceReplayer<I>::handle_init_local_pool_watcher(
    int r, Context *on_finish) {
  dout(10) << "r=" << r << dendl;
  // 包括目录不存在在内的负值都走本地失败路径。
  if (r < 0) {
    derr << "failed to retrieve local images: " << cpp_strerror(r) << dendl;
    // 捕获原错误，防止清理结果覆盖接管失败原因。
    on_finish = new LambdaContext([on_finish, r](int) {
        on_finish->complete(r);
      });
    // 关闭本地订阅及分配表，再回报失败。
    shut_down_pool_watchers(on_finish);
    return;
  }

  // 本地首轮成功后才尝试订阅远端。
  init_remote_pool_watcher(on_finish);
}

// 建立与远端命名空间绑定的镜像目录订阅。
template <typename I>
void NamespaceReplayer<I>::init_remote_pool_watcher(Context *on_finish) {
  dout(10) << dendl;

  // 锁内安装远端观察器，与本地通知读取远端计数互斥。
  std::lock_guard locker{m_lock};
  ceph_assert(!m_remote_pool_watcher);
  // 使用远端池镜像 UUID 标记来源，区别于本地配置的对等端 UUID。
  m_remote_pool_watcher.reset(PoolWatcher<I>::create(
      m_threads, m_remote_io_ctx, m_remote_pool_meta.mirror_uuid,
      m_remote_pool_watcher_listener));

  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_init_remote_pool_watcher(r, on_finish);
    });
  // 将首轮结果转入工作队列判断是否可以容忍。
  m_remote_pool_watcher->init(create_async_context_callback(
    m_threads->work_queue, ctx));
}

// 区分远端尚未配置镜像和必须退出的订阅错误。
template <typename I>
void NamespaceReplayer<I>::handle_init_remote_pool_watcher(
    int r, Context *on_finish) {
  dout(10) << "r=" << r << dendl;
  // 远端订阅对象暂缺时保留观察器，由其定时重试。
  if (r == -ENOENT) {
    // Technically nothing to do since the other side doesn't
    // have mirroring enabled. Eventually the remote pool watcher will
    // detect images (if mirroring is enabled), so no point propagating
    // an error which would just busy-spin the state machines.
    dout(0) << "remote peer does not have mirroring configured" << dendl;
  } else if (r < 0) {
    // 其他负值要求撤回两端观察器和分配表。
    derr << "failed to retrieve remote images: " << cpp_strerror(r) << dendl;
    // 等两侧关闭后仍向调用者返回远端初始化错误。
    on_finish = new LambdaContext([on_finish, r](int) {
        on_finish->complete(r);
      });
    // 进入两侧共用的异步清理链。
    shut_down_pool_watchers(on_finish);
    return;
  }

  // 远端可用或仅暂缺目录时均继续启动删除器。
  init_image_deleter(on_finish);
}

// 为领导实例建立本地命名空间的镜像删除服务。
template <typename I>
void NamespaceReplayer<I>::init_image_deleter(Context *on_finish) {
  dout(10) << dendl;

  // 锁内保证同一空间只安装一个删除器。
  std::lock_guard locker{m_lock};
  ceph_assert(!m_image_deleter);

  // 保留原始接管回调，等待最后一个组件初始化。
  on_finish = new LambdaContext([this, on_finish](int r) {
      handle_init_image_deleter(r, on_finish);
    });
  // 删除任务使用池层提供的独立并发额度。
  m_image_deleter.reset(ImageDeleter<I>::create(m_local_io_ctx, m_threads,
                                                m_image_deletion_throttler,
                                                m_service_daemon));
  // 异步返回后才决定接管是否完成。
  m_image_deleter->init(create_async_context_callback(
    m_threads->work_queue, on_finish));
}

// 删除服务是领导角色初始化的最后一关。
template <typename I>
void NamespaceReplayer<I>::handle_init_image_deleter(
    int r, Context *on_finish) {
  dout(10) << "r=" << r << dendl;
  // 即使只完成部分初始化，也要从删除器开始清理。
  if (r < 0) {
    derr << "failed to init image deleter: " << cpp_strerror(r) << dendl;
    // 原始失败码跨越整个领导资源的回滚过程。
    on_finish = new LambdaContext([on_finish, r](int) {
        on_finish->complete(r);
      });
    // 清退删除器、两侧观察器和分配表后再答复。
    shut_down_image_deleter(on_finish);
    return;
  }

  // 领导组件均已建立，此信号不代表镜像数据已经同步。
  on_finish->complete(0);
}

// 先停删除服务，允许尚未创建删除器的路径直接跳过。
template <typename I>
void NamespaceReplayer<I>::shut_down_image_deleter(Context* on_finish) {
  dout(10) << dendl;
  {
    // 在锁内检查组件是否存在并发起关闭。
    std::lock_guard locker{m_lock};
    // 已创建时由异步回调接续目录清理。
    if (m_image_deleter) {
      Context *ctx = new LambdaContext([this, on_finish](int r) {
          handle_shut_down_image_deleter(r, on_finish);
	});
      // 将回收动作移出持锁的关闭调用。
      ctx = create_async_context_callback(m_threads->work_queue, ctx);

      // 等待删除器完成，避免提前释放其对象。
      m_image_deleter->shut_down(ctx);
      return;
    }
  }
  // 没有删除器时在锁外直接转入目录清理。
  shut_down_pool_watchers(on_finish);
}

// 删除器返回后继续清退目录，结果不阻断后续步骤。
template <typename I>
void NamespaceReplayer<I>::handle_shut_down_image_deleter(
    int r, Context* on_finish) {
  dout(10) << "r=" << r << dendl;

  {
    // 持锁解除删除器所有权，随后释放锁再关闭观察器。
    std::lock_guard locker{m_lock};
    ceph_assert(m_image_deleter);
    m_image_deleter.reset();
  }

  // 无论删除器关闭结果如何，两侧目录都必须停止。
  shut_down_pool_watchers(on_finish);
}

// 汇合两侧观察器的异步关闭，阻止新差异进入分配表。
template <typename I>
void NamespaceReplayer<I>::shut_down_pool_watchers(Context *on_finish) {
  dout(10) << dendl;

  {
    // 持锁按实际创建进度确定需要等待的观察器。
    std::lock_guard locker{m_lock};
    // 本地观察器总是先建，存在时至少要等待这一侧。
    if (m_local_pool_watcher) {
      Context *ctx = new LambdaContext([this, on_finish](int r) {
          handle_shut_down_pool_watchers(r, on_finish);
	});
      // 汇合回调排到工作队列，防止最后一项同步完成时重入锁。
      ctx = create_async_context_callback(m_threads->work_queue, ctx);

      // 同一个汇合对象跟踪全部已创建的目录订阅。
      auto gather_ctx = new C_Gather(g_ceph_context, ctx);
      // 本地子回调要等注销和在途通知均结束。
      m_local_pool_watcher->shut_down(gather_ctx->new_sub());
      // 本地初始化失败时远端可能还没有创建。
      if (m_remote_pool_watcher) {
	m_remote_pool_watcher->shut_down(gather_ctx->new_sub());
      }
      // 全部子回调注册完毕后才允许触发最终清理。
      gather_ctx->activate();
      return;
    }
  }

  // 没有本地观察器时直接在锁外完成本阶段。
  on_finish->complete(0);
}

// 观察器均已排空，回收后才能关闭差异的接收方。
template <typename I>
void NamespaceReplayer<I>::handle_shut_down_pool_watchers(
    int r, Context *on_finish) {
  dout(10) << "r=" << r << dendl;

  {
    // 在锁内移除两侧指针，与封禁检查互斥。
    std::lock_guard locker{m_lock};
    ceph_assert(m_local_pool_watcher);
    m_local_pool_watcher.reset();

    // 只释放实际创建过的远端观察器。
    if (m_remote_pool_watcher) {
      m_remote_pool_watcher.reset();
    }
  }
  // 目录不再投递变化，可以停止分配表。
  shut_down_image_map(on_finish);
}

// 停止领导实例的镜像分配活动。
template <typename I>
void NamespaceReplayer<I>::shut_down_image_map(Context *on_finish) {
  dout(5) << dendl;

  // 持锁检查分配表，保留对象直到关闭完成。
  std::lock_guard locker{m_lock};
  // 存在分配表时由关闭回调负责后续镜像清退。
  if (m_image_map) {
    on_finish = new LambdaContext(
        [this, on_finish](int r) {
          handle_shut_down_image_map(r, on_finish);
        });
    // 通过工作队列接续回收，避免同步重入当前锁。
    m_image_map->shut_down(create_async_context_callback(
        m_threads->work_queue, on_finish));
    return;
  }

  // 无表时也异步交还回调，不在锁内调用上层。
  m_threads->work_queue->queue(on_finish);
}

// 分配表退出后让本实例释放所有已接管的镜像。
template <typename I>
void NamespaceReplayer<I>::handle_shut_down_image_map(int r, Context *on_finish) {
  dout(5) << "r=" << r << dendl;
  // 封禁不再额外报错，其他关闭错误也不阻止继续释放。
  if (r < 0 && r != -EBLOCKLISTED) {
    derr << "failed to shut down image map: " << cpp_strerror(r) << dendl;
  }

  // 持锁撤销分配表，后到的成员更新将被忽略。
  std::lock_guard locker{m_lock};
  ceph_assert(m_image_map);
  m_image_map.reset();

  // 最终回调等待实例释放镜像，表关闭结果不会直接透传。
  m_instance_replayer->release_all(create_async_context_callback(
      m_threads->work_queue, on_finish));
}

// 把分配表选定的接管目标和镜像交给实例通知通道。
template <typename I>
void NamespaceReplayer<I>::handle_acquire_image(const std::string &global_image_id,
                                           const std::string &instance_id,
                                           Context* on_finish) {
  dout(5) << "global_image_id=" << global_image_id << ", "
          << "instance_id=" << instance_id << dendl;

  // 完成回调跟踪接管通知，逐镜像启动有独立的完成路径。
  m_instance_watcher->notify_image_acquire(instance_id, global_image_id,
                                           on_finish);
}

// 请求当前持有镜像的实例交还回放任务。
template <typename I>
void NamespaceReplayer<I>::handle_release_image(const std::string &global_image_id,
                                           const std::string &instance_id,
                                           Context* on_finish) {
  dout(5) << "global_image_id=" << global_image_id << ", "
          << "instance_id=" << instance_id << dendl;

  // 将完成回调随释放通知转交，供分配表继续迁移。
  m_instance_watcher->notify_image_release(instance_id, global_image_id,
                                           on_finish);
}

// 告知持有实例某一远端来源已移除此镜像。
template <typename I>
void NamespaceReplayer<I>::handle_remove_image(const std::string &mirror_uuid,
                                          const std::string &global_image_id,
                                          const std::string &instance_id,
                                          Context* on_finish) {
  // 空串代表本地目录，不能用来发送对等端移除通知。
  ceph_assert(!mirror_uuid.empty());
  dout(5) << "mirror_uuid=" << mirror_uuid << ", "
          << "global_image_id=" << global_image_id << ", "
          << "instance_id=" << instance_id << dendl;

  // 同时传递镜像和来源身份，由持有实例决定后续动作。
  m_instance_watcher->notify_peer_image_removed(instance_id, global_image_id,
                                                mirror_uuid, on_finish);
}

// 返回构造后固定的本地名称，空串表示默认命名空间。
template <typename I>
std::string NamespaceReplayer<I>::get_local_namespace() {
  return m_local_namespace_name;
}

// 池层用该副本核对映射目标是否已改变。
template <typename I>
std::string NamespaceReplayer<I>::get_remote_namespace() {
  return m_remote_namespace_name;
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::NamespaceReplayer<librbd::ImageCtx>;
