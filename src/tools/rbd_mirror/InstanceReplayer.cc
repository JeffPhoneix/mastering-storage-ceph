// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/stringify.h"
#include "common/Cond.h"
#include "common/Timer.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "ImageReplayer.h"
#include "InstanceReplayer.h"
#include "ServiceDaemon.h"
#include "Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::InstanceReplayer: " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {

namespace {

const std::string SERVICE_DAEMON_ASSIGNED_COUNT_KEY("image_assigned_count");
const std::string SERVICE_DAEMON_WARNING_COUNT_KEY("image_warning_count");
const std::string SERVICE_DAEMON_ERROR_COUNT_KEY("image_error_count");

} // anonymous namespace

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

// 保存命名空间提供的服务，逐镜像对象到接管时才创建。
template <typename I>
InstanceReplayer<I>::InstanceReplayer(
    librados::IoCtx &local_io_ctx, const std::string &local_mirror_uuid,
    Threads<I> *threads, ServiceDaemon<I>* service_daemon,
    MirrorStatusUpdater<I>* local_status_updater,
    journal::CacheManagerHandler *cache_manager_handler,
    PoolMetaCache* pool_meta_cache)
  : m_local_io_ctx(local_io_ctx), m_local_mirror_uuid(local_mirror_uuid),
    m_threads(threads), m_service_daemon(service_daemon),
    m_local_status_updater(local_status_updater),
    m_cache_manager_handler(cache_manager_handler),
    m_pool_meta_cache(pool_meta_cache),
    m_lock(ceph::make_mutex("rbd::mirror::InstanceReplayer " +
        stringify(local_io_ctx.get_id()))) {
}

// 生命周期结束前必须先撤销巡检、排空回调并清空分配表。
template <typename I>
InstanceReplayer<I>::~InstanceReplayer() {
  ceph_assert(m_image_state_check_task == nullptr);
  ceph_assert(m_async_op_tracker.empty());
  ceph_assert(m_image_replayers.empty());
}

// 与巡检置位共用实例锁，向上层报告曾经检测到的封禁。
template <typename I>
bool InstanceReplayer<I>::is_blocklisted() const {
  std::lock_guard locker{m_lock};
  return m_blocklisted;
}

// 同步调用方在条件变量上等异步初始化回调。
template <typename I>
int InstanceReplayer<I>::init() {
  C_SaferCond init_ctx;
  init(&init_ctx);
  return init_ctx.wait();
}

// 初始化只负责建立周期检查，接管通知另行驱动镜像启动。
template <typename I>
void InstanceReplayer<I>::init(Context *on_finish) {
  dout(10) << dendl;

  Context *ctx = new LambdaContext(
    [this, on_finish] (int r) {
      {
        // 在定时器锁下安装首次事件，和关闭时的撤销互斥。
        std::lock_guard timer_locker{m_threads->timer_lock};
        schedule_image_state_check_task();
      }
      // 退出定时器临界区再通知命名空间可以继续初始化。
      on_finish->complete(0);
    });

  // 将安装动作移交给工作队列。
  m_threads->work_queue->queue(ctx, 0);
}

// 同步关闭一直等到逐镜像对象都已回收。
template <typename I>
void InstanceReplayer<I>::shut_down() {
  C_SaferCond shut_down_ctx;
  shut_down(&shut_down_ctx);
  int r = shut_down_ctx.wait();
  ceph_assert(r == 0);
}

// 先公布关闭状态，已排队的巡检看到它后会直接退出。
template <typename I>
void InstanceReplayer<I>::shut_down(Context *on_finish) {
  dout(10) << dendl;

  // 与接管及巡检共用锁，关闭回调只能登记一次。
  std::lock_guard locker{m_lock};

  ceph_assert(m_on_shut_down == nullptr);
  m_on_shut_down = on_finish;

  Context *ctx = new LambdaContext(
    [this] (int r) {
      // 先切断新的定时任务来源，再等待已提交的操作。
      cancel_image_state_check_task();
      wait_for_ops();
    });

  // 让工作线程在实例锁之外取得定时器锁。
  m_threads->work_queue->queue(ctx, 0);
}

// 为后续接管提供远端连接，重复登记违反调用约定。
template <typename I>
void InstanceReplayer<I>::add_peer(const Peer<I>& peer) {
  dout(10) << "peer=" << peer << dendl;

  // 插入与新建回放器读取对端集合互斥。
  std::lock_guard locker{m_lock};
  auto result = m_peers.insert(peer).second;
  ceph_assert(result);
}

// 批量撤销分配，调用者等待的是全部对象销毁。
template <typename I>
void InstanceReplayer<I>::release_all(Context *on_finish) {
  dout(10) << dendl;

  // 持锁遍历并摘除所有条目，防止巡检再次选中它们。
  std::lock_guard locker{m_lock};

  // 每个镜像占用一个子回调，最后统一通知释放方。
  C_Gather *gather_ctx = new C_Gather(g_ceph_context, on_finish);
  // 每轮保留指针交给停止回调，再用删除返回的迭代器继续。
  for (auto it = m_image_replayers.begin(); it != m_image_replayers.end();
       it = m_image_replayers.erase(it)) {
    auto image_replayer = it->second;
    auto ctx = gather_ctx->new_sub();
    ctx = new LambdaContext(
      [image_replayer, ctx] (int r) {
        // 停止已确认，销毁对象之后才算该镜像释放完毕。
        image_replayer->destroy();
        ctx->complete(0);
      });
    // 停止可能跨越多次状态检查，回调独立持有待销毁对象。
    stop_image_replayer(image_replayer, ctx);
  }
  // 子回调登记完再激活汇合，空表也能完成。
  gather_ctx->activate();
}

// 观察者收到接管通知后，按全局镜像标识认领或重启回放器。
template <typename I>
void InstanceReplayer<I>::acquire_image(InstanceWatcher<I> *instance_watcher,
                                        const std::string &global_image_id,
                                        Context *on_finish) {
  dout(10) << "global_image_id=" << global_image_id << dendl;

  // 查找、登记与启动同受实例锁保护，避免并发接管创建两个对象。
  std::lock_guard locker{m_lock};

  // 命名空间须在关闭回放管理器前停止分发新任务。
  ceph_assert(m_on_shut_down == nullptr);

  auto it = m_image_replayers.find(global_image_id);
  // 首次接管时把本地服务和申请同步名额的观察者交给单镜像回放器。
  if (it == m_image_replayers.end()) {
    auto image_replayer = ImageReplayer<I>::create(
        m_local_io_ctx, m_local_mirror_uuid, global_image_id,
        m_threads, instance_watcher, m_local_status_updater,
        m_cache_manager_handler, m_pool_meta_cache);

    dout(10) << global_image_id << ": creating replayer " << image_replayer
             << dendl;

    // 先纳入分配表，即使暂缓启动也能由后续巡检找到。
    it = m_image_replayers.insert(std::make_pair(global_image_id,
                                                 image_replayer)).first;

    // TODO only a single peer is currently supported
    // 目前只支持单对端，必须已由命名空间完成登记。
    ceph_assert(m_peers.size() == 1);
    auto peer = *m_peers.begin();
    // 先配置远端，再按自动启动条件决定是否进入引导。
    image_replayer->add_peer(peer);
    start_image_replayer(image_replayer);
  } else {
    // A duplicate acquire notification implies (1) connection hiccup or
    // (2) new leader election. For the second case, restart the replayer to
    // detect if the image has been deleted while the leader was offline
    auto& image_replayer = it->second;
    // 重复接管使旧的完成判断失效，避免巡检按旧结论删除对象。
    image_replayer->set_finished(false);
    // 重启由操作跟踪器等待，通知方无需等引导完成。
    image_replayer->restart(new C_TrackedOp(m_async_op_tracker, nullptr));
  }

  // 成功只确认已接受分配，基线复制此时可能还没有开始。
  m_threads->work_queue->queue(on_finish, 0);
}

// 单独释放时区分已经不在表中的镜像和仍需停止的镜像。
template <typename I>
void InstanceReplayer<I>::release_image(const std::string &global_image_id,
                                        Context *on_finish) {
  dout(10) << "global_image_id=" << global_image_id << dendl;

  // 与接管和巡检串行，关闭阶段不再接受单独释放。
  std::lock_guard locker{m_lock};
  ceph_assert(m_on_shut_down == nullptr);

  auto it = m_image_replayers.find(global_image_id);
  // 重复释放按成功应答，无需再发停止请求。
  if (it == m_image_replayers.end()) {
    dout(5) << global_image_id << ": not found" << dendl;
    m_threads->work_queue->queue(on_finish, 0);
    return;
  }

  auto image_replayer = it->second;
  // 先从表中摘除，后续巡检不能再启动这个对象。
  m_image_replayers.erase(it);

  // 将销毁责任交给停止回调，销毁后才完成通知。
  on_finish = new LambdaContext(
    [image_replayer, on_finish] (int r) {
      image_replayer->destroy();
      on_finish->complete(0);
    });
  // 等到回放器实际进入停止状态。
  stop_image_replayer(image_replayer, on_finish);
}

// 对端删除通知只触发重新引导，由回放器判定是否传播删除。
template <typename I>
void InstanceReplayer<I>::remove_peer_image(const std::string &global_image_id,
                                            const std::string &peer_mirror_uuid,
                                            Context *on_finish) {
  dout(10) << "global_image_id=" << global_image_id << ", "
           << "peer_mirror_uuid=" << peer_mirror_uuid << dendl;

  // 持锁查找当前分配，避免重启与摘除同时操作同一对象。
  std::lock_guard locker{m_lock};
  ceph_assert(m_on_shut_down == nullptr);

  auto it = m_image_replayers.find(global_image_id);
  // 单对端路径只按全局镜像标识匹配，未分配时无事可做。
  if (it != m_image_replayers.end()) {
    // TODO only a single peer is currently supported, therefore
    // we can just interrupt the current image replayer and
    // it will eventually detect that the peer image is missing and
    // determine if a delete propagation is required.
    auto image_replayer = it->second;
    // 跟踪重启直到其回调结束，以便关闭时等待。
    image_replayer->restart(new C_TrackedOp(m_async_op_tracker, nullptr));
  }
  // 无论是否找到镜像都确认通知，结果不代表本地数据已删除。
  m_threads->work_queue->queue(on_finish, 0);
}

template <typename I>
void InstanceReplayer<I>::print_status(Formatter *f) {
  dout(10) << dendl;

  std::lock_guard locker{m_lock};

  f->open_array_section("image_replayers");
  for (auto &kv : m_image_replayers) {
    auto &image_replayer = kv.second;
    image_replayer->print_status(f);
  }
  f->close_section();
}

// 手动启动整批镜像，同时允许后续巡检自动重试。
template <typename I>
void InstanceReplayer<I>::start()
{
  dout(10) << dendl;

  // 在分配表稳定期间清除暂停标志并登记各镜像启动。
  std::lock_guard locker{m_lock};

  m_manual_stop = false;

  auto cct = static_cast<CephContext *>(m_local_io_ctx.cct());
  // 用一个跟踪操作等待整批启动回调。
  auto gather_ctx = new C_Gather(
    cct, new C_TrackedOp(m_async_op_tracker, nullptr));
  // 每个回放器收到手动标志，可解除其自身的手动停止限制。
  for (auto &kv : m_image_replayers) {
    auto &image_replayer = kv.second;
    image_replayer->start(gather_ctx->new_sub(), true);
  }

  // 所有子请求登记后才允许汇合完成。
  gather_ctx->activate();
}

// 无等待者的停止也须计入后台操作。
template <typename I>
void InstanceReplayer<I>::stop()
{
  stop(nullptr);
}

// 手动停止保留分配，供后续重新启动使用。
template <typename I>
void InstanceReplayer<I>::stop(Context *on_finish)
{
  dout(10) << dendl;

  // 没有外部等待者时，直接把本批停止纳入操作计数。
  if (on_finish == nullptr) {
    on_finish = new C_TrackedOp(m_async_op_tracker, on_finish);
  } else {
    // 显式等待者先等本批停止，再等其他在途操作，避免等待自身。
    on_finish = new LambdaContext(
      [this, on_finish] (int r) {
        m_async_op_tracker.wait_for_ops(on_finish);
      });
  }

  auto cct = static_cast<CephContext *>(m_local_io_ctx.cct());
  // 每个已分配镜像都要返回一次停止结果。
  auto gather_ctx = new C_Gather(cct, on_finish);
  {
    // 持锁设置暂停标志，避免巡检在批量停止期间重新启动镜像。
    std::lock_guard locker{m_lock};

    m_manual_stop = true;

    // 向每个回放器传入手动标志，保留各自的暂停状态。
    for (auto &kv : m_image_replayers) {
      auto &image_replayer = kv.second;
      image_replayer->stop(gather_ctx->new_sub(), true);
    }
  }

  // 锁外激活汇合，允许完成回调立即继续上层关闭流程。
  gather_ctx->activate();
}

// 对现有分配逐个重启，重新检查远端状态。
template <typename I>
void InstanceReplayer<I>::restart()
{
  dout(10) << dendl;

  // 持锁恢复自动启动，并固定本批重启的对象集合。
  std::lock_guard locker{m_lock};

  m_manual_stop = false;

  // 各镜像独立登记跟踪操作，关闭时等待重启链结束。
  for (auto &kv : m_image_replayers) {
    auto &image_replayer = kv.second;
    image_replayer->restart(new C_TrackedOp(m_async_op_tracker, nullptr));
  }
}

// 逐个刷新，单镜像实现只在回放状态下等待刷新结果。
template <typename I>
void InstanceReplayer<I>::flush()
{
  dout(10) << dendl;

  // 持有分配表锁直至遍历结束，期间不能摘除正在刷新的对象。
  std::lock_guard locker{m_lock};

  // 每轮调用可能等待该镜像的回放后端返回。
  for (auto &kv : m_image_replayers) {
    auto &image_replayer = kv.second;
    image_replayer->flush();
  }
}

// 首次接管和周期巡检共用这组自动启动条件。
template <typename I>
void InstanceReplayer<I>::start_image_replayer(
    ImageReplayer<I> *image_replayer) {
  // 调用者须持有表锁，因为完成分支会删除当前项。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  std::string global_image_id = image_replayer->get_global_image_id();
  // 启动中、回放中或停止中均不重复启动。
  if (!image_replayer->is_stopped()) {
    dout(10) << "image replayer is not stopped for global_image_id="
             << global_image_id << dendl;
    return;
  // 已停止且被封禁时向实例层传递信号，不尝试原地重启。
  } else if (image_replayer->is_blocklisted()) {
    derr << "global_image_id=" << global_image_id << ": blocklisted detected "
         << "during image replay" << dendl;
    m_blocklisted = true;
    return;
  // 已完成的回放器不再参与周期重试。
  } else if (image_replayer->is_finished()) {
    // TODO temporary until policy integrated
    dout(5) << "removing image replayer for global_image_id="
            << global_image_id << dendl;
    // 先移除索引再销毁，调用者不能继续使用该指针。
    m_image_replayers.erase(image_replayer->get_global_image_id());
    image_replayer->destroy();
    return;
  // 手动暂停仍保留条目，直到显式恢复。
  } else if (m_manual_stop) {
    dout(10) << "image replayer manually stopped for global_image_id="
             << global_image_id << dendl;
    return;
  }

  dout(10) << "global_image_id=" << global_image_id << dendl;
  // 以非手动方式启动，把引导完成回调纳入关闭等待范围。
  image_replayer->start(new C_TrackedOp(m_async_op_tracker, nullptr), false);
}

// 定时器只排队，实际遍历由工作线程执行。
template <typename I>
void InstanceReplayer<I>::queue_start_image_replayers() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    InstanceReplayer, &InstanceReplayer<I>::start_image_replayers>(this);
  // 入队前记账，防止关闭漏掉尚未开始执行的巡检。
  m_async_op_tracker.start_op();
  m_threads->work_queue->queue(ctx, 0);
}

// 在实例锁内逐项检查当前分配。
template <typename I>
void InstanceReplayer<I>::start_image_replayers(
    const std::unique_lock<ceph::mutex>&) {
  // 关闭标志可能在任务入队后设置，此时禁止再启动镜像。
  if (m_on_shut_down != nullptr) {
    return;
  }

  uint64_t image_count = 0;
  uint64_t warning_count = 0;
  uint64_t error_count = 0;
  // 对每个条目先保存当前位置并前移，因为启动检查可能擦除当前项。
  for (auto it = m_image_replayers.begin();
       it != m_image_replayers.end();) {
    auto current_it(it);
    ++it;

    ++image_count;
    auto health_state = current_it->second->get_health_state();
    if (health_state == image_replayer::HEALTH_STATE_WARNING) {
      ++warning_count;
    } else if (health_state == image_replayer::HEALTH_STATE_ERROR) {
      ++error_count;
    }

    // 检查后当前迭代器可能失效，本轮不再引用它。
    start_image_replayer(current_it->second);
  }

  m_service_daemon->add_or_update_namespace_attribute(
    m_local_io_ctx.get_id(), m_local_io_ctx.get_namespace(),
    SERVICE_DAEMON_ASSIGNED_COUNT_KEY, image_count);
  m_service_daemon->add_or_update_namespace_attribute(
    m_local_io_ctx.get_id(), m_local_io_ctx.get_namespace(),
    SERVICE_DAEMON_WARNING_COUNT_KEY, warning_count);
  m_service_daemon->add_or_update_namespace_attribute(
    m_local_io_ctx.get_id(), m_local_io_ctx.get_namespace(),
    SERVICE_DAEMON_ERROR_COUNT_KEY, error_count);
}

// 工作线程负责取得实例锁，并与排队前的操作计数配对。
template <typename I>
void InstanceReplayer<I>::start_image_replayers(int r) {
  dout(10) << dendl;
  {
    // 只有遍历期间需要保护分配表。
    std::unique_lock locker{m_lock};
    start_image_replayers(locker);
  }
  // 解锁后释放计数，等待者可能立即发起最终停止。
  m_async_op_tracker.finish_op();
}

// 通过异步复查等待真正停止，单次停止回调的返回码不决定销毁时机。
template <typename I>
void InstanceReplayer<I>::stop_image_replayer(ImageReplayer<I> *image_replayer,
                                              Context *on_finish) {
  dout(10) << image_replayer << " global_image_id="
           << image_replayer->get_global_image_id() << ", on_finish="
           << on_finish << dendl;

  // 已停止也经队列交付，避免在表锁内同步销毁或回调上层。
  if (image_replayer->is_stopped()) {
    m_threads->work_queue->queue(on_finish, 0);
    return;
  }

  // 把下一次状态复查计入在途操作。
  m_async_op_tracker.start_op();
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, new LambdaContext(
      [this, image_replayer, on_finish] (int r) {
        // 先安排下一步再结束本次计数，避免等待者误判已经排空。
        stop_image_replayer(image_replayer, on_finish);
        m_async_op_tracker.finish_op();
      }));

  // 仍可响应停止请求时，按非手动方式停止并在回调后复查。
  if (image_replayer->is_running()) {
    image_replayer->stop(ctx, false);
  } else {
    // 已在停止或已有停止请求时等一秒再检查，避免忙等。
    int after = 1;
    dout(10) << "scheduling image replayer " << image_replayer << " stop after "
             << after << " sec (task " << ctx << ")" << dendl;
    ctx = new LambdaContext(
      [this, after, ctx] (int r) {
        // 在工作线程取得定时器锁，延时结束后再回到工作队列。
        std::lock_guard timer_locker{m_threads->timer_lock};
        m_threads->timer->add_event_after(after, ctx);
      });
    // 推迟安装定时器，避免从持有实例锁的调用栈直接取定时器锁。
    m_threads->work_queue->queue(ctx, 0);
  }
}

// 巡检计时已撤销，等待入队任务及异步启停链交回引用。
template <typename I>
void InstanceReplayer<I>::wait_for_ops() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    InstanceReplayer, &InstanceReplayer<I>::handle_wait_for_ops>(this);

  // 计数归零才进入最终批量停止。
  m_async_op_tracker.wait_for_ops(ctx);
}

// 等待回调只表示已排空，剩余分配仍需停止。
template <typename I>
void InstanceReplayer<I>::handle_wait_for_ops(int r) {
  dout(10) << "r=" << r << dendl;

  ceph_assert(r == 0);

  // 重新取得分配表锁后遍历仍由本实例持有的镜像。
  std::lock_guard locker{m_lock};
  stop_image_replayers();
}

// 关闭阶段保留表中指针，待全部停止后统一销毁。
template <typename I>
void InstanceReplayer<I>::stop_image_replayers() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 将汇合结果转到工作队列，避免空表立即完成时重入实例锁。
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<InstanceReplayer<I>,
    &InstanceReplayer<I>::handle_stop_image_replayers>(this));

  C_Gather *gather_ctx = new C_Gather(g_ceph_context, ctx);
  // 每个子回调都要等到对应回放器确认已停止。
  for (auto &it : m_image_replayers) {
    stop_image_replayer(it.second, gather_ctx->new_sub());
  }
  // 全部停止请求发出后开放汇合回调。
  gather_ctx->activate();
}

// 最后一个停止回调返回后才能回收整张表。
template <typename I>
void InstanceReplayer<I>::handle_stop_image_replayers(int r) {
  dout(10) << "r=" << r << dendl;

  ceph_assert(r == 0);

  Context *on_finish = nullptr;
  {
    // 持锁核实对象状态并取走唯一的关闭回调。
    std::lock_guard locker{m_lock};

    // 逐个确认停止后销毁，清表时不再解引用这些指针。
    for (auto &it : m_image_replayers) {
      ceph_assert(it.second->is_stopped());
      it.second->destroy();
    }
    m_image_replayers.clear();

    ceph_assert(m_on_shut_down != nullptr);
    // 将应答移出临界区，防止上层在持锁期间析构本实例。
    std::swap(on_finish, m_on_shut_down);
  }
  // 此时上层可以释放实例及其借用的服务。
  on_finish->complete(r);
}

// 关闭时只撤销尚未触发的巡检事件。
template <typename I>
void InstanceReplayer<I>::cancel_image_state_check_task() {
  // 与定时器回调重排下一轮的过程互斥。
  std::lock_guard timer_locker{m_threads->timer_lock};

  // 没有挂起的事件时无需撤销。
  if (m_image_state_check_task == nullptr) {
    return;
  }

  dout(10) << m_image_state_check_task << dendl;
  // 在锁内撤销成功后清空句柄，已入队的巡检另行等待。
  bool canceled = m_threads->timer->cancel_event(m_image_state_check_task);
  ceph_assert(canceled);
  m_image_state_check_task = nullptr;
}

// 每次触发都先预约下一轮，再提交本次检查。
template <typename I>
void InstanceReplayer<I>::schedule_image_state_check_task() {
  // 定时器锁下最多保留一个待触发事件。
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(m_image_state_check_task == nullptr);

  m_image_state_check_task = new LambdaContext(
    [this](int r) {
      ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
      // 当前事件已消费，清空句柄后才能递归安排下一次。
      m_image_state_check_task = nullptr;
      schedule_image_state_check_task();
      // 在离开定时器锁前完成巡检记账和入队。
      queue_start_image_replayers();
    });

  auto cct = static_cast<CephContext *>(m_local_io_ctx.cct());
  // 每轮重新读取以秒为单位的检查间隔。
  int after = cct->_conf.get_val<uint64_t>(
    "rbd_mirror_image_state_check_interval");

  dout(10) << "scheduling image state check after " << after << " sec (task "
           << m_image_state_check_task << ")" << dendl;
  // 保存的句柄使关闭路径能取消下一轮。
  m_threads->timer->add_event_after(after, m_image_state_check_task);
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::InstanceReplayer<librbd::ImageCtx>;
