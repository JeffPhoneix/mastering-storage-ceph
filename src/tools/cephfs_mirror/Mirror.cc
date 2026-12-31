// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "common/Cond.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "common/WorkQueue.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "common/perf_counters_key.h"
#include "include/types.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "aio_utils.h"
#include "Mirror.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::Mirror " << __func__

using namespace std::chrono;

// Performance Counters
enum {
  l_cephfs_mirror_first = 4000,
  l_cephfs_mirror_file_systems_mirrorred,
  l_cephfs_mirror_file_systems_mirror_enable_failures,
  l_cephfs_mirror_last,
};

namespace cephfs {
namespace mirror {

namespace {

// 初始化出错时按文件系统登记启用失败。
const std::string SERVICE_DAEMON_MIRROR_ENABLE_FAILED_KEY("mirroring_failed");

// 在进程上下文中共享执行镜像调度的安全定时器。
class SafeTimerSingleton : public CommonSafeTimer<ceph::mutex> {
public:
  // 事件执行与取消共用此锁，回调期间仍持锁。
  ceph::mutex timer_lock = ceph::make_mutex("cephfs::mirror::timer_lock");

  // 启用持锁回调模式，使调度和取消不会同时改写事件指针。
  explicit SafeTimerSingleton(CephContext *cct)
    : SafeTimer(cct, timer_lock, true) {
    // 构造共享对象时启动定时器线程。
    init();
  }
};

// 提供处理镜像完成通知的单线程工作队列。
class ThreadPoolSingleton : public ThreadPool {
public:
  // 该队列由镜像对象在退出时排空并删除。
  ContextWQ *work_queue = nullptr;

  // 使用一个工作线程串行消费交付到此队列的回调。
  explicit ThreadPoolSingleton(CephContext *cct)
    : ThreadPool(cct, "Mirror::thread_pool", "tp_mirror", 1) {
    // 六十秒是工作队列的超时参数，调度周期另从配置读取。
    work_queue = new ContextWQ("Mirror::work_queue", ceph::make_timespan(60), this);

    // 队列建立后启动消费者。
    start();
  }
};

} // anonymous namespace

// 启用动作出队后仍需存活到文件系统初始化返回。
struct Mirror::C_EnableMirroring : Context {
  // 借用守护进程调度入口。
  Mirror *mirror;
  // 保存事件中的文件系统身份，供异步完成时查表。
  Filesystem filesystem;
  // 保留启用事件携带的元数据池编号。
  uint64_t pool_id;

  // 复制启用参数，使动作独立于本轮文件系统图。
  C_EnableMirroring(Mirror *mirror, const Filesystem &filesystem, uint64_t pool_id)
    : mirror(mirror),
      filesystem(filesystem),
      pool_id(pool_id) {
  }

  // 出队时启动初始化，传入值并非初始化结果。
  void finish(int r) override {
    enable_mirroring();
  }

  // 把异步初始化结果接回仍存活的动作对象。
  void enable_mirroring() {
    Context *ctx = new C_CallbackAdapter<C_EnableMirroring,
                                         &C_EnableMirroring::handle_enable_mirroring>(this);
    // 由调度器在持锁状态下创建文件系统镜像。
    mirror->enable_mirroring(filesystem, pool_id, ctx);
  }

  // 上层更新在途状态后，本动作才可销毁。
  void handle_enable_mirroring(int r) {
    mirror->handle_enable_mirroring(filesystem, r);
    // 释放跨越异步调用保留的上下文。
    delete this;
  }

  // context needs to live post completion
  // 覆盖默认完成行为，避免刚发起初始化就销毁自身。
  void complete(int r) override {
    finish(r);
  }
};

// 对应配置中的停用事件，停机完成后才从动作表回收实例。
struct Mirror::C_DisableMirroring : Context {
  // 指向维护动作表的守护进程。
  Mirror *mirror;
  // 保留停用目标，完成时仍需用它查表。
  Filesystem filesystem;

  // 复制事件身份供关闭回调使用。
  C_DisableMirroring(Mirror *mirror, const Filesystem &filesystem)
    : mirror(mirror),
      filesystem(filesystem) {
  }

  // 调度到队首时才真正发起停用。
  void finish(int r) override {
    disable_mirroring();
  }

  // 将关闭结果转回当前停用动作。
  void disable_mirroring() {
    Context *ctx = new C_CallbackAdapter<C_DisableMirroring,
                                         &C_DisableMirroring::handle_disable_mirroring>(this);
    // 显式关闭镜像时要求清理该文件系统的持久化统计。
    mirror->disable_mirroring(filesystem, ctx, true);
  }

  // 先由调度器处理剩余队列，再释放停用动作。
  void handle_disable_mirroring(int r) {
    mirror->handle_disable_mirroring(filesystem, r);
    // 最后一次回调负责结束该对象的生命周期。
    delete this;
  }

  // context needs to live post completion
  // 出队只启动关闭，保留对象等待异步返回。
  void complete(int r) override {
    finish(r);
  }
};

// 同一个队列元素表示一个远端的一次增删。
struct Mirror::C_PeerUpdate : Context {
  // 借用调度器访问当前文件系统实例。
  Mirror *mirror;
  // 确定本次更新属于哪个动作队列。
  Filesystem filesystem;
  // 保存配置图中的远端副本。
  Peer peer;
  // 默认执行新增，移除事件显式传入真值。
  bool remove = false;

  // 新增事件沿用默认操作方向。
  C_PeerUpdate(Mirror *mirror, const Filesystem &filesystem,
               const Peer &peer)
    : mirror(mirror),
      filesystem(filesystem),
      peer(peer) {
  }
  // 允许移除事件携带明确的操作方向。
  C_PeerUpdate(Mirror *mirror, const Filesystem &filesystem,
               const Peer &peer, bool remove)
    : mirror(mirror),
      filesystem(filesystem),
      peer(peer),
      remove(remove) {
  }

  // 在定时调度持锁期间同步执行本次变更。
  void finish(int r) override {
    // 移除分支停止远端并清理对应统计。
    if (remove) {
      mirror->remove_peer(filesystem, peer);
    } else {
      // 新增分支尝试为已分配目录启动重放。
      mirror->add_peer(filesystem, peer);
    }
  }
};

// 将关闭旧连接和重新启用串在同一重启动作内。
struct Mirror::C_RestartMirroring : Context {
  // 重启期间仍由原调度器维护文件系统记录。
  Mirror *mirror;
  // 两阶段操作使用同一文件系统键。
  Filesystem filesystem;
  // 为新连接保留原元数据池编号。
  uint64_t pool_id;
  // 复制期望远端，旧实例释放后仍可恢复。
  Peers peers;

  // 在开始关闭前取得重建所需的完整参数。
  C_RestartMirroring(Mirror *mirror, const Filesystem &filesystem,
                     uint64_t pool_id, const Peers &peers)
    : mirror(mirror),
      filesystem(filesystem),
      pool_id(pool_id),
      peers(peers) {
  }

  // 调度器启动重启时先关闭旧实例。
  void finish(int r) override {
    disable_mirroring();
  }

  // 将关闭回调直接连接到重启的下一阶段。
  void disable_mirroring() {
    Context *ctx = new C_CallbackAdapter<C_RestartMirroring,
                                         &C_RestartMirroring::handle_disable_mirroring>(this);
    // 使用默认关闭选项保留统计，供新重放器读取。
    mirror->disable_mirroring(filesystem, ctx);
  }

  // 即使旧实例初始化失败而返回错误，也继续尝试重建。
  void handle_disable_mirroring(int r) {
    enable_mirroring();
  }

  // 从工作队列回到调度器，替换旧实例。
  void enable_mirroring() {
    // 异步回调已离开原调度临界区，需重新锁住动作表。
    std::scoped_lock locker(mirror->m_lock);
    Context *ctx = new C_CallbackAdapter<C_RestartMirroring,
                                         &C_RestartMirroring::handle_enable_mirroring>(this);
    // 重启标志允许复用同一个在途动作并释放旧实例。
    mirror->enable_mirroring(filesystem, pool_id, ctx, true);
  }

  // 新实例初始化返回后完成整个重启。
  void handle_enable_mirroring(int r) {
    // 只有初始化成功才会把保存的远端加入新实例。
    mirror->handle_enable_mirroring(filesystem, peers, r);
    // 上一步的内部锁已释放，此处单独清除跨阶段标志。
    mirror->_unset_restarting(filesystem);
    // 两次异步调用均已返回，释放保存的重启参数。
    delete this;
  }

  // context needs to live post completion
  // 关闭和启用都依赖此对象，不能由首次完成调用自动删除。
  void complete(int r) override {
    finish(r);
  }
};

// 准备共享工作线程和周期调度，配置订阅留到主循环启动。
Mirror::Mirror(CephContext *cct, const std::vector<const char*> &args,
                MonClient *monc, Messenger *msgr)
  : m_cct(cct),
    m_args(args),
    m_monc(monc),
    m_msgr(msgr),
    m_listener(this),
    m_local(new librados::Rados()) {
  // 从进程上下文取出或首次创建工作线程池。
  auto thread_pool = &(cct->lookup_or_create_singleton_object<ThreadPoolSingleton>(
                         "cephfs::mirror::thread_pool", false, cct));
  // 取得与其互斥量成对使用的安全定时器。
  auto safe_timer = &(cct->lookup_or_create_singleton_object<SafeTimerSingleton>(
                        "cephfs::mirror::safe_timer", false, cct));
  m_thread_pool = thread_pool;
  // 后续各层使用同一队列异步交付结果。
  m_work_queue = thread_pool->work_queue;
  m_timer = safe_timer;
  m_timer_lock = &safe_timer->timer_lock;
  // 在定时器锁内安装首个事件，与事件自行续约保持一致。
  std::scoped_lock timer_lock(*m_timer_lock);
  // 首轮检查即使没有文件系统也会继续安排下轮。
  schedule_mirror_update_task();
}

// 停止事件来源后排空已排队的完成通知。
Mirror::~Mirror() {
  dout(10) << dendl;
  {
    // 在定时器锁下停止定时器，避免回调再安排事件。
    std::scoped_lock timer_lock(*m_timer_lock);
    m_timer->shutdown();
  }

  // 等队列任务处理结束再销毁队列。
  m_work_queue->drain();
  delete m_work_queue;
  {
    // 在调度锁内完成线程池停机。
    std::scoped_lock locker(m_lock);
    m_thread_pool->stop();
  }
}

// 为接收文件系统图建立经过认证的监视器会话。
int Mirror::init_mon_client() {
  dout(20) << dendl;

  // 监视器客户端通过守护进程已有的消息器通信。
  m_monc->set_messenger(m_msgr);
  // 把监视器协议处理放在后续图监听器之前。
  m_msgr->add_dispatcher_head(m_monc);
  // 请求与监视器通信所需的服务密钥。
  m_monc->set_want_keys(CEPH_ENTITY_TYPE_MON);

  // 先初始化会话组件，失败时不再尝试认证。
  int r = m_monc->init();
  if (r < 0) {
    derr << ": failed to init mon client: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 将挂载超时按秒传入认证等待接口。
  r = m_monc->authenticate(duration<double>(m_cct->_conf.get_val<seconds>("client_mount_timeout")).count());
  // 认证失败时不能继续用未确认的客户端身份订阅。
  if (r < 0) {
    derr << ": failed to authenticate to monitor: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 取得监视器分配的全局客户端编号。
  client_t me = m_monc->get_global_id();
  // 用认证后的身份更新消息器名称。
  m_msgr->set_myname(entity_name_t::CLIENT(me.v));
  return 0;
}

// 先建立服务登记所需的本地连接，再准备配置订阅会话。
int Mirror::init(std::string &reason) {
  dout(20) << dendl;

  // 与构造时已安排的定时检查串行完成初始化。
  std::scoped_lock locker(m_lock);

  // 本地服务连接沿用进程的集群上下文。
  int r = m_local->init_with_context(m_cct);
  // 初始化句柄失败时还不能连接集群。
  if (r < 0) {
    derr << ": could not initialize rados handler" << dendl;
    return r;
  }

  // 建立服务登记和属性更新所用的本地连接。
  r = m_local->connect();
  // 连接失败直接返回底层错误。
  if (r < 0) {
    derr << ": error connecting to local cluster" << dendl;
    return r;
  }

  // 在监听配置前准备服务登记对象。
  m_service_daemon = std::make_unique<ServiceDaemon>(m_cct, m_local);
  // 注册镜像守护进程，供后续发布文件系统和远端属性。
  r = m_service_daemon->init();
  // 注册失败时不再初始化监视器会话。
  if (r < 0) {
    derr << ": error registering service daemon: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 服务登记成功后建立接收文件系统图的通道。
  r = init_mon_client();
  // 将会话初始化或认证错误交给启动方。
  if (r < 0) {
    return r;
  }

  std::string labels = ceph::perf_counters::key_create("cephfs_mirror");
  PerfCountersBuilder plb(m_cct, labels, l_cephfs_mirror_first, l_cephfs_mirror_last);

  auto prio = m_cct->_conf.get_val<int64_t>("cephfs_mirror_perf_stats_prio");
  plb.add_u64(l_cephfs_mirror_file_systems_mirrorred,
	      "mirrored_filesystems", "Filesystems mirrored", "mir", prio);
  plb.add_u64_counter(l_cephfs_mirror_file_systems_mirror_enable_failures,
		      "mirror_enable_failures", "Mirroring enable failures", "mirf", prio);
  m_perf_counters = plb.create_perf_counters();
  m_cct->get_perfcounters_collection()->add(m_perf_counters);

  return 0;
}

// 由信号路径发起退出，主循环负责等待各实例关闭。
void Mirror::shutdown() {
  dout(20) << dendl;
  // 先阻止新动作入队，再撤销图订阅。
  m_stopping = true;
  // 让集群监听器忽略已在途的后续配置图。
  m_cluster_watcher->shutdown();
  // 唤醒主循环检查停止条件。
  m_cond.notify_all();

  PerfCounters *perf_counters = nullptr;
  std::swap(perf_counters, m_perf_counters);
  if (perf_counters != nullptr) {
    m_cct->get_perfcounters_collection()->remove(perf_counters);
    delete perf_counters;
  }
}

void Mirror::reopen_logs() {
  for (auto &[filesystem, mirror_action] : m_mirror_actions) {
    mirror_action.fs_mirror->reopen_logs();
  }
  g_ceph_context->reopen_logs();
}

// 在调度锁内分发信号，避免停机与配置入队交错。
void Mirror::handle_signal(int signum) {
  dout(10) << ": signal=" << signum << dendl;

  std::scoped_lock locker(m_lock);
  switch (signum) {
  case SIGHUP:
    reopen_logs();
    break;
  // 中断和终止信号共用有序关闭路径。
  case SIGINT:
  case SIGTERM:
    shutdown();
    break;
  // 未注册的信号类型视为调用错误。
  default:
    ceph_abort_msgf("unexpected signal %d", signum);
  }
}

// 重启后的启用结果还决定是否恢复旧实例的远端集合。
void Mirror::handle_enable_mirroring(const Filesystem &filesystem,
                                     const Peers &peers, int r) {
  dout(20) << ": filesystem=" << filesystem << ", peers=" << peers
           << ", r=" << r << dendl;

  // 锁住动作表，防止调度线程在远端恢复中途执行后续动作。
  std::scoped_lock locker(m_lock);
  auto &mirror_action = m_mirror_actions.at(filesystem);

  // 新连接初始化失败时保留失败实例，供定时检查再次判断。
  if (r < 0) {
    derr << ": failed to initialize FSMirror for filesystem=" << filesystem
         << ": " << cpp_strerror(r) << dendl;
    // since init failed, don't assert, just unset it directly
    // 清除在途状态并唤醒等待退出的主循环。
    mirror_action.action_in_progress = false;
    m_cond.notify_all();
    // 登记本次启用失败，不对失败实例启动远端。
    m_service_daemon->add_or_update_fs_attribute(filesystem.fscid,
                                                 SERVICE_DAEMON_MIRROR_ENABLE_FAILED_KEY,
                                                 true);
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_file_systems_mirror_enable_failures);
    }
    return;
  }

  // 成功回调应对应已登记的异步启用动作。
  ceph_assert(mirror_action.action_in_progress);

  // 在锁内解除占用，等待者要到释放锁后才能继续。
  mirror_action.action_in_progress = false;
  m_cond.notify_all();

  // 逐个恢复重启前记录的目标远端。
  for (auto &peer : peers) {
    // 用新实例的挂载和连接重新创建重放器。
    mirror_action.fs_mirror->add_peer(peer);
  }

  dout(10) << ": Initialized FSMirror for filesystem=" << filesystem << dendl;
  if (m_perf_counters) {
    m_perf_counters->inc(l_cephfs_mirror_file_systems_mirrorred);
  }
}

// 普通启用只交付初始化结果，远端增删由各自的队列元素执行。
void Mirror::handle_enable_mirroring(const Filesystem &filesystem, int r) {
  dout(20) << ": filesystem=" << filesystem << ", r=" << r << dendl;

  // 与下一轮调度串行更新该文件系统的在途标志。
  std::scoped_lock locker(m_lock);
  auto &mirror_action = m_mirror_actions.at(filesystem);
  
  // 初始化失败也要结束当前动作，否则停机可能一直等待。
  if (r < 0) {
    derr << ": failed to initialize FSMirror for filesystem=" << filesystem
         << ": " << cpp_strerror(r) << dendl;
    // since init failed, don't assert, just unset it directly
    // 释放占用并唤醒条件等待者。
    mirror_action.action_in_progress = false;
    m_cond.notify_all();
    // 将失败登记在该文件系统名下。
    m_service_daemon->add_or_update_fs_attribute(filesystem.fscid,
                                                 SERVICE_DAEMON_MIRROR_ENABLE_FAILED_KEY,
                                                 true);
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_file_systems_mirror_enable_failures);
    }
    return;
  }

  // 正常初始化完成时应仍占用当前动作。
  ceph_assert(mirror_action.action_in_progress);

  // 允许以后一个调度周期继续消费远端事件。
  mirror_action.action_in_progress = false;
  // 通知主循环重新检查正在等待的启停条件。
  m_cond.notify_all();

  dout(10) << ": Initialized FSMirror for filesystem=" << filesystem << dendl;
  if (m_perf_counters) {
    m_perf_counters->inc(l_cephfs_mirror_file_systems_mirrorred);
  }
}

// 在动作表中建立新实例，并安排异步交付初始化结果。
void Mirror::enable_mirroring(const Filesystem &filesystem, uint64_t local_pool_id,
                              Context *on_finish, bool is_restart) {
  // 调用者须持有调度锁，检查和占用动作不能分开。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  auto &mirror_action = m_mirror_actions.at(filesystem);
  // 重启时旧实例已走过关闭回调，可以释放其所有权。
  if (is_restart) {
    mirror_action.fs_mirror.reset();
  } else {
    // 普通启用不能覆盖仍在执行的动作。
    ceph_assert(!mirror_action.action_in_progress);
  }

  // 创建前必须没有其他实例占据该位置。
  ceph_assert(!mirror_action.fs_mirror);

  dout(10) << ": starting FSMirror: filesystem=" << filesystem << dendl;

  // 在发起可能立即返回错误的初始化前先登记在途状态。
  mirror_action.action_in_progress = true;
  // 将新实例交给动作表持有，供完成回调按文件系统查找。
  mirror_action.fs_mirror = std::make_unique<FSMirror>(m_cct, filesystem, local_pool_id,
                                                       m_service_daemon.get(), m_args, m_work_queue);
  // 即使初始化同步失败也通过队列交付，避免直接重入调度锁。
  mirror_action.fs_mirror->init(new C_AsyncCallback<ContextWQ>(m_work_queue, on_finish));
}

// 接收启用通知时仅保存目标配置和待执行动作。
void Mirror::mirroring_enabled(const Filesystem &filesystem, uint64_t local_pool_id) {
  dout(10) << ": filesystem=" << filesystem << ", pool_id=" << local_pool_id << dendl;

  // 与定时器消费和信号停机使用同一把锁。
  std::scoped_lock locker(m_lock);
  // 停机后忽略已从集群监听器发出的迟到事件。
  if (m_stopping) {
    return;
  }

  // 首次启用时建表，已有条目则保留先前排队的动作。
  auto p = m_mirror_actions.emplace(filesystem, MirrorAction(local_pool_id));
  auto &mirror_action = p.first->second;
  // 先更新配置意图，再把实际启用追加到队尾。
  mirror_action.mirroring_enabled = true;
  // 定时任务到达该队首时才创建实例。
  mirror_action.action_ctxs.push_back(new C_EnableMirroring(this, filesystem, local_pool_id));
}

// 普通停用返回后释放实例，并决定是否保留动作表条目。
void Mirror::handle_disable_mirroring(const Filesystem &filesystem, int r) {
  dout(10) << ": filesystem=" << filesystem << ", r=" << r << dendl;

  // 与配置追加动作及停机遍历串行修改表项。
  std::scoped_lock locker(m_lock);
  auto &mirror_action = m_mirror_actions.at(filesystem);

  // 初始化失败的短路分支未占用关闭动作，无需解除占用。
  if (!mirror_action.fs_mirror->is_init_failed()) {
    ceph_assert(mirror_action.action_in_progress);
    // 无论注销结果如何都结束实际发起过的关闭动作。
    mirror_action.action_in_progress = false;
    // 让等待异步动作结束的主循环重新取锁检查。
    m_cond.notify_all();
  }

  // 进程退出时由主循环自己释放实例，保留它正在遍历的记录。
  if (!m_stopping) {
    // 正常停用在此销毁旧实例。
    mirror_action.fs_mirror.reset();
    // 已有后续启用等动作时必须保留队列。
    if (mirror_action.action_ctxs.empty()) {
      dout(10) << ": no pending actions for filesystem=" << filesystem << dendl;
      // 空队列且不在进程停机期间才删除整项。
      m_mirror_actions.erase(filesystem);
    }
  }

  if (m_perf_counters) {
    m_perf_counters->dec(l_cephfs_mirror_file_systems_mirrorred);
  }
}

// 为普通停用和故障重启选择相同的关闭入口。
void Mirror::disable_mirroring(const Filesystem &filesystem, Context *on_finish,
                               bool purge_persisted_sync_stats) {
  // 在调度锁内检查实例和动作占用情况。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  auto &mirror_action = m_mirror_actions.at(filesystem);
  // 关闭的目标必须存在且没有其他在途启停。
  ceph_assert(mirror_action.fs_mirror);
  ceph_assert(!mirror_action.action_in_progress);

  // 初始化未成功时跳过依赖完整监听器的关闭链。
  if (mirror_action.fs_mirror->is_init_failed()) {
    dout(10) << ": init failed for filesystem=" << filesystem << dendl;
    // 通过队列返回参数错误，重启回调仍会尝试重新启用。
    m_work_queue->queue(on_finish, -EINVAL);
    return;
  }

  // 正常关闭先占用当前文件系统的动作位置。
  mirror_action.action_in_progress = true;
  // 将清理选项透传给实例，完成后在队列中继续相应流程。
  mirror_action.fs_mirror->shutdown(
    new C_AsyncCallback<ContextWQ>(m_work_queue, on_finish),
    purge_persisted_sync_stats);
}

// 收到停用事件时立即阻止未来重启，实际关闭按顺序执行。
void Mirror::mirroring_disabled(const Filesystem &filesystem) {
  dout(10) << ": filesystem=" << filesystem << dendl;

  // 锁住配置意图和队列，避免定时器看到两者更新到一半。
  std::scoped_lock locker(m_lock);
  // 进程退出由主循环接管，无需再排普通停用。
  if (m_stopping) {
    dout(5) << "shutting down" << dendl;
    return;
  }

  auto &mirror_action = m_mirror_actions.at(filesystem);
  // 即使尚未执行关闭，也不再为该配置安排故障重启。
  mirror_action.mirroring_enabled = false;
  // 将要求清理统计的停用动作排到之前的事件之后。
  mirror_action.action_ctxs.push_back(new C_DisableMirroring(this, filesystem));
}

// 在队首执行新增远端，依赖已建立的文件系统实例。
void Mirror::add_peer(const Filesystem &filesystem, const Peer &peer) {
  // 必须从持调度锁的动作执行路径调用。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  auto &mirror_action = m_mirror_actions.at(filesystem);
  // 检查实例已存在且没有异步启停占用。
  ceph_assert(mirror_action.fs_mirror);
  ceph_assert(!mirror_action.action_in_progress);

  // 将远端交给文件系统层创建重放器。
  mirror_action.fs_mirror->add_peer(peer);
}

// 接收新增配置，保留远端副本到调度时使用。
void Mirror::peer_added(const Filesystem &filesystem, const Peer &peer) {
  dout(20) << ": filesystem=" << filesystem << ", peer=" << peer << dendl;

  // 与停机标志和队首消费同步。
  std::scoped_lock locker(m_lock);
  // 停止接纳配置后丢弃迟到的新增事件。
  if (m_stopping) {
    dout(5) << "shutting down" << dendl;
    return;
  }

  auto &mirror_action = m_mirror_actions.at(filesystem);
  // 默认方向为新增，排在该文件系统的启用动作之后。
  mirror_action.action_ctxs.push_back(new C_PeerUpdate(this, filesystem, peer));
}

// 在动作队列中执行移除，等待对应重放器停止。
void Mirror::remove_peer(const Filesystem &filesystem, const Peer &peer) {
  // 调度器持锁期间当前实例不能被替换。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  auto &mirror_action = m_mirror_actions.at(filesystem);
  // 移除要求目标实例存在且启停动作已经结束。
  ceph_assert(mirror_action.fs_mirror);
  ceph_assert(!mirror_action.action_in_progress);

  // 由文件系统层摘除重放器并清除远端统计。
  mirror_action.fs_mirror->remove_peer(peer);
}

// 将图差集中的移除请求转换为队列动作。
void Mirror::peer_removed(const Filesystem &filesystem, const Peer &peer) {
  dout(20) << ": filesystem=" << filesystem << ", peer=" << peer << dendl;

  // 同一把锁保护停止检查和移除入队。
  std::scoped_lock locker(m_lock);
  // 主循环已接管停机时不再增加待执行动作。
  if (m_stopping) {
    dout(5) << "shutting down" << dendl;
    return;
  }

  auto &mirror_action = m_mirror_actions.at(filesystem);
  // 显式传入移除标志以区别默认的新增动作。
  mirror_action.action_ctxs.push_back(new C_PeerUpdate(this, filesystem, peer, true));
}

// 每轮先判断是否需要重建，再为每个空闲文件系统推进至多一个普通动作。
void Mirror::update_fs_mirrors() {
  dout(20) << dendl;

  // 每轮按秒读取隔离和普通失败各自的重启间隔。
  seconds blocklist_interval = g_ceph_context->_conf.get_val<seconds>
    ("cephfs_mirror_restart_mirror_on_blocklist_interval");
  seconds failed_interval = g_ceph_context->_conf.get_val<seconds>
    ("cephfs_mirror_restart_mirror_on_failure_interval");

  {
    // 定时器回调持有定时器锁，再取调度锁检查并启动动作。
    std::scoped_lock locker(m_lock);
    // 各文件系统分别判断，某个实例等待异步回调时可跳过它。
    for (auto &[filesystem, mirror_action] : m_mirror_actions) {
      // 仅对仍启用的已有实例检查失败，间隔须为正且经过的整秒数须严格大于它。
      auto failed_restart = mirror_action.mirroring_enabled && mirror_action.fs_mirror &&
        mirror_action.fs_mirror->is_failed() &&
        (failed_interval.count() > 0 && duration_cast<seconds>(clock::now() - mirror_action.fs_mirror->get_failed_ts()).count() > failed_interval.count());
      // 隔离使用独立时间戳和阈值，零值关闭这类自动重启。
      auto blocklisted_restart = mirror_action.mirroring_enabled && mirror_action.fs_mirror &&
        mirror_action.fs_mirror->is_blocklisted() &&
        (blocklist_interval.count() > 0 && duration_cast<seconds>(clock::now() - mirror_action.fs_mirror->get_blocklisted_ts()).count() > blocklist_interval.count());

      // 异步启停和跨阶段重启任一仍在进行时都不能再次重建。
      if (!mirror_action.action_in_progress && !_is_restarting(filesystem)) {
	// 任一计时条件满足即可触发本轮重启。
	if (failed_restart || blocklisted_restart) {
	  dout(5) << ": filesystem=" << filesystem << " failed mirroring (failed: "
		  << failed_restart << ", blocklisted: " << blocklisted_restart << ")" << dendl;
	  // 在发起旧实例关闭前标记整次重启。
	  _set_restarting(filesystem);
	  // 复制目标集合，避免旧实例销毁后丢失远端配置。
	  auto peers = mirror_action.fs_mirror->get_peers();
	  // 将原池编号和远端副本交给跨阶段回调。
	  auto ctx =  new C_RestartMirroring(this, filesystem, mirror_action.pool_id, peers);
	  // 同步进入关闭阶段，后续启用由关闭结果触发。
	  ctx->complete(0);
	}
      }

      // 尚未达到重启阈值并不阻止普通动作，仍须检查队列和两种占用状态。
      if (!failed_restart && !blocklisted_restart && !mirror_action.action_ctxs.empty()
          && !mirror_action.action_in_progress && !_is_restarting(filesystem)) {
        // 先取出并移除队首，确保本轮只分发一次。
        auto ctx = std::move(mirror_action.action_ctxs.front());
        mirror_action.action_ctxs.pop_front();
        // 当前线程直接执行动作入口，异步启停结果稍后返回。
        ctx->complete(0);
      }
    }
  }

  // 释放调度锁后在定时器锁内安排下一轮。
  schedule_mirror_update_task();
}

// 用单次定时事件自我续约，避免重复挂入多个检查。
void Mirror::schedule_mirror_update_task() {
  // 上一次事件必须已经清空，当前调用者还须持定时器锁。
  ceph_assert(m_timer_task == nullptr);
  ceph_assert(ceph_mutex_is_locked(*m_timer_lock));

  // 保存事件指针供停机取消。
  m_timer_task = new LambdaContext([this](int _) {
                                     // 先解除当前事件的登记，再进入会安排下次事件的检查。
                                     m_timer_task = nullptr;
                                     update_fs_mirrors();
                                   });
  // 从配置读取两轮检查之间等待的秒数。
  double after = g_ceph_context->_conf.get_val<seconds>
    ("cephfs_mirror_action_update_interval").count();
  dout(20) << ": scheduling fs mirror update (" << m_timer_task << ") after "
           << after << " seconds" << dendl;
  // 相对当前时间安排下一次检查。
  m_timer->add_event_after(after, m_timer_task);
}

// 接收配置直到停止信号到来，然后取消调度并逐个关闭实例。
void Mirror::run() {
  dout(20) << dendl;

  // 使用可解锁的调度锁，条件等待期间允许异步回调推进。
  std::unique_lock locker(m_lock);
  // 将服务登记和事件接收者交给集群监听器。
  m_cluster_watcher.reset(new ClusterWatcher(m_cct, m_monc, m_service_daemon.get(), m_listener));
  // 把图监听器放在现有消息分发器之后。
  m_msgr->add_dispatcher_tail(m_cluster_watcher.get());

  // 此处未检查订阅返回值，调用后直接进入退出等待。
  m_cluster_watcher->init();
  // 等待期间释放调度锁，唤醒后持锁复查停止标志。
  m_cond.wait(locker, [this]{return m_stopping;});

  // 定时回调先拿定时器锁再拿调度锁，退出时先放下调度锁以免反序等待。
  locker.unlock();
  {
    std::scoped_lock timer_lock(*m_timer_lock);
    // 若仍有待执行事件，取消它以阻止继续调度。
    if (m_timer_task != nullptr) {
      dout(10) << ": canceling timer task=" << m_timer_task << dendl;
      // 取消后清空对应指针，后续不再安排新一轮。
      m_timer->cancel_event(m_timer_task);
      m_timer_task = nullptr;
    }
  }
  // 停止周期调度后重新锁住动作表。
  locker.lock();

  // 逐个收回实例，不继续消费队列中尚未开始的动作。
  for (auto &[filesystem, mirror_action] : m_mirror_actions) {
    dout(10) << ": trying to shutdown filesystem=" << filesystem << dendl;
    // wait for in-progress action and shutdown
    // 仅等待异步动作标志清空，等待期间释放锁让完成回调更新它。
    m_cond.wait(locker, [&mirror_action=mirror_action] 
                {return !mirror_action.action_in_progress;});
    // 只主动关闭存在、尚未停止且初始化未失败的实例。
    if (mirror_action.fs_mirror &&
        !mirror_action.fs_mirror->is_stopping() &&
        !mirror_action.fs_mirror->is_init_failed()) {
      // 本次关闭使用独立条件对象接收结果。
      C_SaferCond cond;
      // 默认保留持久化统计，完成回调由工作队列唤醒本地等待者。
      mirror_action.fs_mirror->shutdown(new C_AsyncCallback<ContextWQ>(m_work_queue, &cond));
      // 这里仍持有调度锁，等待的是独立条件而非动作表回调。
      int r = cond.wait();
      dout(10) << ": shutdown filesystem=" << filesystem << ", r=" << r << dendl;
    }

    // 关闭返回或无需关闭时释放表项对实例的所有权。
    mirror_action.fs_mirror.reset();
  }
}

} // namespace mirror
} // namespace cephfs

