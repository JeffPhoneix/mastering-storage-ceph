// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "PoolReplayer.h"
#include "common/Cond.h"
#include "common/Formatter.h"
#include "common/admin_socket.h"
#include "common/ceph_argparse.h"
#include "common/code_environment.h"
#include "common/common_init.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "global/global_context.h"
#include "librbd/api/Config.h"
#include "librbd/api/Namespace.h"
#include "PoolMetaCache.h"
#include "RemotePoolPoller.h"
#include "ServiceDaemon.h"
#include "Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::PoolReplayer: " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {

using ::operator<<;

namespace {

const std::string SERVICE_DAEMON_INSTANCE_ID_KEY("instance_id");
const std::string SERVICE_DAEMON_LEADER_KEY("leader");

// 远端连接需隔离监视器地址和认证来源，避免沿用本地进程的覆盖值。
const std::vector<std::string> UNIQUE_PEER_CONFIG_KEYS {
  {"monmap", "mon_host", "mon_dns_srv_name", "key", "keyfile", "keyring"}};

template <typename I>
class PoolReplayerAdminSocketCommand {
public:
  PoolReplayerAdminSocketCommand(PoolReplayer<I> *pool_replayer)
    : pool_replayer(pool_replayer) {
  }
  virtual ~PoolReplayerAdminSocketCommand() {}
  virtual int call(Formatter *f) = 0;
protected:
  PoolReplayer<I> *pool_replayer;
};

template <typename I>
class StatusCommand : public PoolReplayerAdminSocketCommand<I> {
public:
  explicit StatusCommand(PoolReplayer<I> *pool_replayer)
    : PoolReplayerAdminSocketCommand<I>(pool_replayer) {
  }

  int call(Formatter *f) override {
    this->pool_replayer->print_status(f);
    return 0;
  }
};

template <typename I>
class StartCommand : public PoolReplayerAdminSocketCommand<I> {
public:
  explicit StartCommand(PoolReplayer<I> *pool_replayer)
    : PoolReplayerAdminSocketCommand<I>(pool_replayer) {
  }

  int call(Formatter *f) override {
    this->pool_replayer->start();
    return 0;
  }
};

template <typename I>
class StopCommand : public PoolReplayerAdminSocketCommand<I> {
public:
  explicit StopCommand(PoolReplayer<I> *pool_replayer)
    : PoolReplayerAdminSocketCommand<I>(pool_replayer) {
  }

  int call(Formatter *f) override {
    this->pool_replayer->stop(true);
    return 0;
  }
};

template <typename I>
class RestartCommand : public PoolReplayerAdminSocketCommand<I> {
public:
  explicit RestartCommand(PoolReplayer<I> *pool_replayer)
    : PoolReplayerAdminSocketCommand<I>(pool_replayer) {
  }

  int call(Formatter *f) override {
    this->pool_replayer->restart();
    return 0;
  }
};

template <typename I>
class FlushCommand : public PoolReplayerAdminSocketCommand<I> {
public:
  explicit FlushCommand(PoolReplayer<I> *pool_replayer)
    : PoolReplayerAdminSocketCommand<I>(pool_replayer) {
  }

  int call(Formatter *f) override {
    this->pool_replayer->flush();
    return 0;
  }
};

template <typename I>
class LeaderReleaseCommand : public PoolReplayerAdminSocketCommand<I> {
public:
  explicit LeaderReleaseCommand(PoolReplayer<I> *pool_replayer)
    : PoolReplayerAdminSocketCommand<I>(pool_replayer) {
  }

  int call(Formatter *f) override {
    this->pool_replayer->release_leader();
    return 0;
  }
};

template <typename I>
class PoolReplayerAdminSocketHook : public AdminSocketHook {
public:
  PoolReplayerAdminSocketHook(CephContext *cct, const std::string &name,
                              PoolReplayer<I> *pool_replayer)
    : admin_socket(cct->get_admin_socket()) {
    std::string command;
    int r;

    command = "rbd mirror status " + name;
    r = admin_socket->register_command(command, this,
				       "get status for rbd mirror " + name);
    if (r == 0) {
      commands[command] = new StatusCommand<I>(pool_replayer);
    }

    command = "rbd mirror start " + name;
    r = admin_socket->register_command(command, this,
				       "start rbd mirror " + name);
    if (r == 0) {
      commands[command] = new StartCommand<I>(pool_replayer);
    }

    command = "rbd mirror stop " + name;
    r = admin_socket->register_command(command, this,
				       "stop rbd mirror " + name);
    if (r == 0) {
      commands[command] = new StopCommand<I>(pool_replayer);
    }

    command = "rbd mirror restart " + name;
    r = admin_socket->register_command(command, this,
				       "restart rbd mirror " + name);
    if (r == 0) {
      commands[command] = new RestartCommand<I>(pool_replayer);
    }

    command = "rbd mirror flush " + name;
    r = admin_socket->register_command(command, this,
				       "flush rbd mirror " + name);
    if (r == 0) {
      commands[command] = new FlushCommand<I>(pool_replayer);
    }

    command = "rbd mirror leader release " + name;
    r = admin_socket->register_command(command, this,
                                       "release rbd mirror leader " + name);
    if (r == 0) {
      commands[command] = new LeaderReleaseCommand<I>(pool_replayer);
    }
  }

  ~PoolReplayerAdminSocketHook() override {
    (void)admin_socket->unregister_commands(this);
    for (auto i = commands.begin(); i != commands.end(); ++i) {
      delete i->second;
    }
  }

  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& ss,
	   bufferlist& out) override {
    auto i = commands.find(command);
    ceph_assert(i != commands.end());
    return i->second->call(f);
  }

private:
  typedef std::map<std::string, PoolReplayerAdminSocketCommand<I>*,
		   std::less<>> Commands;

  AdminSocket *admin_socket;
  Commands commands;
};

} // anonymous namespace

// 将远端轮询器发现的身份更新交还所属池。
template <typename I>
struct PoolReplayer<I>::RemotePoolPollerListener
  : public remote_pool_poller::Listener {

  // 轮询器关闭完成前，池对象必须保持有效。
  PoolReplayer<I>* m_pool_replayer;

  // 每个轮询监听器只绑定一个池与对等端组合。
  RemotePoolPollerListener(PoolReplayer<I>* pool_replayer)
    : m_pool_replayer(pool_replayer) {
  }

  // 首次结果和运行期间的身份变化共用同一入口。
  void handle_updated(const RemotePoolMeta& remote_pool_meta) override {
    m_pool_replayer->handle_remote_pool_meta_updated(remote_pool_meta);
  }
};

// 为一个本地池和对等端保存重建连接所需的参数。
template <typename I>
PoolReplayer<I>::PoolReplayer(
    Threads<I> *threads, ServiceDaemon<I> *service_daemon,
    journal::CacheManagerHandler *cache_manager_handler,
    PoolMetaCache* pool_meta_cache, int64_t local_pool_id,
    const PeerSpec &peer, const std::vector<const char*> &args) :
  // 共享服务由上层持有，后续继续传给各命名空间。
  m_threads(threads),
  m_service_daemon(service_daemon),
  m_cache_manager_handler(cache_manager_handler),
  m_pool_meta_cache(pool_meta_cache),
  // 池编号与对等端配置一起确定这次回放关系。
  m_local_pool_id(local_pool_id),
  m_peer(peer),
  m_args(args),
  m_lock(ceph::make_mutex("rbd::mirror::PoolReplayer " + stringify(peer))),
  // 线程入口和选举回调均指回当前对象。
  m_pool_replayer_thread(this),
  m_leader_listener(this) {
}

// 最终销毁时先排空池内任务，再移除保留的故障提示。
template <typename I>
PoolReplayer<I>::~PoolReplayer()
{
  // 即使初始化只完成一部分也复用关闭流程。
  shut_down();

  // pool replayer instances are generally (unless the peer gets
  // updated) preserved across errors to reduce ping-ponging of callout
  // error notifications, so this can't be done in shut_down()
  // 只有对象永久销毁时才撤销未恢复的告警。
  if (m_callout_id != service_daemon::CALLOUT_ID_NONE) {
    m_service_daemon->remove_callout(m_local_pool_id, m_callout_id);
  }

  ceph_assert(m_asok_hook == nullptr);
}

// 供守护进程判断是否因客户端被封禁而重连。
template <typename I>
bool PoolReplayer<I>::is_blocklisted() const {
  // 与池线程汇总各观察器封禁结果的写入互斥。
  std::lock_guard locker{m_lock};
  return m_blocklisted;
}

// 查询观察器当前的领导角色。
template <typename I>
bool PoolReplayer<I>::is_leader() const {
  // 锁内检查观察器是否已创建，未就绪时不能宣称自己是领导。
  std::lock_guard locker{m_lock};
  return m_leader_watcher && m_leader_watcher->is_leader();
}

// 根据池线程生命周期判断上层是否需要重试初始化。
template <typename I>
bool PoolReplayer<I>::is_running() const {
  // 手动暂停镜像不结束池线程，尚未启动或正在退出时才返回假。
  return m_pool_replayer_thread.is_started() && !m_stopping;
}

// 依次建立两端连接、缓存池身份并启动选举和周期核对。
template <typename I>
void PoolReplayer<I>::init(const std::string& site_name) {
  // 初始化持池锁，首次轮询通知必须能在等待期间交付身份。
  std::lock_guard locker{m_lock};

  // 复用池对象前旧线程必须已经退出并被回收。
  ceph_assert(!m_pool_replayer_thread.is_started());

  // reset state
  // 清除上一次停机或封禁的状态，保存本轮站点身份。
  m_stopping = false;
  m_blocklisted = false;
  m_site_name = site_name;

  dout(10) << "replaying for " << m_peer << dendl;
  // 本地沿用守护进程的集群和客户端配置，保留进程覆盖项。
  int r = init_rados(g_ceph_context->_conf->cluster,
                     g_ceph_context->_conf->name.to_str(),
                     "", "", "local cluster", &m_local_rados, false);
  // 本地连接失败更新原告警，保持线程未启动以便上层重试。
  if (r < 0) {
    m_callout_id = m_service_daemon->add_or_update_callout(
      m_local_pool_id, m_callout_id, service_daemon::CALLOUT_LEVEL_ERROR,
      "unable to connect to local cluster");
    return;
  }

  // 远端使用对等端指定的客户端和连接参数，隔离本地集群覆盖项。
  r = init_rados(m_peer.cluster_name, m_peer.client_name,
                 m_peer.mon_host, m_peer.key,
                 std::string("remote peer ") + stringify(m_peer),
                 &m_remote_rados, true);
  // 两端都连通后才能访问镜像目录，失败时不启动线程。
  if (r < 0) {
    m_callout_id = m_service_daemon->add_or_update_callout(
      m_local_pool_id, m_callout_id, service_daemon::CALLOUT_LEVEL_ERROR,
      "unable to connect to remote cluster");
    return;
  }

  // 用本地池编号打开上下文，随后才能解析对应的远端池名。
  r = m_local_rados->ioctx_create2(m_local_pool_id, m_local_io_ctx);
  // 无法访问本地池时直接退出本轮初始化。
  if (r < 0) {
    derr << "error accessing local pool " << m_local_pool_id << ": "
         << cpp_strerror(r) << dendl;
    return;
  }

  // 从本地客户端上下文加载池级配置，供后续限流器使用。
  auto cct = reinterpret_cast<CephContext *>(m_local_io_ctx.cct());
  librbd::api::Config<I>::apply_pool_overrides(m_local_io_ctx, &cct->_conf);

  // 查询本地池的镜像 UUID，供远端轮询和镜像状态标识来源。
  r = librbd::cls_client::mirror_uuid_get(&m_local_io_ctx,
                                          &m_local_mirror_uuid);
  // 本地身份缺失时无法建立镜像关系，登记错误后返回。
  if (r < 0) {
    derr << "failed to retrieve local mirror uuid from pool "
         << m_local_io_ctx.get_pool_name() << ": " << cpp_strerror(r) << dendl;
    m_callout_id = m_service_daemon->add_or_update_callout(
      m_local_pool_id, m_callout_id, service_daemon::CALLOUT_LEVEL_ERROR,
      "unable to query local mirror uuid");
    return;
  }

  // 查询远端集群 FSID，避免不同集群同号池共用缓存键。
  r = m_remote_rados->cluster_fsid(&m_remote_fsid);
  // 缺少集群标识时不能发布远端身份。
  if (r < 0) {
    derr << "failed to retrieve remote cluster fsid: " << cpp_strerror(r)
	 << dendl;
    return;
  }

  // 远端池按本地池名查找，不能复用本地池编号。
  r = m_remote_rados->ioctx_create(m_local_io_ctx.get_pool_name().c_str(),
                                   m_remote_io_ctx);
  // 远端池暂不可访问时登记警告并留待上层重试。
  if (r < 0) {
    derr << "error accessing remote pool " << m_local_io_ctx.get_pool_name()
         << ": " << cpp_strerror(r) << dendl;
    m_callout_id = m_service_daemon->add_or_update_callout(
      m_local_pool_id, m_callout_id, service_daemon::CALLOUT_LEVEL_WARNING,
      "unable to access remote pool");
    return;
  }

  dout(10) << "connected to " << m_peer << dendl;

  // 按本地池配置限制各命名空间同时执行的镜像同步数。
  m_image_sync_throttler.reset(
      Throttler<I>::create(cct, "rbd_mirror_concurrent_image_syncs"));

  // 删除任务单独计数，不占同步任务的并发额度。
  m_image_deletion_throttler.reset(
      Throttler<I>::create(cct, "rbd_mirror_concurrent_image_deletions"));

  // 先持有监听器，再把它交给远端轮询器。
  m_remote_pool_poller_listener.reset(new RemotePoolPollerListener(this));
  // 轮询利用站点名和本地镜像身份识别远端对等关系。
  m_remote_pool_poller.reset(RemotePoolPoller<I>::create(
    m_threads, m_remote_io_ctx, m_site_name, m_local_mirror_uuid,
    *m_remote_pool_poller_listener));

  // 用条件对象把异步首轮结果接回当前初始化线程。
  C_SaferCond on_pool_poller_init;
  m_remote_pool_poller->init(&on_pool_poller_init);
  // 首轮变化会先通知监听器，再完成此等待。
  r = on_pool_poller_init.wait();
  // 首次轮询失败则释放轮询器，不发布未验证的池身份。
  if (r < 0) {
    derr << "failed to initialize remote pool poller: " << cpp_strerror(r)
         << dendl;
    m_callout_id = m_service_daemon->add_or_update_callout(
      m_local_pool_id, m_callout_id, service_daemon::CALLOUT_LEVEL_ERROR,
      "unable to initialize remote pool poller");
    m_remote_pool_poller.reset();
    return;
  }

  // 此后各命名空间都依赖非空的远端池镜像 UUID。
  ceph_assert(!m_remote_pool_meta.mirror_uuid.empty());
  // 以远端实际池编号和集群 FSID 发布快照回放要查询的身份。
  m_pool_meta_cache->set_remote_pool_meta(
    m_remote_fsid, m_remote_io_ctx.get_id(), m_remote_pool_meta);
  // 本地父池查询只需要本地池编号。
  m_pool_meta_cache->set_local_pool_meta(
    m_local_io_ctx.get_id(), {m_local_mirror_uuid});

  // 缓存就绪后才允许领导权回调启动命名空间任务。
  m_leader_watcher.reset(LeaderWatcher<I>::create(m_threads, m_local_io_ctx,
                                                  &m_leader_listener));
  // 初始化本地池的选举与成员观察通道。
  r = m_leader_watcher->init();
  // 此时缓存已发布，后续关闭仍须停止轮询并撤销记录。
  if (r < 0) {
    derr << "error initializing leader watcher: " << cpp_strerror(r) << dendl;
    m_callout_id = m_service_daemon->add_or_update_callout(
      m_local_pool_id, m_callout_id, service_daemon::CALLOUT_LEVEL_ERROR,
      "unable to initialize leader messenger object");
    m_leader_watcher.reset();
    return;
  }

  // 整条初始化链成功才撤销此前失败所保留的告警。
  if (m_callout_id != service_daemon::CALLOUT_ID_NONE) {
    m_service_daemon->remove_callout(m_local_pool_id, m_callout_id);
    m_callout_id = service_daemon::CALLOUT_ID_NONE;
  }

  // 将本地连接的实例 ID 登记为池属性。
  m_service_daemon->add_or_update_attribute(
    m_local_io_ctx.get_id(), SERVICE_DAEMON_INSTANCE_ID_KEY,
    stringify(m_local_io_ctx.get_instance_id()));

  // 最后启动周期线程，上层据线程状态判断初始化是否成功。
  m_pool_replayer_thread.create("pool replayer");
}

// 先让命名空间全部退出，再释放它们借用的池级资源。
template <typename I>
void PoolReplayer<I>::shut_down() {
  dout(20) << dendl;
  {
    // 在池锁内设置停止条件并唤醒可能正在等待的线程。
    std::lock_guard l{m_lock};
    m_stopping = true;
    m_cond.notify_all();
  }
  // 初始化失败时可能没有线程，已启动时须在锁外等待其退出。
  if (m_pool_replayer_thread.is_started()) {
    // 池线程退出前还要取池锁完成最后一次清退。
    m_pool_replayer_thread.join();
  }

  // 命名空间退出后再停止领导观察器，兼容尚未创建的情况。
  if (m_leader_watcher) {
    m_leader_watcher->shut_down();
  }
  m_leader_watcher.reset();

  // 保留轮询器意味着需等待它停止并清理两端身份缓存。
  if (m_remote_pool_poller) {
    C_SaferCond ctx;
    // 提交异步关闭，保持监听器和连接有效直到回调返回。
    m_remote_pool_poller->shut_down(&ctx);
    // 等最后一次轮询结束，避免撤销身份后又收到本轮通知。
    ctx.wait();

    // 撤销时使用登记时同一组远端集群和池编号。
    m_pool_meta_cache->remove_remote_pool_meta(m_remote_fsid,
                                               m_remote_io_ctx.get_id());
    // 本地缓存按本地池编号单独撤销。
    m_pool_meta_cache->remove_local_pool_meta(m_local_io_ctx.get_id());
  }
  // 先销毁轮询器，再释放它借用的监听器。
  m_remote_pool_poller.reset();
  m_remote_pool_poller_listener.reset();

  // 清退命名空间后才可回收共享的两种限流器。
  m_image_sync_throttler.reset();
  m_image_deletion_throttler.reset();

  // 放下池对象持有的两端客户端引用。
  m_local_rados.reset();
  m_remote_rados.reset();
}

// 为指定集群单独构造配置上下文，成功后由输出句柄持有客户端。
template <typename I>
int PoolReplayer<I>::init_rados(const std::string &cluster_name,
			        const std::string &client_name,
                                const std::string &mon_host,
                                const std::string &key,
			        const std::string &description,
			        RadosRef *rados_ref,
                                bool strip_cluster_overrides) {
  dout(10) << "cluster_name=" << cluster_name << ", client_name=" << client_name
	   << ", mon_host=" << mon_host << ", strip_cluster_overrides="
	   << strip_cluster_overrides << dendl;

  // NOTE: manually bootstrap a CephContext here instead of via
  // the librados API to avoid mixing global singletons between
  // the librados shared library and the daemon
  // TODO: eliminate intermingling of global singletons within Ceph APIs
  // 按客户端实体解析名称，空串或格式错误在创建上下文前返回。
  CephInitParameters iparams(CEPH_ENTITY_TYPE_CLIENT);
  if (client_name.empty() || !iparams.name.from_str(client_name)) {
    derr << "error initializing cluster handle for " << description << dendl;
    return -EINVAL;
  }

  // 用库环境创建独立上下文，随后按目标集群选择配置。
  CephContext *cct = common_preinit(iparams, CODE_ENVIRONMENT_LIBRARY,
                                    CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);
  cct->_conf->cluster = cluster_name;

  // librados::Rados::conf_read_file
  // 尝试读取集群配置文件，缺失时仍可依靠其他配置来源。
  int r = cct->_conf.parse_config_files(nullptr, nullptr, 0);
  // 除文件缺失外的错误只记录，后续连接决定能否继续。
  if (r < 0 && r != -ENOENT) {
    // do not treat this as fatal, it might still be able to connect
    derr << "could not read ceph conf for " << description << ": "
	 << cpp_strerror(r) << dendl;
  }

  // preserve cluster-specific config settings before applying environment/cli
  // overrides
  std::map<std::string, std::string> config_values;
  // 只有远端需要保存应用环境和命令行参数之前的配置。
  if (strip_cluster_overrides) {
    // remote peer connections shouldn't apply cluster-specific
    // configuration settings
    // 逐项保留该集群自己的监视器与认证设置。
    for (auto& key : UNIQUE_PEER_CONFIG_KEYS) {
      config_values[key] = cct->_conf.get_val<std::string>(key);
    }
  }

  // 先加载模块环境配置，再进入参数解析流程。
  cct->_conf.parse_env(cct->get_module_type());

  // librados::Rados::conf_parse_env
  std::vector<const char*> args;
  // 此轮传入空参数列表，守护进程参数在下一轮单独解析。
  r = cct->_conf.parse_argv(args);
  // 参数解析失败时尚无客户端接管上下文，须释放创建引用。
  if (r < 0) {
    derr << "could not parse environment for " << description << ":"
         << cpp_strerror(r) << dendl;
    cct->put();
    return r;
  }
  // 再次应用当前模块的环境设置。
  cct->_conf.parse_env(cct->get_module_type());

  // 只在上层传入参数时解析副本，保留原列表用于重连。
  if (!m_args.empty()) {
    // librados::Rados::conf_parse_argv
    args = m_args;
    // 将守护进程的参数覆盖到当前客户端配置。
    r = cct->_conf.parse_argv(args);
    // 解析出错时释放临时上下文并透传错误。
    if (r < 0) {
      derr << "could not parse command line args for " << description << ": "
	   << cpp_strerror(r) << dendl;
      cct->put();
      return r;
    }
  }

  // 远端需撤销环境和命令行改变的集群专属选项。
  if (strip_cluster_overrides) {
    // remote peer connections shouldn't apply cluster-specific
    // configuration settings
    // 逐项对照读取配置文件后保存的值，其他选项仍保留覆盖。
    for (auto& pair : config_values) {
      auto value = cct->_conf.get_val<std::string>(pair.first);
      // 仅将被改动的专属选项恢复到该集群原值。
      if (pair.second != value) {
        dout(0) << "reverting global config option override: "
                << pair.first << ": " << value << " -> " << pair.second
                << dendl;
        cct->_conf.set_val_or_die(pair.first, pair.second);
      }
    }
  }

  if (!g_ceph_context->_conf->admin_socket.empty()) {
    cct->_conf.set_val_or_die("admin_socket",
                               "$run_dir/$name.$pid.$cluster.$cctid.asok");
  }

  // 显式提供的对等端监视器地址优先于刚恢复的配置。
  if (!mon_host.empty()) {
    r = cct->_conf.set_val("mon_host", mon_host);
    // 地址配置无效时不能继续连接，释放上下文后返回。
    if (r < 0) {
      derr << "failed to set mon_host config for " << description << ": "
           << cpp_strerror(r) << dendl;
      cct->put();
      return r;
    }
  }

  // 只有显式提供密钥才覆盖集群原有认证配置。
  if (!key.empty()) {
    r = cct->_conf.set_val("key", key);
    // 密钥设置失败时在创建客户端之前归还上下文引用。
    if (r < 0) {
      derr << "failed to set key config for " << description << ": "
           << cpp_strerror(r) << dendl;
      cct->put();
      return r;
    }
  }

  // disable unnecessary librbd cache
  // 关闭该镜像客户端的 librbd 缓存，随后统一应用配置。
  cct->_conf.set_val_or_die("rbd_cache", "false");
  cct->_conf.apply_changes(nullptr);
  cct->_conf.complain_about_parse_error(cct);

  // 由调用者提供的引用持有新客户端。
  rados_ref->reset(new librados::Rados());

  // 初始化成功后客户端持有上下文，创建者可归还自己的引用。
  r = (*rados_ref)->init_with_context(cct);
  ceph_assert(r == 0);
  cct->put();

  // 真正连接目标集群，失败码交给池初始化路径分类报告。
  r = (*rados_ref)->connect();
  if (r < 0) {
    derr << "error connecting to " << description << ": "
	 << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

// 周期核对镜像映射，一旦需要重建连接便退出并清退所有空间。
template <typename I>
void PoolReplayer<I>::run() {
  dout(20) << dendl;

  // 每轮都重新检查命名空间配置和各层报告的封禁状态。
  while (true) {
    std::string asok_hook_name = m_local_io_ctx.get_pool_name() + " " +
                                 m_peer.cluster_name;
    if (m_asok_hook_name != asok_hook_name || m_asok_hook == nullptr) {
      m_asok_hook_name = asok_hook_name;
      delete m_asok_hook;

      m_asok_hook = new PoolReplayerAdminSocketHook<I>(g_ceph_context,
						       m_asok_hook_name, this);
    }

    // 与异步领导切换串行执行，避免同时增删同一命名空间。
    with_namespace_replayers([this]() { update_namespace_replayers(); });

    // 锁内检查退出条件，使后面的条件等待能与唤醒配合。
    std::unique_lock locker{m_lock};

    // 池级观察器被封禁时直接退出外层循环。
    if (m_leader_watcher->is_blocklisted()) {
      m_blocklisted = true;
      m_stopping = true;
      break;
    }

    // 逐个检查实例回放器及它持有的目录观察器。
    for (auto &it : m_namespace_replayers) {
      // 任一命名空间发现封禁就停止整个池的当前连接。
      if (it.second->is_blocklisted()) {
        m_blocklisted = true;
        m_stopping = true;
        break;
      }
    }

    // 同时覆盖上层停止请求、身份变化及内层循环发现的封禁。
    if (m_stopping) {
      break;
    }

    // 刷新间隔以秒为单位，每轮重新读取配置。
    auto seconds = g_ceph_context->_conf.get_val<uint64_t>(
        "rbd_mirror_pool_replayers_refresh_interval");
    // 等待时释放池锁，超时或收到停止通知后重新取锁。
    m_cond.wait_for(locker, ceph::make_timespan(seconds));
  }

  // shut down namespace replayers
  // 停止标志使目标集合为空，最后一轮只清退而不新建。
  with_namespace_replayers([this]() { update_namespace_replayers(); });

  delete m_asok_hook;
  m_asok_hook = nullptr;
}

// 对比目标映射和已有对象，分阶段等待增删及领导接管。
template <typename I>
void PoolReplayer<I>::update_namespace_replayers() {
  dout(20) << dendl;

  // 调用者持池锁并已取得跨异步等待的集合操作权。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  std::map<std::string, std::string> mirroring_namespaces;
  // 停止时跳过枚举，刻意以空目标集合移除全部现有对象。
  if (!m_stopping) {
    // 运行时从本地池读出允许回放的命名空间映射。
    int r = list_mirroring_namespaces(&mirroring_namespaces);
    // 整体枚举失败时保留现有集合，不能把读取失败当成全部禁用。
    if (r < 0) {
      return;
    }
  }

  auto cct = reinterpret_cast<CephContext *>(m_local_io_ctx.cct());
  // 第一组等待覆盖旧对象关闭和新对象初始化。
  C_SaferCond cond;
  auto gather_ctx = new C_Gather(cct, &cond);
  // 逐个核对已有本地名，擦除时沿返回的迭代器继续。
  for (auto it = m_namespace_replayers.begin();
       it != m_namespace_replayers.end(); ) {
    auto iter = mirroring_namespaces.find(it->first);
    // 空间被移除或远端目标变更时必须退出旧上下文。
    if (iter == mirroring_namespaces.end() ||
        it->second->get_remote_namespace() != iter->second) {
      auto namespace_replayer = it->second;
      // 提前登记关闭子任务，让回调持有即将摘表的对象。
      auto on_shut_down = new LambdaContext(
        [namespace_replayer, ctx=gather_ctx->new_sub()](int r) {
          // 直到异步关闭结束才能删除，再将结果交给汇合对象。
          delete namespace_replayer;
          ctx->complete(r);
        });
      // 先撤销旧空间登记，再启动其异步清退。
      m_service_daemon->remove_namespace(m_local_pool_id, it->first);
      // 只提交关闭，不在此处等待旧对象释放。
      namespace_replayer->shut_down(on_shut_down);
      // 映射变更时新目标仍留在候选表，本轮即可开始创建。
      it = m_namespace_replayers.erase(it);
    } else {
      // 未改变的映射继续复用，从待创建集合中剔除。
      mirroring_namespaces.erase(iter);
      it++;
    }
  }

  // 剩余条目均需创建，旧目标的关闭可能仍在进行。
  for (auto &names : mirroring_namespaces) {
    // 分别传入本地名和远端名，共用池内身份、连接及并发额度。
    auto namespace_replayer = NamespaceReplayer<I>::create(
        names.first, names.second, m_local_io_ctx, m_remote_io_ctx,
        m_local_mirror_uuid, m_peer.uuid, m_remote_pool_meta, m_threads,
        m_image_sync_throttler.get(), m_image_deletion_throttler.get(),
        m_service_daemon, m_cache_manager_handler, m_pool_meta_cache);
    // 按值保存名称，引用的候选表由本轮汇合等待维持寿命。
    auto on_init = new LambdaContext(
        [this, namespace_replayer, names, &mirroring_namespaces,
         ctx=gather_ctx->new_sub()](int r) {
          // 初始化回调须取池锁才能修改候选集合和已发布对象表。
          std::lock_guard locker{m_lock};
          // 失败对象没有入表，删除后从本轮接管候选中去除。
          if (r < 0) {
            derr << "failed to initialize namespace replayer for namespace '"
                 << names.first << "': " << cpp_strerror(r) << dendl;
            delete namespace_replayer;
            mirroring_namespaces.erase(names.first);
          } else {
            // 成功后才让池级事件和服务登记看到此命名空间。
            m_namespace_replayers[names.first] = namespace_replayer;
            m_service_daemon->add_namespace(m_local_pool_id, names.first);
          }
          // 表更新完毕才完成子任务，等待线程随后可读取最终集合。
          ctx->complete(r);
        });
    // 启动跟随者所需组件，领导角色在下一阶段补齐。
    namespace_replayer->init(on_init);
  }

  // 所有增删子任务均登记后允许汇合，包括没有变更的情况。
  gather_ctx->activate();

  // 等待期间放开池锁让初始化回调入表，集合操作权仍由本轮持有。
  m_lock.unlock();
  // 单项失败已由各自回调处理，此处只等所有操作结束。
  cond.wait();
  m_lock.lock();

  // 池已经完成接管时，新空间也必须建立分配表和目录订阅。
  if (m_leader) {
    C_SaferCond acquire_cond;
    // 另建一组等待，隔离基础初始化与领导接管两个阶段。
    auto acquire_gather_ctx = new C_Gather(cct, &acquire_cond);

    // 只为本轮新建成功的空间补做领导接管。
    for (auto &names : mirroring_namespaces) {
      namespace_replayer_acquire_leader(names.first, acquire_gather_ctx->new_sub());
    }
    // 所有空间都已登记后再开启接管汇合。
    acquire_gather_ctx->activate();

    // 释放池锁以便失败回调摘表并完成异步关闭。
    m_lock.unlock();
    acquire_cond.wait();
    m_lock.lock();

    std::vector<std::string> instance_ids;
    // 接管结束后读取当前参与分配的实例列表。
    m_leader_watcher->list_instances(&instance_ids);

    // 再次按名称查表，接管失败的对象可能已经被移除。
    for (auto &names : mirroring_namespaces) {
      auto it = m_namespace_replayers.find(names.first);
      // 没有存活的分配表就跳过成员补发。
      if (it == m_namespace_replayers.end()) {
        // acquire leader for this namespace replayer failed
        continue;
      }
      // 向新分配表补齐其启动前已经加入的成员。
      it->second->handle_instances_added(instance_ids);
    }
  } else {
    std::string leader_instance_id;
    // 跟随者只有在已知领导实例时才能补发路由。
    if (m_leader_watcher->get_leader_instance_id(&leader_instance_id)) {
      // 只更新本轮新增空间，已有空间由领导变更事件维护。
      for (auto &names : mirroring_namespaces) {
        m_namespace_replayers[names.first]->handle_update_leader(leader_instance_id);
      }
    }
  }
}

// 从本地命名空间配置构造本轮期望的远端映射。
template <typename I>
int PoolReplayer<I>::list_mirroring_namespaces(
    std::map<std::string, std::string> *namespaces) {
  dout(20) << dendl;
  // 在池锁内读取已有对象，用于判断模式读取失败时是否保留候选。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  std::vector<std::string> names;
  // 先枚举具名空间，默认空间由下方补入。
  int r = librbd::api::Namespace<I>::list(m_local_io_ctx, &names);
  // 无法列出整体目录时把错误返回给调用者以保留旧表。
  if (r < 0) {
    derr << "failed to list namespaces: " << cpp_strerror(r) << dendl;
    return r;
  }

  // handle the default namespace the same way
  // 空字符串表示默认空间，后续使用与具名空间相同的筛选条件。
  names.push_back("");

  // 每轮复制池上下文，避免查询改变共享上下文的命名空间。
  for (auto &name : names) {
    librados::IoCtx ns_ioctx;
    ns_ioctx.dup(m_local_io_ctx);
    ns_ioctx.set_namespace(name);

    // 初值为禁用，目录缺失时按未启用路径筛除。
    cls::rbd::MirrorMode mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
    // 查询该空间的镜像模式，决定是否需要运行回放器。
    int r = librbd::cls_client::mirror_mode_get(&ns_ioctx, &mirror_mode);
    // 非缺失类错误不能据此断言已关闭镜像。
    if (r < 0 && r != -ENOENT) {
      derr << "failed to get mirror mode for namespace '" << name << "': "
           << cpp_strerror(r) << dendl;
      // 新空间暂不创建，已有空间仍继续查询远端映射。
      if (m_namespace_replayers.count(name) == 0) {
        continue;
      }
    } else if (mirror_mode == cls::rbd::MIRROR_MODE_DISABLED ||
               mirror_mode == cls::rbd::MIRROR_MODE_INIT_ONLY) {
      // 禁用或仅初始化的空间不参与回放。
      dout(10) << "mirroring is disabled for namespace " << name << dendl;
      continue;
    }

    std::string remote_namespace;
    // 允许本地和远端命名空间使用不同名称。
    r = librbd::cls_client::mirror_remote_namespace_get(&ns_ioctx,
                                                        &remote_namespace);
    // 远端名称读取失败时只有两类错误可回退到同名。
    if (r < 0) {
      // 其他错误使该空间缺席本轮目标集合，已有对象也可能被清退。
      if (r != -ENOENT && r != -EOPNOTSUPP) {
	derr << "failed to get remote namespace for namespace '" << name
             << "': " << cpp_strerror(r) << dendl;
	continue;
      } else {
        // 未设置映射或接口不受支持时使用本地名称。
        remote_namespace = name;
      }
    }

    dout(10) << " local namespace=" << name << ", remote namespace="
             << remote_namespace << dendl;
    // 以本地名为唯一键，目标值用于检测远端映射变化。
    namespaces->insert(std::make_pair(name, remote_namespace));
  }

  return 0;
}

template <typename I>
void PoolReplayer<I>::reopen_logs()
{
  dout(20) << dendl;
  std::lock_guard locker{m_lock};

  if (m_local_rados) {
    reinterpret_cast<CephContext *>(m_local_rados->cct())->reopen_logs();
  }
  if (m_remote_rados) {
    reinterpret_cast<CephContext *>(m_remote_rados->cct())->reopen_logs();
  }
}

// 单个空间接管失败时清退该对象，留给下轮核对重建。
template <typename I>
void PoolReplayer<I>::namespace_replayer_acquire_leader(const std::string &name,
                                                        Context *on_finish) {
  dout(20) << dendl;
  // 调用者持池锁，且只对已成功初始化的对象发起接管。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 按本地名称找到当前要进入领导阶段的对象。
  auto it = m_namespace_replayers.find(name);
  ceph_assert(it != m_namespace_replayers.end());

  // 包装汇合子回调，使失败时也等完整关闭链结束。
  on_finish = new LambdaContext(
      [this, name, on_finish](int r) {
        // 接管失败后不能让半初始化的对象继续接收成员变更。
        if (r < 0) {
          derr << "failed to handle acquire leader for namespace '"
               << name << "': " << cpp_strerror(r) << dendl;

          // remove the namespace replayer -- update_namespace_replayers will
          // retry to create it and acquire leader.

          // 重新持锁摘表，与池线程等待后读取存活集合互斥。
          std::lock_guard locker{m_lock};

          // 先保存对象再移除索引，关闭回调接手其寿命。
          auto namespace_replayer = m_namespace_replayers[name];
          m_namespace_replayers.erase(name);
          auto on_shut_down = new LambdaContext(
              [namespace_replayer, on_finish](int r) {
                // 完整退出后销毁对象，再通知汇合者。
                delete namespace_replayer;
                // 这里传递关闭回调的返回码，原接管错误已记录。
                on_finish->complete(r);
              });
          // 撤销该空间的服务登记，再异步清退跟随者组件。
          m_service_daemon->remove_namespace(m_local_pool_id, name);
          // 关闭结束前不完成本次接管子任务。
          namespace_replayer->shut_down(on_shut_down);
          return;
        }
        // 接管成功可直接报告给本轮汇合者。
        on_finish->complete(0);
      });

  // 由命名空间依次建立分配表、两侧目录订阅和删除器。
  it->second->handle_acquire_leader(on_finish);
}

template <typename I>
void PoolReplayer<I>::print_status(Formatter *f) {
  dout(20) << dendl;

  assert(f);

  std::lock_guard l{m_lock};

  f->open_object_section("pool_replayer_status");
  f->dump_stream("peer") << m_peer;
  if (m_local_io_ctx.is_valid()) {
    f->dump_string("pool", m_local_io_ctx.get_pool_name());
    f->dump_stream("instance_id") << m_local_io_ctx.get_instance_id();
  }

  std::string state("running");
  if (m_manual_stop) {
    state = "stopped (manual)";
  } else if (m_stopping) {
    state = "stopped";
  } else if (!is_running()) {
    state = "error";
  }
  f->dump_string("state", state);

  if (m_leader_watcher) {
    std::string leader_instance_id;
    m_leader_watcher->get_leader_instance_id(&leader_instance_id);
    f->dump_string("leader_instance_id", leader_instance_id);

    bool leader = m_leader_watcher->is_leader();
    f->dump_bool("leader", leader);
    if (leader) {
      std::vector<std::string> instance_ids;
      m_leader_watcher->list_instances(&instance_ids);
      f->open_array_section("instances");
      for (auto instance_id : instance_ids) {
        f->dump_string("instance_id", instance_id);
      }
      f->close_section(); // instances
    }
  }

  if (m_local_rados) {
    auto cct = reinterpret_cast<CephContext *>(m_local_rados->cct());
    f->dump_string("local_cluster_admin_socket",
                   cct->_conf.get_val<std::string>("admin_socket"));
  }
  if (m_remote_rados) {
    auto cct = reinterpret_cast<CephContext *>(m_remote_rados->cct());
    f->dump_string("remote_cluster_admin_socket",
                   cct->_conf.get_val<std::string>("admin_socket"));
  }

  if (m_image_sync_throttler) {
    f->open_object_section("sync_throttler");
    m_image_sync_throttler->print_status(f);
    f->close_section(); // sync_throttler
  }

  if (m_image_deletion_throttler) {
    f->open_object_section("deletion_throttler");
    m_image_deletion_throttler->print_status(f);
    f->close_section(); // deletion_throttler
  }

  f->open_array_section("namespace_replayers");
  for (auto &it : m_namespace_replayers) {
    it.second->print_status(f);
  }
  f->close_section(); // namespace_replayers

  f->close_section(); // pool_replayer_status
}

// 恢复本池现有命名空间的镜像回放。
template <typename I>
void PoolReplayer<I>::start() {
  dout(20) << dendl;

  // 持锁检查停止状态并稳定待遍历的对象表。
  std::lock_guard l{m_lock};

  // 池线程正在退出时不再启动新的回放。
  if (m_stopping) {
    return;
  }

  // 解除池级暂停，使后续刷新请求可以下发。
  m_manual_stop = false;

  // 逐个通知当前已初始化的命名空间启动。
  for (auto &it : m_namespace_replayers) {
    it.second->start();
  }
}

// 区分池线程整体退出和只暂停镜像任务两种停止请求。
template <typename I>
void PoolReplayer<I>::stop(bool manual) {
  dout(20) << "enter: manual=" << manual << dendl;

  // 在池锁内决定是否唤醒线程或遍历现有回放器。
  std::lock_guard l{m_lock};
  // 非手动停止要求池线程退出，最终清退由线程执行。
  if (!manual) {
    m_stopping = true;
    // 唤醒周期等待，避免必须等到下一次刷新超时。
    m_cond.notify_all();
    return;
  } else if (m_stopping) {
    // 已经退出中的池不再逐个发送手动暂停。
    return;
  }

  // 手动暂停保留池线程和现有命名空间集合。
  m_manual_stop = true;

  // 让各实例停止已接管的镜像，此处不等待它们全部停止。
  for (auto &it : m_namespace_replayers) {
    it.second->stop();
  }
}

// 向当前命名空间转发重启，池级手动暂停标志在此处保持原值。
template <typename I>
void PoolReplayer<I>::restart() {
  dout(20) << dendl;

  // 锁内遍历，避免对象在下发重启期间被摘表。
  std::lock_guard l{m_lock};

  // 正在清退的池不再重新启动镜像。
  if (m_stopping) {
    return;
  }

  // 每个实例管理器自行重启它持有的镜像。
  for (auto &it : m_namespace_replayers) {
    it.second->restart();
  }
}

// 将刷新请求传给当前可运行的各命名空间。
template <typename I>
void PoolReplayer<I>::flush() {
  dout(20) << dendl;

  // 在池锁内核对两种停止标志并保持对象表稳定。
  std::lock_guard l{m_lock};

  // 整体退出和手动暂停都会拦截此次刷新。
  if (m_stopping || m_manual_stop) {
    return;
  }

  // 按空间下发，由各实例转给其镜像回放器。
  for (auto &it : m_namespace_replayers) {
    it.second->flush();
  }
}

// 请求主动让出池领导权，实际清退由释放前回调驱动。
template <typename I>
void PoolReplayer<I>::release_leader() {
  dout(20) << dendl;

  // 锁内确认池仍运行且领导观察器可用。
  std::lock_guard l{m_lock};

  // 初始化未完成或已在停止时无需再请求释放。
  if (m_stopping || !m_leader_watcher) {
    return;
  }

  // 交给领导观察器发起角色切换。
  m_leader_watcher->release_leader();
}

// 池取得领导权后等待全部现有空间完成各自的接管流程。
template <typename I>
void PoolReplayer<I>::handle_post_acquire_leader(Context *on_finish) {
  dout(20) << dendl;

  // 使用异步集合操作权，阻止周期核对在接管中途替换对象。
  with_namespace_replayers(
      [this](Context *on_finish) {
        dout(10) << "handle_post_acquire_leader" << dendl;

        // 回调入口已经持池锁，可安全遍历当前对象表。
        ceph_assert(ceph_mutex_is_locked(m_lock));

        // 先公布池级领导属性，内部接管标志要等下方汇合。
        m_service_daemon->add_or_update_attribute(m_local_pool_id,
                                                  SERVICE_DAEMON_LEADER_KEY,
                                                  true);
        // 汇合处理转到队列，避免持锁激活时同步重入。
        auto ctx = librbd::util::create_async_context_callback(
          m_threads->work_queue, new LambdaContext(
            [this, on_finish](int r) {
              // 仅汇合成功才允许后续新增空间按领导角色启动。
              if (r == 0) {
                // 持锁公布内部角色，使下一轮核对看到完整结果。
                std::lock_guard locker{m_lock};
                m_leader = true;
              }
              // 将汇合结果交回集合操作包装器，由它移交占用权。
              on_finish->complete(r);
            }));

        auto cct = reinterpret_cast<CephContext *>(m_local_io_ctx.cct());
        // 每个命名空间贡献一个完成结果，失败清退也包含在等待内。
        auto gather_ctx = new C_Gather(cct, ctx);

        // 逐个发起接管，子任务可以独立完成。
        for (auto &it : m_namespace_replayers) {
          namespace_replayer_acquire_leader(it.first, gather_ctx->new_sub());
        }

        // 登记结束后允许最终回调执行，空集合也能完成。
        gather_ctx->activate();
      }, on_finish);
}

// 交出池领导权前先等各空间撤销领导专属资源。
template <typename I>
void PoolReplayer<I>::handle_pre_release_leader(Context *on_finish) {
  dout(20) << dendl;

  // 与周期增删串行，防止漏掉正在加入的命名空间。
  with_namespace_replayers(
      [this](Context *on_finish) {
        dout(10) << "handle_pre_release_leader" << dendl;

        ceph_assert(ceph_mutex_is_locked(m_lock));

        // 先取消内部领导标志，后续新增空间无需补做接管。
        m_leader = false;
        // 同步撤销池对外公布的领导属性。
        m_service_daemon->remove_attribute(m_local_pool_id,
                                           SERVICE_DAEMON_LEADER_KEY);
        // 所有清退汇合后从工作队列交还集合占用权。
        auto ctx = librbd::util::create_async_context_callback(
          m_threads->work_queue, on_finish);

        auto cct = reinterpret_cast<CephContext *>(m_local_io_ctx.cct());
        // 将各空间的退出回调汇合为一次池级应答。
        auto gather_ctx = new C_Gather(cct, ctx);

        // 每个空间保留实例服务，只退出领导角色。
        for (auto &it : m_namespace_replayers) {
          it.second->handle_release_leader(gather_ctx->new_sub());
        }

        // 等已登记的所有空间完成后才能继续释放领导权。
        gather_ctx->activate();
      }, on_finish);
}

// 将领导实例变化广播给当前所有命名空间。
template <typename I>
void PoolReplayer<I>::handle_update_leader(
    const std::string &leader_instance_id) {
  dout(10) << "leader_instance_id=" << leader_instance_id << dendl;

  // 锁内稳定对象集合，避免广播期间空间被删除。
  std::lock_guard locker{m_lock};

  // 每个实例通道都要更新同步请求的路由地址。
  for (auto &it : m_namespace_replayers) {
    it.second->handle_update_leader(leader_instance_id);
  }
}

// 把新增成员同步给当前领导实例管理的各张分配表。
template <typename I>
void PoolReplayer<I>::handle_instances_added(
    const std::vector<std::string> &instance_ids) {
  dout(5) << "instance_ids=" << instance_ids << dendl;

  // 取池锁后复查观察器当前角色，排除迟到的成员通知。
  std::lock_guard locker{m_lock};
  // 已失去领导权时不再参与分配。
  if (!m_leader_watcher->is_leader()) {
    return;
  }

  // 各命名空间独立决定如何使用新增实例。
  for (auto &it : m_namespace_replayers) {
    it.second->handle_instances_added(instance_ids);
  }
}

// 通知各命名空间处理已离开实例的镜像归属。
template <typename I>
void PoolReplayer<I>::handle_instances_removed(
    const std::vector<std::string> &instance_ids) {
  dout(5) << "instance_ids=" << instance_ids << dendl;

  // 在同一池锁内确认角色并遍历现有对象。
  std::lock_guard locker{m_lock};
  // 迟到的离开事件不能让跟随者继续调整分配。
  if (!m_leader_watcher->is_leader()) {
    return;
  }

  // 将同一批离开成员交给各空间现存的分配表。
  for (auto &it : m_namespace_replayers) {
    it.second->handle_instances_removed(instance_ids);
  }
}

// 区分初始化阶段首次交付的远端身份和运行中的身份变化。
template <typename I>
void PoolReplayer<I>::handle_remote_pool_meta_updated(
    const RemotePoolMeta& remote_pool_meta) {
  dout(5) << "remote_pool_meta=" << remote_pool_meta << dendl;

  // 首轮轮询先于领导观察器创建，初始化线程正持池锁等待结果。
  if (!m_leader_watcher) {
    // 直接保存供初始化线程随后发布的身份副本。
    m_remote_pool_meta = remote_pool_meta;
    return;
  }

  derr << "remote pool metadata updated unexpectedly" << dendl;
  // 已建立领导观察器后不原地替换各空间持有的身份。
  std::unique_lock locker{m_lock};
  // 持锁请求退出并唤醒周期线程，由上层重建连接及缓存。
  m_stopping = true;
  m_cond.notify_all();
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::PoolReplayer<librbd::ImageCtx>;
