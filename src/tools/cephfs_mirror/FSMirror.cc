// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/admin_socket.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/WorkQueue.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "common/perf_counters_key.h"
#include "include/stringify.h"
#include "msg/Messenger.h"
#include "FSMirror.h"
#include "PeerReplayer.h"
#include "aio_utils.h"
#include "ServiceDaemon.h"
#include "Utils.h"

#include "common/Cond.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::FSMirror " << __func__

using namespace std;

// Performance Counters
enum {
  l_cephfs_mirror_fs_mirror_first = 5000,
  l_cephfs_mirror_fs_mirror_peers,
  l_cephfs_mirror_fs_mirror_dir_count,
  l_cephfs_mirror_fs_mirror_last,
};

namespace cephfs {
namespace mirror {

namespace {

const std::string SERVICE_DAEMON_DIR_COUNT_KEY("directory_count");
const std::string SERVICE_DAEMON_PEER_INIT_FAILED_KEY("peer_init_failed");

class MirrorAdminSocketCommand {
public:
  virtual ~MirrorAdminSocketCommand() {
  }
  virtual int call(Formatter *f) = 0;
};

class StatusCommand : public MirrorAdminSocketCommand {
public:
  explicit StatusCommand(FSMirror *fs_mirror)
    : fs_mirror(fs_mirror) {
  }

  int call(Formatter *f) override {
    fs_mirror->mirror_status(f);
    return 0;
  }

private:
  FSMirror *fs_mirror;
};

} // anonymous namespace

class MirrorAdminSocketHook : public AdminSocketHook {
public:
  MirrorAdminSocketHook(CephContext *cct, const Filesystem &filesystem, FSMirror *fs_mirror)
    : admin_socket(cct->get_admin_socket()) {
    int r;
    std::string cmd;

    // mirror status format is name@fscid
    cmd = "fs mirror status " + stringify(filesystem.fs_name) + "@" + stringify(filesystem.fscid);
    r = admin_socket->register_command(
      cmd, this, "get filesystem mirror status");
    if (r == 0) {
      commands[cmd] = new StatusCommand(fs_mirror);
    }
  }

  ~MirrorAdminSocketHook() override {
    admin_socket->unregister_commands(this);
    for (auto &[command, cmdptr] : commands) {
      delete cmdptr;
    }
  }

  int call(std::string_view command, const cmdmap_t& cmdmap,
           const bufferlist&,
           Formatter *f, std::ostream &errss, bufferlist &out) override {
    auto p = commands.at(std::string(command));
    return p->call(f);
  }

private:
  typedef std::map<std::string, MirrorAdminSocketCommand*, std::less<>> Commands;

  AdminSocket *admin_socket;
  Commands commands;
};

// 为一个文件系统装配目录和错误监听者，连接在初始化时建立。
FSMirror::FSMirror(CephContext *cct, const Filesystem &filesystem, uint64_t pool_id,
                   ServiceDaemon *service_daemon, std::vector<const char*> args,
                   ContextWQ *work_queue)
  : m_cct(cct),
    m_filesystem(filesystem),
    m_pool_id(pool_id),
    m_service_daemon(service_daemon),
    m_args(args),
    m_work_queue(work_queue),
    m_snap_listener(this),
    m_ts_listener(this),
    m_asok_hook(new MirrorAdminSocketHook(cct, filesystem, this)) {
  // 首次收到目录分配前服务登记中的目录数为零。
  m_service_daemon->add_or_update_fs_attribute(m_filesystem.fscid, SERVICE_DAEMON_DIR_COUNT_KEY,
                                               (uint64_t)0);

  std::string labels = ceph::perf_counters::key_create("cephfs_mirror_mirrored_filesystems",
						       {{"filesystem", m_filesystem.fs_name}});
  PerfCountersBuilder plb(m_cct, labels, l_cephfs_mirror_fs_mirror_first,
			  l_cephfs_mirror_fs_mirror_last);
  auto prio = m_cct->_conf.get_val<int64_t>("cephfs_mirror_perf_stats_prio");
  plb.add_u64(l_cephfs_mirror_fs_mirror_peers,
	      "mirroring_peers", "Mirroring Peers", "mpee", prio);
  plb.add_u64(l_cephfs_mirror_fs_mirror_dir_count,
	      "directory_count", "Directory Count", "dirc", prio);
  m_perf_counters = plb.create_perf_counters();
  m_cct->get_perfcounters_collection()->add(m_perf_counters);
}

// 回收文件系统持有的监听对象，异步关闭另有入口。
FSMirror::~FSMirror() {
  dout(20) << dendl;

  {
    // 使用与状态查询相同的文件系统锁保护监听器销毁。
    std::scoped_lock locker(m_lock);
    delete m_instance_watcher;
    delete m_mirror_watcher;
  }
  // outside the lock so that in-progress commands can acquire
  // lock and finish executing.
  delete m_asok_hook;
  PerfCounters *perf_counters = nullptr;
  std::swap(perf_counters, m_perf_counters);
  if (perf_counters != nullptr) {
    m_cct->get_perfcounters_collection()->remove(perf_counters);
    delete perf_counters;
  }
}

// 在远端映射更新期间完成新重放器的初始化。
int FSMirror::init_replayer(PeerReplayer *peer_replayer) {
  // 要求调用者持锁，避免目录集合在创建和登记之间变化。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 初始化会装载已有统计并尝试建立远端连接。
  return peer_replayer->init();
}

// 停止指定远端的同步工作，保留本地共享资源给后续清理。
void FSMirror::shutdown_replayer(PeerReplayer *peer_replayer) {
  // 等待重放线程退出，已提交的统计写入另行排空。
  peer_replayer->shutdown();
}

// 在实例监听关闭回调中释放文件系统级资源。
void FSMirror::cleanup() {
  dout(20) << dendl;
  // 先卸载源文件系统，再释放对应的客户端句柄。
  ceph_unmount(m_mount);
  ceph_release(m_mount);
  // 关闭元数据池上下文后放下本地集群引用。
  m_ioctx.close();
  m_cluster.reset();
}

void FSMirror::reopen_logs() {
  std::scoped_lock locker(m_lock);

  if (m_cluster) {
    reinterpret_cast<CephContext *>(m_cluster->cct())->reopen_logs();
  }
  for (auto &[peer, replayer] : m_peer_replayers) {
    replayer->reopen_logs();
  }
}

// 同步准备本地连接和挂载，随后异步建立两类监听。
void FSMirror::init(Context *on_finish) {
  dout(20) << dendl;

  // 初始化期间持锁，避免关闭路径接手尚未准备好的成员。
  std::scoped_lock locker(m_lock);
  // 使用守护进程的本地身份和集群参数建立独立连接。
  int r = connect(g_ceph_context->_conf->name.to_str(),
                  g_ceph_context->_conf->cluster, &m_cluster, "", "", m_args);
  // 连接失败时记录重试起点，直接完成初始化通知。
  if (r < 0) {
    m_init_failed = true;
    set_failed_ts();
    // 上层传入异步适配器，实际启用收尾会回到工作队列。
    on_finish->complete(r);
    return;
  }

  // 用文件系统图给出的池编号打开监听对象所在的池。
  r = m_cluster->ioctx_create2(m_pool_id, m_ioctx);
  // 打开失败时尚未挂载，只需放下已有集群连接。
  if (r < 0) {
    m_init_failed = true;
    set_failed_ts();
    // 在向上报告池错误前解除本对象的连接引用。
    m_cluster.reset();
    derr << ": error accessing local pool (id=" << m_pool_id << "): "
         << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  // 启用编号核对，拒绝把同名重建的文件系统当成原来的源。
  r = mount(m_cluster, m_filesystem, true, &m_mount);
  // 挂载失败同样进入定时重试判断。
  if (r < 0) {
    m_init_failed = true;
    set_failed_ts();
    // 按取得资源的逆序关闭池上下文和连接。
    m_ioctx.close();
    m_cluster.reset();
    on_finish->complete(r);
    return;
  }

  // 缓存当前连接地址，供后面的公共监听应答探测。
  m_addrs = m_cluster->get_addrs();
  dout(10) << ": rados addrs=" << m_addrs << dendl;

  // 接下来由实例监听注册链负责完成初始化。
  init_instance_watcher(on_finish);
}

// 记下关闭意图，在初始化结束后按需执行清理。
void FSMirror::shutdown(Context *on_finish, bool purge_persisted_sync_stats) {
  dout(20) << dendl;

  {
    // 与初始化回调交接停机标志和统计清理选项。
    std::scoped_lock locker(m_lock);
    // 先标为正在停止，让外层停机遍历能识别重复请求。
    m_stopping = true;
    m_purge_persisted_sync_stats_on_shutdown = purge_persisted_sync_stats;
    // 仍在建立监听时不能直接按已就绪实例注销。
    if (m_on_init_finish != nullptr) {
      dout(10) << ": delaying shutdown -- init in progress" << dendl;
      // 保存继续动作，由初始化收尾传入其结果。
      m_on_shutdown_finish = new LambdaContext([this, on_finish](int r) {
                                                 // 若收到初始化错误，直接把这次关闭按成功完成。
                                                 if (r < 0) {
                                                   on_finish->complete(0);
                                                   return;
                                                 }
                                                 // 初始化成功后换回真正的关闭通知并开始停止重放。
                                                 m_on_shutdown_finish = on_finish;
                                                 shutdown_peer_replayers();
                                               });
      return;
    }

    // 无在途初始化时保存最终等待者。
    m_on_shutdown_finish = on_finish;
  }

  // 释放文件系统锁后再等待远端工作结束。
  shutdown_peer_replayers();
}

// 先停重放器，再撤销公共监听和实例监听。
void FSMirror::shutdown_peer_replayers() {
  dout(20) << dendl;

  bool purge_persisted_sync_stats = false;
  {
    // 只持锁复制清理选项，后续遍历和清空映射在锁外进行。
    std::scoped_lock locker(m_lock);
    purge_persisted_sync_stats = m_purge_persisted_sync_stats_on_shutdown;
  }

  // 逐个停止仍在使用本地挂载的远端。
  for (auto &[peer, peer_replayer] : m_peer_replayers) {
    dout(5) << ": shutting down replayer for peer=" << peer << dendl;
    // 等待该远端重放线程退出。
    shutdown_replayer(peer_replayer.get());
  }
  // 释放映射持有的重放器实例。
  m_peer_replayers.clear();

  // 显式禁用要求清理，故障重启和进程退出默认保留统计。
  if (purge_persisted_sync_stats) {
    // 以文件系统前缀覆盖该源下的所有远端。
    remove_persisted_sync_stats_by_prefix(PeerReplayer::sync_stat_omap_prefix(m_filesystem));
  }

  // 在统计清理结束后才开始撤销公共监听。
  shutdown_mirror_watcher();
}

// 设置跨两次注册的完成通知，先准备目录命令接收端。
void FSMirror::init_instance_watcher(Context *on_finish) {
  dout(20) << dendl;

  // 此包装器统一接收实例注册或后续公共注册的结果。
  m_on_init_finish = new LambdaContext([this, on_finish](int r) {
                                         {
                                           // 在状态查询使用的锁内登记初始化失败。
                                           std::scoped_lock locker(m_lock);
                                           // 负值让上层知道此实例不能按正常运行状态关闭。
                                           if (r < 0) {
                                             m_init_failed = true;
                                             // 记录普通失败重启所需的单调时刻。
                                             set_failed_ts();
                                           }
                                         }
                                         // 释放文件系统锁后交付本轮初始化结果。
                                         on_finish->complete(r);
                                         // 如有延期关闭请求，将同一结果传给续办动作。
                                         if (m_on_shutdown_finish != nullptr) {
                                           m_on_shutdown_finish->complete(r);
                                         }
                                       });

  // 将实例监听完成事件接到第二阶段的入口。
  Context *ctx = new C_CallbackAdapter<
    FSMirror, &FSMirror::handle_init_instance_watcher>(this);
  // 注入目录接收者和两个监听器共用的错误计时接收者。
  m_instance_watcher = InstanceWatcher::create(m_ioctx, m_snap_listener, m_ts_listener, m_work_queue);
  // 启动实例对象创建和注册。
  m_instance_watcher->init(ctx);
}

// 在实例通知通道返回后决定是否继续启用公共通道。
void FSMirror::handle_init_instance_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_init_finish = nullptr;
  {
    // 与关闭路径串行提取总回调。
    std::scoped_lock locker(m_lock);
    // 失败时终止初始化，成功时由下一阶段保留完成权。
    if (r < 0) {
      std::swap(on_init_finish, m_on_init_finish);
    }
  }

  // 锁外报告实例监听错误，此分支未调用本地资源清理函数。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
    return;
  }

  // 实例对象就绪后才参与共享对象上的存活探测。
  init_mirror_watcher();
}

// 为当前文件系统连接建立地址探测监听。
void FSMirror::init_mirror_watcher() {
  dout(20) << dendl;

  // 持锁发布新监听器指针，状态查询也通过此锁访问。
  std::scoped_lock locker(m_lock);
  Context *ctx = new C_CallbackAdapter<
    FSMirror, &FSMirror::handle_init_mirror_watcher>(this);
  // 公共监听器通过当前对象取得本地连接地址。
  m_mirror_watcher = MirrorWatcher::create(m_ioctx, this, m_ts_listener, m_work_queue);
  // 注册结果异步返回到公共监听初始化回调。
  m_mirror_watcher->init(ctx);
}

// 两个通道都注册成功才正常交付初始化结果。
void FSMirror::handle_init_mirror_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_init_finish = nullptr;
  {
    // 与并发停机请求协调初始化回调归属。
    std::scoped_lock locker(m_lock);
    // 成功时清空在途回调，失败时保留到回滚结束。
    if (r == 0) {
      std::swap(on_init_finish, m_on_init_finish);
    }
  }

  // 在锁外通知上层可以接收远端动作。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
    return;
  }

  // 保存公共监听注册的原始错误，避免被回滚结果覆盖。
  m_retval = r; // save errcode for init context callback
  // 注销先前已注册的实例监听，再释放本地资源。
  shutdown_instance_watcher();
}

// 正常关闭先退出共享对象的探测监听。
void FSMirror::shutdown_mirror_watcher() {
  dout(20) << dendl;

  // 持锁取得当前监听器并绑定注销后的继续动作。
  std::scoped_lock locker(m_lock);
  Context *ctx = new C_CallbackAdapter<
    FSMirror, &FSMirror::handle_shutdown_mirror_watcher>(this);
  // 等待公共监听器经工作队列返回。
  m_mirror_watcher->shutdown(ctx);
}

// 公共监听注销结果只用于记录，后续清理仍要进行。
void FSMirror::handle_shutdown_mirror_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  // 继续撤销目录命令通道。
  shutdown_instance_watcher();
}

// 正常停机与公共监听初始化失败都从这里关闭实例监听。
void FSMirror::shutdown_instance_watcher() {
  dout(20) << dendl;

  // 在锁内安排最后一个监听器的注销回调。
  std::scoped_lock locker(m_lock);
  Context *ctx = new C_CallbackAdapter<
    FSMirror, &FSMirror::handle_shutdown_instance_watcher>(this);
  // 把资源释放转移到工作队列，避免直接在对象删除回调中卸载。
  m_instance_watcher->shutdown(new C_AsyncCallback<ContextWQ>(m_work_queue, ctx));
}

// 区分初始化回滚和主动关闭各自应收到的结果。
void FSMirror::handle_shutdown_instance_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  // 在通知上层可以释放实例之前卸载并关闭本地资源。
  cleanup();

  Context *on_init_finish = nullptr;
  Context *on_shutdown_finish = nullptr;

  {
    // 一次取走两个等待者，防止初始化包装器重复调用关闭通知。
    std::scoped_lock locker(m_lock);
    std::swap(on_init_finish, m_on_init_finish);
    std::swap(on_shutdown_finish, m_on_shutdown_finish);
  }

  // 回滚时交付先前保存的公共注册错误。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(m_retval);
  }
  // 关闭等待者收到实例监听关闭的结果。
  if (on_shutdown_finish != nullptr) {
    on_shutdown_finish->complete(r);
  }
}

// 将本次分配保存给未来的远端，同时通知现有重放器。
void FSMirror::handle_acquire_directory(string_view dir_path) {
  dout(5) << ": dir_path=" << dir_path << dendl;

  {
    // 与远端加入和目录释放串行修改目录集合。
    std::scoped_lock locker(m_lock);
    // 复制路径内容，通知载荷销毁后仍可使用。
    m_directories.emplace(dir_path);
    // 以去重后的集合大小更新服务登记。
    m_service_daemon->add_or_update_fs_attribute(m_filesystem.fscid, SERVICE_DAEMON_DIR_COUNT_KEY,
                                                 static_cast<uint64_t>(m_directories.size()));

    // 即使路径重复也逐个通知，重放器会重新登记检查点扫描。
    for (auto &[peer, peer_replayer] : m_peer_replayers) {
      dout(10) << ": peer=" << peer << dendl;
      // 交给远端调度目录，返回时无需等快照复制完成。
      peer_replayer->add_directory(dir_path);
    }
  }
  if (m_perf_counters) {
    m_perf_counters->set(l_cephfs_mirror_fs_mirror_dir_count, m_directories.size());
  }
}

// 释放已有分配并把清理意图传给活跃的重放器。
void FSMirror::handle_release_directory(string_view dir_path, bool purging) {
  dout(5) << ": dir_path=" << dir_path << ", purging=" << purging << dendl;

  {
    // 锁内查询并删除路径，防止新远端继承已释放的目录。
    std::scoped_lock locker(m_lock);
    auto it = m_directories.find(dir_path);
    // 未分配的路径不再下发释放请求。
    if (it != m_directories.end()) {
      // 先从本地集合移除，再发布新的目录数。
      m_directories.erase(it);
      m_service_daemon->add_or_update_fs_attribute(m_filesystem.fscid, SERVICE_DAEMON_DIR_COUNT_KEY,
                                                   static_cast<uint64_t>(m_directories.size()));
      // 通知每个重放器停止后续调度。
      for (auto &[peer, peer_replayer] : m_peer_replayers) {
        dout(10) << ": peer=" << peer << dendl;
        // 在途同步可被标记取消，清理标志决定是否删除持久化统计。
        peer_replayer->remove_directory(dir_path, purging);
      }
    }
    if (m_perf_counters) {
      m_perf_counters->set(l_cephfs_mirror_fs_mirror_dir_count, m_directories.size());
    }
  }
}

// 按前缀清除公共对象上的同步统计，保留其他文件系统或远端的数据。
void FSMirror::remove_persisted_sync_stats_by_prefix(std::string_view prefix) {
  // 复制前缀供各页查询复用。
  std::string prefix_str(prefix);
  dout(5) << ": removing persisted sync stats with prefix=" << prefix_str << dendl;

  // PeerReplayer submits persist/remove via a shallow copy of m_ioctx.
  // Join only stops producer threads; flush outstanding AIOs so a late
  // omap_set cannot recreate keys after the purge below.
  // 等待共用上下文中先前提交的异步写入完成。
  int r = m_ioctx.aio_flush();
  // 排空失败只记日志，仍尝试列举和删除。
  if (r < 0) {
    derr << ": failed to flush outstanding sync-stat AIOs: "
         << cpp_strerror(r) << dendl;
  }

  // 每批最多读取二百五十六个键值对。
  constexpr uint64_t max_return = 256;
  // 空游标从前缀范围起点开始。
  std::string start_after;
  bool more = true;

  // 根据存储端返回的后续页标志继续查询。
  while (more) {
    std::map<std::string, bufferlist> vals;
    // 从上一页末键之后读取匹配项，避免重复扫描。
    r = m_ioctx.omap_get_vals2(CEPHFS_MIRROR_OBJECT, start_after, prefix_str,
                               max_return, &vals, &more);
    // 公共对象不存在时已经没有可清理的键。
    if (r == -ENOENT) {
      return;
    }
    // 其他查询错误终止清理，不影响外层继续关闭。
    if (r < 0) {
      derr << ": failed to list sync stat omap keys: " << cpp_strerror(r) << dendl;
      return;
    }
    // 空页没有可推进的游标，直接结束。
    if (vals.empty()) {
      return;
    }

    std::set<std::string> keys;
    // 只收集本页键名，删除不依赖统计值的内容。
    for (const auto &[key, _] : vals) {
      keys.insert(key);
    }

    // 一次删除本页选出的全部键。
    r = m_ioctx.omap_rm_keys(CEPHFS_MIRROR_OBJECT, keys);
    // 删除失败停止后续分页，已清除的批次不会回滚。
    if (r < 0) {
      derr << ": failed to remove sync stat omap keys: " << cpp_strerror(r) << dendl;
      return;
    }

    // 用已删除批次的最大键作为下一页的排他起点。
    start_after = vals.rbegin()->first;
  }
}

// 保存期望的远端并尝试为其建立重放器。
void FSMirror::add_peer(const Peer &peer) {
  dout(10) << ": peer=" << peer << dendl;

  // 持锁覆盖目录快照、初始化和映射登记，避免漏掉中途分配。
  std::scoped_lock locker(m_lock);
  // 先记录配置，即使启动失败也可随文件系统重启重新尝试。
  m_all_peers.emplace(peer);
  // 已有运行实例时不重复创建。
  if (m_peer_replayers.find(peer) != m_peer_replayers.end()) {
    return;
  }

  // 新重放器复制当前目录集合，借用本地挂载并共享池上下文。
  auto replayer = std::make_unique<PeerReplayer>(
    m_cct, this, m_cluster, m_filesystem, peer, m_directories,
    std::make_shared<librados::IoCtx>(m_ioctx), m_mount, m_service_daemon);
  // 同步初始化完成后才允许目录通知访问该重放器。
  int r = init_replayer(replayer.get());
  // 失败时登记远端错误，局部智能指针负责销毁未启用的对象。
  if (r < 0) {
    m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, peer,
                                                   SERVICE_DAEMON_PEER_INIT_FAILED_KEY,
                                                   true);
    return;
  }
  // 成功后把唯一所有权移入运行集合。
  m_peer_replayers.emplace(peer, std::move(replayer));
  // 当前实现仅支持一个成功启动的远端。
  ceph_assert(m_peer_replayers.size() == 1); // support only a single peer
  if (m_perf_counters) {
    m_perf_counters->inc(l_cephfs_mirror_fs_mirror_peers);
  }
}

// 移除目标配置并在锁外停止相应的重放器。
void FSMirror::remove_peer(const Peer &peer) {
  dout(10) << ": peer=" << peer << dendl;

  std::unique_ptr<PeerReplayer> replayer;
  {
    // 与目录通知串行摘除运行实例，避免继续向它分配路径。
    std::scoped_lock locker(m_lock);
    // 即便远端从未启动成功，也要从重启恢复集合中移除。
    m_all_peers.erase(peer);
    auto it = m_peer_replayers.find(peer);
    // 只有初始化成功的远端才有运行实例。
    if (it != m_peer_replayers.end()) {
      // 转移唯一所有权，使对象在移出映射后仍存活到停机结束。
      replayer = std::move(it->second);
      m_peer_replayers.erase(it);
    }
  }

  // 已释放文件系统锁，此时才等待远端线程退出。
  if (replayer) {
    dout(5) << ": shutting down replayer for peer=" << peer << dendl;
    shutdown_replayer(replayer.get());
  }
  // 没有运行实例也按远端前缀清除旧统计。
  remove_persisted_sync_stats_by_prefix(PeerReplayer::sync_stat_omap_prefix(m_filesystem, peer));
  if (m_perf_counters) {
    m_perf_counters->dec(l_cephfs_mirror_fs_mirror_peers);
  }
}

void FSMirror::mirror_status(Formatter *f) {
  std::scoped_lock locker(m_lock);
  f->open_object_section("status");
  if (is_failed(locker)) {
    f->dump_string("state", "failed");
  } else if (is_blocklisted(locker)) {
    f->dump_string("state", "blocklisted");
  } else {
    // dump rados addr for blocklist test
    f->dump_string("rados_inst", m_addrs);
    f->open_object_section("peers");
    for ([[maybe_unused]] auto &[peer, peer_replayer] : m_peer_replayers) {
      peer.dump(f);
    }
    f->close_section(); // peers
    f->open_object_section("snap_dirs");
    f->dump_int("dir_count", m_directories.size());
    f->close_section(); // snap_dirs
  }
  f->close_section(); // status
}


} // namespace mirror
} // namespace cephfs
