// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cmath>
#include <cstdint>
#include <limits>
#include <iomanip> // for std::fixed, std::setfill, std::setprecision, std::setw
#include <stack>
#include <vector>
#include <fcntl.h>
#include <algorithm>
#include <sys/time.h>
#include <sys/file.h>
#include <boost/optional/optional_io.hpp>
#include <boost/scope_exit.hpp>
#include "include/scope_guard.h"

#include "common/admin_socket.h"
#include "common/Clock.h"
#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "common/perf_counters_key.h"
#include "include/stringify.h"
#include "FSMirror.h"
#include "PeerReplayer.h"
#include "Utils.h"
#include "aio_utils.h"

#include "json_spirit/json_spirit.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::PeerReplayer("   \
                           << m_peer.uuid << ") " << __func__

using namespace std;
using sec_duration = std::chrono::duration<double>;

// Performance Counters
enum {
  l_cephfs_mirror_peer_replayer_first = 6000,
  l_cephfs_mirror_peer_replayer_snaps_synced,
  l_cephfs_mirror_peer_replayer_snaps_deleted,
  l_cephfs_mirror_peer_replayer_snaps_renamed,
  l_cephfs_mirror_peer_replayer_snap_sync_failures,
  l_cephfs_mirror_peer_replayer_avg_sync_time,
  l_cephfs_mirror_peer_replayer_sync_bytes,
  l_cephfs_mirror_peer_replayer_last_synced_start,
  l_cephfs_mirror_peer_replayer_last_synced_end,
  l_cephfs_mirror_peer_replayer_last_synced_duration,
  l_cephfs_mirror_peer_replayer_last_synced_bytes,
  l_cephfs_mirror_peer_replayer_add_directory,
  l_cephfs_mirror_peer_replayer_last,
};

enum {
  l_cephfs_mirror_directory_first = 7000,
  l_cephfs_mirror_directory_dir_state,
  l_cephfs_mirror_directory_current_snap_id,
  l_cephfs_mirror_directory_current_sync_mode,
  l_cephfs_mirror_directory_current_read_bps,
  l_cephfs_mirror_directory_current_write_bps,
  l_cephfs_mirror_directory_crawl_state,
  l_cephfs_mirror_directory_crawl_duration_seconds,
  l_cephfs_mirror_directory_datasync_wait_state,
  l_cephfs_mirror_directory_datasync_wait_duration_seconds,
  l_cephfs_mirror_directory_current_sync_bytes,
  l_cephfs_mirror_directory_current_total_bytes,
  l_cephfs_mirror_directory_current_sync_bytes_percent,
  l_cephfs_mirror_directory_current_sync_files,
  l_cephfs_mirror_directory_current_total_files,
  l_cephfs_mirror_directory_current_sync_files_percent,
  l_cephfs_mirror_directory_current_eta_valid,
  l_cephfs_mirror_directory_current_eta_seconds,
  l_cephfs_mirror_directory_snaps_synced,
  l_cephfs_mirror_directory_snaps_deleted,
  l_cephfs_mirror_directory_snaps_renamed,
  l_cephfs_mirror_directory_last_snap_id,
  l_cephfs_mirror_directory_last_crawl_duration_seconds,
  l_cephfs_mirror_directory_last_datasync_wait_duration_seconds,
  l_cephfs_mirror_directory_last_sync_duration_seconds,
  l_cephfs_mirror_directory_last_sync_timestamp,
  l_cephfs_mirror_directory_last_sync_bytes,
  l_cephfs_mirror_directory_last_sync_files,
  l_cephfs_mirror_directory_last,
};

namespace cephfs {
namespace mirror {

namespace {

// 本地监视器按源文件系统名和对端标识保存连接参数。
const std::string PEER_CONFIG_KEY_PREFIX = "cephfs/mirror/peer";

// Matches the mgr mirroring omap read batch size (dir_map/load.py MAX_RETURN).
// 每批最多读取此数量的目录键，限制单次请求规模。
constexpr size_t SYNC_STAT_OMAP_LOAD_BATCH_SIZE = 256;

// 遍历栈保存相对路径，拼出的子路径仍以同一根描述符为起点。
std::string entry_path(const std::string &dir, const std::string &name) {
  return dir + "/" + name;
}

// 将客户端返回的键值复制出来，释放快照信息后仍可用于对账。
std::map<std::string, std::string> decode_snap_metadata(snap_metadata *snap_metadata,
                                                        size_t nr_snap_metadata) {
  std::map<std::string, std::string> metadata;
  // 按接口给出的条目数读取，不依赖数组末尾的特殊值。
  for (size_t i = 0; i < nr_snap_metadata; ++i) {
    // 同名键只保留首次插入的值。
    metadata.emplace(snap_metadata[i].key, snap_metadata[i].value);
  }

  return metadata;
}

// 同一个源文件系统下按对端 UUID 区分配置。
std::string peer_config_key(const std::string &fs_name, const std::string &uuid) {
  return PEER_CONFIG_KEY_PREFIX + "/" + fs_name + "/" + uuid;
}

// 异步写回只保留目录名，完成时无需访问可能已销毁的回放器。
struct C_PersistSyncStatAio : Context {
  // 目录从调度表移除后仍可定位失败的写请求。
  std::string dir_root;

  // 接管调用方传入的路径副本。
  explicit C_PersistSyncStatAio(std::string dir_root_)
    : dir_root(std::move(dir_root_)) {}

  // 完成错误仅记录，不撤销已在远端创建的快照。
  void finish(int r) override {
    if (r < 0) {
      generic_derr << "cephfs::mirror: aio persist sync stats failed for dir_root="
                     << dir_root << ": " << cpp_strerror(r) << dendl;
    }
  }
};

// 删除统计的回调独立于目录注册项的生命周期。
struct C_RemovePersistedSyncStatAio : Context {
  // 保存请求发出时的路径供异步报错使用。
  std::string dir_root;

  // 将目录名移入回调，避免借用临时字符串。
  explicit C_RemovePersistedSyncStatAio(std::string dir_root_)
    : dir_root(std::move(dir_root_)) {}

  // 对象已不存在也符合清理目标，其余错误只记日志。
  void finish(int r) override {
    if (r < 0 && r != -ENOENT) {
      generic_derr << "cephfs::mirror: aio remove persisted sync stats failed for dir_root="
                     << dir_root << ": " << cpp_strerror(r) << dendl;
    }
  }
};

class PeerAdminSocketCommand {
public:
  virtual ~PeerAdminSocketCommand() {
  }
  virtual int call(Formatter *f) = 0;
};

class StatusCommand : public PeerAdminSocketCommand {
public:
  explicit StatusCommand(PeerReplayer *peer_replayer)
    : peer_replayer(peer_replayer) {
  }

  int call(Formatter *f) override {
    peer_replayer->peer_status(f);
    return 0;
  }

private:
  PeerReplayer *peer_replayer;
};

// helper to open a directory relative to a file descriptor
// 将根描述符下的相对路径转换为可逐项读取的目录流。
int opendirat(MountRef mnt, int dirfd, const std::string &relpath, int flags,
              ceph_dir_result **dirp) {
  // 在指定挂载上解析路径，描述符不能跨客户端使用。
  int r = ceph_openat(mnt, dirfd, relpath.c_str(), flags, 0);
  if (r < 0) {
    return r;
  }

  int fd = r;
  // 打开目录流成功后由关闭目录流的路径回收描述符。
  r = ceph_fdopendir(mnt, fd, dirp);
  // 转换失败时没有目录流接管，需立即关闭。
  if (r < 0) {
    ceph_close(mnt, fd);
  }
  return r;
}

} // anonymous namespace

class PeerReplayerAdminSocketHook : public AdminSocketHook {
public:
  PeerReplayerAdminSocketHook(CephContext *cct, const Filesystem &filesystem,
                              const Peer &peer, PeerReplayer *peer_replayer)
    : admin_socket(cct->get_admin_socket()) {
    int r;
    std::string cmd;

    // mirror peer status format is name@id uuid
    cmd = "fs mirror peer status "
          + stringify(filesystem.fs_name) + "@" + stringify(filesystem.fscid)
          + " "
          + stringify(peer.uuid);
    r = admin_socket->register_command(
      cmd, this, "get peer mirror status");
    if (r == 0) {
      commands[cmd] = new StatusCommand(peer_replayer);
    }
  }

  ~PeerReplayerAdminSocketHook() override {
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
  typedef std::map<std::string, PeerAdminSocketCommand*, std::less<>> Commands;

  AdminSocket *admin_socket;
  Commands commands;
};

// 复制分配给此对端的初始目录集，远端连接和线程留给初始化阶段。
PeerReplayer::PeerReplayer(CephContext *cct, FSMirror *fs_mirror,
                           RadosRef local_cluster, const Filesystem &filesystem,
                           const Peer &peer, const std::set<std::string, std::less<>> &directories,
                           IoCtxRef local_ioctx, MountRef mount, ServiceDaemon *service_daemon)
  : m_cct(cct),
    m_fs_mirror(fs_mirror),
    m_local_cluster(local_cluster),
    m_local_ioctx(local_ioctx),
    m_filesystem(filesystem),
    m_peer(peer),
    // 用可轮转的顺序表保存调度候选，后续增删独立于传入集合。
    m_directories(directories.begin(), directories.end()),
    m_local_mount(mount),
    m_service_daemon(service_daemon),
    m_asok_hook(new PeerReplayerAdminSocketHook(cct, filesystem, peer, this)),
    // 目录注册与快照任务分用两把锁，数据线程可单独选择任务。
    m_lock(ceph::make_mutex("cephfs::mirror::PeerReplayer::" + stringify(peer.uuid))),
    smq_lock(ceph::make_mutex("cephfs::mirror::PeerReplayer::smq" + stringify(peer.uuid))) {
  // reset sync stats sent via service daemon
  // 此实例重新累计达到失败阈值和随后恢复的次数。
  m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, m_peer,
                                                 SERVICE_DAEMON_FAILED_DIR_COUNT_KEY, (uint64_t)0);
  m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, m_peer,
                                                 SERVICE_DAEMON_RECOVERED_DIR_COUNT_KEY, (uint64_t)0);

  std::string labels = ceph::perf_counters::key_create("cephfs_mirror_peers",
						       {{"source_fscid", stringify(m_filesystem.fscid)},
							{"source_filesystem", m_filesystem.fs_name},
							{"peer_cluster_name", m_peer.remote.cluster_name},
							{"peer_cluster_filesystem", m_peer.remote.fs_name}});
  PerfCountersBuilder plb(m_cct, labels, l_cephfs_mirror_peer_replayer_first,
			  l_cephfs_mirror_peer_replayer_last);
  auto prio = m_cct->_conf.get_val<int64_t>("cephfs_mirror_perf_stats_prio");
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_snaps_synced,
		      "snaps_synced", "Snapshots Synchronized", "sync", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_snaps_deleted,
		      "snaps_deleted", "Snapshots Deleted", "del", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_snaps_renamed,
		      "snaps_renamed", "Snapshots Renamed", "ren", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_snap_sync_failures,
		      "sync_failures", "Snapshot Sync Failures", "fail", prio);
  plb.add_time_avg(l_cephfs_mirror_peer_replayer_avg_sync_time,
		   "avg_sync_time", "Average Sync Time", "asyn", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_sync_bytes,
		      "sync_bytes", "Sync Bytes", "sbye", prio);
  plb.add_time(l_cephfs_mirror_peer_replayer_last_synced_start,
	       "last_synced_start", "Last Synced Start", "lsst", prio);
  plb.add_time(l_cephfs_mirror_peer_replayer_last_synced_end,
	       "last_synced_end", "Last Synced End", "lsen", prio);
  plb.add_time(l_cephfs_mirror_peer_replayer_last_synced_duration,
	       "last_synced_duration", "Last Synced Duration", "lsdn", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_last_synced_bytes,
		      "last_synced_bytes", "Last Synced Bytes", "lsbt", prio);
  plb.add_u64_counter(l_cephfs_mirror_peer_replayer_add_directory,
		      "add_directory", "Add Directory Calls", "adir", prio);
  m_perf_counters = plb.create_perf_counters();
  m_cct->get_perfcounters_collection()->add(m_perf_counters);
}

// 析构仅清理管理接口和计数器，已启动的线程由调用方先停掉。
PeerReplayer::~PeerReplayer() {
  delete m_asok_hook;
  for (auto &[dir_root, perf] : m_directory_perf_counters) {
    m_cct->get_perfcounters_collection()->remove(perf);
    delete perf;
  }
  m_directory_perf_counters.clear();
  PerfCounters *perf_counters = nullptr;
  std::swap(perf_counters, m_perf_counters);
  if (perf_counters != nullptr) {
    m_cct->get_perfcounters_collection()->remove(perf_counters);
    delete perf_counters;
  }
}

uint64_t percent_basis_points(uint64_t num, uint64_t den) {
  if (den == 0) {
    return 0;
  }
  return static_cast<uint64_t>((static_cast<double>(num) * 10000.0) / den);
}

void PeerReplayer::create_directory_perf_counters(const std::string &dir_root) {
  ceph_assert(m_directory_perf_counters.find(dir_root) ==
              m_directory_perf_counters.end());

  std::string labels = ceph::perf_counters::key_create("cephfs_mirror_directory", {
    {"source_fscid", stringify(m_filesystem.fscid)},
    {"source_filesystem", m_filesystem.fs_name},
    {"peer_uuid", m_peer.uuid},
    {"peer_cluster_name", m_peer.remote.cluster_name},
    {"peer_cluster_filesystem", m_peer.remote.fs_name},
    {"directory", dir_root},
  });
  PerfCountersBuilder plb(m_cct, labels, l_cephfs_mirror_directory_first,
                          l_cephfs_mirror_directory_last);
  auto prio = m_cct->_conf.get_val<int64_t>("cephfs_mirror_perf_stats_prio");

  plb.add_u64(l_cephfs_mirror_directory_dir_state,
              "dir_state", "Directory mirror state", "dste", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_snap_id,
              "current_snap_id", "Current syncing snapshot id", "csid", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_mode,
              "current_sync_mode", "Current sync mode", "csmd", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_read_bps,
              "current_read_bps", "Current read throughput bytes per second", "crbp", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_write_bps,
              "current_write_bps", "Current write throughput bytes per second", "cwbp", prio);
  plb.add_u64(l_cephfs_mirror_directory_crawl_state,
              "crawl_state", "Current crawl state", "crst", prio);
  plb.add_u64(l_cephfs_mirror_directory_crawl_duration_seconds,
              "crawl_duration_seconds", "Current crawl duration seconds", "crdn", prio);
  plb.add_u64(l_cephfs_mirror_directory_datasync_wait_state,
              "datasync_wait_state", "Current datasync queue wait state", "dwst", prio);
  plb.add_u64(l_cephfs_mirror_directory_datasync_wait_duration_seconds,
              "datasync_wait_duration_seconds",
              "Current datasync queue wait duration seconds", "dwdn", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_bytes,
              "current_sync_bytes", "Current sync bytes", "csby", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_total_bytes,
              "current_total_bytes", "Current total bytes", "ctby", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_bytes_percent,
              "current_sync_bytes_percent",
              "Current sync bytes percent in basis points", "csbp", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_files,
              "current_sync_files", "Current sync files", "csfl", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_total_files,
              "current_total_files", "Current total files", "ctfl", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_sync_files_percent,
              "current_sync_files_percent",
              "Current sync files percent in basis points", "csfp", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_eta_valid,
              "current_eta_valid", "Current sync ETA validity", "cetv", prio);
  plb.add_u64(l_cephfs_mirror_directory_current_eta_seconds,
              "current_eta_seconds", "Current sync ETA seconds", "cets", prio);
  plb.add_u64(l_cephfs_mirror_directory_snaps_synced,
              "snaps_synced", "Snapshots synchronized", "ssnc", prio);
  plb.add_u64(l_cephfs_mirror_directory_snaps_deleted,
              "snaps_deleted", "Snapshots deleted", "sdel", prio);
  plb.add_u64(l_cephfs_mirror_directory_snaps_renamed,
              "snaps_renamed", "Snapshots renamed", "sren", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_snap_id,
              "last_snap_id", "Last synced snapshot id", "lsid", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_crawl_duration_seconds,
              "last_crawl_duration_seconds",
              "Last synced snapshot crawl duration seconds", "lcdn", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_datasync_wait_duration_seconds,
              "last_datasync_wait_duration_seconds",
              "Last synced snapshot datasync queue wait duration seconds", "ldwd", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_sync_duration_seconds,
              "last_sync_duration_seconds",
              "Last synced snapshot duration seconds", "lsdn", prio);
  plb.add_time(l_cephfs_mirror_directory_last_sync_timestamp,
               "last_sync_timestamp", "Last synced snapshot timestamp", "lsts", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_sync_bytes,
              "last_sync_bytes", "Last synced snapshot bytes", "lsby", prio);
  plb.add_u64(l_cephfs_mirror_directory_last_sync_files,
              "last_sync_files", "Last synced snapshot files", "lsfl", prio);

  PerfCounters *perf = plb.create_perf_counters();
  m_cct->get_perfcounters_collection()->add(perf);
  m_directory_perf_counters.emplace(dir_root, perf);
}

void PeerReplayer::remove_directory_perf_counters(const std::string &dir_root) {
  auto it = m_directory_perf_counters.find(dir_root);
  if (it == m_directory_perf_counters.end()) {
    return;
  }
  m_cct->get_perfcounters_collection()->remove(it->second);
  delete it->second;
  m_directory_perf_counters.erase(it);
}

PerfCounters *PeerReplayer::find_directory_perf_counters(const std::string &dir_root) {
  auto it = m_directory_perf_counters.find(dir_root);
  if (it == m_directory_perf_counters.end()) {
    return nullptr;
  }
  return it->second;
}

void PeerReplayer::update_directory_current_sync_perf_counters(
    PerfCounters *perf, const SnapSyncStat &sync_stat) {
  if (!perf) {
    return;
  }

  auto clear_current = [&perf]() {
    perf->set(l_cephfs_mirror_directory_current_snap_id, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_mode, 0);
    perf->set(l_cephfs_mirror_directory_current_read_bps, 0);
    perf->set(l_cephfs_mirror_directory_current_write_bps, 0);
    perf->set(l_cephfs_mirror_directory_crawl_state, 0);
    perf->set(l_cephfs_mirror_directory_crawl_duration_seconds, 0);
    perf->set(l_cephfs_mirror_directory_datasync_wait_state, 0);
    perf->set(l_cephfs_mirror_directory_datasync_wait_duration_seconds, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_bytes, 0);
    perf->set(l_cephfs_mirror_directory_current_total_bytes, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_bytes_percent, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_files, 0);
    perf->set(l_cephfs_mirror_directory_current_total_files, 0);
    perf->set(l_cephfs_mirror_directory_current_sync_files_percent, 0);
    perf->set(l_cephfs_mirror_directory_current_eta_valid, 0);
    perf->set(l_cephfs_mirror_directory_current_eta_seconds, 0);
  };

  switch (get_dir_sync_state(sync_stat)) {
  case DirSyncState::Failed:
    perf->set(l_cephfs_mirror_directory_dir_state, 2);
    clear_current();
    return;
  case DirSyncState::Idle:
    perf->set(l_cephfs_mirror_directory_dir_state, 0);
    clear_current();
    return;
  case DirSyncState::Syncing:
    break;
  }

  perf->set(l_cephfs_mirror_directory_dir_state, 1);
  perf->set(l_cephfs_mirror_directory_current_snap_id,
            sync_stat.current_syncing_snap->first);
  perf->set(l_cephfs_mirror_directory_current_sync_mode,
            sync_stat.snapdiff ? 1 : 0);

  double read_bps = sync_stat.read_time_sec > 0 ?
      sync_stat.bytes_read / sync_stat.read_time_sec : 0;
  double write_bps = sync_stat.write_time_sec > 0 ?
      sync_stat.bytes_written / sync_stat.write_time_sec : 0;
  perf->set(l_cephfs_mirror_directory_current_read_bps,
            static_cast<uint64_t>(read_bps));
  perf->set(l_cephfs_mirror_directory_current_write_bps,
            static_cast<uint64_t>(write_bps));

  if (sync_stat.crawl_finished) {
    perf->set(l_cephfs_mirror_directory_crawl_state, 2);
    perf->set(l_cephfs_mirror_directory_crawl_duration_seconds,
              static_cast<uint64_t>(sync_stat.crawl_duration));
  } else {
    perf->set(l_cephfs_mirror_directory_crawl_state, 1);
    auto cur_time = clock::now();
    sec_duration crawl_duration =
      sec_duration(cur_time - sync_stat.crawl_start_time);
    perf->set(l_cephfs_mirror_directory_crawl_duration_seconds,
              static_cast<uint64_t>(crawl_duration.count()));
  }

  if (sync_stat.datasync_queue_wait_duration) {
    perf->set(l_cephfs_mirror_directory_datasync_wait_state, 2);
    perf->set(l_cephfs_mirror_directory_datasync_wait_duration_seconds,
              static_cast<uint64_t>(*sync_stat.datasync_queue_wait_duration));
  } else if (sync_stat.datasync_queue_wait_start_time) {
    perf->set(l_cephfs_mirror_directory_datasync_wait_state, 1);
    auto cur_time = clock::now();
    sec_duration dq_wait =
      sec_duration(cur_time - *sync_stat.datasync_queue_wait_start_time);
    perf->set(l_cephfs_mirror_directory_datasync_wait_duration_seconds,
              static_cast<uint64_t>(dq_wait.count()));
  } else {
    perf->set(l_cephfs_mirror_directory_datasync_wait_state, 0);
    perf->set(l_cephfs_mirror_directory_datasync_wait_duration_seconds, 0);
  }

  perf->set(l_cephfs_mirror_directory_current_sync_bytes, sync_stat.sync_bytes);
  perf->set(l_cephfs_mirror_directory_current_total_bytes, sync_stat.total_bytes);
  perf->set(l_cephfs_mirror_directory_current_sync_bytes_percent,
            percent_basis_points(sync_stat.sync_bytes, sync_stat.total_bytes));
  perf->set(l_cephfs_mirror_directory_current_sync_files, sync_stat.sync_files);
  perf->set(l_cephfs_mirror_directory_current_total_files, sync_stat.total_files);
  perf->set(l_cephfs_mirror_directory_current_sync_files_percent,
            percent_basis_points(sync_stat.sync_files, sync_stat.total_files));

  SnapSyncStat stat_for_eta = sync_stat;
  double eta = compute_eta(stat_for_eta);
  if (eta == -1.0) {
    perf->set(l_cephfs_mirror_directory_current_eta_valid, 0);
    perf->set(l_cephfs_mirror_directory_current_eta_seconds, 0);
  } else {
    perf->set(l_cephfs_mirror_directory_current_eta_valid, 1);
    perf->set(l_cephfs_mirror_directory_current_eta_seconds,
              static_cast<uint64_t>(eta));
  }
}

void PeerReplayer::update_directory_last_sync_perf_counters(
    PerfCounters *perf, const SnapSyncStat &sync_stat) {
  if (!perf) {
    return;
  }

  if (sync_stat.last_synced_snap) {
    perf->set(l_cephfs_mirror_directory_last_snap_id,
              sync_stat.last_synced_snap->first);
  } else {
    perf->set(l_cephfs_mirror_directory_last_snap_id, 0);
  }

  perf->set(l_cephfs_mirror_directory_last_crawl_duration_seconds,
            sync_stat.last_sync_crawl_duration ?
              static_cast<uint64_t>(*sync_stat.last_sync_crawl_duration) : 0);
  perf->set(l_cephfs_mirror_directory_last_datasync_wait_duration_seconds,
            sync_stat.last_sync_datasync_queue_wait_duration ?
              static_cast<uint64_t>(*sync_stat.last_sync_datasync_queue_wait_duration) : 0);
  perf->set(l_cephfs_mirror_directory_last_sync_duration_seconds,
            sync_stat.last_sync_duration ?
              static_cast<uint64_t>(*sync_stat.last_sync_duration) : 0);

  perf->tset(l_cephfs_mirror_directory_last_sync_timestamp, sync_stat.last_synced);

  perf->set(l_cephfs_mirror_directory_last_sync_bytes,
            sync_stat.last_sync_bytes ? *sync_stat.last_sync_bytes : 0);
  perf->set(l_cephfs_mirror_directory_last_sync_files,
            sync_stat.last_sync_files ? *sync_stat.last_sync_files : 0);
}

void PeerReplayer::update_directory_summary_perf_counters(
    PerfCounters *perf, const SnapSyncStat &sync_stat) {
  if (!perf) {
    return;
  }

  perf->set(l_cephfs_mirror_directory_snaps_synced, sync_stat.synced_snap_count);
  perf->set(l_cephfs_mirror_directory_snaps_deleted, sync_stat.deleted_snap_count);
  perf->set(l_cephfs_mirror_directory_snaps_renamed, sync_stat.renamed_snap_count);
}

void PeerReplayer::refresh_directory_current_sync_perf_counters(
    const std::string &dir_root) {
  // caller must hold m_lock
  auto it = m_snap_sync_stats.find(dir_root);
  if (it == m_snap_sync_stats.end()) {
    return;
  }
  PerfCounters *dir_perf = find_directory_perf_counters(dir_root);
  update_directory_current_sync_perf_counters(dir_perf, it->second);
}

// 在启动回放前恢复目录历史并连接对端，初始化失败直接交还给文件系统镜像器。
int PeerReplayer::init() {
  dout(20) << ": initial dir list=[" << m_directories << "]" << dendl;
  // 先为每个已分配目录建立默认状态，缺少历史记录也能参与调度。
  for (auto &dir_root : m_directories) {
    m_snap_sync_stats.emplace(dir_root, SnapSyncStat());
  }
  // 初始目录只恢复历史摘要，检查点核对由 add_directory 另行排队。
  load_persisted_dir_sync_stats();
  for (auto &dir_root : m_directories) {
    create_directory_perf_counters(dir_root);
    auto *dir_perf = find_directory_perf_counters(dir_root);
    update_directory_last_sync_perf_counters(dir_perf,
                                             m_snap_sync_stats.at(dir_root));
    update_directory_summary_perf_counters(dir_perf,
                                           m_snap_sync_stats.at(dir_root));
  }

  // 对端配置提供客户端身份、集群名和目标文件系统名。
  auto &remote_client = m_peer.remote.client_name;
  auto &remote_cluster = m_peer.remote.cluster_name;
  auto remote_filesystem = Filesystem{0, m_peer.remote.fs_name};

  // 使用源端名称和对端标识向本地监视器查询连接参数。
  std::string key = peer_config_key(m_filesystem.fs_name, m_peer.uuid);
  std::string cmd =
    "{"
      "\"prefix\": \"config-key get\", "
      "\"key\": \"" + key + "\""
    "}";

  bufferlist out_bl;

  // 同步取回配置，后续解析只在命令成功时进行。
  int r = m_local_cluster->mon_command(std::move(cmd), {}, &out_bl, nullptr);
  dout(5) << ": mon command r=" << r << dendl;
  // 仅允许配置键缺失时携带空参数继续连接。
  if (r < 0 && r != -ENOENT) {
    return r;
  }

  std::string mon_host;
  std::string cephx_key;
  // 已提供的配置必须能解出地址和密钥。
  if (!r) {
    json_spirit::mValue root;
    // 非法 JSON 在建立连接前返回消息格式错误。
    if (!json_spirit::read(out_bl.to_str(), root)) {
      derr << ": invalid config-key JSON" << dendl;
      return -EBADMSG;
    }
    try {
      auto &root_obj = root.get_obj();
      // 两个字段都从同一个配置对象中读取。
      mon_host = root_obj.at("mon_host").get_str();
      cephx_key = root_obj.at("key").get_str();
      dout(0) << ": remote monitor host=" << mon_host << dendl;
    // 这里仅把捕获到的运行时异常转换为负错误码。
    } catch (std::runtime_error&) {
      derr << ": unexpected JSON received" << dendl;
      return -EBADMSG;
    }
  }

  // 先建立远端集群会话，再用它创建文件系统客户端。
  r = connect(remote_client, remote_cluster, &m_remote_cluster, mon_host, cephx_key);
  if (r < 0) {
    derr << ": error connecting to remote cluster: " << cpp_strerror(r)
         << dendl;
    return r;
  }

  // 按名称挂载远端，关闭文件系统数字编号交叉校验。
  r = mount(m_remote_cluster, remote_filesystem, false, &m_remote_mount);
  // 挂载失败时放弃本次连接，不启动任何工作线程。
  if (r < 0) {
    m_remote_cluster.reset();
    derr << ": error mounting remote filesystem=" << remote_filesystem << dendl;
    return r;
  }

  // 持有目录锁直至线程容器和初始配置就绪，扫描线程进入后需先取同一把锁。
  std::scoped_lock locker(m_lock);
  auto nr_replayers = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_concurrent_directory_syncs");
  dout(20) << ": spawning " << nr_replayers << " snapshot replayer(s)" << dendl;

  // 每个扫描线程一次注册一个目录，线程数限制并行扫描规模。
  while (nr_replayers-- > 0) {
    std::unique_ptr<SnapshotReplayerThread> replayer(
      new SnapshotReplayerThread(this));
    std::string name("replayer-" + stringify(nr_replayers));
    // 启动后将线程对象保留到停机汇合。
    replayer->create(name.c_str());
    m_replayers.push_back(std::move(replayer));
  }

  // 文件传输并发度独立于同时扫描的目录数。
  auto nr_data_replayers = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_datasync_threads");
  dout(20) << ": spawning " << nr_data_replayers << " snapshot data replayer(s)" << dendl;
  // 数据线程共享跨快照的任务队列。
  while (nr_data_replayers-- > 0) {
    std::unique_ptr<SnapshotDataSyncThread> data_replayer(
      new SnapshotDataSyncThread(this));
    std::string name("d_replayer-" + stringify(nr_data_replayers));
    data_replayer->create(name.c_str());
    m_data_replayers.push_back(std::move(data_replayer));
  }

  // 周期线程负责写回活动目录状态和补查检查点。
  m_tick_thread.reset(new TickThread(this));
  m_tick_thread->create("tick");

  // 发布供块比较和文件调度使用的运行参数。
  set_changed_mirroring_configurations();

  return 0;
}

// 先停止文件消费，再等待目录扫描和周期任务退出，最后释放远端挂载。
void PeerReplayer::shutdown() {
  dout(20) << dendl;

  bool expected = false;
  // 只有首次把停止标记从假改为真的调用者执行回收。
  if (!m_stopping.compare_exchange_strong(expected, true)) {
    dout(1) << ": shutdown is already in progress - return"<< dendl;
    return;
  }

  // wake up all datasync threads waiting on syncm_q
  {
    // 按全局任务队列、单快照队列的顺序获取锁。
    std::unique_lock smq_l1(smq_lock);
    // 逐个唤醒正在等待文件或同步结果的线程重新检查条件。
    for (auto& syncm : syncm_q) {
      std::unique_lock sdq_l1(syncm->get_sdq_lock());
      syncm->sdq_cv_notify_all_unlocked();
    }
    // 空闲数据线程等待的是全局队列，也要单独通知。
    smq_cv.notify_all(); // wake up syncm_q wait
  }

  // Join data sync threads first
  // 退出队列锁作用域后再等待数据线程完成退避。
  for (auto &replayer : m_data_replayers) {
    replayer->join();
  }
  m_data_replayers.clear();

  // Wake up crawler thread shutdown wait after datasync thread die
  {
    // 目录扫描和周期线程共用停止谓词与条件变量。
    std::scoped_lock lock(m_lock);
    m_cond.notify_all();
  }

  // 等待扫描线程走完目录注销，避免提前释放持锁所用的挂载。
  for (auto &replayer : m_replayers) {
    replayer->join();
  }
  m_replayers.clear();

  // 初始化未创建周期线程时无需等待。
  if (m_tick_thread) {
    m_tick_thread->join();
    m_tick_thread.reset();
  }

  // 所有工作线程退出后依次卸载和释放客户端。
  ceph_unmount(m_remote_mount);
  ceph_release(m_remote_mount);
  m_remote_mount = nullptr;
  // 统计写请求使用本地上下文，移除对端时由上层另行冲刷。
  m_remote_cluster.reset();
}

// 动态加入目录时安排检查点核对，并尝试恢复该目录的历史摘要。
void PeerReplayer::add_directory(string_view dir_root) {
  dout(20) << ": dir_root=" << dir_root << dendl;
  if (m_perf_counters) {
    m_perf_counters->inc(l_cephfs_mirror_peer_replayer_add_directory);
  }
  auto _dir_root = std::string(dir_root);

  {
    // 在同一临界区内登记待核对路径、检查重复并发布调度项。
    std::scoped_lock locker(m_lock);
    // 先登记再去重，重复通知也能让周期线程重新核对检查点。
    m_checkpoint_init_pending.insert(_dir_root);

    if (std::find(m_directories.begin(), m_directories.end(), _dir_root) !=
        m_directories.end()) {
      dout(10) << ": dir_root=" << _dir_root << " already in replay list" << dendl;
      return;
    }
    // 调度表和状态表一起补齐，扫描线程按路径查找状态。
    m_directories.emplace_back(_dir_root);
    m_snap_sync_stats.emplace(_dir_root, SnapSyncStat());
  }
  // 释放目录锁后读取本地对象，避免持锁等待存储响应。
  load_persisted_dir_sync_stat(_dir_root);
  // 重新取锁后更新目录计数器并通知等待者。
  std::scoped_lock locker(m_lock);
  if (m_directory_perf_counters.find(_dir_root) ==
      m_directory_perf_counters.end()) {
    create_directory_perf_counters(_dir_root);
  }
  auto *dir_perf = find_directory_perf_counters(_dir_root);
  update_directory_last_sync_perf_counters(dir_perf,
                                           m_snap_sync_stats.at(_dir_root));
  update_directory_summary_perf_counters(dir_perf,
                                         m_snap_sync_stats.at(_dir_root));
  m_cond.notify_all();
}

// 先从候选队列撤下目录，再按是否仍被占用决定何时清理。
void PeerReplayer::remove_directory(string_view dir_root, bool purging) {
  dout(20) << ": dir_root=" << dir_root << ", purging=" << purging << dendl;
  auto _dir_root = std::string(dir_root);
  bool persist_idle = false;

  {
    // 与扫描线程选取和注册目录互斥，撤下后不再分派新任务。
    std::scoped_lock locker(m_lock);
    auto it = std::find(m_directories.begin(), m_directories.end(), _dir_root);
    if (it != m_directories.end()) {
      m_directories.erase(it);
    }

    // 即使已不在候选表，也要检查是否仍有线程持有远端目录锁。
    auto it1 = m_registered.find(_dir_root);
    // 空闲目录没有后续注销机会，直接回收内存状态。
    if (it1 == m_registered.end()) {
      // 彻底移除时才提交删除历史键并取消待初始化记录。
      if (purging) {
        remove_persisted_dir_sync_stat(_dir_root);
        m_checkpoint_init_pending.erase(_dir_root);
      }
      remove_directory_perf_counters(_dir_root);
      m_snap_sync_stats.erase(_dir_root);
    } else {
      // 忙碌时只标记取消，持锁线程在退避检查点观察并自行注销。
      it1->second.canceled = true;
      if (purging) {
        // 记住清理意图，等当前回放退出后再删除持久化统计。
        m_purging_directories.insert(_dir_root);
      } else {
        auto &sync_stat = m_snap_sync_stats.at(_dir_root);
        // 普通移交先撤下进行中标记，保留上次成功信息。
        sync_stat.current_syncing_snap = boost::none;
        if (auto *dir_perf = find_directory_perf_counters(_dir_root)) {
          update_directory_current_sync_perf_counters(dir_perf, sync_stat);
        }
        persist_idle = true;
      }
    }
    m_cond.notify_all();
  }

  // 写回函数会自行取目录锁，因此离开临界区后调用。
  if (persist_idle) {
    persist_dir_sync_stat(_dir_root);
  }
}

// 末尾分隔符使按文件系统清理时不会匹配名称更长的邻居。
std::string PeerReplayer::sync_stat_omap_prefix(const Filesystem &filesystem) {
  return CEPHFS_MIRROR_SYNC_STAT_OMAP_PREFIX + "/" + filesystem.fs_name + "/";
}

// 在文件系统前缀下限定对端，供上层移除单个对端时使用。
std::string PeerReplayer::sync_stat_omap_prefix(const Filesystem &filesystem,
                                                const Peer &peer) {
  return sync_stat_omap_prefix(filesystem) + peer.uuid + "/";
}

// 将目录根规范化为对端前缀下的相对键。
std::string PeerReplayer::peer_sync_stat_omap_key(std::string_view dir_root) const {
  // dir_root is usually absolute (e.g. "/d0"); avoid ".../uuid//d0" from an extra slash.
  std::string d(dir_root);
  // 去掉全部前导斜杠，根目录本身只留下前缀。
  while (!d.empty() && d.front() == '/') {
    d.erase(0, 1);
  }
  return sync_stat_omap_prefix(m_filesystem, m_peer) + d;
}

// 仅恢复上次同步摘要，旧实例的进行中状态不会恢复为在途任务。
void PeerReplayer::apply_persisted_dir_sync_stat(SnapSyncStat &sync_stat,
                                                 const bufferlist &bl) {
  try {
    json_spirit::mValue root;
    // 无法解为对象的记录直接忽略，不阻断镜像初始化。
    if (!json_spirit::read(bl.to_str(), root) || root.type() != json_spirit::obj_type) {
      return;
    }

    auto &obj = root.get_obj();
    json_spirit::mValue v;

    // Copy the object out of v before reading nested fields. get_json_value()
    // would otherwise overwrite v and leave a dangling reference into its Object.
    // 只从历史快照子对象恢复字段，缺失项保持原值。
    if (get_json_value(obj, "last_synced_snap", &v) && v.type() == json_spirit::obj_type) {
      const json_spirit::mObject last_synced_snap = v.get_obj();
      uint64_t snap_id;
      std::string snap_name;
      // 编号和名称必须成对出现才更新快照身份。
      if (get_json_uint64(last_synced_snap, "id", &snap_id) &&
          get_json_string(last_synced_snap, "name", &snap_name)) {
        sync_stat.last_synced_snap = std::make_pair(snap_id, snap_name);
      }
      double value;
      // 各阶段耗时以秒保存，允许旧记录缺少单项。
      if (get_json_real(last_synced_snap, "crawl_duration", &value)) {
        sync_stat.last_sync_crawl_duration = value;
      }
      if (get_json_real(last_synced_snap, "datasync_queue_wait_duration", &value)) {
        sync_stat.last_sync_datasync_queue_wait_duration = value;
      }
      if (get_json_real(last_synced_snap, "sync_duration", &value)) {
        sync_stat.last_sync_duration = value;
      }
      if (get_json_real(last_synced_snap, "sync_time_stamp", &value)) {
        // set_from_double() casts into __u32; reject non-finite / out-of-range.
        // 转换前排除非有限值、负值和超出时间秒字段范围的值。
        if (std::isfinite(value) &&
            value >= 0.0 &&
            value <= static_cast<double>(std::numeric_limits<uint32_t>::max())) {
          sync_stat.last_synced.set_from_double(value);
        } else {
          derr << ": persisted sync_time_stamp out of range; ignoring" << dendl;
        }
      }
      uint64_t uval;
      // 字节数和文件数分别读取，零也可以是有效结果。
      if (get_json_uint64(last_synced_snap, "sync_bytes", &uval)) {
        sync_stat.last_sync_bytes = uval;
      }
      if (get_json_uint64(last_synced_snap, "sync_files", &uval)) {
        sync_stat.last_sync_files = uval;
      }
    }
  // 解码异常只影响本条恢复，之前赋过值的字段不会回滚。
  } catch (const std::exception &e) {
    derr << ": failed to apply persisted sync stat: " << e.what() << dendl;
  }
}

// 动态加入时按完整键读取单个目录，未找到历史记录就保留默认状态。
void PeerReplayer::load_persisted_dir_sync_stat(const std::string &dir_root) {
  ceph_assert(m_local_ioctx);

  const std::string key = peer_sync_stat_omap_key(dir_root);
  std::set<std::string> keys{key};
  std::map<std::string, bufferlist> vals;
  // Sync call is fine since it's called once during add_directory
  // 从本地镜像对象取值，无需访问远端挂载。
  int r = m_local_ioctx->omap_get_vals_by_keys(CEPHFS_MIRROR_OBJECT, keys, &vals);
  // 镜像对象缺失时没有可恢复的记录。
  if (r == -ENOENT) {
    return;
  }
  // 其他读错误也不阻止目录进入回放队列。
  if (r < 0) {
    derr << ": failed to read persisted sync stat for dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }

  auto vit = vals.find(key);
  // 对象存在并不代表其中已有本目录的键。
  if (vit == vals.end()) {
    return;
  }

  // 读请求期间目录可能已移除，锁内重新查表再应用结果。
  std::scoped_lock locker(m_lock);
  auto st_it = m_snap_sync_stats.find(dir_root);
  if (st_it == m_snap_sync_stats.end()) {
    return;
  }
  apply_persisted_dir_sync_stat(st_it->second, vit->second);
}

// 初始化时只拉取当前分配给本对端的目录记录。
void PeerReplayer::load_persisted_dir_sync_stats() {
  ceph_assert(m_local_ioctx);
  // 空目录集无需发送请求。
  if (m_directories.empty()) {
    return;
  }

  std::vector<std::string> omap_keys;
  omap_keys.reserve(m_directories.size());
  std::map<std::string, std::string> key_to_dir;
  // 同时保存反向映射，回填时仍用原始目录路径查表。
  for (const auto &dir_root : m_directories) {
    const std::string key = peer_sync_stat_omap_key(dir_root);
    omap_keys.push_back(key);
    key_to_dir[key] = dir_root;
  }

  std::map<std::string, bufferlist> all_vals;

  // 将每批结果暂存，所有批次读完后再统一更新目录状态。
  auto fetch_keys = [&](const std::set<std::string> &keys) -> int {
    if (keys.empty()) {
      return 0;
    }
    std::map<std::string, bufferlist> vals;
    // Sync call is fine since the stats are loaded once during startup
    // 每批只读取明确列出的键，不遍历其他对端的记录。
    int r = m_local_ioctx->omap_get_vals_by_keys(CEPHFS_MIRROR_OBJECT, keys, &vals);
    // 对象缺失按空批处理，其他错误交给外层终止加载。
    if (r == -ENOENT) {
      return 0;
    }
    if (r < 0) {
      return r;
    }
    all_vals.merge(std::move(vals));
    return 0;
  };

  // 小目录集一次读完，避免额外分批。
  if (m_directories.size() <= SYNC_STAT_OMAP_LOAD_BATCH_SIZE) {
    std::set<std::string> keys(omap_keys.begin(), omap_keys.end());
    int r = fetch_keys(keys);
    if (r < 0) {
      derr << ": failed to read persisted sync stats: " << cpp_strerror(r) << dendl;
      return;
    }
  } else {
    // 按键数推进批次，最后一批截到实际长度。
    for (size_t i = 0; i < omap_keys.size(); i += SYNC_STAT_OMAP_LOAD_BATCH_SIZE) {
      std::set<std::string> keys;
      const size_t end = std::min(i + SYNC_STAT_OMAP_LOAD_BATCH_SIZE, omap_keys.size());
      for (size_t j = i; j < end; ++j) {
        keys.insert(omap_keys[j]);
      }
      int r = fetch_keys(keys);
      // 中途失败直接放弃暂存结果，不应用部分批次。
      if (r < 0) {
        derr << ": failed to read persisted sync stats: " << cpp_strerror(r) << dendl;
        return;
      }
    }
  }

  // 回填期间持有目录锁，避免与状态表增删交错。
  std::scoped_lock locker(m_lock);
  for (auto &[key, bl] : all_vals) {
    auto kit = key_to_dir.find(key);
    // 忽略无法映射回原路径的键。
    if (kit == key_to_dir.end()) {
      continue;
    }
    auto st_it = m_snap_sync_stats.find(kit->second);
    // 已撤下状态的目录不能由恢复过程重新创建。
    if (st_it == m_snap_sync_stats.end()) {
      continue;
    }
    // 逐目录解码，坏记录不影响其他键。
    apply_persisted_dir_sync_stat(st_it->second, bl);
  }
}

// 清除本地统计键，远端目录和快照保持原状。
void PeerReplayer::remove_persisted_dir_sync_stat(const std::string &dir_root) {
  ceph_assert(m_local_ioctx);

  const std::string key = peer_sync_stat_omap_key(dir_root);
  dout(5) << ": removing persisted sync stat omap key=" << key
          << " for dir_root=" << dir_root << dendl;
  librados::ObjectWriteOperation write_op;
  // 单次操作只删除指定目录对应的键。
  write_op.omap_rm_keys({key});

  // 回调保存路径副本，提交后无需继续保留目录状态。
  Context *ctx = new C_RemovePersistedSyncStatAio(dir_root);
  librados::AioCompletion *aio_comp = create_rados_callback(ctx);

  int r;
  {
    // 与统计更新串行提交，锁的范围不包括异步完成。
    std::lock_guard<ceph::mutex> lock(m_mirror_obj_write_l);
    r = m_local_ioctx->aio_operate(CEPHFS_MIRROR_OBJECT, aio_comp, &write_op);
  }
  // 提交失败不会触发完成回调，由当前线程销毁上下文。
  if (r < 0) {
    delete ctx;
    derr << ": failed to submit aio remove persisted sync stats for dir_root="
         << dir_root << ": " << cpp_strerror(r) << dendl;
    aio_comp->release();
    return;
  }
  // 此处只释放提交方的完成对象引用，回调通过 Context::complete 销毁删除上下文。
  aio_comp->release();
}

void PeerReplayer::add_live_sync_metrics_to_persist(json_spirit::mObject &obj,
                                                    SnapSyncStat &sync_stat) {
  switch (get_dir_sync_state(sync_stat)) {
  case DirSyncState::Syncing: {
    json_spirit::mObject snap;
    snap["id"] =
      json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.current_syncing_snap->first));
    snap["name"] = json_spirit::mValue(sync_stat.current_syncing_snap->second);
    snap["sync-mode"] = json_spirit::mValue(sync_stat.snapdiff ? "delta" : "full");

    double read_bps = sync_stat.read_time_sec > 0 ?
        sync_stat.bytes_read / sync_stat.read_time_sec : 0;
    double write_bps = sync_stat.write_time_sec > 0 ?
        sync_stat.bytes_written / sync_stat.write_time_sec : 0;
    snap["avg_read_throughput_bytes"] =
      json_spirit::mValue(format_bytes(read_bps) + "/s");
    snap["avg_write_throughput_bytes"] =
      json_spirit::mValue(format_bytes(write_bps) + "/s");

    json_spirit::mObject crawl;
    if (sync_stat.crawl_finished) {
      crawl["state"] = json_spirit::mValue("completed");
      crawl["duration"] = json_spirit::mValue(format_time(sync_stat.crawl_duration));
    } else {
      crawl["state"] = json_spirit::mValue("in-progress");
      auto cur_time = clock::now();
      sec_duration crawl_duration_till_now =
        sec_duration(cur_time - sync_stat.crawl_start_time);
      crawl["duration"] =
        json_spirit::mValue(format_time(crawl_duration_till_now.count()));
    }
    snap["crawl"] = json_spirit::mValue(crawl);

    if (sync_stat.datasync_queue_wait_duration ||
        sync_stat.datasync_queue_wait_start_time) {
      json_spirit::mObject datasync_queue_wait;
      if (sync_stat.datasync_queue_wait_duration) {
        datasync_queue_wait["state"] = json_spirit::mValue("completed");
        datasync_queue_wait["duration"] =
          json_spirit::mValue(format_time(*sync_stat.datasync_queue_wait_duration));
      } else {
        datasync_queue_wait["state"] = json_spirit::mValue("waiting");
        auto cur_time = clock::now();
        sec_duration dq_wait =
          sec_duration(cur_time - *sync_stat.datasync_queue_wait_start_time);
        datasync_queue_wait["duration"] =
          json_spirit::mValue(format_time(dq_wait.count()));
      }
      snap["datasync_queue_wait"] = json_spirit::mValue(datasync_queue_wait);
    }

    json_spirit::mObject bytes;
    bytes["sync_bytes"] = json_spirit::mValue(format_bytes(sync_stat.sync_bytes));
    bytes["total_bytes"] = json_spirit::mValue(format_bytes(sync_stat.total_bytes));
    if (sync_stat.total_bytes > 0) {
      double sync_pct =
        (static_cast<double>(sync_stat.sync_bytes) * 100.0) / sync_stat.total_bytes;
      std::ostringstream os;
      os << std::fixed << std::setprecision(2) << sync_pct << "%";
      bytes["sync_percent"] = json_spirit::mValue(os.str());
    }
    snap["bytes"] = json_spirit::mValue(bytes);

    json_spirit::mObject files;
    files["sync_files"] =
      json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.sync_files));
    files["total_files"] =
      json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.total_files));
    if (sync_stat.total_files > 0) {
      double sync_file_pct =
        (static_cast<double>(sync_stat.sync_files) * 100.0) / sync_stat.total_files;
      std::ostringstream os;
      os << std::fixed << std::setprecision(2) << sync_file_pct << "%";
      files["sync_percent"] = json_spirit::mValue(os.str());
    }
    snap["files"] = json_spirit::mValue(files);

    double eta = compute_eta(sync_stat);
    if (eta == -1.0) {
      snap["eta"] = json_spirit::mValue("calculating...");
    } else {
      snap["eta"] = json_spirit::mValue(format_time(eta));
    }

    obj["state"] = json_spirit::mValue("syncing");
    obj["current_syncing_snap"] = json_spirit::mValue(snap);
    break;
  }
  case DirSyncState::Failed:
    obj["state"] = json_spirit::mValue("failed");
    if (sync_stat.last_failed_reason) {
      obj["failure_reason"] = json_spirit::mValue(*sync_stat.last_failed_reason);
    }
    break;
  case DirSyncState::Idle:
    obj["state"] = json_spirit::mValue("idle");
    break;
  }
}

void PeerReplayer::add_last_sync_metrics_to_persist(json_spirit::mObject &obj,
                                                    SnapSyncStat &sync_stat) {
  if (sync_stat.last_synced_snap) {
    json_spirit::mObject snap;
    snap["id"] =
      json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.last_synced_snap->first));
    snap["name"] = json_spirit::mValue(sync_stat.last_synced_snap->second);
    if (sync_stat.last_sync_crawl_duration) {
      snap["crawl_duration"] = json_spirit::mValue(*sync_stat.last_sync_crawl_duration);
    }
    if (sync_stat.last_sync_datasync_queue_wait_duration) {
      snap["datasync_queue_wait_duration"] =
        json_spirit::mValue(*sync_stat.last_sync_datasync_queue_wait_duration);
    }
    if (sync_stat.last_sync_duration) {
      snap["sync_duration"] = json_spirit::mValue(*sync_stat.last_sync_duration);
    }
    if (!sync_stat.last_synced.is_zero()) {
      snap["sync_time_stamp"] =
        json_spirit::mValue(static_cast<double>(sync_stat.last_synced));
    }
    if (sync_stat.last_sync_bytes) {
      snap["sync_bytes"] =
        json_spirit::mValue(static_cast<boost::uint64_t>(*sync_stat.last_sync_bytes));
    }
    if (sync_stat.last_sync_files) {
      snap["sync_files"] =
        json_spirit::mValue(static_cast<boost::uint64_t>(*sync_stat.last_sync_files));
    }
    obj["last_synced_snap"] = json_spirit::mValue(snap);
  }

  obj["snaps_synced"] =
    json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.synced_snap_count));
  obj["snaps_deleted"] =
    json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.deleted_snap_count));
  obj["snaps_renamed"] =
    json_spirit::mValue(static_cast<boost::uint64_t>(sync_stat.renamed_snap_count));
}

// 复制一份目录状态并异步写入本地镜像对象，调用者无需等待完成。
void PeerReplayer::persist_dir_sync_stat(const std::string &dir_root) {
  ceph_assert(m_local_ioctx);

  SnapSyncStat sync_stat;
  {
    // 锁内只查表和复制，序列化及提交均在锁外进行。
    std::scoped_lock locker(m_lock);
    auto it = m_snap_sync_stats.find(dir_root);
    // 周期线程取出路径后目录可能已被注销，此时跳过写回。
    if (it == m_snap_sync_stats.end()) {
      return;
    }
    sync_stat = it->second;
  }

  json_spirit::mObject obj;
  // 将本次进度和上次完成记录放进同一份 JSON。
  add_live_sync_metrics_to_persist(obj, sync_stat);
  add_last_sync_metrics_to_persist(obj, sync_stat);
  // 记录采样的墙钟时间和本地客户端实例，供读取方识别来源。
  obj["metrics_updated_at"] =
    json_spirit::mValue(static_cast<double>(ceph_clock_now()));
  obj["_instance_id"] =
    json_spirit::mValue(stringify(m_local_ioctx->get_instance_id()));

  bufferlist bl;
  bl.append(json_spirit::write(json_spirit::mValue(obj)));
  // 一次覆盖该对端下的一个目录键。
  std::map<std::string, bufferlist> kv{{peer_sync_stat_omap_key(dir_root), bl}};

  librados::ObjectWriteOperation write_op;
  write_op.omap_set(kv);

  // 将最终写结果交给不依赖回放器存活的上下文。
  Context *ctx = new C_PersistSyncStatAio(dir_root);
  librados::AioCompletion *aio_comp = create_rados_callback(ctx);

  int r;
  {
    // 这把锁只排列写和删的提交顺序，不覆盖前面的状态采样。
    std::lock_guard<ceph::mutex> lock(m_mirror_obj_write_l);
    r = m_local_ioctx->aio_operate(CEPHFS_MIRROR_OBJECT, aio_comp, &write_op);
  }
  // 请求未被受理时自行释放上下文和完成对象引用。
  if (r < 0) {
    delete ctx;
    derr << ": failed to submit aio persist sync stats for dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    aio_comp->release();
    return;
  }
  // 受理后由 RADOS 回调经 Context::complete 销毁上下文，写回失败不改变快照同步结果。
  aio_comp->release();
}

// 把已初始化的快照任务交给数据线程，扫描和文件复制从此可以重叠。
void PeerReplayer::enqueue_syncm(const std::shared_ptr<SyncMechanism>& item) {
  dout(20) << ": Enqueue syncm object=" << item << dendl;
  // 在全局队列锁内追加共享引用并通知所有候选消费者。
  std::lock_guard lock(smq_lock);
  syncm_q.push_back(item);
  smq_cv.notify_all();
}


// 调用方持有目录锁且候选表非空，选取与后续注册之间不放锁。
boost::optional<std::string> PeerReplayer::pick_directory() {
  dout(20) << dendl;

  auto now = clock::now();
  // 失败冷却时间按秒配置，使用单调时钟计算间隔。
  auto retry_timo = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_retry_failed_directories_interval");

  boost::optional<std::string> candidate;
  // 按当前轮转顺序找到首个可尝试的目录。
  for (auto &dir_root : m_directories) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    // 只有连续失败达到阈值的目录才受重试间隔限制。
    if (sync_stat.failed) {
      std::chrono::duration<double> d = now - *sync_stat.last_failed;
      // 离最近一次失败还太近时继续找其他目录。
      if (d.count() < retry_timo) {
        continue;
      }
    }
    // 跳过本实例中已被其他扫描线程占用的路径。
    if (!m_registered.count(dir_root)) {
      candidate = dir_root;
      break;
    }
  }

  // 无论是否选中都只轮转队首一项，下轮从下一项开始。
  std::rotate(m_directories.begin(), m_directories.begin() + 1, m_directories.end());
  return candidate;
}

// 在本地登记前先取得远端目录排他锁。
int PeerReplayer::register_directory(const std::string &dir_root,
                                     SnapshotReplayerThread *replayer) {
  dout(20) << ": dir_root=" << dir_root << dendl;
  // 同一回放器不能同时登记两个相同路径的任务。
  ceph_assert(m_registered.find(dir_root) == m_registered.end());

  DirRegistry registry;
  // 加锁失败直接交回扫描循环，此次不进入快照同步。
  int r = try_lock_directory(dir_root, replayer, &registry);
  if (r < 0) {
    return r;
  }

  dout(5) << ": dir_root=" << dir_root << " registered with replayer="
          << replayer << dendl;
  // 将持锁描述符及其线程身份一起留给注销路径。
  m_registered.emplace(dir_root, std::move(registry));
  return 0;
}

// 当前轮次结束后解除远端占用，并接手扫描期间推迟的目录清理。
void PeerReplayer::unregister_directory(const std::string &dir_root,
                                        std::unique_lock<ceph::mutex> &locker) {
  dout(20) << ": dir_root=" << dir_root << dendl;

  auto it = m_registered.find(dir_root);
  ceph_assert(it != m_registered.end());

  // 在移除注册记录前用原线程身份解锁。
  unlock_directory(it->first, it->second);
  m_registered.erase(it);
  // 仍在调度列表中的目录保留状态，供下一轮重用。
  if (std::find(m_directories.begin(), m_directories.end(), dir_root) == m_directories.end()) {
    // 消费先前记录的彻底移除请求，只删对应的本地统计键。
    if (m_purging_directories.erase(dir_root)) {
      remove_persisted_dir_sync_stat(dir_root);
    } else {
      auto &sync_stat = m_snap_sync_stats.at(dir_root);
      // 普通移交先清除在途标记，达到失败阈值的目录仍会写成 failed。
      sync_stat.current_syncing_snap = boost::none;
      if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
        update_directory_current_sync_perf_counters(dir_perf, sync_stat);
      }
      // 写回内部也要取目录锁，暂时释放后再恢复调用方的锁状态。
      locker.unlock();
      persist_dir_sync_stat(dir_root);
      locker.lock();
    }
    remove_directory_perf_counters(dir_root);
    // 在处理完移交或清理后撤销内存统计。
    m_snap_sync_stats.erase(dir_root);
  }
}

// 以远端目录为协作锁对象，竞争失败时让出本轮扫描机会。
int PeerReplayer::try_lock_directory(const std::string &dir_root,
                                     SnapshotReplayerThread *replayer, DirRegistry *registry) {
  dout(20) << ": dir_root=" << dir_root << dendl;

  // 只打开目录，避免把同名普通文件当成镜像根。
  int r = ceph_open(m_remote_mount, dir_root.c_str(), O_RDONLY | O_DIRECTORY, 0);
  // 仅路径不存在可以尝试建目录，权限等错误原样上报。
  if (r < 0 && r != -ENOENT) {
    derr << ": failed to open remote dir_root=" << dir_root << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  if (r == -ENOENT) {
    // we snap under dir_root, so mode does not matter much
    // 补齐父路径后仍需重新打开才能加锁。
    r = ceph_mkdirs(m_remote_mount, dir_root.c_str(), 0755);
    if (r < 0) {
      derr << ": failed to create remote directory=" << dir_root << ": " << cpp_strerror(r)
           << dendl;
      return r;
    }

    // 新建路径也必须通过目录类型检查。
    r = ceph_open(m_remote_mount, dir_root.c_str(), O_RDONLY | O_DIRECTORY, 0);
    if (r < 0) {
      derr << ": failed to open remote dir_root=" << dir_root << ": " << cpp_strerror(r)
           << dendl;
      return r;
    }
  }

  int fd = r;
  // 用扫描线程编号标识锁拥有者，非阻塞请求避免持本地目录锁等待其他实例。
  r = ceph_flock(m_remote_mount, fd, LOCK_EX | LOCK_NB, (uint64_t)replayer->get_thread_id());
  if (r != 0) {
    int flock_err = r;
    // 区分锁竞争和其他错误，两者均不能继续回放。
    if (flock_err == -EWOULDBLOCK) {
      dout(5) << ": dir_root=" << dir_root << " is locked by cephfs-mirror, "
              << "will retry again" << dendl;
    } else {
      derr << ": failed to lock dir_root=" << dir_root << ": " << cpp_strerror(flock_err)
           << dendl;
    }

    // 失败描述符不会进入注册表，本地关闭并保留原加锁错误。
    int close_err = ceph_close(m_remote_mount, fd);
    if (close_err < 0) {
      derr << ": failed to close (cleanup) remote dir_root=" << dir_root << ": "
           << cpp_strerror(close_err) << dendl;
    }
    return flock_err;
  }

  dout(10) << ": dir_root=" << dir_root << " locked" << dendl;

  // 仅把成功持锁的描述符交给注册项。
  registry->fd = fd;
  registry->replayer = replayer;
  return 0;
}

// 以登记时的描述符和拥有者编号解除排他锁。
void PeerReplayer::unlock_directory(const std::string &dir_root, const DirRegistry &registry) {
  dout(20) << ": dir_root=" << dir_root << dendl;

  int r = ceph_flock(m_remote_mount, registry.fd, LOCK_UN,
                     (uint64_t)registry.replayer->get_thread_id());
  // 解锁失败只记录并提前返回，此分支没有执行下方关闭。
  if (r < 0) {
    derr << ": failed to unlock remote dir_root=" << dir_root << ": " << cpp_strerror(r)
         << dendl;
    return;
  }

  // 解锁成功后才关闭整个轮次共用的远端根描述符。
  r = ceph_close(m_remote_mount, registry.fd);
  if (r < 0) {
    derr << ": failed to close remote dir_root=" << dir_root << ": " << cpp_strerror(r)
         << dendl;
  }

  dout(10) << ": dir_root=" << dir_root << " unlocked" << dendl;
}

// 把两端快照统一映射到源端编号空间，可选地保留检查点元数据。
int PeerReplayer::build_snap_map(const std::string &dir_root,
                                 std::map<uint64_t, std::string> *snap_map,
                                 bool is_remote,
                                 SnapMetadataMap *snap_metadata_map) {
  // 由客户端配置确定快照目录名。
  auto snap_dir = snapshot_dir_path(m_cct, dir_root);
  dout(20) << ": dir_root=" << dir_root << ", snap_dir=" << snap_dir
           << ", is_remote=" << is_remote << dendl;

  auto lr_str = is_remote ? "remote" : "local";
  // 同一相对结构分别在源端或目标端挂载上解析。
  auto mnt = is_remote ? m_remote_mount : m_local_mount;

  ceph_dir_result *dirp = nullptr;
  // 先枚举名称，再逐个查询快照身份。
  int r = ceph_opendir(mnt, snap_dir.c_str(), &dirp);
  if (r < 0) {
    // 仅远端缺少快照目录可当作空集合，源端缺失会中止本轮。
    if (is_remote && r == -ENOENT) {
      return 0;
    }
    derr << ": failed to open " << lr_str << " snap directory=" << snap_dir
         << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  std::set<std::string> snaps;
  auto entry = ceph_readdir(mnt, dirp);
  // 先复制目录项名称，避免后续读取覆盖客户端返回的缓冲。
  while (entry != NULL) {
    auto d_name = std::string(entry->d_name);
    dout(20) << ": entry=" << d_name << dendl;
    // 排除自身、父目录和以下划线开头的快照名。
    if (d_name != "." && d_name != ".." && d_name.rfind("_", 0) != 0) {
      snaps.emplace(d_name);
    }

    entry = ceph_readdir(mnt, dirp);
  }

  int rv = 0;
  // 逐名查询，任一快照信息读取失败就停止构图。
  for (auto &snap : snaps) {
    snap_info info;
    auto snap_path = snapshot_path(snap_dir, snap);
    // 使用完整快照路径读取本地编号及附带的元数据。
    r = ceph_get_snap_info(mnt, snap_path.c_str(), &info);
    if (r < 0) {
      derr << ": failed to fetch " << lr_str << " snap info for snap_path=" << snap_path
           << ": " << cpp_strerror(r) << dendl;
      rv = r;
      break;
    }

    // 每轮离开作用域时释放客户端分配的元数据，包括中途退出。
    auto free_info = make_scope_guard([&info] {
      if (info.nr_snap_metadata) {
        ceph_free_snap_info_buffer(&info);
      }
    });

    std::map<std::string, std::string> metadata;
    // 普通本地枚举只需编号，远端对账和本地检查点扫描才复制键值。
    if (info.nr_snap_metadata && (is_remote || snap_metadata_map)) {
      metadata = decode_snap_metadata(info.snap_metadata, info.nr_snap_metadata);
    }
    // remote snaps must carry metadata (PRIMARY_SNAP_ID_KEY) while local
    // snaps are only checked when the metadata was requested but failed to
    // decode
    // 远端缺元数据无法确定来源，本地没有任何元数据则允许通过。
    if (metadata.empty() &&
        (is_remote || (info.nr_snap_metadata && snap_metadata_map))) {
      std::string failed_reason = std::string(lr_str) + " fs snapshot '" + snap + "' has invalid metadata";
      derr << ": " << failed_reason << dendl;
      // 此处未持 m_lock，按路径写失败原因依赖目录统计项仍在表中。
      m_snap_sync_stats.at(dir_root).last_failed_reason = failed_reason;
      rv = -EINVAL;
      break;
    }

    uint64_t snap_id;
    if (is_remote) {
      dout(20) << ": snap_path=" << snap_path << ", metadata=" << metadata << dendl;
      // 远端自身编号不能与源端比较，必须取创建副本时写入的主编号。
      auto it = metadata.find(PRIMARY_SNAP_ID_KEY);
      // 有其他元数据也不能替代主编号，缺键返回参数错误。
      if (it == metadata.end()) {
        derr << ": snap_path=" << snap_path << " has missing \"" << PRIMARY_SNAP_ID_KEY
              << "\" in metadata" << dendl;
        rv = -EINVAL;
        break;
      } else {
        // 此处直接转换十进制文本，转换异常不在本函数内捕获。
        snap_id = std::stoull(it->second);
      }
    } else {
      // 本地快照直接使用客户端返回的编号。
      snap_id = info.id;
    }

    // 按编号有序插入，重复编号不会覆盖已收录的名称。
    snap_map->emplace(snap_id, snap);
    if (snap_metadata_map) {
      // 检查点扫描按相同编号关联元数据，省去再次读取。
      snap_metadata_map->emplace(snap_id, std::move(metadata));
    }
  }

  // 关闭目录流的错误只记日志，返回值保留构图结果。
  r = ceph_closedir(mnt, dirp);
  if (r < 0) {
    derr << ": failed to close " << lr_str << " snap directory=" << snap_dir
         << ": " << cpp_strerror(r) << dendl;
  }

  dout(10) << ": " << lr_str << " snap_map=" << *snap_map << dendl;
  return rv;
}

// 远端快照创建成功后尝试更新源端已有的检查点。
void PeerReplayer::checkpoint_sync_complete(const std::string &dir_root,
                                            uint64_t synced_snap_id,
                                            const std::string &snap_name) {
  dout(10) << ": dir_root=" << dir_root << " synced_snap_id=" << synced_snap_id
           << " snap_name=" << snap_name << dendl;

  // Read snapshot metadata
  auto snap_path = snapshot_path(m_cct, dir_root, snap_name);
  std::map<std::string, std::string> snap_metadata;
  // 按名称重读源快照的检查点状态，此处不再核对源编号。
  int r = read_snap_metadata(m_local_mount, snap_path, &snap_metadata);
  // 元数据读取失败不改变已完成的远端同步结果。
  if (r < 0) {
    derr << ": failed to read snap metadata for snap_name=" << snap_name
         << " dir_root=" << dir_root << ": " << cpp_strerror(r) << dendl;
    return;
  }

  // Check if this snapshot has a checkpoint
  // 普通快照没有检查点时不补建。
  if (!has_checkpoint(snap_metadata)) {
    dout(10) << ": no checkpoint for snap_id=" << synced_snap_id << dendl;
    return;
  }

  // Read checkpoint info
  // 按本次同步的编号和名称解释源端记录。
  CheckpointInfo info = read_checkpoint_metadata(synced_snap_id, snap_name, snap_metadata);

  // Skip if already complete
  // 已完成时跳过写入，保留先前更新时间。
  if (info.status == CheckpointStatus::COMPLETE) {
    dout(10) << ": checkpoint already complete for snap_id=" << synced_snap_id << dendl;
    return;
  }

  // Update status to COMPLETE
  // 将状态转为完成并清除上次失败原因。
  info.status = CheckpointStatus::COMPLETE;
  info.updated_at = ceph_clock_now();
  info.error_msg.clear();

  // 在本地快照上逐键更新，失败只报告，不回滚远端快照。
  r = write_checkpoint_metadata(m_cct, m_local_mount, dir_root, snap_name, snap_metadata, info);
  if (r < 0) {
    derr << ": failed to mark checkpoint completed for snap_id=" << synced_snap_id
         << " snap_name=" << snap_name << " dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }

  dout(10) << ": marked checkpoint completed for snap_id=" << synced_snap_id
           << " snap_name=" << snap_name << dendl;
}

// 周期线程处理待初始化目录，依据远端最高主编号补记检查点。
void PeerReplayer::initialize_checkpoints(const std::string &dir_root) {
  dout(10) << ": dir_root=" << dir_root << dendl;

  // Build local snapshot map
  std::map<uint64_t, std::string> local_snap_map;
  SnapMetadataMap local_snap_metadata_map;
  // 一次收集源端快照和元数据，后续筛选与清理共用。
  int r = build_snap_map(dir_root, &local_snap_map, false,
                         &local_snap_metadata_map);
  // 源端枚举失败时不能依据部分结果清理。
  if (r < 0) {
    derr << ": failed to build local snap map for dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }
  // 本地没有快照就没有检查点需要修复。
  if (local_snap_map.empty()) {
    dout(10) << ": no local snapshots for dir_root=" << dir_root << dendl;
    return;
  }

  // Build remote snapshot map
  std::map<uint64_t, std::string> remote_snap_map;
  // 目标端必须能还原主编号才可用作同步进度。
  r = build_snap_map(dir_root, &remote_snap_map, true);
  if (r < 0) {
    derr << ": failed to build remote snap map for dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }
  // 远端无快照时既不补记完成也不裁剪旧记录。
  if (remote_snap_map.empty()) {
    dout(10) << ": no remote snapshots for dir_root=" << dir_root << dendl;
    return;
  }

  // Get the highest snap_id from remote
  // 取最大主编号作为进度上界，下面不逐个验证远端是否存在同号快照。
  uint64_t remote_highest_snap_id = remote_snap_map.rbegin()->first;

  dout(10) << ": remote_highest_snap_id=" << remote_highest_snap_id << dendl;

  // Already-COMPLETE checkpoints (oldest first). Do not include checkpoints
  // promoted to COMPLETE in this pass so a newly added checkpoint is not
  // immediately pruned before the user can observe it.
  // 分开保存扫描前已完成的候选和本轮新完成的数量。
  std::vector<CompleteCheckpoint> already_complete;
  size_t newly_complete = 0;

  // Iterate through local snapshots and mark checkpoints as COMPLETE
  // if their snap_id is <= remote_highest_snap_id
  // 按源端编号从小到大收集候选，供裁剪时优先移除旧记录。
  for (const auto &[snap_id, snap_name] : local_snap_map) {
    // Read snapshot metadata
    auto it = local_snap_metadata_map.find(snap_id);
    // 没有随快照返回元数据时跳过该编号。
    if (it == local_snap_metadata_map.end()) {
      derr << ": failed to read snap metadata for snap_id=" << snap_id
           << " snap_name=" << snap_name << dendl;
      continue;
    }

    const auto& snap_metadata = it->second;
    // 仅处理含检查点状态键的快照。
    if (!has_checkpoint(snap_metadata)) {
      continue;
    }

    CheckpointInfo info = read_checkpoint_metadata(snap_id, snap_name, snap_metadata);
    // Update checkpoints that are in CREATED or FAILED status and have snap_id <= remote_highest_snap_id
    // 只有已创建或失败且编号不超过远端进度的记录才补记完成。
    if ((info.status == CheckpointStatus::CREATED || info.status == CheckpointStatus::FAILED)
        && snap_id <= remote_highest_snap_id) {
      dout(10) << ": marking checkpoint as COMPLETE for snap_id=" << snap_id
               << " snap_name=" << snap_name << " (previous status: "
               << checkpoint_status_to_string(info.status) << ")" << dendl;

      // 补记时刷新时间并撤销旧错误信息。
      info.status = CheckpointStatus::COMPLETE;
      info.updated_at = ceph_clock_now();
      info.error_msg.clear(); // Clear any previous error message

      // 写入失败只影响当前记录，继续检查其余快照。
      r = write_checkpoint_metadata(m_cct, m_local_mount, dir_root, snap_name, snap_metadata, info);
      if (r < 0) {
        derr << ": failed to update checkpoint status for snap_id=" << snap_id
             << " snap_name=" << snap_name << " dir_root=" << dir_root
             << ": " << cpp_strerror(r) << dendl;
      } else {
        dout(10) << ": successfully marked checkpoint as COMPLETE for snap_id=" << snap_id
                 << " snap_name=" << snap_name << dendl;
        // 按接口成功次数计数，状态键并发消失时底层也返回成功且不补建。
        ++newly_complete;
      }
    // 原已完成项携带现有键集，供后续按键移除。
    } else if (info.status == CheckpointStatus::COMPLETE) {
      already_complete.push_back(CompleteCheckpoint{
        snap_id, snap_name, present_checkpoint_metadata_keys(snap_metadata)});
    }
  }

  // 新完成项参与容量计算，但本轮不会成为删除候选。
  prune_old_synced_checkpoints(dir_root, already_complete, newly_complete);
}

// 按保留数量裁剪旧检查点元数据，快照内容仍保留。
void PeerReplayer::prune_old_synced_checkpoints(
    const std::string &dir_root,
    const std::vector<CompleteCheckpoint> &already_complete,
    size_t newly_complete) {
  auto keep_count = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_checkpoint_keep_count");

  // 合计两类完成项来判断是否超出配置。
  size_t total_complete = already_complete.size() + newly_complete;
  // 未超限或没有旧候选时直接结束。
  if (total_complete <= keep_count || already_complete.empty()) {
    dout(20) << ": nothing to prune, already_complete=" << already_complete.size()
             << " newly_complete=" << newly_complete
             << " keep_count=" << keep_count << dendl;
    return;
  }

  // 最多删除全部旧候选，即使新完成数量本身已超过限额。
  size_t to_remove = std::min(already_complete.size(),
                              total_complete - keep_count);
  dout(5) << ": pruning " << to_remove << " old COMPLETE checkpoint(s) under "
          << dir_root << " (already_complete=" << already_complete.size()
          << " newly_complete=" << newly_complete
          << " keep_count=" << keep_count << ")" << dendl;

  // 从编号最小的候选开始，失败不会扩大本轮尝试范围。
  for (size_t i = 0; i < to_remove; ++i) {
    const auto &candidate = already_complete[i];
    auto snap_path = snapshot_path(m_cct, dir_root, candidate.snap_name);
    // 仅传入扫描时已有的检查点键，底层最后删除状态键。
    int r = remove_checkpoint_metadata(m_local_mount, snap_path,
                                       candidate.metadata_keys);
    // 单项清理失败不阻止剩余候选。
    if (r < 0) {
      derr << ": failed to prune checkpoint for snap_id=" << candidate.snap_id
           << " snap_name=" << candidate.snap_name << " dir_root=" << dir_root
           << ": " << cpp_strerror(r) << dendl;
      continue;
    }
    dout(10) << ": pruned COMPLETE checkpoint snap_id=" << candidate.snap_id
             << " snap_name=" << candidate.snap_name << dendl;
  }
}

// 同步失败后尽力在源端保留原因，调用方仍返回原同步错误。
void PeerReplayer::checkpoint_sync_failed(const std::string &dir_root,
                                          uint64_t snap_id,
                                          const std::string &snap_name,
                                          int err) {
  dout(10) << ": dir_root=" << dir_root << " snap_id=" << snap_id
           << " snap_name=" << snap_name << " err=" << err
           << " (" << cpp_strerror(err) << ")" << dendl;

  // Read snapshot metadata
  auto snap_path = snapshot_path(m_cct, dir_root, snap_name);
  std::map<std::string, std::string> snap_metadata;
  // 按源快照名重读当前元数据，读取失败便放弃本次标记。
  int r = read_snap_metadata(m_local_mount, snap_path, &snap_metadata);
  if (r < 0) {
    derr << ": failed to read snap metadata for snap_name=" << snap_name
         << " dir_root=" << dir_root << ": " << cpp_strerror(r) << dendl;
    return;
  }

  // Check if this snapshot has a checkpoint
  // 没有检查点的普通快照无需留下失败记录。
  if (!has_checkpoint(snap_metadata)) {
    dout(10) << ": no checkpoint for snap_id=" << snap_id << dendl;
    return;
  }

  // Read checkpoint info
  // 解析已有状态以决定此次失败能否覆盖它。
  CheckpointInfo info = read_checkpoint_metadata(snap_id, snap_name, snap_metadata);

  // Only update if it's in CREATED or FAILED status (to update error message)
  // 只允许首次失败和重复失败，避免把已完成记录降级。
  if (info.status != CheckpointStatus::CREATED && info.status != CheckpointStatus::FAILED) {
    dout(10) << ": checkpoint not in CREATED or FAILED status, current status="
             << checkpoint_status_to_string(info.status) << dendl;
    return;
  }

  // Update status to FAILED with sync error message
  // 刷新失败时间并保存本次错误说明。
  info.status = CheckpointStatus::FAILED;
  info.updated_at = ceph_clock_now();
  info.error_msg = string("snapshot synchronization failed: ") + cpp_strerror(err);

  // 更新源端检查点失败只记日志，不发起嵌套重试。
  r = write_checkpoint_metadata(m_cct, m_local_mount, dir_root, snap_name, snap_metadata, info);
  if (r < 0) {
    derr << ": failed to mark checkpoint failed for snap_id=" << snap_id
         << " snap_name=" << snap_name << " dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return;
  }

  dout(10) << ": marked checkpoint failed for snap_id=" << snap_id
           << " snap_name=" << snap_name << dendl;
}

// 逐名删除源端已不存在的远端快照。
int PeerReplayer::propagate_snap_deletes(const std::string &dir_root,
                                         const std::set<std::string> &snaps) {
  dout(5) << ": dir_root=" << dir_root << ", deleted snapshots=" << snaps << dendl;

  for (auto &snap : snaps) {
    dout(20) << ": deleting dir_root=" << dir_root << ", snapshot=" << snap
             << dendl;
    // 用目标端现有名称删除，失败立即停止，前面的删除已生效。
    int r = ceph_rmsnap(m_remote_mount, dir_root.c_str(), snap.c_str());
    if (r < 0) {
      derr << ": failed to delete remote snap dir_root=" << dir_root
           << ", snapshot=" << snaps << ": " << cpp_strerror(r) << dendl;
      return r;
    }
    // 只为成功删除的快照累计次数并提交统计。
    inc_deleted_snap(dir_root);
    persist_dir_sync_stat(dir_root);
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snaps_deleted);
    }
  }

  return 0;
}

// 以源端当前名字替换同一主编号在远端的旧名。
int PeerReplayer::propagate_snap_renames(
    const std::string &dir_root,
    const std::set<std::pair<std::string,std::string>> &snaps) {
  dout(10) << ": dir_root=" << dir_root << ", renamed snapshots=" << snaps << dendl;

  // 每对名称先旧后新，两条路径都在远端快照目录下使用。
  for (auto &snapp : snaps) {
    auto from = snapshot_path(m_cct, dir_root, snapp.first);
    auto to = snapshot_path(m_cct, dir_root, snapp.second);
    dout(20) << ": renaming dir_root=" << dir_root << ", snapshot from="
             << from << ", to=" << to << dendl;
    // 重命名失败不撤销已完成的其他名称变更。
    int r = ceph_rename(m_remote_mount, from.c_str(), to.c_str());
    if (r < 0) {
      derr << ": failed to rename remote snap dir_root=" << dir_root
           << ", snapshot from =" << from << ", to=" << to << ": "
           << cpp_strerror(r) << dendl;
      return r;
    }
    // 每次改名成功后独立更新目录历史。
    inc_renamed_snap(dir_root);
    persist_dir_sync_stat(dir_root);
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snaps_renamed);
    }
  }

  return 0;
}

// 在递归进入子目录前建立远端路径并恢复目录属性。
int PeerReplayer::SyncMechanism::remote_mkdir(const std::string &epath, const struct ceph_statx &stx) {
  dout(10) << ": remote epath=" << epath << dendl;

  // 相对持锁的根创建目录，已存在时继续校正属性。
  int r = ceph_mkdirat(m_remote, m_fh->r_fd_dir_root, epath.c_str(), stx.stx_mode & ~S_IFDIR);
  if (r < 0 && r != -EEXIST) {
    derr << ": failed to create remote directory=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  // 不跟随末级符号链接，先设置属主和属组。
  r = ceph_chownat(m_remote, m_fh->r_fd_dir_root, epath.c_str(), stx.stx_uid, stx.stx_gid,
                   AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to chown remote directory=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  // 在改属主之后恢复权限，剔除文件类型位。
  r = ceph_chmodat(m_remote, m_fh->r_fd_dir_root, epath.c_str(), stx.stx_mode & ~S_IFMT,
                   AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to chmod remote directory=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  // 按访问、修改的顺序传入秒和纳秒，后续创建子项仍可能改变目录时间。
  struct timespec times[] = {{stx.stx_atime.tv_sec, stx.stx_atime.tv_nsec},
                             {stx.stx_mtime.tv_sec, stx.stx_mtime.tv_nsec}};
  r = ceph_utimensat(m_remote, m_fh->r_fd_dir_root, epath.c_str(), times, AT_SYMLINK_NOFOLLOW);
  // 任一属性操作失败均中断遍历，已创建的目录会留给重试。
  if (r < 0) {
    derr << ": failed to change [am]time on remote directory=" << epath << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

#define NR_IOVECS 8 // # iovecs
#define IOVEC_SIZE (8 * 1024 * 1024) // buffer size for each iovec
// 按回调给出的字节区间就地复制，零区间也要处理目标文件长度。
int PeerReplayer::copy_to_remote(const std::string &dir_root,  const std::string &epath,
                                 const struct ceph_statx &stx, const FHandles &fh,
                                 uint64_t num_blocks, struct cblock *b) {
  dout(10) << ": dir_root=" << dir_root << ", epath=" << epath << ", num_blocks="
           << num_blocks << dendl;
  int l_fd;
  int r_fd;
  void *ptr;
  struct iovec iov[NR_IOVECS];

  // 分开累计实际读写量和各自耗时，允许同一文件分批回调。
  uint64_t bytes_read = 0;
  uint64_t bytes_written = 0;
  sec_duration read_time{0};
  sec_duration write_time{0};
  uint64_t discovered_delta = 0;

  // 每次进入复制回调都计一次开始，尚未确认打开成功。
  inc_files_started(dir_root);
  // 从当前源快照打开文件，拒绝跟随末级符号链接。
  int r = ceph_openat(m_local_mount, fh.c_fd, epath.c_str(), O_RDONLY | O_NOFOLLOW, 0);
  if (r < 0) {
    derr << ": failed to open local file path=" << epath << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  l_fd = r;
  // 目标不存在则创建，打开时不截断以保留未变化的区间。
  r = ceph_openat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(),
                  O_CREAT | O_WRONLY | O_NOFOLLOW, stx.stx_mode);
  // 远端打开失败时只需回收已打开的源文件。
  if (r < 0) {
    derr << ": failed to create remote file path=" << epath << ": "
         << cpp_strerror(r) << dendl;
    goto close_local_fd;
  }

  r_fd = r;
  // 一次分配八个向量共 64 MiB 的缓冲区。
  ptr = malloc(NR_IOVECS * IOVEC_SIZE);
  // 分配失败仍须关闭两端文件。
  if (!ptr) {
    r = -ENOMEM;
    derr << ": failed to allocate memory" << dendl;
    goto close_remote_fd;
  }

  // 每轮取一个变化区间，偏移和长度均以字节计。
  while (num_blocks > 0) {
    auto offset = b->offset;
    auto len = b->len;
    discovered_delta += b->len;
    // 这里传入本批截至当前块的累计值，接收方还会执行累加。
    inc_delta_bytes(dir_root, discovered_delta);

    dout(10) << ": dir_root=" << dir_root << ", epath=" << epath << ", block: ["
             << offset << "~" << len << "]" << dendl;

    // 以区间右端作为继续读取的判断边界。
    auto end_offset = offset + len;
    dout(20) << ": start offset=" << offset << ", end offset=" << end_offset
             << dendl;
    while (offset < end_offset) {
      // 每次发起读前检查取消、停机和隔离，退出的是当前块的内层循环。
      if (should_backoff(dir_root, &r)) {
        dout(0) << ": backing off r=" << r << dendl;
        break;
      }

      // 每次仍按原块长度和缓冲容量取小值，末次请求可能越过本块右端。
      auto cut_off = len;
      if (cut_off > NR_IOVECS*IOVEC_SIZE) {
        cut_off = NR_IOVECS*IOVEC_SIZE;
      }

      // 向上取整得到向量个数，不足一个向量的尾部也要传输。
      int num_buffers = cut_off / IOVEC_SIZE;
      if (cut_off % IOVEC_SIZE) {
        ++num_buffers;
      }

      dout(20) << ": num_buffers=" << num_buffers << dendl;
      // 把连续缓冲区切成向量，最后一段只暴露本次请求所需长度。
      for (int i = 0; i < num_buffers; ++i) {
        iov[i].iov_base = (char *)ptr + IOVEC_SIZE*i;
        if (cut_off < IOVEC_SIZE) {
          ceph_assert(i+1 == num_buffers);
          iov[i].iov_len = cut_off;
        } else {
          iov[i].iov_len = IOVEC_SIZE;
          cut_off -= IOVEC_SIZE;
        }
      }

      auto rs = clock::now();
      // 从快照指定偏移读取，单独统计读调用耗时。
      r = ceph_preadv(m_local_mount, l_fd, iov, num_buffers, offset);
      auto re = clock::now();
      read_time += sec_duration(re - rs);
      // 读失败先跳出本块，外层仍会推进块指针。
      if (r < 0) {
        derr << ": failed to read local file path=" << epath << ": "
             << cpp_strerror(r) << dendl;
        break;
      }
      bytes_read += r;
      dout(10) << ": read: " << r << " bytes" << dendl;
      // 零字节表示此处已无可复制内容，避免原地重复读。
      if (r == 0) {
        break;
      }

      // 按实读长度重算写向量，短读时不能把尾部旧数据写出去。
      int iovs = (int)(r / IOVEC_SIZE);
      int t = r % IOVEC_SIZE;
      if (t) {
        iov[iovs].iov_len = t;
        ++iovs;
      }

      dout(10) << ": writing to offset: " << offset << dendl;
      auto ws = clock::now();
      // 在相同字节偏移写远端，保留区间之前的数据。
      r = ceph_pwritev(m_remote_mount, r_fd, iov, iovs, offset);
      auto we = clock::now();
      write_time += sec_duration(we - ws);
      // 写错误结束当前块的内层循环。
      if (r < 0) {
        derr << ": failed to write remote file path=" << epath << ": "
             << cpp_strerror(r) << dendl;
        break;
      }
      bytes_written += r;
      // 实际传输进度按写接口返回的字节数累计。
      inc_actual_sync_bytes(dir_root, r);

      // 仅前进已写入的长度，短写后从新偏移重新读。
      offset += r;
    }

    // 即使内层提前退出也会换到下一块，后续操作可能改写返回值。
    --num_blocks;
    ++b;
  }

  //io accounting for metrics
  // 统一上报本批实际读写量和以秒计的调用耗时。
  add_io(dir_root, bytes_read, bytes_written, read_time.count(), write_time.count());

  // 块计数耗尽且当前结果非负时按源长度截断，也覆盖仅长度变化的情况。
  if (num_blocks == 0 && r >= 0) { // handle blocklist case
    dout(20) << ": truncating epath=" << epath << " to " << stx.stx_size << " bytes"
             << dendl;
    r = ceph_ftruncate(m_remote_mount, r_fd, stx.stx_size);
    // 截断失败仍走缓冲区和文件回收路径。
    if (r < 0) {
      derr << ": failed to truncate remote file path=" << epath << ": "
           << cpp_strerror(r) << dendl;
      goto freeptr;
    }
  }

freeptr:
  // 仅在已成功分配缓冲区的路径释放它。
  free(ptr);

close_remote_fd:
  // 远端关闭失败直接返回参数错误，不再进入下方源端关闭路径。
  if (ceph_close(m_remote_mount, r_fd) < 0) {
    derr << ": failed to close remote fd path=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return -EINVAL;
  }

close_local_fd:
  // 源端关闭错误也会替代先前的复制结果。
  if (ceph_close(m_local_mount, l_fd) < 0) {
    derr << ": failed to close local fd path=" << epath << ": " << cpp_strerror(r)
         << dendl;
    return -EINVAL;
  }

  dout(20) << ": dir_root=" << dir_root << ", epath=" << epath << " error=" << r << " synced" << dendl;

  return r == 0 ? 0 : r;
}

// 按内容和属性两个独立判断更新非目录项。
int PeerReplayer::remote_file_op(std::shared_ptr<SyncMechanism>& syncm, const std::string &dir_root,
                                 const std::string &epath, const struct ceph_statx &stx,
                                 bool sync_check, const FHandles &fh, bool need_data_sync, bool need_attr_sync) {
  dout(10) << ": dir_root=" << dir_root << ", epath=" << epath << ", need_data_sync=" << need_data_sync
           << ", need_attr_sync=" << need_attr_sync << dendl;

  int r;
  // 仅属性变化时可绕过块发现和数据复制。
  if (need_data_sync) {
    if (S_ISREG(stx.stx_mode)) {
      // 普通文件由所选策略给出整文件区间或分批差异块。
      r = syncm->get_changed_blocks(epath, stx, sync_check,
                                    [this, &dir_root, &epath, &stx, &fh](uint64_t num_blocks, struct cblock *b) {
                                      // 回调同步消费借用的块数组，错误交回块枚举器。
                                      int ret = copy_to_remote(dir_root, epath, stx, fh, num_blocks, b);
                                      if (ret < 0) {
                                        derr << ": failed to copy path=" << epath << ": " << ret << dendl;
                                      }
                                      return ret;
                                    });
      // 内容复制失败时跳过后续属性更新。
      if (r < 0) {
        return r;
      }
      if (m_perf_counters) {
        m_perf_counters->inc(l_cephfs_mirror_peer_replayer_sync_bytes, stx.stx_size);
      }
      // 逻辑同步量按完整文件长度计算，与实际写入量分开。
      inc_sync_bytes(dir_root, stx.stx_size);
    } else if (S_ISLNK(stx.stx_mode)) {
      // free the remote link before relinking
      // 链接通过删除后重建来更新，旧链接不存在也可继续。
      r = ceph_unlinkat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), 0);
      if (r < 0 && r != -ENOENT) {
        derr << ": failed to remove remote symlink=" << epath << dendl;
        return r;
      }
      char *target = (char *)alloca(stx.stx_size+1);
      // 读取链接文本本身，不打开它指向的文件。
      r = ceph_readlinkat(m_local_mount, fh.c_fd, epath.c_str(), target, stx.stx_size);
      if (r < 0) {
        derr << ": failed to readlink local path=" << epath << ": " << cpp_strerror(r)
             << dendl;
        return r;
      }

      // 为按长度返回的目标文本补终止符再创建远端链接。
      target[stx.stx_size] = '\0';
      r = ceph_symlinkat(m_remote_mount, target, fh.r_fd_dir_root, epath.c_str());
      // 这里比较的是正错误常量，负的同名冲突仍会进入错误分支。
      if (r < 0 && r != EEXIST) {
        derr << ": failed to symlink remote path=" << epath << " to target=" << target
             << ": " << cpp_strerror(r) << dendl;
        return r;
      }
    } else {
      dout(5) << ": skipping entry=" << epath << ": unsupported mode=" << stx.stx_mode
              << dendl;
      // 需要复制内容的其他特殊文件直接跳过，不累计完成数。
      return 0;
    }
  }

  // 属性同步可独立于数据复制执行。
  if (need_attr_sync) {
    // 在远端路径上恢复属主和属组，避免修改链接目标。
    r = ceph_chownat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), stx.stx_uid, stx.stx_gid,
                     AT_SYMLINK_NOFOLLOW);
    if (r < 0) {
      derr << ": failed to chown remote directory=" << epath << ": " << cpp_strerror(r)
           << dendl;
      return r;
    }

    // 再写入去掉文件类型位的权限模式。
    r = ceph_chmodat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), stx.stx_mode & ~S_IFMT,
                     AT_SYMLINK_NOFOLLOW);
    if (r < 0) {
      derr << ": failed to chmod remote directory=" << epath << ": " << cpp_strerror(r)
           << dendl;
      return r;
    }

    struct timespec times[] = {{stx.stx_atime.tv_sec, stx.stx_atime.tv_nsec},
                               {stx.stx_mtime.tv_sec, stx.stx_mtime.tv_nsec}};
    // 最后恢复访问和修改时间，避免先前写操作覆盖时间戳。
    r = ceph_utimensat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), times, AT_SYMLINK_NOFOLLOW);
    if (r < 0) {
      derr << ": failed to change [am]time on remote directory=" << epath << ": "
           << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 所需操作均成功后才累计本项，纯属性更新也计入。
  inc_sync_files(dir_root);
  return 0;
}

// 用显式栈后序删除目标子树，先移除子项再移除空目录。
int PeerReplayer::cleanup_remote_dir(const std::string &dir_root,
                                     const std::string &epath, const FHandles &fh) {
  dout(20) << ": dir_root=" << dir_root << ", epath=" << epath
           << dendl;

  struct ceph_statx tstx;
  // 相对远端根读取待清理对象类型，避免跟随符号链接。
  int r = ceph_statxat(m_remote_mount, fh.r_fd_dir_root, epath.c_str(), &tstx,
                       CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                       CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                       AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to stat remote directory=" << epath << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  ceph_dir_result *tdirp;
  // 打开待删目录流，失败时还没有栈内资源需要释放。
  r = opendirat(m_remote_mount, fh.r_fd_dir_root, epath, AT_SYMLINK_NOFOLLOW,
                &tdirp);
  if (r < 0) {
    derr << ": failed to open remote directory=" << epath << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }

  std::stack<SyncEntry> rm_stack;
  // 根目录作为首个栈帧，父目录游标在深入子树时保留。
  rm_stack.emplace(SyncEntry(epath, tdirp, tstx));
  while (!rm_stack.empty()) {
    // 每次处理栈顶前检查退避，中断后统一关闭残留目录流。
    if (should_backoff(dir_root, &r)) {
      dout(0) << ": backing off r=" << r << dendl;
      break;
    }

    dout(20) << ": " << rm_stack.size() << " entries in stack" << dendl;
    std::string e_name;
    auto &entry = rm_stack.top();
    dout(20) << ": top of stack path=" << entry.epath << dendl;
    // 目录帧要先取下一个孩子，非目录帧可直接删除。
    if (entry.is_directory()) {
      struct ceph_statx stx;
      struct dirent de;
      while (true) {
        // 同时读取名称和类型，决定是否需要再打开子目录。
        r = ceph_readdirplus_r(m_remote_mount, entry.dirp, &de, &stx,
                               CEPH_STATX_MODE, AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW, NULL);
        if (r < 0) {
          derr << ": failed to read remote directory=" << entry.epath << dendl;
          break;
        }
        // 读到末尾后才尝试移除当前目录。
        if (r == 0) {
          break;
        }

        auto d_name = std::string(de.d_name);
        // 跳过点目录，避免重新进入自身或越过清理根。
        if (d_name != "." && d_name != "..") {
          e_name = d_name;
          break;
        }
      }

      if (r == 0) {
        // 以删除目录标志移除已遍历完的路径。
        r = ceph_unlinkat(m_remote_mount, fh.r_fd_dir_root, entry.epath.c_str(), AT_REMOVEDIR);
        // 删除失败保留当前帧，交给末尾的清理循环关闭。
        if (r < 0) {
          derr << ": failed to remove remote directory=" << entry.epath << ": "
               << cpp_strerror(r) << dendl;
          break;
        }

        dout(10) << ": done for remote directory=" << entry.epath << dendl;
        // 删除成功后关闭游标并退回父目录。
        if (ceph_closedir(m_remote_mount, entry.dirp) < 0) {
          derr << ": failed to close remote directory=" << entry.epath << dendl;
        }
        rm_stack.pop();
        continue;
      }
      // 读取出错不能视为目录已空。
      if (r < 0) {
        break;
      }

      auto epath = entry_path(entry.epath, e_name);
      // 子目录需要独立游标，打开失败则停止向下遍历。
      if (S_ISDIR(stx.stx_mode)) {
        ceph_dir_result *dirp;
        r = opendirat(m_remote_mount, fh.r_fd_dir_root, epath, AT_SYMLINK_NOFOLLOW,
                      &dirp);
        if (r < 0) {
          derr << ": failed to open remote directory=" << epath << ": "
               << cpp_strerror(r) << dendl;
          break;
        }
        // 先处理新压入的子目录，父目录暂不弹出。
        rm_stack.emplace(SyncEntry(epath, dirp, stx));
      } else {
        // 叶子只需保存相对路径和类型。
        rm_stack.emplace(SyncEntry(epath, stx));
      }
    } else {
      // 非目录项按名称解除链接，不递归到链接目标。
      r = ceph_unlinkat(m_remote_mount, fh.r_fd_dir_root, entry.epath.c_str(), 0);
      if (r < 0) {
        derr << ": failed to remove remote directory=" << entry.epath << ": "
             << cpp_strerror(r) << dendl;
        break;
      }
      dout(10) << ": done for remote file=" << entry.epath << dendl;
      // 成功移除叶子后继续读取父目录。
      rm_stack.pop();
    }
  }

  // 失败或退避时只释放剩余目录流，不继续删除也不回滚。
  while (!rm_stack.empty()) {
    auto &entry = rm_stack.top();
    if (entry.is_directory()) {
      dout(20) << ": closing remote directory=" << entry.epath << dendl;
      if (ceph_closedir(m_remote_mount, entry.dirp) < 0) {
        derr << ": failed to close remote directory=" << entry.epath << dendl;
      }
    }

    rm_stack.pop();
  }

  // 返回触发退出的结果，关闭错误只记录。
  return r;
}

// 对比当前源项和所选基线，分别决定是否复制内容和恢复属性。
int PeerReplayer::should_sync_entry(const std::string &epath, const struct ceph_statx &cstx,
                                    const FHandles &fh, bool *need_data_sync, bool *need_attr_sync) {
  dout(10) << ": epath=" << epath << dendl;

  // 默认两项都跳过，只有发现缺失或差异时才请求更新。
  *need_data_sync = false;
  *need_attr_sync = false;
  struct ceph_statx pstx;
  // 比较对象可能来自前一份本地快照，也可能来自远端工作目录。
  int r = ceph_statxat(fh.p_mnt, fh.p_fd, epath.c_str(), &pstx,
                       CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                       CEPH_STATX_SIZE | CEPH_STATX_CTIME | CEPH_STATX_MTIME,
                       AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
  // 仅路径缺失或中间分量不是目录可按无基线处理。
  if (r < 0 && r != -ENOENT && r != -ENOTDIR) {
    derr << ": failed to stat prev entry= " << epath << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  // 无可比较对象时同时建立内容和属性。
  if (r < 0) {
    // inode does not exist in prev snapshot or file type has changed
    // (file was S_IFREG earlier, S_IFDIR now).
    dout(5) << ": entry=" << epath << ", r=" << r << dendl;
    *need_data_sync = true;
    *need_attr_sync = true;
    return 0;
  }

  dout(10) << ": local cur statx: mode=" << cstx.stx_mode << ", uid=" << cstx.stx_uid
           << ", gid=" << cstx.stx_gid << ", size=" << cstx.stx_size << ", ctime="
           << cstx.stx_ctime << ", mtime=" << cstx.stx_mtime << dendl;
  dout(10) << ": local prev statx: mode=" << pstx.stx_mode << ", uid=" << pstx.stx_uid
           << ", gid=" << pstx.stx_gid << ", size=" << pstx.stx_size << ", ctime="
           << pstx.stx_ctime << ", mtime=" << pstx.stx_mtime << dendl;
  // 文件类型变化时旧对象不能作为同类内容复用。
  if ((cstx.stx_mode & S_IFMT) != (pstx.stx_mode & S_IFMT)) {
    dout(5) << ": entry=" << epath << " has mode mismatch" << dendl;
    *need_data_sync = true;
    *need_attr_sync = true;
  } else {
    // 同类型按长度或修改时间判断内容，按状态变更时间判断属性。
    *need_data_sync = (cstx.stx_size != pstx.stx_size) || (cstx.stx_mtime != pstx.stx_mtime);
    *need_attr_sync = (cstx.stx_ctime != pstx.stx_ctime);
  }

  return 0;
}

// 遍历比较侧已有项，移除当前源快照中消失或改变类型的远端路径。
int PeerReplayer::propagate_deleted_entries(const std::string &dir_root,
                                            const std::string &epath, const FHandles &fh) {
  dout(10) << ": dir_root=" << dir_root << ", epath=" << epath << dendl;

  ceph_dir_result *dirp;
  // 以比较侧自己的挂载和描述符打开相对目录。
  int r = opendirat(fh.p_mnt, fh.p_fd, epath, AT_SYMLINK_NOFOLLOW, &dirp);
  if (r < 0) {
    // 符号链接循环和非目录都没有可在此层枚举的子项。
    if (r == -ELOOP) {
      dout(5) << ": epath=" << epath << " is a symbolic link -- mode sync"
              << " done when traversing parent" << dendl;
      return 0;
    }
    if (r == -ENOTDIR) {
      dout(5) << ": epath=" << epath << " is not a directory -- mode sync"
              << " done when traversing parent" << dendl;
      return 0;
    }
    // 目录本身不存在时向上传递缺失码，由遍历器决定是否忽略。
    if (r == -ENOENT) {
      dout(5) << ": epath=" << epath << " missing in previous-snap/remote dir-root"
              << dendl;
    }
    return r;
  }

  struct dirent *dire = (struct dirent *)alloca(512 * sizeof(struct dirent));
  while (true) {
    // 每批开始前重新检查目录是否已撤销。
    if (should_backoff(dir_root, &r)) {
      dout(0) << ": backing off r=" << r << dendl;
      break;
    }

    // 接口最后一个参数是缓冲区字节数，返回长度也以字节计。
    int len = ceph_getdents(fh.p_mnt, dirp, (char *)dire, 512);
    if (len < 0) {
      derr << ": failed to read directory entries: " << cpp_strerror(len) << dendl;
      r = len;
      // flip errno to signal that we got an err (possible the
      // snapshot getting deleted in midst).
      // 枚举途中目录消失需报告异常，避免上层当成初始缺失忽略。
      if (r == -ENOENT) {
        r = -EINVAL;
      }
      break;
    }
    // 返回零表示目录已读完。
    if (len == 0) {
      dout(10) << ": reached EOD" << dendl;
      break;
    }
    // 将本批字节数换算成完整目录项数。
    int nr = len / sizeof(struct dirent);
    for (int i = 0; i < nr; ++i) {
      // 处理同批下一项前也允许响应取消。
      if (should_backoff(dir_root, &r)) {
        dout(0) << ": backing off r=" << r << dendl;
        break;
      }
      std::string d_name = std::string(dire[i].d_name);
      // 点目录不参与两端差异判断。
      if (d_name == "." || d_name == "..") {
        continue;
      }

      struct ceph_statx pstx;
      auto dpath = entry_path(epath, d_name);
      // 先确认比较侧对象类型，以便选择远端删除方式。
      r = ceph_statxat(fh.p_mnt, fh.p_fd, dpath.c_str(), &pstx,
                       CEPH_STATX_MODE, AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
      if (r < 0) {
        derr << ": failed to stat (prev) directory=" << dpath << ": "
             << cpp_strerror(r) << dendl;
        // flip errno to signal that we got an err (possible the
        // snapshot getting deleted in midst).
        // 已枚举的项又消失时改报参数错误，区别于无目录可扫。
        if (r == -ENOENT) {
          r = -EINVAL;
        }
        return r;
      }

      struct ceph_statx cstx;
      // 源端查询出错时仅允许路径缺失，查询成功还要核对类型。
      r = ceph_statxat(m_local_mount, fh.c_fd, dpath.c_str(), &cstx,
                       CEPH_STATX_MODE, AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
      if (r < 0 && r != -ENOENT) {
        derr << ": failed to stat local (cur) directory=" << dpath << ": "
             << cpp_strerror(r) << dendl;
        return r;
      }

      // 默认清除，当前项存在且同类型才允许保留。
      bool purge_remote = true;
      if (r == 0) {
        // directory entry present in both snapshots -- check inode
        // type
        // 同类型的内容和属性差异由后续文件比较处理。
        if ((pstx.stx_mode & S_IFMT) == (cstx.stx_mode & S_IFMT)) {
          dout(5) << ": mode matches for entry=" << d_name << dendl;
          purge_remote = false;
        } else {
          dout(5) << ": mode mismatch for entry=" << d_name << dendl;
        }
      } else {
        dout(5) << ": entry=" << d_name << " missing in current snapshot" << dendl;
      }

      if (purge_remote) {
        dout(5) << ": purging remote entry=" << dpath << dendl;
        // 旧目录需先清空后代，叶子直接解除链接。
        if (S_ISDIR(pstx.stx_mode)) {
          r = cleanup_remote_dir(dir_root, dpath, fh);
        } else {
          r = ceph_unlinkat(m_remote_mount, fh.r_fd_dir_root, dpath.c_str(), 0);
        }

        // 重试时目标可能已经删除，缺失无需再次报错。
        if (r < 0 && r != -ENOENT) {
          derr << ": failed to cleanup remote entry=" << d_name << ": "
               << cpp_strerror(r) << dendl;
          return r;
        }
      }
    }
  }

  // 正常结束或跳出循环才在此关流，循环内直接返回的错误路径会绕过这里。
  ceph_closedir(fh.p_mnt, dirp);
  return r;
}

// 打开只读目录，传入预期编号时还要核对快照身份。
int PeerReplayer::open_dir(MountRef mnt, const std::string &dir_path,
                           boost::optional<uint64_t> snap_id) {
  dout(20) << ": dir_path=" << dir_path << dendl;
  if (snap_id) {
    dout(20) << ": expected snapshot id=" << *snap_id << dendl;
  }

  // 限定目标为目录，打开错误沿用客户端返回码。
  int fd = ceph_open(mnt, dir_path.c_str(), O_DIRECTORY | O_RDONLY, 0);
  if (fd < 0) {
    derr << ": cannot open dir_path=" << dir_path << ": " << cpp_strerror(fd)
         << dendl;
    return fd;
  }

  // 远端工作目录没有需要验证的快照编号。
  if (!snap_id) {
    return fd;
  }

  snap_info info;
  // 按路径重新获取编号，检查枚举后同名快照是否被替换。
  int r = ceph_get_snap_info(mnt, dir_path.c_str(), &info);
  // 查询失败时回收刚打开的描述符。
  if (r < 0) {
    derr << ": failed to fetch snap_info for path=" << dir_path
         << ": " << cpp_strerror(r) << dendl;
    ceph_close(mnt, fd);
    return r;
  }

  // 编号不符就拒绝该路径，调用方只对前序缺失降级，不对编号冲突降级。
  if (info.id != *snap_id) {
    dout(5) << ": got mismatching snapshot id for path=" << dir_path << " (" << info.id
            << " vs " << *snap_id << ") -- possible recreate" << dendl;
    ceph_close(mnt, fd);
    return -EINVAL;
  }

  return fd;
}

// 为当前线程准备源快照、比较基线和借用的远端持锁根。
int PeerReplayer::pre_sync_check_and_open_handles(
    const std::string &dir_root,
    const Snapshot &current, boost::optional<Snapshot> prev,
    FHandles *fh) {
  dout(20) << ": dir_root=" << dir_root << ", current=" << current << dendl;
  if (prev) {
    dout(20) << ": prev=" << prev << dendl;
  }

  // 当前快照必须按名称打开并通过编号校验。
  auto cur_snap_path = snapshot_path(m_cct, dir_root, current.first);
  auto fd = open_dir(m_local_mount, cur_snap_path, current.second);
  if (fd < 0) {
    return fd;
  }

  // current snapshot file descriptor
  // 保存本线程的源描述符，后续基线打开失败时需关闭它。
  fh->c_fd = fd;

  MountRef mnt;
  // 有前一快照时优先在本地做差异比较。
  if (prev) {
    mnt = m_local_mount;
    auto prev_snap_path = snapshot_path(m_cct, dir_root, (*prev).first);
    // 旧名称也要核对主编号，不能只凭路径复用。
    fd = open_dir(mnt, prev_snap_path, (*prev).second);
  } else {
    mnt = m_remote_mount;
    // 无前序快照时直接以远端可写目录的现状作比较。
    fd = open_dir(mnt, dir_root, boost::none);
  }

  if (fd < 0) {
    // 仅本地前序路径不存在允许降级，编号冲突等错误仍向上传播。
    if (!prev || fd != -ENOENT) {
      ceph_close(m_local_mount, fh->c_fd);
      return fd;
    }

    // ENOENT of previous snap
    dout(5) << ": previous snapshot=" << *prev << " missing" << dendl;
    // 前序快照可能已被删除，改在远端工作目录上逐项比较。
    mnt = m_remote_mount;
    fd = open_dir(mnt, dir_root, boost::none);
    // 备用路径也失败时回收当前快照描述符。
    if (fd < 0) {
      ceph_close(m_local_mount, fh->c_fd);
      return fd;
    }
  }

  // "previous" snapshot or dir_root file descriptor
  // 将比较描述符和所属挂载成对保存，供查询和关闭使用。
  fh->p_fd = fd;
  fh->p_mnt = mnt;

  {
    // 锁内读取注册项，远端根的所有权仍由目录扫描线程持有。
    std::scoped_lock locker(m_lock);
    auto it = m_registered.find(dir_root);
    // 此处要求目录尚未注销，工作线程不自行重新加远端锁。
    ceph_assert(it != m_registered.end());
    fh->r_fd_dir_root = it->second.fd;
  }

  dout(5) << ": using " << ((fh->p_mnt == m_local_mount) ? "local (previous) snapshot" : "remote dir_root")
          << " for incremental transfer" << dendl;
  return 0;
}

// sync the mode of the remote dir_root with that of the local dir_root
// 同步快照前先把源工作目录的权限模式应用到远端根。
int PeerReplayer::sync_perms(const std::string& path) {
  int r = 0;
  struct ceph_statx tstx;

  // 仅请求模式字段，不跟随末级符号链接。
  r = ceph_statx(m_local_mount, path.c_str(), &tstx, CEPH_STATX_MODE,
		 AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to fetch stat for local path=" << path << ": "
	 << cpp_strerror(r) << dendl;
    return r;
  }
  // 修改失败由扫描循环计入目录连续失败次数。
  r = ceph_chmod(m_remote_mount, path.c_str(), tstx.stx_mode);
  if (r < 0) {
    derr << ": failed to set mode for remote path=" << path << ": "
	 << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

// 固定本次快照身份和挂载，遍历所用句柄由调用栈借出。
PeerReplayer::SyncMechanism::SyncMechanism(PeerReplayer& peer_replayer, std::string_view dir_root,
                                           MountRef local, MountRef remote, FHandles *fh,
                                           const Peer &peer, const Snapshot &current,
                                           boost::optional<Snapshot> prev)
    : m_peer_replayer(peer_replayer),
      m_dir_root(dir_root),
      m_local(local),
      m_remote(remote),
      m_fh(fh),
      m_peer(peer),
      m_current(current),
      m_prev(prev),
      // 每个快照独立保护自己的文件队列和完成条件。
      sdq_lock(ceph::make_mutex("cephfs::mirror::PeerReplayer::SyncMechanism" + stringify(peer.uuid))) {
  }

// 派生策略在结束遍历时处理游标，基类析构没有额外关闭动作。
PeerReplayer::SyncMechanism::~SyncMechanism() {
}

// 扫描线程把非目录项移交给同一快照的数据线程。
void PeerReplayer::SyncMechanism::push_dataq_entry(SyncEntry e) {
  dout(10) << ": snapshot data replayer dataq pushed" << " syncm=" << this
	   << " epath=" << e.epath << dendl;
  // 移动条目前保存逻辑长度，出锁后用于累计发现量。
  const uint64_t entry_bytes = e.stx.stx_size;
  // 队列锁使首项计时、入队和消费者取项互斥。
  std::unique_lock lock(sdq_lock);
  // 只在第一次投递时开始测量等待时间。
  if (!m_first_dataq_push_time) {
    m_first_dataq_push_time = clock::now();
    m_peer_replayer.set_datasync_queue_wait_start_time(std::string(m_dir_root),
                                                       *m_first_dataq_push_time);
  }
  // 先移入队列再唤醒等待文件的线程。
  m_sync_dataq.push(std::move(e));
  sdq_cv.notify_all();
  // 释放队列锁后再更新目录总量，消费者此时可能已取走条目。
  lock.unlock();
  m_peer_replayer.inc_total_bytes_files(std::string(m_dir_root), entry_bytes);
}

// 在本快照等待可用文件，返回假时调用方仍需执行批次收尾。
bool PeerReplayer::SyncMechanism::pop_dataq_entry(SyncEntry &out_entry) {
  // 先取全局队列锁再取本任务锁，条件等待只释放后者。
  std::unique_lock smq_lock(m_peer_replayer.get_smq_lock());
  std::unique_lock lock(sdq_lock);
  dout(20) << ": snapshot data replayer waiting on m_sync_dataq, syncm=" << this << dendl;
  while (true) {
    // 最多等待两秒就复查退避，即使没有收到队列通知。
    bool ready = sdq_cv.wait_for(lock, 2s, [this] {
      return m_peer_replayer.is_stopping() ||
             !m_sync_dataq.empty() ||
             m_crawl_finished ||
             m_datasync_error ||
             m_crawl_error;
    });

    // check for shutdown/blocklist/cancel
    int r = 0;
    // 拿到文件前优先检查隔离、停机和目录取消。
    if (m_peer_replayer.should_backoff(m_dir_root, &r)) {
      dout(0) << ": backing off, shutdown/blocklist/cancel  r=" << r << dendl;
      // 单目录取消只给当前快照记错。
      if (r == -ECANCELED) {
        set_datasync_error_unlocked(r);
        dout(5) << ": snapshot data replayer, mirroring cancelled for syncm=" << this << dendl;
      } else { //shutdown/blocklist
        // 除全局锁外这里只持当前任务锁，批量退避却要求持有队列中每个任务的锁。
        m_peer_replayer.mark_all_syncms_to_backoff_unlocked(r);
      }
      return false;
    }
    // predicate true
    // 超时且无需退避时继续等，谓词满足才检查队列。
    if (ready)
      break;
    // otherwise timeout occured, nothing to do - loop again
  }
  dout(20) << ": snapshot data replayer woke up to process m_syncm_dataq, syncm=" << this
           << " crawl_finished=" << m_crawl_finished << dendl;
  // 任一阶段出错就停止领取积压文件。
  if (m_datasync_error || m_crawl_error) {
     dout(20) << ": snapshot data replayer, datasync_error="<< m_datasync_error
              << " crawl_error=" << m_crawl_error << " syncm=" << this << dendl;
     return false;
  }
  // 只有扫描已结束且队列空才能按正常耗尽返回。
  if (m_sync_dataq.empty() && m_crawl_finished) {
    dout(20) << ": snapshot data replayer - finished processing syncm=" << this
             << " Proceed with next syncm job " << dendl;
    return false; // no more work
  }

  // 首个消费者在锁内确定首次入队到首次取出的秒数。
  if (!m_datasync_queue_wait_reported && m_first_dataq_push_time) {
    sec_duration dq_wait{0};
    dq_wait = sec_duration(clock::now() - *m_first_dataq_push_time);
    m_peer_replayer.set_datasync_queue_wait_duration(std::string(m_dir_root), dq_wait.count());
    m_datasync_queue_wait_reported = true;
  }
  // 将队首所有权交给调用线程，其他消费者不能重复取走。
  out_entry = std::move(m_sync_dataq.front());
  m_sync_dataq.pop();
  dout(10) << ": snapshot data replayer dataq popped" << " syncm=" << this
	   << " epath=" << out_entry.epath << dendl;
  return true;
}

// 在全局调度锁内检查此快照是否值得再分配一个工作线程。
bool PeerReplayer::SyncMechanism::has_pending_work() const {
  // 用单任务锁一起读取队列、生产状态和已分配线程数。
  std::unique_lock lock(sdq_lock);
  const bool job_done =
    m_sync_dataq.empty() && m_crawl_finished;

  /* On crawl error or crawl finished (job_don), return true even if the queue is empty to
   *   - Dequeue the syncm object
   *   - Notify the crawler as it waits after the error for pending jobs to finish.
   */
  // 扫描失败或生产耗尽时仍需要一个线程完成出队通知。
  if (m_crawl_error || job_done) {
    // If m_in_flight > 0, those threads will take care of dequeue/notify, you just consume next job
    // 已有在途线程可以负责收尾时不再分派。
    if (m_in_flight > 0)
      return false;
    else
      return true;
  }

  // No more work if datasync failed. Since datasync error is set by datasync thread, dequeue
  // and notify will be taken care by it.
  // 数据阶段报错后不再为普通复制追加线程。
  if (m_datasync_error)
    return false;

  // Distribute threads fairly if enabled
  // 开启分摊时按全部排队快照数计算每个任务的上限。
  if (m_peer_replayer.get_distribute_datasync_threads()) {
    int total_threads = m_peer_replayer.m_data_replayers.size();
    int snapshots_queued = m_peer_replayer.get_num_queued_snapshots_unlocked();
    //Cieling division to avoid unused remainder threads and zero allocation
    // 线程数除以快照数向上取整，达到份额后让其他任务先选。
    int fair_share = (total_threads + snapshots_queued - 1) / snapshots_queued;
    if (m_in_flight >= fair_share)
      return false;
  }
  // 扫描未结束时即使暂时没有文件也可分配等待者。
  return true;
}

// 发布生产结束和错误状态，通知等待者不再有新文件。
void PeerReplayer::SyncMechanism::mark_crawl_finished(int ret, double crawl_duration_secs) {
  {
    // 在同一把队列锁内发布两个标记，避免把扫描失败误判为正常结束。
    std::unique_lock lock(sdq_lock);
    m_crawl_finished = true;
    if (ret < 0)
      m_crawl_error = true;
    // 唤醒所有等待文件的消费者，使其检查终止条件。
    sdq_cv.notify_all();
  }
  // for crawl-state metrics
  // 放开队列锁后另行记录目录扫描耗时。
  m_peer_replayer.set_crawl_finished(m_dir_root, true, crawl_duration_secs);
}

// Returns false if there is any error during data sync
// 等待数据阶段通知或错误，返回真表示数据同步失败。
bool PeerReplayer::SyncMechanism::wait_for_sync() {
  std::unique_lock lock(sdq_lock);
  dout(20) << ": Waiting for data sync to be done to take snapshot - dir_root=" << m_dir_root
           << " current=" << m_current << " prev=" << (m_prev ? stringify(m_prev) : "")
	   << " syncm=" << this << dendl;
  // 谓词也接受已记录的数据错误，不能据此推断所有在途线程都已退出。
  sdq_cv.wait(lock, [this]{return m_sync_done || m_datasync_error;});
  dout(20) << ": Woke up to take snapshot - dir_root=" << m_dir_root
           << " current=" << m_current << " prev=" << (m_prev ? stringify(m_prev) : "")
	   << " syncm=" << this << dendl;
  // 消费完成标记，保留错误状态供调用者提取错误码。
  m_sync_done = false;
  return m_datasync_error;
}

// 默认策略将整个文件表示为一个连续字节区间。
int PeerReplayer::SyncMechanism::get_changed_blocks(const std::string &epath,
                                                    const struct ceph_statx &stx, bool sync_check,
                                                    const std::function<int (uint64_t, struct cblock *)> &callback) {
  dout(20) << ": epath=" << epath << dendl;

  struct cblock b;
  // extent covers the whole file
  // 从偏移零覆盖快照文件长度，空文件也会调用复制逻辑。
  b.offset = 0;
  b.len = stx.stx_size;

  struct ceph_file_blockdiff_changedblocks block;
  block.num_blocks = 1;
  block.b = &b;

  // 回调在栈上块描述失效前同步执行，并把结果传回上层。
  return callback(block.num_blocks, block.b);
}

// 增量策略共用基类任务状态，需要可用的本地前序快照。
PeerReplayer::SnapDiffSync::SnapDiffSync(PeerReplayer& peer_replayer, std::string_view dir_root,
                                         MountRef local, MountRef remote, FHandles *fh,
                                         const Peer &peer, const Snapshot &current,
                                         boost::optional<Snapshot> prev)
  : SyncMechanism(peer_replayer, dir_root, local, remote, fh, peer, current, prev) {
}

// 目录资源由正常出栈或结束遍历的路径处理。
PeerReplayer::SnapDiffSync::~SnapDiffSync() {
}

// 在两个本地快照的根目录间建立差异游标。
int PeerReplayer::SnapDiffSync::init_sync() {
  struct ceph_statx tstx;
  // 先读取当前根的类型和属性，供栈顶目录项使用。
  int r = ceph_fstatx(m_local, m_fh->c_fd, &tstx,
                      CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                      CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                      AT_SYMLINK_NOFOLLOW);
  // 根属性不可用时不创建差异流。
  if (r < 0) {
    derr << ": failed to stat snap=" << m_current.first << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  dout(20) << ": open_snapdiff for dir_root=" << m_dir_root << ", path=., prev="
           << (*m_prev).first << ", current=" << m_current.first << dendl;

  ceph_snapdiff_info info;
  // 按前序到当前的顺序打开，后续用返回项所属编号区分删除。
  r = ceph_open_snapdiff(m_local, m_dir_root.c_str(), ".",
                         stringify((*m_prev).first).c_str(), stringify(m_current.first).c_str(), &info);
  // 打开失败时尚未发布任务。
  if (r != 0) {
    derr << ": failed to open snapdiff for " << m_dir_root << ": r=" << r << dendl;
    return r;
  }

  // 以相对路径点号作为深度优先遍历的初始帧。
  m_sync_stack.emplace(SyncEntry(".", info, tstx));
  return 0;
}

// 按子树是否还能复用旧基线选择普通游标或差异游标。
int PeerReplayer::SnapDiffSync::init_directory(const std::string &epath,
                                               const struct ceph_statx &stx, bool pic, SyncEntry *se) {
  dout(20) << ": epath=" << epath << dendl;

  int r;
  // 父级已清空或对象被替换时必须遍历当前子树的所有项。
  if (pic) {
    dout(20) << ": non snapdiff dir_root=" << m_dir_root << ", path=" << epath << dendl;

    ceph_dir_result *dirp;
    // 从当前快照根打开普通目录流，不依赖旧路径存在。
    r = opendirat(m_local, m_fh->c_fd, epath, AT_SYMLINK_NOFOLLOW, &dirp);
    if (r < 0) {
      derr << ": failed to open local directory=" << epath << ": " << r << dendl;
      return r;
    }

    // 普通目录帧保存目录流指针。
    *se = SyncEntry(epath, dirp, stx);
  } else {
    dout(20) << ": open_snapdiff for dir_root=" << m_dir_root << ", path=" << epath
             << ", prev=" << (*m_prev).first << ", current=" << m_current.first << dendl;

    ceph_snapdiff_info info;
    // 旧目录身份可复用时仅枚举两个快照间的变化。
    r = ceph_open_snapdiff(m_local, m_dir_root.c_str(), epath.c_str(),
                           stringify((*m_prev).first).c_str(), stringify(m_current.first).c_str(), &info);
    if (r != 0) {
      derr << ": failed to open snapdiff for " << m_dir_root << ", r=" << r << dendl;
      return r;
    }

    // 差异帧保存专用游标并标明读取方式。
    *se = SyncEntry(epath, info, stx);
  }

  return 0;
}

// 统一两类游标的返回约定，正值有条目、零结束、负值失败。
int PeerReplayer::SnapDiffSync::next_entry(SyncEntry &entry, std::string *e_name,
                                           snapid_t *snapid) {
  int r;
  // 全量子树从当前快照读取，不会产生前序删除项。
  if (!entry.sync_is_snapdiff()) {
    dout(20) << ": not snapdiff" << dendl;
    struct dirent de;
    // 此处只取名称，后续按相对路径单独查询属性。
    r = ceph_readdirplus_r(m_local, entry.dirp, &de, NULL, 0,
                           AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW, NULL);
    if (r < 0) {
      derr << ": failed to read directory=" << entry.epath << ", r=" << r << dendl;
      return r;
    }

    // 流结束时不再填写输出名称和编号。
    if (r == 0) {
      return 0;
    }

    *e_name = de.d_name;
    // 为普通目录项补上当前编号，复用后续分派逻辑。
    *snapid = m_current.second;
  } else {
    dout(20) << ": is snapdiff" << dendl;
    ceph_snapdiff_entry_t sd_entry;
    // 差异接口同时返回名称和所属快照。
    r = ceph_readdir_snapdiff(&(entry.info), &sd_entry);
    if (r < 0) {
      derr << ": failed to read directory=" << entry.epath << ", r=" << r << dendl;
      return r;
    }

    // 差异读尽后由调用者释放该层游标。
    if (r == 0) {
      return 0;
    }

    *e_name = sd_entry.dir_entry.d_name;
    // 保留返回编号以区分同名项的删除和新增。
    *snapid = sd_entry.snapid;
  }

  return 1;
}

// 根据建帧时选用的接口关闭当前目录。
void PeerReplayer::SnapDiffSync::fini_directory(SyncEntry &entry) {
  // 普通子树关闭目录流，差异子树释放快照差异游标。
  if (!entry.sync_is_snapdiff()) {
    if (ceph_closedir(m_local, entry.dirp) < 0) {
      derr << ": failed to close local directory=" << entry.epath << dendl;
    }
  } else {
    if (ceph_close_snapdiff(&(entry.info)) < 0) {
      derr << ": failed to close snapdiff for " << entry.epath << dendl;
    }
  }
}

// 深度优先消费差异，扫描线程执行删除和建目录，文件交给数据队列。
int PeerReplayer::SnapDiffSync::get_entry(std::string *epath, struct ceph_statx *stx, bool *sync_check,
                                          const std::function<int (const std::string&)> &dirsync_func,
                                          const std::function<int (const std::string &)> &purge_func) {
  dout(20) << ": sync stack size=" << m_sync_stack.size() << dendl;

  // 每次从栈顶上次停下的位置继续读取。
  while (!m_sync_stack.empty()) {
    auto &entry = m_sync_stack.top();
    dout(20) << ": top of stack path=" << entry.epath << dendl;
    // 文件直接入队，此策略栈内只应出现目录。
    ceph_assert(entry.is_directory());

    int r;
    snapid_t snapid;
    std::string e_name;
    while (true) {
      e_name.clear();
      // 同一层可连续投递文件，遇到子目录才交回外层循环。
      r = next_entry(entry, &e_name, &snapid);
      // 读尽或失败都先退出内层，再区分出栈与报错。
      if (r < 0 || r == 0) {
        break;
      }

      dout(20) << ": entry=" << e_name << ", snapid=" << snapid << dendl;
      // 排除点目录后拼出相对快照根的完整路径。
      if (e_name != "." && e_name != "..") {
        auto _epath = entry_path(entry.epath, e_name);
        dout(20) << ": epath=" << _epath << dendl;
        // 前序编号表示旧项消失，先按远端实际类型处理删除。
        if (snapid == (*m_prev).second) {
          dout(20) << ": epath=" << _epath << " is deleted in current snapshot " << dendl;
          // do not depend on d_type reported in struct dirent as the
          // delete and create could have been processed and a restart
          // of an interrupted sync would use the incorrect unlink API.
          // N.B.: snapdiff returns the deleted entry before the newly
          // created one.
          struct ceph_statx pstx;
          // 重试时远端可能已变更，不能假定它仍是前序类型。
          r = ceph_statxat(m_remote, m_fh->r_fd_dir_root, _epath.c_str(), &pstx,
                           CEPH_STATX_MODE, AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
          // 目标已不存在可继续，其他查询错误不能掩盖。
          if (r < 0 && r != -ENOENT) {
            derr << ": failed to stat remote entry=" << _epath << ", r=" << r << dendl;
            return r;
          }
          if (r == 0) {
            // 非目录直接解除链接，目录交给递归清理回调。
            if (!S_ISDIR(pstx.stx_mode)) {
              r = ceph_unlinkat(m_remote, m_fh->r_fd_dir_root, _epath.c_str(), 0);
            } else {
              r = purge_func(_epath);
            }

            // 删除失败就停止，避免在旧路径上继续创建新项。
            if (r < 0) {
              derr << ": failed to propagate missing dirs r=" << r << dendl;
              return r;
            }
          }

          // 即使旧项已经不存在，也记住该父目录下曾删除的名称。
          m_deleted[entry.epath].emplace(e_name);
          // 用正值要求重新读取本层，避免把成功删除当成目录结束。
          r = 1; //Continue with the outer loop
          break;
        }

        struct ceph_statx estx;
        // 当前项需取得 inode、模式和复制所需属性。
        r = ceph_statxat(m_local, m_fh->c_fd, _epath.c_str(), &estx,
                         CEPH_STATX_INO |
                         CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                         CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                         AT_SYMLINK_NOFOLLOW);
        if (r < 0) {
          derr << ": failed to stat epath=" << epath << ", r=" << r << dendl;
          return r;
        }

        // 父级已重建或同名项刚删除时，整条子路径不能复用旧基线。
        bool pic = entry.is_purged_or_itype_changed() || m_deleted[entry.epath].contains(e_name);
        if (S_ISDIR(estx.stx_mode)) {
          bool purge_remote = false;
          // 仅在仍可能沿用旧目录时查询前序对象。
          if (!pic) {
            struct ceph_statx prev_stx;
            // 同时比较类型和 inode，识别同名目录被替换的情况。
            r = ceph_statxat(m_fh->p_mnt, m_fh->p_fd, _epath.c_str(), &prev_stx,
                             CEPH_STATX_INO | CEPH_STATX_MODE,
                             AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
            // 前序不存在表示新增目录，改为全量读取其子项。
            if (r == -ENOENT) {
              dout(10) << ": directory=" << _epath
                       << " is absent from the previous snapshot; using full traversal"
                       << dendl;
              pic = true;
            // 其他查询失败不能当作新增。
            } else if (r < 0) {
              derr << ": failed to stat previous directory=" << _epath
                   << ", r=" << r << dendl;
              return r;
            // 旧路径是非目录，需要清除远端冲突并重建。
            } else if (!S_ISDIR(prev_stx.stx_mode)) {
              // Same-name type changes should normally have been recorded in
              // m_deleted. Keep this defensive check before trusting snapdiff.
              pic = true;
              purge_remote = true;
            // 两份本地快照中的同名目录若 inode 不同，远端旧子树也要重建。
            } else if (prev_stx.stx_ino != estx.stx_ino) {
              dout(10) << ": directory=" << _epath
                       << " changed inode between snapshots ("
                       << prev_stx.stx_ino << " -> " << estx.stx_ino
                       << "); purging remote and using full traversal" << dendl;
              pic = true;
              purge_remote = true;
            }
          }

          // 确认需要清除后再查远端现状，兼容中断后的重复执行。
          if (purge_remote) {
            struct ceph_statx remote_stx;
            r = ceph_statxat(m_remote, m_fh->r_fd_dir_root, _epath.c_str(),
                             &remote_stx, CEPH_STATX_MODE,
                             AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW);
            if (r == 0) {
              // 当前远端为目录则递归清空，否则直接删除路径。
              if (S_ISDIR(remote_stx.stx_mode)) {
                r = purge_func(_epath);
              } else {
                r = ceph_unlinkat(m_remote, m_fh->r_fd_dir_root,
                                  _epath.c_str(), 0);
              }
              // 清除失败时不能继续在原路径建目录。
              if (r < 0) {
                derr << ": failed to purge replaced remote entry=" << _epath
                     << ", r=" << r << dendl;
                return r;
              }
            // 远端已空缺可以直接进入创建阶段。
            } else if (r != -ENOENT) {
              derr << ": failed to stat replaced remote entry=" << _epath
                   << ", r=" << r << dendl;
              return r;
            }
          }

          SyncEntry se;
          // 根据刚确定的基线有效性打开子目录游标。
          r = init_directory(_epath, estx, pic, &se);
          if (r < 0) {
            return r;
          }

          // 把基线失效沿子树传递，后代文件也不能再依赖旧快照。
          if (pic) {
            dout(10) << ": purge or itype change (including parent) found for entry="
                     << se.epath << dendl;
            se.set_purged_or_itype_changed();
          }

          // 先把游标纳入遍历栈，再建立对应远端路径。
          m_sync_stack.emplace(se);
          dout(20) << ": Added directory to stack =" << _epath << dendl;
          // 远端目录准备好后下一次调用才能投递其后代。
          r = remote_mkdir(_epath, estx);
          if (r < 0) {
            derr << ": mkdir failed on remote. epath=" << _epath << ": " << cpp_strerror(r)
               << dendl;
            return r;
          }
          //Fill epath to avoid caller treat this as failure and breaking the loop early.
          // 返回非空路径，告知上层遍历尚未耗尽。
          *epath = _epath;
          *stx = estx;
          return r; // New directory added to stack
        } else {
          // 基线失效时关闭文件比较，强制复制内容和属性。
          push_dataq_entry(SyncEntry(_epath, estx, !pic));
          dout(10) << ": sync_check=" << *sync_check << " for epath=" << _epath << dendl;
	}
      }
    }

    // 已处理删除项则继续当前层。
    if (r == 1)
      continue;

    // 当前层耗尽后按游标类型关闭并恢复父层。
    if (r == 0) {
      dout(10) << ": done for directory=" << entry.epath << dendl;
      fini_directory(entry);
      m_sync_stack.pop();
      continue;
    }

    // 读取错误交给统一的遍历收尾路径。
    if (r < 0) {
      return r;
    }
  }

  // 空路径是整棵树遍历完成的信号。
  *epath = "";
  return 0;
}

// 文件基线可用且超过大小阈值时，分批取得两个本地快照间的变化区间。
int PeerReplayer::SnapDiffSync::get_changed_blocks(const std::string &epath,
                                                   const struct ceph_statx &stx, bool sync_check,
                                                   const std::function<int (uint64_t, struct cblock *)> &callback) {
  dout(20) << ": dir_root=" << m_dir_root << ", epath=" << epath
           << ", sync_check=" << sync_check << dendl;

  using clock = std::chrono::steady_clock;
  using seconds = std::chrono::duration<double>;
  seconds blockdiff_time{0};
  uint64_t bd_synced_bytes = 0;

  // 禁止比较或长度不超过阈值时直接回调复制整个文件。
  if (!sync_check || stx.stx_size <= m_peer_replayer.get_blockdiff_min_file_size()) {
    auto bd_s = clock::now();
    // 复用基类的单区间表示，仍由同一个回调负责写入。
    int r = SyncMechanism::get_changed_blocks(epath, stx, sync_check, callback);
    auto bd_e = clock::now();
    blockdiff_time = seconds(bd_e - bd_s);
    bd_synced_bytes = stx.stx_size;
    // 只有复制成功才把整文件长度计入该策略的传输统计。
    if ( r == 0 )
      m_peer_replayer.set_blockdiff_metrics(m_dir_root, bd_synced_bytes, blockdiff_time.count());
    return r;
  }

  ceph_file_blockdiff_info info;
  // 按前序名和当前名初始化本地文件块差异查询。
  int r = ceph_file_blockdiff_init(m_local, m_dir_root.c_str(), epath.c_str(),
                                   (*m_prev).first.c_str(), m_current.first.c_str(), &info);
  // 仅路径不存在允许改用整文件复制，其余初始化错误直接返回。
  if (r != 0 && r != -ENOENT) {
    derr << ": failed to init file blockdiff: r=" << r << dendl;
    return r;
  }

  // 没有可比较的旧文件时仍需建立完整远端内容。
  if (r < 0) {
    dout(20) << ": new file epath=" << epath << dendl;
    auto bd_s = clock::now();
    // 此分支未成功初始化差异上下文，无需调用结束接口。
    int r = SyncMechanism::get_changed_blocks(epath, stx, sync_check, callback);
    auto bd_e = clock::now();
    blockdiff_time = seconds(bd_e - bd_s);
    bd_synced_bytes = stx.stx_size;
    if ( r == 0 )
      m_peer_replayer.set_blockdiff_metrics(m_dir_root, bd_synced_bytes, blockdiff_time.count());
    return r;
  }

  r = 1;
  // 记录是否处理过任何区间，以识别纯长度变化。
  bool callback_invoked = false;
  auto bd_s = clock::now();
  // 重复获取区间批次，直到接口报告结束或回调失败。
  while (true) {
    ceph_file_blockdiff_changedblocks blocks;
    // 当前批即使是最后一批也可能包含需要写入的数据。
    r = ceph_file_blockdiff(&info, &blocks);
    // 枚举错误先退出循环，再统一释放差异上下文。
    if (r < 0) {
      derr << " failed to get next changed block: ret:" << r << dendl;
      break;
    }

    // 保存枚举返回值，避免复制回调覆盖是否还有下一批的信号。
    int rr = r;
    // 空批无需访问块数组。
    if (blocks.num_blocks) {
      auto bd_num_blocks = blocks.num_blocks;
      auto bd_cblock = blocks.b;
      callback_invoked = true;
      // 在释放客户端缓冲区之前同步消费本批区间。
      r = callback(blocks.num_blocks, blocks.b);
      // 复制失败也要先释放已取到的块数组。
      if (r < 0) {
        ceph_free_file_blockdiff_buffer(&blocks);
        derr << ": blockdiff callback returned error: r=" << r << dendl;
        break;
      }
      // 累计成功批次中各区间的字节长度。
      while(bd_num_blocks > 0) {
        bd_synced_bytes += bd_cblock->len;
	    --bd_num_blocks;
	    bd_cblock++;
      }
      // 统计结束后释放本批缓冲，下一轮重新获取。
      ceph_free_file_blockdiff_buffer(&blocks);
    }

    // 用枚举结果判断是否读完，不能用回调结果决定。
    if (rr == 0) {
      break;
    }
    // else fetch next changed blocks
  }

  // A size-only change can produce no changed data blocks. Still invoke the
  // callback so copy_to_remote() can update the remote file size.
  // 没有变化块也传入零块请求，使目标能截短或扩展。
  if (r == 0 && !callback_invoked) {
    r = callback(0, nullptr);
    if (r < 0) {
      derr << ": blockdiff callback returned error: r=" << r << dendl;
    }
  }

  // blockdiff throughput
  auto bd_e = clock::now();
  blockdiff_time = seconds(bd_e - bd_s);
  if ( r == 0 )
    m_peer_replayer.set_blockdiff_metrics(m_dir_root, bd_synced_bytes, blockdiff_time.count());

  // 已初始化的差异上下文在成功和失败路径都要结束。
  ceph_file_blockdiff_finish(&info);
  return r;
}

// 退出增量扫描时清空残余栈，再发布生产结束状态。
void PeerReplayer::SnapDiffSync::finish_crawl(int ret, double crawl_duration_secs) {
  dout(20) << dendl;

  // 正常遍历已逐层弹栈，中断时可能还留有多层游标。
  while (!m_sync_stack.empty()) {
    auto &entry = m_sync_stack.top();
    if (entry.is_directory()) {
      dout(20) << ": closing local directory=" << entry.epath << dendl;
      // 这里统一调用差异关闭接口，没有像正常出栈那样区分普通目录帧。
      if (ceph_close_snapdiff(&(entry.info)) < 0) {
        derr << ": failed to close snapdiff directory=" << entry.epath << dendl;
      }
    }

    m_sync_stack.pop();
  }

  // Crawl and entry operations are done syncing here. So mark crawl finished here
  // 将原遍历结果传给消费者，关闭错误不替换它。
  mark_crawl_finished(ret, crawl_duration_secs);
}

// 远端比较策略复用数据队列，扫描的是当前本地快照全树。
PeerReplayer::RemoteSync::RemoteSync(PeerReplayer& peer_replayer, std::string_view dir_root,
                                     MountRef local, MountRef remote, FHandles *fh,
                                     const Peer &peer, const Snapshot &current,
                                     boost::optional<Snapshot> prev)
  : SyncMechanism(peer_replayer, dir_root, local, remote, fh, peer, current, prev) {
}

// 普通目录流由遍历结束路径回收。
PeerReplayer::RemoteSync::~RemoteSync() {
}

// 取得当前根属性并用其描述符建立普通目录流。
int PeerReplayer::RemoteSync::init_sync() {
  struct ceph_statx tstx;
  // 从已核验的快照根取属性，供首个目录帧使用。
  int r = ceph_fstatx(m_local, m_fh->c_fd, &tstx,
                      CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                      CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                      AT_SYMLINK_NOFOLLOW);
  if (r < 0) {
    derr << ": failed to stat snap=" << m_current.first << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  ceph_dir_result *tdirp;
  // 成功后由目录流持有当前根描述符。
  r = ceph_fdopendir(m_local, m_fh->c_fd, &tdirp);
  // 转换失败由外层初始化失败路径关闭描述符。
  if (r < 0) {
    derr << ": failed to open local snap=" << m_current.first << ": " << cpp_strerror(r)
         << dendl;
    return r;
  }

  // 从根帧开始逐层核对远端已有项。
  m_sync_stack.emplace(SyncEntry(".", tdirp, tstx));
  return 0;
}

// 扫描当前快照全树，每层先清理远端多余项再投递本地文件。
int PeerReplayer::RemoteSync::get_entry(std::string *epath, struct ceph_statx *stx, bool *sync_check,
                                        const std::function<int (const std::string&)> &dirsync_func,
                                        const std::function<int (const std::string &)> &purge_func) {
  dout(20) << ": sync stack size=" << m_sync_stack.size() << dendl;

  // 保留父目录游标，子目录读完后继续父层。
  while (!m_sync_stack.empty()) {
    auto &entry = m_sync_stack.top();
    dout(20) << ": top of stack path=" << entry.epath << dendl;

    // 若栈顶为叶子则直接移入数据队列并弹栈。
    if (!entry.is_directory()) {
      push_dataq_entry(std::move(entry));
      m_sync_stack.pop();
      return 0;
    }

    // entry is a directory -- propagate deletes for missing entries
    // (and changed inode types) to the remote filesystem.
    // 该查询返回已处理标记，因此只在首次进入目录时取反调用清理。
    if (!entry.needs_remote_sync()) {
      // 删除远端仍有、当前源快照已缺失或类型不同的旧项。
      int r = dirsync_func(entry.epath);
      // 比较侧没有此目录可继续，其他清理错误中止遍历。
      if (r < 0 && r != -ENOENT) {
        derr << ": failed to propagate missing dirs: " << cpp_strerror(r) << dendl;
        return r;
      }
      // 返回父目录时不再重复执行删除扫描。
      entry.set_remote_synced();
    }

    int r;
    while (true) {
      struct dirent de;
      // 顺序读当前层，遇到子目录就保留游标并向下深入。
      r = ceph_readdirplus_r(m_local, entry.dirp, &de, NULL,
                             CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                             CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                             AT_STATX_DONT_SYNC | AT_SYMLINK_NOFOLLOW, NULL);
      // 读错误交给外层返回，零则进入正常关流路径。
      if (r < 0) {
        derr << ": failed to local read directory=" << entry.epath << dendl;
        break;
      }
      if (r == 0) {
        break;
      }

      auto d_name = std::string(de.d_name);
      // 只处理实际子项，避免点目录造成循环。
      if (d_name != "." && d_name != "..") {
        struct ceph_statx cstx;
        auto _epath = entry_path(entry.epath, d_name);
        // 从当前快照按相对路径取得创建和比较所需属性。
        r = ceph_statxat(m_local, m_fh->c_fd, _epath.c_str(), &cstx,
                         CEPH_STATX_MODE | CEPH_STATX_UID | CEPH_STATX_GID |
                         CEPH_STATX_SIZE | CEPH_STATX_ATIME | CEPH_STATX_MTIME,
                         AT_SYMLINK_NOFOLLOW);
        // 查询失败不能将该项误当成已同步。
        if (r < 0) {
          derr << ": failed to stat epath=" << _epath << ": " << cpp_strerror(r)
               << dendl;
          return r;
        }

        // 子目录需要独立游标，文件则交给数据线程。
        if (S_ISDIR(cstx.stx_mode)) {
          ceph_dir_result *dirp;
          // 从同一快照根打开子路径，避免依赖父层游标位置。
          r = opendirat(m_local, m_fh->c_fd, _epath, AT_SYMLINK_NOFOLLOW, &dirp);
          if (r < 0) {
            derr << ": failed to open local directory=" << _epath << ": "
                 << cpp_strerror(r) << dendl;
            return r;
          }

          // 先保存游标，后续建目录失败时可从栈中清理。
          m_sync_stack.emplace(SyncEntry(_epath, dirp, cstx));
          dout(20) << ": Added directory to stack =" << _epath << dendl;
          // 远端父路径就绪后才能开始复制其子项。
          r = remote_mkdir(_epath, cstx);
          if (r < 0) {
            derr << ": mkdir failed on remote. epath=" << _epath << ": " << cpp_strerror(r)
               << dendl;
            return r;
          }
          //Fill epath to avoid caller treat this as failure and breaking the loop early.
          // 非空路径让调用者继续遍历并重新检查退避。
          *epath = _epath;
          *stx = cstx;
          return r; // New directory added to stack
        } else {
          // 文件默认需要与远端现状比较，可跳过没有变化的内容。
          push_dataq_entry(SyncEntry(_epath, cstx));
        }
      }
    }

    // 本层读尽后关闭流并恢复父层。
    if (r == 0) {
      dout(10) << ": done for directory=" << entry.epath << dendl;
      if (ceph_closedir(m_local, entry.dirp) < 0) {
        derr << ": failed to close local directory=" << entry.epath << dendl;
      }
      m_sync_stack.pop();
      continue;
    }

    // 读取失败时保留栈，统一交给结束函数清理。
    if (r < 0) {
      return r;
    }
  }

  // 栈已耗尽，空路径通知上层不再生产新文件。
  *epath = "";
  return 0;
}

// 普通扫描中断后逐层关闭尚未弹出的目录流。
void PeerReplayer::RemoteSync::finish_crawl(int ret, double crawl_duration_secs) {
  dout(20) << dendl;

  while (!m_sync_stack.empty()) {
    auto &entry = m_sync_stack.top();
    // 只有目录帧拥有可关闭的目录流。
    if (entry.is_directory()) {
      dout(20) << ": closing local directory=" << entry.epath << dendl;
      if (ceph_closedir(m_local, entry.dirp) < 0) {
        derr << ": failed to close local directory=" << entry.epath << dendl;
      }
    }

    m_sync_stack.pop();
  }

  // Crawl and entry operations are done syncing here. So mark stack finished here
  // 清栈结束再通知等待文件的线程。
  mark_crawl_finished(ret, crawl_duration_secs);
}

// 驱动单个快照从基线核验、改写远端工作树到创建远端快照。
int PeerReplayer::do_synchronize(const std::string &dir_root, const Snapshot &current,
                                 boost::optional<Snapshot> prev) {
  dout(20) << ": dir_root=" << dir_root << ", current=" << current << dendl;
  FHandles fh;
  // 先打开并核实两侧输入，失败时还没有更新远端脏标记。
  int r = pre_sync_check_and_open_handles(dir_root, current, prev, &fh);
  if (r < 0) {
    dout(5) << ": cannot proceed with sync: " << cpp_strerror(r) << dendl;
    return r;
  }

  // record that we are going to "dirty" the data under this
  // directory root
  auto snap_id_str{stringify(current.second)};
  // 改写目录前先记录目标主编号，中断后可识别正在重放的这一份快照。
  r = ceph_fsetxattr(m_remote_mount, fh.r_fd_dir_root, "ceph.mirror.dirty_snap_id",
                     snap_id_str.c_str(), snap_id_str.size(), 0);
  // 标记写失败时关闭本轮打开的两个描述符，持锁根仍交给注销路径。
  if (r < 0) {
    derr << ": error setting \"ceph.mirror.dirty_snap_id\" on dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    ceph_close(m_local_mount, fh.c_fd);
    ceph_close(fh.p_mnt, fh.p_fd);
    return r;
  }

  std::shared_ptr<SyncMechanism> syncm;
  // 以实际打开的比较挂载为准，前序路径缺失时可能已经降级。
  if (fh.p_mnt == m_local_mount) {
    // 两份快照都在本地，使用快照差异游标。
    syncm = std::make_shared<SnapDiffSync>(*this, dir_root, m_local_mount, m_remote_mount,
                                           &fh, m_peer, current, prev);
    set_snapdiff(dir_root, true); //for stats
  } else {
    // 比较侧在远端时不再传递前序快照，直接扫描当前树。
    syncm = std::make_shared<RemoteSync>(*this, dir_root, m_local_mount, m_remote_mount,
                                         &fh, m_peer, current, boost::none);
    set_snapdiff(dir_root, false); //for stats
  }

  // 任务入队前先建立根游标，避免消费者领取未初始化的任务。
  r = syncm->init_sync();
  // 初始化失败直接关闭两侧输入，脏标记仍保留。
  if (r < 0) {
    derr << ": failed to initialize sync mechanism" << dendl;
    ceph_close(m_local_mount, fh.c_fd);
    ceph_close(fh.p_mnt, fh.p_fd);
    return r;
  }

  // 发布共享任务，允许消费者在遍历期间等待和复制文件。
  enqueue_syncm(syncm);

  // starting from this point we shouldn't care about manual closing of fh.c_fd,
  // it will be closed automatically when bound tdirp is closed.
  sec_duration crawl_duration_time{0};
  auto crawl_start_time = clock::now();
  set_crawl_start_time(dir_root);
  // 反复推进遍历，直到退避、错误或空路径结束信号。
  while (true) {
    // 每次重新进入遍历器前检查目录取消和实例退出条件。
    if (should_backoff(dir_root, &r)) {
      dout(0) << ": backing off r=" << r << dendl;
      break;
    }

    bool sync_check = true;
    std::string epath;
    struct ceph_statx stx;
    // 遍历器负责投递文件，两个回调分别用于逐项对账和整棵子树清理。
    r = syncm->get_entry(&epath, &stx, &sync_check,
                         [this, &dir_root, &fh](const std::string &epath) {
                           // 全树扫描在首次进入目录时调用此回调。
                           return propagate_deleted_entries(dir_root, epath, fh);
                         },
                         [this, &dir_root, &fh](const std::string &epath) {
                           // 增量扫描发现旧目录消失或被替换时调用此回调。
                           return cleanup_remote_dir(dir_root, epath, fh);
                         });
    dout(20) << ": r=" << r << dendl;
    // 错误和正常结束都必须经过通知消费者的收尾步骤。
    if (r < 0) {
      break;
    }

    dout(20) << ": epath=" << epath << dendl;
    // 空路径表示遍历结束，文件队列此时仍可能有积压。
    if (epath == "") {
      dout(10) << ": tree traversal done for dir_root=" << dir_root << dendl;
      break;
    }
  }

  auto crawl_end_time = clock::now();
  crawl_duration_time = sec_duration(crawl_end_time - crawl_start_time);
  // 关闭残留游标并发布扫描结果，耗时按秒传入。
  syncm->finish_crawl(r, crawl_duration_time.count());

  dout(20) << " cur:" << fh.c_fd
           << " prev:" << fh.p_fd
           << " ret = " << r
           << dendl;

  // @FHandles.r_fd_dir_root is closed in @unregister_directory since
  // its used to acquire an exclusive lock on remote dir_root.

  // c_fd has been used in ceph_fdopendir call so
  // there is no need to close this fd manually.
  // 普通遍历关流时连带关闭 c_fd，差异遍历另开游标，此处只显式关闭 p_fd。
  ceph_close(fh.p_mnt, fh.p_fd);

  // Wait for datasync threads to finish syncing
  // 数据错误本身即可结束等待，扫描结果仍需单独检查。
  bool datasync_err = syncm->wait_for_sync();

  // 必须扫描成功且数据阶段未报错才允许创建远端快照。
  if (r == 0 && !datasync_err) {
    // All good, fsync remote fs and take the snapshot
    dout(20) << ": syncing remote filesystem, dir_root=" << dir_root << dendl;
    // 先同步远端文件系统，失败时不发布快照。
    r = ceph_sync_fs(m_remote_mount);
    if (r < 0) {
      derr << ": failed to sync remote filesystem, dir_root=" << dir_root
           << ": " << cpp_strerror(r) << dendl;
      return r;
    }
    auto cur_snap_id_str{stringify(current.second)};
    // 元数据写入源端编号，使下轮可跨文件系统识别同一快照。
    snap_metadata snap_meta[] = {{PRIMARY_SNAP_ID_KEY.c_str(), cur_snap_id_str.c_str()}};
    // 用源端名称创建远端快照，本函数成功后不清除脏标记，下一轮仍可核对前序编号。
    r = ceph_mksnap(m_remote_mount, dir_root.c_str(), current.first.c_str(), 0755,
                    snap_meta, sizeof(snap_meta)/sizeof(snap_metadata));
    // 创建失败时工作树可能已变更，重试仍需检查脏标记。
    if (r < 0) {
      derr << ": failed to snap remote directory dir_root=" << dir_root
           << ": " << cpp_strerror(r) << dendl;
      return r;
    }
  } else if (datasync_err) {
    // 两个阶段都报错时返回数据线程保存的错误码。
    r = syncm->get_datasync_errno();
    derr << ": Datasync thread failed, bailing out without taking snap. dir_root="
         << dir_root << ": " << cpp_strerror(r) << dendl;
  } else {
    derr << ": Crawler thread failed, bailing out without taking snap. dir_root="
         << dir_root << ": " << cpp_strerror(r) << dendl;
  }

  return r;
}

// 根据远端工作树最后一次写入目标判断能否沿用本地增量基线。
int PeerReplayer::synchronize(const std::string &dir_root, const Snapshot &current,
                              boost::optional<Snapshot> prev) {
  dout(20) << ": dir_root=" << dir_root << ", current=" << current << dendl;
  if (prev) {
    dout(20) << ": prev=" << prev << dendl;
  }

  // 先探测扩展属性长度，不把读取失败一概当成首次同步。
  int r = ceph_getxattr(m_remote_mount, dir_root.c_str(), "ceph.mirror.dirty_snap_id", nullptr, 0);
  // 只有属性缺失允许继续，其他访问错误直接返回。
  if (r < 0 && r != -ENODATA) {
    derr << ": failed to fetch primary_snap_id length from dir_root=" << dir_root
         << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  // no xattr, can't determine which snap the data belongs to!
  if (r < 0) {
    dout(5) << ": missing \"ceph.mirror.dirty_snap_id\" xattr on remote -- using"
            << " incremental sync with remote scan" << dendl;
    // 缺少标记无法确认工作树来源，改为逐项比较远端。
    r = do_synchronize(dir_root, current);
  } else {
    size_t xlen = r;
    char *val = (char *)alloca(xlen+1);
    // 为十进制文本另留终止字节，再取实际属性值。
    r = ceph_getxattr(m_remote_mount, dir_root.c_str(), "ceph.mirror.dirty_snap_id", (void*)val, xlen);
    // 第二次读取失败也须中止，不能拿未填充的缓冲区选策略。
    if (r < 0) {
      derr << ": failed to fetch \"dirty_snap_id\" for dir_root: " << dir_root
           << ": " << cpp_strerror(r) << dendl;
      return r;
    }

    val[xlen] = '\0';
    // 将工作树标记还原到与源快照相同的编号空间。
    uint64_t dirty_snap_id = atoll(val);

    dout(20) << ": dirty_snap_id: " << dirty_snap_id << " vs (" << current.second
             << "," << (prev ? stringify((*prev).second) : "~") << ")" << dendl;
    // 必须有前序快照，且标记指向前序或本次目标，后者覆盖同一目标的中断重试。
    if (prev && (dirty_snap_id == (*prev).second || dirty_snap_id == current.second)) {
      dout(5) << ": match -- using incremental sync with local scan" << dendl;
      // 这里只允许尝试增量，打开前序路径时仍可能降级。
      r = do_synchronize(dir_root, current, prev);
    } else {
      dout(5) << ": mismatch -- using incremental sync with remote scan" << dendl;
      // 标记指向其他快照或没有前序时重新扫描远端现状。
      r = do_synchronize(dir_root, current);
    }
  }
  // snap sync failed -- bail out!
  if (r < 0) {
    return r;
  }

  return r;
}

// 在启动和每次同步前刷新数据线程读取的独立配置项。
void PeerReplayer::set_changed_mirroring_configurations() {
  // Get configs
  // 文件大小阈值按字节比较，等于阈值仍复制整文件。
  uint64_t blockdiff_min_file_size_conf = g_ceph_context->_conf.get_val<Option::size_t>(
                                          "cephfs_mirror_blockdiff_min_file_size");
  // 是否分摊线程同时影响任务选择和批次退出条件。
  bool distribute_datasync_threads_conf = g_ceph_context->_conf.get_val<bool>(
                                          "cephfs_mirror_distribute_datasync_threads");
  // 批次上限按文件条目数计算。
  uint64_t datasync_files_per_batch_conf = g_ceph_context->_conf.get_val<uint64_t>(
                                          "cephfs_mirror_datasync_files_per_batch");

  // Compare and set configs
  // 原子交换返回旧值，仅在发生变化时记录日志。
  uint64_t blockdiff_min_file_size = set_blockdiff_min_file_size(blockdiff_min_file_size_conf);
  if (blockdiff_min_file_size != blockdiff_min_file_size_conf) {
    dout(10) << ":  blockdiff_min_file_size changed" << " old=" << blockdiff_min_file_size
             << " new=" << blockdiff_min_file_size_conf << dendl;
  }
  // 发布新的分摊开关供下一次调度判断使用。
  bool distribute_datasync_threads = set_distribute_datasync_threads(distribute_datasync_threads_conf);
  if (distribute_datasync_threads != distribute_datasync_threads_conf) {
    dout(10) << ": cephfs_mirror_distribute_datasync_threads changed"
            << " old=" << distribute_datasync_threads
            << " new=" << distribute_datasync_threads_conf << dendl;
  }
  // 已在执行的批次仍使用领取时读到的上限。
  uint64_t datasync_files_per_batch = set_datasync_files_per_batch(datasync_files_per_batch_conf);
  if (datasync_files_per_batch != datasync_files_per_batch_conf) {
    dout(10) << ":  cephfs_mirror_datasync_files_per_batch changed"
             << " old=" << datasync_files_per_batch
             << " new=" << datasync_files_per_batch_conf << dendl;
  }
}

// 在远端目录锁保护下按源编号对账，再顺序补齐较新的快照。
int PeerReplayer::do_sync_snaps(const std::string &dir_root) {
  dout(20) << ": dir_root=" << dir_root << dendl;

  std::map<uint64_t, std::string> local_snap_map;
  std::map<uint64_t, std::string> remote_snap_map;

  // 本地映射提供仍存在的编号和期望名称。
  int r = build_snap_map(dir_root, &local_snap_map);
  if (r < 0) {
    derr << ": failed to build local snap map" << dendl;
    return r;
  }

  // 远端映射从元数据取主编号，任一侧枚举失败都不能推导删除。
  r = build_snap_map(dir_root, &remote_snap_map, true);
  if (r < 0) {
    derr << ": failed to build remote snap map" << dendl;
    return r;
  }

  // infer deleted and renamed snapshots from local and remote
  // snap maps
  std::set<std::string> snaps_deleted;
  std::set<std::pair<std::string,std::string>> snaps_renamed;
  // 遍历远端已有编号，区分源端删除和同一快照改名。
  for (auto &[primary_snap_id, snap_name] : remote_snap_map) {
    auto it = local_snap_map.find(primary_snap_id);
    // 主编号已消失时按远端旧名加入删除集合。
    if (it == local_snap_map.end()) {
      snaps_deleted.emplace(snap_name);
    // 编号相同而名称不同才安排重命名。
    } else if (it->second != snap_name) {
      snaps_renamed.emplace(std::make_pair(snap_name, it->second));
    }
  }

  // 先释放已删除快照占用的名称，再执行改名。
  r = propagate_snap_deletes(dir_root, snaps_deleted);
  if (r < 0) {
    derr << ": failed to propgate deleted snapshots" << dendl;
    return r;
  }

  // 任一步失败就返回，下轮重新枚举已部分变更的远端。
  r = propagate_snap_renames(dir_root, snaps_renamed);
  if (r < 0) {
    derr << ": failed to propgate renamed snapshots" << dendl;
    return r;
  }

  // start mirroring snapshots from the last snap-id synchronized
  // 零表示尚无可用的前序编号。
  uint64_t last_snap_id = 0;
  std::string last_snap_name;
  if (!remote_snap_map.empty()) {
    // 这里使用删除和改名前取得的映射，本轮没有重新读取远端。
    auto last = remote_snap_map.rbegin();
    last_snap_id = last->first;
    last_snap_name = last->second;

    // 用远端观测结果校正内存历史，身份变化时清掉旧耗时和大小。
    reconcile_last_synced_snap(dir_root, last_snap_id, last_snap_name);
  }
  // Session counters reset on restart; persist unconditionally to clear stale state.
  // 即使没有新快照也提交当前目录状态，远端为空时上方不会校正历史。
  persist_dir_sync_stat(dir_root);

  dout(5) << ": last snap-id transferred=" << last_snap_id << dendl;
  // 从严格大于远端最大主编号的位置开始，不回补编号较小的空洞。
  auto it = local_snap_map.upper_bound(last_snap_id);
  // 没有更高编号也算本轮成功。
  if (it == local_snap_map.end()) {
    dout(20) << ": nothing to synchronize" << dendl;
    return 0;
  }

  // 额度在成功后才递减，初值为零也会先尝试第一份快照。
  auto snaps_per_cycle = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_snapshot_sync_per_cycle");

  dout(10) << ": synchronizing from snap-id=" << it->first << dendl;
  double start = 0;
  double end = 0;
  double duration = 0;
  // 依次处理更高编号，失败时停止推进这一目录。
  for (; it != local_snap_map.end(); ++it) {
    if (m_perf_counters) {
      start = std::chrono::duration_cast<std::chrono::seconds>(clock::now().time_since_epoch()).count();
      utime_t t;
      t.set_from_double(start);
      m_perf_counters->tset(l_cephfs_mirror_peer_replayer_last_synced_start, t);
    }
    // 登记当前编号和名称，同时清零本次进度。
    set_current_syncing_snap(dir_root, it->first, it->second);
    // Check for changed mirroring configurations
    // 每份快照开始前重新读取可变的传输参数。
    set_changed_mirroring_configurations();
    boost::optional<Snapshot> prev = boost::none;
    // 仅非零前序编号可构造候选基线，参数顺序为名称、编号。
    if (last_snap_id != 0) {
      prev = std::make_pair(last_snap_name, last_snap_id);
    }
    // 等待本次同步返回后才能决定下一份快照的基线。
    r = synchronize(dir_root, std::make_pair(it->second, it->first), prev);
    if (r < 0) {
      derr << ": failed to synchronize dir_root=" << dir_root
           << ", snapshot=" << it->second << dendl;
      // 失败时尽力写源端检查点，清除进行中标志并保留原错误。
      checkpoint_sync_failed(dir_root, it->first, it->second, r);
      clear_current_syncing_snap(dir_root);
      return r;
    }
    if (m_perf_counters) {
      m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snaps_synced);
      end = std::chrono::duration_cast<std::chrono::seconds>(clock::now().time_since_epoch()).count();
      utime_t t;
      t.set_from_double(end);
      m_perf_counters->tset(l_cephfs_mirror_peer_replayer_last_synced_end, t);
      duration = end - start;
      t.set_from_double(duration);
      m_perf_counters->tinc(l_cephfs_mirror_peer_replayer_avg_sync_time, t);
      m_perf_counters->tset(l_cephfs_mirror_peer_replayer_last_synced_duration, t);
      m_perf_counters->set(l_cephfs_mirror_peer_replayer_last_synced_bytes, m_snap_sync_stats.at(dir_root).sync_bytes);
    }

    // 远端已创建快照，先保存成功摘要再异步写回统计。
    set_last_synced_stat(dir_root, it->first, it->second, duration);
    persist_dir_sync_stat(dir_root);
    // 检查点更新独立于统计写回完成，两者都不决定远端快照是否存在。
    checkpoint_sync_complete(dir_root, it->first, it->second);
    // 每次成功后递减额度，减至零就释放本轮目录机会。
    if (--snaps_per_cycle == 0) {
      break;
    }

    // 继续本轮时刚完成的快照成为下一次比较的前序。
    last_snap_name = it->second;
    last_snap_id = it->first;
  }

  return 0;
}

// 在目录锁外执行实际同步，回到锁内结算本轮失败或恢复。
int PeerReplayer::sync_snaps(const std::string &dir_root,
                              std::unique_lock<ceph::mutex> &locker) {
  dout(20) << ": dir_root=" << dir_root << dendl;
  // 释放进程内目录锁，远端排他锁和本地注册项仍保留。
  locker.unlock();
  int r = do_sync_snaps(dir_root);
  if (r < 0) {
    derr << ": failed to sync snapshots for dir_root=" << dir_root << dendl;
  }
  // 重新与目录移除及其他扫描线程互斥后再修改失败计数。
  locker.lock();
  // 按整轮结果累计连续失败，没有新快照的成功轮次也会重置。
  if (r < 0) {
    _inc_failed_count(dir_root);
  } else {
    _reset_failed_count(dir_root);
  }
  if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
    update_directory_current_sync_perf_counters(dir_perf,
                                                m_snap_sync_stats.at(dir_root));
  }
  // 失败时也提交状态，未达阈值且已清除在途标记时写入的是 idle。
  if (r < 0) {
    locker.unlock();
    persist_dir_sync_stat(dir_root);
    locker.lock();
  }
  return r;
}

// 周期线程按间隔采集活动目录并处理待核对的检查点。
void PeerReplayer::run_tick() {
  dout(10) << ": started" << dendl;

  std::unique_lock locker(m_lock);
  while (true) {
    // 每轮重新读取以秒为单位的周期配置。
    auto interval = g_ceph_context->_conf.get_val<std::chrono::seconds>(
      "cephfs_mirror_tick_interval");
    // 条件等待期间释放目录锁，仅停止谓词能提前结束本次等待。
    m_cond.wait_for(locker, interval, [this]{return is_stopping();});
    if (is_stopping()) {
      dout(5) << ": shutting down exiting" << dendl;
      break;
    }

    // refresh current-sync perf counters for registered directories
    for (const auto &kv : m_registered) {
      refresh_directory_current_sync_perf_counters(kv.first);
    }

    // 锁内取走当前待办集合，后来的新增请求留给下一轮。
    std::vector<std::string> checkpoint_dirs(
      m_checkpoint_init_pending.begin(), m_checkpoint_init_pending.end());
    // 先清空待办，初始化失败不会由本轮自动重新排队。
    m_checkpoint_init_pending.clear();

    // persist sync stats to omap for registered directories
    std::vector<std::string> dirs;
    dirs.reserve(m_registered.size());
    // 只复制注册路径，避免跨解锁区间保留表迭代器。
    for (const auto &kv : m_registered) {
      dirs.push_back(kv.first);
    }
    // 慢速对象写回和快照枚举都在目录锁外执行。
    locker.unlock();
    for (const auto &dir_root : dirs) {
      // 写回时会再次确认目录状态仍存在。
      persist_dir_sync_stat(dir_root);
    }
    for (const auto &dir_root : checkpoint_dirs) {
      // 待核对路径来自加入通知，不要求当前正由扫描线程占用。
      initialize_checkpoints(dir_root);
    }
    // 进入下一轮等待前恢复目录锁。
    locker.lock();
  }
}

// 扫描线程轮转挑选目录，在一次注册期间完成权限和快照同步。
void PeerReplayer::run(SnapshotReplayerThread *replayer) {
  dout(10) << ": snapshot replayer=" << replayer << dendl;

  // 每个扫描线程独立记录上次扫描起点。
  monotime last_directory_scan = clock::zero();
  auto scan_interval = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_directory_scan_interval");

  std::unique_lock locker(m_lock);
  while (true) {
    // do not check if client is blocklisted under lock
    // 每秒检查一次停止条件，目录扫描另受配置间隔限制。
    m_cond.wait_for(locker, 1s, [this]{return is_stopping();});
    if (is_stopping()) {
      dout(5) << ": exiting" << dendl;
      break;
    }

    // 访问上层镜像器前释放目录锁，避免与上层分发目录通知时反向取锁。
    locker.unlock();

    // 本地客户端已被隔离时退出该扫描线程。
    if (m_fs_mirror->is_blocklisted()) {
      dout(5) << ": exiting as client is blocklisted" << dendl;
      break;
    }

    // 重新取锁后再查看可调度目录，等待期间集合可能已变化。
    locker.lock();

    auto now = clock::now();
    std::chrono::duration<double> timo = now - last_directory_scan;
    // 单调时钟间隔按秒比较，空表不能进入轮转函数。
    if (timo.count() >= scan_interval && m_directories.size()) {
      dout(20) << ": trying to pick from " << m_directories.size() << " directories" << dendl;
      // 查找与登记在同一临界区，其他扫描线程不能抢走候选。
      auto dir_root = pick_directory();
      if (dir_root) {
        dout(5) << ": picked dir_root=" << *dir_root << dendl;
        // 远端锁竞争失败就跳过本轮，不记作快照同步失败。
        int r = register_directory(*dir_root, replayer);
        if (r == 0) {
          // 注册成功先同步根权限，失败时不进入快照对账。
          r = sync_perms(*dir_root);
          if (r == 0) {
            // 同步函数内部暂放目录锁并在返回时重新持有。
            r = sync_snaps(*dir_root, locker);
            if (r < 0 && m_perf_counters) {
              m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snap_sync_failures);
            }
          } else {
            // 根权限失败未经过同步结算，需要在这里单独累计。
            _inc_failed_count(*dir_root);
            if (auto *dir_perf = find_directory_perf_counters(*dir_root)) {
              update_directory_current_sync_perf_counters(
                dir_perf, m_snap_sync_stats.at(*dir_root));
            }
            // 解锁后写回失败状态，再持锁注销目录。
            locker.unlock();
            persist_dir_sync_stat(*dir_root);
            locker.lock();
            if (m_perf_counters) {
              m_perf_counters->inc(l_cephfs_mirror_peer_replayer_snap_sync_failures);
            }
          }
          // 无论权限或快照同步结果如何，成功注册的目录都要注销。
          unregister_directory(*dir_root, locker);
        }
      }

      // 即使没有合适候选，也用本轮开始时刻更新扫描间隔基准。
      last_directory_scan = now;
    }
  }
}

// 在全局队列锁下按任务身份检查是否仍待出队。
bool PeerReplayer::is_syncm_active(const std::shared_ptr<PeerReplayer::SyncMechanism>& syncm_obj) {
    return std::find(syncm_q.begin(), syncm_q.end(), syncm_obj) != syncm_q.end();
}

// 允许后排快照先结束，只移除指定的共享任务。
void PeerReplayer::remove_syncm(const std::shared_ptr<PeerReplayer::SyncMechanism>& syncm_obj)
{
    // caller holds lock
    auto it = std::find(syncm_q.begin(), syncm_q.end(), syncm_obj);
    // 已不在队列时无需重复删除。
    if (it != syncm_q.end()) {
        syncm_q.erase(it);
    }
}

/* The data sync threads should consume the next syncm job if the present syncm has no
 * pending work. This can evidently happen if the last file being synced in the present
 * syncm job is a large file. In this case, one data sync thread is busy syncing the
 * large file, the rest of data sync threads could start consuming the next syncm job
 * instead of being idle waiting for the last file to be synced from present syncm job.
 */
// 在全局锁内从队首寻找可接手的任务并预占一个在途名额。
std::shared_ptr<PeerReplayer::SyncMechanism> PeerReplayer::pick_next_syncm_and_mark() {
  // caller holds lock
  for (auto& syncm : syncm_q) {
    // 已有线程负责收尾或达到份额的任务可被跳过。
    if (syncm->has_pending_work()) {
      // 返回前先记账，避免其他线程把它当成无人处理的任务。
      syncm->inc_in_flight();
      return syncm;
    }
  }
  // 当前没有可分配任务，调用者继续条件等待。
  return nullptr;
}

// 空闲线程发现全局退避时逐任务加锁，发布错误和退出标记。
void PeerReplayer::mark_and_notify_syncms_to_backoff(int err) {
  // caller holds the smq_lock
  ceph_assert(ceph_mutex_is_locked_by_me(smq_lock));
  for (auto& syncm : syncm_q) {
    // 已持全局队列锁，再依次取得各快照的队列锁。
    std::unique_lock sdq_lock(syncm->get_sdq_lock());
    syncm->set_datasync_error_unlocked(err);
    syncm->mark_backoff_unlocked();
    // 活动计数只剩自身时通知该快照等待者检查错误。
    if (get_active_datasync_threads() == 1) { //Last thread
      // To wake up crawler thread whose dataq process is not started
      syncm->sdq_cv_notify_all_unlocked();
    }
  }
  // To wake up other datasync threads to speed up exit
  // 全局队列上的其他空闲线程也需要重新检查退出条件。
  smq_cv.notify_all();
}

// 批量写入退避状态，此版本要求调用者已经持有所访问的任务锁。
void PeerReplayer::mark_all_syncms_to_backoff_unlocked(int err) {
  // caller holds the smq_lock and sdq_lock
  ceph_assert(ceph_mutex_is_locked_by_me(smq_lock));
  for (auto& syncm : syncm_q) {
    // 对每个任务分别断言持锁，单持全局锁不能替代这个条件。
    ceph_assert(ceph_mutex_is_locked_by_me(syncm->get_sdq_lock()));
    syncm->set_datasync_error_unlocked(err);
    syncm->mark_backoff_unlocked();
  }
}

// 退避时由最后一个活动数据线程通知快照等待者。
void PeerReplayer::notify_all_syncms_to_backoff() {
  // caller holds the smq_lock and sdq_lock
  ceph_assert(ceph_mutex_is_locked_by_me(smq_lock));
  // 此处依据活动线程数决定是否广播，不检查各任务的在途数。
  if (get_active_datasync_threads() == 1) { //Last thread
    for (auto& syncm : syncm_q) {
      // 通知路径也要求持有对应队列锁。
      ceph_assert(ceph_mutex_is_locked_by_me(syncm->get_sdq_lock()));
      // To wake up crawler thread
      syncm->sdq_cv_notify_all_unlocked();
    }
  }
  // To wake up other datasync threads to speed up exit
  // 唤醒全局调度等待者以重新判断是否退出。
  smq_cv.notify_all();
}

// 数据线程按批领取快照文件，最后一个在途线程负责正常完成通知。
void PeerReplayer::run_datasync(SnapshotDataSyncThread *data_replayer) {
  dout(10) << ": snapshot datasync replayer=" << data_replayer << dendl;

  /* The m_stopping is made atomic and m_lock is no longer required for state
   * change or access. Hence data sync thread can get rid of waiting for is_stopping
   * using m_lock
   */
  while (true) {
    bool shutdown = false;
    bool blocklist = false;
    std::shared_ptr<SyncMechanism> syncm;
    {
      // 选择任务与增加在途计数受同一全局锁保护。
      std::unique_lock lock(smq_lock);
      dout(20) << ": snapshot data replayer waiting for syncm to process" << dendl;
      while (true) {
        // 条件等待最多两秒，无任务时定期检查客户端隔离。
        bool ready = smq_cv.wait_for(lock, 2s, [this, &syncm] {
                // 谓词本身会尝试领取任务，成功时已增加在途数。
                syncm = pick_next_syncm_and_mark();
                return is_stopping() || syncm != nullptr;
                });
        // immediate shutdown - predicate is true
        // 停机优先于已选任务，以专用错误通知队列退避。
        if (is_stopping()) {
          dout(5) << ": exiting snapshot data replayer=" << data_replayer
                  << " as mirroring is shutting down" << dendl;
          shutdown = true;
          mark_and_notify_syncms_to_backoff(-EINPROGRESS);
          break;
        }
        // work available - predicate is true
        // 已有可用任务就离开等待循环。
        if (ready)
          break;
        // Timed wake up path - blocklist check
        // 等待超时后发现隔离则标记整个队列并退出。
        if (m_fs_mirror->is_blocklisted()) {
          dout(5) << ": exiting snapshot data replayer=" << data_replayer
                  << " as client is blocklisted" << dendl;
          blocklist = true;
          mark_and_notify_syncms_to_backoff(-EBLOCKLISTED);
          break;
        }
        // otherwise timeout occured, nothing to do - loop again
      }

      // 全局退出不进入常规文件处理和出队流程。
      if (shutdown || blocklist) {
        break; //exit
      }
      // syncm is gauranteed to be non-null because of the predicate used in above wait.
      dout(20) << ": snapshot data replayer woke up! syncm=" << syncm << dendl;
    }

    /*  - FHandles are not thread safe, so don't use FHandles from SyncMechanism, open them locally here.
     *  - On crawl error, don't open handles as other threads could have dequeued syncm and notified
     *    crawler resulting in unregister of dir_root.
     */
    int r = 0;
    FHandles fh;
    bool handles_opened = false;
    // 扫描已失败时跳过打开，目录可能已进入注销路径。
    const bool crawl_error = syncm->get_crawl_error();
    if (!crawl_error) {
      // 本批独立打开两侧目录，前序消失可改变本线程的比较挂载，已入队的遍历策略不变。
      r = pre_sync_check_and_open_handles(std::string(syncm->get_m_dir_root()),
                                          syncm->get_m_current(), syncm->get_m_prev(), &fh);
      if (r < 0) {
        dout(5) << ": open_handles failed, cannot proceed sync: " << cpp_strerror(r)
                << " dir_root=" << syncm->get_m_dir_root() << "syncm=" << syncm << dendl;
        // 打开失败先发布数据错误，仍须执行后面的批次收尾。
        syncm->set_datasync_error(r); //don't do continue, as it needs to go through dequeue/notify logic
      } else {
        handles_opened = true;
      }
    }

    // Wait on data sync queue for entries to process
    // 每次领到快照时读取本批文件数上限。
    uint64_t batch = get_datasync_files_per_batch();
    SyncEntry entry;
    //Only batch if distribute datasync threads config is enabled
    // 开启分摊时按批让出任务，关闭时持续取项直到队列返回假。
    while ((!distribute_datasync_threads || batch--) && syncm->pop_dataq_entry(entry)) {
      // 没有可信基线时默认同时复制内容和属性。
      bool need_data_sync = true;
      bool need_attr_sync = true;
      if (entry.sync_check) {
        // 允许比较时再根据两侧状态缩小本次操作范围。
        r = should_sync_entry(entry.epath, entry.stx, fh,
                              &need_data_sync, &need_attr_sync);
        if (r < 0) {
          dout(5) << ": should_sync_entry failed, cannot proceed sync: " << cpp_strerror(r)
                  << " dir_root=" << syncm->get_m_dir_root() << " epath=" << entry.epath << dendl;
          // 比较失败将错误留给扫描线程，停止当前批次。
          syncm->set_datasync_error(r);
          break;
        }
      }

      dout(5) << ": syncm=" << syncm << " entry=" << entry.epath << " data_sync="
	      << need_data_sync << " attr_sync=" << need_attr_sync << dendl;
      // 两项均未变化时直接取下一项，无需打开目标文件。
      if (need_data_sync || need_attr_sync) {
        // 将本线程的句柄和两项判断一起传给文件操作。
        r = remote_file_op(syncm, std::string(syncm->get_m_dir_root()),
                           entry.epath, entry.stx, entry.sync_check, fh,
                           need_data_sync, need_attr_sync);
        if (r < 0) {
          dout(5) << ": remote_file_op failed, cannot proceed sync: " << cpp_strerror(r)
                  << " dir_root=" << syncm->get_m_dir_root() << " epath=" << entry.epath << dendl;
          // 数据或属性失败都阻止正常创建本次快照。
          syncm->set_datasync_error(r);
          break;
        }
      }
      dout(10) << ": done for epath=" << entry.epath << " syncm=" << syncm << dendl;
    }

    // Close fds
    // 仅回收本线程成功打开的描述符，远端根仍由注册项管理。
    if (handles_opened) {
      ceph_close(m_local_mount, fh.c_fd);
      ceph_close(fh.p_mnt, fh.p_fd);
    }

    // Dequeue syncm object after processing
    {
      // 按全局队列再单任务的顺序加锁，使出队判断和名额归还不可分割。
      std::unique_lock smq_l1(smq_lock);
      std::unique_lock sdq_l1(syncm->get_sdq_lock());
      // backoff ?
      const bool syncm_backoff = syncm->get_backoff_unlocked();
      int syncm_errno = syncm->get_datasync_errno_unlocked();
      // 全局退避直接退出，跳过下方出队与计数递减，单目录取消仍走常规收尾。
      if (syncm_backoff && syncm_errno != -ECANCELED) {
        notify_all_syncms_to_backoff(); //shutdown/blocklist
        dout(5) << ": exiting snapshot data replayer=" << data_replayer
                << " as client is blocklisted or mirroring is shutting down, error=" << syncm_errno << dendl;
        break; // exit
      }
      // 计数包含当前线程，等于一才有资格执行最终通知。
      const bool last_in_flight_syncm = syncm->get_in_flight_unlocked() == 1;
      const bool crawl_finished = syncm->get_crawl_finished_unlocked();
      const bool sync_error =
        syncm->get_datasync_error_unlocked() ||
        syncm->get_crawl_error_unlocked();
      // 正常完成要求扫描结束且队列空，出错则无需继续排空文件。
      if (!syncm_q.empty() && last_in_flight_syncm && ((crawl_finished && syncm->is_dataq_empty_unlocked()) || sync_error)) {
        // 错误任务可能已被移除，避免重复发送完成通知。
        if (sync_error && !is_syncm_active(syncm)){
          dout(20) << ": syncm object=" << syncm << " already dequeued" << dendl;
        } else {
          dout(20) << ": Dequeue syncm object=" << syncm << dendl;
          // 锁内设置完成谓词并唤醒扫描线程，后者还需检查两个阶段的结果。
          syncm->set_sync_finished_and_notify_unlocked(); // To wake up crawler thread waiting to take snapshot
          // 队首直接弹出，后排先完成时按对象身份删除。
          if (syncm_q.front() == syncm) {
            syncm_q.pop_front();
          } else { // if syncms in the middle finishes first
            remove_syncm(syncm);
          }
          dout(20) << ": syncm_q after removal " << syncm_q << dendl;
          // 队列长度变化后唤醒其他线程重新计算可用份额。
          smq_cv.notify_all();
        }
      }
      // Decrement should be within this locked block where the comparison happens, moving outside faults inc/dec logic
      // 必须在判断最后一个在途线程的同一临界区内归还名额。
      syncm->dec_in_flight_unlocked();
    }
  } // outer while
}

std::string PeerReplayer::format_time(double total_seconds_d) {
    // Round to nearest second
    uint64_t total_seconds = static_cast<uint64_t>(std::llround(total_seconds_d));

    uint64_t days = total_seconds / 86400;
    total_seconds %= 86400;

    uint64_t hours = total_seconds / 3600;
    total_seconds %= 3600;

    uint64_t minutes = total_seconds / 60;
    uint64_t seconds = total_seconds % 60;

    std::ostringstream oss;

    if (days > 0) {
        oss << days << "d "
            << std::setw(2) << std::setfill('0') << hours   << "h "
            << std::setw(2) << std::setfill('0') << minutes << "m "
            << std::setw(2) << std::setfill('0') << seconds << "s";
    } else if (hours > 0) {
        oss << hours << "h "
            << std::setw(2) << std::setfill('0') << minutes << "m "
            << std::setw(2) << std::setfill('0') << seconds << "s";
    } else if (minutes > 0) {
        oss << minutes << "m "
            << std::setw(2) << std::setfill('0') << seconds << "s";
    } else {
        oss << seconds << "s";
    }

    return oss.str();
}

std::string PeerReplayer::format_bytes(double bytes) {
  static constexpr double KiB = 1024.0;
  static constexpr double MiB = KiB * 1024.0;
  static constexpr double GiB = MiB * 1024.0;
  static constexpr double TiB = GiB * 1024.0;
  static constexpr double PiB = TiB * 1024.0;

  std::ostringstream out;
  out << std::fixed << std::setprecision(2);

  if (bytes >= PiB) {
    out << (bytes / PiB) << " PiB";
  } else if (bytes >= TiB) {
    out << (bytes / TiB) << " TiB";
  } else if (bytes >= GiB) {
    out << (bytes / GiB) << " GiB";
  } else if (bytes >= MiB) {
    out << (bytes / MiB) << " MiB";
  } else if (bytes >= KiB) {
    out << (bytes / KiB) << " KiB";
  } else {
    out << bytes << " B";
  }
  return out.str();
};

double PeerReplayer::compute_eta(const PeerReplayer::SnapSyncStat& sync_stat) {
  // mlock is held by the caller

  static constexpr uint64_t MIN_FILES_SAMPLE = 25;
  static constexpr uint64_t MIN_BYTES_SAMPLE = 1ULL * 16 * 1024 * 1024; // 16MiB

  double read_time = sync_stat.read_time_sec;
  double write_time = sync_stat.write_time_sec;
  double bytes_read = sync_stat.bytes_read;
  double bytes_written = sync_stat.bytes_written;
  uint64_t files_started = sync_stat.files_started;
  uint64_t files_synced = sync_stat.sync_files;
  double read_bps = read_time > 0 ?  bytes_read / read_time : 0;
  double write_bps = write_time > 0 ?  bytes_written / write_time : 0;
  uint64_t discovered_delta_bytes = sync_stat.discovered_delta_bytes;
  uint64_t synced_bytes = sync_stat.actual_sync_bytes;
  uint64_t file_synced_bytes = sync_stat.sync_bytes;
  uint64_t total_files = sync_stat.total_files;

  if (read_time == 0 || write_time == 0)
    return -1.0; //Calculating
  if (files_synced < MIN_FILES_SAMPLE && file_synced_bytes < MIN_BYTES_SAMPLE)
    return -1.0; //Calculating


  if (sync_stat.snapdiff) {
    /* blockdiff :
     *   - total number of files with delta to be synced is known
     *   - delta of each file is unknown, the avg delta per file is estimated
     *   - effective bandwidth should accommodate blockdiff time
     *   - effective bandwidth is based on cumulative synced bytes and time taken, so
     *     it considers total average past performance and hence it is mostly pessimistic
     */
    double avg_delta_per_file = (double)discovered_delta_bytes / (double)files_started;
    double estimated_total_delta = avg_delta_per_file * total_files;
    double effective_bw = (double) sync_stat.blockdiff_sync_bytes / sync_stat.blockdiff_time_sec;

    uint64_t remaining =
        estimated_total_delta > synced_bytes
        ? static_cast<uint64_t>(estimated_total_delta - synced_bytes)
        : 0;

    if (effective_bw <= 0)
      return -1.0;
    return remaining / effective_bw;
  } else {
    /* full sync :
     *   -  effective bandwidth is mostly dependant on read and write, again
     *      it's cumulative, so prediction is based on average past performace.
     */
    uint64_t remaining = sync_stat.total_bytes - synced_bytes;
    double effective_bw = std::min(read_bps, write_bps);
    if (effective_bw <= 0)
      return -1.0; //Calculating
    return remaining / effective_bw;
  }
}

void PeerReplayer::dump_sync_stat(Formatter *f, const SnapSyncStat &sync_stat) {
  switch (get_dir_sync_state(sync_stat)) {
  case DirSyncState::Failed:
    f->dump_string("state", "failed");
    if (sync_stat.last_failed_reason) {
      f->dump_string("failure_reason", *sync_stat.last_failed_reason);
    }
    break;
  case DirSyncState::Idle:
    f->dump_string("state", "idle");
    break;
  case DirSyncState::Syncing:
    f->dump_string("state", "syncing");
    f->open_object_section("current_syncing_snap");
    f->dump_unsigned("id", (*sync_stat.current_syncing_snap).first);
    f->dump_string("name", (*sync_stat.current_syncing_snap).second);
    if (sync_stat.snapdiff)
      f->dump_string("sync-mode", "delta");
    else
      f->dump_string("sync-mode", "full");

    //avg read/write throughput
    double read_bps = sync_stat.read_time_sec > 0 ?
        sync_stat.bytes_read / sync_stat.read_time_sec : 0;
    double write_bps = sync_stat.write_time_sec > 0 ?
        sync_stat.bytes_written / sync_stat.write_time_sec : 0;
    f->dump_string("avg_read_throughput_bytes", format_bytes(read_bps) + "/s");
    f->dump_string("avg_write_throughput_bytes", format_bytes(write_bps) + "/s");

    f->open_object_section("crawl");
    if (sync_stat.crawl_finished) {
      f->dump_string("state", "completed");
      f->dump_string("duration", format_time(sync_stat.crawl_duration));
    } else {
      f->dump_string("state", "in-progress");
      auto cur_time = clock::now();
      sec_duration crawl_duration_till_now{0};
      crawl_duration_till_now = sec_duration(cur_time - sync_stat.crawl_start_time);
      f->dump_string("duration", format_time(crawl_duration_till_now.count()));
    }
    f->close_section(); //crawl
    if (sync_stat.datasync_queue_wait_duration ||
        sync_stat.datasync_queue_wait_start_time) {
      f->open_object_section("datasync_queue_wait");
      if (sync_stat.datasync_queue_wait_duration) {
        f->dump_string("state", "completed");
        f->dump_string("duration",
                       format_time(*sync_stat.datasync_queue_wait_duration));
      } else {
        f->dump_string("state", "waiting");
        auto cur_time = clock::now();
        sec_duration dq_wait{0};
        dq_wait = sec_duration(cur_time - *sync_stat.datasync_queue_wait_start_time);
        f->dump_string("duration", format_time(dq_wait.count()));
      }
      f->close_section();
    }
    f->open_object_section("bytes");
    f->dump_string("sync_bytes", format_bytes(sync_stat.sync_bytes));
    f->dump_string("total_bytes", format_bytes(sync_stat.total_bytes));
    if (sync_stat.total_bytes > 0) {
      double sync_pct = (static_cast<double>(sync_stat.sync_bytes) * 100.0) / sync_stat.total_bytes;
      std::ostringstream os;
      os << std::fixed << std::setprecision(2) << sync_pct << "%";
      f->dump_string("sync_percent", os.str());
    }
    f->close_section(); //bytes
    f->open_object_section("files");
    f->dump_unsigned("sync_files", sync_stat.sync_files);
    f->dump_unsigned("total_files", sync_stat.total_files);
    if (sync_stat.total_files > 0) {
      double sync_file_pct = (static_cast<double>(sync_stat.sync_files) * 100.0) / sync_stat.total_files;
      std::ostringstream os;
      os << std::fixed << std::setprecision(2) << sync_file_pct << "%";
      f->dump_string("sync_percent", os.str());
    }
    f->close_section(); //files
    double eta = compute_eta(sync_stat);
    if (eta == -1.0)
      f->dump_string("eta", "calculating...");
    else
      f->dump_string("eta", format_time(compute_eta(sync_stat)));
    f->close_section(); //current_syncing_snap
    break;
  }
  if (sync_stat.last_synced_snap) {
    f->open_object_section("last_synced_snap");
    f->dump_unsigned("id", (*sync_stat.last_synced_snap).first);
    f->dump_string("name", (*sync_stat.last_synced_snap).second);
    if (sync_stat.last_sync_crawl_duration) {
      f->dump_string("crawl_duration", format_time(*sync_stat.last_sync_crawl_duration));
    }
    if (sync_stat.last_sync_datasync_queue_wait_duration) {
      f->dump_string("datasync_queue_wait_duration",
                     format_time(*sync_stat.last_sync_datasync_queue_wait_duration));
    }
    if (sync_stat.last_sync_duration) {
      f->dump_string("sync_duration", format_time(*sync_stat.last_sync_duration));
    }
    if (!sync_stat.last_synced.is_zero()) {
      // ISO-8601 local time with offset (matches utime_t::localtime / mgr format)
      f->dump_string("sync_time_stamp", stringify(sync_stat.last_synced));
    }
    if (sync_stat.last_sync_bytes) {
      f->dump_string("sync_bytes", format_bytes(*sync_stat.last_sync_bytes));
    }
    if (sync_stat.last_sync_files) {
      f->dump_unsigned("sync_files", *sync_stat.last_sync_files);
    }
    f->close_section();
  }
  f->dump_unsigned("snaps_synced", sync_stat.synced_snap_count);
  f->dump_unsigned("snaps_deleted", sync_stat.deleted_snap_count);
  f->dump_unsigned("snaps_renamed", sync_stat.renamed_snap_count);
}

void PeerReplayer::peer_status(Formatter *f) {
  std::scoped_lock locker(m_lock);
  f->open_object_section("stats");
  f->open_object_section("metrics");
  for (auto &[dir_root, sync_stat] : m_snap_sync_stats) {
    f->open_object_section(dir_root);
    f->open_object_section("peer");
    f->open_object_section(m_peer.uuid);
    dump_sync_stat(f, sync_stat);
    f->close_section(); // peer uuid
    f->close_section(); // peer
    f->close_section(); // dir_root
  }
  f->close_section(); // metrics
  f->close_section(); // stats
}

void PeerReplayer::reopen_logs() {
  std::scoped_lock locker(m_lock);

  if (m_remote_cluster) {
    reinterpret_cast<CephContext *>(m_remote_cluster->cct())->reopen_logs();
  }
}

} // namespace mirror
} // namespace cephfs
