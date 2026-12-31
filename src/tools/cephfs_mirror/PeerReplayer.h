// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_PEER_REPLAYER_H
#define CEPHFS_MIRROR_PEER_REPLAYER_H

#include "common/Clock.h"
#include "common/Formatter.h"
#include "common/Thread.h"
#include "include/utime.h"
#include "mds/FSMap.h"
#include "ServiceDaemon.h"
#include "Types.h"
#include "json_spirit/json_spirit.h"
#include "Checkpoint.h"

#include <deque>
#include <functional>
#include <map>
#include <queue>
#include <set>
#include <stack>
#include <string>
#include <vector>

#include <boost/optional.hpp>

namespace cephfs {
namespace mirror {

// 上层镜像器分配目录并提供本地客户端隔离状态。
class FSMirror;
class PeerReplayerAdminSocketHook;

// 为一个对端轮转同步目录，扫描线程与文件复制线程共享快照任务。
class PeerReplayer {
public:
  // 初始目录按值保存，本地挂载由上层提供，远端挂载在初始化时建立。
  PeerReplayer(CephContext *cct, FSMirror *fs_mirror,
               RadosRef local_cluster, const Filesystem &filesystem,
               const Peer &peer, const std::set<std::string, std::less<>> &directories,
               IoCtxRef local_ioctx, MountRef mount, ServiceDaemon *service_daemon);
  // 已启动的实例需要上层先调用停机接口回收线程。
  ~PeerReplayer();

  // initialize replayer for a peer
  // 恢复本地历史并启动工作线程，负值表示对端未成功启用。
  int init();

  // shutdown replayer for a peer
  // 首次调用等待工作线程并释放远端连接，按前缀清理统计前由 FSMirror 等待在途写入。
  void shutdown();

  // add a directory to mirror queue
  // 重复加入仍可触发下一轮检查点核对。
  void add_directory(std::string_view dir_root);

  // remove a directory from queue
  // 彻底移除才删除统计键，在途目录先请求取消再由持锁线程注销。
  void remove_directory(std::string_view dir_root, bool purging = false);

  // 提供清理整个源文件系统统计时使用的键前缀。
  static std::string sync_stat_omap_prefix(const Filesystem &filesystem);
  // 进一步限定对端，供移除该对端时批量清理。
  static std::string sync_stat_omap_prefix(const Filesystem &filesystem,
                                           const Peer &peer);

  // admin socket helpers
  void peer_status(Formatter *f);

  // reopen logs
  void reopen_logs();

private:
  // 远端快照靠此元数据键关联源编号，跨集群不能直接比较各自编号。
  inline static const std::string PRIMARY_SNAP_ID_KEY = "primary_snap_id";

  // 记录目录跨过连续失败阈值的累计次数。
  inline static const std::string SERVICE_DAEMON_FAILED_DIR_COUNT_KEY = "failure_count";
  // 记录已进入失败状态的目录成功恢复的累计次数。
  inline static const std::string SERVICE_DAEMON_RECOVERED_DIR_COUNT_KEY = "recovery_count";

  // 回放参数先存快照名再存源编号，顺序与统计字段相反。
  using Snapshot = std::pair<std::string, uint64_t>;

  // file descriptor "triplet" for synchronizing a snapshot
  // w/ an added MountRef for accessing "previous" snapshot.
  // 每个线程独立打开源和比较目录，第三个描述符借自同一个目录注册项。
  struct FHandles {
    // open file descriptor on the snap directory for snapshot
    // currently being synchronized. Always use this fd with
    // @m_local_mount.
    // 从当前源快照根解析所有待复制路径。
    int c_fd;

    // open file descriptor on the "previous" snapshot or on
    // dir_root on remote filesystem (based on if the snapshot
    // can be used for incremental transfer). Always use this
    // fd with p_mnt which either points to @m_local_mount (
    // for local incremental comparison) or @m_remote_mount (
    // for remote incremental comparison).
    // 比较侧的目录根，必须在下方记录的挂载上使用和关闭。
    int p_fd;
    // 实际选定的挂载也决定扫描线程采取哪一种比较策略。
    MountRef p_mnt;

    // open file descriptor on dir_root on remote filesystem.
    // Always use this fd with @m_remote_mount.
    // 远端工作树的定位起点，锁和描述符留到注销时统一释放。
    int r_fd_dir_root;
  };

  // 与停机时发布的原子标志配对，队列等待者无需为此获取目录锁。
  bool is_stopping() {
    return m_stopping.load(std::memory_order_acquire);
  }

  // 预声明回放类型，实际扫描入口见下方线程类。
  struct Replayer;
  // 每次领取一个目录，负责遍历、等待复制结果和创建快照。
  class SnapshotReplayerThread : public Thread {
  public:
    // 线程借用对端实例，生命周期由实例的线程容器管理。
    SnapshotReplayerThread(PeerReplayer *peer_replayer)
      : m_peer_replayer(peer_replayer) {
    }

    // 把自身传给扫描循环，远端锁需要此线程的身份。
    void *entry() override {
      m_peer_replayer->run(this);
      return 0;
    }

  private:
    // 停机汇合完成前回放器须保持有效。
    PeerReplayer *m_peer_replayer;
  };

  // 用栈对象统计已进入且尚未退出的数据线程。
  class SnapshotDataSyncThreadGuard {
  public:
    // 线程入口只登记一次，计数不承担队列状态的发布。
    explicit SnapshotDataSyncThreadGuard(PeerReplayer *peer_replayer)
      : m_peer_replayer(peer_replayer) {
      m_peer_replayer->m_active_datasync_threads.fetch_add(1, std::memory_order_relaxed);
    }

    // 从消费循环任一路径返回都会撤销活动计数。
    ~SnapshotDataSyncThreadGuard() {
      m_peer_replayer->m_active_datasync_threads.fetch_sub(1, std::memory_order_relaxed);
    }

    // 禁止复制，避免同一次登记触发多次递减。
    SnapshotDataSyncThreadGuard(const SnapshotDataSyncThreadGuard&) = delete;
    SnapshotDataSyncThreadGuard& operator=(const SnapshotDataSyncThreadGuard&) = delete;

  private:
    // 指向拥有活动线程计数的回放器。
    PeerReplayer* m_peer_replayer;
  };

  // 从多个快照的文件队列中领取复制任务。
  class SnapshotDataSyncThread : public Thread {
  public:
    // 所有数据线程共享所属实例的调度队列。
    SnapshotDataSyncThread(PeerReplayer *peer_replayer)
      : m_peer_replayer(peer_replayer) {
    }

    // 活动计数覆盖整个消费循环，包括退避通知阶段。
    void *entry() override {
      SnapshotDataSyncThreadGuard guard(m_peer_replayer); //active thread counter
      m_peer_replayer->run_datasync(this);
      return 0;
    }

  private:
    // 借用实例以取得挂载、配置和快照队列。
    PeerReplayer *m_peer_replayer;
  };

  // 将周期写回和检查点核对从目录扫描中分离。
  class TickThread : public Thread {
  public:
    // 绑定需要定期采集目录状态的对端。
    explicit TickThread(PeerReplayer *peer_replayer)
      : m_peer_replayer(peer_replayer) {
    }

    // 进入可由停止标记唤醒的定时循环。
    void *entry() override {
      m_peer_replayer->run_tick();
      return 0;
    }

  private:
    // 上层在回收实例之前等待周期线程退出。
    PeerReplayer *m_peer_replayer;
  };

  // 一项注册对应一个已取得远端排他锁的目录。
  struct DirRegistry {
    // 负值表示尚未接管持锁描述符。
    int fd = -1;
    // 移除请求在目录锁内置位，正在复制的线程据此退避。
    bool canceled = false;
    // 解锁时从原扫描线程取得与加锁时一致的拥有者编号。
    SnapshotReplayerThread *replayer;
  };

  // 遍历栈与文件队列共用条目，只有目录帧才持有游标。
  struct SyncEntry {
    // 相对于本轮快照根或远端工作根的路径。
    std::string epath;
    // 普通目录遍历使用此流，与差异游标按标记择一使用。
    ceph_dir_result *dirp; // valid for directories
    // 差异遍历使用的客户端游标，普通目录构造路径不填充它。
    ceph_snapdiff_info info;
    // 保存入栈或入队时取得的类型、长度和属性。
    struct ceph_statx stx;
    // set by incremental sync _after_ ensuring missing entries
    // in the currently synced snapshot have been propagated to
    // the remote filesystem.
    // 为真表示本层删除扫描已执行，回到父层时可直接继续读。
    bool remote_synced = false;
    // includes parent dentry purge
    // 此路径或祖先已被清空或替换，后代不能依赖旧快照。
    bool purged_or_itype_changed = false;
    // 指定应调用普通目录接口还是快照差异接口。
    bool is_snapdiff = false;
    // 为假时跳过基线比较，普通文件直接走整文件复制。
    bool sync_check = true;

    // 先构造输出槽，成功取项后才读取有效字段。
    SyncEntry() {
    }

    // 仅带路径和属性的叶子，可用于清理栈或普通文件队列。
    SyncEntry(std::string_view path,
              const struct ceph_statx &stx)
      : epath(path),
        stx(stx) {
    }
    // 增量遍历显式传入是否允许利用旧项做比较。
    SyncEntry(std::string_view path,
              const struct ceph_statx &stx,
	      bool sync_check)
      : epath(path),
        stx(stx),
	sync_check(sync_check) {
    }
    // 保存普通目录流，返回本层时可从原游标继续读取。
    SyncEntry(std::string_view path,
              ceph_dir_result *dirp,
              const struct ceph_statx &stx)
      : epath(path),
        dirp(dirp),
        stx(stx) {
    }
    // 保存差异游标并切换读取及正常关闭方式。
    SyncEntry(std::string_view path,
              const ceph_snapdiff_info &info,
              const struct ceph_statx &stx)
      : epath(path),
        info(info),
        stx(stx) {
      is_snapdiff = true;
    }

    // 依据保存的文件类型决定递归还是按叶子处理。
    bool is_directory() const {
      return S_ISDIR(stx.stx_mode);
    }

    // 返回的是已同步标志，调用处取反后才执行本层清理。
    bool needs_remote_sync() const {
      return remote_synced;
    }
    // 进入子树之前标记本层已核对远端旧项。
    void set_remote_synced() {
      remote_synced = true;
    }

    // 判断子项是否必须放弃前序基线。
    bool is_purged_or_itype_changed() const {
      return purged_or_itype_changed;
    }
    // 把重建状态传给后续访问该帧的遍历逻辑。
    void set_purged_or_itype_changed() {
      purged_or_itype_changed = true;
    }

    // 正常读目录及出栈时按此标记选择配对接口。
    bool sync_is_snapdiff() const {
      return is_snapdiff;
    }
  };

  // 每份快照独立维护遍历栈、文件队列和完成条件。
  class SyncMechanism {
  public:
    // 保存快照身份和目录副本，遍历句柄只在扫描线程中借用。
    explicit SyncMechanism(PeerReplayer& peer_replayer, std::string_view dir_root,
                           MountRef local, MountRef remote, FHandles *fh,
                           const Peer &peer, /* keep dout happy */
                           const Snapshot &current, boost::optional<Snapshot> prev);
    // 派生类清理遍历资源后可通过基类指针销毁。
    virtual ~SyncMechanism() = 0;

    // 根游标准备成功后才允许发布到全局调度队列。
    virtual int init_sync() = 0;

    // 负值表示遍历失败，正常返回空路径表示遍历完毕，文件由策略直接入队。
    virtual int get_entry(std::string *epath, struct ceph_statx *stx, bool *sync_check,
                          const std::function<int (const std::string&)> &dirsync_func,
                          const std::function<int (const std::string&)> &purge_func) = 0;

    // 在块描述有效期间同步回调复制，默认提供整文件区间。
    virtual int get_changed_blocks(const std::string &epath,
                                   const struct ceph_statx &stx, bool sync_check,
                                   const std::function<int (uint64_t, struct cblock *)> &callback);

    // 释放剩余游标并向消费者发布遍历结果及秒数。
    virtual void finish_crawl(int ret, double crawl_duration_secs) = 0;

    // 扫描线程移交一个非目录项并通知本快照的等待者。
    void push_dataq_entry(PeerReplayer::SyncEntry e);
    // 返回假时结束本批，普通收尾归还在途名额，全局退避则直接退出线程。
    bool pop_dataq_entry(PeerReplayer::SyncEntry &out);
    // 供全局调度锁内判断是否可分配线程，包含仅需收尾的任务。
    bool has_pending_work() const;
    // 标记不会继续生产文件，尚未确认所有写入完成。
    void mark_crawl_finished(int ret, double crawl_duration_secs);
    // 持有本任务锁时查询未领取的条目，不含在途文件。
    bool is_dataq_empty_unlocked() const {
      return m_sync_dataq.empty();
    }
    // 在任务锁内判断生产者是否已结束。
    bool get_crawl_finished_unlocked() {
      return m_crawl_finished;
    }
    // 加锁记录错误标志和错误码，唤醒等待者由批次收尾等路径负责。
    void set_datasync_error(int err) {
      std::unique_lock lock(sdq_lock);
      m_datasync_error = true;
      m_datasync_errno = err;
    }
    // 已持本任务锁的退避路径直接写入错误，避免重复取锁。
    void set_datasync_error_unlocked(int err) {
      m_datasync_error = true;
      m_datasync_errno = err;
    }
    // 标记需要退出消费循环的全局退避。
    void mark_backoff_unlocked() {
      m_backoff = true;
    }
    // 批次收尾时据此区分全局退出与单任务失败。
    bool get_backoff_unlocked() {
      return m_backoff;
    }
    // 在任务锁内检查数据阶段是否已报错。
    bool get_datasync_error_unlocked() {
      return m_datasync_error;
    }
    // 等待返回后重新取锁读取数据阶段留下的错误码。
    int get_datasync_errno() {
      std::unique_lock lock(sdq_lock);
      return m_datasync_errno;
    }
    // 已持队列锁时读取错误码以区分取消和全局退出。
    int get_datasync_errno_unlocked() {
      return m_datasync_errno;
    }
    // 工作线程打开独立描述符前先检查扫描是否失败。
    bool get_crawl_error() {
      std::unique_lock lock(sdq_lock);
      return m_crawl_error;
    }
    // 收尾判断已在锁内，可直接读取扫描错误。
    bool get_crawl_error_unlocked() {
      return m_crawl_error;
    }
    // 分配任务时给当前线程预占名额，涵盖等待文件的时间。
    void inc_in_flight() {
      std::unique_lock lock(sdq_lock);
      ++m_in_flight;
    }
    // 在判定最后一个消费者的同一临界区归还名额。
    void dec_in_flight_unlocked() {
      --m_in_flight;
    }
    // 返回该快照已分配线程数，包含当前尚未归还的名额。
    int get_in_flight_unlocked() {
      return m_in_flight;
    }
    // 允许外层按全局队列锁在先的顺序组合两级锁。
    ceph::mutex& get_sdq_lock() {
      return sdq_lock;
    }
    // 返回任务持有的目录视图，不能越过任务生命周期。
    std::string_view get_m_dir_root() {
      return m_dir_root;
    }
    // 复制当前快照身份供工作线程独立打开和校验。
    Snapshot get_m_current() const {
      return m_current;
    }
    // 无前序时工作线程直接打开远端工作目录比较。
    boost::optional<Snapshot> get_m_prev() const {
      return m_prev;
    }
    // 先发布完成谓词再通知扫描线程，防止通知早于等待而丢失。
    void set_sync_finished_and_notify_unlocked() {
      m_sync_done = true;
      sdq_cv.notify_all();
    }
    // 仅唤醒等待者复查状态，不替代完成或错误标志。
    void sdq_cv_notify_all_unlocked() {
      sdq_cv.notify_all();
    }
    // 返回数据错误标志，扫描结果由调用方另外保留。
    bool wait_for_sync();

    // 创建或复用远端目录，并依次恢复属主、权限和时间。
    int remote_mkdir(const std::string &epath, const struct ceph_statx &stx);
  protected:
    // 借用所属实例的调度、退避和进度接口。
    PeerReplayer& m_peer_replayer;
    // It's not used in RemoteSync but required to be accessed in datasync threads
    // 持有目录路径副本，数据线程据此重新打开输入。
    std::string m_dir_root;
    // 本地挂载用于读取源快照或计算两份快照的差异。
    MountRef m_local;
    // 目标挂载用于修改工作树。
    MountRef m_remote;
    // 借自扫描函数栈的句柄组，数据线程自行准备另一组。
    FHandles *m_fh;
    // 保存对端身份供该任务辨识所属镜像关系。
    Peer m_peer;
    // 本次要在远端创建的源快照。
    Snapshot m_current;
    // 只有本地差异策略保留可比较的前序快照。
    boost::optional<Snapshot> m_prev;
    // 扫描线程私有的深度优先遍历栈。
    std::stack<PeerReplayer::SyncEntry> m_sync_stack;

    // 保护本快照的队列、在途计数、完成标志和错误码。
    mutable ceph::mutex sdq_lock;
    // 文件消费者和等待结果的扫描线程使用不同谓词共用此条件变量。
    ceph::condition_variable sdq_cv;
    // 按发现顺序存放尚未被数据线程取走的文件。
    std::queue<PeerReplayer::SyncEntry> m_sync_dataq;
    // 已领到此任务但未结束批次的线程数，不是剩余文件数。
    int m_in_flight = 0;
    // 生产者已停止入队，可能仍有文件排队或正在复制。
    bool m_crawl_finished = false;
    // 遍历失败时消费者应停止取项。
    bool m_crawl_error = false;
    // 最后一个在途线程可因队列耗尽或错误置位，等待方取走后复位。
    bool m_sync_done = false;
    // 数据错误可单独满足结果等待谓词。
    bool m_datasync_error = false;
    // 最近记录的数据阶段错误，初值零表示尚无错误。
    int m_datasync_errno = 0;
    // 停机或隔离时用于区分整组线程退避和普通任务结束。
    bool m_backoff = false;
    // 单调时钟记录第一次入队，空快照没有起点。
    boost::optional<monotime> m_first_dataq_push_time;
    // 多个消费者中只允许首次出队者上报等待耗时。
    bool m_datasync_queue_wait_reported = false;
  };

  // 扫描当前全树并逐层与远端实际内容对账。
  class RemoteSync : public SyncMechanism {
  public:
    // 比较侧为远端工作目录，无需本地前序快照。
    RemoteSync(PeerReplayer& peer_replayer, std::string_view dir_root,
               MountRef local, MountRef remote, FHandles *fh,
               const Peer &peer, /* keep dout happy */
               const Snapshot &current, boost::optional<Snapshot> prev);
    // 普通目录流由遍历路径显式关闭。
    ~RemoteSync();

    // 从当前快照根描述符建立目录流。
    int init_sync() override;

    // 首次进入每层先传播删除，再建子目录或投递文件。
    int get_entry(std::string *epath, struct ceph_statx *stx, bool *sync_check,
                  const std::function<int (const std::string&)> &dirsync_func,
                  const std::function<int (const std::string&)> &purge_func);

    // 清除普通遍历栈并发布扫描终态。
    void finish_crawl(int ret, double crawl_duration_secs);
  };

  // 对比两份本地快照，遇到不可复用的子树时切换为普通遍历。
  class SnapDiffSync : public SyncMechanism {
  public:
    // 调用者须传入已核验的前序快照。
    SnapDiffSync(PeerReplayer& peer_replayer, std::string_view dir_root, MountRef local,
                 MountRef remote, FHandles *fh, const Peer &peer, const Snapshot &current,
                 boost::optional<Snapshot> prev);
    // 差异游标由遍历结束路径管理。
    ~SnapDiffSync();

    // 在目录根建立前序到当前的差异流。
    int init_sync() override;

    // 按条目所属编号应用删除或投递当前内容。
    int get_entry(std::string *epeth, struct ceph_statx *stx, bool *sync_check,
                  const std::function<int (const std::string&)> &dirsync_func,
                  const std::function<int (const std::string&)> &purge_func);

    // 可用基线且超过阈值时分批回调变化块，纯长度变化也要通知。
    int get_changed_blocks(const std::string &epath,
                           const struct ceph_statx &stx, bool sync_check,
                           const std::function<int (uint64_t, struct cblock *)> &callback);

    // 清理中断时残留的栈帧并通知数据线程。
    void finish_crawl(int ret, double crawl_duration_secs);

  private:
    // 传入真表示旧子树失效，输出普通目录帧。
    int init_directory(const std::string &epath,
                       const struct ceph_statx &stx, bool pic, SyncEntry *se);
    // 统一输出条目名和所属编号，零表示本层耗尽。
    int next_entry(SyncEntry &entry, std::string *e_name, snapid_t *snapid);
    // 正常出栈时按帧类型关闭对应的客户端游标。
    void fini_directory(SyncEntry &entry);

    // 按父相对路径保存已删除的子名，识别同一轮中的同名重建。
    std::map<std::string, std::set<std::string>> m_deleted;
  };

  // stats sent to service daemon
  // 在目录锁内累计本实例向服务守护进程上报的状态转移。
  struct ServiceDaemonStats {
    // 每次首次跨过阈值时递增，恢复时不回减。
    uint64_t failed_dir_count = 0;
    // 只有此前达到失败阈值的目录才累计恢复次数。
    uint64_t recovered_dir_count = 0;
  };

  // 每个目录独立保存失败退避依据、快照身份和本轮进度。
  struct SnapSyncStat {
    // 成功一轮后清零，未达到阈值也会累加。
    uint64_t nr_failures = 0; // number of consecutive failures
    // 最近失败的单调时刻，达到阈值后用于判断重试冷却。
    boost::optional<monotime> last_failed; // lat failed timestamp
    // 可选的具体失败原因，恢复时一并清除。
    boost::optional<std::string> last_failed_reason;
    // 达到阈值后限制重试频率，仍允许再次调度。
    bool failed = false; // hit upper cap for consecutive failures
    // 已完成的源编号和名称，可能来自历史摘要或远端核对。
    boost::optional<std::pair<uint64_t, std::string>> last_synced_snap;
    // 正在尝试的源编号和名称，同步失败时清除此项并保留上次成功摘要。
    boost::optional<std::pair<uint64_t, std::string>> current_syncing_snap;
    // 本实例在此目录成功新建的远端快照数。
    uint64_t synced_snap_count = 0;
    // 已成功传播的快照删除次数。
    uint64_t deleted_snap_count = 0;
    // 已成功传播的快照改名次数。
    uint64_t renamed_snap_count = 0;
    // 最近成功的墙钟时间，零值表示没有可用时间。
    utime_t last_synced;
    // 本轮成功时取起止时刻分别截到整秒后的差值，恢复历史时直接读秒数。
    boost::optional<double> last_sync_duration;
    // 上次成功同步中扫描所用秒数。
    boost::optional<double> last_sync_crawl_duration;
    // 上次成功同步的首项排队秒数，空快照记零。
    boost::optional<double> last_sync_datasync_queue_wait_duration;
    // 保存上次完成的逻辑字节数，区别于差异块实写量。
    boost::optional<uint64_t> last_sync_bytes; //last sync bytes for display in status
    // 上次实际执行文件操作并完成的条目数。
    boost::optional<uint64_t> last_sync_files; //last num of sync files for display in status
    // 本轮按已复制普通文件的完整长度累计。
    uint64_t sync_bytes = 0; //sync bytes counter, independently for each directory sync.
    // 本轮已入队条目的逻辑长度之和。
    uint64_t total_bytes = 0; //total bytes counter, independently for each directory sync.
    // 已完成文件操作的条目数，包含只恢复属性的项。
    uint64_t sync_files = 0; //sync files counter, independently for each directory sync.
    // 扫描已投递的条目数，可能包含比较后跳过的文件。
    uint64_t total_files = 0; //total files counter, independently for each directory sync.
    // 标识实际选用的目录策略，增量策略仍可能复制整文件。
    bool snapdiff = false; // RemoteSync/Snapdiff aka full/delta
    // 仅表示遍历结束，不代表远端快照已创建。
    bool crawl_finished = false; // crawl_state - in-progress/completed
    // 当前遍历开始的单调时刻。
    clock::time_point crawl_start_time; // to show current crawl duration if crawl is in progress
    // 本轮遍历和同步目录操作共用的秒数。
    double crawl_duration = 0.0; // time taken to complete the crawl, includes a few entry operation like mkdir as well
    // actual io accounting
    // 以向量读实际返回的字节数累计。
    uint64_t bytes_read = 0; //actual bytes read counter, independently for each directory sync.
    // 以远端向量写实际返回的字节数累计。
    uint64_t bytes_written = 0; //actual bytes written counter, independently for each directory sync.
    // 各批读取调用耗时之和，单位为秒。
    double read_time_sec = 0.0; //actual read time in seconds counter, independently for each directroy sync.
    // 各批写入调用耗时之和，单位为秒。
    double write_time_sec = 0.0; //actual write time in seconds counter, independently for each directroy sync.
    // eta related
    // files_started will be ahead of sync_files as it's incremented just after delta discovery
    // 复制回调开始次数，同一文件多批回调可重复计入。
    uint64_t files_started = 0; //files picked up for sync counter, independently for each directory sync.
    // 随每次成功写入增加的字节数。
    uint64_t actual_sync_bytes = 0; //actual bytes synced using delta, counter, independently for each directory sync.
    // 接收复制回调上报的累计区间长度，多块时会重复计入前面的长度。
    uint64_t discovered_delta_bytes = 0; //discovered delta bytes counter, independently for each directory sync.
    // 增量策略成功处理的区间字节量，含回退整文件的情况。
    uint64_t blockdiff_sync_bytes = 0; //actual bytes synced using SnapDiff/blockdiff counter
    // 块枚举与复制回调计入的耗时，单位为秒。
    double blockdiff_time_sec = 0.0; //actual sync time using SnapDiff/blockdiff counter
    // 首项入队至首次出队的秒数，确定后不再覆盖。
    boost::optional<double> datasync_queue_wait_duration; // first data_q push to first pop (final)
    // 首项尚未出队时保留的单调时间起点。
    boost::optional<monotime> datasync_queue_wait_start_time; // until first pop; for in-progress display
  };

  // 按在途快照和失败阈值归纳目录当前状态。
  enum class DirSyncState {
    // 没有正在同步的快照且未达到失败阈值。
    Idle,
    // 当前已选定一份待同步快照。
    Syncing,
    // 暂无在途快照且连续失败达到阈值。
    Failed,
  };

  // 重试期间即使失败标志仍在，也优先反映当前同步。
  static DirSyncState get_dir_sync_state(const SnapSyncStat &sync_stat) {
    if (sync_stat.current_syncing_snap) {
      return DirSyncState::Syncing;
    }
    if (sync_stat.failed) {
      return DirSyncState::Failed;
    }
    return DirSyncState::Idle;
  }

  // 调用方持有目录锁，按整轮失败更新冷却起点和阈值状态。
  void _inc_failed_count(const std::string &dir_root) {
    auto max_failures = g_ceph_context->_conf.get_val<uint64_t>(
    "cephfs_mirror_max_consecutive_failures_per_directory");
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    // 每次失败都刷新时间，包括已进入失败状态后的重试。
    sync_stat.last_failed = clock::now();
    // 先增加连续次数，只有首次达到阈值才累计失败事件。
    if (++sync_stat.nr_failures >= max_failures && !sync_stat.failed) {
      sync_stat.failed = true;
      ++m_service_daemon_stats.failed_dir_count;
      // 按文件系统和对端发布累计值，连续失败不会重复上报同一事件。
      m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, m_peer,
                                                     SERVICE_DAEMON_FAILED_DIR_COUNT_KEY,
                                                     m_service_daemon_stats.failed_dir_count);
    }
  }
  // 成功轮次结束时在目录锁内清除失败记录。
  void _reset_failed_count(const std::string &dir_root) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    // 只有曾进入失败状态才产生一次恢复事件。
    if (sync_stat.failed) {
      ++m_service_daemon_stats.recovered_dir_count;
      // 向服务守护进程发布对端累计恢复次数。
      m_service_daemon->add_or_update_peer_attribute(m_filesystem.fscid, m_peer,
                                                     SERVICE_DAEMON_RECOVERED_DIR_COUNT_KEY,
                                                     m_service_daemon_stats.recovered_dir_count);
    }
    // 即使此前未达到阈值，也要切断连续失败序列。
    sync_stat.nr_failures = 0;
    sync_stat.failed = false;
    sync_stat.last_failed = boost::none;
    sync_stat.last_failed_reason = boost::none;
  }

  // 快照身份改变时撤销旧快照的时间和工作量，保留目录累计次数。
  void _reset_last_synced_snap_stat(const std::string &dir_root) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.last_synced = utime_t();
    sync_stat.last_sync_duration.reset();
    sync_stat.last_sync_crawl_duration.reset();
    sync_stat.last_sync_datasync_queue_wait_duration.reset();
    sync_stat.last_sync_bytes.reset();
    sync_stat.last_sync_files.reset();
  }

  // 以远端枚举到的快照身份校正本地历史。
  void reconcile_last_synced_snap(const std::string &dir_root, uint64_t snap_id,
                                  const std::string &snap_name) {
    // 身份比较和重置放在同一目录锁内，避免周期线程复制到半份摘要。
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    // 编号和名称都相同才保留原有统计。
    if (sync_stat.last_synced_snap &&
        sync_stat.last_synced_snap->first == snap_id &&
        sync_stat.last_synced_snap->second == snap_name) {
      return;
    }
    // 身份不同先清除不再匹配的时间与工作量。
    _reset_last_synced_snap_stat(dir_root);
    // 只登记观察到的身份，不增加本轮成功次数。
    _set_last_synced_snap(dir_root, snap_id, snap_name);
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_last_sync_perf_counters(dir_perf, sync_stat);
    }
  }

  // 清零单份快照的进度，目录历史和失败序列另行管理。
  void _reset_sync_stat(const std::string &dir_root) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.sync_bytes = 0;
    sync_stat.total_bytes = 0;
    sync_stat.sync_files = 0;
    sync_stat.total_files = 0;
    sync_stat.snapdiff = false;
    sync_stat.crawl_finished = false;
    // 重建计时起点，实际开始遍历时还会重新采样。
    sync_stat.crawl_start_time = clock::now();
    sync_stat.crawl_duration = 0.0;
    sync_stat.bytes_read = 0;
    sync_stat.bytes_written = 0;
    sync_stat.read_time_sec = 0.0;
    sync_stat.write_time_sec = 0.0;
    sync_stat.files_started = 0;
    sync_stat.actual_sync_bytes = 0;
    sync_stat.discovered_delta_bytes = 0;
    sync_stat.blockdiff_sync_bytes = 0;
    sync_stat.blockdiff_time_sec = 0.0;
    // 清除首项排队状态，避免下一份快照沿用旧等待时间。
    sync_stat.datasync_queue_wait_duration = boost::none;
    sync_stat.datasync_queue_wait_start_time = boost::none;
  }
  // 已持目录锁时同时推进历史身份并撤销进行中标志。
  void _set_last_synced_snap(const std::string &dir_root, uint64_t snap_id,
                            const std::string &snap_name) {
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.last_synced_snap = std::make_pair(snap_id, snap_name);
    sync_stat.current_syncing_snap = boost::none;
  }
  // 提供自行取得目录锁的历史身份更新入口。
  void set_last_synced_snap(const std::string &dir_root, uint64_t snap_id,
                            const std::string &snap_name) {
    std::scoped_lock locker(m_lock);
    _set_last_synced_snap(dir_root, snap_id, snap_name);
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_last_sync_perf_counters(dir_perf,
                                               m_snap_sync_stats.at(dir_root));
    }
  }
  // 在同一个临界区公布目标身份并重置本轮计数。
  void set_current_syncing_snap(const std::string &dir_root, uint64_t snap_id,
                                const std::string &snap_name) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.current_syncing_snap = std::make_pair(snap_id, snap_name);
    _reset_sync_stat(dir_root); //reset counters at the start of every snap sync
  }
  // 同步失败时放弃当前身份，不推进上次成功记录。
  void clear_current_syncing_snap(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.current_syncing_snap = boost::none;
  }
  // 远端删除成功后在目录锁内累计一次。
  void inc_deleted_snap(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    ++sync_stat.deleted_snap_count;
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_summary_perf_counters(dir_perf, sync_stat);
    }
  }
  // 远端改名成功后才累计，失败操作不计数。
  void inc_renamed_snap(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    ++sync_stat.renamed_snap_count;
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_summary_perf_counters(dir_perf, sync_stat);
    }
  }
  // 远端快照创建成功后，把本轮数据转为历史摘要。
  void set_last_synced_stat(const std::string &dir_root, uint64_t snap_id,
                            const std::string &snap_name, double duration) {
    // 更新期间排除周期采样，避免新身份与旧进度混合。
    std::scoped_lock locker(m_lock);
    _set_last_synced_snap(dir_root, snap_id, snap_name);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    // 完成时间使用墙钟，调用者传入的耗时以秒为单位。
    sync_stat.last_synced = ceph_clock_now();
    sync_stat.last_sync_duration = duration;
    sync_stat.last_sync_crawl_duration = sync_stat.crawl_duration;
    //For empty snapshot sync, datasync_queue_wait_duration is 0
    // 没有文件出队时以零秒保存首项等待时间。
    sync_stat.last_sync_datasync_queue_wait_duration =
      sync_stat.datasync_queue_wait_duration.value_or(0.0);
    sync_stat.last_sync_bytes = sync_stat.sync_bytes;
    sync_stat.last_sync_files = sync_stat.sync_files;
    // 成功次数跨快照累计，随后只重置本轮字段。
    ++sync_stat.synced_snap_count;
    _reset_sync_stat(dir_root);
    if (auto *dir_perf = find_directory_perf_counters(dir_root)) {
      update_directory_last_sync_perf_counters(dir_perf, sync_stat);
      update_directory_summary_perf_counters(dir_perf, sync_stat);
    }
  }
  // 记录最终采用的比较方式，可能与最初候选基线不同。
  void set_snapdiff(const std::string &dir_root, bool snapdiff) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.snapdiff = snapdiff;
  }
  // 记录扫描阶段结束及耗时，数据阶段可以仍在执行。
  void set_crawl_finished(const std::string &dir_root, bool state, double seconds) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.crawl_finished = state;
    sync_stat.crawl_duration = seconds;
  }
  // 登记首项入队的单调时刻。
  void set_datasync_queue_wait_start_time(const std::string &dir_root, monotime t) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    // 只允许没有起点也没有最终值的轮次开始计时。
    if (!sync_stat.datasync_queue_wait_start_time && !sync_stat.datasync_queue_wait_duration) {
      sync_stat.datasync_queue_wait_start_time = t;
    }
  }
  // 首次取到文件时固定排队秒数。
  void set_datasync_queue_wait_duration(const std::string &dir_root, double seconds) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    // 首项耗时一经写入就清除临时起点，后续消费者不覆盖。
    if (!sync_stat.datasync_queue_wait_duration) {
      sync_stat.datasync_queue_wait_duration = seconds;
      sync_stat.datasync_queue_wait_start_time = boost::none;
    }
  }
  // 在目录锁内汇总不同数据线程的块比较字节和秒数。
  void set_blockdiff_metrics(const std::string &dir_root, const uint64_t bd_syncbytes, const double bd_time) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.blockdiff_sync_bytes += bd_syncbytes;
    sync_stat.blockdiff_time_sec += bd_time;
  }
  // 按批汇入实际读写字节和各自耗时，区别于文件逻辑大小。
  void add_io(const std::string &dir_root, const uint64_t& br, const uint64_t bw,
              const double rt, const double wt) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.bytes_read += br;
    sync_stat.bytes_written += bw;
    sync_stat.read_time_sec += rt;
    sync_stat.write_time_sec += wt;
  }
  // 将传入的变化长度直接累加，不在此处去除重叠。
  void inc_delta_bytes(const std::string &dir_root, const uint64_t& b) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.discovered_delta_bytes += b;
  }
  // 按普通文件完整长度增加逻辑同步量。
  void inc_sync_bytes(const std::string &dir_root, const uint64_t& b) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.sync_bytes += b;
  }
  // 按每次远端实际写入量推进传输进度。
  void inc_actual_sync_bytes(const std::string &dir_root, const uint64_t& b) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.actual_sync_bytes += b;
  }
  // 每次进入复制回调时登记开始，早于打开文件。
  void inc_files_started(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.files_started++;
  }
  // 内容或属性操作成功后增加完成数。
  void inc_sync_files(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.sync_files++;
  }
  // 用实际进入遍历循环前的时刻替换初始化时间。
  void set_crawl_start_time(const std::string &dir_root) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.crawl_start_time = clock::now();
  }
  // 同一临界区累计新入队条目的长度和数量。
  void inc_total_bytes_files(const std::string &dir_root, const uint64_t& b) {
    std::scoped_lock locker(m_lock);
    auto &sync_stat = m_snap_sync_stats.at(dir_root);
    sync_stat.total_bytes += b;
    sync_stat.total_files++;
  }
  // 返回真时通过输出参数区分隔离、主动停机和单目录撤销。
  bool should_backoff(const std::string &dir_root, int *retval) {
    // 上层任一监听器报告隔离就优先返回，尚未检查停机和目录取消。
    if (m_fs_mirror->is_blocklisted()) {
      *retval = -EBLOCKLISTED;
      return true;
    }

    // 在目录锁内读取注册项，避免与取消置位和注销交错。
    std::scoped_lock locker(m_lock);
    // 停机使用单独的错误码，避免和客户端隔离混淆。
    if (is_stopping()) {
      // ceph defines EBLOCKLISTED to ESHUTDOWN (108). so use
      // EINPROGRESS to identify shutdown.
      *retval = -EINPROGRESS;
      return true;
    }
    // 调用时要求目录仍处于注册期间。
    auto &dr = m_registered.at(dir_root);
    // 单目录取消只中止该目录的回放，其他目录仍可工作。
    if (dr.canceled) {
      *retval = -ECANCELED;
      return true;
    }

    // 允许继续时同时清零调用者复用的结果变量。
    *retval = 0;
    return false;
  }

  // 扫描线程由实例独占并负责汇合。
  typedef std::vector<std::unique_ptr<SnapshotReplayerThread>> SnapshotReplayers;
  // 数据线程池独立配置，多个线程可服务同一快照。
  typedef std::vector<std::unique_ptr<SnapshotDataSyncThread>> SnapshotDataReplayers;

  // 提供快照路径配置和实例上下文。
  CephContext *m_cct;
  // 借用上层镜像器检查本地客户端是否已被隔离。
  FSMirror *m_fs_mirror;
  // 本地集群会话用于向监视器查询对端配置。
  RadosRef m_local_cluster;
  // 与上层共享底层上下文的本地镜像对象访问入口。
  IoCtxRef m_local_ioctx;
  // 源文件系统身份用于配置寻址和统计键分区。
  Filesystem m_filesystem;
  // 对端标识及其远端集群、客户端和文件系统参数。
  Peer m_peer;
  // probably need to be encapsulated when supporting cancelations
  // 目录锁下按根路径索引持锁任务，撤销后仍保留到注销。
  std::map<std::string, DirRegistry> m_registered;
  // 可轮转的候选目录表，暂时失败的目录仍在其中。
  std::vector<std::string> m_directories;
  // 按根路径保存当前和历史状态，活动目录移除时延后回收。
  std::map<std::string, SnapSyncStat> m_snap_sync_stats;
  // 等待持锁线程注销后删除统计键的路径集合。
  std::set<std::string> m_purging_directories;
  // 仅由 add_directory 填入，周期线程取走后即清空，核对失败不会自动重排。
  std::set<std::string> m_checkpoint_init_pending;
  // 借用源端挂载读取快照并更新检查点。
  MountRef m_local_mount;
  // 接收当前对端的累计失败及恢复次数。
  ServiceDaemon *m_service_daemon;
  PeerReplayerAdminSocketHook *m_asok_hook = nullptr;

  // 保护目录分派、注册及状态更新，扫描期间允许外部撤销。
  ceph::mutex m_lock;
  // 扫描线程和周期线程共用的定时等待与停机通知。
  ceph::condition_variable m_cond;
  // 远端集群连接保留至挂载释放之后。
  RadosRef m_remote_cluster;
  // 对端文件系统客户端承载工作树操作和目录排他锁。
  MountRef m_remote_mount;
  // 首个停机调用者置位，队列等待者可独立读取。
  std::atomic<bool> m_stopping{false};
  // 持有各扫描线程直到注销和退出完成。
  SnapshotReplayers m_replayers;

  // 数据线程容器大小参与计算每个快照的线程份额。
  SnapshotDataReplayers m_data_replayers;
  // 唯一的周期工作线程，尚未创建时为空。
  std::unique_ptr<TickThread> m_tick_thread;
  // 实际进入消费循环的线程数，用于退避广播判断。
  std::atomic<int> m_active_datasync_threads{0};
  // 串行化本实例对镜像对象的统计写删提交，不等待异步完成。
  ceph::mutex m_mirror_obj_write_l = ceph::make_mutex("PeerReplayer::m_mirror_obj_write_l");

  // 保护跨快照调度队列，组合加锁时先于任务内部队列锁。
  ceph::mutex smq_lock;
  // 数据线程等待新快照或重新分配工作份额的通知。
  ceph::condition_variable smq_cv;
  // 保留已发布任务的共享引用，允许后排快照提前完成。
  std::deque<std::shared_ptr<SyncMechanism>> syncm_q;

  // 文件长度严格超过此字节数时才尝试块差异。
  std::atomic<uint64_t> blockdiff_min_file_size{0};
  // 控制是否按排队快照数分摊数据线程。
  std::atomic<bool> distribute_datasync_threads{true};
  // 开启分摊后每批最多领取的文件数。
  std::atomic<uint64_t> datasync_files_per_batch{64};

  // 在多个目录间累计本对端的失败和恢复事件。
  ServiceDaemonStats m_service_daemon_stats;

  PerfCounters *m_perf_counters;
  std::map<std::string, PerfCounters *> m_directory_perf_counters;

  void create_directory_perf_counters(const std::string &dir_root);
  void remove_directory_perf_counters(const std::string &dir_root);
  PerfCounters *find_directory_perf_counters(const std::string &dir_root);
  void update_directory_current_sync_perf_counters(PerfCounters *perf,
                                                   const SnapSyncStat &sync_stat);
  void update_directory_last_sync_perf_counters(PerfCounters *perf,
                                                const SnapSyncStat &sync_stat);
  void update_directory_summary_perf_counters(PerfCounters *perf,
                                              const SnapSyncStat &sync_stat);
  void refresh_directory_current_sync_perf_counters(const std::string &dir_root);

  // 每轮选取目录、登记远端锁并在同步后注销。
  void run(SnapshotReplayerThread *replayer);
  // 领取文件批次并参与快照最后一次完成通知。
  void run_datasync(SnapshotDataSyncThread *data_replayer);
  // 定时写回活动目录状态并处理待核对检查点。
  void run_tick();
  // 在全局锁内删除已提前完成的非队首任务。
  void remove_syncm(const std::shared_ptr<SyncMechanism>& syncm_obj);
  // 持全局锁按共享对象身份判断任务是否仍排队。
  bool is_syncm_active(const std::shared_ptr<SyncMechanism>& syncm_obj);
  // 返回非空任务时已增加该任务在途数。
  std::shared_ptr<SyncMechanism> pick_next_syncm_and_mark();
  // 读取活动线程计数，不据此推断文件队列是否耗尽。
  int get_active_datasync_threads() const {
    return m_active_datasync_threads.load(std::memory_order_relaxed);
  }
  // 已持全局锁时逐个锁住任务并发布全局退避。
  void mark_and_notify_syncms_to_backoff(int err);
  // 调用方还须持有所访问任务的队列锁。
  void mark_all_syncms_to_backoff_unlocked(int err);
  // 活动线程只剩一个时才逐任务通知，此时还要求持有各任务锁。
  void notify_all_syncms_to_backoff();

  // 从非空候选表挑选未注册且已过冷却期的目录。
  boost::optional<std::string> pick_directory();
  // 取得远端非阻塞排他锁后才发布本地注册项。
  int register_directory(const std::string &dir_root, SnapshotReplayerThread *replayer);
  // 注销时处理延迟移除，写回期间可能暂放调用者的目录锁。
  void unregister_directory(const std::string &dir_root,
                            std::unique_lock<ceph::mutex> &locker);
  // 成功时输出持锁描述符及解锁所需的线程身份。
  int try_lock_directory(const std::string &dir_root, SnapshotReplayerThread *replayer,
                         DirRegistry *registry);
  // 使用原拥有者编号解锁，失败只记录。
  void unlock_directory(const std::string &dir_root, const DirRegistry &registry);
  // 执行期间释放本地目录锁，返回时恢复持锁并结算失败状态。
  int sync_snaps(const std::string &dir_root, std::unique_lock<ceph::mutex> &locker);
  // 初始化时按键分批读取已分配目录的历史。
  void load_persisted_dir_sync_stats();
  // 动态加入时只读取该目录对应的统计键。
  void load_persisted_dir_sync_stat(const std::string &dir_root);
  // 从历史值中提取上次成功摘要，不恢复在途任务。
  void apply_persisted_dir_sync_stat(SnapSyncStat &sync_stat, const bufferlist &bl);
  // 异步删除单目录统计，提交结果不作为目录解锁条件。
  void remove_persisted_dir_sync_stat(const std::string &dir_root);
  // 在锁内复制状态，再在锁外编码并异步提交。
  void persist_dir_sync_stat(const std::string &dir_root);
  // 将当前目录状态写入待持久化的对象。
  void add_live_sync_metrics_to_persist(json_spirit::mObject &obj,
                                        SnapSyncStat &sync_stat);
  // 附加上次完成的快照摘要和累计操作数。
  void add_last_sync_metrics_to_persist(json_spirit::mObject &obj,
                                        SnapSyncStat &sync_stat);
  // 使用文件系统、对端和去掉前导斜杠的路径定位记录。
  std::string peer_sync_stat_omap_key(std::string_view dir_root) const;


  // 输出主编号到快照名的有序映射，远端要求携带来源编号。
  int build_snap_map(const std::string &dir_root, std::map<uint64_t, std::string> *snap_map,
                     bool is_remote=false, SnapMetadataMap *snap_metadata_map = nullptr);

  // 按远端最高主编号补记源端检查点，不要求远端逐一存在同号快照。
  void initialize_checkpoints(const std::string &dir_root);
  // An already-COMPLETE checkpoint eligible for pruning. metadata_keys is the
  // checkpoint key set read during initialize_checkpoints(), so prune does not
  // re-fetch snapshot metadata.
  // 仅保存扫描前已经完成的检查点，供本轮按编号裁剪。
  struct CompleteCheckpoint {
    // 源快照编号决定候选顺序。
    uint64_t snap_id;
    // 用源快照名称构造删除元数据的路径。
    std::string snap_name;
    // 限定本次可清除的检查点键，保留其他快照元数据。
    std::set<std::string> metadata_keys;
  };
  // 新完成数量计入限额，删除范围只覆盖旧候选。
  void prune_old_synced_checkpoints(
      const std::string &dir_root,
      const std::vector<CompleteCheckpoint> &already_complete,
      size_t newly_complete);
  // 远端建快照成功后尝试标记已有的源端检查点。
  void checkpoint_sync_complete(const std::string &dir_root, uint64_t synced_snap_id,
                                const std::string &snap_name);
  // 用同步错误更新可重试的检查点，保留已完成状态。
  void checkpoint_sync_failed(const std::string &dir_root, uint64_t snap_id,
                              const std::string &snap_name, int err);

  // 逐个传播远端多余快照的删除，首个错误停止本批。
  int propagate_snap_deletes(const std::string &dir_root, const std::set<std::string> &snaps);
  // 名称对按远端旧名到源端新名排列。
  int propagate_snap_renames(const std::string &dir_root,
                             const std::set<std::pair<std::string,std::string>> &snaps);
  // 在全树扫描时清除比较侧多余或类型冲突的条目。
  int propagate_deleted_entries(const std::string &dir_root, const std::string &epath,
                                const FHandles &fh);
  // 后序删除远端子树，中断时清理未关闭的游标。
  int cleanup_remote_dir(const std::string &dir_root, const std::string &epath,
                         const FHandles &fh);

  // 通过两个输出标志分别返回内容和属性更新需求。
  int should_sync_entry(const std::string &epath, const struct ceph_statx &cstx,
                        const FHandles &fh, bool *need_data_sync, bool *need_attr_sync);

  // 预期编号为空时只打开目录，否则还要校验路径对应的快照编号。
  int open_dir(MountRef mnt, const std::string &dir_path, boost::optional<uint64_t> snap_id);
  // 前序快照缺失可改用远端基线，成功时借用已注册根描述符。
  int pre_sync_check_and_open_handles(const std::string &dir_root, const Snapshot &current,
                                      boost::optional<Snapshot> prev, FHandles *fh);

  // 写入脏标记并驱动扫描和复制，成功后同步远端文件系统并建快照。
  int do_synchronize(const std::string &dir_root, const Snapshot &current,
                     boost::optional<Snapshot> prev);
  // 不传前序基线时强制逐项比较远端工作树。
  int do_synchronize(const std::string &dir_root, const Snapshot &current) {
    return do_synchronize(dir_root, current, boost::none);
  }

  // 读取脏标记并选择是否尝试本地差异路径。
  int synchronize(const std::string &dir_root, const Snapshot &current,
                  boost::optional<Snapshot> prev);
  // 对账远端快照集合并按本轮额度处理更高的主编号。
  int do_sync_snaps(const std::string &dir_root);

  // 按两个独立标志执行文件内容和属性操作。
  int remote_file_op(std::shared_ptr<SyncMechanism>& syncm, const std::string &dir_root,
                     const std::string &epath, const struct ceph_statx &stx,
                     bool sync_check, const FHandles &fh, bool need_data_sync, bool need_attr_sync);
  // 按字节区间复制，块数为零时仍需同步文件长度。
  int copy_to_remote(const std::string &dir_root, const std::string &epath, const struct ceph_statx &stx,
                     const FHandles &fh, uint64_t num_blocks, struct cblock *b);
  // 在本轮快照对账前恢复远端根权限。
  int sync_perms(const std::string& path);

  // add syncm to syncm_q
  // 共享已初始化的遍历任务并唤醒数据线程。
  void enqueue_syncm(const std::shared_ptr<SyncMechanism>& item);
  // 暴露全局调度锁以便先锁队列再锁单个快照。
  ceph::mutex& get_smq_lock() {
    return smq_lock;
  }
  // 已持全局锁时读取分摊线程所用的快照数。
  int get_num_queued_snapshots_unlocked() {
    return syncm_q.size();
  }
  // 在初始化和每份快照开始前刷新运行参数。
  void set_changed_mirroring_configurations();
  // 读取尝试块比较的文件大小阈值，单位为字节。
  uint64_t get_blockdiff_min_file_size() const {
    return blockdiff_min_file_size.load(std::memory_order_relaxed);
  }
  // 发布新阈值并返回旧值供变化判断。
  uint64_t set_blockdiff_min_file_size(uint64_t value) {
    return blockdiff_min_file_size.exchange(value, std::memory_order_relaxed);
  }
  // 读取是否限制单任务占用的数据线程数。
  bool get_distribute_datasync_threads() const {
    return distribute_datasync_threads.load(std::memory_order_relaxed);
  }
  // 交换分摊开关并返回更新前的设置。
  bool set_distribute_datasync_threads(bool value) {
    return distribute_datasync_threads.exchange(value, std::memory_order_relaxed);
  }
  // 每次领取快照任务时读取当前批次上限。
  uint64_t get_datasync_files_per_batch() const {
    return datasync_files_per_batch.load(std::memory_order_relaxed);
  }
  // 发布新的文件条目上限并返回原值。
  uint64_t set_datasync_files_per_batch(uint64_t value) {
    return datasync_files_per_batch.exchange(value, std::memory_order_relaxed);
  }

  // format routines for peer_status
  static void dump_sync_stat(Formatter *f, const SnapSyncStat &sync_stat);
  static std::string format_bytes(double bytes);
  static std::string format_time(double total_seconds);
  static double compute_eta(const SnapSyncStat& sync_stat);
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_PEER_REPLAYER_H
