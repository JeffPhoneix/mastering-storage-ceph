// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef MDS_RANK_H_
#define MDS_RANK_H_

#include <atomic>
#include <cstdint>
#include <string_view>

#include "common/admin_socket.h" // for asok_finisher
#include "common/LogClient.h"
#include "common/TrackedOp.h" // for class OpTracker

#include "include/common_fwd.h"

#include "msg/Connection.h" // for ConnectionRef

#include "DamageTable.h"
#include "MDSMap.h"
#include "MDSPhaseTracker.h"
#include "SessionMap.h"
#include "PurgeQueue.h"
#include "MetricsHandler.h"
#include "MDSDmclockScheduler.h"

// Full .h import instead of forward declaration for PerfCounter, for the
// benefit of those including this header and using MDSRank::logger
#include "common/perf_counters.h"

#include <boost/intrusive_ptr.hpp>

class DecayCounter;
class MDSContext;
class MDSMetaRequest;
class MMDSMap;
// 内部请求可跨消息、等待队列和完成回调共享同一对象。
typedef boost::intrusive_ptr<MDRequestImpl> MDRequestRef;

namespace boost::asio { class io_context; }

enum {
  l_mds_first = 2000,
  l_mds_request,
  l_mds_reply,
  l_mds_reply_latency,
  l_mds_slow_reply,
  l_mds_forward,
  l_mds_dir_fetch_complete,
  l_mds_dir_fetch_keys,
  l_mds_dir_fetch_background,
  l_mds_dir_commit,
  l_mds_dir_split,
  l_mds_dir_merge,
  l_mds_inodes,
  l_mds_inodes_top,
  l_mds_inodes_bottom,
  l_mds_inodes_pin_tail,
  l_mds_inodes_pinned,
  l_mds_inodes_expired,
  l_mds_inodes_with_caps,
  l_mds_caps,
  l_mds_subtrees,
  l_mds_traverse,
  l_mds_traverse_hit,
  l_mds_traverse_forward,
  l_mds_traverse_discover,
  l_mds_traverse_dir_fetch,
  l_mds_traverse_remote_ino,
  l_mds_traverse_lock,
  l_mds_load_cent,
  l_mds_dispatch_queue_len,
  l_mds_exported,
  l_mds_exported_inodes,
  l_mds_imported,
  l_mds_imported_inodes,
  l_mds_openino_dir_fetch,
  l_mds_openino_backtrace_fetch,
  l_mds_openino_peer_discover,
  l_mds_closed_session_caps_skipped,
  l_mds_root_rfiles,
  l_mds_root_rbytes,
  l_mds_root_rsnaps,
  l_mds_scrub_backtrace_fetch,
  l_mds_scrub_set_tag,
  l_mds_scrub_backtrace_repaired,
  l_mds_scrub_inotable_repaired,
  l_mds_scrub_dir_inodes,
  l_mds_scrub_dir_base_inodes,
  l_mds_scrub_dirfrag_rstats,
  l_mds_scrub_file_inodes,
  l_mdss_handle_inode_file_caps,
  l_mdss_ceph_cap_op_revoke,
  l_mdss_ceph_cap_op_grant,
  l_mdss_ceph_cap_op_trunc,
  l_mdss_ceph_cap_op_flushsnap_ack,
  l_mdss_ceph_cap_op_flush_ack,
  l_mdss_handle_client_caps,
  l_mdss_handle_client_caps_dirty,
  l_mdss_handle_client_cap_release,
  l_mdss_process_request_cap_release,
  l_mds_last,
};

// memory utilization
enum {
  l_mdm_first = 2500,
  l_mdm_ino,
  l_mdm_inoa,
  l_mdm_inos,
  l_mdm_dir,
  l_mdm_dira,
  l_mdm_dirs,
  l_mdm_dn,
  l_mdm_dna,
  l_mdm_dns,
  l_mdm_cap,
  l_mdm_capa,
  l_mdm_caps,
  l_mdm_rss,
  l_mdm_heap,
  l_mdm_last,
};

namespace ceph {
  struct heartbeat_handle_d;
}

template <class Mutex>
class CommonSafeTimer;

class Beacon;
class Locker;
class MDCache;
class MDLog;
class MDBalancer;
class InoTable;
class SnapServer;
class SnapClient;
class MDSTableServer;
class MDSTableClient;
class Messenger;
class MetricAggregator;
class Objecter;
class MonClient;
class MgrClient;
class Finisher;
class Server;
class ScrubStack;
class C_ExecAndReply;
class QuiesceDbManager;
class QuiesceAgent;
class MDSDmclockScheduler;
class QuarantineTracker;

/**
 * The public part of this class's interface is what's exposed to all
 * the various subsystems (server, mdcache, etc), such as pointers
 * to the other subsystems, and message-sending calls.
 */
// 一个逻辑秩的运行上下文，供缓存、日志和服务端共享映射及恢复进度。
class MDSRank {
  public:
    friend class C_Flush_Journal;
    friend class C_Drop_Cache;
    friend class C_CacheDropExecAndReply;
    friend class C_ScrubExecAndReply;
    friend class C_ScrubControlExecAndReply;
    friend class MDCache;
    friend class Locker;
    friend class CInode;

    // 沿用消息通道所属的运行环境。
    CephContext *cct;

    // 借用守护进程的主锁、定时器与映射引用，接管两个一次性进程钩子。
    MDSRank(
        mds_rank_t whoami_,
        ceph::fair_mutex &mds_lock_,
        LogChannelRef &clog_,
        CommonSafeTimer<ceph::fair_mutex> &timer_,
        Beacon &beacon_,
        std::unique_ptr<MDSMap> & mdsmap_,
        Messenger *msgr,
        MonClient *monc_,
        MgrClient *mgrc,
        Context *respawn_hook_,
        Context *suicide_hook_,
	boost::asio::io_context& ioc);

    // 返回逻辑秩编号，接管同一秩的进程可有不同全局标识。
    mds_rank_t get_nodeid() const { return whoami; }
    // 返回构造时缓存的元数据池编号，无需重读映射。
    int64_t get_metadata_pool() const
    {
        return metadata_pool;
    }

    // 返回本秩对象创建时的单调时钟读数。
    mono_time get_starttime() const {
      return starttime;
    }
    // 按单调时钟计算经过的秒数，包含启动和恢复时间。
    std::chrono::duration<double> get_uptime() const {
      mono_time now = mono_clock::now();
      return std::chrono::duration<double>(now-starttime);
    }

    // 判断本地是否已经进入关闭流程。
    bool is_daemon_stopping() const;

    // 根据表编号取得发送事务的客户端，旧锚点表返回空。
    MDSTableClient *get_table_client(int t);
    // 取得本地表服务对象，调用方仍须区分映射指定的服务秩。
    MDSTableServer *get_table_server(int t);

    // 直接按客户端编号查会话表，不创建会话。
    Session *get_session(client_t client) {
      return sessionmap.get_session(entity_name_t::CLIENT(client.v));
    }
    // 从连接取会话，必要时将新连接接回迁移导入的会话。
    Session *get_session(const cref_t<Message> &m);

    // 返回最近一次处理映射时确认的实际状态。
    MDSMap::DaemonState get_state() const { return state; } 
    // 返回信标申请的状态，等待新映射期间可与实际状态不同。
    MDSMap::DaemonState get_want_state() const;

    // 新分配的秩正在创建初始持久状态。
    bool is_creating() const { return state == MDSMap::STATE_CREATING; }
    // 已有秩正常启动，加载原有表并准备追加日志。
    bool is_starting() const { return state == MDSMap::STATE_STARTING; }
    // 尚处于待命状态，未进入本秩服务阶段。
    bool is_standby() const { return state == MDSMap::STATE_STANDBY; }
    // 正式接管时从日志恢复，区别于只跟随日志的备用实例。
    bool is_replay() const { return state == MDSMap::STATE_REPLAY; }
    // 备用实例周期性追赶正在服务的秩的日志。
    bool is_standby_replay() const { return state == MDSMap::STATE_STANDBY_REPLAY; }
    // 跨秩核对未决操作和子树权威。
    bool is_resolve() const { return state == MDSMap::STATE_RESOLVE; }
    // 允许客户端报告失效前持有的状态。
    bool is_reconnect() const { return state == MDSMap::STATE_RECONNECT; }
    // 正在与其他秩重建缓存副本和锁关系。
    bool is_rejoin() const { return state == MDSMap::STATE_REJOIN; }
    // 正在重放客户端请求或等待会话回收。
    bool is_clientreplay() const { return state == MDSMap::STATE_CLIENTREPLAY; }
    // 映射已允许本秩正常提供服务。
    bool is_active() const { return state == MDSMap::STATE_ACTIVE; }
    // 映射要求移交缓存并排空清理队列，后台线程仍可运行。
    bool is_stopping() const { return state == MDSMap::STATE_STOPPING; }
    // 两类重放都不能按普通写入阶段驱逐会话。
    bool is_any_replay() const { return (is_replay() || is_standby_replay()); }
    // 直接查询映射的已停止集合，区别于本地关闭标志。
    bool is_stopped() const { return mdsmap->is_stopped(whoami); }
    // 映射中有失败、损坏的秩，或有秩处于 REPLAY 至 CLIENTREPLAY 时，禁止新导出。
    bool is_cluster_degraded() const { return cluster_degraded; }
    // 以映射已公布的开关为准，不能用命令发出与否代替。
    bool allows_multimds_snaps() const { return mdsmap->allows_multimds_snaps(); }

    // 在主锁外读取激活标记，该标记并不提供完整的映射状态。
    bool is_active_lockless() const { return m_is_active.load(); }

    // 跟随重放可裁剪缓存，正式接管重放和跨秩恢复阶段不在此列。
    bool is_cache_trimmable() const {
      return is_standby_replay() || is_clientreplay() || is_active() || is_stopping();
    }

    // 已持主锁时使用，存储层隔离优先于普通写错误策略。
    void handle_write_error(int err);
    // 未持主锁的调用者通过此入口串行化错误处理。
    void handle_write_error_with_lock(int err);

    void update_mlogger();

    // 在主锁下把单个回调移交就绪队列，再唤醒推进线程。
    void queue_waiter(MDSContext *c) {
      finished_queue.push_back(c);
      progress_thread.signal();
    }
    // 把急需重试的回调放在现有就绪项之前。
    void queue_waiter_front(MDSContext *c) {
      finished_queue.push_front(c);
      progress_thread.signal();
    }
    // 按原顺序追加整批回调，调用后源向量为空。
    void queue_waiters(std::vector<MDSContext*>& ls) {
      std::vector<MDSContext*> v;
      // 先交换出待转移项，防止原列表再次交付同一批回调。
      v.swap(ls);
      std::copy(v.begin(), v.end(), std::back_inserter(finished_queue));
      progress_thread.signal();
    }
    // 将整批回调放到队首，同时保持批内的原有次序。
    void queue_waiters_front(std::vector<MDSContext*>& ls) {
      std::vector<MDSContext*> v;
      v.swap(ls);
      // 反向遍历配合逐项前插，抵消前插引起的顺序反转。
      std::copy(v.rbegin(), v.rend(), std::front_inserter(finished_queue));
      progress_thread.signal();
    }

    // 取监视器为此进程分配的全局标识。
    uint64_t get_global_id() const;

    // Daemon lifetime functions: these guys break the abstraction
    // and call up into the parent MDSDaemon instance.  It's kind
    // of unavoidable: if we want any depth into our calls 
    // to be able to e.g. tear down the whole process, we have to
    // have a reference going all the way down.
    // >>>
    // 消费守护进程提供的退出钩子。
    void suicide();
    // 放弃当前实例，通过外层钩子重新启动。
    void respawn();
    // <<<

    /**
     * Call this periodically if inside a potentially long running piece
     * of code while holding the mds_lock
     */
    // 长时间持有主锁时主动刷新工作者心跳。
    void heartbeat_reset();
    // 按循环处理次数缩放重置间隔，返回值不是时间长度。
    int heartbeat_reset_grace(int count=1) {
      return count * _heartbeat_reset_grace;
    }

    /**
     * Abort the MDS and flush any clog messages.
     *
     * Callers must already hold mds_lock.
     */
    // 持锁刷新集群日志后异常终止进程。
    void abort(std::string_view msg);

    /**
     * Report state DAMAGED to the mon, and then pass on to respawn().  Call
     * this when an unrecoverable error is encountered while attempting
     * to load an MDS rank's data structures.  This is *not* for use with
     * errors affecting normal dirfrag/inode objects -- they should be handled
     * through cleaner scrub/repair mechanisms.
     *
     * Callers must already hold mds_lock.
     */
    // 秩级持久状态不可恢复时持锁上报损坏，随后重启。
    void damaged();

    /**
     * Wrapper around `damaged` for users who are not
     * already holding mds_lock.
     *
     * Callers must not already hold mds_lock.
     */
    // 未持主锁的调用方由此入口加锁后上报损坏。
    void damaged_unlocked();

    // 返回解除信标滞后以来经过的秒数，供客户端超时检查使用。
    double last_cleared_laggy() const;

    // 返回通信层最大排队秒数，用于放宽会话超时阈值。
    double get_dispatch_queue_max_age(utime_t now) const;

    // 按秩发送可能延迟到对端引导完成，返回零不能证明已送达。
    int send_message_mds(const ref_t<Message>& m, mds_rank_t mds);
    // 按地址直接提交，不附带按秩查询及引导重试。
    int send_message_mds(const ref_t<Message>& m, const entity_addrvec_t &addr);
    // 通知客户端向指定秩重发同一事务。
    void forward_message_mds(const MDRequestRef& mdr, mds_rank_t mds);
    // 先按客户端编号查会话，存在才计入推送序列。
    void send_message_client_counted(const ref_t<Message>& m, client_t client);
    // 先递增会话推送序号，无连接时把消息保存在会话中。
    void send_message_client_counted(const ref_t<Message>& m, Session* session);
    // 根据连接私有数据定位需要计数的会话。
    void send_message_client_counted(const ref_t<Message>& m, const ConnectionRef& connection);
    // 通过会话直接发送或暂存，不递增推送序号。
    void send_message_client(const ref_t<Message>& m, Session* session);
    // 调用方必须提供已选定的非空连接。
    void send_message(const ref_t<Message>& m, const ConnectionRef& c);

    // 目标秩越过重放阶段后，映射处理路径将回调移入就绪队列。
    void wait_for_bootstrapped_peer(mds_rank_t who, MDSContext *c) {
      waiting_for_bootstrapping_peer[who].push_back(c);
    }
    // 按对端秩等待恢复通知，达到客户端重放阶段即可触发。
    void wait_for_active_peer(mds_rank_t who, MDSContext *c) { 
      waiting_for_active_peer[who].push_back(c);
    }
    // 仅在集群降级时登记，使用特殊秩键与单个对端的等待者区分。
    void wait_for_cluster_recovered(MDSContext *c) {
      ceph_assert(cluster_degraded);
      waiting_for_active_peer[MDS_RANK_NONE].push_back(c);
    }

    void wait_for_any_client_connection(MDSContext *c) {
      waiting_for_any_client_connection.push_back(c);
    }
    void kick_waiters_for_any_client_connection();
    // 等本秩激活并重发能力后再继续。
    void wait_for_active(MDSContext *c) {
      waiting_for_active.push_back(c);
    }
    // 等进入客户端重放或直接激活，区别于等待磁盘日志重放结束。
    void wait_for_replay(MDSContext *c) { 
      waiting_for_replay.push_back(c); 
    }
    // 等本秩开始重建缓存关系。
    void wait_for_rejoin(MDSContext *c) {
      waiting_for_rejoin.push_back(c);
    }
    // 等服务端开启重连流程。
    void wait_for_reconnect(MDSContext *c) {
      waiting_for_reconnect.push_back(c);
    }
    // 等缓存进入决议阶段，无需等全部对端完成决议。
    void wait_for_resolve(MDSContext *c) {
      waiting_for_resolve.push_back(c);
    }
    // 等下一次处理版本至少为指定值的映射，登记时不立即检查。
    void wait_for_mdsmap(epoch_t e, MDSContext *c) {
      waiting_for_mdsmap[e].push_back(c);
    }
    // 先保存待重放请求，等进入客户端重放阶段逐项调度。
    void enqueue_replay(MDSContext *c) {
      replay_queue.push_back(c);
    }

    // 返回是否从重放队列向就绪队列移交了一项请求。
    bool queue_one_replay();
    // 请求和会话回收均结束后，再等待日志安全才可申请激活。
    void maybe_clientreplay_done();

    // 记录使用新能力前需要看到的存储映射版本。
    void set_osd_epoch_barrier(epoch_t e);
    // 读取已经设置的能力屏障，可能不同于当前存储映射版本。
    epoch_t get_osd_epoch_barrier() const {return osd_epoch_barrier;}
    // 通过对象客户端查询本地实际持有的存储映射版本。
    epoch_t get_osd_epoch() const;

    // 为本秩主动发起的内部请求递增分配事务号。
    ceph_tid_t issue_tid() { return ++last_tid; }

    // 借用当前映射，守护进程处理新版本时会替换所指对象。
    MDSMap *get_mds_map() { return mdsmap.get(); }

    // 返回累计请求数，均衡器据此计算负载变化。
    uint64_t get_num_requests() const { return logger->get(l_mds_request); }
  
    int get_mds_slow_req_count() const { return mds_slow_req_count; }

    void dump_status(Formatter *f) const;

    // 增加本地迁移目标热度，负值表示采用默认增量。
    void hit_export_target(mds_rank_t rank, double amount=-1.0);
    // 加锁阶段只认映射公布的目标，缺失时释放锁和本地权威固定再等新图，重试计数超过三则取消。
    bool is_export_target(mds_rank_t rank) {
      const std::set<mds_rank_t>& map_targets = mdsmap->get_mds_info(get_nodeid()).export_targets;
      return map_targets.count(rank);
    }

    // 同步等待与完成回调互斥，异步返回真仅说明驱逐已受理。
    bool evict_client(int64_t session_id, bool wait, bool blocklist,
                      std::ostream& ss, Context *on_killed=nullptr);
    // 修改已有会话的超时配置，删除不存在的覆盖值返回无数据。
    int config_client(int64_t session_id, bool remove,
		      const std::string& option, const std::string& value,
		      std::ostream& ss);
    void schedule_inmemory_logger();

    double get_inject_journal_corrupt_dentry_first() const {
      return inject_journal_corrupt_dentry_first;
    }

    std::string get_path(inodeno_t ino);
    uint64_t get_inode_rbytes(inodeno_t ino);

    // ino should be the subvol root inode number
    // 按子卷根编号登记隔离跟踪器，已有未完成操作时拒绝替换。
    bool register_quarantine_mgr(inodeno_t ino, std::shared_ptr<QuarantineTracker> qtine_op);
    // 按子卷根编号删除登记，其他已持有的共享引用继续有效。
    void unregister_quarantine_mgr(inodeno_t ino);
    // 在隔离表锁内取得共享引用，找不到时返回空指针。
    std::shared_ptr<QuarantineTracker> get_quarantine_mgr(inodeno_t ino);

    // Reference to global MDS::mds_lock, so that users of MDSRank don't
    // carry around references to the outer MDS, and we can substitute
    // a separate lock here in future potentially.
    // 与守护进程共用主锁，串行化映射切换、缓存访问和就绪队列推进。
    ceph::fair_mutex &mds_lock;

    // Reference to global cluster log client, just to avoid initialising
    // a separate one here.
    // 借用守护进程的集群日志通道上报秩级故障。
    LogChannelRef &clog;

    // Reference to global timer utility, because MDSRank and MDSDaemon
    // currently both use the same mds_lock, so it makes sense for them
    // to share a timer.
    // 定时回调与消息处理共用主锁，用于重放追赶等延迟工作。
    CommonSafeTimer<ceph::fair_mutex> &timer;

    // 引用外层持有的智能指针，替换映射后本秩可直接看到新版本。
    std::unique_ptr<MDSMap> &mdsmap; /* MDSDaemon::mdsmap */

    // 承担对象读写、存储映射等待及封禁事件跟踪。
    Objecter *objecter;

    // sub systems
    // 处理客户端请求、会话重连与驱逐。
    Server *server = nullptr;
    // 管理元数据缓存、子树权威及目录迁移器。
    MDCache *mdcache = nullptr;
    // 协调元数据锁和客户端能力，迁移器也通过它获取和释放目录锁。
    Locker *locker = nullptr;
    // 保存本秩日志的提交、安全位置和分段恢复状态。
    MDLog *mdlog = nullptr;
    // 周期评估负载并驱动子树均衡。
    MDBalancer *balancer = nullptr;
    // 维护缓存巡检任务及跨秩协作状态。
    ScrubStack *scrubstack = nullptr;
    // 记录本秩发现的局部元数据损坏。
    DamageTable damage_table;

    // 本秩编号分配表，重放后与会话预分配范围交叉校验。
    InoTable *inotable = nullptr;

    // 各秩均构造此对象，只有表服务秩加载并维护权威快照表。
    SnapServer *snapserver = nullptr;
    // 本秩参与快照表事务和同步的客户端。
    SnapClient *snapclient = nullptr;

    // 按实体维护会话，导入的会话可能暂时还没有连接。
    SessionMap sessionmap;

    // 随活动和停止阶段切换请求服务质量控制。
    MDSDmclockScheduler *mds_dmclock_scheduler = nullptr;

    PerfCounters *logger = nullptr, *mlogger = nullptr;
    OpTracker op_tracker;
    /* Time accounting for mds_lock, shared with the subsystems (MDCache,
     * MDLog, ...) that do their upkeep under it. */
    MDSPhaseTracker phase_tracker;

    // 按事务号持有内部客户端请求，服务端收到对应回复后移除。
    std::map<ceph_tid_t, std::unique_ptr<MDSMetaRequest>> internal_client_requests;

    // The last different state I held before current
    // 仅在实际状态变化时更新，用来判断是否跳过某个恢复步骤。
    MDSMap::DaemonState last_state = MDSMap::STATE_BOOT;
    // The state assigned to me by the MDSMap
    // 当前已确认状态，构造时先按待命处理。
    MDSMap::DaemonState state = MDSMap::STATE_STANDBY;

    // 每轮映射更新时刷新，约束导出并控制集群恢复等待者。
    bool cluster_degraded = false;

    // 管理静默数据库的成员关系、清单和确认。
    std::shared_ptr<QuiesceDbManager> quiesce_db_manager;
    // 活动阶段安装本地静默代理，未建立时可为空。
    std::shared_ptr<QuiesceAgent> quiesce_agent;

    // 承接需要离开原线程或锁范围后再执行的完成动作。
    Finisher *finisher;
  protected:
    // 本地启动步骤通过异步汇合回调衔接，与监视器分配的状态分开。
    typedef enum {
      // The MDSMap is available, configure default layouts and structures
      // 初始化布局并加载日志和各持久表。
      MDS_BOOT_INITIAL = 0,
      // We are ready to open some inodes
      // 打开本秩目录，按权威归属准备根对象。
      MDS_BOOT_OPEN_ROOT,
      // We are ready to do a replay if needed
      // 正常启动追加新段，故障接管则重放已有日志。
      MDS_BOOT_PREPARE_LOG,
      // Replay is complete
      // 重放汇合后校验会话，决定跟随或接管。
      MDS_BOOT_REPLAY_DONE
    } BootStep;

    // 没有新消息到达时仍可推进就绪工作和积压消息。
    class ProgressThread : public Thread {
      public:
      // 仅借用所属秩，关闭时由秩负责停止线程。
      explicit ProgressThread(MDSRank *mds_) : mds(mds_) {}
      // 持主锁检查退出和队列条件，等待期间释放主锁。
      void * entry() override;
      // 唤醒线程并在必要时让出主锁等待其退出。
      void shutdown();
      // 只发唤醒通知，是否有可执行工作由等待谓词判断。
      void signal() {cond.notify_all();}
      private:
      // 从所属秩读取主锁、队列与退出标志。
      MDSRank *mds;
      // 配合主锁等待队列变化或信标滞后解除。
      std::condition_variable_any cond;
    } progress_thread;

    // 由定时器或映射到达通知触发下一轮追赶。
    class C_MDS_StandbyReplayRestart;
    // 保存日志探测前的位置，检测已被裁剪的重放缺口。
    class C_MDS_StandbyReplayRestartFinish;
    // Friended to access retry_dispatch
    friend class C_MDS_RetryMessage;
    friend class C_MDS_BootStart;
    friend class C_MDS_InternalBootStart;
    friend class C_MDS_MonCommand;

    // 本对象绑定的逻辑秩编号，生命周期内保持不变。
    const mds_rank_t whoami;

    // 释放秩拥有的资源和未消费钩子，线程停止由关闭入口负责。
    ~MDSRank();

    // 新分发和内部重试都增加嵌套深度。
    void inc_dispatch_depth() { ++dispatch_depth; }
    // 当前分发返回后恢复外层深度。
    void dec_dispatch_depth() { --dispatch_depth; }
    // 重试已接收消息时不把它当成新到消息排到积压之后。
    void retry_dispatch(const cref_t<Message> &m);
    // 判断是否属于普通秩消息类型，不负责判定对端是否过期。
    bool is_valid_message(const cref_t<Message> &m);
    // 按端口与操作码把消息交给缓存、迁移器、表或锁管理器。
    void handle_message(const cref_t<Message> &m);
    // 持主锁先推进就绪回调，再检查可否处理积压消息。
    void _advance_queues();
    // 返回消息是否被本层消费，延迟处理也算已消费。
    bool _dispatch(const cref_t<Message> &m, bool new_msg);
    // 检查发送秩及连接是否仍有效，保留映射和特定过期通知例外。
    bool is_stale_message(const cref_t<Message> &m) const;

    /**
     * Emit clog warnings for any ops reported as warnings by optracker
     */
    void check_ops_in_flight();

     /**
     * Share MDSMap with clients
     */
    void create_logger();

    void dump_clientreplay_status(Formatter *f) const;
    void command_scrub_start(Formatter *f,
                             std::string_view path, std::string_view tag,
                             const std::vector<std::string>& scrubop_vec, Context *on_finish);
    void command_tag_path(Formatter *f, std::string_view path,
                          std::string_view tag);
    // scrub control commands
    void command_scrub_resume(Formatter *f);
    void command_scrub_status(Formatter *f);
    void command_scrub_purge_status(std::string_view tag);

    void command_get_subtrees(Formatter *f);
    // 把本地导出入口结果写入应答，不等待跨秩迁移完成。
    void command_export_dir(Formatter *f,
        std::string_view path, mds_rank_t dest);
    // 按正的新增前缀位数请求拆分本地权威分片。
    bool command_dirfrag_split(
        cmdmap_t cmdmap,
        std::ostream &ss);
    // 按目标前缀发起目录分片合并。
    bool command_dirfrag_merge(
        cmdmap_t cmdmap,
        std::ostream &ss);
    bool command_dirfrag_ls(
        cmdmap_t cmdmap,
        std::ostream &ss,
        Formatter *f);
    // 目标须在线且属于当前成员，本地必须缓存相应权威分片。
    int _command_export_dir(std::string_view path, mds_rank_t dest);
    // 查找本地权威分片，参数错误或未命中时返回空并说明原因。
    CDir *_command_dirfrag_get(
        const cmdmap_t &cmdmap,
        std::ostream &ss);
    void command_openfiles_ls(Formatter *f);
    void command_dump_tree(const cmdmap_t &cmdmap, std::ostream &ss, Formatter *f);
    // 可立即答复请求进度，也可将应答留给路径静默回调。
    void command_quiesce_path(Formatter *f, const cmdmap_t &cmdmap, asok_finisher on_finish);
    void command_lock_path(Formatter* f, const cmdmap_t& cmdmap, asok_finisher on_finish);
    void command_dump_inode(Formatter *f, const cmdmap_t &cmdmap, std::ostream &ss);
    void command_dump_dir(Formatter *f, const cmdmap_t &cmdmap, std::ostream &ss);
    // 转交召回、日志刷新和缓存裁剪的串联请求，超时单位为秒。
    void command_cache_drop(uint64_t timeout, Formatter *f, Context *on_finish);
    // 将集群级静默请求交给数据库路径异步应答。
    void command_quiesce_db(const cmdmap_t& cmdmap, asok_finisher on_finish);
    // 隔离或解除操作由跟踪器汇合副本回复，内部请求提前失败也通过跟踪器应答。
    void command_quarantine_dir(const cmdmap_t& cmdmap, asok_finisher on_finish, const unsigned op);

    // FIXME the state machine logic should be separable from the dispatch
    // logic that calls it.
    // >>>
    // 从映射计算不含本秩的恢复参与者并交给缓存。
    void calc_recovery_set();
    // 只更新期望状态并发送信标，实际转换由映射驱动。
    void request_state(MDSMap::DaemonState s);

    // 为全新秩创建基础表、目录层次和首段日志。
    void boot_create();             // i am new mds.
    // 从指定步骤续接正常启动或重放，先检查上一阶段结果码。
    void boot_start(BootStep step=MDS_BOOT_INITIAL, int r=0);    // starting|replay

    // 等待故障隔离对应的存储映射后启动重放。
    void replay_start();
    // 初始对象创建汇合后申请激活。
    void creating_done();
    // 正常启动的新日志边界安全后申请激活。
    void starting_done();
    // 根据跟随身份、日志格式和其他秩状态选择下一个恢复步骤。
    void replay_done();
    // 重读日志头追赶新事件，接管前还需核对隔离版本。
    void standby_replay_restart();
    // 对比旧读偏移与当前裁剪位置，缺失事件时重启。
    void _standby_replay_restart_finish(int r, uint64_t old_read_pos);

    // 触发未提交分片的回滚，日志可写状态已在重放结束时设置。
    void reopen_log();

    // 开始交换未决事务与子树权威信息。
    void resolve_start();
    // 决议完成后申请重连并启动快照同步。
    void resolve_done();
    // 应用现有封禁列表，再让服务端等待客户端重连。
    void reconnect_start();
    // 重连窗口结束后申请重建缓存关系。
    void reconnect_done();
    // 集群满足联合重建条件时向参与者发送重建消息。
    void rejoin_joint_start();
    // 本秩进入重建阶段时安装缓存完成回调。
    void rejoin_start();
    // 先检查未提交分片和子树归属，再决定是否需要客户端重放。
    void rejoin_done();
    // 恢复遗留的截断、删除和文件恢复工作，新建秩跳过。
    void recovery_done(int oldstate);
    // 唤醒重放等待者并启动逐项重放。
    void clientreplay_start();
    // 在重放日志安全后申请激活。
    void clientreplay_done();
    // 重发能力、放行活动等待者并设置静默代理。
    void active_start();
    // 启动有序停机，最后一个秩还需驱逐客户端。
    void stopping_start();
    // 缓存与清理队列都就绪后请求停止。
    void stopping_done();

    // 会话预分配范围与空闲编号冲突时上报损坏。
    void validate_sessions();

    // 对端恢复后通知缓存，并把该秩等待者转入就绪队列。
    void handle_mds_recovery(mds_rank_t who);
    // 将对端故障传入迁移、快照和缓存恢复路径，跳过本秩。
    void handle_mds_failure(mds_rank_t who);

    // 按当前映射更新静默成员，降级时由主节点发起全部取消。
    void quiesce_cluster_update();
    // 将本地静默代理接入缓存的路径请求和取消操作。
    void quiesce_agent_setup();
    // 静默清单或确认解码成功即视为已消费，即便数据库拒绝接收也不再分派。
    bool quiesce_dispatch(const cref_t<Message> &m);

    /* Update MDSMap export_targets for this rank. Called on ::tick(). */
    // 对照映射发布仍有热度的导出目标全集。
    void update_targets();

    // 接收监视器命令结果，不据此直接修改映射。
    void _mon_command_finish(int r, std::string_view cmd, std::string_view outs);
    // 发起一次开启多活动秩快照支持的监视器命令。
    void set_mdsmap_multimds_snaps_allowed();

    Context *create_async_exec_context(C_ExecAndReply *ctx);

    // blocklist the provided addrs and set OSD epoch barrier
    // with the provided epoch.
    // 让服务端按当前存储映射筛选会话，有匹配时设置版本屏障。
    void apply_blocklist(const std::set<entity_addr_t> &addrs, epoch_t epoch);

    void reset_event_flags();

    // Incarnation as seen in MDSMap at the point where a rank is
    // assigned.
    // 记录映射确认的实例代次，用于区分同一秩的不同接管者。
    int incarnation = 0;

    // Flag to indicate we entered shutdown: anyone seeing this to be true
    // after taking mds_lock must drop out.
    // 主锁内发布的本地退出标志，优先于队列推进。
    bool stopping = false;

    // PurgeQueue is only used by StrayManager, but it is owned by MDSRank
    // because its init/shutdown happens at the top level.
    // 持久清理队列归本秩管理，有序停止前须排空。
    PurgeQueue purge_queue;

    MetricsHandler metrics_handler;
    std::unique_ptr<MetricAggregator> metric_aggregator;

    // 信标滞后期间按到达顺序保留的消息，出队时复核来源。
    std::list<cref_t<Message>> waiting_for_nolaggy;
    // 由消息分发和推进线程在主锁下共同消费的就绪回调。
    std::deque<MDSContext*> finished_queue;
    // Dispatch, retry, queues
    // 限制嵌套分发重复推进队列，零表示不在分发栈内。
    int dispatch_depth = 0;

    // 主锁工作者的心跳句柄，关闭注销后置空。
    ceph::heartbeat_handle_d *hb = nullptr;  // Heartbeat for threads using mds_lock
    // 每次刷新心跳时设置的宽限秒数。
    double heartbeat_grace;
    // 长循环两次心跳重置之间的基准处理次数。
    int _heartbeat_reset_grace;

    // 按对端秩缓存已发送或从对端获知的映射版本，不代表应答确认。
    std::map<mds_rank_t, version_t> peer_mdsmap_epoch;

    // 本秩内部事务计数器，从零开始先递增再分配。
    ceph_tid_t last_tid = 0;    // for mds-initiated requests (e.g. stray rename)

    // 各向量分别等待本秩进入对应阶段，重放等待者也可由直接激活唤醒。
    std::vector<MDSContext*> waiting_for_active, waiting_for_replay, waiting_for_rejoin,
				waiting_for_reconnect, waiting_for_resolve;
    std::vector<MDSContext*> waiting_for_any_client_connection;
    // 保留客户端重放顺序，每次只向就绪队列移交一项。
    std::deque<MDSContext*> replay_queue;
    // 请求重放部分是否结束，会话回收和日志安全还需单独判断。
    bool replaying_requests_done = false;

    // 按秩等待对端可用，特殊空秩键表示等待整个集群解除降级。
    std::map<mds_rank_t, std::vector<MDSContext*>> waiting_for_active_peer;
    // 按目标秩暂存引导结束后需要重试的发送动作。
    std::map<mds_rank_t, std::vector<MDSContext*>> waiting_for_bootstrapping_peer;
    // 按最低映射版本排序，更新时从最小键起释放满足条件的回调。
    std::map<epoch_t, std::vector<MDSContext*>> waiting_for_mdsmap;

    // 初始为零，记录客户端使用新能力前应达到的存储映射版本。
    epoch_t osd_epoch_barrier = 0;

    // Const reference to the beacon so that we can behave differently
    // when it's laggy.
    // 共享守护进程信标，用于状态申请和监视器滞后判断。
    Beacon &beacon;

    int mds_slow_req_count = 0;

    // 每个候选秩的本地衰减计数，与映射已公布的目标集合分开维护。
    std::map<mds_rank_t,DecayCounter> export_targets; /* targets this MDS is exporting to or wants/tries to */

    // 借用通信层发送消息并识别旧实例的连接。
    Messenger *messenger;
    // 负责向监视器提交命令、上报目标并取得全局身份。
    MonClient *monc;
    // 借用管理器客户端供服务状态和指标交互使用。
    MgrClient *mgrc;

    // 外层提供的重启回调，消费后不再重复调用。
    Context *respawn_hook;
    // 外层提供的退出回调，未使用时由析构释放。
    Context *suicide_hook;

    // 标记当前这一轮重放的身份，提升映射到达后仍可保持为真。
    bool standby_replaying = false;  // true if current replay pass is in standby-replay mode
    uint64_t extraordinary_events_dump_interval = 0;
    double inject_journal_corrupt_dentry_first = 0.0;
private:
    bool send_status = true;

    // The metadata pool won't change in the whole life time of the fs,
    // with this we can get rid of the mds_lock in many places too.
    // 从映射缓存的元数据池编号，构造前默认无效。
    int64_t metadata_pool = -1;

    // "task" string that gets displayed in ceph status
    inline static const std::string SCRUB_STATUS_KEY = "scrub status";

    bool client_eviction_dump = false;

    void get_task_status(std::map<std::string, std::string> *status);
    void schedule_update_timer_task();
    void send_task_status();

    void inmemory_logger();
    // 仅判断编号是否为零，表服务角色需另查映射。
    bool is_rank0() const {
      return whoami == (mds_rank_t)0;
    }

    // 记录构造时的单调时钟起点。
    mono_time starttime = mono_clock::zero();
    // 借用守护进程的异步执行环境供对象客户端使用。
    boost::asio::io_context& ioc;

    // 激活入口置真的原子标志，不能替代主锁下对停止阶段的判断。
    std::atomic_bool m_is_active = false; /* accessed outside mds_lock */

    // 独立保护隔离跟踪表的查找、替换和删除。
    mutable std::mutex qtine_mutex;
    // 子卷根 inode 编号对应共享跟踪器，已完成的旧操作允许被替换。
    std::unordered_map<inodeno_t, std::shared_ptr<QuarantineTracker>> qtine_ops;
};

/**
 * The aspect of MDSRank exposed to MDSDaemon but not subsystems: i.e.
 * the service/dispatcher stuff like init/shutdown that subsystems should
 * never touch.
 */
// 面向守护进程的分发层，负责生命周期、映射变化和配置通知。
class MDSRankDispatcher : public MDSRank, public md_config_obs_t
{
public:
  // 在基础秩构造后注册配置观察者。
  MDSRankDispatcher(
      mds_rank_t whoami_,
      ceph::fair_mutex &mds_lock_,
      LogChannelRef &clog_,
      CommonSafeTimer<ceph::fair_mutex> &timer_,
      Beacon &beacon_,
      std::unique_ptr<MDSMap> &mdsmap_,
      Messenger *msgr,
      MonClient *monc_,
      MgrClient *mgrc,
      Context *respawn_hook_,
      Context *suicide_hook_,
      boost::asio::io_context& ioc);

  // 启动对象客户端、推进线程、清理队列和完成线程。
  void init();
  // 周期维护会话与迁移，并在停止阶段检查排空进度。
  void tick();
  // 发布退出标志并按异步依赖顺序停止后台设施。
  void shutdown();
  // 分发管理请求，异步分支接管最终应答函数。
  void handle_asok_command(
    std::string_view command,
    const cmdmap_t& cmdmap,
    Formatter *f,
    const bufferlist &inbl,
    asok_finisher on_finish);
  // 外层已安装新映射，使用旧图识别阶段变化、对端失效与重启。
  void handle_mds_map(const cref_t<MMDSMap> &m, const MDSMap &oldmap);
  // 将存储映射变更传入快照、会话和清理流程。
  void handle_osd_map();
  void update_log_config();

  // 返回本秩及子系统关注的有序配置键列表。
  std::vector<std::string> get_tracked_keys() const noexcept final;
  // 将需要主锁的配置变更转交完成线程执行。
  void handle_conf_change(const ConfigProxy& conf, const std::set<std::string>& changed) override;

  void dump_sessions(const SessionFilter &filter, Formatter *f, bool cap_dump=false) const;
  // 异步驱逐匹配的客户端，整批完成后统一应答。
  void evict_clients(const SessionFilter &filter,
		     asok_finisher on_finish);

  // Call into me from MDS::ms_dispatch
  // 接收守护进程下发的新消息，返回是否已由秩层消费。
  bool ms_dispatch(const cref_t<Message> &m);
};

#endif // MDS_RANK_H_
