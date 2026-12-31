// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/statechart/custom_reaction.hpp>
#include <boost/statechart/event.hpp>
#include <boost/statechart/state.hpp>
#include <boost/statechart/state_machine.hpp>
#include <boost/statechart/transition.hpp>
#include <boost/statechart/event_base.hpp>
#include <string>
#include <typeinfo>
#include <atomic>
#include <map>
#include <optional>
#include <ostream>
#include <vector>

#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#include "include/demangle.h"

#include "PGLog.h"
#include "PGStateUtils.h"
#include "PGPeeringEvent.h"
#include "osd_types.h"
#include "os/ObjectStore.h"
#include "OSDMap.h"
#include "MissingLoc.h"
#include "msg/Message.h"
#include "msg/MessageRef.h"
#include "common/ceph_mutex.h"
#include "common/config_cacher.h"
#include "common/hobject.h"
#include "common/snap_types.h" // for class SnapContext

class OstreamTemp;

// 每个 PG 缓存所在池的配置，迁移期间单独从链根取池快照。
struct PGPool {
  // 用上次缓存的图版本判断更新时是否跳过了快照变更。
  epoch_t cached_epoch;
  // 查新图时按稳定的池编号定位，改名不影响查找。
  int64_t id;
  // 保存当前图中的池名，随配置一起刷新。
  std::string name;

  // 放置、冗余和租约策略仍以本池的配置副本为准。
  pg_pool_t info;
  // 为采用池快照的写入保存默认快照序列和快照列表。
  SnapContext snapc;   // the default pool snapc, ready to go.
  // 标明快照来源池是否采用池级快照模式。
  bool pool_snaps_mode = false;

  // 用同一张图确定缓存版本和快照来源。
  PGPool(OSDMapRef map, int64_t i, const pg_pool_t& info,
	 const std::string& name)
    : cached_epoch(map->get_epoch()),
      id(i),
      name(name),
      info(info) {
    // 默认使用本池，找不到迁移根的配置时仍有可用来源。
    const pg_pool_t *snap_pi = &this->info;
    // 沿迁移关系查找负责维护快照的根池编号。
    int64_t root = map->get_pool_migration_root(i);
    // 只有根池有效且不同于本池时才需要再查一次图。
    if (root >= 0 && root != i) {
      // 根池记录存在时才替换来源，借用的指针只在构造期间使用。
      if (const pg_pool_t *rpi = map->get_pg_pool(root)) {
        snap_pi = rpi;
      }
    }
    // 模式和上下文必须来自同一个池，防止按目标池模式解释源池快照。
    pool_snaps_mode = snap_pi->is_pool_snaps_mode();
    snapc = snap_pi->get_snap_context();
  }

  // 推进图时刷新配置，池已删除则保留原缓存。
  void update(OSDMapRef map);

  // 计算一次读租约的时长，续租调度还会另选提前量。
  ceph::timespan get_readable_interval(ConfigProxy &conf) const {
    double v = 0;
    // 按选项是否存在决定是否覆盖默认值，显式零值也走此分支。
    if (info.opts.get(pool_opts_t::READ_LEASE_INTERVAL, &v)) {
      // 池选项以秒计，转为租约计算使用的时间跨度。
      return ceph::make_timespan(v);
    } else {
      // 未指定时以心跳宽限秒数为基准。
      auto hbi = conf->osd_heartbeat_grace;
      // 默认比例无量纲，决定租约占宽限期的份额。
      auto fac = conf->osd_pool_default_read_lease_ratio;
      return ceph::make_timespan(hbi * fac);
    }
  }
};

template <>
struct fmt::formatter<PGPool> {
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const PGPool& pool, FormatContext& ctx)
  {
    return fmt::format_to(ctx.out(),
                          "{}/{}({})",
                          pool.id,
                          pool.name,
                          pool.info);
  }
};

struct PeeringCtx;

// [primary only] content recovery state
// 按目标 OSD 暂存待发消息，跨区间刷写期间可独立于事务保留。
struct BufferedRecoveryMessages {
#ifdef WITH_CRIMSON
  std::map<int, std::vector<MessageURef>> message_map;
#else
  std::map<int, std::vector<MessageRef>> message_map;
#endif

  BufferedRecoveryMessages() = default;
  // 从事件上下文接收已有消息，事务仍留给调用方。
  BufferedRecoveryMessages(PeeringCtx &ctx);

  // 把先前受阻的消息排在当前批次之前，保留每个目标内部的顺序。
  void accept_buffered_messages(BufferedRecoveryMessages &m) {
    // 只合并缓冲中出现的目标，其他发送队列保持原样。
    for (auto &[target, ls] : m.message_map) {
      // 取当前批次的队列，首次出现的目标从空队列开始。
      auto &ovec = message_map[target];
      // put buffered messages in front
      // 在旧队列尾部一次留足容纳新消息的空间。
      ls.reserve(ls.size() + ovec.size());
      // 移动消息引用以兼容独占所有权的消息类型。
      ls.insert(ls.end(), std::make_move_iterator(ovec.begin()), std::make_move_iterator(ovec.end()));
      // 清空移出后的槽位，交换后来源队列为空。
      ovec.clear();
      // 让当前上下文接管按先后顺序拼好的队列。
      ovec.swap(ls);
    }
  }

  // 这里只排入目标队列，实际发送由上下文的消费者负责。
  template <class MsgT> // MsgT = MessageRef for ceph-osd and MessageURef for crimson-osd
  void send_osd_message(int target, MsgT&& m) {
    message_map[target].emplace_back(std::forward<MsgT>(m));
  }
  // 将分片状态通知排给接收方。
  void send_notify(int to, const pg_notify_t &n);
  // 查询还需指明接收端的 PG 分片，同一 PG 的分片号可能不同。
  void send_query(int to, spg_t spgid, const pg_query_t &q);
  // 随 PG 信息携带适用的图版本范围，可附读租约或确认。
  void send_info(int to, spg_t to_spgid,
		 epoch_t min_epoch, epoch_t cur_epoch,
		 const pg_info_t &info,
		 std::optional<pg_lease_t> lease = {},
		 std::optional<pg_lease_ack_t> lease_ack = {});
};

// 同一对端的心跳收发路径和 PG 租约计算共享时钟差估计。
struct HeartbeatStamps : public RefCountedObject {
  // 按对端串行更新时钟差和启动版本，读者在同一临界区复制上下界。
  mutable ceph::mutex lock = ceph::make_mutex("HeartbeatStamps::lock");

  // 固定对端编号，多个 PG 可持有同一对象的引用。
  const int osd;

  // we maintain an upper and lower bound on the delta between our local
  // mono_clock time (minus the startup_time) to the peer OSD's mono_clock
  // time (minus its startup_time).
  //
  // delta is (remote_clock_time - local_clock_time), so that
  // local_time + delta -> peer_time, and peer_time - delta -> local_time.
  //
  // we have an upper and lower bound value on this delta, meaning the
  // value of the remote clock is somewhere between [my_time + lb, my_time + ub]
  //
  // conversely, if we have a remote timestamp T, then that is
  // [T - ub, T - lb] in terms of the local clock.  i.e., if you are
  // substracting the delta, then take care that you swap the role of the
  // lb and ub values.

  /// lower bound on peer clock - local clock
  // 对端单调时钟减本地时钟的下界，空值表示尚无样本。
  std::optional<ceph::signedspan> peer_clock_delta_lb;

  /// upper bound on peer clock - local clock
  // 对端回传的上界可能缺失，不能把未知偏差当成零。
  std::optional<ceph::signedspan> peer_clock_delta_ub;

  /// highest up_from we've seen from this rank
  // 记录已接受的心跳请求中最新的对端启动版本。
  epoch_t up_from = 0;

  void print(std::ostream& out) const {
    std::lock_guard l(lock);
    out << "hbstamp(osd." << osd << " up_from " << up_from
	<< " peer_clock_delta [";
    if (peer_clock_delta_lb) {
      out << *peer_clock_delta_lb;
    }
    out << ",";
    if (peer_clock_delta_ub) {
      out << *peer_clock_delta_ub;
    }
    out << "])";
  }

  // 发送心跳时把本端测得的下界换算成接收方视角的上界。
  void sent_ping(std::optional<ceph::signedspan> *delta_ub) {
    // 与接收路径互斥，复制完成后即可释放锁。
    std::lock_guard l(lock);
    // the non-primaries need a lower bound on remote clock - local clock.  if
    // we assume the transit for the last ping_reply was
    // instantaneous, that would be (the negative of) our last
    // peer_clock_delta_lb value.
    // 尚无下界时保持调用方的输出原值。
    if (peer_clock_delta_lb) {
      *delta_ub = - *peer_clock_delta_lb;
    }
  }

  // 收到请求时核对启动版本，并为应答计算反向时差上界。
  void got_ping(epoch_t this_up_from,
		ceph::signedspan now,
		ceph::signedspan peer_send_stamp,
		std::optional<ceph::signedspan> delta_ub,
		ceph::signedspan *out_delta_ub) {
    // 在一次加锁内完成版本筛选和两端采样，防止旧请求覆盖新数据。
    std::lock_guard l(lock);
    // 丢弃更早启动实例的请求，连应答输出也不改写。
    if (this_up_from < up_from) {
      return;
    }
    // 对端重新启动后以新版本筛选后续请求。
    if (this_up_from > up_from) {
      up_from = this_up_from;
    }
    // 发送早于接收，减去本地接收时刻所得差值包含传输延迟的扣减。
    peer_clock_delta_lb = peer_send_stamp - now;
    // 对端未携带估计时也要清除旧上界。
    peer_clock_delta_ub = delta_ub;
    // 交换时钟相减的方向后，下界取负即为对方的上界。
    *out_delta_ub = - *peer_clock_delta_lb;
  }

  // 应答路径直接采用本次样本，此接口没有启动版本参数。
  void got_ping_reply(ceph::signedspan now,
		      ceph::signedspan peer_send_stamp,
		      std::optional<ceph::signedspan> delta_ub) {
    // 与请求处理和租约读取共用同一把对端锁。
    std::lock_guard l(lock);
    // 用应答发送时刻和本地接收时刻更新下界，同时替换上界。
    peer_clock_delta_lb = peer_send_stamp - now;
    peer_clock_delta_ub = delta_ub;
  }

  // 租约换算一次取走成对的可选边界。
  void get_peer_clock_delta(
      std::optional<ceph::signedspan> *out_lb,
      std::optional<ceph::signedspan> *out_ub) const {
    // 持锁复制两个值，避免跨两次心跳拼出一对边界。
    std::lock_guard l(lock);
    *out_lb = peer_clock_delta_lb;
    *out_ub = peer_clock_delta_ub;
  }

private:
  // 通过引用计数工厂创建，允许心跳和 PG 分别持有。
  FRIEND_MAKE_REF(HeartbeatStamps);
  HeartbeatStamps(int o)
    : RefCountedObject(NULL),
      osd(o) {}
};
using HeartbeatStampsRef = ceph::ref_t<HeartbeatStamps>;

inline std::ostream& operator<<(std::ostream& out, const HeartbeatStamps& hb)
{
  hb.print(out);
  return out;
}


// 一次事件处理可同时产生存储修改和发往其他 OSD 的消息。
struct PeeringCtx : BufferedRecoveryMessages {
  // 收集日志、元数据及对象修改，由外层提交。
  ObjectStore::Transaction transaction;
  // 有工作线程心跳句柄时，耗时路径可据此重置超时。
  HBHandle* handle = nullptr;

  PeeringCtx() = default;

  // 禁止复制，避免同一批事务操作和消息被重复交付。
  PeeringCtx(const PeeringCtx &) = delete;
  PeeringCtx &operator=(const PeeringCtx &) = delete;

  // 允许整体移交这批尚未消费的结果。
  PeeringCtx(PeeringCtx &&) = default;
  PeeringCtx &operator=(PeeringCtx &&) = default;

  // 仅换掉事务，已排队的消息仍在原上下文中。
  void reset_transaction() {
    transaction = ObjectStore::Transaction();
  }
};

/**
 * Wraps PeeringCtx to hide the difference between buffering messages to
 * be sent after flush or immediately.
 */
// 给状态机提供借用视图，使刷写等待只改变消息去向。
struct PeeringCtxWrapper {
  // 由事件入口记录开始处理的时刻。
  utime_t start_time;
  // 指向本批发送队列或跨事件保留的缓冲区。
  BufferedRecoveryMessages &msgs;
  // 两种模式都把存储修改追加到调用者的事务。
  ObjectStore::Transaction &transaction;
  // 只借用原工作线程的心跳句柄。
  HBHandle * const handle = nullptr;

  // 正常情况下消息和事务来自同一个上下文。
  PeeringCtxWrapper(PeeringCtx &wrapped) :
    msgs(wrapped),
    transaction(wrapped.transaction),
    handle(wrapped.handle) {}

  // 等待刷写时改投暂存队列，避免过早公布新区间的结果。
  PeeringCtxWrapper(BufferedRecoveryMessages &buf, PeeringCtx &wrapped)
    : msgs(buf),
      transaction(wrapped.transaction),
      handle(wrapped.handle) {}

  PeeringCtxWrapper(PeeringCtxWrapper &&ctx) = default;

  // 按当前选定的消息去向转交引用。
  template <class MsgT> // MsgT = MessageRef for ceph-osd and MessageURef for crimson-osd
  void send_osd_message(int target, MsgT&& m) {
    msgs.send_osd_message(target, std::forward<MsgT>(m));
  }
  // 通知同样受区间刷写屏障约束。
  void send_notify(int to, const pg_notify_t &n) {
    msgs.send_notify(to, n);
  }
  // 保留目标分片和查询携带的历史范围。
  void send_query(int to, spg_t spgid, const pg_query_t &q) {
    msgs.send_query(to, spgid, q);
  }
  // 转交图版本和可选租约，缓冲期间也不重新计算期限。
  void send_info(int to, spg_t to_spgid,
		 epoch_t min_epoch, epoch_t cur_epoch,
		 const pg_info_t &info,
		 std::optional<pg_lease_t> lease = {},
		 std::optional<pg_lease_ack_t> lease_ack = {}) {
    msgs.send_info(to, to_spgid, min_epoch, cur_epoch, info,
		   lease, lease_ack);
  }
};

/* Encapsulates PG recovery process */
// 每个 PG 的状态机维护本地日志、分片历史以及缺失对象可用来源。
class PeeringState : public MissingLoc::MappingInfo {
public:
  // 宿主 PG 通过此接口承接状态转换产生的存储、调度和通信工作。
  struct PeeringListener : public EpochSource {
    /// Prepare t with written information
    // 依据脏标记将信息、历史和日志变更编码进调用者事务，提交由外层负责。
    virtual void prepare_write(
      pg_info_t &info,
      pg_info_t &last_written_info,
      PastIntervals &past_intervals,
      PGLog &pglog,
      bool dirty_info,
      bool dirty_big_info,
      bool need_write_epoch,
      ObjectStore::Transaction &t) = 0;

    /// Notify that a scrub has been requested
    // 把深度和修复模式交给宿主的巡检调度器。
    virtual void scrub_requested(scrub_level_t scrub_level, scrub_type_t scrub_type) = 0;

    /// Return current snap_trimq size
    // 返回待裁剪快照的队列长度。
    virtual uint64_t get_snap_trimq_size() const = 0;

    // 集群消息按目标和图版本交给宿主，是否附带地图更新由调用点选择。
    /// Send cluster message to osd
    #ifdef WITH_CRIMSON
    virtual void send_cluster_message(
      int osd, MessageURef m, epoch_t epoch, bool share_map_update=false) = 0;
    #else
    virtual void send_cluster_message(
      int osd, MessageRef m, epoch_t epoch, bool share_map_update=false) = 0;
    #endif
    /// Send pg_created to mon
    // 通知监视器指定 PG 已创建。
    virtual void send_pg_created(pg_t pgid) = 0;

    // 为租约提供本机单调时钟读数。
    virtual ceph::signedspan get_mnow() const = 0;
    // 取得指定 OSD 的共享时钟偏差样本。
    virtual HeartbeatStampsRef get_hb_stamps(int peer) = 0;
    // 延时续租携带重置版本，便于识别已过期的调度。
    virtual void schedule_renew_lease(epoch_t plr, ceph::timespan delay) = 0;
    // 在预计可读时重新检查，等待期间可能已切换区间。
    virtual void queue_check_readable(epoch_t lpr, ceph::timespan delay) = 0;
    // 让宿主重新评估等待读取的请求。
    virtual void recheck_readable() = 0;

    // 获取当前 PG 的日志保留目标条数。
    virtual unsigned get_target_pg_log_entries() const = 0;

    // ============ Flush state ==================
    /**
     * try_flush_or_schedule_async()
     *
     * If true, caller may assume all past operations on this pg
     * have been flushed.  Else, caller will receive an on_flushed()
     * call once the flush has completed.
     */
    // 同步刷完才返回真，否则由异步完成路径解除等待。
    virtual bool try_flush_or_schedule_async() = 0;
    /// Arranges for a commit on t to call on_flushed() once flushed.
    // 经典 PG 让事务应用和提交两个回调共享一次刷写凭据。
    virtual void start_flush_on_transaction(
      ObjectStore::Transaction &t) = 0;
    /// Notification that all outstanding flushes for interval have completed
    // 本区间待刷写计数归零后通知宿主。
    virtual void on_flushed() = 0;

    //============= Recovery ====================
    /// Arrange for even to be queued after delay
    // 按秒延迟重新投递带版本的状态机事件。
    virtual void schedule_event_after(
      PGPeeringEventRef event,
      float delay) = 0;
    /**
     * request_local_background_io_reservation
     *
     * Request reservation at priority with on_grant queued on grant
     * and on_preempt on preempt
     */
    // 移交本地后台资源获批和被抢占时各自投递的事件。
    virtual void request_local_background_io_reservation(
      unsigned priority,
      PGPeeringEventURef on_grant,
      PGPeeringEventURef on_preempt) = 0;
    /// Modify pending local background reservation request priority
    // 调整已经登记的本地请求优先级。
    virtual void update_local_background_io_priority(
      unsigned priority) = 0;
    /// Cancel pending local background reservation request
    // 退出等待或结束任务时撤销本地资源占用。
    virtual void cancel_local_background_io_reservation() = 0;
    /// Send a reservation request from source PG to target PG for pool migration
    // 由迁移源向目标池申请接收资源。
    virtual void pool_migration_request_target_reservation() = 0;
    /// Send a reservation release from source PG to target PG for pool migration
    // 源端结束或中断时通知目标释放占用。
    virtual void pool_migration_release_target_reservation() = 0;

    /**
     * request_remote_background_io_reservation
     *
     * Request reservation at priority with on_grant queued on grant
     * and on_preempt on preempt
     */
    // 为其他主分片发起的恢复申请本机接收资源。
    virtual void request_remote_recovery_reservation(
      unsigned priority,
      PGPeeringEventURef on_grant,
      PGPeeringEventURef on_preempt) = 0;
    /// Cancel pending remote background reservation request
    // 取消等待或归还已经授予的远端恢复名额。
    virtual void cancel_remote_recovery_reservation() = 0;

    /// Arrange for on_commit to be queued upon commit of t
    // 指定事务提交后才投递事件，供激活等步骤确认持久化。
    virtual void schedule_event_on_commit(
      ObjectStore::Transaction &t,
      PGPeeringEventRef on_commit) = 0;

    //============================ HB =============================
    /// Update hb set to peers
    // 用当前需要保持心跳的 OSD 集合更新宿主。
    virtual void update_heartbeat_peers(std::set<int> peers) = 0;

    /// Std::set targets being probed in this interval
    // 对历史区间中仍需探测的分片额外保持联系。
    virtual void set_probe_targets(const std::set<pg_shard_t> &probe_set) = 0;
    /// Clear targets being probed in this interval
    // 退出探测阶段时撤销额外目标。
    virtual void clear_probe_targets() = 0;

    /// Queue for a pg_temp of wanted
    // 将期望的临时 acting 顺序交给宿主向监视器申请。
    virtual void queue_want_pg_temp(const std::vector<int> &wanted) = 0;
    /// Clear queue for a pg_temp of wanted
    // 清除尚待上报的临时映射意向。
    virtual void clear_want_pg_temp() = 0;

    /// Send notification that PG has completed a pool migration
    // 向监视器报告池迁移进度达到完成条件。
    virtual void send_pg_migrated_pool() = 0;

    /// Arrange for stats to be shipped to mon to be updated for this pg
    // 发布 PG 状态供 OSD 汇总。
    virtual void publish_stats_to_osd() = 0;
    /// Clear stats to be shipped to mon for this pg
    // 撤下已不适合继续发布的统计。
    virtual void clear_publish_stats() = 0;

    /// Notification to check outstanding operation targets
    // 按新图检查正在拉取对象的来源是否仍可用。
    virtual void check_recovery_sources(const OSDMapRef& newmap) = 0;
    /// Notification to check outstanding blocklist
    // 根据封禁列表清理失效的观察者。
    virtual void check_blocklisted_watchers() = 0;
    /// Notification to clear state associated with primary
    // 让宿主清理仅旧主分片持有的工作状态。
    virtual void clear_primary_state() = 0;

    // =================== Event notification ====================
    // 池配置变化后同步依赖配置的宿主状态。
    virtual void on_pool_change() = 0;
    // 切换本地角色时通知宿主调整职责。
    virtual void on_role_change() = 0;
    // 区间切换时将宿主清理产生的修改纳入同一事务。
    virtual void on_change(ObjectStore::Transaction &t) = 0;
    // 激活时移交需要裁剪的快照区间。
    virtual void on_activate(interval_set<snapid_t> to_trim) = 0;
    // 副本激活有额外工作时由宿主覆盖。
    virtual void on_replica_activate() {}
    // 激活收尾时允许宿主使用当前线程的心跳句柄。
    virtual void on_activate_complete(HBHandle *handle) = 0;
    // 宣告进入新映射区间，重置依赖旧布局的工作。
    virtual void on_new_interval() = 0;
    // 进入干净状态时取得宿主提供的后续回调。
    virtual Context *on_clean() = 0;
    // 在激活提交确认路径通知宿主继续工作。
    virtual void on_activate_committed(HBHandle *handle) = 0;
    // 离开主分片活动状态时撤销相应工作。
    virtual void on_active_exit() = 0;

    // ====================== PG deletion =======================
    /// Notification of removal complete, t must be populated to complete removal
    // 删除 PG 前把宿主清理操作加入事务。
    virtual void on_removal(ObjectStore::Transaction &t) = 0;
    /// Perform incremental removal work
    // 返回下批起点和是否仍要继续，返回假时删除状态终止机器。
    virtual std::pair<ghobject_t, bool> do_delete_work(
      ObjectStore::Transaction &t, ghobject_t _next) = 0;

    // ======================= PG Merge =========================
    // 区间变化后撤销先前的合并就绪声明。
    virtual void clear_ready_to_merge() = 0;
    // 目标仍缺指定来源时记录双方的依赖。
    virtual void set_not_ready_to_merge_target(pg_t pgid, pg_t src) = 0;
    // 来源尚未就绪时撤下其可合并标志。
    virtual void set_not_ready_to_merge_source(pg_t pgid) = 0;
    // 用最新更新版本和启动、干净时期标记目标就绪。
    virtual void set_ready_to_merge_target(eversion_t lu, epoch_t les, epoch_t lec) = 0;
    // 来源用自身更新版本报告就绪。
    virtual void set_ready_to_merge_source(eversion_t lu) = 0;

    // ==================== Std::map notifications ===================
    // 活动主分片完成地图激活时执行宿主工作。
    virtual void on_active_actmap() = 0;
    // 活动期间逐图推进时交给宿主检查变化。
    virtual void on_active_advmap(const OSDMapRef &osdmap) = 0;
    // 取得集群裁剪历史地图时可用的下界。
    virtual epoch_t cluster_osdmap_trim_lower_bound() = 0;

    // ============ recovery reservation notifications ==========
    // 回填资源齐备后启动实际工作。
    virtual void on_backfill_reserved() = 0;
    // 回填暂停时由宿主停止相应任务。
    virtual void on_backfill_suspended() = 0;
    // 恢复名额齐备后通知宿主安排对象恢复。
    virtual void on_recovery_reserved() = 0;
    // 恢复取消时撤回宿主任务。
    virtual void on_recovery_cancelled() = 0;
    // 迁移源拿到资源后才可安排复制。
    virtual void on_pool_migration_source_reserved() = 0;
    // 暂停源端继续发起复制。
    virtual void on_pool_migration_source_suspended() = 0;
    /// A suspended source wants to resume after delay seconds. If copies are
    /// still in flight, the listener drains them first, posts DoPoolMigration
    /// itself once they are gone and returns true; otherwise it returns false
    /// and the state machine schedules the resume.
    // 返回真表示宿主接管排空后的重试，默认由状态机延时重投。
    virtual bool pool_migration_resume_after_drain(float delay) {
      return false;
    }
    // 目标获批后在当前事件上下文中准备接收迁移。
    virtual void on_pool_migration_target_reserved(HBHandle *handle) = 0;
    // 区分因空间不足暂停和其他暂停原因。
    virtual void on_pool_migration_target_suspended(bool toofull) = 0;

    // ================recovery space accounting ================
    // 按主端和本地字节量估算空间需求，迁移还可传入对象数。
    virtual bool try_reserve_recovery_space(
      int64_t primary_num_bytes,
      int64_t local_num_bytes,
      int64_t num_objects = 0,
      bool pool_migration = false) = 0;
    // 归还之前预记的恢复空间。
    virtual void unreserve_recovery_space() = 0;

    // ================== Peering log events ====================
    /// Get handler for rolling forward/back log entries
    // 获取绑定当前事务的日志处理器，使回滚和对象修改一起提交。
    virtual PGLog::LogEntryHandlerRef get_log_handler(
      ObjectStore::Transaction &t) = 0;

    // ============ On disk representation changes ==============
    // 切换删除跟踪语义时重建包含删除项的缺失集合。
    virtual void rebuild_missing_set_with_deletes(PGLog &pglog) = 0;

    // ======================= Logging ==========================
    virtual PerfCounters &get_peering_perf() = 0;
    virtual PerfCounters &get_perf_logger() = 0;
    virtual void log_state_enter(const char *state) = 0;
    virtual void log_state_exit(
      const char *state_name, utime_t enter_time,
      uint64_t events, utime_t event_dur) = 0;
    virtual void dump_recovery_info(ceph::Formatter *f) const = 0;

    virtual OstreamTemp get_clog_info() = 0;
    virtual OstreamTemp get_clog_error() = 0;
    virtual OstreamTemp get_clog_debug() = 0;

    virtual ~PeeringListener() {}
  };

  struct QueryState : boost::statechart::event< QueryState > {
    ceph::Formatter *f;
    explicit QueryState(ceph::Formatter *f) : f(f) {}
    void print(std::ostream *out) const {
      *out << "Query";
    }
  };

  struct QueryUnfound : boost::statechart::event< QueryUnfound > {
    ceph::Formatter *f;
    explicit QueryUnfound(ceph::Formatter *f) : f(f) {}
    void print(std::ostream *out) const {
      *out << "QueryUnfound";
    }
  };

  // 逐图推进时同时保留前后两张图，供各层判断是否重启对等协商。
  struct AdvMap : boost::statechart::event< AdvMap > {
    // 新图决定接下来采用的布局和存活状态。
    OSDMapRef osdmap;
    // 对照旧图识别池参数和成员变更。
    OSDMapRef lastmap;
    // 分别保存期望布局与实际服务布局的有序副本。
    std::vector<int> newup, newacting;
    // 单独传递两组主 OSD，避免从向量首项推断。
    int up_primary, acting_primary;
    // 事件可在转入 Reset 后重新投递，构造时复制布局。
    AdvMap(
      OSDMapRef osdmap, OSDMapRef lastmap,
      std::vector<int>& newup, int up_primary,
      std::vector<int>& newacting, int acting_primary):
      osdmap(osdmap), lastmap(lastmap),
      newup(newup),
      newacting(newacting),
      up_primary(up_primary),
      acting_primary(acting_primary) {}
    void print(std::ostream *out) const {
      *out << "AdvMap";
    }
  };

  // 一批地图推进完毕后再让当前状态按最新图采取行动。
  struct ActMap : boost::statechart::event< ActMap > {
    ActMap() : boost::statechart::event< ActMap >() {}
    void print(std::ostream *out) const {
      *out << "ActMap";
    }
  };
  // 协商具备激活条件时携带选定的激活版本。
  struct Activate : boost::statechart::event< Activate > {
    // 保存发起激活时的图版本，供更新启动历史使用。
    epoch_t activation_epoch;
    explicit Activate(epoch_t q) : boost::statechart::event< Activate >(),
			  activation_epoch(q) {}
    void print(std::ostream *out) const {
      *out << "Activate from " << activation_epoch;
    }
  };
  // 事务提交回调投递此事件，区分处理时和发起激活时的版本。
  struct ActivateCommitted : boost::statechart::event< ActivateCommitted > {
    // 标识处理激活所用的地图版本。
    epoch_t epoch;
    // 保留本次激活对应的原始版本。
    epoch_t activation_epoch;
    explicit ActivateCommitted(epoch_t e, epoch_t ae)
      : boost::statechart::event< ActivateCommitted >(),
	epoch(e),
	activation_epoch(ae) {}
    void print(std::ostream *out) const {
      *out << "ActivateCommitted from " << activation_epoch
	   << " processed at " << epoch;
    }
  };
public:
  // 回填遇到无法定位来源的对象时通知回填状态暂停。
  struct UnfoundBackfill : boost::statechart::event<UnfoundBackfill> {
    explicit UnfoundBackfill() {}
    void print(std::ostream *out) const {
      *out << "UnfoundBackfill";
    }
  };
  // 增量恢复遇到来源不足时走独立的暂停路径。
  struct UnfoundRecovery : boost::statechart::event<UnfoundRecovery> {
    explicit UnfoundRecovery() {}
    void print(std::ostream *out) const {
      *out << "UnfoundRecovery";
    }
  };

  // 将巡检深度和是否修复分别传给主分片。
  struct RequestScrub : boost::statechart::event<RequestScrub> {
    scrub_level_t deep;
    scrub_type_t repair;
    explicit RequestScrub(bool d, bool r) : deep(scrub_level_t(d)), repair(scrub_type_t(r)) {}
    void print(std::ostream *out) const {
      *out << "RequestScrub(" << ((deep==scrub_level_t::deep) ? "deep" : "shallow")
	   << ((repair==scrub_type_t::do_repair) ? " repair)" : ")");
    }
  };

  // 初始化完成后从 Initial 转到 Reset。
  TrivialEvent(Initialize)
  // 收齐所需历史信息后才进入日志选择阶段。
  TrivialEvent(GotInfo)
  // 缺失查询已完成，但还需等待地图确认本机的存活区间。
  TrivialEvent(NeedUpThru)
  // 回填结束后由当前子状态判断还需哪些恢复工作。
  TrivialEvent(Backfilled)
  // 本地回填名额获批后才开始申请远端名额。
  TrivialEvent(LocalBackfillReserved)
  // 接收端空间不足时触发拒绝应答。
  TrivialEvent(RejectTooFullRemoteReservation)
  // 需要按对象范围回填时启动本地预约。
  TrivialEvent(RequestBackfill)
  // 恢复接收名额被抢占，需通知发起方。
  TrivialEvent(RemoteRecoveryPreempted)
  // 回填接收名额被抢占时走回填撤销路径。
  TrivialEvent(RemoteBackfillPreempted)
  // 回填期间发现空间不足，触发暂停或拒绝。
  TrivialEvent(BackfillTooFull)
  // 恢复参与者中有成员满载时中止本轮本地预约。
  TrivialEvent(RecoveryTooFull)

  // 本地分片匹配实际主分片，进入主端协商。
  TrivialEvent(MakePrimary)
  // 非主分片先等待主端提供激活依据。
  TrivialEvent(MakeStray)
  // 当前 acting 不适用，等待监视器更新临时映射。
  TrivialEvent(NeedActingChange)
  // 找不到可衔接的历史或可用组合时进入不完整状态。
  TrivialEvent(IsIncomplete)
  // 补齐稀疏日志所需的历史后重新选择日志来源。
  TrivialEvent(RepeatGetLog)
  // 旧区间仍依赖离线分片时暂停收集。
  TrivialEvent(IsDown)

  // 恢复工作结束后仍需检查激活确认和干净条件。
  TrivialEvent(AllReplicasRecovered)
  // 请求从本地名额开始安排增量恢复。
  TrivialEvent(DoRecovery)
  // 本地名额到手后转向各远端申请。
  TrivialEvent(LocalRecoveryReserved)
  // 所需远端均已授权，允许开始恢复。
  TrivialEvent(AllRemotesReserved)
  // 回填目标全部授权后才能进入回填状态。
  TrivialEvent(AllBackfillsReserved)
  // 触发从已恢复到检查干净条件的转换。
  TrivialEvent(GoClean)

  // 迁移源报告复制工作完成。
  TrivialEvent(PoolMigrationDone)
  // 目标侧所需的接收预约已经集齐。
  TrivialEvent(AllPoolMigrationsReserved)
  // 发起或恢复源端迁移调度。
  TrivialEvent(DoPoolMigration)
  // 本地资源到位后允许源端开始复制。
  TrivialEvent(LocalPoolMigrationReserved)
  // 迁移对象缺乏来源时停止当前批次。
  TrivialEvent(PoolMigrationStoppedUnfound)
  // 空间限制触发迁移暂停。
  TrivialEvent(PoolMigrationStoppedTooFull)
  // 目标撤销名额时停止源端工作。
  TrivialEvent(PoolMigrationStoppedRevoked)

  // 保留迁移出错原因，供活动状态决定后续动作。
  struct PoolMigrationStoppedError : boost::statechart::event< PoolMigrationStoppedError > {
    // 透传复制路径返回的错误码。
    int error_code;
    explicit PoolMigrationStoppedError(int err) : error_code(err) {}
    void print(std::ostream *out) const {
      *out << "PoolMigrationStoppedError(" << error_code << ")";
    }
  };

  // 源端停止时撤回目标侧的迁移请求。
  TrivialEvent(StopTargetPoolMigration)

  // 本地提交和参与分片的激活确认已经集齐。
  TrivialEvent(AllReplicasActivated)

  // 旧区间刷写结束后允许释放被阻塞的消息。
  TrivialEvent(IntervalFlush)

  // 接到删除指令后先进入资源等待阶段。
  TrivialEvent(DeleteStart)
  // 推动一个删除批次，避免一次遍历整个 PG。
  TrivialEvent(DeleteSome)

  // 下面两对事件分别设置和撤销恢复、回填的强制优先级。
  TrivialEvent(SetForceRecovery)
  TrivialEvent(UnsetForceRecovery)
  TrivialEvent(SetForceBackfill)
  TrivialEvent(UnsetForceBackfill)

  // 删除取得资源后开始分批工作，被打断则重新等待。
  TrivialEvent(DeleteReserved)
  TrivialEvent(DeleteInterrupted)

  // 等待期限到达时重新评估可读条件。
  TrivialEvent(CheckReadable)

  // 绑定本轮事件的事务，按刷写状态选择消息队列。
  void start_handle(PeeringCtx *new_ctx);
  // 事件返回时解除借用，跨事件缓冲仍由状态机保存。
  void end_handle();
  // 旧操作尚未刷完时将后续消息改投独立队列。
  void begin_block_outgoing();
  // 收到刷写完成事件后把旧消息前插到本轮队列。
  void end_block_outgoing();
  // 再次重置时丢弃已不适用于新区间的暂存消息。
  void clear_blocked_outgoing();
 private:

  /* States */
  struct Initial;
  // 状态图以 Initial 为入口，各子状态经外层对象共享同一份 PG 数据。
  class PeeringMachine : public boost::statechart::state_machine< PeeringMachine, Initial > {
  public:
    // 指回持有状态机的 PG 协商对象。
    PeeringState *state;
    PGStateHistory *state_history;
    // 读取该实例使用的配置。
    CephContext *cct;
    // 将事件归属到具体 PG 和本地分片。
    spg_t spgid;
    DoutPrefixProvider *dpp;
    // 通过宿主接口移交实际存储和异步调度工作。
    PeeringListener *pl;

    utime_t event_time;
    uint64_t event_count;

    // diagnostic fields populated just before a Crashed transition
    std::string last_event_desc;
    const char *last_exited_state = nullptr;

    void clear_event_counters() {
      event_time = utime_t();
      event_count = 0;
    }

    void log_enter(const char *state_name);
    void log_exit(const char *state_name, utime_t duration);

    // 借用外层提供的状态和服务，生命周期由外层维持。
    PeeringMachine(
      PeeringState *state, CephContext *cct,
      spg_t spgid,
      DoutPrefixProvider *dpp,
      PeeringListener *pl,
      PGStateHistory *state_history) :
      state(state),
      state_history(state_history),
      cct(cct), spgid(spgid),
      dpp(dpp), pl(pl),
      event_count(0) {}

    /* Accessor functions for state methods */
    // 状态动作把回滚和元数据写入当前事件的事务。
    ObjectStore::Transaction& get_cur_transaction() {
      // 无上下文的查询事件不能访问存储事务。
      ceph_assert(state->rctx);
      return state->rctx->transaction;
    }

    // 同时需要事务和出站消息时取本轮视图。
    PeeringCtxWrapper &get_recovery_ctx() {
      // 只允许在已绑定上下文的事件处理期间借用。
      ceph_assert(state->rctx);
      return *(state->rctx);
    }

    // 通知通过当前视图排队，以遵守刷写期间的发送限制。
    void send_notify(int to, const pg_notify_t &n) {
      // 必须存在本轮消息接收队列。
      ceph_assert(state->rctx);
      state->rctx->send_notify(to, n);
    }
    // 查询按接收方分片构造目的标识。
    void send_query(int to, const pg_query_t &query) {
      state->rctx->send_query(
	to,
	// 复用逻辑 PG 编号，分片号取自查询的目标端。
	spg_t(spgid.pgid, query.to),
	query);
    }
  };
  friend class PeeringMachine;

  /* States */
  // Initial
  // Reset
  // Started
  //   Start
  //   Primary
  //     WaitActingChange
  //     Peering
  //       GetInfo
  //       GetLog
  //       GetMissing
  //       WaitUpThru
  //       Incomplete
  //     Active
  //       Activating
  //       Clean
  //       Recovered
  //       Backfilling
  //       WaitRemoteBackfillReserved
  //       WaitLocalBackfillReserved
  //       NotBackfilling
  //       NotRecovering
  //       Recovering
  //       WaitRemoteRecoveryReserved
  //       WaitLocalRecoveryReserved
  //       WaitRemotePoolMigrationReserved
  //       WaitLocalPoolMigrationReserved
  //       MigratingSource
  //       MigratingTarget
  //       NotMigrating
  //   ReplicaActive
  //     RepNotRecovering
  //     RepRecovering
  //     RepWaitBackfillReserved
  //     RepWaitRecoveryReserved
  //     RepWaitPoolMigrationReserved
  //   Stray
  //   ToDelete
  //     WaitDeleteReserved
  //     Deleting
  // Crashed

  // 未匹配的事件落入异常状态，暴露不允许的状态转换。
  struct Crashed : boost::statechart::state< Crashed, PeeringMachine >, NamedState {
    explicit Crashed(my_context ctx);
  };

  struct Reset;

  // 初始化事件建立重置起点，空事件和创建事件可在此消耗。
  struct Initial : boost::statechart::state< Initial, PeeringMachine >, NamedState {
    explicit Initial(my_context ctx);
    void exit();

    typedef boost::mpl::list <
      boost::statechart::transition< Initialize, Reset >,
      boost::statechart::custom_reaction< NullEvt >,
      boost::statechart::custom_reaction< PgCreateEvt >,
      // 列表末尾捕获未列出的事件，避免意外进入正常协商。
      boost::statechart::transition< boost::statechart::event_base, Crashed >
      > reactions;

    boost::statechart::result react(const MNotifyRec&);
    boost::statechart::result react(const MInfoRec&);
    boost::statechart::result react(const MLogRec&);
    // 仅对派发到这个通用重载的事件执行空操作。
    boost::statechart::result react(const boost::statechart::event_base&) {
      return discard_event();
    }
  };

  // 重置后先处理积累的地图变化，待地图激活才选角色。
  struct Reset : boost::statechart::state< Reset, PeeringMachine >, NamedState {
    explicit Reset(my_context ctx);
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< AdvMap >,
      boost::statechart::custom_reaction< ActMap >,
      boost::statechart::custom_reaction< NullEvt >,
      boost::statechart::custom_reaction< PgCreateEvt >,
      boost::statechart::custom_reaction< IntervalFlush >,
      boost::statechart::transition< boost::statechart::event_base, Crashed >
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 对照前后映射判断是否建立新区间。
    boost::statechart::result react(const AdvMap&);
    // 按需通告主端并更新心跳目标，然后进入 Started 选择角色。
    boost::statechart::result react(const ActMap&);
    // 即使仍在重置阶段也可接收刷写结束通知。
    boost::statechart::result react(const IntervalFlush&);
    boost::statechart::result react(const boost::statechart::event_base&) {
      return discard_event();
    }
  };

  struct Start;

  // 主端和副本共用此层处理地图变化与区间刷写。
  struct Started : boost::statechart::state< Started, PeeringMachine, Start >, NamedState {
    explicit Started(my_context ctx);
    // 离开整个运行区间时清除旧租约造成的等待和迟滞状态。
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< AdvMap >,
      boost::statechart::custom_reaction< IntervalFlush >,
      // ignored
      // 子状态未接管的这些控制事件由外层消耗。
      boost::statechart::custom_reaction< NullEvt >,
      boost::statechart::custom_reaction< PgCreateEvt >,
      boost::statechart::custom_reaction<SetForceRecovery>,
      boost::statechart::custom_reaction<UnsetForceRecovery>,
      boost::statechart::custom_reaction<SetForceBackfill>,
      boost::statechart::custom_reaction<UnsetForceBackfill>,
      boost::statechart::custom_reaction<RequestScrub>,
      boost::statechart::custom_reaction<CheckReadable>,
      // crash
      boost::statechart::transition< boost::statechart::event_base, Crashed >
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 检测到需要重启协商的变化时把地图交回 Reset。
    boost::statechart::result react(const AdvMap&);
    // 解除消息阻塞，使下一批发送包含已暂存的结果。
    boost::statechart::result react(const IntervalFlush&);
    boost::statechart::result react(const boost::statechart::event_base&) {
      return discard_event();
    }
  };

  struct Primary;
  struct Stray;

  // 按实际主分片身份分流，非主分片先进入 Stray。
  struct Start : boost::statechart::state< Start, Started >, NamedState {
    explicit Start(my_context ctx);
    void exit();

    typedef boost::mpl::list <
      boost::statechart::transition< MakePrimary, Primary >,
      boost::statechart::transition< MakeStray, Stray >
      > reactions;
  };

  struct Peering;
  struct WaitActingChange;
  struct Incomplete;
  struct Down;

  // 主端从 Peering 开始，活动前后共享通知和优先级控制。
  struct Primary : boost::statechart::state< Primary, Started, Peering >, NamedState {
    explicit Primary(my_context ctx);
    // 离开主端角色时撤销期望布局，通知宿主清理主端工作。
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< ActMap >,
      boost::statechart::custom_reaction< MNotifyRec >,
      boost::statechart::custom_reaction<SetForceRecovery>,
      boost::statechart::custom_reaction<UnsetForceRecovery>,
      boost::statechart::custom_reaction<SetForceBackfill>,
      boost::statechart::custom_reaction<UnsetForceBackfill>,
      boost::statechart::custom_reaction<RequestScrub>
      > reactions;
    // 地图激活时向宿主发布主端的最新状态。
    boost::statechart::result react(const ActMap&);
    // 接纳子状态未单独处理的副本通告。
    boost::statechart::result react(const MNotifyRec&);
    // 分别响应恢复和回填的提权及撤销请求。
    boost::statechart::result react(const SetForceRecovery&);
    boost::statechart::result react(const UnsetForceRecovery&);
    boost::statechart::result react(const SetForceBackfill&);
    boost::statechart::result react(const UnsetForceBackfill&);
    // 把巡检请求的两种模式交给宿主。
    boost::statechart::result react(const RequestScrub&);
  };

  // 已请求改变 acting，等待新图期间不再按旧布局合并回复。
  struct WaitActingChange : boost::statechart::state< WaitActingChange, Primary>,
		      NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< AdvMap >,
      boost::statechart::custom_reaction< MLogRec >,
      boost::statechart::custom_reaction< MInfoRec >,
      boost::statechart::custom_reaction< MNotifyRec >
      > reactions;
    explicit WaitActingChange(my_context ctx);
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 若期望成员下线则重新投递地图并回到 Reset。
    boost::statechart::result react(const AdvMap&);
    // 忽略等待期间抵达的日志、信息和通告。
    boost::statechart::result react(const MLogRec&);
    boost::statechart::result react(const MInfoRec&);
    boost::statechart::result react(const MNotifyRec&);
    void exit();
  };

  struct GetInfo;
  struct Active;

  // 主端从历史探测开始，收齐日志和缺失信息后才有条件激活。
  struct Peering : boost::statechart::state< Peering, Primary, GetInfo >, NamedState {
    // 从过去可能写入的区间推导须探测或等待的分片。
    PastIntervals::PriorSet prior_set;
    // 记录最新启动时期的门槛是否由历史字段给出。
    bool history_les_bound;  //< need osd_find_best_info_ignore_history_les

    explicit Peering(my_context ctx);
    // 退出协商时清除协商标志并撤销额外的历史探测目标。
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      // 激活事件退出协商层，进入 Active 的 Activating 子状态。
      boost::statechart::transition< Activate, Active >,
      boost::statechart::custom_reaction< AdvMap >
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 新图影响历史探测集合时重新协商，否则更新存活和旧租约约束。
    boost::statechart::result react(const AdvMap &advmap);
  };

  struct WaitLocalRecoveryReserved;
  struct WaitRemotePoolMigrationReserved;
  struct Activating;
  // 进入活动层仍需等待激活提交，恢复和回填可以继续进行。
  struct Active : boost::statechart::state< Active, Primary, Activating >, NamedState {
    explicit Active(my_context ctx);
    // 离开活动层时取消本地预约、清空等待标识并通知宿主。
    void exit();

    // 对恢复参与者按 OSD 去重，排除本机预约。
    const std::set<pg_shard_t> remote_shards_to_reserve_recovery;
    // 回填只向目标所在的远端 OSD 申请名额。
    const std::set<pg_shard_t> remote_shards_to_reserve_backfill;
    // 迁移目标按 acting 去重，主端也要取得接收名额。
    const std::set<pg_shard_t> remote_shards_to_reserve_migration;
    // 标记是否已处理全部分片的激活确认。
    bool all_replicas_activated;
    // 当前子状态无法立即接收迁移时记住未撤销的请求。
    bool pool_migration_target_reservation_requested;
    // 缓存源端字节数，重投时用于目标空间估算。
    int64_t pool_migration_target_reservation_num_bytes;
    // 同时保留源端对象数，等待期间不丢失估算依据。
    int64_t pool_migration_target_reservation_num_objects;

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< ActMap >,
      boost::statechart::custom_reaction< AdvMap >,
      boost::statechart::custom_reaction< MInfoRec >,
      boost::statechart::custom_reaction< MNotifyRec >,
      boost::statechart::custom_reaction< MLogRec >,
      boost::statechart::custom_reaction< MTrim >,
      boost::statechart::custom_reaction< Backfilled >,
      boost::statechart::custom_reaction< ActivateCommitted >,
      boost::statechart::custom_reaction< AllReplicasActivated >,
      boost::statechart::custom_reaction< DeferRecovery >,
      boost::statechart::custom_reaction< DeferBackfill >,
      boost::statechart::custom_reaction< UnfoundRecovery >,
      boost::statechart::custom_reaction< UnfoundBackfill >,
      boost::statechart::custom_reaction< RemoteReservationRevokedTooFull>,
      boost::statechart::custom_reaction< RemoteReservationRevoked>,
      boost::statechart::custom_reaction< DoRecovery>,
      boost::statechart::custom_reaction< RenewLease>,
      boost::statechart::custom_reaction< MLeaseAck>,
      boost::statechart::custom_reaction< CheckReadable>,
      boost::statechart::custom_reaction< PgCreateEvt >,
      boost::statechart::custom_reaction< DeferPoolMigration >,
      boost::statechart::custom_reaction< PoolMigrationDone >,
      boost::statechart::custom_reaction< PoolMigrationStoppedUnfound >,
      boost::statechart::custom_reaction< PoolMigrationStoppedTooFull >,
      boost::statechart::custom_reaction< PoolMigrationStoppedRevoked >,
      boost::statechart::custom_reaction< PoolMigrationStoppedError >,
      boost::statechart::custom_reaction< StartTargetPoolMigration >,
      boost::statechart::custom_reaction< StopTargetPoolMigration >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevokedTooFull>,
      boost::statechart::custom_reaction< RemotePoolMigrationRevoked>,
      boost::statechart::custom_reaction< RemotePoolMigrationRejectedTooFull>
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 地图激活和逐图推进分别触发宿主检查。
    boost::statechart::result react(const ActMap&);
    boost::statechart::result react(const AdvMap&);
    // 只给参与分片的首次确认记账，全部确认前暂缓共享新的启动历史。
    boost::statechart::result react(const MInfoRec& infoevt);
    // 处理后到的分片信息，继续寻找缺失对象的来源。
    boost::statechart::result react(const MNotifyRec& notevt);
    // 活动期收到的日志用于核对副本缺失情况。
    boost::statechart::result react(const MLogRec& logevt);
    // 收下对端落盘完整点并重算最小值，实际日志裁剪另行执行。
    boost::statechart::result react(const MTrim& trimevt);
    // 只有仍在回填的子状态才应消费完成通知并转换。
    boost::statechart::result react(const Backfilled&) {
      return discard_event();
    }
    // 本地激活事务提交后将自身计入确认集合。
    boost::statechart::result react(const ActivateCommitted&);
    // 集齐确认后更新激活标记，并检查合并及可写条件。
    boost::statechart::result react(const AllReplicasActivated&);
    // 主端定时续租并安排下一轮。
    boost::statechart::result react(const RenewLease&);
    // 按发送者更新确认上界，必要时重新检查等待的读请求。
    boost::statechart::result react(const MLeaseAck&);
    // 未处于相应工作阶段时忽略迟到的恢复和回填延期。
    boost::statechart::result react(const DeferRecovery& evt) {
      return discard_event();
    }
    boost::statechart::result react(const DeferBackfill& evt) {
      return discard_event();
    }
    // 子状态已退出时不再因旧的来源不足通知暂停当前任务。
    boost::statechart::result react(const UnfoundRecovery& evt) {
      return discard_event();
    }
    boost::statechart::result react(const UnfoundBackfill& evt) {
      return discard_event();
    }
    // 旧预约的空间撤销和普通撤销都不能中断无关任务。
    boost::statechart::result react(const RemoteReservationRevokedTooFull&) {
      return discard_event();
    }
    boost::statechart::result react(const RemoteReservationRevoked&) {
      return discard_event();
    }
    // 没有子状态接受恢复请求时不重复启动。
    boost::statechart::result react(const DoRecovery&) {
      return discard_event();
    }
    // 到期后重新检查旧区间读权限是否已失效。
    boost::statechart::result react(const CheckReadable&);
    boost::statechart::result react(const PgCreateEvt&);
    // 未处于迁移源状态时消耗迟到的延期和完成事件。
    boost::statechart::result react(const DeferPoolMigration& evt) {
      return discard_event();
    }
    boost::statechart::result react(const PoolMigrationDone& evt) {
      return discard_event();
    }
    // 来源不足仍需由活动层记录迁移受阻。
    boost::statechart::result react(const PoolMigrationStoppedUnfound& evt);
    // 仅迁移子状态负责处理空间不足或名额撤回后的暂停。
    boost::statechart::result react(const PoolMigrationStoppedTooFull& evt) {
      return discard_event();
    }
    boost::statechart::result react(const PoolMigrationStoppedRevoked& evt) {
      return discard_event();
    }
    // 将带错误码的停止事件交给活动层处理。
    boost::statechart::result react(const PoolMigrationStoppedError& evt);
    // 暂时不能直接迁移时先缓存请求，等恢复和激活结束再重投。
    boost::statechart::result react(const StartTargetPoolMigration& evt) {
      // 后到的启动请求覆盖此前缓存的容量估计。
      pool_migration_target_reservation_requested = true;
      pool_migration_target_reservation_num_bytes = evt.source_num_bytes;
      pool_migration_target_reservation_num_objects = evt.source_num_objects;
      return discard_event();
    }
    // 停止请求撤销待办标记，旧容量值不再触发预约。
    boost::statechart::result react(const StopTargetPoolMigration& evt) {
      pool_migration_target_reservation_requested = false;
      return discard_event();
    }
    // 没有等待或持有迁移名额时忽略迟到的撤销与拒绝。
    boost::statechart::result react(const RemotePoolMigrationRevokedTooFull& evt) {
      return discard_event();
    }
    boost::statechart::result react(const RemotePoolMigrationRevoked& evt) {
      return discard_event();
    }
    boost::statechart::result react(const RemotePoolMigrationRejectedTooFull& evt) {
      return discard_event();
    }
    // 主端和参与分片均确认后发出全部激活事件。
    void all_activated_and_committed();
  };

  // 干净阶段可因新缺失重新申请恢复，也可接收目标池迁移。
  struct Clean : boost::statechart::state< Clean, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::transition< DoRecovery, WaitLocalRecoveryReserved >,
      boost::statechart::custom_reaction<StartTargetPoolMigration>,
      boost::statechart::custom_reaction<RemotePoolMigrationReserved>,
      boost::statechart::custom_reaction<SetForceRecovery>,
      boost::statechart::custom_reaction<SetForceBackfill>
    > reactions;
    explicit Clean(my_context ctx);
    // 离开干净状态即撤下干净标志。
    void exit();
    // 干净时可直接响应目标迁移请求。
    boost::statechart::result react(const StartTargetPoolMigration &evt);
    // 预约已撤销且状态已回到干净时，忽略迟到的授权。
    boost::statechart::result react(const RemotePoolMigrationReserved &evt);
    // 已干净时忽略反应表中交给此重载的强制提权事件。
    boost::statechart::result react(const boost::statechart::event_base&) {
      return discard_event();
    }
  };

  // 数据已恢复时仍可能在等待最后一个激活确认。
  struct Recovered : boost::statechart::state< Recovered, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::transition< GoClean, Clean >,
      boost::statechart::transition< StartTargetPoolMigration, WaitRemotePoolMigrationReserved >,
      boost::statechart::transition< DoRecovery, WaitLocalRecoveryReserved >,
      boost::statechart::custom_reaction< AllReplicasActivated >
    > reactions;
    explicit Recovered(my_context ctx);
    void exit();
    // 最后确认到达后安排下一步，并让外层完成共同的激活收尾。
    boost::statechart::result react(const AllReplicasActivated&) {
      // 优先兑现等待期间留下的迁移请求。
      if (context< Active >().pool_migration_target_reservation_requested) {
	// 用先前保存的源端字节数和对象数重新发起目标预约。
	post_event(StartTargetPoolMigration(
          context< Active >().pool_migration_target_reservation_num_bytes,
          context< Active >().pool_migration_target_reservation_num_objects));
      } else {
        // 没有待办迁移才转向干净状态。
        post_event(GoClean());
      }
      // 将同一个确认继续交给 Active，排队的新事件随后处理。
      return forward_event();
    }
  };

  // 回填执行期间区分完成、延期、找不到对象以及远端撤销。
  struct Backfilling : boost::statechart::state< Backfilling, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< Backfilled >,
      boost::statechart::custom_reaction< DeferBackfill >,
      boost::statechart::custom_reaction< UnfoundBackfill >,
      boost::statechart::custom_reaction< RemoteReservationRejectedTooFull >,
      boost::statechart::custom_reaction< RemoteReservationRevokedTooFull>,
      boost::statechart::custom_reaction< RemoteReservationRevoked>,
      boost::statechart::custom_reaction< DoPoolMigration >
      > reactions;
    explicit Backfilling(my_context ctx);
    // 已开始回填后收到空间拒绝，按撤销已有授权处理。
    boost::statechart::result react(const RemoteReservationRejectedTooFull& evt) {
      // for compat with old peers
      // 重新投递统一的撤销事件，复用释放和暂停路径。
      post_event(RemoteReservationRevokedTooFull());
      return discard_event();
    }
    // 撤销本地后台名额，并逐个通知回填目标释放接收名额。
    void backfill_release_reservations();
    // 回填完成释放预约，仍有缺失就转向恢复，否则进入 Recovered。
    boost::statechart::result react(const Backfilled& evt);
    // 区分空间不足和普通撤销以决定暂停原因。
    boost::statechart::result react(const RemoteReservationRevokedTooFull& evt);
    boost::statechart::result react(const RemoteReservationRevoked& evt);
    // 延期时仅在仍需回填的情况下暂停并排队重试。
    boost::statechart::result react(const DeferBackfill& evt);
    // 无法找到对象时设置回填受阻标志并暂停，等待来源变化。
    boost::statechart::result react(const UnfoundBackfill& evt);
    // 切换到迁移前先归还回填资源。
    boost::statechart::result react(const DoPoolMigration& evt);
    // 暂停时协调宿主停止工作并清理预约。
    void suspend_backfill();
    // 清除已获预约、正在回填和两类强制优先级标志。
    void exit();
  };

  // 本地已获批，按目标顺序逐个等待远端回填名额。
  struct WaitRemoteBackfillReserved : boost::statechart::state< WaitRemoteBackfillReserved, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< RemoteBackfillReserved >,
      boost::statechart::custom_reaction< RemoteReservationRejectedTooFull >,
      boost::statechart::custom_reaction< RemoteReservationRevoked >,
      boost::statechart::transition< AllBackfillsReserved, Backfilling >
      > reactions;
    // 游标指向申请流程在去重目标集合中的位置。
    std::set<pg_shard_t>::const_iterator backfill_osd_it;
    explicit WaitRemoteBackfillReserved(my_context ctx);
    // 申请失败时清理本轮资源并安排再次尝试。
    void retry();
    void exit();
    // 获批推进游标，拒绝或撤回则结束本轮等待。
    boost::statechart::result react(const RemoteBackfillReserved& evt);
    boost::statechart::result react(const RemoteReservationRejectedTooFull& evt);
    boost::statechart::result react(const RemoteReservationRevoked& evt);
  };

  // 先取得本地后台资源，再向远端申请回填。
  struct WaitLocalBackfillReserved : boost::statechart::state< WaitLocalBackfillReserved, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::transition< LocalBackfillReserved, WaitRemoteBackfillReserved >,
      boost::statechart::custom_reaction< RemoteBackfillReserved >
      > reactions;
    explicit WaitLocalBackfillReserved(my_context ctx);
    // 尚未发起本轮远端申请，迟到的授权不能推进状态。
    boost::statechart::result react(const RemoteBackfillReserved& evt) {
      /* no-op */
      return discard_event();
    }
    void exit();
  };

  // 迁移源在获批后发起复制，并区分正常完成与各种停止原因。
  struct MigratingSource : boost::statechart::state< MigratingSource, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< PoolMigrationDone >,
      boost::statechart::custom_reaction< DeferPoolMigration >,
      boost::statechart::custom_reaction< PoolMigrationStoppedUnfound >,
      boost::statechart::custom_reaction< PoolMigrationStoppedTooFull>,
      boost::statechart::custom_reaction< PoolMigrationStoppedRevoked >,
      boost::statechart::custom_reaction< PoolMigrationStoppedError >
      > reactions;
    explicit MigratingSource(my_context ctx);
    // 归还源端迁移所需的预约。
    void migration_release_reservations();
    // 暂停新复制并通知宿主处理在途工作。
    void suspend_migration();
    // 完成或延期时分别进入收尾或重调度路径。
    boost::statechart::result react(const PoolMigrationDone& evt);
    boost::statechart::result react(const DeferPoolMigration& evt);
    // 分别保留来源不足、容量不足、授权撤回和复制错误的原因。
    boost::statechart::result react(const PoolMigrationStoppedUnfound& evt);
    boost::statechart::result react(const PoolMigrationStoppedTooFull& evt);
    boost::statechart::result react(const PoolMigrationStoppedRevoked& evt);
    boost::statechart::result react(const PoolMigrationStoppedError& evt);
    // 离开源端复制阶段时撤下迁移进行中标志。
    void exit();
  };

  // 目标已取得接收名额，仍需响应停止、恢复需求和资源撤销。
  struct MigratingTarget : boost::statechart::state< MigratingTarget, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< StopTargetPoolMigration >,
      boost::statechart::custom_reaction< DoRecovery >,
      boost::statechart::custom_reaction< RemotePoolMigrationRejectedTooFull >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevoked >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevokedTooFull >
      > reactions;
    explicit MigratingTarget(my_context ctx);
    // 退出接收阶段时释放目标侧预约。
    void migration_release_reservations();
    // 源端要求停止和目标自身需要恢复都可能结束接收。
    boost::statechart::result react(const StopTargetPoolMigration& evt);
    boost::statechart::result react(const DoRecovery& evt);
    // 按空间拒绝或撤销原因通知迁移路径。
    boost::statechart::result react(const RemotePoolMigrationRejectedTooFull& evt);
    boost::statechart::result react(const RemotePoolMigrationRevoked& evt);
    boost::statechart::result react(const RemotePoolMigrationRevokedTooFull& evt);
    // 目标停止接收后不再对外标记正在迁移。
    void exit();
  };

  // 迁移源等待本地后台名额，成功后进入复制阶段。
  struct WaitLocalPoolMigrationReserved : boost::statechart::state< WaitLocalPoolMigrationReserved, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::transition< LocalPoolMigrationReserved, MigratingSource >
      > reactions;
    explicit WaitLocalPoolMigrationReserved(my_context ctx);
    void exit();
  };

  // 目标主端收齐分片预约后才进入接收状态。
  struct WaitRemotePoolMigrationReserved : boost::statechart::state< WaitRemotePoolMigrationReserved, Active >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< RemotePoolMigrationReserved >,
      boost::statechart::custom_reaction< RemotePoolMigrationRejectedTooFull >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevoked >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevokedTooFull >,
      boost::statechart::custom_reaction< StopTargetPoolMigration >,
      boost::statechart::transition< AllPoolMigrationsReserved, MigratingTarget >
      > reactions;
    // 跟踪目标 acting 中逐个申请资源的进度。
    std::set<pg_shard_t>::const_iterator migration_osd_it;
    explicit WaitRemotePoolMigrationReserved(my_context ctx);
    // 按游标释放此前申请的名额，本机直接归还，其他成员接收释放消息。
    void migration_release_reservations();
    // 预约未集齐时清理并准备重试。
    void retry();
    // 每次授权推进申请，拒绝或撤销会中断收集。
    boost::statechart::result react(const RemotePoolMigrationReserved& evt);
    boost::statechart::result react(const RemotePoolMigrationRejectedTooFull& evt);
    boost::statechart::result react(const RemotePoolMigrationRevoked& evt);
    boost::statechart::result react(const RemotePoolMigrationRevokedTooFull& evt);
    // 等待中也允许源端取消请求。
    boost::statechart::result react(const StopTargetPoolMigration& evt);
    void exit();
  };

  // 迁移暂停后由新的调度事件重新申请本地资源。
  struct NotMigrating : boost::statechart::state< NotMigrating, Active>, NamedState {
    typedef boost::mpl::list<
      boost::statechart::transition< DoPoolMigration, WaitLocalPoolMigrationReserved>
      > reactions;
    explicit NotMigrating(my_context ctx);
    // 开始新一轮迁移前解除上次来源不足的标记。
    void exit();
  };

  // 回填暂停期间仍可处理上轮预约的迟到回复。
  struct NotBackfilling : boost::statechart::state< NotBackfilling, Active>, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::transition< RequestBackfill, WaitLocalBackfillReserved>,
      boost::statechart::custom_reaction< RemoteBackfillReserved >,
      boost::statechart::custom_reaction< RemoteReservationRejectedTooFull >
      > reactions;
    explicit NotBackfilling(my_context ctx);
    // 离开暂停状态时清除回填找不到对象的标志。
    void exit();
    boost::statechart::result react(const QueryUnfound& q);
    // 分别收尾迟到的授权和空间拒绝。
    boost::statechart::result react(const RemoteBackfillReserved& evt);
    boost::statechart::result react(const RemoteReservationRejectedTooFull& evt);
  };

  // 恢复暂停后只有新的恢复调度才重新进入预约流程。
  struct NotRecovering : boost::statechart::state< NotRecovering, Active>, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::transition< DoRecovery, WaitLocalRecoveryReserved >,
      boost::statechart::custom_reaction< DeferRecovery >,
      boost::statechart::custom_reaction< UnfoundRecovery >
      > reactions;
    explicit NotRecovering(my_context ctx);
    boost::statechart::result react(const QueryUnfound& q);
    // 重复延期不会再次安排资源。
    boost::statechart::result react(const DeferRecovery& evt) {
      /* no-op */
      return discard_event();
    }
    // 已暂停时忽略重复的来源不足通知。
    boost::statechart::result react(const UnfoundRecovery& evt) {
      /* no-op */
      return discard_event();
    }
    // 重新调度或退出时撤销此前的恢复来源不足标记。
    void exit();
  };

  struct ToDelete;
  struct RepNotRecovering;
  // 副本激活后接受主端的日志、裁剪和租约，并独立管理接收名额。
  struct ReplicaActive : boost::statechart::state< ReplicaActive, Started, RepNotRecovering >, NamedState {
    explicit ReplicaActive(my_context ctx);
    // 离开活动副本时归还空间和名额，清空旧的共同落盘进度。
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< ActMap >,
      boost::statechart::custom_reaction< MQuery >,
      boost::statechart::custom_reaction< MInfoRec >,
      boost::statechart::custom_reaction< MLogRec >,
      boost::statechart::custom_reaction< MTrim >,
      boost::statechart::custom_reaction< Activate >,
      boost::statechart::custom_reaction< ActivateCommitted >,
      boost::statechart::custom_reaction< DeferRecovery >,
      boost::statechart::custom_reaction< DeferBackfill >,
      boost::statechart::custom_reaction< UnfoundRecovery >,
      boost::statechart::custom_reaction< UnfoundBackfill >,
      boost::statechart::custom_reaction< RemoteBackfillPreempted >,
      boost::statechart::custom_reaction< RemoteRecoveryPreempted >,
      boost::statechart::custom_reaction< RecoveryDone >,
      boost::statechart::custom_reaction< BackfillTooFull >,
      boost::statechart::transition<DeleteStart, ToDelete>,
      boost::statechart::custom_reaction< MLease >
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 主端信息和日志分别用于同步历史与更新本地日志。
    boost::statechart::result react(const MInfoRec& infoevt);
    boost::statechart::result react(const MLogRec& logevt);
    // 按主端通知执行副本侧的日志裁剪。
    boost::statechart::result react(const MTrim& trimevt);
    // 地图激活时检查通知需求，收到查询时返回本地证据。
    boost::statechart::result react(const ActMap&);
    boost::statechart::result react(const MQuery&);
    // 分开发起激活和提交后的应答，避免提前宣告完成。
    boost::statechart::result react(const Activate&);
    // 副本提交后才向主端发送信息和租约确认，并按布局标记活动或仅完成协商。
    boost::statechart::result react(const ActivateCommitted&);
    // 接收主端租约并用本地心跳样本换算时限。
    boost::statechart::result react(const MLease&);
    // 没有子状态接管时，迟到的恢复完成或延期无需再改变副本状态。
    boost::statechart::result react(const RecoveryDone&) {
      return discard_event();
    }
    boost::statechart::result react(const DeferRecovery& evt) {
      return discard_event();
    }
    boost::statechart::result react(const DeferBackfill& evt) {
      return discard_event();
    }
    // 副本外层忽略主端使用的两类来源不足通知。
    boost::statechart::result react(const UnfoundRecovery& evt) {
      return discard_event();
    }
    boost::statechart::result react(const UnfoundBackfill& evt) {
      return discard_event();
    }
    // 已离开接收阶段时忽略抢占及空间告警。
    boost::statechart::result react(const RemoteBackfillPreempted& evt) {
      return discard_event();
    }
    boost::statechart::result react(const RemoteRecoveryPreempted& evt) {
      return discard_event();
    }
    boost::statechart::result react(const BackfillTooFull& evt) {
      return discard_event();
    }
  };

  // 副本持有接收资源，完成或取消后退回空闲状态。
  struct RepRecovering : boost::statechart::state< RepRecovering, ReplicaActive >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::transition< RecoveryDone, RepNotRecovering >,
      // for compat with old peers
      boost::statechart::transition< RemoteReservationRejectedTooFull, RepNotRecovering >,
      boost::statechart::transition< RemoteReservationCanceled, RepNotRecovering >,
      boost::statechart::custom_reaction< BackfillTooFull >,
      boost::statechart::custom_reaction< RemoteRecoveryPreempted >,
      boost::statechart::custom_reaction< RemoteBackfillPreempted >,
      boost::statechart::transition< RemotePoolMigrationReservationCanceled, RepNotRecovering >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevokedTooFull >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevoked >
      > reactions;
    explicit RepRecovering(my_context ctx);
    // 资源被抢占或空间不足时告知主端停止对应传输。
    boost::statechart::result react(const RemoteRecoveryPreempted &evt);
    boost::statechart::result react(const BackfillTooFull &evt);
    boost::statechart::result react(const RemoteBackfillPreempted &evt);
    // 迁移接收端区分容量不足和普通资源撤销。
    boost::statechart::result react(const RemotePoolMigrationRevokedTooFull &evt);
    boost::statechart::result react(const RemotePoolMigrationRevoked &evt);
    // 退出接收工作时既归还预留空间也取消远端预约。
    void exit();
  };

  // 副本为主端的回填申请接收名额，同时检查空间限制。
  struct RepWaitBackfillReserved : boost::statechart::state< RepWaitBackfillReserved, ReplicaActive >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< BackfillTooFull >,
      boost::statechart::custom_reaction< RemoteBackfillReserved >,
      boost::statechart::custom_reaction< RejectTooFullRemoteReservation >,
      boost::statechart::custom_reaction< RemoteReservationRejectedTooFull >,
      boost::statechart::custom_reaction< RemoteReservationCanceled >
      > reactions;
    explicit RepWaitBackfillReserved(my_context ctx);
    void exit();
    // 满载时拒绝，获批时向主端确认。
    boost::statechart::result react(const BackfillTooFull &evt);
    boost::statechart::result react(const RemoteBackfillReserved &evt);
    // 本机拒绝先通知主端，再用拒绝事件清理名额和预留空间。
    boost::statechart::result react(const RejectTooFullRemoteReservation &evt);
    boost::statechart::result react(const RemoteReservationRejectedTooFull &evt);
    boost::statechart::result react(const RemoteReservationCanceled &evt);
  };

  // 等待副本侧恢复名额，授权与取消可能交错到达。
  struct RepWaitRecoveryReserved : boost::statechart::state< RepWaitRecoveryReserved, ReplicaActive >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< RemoteRecoveryReserved >,
      // for compat with old peers
      boost::statechart::custom_reaction< RemoteReservationRejectedTooFull >,
      boost::statechart::custom_reaction< RemoteReservationCanceled >
      > reactions;
    explicit RepWaitRecoveryReserved(my_context ctx);
    void exit();
    // 获批后通知主端可以进行恢复。
    boost::statechart::result react(const RemoteRecoveryReserved &evt);
    // 将旧协议的空间拒绝转成取消事件。
    boost::statechart::result react(const RemoteReservationRejectedTooFull &evt) {
      // for compat with old peers
      // 复用取消路径以统一撤回仍在等待的申请。
      post_event(RemoteReservationCanceled());
      return discard_event();
    }
    boost::statechart::result react(const RemoteReservationCanceled &evt);
  };

  // 等待迁移接收资源时分别处理授权、拒绝和撤销。
  struct RepWaitPoolMigrationReserved : boost::statechart::state< RepWaitPoolMigrationReserved, ReplicaActive >, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< RemotePoolMigrationReserved >,
      boost::statechart::custom_reaction< RemotePoolMigrationRejectedTooFull >,
      boost::statechart::custom_reaction< RemotePoolMigrationReservationCanceled >
      > reactions;
    explicit RepWaitPoolMigrationReserved(my_context ctx);
    void exit();
    // 只在仍等待时确认授权，失败和取消各自清理。
    boost::statechart::result react(const RemotePoolMigrationReserved &evt);
    boost::statechart::result react(const RemotePoolMigrationRejectedTooFull &evt);
    boost::statechart::result react(const RemotePoolMigrationReservationCanceled &evt);
  };

  // 空闲副本按请求类型进入恢复、回填或迁移预约。
  struct RepNotRecovering : boost::statechart::state< RepNotRecovering, ReplicaActive>, NamedState {
    typedef boost::mpl::list<
      boost::statechart::custom_reaction< RequestRecoveryPrio >,
      boost::statechart::custom_reaction< RequestBackfillPrio >,
      boost::statechart::custom_reaction< RejectTooFullRemoteReservation >,
      boost::statechart::custom_reaction< RemoteReservationRejectedTooFull >,
      boost::statechart::custom_reaction< RemoteReservationCanceled >,
      boost::statechart::custom_reaction< RemoteRecoveryReserved >,
      boost::statechart::custom_reaction< RemoteBackfillReserved >,
      boost::statechart::transition< RecoveryDone, RepNotRecovering >,  // for compat with pre-reservation peers
      boost::statechart::custom_reaction< RemotePoolMigrationRequest >,
      boost::statechart::custom_reaction< RemotePoolMigrationReservationCanceled >,
      boost::statechart::custom_reaction< RemotePoolMigrationReserved >,
      boost::statechart::custom_reaction< RemotePoolMigrationRejectedTooFull >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevokedTooFull >,
      boost::statechart::custom_reaction< RemotePoolMigrationRevoked >
      > reactions;
    explicit RepNotRecovering(my_context ctx);
    // 按主端携带的优先级申请恢复或回填资源。
    boost::statechart::result react(const RequestRecoveryPrio &evt);
    boost::statechart::result react(const RequestBackfillPrio &evt);
    // 接收容量检查失败时可直接拒绝。
    boost::statechart::result react(const RejectTooFullRemoteReservation &evt);
    // 迁移请求使用自己的容量和预约流程。
    boost::statechart::result react(const RemotePoolMigrationRequest &evt);
    // Backfill/recovery/pool migration can be stopped either because of a
    // local event or a message from the primary. If both sides simultaneously
    // try to stop the process then the second 'stop' event happens from
    // this state and is simply discarded. These could have been implemented
    // as simply transitions to the same state but this causes clutter on the
    // state diagram in the peering documentation
    // 本地回填获批若晚于释放消息，丢弃授权以免重新开始。
    boost::statechart::result react(const RemoteBackfillReserved &evt) {
      // my reservation completion raced with a RELEASE from primary
      return discard_event();
    }
    // 恢复获批和取消交错时同样以空闲状态为准。
    boost::statechart::result react(const RemoteRecoveryReserved &evt) {
      // my reservation completion raced with a RELEASE from primary
      return discard_event();
    }
    // 双端同时停止时，后到的拒绝或取消无需重复释放。
    boost::statechart::result react(const RemoteReservationRejectedTooFull &evt) {
      // my too full completion raced with a RELEASE from primnary
      return discard_event();
    }
    boost::statechart::result react(const RemoteReservationCanceled &evt) {
      // RELEASE from primary raced with my too full/revoke
      return discard_event();
    }
    // 迁移请求已终止，迟到的取消或授权不再生效。
    boost::statechart::result react(const RemotePoolMigrationReservationCanceled &evt) {
      // RELEASE from primary raced with local revoke or revoke_toofull message.
      return discard_event();
    }
    boost::statechart::result react(const RemotePoolMigrationReserved &evt) {
      // my reserved completion raced with a RELEASE from primary
      return discard_event();
    }
    // 已无有效迁移预约，忽略后到的容量拒绝与撤销。
    boost::statechart::result react(const RemotePoolMigrationRejectedTooFull &evt) {
      // my reject too full raced with a RELEASE from primary
      return discard_event();
    }
    boost::statechart::result react(const RemotePoolMigrationRevokedTooFull &evt) {
      // my revoke too full raced with a RELEASE from primary
      return discard_event();
    }
    boost::statechart::result react(const RemotePoolMigrationRevoked &evt) {
      // my revoke raced with a RELEASE from primary
      return discard_event();
    }
    void exit();
  };

  // 主端持有恢复资源时跟踪完成、延期及转入回填或迁移的请求。
  struct Recovering : boost::statechart::state< Recovering, Active >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< AllReplicasRecovered >,
      boost::statechart::custom_reaction< DeferRecovery >,
      boost::statechart::custom_reaction< UnfoundRecovery >,
      boost::statechart::custom_reaction< RequestBackfill >,
      boost::statechart::custom_reaction< DoPoolMigration >
      > reactions;
    explicit Recovering(my_context ctx);
    // 离开增量恢复时清除正在恢复的标志。
    void exit();
    // 正常释放要求本地已无缺失，取消时允许保留待恢复对象。
    void release_reservations(bool cancel = false);
    // 全部恢复后检查布局是否还需调整。
    boost::statechart::result react(const AllReplicasRecovered &evt);
    // 恢复已经结束时丢弃迟到的延期，否则释放预约并延迟重试。
    boost::statechart::result react(const DeferRecovery& evt);
    // 找不到所需对象时暂停本轮恢复，保留待解决的缺失记录。
    boost::statechart::result react(const UnfoundRecovery& evt);
    // 从增量恢复切换任务前处理原有资源。
    boost::statechart::result react(const RequestBackfill &evt);
    boost::statechart::result react(const DoPoolMigration &evt);
  };

  // 依次向去重后的远端申请名额，全部获批后才进入 Recovering。
  struct WaitRemoteRecoveryReserved : boost::statechart::state< WaitRemoteRecoveryReserved, Active >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< RemoteRecoveryReserved >,
      boost::statechart::transition< AllRemotesReserved, Recovering >
      > reactions;
    // 保存申请游标，跨多个授权事件继续遍历。
    std::set<pg_shard_t>::const_iterator remote_recovery_reservation_it;
    explicit WaitRemoteRecoveryReserved(my_context ctx);
    // 入场时自投一次授权事件启动申请，随后每次确认再推进一个目标。
    boost::statechart::result react(const RemoteRecoveryReserved &evt);
    // 此重载定义了满载复查，但本状态的反应列表没有登记地图推进事件。
    boost::statechart::result react(const AdvMap& ev);
    void exit();
  };

  // 主端先等待本地恢复名额，空间不足可打断本轮申请。
  struct WaitLocalRecoveryReserved : boost::statechart::state< WaitLocalRecoveryReserved, Active >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::transition< LocalRecoveryReserved, WaitRemoteRecoveryReserved >,
      boost::statechart::custom_reaction< RecoveryTooFull >
      > reactions;
    explicit WaitLocalRecoveryReserved(my_context ctx);
    void exit();
    // 恢复参与者满载时设置受阻标志，按恢复重试间隔重新投递 DoRecovery。
    boost::statechart::result react(const RecoveryTooFull &evt);
    // 地图推进重载可检查参与者容量，本地等待的反应列表未列入 AdvMap。
    boost::statechart::result react(const AdvMap& ev);
  };

  // 激活初期按剩余工作选择直接收尾、恢复、回填或迁移。
  struct Activating : boost::statechart::state< Activating, Active >, NamedState {
    typedef boost::mpl::list <
      boost::statechart::transition< AllReplicasRecovered, Recovered >,
      boost::statechart::transition< DoRecovery, WaitLocalRecoveryReserved >,
      boost::statechart::transition< RequestBackfill, WaitLocalBackfillReserved >,
      boost::statechart::transition< DoPoolMigration, WaitLocalPoolMigrationReserved >
      > reactions;
    explicit Activating(my_context ctx);
    void exit();
  };

  // 非主分片在收到足够的主端信息前仍能回答历史查询。
  struct Stray : boost::statechart::state< Stray, Started >,
            NamedState {
    explicit Stray(my_context ctx);
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< MQuery >,
      boost::statechart::custom_reaction< MLogRec >,
      boost::statechart::custom_reaction< MInfoRec >,
      boost::statechart::custom_reaction< ActMap >,
      boost::statechart::custom_reaction< RecoveryDone >,
      boost::statechart::transition<DeleteStart, ToDelete>
      > reactions;
    // 根据查询类型提供本地信息或日志。
    boost::statechart::result react(const MQuery& query);
    // 根据主端日志或信息判断能否转入活动副本。
    boost::statechart::result react(const MLogRec& logevt);
    boost::statechart::result react(const MInfoRec& infoevt);
    // 地图激活时检查是否要向主端通告。
    boost::statechart::result react(const ActMap&);
    // 尚未承担恢复任务时忽略完成通知。
    boost::statechart::result react(const RecoveryDone&) {
      return discard_event();
    }
  };

  struct WaitDeleteReserved;
  // 删除流程先取得后台资源，仍须响应期间的地图激活。
  struct ToDelete : boost::statechart::state<ToDelete, Started, WaitDeleteReserved>, NamedState {
    // 记录删除的调度优先级，供等待期间调整。
    unsigned priority = 0;
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< ActMap >,
      boost::statechart::custom_reaction< ActivateCommitted >,
      boost::statechart::custom_reaction< DeleteSome >
      > reactions;
    explicit ToDelete(my_context ctx);
    // 根据当前地图重新检查删除调度。
    boost::statechart::result react(const ActMap &evt);
    // 已退出删除批次时丢弃迟到的继续事件。
    boost::statechart::result react(const DeleteSome &evt) {
      // happens if we drop out of Deleting due to reprioritization etc.
      return discard_event();
    }
    // 已进入删除流程，旧激活事务提交不能再次激活此 PG。
    boost::statechart::result react(const ActivateCommitted&) {
      // Can happens if we were activated as a stray but not actually pulled
      // from prior to the pg going clean and sending a delete.
      return discard_event();
    }
    // 离开删除流程时撤销本地后台资源申请。
    void exit();
  };

  struct Deleting;
  // 获批前不开始遍历和删除对象。
  struct WaitDeleteReserved : boost::statechart::state<WaitDeleteReserved,
						 ToDelete>, NamedState {
    typedef boost::mpl::list <
      boost::statechart::transition<DeleteReserved, Deleting>
      > reactions;
    explicit WaitDeleteReserved(my_context ctx);
    void exit();
  };

  // 每次事件只执行一批删除，被抢占后重新等待名额。
  struct Deleting : boost::statechart::state<Deleting,
				       ToDelete>, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< DeleteSome >,
      boost::statechart::transition<DeleteInterrupted, WaitDeleteReserved>
      > reactions;
    // 记录宿主返回的下一批对象起点。
    ghobject_t next;
    explicit Deleting(my_context ctx);
    // 宿主返回继续标志为假时终止状态机。
    boost::statechart::result react(const DeleteSome &evt);
    // 当前批次退出时撤下删除中标记并归还本地名额。
    void exit();
  };

  struct GetLog;

  // 从可能保留有效写入的历史区间收集各分片信息。
  struct GetInfo : boost::statechart::state< GetInfo, Peering >, NamedState {
    // 跟踪已发查询但尚未收到通告的分片，避免重复询问。
    std::set<pg_shard_t> peer_info_requested;

    explicit GetInfo(my_context ctx);
    // 离开信息收集阶段时清空这一阶段的阻塞成员。
    void exit();
    // 跳过自身、已有信息及离线成员，只为尚未请求的在线分片排入查询。
    void get_infos();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      // 信息足够时进入日志选择，关键历史不可得时转入 Down。
      boost::statechart::transition< GotInfo, GetLog >,
      boost::statechart::custom_reaction< MNotifyRec >,
      boost::statechart::transition< IsDown, Down >
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 通告可能推进启动历史，需要重新检查探测范围。
    boost::statechart::result react(const MNotifyRec& infoevt);
  };

  // 本地已具备日志与远端日志到达共用同一完成事件。
  struct GotLog : boost::statechart::event< GotLog > {
    GotLog() : boost::statechart::event< GotLog >() {}
  };

  // 选择可用布局和取日志的分片，再核对本地更新能否接上对端日志尾。
  struct GetLog : boost::statechart::state< GetLog, Peering >, NamedState {
    // 仅接纳本轮指定来源的日志，它可能只是补齐历史的中间来源。
    pg_shard_t auth_log_shard;
    // 优化纠删码的稀疏日志可能要求先追平再重新选择。
    bool repeat_getlog = false;
    // 保持消息引用到 GotLog 消费，选中本地时无需消息。
    boost::intrusive_ptr<MOSDPGLog> msg;

    // 选择日志源后若本地更新点早于其日志尾，无法衔接就转入 Incomplete。
    explicit GetLog(my_context ctx);
    // 不再等待当前日志来源时清除对应的阻塞记录。
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< MLogRec >,
      boost::statechart::custom_reaction< GotLog >,
      boost::statechart::custom_reaction< AdvMap >,
      // 有期望布局就等改图，证据不足则等待新的分片信息。
      boost::statechart::transition< NeedActingChange, WaitActingChange >,
      boost::statechart::transition< IsIncomplete, Incomplete >,
      // 补齐后丢弃中间来源的缺失推断，重新进入日志选择。
      boost::statechart::transition< RepeatGetLog, GetLog>
      > reactions;
    // 检查选中来源是否仍在线，失效时回到重置流程。
    boost::statechart::result react(const AdvMap&);
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 来源不符直接丢弃，匹配才保存消息并投递 GotLog。
    boost::statechart::result react(const MLogRec& logevt);
    // 合并远端历史后按需重选，否则登记事务刷写并进入缺失收集。
    boost::statechart::result react(const GotLog&);
  };

  struct WaitUpThru;

  // 对照主端日志推断副本缺失，无法推断时查询增量或完整日志。
  struct GetMissing : boost::statechart::state< GetMissing, Peering >, NamedState {
    // 只等待实际发出查询的分片，全量回填目标可跳过日志查询。
    std::set<pg_shard_t> peer_missing_requested;

    // 按副本上次启动时期索取日志，若其日志尾已越过该点则请求完整日志。
    explicit GetMissing(my_context ctx);
    // 缺失收集结束后清空本阶段上报的等待对象。
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< MLogRec >,
      // 收齐回复后若存活证明不足，先等待地图更新。
      boost::statechart::transition< NeedUpThru, WaitUpThru >
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 用副本日志修正分歧和缺失集合，最后一个回复触发激活条件检查。
    boost::statechart::result react(const MLogRec& logevt);
  };

  // 日志和缺失信息已就绪，等待主端的 up_thru 覆盖所需区间。
  struct WaitUpThru : boost::statechart::state< WaitUpThru, Peering >, NamedState {
    explicit WaitUpThru(my_context ctx);
    void exit();

    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< ActMap >,
      boost::statechart::custom_reaction< MLogRec >
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 激活地图时仅在等待条件解除后投递激活事件。
    boost::statechart::result react(const ActMap& am);
    // 迟到日志仍可补充该分片的缺失集合和信息。
    boost::statechart::result react(const MLogRec& logrec);
  };

  // 历史区间仍可能有关键写入留在离线成员上。
  struct Down : boost::statechart::state< Down, Peering>, NamedState {
    explicit Down(my_context ctx);
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< QueryState >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< MNotifyRec >
      > reactions;
    boost::statechart::result react(const QueryState& q);
    boost::statechart::result react(const QueryUnfound& q);
    // 新通告推动历史启动时期前移时重新进入信息收集。
    boost::statechart::result react(const MNotifyRec& infoevt);
    // 退出时同时解除离线状态和等待成员记录。
    void exit();
  };

  // 可用分片暂时无法组成满足约束且日志可衔接的布局。
  struct Incomplete : boost::statechart::state< Incomplete, Peering>, NamedState {
    typedef boost::mpl::list <
      boost::statechart::custom_reaction< AdvMap >,
      boost::statechart::custom_reaction< MNotifyRec >,
      boost::statechart::custom_reaction< QueryUnfound >,
      boost::statechart::custom_reaction< QueryState >
      > reactions;
    explicit Incomplete(my_context ctx);
    // 池消失、最小副本数或拉伸池桶数要求降低时重新评估。
    boost::statechart::result react(const AdvMap &advmap);
    // 仅在通告提供新信息时返回 GetLog 重试。
    boost::statechart::result react(const MNotifyRec& infoevt);
    boost::statechart::result react(const QueryUnfound& q);
    boost::statechart::result react(const QueryState& q);
    // 离开时撤销不完整标志和本轮阻塞记录。
    void exit();
  };

  PGStateHistory state_history;
  // 配置和服务均取自创建此 PG 的运行上下文。
  CephContext* cct;
  md_config_cacher_t<int64_t> osd_pg_stat_report_interval_max_seconds{
    cct->_conf, "osd_pg_stat_report_interval_max_seconds" };
  md_config_cacher_t<int64_t> osd_pg_stat_report_interval_max_epochs{
    cct->_conf, "osd_pg_stat_report_interval_max_epochs" };
  // 唯一定位本地 PG 实例，纠删码池还包含分片号。
  spg_t spgid;
  DoutPrefixProvider *dpp;
  // 宿主提供事务回调、消息发送和后台任务调度。
  PeeringListener *pl;

  /// context passed in by state machine caller
  // 借用调用者的原始上下文，解除阻塞时把消息合回这里。
  PeeringCtx *orig_ctx;

  /// populated if we are buffering messages pending a flush
  // 有值即表示正在拦截出站消息，即使暂时还没有消息。
  std::optional<BufferedRecoveryMessages> messages_pending_flush;

  /**
   * populated between start_handle() and end_handle(), points into
   * the message lists for messages_pending_flush while blocking messages
   * or into orig_ctx otherwise
   */
  // 状态动作只借用本次派发的视图，事件结束即解除绑定。
  std::optional<PeeringCtxWrapper> rctx;

  /**
   * OSDMap state
   */
  // 保持当前消费到的地图存活，逐图推进时替换引用。
  OSDMapRef osdmap_ref;              ///< Reference to current OSDMap
  // 当前池配置和快照上下文随地图推进刷新。
  PGPool pool;                       ///< Current pool state
  // 记录上次准备写入 PG 信息时的图版本，零值要求重新检查写入。
  epoch_t last_persisted_osdmap = 0; ///< Last osdmap epoch persisted


  /**
   * Peering state information
   */
  // 保存本地角色，判断主端还须与实际主分片标识比较。
  int role = -1;             ///< 0 = primary, 1 = replica, -1=none.
  // 多个状态位可以并存，例如已激活的 PG 仍可能降级。
  uint64_t state = 0;        ///< PG_STATE_*

  // 当前负责协调写入和恢复的实际主分片。
  pg_shard_t primary;        ///< id/shard of primary
  // 本机 OSD 和分片号共同构成本地身份。
  pg_shard_t pg_whoami;      ///< my id/shard
  // 期望布局中的主分片可能与临时映射选出的主分片不同。
  pg_shard_t up_primary;     ///< id/shard of primary of up set
  // 保留期望位置顺序，纠删码以位置对应分片号。
  std::vector<int> up;            ///< crush mapping without temp pgs
  // 供缺失位置统计按成员关系区分期望位置与其他来源。
  std::set<pg_shard_t> upset;     ///< up in set form
  // 当前实际服务顺序也用作租约确认数组的下标。
  std::vector<int> acting;        ///< actual acting set for the current interval
  // 按分片身份去重后用于检查实际成员数量。
  std::set<pg_shard_t> actingset; ///< acting in set form

  /// union of acting, recovery, and backfill targets
  // 激活和恢复需要协调的全部分片，范围可超过当前 acting。
  std::set<pg_shard_t> acting_recovery_backfill;
  // 仅按分片号索引参与者，供按编码位置处理的路径使用。
  shard_id_set acting_recovery_backfill_shard_id_set;

  // 主端紧凑保存其他有效成员的样本，副本只在零号位置保存主端样本。
  std::vector<HeartbeatStampsRef> hb_stamps;

  // 本池一次续租增加的时间跨度，区别于以下单调时钟截止点。
  ceph::signedspan readable_interval = ceph::signedspan::zero();

  /// how long we can service reads in this interval
  // 本机可依据当前租约提供读取的截止时刻。
  ceph::signedspan readable_until = ceph::signedspan::zero();

  /// upper bound on any acting OSDs' readable_until in this interval
  // 当前区间允许读到的最晚时间估计，副本按时差下界保守换算。
  ceph::signedspan readable_until_ub = ceph::signedspan::zero();

  /// upper bound from prior interval(s)
  // 防止上一区间仍有成员读旧数据而过早放行新区间。
  ceph::signedspan prior_readable_until_ub = ceph::signedspan::zero();

  /// pg instances from prior interval(s) that may still be readable
  // 尚不能排除持有旧租约的离线 OSD，确认死亡后逐个移除。
  std::set<int> prior_readable_down_osds;

  /// [replica] upper bound we got from the primary (primary's clock)
  // 副本保留主端原始时钟值，回执无需逆向换算。
  ceph::signedspan readable_until_ub_from_primary = ceph::signedspan::zero();

  /// [primary] last upper bound shared by primary to replicas
  // 主端本轮公布的候选上界，其他成员可能尚未确认。
  ceph::signedspan readable_until_ub_sent = ceph::signedspan::zero();

  /// [primary] readable ub acked by acting set members
  // 按 acting 位置保存已确认的主端时钟上界，最慢确认限制可读期。
  std::vector<ceph::signedspan> acting_readable_until_ub;

  // 标记本地信息仍需向主端通告。
  bool send_notify = false; ///< True if a notify needs to be sent to the primary

  // 常规信息已变动，下一次准备写入需要更新。
  bool dirty_info = false;          ///< small info structu on disk out of date
  // 历史区间或已清理快照等较大元数据也需重写。
  bool dirty_big_info = false;      ///< big info structure on disk out of date

  /// true while handle_event() is dispatching a peering event from
  /// do_peering_event()/advance_map()/activate_map(), each of which already
  /// calls write_if_dirty(rctx.transaction) right after the dispatch
  // 外层派发结束会统一准备写入，内部路径可据此避免重复安排。
  bool dispatching_peering_event = false;

  // 保存本地更新版本、完整进度和启动历史。
  pg_info_t info;                   ///< current pg info
  // 记录上次准备写入的信息副本，供增量编码比较。
  pg_info_t last_written_info;      ///< last written info
  // 保留可能发生过写入的旧布局，供下次构造探测集合。
  PastIntervals past_intervals;     ///< information about prior pg mappings
  // 本地日志及本地缺失集合共同由 PGLog 维护。
  PGLog  pg_log;                    ///< pg log

  // 过滤旧事件的版本下界，普通地图推进不一定改变它。
  epoch_t last_peering_reset = 0;   ///< epoch of last peering reset

  /**
   * pg_committed_to
   *
   * Maintained on the primary while pg is active (and not merely peered).
   *
   * Forall e <= pg_committed_to, e has been committed on all replicas.
   *
   * As a consequence:
   * - No version e <= pg_committed_to can become divergent
   * - It is safe for replicas to read any object whose most recent update is
   *   <= pg_committed_to
   *
   * Note that if the PG is only peered, pg_committed_to not be set
   * and will remain eversion_t{} as we cannot guarantee that last_update
   * at activation will not later become divergent.
   */
  // 活动时可用于副本读判断的共同提交边界，仅完成协商时可能仍为零。
  eversion_t  pg_committed_to;

  // 本地已经提交的完整进度，可能落后于内存中的 last_complete。
  eversion_t  last_complete_ondisk; ///< last_complete that has committed.
  // 本地已应用的更新进度，不能替代所有分片的提交确认。
  eversion_t  last_update_applied;  ///< last_update readable
  /// last version to which rollback_info trimming has been applied
  // 记录已应用的回滚信息裁剪位置，避免重复推进。
  eversion_t  last_rollback_info_trimmed_to_applied;

  /// Counter to determine when pending flushes have completed
  // 本轮已登记但尚未完成的事务刷写数，最后一次完成才通知宿主。
  unsigned flushes_in_progress = 0;

  /**
   * Primary state
   */
  // 保存持有 PG 数据但不在实际服务集合内的分片。
  std::set<pg_shard_t>    stray_set; ///< non-acting osds that have PG data.
  // 按分片保存通告和日志交换得到的版本、历史与回填进度。
  std::map<pg_shard_t, pg_info_t>    peer_info; ///< info from peers (stray or prior)
  // 保存目标原有字节数，估算回填空间时避免被主端统计覆盖。
  std::map<pg_shard_t, int64_t>    peer_bytes; ///< Peer's num_bytes from peer_info
  // 已清理的分片不再作为缺失对象查询目标。
  std::set<pg_shard_t> peer_purged; ///< peers purged
  // 主端对各远端分片缺失项的推断，本地缺失另存于 PGLog。
  std::map<pg_shard_t, pg_missing_t> peer_missing; ///< peer missing sets
  // 查找来源时跳过已在等待日志的分片。
  std::set<pg_shard_t> peer_log_requested; ///< logs i've requested (and start stamps)
  // 查找未定位对象时对查询去重，与 GetMissing 的局部等待集合分开。
  std::set<pg_shard_t> peer_missing_requested; ///< missing sets requested

  /// not constexpr because classic/crimson might differ
  // 保留本实现支持的 PG 能力，作为每轮求交集的起点。
  const pg_feature_vec_t local_pg_acting_features;
  
  /**
   * acting_pg_features
   *
   * PG specific features common to entire acting set.  Valid only on primary
   * after activation.
   */
  // 主端激活后使用参与成员共同支持的 PG 能力。
  pg_feature_vec_t pg_acting_features;


  /// features supported by all peers
  // 随已知对端加入逐步收窄可用的协议特性。
  uint64_t peer_features = CEPH_FEATURES_SUPPORTED_DEFAULT;
  /// features supported by acting set
  // 当前 acting 的共同特性，忽略空位置。
  uint64_t acting_features = CEPH_FEATURES_SUPPORTED_DEFAULT;
  /// features supported by up and acting
  // 再纳入 up 成员的限制，供租约等跨布局通信检查。
  uint64_t upacting_features = CEPH_FEATURES_SUPPORTED_DEFAULT;

  /// most recently consumed osdmap's require_osd_version
  // 记住上一次消费的最低 OSD 发行版本要求。
  ceph_release_t last_require_osd_release;

  // 申请临时映射后保留期望顺序，空向量表示没有待切换目标。
  std::vector<int> want_acting; ///< non-empty while peering needs a new acting set

  // acting_recovery_backfill contains shards that are acting,
  // async recovery targets, or backfill targets.
  // 缓存各分片报告的已落盘完整版本。
  std::map<pg_shard_t,eversion_t> peer_last_complete_ondisk;

  /// up: min over last_complete_ondisk, peer_last_complete_ondisk
  // 收齐参与分片的进度后，取包含本地在内的最小完整版本。
  eversion_t  min_last_complete_ondisk;
  /// point to which the log should be trimmed
  // 计算出的日志裁剪目标，实际裁剪还要写入事务。
  eversion_t  pg_trim_to;

  // 探测阶段记录等待的 OSD 编号，激活确认阶段则插入和移除分片号。
  std::set<int> blocked_by; ///< osds we are blocked by (for pg stats)

  // 主端的 up_thru 尚未覆盖当前区间起点时阻止激活。
  bool need_up_thru = false; ///< true if osdmap with updated up_thru needed

  /// I deleted these strays; ignore racing PGInfo from them
  // 汇集副本确认和本地激活提交，按分片去重。
  std::set<pg_shard_t> peer_activated;

  // 需要按对象范围追赶的目标，即使缺失表为空也可能尚未回填。
  std::set<pg_shard_t> backfill_targets;       ///< osds to be backfilled
  // 以编码位置表示回填目标，省去按 OSD 反查分片号。
  shard_id_set backfill_target_shard_id_set;
  /// multi-zone EC: backfill targets complete and contiguous with the auth
  /// log, waiting for their zone block to move to them
  // 多区域纠删码中数据已完整且日志相接、仍待区域布局切换的目标。
  std::set<pg_shard_t> usable_backfill_targets;
  // 从同步服务布局中分离出来、随后异步追赶的分片。
  std::set<pg_shard_t> async_recovery_targets; ///< osds to be async recovered

  /// osds which might have objects on them which are unfound on the primary
  // 根据历史推断可能仍有可用对象的候选者，尚未证实持有对象。
  std::set<pg_shard_t> might_have_unfound;

  // 删除中或关闭开始时置位，不能据此认定删除已经完成。
  bool deleting = false;  /// true while in removing or OSD is shutting down
  // 原子发布删除完成信号，旧回调即使版本相同也应失效。
  std::atomic<bool> deleted = {false}; /// true once deletion complete

  // 汇总每个待恢复对象的来源，借助后端规则判断是否可重建。
  MissingLoc missing_loc; ///< information about missing objects

  // 主端进入实际回填时置位，离开回填后清除。
  bool backfill_reserved = false;
  // 独立的预约中标志，读取它不会检查状态机所在的等待子状态。
  bool backfill_reserving = false;

  // 持有当前活动的状态层次，事件由下面的派发入口驱动。
  PeeringMachine machine;

  // 接管新地图的引用，池缓存和布局由推进流程另行更新。
  void update_osdmap_ref(OSDMapRef newmap) {
    osdmap_ref = std::move(newmap);
  }

  // 将当前需要关注的对端集合交给宿主维护心跳。
  void update_heartbeat_peers();
  void query_unfound(Formatter *f, std::string state);
  // 部分写完成范围覆盖当前更新点时可推进日志头，原先完整才同步推进完整点。
  void apply_pwlc(const std::pair<eversion_t, eversion_t> pwlc,
		  const pg_shard_t &shard,
		  pg_info_t &info,
		  pg_log_t *log1,
		  PGLog *log2);
  // 处理消息携带的普通日志时直接更新其头版本。
  void apply_pwlc(const std::pair<eversion_t, eversion_t> pwlc,
		  const pg_shard_t &shard,
		  pg_info_t &info,
		  pg_log_t *log)
  {
    // 只提供消息日志，避免误改本地索引日志。
    apply_pwlc(pwlc, shard, info, log, nullptr);
  }
  // 本地索引日志可选，空指针表示只调整分片信息。
  void apply_pwlc(const std::pair<eversion_t, eversion_t> pwlc,
		  const pg_shard_t &shard,
		  pg_info_t &info,
		  PGLog *log = nullptr)
  {
    // 经统一的范围检查后才允许更新 PGLog 的头版本。
    apply_pwlc(pwlc, shard, info, nullptr, log);
  }
  // 合并可信分片提供的部分写进度，按时期和版本判断新旧。
  void update_peer_info(const pg_shard_t &from, const pg_info_t &oinfo);
  // 返回是否接受了新的副本信息，供不完整状态决定是否重试。
  bool proc_replica_notify(const pg_shard_t &from, const pg_notify_t &notify);
  // 新图中已下线的对端不能沿用旧实例提供的信息。
  void remove_down_peer_info(const OSDMapRef &osdmap);
  // 检查进行中的对象拉取是否失去来源。
  void check_recovery_sources(const OSDMapRef& map);
  // 重置版本变化才清空旧消息，并按旧操作刷写结果决定是否阻塞发送。
  void set_last_peering_reset();
  // 仅在池新进入满状态时记录发生变化的图版本。
  void check_full_transition(OSDMapRef lastmap, OSDMapRef osdmap);
  // 对照主端、成员及两张图的区间条件，决定旧协商是否失效。
  bool should_restart_peering(
    int newupprimary,
    int newactingprimary,
    const std::vector<int>& newup,
    const std::vector<int>& newacting,
    OSDMapRef lastmap,
    OSDMapRef osdmap);
  // 建立新布局和历史边界，把切换引发的存储修改纳入本轮事务。
  void start_peering_interval(
    const OSDMapRef lastmap,
    const std::vector<int>& newup, int up_primary,
    const std::vector<int>& newacting, int acting_primary,
    ObjectStore::Transaction &t);
  // 重建区间相关的共同特性和宿主状态。
  void on_new_interval();
  // 清除旧布局下的回填目标、异步目标等恢复信息。
  void clear_recovery_state();
  // 丢弃只对旧主端有效的对端进度及恢复推断。
  void clear_primary_state();
  // 校验保存的历史区间是否覆盖协商所需范围。
  void check_past_interval_bounds() const;
  // 仅在强制恢复位实际变化时更新本地预约优先级并返回真。
  bool set_force_recovery(bool b);
  // 结合当前退化或回填状态决定是否接受提权，也允许撤销。
  bool set_force_backfill(bool b);

  /// clip calculated priority to reasonable range
  // 把池级优先级调整限制在该类预约允许的范围内。
  int clamp_recovery_priority(int prio, int pool_recovery_prio, int max);
  /// get log recovery reservation priority
  // 计算增量恢复申请后台名额时使用的优先级。
  unsigned get_recovery_priority();
  /// get backfill reservation priority
  // 根据回填紧迫程度确定预约顺序。
  unsigned get_backfill_priority();
  /// get pool migration reservation priority
  // 为源端迁移申请后台资源确定优先级。
  unsigned get_pool_migration_priority();
  /// get priority for pg deletion
  // 根据删除需要确定本地后台队列中的顺序。
  unsigned get_delete_priority();

public:
  /**
   * recovery_msg_priority_t
   *
   * Defines priority values for use with recovery messages.  The values are
   * chosen to be reasonable for wpq during an upgrade scenarios, but are
   * actually translated into a class in PGRecoveryMsg::get_scheduler_class()
   */
  // 恢复消息用这些数值向调度器区分紧迫程度。
  enum recovery_msg_priority_t : int {
    FORCED = 20,
    UNDERSIZED = 15,
    DEGRADED = 10,
    BEST_EFFORT = 5
  };

  /// get message priority for recovery messages
  // 根据操作队列选择恢复消息优先级的解释方式。
  int get_recovery_op_priority() const {
    // 使用 mClock 时根据 PG 状态选择调度类别。
    if (cct->_conf->osd_op_queue == "mclock_scheduler") {
      /* For mclock, we use special priority values which will be
       * translated into op classes within PGRecoveryMsg::get_scheduler_class
       */
      // 强制恢复或强制回填优先于其余健康状态。
      if (is_forced_recovery_or_backfill()) {
	return recovery_msg_priority_t::FORCED;
      // 同时缺成员和降级时优先按成员不足分类。
      } else if (is_undersized()) {
	return recovery_msg_priority_t::UNDERSIZED;
      // 未命中强制和成员不足时，降级状态决定消息类别。
      } else if (is_degraded()) {
	return recovery_msg_priority_t::DEGRADED;
      } else {
	// 其余后台恢复采用尽力服务类别。
	return recovery_msg_priority_t::BEST_EFFORT;
      }
    } else {
      /* For WeightedPriorityQueue, we use pool or osd config settings to
       * statically set the priority for recovery messages.  This special
       * handling should probably be removed after Reef */
      // 其他队列用数值优先级，未设置时保留零值。
      int64_t pri = 0;
      // 先读取本池对恢复操作的覆盖值。
      pool.info.opts.get(pool_opts_t::RECOVERY_OP_PRIORITY, &pri);
      // 只有正数覆盖全局默认优先级。
      return  pri > 0 ? pri : cct->_conf->osd_recovery_op_priority;
    }
  }

private:
  // 剔除已确认死亡的旧成员，最后一项消失时解除旧租约上界。
  bool check_prior_readable_down_osds(const OSDMapRef& map);

  // 新图的 up_thru 达到区间起点才清除等待标志。
  bool adjust_need_up_thru(const OSDMapRef osdmap);
  // 结合过去区间和当前存活信息推导必须探测的成员。
  PastIntervals::PriorSet build_prior();

  // 拒绝回填时先归还预留空间，再向主端报告容量不足。
  void reject_reservation();

  // 先确定最近启动时期，再从达到该时期的记录求最低可接受更新版本。
  void calculate_maxles_and_minlua( const std::map<pg_shard_t, pg_info_t> &infos,
				    epoch_t& max_last_epoch_started,
				    eversion_t& min_last_update_acceptable,
				    bool exclude_nonprimary_shards = false,
				    bool *history_les_bound = nullptr) const;

  // acting std::set
  // 排除历史过旧和回填未完成者，要求回滚的池在合格者中偏向较早更新点。
  std::map<pg_shard_t, pg_info_t>::const_iterator find_best_info(
    const std::map<pg_shard_t, pg_info_t> &infos,
    bool restrict_to_up_acting,
    bool exclude_nonprimary_shards,
    bool *history_les_bound = nullptr) const;

  // 按纠删码分片位置选择日志能衔接的成员，另列需要回填的目标。
  static void calc_ec_acting(
    std::map<pg_shard_t, pg_info_t>::const_iterator auth_log_shard,
    unsigned size,
    const std::vector<int> &acting,
    const std::vector<int> &up,
    const std::map<pg_shard_t, pg_info_t> &all_info,
    bool restrict_to_up_acting,
    std::vector<int> *want,
    std::set<pg_shard_t> *backfill,
    std::set<pg_shard_t> *acting_backfill,
    std::ostream &ss);

public:
  // 拉伸纠删码布局还需结合地图、池约束和后端可恢复性选择分片。
  static void calc_ec_acting_stretch(
    std::map<pg_shard_t, pg_info_t>::const_iterator auth_log_shard,
    unsigned size,
    const std::vector<int> &acting,
    const std::vector<int> &up,
    const std::map<pg_shard_t, pg_info_t> &all_info,
    bool restrict_to_up_acting,
    std::vector<int> *want,
    std::set<pg_shard_t> *backfill,
    std::set<pg_shard_t> *acting_backfill,
    const OSDMapRef osdmap,
    const PGPool& pool,
    const IsPGRecoverablePredicate &is_recoverable,
    std::ostream &ss);

private:

  // 复制池分别选出服务主端和可用历史的最早边界，主端未必就是日志来源。
  static std::pair<std::map<pg_shard_t, pg_info_t>::const_iterator, eversion_t>
  select_replicated_primary(
    std::map<pg_shard_t, pg_info_t>::const_iterator auth_log_shard,
    uint64_t force_auth_primary_missing_objects,
    const std::vector<int> &up,
    pg_shard_t up_primary,
    const std::map<pg_shard_t, pg_info_t> &all_info,
    const OSDMapRef osdmap,
    std::ostream &ss);

  // 在日志覆盖范围内补足复制池服务成员，区分增量追赶和回填。
  static void calc_replicated_acting(
    std::map<pg_shard_t, pg_info_t>::const_iterator primary_shard,
    eversion_t oldest_auth_log_entry,
    unsigned size,
    const std::vector<int> &acting,
    const std::vector<int> &up,
    pg_shard_t up_primary,
    const std::map<pg_shard_t, pg_info_t> &all_info,
    bool restrict_to_up_acting,
    std::vector<int> *want,
    std::set<pg_shard_t> *backfill,
    std::set<pg_shard_t> *acting_backfill,
    const OSDMapRef osdmap,
    const PGPool& pool,
    std::ostream &ss);
  // 拉伸复制池还要按故障域分布约束选取成员。
  static void calc_replicated_acting_stretch(
    std::map<pg_shard_t, pg_info_t>::const_iterator primary_shard,
    eversion_t oldest_auth_log_entry,
    unsigned size,
    const std::vector<int> &acting,
    const std::vector<int> &up,
    pg_shard_t up_primary,
    const std::map<pg_shard_t, pg_info_t> &all_info,
    bool restrict_to_up_acting,
    std::vector<int> *want,
    std::set<pg_shard_t> *backfill,
    std::set<pg_shard_t> *acting_backfill,
    const OSDMapRef osdmap,
    const PGPool& pool,
    std::ostream &ss);

  // 评估纠删码位置能否移出同步布局并改为异步追赶。
  void choose_async_recovery_ec(
    const std::map<pg_shard_t, pg_info_t> &all_info,
    const pg_info_t &auth_info,
    std::vector<int> *want,
    std::set<pg_shard_t> *async_recovery,
    const OSDMapRef osdmap) const;
  // 根据复制池落后程度和可用成员选择异步目标。
  void choose_async_recovery_replicated(
    const std::map<pg_shard_t, pg_info_t> &all_info,
    const pg_info_t &auth_info,
    std::vector<int> *want,
    std::set<pg_shard_t> *async_recovery,
    const OSDMapRef osdmap) const;

  // 按后端恢复规则判断候选布局能否重建数据。
  bool recoverable(const std::vector<int> &want) const;
  // 输出本轮取日志的分片，返回假时结合 want_acting 区分等待改图和历史不足。
  bool choose_acting(pg_shard_t &get_log_shard,
		     // 可将候选限制为 up 或 acting 成员。
		     bool restrict_to_up_acting,
		     // 仅请求临时映射变更时避免直接替换本轮恢复布局。
		     bool request_pg_temp_change_only = false,
		     // 可选输出用于追踪历史启动时期对候选的限制。
		     bool *history_les_bound = nullptr,
		     // 稀疏日志需要分两轮获取时通知调用者重新选源。
		     bool *repeat_getlog = nullptr);

  // 根据对端更新点和缺失项查找可用副本，补充恢复位置。
  bool search_for_missing(
    const pg_info_t &oinfo, const pg_missing_t &omissing,
    pg_shard_t fromosd,
    PeeringCtxWrapper &rctx);
  // 从历史和已知分片中收集可能保留未定位对象的来源。
  void build_might_have_unfound();
  void log_weirdness();
  // 按可写条件更新启动历史，并给激活事务登记提交事件。
  void activate(
    ObjectStore::Transaction& t,
    epoch_t activation_epoch,
    PeeringCtxWrapper &ctx);

  // 将分歧日志回退到指定头版本，相关对象修改纳入同一事务。
  void rewind_divergent_log(ObjectStore::Transaction& t, eversion_t newhead);
  // 通过绑定事务的处理器合并相交日志，同步修正本地缺失和信息。
  void merge_log(
    ObjectStore::Transaction& t, pg_info_t &oinfo,
    pg_log_t&& olog, pg_shard_t from);

  // 副本从主端同步历史和已清理快照等元数据。
  void proc_primary_info(ObjectStore::Transaction &t, const pg_info_t &info);
  // 按完整进度检查部分写完成范围能否调整。
  void consider_adjusting_pwlc(eversion_t last_complete);
  // 回退完整点时同步检查部分写范围是否仍有效。
  void consider_rollback_pwlc(eversion_t last_complete);
  // 主端接管选中来源的日志和缺失信息，处理分歧后建立本地历史。
  void proc_master_log(ObjectStore::Transaction& t, pg_info_t &oinfo,
		       pg_log_t&& olog, pg_missing_t&& omissing,
		       pg_shard_t from);
  // 以主端历史核对副本分支，修正后接管该副本的缺失集合。
  void proc_replica_log(pg_info_t &oinfo, pg_log_t &olog,
			pg_missing_t&& omissing, pg_shard_t from);

  // 参与者中只要还有一个未报告完整进度，就保留原有最小值。
  void calc_min_last_complete_ondisk();

  // 组装信息查询所需的应答分片身份和 PG 信息。
  void fulfill_info(
    pg_shard_t from, const pg_query_t &query,
    std::pair<pg_shard_t, pg_info_t> &notify_info);
  // 日志应答保留原查询版本，供接收端过滤跨重置的回复。
  void fulfill_log(
    pg_shard_t from, const pg_query_t &query, epoch_t query_epoch);
  // 按查询类型选择返回信息、日志片段或完整日志。
  void fulfill_query(const MQuery& q, PeeringCtxWrapper &rctx);

  // 实际成员数达到期望大小才更新干净历史并清掉旧区间。
  void try_mark_clean();

  // 把等待标识写入统计，超过上报上限时抽取有序子集。
  void update_blocked_by();
  // 根据成员和缺失位置重新计算退化等统计。
  void update_calc_stats();
  void increment_stats_invalidations_counter(int stats_invalidation_counter, bool invalidation_state);

  // 按对象修改是否已应用决定如何登记日志与缺失信息。
  void add_log_entry(const pg_log_entry_t& e, ObjectStore::Transaction &t, bool applied);

  // 普通裁剪受共同落盘完整点和可回滚边界共同限制。
  void calc_trim_to();
  // 硬限制模式将日志头、可回滚边界及共同提交点取最小值。
  void calc_trim_to_aggressive();

public:
  // 以本地身份、当前地图和池缓存创建状态机，由宿主提供外部动作。
  PeeringState(
    CephContext *cct,
    pg_shard_t pg_whoami,
    spg_t spgid,
    const PGPool &pool,
    OSDMapRef curmap,
    pg_feature_vec_t supported_pg_acting_features,
    DoutPrefixProvider *dpp,
    PeeringListener *pl);

  /// Process evt
  // 直接派发内部事件，允许只读查询不带事务上下文。
  void handle_event(const boost::statechart::event_base &evt,
		    PeeringCtx *rctx) {
    // 在状态动作执行前选定本轮可用的事务和发送队列。
    start_handle(rctx);
    machine.last_event_desc = ceph_demangle(typeid(evt).name());
    machine.last_exited_state = get_current_state();
    // 同步驱动状态转换，状态内投递的后续事件也可使用本轮上下文。
    machine.process_event(evt);
    // 结束借用，实际提交留给调用者。
    end_handle();
  }

  /// Process evt
  // 接收已由 PG 核对发送版本和请求版本的封装事件。
  void handle_event(PGPeeringEventRef evt,
		    PeeringCtx *rctx) {
    // 若旧区间尚未刷完，本轮消息仍进入跨事件缓冲。
    start_handle(rctx);
    machine.last_event_desc = evt->get_desc();
    machine.last_exited_state = get_current_state();
    // 取出内部事件驱动状态图，版本筛选发生在外层入口。
    machine.process_event(evt->get_event());
    // 清除本轮上下文指针，保留仍在等待刷写的消息。
    end_handle();
  }

  /// Init fresh instance of PG
  // 新建 PG 时从角色、当前布局和已知历史建立初始持久状态。
  void init(
    int role,
    const std::vector<int>& newup, int new_up_primary,
    const std::vector<int>& newacting, int new_acting_primary,
    const pg_history_t& history,
    const PastIntervals& pi,
    ObjectStore::Transaction &t);

  /// Init pg instance from disk state
  // 从磁盘恢复时让调用方提供具体日志加载方式。
  template <typename F>
  auto init_from_disk_state(
    pg_info_t &&info_from_disk,
    PastIntervals &&past_intervals_from_disk,
    F &&pg_log_init) {
    // 接管磁盘信息作为本地进度的起点。
    info = std::move(info_from_disk);
    // 缓存同一份初始值，后续准备写入时可比较差异。
    last_written_info = info;
    // 恢复过去布局以便重建必须探测的分片集合。
    past_intervals = std::move(past_intervals_from_disk);
    // 在已有历史的基础上让回调填充本地日志与缺失信息。
    auto ret = pg_log_init(pg_log);
    log_weirdness();
    // 原样交回加载结果，由外层判断是否成功。
    return ret;
  }

  /// Std::set initial primary/acting
  // 同步构造有序布局、分片集合和各自的主分片标识。
  void init_primary_up_acting(
    const std::vector<int> &newup,
    const std::vector<int> &newacting,
    int new_up_primary,
    int new_acting_primary);
  // 根据主副角色重新选择租约换算需要引用的时钟样本。
  void init_hb_stamps();

  /// Std::set initial role
  // 只记录本地角色，布局和主分片身份另行设置。
  void set_role(int r) {
    role = r;
  }

  /// Std::set predicates used for determining readable and recoverable
  // 让具体存储后端定义哪些分片组合可读或可恢复。
  void set_backend_predicates(
    IsPGReadablePredicate *is_readable,
    IsPGRecoverablePredicate *is_recoverable) {
    // 交给缺失位置表判断对象是否仍有足够来源。
    missing_loc.set_backend_predicates(is_readable, is_recoverable);
  }

  /// Send current pg_info to peers
  // 将主端最新信息分发给参与分片，供后续接任主端时使用。
  void share_pg_info();

  /// Get stats for child pgs
  // 将原有统计分摊到保留的父 PG 和全部子 PG。
  void start_split_stats(
    const std::set<spg_t>& childpgs, std::vector<object_stat_sum_t> *out);

  /// Update new child with stats
  // 用分摊结果更新拆分后 PG 的统计并准备写入。
  void finish_split_stats(
    const object_stat_sum_t& stats, ObjectStore::Transaction &t);

  /// Split state for child_pgid into *child
  // 按新增哈希位把属于子 PG 的日志和缺失项分出。
  void split_into(
    pg_t child_pgid, PeeringState *child, unsigned split_bits);

  /// Merge state from sources
  // 汇合来源 PG 的状态，并在当前上下文记录合并结果。
  void merge_from(
    std::map<spg_t,PeeringState *>& sources,
    PeeringCtx &rctx,
    unsigned split_bits,
    const pg_merge_meta_t& last_pg_merge_meta);

  /// Permit stray replicas to purge now unnecessary state
  // 通知不再参与服务的残留分片清理旧数据。
  void purge_strays();

  /**
   * update_stats
   *
   * Mechanism for updating stats and/or history.  Pass t to mark
   * dirty and write out.  Return true if stats should be published
   * to the osd.
   */
  // 回调返回值决定是否发布统计，传入事务时还可准备持久化。
  void update_stats(
    std::function<bool(pg_history_t &, pg_stat_t &)> f,
    ObjectStore::Transaction *t = nullptr);

  // 只调用更新函数，避免在此入口重复触发调度。
  void update_stats_wo_resched(
    std::function<void(pg_history_t &, pg_stat_t &)> f);

  /**
   * adjust_purged_snaps
   *
   * Mechanism for updating purged_snaps.  Marks dirty_info, big_dirty_info.
   */
  // 修改已清理快照区间后同时标记常规和大型信息待写。
  void adjust_purged_snaps(
    std::function<void(interval_set<snapid_t> &snaps)> f);

  /// Updates info.hit_set to hset_history, does not dirty
  // 替换命中集合历史，此接口自身不设置脏标志。
  void update_hset(const pg_hit_set_history_t &hset_history);

  /// Get all pg_shards that needs recovery
  // 先排普通恢复目标再排异步目标，各组内缺失对象少的优先。
  std::vector<pg_shard_t> get_replica_recovery_order() const;

  /**
   * update_history
   *
   * Merges new_history into info.history clearing past_intervals and
   * dirtying as needed.
   *
   * Calls PeeringListener::on_info_history_change()
   */
  // 合并较新的历史，按清洁进度裁减不再需要的旧区间。
  void update_history(const pg_history_t& new_history);

  /**
   * prepare_stats_for_publish
   *
   * Returns updated pg_stat_t if stats have changed since
   * pg_stats_publish adding in unstable_stats.
   *
   * @param pg_stats_publish the latest pg_stat possessed by caller
   * @param unstable_stats additional stats which should be included in the
   *        returned stats
   * @return the up to date stats if it is different from the specfied
   *         @c pg_stats_publish
   */
  // 将未稳定统计计入候选结果，无需重新发布时可返回空值。
  std::optional<pg_stat_t> prepare_stats_for_publish(
    const std::optional<pg_stat_t> &pg_stats_publish,
    const object_stat_collection_t &unstable_stats);

  /**
   * Merge entries updating missing as necessary on all
   * acting_recovery_backfill logs and missings (also missing_loc)
   */
  // 本地追加非空的新日志并更新缺失集合，返回值表示统计是否失效。
  bool append_log_entries_update_missing(
    const mempool::osd_pglog::list<pg_log_entry_t> &entries,
    ObjectStore::Transaction &t,
    std::optional<eversion_t> trim_to,
    std::optional<eversion_t> pg_committed_to);

  /**
   * Updates local log to reflect new write from primary.
   */
  // 接管写入日志，区分对象事务已应用和仅先收到日志的追赶路径。
  void append_log(
    std::vector<pg_log_entry_t>&& logv,
    eversion_t trim_to,
    eversion_t roll_forward_to,
    eversion_t pg_committed_to,
    ObjectStore::Transaction &t,
    bool transaction_applied,
    bool async);

  /**
   * update_pct
   *
   * Updates pg_committed_to.  Generally invoked on replica on
   * receipt of MODPGPCT from primary.
   */
  // 副本接收主端公布的共同提交版本，用于后续按对象检查读安全性。
  void update_pct(eversion_t pct) {
    // 直接采用传入版本，此处不做新旧比较。
    pg_committed_to = pct;
  }

  /**
   * retrieve the min last_backfill among backfill targets
   */
  // 取各回填目标中最靠前的对象边界，定位最慢进度。
  hobject_t earliest_backfill() const;

  /**
   * Updates local log/missing to reflect new oob log update from primary
   */
  // 主端先追加本地日志，再推演各参与分片的缺失变化，必要时重建对象来源。
  void merge_new_log_entries(
    const mempool::osd_pglog::list<pg_log_entry_t> &entries,
    ObjectStore::Transaction &t,
    std::optional<eversion_t> trim_to,
    std::optional<eversion_t> pg_committed_to);

  /// Update missing set to reflect e (TODOSAM: not sure why this is needed)
  // 仅将下一条对象事件反映到本地缺失表。
  void add_local_next_event(const pg_log_entry_t& e) {
    // 结合池类型和本地分片号解释该事件对本分片的影响。
    pg_log.missing_add_next_entry(e, pool.info, pg_whoami.shard);
  }

  /// Update log trim boundary
  // 根据当前地图的日志硬限制开关重算裁剪目标。
  void update_trim_to() {
    // 每次从当前图取策略，避免沿用旧图上的裁剪规则。
    bool hard_limit = (get_osdmap()->test_flag(CEPH_OSDMAP_PGLOG_HARDLIMIT));
    // 启用硬限制时按共同提交点等边界计算。
    if (hard_limit)
      // 积极裁剪仍不得越过可回滚位置和日志头。
      calc_trim_to_aggressive();
    else
      // 常规路径还等待参与分片的最小落盘完整点。
      calc_trim_to();
  }

  /// Pre-process pending update on hoid represented by logv
  // 提交前更新预计的对端进度，异步目标仍缺此对象时同步修正缺失项。
  void pre_submit_op(
    const hobject_t &hoid,
    const std::vector<pg_log_entry_t>& logv,
    eversion_t at_version);

  /// Signal that oid has been locally recovered to version v
  // 本地取得所需版本后推进完整点，恢复删除操作时不登记可读来源。
  void recover_got(
    const hobject_t &oid, eversion_t v,
    bool is_delete,
    ObjectStore::Transaction &t);

  /// Signal that oid has been recovered on peer to version
  // 对端完成指定版本后消除相应缺失并将它加入对象来源。
  void on_peer_recover(
    pg_shard_t peer,
    const hobject_t &soid,
    const eversion_t &version);

  /// Notify that soid is being recovered on peer
  // 开始恢复时清零对端已有版本，所需版本仍留在缺失表中。
  void begin_peer_recover(
    pg_shard_t peer,
    const hobject_t soid);

  /// Pull missing sets from all candidate peers
  // 跳过离线、已清理及已查询的候选，返回本轮是否发起新查询。
  bool discover_all_missing(
    BufferedRecoveryMessages &rctx);

  /// Notify that hoid has been fully recocovered
  // 整个对象恢复完成后结算统计并清除位置跟踪。
  void object_recovered(
    const hobject_t &hoid,
    const object_stat_sum_t &stat_diff) {
    // 先把本次恢复的对象统计增量计入 PG。
    info.stats.stats.sum.add(stat_diff);
    // 移除该对象的恢复需求及关联位置记录。
    missing_loc.recovered(hoid);
  }

  /// Update info/stats to reflect backfill progress
  // 更新回填边界并写入事务，可选择保留本地字节数而接收其余统计。
  void update_backfill_progress(
    const hobject_t &updated_backfill,
    const pg_stat_t &updated_stats,
    bool preserve_local_num_bytes,
    ObjectStore::Transaction &t);

  /// Update info/stats to reflect completed backfill on hoid
  // 仅给回填边界尚未覆盖此对象的目标补计对象统计。
  void update_complete_backfill_object_stats(
    const hobject_t &hoid,
    const pg_stat_t &stats);

  /// Update last_backfill for peer to new_last_backfill
  // 推进对端回填位置，到达末尾时用主端统计校正累计值。
  void update_peer_last_backfill(
    pg_shard_t peer,
    const hobject_t &new_last_backfill);

  /// Update info.stats with delta_stats for operation on soid
  // 按对象位置把一次操作的统计增量计入适用范围。
  void apply_op_stats(
    const hobject_t &soid,
    const object_stat_sum_t &delta_stats);

  /**
   * force_object_missing
   *
   * Force oid on peer to be missing at version.  If the object does not
   * currently need recovery, either candidates if provided or the remainder
   * of the acting std::set will be deemed to have the object.
   */
  // 单个损坏分片也通过集合入口重新计算恢复来源。
  void force_object_missing(
    const pg_shard_t &peer,
    const hobject_t &oid,
    eversion_t version) {
    // 构造只含该分片的集合，保留需要恢复的对象版本。
    force_object_missing(std::set<pg_shard_t>{peer}, oid, version);
  }
  // 主端缺失时还要重设本地完整点和恢复游标，再统一重建位置表。
  void force_object_missing(
    const std::set<pg_shard_t> &peer,
    const hobject_t &oid,
    eversion_t version);

  /// Update state prior to backfilling soid on targets
  // 回填前先在各目标上登记所需版本，并将已有版本记为未知。
  void prepare_backfill_for_missing(
    const hobject_t &soid,
    const eversion_t &version,
    const std::vector<pg_shard_t> &targets);

  /// Std::set targets with the right version for revert (see recover_primary)
  // 将持有所需回退版本的分片加入可用来源。
  void set_revert_with_targets(
    const hobject_t &soid,
    const std::set<pg_shard_t> &good_peers);

  /// Update lcod for fromosd
  // 保存指定对端报告的落盘完整点，供主端汇总。
  void update_peer_last_complete_ondisk(
    pg_shard_t fromosd,
    eversion_t lcod);

  /// Update lcod
  // 仅更新本地已持久化的完整点。
  void update_last_complete_ondisk(
    eversion_t lcod);

  /// Update state to reflect recovery up to version
  // 恢复提交追上最新更新时，副本通知主端，主端重算共同完整点。
  void recovery_committed_to(eversion_t version);

  /// Mark recovery complete
  // 调用者确认本地恢复完成后才可把完整点推到日志头。
  void local_recovery_complete() {
    // 这里只更新内存进度，提交回调另行更新落盘版本。
    info.last_complete = info.last_update;
  }

  /// Update last_requested pointer to v
  // 设置下次继续扫描缺失项时使用的版本游标。
  void set_last_requested(version_t v) {
    // 由 PGLog 保存请求位置，重置游标可从头检查。
    pg_log.set_last_requested(v);
  }

  /// Write dirty state to t
  // 将需要持久化的状态加入给定事务，清除脏位时事务可能尚未提交。
  void write_if_dirty(ObjectStore::Transaction& t);

  /// Mark write completed to v with persisted lc
  // 分别记录共同提交版本和本地落盘完整点，再重算参与者最小值。
  void complete_write(eversion_t v, eversion_t lc);

  /// Update local write applied pointer
  // 本地写已应用时更新可见进度，其他分片可能尚未确认。
  void local_write_applied(eversion_t v) {
    last_update_applied = v;
  }

  /// Updates peering state with new map
  // 消费相邻两张图及新布局，逐步判断当前协商是否还能继续。
  void advance_map(
    OSDMapRef osdmap,       ///< [in] new osdmap
    OSDMapRef lastmap,      ///< [in] prev osdmap
    std::vector<int>& newup,     ///< [in] new up set
    int up_primary,         ///< [in] new up primary
    std::vector<int>& newacting, ///< [in] new acting
    int acting_primary,     ///< [in] new acting primary
    PeeringCtx &rctx        ///< [out] recovery context
    );

  /// Activates most recently updated map
  // 地图追赶结束后投递 ActMap，让等待中的状态按最新图推进。
  void activate_map(
    PeeringCtx &rctx        ///< [out] recovery context
    );

  /// resets last_persisted_osdmap
  // 使下次准备写入重新包含版本和两类元数据。
  void reset_last_persisted() {
    // 零值使已有地图版本不再被当作已记录。
    last_persisted_osdmap = 0;
    // 常规和大型信息都要重写，避免只更新其中一部分。
    dirty_info = true;
    dirty_big_info = true;
  }

  /// Signal shutdown beginning
  // 关闭开始时先标记停止正常工作。
  void shutdown() {
    deleting = true;
  }

  /// Signal shutdown complete
  // 删除完成后发布终态，让旧回调的有效性检查失败。
  void set_delete_complete() {
    deleted = true;
  }

  /// Dirty info and write out
  // 强制两类信息参与本轮事务，即使原先没有脏标记。
  void force_write_state(ObjectStore::Transaction &t) {
    dirty_info = true;
    dirty_big_info = true;
    // 此处只准备写入，事务由外层提交。
    write_if_dirty(t);
  }

  /// Get current interval's readable_until
  // 返回本机单调时钟上的当前可读截止点。
  ceph::signedspan get_readable_until() const {
    return readable_until;
  }

  /// Get prior intervals' readable_until upper bound
  // 取得过去区间仍可能读到旧数据的最晚时刻。
  ceph::signedspan get_prior_readable_until_ub() const {
    return prior_readable_until_ub;
  }

  /// Get prior intervals' readable_until down OSDs of note
  // 借用仍需核实旧读权限的离线成员集合。
  const std::set<int>& get_prior_readable_down_osds() const {
    return prior_readable_down_osds;
  }

  /// Reset prior intervals' readable_until upper bound (e.g., bc it passed)
  // 旧租约过期或相关成员均已确认死亡后清除等待依据。
  void clear_prior_readable_until_ub() {
    // 清掉当前进程用于判断的截止点。
    prior_readable_until_ub = ceph::signedspan::zero();
    // 已无须再等待这些 OSD 的死亡确认。
    prior_readable_down_osds.clear();
    // 同步清除历史副本，避免继续传播已解除的约束。
    info.history.prior_readable_until_ub = ceph::signedspan::zero();
  }

  // 主端续租先更新待公布的上界，实际可读期还受副本确认限制。
  void renew_lease(ceph::signedspan now) {
    // 在更新发送值前比较当前上界和可读截止点。
    bool was_min = (readable_until_ub == readable_until);
    // 以当前单调时刻加租约时长生成新上界。
    readable_until_ub_sent = now + readable_interval;
    // 两个旧边界相等时立即按现有确认重新计算。
    if (was_min) {
      // 取发送上界与有效远端确认中的最小值，未确认者可限制延期。
      recalc_readable_until();
    }
  }

  // 向参与租约的副本发送主端当前的期限信息。
  void send_lease();
  // 按半个租期调度续租，非正时长重取配置后仍无效则按一秒租期处理。
  void schedule_renew_lease();

  // 构造租约时分开传递已可读期限、提议上界和租期。
  pg_lease_t get_lease() {
    return pg_lease_t(readable_until, readable_until_ub_sent, readable_interval);
  }

  // 副本以时差上界换算可读期限，以时差下界估计最晚失效时刻。
  void proc_lease(const pg_lease_t& l);
  // 主端按发送 OSD 匹配 acting 位置，只接受推进上界的确认。
  void proc_lease_ack(int from, const pg_lease_ack_t& la);
  // 续租后多成员发送租约，单成员直接复查可读性，再安排下一轮。
  void proc_renew_lease();

  // 副本回传主端时钟上的原值，避免往返换算累积误差。
  pg_lease_ack_t get_lease_ack() {
    return pg_lease_ack_t(readable_until_ub_from_primary);
  }

  /// [primary] recalc readable_until[_ub] for the current interval
  // 主端忽略自身和空位置，按最小确认值同步两个可读边界。
  void recalc_readable_until();

  //============================ const helpers ================================
  const char *get_current_state() const {
    return state_history.get_current_state();
  }
  // 供外层比较事件的发送和请求版本，任一早于此值即过期。
  epoch_t get_last_peering_reset() const {
    return last_peering_reset;
  }
  // 取得已应用的回滚信息裁剪进度，区别于待裁剪的日志版本。
  eversion_t get_last_rollback_info_trimmed_to_applied() const {
    return last_rollback_info_trimmed_to_applied;
  }
  /// Returns stable reference to internal pool structure
  // 借用池缓存，地图推进会刷新其内容。
  const PGPool &get_pgpool() const {
    return pool;
  }
  /// Returns reference to current osdmap
  // 返回当前 PG 正在使用的地图引用。
  const OSDMapRef &get_osdmap() const {
    // 访问布局前必须已有有效地图。
    ceph_assert(osdmap_ref);
    return osdmap_ref;
  }
  /// Returns epoch of current osdmap
  // 取当前消费到的图版本，它可以晚于最近的协商重置。
  epoch_t get_osdmap_epoch() const {
    return get_osdmap()->get_epoch();
  }

  // 让缺失位置表区分纠删码分片与完整副本。
  bool is_ec_pg() const override {
    return pool.info.is_erasure();
  }
  // 返回池配置的目标规模，实际参与数可能更少。
  int get_pg_size() const override {
    return pool.info.size;
  }
  // 删除进行中和关闭开始都可使此检查成立。
  bool is_deleting() const {
    return deleting;
  }
  // 读取独立的原子完成标志，不能用删除中标志代替。
  bool is_deleted() const {
    return deleted;
  }
  // 为缺失来源统计提供期望成员集合。
  const std::set<pg_shard_t> &get_upset() const override {
    return upset;
  }
  // 检查分片是否参与本轮服务、恢复或回填。
  bool is_acting_recovery_backfill(pg_shard_t osd) const {
    return acting_recovery_backfill.count(osd);
  }
  // 按池的分片语义检查实际布局。
  bool is_acting(pg_shard_t osd) const {
    return has_shard(pool.info.is_erasure(), acting, osd);
  }
  // 检查期望布局中的成员身份，与单台 OSD 的存活状态分开。
  bool is_up(pg_shard_t osd) const {
    return has_shard(pool.info.is_erasure(), up, osd);
  }
  // 纠删码按位置比对，复制池只要求 OSD 编号出现。
  static bool has_shard(bool ec, const std::vector<int>& v, pg_shard_t osd) {
    // 编码位置决定数据含义，不能只在整个向量中搜索编号。
    if (ec) {
      // 先做无符号范围检查，负分片号也不会用于越界索引。
      return v.size() > (unsigned)osd.shard && v[static_cast<int>(osd.shard)] == osd.osd;
    } else {
      // 完整副本不绑定编码位置，任意位置命中即可。
      return std::find(v.begin(), v.end(), osd.osd) != v.end();
    }
  }
  // 借用用于回溯可能写入区间的历史记录。
  const PastIntervals& get_past_intervals() const {
    return past_intervals;
  }
  /// acting osd that is not the primary
  // 只有在实际布局内且身份不同于主端才属于活动布局的非主成员。
  bool is_nonprimary() const {
    return role >= 0 && pg_whoami != primary;
  }
  /// primary osd
  // 用完整分片身份比较，不能只依赖角色序号。
  bool is_primary() const {
    return pg_whoami == primary;
  }
  // 供异步完成路径复查工作发起后是否已经失效。
  bool pg_has_reset_since(epoch_t e) const {
    // 删除完成无条件失效，否则仅排除严格早于最近重置的版本。
    return deleted || e < get_last_peering_reset();
  }

  // 返回已记录的本地角色，负值表示未承担服务角色。
  int get_role() const {
    return role;
  }
  // 取得有序服务布局，保留纠删码的空位置。
  const std::vector<int> &get_acting() const {
    return acting;
  }
  // 返回按分片组织的实际成员，适合做集合运算。
  const std::set<pg_shard_t> &get_actingset() const {
    return actingset;
  }
  // 只取实际主端的 OSD 编号用于消息寻址。
  int get_acting_primary() const {
    return primary.osd;
  }
  // 保留主端的分片号，供按分片索引的恢复路径使用。
  pg_shard_t get_primary() const {
    return primary;
  }
  // 读取期望的有序布局以便与临时服务布局比较。
  const std::vector<int> &get_up() const {
    return up;
  }
  // 取未应用临时布局时的主 OSD 编号。
  int get_up_primary() const {
    return up_primary.osd;
  }

  // 判断该分片是否还需要按对象范围同步。
  bool is_backfill_target(pg_shard_t osd) const {
    return backfill_targets.count(osd);
  }
  // 枚举本轮回填目标及其所在 OSD。
  const std::set<pg_shard_t> &get_backfill_targets() const {
    return backfill_targets;
  }
  // 按分片号查询需要回填的编码位置。
  const shard_id_set &get_backfill_target_shard_id_set() const
  {
    return backfill_target_shard_id_set;
  }
  // 判断写入时是否还需为异步目标推进缺失记录。
  bool is_async_recovery_target(pg_shard_t peer) const {
    return async_recovery_targets.count(peer);
  }
  // 枚举被安排异步追赶的分片。
  const std::set<pg_shard_t> &get_async_recovery_targets() const {
    return async_recovery_targets;
  }
  // 返回激活和恢复共同协调的分片范围。
  const std::set<pg_shard_t> &get_acting_recovery_backfill() const {
    return acting_recovery_backfill;
  }
  // 取得参与范围对应的编码位置集合。
  const shard_id_set &get_acting_recovery_backfill_shard_id_set() const {
    return acting_recovery_backfill_shard_id_set;
  }

  // 借用本地日志及其缺失视图，修改仍由协商对象协调。
  const PGLog &get_pg_log() const {
    return pg_log;
  }

  // 掩码任一位命中即返回真，无须同时具备所有状态。
  bool state_test(uint64_t m) const { return (state & m) != 0; }
  // 只增加指定状态位，保留并存的其他状态。
  void state_set(uint64_t m) { state |= m; }
  // 按掩码撤销状态，不影响其余标志。
  void state_clear(uint64_t m) { state &= ~m; }

  /**
   * Arm the active-rebuild latch (rs_pg_rebuild_duration) unless a span
   * is already in progress: latches info.history.last_rebuild_active_
   * start to now. Called from Recovering::Recovering()/Backfilling::
   * Backfilling() on every entry.
   */
  // 恢复或回填开始时记录实际工作时段，重复进入不覆盖已有起点。
  void arm_rebuild_span();

  /**
   * Fold the elapsed time of a currently-armed active-rebuild span (if
   * any) into info.history.rebuild_active_accum and disarm it, WITHOUT
   * recording -- called when the rebuild is paused (defer/toofull/
   * unfound) rather than finished, so the pause itself doesn't end the
   * episode. A later retry re-arms a fresh span via arm_rebuild_span(),
   * which also accrues into the same rebuild_active_accum once it, too,
   * is paused or closed. See info.history.last_rebuild_active_start's
   * comment in osd_types.h for how the onset itself is tracked and
   * merged across peers.
   */
  // 暂停时累计已工作时间并解除计时，等待重试的时间不计入。
  void pause_rebuild_span();

  /**
   * Close the active-rebuild latch: fold any still-armed span into
   * info.history.rebuild_active_accum (via pause_rebuild_span()), then
   * record the whole accumulated total as one rs_pg_rebuild_duration/
   * rs_pg_rebuild_duration_min sample and reset it. No-op if no active
   * rebuild time was ever accrued. Called from NotBackfilling/
   * NotRecovering (pause only, via pause_rebuild_span() -- see above)
   * and Recovered (the true close).
   */
  // 真正恢复后结算多段工作时间并清空本轮累计值。
  void close_rebuild_span();

  /**
   * Set when a rebuild-stats transition changes info.history (vulnerability
   * window open/close in prepare_stats_for_publish(), or the rebuild span's
   * arm/pause/close); cleared once info.history is sent to every peer
   * (share_pg_info(), or activate() as part of peering). Left unshared
   * across a primary handover, a peer can lose the true onset or
   * double-record an already-closed episode.
   *
   * The Recovering/Backfilling/NotRecovering/NotBackfilling/Recovered
   * constructors share this synchronously: they only run as Active
   * substates, where acting_recovery_backfill is populated and
   * share_pg_info() is safe. prepare_stats_for_publish() also runs from
   * pre-Active contexts (e.g. GetInfo), so it only sets the flag. Either
   * way, Active::react(AdvMap) retries share_pg_info() while this stays set.
   */
  // 重建历史尚未共享时保留标记，活动期推进地图可再次尝试分发。
  bool rebuild_stats_unshared = false;

  // 本地完整点追上更新点即可成立，其他分片可能仍在追赶。
  bool is_complete() const { return info.last_complete == info.last_update; }
  // 检查本地是否还欠主端一次信息通告。
  bool should_send_notify() const { return send_notify; }

  // 取组合状态位，供调用方一次检查多种条件。
  uint64_t get_state() const { return state; }
  // 检查是否已进入活动服务状态。
  bool is_active() const { return state_test(PG_STATE_ACTIVE); }
  // 激活已经发起，仍在等待本轮确认。
  bool is_activating() const { return state_test(PG_STATE_ACTIVATING); }
  // 判断是否仍在收集历史和协调日志。
  bool is_peering() const { return state_test(PG_STATE_PEERING); }
  // 检查 PG 是否因必要成员不可用而停滞。
  bool is_down() const { return state_test(PG_STATE_DOWN); }
  // 增量恢复因对象来源不足受阻时置位。
  bool is_recovery_unfound() const {
    return state_test(PG_STATE_RECOVERY_UNFOUND);
  }
  // 判断是否处在实际回填阶段。
  bool is_backfilling() const {
    return state_test(PG_STATE_BACKFILLING);
  }
  // 单独区分回填路径遇到的来源不足。
  bool is_backfill_unfound() const {
    return state_test(PG_STATE_BACKFILL_UNFOUND);
  }
  // 当前证据不足以组成可用历史或服务布局。
  bool is_incomplete() const { return state_test(PG_STATE_INCOMPLETE); }
  // 读取干净标志，单凭本地完整点无法推出该状态。
  bool is_clean() const { return state_test(PG_STATE_CLEAN); }
  // 检查对象冗余是否仍有缺口。
  bool is_degraded() const { return state_test(PG_STATE_DEGRADED); }
  // 检查实际成员数量是否低于期望规模。
  bool is_undersized() const { return state_test(PG_STATE_UNDERSIZED); }
  // 识别实际布局偏离期望映射的状态。
  bool is_remapped() const { return state_test(PG_STATE_REMAPPED); }
  // 已活动和仅完成对等协商都满足此检查，后者未必允许写入。
  bool is_peered() const {
    return state_test(PG_STATE_ACTIVE) || state_test(PG_STATE_PEERED);
  }
  // 区分正在执行的增量恢复和等待预约。
  bool is_recovering() const { return state_test(PG_STATE_RECOVERING); }
  // 判断是否正在为 PG 合并做准备。
  bool is_premerge() const { return state_test(PG_STATE_PREMERGE); }
  // 检查巡检是否处于修复模式。
  bool is_repair() const { return state_test(PG_STATE_REPAIR); }
  // 读取池迁移进行中的状态位。
  bool is_migrating() const { return state_test(PG_STATE_MIGRATING); }
  // 区分迁移时无法找到来源与普通恢复受阻。
  bool is_migration_unfound() const {
    return state_test(PG_STATE_MIGRATION_UNFOUND);
  }
  // 以从未记录更新的零版本判空，不能由对象数为零推断。
  bool is_empty() const { return info.last_update == eversion_t(0,0); }

  // 主端据此决定是否还要请求监视器推进 up_thru。
  bool get_need_up_thru() const {
    return need_up_thru;
  }

  // 强制恢复和强制回填任一标志均可提升恢复消息类别。
  bool is_forced_recovery_or_backfill() const {
    return get_state() & (PG_STATE_FORCED_RECOVERY | PG_STATE_FORCED_BACKFILL);
  }

  // 查询回填已取得资源的标志。
  bool is_backfill_reserved() const {
    return backfill_reserved;
  }

  // 仅读取独立的申请标志，不能据此推断远端已批准。
  bool is_backfill_reserving() const {
    return backfill_reserving;
  }

  // 取得最近一次处理地图时记录的最低发行版本要求。
  ceph_release_t get_last_require_osd_release() const {
    return last_require_osd_release;
  }

  // 读取本地 PG 的更新点、完整点与历史。
  const pg_info_t &get_info() const {
    return info;
  }

  // 枚举已收集信息的分片，其中可能包括非服务成员。
  const decltype(peer_info) &get_peer_info() const {
    return peer_info;
  }
  // 取远端缺失表，本地缺失信息由 PGLog 单独持有。
  const decltype(peer_missing) &get_peer_missing() const {
    return peer_missing;
  }
  // 按分片提供统一的只读缺失视图。
  const pg_missing_const_i &get_peer_missing(const pg_shard_t &peer) const {
    // 查询本机时直接使用日志维护的缺失集合。
    if (peer == pg_whoami) {
      return pg_log.get_missing();
    } else {
      // 对端条目需要在协商期间初始化或由后续查询补齐。
      auto it = peer_missing.find(peer);
      // 未知缺失情况不能当成空集合，调用方必须保证条目存在。
      ceph_assert(it != peer_missing.end());
      return it->second;
    }
  }
  // 查询指定对端前要求已取得其信息。
  const pg_info_t&get_peer_info(pg_shard_t peer) const {
    auto it = peer_info.find(peer);
    // 缺少条目意味着调用前提不成立，禁止隐式创建空记录。
    ceph_assert(it != peer_info.end());
    return it->second;
  }
  // 对可能尚未回应的分片先检查有无缓存。
  bool has_peer_info(pg_shard_t peer) const {
    return peer_info.count(peer);
  }

  // 主端检查本地和已知参与者的缺失项是否仍需增量恢复。
  bool needs_recovery() const;
  // 只要有回填目标的对象边界尚未达到最大值，就仍需回填。
  bool needs_backfill() const;
  // 按当前池的迁移范围判断此 PG 是否需要迁移。
  bool needs_pool_migration() const;

  // 非主端检查对象在共同提交点之后是否还有写入，租约有效性另行判断。
  bool can_serve_read(const hobject_t &hoid);

  /**
   * Returns whether the current acting set is able to go active
   * and serve writes. It needs to satisfy min_size and any
   * applicable stretch cluster constraints.
   */
  // 判断当前实际布局能否满足写入所需的最小规模和故障域要求。
  bool acting_set_writeable() {
    // 交由同一张地图结合池策略和实际位置判定。
    return get_osdmap()->acting_set_writeable(pool.info, acting);
  }

  /**
   * Returns whether all peers which might have unfound objects have been
   * queried or marked lost.
   */
  // 仍有可查询且未判定丢失的候选时，不能宣告查找结束。
  bool all_unfound_are_queried_or_lost(const OSDMapRef osdmap) const;
  // 仅当本地确有缺失且每项都找不到足够来源时才成立。
  bool all_missing_unfound() const {
    // 以本地日志中的缺失对象为遍历范围。
    const auto& missing = pg_log.get_missing();
    // 空集合表示无需恢复，不能解释为全部无法定位。
    if (!missing.have_missing())
      return false;
    // 逐个按对象标识核对汇总后的可恢复位置。
    for (auto& m : missing.get_items()) {
      // 只要一个缺失对象仍有足够来源，就可提前否定。
      if (!missing_loc.is_unfound(m.first))
        return false;
    }
    // 非空集合遍历完且未找到可恢复项。
    return true;
  }

  // 判断删除应在协商阶段执行还是留作后续恢复项。
  bool perform_deletes_during_peering() const {
    // 开启恢复删除特性后延后执行，因此这里对地图标志取反。
    return !(get_osdmap()->test_flag(CEPH_OSDMAP_RECOVERY_DELETES));
  }


  // 查询位置表中是否存在无法从当前来源重建的对象。
  bool have_unfound() const {
    return missing_loc.have_unfound();
  }
  // 返回来源不足的对象数，范围不同于本地缺失总数。
  uint64_t get_num_unfound() const {
    return missing_loc.num_unfound();
  }

  // 只检查本地是否缺少所需版本。
  bool have_missing() const {
    return pg_log.get_missing().num_missing() > 0;
  }
  // 统计本地日志跟踪的缺失项，包括仍有恢复来源的对象。
  unsigned int get_num_missing() const {
    return pg_log.get_missing().num_missing();
  }
  // 同一对象的头版本或任一快照克隆缺失都算命中。
  bool is_missing_any_head_or_clone_of(const hobject_t &hoid) {
    // 从本地缺失表查询整个对象族。
    const auto& missing = pg_log.get_missing();
    return missing.is_missing_any_head_or_clone_of(hoid);
  }

  // 借用跨分片汇总的恢复需求和对象来源。
  const MissingLoc &get_missing_loc() const {
    return missing_loc;
  }

  // 按分片号及期望布局内外的来源数查看缺失对象分布。
  const MissingLoc::missing_by_count_t &get_missing_by_count() const {
    return missing_loc.get_missing_by_count();
  }

  // 返回计算出的裁剪目标，实际日志尾可能尚未推进到这里。
  eversion_t get_pg_trim_to() const {
    return pg_trim_to;
  }

  // 返回本地已应用的更新版本。
  eversion_t get_last_update_applied() const {
    return last_update_applied;
  }

  // 返回副本读检查所用的共同提交边界。
  eversion_t get_pg_committed_to() const {
    return pg_committed_to;
  }

  bool debug_has_dirty_state() const {
    return dirty_info || dirty_big_info;
  }

  /// true while a peering-event dispatch (do_peering_event()/advance_map()/
  /// activate_map()) is in progress and will flush dirty state itself
  // 外层派发会统一准备脏状态写入，内部路径可据此避免重复安排。
  bool is_dispatching_peering_event() const {
    return dispatching_peering_event;
  }

  // 调用者在派发前保存旧值，结束后恢复原标志。
  void set_dispatching_peering_event(bool b) {
    dispatching_peering_event = b;
  }

  std::string get_pg_state_string() const {
    return pg_state_string(state);
  }

  /// Dump representation of past_intervals to out
  void print_past_intervals(std::ostream &out) const {
    out << "[" << past_intervals.get_bounds()
	<< ")/" << past_intervals.size();
  }

  void dump_history(ceph::Formatter *f) const {
    state_history.dump(f);
  }

  /// Dump formatted peering status
  void dump_peering_state(ceph::Formatter *f);

private:
  /// Mask feature vector with feature set from new peer
  // 对每个新对端取按位交集，已经排除的能力不会重新加入。
  void apply_peer_features(uint64_t f) { peer_features &= f; }

  /// Reset feature vector to default
  // 开始重新汇总前恢复默认能力集合。
  void reset_min_peer_features() {
    peer_features = CEPH_FEATURES_SUPPORTED_DEFAULT;
  }
public:
  /// Get feature vector common to all known peers with this pg
  // 取得所有已纳入对端共同支持的协议能力。
  uint64_t get_min_peer_features() const { return peer_features; }

  /// Get feature vector common to acting set
  // 仅按当前服务成员判断协议兼容性。
  uint64_t get_min_acting_features() const { return acting_features; }

  /// Get feature vector common to up/acting set
  // 同时考虑期望和实际布局，避免切换期间使用部分成员不支持的功能。
  uint64_t get_min_upacting_features() const { return upacting_features; }

  /// Get pg features common to acting set
  // 返回激活期间协商出的 PG 专用能力集合。
  pg_feature_vec_t get_pg_acting_features() const { return pg_acting_features; }

  // Flush control interface
private:
  /**
   * Start additional flush (blocks needs_flush/activation until
   * complete_flush is called once for each start_flush call as
   * required by start_flush_on_transaction).
   */
  // 为当前事务登记一次刷写等待，与区间消息缓冲的解除分开计数。
  void start_flush(ObjectStore::Transaction &t) {
    // 先记入待完成数，避免先到的完成通知看到零计数。
    flushes_in_progress++;
    // 经典 PG 在应用和提交回调都释放引用后持锁复查重置版本，再完成计数。
    pl->start_flush_on_transaction(t);
  }
public:
  /// True if there are outstanding flushes
  // 只要还有一笔事务刷写未完成，就不能按全部刷完处理。
  bool needs_flush() const {
    return flushes_in_progress > 0;
  }
  /// Must be called once per start_flush
  // 每次有效完成减一，只有最后一笔才调用宿主的 on_flushed。
  void complete_flush();

  friend std::ostream &operator<<(std::ostream &out, const PeeringState &ps);
};

std::ostream &operator<<(std::ostream &out, const PeeringState &ps);
