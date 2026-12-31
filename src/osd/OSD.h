// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_H
#define CEPH_OSD_H

#include "PG.h"

#include "msg/Dispatcher.h"

#include "common/admin_finisher.h"
#include "common/async/context_pool.h"
#include "common/Timer.h"
#include "common/WorkQueue.h"
#include "common/AsyncReserver.h"
#include "common/ceph_context.h"
#include "common/config_cacher.h"
#include "common/zipkin_trace.h"
#include "common/ceph_timer.h"

#include "mgr/MgrClient.h"

#include "os/ObjectStore.h"

#include "include/CompatSet.h"
#include "include/common_fwd.h"

#include "OpRequest.h"
#include "Session.h"

#include "osd/scheduler/OpScheduler.h"

#include <atomic>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>

#include "common/intrusive_timer.h"
#include "common/shared_cache.hpp"
#include "common/simple_cache.hpp"
#include "messages/MOSDOp.h"
#include "common/EventTrace.h"
#include "osd/osd_perf_counters.h"
#include "common/Finisher.h"
#include "scrubber/osd_scrub.h"

#define CEPH_OSD_PROTOCOL    10 /* cluster internal */

/*

  lock ordering for pg map

    PG::lock
      ShardData::lock
        OSD::pg_map_lock

  */

class Messenger;
class Message;
class MonClient;
class ObjectStore;
class FuseStore;
class OSDMap;
class MLog;
class Objecter;
class KeyStore;

class Watch;
class PrimaryLogPG;

class TestOpsSocketHook;
struct C_FinishSplits;
struct C_OpenPGs;
class LogChannel;

class MOSDPGCreate2;
class MOSDPGNotify;
class MOSDPGInfo;
class MOSDPGRemove;
class MOSDForceRecovery;
class MMonGetPurgedSnapsReply;

class OSD;

// PG 通过服务对象共享本机资源，清理调度器也通过它取锁访问 PG。
class OSDService : public Scrub::ScrubSchedListener {
  // 前插重试和普通入队都移交同一种可执行调度项。
  using OpSchedulerItem = ceph::osd::scheduler::OpSchedulerItem;
public:
  // 回指宿主以进入分片工作队列和 PG 索引。
  OSD *osd;
  // 配置和时钟等进程环境由宿主提供。
  CephContext *cct;
  // 元数据集合保存超级块和各版本映射，区别于 PG 数据集合。
  ObjectStore::CollectionHandle meta_ch;
  // 用本机 OSD 编号判断分片是否仍归本机。
  const int whoami;
  // 服务借用宿主的存储后端，存活期间不改指向。
  ObjectStore * const store;
  // 沿用宿主向集群提交日志的客户端。
  LogClient &log_client;
  // 通过集群日志通道报告影响集群的事件。
  LogChannelRef clog;
  // 各 PG 的恢复统计汇入宿主持有的同一份记录。
  PGRecoveryStats &pg_recovery_stats;
private:
  // 引用宿主的指针槽，内部复制和恢复消息使用集群网络。
  Messenger *&cluster_messenger;
  // 客户端侧消息器可与集群侧共用同一实例。
  Messenger *&client_messenger;
public:
  // 跟随宿主更新操作计数器指针。
  PerfCounters *&logger;
  // 单独记录 PG 在恢复状态机各阶段的开销。
  PerfCounters *&recoverystate_perf;
  // 通过宿主的监视器客户端订阅映射和上报 PG 变化。
  MonClient   *&monc;

  // 缓存单对象字节上限，供请求路径检查写入范围。
  md_config_cacher_t<Option::size_t> osd_max_object_size;
  // 缓存是否跳过数据摘要计算的配置。
  md_config_cacher_t<bool> osd_skip_data_digest;

  // 按调度项的排序键选择分片，交给常规调度策略。
  void enqueue_back(OpSchedulerItem&& qi);
  // PG 重放等待请求时前插，分片还要考虑已取出但尚未执行的项。
  void enqueue_front(OpSchedulerItem&& qi);
  // 仅 mClock 能提供每次 I/O 的成本换算值。
  /// scheduler cost per io, only valid for mclock, asserts for wpq
  double get_cost_per_io() const;

  void maybe_inject_dispatch_delay() {
    if (g_conf()->osd_debug_inject_dispatch_delay_probability > 0) {
      if (rand() % 10000 <
	  g_conf()->osd_debug_inject_dispatch_delay_probability * 10000) {
	utime_t t;
	t.set_from_double(g_conf()->osd_debug_inject_dispatch_delay_duration);
	t.sleep();
      }
    }
  }

  // 返回距本次 OSD 启动的单调时间差，供租约时间比较。
  ceph::signedspan get_mnow() const;

private:
  // -- superblock --
  // 分开保护已发布快照和预发布引用计数，同时需要时先取预发布锁。
  ceph::mutex publish_lock, pre_publish_lock; // pre-publish orders before publish
  // 留给并发读者的是最近发布的超级块副本。
  OSDSuperblock superblock;

public:
  // 与发布方共用一把锁，避免复制到只更新了一部分的超级块。
  OSDSuperblock get_superblock() {
    std::lock_guard l(publish_lock);
    // 读者取得独立副本，后续发布不会改变已返回的超级块。
    return superblock;
  }
  // 替换服务可见的副本，持久化由存储事务负责。
  void publish_superblock(const OSDSuperblock &block) {
    std::lock_guard l(publish_lock);
    superblock = block;
  }

  // 清理调度器用此编号标识执行清理的节点。
  int get_nodeid() const final { return whoami; }

  // 遍历各 PG 汇总待裁剪队列，供本轮清理决策使用。
  /// iterate over all PGs, summing their snap trim queue lengths
  uint64_t calc_snap_trim_queue_total();
  // 直接读上次汇总值，避免每次尝试清理都扫描 PG。
  uint64_t get_snap_trim_queue_total() const {
    // the cached value, calculated by calc_snap_trim_queue_total()
    return snap_trim_queue_total;
  }

  // not atomic: both write (tick_without_osd_lock) and read (initiate_scrub,
  // called from the same timer callback) are on the same thread
  // 汇总和消费在同一定时线程串行执行，首次统计前为零。
  uint64_t snap_trim_queue_total{0};

private:
  // 已发布映射供常规读者使用，切换时旧引用仍可存活。
  OSDMapRef osdmap;

public:
  // 在发布锁内取得强引用，避免与替换映射并发读写同一指针。
  OSDMapRef get_osdmap() {
    std::lock_guard l(publish_lock);
    return osdmap;
  }
  // 只需要版本时在同一临界区判断映射是否存在。
  epoch_t get_osdmap_epoch() {
    std::lock_guard l(publish_lock);
    // 尚未发布或关闭时已清空映射，以零表示无版本。
    return osdmap ? osdmap->get_epoch() : 0;
  }
  // 更新对外可见的映射，分片和 PG 各自还有推进步骤。
  void publish_map(OSDMapRef map) {
    std::lock_guard l(publish_lock);
    // 只替换服务层当前引用，已有读者仍可继续使用旧图。
    osdmap = map;
  }

  /*
   * osdmap - current published std::map
   * next_osdmap - pre_published std::map that is about to be published.
   *
   * We use the next_osdmap to send messages and initiate connections,
   * but only if the target is the same instance as the one in the std::map
   * epoch the current user is working from (i.e., the result is
   * equivalent to what is in next_osdmap).
   *
   * This allows the helpers to start ignoring osds that are about to
   * go down, and let OSD::handle_osd_map()/note_down_osd() mark them
   * down, without worrying about reopening connections from threads
   * working from old maps.
   */
private:
  // 建连和兼容分派可先看到即将生效的映射。
  OSDMapRef next_osdmap;
  // 持有旧版本的使用者归还引用计数后通知切图线程复查。
  ceph::condition_variable pre_publish_cond;
  // 记录正在等待旧版本退出的线程数，零时归还无需通知。
  int pre_publish_waiter = 0;

public:
  // 在预发布锁内替换引用，使后续预留登记到新版本。
  void pre_publish_map(OSDMapRef map) {
    std::lock_guard l(pre_publish_lock);
    // 把新引用移入预发布槽，此处尚未等待旧版本使用者退出。
    next_osdmap = std::move(map);
  }

  // 结合映射的禁用标志和本机活动状态重新决定是否唤醒分层代理。
  void activate_map();
  // 按版本累计尚未归还的预留，最小键决定能否越过切换屏障。
  /// map epochs reserved below
  std::map<epoch_t, unsigned> map_reservations;

  // 取图和计数在同一锁内完成，调用方用完须配对调用 release_map。
  /// gets ref to next_osdmap and registers the epoch as reserved
  OSDMapRef get_nextmap_reserved();
  // 按传入映射的版本减计数，最后一个使用者移除该键并按需通知。
  /// releases reservation on map
  void release_map(OSDMapRef osdmap);
  // 等待期间释放预发布锁，最小预留版本达到新版本即可继续。
  /// blocks until there are no reserved maps prior to next_osdmap
  void await_reserved_maps() ;
  // 仅复制预发布引用，调用者不计入切图屏障。
  OSDMapRef get_next_osdmap() {
    std::lock_guard l(pre_publish_lock);
    return next_osdmap;
  }

  // 结合连接已知进度和消息携带的版本下界判断是否需补图。
  void maybe_share_map(Connection *con,
		       const OSDMapRef& osdmap,
		       epoch_t peer_epoch_lb=0);

  // 从传入的首个缺失版本开始补图，受本机可用历史限制。
  void send_incremental_map(epoch_t since, Connection *con,
			    const OSDMapRef& osdmap);
  // 根据超级块保留范围组装指定区间的映射消息。
  MOSDMap *build_incremental_map_msg(epoch_t from, epoch_t to,
                                       OSDSuperblock& superblock);

  // 对端已下线或本轮上线晚于请求依据的版本时返回空连接。
  ConnectionRef get_con_osd_cluster(int peer, epoch_t from_epoch);
  // 实例有效时依次返回后端、前端心跳连接，校验失败时两者都为空。
  std::pair<ConnectionRef,ConnectionRef> get_con_osd_hb(int peer, epoch_t from_epoch);  // (back, front)
  // 按对端编号查找可用实例，无法发送时也要释放消息。
  void send_message_osd_cluster(int peer, Message *m, epoch_t from_epoch);
  // 同批消息共用起始版本来判断各自的目标是否有效。
  void send_message_osd_cluster(std::vector<std::pair<int, Message*>>& messages, epoch_t from_epoch);
  // 已有连接时直接移交消息引用，省去按映射查找对端。
  void send_message_osd_cluster(MessageRef m, Connection *con) {
    con->send_message2(std::move(m));
  }
  // 将裸消息的发送责任交给调用方选定的集群连接。
  void send_message_osd_cluster(Message *m, const ConnectionRef& con) {
    con->send_message(m);
  }
  // 客户端回复沿指定连接返回，发送提交后由消息层接管。
  void send_message_osd_client(Message *m, const ConnectionRef& con) {
    con->send_message(m);
  }
  // 获取集群侧消息器使用的实体名。
  entity_name_t get_cluster_msgr_name() const;


public:

  // 仅有错误码时使用默认版本信息构造操作回复。
  void reply_op_error(OpRequestRef op, int err);
  // 携带对象版本、用户版本及各子操作返回值回复失败请求。
  void reply_op_error(OpRequestRef op, int err, eversion_t v, version_t uv,
		      std::vector<pg_log_op_return_item_t> op_returns);
  void handle_misdirected_op(PG *pg, OpRequestRef op);

 private:
  // 每个 OSD 共享清理调度服务，各 PG 保留自己的清理状态。
  /// the entity that offloads all scrubbing-related operations
  OsdScrub m_osd_scrub;

 public:
  // 返回本机清理服务引用，生命周期随 OSDService。
  OsdScrub& get_scrub_services() { return m_osd_scrub; }

  // 成功时包装器持有 PG 锁，空结果要求调度器放弃本次访问。
  /**
   * locks the named PG, returning an RAII wrapper that unlocks upon
   * destruction.
   * returns nullopt if failing to lock.
   */
  std::optional<PGLockWrapper> get_locked_pg(spg_t pgid) final;

  // 副本清理的许可由异步预留器发放，申请返回时可能仍在等待。
  /**
   * the entity that counts the number of active replica scrub
   * operations, and grant scrub reservation requests asynchronously.
   */
  AsyncReserver<spg_t, Finisher>& get_scrub_reserver() {
    return scrub_reserver;
  }

 private:
  // -- agent shared state --
  // 代理选取、PG 调级和异步完成共用此锁，避免游标与计数脱节。
  ceph::mutex agent_lock = ceph::make_mutex("OSDService::agent_lock");
  // 空队列、额度耗尽或代理停用时在此等待，唤醒后重新判断。
  ceph::condition_variable agent_cond;
  // 分层代理优先选择驱逐力度最大的档位，档内集合持有 PG 引用并去重。
  std::map<uint64_t, std::set<PGRef> > agent_queue;
  // 记录最高档内当前候选，删除该 PG 前必须移开游标。
  std::set<PGRef>::iterator agent_queue_pos;
  // 最高档变化后禁止沿用旧集合的位置。
  bool agent_valid_iterator;
  // 刷回与驱逐合计占用的在途名额。
  int agent_ops;
  // 只要有 PG 处于高强度刷回模式，就按较高并发上限计算额度。
  int flush_mode_high_count; //once have one pg with FLUSH_MODE_HIGH then flush objects with high speed
  // 仅登记正在刷回的对象，驱逐只占用计数。
  std::set<hobject_t> agent_oids;
  // 映射允许分层且 OSD 已激活时才可发起代理工作。
  bool agent_active;
  // 专用线程从分层队列选 PG，调用 agent_work 前释放代理锁。
  struct AgentThread : public Thread {
    // 线程借用创建它的服务对象。
    OSDService *osd;
    // 在线程启动前绑定队列所属服务。
    explicit AgentThread(OSDService *o) : osd(o) {}
    // 线程入口持续选取工作，直到收到停止标志。
    void *entry() override {
      osd->agent_entry();
      return NULL;
    }
  } agent_thread;
  // 停机时置位并唤醒等待者，使线程退出选取循环。
  bool agent_stop_flag;
  // 串行化代理重试定时任务的登记和关闭。
  ceph::mutex agent_timer_lock = ceph::make_mutex("OSDService::agent_timer_lock");
  // PG 暂无可做工作时延迟重新选择分层模式。
  SafeTimer agent_timer;

public:
  // 在最高优先级集合中选取候选，并根据在途数限制新工作。
  void agent_entry();
  // 通知代理退出并等待线程结束。
  void agent_stop();

  // 调用者持有代理锁，这里只登记分层 PG，不接收客户端请求。
  void _enqueue(PG *pg, uint64_t priority) {
    // 新档严格高于原最高档时，下轮必须从新集合开头选择。
    if (!agent_queue.empty() &&
	agent_queue.rbegin()->first < priority)
      agent_valid_iterator = false;  // inserting higher-priority queue
    // 按优先级取得或建立去重集合。
    std::set<PGRef>& nq = agent_queue[priority];
    // 首次填充该档时通知等待线程，线程重新拿锁后才能看到插入结果。
    if (nq.empty())
      agent_cond.notify_all();
    // 集合持有 PG 引用直到移除或调级。
    nq.insert(pg);
  }

  // 在代理锁内从原档删除，调用者必须提供该 PG 实际所在的档位。
  void _dequeue(PG *pg, uint64_t old_priority) {
    std::set<PGRef>& oq = agent_queue[old_priority];
    std::set<PGRef>::iterator p = oq.find(pg);
    // 未找到成员说明调级或停用与队列记录不一致。
    ceph_assert(p != oq.end());
    // 先移走指向待删元素的游标，避免擦除后继续使用。
    if (p == agent_queue_pos)
      ++agent_queue_pos;
    // 释放旧档所持的 PG 引用。
    oq.erase(p);
    // 删除最后一个成员后清理空档，避免选中空集合。
    if (oq.empty()) {
      // 最高档消失时下轮须定位到新的最高档。
      if (agent_queue.rbegin()->first == old_priority)
	agent_valid_iterator = false;
      agent_queue.erase(old_priority);
    }
  }

  // 与代理线程选取互斥，登记可参与分层的 PG。
  /// enable agent for a pg
  void agent_enable_pg(PG *pg, uint64_t priority) {
    std::lock_guard l(agent_lock);
    _enqueue(pg, priority);
  }

  // 在同一临界区完成迁移，代理线程看不到中间的双重登记。
  /// adjust priority for an enagled pg
  void agent_adjust_pg(PG *pg, uint64_t old_priority, uint64_t new_priority) {
    std::lock_guard l(agent_lock);
    // 同档插入会被集合去重，随后删除将导致 PG 脱队。
    ceph_assert(new_priority != old_priority);
    // 先在新档持有引用，再撤销旧档登记。
    _enqueue(pg, new_priority);
    // 旧档移除可能使最高档变化，由移除逻辑同步修正游标。
    _dequeue(pg, old_priority);
  }

  // 停止后续选取，已发出的异步工作仍由完成路径销账。
  /// disable agent for a pg
  void agent_disable_pg(PG *pg, uint64_t old_priority) {
    std::lock_guard l(agent_lock);
    // 按原优先级定位成员，避免在其他档位误删同一实例。
    _dequeue(pg, old_priority);
  }

  // 发起驱逐时在代理锁内占用一个并发名额。
  /// note start of an async (evict) op
  void agent_start_evict_op() {
    std::lock_guard l(agent_lock);
    ++agent_ops;
  }

  // 驱逐完成和取消共用此路径，每次启动只能归还一次。
  /// note finish or cancellation of an async (evict) op
  void agent_finish_evict_op() {
    std::lock_guard l(agent_lock);
    // 拒绝无对应启动的归还，防止在途数变负。
    ceph_assert(agent_ops > 0);
    --agent_ops;
    // 名额已释放，唤醒代理重算可发起数量。
    agent_cond.notify_all();
  }

  // 在同一把锁内登记刷回占用的名额和对象。
  /// note start of an async (flush) op
  void agent_start_op(const hobject_t& oid) {
    std::lock_guard l(agent_lock);
    ++agent_ops;
    // 同一对象不能同时登记两次刷回。
    ceph_assert(agent_oids.count(oid) == 0);
    // 登记对象后，后续候选检查可识别这次在途刷回。
    agent_oids.insert(oid);
  }

  // 刷回完成或取消时同时归还名额和对象标记。
  /// note finish or cancellation of an async (flush) op
  void agent_finish_op(const hobject_t& oid) {
    std::lock_guard l(agent_lock);
    // 确认仍有在途工作再扣减共享计数。
    ceph_assert(agent_ops > 0);
    --agent_ops;
    // 只有已登记的对象才能从刷回集合撤销。
    ceph_assert(agent_oids.count(oid) == 1);
    // 删除标记后该对象才可再次登记刷回。
    agent_oids.erase(oid);
    // 先解除对象占用，再通知代理重新选取工作。
    agent_cond.notify_all();
  }

  // 持锁查询对象是否正在刷回，结果只反映检查时刻。
  /// check if we are operating on an object
  bool agent_is_active_oid(const hobject_t& oid) {
    std::lock_guard l(agent_lock);
    return agent_oids.count(oid);
  }

  // 与完成回调互斥，读取刷回和驱逐的总占用。
  /// get count of active agent ops
  int agent_get_num_ops() {
    std::lock_guard l(agent_lock);
    return agent_ops;
  }

  // PG 进入高强度刷回模式时在代理锁内增加计数。
  void agent_inc_high_count() {
    std::lock_guard l(agent_lock);
    flush_mode_high_count ++;
  }

  // PG 离开该模式时减计数，归零后恢复低档额度。
  void agent_dec_high_count() {
    std::lock_guard l(agent_lock);
    flush_mode_high_count --;
  }

private:
  // 用千分刻度保存准入阈值，初值允许全部随机样本通过。
  /// throttle promotion attempts
  std::atomic<unsigned int> promote_probability_millis{1000}; ///< probability thousands. one word.
  // 分开累计尝试与完成量，供下一轮调整准入比例。
  PromoteCounter promote_counter;
  // 上次校准时间用于计算采样间隔。
  utime_t last_recalibrate;
  // 对象数和字节数分别限流，零表示不检查对应上限。
  unsigned long promote_max_objects, promote_max_bytes;

public:
  // 返回真表示放弃本次提升，热路径无需获取代理锁。
  bool promote_throttle() {
    // NOTE: lockless!  we rely on the probability being a single word.
    // 被限流的尝试也计入需求统计。
    promote_counter.attempt();
    // 随机值严格大于阈值才拒绝，阈值为零时样本零仍可通过。
    if ((unsigned)rand() % 1000 > promote_probability_millis)
      return true;  // yes throttle (no promote)
    // 已完成对象数超过非零上限才拒绝，等于上限仍可继续。
    if (promote_max_objects &&
	promote_counter.objects > promote_max_objects)
      return true;  // yes throttle
    // 字节限额独立检查，不预扣本次待提升的数据量。
    if (promote_max_bytes &&
	promote_counter.bytes > promote_max_bytes)
      return true;  // yes throttle
    // 通过所有限制后才允许尝试将对象提升到缓存层。
    return false;   //  no throttle (promote)
  }
  // 完成时按实际字节数记账，区别于入口的尝试次数。
  void promote_finish(uint64_t bytes) {
    promote_counter.finish(bytes);
  }
  // 根据采样期间的提升负载调整后续准入阈值。
  void promote_throttle_recalibrate();
  // 返回 Objecter 完成线程数，供回调选择分片。
  unsigned get_num_shards() const {
    return m_objecter_finishers;
  }
  // 调用方提供有效下标，返回的执行器仍归服务持有。
  Finisher* get_objecter_finisher(int shard) {
    return objecter_finishers[shard].get();
  }

  // -- Objecter, for tiering reads/writes from/to other OSDs --
  // 借用异步上下文池为内部对象请求提供执行环境。
  ceph::async::io_context_pool& poolctx;
  // 分层读写通过内部客户端访问其他 OSD。
  std::unique_ptr<Objecter> objecter;
  // 记录可用于分摊内部请求完成回调的线程数。
  int m_objecter_finishers;
  // 分片持有完成执行器，关闭时逐个排空再停止。
  std::vector<std::unique_ptr<Finisher>> objecter_finishers;

  // -- Watch --
  // 通知编号分配与观察者定时任务共用此锁。
  ceph::mutex watch_lock = ceph::make_mutex("OSDService::watch_lock");
  // 驱动观察者和通知的超时回调。
  SafeTimer watch_timer;
  // 锁内递增的本地通知序号。
  uint64_t next_notif_id;
  // 将当前映射版本左移 32 位，再与分配前的序号组合。
  uint64_t get_next_id(epoch_t cur_epoch) {
    std::lock_guard l(watch_lock);
    return (((uint64_t)cur_epoch) << 32) | ((uint64_t)(next_notif_id++));
  }

  // -- Recovery/Backfill Request Scheduling --
  // 恢复请求定时器的登记与停机取消在此锁下串行。
  ceph::mutex recovery_request_lock = ceph::make_mutex("OSDService::recovery_request_lock");
  // 延迟提交恢复或回填请求，避免阻塞操作线程。
  SafeTimer recovery_request_timer;

  // For async recovery sleep
  // 标记恢复调度是否需要先经过一次异步休眠。
  bool recovery_needs_sleep = true;
  // 按实时时钟记录恢复工作计划执行的时刻。
  ceph::real_clock::time_point recovery_schedule_time;

  // For recovery & scrub & snap
  // 多种后台任务共用休眠定时器，关闭与添加事件互斥。
  ceph::mutex sleep_lock = ceph::make_mutex("OSDService::sleep_lock");
  // 到期后由回调重新安排工作，工作线程无需原地等待。
  SafeTimer sleep_timer;

  // -- tids --
  // for ops i issue
  // 本机主动发起操作的事务序号，与客户端请求号分开。
  std::atomic<unsigned int> last_tid{0};
  // 原子后增返回本次领到的旧值，首次为零。
  ceph_tid_t get_tid() {
    return (ceph_tid_t)last_tid++;
  }

  // -- backfill_reservation --
  // 异步执行预留结果回调，关闭前须排空。
  Finisher reserver_finisher;
  // 限制本机发起恢复或回填所占的预留。
  AsyncReserver<spg_t, Finisher> local_reserver;
  // 单独管理对端向本机申请的并发名额。
  AsyncReserver<spg_t, Finisher> remote_reserver;

  // -- pg merge --
  // 串行化源端、目标端的就绪变化和向监视器发送的记录。
  ceph::mutex merge_lock = ceph::make_mutex("OSD::merge_lock");
  // 按源 PG 保存本轮合并所依据的版本。
  std::map<pg_t,eversion_t> ready_to_merge_source;   // pg -> version
  // 目标端还须报告最近开始和最近清洁的映射版本。
  std::map<pg_t,std::tuple<eversion_t,epoch_t,epoch_t>> ready_to_merge_target;  // pg -> (version,les,lec)
  // 源端撤销就绪时阻止继续发送肯定答复。
  std::set<pg_t> not_ready_to_merge_source;
  // 目标端未就绪时由目标反查需要报告的源 PG。
  std::map<pg_t,pg_t> not_ready_to_merge_target;
  // 按源去重已发通知，包含否定答复。
  std::set<pg_t> sent_ready_to_merge_source;

  // 登记源端版本，等待与父 PG 的就绪状态配对。
  void set_ready_to_merge_source(PG *pg,
				 eversion_t version);
  // 记录合并目标的版本和历史边界，供组合上报。
  void set_ready_to_merge_target(PG *pg,
				 eversion_t version,
				 epoch_t last_epoch_started,
				 epoch_t last_epoch_clean);
  // 标记源端已不满足合并条件。
  void set_not_ready_to_merge_source(pg_t source);
  // 记录目标与源的对应关系，以源编号报告暂不可合并。
  void set_not_ready_to_merge_target(pg_t target, pg_t source);
  // PG 状态变化后撤去此前登记的合并意向。
  void clear_ready_to_merge(PG *pg);
  // 持锁汇集并发送当前合并就绪信息。
  void send_ready_to_merge();
  // 在锁内优先处理未就绪项，再配对未被否决的源和目标。
  void _send_ready_to_merge();
  // 清空发送记录，使监视器会话重建后可以重报。
  void clear_sent_ready_to_merge();
  // 根据新映射淘汰已过期的合并发送记录。
  void prune_sent_ready_to_merge(const OSDMapRef& osdmap);

  // -- pg migrated pool --
  // 保护迁移完成报告，避免重发与映射清理交叉修改。
  ceph::mutex pg_migrated_pool_lock = ceph::make_mutex("OSDService::pg_migrated_pool_lock");
  // 以 PG 为键保留已报告的目标池，直至映射确认迁移结束或目标改变。
  /// PGs that have reported finishing their migration (pgid -> migration
  /// target) and are still listed as migrating in our osdmap
  std::map<pg_t, int64_t> pg_migrated_pool;
  // 要求目标池有值，先保存重发信息再向监视器发送。
  void send_pg_migrated_pool(std::optional<int64_t> migration_target, pg_t pgid);
  // 新监视器会话建立后按当前版本重发尚未确认的迁移。
  void send_pg_migrated_pool();
  // 池消失、迁移结束或目标改变时删除旧报告。
  void prune_pg_migrated_pool();

  // -- pg_temp --
private:
  // 将临时 acting 集合的修改、发送和重试放在同一锁下。
  ceph::mutex pg_temp_lock = ceph::make_mutex("OSDService::pg_temp_lock");
  // 一条临时映射意向同时携带副本顺序和强制请求标记。
  struct pg_temp_t {
    // 按期望的 acting 顺序保存 OSD 编号。
    std::vector<int> acting;
    // 默认按普通请求发送，强制请求可单独组批。
    bool forced = false;
  };
  // 尚待发送的最新意向，以 PG 编号去重。
  std::map<pg_t, pg_temp_t> pg_temp_wanted;
  // 已发送但可能需要向新监视器重报的意向。
  std::map<pg_t, pg_temp_t> pg_temp_pending;
  // 发送后将本批意向转入待确认记录。
  void _sent_pg_temp();
  friend std::ostream& operator<<(std::ostream&, const pg_temp_t&);
public:
  // 与已发记录相同的 acting 集合通常跳过，强制请求仍可登记。
  void queue_want_pg_temp(pg_t pgid, const std::vector<int>& want,
			  bool forced = false);
  // 同时清除待发与已发记录，避免重连后重报已撤回的意向。
  void remove_want_pg_temp(pg_t pgid);
  // 会话切换时让待确认项重新参与发送。
  void requeue_pg_temp();
  // 将积累的临时映射请求组批提交给监视器。
  void send_pg_temp();

  // 保护创建完成记录，协调创建回调与重报。
  ceph::mutex pg_created_lock = ceph::make_mutex("OSDService::pg_created_lock");
  // 保留仍可能需要重发创建通知的 PG 编号。
  std::set<pg_t> pg_created;
  // 向监视器报告指定 PG 已创建。
  void send_pg_created(pg_t pgid);
  // 根据当前映射移除无需继续报告的 PG。
  void prune_pg_created();
  // 重新发送集合内的创建完成通知。
  void send_pg_created();

  // 按 PG 分配快照裁剪并发名额。
  AsyncReserver<spg_t, Finisher> snap_reserver;
  // 在副本端限制同时接受的清理预留。
  /// keeping track of replicas being reserved for scrubbing
  AsyncReserver<spg_t, Finisher> scrub_reserver;
  // 将恢复回调包装为 PG 调度项，执行时由工作线程提供超时句柄。
  void queue_recovery_context(PG *pg,
                              GenContext<ThreadPool::TPHandle&> *c,
                              uint64_t cost,
			      int priority);
  // 将快照裁剪按估算成本交给该 PG 所属分片。
  void queue_for_snap_trim(PG *pg, uint64_t cost);
  // 为主 PG 安排清理工作，优先级由清理策略决定。
  void queue_for_scrub(PG* pg, Scrub::scrub_prio_t with_priority);

  // 休眠结束或等待后端生成主端清理映射时重新调度。
  /// Signals either (a) the end of a sleep period, or (b) a recheck of the availability
  /// of the primary map being created by the backend.
  void queue_for_scrub_resched(PG* pg, Scrub::scrub_prio_t with_priority);

  // 恢复写入数量变化后让清理状态机复查在途推送。
  /// Signals a change in the number of in-flight recovery writes
  void queue_scrub_pushes_update(PG* pg, Scrub::scrub_prio_t with_priority);

  // 待应用的更新全部生效后通知清理流程继续。
  /// Signals that all pending updates were applied
  void queue_scrub_applied_update(PG* pg, Scrub::scrub_prio_t with_priority);

  // 已选范围可清理，按该范围的成本排入工作队列。
  /// Signals that the selected chunk (objects range) is available for scrubbing
  void queue_scrub_chunk_free(PG* pg, Scrub::scrub_prio_t with_priority, uint64_t cost);

  // 用户操作占用了选中范围，通知状态机暂缓扫描。
  /// The chunk selected is blocked by user operations, and cannot be scrubbed now
  void queue_scrub_chunk_busy(PG* pg, Scrub::scrub_prio_t with_priority);

  // 阻塞范围释放后重新推动清理。
  /// The block-range that was locked and prevented the scrubbing - is freed
  void queue_scrub_unblocking(PG* pg, Scrub::scrub_prio_t with_priority);

  // 写操作结束后让清理流程复查摘要更新。
  /// Signals that all write OPs are done
  void queue_scrub_digest_update(PG* pg, Scrub::scrub_prio_t with_priority);

  // 主端收齐副本清理映射后可进入比较阶段。
  /// Signals that we (the Primary) got all waited-for scrub-maps from our replicas
  void queue_scrub_got_repl_maps(PG* pg, Scrub::scrub_prio_t with_priority);

  // 以高优先级收尾，避免下一轮请求先于本轮结束事件到达。
  /// Signals that all chunks were handled
  /// Note: always with high priority, as must be acted upon before the
  /// next scrub request arrives from the Primary (and the primary is free
  /// to send the request once the replica's map is received).
  void queue_scrub_is_finished(PG* pg);

  // 当前范围完成后为剩余范围安排下一轮。
  /// Signals that there are more chunks to handle
  void queue_scrub_next_chunk(PG* pg, Scrub::scrub_prio_t with_priority);

  // 副本任务携带本轮活动令牌、队列优先级和成本。
  void queue_for_rep_scrub(PG* pg,
			   Scrub::scrub_prio_t with_high_priority,
			   unsigned int qu_priority,
			   Scrub::act_token_t act_token,
			   uint64_t cost);

  // 副本端在恢复推送变化后重新检查清理前提。
  /// Signals a change in the number of in-flight recovery writes
  void queue_scrub_replica_pushes(PG *pg, Scrub::scrub_prio_t with_priority);

  // 保留活动令牌重新检查副本清理映射是否已生成。
  /// (not in Crimson) Queue a SchedReplica event to be sent to the replica, to
  /// trigger a re-check of the availability of the scrub map prepared by the
  /// backend.
  void queue_for_rep_scrub_resched(PG* pg,
				   Scrub::scrub_prio_t with_high_priority,
				   unsigned int qu_priority,
				   Scrub::act_token_t act_token);

  // 将删除时的映射版本和对象数交给分片安排删除工作。
  void queue_for_pg_delete(spg_t pgid, epoch_t e, int64_t num_objects);
  // 尝试结束删除，旧 PG 数用于清理相关分裂等待。
  bool try_finish_pg_delete(PG *pg, unsigned old_pg_num);

private:
  // -- pg recovery and associated throttling --
  // 在同一锁下检查剩余额度、移动候选和更新预留，避免并发超发。
  ceph::mutex recovery_lock = ceph::make_mutex("OSDService::recovery_lock");

  // 尚未取得推送额度的恢复候选，保留排队时的上下文。
  struct pg_awaiting_throttle_t {
    // 保存 PG 入队版本，执行时可识别跨区间的旧任务。
    const epoch_t epoch_queued;
    // 等待限流期间持有 PG，移出队列时释放这份引用。
    PGRef pg;
    // mClock 将单对象成本乘以本次获准推送数。
    const uint64_t cost_per_object;
    // 传给恢复调度项的优先级，与候选在等待链中的位置分开。
    const int priority;
  };
  // 这里只存尚未分配额度的候选，分配后转入分片调度器。
  std::list<pg_awaiting_throttle_t> awaiting_throttle;

  // 副本事件显式传入队列优先级和活动令牌，沿用调用方估算的成本。
  /// queue a scrub-related message for a PG
  template <class MSG_TYPE>
  void queue_scrub_event_msg(PG* pg,
			     Scrub::scrub_prio_t with_priority,
			     unsigned int qu_priority,
			     Scrub::act_token_t act_token,
			     uint64_t cost);

  // 主端事件由 PG 选择清理优先级并使用给定成本。
  /// An alternative version of queue_scrub_event_msg(), in which the queuing priority is
  /// provided by the executing scrub (i.e. taken from PgScrubber::m_flags)
  template <class MSG_TYPE>
  void queue_scrub_event_msg(PG* pg, Scrub::scrub_prio_t with_priority, uint64_t cost);
  // 没有单独估算工作量的事件使用默认清理成本。
  template <class MSG_TYPE>
  void queue_scrub_event_msg_default_cost(PG* pg, Scrub::scrub_prio_t with_priority);
  // 副本事件采用默认成本时仍须保留本轮活动令牌。
  template <class MSG_TYPE>
  void queue_scrub_event_msg_default_cost(PG* pg,
		                          Scrub::scrub_prio_t with_priority,
					  unsigned int qu_priority,
					  Scrub::act_token_t act_token);
  // 在此绝对时刻之前不发放新的恢复额度。
  utime_t defer_recovery_until;
  // 已经启动的恢复操作数，完成时逐个扣减。
  uint64_t recovery_ops_active;
  // 已分配给调度项的推送额度，尚未归还时同样占用并发上限。
  uint64_t recovery_ops_reserved;
  // 暂停只阻止新候选获准，不撤销已开始的恢复。
  bool recovery_paused;
#ifdef DEBUG_RECOVERY_OIDS
  std::map<spg_t, std::set<hobject_t> > recovery_oids;
#endif
  // 检查延迟、暂停和并发上限，可选输出剩余推送数。
  bool _recover_now(uint64_t *available_pushes);
  // 持锁逐批取队首，每批同时受空闲额度和单次启动上限约束。
  void _maybe_queue_recovery();
  // 构造携带预留数的恢复项，mClock 和加权队列采用不同成本。
  void _queue_for_recovery(pg_awaiting_throttle_t p, uint64_t reserved_pushes);
public:
  // 对象恢复真正启动时增加活动计数。
  void start_recovery_op(PG *pg, const hobject_t& soid);
  // 完成时减少活动数并尝试放行下一批，当前实现不按 dequeue 分支。
  void finish_recovery_op(PG *pg, const hobject_t& soid, bool dequeue);
  // 查看本地或远端预留器是否持有许可，不能据此推算对象数。
  bool is_recovery_active();
  // 归还调度项携带的预留，扣减后立即重查等待链。
  void release_reserved_pushes(uint64_t pushes);
  // 从调用时刻起延迟指定秒数，重复调用以新的起点计算。
  void defer_recovery(float defer_for) {
    defer_recovery_until = ceph_clock_now();
    // 将以秒计的延迟加到当前时刻，后续发放额度时比较这个期限。
    defer_recovery_until += defer_for;
  }
  // 与额度发放互斥，阻止后续候选进入分片队列。
  void pause_recovery() {
    std::lock_guard l(recovery_lock);
    recovery_paused = true;
  }
  // 在恢复锁内读取暂停开关，其他限流条件仍需另查。
  bool recovery_is_paused() {
    std::lock_guard l(recovery_lock);
    return recovery_paused;
  }
  // 恢复发放后在同一临界区重新检查积压工作。
  void unpause_recovery() {
    std::lock_guard l(recovery_lock);
    // 先清除暂停位，否则紧接着的额度检查仍会拒绝发放。
    recovery_paused = false;
    // 即使解除暂停，延迟期限和并发上限仍然有效。
    _maybe_queue_recovery();
  }
  // 主动复查等待链，适用于延迟期已过但没有完成回调的情况。
  void kick_recovery_queue() {
    std::lock_guard l(recovery_lock);
    _maybe_queue_recovery();
  }
  // 只撤销尚在限流链中的候选，已入调度器的预留另行归还。
  void clear_queued_recovery(PG *pg) {
    std::lock_guard l(recovery_lock);
    // 按实例地址移除所有匹配项，避免误删同编号的新 PG。
    awaiting_throttle.remove_if(
      [pg](decltype(awaiting_throttle)::const_reference awaiting ) {
        return awaiting.pg.get() == pg;
      });
  }

  // 按 PG 数均分本机日志预算并限制在配置范围内，无预算时取下限。
  unsigned get_target_pg_log_entries() const;

  // delayed pg activation
  // 先排入限流链，再尝试为队首分配恢复额度。
  void queue_for_recovery(
    PG *pg, uint64_t cost_per_object,
    int priority) {
    // 登记候选和首次尝试放行共用恢复锁。
    std::lock_guard l(recovery_lock);

    // 强制恢复或回填优先于原有候选，但仍受并发限制。
    if (pg->is_forced_recovery_or_backfill()) {
      // 插到链首并保存当前 PG 的映射版本。
      awaiting_throttle.emplace_front(
        pg_awaiting_throttle_t{
          pg->get_osdmap()->get_epoch(), pg, cost_per_object, priority});
    } else {
      // 普通候选追加到链尾，保留已有等待次序。
      awaiting_throttle.emplace_back(
        pg_awaiting_throttle_t{
          pg->get_osdmap()->get_epoch(), pg, cost_per_object, priority});
    }
    // 有额度时可立即转交分片，否则留待下次唤醒。
    _maybe_queue_recovery();
  }
  // 休眠回调沿用原版本和预留数，避免重复申请额度。
  void queue_recovery_after_sleep(
    PG *pg, epoch_t queued, uint64_t reserved_pushes,
    int priority) {
    std::lock_guard l(recovery_lock);
    // Send cost as 1 in pg_awaiting_throttle_t below. The cost is ignored
    // as this path is only applicable for WeightedPriorityQueue scheduler.
    // 直接构造恢复项，此路径将单位成本设为一。
    _queue_for_recovery(
      pg_awaiting_throttle_t{queued, pg, 1, priority},
      reserved_pushes);
  }

  // 为指定区间安排可读性复查，默认无需额外延迟。
  void queue_check_readable(spg_t spgid,
			    epoch_t lpr,
			    ceph::signedspan delay = ceph::signedspan::zero());

  // osd map cache (past osd maps)
  // 串行化映射缓存查找、填充和淘汰。
  ceph::mutex map_cache_lock = ceph::make_mutex("OSDService::map_cache_lock");
  // 按版本共享已解码映射，读者持有的引用可以长于缓存驻留期。
  SharedLRU<epoch_t, const OSDMap> map_cache;
  // 保留完整映射编码，供向落后对端补图。
  SimpleLRU<epoch_t, ceph::buffer::list> map_bl_cache;
  // 增量编码另存，避免同版本的两种表示互相覆盖。
  SimpleLRU<epoch_t, ceph::buffer::list> map_bl_inc_cache;

  // 尝试取得指定版本，允许调用者处理映射不可用的情况。
  OSDMapRef try_get_map(epoch_t e);
  // 仅用于调用者确信版本仍可取得的路径。
  OSDMapRef get_map(epoch_t e) {
    OSDMapRef ret(try_get_map(e));
    // 缺图违反调用前提，不能将空引用传给后续映射计算。
    ceph_assert(ret);
    return ret;
  }
  // 在缓存锁内登记已解码映射并返回共享引用。
  OSDMapRef add_map(OSDMap *o) {
    std::lock_guard l(map_cache_lock);
    return _add_map(o);
  }
  // 供已持有缓存锁的加载路径复用插入逻辑。
  OSDMapRef _add_map(OSDMap *o);

  // 将指定版本的完整编码放入缓存。
  void _add_map_bl(epoch_t e, ceph::buffer::list& bl);
  // 持锁取得完整编码，返回值区分是否成功取得。
  bool get_map_bl(epoch_t e, ceph::buffer::list& bl) {
    std::lock_guard l(map_cache_lock);
    return _get_map_bl(e, bl);
  }
  // 锁内查找完整映射，必要时从存储读取。
  bool _get_map_bl(epoch_t e, ceph::buffer::list& bl);

  // 以增量对应的目标版本缓存编码。
  void _add_map_inc_bl(epoch_t e, ceph::buffer::list& bl);
  // 请求增量编码，失败时补图方可改用完整映射。
  bool get_inc_map_bl(epoch_t e, ceph::buffer::list& bl);

  // 沿两版映射之间的 PG 数变化分别收集分裂子项和合并参与者。
  /// identify split child pgids over a osdmap interval
  void identify_splits_and_merges(
    OSDMapRef old_map,
    OSDMapRef new_map,
    spg_t pgid,
    std::set<std::pair<spg_t,epoch_t>> *new_children,
    std::set<std::pair<spg_t,epoch_t>> *merge_pgs);

  // PG 对端发生变化时请求宿主刷新心跳集合。
  void need_heartbeat_peer_update();

  // 启动预留和内部客户端的完成线程、定时器及分层代理。
  void init();
  // 映射可用后才用它启动内部 Objecter。
  void final_init();
  // 先停止代理、休眠及恢复请求定时器，阻止继续派发延迟工作。
  void start_shutdown();
  // 排空预留回调后停止其执行线程。
  void shutdown_reserver();
  // 停止定时器和内部客户端，排空完成线程后放下映射引用。
  void shutdown();
  // 快速停机路径只在此暂停单调定时器并关闭观察者定时器。
  void fast_shutdown();

  // -- stats --
  // 保护容量、修复计数和上报序号组成的统计快照。
  ceph::mutex stat_lock = ceph::make_mutex("OSDService::stat_lock");
  // 保存本机供集群消费的空间和 PG 统计。
  osd_stat_t osd_stat;
  // 同一上线版本内递增的快照序号。
  uint32_t seq = 0;

  // 将后端空间统计与告警合并到本机状态。
  void set_statfs(const struct store_statfs_t &stbuf,
    osd_alert_list_t& alerts);
  // 为本轮状态补入心跳对端和 PG 数量。
  osd_stat_t set_osd_stat(std::vector<int>& hb_peers, int num_pgs);
  // 对象修复后累计本机修复计数。
  void inc_osd_stat_repaired(void);
  // 用指定值替换累计修复数。
  void set_osd_stat_repaired(int64_t count);
  // 先输出物理使用率，再计入额外字节及待回填数据，返回调整后的使用率。
  float compute_adjusted_ratio(osd_stat_t new_stat, float *pratio, uint64_t adjust_used = 0);
  // 持锁生成带新序号的统计副本，读取本身会推进序号。
  osd_stat_t get_osd_stat() {
    std::lock_guard l(stat_lock);
    // 每生成一次统计快照就分配新的本地序号。
    ++seq;
    // 以上线版本区分不同上线周期内的本地序号。
    osd_stat.up_from = up_epoch;
    osd_stat.seq = ((uint64_t)osd_stat.up_from << 32) + seq;
    return osd_stat;
  }
  // 只读取上次生成的序号，不产生新快照。
  uint64_t get_osd_stat_seq() {
    std::lock_guard l(stat_lock);
    return osd_stat.seq;
  }
  void get_hb_pingtime(std::map<int, osd_stat_t::Interfaces> *pp)
  {
    std::lock_guard l(stat_lock);
    *pp = osd_stat.hb_pingtime;
    return;
  }

  // -- OSD Full Status --
private:
  friend TestOpsSocketHook;
  // 串行化容量状态更新与请求路径的阈值判断。
  mutable ceph::mutex full_status_lock = ceph::make_mutex("OSDService::full_status_lock");
  // 按严重程度递增，达到更高级别时也满足较低门槛。
  enum s_names { INVALID = -1, NONE, NEARFULL, BACKFILLFULL, FULL, FAILSAFE } cur_state;  // ascending
  const char *get_full_state_name(s_names s) const {
    switch (s) {
    case NONE: return "none";
    case NEARFULL: return "nearfull";
    case BACKFILLFULL: return "backfillfull";
    case FULL: return "full";
    case FAILSAFE: return "failsafe";
    default: return "???";
    }
  }
  s_names get_full_state(std::string type) const {
    if (type == "none")
      return NONE;
    else if (type == "failsafe")
      return FAILSAFE;
    else if (type == "full")
      return FULL;
    else if (type == "backfillfull")
      return BACKFILLFULL;
    else if (type == "nearfull")
      return NEARFULL;
    else
      return INVALID;
  }
  // 分别缓存调整后的使用率和物理使用率。
  double cur_ratio, physical_ratio;  ///< current utilization
  mutable int64_t injectfull = 0;
  s_names injectfull_state = NONE;
  // 取得本地防耗尽阈值，实际判定还需考虑集群写满阈值。
  float get_failsafe_full_ratio();
  bool _check_inject_full(DoutPrefixProvider *dpp, s_names type) const;
  // 判断当前状态是否已达到指定严重程度。
  bool _check_full(DoutPrefixProvider *dpp, s_names type) const;
public:
  // 依据两种使用率刷新本机空间状态。
  void check_full_status(float ratio, float pratio);
  // 物理占用用于防耗尽和接近满，调整后占用用于写满和回填限制。
  s_names recalc_full_state(float ratio, float pratio, std::string &inject);
  // 把拟增加的用量计入快照，预判是否会触及指定级别。
  bool _tentative_full(DoutPrefixProvider *dpp, s_names type, uint64_t adjust_used, osd_stat_t);
  // 检查是否应启用本地最后一道写入保护。
  bool check_failsafe_full(DoutPrefixProvider *dpp) const;
  // 检查是否已达到写满或更严重的状态。
  bool check_full(DoutPrefixProvider *dpp) const;
  // 回填前估算新增数据是否会超过回填空间限制。
  bool tentative_backfill_full(DoutPrefixProvider *dpp, uint64_t adjust_used, osd_stat_t);
  // 判断是否应阻止新增回填。
  bool check_backfill_full(DoutPrefixProvider *dpp) const;
  // 判断是否已达到接近满的告警门槛。
  bool check_nearfull(DoutPrefixProvider *dpp) const;
  // 查询本机防耗尽状态，供写入保护决策使用。
  bool is_failsafe_full() const;
  // 查询本机是否达到写满级别。
  bool is_full() const;
  // 查询本机是否达到限制回填的级别。
  bool is_backfillfull() const;
  // 查询本机是否达到空间预警级别。
  bool is_nearfull() const;
  // 比较本机状态与映射标志，决定是否需要通知监视器。
  bool need_fullness_update();  ///< osdmap state needs update
  void set_injectfull(s_names type, int64_t count);


  // -- epochs --
private:
  // protects access to boot_epoch, up_epoch, bind_epoch
  // 保护启动、上线与重新绑定三种版本，允许一次取得一致快照。
  mutable ceph::mutex epoch_lock = ceph::make_mutex("OSDService::epoch_lock");
  // 记录本进程首次被标记上线的版本。
  epoch_t boot_epoch;  // _first_ epoch we were marked up (after this process started)
  // 再次上线时更新，用于识别本轮上线周期。
  epoch_t up_epoch;    // _most_recent_ epoch we were marked up
  // 记录最近一次重新绑定地址和端口时的版本。
  epoch_t bind_epoch;  // epoch we last did a bind to new ip:ports
public:
  // 只向非空输出指针写入相应版本。
  /**
   * Retrieve the boot_, up_, and bind_ epochs the OSD has std::set. The params
   * can be NULL if you don't care about them.
   */
  void retrieve_epochs(epoch_t *_boot_epoch, epoch_t *_up_epoch,
                       epoch_t *_bind_epoch) const;
  // 在锁内只更新提供了输入指针的版本。
  /**
   * Std::set the boot, up, and bind epochs. Any NULL params will not be std::set.
   */
  void set_epochs(const epoch_t *_boot_epoch, const epoch_t *_up_epoch,
                  const epoch_t *_bind_epoch);
  // 单独读取首次上线版本，其余输出留空。
  epoch_t get_boot_epoch() const {
    epoch_t ret;
    retrieve_epochs(&ret, NULL, NULL);
    return ret;
  }
  // 单独读取最近一次上线版本。
  epoch_t get_up_epoch() const {
    epoch_t ret;
    retrieve_epochs(NULL, &ret, NULL);
    return ret;
  }
  // 单独读取最近一次网络重新绑定版本。
  epoch_t get_bind_epoch() const {
    epoch_t ret;
    retrieve_epochs(NULL, NULL, &ret);
    return ret;
  }

  // 请求宿主订阅缺少的映射版本。
  void request_osdmap_update(epoch_t e);

  // -- heartbeats --
  // 保护按对端编号扩展的心跳时间戳表。
  ceph::mutex hb_stamp_lock = ceph::make_mutex("OSDServce::hb_stamp_lock");

  // 同一对端的多个 PG 可共享心跳时间信息。
  /// osd -> heartbeat stamps
  std::vector<HeartbeatStampsRef> hb_stamps;

  // 按对端编号扩表，首次访问时创建共享时间戳对象。
  /// get or create a ref for a peer's HeartbeatStamps
  HeartbeatStampsRef get_hb_stamps(unsigned osd);


  // Timer for readable leases
  // 构造时暂停，服务初始化后才允许单调时钟回调运行。
  ceph::timer<ceph::mono_clock> mono_timer = ceph::timer<ceph::mono_clock>{ceph::construct_suspended};

  // 按 PG 和区间版本安排续租事件。
  void queue_renew_lease(epoch_t epoch, spg_t spgid);

  // -- stopping --
  // 保护停机握手中的状态切换和等待，快速分派可原子读取状态。
  ceph::mutex is_stopping_lock = ceph::make_mutex("OSDService::is_stopping_lock");
  // 收到停机确认后通知等待线程复查状态。
  ceph::condition_variable is_stopping_cond;
  // 服务停机握手独立于宿主的启动和运行状态机。
  enum {
    // 正常接收工作，尚未发起停机。
    NOT_STOPPING,
    // 已准备停机，尚未进入快速分派丢弃消息的阶段。
    PREPARING_TO_STOP,
    // 快速分派看到此状态即释放传入消息并返回。
    STOPPING };
  // 初始允许接收，跨线程查询不必持有握手锁。
  std::atomic<int> state{NOT_STOPPING};
  // 取得当前握手阶段的瞬时值。
  int get_state() const {
    return state;
  }
  // 原子替换阶段，等待者通知由握手流程负责。
  void set_state(int s) {
    state = s;
  }
  // 仅最终停机阶段返回真。
  bool is_stopping() const {
    return state == STOPPING;
  }
  // 区分等待确认与已进入停机两种状态。
  bool is_preparing_to_stop() const {
    return state == PREPARING_TO_STOP;
  }
  // 重复请求返回假，仍在线时等待确认或超时，随后进入停机阶段。
  bool prepare_to_stop();
  // 只在准备停机阶段接受确认，先进入停机状态再唤醒等待者。
  void got_stop_ack();

  // -- PG timer --
  // 为 PG 定时事件提供随服务关闭而停止的计时器。
  common::intrusive_timer pg_timer;

#ifdef PG_DEBUG_REFS
  ceph::mutex pgid_lock = ceph::make_mutex("OSDService::pgid_lock");
  std::map<spg_t, int> pgid_tracker;
  std::map<spg_t, PG*> live_pgs;
  void add_pgid(spg_t pgid, PG *pg);
  void remove_pgid(spg_t pgid, PG *pg);
  void dump_live_pgids();
#endif

  // 将共享服务绑定到宿主资源和异步上下文池。
  explicit OSDService(OSD *osd, ceph::async::io_context_pool& poolctx);
  // 活动线程和回调由显式关闭流程收尾。
  ~OSDService() = default;
};

/*

  Each PG slot includes queues for events that are processing and/or waiting
  for a PG to be materialized in the slot.

  These are the constraints:

  - client ops must remained ordered by client, regardless of std::map epoch
  - peering messages/events from peers must remain ordered by peer
  - peering messages and client ops need not be ordered relative to each other

  - some peering events can create a pg (e.g., notify)
  - the query peering event can proceed when a PG doesn't exist

  Implementation notes:

  - everybody waits for split.  If the OSD has the parent PG it will instantiate
    the PGSlot early and mark it waiting_for_split.  Everything will wait until
    the parent is able to commit the split operation and the child PG's are
    materialized in the child slots.

  - every event has an epoch property and will wait for the OSDShard to catch
    up to that epoch.  For example, if we get a peering event from a future
    epoch, the event will wait in the slot until the local OSD has caught up.
    (We should be judicious in specifying the required epoch [by, e.g., setting
    it to the same_interval_since epoch] so that we don't wait for epochs that
    don't affect the given PG.)

  - we maintain two separate wait lists, *waiting* and *waiting_peering*. The
    OpSchedulerItem has an is_peering() bool to determine which we use.  Waiting
    peering events are queued up by epoch required.

  - when we wake a PG slot (e.g., we finished split, or got a newer osdmap, or
    materialized the PG), we wake *all* waiting items.  (This could be optimized,
    probably, but we don't bother.)  We always requeue peering items ahead of
    client ops.

  - some peering events are marked !peering_requires_pg (PGQuery).  if we do
    not have a PG these are processed immediately (under the shard lock).

  - we do not have a PG present, we check if the slot maps to the current host.
    if so, we either queue the item and wait for the PG to materialize, or
    (if the event is a pg creating event like PGNotify), we materialize the PG.

  - when we advance the osdmap on the OSDShard, we scan pg slots and
    discard any slots with no pg (and not waiting_for_split) that no
    longer std::map to the current host.

  */

// 每个分片内按 spg_t 建槽，PG 尚未实例化时也能保留有序等待项。
struct OSDShardPGSlot {
  // 各队列移动同一种调度项，保留其请求引用与预留额度。
  using OpSchedulerItem = ceph::osd::scheduler::OpSchedulerItem;
  // 空引用表示此槽尚无可锁定的 PG，仍可能正等待分裂。
  PGRef pg;                      ///< pg reference
  // 工作线程先按出队顺序追加，取得 PG 锁并复查后取队首。
  std::deque<OpSchedulerItem> to_process; ///< order items for this slot
  // 统计放开分片锁去取 PG 锁的线程，清理空槽时必须等它归零。
  int num_running = 0;          ///< _process threads doing pg lookup/lock

  // 空槽仍归本机就继续等 PG，否则只从队首丢弃版本已被新图覆盖的项。
  std::deque<OpSchedulerItem> waiting;   ///< waiting for pg (or map + pg)

  // 按所需版本分组，最早一组可运行时触发整槽重排，后续项仍须复查。
  /// waiting for map (peering evt)
  std::map<epoch_t,std::deque<OpSchedulerItem>> waiting_peering;

  // 整槽重排后递增，取锁期间序号变化的线程退出以免重复执行。
  /// incremented by wake_pg_waiters; indicates racing _process threads
  /// should bail out (their op has been requeued)
  uint64_t requeue_seq = 0;

  // 每个待兑现的分裂版本都会阻止空槽提前处理工作。
  /// waiting for split child to materialize in these epoch(s)
  std::set<epoch_t> waiting_for_split;

  // 记录已挂接 PG 的推进位置，可能落后于分片所见映射。
  epoch_t epoch = 0;
  // 同一槽通过侵入式挂钩加入按版本排序的索引。
  boost::intrusive::set_member_hook<> pg_epoch_item;

  // 非零时标记应完成合并的版本，分片尚未追上时跳过该槽。
  /// waiting for a merge (source or target) by this epoch
  epoch_t waiting_for_merge_epoch = 0;
};

// 一个操作分片共享调度器和 PG 槽表，可由多个工作线程并发消费。
struct OSDShard {
  // 排序键散列得到的本地分片下标，区别于纠删码分片号。
  const unsigned shard_id;
  // 提供分片调度器所用配置和进程上下文。
  CephContext *cct;
  // 回到宿主创建 PG、提交事件或归还恢复额度。
  OSD *osd;

  // 区分同一 OSD 内不同分片的名称。
  std::string shard_name;

  // 为各分片的等待锁保存独立名称。
  std::string sdata_wait_lock_name;
  // 协调入队通知与工作线程入睡，等待时无需占住槽表锁。
  ceph::mutex sdata_wait_lock;
  // 调度器出现工作或线程池要求返回时在此唤醒。
  ceph::condition_variable sdata_cond;
  // 仅统计等待调度到期的线程，非空队列再入队时据此决定是否通知。
  int waiting_threads = 0;

  // 未持分片锁的读者用此锁取图，换图方在分片锁内再取此锁。
  ceph::mutex osdmap_lock;  ///< protect shard_osdmap updates vs users w/o shard_lock
  // 分片已消费的映射决定空槽归属和对等事件是否可运行。
  OSDMapRef shard_osdmap;

  // 在短临界区内复制映射引用，返回后无需继续持锁。
  OSDMapRef get_osdmap() {
    std::lock_guard l(osdmap_lock);
    return shard_osdmap;
  }

  // 单独标识保护分片调度和槽表的锁。
  std::string shard_lock_name;
  // 工作线程等待 PG 锁前释放此锁，回来后须重查槽、序号和 PG 身份。
  ceph::mutex shard_lock;   ///< protects remaining members below

  // 槽由散列表独占，跨解锁区间不能只凭旧槽地址继续取项。
  /// map of slots for each spg_t.  maintains ordering of items dequeued
  /// from scheduler while _process thread drops shard lock to acquire the
  /// pg lock.  stale slots are removed by consume_map.
  std::unordered_map<spg_t,std::unique_ptr<OSDShardPGSlot>> pg_slots;

  // 用槽中记录的 PG 版本排序，使最落后的 PG 位于开头。
  struct pg_slot_compare_by_epoch {
    // 版本相同的不同槽可在多重集合中并存。
    bool operator()(const OSDShardPGSlot& l, const OSDShardPGSlot& r) const {
      return l.epoch < r.epoch;
    }
  };

  // 复用槽内挂钩维护第二套索引，改变排序键时要重新插入。
  /// maintain an ordering of pg slots by pg epoch
  boost::intrusive::multiset<
    OSDShardPGSlot,
    boost::intrusive::member_hook<
      OSDShardPGSlot,
      boost::intrusive::set_member_hook<>,
      &OSDShardPGSlot::pg_epoch_item>,
    boost::intrusive::compare<pg_slot_compare_by_epoch>> pg_slots_by_epoch;
  // 统计等待所有已登记 PG 追上指定版本的线程。
  int waiting_for_min_pg_epoch = 0;
  // 最小版本可能推进时通知等待者重新检查索引首项。
  ceph::condition_variable min_pg_epoch_cond;

  // 每个分片独立选择下一个调度项，槽内顺序还需另行维护。
  /// priority queue
  ceph::osd::scheduler::OpSchedulerRef scheduler;

  // 线程池要求中断空闲等待时置位，由等待锁保护。
  bool stop_waiting = false;

  // 承接提交回调，仅分片指定的工作线程负责提取。
  ContextQueue context_queue;

  //This is an extent cache for the erasure coding. Specifically, this acts as
  //a least-recently-used cache invalidator, allowing for cache shards to last
  //longer than the most recent IO in each object.
  // 纠删码区间缓存按操作分片共享最近使用顺序。
  ECExtentCache::LRU ec_extent_cache_lru;

  // 持分片锁关联实例并把槽纳入版本索引。
  void _attach_pg(OSDShardPGSlot *slot, PG *pg);
  // 解除 PG 与槽的关联，同时撤出版本索引。
  void _detach_pg(OSDShardPGSlot *slot);

  // 调整槽的版本排序位置并按需通知等待线程。
  void update_pg_epoch(OSDShardPGSlot *slot, epoch_t epoch);
  // 返回分片内最小 PG 版本，索引为空时返回零。
  epoch_t get_min_pg_epoch();
  // 等待时放开分片锁，索引为空或最小版本达到目标即通过。
  void wait_min_pg_epoch(epoch_t need);

  // 遍历各槽只取对等等待队列的最大版本，无此类等待时为零。
  /// return newest epoch we are waiting for
  epoch_t get_max_waiting_epoch();

  // 跳过仍待分裂或未到合并版本的槽，按新图复查其余槽并累计应归还的推送额度。
  /// push osdmap into shard
  void consume_map(
    const OSDMapRef& osdmap,
    unsigned *pushes_to_free);

  // 依次逆序前插待执行项、普通等待项和对等事件，清空原队列后递增重排序号。
  int _wake_pg_slot(spg_t pgid, OSDShardPGSlot *slot);

  // 以分片现有进度为起点收集到目标版本间的分裂和合并。
  void identify_splits_and_merges(
    const OSDMapRef& as_of_osdmap,
    std::set<std::pair<spg_t,epoch_t>> *split_children,
    std::set<std::pair<spg_t,epoch_t>> *merge_pgs);
  // 持锁为本分片的子 PG 预建等待槽，移出已接管的条目。
  void _prime_splits(std::set<std::pair<spg_t,epoch_t>> *pgids);
  // 协调映射推进与子槽登记，避免子 PG 就位前丢弃请求。
  void prime_splits(const OSDMapRef& as_of_osdmap,
		    std::set<std::pair<spg_t,epoch_t>> *pgids);
  // 为合并双方记录版本，缺少实例且无需先等分裂时创建空 PG 参与合并。
  void prime_merges(const OSDMapRef& as_of_osdmap,
		    std::set<std::pair<spg_t,epoch_t>> *merge_pgs);
  // 挂接子 PG 并移除对应分裂版本，最后一个版本兑现才重排等待项。
  void register_and_wake_split_child(PG *pg);
  // 父 PG 删除时解除不再会兑现的子槽等待。
  void unprime_split_children(spg_t parent, unsigned old_pg_num);
  // 返回本分片实际使用的调度策略类型。
  op_queue_type_t get_op_queue_type() const;

  // 按本地下标和队列配置建立分片，优先级分界随调度器传入。
  OSDShard(
    int id,
    CephContext *cct,
    OSD *osd,
    op_queue_type_t osd_op_queue,
    unsigned osd_op_queue_cut_off);
};

struct OSDBenchTest {
  CephContext *cct;
  ObjectStore *store;
  ObjectStore::CollectionHandle ch;

  // Input parameters
  int64_t count;
  int64_t bsize;
  int64_t osize;
  int64_t onum;

  // Test metrics
  double prefill_time;
  double elapsed;
  double bandwidth;
  double iops;
  std::ostringstream errmsg;

  // Transaction to clean-up test objects
  ObjectStore::Transaction cleanupt;

  /**
   * run_test()
   *
   * Run a bench test based on the set parameters.
   *  - Test sequential writes to objects (from offset 0) if
   *    only 'count' and 'bsize' are specified.
   *  - Test random writes to objects if all input parameters
   *    are specified.
   *
   * @return 0 on success. -ENOENT, -EINVAL or -EIO otherwise.
   *
   */
  int run_test();

  /**
   * precheck()
   *
   * Performs multiple pre-checks for proper test execution.
   * Note: Sets an error message in case of any failure which
   *       can be accessed using get_errstr().
   *
   * @return 0 on success. -ENOENT or -EINVAL otherwise.
   */
  int precheck();

  /**
   * prefill_objects()
   *
   * Prefill objects for the write test only if
   * 'osize' and 'onum' are specified.
   */
  void prefill_objects();

  /**
   * perform_write_test()
   *
   * Performs one of the following write tests based on the set
   * parameters:
   *  - write to a new object from offset 0, or,
   *  - write to an already prefilled random object
   *    (from a random offset).
   */
  void perform_write_test();

  /**
   * wait_for_flush_commit()
   *
   * Waits until all the writes to the ObjectStore are flushed
   * and committed.
   */
  void wait_for_flush_commit();

  /**
   * cleanup()
   *
   * Removes all the objects that were created during the write test
   * as part of a single transaction.
   */
  void cleanup();

  /**
   * flush_store_cache()
   *
   * Flushes the ObjectStore cache.
   * Called before starting an ObjectStore transaction.
   *
   * @return 0 on successful flush.
   */
  int flush_store_cache() {
    return store->flush_cache();
  }

  /**
   * get_elapsed_time()
   *
   * Returns the time taken for the write test
   * (including flush & commit).
   *
   * @return double indicating time taken for the test
   */
  double get_elapsed_time() {
    return elapsed;
  }

  /**
   * get_prefill_time()
   *
   * Returns the time taken to prefill objects for the test
   * (including flush & commit).
   *
   * @return double indicating time taken for the prefill
   */
  double get_prefill_time() {
    return prefill_time;
  }

  /**
   * get_bandwidth_rate()
   *
   * Returns the bandwidth rate calculated during the test.
   * @see run_test() implementation
   *
   * @return double indicating bandwidth measured during the test
   */
  double get_bandwidth_rate() {
    return bandwidth;
  }

  /**
   * get_iops_rate()
   *
   * Returns the iops rate calculated during the test.
   * @see run_test() implementation
   *
   * @return double indicating the iops measured during the test
   */
  double get_iops_rate() {
    return iops;
  }

  /**
   * get_errstr()
   *
   * Returns the error message (if any) encountered at any stage during
   * the course of the test.
   *
   * @return string indicating error(if any) during the test. Empty otherwise.
   */
  std::string get_errstr() {
    return errmsg.str();
  }

  OSDBenchTest(
    CephContext *cct,
    ObjectStore *store,
    ObjectStore::CollectionHandle& ch,
    int64_t count,
    int64_t bsize,
    int64_t osize,
    int64_t onum);
};

// 宿主接收消息并观察配置变化，按 PG 将操作分派到本地分片。
class OSD : public Dispatcher,
	    public md_config_obs_t {
  // 客户端操作、对等事件及后台工作通过统一调度项进入线程池。
  using OpSchedulerItem = ceph::osd::scheduler::OpSchedulerItem;

  /** OSD **/
  // global lock
  // 串行化宿主状态切换、映射消费和需要全局视图的周期任务。
  ceph::mutex osd_lock = ceph::make_mutex("OSD::osd_lock");
  // 回调在宿主锁下运行，适合与启动及停机互斥的工作。
  SafeTimer tick_timer;    // safe timer (osd_lock)

  // Tick timer for those stuff that do not need osd_lock
  // 独立保护无需宿主锁的定时器，避免周期任务争用全局锁。
  ceph::mutex tick_timer_lock = ceph::make_mutex("OSD::tick_timer_lock");
  // 裁剪队列汇总和清理调度共用这条定时执行路径。
  SafeTimer tick_timer_without_osd_lock;
  // 按周期回调次数倒计时，归零时重新统计快照裁剪积压。
  uint_fast16_t trim_queue_length_countdown = 0;
  // 保存客户端使用的 GSS 密钥表文件路径。
  std::string gss_ktfile_client{};

public:
  // config observer bits
  // 列出需动态响应的配置键，供配置系统注册观察者。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 根据本轮变化的键更新对应运行参数。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override;
  // 配置变化后刷新日志通道的输出设置。
  void update_log_config();
  // 检查影响 OSD 运行的配置组合。
  void check_config();

protected:

  // 常规周期任务以一秒为基准间隔。
  const double OSD_TICK_INTERVAL = { 1.0 };
  // 在基准秒数上下随机浮动百分之五，避免清理调度反复同步冲突。
  double get_tick_interval() const;

  // OSD 间的对等、复制与恢复流量使用集群侧消息器。
  Messenger   *cluster_messenger;
  // 面向客户端接收操作并发送回复。
  Messenger   *client_messenger;
  // 内部 Objecter 使用自身的消息器发起对象请求。
  Messenger   *objecter_messenger;
  // 映射订阅与状态上报经监视器客户端交付。
  MonClient   *monc; // check the "monc helpers" list before accessing directly
  // 与管理器保持会话并交换运行状态。
  MgrClient   mgrc;
  // 宿主持有操作路径计数器，服务层引用此指针。
  PerfCounters      *logger;
  // 单独累计各 PG 恢复状态耗时。
  PerfCounters      *recoverystate_perf;
  // 宿主独占存储后端，服务和 PG 借用它操作集合。
  std::unique_ptr<ObjectStore> store;
#ifdef HAVE_LIBFUSE
  FuseStore *fuse_store = nullptr;
#endif
  // 将宿主的集群日志交给监视器客户端通道。
  LogClient log_client;
  // 供宿主和服务层共用的集群日志引用。
  LogChannelRef clog;

  // 本机 OSD 编号用于在映射中判断自身角色。
  int whoami;
  // 保存数据与日志路径，供存储初始化使用。
  std::string dev_path, journal_path;

  // 缓存上次要求的最低 OSD 发行版，初次检查前未知。
  ceph_release_t last_require_osd_release{ceph_release_t::unknown};

  // 负值表示尚未选择绑定的 NUMA 节点。
  int numa_node = -1;
  // 记录 CPU 亲和性掩码的字节长度。
  size_t numa_cpu_set_size = 0;
  // 保存选定节点可用的 CPU 集合。
  cpu_set_t numa_cpu_set;

  // 未识别介质前按旋转设备选择操作分片与恢复默认值。
  bool store_is_rotational = true;
  // 日志介质参与区分混合存储和纯机械盘的后台休眠策略。
  bool journal_is_rotational = true;

  ZTracer::Endpoint trace_endpoint;
  PerfCounters* create_logger();
  PerfCounters* create_recoverystate_perf();
  // 在宿主锁下检查运行状态并续订周期回调。
  void tick();
  // 在独立定时器锁下驱动无需宿主锁的周期工作。
  void tick_without_osd_lock();
  // 普通分派路径按消息类型交给宿主处理器。
  void _dispatch(Message *m);

  // 检查当前映射要求的特性，跟踪集群版本要求的变化。
  void check_osdmap_features();

  // asok
  friend class OSDSocketHook;
  class OSDSocketHook *asok_hook;
  using PGRefOrError = std::tuple<std::optional<PGRef>, int>;
    PGRefOrError locate_asok_target(const cmdmap_t& cmdmap,
				    std::stringstream& ss, bool only_primary);
  int asok_route_to_pg(bool only_primary,
    std::string_view prefix,
    cmdmap_t cmdmap,
    Formatter *f,
    std::stringstream& ss,
    const bufferlist& inbl,
    bufferlist& outbl,
    asok_finisher on_finish);
  void asok_command(
    std::string_view prefix,
    const cmdmap_t& cmdmap,
    ceph::Formatter *f,
    const ceph::buffer::list& inbl,
    asok_finisher on_finish);

public:
  // 返回本机参与映射计算时使用的编号。
  int get_nodeid() { return whoami; }

  // 用版本号构造完整映射在元数据集合中的对象键。
  static ghobject_t get_osdmap_pobject_name(epoch_t epoch) {
    char foo[20];
    snprintf(foo, sizeof(foo), "osdmap.%d", epoch);
    return ghobject_t(hobject_t(sobject_t(object_t(foo), 0)));
  }
  // 同一版本的增量映射使用独立前缀，避免覆盖完整映射。
  static ghobject_t get_inc_osdmap_pobject_name(epoch_t epoch) {
    char foo[22];
    snprintf(foo, sizeof(foo), "inc_osdmap.%d", epoch);
    return ghobject_t(hobject_t(sobject_t(object_t(foo), 0)));
  }

  // 快照到对象的索引使用固定元数据对象名。
  static ghobject_t make_snapmapper_oid() {
    return ghobject_t(hobject_t(
      sobject_t(
	object_t("snapmapper"),
	0)));
  }
  // 已清除快照的区间记录另存，供后续核对和补齐。
  static ghobject_t make_purged_snaps_oid() {
    return ghobject_t(hobject_t(
      sobject_t(
	object_t("purged_snaps"),
	0)));
  }

  // 按池编号保存池删除前的最终信息，供旧 PG 查找。
  static ghobject_t make_final_pool_info_oid(int64_t pool) {
    return ghobject_t(
      hobject_t(
	sobject_t(
	  object_t(std::string("final_pool_") + stringify(pool)),
	  CEPH_NOSNAP)));
  }

  // 持久化各池 PG 数变化历史，重启后仍可识别分裂与合并。
  static ghobject_t make_pg_num_history_oid() {
    return ghobject_t(hobject_t(sobject_t("pg_num_history", CEPH_NOSNAP)));
  }

  // 先移除集合内对象，再清理集合本身。
  static void recursive_remove_collection(CephContext* cct,
					  ObjectStore *store,
					  spg_t pgid,
					  coll_t tmp);

  // 返回新建存储时启用的初始兼容特性集。
  /**
   * get_osd_initial_compat_set()
   *
   * Get the initial feature std::set for this OSD.  Features
   * here are automatically upgraded.
   *
   * Return value: Initial osd CompatSet
   */
  static CompatSet get_osd_initial_compat_set();

  // 返回本程序能识别的全部特性，供打开已有存储时校验。
  /**
   * get_osd_compat_set()
   *
   * Get all features supported by this OSD
   *
   * Return value: CompatSet of all supported features
   */
  static CompatSet get_osd_compat_set();

  // 由 PG 编号散列到操作分片，取该分片共享的纠删码缓存。
  /**
   * lookup_ec_extent_cache_lru()
   * @param pgid -
   * @return extent cache for LRU
   */
  ECExtentCache::LRU &lookup_ec_extent_cache_lru(spg_t pgid) const;

private:
  // 包装需要宿主锁的周期回调。
  class C_Tick;
  // 在另一条定时器上调用无需宿主锁的周期逻辑。
  class C_Tick_WithoutOSDLock;

  // -- config settings --
  // 控制允许 PG 进度落后于 OSD 映射的程度。
  float m_osd_pg_epoch_max_lag_factor;

  // -- superblock --
  // 宿主维护可写超级块，另行向服务层发布快照。
  OSDSuperblock superblock;

  // 将超级块编码加入调用者的事务，提交和完成由外层安排。
  static void write_superblock(CephContext* cct,
                               OSDSuperblock& sb,
                               ObjectStore::Transaction& t);
  // 从元数据集合恢复超级块，调用方据返回码处理读取失败。
  int read_superblock();

  // 启动时清理上次运行遗留的临时对象。
  void clear_temp_objects();

  // 保存用于核验本地存储格式的兼容特性。
  CompatSet osd_compat;

  // -- state --
public:
  // 描述守护进程所处阶段，区别于服务层的停机握手。
  typedef enum {
    // 本地初始化尚未完成。
    STATE_INITIALIZING = 1,
    // 上线前核对监视器保留的版本范围和本地进度。
    STATE_PREBOOT,
    // 已发起上线，等待映射确认本机实例。
    STATE_BOOTING,
    // 本机已进入正常服务阶段，各 PG 仍需独立完成对等协商。
    STATE_ACTIVE,
    // 停机期间工作线程可丢弃尚未执行的工作。
    STATE_STOPPING,
    // 暂缓重新上线，等待心跳健康检查通过。
    STATE_WAITING_FOR_HEALTHY
  } osd_state_t;

  static const char *get_state_name(int s) {
    switch (s) {
    case STATE_INITIALIZING: return "initializing";
    case STATE_PREBOOT: return "preboot";
    case STATE_BOOTING: return "booting";
    case STATE_ACTIVE: return "active";
    case STATE_STOPPING: return "stopping";
    case STATE_WAITING_FOR_HEALTHY: return "waiting_for_healthy";
    default: return "???";
    }
  }

private:
  // 从初始化开始，以原子值供消息线程和工作线程查询。
  std::atomic<int> state{STATE_INITIALIZING};

public:
  // 读取当前阶段，不保证后续操作期间阶段不变。
  int get_state() const {
    return state;
  }
  // 发布新阶段，相关资源的准备和清理由切换方执行。
  void set_state(int s) {
    state = s;
  }
  // 判断本地初始化是否仍在进行。
  bool is_initializing() const {
    return state == STATE_INITIALIZING;
  }
  // 监视器重连时据此决定是否重新启动上线前检查。
  bool is_preboot() const {
    return state == STATE_PREBOOT;
  }
  // 尚在等待上线确认时，重连可重发启动消息。
  bool is_booting() const {
    return state == STATE_BOOTING;
  }
  // 激活映射时用此条件控制分层代理是否可工作。
  bool is_active() const {
    return state == STATE_ACTIVE;
  }
  // 操作线程用宿主停机状态决定是否继续消费任务。
  bool is_stopping() const {
    return state == STATE_STOPPING;
  }
  // 此阶段还需检查健康对端比例才能重新上线。
  bool is_waiting_for_healthy() const {
    return state == STATE_WAITING_FOR_HEALTHY;
  }

private:

  // 多个工作线程共享分片，单个 PG 的执行仍需获取 PG 锁。
  ShardedThreadPool osd_op_tp;

  // 等待内部 Objecter 更新后读取它持有的映射版本。
  /// @return the epoch of the newest osdmap, once the Objecter has it
  epoch_t get_latest_osdmap();

  // -- sessions --
private:
  // 持会话锁按队首 min_epoch 放行，按映射修正旧格式分片，无法定位则跳过该项。
  void dispatch_session_waiting(const ceph::ref_t<Session>& session, OSDMapRef osdmap);

  // 只保护待复查会话集合，单个会话的消息链另由会话锁保护。
  ceph::mutex session_waiting_lock = ceph::make_mutex("OSD::session_waiting_lock");
  // 每个有等图请求的会话只登记一次，集合持有强引用。
  std::set<ceph::ref_t<Session>> session_waiting_for_map;

  // 调用者传入空集合以接管本轮会话，避免遍历期间一直占用集合锁。
  /// Caller assumes refs for included Sessions
  void get_sessions_waiting_for_map(std::set<ceph::ref_t<Session>> *out) {
    std::lock_guard l(session_waiting_lock);
    // 交换后新到的等待会话可独立登记到下一轮。
    out->swap(session_waiting_for_map);
  }
  // 队首仍缺映射时把会话放回待检查集合。
  void register_session_waiting_on_map(const ceph::ref_t<Session>& session) {
    std::lock_guard l(session_waiting_lock);
    // 按会话去重，后续请求留在各自的有序消息链内。
    session_waiting_for_map.insert(session);
  }
  // 队列排空或连接重置时撤销全局登记。
  void clear_session_waiting_on_map(const ceph::ref_t<Session>& session) {
    std::lock_guard l(session_waiting_lock);
    // 本轮已交换出去的引用由遍历者持有，删除全局记录不会使其失效。
    session_waiting_for_map.erase(session);
  }
  // 分片消费新图后逐个复查兼容分派路径上仍在等待的会话。
  void dispatch_sessions_waiting_on_map() {
    std::set<ceph::ref_t<Session>> sessions_to_check;
    // 先取出本轮集合并释放集合锁，再去竞争各会话的分派锁。
    get_sessions_waiting_for_map(&sessions_to_check);
    // 逐个处理并移除本地引用，未满足条件者由分派函数重新登记。
    for (auto i = sessions_to_check.begin();
	 i != sessions_to_check.end();
	 sessions_to_check.erase(i++)) {
      // 与快速收包及重置互斥，防止同一请求被重复取出或释放。
      std::lock_guard l{(*i)->session_dispatch_lock};
      // 使用宿主当前映射，从队首处理到首个最低版本尚未满足的请求。
      dispatch_session_waiting(*i, get_osdmap());
    }
  }
  // 连接与会话的相互引用断开后，撤销该会话尚未派发的工作。
  void session_handle_reset(const ceph::ref_t<Session>& session) {
    // 持会话锁贯穿注销与清空，避免并发分派重新挂回旧请求。
    std::lock_guard l(session->session_dispatch_lock);
    // 先从后续映射复查集合中移除。
    clear_session_waiting_on_map(session);

    // 解除旧连接上的退避记录，防止残留范围继续阻塞请求。
    session->clear_backoffs();

    /* Messages have connection refs, we need to clear the
     * connection->session->message->connection
     * cycles which result.
     * Bug #12338
     */
    // 逐项归还入链时额外取得的引用，使消息不再经等待链持有连接。
    session->waiting_on_map.clear_and_dispose(TrackedOp::Putter());
  }

private:
  /**
   * @defgroup monc helpers
   * @{
   * Right now we only have the one
   */

  // 从指定版本订阅一次映射，强制请求可绕过已有订阅的去重判断。
  /**
   * Ask the Monitors for a sequence of OSDMaps.
   *
   * @param epoch The epoch to start with when replying
   * @param force_request True if this request forces a new subscription to
   * the monitors; false if an outstanding request that encompasses it is
   * sufficient.
   */
  void osdmap_subscribe(version_t epoch, bool force_request);
  /** @} monc helpers */

  // 串行化订阅进度检查与更新，避免多个缺图请求重复续订。
  ceph::mutex osdmap_subscribe_lock = ceph::make_mutex("OSD::osdmap_subscribe_lock");
  // 记录已请求的最高起始版本，不能作为已收到的映射进度。
  epoch_t latest_subscribed_epoch{0};

  // -- heartbeat --
  // 每个对端分别跟踪两条链路的回复和未完成探测。
  /// information about a heartbeat peer
  struct HeartbeatInfo {
    // 以对端 OSD 编号关联映射和故障报告。
    int peer;           ///< peer
    // 保留前端网络的心跳连接。
    ConnectionRef con_front;   ///< peer connection (front)
    // 保留后端网络的心跳连接。
    ConnectionRef con_back;    ///< peer connection (back)
    // 首次发出探测的时刻，尚未收到回复时可作为时间基准。
    utime_t first_tx;   ///< time we sent our first ping request
    // 最近一次发送探测的时间戳。
    utime_t last_tx;    ///< last time we sent a ping request
    // 前端最近回复时刻，零值表示尚无回复。
    utime_t last_rx_front;  ///< last time we got a ping reply on the front side
    // 后端最近回复时刻，健康检查要求两侧都已有回复。
    utime_t last_rx_back;   ///< last time we got a ping reply on the back side
    // 记录最近一次选中该对端的映射版本，便于淘汰旧成员。
    epoch_t epoch;      ///< most recent epoch we wanted this peer
    // 一轮心跳最多跟踪前后端两路回复。
    /// number of connections we send and receive heartbeat pings/replies
    static constexpr int HEARTBEAT_MAX_CONN = 2;
    // 以发送时刻排序，值为截止时刻和仍欠的回复数。
    /// history of inflight pings, arranging by timestamp we sent
    /// send time -> deadline -> remaining replies
    std::map<utime_t, std::pair<utime_t, int>> ping_history;

    // 当前心跳延迟采样窗口的起点。
    utime_t hb_interval_start;
    // 本窗口用于求平均值的采样数。
    uint32_t hb_average_count = 0;
    // 当前采样窗口在历史向量中的位置。
    uint32_t hb_index = 0;

    // 累加后端往返微秒数以计算窗口均值。
    uint32_t hb_total_back = 0;
    // 用最大整数初始化，使首个样本即可更新后端最小值。
    uint32_t hb_min_back = UINT_MAX;
    // 保存本窗口后端最长往返时间，单位为微秒。
    uint32_t hb_max_back = 0;
    // 记录各窗口后端平均往返微秒数。
    std::vector<uint32_t> hb_back_pingtime;
    // 保存后端各窗口的最小延迟。
    std::vector<uint32_t> hb_back_min;
    // 保存后端各窗口的最大延迟。
    std::vector<uint32_t> hb_back_max;

    // 前端往返微秒数独立累计，避免和后端链路混算。
    uint32_t hb_total_front = 0;
    // 前端最短时间从最大整数开始向下更新。
    uint32_t hb_min_front = UINT_MAX;
    // 保存本窗口前端最长往返时间，单位为微秒。
    uint32_t hb_max_front = 0;
    // 按窗口保留前端平均往返微秒数。
    std::vector<uint32_t> hb_front_pingtime;
    // 前端各窗口的最小值与均值采用相同下标。
    std::vector<uint32_t> hb_front_min;
    // 前端各窗口的最大值用于保留延迟峰值。
    std::vector<uint32_t> hb_front_max;

    // 重置对端时以传入的清理界线判断探测是否过旧。
    bool is_stale(utime_t stale) const {
      // 没有在途探测就没有可据以淘汰的旧截止时间。
      if (ping_history.empty()) {
        return false;
      }
      // 只检查最早发送且仍欠回复的一轮。
      utime_t oldest_deadline = ping_history.begin()->second.first;
      // 截止时间等于清理界线也算过旧。
      return oldest_deadline <= stale;
    }

    // 以当前时刻判断是否存在已超时的探测。
    bool is_unhealthy(utime_t now) const {
      // 没有在途探测不足以判定故障，也不能证明双向健康。
      if (ping_history.empty()) {
        /// we haven't sent a ping yet or we have got all replies,
        /// in either way we are safe and healthy for now
        return false;
      }

      utime_t oldest_deadline = ping_history.begin()->second.first;
      // 只有严格越过截止时刻才判为超时。
      return now > oldest_deadline;
    }

    // 重新上线前按双链路回复和超时情况统计健康对端。
    bool is_healthy(utime_t now) const {
      // 任一侧从未收到回复，即使尚未超时也不计为健康。
      if (last_rx_front == utime_t() || last_rx_back == utime_t()) {
        // only declare to be healthy until we have received the first
        // replies from both front/back connections
        return false;
      }
      // 两侧都有历史回复后仍须排除当前超时。
      return !is_unhealthy(now);
    }

    // 清理两侧连接时保留调用方指定的例外连接。
    void clear_mark_down(Connection *except = nullptr) {
      // 后端连接存在且不在保留范围内才主动断开。
      if (con_back && con_back != except) {
	con_back->mark_down();
	// 清掉连接私有状态后放下本端引用。
	con_back->clear_priv();
	con_back.reset(nullptr);
      }
      // 前端独立判断，后端被保留不妨碍清理前端。
      if (con_front && con_front != except) {
	con_front->mark_down();
	// 先解除前端私有关系，再释放该连接。
	con_front->clear_priv();
	con_front.reset(nullptr);
      }
    }
  };

  // 串行化对端选择、探测收发记录与故障队列更新。
  ceph::mutex heartbeat_lock = ceph::make_mutex("OSD::heartbeat_lock");
  std::map<int, int> debug_heartbeat_drops_remaining;
  // 允许对端变化或停机提前唤醒心跳线程。
  ceph::condition_variable heartbeat_cond;
  // 心跳线程在锁下检查退出请求。
  bool heartbeat_stop;
  // PG 路由变化可跨线程请求重算探测集合。
  std::atomic<bool> heartbeat_need_update;
  // 每个对端编号对应一份双链路探测历史。
  std::map<int,HeartbeatInfo> heartbeat_peers;  ///< map of osd id to HeartbeatInfo
  // 限制心跳路径向监视器查询新映射的频率。
  utime_t last_mon_heartbeat;
  // 从前端网络主动发起心跳。
  Messenger *hb_front_client_messenger;
  // 从后端网络主动发起心跳。
  Messenger *hb_back_client_messenger;
  // 在前端网络接收对端的探测。
  Messenger *hb_front_server_messenger;
  // 在后端网络接收对端的探测。
  Messenger *hb_back_server_messenger;
  // 等待恢复健康时限制重新随机选择对端的频率。
  utime_t last_heartbeat_resample;   ///< last time we chose random peers in waiting-for-healthy state
  double daily_loadavg;
  // 单调时钟下的启动基准，心跳时间戳相对此点计算。
  ceph::mono_time startup_time;

  // Track ping repsonse times using vector as a circular buffer
  // MUST BE A POWER OF 2
  // 环形下标使用位掩码回绕，容量须保持为二的幂。
  const uint32_t hb_vector_size = 16;

  // 在心跳集合中建立或刷新指定对端的记录。
  void _add_heartbeat_peer(int p);
  // 移除不再需要探测的对端并清理关联状态。
  void _remove_heartbeat_peer(int p);
  // 识别被重置的心跳连接并处理对应链路。
  bool heartbeat_reset(Connection *con);
  // 需要刷新时结合 PG 对端和映射重新选取心跳对象。
  void maybe_update_heartbeat_peers();
  // 参数为真时清空全部对端，否则只移除过旧项并撤销相应故障记录。
  void reset_heartbeat_peers(bool all);
  // 读取跨线程刷新请求，供周期任务判断是否重选。
  bool heartbeat_peers_need_update() {
    return heartbeat_need_update.load();
  }
  // 置位后多次拓扑变化可合并到一次刷新中。
  void heartbeat_set_peers_need_update() {
    heartbeat_need_update.store(true);
  }
  // 清除本轮已接收的刷新请求。
  void heartbeat_clear_peers_need_update() {
    heartbeat_need_update.store(false);
  }
  // 向选中对端发送探测并记录每轮截止时间。
  void heartbeat();
  // 检查超时与恢复情况，更新需向监视器报告的故障。
  void heartbeat_check();
  // 专用线程循环驱动探测，等待期间可被主动唤醒。
  void heartbeat_entry();
  // 将 PG 对端变化传给心跳刷新流程。
  void need_heartbeat_peer_update();

  // 在等待锁下通知线程提前结束休眠。
  void heartbeat_kick() {
    std::lock_guard l(heartbeat_lock);
    // 只打断定时等待，是否需要更换对端由线程醒来后判断。
    heartbeat_cond.notify_all();
  }

  // 心跳使用独立线程，避免依赖 PG 操作队列取得执行机会。
  struct T_Heartbeat : public Thread {
    // 借用宿主访问对端列表和退出条件。
    OSD *osd;
    // 创建线程对象时绑定所属 OSD。
    explicit T_Heartbeat(OSD *o) : osd(o) {}
    // 进入宿主的探测循环，退出后结束线程。
    void *entry() override {
      osd->heartbeat_entry();
      return 0;
    }
  } heartbeat_thread;

public:
  // 前后端心跳消息共用这个消费入口。
  bool heartbeat_dispatch(Message *m);

  // 心跳消息器使用独立分派器，探测不进入 PG 调度队列。
  struct HeartbeatDispatcher : public Dispatcher {
    // 将连接回调转交给所属 OSD。
    OSD *osd;
    // 分派器与宿主共享进程上下文。
    explicit HeartbeatDispatcher(OSD *o) : Dispatcher(o->cct), osd(o) {}

    // 允许消息器继续按具体类型检查快速分派资格。
    bool ms_can_fast_dispatch_any() const override { return true; }
    // 只让普通探测和 OSD 心跳走专用快速路径。
    bool ms_can_fast_dispatch(const Message *m) const override {
      switch (m->get_type()) {
      case CEPH_MSG_PING:
      case MSG_OSD_PING:
	return true;
      // 其余类型交回消息器按常规规则选择处理者。
      default:
	return false;
      }
    }
    // 快速回调直接将消息交给心跳处理器。
    void ms_fast_dispatch(Message *m) override {
      osd->heartbeat_dispatch(m);
    }
    // 普通回调向消息器返回是否已消费该消息。
    bool ms_dispatch(Message *m) override {
      return osd->heartbeat_dispatch(m);
    }
    // 心跳连接重置时由宿主检查并更新对端记录。
    bool ms_handle_reset(Connection *con) override {
      return osd->heartbeat_reset(con);
    }
    // 远端重置通知在此不触发额外清理。
    void ms_handle_remote_reset(Connection *con) override {}
    // 拒绝连接时复用宿主对 OSD 快速失败的判断。
    bool ms_handle_refused(Connection *con) override {
      return osd->ms_handle_refused(con);
    }
    // 此回调直接通过，不在心跳分派器构造客户端操作会话。
    bool ms_handle_fast_authentication(Connection *con) override {
      return true;
    }
  } heartbeat_dispatcher;

private:
  // -- op tracking --
  // 普通快速请求经跟踪器创建，随后由等待链或调度项持有。
  OpTracker op_tracker;
  void test_ops(std::string command, std::string args, std::ostream& ss);
  friend class TestOpsSocketHook;
  TestOpsSocketHook *test_ops_hook;
  // 分裂完成回调需要进入宿主登记子 PG。
  friend struct C_FinishSplits;
  // 批量打开 PG 的回调需要访问宿主内部状态。
  friend struct C_OpenPGs;

protected:

  /*
   * The ordered op delivery chain is:
   *
   *   fast dispatch -> scheduler back
   *                    scheduler front <-> to_process back
   *                                     to_process front  -> RunVis(item)
   *                                                      <- queue_front()
   *
   * The scheduler is per-shard, and to_process is per pg_slot.  Items can be
   * pushed back up into to_process and/or scheduler while order is preserved.
   *
   * Multiple worker threads can operate on each shard.
   *
   * Under normal circumstances, num_running == to_process.size().  There are
   * two times when that is not true: (1) when waiting_for_pg == true and
   * to_process is accumulating requests that are waiting for the pg to be
   * instantiated; in that case they will all get requeued together by
   * wake_pg_waiters, and (2) when wake_pg_waiters just ran, waiting_for_pg
   * and already requeued the items.
   */
  // 普通操作项调用 dequeue_op，返回后由 PGOpItem 释放 PG 锁。
  friend class ceph::osd::scheduler::PGOpItem;
  // 对等事件可在允许空 PG 的路径调用宿主查询处理器。
  friend class ceph::osd::scheduler::PGPeeringItem;
  // 恢复项将预留数和入队版本交给 do_recovery。
  friend class ceph::osd::scheduler::PGRecovery;
  // 恢复上下文在工作线程上取得执行句柄。
  friend class ceph::osd::scheduler::PGRecoveryContext;
  // 恢复消息也调用 dequeue_op，返回后由恢复调度项释放 PG 锁。
  friend class ceph::osd::scheduler::PGRecoveryMsg;
  // 删除工作从分片线程进入 PG 删除流程。
  friend class ceph::osd::scheduler::PGDelete;

  // 将线程池的入队和取项接口连接到每个分片的调度器及 PG 槽。
  class ShardedOpWQ
    : public ShardedThreadPool::ShardedWQ<OpSchedulerItem>
  {
    // 用宿主的分片表定位调度器和等待条件。
    OSD *osd;
    // 快速停机后普通入队和前插路径都放弃接收新项。
    bool m_fast_shutdown = false;
  public:
    // 将工作超时、强制退出时限和线程池传给分片队列基类。
    ShardedOpWQ(OSD *o,
		ceph::timespan ti,
		ceph::timespan si,
		ShardedThreadPool* tp)
      : ShardedThreadPool::ShardedWQ<OpSchedulerItem>(ti, si, tp),
        osd(o) {
    }

    // 分片锁内按类型暂存，普通项追加到等待链，对等项再按版本分组。
    void _add_slot_waiter(
      spg_t token,
      OSDShardPGSlot *slot,
      OpSchedulerItem&& qi);

    // 按槽顺序取项，获取 PG 锁后须重查实例与重排序号，失效时放锁退出或重试。
    /// try to do some work
    void _process(uint32_t thread_index,
                  uint32_t shard_index,
                  ceph::heartbeat_handle_d *hb) override;

    // 停止接收入队并逐分片丢弃调度器中剩余的项。
    void stop_for_fast_shutdown();

    // 按排序键散列入片，原队列为空时唤醒全部线程，否则按需唤醒一个定时等待者。
    /// enqueue a new item
    void _enqueue(OpSchedulerItem&& item) override;

    // 若槽已有待执行项，旧项插到槽首并将槽尾移回调度器前端。
    /// requeue an old item (at the front of the line)
    void _enqueue_front(OpSchedulerItem&& item) override;

    // 线程池要求退出等待时须唤醒所有分片，包括没有操作的分片。
    void return_waiting_threads() override {
      // 逐片访问各自的等待条件，不能只通知调用线程所属分片。
      for(uint32_t i = 0; i < osd->num_shards; i++) {
	OSDShard* sdata = osd->shards[i];
	assert (NULL != sdata);
	// 与工作线程检查等待条件共用此锁，避免错过退出通知。
	std::scoped_lock l{sdata->sdata_wait_lock};
	// 先设置退出等待标记，使稍后到达的线程也不会睡下。
	sdata->stop_waiting = true;
	// 唤醒本分片全部睡眠线程重新检查工作和退出条件。
	sdata->sdata_cond.notify_all();
      }
    }

    // 取消强制返回后，各分片可以重新进入空闲等待。
    void stop_return_waiting_threads() override {
      // 逐片恢复等待许可，无需修改 PG 槽或调用调度器。
      for(uint32_t i = 0; i < osd->num_shards; i++) {
	OSDShard* sdata = osd->shards[i];
	assert (NULL != sdata);
	// 在等待锁内撤销标记，与准备休眠的工作线程互斥。
	std::scoped_lock l{sdata->sdata_wait_lock};
	sdata->stop_waiting = false;
      }
    }

    void dump(ceph::Formatter *f) {
      for(uint32_t i = 0; i < osd->num_shards; i++) {
	auto &&sdata = osd->shards[i];

	char queue_name[32] = {0};
	snprintf(queue_name, sizeof(queue_name), "%s%" PRIu32, "OSD:ShardedOpWQ:", i);
	ceph_assert(NULL != sdata);

	std::scoped_lock l{sdata->shard_lock};
	f->open_object_section(queue_name);
	sdata->scheduler->dump(*f);
	f->close_section();
      }
    }

    // 判断该线程能消费的工作是否为空，槽内挂起项不计入就绪工作。
    bool is_shard_empty(uint32_t thread_index, uint32_t shard_index) override {
      auto &&sdata = osd->shards[shard_index];
      ceph_assert(sdata);
      // 锁住分片以便与调度器取项、入队互斥。
      std::lock_guard l(sdata->shard_lock);
      // 每片仅编号最小的线程处理提交回调，避免并行完成打乱顺序。
      if (thread_index < osd->num_shards) {
	// 即使调度器已空，该线程仍须处理积累的提交回调。
	return sdata->scheduler->empty() && sdata->context_queue.empty();
      } else {
	// 其余线程只负责操作项，不因回调积压保持忙碌。
	return sdata->scheduler->empty();
      }
    }

    // 在分片锁外依次完成已取出的提交回调。
    void handle_oncommits(std::list<Context*>& oncommits) {
      // 保持本次取出的链表顺序，完成后不再访问该回调。
      for (auto p : oncommits) {
	// 以成功码触发完成逻辑，停机丢弃路径不会调用此处。
	p->complete(0);
      }
    }

    // 各分片共用调度配置，从首个分片取得 mClock 的单位成本。
    double get_cost_per_io() const {
      // 依赖分片初始化已完成且至少有一个调度器。
      auto &sdata = osd->shards[0];
      return sdata->scheduler->get_cost_per_io();
    }
  } op_shardedwq;


  // 记录排队阶段，将请求移入 PGOpItem 或 PGRecoveryMsg，附上发送版本与调度成本。
  void enqueue_op(spg_t pg, OpRequestRef&& op, epoch_t epoch);
  // 持 PG 锁向落后对端补图，跳过删除中的 PG，其余交给 do_request 复查最低版本。
  void dequeue_op(
    PGRef pg, OpRequestRef op,
    ThreadPool::TPHandle &handle);

  // 对等事件按发送版本和专用优先级进入同一分片调度器。
  void enqueue_peering_evt(
    spg_t pgid,
    PGPeeringEventRef ref);
  // 无 PG 时仅处理查询，有 PG 时先追到分片映射再驱动对等状态机。
  void dequeue_peering_evt(
    OSDShard *sdata,
    PG *pg,
    PGPeeringEventRef ref,
    ThreadPool::TPHandle& handle);

  // 把本批删除转换为指定版本的 DeleteSome 事件，交给对等状态机。
  void dequeue_delete(
    OSDShard *sdata,
    PG *pg,
    epoch_t epoch,
    ThreadPool::TPHandle& handle);

  // PG 可通过宿主内部入口重排操作和推动映射。
  friend class PG;
  // 分片维护槽时直接访问宿主的 PG 计数和服务。
  friend struct OSDShard;
  // 主日志 PG 需要访问宿主内部请求处理接口。
  friend class PrimaryLogPG;
  // 清理器可调用宿主内部的清理支持接口。
  friend class PgScrubber;


 protected:

  // 宿主当前映射通过原子共享指针访问，控制路径换图与服务层发布分别进行。
  // -- osd map --
#ifdef __cpp_lib_atomic_shared_ptr
  std::atomic<OSDMapRef> _osdmap;
#else
  OSDMapRef _osdmap;
#endif
  // 按标准库能力选择原子写入方式，整体替换宿主持有的映射。
  void set_osdmap(OSDMapRef osdmap) {
#ifdef __cpp_lib_atomic_shared_ptr
    _osdmap.store(osdmap);
#else
    std::atomic_store(&_osdmap, osdmap);
#endif
  }
  // 原子取得共享引用，即使随后换图，调用方仍可读取本次快照。
  OSDMapRef get_osdmap() const {
#ifdef __cpp_lib_atomic_shared_ptr
    return _osdmap.load();
#else
    return std::atomic_load(&_osdmap);
#endif
  }
  // 从同一次原子读取取得版本，避免判空和取版本跨越换图。
  epoch_t get_osdmap_epoch() const {
    // XXX: performance?
    auto osdmap = get_osdmap();
    // 尚无映射时用零表示未取得有效版本。
    return osdmap ? osdmap->get_epoch() : 0;
  }

  /* When handling OSDMaps pg_num_history is used to
   * track any changes to number of PGs of each pool
   * to be used later in order to identify PG splits and merges.
   * See: OSD::track_pools_and_pg_num_changes
   *      and OSDService::identify_splits_and_merges.
   */
  // 记录各池历次 PG 数变化，跨多个版本时仍能找出中间的分裂或合并。
  pool_pg_num_history_t pg_num_history;

  // 提交新映射时独占，依赖稳定映射上报状态的路径共享读取。
  ceph::shared_mutex map_lock = ceph::make_shared_mutex("OSD::map_lock");
  // 保留近期被标记下线的时刻，用来判断是否应等待健康恢复。
  std::deque<utime_t> osd_markdown_log;

  friend struct send_map_on_destruct;

  // 接收映射消息，整理完整版本及增量并通过存储事务衔接提交回调。
  void handle_osd_map(class MOSDMap *m);
  // 按新增版本顺序跟踪池变化，将历史记录写入同批事务。
  void track_pools_and_pg_num_changes(const std::map<epoch_t,OSDMapRef>& added_maps,
                                      ObjectStore::Transaction& t);
  // 对比相邻可用映射，记录池消失或 PG 数改变的版本。
  void _track_pools_and_pg_num_changes(ObjectStore::Transaction& t,
                                       const OSDMapRef& lastmap,
                                       const OSDMapRef& current_added_map,
                                       epoch_t current_added_map_epoch);
  // 映射事务完成后处理这一批版本，更新宿主视图并驱动分片消费。
  void _committed_osd_maps(epoch_t first, epoch_t last, class MOSDMap *m);
  // 结合请求边界与缓存仍引用的最老版本，按事务大小分批裁剪旧图。
  void trim_maps(epoch_t oldest);
  // 断开旧实例地址，清除心跳对端和未决故障报告。
  void note_down_osd(int osd);
  // 新实例上线时标记心跳集合需要重选。
  void note_up_osd(int osd);
  // 回调保存版本范围和原消息，完成宿主更新后释放消息引用。
  friend struct C_OnMapCommit;

  // 从元数据对象名识别映射版本，无法识别时返回空值。
  std::optional<epoch_t> get_epoch_from_osdmap_object(const ghobject_t& osdmap);
  // 清理超级块保留范围之前遗留的映射对象并返回移除数。
  /**
   * trim_stale_maps
   *
   * trim_maps had a possible (rare) leak which resulted in stale osdmaps.
   * This method will cleanup any existing osdmap from the store
   * in the range of 0 up to the superblock's oldest_map.
   * @return number of stale osdmaps which were removed.
   * See: https://tracker.ceph.com/issues/61962
   */
  int trim_stale_maps();

  // 持 PG 锁推进到目标版本，分裂合并产生的事务和消息汇入对等上下文。
  bool advance_pg(
    epoch_t advance_to,
    PG *pg,
    ThreadPool::TPHandle &handle,
    PeeringCtx &rctx);
  // 先等旧图预留退出再发布，预建分裂合并槽后推进各片并复查会话。
  void consume_map();
  // 按 NORECOVER 标记暂停或重启恢复，再刷新分层代理状态。
  void activate_map();

  // osd map cache (past osd maps)
  // 委托服务查找必须存在的历史版本，缺图会触发断言。
  OSDMapRef get_map(epoch_t e) {
    return service.get_map(e);
  }
  // 将新解码的映射纳入服务层共享缓存。
  OSDMapRef add_map(OSDMap *o) {
    return service.add_map(o);
  }
  // 取指定版本的完整编码，并将查找是否成功返回给补图方。
  bool get_map_bl(epoch_t e, ceph::buffer::list& bl) {
    return service.get_map_bl(e, bl);
  }

public:
  // -- shards --
  // 以排序键散列结果索引本机操作分片，同一 PG 的工作归入同一槽表。
  std::vector<OSDShard*> shards;
  // 分片初始化前为零，建立分片后用作散列范围。
  uint32_t num_shards = 0;

  // PG 挂接到槽时递增，单独创建等待槽不会计数。
  void inc_num_pgs() {
    ++num_pgs;
  }
  // 解除槽与实例的关联时扣减，PG 引用仍可能由其他线程持有。
  void dec_num_pgs() {
    --num_pgs;
  }
  // 读取各分片合计的挂接数量，无需逐个锁住槽表。
  int get_num_pgs() const {
    return num_pgs;
  }

protected:
  // 保护跨分片合并时等待会合的源实例，区别于服务层上报就绪的锁。
  ceph::mutex merge_lock = ceph::make_mutex("OSD::merge_lock");
  // 先按合并版本和目标分组，再以源编号去重并保留实例引用。
  /// merge epoch -> target pgid -> source pgid -> pg
  std::map<epoch_t,std::map<spg_t,std::map<spg_t,PGRef>>> merge_waiters;

  // 登记一个源 PG，已到齐的不同源数量恰好等于 need 时返回真。
  bool add_merge_waiter(OSDMapRef nextmap, spg_t target, PGRef source,
			unsigned need);

  // -- placement groups --
  // 各分片独立增减总数，创建限额和日志预算都读取此值。
  std::atomic<size_t> num_pgs = {0};

  // 保护因本机 PG 数达到上限而暂缓的两类创建记录。
  std::mutex pending_creates_lock;
  // 同时记住 PG 分片和当时本机是否为主，供恢复创建时选择路径。
  using create_from_osd_t = std::pair<spg_t, bool /* is primary*/>;
  // 按编号和角色去重来自其他 OSD 的创建意向，换图时剔除错投项。
  std::set<create_from_osd_t> pending_creates_from_osd;
  // 监视器来源只累计暂缓次数，恢复时可重新订阅创建消息。
  unsigned pending_creates_from_mon = 0;

  // 汇集各 PG 恢复过程的统计，服务层通过引用共享。
  PGRecoveryStats pg_recovery_stats;

  // 在所属分片锁内查槽并取得引用，未挂接时返回空，成功也尚未锁 PG。
  PGRef _lookup_pg(spg_t pgid);
  // 取 PG 锁后再检查是否已删除，若已删除则解锁并返回空。
  PGRef _lookup_lock_pg(spg_t pgid);
  // 将恢复出的 PG 登记到其散列分片的槽及版本索引。
  void register_pg(PGRef pg);
  // 槽缺失、未挂接或正在等待合并时失败，成功后解除子槽等待。
  bool try_finish_pg_delete(PG *pg, unsigned old_pg_num);

  // 逐片收集未删除实例，清理模式还会在持锁时将它们从槽中摘除。
  void _get_pgs(std::vector<PGRef> *v, bool clear_too=false);
  // 只收集已挂接且未删除的 PG 编号，空等待槽不参与。
  void _get_pgids(std::vector<spg_t> *v);

public:
  // 返回非空时调用者已持有 PG 锁，使用完必须解锁。
  PGRef lookup_lock_pg(spg_t pgid);

  // 汇总本机 PG 所涉及的池编号。
  std::set<int64_t> get_mapped_pools();

protected:
  // 按创建时映射构造 PG 实例，挂接槽由后续路径完成。
  PG* _make_pg(OSDMapRef createmap, spg_t pgid);

  // 达到硬上限时按创建来源暂存并返回真，调用方应推迟创建。
  bool maybe_wait_for_max_pg(const OSDMapRef& osdmap,
			     spg_t pgid, bool is_mon_create);
  // 解除创建限制后通过重新订阅或重新触发对等协商恢复创建。
  void resume_creating_pg();

  // 启动阶段从本地集合加载已有 PG 并注册到分片。
  void load_pgs();

  // 保存监视器创建消息进度，供恢复订阅选择起始版本。
  epoch_t last_pg_create_epoch;

  // 将父 PG 的数据和状态按新映射分给子项，输出新实例及事务。
  void split_pgs(
    PG *parent,
    const std::set<spg_t> &childpgids, std::set<PGRef> *out_pgs,
    OSDMapRef curmap,
    OSDMapRef nextmap,
    PeeringCtx &rctx);
  // 分裂完成后将子 PG 交给相应分片登记并唤醒等待项。
  void _finish_splits(std::set<PGRef>& pgs);

  // == monitor interaction ==
  // 串行化周期上报和监视器重连时的重发，避免重复修改待报状态。
  ceph::mutex mon_report_lock = ceph::make_mutex("OSD::mon_report_lock");
  // 记录上次上报时刻，供周期任务判断是否到期。
  utime_t last_mon_report;
  // 承接启动阶段延后执行的回调。
  Finisher boot_finisher;

  // -- boot --
  // 启动上线流程，先获取监视器保留的映射范围。
  void start_boot();
  // 监视器返回最老和最新版本后继续核对本地进度。
  void _got_mon_epochs(epoch_t oldest, epoch_t newest);
  // 根据本机状态和映射差距决定先追图还是发送上线请求。
  void _preboot(epoch_t oldest, epoch_t newest);
  // 将本机实例和当前进度发送给监视器，等待映射确认。
  void _send_boot();
  // 收集随上线请求一同提交的本机元数据。
  void _collect_metadata(std::map<std::string,std::string> *pmeta);
  // 请求监视器补齐本地缺少的已清除快照区间。
  void _get_purged_snaps();
  // 验证回复起点并限制可确认的范围，防止旧回复推进错误的进度。
  void handle_get_purged_snaps_reply(MMonGetPurgedSnapsReply *r);
  // 用左开右闭的映射区间描述尚在等待的快照清除记录。
  /// the epochs (start, last] asked of the monitor by the pending
  /// purged-snaps request(s). If several requests are pending, 'last' is
  /// the smallest requested one. Protected by osd_lock.
  struct purged_snaps_request_t {
    // 已覆盖的起点版本不再重复请求。
    epoch_t start = 0;
    // 同一起点存在多个请求时按最小终点解释回复。
    epoch_t last = 0;
  };
  // 在宿主锁下保存未完成区间，空值表示没有匹配中的请求。
  std::optional<purged_snaps_request_t> purged_snaps_request;

  // 推迟重新上线并开始观察心跳健康情况。
  void start_waiting_for_healthy();
  // 先检查内部线程心跳，等待恢复时还会按条件检查健康对端比例。
  bool _is_healthy();

  // 容量标志与映射不符时上报当前最高等级或清除旧标志。
  void send_full_update();

  // 版本查询回调可将监视器进度交回启动流程。
  friend struct CB_OSD_GetVersion;

  // -- alive --
  // 记录 PG 希望监视器确认本机持续在线到哪个版本。
  epoch_t up_thru_wanted;

  // 汇合多个 PG 对上线进度的要求，避免重复上报较低目标。
  void queue_want_up_thru(epoch_t want);
  // 将所需的在线进度通过存活消息报告给监视器。
  void send_alive();

  // -- full map requests --
  // 保存未收齐的完整映射闭区间，起点为零表示当前无请求。
  epoch_t requested_full_first, requested_full_last;

  // 已覆盖的区间无需再发，扩展范围时只请求新增尾段。
  void request_full_map(epoch_t first, epoch_t last);
  // 监视器重连且仍有缺图时，重新请求尚未覆盖的完整区间。
  void rerequest_full_maps() {
    // 在清零前保留原起止版本，供新会话沿用。
    epoch_t first = requested_full_first;
    epoch_t last = requested_full_last;
    // 先撤销旧请求的去重记录，否则相同范围会被当成重复请求。
    requested_full_first = 0;
    requested_full_last = 0;
    // 重新走首次申请路径，登记范围并发送完整映射请求。
    request_full_map(first, last);
  }
  // 忽略早于起点的回复，覆盖终点时清空请求，否则前移起点。
  void got_full_map(epoch_t e);

  // -- failures --
  // 按可疑对端记录故障时间，供发送时计算失联时长。
  std::map<int,utime_t> failure_queue;
  // 已报告的故障还保存对端地址，撤销时需指向同一实例。
  std::map<int,std::pair<utime_t,entity_addrvec_t> > failure_pending;

  // 监视器会话变化后将未决故障放回待发送队列。
  void requeue_failures();
  // 持映射锁和上报锁再取心跳锁，按失联秒数报告故障并保留实例地址。
  void send_failures();
  // 探测恢复时按地址向监视器撤销此前的故障判断。
  void send_still_alive(epoch_t epoch, int osd, const entity_addrvec_t &addrs);
  // 撤回尚在等待处理的故障报告。
  void cancel_pending_failures();

  // 以粗粒度单调时钟限制信标发送频率。
  ceph::coarse_mono_clock::time_point last_sent_beacon;
  // 将最小清洁版本与对应的 PG 列表作为一组更新和读取。
  ceph::mutex min_last_epoch_clean_lock = ceph::make_mutex("OSD::min_last_epoch_clean_lock");
  // 缓存最近扫描得到的最小清洁版本，供信标上报。
  epoch_t min_last_epoch_clean = 0;
  // which pgs were scanned for min_lec
  // 保存本轮最小清洁版本统计所涉及的 PG 编号。
  std::vector<pg_t> min_last_epoch_clean_pgs;
  // 向监视器报告本机存活及清洁进度，并更新发送时间。
  void send_beacon(const ceph::coarse_mono_clock::time_point& now);
  // 根据当前运行状态和时间间隔判断是否应发送信标。
  void maybe_send_beacon();

  // 向共享服务领取本机主动操作的事务编号。
  ceph_tid_t get_tid() {
    return service.get_tid();
  }

  // -- generic pg peering --
  // 本机在线且激活时向有效对端发消息，有 PG 时另行提交上下文事务。
  void dispatch_context(PeeringCtx &ctx, PG *pg, OSDMapRef curmap,
                        ThreadPool::TPHandle *handle = NULL);

  // 只有连接标识为监视器才接受受限的控制消息。
  bool require_mon_peer(const Message *m);
  // 允许监视器或管理器发起相应的调度命令。
  bool require_mon_or_mgr_peer(const Message *m);
  // 只接受连接标识为 OSD 的对等消息，校验失败由调用者释放消息。
  bool require_osd_peer(const Message *m);

  // 校验监视器来源，将创建历史和区间信息交给各 PG 的对等事件。
  void handle_fast_pg_create(MOSDPGCreate2 *m);
  // 池仍存在且连接可用时以空 PG 信息回复查询，无需先创建实例。
  void handle_pg_query_nopg(const MQuery& q);
  // 将批量通知拆为面向目标分片的对等事件。
  void handle_fast_pg_notify(MOSDPGNotify *m);
  // 这里只声明无 PG 的通知接口，快速通知的实际入口是 handle_fast_pg_notify。
  void handle_pg_notify_nopg(const MNotifyRec& q);
  // 验证 OSD 来源后按目标分片拆分信息记录并保留查询版本。
  void handle_fast_pg_info(MOSDPGInfo *m);
  // 删除请求先投递 DeleteStart，由状态机决定后续删除步骤。
  void handle_fast_pg_remove(MOSDPGRemove *m);

public:
  // used by OSDShard
  // 使用创建信息尝试实例化 PG，返回空时工作线程不能挂接或唤醒该槽。
  PGRef handle_pg_create_info(const OSDMapRef& osdmap, const PGCreateInfo *info);
protected:

  // 将强制恢复、回填或取消命令转换为逐 PG 的对等事件。
  void handle_fast_force_recovery(MOSDForceRecovery *m);

  // -- commands --
  void handle_command(class MCommand *m);


  // -- pg recovery --
  // 需要休眠时保留额度重排，否则检查区间重置并在退出时归还整批预留。
  void do_recovery(PG *pg, epoch_t epoch_queued, uint64_t pushes_reserved,
		   int priority,
		   ThreadPool::TPHandle &handle);


  // -- scrubbing --
  // 清理计划输入变化时重新安排各 PG 的清理。
  void resched_all_scrubs();

  // -- status reporting --
  MPGStats *collect_pg_stats();
  std::vector<DaemonHealthMetric> get_health_metrics();


private:
  // 允许消息器逐条检查快速分派资格。
  bool ms_can_fast_dispatch_any() const override { return true; }
  // 白名单只决定分派入口，具体消息仍可能被直接消费或等待映射。
  bool ms_can_fast_dispatch(const Message *m) const override {
    switch (m->get_type()) {
    // 普通探测在快速入口直接释放，无需创建 PG 操作项。
    case CEPH_MSG_PING:
    // 客户端操作和退避消息可进入请求跟踪路径。
    case CEPH_MSG_OSD_OP:
    case CEPH_MSG_OSD_BACKOFF:
    // 清理和强制恢复有各自的快速控制处理器。
    case MSG_OSD_SCRUB2:
    case MSG_OSD_FORCE_RECOVERY:
    case MSG_MON_COMMAND:
    // 创建、查询及对等状态消息需要保留目标 PG 和版本信息。
    case MSG_OSD_PG_CREATE2:
    case MSG_OSD_PG_QUERY:
    case MSG_OSD_PG_QUERY2:
    case MSG_OSD_PG_INFO:
    case MSG_OSD_PG_INFO2:
    case MSG_OSD_PG_NOTIFY:
    case MSG_OSD_PG_NOTIFY2:
    case MSG_OSD_PG_LOG:
    case MSG_OSD_PG_TRIM:
    case MSG_OSD_PG_REMOVE:
    // 预留协商通过对等状态机推进，不在收包线程直接发放名额。
    case MSG_OSD_BACKFILL_RESERVE:
    case MSG_OSD_RECOVERY_RESERVE:
    case MSG_OSD_POOLMIGRATION_RESERVE:
    // 复制请求及其回复也由快速入口接收。
    case MSG_OSD_REPOP:
    case MSG_OSD_REPOPREPLY:
    // 对象推拉、扫描和回填消息可按恢复工作分类调度。
    case MSG_OSD_PG_PUSH:
    case MSG_OSD_PG_PULL:
    case MSG_OSD_PG_PUSH_REPLY:
    case MSG_OSD_PG_SCAN:
    case MSG_OSD_PG_BACKFILL:
    case MSG_OSD_PG_BACKFILL_REMOVE:
    // 纠删码子读写及其回复按目标分片交付。
    case MSG_OSD_EC_WRITE:
    case MSG_OSD_EC_WRITE_REPLY:
    case MSG_OSD_EC_READ:
    case MSG_OSD_EC_READ_REPLY:
    // 副本清理涉及预留、扫描请求以及清理映射返回。
    case MSG_OSD_SCRUB_RESERVE:
    case MSG_OSD_REP_SCRUB:
    case MSG_OSD_REP_SCRUBMAP:
    // 日志缺失集更新和恢复删除的应答也允许快速分派。
    case MSG_OSD_PG_UPDATE_LOG_MISSING:
    case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
    case MSG_OSD_PG_PCT:
    case MSG_OSD_PG_RECOVERY_DELETE:
    case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    // 租约和确认消息会被转换成对等事件。
    case MSG_OSD_PG_LEASE:
    case MSG_OSD_PG_LEASE_ACK:
      // 允许直接交给快速处理器，仍须由具体分支检查来源和路由。
      return true;
    // 未列出的类型不能经此快速入口接收。
    default:
      return false;
    }
  }
  // 停机时释放消息，控制消息单独分流，需兼容旧路由的操作先持会话锁并预留映射。
  void ms_fast_dispatch(Message *m) override;
  // 停机确认在宿主锁外消费，其余普通消息持锁检查停机状态后分派。
  bool ms_dispatch(Message *m) override;
  // 监视器重连时按启动阶段重发上线请求或待确认报告，并补请求完整映射。
  void ms_handle_connect(Connection *con) override;
  // 主动连接其他 OSD 时按需建立会话，监视器和管理器连接另行处理。
  void ms_handle_fast_connect(Connection *con) override;
  // 接入连接若与主动建连竞争且缺少会话，在此补建 OSD 会话。
  void ms_handle_fast_accept(Connection *con) override;
  // 建立或复用会话并解析对端权限，编码损坏时返回失败。
  bool ms_handle_fast_authentication(Connection *con) override;
  // 先断开连接和会话的相互引用，再清退避和等图链，无会话则返回假。
  bool ms_handle_reset(Connection *con) override;
  // 此处不对远端重置另作处理。
  void ms_handle_remote_reset(Connection *con) override {}
  // 仅开启快速失败且有合适的 OSD 会话时进一步判断连接拒绝。
  bool ms_handle_refused(Connection *con) override;

 public:
  /* internal and external can point to the same messenger, they will still
   * be cleaned up properly*/
  // 接管存储后端，关联集群、客户端、心跳及内部对象访问的消息器。
  OSD(CephContext *cct_,
      std::unique_ptr<ObjectStore> store_,
      int id,
      Messenger *internal,
      Messenger *external,
      Messenger *hb_front_client,
      Messenger *hb_back_client,
      Messenger *hb_front_server,
      Messenger *hb_back_server,
      Messenger *osdc_messenger,
      MonClient *mc, const std::string &dev, const std::string &jdev,
      ceph::async::io_context_pool& poolctx);
  // 宿主析构时释放所持资源，线程停机由显式关闭流程负责。
  ~OSD() override;

  // static bits
  static int mkfs(CephContext *cct,
		  std::unique_ptr<ObjectStore> store,
		  uuid_d fsid,
		  int whoami,
		  std::string osdspec_affinity);

  static tl::expected<std::string, int>
    run_osd_bench(CephContext *cct, ObjectStore *store);

  /* remove any non-user xattrs from a std::map of them */
  // 原地筛选用户扩展属性，保留以下划线开头且还有后续字符的名称。
  void filter_xattrs(std::map<std::string, ceph::buffer::ptr>& attrs) {
    // 遍历期间可能擦除当前项，因此由各分支推进迭代器。
    for (std::map<std::string, ceph::buffer::ptr>::iterator iter = attrs.begin();
	 iter != attrs.end();
	 ) {
      // 首字符检查要求名称非空，单独一个下划线也不属于用户属性。
      if (('_' != iter->first.at(0)) || (iter->first.size() == 1))
	// 先让迭代器指向下一项，再擦除原位置。
	attrs.erase(iter++);
      // 保留的属性只需前进一步。
      else ++iter;
    }
  }

private:
  int mon_cmd_maybe_osd_create(std::string &&cmd);
  int update_crush_device_class();
  int update_crush_location();

  static int write_meta(CephContext *cct,
			ObjectStore *store,
			uuid_d& cluster_fsid, uuid_d& osd_fsid, int whoami, std::string& osdspec_affinity);

  // 校验监视器或管理器身份以及集群标识，再逐个投递清理请求。
  void handle_fast_scrub(class MOSDScrub2 *m);
  // 按集群标识和探测类型处理心跳请求或回复。
  void handle_osd_ping(class MOSDPing *m);

  // 从配置读取缓存分片数量，与操作线程池分片分别配置。
  size_t get_num_cache_shards();
  // 显式分片数优先，为零时按数据设备类型选默认值。
  int get_num_op_shards();
  // 操作线程总数等于分片数乘以每片线程数。
  int get_num_op_threads();

  // 普通恢复间隔以秒计，未统一指定时按数据和日志介质选择。
  float get_osd_recovery_sleep();
  // 降级 PG 采用专门的恢复休眠配置。
  float get_osd_recovery_sleep_degraded();
  // 返回分批删除 PG 数据之间的休眠秒数。
  float get_osd_delete_sleep();
  // 返回后台快照裁剪的休眠秒数。
  float get_osd_snap_trim_sleep();

  // 恢复限流用此上限同时约束活动数与已预留数。
  int get_recovery_max_active();
  // 按服务质量调度策略检查是否需调整 OSD 容量参数。
  void maybe_override_max_osd_capacity_for_qos();
  // 使用调度器控制速率时检查后台任务休眠选项。
  void maybe_override_sleep_options_for_qos();
  // 可按变化键筛选需重新应用的服务质量参数。
  bool maybe_override_options_for_qos(
    const std::set<std::string> *changed = nullptr);
  int run_osd_bench_test(int64_t count,
                         int64_t bsize,
                         int64_t osize,
                         int64_t onum,
                         double *elapsed,
                         std::ostream& ss);
  void mon_cmd_set_config(const std::string &key, const std::string &val);

  // -- the purged_snaps scrub --
  // It runs on its own thread: it may take hours, and must not hold up
  // tick() (and thus the OSD's re-boot after being marked down).
  // 用独立执行线程核查已清除快照，避免长时间占用周期任务线程。
  Finisher purged_snaps_scrub_finisher{
    cct, "purged_snaps_scrub", "osd_psnap_scrb"};
  // 在宿主锁下同时标记已排队和执行中的核查，防止重复提交。
  /// a scrub is queued or running. Protected by osd_lock.
  bool purged_snaps_scrub_running = false;
  // 停机线程置位后，后台扫描可跨线程观察并提前退出。
  /// set when shutting down: the running scrub stops early
  std::atomic<bool> purged_snaps_scrub_abort{false};

  // 持宿主锁尝试排队，仅成功入队时由任务完成传入的回调。
  /// queue a purged_snaps scrub, unless one is already queued or running,
  /// or the OSD is stopping. 'on_finish' (if queued) is completed when the
  /// scrub is done, with the scrub's return value. Called with osd_lock
  /// held.
  bool queue_purged_snaps_scrub(Context *on_finish = nullptr);
  // 扫描完整结束返回零，停机导致未启动或中途终止时返回负的 ESHUTDOWN。
  /// the scrub itself. Runs on purged_snaps_scrub_finisher; takes osd_lock.
  /// Returns 0 if the scrub ran to its end, or -ESHUTDOWN if the OSD is
  /// stopping: the scrub then did not start, or was cut short.
  int scrub_purged_snaps();
  // 发出中止请求后放开宿主锁等待，以便后台线程取得该锁收尾。
  /// abort the running scrub (if any), and wait for it. Called with
  /// osd_lock held (released while waiting).
  void stop_purged_snaps_scrub();

  void probe_smart(const std::string& devid, std::ostream& ss);

public:
  static int peek_meta(ObjectStore *store,
		       std::string *magic,
		       uuid_d *cluster_fsid,
		       uuid_d *osd_fsid,
		       int *whoami,
		       ceph_release_t *min_osd_release);


  // startup/shutdown
  // 初始化前检查本地存储能否由当前实例使用。
  int pre_init();
  // 打开存储并恢复映射与 PG，返回值供启动方判断能否继续。
  int init();
  void final_init();

  int enable_disable_fuse(bool stop);
  int set_numa_affinity();

  void suicide(int exitcode);
  // 协调停机握手、工作线程退出和存储收尾，调用方取得关闭结果。
  int shutdown();

  // 收到中断或终止信号时进入统一停机流程。
  void handle_signal(int signum);

  // 客户端连接已断开时无法沿原连接回复，允许丢弃该操作。
  /// check if we can throw out op from a disconnected client
  static bool op_is_discardable(const MOSDOp *m);

public:
  // 服务对象与宿主同寿命，供 PG 共享映射、调度和资源预留接口。
  OSDService service;
  // 服务层可直接使用宿主的分片队列和内部资源。
  friend class OSDService;

  // 查询实际操作队列类型，恢复路径据此选择成本计算方式。
  /// op queue type set for the OSD
  op_queue_type_t osd_op_queue_type() const;

private:
  void set_perf_queries(const ConfigPayload &config_payload);
  MetricPayload get_perf_reports();

  ceph::mutex m_perf_queries_lock = ceph::make_mutex("OSD::m_perf_queries_lock");
  std::list<OSDPerfMetricQuery> m_perf_queries;
  std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> m_perf_limits;
};


//compatibility of the executable
// 列出旧实现即使不识别也可继续读写的兼容特性。
extern const CompatSet::Feature ceph_osd_feature_compat[];
// 遇到不认识的只读兼容特性时不能继续写入。
extern const CompatSet::Feature ceph_osd_feature_ro_compat[];
// 遇到无法识别的不兼容特性时不能打开该存储格式。
extern const CompatSet::Feature ceph_osd_feature_incompat[];

#endif // CEPH_OSD_H
