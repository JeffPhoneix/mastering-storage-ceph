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

#include "Paxos.h"
#include "Monitor.h"
#include "MonMap.h"
#include "messages/MMonPaxos.h"

#include "mon/mon_types.h"
#include "common/config.h"
#include "common/debug.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "common/Timer.h"
#include "messages/PaxosServiceMessage.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

using std::string;
using std::unique_lock;

using ceph::bufferlist;
using ceph::Formatter;
using ceph::JSONFormatter;
using ceph::to_timespan;

#define dout_subsys ceph_subsys_paxos
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, mon.name, mon.rank, paxos_name, state, first_committed, last_committed)
static std::ostream& _prefix(std::ostream *_dout, Monitor &mon, const string& name,
			     int rank, const string& paxos_name, int state,
			     version_t first_committed, version_t last_committed)
{
  return *_dout << "mon." << name << "@" << rank
		<< "(" << mon.get_state_name() << ")"
		<< ".paxos(" << paxos_name << " " << Paxos::get_statename(state)
		<< " c " << first_committed << ".." << last_committed
		<< ") ";
}

// 裁剪和服务更新共用提案，用完成回调限制同时在途的裁剪批次。
class Paxos::C_Trimmed : public Context {
  // 借用发起裁剪的实例，回调由该实例的提案队列管理。
  Paxos *paxos;
public:
  // 在登记回调时绑定需要解除裁剪标记的实例。
  explicit C_Trimmed(Paxos *p) : paxos(p) { }
  // 成功、重选重试和关闭取消都要释放标记，后续再按实际边界判断。
  void finish(int r) override {
    paxos->trimming = false;
  }
};

// 通过所属的监视器访问共识日志和各服务共用的数据库。
MonitorDBStore *Paxos::get_store()
{
  return mon.store;
}

// 全量同步在收尾时重放，增量同步每收一块就重放，提交上界都由调用者写入。
void Paxos::read_and_prepare_transactions(MonitorDBStore::TransactionRef tx,
					  version_t first, version_t last)
{
  dout(10) << __func__ << " first " << first << " last " << last << dendl;
  // 首尾都要重放，按版本递增才能让后一次修改覆盖先前结果。
  for (version_t v = first; v <= last; ++v) {
    dout(30) << __func__ << " apply version " << v << dendl;
    bufferlist bl;
    // 用共识版本号取编码事务，不能拿各服务自己的版本号查这里。
    int err = get_store()->get(get_name(), v, bl);
    // 同步范围内缺版本或读到空值都无法重建状态，直接断言失败。
    ceph_assert(err == 0);
    ceph_assert(bl.length());
    // 只追加解码后的操作，循环内不单独提交中间状态。
    decode_append_transaction(tx, bl);
  }
  dout(15) << __func__ << " total versions " << (last-first) << dendl;
}

// 启动或同步写入后从数据库重载提案号和日志范围。
void Paxos::init()
{
  // load paxos variables from stable storage
  // 数值键缺失按零处理，其他读取错误会终止进程，不能当成空库重新选号。
  last_pn = get_store()->get(get_name(), "last_pn");
  // 恢复此前承诺的编号，以便拒绝较旧的提案。
  accepted_pn = get_store()->get(get_name(), "accepted_pn");
  // 分别读取已提交上界和裁剪后保留的下界，不能用最大数据键推断提交进度。
  last_committed = get_store()->get(get_name(), "last_committed");
  first_committed = get_store()->get(get_name(), "first_committed");

  dout(10) << __func__ << " last_pn: " << last_pn << " accepted_pn: "
	   << accepted_pn << " last_committed: " << last_committed
	   << " first_committed: " << first_committed << dendl;

  dout(10) << "init" << dendl;
  // 下界超过上界时停止初始化，这项检查不逐条验证日志。
  ceph_assert(is_consistent());
}

void Paxos::init_logger()
{
  PerfCountersBuilder pcb(g_ceph_context, "paxos", l_paxos_first, l_paxos_last);

  // Because monitors are so few in number, the resource cost of capturing
  // almost all their perf counters at USEFUL is trivial.
  pcb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  pcb.add_u64_counter(l_paxos_start_leader, "start_leader", "Starts in leader role");
  pcb.add_u64_counter(l_paxos_start_peon, "start_peon", "Starts in peon role");
  pcb.add_u64_counter(l_paxos_restart, "restart", "Restarts");
  pcb.add_u64_counter(l_paxos_refresh, "refresh", "Refreshes");
  pcb.add_time_avg(l_paxos_refresh_latency, "refresh_latency", "Refresh latency");
  pcb.add_u64_counter(l_paxos_begin, "begin", "Started and handled begins");
  pcb.add_u64_avg(l_paxos_begin_keys, "begin_keys", "Keys in transaction on begin");
  pcb.add_u64_avg(l_paxos_begin_bytes, "begin_bytes", "Data in transaction on begin", NULL, 0, unit_t(UNIT_BYTES));
  pcb.add_time_avg(l_paxos_begin_latency, "begin_latency", "Latency of begin operation");
  pcb.add_u64_counter(l_paxos_commit, "commit",
      "Commits", "cmt");
  pcb.add_u64_avg(l_paxos_commit_keys, "commit_keys", "Keys in transaction on commit");
  pcb.add_u64_avg(l_paxos_commit_bytes, "commit_bytes", "Data in transaction on commit", NULL, 0, unit_t(UNIT_BYTES));
  pcb.add_time_avg(l_paxos_commit_latency, "commit_latency",
      "Commit latency", "clat");
  pcb.add_u64_counter(l_paxos_collect, "collect", "Peon collects");
  pcb.add_u64_avg(l_paxos_collect_keys, "collect_keys", "Keys in transaction on peon collect");
  pcb.add_u64_avg(l_paxos_collect_bytes, "collect_bytes", "Data in transaction on peon collect", NULL, 0, unit_t(UNIT_BYTES));
  pcb.add_time_avg(l_paxos_collect_latency, "collect_latency", "Peon collect latency");
  pcb.add_u64_counter(l_paxos_collect_uncommitted, "collect_uncommitted", "Uncommitted values in started and handled collects");
  pcb.add_u64_counter(l_paxos_collect_timeout, "collect_timeout", "Collect timeouts");
  pcb.add_u64_counter(l_paxos_accept_timeout, "accept_timeout", "Accept timeouts");
  pcb.add_u64_counter(l_paxos_lease_ack_timeout, "lease_ack_timeout", "Lease acknowledgement timeouts");
  pcb.add_u64_counter(l_paxos_lease_timeout, "lease_timeout", "Lease timeouts");
  pcb.add_u64_counter(l_paxos_store_state, "store_state", "Store a shared state on disk");
  pcb.add_u64_avg(l_paxos_store_state_keys, "store_state_keys", "Keys in transaction in stored state");
  pcb.add_u64_avg(l_paxos_store_state_bytes, "store_state_bytes", "Data in transaction in stored state", NULL, 0, unit_t(UNIT_BYTES));
  pcb.add_time_avg(l_paxos_store_state_latency, "store_state_latency", "Storing state latency");
  pcb.add_u64_counter(l_paxos_share_state, "share_state", "Sharings of state");
  pcb.add_u64_avg(l_paxos_share_state_keys, "share_state_keys", "Keys in shared state");
  pcb.add_u64_avg(l_paxos_share_state_bytes, "share_state_bytes", "Data in shared state", NULL, 0, unit_t(UNIT_BYTES));
  pcb.add_u64_counter(l_paxos_new_pn, "new_pn", "New proposal number queries");
  pcb.add_time_avg(l_paxos_new_pn_latency, "new_pn_latency", "New proposal number getting latency");
  logger = pcb.create_perf_counters();
  g_ceph_context->get_perfcounters_collection()->add(logger);
}

void Paxos::dump_info(Formatter *f)
{
  f->open_object_section("paxos");
  f->dump_unsigned("first_committed", first_committed);
  f->dump_unsigned("last_committed", last_committed);
  f->dump_unsigned("last_pn", last_pn);
  f->dump_unsigned("accepted_pn", accepted_pn);
  f->close_section();
}

// ---------------------------------

// PHASE 1

// leader
// 新主节点或遇到更高承诺的主节点发起一轮状态收集。
void Paxos::collect(version_t oldpn)
{
  // we're recoverying, it seems!
  // 收集期间停止接纳新提案，只有当选的主节点能发起此轮。
  state = STATE_RECOVERING;
  ceph_assert(mon.is_leader());

  // reset the number of lasts received
  // 清掉上一轮暂选的值和编号，避免把不同轮次的候选混在一起。
  uncommitted_v = 0;
  uncommitted_pn = 0;
  uncommitted_value.clear();
  // 各成员的版本边界也要根据本轮回复重新建立。
  peer_first_committed.clear();
  peer_last_committed.clear();

  // look for uncommitted value
  // 本地可能已接受下一版却没收到提交消息，先把它纳入候选。
  if (get_store()->exists(get_name(), last_committed+1)) {
    // 分开读取候选所属版本和当时的提案号。
    version_t v = get_store()->get(get_name(), "pending_v");
    version_t pn = get_store()->get(get_name(), "pending_pn");
    // 两项都非零且版本正好接在提交点之后，才能把编号归给该值。
    if (v && pn && v == last_committed + 1) {
      uncommitted_pn = pn;
    } else {
      dout(10) << "WARNING: no pending_pn on disk, using previous accepted_pn " << accepted_pn
	       << " and crossing our fingers" << dendl;
      // 元数据缺失或不匹配时只能用旧承诺估计，不能据此确认原编号。
      uncommitted_pn = accepted_pn;
    }
    // 保存下一版及其编码事务，稍后与其他成员报告的候选比较。
    uncommitted_v = last_committed+1;

    get_store()->get(get_name(), last_committed+1, uncommitted_value);
    // 有版本键却没有内容时无法重新提议。
    ceph_assert(uncommitted_value.length());
    dout(10) << "learned uncommitted " << (last_committed+1)
	     << " pn " << uncommitted_pn
	     << " (" << uncommitted_value.length() << " bytes) from myself" 
	     << dendl;

    logger->inc(l_paxos_collect_uncommitted);
  }

  // pick new pn
  // 新编号必须越过本机承诺和触发重试的对端编号。
  accepted_pn = get_new_proposal_number(std::max(accepted_pn, oldpn));
  // 记下本轮起始提交点，本机先计入一份响应。
  accepted_pn_from = last_committed;
  num_last = 1;
  dout(10) << "collect with pn " << accepted_pn << dendl;

  // send collect
  // 向选举确定的所有其他成员询问各自的提交进度和承诺。
  for (auto p = mon.get_quorum().begin();
       p != mon.get_quorum().end();
       ++p) {
    // 本机的候选已从数据库读取，无需再发消息。
    if (*p == mon.rank) continue;

    // 用选举轮次隔离旧集群消息，用提案号区分同一轮选举内的多次收集。
    MMonPaxos *collect = new MMonPaxos(mon.get_epoch(), MMonPaxos::OP_COLLECT,
				       ceph_clock_now());
    // 附上本机日志区间，供对端判断是否还能用增量追平。
    collect->last_committed = last_committed;
    collect->first_committed = first_committed;
    collect->pn = accepted_pn;
    // 每个目标单独发送一份请求，回复由主节点的收集路径汇总。
    mon.send_mon_message(collect, *p);
  }

  // set timeout event
  // 等待时长为租约秒数乘接受超时系数，保存事件以便收齐后取消。
  collect_timeout_event = mon.timer.add_event_after(
    g_conf()->mon_accept_timeout_factor *
    g_conf()->mon_lease,
    new C_MonContext{&mon, [this](int r) {
	// 正常取消不触发重新选举。
	if (r == -ECANCELED)
	  return;
	// 到期仍未收齐时退出本轮恢复。
	collect_timeout();
    }});
}


// peon
// 从节点先更新本地承诺，再沿请求连接报告已提交日志和候选值。
void Paxos::handle_collect(MonOpRequestRef op)
{
  
  op->mark_paxos_event("handle_collect");

  auto collect = op->get_req<MMonPaxos>();
  dout(10) << "handle_collect " << *collect << dendl;

  // 入口已按选举轮次过滤，此消息只应交给从节点。
  ceph_assert(mon.is_peon()); // mon epoch filter should catch strays

  // we're recoverying, it seems!
  // 收到新收集请求后暂退回恢复态，等待主节点再次授予租约。
  state = STATE_RECOVERING;

  //update the peon recovery timeout 
  // 从本次联系起重新计时，避免旧计时器打断恢复。
  reset_lease_timeout();

  // 主节点保留的最早版本若越过本地下一版，增量日志已补不上缺口。
  if (collect->first_committed > last_committed+1) {
    dout(2) << __func__
            << " leader's lowest version is too high for our last committed"
            << " (theirs: " << collect->first_committed
            << "; ours: " << last_committed << ") -- bootstrap!" << dendl;
    op->mark_paxos_event("need to bootstrap");
    // 重新探测同步来源，放弃发送本轮回复。
    mon.bootstrap();
    return;
  }

  // reply
  // 回复沿用当前选举轮次，携带本地两端的版本边界。
  MMonPaxos *last = new MMonPaxos(mon.get_epoch(), MMonPaxos::OP_LAST,
				  ceph_clock_now());
  last->last_committed = last_committed;
  last->first_committed = first_committed;
  
  // 先保存旧承诺，缺失候选编号时不能误用刚收到的新编号。
  version_t previous_pn = accepted_pn;

  // can we accept this pn?
  // 只提高承诺，相等或更小的请求也会收到当前编号。
  if (collect->pn > accepted_pn) {
    // ok, accept it
    // 主节点设置了 pn 但未设置 pn_from，后者沿用默认零值，不能据此推断提交点。
    accepted_pn = collect->pn;
    accepted_pn_from = collect->pn_from;
    dout(10) << "accepting pn " << accepted_pn << " from " 
	     << accepted_pn_from << dendl;
  
    auto t(std::make_shared<MonitorDBStore::Transaction>());
    // 将承诺单独持久化，此时还没有接受本轮具体的值。
    t->put(get_name(), "accepted_pn", accepted_pn);

    dout(30) << __func__ << " transaction dump:\n";
    JSONFormatter f(true);
    t->dump(&f);
    f.flush(*_dout);
    *_dout << dendl;

    logger->inc(l_paxos_collect);
    logger->inc(l_paxos_collect_keys, t->get_keys());
    logger->inc(l_paxos_collect_bytes, t->get_bytes());

    auto start = ceph::coarse_mono_clock::now();
    // 同步写成功后才允许回报新承诺，底层提交失败会终止进程。
    get_store()->apply_transaction(t);
    auto end = ceph::coarse_mono_clock::now();

    logger->tinc(l_paxos_collect_latency, to_timespan(end - start));
  } else {
    // don't accept!
    dout(10) << "NOT accepting pn " << collect->pn << " from " << collect->pn_from
	     << ", we already accepted " << accepted_pn
	     << " from " << accepted_pn_from << dendl;
  }
  // 主节点依据实际承诺决定计入本轮还是换更高编号重试。
  last->pn = accepted_pn;
  last->pn_from = accepted_pn_from;

  // share whatever committed values we have
  // 主节点落后时把它缺少的已提交事务放进同一条回复。
  if (collect->last_committed < last_committed)
    share_state(last, collect->first_committed, collect->last_committed);

  // do we have an accepted but uncommitted value?
  //  (it'll be at last_committed+1)
  bufferlist bl;
  // 主节点尚未提交本地下一版时，才有必要报告该位置的候选。
  if (collect->last_committed <= last_committed &&
      get_store()->exists(get_name(), last_committed+1)) {
    // 已存在的候选必须能读出非空事务。
    get_store()->get(get_name(), last_committed+1, bl);
    ceph_assert(bl.length() > 0);
    dout(10) << " sharing our accepted but uncommitted value for " 
	     << last_committed+1 << " (" << bl.length() << " bytes)" << dendl;
    // 候选放在提交上界之外，接收方据此区分可重放记录和待决值。
    last->values[last_committed+1] = bl;

    // 查找接受这个值时写下的编号，不能直接套用当前承诺。
    version_t v = get_store()->get(get_name(), "pending_v");
    version_t pn = get_store()->get(get_name(), "pending_pn");
    // 版本和编号同时有效才采用持久化的对应关系。
    if (v && pn && v == last_committed + 1) {
      last->uncommitted_pn = pn;
    } else {
      // previously we didn't record which pn a value was accepted
      // under!  use the pn value we just had...  :(
      dout(10) << "WARNING: no pending_pn on disk, using previous accepted_pn " << previous_pn
	       << " and crossing our fingers" << dendl;
      // 无可靠记录时退回收集前的承诺，保留与旧数据的兼容路径。
      last->uncommitted_pn = previous_pn;
    }

    logger->inc(l_paxos_collect_uncommitted);
  }

  // send reply
  // 所有需持久化的承诺都已处理，沿原连接返回结果。
  collect->get_connection()->send_message(last);
}

/**
 * @note This is Okay. We share our versions between peer_last_committed and
 *	 our last_committed (inclusive), and add their bufferlists to the
 *	 message. It will be the peer's job to apply them to its store, as
 *	 these bufferlists will contain raw transactions.
 *	 This function is called by both the Peon and the Leader. The Peon will
 *	 share the state with the Leader during handle_collect(), sharing any
 *	 values the leader may be missing (i.e., the leader's last_committed is
 *	 lower than the peon's last_committed). The Leader will share the state
 *	 with the Peon during handle_last(), if the peon's last_committed is
 *	 lower than the leader's last_committed.
 */
// 把对端落后的已提交记录附到回复或补发的提交消息中。
void Paxos::share_state(MMonPaxos *m, version_t peer_first_committed,
			version_t peer_last_committed)
{
  // 只有本机提交点领先时才存在可分享的后缀。
  ceph_assert(peer_last_committed < last_committed);

  dout(10) << "share_state peer has fc " << peer_first_committed 
	   << " lc " << peer_last_committed << dendl;
  // 从对方缺失的第一版开始，对方的保留下界不参与选取起点。
  version_t v = peer_last_committed + 1;

  // include incrementals
  uint64_t bytes = 0;
  // 逐版扫描到本机提交点，已经不存在的键会被跳过。
  for ( ; v <= last_committed; v++) {
    // 只为仍可读取的版本创建消息条目。
    if (get_store()->exists(get_name(), v)) {
      get_store()->get(get_name(), v, m->values[v]);
      // 空事务无法在接收端解码。
      ceph_assert(m->values[v].length());
      dout(10) << " sharing " << v << " ("
	       << m->values[v].length() << " bytes)" << dendl;
      bytes += m->values[v].length() + 16;  // paxos_ + 10 digits = 16
    }
  }
  logger->inc(l_paxos_share_state);
  logger->inc(l_paxos_share_state_keys, m->values.size());
  logger->inc(l_paxos_share_state_bytes, bytes);

  // 显式标出提交上界，允许同一条消息另带未提交值。
  m->last_committed = last_committed;
}

/**
 * Store on disk a state that was shared with us
 *
 * Basically, we received a set of version. Or just one. It doesn't matter.
 * What matters is that we have to stash it in the store. So, we will simply
 * write every single bufferlist into their own versions on our side (i.e.,
 * onto paxos-related keys), and then we will decode those same bufferlists
 * we just wrote and apply the transactions they hold. We will also update
 * our first and last committed values to point to the new values, if need
 * be. All all this is done tightly wrapped in a transaction to ensure we
 * enjoy the atomicity guarantees given by our awesome k/v store.
 */
// 主从两端共用此路径，把新学到的已提交记录和服务变更一起写入。
bool Paxos::store_state(MMonPaxos *m)
{
  // 整批共用一个事务，空批次不会报告状态变化。
  auto t(std::make_shared<MonitorDBStore::Transaction>());
  auto start = m->values.begin();
  bool changed = false;

  // build map of values to store
  // we want to write the range [last_committed, m->last_committed] only.
  // 最小键已越过本地下一版时拒绝整批，这里没有逐项检查中间缺口。
  if (start != m->values.end() &&
      start->first > last_committed + 1) {
    // ignore everything if values start in the future.
    dout(10) << "store_state ignoring all values, they start at " << start->first
	     << " > last_committed+1" << dendl;
    return false;
  }

  // push forward the start position on the message's values iterator, up until
  // we run out of positions or we find a position matching 'last_committed'.
  // 跳过本地已提交的前缀，避免重复执行服务操作。
  while (start != m->values.end() && start->first <= last_committed) {
    ++start;
  }

  // make sure we get the right interval of values to apply by pushing forward
  // the 'end' iterator until it matches the message's 'last_committed'.
  // 用半开区间圈出新记录，排除对方提交点之后的候选。
  auto end = start;
  while (end != m->values.end() && end->first <= m->last_committed) {
    // 先推进内存上界，稍后随整批操作同步写库。
    last_committed = end->first;
    ++end;
  }

  // 只有旧记录或待决值时，不产生新的提交事务。
  if (start == end) {
    dout(10) << "store_state nothing to commit" << dendl;
  } else {
    dout(10) << "store_state [" << start->first << ".." 
	     << last_committed << "]" << dendl;
    // 提交点与本批服务操作共享一次原子写入。
    t->put(get_name(), "last_committed", last_committed);

    // we should apply the state here -- decode every single bufferlist in the
    // map and append the transactions to 't'.
    // 保留版本原文供将来同步，同时按顺序执行其中编码的变更。
    for (auto it = start; it != end; ++it) {
      // write the bufferlist as the version's value
      t->put(get_name(), it->first, it->second);
      // decode the bufferlist and append it to the transaction we will shortly
      // apply.
      // 把各服务的实际键值操作并入外层事务。
      decode_append_transaction(t, it->second);
    }

    // discard obsolete uncommitted value?
    // 新提交点已覆盖候选位置时，旧候选不再参与恢复。
    if (uncommitted_v && uncommitted_v <= last_committed) {
      dout(10) << " forgetting obsolete uncommitted value " << uncommitted_v
	       << " pn " << uncommitted_pn << dendl;
      // 同时清除位置、编号和内容，防止下一轮误用。
      uncommitted_v = 0;
      uncommitted_pn = 0;
      uncommitted_value.clear();
    }
  }
  // 仅当确有新记录时才访问写入路径。
  if (!t->empty()) {
    dout(30) << __func__ << " transaction dump:\n";
    JSONFormatter f(true);
    t->dump(&f);
    f.flush(*_dout);
    *_dout << dendl;

    logger->inc(l_paxos_store_state);
    logger->inc(l_paxos_store_state_bytes, t->get_bytes());
    logger->inc(l_paxos_store_state_keys, t->get_keys());

    auto start = ceph::coarse_mono_clock::now();
    // 同步应用整批，返回时服务键与日志上界已经一起更新。
    get_store()->apply_transaction(t);
    auto end = ceph::coarse_mono_clock::now();

    logger->tinc(l_paxos_store_state_latency, to_timespan(end-start));

    // refresh first_committed; this txn may have trimmed.
    // 重放内容可能包含裁剪，从库中重新取保留下界。
    first_committed = get_store()->get(get_name(), "first_committed");

    // 确认提交点与存储一致后通知调用方需要刷新服务。
    _sanity_check_store();
    changed = true;
  }

  return changed;
}

// 对照数据库核验内存提交点，不扫描各版本内容。
void Paxos::_sanity_check_store()
{
  version_t lc = get_store()->get(get_name(), "last_committed");
  ceph_assert(lc == last_committed);
}


// leader
// 主节点合并各从节点的回复，决定改号重试、续提旧值或恢复服务。
void Paxos::handle_last(MonOpRequestRef op)
{
  op->mark_paxos_event("handle_last");
  auto last = op->get_req<MMonPaxos>();
  bool need_refresh = false;
  // 以发送者的监视器编号索引对端进度。
  int from = last->get_source().num();

  dout(10) << "handle_last " << *last << dendl;

  // 失去主节点身份后不能再用迟到回复驱动恢复。
  if (!mon.is_leader()) {
    dout(10) << "not leader, dropping" << dendl;
    return;
  }

  // note peer's first_ and last_committed, in case we learn a new
  // commit and need to push it to them.
  // 先记住对端的上下界，后续回复可能使本机进一步领先。
  peer_first_committed[from] = last->first_committed;
  peer_last_committed[from] = last->last_committed;

  // 若对端已经裁掉本机缺少的起始版本，不能跳过缺口直接重放。
  if (last->first_committed > last_committed + 1) {
    dout(5) << __func__
            << " mon." << from
	    << " lowest version is too high for our last committed"
            << " (theirs: " << last->first_committed
            << "; ours: " << last_committed << ") -- bootstrap!" << dendl;
    op->mark_paxos_event("need to bootstrap");
    // 退出本轮并重新寻找可用的同步路径。
    mon.bootstrap();
    return;
  }

  ceph_assert(g_conf()->paxos_kill_at != 1);

  // store any committed values if any are specified in the message
  // 先吸收已提交部分，再判断提案号，旧回复中的已提交历史仍可能有用。
  need_refresh = store_state(last);

  ceph_assert(g_conf()->paxos_kill_at != 2);

  // is everyone contiguous and up to date?
  // 每次推进后重新检查所有已回复成员，先前领先者也可能变成落后者。
  for (auto p = peer_last_committed.begin();
       p != peer_last_committed.end();
       ++p) {
    // 本机裁剪后已无法从某成员下一版开始补发时，放弃当前恢复。
    if (p->second + 1 < first_committed && first_committed > 1) {
      dout(5) << __func__
	      << " peon " << p->first
	      << " last_committed (" << p->second
	      << ") is too low for our first_committed (" << first_committed
	      << ") -- bootstrap!" << dendl;
      op->mark_paxos_event("need to bootstrap");
      // 让监视器重新探测，避免让该成员带着缺口进入活跃态。
      mon.bootstrap();
      return;
    }
    // 对仍能增量追平的落后成员补发已提交后缀。
    if (p->second < last_committed) {
      // share committed values
      dout(10) << " sending commit to mon." << p->first << dendl;
      MMonPaxos *commit = new MMonPaxos(mon.get_epoch(),
					MMonPaxos::OP_COMMIT,
					ceph_clock_now());
      // 按该成员报告的提交点构造补发范围。
      share_state(commit, peer_first_committed[p->first], p->second);
      // 只发给缺少这段记录的成员。
      mon.send_mon_message(commit, p->first);
    }
  }

  // do they accept your pn?
  // 对端承诺更高编号时，本轮无法获得全体认可。
  if (last->pn > accepted_pn) {
    // no, try again.
    dout(10) << " they had a higher pn than us, picking a new one." << dendl;

    // cancel timeout event
    // 先撤销旧轮超时事件，避免它在新一轮中触发。
    mon.timer.cancel_event(collect_timeout_event);
    collect_timeout_event = 0;

    // 以对端编号为下限重新选号并重新收集。
    collect(last->pn);
  // 只有编号相符的回复才计数，较低编号不会增加计数。
  } else if (last->pn == accepted_pn) {
    // yes, they accepted our pn.  great.
    // 这里按回复次数累加，没有像接受阶段那样按成员集合去重。
    num_last++;
    dout(10) << " they accepted our pn, we now have " 
	     << num_last << " peons" << dendl;

    // did this person send back an accepted but uncommitted value?
    // 非零编号表明回复还带有一个已接受的候选。
    if (last->uncommitted_pn) {
      // 候选编号和位置都不能倒退，对端提交点也不能落后于本机。
      if (last->uncommitted_pn >= uncommitted_pn &&
	  last->last_committed >= last_committed &&
	  last->last_committed + 1 >= uncommitted_v) {
	// 将候选版本、原编号和对应内容一并替换。
	uncommitted_v = last->last_committed+1;
	uncommitted_pn = last->uncommitted_pn;
	uncommitted_value = last->values[uncommitted_v];
	dout(10) << "we learned an uncommitted value for " << uncommitted_v
		 << " pn " << uncommitted_pn
		 << " " << uncommitted_value.length() << " bytes"
		 << dendl;
      } else {
	dout(10) << "ignoring uncommitted value for " << (last->last_committed+1)
		 << " pn " << last->uncommitted_pn
		 << " " << last->values[last->last_committed+1].length() << " bytes"
		 << dendl;
      }
    }
    
    // is that everyone?
    // 计数含主节点自己，达到当前选举集合的大小才结束收集。
    if (num_last == mon.get_quorum().size()) {
      // cancel timeout event
      // 取消恢复超时并释放本轮临时记录的各成员进度。
      mon.timer.cancel_event(collect_timeout_event);
      collect_timeout_event = 0;
      peer_first_committed.clear();
      peer_last_committed.clear();

      // almost...

      // did we learn an old value?
      // 只有紧接已提交历史且内容非空的候选可以续提。
      if (uncommitted_v == last_committed+1 &&
	  uncommitted_value.length()) {
	dout(10) << "that's everyone.  begin on old learned value" << dendl;
	// 单独标记恢复旧值，避免在它提交前按普通更新开放读取。
	state = STATE_UPDATING_PREVIOUS;
	// 用新一轮的承诺重新发起该值的接受流程。
	begin(uncommitted_value);
      } else {
	// active!
	dout(10) << "that's everyone.  active!" << dendl;
	// 没有待续提的值时先把当前提交点的租约发给从节点。
	extend_lease();

	// 下方立即刷新，消除函数末尾重复刷新的需要。
	need_refresh = false;
	// 服务要求重新引导时不能继续唤醒本轮等待者。
	if (do_refresh()) {
	  // 恢复成功才转入活跃态并处理积压提案。
	  finish_round();
	}
      }
    }
  } else {
    // no, this is an old message, discard
    dout(10) << "old pn, ignoring" << dendl;
  }

  // 本次重放改变了数据库但未走立即刷新路径时，也要同步服务缓存。
  if (need_refresh)
    (void)do_refresh();
}

// 收集超时后放弃当前成员组合，重新进入监视器引导流程。
void Paxos::collect_timeout()
{
  dout(1) << "collect timeout, calling fresh election" << dendl;
  // 已触发的事件不再可取消，先清空句柄。
  collect_timeout_event = 0;
  logger->inc(l_paxos_collect_timeout);
  ceph_assert(mon.is_leader());
  // 由监视器重新探测并决定何时发起选举。
  mon.bootstrap();
}


// leader
// 主节点先保存下一版的候选，再要求其他成员接受相同内容。
void Paxos::begin(bufferlist& v)
{
  dout(10) << "begin for " << last_committed+1 << " " 
	   << v.length() << " bytes"
	   << dendl;

  // 只有主节点能发起普通更新或续提恢复出的旧值。
  ceph_assert(mon.is_leader());
  ceph_assert(is_updating() || is_updating_previous());

  // we must already have a majority for this to work.
  // 单成员可直接开始，多成员要求收集计数已超过监视器总数的一半。
  ceph_assert(mon.get_quorum().size() == 1 ||
	 num_last > (unsigned)mon.monmap->size()/2);
  
  // and no value, yet.
  // 上一轮必须已释放发送缓冲，不能覆盖尚待提交的值。
  ceph_assert(new_value.length() == 0);

  // accept it ourselves
  // 重建接受集合，先计入自身，实际对外发消息前还要同步写库。
  accepted.clear();
  accepted.insert(mon.rank);
  // 留存编码事务，后续提交和广播都使用同一份内容。
  new_value = v;

  // 首次提交还没有保留下界，需要把它纳入所有成员共同执行的值。
  if (last_committed == 0) {
    auto t(std::make_shared<MonitorDBStore::Transaction>());
    // initial base case; set first_committed too
    // 先写起始版本一，再追加原服务事务的操作。
    t->put(get_name(), "first_committed", 1);
    decode_append_transaction(t, new_value);

    bufferlist tx_bl;
    // 重新编码合并后的事务，确保下界也能通过日志重放恢复。
    t->encode(tx_bl);

    new_value = tx_bl;
  }

  // store the proposed value in the store. IF it is accepted, we will then
  // have to decode it into a transaction and apply it.
  // 这笔外层事务只保存候选及其来源，暂不执行服务变更。
  auto t(std::make_shared<MonitorDBStore::Transaction>());
  // 即使下一版本键已经存在，读者仍按已提交上界判断可见范围。
  t->put(get_name(), last_committed+1, new_value);

  // note which pn this pending value is for.
  // 将位置和接受编号与候选一起保存，重选时据此比较未决值。
  t->put(get_name(), "pending_v", last_committed + 1);
  t->put(get_name(), "pending_pn", accepted_pn);

  dout(30) << __func__ << " transaction dump:\n";
  JSONFormatter f(true);
  t->dump(&f);
  f.flush(*_dout);
  auto debug_tx(std::make_shared<MonitorDBStore::Transaction>());
  auto new_value_it = new_value.cbegin();
  debug_tx->decode(new_value_it);
  debug_tx->dump(&f);
  *_dout << "\nbl dump:\n";
  f.flush(*_dout);
  *_dout << dendl;

  logger->inc(l_paxos_begin);
  logger->inc(l_paxos_begin_keys, t->get_keys());
  logger->inc(l_paxos_begin_bytes, t->get_bytes());

  auto start = ceph::coarse_mono_clock::now();
  // 同步写完本机候选后才可发送请求或进入单成员提交。
  get_store()->apply_transaction(t);
  auto end = ceph::coarse_mono_clock::now();

  logger->tinc(l_paxos_begin_latency, to_timespan(end - start));

  ceph_assert(g_conf()->paxos_kill_at != 3);

  // 单成员集合已经全部接受，不需要网络应答或接受超时事件。
  if (mon.get_quorum().size() == 1) {
    // we're alone, take it easy
    // 即使只有本机，提交点和服务操作仍走异步写入。
    commit_start();
    return;
  }

  // ask others to accept it too!
  // 逐一向当前选举集合中其余成员请求接受。
  for (auto p = mon.get_quorum().begin();
       p != mon.get_quorum().end();
       ++p) {
    // 本机已同步保存候选且计入集合。
    if (*p == mon.rank) continue;
    
    dout(10) << " sending begin to mon." << *p << dendl;
    MMonPaxos *begin = new MMonPaxos(mon.get_epoch(), MMonPaxos::OP_BEGIN,
				     ceph_clock_now());
    // 消息同时给出下一版内容、前一提交点和本轮编号，供从节点核对。
    begin->values[last_committed+1] = new_value;
    begin->last_committed = last_committed;
    begin->pn = accepted_pn;
    
    // 发出请求后仍需等待该成员写库并返回接受应答。
    mon.send_mon_message(begin, *p);
  }

  // set timeout event
  // 从发送后按租约秒数乘超时系数等待全体接受。
  accept_timeout_event = mon.timer.add_event_after(
    g_conf()->mon_accept_timeout_factor * g_conf()->mon_lease,
    new C_MonContext{&mon, [this](int r) {
	// 提交或重启主动撤销计时器时直接退出。
	if (r == -ECANCELED)
	  return;
	// 真正到期才重新探测成员。
	accept_timeout();
      }});
}

// peon
// 从节点核对提案与提交点，撤去旧租约并持久保存下一版。
void Paxos::handle_begin(MonOpRequestRef op)
{
  op->mark_paxos_event("handle_begin");
  auto begin = op->get_req<MMonPaxos>();
  dout(10) << "handle_begin " << *begin << dendl;

  // can we accept this?
  // 已承诺更高编号时忽略迟到的请求，不向旧提案回复接受。
  if (begin->pn < accepted_pn) {
    dout(10) << " we accepted a higher pn " << accepted_pn << ", ignoring" << dendl;
    op->mark_paxos_event("have higher pn, ignore");
    return;
  }
  // 更高编号也不能绕过收集阶段，双方必须已承诺相同编号。
  ceph_assert(begin->pn == accepted_pn);
  // 前一版必须一致，否则双方对下一版的位置理解不同。
  ceph_assert(begin->last_committed == last_committed);
  
  ceph_assert(g_conf()->paxos_kill_at != 4);

  logger->inc(l_paxos_begin);

  // set state.
  // 转入更新态并使旧读租约立即失效，防止回复后继续提供旧读。
  state = STATE_UPDATING;
  lease_expire = {};  // cancel lease

  // yes.
  // 消息中的事务必须对应本地提交点紧接的版本。
  version_t v = last_committed+1;
  dout(10) << "accepting value for " << v << " pn " << accepted_pn << dendl;
  // store the accepted value onto our store. We will have to decode it and
  // apply its transaction once we receive permission to commit.
  auto t(std::make_shared<MonitorDBStore::Transaction>());
  // 按版本保存原始字节，直到提交消息到来才执行服务操作。
  t->put(get_name(), v, begin->values[v]);

  // note which pn this pending value is for.
  // 把版本和提案号绑定到同一笔写入，供重启后恢复。
  t->put(get_name(), "pending_v", v);
  t->put(get_name(), "pending_pn", accepted_pn);

  dout(30) << __func__ << " transaction dump:\n";
  JSONFormatter f(true);
  t->dump(&f);
  f.flush(*_dout);
  *_dout << dendl;

  logger->inc(l_paxos_begin_bytes, t->get_bytes());

  auto start = ceph::coarse_mono_clock::now();
  // 同步提交成功后才回复接受，实际同步保证取决于后端，RocksDB 禁用 WAL 时不设同步写标志。
  get_store()->apply_transaction(t);
  auto end = ceph::coarse_mono_clock::now();

  logger->tinc(l_paxos_begin_latency, to_timespan(end - start));

  ceph_assert(g_conf()->paxos_kill_at != 5);

  // reply
  // 接受应答携带承诺编号和仍未推进的提交点。
  MMonPaxos *accept = new MMonPaxos(mon.get_epoch(), MMonPaxos::OP_ACCEPT,
				    ceph_clock_now());
  accept->pn = accepted_pn;
  accept->last_committed = last_committed;
  // 沿请求连接回复，主节点据此把本成员计入接受集合。
  begin->get_connection()->send_message(accept);
}

// leader
// 主节点核验接受应答并在当前成员集合全部确认后启动提交。
void Paxos::handle_accept(MonOpRequestRef op)
{
  op->mark_paxos_event("handle_accept");
  auto accept = op->get_req<MMonPaxos>();
  dout(10) << "handle_accept " << *accept << dendl;
  // 用消息来源标识接受者，不能靠应答条数替代成员集合。
  int from = accept->get_source().num();

  // 编号必须完全相等，其他收集轮次的应答不计入。
  if (accept->pn != accepted_pn) {
    // we accepted a higher pn, from some other leader
    dout(10) << " we accepted a higher pn " << accepted_pn << ", ignoring" << dendl;
    op->mark_paxos_event("have higher pn, ignore");
    return;
  }
  // 提交点落后超过一版的应答直接丢弃，零值判断避免无符号下溢。
  if (last_committed > 0 &&
      accept->last_committed < last_committed-1) {
    dout(10) << " this is from an old round, ignoring" << dendl;
    op->mark_paxos_event("old round, ignore");
    return;
  }
  // 剩余应答仅允许报告当前提交点或其前一版。
  ceph_assert(accept->last_committed == last_committed ||   // not committed
	 accept->last_committed == last_committed-1);  // committed

  // 只有仍在等待接受的两种更新阶段允许新增成员。
  ceph_assert(is_updating() || is_updating_previous());
  // 重复接受会触发断言，这里没有静默忽略重复消息。
  ceph_assert(accepted.count(from) == 0);
  // 记录该成员已经完成候选写入。
  accepted.insert(from);
  dout(10) << " now " << accepted << " have accepted" << dendl;

  ceph_assert(g_conf()->paxos_kill_at != 6);

  // only commit (and expose committed state) when we get *all* quorum
  // members to accept.  otherwise, they may still be sharing the now
  // stale state.
  // FIXME: we can improve this with an additional lease revocation message
  // that doesn't block for the persist.
  // 等当前 quorum 全员接受，确保所有从节点都已撤销旧读租约，主节点在提交回调中才撤销。
  if (accepted == mon.get_quorum()) {
    // yay, commit!
    dout(10) << " got majority, committing, done with update" << dendl;
    op->mark_paxos_event("commit_start");
    // 此处仅开始本地提交，服务状态要等写入回调再刷新。
    commit_start();
  }
}

// 接受阶段超时不缩小本轮集合，交由监视器重新引导。
void Paxos::accept_timeout()
{
  dout(1) << "accept timeout, calling fresh election" << dendl;
  // 清空已到期的事件句柄，避免重启时再次取消。
  accept_timeout_event = 0;
  ceph_assert(mon.is_leader());
  // 超时检查同时覆盖普通提案与恢复提案的更新和写入阶段。
  ceph_assert(is_updating() || is_updating_previous() || is_writing() ||
	 is_writing_previous());
  logger->inc(l_paxos_accept_timeout);
  // 保留盘上的候选，后续收集可重新发现它。
  mon.bootstrap();
}

// 数据库工作线程通过此回调把提交结果交还给共识状态机。
struct C_Committed : public Context {
  // 回调借用实例，关闭路径用在途计数等待它退出。
  Paxos *paxos;
  // 入队时绑定本次提交所属的实例。
  explicit C_Committed(Paxos *p) : paxos(p) {}
  // 存储线程完成同步写入后进入这里，此时尚未持有监视器锁。
  void finish(int r) override {
    // 负结果不能作为提交成功继续广播。
    ceph_assert(r >= 0);
    // 与消息分发和关闭共用监视器锁，拿锁后再判断是否已开始关闭。
    std::lock_guard l(paxos->mon.lock);
    // 等锁期间若已关闭，只结清在途计数，跳过广播与服务通知。
    if (paxos->is_shutdown()) {
      paxos->abort_commit();
      return;
    }
    // 正常路径持锁推进提交点并刷新服务。
    paxos->commit_finish();
  }
};

// 关闭期间收回已完成写入的计数，不回滚数据库。
void Paxos::abort_commit()
{
  // 每次完成都必须对应一笔已登记的提交。
  ceph_assert(commits_started > 0);
  --commits_started;
  // 最后一笔退出才唤醒等待销毁的线程。
  if (commits_started == 0)
    shutdown_cond.notify_all();
}

// 把提交上界和候选中的服务修改组成一笔异步提交。
void Paxos::commit_start()
{
  dout(10) << __func__ << " " << (last_committed+1) << dendl;

  ceph_assert(g_conf()->paxos_kill_at != 7);

  auto t(std::make_shared<MonitorDBStore::Transaction>());

  // commit locally
  // 候选原文已在接受时保存，这次写入使下一版成为已提交版本。
  t->put(get_name(), "last_committed", last_committed + 1);

  // decode the value and apply its transaction to the store.
  // this value can now be read from last_committed.
  // 服务键与提交上界原子更新，避免重启后只看到其中一方。
  decode_append_transaction(t, new_value);

  dout(30) << __func__ << " transaction dump:\n";
  JSONFormatter f(true);
  t->dump(&f);
  f.flush(*_dout);
  *_dout << dendl;

  logger->inc(l_paxos_commit);
  logger->inc(l_paxos_commit_keys, t->get_keys());
  logger->inc(l_paxos_commit_bytes, t->get_bytes());
  // 用单调时钟记录从排队到回调处理的耗时起点。
  commit_start_stamp = ceph::coarse_mono_clock::now();

  // 存储队列持有事务引用并接管回调，写库返回后回调须先取得此处仍持有的监视器锁。
  get_store()->queue_transaction(t, new C_Committed(this));

  // 写入期间保留旧值恢复标记，继续限制对外读取。
  if (is_updating_previous())
    state = STATE_WRITING_PREVIOUS;
  // 普通更新单独进入写入态，旧提交点仍受租约约束。
  else if (is_updating())
    state = STATE_WRITING;
  else
    // 从其他状态启动提交属于状态机错误。
    ceph_abort();
  // 在释放监视器锁前登记在途写入，关闭路径据此等待。
  ++commits_started;

  // 单成员路径从未设置接受超时，多成员此时已收齐应答。
  if (mon.get_quorum().size() > 1) {
    // cancel timeout event
    // 撤销接受计时器，后续完成由数据库回调驱动。
    mon.timer.cancel_event(accept_timeout_event);
    accept_timeout_event = 0;
  }
}

// 主节点在本地同步提交接口成功返回且重新持锁后公布新版本。
void Paxos::commit_finish()
{
  dout(20) << __func__ << " " << (last_committed+1) << dendl;
  auto end = ceph::coarse_mono_clock::now();
  logger->tinc(l_paxos_commit_latency, to_timespan(end - commit_start_stamp));

  ceph_assert(g_conf()->paxos_kill_at != 8);

  // cancel lease - it was for the old value.
  //  (this would only happen if message layer lost the 'begin', but
  //   leader still got a majority and committed with out us.)
  // 旧租约对应前一版，先清除再切换内存提交点。
  lease_expire = {};  // cancel lease

  // 到此才推进内存版本，服务可用提交时刻计算下一次提议延迟。
  last_committed++;
  last_commit_time = ceph_clock_now();

  // refresh first_committed; this txn may have trimmed.
  // 本轮可能初始化或裁剪日志，重新读取持久化下界。
  first_committed = get_store()->get(get_name(), "first_committed");

  // 在通知其他成员前验证本地提交点。
  _sanity_check_store();

  // tell everyone
  // 广播给当前集合中的每个从节点，本机已完成写入。
  for (auto p = mon.get_quorum().begin();
       p != mon.get_quorum().end();
       ++p) {
    // 跳过自己，避免把提交消息送回主节点处理。
    if (*p == mon.rank) continue;

    dout(10) << " sending commit to mon." << *p << dendl;
    MMonPaxos *commit = new MMonPaxos(mon.get_epoch(), MMonPaxos::OP_COMMIT,
				      ceph_clock_now());
    // 附上已提交事务和新上界，接收方可按版本重放。
    commit->values[last_committed] = new_value;
    commit->pn = accepted_pn;
    commit->last_committed = last_committed;

    // 发出通知后不等待从节点执行完成的回执。
    mon.send_mon_message(commit, *p);
  }

  ceph_assert(g_conf()->paxos_kill_at != 9);

  // get ready for a new round.
  // 各消息已持有事务内容，本地缓冲可供下一轮使用。
  new_value.clear();

  // WRITING -> REFRESH
  // among other things, this lets do_refresh() -> mon.bootstrap() ->
  // wait_for_paxos_write() know that it doesn't need to flush the store
  // queue. and it should not, as we are in the async completion thread now!
  // 先退出写入态，避免刷新触发 bootstrap 时让当前存储线程等待自己的队列排空。
  ceph_assert(is_writing() || is_writing_previous());
  state = STATE_REFRESH;
  // 先结清数据库写入计数，再进入可能触发重新引导的服务刷新。
  ceph_assert(commits_started > 0);
  --commits_started;

  // 刷新要求重新引导时保留已写入的版本，跳过本轮成功通知和续租。
  if (do_refresh()) {
    // 服务已读到新状态，此时才完成绑定在本提案上的回调。
    commit_proposal();
    // 多成员需要基于新提交点发放租约，单成员免除这一步。
    if (mon.get_quorum().size() > 1) {
      extend_lease();
    }

    ceph_assert(g_conf()->paxos_kill_at != 10);

    // 转入活跃态并检查回调期间积累的下一批操作。
    finish_round();
  }
}


// 从节点接收正常提交或恢复期间补发的历史。
void Paxos::handle_commit(MonOpRequestRef op)
{
  op->mark_paxos_event("handle_commit");
  auto commit = op->get_req<MMonPaxos>();
  dout(10) << "handle_commit on " << commit->last_committed << dendl;

  logger->inc(l_paxos_commit);

  // 主节点收到此消息会终止进程，不能当作普通丢包处理。
  if (!mon.is_peon()) {
    dout(10) << "not a peon, dropping" << dendl;
    ceph_abort();
    return;
  }

  op->mark_paxos_event("store_state");
  // 按本地提交点过滤重复记录并同步应用新增部分。
  store_state(commit);

  // 即使没有新增记录也刷新服务，重新引导由刷新函数自行处理。
  (void)do_refresh();
}

// 主节点为当前版本发放有截止时间的租约，并安排确认和续期。
void Paxos::extend_lease()
{
  // 只有当选主节点可以发放租约。
  ceph_assert(mon.is_leader());
  //ceph_assert(is_active());

  // 用实时时钟加配置的租约秒数，得到可传给其他成员的绝对时间。
  lease_expire = ceph::real_clock::now();
  lease_expire += ceph::make_timespan(g_conf()->mon_lease);
  // 每次发放重新收集确认，主节点默认确认自身。
  acked_lease.clear();
  acked_lease.insert(mon.rank);

  dout(7) << "extend_lease now+" << g_conf()->mon_lease
	  << " (" << lease_expire << ")" << dendl;

  // bcast
  // 向本轮选举集合中的其他成员逐一发送租约。
  for (auto p = mon.get_quorum().begin();
      p != mon.get_quorum().end(); ++p) {

    // 本机已记录到期时间，不再通过消息确认。
    if (*p == mon.rank) continue;
    MMonPaxos *lease = new MMonPaxos(mon.get_epoch(), MMonPaxos::OP_LEASE,
				     ceph_clock_now());
    // 同时携带提交范围与绝对截止时间，从节点按提交上界匹配。
    lease->last_committed = last_committed;
    lease->lease_timestamp = utime_t{lease_expire};
    lease->first_committed = first_committed;
    // 后续确认按发送成员汇总。
    mon.send_mon_message(lease, *p);
  }

  // set timeout event.
  //  if old timeout is still in place, leave it.
  // 旧确认窗口尚未结束时沿用原超时，避免连续续期无限推迟失败检测。
  if (!lease_ack_timeout_event) {
    // 确认等待秒数由租约长度和确认超时系数相乘得到。
    lease_ack_timeout_event = mon.timer.add_event_after(
      g_conf()->mon_lease_ack_timeout_factor * g_conf()->mon_lease,
      new C_MonContext{&mon, [this](int r) {
	  // 全员确认后取消事件，不能再触发重新引导。
	  if (r == -ECANCELED)
	    return;
	  // 到期仍缺确认时放弃当前成员组合。
	  lease_ack_timeout();
	}});
  }

  // set renew event
  // 从截止时间减去完整租期，还原本轮发放时刻。
  auto at = lease_expire;
  at -= ceph::make_timespan(g_conf()->mon_lease);
  // 以发放时刻加租期的一定比例计算下一次续约时间。
  at += ceph::make_timespan(g_conf()->mon_lease_renew_interval_factor *
			    g_conf()->mon_lease);
  // 按绝对时间调度续约，和等待确认的事件分开管理。
  lease_renew_event = mon.timer.add_event_at(
    at, new C_MonContext{&mon, [this](int r) {
	// 提案开始或角色变化撤销续约时不再发消息。
	if (r == -ECANCELED)
	  return;
	// 到点重新计算租约并广播。
	lease_renew_timeout();
    }});
}

void Paxos::warn_on_future_time(utime_t t, entity_name_t from)
{
  utime_t now = ceph_clock_now();
  if (t > now) {
    utime_t diff = t - now;
    if (diff > g_conf()->mon_clock_drift_allowed) {
      utime_t warn_diff = now - last_clock_drift_warn;
      if (warn_diff >
	  pow(g_conf()->mon_clock_drift_warn_backoff, clock_drift_warned)) {
	mon.clog->warn() << "message from " << from << " was stamped " << diff
			 << "s in the future, clocks not synchronized";
	last_clock_drift_warn = ceph_clock_now();
	++clock_drift_warned;
      }
    }
  }

}

// 刷新所有服务，返回值表示调用方能否继续本轮收尾。
bool Paxos::do_refresh()
{
  bool need_bootstrap = false;

  // make sure we have the latest state loaded up
  auto start = ceph::coarse_mono_clock::now();
  // 监视器先逐个刷新服务，再统一执行刷新后的通知。
  mon.refresh_from_paxos(&need_bootstrap);
  auto end = ceph::coarse_mono_clock::now();

  logger->inc(l_paxos_refresh);
  logger->tinc(l_paxos_refresh_latency, to_timespan(end - start));

  // 任一服务要求重新引导时，当前轮次不能继续正常完成。
  if (need_bootstrap) {
    dout(10) << " doing requested bootstrap" << dendl;
    // 立即重走引导路径并向调用方返回失败标志。
    mon.bootstrap();
    return false;
  }

  return true;
}

// 在服务缓存完成刷新后通知本轮提案发起者。
void Paxos::commit_proposal()
{
  dout(10) << __func__ << dendl;
  ceph_assert(mon.is_leader());
  // 回调运行时仍处于刷新态，新积累的提案要等本轮结束。
  ceph_assert(is_refresh());

  // 本轮服务回调清除 proposing 后调用 _active，刷新态下会转入等待激活的队列。
  finish_contexts(g_ceph_context, committing_finishers);
}

// 主节点完成恢复或提交后开放服务并尝试接续下一轮。
void Paxos::finish_round()
{
  dout(10) << __func__ << dendl;
  ceph_assert(mon.is_leader());

  // ok, now go active!
  // 先切换状态，等待者回调中才可按活跃态重新检查条件。
  state = STATE_ACTIVE;

  dout(20) << __func__ << " waiting_for_acting" << dendl;
  // 先让等待激活的服务有机会建立待修改状态。
  finish_contexts(g_ceph_context, waiting_for_active);
  dout(20) << __func__ << " waiting_for_readable" << dendl;
  // 再唤醒读请求，由重试路径核对所需版本。
  finish_contexts(g_ceph_context, waiting_for_readable);
  dout(20) << __func__ << " waiting_for_writeable" << dendl;
  // 写等待者执行时可能立即启动下一轮提案。
  finish_contexts(g_ceph_context, waiting_for_writeable);
  
  dout(10) << __func__ << " done w/ waiters, state " << get_statename(state) << dendl;

  // 版本跨度越过阈值且无裁剪在途时，把删除操作加入待提议事务。
  if (should_trim()) {
    trim();
  }

  // 回调可能已发起下一轮，仍活跃且有积压时直接提议，此处不检查 plugged。
  if (is_active() && pending_proposal) {
    // 将刷新、回调或裁剪期间积累的操作合并发出。
    propose_pending();
  }
}


// peon
// 从节点只为与本地提交点相同的版本接收租约。
void Paxos::handle_lease(MonOpRequestRef op)
{
  op->mark_paxos_event("handle_lease");
  auto lease = op->get_req<MMonPaxos>();
  // sanity
  // 角色不符或尚未追平时直接丢弃，也不重置失联计时。
  if (!mon.is_peon() ||
      last_committed != lease->last_committed) {
    dout(10) << "handle_lease i'm not a peon, or they're not the leader,"
	     << " or the last_committed doesn't match, dropping" << dendl;
    op->mark_paxos_event("invalid lease, ignore");
    return;
  }

  warn_on_future_time(lease->sent_timestamp, lease->get_source());

  // extend lease
  // 比较绝对截止时间，迟到的短租约不能缩短已记录的期限。
  if (auto new_expire = lease->lease_timestamp.to_real_time();
      lease_expire < new_expire) {
    lease_expire = new_expire;

    auto now = ceph::real_clock::now();
    if (lease_expire < now) {
      auto diff = now - lease_expire;
      derr << "lease_expire from " << lease->get_source_inst() << " is " << diff << " seconds in the past; mons are probably laggy (or possibly clocks are too skewed)" << dendl;
    }
  }

  // 即使消息到达时已经过期也会进入活跃态，读权限另行判断。
  state = STATE_ACTIVE;

  dout(10) << "handle_lease on " << lease->last_committed
	   << " now " << lease_expire << dendl;

  // ack
  // 沿原连接确认收到租约，并报告本地保留的版本范围。
  MMonPaxos *ack = new MMonPaxos(mon.get_epoch(), MMonPaxos::OP_LEASE_ACK,
				 ceph_clock_now());
  ack->last_committed = last_committed;
  ack->first_committed = first_committed;
  // 此处填写应答时的本机时间，不照抄主节点的到期时间。
  ack->lease_timestamp = ceph_clock_now();
  // 附带本机会话的特性统计，供主节点按成员汇总。
  encode(mon.session_map.feature_map, ack->feature_map);
  // 发送确认无需等待本地读请求被唤醒。
  lease->get_connection()->send_message(ack);

  // (re)set timeout event.
  // 从收到匹配租约时起重新计算联系超时。
  reset_lease_timeout();

  // kick waiters
  // 活跃等待者先被唤醒，读等待者还需通过版本与租约检查。
  finish_contexts(g_ceph_context, waiting_for_active);
  // 已过期或尚无已提交值时继续保留读等待队列。
  if (is_readable())
    finish_contexts(g_ceph_context, waiting_for_readable);
}

// 主节点按成员汇总租约确认，收齐后解除超时。
void Paxos::handle_lease_ack(MonOpRequestRef op)
{
  op->mark_paxos_event("handle_lease_ack");
  auto ack = op->get_req<MMonPaxos>();
  // 用来源编号同时索引确认集合和会话特性表。
  int from = ack->get_source().num();

  // 没有待确认计时器时，迟到应答不改变集合。
  if (!lease_ack_timeout_event) {
    dout(10) << "handle_lease_ack from " << ack->get_source()
	     << " -- stray (probably since revoked)" << dendl;

  // 每次发放都重建确认集合，只按来源去重，未核对回复对应哪次发放。
  } else if (acked_lease.count(from) == 0) {
    acked_lease.insert(from);
    // 仅在对方附带统计时更新该成员的会话特性。
    if (ack->feature_map.length()) {
      auto p = ack->feature_map.cbegin();
      // 按来源定位目标，避免覆盖其他成员上报的统计。
      FeatureMap& t = mon.quorum_feature_map[from];
      decode(t, p);
    }
    // 必须与当前成员集合完全一致才能撤销超时。
    if (acked_lease == mon.get_quorum()) {
      // yay!
      dout(10) << "handle_lease_ack from " << ack->get_source()
	       << " -- got everyone" << dendl;
      // 取消确认计时器并清空句柄，后续重复消息不再计入。
      mon.timer.cancel_event(lease_ack_timeout_event);
      lease_ack_timeout_event = 0;


    } else {
      dout(10) << "handle_lease_ack from " << ack->get_source()
	       << " -- still need "
	       << mon.get_quorum().size() - acked_lease.size()
	       << " more" << dendl;
    }
  } else {
    dout(10) << "handle_lease_ack from " << ack->get_source()
	     << " dup (lagging!), ignoring" << dendl;
  }

  warn_on_future_time(ack->sent_timestamp, ack->get_source());
}

// 活跃主节点未按时收齐确认时重新探测成员。
void Paxos::lease_ack_timeout()
{
  dout(1) << "lease_ack_timeout -- calling new election" << dendl;
  // 到期处理依赖主节点仍处于活跃态。
  ceph_assert(mon.is_leader());
  ceph_assert(is_active());
  logger->inc(l_paxos_lease_ack_timeout);
  // 先标记事件已消费，再让监视器重新引导。
  lease_ack_timeout_event = 0;
  mon.bootstrap();
}

// 从节点用独立计时器检测主节点失联，读权限仍看租约截止时间。
void Paxos::reset_lease_timeout()
{
  dout(20) << "reset_lease_timeout - setting timeout event" << dendl;
  // 已有等待时先撤销，避免旧期限提前触发失联处理。
  if (lease_timeout_event)
    mon.timer.cancel_event(lease_timeout_event);
  // 从现在起按确认超时系数乘租约秒数重新计时。
  lease_timeout_event = mon.timer.add_event_after(
    g_conf()->mon_lease_ack_timeout_factor * g_conf()->mon_lease,
    new C_MonContext{&mon, [this](int r) {
	// 正常重置或切换角色造成的取消不能算失联。
	if (r == -ECANCELED)
	  return;
	// 到期交由从节点超时路径重新引导。
	lease_timeout();
      }});
}

// 从节点长期未收到新的联系时退出当前跟随关系。
void Paxos::lease_timeout()
{
  dout(1) << "lease_timeout -- calling new election" << dendl;
  ceph_assert(mon.is_peon());
  logger->inc(l_paxos_lease_timeout);
  // 清除失效句柄后重新探测，避免再次取消已执行的事件。
  lease_timeout_event = 0;
  mon.bootstrap();
}

// 续期事件到点后由主节点重新发放租约。
void Paxos::lease_renew_timeout()
{
  // 释放本轮事件位置，发放函数会登记下一个续期事件。
  lease_renew_event = 0;
  extend_lease();
}


/*
 * trim old states
 */
// 主节点通过共识事务裁剪旧日志，使各成员同步推进保留下界。
void Paxos::trim()
{
  // 入口要求已达到裁剪阈值且没有另一个裁剪在途。
  ceph_assert(should_trim());
  // 取保留要求与单批删除上限中更严格的边界，结束版本本身保留。
  version_t end = std::min(get_version() - g_conf()->paxos_min,
		      get_first_committed() + g_conf()->paxos_trim_max);

  // 若下界无法前移就不创建空提案。
  if (first_committed >= end)
    return;

  dout(10) << "trim to " << end << " (was " << first_committed << ")" << dendl;

  // 复用服务的待提议事务，下一轮一起复制。
  MonitorDBStore::TransactionRef t = get_pending_transaction();

  // 从当前保留下界开始逐版删除，范围不含结束版本。
  for (version_t v = first_committed; v < end; ++v) {
    dout(10) << "trim " << v << dendl;
    t->erase(get_name(), v);
  }
  // 删除操作和新下界一起提交，不能提前修改内存下界。
  t->put(get_name(), "first_committed", end);
  // 写库成功后才向后端请求异步压缩，裁剪回调不等压缩完成。
  if (g_conf()->mon_compact_on_trim) {
    dout(10) << " compacting trimmed range" << dendl;
    t->compact_range(get_name(), stringify(first_committed - 1), stringify(end));
  }

  // 先标记裁剪在途，避免完成前重复安排相同范围。
  trimming = true;
  // 无论成功或收到重试、取消结果，都通过回调解除标记。
  queue_pending_finisher(new C_Trimmed(this));
}

/*
 * return a globally unique, monotonically increasing proposal number
 */
// 从历史编号与指定下限之上选择本机的新提案号。
version_t Paxos::get_new_proposal_number(version_t gt)
{
  // 先取两者较大值，不能因重选退回旧编号。
  if (last_pn < gt) 
    last_pn = gt;
  
  // update. make it unique among all monitors.
  // 进到下一个整百，再加本机编号区分同一档的提案者。
  last_pn /= 100;
  last_pn++;
  last_pn *= 100;
  last_pn += (version_t)mon.rank;

  // write
  auto t(std::make_shared<MonitorDBStore::Transaction>());
  // 单独记录本机发起过的编号，与从节点保存的承诺键分开。
  t->put(get_name(), "last_pn", last_pn);

  dout(30) << __func__ << " transaction dump:\n";
  JSONFormatter f(true);
  t->dump(&f);
  f.flush(*_dout);
  *_dout << dendl;

  logger->inc(l_paxos_new_pn);

  auto start = ceph::coarse_mono_clock::now();
  // 同步保存后才把新编号交给收集流程，重启时可据此继续递增。
  get_store()->apply_transaction(t);
  auto end = ceph::coarse_mono_clock::now();

  logger->tinc(l_paxos_new_pn_latency, to_timespan(end - start));

  dout(10) << "get_new_proposal_number = " << last_pn << dendl;
  return last_pn;
}


// 撤销仍登记的协议计时器，逐个清空句柄以支持重复清理。
void Paxos::cancel_events()
{
  // 停止等待上一轮的状态回复。
  if (collect_timeout_event) {
    mon.timer.cancel_event(collect_timeout_event);
    collect_timeout_event = 0;
  }
  // 不让旧接受超时打断新提案。
  if (accept_timeout_event) {
    mon.timer.cancel_event(accept_timeout_event);
    accept_timeout_event = 0;
  }
  // 角色变化或更新期间停止按旧提交点续约。
  if (lease_renew_event) {
    mon.timer.cancel_event(lease_renew_event);
    lease_renew_event = 0;
  }
  // 放弃上一轮尚未收齐的租约确认等待。
  if (lease_ack_timeout_event) {
    mon.timer.cancel_event(lease_ack_timeout_event);
    lease_ack_timeout_event = 0;
  }  
  // 从节点退出跟随时也要撤销失联检测。
  if (lease_timeout_event) {
    mon.timer.cancel_event(lease_timeout_event);
    lease_timeout_event = 0;
  }
}

// 在调用者持有监视器锁时关闭，等所有数据库提交回调结清再取消等待者。
void Paxos::shutdown()
{
  dout(10) << __func__ << " cancel all contexts" << dendl;

  // 先标记关闭，让随后拿到锁的提交回调只负责减少计数。
  state = STATE_SHUTDOWN;

  // discard pending transaction
  // 丢弃未发出的事务，已经排队的写入仍由工作线程完成。
  pending_proposal.reset();

  // Let store finish commits in progress
  // XXX: I assume I can't use finish_contexts() because the store
  // is going to trigger
  // 接管调用者已经持有的锁，避免在同一线程重复加锁。
  unique_lock l{mon.lock, std::adopt_lock};
  // 等待时释放锁供提交回调减计数，唤醒后重新持锁并复查条件。
  shutdown_cond.wait(l, [this] { return commits_started <= 0; });
  // Monitor::shutdown() will unlock it
  // 只解除局部锁对象的管理权，仍由监视器关闭流程最终解锁。
  l.release();

  // 用取消结果结束读写和激活等待，避免把关闭误作条件满足。
  finish_contexts(g_ceph_context, waiting_for_writeable, -ECANCELED);
  finish_contexts(g_ceph_context, waiting_for_readable, -ECANCELED);
  finish_contexts(g_ceph_context, waiting_for_active, -ECANCELED);
  // 尚未发出的提案和关闭时未正常通知的提案都收到取消结果。
  finish_contexts(g_ceph_context, pending_finishers, -ECANCELED);
  finish_contexts(g_ceph_context, committing_finishers, -ECANCELED);
  if (logger)
    g_ceph_context->get_perfcounters_collection()->remove(logger);
}

// 当选后清理旧角色的临时状态，按新成员集合决定是否收集。
void Paxos::leader_init()
{
  // 撤销旧计时器并清空上轮发送缓冲，持久化候选仍可从库中找回。
  cancel_events();
  new_value.clear();

  // discard pending transaction
  // 旧角色尚未发出的服务修改不能直接带入新一轮。
  pending_proposal.reset();

  // 通知原提案发起者按新角色重试。
  reset_pending_committing_finishers();

  logger->inc(l_paxos_start_leader);

  // 仅有自己时无需等待其他成员报告历史或确认租约。
  if (mon.get_quorum().size() == 1) {
    state = STATE_ACTIVE;
    return;
  }

  // 多成员先使旧租约失效，恢复完成前不开放新写入。
  state = STATE_RECOVERING;
  lease_expire = {};
  dout(10) << "leader_init -- starting paxos recovery" << dendl;
  // 首轮没有对端给出的额外编号下限，仍须越过本机已有记录。
  collect(0);
}

// 落选后转为从节点，等待新主节点同步状态并授予租约。
void Paxos::peon_init()
{
  // 停止旧角色的定时任务，放弃本地发送缓冲。
  cancel_events();
  new_value.clear();

  // 清除原租约，不能沿用上一轮的读权限。
  state = STATE_RECOVERING;
  lease_expire = {};
  dout(10) << "peon_init -- i am a peon" << dendl;

  // start a timer, in case the leader never manages to issue a lease
  // 即使尚未收到收集消息也要能检测新主节点失联。
  reset_lease_timeout();

  // discard pending transaction
  // 丢弃旧主节点尚未发出的事务。
  pending_proposal.reset();

  // no chance to write now!
  // 让原提案及写等待者按新角色重试，读等待者可继续等待租约。
  reset_pending_committing_finishers();
  finish_contexts(g_ceph_context, waiting_for_writeable, -EAGAIN);

  logger->inc(l_paxos_start_peon);
}

// 监视器重新引导时停止当前轮次，必要时先排空存储工作。
void Paxos::restart()
{
  dout(10) << "restart -- canceling timeouts" << dendl;
  // 取消计时并释放当前值的内存引用，已排队事务由存储层持有。
  cancel_events();
  new_value.clear();

  // 两种写入态都可能有后台提交回调需要取得监视器锁。
  if (is_writing() || is_writing_previous()) {
    dout(10) << __func__ << " flushing" << dendl;
    // 等待前放锁，否则工作线程无法完成回调，队列也无法排空。
    mon.lock.unlock();
    // 等待存储工作队列清空，期间回调可以推进共识状态。
    mon.store->flush();
    // 重新持锁后再修改状态及等待队列。
    mon.lock.lock();
    dout(10) << __func__ << " flushed" << dendl;
  }
  // 回到恢复态，下一次角色初始化决定如何继续。
  state = STATE_RECOVERING;

  // discard pending transaction
  // 未发出的修改交由服务重建，不沿用原事务。
  pending_proposal.reset();

  // 只给排空后仍未完成的提案和激活等待者返回重试结果。
  reset_pending_committing_finishers();
  finish_contexts(g_ceph_context, waiting_for_active, -EAGAIN);

  logger->inc(l_paxos_restart);
}

// 将在途和待发两批提案回调合并后统一通知重试。
void Paxos::reset_pending_committing_finishers()
{
  // 把待发队列接在在途队列之后，转移节点并清空来源。
  committing_finishers.splice(committing_finishers.end(), pending_finishers);
  // 服务提案回调收到 -EAGAIN 只清除 proposing，这里不会自动重发原事务。
  finish_contexts(g_ceph_context, committing_finishers, -EAGAIN);
}

// 监视器已校验选举轮次，这里再按本地角色和消息操作分派。
void Paxos::dispatch(MonOpRequestRef op)
{
  // 请求分类与底层消息类型都必须指向共识协议。
  ceph_assert(op->is_type_paxos());
  op->mark_paxos_event("dispatch");

  // 错误类型不能转换成共识消息，直接终止。
  if (op->get_req()->get_type() != MSG_MON_PAXOS) {
    dout(0) << "Got unexpected message type " << op->get_req()->get_type()
	    << " in Paxos::dispatch, aborting!" << dendl;
    ceph_abort();
  }
  
  auto *req = op->get_req<MMonPaxos>();

  // election in progress?
  // 选举中尚无确定角色，丢弃此时到达的协议消息。
  if (!mon.is_leader() && !mon.is_peon()) {
    dout(5) << "election in progress, dropping " << *req << dendl;
    return;    
  }

  // check sanity
  // 从节点只应收到本轮主节点的消息，来源不符触发断言。
  ceph_assert(mon.is_leader() || 
	      (mon.is_peon() && req->get_source().num() == mon.get_leader()));  

  // NOTE: these ops are defined in messages/MMonPaxos.h
  switch (req->op) {
    // learner
  case MMonPaxos::OP_COLLECT:
    // 从节点检查承诺并报告本地历史。
    handle_collect(op);
    break;
  case MMonPaxos::OP_LAST:
    // 主节点汇总恢复回复并决定是否续提。
    handle_last(op);
    break;
  case MMonPaxos::OP_BEGIN:
    // 从节点持久保存候选后返回接受应答。
    handle_begin(op);
    break;
  case MMonPaxos::OP_ACCEPT:
    // 主节点汇总已接受的成员。
    handle_accept(op);
    break;		
  case MMonPaxos::OP_COMMIT:
    // 从节点应用已确定的事务。
    handle_commit(op);
    break;
  case MMonPaxos::OP_LEASE:
    // 从节点核对租约对应的提交点。
    handle_lease(op);
    break;
  case MMonPaxos::OP_LEASE_ACK:
    // 主节点检查租约确认是否收齐。
    handle_lease_ack(op);
    break;
  default:
    // 未定义的协议操作属于不可恢复的分派错误。
    ceph_abort();
  }
}


// -----------------
// service interface

// -- READ --

// 检查当前状态能否满足调用方已见版本要求，不保证历史键尚未裁剪。
bool Paxos::is_readable(version_t v)
{
  bool ret;
  // 本地落后于调用方时拒绝读，防止观察到版本倒退。
  if (v > last_committed)
    ret = false;
  else
    ret =
      // 只有已确定角色的成员可以服务读取。
      (mon.is_peon() || mon.is_leader()) &&
      // 普通更新和写入可读旧提交点，恢复旧值的对应阶段不在允许范围。
      (is_active() || is_updating() || is_writing()) &&
      // 至少已有一次提交且租约有效，空库不能据此提供读服务。
      last_committed > 0 && is_lease_valid(); // must have a value alone, or have lease
  dout(5) << __func__ << " = " << (int)ret
	  << " - now=" << ceph_clock_now()
	  << " lease_expire=" << lease_expire
	  << " has v" << v << " lc " << last_committed
	  << dendl;
  return ret;
}

// 直接读取指定版本的编码事务，这里不检查租约或提交范围。
bool Paxos::read(version_t v, bufferlist &bl)
{
  // 存储接口返回零时这里返回假，非零时反而返回真，需注意布尔极性。
  if (!get_store()->get(get_name(), v, bl))
    return false;
  return true;
}

// 使用当前提交点查库，返回的版本号取决于下层布尔结果。
version_t Paxos::read_current(bufferlist &bl)
{
  // 查库成功时返回零，缺键时反而返回当前版本号，不能据此判断缓冲有效。
  if (read(last_committed, bl))
    return last_committed;
  return 0;
}


// 单成员免租约检查，多成员在截止时刻即失效。
bool Paxos::is_lease_valid()
{
  return ((mon.get_quorum().size() == 1)
	  || (ceph::real_clock::now() < lease_expire));
}

// -- WRITE --

// 写入要求当选主节点、处于活跃态且租约有效，空库也能发起首版。
bool Paxos::is_writeable()
{
  return
    mon.is_leader() &&
    is_active() &&
    is_lease_valid();
}

// 把待提议事务及其回调一起移交给本轮共识。
void Paxos::propose_pending()
{
  // 仅允许在活跃态发送已经创建的事务。
  ceph_assert(is_active());
  ceph_assert(pending_proposal);

  // 停止旧租约定时任务，接下来由接受阶段的超时控制进度。
  cancel_events();

  bufferlist bl;
  // 将各服务累积的操作编码为下一版共同接受的值。
  pending_proposal->encode(bl);

  dout(10) << __func__ << " " << (last_committed + 1)
	   << " " << bl.length() << " bytes" << dendl;
  dout(30) << __func__ << " transaction dump:\n";
  JSONFormatter f(true);
  pending_proposal->dump(&f);
  f.flush(*_dout);
  *_dout << dendl;

  // 释放待提议槽位，后续服务修改将进入新事务。
  pending_proposal.reset();

  // 与已编码内容对应的回调一起切到在途队列。
  committing_finishers.swap(pending_finishers);
  // 先标记普通更新，再进入可能直接启动单成员提交的路径。
  state = STATE_UPDATING;
  begin(bl);
}

// 将服务完成通知登记到尚未编码的这一批事务。
void Paxos::queue_pending_finisher(Context *onfinished)
{
  dout(5) << __func__ << " " << onfinished << dendl;
  // 队列只接受有效回调，最终由成功、重试或关闭路径完成。
  ceph_assert(onfinished);
  pending_finishers.push_back(onfinished);
}

// 为主节点上的多个服务提供同一待提议事务。
MonitorDBStore::TransactionRef Paxos::get_pending_transaction()
{
  // 从节点不能在本地创建共识写入。
  ceph_assert(mon.is_leader());
  // 第一位使用者创建事务，后续调用共享已有内容。
  if (!pending_proposal) {
    pending_proposal.reset(new MonitorDBStore::Transaction);
    // 新事务不能继承上一批遗留的完成回调。
    ceph_assert(pending_finishers.empty());
  }
  return pending_proposal;
}

// 尝试立即发起提案，返回真只表示已启动。
bool Paxos::trigger_propose()
{
  // 暂停触发时保留待发事务，解除暂停本身不会调用发送函数。
  if (plugged) {
    dout(10) << __func__ << " plugged, not proposing now" << dendl;
    return false;
  // 活跃时立即移交本批事务与回调。
  } else if (is_active()) {
    dout(10) << __func__ << " active, proposing now" << dendl;
    propose_pending();
    return true;
  } else {
    dout(10) << __func__ << " not active, will propose later" << dendl;
    // 当前轮尚未结束时保留积压，正常收尾会再次检查。
    return false;
  }
}

// 只核对保留下界不高于提交上界，两个值均为零也成立。
bool Paxos::is_consistent()
{
  return (first_committed <= last_committed);
}

