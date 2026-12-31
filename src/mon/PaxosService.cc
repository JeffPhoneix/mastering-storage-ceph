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

#include "PaxosService.h"
#include "Paxos.h"
#include "common/Clock.h"
#include "common/config.h"
#include "common/debug.h"
#include "include/stringify.h"
#include "include/ceph_assert.h"
#include "messages/PaxosServiceMessage.h"
#include "mon/MonOpRequest.h"
#include "mon/Monitor.h"

using std::ostream;
using std::string;

using ceph::bufferlist;

#define dout_subsys ceph_subsys_paxos
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, paxos, service_name, get_first_committed(), get_last_committed())
static ostream& _prefix(std::ostream *_dout, Monitor &mon, Paxos &paxos, string service_name,
			version_t fc, version_t lc) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name()
		<< ").paxosservice(" << service_name << " " << fc << ".." << lc << ") ";
}

// 等待正常结束后发送预先构造的回复，业务结果由回复消息携带。
void PaxosService::C_ReplyOp::_finish(int r) {
  // 负值结束时保留引用交由回调析构释放，此处不重新派发。
  if (r >= 0) {
    // 把消息所有权交给 Monitor，由原请求确定直接回复还是经代理转回。
    mon.send_reply(op, reply.detach());
  }
}

// 从头校验请求再决定本地处理、转发或等待，返回真表示本次分派已接手。
bool PaxosService::dispatch(MonOpRequestRef op)
{
  // 服务消息和命令共用携带版本要求的消息基类。
  ceph_assert(op->is_type_service() || op->is_type_command());
  // 从请求引用借用消息，异步等待时由回调继续持有请求。
  auto m = op->get_req<PaxosServiceMessage>();
  op->mark_event("psvc:dispatch");

  dout(10) << __func__ << " " << m << " " << *m
	   << " from " << m->get_orig_source_inst()
	   << " con " << m->get_connection() << dendl;

  // 关闭期间连重试回来的请求也直接消费，不再登记回调。
  if (mon.is_shutdown()) {
    return true;
  }

  // make sure this message isn't forwarded from a previous election epoch
  // 只有带接收选举轮次的旧转发才作废，零值不参与新旧比较。
  if (m->rx_election_epoch &&
      m->rx_election_epoch < mon.get_epoch()) {
    dout(10) << " discarding forwarded message from previous election epoch "
	     << m->rx_election_epoch << " < " << mon.get_epoch() << dendl;
    return true;
  }

  // make sure the client is still connected.  note that a proxied
  // connection will be disconnected with a null message; don't drop
  // those.  also ignore loopback (e.g., log) messages.
  // 仅丢弃已断开的普通连接，回环和没有 Messenger 的代理仍可继续。
  if (m->get_connection() &&
      !m->get_connection()->is_connected() &&
      m->get_connection() != mon.con_self &&
      m->get_connection()->get_messenger() != NULL) {
    dout(10) << " discarding message from disconnected client "
	     << m->get_source_inst() << " " << *m << dendl;
    return true;
  }

  // make sure our map is readable and up to date
  // 先满足请求见过的服务版本及 Paxos 读条件，避免在旧状态上预处理。
  if (!is_readable(m->version)) {
    dout(10) << " waiting for paxos -> readable (v" << m->version << ")" << dendl;
    // 携带最低版本选择等待队列，唤醒后仍从轮次和连接检查开始。
    wait_for_readable(op, new C_RetryMessage(this, op), m->version);
    return true;
  }

  // preprocess
  // 子类可直接回答查询或判定无需变更，只有未处理的请求继续走写路径。
  if (preprocess_query(op)) 
    return true;  // easy!

  // leader?
  // 本机即使能读，也必须把剩余操作交给当前主节点准备。
  if (!mon.is_leader()) {
    // 由 Monitor 过滤重复代理等情况，实际转发时保存请求以便回送应答。
    mon.forward_request_leader(op);
    return true;
  }
  
  // writeable?
  // 主节点尚无可修改的待提案状态时，不能把更新写入已交出的批次。
  if (!is_writeable()) {
    dout(10) << " waiting for paxos -> writeable" << dendl;
    // 等待结束可能已经换主，重试回调会重新判断角色。
    wait_for_writeable(op, new C_RetryMessage(this, op));
    return true;
  }

  // update
  // 子类返回假时本次不触发提案，具体回复或等待由子类安排。
  if (!prepare_update(op)) {
    // no changes made.
    return true;
  }

  // 子类可在准备更新时要求立即交出整批变更，绕过常规延时策略。
  if (need_immediate_propose) {
    dout(10) << __func__ << " forced immediate propose" << dendl;
    // 若已有延时事件，提交入口会一并撤销它。
    propose_pending();
    return true;
  }

  // 延时以秒传出，初值为零表示无需等定时器。
  double delay = 0.0;
  // 策略否决只结束本次调度，不在这里清除待提案状态。
  if (!should_propose(delay)) {
    dout(10) << " not proposing" << dendl;
    return true;
  }

  // 零延时直接编码，避免再排一次定时事件。
  if (delay == 0.0) {
    propose_pending();
    return true;
  }

  // delay a bit
  // 首次延迟请求确定触发时间，后来的更新并入同一批且不顺延。
  if (!proposal_timer) {
    /**
       * Callback class used to propose the pending value once the proposal_timer
       * fires up.
       */
    // Monitor 已关闭时包装器会跳过回调体，正常到期则在监视器锁下执行。
    auto do_propose = new C_MonContext{&mon, [this](int r) {
        // 先摘掉正在执行的事件，防止提案入口尝试取消它自身。
        proposal_timer = 0;
        // 只有正常触发才交出当前批次。
        if (r >= 0) {
          propose_pending();
        // 取消或要求重试时结束旧事件，其他负值违反回调约定。
        } else if (r == -ECANCELED || r == -EAGAIN) {
          return;
        } else {
          ceph_abort_msg("bad return value for proposal_timer");
        }
    }};
    dout(10) << " setting proposal_timer " << do_propose
             << " with delay of " << delay << dendl;
    // 定时器与消息分派共用 mon.lock，立即提案和到期回调不会同时取走同一批。
    proposal_timer = mon.timer.add_event_after(delay, do_propose);
  } else {
    dout(10) << " proposal_timer already set" << dendl;
  }
  return true;
}

// 第一轮刷新从本地库读取本服务的提交边界，再让子类应用状态。
void PaxosService::refresh(bool *need_bootstrap)
{
  dout(10) << __func__ << dendl;

  // update cached versions
  // 按服务前缀取首个保留版本，缺键时整数读取返回零。
  auto first_committed = mon.store->get(get_service_name(), first_committed_name);
  // 末版本属于本服务，其他服务独自提交不会推进它。
  auto last_committed = mon.store->get(get_service_name(), last_committed_name);
  // 先替换两端缓存，让升级钩子和状态重放看到同一组边界。
  cached_first_committed = first_committed;
  cached_last_committed = last_committed;

  // 读取随业务事务保存的格式号，缺键沿用默认格式零。
  version_t new_format = get_value("format_version");
  // 比较的是是否变化，格式号变小也会进入钩子。
  if (new_format != format_version) {
    dout(1) << __func__ << " upgraded, format " << format_version << " -> " << new_format << dendl;
    // 钩子运行时成员仍保存旧格式，随后才换成库中值。
    on_upgrade();
  }
  format_version = new_format;

  // 先恢复健康检查再调用子类，允许通过非空指针请求重新引导。
  _update_from_paxos(need_bootstrap);
}

// Monitor 完成所有服务的第一轮刷新后才逐个进入此处。
void PaxosService::post_refresh()
{
  dout(10) << __func__ << dendl;

  // 依赖其他服务新状态的工作先于本服务的提交通知。
  post_paxos_update();

  // After every service has applied this round. Completing waiters in
  // refresh() would ack OSDMonitor before AuthMonitor updated KeyServer,
  // and handle_auth_request() can run on the msgr path immediately.
  // 只在本服务末版本前进时成功通知，重复刷新同一版本不会兑现新等待。
  if (cached_last_committed > last_committed_post_refresh) {
    // 此时其他服务也已应用本轮数据，可以安全地让命令回调发出应答。
    finish_contexts(g_ceph_context, waiting_for_commit, 0);
    // 记录本次已通知的版本，供下次刷新判断是否有新提交。
    last_committed_post_refresh = cached_last_committed;
  }

  // 从节点无法继续本地提案，版本已推进的提交等待者在上面已先获成功。
  if (mon.is_peon()) {
    // 让仍等提案结束的请求重新判断当前角色。
    finish_contexts(g_ceph_context, waiting_for_finished_proposal, -EAGAIN);
    // 未观察到新版本的提交等待者也按重试结束，不能假报写入成功。
    finish_contexts(g_ceph_context, waiting_for_commit, -EAGAIN);
  }
}

// 默认允许提案，按服务启动阶段和共享 Paxos 最近提交时间计算等待秒数。
bool PaxosService::should_propose(double& delay)
{
  // simple default policy: quick startup, then some damping.
  // 初始版本及其紧随的一次更新不做延时合并。
  if (get_last_committed() <= 1) {
    delay = 0.0;
  } else {
    // 用与共享提交时间相同的时钟计算间隔，其他服务的提交也会影响等待。
    utime_t now = ceph_clock_now();
    // 距上次提交已严格超过目标间隔时，仍留出最短合并时间。
    if ((now - paxos.last_commit_time) > g_conf()->paxos_propose_interval)
      delay = (double)g_conf()->paxos_min_wait;
    else
      // 间隔内只等剩余秒数，恰好到达边界时结果为零。
      delay = (double)(g_conf()->paxos_propose_interval + paxos.last_commit_time
		       - now);
  }
  // 返回值表示允许调度，是否立刻执行另由延时决定。
  return true;
}


// 将本服务的待定状态并入共享事务，交给 Paxos 决定何时发起共识。
void PaxosService::propose_pending()
{
  dout(10) << __func__ << dendl;
  // 必须有可交出的批次，且上一批不能仍在等待完成。
  ceph_assert(have_pending);
  ceph_assert(!proposing);
  // 选举决定谁能发起写入，服务还需处在允许准备事务的阶段。
  ceph_assert(mon.is_leader());
  ceph_assert(is_active());

  // 强制提案可能赶在原定时器之前到达，撤销旧事件避免重复编码。
  if (proposal_timer) {
    dout(10) << " canceling proposal_timer " << proposal_timer << dendl;
    // 取消后清空句柄，让下一批可以重新安排延时。
    mon.timer.cancel_event(proposal_timer);
    proposal_timer = NULL;
  }

  /**
   * @note What we contribute to the pending Paxos transaction is
   *	   obtained by calling a function that must be implemented by
   *	   the class implementing us.  I.e., the function
   *	   encode_pending will be the one responsible to encode
   *	   whatever is pending on the implementation class into a
   *	   bufferlist, so we can then propose that as a value through
   *	   Paxos.
   */
  // 多个服务可向同一个尚未发出的 Paxos 事务追加操作。
  MonitorDBStore::TransactionRef t = paxos.get_pending_transaction();

  // 先按保留策略交给子类写全量基线，再编码待定更新。
  if (should_stash_full())
    encode_full(t);

  // 将业务变更和该服务的健康检查写入同一事务。
  _encode_pending(t);
  // 这批状态已被消费，重新激活前不允许后续请求继续修改。
  have_pending = false;

  // 非默认格式随状态一起提交，零值不额外写键。
  if (format_version > 0) {
    t->put(get_service_name(), "format_version", format_version);
  }

  // apply to paxos
  // 从排入共享事务起就阻止本服务再次提案，即使 Paxos 暂未发送。
  proposing = true;
  // 立即提案请求只影响这一次交出。
  need_immediate_propose = false; /* reset whenever we propose */
  /**
   * Callback class used to mark us as active once a proposal finishes going
   * through Paxos.
   *
   * We should wake people up *only* *after* we inform the service we
   * just went active. And we should wake people up only once we finish
   * going active. This is why we first go active, avoiding to wake up the
   * wrong people at the wrong time, such as waking up a C_RetryMessage
   * before waking up a C_Active, thus ending up without a pending value.
   */
  // 共享事务结束时由 Paxos 通知参与该事务的服务。
  class C_Committed : public Context {
    // 回调借用服务对象，随 Paxos 的完成队列一起收尾。
    PaxosService *ps;
  public:
    // 绑定本批次所属服务，避免唤醒同一事务以外的服务。
    explicit C_Committed(PaxosService *p) : ps(p) { }
    // 成功和中断都要解除在途标记，只有成功才继续激活。
    void finish(int r) override {
      // 先清标记，否则激活入口会把本次回调当成仍在提案。
      ps->proposing = false;
      if (r >= 0)
	// 此时 Paxos 可能仍在刷新，激活入口会等到它恢复可用。
	ps->_active();
      // 关闭或重启中断本轮时不创建新批次，其他错误视为内部异常。
      else if (r == -ECANCELED || r == -EAGAIN)
	return;
      else
	ceph_abort_msg("bad return value for C_Committed");
    }
  };
  // 先登记完成回调，确保即使立即发起也能随该事务转入提交队列。
  paxos.queue_pending_finisher(new C_Committed(this));
  // 为合批暂停发送或协议忙时事务仍会保留，多节点提交须等当前 quorum 全员接受。
  paxos.trigger_propose();
}

// 判断是否需要新的全量基线，以便裁剪后仍能从保留历史恢复。
bool PaxosService::should_stash_full()
{
  // 先取最近全量版本号，缺少索引时按零处理。
  version_t latest_full = get_version_latest_full();
  /* @note The first member of the condition is moot and it is here just for
   *	   clarity's sake. The second member would end up returing true
   *	   nonetheless because, in that event,
   *	      latest_full == get_trim_to() == 0.
   */
  // 无基线、基线不高于裁剪目标或版本差严格超限时请求保存。
  return (!latest_full ||
	  (latest_full <= get_trim_to()) ||
	  (get_last_committed() - latest_full > (version_t)g_conf()->paxos_stash_full_interval));
}

// 用全量专用键保存指定版本的内容，和普通版本记录分开。
void PaxosService::put_version_full(MonitorDBStore::TransactionRef t,
				    version_t ver, ceph::buffer::list& bl) {
  // 拼出带版本号的全量键，读取和裁剪沿用同一命名方式。
  std::string key = mon.store->combine_strings(full_prefix_name, ver);
  // 仅向调用者的事务追加写入，索引另行维护。
  t->put(get_service_name(), key, bl);
}

// 将最近全量版本号写入固定索引，读取者据此定位内容。
void PaxosService::put_version_latest_full(MonitorDBStore::TransactionRef t, version_t ver) {
  // 用固定后缀代替具体版本号，后续更新覆盖同一个索引。
  std::string key = mon.store->combine_strings(full_prefix_name, full_latest_name);
  // 写入的是版本号，不能用它替代全量数据。
  t->put(get_service_name(), key, ver);
}

// 按服务前缀和十进制版本键读取内容，向调用者透传存储返回码。
int PaxosService::get_version(version_t ver, ceph::buffer::list& bl) {
  return mon.store->get(get_service_name(), ver, bl);
}

// 根据全量版本号读出基线，缺键等错误由调用者判断。
int PaxosService::get_version_full(version_t ver, ceph::buffer::list& bl) {
  // 重建写入时的全量键，避免误读同版本的普通记录。
  std::string key = mon.store->combine_strings(full_prefix_name, ver);
  return mon.store->get(get_service_name(), key, bl);
}

// 查询全量索引，返回零表示未找到索引或记录值为零。
version_t PaxosService::get_version_latest_full() {
  std::string key = mon.store->combine_strings(full_prefix_name, full_latest_name);
  // 走整数读取接口，将索引内容解码为版本号。
  return mon.store->get(get_service_name(), key);
}

// 按服务内的自定义键读取到空缓冲区，保留底层错误码。
int PaxosService::get_value(const std::string& key, ceph::buffer::list& bl) {
  return mon.store->get(get_service_name(), key, bl);
}

// 读取整数元数据，缺键返回零，其他存储错误会中止进程。
version_t PaxosService::get_value(const std::string& key) {
  return mon.store->get(get_service_name(), key);
}

// Monitor 重置时先重启共享 Paxos，再由各服务清理旧轮次的本地状态。
void PaxosService::restart()
{
  dout(10) << __func__ << dendl;
  // 仍在合批的事件不能跨轮次触发，否则会把旧更新交给新主节点。
  if (proposal_timer) {
    dout(10) << " canceling proposal_timer " << proposal_timer << dendl;
    // 从定时器移除回调后清空本地句柄。
    mon.timer.cancel_event(proposal_timer);
    proposal_timer = 0;
  }

  // 让等激活的请求重新分派，原有写入条件已不再可靠。
  finish_contexts(g_ceph_context, waiting_for_finished_proposal, -EAGAIN);
  // 提交结果尚未被本服务确认，交由各回调按重试语义收尾。
  finish_contexts(g_ceph_context, waiting_for_commit, -EAGAIN);

  // 只有尚未交给 Paxos 的批次需要子类主动丢弃。
  if (have_pending) {
    // 先释放子类维护的待定数据，再撤销可写标记。
    discard_pending();
    have_pending = false;
  }
  // 即使上一批已交出，重启后也不能继续等待旧轮次完成。
  proposing = false;

  // 通用状态清理完毕后再让子类重置其私有状态。
  on_restart();
}

// Monitor 已按选举结果初始化主从角色，但共享 Paxos 可能仍在恢复。
void PaxosService::election_finished()
{
  dout(10) << __func__ << dendl;

  // 旧的提案等待者须在新角色下重新判断能否执行。
  finish_contexts(g_ceph_context, waiting_for_finished_proposal, -EAGAIN);
  // 选举完成不能证明先前写入已提交，仍按重试通知。
  finish_contexts(g_ceph_context, waiting_for_commit, -EAGAIN);

  // make sure we update our state
  // 重新检查激活条件，旧待定状态的丢弃发生在重启路径。
  _active();
}

// 在选举结束或本服务提案完成后建立下一轮可用状态。
void PaxosService::_active()
{
  // 已有本服务提案在途时由其完成回调接续，避免再建一个批次。
  if (is_proposing()) {
    dout(10) << __func__ << " - proposing" << dendl;
    return;
  }
  // Paxos 仍在恢复或刷新时只登记一次本次激活尝试。
  if (!is_active()) {
    dout(10) << __func__ << " - not active" << dendl;
    /**
     * Callback used to make sure we call the PaxosService::_active function
     * whenever a condition is fulfilled.
     *
     * This is used in multiple situations, from waiting for the Paxos to commit
     * our proposed value, to waiting for the Paxos to become active once an
     * election is finished.
     */
    // 用独立回调接续激活，避免把请求重试当成创建待定状态的入口。
    class C_Active : public Context {
      // 保存待激活服务的非拥有指针。
      PaxosService *svc;
    public:
      // 将本次激活绑定到发起等待的服务。
      explicit C_Active(PaxosService *s) : svc(s) {}
      // 只在正常唤醒时复查条件，中断时由后续选举重新驱动。
      void finish(int r) override {
	if (r >= 0)
	  svc->_active();
      }
    };
    // 此处没有客户端请求，回调由共享 Paxos 的激活队列接管。
    wait_for_active_ctx(new C_Active(this));
    return;
  }
  dout(10) << __func__ << dendl;

  // create pending state?
  // 只有主节点创建可供后续写请求修改的状态。
  if (mon.is_leader()) {
    dout(7) << __func__ << " creating new pending" << dendl;
    // 多次进入激活路径时保留已有批次，避免覆盖已准备的更新。
    if (!have_pending) {
      // 先建立健康检查和业务状态，再向可写检查公开这一批。
      _create_pending();
      have_pending = true;
    }

    // 服务尚无已提交版本时先引导初始状态。
    if (get_last_committed() == 0) {
      // create initial state
      // 由具体服务填充首版内容，不能依赖普通请求触发初始化。
      create_initial();
      // 首版也要经过共识，先返回并等待提交后的下一次激活。
      propose_pending();
      return;
    }
  } else {
    dout(7) << __func__ << " we are not the leader, hence we propose nothing!" << dendl;
  }

  // wake up anyone who came in while we were proposing.  note that
  // anyone waiting for the previous proposal to commit is no longer
  // on this list; it is on Paxos's.
  // 此时主节点已有待定状态，重试请求可以重新检查读写条件。
  finish_contexts(g_ceph_context, waiting_for_finished_proposal, 0);

  // 只有主节点能把格式升级作为新写入提交。
  if (mon.is_leader())
    upgrade_format();

  // NOTE: it's possible that this will get called twice if we commit
  // an old paxos value.  Implementations should be mindful of that.
  // 恢复旧提案可能重复激活，子类不能假设每次选举只收到一次通知。
  on_active();
}


// 关闭时停止共享协议事件及本地延时提案，再释放服务等待者。
void PaxosService::shutdown()
{
  // 先撤销 Paxos 收集、接受和租约相关定时器。
  cancel_events();

  // 本服务的合批事件单独登记，需要独立取消。
  if (proposal_timer) {
    dout(10) << " canceling proposal_timer " << proposal_timer << dendl;
    // 清掉事件及句柄，避免回调在服务退出后引用它。
    mon.timer.cancel_event(proposal_timer);
    proposal_timer = 0;
  }

  // 提交等待按重试结束，命令回调不能据此发送成功应答。
  finish_contexts(g_ceph_context, waiting_for_commit, -EAGAIN);
  // 提案等待者若重入分派，会被关闭检查拦下。
  finish_contexts(g_ceph_context, waiting_for_finished_proposal, -EAGAIN);

  // 两类队列均已通知后交由子类清理资源。
  on_shutdown();
}

// 周期性地把允许删除的历史范围作为共享事务交给 Paxos。
void PaxosService::maybe_trim()
{
  // 必须能准备写入，避免在本服务已交出提案时再裁剪。
  if (!is_writeable())
    return;

  // 以当前缓存的首个保留版本作为删除起点。
  const version_t first_committed = get_first_committed();
  // 子类按业务恢复需要给出希望保留的新起点。
  version_t trim_to = get_trim_to();
  dout(20) << __func__ << " " << first_committed << "~" << trim_to << dendl;

  // 目标未越过现有起点时没有可删版本，也避免无符号减法下溢。
  if (trim_to <= first_committed) {
    dout(10) << __func__ << " trim_to " << trim_to << " <= first_committed "
	     << first_committed << dendl;
    return;
  }

  // 删除区间右端不含目标版本，差值即候选版本数。
  version_t to_remove = trim_to - first_committed;
  // 最小批量按版本数计，零表示不要求积攒。
  const version_t trim_min = g_conf().get_val<version_t>("paxos_service_trim_min");
  // 删除收益不足时推迟到后续周期再检查。
  if (trim_min > 0 &&
      to_remove < trim_min) {
    dout(10) << __func__ << " trim_to " << trim_to << " would only trim " << to_remove
	     << " < paxos_service_trim_min " << trim_min << dendl;
    return;
  }

  // 按积压量调整单批删除数，常规上限在大量积压时可被突破。
  to_remove = [to_remove, trim_to, this] {
    const version_t trim_max = g_conf().get_val<version_t>("paxos_service_trim_max");
    // 未设置上限或不足一批时保留原计划。
    if (trim_max == 0 || to_remove < trim_max) {
      return to_remove;
    }
    // 从一倍到不足一点五倍上限时只删除常规一批。
    if (to_remove < trim_max * 1.5) {
      dout(10) << __func__ << " trim to " << trim_to << " would only trim " << to_remove
             << " > paxos_service_trim_max, limiting to " << trim_max
             << dendl;
      return trim_max;
    }
    // 积压达到一点五倍时取积压量与上限的整数平均值，加快追赶。
    const version_t new_trim_max = (trim_max + to_remove) / 2;
    const uint64_t trim_max_multiplier = g_conf().get_val<uint64_t>("paxos_service_trim_max_multiplier");
    // 倍数非零时再限制放大后的批量，零则直接使用平均值。
    if (trim_max_multiplier) {
      return std::min(new_trim_max, trim_max * trim_max_multiplier);
    } else {
      return new_trim_max;
    }
  }();
  // 按实际批量重算保留起点，后续删除和元数据必须采用同一边界。
  trim_to = first_committed + to_remove;

  dout(10) << __func__ << " trimming to " << trim_to << ", " << to_remove << " states" << dendl;
  // 让历史删除与首版本变更一起经共享 Paxos 复制。
  MonitorDBStore::TransactionRef t = paxos.get_pending_transaction();
  // 将新起点之前的普通记录和全量记录加入删除集。
  trim(t, first_committed, trim_to);
  // 在同一事务记录裁剪后仍保留的第一个版本。
  put_first_committed(t, trim_to);
  // 缓存先行推进，后续裁剪可避开已安排的范围，此时事务尚未提交。
  cached_first_committed = trim_to;

  // let the service add any extra stuff
  // 允许子类按实际保留起点补充恢复所需的数据。
  encode_trim_extra(t, trim_to);

  // 请求发送共享事务，若暂不能发送则留给 Paxos 后续调度。
  paxos.trigger_propose();
}

// 把左闭右开的服务版本区间加入事务，不在此处修改首版本索引。
void PaxosService::trim(MonitorDBStore::TransactionRef t,
			version_t from, version_t to)
{
  dout(10) << __func__ << " from " << from << " to " << to << dendl;
  // 调用者应传入非空范围，此处仅断言两端不同。
  ceph_assert(from != to);

  // 每次处理一个版本，到达首个保留版本即停止。
  for (version_t v = from; v < to; ++v) {
    dout(20) << __func__ << " " << v << dendl;
    // 普通版本直接排入删除事务。
    t->erase(get_service_name(), v);

    // 同一版本可能还有全量副本，按独立键检查。
    string full_key = mon.store->combine_strings("full", v);
    // 仅为库中已有的全量副本追加删除操作。
    if (mon.store->exists(get_service_name(), full_key)) {
      dout(20) << __func__ << " " << full_key << dendl;
      t->erase(get_service_name(), full_key);
    }
  }
  // 启用裁剪压缩时为两类键分别附加范围压缩请求。
  if (g_conf()->mon_compact_on_trim) {
    dout(20) << " compacting prefix " << get_service_name() << dendl;
    // 普通版本用十进制字符串界定范围，左边界取起点前一版。
    t->compact_range(get_service_name(), stringify(from - 1), stringify(to));
    // 全量键另带前缀，不能只压缩普通版本所在的键区间。
    t->compact_range(get_service_name(),
		     mon.store->combine_strings(full_prefix_name, from - 1),
		     mon.store->combine_strings(full_prefix_name, to));
  }
}

// 建立本服务下一批业务数据及与之配套的健康检查状态。
void PaxosService::_create_pending() {
  dout(10) << __func__ << dendl;
  // 健康检查属于每批重建的数据，创建时清空待定表。
  health_checks.create_pending();
  dout(30) << __func__ << ": health_checks pending: " << health_checks << dendl;
  // 在通用状态就绪后由子类创建业务草稿。
  create_pending();
}

// 先编码业务操作，再收集子类在编码过程中生成的健康检查。
void PaxosService::_encode_pending(MonitorDBStore::TransactionRef t) {
  dout(10) << __func__ << dendl;
  using ceph::encode;

  auto start = ceph::coarse_mono_clock::now();
  // 子类向同一事务追加版本数据及相应提交边界。
  encode_pending(t);
  auto duration = ceph::coarse_mono_clock::now() - start;
  dout(1) << "encode_pending took " << duration << dendl;

  dout(30) << __func__ << ": health_checks encoding: " << health_checks << dendl;
  // 此时取得本批最终的健康检查，避免提前取到不完整结果。
  auto const& pending = health_checks.get_pending_map();
  ceph::buffer::list bl;
  // 将整张待定表序列化，空表也能覆盖旧告警。
  encode(pending, bl);
  // 各服务共用健康前缀，以服务名区分各自的检查表。
  t->put("health", service_name, bl);
  // 按配置对照已应用的检查表记录变化，日志不随事务原子提交。
  mon.log_health(pending, health_checks.get_map(), t);
}

// 从本地已应用的事务恢复通用健康状态，再交给业务实现追赶版本。
void PaxosService::_update_from_paxos(bool* need_bootstrap)
{
  dout(10) << __func__ << dendl;
  bufferlist bl;
  // 从共享健康前缀取回本服务的检查表。
  mon.store->get("health", service_name, bl);
  // 只有读到内容才解码，空缓冲区不会清除现有表。
  if (bl.length()) {
    auto p = bl.cbegin();
    // 解码替换当前表，并使此前的待定副本失效。
    health_checks.decode(p);
    dout(30) << __func__ << ":  health_checks decoded: " << health_checks << dendl;
  }
  // 透传可空的重新引导标志，由业务实现决定是否需要重建集群视图。
  update_from_paxos(need_bootstrap);
}

// 本服务不能有在途提案，但共享 Paxos 为其他批次更新或写库时仍可准备。
bool PaxosService::is_active() const {
  return
    !is_proposing() &&
    (paxos.is_active() || paxos.is_updating() || paxos.is_writing());
}

// 按本服务的已提交版本和共享 Paxos 的读权限判断能否提供快照。
bool PaxosService::is_readable(version_t ver) const {
  // 未来版本、共享读条件不满足或首版未提交均拒读，本服务正在提案本身不禁止读。
  if (ver > get_last_committed() ||
      !paxos.is_readable(0) ||
      get_last_committed() == 0)
    return false;
  // 传给 Paxos 的零不绑定服务版本，单节点 quorum 可直接通过租约检查。
  return true;
}

// 按阻碍激活的是共享协议还是本服务提案选择回调队列。
void PaxosService::wait_for_active(MonOpRequestRef op, Context *c) {
  if (op)
    op->mark_event(service_name + ":wait_for_active");

  // 没有本服务提案时，等待共享 Paxos 恢复活动状态。
  if (!is_proposing()) {
    paxos.wait_for_active(op, c);
    return;
  }
  // 本服务仍在提案时要等其重新激活，单等共享协议可能过早唤醒。
  wait_for_finished_proposal(op, c);
}

// 区分服务版本落后与共享读权限不足，唤醒后由调用者重查版本。
void PaxosService::wait_for_readable(MonOpRequestRef op, Context *c, version_t ver) {
  /* This is somewhat of a hack. We only do check if a version is readable on
   * PaxosService::dispatch(), but, nonetheless, we must make sure that if that
   * is why we are not readable, then we must wait on PaxosService and not on
   * Paxos; otherwise, we may assert on Paxos::wait_for_readable() if it
   * happens to be readable at that specific point in time.
   */
  if (op)
    op->mark_event(service_name + ":wait_for_readable");

  // 在途提案、版本不足或尚无首版时都优先等待服务重新激活。
  if (is_proposing() ||
      ver > get_last_committed() ||
      get_last_committed() == 0)
    // 队列不保存目标版本，重试后若仍落后会再次排队。
    wait_for_finished_proposal(op, c);
  else {
    if (op)
      op->mark_event(service_name + ":wait_for_readable/paxos");

    // 服务版本已满足时才等共享读条件，避免向已可读的 Paxos 登记等待。
    paxos.wait_for_readable(op, c);
  }
}

// 按本服务批次和底层写条件分流，等待完成不预留写入资格。
void PaxosService::wait_for_writeable(MonOpRequestRef op, Context *c) {
  if (op)
    op->mark_event(service_name + ":wait_for_writeable");

  // 本服务已交出批次时必须先等下一批建立。
  if (is_proposing())
    wait_for_finished_proposal(op, c);
  // 无在途批次但服务还不可写时，沿激活路径等待。
  else if (!is_writeable())
    wait_for_active(op, c);
  else
    // 服务自身已可写时才直接等待底层，此接口要求 Paxos 此刻不可写。
    paxos.wait_for_writeable(op, c);
}

// 取消共享 Paxos 的协议定时事件，服务自己的延时事件由调用方处理。
void PaxosService::cancel_events() {
  paxos.cancel_events();
}


// 仅允许可写的主节点修改本轮尚未提交的健康检查。
health_check_map_t& PaxosService::get_health_checks_pending_writeable() {
  return health_checks.get_pending_map_writeable();
}

// 对外只提供当前已应用的健康检查，隔离仍在准备的变更。
health_check_map_t const& PaxosService::get_health_checks() const {
  return health_checks.get_map();
}
