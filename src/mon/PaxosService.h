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

#ifndef CEPH_PAXOSSERVICE_H
#define CEPH_PAXOSSERVICE_H

#include <set>
#include <string>
#include <vector>

#include "health_check.h"
#include "MonitorDBStore.h"
#include "PaxosMap.h"
#include "MonOpRequest.h"

class Monitor;
class Paxos;
class Context;

/**
 * A Paxos Service is an abstraction that easily allows one to obtain an
 * association between a Monitor and a Paxos class, in order to implement any
 * service.
 */
// 各 Monitor 服务各自维护业务版本和待定状态，通过同一个 Paxos 复制事务。
class PaxosService {
  /**
   * @defgroup PaxosService_h_class Paxos Service
   * @{
   */
 public:
  /**
   * The Monitor to which this class is associated with
   */
  // 借用所属 Monitor，分派、定时器和提交回调通过它的锁串行修改服务状态。
  Monitor &mon;
  /**
   * The Paxos instance to which this class is associated with
   */
  // 共享协议实例负责合并各服务事务、收集接受消息并驱动刷新。
  Paxos &paxos;
  /**
   * Our name. This will be associated with the class implementing us, and will
   * be used mainly for store-related operations.
   */
  // 服务名既是业务键前缀，也是公共健康检查前缀下的键。
  std::string service_name;
  /**
   * If we are or have queued anything for proposal, this variable will be true
   * until our proposal has been finished.
   */
  // 本批交给 Paxos 后置位，等待发送期间也算在途，完成或重启时清除。
  bool proposing = false;

  // 准备更新时可要求跳过合批等待，交出提案时复位。
  bool need_immediate_propose = false;

protected:
  /**
   * Services implementing us used to depend on the Paxos version, back when
   * each service would have a Paxos instance for itself. However, now we only
   * have a single Paxos instance, shared by all the services. Each service now
   * must keep its own version, if so they wish. This variable should be used
   * for that purpose.
   */
  // 留给子类独立记账，基类判断可读性使用下方缓存的提交版本。
  version_t service_version = 0;

private:
  /**
   * Event callback responsible for proposing our pending value once a timer 
   * runs out and fires.
   */
  // 指向本服务唯一的延时提案事件，空指针表示没有登记事件。
  Context *proposal_timer = nullptr;
  /**
   * If the implementation class has anything pending to be proposed to Paxos,
   * then have_pending should be true; otherwise, false.
   */
  // 主节点已建好可修改的批次即可置位，即使还没有请求写入。
  bool have_pending = false;

protected:
  /**
   * format of our state in RocksDB, 0 for default
   */
  // 本服务存储编码的格式号，零表示默认格式，与业务版本分开。
  version_t format_version = 0;

  /**
   * health checks for this service
   */
  // 分开保存已应用与待定的健康检查，随服务事务一起更新。
  PaxosMap<Monitor, PaxosService, health_check_map_t> health_checks;

  /**
   * The pending health check map. Only callable by the service itself.
   */
  // 子类只在主节点可写时取得待定表的可修改引用。
  health_check_map_t& get_health_checks_pending_writeable();

public:
  /**
   * The current (i.e. not pending) health check map.
   */
  // 返回已应用的只读表，供其他服务汇总健康状态。
  health_check_map_t const& get_health_checks() const;

  /**
   * @defgroup PaxosService_h_callbacks Callback classes
   * @{
   */
  /**
   * Retry dispatching a given service message
   *
   * This callback class is used when we had to wait for some condition to
   * become true while we were dispatching it.
   *
   * For instance, if the message's version isn't readable, according to Paxos,
   * then we must wait for it to become readable. So, we just queue an
   * instance of this class onto the Paxos::wait_for_readable function, and
   * we will retry the whole dispatch again once the callback is fired.
   */
  // 等待读写条件的请求保留原始上下文，唤醒时重新经过完整分派。
  class C_RetryMessage : public C_MonOp {
    // 借用原服务，确保重试时仍使用该服务的版本边界。
    PaxosService *svc;
  public:
    // 请求引用存入基类，排队期间消息不会随当前分派返回而释放。
    C_RetryMessage(PaxosService *s, MonOpRequestRef op_) :
      C_MonOp(op_), svc(s) { }
    // 根据等待结果决定重试、放弃或报告异常完成码。
    void _finish(int r) override {
      // 正常唤醒和要求重试都只表示可以重查，不能沿用排队前的角色。
      if (r == -EAGAIN || r >= 0)
	svc->dispatch(op);
      // 取消时停止分派，回调销毁后释放持有的请求引用。
      else if (r == -ECANCELED)
        return;
      else
	// 未约定的负值无法安全地转成重试。
	ceph_abort_msg("bad C_RetryMessage return value");
    }
  };

  // 将预先构造的回复保留到回调成功，失败时不代替请求方重试。
  class C_ReplyOp : public C_MonOp {
    // 借用 Monitor 的回复通道处理本地和代理请求。
    Monitor &mon;
    // 保留原请求供发送时查找连接和路由。
    MonOpRequestRef op;
    // 持有回复消息，成功时转交发送方，未发送则随回调释放。
    MessageRef reply;
  public:
    // 从服务取得回复通道，同时让基类跟踪请求的等待结果。
    C_ReplyOp(PaxosService *s, MonOpRequestRef o, MessageRef r) :
      C_MonOp(o), mon(s->mon), op(o), reply(r) { }
    // 只在非负完成码下交出回复所有权。
    void _finish(int r) override;
  };

  /**
   * @}
   */

  /**
   * @param mn A Monitor instance
   * @param p A Paxos instance
   * @param name Our service's name.
   */
  // 绑定已有 Monitor 和共享 Paxos，并让健康表通过本服务检查写权限。
  PaxosService(Monitor &mn, Paxos &p, std::string name) 
    : mon(mn), paxos(p), service_name(std::move(name)), health_checks(mn, *this)
  {
  }

  // 允许经基类释放具体服务，事件和等待队列由关闭流程提前收尾。
  virtual ~PaxosService() {}

  /**
   * Get the service's name.
   *
   * @returns The service's name.
   */
  // 返回服务持有的名称引用，供存储操作选择命名空间。
  const std::string& get_service_name() const { return service_name; }

  /**
   * Get the store prefixes we utilize
   */
  // 向调用方已有集合追加本服务使用的前缀，子类可补充其他前缀。
  virtual void get_store_prefixes(std::set<std::string>& s) const {
    s.insert(service_name);
  }
  
  // i implement and you ignore
  /**
   * Informs this instance that it should consider itself restarted.
   *
   * This means that we will cancel our proposal_timer event, if any exists.
   */
  // 在协议重置后取消延时事件、通知重试并丢弃尚未交出的批次。
  void restart();
  /**
   * Informs this instance that an election has finished.
   *
   * This means that we will invoke a PaxosService::discard_pending while
   * setting have_pending to false (basically, ignore our pending state) and
   * we will then make sure we obtain a new state.
   *
   * Our state shall be updated by PaxosService::_active if the Paxos is
   * active; otherwise, we will wait for it to become active by adding a 
   * PaxosService::C_Active callback to it.
   */
  // 选举结束后按新角色尝试激活，旧批次由 restart 清理。
  void election_finished();
  /**
   * Informs this instance that it is supposed to shutdown.
   *
   * Basically, it will instruct Paxos to cancel all events/callbacks and then
   * will cancel the proposal_timer event if any exists.
   */
  // 停止事件并结束等待，再调用子类关闭钩子。
  void shutdown();

private:
  /**
   * Update our state by updating it from Paxos, and then creating a new
   * pending state if need be.
   *
   * @remarks We only create a pending state we our Monitor is the Leader.
   *
   * @pre Paxos is active
   * @post have_pending is true if our Monitor is the Leader and Paxos is
   *	   active
   */
  // 选举或提案结束后检查共享协议进度，主节点先准备新批次再唤醒请求。
  void _active();

  // 先初始化待定健康表，再让子类创建业务状态。
  void _create_pending();

  // 把业务更新和最终健康检查编码到调用方提供的同一事务。
  void _encode_pending(MonitorDBStore::TransactionRef t);

  // 先恢复健康检查，再让子类应用状态并按需请求重新引导。
  void _update_from_paxos(bool* need_bootstrap);

public:
  /**
   * Propose a new value through Paxos.
   *
   * This function should be called by the classes implementing 
   * PaxosService, in order to propose a new value through Paxos.
   *
   * @pre The implementation class implements the encode_pending function.
   * @pre have_pending is true
   * @pre Our monitor is the Leader
   * @pre Paxos is active
   * @post Cancel the proposal timer, if any
   * @post have_pending is false
   * @post propose pending value through Paxos
   *
   * @note This function depends on the implementation of encode_pending on
   *	   the class that is implementing PaxosService
   */
  // 主节点把已准备的批次交给 Paxos，返回时仍可能在等待合批或提交。
  void propose_pending();

  /**
   * Let others request us to propose.
   *
   * At the moment, this is just a wrapper to propose_pending() with an
   * extra check for is_writeable(), but it's a good practice to dissociate
   * requests for proposals from direct usage of propose_pending() for
   * future use -- we might want to perform additional checks or put a
   * request on hold, for instance.
   */
  // 允许其他服务请求本服务立即交出当前批次。
  void request_proposal() {
    // 调用者必须确认目标已有可写批次，这里不会替它排队等待。
    ceph_assert(is_writeable());

    // 直接走提案入口，撤掉此前为同一批安排的延时。
    propose_pending();
  }
  /**
   * Request service @p other to perform a proposal.
   *
   * We could simply use the function above, requesting @p other directly,
   * but we might eventually want to do something to the request -- say,
   * set a flag stating we're waiting on a cross-proposal to be finished.
   */
  // 在跨服务更新中要求指定的另一个服务交出它自己的批次。
  void request_proposal(PaxosService *other) {
    // 目标必须存在且可写，不能凭发起方自身的状态推断。
    ceph_assert(other != NULL);
    ceph_assert(other->is_writeable());

    // 通过目标服务的公开入口触发，完成通知仍归目标服务管理。
    other->request_proposal();
  }

  /**
   * Dispatch a message by passing it to several different functions that are
   * either implemented directly by this service, or that should be implemented
   * by the class implementing this service.
   *
   * @param m A message
   * @returns 'true' on successful dispatch; 'false' otherwise.
   */
  // 返回真表示本次分派已接手，可能只完成了转发、丢弃或排队。
  bool dispatch(MonOpRequestRef op);

  // 第一轮读取已提交状态，非空参数允许子类向 Monitor 报告需要重新引导。
  void refresh(bool *need_bootstrap);
  // 所有服务完成第一轮后再处理跨服务依赖并通知等待者。
  void post_refresh();

  /**
   * @defgroup PaxosService_h_override_funcs Functions that should be
   *					     overridden.
   *
   * These functions should be overridden at will by the class implementing
   * this service.
   * @{
   */
  /**
   * Create the initial state for your system.
   *
   * In some of ours the state is actually set up elsewhere so this does
   * nothing.
   */
  // 主节点发现服务版本为零时调用，子类向首个批次填入初始内容。
  virtual void create_initial() = 0;

  /**
   * Query the Paxos system for the latest state and apply it if it's newer
   * than the current Monitor state.
   */
  // 依据刷新后的版本边界应用业务数据，启动时可能没有可写的引导标志。
  virtual void update_from_paxos(bool *need_bootstrap) = 0;

  /**
   * Hook called after all services have refreshed their state from paxos
   *
   * This is useful for doing any update work that depends on other
   * service's having up-to-date state.
   */
  // 此时可读取其他服务本轮已应用的状态，无需假设其后置钩子已完成。
  virtual void post_paxos_update() {}

  /**
   * Init on startup
   *
   * This is called on mon startup, after all of the PaxosService instances'
   * update_from_paxos() methods have been called
   */
  // Monitor 在初始化共享 Paxos 后先调用各服务的初始化钩子，再统一刷新。
  virtual void init() {}

  /**
   * Create the pending state.
   *
   * @invariant This function is only called on a Leader.
   * @remarks This created state is then modified by incoming messages.
   * @remarks Called at startup and after every Paxos ratification round.
   */
  // 为主节点准备下一批可修改的业务状态，调用时可写标记尚未置位。
  virtual void create_pending() = 0;

  /**
   * Encode the pending state into a ceph::buffer::list for ratification and
   * transmission as the next state.
   *
   * @invariant This function is only called on a Leader.
   *
   * @param t The transaction to hold all changes.
   */
  // 向共享事务追加服务数据和版本元信息，实际发送由基类协调。
  virtual void encode_pending(MonitorDBStore::TransactionRef t) = 0;

  /**
   * Discard the pending state
   *
   * @invariant This function is only called on a Leader.
   *
   * @remarks This function is NOT overridden in any of our code, but it is
   *	      called in PaxosService::election_finished if have_pending is
   *	      true.
   */
  // 重启时若仍有未交出的批次，子类在这里清理自己的待定数据。
  virtual void discard_pending() { }

  /**
   * Look at the query; if the query can be handled without changing state,
   * do so.
   *
   * @param m A query message
   * @returns 'true' if the query was handled (e.g., was a read that got
   *	      answered, was a state change that has no effect); 'false' 
   *	      otherwise.
   */
  // 在可读节点上预处理，返回真即结束分派，返回假才检查主节点身份。
  virtual bool preprocess_query(MonOpRequestRef op) = 0;

  /**
   * Apply the message to the pending state.
   *
   * @invariant This function is only called on a Leader.
   *
   * @param m An update message
   * @returns 'true' if the pending state should be proposed; 'false' otherwise.
   */
  // 仅主节点在服务可写时调用，返回真才继续决定何时提案。
  virtual bool prepare_update(MonOpRequestRef op) = 0;
  /**
   * @}
   */

  /**
   * Determine if the Paxos system should vote on pending, and if so how long
   * it should wait to vote.
   *
   * @param[out] delay The wait time, used so we can limit the update traffic
   *		       spamming.
   * @returns 'true' if the Paxos system should propose; 'false' otherwise.
   */
  // 返回值决定本次是否调度，允许调度时用引用传出等待秒数。
  virtual bool should_propose(double &delay);

  /**
   * force an immediate propose.
   *
   * This is meant to be called from prepare_update(op).
   */
  // 供准备更新时设置一次性请求，实际提案仍由分派路径发起。
  void force_immediate_propose() {
    // 仅记录意图，准备更新还须返回真才能走立即提案分支。
    need_immediate_propose = true;
  }

  /**
   * @defgroup PaxosService_h_courtesy Courtesy functions
   *
   * Courtesy functions, in case the class implementing this service has
   * anything it wants/needs to do at these times.
   * @{
   */
  /**
   * This is called when the Paxos state goes to active.
   *
   * On the peon, this is after each election.
   * On the leader, this is after each election, *and* after each completed
   * proposal.
   *
   * @note This function may get called twice in certain recovery cases.
   */
  // 激活收尾时调用，恢复先前接受的值可能使本钩子重复执行。
  virtual void on_active() { }

  /**
   * This is called when we are shutting down
   */
  // 服务关闭时释放子类资源，此时通用等待队列已经收到通知。
  virtual void on_shutdown() {}

  /**
   * this is called when activating on the leader
   *
   * it should conditionally upgrade the on-disk format by proposing a transaction
   */
  // 主节点激活时检查是否需要提出持久格式升级。
  virtual void upgrade_format() { }

  /**
   * this is called when we detect the store has just upgraded underneath us
   */
  // 刷新发现库中格式号改变时调用，此时成员仍保留旧值。
  virtual void on_upgrade() {}

  /**
   * Called when the Paxos system enters a Leader election.
   *
   * @remarks It's a courtesy method, in case the class implementing this
   *	      service has anything it wants/needs to do at that time.
   */
  // 通用提案状态重置后让子类清理旧轮次的私有状态。
  virtual void on_restart() { }
  /**
   * @}
   */

  /**
   * Tick.
   */
  // Monitor 周期调用，子类若要发起写入仍需检查当前角色和服务状态。
  virtual void tick() {}

  /**
   * @defgroup PaxosService_h_store_keys Set of keys that are usually used on
   *					 all the services implementing this
   *					 class, and, being almost the only keys
   *					 used, should be standardized to avoid
   *					 mistakes.
   * @{
   */
  // 记录最新提交的服务版本，刷新时用它判断读取进度。
  const std::string last_committed_name{"last_committed"};
  // 记录裁剪后首个保留版本，首次写末版本时同时初始化。
  const std::string first_committed_name{"first_committed"};
  // 全量基线使用独立前缀，避免与普通版本键冲突。
  const std::string full_prefix_name{"full"};
  // 与全量前缀组合成固定索引键，其值是最近全量版本号。
  const std::string full_latest_name{"latest"};
  /**
   * @}
   */

 private:
  /**
   * @defgroup PaxosService_h_version_cache Variables holding cached values
   *                                        for the most used versions (first
   *                                        and last committed); we only have
   *                                        to read them when the store is
   *                                        updated, so in-between updates we
   *                                        may very well use cached versions
   *                                        and avoid the overhead.
   * @{
   */
  // 缓存保留区间左端，裁剪排入事务时即提前推进，刷新时再从库中读取。
  version_t cached_first_committed = 0;
  // 缓存本服务末版本，零表示还不能提供首版读取。
  version_t cached_last_committed = 0;
  // 记录后置刷新已通知到的末版本，防止同一版本重复兑现提交等待。
  version_t last_committed_post_refresh = 0;
  /**
   * @}
   */

  /**
   * Callback list to be used for waiting for the next proposal to commit.
   */
  // 本服务版本前进且各服务已应用后才成功完成这批回调。
  std::vector<Context*> waiting_for_commit;

  /**
   * Callback list to be used whenever we are running a proposal through
   * Paxos. These callbacks will be awaken whenever the said proposal
   * finishes **and** the PaxosService is active.
   */
  // 保存等待本服务重新激活的回调，和等待提交应答的队列分开。
  std::vector<Context*> waiting_for_finished_proposal;

 public:

  /**
   * Check if we are proposing a value through Paxos
   *
   * @returns true if we are proposing; false otherwise.
   */
  // 查询是否已向共享事务交出批次，单纯设置延时器不会置位。
  bool is_proposing() const {
    return proposing;
  }

  /**
   * Check if we are in the Paxos ACTIVE state.
   *
   * @note This function is a wrapper for Paxos::is_active
   *
   * @returns true if in state ACTIVE; false otherwise.
   */
  // 本服务无在途提案且共享协议处于活动、更新或写库阶段时成立。
  bool is_active() const;

  /**
   * Check if we are readable.
   *
   * This mirrors on the paxos check, except that we also verify that
   *
   *  - the client hasn't seen the future relative to this PaxosService
   *  - this service isn't proposing.
   *  - we have committed our initial state (last_committed > 0)
   *
   * @param ver The version we want to check if is readable
   * @returns true if it is readable; false otherwise
   */
  // 版本零仅省去最低版本要求，仍须有首版且 Paxos 可读，提案本身不挡读。
  bool is_readable(version_t ver = 0) const;

  /**
   * Check if we are writeable.
   *
   * We consider to be writeable iff:
   *
   *  - we are not proposing a new version;
   *  - we are ready to be written to -- i.e., we have a pending value.
   *  - paxos is (active or updating or writing or refresh)
   *
   * @returns true if writeable; false otherwise
   */
  // 可写表示可修改已有批次，共享协议处于刷新阶段时不成立。
  bool is_writeable() const {
    // 仅主节点在激活时建立待定状态，交出后必须等下一批。
    return is_active() && have_pending;
  }

  /**
   * Wait for a proposal to commit and for committed state to be applied.
   *
   * The proposal may not be signaled yet. This queues @p c to run from
   * post_refresh() after every PaxosService has run _update_from_paxos()
   * for that round — not merely after the store write. Completing waiters
   * earlier would let a client observe the ack (e.g. osd new) and use the
   * new value (cephx as osd.N) while KeyServer is still at the previous version.
   *
   * @param c The callback to be awaken once the proposal is committed
   *          and applied.
   */
  // 将回调交给本服务等待版本推进，可在发起提案前登记。
  void wait_for_commit(MonOpRequestRef op, Context *c) {
    // 请求可空，仅用于跟踪等待位置，不参与提交条件判断。
    if (op)
      op->mark_event(service_name + ":wait_for_commit");
    // 按服务统一登记，回调本身没有绑定目标版本号。
    waiting_for_commit.push_back(c);
  }

  /**
   * Wait for a proposal to finish and PaxosService to become active.
   *
   * Add a callback to be awaken whenever our current proposal finishes being
   * proposed through Paxos.
   *
   * @param c The callback to be awaken once the proposal is finished.
   */
  // 等待本服务结束提案并重新激活，适合届时重查请求条件。
  void wait_for_finished_proposal(MonOpRequestRef op, Context *c) {
    if (op)
      op->mark_event(service_name + ":wait_for_finished_proposal");
    // 即使没有关联请求，也要把回调保留到激活或中断。
    waiting_for_finished_proposal.push_back(c);
  }


  /**
   * Wait for us to become active
   *
   * @param c The callback to be awaken once we become active.
   */
  // 根据是否有本服务提案在途，把回调交给服务或共享协议。
  void wait_for_active(MonOpRequestRef op, Context *c);
  // 内部激活没有客户端请求，仍复用同一套队列选择规则。
  void wait_for_active_ctx(Context *c) {
    MonOpRequestRef o;
    wait_for_active(o, c);
  }

  /**
   * Wait for us to become readable
   *
   * @param c The callback to be awaken once we become active.
   * @param ver The version we want to wait on.
   */
  // 等待最低服务版本或共享读条件，回调需要再次验证可读性。
  void wait_for_readable(MonOpRequestRef op, Context *c, version_t ver = 0);

  // 无请求的等待者也要传递最低版本，以便选对队列。
  void wait_for_readable_ctx(Context *c, version_t ver = 0) {
    MonOpRequestRef o; // will initialize the shared_ptr to NULL
    wait_for_readable(o, c, ver);
  }

  /**
   * Wait for us to become writeable
   *
   * @param c The callback to be awaken once we become writeable.
   */
  // 等待可写条件变化，调用方须在唤醒后复查主节点身份和批次。
  void wait_for_writeable(MonOpRequestRef op, Context *c);
  // 供没有关联消息的内部工作等待写入机会。
  void wait_for_writeable_ctx(Context *c) {
    MonOpRequestRef o;
    wait_for_writeable(o, c);
  }

  
  /**
   * @defgroup PaxosService_h_Trim Functions for trimming states
   * @{
   */
  /**
   * trim service states if appropriate
   *
   * Called at same interval as tick()
   */
  // 周期检查是否可裁剪，根据版本积压量决定本轮删除规模。
  void maybe_trim();

  /**
   * Auxiliary function to trim our state from version @p from to version
   * @p to, not including; i.e., the interval [from, to[
   *
   * @param t The transaction to which we will add the trim operations.
   * @param from the lower limit of the interval to be trimmed
   * @param to the upper limit of the interval to be trimmed (not including)
   */
  // 向事务追加从起点到终点之前的删除，保留终点版本本身。
  void trim(MonitorDBStore::TransactionRef t, version_t from, version_t to);

  /**
   * encode service-specific extra bits into trim transaction
   *
   * @param tx transaction
   * @param first new first_committed value
   */
  // 子类可按实际保留的首版本补写与裁剪配套的业务数据。
  virtual void encode_trim_extra(MonitorDBStore::TransactionRef tx,
				 version_t first) {}

  /**
   * Get the version we should trim to.
   *
   * Should be overloaded by service if it wants to trim states.
   *
   * @returns the version we should trim to; if we return zero, it should be
   *	      assumed that there's no version to trim to.
   */
  // 返回希望保留的首版本，默认零使通用裁剪路径直接退出。
  virtual version_t get_trim_to() const {
    return 0;
  }

  /**
   * @}
   */
  /**
   * @defgroup PaxosService_h_Stash_Full
   * @{
   */
  // 判断本次编码前是否需要补全量基线，子类可自定义保存策略。
  virtual bool should_stash_full();
  /**
   * Encode a full version on @p t
   *
   * @note We force every service to implement this function, since we strongly
   *	   desire the encoding of full versions.
   * @note Services that do not trim their state, will be bound to only create
   *	   one full version. Full version stashing is determined/controlled by
   *	   trimming: we stash a version each time a trim is bound to erase the
   *	   latest full version.
   *
   * @param t Transaction on which the full version shall be encoded.
   */
  // 由子类选择全量表示并写入指定事务，不需要全量记录的服务可留空。
  virtual void encode_full(MonitorDBStore::TransactionRef t) = 0;

  /**
   * @}
   */

  /**
   * Cancel events.
   *
   * @note This function is a wrapper for Paxos::cancel_events
   */
  // 取消共享协议的定时事件，本服务的延时提案另行取消。
  void cancel_events();

  /**
   * @defgroup PaxosService_h_store_funcs Back storage interface functions
   * @{
   */
  /**
   * @defgroup PaxosService_h_store_modify Wrapper function interface to access
   *					   the back store for modification
   *					   purposes
   * @{
   */
  // 将保留区间左端写入事务，调用者负责维护相应缓存。
  void put_first_committed(MonitorDBStore::TransactionRef t, version_t ver) {
    t->put(get_service_name(), first_committed_name, ver);
  }
  /**
   * Set the last committed version to @p ver
   *
   * @param t A transaction to which we add this put operation
   * @param ver The last committed version number being put
   */
  // 将业务版本上界写入事务，内存末版本等刷新时才更新。
  void put_last_committed(MonitorDBStore::TransactionRef t, version_t ver) {
    t->put(get_service_name(), last_committed_name, ver);

    /* We only need to do this once, and that is when we are about to make our
     * first proposal. There are some services that rely on first_committed
     * being set -- and it should! -- so we need to guarantee that it is,
     * specially because the services itself do not do it themselves. They do
     * rely on it, but they expect us to deal with it, and so we shall.
     */
    // 尚无首版本时用同一版本初始化两端，避免首次提交只留下上界。
    if (!get_first_committed())
      put_first_committed(t, ver);
  }
  /**
   * Put the contents of @p bl into version @p ver
   *
   * @param t A transaction to which we will add this put operation
   * @param ver The version to which we will add the value
   * @param bl A ceph::buffer::list containing the version's value
   */
  // 在服务前缀下用版本号作键，内容的编码由子类决定。
  void put_version(MonitorDBStore::TransactionRef t, version_t ver,
		   ceph::buffer::list& bl) {
    t->put(get_service_name(), ver, bl);
  }
  /**
   * Put the contents of @p bl into a full version key for this service, that
   * will be created with @p ver in mind.
   *
   * @param t The transaction to which we will add this put operation
   * @param ver A version number
   * @param bl A ceph::buffer::list containing the version's value
   */
  // 按指定版本保存全量数据，不自动更新最新全量索引。
  void put_version_full(MonitorDBStore::TransactionRef t,
			version_t ver, ceph::buffer::list& bl);
  /**
   * Put the version number in @p ver into the key pointing to the latest full
   * version of this service.
   *
   * @param t The transaction to which we will add this put operation
   * @param ver A version number
   */
  // 将最新全量索引指向已安排保存的基线版本。
  void put_version_latest_full(MonitorDBStore::TransactionRef t, version_t ver);
  /**
   * Put the contents of @p bl into the key @p key.
   *
   * @param t A transaction to which we will add this put operation
   * @param key The key to which we will add the value
   * @param bl A ceph::buffer::list containing the value
   */
  // 追加自定义键的原始缓冲区，随传入事务统一提交。
  void put_value(MonitorDBStore::TransactionRef t,
		 const std::string& key, ceph::buffer::list& bl) {
    t->put(get_service_name(), key, bl);
  }

  /**
   * Put integer value @v into the key @p key.
   *
   * @param t A transaction to which we will add this put operation
   * @param key The key to which we will add the value
   * @param v An integer
   */
  // 追加整数元数据，读取时使用相应的整数解码接口。
  void put_value(MonitorDBStore::TransactionRef t,
		 const std::string& key, version_t v) {
    t->put(get_service_name(), key, v);
  }

  /**
   * @}
   */

  /**
   * @defgroup PaxosService_h_store_get Wrapper function interface to access
   *					the back store for reading purposes
   * @{
   */

  /**
   * @defgroup PaxosService_h_version_cache Obtain cached versions for this
   *                                        service.
   * @{
   */
  /**
   * Get the first committed version
   *
   * @returns Our first committed version (that is available)
   */
  // 返回缓存的保留起点，可能已计入尚未提交的裁剪。
  version_t get_first_committed() const{
    return cached_first_committed;
  }
  /**
   * Get the last committed version
   *
   * @returns Our last committed version
   */
  // 返回最近刷新所得的服务末版本，不包含已准备但尚未应用的更新。
  version_t get_last_committed() const{
    return cached_last_committed;
  }

  /**
   * @}
   */

  /**
   * Get the contents of a given version @p ver
   *
   * @param ver The version being obtained
   * @param bl The ceph::buffer::list to be populated
   * @return 0 on success; <0 otherwise
   */
  // 按普通版本键读取到空缓冲区，调用方负责检查返回码并解码。
  virtual int get_version(version_t ver, ceph::buffer::list& bl);
  /**
   * Get the contents of a given full version of this service.
   *
   * @param ver A version number
   * @param bl The ceph::buffer::list to be populated
   * @returns 0 on success; <0 otherwise
   */
  // 按全量键读取指定版本，找不到时由调用方决定如何恢复。
  virtual int get_version_full(version_t ver, ceph::buffer::list& bl);
  /**
   * Get the latest full version number
   *
   * @returns A version number
   */
  // 读取最近全量基线的版本索引，缺键返回零。
  version_t get_version_latest_full();

  /**
   * Get a value from a given key.
   *
   * @param[in] key The key
   * @param[out] bl The ceph::buffer::list to be populated with the value
   */
  // 将服务内指定键的内容读入空缓冲区，保留底层错误码。
  int get_value(const std::string& key, ceph::buffer::list& bl);
  /**
   * Get an integer value from a given key.
   *
   * @param[in] key The key
   */
  // 将指定键解码为整数，缺键视为零，其他读取错误会中止进程。
  version_t get_value(const std::string& key);

  /**
   * @}
   */
  /**
   * @}
   */
};

#endif
