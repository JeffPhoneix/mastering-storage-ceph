// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sleep.hh>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive_ptr.hpp>

#include "osd/osd_op_util.h"
#include "crimson/net/Connection.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/pg_activation_blocker.h"
#include "crimson/osd/pg_map.h"
#include "crimson/osd/request_orderer.h"
#include "crimson/osd/scrub/pg_scrubber.h"
#include "crimson/common/type_helpers.h"
#include "crimson/common/utility.h"
#include "messages/MOSDOp.h"

namespace crimson::osd {
class PG;
class OSD;
class ShardServices;

// 一条客户端消息可在同一 PG 上重排多次，连接和最终完成通知由请求本身持有。
class ClientRequest final
  : public PhasedOperationT<ClientRequest>,
    public RemoteOperation
{
  // Initially set to primary core, updated to pg core after with_pg()
  // 初始指向接收侧服务，进入 with_pg 后只使用目标 PG 所在核的服务。
  ShardServices *shard_services = nullptr;

  // must be after conn due to ConnectionPipeline's life-time
  // 保留原消息及子操作的输入输出，供重排和组装回复使用。
  Ref<MOSDOp> m;
  // 结合当前映射解析整组操作的读写属性，供副本准入和对象选锁使用。
  OpInfo op_info;
  // 跨重排共用，摘链时兑现，此时旧实例的清理回调仍可能在运行。
  seastar::promise<> on_complete;
  // 每启动一次 PG 执行就取走一个序号，从零开始。
  unsigned instance_id = 0;
  // 用单调时钟从构造时计时，重排不重置起点。
  std::chrono::time_point<std::chrono::steady_clock> begin_time;

public:
  // 返回发送方使用的映射版本，和下方要求等待的最低版本分开。
  epoch_t get_epoch_sent_at() const {
    return m->get_map_epoch();
  }

  // 判断复合请求是否可能修改对象，即使其中也含读操作。
  bool may_write() const { return op_info.may_write(); }
  // 标识可能改变缓存状态的操作，副本读必须排除它们。
  bool may_cache() const { return op_info.may_cache(); }
  // 读属性也可能出现在需要独占锁的读改写请求中。
  bool may_read() const { return op_info.may_read(); }
  // 通用调用方只能借用本请求持有的 MOSDOp。
  template <typename T>
  T* get_req() const {
    static_assert(std::is_same_v<T, MOSDOp>);
    return m.get();
  }

  /**
   * instance_handle_t
   *
   * Client request is, at present, the only Operation which can be requeued.
   * This is, mostly, fine.  However, reusing the PipelineHandle or
   * BlockingEvent structures before proving that the prior instance has stopped
   * can create hangs or crashes due to violations of the BlockerT and
   * PipelineHandle invariants.
   *
   * To solve this, we create an instance_handle_t which contains the events
   * for the portion of execution that can be rerun as well as the
   * PipelineHandle.  ClientRequest::with_pg_int grabs a reference to the current
   * instance_handle_t and releases its PipelineHandle in the finally block.
   * On requeue, we create a new instance_handle_t with a fresh PipelineHandle
   * and events tuple and use it and use it for the next invocation of
   * with_pg_int.
   */
  // 连接排队和查找 PG 只经历一次，这些事件跨重排保留。
  std::tuple<
    StartEvent,
    ConnectionPipeline::AwaitActive::BlockingEvent,
    ConnectionPipeline::AwaitMap::BlockingEvent,
    OSD_OSDMapGate::OSDMapBlocker::BlockingEvent,
    ConnectionPipeline::GetPGMapping::BlockingEvent,
    PerShardPipeline::CreateOrWaitPG::BlockingEvent,
    PGMap::PGCreationBlockingEvent,
    CompletionEvent
  > tracking_events;

  // 将可重复执行的阶段与请求分开，让旧回调仍能清理自己的排队状态。
  class instance_handle_t : public boost::intrusive_ref_counter<instance_handle_t> {
  public:
    // intrusive_ptr because seastar::lw_shared_ptr includes a cpu debug check
    // that we will fail since the core on which we allocate the request may not
    // be the core on which we perform with_pg_int.  This is harmless, since we
    // don't leave any references on the source core, so we just bypass it by using
    // intrusive_ptr instead.
    // 跨核移交后由目标核持有，旧轮次清理期间也能单独保活。
    using ref_t = boost::intrusive_ptr<instance_handle_t>;
    // 进入对象路径才绑定排序对象，维持各阶段所用流水线的寿命。
    std::optional<ObjectContextLoader::Orderer> obc_orderer;
    // 记录本轮所在阶段，退出时不能借用新一轮的句柄。
    PipelineHandle handle;
    // 同一个取消源覆盖按对象排队和等待调度配额两个窗口。
    seastar::abort_source admission_abort;
    // 持有同一头对象的准入轮次，直到本轮进入 PG 有序阶段。
    std::optional<RequestOrderer<hobject_t>::Turn> admission_turn;
    // 正常入口和清理回调都可观察排队结果，包括尚未取到轮次就中断的情况。
    seastar::shared_future<> admission_ready;

    // 取消排队和交还已取得的轮次分别处理。
    void cancel_admission(std::exception_ptr error) {
      // 把区间变化或停机原因传给仍在等待的实例。
      admission_abort.request_abort_ex(error);
      // 若已经获准，立即让同一对象的后继继续排队。
      admission_turn.reset();
    }

    // PG、对象和校验等待事件由每轮独占，避免重排覆盖旧等待者。
    std::tuple<
      CommonPGPipeline::WaitPGReady::BlockingEvent,
      PG_OSDMapGate::OSDMapBlocker::BlockingEvent,
      PGActivationBlocker::BlockingEvent,
      CommonPGPipeline::GetOBC::BlockingEvent,
      CommonOBCPipeline::Process::BlockingEvent,
      scrub::PGScrubber::BlockingEvent,
      CommonOBCPipeline::WaitRepop::BlockingEvent,
      CommonOBCPipeline::SendReply::BlockingEvent
      > pg_tracking_events;

    // 把本轮对应的等待事件绑定到外层请求。
    template <class BlockingEventT>
    typename BlockingEventT::template Trigger<ClientRequest>
    get_trigger(ClientRequest &op) {
      return {std::get<BlockingEventT>(pg_tracking_events), op};
    }

    // 让普通等待和可中断等待共用同一个事件入口。
    template <typename BlockingEventT, typename InterruptorT=void, typename F>
    auto with_blocking_event(F &&f, ClientRequest &op) {
      // 调用方拿到触发器后才实际开始排队。
      auto ret = std::forward<F>(f)(get_trigger<BlockingEventT>(op));
      // 未指定中断器时保持原返回类型。
      if constexpr (std::is_same_v<InterruptorT, void>) {
	return ret;
      } else {
	using ret_t = decltype(ret);
	// 有中断器时将等待结果接入对应的中断检查。
	return typename InterruptorT::template futurize_t<ret_t>{std::move(ret)};
      }
    }

    // 异步切换阶段时使用本轮句柄记录先后关系。
    template <typename InterruptorT=void, typename StageT>
    auto enter_stage(StageT &stage, ClientRequest &op) {
      return this->template with_blocking_event<
	typename StageT::BlockingEvent,
	InterruptorT>(
	  [&stage, this](auto &&trigger) {
	    // 将阶段的等待记录交给流水线管理。
	    return handle.template enter<ClientRequest>(
	      stage, std::move(trigger));
	  }, op);
    }

    // 在无需挂起的入口同步登记，调用方随后即可交还准入轮次。
    template <typename StageT>
    void enter_stage_sync(StageT &stage, ClientRequest &op) {
      handle.template enter_sync<ClientRequest>(
          stage, get_trigger<typename StageT::BlockingEvent>(op));
    }

    // 用同一套事件封装映射、激活和校验等不同阻塞对象。
    template <
      typename InterruptorT=void, typename BlockingObj, typename Method,
      typename... Args>
    auto enter_blocker(
      ClientRequest &op, BlockingObj &obj, Method method, Args&&... args) {
      return this->template with_blocking_event<
	typename BlockingObj::Blocker::BlockingEvent,
	InterruptorT>(
	  [&obj, method,
	   args=std::forward_as_tuple(std::move(args)...)](auto &&trigger) mutable {
	    // 把事件触发器放在业务参数之前，按各阻塞方法的签名调用。
	    return apply_method_to_tuple(
	      obj, method,
	      std::tuple_cat(
		std::forward_as_tuple(std::move(trigger)),
		std::move(args))
	    );
	  }, op);
    }
  };
  // 请求只指向当前实例，旧实例由尚未结束的回调持有。
  instance_handle_t::ref_t instance_handle;
  // 重排时分配全新的流水线和取消源。
  void reset_instance_handle() {
    instance_handle = new instance_handle_t;
  }
  // 按值取得强引用，异步清理可跨越下一次重排。
  auto get_instance_handle() { return instance_handle; }
  // 只读访问也保留所观察实例的寿命。
  auto get_instance_handle() const { return instance_handle; }

  // 汇总需要从头对象快照集解析的快照号，集合自动去重。
  std::set<snapid_t> snaps_need_to_recover() {
    std::set<snapid_t> ret;
    auto target = m->get_hobj();
    // 直接访问历史版本时也要检查目标克隆。
    if (!target.is_head()) {
      ret.insert(target.snap);
    }
    // 逐项查找回滚源，单看请求目标会漏掉头对象上的回滚。
    for (auto &op : m->ops) {
      // 只有回滚操作在此额外引入一个源快照。
      if (op.op.op == CEPH_OSD_OP_ROLLBACK) {
	ret.insert((snapid_t)op.op.snap.snapid);
      }
    }
    return ret;
  }

  // 以成员钩子把请求本身串入 PG 的未完成队列。
  using ordering_hook_t = boost::intrusive::list_member_hook<>;
  // 是否已挂链决定能否再次登记或摘除。
  ordering_hook_t ordering_hook;
  // 每个 PG 保留未结束请求的到达顺序，供区间切换时批量处理。
  class Orderer {
    // 侵入式链表只维护链接，引用由入队和出队显式配对。
    using list_t = boost::intrusive::list<
      ClientRequest,
      boost::intrusive::member_hook<
	ClientRequest,
	typename ClientRequest::ordering_hook_t,
	&ClientRequest::ordering_hook>
      >;
    // 重排沿用原队列位置，最终完成才摘链。
    list_t list;

  public:
    // 以头对象为键串行化准入，不同对象可以独立争取配额。
    RequestOrderer<hobject_t> admission_orderer;
    // 只在首次进入 PG 时登记一次。
    void add_request(ClientRequest &request) {
      assert(!request.ordering_hook.is_linked());
      // 给队列单独保留一份引用，跨越两轮执行之间的空档。
      intrusive_ptr_add_ref(&request);
      // 尾插使重排仍能按原顺序启动。
      list.push_back(request);
    }
    // 正常完成和批量取消共用摘链路径。
    void remove_request(ClientRequest &request) {
      assert(request.ordering_hook.is_linked());
      // 先解除成员链接，再释放可能触发析构的引用。
      list.erase(list_t::s_iterator_to(request));
      intrusive_ptr_release(&request);
    }
    // 仍为主分片时按队列顺序启动新实例。
    void requeue(Ref<PG> pg);
    // 停机或失去主角色时终止等待并完成外层请求。
    void clear_and_cancel(PG &pg, std::exception_ptr error);
  };
  // 从 PG 队列移除并唤醒首次调用 with_pg 的调度方。
  void complete_request(PG &pg);

  // 让分片调度器按客户端请求类别登记操作。
  static constexpr OperationTypeCode type = OperationTypeCode::client_request;

  // 接管连接和消息，初始服务指针会在定位 PG 后更新。
  ClientRequest(
    ShardServices &shard_services,
    crimson::net::ConnectionRef, Ref<MOSDOp> &&m);
  // 请求寿命覆盖所有仍持有引用的实例。
  ~ClientRequest();

  void print(std::ostream &) const final;
  void dump_detail(Formatter *f) const final;

  // 普通客户端请求只能查找或等待 PG，不能创建它。
  static constexpr bool can_create() { return false; }
  // 按消息携带的分片 PG 标识查找执行核。
  spg_t get_pgid() const {
    return m->get_spg();
  }
  // 跨核转交前由调度器结束来源核上的阶段。
  PipelineHandle &get_handle() { return instance_handle->handle; }
  // 调度门槛使用最低所需版本，发送版本另用于判旧。
  epoch_t get_epoch() const { return m->get_min_epoch(); }

  // 在连接所在核取得客户端专用排队阶段。
  ConnectionPipeline &get_connection_pipeline();

  // 提供分片流水线接口，当前不可创建 PG 的请求由 PGMap 按 PG 排队交接。
  PerShardPipeline &get_pershard_pipeline(ShardServices &);

  // 在本轮区间约束内完成准入、执行和回复。
  interruptible_future<> with_pg_process_interruptible(
    Ref<PG> pgref, const unsigned instance_id, instance_handle_t &ihref);

  // 为一次尝试建立中断边界并安排独立清理。
  seastar::future<> with_pg_process(Ref<PG> pg);

public:
  // 接收目标核服务和 PG，返回跨所有重排轮次的完成信号。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pgref);

private:
  // 此处仅声明顺序执行辅助接口，当前实现的准入由实例轮次控制。
  template <typename FuncT>
  interruptible_future<> with_sequencer(FuncT&& func);
  // 直接回复负错误码，必要时先向旧客户端补发映射。
  interruptible_future<> reply_op_error(const Ref<PG>& pg, int err);

  // 在对象管理器仍持锁时执行，并在校验可接手后解除写登记。
  interruptible_future<> do_process(
    instance_handle_t &ihref,
    Ref<PG> pg,
    crimson::osd::ObjectContextRef obc,
    unsigned this_instance_id,
    scrub::write_admission_t &scrub_admission);
  // PG 级操作直接由 PG 生成回复。
  ::crimson::interruptible::interruptible_future<
    ::crimson::osd::IOInterruptCondition> process_pg_op(
    Ref<PG> pg);
  // 按快照集解析实际对象并逐一等待恢复，较新的快照可能仍指向头对象。
  interruptible_future<>
  recover_missing_snaps(
    Ref<PG> pg,
    std::set<snapid_t> &snaps);
  // 对象请求先恢复和查重，再进入校验与加锁阶段。
  ::crimson::interruptible::interruptible_future<
    ::crimson::osd::IOInterruptCondition> process_op(
      instance_handle_t &ihref,
      Ref<PG> pg,
      unsigned this_instance_id);
  // 任一子操作是 PG 类型就选择整条消息的 PG 路径。
  bool is_pg_op() const;

  // 获取本 PG 上客户端请求共用的阶段。
  CommonPGPipeline &client_pp(PG &pg);

  // 将类型化业务错误与区间中断放在同一异步调用链上。
  template <typename Errorator>
  using interruptible_errorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      Errorator>;

  // 返回真表示副本应直接丢弃该路由错误的请求。
  bool is_misdirected_replica_read(const PG& pg) const;

  // 写或缓存操作按池模式选择快照上下文。
  const SnapContext get_snapc(
    PG &pg,
    crimson::osd::ObjectContextRef obc) const;

public:

  friend class LttngBackend;
  friend class HistoricBackend;

  auto get_started() const {
    return get_event<StartEvent>().get_timestamp();
  };

  auto get_completed() const {
    return get_event<CompletionEvent>().get_timestamp();
  };

  void put_historic() const;
  static interruptible_future<> maybe_inject_delay() {
    if (common::local_conf()->osd_debug_inject_dispatch_delay_probability > 0) {
      if (rand() % 10000 <
        common::local_conf()->osd_debug_inject_dispatch_delay_probability * 10000) {
        auto delay_duration = std::chrono::duration<double>(
          common::local_conf()->osd_debug_inject_dispatch_delay_duration);
        auto a_while = std::chrono::duration_cast<std::chrono::seconds>(delay_duration);
        return seastar::sleep(a_while);
      }
    }
    return seastar::now();
  }
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::ClientRequest> : fmt::ostream_formatter {};
#endif
