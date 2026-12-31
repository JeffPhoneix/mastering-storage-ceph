// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osd.h"
#include "common/Formatter.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_connection_priv.h"
#include "osd/object_state_fmt.h"
#include "osd/osd_perf_counters.h"

SET_SUBSYS(osd);

namespace crimson::osd {


// 区间变化后仍是主分片时，沿原到达顺序重启尚未完成的请求。
void ClientRequest::Orderer::requeue(Ref<PG> pg)
{
  LOG_PREFIX(ClientRequest::Orderer::requeue);
  std::list<ClientRequest*> to_requeue;
  // 先复制指针，避免同步完成导致原链表迭代器失效。
  for (auto &req : list) {
    to_requeue.emplace_back(&req);
  }
  // Client requests might be destroyed in the following
  // iteration leading to short lived dangling pointers
  // to those requests, but this doesn't hurt as we won't
  // dereference those dangling pointers.
  // 每个请求仍沿用原来的完成承诺，只替换执行实例。
  for (auto req: to_requeue) {
    DEBUGDPP("requeueing {}", *pg, *req);
    // 用仍为主分片的区间变化异常唤醒旧准入等待者。
    req->get_instance_handle()->cancel_admission(
      std::make_exception_ptr(crimson::common::actingset_changed(true)));
    // 新实例不能复用旧轮次尚未退出的阶段。
    req->reset_instance_handle();
    // 发起后继续重排下一项，各轮异步清理自行持有引用。
    std::ignore = req->with_pg_process(pg);
  }
}

// 失去主角色或停机时结束整个队列，不在本地重试。
void ClientRequest::Orderer::clear_and_cancel(PG &pg, std::exception_ptr error)
{
  LOG_PREFIX(ClientRequest::Orderer::clear_and_cancel);
  // 每轮完成都会删除当前节点。
  for (auto i = list.begin(); i != list.end(); ) {
    auto &req = *i;
    DEBUGDPP("{}", pg, req);
    // 提前保存后继位置，避免摘链后访问当前节点。
    ++i;
    // 先撤销尚未获得配额的等待并交还已取得的轮次。
    req.get_instance_handle()->cancel_admission(error);
    // 解除调度方的等待，这条路径没有生成客户端回复。
    req.complete_request(pg);
  }
}

// 将请求从可重排集合中移除后再通知外层。
void ClientRequest::complete_request(PG &pg)
{
  track_event<CompletionEvent>();
  // 摘链使后续区间变化不会再重启此请求。
  pg.client_request_orderer.remove_request(*this);
  // 只表示本地请求结束，丢弃路径也会兑现。
  on_complete.set_value();
}

// 接收侧先保留连接、消息和首轮句柄，定位 PG 后再切换服务。
ClientRequest::ClientRequest(
  ShardServices &_shard_services, crimson::net::ConnectionRef conn,
  Ref<MOSDOp> &&m)
  : RemoteOperation(std::move(conn)),
    shard_services(&_shard_services),
    m(std::move(m)),
    begin_time(std::chrono::steady_clock::now()),
    instance_handle(new instance_handle_t)
{}

ClientRequest::~ClientRequest()
{
  LOG_PREFIX(~ClientRequest);
  DEBUG("{}: destroying", *this);
}

void ClientRequest::print(std::ostream &lhs) const
{
  lhs << "m=[" << *m << "]";
}

void ClientRequest::dump_detail(Formatter *f) const
{
  LOG_PREFIX(ClientRequest::dump_detail);
  TRACE("{}: dumping", *this);
  std::apply([f] (auto... event) {
    (..., event.dump(f));
  }, tracking_events);
  std::apply([f] (auto... event) {
    (..., event.dump(f));
  }, get_instance_handle()->pg_tracking_events);
}

// 连接阶段使用本地连接私有状态，跨核移交前在此排队。
ConnectionPipeline &ClientRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).client_request_conn_pipeline;
}

// 返回目标核的客户端流水线，当前调度器只对可创建 PG 的操作调用此接口。
PerShardPipeline &ClientRequest::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_client_request_pipeline();
}

// 同一 PG 的请求在这里衔接对象级流水线。
CommonPGPipeline &ClientRequest::client_pp(PG &pg)
{
  return pg.request_pg_pipeline;
}

// 任意子操作带 PG 类型就让整组走 PG 执行器。
bool ClientRequest::is_pg_op() const
{
  return std::any_of(
    begin(m->ops), end(m->ops),
    [](auto& op) { return ceph_osd_op_type_pg(op.op.op); });
}

// 构造无需等待对象事务的错误回复，并维持补图与回复的发送顺序。
ClientRequest::interruptible_future<>
ClientRequest::reply_op_error(const Ref<PG>& pg, int err)
{
  LOG_PREFIX(ClientRequest::reply_op_error);
  DEBUGDPP("{}: replying with error {}", *pg, *this, err);
  // 沿用请求指定的确认位，未要求返回向量时清除各子操作的输出数据。
  auto reply = crimson::make_message<MOSDOpReply>(
    m.get(), err, pg->get_osdmap_epoch(),
    m->get_flags() & (CEPH_OSD_FLAG_ACK|CEPH_OSD_FLAG_ONDISK),
    !m->has_flag(CEPH_OSD_FLAG_RETURNVEC));
  // 此路径没有可回放的提交版本或逐项日志结果。
  reply->set_reply_versions(eversion_t(), 0);
  reply->set_op_returns(std::vector<pg_log_op_return_item_t>{});

  // A client resends an op rejected with EAGAIN at once, based on its own
  // osdmap. If ours is newer, send it first: it may tell the client to hold
  // the op instead, e.g. once the pool is marked full because the store
  // here is (see OpsExecuter::do_execute_op()). Otherwise the client may
  // never learn of it, and resend the op for ever.
  // 默认无需补图，仍复用同一发送链。
  auto share_map = seastar::now();
  // 客户端会立即重试，只有本地映射更新时才先发送变化。
  if (err == -EAGAIN && m->get_map_epoch() < pg->get_osdmap_epoch()) {
    DEBUGDPP("{}: client osdmap e{} is older than e{}, sending it maps",
             *pg, *this, m->get_map_epoch(), pg->get_osdmap_epoch());
    // 从客户端发送时的版本起补图，使用跨核移交后的连接。
    share_map = shard_services->send_incremental_map(
      std::ref(get_foreign_connection()), m->get_map_epoch());
  }
  // TODO: gate the crosscore sending
  // 等补图操作结束后再交出错误回复，中断时跳过后续发送。
  return interruptor::make_interruptible(
    std::move(share_map)
  ).then_interruptible([this, reply = std::move(reply)]() mutable {
    // 连接包装调用发送后立即返回就绪结果，未等待跨核入队或客户端接收。
    return interruptor::make_interruptible(
      get_foreign_connection().send_with_throttling(std::move(reply)));
  });
}

// 一轮执行先等 PG 就绪，再按对象和调度配额准入，最后分流到具体操作。
ClientRequest::interruptible_future<> ClientRequest::with_pg_process_interruptible(
  Ref<PG> pgref, const unsigned this_instance_id, instance_handle_t &ihref)
{
  LOG_PREFIX(ClientRequest::with_pg_process);
  DEBUGDPP(
    "{}: same_interval_since: {}",
    *pgref, *this, pgref->get_interval_start_epoch());

  DEBUGDPP("{} start", *pgref, *this);
  PG &pg = *pgref;

  // wait until the pg can serve the op before taking a slot, so ops on a pg
  // that is still peering do not hold slots that other pgs need.  These
  // waits are repeated in wait_pg_ready, in case the pg changes again
  // before the op gets there.
  // 此时尚未占调度槽，先等 PG 达到消息要求的最低映射版本。
  co_await interruptor::make_interruptible(
    ihref.enter_blocker(
      *this, pg.osdmap_gate, &decltype(pg.osdmap_gate)::wait_for_map,
      m->get_min_epoch(), nullptr));
  // 主角色变化、PG 分裂或副本直读跨区间时，客户端会重发旧路由请求。
  if (pg.can_discard_op(*m)) {
    // 仅补发映射便结束本轮，不返回对象结果。
    co_await interruptor::make_interruptible(
      shard_services->send_incremental_map(
        std::ref(get_foreign_connection()), m->get_map_epoch()));
    co_return;
  }
  // 等待激活期间不占用其他 PG 也要使用的并发额度。
  co_await interruptor::make_interruptible(
    ihref.enter_blocker(
      *this,
      pg.wait_for_active_blocker,
      &decltype(pg.wait_for_active_blocker)::wait));

  // 调度开销至少为一，优先级和所有者来自消息及其来源编号。
  int cost  = std::max<int>(m->get_cost(), 1);
  unsigned prio  = m->get_priority();
  uint64_t owner = m->get_source().num();

  // Same-object requests enter throttle admission in arrival order. A
  // successor must not take a slot and then wait for its predecessor.
  // 等待先前按头对象登记的轮次，避免后继抢占前驱所需的槽。
  co_await interruptor::make_interruptible(ihref.admission_ready.get_future());
  // 即使轮次已授予，恢复执行前也可能被重排取消。
  ihref.admission_abort.check();

  // admit in QoS order, then HOLD the slot for the op's lifetime
  // (its destructor releases concurrency capacity). Take it before entering
  // wait_pg_ready: ops leave that phase in the order they entered it, so an
  // op admitted inside it could wait for an earlier op still waiting for
  // a slot.
  // 以前台客户端类别申请槽位，局部句柄析构时归还容量。
  auto throttle = co_await interruptor::make_interruptible(
    shard_services->get_throttle(
      scheduler::params_t{cost, prio, owner, SchedulerClass::client},
      scheduler::throttle_level_t::foreground, &ihref.admission_abort));

  // 配额到手后再检查一次，防止已取消实例进入有序阶段。
  ihref.admission_abort.check();

  DEBUGDPP("{}.{}: entering wait_pg_ready stage",
	   *pgref, *this, this_instance_id);
  // The lookup released the connection stage before calling with_pg.
  // 同步登记 PG 阶段，确保后继不能在这里反超。
  ihref.enter_stage_sync(client_pp(pg).wait_pg_ready, *this);
  // 此后由流水线维持顺序，可以释放对象准入轮次。
  ihref.admission_turn.reset();

  // 排队期间映射可能变化，重新判旧后才继续。
  if (pg.can_discard_op(*m)) {
    // 丢弃旧请求前向原连接发送可用的新映射。
    co_await interruptor::make_interruptible(
      shard_services->send_incremental_map(
	std::ref(get_foreign_connection()), m->get_map_epoch()
      ));
    DEBUGDPP("{}: discarding {}", *pgref, *this, this_instance_id);
    co_return;
  }

  // 在有序阶段内重等最低版本，不能沿用准入前的检查结果。
  auto map_epoch = co_await interruptor::make_interruptible(
    ihref.enter_blocker(
      *this, pg.osdmap_gate, &decltype(pg.osdmap_gate)::wait_for_map,
      m->get_min_epoch(), nullptr));

  DEBUGDPP("{}.{}: waited for epoch {}, waiting for active",
	   pg, *this, this_instance_id, map_epoch);
  // 映射推进可能让 PG 重新进入对等协商，需再次确认激活。
  co_await interruptor::make_interruptible(
    ihref.enter_blocker(
      *this,
      pg.wait_for_active_blocker,
      &decltype(pg.wait_for_active_blocker)::wait));

  DEBUGDPP("{}.{}: waited for active, entering get_obc stage ",
           pg, *this, this_instance_id);

  // 按 PG 阶段顺序进入对象上下文获取入口。
  co_await ihref.enter_stage<interruptor>(client_pp(pg).get_obc, *this);

  DEBUGDPP("{}.{}: entered get_obc stage", pg, *this, this_instance_id);

  // 用本轮映射解析复合操作属性，失败时不能继续选锁或判断副本资格。
  if (int res = op_info.set_from_op(&*m, *pg.get_osdmap());
      res != 0) {
    // 将解析错误原样返回并停止分派。
    co_await reply_op_error(pgref, res);
    co_return;
  }

  // 主分片可直接处理正常读写，副本需要额外检查。
  if (!pg.is_primary()) {
    // primary can handle both normal ops and balanced reads
    // 路由本身不允许副本处理时直接结束，不发送重试错误。
    if (is_misdirected_replica_read(pg)) {
      DEBUGDPP("{}.{}: dropping misdirected op",
	       pg, *this, this_instance_id);
      co_return;
    }

    pg.get_perf_logger().inc(l_osd_replica_read);
    // 副本可能缺少头对象或克隆时，要求客户端改向主分片重试。
    if (pg.is_missing_head_and_clones(m->get_hobj())) {
      DEBUGDPP("{}.{}: {} possibly missing head or clone object on replica,"
               " bouncing to primary",
               pg, *this, this_instance_id, m->get_hobj());
      pg.get_perf_logger().inc(l_osd_replica_read_redirect_missing);
      co_await reply_op_error(pgref, -EAGAIN);
      co_return;
    // 头对象存在不稳定写入时也不能从副本读。
    } else if (!pg.get_peering_state().can_serve_read(m->get_hobj())) {
      // Note: can_serve_read checks for writes on the head object
      //       as writes can only occur to head.
      DEBUGDPP("{}.{}: unstable write on replica, bouncing to primary",
	       pg, *this, this_instance_id);
      pg.get_perf_logger().inc(l_osd_replica_read_redirect_conflict);
      co_await reply_op_error(pgref, -EAGAIN);
      co_return;
    // 即使数据可读，依赖主分片状态的操作也必须重试。
    } else if (op_info.is_primary_only()) {
      // some requests such as watch/notify/notify_ack can only be handled by the primary,
      // fail these with EAGAIN to get the client to retry against the primary.
      DEBUGDPP("{}.{}: op must be processed by primary, bouncing to primary",
	       pg, *this, this_instance_id);
      co_await reply_op_error(pgref, -EAGAIN);
      co_return;
    } else {
      DEBUGDPP("{}.{}: serving replica read on oid {}",
	       pg, *this, this_instance_id, m->get_hobj());
      pg.get_perf_logger().inc(l_osd_replica_read_served);
    }
  }

  DEBUGDPP("{}.{}: pg active, entering process[_pg]_op",
	   *pgref, *this, this_instance_id);

  // PG 级操作绕过对象恢复、查重和对象锁。
  co_await (is_pg_op() ? process_pg_op(pgref) :
	    process_op(ihref, pgref, this_instance_id));

  DEBUGDPP("{}.{}: process[_pg]_op complete, completing handle",
	   *pgref, *this, this_instance_id);
  // 正常路径等当前流水线阶段退出后才离开配额作用域。
  co_await interruptor::make_interruptible(ihref.handle.complete());
  // `throttle` destructs here -> release_throttle()
}

// 每次尝试独立登记准入和中断处理，外层请求只在最终结束时完成。
seastar::future<> ClientRequest::with_pg_process(
  Ref<PG> pgref)
{
  ceph_assert_always(shard_services);
  LOG_PREFIX(ClientRequest::with_pg_process);

  epoch_t same_interval_since = pgref->get_interval_start_epoch();
  DEBUGDPP("{}: same_interval_since: {}", *pgref, *this, same_interval_since);
  // 固定本轮编号，后续重排递增不会改变旧回调所见的值。
  const auto this_instance_id = instance_id++;
  // 分别保活请求和本轮句柄，重排只替换请求中的当前指针。
  OperationRef opref{this};
  auto instance_handle = get_instance_handle();
  auto &ihref = *instance_handle;
  // 在目标核按执行实例记账，所有退出路径都由末尾回调扣回。
  shard_services->client_op_started();
  // Register before any map/activation wait, including when requeuing.
  // Keep the result shared until needed: an interruption in the map or
  // activation wait may leave this result unobserved.
  // 用头对象统一排列各快照的准入顺序，先登记再等待映射。
  ihref.admission_ready = pgref->client_request_orderer.admission_orderer.get(
    m->get_hobj().get_head(), &ihref.admission_abort).then(
      [instance_handle](auto turn) {
        // A granted turn may resume after its instance was cancelled.
        // Never publish it into that instance again.
        // 取消可能早于授予回调，此时让局部轮次析构归还信号量。
        if (!instance_handle->admission_abort.abort_requested()) {
          instance_handle->admission_turn.emplace(std::move(turn));
        }
      });
  // 本轮启动版本早于新区间起点或 PG 正在停机时中断，区间内推进映射仍可继续。
  return interruptor::with_interruption(
    [FNAME, this, pgref, this_instance_id, &ihref]() {
      // 将本轮句柄传到底，不能通过请求重新寻找当前实例。
      return with_pg_process_interruptible(
	pgref, this_instance_id, ihref
      ).then_interruptible([FNAME, this, this_instance_id, pgref] {
	DEBUGDPP("{}.{}: with_pg_process_interruptible complete,"
		 " completing request",
		 *pgref, *this, this_instance_id);
	// 只有未中断的正常返回才在这里摘链并兑现请求承诺。
	complete_request(*pgref);
      });
    // 中断本身不完成请求，由 PG 根据新角色重排或取消。
    }, [FNAME, this, this_instance_id, pgref](std::exception_ptr eptr) {
      DEBUGDPP("{}.{}: interrupted due to {}",
	       *pgref, *this, this_instance_id, eptr);
    }, pgref, pgref->get_osdmap_epoch()).finally(
      [this, FNAME, opref=std::move(opref), pgref,
       this_instance_id, instance_handle=std::move(instance_handle), &ihref]() mutable {
	DEBUGDPP("{}.{}: exit", *pgref, *this, this_instance_id);
	// 无论正常结束还是被打断，都结束本轮的分片计数。
	shard_services->client_op_finished();
	// 若提前离开映射或激活等待，准入队列里可能还有未决申请。
	if (!ihref.admission_ready.available()) {
	  // 通知信号量取消尚未完成的取号。
	  ihref.admission_abort.request_abort();
	}
	// 已取得的轮次在早退路径也必须交还。
	ihref.admission_turn.reset();
	// Cancellation wakes the semaphore waiter asynchronously. Drain its
	// continuation before releasing the PG that owns the orderer.
	// 等取消回调真正退出，再清理它可能引用的 PG 和句柄。
	return ihref.admission_ready.get_future().then_wrapped(
	  [&ihref](auto ready) {
	    // 清理阶段只消费排队结果，不再启动业务操作。
	    ready.ignore_ready_future();
	    // 补齐早退时尚未离开的阶段，正常路径可能已经完成。
	    return ihref.handle.complete();
	  // 将三份引用保留到流水线清理结束。
	  }).finally([instance_handle = std::move(instance_handle),
	              pgref = std::move(pgref), opref = std::move(opref)] {});
    });
}

// 调度器在目标 PG 所在核调用一次，后续重排从内部入口开始。
seastar::future<> ClientRequest::with_pg(
  ShardServices &_shard_services, Ref<PG> pgref)
{
  // 后续配额和映射发送使用目标核服务。
  shard_services = &_shard_services;
  // 若调度器持有 PG 排队轮次，会等 with_pg 返回 future 才交给后继，须在此同步挂链。
  pgref->client_request_orderer.add_request(*this);

  // 若此处完成延迟解码，解码后的字段已可替代原始载荷。
  if (m->finish_decode()) {
    m->clear_payload();
  }

  // 在启动可能同步结束的首轮之前先取出外层等待结果。
  auto ret = on_complete.get_future();
  // 单轮结束可能只是中断，调用方等待的是上面的承诺。
  std::ignore = with_pg_process(std::move(pgref));
  return ret;
}

// PG 执行器负责生成含逐项输出或错误的回复。
ClientRequest::interruptible_future<>
ClientRequest::process_pg_op(
  Ref<PG> pg)
{
  // 顺序执行 PG 子操作后再取得完整回复。
  auto reply = co_await pg->do_pg_ops(m);
  // TODO: gate the crosscore sending
  // 执行核通过原连接发起回复，包装接口不等待实际发送完成。
  co_await interruptor::make_interruptible(
    get_foreign_connection().send_with_throttling(std::move(reply)));
}

// 先在头对象读锁内解析快照，再在锁外等待实际对象恢复。
ClientRequest::interruptible_future<>
ClientRequest::recover_missing_snaps(
  Ref<PG> pg,
  std::set<snapid_t> &snaps)
{
  LOG_PREFIX(ClientRequest::recover_missing_snaps);

  std::vector<hobject_t> ret;
  // 读取一致的快照集，防止并发修改打乱快照到克隆的映射。
  auto resolve_oids = pg->obc_loader.with_obc<RWState::RWREAD>(
    m->get_hobj().get_head(),
    [&snaps, &ret](auto head, auto) {
    // 逐个用请求快照号构造查询目标。
    for (auto &snap : snaps) {
      auto coid = head->obs.oi.soid;
      coid.snap = snap;
      // 从头对象快照集解析实际存储的对象标识。
      auto oid = resolve_oid(head->get_head_ss(), coid);
      /* Rollback targets may legitimately not exist if, for instance,
       * the object is an rbd block which happened to be sparse and
       * therefore non-existent at the time of the specified snapshot.
       * In such a case, rollback will simply delete the object.  Here,
       * we skip the oid as there is no corresponding clone to recover.
       * See https://tracker.ceph.com/issues/63821 */
      // 没有对应对象的稀疏快照不加入恢复列表。
      if (oid) {
        ret.emplace_back(std::move(*oid));
      }
    }
    return seastar::now();
  // 此处将加载头对象的类型化错误视作断言失败。
  }).handle_error_interruptible(
    crimson::ct_error::assert_all("{} {} error", std::cref(*pg), FNAME)
  );
  // 等解析和读锁作用域结束，避免持锁等待恢复写入。
  co_await std::move(resolve_oids);

  // 对每个解析结果依次等待，复用 PG 已经发起的恢复。
  for (auto &oid : ret) {
    auto unfound = co_await pg->do_recover_missing(oid, m->get_reqid());
    // 返回真表示没有已知恢复来源，需要登记等待。
    if (unfound) {
      DEBUGDPP("{} unfound, hang it for now", *pg, oid);
      // 同一对象共用等待信号，正常路径由 on_global_recover 通知，区间变化也可中断等待。
      co_await interruptor::make_interruptible(
        pg->get_recovery_backend()->add_unfound(oid));
    }
  }
}

// 先排入对象流水线，再按恢复、查重、校验和取锁的顺序推进。
ClientRequest::interruptible_future<>
ClientRequest::process_op(
  instance_handle_t &ihref, Ref<PG> pg, unsigned this_instance_id)
{
  LOG_PREFIX(ClientRequest::process_op);
  // 快照与头对象共用头对象的流水线，本轮实例保留排序上下文直到退出。
  ihref.obc_orderer = pg->obc_loader.get_obc_orderer(m->get_hobj());
  // 先建立管理器，校验放行后才加载并加锁，成功取得的锁随管理器析构释放。
  auto obc_manager = pg->obc_loader.get_obc_manager(
    *(ihref.obc_orderer),
    m->get_hobj());
  // 先登记对象处理阶段，后续等待仍受本轮中断条件约束。
  co_await ihref.enter_stage<interruptor>(
    ihref.obc_orderer->obc_pp().process, *this);

  // 副本读已检查可读性，只有主分片能发起缺失恢复。
  if (!pg->is_primary()) {
    DEBUGDPP(
      "Skipping recover_missings on non primary pg for soid {}",
      *pg, m->get_hobj());
  } else {
    // 先恢复头对象，快照解析依赖其中的快照集。
    auto unfound = co_await pg->do_recover_missing(
      m->get_hobj().get_head(), m->get_reqid());
    // 没有可用来源时挂起，不能把暂不可恢复当成对象不存在。
    if (unfound) {
      DEBUGDPP("{} unfound, hang it for now", *pg, m->get_hobj().get_head());
      co_await interruptor::make_interruptible(
        pg->get_recovery_backend()->add_unfound(m->get_hobj().get_head()));
    }

    // 合并直接访问和回滚涉及的快照号。
    std::set<snapid_t> snaps = snaps_need_to_recover();
    // 只有需要历史版本时才额外加载头对象解析克隆。
    if (!snaps.empty()) {
      co_await recover_missing_snaps(pg, snaps);
    }
  }

  DEBUGDPP("{}.{}: checking already_complete",
	   *pg, *this, this_instance_id);
  // 先查预计日志，再查 PG 日志，因此命中也可能是尚未完成的写。
  // 复制后端等该版本尚未收齐的确认，纠删码后端的 request_committed 直接返回就绪。
  auto completed = co_await pg->already_complete(m->get_reqid());

  // 重发命中后复用已有结果，避免重复执行写入。
  if (completed) {
    DEBUGDPP("{}.{}: already completed, sending reply",
	     *pg, *this, this_instance_id);
    // 复用原返回码，固定设置 ACK 和 ONDISK，映射版本取当前 PG 的值。
    auto reply = crimson::make_message<MOSDOpReply>(
      m.get(), completed->err, pg->get_osdmap_epoch(),
      CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, false);
    // 对象版本和用户版本都取自先前记录。
    reply->set_reply_versions(completed->version, completed->user_version);
    // TODO: gate the crosscore sending
    // 发起重放回复后直接结束，不再登记校验写入。
    co_await interruptor::make_interruptible(
      get_foreign_connection().send_with_throttling(std::move(reply))
    );
    co_return;
  }

  DEBUGDPP("{}.{}: not completed, about to wait_scrub",
	   *pg, *this, this_instance_id);
  // 以是否需要写顺序决定是否参与校验写入登记。
  const bool write_ordered = op_info.rwordered();
  // The registration of this op, if a write, with the scrubber. Kept until
  // the op's log entry is in the projected log, where a scrub chunk that is
  // about to start would find it. Must not outlive this frame: a completed
  // (or interrupted) request must not hold back the scrub.
  // 将登记限制在本次协程内，取锁失败或中断也会解除。
  scrub::write_admission_t scrub_admission;
  // 等冲突校验让行，同时让后续校验能看到尚未进入预计日志的写。
  co_await ihref.enter_blocker(
    *this, pg->scrubber, &decltype(pg->scrubber)::wait_scrub,
    m->get_hobj(), write_ordered, &scrub_admission);

  DEBUGDPP("{}.{}: past scrub blocker, getting obc",
	   *pg, *this, this_instance_id);

  // 按写排序且含读时请求独占锁，仅需写顺序时请求写锁，其余请求读锁。
  // 首次加载先独占再降级，快照读先锁头对象解析快照集，指向独立克隆时再取克隆读锁。
  int load_err = co_await pg->obc_loader.load_and_lock(
    obc_manager, pg->get_lock_type(op_info)
  ).si_then([]() -> int {
    return 0;
  }).handle_error_interruptible(
    // 把加载失败统一转换为协议使用的负错误码。
    PG::load_obc_ertr::all_same_way(
      [](const auto &code) -> int {
	return -code.value();
      })
  );
  // 无法取得有效上下文时只返回错误，不运行执行器。
  if (load_err) {
    DEBUGDPP("{}.{}: saw error code loading obc {}",
	     *pg, *this, this_instance_id, load_err);
    co_await reply_op_error(pg, load_err);
    co_return;
  }

  DEBUGDPP("{}.{}: obc {} loaded and locked, calling do_process",
	   *pg, *this, this_instance_id, obc_manager.get_obc()->obs);
  // 管理器仍在作用域内，执行和等待回复期间对象锁保持有效。
  co_await do_process(
    ihref, pg, obc_manager.get_obc(), this_instance_id, scrub_admission
  );
}

// 在已锁定对象上校验请求、执行子操作并区分提交与完成。
ClientRequest::interruptible_future<>
ClientRequest::do_process(
  instance_handle_t &ihref,
  Ref<PG> pg, crimson::osd::ObjectContextRef obc,
  unsigned this_instance_id,
  scrub::write_admission_t &scrub_admission)
{
  LOG_PREFIX(ClientRequest::do_process);
  // 此入口不支持并行执行标志，直接拒绝整组操作。
  if (m->has_flag(CEPH_OSD_FLAG_PARALLELEXEC)) {
    co_await reply_op_error(pg, -EINVAL);
    co_return;
  }
  const pg_pool_t pool = pg->get_pgpool().info;
  // 池被标记为输入输出错误时跳过后端执行。
  if (pool.has_flag(pg_pool_t::FLAG_EIO)) {
    // drop op on the floor; the client will handle returning EIO
    // 支持池错误标志的客户端自行报错，服务端静默结束。
    if (m->has_flag(CEPH_OSD_FLAG_SUPPORTSPOOLEIO)) {
      DEBUGDPP("{}.{}: discarding op due to pool EIO flag",
	       *pg, *this, this_instance_id);
      co_return;
    } else {
      DEBUGDPP("{}.{}: replying EIO due to pool EIO flag",
	       *pg, *this, this_instance_id);
      // 旧客户端需要显式收到输入输出错误。
      co_await reply_op_error(pg, -EIO);
      co_return;
    }
  }

  co_await maybe_inject_delay();

  // 对象名按字节检查，恰好达到上限仍合法。
  if (m->get_oid().name.size()
    > crimson::common::local_conf()->osd_max_object_name_len) {
    co_await reply_op_error(pg, -ENAMETOOLONG);
    co_return;
  // 定位键与对象名共用长度上限。
  } else if (m->get_hobj().get_key().size()
    > crimson::common::local_conf()->osd_max_object_name_len) {
    co_await reply_op_error(pg, -ENAMETOOLONG);
    co_return;
  // 命名空间另有独立的字节上限。
  } else if (m->get_hobj().nspace.size()
    > crimson::common::local_conf()->osd_max_object_namespace_len) {
    co_await reply_op_error(pg, -ENAMETOOLONG);
    co_return;
  // 空对象名属于无效参数。
  } else if (m->get_hobj().oid.name.empty()) {
    co_await reply_op_error(pg, -EINVAL);
    co_return;
  // 拒绝客户端访问 PG 内部保留命名空间。
  } else if (m->get_hobj().is_internal_pg_local()) {
    // clients are not allowed to write to hobject_t::INTERNAL_PG_LOCAL_NS
    co_await reply_op_error(pg, -EINVAL);
    co_return;
  // 用当前映射检查原连接对端是否被禁用。
  } else if (pg->get_osdmap()->is_blocklisted(
        get_foreign_connection().get_peer_addr())) {
    DEBUGDPP("{}.{}: {} is blocklisted",
	     *pg, *this, this_instance_id, get_foreign_connection().get_peer_addr());
    co_await reply_op_error(pg, -EBLOCKLISTED);
    co_return;
  }

  // 对象不存在且请求不可能写入时，没有创建对象的机会。
  if (!obc->obs.exists && !op_info.may_write()) {
    co_await reply_op_error(pg, -ENOENT);
    co_return;
  }

  // 按池的快照管理模式准备执行上下文。
  SnapContext snapc = get_snapc(*pg,obc);

  // 仅在要求快照有序时拒绝比对象现有序列更旧的上下文。
  if ((m->has_flag(CEPH_OSD_FLAG_ORDERSNAP)) &&
       snapc.seq < obc->ssc->snapset.seq) {
    DEBUGDPP("{}.{}: ORDERSNAP flag set "
	     "and snapc seq {} < snapset seq {} on {}",
	     *pg, *this, this_instance_id,
	     snapc.seq, obc->ssc->snapset.seq,
	     obc->obs.oi.soid);
    co_await reply_op_error(pg, -EOLDSNAPC);
    co_return;
  }

  // 执行器绑定当前对象、远端连接及快照上下文，暂存本次修改。
  OpsExecuter ox(pg, obc, op_info, *m, get_remote_connection(), snapc);
  // 执行子操作并保留类型化错误，随后决定是否需要记录失败。
  auto ret = co_await pg->run_executer(
    ox, obc, op_info, m->ops
  ).si_then([]() -> std::optional<std::error_code> {
    return std::nullopt;
  }).handle_error_interruptible(crimson::ct_error::all_same_way(
    [](auto e) -> std::optional<std::error_code> {
      return e;
    })
  );

  // 区分可直接重试的错误与需要留下结果的失败。
  auto should_log_error = [](std::error_code e) -> bool {
    switch (e.value()) {
    // 配额、空间不足和暂时不可用不进入后面的错误日志路径。
    case EDQUOT:
    case ENOSPC:
    case EAGAIN:
      return false;
    default:
      return true;
    }
  };

  // 直接回复这类失败，后续重试可重新执行。
  if (ret && !should_log_error(*ret)) {
    co_await reply_op_error(pg, -ret->value());
    co_return;
  }

  // 分别累计写入和输出字节数。
  size_t inb = 0, outb = 0;
  {
    // 默认没有异步提交要等，只读失败可以沿用就绪结果。
    auto all_completed = interruptor::now();
    // 到这里的执行错误已经排除了直接返回的三类错误。
    if (ret) {
      assert(should_log_error(*ret));
      // 可能写入的失败也要保留结果，供相同请求标识查重。
      if (op_info.may_write()) {
	// 用本分片分配的事务号关联各副本日志回执。
	auto rep_tid = pg->shard_services.get_tid();
	// PG 持提交锁编号，纠删码池还要排在先前的本地子写之后，避免日志版本出现空洞。
	// 先登记本地和远端分片，再发日志更新并等待本地事务完成。
	auto version = co_await pg->submit_error_log(
	  m, op_info, obc, *ret, rep_tid);

	// 扣除本地等待项，剩余副本回执由完成信号汇合。
	all_completed = pg->complete_error_log(
	  rep_tid, version);
      }
      // a failed op modifies no object
      // 失败未修改对象，无需继续阻挡校验。
      scrub_admission.release();
      // simply return the error below, leaving all_completed alone
    } else {
      auto submitted = interruptor::now();
      // 移交执行器前读取写入字节数。
      inb = ox.get_bytes_written();
      // PG 串行安排日志和事务提交，分别返回提交与全部完成的等待结果。
      std::tie(submitted, all_completed) = co_await pg->submit_executer(
	std::move(ox), m->ops);
      // the log entries created for this op, if any, are now in the
      // projected log. The scrubber no longer needs to wait for us.
      // 预计日志已能让校验发现本次修改，不必等副本全部完成。
      scrub_admission.release();
      // PG 把解锁动作挂在 submitted 上，复制写等发送调用汇合，纠删码写启动读改写后即就绪。
      co_await std::move(submitted);
    }
    // 退出独占处理阶段后，同一头对象的多笔请求可并发等提交，仍按进入顺序转到回复阶段。
    co_await ihref.enter_stage<interruptor>(
      ihref.obc_orderer->obc_pp().wait_repop, *this);

    // 复制写等本地事务和副本确认，纠删码写等读改写队列按序完成子写和缓存操作。
    // 成功路径还要等执行器的后续动作，需要记日志的失败写则等日志确认。
    co_await std::move(all_completed);
  }

  // 按对象流水线顺序发送，避免完成先后颠倒回复。
  co_await ihref.enter_stage<interruptor>(
    ihref.obc_orderer->obc_pp().send_reply, *this);

  // 此分支回复执行失败，必要的错误日志已经处理完毕。
  if (ret) {
    int err = -ret->value();
    DEBUGDPP("{}: replying with error {}", *pg, *this, err);

    // 用负错误码初始化整组结果，随后再按子操作语义修正。
    auto reply = crimson::make_message<MOSDOpReply>(
      m.get(), err, pg->get_osdmap_epoch(), 0, false);

    // 末项允许失败时先将整组结果置为成功。
    if (!m->ops.empty() && m->ops.back().op.flags & CEPH_OSD_OP_FLAG_FAILOK) {
      reply->set_result(0);
    }

    // For all ops except for CMPEXT, the correct error value is encoded
    // in e. For CMPEXT, osdop.rval has the actual error value.
    // 比较失败的通用错误不能表达具体差异，要从逐项结果还原。
    if (err == -ct_error::cmp_fail_error_value) {
      assert(!m->ops.empty());
      // 顺序累计首个失败项之前的输出字节。
      for (auto &osdop : m->ops) {
	// 找到第一个负值即覆盖整组结果并停止查找。
	if (osdop.rval < 0) {
	  reply->set_result(osdop.rval);
	  break;
	}
        outb += osdop.outdata.length();
      }
    }

    pg->add_client_request_lat(
      *this,
      inb,
      outb,
      utime_t{std::chrono::steady_clock::now() - begin_time});
    // 这条错误路径统一填写 PG 最新更新和用户版本，保留空的回放版本。
    reply->set_enoent_reply_versions(
      pg->peering_state.get_info().last_update,
      pg->peering_state.get_info().last_user_version);
    // 经过完成等待的错误回复也携带两种确认位。
    reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
    
    // TODO: gate the crosscore sending
    // 经原连接发送修正后的错误结果。
    co_await interruptor::make_interruptible(
      get_foreign_connection().send_with_throttling(std::move(reply)));
  } else {
    // 成功执行链默认采用末项返回值，空操作组取零。
    int result = m->ops.empty() ? 0 : m->ops.back().rval.code;
    // 含读且末项未失败时，还要检查更早的子操作。
    if (op_info.may_read() && result >= 0) {
      for (auto &osdop : m->ops) {
	// 首个未获准忽略的失败决定整组返回码。
	if (osdop.rval < 0 && !(osdop.op.flags & CEPH_OSD_OP_FLAG_FAILOK)) {
	  result = osdop.rval.code;
	  break;
	}
      }
    // 末项自身失败但允许忽略时对外返回成功。
    } else if (result < 0 &&
	     (m->ops.empty() ?
	      0 : m->ops.back().op.flags & CEPH_OSD_OP_FLAG_FAILOK)) {
      result = 0;
    }
    // 写请求未允许返回向量时，把正结果归一为零。
    if (result > 0 && op_info.may_write() && !op_info.allows_returnvec()) {
      result = 0;
    }
    // 按当前映射和最终汇总结果构造响应。
    auto reply = crimson::make_message<MOSDOpReply>(
      m.get(),
      result,
      pg->get_osdmap_epoch(),
      0,
      false);
    // 此时已经越过全部完成等待，可设置确认和落盘标志。
    reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
    // 对象仍存在时使用其自身的用户版本。
    if (obc->obs.exists) {
      reply->set_reply_versions(pg->peering_state.get_info().last_update,
				obc->obs.oi.user_version);
    } else {
      // 删除后没有可用对象版本，改取 PG 记录的最后用户版本。
      reply->set_reply_versions(pg->peering_state.get_info().last_update,
				pg->peering_state.get_info().last_user_version);
    }
    
    DEBUGDPP("{}.{}: sending response {}",
	     *pg, *this, this_instance_id, *m);
    // TODO: gate the crosscore sending
    // 发起回复即可退出对象处理协程，连接包装未等待底层发送结果。
    co_await interruptor::make_interruptible(
      get_foreign_connection().send_with_throttling(std::move(reply))
    );
  }
}

// 判断副本是否应静默丢弃，数据不稳定时的重试由调用方另判。
bool ClientRequest::is_misdirected_replica_read(const PG& pg) const
{
  LOG_PREFIX(ClientRequest::is_misdirected_replica_read);
  // otherwise take a closer look
  // 只有显式要求均衡读或就近读才可能交给副本。
  if (const int flags = m->get_flags();
      flags & CEPH_OSD_FLAG_BALANCE_READS ||
      flags & CEPH_OSD_FLAG_LOCALIZE_READS) {
    // 需要按写顺序执行的读不能绕过主分片。
    if (op_info.rwordered()) {
      DEBUGDPP("dropping - reordered with balanced/localize read {}", pg, *this);
      return true;
    }
    // 带路由标志但没有读操作也不具备资格。
    if (!op_info.may_read()) {
      DEBUGDPP("{}: dropping - no read found with balanced/localize read", pg, *this);
      return true;
    }
    // 排除混入写入或缓存修改的复合请求。
    if (op_info.may_write() || op_info.may_cache()) {
      DEBUGDPP("{}: dropping - can't write to replica", pg, *this);
      return true;
    }
    // 通过路由检查后仍需调用方核对缺失和写冲突。
    return false;
  }
  DEBUGDPP("{}: dropping - not a balanced/localize read ", pg, *this);
  return true;
}

void ClientRequest::put_historic() const
{
  ceph_assert_always(shard_services);
  shard_services->get_registry().put_historic(*this);
}

// 为可能产生修改的请求确定快照序列与快照列表。
const SnapContext ClientRequest::get_snapc(
  PG &pg,
  crimson::osd::ObjectContextRef obc) const
{
  LOG_PREFIX(ClientRequest::get_snapc);
  SnapContext snapc;
  // 纯读保留默认上下文，无需建立写入快照序列。
  if (op_info.may_write() || op_info.may_cache()) {
    // snap
    // 池统一管理快照时使用 PG 已缓存的池上下文。
    if (pg.get_pgpool().info.is_pool_snaps_mode()) {
      // use pool's snapc
      snapc = pg.get_pgpool().snapc;
      DEBUGDPP("{} using pool's snapc snaps={}",
	       pg, *this, snapc.snaps);
    } else {
      // client specified snapc
      // 自管理模式下序号和列表都从同一消息取得。
      snapc.seq = m->get_snap_seq();
      snapc.snaps = m->get_snaps();
      DEBUGDPP("{}: client specified snapc seq={} snaps={}",
	       pg, *this, snapc.seq, snapc.snaps);
    }
  }
  return snapc;
}

}
