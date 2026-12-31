// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "ecrep_request.h"

#include "common/Formatter.h"

#include "crimson/osd/osd.h"
#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/pg.h"
#include "osd/PeeringState.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

void ECRepRequest::print(std::ostream& os) const
{
  os << "ECRepRequest("
     << ")";
}

void ECRepRequest::dump_detail(Formatter *f) const
{
#if 0
  f->open_object_section("ECRepRequest");
  f->dump_stream("req_tid") << req->get_tid();
  f->dump_stream("pgid") << get_pgid();
  f->dump_unsigned("map_epoch", req->get_map_epoch());
  f->dump_unsigned("min_epoch", req->get_min_epoch());
  f->close_section();
#endif
}

// 在连接所属核上和复制消息共用接收顺序。
ConnectionPipeline &ECRepRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).replicated_request_conn_pipeline;
}

// 返回目标核的复制流水线，只有调度器的 PG 创建分支会调用此接口。
PerShardPipeline &ECRepRequest::get_pershard_pipeline(
  ShardServices &shard_services)
{
  return shard_services.get_replicated_request_pipeline();
}

// from https://en.cppreference.com/w/cpp/utility/variant/visit
// helper type for the visitor #4
// 组合各具体消息类型的处理函数，供变体按类型选择。
template<class... Ts>
struct overloaded : Ts... { using Ts::operator()...; };
// explicit deduction guide (not needed as of C++20)
// 从传入的处理函数推导访问器的基类列表。
template<class... Ts>
overloaded(Ts...) -> overloaded<Ts...>;

// 分开处理读、写和回执，避免回执与等待它的请求争夺最后一个槽。
ECRepRequest::interruptible_future<>
ECRepRequest::with_pg_interruptible(
  ShardServices &shard_services, Ref<PG> pg,
  ECBackend *ec_backend)
{
  // only throttle write/read ops -- replies must never be throttled
  // to avoid deadlock with the ops waiting for those replies
  // 默认成本和类别用于初始化，只有读请求在本函数申请配额。
  int cost = 1; // irrelevant for immediate class
  unsigned prio = 0;
  bool needs_throttle = false;
  SchedulerClass klass = SchedulerClass::immediate;

  // 写请求必须先排入复制阶段，转入专门的写路径。
  if (auto* write = std::get_if<Ref<MOSDECSubOpWrite>>(&req)) {
    co_await with_write(shard_services, pg, *write);
    co_return;
  // 读请求根据消息优先级区分恢复用读与客户端读。
  } else if (auto* read = std::get_if<Ref<MOSDECSubOpRead>>(&req)) {
    // EC reads: distinguish client vs recovery generated via priority
    // matching classic: priority_to_scheduler_class for recovery EC reads
    // 读成本最少计一，保留原优先级供调度器排序。
    cost = std::max<int>((*read)->get_cost(), 1);
    prio = static_cast<unsigned>((*read)->get_priority());
    // 不高于强制恢复优先级的读按恢复流量分类。
    if (static_cast<int>(prio) <=
         PeeringState::recovery_msg_priority_t::FORCED) {
      // recovery-generated EC read
      // 达到降级恢复级别时使用后台恢复类别，更低的按尽力服务调度。
      klass = (static_cast<int>(prio) >=
	        PeeringState::recovery_msg_priority_t::DEGRADED)
	      ? SchedulerClass::background_recovery
	      : SchedulerClass::background_best_effort;
    } else {
      // client-generated EC read → immediate
      // 客户端读用立即类别，仍会申请叶级配额。
      klass = SchedulerClass::immediate;
    }
    // 两种读都需限流，回执保留默认的免限流状态。
    needs_throttle = true;
  }

  // 可选句柄跨越异步读处理，退出作用域时自动归还配额。
  std::optional<OperationThrottler::ThrottleReleaser> throttle;
  // 只有读请求在此等待，回执直接进入分派。
  if (needs_throttle) {
    auto releaser = co_await interruptor::make_interruptible(
      // 在目标分片申请叶级容量，所有者编号固定为零。
      shard_services.get_throttle(
        scheduler::params_t{
          cost,
          prio,
          0,
          klass},
        scheduler::throttle_level_t::leaf));
    // 将释放责任移出条件块，避免后端尚未执行就归还容量。
    throttle.emplace(std::move(releaser));
  }
  // 等待当前消息对应的处理链结束。
  co_await std::visit(overloaded{
    [] (Ref<MOSDECSubOpWrite>) -> interruptible_future<> {
      // 写请求已经提前返回，落到这个分支说明分派不一致。
      ceph_abort_msg("handled by with_write()");
    },
    [pg] (Ref<MOSDECSubOpWriteReply> concrete_req) {
      // 只有带 committed 标志的回执才更新远端落盘进度并让后端扣减待提交数。
      // 计数归零只触发尝试，读改写队列还要等队首的提交和缓存操作都结束。
      return pg->handle_rep_write_reply(std::move(concrete_req));
    },
    [pg] (Ref<MOSDECSubOpRead> concrete_req) {
      // PG 调用后端读取分片，并把结果发回主分片。
      return pg->handle_rep_read_op(std::move(concrete_req));
    },
    [ec_backend] (Ref<MOSDECSubOpReadReply> concrete_req) {
      // 读回执直接交给后端汇集，避免再次触发一次分片读。
      return ec_backend->handle_rep_read_reply(
        std::move(concrete_req)
      // 后端声明的错误在回执路径被视为非预期。
      ).handle_error_interruptible(
        crimson::ct_error::assert_all("unexpected error"));
    }}, req);
  // throttle destructs here if set
}

// 依次保证写入日志、等待本地提交和发送回执三个阶段的顺序。
ECRepRequest::interruptible_future<>
ECRepRequest::with_write(
  ShardServices &shard_services, Ref<PG> pg,
  Ref<MOSDECSubOpWrite> m)
{
  // Hold process until the sub-write is in the log, as RepRequest does, so
  // writes reach the log in arrival order; the throttle comes after it.
  // 先占用有序独占阶段，防止配额授予顺序改变日志顺序。
  co_await this->template enter_stage<interruptor>(pg->repop_pipeline.process);
  // classic OSD uses SchedulerClass::immediate for EC write sub-ops
  // immediate bypasses mClock and goes directly to high_priority queue
  // 立即类别仍要取得叶级槽位，持有到发送结束或中断。
  auto throttle = co_await interruptor::make_interruptible(
    shard_services.get_throttle(
      scheduler::params_t{
        1, // irrelevant for immediate class
        static_cast<unsigned>(m->get_priority()),
        0,
        SchedulerClass::immediate},
      scheduler::throttle_level_t::leaf));
  // 子写入日志后，PG 把当时的 last_complete 和已提交标志写入预制回复，此刻还不能发送。
  auto [committed, reply] = co_await pg->handle_rep_write_op(std::move(m));
  // Transitions from OrderedExclusive->OrderedConcurrent cannot block
  // 同步转入可并发等待的阶段，让下一笔子写可以进入日志。
  this->enter_stage_sync(pg->repop_pipeline.wait_commit);
  // 等后端提交并更新本地落盘进度后才允许发送。
  co_await std::move(committed);
  // the replies leave in the order of the sub-writes, as RepRequest's do
  // 按子写顺序进入回复阶段，避免后提交的回执抢先发出。
  co_await this->template enter_stage<interruptor>(
    pg->repop_pipeline.send_reply);
  logger().debug("{}: sending reply", *this);
  // 使用 PG 所在分片的服务，按当前映射把回执发给主 OSD。
  co_await interruptor::make_interruptible(
    pg->get_shard_services().send_to_osd(
      pg->get_primary().osd, std::move(reply), pg->get_osdmap_epoch()));
  // throttle destructs here -> release_throttle()
}

// 在目标核验证后端类型，确保中断也能清理 PG 阶段。
seastar::future<> ECRepRequest::with_pg(
  ShardServices &shard_services, Ref<PG> pg)
{
  logger().debug("{}: ECRepRequest::with_pg", *this);

  // 强引用使异步回调访问的操作及其句柄保持有效。
  IRef ref = this;
  return interruptor::with_interruption(
    // 从当前 PG 借用纠删码后端，回调同时持有 PG。
    [this, pg, ec_backend=dynamic_cast<ECBackend*>(&pg->get_backend()), &shard_services] {
    // 这四类消息都要求目标池使用纠删码后端。
    assert(ec_backend);
    return  with_pg_interruptible(shard_services, pg, ec_backend);
  // 区间变化或停机后结束旧子操作，不在这里重排。
  }, [ref, this](std::exception_ptr) {
    logger().debug("{}: ECRepRequest::exception handling", *this);
    return seastar::now();
  }, pg, pg->get_osdmap_epoch()
  ).finally([this, pg, ref]() mutable {
    // leave the PG's pipeline stages while the PG is still alive
    // 等阶段退出完成再释放请求与 PG，避免句柄访问已销毁的流水线。
    return handle.complete().finally([ref, pg=std::move(pg)] {});
  });
}

}

