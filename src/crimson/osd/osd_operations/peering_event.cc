// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/core/future.hh>
#include <seastar/core/sleep.hh>

#include "messages/MOSDPGLog.h"

#include "common/Formatter.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osd.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/osd_connection_priv.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

SET_SUBSYS(osd);

namespace crimson::osd {

template <class T>
void PeeringEvent<T>::print(std::ostream &lhs) const
{
  lhs << "PeeringEvent("
      << "from=" << from
      << " pgid=" << pgid
      << " sent=" << evt.get_epoch_sent()
      << " requested=" << evt.get_epoch_requested()
      << " evt=" << evt.get_desc()
      << ")";
}

template <class T>
void PeeringEvent<T>::dump_detail(Formatter *f) const
{
  f->open_object_section("PeeringEvent");
  f->dump_stream("from") << from;
  f->dump_stream("pgid") << pgid;
  f->dump_int("sent", evt.get_epoch_sent());
  f->dump_int("requested", evt.get_epoch_requested());
  f->dump_string("evt", evt.get_desc());
  f->open_array_section("events");
  {
    std::apply([f](auto&... events) {
      (..., events.dump(f));
    }, static_cast<const T*>(this)->tracking_events);
  }
  f->close_section();
  f->close_section();
}


// 对等事件和映射推进必须在同一个 PG 处理阶段互斥。
template <class T>
PGPeeringPipeline &PeeringEvent<T>::peering_pp(PG &pg)
{
  return pg.peering_request_pg_pipeline;
}

// 有目标时按事件发送版本等待并执行，缺席时只走专门的收尾路径。
template <class T>
seastar::future<> PeeringEvent<T>::with_pg(
  ShardServices &shard_services, Ref<PG> pg)
{
  using interruptor = typename T::interruptor;
  LOG_PREFIX(PeeringEvent<T>::with_pg);
  // 没有创建信息的查找可能得到空引用。
  if (!pg) {
    WARNI("{}: pg absent, did not create", *this);
    // 让具体事件决定是否仍需向查询者应答。
    on_pg_absent(shard_services);
    // 先退出查找阶段，发送空结果无需占住该位置。
    that()->get_handle().exit();
    // 没有 PG 可供提交事务，改由分片服务处理待发消息。
    return complete_rctx_no_pg(shard_services);
  }
  DEBUGI("start");

  // 中断基准取事件发送版本，排队前已经过期的事件也能被识别。
  return interruptor::with_interruption([this, pg, &shard_services] {
    LOG_PREFIX(PeeringEvent<T>::with_pg);
    DEBUGI("{} {}: pg present", interruptor::get_interrupt_cond(), *this);
    // 事件先按序进入等待阶段，此时推进映射仍能进入处理阶段。
    return this->template enter_stage<interruptor>(peering_pp(*pg).await_map
    ).then_interruptible([this, pg] {
      // 将等待登记到本事件，等待的是目标 PG 自身的进度。
      return this->template with_blocking_event<
	PG_OSDMapGate::OSDMapBlocker::BlockingEvent
	>([this, pg](auto &&trigger) {
	  // 至少追到发送方使用的映射才可解释事件。
	  return pg->osdmap_gate.wait_for_map(
	    std::move(trigger), evt.get_epoch_sent());
	});
    }).then_interruptible([this, pg](auto) {
      // 取得独占处理位置后才能修改对等状态，避免与映射推进交错。
      return this->template enter_stage<interruptor>(peering_pp(*pg).process);
    }).then_interruptible([this, pg, &shard_services] {
      /* The DeleteSome event invokes PeeringListener::do_delete_work, which
       * needs to return (without a future) the object to start with on the next
       * call.  As a consequence, crimson's do_delete_work implementation needs
       * to use get() for the object listing.  To support that, we wrap
       * PG::do_peering_event with interruptor::async here.
       *
       * Otherwise, it's not ok to yield during peering event handler. Doing so
       * allows other continuations to observe PeeringState in the middle
       * of, for instance, a map advance.  The interface *does not* support such
       * usage.  DeleteSome happens not to trigger that problem so it's ok for
       * now, but we'll want to remove that as well.
       * https://tracker.ceph.com/issues/66708
       */
      // 为分批删除中同步等待对象列表提供执行环境，普通状态转换仍须避免中途让出。
      return interruptor::async([this, pg, &shard_services] {
	// PG 已删除或请求、发送版本任一早于最近重置时，跳过状态机，仍执行下方的上下文收尾。
	pg->do_peering_event(evt, ctx);
	// 等上下文分派结束才交还处理位置。
	complete_rctx(shard_services, pg).get();
      }).then_interruptible([this] {
	// 正常路径等待阶段完成后再结束本事件。
	return that()->get_handle().complete();
      });
    });
  // 区间变化或停机时放弃旧事件，不在当前状态上重放。
  }, [this](std::exception_ptr ep) {
    LOG_PREFIX(PeeringEvent<T>::with_pg);
    DEBUGI("{}: interrupted with {}", *this, ep);
  }, pg, evt.get_epoch_sent()).finally([this] {
    logger().debug("{}: exit", *this);
    // 中断可能越过正常完成回调，仍需退出所占阶段。
    that()->get_handle().exit();
  });
}

// 基类对缺席 PG 不生成响应，远端查询有专门实现。
template <class T>
void PeeringEvent<T>::on_pg_absent(ShardServices &)
{
  using interruptor = typename T::interruptor;
  LOG_PREFIX(PeeringEvent<T>::on_pg_absent);
  DEBUGI("{}: pg absent, dropping", *this);
}

// 将本次积累的事务与消息一次性交给 PG。
template <class T>
typename PeeringEvent<T>::template interruptible_future<>
PeeringEvent<T>::complete_rctx(ShardServices &shard_services, Ref<PG> pg)
{
  using interruptor = typename T::interruptor;
  LOG_PREFIX(PeeringEvent<T>::complete_rctx);
  DEBUGI("{}: submitting ctx", *this);
  // PG 同时安排上下文分派和已排队的单例服务操作。
  return pg->complete_rctx(std::move(ctx));
}

// 从来源连接取得对等事件专用流水线。
ConnectionPipeline &RemotePeeringEvent::get_connection_pipeline()
{
  return get_osd_priv(&get_connection()
  ).peering_request_conn_pipeline;
}

// 在目标核按对等消息类别排队查找或创建 PG。
PerShardPipeline &RemotePeeringEvent::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_peering_request_pipeline();
}

// 即使本地没有目标 PG，也能报告查询所需的空状态。
void RemotePeeringEvent::on_pg_absent(ShardServices &shard_services)
{
  // 仅查询事件需要合成回复，其他事件不会在此生成消息。
  if (auto& e = get_event().get_event();
      e.dynamic_type() == MQuery::static_type()) {
    // 无 PG 可读取版本，使用分片服务的当前映射。
    const auto map_epoch =
      shard_services.get_map()->get_epoch();
    const auto& q = static_cast<const MQuery&>(e);
    // 以被查询分片构造空信息，不能误用发起者的分片号。
    const pg_info_t empty{spg_t{pgid.pgid, q.query.to}};
    // 日志和完整日志查询都要求日志类型的应答。
    if (q.query.type == q.query.LOG ||
	q.query.type == q.query.FULLLOG)  {
      // 同时携带本地映射版本与原查询版本，供对端识别过期响应。
      auto m = crimson::make_message<MOSDPGLog>(q.query.from, q.query.to,
					     map_epoch, empty,
					     q.query.epoch_sent);
      // 先把空日志排到查询者名下，由缺席收尾统一发送。
      ctx.send_osd_message(q.from.osd, std::move(m));
    } else {
      // 其他查询用空信息和空历史区间构造通知。
      ctx.send_notify(q.from.osd, {q.query.from, q.query.to,
				   q.query.epoch_sent,
				   map_epoch, empty,
				   PastIntervals{},
				   PG_FEATURE_CRIMSON_ALL});
    }
  }
}

// 远端事件有 PG 时沿用完整提交，否则只分派消息。
RemotePeeringEvent::interruptible_future<> RemotePeeringEvent::complete_rctx(
  ShardServices &shard_services,
  Ref<PG> pg)
{
  // 有目标集合时才能提交对等事务。
  if (pg) {
    return PeeringEvent::complete_rctx(shard_services, pg);
  } else {
    // 空目标没有可提交的集合，保留消息发送路径。
    return shard_services.dispatch_context_messages(std::move(ctx));
  }
}

// 公共入口在查找落空时直接走这里发送合成的查询响应。
seastar::future<> RemotePeeringEvent::complete_rctx_no_pg(
  ShardServices &shard_services)
{
  return shard_services.dispatch_context_messages(std::move(ctx));
}

// 本地事件无需重新定位 PG，延迟结束后使用所持 PG 的分片服务。
seastar::future<> LocalPeeringEvent::start()
{
  LOG_PREFIX(LocalPeeringEvent::start);
  DEBUGI("{}: start", *this);

  // 以强引用覆盖休眠和异步处理，避免回调访问已释放事件。
  IRef ref = this;
  auto maybe_delay = seastar::now();
  // 非零秒数换算成最接近的毫秒后休眠。
  if (delay) {
    maybe_delay = seastar::sleep(
      std::chrono::milliseconds(std::lround(delay * 1000)));
  }
  // 等待期间可能已经切换区间，公共入口仍按原发送版本判断。
  return maybe_delay.then([this] {
    // 从已绑定 PG 取服务，确保使用其所属核的状态。
    return with_pg(pg->get_shard_services(), pg);
  // 最终回调持有事件引用，正常和异常退出都在此后释放。
  }).finally([ref=std::move(ref)] {
    LOG_PREFIX(LocalPeeringEvent::start);
    DEBUGI("{}: complete", *ref);
  });
}


LocalPeeringEvent::~LocalPeeringEvent() {}

template class PeeringEvent<RemotePeeringEvent>;
template class PeeringEvent<LocalPeeringEvent>;

}
