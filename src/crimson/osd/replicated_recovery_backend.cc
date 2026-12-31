// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <fmt/format.h>
#include <fmt/ostream.h>
#include <seastar/core/future.hh>
#include <seastar/core/do_with.hh>

#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_backend.h"
#include "osd/osd_types_fmt.h"
#include "replicated_recovery_backend.h"
#include "msg/Message.h"

SET_SUBSYS(osd);

using std::less;
using std::map;
using std::string;

namespace crimson::osd {

// 沿用 PG 的存储索引，让恢复事务落到该集合对应的存储实例。
ReplicatedRecoveryBackend::ReplicatedRecoveryBackend(
  crimson::osd::PG& pg,
  crimson::osd::ShardServices& shard_services,
  crimson::os::CollectionRef coll,
  PGBackend* backend)
    : RecoveryBackend(pg, shard_services, coll, pg.get_store_index(), backend)
{}

// 主端先补齐自身缺失，再以读锁保护向其他目标推送的数据。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::recover_object(
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::recover_object);
  DEBUGDPP("{}, {}", pg, soid, need);
  // always add_recovering(soid) before recover_object(soid)
  // 调用方必须已按对象登记，以便后续消息回到同一等待器。
  assert(is_recovering(soid));
  // start tracking the recovery of soid
  // 本地已有对象时直接进入读取阶段，否则等拉取结束。
  return maybe_pull_missing_obj(soid, need).then_interruptible([FNAME, this, soid, need] {
    DEBUGDPP("loading obc: {}", pg, soid);
    // 在目标对象读锁下复查存在性，锁的作用域覆盖回调返回的推送链。
    return pg.obc_loader.with_obc<RWState::RWREAD>(soid,
      [FNAME, this, soid, need](auto head, auto obc) {
	    // 回填排队到取锁期间若对象被删，不能再从旧版本推送数据。
	    if (!obc->obs.exists) {
	      // XXX: this recovery must be triggered by backfills and the corresponding
	      //      object must have been deleted by some client request after the object
	      //      is enqueued for push but before the lock is acquired by the recovery.
	      //
	      //      Abort the recovery in this case. A MOSDPGRecoveryDelete must have been
	      //      sent, for this object to peers, by the client request that deleted it.
	      DEBUGDPP("obj={}, v={} not found on primary, aborting backfill", pg, soid, need);
      
	      // if client delete request sent MOSDPGRecoveryDelete, we need to wait 
	      // for MOSDPGRecoveryDeleteReply from peers. 
	      // 并发删除通过 send_recovery_deletes 在同一等待器中登记各目标。
	      auto& recovery_waiter = get_recovering(soid);
	      // 只有已登记的目标才需要等待，避免为不存在的推送新建承诺。
	      if (recovery_waiter.has_pushes()) {
	    	DEBUGDPP("obj={}, v={} waiting for pushes", pg, soid, need);
	        // 让所有已登记回复汇合，PG 中断可结束后续处理。
	        return interruptor::make_interruptible(
	          recovery_waiter.wait_for_all_pushes()
	        ).then_interruptible([this, soid] {
	          object_stat_sum_t stat_diff;
	          // 按一个恢复对象记账，即使有多个删除目标。
	          stat_diff.num_objects_recovered = 1;
	          // 以删除方式全局收尾，此分支未设置恢复读标记。
	          pg.get_recovery_handler()->on_global_recover(soid, stat_diff, true);
	        });
	      }
	      // 没有待确认的目标就直接返回，此处分支没有另报全局完成。
	      return interruptor::now();
	    }
      DEBUGDPP("loaded obc: {}", pg, obc->obs.oi.soid);
      auto& recovery_waiter = get_recovering(soid);
      // 等待器持有目标上下文，供分块读取和中断清理访问。
      recovery_waiter.obc = obc;
      // 已持有读锁，此调用只设置恢复读标记，不再次取锁。
      recovery_waiter.obc->wait_recovery_read();
      // 进入各目标的推送流程，外层读锁继续保护源版本。
      return maybe_push_shards(head, soid, need);
    // 禁止把给定克隆重新解析到别的快照对象。
    }, false).handle_error_interruptible(
      // 上下文加载错误在此记录并转为正常返回，没有启动推送。
      crimson::osd::PG::load_obc_ertr::all_same_way([FNAME, this, soid](auto& code) {
      // TODO: may need eio handling?
      ERRORDPP("saw error code {}, ignoring object {}", pg, code, soid);
      return seastar::now();
    }));
  });
}

// 主端为每个缺失目标分别准备首块，等所有目标结束后统一记账。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::maybe_push_shards(
  const crimson::osd::ObjectContextRef &head_obc,
  const hobject_t& soid,
  eversion_t need)
{
  // 让目标列表活到并行遍历完成，避免异步引用失效。
  return seastar::do_with(
    // 按当前各副本缺失表选择接收者。
    get_shards_to_push(soid),
    [this, need, soid, head_obc](auto &shards) {
    // 各目标可以并行，单个目标的下一块由其回包驱动。
    return interruptor::parallel_for_each(
      shards,
      [this, need, soid, head_obc](auto shard) {
      // 每个副本可用的克隆不同，需要单独计算发送范围。
      return prep_push_to_replica(soid, need, shard
      ).then_interruptible([this, soid, shard](auto push) {
        // 首块携带来源、PG 和地图代次，接收端可据此过滤旧消息。
        auto msg = crimson::make_message<MOSDPGPush>();
        msg->from = pg.get_pg_whoami();
        msg->pgid = pg.get_pgid();
        msg->map_epoch = pg.get_osdmap_epoch();
        msg->min_epoch = pg.get_last_peering_reset();
        // 传播修复状态，供副本在本地恢复时统计。
        msg->is_repair = pg.get_peering_state().is_repair();
        // 移交当前块并按 PG 的恢复优先级发送。
        msg->pushes.push_back(std::move(push));
        msg->set_priority(pg.get_recovery_op_priority());
        // 发送前先订阅该目标的确认，快速回包也能找到等待者。
        seastar::future<> push_future = get_recovering(soid).wait_for_pushes(shard);
        // 等待网络发送完成，随后才衔接已经登记的目标等待。
        return interruptor::make_interruptible(
            shard_services.send_to_osd(shard.osd,
                                       std::move(msg),
                                       pg.get_osdmap_epoch()))
        .then_interruptible(
          [push_future = std::move(push_future)]() mutable {
          // 中间块的回包只驱动续发，末块才兑现这份等待。
          return std::move(push_future);
        });
      });
    });
  }).then_interruptible([this, soid] {
    // 所有目标都已结束，读取仍保留在等待器中的统计。
    auto &recovery = get_recovering(soid);
    // 有推送时选取表中第一份统计，避免按副本数重复计算对象。
    if (auto push_info = recovery.pushing.begin();
        push_info != recovery.pushing.end()) {
      // 通知 PG 全局完成，随后等待器可能从恢复表移除。
      pg.get_recovery_handler()->on_global_recover(soid,
                                                   push_info->second.stat,
                                                   false);
    // 仅拉取过而没有推送目标时改用拉取累计值。
    } else if (recovery.pull_info) {
      // no push happened (empty get_shards_to_push()) but pull actually did
      pg.get_recovery_handler()->on_global_recover(soid,
                                                   recovery.pull_info->stat,
                                                   false);
    } else {
      // 两者都没有时这里不产生全局恢复通知。
      // no pulls, no pushes
    }
    return seastar::make_ready_future<>();
  // 普通推送异常先拆除本轮资源，再传回原始异常。
  }).handle_exception_interruptible([this, soid](auto e) {
    auto &recovery = get_recovering(soid);
    // 只有已绑定上下文的恢复才清除恢复读标记。
    if (recovery.obc) {
      recovery.obc->drop_recovery_read();
    }
    // 主动释放所有克隆源锁，不能等其他引用最终销毁。
    recovery.drop_clone_locks();
    // 删除失败登记，使后续恢复可重新登记此对象。
    recovering.erase(soid);
    // 向发起方传播异常，此处没有调用 set_recovered 唤醒合并等待者。
    return seastar::make_exception_future<>(e);
  });
}

// 主端缺少本地对象时，从可用来源拉取所需内容。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::maybe_pull_missing_obj(
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::maybe_pull_missing_obj);
  DEBUGDPP("{}, {}", pg, soid, need);
  // 取当前缺失表判断是否需要网络拉取。
  pg_missing_tracker_t local_missing = pg.get_local_missing();
  // 仅远端缺失时跳过拉取，直接进入后续推送。
  if (!local_missing.is_missing(soid)) {
    // object is not missing, don't pull
    return seastar::make_ready_future<>();
  }
  // 仅 EAGAIN 重新准备拉取，区间变化或停机由外层中断路径处理。
  return interruptor::repeat_eagain([this, soid, need] {
    // 将重试信号加入加载上下文可能返回的错误集合。
    using prepare_pull_iertr =
      crimson::osd::ObjectContextLoader::load_obc_iertr::extend<
        crimson::ct_error::eagain>;

    // 每轮独立持有一个请求，直到准备和发送链结束。
    return seastar::do_with(
      PullOp{},
      [this, soid, need](PullOp &pull_op) {
        // 读锁保护对象头的快照集合，只在准备拉取期间持有。
        return pg.obc_loader.with_obc<RWState::RWREAD>(soid.get_head(),
          [this, soid, need, &pull_op](auto head, auto) {
          auto& recovery_waiter = get_recovering(soid);
          // 重试时替换上轮拉取状态，旧管理器随之释放。
          recovery_waiter.pull_info.emplace();
          auto &pull_info = *recovery_waiter.pull_info;
          // 在锁内确定来源、复制范围和首块游标。
          prepare_pull(head, pull_op, pull_info, soid, need);
          return seastar::now();
        }).si_then([this, soid, &pull_op]() {
            // 离开对象头读锁后重新从登记项取拉取目的地。
            auto& recovery_waiter = get_recovering(soid);
            auto &pull_info = *recovery_waiter.pull_info;
            // 构造带本端身份及恢复优先级的拉取消息。
            auto msg = crimson::make_message<MOSDPGPull>();
            msg->from = pg.get_pg_whoami();
            msg->set_priority(pg.get_recovery_op_priority());
            msg->pgid = pg.get_pgid();
            // 当前地图和最近对等重置分别界定发送代次和最低代次。
            msg->map_epoch = pg.get_osdmap_epoch();
            msg->min_epoch = pg.get_last_peering_reset();
            // 把准备好的单个对象请求移入消息。
            msg->set_pulls({std::move(pull_op)});
            // 发往本轮选中的数据源，不向所有副本广播。
            return shard_services.send_to_osd(
              pull_info.from.osd,
              std::move(msg),
              pg.get_osdmap_epoch()
            ).then([this, soid]() -> prepare_pull_iertr::future<> {
                // 拉取在发送返回后才订阅，依赖响应处理时本轮承诺已经建立。
                auto& recovery_waiter = get_recovering(soid);
                // 末块提交唤醒此处，来源失效则由外层循环重试。
                return recovery_waiter.wait_for_pull();
              });
           });
       });
  }).handle_error_interruptible(
    // 重试循环之外剩余的声明错误按断言处理。
    crimson::ct_error::assert_all("{} {} error with {} need {}",
                                      std::cref(pg), FNAME, soid, need)
  );
}

// 将已知删除版本并行传播给仍缺该对象操作的远端。
RecoveryBackend::interruptible_future<>
RecoveryBackend::push_delete(
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::push_delete);
  DEBUGDPP("{}, {}", pg, soid, need);
  // 冻结本轮对等重置代次，供各目标过滤旧消息。
  epoch_t min_epoch = pg.get_last_peering_reset();

  // 至少应包含本地成员，空集合不能启动恢复。
  assert(pg.get_acting_recovery_backfill().size() > 0);
  // 逐个检查参与服务、恢复或回填的成员。
  return interruptor::parallel_for_each(pg.get_acting_recovery_backfill(),
    [FNAME, this, soid, need, min_epoch](pg_shard_t shard)
    -> interruptible_future<> {
    // 本地删除由调用方处理，无需向自己发消息。
    if (shard == pg.get_pg_whoami())
      return seastar::make_ready_future<>();
    // 查找该目标独立的缺失记录。
    auto iter = pg.get_shard_missing().find(shard);
    // 未登记缺失表的成员不参与本轮删除。
    if (iter == pg.get_shard_missing().end())
      return seastar::make_ready_future<>();
    // 只有仍缺该对象版本的成员需要补删。
    if (iter->second.is_missing(soid)) {
      DEBUGDPP("will remove {} from {}", pg, soid, shard);
      // 先让 PG 登记对该副本的恢复开始。
      pg.begin_peer_recover(shard, soid);
      // 用目标的分片号构造接收端 PG 标识。
      spg_t target_pg(pg.get_info().pgid.pgid, shard.shard);
      auto msg = crimson::make_message<MOSDPGRecoveryDelete>(
	  pg.get_pg_whoami(), target_pg, pg.get_osdmap_epoch(), min_epoch);
      // 按恢复优先级携带对象及所需删除版本。
      msg->set_priority(pg.get_recovery_op_priority());
      msg->objects.push_back(std::make_pair(soid, need));
      // 发送前登记等待，与数据推送共用按目标核销的承诺。
      seastar::future<> push_future = get_recovering(soid).wait_for_pushes(shard);
      // 发送成功只表示消息已交出，仍要等删除回复。
      return interruptor::make_interruptible(
	  shard_services.send_to_osd(shard.osd, std::move(msg),
				     pg.get_osdmap_epoch())).then_interruptible(
        [push_future = std::move(push_future)]() mutable {
        // 删除确认回到主端后才解除该目标的等待。
        return std::move(push_future);
      });
    }
    // 对象未记缺的副本无需推进删除进度。
    return seastar::make_ready_future<>();
  });
}

// 副本完成本地删除及恢复状态提交后回送删除确认。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_recovery_delete(
  Ref<MOSDPGRecoveryDelete> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_recovery_delete);
  DEBUGDPP("{}", pg, *m);

  // 当前协议路径按每条消息一个对象读取首项。
  auto& p = m->objects.front(); //TODO: only one delete per message for now.
  // 用本机当前地图版本标记此次异步删除的起点。
  return local_recover_delete(p.first, p.second, pg.get_osdmap_epoch())
  .then_interruptible(
    [this, m] {
    // 只有本地流程正常结束才构造回复，沿用请求优先级。
    auto reply = crimson::make_message<MOSDPGRecoveryDeleteReply>();
    reply->from = pg.get_pg_whoami();
    reply->set_priority(m->get_priority());
    // 将确认指向发起分片并保留原消息的代次范围。
    reply->pgid = spg_t(pg.get_info().pgid.pgid, m->from.shard);
    reply->map_epoch = m->map_epoch;
    reply->min_epoch = m->min_epoch;
    // 原样带回对象及版本，供主端匹配恢复记录。
    reply->objects = m->objects;
    // 沿分片服务将确认发回原请求方。
    return shard_services.send_to_osd(m->from.osd, std::move(reply), pg.get_osdmap_epoch());
  });
}

// 用独立事务保存本地恢复状态，等待存储提交再通知巡检。
RecoveryBackend::interruptible_future<>
RecoveryBackend::on_local_recover_persist(
  const hobject_t& soid,
  const ObjectRecoveryInfo& _recovery_info,
  bool is_delete,
  epoch_t epoch_frozen)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::on_local_recover_persist);
  DEBUGDPP("", pg);
  // 在异步准备和提交期间保留同一事务实例。
  return seastar::do_with(
    ceph::os::Transaction(),
    [FNAME, this, soid, &_recovery_info, is_delete, epoch_frozen](auto &t) {
    // 让恢复处理器更新快照映射和缺失记录，传入删除与修复标志。
    return pg.get_recovery_handler()->on_local_recover(
      soid, _recovery_info, is_delete, t,
      pg.get_peering_state().is_repair()
    ).then_interruptible([FNAME, this, &t] {
      DEBUGDPP("submitting transaction", pg);
      // 在 PG 的集合上提交刚追加的恢复元数据。
      return crimson::os::with_store_do_transaction(
        shard_services.get_store(pg.get_store_index()),
        coll, std::move(t));
    }).then_interruptible(
      // 捕获完整版本快照和恢复版本，避免在提交回调里改读后续进度。
      [this, epoch_frozen, last_complete = pg.get_info().last_complete,
       version = _recovery_info.version] {
      // Only now is the recovered/deleted object actually durable in the
      // local object store; let a waiting scrub chunk scan proceed against it.
      // 本地事务已持久化，允许巡检按该版本继续。
      pg.scrubber.on_log_update(version);
      // 由处理器复查冻结代次，跨过对等重置时不推进磁盘完整位置。
      pg.get_recovery_handler()->_committed_pushed_object(epoch_frozen, last_complete);
      return seastar::make_ready_future<>();
    });
  });
}

// 先按本地存在性移除对象，再持久化该删除版本的恢复状态。
RecoveryBackend::interruptible_future<>
RecoveryBackend::local_recover_delete(
  const hobject_t& soid,
  eversion_t need,
  epoch_t epoch_to_freeze)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::local_recover_delete);
  DEBUGDPP("{}, {}", pg, soid, need);
  // 从数据后端加载元数据，决定是否需要物理删除事务。
  return backend->load_metadata(soid).safe_then_interruptible([FNAME, this]
    (auto lomt) -> interruptible_future<> {
    // 仅对象仍存在时才需要清除本体和快照映射。
    if (lomt->os.exists) {
      // 单独保存删除事务，后续恢复进度另行提交。
      return seastar::do_with(ceph::os::Transaction(),
        [FNAME, this, lomt = std::move(lomt)](auto& txn) mutable {
        // 将元数据所有权传给可中断任务，避免异步访问失效引用。
        return interruptor::async([this, lomt=std::move(lomt), &txn] {
          // 按元数据中的对象标识同时处理可能存在的快照索引。
          pg.remove_maybe_snapmapped_object(txn, lomt->os.oi.soid);
        }).then_interruptible(
	  [FNAME, this, &txn]() mutable {
	  DEBUGDPP("submitting transaction", pg);
	  // 等待删除事务完成后再进入恢复进度阶段。
	  return crimson::os::with_store_do_transaction(
      shard_services.get_store(pg.get_store_index()),
      coll,
      std::move(txn));
	});
      });
    }
    // 本地已经不存在时跳过删除，仍需登记恢复版本。
    return seastar::make_ready_future<>();
  }).safe_then_interruptible([this, soid, epoch_to_freeze, need] {
    // 让恢复描述活到进度事务结束。
    return seastar::do_with(
      ObjectRecoveryInfo(),
      [soid, need, this, epoch_to_freeze](auto &recovery_info) {
      // 所需版本来自删除记录，无需从已移除对象读取。
      recovery_info.soid = soid;
      recovery_info.version = need;
      // 删除标志使恢复处理器跳过重建对象状态。
      return on_local_recover_persist(soid, recovery_info,
                                      true, epoch_to_freeze);
    });
  // 对加载接口声明的错误也走删除进度路径，此处不再尝试移除本体。
  }, PGBackend::load_metadata_ertr::all_same_way(
      [this, soid, epoch_to_freeze, need] (auto e) {
      return seastar::do_with(
        ObjectRecoveryInfo(),
        [soid, need, this, epoch_to_freeze](auto &recovery_info) {
        // 即使未取得元数据，仍使用请求携带的对象和版本。
        recovery_info.soid = soid;
        recovery_info.version = need;
        // 继续用原地图代次校验异步提交的适用区间。
        return on_local_recover_persist(soid, recovery_info,
                                        true, epoch_to_freeze);
      });
    })
  );
}

// 协调主端和其他副本补齐同一删除版本。
RecoveryBackend::interruptible_future<>
RecoveryBackend::recover_delete(
  const hobject_t &soid, eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::recover_delete);
  DEBUGDPP("{}, {}", pg, soid, need);

  // 记录本地删除前的地图代次，异步返回后据此复查。
  epoch_t cur_epoch = pg.get_osdmap_epoch();
  // 统计跨越本地和远端阶段，直到全局收尾。
  return seastar::do_with(object_stat_sum_t(),
    [FNAME, this, soid, need, cur_epoch](auto& stat_diff) {
    // 先在主端落实删除，之后才决定是否发往远端。
    return local_recover_delete(soid, need, cur_epoch).then_interruptible(
      [FNAME, this, &stat_diff, cur_epoch, soid, need]()
      -> interruptible_future<> {
      // 若对等状态已重置，不能按旧成员关系安排补删。
      if (!pg.has_reset_since(cur_epoch)) {
	bool object_missing = false;
	// 这里只判断有无远端缺失，真正发送时会再次遍历。
	for (const auto& shard : pg.get_acting_recovery_backfill()) {
	  // 本机已在上一阶段处理。
	  if (shard == pg.get_pg_whoami())
	    continue;
	  // 找到首个需要删除的目标即可结束探测。
	  if (pg.get_shard_missing(shard).is_missing(soid)) {
	    DEBUGDPP(
	      "soid {} needs to be deleted from replica {}",
	      pg, soid, shard);
	    object_missing = true;
	    break;
	  }
	}

	// 无远端工作时在本地计入一个恢复对象。
	if (!object_missing) {
	  stat_diff.num_objects_recovered = 1;
	  return seastar::make_ready_future<>();
	} else {
	  // 有缺失时等待所有相关副本的删除回复。
	  return push_delete(soid, need);
	}
      }
      // 已重置时跳过远端发送，后续仍受可中断回调约束。
      return seastar::make_ready_future<>();
    }).then_interruptible([this, soid, &stat_diff] {
      // 异步等待后重新读取本地日志缺失表。
      const auto &missing = pg.get_peering_state().get_pg_log().get_missing();
      // 只有本机不再缺少此对象才报告删除恢复完成。
      if (!missing.is_missing(soid)) {
        // 全局收尾唤醒同一对象上的其他请求。
        pg.get_recovery_handler()->on_global_recover(soid, stat_diff, true);
      }
      return seastar::make_ready_future<>();
    });
  });
}

// 根据接收端已有内容决定哪些字节必须通过网络推送。
RecoveryBackend::interruptible_future<PushOp>
ReplicatedRecoveryBackend::prep_push_to_replica(
  const hobject_t& soid,
  eversion_t need,
  pg_shard_t pg_shard)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::prep_push_to_replica);
  DEBUGDPP("{}, {}", pg, soid, need);

  // 从本次恢复登记中取得读锁保护的源上下文。
  auto& recovery_waiter = get_recovering(soid);
  auto& obc = recovery_waiter.obc;
  // 克隆推送需另带对象头快照集合，普通对象保留默认值。
  SnapSet push_info_ss; // only populated if soid is_snap()
  clone_overlap_commit_t committed;
  // 选择候选克隆时使用目标副本的缺失表。
  const auto& missing =
    pg.get_shard_missing().find(pg_shard)->second;

  // are we doing a clone on the replica?
  // 有效快照克隆可尝试复用相邻版本的重叠区间。
  if (soid.snap && soid.snap < CEPH_NOSNAP) {
    // 先还原对象头标识，核实本地是否有可用的快照关系。
    hobject_t head = soid;
    head.snap = CEPH_NOSNAP;

    // try to base push off of clones that succeed/preceed poid
    // we need the head (and current SnapSet) locally to do that.
    // 本机缺少对象头时不能依赖快照集合推算重叠。
    if (pg.get_local_missing().is_missing(head)) {
      DEBUGDPP("missing head {}, pushing raw clone",
	       pg, head);
      // 非空克隆从零开始发送全部字节，空对象仍需传元数据。
      if (obc->obs.oi.size) {
        committed.subsets.data_subset.insert(0, obc->obs.oi.size);
      }
      // 直接按原始数据准备首块，不传入任何克隆锁。
      return prep_push(soid,
                       need,
                       pg_shard,
                       committed.subsets,
                       push_info_ss);
    }
    // 对象头可用时要求上下文中有共享快照集合。
    auto ssc = obc->ssc;
    ceph_assert(ssc);
    // 保存快照集合副本供目标恢复克隆映射。
    push_info_ss = ssc->snapset;
    DEBUGDPP("snapset is {}", pg, ssc->snapset);

    // 结合目标缺失项和回填边界规划候选，再实际尝试读锁。
    committed = commit_clone_overlap_plan(
      crimson::osd::calc_clone_subsets(
        ssc->snapset, soid,
        missing,
        // get_peer_info() asserts `peer_info` existence.
        pg.get_peering_state().get_peer_info(
          pg_shard).last_backfill));
  // 推送对象头时可从已有克隆中选择复用来源。
  } else if (soid.snap == CEPH_NOSNAP) {
    // pushing head or unversioned object.
    // base this on partially on replica's clones?
    // 头对象的重叠关系也必须来自当前快照集合。
    auto ssc = obc->ssc;
    ceph_assert(ssc);
    DEBUGDPP("snapset is {}", pg, ssc->snapset);
    // 以对象头实际大小限定可复用范围，按目标水位筛选来源。
    committed = commit_clone_overlap_plan(
      crimson::osd::calc_head_subsets(
        obc->obs.oi.size,
        ssc->snapset, soid,
        missing,
        pg.get_peering_state().get_peer_info(
          pg_shard).last_backfill));
  }
  // 将最终区间和对应锁一起交给本目标的推送状态。
  return prep_push(soid,
                   need,
                   pg_shard,
                   committed.subsets,
                   push_info_ss,
                   std::move(committed.clone_locks));
}

// 登记一个目标的恢复元数据，用锁内的对象状态构造首块。
RecoveryBackend::interruptible_future<PushOp>
ReplicatedRecoveryBackend::prep_push(
  const hobject_t& soid,
  eversion_t need,
  pg_shard_t pg_shard,
  const crimson::osd::subsets_t& subsets,
  const SnapSet push_info_ss,
  std::vector<ObjectContextLoader::Manager>&& clone_locks)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::prep_push);
  DEBUGDPP("{}, {}", pg, soid, need);
  // 取得共享源对象，各目标的进度随后分别保存。
  auto& recovery_waiter = get_recovering(soid);
  auto& obc = recovery_waiter.obc;

  // 按目标分片区分并行推送，避免相互覆盖续传游标。
  auto& push_info = recovery_waiter.pushing[pg_shard];
  // 先通知 PG 此成员开始恢复，再核对缺失项。
  pg.begin_peer_recover(pg_shard, soid);
  const auto pmissing_iter = pg.get_shard_missing().find(pg_shard);
  // 从该成员的缺失记录读取旧对象和映射的可复用情况。
  const auto missing_iter = pmissing_iter->second.get_items().find(soid);
  // 调用方选中的对象必须仍在目标缺失表内。
  assert(missing_iter != pmissing_iter->second.get_items().end());

  // 保存源上下文和邻接克隆读锁，跨过首块发送等待。
  push_info.obc = obc;
  push_info.clone_locks = std::move(clone_locks);
  // 设置逻辑字节大小，并分别登记网络复制与克隆复制范围。
  push_info.recovery_info.size = obc->obs.oi.size;
  push_info.recovery_info.copy_subset = subsets.data_subset;
  push_info.recovery_info.clone_subset = subsets.clone_subsets;
  // 记录快照关系和实际读取到的对象元数据。
  push_info.recovery_info.ss = push_info_ss;
  push_info.recovery_info.soid = soid;
  push_info.recovery_info.oi = obc->obs.oi;
  // Push the version of the data actually being sent (read under
  // the obc lock), not the need captured before the lock was taken:
  // an async-target write can advance need in between
  // 排队后版本可能前进，回复记账须对应实际推送的数据。
  push_info.recovery_info.version = obc->obs.oi.version;
  // 目标已有对象时，接收方可保留无需传输的本地范围。
  push_info.recovery_info.object_exist =
    missing_iter->second.clean_regions.object_is_exist();
  // 映射未标脏时先尝试省略键值，跨块时可能重新要求传输。
  push_info.recovery_progress.omap_complete =
    !missing_iter->second.clean_regions.omap_is_dirty();

  // 从目标自身的初始进度构造数据块，并累计本目标统计。
  return build_push_op(push_info.recovery_info,
                       push_info.recovery_progress,
                       &push_info.stat).then_interruptible(
    [this, soid, pg_shard](auto push_op) {
    // 构造完成后按对象和目标重新定位对应的进度槽。
    auto& recovery_waiter = get_recovering(soid);
    auto& push_info = recovery_waiter.pushing[pg_shard];
    // 保存已构造块的结束游标，等待回包后才继续构造下一块。
    push_info.recovery_progress = push_op.after_progress;
    return push_op;
  });

}

// 在对象头读锁内选定拉取源，建立两端一致的初始恢复描述。
void ReplicatedRecoveryBackend::prepare_pull(
  const crimson::osd::ObjectContextRef &head_obc,
  PullOp& pull_op,
  pull_info_t& pull_info,
  const hobject_t& soid,
  eversion_t need)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::prepare_pull);
  DEBUGDPP("{}, {}", pg, soid, need);

  // need 未写入首轮请求，先按本机缺失项决定是否重传映射，版本由源端首块提供。
  pg_missing_tracker_t local_missing = pg.get_local_missing();
  const auto missing_iter = local_missing.get_items().find(soid);
  // 可用来源由 PG 的缺失位置表提供，调用前必须已找到来源。
  auto &m = pg.get_missing_loc_shards();
  assert(m.contains(soid));
  auto &locs = m.at(soid);
  // 当前取候选集合首项，重试时重新查询而不沿用旧来源。
  auto iter = locs.begin();
  // 候选集合不能为空，此处没有无来源时的等待分支。
  assert(iter != locs.end());
  pg_shard_t fromshard = *(iter);

  // 用对象头的快照上下文计算可本地复用的字节范围。
  auto [recovery_info, clone_locks] =
    set_recovery_info(soid, head_obc->ssc);
  // 恢复描述随消息发出，锁管理器仅由本地拉取状态持有。
  pull_op.recovery_info = std::move(recovery_info);
  pull_info.clone_locks = std::move(clone_locks);
  pull_op.soid = soid;
  // 首次请求尚未完成数据，映射是否完成取决于脏标记。
  pull_op.recovery_progress.data_complete = false;
  pull_op.recovery_progress.omap_complete =
    !missing_iter->second.clean_regions.omap_is_dirty();
  // 数据字节游标从零开始，首块还需返回对象属性。
  pull_op.recovery_progress.data_recovered_to = 0;
  pull_op.recovery_progress.first = true;

  // 保存来源与对象标识，使地图更新时可检查源是否下线。
  pull_info.from = fromshard;
  pull_info.soid = soid;
  // 保留对象头引用，克隆响应本身不带对象头的快照属性。
  pull_info.head_ctx = head_obc;
  // 在移交消息前复制恢复描述和游标，后续响应据此推进。
  pull_info.recovery_info = pull_op.recovery_info;
  pull_info.recovery_progress = pull_op.recovery_progress;
}

// 根据本机可复用内容确定拉取范围，区分已知大小的克隆与未知大小的头。
ReplicatedRecoveryBackend::pull_recovery_info_t
ReplicatedRecoveryBackend::set_recovery_info(
  const hobject_t& soid,
  const crimson::osd::SnapSetContextRef ssc)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::set_recovery_info);
  // 从本地缺失跟踪器取目标的脏范围和原对象存在信息。
  pg_missing_tracker_t local_missing = pg.get_local_missing();
  const auto missing_iter = local_missing.get_items().find(soid);
  ObjectRecoveryInfo recovery_info;
  std::vector<ObjectContextLoader::Manager> clone_locks;
  // 克隆依赖对象头的快照关系，必须先补齐对象头。
  if (soid.is_snap()) {
    assert(!local_missing.is_missing(soid.get_head()));
    // 已有对象头还须具备快照上下文。
    assert(ssc);
    // 把快照关系随恢复描述保留，供末块恢复快照映射。
    recovery_info.ss = ssc->snapset;
    // 用本地缺失表与回填水位筛选邻居，只采纳能加锁的候选。
    auto committed = commit_clone_overlap_plan(
      crimson::osd::calc_clone_subsets(
        ssc->snapset, soid, local_missing, pg.get_info().last_backfill));
    // 将网络传输范围与克隆范围写回请求描述。
    crimson::osd::set_subsets(committed.subsets, recovery_info);
    // 取走管理器，防止函数返回时提前释放来源读锁。
    clone_locks = std::move(committed.clone_locks);
    DEBUGDPP("pulling {}", pg, recovery_info);
    // 快照集合必须记录该克隆的实际字节长度。
    ceph_assert(ssc->snapset.clone_size.count(soid.snap));
    recovery_info.size = ssc->snapset.clone_size[soid.snap];
  } else {
    // pulling head or unversioned object.
    // always pull the whole thing.
    // 对象头先以无符号最大值覆盖未知的逻辑地址范围。
    recovery_info.copy_subset.insert(0, (uint64_t) -1);
    // 只要求源端传输标脏的交集，即使当前不知道确切大小。
    recovery_info.copy_subset.intersection_of(
      missing_iter->second.clean_regions.get_dirty_regions());
    // 大小哨兵通知源端在首块用实际长度裁剪请求。
    recovery_info.size = ((uint64_t) -1);
  }
  // 记录原对象是否存在，决定接收时能否沿用未传输的数据。
  recovery_info.object_exist =
    missing_iter->second.clean_regions.object_is_exist();
  recovery_info.soid = soid;
  // 描述与已取得的锁一起返回，避免计划和保留资源脱节。
  return {std::move(recovery_info), std::move(clone_locks)};
}

// 首块元数据单独读取，映射键值和稀疏数据共用每块的字节预算。
RecoveryBackend::interruptible_future<PushOp>
ReplicatedRecoveryBackend::build_push_op(
    const ObjectRecoveryInfo& recovery_info,
    const ObjectRecoveryProgress& progress,
    object_stat_sum_t* stat)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::build_push_op);
  DEBUGDPP("{} @{}", pg, recovery_info.soid, recovery_info.version);
  // 复制原游标作为可变进度，保留块前状态供接收方计算覆盖范围。
  return seastar::do_with(ObjectRecoveryProgress(progress),
			  // 每块重新取得字节预算，映射键值先于对象数据使用它。
			  uint64_t(crimson::common::local_conf()
			    ->osd_recovery_max_chunk),
			  recovery_info.version,
			  PushOp(),
    [FNAME, this, &recovery_info, &progress, stat]
    (auto& new_progress, auto& available, auto& v, auto& push_op) {
    // 首块从属性解码源版本，续块复用传入版本。
    return read_metadata_for_push_op(recovery_info.soid,
                                     progress, new_progress,
                                     v, &push_op
    ).then_interruptible([&, FNAME](eversion_t local_ver) mutable {
      // If requestor didn't know the version, use ours
      // 请求未指定版本时接受本地版本。
      if (v == eversion_t()) {
        v = local_ver;
      // 版本不符在此仅记录错误，仍保留原版本继续组块。
      } else if (v != local_ver) {
        ERRORDPP(
	  "push {} v{} failed because local copy is {}",
	  pg, recovery_info.soid, recovery_info.version, local_ver);
        // TODO: bail out
      }
      // 先装映射键值，按引用扣减后续数据可用的额度。
      return read_omap_for_push_op(recovery_info.soid,
                                   progress,
                                   new_progress,
                                   available, &push_op);
    }).then_interruptible([FNAME, this, &recovery_info, &progress,
                           &available, &push_op]() mutable {
      DEBUGDPP("available: {}, copy_subset: {}",
	       pg, available, recovery_info.copy_subset);
      // 从上次逻辑字节位置起读取预算允许的实际数据段。
      return read_object_for_push_op(recovery_info.soid,
				     recovery_info.copy_subset,
				     progress.data_recovered_to,
				     available, &push_op);
    }).then_interruptible([FNAME, this, &recovery_info, &v, &progress,
                           &new_progress, stat, &push_op]
            (uint64_t recovered_to) mutable {
      // 记录逻辑范围结束位置，空洞也可使它大于实传字节数。
      new_progress.data_recovered_to = recovered_to;
      // 复制范围到达末尾且映射已完成时才标记末块。
      if (new_progress.is_complete(recovery_info)) {
	new_progress.data_complete = true;
	// 由调用方提供统计时才为末块计入一个对象。
	if (stat)
	  stat->num_objects_recovered++;
      // 原映射虽干净，首块未完时仍需为新临时对象重传映射。
      } else if (progress.first && progress.omap_complete) {
      // If omap is not changed, we need recovery omap
      // when recovery cannot be completed once
	new_progress.omap_complete = false;
      }
      // 仅累计实际装入的键和数据字节，不把稀疏空洞算入载荷。
      if (stat) {
	stat->num_keys_recovered += push_op.omap_entries.size();
	stat->num_bytes_recovered += push_op.data.length();
      }
      // 将选定版本和原恢复计划带给接收方。
      push_op.version = v;
      push_op.soid = recovery_info.soid;
      push_op.recovery_info = recovery_info;
      // 同时发送前后进度，接收方据此确定首块、空洞及后续请求。
      push_op.after_progress = new_progress;
      push_op.before_progress = progress;
      DEBUGDPP("push_op version: {}, push_op data length: {}",
	       pg, push_op.version, push_op.data.length());
      // 交回已组装的块，此时还没有远端确认。
      return seastar::make_ready_future<PushOp>(std::move(push_op));
    });
  });
}

// 只在首块提取映射头和扩展属性，从对象信息取得版本。
RecoveryBackend::interruptible_future<eversion_t>
ReplicatedRecoveryBackend::read_metadata_for_push_op(
    const hobject_t& oid,
    const ObjectRecoveryProgress& progress,
    ObjectRecoveryProgress& new_progress,
    eversion_t ver,
    PushOp* push_op)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::read_metadata_for_push_op);
  DEBUGDPP("{} progress.first {}", pg, oid, progress.first);
  // 续块无需重新读取属性，直接沿用给定版本。
  if (!progress.first) {
    return seastar::make_ready_future<eversion_t>(ver);
  }
  // 并行读取两类元数据，汇合后再解析对象信息。
  return interruptor::make_interruptible(interruptor::when_all_succeed(
      // 提示存储层本次恢复读取无需长期保留缓存。
      backend->omap_get_header(
        coll, ghobject_t(oid), CEPH_OSD_OP_FLAG_FADVISE_DONTNEED
      ).handle_error_interruptible<false>(
	crimson::os::FuturizedStore::Shard::read_errorator::all_same_way(
	  [FNAME, this, oid] (const std::error_code& e) {
	  DEBUGDPP("error {} when getting omap header: {}", pg, e, oid);
	  // 映射头读取错误被折为空缓冲，留给汇合分支判断。
	  return seastar::make_ready_future<bufferlist>();
	})),
      interruptor::make_interruptible(
        // 同时取得所有扩展属性，包括后续解码所需的对象信息。
        crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attrs>(
          store, coll, ghobject_t(oid), CEPH_OSD_OP_FLAG_FADVISE_DONTNEED)
      ).handle_error_interruptible<false>(
	crimson::os::FuturizedStore::Shard::get_attrs_ertr::all_same_way(
	  [FNAME, this, oid] (const std::error_code& e) {
	  DEBUGDPP("error {} when getting attrs: {}", pg, e, oid);
	  // 属性读取失败也先折为空集合。
	  return seastar::make_ready_future<crimson::os::FuturizedStore::Shard::attrs_t>();
	}))
  )).then_unpack_interruptible([FNAME, this, &new_progress, push_op](auto bl, auto attrs) {
    // 空映射头仅告警，仍会继续处理属性。
    if (bl.length() == 0) {
      WARNDPP("fail to read omap header", pg);
    // 只有映射头非空且属性为空时才在此提前返回零版本。
    } else if (attrs.empty()) {
      ERRORDPP("fail to read attrs", pg);
      return eversion_t{};
    }
    // 将头缓冲转入消息，供接收端初始化映射。
    push_op->omap_header.claim_append(std::move(bl));
    // 逐个放入属性集合，后续可按属性名解码。
    for (auto&& [key, val] : attrs) {
      push_op->attrset.emplace(std::move(key), std::move(val));
    }
    DEBUGDPP("{}", pg, push_op->attrset[OI_ATTR]);
    object_info_t oi;
    // 从对象信息属性取得实际版本，依赖该属性可解码。
    oi.decode(push_op->attrset[OI_ATTR]);
    // 后续进度不再请求首块元数据。
    new_progress.first = false;
    return oi.version;
  });
}

// 从所需逻辑范围筛出已分配的数据段，返回下一次起读的字节位置。
RecoveryBackend::interruptible_future<uint64_t>
ReplicatedRecoveryBackend::read_object_for_push_op(
    const hobject_t& oid,
    const interval_set<uint64_t>& copy_subset,
    uint64_t offset,
    uint64_t max_len,
    PushOp* push_op)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::read_object_for_push_op);
  // 没有剩余预算或无需传数据时保持原游标，不推断剩余全是空洞。
  if (max_len == 0 || copy_subset.empty()) {
    // 清空本块实传范围，使接收方知道没有附带数据。
    push_op->data_included.clear();
    return seastar::make_ready_future<uint64_t>(offset);
  }
  // 1. get the extents in the interested range
  return interruptor::make_interruptible(
    // 查询从零到复制范围末端的分配情况，允许跨越多个空洞。
    backend->fiemap(
      coll,
      ghobject_t{oid},
      0,
      copy_subset.range_end(),
      CEPH_OSD_OP_FLAG_FADVISE_DONTNEED)
  ).safe_then_interruptible(
    [=, this](auto&& fiemap_included) mutable {
    interval_set<uint64_t> extents;
    try {
      // 实际分配且属于传输计划的字节才需要读取。
      extents.intersection_of(copy_subset, std::move(fiemap_included));
    // 求交抛出异常时清空区间，存储读取错误另走下方错误分支。
    } catch (std::exception &) {
      // if fiemap() fails, we will read nothing, as the intersection of
      // copy_subset and an empty interval_set would be empty anyway
      extents.clear();
    }
    // 2. we can read up to "max_len" bytes from "offset", so truncate the
    //    extents down to this quota. no need to return the number of consumed
    //    bytes, as this is the last consumer of this quota
    // 从逻辑偏移开始，按实际数据字节额度截取多个区间。
    push_op->data_included.span_of(extents, offset, max_len);
    // 3. read the truncated extents
    // TODO: check if the returned extents are pruned
    return interruptor::make_interruptible(
      // 把筛选后的区间按顺序交给向量读，载荷中不保留空洞。
      crimson::os::with_store<&crimson::os::FuturizedStore::Shard::readv>(
        store,
        coll,
        ghobject_t{oid},
        std::ref(push_op->data_included),
        CEPH_OSD_OP_FLAG_FADVISE_DONTNEED));
  }).safe_then_interruptible([push_op, range_end=copy_subset.range_end()](auto &&bl) {
    // 直接将返回的紧凑数据并入当前推送。
    push_op->data.claim_append(std::move(bl));
    uint64_t recovered_to = 0;
    // 若无实际数据段，则将剩余范围按空洞推进到末尾。
    if (push_op->data_included.empty()) {
      // zero filled section, skip to end!
      recovered_to = range_end;
    } else {
      // note down the progress, we will start from there next time
      // 有数据时按最后一个区间的逻辑末端续读。
      recovered_to = push_op->data_included.range_end();
    }
    return seastar::make_ready_future<uint64_t>(recovered_to);
  // 将声明的读取错误转成失败结果，交给外层推送路径。
  }, PGBackend::read_errorator::all_same_way([FNAME, this](auto e) {
    DEBUGDPP("read exception", pg);
    return seastar::make_exception_future<uint64_t>(e);
  }));
}

// 除字节预算外，映射键值还受单块条目数量限制。
static bool is_too_many_entries_per_chunk(const PushOp* push_op)
{
  // 从本地配置取得每块允许携带的键值对数量。
  const uint64_t entries_per_chunk =
    crimson::common::local_conf()->osd_recovery_max_omap_entries_per_chunk;
  // 配置为零表示不限制条目数，字节预算仍生效。
  if (!entries_per_chunk) {
    // the limit is disabled
    return false;
  }
  // 在装入下一项之前检查当前数量是否已经达到上限。
  return push_op->omap_entries.size() >= entries_per_chunk;
}

// 迭代映射时按整项装入，剩余字节预算交给对象数据读取。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::read_omap_for_push_op(
    const hobject_t& oid,
    const ObjectRecoveryProgress& progress,
    ObjectRecoveryProgress& new_progress,
    uint64_t& max_len,
    PushOp* push_op)
{
  // 已完成或初始判定可复用的映射无需读取。
  if (progress.omap_complete) {
    co_return;
  }

  ObjectStore::omap_iter_seek_t start_from;
  // 使用进度中已有的键作为起点，空游标以空串定位。
  start_from.seek_position = new_progress.omap_recovered_to.empty() ?
                             std::string{} : new_progress.omap_recovered_to;
  // 上界查找从严格大于所给键的位置开始。
  start_from.seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND;

  // 回调只持有预算与目标块，当前实现未在此写回续读键。
  std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
    [&max_len, push_op] (std::string_view key, std::string_view value)
  {
    // 预算按键和值的字节数合计，未计入编码开销。
    uint64_t entry_size = key.size() + value.length();
    // 达到条目上限或放不下完整键值对时，在装入前停止。
    if (is_too_many_entries_per_chunk(push_op) || entry_size > max_len) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }

    // 仅对实际接纳的键值扣减本块余量。
    max_len -= std::min(max_len, entry_size);
    ceph::bufferlist bl;
    // 复制迭代器提供的值视图，避免回调退出后引用失效。
    bl.append(value);
    // 把当前键值加入块后允许迭代器继续。
    push_op->omap_entries.emplace(key, bl);
    return ObjectStore::omap_iter_ret_t::NEXT;
  };

  // 等待所选存储实例完成迭代，保证引用的局部状态仍有效。
  co_await interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_iterate>(
      shard_services.get_store(pg.get_store_index()),
      coll, ghobject_t{oid}, start_from, callback, 0, nullptr
    ).safe_then([&new_progress](auto ret) {
      // 迭代自然耗尽时标记映射完成。
      if (ret == ObjectStore::omap_iter_ret_t::NEXT) {
        new_progress.omap_complete = true;
      } else {
        // 停在额度边界时只清完成位，续块若沿用原游标会从相同的键开始读取。
        new_progress.omap_complete = false;
      }
    }).handle_error(
      // 此处读取错误按断言处理，不能当作遍历结束。
      crimson::os::FuturizedStore::Shard::read_errorator::assert_all(
        "{} ReplicatedRecoveryBackend::read_omap_for_push_op error with {}",
        std::cref(pg), oid)
    )
  );
}

// 从当前参与恢复的成员中收集需要接收此对象的副本。
std::vector<pg_shard_t>
ReplicatedRecoveryBackend::get_shards_to_push(const hobject_t& soid) const
{
  std::vector<pg_shard_t> shards;
  // 恢复集合至少应有本机这一成员。
  assert(pg.get_acting_recovery_backfill().size() > 0);
  // 每个成员都以自己的缺失表为准。
  for (const auto& peer : pg.get_acting_recovery_backfill()) {
    // 本机是推送源，不能加入远端目标列表。
    if (peer == pg.get_pg_whoami())
      continue;
    auto shard_missing =
      pg.get_shard_missing().find(peer);
    // 数据推送要求每个远端成员都有已建立的缺失记录。
    assert(shard_missing != pg.get_shard_missing().end());
    // 只加入仍缺该对象的成员，空列表允许仅拉取收尾。
    if (shard_missing->second.is_missing(soid)) {
      shards.push_back(shard_missing->first);
    }
  }
  return shards;
}

// 作为拉取源，把每个请求的下一块包装成推送消息返回。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_pull(Ref<MOSDPGPull> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_pull);
  DEBUGDPP("{}", pg, *m);
  // 从消息接管请求列表，异步处理过程中保留原发送者。
  return seastar::do_with(m->take_pulls(), [FNAME, this, from=m->from](auto& pulls) {
    // 同一条消息内不同对象可独立读取并回送。
    return interruptor::parallel_for_each(
      pulls,
      [FNAME, this, from](auto& pull_op) {
      const hobject_t& soid = pull_op.soid;
      DEBUGDPP("{}", pg, soid);
      // 查询本地对象状态，确定请求发出后对象是否仍可访问。
      return backend->stat(coll, ghobject_t(soid)).safe_then_interruptible(
        [this, &pull_op](auto st) {
        ObjectRecoveryInfo &recovery_info = pull_op.recovery_info;
        ObjectRecoveryProgress &progress = pull_op.recovery_progress;
        // 仅首块且请求方不知道大小时才需修正传输计划。
        if (progress.first && recovery_info.size == ((uint64_t) -1)) {
          // Adjust size and copy_subset
          // 用存储报告的字节数替换未知大小哨兵。
          recovery_info.size = st.st_size;
          // 非空对象将待传输范围限制在真实文件末端以内。
          if (st.st_size) {
            interval_set<uint64_t> object_range;
            object_range.insert(0, st.st_size);
            // 保留原请求脏范围与实际对象范围的交集。
            recovery_info.copy_subset.intersection_of(object_range);
          } else {
            // 零长度对象没有数据可传，仍可携带属性。
            recovery_info.copy_subset.clear();
          }
          // 未知大小的拉取不应预设克隆来源。
          assert(recovery_info.clone_subset.empty());
        }
        // 按请求中的游标生成响应，源端不累计这次拉取的恢复统计。
        return build_push_op(recovery_info, progress, 0);
      }).handle_error_interruptible(
        // 将此处捕获的错误转换为协议可识别的失败响应。
        crimson::ct_error::all_same_way(
          [FNAME, this, from, &pull_op](const std::error_code& e) {
          // The object may legitimately have gone away locally since the peer
          // decided to pull it (e.g. concurrent removal).  Classic
          // ReplicatedBackend::handle_pull() logs and answers with a blank
          // push op; asserting here would take the whole OSD down.
          ERRORDPP("{} tried to pull {} but stat failed: {}",
                   pg, from, pull_op.soid, e.message());
          pg.get_clog_error() << pg.get_pgid() << " " << from
                              << " tried to pull " << pull_op.soid
                              << " but got " << e.message();
          // 保留对象标识以定位等待器，两个版本字段置零表示来源不可用。
          PushOp push_op;
          push_op.soid = pull_op.soid;
          push_op.version = eversion_t();
          push_op.recovery_info.version = eversion_t();
          return interruptor::make_ready_future<PushOp>(std::move(push_op));
        })
      ).then_interruptible([this, from](auto push_op) {
        // 正常块和空版本失败块都通过推送消息返回。
        auto msg = crimson::make_message<MOSDPGPush>();
        msg->from = pg.get_pg_whoami();
        msg->pgid = pg.get_pgid();
        // 使用本机当前地图及最近重置代次标明响应所属区间。
        msg->map_epoch = pg.get_osdmap_epoch();
        msg->min_epoch = pg.get_last_peering_reset();
        // 带上修复标志与恢复优先级，把本块移入消息。
        msg->is_repair = pg.get_peering_state().is_repair();
        msg->set_priority(pg.get_recovery_op_priority());
        msg->pushes.push_back(std::move(push_op));
        // 发送给发起拉取的副本，由对方决定是否继续取块。
        return shard_services.send_to_osd(from.osd, std::move(msg),
                                          pg.get_osdmap_epoch());
      });
    });
  });
}

// 主端提交一个拉取响应块，返回 true 表示已收齐，false 表示还要发送下一轮请求。
RecoveryBackend::interruptible_future<bool>
ReplicatedRecoveryBackend::_handle_pull_response(
  pg_shard_t from,
  PushOp& push_op,
  PullOp* response)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_pull);
  DEBUGDPP("{} {} data.size() is {} data_included: {}",
	   pg, push_op.recovery_info, push_op.after_progress,
	   push_op.data.length(), push_op.data_included);
  // 每个块独立提交，末块才将恢复状态与数据一起提交。
  ceph::os::Transaction t;

  const hobject_t &hoid = push_op.soid;
  // 依赖此对象已有拉取登记，进度跨响应保存在等待器内。
  auto& recovery_waiter = get_recovering(hoid);
  auto& pull_info = *recovery_waiter.pull_info;
  // 首次获知源端实际大小时收紧原请求的传输边界。
  if (pull_info.recovery_info.size == (uint64_t(-1))) {
    pull_info.recovery_info.size = push_op.recovery_info.size;
    // 只保留本机原需求和源端实际范围共有的部分。
    pull_info.recovery_info.copy_subset.intersection_of(
	push_op.recovery_info.copy_subset);
  }

  // If primary doesn't have object info and didn't know version
  // 本机未指定版本时以响应版本建立后续恢复基准。
  if (pull_info.recovery_info.version == eversion_t())
    pull_info.recovery_info.version = push_op.version;

  // 首块才携带构建缓存上下文所需的对象属性。
  if (pull_info.recovery_progress.first) {
    // 解析对象信息以及可能存在的快照集合。
    auto [oi, ssc] = get_md_from_push_op(push_op);

    // If clone, head has the ssc
    // 克隆本身不能携带对象头快照集合，改取此前保留的头上下文。
    if (!pull_info.recovery_info.soid.is_head()) {
      ceph_assert(!ssc); // clones can't have SS_ATTR
      ssc = pull_info.head_ctx->ssc;
      // 缺少快照集合将无法确定克隆的来源范围。
      ceph_assert(ssc);
    }

    // 将解码出的版本和大小等信息留给本地恢复回调。
    pull_info.recovery_info.oi = std::move(oi);

    // 有效快照克隆在收首块时重新评估可复用范围。
    if (pull_info.recovery_info.soid.snap &&
	pull_info.recovery_info.soid.snap < CEPH_NOSNAP) {
      // 重新取锁后才替换旧来源，后面还要裁剪收到的多余数据。
      recalc_subsets(pull_info, ssc);
    }

    // 拉取和全局等待共用新建的缓存上下文，末块将对其加独占锁。
    pull_info.obc = recovery_waiter.obc =
      pg.obc_loader.create_cached_obc_from_push_data(
	pull_info.recovery_info.oi,
	ssc,
	push_op.attrset);
  };

  // 保存更新前的首块标志，再用源端返回的游标推进。
  const bool first = pull_info.recovery_progress.first;
  pull_info.recovery_progress = push_op.after_progress;
  DEBUGDPP("new recovery_info {}, new progress {}",
	   pg, pull_info.recovery_info, pull_info.recovery_progress);
  interval_set<uint64_t> data_zeros;
  {
    // 按块前后逻辑字节位置计算可能需要清零的范围。
    uint64_t offset = push_op.before_progress.data_recovered_to;
    uint64_t length = (push_op.after_progress.data_recovered_to -
		       push_op.before_progress.data_recovered_to);
    // 游标未前进时没有新增的清零候选。
    if (length) {
      data_zeros.insert(offset, length);
    }
  }
  // 按本机重算后的范围同时裁剪区间和紧凑载荷。
  auto [usable_intervals, data] =
    trim_pushed_data(pull_info.recovery_info.copy_subset,
		     push_op.data_included, push_op.data);
  // 以本地最终复制范围和映射进度判断是否收齐。
  bool complete = pull_info.is_complete();
  // 映射原本未完成意味着需要恢复，首块原地覆盖时据此清理旧键。
  bool clear_omap = !push_op.before_progress.omap_complete;
  // 移走载荷之前记录有效字节数和键数。
  const auto bytes_recovered = data.length();
  const auto keys_recovered = push_op.omap_entries.size();
  // 把本块追加到事务，尚未向存储提交。
  co_await submit_push_data(pull_info.recovery_info,
			    first, complete, clear_omap,
                            std::move(data_zeros), std::move(usable_intervals),
                            std::move(data), std::move(push_op.omap_header),
                            push_op.attrset, std::move(push_op.omap_entries), &t);

  // 按裁剪后实际接收的字节和键累计拉取量。
  pull_info.stat.num_keys_recovered += keys_recovered;
  pull_info.stat.num_bytes_recovered += bytes_recovered;

  // 只有末块允许推进本地恢复状态。
  if (complete) {
    // 对象数每次拉取仅在收齐时增加一次。
    pull_info.stat.num_objects_recovered++;
    // release now: the recovering entry outlives pull completion
    // while other shards are still being pushed to
    // 克隆复制指令已加入事务，此处先释放邻居读锁，再进行本地提交。
    pull_info.clone_locks.clear();
    // 为首块创建的目标上下文建立锁管理器。
    auto manager = pg.obc_loader.get_obc_manager(
      recovery_waiter.obc);
    // 同步尝试独占目标，若已被占用会断言，管理器跨提交持锁。
    manager.lock_excl_sync(); /* cannot already be locked */
    // 将缺失表及快照索引更新并入本块事务，标明这是数据恢复。
    co_await pg.get_recovery_handler()->on_local_recover(
      push_op.soid, get_recovering(push_op.soid).pull_info->recovery_info,
      false, t,
      pg.get_peering_state().is_repair()
    );
    DEBUGDPP("submitting transaction, complete", pg);
    // 等待数据与恢复元数据一起提交，异常退出也由管理器释放锁。
    co_await interruptor::make_interruptible(
      crimson::os::with_store_do_transaction(
        shard_services.get_store(pg.get_store_index()),
        coll, std::move(t)));
    // Only now is the pulled object actually durable in the local object
    // store; let a waiting scrub chunk scan on this shard proceed against it.
    // 本地持久化后通知巡检，外层还要完成拉取等待。
    pg.scrubber.on_log_update(pull_info.recovery_info.version);
  } else {
    // 未收齐时把更新后的计划和游标复制到下一轮请求。
    response->soid = push_op.soid;
    response->recovery_info = pull_info.recovery_info;
    response->recovery_progress = pull_info.recovery_progress;
    DEBUGDPP("submitting transaction, incomplete", pg);
    // 先提交当前临时对象的修改，返回后外层才能请求下一块。
    co_await interruptor::make_interruptible(
      crimson::os::with_store_do_transaction(
        shard_services.get_store(pg.get_store_index()),
        coll, std::move(t)));
  }

  // 将是否末块交给消息处理器选择通知或续拉。
  co_return complete;
}

// 首块到达后重新计算邻接克隆，防止沿用等待网络期间失效的来源。
void ReplicatedRecoveryBackend::recalc_subsets(
    pull_info_t& pull_info,
    crimson::osd::SnapSetContextRef ssc)
{
  // 重算依赖对象头的有效快照集合。
  assert(ssc);
  // commit before assigning: the new locks are taken while the old
  // ones are still held, so no writer can slip in between
  // 按最新本地缺失项与回填水位筛选，保持旧锁直到新锁取得。
  auto committed = commit_clone_overlap_plan(
    crimson::osd::calc_clone_subsets(
      ssc->snapset, pull_info.recovery_info.soid, pg.get_local_missing(),
      pg.get_info().last_backfill));
  // 将新范围写回本轮描述，后续裁剪和续拉都使用它。
  crimson::osd::set_subsets(committed.subsets, pull_info.recovery_info);
  // 替换管理器集合时才解除旧读锁。
  pull_info.clone_locks = std::move(committed.clone_locks);
}

// 把候选计划收敛为已有读锁保护的复用范围和剩余传输范围。
ReplicatedRecoveryBackend::clone_overlap_commit_t
ReplicatedRecoveryBackend::commit_clone_overlap_plan(clone_overlap_plan_t plan)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::commit_clone_overlap_plan);
  subsets_t subsets;
  std::vector<ObjectContextLoader::Manager> clone_locks;
  // 起初所有计划数据都要传输，最后仅减去实际采纳的重叠部分。
  subsets.data_subset = std::move(plan.data_subset);
  // 合并多个来源的重叠范围，避免重复扣减同一字节。
  interval_set<uint64_t> cloning;

  // 每个方向按候选优先次序尝试，首个成功后结束该方向。
  auto try_commit = [&](std::vector<clone_candidate_t>& candidates) {
    for (auto& c : candidates) {
      // missing was already filtered in calc_*; re-check local missing
      // in case the set changed, then try the read lock.
      // 规划后本机也可能缺失该克隆，必须在取锁前复查。
      if (pg.get_local_missing().is_missing(c.clone)) {
        DEBUGDPP("skip candidate {}, now missing", pg, c.clone);
        continue;
      }
      // 只对缓存中的上下文尝试非阻塞读锁，不等待写者或加载对象。
      auto lock = pg.obc_loader.try_lock_cached_obc_for_read(c.clone);
      // 未缓存或锁冲突时保留原传输需求，继续尝试下一个来源。
      if (!lock) {
        DEBUGDPP("skip candidate {}, cannot lock for read", pg, c.clone);
        continue;
      }
      DEBUGDPP("locked candidate {} overlap {}", pg, c.clone, c.overlap);
      // 按来源记录可复制区间，后续用它生成范围克隆操作。
      auto [it, inserted] = subsets.clone_subsets.emplace(c.clone, c.overlap);
      // 同一来源不能重复插入结果表。
      ceph_assert(inserted);
      // 汇总可复用字节，并保留管理器使读锁跨越当前函数。
      cloning.union_of(c.overlap);
      clone_locks.push_back(std::move(*lock));
      // 本方向已有可用来源，无需锁住其余候选。
      return;
    }
  };

  // 较旧和较新的克隆各有一次独立选择机会。
  try_commit(plan.older_candidates);
  try_commit(plan.newer_candidates);

#ifndef UNIT_TESTS_BUILT
  if (cloning.num_intervals() >
      crimson::common::local_conf().get_val<uint64_t>(
        "osd_recover_clone_overlap_limit")) {
    DEBUGDPP("skipping clone, too many holes", pg);
    clone_locks.clear();
    subsets.clone_subsets.clear();
    cloning.clear();
  }
#endif

  // 只扣除最终保留的重叠区间，因区间数超限放弃时仍传全部计划数据。
  subsets.data_subset.subtract(cloning);
  DEBUGDPP("data_subset {} clone_subsets {}",
           pg, subsets.data_subset, subsets.clone_subsets);
  // 锁随最终方案转交拉取或单个目标的推送状态。
  return {std::move(subsets), std::move(clone_locks)};
}

// 主端收到推送形式的拉取响应，按版本和完成进度决定下一步。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_pull_response(
  Ref<MOSDPGPush> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_pull_response);
  // 当前按每条消息一块处理，直接取首项。
  PushOp& push_op = m->pushes[0]; //TODO: only one push per message for now.
  // 零版本表示源端无法提供对象，不能当成零长度对象写入。
  if (push_op.version == eversion_t()) {
    // replica doesn't have it!
    ERRORDPP("{} does not have {}, failing the pull", pg, m->from, push_op.soid);
    // 用拉取状态中已知的版本报告失败，首块就失败时该版本可能仍为零。
    auto &recovery_waiter = get_recovering(push_op.soid);
    // 先将发送方记缺，防止重选来源时继续依赖它。
    pg.get_recovery_handler()->on_failed_recover({ m->from }, push_op.soid,
	recovery_waiter.pull_info->recovery_info.version);
    // on_failed_recover() only marks the object missing on the sending peer;
    // it does not resolve the 'pulled' promise that maybe_pull_missing_obj()
    // is parked on.  Fail that wait explicitly, or the puller - and every
    // client op blocked behind it - hangs until the next peering interval.
    // repeat_pull() completes it with eagain so recovery retries, and since
    // the peer has just been marked missing the retry picks another shard.
    // Classic does the same via _failed_pull() -> on_failed_pull()+clear_pull().
    // 以 EAGAIN 结束本轮等待，重试会重新查表，prepare_pull 要求仍有可用来源。
    recovery_waiter.repeat_pull();
    // 失败响应不进入数据写入或正常完成分支。
    co_return;
  }

  DEBUGDPP("{}", pg, *m);
  // 为未收齐的情况预留下一次拉取请求。
  PullOp response;

  pg_shard_t from = m->from;

  // 提交前冻结地图代次，供提交后检查是否发生对等重置。
  epoch_t epoch_frozen = pg.get_osdmap_epoch();
  // 等本块本地事务完成，返回值区分末块与中间块。
  const bool complete = co_await _handle_pull_response(
    from, push_op, &response);

  // 收齐后先按冻结代次尝试推进磁盘完整位置。
  if (complete) {
    pg.get_recovery_handler()->_committed_pushed_object(
      epoch_frozen, pg.get_info().last_complete);
    // 只解除本机拉取等待，后续可能还要恢复其他副本。
    get_recovering(push_op.soid).set_pulled();
  } else {
    // 中间块继续向原来源请求剩余数据，沿用原消息的优先级。
    auto reply = crimson::make_message<MOSDPGPull>();
    reply->from = pg.get_pg_whoami();
    reply->set_priority(m->get_priority());
    reply->pgid = pg.get_info().pgid;
    // 保留先前消息的地图边界，携带更新后的拉取进度。
    reply->map_epoch = m->map_epoch;
    reply->min_epoch = m->min_epoch;
    reply->set_pulls({std::move(response)});
    // 等待续拉请求发出，原对象的拉取承诺仍然悬挂。
    co_await interruptor::make_interruptible(
      shard_services.send_to_osd(
	m->from.osd, std::move(reply), pg.get_osdmap_epoch()));
  }
}

// 非主副本接收主动推送，每块本地事务完成后再回包。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_push(
  Ref<MOSDPGPush> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_push);
  DEBUGDPP("{}", pg, *m);

  // 回包用对象标识关联主端的推送进度，每块有独立本地事务。
  PushReplyOp response;
  ceph::os::Transaction t;

  // 当前消息处理约定只消费第一块。
  PushOp& push_op = m->pushes[0]; // TODO: only one push per message for now

  // 首块标志来自发送前的进度，决定是否初始化目标。
  bool first = push_op.before_progress.first;
  interval_set<uint64_t> data_zeros;
  {
    // 块前后字节位置之差包含未携带实数据的稀疏范围。
    uint64_t offset = push_op.before_progress.data_recovered_to;
    uint64_t length = (push_op.after_progress.data_recovered_to -
                       push_op.before_progress.data_recovered_to);
    // 只有游标推进时才建立候选清零区间。
    if (length) {
      data_zeros.insert(offset, length);
    }
  }
  // 数据与映射必须同时结束，才能把目标转为正式对象。
  bool complete = (push_op.after_progress.data_complete &&
		   push_op.after_progress.omap_complete);
  // 原映射未完成时，首块直接覆盖需要先清旧映射。
  bool clear_omap = !push_op.before_progress.omap_complete;
  // 回复按恢复描述中的对象标识关联本次推送。
  response.soid = push_op.recovery_info.soid;

  // 只有首块带完整属性，续块从目标表复用上下文。
  if (first) {
    // 解码对象及快照信息，为末块的排他访问准备上下文。
    auto [oi, ssc] = get_md_from_push_op(push_op);
    // 表中持有强引用，首块处理返回后也不能丢失目标。
    replica_push_targets[push_op.recovery_info.soid] =
      pg.obc_loader.create_cached_obc_from_push_data(
	oi,
	ssc,
	push_op.attrset);
  }

  // 将数据、空洞、映射和属性编入事务，实际提交由下面两个分支负责。
  co_await submit_push_data(
    push_op.recovery_info, first, complete, clear_omap,
    std::move(data_zeros),
    std::move(push_op.data_included),
    std::move(push_op.data),
    std::move(push_op.omap_header),
    push_op.attrset,
    std::move(push_op.omap_entries), &t);

  // 冻结存储提交前的代次，防止旧完成回调推进新区间。
  epoch_t epoch_frozen = pg.get_osdmap_epoch();
  DEBUGDPP("submitting transaction", pg);

  // 末块需要把对象的恢复状态和数据一起提交。
  if (complete) {
    // 目标必须已由首块登记，单块传输也遵循同一约束。
    auto ptiter = replica_push_targets.find(push_op.recovery_info.soid);
    ceph_assert(ptiter != replica_push_targets.end());
    // 管理器持有目标，允许提交完成后从表中移除其引用。
    auto manager = pg.obc_loader.get_obc_manager(ptiter->second);
    // 同步独占锁要求目标当前无人占用，离开分支时自动释放。
    manager.lock_excl_sync(); /* cannot already be locked */

    // 将本地缺失及快照映射更新加入同一事务，沿用消息的修复标志。
    co_await pg.get_recovery_handler()->on_local_recover(
      push_op.recovery_info.soid, push_op.recovery_info,
      false, t, m->is_repair);

    // 跨存储提交保持独占，成功后再结束上下文登记。
    co_await interruptor::make_interruptible(
      crimson::os::with_store_do_transaction(
        shard_services.get_store(pg.get_store_index()),
        coll, std::move(t)));
    // 完整对象已提交，不再需要为续块保留上下文。
    replica_push_targets.erase(ptiter);

    // Only now is the pushed object actually durable in the local object
    // store; let a waiting scrub chunk scan on this shard proceed against it.
    // 以实际恢复版本通知巡检本地数据已可扫描。
    pg.scrubber.on_log_update(push_op.recovery_info.version);
    // 检查冻结代次后再更新恢复提交位置。
    pg.get_recovery_handler()->_committed_pushed_object(
      epoch_frozen, pg.get_info().last_complete);
  } else {
    // 中间块只提交临时数据，保留上下文等待剩余块。
    co_await interruptor::make_interruptible(
      crimson::os::with_store_do_transaction(
        shard_services.get_store(pg.get_store_index()), coll, std::move(t)));
  }

  // 两种分支都在事务成功后应答，中间块确认只允许继续发送。
  auto reply = crimson::make_message<MOSDPGPushReply>();
  reply->from = pg.get_pg_whoami();
  // 继承优先级和请求的地图边界，供主端过滤迟到回复。
  reply->set_priority(m->get_priority());
  reply->pgid = pg.get_info().pgid;
  reply->map_epoch = m->map_epoch;
  reply->min_epoch = m->min_epoch;
  // 单条回复携带本对象的确认。
  std::vector<PushReplyOp> replies = { std::move(response) };
  reply->replies.swap(replies);
  // 将确认发给推送来源，主端据自己的游标决定是否续传。
  co_await interruptor::make_interruptible(
    shard_services.send_to_osd(
      m->from.osd,
      std::move(reply), pg.get_osdmap_epoch()));
}

// 主端按对象和回包分片推进推送，空结果表示无需继续发块。
RecoveryBackend::interruptible_future<std::optional<PushOp>>
ReplicatedRecoveryBackend::_handle_push_reply(
  pg_shard_t peer,
  const PushReplyOp &op)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_push);
  const hobject_t& soid = op.soid;
  DEBUGDPP("soid {}, from {}", pg, soid, peer);
  // 先按对象查询当前批次，避免为迟到回复新建登记。
  auto recovering_iter = recovering.find(soid);
  // 对象已移除或没有向该来源推送时，忽略本条回复。
  if (recovering_iter == recovering.end()
      || !recovering_iter->second->pushing.count(peer)) {
    DEBUGDPP("huh, i wasn't pushing {} to osd.{}", pg, soid, peer);
    return seastar::make_ready_future<std::optional<PushOp>>();
  } else {
    // pushing 会保留已完成目标的统计，命中该表并不能排除重复确认。
    auto& push_info = recovering_iter->second->pushing[peer];
    // 错误状态取自本地构造进度。
    bool error = push_info.recovery_progress.error;
    // 数据尚未完成且未标错时，以前一块结束位置构造下一块。
    if (!push_info.recovery_progress.data_complete && !error) {
      // 沿用此目标的恢复范围和累计统计。
      return build_push_op(push_info.recovery_info, push_info.recovery_progress,
			   &push_info.stat
      ).then_interruptible([&push_info] (auto push_op) {
        // 在移交下一块前先保存新进度，以便后续确认定位。
        push_info.recovery_progress = push_op.after_progress;
	return seastar::make_ready_future<std::optional<PushOp>>(
          std::move(push_op));
      // 续块构造失败时通过原目标等待传播异常。
      }).handle_exception_interruptible(
        [recovering_iter, &push_info, peer] (auto e) {
        // 标记本目标出错，后续不再按正常进度续发。
        push_info.recovery_progress.error = true;
        // release this shard's locks now; the entry stays until the
        // remaining shards finish
        // 当前目标不再使用克隆源，其他目标的锁各自保留。
        push_info.clone_locks.clear();
        // 以原异常结束该目标等待，使并行汇合观察到失败。
        recovering_iter->second->set_push_failed(peer, e);
        // 不再给网络发送层提供下一块。
        return seastar::make_ready_future<std::optional<PushOp>>();
      });
    }
    // 无错误才把实际恢复版本登记到该副本的对等状态。
    if (!error) {
      pg.get_recovery_handler()->on_peer_recover(peer,
                                                 soid,
                                                 push_info.recovery_info);
    }
    // 在通知发送链前释放此目标的克隆读锁。
    push_info.clone_locks.clear();
    // 若对象仍在恢复表中但此目标已核销，重复的末块确认会触发 set_pushed 的断言。
    recovering_iter->second->set_pushed(peer);
    return seastar::make_ready_future<std::optional<PushOp>>();
  }
}

// 根据本次块确认的处理结果决定是否需要发送下一块。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_push_reply(
  Ref<MOSDPGPushReply> m)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_push_reply);
  DEBUGDPP("{}", pg, *m);
  // 来源分片和首条确认共同定位推送状态。
  auto from = m->from;
  auto& push_reply = m->replies[0]; //TODO: only one reply per message

  // 等待进度处理，可能需要先读取后续块。
  return _handle_push_reply(from, push_reply).then_interruptible(
    [this, from](std::optional<PushOp> push_op) {
    // 只有返回了新块才向同一目标再次发送。
    if (push_op) {
      // 以当前 PG 身份和地图版本构造新一轮推送。
      auto msg = crimson::make_message<MOSDPGPush>();
      msg->from = pg.get_pg_whoami();
      msg->pgid = pg.get_pgid();
      msg->map_epoch = pg.get_osdmap_epoch();
      // 补入最低代次、修复标志和恢复优先级。
      msg->min_epoch = pg.get_last_peering_reset();
      msg->is_repair = pg.get_peering_state().is_repair();
      msg->set_priority(pg.get_recovery_op_priority());
      // 交出新块，原目标仍由最初建立的承诺等待最终确认。
      msg->pushes.push_back(std::move(*push_op));
      // 返回本次发送结果，后续块继续由回包触发。
      return shard_services.send_to_osd(from.osd,
                                        std::move(msg),
                                        pg.get_osdmap_epoch());
    } else {
      // 已结束、已忽略或已报告失败时均无需发送。
      return seastar::make_ready_future<>();
    }
  });
}

// 拉取计划变化后，同时裁剪逻辑区间及其紧凑排列的字节载荷。
std::pair<interval_set<uint64_t>,
	  bufferlist>
ReplicatedRecoveryBackend::trim_pushed_data(
  const interval_set<uint64_t> &copy_subset,
  const interval_set<uint64_t> &intervals_received,
  ceph::bufferlist data_received)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::trim_pushed_data);
  DEBUGDPP("", pg);
  // what i have is only a subset of what i want
  // 所有收到的字节仍被需要时直接沿用原区间和载荷。
  if (intervals_received.subset_of(copy_subset)) {
    return {intervals_received, data_received};
  }
  // only collect the extents included by copy_subset and intervals_received
  interval_set<uint64_t> intervals_usable;
  bufferlist data_usable;
  // 新区间只保留本机需求与收到范围的交集。
  intervals_usable.intersection_of(copy_subset, intervals_received);
  // 载荷游标以实际附带字节计数，跳过对象中的逻辑空洞。
  uint64_t have_off = 0;
  // 按接收顺序逐段确定需要保留的部分。
  for (auto [have_start, have_len] : intervals_received) {
    interval_set<uint64_t> want;
    want.insert(have_start, have_len);
    // 单个连续接收段与需求求交后可能拆成多个片段。
    want.intersection_of(copy_subset);
    // 依次拼接保留片段，顺序与结果区间一致。
    for (auto [want_start, want_len] : want) {
      bufferlist sub;
      // 将对象内偏移换算为紧凑缓冲中的相对位置。
      uint64_t data_off = have_off + (want_start - have_start);
      // 从原载荷截出所需字节，追加到新缓冲。
      sub.substr_of(data_received, data_off, want_len);
      data_usable.claim_append(sub);
    }
    // 即使整段被过滤，输入游标也必须跨过原段全长。
    have_off += have_len;
  }
  // 成对返回区间与数据，供接收端按偏移写入。
  return {intervals_usable, data_usable};
}

// 为当前块选择写入对象，首块还负责初始化和复用本地数据。
RecoveryBackend::interruptible_future<hobject_t>
ReplicatedRecoveryBackend::prep_push_target(
  const ObjectRecoveryInfo& recovery_info,
  bool first,
  bool complete,
  bool clear_omap,
  ObjectStore::Transaction* t,
  const map<string, bufferlist, less<>>& attrs,
  bufferlist omap_header)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::prep_push_target);
  // 续块始终写入原临时对象，即使本次就是最后一块。
  if (!first) {
    co_return get_temp_recovery_object(recovery_info.soid,
				       recovery_info.version);
  }

  ghobject_t target_oid;
  // 首块已完整时可以在同一事务内直接更新正式对象。
  if (complete) {
    // overwrite the original object
    target_oid = ghobject_t(recovery_info.soid);
  } else {
    // 多块传输先使用按版本与区间派生的临时对象。
    target_oid = ghobject_t(get_temp_recovery_object(recovery_info.soid,
                                                     recovery_info.version));
    DEBUGDPP("Adding oid {} in the temp collection",
	     pg, target_oid);
    // 登记暂存标识，以便区间变化时清除未完成的数据。
    add_temp_obj(target_oid.hobj);
  }

  // create a new object
  // 多块暂存或没有可复用原对象时，需要从干净目标开始。
  if (!complete || !recovery_info.object_exist) {
    // 先安排移除可能残留的同名对象。
    t->remove(coll->get_cid(), target_oid);
    // 单块新建直接使用正式对象名。
    if (complete) {
      t->touch(coll->get_cid(), target_oid);
    } else {
      // 多块新建将临时对象与最终目标关联。
      t->touch_temp(
        coll->get_cid(),
        target_oid,
        ghobject_t(recovery_info.soid));
    }
    object_info_t oi;
    // 从首块携带的对象信息中恢复原有分配提示。
    oi.decode(attrs.at(OI_ATTR));
    // 将预期对象大小、写入大小和分配标志传给存储层。
    t->set_alloc_hint(coll->get_cid(), target_oid,
                      oi.expected_object_size,
                      oi.expected_write_size,
                      oi.alloc_hint_flags);
  }

  // 首块同时为末块时可能原地覆盖，需要清理陈旧元数据。
  if (complete) {
    // remove xattr and update later if overwrite on original object
    // 先清全部旧属性，稍后再设置源端属性集合。
    t->rmattrs(coll->get_cid(), target_oid);
    // if need update omap, clear the previous content first
    // 仅映射需要重建时才清除旧键，允许沿用未改动的映射。
    if (clear_omap) {
      t->omap_clear(coll->get_cid(), target_oid);
    }
  }
  // 按源端逻辑字节大小调整目标，避免保留原对象多余尾部。
  t->truncate(coll->get_cid(), target_oid, recovery_info.size);
  // 只有消息包含非空映射头才显式写入。
  if (omap_header.length()) {
    t->omap_setheader(coll->get_cid(), target_oid, omap_header);
  }
  // 原地完成或无本地对象时，不需要向临时对象补拷本地范围。
  if (complete || !recovery_info.object_exist) {
    co_return target_oid.hobj;
  }

  // clone overlap content in local object if using a new object
  // 剩下的是多块且本地有旧数据的情况，必须查明可复用的实际长度。
  auto st = co_await interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::stat>(
      store, coll, ghobject_t(recovery_info.soid), 0).handle_error(
      // Deliberately fatal, as in classic ReplicatedBackend (ceph_assert(r == 0)
      // under "if (recovery_info.object_exist)"): st.st_size selects the byte
      // ranges that the push did *not* carry and that must be cloned from the
      // local copy.  Substituting a zero size would silently skip those
      // clone_range() calls and complete the recovery with a holed object.
      crimson::ct_error::assert_all("stat failed during recovery clone")));

  // TODO: pg num bytes counting
  // 复用区间不能超出原对象和恢复目标中较短的一方。
  uint64_t local_size = std::min(recovery_info.size, (uint64_t)st.st_size);
  interval_set<uint64_t> local_intervals_included, local_intervals_excluded;
  // 两端都有数据时才构造从零开始的公共范围。
  if (local_size) {
    local_intervals_included.insert(0, local_size);
    // 先求出公共范围中将由网络传输的部分。
    local_intervals_excluded.intersection_of(local_intervals_included, recovery_info.copy_subset);
    // 扣除接收部分后，其余字节从旧对象复制到临时对象。
    local_intervals_included.subtract(local_intervals_excluded);
  }
  // 逐段复用旧数据，保持其逻辑偏移不变。
  for (auto [off, len] : local_intervals_included) {
    DEBUGDPP("clone_range {} {}~{}",
	     pg, recovery_info.soid, off, len);
    // 在调用方事务中记录范围克隆，原对象此时仍是来源。
    t->clone_range(coll->get_cid(), ghobject_t(recovery_info.soid),
		   target_oid, off, len, off);
  }
  // 返回临时标识供随后写入当前块。
  co_return target_oid.hobj;
}

// 为一块恢复数据编排事务操作，存储提交由拉取或推送接收者负责。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::submit_push_data(
  const ObjectRecoveryInfo &recovery_info,
  bool first,
  bool complete,
  bool clear_omap,
  interval_set<uint64_t> data_zeros,
  interval_set<uint64_t> intervals_included,
  bufferlist data_included,
  bufferlist omap_header,
  const map<string, bufferlist, less<>> &attrs,
  map<string, bufferlist> omap_entries,
  ObjectStore::Transaction *t)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::submit_push_data);
  DEBUGDPP("", pg);
  // 先完成目标准备，后面的数据与属性使用同一目标标识。
  auto target_oid  = co_await prep_push_target(
    recovery_info, first, complete,
    clear_omap, t, attrs,
    std::move(omap_header));

  // 恢复数据按区间顺序写入，向存储层提供顺序访问提示。
  uint32_t fadvise_flags = CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL;
  // Punch zeros for data, if fiemap indicates nothing but it is marked dirty
  // 游标覆盖范围可能包含源端未分配的空洞。
  if (!data_zeros.empty()) {
    // 仅在需复制范围内补零，不能清掉计划复用的字节。
    data_zeros.intersection_of(recovery_info.copy_subset);
    // 本块所有实传区间都必须落在上述覆盖范围内。
    assert(intervals_included.subset_of(data_zeros));
    // 扣除实际数据后，剩余部分应覆盖旧对象的陈旧内容。
    data_zeros.subtract(intervals_included);

    DEBUGDPP("recovering object {} copy_subset: {} "
	     "intervals_included: {} data_zeros: {}",
	     pg, recovery_info.soid, recovery_info.copy_subset,
	     intervals_included, data_zeros);

    // 每个稀疏区间按逻辑字节偏移单独清零。
    for (auto [start, len] : data_zeros) {
      t->zero(coll->get_cid(), ghobject_t(target_oid), start, len);
    }
  }
  // 紧凑载荷从零开始计数，与目标逻辑偏移分开维护。
  uint64_t off = 0;
  // 按实际传输区间顺序拆分缓冲，空洞不消耗载荷。
  for (auto [start, len] : intervals_included) {
    bufferlist bit;
    // 从紧凑缓冲游标截取本区间所需的字节。
    bit.substr_of(data_included, off, len);
    // 按对象内起点写入，随后只推进实际消费的载荷长度。
    t->write(coll->get_cid(), ghobject_t(target_oid),
	     start, len, bit, fadvise_flags);
    off += len;
  }

  // 有映射键值时批量写入本块携带的条目。
  if (!omap_entries.empty())
    t->omap_setkeys(coll->get_cid(), ghobject_t(target_oid), omap_entries);
  // 仅在携带属性时设置，续块无需重复覆盖首块属性。
  if (!attrs.empty())
    t->setattrs(coll->get_cid(), ghobject_t(target_oid), attrs);

  // 数据和映射齐备才进入最终对象替换与克隆补齐。
  if (complete) {
    // 多块恢复的末块仍在临时对象上，单块恢复则已写入正式对象。
    if (!first) {
      DEBUGDPP("Removing oid {} from the temp collection",
	       pg, target_oid);
      // 先撤销内存登记，实际删除和改名仍等待调用方提交。
      clear_temp_obj(target_oid);
      // 在同一事务中先移除旧正式对象，给临时对象让出目标名。
      t->remove(coll->get_cid(), ghobject_t(recovery_info.soid));
      // 将临时对象改为正式名称，后续克隆范围直接写正式对象。
      t->collection_move_rename(coll->get_cid(), ghobject_t(target_oid),
				coll->get_cid(), ghobject_t(recovery_info.soid));
    }
    // 无论是否跨块，都要补上未通过网络传输的克隆重叠范围。
    submit_push_complete(recovery_info, t);
  }
}

// 把选中邻接克隆的重叠区间追加到最终事务。
void ReplicatedRecoveryBackend::submit_push_complete(
  const ObjectRecoveryInfo &recovery_info,
  ObjectStore::Transaction *t)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::submit_push_complete);
  // 每个来源对象单独提供一组可复用范围。
  for (const auto& [oid, extents] : recovery_info.clone_subset) {
    // 同一来源可能只有若干不连续的字节段可用。
    for (const auto& [off, len] : extents) {
      DEBUGDPP("clone_range {} {}~{}", pg, oid, off, len);
      // 保持源和目标的字节偏移一致，补到已转正的对象上。
      t->clone_range(coll->get_cid(), ghobject_t(oid), ghobject_t(recovery_info.soid),
                     off, len, off);
    }
  }
}

// 主端收到删除回复后，先推进副本恢复状态再通知发送链。
RecoveryBackend::interruptible_future<>
RecoveryBackend::handle_recovery_delete_reply(
  Ref<MOSDPGRecoveryDeleteReply> m)
{
  // 与单对象删除请求对应，从首项取得对象和删除版本。
  auto& p = m->objects.front();
  hobject_t soid = p.first;
  ObjectRecoveryInfo recovery_info;
  // 删除没有数据载荷，恢复处理器只需其版本来更新对端进度。
  recovery_info.version = p.second;
  // 通知 PG 该来源已落实指定删除版本。
  pg.get_recovery_handler()->on_peer_recover(m->from, soid, recovery_info);
  // 解除此目标的等待，其他副本仍须分别确认。
  get_recovering(soid).set_pushed(m->from);
  return seastar::now();
}

// 复制池接收恢复子请求的入口，同一推送消息在主副本两端含义不同。
RecoveryBackend::interruptible_future<>
ReplicatedRecoveryBackend::handle_recovery_op(
  Ref<MOSDFastDispatchOp> m,
  crimson::net::ConnectionXcoreRef conn)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::handle_recovery_op);
  // 来源已下线、发送后曾下线或消息早于对等重置时直接丢弃。
  if (pg.can_discard_replica_op(*m)) {
    DEBUGDPP("discarding {}", pg, *m);
    return seastar::now();
  }

  switch (m->get_header().type) {
  case MSG_OSD_PG_PULL:
    // 拉取请求由持有数据的一方读取并回送推送消息。
    return handle_pull(boost::static_pointer_cast<MOSDPGPull>(m));
  case MSG_OSD_PG_PUSH:
    // 主端收到的推送承载先前请求的拉取结果。
    if (pg.is_primary()) {
      return handle_pull_response(
	boost::static_pointer_cast<MOSDPGPush>(m));
    } else {
      // 非主端把主动推送写入本地，再向来源发送块确认。
      return handle_push(boost::static_pointer_cast<MOSDPGPush>(m));
    }
  case MSG_OSD_PG_PUSH_REPLY:
    // 推送确认沿该目标的进度继续组块或结束等待。
    return handle_push_reply(
	boost::static_pointer_cast<MOSDPGPushReply>(m));
  default:
    // delegate to parent class for handling backend-agnostic recovery ops.
    // 删除、扫描及回填控制消息交给公共恢复协议。
    return RecoveryBackend::handle_recovery_op(std::move(m), conn);
  }
}

// 从首块解码必需的对象信息和可选的快照集合。
std::pair<object_info_t, crimson::osd::SnapSetContextRef>
ReplicatedRecoveryBackend::get_md_from_push_op(PushOp &push_op)
{
  LOG_PREFIX(ReplicatedRecoveryBackend::get_md_from_push_op);
  object_info_t oi;
  // 对象信息属性必须存在，使用其编码内容恢复对象描述。
  oi.decode(push_op.attrset.at(OI_ATTR));
  // 校验属性中的对象身份与消息一致，避免缓存绑定错误。
  assert(oi.soid == push_op.soid);

  crimson::osd::SnapSetContextRef ssc;
  // 只有携带快照集合属性时才创建新的快照上下文。
  if (auto ss_attr_iter = push_op.attrset.find(SS_ATTR);
      ss_attr_iter != push_op.attrset.end()) {
    try {
      // 以快照目录标识建立同一对象族共享的上下文。
      ssc = new crimson::osd::SnapSetContext(
	push_op.soid.get_snapdir());
      // 解码成功后才声明快照集合存在。
      ssc->snapset = SnapSet(ss_attr_iter->second);
      ssc->exists = true;
    // 快照缓冲损坏时转成无效参数异常，不能沿用半成品。
    } catch (const buffer::error&) {
      WARNDPP("unable to decode SnapSet", pg);
      throw crimson::osd::invalid_argument();
    }
  }
  // 未携带快照集合时返回空引用，拉取克隆的调用方另从头对象取得。
  return std::make_pair(std::move(oi), std::move(ssc));
}

}
