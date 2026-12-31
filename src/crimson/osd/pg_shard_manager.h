// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sharded.hh>

#include "crimson/common/log.h"

#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/shard_services.h"
#include "crimson/osd/pg_map.h"

namespace crimson::os {
  class FuturizedStore;
}

namespace crimson::osd {
/**
 * PGShardManager
 *
 * Manages all state required to partition PGs over seastar reactors
 * as well as state required to route messages to pgs. Mediates access to
 * shared resources required by PGs (objectstore, messenger, monclient,
 * etc)
 */
// 把连接所在核收到的操作移交给持有目标 PG 的反应器。
class PGShardManager {
  // 全局地图和元数据等单例状态只在主核访问。
  seastar::sharded<OSDSingletonState> &osd_singleton_state;
  // 每核服务持有本核的实例表、流水线和操作注册表。
  seastar::sharded<ShardServices> &shard_services;
  // 路由服务在每个核上提供可直接查询的映射副本。
  seastar::sharded<PGShardMapping> &pg_to_shard_mapping;

// 只读转发保留参数的值类别，目标表达式决定访问哪个本地服务。
#define FORWARD_CONST(FROM_METHOD, TO_METHOD, TARGET)		\
  template <typename... Args>					\
  auto FROM_METHOD(Args&&... args) const {			\
    return TARGET.TO_METHOD(std::forward<Args>(args)...);	\
  }

// 普通转发直接调用指定服务，宏本身不会切换执行核。
#define FORWARD(FROM_METHOD, TO_METHOD, TARGET)		\
  template <typename... Args>					\
  auto FROM_METHOD(Args&&... args) {				\
    return TARGET.TO_METHOD(std::forward<Args>(args)...);	\
  }

// 单例入口统一经过主核断言。
#define FORWARD_TO_OSD_SINGLETON(METHOD) \
  FORWARD(METHOD, METHOD, get_osd_singleton_state())

public:
  // 分发后的地图引用可在接收核内共享。
  using cached_map_t = OSDMapService::cached_map_t;
  // 发布前的本地地图引用由来源核持有。
  using local_cached_map_t = OSDMapService::local_cached_map_t;

  // 借用三个分片服务容器，其生命周期须覆盖跨核调用。
  PGShardManager(
    seastar::sharded<OSDSingletonState> &osd_singleton_state,
    seastar::sharded<ShardServices> &shard_services,
    seastar::sharded<PGShardMapping> &pg_to_shard_mapping)
  : osd_singleton_state(osd_singleton_state),
    shard_services(shard_services),
    pg_to_shard_mapping(pg_to_shard_mapping) {}

  // 全局状态只能由主核直接操作。
  auto &get_osd_singleton_state() {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return osd_singleton_state.local();
  }
  // 只读入口同样要求调用已在主核上。
  auto &get_osd_singleton_state() const {
    ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
    return osd_singleton_state.local();
  }
  // 取当前反应器上的服务，不能据此访问其他核的实例表。
  auto &get_shard_services() {
    return shard_services.local();
  }
  // 只读调用就地选择当前核的服务。
  auto &get_shard_services() const {
    return shard_services.local();
  }
  // 取得本核操作注册表和 PG 表所属的状态对象。
  auto &get_local_state() { return get_shard_services().local_state; }
  // 从只读入口查询当前核的状态。
  auto &get_local_state() const { return get_shard_services().local_state; }
  // 在发起核查路由，必要时由映射服务转交零号核写入。
  auto &get_pg_to_shard_mapping() { return pg_to_shard_mapping.local(); }
  // 只读查表无需向零号核发送消息。
  auto &get_pg_to_shard_mapping() const { return pg_to_shard_mapping.local(); }

  // 将新地图引用分发到各核，推进 PG 和放行请求另有步骤。
  seastar::future<> update_map(local_cached_map_t &&map) {
    // 先让主核单例持有新地图。
    get_osd_singleton_state().update_map(
      make_local_shared_foreign(local_cached_map_t(map))
    );
    /* We need each core to get its own foreign_ptr<local_cached_map_t>.
     * foreign_ptr can't be cheaply copied, so we make one for each core
     * up front. */
    // 让引用数组存活至所有目标核完成接收。
    return seastar::do_with(
      std::vector<seastar::foreign_ptr<local_cached_map_t>>(),
      [this, map](auto &fmaps) {
	// 每个反应器只移动自己下标对应的引用。
	fmaps.resize(seastar::this_smp_shard_count());
	// 在来源核分别封装引用，使最终释放可回到来源核。
	for (auto &i: fmaps) {
	  i = seastar::foreign_ptr(map);
	}
	// 等全部本地服务更新完成再结束分发。
	return shard_services.invoke_on_all(
	  [&fmaps](auto &local) mutable {
	    // 目标核把自己的跨核引用包装为核内可共享的地图。
	    local.local_state.update_map(
	      make_local_shared_foreign(
		std::move(fmaps[seastar::this_shard_id()])
	      ));
	  });
      });
  }

  // 停机时等待各核停止注册操作，避免再产生无法唤醒的等待。
  seastar::future<> stop_registries() {
    return shard_services.invoke_on_all([](auto &local) {
      // 让注册表所属核执行本地停止流程。
      return local.local_state.stop_registry();
    });
  }

  // 由主核汇报 PG 创建消息。
  FORWARD_TO_OSD_SINGLETON(send_pg_created)

  // osd state forwards
  // 查询本核 OSD 是否已激活，具体 PG 还需独立检查。
  FORWARD(is_active, is_active, get_shard_services().local_state.osd_state)
  // 判断是否仍在启动前的准备阶段。
  FORWARD(is_preboot, is_preboot, get_shard_services().local_state.osd_state)
  // 判断是否已进入启动流程。
  FORWARD(is_booting, is_booting, get_shard_services().local_state.osd_state)
  // 查询是否已进入停止阶段。
  FORWARD(is_stopping, is_stopping, get_shard_services().local_state.osd_state)
  // 区分停止前的准备阶段与正式停止。
  FORWARD(is_prestop, is_prestop, get_shard_services().local_state.osd_state)
  // 判断本核状态是否仍处于初始化阶段。
  FORWARD(is_initializing, is_initializing, get_shard_services().local_state.osd_state)
  // 让本核状态进入停止前的准备阶段。
  FORWARD(set_prestop, set_prestop, get_shard_services().local_state.osd_state)
  // 切回启动准备状态以重新检查启动条件。
  FORWARD(set_preboot, set_preboot, get_shard_services().local_state.osd_state)
  // 标记本核已进入启动阶段。
  FORWARD(set_booting, set_booting, get_shard_services().local_state.osd_state)
  // 通知本核状态机开始停止。
  FORWARD(set_stopping, set_stopping, get_shard_services().local_state.osd_state)
  // 切到活跃状态并交由状态机处理激活等待。
  FORWARD(set_active, set_active, get_shard_services().local_state.osd_state)
  // 为连接流水线提供 OSD 级激活等待。
  FORWARD_CONST(when_active, when_active, get_shard_services().local_state.osd_state)
  FORWARD_CONST(get_osd_state_string, to_string, get_shard_services().local_state.osd_state)

  // 通知本核地图等待者已推进到指定纪元。
  FORWARD(got_map, got_map, get_shard_services().local_state.osdmap_gate)
  // 按操作所需纪元等待本核地图就绪。
  FORWARD(wait_for_map, wait_for_map, get_shard_services().local_state.osdmap_gate)

  // Metacoll
  // 在主核初始化 OSD 元数据集合。
  FORWARD_TO_OSD_SINGLETON(init_meta_coll)
  // 从单例取回已初始化的元数据集合。
  FORWARD_TO_OSD_SINGLETON(get_meta_coll)

  // Core OSDMap methods
  // 在主核取得本地缓存的指定版本地图。
  FORWARD_TO_OSD_SINGLETON(get_local_map)
  // 读取一个地图版本的编码内容。
  FORWARD_TO_OSD_SINGLETON(load_map_bl)
  // 为多版本传输批量取得地图编码。
  FORWARD_TO_OSD_SINGLETON(load_map_bls)
  // 由单例协调地图版本的存储。
  FORWARD_TO_OSD_SINGLETON(store_maps)
  // 由主核统一裁剪过期地图。
  FORWARD_TO_OSD_SINGLETON(trim_maps)

  // osd stats
  // 从单例取得 OSD 级统计。
  FORWARD_TO_OSD_SINGLETON(get_osd_stat)

  // 将上线纪元同步到所有分片。
  seastar::future<> set_up_epoch(epoch_t e);

  // 更新单例和各分片持有的超级块副本。
  seastar::future<> set_superblock(OSDSuperblock superblock);

  // 在指定核上取得该核的状态和服务再调用回调。
  template <typename F>
  auto with_remote_shard_state(core_id_t core, F &&f) {
    // 将回调移入跨核任务，返回其执行结果。
    return shard_services.invoke_on(
      core, [f=std::move(f)](auto &target_shard_services) mutable {
	// 两个引用均取自目标核，避免将源核的 PG 表带过来。
	return std::invoke(
	  std::move(f), target_shard_services.local_state,
	  target_shard_services);
      });
  }

  // 在目标核按连接序号依次启动回调，完成顺序由后续流水线决定。
  template <typename T, typename F>
  auto process_ordered_op_remotely(
      OSDConnectionPriv::crosscore_ordering_t::seq_t cc_seq,
      ShardServices &target_shard_services,
      typename T::IRef &&op,
      F &&f) {
    // 通过移交后的连接找到该目标核的接收进度。
    auto &crosscore_ordering = get_osd_priv(
        &op->get_foreign_connection()).crosscore_ordering;
    // 只有紧接已接收序号的操作才能推进进度并唤醒其他等待者。
    if (crosscore_ordering.proceed_or_wait(cc_seq)) {
      // 轮到当前序号才把操作所有权交给后续阶段。
      return std::invoke(
        std::move(f),
        target_shard_services,
        std::move(op));
    } else {
      auto &logger = crimson::get_logger(ceph_subsys_osd);
      logger.debug("{} got {} at the remote pg, wait at {}",
                   *op, cc_seq, crosscore_ordering.get_in_seq());
      // 乱序到达时把操作和回调保存在续接中，等待接收进度变化。
      return crosscore_ordering.wait(cc_seq
      ).then([this, cc_seq, &target_shard_services,
              op=std::move(op), f=std::move(f)]() mutable {
        // 多个序号可能一起被唤醒，必须重新判断是否轮到自己。
        return this->template process_ordered_op_remotely<T>(
            cc_seq, target_shard_services, std::move(op), std::move(f));
      });
    }
  }

  // 将操作和连接引用一起移交，在目标核按序进入 PG 处理。
  template <typename T, typename F>
  auto with_remote_shard_state_and_op(
      core_id_t core,
      typename T::IRef &&op,
      F &&f) {
    // 移交前只允许一个操作引用，防止源核继续持有并访问它。
    ceph_assert(op->use_count() == 1);
    // 本核命中时省去跨核排队和注册表迁移。
    if (seastar::this_shard_id() == core) {
      // 同核路径同时计入本地分派量和本核执行量。
      ++shard_services.local().pg_op_shard_local[
        static_cast<size_t>(T::type)];
      ++shard_services.local().pg_op_shard_executed[
        static_cast<size_t>(T::type)];
      // 即使同核执行也把本地连接转换为后续代码统一使用的跨核引用。
      auto f_conn = op->prepare_remote_submission();
      op->finish_remote_submission(std::move(f_conn));
      auto &target_shard_services = shard_services.local();
      // 直接在本核服务上启动回调。
      return std::invoke(
        std::move(f),
        target_shard_services,
        std::move(op));
    }
    // 发送核记录远端分派，实际执行量留给目标核记录。
    ++shard_services.local().pg_op_shard_remote[
      static_cast<size_t>(T::type)];
    // Note: the ordering in only preserved until f is invoked.
    auto &opref = *op;
    // 趁本地连接仍有效取得该连接的跨核顺序控制器。
    auto &crosscore_ordering = get_osd_priv(
        &opref.get_local_connection()).crosscore_ordering;
    // 在离开上游有序阶段前按目标核领取发送序号。
    auto cc_seq = crosscore_ordering.prepare_submit(core);
    auto &logger = crimson::get_logger(ceph_subsys_osd);
    logger.debug("{}: send {} to the remote pg core {}",
                 opref, cc_seq, core);
    // 等源核流水线句柄完成后才迁移操作。
    return opref.get_handle().complete(
    ).then([this, core, cc_seq,
            op=std::move(op), f=std::move(f)]() mutable {
      // 先从源核注册表摘除，避免两个核同时管理同一操作。
      get_local_state().registry.remove_from_registry(*op);
      // 移出本核连接引用，封装为可送往目标核的引用。
      auto f_conn = op->prepare_remote_submission();
      // 将回调、操作和连接一并交给执行核。
      return shard_services.invoke_on(
        core,
        [this, cc_seq,
         f=std::move(f), op=std::move(op), f_conn=std::move(f_conn)
        ](auto &target_shard_services) mutable {
        // 在接收核安装连接引用后再让操作进入当地注册表。
        op->finish_remote_submission(std::move(f_conn));
        target_shard_services.local_state.registry.add_to_registry(*op);
        // 按操作类型计入接收核的执行量。
        ++target_shard_services.pg_op_shard_executed[
          static_cast<size_t>(T::type)];
        // 跨核到达可能乱序，按先前取得的序号决定是否立即执行。
        return this->template process_ordered_op_remotely<T>(
            cc_seq, target_shard_services, std::move(op), std::move(f));
      });
    });
  }

  /// Runs opref on the appropriate core, creating the pg as necessary.
  // 允许创建的操作可携带创建信息，在目标核取得或创建 PG。
  template <typename T>
  seastar::future<> run_with_pg_maybe_create(
    typename T::IRef op,
    ShardServices &target_shard_services,
    store_index_t store_index
  ) {
    // 编译期排除只能等待的请求类型。
    static_assert(T::can_create());
    auto &logger = crimson::get_logger(ceph_subsys_osd);
    auto &opref = *op;
    // 把可能发生的创建等待挂到当前操作上。
    return opref.template with_blocking_event<
      PGMap::PGCreationBlockingEvent
    >([&target_shard_services, &opref, store_index](auto &&trigger) {
      // 传入选定的存储索引，缺少创建信息时服务只查询现有实例。
      return target_shard_services.get_or_create_pg(
        std::move(trigger),
        opref.get_pgid(),
        store_index,
        opref.get_create_info()
      );
    }).safe_then([&logger, &target_shard_services, &opref](Ref<PG> pgref) {
      logger.debug("{}: have_pg", opref);
      // 将查询结果交给操作自身，未提供创建信息时结果可能为空。
      return opref.with_pg(target_shard_services, pgref);
    }).handle_error(
      // 创建条件失效时消费取消错误，跳过对 PG 的调用。
      crimson::ct_error::ecanceled::handle([&logger, &opref](auto) {
        logger.debug("{}: pg creation canceled, dropping", opref);
        return seastar::now();
      })
    // 用末尾捕获维持操作存活，前面的回调只借用了操作引用。
    ).then([op=std::move(op)] {});
  }

  /// Runs opref on the appropriate core, waiting for pg as necessary
  // 客户端等无创建权限的请求按 PG 顺序等待实例发布。
  template <typename T>
  seastar::future<> run_with_pg_maybe_wait(
    typename T::IRef op,
    ShardServices &target_shard_services
  ) {
    // 只能走查询和等待路径，不能在这里发起创建。
    static_assert(!T::can_create());
    auto &logger = crimson::get_logger(ceph_subsys_osd);
    auto &opref = *op;
    // get_pg_mapping is exclusive, so completing it cannot block. A remote
    // op has already left it. Hand off to with_pg or queue for the PG before
    // yielding, so another request cannot pass us at either handoff.
    // 退出映射阶段时避免抢占，让请求先进入下游或登记排队。
    co_await seastar::coroutine::without_preemption_check(
      opref.get_handle().complete());
    const auto pgid = opref.get_pgid();
    // 同一标识的快速查询和等待路径共用一个顺序控制器。
    auto& orderer = target_shard_services.local_state.pg_map.request_orderer;
    auto pgref = target_shard_services.get_pg(pgid);
    // 实例已发布且没有前序等待者时才能直接移交。
    if (pgref && !orderer.contains(pgid)) {
      // 同步启动下游登记，随后等待操作本身完成。
      co_await opref.with_pg(target_shard_services, std::move(pgref));
      co_return;
    }

    // Publication can race with a queued waiter's continuation. Join the
    // queue until the last waiter has handed off, even if the PG exists.
    // 释放排队前的快照，避免等待期间一直持有可能已移除的实例。
    pgref.reset();
    // 每个 PG 用一个信号量串行移交，提前退出也由局部对象归还名额。
    auto turn = co_await orderer.get(pgid);
    // 等到自己的轮次后重新检查实例是否已经发布。
    pgref = target_shard_services.get_pg(pgid);
    // 需要实体 PG 且仍查不到时，先核实地图是否还指向本机。
    if (!pgref && opref.requires_pg()) {
      auto osdmap = target_shard_services.get_map();
      // 本机已不在该分片的映射范围内时不再等待创建。
      if (!osdmap->is_up_acting_osd_shard(
            opref.get_pgid(), target_shard_services.local_state.whoami)) {
        logger.debug("pg {} for {} is no longer here, discarding",
                     opref.get_pgid(), opref);
        // 只有本地地图比发送方更新时才回送缺少的版本。
        if (osdmap->get_epoch() > opref.get_epoch_sent_at()) {
          // 从对方发送纪元的下一版开始补图。
          co_await target_shard_services.send_incremental_map(
            std::ref(opref.get_foreign_connection()),
            opref.get_epoch_sent_at() + 1);
        }
        // 丢弃失去本地归属的请求，退出时释放本轮名额。
        co_return;
      }
    }
    // 仍未发布时持有轮次等待，防止后来的请求先进入 PG。
    if (!pgref) {
      pgref = co_await opref.template with_blocking_event<
        PGMap::PGCreationBlockingEvent
      >([&target_shard_services, &opref](auto &&trigger) {
        // 只订阅创建或加载结果，不接手创建。
        return target_shard_services.wait_for_pg(
          std::move(trigger), opref.get_pgid());
      }).handle_error(
        // 把创建取消转换成空引用，统一走下方退出分支。
        crimson::ct_error::ecanceled::handle([&logger, &opref](auto) {
          logger.debug("{}: pg creation canceled, dropping", opref);
          return seastar::make_ready_future<Ref<PG>>();
        }));
      // 取消后不调用操作的 PG 入口。
      if (!pgref) {
        co_return;
      }
    }
    logger.debug("{}: have_pg", opref);
    // Register in the PG/object pipeline before letting the next request
    // proceed. The per-PG turn must not be held while the operation runs.
    // 先让请求在下游登记，再允许同一 PG 的下一笔请求进入。
    auto result = opref.with_pg(target_shard_services, std::move(pgref));
    // 立即归还轮次，避免把整个后端执行期都串行化。
    turn.reset();
    // 操作完成或失败仍由本协程向上游传递。
    co_await std::move(result);
  }

  // 按存储集合位置恢复路由并加载各核的实例。
  seastar::future<> load_pgs(crimson::os::FuturizedStore& store);
  // 等待各核 PG 完成停止流程。
  seastar::future<> stop_pgs();

  // 按 PG 标识合并各核主副本已发布的统计。
  seastar::future<std::map<pg_t, pg_stat_t>> get_pg_stats() const;

  /**
   * invoke_method_on_each_shard_seq
   *
   * Invokes shard_services method on each shard sequentially.
   * Following sharded<Service>::invoke_on_all but invoke_on_all_seq
   * is used to support errorated return types.
   */
  // 顺序访问各核，允许回调返回带类型化错误的 future。
  template <typename F, typename... Args>
  seastar::future<> invoke_on_each_shard_seq(
    F &&f) const {
    // 一核的异步回调结束后才轮到下一核。
    return invoke_on_all_seq(
      [this, f=std::forward<F>(f)]() mutable {
      // 回调在服务所属核取得本地实例。
      return std::invoke(f, shard_services.local());
    });
  }

  /**
   * for_each_pg
   *
   * Invokes f on each pg sequentially.  Caller may rely on f not being
   * invoked concurrently on multiple cores.
   */
  // 逐核遍历已发布实例，传入的单个 PG 回调应同步完成。
  template <typename F>
  seastar::future<> for_each_pg(F &&f) const {
    return invoke_on_each_shard_seq(
      [f=std::move(f)](const auto &local_service) mutable {
	// 只遍历该核已发布的实例，不访问创建等待项。
	for (auto &pg: local_service.local_state.pg_map.get_pgs()) {
	  // 将表项展开为标识和实例引用，返回值不会被等待。
	  std::apply(f, pg);
	}
	return seastar::now();
      });
  }

  // 汇总主副本等待清理的快照队列长度。
  seastar::future<uint64_t> calc_snap_trim_queue_total() const;

  /// see ShardServices::scrub_purged_snaps(). Runs on all shards.
  // 在各核查找残留克隆并返回重新排队的快照总数。
  seastar::future<std::size_t> scrub_purged_snaps(
    const ceph::osd::purged_snaps::index_t& purged);

  /**
   * for_each_pgid
   *
   * Syncronously invokes f on each pgid
   */
  // 本核已有全量路由副本，遍历标识无需逐核执行。
  template <typename F>
  void for_each_pgid(F &&f) const {
    return get_pg_to_shard_mapping().for_each_pgid(
      std::forward<F>(f));
  }

  // 返回映射数，可能包含尚未发布的 PG。
  auto get_num_pgs() const {
    return get_pg_to_shard_mapping().get_num_pgs();
  }

  // 等各核推进 PG 后再通知地图等待者。
  seastar::future<> broadcast_map_to_pgs(epoch_t epoch);

  // 调用方须已有有效路由，回调仍需考虑实例查询返回空值。
  template <typename F>
  auto with_pg(spg_t pgid, F &&f) {
    // 先在本核副本确定执行核。
    core_id_t core = get_pg_to_shard_mapping().get_pg_mapping(pgid);
    // 将标识带到目标核，在那里读取实例并调用回调。
    return with_remote_shard_state(
      core,
      [pgid, f=std::move(f)](auto &local_state, auto &local_service) mutable {
	return std::invoke(
	  std::move(f),
	  local_state.pg_map.get_pg(pgid));
      });
  }

  // 从连接流水线进入分片分派，返回操作编号和异步结果。
  template <typename T, typename... Args>
  auto start_pg_operation(Args&&... args) {
    // 在接收核创建并登记操作，跨核时再迁移登记。
    auto op = get_local_state().registry.create_operation<T>(
      std::forward<Args>(args)...);
    auto &logger = crimson::get_logger(ceph_subsys_osd);
    logger.debug("{}: starting {}", *op, __func__);

    auto &opref = *op;
    // 在移交所有权前保存供调用方使用的编号。
    auto id = op->get_id();
    if constexpr (T::is_trackable) {
      op->template track_event<typename T::StartEvent>();
    }
    // 按连接顺序进入等待 OSD 激活的阶段。
    auto fut = opref.template enter_stage<>(
      opref.get_connection_pipeline().await_active
    ).then([this, &opref, &logger] {
      logger.debug("{}: start_pg_operation in await_active stage", opref);
      // 这里等待整个 OSD 就绪，PG 激活检查留给操作自身。
      return get_shard_services().local_state.osd_state.when_active();
    }).then([&logger, &opref] {
      logger.debug("{}: start_pg_operation active, entering await_map", opref);
      // 进入同一连接的地图等待阶段。
      return opref.template enter_stage<>(
	opref.get_connection_pipeline().await_map);
    }).then([this, &logger, &opref] {
      logger.debug("{}: start_pg_operation await_map stage", opref);
      using OSDMapBlockingEvent =
	OSD_OSDMapGate::OSDMapBlocker::BlockingEvent;
      // 让请求记录等待地图的阻塞事件。
      return opref.template with_blocking_event<OSDMapBlockingEvent>(
	[this, &opref](auto &&trigger) {
	  std::ignore = this;
	  // 以操作要求的纪元为门槛，地图不足时暂缓路由。
	  return get_shard_services().local_state.osdmap_gate.wait_for_map(
	      std::move(trigger),
	      opref.get_epoch(),
	      &get_shard_services());
      });
    }).then([&logger, &opref](auto epoch) {
      logger.debug("{}: got map {}, entering get_pg_mapping", opref, epoch);
      // 取得地图后进入独占的映射阶段，维持连接上的分派次序。
      return opref.template enter_stage<>(
	opref.get_connection_pipeline().get_pg_mapping);
    }).then([this, &opref] {
      const auto pgid = opref.get_pgid();
      auto &mapping = get_pg_to_shard_mapping();
      // the role only matters when the pg is first mapped
      // 只有首次分配才需要从当前地图判断主副本角色。
      const bool is_primary = mapping.get_pg_mapping(pgid) == NULL_CORE &&
        get_shard_services().is_mapping_primary(pgid);
      // 不指定核和存储索引，由路由服务复用位置或按负载选择。
      return mapping.get_or_create_pg_mapping(
        pgid, NULL_CORE, NULL_STORE_INDEX, is_primary);
    }).then_wrapped([this, &logger, op=std::move(op)](auto fut) mutable {
      // 移交前任一阶段失败都在接收核收尾。
      if (unlikely(fut.failed())) {
        logger.error("{}: failed before with_pg", *op);
        // 先退出流水线再把原异常交还调用方。
        op->get_handle().exit();
        return seastar::make_exception_future<>(fut.get_exception());
      }

      // 成功结果的第一项决定执行核，第二项供创建时定位存储。
      auto core_store = fut.get();
      logger.debug("{}: can_create={}, target-core={}",
                   *op, T::can_create(), core_store.first);
      // 把操作移到目标核，后续查询只用目标核服务。
      return this->template with_remote_shard_state_and_op<T>(
        core_store.first, std::move(op),
        [this, core_store](ShardServices &target_shard_services,
               typename T::IRef op) {
        // 由操作类型在编译期选择能否创建 PG。
        if constexpr (T::can_create()) {
          auto &opref = *op;
          auto &logger = crimson::get_logger(ceph_subsys_osd);
          logger.debug("{}: entering create_or_wait_pg", opref);
          // 可创建操作先进入目标分片的创建或等待阶段。
          return opref.template enter_stage<>(
            opref.get_pershard_pipeline(target_shard_services).create_or_wait_pg
          ).then([this, &target_shard_services, op = std::move(op), core_store]() mutable {
            // 将路由给出的存储索引随创建请求传下去。
            return this->template run_with_pg_maybe_create<T>(
                std::move(op), target_shard_services, core_store.second);
          });
        } else {
          (void)core_store; // silence unused capture warning
          // 客户端请求只等实例发布，不能据路由自行创建 PG。
          return this->template run_with_pg_maybe_wait<T>(
              std::move(op), target_shard_services);
        }
      });
    });
    // 编号可立即使用，异步结果仍须由调用方等待。
    return std::make_pair(id, std::move(fut));
  }

  // 副本请求和恢复子请求只投递给已有目标，不补建路由。
  template <typename T, typename... Args>
  auto start_pg_operation_active(Args&&... args) {
    LOG_PREFIX(PGShardManager::start_pg_operation_active);
    // 在接收核登记操作，沿用通用的跨核移交逻辑。
    auto op = get_local_state().registry.create_operation<T>(
      std::forward<Args>(args)...);
    SUBDEBUG(osd, "{} starting", *op);

    auto &opref = *op;
    if constexpr (T::is_trackable) {
      op->template track_event<typename T::StartEvent>();
    }

    // 只查现有映射，不进入创建流程。
    auto core = get_pg_to_shard_mapping().get_pg_mapping(opref.get_pgid());
    // 映射已消失时按旧区间消息丢弃。
    if (core == NULL_CORE) {
      // PG target has been removed, there *must* have been an interval change
      SUBDEBUG(
	osd,
	"{} no core mapping for pg {} found, must be from a prior interval",
	opref, opref.get_pgid());
      return seastar::now();
    }

    // 目标仍有映射时按连接顺序移交。
    return this->template with_remote_shard_state_and_op<T>(
      core, std::move(op),
      [FNAME](ShardServices &target_shard_services,
		    typename T::IRef op) {
        auto &opref = *op;
	// 到达后重新查实例，跨核期间 PG 可能已移除。
	auto pg = target_shard_services.get_pg(
	  opref.get_pgid());
	// 目标核也找不到实例就结束，不等下一轮创建。
	if (!pg) {
	  SUBDEBUG(
	    osd,
	    "{} pg {} not present, must be from prior interval",
	    opref, opref.get_pgid());
	  return seastar::now();
	}
  SUBDEBUG(osd, "{}: have_pg", opref);
	// 保留操作引用直到异步调用成功或失败收尾。
	return op->with_pg(
	  target_shard_services, pg
	).finally([op] {});
      });
  }

#undef FORWARD
#undef FORWARD_CONST
#undef FORWARD_TO_OSD_SINGLETON
};

}
