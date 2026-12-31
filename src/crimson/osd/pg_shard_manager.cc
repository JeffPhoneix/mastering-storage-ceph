// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/pg_shard_manager.h"

#include <functional>

#include "crimson/osd/pg.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

// 启动时按磁盘集合恢复 PG 路由，再在各自执行核发布实例。
seastar::future<> PGShardManager::load_pgs(crimson::os::FuturizedStore& store)
{
  // 集合枚举由主核统一发起。
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 同时取得集合、后端所在核和核内存储索引。
  return store.list_collections(
  ).then([this](auto colls_cores) {
    // 不同集合可并行加载，所有加载分支结束后外层操作才完成。
    return seastar::parallel_for_each(
      colls_cores,
      [this](auto coll_core) {
        auto[coll, shard_core_index] = coll_core;
        // 区分后端核号和核内索引，后续路由还可能选择共享后端的其他核。
        auto[shard_core, store_index] = shard_core_index;
	spg_t pgid;
	// 只有能解析出带分片号的 PG 标识才进入加载流程。
	if (coll.is_pg(&pgid)) {
          // 以磁盘位置建立映射，并按当前地图初始化角色计数。
          return get_pg_to_shard_mapping().get_or_create_pg_mapping(
            pgid, shard_core, store_index,
            get_shard_services().is_mapping_primary(pgid)
          ).then([this, pgid] (auto core_store) {
            // 使用分配结果中的执行核，避免在枚举集合的核上构造远端实例。
            return this->with_remote_shard_state(
              core_store.first,
              [pgid, core_store](
	      PerShardState &per_shard_state,
	      ShardServices &shard_services) {
	      // 按返回的存储索引读取历史地图和 PG 状态。
	      return shard_services.load_pg(
		pgid, core_store.second
	      ).then([pgid, &per_shard_state](auto &&pg) {
		logger().info("load_pgs: loaded {}", pgid);
		// 清理临时对象完成前不向本核请求发布实例。
		return pg->clear_temp_objects(
		).then([&per_shard_state, pg, pgid] {
		  // 将实例加入本核表并唤醒先到的请求。
		  per_shard_state.pg_map.pg_loaded(pgid, std::move(pg));
		});
	      });
	    });
          });
	// 单独的临时集合不符合此处的存储布局预期。
	} else if (coll.is_temp(&pgid)) {
	  logger().warn(
	    "found temp collection on crimson osd, should be impossible: {}",
	    coll);
	  // 遇到临时集合触发断言，不能按普通 PG 恢复。
	  ceph_assert(0 == "temp collection on crimson osd, should be impossible");
	  return seastar::now();
	} else {
	  logger().warn("ignoring unrecognized collection: {}", coll);
	  // 其余无法识别的集合只告警并跳过。
	  return seastar::now();
	}
      });
  });
}

// 从主核发起停机，等待各核分别停止自己的 PG。
seastar::future<> PGShardManager::stop_pgs()
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 让各反应器在本核执行停止和清理。
  return shard_services.invoke_on_all([](auto &local_service) {
    return local_service.local_state.stop_pgs();
  });
}

// 合并各核已发布的主副本统计供 OSD 上报。
seastar::future<std::map<pg_t, pg_stat_t>>
PGShardManager::get_pg_stats() const
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 分片服务在本核过滤非主副本及本区间尚无统计的实例。
  return shard_services.map_reduce0(
    [](auto &local) {
      return local.local_state.get_pg_stats();
    },
    std::map<pg_t, pg_stat_t>(),
    [](auto &&left, auto &&right) {
      // 按 PG 键转移表项，遇到同键不会把计数相加。
      left.merge(std::move(right));
      return std::move(left);
    });
}

// 将推进 PG 和放行地图等待者分成两次全核调用。
seastar::future<> PGShardManager::broadcast_map_to_pgs(epoch_t epoch)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 第一轮由各核为本地 PG 启动地图推进操作。
  return shard_services.invoke_on_all([epoch](auto &local_service) {
    return local_service.local_state.broadcast_map_to_pgs(
      local_service, epoch
    );
  }).then([this, epoch] {
    logger().debug("PGShardManager::broadcast_map_to_pgs "
                   "broadcasted up to {}",
                    epoch);
    // 前一轮全部成功后才通知各核，失败时不会进入此回调。
    return shard_services.invoke_on_all([epoch](auto &local_service) {
      // 唤醒所需纪元已满足的 OSD 级等待者。
      local_service.local_state.osdmap_gate.got_map(epoch);
      return seastar::now();
    });
  });
}

// 从主核同步本次上线的地图纪元，重置时也可传零。
seastar::future<> PGShardManager::set_up_epoch(epoch_t e) {
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 等所有核写入各自的上线纪元。
  return shard_services.invoke_on_all(
    seastar::smp_submit_to_options{},
    [e](auto &local_service) {
      local_service.local_state.set_up_epoch(e);
      return seastar::now();
    });
}

// 先更新主核单例，再让各分片接收超级块。
seastar::future<> PGShardManager::set_superblock(OSDSuperblock superblock) {
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 保留单例副本后才能把参数移交给广播回调。
  get_osd_singleton_state().set_singleton_superblock(superblock);
  // 返回的 future 跟踪所有分片的内存更新。
  return shard_services.invoke_on_all(
  [superblock = std::move(superblock)](auto &local_service) {
    return local_service.local_state.update_shard_superblock(superblock);
  });
}

// 逐核累计主副本的快照清理队列长度。
seastar::future<uint64_t>
PGShardManager::calc_snap_trim_queue_total() const
{
  uint64_t total = 0;
  // 顺序遍历使同一累加器不会被多个核同时修改。
  co_await for_each_pg([&total](const auto&, const auto &pg) {
    // 只计主副本，避免重复统计同一 PG 的队列。
    if (pg->is_primary()) {
      total += pg->get_snap_trimq_size();
    }
  });
  co_return total;
}

// 汇总各核发现残留克隆后重新排队的快照数。
seastar::future<std::size_t> PGShardManager::scrub_purged_snaps(
  const ceph::osd::purged_snaps::index_t& purged)
{
  // 各核在首次挂起前复制索引，结果以零为初值求和。
  return shard_services.map_reduce0(
    [&purged](auto& local) { return local.scrub_purged_snaps(purged); },
    std::size_t{0},
    std::plus<>{});
}

}
