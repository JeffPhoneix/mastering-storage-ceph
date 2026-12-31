// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/pg_map.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "common/Formatter.h"

SET_SUBSYS(osd);

using std::make_pair;

namespace crimson::osd {

seastar::future<> PGShardMapping::dump_store_shards(Formatter *f) const {
  f->dump_int("this shard id", seastar::this_shard_id());
  f->dump_int("osd shard nums", seastar::this_smp_shard_count());
  f->dump_int("store_shard_nums", store_shard_nums);

  for (const auto &i : core_to_num_pgs) {
    f->open_object_section("core_pgs");
    f->dump_int("core", i.first);
    f->dump_int("num_pgs", i.second);
    if (auto p = core_to_num_primaries.find(i.first);
        p != core_to_num_primaries.end()) {
      f->dump_int("num_primary_pgs", p->second);
    }
    f->close_section();
  }

  if (seastar::this_smp_shard_count() < store_shard_nums) {
    for (auto i = core_shard_to_num_pgs.begin();
         i != core_shard_to_num_pgs.end(); ++i) {
      f->open_object_section("core_store");
      f->dump_int("core", i->first);
      for (auto j = i->second.begin();
           j != i->second.end(); ++j) {
        f->open_object_section("store");
        f->dump_int("store_index", j->first);
        f->dump_int("num_pgs", j->second);
        f->close_section();
      }
      f->close_section();
    }
  }
  if(seastar::this_smp_shard_count() > store_shard_nums) {
    for (auto i = core_alien_to_num_pgs.begin();
         i != core_alien_to_num_pgs.end(); ++i) {
      f->open_object_section("core_alien");
      f->dump_int("core", i->first);
      for (auto j = i->second.begin();
           j != i->second.end(); ++j) {
        f->open_object_section("alien_core");
        f->dump_int("alien_core_id", j->first);
        f->dump_int("num_pgs", j->second);
        f->close_section();
      }
      f->close_section();
    }
  }
  f->open_array_section("pg_mappings");
  for (const auto &[pgid, placement] : pg_to_core) {
    f->open_object_section("pg_mapping");
    f->dump_stream("pgid") << pgid;
    f->dump_int("core", placement.first);
    f->dump_int("store_index", placement.second);
    f->close_section();
  }
  f->close_section();
  return seastar::now();
}

// 先查本核路由，缺失时由零号核统一选址并广播。
seastar::future<std::pair<core_id_t, store_index_t>> PGShardMapping::get_or_create_pg_mapping(
  spg_t pgid,
  core_id_t core_expected,
  store_index_t store_index,
  bool is_primary)
{
  LOG_PREFIX(PGShardMapping::get_or_create_pg_mapping);
  auto find_iter = pg_to_core.find(pgid);
  // 已有位置可以直接用于分派，无需更新负载。
  if (find_iter != pg_to_core.end()) {
    auto core_found = find_iter->second.first;
    assert(core_found != NULL_CORE);
    // 快速路径只核对显式指定的核号，冲突即终止。
    if (core_expected != NULL_CORE && core_expected != core_found) {
      ERROR("the mapping is inconsistent for pg {}: core {}, expected {}",
            pgid, core_found, core_expected);
      ceph_abort_msg("The pg mapping is inconsistent!");
    }
    // 返回表内实际位置，此处不另外比对存储索引。
    return seastar::make_ready_future<std::pair<core_id_t, store_index_t>>(find_iter->second);
  } else {
    DEBUG("calling primary to add mapping for pg {} to the expected core {}",
          pgid, core_expected);
    // 多核同时未命中时，将分配请求汇聚到零号核。
    return container().invoke_on(
        0, [pgid, core_expected, store_index, is_primary, FNAME,
            this](auto &primary_mapping) {
      // 先保留加载方给出的位置，未指定的部分再按拓扑选择。
      auto core_to_update = core_expected;
      auto shard_index_update = store_index;
      // 跨核等待期间可能已有其他请求完成分配，必须复查。
      auto find_iter = primary_mapping.pg_to_core.find(pgid);
      if (find_iter != primary_mapping.pg_to_core.end()) {
        // this pgid was already mapped within primary_mapping, assert that the
        // mapping is consistent and avoid emplacing once again.
        auto core_found = find_iter->second.first;
        auto store_index_found = find_iter->second.second;
        // 显式位置在此路径必须同时给出核号和存储索引。
        if (core_expected != NULL_CORE) {
          assert(store_index != NULL_STORE_INDEX);
          // 任一分量冲突都不能用新位置覆盖现有路由。
          if (core_expected != core_found || store_index != store_index_found) {
            ERROR("the mapping is inconsistent for pg {} (primary): core {}, expected {}",
                  pgid, core_found, core_expected);
            ceph_abort_msg("The pg mapping is inconsistent!");
          }
          // core_expected == core_found
          DEBUG("mapping pg {} to core {} (primary): already mapped and expected shard_index {}",
                pgid, core_to_update, shard_index_update);
        } else { // core_expected == NULL_CORE
          assert(store_index == NULL_STORE_INDEX);
          // 自动分配遇到已有结果时沿用两项位置，跳过重复计数。
          core_to_update = core_found;
          shard_index_update = store_index_found;
          DEBUG("mapping pg {} to core {} (primary): already mapped",
                pgid, core_to_update);
        }
        // proceed to broadcast core_to_update
      } else { // find_iter == primary_mapping.pg_to_core.end()
        // this pgid isn't mapped within primary_mapping,
        // add the mapping and ajust core_to_num_pgs
        // 只有首次建映射才进入选址，候选基础核不能为空。
        ceph_assert_always(primary_mapping.core_to_num_pgs.size() > 0);
        std::map<core_id_t, unsigned>::iterator count_iter;
        std::map<core_id_t, std::map<unsigned, unsigned>>::iterator core_shard_iter;
        std::map<unsigned, unsigned>::iterator shard_iter;
        // 未指定位置的主副本优先均衡各基础核的主副本数。
        if (core_expected == NULL_CORE && is_primary) {
          assert(store_index == NULL_STORE_INDEX);
          const auto &num_pgs = primary_mapping.core_to_num_pgs;
          // 总量作为第二排序键，未找到计数时按零比较。
          auto pgs_on = [&num_pgs](core_id_t core) {
            auto iter = num_pgs.find(core);
            return iter == num_pgs.end() ? 0u : iter->second;
          };
          // 按主副本数、总数依次取最小值，同分保留先遍历的核。
          auto prim_iter = std::min_element(
            primary_mapping.core_to_num_primaries.begin(),
            primary_mapping.core_to_num_primaries.end(),
            [&pgs_on](const auto &left, const auto &right) {
              return std::make_pair(left.second, pgs_on(left.first)) <
                     std::make_pair(right.second, pgs_on(right.first));
            }
          );
          ceph_assert_always(
            prim_iter != primary_mapping.core_to_num_primaries.end());
          // 记录基础核，后面还可能在共享后端的核中二次选择。
          core_to_update = prim_iter->first;
          count_iter = primary_mapping.core_to_num_pgs.find(core_to_update);
        // 其余自动分配只比较 PG 总数。
        } else if (core_expected == NULL_CORE) {
          assert(store_index == NULL_STORE_INDEX);
          count_iter = std::min_element(
            primary_mapping.core_to_num_pgs.begin(),
            primary_mapping.core_to_num_pgs.end(),
            [](const auto &left, const auto &right) {
              return left.second < right.second;
            }
          );
          core_to_update = count_iter->first;
        } else { // core_expected != NULL_CORE
          // 加载时沿用指定的基础核，跳过首轮负载比较。
          count_iter = primary_mapping.core_to_num_pgs.find(core_to_update);
        }
        // 必须能在总量表中找到选出的基础核。
        ceph_assert_always(primary_mapping.core_to_num_pgs.end() != count_iter);
        // 在可能改选执行核之前给基础核记一次总量。
        ++(count_iter->second);

        // 要求分区与反应器一一对应时只使用核内索引零。
        if(crimson::common::get_conf<bool>("seastore_require_partition_count_match_reactor_count")) {
          shard_index_update = 0;
        } else {
          // 执行核更多时，在共享同一后端的核之间再次分配。
          if (seastar::this_smp_shard_count() > store_shard_nums ) {
            auto alien_iter = primary_mapping.core_alien_to_num_pgs.find(core_to_update);
            // 选该组内 PG 最少的执行核。
            auto core_iter = std::min_element(
              alien_iter->second.begin(),
              alien_iter->second.end(),
              [](const auto &left, const auto &right) {
                return left.second < right.second;
              }
            );
            // 先更新组内计数，再以实际执行核替换基础核。
            core_iter->second++;
            core_to_update = core_iter->first;
          }
          // 每核至多对应一个存储分片时无需再挑索引。
          if (seastar::this_smp_shard_count() >= store_shard_nums) {
            shard_index_update = 0; // use the first store shard index on this core
          } else {
            // 存储分片更多时只在已选核的分片表内查找。
            core_shard_iter = primary_mapping.core_shard_to_num_pgs.find(core_to_update);
            ceph_assert_always(core_shard_iter != primary_mapping.core_shard_to_num_pgs.end());
            // 未指定存储索引才按分片负载选取。
            if (shard_index_update == NULL_STORE_INDEX) {
              // find the store shard index with the least number of pgs
              // on this core
              shard_iter = std::min_element(
                core_shard_iter->second.begin(),
                core_shard_iter->second.end(),
                [](const auto &left, const auto &right) {
                  return left.second < right.second;
                }
              );
              // 用最小负载项的键作为核内索引。
              shard_index_update = shard_iter->first; //find the store shard index on this core
            }  else {
              // 已有集合按传入索引定位原存储分片。
              shard_iter = core_shard_iter->second.find(shard_index_update);
            }
            // 自动选择和指定位置都要计入分片负载。
            ++(shard_iter->second);
          }
        }
        // 只有新映射承担主副本时才补记角色。
        if (is_primary) {
          // core_to_update may have been remapped to an alien core above
          // 共享后端的执行核按基础核汇总主副本数量。
          auto prim_iter = primary_mapping.core_to_num_primaries.find(
            primary_mapping.primary_count_core(core_to_update));
          ceph_assert_always(
            prim_iter != primary_mapping.core_to_num_primaries.end());
          // 计数与成员集合一起更新，后续角色变化才可去重。
          ++(prim_iter->second);
          primary_mapping.primary_pgs.insert(pgid);
        }
        // 广播前先写入零号核的表，后到的申请可直接复用。
        [[maybe_unused]] auto [insert_iter, inserted] =
          primary_mapping.pg_to_core.emplace(pgid, std::make_pair(core_to_update, shard_index_update));
        assert(inserted);
        DEBUG("mapping pg {} to core {} (primary): num_pgs {}, store_index {}",
              pgid, core_to_update, count_iter->second, shard_index_update);
      }
      assert(core_to_update != NULL_CORE);
      // 即使复用已有位置也等待本轮广播结束。
      return primary_mapping.container().invoke_on_others(
          [pgid, core_to_update, shard_index_update, FNAME](auto &other_mapping) {
        auto find_iter = other_mapping.pg_to_core.find(pgid);
        // 缺少路由的核只补本地副本，无需重复分配。
        if (find_iter == other_mapping.pg_to_core.end()) {
          DEBUG("mapping pg {} to core {} (others), store_index {}",
                pgid, core_to_update, shard_index_update);
          [[maybe_unused]] auto [insert_iter, inserted] =
            other_mapping.pg_to_core.emplace(pgid, std::make_pair(core_to_update, shard_index_update));
          assert(inserted);
        } else {
          auto core_found = find_iter->second.first;
          auto store_index_found = find_iter->second.second;
          // 重复广播必须与本地位置完全相同，否则终止。
          if (core_found != core_to_update ||store_index_found != shard_index_update) {
            ERROR("the mapping is inconsistent for pg {} (others): core {}, expected {}, store_index {}",
                  pgid, core_found, core_to_update, shard_index_update);
            ceph_abort_msg("The pg mapping is inconsistent!");
          }
          DEBUG("mapping pg {} to core {} (others): already mapped",
                pgid, core_to_update);
        }
      });
    }).then([this, pgid, core_expected, store_index, FNAME] {
      // 回到发起核重新查表，避免跨核传递表内迭代器。
      auto find_iter = pg_to_core.find(pgid);
      // 广播成功却未见本地记录说明各核路由不一致。
      if (find_iter == pg_to_core.end()) {
        ERROR("the mapping is inconsistent for pg {}: core not found, expected {}",
              pgid, core_expected);
        ceph_abort_msg("The pg mapping is inconsistent!");
      }
      auto core_found = find_iter->second.first;
      auto shard_index_found = find_iter->second.second;
      // 多核共享后端时执行核可能被改选，其余拓扑才复核指定位置。
      if (seastar::this_smp_shard_count() <= store_shard_nums) {
        // 只检查调用方明确给出的核号或索引。
        if ((core_expected != NULL_CORE && core_found != core_expected) ||
          (store_index != NULL_STORE_INDEX && shard_index_found != store_index)) {
          ERROR("the mapping is inconsistent for pg {}: core {}, expected {}",
              pgid, core_found, core_expected);
          ceph_abort_msg("The pg mapping is inconsistent!");
        }
      }
      DEBUG("returning pg {} mapping to core {} after broadcasted",
            pgid, core_found);
      // 返回广播后可在发起核直接查到的位置。
      return seastar::make_ready_future<std::pair<core_id_t, store_index_t>>(find_iter->second);
    });
  }
}

// 角色切换只改零号核上的负载，路由无需重新广播。
seastar::future<> PGShardMapping::set_pg_primary(spg_t pgid, bool is_primary)
{
  LOG_PREFIX(PGShardMapping::set_pg_primary);
  // 在维护分配计数的核上处理角色通知。
  return container().invoke_on(
      0, [pgid, is_primary, FNAME](auto &primary_mapping) {
    auto find_iter = primary_mapping.pg_to_core.find(pgid);
    // 映射已消失时忽略通知，不能据此重新创建路由。
    if (find_iter == primary_mapping.pg_to_core.end()) {
      DEBUG("pg {} has no mapping", pgid);
      return;
    }
    // 由当前执行核还原主副本计数所属的基础核。
    auto prim_iter = primary_mapping.core_to_num_primaries.find(
      primary_mapping.primary_count_core(find_iter->second.first));
    ceph_assert_always(
      prim_iter != primary_mapping.core_to_num_primaries.end());
    auto &num_primaries = prim_iter->second;
    // 升为主副本时先尝试加入成员集合。
    if (is_primary) {
      // 只有首次加入才递增，重复通知保持原值。
      if (primary_mapping.primary_pgs.insert(pgid).second) {
        ++num_primaries;
      }
    // 降级时只有实际移除了成员才扣减。
    } else if (primary_mapping.primary_pgs.erase(pgid)) {
      assert(num_primaries > 0);
      --num_primaries;
    }
    DEBUG("pg {} on core {}: primary {}, core's primaries {}",
          pgid, find_iter->second.first, is_primary, num_primaries);
  });
}

// 删除路由时按分配时使用的层次逐项归还负载。
seastar::future<> PGShardMapping::remove_pg_mapping(spg_t pgid) {
  LOG_PREFIX(PGShardMapping::remove_pg_mapping);
  auto find_iter = pg_to_core.find(pgid);
  // 发起核没有此映射属于不一致，不能重复删除。
  if (find_iter == pg_to_core.end()) {
    ERROR("trying to remove non-exist mapping for pg {}", pgid);
    ceph_abort_msg("The pg mapping is inconsistent!");
  }
  DEBUG("calling primary to remove mapping for pg {}", pgid);
  // 先在零号核撤销记账，再让其他核删除副本。
  return container().invoke_on(
      0, [pgid, FNAME](auto &primary_mapping) {
    auto find_iter = primary_mapping.pg_to_core.find(pgid);
    // 零号核也必须仍有映射才能确定应扣减的负载。
    if (find_iter == primary_mapping.pg_to_core.end()) {
      ERROR("trying to remove non-exist mapping for pg {} (primary)", pgid);
      ceph_abort_msg("The pg mapping is inconsistent!");
    }
    assert(find_iter->second.first != NULL_CORE);
    // 保存执行核及核内索引，分别用于撤销两级计数。
    auto mapped_core = find_iter->second.first;
    auto store_index = find_iter->second.second;

    // When smp > store_shard_nums, PGs are mapped to alien cores (e.g. core 3
    // or 4 when store_shard_nums=3 and smp=5).  core_to_num_pgs only tracks
    // the store-backend cores (0 .. store_shard_nums-1), so we must derive the
    // store core from the alien core before decrementing it.
    core_id_t store_core;
    // 多核共用后端时先从执行核还原基础核。
    if (seastar::this_smp_shard_count() > primary_mapping.store_shard_nums) {
      store_core = mapped_core % primary_mapping.store_shard_nums;
      // Also decrement the alien-core load counter that was incremented in
      // get_or_create_pg_mapping.
      auto alien_iter = primary_mapping.core_alien_to_num_pgs.find(store_core);
      // 仅在共享组存在时尝试归还组内负载。
      if (alien_iter != primary_mapping.core_alien_to_num_pgs.end()) {
        auto core_iter = alien_iter->second.find(mapped_core);
        // 找到对应执行核且计数非零才递减。
        if (core_iter != alien_iter->second.end() && core_iter->second > 0) {
          --(core_iter->second);
        }
      }
    } else {
      // 无共享时执行核本身就是总量所属的核。
      store_core = mapped_core;
    }

    // 每个已分配的 PG 必须对应一份正的基础核负载。
    auto count_iter = primary_mapping.core_to_num_pgs.find(store_core);
    assert(count_iter != primary_mapping.core_to_num_pgs.end());
    assert(count_iter->second > 0);
    --(count_iter->second);
    // 仅撤销删除前仍计为主副本的那一份负载。
    if (primary_mapping.primary_pgs.erase(pgid)) {
      auto prim_iter = primary_mapping.core_to_num_primaries.find(
        primary_mapping.primary_count_core(find_iter->second.first));
      ceph_assert_always(
        prim_iter != primary_mapping.core_to_num_primaries.end());
      assert(prim_iter->second > 0);
      --(prim_iter->second);
    }

    // 用原路由中的核内索引查找分片计数。
    auto core_shard_iter = primary_mapping.core_shard_to_num_pgs.find(store_core);
    if (core_shard_iter != primary_mapping.core_shard_to_num_pgs.end()) {
      auto shard_iter = core_shard_iter->second.find(store_index);
      if (shard_iter != core_shard_iter->second.end()) {
        // 只有一核多分片的分配路径增加过这项计数。
        if (seastar::this_smp_shard_count() < primary_mapping.store_shard_nums) {
          assert(shard_iter->second > 0);
          --(shard_iter->second);
        }
      }
    }

    // 所有依赖旧位置的记账完成后才能擦除映射。
    primary_mapping.pg_to_core.erase(find_iter);
    DEBUG("pg {} mapping erased (primary)", pgid);
    // 返回的 future 覆盖其他核删除各自路由副本的过程。
    return primary_mapping.container().invoke_on_others(
      [pgid, FNAME](auto &other_mapping) {
      auto find_iter = other_mapping.pg_to_core.find(pgid);
      // 任一副本缺失都按路由不一致终止。
      if (find_iter == other_mapping.pg_to_core.end()) {
        ERROR("trying to remove non-exist mapping for pg {} (others)", pgid);
        ceph_abort_msg("The pg mapping is inconsistent!");
      }
      assert(find_iter->second.first != NULL_CORE);
      // 远端只删位置，计数已在零号核扣回。
      other_mapping.pg_to_core.erase(find_iter);
      DEBUG("pg {} mapping erased (others)", pgid);
    });
  });
}

// 首个等待者为该标识建立共享状态。
PGMap::PGCreationState::PGCreationState(spg_t pgid) : pgid(pgid) {}
// 表项销毁本身不负责通知创建结果。
PGMap::PGCreationState::~PGCreationState() {}

void PGMap::PGCreationState::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pgid;
  f->dump_bool("creating", creating);
}

// 让请求取得已有实例或订阅同一轮发布结果。
PGMap::wait_for_pg_ret
PGMap::wait_for_pg(PGCreationBlockingEvent::TriggerI&& trigger, spg_t pgid)
{
  // 已发布时同时返回就绪引用和无需创建的标志。
  if (auto pg = get_pg(pgid)) {
    return make_pair(
      wait_for_pg_fut(wait_for_pg_ertr::ready_future_marker{}, pg),
      true);
  } else {
    // 重复插入会取得原等待项，不替换已有承诺。
    auto &state = pgs_creating.emplace(pgid, pgid).first->second;
    // 返回共享等待和当前创建标志，单纯等待不会抢占创建资格。
    return make_pair(
      wait_for_pg_fut(
	trigger.maybe_record_blocking(state.promise.get_shared_future(), state)
      ), state.creating);
  }
}

// 只撤销表持有的引用，其他在途引用仍可存活。
void PGMap::remove_pg(spg_t pgid) {
  // 要求恰好移除一个实例，避免静默重复删除。
  ceph_assert(pgs.erase(pgid) == 1);
}

// 非阻塞查询不会建立等待项。
Ref<PG> PGMap::get_pg(spg_t pgid)
{
  // 命中时复制强引用，调用方可在异步工作期间持有它。
  if (auto pg = pgs.find(pgid); pg != pgs.end()) {
    return pg->second;
  } else {
    // 缺失时由调用方决定等待还是丢弃请求。
    return nullptr;
  }
}

// 将先前登记的等待项转为正在创建。
void PGMap::set_creating(spg_t pgid)
{
  LOG_PREFIX(PGMap::set_creating);
  DEBUG("Creating {}", pgid);
  // 实例尚未发布且等待项必须已由查询路径建立。
  ceph_assert(pgs.count(pgid) == 0);
  auto pg = pgs_creating.find(pgid);
  ceph_assert(pg != pgs_creating.end());
  // 防止两个创建方同时接手同一个 PG。
  ceph_assert(pg->second.creating == false);
  pg->second.creating = true;
}

// 新建完成时先发布实例，再结束创建等待。
void PGMap::pg_created(spg_t pgid, Ref<PG> pg)
{
  LOG_PREFIX(PGMap::pg_created);
  DEBUG("Created {}", pgid);
  // 拒绝覆盖已发布的同名实例。
  ceph_assert(!pgs.count(pgid));
  pgs.emplace(pgid, pg);

  // 创建路径必须能找到此前登记的等待项。
  auto creating_iter = pgs_creating.find(pgid);
  ceph_assert(creating_iter != pgs_creating.end());
  // 移出承诺后才能删掉表项并继续通知原等待者。
  auto promise = std::move(creating_iter->second.promise);
  pgs_creating.erase(creating_iter);
  // 此时被唤醒的请求重新查表也能找到同一实例。
  promise.set_value(pg);
}

// 磁盘加载完成时也要服务先于加载到达的请求。
void PGMap::pg_loaded(spg_t pgid, Ref<PG> pg)
{
  // 加载结果只能发布一次。
  ceph_assert(!pgs.count(pgid));
  pgs.emplace(pgid, pg);
  // An op may have called wait_for_pg() before this PG finished loading
  // from local store, parking on pgs_creating[pgid].promise. Wake any
  // such waiters now -- pg_created() does the same on the create path,
  // but the load path was missing the symmetric notification.
  // 无人提前等待时不需要临时创建承诺。
  if (auto creating_iter = pgs_creating.find(pgid);
      creating_iter != pgs_creating.end()) {
    // 保留旧承诺并撤下等待项，再交付已加载的引用。
    auto promise = std::move(creating_iter->second.promise);
    pgs_creating.erase(creating_iter);
    promise.set_value(pg);
  }
}

// 创建条件失效时结束本轮等待，允许后来的请求重新登记。
void PGMap::pg_creation_canceled(spg_t pgid)
{
  LOG_PREFIX(PGMap::pg_creation_canceled);
  DEBUG("{}", pgid);
  // 已经发布的实例不能再按创建取消处理。
  ceph_assert(!pgs.count(pgid));

  auto creating_iter = pgs_creating.find(pgid);
  // 取消必须对应一轮尚未结束的等待。
  ceph_assert(creating_iter != pgs_creating.end());
  // 先移除旧状态，后续重试不会复用已失败的承诺。
  auto promise = std::move(creating_iter->second.promise);
  pgs_creating.erase(creating_iter);
  // 用可识别的取消错误唤醒等待者，由请求分派层决定丢弃。
  promise.set_exception(
    crimson::ct_error::ecanceled::exception_ptr()
  );
}

// 在此释放本核表持有的 PG 引用。
PGMap::~PGMap() {}

}
