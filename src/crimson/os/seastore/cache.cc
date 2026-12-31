// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/cache.h"

#include <cstdint>
#include <sstream>
#include <string_view>

#include <seastar/core/metrics.hh>

#include "crimson/os/seastore/logging.h"
#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/async_cleaner.h"

// included for get_extent_by_type
#include "crimson/os/seastore/collection_manager/collection_flat_node.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h"
#include "crimson/os/seastore/object_data_handler.h"
#include "crimson/os/seastore/collection_manager/collection_flat_node.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_manager/seastore.h"
#include "crimson/os/seastore/backref/backref_tree_node.h"
#include "crimson/os/seastore/omap_manager/log/log_node.h"
#include "test/crimson/seastore/test_block.h"

using std::string_view;

SET_SUBSYS(seastore_cache);

namespace crimson::os::seastore {

// 为单个分片绑定放置管理器，缓存与事务管理器共用同一套设备映射。
Cache::Cache(
  ExtentPlacementManager &epm,
  store_index_t store_index)
  : epm(epm),
    // 覆写阈值大于零时，读路径须考虑随机块设备上的原地增量更新。
    delta_based_overwrite_enabled(
      crimson::common::get_conf<Option::size_t>(
        "seastore_data_delta_based_overwrite") > 0),
    // 独立开关决定是否连普通元数据的每次增量也计算整块校验值。
    delta_crc_check(
      crimson::common::get_conf<bool>("seastore_delta_crc_check")),
    force_backref(crimson::common::get_conf<bool>(
        "seastore_lbc_test_stress")),
    // 逻辑地址索引直接借用成员桶数组，桶的寿命必须覆盖索引。
    laddr_index(laddr_extent_index_t::bucket_traits(
        laddr_index_buckets, LADDR_INDEX_BUCKETS)),
    // 用分片的驻留容量配置创建干净区间的缓存管理器。
    pinboard(create_extent_pinboard(
      crimson::common::get_conf<Option::size_t>(
       "seastore_cachepin_size_pershard"),
      &epm))
{
  register_metrics(store_index);
  // 先把设备号对应的段信息提供者置空，组装后端时再注入。
  segment_providers_by_device_id.resize(DEVICE_ID_MAX, nullptr);
}

// 销毁时启动索引应已清空，残留挂钩说明仍有区间没有脱离索引。
Cache::~Cache()
{
  LOG_PREFIX(Cache::~Cache);
  for (auto &i: extents_index) {
    ERROR("extent is still alive -- {}", i);
  }
  ceph_assert(extents_index.empty());
}

// 按原映射类型构造退役占位对象，选中的分支在登记退役前同步调用初始化函数。
CachedExtentRef Cache::retire_absent_extent_addr_by_type(
  Transaction &t,
  laddr_t laddr,
  paddr_t addr,
  extent_len_t length,
  extent_types_t type,
  extent_init_func_t &&extent_init_func)
{
  // 逻辑节点和数据块各自保留具体类型，退役本身无需读回旧内容。
  switch (type) {
  case extent_types_t::ROOT_META:
    return retire_absent_extent_addr<RootMetaBlock>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::ONODE_BLOCK_STAGED:
    return retire_absent_extent_addr<onode::SeastoreNodeExtent>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::OMAP_INNER:
    return retire_absent_extent_addr<omap_manager::OMapInnerNode>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::OMAP_LEAF:
    return retire_absent_extent_addr<omap_manager::OMapLeafNode>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::COLL_BLOCK:
    return retire_absent_extent_addr<collection_manager::FlatCollectionNode>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    return retire_absent_extent_addr<TestBlockPhysical>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::LOG_NODE:
    return retire_absent_extent_addr<log_manager::LogNode>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::OBJECT_DATA_BLOCK:
    return retire_absent_extent_addr<ObjectDataBlock>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::TEST_BLOCK:
    return retire_absent_extent_addr<TestBlock>(
      t, laddr, addr, length, std::move(extent_init_func));
  // 缺失类型无法确定如何构造区间，不能把它当成普通缓存未命中。
  case extent_types_t::NONE: {
    ceph_assert(0 == "NONE is an invalid extent type");
    return CachedExtentRef();
  }
  default:
    ceph_assert(0 == "impossible");
    return CachedExtentRef();
  }
}

void Cache::dump_contents()
{
  LOG_PREFIX(Cache::dump_contents);
  DEBUG("enter");
  for (auto &&i: extents_index) {
    DEBUG("live {}", i);
  }
  DEBUG("exit");
}

void Cache::register_metrics(store_index_t store_index)
{
  LOG_PREFIX(Cache::register_metrics);
  DEBUG("");

  stats = {};
  last_dirty_io = {};
  last_dirty_io_by_src_ext = {};
  last_trim_rewrites = {};
  last_reclaim_rewrites = {};
  last_promote_rewrites = {};;
  last_demote_rewrites = {};
  last_access = {};
  last_cache_absent_by_src = {};
  last_access_by_src_ext = {};

  namespace sm = seastar::metrics;
  using src_t = Transaction::src_t;

  std::map<src_t, std::vector<sm::label_instance>> labels_by_src {
    {src_t::MUTATE, {sm::label_instance("src", "MUTATE")}},
    {src_t::READ, {sm::label_instance("src", "READ")}},
    {src_t::TRIM_DIRTY, {sm::label_instance("src", "TRIM_DIRTY")}},
    {src_t::TRIM_ALLOC, {sm::label_instance("src", "TRIM_ALLOC")}},
    {src_t::CLEANER_MAIN, {sm::label_instance("src", "CLEANER_MAIN")}},
    {src_t::CLEANER_COLD, {sm::label_instance("src", "CLEANER_COLD")}},
    {src_t::PROMOTE, {sm::label_instance("src", "PROMOTE")}},
    {src_t::DEMOTE, {sm::label_instance("src", "DEMOTE")}},
  };
  assert(labels_by_src.size() == (std::size_t)src_t::MAX);

  std::map<extent_types_t, std::vector<sm::label_instance>> labels_by_ext {
    {extent_types_t::ROOT,                {sm::label_instance("ext", "ROOT")}},
    {extent_types_t::LADDR_INTERNAL,      {sm::label_instance("ext", "LADDR_INTERNAL")}},
    {extent_types_t::LADDR_LEAF,          {sm::label_instance("ext", "LADDR_LEAF")}},
    {extent_types_t::DINK_LADDR_LEAF,     {sm::label_instance("ext", "DINK_LADDR_LEAF")}},
    {extent_types_t::ROOT_META,           {sm::label_instance("ext", "ROOT_META")}},
    {extent_types_t::OMAP_INNER,          {sm::label_instance("ext", "OMAP_INNER")}},
    {extent_types_t::OMAP_LEAF,           {sm::label_instance("ext", "OMAP_LEAF")}},
    {extent_types_t::ONODE_BLOCK_STAGED,  {sm::label_instance("ext", "ONODE_BLOCK_STAGED")}},
    {extent_types_t::COLL_BLOCK,          {sm::label_instance("ext", "COLL_BLOCK")}},
    {extent_types_t::OBJECT_DATA_BLOCK,   {sm::label_instance("ext", "OBJECT_DATA_BLOCK")}},
    {extent_types_t::ALLOC_INFO,      	  {sm::label_instance("ext", "ALLOC_INFO")}},
    {extent_types_t::JOURNAL_TAIL,        {sm::label_instance("ext", "JOURNAL_TAIL")}},
    {extent_types_t::TEST_BLOCK,          {sm::label_instance("ext", "TEST_BLOCK")}},
    {extent_types_t::TEST_BLOCK_PHYSICAL, {sm::label_instance("ext", "TEST_BLOCK_PHYSICAL")}},
    {extent_types_t::BACKREF_INTERNAL,    {sm::label_instance("ext", "BACKREF_INTERNAL")}},
    {extent_types_t::BACKREF_LEAF,        {sm::label_instance("ext", "BACKREF_LEAF")}},
    {extent_types_t::LOG_NODE,            {sm::label_instance("ext", "LOG_NODE")}}
  };
  assert(labels_by_ext.size() == (std::size_t)extent_types_t::NONE);
  for (auto& [src, src_label] : labels_by_src) {
    src_label.push_back(sm::label_instance("shard_store_index", std::to_string(store_index)));
  }
  for (auto& [ext, ext_label] : labels_by_ext) {
    ext_label.push_back(sm::label_instance("shard_store_index", std::to_string(store_index)));
  }
  /*
   * trans_created
   */
  for (auto& [src, src_label] : labels_by_src) {
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "trans_created",
          get_by_src(stats.trans_created_by_src, src),
          sm::description("total number of transaction created"),
          {src_label}
        ),
      }
    );
  }

  /*
   * laddr_lookups: logical extents read by laddr
   * laddr_index_hits: of those, found in the laddr index without an LBA walk
   * omap_root_txn_hits: omap roots found in the transaction's root table,
   *   with no read by laddr
   */
  for (auto& [src, src_label] : labels_by_src) {
    auto& lookups_by_ext = get_by_src(stats.laddr_lookups_by_src_ext, src);
    auto& hits_by_ext = get_by_src(stats.laddr_index_hits_by_src_ext, src);
    for (auto& [ext, ext_label] : labels_by_ext) {
      if (!is_logical_type(ext)) {
        continue;
      }
      std::vector<sm::label_instance> merged_labels = src_label;
      merged_labels.insert(merged_labels.end(), ext_label.begin(), ext_label.end());
      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "laddr_lookups",
            get_by_ext(lookups_by_ext, ext),
            sm::description("total number of logical extents read by laddr, "
                            "including retried attempts"),
            merged_labels
          ),
          sm::make_counter(
            "laddr_index_hits",
            get_by_ext(hits_by_ext, ext),
            sm::description("total number of laddr lookups served by the "
                            "laddr index without an lba walk"),
            merged_labels
          ),
        }
      );
      if (ext == extent_types_t::OMAP_INNER ||
          ext == extent_types_t::OMAP_LEAF) {
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "omap_root_txn_hits",
              get_by_ext(
                get_by_src(stats.omap_root_txn_hits_by_src_ext, src), ext),
              sm::description("total number of omap tree root reads served "
                              "by the transaction's root table, not counted "
                              "in laddr_lookups"),
              merged_labels
            ),
          }
        );
      }
    }
  }

  /*
   * cache_query: cache_access and cache_hit
   */
  metrics.add_group(
    "cache",
    {
      sm::make_counter(
        "cache_access",
        [this] {
          return stats.access.get_cache_access();
        },
        sm::description("total number of cache accesses"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "cache_hit",
        [this] {
          return stats.access.get_cache_hit();
        },
        sm::description("total number of cache hits"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "refresh_parent_total",
        cursor_stats.num_refresh_parent_total,
        sm::description("total number of refreshed cursors"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "refresh_invalid_parent",
        cursor_stats.num_refresh_invalid_parent,
        sm::description("total number of refreshed cursors with invalid parents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "refresh_unviewable_parent",
        cursor_stats.num_refresh_unviewable_parent,
        sm::description("total number of refreshed cursors with unviewable parents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "refresh_modified_viewable_parent",
        cursor_stats.num_refresh_modified_viewable_parent,
        sm::description("total number of refreshed cursors with viewable but modified parents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );

  metrics.add_group("cache", {
    sm::make_counter(
      "write_hit_hot",
      stats.write_hit_hot,
      sm::description("the number of the lbc hits of data writes"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "write_hit_cold",
      stats.write_hit_cold,
      sm::description("the number of the lbc misses of data writes"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "read_hit_hot",
      stats.read_hit_hot,
      sm::description("the number of the lbc hits of data reads"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "read_hit_cold",
      stats.read_hit_cold,
      sm::description("the number of the lbc misses of data reads"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
  #ifdef CRIMSON_DETAILED_SAMPLING
    sm::make_counter(
      "remap_bptr_copy",
      stats.remap_bptr_copy,
      sm::description("remap leftover buffer deep-copied to page-aligned ptr"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "remap_bptr_skip",
      stats.remap_bptr_skip,
      sm::description("remap leftover buffer already page-aligned, copy skipped"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "exist_mutate_bptr_copy",
      stats.exist_mutate_bptr_copy,
      sm::description("EXIST_CLEAN mutate buffer deep-copied to page-aligned ptr"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "exist_mutate_bptr_skip",
      stats.exist_mutate_bptr_skip,
      sm::description("EXIST_CLEAN mutate buffer already unique+aligned, copy skipped"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
  #endif
  });

  {
    /*
     * efforts discarded/committed
     */
    auto effort_label = sm::label("effort");

    // invalidated efforts
    using namespace std::literals::string_view_literals;
    const string_view invalidated_effort_names[] = {
      "READ"sv,
      "MUTATE"sv,
      "RETIRE"sv,
      "FRESH"sv,
      "FRESH_OOL_WRITTEN"sv,
    };
    for (auto& [src, src_label] : labels_by_src) {
      auto& efforts = get_by_src(stats.invalidated_efforts_by_src, src);
      for (auto& [ext, ext_label] : labels_by_ext) {
        auto& counter = get_by_ext(efforts.num_trans_invalidated, ext);
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.insert(merged_labels.end(), ext_label.begin(), ext_label.end());
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "trans_invalidated_by_extent",
              counter,
              sm::description("total number of transactions invalidated by extents"),
              merged_labels
            ),
          }
        );
      }

      if (src == src_t::READ) {
        // read transaction won't have non-read efforts
        auto read_effort_label = effort_label("READ");
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.push_back(read_effort_label);
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "invalidated_extents",
              efforts.read.num,
              sm::description("extents of invalidated transactions"),
              merged_labels
            ),
            sm::make_counter(
              "invalidated_extent_bytes",
              efforts.read.bytes,
              sm::description("extent bytes of invalidated transactions"),
              merged_labels
            ),
          }
        );
        continue;
      }

      // non READ invalidated efforts
      for (auto& effort_name : invalidated_effort_names) {
        auto& effort = [&effort_name, &efforts]() -> io_stat_t& {
          if (effort_name == "READ") {
            return efforts.read;
          } else if (effort_name == "MUTATE") {
            return efforts.mutate;
          } else if (effort_name == "RETIRE") {
            return efforts.retire;
          } else if (effort_name == "FRESH") {
            return efforts.fresh;
          } else {
            assert(effort_name == "FRESH_OOL_WRITTEN");
            return efforts.fresh_ool_written;
          }
        }();
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.push_back(effort_label(effort_name));
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "invalidated_extents",
              effort.num,
              sm::description("extents of invalidated transactions"),
              merged_labels
            ),
            sm::make_counter(
              "invalidated_extent_bytes",
              effort.bytes,
              sm::description("extent bytes of invalidated transactions"),
              merged_labels
            ),
          }
        );
      } // effort_name

      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "trans_invalidated",
            efforts.total_trans_invalidated,
            sm::description("total number of transactions invalidated"),
            {src_label}
          ),
          sm::make_counter(
            "invalidated_delta_bytes",
            efforts.mutate_delta_bytes,
            sm::description("delta bytes of invalidated transactions"),
            {src_label}
          ),
          sm::make_counter(
            "invalidated_ool_records",
            efforts.num_ool_records,
            sm::description("number of ool-records from invalidated transactions"),
            {src_label}
          ),
          sm::make_counter(
            "invalidated_ool_record_bytes",
            efforts.ool_record_bytes,
            sm::description("bytes of ool-record from invalidated transactions"),
            {src_label}
          ),
        }
      );
    } // src

    // committed efforts
    const string_view committed_effort_names[] = {
      "READ"sv,
      "MUTATE"sv,
      "RETIRE"sv,
      "FRESH_INVALID"sv,
      "FRESH_INLINE"sv,
      "FRESH_OOL"sv,
    };
    for (auto& [src, src_label] : labels_by_src) {
      if (src == src_t::READ) {
        // READ transaction won't commit
        continue;
      }
      auto& efforts = get_by_src(stats.committed_efforts_by_src, src);
      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "trans_committed",
            efforts.num_trans,
            sm::description("total number of transaction committed"),
            {src_label}
          ),
          sm::make_counter(
            "committed_ool_records",
            efforts.num_ool_records,
            sm::description("number of ool-records from committed transactions"),
            {src_label}
          ),
          sm::make_counter(
            "committed_ool_record_metadata_bytes",
            efforts.ool_record_metadata_bytes,
            sm::description("bytes of ool-record metadata from committed transactions"),
            {src_label}
          ),
          sm::make_counter(
            "committed_ool_record_data_bytes",
            efforts.ool_record_data_bytes,
            sm::description("bytes of ool-record data from committed transactions"),
            {src_label}
          ),
          sm::make_counter(
            "committed_inline_record_metadata_bytes",
            efforts.inline_record_metadata_bytes,
            sm::description("bytes of inline-record metadata from committed transactions"
                            "(excludes delta buffer)"),
            {src_label}
          ),
        }
      );
      for (auto& effort_name : committed_effort_names) {
        auto& effort_by_ext = [&efforts, &effort_name]()
            -> counter_by_extent_t<io_stat_t>& {
          if (effort_name == "READ") {
            return efforts.read_by_ext;
          } else if (effort_name == "MUTATE") {
            return efforts.mutate_by_ext;
          } else if (effort_name == "RETIRE") {
            return efforts.retire_by_ext;
          } else if (effort_name == "FRESH_INVALID") {
            return efforts.fresh_invalid_by_ext;
          } else if (effort_name == "FRESH_INLINE") {
            return efforts.fresh_inline_by_ext;
          } else {
            assert(effort_name == "FRESH_OOL");
            return efforts.fresh_ool_by_ext;
          }
        }();
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.push_back(effort_label(effort_name));
        for (auto& [ext, ext_label] : labels_by_ext) {
          merged_labels.insert(merged_labels.end(), ext_label.begin(), ext_label.end());
          auto& effort = get_by_ext(effort_by_ext, ext);
          metrics.add_group(
            "cache",
            {
              sm::make_counter(
                "committed_extents",
                effort.num,
                sm::description("extents of committed transactions"),
                merged_labels
              ),
              sm::make_counter(
                "committed_extent_bytes",
                effort.bytes,
                sm::description("extent bytes of committed transactions"),
                merged_labels
              ),
            }
          );
        } // ext
      } // effort_name

      auto& delta_by_ext = efforts.delta_bytes_by_ext;
      for (auto& [ext, ext_label] : labels_by_ext) {
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.insert(merged_labels.end(), ext_label.begin(), ext_label.end());
        auto& value = get_by_ext(delta_by_ext, ext);
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "committed_delta_bytes",
              value,
              sm::description("delta bytes of committed transactions"),
              merged_labels
            ),
          }
        );
      } // ext
    } // src

    // successful read efforts
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "trans_read_successful",
          stats.success_read_efforts.num_trans,
          sm::description("total number of successful read transactions"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
        sm::make_counter(
          "trans_read_large",
          stats.large_read_trans,
          sm::description("read transactions that tracked more than 1024 "
                          "extents; the tracking is unbounded"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
        sm::make_counter(
          "successful_read_extents",
          stats.success_read_efforts.read.num,
          sm::description("extents of successful read transactions"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
        sm::make_counter(
          "successful_read_extent_bytes",
          stats.success_read_efforts.read.bytes,
          sm::description("extent bytes of successful read transactions"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
      }
    );
  }

  /**
   * Cached extents
   *
   * Dirty extents
   */
  metrics.add_group(
    "cache",
    {
      sm::make_counter(
        "cached_extents",
        [this] {
          return extents_index.size();
        },
        sm::description("total number of cached extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "cached_extent_bytes",
        [this] {
          return extents_index.get_bytes();
        },
        sm::description("total bytes of cached extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "dirty_extents",
        [this] {
          return dirty.size();
        },
        sm::description("total number of dirty extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "dirty_extent_bytes",
        stats.dirty_bytes,
        sm::description("total bytes of dirty extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );

  pinboard->register_metrics(store_index);

  /**
   * tree stats
   */
  auto tree_label = sm::label("tree");
  auto onode_label = tree_label("ONODE");
  auto omap_label = tree_label("OMAP");
  auto lba_label = tree_label("LBA");
  auto backref_label = tree_label("BACKREF");
  auto register_tree_metrics = [&labels_by_src, &onode_label, &omap_label, store_index, this](
      const sm::label_instance& tree_label,
      uint64_t& tree_depth,
      int64_t& tree_extents_num,
      counter_by_src_t<tree_efforts_t>& committed_tree_efforts,
      counter_by_src_t<tree_efforts_t>& invalidated_tree_efforts) {
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "tree_depth",
          tree_depth,
          sm::description("the depth of tree"),
          {tree_label, sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
	sm::make_counter(
	  "tree_extents_num",
	  tree_extents_num,
	  sm::description("num of extents of the tree"),
	  {tree_label, sm::label_instance("shard_store_index", std::to_string(store_index))}
	)
      }
    );
    for (auto& [src, src_label] : labels_by_src) {
      if (src == src_t::READ) {
        // READ transaction won't contain any tree inserts and erases
        continue;
      }
      if (is_background_transaction(src) &&
          (tree_label == onode_label ||
           tree_label == omap_label)) {
        // CLEANER transaction won't contain any onode/omap tree operations
        continue;
      }
      auto& committed_efforts = get_by_src(committed_tree_efforts, src);
      auto& invalidated_efforts = get_by_src(invalidated_tree_efforts, src);
      std::vector<sm::label_instance> merged_labels = {tree_label}; // Copy src_label
      merged_labels.insert(merged_labels.end(), src_label.begin(), src_label.end());
      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "tree_inserts_committed",
            committed_efforts.num_inserts,
            sm::description("total number of committed insert operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_erases_committed",
            committed_efforts.num_erases,
            sm::description("total number of committed erase operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_updates_committed",
            committed_efforts.num_updates,
            sm::description("total number of committed update operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_inserts_invalidated",
            invalidated_efforts.num_inserts,
            sm::description("total number of invalidated insert operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_erases_invalidated",
            invalidated_efforts.num_erases,
            sm::description("total number of invalidated erase operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_updates_invalidated",
            invalidated_efforts.num_updates,
            sm::description("total number of invalidated update operations"),
            merged_labels
          ),
        }
      );
    }
  };
  register_tree_metrics(
      onode_label,
      stats.onode_tree_depth,
      stats.onode_tree_extents_num,
      stats.committed_onode_tree_efforts,
      stats.invalidated_onode_tree_efforts);
  register_tree_metrics(
      omap_label,
      stats.omap_tree_depth,
      stats.omap_tree_extents_num,
      stats.committed_omap_tree_efforts,
      stats.invalidated_omap_tree_efforts);
  register_tree_metrics(
      lba_label,
      stats.lba_tree_depth,
      stats.lba_tree_extents_num,
      stats.committed_lba_tree_efforts,
      stats.invalidated_lba_tree_efforts);
  register_tree_metrics(
      backref_label,
      stats.backref_tree_depth,
      stats.backref_tree_extents_num,
      stats.committed_backref_tree_efforts,
      stats.invalidated_backref_tree_efforts);

  /**
   * conflict combinations
   */
  auto srcs_label = sm::label("srcs");
  auto num_srcs = static_cast<std::size_t>(Transaction::src_t::MAX);
  std::size_t srcs_index = 0;
  for (uint8_t src2_int = 0; src2_int < num_srcs; ++src2_int) {
    auto src2 = static_cast<Transaction::src_t>(src2_int);
    for (uint8_t src1_int = src2_int; src1_int < num_srcs; ++src1_int) {
      ++srcs_index;
      auto src1 = static_cast<Transaction::src_t>(src1_int);
      // impossible combinations
      // should be consistent with checks in account_conflict()
      if ((src1 == Transaction::src_t::READ &&
           src2 == Transaction::src_t::READ) ||
          (src1 == Transaction::src_t::TRIM_DIRTY &&
           src2 == Transaction::src_t::TRIM_DIRTY) ||
          (src1 == Transaction::src_t::CLEANER_MAIN &&
           src2 == Transaction::src_t::CLEANER_MAIN) ||
          (src1 == Transaction::src_t::CLEANER_COLD &&
           src2 == Transaction::src_t::CLEANER_COLD) ||
          (src1 == Transaction::src_t::PROMOTE &&
           src2 == Transaction::src_t::PROMOTE) ||
          (src1 == Transaction::src_t::DEMOTE &&
           src2 == Transaction::src_t::DEMOTE) ||
          (src1 == Transaction::src_t::TRIM_ALLOC &&
           src2 == Transaction::src_t::TRIM_ALLOC)) {
        continue;
      }
      std::ostringstream oss;
      oss << src1 << "," << src2;
      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "trans_srcs_invalidated",
            stats.trans_conflicts_by_srcs[srcs_index - 1],
            sm::description("total number conflicted transactions by src pair"),
            {srcs_label(oss.str()),
             sm::label_instance("shard_store_index", std::to_string(store_index))}
          ),
        }
      );
    }
  }
  assert(srcs_index == NUM_SRC_COMB);
  srcs_index = 0;
  for (uint8_t src_int = 0; src_int < num_srcs; ++src_int) {
    ++srcs_index;
    auto src = static_cast<Transaction::src_t>(src_int);
    std::ostringstream oss;
    oss << "UNKNOWN," << src;
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "trans_srcs_invalidated",
          stats.trans_conflicts_by_unknown[srcs_index - 1],
          sm::description("total number conflicted transactions by src pair"),
          {srcs_label(oss.str()),
           sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
      }
    );
  }

  /**
   * rewrite version
   */
  metrics.add_group(
    "cache",
    {
      sm::make_counter(
        "version_count_dirty",
        [this] {
          return stats.trim_rewrites.get_num_rewrites();
        },
        sm::description("total number of rewrite-dirty extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_sum_dirty",
        stats.trim_rewrites.dirty_version,
        sm::description("sum of the version from rewrite-dirty extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_count_reclaim",
        [this] {
          return stats.reclaim_rewrites.get_num_rewrites();
        },
        sm::description("total number of rewrite-reclaim extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_sum_reclaim",
        stats.reclaim_rewrites.dirty_version,
        sm::description("sum of the version from rewrite-reclaim extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_count_promote",
        [this] {
          return stats.promote_rewrites.get_num_rewrites();
        },
        sm::description("total number of rewrite-promote extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_sum_promote",
        stats.promote_rewrites.dirty_version,
        sm::description("sum of the version from rewrite-promote extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_count_demote",
        [this] {
          return stats.demote_rewrites.get_num_rewrites();
        },
        sm::description("total number of rewrite-demote extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_sum_demote",
        stats.demote_rewrites.dirty_version,
        sm::description("sum of the version from rewrite-demote extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );
}

// 仅在启动阶段维护物理地址索引，便于重放找到先前增量生成的版本。
void Cache::add_extent(CachedExtentRef ref)
{
  assert(ref->is_valid());
  // 已进入共享缓存的区间不应再携带本次放置的提示和重写代次。
  assert(ref->user_hint == PLACEMENT_HINT_NULL);
  assert(ref->rewrite_generation == NULL_GENERATION);
  assert(ref->get_paddr().is_absolute() ||
         ref->get_paddr().is_root());
  // 挂载完成后由树链接和事务视图定位区间，不再往这个索引插入。
  if (booting) {
    extents_index.insert(*ref);
  }
}

// 重放首次修改时把干净区间转交脏链表持有。
void Cache::mark_dirty(CachedExtentRef ref)
{
  assert(ref->get_paddr().is_absolute());
  // 已脏说明前面的增量已经排好位置，重复入队会改变最早依赖顺序。
  if (ref->is_stable_dirty()) {
    assert(ref->is_linked_to_list());
    return;
  }

  // 先退出干净缓存，避免淘汰策略释放仍依赖日志的版本。
  pinboard->remove(*ref);
  ref->state = CachedExtent::extent_state_t::DIRTY;
  // 重放没有发起写入的事务来源，跳过按来源统计的流入量。
  add_to_dirty(ref, nullptr);
}

// 把完整脏区间挂到队尾，链表显式持有一份引用直到移除。
void Cache::add_to_dirty(
    CachedExtentRef ref,
    const Transaction::src_t* p_src)
{
  assert(ref->is_stable_dirty());
  assert(!ref->is_linked_to_list());
  // 缺少修改时间或只加载了部分内容的区间不能作为完整重写来源。
  ceph_assert(ref->get_modify_time() != NULL_TIME);
  assert(ref->is_fully_loaded());
  assert(ref->get_paddr().is_absolute() ||
         ref->get_paddr().is_root());

  // 侵入式链表只链接对象，必须另外增加引用计数。
  intrusive_ptr_add_ref(&*ref);
  dirty.push_back(*ref);

  // 按区间全长计算占用字节，日志里可能只记录很短的增量。
  auto extent_length = ref->get_length();
  stats.dirty_bytes += extent_length;
  get_by_ext(
    stats.dirty_sizes_by_ext,
    ref->get_type()
  ).account_in(extent_length);
  // 只有带来源的非根写入才计入脏数据流量。
  if (p_src != nullptr) {
    assert(!is_root_type(ref->get_type()));
    stats.dirty_io.in_sizes.account_in(extent_length);
    get_by_ext(
      get_by_src(stats.dirty_io_by_src_ext, *p_src),
      ref->get_type()
    ).in_sizes.account_in(extent_length);
  }
}

// 从脏链表撤下区间，扣除驻留量并释放入队时取得的引用。
void Cache::remove_from_dirty(
    CachedExtentRef ref,
    const Transaction::src_t* p_src)
{
  assert(ref->is_stable_dirty());
  ceph_assert(ref->is_linked_to_list());
  assert(ref->is_fully_loaded());
  assert(ref->get_paddr().is_absolute() ||
         ref->get_paddr().is_root());

  // 按入队时的完整长度抵扣，不能按最后一次修改的长度扣减。
  auto extent_length = ref->get_length();
  stats.dirty_bytes -= extent_length;
  get_by_ext(
    stats.dirty_sizes_by_ext,
    ref->get_type()
  ).account_out(extent_length);
  // 有事务来源时一并记录出队版本数，反映整块写回前积累的修改。
  if (p_src != nullptr) {
    assert(!is_root_type(ref->get_type()));
    stats.dirty_io.out_sizes.account_in(extent_length);
    stats.dirty_io.out_versions += ref->get_version();
    auto& dirty_stats = get_by_ext(
      get_by_src(stats.dirty_io_by_src_ext, *p_src),
      ref->get_type());
    dirty_stats.out_sizes.account_in(extent_length);
    dirty_stats.out_versions += ref->get_version();
  }

  // 先摘下侵入式挂钩，再放弃链表对对象的所有权。
  dirty.erase(dirty.s_iterator_to(*ref));
  intrusive_ptr_release(&*ref);
}

// 用新脏版本原位替换旧版本，保留日志裁剪所依赖的排序。
void Cache::replace_dirty(
    CachedExtentRef next,
    CachedExtentRef prev,
    const Transaction::src_t& src)
{
  assert(prev->is_stable_dirty());
  ceph_assert(prev->is_linked_to_list());
  assert(prev->is_fully_loaded());

  // 接替者必须已完整且尚未挂链，才能复用原位置。
  assert(next->is_stable_dirty());
  assert(!next->is_linked_to_list());
  ceph_assert(next->get_modify_time() != NULL_TIME);
  assert(next->is_fully_loaded());

  // 最早增量、长度和类型不变，替换不增减脏字节。
  assert(prev->get_dirty_from() == next->get_dirty_from());
  assert(prev->get_length() == next->get_length());
  assert(!is_root_type(next->get_type()));
  assert(prev->get_type() == next->get_type());

  stats.dirty_io.num_replace += 1;
  get_by_ext(
    get_by_src(stats.dirty_io_by_src_ext, src),
    next->get_type()).num_replace += 1;

  // 在旧位置前插入再删除旧项，避免把早期日志依赖挪到队尾。
  auto prev_it = dirty.iterator_to(*prev);
  dirty.insert(prev_it, *next);
  dirty.erase(prev_it);
  // 两个参数仍持有对象，此处只转移链表的引用。
  intrusive_ptr_release(&*prev);
  intrusive_ptr_add_ref(&*next);
}

// 关闭缓存时逐个释放脏引用，此处不发起写回。
void Cache::clear_dirty()
{
  for (auto i = dirty.begin(); i != dirty.end(); ) {
    // 保存当前对象地址，以便推进迭代器后释放原对象。
    auto ptr = &*i;
    assert(ptr->is_stable_dirty());
    ceph_assert(ptr->is_linked_to_list());
    assert(ptr->is_fully_loaded());

    auto extent_length = ptr->get_length();
    stats.dirty_bytes -= extent_length;
    get_by_ext(
      stats.dirty_sizes_by_ext,
      ptr->get_type()
    ).account_out(extent_length);

    // 擦除会使当前位置失效，先取下一项再释放当前项。
    dirty.erase(i++);
    intrusive_ptr_release(ptr);
  }
  assert(stats.dirty_bytes == 0);
}

// 按区间当前的驻留方式解除缓存关系，失效由调用者另行决定。
void Cache::remove_extent(
    CachedExtentRef ref,
    const Transaction::src_t* p_src)
{
  assert(ref->is_valid());
  assert(ref->get_paddr().is_absolute() ||
         ref->get_paddr().is_root());
  // 脏区间由链表保活，干净区间则交给驻留管理器移除。
  if (ref->is_stable_dirty()) {
    remove_from_dirty(ref, p_src);
  } else {
    assert(ref->get_paddr().is_absolute());
    pinboard->remove(*ref);
  }
  // 启动结束后物理索引已清空，只摘仍在其中的对象。
  if (ref->is_linked_to_index()) {
    extents_index.erase(*ref);
  }
}

// 提交准备阶段撤销旧映射的缓存可见性，空间记账留给日志完成回调。
void Cache::commit_retire_extent(
    Transaction& t,
    CachedExtentRef ref)
{
  const auto t_src = t.get_src();
  // 趁状态仍有效时按原状态出队。
  remove_extent(ref, &t_src);

  // 退役后该对象不再限制脏日志尾。
  ref->dirty_from = JOURNAL_SEQ_NULL;
  // 先断开逻辑地址入口，再通知旧对象其版本已失效。
  laddr_index_erase(t, ref);
  invalidate_extent(t, *ref);
}

// 接替稳定版本时同步切换索引和脏链表，旧读者仍可能持有原对象。
void Cache::commit_replace_extent(
    Transaction& t,
    CachedExtentRef next,
    CachedExtentRef prev)
{
  // paddrs differ when a rewrite relocates the extent
  assert(next->get_paddr().is_absolute() || next->get_paddr().is_root());
  assert(next->version == prev->version + 1);
  const auto t_src = t.get_src();

  if (booting) {
    // 启动索引链接的是具体实例，即使物理地址不变也要换掉旧挂钩。
    extents_index.erase(*prev);
    extents_index.insert(*next);
  }

  if (is_root_type(prev->get_type())) {
    // 根的最新增量自成恢复起点，移除旧根后按最新顺序重新入队。
    assert(prev->is_stable_dirty());
    assert(prev->is_linked_to_list());
    // add the new dirty root to front
    remove_from_dirty(prev, nullptr/* exclude root */);
    add_to_dirty(next, nullptr/* exclude root */);
  } else if (prev->is_stable_dirty()) {
    // 普通脏块必须保留第一次变脏的位置。
    replace_dirty(next, prev, t_src);
  } else {
    // 从干净转为脏时，先退出可淘汰集合再增加脏引用。
    pinboard->remove(*prev);
    add_to_dirty(next, &t_src);
  }

  // 逻辑地址仍指向同一内容的新版，切换后才使旧版失效。
  laddr_index_replace(next, prev);
  invalidate_extent(t, *prev);

}

// 使旧视图失效并提示并发读事务在下次验证时复查已读对象。
void Cache::invalidate_extent(
    Transaction& t,
    CachedExtent& extent)
{
  extent.set_invalid(t);
  // 普通读事务下次检查中断时才复查读集，持有失效版本才会触发 EAGAIN。
  ++invalidation_epoch;
}

// 事务析构回调核对只读事务未产生待提交的写入。
void Cache::on_transaction_destruct(Transaction& t)
{
  LOG_PREFIX(Cache::on_transaction_destruct);
  SUBTRACET(seastore_t, "", t);
  if (t.get_src() == Transaction::src_t::READ) {
    io_stat_t read_stat;
    for (auto &e : t.reader_extents) {
      read_stat.increment(e->get_length());
    }
    SUBDEBUGT(seastore_t, "done {} read", t, read_stat);

    // 只统计通过版本验证的普通读，弱读和已失效的尝试都不计入。
    if (!t.is_weak() && !t.is_reader_stale()) {
      ++stats.success_read_efforts.num_trans;
      stats.success_read_efforts.read.increment_stat(read_stat);
      if (t.get_num_reader_extents() > LARGE_READER_EXTENTS) {
        ++stats.large_read_trans;
      }
    }

    // read transaction won't have non-read efforts
    assert(t.retired_set.empty());
    assert(t.get_fresh_block_stats().is_clear());
    assert(t.mutated_block_list.empty());
    assert(t.onode_tree_stats.is_clear());
    assert(t.omap_tree_stats.is_clear());
    assert(t.lba_tree_stats.is_clear());
    assert(t.backref_tree_stats.is_clear());
  }
}

// 在放行共享读者前核对完整内容与映射中的校验值。
void Cache::check_full_extent_integrity(
  uint32_t ref_crc, uint32_t pin_crc)
{
  LOG_PREFIX(Cache::check_full_extent_integrity);;
  DEBUG("checksum in the lba tree: 0x{:x}, actual checksum: 0x{:x}",
    pin_crc,
    ref_crc);
  // 校验不一致直接终止，不能作为可重试的读冲突返回。
  if (unlikely(pin_crc != ref_crc)) {
    ERROR("extent checksum inconsistent, recorded: 0x{:x}, actual: 0x{:x}",
      pin_crc,
      ref_crc);
      ceph_abort_msg("extent checksum inconsistent");
  }
}

// 重映射只为已有物理内容创建新的逻辑视图。
CachedExtentRef Cache::alloc_remapped_extent_by_type(
  Transaction &t,
  extent_types_t type,
  laddr_t remap_laddr,
  paddr_t remap_paddr,
  extent_len_t remap_offset,
  extent_len_t remap_length,
  const std::optional<ceph::bufferptr> &original_bptr)
{
  // 物理树节点没有可供此路径重设的逻辑地址。
  ceph_assert(is_logical_type(type));
  switch (type) {
  case extent_types_t::ROOT_META:
    return alloc_remapped_extent<RootMetaBlock>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::OMAP_INNER:
    return alloc_remapped_extent<omap_manager::OMapInnerNode>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::OMAP_LEAF:
    return alloc_remapped_extent<omap_manager::OMapLeafNode>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::ONODE_BLOCK_STAGED:
    return alloc_remapped_extent<onode::SeastoreNodeExtent>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::COLL_BLOCK:
    return alloc_remapped_extent<collection_manager::FlatCollectionNode>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::OBJECT_DATA_BLOCK:
    return alloc_remapped_extent<ObjectDataBlock>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::TEST_BLOCK:
    return alloc_remapped_extent<TestBlock>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::LOG_NODE:
    return alloc_remapped_extent<log_manager::LogNode>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  default:
    ceph_abort("invalid extent type");
    return CachedExtentRef();
  }
}

// 按运行时元数据类型选择节点实现，单次分配返回一个区间。
CachedExtentRef Cache::alloc_new_non_data_extent_by_type(
  Transaction &t,        ///< [in, out] current transaction
  extent_types_t type,   ///< [in] type tag
  extent_len_t length,   ///< [in] length
  placement_hint_t hint, ///< [in] user hint
  rewrite_gen_t gen,     ///< [in] rewrite generation
  paddr_t paddr_hint,
  bool is_tracked
)
{
  LOG_PREFIX(Cache::alloc_new_non_data_extent_by_type);
  SUBDEBUGT(seastore_cache, "allocate {} 0x{:x}B, hint={}, gen={}",
            t, type, length, hint, rewrite_gen_printer_t{gen});
  ceph_assert(get_extent_category(type) == data_category_t::METADATA);
  // 把放置提示、代次、跟踪选项和候选物理地址一起交给放置层。
  auto opt = alloc_option_t{hint, gen, is_tracked, paddr_hint};
  switch (type) {
  // 根由初始化和增量维护，不走普通元数据分配。
  case extent_types_t::ROOT:
    ceph_assert(0 == "ROOT is never directly alloc'd");
    return CachedExtentRef();
  case extent_types_t::LADDR_INTERNAL:
    return alloc_new_non_data_extent<lba::LBAInternalNode>(t, length, opt);
  case extent_types_t::LADDR_LEAF:
    return alloc_new_non_data_extent<lba::LBALeafNode>(
      t, length, opt);
  case extent_types_t::ROOT_META:
    return alloc_new_non_data_extent<RootMetaBlock>(
      t, length, opt);
  case extent_types_t::ONODE_BLOCK_STAGED:
    return alloc_new_non_data_extent<onode::SeastoreNodeExtent>(
      t, length, opt);
  case extent_types_t::OMAP_INNER:
    return alloc_new_non_data_extent<omap_manager::OMapInnerNode>(
      t, length, opt);
  case extent_types_t::OMAP_LEAF:
    return alloc_new_non_data_extent<omap_manager::OMapLeafNode>(
      t, length, opt);
  case extent_types_t::COLL_BLOCK:
    return alloc_new_non_data_extent<collection_manager::FlatCollectionNode>(
      t, length, opt);
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    return alloc_new_non_data_extent<TestBlockPhysical>(t, length, opt);
  case extent_types_t::LOG_NODE:
     return alloc_new_non_data_extent<log_manager::LogNode>(
       t, length, opt);
  case extent_types_t::NONE: {
    ceph_assert(0 == "NONE is an invalid extent type");
    return CachedExtentRef();
  }
  default:
    ceph_assert(0 == "impossible");
    return CachedExtentRef();
  }
}

// 数据分配允许拆成多个区间，按放置层返回的顺序交给调用者。
std::vector<CachedExtentRef> Cache::alloc_new_data_extents_by_type(
  Transaction &t,        ///< [in, out] current transaction
  extent_types_t type,   ///< [in] type tag
  extent_len_t length,   ///< [in] length
  alloc_option_t opt     ///< [in] allocation options
)
{
  LOG_PREFIX(Cache::alloc_new_data_extents_by_type);
  SUBDEBUGT(seastore_cache, "allocate {} 0x{:x}B, hint={}, gen={}",
            t, type, length, opt.hint, rewrite_gen_printer_t{opt.gen});
  ceph_assert(get_extent_category(type) == data_category_t::DATA);
  std::vector<CachedExtentRef> res;
  switch (type) {
  case extent_types_t::OBJECT_DATA_BLOCK:
    {
      // 对象数据沿用调用者指定的写策略。
      auto extents = alloc_new_data_extents<
	ObjectDataBlock>(t, length, std::move(opt));
      res.insert(res.begin(), extents.begin(), extents.end());
    }
    return res;
  case extent_types_t::TEST_BLOCK:
    {
      auto extents = alloc_new_data_extents<
	TestBlock>(t, length, std::move(opt));
      res.insert(res.begin(), extents.begin(), extents.end());
    }
    return res;
  default:
    ceph_assert(0 == "impossible");
    return res;
  }
}

// 以字节为单位截取源缓冲区，按共享许可和页对齐情况决定是否复制。
ceph::bufferptr Cache::maybe_page_aligned_bptr(
  const ceph::bufferptr &src,
  extent_len_t offset,
  extent_len_t length,
  bool share_ok
#ifdef CRIMSON_DETAILED_SAMPLING
  , uint64_t &copy_counter
  , uint64_t &skip_counter
#endif
  )
{
  LOG_PREFIX(Cache::maybe_page_aligned_bptr);
  // 截取范围必须完全落在原缓冲区内。
  ceph_assert(offset + length <= src.length());

  const auto block_size = get_block_size();
  const auto page_size = CEPH_PAGE_SIZE;
  auto *ptr = src.c_str() + offset;
  const auto ptr_addr = reinterpret_cast<uintptr_t>(ptr);

  // Sample nref before the slice: ptr(src, offset, length) shares the same
  // raw and bumps the ref
  const unsigned nref = src.raw_nref();
  // 切片本身也会持有底层内存，独占判断必须使用切片前的计数。
  const bool unique = nref == 1;
  ceph::bufferptr slice(src, offset, length);
  const bool page_aligned =
    slice.is_page_aligned() && slice.is_n_page_sized();
  // 起点和长度都按页对齐后，只有允许共享或原先独占才可复用。
  const bool skip = page_aligned && (share_ok || unique);

  DEBUG("block_size=0x{:x} page_size=0x{:x} "
        "src_ptr=0x{:x} ptr%block=0x{:x} ptr%page=0x{:x} "
        "offset=0x{:x} len=0x{:x} nref={} share_ok={} "
        "page_aligned={} skip={}",
        block_size, page_size,
        ptr_addr,
        ptr_addr % block_size,
        ptr_addr % page_size,
        offset, length, nref, share_ok,
        page_aligned, skip);

  // 满足复用条件就保留切片对原内存的引用。
  if (skip) {
  #ifdef CRIMSON_DETAILED_SAMPLING
    ++skip_counter;
  #endif
    return slice;
  }
#ifdef CRIMSON_DETAILED_SAMPLING
  ++copy_counter;
#endif
  // 其余情况只复制指定字节范围，隔离后续写入。
  auto nbp = create_extent_ptr_rand(length);
  src.copy_out(offset, length, nbp.c_str());
  return nbp;
}

// 为当前事务取得可写版本，区分新建、重映射和已有稳定对象。
CachedExtentRef Cache::duplicate_for_write(
  Transaction &t,
  CachedExtentRef i) {
  LOG_PREFIX(Cache::duplicate_for_write);
  ceph_assert(i->is_valid());
  assert(i->is_fully_loaded());

#ifndef NDEBUG
  if (i->is_logical()) {
    assert(static_cast<LogicalCachedExtent&>(*i).has_laddr());
    assert(static_cast<LogicalCachedExtent&>(*i).is_seen_by_users());
  }
#endif

  // 已是可写副本时沿用原对象，避免重复增加版本和登记增量。
  if (i->is_mutable()) {
    return i;
  }

  // 重映射对象已属于本事务，可直接转为待修改状态。
  if (i->is_exist_clean()) {
    assert(i->is_logical());
    i->version++;
    i->state = CachedExtent::extent_state_t::EXIST_MUTATION_PENDING;
    // 修改之前保存原内容的校验值，供增量描述前一版本。
    i->last_committed_crc = i->calc_crc32c();
    // EXIST_CLEAN extents may share a parent raw (e.g. remapped leftovers).
    // Copy before mutating unless this ptr is already unique and page-aligned.
    auto &bp = i->get_bptr();
    // 禁止共享写入，防止修改重映射切片时污染其他视图。
    auto nbp = maybe_page_aligned_bptr(
      bp,
      0,
      bp.length(),
      false /* share_ok: must not mutate a shared raw */
#ifdef CRIMSON_DETAILED_SAMPLING
      , stats.exist_mutate_bptr_copy
      , stats.exist_mutate_bptr_skip
#endif
      );
    // 替换缓冲区后再把同一个对象列入增量列表。
    i->set_bptr(std::move(nbp));

    t.add_mutated_extent(i);
    DEBUGT("duplicate existing extent {}", t, *i);
    assert(!i->prior_instance);
    return i;
  }

  // 稳定对象仍供其他事务读取，派生私有副本并保留原版本。
  auto ret = i->duplicate_for_write(t);
  ret->t = &t;
  ret->set_prior_instance(i);
  if (!is_root_type(ret->get_type())) {
    assert(ret->get_paddr().is_absolute());
  }
  // 按事务标识挂入原对象的视图集合，同一事务只能有一个副本。
  auto [iter, inserted] = i->mutation_pending_extents.insert(*ret);
  ceph_assert(inserted);
  // 根通过事务专用指针访问，其他区间继承上次提交的校验值。
  if (is_root_type(ret->get_type())) {
    t.root = ret->cast<RootBlock>();
  } else {
    ret->last_committed_crc = i->last_committed_crc;
  }

  // 新版本先处于事务私有状态，到准备提交时才切换共享视图。
  ret->version++;
  ret->state = CachedExtent::extent_state_t::MUTATION_PENDING;
  // 逻辑副本继承原键，后续替换索引时无需重新查找映射。
  if (i->is_logical()) {
    auto& stable_extent = static_cast<LogicalCachedExtent&>(*i);
    assert(ret->is_logical());
    auto& mutate_extent = static_cast<LogicalCachedExtent&>(*ret);
    mutate_extent.set_laddr(stable_extent.get_laddr());
    assert(mutate_extent.is_seen_by_users());
  }

  // 登记一次即可让准备阶段提取这份副本积累的全部增量。
  t.add_mutated_extent(ret);
  DEBUGT("{} -> {}", t, *i, *ret);
  return ret;
}

// 在写流水线的准备阶段组装日志记录，同时给尚待提交的共享版本设置等待点。
record_t Cache::prepare_record(
  Transaction &t,
  const journal_seq_t &journal_head,
  const journal_seq_t &journal_dirty_tail)
{
  LOG_PREFIX(Cache::prepare_record);
  SUBTRACET(seastore_t, "enter, journal_head={}, dirty_tail={}",
            t, journal_head, journal_dirty_tail);

  auto trans_src = t.get_src();
  // 弱事务和只读事务都不能发布写入。
  assert(!t.is_weak());
  assert(trans_src != Transaction::src_t::READ);

  auto& efforts = get_by_src(stats.committed_efforts_by_src,
                             trans_src);

  // 后续按修改、新建和退役列表遍历，先解除事务写集的索引关系。
  t.write_set.clear();

  // 一笔记录承载本次增量、内联内容和分配变化。
  record_t record(record_type_t::JOURNAL, trans_src);
  // 为同一批修改及没有原始时间的新块取统一时间。
  auto commit_time = seastar::lowres_system_clock::now();

  // Add new copy of mutated blocks, set_io_wait to block until written
  record.deltas.reserve(t.mutated_block_list.size());
  io_stat_t delta_stat;
  // 逐个提取修改副本，事务内又被丢弃的版本不写增量。
  for (auto &i: t.mutated_block_list) {
    if (!i->is_valid()) {
      DEBUGT("invalid mutated extent -- {}", t, *i);
      continue;
    }
    // 除就地转为待修改的既有映射外，副本必须保留被替换对象。
    assert(i->is_exist_mutation_pending() ||
    i->prior_instance);
    get_by_ext(efforts.mutate_by_ext,
               i->get_type()).increment(i->get_length());

    // 取出该类型编码的增量，记录的字节数只包含变化内容。
    auto delta_bl = i->get_delta();
    auto delta_length = delta_bl.length();
    i->set_modify_time(commit_time);
    DEBUGT("mutated extent with {}B delta -- {}",
	   t, delta_length, *i);
    assert(delta_length);

   // 只有存在旧版本的副本才需要对齐基准版本号。
   if (i->is_mutation_pending()) {
      DEBUGT("commit replace extent ... -- {}, prior={}",
        t, *i, *i->prior_instance);
      // Rewrite transactions will be change stable extents' versions implicitly,
      // and i->prior_instance->version will become different than i->version + 1.
      // Rewrites only modify lba/backref addresses.
      //
      // This leads to a version mismatch below, thus we resync the
      // version to i->prior_instance->version + 1 in this case.
      // 重写可能已改变稳定版本，日志前驱必须与提交时的原对象相符。
      if (i->version != i->prior_instance->version + 1) {
        assert(i->prior_instance->is_stable());
        i->version = i->prior_instance->version + 1;
      }
    } else {
      assert(i->is_exist_mutation_pending());
    }

    // 先由区间完成写前准备，再按当前事务整理提交所需的链接。
    i->prepare_write();
    i->prepare_commit(t);

    if (i->is_mutation_pending()) {
      // 普通修改要接替旧实例的树关系，既有映射没有这个接替步骤。
      i->on_replace_prior(t);
    } // else, is_exist_mutation_pending():
      // - it doesn't have prior_instance to replace

    assert(i->get_version() > 0);
    // 根用专用地址和前一版本编码，不引用普通数据区间。
    if (is_root_type(i->get_type())) {
      SUBTRACET(seastore_t, "writing out root delta {}B -- {}",
                t, delta_length, *i);
      assert(t.root == i);
      // 缓存根切换到事务根，稍后为它设置提交等待。
      root = t.root;
      assert(root->get_paddr().is_root());
      // 记录根增量供挂载时直接恢复根对象。
      record.push_back(
	delta_info_t{
	  extent_types_t::ROOT,
	  P_ADDR_ROOT,
	  L_ADDR_NULL,
	  0,
	  0,
	  0,
	  t.root->get_version() - 1,
	  MAX_SEG_SEQ,
	  segment_type_t::NULL_SEG,
	  std::move(delta_bl)
	});
    } else {
      // 不适用段信息的地址保留空段序号和类型。
      auto sseq = NULL_SEG_SEQ;
      auto stype = segment_type_t::NULL_SEG;

      // FIXME: This is specific to the segmented implementation
      // 分段地址额外记录目标段身份，重放时可识别已被复用的段。
      if (i->get_paddr().is_absolute_segmented()) {
        auto sid = i->get_paddr().as_seg_paddr().get_segment_id();
        auto sinfo = get_segment_info(sid);
        // 只有该设备提供段信息时才填入当前代次和用途。
        if (sinfo) {
          sseq = sinfo->seq;
          stype = sinfo->type;
        }
      }

      // Defer full-block CRC32C for metadata extents until full-extent
      // writeout (TRIM_DIRTY / cleaner rewrite), unless QA delta CRC checking
      // is enabled. Always compute CRC for inplace-rewritable data extents
      // because cold reads of RBM delta-overwritten data blocks rely on
      // replay_delta() CRC verification (see Cache::_read_extent()).
      // 可原地重写的类型总要记录校验值，其他类型取决于增量校验开关。
      const bool compute_delta_crc =
        delta_crc_check || can_inplace_rewrite(i->get_type());
      // 前值来自上次提交，后值按当前完整内容计算，省略时两者都写空标记。
      const checksum_t prev_crc =
        compute_delta_crc ? i->last_committed_crc : CRC_NULL;
      const checksum_t final_crc =
        compute_delta_crc ? i->calc_crc32c() : CRC_NULL;
      // 同时写入物理地址、可选逻辑键、整块长度和应用增量所需的前驱版本。
      record.push_back(
	delta_info_t{
	  i->get_type(),
	  i->get_paddr(),
	  (i->is_logical()
	   ? i->cast<LogicalCachedExtent>()->get_laddr()
	   : L_ADDR_NULL),
	  prev_crc,
	  final_crc,
	  i->get_length(),
	  i->get_version() - 1,
	  sseq,
	  stype,
	  std::move(delta_bl)
	});
      // 让后续修改以这次记录的结果作为校验基准。
      i->last_committed_crc = final_crc;
    }

    get_by_ext(efforts.delta_bytes_by_ext,
               i->get_type()) += delta_length;
    delta_stat.increment(delta_length);
    // 从原对象的事务视图集合摘下副本，接下来按共享版本管理。
    i->trans_view_hook.unlink();
  }

  // 先让已确定放置方式的新块完成树链接调整，重写节点此时仍能访问旧实例。
  t.for_each_finalized_fresh_block([&t](auto &e) {
    // fresh blocks' `prepare_commit` must be invoked before
    // retiering extents, this is because logical linked tree
    // nodes needs to access their prior instances in this
    // phase if they are rewritten.
    e->prepare_commit(t);
  });

  /*
   * We can only update extent states after the logical linked tree is
   * resolved:
   * - on_replace_prior()
   * - prepare_commit()
   */
  // 所有链接就绪后再遍历有效副本，避免提前使其依赖的旧节点失效。
  for (auto &i: t.mutated_block_list) {
    if (!i->is_valid()) {
      continue;
    }

    if (i->is_mutation_pending()) {
      // Block the new extent readers until the journal commit completes.
      // 先建立共享等待再替换旧对象，读者即使找到新版本也要等日志完成。
      i->set_io_wait(CachedExtent::extent_state_t::DIRTY);
      // 保留旧引用直到完成回调，当前只切换缓存和脏链表。
      commit_replace_extent(t, i, i->prior_instance);
      // else, is_exist_mutation_pending():
      // - it doesn't have prior_instance to replace
      // - handled by add_extent() atomically below
    }
  }

  // Transaction is now a go, set up in-memory cache state
  // invalidate now invalid blocks
  io_stat_t retire_stat;
  std::vector<alloc_delta_t> alloc_deltas;
  alloc_delta_t rel_delta;
  backref_entry_refs_t backref_entries;
  // 先编码解除映射，再编码新分配，使同址重映射可按顺序恢复。
  rel_delta.op = alloc_delta_t::op_types_t::CLEAR;
  // 遍历本事务最终退役的稳定区间，保留地址和长度供完成阶段记账。
  for (auto &i: t.retired_set) {
    auto &extent = i.extent;
    get_by_ext(efforts.retire_by_ext,
               extent->get_type()).increment(extent->get_length());
    retire_stat.increment(extent->get_length());
    DEBUGT("retired and remove extent {}~0x{:x} -- {}",
	   t, extent->get_paddr(), extent->get_length(), *extent);
    // 现在撤下缓存入口，尚不能据此把物理空间交给分配器。
    commit_retire_extent(t, extent);

    // Note: commit extents and backref allocations in the same place
    // 普通反向映射对象需要在日志中标明被清除的物理范围。
    if (is_backref_mapped_type(extent->get_type())) {
      DEBUGT("backref_entry free {}~0x{:x}",
	     t,
	     extent->get_paddr(),
	     extent->get_length());
      rel_delta.alloc_blk_ranges.emplace_back(
	alloc_blk_t::create_retire(
	  extent->get_paddr(),
	  extent->get_length(),
	  extent->get_type()));
      // 即使省略反向索引，前面的退役记录仍会写入日志。
      if (!can_drop_backref()) {
        backref_entries.emplace_back(
          backref_entry_t::create_retire(
            extent->get_paddr(),
            extent->get_length(),
            extent->get_type()));
      }
    // 反向树节点单独管理，环形日志重放也需要其退役范围来排除旧增量。
    } else if (is_backref_node(extent->get_type())) {
      // The retire alloc deltas are used to identify the invalid backref extent
      // deltas during replay when using CircularBoundedJournal, see
      // build_paddr_seq_map in CBJournal::replay().
      rel_delta.alloc_blk_ranges.emplace_back(
	alloc_blk_t::create_retire(
	  extent->get_paddr(),
	  extent->get_length(),
	  extent->get_type()));
      if (!can_drop_backref()) {
        // 从节点位置集合移除旧地址，避免回收扫描再次选中。
        remove_backref_extent(extent->get_paddr());
      }
    } else {
      // 退役对象必须能归入普通映射或反向树节点。
      ERRORT("Got unexpected extent type: {}", t, *extent);
      ceph_abort_msg("imposible");
    }
  }
  // 先封存整批清除操作，后续分配使用独立的增量。
  alloc_deltas.emplace_back(std::move(rel_delta));

  record.extents.reserve(t.inline_block_list.size());
  io_stat_t fresh_stat;
  io_stat_t fresh_invalid_stat;
  alloc_delta_t alloc_delta;
  // 新建和重映射区间的有效范围统一归入本次分配。
  alloc_delta.op = alloc_delta_t::op_types_t::SET;
  // 内联区间按列表顺序占用记录空间，失效项也保留原布局。
  for (auto &i: t.inline_block_list) {
    if (!i->is_valid()) {
      DEBUGT("invalid fresh inline extent -- {}", t, *i);
      fresh_invalid_stat.increment(i->get_length());
      get_by_ext(efforts.fresh_invalid_by_ext,
                 i->get_type()).increment(i->get_length());
    } else {
      TRACET("fresh inline extent -- {}", t, *i);
    }
    fresh_stat.increment(i->get_length());
    get_by_ext(efforts.fresh_inline_by_ext,
               i->get_type()).increment(i->get_length());
#ifdef UNIT_TESTS_BUILT
    assert(i->is_inline() || i->get_paddr().is_fake());
#else
    assert(i->is_inline());
#endif

    bufferlist bl;
    // 写前整理完整内容，随后把缓冲区接到日志数据部分。
    i->prepare_write();
    bl.append(i->get_bptr());
    // 根只写增量，不允许混入内联新块。
    if (is_root_type(i->get_type())) {
      ceph_assert(0 == "ROOT never gets written as a fresh block");
    }

    assert(bl.length() == i->get_length());
    auto modify_time = i->get_modify_time();
    // 重写沿用已有修改时间，首次写入缺省时使用本次提交时间。
    if (modify_time == NULL_TIME) {
      modify_time = commit_time;
    }
    laddr_t fresh_laddr;
    // 逻辑块记录自身地址，逻辑地址树节点记录所覆盖键域的下界。
    if (i->is_logical()) {
      fresh_laddr = i->cast<LogicalCachedExtent>()->get_laddr();
    } else if (is_lba_node(i->get_type())) {
      fresh_laddr = i->cast<lba::LBANode>()->get_node_meta().begin;
    } else {
      fresh_laddr = L_ADDR_NULL;
    }
    // 将内容与修改时间一起交给记录，保留后续块的相对偏移。
    record.push_back(extent_t{
	i->get_type(),
	fresh_laddr,
	std::move(bl)
      },
      modify_time);

    // 无效内联块只占记录位置，不建立分配关系，也没有读者需要唤醒。
    if (!i->is_valid()) {
      continue;
    }
    // 只为需要反向映射的类型生成物理到逻辑的分配描述。
    if (is_backref_mapped_type(i->get_type())) {
      laddr_t alloc_laddr;
      if (i->is_logical()) {
	alloc_laddr = i->cast<LogicalCachedExtent>()->get_laddr();
      } else if (is_lba_node(i->get_type())) {
	alloc_laddr = i->cast<lba::LBANode>()->get_node_meta().begin;
      } else {
	assert(i->get_type() == extent_types_t::TEST_BLOCK_PHYSICAL);
	alloc_laddr = L_ADDR_MIN;
      }
      alloc_delta.alloc_blk_ranges.emplace_back(
	alloc_blk_t::create_alloc(
	  i->get_paddr(),
	  alloc_laddr,
	  i->get_length(),
	  i->get_type()));
    }
    // 内容随日志写入，先标为待完成的干净版本，绝对地址要等记录定位。
    i->set_io_wait(CachedExtent::extent_state_t::CLEAN);
    // Note, paddr is known until complete_commit(),
    // so add_extent() later.
  }

  // 外置新块已完成数据写入，只需把绝对地址对应的分配变化纳入日志。
  for (auto &i: t.ool_block_list) {
    TRACET("fresh ool extent -- {}", t, *i);
    ceph_assert(i->is_valid());
    assert(i->get_paddr().is_absolute());
    get_by_ext(efforts.fresh_ool_by_ext,
               i->get_type()).increment(i->get_length());
    if (is_backref_mapped_type(i->get_type())) {
      laddr_t alloc_laddr;
      // 分配的反查键取逻辑地址或逻辑地址树节点的起始键。
      if (i->is_logical()) {
        alloc_laddr = i->cast<LogicalCachedExtent>()->get_laddr();
      } else {
        assert(is_lba_node(i->get_type()));
        alloc_laddr = i->cast<lba::LBANode>()->get_node_meta().begin;
      }
      alloc_delta.alloc_blk_ranges.emplace_back(
	alloc_blk_t::create_alloc(
	  i->get_paddr(),
	  alloc_laddr,
	  i->get_length(),
	  i->get_type()));
    }
    // 即使已知物理位置，外置新块仍须等待引用它的日志提交。
    i->set_io_wait(CachedExtent::extent_state_t::CLEAN);
    // Note, paddr is (can be) known until complete_commit(),
    // so add_extent() later.
  }

  // 原地重写沿用原对象，跳过事务内已经失效的项。
  for (auto &i: t.inplace_ool_block_list) {
    if (!i->is_valid()) {
      continue;
    }
    assert(i->state == CachedExtent::extent_state_t::DIRTY);
    assert(i->version > 0);
    assert(i->t == nullptr);
    assert(!i->prior_instance);
    // 随机块设备已在原址写回按块对齐的修改范围，旧增量不再约束日志尾。
    remove_from_dirty(i, &trans_src);
    // set the version to zero because the extent state is now clean
    // in order to handle this transparently
    // 清零版本让下次修改重新建立首条增量依赖。
    i->version = 0;
    // no set_io_wait(), skip complete_commit()
    assert(!i->is_pending_io());
    // 该区间直接转为干净状态，事务本身仍要提交日志。
    i->state = CachedExtent::extent_state_t::CLEAN;
    assert(i->is_logical());
    // 清除局部修改范围，再按本次缓存提示登记完整区间。
    i->clear_modified_region();
    touch_extent_fully(*i, &trans_src, t.get_cache_hint());
    DEBUGT("inplace rewrite ool block is commmitted -- {}", t, *i);
  }

  auto existing_stats = t.get_existing_block_stats();
  DEBUGT("total existing blocks num: {}, exist clean num: {}, "
	 "exist mutation pending num: {}",
	 t,
	 existing_stats.valid_num,
	 existing_stats.clean_num,
	 existing_stats.mutated_num);
  // 逐一接纳重映射等操作保留的已有物理内容。
  for (auto &i: t.existing_block_list) {
    assert(is_logical_type(i->get_type()));
    if (!i->is_valid()) {
      continue;
    }

    // 未修改的既有映射不依赖新增内容写入，可直接解除事务归属。
    if (i->is_exist_clean()) {
      assert(i->version == 0);
      assert(!i->prior_instance || t.get_src() == transaction_type_t::DEMOTE);
      // no set_io_wait(), skip complete_commit()
      assert(!i->is_pending_io());
      i->t = nullptr;
      i->state = CachedExtent::extent_state_t::CLEAN;
    } else {
      assert(i->is_exist_mutation_pending());
      // 修改过的既有映射仍需等日志中的增量，由修改列表负责唤醒。
      i->set_io_wait(CachedExtent::extent_state_t::DIRTY);
    }

    assert(i->is_logical());
    // exist mutation pending extents must be in t.mutated_block_list.
    // A DEMOTE replacement lands here too: its prior was retired above, so
    // nothing holds the laddr until this is added.
    // 此时旧映射已退役，可以登记接替它的既有区间。
    add_extent(i);
    const auto t_src = t.get_src();
    // 有增量的版本由脏链表保活，干净版本按缓存提示决定驻留。
    if (i->is_stable_dirty()) {
      add_to_dirty(i, &t_src);
    } else {
      touch_extent_fully(*i, &t_src, t.get_cache_hint());
    }

    // 既有内容也要记录新映射，与上面的清除操作共同提交。
    alloc_delta.alloc_blk_ranges.emplace_back(
      alloc_blk_t::create_alloc(
	i->get_paddr(),
	i->cast<LogicalCachedExtent>()->get_laddr(),
	i->get_length(),
	i->get_type()));

    // 可省略反向引用时只保留日志分配描述。
    if (can_drop_backref()) {
      continue;
    }

    // Note: commit extents and backref allocations in the same place
    // Note: remapping is split into 2 steps, retire and alloc, they must be
    //       committed atomically together
    // 已知绝对地址，可在准备阶段与退役项一起构造反向记录。
    backref_entries.emplace_back(
      backref_entry_t::create_alloc(
	i->get_paddr(),
	i->cast<LogicalCachedExtent>()->get_laddr(),
	i->get_length(),
	i->get_type()));
  }

  alloc_deltas.emplace_back(std::move(alloc_delta));

  // 按清除、设置的先后顺序分别编码为分配信息增量。
  for (auto b : alloc_deltas) {
    bufferlist bl;
    encode(b, bl);
    delta_info_t delta;
    delta.type = extent_types_t::ALLOC_INFO;
    delta.bl = bl;
    record.push_back(std::move(delta));
  }

  // 后台事务还要把两类恢复起点写入日志。
  if (is_background_transaction(trans_src)) {
    assert(journal_head != JOURNAL_SEQ_NULL);
    assert(journal_dirty_tail != JOURNAL_SEQ_NULL);
    journal_seq_t dirty_tail;
    // 脏链表为空时当前日志头是可用的恢复起点。
    auto maybe_dirty_tail = get_oldest_dirty_from();
    if (!maybe_dirty_tail.has_value()) {
      dirty_tail = journal_head;
      SUBINFOT(seastore_t, "dirty_tail all trimmed, set to head {}, src={}",
               t, dirty_tail, trans_src);
    // 队首尚未取得提交序号时沿用旧尾，防止越过未定位的增量。
    } else if (*maybe_dirty_tail == JOURNAL_SEQ_NULL) {
      dirty_tail = journal_dirty_tail;
      SUBINFOT(seastore_t, "dirty_tail is pending, set to {}, src={}",
               t, dirty_tail, trans_src);
    } else {
      // 队首有序号时保留从该条增量开始的日志。
      dirty_tail = *maybe_dirty_tail;
    }
    ceph_assert(dirty_tail != JOURNAL_SEQ_NULL);
    journal_seq_t alloc_tail;
    // 反向映射另算恢复起点，不能沿用脏数据的尾部。
    auto maybe_alloc_tail = get_oldest_backref_dirty_from();
    if (!maybe_alloc_tail.has_value()) {
      // FIXME: the replay point of the allocations requires to be accurate.
      // Setting the alloc_tail to get_journal_head() cannot skip replaying the
      // last unnecessary record.
      alloc_tail = journal_head;
      SUBINFOT(seastore_t, "alloc_tail all trimmed, set to head {}, src={}",
               t, alloc_tail, trans_src);
    // 已按序号归档的反向条目不允许出现未提交哨兵。
    } else if (*maybe_alloc_tail == JOURNAL_SEQ_NULL) {
      ceph_abort_msg("impossible");
    } else {
      alloc_tail = *maybe_alloc_tail;
    }
    ceph_assert(alloc_tail != JOURNAL_SEQ_NULL);
    // 将分配尾与脏数据尾按编码顺序放入同一条尾部记录。
    auto tails = journal_tail_delta_t{alloc_tail, dirty_tail};
    SUBDEBUGT(seastore_t, "update tails as delta {}", t, tails);
    bufferlist bl;
    encode(tails, bl);
    delta_info_t delta;
    delta.type = extent_types_t::JOURNAL_TAIL;
    delta.bl = bl;
    record.push_back(std::move(delta));
  }

  if (!can_drop_backref()) {
    // 先按物理地址提供查询，事务暂持这些条目直到回调给出日志序号。
    apply_backref_mset(backref_entries);
    // 把所有权移入事务，避免局部容器销毁后侵入式索引失去对象。
    t.set_backref_entries(std::move(backref_entries));
  }

  // 核对新块总数时也要计入分配过程中被取消的项。
  ceph_assert(t.get_fresh_block_stats().num ==
              t.inline_block_list.size() +
              t.ool_block_list.size() +
              t.num_delayed_invalid_extents +
	      t.num_allocated_invalid_extents);

  auto& ool_stats = t.get_ool_write_stats();
  // 外置写入量同时涵盖异址新块和原地重写。
  ceph_assert(ool_stats.extents.num == t.ool_block_list.size() +
    t.inplace_ool_block_list.size());

  // 空记录不能伴随树更新或外置写入工作。
  if (record.is_empty()) {
    SUBINFOT(seastore_t,
        "record to submit is empty, src={}", t, trans_src);
    assert(t.onode_tree_stats.is_clear());
    assert(t.omap_tree_stats.is_clear());
    assert(t.lba_tree_stats.is_clear());
    assert(t.backref_tree_stats.is_clear());
    assert(ool_stats.is_clear());
  }

  // 没有块贡献修改时间时补上提交时间，重放要求时间有效。
  if (record.modify_time == NULL_TIME) {
    record.modify_time = commit_time;
  }

  SUBDEBUGT(seastore_t,
      "commit H{} dirty_from={}, alloc_from={}, "
      "{} fresh with {} invalid, "
      "{} delta, {} retire, {}(md={}B, data={}B) ool-records, "
      "{}B md, {}B data, modify_time={}",
      t, (void*)&t.get_handle(),
      get_oldest_dirty_from().value_or(JOURNAL_SEQ_NULL),
      get_oldest_backref_dirty_from().value_or(JOURNAL_SEQ_NULL),
      fresh_stat,
      fresh_invalid_stat,
      delta_stat,
      retire_stat,
      ool_stats.num_records,
      ool_stats.md_bytes,
      ool_stats.get_data_bytes(),
      record.size.get_raw_mdlength(),
      record.size.dlength,
      sea_time_point_printer_t{record.modify_time});
  if (is_background_transaction(trans_src)) {
    // background transaction won't contain any onode tree operations
    assert(t.onode_tree_stats.is_clear());
    assert(t.omap_tree_stats.is_clear());
  } else {
    if (t.onode_tree_stats.depth) {
      stats.onode_tree_depth = t.onode_tree_stats.depth;
    }
    if (t.omap_tree_stats.depth) {
      stats.omap_tree_depth = t.omap_tree_stats.depth;
    }
    stats.onode_tree_extents_num += t.onode_tree_stats.extents_num_delta;
    ceph_assert(stats.onode_tree_extents_num >= 0);
    get_by_src(stats.committed_onode_tree_efforts, trans_src
        ).increment(t.onode_tree_stats);
    stats.omap_tree_extents_num += t.omap_tree_stats.extents_num_delta;
    ceph_assert(stats.omap_tree_extents_num >= 0);
    get_by_src(stats.committed_omap_tree_efforts, trans_src
        ).increment(t.omap_tree_stats);
  }

  if (t.lba_tree_stats.depth) {
    stats.lba_tree_depth = t.lba_tree_stats.depth;
  }
  stats.lba_tree_extents_num += t.lba_tree_stats.extents_num_delta;
  ceph_assert(stats.lba_tree_extents_num >= 0);
  get_by_src(stats.committed_lba_tree_efforts, trans_src
      ).increment(t.lba_tree_stats);
  if (t.backref_tree_stats.depth) {
    stats.backref_tree_depth = t.backref_tree_stats.depth;
  }
  stats.backref_tree_extents_num += t.backref_tree_stats.extents_num_delta;
  ceph_assert(stats.backref_tree_extents_num >= 0);
  get_by_src(stats.committed_backref_tree_efforts, trans_src
      ).increment(t.backref_tree_stats);

  ++(efforts.num_trans);
  efforts.num_ool_records += ool_stats.num_records;
  efforts.ool_record_metadata_bytes += ool_stats.md_bytes;
  efforts.ool_record_data_bytes += ool_stats.get_data_bytes();
  efforts.inline_record_metadata_bytes +=
    (record.size.get_raw_mdlength() - record.get_delta_size());

  auto &rewrite_stats = t.get_rewrite_stats();
  if (trans_src == Transaction::src_t::TRIM_DIRTY) {
    stats.trim_rewrites.add(rewrite_stats);
  } else if (trans_src == Transaction::src_t::CLEANER_MAIN ||
             trans_src == Transaction::src_t::CLEANER_COLD) {
    stats.reclaim_rewrites.add(rewrite_stats);
  } else if (trans_src == Transaction::src_t::PROMOTE) {
    stats.promote_rewrites.add(rewrite_stats);
  } else if (trans_src == Transaction::src_t::DEMOTE) {
    stats.demote_rewrites.add(rewrite_stats);
  } else {
    assert(rewrite_stats.is_clear());
  }

  cursor_stats.apply(t.cursor_stats);
  // 将记录交还事务管理器提交，此时等待中的区间尚未完成。
  return record;
}

// 以日志起始序号持有反向条目，供后续按批合并及裁剪。
void Cache::apply_backref_byseq(
  backref_entry_refs_t&& backref_entries,
  const journal_seq_t& seq)
{
  LOG_PREFIX(Cache::apply_backref_byseq);
  DEBUG("backref_entry apply {} entries at {}",
	backref_entries.size(), seq);
  assert(seq != JOURNAL_SEQ_NULL);
  // 空批次不占序号，避免无实际变化的记录阻碍分配尾推进。
  if (backref_entries.empty()) {
    return;
  }
  // 首批直接建立最早依赖，之后只允许按序追加。
  if (backref_entryrefs_by_seq.empty()) {
    backref_entryrefs_by_seq.insert(
      backref_entryrefs_by_seq.end(),
      {seq, std::move(backref_entries)});
    return;
  }
  auto last = backref_entryrefs_by_seq.rbegin();
  assert(last->first <= seq);
  // 同一序号可能分次送来退役和新分配，按到达顺序并入同一组。
  if (last->first == seq) {
    last->second.insert(
      last->second.end(),
      std::make_move_iterator(backref_entries.begin()),
      std::make_move_iterator(backref_entries.end()));
  } else {
    // 更大的序号另开一组，使裁剪可直接移除有序前缀。
    assert(last->first < seq);
    backref_entryrefs_by_seq.insert(
      backref_entryrefs_by_seq.end(),
      {seq, std::move(backref_entries)});
  }
}

// 日志回调给出数据基址和起始序号后，落实空间变化并完成等待。
void Cache::complete_commit(
  Transaction &t,
  paddr_t final_block_start,
  journal_seq_t start_seq)
{
  LOG_PREFIX(Cache::complete_commit);
  SUBTRACET(seastore_t, "final_block_start={}, start_seq={}",
            t, final_block_start, start_seq);
  // 先释放旧映射覆盖的范围，再为重映射保留的部分重新记账。
  for (auto &i: t.retired_set) {
    auto &extent = i.extent;
    // 分段清理器扣减段内用量，随机块清理器将可管理的范围交回分配器。
    epm.mark_space_free(extent->get_paddr(), extent->get_length());
  }

  backref_entry_refs_t backref_entries;
  // 逐个完成内联和外置新块，已失效的占位内容不计为有效分配。
  t.for_each_finalized_fresh_block([&](const CachedExtentRef &i) {
    if (!i->is_valid()) {
      return;
    }

    assert(i->is_stable_clean_pending());
    bool is_inline = false;
    // 以内联块在记录中的偏移加数据基址，外置块沿用原绝对地址。
    if (i->is_inline()) {
      is_inline = true;
      i->set_paddr(final_block_start.add_relative(i->get_paddr()));
    }
#ifndef NDEBUG
    if (i->get_paddr().is_root() || epm.get_checksum_needed(i->get_paddr())) {
      assert(i->get_last_committed_crc() == i->calc_crc32c());
    } else {
      assert(i->get_last_committed_crc() == CRC_NULL);
    }
#endif
    // 解除事务归属后让具体类型完成初次写入后的地址修正。
    i->t = nullptr;
    i->on_initial_write();
    const auto t_src = t.get_src();
    // 提升事务要把影子关系传回正在提升的旧逻辑节点。
    if (i->is_logical() && t.get_src() == transaction_type_t::PROMOTE) {
      // the prior keeps the shadow set up by PROMOTE
      auto &lprior = static_cast<LogicalChildNode&>(*i->get_prior_instance());
      ceph_assert(lprior.get_pin_state() == extent_pin_state_t::Promoting);
      auto &lext = static_cast<LogicalChildNode&>(*i);
      auto shadow = lext.get_shadow();
      assert(shadow && shadow->is_shadow_extent());
      // 旧节点接管影子后才离开提升中状态。
      lprior.set_shadow(shadow);
      lprior.set_pin_state(extent_pin_state_t::Fresh);
    }
    TRACET("add extent as fresh, inline={} -- {}", t, is_inline, *i);
    // 清除只在分配期间有效的提示，再按稳定区间登记缓存。
    i->invalidate_hints();
    add_extent(i);
    touch_extent_fully(*i, &t_src, t.get_cache_hint());
    // index newly created onode/coll/log nodes and omap roots so the
    // first read by laddr can skip the LBA walk
    // 允许按逻辑地址定位的新节点在首次读取之前就建立入口。
    if (LogicalCachedExtent::can_be_laddr_indexed(i->get_type())) {
      laddr_index_insert(
        i->cast<LogicalCachedExtent>()->get_laddr(), i);
    }
    // 解除旧版本依赖后兑现这个区间的等待，事务流水线此时还未结束。
    i->reset_prior_instance();
    i->complete_io();
    // 分段后端登记新占用，随机块后端确认此前预留的分配。
    epm.commit_space_used(i->get_paddr(), i->get_length());

    // 省略反向引用只跳过本块的反向登记，不跳过空间确认。
    if (can_drop_backref()) {
      return;
    }
    // Note: commit extents and backref allocations in the same place
    // 新块到此才统一具备绝对地址，可生成反向映射。
    if (is_backref_mapped_type(i->get_type())) {
      DEBUGT("backref_entry alloc {}~0x{:x}",
	     t,
	     i->get_paddr(),
	     i->get_length());
      laddr_t alloc_laddr;
      // 反查逻辑区间用自身地址，反查逻辑地址树用节点下界。
      if (i->is_logical()) {
	alloc_laddr = i->cast<LogicalCachedExtent>()->get_laddr();
      } else if (is_lba_node(i->get_type())) {
	alloc_laddr = i->cast<lba::LBANode>()->get_node_meta().begin;
      } else {
	assert(i->get_type() == extent_types_t::TEST_BLOCK_PHYSICAL);
	alloc_laddr = L_ADDR_MIN;
      }
      backref_entries.emplace_back(
	backref_entry_t::create_alloc(
	  i->get_paddr(),
	  alloc_laddr,
	  i->get_length(),
	  i->get_type()));
    } else if (is_backref_node(i->get_type())) {
	// 反向树本身的节点位置另存，不能递归地为其创建普通反向映射。
	add_backref_extent(
	  i->get_paddr(),
	  i->cast<backref::BackrefNode>()->get_node_meta().begin,
	  i->get_type());
    } else {
      // 无法识别的节点不能留下缺少回收依据的分配。
      ERRORT("{}", t, *i);
      ceph_abort_msg("not possible");
    }
  });

  // Add new copy of mutated blocks, set_io_wait to block until written
  // 修改列表包含普通副本和修改过的既有映射，失效项没有提交等待。
  for (auto &i: t.mutated_block_list) {
    if (!i->is_valid()) {
      continue;
    }
    assert(i->is_stable_dirty());
    assert(i->is_pending_io());
    // 等待前的状态用于区分有旧实例的副本与既有映射。
    assert(i->io_wait->from_state == CachedExtent::extent_state_t::EXIST_MUTATION_PENDING
           || (i->io_wait->from_state == CachedExtent::extent_state_t::MUTATION_PENDING
               && i->prior_instance));
    // 普通块只在首次修改时记起点，根每次都可从最新记录恢复。
    if (i->version == 1 || is_root_type(i->get_type())) {
      i->dirty_from = start_seq;
      DEBUGT("commit extent done, become dirty -- {}", t, *i);
    } else {
      DEBUGT("commit extent done -- {}", t, *i);
    }
    // 用实际记录基址修正增量内的相对引用。
    i->on_delta_write(final_block_start);

    // 清除借用的事务指针，释放副本持有的旧实例引用。
    i->t = nullptr;
    i->reset_prior_instance();
    assert(i->version > 0);
    // 兑现共享等待后清空本轮增量，为下次修改准备。
    i->complete_io();
    i->clear_delta();
  }

  // 既有区间复用原物理内容，在退役记账之后重新标记保留范围。
  for (auto &i: t.existing_block_list) {
    if (!i->is_valid()) {
      continue;
    }
    epm.mark_space_used(i->get_paddr(), i->get_length());
    assert(i->is_logical());
    // 降层完成后解除旧节点的影子关联和替代关系。
    if (t.get_src() == transaction_type_t::DEMOTE) {
      auto &prior = static_cast<LogicalChildNode&>(*i->get_prior_instance());
      if (prior.get_shadow()) {
#ifndef NDEBUG
        // writers are serialized, so no other transaction can be holding
        // the shadow through its retired_set
        for (auto &trans_view : prior.retired_transactions) {
          assert(!trans_view.t ||
                 trans_view.t->get_trans_id() == t.get_trans_id());
        }
#endif
        // 仅在仍挂着影子时释放该引用。
        prior.reset_shadow();
      }
      i->reset_prior_instance();
    }
    // An existing extent is new to the cache, either at a new laddr
    // (move_region() relocating an omap root or a log node) or replacing a
    // retired prior (DEMOTE), so it must be indexed like a fresh extent.
    // Otherwise a later mutation or retire of it finds it unlinked.
    // 迁移后的既有节点也要建立逻辑地址入口，后续替换或退役会用到它。
    if (LogicalCachedExtent::can_be_laddr_indexed(i->get_type())) {
      laddr_index_insert(
        i->cast<LogicalCachedExtent>()->get_laddr(), i);
    }
  }
  // 预先占位但最终无效的区间仍需把空间退还给放置层。
  for (auto &i: t.pre_alloc_list) {
    if (!i->is_valid()) {
      epm.mark_space_free(i->get_paddr(), i->get_length());
    }
  }

  if (!can_drop_backref()) {
    // 准备阶段已按地址入索引的条目只补序号，避免重复插入。
    apply_backref_byseq(t.move_backref_entries(), start_seq);
    // 新块的反向条目现在才同时进入地址索引和序号分组。
    commit_backref_entries(std::move(backref_entries), start_seq);
  }

  stats.write_hit_hot += t.write_hit_hot;
  stats.write_hit_cold += t.write_hit_cold;
}

// 为格式化或挂载建立常驻脏根，随后由事务或重放填充内容。
void Cache::init()
{
  LOG_PREFIX(Cache::init);
  // 格式化后紧接挂载会再次初始化，先释放上次根的缓存关系。
  if (root) {
    // initial creation will do mkfs followed by mount each of which calls init
    DEBUG("remove extent -- prv_root={}", *root);
    remove_extent(root, nullptr);
    root = nullptr;
  }
  // 清掉旧逻辑入口，防止跨初始化复用旧节点。
  laddr_index_clear();
  root = CachedExtent::make_cached_extent_ref<RootBlock>();
  // Make it simpler to keep root dirty
  // 根使用专用地址，不参加普通设备的区间放置。
  root->init(CachedExtent::extent_state_t::DIRTY,
             P_ADDR_ROOT,
             PLACEMENT_HINT_NULL,
             NULL_GENERATION,
             nullptr,
	     write_policy_t::WRITE_BACK);
  // 补足入脏链表所要求的时间，再登记启动索引和脏引用。
  root->set_modify_time(seastar::lowres_system_clock::now());
  INFO("init root -- {}", *root);
  add_extent(root);
  add_to_dirty(root, nullptr);
}

// 格式化只在给定事务内准备根修改，提交由上层负责。
Cache::mkfs_iertr::future<> Cache::mkfs(Transaction &t)
{
  LOG_PREFIX(Cache::mkfs);
  INFOT("create root", t);
  // 等根可访问后取得可写副本，使首次日志记录包含根增量。
  return get_root(t).si_then([this, &t](auto croot) {
    duplicate_for_write(t, croot);
    return mkfs_iertr::now();
  }).handle_error_interruptible(
    // 向上传递接口允许的错误，其他错误违反格式化路径的约定。
    mkfs_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in Cache::mkfs"
    )
  );
}

// 关闭时释放缓存持有的对象，调用者须先结束仍使用它们的操作。
Cache::close_ertr::future<> Cache::close()
{
  LOG_PREFIX(Cache::close);
  INFO("close with {}({}B) dirty, dirty_from={}, alloc_from={}, "
       "{}({}B) pinned extents, totally {}({}B) indexed extents",
       dirty.size(),
       stats.dirty_bytes,
       get_oldest_dirty_from().value_or(JOURNAL_SEQ_NULL),
       get_oldest_backref_dirty_from().value_or(JOURNAL_SEQ_NULL),
       pinboard->get_current_num_extents(),
       pinboard->get_current_size_bytes(),
       extents_index.size(),
       extents_index.get_bytes());
  // 先断开根与逻辑索引入口，再释放脏链表持有的引用。
  root.reset();
  laddr_index_clear();
  clear_dirty();
  // 清除反向树位置和按日志序号持有的映射变化。
  backref_extents.clear();
  backref_entryrefs_by_seq.clear();
  // 最后释放干净缓存的驻留引用，此处没有等待设备写回。
  pinboard->clear();
  return close_ertr::now();
}

// 挂载时逐条判断增量是否仍有效，分别恢复分配关系与区间内容。
Cache::replay_delta_ret
Cache::replay_delta(
  journal_seq_t journal_seq,
  paddr_t record_base,
  const delta_info_t &delta,
  const journal_seq_t &dirty_tail,
  const journal_seq_t &alloc_tail,
  sea_time_point modify_time)
{
  LOG_PREFIX(Cache::replay_delta);
  assert(dirty_tail != JOURNAL_SEQ_NULL);
  // 需要维护反向映射时，分配恢复起点也必须有效。
  if (!can_drop_backref()) {
    assert(alloc_tail != JOURNAL_SEQ_NULL);
  }
  ceph_assert(modify_time != NULL_TIME);

  // FIXME: This is specific to the segmented implementation
  /* The journal may validly contain deltas for extents in
   * since released segments.  We can detect those cases by
   * checking whether the segment in question currently has a
   * sequence number > the current journal segment seq. We can
   * safetly skip these deltas because the extent must already
   * have been rewritten.
   */
  // 只有分段物理地址能通过当前段信息检测地址复用。
  if (delta.paddr.is_absolute_segmented()) {
    auto& seg_addr = delta.paddr.as_seg_paddr();
    auto seg_info = get_segment_info(seg_addr.get_segment_id());
    // 没有段提供者时无法用这项条件排除记录。
    if (seg_info) {
      auto delta_paddr_segment_seq = seg_info->seq;
      auto delta_paddr_segment_type = seg_info->type;
      // 段序号或用途任一不符都跳过，不能把旧增量写到复用该地址的新段。
      if (delta_paddr_segment_seq != delta.ext_seq ||
          delta_paddr_segment_type != delta.seg_type) {
        DEBUG("delta is obsolete, delta_paddr_segment_seq={},"
              " delta_paddr_segment_type={} -- {}",
              segment_seq_printer_t{delta_paddr_segment_seq},
              delta_paddr_segment_type,
              delta);
        return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	  std::make_pair(false, nullptr));
      }
    }
  }

  // 日志尾已由挂载流程处理，这里不产生恢复对象。
  if (delta.type == extent_types_t::JOURNAL_TAIL) {
    // this delta should have been dealt with during segment cleaner mounting
    return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
      std::make_pair(false, nullptr));
  }

  // replay alloc
  // 分配信息使用独立的日志尾，不受下面脏区间起点控制。
  if (delta.type == extent_types_t::ALLOC_INFO) {
    // 日志层仍可用分配记录过滤旧增量，省略反向引用只跳过缓存中的重建。
    if (can_drop_backref()) {
      return replay_delta_ertr::make_ready_future<
        std::pair<bool, CachedExtentRef>>(std::make_pair(false, nullptr));
    }

    // 只跳过严格早于分配尾的记录，等于尾部仍需应用。
    if (journal_seq < alloc_tail) {
      DEBUG("journal_seq {} < alloc_tail {}, don't replay {}",
	journal_seq, alloc_tail, delta);
      return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	std::make_pair(false, nullptr));
    }

    alloc_delta_t alloc_delta;
    // 解码出本批物理范围，逐项重建尚未并入树的分配或退役条目。
    decode(alloc_delta, delta.bl);
    backref_entry_refs_t backref_entries;
    for (auto &alloc_blk : alloc_delta.alloc_blk_ranges) {
      // 反向树自身的空间由挂载扫描重建，不写入普通反向索引。
      if (is_backref_node(alloc_blk.type)) {
	// On startup, BackrefManager::scan_mapped_space() will scan all
	// mappings and internal entries to rebuild the space management.
	// It's unnecessary to apply the alloc deltas of backref extents
	// to the cached backref entries and these deltas are only used
	// to skip invalid deltas for RBM backends.
	continue;
      }
      // 内联范围以记录数据起点为基准，外置范围必须已经是绝对地址。
      if (alloc_blk.paddr.is_record_relative()) {
	alloc_blk.paddr = record_base.add_relative(alloc_blk.paddr);
      } else {
        ceph_assert(alloc_blk.paddr.is_absolute());
      }
      DEBUG("replay alloc_blk {}~0x{:x} {}, journal_seq: {}",
	alloc_blk.paddr, alloc_blk.len, alloc_blk.laddr, journal_seq);
      backref_entries.emplace_back(
	backref_entry_t::create(alloc_blk));
    }
    // 同步恢复按地址查询与按序号裁剪的两套索引。
    commit_backref_entries(std::move(backref_entries), journal_seq);
    // 分配增量已处理但不对应单个缓存对象，因此成功标志可与空引用并存。
    return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
      std::make_pair(true, nullptr));
  }

  // replay dirty
  // 其余内容增量只需从脏日志尾开始恢复。
  if (journal_seq < dirty_tail) {
    DEBUG("journal_seq {} < dirty_tail {}, don't replay {}",
      journal_seq, dirty_tail, delta);
    return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
      std::make_pair(false, nullptr));
  }

  // 根有专用对象，每次应用后按这条记录重新定位脏链表位置。
  if (is_root_type(delta.type)) {
    TRACE("replay root delta at {} {}, remove extent ... -- {}, prv_root={}",
          journal_seq, record_base, delta, *root);
    ceph_assert(delta.paddr.is_root());
    // 先移除旧位置，避免在挂链状态下改变排序键。
    remove_extent(root, nullptr);
    // 用记录基址解析根中相对地址，根的恢复起点随本条更新。
    root->apply_delta_and_adjust_crc(record_base, delta.bl);
    root->dirty_from = journal_seq;
    root->state = CachedExtent::extent_state_t::DIRTY;
    root->version = 1; // shouldn't be 0 as a dirty extent
    DEBUG("replayed root delta at {} {}, add extent -- {}, root={}",
          journal_seq, record_base, delta, *root);
    // 沿用日志修改时间，重新登记物理索引和脏引用。
    root->set_modify_time(modify_time);
    add_extent(root);
    add_to_dirty(root, nullptr);
    return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
      std::make_pair(true, root));
  } else {
    ceph_assert(delta.paddr.is_absolute());
    // 后续增量只允许接在已缓存的前驱上，不能重新读盘拼接缺失的历史。
    auto _get_extent_if_cached = [this](paddr_t addr)
      -> get_extent_ertr::future<CachedExtentRef> {
      // replay is not included by the cache hit metrics
      auto ret = query_cache(addr);
      if (ret) {
        // 持有命中对象直到已有读写完成，再向重放返回该版本。
        return ret->wait_io().then([ret] {
          return ret;
        });
      } else {
        return seastar::make_ready_future<CachedExtentRef>();
      }
    };
    // 前驱版本为零才允许从盘上加载基块，其他版本只查启动索引。
    auto extent_fut = (delta.pversion == 0 ?
      do_get_caching_extent_by_type(
        delta.type,
        delta.paddr,
        delta.laddr,
        delta.length,
        [](CachedExtent &) {},
        [this, laddr=delta.laddr](CachedExtent &ext) {
          assert(ext.is_logical() == (laddr != L_ADDR_NULL));
          // 逻辑区间先补齐逻辑键，驻留管理器才能按该键追踪访问。
          if (ext.is_logical()) {
            // ExtentPinboardTwoQ requires the laddr is set for warm out queue.
            ext.cast<LogicalCachedExtent>()->set_laddr(laddr);
          }
          // replay is not included by the cache hit metrics
          touch_extent_fully(ext, nullptr, CACHE_HINT_TOUCH);
        },
        nullptr) :
      _get_extent_if_cached(
	delta.paddr)
    ).handle_error(
      // 基块读取的输入输出错误沿重放接口上报，其他错误触发断言。
      replay_delta_ertr::pass_further{},
      crimson::ct_error::assert_all(
	"Invalid error in Cache::replay_delta"
      )
    );
    return extent_fut.safe_then([=, this, &delta](auto extent) {
      // 后续增量找不到前驱时返回未应用，不构造缺少基准的版本。
      if (!extent) {
	DEBUG("replay extent is not present, so delta is obsolete at {} {} -- {}",
	      journal_seq, record_base, delta);
	assert(delta.pversion > 0);
	return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	  std::make_pair(false, nullptr));
      }

      DEBUG("replay extent delta at {} {} ... -- {}, prv_extent={}",
            journal_seq, record_base, delta, *extent);

      // 分段地址或不能原地重写的类型应与日志前驱严格衔接。
      if (delta.paddr.is_absolute_segmented() ||
	  !can_inplace_rewrite(delta.type)) {
	// 只有日志携带前值时才核对应用前内容。
	if (delta.prev_crc != CRC_NULL) {
	  ceph_assert_always(extent->last_committed_crc == delta.prev_crc);
	}
	assert(extent->version == delta.pversion);
	// 应用增量并调整校验值，再恢复日志中的修改时间。
	extent->apply_delta_and_adjust_crc(record_base, delta.bl);
	extent->set_modify_time(modify_time);
	// 有结果校验值时立即比对，不一致会中止恢复。
	if (delta.final_crc != CRC_NULL) {
	  ceph_assert_always(extent->last_committed_crc == delta.final_crc);
	}
      } else {
	// 随机块原地重写可能已改变磁盘基线，这里跳过逐条版本和校验值比对。
	// 使用环形日志时，重放方保留每个地址最后应用的结果校验值，扫描结束后统一核对。
	assert(delta.paddr.is_absolute_random_block());
	// see prepare_record(), inplace rewrite might cause version mismatch
	extent->apply_delta_and_adjust_crc(record_base, delta.bl);
	extent->set_modify_time(modify_time);
	// crc will be checked after journal replay is done
      }

      // 每次应用推进一版，首次变脏才记录恢复所需的最早序号。
      extent->version++;
      if (extent->version == 1) {
	extent->dirty_from = journal_seq;
        DEBUG("replayed extent delta at {} {}, become dirty -- {}, extent={}" ,
              journal_seq, record_base, delta, *extent);
      } else {
        DEBUG("replayed extent delta at {} {} -- {}, extent={}" ,
              journal_seq, record_base, delta, *extent);
      }
      // 将首次修改的区间移入脏链表，后续修改保持原位。
      mark_dirty(extent);
      return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	std::make_pair(true, extent));
    });
  }
}

// 为日志裁剪挑选早于目标序号的一批脏区间，实际重写由调用者安排。
Cache::get_next_dirty_extents_ret Cache::get_next_dirty_extents(
  Transaction &t,
  journal_seq_t seq,
  size_t max_bytes)
{
  LOG_PREFIX(Cache::get_next_dirty_extents);
  if (dirty.empty()) {
    DEBUGT("max_bytes={}B, seq={}, dirty is empty",
           t, max_bytes, seq);
  } else {
    DEBUGT("max_bytes={}B, seq={}, dirty_from={}",
           t, max_bytes, seq, dirty.begin()->get_dirty_from());
  }
  std::vector<CachedExtentRef> cand;
  size_t bytes_so_far = 0;
  // 按最早增量从旧到新扫描，字节预算在选择下一整块之前检查。
  for (auto i = dirty.begin();
       i != dirty.end() && bytes_so_far < max_bytes;
       ++i) {
    auto dirty_from = i->get_dirty_from();
    //dirty extents must be fully loaded
    assert(i->is_fully_loaded());
    // 此处要求候选已有有效日志位置，未定序号会直接中止。
    if (unlikely(dirty_from == JOURNAL_SEQ_NULL)) {
      ERRORT("got dirty extent with JOURNAL_SEQ_NULL -- {}", t, *i);
      ceph_abort();
    }
    // 目标序号本身不在本批，遇到它或更晚的项即可停止。
    if (dirty_from < seq) {
      TRACET("next extent -- {}", t, *i);
      // 若依赖顺序倒退，就不能安全地按队首推断日志尾。
      if (!cand.empty() && cand.back()->get_dirty_from() > dirty_from) {
	ERRORT("dirty extents are not ordered by dirty_from -- last={}, next={}",
               t, *cand.back(), *i);
        ceph_abort();
      }
      // 整块计入后才检查下一轮，因此最后一块可使总量超过预算。
      bytes_so_far += i->get_length();
      cand.push_back(&*i);
    } else {
      break;
    }
  }
  // 用独立引用保存候选和结果，异步等待期间不再持有链表迭代器。
  return seastar::do_with(
    std::move(cand),
    decltype(cand)(),
    [FNAME, this, &t](auto &cand, auto &ret) {
      return trans_intr::do_for_each(
	cand,
	[FNAME, this, &t, &ret](auto &ext) {
	  TRACET("waiting on extent -- {}", t, *ext);
	  // 等待当前区间的在途操作，并允许事务在继续前被中断。
	  return trans_intr::make_interruptible(
	    ext->wait_io()
	  ).then_interruptible([FNAME, this, ext, &t, &ret] {
	    // 等待期间可能已有新版本接替，失效的旧引用不再交给重写。
	    if (!ext->is_valid()) {
	      return;
	    }

	    DEBUGT("adding dirty extent {}", t, *ext);
	    // 根还须绑定到裁剪事务，已持有根时不允许再次走这条路径。
	    if (is_root_type(ext->get_type())) {
	      if (t.root) {
		assert(&*t.root == &*ext);
		ceph_assert(0 == "t.root would have to already be in the read set");
	      } else {
		assert(&*ext == &*root);
		t.root = root;
	      }
	    }
	    // 仅保留等待后仍有效的候选，全部处理完再移交给调用方。
	    ret.push_back(ext);
	  });
	}).then_interruptible([&ret] {
	  return std::move(ret);
	});
    });
}

// 为事务固定根视图，即便已取得引用也要等它的在途操作结束。
Cache::get_root_ret Cache::get_root(Transaction &t)
{
  LOG_PREFIX(Cache::get_root);
  // 重复访问沿用本事务的根，可能已经是写副本。
  if (t.root) {
    TRACET("root already on t -- {}", t, *t.root);
    return t.root->wait_io().then([&t] {
      return get_root_iertr::make_ready_future<RootBlockRef>(
	t.root);
    });
  } else {
    DEBUGT("root not on t -- {}", t, *root);
    // 首次访问记住当前根并登记读取，等待期间由回调保留这一版。
    t.root = root;
    t.add_to_read_set(root);
    return root->wait_io().then([root=root] {
      return get_root_iertr::make_ready_future<RootBlockRef>(
	root);
    });
  }
}

// 已知地址缺失时按运行时类型创建区间并发起整块读取。
Cache::get_extent_by_type_ret
Cache::_get_absent_extent_by_type(
  Transaction &t,
  extent_types_t type,
  paddr_t offset,
  laddr_t laddr,
  extent_len_t length,
  extent_init_func_t &&extent_init_func,
  uint32_t pin_crc)
{
  LOG_PREFIX(Cache::_get_absent_extent_by_type);

#ifndef NDEBUG
  {
    CachedExtentRef ret;
    auto r = t.get_extent(offset, &ret);
    if (r != Transaction::get_extent_ret::ABSENT) {
      SUBERRORT(seastore_cache, "unexpected non-absent extent {}", t, *ret);
      ceph_abort();
    }
    assert(!query_cache(offset));
  }
#endif

  const auto t_src = t.get_src();

  // partial read
  CachedExtentRef ret;
  // 类型决定读完后的解释方式，专用根不能通过普通物理地址读取。
  switch (type) {
  case extent_types_t::ROOT:
    ceph_assert(0 == "ROOT is never directly read");
    break;
  case extent_types_t::BACKREF_INTERNAL:
    ret = CachedExtent::make_cached_extent_ref<
      backref::BackrefInternalNode>(length);
    break;
  case extent_types_t::BACKREF_LEAF:
    ret = CachedExtent::make_cached_extent_ref<
      backref::BackrefLeafNode>(length);
    break;
  case extent_types_t::LADDR_INTERNAL:
    ret = CachedExtent::make_cached_extent_ref<
      lba::LBAInternalNode>(length);
    break;
  case extent_types_t::LADDR_LEAF:
    ret = CachedExtent::make_cached_extent_ref<
      lba::LBALeafNode>(length);
    break;
  case extent_types_t::ROOT_META:
    ret = CachedExtent::make_cached_extent_ref<
      RootMetaBlock>(length);
    break;
  case extent_types_t::OMAP_INNER:
    ret = CachedExtent::make_cached_extent_ref<
      omap_manager::OMapInnerNode>(length);
    break;
  case extent_types_t::OMAP_LEAF:
    ret = CachedExtent::make_cached_extent_ref<
      omap_manager::OMapLeafNode>(length);
    break;
  case extent_types_t::COLL_BLOCK:
    ret = CachedExtent::make_cached_extent_ref<
      collection_manager::FlatCollectionNode>(length);
    break;
  case extent_types_t::ONODE_BLOCK_STAGED:
    ret = CachedExtent::make_cached_extent_ref<
      onode::SeastoreNodeExtent>(length);
    break;
  case extent_types_t::OBJECT_DATA_BLOCK:
    ret = CachedExtent::make_cached_extent_ref<ObjectDataBlock>(length);
    break;
  case extent_types_t::TEST_BLOCK:
    ret = CachedExtent::make_cached_extent_ref<TestBlock>(length);
    break;
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    ret = CachedExtent::make_cached_extent_ref<TestBlockPhysical>(length);
    break;
  case extent_types_t::LOG_NODE:
    ret = CachedExtent::make_cached_extent_ref<
      log_manager::LogNode>(length);
    break;
  // 没有具体区间类型就不能选择读取后的解析逻辑。
  case extent_types_t::NONE:
    ceph_assert(0 == "NONE is an invalid extent type");
    break;
  default:
    ceph_assert(0 == "impossible");
  }
  // 此处只建立干净对象及地址，实际内容仍待设备读取。
  ret->init(CachedExtent::extent_state_t::CLEAN,
	    offset,
	    PLACEMENT_HINT_NULL,
	    NULL_GENERATION,
	    nullptr,
	    write_policy_t::WRITE_BACK);
  DEBUGT("{} length=0x{:x} is absent, add extent ... -- {}",
    t, type, length, *ret);
  // 先登记对象并执行调用者提供的初始化，再交给事务跟踪。
  add_extent(ret);
  extent_init_func(*ret);
  cache_access_stats_t& access_stats = get_by_ext(
    get_by_src(stats.access_by_src_ext, t_src),
    type);
  ++access_stats.load_absent;
  ++stats.access.load_absent;
  // 在异步让出之前登记读者和缓存访问，便于发现期间发生的失效。
  t.add_to_read_set(CachedExtentRef(ret));
  touch_extent_fully(*ret, &t_src, t.get_cache_hint());
  // 按整块长度读取并传入映射校验值，成功后才为逻辑对象设置地址。
  return trans_intr::make_interruptible(
    read_extent(std::move(ret), 0, length, &t_src, pin_crc
    ).safe_then([laddr](auto extent) {
      if (extent->is_logical()) {
	extent->template cast<LogicalCachedExtent>()->set_laddr(laddr);
      }
      return extent;
    })
  );
}

// 将运行时类型转成具体读取模板，初始化和每次命中的回调分别移交。
Cache::get_extent_ertr::future<CachedExtentRef>
Cache::do_get_caching_extent_by_type(
  extent_types_t type,
  paddr_t offset,
  laddr_t laddr,
  extent_len_t length,
  extent_init_func_t &&extent_init_func,
  extent_init_func_t &&on_cache,
  const Transaction::src_t* p_src)
{
  switch (type) {
  // 根只能经根视图访问，不能从普通设备地址装入。
  case extent_types_t::ROOT:
    ceph_assert(0 == "ROOT is never directly read");
    return get_extent_ertr::make_ready_future<CachedExtentRef>();
  case extent_types_t::BACKREF_INTERNAL:
    return do_get_caching_extent<backref::BackrefInternalNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      // 分离具体类型指针后由基类引用接管原计数，后续分支同理。
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::BACKREF_LEAF:
    return do_get_caching_extent<backref::BackrefLeafNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::LADDR_INTERNAL:
    return do_get_caching_extent<lba::LBAInternalNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::LADDR_LEAF:
    return do_get_caching_extent<lba::LBALeafNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::ROOT_META:
    return do_get_caching_extent<RootMetaBlock>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::OMAP_INNER:
    return do_get_caching_extent<omap_manager::OMapInnerNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::OMAP_LEAF:
    return do_get_caching_extent<omap_manager::OMapLeafNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::COLL_BLOCK:
    return do_get_caching_extent<collection_manager::FlatCollectionNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::ONODE_BLOCK_STAGED:
    return do_get_caching_extent<onode::SeastoreNodeExtent>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::OBJECT_DATA_BLOCK:
    return do_get_caching_extent<ObjectDataBlock>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::TEST_BLOCK:
    return do_get_caching_extent<TestBlock>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    return do_get_caching_extent<TestBlockPhysical>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::LOG_NODE:
    return do_get_caching_extent<log_manager::LogNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  // 空标签不能指定有效的缓存对象，按调用契约错误终止。
  case extent_types_t::NONE: {
    ceph_assert(0 == "NONE is an invalid extent type");
    return get_extent_ertr::make_ready_future<CachedExtentRef>();
  }
  default:
    ceph_assert(0 == "impossible");
    return get_extent_ertr::make_ready_future<CachedExtentRef>();
  }
}

cache_stats_t Cache::get_stats(
  bool report_detail, double seconds) const
{
  LOG_PREFIX(Cache::get_stats);

  cache_stats_t ret;
  pinboard->get_stats(ret, report_detail, seconds);

  /*
   * dirty stats
   * rewrite stats
   * index stats
   * access stats
   */

  ret.dirty_sizes = cache_size_stats_t{stats.dirty_bytes, dirty.size()};
  ret.dirty_io = stats.dirty_io;
  ret.dirty_io.minus(last_dirty_io);
  ret.access = stats.access;
  ret.access.minus(last_access);

  if (report_detail && seconds != 0) {
    counter_by_src_t<counter_by_extent_t<dirty_io_stats_t> >
      _trans_io_by_src_ext = stats.dirty_io_by_src_ext;
    counter_by_src_t<dirty_io_stats_t> trans_io_by_src;
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      auto& io_by_ext = get_by_src(_trans_io_by_src_ext, src);
      const auto& last_io_by_ext = get_by_src(last_dirty_io_by_src_ext, src);
      auto& trans_io_per_src = get_by_src(trans_io_by_src, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        auto& extent_io = get_by_ext(io_by_ext, ext);
        const auto& last_extent_io = get_by_ext(last_io_by_ext, ext);
        extent_io.minus(last_extent_io);
        trans_io_per_src.add(extent_io);
      }
    }

    std::ostringstream oss;
    oss << "\ndirty total" << ret.dirty_sizes;
    cache_size_stats_t data_sizes;
    cache_size_stats_t mdat_sizes;
    cache_size_stats_t phys_sizes;
    for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
      auto ext = static_cast<extent_types_t>(_ext);
      const auto& extent_sizes = get_by_ext(stats.dirty_sizes_by_ext, ext);

      if (is_data_type(ext)) {
        data_sizes.add(extent_sizes);
      } else if (is_logical_metadata_type(ext)) {
        mdat_sizes.add(extent_sizes);
      } else if (is_physical_type(ext)) {
        phys_sizes.add(extent_sizes);
      }
    }
    oss << "\n  data" << data_sizes
        << "\n  mdat" << mdat_sizes
        << "\n  phys" << phys_sizes;

    oss << "\ndirty io: "
        << dirty_io_stats_printer_t{seconds, ret.dirty_io};
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      const auto& trans_io_per_src = get_by_src(trans_io_by_src, src);
      if (trans_io_per_src.is_empty()) {
        continue;
      }
      dirty_io_stats_t data_io;
      dirty_io_stats_t mdat_io;
      dirty_io_stats_t phys_io;
      const auto& io_by_ext = get_by_src(_trans_io_by_src_ext, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        const auto& extent_io = get_by_ext(io_by_ext, ext);
        if (is_data_type(ext)) {
          data_io.add(extent_io);
        } else if (is_logical_metadata_type(ext)) {
          mdat_io.add(extent_io);
        } else if (is_physical_type(ext)) {
          phys_io.add(extent_io);
        }
      }
      oss << "\n  " << src << ": "
          << dirty_io_stats_printer_t{seconds, trans_io_per_src}
          << "\n    data: "
          << dirty_io_stats_printer_t{seconds, data_io}
          << "\n    mdat: "
          << dirty_io_stats_printer_t{seconds, mdat_io}
          << "\n    phys: "
          << dirty_io_stats_printer_t{seconds, phys_io};
    }

    constexpr const char* dfmt = "{:.2f}";
    rewrite_stats_t _trim_rewrites = stats.trim_rewrites;
    _trim_rewrites.minus(last_trim_rewrites);
    rewrite_stats_t _reclaim_rewrites = stats.reclaim_rewrites;
    _reclaim_rewrites.minus(last_reclaim_rewrites);
    rewrite_stats_t _promote_rewrites = stats.promote_rewrites;
    _promote_rewrites.minus(last_promote_rewrites);
    rewrite_stats_t _demote_rewrites = stats.demote_rewrites;
    _demote_rewrites.minus(last_demote_rewrites);
    oss << "\nrewrite trim ndirty="
        << fmt::format(dfmt, _trim_rewrites.num_n_dirty/seconds)
        << "ps, dirty="
        << fmt::format(dfmt, _trim_rewrites.num_dirty/seconds)
        << "ps, dversion="
        << fmt::format(dfmt, _trim_rewrites.get_avg_version())
        << "; reclaim ndirty="
        << fmt::format(dfmt, _reclaim_rewrites.num_n_dirty/seconds)
        << "ps, dirty="
        << fmt::format(dfmt, _reclaim_rewrites.num_dirty/seconds)
        << "ps, dversion="
        << fmt::format(dfmt, _reclaim_rewrites.get_avg_version())
        << "; promote ndirty="
        << fmt::format(dfmt, _promote_rewrites.num_n_dirty/seconds)
        << "ps, dirty="
        << fmt::format(dfmt, _promote_rewrites.num_dirty/seconds)
        << "ps, dversion="
        << fmt::format(dfmt, _promote_rewrites.get_avg_version())
        << "; demote ndirty="
        << fmt::format(dfmt, _demote_rewrites.num_n_dirty/seconds)
        << "ps, dirty="
        << fmt::format(dfmt, _demote_rewrites.num_dirty/seconds)
        << "ps, dversion="
        << fmt::format(dfmt, _demote_rewrites.get_avg_version());

    oss << "\ncache total"
        << cache_size_stats_t{extents_index.get_bytes(), extents_index.size()};

    counter_by_src_t<counter_by_extent_t<cache_access_stats_t> >
      _access_by_src_ext = stats.access_by_src_ext;
    counter_by_src_t<cache_access_stats_t> access_by_src;
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      cache_access_stats_t& trans_access = get_by_src(access_by_src, src);
      auto& access_by_ext = get_by_src(_access_by_src_ext, src);
      const auto& last_access_by_ext = get_by_src(last_access_by_src_ext, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        cache_access_stats_t& extent_access = get_by_ext(access_by_ext, ext);
        const auto& last_extent_access = get_by_ext(last_access_by_ext, ext);
        extent_access.minus(last_extent_access);
        trans_access.add(extent_access);
      }
    }
    oss << "\naccess: total"
        << cache_access_stats_printer_t{seconds, ret.access};
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      const auto& trans_access = get_by_src(access_by_src, src);
      if (trans_access.is_empty()) {
        continue;
      }
      cache_access_stats_t data_access;
      cache_access_stats_t mdat_access;
      cache_access_stats_t phys_access;
      const auto& access_by_ext = get_by_src(_access_by_src_ext, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        const auto& extent_access = get_by_ext(access_by_ext, ext);
        if (is_data_type(ext)) {
          data_access.add(extent_access);
        } else if (is_logical_metadata_type(ext)) {
          mdat_access.add(extent_access);
        } else if (is_physical_type(ext)) {
          phys_access.add(extent_access);
        }
      }
      oss << "\n  " << src << ": "
          << cache_access_stats_printer_t{seconds, trans_access}
          << "\n    data"
          << cache_access_stats_printer_t{seconds, data_access}
          << "\n    mdat"
          << cache_access_stats_printer_t{seconds, mdat_access}
          << "\n    phys"
          << cache_access_stats_printer_t{seconds, phys_access};
    }

    INFO("{}", oss.str());

    last_dirty_io_by_src_ext = stats.dirty_io_by_src_ext;
    last_trim_rewrites = stats.trim_rewrites;
    last_reclaim_rewrites = stats.reclaim_rewrites;
    last_promote_rewrites = stats.promote_rewrites;
    last_demote_rewrites = stats.demote_rewrites;
    last_cache_absent_by_src = stats.cache_absent_by_src;
    last_access_by_src_ext = stats.access_by_src_ext;
  }

  last_dirty_io = stats.dirty_io;
  last_access = stats.access;

  return ret;
}

}
