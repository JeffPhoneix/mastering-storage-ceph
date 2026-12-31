// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "seastore.h"

#include <algorithm>
#include <functional>
#include <string_view>

#include <boost/algorithm/string/trim.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>

#include <seastar/core/file.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/shared_mutex.hh>
#include <seastar/core/sleep.hh>

#include "common/JSONFormatter.h"
#include "common/safe_io.h"
#include "include/stringify.h"
#include "include/uuid_fmt.h"
#include "os/Transaction.h"
#include "osd/osd_types_fmt.h"

#include "crimson/common/buffer_io.h"

#include "crimson/os/futurized_collection.h"

#include "crimson/os/seastore/backref_manager.h"
#include "crimson/os/seastore/async_cleaner.h"
#include "crimson/os/seastore/collection_manager/flat_collection_manager.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/fltree_onode_manager.h"
#include "crimson/os/seastore/omap_manager/btree/btree_omap_manager.h"
#include "crimson/os/seastore/onode_manager.h"
#include "crimson/os/seastore/object_data_handler.h"
#include "crimson/os/seastore/omap_manager/log/log_manager.h"

using crimson::common::local_conf;

template <> struct fmt::formatter<crimson::os::seastore::op_type_t>
  : fmt::formatter<std::string_view> {
  using op_type_t =  crimson::os::seastore::op_type_t;
  // parse is inherited from formatter<string_view>.
  template <typename FormatContext>
  auto format(op_type_t op, FormatContext& ctx) const {
    std::string_view name = "unknown";
    switch (op) {
      case op_type_t::DO_TRANSACTION:
      name = "do_transaction";
      break;
    case op_type_t::READ:
      name = "read";
      break;
    case op_type_t::GET_ATTR:
      name = "get_attr";
      break;
    case op_type_t::GET_ATTRS:
      name = "get_attrs";
      break;
    case op_type_t::STAT:
      name = "stat";
      break;
    case op_type_t::OMAP_GET_VALUES:
      name = "omap_get_values";
      break;
    case op_type_t::OMAP_ITERATE:
      name = "omap_iterate";
      break;
    case op_type_t::MAX:
      name = "unknown";
      break;
    }
    return formatter<string_view>::format(name, ctx);
  }
};

SET_SUBSYS(seastore);

namespace crimson::os::seastore {

namespace {
// Estimate of the space a writer may consume, reserved before it takes the
// writer gate (see writer_gate_t) since the exact usage is only known once
// the transaction is built. What it misses is handled in
// TransactionManager::submit_transaction().
// Per op, allow for the metadata extents it may write (split nodes).
// 写批用编码长度和操作数估算空间，建库和根元数据写入各按一次操作计。
io_usage_t estimate_writer_usage(std::size_t bytes, std::size_t ops)
{
  // 每个操作另留 16 KiB 给节点分裂等元数据开销。
  constexpr std::size_t METADATA_PER_OP = 16 << 10;
  const std::size_t usage_bytes = bytes + ops * METADATA_PER_OP;
  io_usage_t usage;
  // 同一估值分别用于日志内联空间和主清理器的空间检查。
  usage.inline_usage = usage_bytes;
  usage.cleaner_usage.main_usage = usage_bytes;
  // 冷层预算保持为零，提交时再按延迟分配结果尝试补足。
  return usage;
}

} // anonymous namespace

using crimson::os::seastore::omap_manager::BtreeOMapManager;
using crimson::os::seastore::log_manager::LogManager;

// 生产工厂用根目录下的独立文件保存启动时就要读取的元数据。
class FileMDStore final : public SeaStore::MDStore {
  // 持有目录名副本，异步访问时不依赖工厂参数的寿命。
  std::string root;
public:
  // 每个实例只服务一个存储目录。
  FileMDStore(const std::string& root) : root(root) {}

  // 将一个元数据键写成以换行结尾的文本文件。
  write_meta_ret write_meta(
    const std::string& key, const std::string& value) final {
    // 键直接充当根目录下的文件名。
    std::string path = fmt::format("{}/{}", root, key);
    ceph::bufferlist bl;
    bl.append(value + "\n");
    // 移交缓冲区并把文件写入的完成状态传给调用者。
    return crimson::write_file(std::move(bl), path);
  }

  // 读取首行，借助可选值区分文件不存在与首行为空。
  read_meta_ret read_meta(const std::string& key) final {
    std::string path = fmt::format("{}/{}", root, key);
    // 先查路径是否存在，回调按值保存路径以跨过等待点。
    return seastar::file_exists(
      path
    ).then([path] (bool exist) {
      // 只有存在的文件才进入实际读取，读取失败仍由异步链传播。
      if (exist) {
	return crimson::read_file(path)
	  .then([] (auto tmp_buf) {
	    // 按缓冲区长度复制数据，不要求文件带字符串结束符。
	    std::string v = {tmp_buf.get(), tmp_buf.size()};
	    std::size_t pos = v.find("\n");
	    // 找不到换行时保留全部内容。
	    std::string str = v.substr(0, pos);
	    return seastar::make_ready_future<std::optional<std::string>>(str);
	  });
      } else {
	// 上层据此返回缺键状态并决定是否初始化。
	return seastar::make_ready_future<std::optional<std::string>>(std::nullopt);
      }
    });
  }
};

using crimson::common::get_conf;

// 每个核按本地槽号绑定设备分片，即使末尾有空槽也统一构造。
SeaStore::Shard::Shard(
  std::string root,
  Device* device,
  std::vector<Device*> &cache_devs,
  std::vector<Device*> &data_devs,
  bool is_test,
  uint32_t store_shard_nums,
  store_index_t store_index)
  :root(root),
   // 保存写入和补零检查使用的对象字节上限。
   max_object_size(
     get_conf<uint64_t>("seastore_default_max_object_size")),
   is_test(is_test),
   // 限流器按并发事务名额计数，空间预算另向事务管理器申请。
   throttler(
      get_conf<uint64_t>("seastore_max_concurrent_transactions")),
   store_index(store_index)
{
  // 分别读取批内事务数和字节数限制。
  batch_max_txns = get_conf<uint64_t>("seastore_batch_max_txns");
  batch_max_bytes = get_conf<Option::size_t>("seastore_batch_max_bytes");
  // 标记超出磁盘分片总数的槽位，挂载时据此跳过管理器初始化。
  if (store_active = is_shard_store_active(store_index, store_shard_nums); !store_active) {
    LOG_PREFIX(SeaStore::Shard::Shard);
    INFO("store_index {} is out of range - inactivating this store shard, store_shard_nums {}", store_index, store_shard_nums);
  }

  // 主设备必须已在设备发现阶段选定。
  ceph_assert(device);
  // 设备所有权仍在外层，这里只借用当前槽对应的设备视图。
  primary_device = &(device->get_sharded_device(store_index));
  // 为缓存层收集同一槽号的设备，供放置管理器分组。
  for (auto &dev : cache_devs) {
    cache_devices.emplace_back(&(dev->get_sharded_device(store_index)));
  }
  // 数据层单独传递，允许两层使用不同后端。
  for (auto &dev : data_devs) {
    data_devices.emplace_back(&(dev->get_sharded_device(store_index)));
  }

  register_metrics(store_index);
}

// 接管元数据存储，设备和各核服务留到启动时创建。
SeaStore::SeaStore(
  const std::string& root,
  MDStoreRef mdstore)
  : root(root),
    mdstore(std::move(mdstore))
{
  // 先按当前核数初始化，已有存储随后从设备恢复分片数。
  store_shard_nums = seastar::this_smp_shard_count();
}

SeaStore::~SeaStore() = default;

void SeaStore::Shard::register_metrics(store_index_t store_index)
{
  if(!store_active) {
    return;
  }
  namespace sm = seastar::metrics;
  using op_type_t = crimson::os::seastore::op_type_t;
  std::pair<op_type_t, sm::label_instance> labels_by_op_type[] = {
    {op_type_t::DO_TRANSACTION,   sm::label_instance("latency", "DO_TRANSACTION")},
    {op_type_t::READ,             sm::label_instance("latency", "READ")},
    {op_type_t::GET_ATTR,         sm::label_instance("latency", "GET_ATTR")},
    {op_type_t::GET_ATTRS,        sm::label_instance("latency", "GET_ATTRS")},
    {op_type_t::STAT,             sm::label_instance("latency", "STAT")},
    {op_type_t::OMAP_GET_VALUES,  sm::label_instance("latency", "OMAP_GET_VALUES")},
    {op_type_t::OMAP_ITERATE,     sm::label_instance("latency", "OMAP_ITERATE")},
  };

  for (auto& hist : stats.op_lat) {
    hist.buckets.resize(lat_hist_bounds_ms.size());
    for (std::size_t i = 0; i < lat_hist_bounds_ms.size(); ++i) {
      hist.buckets[i].upper_bound = lat_hist_bounds_ms[i];
      hist.buckets[i].count = 0;
    }
  }

  for (auto& [op_type, label] : labels_by_op_type) {
    auto desc = fmt::format("latency of seastore operation (optype={})",
                            op_type);
    metrics.add_group(
      "seastore",
      {
        sm::make_histogram(
          "op_lat", [this, op_type=op_type] {
            return get_latency(op_type);
          },
          sm::description(desc),
          {label, sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
      }
    );
  }

  std::pair<txn_stage_t, sm::label_instance> labels_by_stage[] = {
    {txn_stage_t::THROTTLER_WAIT,        sm::label_instance("stage", "throttler_wait")},
    {txn_stage_t::WRITER_RESERVE,        sm::label_instance("stage", "writer_reserve")},
    {txn_stage_t::WRITER_GATE_WAIT,      sm::label_instance("stage", "writer_gate_wait")},
    {txn_stage_t::BUILD,                 sm::label_instance("stage", "build")},
    {txn_stage_t::BUILD_GET_ONODE,       sm::label_instance("stage", "build_get_onode")},
    {txn_stage_t::SUBMIT_TOTAL,          sm::label_instance("stage", "submit_total")},
    {txn_stage_t::SUBMIT_RESERVE,        sm::label_instance("stage", "submit_reserve")},
    {txn_stage_t::SUBMIT_OOL_WRITE,      sm::label_instance("stage", "submit_ool_write")},
    {txn_stage_t::SUBMIT_LBA_UPDATE,     sm::label_instance("stage", "submit_lba_update")},
    {txn_stage_t::SUBMIT_PREPARE_ENTER,  sm::label_instance("stage", "submit_prepare_enter")},
    {txn_stage_t::SUBMIT_PREPARE_RECORD, sm::label_instance("stage", "submit_prepare_record")},
    {txn_stage_t::SUBMIT_JOURNAL,        sm::label_instance("stage", "submit_journal")},
    {txn_stage_t::QUEUE_WAIT,            sm::label_instance("stage", "queue_wait")},
  };
  // Three tiers of the same per-stage histograms
  std::pair<std::array<seastar::metrics::histogram, STAGE_MAX>*, const char*>
    tail_tiers[] = {
      {&stats.stage_lat,           "all"},
      {&stats.stage_lat_slow,      "slow"},
      {&stats.stage_lat_very_slow, "very_slow"},
    };
  for (auto& [arr_ptr, tail] : tail_tiers) {
    for (auto& [stage, label] : labels_by_stage) {
      auto idx = static_cast<std::size_t>(stage);
      auto& hist = (*arr_ptr)[idx];
      hist.buckets.resize(STAGE_LAT_BUCKETS_MS.size());
      for (std::size_t i = 0; i < STAGE_LAT_BUCKETS_MS.size(); ++i) {
        hist.buckets[i].upper_bound = STAGE_LAT_BUCKETS_MS[i];
        hist.buckets[i].count = 0;
      }
      metrics.add_group(
        "seastore",
        {
          sm::make_histogram(
            "do_transaction_stage_lat",
            [arr_ptr, idx]() -> seastar::metrics::histogram& {
              return (*arr_ptr)[idx];
            },
            sm::description("per-stage latency (milliseconds) of do_transaction"),
            {label,
             sm::label_instance("tail", tail),
             sm::label_instance("shard_store_index", std::to_string(store_index))}
          )
        }
      );
    }
  }

  metrics.add_group(
    "onode_tree",
    {
      sm::make_counter(
        "onode_lookups",
        [this] { return stats.onode_lookups; },
        sm::description("onode-tree find + insert search"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_lookup_nodes",
        [this] { return stats.onode_lookup_nodes; },
        sm::description("nodes searched across onode-tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_lookup_str_cmp_count",
        [this] { return stats.onode_str_cmp_count; },
        sm::description("ns/oid key comparisons during onode-tree ops"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_inserts",
        [this] { return stats.onode_inserts; },
        sm::description("onode-tree key inserts"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_updates",
        [this] { return stats.onode_updates; },
        sm::description("onode-tree value updates"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_erases",
        [this] { return stats.onode_erases; },
        sm::description("onode-tree key erases"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_gauge(
        "onode_extents_delta",
        [this] { return stats.onode_extents_delta; },
        sm::description("net onode-tree extents added(+)/removed(-)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );

  metrics.add_group(
    "seastore",
    {
      sm::make_gauge(
	"concurrent_transactions",
	[this] {
	  return throttler.get_current();
	},
  sm::description("transactions that are running inside seastore"),
  {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_gauge(
	"pending_transactions",
	[this] {
	  return throttler.get_pending();
	},
  sm::description("transactions waiting to get "
		        "through seastore's throttler"),
  {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "read_txns",
        [this] { return shard_stats.read_num; },
        sm::description("READ transactions started; restarts are "
                        "read_attempts - read_txns"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "read_attempts",
        [this] { return shard_stats.repeat_read_num; },
        sm::description("READ transaction attempts including the first; "
                        "a restart happens when an extent a reader used "
                        "was invalidated by a writer"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "writer_ungated_commits",
        [this] { return shard_stats.writer_ungated_commits; },
        sm::description("writers that committed without holding the "
                        "writer gate (should stay 0 outside of tests)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "writer_overcommits",
        [this] { return shard_stats.writer_overcommits; },
        sm::description("writers whose usage exceeded the reservation taken "
                        "before the writer gate and was not available "
                        "right away"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "attr_inline",
        [this] { return stats.oi_inline; },
        sm::description("attributes stored in the onode's inline slot"),
        {sm::label_instance("shard_store_index", std::to_string(store_index)),
         sm::label_instance("attr", "oi")}
      ),
      sm::make_counter(
        "attr_overflow",
        [this] { return stats.oi_overflow; },
        sm::description("attributes too large for the inline slot, "
                        "stored in the xattr omap tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index)),
         sm::label_instance("attr", "oi")}
      ),
      sm::make_counter(
        "attr_inline",
        [this] { return stats.ss_inline; },
        sm::description("attributes stored in the onode's inline slot"),
        {sm::label_instance("shard_store_index", std::to_string(store_index)),
         sm::label_instance("attr", "ss")}
      ),
      sm::make_counter(
        "attr_overflow",
        [this] { return stats.ss_overflow; },
        sm::description("attributes too large for the inline slot, "
                        "stored in the xattr omap tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index)),
         sm::label_instance("attr", "ss")}
      )
    }
  );

  stats.xattr_tree_kv_size.buckets.resize(XATTR_KV_SIZE_BUCKETS.size());
  for (std::size_t i = 0; i < XATTR_KV_SIZE_BUCKETS.size(); ++i) {
    stats.xattr_tree_kv_size.buckets[i].upper_bound = XATTR_KV_SIZE_BUCKETS[i];
    stats.xattr_tree_kv_size.buckets[i].count = 0;
  }
  metrics.add_group(
    "seastore",
    {
      sm::make_counter(
        "xattr_set_ops",
        [this] { return stats.xattr_set_ops; },
        sm::description("setattr and setattrs transaction ops, "
                        "counted again on a conflict replay"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_rm_ops",
        [this] { return stats.xattr_rm_ops; },
        sm::description("rmattr and rmattrs transaction ops, "
                        "counted again on a conflict replay"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_change_count",
        [this] { return stats.xattr_change_count; },
        sm::description("setattr, setattrs, rmattr and rmattrs ops that "
                        "completed; the count of xattr_change_usec "
                        "(like the classic chgattr_lat)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_change_usec",
        [this] { return stats.xattr_change_usec; },
        sm::description("total time (microseconds) to apply setattr, "
                        "setattrs, rmattr and rmattrs ops in the transaction "
                        "build, including waits for extent reads"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_tree_set_records",
        [this] { return stats.xattr_tree_set_records; },
        sm::description("attributes written to the xattr omap tree "
                        "(not the inline OI and SnapSet)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_tree_set_bytes",
        [this] { return stats.xattr_tree_set_bytes; },
        sm::description("key + value bytes written to the xattr omap tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_histogram(
        "xattr_tree_kv_size",
        [this]() -> seastar::metrics::histogram& {
          return stats.xattr_tree_kv_size;
        },
        sm::description("size (bytes) of key + value of each attribute "
                        "written to the xattr omap tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );

  stats.batch_txns.buckets.resize(BATCH_TXNS_BUCKETS.size());
  for (std::size_t i = 0; i < BATCH_TXNS_BUCKETS.size(); ++i) {
    stats.batch_txns.buckets[i].upper_bound = BATCH_TXNS_BUCKETS[i];
    stats.batch_txns.buckets[i].count = 0;
  }
  stats.batch_bytes.buckets.resize(BATCH_BYTES_BUCKETS.size());
  for (std::size_t i = 0; i < BATCH_BYTES_BUCKETS.size(); ++i) {
    stats.batch_bytes.buckets[i].upper_bound = BATCH_BYTES_BUCKETS[i];
    stats.batch_bytes.buckets[i].count = 0;
  }
  metrics.add_group(
    "seastore",
    {
      sm::make_histogram(
        "batch_txns",
        [this]() -> seastar::metrics::histogram& {
          return stats.batch_txns;
        },
        sm::description("number of client transactions merged into each "
                        "batch committed by the shard (sample_count is the "
                        "number of batches, sample_sum the transactions)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_histogram(
        "batch_bytes",
        [this]() -> seastar::metrics::histogram& {
          return stats.batch_bytes;
        },
        sm::description("encoded size (bytes) of each batch committed by "
                        "the shard"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );
}

// 区分首次格式化和重新打开，决定设备应启动多少个存储分片。
seastar::future<> SeaStore::get_shard_nums(Device &device)
{
  LOG_PREFIX(SeaStore::get_shard_nums);
  // 只检查完成标记是否存在，不解析其文本值。
  auto tuple = co_await read_meta("mkfs_done");
  auto [done, value] = tuple;
  // 没有标记时采用本次运行的核数，跳过盘上布局读取。
  if (done == -1) {
    INFO("seastore not mkfs yet");
    store_shard_nums = seastar::this_smp_shard_count();
    co_return;
  } else {
    INFO("seastore mkfs done");
    // 已格式化的设备提供原分片数，读取出错在此视为不可恢复。
    auto shard_nums = co_await device.get_shard_nums(
      ).handle_error(
        crimson::ct_error::assert_all(
          "Invalid error in device.get_shard_nums"
      ));
    INFO("seastore shard nums {}", shard_nums);
    store_shard_nums = shard_nums;
    // 开启严格匹配后禁止通过多槽或空槽适配核数变化。
    if (crimson::common::get_conf<bool>(
      "seastore_require_partition_count_match_reactor_count")) {
      INFO("seastore doesn't allow shard change");
      // 发现布局不匹配就终止启动，避免继续创建分片服务。
      if (store_shard_nums != seastar::this_smp_shard_count()) {
        INFO("seastore shards {} do not match seastar::smp {}",
          store_shard_nums, seastar::this_smp_shard_count());
        ceph_abort_msg("seastore_require_partition_count_match_reactor_count"
                       " is true, seastore shards do not match seastar::smp");
      }
    }
    co_return;
  }
}

// 为每个核分配相同数量的槽，最后一组可能只有部分核活跃。
seastar::future<> SeaStore::shard_stores_start(bool is_test)
{
  LOG_PREFIX(SeaStore::shard_stores_start);
  // 向上取整，使磁盘分片多于核数时一个核也能承载多个分片。
  auto num_shard_services =
    (store_shard_nums + seastar::this_smp_shard_count() - 1 ) /
      seastar::this_smp_shard_count();
  INFO("store_shard_nums={} seastar::smp={}, num_shard_services={}, "
    "cache_devices: {}, data_devices: {}",
    store_shard_nums, seastar::this_smp_shard_count(), num_shard_services,
    cache_devices.size(), data_devices.size());

  // 提取两组借用指针，跨核构造时无需转移设备所有权。
  std::vector<Device*> cache_devs;
  for (auto &dev : cache_devices) {
    cache_devs.emplace_back(dev.get());
  }
  std::vector<Device*> data_devs;
  for (auto &dev : data_devices) {
    data_devs.emplace_back(dev.get());
  }
  // 等所有核完成本地容器构造后才结束启动阶段。
  return shard_stores.start(
    num_shard_services,
    root,
    primary_device,
    cache_devs,
    data_devs,
    is_test,
    store_shard_nums);
}

// 停止各核容器并释放其中持有的分片实例。
seastar::future<> SeaStore::shard_stores_stop()
{
  LOG_PREFIX(SeaStore::shard_stores_stop);
  INFO("stopping shard stores");
  return shard_stores.stop();
}

// seastore_spdk_transport_id names a single NVMe namespace and the device
// factories ignore the device path while it is set, so every device would be
// opened on that same namespace. Refuse a second device rather than let it
// alias, and overwrite, the first one.
// 使用显式 SPDK 传输地址时，缓存和数据设备合计只能有一个。
static void check_spdk_single_device(std::size_t existing_devices)
{
  // 仅在已有设备且配置了传输地址时拒绝新增设备。
  if (existing_devices > 0 &&
      !get_conf<std::string>("seastore_spdk_transport_id").empty()) {
    throw std::invalid_argument(
      "seastore_spdk_transport_id is set: SPDK supports a single device, "
      "secondary devices are not supported");
  }
}

// 创建默认缓存设备并让编号零承担主设备职责。
seastar::future<> SeaStore::create_cache_device(
  std::string &cache_dev_path,
  device_type_t dtype,
  backend_type_t btype)
{
  // 在创建目录前拒绝不支持的多设备组合。
  check_spdk_single_device(cache_devices.size() + data_devices.size());
  co_await seastar::make_directory(cache_dev_path);
  // 新目录中的默认设备使用固定文件名和编号零。
  std::string path = fmt::format("{}/block", cache_dev_path);
  DeviceRef cache_dev = co_await Device::make_device(path, dtype, btype, 0);
  ceph_assert(cache_dev);
  auto *p_cache_dev = cache_dev.get();
  // 先把所有权交给设备列表，再通过借用指针启动分片。
  cache_devices.emplace_back(std::move(cache_dev));
  // 分片数必须在设备启动前确定。
  co_await get_shard_nums(*p_cache_dev);
  co_await p_cache_dev->start(store_shard_nums);
  primary_device = p_cache_dev;
}

// 从缓存目录发现设备，优先确定编号零的归属。
seastar::future<> SeaStore::start_cache_devices()
{
  LOG_PREFIX(SeaStore::start_cache_devices);
  // 缓存介质限定为固态盘，段式或随机块布局由另一项配置选择。
  std::string type = get_conf<std::string>("seastore_cache_device_type");
  device_type_t dtype = string_to_device_type(type);
  assert(dtype == device_type_t::SSD);
  type = get_conf<std::string>("seastore_cache_backend_type");
  auto btype = string_to_backend_type(type);
  INFO("cache device type: {}, cache backend type: {}", dtype, btype);

  using crimson::common::get_conf;
  // 缓存设备在独立子目录中查找。
  auto cache_dev_path = fmt::format("{}/{}", root, CACHE_DEV_PREFIX);
  bool cache_exists = co_await seastar::file_exists(cache_dev_path);
  // 目录不存在时跳过枚举。
  if (cache_exists) {
    // initialize cache devices
    seastar::file rdir = co_await seastar::open_directory(cache_dev_path);
    auto lister = rdir.experimental_list_directory();
    // 逐项等待目录读取，直到枚举器不再返回条目。
    while (auto de = co_await lister()) {
      auto& entry = *de;
      DEBUG("found for cache devices: {}", entry.name);
      // 缓存编号从零开始，忽略无法解析为设备的名称。
      auto p = parse_device_id(entry.name, 0);
      if (!p) {
        continue;
      }
      device_id_t id = *p;
      std::string path = fmt::format("{}/{}", cache_dev_path, entry.name);
      // 每次打开前都校验是否仍允许添加设备。
      check_spdk_single_device(cache_devices.size() + data_devices.size());
      // 将介质类型和后端类型分别交给设备工厂。
      DeviceRef cache_dev = co_await Device::make_device(
        path, dtype, btype, id);
      ceph_assert(cache_dev);
      auto *p_cache_dev = cache_dev.get();
      // 列表接管设备后按该设备的分片布局启动服务。
      cache_devices.emplace_back(std::move(cache_dev));
      co_await get_shard_nums(*p_cache_dev);
      co_await p_cache_dev->start(store_shard_nums);
      // 只有编号零能成为主设备，重复出现会触发断言。
      if (id == 0) {
        ceph_assert(!primary_device);
        primary_device = p_cache_dev;
      }
    }
  }
  if (!cache_exists && crimson::common::get_conf<bool>(
        "seastore_lbc_test_stress")) {
    // lbc test workload enabled while no secondary devices indicated, create one
    co_await create_cache_device(cache_dev_path, dtype, btype);
  }
}

// 未发现数据设备时在根目录创建默认数据设备。
seastar::future<> SeaStore::create_data_device(
  device_type_t dtype,
  backend_type_t btype)
{
  std::string path = fmt::format("{}/block", root);
  // 多设备限制也覆盖先前发现的缓存设备。
  check_spdk_single_device(cache_devices.size() + data_devices.size());
  // 用缓存设备数量作数据编号起点，避免两个层级复用默认编号。
  DeviceRef data_dev = co_await Device::make_device(
    path, dtype, btype, cache_devices.size());
  ceph_assert(data_dev);
  auto *p_data_dev = data_dev.get();
  // 持有设备直到停止服务，启动前先读取原分片数。
  data_devices.emplace_back(std::move(data_dev));
  co_await get_shard_nums(*p_data_dev);
  co_await p_data_dev->start(store_shard_nums);
  // 没有缓存层时默认数据设备才占用主设备位置。
  if (cache_devices.empty()) {
    ceph_assert(!primary_device);
    primary_device = p_data_dev;
  }
}

// 按数据层配置枚举根目录，必要时补建默认设备。
seastar::future<> SeaStore::start_data_devices()
{
  LOG_PREFIX(SeaStore::start_data_devices);
  // 介质类型与分配后端分别解析，不能从介质直接推断日志类型。
  auto type = get_conf<std::string>("seastore_data_device_type");
  auto dtype = string_to_device_type(type);
  type = get_conf<std::string>("seastore_data_backend_type");
  auto btype = string_to_backend_type(type);
  INFO("data device type: {}, data backend type: {}", dtype, btype);
  // 打开根目录并异步遍历候选数据路径。
  seastar::file rdir = co_await seastar::open_directory(root);
  auto lister = rdir.experimental_list_directory();
  while (auto de = co_await lister()) {
    auto& entry = *de;
    DEBUG("found for data devices: {}", entry.name);
    std::string path = fmt::format("{}/{}", root, entry.name);
    // 只接受可判定为符号链接或普通文件的条目。
    auto type = co_await seastar::file_type(path);
    if (!type ||
        (type != seastar::directory_entry_type::link &&
         type != seastar::directory_entry_type::regular)) {
      continue;
    }
    // 从缓存层之后开始编号，跳过元数据文件等无关名称。
    auto p = parse_device_id(entry.name, cache_devices.size());
    if (!p) {
      continue;
    }
    device_id_t id = *p;
    // 校验设备总数后交给选定后端打开。
    check_spdk_single_device(cache_devices.size() + data_devices.size());
    DeviceRef data_dev = co_await Device::make_device(
      path, dtype, btype, id);
    ceph_assert(data_dev);
    auto *p_data_dev = data_dev.get();
    // 保存设备并按其记录的分片数量初始化各核视图。
    data_devices.emplace_back(std::move(data_dev));
    co_await get_shard_nums(*p_data_dev);
    co_await p_data_dev->start(store_shard_nums);
    // 编号零只能被一个设备占用。
    if (id == 0) {
      ceph_assert(!primary_device);
      primary_device = p_data_dev;
    }
  }
  // 枚举完成后先关闭目录句柄再决定是否补建设备。
  co_await rdir.close();

  // 没有任何匹配项才走默认路径。
  if (data_devices.empty()) {
    WARN("Can't find any data devices, creating one");
    // no data device is pointed before the OSD boots, create one
    co_await create_data_device(dtype, btype);
  }
}

// 主核统一启动设备和分片服务，返回存储分片数供上层路由。
seastar::future<uint32_t> SeaStore::start()
{
  LOG_PREFIX(SeaStore::start);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
#ifndef NDEBUG
  bool is_test = true;
#else
  bool is_test = false;
#endif
  ceph_assert(root != "");
  // 先发现缓存层，数据设备编号依赖已发现的缓存设备数。
  co_await start_cache_devices();
  // initialize data devices
  co_await start_data_devices();

  // 两层启动完成后才能让各核借用设备视图。
  co_await shard_stores_start(is_test);
  INFO("done");
  co_return store_shard_nums;
}

seastar::future<> SeaStore::test_start(
  Device* device,
  std::vector<DeviceRef> &&cdevs,
  std::vector<DeviceRef> &&ddevs)
{
  LOG_PREFIX(SeaStore::test_start);
  INFO("...");

  ceph_assert(device);
  ceph_assert(root == "");
  primary_device = device;
  cache_devices = std::move(cdevs);
  data_devices = std::move(ddevs);

  std::vector<Device*> cache_devs;
  for (auto &dev : cache_devices) {
    cache_devs.emplace_back(dev.get());
  }
  std::vector<Device*> data_devs;
  for (auto &dev : data_devices) {
    data_devs.emplace_back(dev.get());
  }
  co_await shard_stores.start_single(
    1,
    root,
    primary_device,
    cache_devs,
    data_devs,
    true,
    seastar::this_smp_shard_count());
  INFO("done");
}

// 主核先逐个停止两层设备服务，再销毁各核分片容器。
seastar::future<> SeaStore::stop()
{
  LOG_PREFIX(SeaStore::stop);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  // 等缓存设备停止后才进入数据设备的停止阶段。
  for (auto& cache_dev : cache_devices) {
    co_await cache_dev->stop();
  }
  for (auto& data_dev : data_devices) {
    co_await data_dev->stop();
  }
  // 此后不能再通过本地容器取得分片。
  co_await shard_stores_stop();
  INFO("done");
}

SeaStore::mount_ertr::future<> SeaStore::test_mount()
{
  LOG_PREFIX(SeaStore::test_mount);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  co_await seastar::do_for_each(shard_stores.local().mshard_stores, [](auto& mshard_store) {
    return mshard_store->mount_managers();
  });
  INFO("done");
}

// 挂载后核对设备组标记、成员数量和组内编号唯一性。
void SeaStore::Shard::validate_devices() {
  magic_t magic = primary_device->get_magic();
  // 第一台数据设备保存缓存层清单，发现数量必须匹配。
  auto &cache_dev_specs = data_devices.front()->get_cache_devices();
  ceph_assert(cache_devices.size() == cache_dev_specs.size());
  std::set<device_id_t> cid_set;
  // 缓存设备既要属于同一格式化批次，也必须在清单中登记。
  for (auto &dev : cache_devices) {
    ceph_assert(magic == dev->get_magic());
    ceph_assert(cache_dev_specs.count(dev->get_device_id()) > 0);
    cid_set.emplace(dev->get_device_id());
  }
  // 用去重后的编号数量检测重复设备。
  ceph_assert(cid_set.size() == cache_devices.size());
  std::set<device_id_t> id_set;
  // 每台数据设备都要在自身记录的清单中找到自己的编号。
  for (auto &dev : data_devices) {
    ceph_assert(magic == dev->get_magic());
    auto &dev_specs = dev->get_data_devices();
    ceph_assert(data_devices.size() == dev_specs.size());
    ceph_assert(dev_specs.count(dev->get_device_id()) > 0);
    id_set.emplace(dev->get_device_id());
  }
  // 数据层独立检查编号唯一性。
  ceph_assert(id_set.size() == data_devices.size());
}

// 主核挂载两层设备，通过块大小检查后再启动各分片恢复。
Device::access_ertr::future<> SeaStore::_mount()
{
  LOG_PREFIX(SeaStore::mount);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  // 各数据设备挂载完成后才能读取实际块大小。
  for (auto &device : data_devices) {
    co_await device->mount();
    {
      auto block_size = device->get_sharded_device(0).get_block_size();
      // 设备块不能小于逻辑地址的最小寻址单位。
      ceph_assertf(block_size >= laddr_t::UNIT_SIZE,
                   "seastore requires a device block size of at least %u bytes, "
                   "but the primary device at '%s/block' reports block_size=%u; "
                   "use a device whose logical block size is >= %u bytes",
                   laddr_t::UNIT_SIZE, root.c_str(), block_size,
                   laddr_t::UNIT_SIZE);
    }
  }

  // 缓存层同样逐台挂载并校验块大小。
  for (auto& device : cache_devices) {
    co_await device->mount();
    auto block_size = device->get_sharded_device(0).get_block_size();
    ceph_assertf(block_size >= laddr_t::UNIT_SIZE,
                 "seastore requires a device block size of at least %u bytes, "
                 "but the secondary device at '%s' reports block_size=%u; "
                 "use a device whose logical block size is >= %u bytes",
                 laddr_t::UNIT_SIZE, device->get_device_path().c_str(),
                 block_size, laddr_t::UNIT_SIZE);
  }
  // 跨核分发挂载工作，每个核依次恢复自己的槽位。
  co_await shard_stores.invoke_on_all([](auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      return mshard_store->mount_managers();
    });
  });
  INFO("done");
}

// 为有效分片组装管理器并等待事务管理器恢复日志。
seastar::future<> SeaStore::Shard::mount_managers()
{
  LOG_PREFIX(SeaStore::mount_managers);
  // 空槽没有对应的磁盘分区。
  if(!store_active) {
    co_return;
  }
  INFO("start");
  // 先检查设备身份，再让各管理器使用这组设备。
  validate_devices();
  init_managers();
  // 恢复失败在此触发断言，不能带着未恢复的状态提供服务。
  co_await transaction_manager->mount(
  ).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in mount_managers"
  ));
}

// 主核等待每个核逐槽卸载，分片卸载错误在此触发断言。
seastar::future<> SeaStore::umount()
{
  LOG_PREFIX(SeaStore::umount);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  // 返回的异步结果覆盖所有核上的关闭过程。
  co_await shard_stores.invoke_on_all([](auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      return mshard_store->umount().handle_error(
        crimson::ct_error::assert_all(
          "Invalid error in shard_store->umount"
      ));
    });
  });
  INFO("done");
}

// 先排空批处理，再关闭事务管理器和它依赖的设备视图。
base_ertr::future<> SeaStore::Shard::umount()
{
  LOG_PREFIX(SeaStoreS::umount);
  // 未激活的槽没有挂载资源。
  if(!store_active) {
    co_return;
  }
  // 调度协程还可能持有已出队的批次，单看队列为空不足以关闭。
  if (batch_in_flight) {
    // Wait for the submitted transactions to commit: batch_in_flight is
    // set as long as any are queued or being committed.
    // This must precede TransactionManager::close(): it first stops the
    // background processes, which a pending transaction might wait on
    // (e.g. for space reservation), and closing the journal with a record
    // write outstanding asserts in RecordSubmitter::close().
    INFO("waiting for the in-flight transactions ({} still queued)",
         pending_txns.size());
    // 每隔 10 毫秒让出执行权并复查，直到调度循环退出。
    while (batch_in_flight) {
      co_await seastar::sleep(std::chrono::milliseconds(10));
    }
    INFO("in-flight transactions committed");
  }
  // 管理器存在时先等它关闭，之后才可关闭底层设备。
  if (transaction_manager) {
    co_await transaction_manager->close();
  }
  // 按缓存层、数据层的顺序等待本分片的设备关闭。
  for (auto& cache_dev : cache_devices) {
    co_await cache_dev->close();
  }
  for (auto &data_dev : data_devices) {
    co_await data_dev->close();
  }
  // 关闭完成后清除管理器引用，下一次挂载重新构造。
  transaction_manager.reset();
  collection_manager.reset();
  onode_manager.reset();
}

// 在本分片停止后台调度后主动运行主清理器。
seastar::future<> SeaStore::Shard::do_gc()
{
  LOG_PREFIX(SeaStore::Shard::do_gc);
  // 空槽或尚未建立事务管理器时没有可运行的清理器。
  if (!store_active || !transaction_manager) {
    co_return;
  }
  // 通过事务管理器取得负责区间放置和回收的管理器。
  auto *epm = transaction_manager->get_epm();
  INFO("stopping background and running cleaner...");
  // 先等后台循环停止，避免与常规后台周期同时驱动同一清理器。
  co_await epm->stop_background();
  // 只检查主清理器，随机块后端的清理条件恒假，段式后端还要有可回收段并达到阈值。
  co_await epm->run_cleaner_until_done();
  // 此处不重启后台循环，显式清理与常规后台调度是两条入口。
  INFO("done");
}

// 将显式回收请求发到所有核，等待各核逐槽执行完毕。
seastar::future<> SeaStore::do_gc()
{
  LOG_PREFIX(SeaStore::do_gc);
  INFO("...");
  co_await shard_stores.invoke_on_all([](auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      return mshard_store->do_gc();
    });
  });
  INFO("done");
}

// 初始化或核对存储标识，避免复用属于其他实例的目录。
seastar::future<> SeaStore::write_fsid(uuid_d new_osd_fsid)
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  LOG_PREFIX(SeaStore::write_fsid);
  // 用盘上首行与传入标识的字符串形式比较。
  auto [ret, fsid] = co_await read_meta("fsid");
  std::string str_fsid = stringify(new_osd_fsid);
  // 缺键才写入，已有相同标识时无需改动。
  if (ret == -1) {
    co_return co_await write_meta("fsid", stringify(new_osd_fsid));
  // 已有标识冲突时抛错，阻止继续写格式化完成标记。
  } else if (ret == 0 && fsid != str_fsid) {
    ERROR("on-disk fsid {} != provided {}",
          fsid, stringify(new_osd_fsid));
    throw std::runtime_error("store fsid error");
  };
}

// 初始化分片的事务层，并用一次写事务建立对象和集合索引。
TransactionManager::alloc_extent_ertr::future<>
SeaStore::Shard::mkfs_managers()
{
  LOG_PREFIX(SeaStoreS::mkfs_managers);
  INFO("...");
  // 跳过没有对应分区的槽位。
  if(!store_active) {
    co_return;
  }
  // 先建立事务管理器的盘上初始布局。
  init_managers();
  co_await transaction_manager->mkfs();
  // 重新构造并挂载管理器，再通过正常事务接口写上层索引。
  init_managers();
  co_await transaction_manager->mount();
  ++(shard_stats.io_num);
  ++(shard_stats.pending_io_num);
  // For TM::submit_transaction()
  ++(shard_stats.processing_inlock_io_num);
  // 没有用户数据也要为一次元数据操作留出空间。
  const auto usage = estimate_writer_usage(0, 1);
  co_await transaction_manager->reserve_writer_usage(usage);
  // 预留成功后登记作用域清理，异常退出也要归还预算。
  auto release_usage = seastar::defer([this, usage] {
    transaction_manager->release_writer_usage(usage);
  });
  // 先等空间再取得写门，避免阻塞为写入腾出空间的后台任务。
  auto gate_units =
    co_await transaction_manager->get_writer_gate().acquire();
  // 创建可修改事务并将写门持有者绑定到该事务。
  TransactionRef t = transaction_manager->create_transaction(
    Transaction::src_t::MUTATE, "mkfs_seastore", CACHE_HINT_TOUCH);
  transaction_manager->get_writer_gate().set_holder(*t);
  // Not run_writer_once(): the coroutine lambda must stay in this expression
  // 在同一可中断上下文内建立两个索引。
  co_await with_trans_intr(*t,
    seastar::coroutine::lambda([&](auto &tr) -> TransactionManager::alloc_extent_iertr::future<> {
    ++(shard_stats.repeat_io_num);
    DEBUGT("...", tr);
    // 对象索引初始化后再取得新集合树根。
    co_await onode_manager->mkfs(tr);
    auto coll_root = co_await collection_manager->mkfs(tr);
    // 将集合根写入事务并带上已有预算提交，避免持门再等空间。
    transaction_manager->write_collection_root(tr, coll_root);
    co_await transaction_manager->submit_transaction(tr, &usage);
  })).handle_error(
    // 持有写门时不预期发生冲突，其余允许的错误继续上交。
    crimson::ct_error::eagain::assert_failure("eagain in a writer"),
    crimson::ct_error::pass_further_all{});
  assert(shard_stats.pending_io_num);
  --(shard_stats.pending_io_num);
   // XXX: it's wrong to assume no failure
  --(shard_stats.processing_postlock_io_num);
}

SeaStore::mkfs_ertr::future<> SeaStore::test_mkfs(uuid_d new_osd_fsid)
{
  LOG_PREFIX(SeaStore::test_mkfs);
  INFO("uuid={} ...", new_osd_fsid);

  ceph_assert(seastar::this_shard_id() == primary_core);
  // todo: read_meta to return errorator
  auto [done, value] = co_await read_meta("mkfs_done");
  if (done == 0) {
    ERROR("failed");
    co_return;
  }
  co_await shard_stores.local().mshard_stores[0]->mkfs_managers().handle_error(
    crimson::ct_error::assert_all("Invalid error in SeaStore::mkfs"));
  co_await prepare_meta(new_osd_fsid);
  INFO("done");
}

// 格式化完成后按标识、类型、完成标记的顺序补写元数据。
seastar::future<> SeaStore::prepare_meta(uuid_d new_osd_fsid)
{
  LOG_PREFIX(SeaStore::prepare_meta);
  ceph_assert(seastar::this_shard_id() == primary_core);
  // 标识不匹配会中断后续步骤。
  co_await write_fsid(new_osd_fsid);
  // todo: read_meta to return errorator
  auto [ret, type] = co_await read_meta("type");
  // 已有同类型时直接返回，这条路径不会补写缺失的完成标记。
  if (ret == 0 && type == "seastore") {
    co_return;
  // 已有其他类型时拒绝覆盖目录。
  } else if (ret == 0 && type != "seastore") {
    ERROR("expected seastore, but type is {}", type);
    throw std::runtime_error("store type error");
  } else {
    co_await write_meta("type", "seastore");
  }
  // 仅在本次新写入类型后才写完成标记。
  co_await write_meta("mkfs_done", "yes");
}

// 初始化设备清单和分片索引，最后卸载本次格式化打开的资源。
Device::access_ertr::future<> SeaStore::_mkfs(uuid_d new_osd_fsid)
{
  LOG_PREFIX(SeaStore::_mkfs);
  DEBUG("uuid={}, root={} ...", new_osd_fsid, root);
  ceph_assert(seastar::this_shard_id() == primary_core);
  // todo: read_meta to return errorator
  // 完成键存在就跳过整个格式化过程，不再核对传入标识。
  auto [done, value] = co_await read_meta("mkfs_done");
  if (done == 0) {
    DEBUG("mkfs_done exists, Skipping mkfs");
    co_return;
  }
  DEBUG("mkfs_done does not exist, starting mkfs");
  ceph_assert(!root.empty());

  device_set_t cds;
  // 同一批设备共享一个标记，挂载时用它识别混入的设备。
  magic_t magic = (magic_t)std::rand();
  // 逐台登记并格式化缓存设备，保留清单供数据层写入。
  for (auto &dev : cache_devices) {
    auto dtype = dev->get_device_type();
    auto btype = dev->get_backend_type();
    assert(dtype == device_type_t::SSD);
    auto id = dev->get_device_id();
    cds.emplace((device_id_t)id,
                device_spec_t{magic, dtype, btype, (device_id_t)id});
    co_await dev->mkfs(
      device_config_t::create_cache(new_osd_fsid, id, dtype, btype, magic));
  }

  device_set_t dds;
  // 先收齐数据设备规格，使每台设备都能写入完整成员表。
  for (auto &dev : data_devices) {
    device_id_t id = dev->get_device_id();
    device_type_t dtype = dev->get_device_type();
    backend_type_t btype = dev->get_backend_type();
    dds.emplace(id, device_spec_t{magic, dtype, btype, id});
  }
  // 第二轮才逐台格式化，数据设备必须指定有效后端。
  for (auto &dev : data_devices) {
    device_id_t id = dev->get_device_id();
    device_type_t d_type = dev->get_device_type();
    backend_type_t b_type = dev->get_backend_type();
    assert(b_type != backend_type_t::NONE);
    DEBUG("creating primary device");
    // 把两层清单和同一组标记一并写入数据设备配置。
    co_await dev->mkfs(
      device_config_t::create_data(
        new_osd_fsid, id, d_type, b_type, cds, dds, magic));
  }

  DEBUG("mounting {} cache_devices", cache_devices.size());
  // 挂载新格式化的两层设备，为各分片建索引提供设备视图。
  for (auto& dev : cache_devices) {
      co_await dev->mount();
  }
  DEBUG("mounting {} data_devices", data_devices.size());
  for (auto &dev : data_devices) {
    co_await dev->mount();
  }
  DEBUG("mkfs managers");
  // 所有核的分片都完成初始化后才可写外部标记。
  co_await shard_stores.invoke_on_all([] (auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      // 此处把管理器初始化失败视为致命错误。
      return mshard_store->mkfs_managers().handle_error(
        crimson::ct_error::assert_all("Invalid error in SeaStoreS::mkfs_managers"));
    });
  });
  // 写完目录元数据再关闭本轮挂载的管理器和设备。
  co_await prepare_meta(new_osd_fsid);
  co_await umount();
  INFO("done");
}

using coll_core_t = SeaStore::coll_core_t;
// 汇总所有核的集合及其归属信息，保留分片返回的路由字段。
seastar::future<std::vector<coll_core_t>>
SeaStore::list_collections()
{
  LOG_PREFIX(SeaStore::list_collections);
  DEBUG("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  // 外层归并各核结果，内层遍历单核上的全部存储槽。
  return shard_stores.map_reduce0(
    [](auto& local_store) {
    // For each local store, collect all collections from its mshard_stores
    return seastar::map_reduce(
      local_store.mshard_stores.begin(),
      local_store.mshard_stores.end(),
      [](auto& mshard_store) {
        return mshard_store->list_collections();
      },
      std::vector<coll_core_t>(),
      [](auto&& merged, auto&& result) {
        // 同核各槽返回的集合直接拼接，不按集合名去重。
        merged.insert(merged.end(), result.begin(), result.end());
        return std::move(merged);
      }
    );
    },
    std::vector<coll_core_t>(),
    [](auto&& total, auto&& shard_result) {
      // 再将每个核的列表追加到最终结果。
      total.insert(total.end(), shard_result.begin(), shard_result.end());
      return std::move(total);
    }
  ).then([FNAME](auto all_collections) {
    DEBUG("got {} collections", all_collections.size());
    return seastar::make_ready_future<std::vector<coll_core_t>>(std::move(all_collections));
  });
}

// 从事务管理器取得本分片的空间统计。
seastar::future<store_statfs_t> SeaStore::Shard::stat() const
{
  // 空槽返回零值，避免影响全库累加。
  if(!store_active) {
    return seastar::make_ready_future<store_statfs_t>(store_statfs_t());
  }
  LOG_PREFIX(SeaStoreS::stat);
  auto ss = transaction_manager->store_stat();
  DEBUG("stat={}", ss);
  return seastar::make_ready_future<store_statfs_t>(ss);
}

// 分两级累加槽位和核的容量数据。
seastar::future<store_statfs_t> SeaStore::stat() const
{
  LOG_PREFIX(SeaStore::stat);
  DEBUG("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  return shard_stores.map_reduce0(
    [](auto& local_store) {
        // 每个核从空统计开始累加各槽的结果。
        return seastar::map_reduce(
            local_store.mshard_stores.begin(),
            local_store.mshard_stores.end(),
            [](auto& mshard_store) { return mshard_store->stat(); },
            store_statfs_t(),
            [](auto&& ss, auto&& ret) {
                ss.add(ret);
                return std::move(ss);
            }
        );
    },
    store_statfs_t(),
    [](auto&& total_stats, auto&& shard_stats) {
        // 主核合并各核小计。
        total_stats.add(shard_stats);
        return std::move(total_stats);
    }
  ).then([FNAME](auto final_stats) {
    DEBUG("done, stat={}", final_stats);
    return seastar::make_ready_future<store_statfs_t>(std::move(final_stats));
  });
}

// 只要任一核上有一个分片报告空间耗尽，全局就返回真。
seastar::future<bool> SeaStore::is_any_shard_storage_full() const
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  return shard_stores.map_reduce0(
    [](auto& local_store) {
      // 核内先做存在性判断，核间再按逻辑或归并。
      return std::ranges::any_of(
        local_store.mshard_stores,
        [](auto& mshard_store) { return mshard_store->is_storage_full(); });
    },
    false,
    std::logical_or<bool>());
}

// 当前实现向指定池返回整个存储的容量统计。
seastar::future<store_statfs_t> SeaStore::pool_statfs(int64_t pool_id) const
{
  LOG_PREFIX(SeaStore::pool_statfs);
  DEBUG("pool_id={} ...", pool_id);
  ceph_assert(seastar::this_shard_id() == primary_core);
  //TODO
  // 池号未参与筛选，直接复用跨分片统计。
  return SeaStore::stat(
  ).then([FNAME, pool_id](store_statfs_t ss) {
    DEBUG("done, pool_id={}, ret={}", pool_id, ss);
    return seastar::make_ready_future<store_statfs_t>(std::move(ss));
  });
}

seastar::future<> SeaStore::report_stats()
{
  LOG_PREFIX(SeaStore::report_stats);
  DEBUG("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  shard_device_stats.resize(store_shard_nums);
  shard_io_stats.resize(store_shard_nums);
  shard_cache_stats.resize(store_shard_nums);
  return shard_stores.invoke_on_all([this](auto& local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [this](auto& mshard_store) {
      bool report_detail = false;
      double seconds = 0;
      if (seastar::this_shard_id() == 0 && mshard_store->get_store_index() == 0) {
        // avoid too verbose logs, only report detail in a particular shard
        report_detail = true;
        seconds = mshard_store->reset_report_interval();
      }
      shard_device_stats[seastar::this_shard_id() + seastar::this_smp_shard_count() * mshard_store->get_store_index()] =
        mshard_store->get_device_stats(report_detail, seconds);
      shard_io_stats[seastar::this_shard_id() + seastar::this_smp_shard_count() * mshard_store->get_store_index()] =
        mshard_store->get_io_stats(report_detail, seconds);
      shard_cache_stats[seastar::this_shard_id() + seastar::this_smp_shard_count() * mshard_store->get_store_index()] =
        mshard_store->get_cache_stats(report_detail, seconds);
    });
  }).then([this, FNAME] {
    auto now = seastar::lowres_clock::now();
    if (last_tp == seastar::lowres_clock::time_point::min()) {
      last_tp = now;
      return seastar::now();
    }
    std::chrono::duration<double> duration_d = now - last_tp;
    double seconds = duration_d.count();
    last_tp = now;

    device_stats_t device_total = {};
    for (const auto &s : shard_device_stats) {
      device_total.add(s);
    }
    constexpr const char* dfmt = "{:.2f}";
    auto device_total_num_io = static_cast<double>(device_total.num_io);

    std::ostringstream oss_iops;
    auto iops = device_total.num_io/seconds;
    oss_iops << "device IOPS: "
             << fmt::format(dfmt, iops)
             << " "
             << fmt::format(dfmt, iops/seastar::this_smp_shard_count())
             << "(";

    std::ostringstream oss_bd;
    auto bd_mb = device_total.total_bytes/seconds/(1<<20);
    oss_bd << "device bandwidth(MiB): "
           << fmt::format(dfmt, bd_mb)
           << " "
           << fmt::format(dfmt, bd_mb/seastar::this_smp_shard_count())
           << "(";

    for (const auto &s : shard_device_stats) {
      oss_iops << fmt::format(dfmt, s.num_io/seconds) << ",";
      oss_bd << fmt::format(dfmt, s.total_bytes/seconds/(1<<20)) << ",";
    }
    oss_iops << ")";
    oss_bd << ")";

    INFO("{}", oss_iops.str());
    INFO("{}", oss_bd.str());
    INFO("device IO depth per writer: {:.2f}",
         device_total.total_depth/device_total_num_io);
    INFO("device bytes per write: {:.2f}",
         device_total.total_bytes/device_total_num_io);

    shard_stats_t io_total = {};
    for (const auto &s : shard_io_stats) {
      io_total.add(s);
    }
    INFO("trans IOPS: {:.2f},{:.2f},{:.2f},{:.2f} per-shard: {:.2f},{:.2f},{:.2f},{:.2f}",
         io_total.io_num/seconds,
         io_total.read_num/seconds,
         io_total.get_bg_num()/seconds,
         io_total.flush_num/seconds,
         io_total.io_num/seconds/seastar::this_smp_shard_count(),
         io_total.read_num/seconds/seastar::this_smp_shard_count(),
         io_total.get_bg_num()/seconds/seastar::this_smp_shard_count(),
         io_total.flush_num/seconds/seastar::this_smp_shard_count());
    auto calc_conflicts = [](uint64_t ios, uint64_t repeats) {
      return (double)(repeats-ios)/ios;
    };
    INFO("trans conflicts: {:.2f},{:.2f},{:.2f}",
         calc_conflicts(io_total.io_num, io_total.repeat_io_num),
         calc_conflicts(io_total.read_num, io_total.repeat_read_num),
         calc_conflicts(io_total.get_bg_num(), io_total.get_repeat_bg_num()));
    INFO("trans outstanding: {},{},{},{} "
         "per-shard: {:.2f}({:.2f},{:.2f},{:.2f},{:.2f}),{:.2f},{:.2f},{:.2f}",
         io_total.pending_io_num,
         io_total.pending_read_num,
         io_total.pending_bg_num,
         io_total.pending_flush_num,
         (double)io_total.pending_io_num/seastar::this_smp_shard_count(),
         (double)io_total.starting_io_num/seastar::this_smp_shard_count(),
         (double)io_total.waiting_throttler_io_num/seastar::this_smp_shard_count(),
         (double)io_total.processing_inlock_io_num/seastar::this_smp_shard_count(),
         (double)io_total.processing_postlock_io_num/seastar::this_smp_shard_count(),
         (double)io_total.pending_read_num/seastar::this_smp_shard_count(),
         (double)io_total.pending_bg_num/seastar::this_smp_shard_count(),
         (double)io_total.pending_flush_num/seastar::this_smp_shard_count());

    std::ostringstream oss_pending;
    for (const auto &s : shard_io_stats) {
      oss_pending << s.pending_io_num
                 << "(" << s.starting_io_num
                 << "," << s.waiting_throttler_io_num
                 << "," << s.processing_inlock_io_num
                 << "," << s.processing_postlock_io_num
                 << ") ";
    }
    INFO("details: {}", oss_pending.str());

    cache_stats_t cache_total = {};
    for (const auto& s : shard_cache_stats) {
      cache_total.add(s);
    }

    cache_size_stats_t queue_sizes_ps = cache_total.pinboard_sizes;
    queue_sizes_ps.divide_by(seastar::this_smp_shard_count());
    cache_io_stats_t queue_io_ps = cache_total.pinboard_io;
    queue_io_ps.divide_by(seastar::this_smp_shard_count());
    INFO("cache pinboard: total{} {}; per-shard: total{} {}",
         cache_total.pinboard_sizes,
         cache_io_stats_printer_t{seconds, cache_total.pinboard_io},
         queue_sizes_ps,
         cache_io_stats_printer_t{seconds, queue_io_ps});

    cache_size_stats_t dirty_sizes_ps = cache_total.dirty_sizes;
    dirty_sizes_ps.divide_by(seastar::this_smp_shard_count());
    dirty_io_stats_t dirty_io_ps = cache_total.dirty_io;
    dirty_io_ps.divide_by(seastar::this_smp_shard_count());
    INFO("cache dirty: total{} {}; per-shard: total{} {}",
         cache_total.dirty_sizes,
         dirty_io_stats_printer_t{seconds, cache_total.dirty_io},
         dirty_sizes_ps,
         dirty_io_stats_printer_t{seconds, dirty_io_ps});

    cache_access_stats_t access_ps = cache_total.access;
    access_ps.divide_by(seastar::this_smp_shard_count());
    INFO("cache_access: total{}; per-shard{}",
         cache_access_stats_printer_t{seconds, cache_total.access},
         cache_access_stats_printer_t{seconds, access_ps});

    return seastar::now();
  });
}

// 在当前读事务中查集合的分裂位数，缺失与零位分开表示。
TransactionManager::read_extent_iertr::future<std::optional<unsigned>>
SeaStore::Shard::get_coll_bits(CollectionRef ch, Transaction &t) const
{
  // 先读集合根，再从该版本的集合表查找指定标识。
  auto coll_root = co_await transaction_manager->read_collection_root(t);
  auto colls = co_await collection_manager->list(coll_root, t);

  auto it = std::find_if(colls.begin(), colls.end(),
    [ch](const std::pair<coll_t, coll_info_t>& element) {
      return element.first == ch->get_cid();
  });

  // 找到集合才返回位数，否则由枚举入口返回结束游标。
  if (it != colls.end()) {
    co_return it->second.split_bits;
  } else {
    co_return std::nullopt;
  }
}

// 按对象索引的排序规则计算临时对象和普通对象各自的扫描边界。
col_obj_ranges_t
SeaStore::get_objs_range(CollectionRef ch, unsigned bits)
{
  col_obj_ranges_t obj_ranges;
  spg_t pgid;
  constexpr uint32_t MAX_HASH = std::numeric_limits<uint32_t>::max();
  const std::string_view MAX_NSPACE = "\xff";
  // 归置组集合的两个区间共享分片号，池编号不同。
  if (ch->get_cid().is_pg(&pgid)) {
    obj_ranges.obj_begin.shard_id = pgid.shard;
    obj_ranges.temp_begin = obj_ranges.obj_begin;

    obj_ranges.obj_begin.hobj.pool = pgid.pool();
    // 临时对象使用由原池号映射出的负池号。
    obj_ranges.temp_begin.hobj.pool = -2ll - pgid.pool();

    obj_ranges.obj_end = obj_ranges.obj_begin;
    obj_ranges.temp_end = obj_ranges.temp_begin;

    // 反转归置组散列位，让共同的低位在排序键中形成连续前缀。
    uint32_t reverse_hash = hobject_t::_reverse_bits(pgid.ps());
    obj_ranges.obj_begin.hobj.set_bitwise_key_u32(reverse_hash);
    obj_ranges.temp_begin.hobj.set_bitwise_key_u32(reverse_hash);

    // 用 64 位计算下一个前缀，保留越过最大 32 位散列的进位。
    uint64_t end_hash = reverse_hash  + (1ull << (32 - bits));
    // 超界时夹到最大散列，并为普通对象设置命名空间上界。
    if (end_hash > MAX_HASH) {
      // make sure end hobj is even greater than the maximum possible hobj
      obj_ranges.obj_end.hobj.set_bitwise_key_u32(MAX_HASH);
      obj_ranges.temp_end.hobj.set_bitwise_key_u32(MAX_HASH);
      obj_ranges.obj_end.hobj.nspace = MAX_NSPACE;
    } else {
      // 未超界时两个区间均以下一前缀为右边界。
      obj_ranges.obj_end.hobj.set_bitwise_key_u32(end_hash);
      obj_ranges.temp_end.hobj.set_bitwise_key_u32(end_hash);
    }
  } else {
    // 非归置组集合使用无分片标识和元数据池的整个散列范围。
    obj_ranges.obj_begin.shard_id = shard_id_t::NO_SHARD;
    obj_ranges.obj_begin.hobj.pool = -1ull;

    obj_ranges.obj_end = obj_ranges.obj_begin;
    obj_ranges.obj_begin.hobj.set_bitwise_key_u32(0);
    obj_ranges.obj_end.hobj.set_bitwise_key_u32(MAX_HASH);
    obj_ranges.obj_end.hobj.nspace = MAX_NSPACE;
    // no separate temp section
    // 让临时区间两端重合，表示没有额外的临时对象范围。
    obj_ranges.temp_begin = obj_ranges.obj_end;
    obj_ranges.temp_end = obj_ranges.obj_end;
  }

  // 四个边界都使用无代次标记。
  obj_ranges.obj_begin.generation = ghobject_t::NO_GEN;
  obj_ranges.obj_end.generation = ghobject_t::NO_GEN;
  obj_ranges.temp_begin.generation = ghobject_t::NO_GEN;
  obj_ranges.temp_end.generation = ghobject_t::NO_GEN;
  return obj_ranges;
}

// 按临时对象在前的顺序用请求起止键裁剪候选范围。
static std::list<std::pair<ghobject_t, ghobject_t>>
get_ranges(CollectionRef ch,
           ghobject_t start,
           ghobject_t end,
           col_obj_ranges_t obj_ranges)
{
  ceph_assert(start <= end);
  std::list<std::pair<ghobject_t, ghobject_t>> ranges;
  // 起点已越过临时范围时无需再扫该段。
  if (start < obj_ranges.temp_end) {
    ranges.emplace_back(
      std::max(obj_ranges.temp_begin, start),
      std::min(obj_ranges.temp_end, end));
  }
  // 请求终点超过普通对象下界才加入第二段。
  if (end > obj_ranges.obj_begin) {
    ranges.emplace_back(
      std::max(obj_ranges.obj_begin, start),
      std::min(obj_ranges.obj_end, end));
  }
  return ranges;
}

// 在集合范围内按数量上限枚举对象并返回下次扫描位置。
seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>>
SeaStore::Shard::list_objects(CollectionRef ch,
			      const ghobject_t& start,
			      const ghobject_t& end,
			      uint64_t limit,
			      uint32_t op_flags) const
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  ceph_assert(start <= end);
  using list_iertr = OnodeManager::list_onodes_iertr;
  using RetType = typename OnodeManager::list_onodes_bare_ret;
  // 结果和剩余额度保存在重试循环外，初始游标为请求起点。
  return seastar::do_with(
    RetType(std::vector<ghobject_t>(), start),
    std::move(limit),
    [this, ch, start, end, op_flags](auto& ret, auto& limit) {
    // 冲突后按原始起止键重算区间，先前追加的对象和扣减后的额度仍保留。
    return repeat_eagain([this, ch, start, end, &limit, &ret, op_flags] {
      ++(shard_stats.repeat_read_num);

      // 在同一读事务中确定边界并枚举对象索引。
      return transaction_manager->with_transaction_intr(
        Transaction::src_t::READ,
        "list_objects",
	op_flags,
        [this, ch, start, end, &limit, &ret](auto &t)
      {
        LOG_PREFIX(SeaStoreS::list_objects);
        DEBUGT("cid={} start={} end={} limit={} ...",
               t, ch->get_cid(), start, end, limit);
        // 集合可能在分裂后改变归属范围，必须按当前位数过滤。
        return get_coll_bits(
          ch, t
	).si_then([FNAME, this, ch, &t, start, end, &limit, &ret](auto bits) {
          // 集合不存在时返回空列表和全局结束标记。
          if (!bits) {
            DEBUGT("no bits, return none", t);
            return list_iertr::make_ready_future<
              OnodeManager::list_onodes_bare_ret
	      >(std::make_tuple(
		  std::vector<ghobject_t>(),
		  ghobject_t::get_max()));
          } else {
	    DEBUGT("bits={} ...", t, *bits);
            // 位数为零仍是有效集合，按完整前缀范围计算边界。
            auto filter = SeaStore::get_objs_range(ch, *bits);
	    using list_iertr = OnodeManager::list_onodes_iertr;
	    using repeat_ret = list_iertr::future<seastar::stop_iteration>;
            // 依次扫描裁剪后的各段，共用同一批对象额度。
            return trans_intr::repeat(
              [this, FNAME, &t, &ret, &limit, end, ch,
	       filter, ranges = get_ranges(ch, start, end, filter)
	      ]() mutable -> repeat_ret {
		// 用尽额度或没有待扫区间时保留当前续读位置。
		if (limit == 0 || ranges.empty()) {
		  return list_iertr::make_ready_future<
		    seastar::stop_iteration
		    >(seastar::stop_iteration::yes);
		}
		// 取出并移除队首区间，使下一轮转向另一类对象。
		auto ite = ranges.begin();
		auto pstart = ite->first;
		auto pend = ite->second;
		ranges.pop_front();
		DEBUGT("pstart {}, pend {}, limit {} ...", t, pstart, pend, limit);
		// 只向对象索引请求剩余额度，记录当前段是否为最后一段。
		return onode_manager->list_onodes(
		  t, ch->get_cid(), pstart, pend, limit
		).si_then([&limit, &ret, pend, &t, last=ranges.empty(), end, FNAME]
			  (auto &&_ret) mutable {
		  auto &next_objects = std::get<0>(_ret);
		  auto &ret_objects = std::get<0>(ret);
		  // 把本段结果按扫描顺序追加到前面已取得的对象之后。
		  ret_objects.insert(
		    ret_objects.end(),
		    next_objects.begin(),
		    next_objects.end());
		  // 用索引返回的游标替换旧值，并按实际返回数量扣减额度。
		  std::get<1>(ret) = std::get<1>(_ret);
		  assert(limit >= next_objects.size());
		  limit -= next_objects.size();
		  DEBUGT("got {} objects, left limit {}",
		    t, next_objects.size(), limit);
		  // 还有额度时必须已到段尾或全局末尾。
		  assert(limit == 0 ||
			 std::get<1>(ret) == pend ||
			 std::get<1>(ret) == ghobject_t::get_max());
		  // 最后一段恰好扫完时把内部边界换回调用者的终点。
		  if (last && std::get<1>(ret) == pend) {
		    std::get<1>(ret) = end;
		  }
		  return list_iertr::make_ready_future<
		    seastar::stop_iteration
		    >(seastar::stop_iteration::no);
		});
	      }
            ).si_then([&ret, FNAME] {
              DEBUG("got {} objects, next={}",
                    std::get<0>(ret).size(), std::get<1>(ret));
              return list_iertr::make_ready_future<
                OnodeManager::list_onodes_bare_ret>(std::move(ret));
            });
          }
        });
      }).safe_then([&ret](auto&& _ret) {
        // 成功后接收本次事务的返回值，包括集合缺失时的空结果。
        ret = std::move(_ret);
      });
    }).safe_then([&ret] {
      return std::move(ret);
    }).handle_error(
      // 冲突重试之外的错误在枚举接口视为异常。
      crimson::ct_error::assert_all(
        "Invalid error in SeaStoreS::list_objects"
      )
    );
  }).finally([this] {
    // 整个枚举请求退出时只扣一次在途计数。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

// 为后续建集合操作准备内存句柄，盘上集合由事务创建。
seastar::future<CollectionRef>
SeaStore::Shard::create_new_collection(const coll_t& cid)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::create_new_collection);
  DEBUG("cid={}", cid);
  return seastar::make_ready_future<CollectionRef>(_get_collection(cid));
}

// 打开集合前核对它确实归属当前核和当前存储槽。
seastar::future<CollectionRef>
SeaStore::Shard::open_collection(const coll_t& cid)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::open_collection);
  DEBUG("cid={} ...", cid);
  // 从持久化集合表列举归属，不能仅凭内存句柄判断存在性。
  return list_collections(
  ).then([cid, this, FNAME] (auto colls_cores) {
    // 匹配集合标识、核号和槽号后才返回缓存句柄。
    if (auto found = std::find(colls_cores.begin(),
                               colls_cores.end(),
                               std::make_pair(cid, std::make_pair(seastar::this_shard_id(), store_index)));
      found != colls_cores.end()) {
      DEBUG("cid={} exists", cid);
      return seastar::make_ready_future<CollectionRef>(_get_collection(cid));
    } else {
      DEBUG("cid={} not exists", cid);
      // 找不到本地归属时返回空引用。
      return seastar::make_ready_future<CollectionRef>();
    }
  });
}

// 该接口当前直接完成，没有把池选项写入集合表。
seastar::future<>
SeaStore::Shard::set_collection_opts(CollectionRef c,
                                        const pool_opts_t& opts)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::set_collection_opts);
  DEBUG("cid={}, opts={} not implemented", c->get_cid(), opts);
  //TODO
  return seastar::now();
}

// 列举本槽的持久化集合并附上调用时所需的核号和槽号。
seastar::future<std::vector<coll_core_t>>
SeaStore::Shard::list_collections()
{
  // 空槽贡献空列表，不访问未初始化的管理器。
  if(!store_active) {
    return seastar::make_ready_future<std::vector<coll_core_t>>();
  }
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // 将结果容器保留到异步查询及冲突重试全部结束。
  return seastar::do_with(
    std::vector<coll_core_t>(),
    [this](auto &ret) {
      // 读冲突时重新取得根和集合内容。
      return repeat_eagain([this, &ret] {
        ++(shard_stats.repeat_read_num);

        return transaction_manager->with_transaction_intr(
          Transaction::src_t::READ,
          "list_collections",
	  CACHE_HINT_TOUCH,
          [this, &ret](auto& t)
        {
          LOG_PREFIX(SeaStoreS::list_collections);
          DEBUGT("...", t);
          // 在同一事务视图中解析根并列出集合。
          return transaction_manager->read_collection_root(t
          ).si_then([this, &t](auto coll_root) {
            return collection_manager->list(coll_root, t);
          }).si_then([this, &ret](auto colls) {
            // 按本轮集合数重设输出长度，再将每个集合转换为路由信息。
            ret.resize(colls.size());
            std::transform(
              colls.begin(), colls.end(), ret.begin(),
              [this](auto p) {
              return std::make_pair(p.first, std::make_pair(seastar::this_shard_id(), store_index));
            });
          });
        });
      }).safe_then([&ret] {
        return seastar::make_ready_future<std::vector<coll_core_t>>(ret);
      });
    }
  ).handle_error(
    // 无法通过重试解决的错误触发断言。
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::list_collections"
    )
  ).finally([this] {
    // 无论枚举结果是否为空都归还本次在途读计数。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

// 根据对象逻辑大小裁剪字节范围后交给数据处理器读取。
base_iertr::future<ceph::bufferlist>
SeaStore::Shard::_read(
  Transaction& t,
  Onode& onode,
  uint64_t offset,
  std::size_t len,
  uint32_t op_flags)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::_read);
  size_t size = onode.get_layout().size;
  // 起点已在末尾或更远时直接返回空数据，避免无符号减法下溢。
  if (offset >= size) {
    DEBUGT("0x{:x}~0x{:x} onode-size=0x{:x} flags=0x{:x}, got none",
           t, offset, len, size, op_flags);
    return seastar::make_ready_future<ceph::bufferlist>();
  }

  DEBUGT("0x{:x}~0x{:x} onode-size=0x{:x} flags=0x{:x} ...",
         t, offset, len, size, op_flags);
  // 长度为零表示一直读到末尾，非零请求也不能越过对象大小。
  size_t corrected_len = (len == 0) ?
    size - offset :
    std::min(size - offset, len);

  // 把当前事务和对象节点一起传入，按该视图解析数据映射。
  return ObjectDataHandler(max_object_size).read(
    ObjectDataHandler::context_t{
      *transaction_manager,
      t,
      onode,
    },
    offset,
    corrected_len
  ).si_then([FNAME, &t](auto bl) {
    DEBUGT("got bl length=0x{:x}", t, bl.length());
    return bl;
  });
}

// 执行一次对象读取，冲突重试覆盖节点定位和数据读取。
SeaStore::Shard::read_errorator::future<ceph::bufferlist>
SeaStore::Shard::read(
  CollectionRef ch,
  const ghobject_t& oid,
  uint64_t offset,
  size_t len,
  uint32_t op_flags)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected data error
  if (_debug_data_eio(oid)) {
    LOG_PREFIX(SeaStoreS::read);
    ERROR("injected data error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::input_output_error::make();
  }

  // 每轮按同一对象标识重新定位节点，读取提示随事务传递。
  return repeat_with_onode<ceph::bufferlist>(
    ch,
    oid,
    Transaction::src_t::READ,
    "read",
    op_type_t::READ,
    op_flags,
    [this, offset, len, op_flags](auto &t, auto &onode) {
    // 将原始字节范围交给内部读取函数裁剪。
    return _read(t, onode, offset, len, op_flags);
  }).finally([this] {
    // 成功和错误都在重试循环外结清在途计数。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

// 只查对象节点是否存在，无需读取数据区间。
SeaStore::Shard::base_errorator::future<bool>
SeaStore::Shard::exists(
  CollectionRef c,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::exists);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // 只有成功找到节点才会进入返回真的回调。
  return repeat_with_onode<bool>(
    c,
    oid,
    Transaction::src_t::READ,
    "exists",
    op_type_t::READ,
    op_flags,
    [FNAME](auto& t, auto&) {
    DEBUGT("exists", t);
    return seastar::make_ready_future<bool>(true);
  }).handle_error(
    // 仅把对象缺失映射为假，其他意外错误触发断言。
    crimson::ct_error::enoent::handle([FNAME] {
      DEBUG("not exists");
      return seastar::make_ready_future<bool>(false);
    }),
    crimson::ct_error::assert_all("unexpected error")
  ).finally([this] {
    // 查无对象也结束这次在途读。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

// 按区间顺序串行读取并拼接结果，每段独立进入读事务。
SeaStore::Shard::read_errorator::future<ceph::bufferlist>
SeaStore::Shard::readv(
  CollectionRef ch,
  const ghobject_t& _oid,
  interval_set<uint64_t>& m,
  uint32_t op_flags)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::readv);
  DEBUG("cid={} oid={} op_flags=0x{:x} {} intervals",
        ch->get_cid(), _oid, op_flags, m.num_intervals());

  // 这里保存对象标识和累积缓冲区，区间集仍由调用方持有到遍历结束。
  return seastar::do_with(
    _oid,
    ceph::bufferlist{},
    [ch, op_flags, this, FNAME, &m](auto &oid, auto &ret) {
    // 按区间集迭代顺序消费偏移和字节长度。
    return crimson::do_for_each(
      m,
      [ch, op_flags, this, &oid, &ret](auto &p) {
      // 每段独立处理冲突，某段失败时不返回先前的部分结果。
      return read(
	ch, oid, p.first, p.second, op_flags
	).safe_then([&ret](auto bl) {
        // 接管本段缓冲区，区间之间的空隙不补零。
        ret.claim_append(bl);
      });
    }).safe_then([&ret, FNAME] {
      DEBUG("got bl length=0x{:x}", ret.length());
      return read_errorator::make_ready_future<ceph::bufferlist>
        (std::move(ret));
    });
  });
}

// 优先从节点内联区读取对象信息和快照集。
SeaStore::Shard::omaptree_get_value_ret
SeaStore::Shard::_get_attr(
  Transaction& t,
  Onode& onode,
  std::string_view name) const
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::_get_attr);
  auto& layout = onode.get_layout();
  // 名称匹配且内联长度非零时只复制有效字节。
  if (name == OI_ATTR && layout.oi_size) {
    ceph::bufferlist bl;
    bl.append(ceph::bufferptr(&layout.oi[0], layout.oi_size));
    DEBUGT("got OI_ATTR, value length=0x{:x}", t, bl.length());
    return seastar::make_ready_future<ceph::bufferlist>(std::move(bl));
  }
  // 快照集有独立的内联长度，不能沿用对象信息的长度。
  if (name == SS_ATTR && layout.ss_size) {
    ceph::bufferlist bl;
    bl.append(ceph::bufferptr(&layout.ss[0], layout.ss_size));
    DEBUGT("got SS_ATTR, value length=0x{:x}", t, bl.length());
    return seastar::make_ready_future<ceph::bufferlist>(std::move(bl));
  }
  // 其他属性和溢出的特殊属性统一到扩展属性树查找。
  return omaptree_get_value(t, get_omap_root(omap_type_t::XATTR, onode), name);
}

// 在可重试的读事务中查一个属性，区分对象缺失和属性缺失。
SeaStore::Shard::get_attr_errorator::future<ceph::bufferlist>
SeaStore::Shard::get_attr(
  CollectionRef ch,
  const ghobject_t& oid,
  std::string_view name,
  uint32_t op_flags) const
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected metadata error
  // Use enodata error since get_attr_errorator doesn't include input_output_error
  if (_debug_mdata_eio(oid)) {
    LOG_PREFIX(SeaStoreS::get_attr);
    ERROR("injected metadata error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::enodata::make();
  }

  // 按值捕获属性名视图，底层字符仍由调用方持有。
  return repeat_with_onode<ceph::bufferlist>(
    ch,
    oid,
    Transaction::src_t::READ,
    "get_attr",
    op_type_t::GET_ATTR,
    op_flags,
    [this, name](auto &t, auto& onode) {
    // 节点查找成功后才检查属性存储位置。
    return _get_attr(t, onode, name);
  }).handle_error(
    // 普通读取路径把输入输出错误视为异常，其余声明的错误继续上交。
    crimson::ct_error::input_output_error::assert_failure(
      "EIO when getting attrs"),
    crimson::ct_error::pass_further_all{}
  ).finally([this] {
    // 属性缺失也必须扣回在途数。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

// 读取树中属性并补入节点内联的特殊属性。
base_iertr::future<SeaStore::Shard::attrs_t>
SeaStore::Shard::_get_attrs(
  Transaction& t,
  Onode& onode)
{
  assert(store_active);
  auto& layout = onode.get_layout();
  // 不指定起始键，从扩展属性树开头取值。
  return omaptree_get_values(
    t, get_omap_root(omap_type_t::XATTR, onode), std::nullopt
  ).si_then([&layout, &t](auto p) {
    LOG_PREFIX(SeaStoreS::_get_attrs);
    auto& attrs = std::get<1>(p);
    DEBUGT("got OI length=0x{:x}, SS length=0x{:x}",
           t, (uint32_t)layout.oi_size, (uint32_t)layout.ss_size);
    ceph::bufferlist bl;
    // 对象信息有内联内容时按有效长度加入结果。
    if (layout.oi_size) {
      bl.append(ceph::bufferptr(&layout.oi[0], layout.oi_size));
      attrs.emplace(OI_ATTR, std::move(bl));
    }
    // 快照集独立追加，复用缓冲区前清除原内容。
    if (layout.ss_size) {
      bl.clear();
      bl.append(ceph::bufferptr(&layout.ss[0], layout.ss_size));
      attrs.emplace(SS_ATTR, std::move(bl));
    }
    return seastar::make_ready_future<attrs_t>(std::move(attrs));
  });
}

// 用一次可重试读取合并对象的两类属性来源。
SeaStore::Shard::get_attrs_ertr::future<SeaStore::Shard::attrs_t>
SeaStore::Shard::get_attrs(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected metadata error (matches get_attr behavior)
  if (_debug_mdata_eio(oid)) {
    LOG_PREFIX(SeaStoreS::get_attrs);
    ERROR("injected metadata error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::enoent::make();
  }

  // 发生读冲突时重新定位节点并重新组装属性表。
  return repeat_with_onode<attrs_t>(
    ch,
    oid,
    Transaction::src_t::READ,
    "get_attrs",
    op_type_t::GET_ATTRS,
    op_flags,
    [this](auto &t, auto& onode) {
    return _get_attrs(t, onode);
  }).handle_error(
    // 这里断言输入输出错误，其他错误按接口继续传递。
    crimson::ct_error::input_output_error::assert_failure(
      "EIO when getting attrs"),
    crimson::ct_error::pass_further_all{}
  ).finally([this] {
    // 退出异步链时结清本次查询。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

// 从对象布局推导逻辑长度和块数，不扫描实际分配的区间。
seastar::future<struct stat> SeaStore::Shard::_stat(
  Transaction& t,
  Onode& onode,
  const ghobject_t& oid)
{
  LOG_PREFIX(SeaStoreS::_stat);
  struct stat st;
  auto &olayout = onode.get_layout();
  st.st_size = olayout.size;
  // 块数按主设备块大小向上取整，稀疏空洞也算入逻辑长度。
  st.st_blksize = primary_device->get_block_size();
  st.st_blocks = (st.st_size + st.st_blksize - 1) / st.st_blksize;
  st.st_nlink = 1;
  DEBUGT("oid={}, size=0x{:x}, blksize=0x{:x}",
         t, oid, st.st_size, st.st_blksize);
  return seastar::make_ready_future<struct stat>(st);
}

// 查询对象状态并保留对象缺失和输入输出错误。
SeaStore::Shard::stat_ertr::future<struct stat> SeaStore::Shard::stat(
  CollectionRef c,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  // 空槽直接返回默认结果，无需建立读事务。
  if(!store_active) {
    return stat_ertr::make_ready_future<struct stat>();
  }
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected metadata error (matches BlueStore::stat -EIO behavior)
  if (_debug_mdata_eio(oid)) {
    LOG_PREFIX(SeaStoreS::stat);
    ERROR("injected metadata error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::input_output_error::make();
  }

  // 节点定位成功后才根据当前布局构造状态。
  return repeat_with_onode<struct stat>(
    c,
    oid,
    Transaction::src_t::READ,
    "stat",
    op_type_t::STAT,
    op_flags,
    [this, oid](auto &t, auto &onode) {
    return _stat(t, onode, oid);
  }).handle_error(
    // 只向上层传递接口列出的两种错误。
    crimson::ct_error::enoent::pass_further{},
    crimson::ct_error::input_output_error::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::stat"
    )
  ).finally([this] {
    // 查询结束统一释放在途读计数。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

// 通过保留的扩展属性键读取对象映射头。
SeaStore::Shard::get_attr_errorator::future<ceph::bufferlist>
SeaStore::Shard::omap_get_header(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(store_active);
  return get_attr(ch, oid, OMAP_HEADER_XATTR_KEY, op_flags);
}

// 普通映射和日志型映射复用一个根槽，实际类型由根记录决定。
omap_root_t SeaStore::Shard::select_log_omap_root(Onode& onode) const
{
  assert(store_active);
  // OMAP and LOG exclusively share the same omap_root
  return get_omap_root(omap_type_t::OMAP, onode);
}

// 从指定对象的映射中选取调用者指定的键。
SeaStore::Shard::read_errorator::future<SeaStore::Shard::omap_values_t>
SeaStore::Shard::omap_get_values(
  CollectionRef ch,
  const ghobject_t &oid,
  const omap_keys_t &keys,
  uint32_t op_flags)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected metadata error
  if (_debug_mdata_eio(oid)) {
    LOG_PREFIX(SeaStoreS::omap_get_values);
    ERROR("injected metadata error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::input_output_error::make();
  }

  // 键集按值捕获，冲突后可在新事务中重新查询。
  return repeat_with_onode<omap_values_t>(
    ch,
    oid,
    Transaction::src_t::READ,
    "omap_get_values",
    op_type_t::OMAP_GET_VALUES,
    op_flags,
    [this, keys](auto &t, auto &onode)
  {
    // 从本轮节点获取共享根，交给按类型分派的批量查询。
    auto root = select_log_omap_root(onode);
    return omaptree_get_values(
      t, std::move(root), keys);
  }).finally([this] {
    // 在整个键集查询完成后结清在途读。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

// 遍历对象映射，冲突重入时允许调用方决定是否继续。
SeaStore::Shard::read_errorator::future<ObjectStore::omap_iter_ret_t>
SeaStore::Shard::omap_iterate(
  CollectionRef ch,
  const ghobject_t &oid,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback,
  uint32_t op_flags,
  omap_iterate_conf_t on_conflict)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);
  // 跨重试保留可变游标和取得节点后进入回调的次数，查节点时的冲突不计数。
  return seastar::do_with(
    std::move(start_from),
    uint32_t(0),
    [this, ch, &oid, callback, op_flags, on_conflict] (
    auto &start_from, auto &conflict_counter)
  {
    // 每次尝试先在新的读事务中查找对象节点。
    return repeat_with_onode<ObjectStore::omap_iter_ret_t>(
      ch,
      oid,
      Transaction::src_t::READ,
      "omap_iterate",
      op_type_t::OMAP_ITERATE,
      op_flags,
      [this, &start_from, callback, on_conflict, &conflict_counter](auto &t, auto &onode)
    {
      // 在递增前检查计数上限，避免回绕后误判为首次遍历。
      ceph_assert(conflict_counter < std::numeric_limits<uint32_t>::max());
      conflict_counter++;
      // 仅在重复进入且提供冲突回调时通知调用方。
      if (conflict_counter > 1 && on_conflict) {
	// This means conflict occurs
	auto ret = on_conflict();
	// 回调要求停止时直接返回，不再向用户交付键值。
	if (ret == ObjectStore::omap_iter_ret_t::STOP) {
	  return base_iertr::make_ready_future<ObjectStore::omap_iter_ret_t>(ret);
	}
      }
      // 继续遍历时从新节点重取根，避免沿用冲突前的树。
      auto root = select_log_omap_root(onode);
      return omaptree_iterate(
        t, std::move(root), start_from, callback);
    }).finally([this] {
      // 正常结束或提前停止都只结清一次在途读。
      assert(shard_stats.pending_read_num);
      --(shard_stats.pending_read_num);
    });
  });
}

// 将映射查询限制在对象逻辑长度以内。
base_iertr::future<SeaStore::Shard::fiemap_ret_t>
SeaStore::Shard::_fiemap(
  Transaction &t,
  Onode &onode,
  uint64_t off,
  uint64_t len) const
{
  LOG_PREFIX(SeaStoreS::_fiemap);
  size_t size = onode.get_layout().size;
  // 起点越界时没有可返回的映射区间。
  if (off >= size) {
    DEBUGT("0x{:x}~0x{:x} onode-size=0x{:x}, got none",
           t, off, len, size);
    return seastar::make_ready_future<std::map<uint64_t, uint64_t>>();
  }
  DEBUGT("0x{:x}~0x{:x} onode-size=0x{:x} ...",
         t, off, len, size);
  // 零长度查询覆盖剩余对象，其他长度截到末尾。
  size_t adjust_len = (len == 0) ?
    size - off:
    std::min(size - off, len);
  // 保持数据处理器存活直到异步映射查询结束。
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [this, off, adjust_len, &t, &onode](auto &objhandler) {
    // 在当前节点和事务下查询区间，无需读取对象内容。
    return objhandler.fiemap(
      ObjectDataHandler::context_t{
        *transaction_manager,
        t,
        onode,
      },
      off,
      adjust_len);
  }).si_then([FNAME, &t](auto ret) {
    DEBUGT("got {} intervals", t, ret.size());
    return ret;
  });
}

// 在读冲突时连同对象定位一起重试映射查询。
SeaStore::Shard::read_errorator::future<SeaStore::Shard::fiemap_ret_t>
SeaStore::Shard::fiemap(
  CollectionRef ch,
  const ghobject_t& oid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // 固定请求的字节范围，每轮根据新布局重新裁剪。
  return repeat_with_onode<fiemap_ret_t>(
    ch,
    oid,
    Transaction::src_t::READ,
    "fiemap",
    op_type_t::READ,
    op_flags,
    [this, off, len](auto &t, auto &onode) {
    return _fiemap(t, onode, off, len);
  }).finally([this] {
    // 映射返回或报错后统一扣回在途数。
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

void SeaStore::Shard::transaction_dump(ceph::os::Transaction &t) {
  LOG_PREFIX(SeaStoreS::transaction_dump);
  ERROR("");
  JSONFormatter f(true);
  f.open_object_section("transaction");
  t.dump(&f);
  f.close_section();
  std::stringstream str;
  f.flush(str);
  ERROR("{}", str.str());
}

// Whether a client txn may be merged with others into one seastore batch
// (build_next_batch). Default is yes, specific op patterns opt out and run solo.
//
// OMAP removals (OP_OMAP_RMKEYS / OP_OMAP_RMKEYRANGE) run solo only on a
// pgmeta object, i.e. a pg log trim: the pgmeta omap is kept by LogManager,
// whose removals do not see the entries that earlier transactions of the
// same batch appended. Other objects keep their omap in the omap btree, so
// their removals, such as RGW bucket index updates, are batched.
// 预扫操作码，任一需要隔离的操作都会让整个外部事务单独成批。
static bool txn_is_batchable(ceph::os::Transaction& t)
{
  using ceph::os::Transaction;
  auto i = t.begin();
  // 只检查操作头，执行阶段会从头创建新的解码迭代器。
  while (i.have_op()) {
    auto op = i.decode_op();
    switch (op->op) {
    case Transaction::OP_OMAP_RMKEYS:
    case Transaction::OP_OMAP_RMKEYRANGE:
      // 归置组元数据删键需隔离，避免日志管理器遗漏同批先前追加的记录。
      if (i.get_oid(op->oid).is_pgmeta()) {
        return false;
      }
      break;
    // 克隆和集合结构变更都在此截断合批。
    case Transaction::OP_CLONE:
    case Transaction::OP_CLONERANGE:
    case Transaction::OP_CLONERANGE2:
    case Transaction::OP_MKCOLL:
    case Transaction::OP_RMCOLL:
    case Transaction::OP_SPLIT_COLLECTION2:
    case Transaction::OP_MERGE_COLLECTION:
    case Transaction::OP_COLL_SET_BITS:
      return false;
    default:
      break;
    }
  }
  // 所有操作都允许合并时仍需检查特性和容量限制。
  return true;
}

// 接收上层已取走回调的事务，返回只代表该条目完成的异步结果。
seastar::future<> SeaStore::Shard::do_transaction_no_callbacks(
  CollectionRef _ch,
  ceph::os::Transaction&& _t)
{
  LOG_PREFIX(SeaStoreS::do_transaction_no_callbacks);
  assert(store_active);
  ++(shard_stats.io_num);

  // 先将事务所有权移到本分片队尾，调度期间调用者可释放原对象。
  auto& entry = pending_txns.emplace_back();
  entry.txn = std::move(_t);
  // 入队时缓存隔离判断和编码字节数，组批时无需重复扫描操作。
  entry.batchable = txn_is_batchable(entry.txn);
  entry.bytes = entry.txn.get_num_bytes();
  // payload plus, per op, a block of alignment and a block of metadata
  // 为每个操作多估两个设备块，用于限制单条日志记录的大小。
  entry.journal_bytes = entry.bytes +
    entry.txn.get_num_ops() * 2 * primary_device->get_block_size();
  entry.enqueued = std::chrono::steady_clock::now();
  // 调度可能立即移走队首，先从该请求的 promise 取出 future。
  auto fut = entry.pr.get_future();
  DEBUG("enqueue cid={} queue_depth={} in_flight={}",
        _ch->get_cid(), pending_txns.size(), batch_in_flight);
  // 本核已有调度循环时只入队，由正在执行的循环继续取走。
  if (!batch_in_flight) {
    // 在启动协程前同步置位，避免等待期间又启动第二个消费者。
    batch_in_flight = true;
    DEBUG("gate closed, starting dispatch");
    // 调度协程负责排空分片队列，调用者只等本条请求的 future。
    std::ignore = dispatch_batches();
  }
  return fut;
}

// 从队首取连续且兼容的一组事务，边界条目留给下一批。
std::vector<ceph::os::Transaction> SeaStore::Shard::build_next_batch(
  std::vector<seastar::promise<>>& pending_txns_promises,
  std::vector<std::chrono::steady_clock::time_point>& enqueued)
{
  std::vector<ceph::os::Transaction> batch;
  bool first = true;
  uint64_t batch_features = 0;
  uint64_t batch_bytes = 0;
  uint64_t batch_journal_bytes = 0;
  // 日志后端提供一次可写的最大长度，另有可选的批次数量和字节限制。
  const uint64_t journal_max =
    transaction_manager->get_journal()->get_max_write_length();
  // 逐项检查队首，不能跳过不兼容条目去合并后面的事务。
  while (!pending_txns.empty()) {
    const bool no_batch = !pending_txns.front().batchable;
    // 非首项要求可合批且数据特性与首项相同。
    if (!first &&
        (no_batch || pending_txns.front().txn.get_data_features() != batch_features)) {
      // Batch boundary: seal what we have so far in the batch
      break;
    }
    // 首项豁免容量检查以保证出队进度，配置为零仅关闭对应的可选限制。
    if (!first &&
        ((batch_max_txns && pending_txns_promises.size() >= batch_max_txns) ||
         (batch_max_bytes &&
          batch_bytes + pending_txns.front().bytes > batch_max_bytes) ||
         batch_journal_bytes + pending_txns.front().journal_bytes > journal_max)) {
      break;
    }
    // 确认接纳后才累计事务字节和估计日志字节。
    batch_bytes += pending_txns.front().bytes;
    batch_journal_bytes += pending_txns.front().journal_bytes;
    // 先移出事务和对应的 promise，再销毁队首条目。
    auto e = std::move(pending_txns.front());
    pending_txns.pop_front();
    // 首项确定整批共用的数据特性。
    if (first) {
      batch_features = e.txn.get_data_features();
      first = false;
    }
    // 三个容器按同一顺序保存事务、完成端和入队时刻。
    batch.push_back(std::move(e.txn));
    pending_txns_promises.push_back(std::move(e.pr));
    enqueued.push_back(e.enqueued);
    // 独占事务作为首项取出后立即封批。
    if (no_batch) {
      // no_batch runs solo (never is batched)
      break;
    }
  }
  return batch;
}

// 单个调度循环按批等待提交并逐个唤醒原请求。
seastar::future<> SeaStore::Shard::dispatch_batches()
{
  LOG_PREFIX(SeaStoreS::dispatch_batches);
  // 每批完成后重新检查队列，接收等待期间追加的事务。
  while (!pending_txns.empty()) {
    std::vector<seastar::promise<>> pending_txns_promises;
    std::vector<std::chrono::steady_clock::time_point> enqueued;
    // 完成端留在调度协程中，不随事务一起移入提交函数。
    auto batch = build_next_batch(pending_txns_promises, enqueued);
    auto batch_start = std::chrono::steady_clock::now();
    for (auto t : enqueued) {
      add_stage_latency_sample(
        stats.stage_lat, txn_stage_t::QUEUE_WAIT, batch_start - t);
    }
    uint64_t total_ops = 0;
    uint64_t total_bytes = 0;
    for (auto& t : batch) {
      total_ops += t.get_num_ops();
      total_bytes += t.get_num_bytes();
    }
    DEBUG("draining {} txns, committing batch ({} ops)",
          pending_txns_promises.size(), total_ops);
    add_batch_sample(pending_txns_promises.size(), total_bytes);
    // run_one_batch 先借用本协程的 batch，取得写门后才把事务移入批上下文。
    co_await run_one_batch(std::move(batch));
    DEBUG("committed batch of {} txns", pending_txns_promises.size());
    // 整批提交成功后逐个唤醒请求，跨核调用由外层回到发起核执行完成回调。
    for (auto& p : pending_txns_promises) {
      p.set_value();
    }
  }
  DEBUG("drained, gate open");
  // 只有正常排空路径在此清除标志，卸载等待者和下一个入队者都据此判断。
  batch_in_flight = false;
}

// 将多个有序的外部事务翻译为一次受分片写门保护的内部提交。
seastar::future<> SeaStore::Shard::run_one_batch(
  std::vector<ceph::os::Transaction>&& _txns)
{
  LOG_PREFIX(SeaStoreS::run_one_batch);
  ++(shard_stats.pending_io_num);
  ++(shard_stats.starting_io_num);

  auto begin_timestamp = seastar::lowres_clock::now();
  uint32_t flags = 0;
  std::size_t total_bytes = 0;
  std::size_t total_ops = 0;
  // 合并各事务的访问提示，按整批字节数和操作数估算空间。
  for (auto& t : _txns) {
    flags |= t.get_fadvise_flags();
    total_bytes += t.get_num_bytes();
    total_ops += t.get_num_ops();
  }

  assert(shard_stats.starting_io_num);
  --(shard_stats.starting_io_num);
  ++(shard_stats.waiting_throttler_io_num);

  auto t_pre_throttler = seastar::lowres_clock::now();
  // 整批只消耗一个并发名额，等待期间尚未占用写门。
  co_await throttler.get(1);
  auto throttler_wait = seastar::lowres_clock::now() - t_pre_throttler;

  assert(shard_stats.waiting_throttler_io_num);
  --(shard_stats.waiting_throttler_io_num);
  ++(shard_stats.processing_inlock_io_num);

  // Reserve before taking the writer gate, see writer_gate_t.
  // 日志组批估值与写前空间预算用途不同，这里另计每个操作的元数据。
  const auto usage = estimate_writer_usage(total_bytes, total_ops);
  auto t_pre_reserve = seastar::lowres_clock::now();
  // 写前预留串行执行，额度不足时撤销已取得的部分，在门外等需要写门的后台任务腾出空间。
  co_await transaction_manager->reserve_writer_usage(usage);
  auto reserve_wait = seastar::lowres_clock::now() - t_pre_reserve;
  // 作用域退出时归还预算，析构顺序使写门先释放。
  auto release_usage = seastar::defer([this, usage] {
    transaction_manager->release_writer_usage(usage);
  });

  auto t_pre_gate = seastar::lowres_clock::now();
  // 与本分片的元数据写和后台写互斥，普通读事务不取此门。
  auto gate_units =
    co_await transaction_manager->get_writer_gate().acquire();
  auto gate_wait = seastar::lowres_clock::now() - t_pre_gate;

  // Created under the gate, destroyed before it, see writer_gate_t.
  // 上下文在门内创建并先于门凭据析构，整批共享一个可修改事务。
  internal_context_t ctx{
    std::move(_txns),
    transaction_manager->create_transaction(
      Transaction::src_t::MUTATE,
      "do_transaction",
      flags)
  };
  // 登记事务编号，使底层识别已持门的写入并避免再次等待后台。
  transaction_manager->get_writer_gate().set_holder(*ctx.transaction);

  // 构造和提交使用同一可中断事务上下文。
  co_await with_trans_intr(
    *ctx.transaction,
    seastar::coroutine::lambda([&ctx, &usage, total_ops, total_bytes, this, FNAME](auto &t)
			       -> tm_ret {
      ++(shard_stats.repeat_io_num);
#ifndef NDEBUG
      TRACET(" transaction dump:\n", t);
      for (auto& ext_t : ctx.ext_transactions) {
        JSONFormatter f(true);
        f.open_object_section("transaction");
        ext_t.dump(&f);
        f.close_section();
        std::stringstream str;
        f.flush(str);
        TRACET("{}", t, str.str());
      }
#endif

      DEBUGT("{} txns, {} operations, 0x{:x} bytes ...",
	     t,
	     ctx.ext_transactions.size(),
	     total_ops,
	     total_bytes);

      // 多事务批次才需要按真实集合名和对象名跨事务复用节点。
      onode_cache_t onodes(ctx.ext_transactions.size() > 1);
      size_t current_op = 0;

      auto build_start = seastar::lowres_clock::now();
      // 按入队顺序执行，各外部事务有独立的操作流和索引表。
      for (auto& ext_t : ctx.ext_transactions) {
        auto iter = ext_t.begin();
        // 清除只在当前编码表内有效的数字索引，保留批内实名缓存。
        onodes.reset_for_txn();
        // 串行消费本事务的操作及附带数据。
        while (iter.have_op()) {
          current_op++;
          DEBUGT("processing op {} of {}", t, current_op, total_ops);
          // 等当前操作的节点和映射变更完成后再解码下一条。
          co_await _do_transaction_step(ctx, onodes, iter);
        }
      }
      ctx.build_time += seastar::lowres_clock::now() - build_start;

      // 到这里仅完成批内操作构造，尚未提交日志。
      DEBUGT("completed all {} ops", t, total_ops);
      auto submit_start = seastar::lowres_clock::now();
      // 整批提交一次，段式后端的延迟外置写在更新映射前执行，随机块后端的预分配写在其后执行。
      co_await transaction_manager->submit_transaction(
        // 持门期间只尝试即时补差，失败时记录超额并继续提交，原预算仍由本协程归还。
        *ctx.transaction, &usage);
      // 日志提交回调已完成缓存提交和日志尾更新，排序句柄也已完成。
      ctx.submit_time += seastar::lowres_clock::now() - submit_start;
    })
  ).handle_error(
    // 这里捕获的事务错误会终止进程，没有逐条重试或部分成功应答。
    crimson::ct_error::all_same_way([FNAME, &ctx](auto e) {
      for (auto& ext_t : ctx.ext_transactions) {
        transaction_dump(ext_t);
      }
      ceph_abort_msg(fmt::format("{} unexpected error: {}", FNAME, e));
      return seastar::now();
    })
  );

  DEBUGT("done", *ctx.transaction);
  {
    auto& pd = ctx.transaction->get_phase_durations();
    auto total = seastar::lowres_clock::now() - begin_timestamp;
    auto total_ms = std::chrono::duration_cast<
      std::chrono::duration<double, std::milli>>(total).count();

    const std::array<
      std::pair<txn_stage_t, seastar::lowres_clock::duration>,
      STAGE_MAX - 1 /* QUEUE_WAIT is sampled in dispatch_batches() */>
      stage_samples = {{
        {txn_stage_t::THROTTLER_WAIT,        throttler_wait},
        {txn_stage_t::WRITER_RESERVE,        reserve_wait},
        {txn_stage_t::WRITER_GATE_WAIT,      gate_wait},
        {txn_stage_t::BUILD,                 ctx.build_time},
        {txn_stage_t::BUILD_GET_ONODE,       ctx.get_onode_time},
        {txn_stage_t::SUBMIT_TOTAL,          ctx.submit_time},
        {txn_stage_t::SUBMIT_RESERVE,        pd.reserve},
        {txn_stage_t::SUBMIT_OOL_WRITE,      pd.ool_write},
        {txn_stage_t::SUBMIT_LBA_UPDATE,     pd.lba_update},
        {txn_stage_t::SUBMIT_PREPARE_ENTER,  pd.prepare_enter},
        {txn_stage_t::SUBMIT_PREPARE_RECORD, pd.prepare_record},
        {txn_stage_t::SUBMIT_JOURNAL,        pd.journal},
      }};

    for (auto& [stage, dur] : stage_samples) {
      add_stage_latency_sample(stats.stage_lat, stage, dur);
      if (total_ms > TAIL_SLOW_MS) {
        add_stage_latency_sample(stats.stage_lat_slow, stage, dur);
      }
      if (total_ms > TAIL_VERY_SLOW_MS) {
        add_stage_latency_sample(stats.stage_lat_very_slow, stage, dur);
      }
    }
    add_latency_sample(op_type_t::DO_TRANSACTION, total);
  }

  add_onode_tree_sample(ctx.transaction->get_onode_tree_stats());

  // 正常提交后归还限流名额，写门和空间预算由作用域对象释放。
  throttler.put();

  assert(shard_stats.pending_io_num);
  --(shard_stats.pending_io_num);
  // XXX: it's wrong to assume no failure
  --(shard_stats.processing_postlock_io_num);
}


// 先在本分片写队列排入空事务，再沿事务管理器流水线刷新日志。
seastar::future<> SeaStore::Shard::flush(CollectionRef ch)
{
  assert(store_active);
  ++(shard_stats.flush_num);
  ++(shard_stats.pending_flush_num);

  // 空事务也必须等所在批次完成，避免刷新越过尚未送入流水线的写。
  return do_transaction_no_callbacks(
    ch, ceph::os::Transaction{}
  ).then([this] {
    // 保留排序句柄直到日志刷新完成。
    return seastar::do_with(
      get_dummy_ordering_handle(),
      [this](auto &handle) {
	// 依次经过预留、外置写与映射、准备阶段后才刷新日志。
	return transaction_manager->flush(handle);
      });
  }).finally([this] {
    // 无论刷新结果如何都撤销在途标记。
    assert(shard_stats.pending_flush_num);
    --(shard_stats.pending_flush_num);
  });
}

// 解码一条外部操作，将变更累积到本批共享的内部事务。
SeaStore::Shard::tm_ret
SeaStore::Shard::_do_transaction_step(
  internal_context_t &ctx,
  onode_cache_t &onodes,
  ceph::os::Transaction::iterator &i)
{
  LOG_PREFIX(SeaStoreS::_do_transaction_step);
  // 操作头和附带数据分别消费，具体分支负责取出对应载荷。
  auto op = i.decode_op();

  using ceph::os::Transaction;
  // 空操作不引用集合或对象，可直接完成。
  if (op->op == Transaction::OP_NOP) {
    DEBUGT("op NOP", *ctx.transaction);
    return tm_iertr::now();
  }

  // 集合级操作先行分派，不需要查找对象节点。
  switch (op->op) {
    case Transaction::OP_RMCOLL:
    {
      coll_t cid = i.get_cid(op->cid);
      DEBUGT("op RMCOLL, cid={} ...", *ctx.transaction, cid);
      // 使用当前事务索引表还原的集合标识删除集合。
      return _remove_collection(ctx, cid);
    }
    case Transaction::OP_MKCOLL:
    {
      coll_t cid = i.get_cid(op->cid);
      DEBUGT("op MKCOLL, cid={} ...", *ctx.transaction, cid);
      // 创建集合时一并记录用于枚举的分裂位数。
      return _create_collection(ctx, cid, op->split_bits);
    }
    case Transaction::OP_COLL_HINT:
    {
      DEBUGT("op COLL_HINT", *ctx.transaction);
      ceph::bufferlist hint;
      // 即使不采用集合提示也要消费缓冲区，以对齐下一条操作的数据。
      i.decode_bl(hint);
      return tm_iertr::now();
    }
    case Transaction::OP_SPLIT_COLLECTION2:
    {
      uint32_t bits = op->split_bits;
      uint32_t rem = op->split_rem;
      coll_t cid = i.get_cid(op->cid);
      coll_t dest_cid = i.get_cid(op->dest_cid);
      DEBUGT("op OP_SPLIT_COLLECTION2, cid={}, dest_cid={}, bits={}, rem={}",
	*ctx.transaction, cid, dest_cid, bits, rem);
      // 由位数和余数决定哪些源对象应迁入目标集合。
      return _split_collection(ctx, cid, bits, rem, dest_cid);
    }
    case Transaction::OP_MERGE_COLLECTION:
    {
      uint32_t bits = op->split_bits;
      coll_t cid = i.get_cid(op->cid);
      coll_t dest_cid = i.get_cid(op->dest_cid);
      DEBUGT("op OP_MERGE_COLLECTION, cid={}, dest_cid={}, bits={}",
	*ctx.transaction, cid, dest_cid, bits);
      // 合并会迁移全部源对象，并为目标保存新的位数。
      return _merge_collection(ctx, cid, dest_cid, bits);
    }
    case Transaction::OP_COLL_SET_BITS:
    {
      uint32_t bits = op->split_bits;
      coll_t cid = i.get_cid(op->cid);
      DEBUGT("op OP_COLL_SET_BITS, cid={}, bits={}",
	*ctx.transaction, cid, bits);
      // 单独更新集合位数时不迁移对象。
      return _collection_set_bits(ctx, cid, bits);
    }
  }

  using onode_iertr = OnodeManager::get_onode_iertr::extend<
    crimson::ct_error::value_too_large>;
  // cid must stay a reference into the iterator: the async lookups outlive a local copy
  // 集合和对象引用指向迭代器自己的索引表，外层等本步结束才推进或销毁迭代器。
  const coll_t &cid = i.get_cid(op->cid);
  // 命中缓存时用已完成的空结果进入公共分派路径。
  auto fut = onode_iertr::make_ready_future<OnodeRef>(OnodeRef());
  bool create = false;
  // 仅这些操作允许在源对象不存在时创建节点。
  if (op->op == Transaction::OP_TOUCH ||
      op->op == Transaction::OP_TOUCH_TEMP ||
      op->op == Transaction::OP_CREATE ||
      op->op == Transaction::OP_WRITE ||
      op->op == Transaction::OP_ZERO) {
    create = true;
  }
  // 用本事务内的集合与对象索引定位槽位，避免同编号不同集合相互覆盖。
  OnodeRef& onode_slot = onodes.slot(op->cid, op->oid);
  // 槽位为空才需要解析对象名并查找批内共享节点。
  if (!onode_slot) {
    const ghobject_t& oid = i.get_oid(op->oid);
    // 同批前一事务可能已修改该节点，命中时直接复用引用。
    if (auto cached = onodes.find_cross(cid, oid); cached) {
      onode_slot = std::move(cached);
    } else {
      auto t0 = seastar::lowres_clock::now();
      // 要求对象已存在的操作保留缺失错误，交给末尾按操作码处理。
      if (!create) {
        DEBUGT("op {}, get oid={} ...",
               *ctx.transaction, (uint32_t)op->op, oid);
        fut = onode_manager->get_onode(*ctx.transaction, cid, oid);
      } else {
        DEBUGT("op {}, get_or_create oid={} ...",
               *ctx.transaction, (uint32_t)op->op, oid);
        // 允许创建时在当前内部事务内查找或插入节点。
        fut = onode_manager->get_or_create_onode(
          *ctx.transaction, cid, oid);
      }
      fut = std::move(fut).si_then([&ctx, t0](auto onode) {
        ctx.get_onode_time += seastar::lowres_clock::now() - t0;
        return onode_iertr::make_ready_future<OnodeRef>(std::move(onode));
      });
    }
  }
  // 等源节点就绪后再决定是否需要第二个节点。
  return fut.si_then([&, op, this, FNAME](auto get_onode)
                      -> OnodeManager::get_or_create_onode_iertr::future<> {
    OnodeRef& onode = onodes.slot(op->cid, op->oid);
    // 缓存命中时槽已有值，只有实际查树的路径才从异步结果填充。
    if (!onode) {
      assert(get_onode);
      onode = get_onode;
      // 同时登记实名索引，供后续外部事务复用。
      onodes.put_cross(cid, i.get_oid(op->oid), onode);
    }
    // 整对象克隆、改名和新版范围克隆还需要目标节点。
    if (op->op == Transaction::OP_CLONE
	|| op->op == Transaction::OP_COLL_MOVE_RENAME
	|| op->op == Transaction::OP_CLONERANGE2) {
      // 目标槽与源槽共用集合索引，使用不同的对象索引。
      OnodeRef& d_onode = onodes.slot(op->cid, op->dest_oid);
      // 目标槽为空时先查跨事务缓存。
      if (!d_onode) {
        const ghobject_t& dest_oid = i.get_oid(op->dest_oid);
        // 命中后直接结束目标查找，避免再次插入节点。
        if (auto cached = onodes.find_cross(cid, dest_oid); cached) {
          d_onode = std::move(cached);
          return OnodeManager::get_or_create_onode_iertr::now();
        }
        DEBUGT("op {}, get_or_create dest oid={} ...",
               *ctx.transaction, (uint32_t)op->op, dest_oid);
        //TODO: use when_all_succeed after making onode tree
        //      support parallel extents loading
        // 串行取得或创建目标，成功后同时填充两级缓存。
        return onode_manager->get_or_create_onode(
          *ctx.transaction, cid, dest_oid
        ).si_then([&d_onode, &onodes, &cid, &dest_oid](auto dest_onode) {
          assert(dest_onode);
          assert(!d_onode);
          d_onode = dest_onode;
          onodes.put_cross(cid, dest_oid, d_onode);
          return seastar::now();
        });
      }
    // 临时对象还需定位正式对象，以便从它取得关联标识。
    } else if (op->op == Transaction::OP_TOUCH_TEMP) {
      OnodeRef& d_onode = onodes.slot(op->cid, op->dest_oid);
      // 已缓存的正式节点可跳过查树。
      if (!d_onode) {
        const ghobject_t& dest_oid = i.get_oid(op->dest_oid);
        // 不同外部事务中相同的正式对象按实名复用。
        if (auto cached = onodes.find_cross(cid, dest_oid); cached) {
          d_onode = std::move(cached);
          return OnodeManager::get_or_create_onode_iertr::now();
        }
        DEBUGT("op {}, get_onode dest oid={} ...",
               *ctx.transaction, (uint32_t)op->op, dest_oid);
        // 正式对象尚不存在时也允许创建。
        return onode_manager->get_or_create_onode(
          *ctx.transaction, cid, dest_oid
        ).si_then([&d_onode, &onodes, &cid, &dest_oid](auto target_onode) {
          d_onode = target_onode;
          // 缓存正式节点，后续操作可以访问刚创建的对象。
          onodes.put_cross(cid, dest_oid, d_onode);
        });
      }
    }
    return OnodeManager::get_or_create_onode_iertr::now();
  // 节点准备完毕才开始消费该操作的可变长参数。
  }).si_then([&ctx, &i, &onodes, op, &cid, this, FNAME]() -> tm_ret {
    const ghobject_t& oid = i.get_oid(op->oid);
    OnodeRef& onode = onodes.slot(op->cid, op->oid);
    assert(onode);
    try {
      switch (op->op) {
      case Transaction::OP_REMOVE:
      {
        DEBUGT("op REMOVE, oid={} ...", *ctx.transaction, oid);
        // 先移除节点关联的映射和数据，再清理缓存引用。
        return _remove(ctx, cid, onode, oid
 ).si_then([&onode, &onodes, &cid, &oid] {
   // 两级缓存都要失效，避免同批重建对象时复用旧节点。
   onode.reset();
   onodes.erase_cross(cid, oid);
 });
      }
      case Transaction::OP_CREATE:
      case Transaction::OP_TOUCH:
      {
        DEBUGT("op {}, oid={} ...",
               *ctx.transaction,
               op->op == Transaction::OP_CREATE ? "CREATE" : "TOUCH",
               oid);
        // 创建和触碰都已在查找阶段保证节点存在。
        return _touch(ctx, *onode);
      }
      case Transaction::OP_TOUCH_TEMP:
      {
        const auto &dest_oid = i.get_oid(op->dest_oid);
        DEBUGT("op {}, temp oid={}, oid={} ...",
               *ctx.transaction,
               "TOUCH_TEMP",
               oid,
               dest_oid);
        // 取出前一阶段准备的正式对象，核对源临时、目标正式的方向。
        OnodeRef& d_onode = onodes.slot(op->cid, op->dest_oid);
        assert(d_onode);
        assert(d_onode->get_hobj() == dest_oid.hobj);
        assert(!dest_oid.hobj.is_temp());
        assert(oid.hobj.is_temp());
        // 先触碰正式对象，确保可以取得它的克隆前缀。
        return _touch(ctx, *d_onode
        ).si_then([&onode, this, &ctx, &d_onode] {
          assert(d_onode);
          // 从正式对象前缀派生标识，换用临时对象所在的池。
          auto prefix = d_onode->get_clone_prefix();
          assert(prefix);
          prefix->set_pool(onode->get_hobj().pool);
          auto object_id = prefix->get_local_object_id();
          // 把关联标识交给临时节点后再初始化其数据布局。
          onode->set_sibling_object_id(object_id);
          return _touch(ctx, *onode);
        });
      }
      case Transaction::OP_WRITE:
      {
        // 写入偏移和长度以字节计，访问提示从外部事务读取。
        uint64_t off = op->off;
        uint64_t len = op->len;
        uint32_t fadvise_flags = i.get_fadvise_flags();
        ceph::bufferlist bl;
        // 消费写入载荷，后续异步写接管缓冲区。
        i.decode_bl(bl);
        DEBUGT("op WRITE, oid={}, 0x{:x}~0x{:x}, flags=0x{:x} ...",
               *ctx.transaction, oid, off, len, fadvise_flags);
        // 数据和节点大小的修改都归入本批事务。
        return _write(
	  ctx, *onode, off, len, std::move(bl),
	  fadvise_flags);
      }
      case Transaction::OP_TRUNCATE:
      {
        uint64_t off = op->off;
        DEBUGT("op TRUNCATE, oid={}, 0x{:x} ...", *ctx.transaction, oid, off);
        // 截断操作把偏移字段解释为新的对象字节数。
        return _truncate(ctx, *onode, off);
      }
      case Transaction::OP_SETATTR:
      {
        // 先解码属性名，再把属性值直接读入单项映射。
        std::string name = i.decode_string();
        std::map<std::string, bufferlist> to_set;
        ceph::bufferlist& bl = to_set[name];
        i.decode_bl(bl);
        DEBUGT("op SETATTR, oid={}, attr name={}, value length=0x{:x} ...",
               *ctx.transaction, oid, name, bl.length());
        ++stats.xattr_set_ops;
        auto start = xattr_clock_t::now();
        // 单属性与多属性共用内联和溢出分配规则。
        return _setattrs(ctx, *onode, std::move(to_set)
        ).si_then([this, start] {
          add_xattr_change_sample(start);
        });
      }
      case Transaction::OP_SETATTRS:
      {
        std::map<std::string, bufferlist> to_set;
        // 一次解码整组键值，保留其余操作的载荷位置。
        i.decode_attrset(to_set);
        DEBUGT("op SETATTRS, oid={}, attrs size={} ...",
               *ctx.transaction, oid, to_set.size());
        ++stats.xattr_set_ops;
        auto start = xattr_clock_t::now();
        // 将整组属性交给同一节点更新路径。
        return _setattrs(ctx, *onode, std::move(to_set)
        ).si_then([this, start] {
          add_xattr_change_sample(start);
        });
      }
      case Transaction::OP_RMATTR:
      {
        // 删除单项只消费名称，没有跟随的值缓冲区。
        std::string name = i.decode_string();
        DEBUGT("op RMATTR, oid={}, attr name={} ...",
               *ctx.transaction, oid, name);
        ++stats.xattr_rm_ops;
        auto start = xattr_clock_t::now();
        // 根据节点当前布局选择清内联槽或删除树键。
        return _rmattr(ctx, *onode, name
        ).si_then([this, start] {
          add_xattr_change_sample(start);
        });
      }
      case Transaction::OP_RMATTRS:
      {
        DEBUGT("op RMATTRS, oid={} ...", *ctx.transaction, oid);
        ++stats.xattr_rm_ops;
        auto start = xattr_clock_t::now();
        // 同时清理内联属性与扩展属性树。
        return _rmattrs(ctx, *onode
        ).si_then([this, start] {
          add_xattr_change_sample(start);
        });
      }
      case Transaction::OP_OMAP_SETKEYS:
      {
        std::map<std::string, ceph::bufferlist> aset;
        // 解码待写键值并取得当前对象的映射根。
        i.decode_attrset(aset);
	auto root = select_log_omap_root(*onode);
        DEBUGT("op OMAP_SETKEYS, oid={}, omap size={}, type={} ...",
               *ctx.transaction, oid, aset.size(), root.get_type());
        // 交出键值所有权，根发生变化时由辅助函数写回节点。
        return omaptree_set_keys(
          *ctx.transaction,
          std::move(root),
          *onode,
          std::move(aset));
      }
      case Transaction::OP_OMAP_SETHEADER:
      {
        ceph::bufferlist bl;
        // 头部是单个缓冲区，存放在保留的扩展属性键下。
        i.decode_bl(bl);
        DEBUGT("op OMAP_SETHEADER, oid={}, length=0x{:x} ...",
               *ctx.transaction, oid, bl.length());
        return _omap_set_header(ctx, *onode, std::move(bl));
      }
      case Transaction::OP_OMAP_RMKEYS:
      {
        omap_keys_t keys;
        // 批量删除只携带键集合，根据共享根类型选择删除实现。
        i.decode_keyset(keys);
	auto root = select_log_omap_root(*onode);
        DEBUGT("op OMAP_RMKEYS, oid={}, omap size={}, type={} ...",
               *ctx.transaction, oid, keys.size(), root.get_type());
        // 将键集合移交给异步删除流程。
        return omaptree_rm_keys(
          *ctx.transaction,
          std::move(root),
          *onode,
          std::move(keys));
      }
      case Transaction::OP_OMAP_RMKEYRANGE:
      {
        std::string first, last;
        // 按编码顺序读取起止键，不能交换两端。
        first = i.decode_string();
        last = i.decode_string();
	auto root = select_log_omap_root(*onode);
        DEBUGT("op OMAP_RMKEYRANGE, oid={}, first={}, last={}, type={}...",
               *ctx.transaction, oid, first, last, root.get_type());
        // 将范围边界和根一起保存到异步操作结束。
        return omaptree_rm_keyrange(
          *ctx.transaction,
          std::move(root),
          *onode,
          std::move(first), std::move(last));
      }
      case Transaction::OP_OMAP_CLEAR:
      {
        DEBUGT("op OMAP_CLEAR, oid={} ...", *ctx.transaction, oid);
        // 同时移除映射头和键值内容。
        return _omap_clear(ctx, *onode);
      }
      case Transaction::OP_ZERO:
      {
        objaddr_t off = op->off;
        extent_len_t len = op->len;
        DEBUGT("op ZERO, oid={}, 0x{:x}~0x{:x} ...",
               *ctx.transaction, oid, off, len);
        // 按字节区间补零，必要时扩大逻辑长度。
        return _zero(ctx, *onode, off, len);
      }
      case Transaction::OP_SETALLOCHINT:
      {
        DEBUGT("op SETALLOCHINT, oid={}, hint=0x{:x}",
               *ctx.transaction, oid, (uint32_t)op->hint);
 // 只有日志分配提示会触发专用映射的初始化。
 if (op->hint & CEPH_OSD_ALLOC_HINT_FLAG_LOG) {
   auto log_root = get_omap_root(omap_type_t::LOG, *onode);
   auto omap_root = get_omap_root(omap_type_t::OMAP, *onode);
   // 两种类型共用根槽，已有内容时不切换实现。
   if (log_root.is_null() && omap_root.is_null()) {
     return seastar::do_with(
       crimson::os::seastore::log_manager::LogManager(*transaction_manager),
       [&onode, &ctx, this](auto& mgr) {
       // 用节点的元数据地址提示建立日志型对象映射。
       return mgr.initialize_omap(
         *ctx.transaction,
         onode->get_metadata_hint(primary_device->get_block_size()),
         omap_type_t::LOG
       ).si_then([&onode, &ctx](auto new_root) {
         // 初始化成功后把带类型的新根记录到当前事务的节点。
         onode->update_omap_root(*ctx.transaction, new_root);
       });
     });
   }
 }
        // 未识别的提示或已有根都按无变更完成。
        return tm_iertr::now();
      }
      case Transaction::OP_CLONE:
      {
        DEBUGT("op CLONE, oid={}, dest oid={} ...",
               *ctx.transaction, oid, i.get_oid(op->dest_oid));
	// 目标节点已在前置阶段取得，直接启动整对象克隆。
	return _clone(ctx, *onode, *onodes.slot(op->cid, op->dest_oid));
      }
      case Transaction::OP_CLONERANGE2:
      {
        // 缩窄到区间长度类型前分别检查源偏移、长度和目标偏移。
        assert(op->off <= std::numeric_limits<extent_len_t>::max());
        assert(op->len <= std::numeric_limits<extent_len_t>::max());
        assert(op->dest_off <= std::numeric_limits<extent_len_t>::max());
        extent_len_t srcoff = (extent_len_t)op->off;
        extent_len_t len = (extent_len_t)op->len;
        extent_len_t dstoff = (extent_len_t)op->dest_off;
        // 保留两个独立的起点，按指定长度复制对象范围。
        return _clone_range(
          ctx,
          onode,
          onodes.slot(op->cid, op->dest_oid),
          srcoff,
          len,
          dstoff);
      }
      case Transaction::OP_COLL_MOVE_RENAME:
      {
        DEBUGT("op COLL_MOVE_RENAME, oid={}, dest oid={} ...",
               *ctx.transaction, oid, i.get_oid(op->dest_oid));
	// 此处只允许同集合改名，跨集合迁移由分裂和合并路径负责。
	ceph_assert(op->cid == op->dest_cid);
        auto &target_onode = onodes.slot(op->cid, op->dest_oid);
	// 复用节点迁移流程，等迁移成功再撤销旧名字的缓存。
	return _rename(
	  ctx, cid, onode, target_onode
	).si_then([&onode, &onodes, &cid, &oid] {
	  // 保留目标节点引用，只删除源槽和源实名条目。
	  onode.reset();
	  onodes.erase_cross(cid, oid);
	});
      }
      // 未实现的操作码以输入输出错误交给整批错误处理。
      default:
        ERROR("bad op {}", static_cast<unsigned>(op->op));
        return crimson::ct_error::input_output_error::make();
      }
    // 将分派过程中同步抛出的标准异常转换为同类错误。
    } catch (std::exception &e) {
      ERROR("got exception {}", e);
      return crimson::ct_error::input_output_error::make();
    }
  }).handle_error_interruptible(
    // 事务错误继续向批次传播，对象缺失按操作语义单独判断。
    tm_iertr::pass_further{},
    crimson::ct_error::enoent::handle([FNAME, op, &i] {
      using ceph::os::Transaction;
      //OMAP_CLEAR, TRUNCATE, REMOVE etc ops will tolerate absent onode.
      // 克隆及列出的映射修改要求对象存在，缺失时立即终止。
      if (op->op == Transaction::OP_CLONERANGE ||
          op->op == Transaction::OP_CLONE ||
          op->op == Transaction::OP_CLONERANGE2 ||
          op->op == Transaction::OP_COLL_ADD ||
          op->op == Transaction::OP_OMAP_SETKEYS ||
          op->op == Transaction::OP_OMAP_RMKEYS ||
          op->op == Transaction::OP_OMAP_RMKEYRANGE ||
          op->op == Transaction::OP_OMAP_SETHEADER) {
        ceph_abort_msg("unexpected enoent error");
      }
      // For SETATTR, SETATTRS, RMATTR operations, log error but don't abort
      // This can happen during snapshot trimming when objects are in corrupted state
      // We must decode and skip the operation parameters to keep the iterator in sync
      // 源节点查找失败可能发生在解码载荷之前，跳过单属性写仍需消费名和值。
      if (op->op == Transaction::OP_SETATTR) {
        ERROR("OP_SETATTR encountered ENOENT - object may be in corrupted state, skipping");
        std::string name = i.decode_string();
        ceph::bufferlist bl;
        i.decode_bl(bl);
      // 跳过多属性写时必须取走完整属性集合。
      } else if (op->op == Transaction::OP_SETATTRS) {
        ERROR("OP_SETATTRS encountered ENOENT - object may be in corrupted state, skipping");
        std::map<std::string, bufferlist> to_set;
        i.decode_attrset(to_set);
      // 跳过单属性删除只需消费名称。
      } else if (op->op == Transaction::OP_RMATTR) {
        ERROR("OP_RMATTR encountered ENOENT - object may be in corrupted state, skipping");
        std::string name = i.decode_string();
      }
      // 其余允许缺失的操作直接完成，继续本批下一条。
      return seastar::now();
    }),
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::do_transaction_step"
    )
  );
}

namespace {
// 迁移节点时按新前缀重算两棵元数据树的逻辑根地址。
void rename_onode_omap_metadata(
  Transaction &t, Onode &src, Onode &dst)
{
  // 此处直接解引用可选前缀，要求源节点至少已有数据布局或非空元数据根。
  auto src_prefix = *src.get_clone_prefix();
  auto dst_prefix = src_prefix;
  // 目标还没有可用前缀时继续使用源前缀。
  if (auto prefix = dst.get_clone_prefix(); prefix) {
    dst_prefix = *prefix;
  }
  // 普通映射和扩展属性分别取根并执行相同的地址换算。
  auto rename_root = [&src, &dst, src_prefix, dst_prefix](omap_type_t type) {
    auto root = src.get_root(type).get(dst.get_metadata_hint());
    // 空根没有可换算的逻辑地址。
    if (root.is_null()) {
      return root;
    }
    // 保留根相对源前缀的字节偏移，迁移后树深不变。
    auto offset = root.addr.get_byte_distance<loffset_t>(src_prefix);
    root.update(
      (dst_prefix + offset).checked_to_laddr(),
      root.depth, dst.get_metadata_hint(), type);
    return root;
  };

  // 分别换算共享映射槽和独立属性槽。
  auto omap_root = rename_root(omap_type_t::OMAP);
  auto xattr_root = rename_root(omap_type_t::XATTR);

  // 将两个根一起写入目标节点的事务版本。
  dst.update_omap_root(t, omap_root);
  dst.update_xattr_root(t, xattr_root);
}
}

// 同集合改名复用跨集合对象迁移的实现。
SeaStore::Shard::tm_ret
SeaStore::Shard::_rename(
  internal_context_t &ctx,
  const coll_t &cid,
  OnodeRef &onode,
  OnodeRef &d_onode)
{
  return _migrate_onode(ctx, cid, onode, d_onode);
}

// 先构造目标布局和元数据，最后从源集合索引移除节点。
SeaStore::Shard::tm_ret
SeaStore::Shard::_migrate_onode(
  internal_context_t &ctx,
  coll_t src_cid,
  OnodeRef &onode,
  OnodeRef &d_onode)
{
  LOG_PREFIX(SeaStoreS::_migrate_onode);
  DEBUGT("src_cid={} onode hobj={} need_cow={} data_base={} d_onode hobj={}",
    *ctx.transaction, src_cid, onode->get_hobj(), onode->need_cow(),
    onode->get_layout().object_data.get().is_null()
      ? L_ADDR_NULL
      : onode->get_layout().object_data.get().get_reserved_data_base(),
    d_onode->get_hobj());
  ObjectDataHandler objHandler(max_object_size);
  // 迁移前先分离需要写时复制的源数据。
  co_await _maybe_copy_on_write(ctx, *onode, objHandler);

  // 前缀存在时按逻辑池换算本地对象标识，尝试关联目标节点。
  if (auto prefix = onode->get_clone_prefix(); prefix) {
    prefix->set_pool(onode->get_hobj().get_logical_pool());
    auto object_id = prefix->get_local_object_id();
    std::ignore = d_onode->maybe_set_sibling_object_id(object_id);
  }
  // 保留源布局副本，后续数据改名不会改变待复制的内联值。
  auto olayout = onode->get_layout();
  // 只有已建立数据布局的对象才需要迁移数据地址。
  if (!olayout.object_data.get().is_null()) {
    co_await objHandler.rename(ObjectDataHandler::context_t{
      *transaction_manager, *ctx.transaction, *onode, d_onode.get()
    });
  }

  uint32_t size = olayout.size;
  // 按有效字节数借用布局中的对象信息和快照集。
  auto oi_bl = ceph::bufferlist::static_from_mem(
    &olayout.oi[0],
    (uint32_t)olayout.oi_size);
  auto ss_bl = ceph::bufferlist::static_from_mem(
    &olayout.ss[0],
    (uint32_t)olayout.ss_size);

  // 在擦除源节点前补齐目标长度和两项内联元数据。
  d_onode->update_onode_size(*ctx.transaction, size);
  d_onode->update_object_info(*ctx.transaction, oi_bl);
  d_onode->update_snapset(*ctx.transaction, ss_bl);
  // 同步转换树根，避免目标继续按旧前缀解释元数据。
  rename_onode_omap_metadata(*ctx.transaction, *onode, *d_onode);
  // 从源集合删除旧索引项，输入输出错误上交，其他意外错误触发断言。
  co_await onode_manager->erase_onode(
    *ctx.transaction, src_cid, onode
  ).handle_error_interruptible(
    crimson::ct_error::input_output_error::pass_further(),
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_migrate_onode"));
}

// 删除对象时依次清理两类映射、数据布局和节点索引。
SeaStore::Shard::tm_ret
SeaStore::Shard::_remove(
  internal_context_t &ctx,
  const coll_t &cid,
  OnodeRef &onode,
  const ghobject_t &oid)
{
  // Clean up any injected errors for this object
  _debug_obj_on_delete(oid);

  // 节点即将删除，清空映射后无需再把空根写回节点。
  return omaptree_clear_no_onode(
    *ctx.transaction,
    get_omap_root(omap_type_t::OMAP, *onode)
  ).si_then([this, &ctx, &onode] {
    // 扩展属性树独立于对象映射，也必须清理。
    return omaptree_clear_no_onode(
      *ctx.transaction,
      get_omap_root(omap_type_t::XATTR, *onode));
  }).si_then([this, &ctx, &onode] {
    // 保持同一个数据处理器跨过写时复制和数据清除两个阶段。
    return seastar::do_with(
      ObjectDataHandler(max_object_size),
      [&onode, this, &ctx](auto &objhandler)
    {
      // 先按需分离共享布局，再清理该对象的数据映射。
      return _maybe_copy_on_write(ctx, *onode, objhandler
      ).si_then([&onode, this, &ctx, &objhandler] {
	// 清除数据引用在当前事务中进行，物理空间回收另由底层管理。
	return objhandler.clear(
	  ObjectDataHandler::context_t{
	    *transaction_manager,
	    *ctx.transaction,
	    *onode,
	  });
      });
    });
  }).si_then([this, &ctx, &cid, &onode] {
    // 依赖节点的操作全部成功后才能删除索引项。
    return onode_manager->erase_onode(
      *ctx.transaction, cid, onode);
  }).handle_error_interruptible(
    // 只允许输入输出错误继续传播。
    crimson::ct_error::input_output_error::pass_further(),
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_remove"
    )
  );
}

// 对已取得的节点执行数据层初始化，不写用户载荷。
SeaStore::Shard::tm_ret
SeaStore::Shard::_touch(
  internal_context_t &ctx,
  Onode &onode)
{
  auto objhandler = ObjectDataHandler(max_object_size);
  // 使用本批事务触碰节点，后续操作能沿用其布局。
  co_await objhandler.touch(ObjectDataHandler::context_t{
    *transaction_manager,
    *ctx.transaction,
    onode
  });
}

// 在对象预留范围内更新逻辑长度并写入数据。
SeaStore::Shard::tm_ret
SeaStore::Shard::_write(
  internal_context_t &ctx,
  Onode &onode,
  uint64_t offset, size_t len,
  ceph::bufferlist &&_bl,
  uint32_t fadvise_flags)
{
  // SeaStore reserves max_object_size of laddr space per object;
  // ObjectDataHandler::prepare_data_reservation() ceph_assert()s that
  // the requested size fits.  Reject oversized writes here -- mirrors
  // the corresponding check in _zero() -- so the OSD returns EIO to the
  // client instead of aborting (and taking peer replicas with it).
  // 越界时本层返回 EIO，若错误传到 run_one_batch 会终止进程，不能据此推断客户端收到 EIO。
  if (offset + len > max_object_size) {
    LOG_PREFIX(SeaStoreS::_write);
    ERRORT("0x{:x}~0x{:x} > 0x{:x}",
           *ctx.transaction, offset, len, max_object_size);
    return crimson::ct_error::input_output_error::make();
  }
  const auto &object_size = onode.get_layout().size;
  // 覆盖已有范围不能缩短对象，只有越过旧末端才更新长度。
  if (offset + len > object_size) {
    onode.update_onode_size(
      *ctx.transaction,
      std::max<uint64_t>(offset + len, object_size));
  }
  // 接管写缓冲区和处理器，确保异步分离共享数据时载荷仍有效。
  return seastar::do_with(
    std::move(_bl),
    ObjectDataHandler(max_object_size),
    [=, this, &ctx, &onode](auto &bl, auto &objhandler)
  {
    // 先完成可能的写时复制，避免直接修改共享布局。
    return _maybe_copy_on_write(ctx, onode, objhandler
    ).si_then([&ctx, &onode, &objhandler, offset, &bl, this] {
      // 按字节偏移写入实际缓冲区，长度参数此前用于边界和大小检查。
      return objhandler.write(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  onode,
	},
	offset,
	bl);
    });
  });
}

// 按源节点是活动版本还是快照区分创建快照和回滚。
SeaStore::Shard::tm_ret
SeaStore::Shard::_clone(
  internal_context_t &ctx,
  Onode &onode,
  Onode &d_onode)
{
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [this, &ctx, &onode, &d_onode](auto &objHandler)
  {
    auto &object_size = onode.get_layout().size;
    // 先使目标逻辑长度与源一致。
    d_onode.update_onode_size(*ctx.transaction, object_size);
    // 从活动版本创建快照时要求目标是快照节点。
    if (onode.is_head()) { // OP_CLONE
      assert(onode.is_head());
      assert(d_onode.is_snap());
      /* The most common usage of OP_CLONE is during a write operation.
       * The osd will submit a transaction cloning HEAD to clone and
       * then mutating HEAD.  ObjectDataHandler::do_clone optimizes for
       * the case where the *source* is not further mutated, so here we
       * reverse the two onodes so that HEAD will be the target.
       */
      // 交换布局前保存原数据基址中的本地对象标识。
      auto id = onode.get_layout()
	  .object_data
	  .get()
	  .get_reserved_data_base()
	  .get_local_object_id();
      // 交换后快照持有原布局，活动版本作为数据克隆的目标。
      onode.swap_layout(*ctx.transaction, d_onode);
      onode.set_sibling_object_id(id);
      // 将交换后的快照作为源，使后续修改活动版本时可用目标侧布局。
      return objHandler.clone(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  d_onode,
	  &onode});
    } else { // OP_ROLLBACK
      // 回滚要求目标为活动版本，直接从快照向它克隆。
      assert(d_onode.is_head());
      return objHandler.clone(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  onode,
	  &d_onode});
    }
  }).si_then([&ctx, &onode, &d_onode, this] {
    // 数据完成后按交换后的实际方向复制扩展属性。
    return omaptree_clone(
      *ctx.transaction,
      omap_type_t::XATTR,
      onode.is_head() ? d_onode : onode,
      onode.is_head() ? onode : d_onode);
  }).si_then([&ctx, &onode, &d_onode, this] {
    // 再用同一方向复制对象映射中的键值。
    return omaptree_clone(
      *ctx.transaction,
      omap_type_t::OMAP,
      onode.is_head() ? d_onode : onode,
      onode.is_head() ? onode : d_onode);
  });
}

// 写入共享对象前按需分离数据并重新定位元数据根。
SeaStore::Shard::tm_ret
SeaStore::Shard::_maybe_copy_on_write(
  internal_context_t &ctx,
  Onode &onode,
  ObjectDataHandler &handler)
{
  // 私有布局无需复制，直接继续原操作。
  if (!onode.need_cow()) {
    co_return;
  }
  // 用临时节点承接旧数据和元数据，保留复制源直到异步操作完成。
  auto fake_onode = onode.offload_data_and_md(*ctx.transaction);
  // 记录原前缀的本地对象标识，供新布局建立关联。
  onode.set_sibling_object_id(fake_onode->get_clone_prefix()->get_local_object_id());
  // 从临时节点向原节点执行写时复制。
  co_await handler.copy_on_write(
    ObjectDataHandler::context_t{
      *transaction_manager,
      *ctx.transaction,
      *fake_onode,
      &onode
    });
  // 数据前缀确定后再将原树根换算到新布局。
  rename_onode_omap_metadata(*ctx.transaction, *fake_onode, onode);
}

// 在两个对象的指定字节位置间克隆一段数据。
SeaStore::Shard::tm_ret
SeaStore::Shard::_clone_range(
  internal_context_t &ctx,
  OnodeRef &src_onode,
  OnodeRef &dst_onode,
  extent_len_t srcoff,
  extent_len_t length,
  extent_len_t dstoff)
{
  LOG_PREFIX(SeaStore::_clone_range);
  DEBUGT("src_onode={}, dst_onode={}, src {}~{}, dst {}",
    *ctx.transaction, *src_onode, *dst_onode, srcoff, length, dstoff);
  const auto &d_object_size = dst_onode->get_layout().size;
  // 此处按源偏移加长度判断目标是否扩展，实际复制另传目标偏移。
  if (srcoff + length > d_object_size) {
    dst_onode->update_onode_size(
      *ctx.transaction,
      std::max<uint64_t>(srcoff + length, d_object_size));
  }
  // 保持处理器及两个节点引用存活到克隆完成。
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [=, this, &ctx](auto &objHandler) {
    // 向数据层分别传递源起点、字节数和目标起点。
    return objHandler.clone_range(
      ObjectDataHandler::context_t{
	*transaction_manager,
	*ctx.transaction,
	*src_onode,
	dst_onode.get()},
      srcoff,
      length,
      dstoff);
  });
}

// 补零可能扩展对象，也可能只覆盖已有数据。
SeaStore::Shard::tm_ret
SeaStore::Shard::_zero(
  internal_context_t &ctx,
  Onode &onode,
  objaddr_t offset,
  extent_len_t len)
{
  // 超过对象预留上限时在修改节点前返回错误。
  if (offset + len > max_object_size) {
    LOG_PREFIX(SeaStoreS::_zero);
    ERRORT("0x{:x}~0x{:x} > 0x{:x}",
           *ctx.transaction, offset, len, max_object_size);
    return crimson::ct_error::input_output_error::make();
  }
  const auto &object_size = onode.get_layout().size;
  // 保留原长度与补零末端中的较大值。
  onode.update_onode_size(
    *ctx.transaction,
    std::max<uint64_t>(offset + len, object_size));
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [=, this, &ctx, &onode](auto &objhandler)
  {
    // 对共享布局先执行写时复制，避免影响快照。
    return _maybe_copy_on_write(ctx, onode, objhandler
    ).si_then([this, &ctx, &onode, &objhandler, offset, len] {
      // 只把请求的字节区间交给数据层补零。
      return objhandler.zero(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  onode,
	},
	offset,
	len);
    });
  });
}

// 将对象映射头转换为一次保留键的扩展属性写入。
SeaStore::Shard::tm_ret
SeaStore::Shard::_omap_set_header(
  internal_context_t &ctx,
  Onode &onode,
  ceph::bufferlist &&header)
{
  std::map<std::string, bufferlist> to_set;
  to_set[OMAP_HEADER_XATTR_KEY] = header;
  // 与普通属性共用树更新和根回写流程。
  return _setattrs(ctx, onode, std::move(to_set));
}

// 清空对象映射时同时删除独立存放的头部。
SeaStore::Shard::tm_ret
SeaStore::Shard::_omap_clear(
  internal_context_t &ctx,
  Onode &onode)
{
  // 先从扩展属性树删除保留键，其他属性仍保留。
  return omaptree_rm_key(
    *ctx.transaction,
    get_omap_root(omap_type_t::XATTR, onode),
    onode,
    std::string(OMAP_HEADER_XATTR_KEY)
  ).si_then([this, &ctx, &onode] {
    // 头部删除完成后清空映射本体并更新节点根。
    return omaptree_clear(
      *ctx.transaction,
      get_omap_root(omap_type_t::OMAP, onode),
      onode
    );
  });
}

// 将节点逻辑大小与数据层截断放在同一事务中。
SeaStore::Shard::tm_ret
SeaStore::Shard::_truncate(
  internal_context_t &ctx,
  Onode &onode,
  uint64_t size)
{
  // 先记录请求的新字节长度。
  onode.update_onode_size(*ctx.transaction, size);
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [=, this, &ctx, &onode](auto &objhandler)
  {
    // 如有共享布局，先完成分离再改变映射范围。
    return _maybe_copy_on_write(ctx, onode, objhandler
    ).si_then([this, &ctx, &onode, &objhandler, size] {
      // 按新长度调整底层数据布局。
      return objhandler.truncate(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  onode,
	},
	size);
    });
  });
}

// 根据特殊属性实际长度决定内联或存入扩展属性树。
SeaStore::Shard::tm_ret
SeaStore::Shard::_setattrs(
  internal_context_t &ctx,
  Onode &onode,
  std::map<std::string, bufferlist>&& aset)
{
  LOG_PREFIX(SeaStoreS::_setattrs);
  auto fut = tm_iertr::now();
  auto& layout = onode.get_layout();
  // 只有本次更新包含对象信息时才改变其存放位置。
  if (auto it = aset.find(OI_ATTR); it != aset.end()) {
    auto& val = it->second;
    // 达到内联容量上限仍可放在节点内。
    if (likely(val.length() <= onode_layout_t::MAX_OI_LENGTH)) {
      ++stats.oi_inline;
      // 原内联长度为零时树上可能有旧值，安排删除以免残留。
      if (!layout.oi_size) {
	// if oi was not in the layout, it probably exists in the omap,
	// need to remove it first
	fut = omaptree_rm_key(
          *ctx.transaction,
          get_omap_root(omap_type_t::XATTR, onode),
          onode,
          OI_ATTR);
      }
      // 写入内联区后从待写树的集合中移除该键。
      onode.update_object_info(*ctx.transaction, val);
      aset.erase(it);
      DEBUGT("set oi in onode layout", *ctx.transaction);
    } else {
      ++stats.oi_overflow;
      // 超长值留在待写集合中，同时清除读路径优先访问的内联副本。
      onode.clear_object_info(*ctx.transaction);
    }
  }

  // 快照集使用独立容量和内联槽。
  if (auto it = aset.find(SS_ATTR); it != aset.end()) {
    auto& val = it->second;
    // 快照集长度未超过上限时走内联路径。
    if (likely(val.length() <= onode_layout_t::MAX_SS_LENGTH)) {

      // 原先可能溢出时把删除操作串在前一个属性清理之后。
      if (!layout.ss_size) {
        fut = std::move(fut).si_then([this, &ctx, &onode] {
          // 等前一步结束后重取属性根，避免使用删除前的旧根。
          return omaptree_rm_key(
            *ctx.transaction,
            get_omap_root(omap_type_t::XATTR, onode),
            onode,
            SS_ATTR);
        });
      }
      ++stats.ss_inline;
      // 内联成功后不再向树写第二份快照集。
      onode.update_snapset(*ctx.transaction, val);
      aset.erase(it);
      DEBUGT("set ss in onode layout", *ctx.transaction);
    } else {
      ++stats.ss_overflow;
      // 清除内联快照集，保留超长值供随后批量写树。
      onode.clear_snapset(*ctx.transaction);
    }
  }

  // 没有剩余键也要返回先前删除旧值的异步结果。
  if (aset.empty()) {
    DEBUGT("all attrs set in onode layout", *ctx.transaction);
    return fut;
  }

  DEBUGT("set {} attrs in omap ...", *ctx.transaction, aset.size());
  add_xattr_tree_sample(aset);
  // 等旧键清理完毕后才向最新的属性根写入其余键值。
  return std::move(fut
  ).si_then([this, &onode, &ctx, aset=std::move(aset)]() mutable {
    // 剩余集合包含普通属性及超出内联容量的特殊属性。
    return omaptree_set_keys(
      *ctx.transaction,
      get_omap_root(omap_type_t::XATTR, onode),
      onode,
      std::move(aset));
  });
}

// 根据当前实际存储位置删除单项属性。
SeaStore::Shard::tm_ret
SeaStore::Shard::_rmattr(
  internal_context_t &ctx,
  Onode &onode,
  std::string name)
{
  auto& layout = onode.get_layout();
  // 内联对象信息有效时清槽即可，无需访问属性树。
  if ((name == OI_ATTR) && (layout.oi_size > 0)) {
    onode.clear_object_info(*ctx.transaction);
    return tm_iertr::now();
  // 快照集同样以非零长度判断是否内联。
  } else if ((name == SS_ATTR) && (layout.ss_size > 0)) {
    onode.clear_snapset(*ctx.transaction);
    return tm_iertr::now();
  } else {
    // 普通键和未内联的特殊键交给属性树删除。
    return omaptree_rm_key(
      *ctx.transaction,
      get_omap_root(omap_type_t::XATTR, onode),
      onode,
      std::move(name));
  }
}

// 清除节点内和树中存放的全部扩展属性。
SeaStore::Shard::tm_ret
SeaStore::Shard::_rmattrs(
  internal_context_t &ctx,
  Onode &onode)
{
  // 先清空两项内联内容，防止读路径仍能命中。
  onode.clear_object_info(*ctx.transaction);
  onode.clear_snapset(*ctx.transaction);
  // 再清空属性树并将空根写回保留的节点。
  return omaptree_clear(
    *ctx.transaction,
    get_omap_root(omap_type_t::XATTR, onode),
    onode);
}

// 将符合新散列规则的对象迁入已存在的目标集合，再更新源集合位数。
SeaStore::Shard::tm_ret
SeaStore::Shard::_split_collection(
  internal_context_t &ctx,
  const coll_t cid,
  int bits,
  int rem,
  const coll_t dest_cid)
{
  LOG_PREFIX(SeaStoreS::_split_collection);
  // 从本批事务取得集合根，后续迁移和位数更新共用该事务。
  auto cmroot = co_await transaction_manager->read_collection_root(
    *ctx.transaction);
  // 先加载集合节点，读取错误按事务错误集过滤。
  auto coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_split_collection reading collection node"));
  // 目标集合必须已创建，本操作不负责补建集合。
  ceph_assert(coll_node->contains(dest_cid));

  uint64_t moved = 0;
  ghobject_t next;
  do {
    // 每轮最多列出源集合中的 4096 个对象，以索引游标续扫。
    auto [objects, cursor] = co_await onode_manager->list_onodes(
      *ctx.transaction, cid, next, ghobject_t::get_max(), 4096);
    for (auto &oid : objects) {
      // 只迁移低位匹配指定余数的对象，其余仍归源集合。
      if (!oid.match(bits, rem)) {
        continue;
      }
      // 同一事务中刚列出的节点必须可查，意外缺失触发断言。
      auto onode = co_await onode_manager->get_onode(*ctx.transaction, cid, oid
      ).handle_error_interruptible(
        tm_iertr::pass_further{},
        crimson::ct_error::assert_all(
          "Invalid error in SeaStoreS::_split_collection: onode listed but "
          "not found"));
      // 在目标集合中用相同对象名查找或创建接收节点。
      auto d_onode = co_await onode_manager->get_or_create_onode(
        *ctx.transaction, dest_cid, oid
      ).handle_error_interruptible(
        tm_iertr::pass_further{},
        crimson::ct_error::assert_all(
          "Invalid error in SeaStoreS::_split_collection: create dest onode"));
      // 等数据、元数据和源索引迁移成功才计入已移动数量。
      co_await _migrate_onode(ctx, cid, onode, d_onode);
      ++moved;
    }
    // 使用本页返回的游标继续，直到全局结束标记。
    next = cursor;
  } while (next != ghobject_t::get_max());
  DEBUGT("split {} -> {} bits={} rem={} moved {} onodes",
         *ctx.transaction, cid, dest_cid, bits, rem, moved);

  //Re-fetch rather than reuse coll_node from above, since it may have gone through
  // copy-on-write during the migration loop.
  // 迁移可能触发集合节点写时复制，重读才能取得最新对象树根。
  coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_split_collection re-reading collection "
      "node"));
  // 保留源集合迁移后的树根，只替换散列位数。
  auto cid_info = coll_node->get_value(cid);
  co_await collection_manager->update(
    cmroot, *ctx.transaction, cid,
    coll_info_t{static_cast<unsigned>(bits), cid_info.onode_root}
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_split_collection updating cid bits"));
  // 集合根本身发生变化时还要写回事务根块。
  if (cmroot.must_update()) {
    transaction_manager->write_collection_root(*ctx.transaction, cmroot);
  }
}

// 把源集合的全部对象并入目标，再删除源集合记录。
SeaStore::Shard::tm_ret
SeaStore::Shard::_merge_collection(
  internal_context_t &ctx,
  coll_t cid,
  coll_t dest_cid,
  int bits)
{
  LOG_PREFIX(SeaStoreS::_merge_collection);
  // 先按当前事务的集合根读取成员信息。
  auto cmroot = co_await transaction_manager->read_collection_root(
    *ctx.transaction);
  auto coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_merge_collection reading collection node"));
  // 源和目标都必须存在，合并不隐式创建任一方。
  ceph_assert(coll_node->contains(cid));
  ceph_assert(coll_node->contains(dest_cid));

  uint64_t moved = 0;
  ghobject_t next;
  do {
    // 按每页最多 4096 个对象遍历源树。
    auto [objects, cursor] = co_await onode_manager->list_onodes(
      *ctx.transaction, cid, next, ghobject_t::get_max(), 4096);
    // 合并没有散列筛选，每个列出的对象都要迁移。
    for (auto &oid : objects) {
      // 再查源节点以取得实际布局，同一事务中缺失属于异常。
      auto onode = co_await onode_manager->get_onode(*ctx.transaction, cid, oid
      ).handle_error_interruptible(
        tm_iertr::pass_further{},
        crimson::ct_error::assert_all(
          "Invalid error in SeaStoreS::_merge_collection: onode listed but "
          "not found"));
      // 以原对象名取得目标集合中的接收节点。
      auto d_onode = co_await onode_manager->get_or_create_onode(
        *ctx.transaction, dest_cid, oid
      ).handle_error_interruptible(
        tm_iertr::pass_further{},
        crimson::ct_error::assert_all(
          "Invalid error in SeaStoreS::_merge_collection: create dest onode"));
      // 逐对象等待迁移结束，之后才能安全移除源树。
      co_await _migrate_onode(ctx, cid, onode, d_onode);
      ++moved;
    }
    // 沿索引返回的位置推进，最大对象标记表示源树扫描结束。
    next = cursor;
  } while (next != ghobject_t::get_max());
  DEBUGT("merge {} -> {} bits={} moved {} onodes",
         *ctx.transaction, cid, dest_cid, bits, moved);

  // Re-fetch for the same reason as split: the migration
  // above may have moved dest_cid's onode_root via ordinary
  // insert-driven root updates.
  // 插入可能改变目标对象树根，重新加载集合节点避免覆盖新根。
  coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_merge_collection re-reading collection "
      "node"));
  // 用最新目标树根和合并后的位数更新集合信息。
  auto dest_info = coll_node->get_value(dest_cid);
  co_await collection_manager->update(
    cmroot, *ctx.transaction, dest_cid,
    coll_info_t{static_cast<unsigned>(bits), dest_info.onode_root}
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_merge_collection updating dest_cid bits"));
  // 目标更新完成后在同一事务删除源集合记录。
  co_await collection_manager->remove(
    cmroot, *ctx.transaction, cid
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_merge_collection removing cid"));
  // 清除源集合对应的对象树缓存。
  onode_manager->remove_tree(cid);
  // 若集合表根变动，将最终根写回事务。
  if (cmroot.must_update()) {
    transaction_manager->write_collection_root(*ctx.transaction, cmroot);
  }
}

// 仅调整已有集合的分裂位数，不重建对象索引。
SeaStore::Shard::tm_ret
SeaStore::Shard::_collection_set_bits(
  internal_context_t &ctx,
  const coll_t cid,
  int bits)
{
  LOG_PREFIX(SeaStoreS::_collection_set_bits);
  // 从当前事务读取集合表根和对应节点。
  auto cmroot = co_await transaction_manager->read_collection_root(
    *ctx.transaction);
  auto coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_collection_set_bits reading collection "
      "node"));
  // 取出旧记录以保留当前对象树根。
  auto cid_info = coll_node->get_value(cid);
  DEBUGT("cid={} bits={} (was {})",
         *ctx.transaction, cid, bits, cid_info.bits);
  // 由集合管理器替换位数并保留对象树地址。
  co_await collection_manager->update(
    cmroot, *ctx.transaction, cid,
    coll_info_t{static_cast<unsigned>(bits), cid_info.onode_root}
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_collection_set_bits updating cid bits"));
  // 仅在集合根需要更新时修改事务根块。
  if (cmroot.must_update()) {
    transaction_manager->write_collection_root(*ctx.transaction, cmroot);
  }
}

// 在集合表中登记新集合，再按集合类型初始化对象树。
SeaStore::Shard::tm_ret
SeaStore::Shard::_create_collection(
  internal_context_t &ctx,
  const coll_t& cid, int bits)
{
  // 通过事务根定位集合表。
  return transaction_manager->read_collection_root(
    *ctx.transaction
  ).si_then([=, this, &ctx](auto _cmroot) {
    // 保存可变根直至创建和根回写全部完成。
    return seastar::do_with(
      _cmroot,
      [=, this, &ctx](auto &cmroot) {
        // 初始记录只含分裂位数，对象树地址先置空。
        return collection_manager->create(
          cmroot,
          *ctx.transaction,
          cid,
          coll_info_t{static_cast<unsigned>(bits), L_ADDR_NULL}
        ).si_then([this, &ctx, &cmroot, cid] {
          // 若插入导致集合根改变，先公布新根供同一事务后续操作使用。
          if (cmroot.must_update()) {
            transaction_manager->write_collection_root(
              *ctx.transaction,
              cmroot);
          }
          // 元数据集合已有格式化阶段建立的对象树。
          if (cid == coll_t::meta()) {
            // meta's tree is already created during mkfs_managers()
            return base_iertr::now();
          }
          // 为其他集合建立独立的对象索引。
          return onode_manager->create_tree(*ctx.transaction, cid);
        });
      }
    );
  }).handle_error_interruptible(
    // 传递已声明的事务错误，其他创建失败触发断言。
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_create_collection"
    )
  );
}

// 删除集合记录并同步撤销本分片缓存的树和句柄。
SeaStore::Shard::tm_ret
SeaStore::Shard::_remove_collection(
  internal_context_t &ctx,
  const coll_t& cid)
{
  // 读取当前集合根，保留到异步删除完成。
  return transaction_manager->read_collection_root(
    *ctx.transaction
  ).si_then([=, this, &ctx](auto _cmroot) {
    return seastar::do_with(
      _cmroot,
      [=, this, &ctx](auto &cmroot) {
        // 先删除集合表项，失败时不会执行后面的缓存清理。
        return collection_manager->remove(
          cmroot,
          *ctx.transaction,
          cid
        ).si_then([this, &ctx, &cmroot, cid] {
          // 移除树缓存并放弃映射表对集合句柄的引用。
          onode_manager->remove_tree(cid);
          coll_map.erase(cid);
          // param here denotes whether it already existed, probably error
          // 删除可能改变集合根，按修改标记决定是否写回。
          if (cmroot.must_update()) {
            transaction_manager->write_collection_root(
              *ctx.transaction,
              cmroot);
          }
        });
      });
  }).handle_error_interruptible(
    // 只有事务错误集中的错误交还调用方。
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_create_collection"
    )
  );
}

// 按集合标识复用本分片的内存句柄，不查持久化集合表。
boost::intrusive_ptr<SeastoreCollection>
SeaStore::Shard::_get_collection(const coll_t& cid)
{
  // 尝试插入空槽，已有非空引用时保持原实例。
  auto [it, inserted] = coll_map.try_emplace(cid, nullptr);
  // 首次访问或空槽才分配新句柄。
  if (inserted || !it->second) {
    it->second = new SeastoreCollection{cid};
  }
  return it->second;
}

// 主核先提交根元数据事务，成功后再写独立元数据存储。
seastar::future<> SeaStore::write_meta(
  const std::string& key,
  const std::string& value) {
  LOG_PREFIX(SeaStore::write_meta);
  DEBUG("key={} value={} ...", key, value);

  ceph_assert(seastar::this_shard_id() == primary_core);
  // 复制键值使两个异步阶段都能引用同一份内容。
  return seastar::do_with(key, value,
    [this, FNAME](auto& key, auto& value) {
    // 全库的根元数据写入主核第零槽。
    return shard_stores.local().mshard_stores[0]->write_meta(key, value
    ).then([this, &key, &value] {
      // 外部文件写入发生在事务提交之后，两步没有共同的回滚操作。
      return mdstore->write_meta(key, value);
    }).safe_then([FNAME, &key, &value] {
      DEBUG("key={} value={} done", key, value);
    }).handle_error(
      // 文件层声明的错误在此触发断言。
      crimson::ct_error::assert_all("Invalid error in SeaStore::write_meta")
    );
  });
}

// 通过独立的写事务更新分片根元数据。
seastar::future<> SeaStore::Shard::write_meta(
  const std::string& key,
  const std::string& value)
{
  assert(store_active);
  ++(shard_stats.io_num);
  ++(shard_stats.pending_io_num);
  // For TM::submit_transaction()
  ++(shard_stats.processing_inlock_io_num);

  // 在作用域结束时撤销在途计数，提交阶段负责切换处理计数。
  auto done = seastar::defer([this] {
    assert(shard_stats.pending_io_num);
    --(shard_stats.pending_io_num);
    // XXX: it's wrong to assume no failure,
    // but failure leads to fatal error
    --(shard_stats.processing_postlock_io_num);
  });

  // Reserve before taking the writer gate, see writer_gate_t.
  // 用键值总字节数和一次元数据操作估算写前预算。
  const auto usage = estimate_writer_usage(key.size() + value.size(), 1);
  co_await transaction_manager->reserve_writer_usage(usage);
  // 预留成功后登记归还动作，覆盖后续事务作用域。
  auto release_usage = seastar::defer([this, usage] {
    transaction_manager->release_writer_usage(usage);
  });

  // 写者只执行一次，冲突被视为违反写门约束。
  co_await run_writer_once([this, &key, &value, &usage] {
    ++(shard_stats.repeat_io_num);

    // 事务封装为修改请求取得写门并在回调结束后释放。
    return transaction_manager->with_transaction_intr(
      Transaction::src_t::MUTATE,
      "write_meta",
      CACHE_HINT_NOCACHE,
      [this, &key, &value, &usage](auto& t)
    {
      LOG_PREFIX(SeaStoreS::write_meta);
      DEBUGT("key={} value={} ...", t, key, value);
      // 先在根块更新键值，再带着门外取得的预算提交。
      return transaction_manager->update_root_meta(
        t, key, value
      ).si_then([this, &t, &usage] {
        return transaction_manager->submit_transaction(t, &usage);
      });
    });
  }).handle_error(
    // 根元数据写入失败直接触发断言。
    crimson::ct_error::assert_all("Invalid error in SeaStoreS::write_meta")
  );
}

// 只从外部元数据存储读取，允许在事务管理器挂载之前查询。
seastar::future<std::tuple<int, std::string>>
SeaStore::read_meta(const std::string& key)
{
  LOG_PREFIX(SeaStore::read_meta);
  DEBUG("key={} ...", key);

  ceph_assert(seastar::this_shard_id() == primary_core);
  // 主核向目录元数据实现请求可选值。
  return mdstore->read_meta(key
  ).safe_then([key, FNAME](auto v) {
    // 有值时即使字符串为空也返回成功。
    if (v) {
      DEBUG("key={}, value={}", key, *v);
      return std::make_tuple(0, std::move(*v));
    } else {
      DEBUG("key={} coudln't find key:", key);
      // 只有缺键返回负一和空字符串，文件读取错误另行处理。
      return std::make_tuple(-1, std::string(""));
    }
  }).handle_error(
    // 文件层错误不能当成尚未格式化。
    crimson::ct_error::assert_all(
      "Invalid error in SeaStore::read_meta"
    )
  );
}

// 默认设备类别取自数据层介质配置。
seastar::future<std::string> SeaStore::get_default_device_class()
{
  using crimson::common::get_conf;
  std::string type = get_conf<std::string>("seastore_data_device_type");
  return seastar::make_ready_future<std::string>(type);
}

// 返回已打开的首台数据设备实际使用的后端名称。
seastar::future<std::string> SeaStore::get_data_backend_type_name()
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  return seastar::make_ready_future<std::string>(
    fmt::format("{}", data_devices.front()->get_backend_type()));
}

// 查询可选缓存层的实际后端名称。
seastar::future<std::string> SeaStore::get_cache_backend_type_name()
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  // 没有缓存设备时以空字符串表示该层缺席。
  if (cache_devices.empty()) {
    return seastar::make_ready_future<std::string>();
  }
  return seastar::make_ready_future<std::string>(
    fmt::format("{}", cache_devices.front()->get_backend_type()));
}

// 从本槽的主设备元数据取得存储实例标识。
uuid_d SeaStore::Shard::get_fsid() const
{
  return primary_device->get_meta().seastore_id;
}

// 按设备布局重建本分片的事务、集合和对象索引管理器。
void SeaStore::Shard::init_managers()
{
  assert(store_active);
  LOG_PREFIX(SeaStore::init_managers);
  DEBUG("start");
  // 先释放上一轮管理器并清空分片统计，格式化后挂载也走此路径。
  transaction_manager.reset();
  collection_manager.reset();
  onode_manager.reset();
  shard_stats = {};

  // 有缓存设备时缓存层是主层，数据层是冷层，否则数据层独自承担主层职责。
  transaction_manager = make_transaction_manager(
      // 主层采用段式后端时使用分段日志，采用随机块后端时使用有界循环日志。
      primary_device,
      cache_devices,
      data_devices,
      shard_stats,
      store_index,
      is_test);
  // 集合表通过同一事务管理器访问根和区间。
  collection_manager = std::make_unique<collection_manager::FlatCollectionManager>(
      *transaction_manager);
  // 对象树管理器依赖集合表，以便按集合定位和更新对象树根。
  onode_manager = std::make_unique<crimson::os::seastore::onode::FLTreeOnodeManager>(
      *transaction_manager, *collection_manager);
}

double SeaStore::Shard::reset_report_interval() const
{
  if(!store_active) {
    return 0;
  }
  double seconds;
  auto now = seastar::lowres_clock::now();
  if (last_tp == seastar::lowres_clock::time_point::min()) {
    seconds = 0;
  } else {
    std::chrono::duration<double> duration_d = now - last_tp;
    seconds = duration_d.count();
  }
  last_tp = now;
  return seconds;
}

device_stats_t SeaStore::Shard::get_device_stats(
    bool report_detail, double seconds) const
{
  if (!store_active) {
    return device_stats_t();
  }
  return transaction_manager->get_device_stats(report_detail, seconds);
}

shard_stats_t SeaStore::Shard::get_io_stats(
    bool report_detail, double seconds) const
{
  if (!store_active) {
    return shard_stats_t();
  }
  shard_stats_t ret = shard_stats;
  ret.minus(last_shard_stats);

  if (report_detail && seconds != 0) {
    LOG_PREFIX(SeaStoreS::get_io_stats);
    auto calc_conflicts = [](uint64_t ios, uint64_t repeats) {
      return (double)(repeats-ios)/ios;
    };
    INFO("iops={:.2f},{:.2f},{:.2f}({:.2f},{:.2f},{:.2f},{:.2f}),{:.2f} "
         "conflicts={:.2f},{:.2f},{:.2f}({:.2f},{:.2f},{:.2f},{:.2f}) "
         "outstanding={}({},{},{},{}),{},{},{}",
         // iops
         ret.io_num/seconds,
         ret.read_num/seconds,
         ret.get_bg_num()/seconds,
         ret.trim_alloc_num/seconds,
         ret.trim_dirty_num/seconds,
         ret.cleaner_main_num/seconds,
         ret.cleaner_cold_num/seconds,
         ret.flush_num/seconds,
         // conflicts
         calc_conflicts(ret.io_num, ret.repeat_io_num),
         calc_conflicts(ret.read_num, ret.repeat_read_num),
         calc_conflicts(ret.get_bg_num(), ret.get_repeat_bg_num()),
         calc_conflicts(ret.trim_alloc_num, ret.repeat_trim_alloc_num),
         calc_conflicts(ret.trim_dirty_num, ret.repeat_trim_dirty_num),
         calc_conflicts(ret.cleaner_main_num, ret.repeat_cleaner_main_num),
         calc_conflicts(ret.cleaner_cold_num, ret.repeat_cleaner_cold_num),
         // outstanding
         ret.pending_io_num,
         ret.starting_io_num,
         ret.waiting_throttler_io_num,
         ret.processing_inlock_io_num,
         ret.processing_postlock_io_num,
         ret.pending_read_num,
         ret.pending_bg_num,
         ret.pending_flush_num);
  }

  last_shard_stats = shard_stats;
  return ret;
}

cache_stats_t SeaStore::Shard::get_cache_stats(
    bool report_detail, double seconds) const
{
  if (!store_active) {
    return cache_stats_t();
  }
  return transaction_manager->get_cache_stats(
      report_detail, seconds);
}

// 供存储工厂在类型为 seastore 时创建实例，设备发现留到启动阶段。
std::unique_ptr<SeaStore> make_seastore(
  const std::string &device)
{
  // 生产路径把目录交给文件元数据实现，并将其所有权移交给存储实例。
  auto mdstore = std::make_unique<FileMDStore>(device);
  return std::make_unique<SeaStore>(
    device,
    std::move(mdstore));
}

std::unique_ptr<SeaStore> make_test_seastore(
  SeaStore::MDStoreRef mdstore)
{
  return std::make_unique<SeaStore>(
    "",
    std::move(mdstore));
}

/*
 * omaptree interfaces
 */

// 在指定类型的映射中查询单键，将空根和缺键统一为无数据错误。
SeaStore::Shard::omaptree_get_value_ret
SeaStore::Shard::omaptree_get_value(
  Transaction& t,
  omap_root_t&& root,
  std::string_view key) const
{
  assert(store_active);
  auto run = [&](auto manager) -> omaptree_get_value_ret {
    // 保留管理器和根，并将键视图复制成可跨等待点持有的字符串。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      std::string(key),
      [&t](auto& manager, auto& root, auto& key) -> omaptree_get_value_ret
    {
      LOG_PREFIX(SeaStoreS::omaptree_get_value);
      auto type = root.get_type();
      // 未创建映射时没有可读取的属性。
      if (root.is_null()) {
	DEBUGT("{} key={} is absent because of null root", t, type, key);
	return crimson::ct_error::enodata::make();
      }
      DEBUGT("{} key={} ...", t, type, key);

      // 在当前事务视图内查键，结果以可选值表达是否命中。
      return manager.omap_get_value(root, t, key
      ).si_then([&key, &t, FNAME, type](auto opt) -> omaptree_get_value_ret {
	// 缺键要区别于存在但内容为空的值。
	if (!opt) {
	  DEBUGT("{} key={} is absent", t, type, key);
	  return crimson::ct_error::enodata::make();
	}
	DEBUGT("{} key={}, value length=0x{:x}", t, type, key, opt->length());
	return seastar::make_ready_future<ceph::bufferlist>(std::move(*opt));
      });
    });
  };

  // 日志型根走日志管理器，普通映射和属性根走树管理器。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

// 按键集合逐项查找，只收集实际存在的键值。
base_iertr::future<SeaStore::Shard::omap_values_t>
SeaStore::Shard::omaptree_get_values(
  Transaction& t,
  omap_root_t&& root,
  const omap_keys_t& keys) const
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_get_values);
  auto type = root.get_type();
  // 批量接口遇到空根时成功返回空表。
  if (root.is_null()) {
    DEBUGT("{} {} keys are absent because of null root", t, type, keys.size());
    return seastar::make_ready_future<omap_values_t>();
  }
  DEBUGT("{} {} keys ...", t, type, keys.size());
  auto run = [&](auto manager) {
    // 在整轮查询中共用管理器、根和结果容器。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      omap_values_t(),
      [&t, &keys, type, FNAME](auto &manager, auto &root, auto &ret)
    {
      // 按输入键集顺序串行查询，事务中断会停止后续查找。
      return trans_intr::do_for_each(
	keys.begin(),
	keys.end(),
	[&t, &manager, &root, &ret] (auto &key)
      {
	// 当前键与之前的键使用同一事务和同一根。
	return manager.omap_get_value(
	  root,
	  t,
	  key
	).si_then([&ret, &key](auto &&p) {
	  // 未命中时跳过该键，不影响其余结果。
	  if (p) {
	    bufferlist bl;
	    bl.append(*p);
	    ret.emplace(
	      std::move(key),
	      std::move(bl));
	  }
	  return seastar::now();
	});
      }).si_then([&t, &ret, &keys, type, FNAME] {
	DEBUGT("{} {} keys got {} values", t, type, keys.size(), ret.size());
	// 所有键查完后一次性移交结果表。
	return std::move(ret);
      });
    });
  };
  // 批量查询也按根内记录的类型选择实现。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

// 从给定位置遍历键值并把回调的停止决定传回调用者。
SeaStore::Shard::omaptree_iterate_ret
SeaStore::Shard::omaptree_iterate(
  Transaction& t,
  omap_root_t&& root,
  ObjectStore::omap_iter_seek_t &start_from,
  omap_iterate_cb_t callback)
{
  LOG_PREFIX(SeaStoreS::omaptree_iterate);
  auto type = root.get_type();
  DEBUGT("{}, {} ", t, type, start_from);
  // 空映射没有回调可执行，返回可继续状态。
  if (root.is_null()) {
    DEBUGT("{} root is null", t, type);
    return seastar::make_ready_future<ObjectStore::omap_iter_ret_t>(ObjectStore::omap_iter_ret_t::NEXT);
  }
  auto run = [&](auto manager) {
    // 让管理器和根在整个异步遍历期间有效。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      [&t, &start_from, callback](auto &manager, auto &root)
    {
      // B 树遍历会回写游标，日志映射只读起点，冲突重入时可能再次交付已读键。
      return manager.omap_iterate(root, t, start_from, callback);
    });
  };
  // 日志型映射有独立的遍历实现。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

// 从可选起始键列举映射内容，同时返回是否已到末尾。
SeaStore::Shard::omaptree_list_ret
SeaStore::Shard::omaptree_list(
  Transaction& t,
  omap_root_t&& root,
  const std::optional<std::string>& start,
  OMapManager::omap_list_config_t config) const
{
  assert(store_active);
  // 空根对应已经列完的空页。
  if (root.is_null()) {
    return seastar::make_ready_future<omaptree_list_bare_ret>(
      true, omap_values_t{}
    );
  }
  auto run = [&](auto manager) {
    // 保留起点和空终点，末端不另设键界限。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      start,
      std::optional<std::string>(std::nullopt),
      [&t, config](auto &manager, auto &root, auto &start, auto &end)
    {
      // B 树按配置分页，日志管理器忽略配置并将完成标志固定为假。
      return manager.omap_list(root, t, start, end, config);
    });
  };
  // 按根类型分派，保留两种管理器共同的分页结果格式。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

// 读取指定键之后的全部映射值，供属性聚合使用。
base_iertr::future<SeaStore::Shard::omap_values_paged_t>
SeaStore::Shard::omaptree_get_values(
  Transaction& t,
  omap_root_t&& root,
  const std::optional<std::string>& start) const
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_get_values);
  auto type = root.get_type();
  DEBUGT("{} start={} ...", t, type, start.has_value() ? *start : "");
  // 排除起始键并取消默认条数上限。
  auto config = OMapManager::omap_list_config_t()
    .with_inclusive(false, false)
    .without_max();
  // 原样传回完成标志和键值表。
  return omaptree_list(t, std::move(root), start, config
  ).si_then([FNAME, type, &t](omap_values_paged_t ret) {
    DEBUGT("{} got {} values, complete={}",
           t, type, std::get<1>(ret).size(), std::get<0>(ret));
    return ret;
  });
}

// 清除已分配的映射内容，返回供调用者决定是否写回的空根。
base_iertr::future<omap_root_t>
SeaStore::Shard::omaptree_do_clear(
  Transaction& t,
  omap_root_t&& root)
{
  assert(store_active);
  // 空根应由两种上层清理入口提前处理。
  assert(!root.is_null());
  auto run = [&](auto manager) {
    // 异步清空会原位修改根，必须保留根对象直到操作完成。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      [&t](auto &manager, auto &root)
    {
      // 让管理器在本事务释放映射内容，完成后核对根已置空。
      return manager.omap_clear(root, t
      ).si_then([&root] {
	assert(root.is_null());
	return root;
      });
    });
  };
  // 日志和树的存储形式不同，分别调用各自的清除实现。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

// 删除整个对象时只清理映射内容，不再修改即将移除的节点。
base_iertr::future<>
SeaStore::Shard::omaptree_clear_no_onode(
  Transaction& t,
  omap_root_t&& root)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_clear_no_onode);
  // 未建立映射时直接完成。
  if (root.is_null()) {
    DEBUGT("{}, null root", t, root.get_type());
    return base_iertr::now();
  }
  DEBUGT("{} ...", t, root.get_type());
  // 等待清除结束后丢弃返回的空根。
  return omaptree_do_clear(t, std::move(root)
  ).si_then([FNAME, &t](auto root) {
    DEBUGT("{} done", t, root.get_type());
    return base_iertr::now();
  });
}

// 按根类型把变更写入节点的对应槽位。
void omaptree_update_root(
  Transaction& t,
  omap_root_t& root,
  Onode& onode)
{
  // 只接受由管理器标记为需要回写的根。
  assert(root.must_update());
  // 普通映射更新对象映射槽。
  if (root.get_type() == omap_type_t::OMAP) {
    onode.update_omap_root(t, root);
  // 扩展属性有自己的根，不能覆盖对象映射。
  } else if (root.get_type() == omap_type_t::XATTR) {
    onode.update_xattr_root(t, root);
  } else {
    // 日志型映射与普通映射共用同一槽位。
    assert(root.get_type() == omap_type_t::LOG);
    onode.update_omap_root(t, root);
  }
}

// 对象保留时清空映射必须同步回写空根。
base_iertr::future<>
SeaStore::Shard::omaptree_clear(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_clear);
  // 原本为空就无需改动节点。
  if (root.is_null()) {
    DEBUGT("{}, null root", t, root.get_type());
    return base_iertr::now();
  }
  DEBUGT("{} ...", t, root.get_type());
  // 实际清除成功后验证返回的根为空且已标记变更。
  return omaptree_do_clear(t, std::move(root)
  ).si_then([&t, &onode, FNAME](auto root) {
    assert(root.is_null());
    assert(root.must_update());
    // 在同一事务中撤销节点对旧树的引用。
    omaptree_update_root(t, root, onode);
    DEBUGT("{} done", t, root.get_type());
  });
}

// 从源映射列出键值并写入目标，依据列举结果决定是否继续。
base_iertr::future<>
SeaStore::Shard::omaptree_clone(
  Transaction& t,
  omap_type_t type,
  Onode& onode,
  Onode& d_onode)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_clone);
  DEBUGT("{} start, list ...", t, type);
  // 每轮重新进入异步作用域，起始键在该作用域内初始化为空。
  return trans_intr::repeat([&t, &onode, &d_onode, this, type, FNAME] {
    return seastar::do_with(
      std::optional<std::string>(std::nullopt),
      [&t, &onode, &d_onode, this, type, FNAME](auto &start)
    {
      // 对 B 树排除起始键，沿用每页最多 128 项的默认限制。
      auto config = OMapManager::omap_list_config_t()
        .with_inclusive(false, false);
      // 每轮从源节点重新取得指定类型的根。
      return omaptree_list(t, get_omap_root(type, onode), start, config
      ).si_then([&t, &d_onode, this, type, FNAME, &start](auto p) {
	auto complete = std::get<0>(p);
	auto &attrs = std::get<1>(p);
	// 空页必须同时表示列举结束，否则无法确定下一游标。
	if (attrs.empty()) {
	  DEBUGT("{} list got 0 values, all complete", t, type);
	  assert(complete);
	  return base_iertr::make_ready_future<
	    seastar::stop_iteration>(
	      seastar::stop_iteration::yes);
	}
	DEBUGT("{} list got {} values, set ...", t, type, attrs.size());
	// 取本页最大键作为候选续读位置。
	std::string nstart = attrs.rbegin()->first;
	// 向目标的同类映射写入本页键值，等待写入成功再决定是否停止。
	return omaptree_set_keys(
	  t,
	  get_omap_root(type, d_onode),
	  d_onode,
	  std::map<std::string, ceph::bufferlist>(attrs.begin(), attrs.end())
	).si_then([complete, nstart=std::move(nstart), &start, FNAME, type, &t]() mutable {
	  // 当前页已覆盖剩余全部键时退出循环。
	  if (complete) {
	    DEBUGT("{} set done, all complete", t, type);
	    return seastar::make_ready_future<
	      seastar::stop_iteration>(
		seastar::stop_iteration::yes);
	  } else {
	    DEBUGT("{} set done, list from {} ...", t, type, nstart);
	    // 这里赋值的是本轮局部起点，下一轮会重新创建该变量。
	    start = std::move(nstart);
	    return seastar::make_ready_future<
	      seastar::stop_iteration>(
		seastar::stop_iteration::no);
	  }
	}).handle_error_interruptible(
	  base_iertr::pass_further{},
	  // 从已有映射复制出的键值不预期超过目标限制。
	  crimson::ct_error::assert_all("unexpected value_too_large")
	);
      });
    });
  });
}

// 按需创建映射根，写入整组键值并回写发生变化的根。
SeaStore::Shard::omaptree_set_keys_iertr::future<>
SeaStore::Shard::omaptree_set_keys(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode,
  std::map<std::string, ceph::bufferlist>&& kvs)
{
  assert(store_active);
  auto run = [&](auto manager) {
    // 保持管理器和可变根存活，将键值集合移入异步闭包。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      [this, &t, &onode, kvs=std::move(kvs)]
      (auto &manager, auto &root) mutable
    {
      // 即使地址为空也必须有有效类型，才能初始化对应映射。
      assert(root.get_type() < omap_type_t::NONE);
      base_iertr::future<> maybe_create_root = base_iertr::now();
      // 只有首次写入需要创建根，已有根直接进入写入步骤。
      if (root.is_null()) {
	// 按设备块大小构造节点元数据提示，供管理器选择逻辑位置。
	maybe_create_root = manager.initialize_omap(t,
	  onode.get_metadata_hint(primary_device->get_block_size()),
	  root.get_type()
	).si_then([&root](auto new_root) {
	  // 用新根替换局部空根供紧接着的批量写使用。
	  root = new_root;
	});
      }
      // 等待可选的建根步骤，失败时不继续写键。
      return std::move(maybe_create_root
      ).si_then([&t, &root, &manager, kvs=std::move(kvs)]() mutable {
	// 将整组键值移交给管理器，根可能在写入期间变化。
	return manager.omap_set_keys(root, t, std::move(kvs));
      }).si_then([&root] {
	return base_iertr::make_ready_future<omap_root_t>(std::move(root));
      });
    }).si_then([&onode, &t](auto root) {
      // 新建或结构调整标记了根变化时才更新节点。
      if (root.must_update()) {
	omaptree_update_root(t, root, onode);
      }
    });
  };
  // 根据写入前的根类型选择日志或树实现。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

// 在同一事务内删除一组离散键并同步节点中的根。
base_iertr::future<>
SeaStore::Shard::omaptree_rm_keys(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode,
  omap_keys_t&& keys)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_rm_keys);
  auto type = root.get_type();
  // 空根意味着所有待删键都不存在，可直接成功。
  if (root.is_null()) {
    DEBUGT("{} {} keys, null root", t, type, keys.size());
    return seastar::now();
  }
  DEBUGT("{} {} keys ...", t, type, keys.size());
  auto run = [&](auto manager) {
    // 接管键集，确保管理器按引用访问期间容器始终有效。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      std::move(keys),
      [&t, &onode]
      (auto &manager, auto &root, auto &keys)
    {
      // 等整组删除完成后再检查结构变化。
      return manager.omap_rm_keys(root, t, keys
      ).si_then([&t, &root, &onode] {
	// 根发生变化时才将最终地址和深度写回。
	if (root.must_update()) {
	  omaptree_update_root(t, root, onode);
	}
      });
    });
  };

  // 日志型删键使用日志管理器，普通删键使用树管理器。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

// 校验键范围后交给对应管理器执行连续删除。
base_iertr::future<>
SeaStore::Shard::omaptree_rm_keyrange(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode,
  std::string first,
  std::string last)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_rm_keyrange);
  auto type = root.get_type();
  // 起点大于终点属于非法请求，即使根为空也先终止。
  if (first > last) {
    ERRORT("{} {} > {}, range error", t, type, first, last);
    ceph_abort();
  }
  // 合法范围遇到空映射时无需访问底层。
  if (root.is_null()) {
    DEBUGT("{} {} ~ {}, null root", t, type, first, last);
    return seastar::now();
  }
  DEBUGT("{} {} ~ {} ...", t, type, first, last);
  auto run = [&](auto manager) {
    // 将两端字符串移入异步作用域，避免引用已返回的函数参数。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      std::move(first),
      std::move(last),
      [&t, &onode, FNAME]
      (auto &manager, auto &root, auto &first, auto &last)
    {
      // 保持调用者给出的边界顺序，等待范围删除结束。
      return manager.omap_rm_key_range(
	root, t, first, last 
      ).si_then([&t, &root, &onode, FNAME] {
	// 删除改变根时同步更新所属对象节点。
	if (root.must_update()) {
	  omaptree_update_root(t, root, onode);
	}
	DEBUGT("done", t);
      });
    });
  };
  // 依据根类型选择日志范围删除或树范围删除。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

// 从指定映射删除单键，供属性删除和内联迁移复用。
base_iertr::future<>
SeaStore::Shard::omaptree_rm_key(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode,
  std::string&& name)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_rm_key);
  // 未创建的映射无需额外分配即可完成删除。
  if (root.is_null()) {
    DEBUGT("{} key={}, null root", t, root.get_type(), name);
    return base_iertr::now();
  }
  DEBUGT("{} key={} ...", t, root.get_type(), name);
  auto run = [&](auto manager) {
    // 异步操作持有键名、管理器和根，回调按引用使用它们。
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      std::move(name),
      [&t, &onode, FNAME](auto &manager, auto &root, auto &name)
    {
      // 删除成功后再决定是否要修改节点布局。
      return manager.omap_rm_key(root, t, name
      ).si_then([&t, &root, &onode, &name, FNAME] {
	// 只有根被标记为变化才写回，避免无关的节点更新。
	if (root.must_update()) {
	  omaptree_update_root(t, root, onode);
	}
	DEBUGT("{} key={} removed", t, root.get_type(), name);
      });
    });
  };
  // 单键删除同样按根中记录的类型选择管理器。
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}
// Error injection implementation
bool SeaStore::Shard::_debug_data_eio(const ghobject_t& o) const
{
  if (!crimson::common::local_conf().get_val<bool>("seastore_debug_inject_read_err"_ckey)) {
    return false;
  }
  return debug_data_error_objects.count(o) > 0;
}

bool SeaStore::Shard::_debug_mdata_eio(const ghobject_t& o) const
{
  if (!crimson::common::local_conf().get_val<bool>("seastore_debug_inject_read_err"_ckey)) {
    return false;
  }
  return debug_mdata_error_objects.count(o) > 0;
}

void SeaStore::Shard::_debug_obj_on_delete(const ghobject_t& o)
{
  if (crimson::common::local_conf().get_val<bool>("seastore_debug_inject_read_err"_ckey)) {
    debug_data_error_objects.erase(o);
    debug_mdata_error_objects.erase(o);
  }
}

seastar::future<> SeaStore::Shard::inject_data_error(const ghobject_t& o)
{
  debug_data_error_objects.insert(o);
  return seastar::now();
}

seastar::future<> SeaStore::Shard::inject_mdata_error(const ghobject_t& o)
{
  debug_mdata_error_objects.insert(o);
  return seastar::now();
}


}
