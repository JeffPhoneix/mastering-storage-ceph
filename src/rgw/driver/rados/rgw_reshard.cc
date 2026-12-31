// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <limits>
#include <sstream>
#include <chrono>

#include "rgw_zone.h"
#include "driver/rados/rgw_bucket.h"
#include "rgw_asio_thread.h"
#include "rgw_reshard.h"
#include "rgw_sal.h"
#include "rgw_sal_rados.h"
#include "rgw_perf_counters.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/lock/cls_lock_client.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"
#include "common/ceph_json.h"

#include "common/dout.h"

#include "services/svc_zone.h"
#include "services/svc_sys_obj.h"
#include "services/svc_tier_rados.h"
#include "services/svc_bilog_rados.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 队列分片以统一前缀和数字序号命名。
const string reshard_oid_prefix = "reshard.";
// 分片任务与单桶执行使用该锁名，锁对象决定互斥范围。
const string reshard_lock_name = "reshard_process";
// 队列访问器用此名构造实例锁，扫描时另按队列对象取得租约。
const string bucket_instance_lock_name = "bucket_instance_lock";

// key reduction values; NB maybe expose some in options
// 每片缩容阈值最多取一万项，实际值还受扩容阈值约束。
constexpr uint64_t default_min_objs_per_shard = 10000;
// 动态缩容只考虑当前分片数超过此值的桶。
constexpr uint32_t min_dynamic_shards = 11;

/* All primes up to 2000 used to attempt to make dynamic sharding use
 * a prime numbers of shards. Note: this list also includes 1 for when
 * 1 shard is the most appropriate, even though 1 is not prime.
 */
// 有序候选表供上下界二分查找，首项额外允许单片布局。
const std::initializer_list<uint16_t> RGWBucketReshard::reshard_primes = {
  1, 2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37, 41, 43, 47, 53, 59, 61,
  67, 71, 73, 79, 83, 89, 97, 101, 103, 107, 109, 113, 127, 131, 137,
  139, 149, 151, 157, 163, 167, 173, 179, 181, 191, 193, 197, 199, 211,
  223, 227, 229, 233, 239, 241, 251, 257, 263, 269, 271, 277, 281, 283,
  293, 307, 311, 313, 317, 331, 337, 347, 349, 353, 359, 367, 373, 379,
  383, 389, 397, 401, 409, 419, 421, 431, 433, 439, 443, 449, 457, 461,
  463, 467, 479, 487, 491, 499, 503, 509, 521, 523, 541, 547, 557, 563,
  569, 571, 577, 587, 593, 599, 601, 607, 613, 617, 619, 631, 641, 643,
  647, 653, 659, 661, 673, 677, 683, 691, 701, 709, 719, 727, 733, 739,
  743, 751, 757, 761, 769, 773, 787, 797, 809, 811, 821, 823, 827, 829,
  839, 853, 857, 859, 863, 877, 881, 883, 887, 907, 911, 919, 929, 937,
  941, 947, 953, 967, 971, 977, 983, 991, 997, 1009, 1013, 1019, 1021,
  1031, 1033, 1039, 1049, 1051, 1061, 1063, 1069, 1087, 1091, 1093,
  1097, 1103, 1109, 1117, 1123, 1129, 1151, 1153, 1163, 1171, 1181,
  1187, 1193, 1201, 1213, 1217, 1223, 1229, 1231, 1237, 1249, 1259,
  1277, 1279, 1283, 1289, 1291, 1297, 1301, 1303, 1307, 1319, 1321,
  1327, 1361, 1367, 1373, 1381, 1399, 1409, 1423, 1427, 1429, 1433,
  1439, 1447, 1451, 1453, 1459, 1471, 1481, 1483, 1487, 1489, 1493,
  1499, 1511, 1523, 1531, 1543, 1549, 1553, 1559, 1567, 1571, 1579,
  1583, 1597, 1601, 1607, 1609, 1613, 1619, 1621, 1627, 1637, 1657,
  1663, 1667, 1669, 1693, 1697, 1699, 1709, 1721, 1723, 1733, 1741,
  1747, 1753, 1759, 1777, 1783, 1787, 1789, 1801, 1811, 1823, 1831,
  1847, 1861, 1867, 1871, 1873, 1877, 1879, 1889, 1901, 1907, 1913,
  1931, 1933, 1949, 1951, 1973, 1979, 1987, 1993, 1997, 1999
};


// 只向上选候选数，不比较距离更近的较小素数。
uint32_t RGWBucketReshard::nearest_prime(uint32_t shard_count)  {
  uint32_t prime_shard_count =
    get_prime_shards_greater_or_equal(shard_count);

  // if we cannot find a larger prime number, then just use what was
  // passed in
  // 超出表尾时保留请求值，因此结果不保证为素数。
  return prime_shard_count ? prime_shard_count : shard_count;
}


// Given the current number of shards and objects (entries), we
// calculate whether resharding is called for and if so, how many
// shards we should have given a variety of considerations to be used
// as part of the dynamic resharding capability.
// 按桶总条目数和每片容量判断扩缩容，调用者可只取是否需要调整。
void RGWBucketReshard::calculate_preferred_shards(
  const DoutPrefixProvider* dpp,
  const uint32_t max_dynamic_shards,
  const uint32_t min_layout_shards,
  const uint64_t max_objs_per_shard,
  const bool is_multisite,
  const uint64_t num_objs,
  const uint32_t current_num_shards,
  bool& need_resharding,
  uint32_t* suggested_num_shards,
  bool prefer_prime)
{
  // 普通桶按当前负载的两倍估算目标容量。
  constexpr uint32_t regular_multiplier = 2;
  // to reduce number of reshards in multisite, increase number of shards more aggressively
  // 多站点按八倍预留空间，减少频繁切换日志代次的机会。
  constexpr uint32_t multisite_multiplier = 8;
  const char* verb = "n/a";

  // in case admin lowers max_objs_per_shard, we need to avoid thrashing
  // 取每片上限百分之一向上取整与固定阈值中的较小值，隔开扩缩容条件。
  const uint64_t min_objs_per_shard =
    std::min(default_min_objs_per_shard,
	     (uint64_t) std::ceil(max_objs_per_shard / 100.0));

  // 当前片数还有增长空间且总量严格超过容量才扩容。
  if (current_num_shards < max_dynamic_shards &&
      num_objs > current_num_shards * max_objs_per_shard) {
    need_resharding = true;
    verb = "expansion";
  // 片数超过动态下限且总量严格低于缩容线才缩容。
  } else if (current_num_shards > min_dynamic_shards &&
	     num_objs < current_num_shards * min_objs_per_shard) {
    need_resharding = true;
    verb = "reduction";
  } else {
    // 落在两条阈值之间时不写建议值，调用者应先判断输出标志。
    need_resharding = false;
    return;
  }

  // 按站点模式选择容量倍数，扩容和缩容共用此估算。
  const uint32_t multiplier =
    is_multisite ? multisite_multiplier : regular_multiplier;
  // 先按整数除法估算片数，再施加动态上下限。
  uint32_t calculated_num_shards =
    std::max(min_dynamic_shards,
	     std::min(max_dynamic_shards,
		      (uint32_t) (num_objs * multiplier / max_objs_per_shard)));
  // 初算值未变化就提前退出，此时尚未按素数或布局下限调整。
  if (calculated_num_shards == current_num_shards) {
    need_resharding = false;
    return;
  }

  // 仅在调用方偏好素数时向上查表。
  if (prefer_prime) {
    calculated_num_shards = nearest_prime(calculated_num_shards);
  }

  // 最后再次限制上界，布局下限和素数偏好都不能突破动态上限。
  calculated_num_shards =
    std::min(max_dynamic_shards,
	     std::max({ calculated_num_shards, min_dynamic_shards, min_layout_shards }));

  ldpp_dout(dpp, 20) << __func__ << ": reshard " << verb <<
    " suggested; current average (objects/shard) is " <<
    float(num_objs) / current_num_shards << ", which is not within " <<
    min_objs_per_shard << " and " << max_objs_per_shard <<
    "; suggesting " << calculated_num_shards << " shards" << dendl;

  // 建议片数是可选输出，空指针时仅返回判断结果。
  if (suggested_num_shards) {
    *suggested_num_shards = calculated_num_shards;
  }
} // RGWBucketReshard::check_bucket_shards


// 每个目标分片独立积攒索引项和统计量，异步写队列由全部分片共享。
class BucketReshardShard {
  // 借用存储驱动构造索引操作并读取批量配置。
  rgw::sal::RadosStore* store;
  // 引用本次重分片的桶快照，寿命由执行者覆盖。
  const RGWBucketInfo& bucket_info;
  // 目标布局中的分片序号。
  int shard_id;
  // 绑定新索引代次与片号的写入句柄。
  RGWRados::BucketShard bs;
  // 暂存本片尚未提交的索引项副本。
  vector<rgw_cls_bi_entry> entries;
  // 按对象类别累计全量复制批次的统计增量。
  map<RGWObjCategory, rgw_bucket_category_stats> stats;
  // 引用管理器持有的完成队列，任一分片都可回收队首。
  deque<librados::AioCompletion *>& aio_completions;
  // 按整个管理器的待回收请求数限制并发。
  uint64_t max_aio_completions;
  // 按单个目标分片的缓存条目数触发提交。
  uint64_t reshard_shard_batch_size;

  // 按提交队列顺序等待并释放一个完成句柄。
  int wait_next_completion() {
    // 先移出队首，避免其他收尾路径再次释放同一句柄。
    librados::AioCompletion *c = aio_completions.front();
    aio_completions.pop_front();

    // 即使后续请求先完成，这里也等待取出的请求。
    c->wait_for_complete();

    // 释放前保存实际执行结果，提交成功不能替代该结果。
    int ret = c->get_return_value();
    c->release();

    // 异步执行失败会在回收位置传给限流或收尾调用者。
    if (ret < 0) {
      derr << "ERROR: reshard rados operation failed: " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    return 0;
  }

  // 为下一批写入预留一个完成句柄。
  int get_completion(librados::AioCompletion **c) {
    // 共享队列达到上限时先等待最早登记的写入。
    if (aio_completions.size() >= max_aio_completions) {
      int ret = wait_next_completion();
      // 旧请求失败时不再分配本次句柄。
      if (ret < 0) {
        return ret;
      }
    }

    // 不注册回调，后续由队列持有者主动等待并释放。
    *c = librados::Rados::aio_create_completion(nullptr, nullptr);
    // 提交前即入队，后面的同步提交错误路径没有在此撤销登记。
    aio_completions.push_back(*c);

    return 0;
  }

public:
  // 以目标代次初始化分片句柄并读取两种不同粒度的批量限制。
  BucketReshardShard(const DoutPrefixProvider *dpp,
		     rgw::sal::RadosStore *_store, const RGWBucketInfo& _bucket_info,
                     const rgw::bucket_index_layout_generation& index,
                     int shard_id, deque<librados::AioCompletion *>& _completions) :
    store(_store), bucket_info(_bucket_info), shard_id(shard_id),
    bs(store->getRados()), aio_completions(_completions)
  {
    // 明确使用传入的目标布局，此处没有检查初始化返回码。
    bs.init(dpp, bucket_info, index, shard_id, null_yield);

    // 并发上限按异步请求个数计。
    max_aio_completions =
      store->ctx()->_conf.get_val<uint64_t>("rgw_reshard_max_aio");
    // 批量上限按每片索引项个数计。
    reshard_shard_batch_size =
      store->ctx()->_conf.get_val<uint64_t>("rgw_reshard_batch_size");
  }

  // 返回目标片号供提交错误定位。
  int get_shard_id() const {
    return shard_id;
  }

  // 先缓存索引项，达到单片阈值才发起异步写。
  int add_entry(rgw_cls_bi_entry& entry, bool account, RGWObjCategory category,
                const rgw_bucket_category_stats& entry_stats,
                bool process_log = false) {
    // 复制条目使源页在返回后可以释放。
    entries.push_back(entry);
    // 只有参与计量的条目才更新分类统计，其他条目仍需复制。
    if (account) {
      rgw_bucket_category_stats& target = stats[category];
      // 分开累加条目数、逻辑大小、取整大小及实际大小。
      target.num_entries += entry_stats.num_entries;
      target.total_size += entry_stats.total_size;
      target.total_size_rounded += entry_stats.total_size_rounded;
      target.actual_size += entry_stats.actual_size;
    }
    // 按全部缓存项判断满批，包括不计量的记录。
    if (entries.size() >= reshard_shard_batch_size) {
      // 将当前阶段传给写入端，决定是否核对目标上已有记录。
      int ret = flush(process_log);
      // 限流回收或本批提交失败均阻止继续接收条目。
      if (ret < 0) {
        return ret;
      }
    }

    return 0;
  }

  // 将本片缓存组装成一次写操作，提交后由共享队列跟踪结果。
  int flush(bool process_log = false) {
    // 空批无需分配完成句柄。
    if (entries.size() == 0) {
      return 0;
    }

    librados::ObjectWriteOperation op;
    // 回放可能覆盖全量复制过的键，需让对象类抵扣旧统计。
    if (process_log) {
      // write the entries in bulk and update the stats. since we may have
      // already written some of these entries during the InLogrecord stage,
      // check for existing entries and decrement their stats first
      const bool check_existing = true;
      // 整批移交对象类处理，避免再叠加本地累计的统计量。
      cls_rgw_bi_put_entries(op, std::move(entries), check_existing);
    } else {
      // 全量复制逐项向同一个写操作追加索引更新。
      for (auto& entry : entries) {
        store->getRados()->bi_put(op, bs, entry, null_yield);
      }
      // 将本批分类增量与索引写入放在同一对象操作内。
      cls_rgw_bucket_update_stats(op, false, stats);
    }

    librados::AioCompletion *c;
    // 提交之前先按共享队列水位回收旧请求。
    int ret = get_completion(&c);
    // 回收失败就放弃本次提交，错误由上层收尾。
    if (ret < 0) {
      return ret;
    }
    // 向本片对应的目标索引对象异步提交。
    ret = bs.bucket_obj.aio_operate(c, &op);
    // 立即提交失败直接返回，已登记的完成句柄仍留在共享队列。
    if (ret < 0) {
      derr << "ERROR: failed to store entries in target bucket shard (bs=" << bs.bucket << "/" << bs.shard_id << ") error=" << cpp_strerror(-ret) << dendl;
      return ret;
    }
    // 成功提交即可清空本批缓存，最终写入状态仍待回收。
    entries.clear();
    stats.clear();

    return 0;
  }

  // 排空所有目标片共用的完成队列，并保留最后一次负结果。
  int wait_all_aio() {
    int ret = 0;
    // 每轮移除并释放一个句柄，遇错也继续等待其余请求。
    while (!aio_completions.empty()) {
      int r = wait_next_completion();
      // 后续成功不会抹去先前错误。
      if (r < 0) {
        ret = r;
      }
    }
    return ret;
  }
}; // class BucketReshardShard


// 为目标布局建立按片号索引的写入器，集中管理异步完成队列。
class BucketReshardManager {
  // 借用存储驱动，寿命覆盖所有目标写入器。
  rgw::sal::RadosStore *store;
  // 队列先于分片容器构造，直到引用它的写入器销毁后才释放。
  deque<librados::AioCompletion *> completions;
  // 向量下标与目标分片序号直接对应。
  vector<BucketReshardShard> target_shards;

public:
  // 按目标布局实际分片数创建写入器。
  BucketReshardManager(const DoutPrefixProvider *dpp,
		       rgw::sal::RadosStore *_store,
		       const RGWBucketInfo& bucket_info,
                       const rgw::bucket_index_layout_generation& target)
    : store(_store)
  {
    // 使用布局辅助函数折算有效片数。
    const uint32_t num_shards = rgw::num_shards(target.layout.normal);
    target_shards.reserve(num_shards);
    // 依次构造各片，全部引用同一完成队列。
    for (uint32_t i = 0; i < num_shards; ++i) {
      target_shards.emplace_back(dpp, store, bucket_info, target, i, completions);
    }
  }

  // 提前退出时也回收已登记的异步请求，不再提交尚未满批的缓存。
  ~BucketReshardManager() {
    // 各片共用队列，首个等待调用就可能排空全部请求。
    for (auto& shard : target_shards) {
      int ret = shard.wait_all_aio();
      // 析构无法向调用方传回写入错误，只记录结果。
      if (ret < 0) {
        ldout(store->ctx(), 20) << __func__ <<
	  ": shard->wait_all_aio() returned ret=" << ret << dendl;
      }
    }
    // 等待结束后释放各片缓存和句柄。
    target_shards.clear();
  }

  // 将源项路由到已算好的目标下标，保留所属阶段和计量信息。
  int add_entry(int shard_index,
                rgw_cls_bi_entry& entry, bool account, RGWObjCategory category,
                const rgw_bucket_category_stats& entry_stats,
                bool process_log = false) {
    // 直接按下标访问，调用者须保证计算出的片号有效。
    int ret = target_shards[shard_index].add_entry(entry, account, category,
						   entry_stats, process_log);
    // 目标片的提交或回收错误立即传回源扫描循环。
    if (ret < 0) {
      derr << "ERROR: target_shards.add_entry(" << entry.idx <<
	") returned error: " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    return 0;
  }

  // 在阶段切换前提交所有尾批并等待异步结果。
  int finish(bool process_log = false, RGWBucketReshard *br = nullptr,
             const DoutPrefixProvider *dpp = nullptr) {
    int ret = 0;
    // 第一轮先让每个分片都有机会提交余项。
    for (auto& shard : target_shards) {
      int r = shard.flush(process_log);
      // 单片失败仍继续提交其他分片，记录负结果。
      if (r < 0) {
        derr << "ERROR: target_shards[" << shard.get_shard_id() << "].flush() returned error: " << cpp_strerror(-r) << dendl;
        ret = r;
      }
    }
    // 第二轮排空共享队列，再按需要检查租约。
    for (auto& shard : target_shards) {
      int r = shard.wait_all_aio();
      // 异步执行失败也会使阶段收尾返回错误。
      if (r < 0) {
        derr << "ERROR: target_shards[" << shard.get_shard_id() << "].wait_all_aio() returned error: " << cpp_strerror(-r) << dendl;
        ret = r;
      }
      // 仅有执行者时才检查其桶锁与可选外层锁。
      if (br != nullptr) {
        r = br->renew_lock_if_needed(dpp);
      }
      // 续租失败同样记录，后续成功不会覆盖累计错误。
      if (r < 0) {
        derr << "ERROR: br->renew_lock_if_needed() returned error: " << cpp_strerror(-r) << dendl;
        ret = r;
      }
    }
    return ret;
  }
}; // class BucketReshardManager

// 复制桶信息与属性，另借用可选的外层租约。
RGWBucketReshard::RGWBucketReshard(rgw::sal::RadosStore* _store,
				   const RGWBucketInfo& _bucket_info,
				   const std::map<std::string, bufferlist>& _bucket_attrs,
				   RGWBucketReshardLock* _outer_reshard_lock) :
  store(_store), bucket_info(_bucket_info), bucket_attrs(_bucket_attrs),
  // 按桶实例创建临时对象锁，与队列分片锁分开。
  reshard_lock(store, bucket_info, true),
  outer_reshard_lock(_outer_reshard_lock)
{ }

// 兼容旧格式中以独立桶实例保存的迁移目标。
static int remove_old_reshard_instance(rgw::sal::RadosStore* store,
                                       const rgw_bucket& bucket,
                                       const DoutPrefixProvider* dpp, optional_yield y)
{
  RGWBucketInfo info;
  // 先读取旧实例自身布局，不能用现桶布局推算旧对象名。
  int r = store->getRados()->get_bucket_instance_info(bucket, info, nullptr,
                                                      nullptr, y, dpp);
  // 读不到旧实例就无法按代次清理其索引。
  if (r < 0) {
    return r;
  }

  // delete its shard objects (ignore errors)
  // 尽力删除旧分片，失败也继续删除实例元数据。
  store->svc()->bi->clean_index(dpp, y, info, info.layout.current_index);
  // delete the bucket instance metadata
  // 将元数据删除结果交给上层决定是否忽略。
  return store->ctl()->bucket->remove_bucket_instance_info(bucket, info, y, dpp);
}

// initialize the new bucket index shard objects
// 创建新一代索引对象并继承桶当前的数据同步开关。
static int init_target_index(rgw::sal::RadosStore* store,
                             RGWBucketInfo& bucket_info,
                             const rgw::bucket_index_layout_generation& index,
                             ReshardFaultInjector& fault,
                             bool& support_logrecord,
                             const DoutPrefixProvider* dpp, optional_yield y)
{

  int ret = 0;
  if (ret = fault.check("init_index");
      ret == 0) { // no fault injected, initialize index
    // 首次初始化请求支持记录并发更新的索引。
    ret = store->svc()->bi->init_index(dpp, y, bucket_info, index, true);
  }
  // 仅明确不支持时退回阻塞写入的迁移方式。
  if (ret == -EOPNOTSUPP) {
    ldpp_dout(dpp, 0) << "WARNING: " << "init_index() does not supported logrecord, "
                      << "falling back to block reshard mode." << dendl;
    // 将降级结果传给后续阶段，重新请求普通索引初始化。
    support_logrecord = false;
    ret = store->svc()->bi->init_index(dpp, y, bucket_info, index, false);
  // 首次初始化的其他错误直接返回，降级重试结果则保存在返回变量中。
  } else if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to initialize "
       "target index shard objects: " << cpp_strerror(ret) << dendl;
    return ret;
  }

  // 桶已禁用数据同步时，新分片也要显式停止记录同步日志。
  if (!bucket_info.datasync_flag_enabled()) {
    // if bucket sync is disabled, disable it on each of the new shards too
    // 从新索引派生日志布局，避免操作当前旧索引。
    auto log = rgw::log_layout_from_index(0, index);
    // 以负一选择全部目标片停止记录。
    ret = store->svc()->bilog_rados->log_stop(dpp, y, bucket_info, log, -1);
    // 停止失败时不能发布同步状态不一致的目标。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to disable "
          "bucket sync on the target index shard objects: "
          << cpp_strerror(ret) << dendl;
      // 尽力清除新建分片，仍返回停止日志的错误。
      store->svc()->bi->clean_index(dpp, y, bucket_info, index);
      return ret;
    }
  }

  return ret;
}

// initialize a target index layout, create its bucket index shard objects, and
// write the target layout to the bucket instance metadata
// 先准备物理分片，再向桶实例发布尚未生效的目标布局。
static int init_target_layout(rgw::sal::RadosStore* store,
                              RGWBucketInfo& bucket_info,
			      std::map<std::string, bufferlist>& bucket_attrs,
                              ReshardFaultInjector& fault,
                              const uint32_t new_num_shards,
                              bool& support_logrecord,
                              const DoutPrefixProvider* dpp, optional_yield y)
{
  // 保存旧布局供写入失败时恢复内存并校验重试前提。
  auto prev = bucket_info.layout; // make a copy for cleanup
  const auto current = prev.current_index;

  // initialize a new normal target index layout generation
  rgw::bucket_index_layout_generation target;
  // 新目标使用普通索引，迁移时保留原布局的最小片数。
  target.layout.type = rgw::BucketIndexType::Normal;
  target.layout.normal.num_shards = new_num_shards;
  target.layout.normal.min_num_shards = current.layout.normal.min_num_shards;
  // 通常沿用当前代次的下一号，残留目标会使该值再次前移。
  target.gen = current.gen + 1;

  // 先辨认旧格式的实例级迁移标志。
  if (bucket_info.reshard_status == cls_rgw_reshard_status::IN_PROGRESS) {
    // backward-compatible cleanup of old reshards, where the target was in a
    // different bucket instance
    // 只有保存了新实例标识才能定位前次迁移遗留的桶。
    if (!bucket_info.new_bucket_instance_id.empty()) {
      rgw_bucket new_bucket = bucket_info.bucket;
      // 保留租户与桶名，仅替换实例标识。
      new_bucket.bucket_id = bucket_info.new_bucket_instance_id;
      ldout(store->ctx(), 10) << __func__ << " removing target bucket instance "
          "from a previous reshard attempt" << dendl;
      // ignore errors
      // 旧实例清理失败也不阻止本轮继续。
      remove_old_reshard_instance(store, new_bucket, dpp, y);
    }
    // 清掉兼容字段，后续迁移由布局中的阶段表示。
    bucket_info.reshard_status = cls_rgw_reshard_status::NOT_RESHARDING;
  }

  // 已有目标表示上次迁移未完成，当前持锁者重新准备目标。
  if (bucket_info.layout.target_index) {
    // a previous reshard failed or stalled, and its reshard lock dropped
    ldpp_dout(dpp, 10) << __func__ << " removing existing target index "
        "objects from a previous reshard attempt" << dendl;
    // delete its existing shard objects (ignore errors)
    // 按遗留目标的布局清理，不触碰当前服务中的索引。
    store->svc()->bi->clean_index(dpp, y, bucket_info, *bucket_info.layout.target_index);
    // don't reuse this same generation in the new target layout, in case
    // something is still trying to operate on its shard objects
    // 越过旧目标代号，避免迟到写入与本次目标重合。
    target.gen = bucket_info.layout.target_index->gen + 1;
  }

  // create the index shard objects
  // 创建分片并接收实际支持的迁移模式。
  int ret = init_target_index(store, bucket_info, target, fault, support_logrecord, dpp, y);
  // 创建失败时不发布目标元数据。
  if (ret < 0) {
    return ret;
  }

  // retry in case of racing writes to the bucket instance metadata
  static constexpr auto max_retries = 10;
  int tries = 0;

  // 仅元数据版本冲突允许重试，最多尝试十次。
  do {

    // update resharding state
    // 每次重读后重新挂接目标，此时当前索引仍指向旧代。
    bucket_info.layout.target_index = target;
    // 支持日志时先允许写入并记录变化，否则直接进入阻塞阶段。
    if (support_logrecord) {
      bucket_info.layout.resharding = rgw::BucketReshardState::InLogrecord;
    } else {
      bucket_info.layout.resharding = rgw::BucketReshardState::InProgress;
    }

    // update the judge time meanwhile
    // 记录实时时钟时间供后续判断是否应检查重分片锁。
    bucket_info.layout.judge_reshard_lock_time = ceph::real_clock::now();
    if (ret = fault.check("set_target_layout");
        ret == 0) { // no fault injected, write the bucket instance metadata
      // 将目标和阶段连同桶属性一起写回实例。
      ret = store->getRados()->put_bucket_instance_info(bucket_info, false,
                                                        real_time(), &bucket_attrs, dpp, y, store->ctl()->bucket);
    } else if (ret == -ECANCELED) {
      fault.clear(); // clear the fault so a retry can succeed
    }

    // 版本冲突时先验证并发写是否已经改变迁移前提。
    if (ret == -ECANCELED) {
      // racing write detected, read the latest bucket info and try again
      // 重新加载实例和属性，避免用旧属性覆盖并发修改。
      int ret2 = store->getRados()->get_bucket_instance_info(
          bucket_info.bucket, bucket_info,
          nullptr, &bucket_attrs, y, dpp);
      // 重读失败保留读错误并退出重试。
      if (ret2 < 0) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to read "
            "bucket info: " << cpp_strerror(ret2) << dendl;
        ret = ret2;
        break;
      }

      // check that we're still in the reshard state we started in
      // 仅当桶仍空闲且当前索引未变，才允许再次发布本目标。
      if (bucket_info.layout.resharding != rgw::BucketReshardState::None ||
          bucket_info.layout.current_index != current) {
        ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " raced with "
            "another reshard" << dendl;
        break;
      }

      // 用可继续迁移的最新布局替换回退副本。
      prev = bucket_info.layout; // update the copy
    }
    ++tries;
  } while (ret == -ECANCELED && tries < max_retries);

  // 非冲突错误、重试耗尽或布局竞争都走失败清理。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to write "
        "target index layout to bucket info: " << cpp_strerror(ret) << dendl;

    // 先恢复内存中的旧布局，再单独清理已创建的目标。
    bucket_info.layout = std::move(prev);  // restore in-memory layout

    // delete the target shard objects (ignore errors)
    // 清理错误不覆盖发布失败的原因。
    store->svc()->bi->clean_index(dpp, y, bucket_info, target);
    return ret;
  }

  return 0;
} // init_target_layout

// delete the bucket index shards associated with the target layout and remove
// it from the bucket instance metadata
// 取消目标布局时先清理物理对象，再从实例元数据撤下目标。
static int revert_target_layout(rgw::sal::RadosStore* store,
                                RGWBucketInfo& bucket_info,
				std::map<std::string, bufferlist>& bucket_attrs,
                                ReshardFaultInjector& fault,
                                const DoutPrefixProvider* dpp, optional_yield y)
{
  // 以取消前的布局识别目标代次并校验后续冲突。
  auto prev = bucket_info.layout; // make a copy for cleanup

  // remove target index shard objects
  // 调用方须确认目标存在，当前代仍用于服务请求。
  int ret = store->svc()->bi->clean_index(dpp, y, bucket_info, *prev.target_index);
  // 目标对象删除失败也继续撤销迁移状态。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " failed to remove "
        "target index with: " << cpp_strerror(ret) << dendl;
    ret = 0; // non-fatal error
  }
  // trim the reshard log entries written in logrecord state
  // 清掉记录并发修改的重分片日志，避免下次迁移混入旧变化。
  ret = store->svc()->bi_rados->trim_reshard_log(dpp, y, bucket_info);
  // 裁剪错误仅告警，不阻止清除目标引用。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " failed to trim "
        "reshard log entries: " << cpp_strerror(ret) << dendl;
    ret = 0; // non-fatal error
  }

  // retry in case of racing writes to the bucket instance metadata
  static constexpr auto max_retries = 10;
  int tries = 0;
  // 在限定次数内重试发生版本冲突的元数据写入。
  do {
    // clear target_index and resharding state
    // 保留当前布局，同时清空目标与迁移阶段。
    bucket_info.layout.target_index = std::nullopt;
    bucket_info.layout.resharding = rgw::BucketReshardState::None;

    if (ret = fault.check("revert_target_layout");
        ret == 0) { // no fault injected, revert the bucket instance metadata
      // 把撤销结果连同桶属性写回实例。
      ret = store->getRados()->put_bucket_instance_info(bucket_info, false,
                                                        real_time(),
                                                        &bucket_attrs, dpp, y, store->ctl()->bucket);
    } else if (ret == -ECANCELED) {
      fault.clear(); // clear the fault so a retry can succeed
    }

    // 版本冲突可能来自另一个取消者或新的迁移。
    if (ret == -ECANCELED) {
      // racing write detected, read the latest bucket info and try again
      // 重读桶实例和属性后才能判断是否仍可撤销。
      int ret2 = store->getRados()->get_bucket_instance_info(
          bucket_info.bucket, bucket_info,
          nullptr, &bucket_attrs, y, dpp);
      // 读失败时退出循环，改为报告读错误。
      if (ret2 < 0) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to read "
            "bucket info: " << cpp_strerror(ret2) << dendl;
        ret = ret2;
        break;
      }

      // check that we're still in the reshard state we started in
      // 若重读发现迁移已结束，立即返回冲突，避免再次撤销。
      if (bucket_info.layout.resharding == rgw::BucketReshardState::None) {
        ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " raced with "
            "reshard cancel" << dendl;
        return -ECANCELED;
      }
      // 当前代或目标代有变化时不能替另一轮迁移清空目标。
      if (bucket_info.layout.current_index != prev.current_index ||
          bucket_info.layout.target_index != prev.target_index) {
        ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " raced with "
            "another reshard" << dendl;
        return -ECANCELED;
      }

      // 后续失败时恢复到最近一次通过校验的布局。
      prev = bucket_info.layout; // update the copy
    }
    ++tries;
  } while (ret == -ECANCELED && tries < max_retries);

  // 写入失败只能恢复内存布局，之前的物理清理不会逆转。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to clear "
        "target index layout in bucket info: " << cpp_strerror(ret) << dendl;

    bucket_info.layout = std::move(prev);  // restore in-memory layout
    return ret;
  }
  return 0;
} // remove_target_layout

// 发布迁移目标后再切换源分片的写入策略。
static int init_reshard(rgw::sal::RadosStore* store,
                        RGWBucketInfo& bucket_info,
			std::map<std::string, bufferlist>& bucket_attrs,
                        ReshardFaultInjector& fault,
                        const uint32_t new_num_shards,
                        bool& support_logrecord,
                        const DoutPrefixProvider *dpp, optional_yield y)
{
  // 零片请求在创建目标对象前被拒绝。
  if (new_num_shards == 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " got invalid new_num_shards=0" << dendl;
    return -EINVAL;
  }

  // 初始化结果同时决定后续能否使用增量日志。
  int ret = init_target_layout(store, bucket_info, bucket_attrs, fault, new_num_shards,
                               support_logrecord, dpp, y);
  // 目标布局未发布成功时不修改源片状态。
  if (ret < 0) {
    return ret;
  }

  // trim the reshard log entries to guarantee that any existing log entries are cleared,
  // if there are no reshard log entries, this is a no-op that costs little time
  // 只有准备记录并发写入时才需排除上次迁移残留的变化。
  if (support_logrecord) {
    if (ret = fault.check("trim_reshard_log_entries");
        ret == 0) { // no fault injected, trim reshard log entries
      // 在源片开始记录新变化前清空迁移日志。
      ret = store->svc()->bi_rados->trim_reshard_log(dpp, y, bucket_info);
    }
    // 对象类不支持裁剪时切换到全程阻塞写入的路径。
    if (ret == -EOPNOTSUPP) {
      // not an error, logrecord is not supported, change to block reshard
      ldpp_dout(dpp, 0) << "WARNING: " << "trim_reshard_log() does not supported"
                        << " logrecord, falling back to block reshard mode." << dendl;
      // 此处改的是内存阶段和模式标志，没有单独重写桶实例。
      bucket_info.layout.resharding = rgw::BucketReshardState::InProgress;
      support_logrecord = false;
    // 其他裁剪错误直接返回，此处不撤下已发布的目标。
    } else if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to trim reshard log entries: "
                        << cpp_strerror(ret) << dendl;
      return ret;
    }
  }

  // 根据实际能力设置当前索引分片的写入状态。
  if (support_logrecord) {
    if (ret = fault.check("logrecord_writes");
        ret == 0) { // no fault injected, record log with writing to the current index shards
      // 全量扫描期间允许客户端更新，同时在源片记录变化。
      ret = store->svc()->bi_rados->set_reshard_status(
          dpp, y, bucket_info, cls_rgw_reshard_status::IN_LOGRECORD);
    }
  } else {
    // 无增量日志时先阻塞源片写入，再复制稳定的全量索引。
    ret = store->svc()->bi_rados->set_reshard_status(
        dpp, y, bucket_info, cls_rgw_reshard_status::IN_PROGRESS);
  }
  // 源片状态设置失败就不能安全开始复制。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to pause "
        "writes to the current index: " << cpp_strerror(ret) << dendl;
    // clean up the target layout (ignore errors)
    // 尝试撤销目标，向调用者保留原始状态设置错误。
    revert_target_layout(store, bucket_info, bucket_attrs, fault, dpp, y);
    return ret;
  }
  return 0;
} // init_reshard

// 全量复制完成后切换到阻塞阶段，为回放取得稳定的增量集合。
static int change_reshard_state(rgw::sal::RadosStore* store,
                                RGWBucketInfo& bucket_info,
                                std::map<std::string, bufferlist>& bucket_attrs,
                                ReshardFaultInjector& fault,
                                const DoutPrefixProvider *dpp, optional_yield y)
{
  // 保留切换前的布局和源代次以便处理并发修改。
  auto prev = bucket_info.layout; // make a copy for cleanup
  const auto current = prev.current_index;

  // retry in case of racing writes to the bucket instance metadata
  static constexpr auto max_retries = 10;
  int tries = 0;
  int ret = 0;
  // 每次冲突重读后都要重新设置准备写入的阶段。
  do {
    // update resharding state
    // 此时只改变桶布局中的阶段，实际阻塞源片在元数据写成功之后。
    bucket_info.layout.resharding = rgw::BucketReshardState::InProgress;

    if (ret = fault.check("change_reshard_state");
        ret == 0) { // no fault injected, write the bucket instance metadata
      // 先持久化阶段变化，随后才更新各源片状态。
      ret = store->getRados()->put_bucket_instance_info(bucket_info, false,
                                                        real_time(), &bucket_attrs, dpp, y, store->ctl()->bucket);
    } else if (ret == -ECANCELED) {
      fault.clear(); // clear the fault so a retry can succeed
    }

    // 写入版本过期时必须重新验证阶段。
    if (ret == -ECANCELED) {
      // racing write detected, read the latest bucket info and try again
      // 同时重读属性，避免覆盖与迁移无关的并发修改。
      int ret2 = store->getRados()->get_bucket_instance_info(
          bucket_info.bucket, bucket_info,
          nullptr, &bucket_attrs, y, dpp);
      // 无法确认最新状态时停止重试并报告读取错误。
      if (ret2 < 0) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to read "
            "bucket info: " << cpp_strerror(ret2) << dendl;
        ret = ret2;
        break;
      }

      // check that we're still in the reshard state we started in
      // 只有仍在记录变化且源代次未变才重试，这里没有比较目标代次。
      if (bucket_info.layout.resharding != rgw::BucketReshardState::InLogrecord ||
          bucket_info.layout.current_index != current) {
        ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " raced with "
            "another reshard" << dendl;
        break;
      }
    }
    ++tries;
  } while (ret == -ECANCELED && tries < max_retries);

  // 阶段发布失败时恢复原布局并尽力解除源片限制。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to commit "
        "target index layout: " << cpp_strerror(ret) << dendl;

    bucket_info.layout = std::move(prev); // restore in-memory layout

    // unblock writes to the current index shard objects
    // 将原索引恢复为正常写入状态。
    int ret2 = store->svc()->bi_rados->set_reshard_status(
        dpp, y, bucket_info, cls_rgw_reshard_status::NOT_RESHARDING);
    // 解除限制失败只告警，返回值仍指向先前的发布错误。
    if (ret2 < 0) {
      ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " failed to unblock "
          "writes to current index objects: " << cpp_strerror(ret2) << dendl;
      // non-fatal error
    }
    return ret;
  }

  if (ret = fault.check("block_writes");
      ret == 0) { // no fault injected, block writes to the current index shards
    // 在当前索引对象上阻塞写入，防止回放时继续产生增量。
    ret = store->svc()->bi_rados->set_reshard_status(
        dpp, y, bucket_info, cls_rgw_reshard_status::IN_PROGRESS);
  }

  // 阻塞失败时不能开始回放，尝试撤销目标布局。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to pause "
        "writes to the current index: " << cpp_strerror(ret) << dendl;
    // clean up the target layout (ignore errors)
    // 回退结果不替代阻塞写入的错误。
    revert_target_layout(store, bucket_info, bucket_attrs, fault, dpp, y);
    return ret;
  }

  return 0;
} // change_reshard_state

// 取消时优先恢复当前索引服务，再清理未提交的新代次。
static int cancel_reshard(rgw::sal::RadosStore* store,
                          RGWBucketInfo& bucket_info,
			  std::map<std::string, bufferlist>& bucket_attrs,
                          ReshardFaultInjector& fault,
                          const DoutPrefixProvider *dpp, optional_yield y)
{
  // unblock writes to the current index shard objects
  // 清除源片上的记录或阻塞状态。
  int ret = store->svc()->bi_rados->set_reshard_status(
      dpp, y, bucket_info, cls_rgw_reshard_status::NOT_RESHARDING);
  // 恢复源片失败仍会继续尝试清理目标。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " failed to unblock "
        "writes to current index objects: " << cpp_strerror(ret) << dendl;
    ret = 0; // non-fatal error
  }

  // 已无目标就结束，否则把撤销元数据的结果交给调用者。
  if (bucket_info.layout.target_index) {
    return revert_target_layout(store, bucket_info, bucket_attrs, fault, dpp, y);
  }
  // there is nothing to revert
  return 0;
} // cancel_reshard

// 将新索引与新一代桶日志一起写入桶实例，使后续读取看到一致的布局。
static int commit_target_layout(rgw::sal::RadosStore* store,
                                RGWBucketInfo& bucket_info,
                                std::map<std::string, bufferlist>& bucket_attrs,
                                ReshardFaultInjector& fault,
                                const DoutPrefixProvider *dpp, optional_yield y)
{
  auto& layout = bucket_info.layout;
  // 日志代次从历史末项递增，不能直接用索引代号代替。
  const auto next_log_gen = layout.logs.empty() ? 1 :
      layout.logs.back().gen + 1;
  // capture the previous bilog backend type before any clear so we can
  // preserve it on the new generation.
  // 清理历史前记住是否已用独立的先进先出日志。
  const bool is_fifo = !layout.logs.empty() &&
      layout.logs.back().layout.type == rgw::BucketLogType::FIFO;

  // 区域不需要记录同步数据时可丢弃旧日志布局。
  if (!store->svc()->zone->need_to_log_data()) {
    // if we're not syncing data, we can drop any existing logs
    layout.logs.clear();
  }

  // use the new index layout as current
  // 只有准备好的目标才能接替当前索引。
  ceph_assert(layout.target_index);
  // 在内存中切换当前代，同时撤下目标并结束迁移状态。
  layout.current_index = std::move(*layout.target_index);
  layout.target_index = std::nullopt;
  layout.resharding = rgw::BucketReshardState::None;

  // add the new log generation. InIndex buckets are upgraded to FIFO on reshard
  // unless the config has been explicitly set to 'inindex' to opt out
  // 读取新日志后端偏好，已有独立日志的桶保持原类型。
  const bool want_fifo =
    (store->ctx()->_conf.get_val<std::string>("rgw_default_bucket_bilog_type") == "fifo");
  // 历史为独立日志或需要同步且配置选择独立日志时创建对应新代。
  if (is_fifo || (want_fifo && store->svc()->zone->need_to_log_data())) {
    layout.logs.push_back(fifo_log_layout_from_index(next_log_gen, layout.current_index));
  } else {
    // 其他情况把新日志绑定到新索引对象。
    layout.logs.push_back(log_layout_from_index(next_log_gen, layout.current_index));
  }

  int ret = fault.check("commit_target_layout");
  if (ret == 0) { // no fault injected, write the bucket instance metadata
    // 此次实例写才发布布局切换，版本冲突由外层重读后处理。
    ret = store->getRados()->put_bucket_instance_info(
        bucket_info, false, real_time(), &bucket_attrs, dpp, y, store->ctl()->bucket);
  } else if (ret == -ECANCELED) {
    fault.clear(); // clear the fault so a retry can succeed
  }
  return ret;
} // commit_target_layout

// 提交布局后触发旧日志同步，并按剩余日志引用决定能否回收旧索引。
static int commit_reshard(rgw::sal::RadosStore* store,
                          RGWBucketInfo& bucket_info,
			  std::map<std::string, bufferlist>& bucket_attrs,
                          ReshardFaultInjector& fault,
                          const DoutPrefixProvider *dpp, optional_yield y)
{
  // 旧布局既用于冲突校验，也提供提交后需要通知的旧日志分片。
  auto prev = bucket_info.layout; // make a copy for cleanup

  // retry in case of racing writes to the bucket instance metadata
  static constexpr auto max_retries = 10;
  int tries = 0;
  int ret = 0;
  // 仅版本冲突进入有界重试，每次从重读的布局重新构造新代。
  do {
    // 尝试一次包含索引和日志历史的实例更新。
    ret = commit_target_layout(store, bucket_info, bucket_attrs, fault, dpp, y);
    // 冲突时本地布局已被修改，不能直接再次提交。
    if (ret == -ECANCELED) {
      // racing write detected, read the latest bucket info and try again
      // 重新加载实例、属性和版本信息。
      int ret2 = store->getRados()->get_bucket_instance_info(
          bucket_info.bucket, bucket_info,
          nullptr, &bucket_attrs, y, dpp);
      // 重读失败时保留读取错误，转入恢复旧布局路径。
      if (ret2 < 0) {
        ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to read "
            "bucket info: " << cpp_strerror(ret2) << dendl;
        ret = ret2;
        break;
      }

      // check that we're still in the reshard state we started in
      // 阶段已变说明原提交前提消失，直接退出以免干扰其他清理者。
      if (bucket_info.layout.resharding != rgw::BucketReshardState::InProgress) {
        ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " raced with "
            "reshard cancel" << dendl;
        return -ECANCELED; // whatever canceled us already did the cleanup
      }
      // 两个索引代次都必须与提交前相同，避免发布另一轮的目标。
      if (bucket_info.layout.current_index != prev.current_index ||
          bucket_info.layout.target_index != prev.target_index) {
        ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " raced with "
            "another reshard" << dendl;
        return -ECANCELED; // whatever canceled us already did the cleanup
      }

      // 用最新通过校验的布局保留并发更新过的日志历史。
      prev = bucket_info.layout; // update the copy
    }
    ++tries;
  } while (ret == -ECANCELED && tries < max_retries);

  // 普通失败或重试耗尽时撤回本地切换，尝试恢复源片写入。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " failed to commit "
        "target index layout: " << cpp_strerror(ret) << dendl;

    // 先还原旧代指向，确保接下来的状态更新落在源片。
    bucket_info.layout = std::move(prev); // restore in-memory layout

    // unblock writes to the current index shard objects
    // 清除源索引的写入限制，此处没有删除目标对象。
    int ret2 = store->svc()->bi_rados->set_reshard_status(
        dpp, y, bucket_info, cls_rgw_reshard_status::NOT_RESHARDING);
    // 解封错误仅告警，不覆盖提交失败原因。
    if (ret2 < 0) {
      ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " failed to unblock "
          "writes to current index objects: " << cpp_strerror(ret2) << dendl;
      // non-fatal error
    }
    return ret;
  }

  // 只有区域需记录数据、存在旧日志且旧索引为普通类型时才通知同步端。
  if (store->svc()->zone->need_to_log_data() && !prev.logs.empty() &&
      prev.current_index.layout.type == rgw::BucketIndexType::Normal) {
    // write a datalog entry for each shard of the previous generation's bilog.
    // triggering sync on the old shards will force them to detect the
    // end-of-log for that generation, and eventually transition to the next.
    // use the log layout's own shard count (not the index's): FIFO-backed
    // logs use an independent shard count that can differ from the index.
    // 按上一代日志自身的片数枚举，独立日志和桶索引的片数可以不同。
    for (uint32_t shard_id = 0; shard_id < rgw::num_shards(prev.logs.back()); ++shard_id) {
      // This null_yield can stay, for now, since we're in our own thread
      // 为旧代各片写数据变更日志，促使同步端读到代末并转向下一代。
      ret = store->svc()->datalog_rados->add_entry(dpp, bucket_info, prev.logs.back(), shard_id,
						   null_yield);
      // 通知失败不撤销已提交的桶布局，继续尝试其余片。
      if (ret < 0) {
        ldpp_dout(dpp, 1) << "WARNING: failed writing data log (bucket_info.bucket="
        << bucket_info.bucket << ", shard_id=" << shard_id << "of generation="
        << prev.logs.back().gen << ")" << dendl;
      } // datalog error is not fatal
    }
  }

  // check whether the old index objects are still needed for bilogs
  const auto& logs = bucket_info.layout.logs;
  // 遍历提交后保留的全部日志，寻找仍依附旧索引的代次。
  auto log = std::find_if(logs.begin(), logs.end(),
      [&prev] (const rgw::bucket_log_layout_generation& log) {
        // 只有内嵌日志且引用的索引代号匹配，才需要保留旧索引对象。
        return log.layout.type == rgw::BucketLogType::InIndex
            && log.layout.in_index.gen == prev.current_index.gen;
      });
  // 找不到引用才可清理，独立日志本身不要求保留旧索引。
  if (log == logs.end()) {
    // delete the index objects (ignore errors)
    // 清理失败不改变已经成功的元数据提交结果。
    store->svc()->bi->clean_index(dpp, y, bucket_info, prev.current_index);
  }
  return 0;
} // commit_reshard

// 供已协调好桶锁的恢复路径复用取消逻辑，此接口本身不取锁。
int RGWBucketReshard::clear_resharding(rgw::sal::RadosStore* store,
                                       RGWBucketInfo& bucket_info,
				       std::map<std::string, bufferlist>& bucket_attrs,
                                       const DoutPrefixProvider* dpp, optional_yield y)
{
  ReshardFaultInjector no_fault;
  // 直接对调用者提供的桶信息和属性执行恢复。
  return cancel_reshard(store, bucket_info, bucket_attrs, no_fault, dpp, y);
}

// 显式取消先与同一桶的重分片执行者互斥。
int RGWBucketReshard::cancel(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 取不到桶锁时不能代替仍在执行的迁移做清理。
  int ret = reshard_lock.lock(dpp);
  if (ret < 0) {
    return ret;
  }

  // 只接受阻塞或记录增量两个活动阶段。
  if (bucket_info.layout.resharding != rgw::BucketReshardState::InProgress &&
      bucket_info.layout.resharding != rgw::BucketReshardState::InLogrecord) {
    ldpp_dout(dpp, -1) << "ERROR: bucket is not resharding" << dendl;
    ret = -EINVAL;
  } else {
    // 复用解封源片和撤销目标的清理流程。
    ret = clear_resharding(store, bucket_info, bucket_attrs, dpp, y);
  }

  // 阶段无效与清理完成都在返回前释放桶锁。
  reshard_lock.unlock();
  return ret;
}

// 为给定对象设置独占租期和识别持有者的随机标识。
RGWBucketReshardLock::RGWBucketReshardLock(rgw::sal::RadosStore* _store,
					   const std::string& reshard_lock_oid,
					   bool _ephemeral) :
  store(_store),
  lock_oid(reshard_lock_oid),
  ephemeral(_ephemeral),
  internal_lock(reshard_lock_name)
{
  // 桶锁和队列片锁都从配置读取以秒计的租期。
  const int lock_dur_secs = store->ctx()->_conf.get_val<uint64_t>(
    "rgw_reshard_bucket_lock_duration");
  duration = std::chrono::seconds(lock_dur_secs);

#define COOKIE_LEN 16
  char cookie_buf[COOKIE_LEN + 1];
  // 随机生成本次锁对象的标识并补上字符串结束符。
  gen_rand_alphanumeric(store->ctx(), cookie_buf, sizeof(cookie_buf) - 1);
  cookie_buf[COOKIE_LEN] = '\0';

  // 首次获取、续租和解锁复用同一个持有者标识。
  internal_lock.set_cookie(cookie_buf);
  internal_lock.set_duration(duration);
}

// 在重分片池按对象名竞争独占租约。
int RGWBucketReshardLock::lock(const DoutPrefixProvider *dpp) {
  // 初次获取允许新建租约，清除先前续租留下的限制。
  internal_lock.set_must_renew(false);

  int ret;
  // 桶级互斥使用临时锁对象，队列片本身还保存任务，使用普通锁。
  if (ephemeral) {
    ret = internal_lock.lock_exclusive_ephemeral(&store->getRados()->reshard_pool_ctx,
						 lock_oid);
  } else {
    ret = internal_lock.lock_exclusive(&store->getRados()->reshard_pool_ctx, lock_oid);
  }

  // 忙表示其他执行者持有租约，本次不启动迁移。
  if (ret == -EBUSY) {
    ldout(store->ctx(), 0) << "INFO: RGWReshardLock::" << __func__ <<
      " found lock on " << lock_oid <<
      " to be held by another RGW process; skipping for now" << dendl;
    return ret;
  // 其他取锁错误同样上报，不启动本地续租计时。
  } else if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: RGWReshardLock::" << __func__ <<
      " failed to acquire lock on " << lock_oid << ": " <<
      cpp_strerror(-ret) << dendl;
    return ret;
  }

  // 仅在确认取得锁后按单调时钟安排续租。
  reset_time(Clock::now());

  return 0;
}

// 用原持有者标识释放指定对象上的锁。
void RGWBucketReshardLock::unlock() {
  int ret = internal_lock.unlock(&store->getRados()->reshard_pool_ctx, lock_oid);
  // 解锁失败只记录，调用者的业务结果不会因此改变。
  if (ret < 0) {
    ldout(store->ctx(), 0) << "WARNING: RGWBucketReshardLock::" << __func__ <<
      " failed to drop lock on " << lock_oid << " ret=" << ret << dendl;
  }
}

// 只延长原有租约，防止失锁后重新抢到锁却沿用旧进度。
int RGWBucketReshardLock::renew(const Clock::time_point& now) {
  // 要求服务端确认同一持有者的租约仍在。
  internal_lock.set_must_renew(true);
  int ret;
  // 保持与首次获取一致的临时或普通锁类型。
  if (ephemeral) {
    ret = internal_lock.lock_exclusive_ephemeral(&store->getRados()->reshard_pool_ctx,
						 lock_oid);
  } else {
    ret = internal_lock.lock_exclusive(&store->getRados()->reshard_pool_ctx, lock_oid);
  }
  // 续租失败立即上报，不移动下一次续租时间。
  if (ret < 0) { /* expired or already locked by another processor */
    std::stringstream error_s;
    // 找不到原锁可能表示租约已过期或未曾取得。
    if (-ENOENT == ret) {
      error_s << "ENOENT (lock expired or never initially locked)";
    } else {
      error_s << ret << " (" << cpp_strerror(-ret) << ")";
    }
    ldout(store->ctx(), 5) << __func__ << "(): failed to renew lock on " <<
      lock_oid << " with error " << error_s.str() << dendl;
    return ret;
  }
  // 成功后恢复普通取锁模式。
  internal_lock.set_must_renew(false);

  // 用调用者本轮采样的单调时间重新计算续租阈值。
  reset_time(now);
  ldout(store->ctx(), 20) << __func__ << "(): successfully renewed lock on " <<
    lock_oid << dendl;

  return 0;
}

// 以桶锁的半租期为检查点，按外层锁、桶锁的顺序续租。
int RGWBucketReshard::renew_lock_if_needed(const DoutPrefixProvider *dpp) {
  int ret = 0;
  Clock::time_point now = Clock::now();
  // 未到阈值时省去两次可能的远程操作。
  if (reshard_lock.should_renew(now)) {
    // assume outer locks have timespans at least the size of ours, so
    // can call inside conditional
    // 只有调用者传入外层锁时才代为续租。
    if (outer_reshard_lock) {
      ret = outer_reshard_lock->renew(now);
      // 外层失锁立即结束，不再延长桶锁。
      if (ret < 0) {
        return ret;
      }
    }
    // 桶锁续租失败将终止当前复制或使阶段收尾失败。
    ret = reshard_lock.renew(now);
    // 桶锁延长失败时将错误传回复制循环，避免继续沿用旧租期。
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "Error renewing bucket lock: " << ret << dendl;
      return ret;
    }
  }
  return 0;
}

// 以目标布局重新计算键的落点，不能沿用源分片序号。
int RGWBucketReshard::calc_target_shard(const RGWBucketInfo& bucket_info, const rgw_obj_key& key,
                                        int& shard, const DoutPrefixProvider *dpp) {
  int target_shard_id, ret;

  rgw_obj obj(bucket_info.bucket, key);
  RGWMPObj mp;
  // 只有可解析的分段上传元数据才改用主对象的散列来源。
  if (key.ns == RGW_OBJ_NS_MULTIPART && mp.from_meta(key.name)) {
    // place the multipart .meta object on the same shard as its head object
    // 让同一次上传的元数据与最终对象落到相同目标片。
    obj.index_hash_source = mp.get_key();
  }
  // 将目标布局和选定的散列键交给存储层计算片号。
  ret = store->getRados()->get_target_shard_id(bucket_info.layout.target_index->layout.normal,
                obj.get_hash_object(), &target_shard_id);
  // 计算出错不能使用未确定的目标下标。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: get_target_shard_id() returned ret=" << ret << dendl;
    return ret;
  }
  // 将非正片号归入零号写入器，兼容单片表示。
  shard = (target_shard_id > 0 ? target_shard_id : 0);

  return 0;
}

// 逐源片分页读取全量索引或迁移增量，按目标布局重新分发。
int RGWBucketReshard::reshard_process(const rgw::bucket_index_layout_generation& current,
                                      int& max_op_entries,
                                      BucketReshardManager& target_shards_mgr,
                                      bool verbose_json_out,
                                      ostream *out,
                                      Formatter *formatter, rgw::BucketReshardState reshard_stage,
                                      const DoutPrefixProvider *dpp, optional_yield y)
{
  list<rgw_cls_bi_entry> entries;

  string stage;
  bool process_log = false;
  // 传入的阶段选择读取内容和写入计量方式，降级时可与桶状态不同。
  switch (reshard_stage) {
  // 全量阶段读取现有索引，由目标写入器累计分类统计。
  case rgw::BucketReshardState::InLogrecord:
    stage = "inventory";
    process_log = false;
    break;
  // 增量阶段读取源片迁移日志，写入时需要核对已复制的键。
  case rgw::BucketReshardState::InProgress:
    stage = "inc";
    process_log = true;
    break;
  // 未识别阶段无法决定数据来源，拒绝启动扫描。
  default:
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << " unknown reshard stage" << dendl;
    return -EINVAL;
  }
  stage.append("_entries");
  if (verbose_json_out) {
    formatter->open_array_section(stage);
  }

  uint64_t stage_entries = 0;
  stage.append(":");
  if (!verbose_json_out && out) {
    (*out) << "start time: " << real_clock::now() << std::endl;
    (*out) << stage;
  }

  // 扫描范围取自旧索引，写入器数量则由目标布局决定。
  const uint32_t num_source_shards = rgw::num_shards(current.layout.normal);
  string marker;
  // 每片独立分页，首轮强制发起一次列举。
  for (uint32_t i = 0; i < num_source_shards; ++i) {
    bool is_truncated = true;
    // 换片后清空位置，上一片的键不能作为本片起点。
    marker.clear();
    const std::string null_object_filter; // empty string since we're not filtering by object
    // 只有本页报告截断时才继续同一源片。
    while (is_truncated) {
      // 清空前一页结果，目标写入器已经复制所需条目。
      entries.clear();

      // 传入空对象过滤条件，按阶段读取当前片的全部键或增量。
      int ret = store->getRados()->bi_list(dpp, bucket_info, i, null_object_filter,
                                           marker, max_op_entries, &entries,
                                           &is_truncated, process_log, y);
      // 源片不存在时仅结束该片分页，继续下一片。
      if (ret == -ENOENT) {
        ldpp_dout(dpp, 1) << "WARNING: " << __func__ << " failed to find shard "
            << i << ", skipping" << dendl;
        // break out of the is_truncated loop and move on to the next shard
        break;
      // 其他读取错误终止整个阶段，不能把部分结果当作完整索引。
      } else if (ret < 0) {
        derr << "ERROR: bi_list(): " << cpp_strerror(-ret) << dendl;
        return ret;
      }

      // 逐条更新源游标，再判断能否写到目标布局。
      for (auto iter = entries.begin(); iter != entries.end(); ++iter) {
        rgw_cls_bi_entry& entry = *iter;
        if (verbose_json_out) {
          formatter->open_object_section("entry");

          encode_json("shard_id", i, formatter);
          encode_json("num_entry", stage_entries, formatter);
          encode_json("entry", entry, formatter);
        }
        stage_entries++;

        // 用原始索引键续页，即使后面跳过异常项也能越过它。
        marker = entry.idx;

        cls_rgw_obj_key cls_key;
        RGWObjCategory category;
        rgw_bucket_category_stats stats;
        // 同时取得对象身份和分类统计，返回值只决定是否计量。
        bool account = entry.get_info(&cls_key, &category, &stats);
        rgw_obj_key key(cls_key);
        // 空键的逻辑头属于历史异常项，跳过它但保留已推进的游标。
        if (entry.type == BIIndexType::OLH && key.empty()) {
          // bogus entry created by https://tracker.ceph.com/issues/46456
          // to fix, skip so it doesn't get include in the new bucket instance
          stage_entries--;
          ldpp_dout(dpp, 10) << "Dropping entry with empty name, idx=" << marker << dendl;
          continue;
        }

        int shard_index;
        // 按对象键及目标片数重新散列，分段上传另有同片规则。
        ret = calc_target_shard(bucket_info, key, shard_index, dpp);
        // 无法定位目标时中止，不能任意塞进零号片。
        if (ret < 0) {
          return ret;
        }

        // 将条目与计量信息交给目标片，满批可能立即触发异步写。
        ret = target_shards_mgr.add_entry(shard_index, entry, account,
                  category, stats, process_log);
        // 本批提交或先前异步写回收失败都会停止源扫描。
        if (ret < 0) {
          return ret;
        }

        // 处理完一条后检查租期，长时间读取和等待期间没有独立续租线程。
        ret = renew_lock_if_needed(dpp);
        // 续租失败后不再向目标追加新条目。
        if (ret < 0) {
          return ret;
        }

        if (verbose_json_out) {
          formatter->close_section();
          formatter->flush(*out);
        } else if (out && !(stage_entries % 1000)) {
          (*out) << " " << stage_entries;
        }
      } // entries loop
    }
  }

  if (verbose_json_out) {
    formatter->close_section();
    formatter->flush(*out);
  } else if (out) {
    (*out) << " " << stage_entries << std::endl;
    (*out) << "end time: " << real_clock::now() << std::endl;
  }

  // 所有源片读完仍须提交尾批并确认异步结果。
  int ret = target_shards_mgr.finish(process_log, this, dpp);
  // 收尾失败在此统一转换为输入输出错误，不能继续切换阶段。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to reshard: " << ret << dendl;
    return -EIO;
  }

  return 0;
}

// 根据源片能否记录并发变化，选择两阶段迁移或全程阻塞复制。
int RGWBucketReshard::do_reshard(const rgw::bucket_index_layout_generation& current,
                                 const rgw::bucket_index_layout_generation& target,
                                 int max_op_entries, // max num to process per op
                                 bool support_logrecord,
				 bool verbose,
				 ostream *out,
				 Formatter *formatter,
                                 ReshardFaultInjector& fault,
                                 const DoutPrefixProvider *dpp, optional_yield y)
{
  if (out) {
    (*out) << "tenant: " << bucket_info.bucket.tenant << std::endl;
    (*out) << "bucket name: " << bucket_info.bucket.name << std::endl;
  }

  // 每次请求的条目上限必须为正才能分页推进。
  if (max_op_entries <= 0) {
    ldpp_dout(dpp, 0) << __func__ <<
      ": can't reshard, non-positive max_op_entries" << dendl;
    return -EINVAL;
  }

  // 两阶段复用同一组目标写入器，各阶段末分别排空请求。
  BucketReshardManager target_shards_mgr(dpp, store, bucket_info, target);

  bool verbose_json_out = verbose && (formatter != nullptr) && (out != nullptr);

  // 支持记录变化时先复制存量，待阻塞写入后再追平增量。
  if (support_logrecord) {
    // a log is written to shard going with client op at this state
    ceph_assert(bucket_info.layout.resharding == rgw::BucketReshardState::InLogrecord);
    // 第一次扫描普通索引，此时源片仍可接收并记录客户端修改。
    int ret = reshard_process(current, max_op_entries, target_shards_mgr, verbose_json_out, out,
                              formatter, bucket_info.layout.resharding, dpp, y);
    // 全量写未完成就退出，不进入阻塞和回放阶段。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ << ": failed in logrecord state of reshard ret = " << ret << dendl;
      return ret;
    }

    // 先发布阶段变化并阻塞源片写入，固定要回放的变化集合。
    ret = change_reshard_state(store, bucket_info, bucket_attrs, fault, dpp, y);
    // 切换失败交给外层取消，不能把仍在变化的日志当作最终结果。
    if (ret < 0) {
      return ret;
    }

    // block the client op and complete the resharding
    ceph_assert(bucket_info.layout.resharding == rgw::BucketReshardState::InProgress);
    // 第二次仅回放重分片日志，更新已复制的键并修正统计。
    ret = reshard_process(current, max_op_entries, target_shards_mgr, verbose_json_out, out,
			  formatter, bucket_info.layout.resharding, dpp, y);
    // 回放失败不允许把目标布局提升为当前布局。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ << ": failed in progress state of reshard ret = " << ret << dendl;
      return ret;
    }
  } else {
    // setting InProgress state, but doing InLogrecord state
    ceph_assert(bucket_info.layout.resharding == rgw::BucketReshardState::InProgress);
    // 降级时源片已经阻塞，传入记录阶段枚举仅为选择全量读取。
    int ret = reshard_process(current, max_op_entries, target_shards_mgr, verbose_json_out, out,
                              formatter, rgw::BucketReshardState::InLogrecord, dpp, y);
    // 单阶段复制出错也由执行入口统一取消。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << __func__ << ": failed in logrecord state of reshard ret = " << ret << dendl;
      return ret;
    }
  }
  return 0;
} // RGWBucketReshard::do_reshard

// 向桶索引服务查询各分片的重分片状态，供调用方检查源片标志。
int RGWBucketReshard::get_status(const DoutPrefixProvider *dpp, optional_yield y,
                                 list<cls_rgw_bucket_instance_entry> *status)
{
  return store->svc()->bi_rados->get_reshard_status(dpp, y, bucket_info, status);
}

// 在桶实例租约内依次更新任务、准备目标、复制索引并提交布局。
int RGWBucketReshard::execute(int num_shards,
                              ReshardFaultInjector& fault,
                              int max_op_entries,  // max num to process per op
			      const cls_rgw_reshard_initiator initiator,
                              const DoutPrefixProvider *dpp,
			      optional_yield y,
                              bool verbose,
			      ostream *out,
                              Formatter *formatter,
                              RGWReshard* reshard_log)
{
  // take a reshard lock on the bucket
  // 桶锁协调后台迁移、显式取消和写请求触发的恢复。
  int ret = reshard_lock.lock(dpp);
  // 没有取得所有权就直接退出，不改队列或布局。
  if (ret < 0) {
    return ret;
  }

  // TODO: release the lock when purging the old index shards or
  // unsucessful new index shards
  // 作用域守卫覆盖后续所有早退，包括清理和提交失败。
  auto unlock = make_scope_guard([this] { reshard_lock.unlock(); });

  const utime_t start_time = ceph_clock_now();
  const auto current_num_shards =
    rgw::num_shards(bucket_info.layout.current_index);

  // NB: if this reshard is a result of a radosgw-admin rather than
  // initiated by a radosgw daemon, then the perf counters will not
  // have been created, and these both will be nullptrs
  auto counters =
    rgw::bucket_reshard_counters::get(bucket_info.bucket.name,
                                      bucket_info.bucket.tenant);

  if (perfcounter) {
    perfcounter->inc(l_rgw_bucket_reshard_active, 1);
    perfcounter->inc(l_rgw_bucket_reshard_active_shard_count,
                     current_num_shards);
    perfcounter->set(l_rgw_bucket_reshard_start_time, start_time.sec());
  }
  if (counters) {
    counters->inc(l_rgw_bucket_reshard_per_bucket_active_shard_count,
                  current_num_shards);
    counters->set(l_rgw_bucket_reshard_per_bucket_start_time,
                  start_time.sec());
  }

  auto perf_counter_failure_complete = [counters, current_num_shards]() {
    const auto fail_time = ceph_clock_now().sec();
    if (perfcounter) {
      perfcounter->dec(l_rgw_bucket_reshard_active, 1);
      perfcounter->dec(l_rgw_bucket_reshard_active_shard_count,
                       current_num_shards);
      perfcounter->inc(l_rgw_bucket_reshard_failed, 1);
      perfcounter->set(l_rgw_bucket_reshard_failed_end_time, fail_time);
    }
    if (counters) {
      counters->dec(l_rgw_bucket_reshard_per_bucket_active_shard_count,
                    current_num_shards);
      counters->inc(l_rgw_bucket_reshard_per_bucket_failed, 1);
      counters->set(l_rgw_bucket_reshard_per_bucket_failed_end_time,
                    fail_time);
    }
  };

  // 只有队列调用者提供日志对象时才重新读取并更新任务。
  if (reshard_log) {
    ret = reshard_log->update(dpp, bucket_info, initiator, y);
    // 任务已不可读或回写失败时尚未创建迁移目标。
    if (ret < 0) {
      perf_counter_failure_complete();
      return ret;
    }
  }

  // 默认尝试记录并发变化，初始化可将其降级为阻塞模式。
  bool support_logrecord = true;
  // prepare the target index and add its layout the bucket info
  // 创建并发布目标，设置源片状态，返回实际可用模式。
  ret = init_reshard(store, bucket_info, bucket_attrs, fault, num_shards,
                     support_logrecord, dpp, y);
  // 初始化错误直接返回，下面的统一取消仅覆盖复制阶段。
  if (ret < 0) {
    perf_counter_failure_complete();
    return ret;
  }

  if (ret = fault.check("do_reshard");
      ret == 0) { // no fault injected, do the reshard
    // 以现有索引为源、已发布的目标为目的执行迁移。
    ret = do_reshard(bucket_info.layout.current_index,
                     *bucket_info.layout.target_index,
                     max_op_entries, support_logrecord,
                     verbose, out, formatter, fault, dpp, y);
  }

  // 复制或回放失败优先恢复旧索引的写入能力。
  if (ret < 0) {
    // 尝试清除目标和迁移日志，保留原始迁移错误。
    cancel_reshard(store, bucket_info, bucket_attrs, fault, dpp, y);
    perf_counter_failure_complete();

    ldpp_dout(dpp, 1) << __func__ << " INFO: reshard of bucket \""
        << bucket_info.bucket.name << "\" canceled due to errors" << dendl;
    return ret;
  }

  // 所有写批次确认后才切换桶布局并通知同步端。
  ret = commit_reshard(store, bucket_info, bucket_attrs, fault, dpp, y);
  // 提交失败按提交函数的恢复结果退出，不再次执行复制阶段的取消。
  if (ret < 0) {
    perf_counter_failure_complete();
    return ret;
  }

  const auto succeed_time = ceph_clock_now();
  if (perfcounter) {
    perfcounter->dec(l_rgw_bucket_reshard_active, 1);
    perfcounter->dec(l_rgw_bucket_reshard_active_shard_count,
                     current_num_shards);
    perfcounter->inc(l_rgw_bucket_reshard_ok, 1);
    perfcounter->set(l_rgw_bucket_reshard_ok_end_time,
                     succeed_time.sec());
    perfcounter->tinc(l_rgw_bucket_reshard_ok_time_avg,
                      succeed_time - start_time);
  }
  if (counters) {
    counters->dec(l_rgw_bucket_reshard_per_bucket_active_shard_count,
                  current_num_shards);
    counters->inc(l_rgw_bucket_reshard_per_bucket_ok, 1);
    counters->set(l_rgw_bucket_reshard_per_bucket_ok_end_time,
                  succeed_time.sec());
    counters->tinc(l_rgw_bucket_reshard_per_bucket_ok_time_avg,
                      succeed_time - start_time);
  }

  ldpp_dout(dpp, 1) << __func__ << " INFO: reshard of bucket \"" <<
    bucket_info.bucket.name << "\" from " <<
    current_num_shards << " shards to " << num_shards <<
    " shards completed successfully" << dendl;

  return 0;
} // execute

// 按区域是否记录同步数据和桶日志历史长度决定能否启动下一轮。
bool RGWBucketReshard::should_zone_reshard_now(const RGWBucketInfo& bucket,
					       const RGWSI_Zone* zone_svc)
{
  // 无需记录数据时直接放行，否则已有四代日志就须等待历史裁剪。
  return !zone_svc->need_to_log_data() ||
    bucket.layout.logs.size() < max_bilog_history;
}


// 创建重分片任务队列访问器，扫描范围固定为构造时的配置值。
RGWReshard::RGWReshard(rgw::sal::RadosStore* _store, bool _verbose, ostream *_out,
                       Formatter *_formatter) :
  store(_store), instance_lock(bucket_instance_lock_name),
  verbose(_verbose), out(_out), formatter(_formatter)
{
  // 该数量控制任务散列与后台遍历，和桶索引片数相互独立。
  num_logshards = store->ctx()->_conf.get_val<uint64_t>("rgw_reshard_num_logs");
}

// 任务分片按租户与桶名选择，桶实例变化不改变路由。
string RGWReshard::get_logshard_key(const string& tenant,
				    const string& bucket_name)
{
  // 即使没有租户也保留分隔符，读写双方必须构造相同字符串。
  return tenant + ":" + bucket_name;
}

#define MAX_RESHARD_LOGSHARDS_PRIME 7877

// 把同一租户下同名桶的任务映射到固定队列对象。
void RGWReshard::get_bucket_logshard_oid(const string& tenant, const string& bucket_name, string *oid)
{
  // 先构造与实例标识无关的散列输入。
  string key = get_logshard_key(tenant, bucket_name);

  // 计算原始散列，再将低八位混入高八位。
  uint32_t sid = ceph_str_hash_linux(key.c_str(), key.size());
  uint32_t sid2 = sid ^ ((sid & 0xFF) << 24);
  // 先按固定素数取模，再按配置片数取模，要求队列片数非零。
  sid = sid2 % MAX_RESHARD_LOGSHARDS_PRIME % num_logshards;

  // 用统一命名规则定位队列所在对象。
  get_logshard_oid(int(sid), oid);
}

// 将调整请求写入重分片池，动态缩容保留已有任务的时间起点。
int RGWReshard::add(const DoutPrefixProvider *dpp, cls_rgw_reshard_entry& entry, optional_yield y)
{
  // 区域禁止重分片时直接返回成功，不产生队列记录。
  if (!store->svc()->zone->can_reshard()) {
    ldpp_dout(dpp, 20) << __func__ << " Resharding is disabled"  << dendl;
    return 0;
  }

  string logshard_oid;

  // 根据任务中的租户和桶名选择队列片。
  get_bucket_logshard_oid(entry.tenant, entry.bucket_name, &logshard_oid);

  librados::ObjectWriteOperation op;

  // if this is dynamic resharding and we're reducing, we don't want
  // to overwrite an existing entry in order to not interfere with the
  // reshard reduction wait period
  // 仅动态发起且目标片数更少时禁止覆盖已有记录。
  const bool create_only =
    entry.initiator == cls_rgw_reshard_initiator::Dynamic &&
    entry.new_num_shards < entry.old_num_shards;

  // 把仅创建限制交给对象类执行，避免先读后写的竞争。
  cls_rgw_reshard_add(op, entry, create_only);

  // 向任务所在片提交写操作，返回值只涉及入队。
  int ret = rgw_rados_operate(dpp, store->getRados()->reshard_pool_ctx, logshard_oid, std::move(op), y);
  // 动态缩容已存在时沿用旧任务，不重新计算等待起点。
  if (create_only && ret == -EEXIST) {
    ldpp_dout(dpp, 20) <<
      "INFO: did not write reshard queue entry for oid=" <<
      logshard_oid << " tenant=" << entry.tenant << " bucket=" <<
      entry.bucket_name <<
      ", because it's a dynamic reshard reduction and an entry for that "
      "bucket already exists" << dendl;
    // this is not an error so just fall through
  // 其他写错误原样上报，不能当作已有任务处理。
  } else if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to add entry to reshard log, oid=" <<
      logshard_oid << " tenant=" << entry.tenant << " bucket=" <<
      entry.bucket_name << dendl;
    return ret;
  }
  return 0;
}

// 在开始迁移前读回队列中的任务，再沿用正常入队规则写回。
int RGWReshard::update(const DoutPrefixProvider *dpp,
		       const RGWBucketInfo& bucket_info,
		       const cls_rgw_reshard_initiator initiator,
		       optional_yield y)
{
  cls_rgw_reshard_entry entry;
  // 由当前桶信息构造查询身份，后续读取会填回已保存的任务。
  entry.bucket_name = bucket_info.bucket.name;
  entry.bucket_id = bucket_info.bucket.bucket_id;
  entry.tenant = bucket_info.bucket.tenant;
  entry.initiator = initiator;

  // 先确认队列仍有对应记录，读取失败则不补建。
  int ret = get(dpp, entry);
  if (ret < 0) {
    return ret;
  }

  // 回写读取到的条目，动态缩容仍遵循仅创建语义。
  ret = add(dpp, entry, y);
  // 写回错误传给持桶锁的执行入口。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << __func__ << ": Error in updating entry bucket " << entry.bucket_name << ": " <<
      cpp_strerror(-ret) << dendl;
  }

  return ret;
}


// 从指定任务片按键分页读取，下一页起点由遍历方从记录提取。
int RGWReshard::list(const DoutPrefixProvider *dpp, int logshard_num, string& marker, uint32_t max, std::list<cls_rgw_reshard_entry>& entries, bool *is_truncated)
{
  string logshard_oid;

  // 由队列序号定位对象，无需知道具体桶名。
  get_logshard_oid(logshard_num, &logshard_oid);

  // 页大小约束任务条数，截断标志指示是否继续。
  int ret = cls_rgw_reshard_list(store->getRados()->reshard_pool_ctx, logshard_oid, marker, max, entries, is_truncated);

  // 尚未写过任务的分片可以不存在，按空末页返回。
  if (ret == -ENOENT) {
    // these shard objects aren't created until we actually write something to
    // them, so treat ENOENT as a successful empty listing
    *is_truncated = false;
    ret = 0;
  // 权限不足保留原错误，不能把不可访问的队列误作空片。
  } else if (ret == -EACCES) {
    ldpp_dout(dpp, -1) << "ERROR: access denied to pool " << store->svc()->zone->get_zone_params().reshard_pool
                      << ". Fix the pool access permissions of your client" << dendl;
  // 其他错误也交给调用方停止本片扫描。
  } else if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to list reshard log entries, oid="
        << logshard_oid << " marker=" << marker << " " << cpp_strerror(ret) << dendl;
  }

  return ret;
}

// 以调用方给出的桶身份读取并填回完整任务。
int RGWReshard::get(const DoutPrefixProvider *dpp, cls_rgw_reshard_entry& entry)
{
  string logshard_oid;

  // 使用和入队相同的散列定位，避免跨片搜索。
  get_bucket_logshard_oid(entry.tenant, entry.bucket_name, &logshard_oid);

  // 对象类客户端将读取结果解码回传入条目。
  int ret = cls_rgw_reshard_get(store->getRados()->reshard_pool_ctx, logshard_oid, entry);
  if (ret < 0) {
    // 单项不存在时省略错误日志，但仍向上返回不存在。
    if (ret != -ENOENT) {
      ldpp_dout(dpp, -1) << "ERROR: failed to get entry from reshard log, oid=" << logshard_oid << " tenant=" << entry.tenant <<
	" bucket=" << entry.bucket_name << dendl;
    }
    return ret;
  }

  return 0;
}

// 从任务所在的队列片请求删除对应桶记录。
int RGWReshard::remove(const DoutPrefixProvider *dpp, const cls_rgw_reshard_entry& entry, optional_yield y)
{
  string logshard_oid;

  // 依据原任务的租户与桶名重建队列位置。
  get_bucket_logshard_oid(entry.tenant, entry.bucket_name, &logshard_oid);

  librados::ObjectWriteOperation op;
  // 传入实例标识，非空时对象类会跳过已换成其他实例的记录。
  cls_rgw_reshard_remove(op, entry);

  // 删除队列记录与提交桶布局是两次独立写入。
  int ret = rgw_rados_operate(dpp, store->getRados()->reshard_pool_ctx, logshard_oid, std::move(op), y);
  // 出队失败不会回滚此前已经提交的迁移。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to remove entry from reshard log, oid=" << logshard_oid << " tenant=" << entry.tenant << " bucket=" << entry.bucket_name << dendl;
    return ret;
  }

  return ret;
}

// 为受阻请求提供一次限时退让，等待结束后调用方仍须重查索引状态。
int RGWReshardWait::wait(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 同一互斥锁保护关闭标志与等待者登记，停止方也在锁内遍历。
  std::unique_lock lock(mutex);

  // 已开始关闭就拒绝登记新的等待者。
  if (going_down) {
    return -ECANCELED;
  }

  // 有协程时使用执行器上的定时器，避免阻塞处理线程。
  if (y) {
    auto& yield = y.get_yield_context();

    // 栈上节点在协程挂起时仍存活，侵入式链表只借用它。
    Waiter waiter(yield.get_executor());
    // 先在锁内登记，停止方据此找到需要取消的定时器。
    waiters.push_back(waiter);
    // 等待前释放互斥锁，使停止方能进入并遍历链表。
    lock.unlock();

    // 定时器在解锁后才设定，登记节点与实际发起等待之间存在间隔。
    waiter.timer.expires_after(duration);

    boost::system::error_code ec;
    // 协程恢复时通过错误码区分到期和取消。
    waiter.timer.async_wait(yield[ec]);

    // 重新持锁再摘链，防止停止方访问已经析构的栈节点。
    lock.lock();
    waiters.erase(waiters.iterator_to(waiter));
    // 正常到期返回零，异步取消等错误转为负值。
    return -ec.value();
  }
  maybe_warn_about_blocking(dpp);

  // 无协程时条件变量在等待中释放互斥锁，醒来后重新持有。
  cond.wait_for(lock, duration);

  // 唤醒可能来自停止通知，须在锁内检查关闭标志。
  if (going_down) {
    return -ECANCELED;
  }

  return 0;
}

// 关闭等待入口并分别唤醒阻塞线程、取消协程定时器。
void RGWReshardWait::stop()
{
  // 与登记和摘链共用互斥锁，保证遍历期间节点仍存活。
  std::scoped_lock lock(mutex);
  // 先拒绝新等待，再通知已进入等待的线程。
  going_down = true;
  cond.notify_all();
  // 逐个取消已登记节点的待决等待，摘链由恢复的协程负责。
  for (auto& waiter : waiters) {
    // unblock any waiters with ECANCELED
    waiter.timer.cancel();
  }
}

// 重新确认桶身份和执行条件后，决定移除任务、延后或执行迁移。
int RGWReshard::process_entry(const cls_rgw_reshard_entry& entry,
                              int max_op_entries, // max num to process per op
			      const DoutPrefixProvider* dpp,
			      optional_yield y)
{
  ldpp_dout(dpp, 20) << __func__ << " resharding " <<
      entry.bucket_name  << dendl;

  rgw_bucket bucket;
  RGWBucketInfo bucket_info;
  std::map<std::string, bufferlist> bucket_attrs;

  // removes the entry and logs a message
  // 失效任务和已完成任务共用出队路径，延后执行则绝不能调用它。
  auto clean_up = [this, &dpp, &entry, &y](const std::string_view& reason = "") -> int {
    // 按原记录请求删除，避免把同名新桶的任务误当旧任务。
    int ret = remove(dpp, entry, y);
    // 出队失败即返回该错误，布局切换不会因此撤回。
    if (ret < 0) {
      ldpp_dout(dpp, 0) <<
	"ERROR removing bucket \"" << entry.bucket_name <<
	"\" from resharding queue, because " <<
	(reason.empty() ? "resharding complete" : reason) <<
	"; error is " <<
	cpp_strerror(-ret) << dendl;
      return ret;
    }

    if (! reason.empty()) {
      ldpp_dout(dpp, 10) <<
	"WARNING: processing reshard reduction on bucket \"" <<
	entry.bucket_name << "\", but cancelling because " <<
	reason << dendl;
    }

    return 0;
  };

  // 以租户和桶名查询当前实例并取回属性，不能只信入队时的快照。
  int ret = store->getRados()->get_bucket_info(store->svc(),
                                               entry.tenant,
					       entry.bucket_name,
                                               bucket_info, nullptr,
                                               y, dpp,
                                               store->ctl()->bucket,
					       &bucket_attrs);
  // 读取失败或实例已变化都不能直接对当前桶执行旧任务。
  if (ret < 0 || bucket_info.bucket.bucket_id != entry.bucket_id) {
    if (ret < 0) {
      ldpp_dout(dpp, 0) <<  __func__ <<
          ": Error in get_bucket_info for bucket " << entry.bucket_name <<
          ": " << cpp_strerror(-ret) << dendl;
      // 除不存在之外的读错误保留任务，供后续轮次再尝试。
      if (ret != -ENOENT) {
        // any error other than ENOENT will abort
        return ret;
      }

      // we've encountered a reshard queue entry for an apparently
      // non-existent bucket; let's try to recover by cleaning up
      // 当前桶不存在时清除失去目标的记录。
      return clean_up("bucket does not currently exist");
    } else {
      // 同名桶已换实例，旧请求不能套用到新实例。
      return clean_up("bucket already resharded");
    }
  }

  // if *dynamic* reshard reduction, perform extra sanity checks in
  // part to prevent chasing constantly changing entry count. If
  // *admin*-initiated (or unknown-initiated) reshard reduction, skip
  // this step and proceed.
  // 仅动态缩容需要复核负载和等待期，手动请求不经过这一组判断。
  if (entry.initiator == cls_rgw_reshard_initiator::Dynamic &&
      entry.new_num_shards < entry.old_num_shards) {
    // 按执行时的配置重新检查是否允许减少片数。
    const bool may_reduce =
      store->ctx()->_conf.get_val<bool>("rgw_dynamic_resharding_may_reduce");
    // 若策略已经关闭缩容，直接请求出队。
    if (! may_reduce) {
      return clean_up("current configuration does not allow reshard reduction");
    }

    // determine how many entries there are in the bucket index
    std::map<RGWObjCategory, RGWStorageStats> stats;
    // 对当前索引全部分片读取分类统计，避免按入队时的负载缩容。
    ret = store->getRados()->get_bucket_stats(dpp, y, bucket_info,
					      bucket_info.layout.current_index,
					      -1, nullptr, nullptr, stats, nullptr, nullptr);
    // 统计读取失败会请求删除缩容任务，与桶信息读取失败的处理不同。
    if (ret < 0) {
      return clean_up("unable to access buckets current stats");
    }

    // determine current number of bucket entries across shards
    uint64_t num_entries = 0;
    // 跨类别累加对象计数，作为重新估算片数的输入。
    for (const auto& s : stats) {
      num_entries += s.second.num_objects;
    }

    // 版本控制、当前片数和布局下限都以最新桶信息为准。
    const bool is_versioned = bucket_info.versioned();
    const uint32_t current_shard_count =
      rgw::current_num_shards(bucket_info.layout);
    const uint32_t min_layout_shards =
      rgw::current_min_layout_shards(bucket_info.layout);

    bool needs_resharding { false };
    uint32_t suggested_shard_count { 0 };
    // calling this rados function determines various rados values
    // needed to perform the calculation before calling
    // calculating_preferred_shards() in this class
    // 经存储层补充容量和站点配置后重新判断是否需要调整。
    store->getRados()->calculate_preferred_shards(
      dpp, is_versioned, num_entries, current_shard_count, min_layout_shards,
      needs_resharding, &suggested_shard_count);

    // if we no longer need resharding or currently need to expand
    // number of shards, drop this request
    // 无需调整或建议扩容时移除旧缩容任务，复核结果不替换入队目标。
    if (! needs_resharding || suggested_shard_count > current_shard_count) {
      return clean_up("reshard reduction no longer appropriate");
    }

    // see if it's been long enough since this reshard queue entry was
    // added to actually do the reshard reduction
    // 以原始入队时刻计算等待期，跨扫描轮次保留起点。
    ceph::real_time when_queued = entry.time;
    ceph::real_time now = real_clock::now();

    // use double so we can handle fractions
    // 配置按小时读取，转换到秒之前允许使用小数小时。
    double reshard_reduction_wait_hours =
      uint32_t(store->ctx()->_conf.get_val<uint64_t>("rgw_dynamic_resharding_reduction_wait"));

    // see if we have to reduce the waiting interval due to debug
    // config
    int debug_interval = store->ctx()->_conf.get_val<int64_t>("rgw_reshard_debug_interval");
    if (debug_interval >= 1) {
      constexpr int secs_per_day = 60 * 60 * 24;
      reshard_reduction_wait_hours = reshard_reduction_wait_hours * debug_interval / secs_per_day;
    }

    // 将等待小时数换成整数秒后与入队时刻相加。
    const ceph::timespan timespan = std::chrono::seconds(int(60 * 60 * reshard_reduction_wait_hours));
    // 等待期未满只返回成功，不删除记录，下一轮仍可重新判断。
    if (now < when_queued + timespan) {
      // too early to reshard; log and skip
      ldpp_dout(dpp, 20) <<  __func__ <<
	": INFO: reshard reduction for bucket \"" <<
	entry.bucket_name << "\" will not proceed until " <<
	(when_queued + timespan) << dendl;

      return 0;
    }

    // only if we allow the resharding logic to continue should we log
    // the fact that the reduction_wait_time was shortened due to
    // debugging mode
    if (debug_interval >= 1) {
      ldpp_dout(dpp, 0) << "DEBUG: since the rgw_reshard_debug_interval is set at " <<
	debug_interval << " the rgw_dynamic_resharding_reduction_wait is now " <<
	reshard_reduction_wait_hours << " hours (" <<
	int(reshard_reduction_wait_hours * 60 * 60) << " seconds) and bucket \"" <<
	entry.bucket_name << "\" has reached the reduction wait period" << dendl;
    }

    // all checks passed; we can drop through and proceed
  }

  // 多站点日志历史达到上限时请求移除任务，不会一直留队等同步。
  if (!RGWBucketReshard::should_zone_reshard_now(bucket_info, store->svc()->zone)) {
    return clean_up("bucket not eligible for resharding until peer "
		    "zones finish syncing one or more of its old log "
		    "generations");
  }

  // all checkes passed; we can reshard...
  // 这里没有传入外层队列锁，单桶执行期间只自行续租桶锁。
  RGWBucketReshard br(store, bucket_info, bucket_attrs, nullptr);

  ReshardFaultInjector f; // no fault injected
  // 实际使用任务原定片数，并传入当前队列供执行入口更新记录。
  ret = br.execute(entry.new_num_shards, f, max_op_entries, entry.initiator,
		   dpp, y, false, nullptr, nullptr, this);
  // 迁移失败直接返回，不走完成出队，残留任务可在后续轮次再读。
  if (ret < 0) {
    ldpp_dout(dpp, 0) <<  __func__ <<
        ": Error during resharding bucket " << entry.bucket_name << ":" <<
        cpp_strerror(-ret)<< dendl;
    return ret;
  }

  ldpp_dout(dpp, 20) << __func__ <<
      " removing reshard queue entry for bucket " << entry.bucket_name <<
      dendl;

  // 提交完成后才请求出队，删除结果决定本次处理的返回值。
  return clean_up();
} // RGWReshard::process_entry


// 持有队列片独占锁分页遍历任务，每次调用从片首开始。
int RGWReshard::process_single_logshard(int logshard_num, const DoutPrefixProvider *dpp, optional_yield y)
{
  // 游标只在本次遍历中有效，不持久化到任务对象。
  std::string marker;
  bool is_truncated = true;

  // This is the number to request per op, whether it's reshard queue
  // entries or bucket index entries. Should not be confused with the
  // number of entries we allow in a bucket index shard. This value is
  // passed in and used deeper into the call chain as well.
  // 每次最多请求一千项，这个上限还会传给桶索引扫描。
  constexpr uint32_t max_op_entries = 1000;

  string logshard_oid;
  // 获取队列对象名，锁和任务记录位于同一个对象。
  get_logshard_oid(logshard_num, &logshard_oid);

  // 使用普通锁，不能随解锁删除保存任务的队列对象。
  RGWBucketReshardLock logshard_lock(store, logshard_oid, false);

  // 先竞争队列片，再由单项执行者竞争具体桶锁。
  int ret = logshard_lock.lock(dpp);
  // 取锁失败不读任务，交给外层继续处理其他片。
  if (ret < 0) { 
    ldpp_dout(dpp, 5) << __func__ << "(): failed to acquire lock on " <<
      logshard_oid << ", ret = " << ret <<dendl;
    return ret;
  }
  
  // 每轮准备独立列表，只有截断页才继续向后读取。
  do {
    std::list<cls_rgw_reshard_entry> entries;
    // 沿用上一页末项的任务键请求下一页。
    ret = list(dpp, logshard_num, marker, max_op_entries, entries, &is_truncated);
    // 列举失败退出分页并走统一解锁。
    if (ret < 0) {
      ldpp_dout(dpp, 10) << "cannot list all reshards in logshard oid=" <<
	logshard_oid << dendl;
      break;
    }

    // 按返回顺序逐项尝试，未出队的任务可在下一轮重读。
    for(const auto& entry : entries) { // logshard entries
      // 此处忽略单项返回码，失败不会阻止本页后续任务。
      process_entry(entry, max_op_entries, dpp, y);

      Clock::time_point now = Clock::now();
      // 单桶处理返回后才检查队列片租期，长任务可能跨过续租点。
      if (logshard_lock.should_renew(now)) {
        // 只延长原有片锁，续租失败说明不能继续依赖此前的所有权。
        ret = logshard_lock.renew(now);
        if (ret < 0) {
          // 失败早退前尝试释放片锁，保留续租错误。
          logshard_lock.unlock();
          return ret;
        }
      }

      // 即使任务失败或仍在等待期，本轮游标也越过该键。
      entry.get_key(&marker);
    } // entry for loop
  } while (is_truncated);

  // 末页完成与列举出错都要释放队列片锁。
  logshard_lock.unlock();
  return ret;
}


// 将队列片号转为入队、扫描和加锁共同使用的对象名。
void RGWReshard::get_logshard_oid(int shard_num, string *logshard)
{
  char buf[32];
  // 片号以十位十进制补零，再拼接重分片前缀。
  snprintf(buf, sizeof(buf), "%010u", (unsigned)shard_num);

  string objname(reshard_oid_prefix);
  *logshard =  objname + buf;
}

// 顺序访问所有配置的任务片，不汇总分片失败。
int RGWReshard::process_all_logshards(const DoutPrefixProvider *dpp, optional_yield y)
{
  int ret = 0;

  // 每片独立取锁，一个繁忙分片不妨碍后续分片。
  for (int i = 0; i < num_logshards; i++) {
    string logshard;
    get_logshard_oid(i, &logshard);

    ldpp_dout(dpp, 20) << "processing logshard = " << logshard << dendl;

    // 返回码只供本轮记录，循环结束后统一返回零。
    ret = process_single_logshard(i, dpp, y);

    ldpp_dout(dpp, 20) << "finish processing logshard = " << logshard << " , ret = " << ret << dendl;
  }

  // 即使某片取锁或列举失败，整轮也不向工作线程返回负值。
  return 0;
}

// 从扫描线程读取由停止方设置的原子退出标志。
bool RGWReshard::going_down()
{
  return down_flag;
}

// 创建并启动持有队列宿主指针的后台线程。
void RGWReshard::start_processor()
{
  worker = new ReshardWorker(store->ctx(), this);
  worker->create("rgw_reshard");
}

// 通知退出后等待工作线程结束，最后才释放线程对象。
void RGWReshard::stop_processor()
{
  // 先发布停止标志，避免被唤醒的线程开始新一轮扫描。
  down_flag = true;
  // 未启动或已释放时不再通知和等待。
  if (worker) {
    // 唤醒轮间休眠，已开始的任务不会被此通知取消。
    worker->stop();
    // 等工作线程不再引用队列后再继续释放。
    worker->join();
  }
  delete worker;
  // 清空指针防止重复停止时再次回收。
  worker = nullptr;
}

// 周期扫描任务队列，以整轮耗时抵扣下一次休眠时间。
void *RGWReshard::ReshardWorker::entry() {
  const auto debug_interval = cct->_conf.get_val<int64_t>("rgw_reshard_debug_interval");
  double interval_factor = 1.0;
  if (debug_interval >= 1) {
    constexpr double secs_per_day = 60 * 60 * 24;
    interval_factor = debug_interval / secs_per_day;

    ldpp_dout(this, 0) << "DEBUG: since the rgw_reshard_debug_interval is set at " <<
      debug_interval << " the rgw_reshard_thread_interval will be "
      "multiplied by a factor of " << interval_factor << dendl;
  }

  // 每轮从第一片重新扫描，未出队任务有机会再次被处理。
  do {
    utime_t start = ceph_clock_now();
    // 后台线程同步遍历所有片，不使用前端协程。
    reshard->process_all_logshards(this, null_yield);

    // 整轮结束后检查退出，停止通知不会中断正在执行的迁移。
    if (reshard->going_down()) {
      break;
    }

    utime_t end = ceph_clock_now();
    // 以本轮起止时刻之差计算扫描耗时。
    utime_t elapsed = end - start;

    // 每轮重新读取以秒为单位的轮询间隔。
    int secs = cct->_conf.get_val<uint64_t>("rgw_reshard_thread_interval");
    // 缩放取整后至少保留一秒的轮询周期。
    secs = std::max(1, int(secs * interval_factor));

    // 扫描已耗尽周期时直接进入下次循环条件检查。
    if (secs <= elapsed.sec()) {
      continue; // next round
    }

    // 仅等待扣除扫描整秒耗时后的剩余部分。
    secs -= elapsed.sec();

    // note: this will likely wait for the intended period of
    // time, but could wait for less
    // 与停止方共用等待锁，条件变量在休眠期间释放该锁。
    std::unique_lock locker{lock};
    // 等待没有谓词，超时或提前唤醒后由循环条件检查退出。
    cond.wait_for(locker, std::chrono::seconds(secs));
  } while (!reshard->going_down());

  return NULL;
}

// 提前结束轮间等待，退出标志由队列宿主负责设置。
void RGWReshard::ReshardWorker::stop()
{
  // 在等待锁内通知，已执行中的队列操作不受这把锁保护。
  std::lock_guard l{lock};
  cond.notify_all();
}

CephContext *RGWReshard::ReshardWorker::get_cct() const
{
  return cct;
}

unsigned RGWReshard::ReshardWorker::get_subsys() const
{
  return dout_subsys;
}

std::ostream& RGWReshard::ReshardWorker::gen_prefix(std::ostream& out) const
{
  return out << "rgw reshard worker thread: ";
}
