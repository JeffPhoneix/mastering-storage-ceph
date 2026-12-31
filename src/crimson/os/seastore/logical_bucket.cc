// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "seastar/core/metrics.hh"

#include "crimson/common/coroutine.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/logical_bucket.h"
#include "crimson/os/seastore/transaction_manager.h"

#include <boost/unordered/unordered_flat_map.hpp>

namespace crimson::os::seastore {

SET_SUBSYS(seastore_cache);

// 每个对象前缀只占一个链表位置，访问与降层共用此状态。
struct bucket_t {
  // 桶键使用对象前缀，不能带对象内偏移。
  laddr_t laddr = L_ADDR_NULL;
  // 入选时置位，等待期间再次访问会撤销本次删除资格。
  bool demoting = false;
};

// 用哈希表定位链表节点，按从最久未用到最近访问的顺序选桶。
class LogicalBucketCache : public LogicalBucket {
public:
  // 分开保存索引内存预算和单轮区数据处理预算。
  LogicalBucketCache(std::size_t memory_capacity,
                     std::size_t demote_size_per_cycle)
    : memory_capacity(memory_capacity),
      demote_size_per_cycle(demote_size_per_cycle) {
    LOG_PREFIX(LogicalBucketCache);
    INFO("init memory_capacity={}, demote_size_per_cycle={}",
	 memory_capacity, demote_size_per_cycle);
  }

  // 挂载时用存储实例编号区分各自的计数。
  void mount(store_index_t store_index) final {
    register_metrics(store_index);
  }

  // 销毁缓存时一并清空索引和它指向的链表。
  ~LogicalBucketCache() {
    clear();
  }

  // 前台访问可能插入后台协程的等待间隙，因此命中还要撤销删除标记。
  void move_to_top(laddr_t laddr) final {
    LOG_PREFIX(LogicalBucketCache::move_to_top);
    // 排除空地址和未提取对象前缀的地址。
    assert(laddr != L_ADDR_NULL);
    assert(laddr == laddr.get_object_prefix());
    // 用前缀找到原链表位置，避免重复建桶。
    auto iter = index.find(laddr);
    // 命中只改变访问顺序，桶数不变。
    if (iter != index.end()) {
      TRACE("find bucket: {}", iter->first);
      // 即使后台随后扫完该区域，也应保留重新活跃的桶。
      iter->second->demoting = false;
      // 在链表内移动节点，索引里的迭代器仍指向它。
      lru.splice(lru.end(), lru, iter->second);
    } else {
      TRACE("create bucket: {}", laddr);
      // 新桶放在最近访问端，同时登记其链表位置。
      index[laddr] = lru.emplace(lru.end(), laddr);
      // 只有新增桶才可能把索引推过容量阈值。
      if (should_demote()) {
	// 后台必须在接受访问前装好唤醒回调。
	assert(listener);
	// 通知后台重新评估工作条件，当前访问不等待降层。
	listener->maybe_wake_background();
      }
    }
  }

  // 查询要求与插入使用同一种对象前缀。
  bool is_cached(laddr_t laddr) final {
    assert(laddr != L_ADDR_NULL);
    assert(laddr == laddr.get_object_prefix());
    // 入选但尚未移除的桶仍算命中。
    return index.contains(laddr);
  }

  // 清空热度记录时先撤销迭代器，再销毁链表节点。
  void clear() final {
    index.clear();
    lru.clear();
  }

  // 保存后台调度方提供的非拥有指针。
  void set_background_callback(BackgroundListener *l) final {
    listener = l;
  }

  // 由事务管理器提供扫描、降层和提交能力。
  void set_extent_callback(ExtentCallbackInterface *cb) final {
    ecb = cb;
  }

  // 快速驱逐只要求存在候选桶，无需达到内存阈值。
  bool could_demote() const final {
    return !lru.empty();
  }

  // 常规降层以索引估算开销为准，不累计对象数据大小。
  bool should_demote() const final {
    // lru element: laddr_t + pointer * 2
    // index element: laddr_t + lru iterator(void*)
    // 按链表和哈希表各存一份键以及三个指针估算单桶字节数。
    auto element_size = (sizeof(laddr_t) * 2 + sizeof(void*) * 3);
    // 刚好等于预算时仍允许保留全部桶。
    return element_size * lru.size() > memory_capacity;
  }

  // 区域扫描和直接提交共用事务错误通道。
  using run_demote_iertr = base_iertr;
  // 调用方等待整轮处理结束，无需接收单桶结果。
  using run_demote_ret = run_demote_iertr::future<>;
  // 在同一降层事务中依次扫描冷门前缀，提交成功后才移除已扫完的桶。
  run_demote_ret run_demote(Transaction &t) {
    LOG_PREFIX(LogicalBucketCache::run_demote);
    // 跨异步等待保存键的快照，避免访问重排改变本轮遍历次序。
    std::vector<laddr_t> pending_buckets;
    // 仅记录区域扫描已经结束的前缀，留待提交后复查。
    std::vector<laddr_t> completed_buckets;
    // 调度必须提供非空候选和正的选桶上限。
    ceph_assert(pending_buckets_target > 0);
    ceph_assert(!lru.empty());
    // 从最久未访问端开始，先同步确定本轮候选。
    for (auto &b : lru) {
      // 数量达到预测值就停止选桶，即使链表还有余项。
      if (pending_buckets.size() == (uint32_t)pending_buckets_target) {
	break;
      }
      // 标记本轮入选时刻，之后的访问可以清除此标记。
      b.demoting = true;
      // 复制前缀供后续逐桶调用。
      pending_buckets.push_back(b.laddr);
    }

    DEBUGT("start demote {} buckets", t, pending_buckets.size());
    // 分别累加影子区降层和热区驱逐的字节数。
    std::size_t demoted_size = 0;
    std::size_t evicted_size = 0;
    // 按选取顺序共享同一轮字节预算。
    for (auto &bucket : pending_buckets) {
      TRACET("start demote {}", t, bucket);
      // 等待事务管理器扫描该对象区域，传入扣除两类已处理数据后的余额。
      auto res = co_await ecb->demote_region(
	t,
	bucket,
	demote_size_per_cycle - demoted_size - evicted_size);

      TRACET("demote_size: {}, evicted_size: {}, complete: {}",
	     t, res.demoted_size, res.evicted_size, res.complete);
      // 两种处理都消耗预算，即使当前区域只扫了一部分。
      demoted_size += res.demoted_size;
      evicted_size += res.evicted_size;
      // 扫到区域末尾或已无映射时才有资格在提交后删除。
      if (res.complete) {
	completed_buckets.push_back(bucket);
      }
      // 以整个区为粒度处理，最后一个区可能让累计值超过预算。
      if (demoted_size + evicted_size >= demote_size_per_cycle) {
	break;
      }
    }

    // 等待这批映射变更提交，失败时不会进入后面的删除和预测更新。
    co_await ecb->submit_transaction_direct(t);

    DEBUGT("finish demoting {} buckets with {} bytes evicted and {} bytes demoted",
	   t, completed_buckets.size(), evicted_size, demoted_size);
    stat.demoted_bucket_count += completed_buckets.size();
    stat.demoted_size += demoted_size;
    stat.evicted_size += evicted_size;
    // 扫描完成后可能已有前台访问，逐键重新检查当前状态。
    for (auto &p : completed_buckets) {
      // 仅清除仍保留本轮降层标记的桶。
      maybe_remove(p);
    }
    auto old_count = pending_buckets_target;
    // 纯驱逐或没有完整扫完任何桶时沿用原预测。
    if (demoted_size != 0 && !completed_buckets.empty()) {
      // 用本轮处理的全部字节除以已扫完桶数，估算每桶成本。
      auto demote_ratio = (double)(demoted_size + evicted_size) /
	  (double)completed_buckets.size();
      assert(!std::isnan(demote_ratio));
      // 以预算除以估算成本再加一，转换为下一轮的整数候选数。
      pending_buckets_target = (demote_size_per_cycle / demote_ratio) + 1;
    }
    DEBUGT("update init buckets count {} -> {}",
	   t, old_count, pending_buckets_target);
    co_return;
  }

  // 后台等待一次写事务，写入路径不对冲突做循环重试。
  seastar::future<> demote() final {
    // 持有写入门闩时出现可重试冲突会触发断言，外层也将其余错误视为异常。
    return run_writer_once([this] {
      // 事务作用域负责在异步扫描和提交期间保留事务。
      return ecb->with_transaction_intr(
        // 标识后台降层来源并避免扫描把读取的数据重新加热。
        Transaction::src_t::DEMOTE,
        "demote", cache_hint_t::get_nocache(),
        [this](auto &t) {
	  // 把整轮完成或错误交回事务作用域。
	  return run_demote(t);
	});
    }).handle_error(crimson::ct_error::assert_all("impossible"));
  }

private:
  // 链表节点在重排时保持地址稳定。
  using laddr_lru_t = std::list<bucket_t>;
  // 表头最冷，表尾是最近访问的桶。
  laddr_lru_t lru;
  // 从对象前缀直接定位可移动、可删除的链表节点。
  boost::unordered_flat_map<laddr_t, laddr_lru_t::iterator> index;
  // 首轮最多选二十个桶，后续按处理量调整。
  int32_t pending_buckets_target = 20;

  // 跨过提交等待后按键重新定位，避免误删期间重新活跃的桶。
  void maybe_remove(laddr_t laddr) {
    LOG_PREFIX(LogicalBucketCache::maybe_remove);
    TRACE("laddr: {}", laddr);
    // 删除与入队遵守同一前缀约束。
    assert(laddr != L_ADDR_NULL);
    assert(laddr == laddr.get_object_prefix());
    auto iter = index.find(laddr);
    // 已不在索引中的桶无需再次清理。
    if (iter != index.end()) {
      // 标记被访问清除时保留桶及其新的热度位置。
      if (iter->second->demoting) {
	DEBUG("remove bucket: {}", laddr);
	// 先用索引保存的迭代器删节点，随后丢弃该索引项。
	lru.erase(iter->second);
	index.erase(iter);
      } else {
	DEBUG("bucket {} not removed, user accesses to the "
	      "bucket must have happened during the demotion", laddr);
      }
    }
  }


  void register_metrics(store_index_t store_index) {
    namespace sm = seastar::metrics;
    metrics.add_group(
      "cache",
      {
	sm::make_gauge(
	  "non_volatile_cache_buckets_count",
	  [this] { return lru.size(); },
	  sm::description("the count of laddr bucket used by non volatile cache"),
	  {sm::label_instance("shard_store_index", std::to_string(store_index))}),
	sm::make_counter(
	  "non_volatile_cache_evicted_size",
	  [this] { return stat.evicted_size; },
	  sm::description("total bytes of extents evicted by non volatile cache"),
	  {sm::label_instance("shard_store_index", std::to_string(store_index))}),
	sm::make_counter(
	  "non_volatile_cache_demoted_size",
	  [this] { return stat.demoted_size; },
	  sm::description("total bytes of extents demoted by non volatile cache"),
	  {sm::label_instance("shard_store_index", std::to_string(store_index))}),
	sm::make_counter(
	  "non_volatile_cache_demoted_bucket_count",
	  [this] { return stat.demoted_bucket_count; },
	  sm::description("the count of laddr bucket demoted by non volatile cache"),
	  {sm::label_instance("shard_store_index", std::to_string(store_index))}),
      });
  }

  struct {
    uint64_t evicted_size = 0;
    uint64_t demoted_size = 0;
    uint64_t demoted_bucket_count = 0;
  } stat;

  seastar::metrics::metric_group metrics;

  // 哈希表与链表合计的估算字节上限。
  const std::size_t memory_capacity = 0;
  // 一轮内降层和驱逐共用的目标字节数。
  const std::size_t demote_size_per_cycle = 0;

  // 扫描及提交前必须由外部安装区回调。
  ExtentCallbackInterface *ecb = nullptr;
  // 新建桶触发容量检查时借此唤醒后台。
  BackgroundListener *listener = nullptr;
};

// 按后台配置创建独占的逻辑桶缓存。
LogicalBucketRef create_logical_bucket(
  std::size_t memory_capacity,
  std::size_t demote_size_per_cycle)
{
  // 按索引预算、数据预算的顺序传给实现。
  return std::make_unique<LogicalBucketCache>(
    memory_capacity, demote_size_per_cycle);
}

}
