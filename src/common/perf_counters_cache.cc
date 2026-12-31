#include "common/perf_counters_cache.h"
#include "common/perf_counters_key.h"

namespace ceph::perf_counters {

// 在访问索引前断言组名和标签结构满足缓存要求。
void PerfCountersCache::check_key(const std::string &key) {
  // 按首个零字节切出组名，禁止空名称占用缓存。
  [[maybe_unused]] std::string_view key_name = ceph::perf_counters::key_name(key);
  // don't accept an empty key name
  ceph_assert(key_name != "");

  // if there are no labels, key name is not valid
  // 至少需要一对能完整解析的标签，只有组名的键不能进入缓存。
  auto key_labels = ceph::perf_counters::key_labels(key);
  ceph_assert(key_labels.begin() != key_labels.end());

  // don't accept keys where any labels in the key have an empty key name
  // 遍历可解析的字段对，只检查名称，未断言值非空。
  for ([[maybe_unused]] auto key_label : key_labels) {
    ceph_assert(key_label.first != "");
  }
}

// 在调用方持锁期间复用旧组或完成首次创建。
std::shared_ptr<PerfCounters> PerfCountersCache::add(const std::string &key) {
  // 命中路径也先验证键，失败会触发断言。
  check_key(key);

  // 取回节点引用和是否已存在的标志，命中也会更新使用顺序。
  auto [ref, key_existed] = cache.get_or_create(key);
  // 只有新插入的节点需要运行工厂，避免重复注册同一组。
  if (!key_existed) {
    // RGW 工厂在缓存锁内建组，再取集合锁登记，集合回调应避免反向取锁。
    ref->counters = create_counters(key, cct);
    // 空工厂结果违反契约，不能作为普通未命中继续使用。
    ceph_assert(ref->counters);
    // 留下注销所需的上下文，供日后淘汰时使用。
    ref->cct = cct;
  }
  // 先复制计数器共享引用，局部节点引用释放后仍可使用该组。
  return ref->counters;
}


// 把计数器交给请求持有，缓存节点本身不随返回值转交。
std::shared_ptr<PerfCounters> PerfCountersCache::get(const std::string &key) {
  // 锁住查找到初始化的全过程，避免并发请求看到半成品。
  std::lock_guard lock(m_lock);
  return add(key);
}

// 按键累加一次整数样本。
void PerfCountersCache::inc(const std::string &key, int indx, uint64_t v) {
  // 锁覆盖 LRU 更新和本次累加，其他缓存操作需等到返回。
  std::lock_guard lock(m_lock);
  auto counters = add(key);
  // 取得有效组才把增量交给对应槽位。
  if (counters) {
    counters->inc(indx, v);
  }
}

// 按键扣减当前整数值。
void PerfCountersCache::dec(const std::string &key, int indx, uint64_t v) {
  // 扣减前在锁内查找，缺失时也会创建初值为零的组。
  std::lock_guard lock(m_lock);
  auto counters = add(key);
  // 有组时直接扣减，缓存层没有余额检查。
  if (counters) {
    counters->dec(indx, v);
  }
}

// 记录以 utime_t 提供的耗时。
void PerfCountersCache::tinc(const std::string &key, int indx, utime_t amt) {
  // 持锁取得或创建目标组，直到本次时间更新结束。
  std::lock_guard lock(m_lock);
  auto counters = add(key);
  // 有效组由底层负责把时长换算成纳秒。
  if (counters) {
    counters->tinc(indx, amt);
  }
}

// 把 timespan 样本交给相同键下的时间槽。
void PerfCountersCache::tinc(const std::string &key, int indx, ceph::timespan amt) {
  // 查找会改变淘汰顺序，因此也要持缓存锁。
  std::lock_guard lock(m_lock);
  auto counters = add(key);
  // 存在计数器时直接传递时长，避免中途转换为浮点秒。
  if (counters) {
    counters->tinc(indx, amt);
  }
}

// 以绝对值更新指定整数项。
void PerfCountersCache::set_counter(const std::string &key, int indx, uint64_t val) {
  // 在锁内完成首次创建和赋值，避免另一次缓存访问插入其间。
  std::lock_guard lock(m_lock);
  auto counters = add(key);
  // 仅对有效组覆盖该项，平均项的计数规则由 set 决定。
  if (counters) {
    counters->set(indx, val);
  }
}

// 读取整数时也会在未命中时建组。
uint64_t PerfCountersCache::get_counter(const std::string &key, int indx) {
  // 读取会改变 LRU 顺序，与淘汰共用同一把锁。
  std::lock_guard lock(m_lock);
  auto counters = add(key);
  // 没有可用组时沿用零值。
  uint64_t val = 0;
  if (counters) {
    // 读取底层整数槽，不在缓存中计算平均数。
    val = counters->get(indx);
  }
  return val;
}

// 按键取回以秒和纳秒表示的累计时间。
utime_t PerfCountersCache::tget(const std::string &key, int indx) {
  // 锁内查找或补建组，避免与其他缓存操作交错。
  std::lock_guard lock(m_lock);
  auto counters = add(key);
  utime_t val;
  if (counters) {
    // 由时间槽统一拆分整秒和余下的纳秒。
    val = counters->tget(indx);
    return val;
  } else {
    // 没有可用组时返回默认时间值。
    return utime_t();
  }
}

// 设置一个非平均时间项的当前值。
void PerfCountersCache::tset(const std::string &key, int indx, utime_t amt) {
  // 持锁取得目标组并完成本次覆盖。
  std::lock_guard lock(m_lock);
  auto counters = add(key);
  // 取得有效组后由底层校验时间类型。
  if (counters) {
    counters->tset(indx, amt);
  }
}

// 保存创建回调，并按节点数量设置 LRU 淘汰目标。
PerfCountersCache::PerfCountersCache(CephContext *_cct, size_t _target_size,
      std::function<std::shared_ptr<PerfCounters>(const std::string&, CephContext*)> _create_counters)
      : cct(_cct), create_counters(_create_counters), m_lock(ceph::make_mutex("PerfCountersCache")) { cache.set_target_size(_target_size); }

// 关闭时尝试淘汰所有无节点引用的项，逐项触发注销。
PerfCountersCache::~PerfCountersCache() { cache.set_target_size(0); }

} // namespace ceph::perf_counters
