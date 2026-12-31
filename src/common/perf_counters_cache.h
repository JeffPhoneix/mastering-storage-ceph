#pragma once

#include "common/perf_counters.h"
#include "common/ceph_context.h"
#include "common/intrusive_lru.h"
#include "include/utime.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#include <functional>
#include <memory>
#include <string>

namespace ceph::perf_counters {

// 侵入式索引通过这个取键器比较条目，无需另存一份键。
struct perf_counters_cache_item_to_key;

// 缓存节点负责注册关系，外部请求可另外持有计数器的共享引用。
struct PerfCountersCacheEntry : public ceph::common::intrusive_lru_base<
                                       ceph::common::intrusive_lru_config<
                                       std::string, PerfCountersCacheEntry, perf_counters_cache_item_to_key>> {
  // 完整复制含零字节的键，使请求的临时字符串可以释放。
  std::string key;
  // 与正在使用这组指标的请求共享所有权。
  std::shared_ptr<PerfCounters> counters;
  // 借用注册时的上下文，节点析构前该上下文必须仍然有效。
  CephContext *cct;

  // 先按键创建空节点，未命中路径再填入计数器和上下文。
  PerfCountersCacheEntry(const std::string &_key) : key(_key) {}

  // 节点销毁时撤销注册，计数器对象可由其他共享引用继续持有。
  ~PerfCountersCacheEntry() {
    // 尚未装入计数器的节点没有可注销的对象，也无需访问上下文。
    if (counters) {
      // 在成员释放共享引用前去掉集合中指向该组的裸指针。
      cct->get_perfcounters_collection()->remove(counters.get());
    }
  }
};

// 从节点借用完整键供 LRU 的索引查找。
struct perf_counters_cache_item_to_key {
  // 使用带长度的字符串保留全部标签。
  using type = std::string;
  // 返回节点内的引用，不能跨节点淘汰保存。
  const type &operator()(const PerfCountersCacheEntry &entry) {
    return entry.key;
  }
};

// 按标签组合复用计数器组，容量按缓存节点数控制。
class PerfCountersCache {
private:
  // 上下文由调用方持有，创建和注销必须使用同一个集合。
  CephContext *cct;
  // 键不存在时由工厂创建并注册整组计数器。
  std::function<std::shared_ptr<PerfCounters>(const std::string&, CephContext*)> create_counters;
  // 管理节点的查找和淘汰，外部计数器引用不会固定节点。
  PerfCountersCacheEntry::lru_t cache;
  // 串行化查找、首次初始化和淘汰，锁外持有者仍可直接更新原子值。
  mutable ceph::mutex m_lock;

  // 校验以实际断言为准，循环只检查标签名，允许空标签值。
  /* check to make sure key name is non-empty and non-empty labels
   *
   * A valid key has the the form 
   * key\0label1\0val1\0label2\0val2 ... label\0valN
   * The following 3 properties checked for in this function
   * 1. A non-empty key
   * 2. At least 1 set of labels
   * 3. Each label has a non-empty key and value
   *
   * See perf_counters_key.h
   */
  void check_key(const std::string &key);

  // 调用者持缓存锁，返回共享引用前完成新节点初始化。
  // adds a new entry to the cache and returns its respective PerfCounter*
  // or returns the PerfCounter* of an existing entry in the cache
  std::shared_ptr<PerfCounters> add(const std::string &key);

public:

  // 适用于同一请求多次更新，返回后不再持有缓存锁。
  // get() and its associated shared_ptr reference counting should be avoided 
  // unless the caller intends to modify multiple counter values at the same time.
  // If multiple counter values will not be modified at the same time, inc/dec/etc. 
  // are recommended.
  std::shared_ptr<PerfCounters> get(const std::string &key);

  // 按完整键定位组，向整数项加入指定增量。
  void inc(const std::string &key, int indx, uint64_t v);
  // 扣减非平均整数项，调用方负责避免无符号下溢。
  void dec(const std::string &key, int indx, uint64_t v);
  // 按秒和纳秒表示的时长交给时间计数器累加。
  void tinc(const std::string &key, int indx, utime_t amt);
  // 直接接收以纳秒为周期的时间间隔。
  void tinc(const std::string &key, int indx, ceph::timespan amt);
  // 覆盖整数值，键不存在时也会创建计数器组。
  void set_counter(const std::string &key, int indx, uint64_t val);
  // 读取整数槽位，读取未命中的键同样会触发工厂。
  uint64_t get_counter(const std::string &key, int indx);
  // 把内部纳秒数还原为时间对象。
  utime_t tget(const std::string &key, int indx);
  // 只适用于可覆盖的时间项，不能设置时间平均项。
  void tset(const std::string &key, int indx, utime_t amt);

  // 工厂在缓存锁内执行，返回值应已登记到对应上下文的集合。
  // _create_counters should be a function that returns a valid, newly created perf counters instance
  // Ceph components utilizing the PerfCountersCache are encouraged to pass in a factory function that would
  // create and initialize different kinds of counters based on the name returned from ceph::perfcounters::key_name(key)
  PerfCountersCache(CephContext *_cct, size_t _target_size,
                    std::function<std::shared_ptr<PerfCounters>(const std::string&, CephContext*)> _create_counters);
  // 销毁时把目标容量降到零，触发节点注销。
  ~PerfCountersCache();
};

} // namespace ceph::perf_counters
