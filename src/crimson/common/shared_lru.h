// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>
#include <optional>
#include <boost/smart_ptr/local_shared_ptr.hpp>
#include <boost/smart_ptr/weak_ptr.hpp>
#include "simple_lru.h"

/// SharedLRU does its best to cache objects. It not only tracks the objects
/// in its LRU cache with strong references, it also tracks objects with
/// weak_ptr even if the cache does not hold any strong references to them. so
/// that it can return the objects after they are evicted, as long as they've
/// ever been cached and have not been destroyed yet.
// OSDMap 缓存淘汰强引用后仍按版本跟踪被外部请求持有的映射。
template<class K, class V>
class SharedLRU {
  // 当前分片的缓存和调用方通过本地共享指针共同持有对象。
  using shared_ptr_t = boost::local_shared_ptr<V>;
  // 弱引用允许按键找回仍存活的对象，自身不延长寿命。
  using weak_ptr_t = boost::weak_ptr<V>;
  // 范围查找同时交还实际匹配的键和保活引用。
  using value_type = std::pair<K, shared_ptr_t>;

  // weak_refs is already ordered, and we don't use accessors like
  // LRUCache::lower_bound(), so unordered LRUCache would suffice.
  // 有界缓存只维护热项，精确查找使用无序索引。
  SimpleLRU<K, shared_ptr_t, false> cache;
  // 有序索引保存弱引用和裸地址，按键查找时须先提升弱引用才能取得所有权。
  std::map<K, std::pair<weak_ptr_t, V*>> weak_refs;

  // Once all of the shared pointers are destoryed,
  // erase the tracked object from the weak_ref map
  // before actually destorying it
  // 最后一份强引用释放时，通过定制删除器撤销弱索引。
  struct Deleter {
    // 反向指针不持有缓存，缓存析构时会断开仍登记的关联。
    SharedLRU<K,V>* shared_lru_ptr;
    // 保存注册时的键，删除对象前用它定位索引。
    const K key;
    // 无论缓存是否仍在，都由删除器最终释放对象。
    void operator()(V* value_ptr) {
      // 缓存已断开关联时跳过回调，避免访问已析构的容器。
      if (shared_lru_ptr) {
        // 按键删除而未核对对象地址，依赖该键仍对应原对象。
        shared_lru_ptr->_erase_weak(key);
      }
      // 先撤销索引再销毁值，析构期间不再通过索引暴露它。
      delete value_ptr;
    }
  };
  // 只删弱索引，最后一份强引用可能刚由缓存淘汰释放。
  void _erase_weak(const K& key) {
    weak_refs.erase(key);
  }
public:
  // 上限只约束强引用缓存，外部持有的存活对象可以更多。
  SharedLRU(size_t max_size = 20)
    : cache{max_size}
  {}
  // 中断收尾可能晚于缓存析构，需让仍存活的对象不再回调本缓存。
  ~SharedLRU() {
    // 先释放缓存自己的强引用，无外部持有者的对象会同步撤销弱索引。
    cache.clear();

    // initially, we were assuming that no pointer obtained from SharedLRU
    // can outlive the lru itself. However, since going with the interruption
    // concept for handling shutdowns, this is no longer valid.
    // Moreover, before clearing weak_refs, invalidate each deleter
    // cache pointer as this SharedLRU is being destoryed.
    // 剩余条目由外部保活，逐个断开删除器到本缓存的反向指针。
    for (const auto& [key, value] : weak_refs) {
      shared_ptr_t val;
      // 临时取得强引用，确保能访问对象关联的删除器。
      val = value.first.lock();
      // 依赖每个登记对象均由下方的定制删除器接管。
      auto this_deleter = get_deleter<Deleter>(val);
      // 此后即便外部请求最后才释放对象，也只会销毁对象本身。
      this_deleter->shared_lru_ptr = nullptr;
    }

    // 所有仍登记的删除器都已脱离缓存，可以释放索引。
    weak_refs.clear();
  }
  /**
   * Returns a reference to the given key, and perform an insertion if such
   * key does not already exist
   */
  // 精确查找并保活，完全未命中时默认构造一个值。
  shared_ptr_t operator[](const K& key);
  /**
   * Returns true iff there are no live references left to anything that has been
   * in the cache.
   */
  // 以弱索引判断是否还有存活对象，强缓存清空后仍可能为假。
  bool empty() const {
    return weak_refs.empty();
  }
  // 只统计占用缓存容量的条目。
  size_t size() const {
    return cache.size();
  }
  // 返回可保留的强引用条目上限。
  size_t capacity() const {
    return cache.capacity();
  }
  /***
   * Inserts a key if not present, or bumps it to the front of the LRU if
   * it is, and then gives you a reference to the value. If the key already
   * existed, you are responsible for deleting the new value you tried to
   * insert.
   *
   * @param key The key to insert
   * @param value The value that goes with the key
   * @param existed Set to true if the value was already in the
   * map, false otherwise
   * @return A reference to the map's value for the given key
   */
  // 接管传入的独占指针，若已有存活值则未采用的新对象随参数析构。
  shared_ptr_t insert(const K& key, std::unique_ptr<V> value);
  // clear all strong reference from the lru.
  // 清除缓存持有的强引用，外部仍持有的条目可再次找到。
  void clear() {
    cache.clear();
  }
  // 查找已有对象，不为缺失键创建默认值。
  shared_ptr_t find(const K& key);
  // 返回仍在弱索引中的最小键，包括已从强缓存淘汰的条目。
  K cached_key_lower_bound();
  // return the last element that is not greater than key
  // 实现从首个不小于目标的键开始，仅越过末尾时才退到最大键。
  shared_ptr_t lower_bound(const K& key);
  // return the first element that is greater than key
  // 从严格大于目标的范围内寻找首个可保活的对象。
  std::optional<value_type> upper_bound(const K& key);

  // 显式删除同时放弃两层索引，外部引用的删除器并不会在这里断开。
  void erase(const K& key) {
    // 先释放热项引用，若它是最后一份则删除器也会移除弱索引。
    cache.erase(key);
    // 即使对象仍由外部持有，也不再通过该键查找它。
    _erase_weak(key);
  }
};

// 同一版本已有存活映射时复用原对象，避免替换其他请求正在读的实例。
template<class K, class V>
typename SharedLRU<K,V>::shared_ptr_t
SharedLRU<K,V>::insert(const K& key, std::unique_ptr<V> value)
{
  shared_ptr_t val;
  // 弱索引同时覆盖热项和已淘汰但仍存活的对象。
  if (auto found = weak_refs.find(key); found != weak_refs.end()) {
    // 提升成功即复用旧值，入参仍由 unique_ptr 管理。
    val = found->second.first.lock();
  }
  // 无可复用对象时才把所有权从入参转入定制删除器管理的指针。
  if (!val) {
    val.reset(value.release(), Deleter{this, key});
    // 登记弱引用，日后强缓存淘汰该项时仍有机会找回。
    weak_refs.emplace(key, std::make_pair(val, val.get()));
  }
  // 尝试纳入强缓存，SimpleLRU 对已存在的键不会调整顺序。
  cache.insert(key, val);
  return val;
}

// 下标访问依次检查热项、外部存活对象和默认构造路径。
template<class K, class V>
typename SharedLRU<K,V>::shared_ptr_t
SharedLRU<K,V>::operator[](const K& key)
{
  // 热项命中已由 find 提升至表头，直接复制其强引用。
  if (auto found = cache.find(key); found) {
    return *found;
  }
  shared_ptr_t val;
  // 热项未命中时检查该键是否仍由其他请求持有。
  if (auto found = weak_refs.find(key); found != weak_refs.end()) {
    val = found->second.first.lock();
  }
  // 没有可恢复的值才按默认构造方式创建新对象。
  if (!val) {
    val.reset(new V{}, Deleter{this, key});
    // 新对象也必须登记删除器能撤销的弱索引项。
    weak_refs.emplace(key, std::make_pair(val, val.get()));
  }
  // 将恢复或新建的对象放回有界缓存。
  cache.insert(key, val);
  return val;
}

// 只读查找也会更新热项顺序或把仍存活的对象重新缓存。
template<class K, class V>
typename SharedLRU<K,V>::shared_ptr_t
SharedLRU<K,V>::find(const K& key)
{
  // 命中强缓存时直接返回，并延长对象寿命。
  if (auto found = cache.find(key); found) {
    return *found;
  }
  shared_ptr_t val;
  // 即使已被淘汰也要查有序索引，避免重复加载仍在使用的映射。
  if (auto found = weak_refs.find(key); found != weak_refs.end()) {
    val = found->second.first.lock();
  }
  // 只把成功提升的引用放回缓存，缺失时返回空指针。
  if (val) {
    cache.insert(key, val);
  }
  return val;
}

// 用仍存活的最小版本约束 OSDMap 的裁剪范围。
template<class K, class V>
K SharedLRU<K,V>::cached_key_lower_bound()
{
  // 没有登记项时返回键类型的默认值，对 epoch_t 即零。
  if (weak_refs.empty()) {
    return {};
  }
  // 取有序索引的首键，不能从按访问时间排列的链表推断最小版本。
  return weak_refs.begin()->first;
}

// 选取一个边界候选，尝试将其恢复到强缓存。
template<class K, class V>
typename SharedLRU<K,V>::shared_ptr_t
SharedLRU<K,V>::lower_bound(const K& key)
{
  // 空索引不能从末尾向前退，直接返回空引用。
  if (weak_refs.empty()) {
    return {};
  }
  // 标准映射的 lower_bound 返回首个大于或等于目标的键。
  auto found = weak_refs.lower_bound(key);
  // 只有目标比所有键都大时才改选最后一项。
  if (found == weak_refs.end()) {
    --found;
  }
  // 仅尝试提升这个候选，失败时不继续扫描。
  if (auto val = found->second.first.lock(); val) {
    // 此处插入使用请求键，若命中的是相邻键，强弱两层索引使用的键可能不同。
    cache.insert(key, val);
    return val;
  } else {
    // 候选已失效时返回空引用。
    return {};
  }
}

// 寻找严格更大的存活键，成功时一并返回实际键名。
template<class K, class V>
std::optional<typename SharedLRU<K,V>::value_type>
SharedLRU<K,V>::upper_bound(const K& key)
{
  // 从上界开始向后扫描，跳过无法取得强引用的候选。
  for (auto found = weak_refs.upper_bound(key);
       found != weak_refs.end();
       ++found) {
    // 成功提升后直接返回，不改变强缓存中的访问顺序。
    if (auto val = found->second.first.lock(); val) {
      return std::make_pair(found->first, val);
    }
  }
  // 后面没有存活条目时用空 optional 表示。
  return std::nullopt;
}
