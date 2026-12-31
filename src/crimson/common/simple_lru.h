// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <list>
#include <map>
#include <optional>
#include <type_traits>
#include <unordered_map>

// 用键索引定位值，用独立链表记录访问顺序，键的大小与淘汰顺序无关。
template <class Key, class Value, bool Ordered>
class SimpleLRU {
  // 模板要求缓存值可默认构造。
  static_assert(std::is_default_constructible_v<Value>);
  // 链表只存键，淘汰时用尾键反查索引。
  using list_type = std::list<Key>;
  // 有序模式可按键查找边界，普通精确查找可选哈希表。
  template<class K, class V>
  using map_t = std::conditional_t<Ordered,
				   std::map<K, V>,
				   std::unordered_map<K, V>>;
  // 每项同时保存值与链表位置，命中后无需扫描队列。
  using map_type = map_t<Key, std::pair<Value, typename list_type::iterator>>;
  // 表头最近使用，表尾是下次容量不足时的淘汰对象。
  list_type lru;
  // 索引持有实际值，每个键对应一个链表节点。
  map_type cache;
  // 容量按条目数计，插入新键前若已满就先移走尾项。
  const size_t max_size;

public:
  // 使用方需给正容量，零容量会让首次插入尝试从空链表淘汰。
  SimpleLRU(size_t size = 20)
    : cache(size),
      max_size(size)
  {}
  // 当前条目数取自键索引。
  size_t size() const {
    return cache.size();
  }
  // 返回固定条目上限，与哈希桶数无关。
  size_t capacity() const {
    return max_size;
  }
  // 结果的布尔值为真表示键原先就存在。
  using insert_return_type = std::pair<Value, bool>;
  // 重复插入保留旧值及原访问位置，新键才进入表头。
  insert_return_type insert(const Key& key, Value value);
  // 精确命中时更新访问顺序，未命中返回空值。
  std::optional<Value> find(const Key& key);
  // 有序查找选第一个不小于给定键的条目。
  std::optional<std::enable_if<Ordered, Value>> lower_bound(const Key& key);
  // 只移除指定键及其访问记录。
  void erase(const Key& key);
  // 清空所有条目，仍沿用构造时的容量。
  void clear();
private:
  // bump the item to the front of the lru list
  // 已有索引迭代器时可直接调整对应节点。
  Value _lru_add(typename map_type::iterator found);
  // evict the last element of most recently used list
  // 调用前须有可淘汰的尾项。
  void _evict();
};

// 首先判重，避免重复键在满容量时挤掉其他条目。
template <class Key, class Value, bool Ordered>
typename SimpleLRU<Key,Value,Ordered>::insert_return_type
SimpleLRU<Key,Value,Ordered>::insert(const Key& key, Value value)
{
  // 有序索引一次查询同时获得候选键和插入提示。
  if constexpr(Ordered) {
    auto found = cache.lower_bound(key);
    // 候选可能是更大的键，必须额外比较相等性。
    if (found != cache.end() && found->first == key) {
      // already exists
      // 命中直接返回旧值，不走更新访问顺序的查找路径。
      return {found->second.first, true};
    } else {
      // 只有新增条目才需要腾出位置。
      if (size() >= capacity()) {
        _evict();
      }
      // 先建立访问节点，索引才能记录它的位置。
      lru.push_front(key);
      // use lower_bound as hint to save the lookup
      // 提示迭代器取自淘汰前，复用它依赖所指条目没有被淘汰。
      cache.emplace_hint(found, key, std::make_pair(value, lru.begin()));
      // 返回新值并用假标记此前不存在该键。
      return {std::move(value), false};
    }
  } else {
    // cache is not ordered
    // 哈希索引只需判断精确键是否存在。
    auto found = cache.find(key);
    // 重复键不会覆盖已有的映射或触发淘汰。
    if (found != cache.end()) {
      // already exists
      return {found->second.first, true};
    } else {
      // 达到条目上限时先释放最久未使用的值。
      if (size() >= capacity()) {
	_evict();
      }
      // 新键放到最前，索引中的迭代器直接指向新节点。
      lru.push_front(key);
      // 将值保存在索引内，返回给调用者的对象可独立移动。
      cache.emplace(key, std::make_pair(value, lru.begin()));
      return {std::move(value), false};
    }
  }
}

// 按键查询并刷新命中项的访问顺序。
template <class Key, class Value, bool Ordered>
std::optional<Value> SimpleLRU<Key,Value,Ordered>::find(const Key& key)
{
  // 找到索引后才调整链表，查找失败不创建占位项。
  if (auto found = cache.find(key); found != cache.end()){
    return _lru_add(found);
  } else {
    // 用空 optional 区分未命中与缓存值恰好为默认值。
    return {};
  }
}

// 有序索引的边界查询也会改变最近访问顺序。
template <class Key, class Value, bool Ordered>
std::optional<std::enable_if<Ordered, Value>>
SimpleLRU<Key,Value,Ordered>::lower_bound(const Key& key)
{
  // 若所有键都小于目标则返回空，不回退到尾项。
  if (auto found = cache.lower_bound(key); found != cache.end()) {
    // 提升实际找到的那一项，即使其键大于请求键。
    return _lru_add(found);
  } else {
    return {};
  }
}

// 同时清除访问记录与持有值的索引。
template <class Key, class Value, bool Ordered>
void SimpleLRU<Key,Value,Ordered>::clear()
{
  // 先清链表，随后销毁索引时不再使用其中保存的迭代器。
  lru.clear();
  cache.clear();
}

// 精确删除不会重新排列其他节点。
template <class Key, class Value, bool Ordered>
void SimpleLRU<Key,Value,Ordered>::erase(const Key& key)
{
  // 键不存在时两种结构都保持不变。
  if (auto found = cache.find(key); found != cache.end()) {
    // 先用索引里的迭代器摘链，再删除保存该迭代器的索引项。
    lru.erase(found->second.second);
    cache.erase(found);
  }
}

// 对已经命中的条目复用原链表节点。
template <class Key, class Value, bool Ordered>
Value SimpleLRU<Key,Value,Ordered>::_lru_add(
  typename SimpleLRU<Key,Value,Ordered>::map_type::iterator found)
{
  // 从同一索引项取得返回值和访问位置。
  auto& [value, in_lru] = found->second;
  // 已在表头时省去链表调整。
  if (in_lru != lru.begin()){
    // move item to the front
    // 同表拼接保留节点迭代器，索引无需同步改写。
    lru.splice(lru.begin(), lru, in_lru);
  }
  // the item is already at the front
  // 返回值副本，缓存继续持有原值。
  return value;
}

// 仅在需要为新键腾出空间时淘汰一项。
template <class Key, class Value, bool Ordered>
void SimpleLRU<Key,Value,Ordered>::_evict()
{
  // evict the last element of most recently used list
  // 对非空链表取尾节点，它对应最久没有被提升的键。
  auto last = --lru.end();
  // 趁键仍保存在链表中先删除索引，随后再销毁节点。
  cache.erase(*last);
  lru.erase(last);
}
