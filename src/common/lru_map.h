#ifndef CEPH_LRU_MAP_H
#define CEPH_LRU_MAP_H

#include "common/ceph_mutex.h"

#include <cstddef>
#include <list>
#include <map>

// 以键索引缓存值，命中和覆盖都会刷新淘汰次序。
template <class K, class V>
class lru_map {
  // 每项把值与排序链表位置绑定在一起。
  struct entry {
    // 由缓存持有的值副本，可在锁内原地更新。
    V value;
    // 指向该键唯一的链表节点，移动后必须重记位置。
    typename std::list<K>::iterator lru_iter;
  };

  // 按键查找值并提供当前容量计数。
  std::map<K, entry> entries;
  // 最近访问的键放在表头，超限时从表尾淘汰。
  std::list<K> entries_lru;

  // 保护映射、链表及更新回调执行期间的值。
  ceph::mutex lock = ceph::make_mutex("lru_map::lock");

  // 保留条目数上限，设为零会立即淘汰新插入的项。
  size_t max;

public:
  // 调用方提供同步更新逻辑，回调期间不能重入同一缓存的加锁入口。
  class UpdateContext {
    public:
      // 允许通过基类释放更新对象，查找操作本身只借用它。
      virtual ~UpdateContext() {}

      /* update should return true if object is updated */
      // 接收缓存内的值，返回值直接决定带回调查找的结果。
      virtual bool update(V *v) = 0;
  };

  // 由外层持锁调用，输出地址和更新对象均可为空。
  bool _find(const K& key, V *value, UpdateContext *ctx);
  // 在已有互斥保护下插入并执行容量裁剪。
  void _add(const K& key, V& value);

public:
  // 参数转为无符号容量，调用者应传非负数。
  lru_map(int _max) : max(_max) {}
  // 成员容器随缓存析构，外部须先结束并发访问。
  virtual ~lru_map() {}

  // 命中时复制值并将该键提升到表头。
  bool find(const K& key, V& value);

  /*
   * find_and_update()
   *
   * - will return true if object is found
   * - if ctx is set will return true if object is found and updated
   */
  // 未命中或更新回调返回假都会得到假，后者仍可输出值。
  bool find_and_update(const K& key, V *value, UpdateContext *ctx);
  // 插入或覆盖后按容量淘汰旧键。
  void add(const K& key, V& value);
  // 删除不存在的键没有副作用。
  void erase(const K& key);
};

// 在一次临界区内完成命中判断、可选更新和排序刷新。
template <class K, class V>
bool lru_map<K, V>::_find(const K& key, V *value, UpdateContext *ctx)
{
  typename std::map<K, entry>::iterator iter = entries.find(key);
  // 未命中直接返回，不调用回调也不改写输出。
  if (iter == entries.end()) {
    return false;
  }

  entry& e = iter->second;
  // 暂时摘下旧节点，值仍保留在映射中。
  entries_lru.erase(e.lru_iter);

  bool r = true;

  // 提供回调时以其返回值替代默认的命中结果。
  if (ctx)
    r = ctx->update(&e.value);

  // 只要请求输出就复制回调后的值，即使回调返回假。
  if (value)
    *value = e.value;

  // 命中一律放到最前并重新保存迭代器。
  entries_lru.push_front(key);
  e.lru_iter = entries_lru.begin();

  return r;
}

// 普通查询省略更新回调，因此只报告是否命中。
template <class K, class V>
bool lru_map<K, V>::find(const K& key, V& value)
{
  // 查询会改动链表，和写入、删除共用互斥锁。
  std::lock_guard l(lock);
  return _find(key, &value, NULL);
}

// 允许调用方在读取副本之前有条件地修改缓存值。
template <class K, class V>
bool lru_map<K, V>::find_and_update(const K& key, V *value, UpdateContext *ctx)
{
  // 从定位到复制结果都持锁，避免其他线程在回调前后插入修改。
  std::lock_guard l(lock);
  return _find(key, value, ctx);
}

// 以新值刷新键，并在返回前恢复容量约束。
template <class K, class V>
void lru_map<K, V>::_add(const K& key, V& value)
{
  typename std::map<K, entry>::iterator iter = entries.find(key);
  // 覆盖已有项时先删除旧排序记录，避免同键占据两个位置。
  if (iter != entries.end()) {
    entry& e = iter->second;
    entries_lru.erase(e.lru_iter);
  }

  // 新旧键都成为最近使用项，映射保存对应的新位置。
  entries_lru.push_front(key);
  entry& e = entries[key];
  e.value = value;
  e.lru_iter = entries_lru.begin();

  // 每轮淘汰尾部最旧的键，直到数量满足上限。
  while (entries.size() > max) {
    typename std::list<K>::reverse_iterator riter = entries_lru.rbegin();
    iter = entries.find(*riter);
    // ceph_assert(iter != entries.end());
    // 同时移除值和尾节点，避免索引与链表脱节。
    entries.erase(iter);
    entries_lru.pop_back();
  }
}


// 将写入和随后的淘汰作为一次受锁保护的操作。
template <class K, class V>
void lru_map<K, V>::add(const K& key, V& value)
{
  // 持锁直到两套容器都完成更新。
  std::lock_guard l(lock);
  _add(key, value);
}

// 按键删除时需要同时解除值与链表节点的关联。
template <class K, class V>
void lru_map<K, V>::erase(const K& key)
{
  // 与命中移位互斥，保证找到的链表位置仍然有效。
  std::lock_guard l(lock);
  typename std::map<K, entry>::iterator iter = entries.find(key);
  // 键已被淘汰时无需再次删除。
  if (iter == entries.end())
    return;

  entry& e = iter->second;
  // 先使用条目保存的迭代器摘链，再销毁条目。
  entries_lru.erase(e.lru_iter);
  entries.erase(iter);
}

#endif
