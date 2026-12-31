// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef MAPCACHER_H
#define MAPCACHER_H

#include "include/Context.h"
#include "include/expected.hpp"
#include "common/sharedptr_registry.hpp"

#include <boost/optional.hpp>

#include <map>
#include <set>

namespace MapCacher {
// 用同一事务承接键变更和可读通知，具体提交由外部驱动。
/**
 * Abstraction for ordering key updates
 */
template<typename K, typename V>
class Transaction {
public:
  /// Std::set keys according to map
  // 将一批覆盖写加入事务，此时底层读取尚可能返回旧值。
  virtual void set_keys(
    const std::map<K, V> &keys ///< [in] keys/values to std::set
    ) = 0;

  /// Remove keys
  // 将删除加入同一排序路径，避免绕过先前的写入。
  virtual void remove_keys(
    const std::set<K> &to_remove ///< [in] keys to remove
    ) = 0;

  /// Add context to fire when data is readable
  // 事务接管回调，变更可读后释放它所持的在途引用。
  virtual void add_callback(
    Context *c ///< [in] Context to fire on readable
    ) = 0;
  // 允许经接口销毁具体事务适配器。
  virtual ~Transaction() {}
};

// 提供底层已可读的数据，调用者另行合并尚未应用的变更。
/**
 * Abstraction for fetching keys
 */
template<typename K, typename V>
class StoreDriver {
public:
  /// Returns requested key values
  // 批量读取存在的键，缺失项不必填入结果。
  virtual int get_keys(
    const std::set<K> &keys,   ///< [in] keys requested
    std::map<K, V> *got  ///< [out] values for keys obtained
    ) = 0; ///< @return error value

  /// Returns next key
  // 查找严格大于起点的首项，耗尽时返回 -ENOENT。
  virtual int get_next(
    const K &key,       ///< [in] key after which to get next
    std::pair<K, V> *next    ///< [out] first key after key
    ) = 0; ///< @return 0 on success, -ENOENT if there is no next

  // 与严格后继查询不同，起点本身存在时也可返回。
  virtual int get_next_or_current(
    const K &key,       ///< [in] key at-which-or-after to get
    std::pair<K, V> *next_or_current
    ) = 0; ///< @return 0 on success, -ENOENT if there is no next

  // 经基类指针释放驱动时调用具体实现的析构函数。
  virtual ~StoreDriver() {}
};

// 以在途值覆盖底层读结果，调用方须协调同一键的值更新和读取。
/**
 * Uses SharedPtrRegistry to cache objects of in progress writes
 * allowing the user to read/write a consistent view of the map
 * without flushing writes.
 */
template<typename K, typename V>
class MapCacher {
private:
  // 借用存储驱动，缓存不接管其生命周期。
  StoreDriver<K, V> *driver;

  // 注册表弱引用每个在途槽，槽中无值表示待删除，查不到槽才回读底层。
  SharedPtrRegistry<K, boost::optional<V> > in_progress;
  // 同键重叠事务共享一个槽，最后一个强引用消失才触发注销。
  typedef typename SharedPtrRegistry<K, boost::optional<V> >::VPtr VPtr;
  // 回调容器为本批槽续命，回调销毁时成批归还引用。
  typedef ContainerContext<std::set<VPtr> > TransHolder;

public:
  // 绑定批量及顺序读取所需的驱动。
  MapCacher(StoreDriver<K, V> *driver) : driver(driver) {}

  // 无等待者且外部已排除并发访问时可直接丢弃登记，不补写事务。
  void reset() {
    in_progress.reset();
  }

  /// Flush all pending writes/removals into a Transaction, then reset.
  /// This ensures in-flight cached state is persisted before the cache
  /// is cleared (e.g. on PG interval change).
  // 把当前可遍历的变更追加到调用方事务后清表，返回时并未等待事务应用。
  void flush_and_reset(Transaction<K, V> *t) {
    std::map<K, V> to_set;
    std::set<K> to_remove;
    // 后继查询严格排除起点，需保证待收集的键都大于默认构造的键。
    K key{};
    std::pair<K, boost::optional<V>> cached;
    // 每轮复制一个仍存活的槽，按其最终状态分流。
    while (in_progress.get_next(key, &cached)) {
      // 有值时保留最新写入，即使该键之前曾待删除。
      if (cached.second) {
        to_set[cached.first] = cached.second.get();
      } else {
        // 空槽代表显式删除，不能仅从写入集合中省略。
        to_remove.insert(cached.first);
      }
      // 将本轮键作为排他起点，防止重复收集。
      key = cached.first;
    }
    // 有写入才向事务追加批量设置操作。
    if (!to_set.empty()) {
      t->set_keys(to_set);
    }
    // 单独追加删除集合，避免底层旧值继续可见。
    if (!to_remove.empty()) {
      t->remove_keys(to_remove);
    }
    // 清除登记不取消先前回调，事务的提交和排序仍由调用者负责。
    in_progress.reset();
  }

  // 合并在途和底层的严格后继，跳过被删除标记遮住的键。
  /// Fetch first key/value std::pair after specified key
  int get_next(
    K key,               ///< [in] key after which to get next
    std::pair<K, V> *next     ///< [out] next key
    ) {
    // 每跳过一个删除标记就用新的排他起点重新查两侧。
    while (true) {
      std::pair<K, boost::optional<V> > cached;
      std::pair<K, V> store;
      // 缓存候选可能是写入值，也可能仅表示删除。
      bool got_cached = in_progress.get_next(key, &cached);

      bool got_store = false;
      // 即使缓存有候选也需查询底层，以免跳过更小的键。
      int r = driver->get_next(key, &store);
      // 只有 -ENOENT 可视作该侧耗尽，其他读取错误原样上交。
      if (r < 0 && r != -ENOENT) {
	return r;
      } else if (r == 0) {
	got_store = true;
      }

      // 两侧均耗尽才向调用者报告没有下一项。
      if (!got_cached && !got_store) {
	return -ENOENT;
      // 缓存键更小或同键时优先，确保在途修改遮住旧值。
      } else if (
	got_cached &&
	(!got_store || store.first >= cached.first)) {
	// 有值即命中，输出指针为空时只报告存在。
	if (cached.second) {
	  if (next)
	    *next = make_pair(cached.first, cached.second.get());
	  return 0;
	} else {
	  // 从已删除键之后继续，两侧同名记录一起跳过。
	  key = cached.first;
	  continue; // value was cached as removed, recurse
	}
      } else {
	// 底层候选排在缓存之前时可直接返回。
	if (next)
	  *next = store;
	return 0;
      }
    }
    ceph_abort(); // not reachable
    return -EINVAL;
  } ///< @return error value, 0 on success, -ENOENT if no more entries

  // 将命中的键和值一起交给下一轮扫描使用。
  /// Fetch first key/value std::pair after specified key
  struct PosAndData {
    // 记录实际命中位置，可作为下次查询的排他起点。
    K last_key;
    // 保存该位置对应的可见值副本。
    V data;
  };
  // 用结果类型区分有效键值与负错误码。
  using MaybePosAndData = tl::expected<PosAndData, int>;

  // 为按值接收结果的调用者提供同样的后继合并规则。
  MaybePosAndData get_1st_after_key(
      K key  ///< [in] key after which to get next
  )
  {
    // 缺少驱动就无法判断底层是否有更早候选。
    ceph_assert(driver);
    // 每轮对比同一起点的两个候选，只有删除标记会推进后重试。
    while (true) {
      std::pair<K, boost::optional<V>> cached;
      // 先抓取在途槽的副本，保留其删除状态。
      bool got_cached = in_progress.get_next(key, &cached);

      ///\todo a driver->get_next() that returns an expected<K, V> would be nice
      bool got_store{false};
      std::pair<K, V> store;
      // 再读取底层后继，无后继时仍可能由缓存提供结果。
      int r = driver->get_next(key, &store);
      // 读取失败不能当作底层为空，保留原错误码。
      if (r < 0 && r != -ENOENT) {
        return tl::unexpected(r);
      } else if (r == 0) {
	got_store = true;
      }

      // 两边都无候选才结束扫描。
      if (!got_cached && !got_store) {
        return tl::unexpected(-ENOENT);
      } else if (got_cached && (!got_store || store.first >= cached.first)) {
	// 缓存排序靠前或同键时，只有非空槽可以返回。
	if (cached.second) {
	  return PosAndData{cached.first, *cached.second};
	} else {
	  // 删除标记同时屏蔽底层同键值，推进起点继续寻找。
	  key = cached.first;
	  continue;  // value was cached as removed, recurse
	}
      } else {
	// 底层键更早或缓存耗尽时返回底层值。
	return PosAndData{store.first, store.second};
      }
    }
    ceph_abort();  // not reachable
    return tl::unexpected(-EINVAL);
  }


  // 先发布本批在途值，再把写入和持有引用的回调交给事务。
  /// Adds operation setting keys to Transaction
  void set_keys(
    const std::map<K, V> &keys,  ///< [in] keys/values to std::set
    Transaction<K, V> *t    ///< [out] transaction to use
    ) {
    std::set<VPtr> vptrs;
    // 逐键获取共享槽，重复写入沿用先前事务持有的对象。
    for (auto i = keys.begin(); i != keys.end(); ++i) {
      VPtr ip = in_progress.lookup_or_create(i->first, i->second);
      // 无论是否新建，都把槽更新为本次值，撤销可能存在的删除标记。
      *ip = i->second;
      // 保留强引用，避免循环进入下一键时槽已被注销。
      vptrs.insert(ip);
    }
    // 把实际写入加入事务，缓存更新本身不会写到存储。
    t->set_keys(keys);
    // 回调持有整批引用直到可读通知，较晚事务仍可继续持有同一槽。
    t->add_callback(new TransHolder(vptrs));
  }

  // 在底层删除生效之前先用空槽屏蔽旧值。
  /// Adds operation removing keys to Transaction
  void remove_keys(
    const std::set<K> &keys,  ///< [in]
    Transaction<K, V> *t ///< [out] transaction to use
    ) {
    std::set<VPtr> vptrs;
    // 逐键登记删除，已在途的写入与本次删除共用槽。
    for (auto i = keys.begin(); i != keys.end(); ++i) {
      boost::optional<V> empty;
      VPtr ip = in_progress.lookup_or_create(*i, empty);
      // 即使查到的是旧写入也要显式清空其值。
      *ip = empty;
      // 暂存强引用，确保删除标记一直存活到回调接手。
      vptrs.insert(ip);
    }
    // 事务负责将对应键从底层移除。
    t->remove_keys(keys);
    // 可读回调销毁时释放本批引用，其他持有者仍可延长槽的寿命。
    t->add_callback(new TransHolder(vptrs));
  }

  // 将请求分为在途命中和底层补查两组，结果追加到调用方容器。
  /// Gets keys, uses cached values for unstable keys
  int get_keys(
    const std::set<K> &keys_to_get, ///< [in] std::set of keys to fetch
    std::map<K, V> *got             ///< [out] keys gotten
    ) {
    std::set<K> to_get;
    std::map<K, V> _got;
    // 逐键判断是否存在覆盖底层状态的在途槽。
    for (auto i = keys_to_get.begin();
	 i != keys_to_get.end();
	 ++i) {
      VPtr val = in_progress.lookup(*i);
      // 有槽时即使值为空也不能回读底层。
      if (val) {
	// 仅非空槽贡献结果，空槽表示逻辑上已删除。
	if (*val)
	  got->insert(make_pair(*i, val->get()));
	//else: value cached is empty, key doesn't exist
      } else {
	// 只有未登记的键才进入批量补查集合。
	to_get.insert(*i);
      }
    }
    // 底层结果先写入局部容器，隔离本次读取的错误。
    int r = driver->get_keys(to_get, &_got);
    // 失败直接返回，之前插入输出的缓存值不会撤回。
    if (r < 0)
      return r;
    // 成功后按键插入底层结果，已有输出项不会被覆盖。
    for (auto i = _got.begin(); i != _got.end(); ++i) {
      got->insert(*i);
    }
    return 0;
  } ///< @return error value, 0 on success
};
} // namespace

#endif
