// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_SHAREDCACHE_H
#define CEPH_SHAREDCACHE_H

#include <map>
#include <list>
#ifdef WITH_CRIMSON
#include <boost/smart_ptr/local_shared_ptr.hpp>
#else
#include <memory>
#endif
#include "common/ceph_mutex.h"
#include "common/ceph_context.h"
#include "common/dout.h"

#include <unordered_map>

// 用有界强引用保留近期对象，用有序弱索引找回仍被外部持有的对象。
template <class K, class V>
class SharedLRU {
  // 借用上下文读取关闭配置并记录遗留引用。
  CephContext *cct;
// 按构建模式选择本地或标准共享指针，弱指针用于尝试重新取得所有权。
#ifdef WITH_CRIMSON
  using VPtr = boost::local_shared_ptr<V>;
  using WeakVPtr = boost::weak_ptr<V>;
#else
  using VPtr = std::shared_ptr<V>;
  using WeakVPtr = std::weak_ptr<V>;
#endif
  // 串行化两个索引、链表及计数变化，最后一次释放也要回到这把锁。
  ceph::mutex lock;
  // 仅限制链表保留的强引用数，外部持有的对象可以更多。
  size_t max_size;
  // 弱引用已失效但删除器尚未摘除记录时，查找方在此等候。
  ceph::condition_variable cond;
  // 只计链表中的节点，弱索引可能仍有更多键。
  unsigned size;
public:
  // 统计正在执行等待判定的精确查询和边界查询，包含尚未阻塞的调用。
  int waiting;
private:
  // 有序索引用键序支持范围扫描。
  using C = std::less<K>;
  // 强引用索引按键哈希定位链表位置。
  using H = std::hash<K>;
  // 每个驻留键对应一个可直接移位或删除的链表迭代器。
  std::unordered_map<K, typename std::list<std::pair<K, VPtr>>::iterator, H> contents;
  // 表头最近访问，表尾优先放弃缓存持有的强引用。
  std::list<std::pair<K, VPtr> > lru;

  // 弱指针用于提升，裸地址只用于核对延迟清理的对象身份。
  std::map<K, std::pair<WeakVPtr, V*>, C> weak_refs;

  // 持锁裁剪强引用，把可能触发删除器的最后一次释放推迟到锁外。
  void trim_cache(std::list<VPtr> *to_release) {
    // 每轮撤下一个最久未访问的节点，直到满足容量限制。
    while (size > max_size) {
      // 先在外层容器中保活，避免摘链时删除器重入同一把锁。
      to_release->push_back(lru.back().second);
      // 强索引和链表同步收缩，弱登记由删除器另行处理。
      lru_remove(lru.back().first);
    }
  }

  // 调用者在锁内移除驻留记录，并负责保证对象暂时存活。
  void lru_remove(const K& key) {
    auto i = contents.find(key);
    // 只有弱登记或键已不存在时无需调整计数。
    if (i == contents.end())
      return;
    // 先销毁链表节点，再扣减数量并移除失效的迭代器。
    lru.erase(i->second);
    --size;
    contents.erase(i);
  }

  // 持锁提升已有驻留项或为重新取得的对象建立驻留项。
  void lru_add(const K& key, const VPtr& val, std::list<VPtr> *to_release) {
    auto i = contents.find(key);
    // 仍在链表时原地移到表头，迭代器保持有效。
    if (i != contents.end()) {
      lru.splice(lru.begin(), lru, i->second);
    } else {
      // 新驻留对象占用一个名额，记录表头位置供下次查找。
      ++size;
      lru.push_front(make_pair(key, val));
      contents[key] = lru.begin();
      // 容量为零时连新节点也会立即移交给锁外释放列表。
      trim_cache(to_release);
    }
  }

  // 最后一个强引用释放时，删除器回到弱索引注销原对象。
  void remove(const K& key, V *valptr) {
    // 与重新登记和主动清除互斥，使身份核对与擦除不可分开。
    std::lock_guard l{lock};
    auto i = weak_refs.find(key);
    // 同键可能已在强制清除后重建，旧删除器不能删掉新对象。
    if (i != weak_refs.end() && i->second.second == valptr) {
      weak_refs.erase(i);
    }
    // 唤醒等待弱登记消失的查询，让它们重新定位当前对象。
    cond.notify_all();
  }

  // 共享指针保存的删除器负责先注销再销毁对象。
  class Cleanup {
  public:
    // 删除器借用缓存，所有相关强引用必须在缓存销毁前释放。
    SharedLRU<K, V> *cache;
    // 保存键副本，使链表节点移除后仍能定位弱登记。
    K key;
    // 把本次登记的缓存和键绑定到对象生命周期。
    Cleanup(SharedLRU<K, V> *cache, K key) : cache(cache), key(key) {}
    // 由最后一个强引用的释放方执行清理。
    void operator()(V *ptr) {
      // 注销并通知后已退出缓存锁，再运行值对象的析构函数。
      cache->remove(key, ptr);
      delete ptr;
    }
  };

public:
  // 初始没有驻留对象，按指定强引用上限准备哈希桶。
  SharedLRU(CephContext *cct = NULL, size_t max_size = 20)
    : cct(cct),
      lock{ceph::make_mutex("SharedLRU::lock")},
      max_size(max_size),
      size(0), waiting(0) {
    // 预留桶只影响索引布局，真正的容量由裁剪逻辑控制。
    contents.rehash(max_size); 
  }
  
  // 关闭时调用方应已停止访问并归还所有外借引用。
  ~SharedLRU() {
    // 先清迭代器索引，再释放链表强引用，让删除器有机会注销。
    contents.clear();
    lru.clear();
    // 仍有弱登记意味着清理尚未完成，后续删除器仍会访问缓存。
    if (!weak_refs.empty()) {
      lderr(cct) << "leaked refs:\n";
      dump_weak_refs(*_dout);
      *_dout << dendl;
      if (cct->_conf.get_val<bool>("debug_asserts_on_shutdown")) {
	ceph_assert(weak_refs.empty());
      }
    }
  }

  // 在锁内读取当前驻留数量，不能据此判断弱索引是否为空。
  int get_count() {
    std::lock_guard locker{lock};
    return size;
  }

  // 替换借用的上下文，调用方需自行协调并发访问。
  void set_cct(CephContext *c) {
    cct = c;
  }

  void dump_weak_refs() {
    lderr(cct) << "leaked refs:\n";
    dump_weak_refs(*_dout);
    *_dout << dendl;
  }

  void dump_weak_refs(std::ostream& out) {
    for (const auto& [key, ref] : weak_refs) {
      out << __func__ << " " << this << " weak_refs: "
	  << key << " = " << ref.second
	  << " with " << ref.first.use_count() << " refs"
	  << std::endl;
    }
  }

  //clear all strong reference from the lru.
  // 逐项放弃缓存强引用，外部持有的值仍能由弱索引找回。
  void clear() {
    // 每轮单独取锁，其他操作可以在两次淘汰之间插入。
    while (true) {
      // 局部强引用先于锁对象构造，离开本轮时先解锁再释放。
      VPtr val; // release any ref we have after we drop the lock
      std::lock_guard locker{lock};
      // 锁内确认链表已空才结束。
      if (size == 0)
        break;

      // 保活尾项后再摘链，避免持锁触发注销。
      val = lru.back().second;
      lru_remove(lru.back().first);
    }
  }

  // 撤回指定键的驻留引用，保留仍有效的弱登记。
  void clear(const K& key) {
    VPtr val; // release any ref we have after we drop the lock
    {
      // 在同一把锁内取得临时引用并解除驻留，阻止并发移位。
      std::lock_guard l{lock};
      auto i = weak_refs.find(key);
      // 若登记尚在则尝试保活，失效的弱引用无需等待。
      if (i != weak_refs.end()) {
	val = i->second.first.lock();
      }
      // 即使找不到登记也检查强索引，退出内层作用域后才释放临时引用。
      lru_remove(key);
    }
  }

  /* Clears weakrefs in the interval [from, to] -- note that to is inclusive */
  // 闭区间内只撤下驻留项，外部仍持有的对象不会立即从弱索引消失。
  void clear_range(
    const K& from,
    const K& to) {
    std::list<VPtr> vals; // release any refs we have after we drop the lock
    {
      // 持锁固定有序索引的上下界，要求起点不大于终点。
      std::lock_guard l{lock};
      // 下界包含起点，上界越过终点，使末键也参与清理。
      auto from_iter = weak_refs.lower_bound(from);
      auto to_iter = weak_refs.upper_bound(to);
      // 逐项暂存强引用，防止删除器在遍历期间改动弱索引。
      for (auto i = from_iter; i != to_iter; ) {
	vals.push_back(i->second.first.lock());
	// 先推进弱索引迭代器，本轮只删除当前键的驻留项。
	lru_remove((i++)->first);
      }
    }
  }


  // 强制解除两种索引，即使外部仍持有旧值也允许同键重新登记。
  void purge(const K &key) {
    VPtr val; // release any ref we have after we drop the lock
    {
      // 将弱登记移除和摘链放在同一临界区，避免查询看见中间状态。
      std::lock_guard l{lock};
      auto i = weak_refs.find(key);
      if (i != weak_refs.end()) {
	// 尝试保活旧对象，把可能的最后释放推迟到解锁之后。
	val = i->second.first.lock();
        // 主动断开按键查找旧对象的路径。
        weak_refs.erase(i);
      }
      // 同时取消缓存自身的强引用，外部引用仍然有效。
      lru_remove(key);
    }
  }

  // 修改强引用上限，缩容时把超额对象留到解锁后释放。
  void set_size(size_t new_size) {
    std::list<VPtr> to_release;
    {
      // 上限变更与裁剪互斥于新条目加入。
      std::lock_guard l{lock};
      max_size = new_size;
      // 扩容无需搬动现有条目，缩容按旧到新的顺序淘汰。
      trim_cache(&to_release);
    }
  }

  // Returns K key s.t. key <= k for all currently cached k,v
  // 读取弱索引中最小的键，调用方必须保证取值时索引非空。
  K cached_key_lower_bound() {
    std::lock_guard l{lock};
    return weak_refs.begin()->first;
  }

  // 查找首个不小于目标的键，越过最大键时退回最大项供相邻版本去重。
  VPtr lower_bound(const K& key) {
    VPtr val;
    std::list<VPtr> to_release;
    {
      // 条件等待会暂时释放锁，醒来后必须重新查询弱索引。
      std::unique_lock l{lock};
      // 在锁内登记本次查询，完成谓词检查后再扣回。
      ++waiting;
      cond.wait(l, [this, &key, &val, &to_release] {
        // 空表直接返回空指针，无需等未来插入。
        if (weak_refs.empty()) {
          return true;
        }
        // 每次被唤醒都重算候选，不能沿用解锁前的迭代器。
        auto i = weak_refs.lower_bound(key);
        // 目标大于所有键时仍有候选，因为前面已排除空表。
        if (i == weak_refs.end()) {
          --i;
        }
        // 提升成功才可刷新驻留次序并把对象交给调用方。
        if (val = i->second.first.lock(); val) {
          lru_add(i->first, val, &to_release);
          return true;
        } else {
          // 候选正在注销，释放锁等待删除器通知后再选。
          return false;
        }
      });
      --waiting;
    }
    return val;
  }
  // 按键序查找严格后继，跳过失效项且不改变驻留顺序。
  bool get_next(const K &key, std::pair<K, VPtr> *next) {
    std::pair<K, VPtr> r;
    {
      // 持锁定位并取得强引用，输出旧值的释放留到锁外。
      std::lock_guard l{lock};
      VPtr next_val;
      // 从大于起点的第一项开始，避免重复返回上一轮键。
      typename std::map<K, std::pair<WeakVPtr, V*>, C>::iterator i = weak_refs.upper_bound(key);

      // 失效的弱引用无需等待清理，继续向后寻找可提升的对象。
      while (i != weak_refs.end() &&
	     !(next_val = i->second.first.lock()))
	++i;

      // 遍历完仍未取得强引用时报告无后继。
      if (i == weak_refs.end())
	return false;

      // 输出可为空，此时仅判断后继存在性。
      if (next)
	r = make_pair(i->first, next_val);
    }
    // 在锁外覆盖调用方原有引用，避免其删除器重入。
    if (next)
      *next = r;
    return true;
  }
  // 需要值副本时先用强引用固定后继对象。
  bool get_next(const K &key, std::pair<K, V> *next) {
    std::pair<K, VPtr> r;
    // 复用按指针返回的查询，复制期间对象仍然存活。
    bool found = get_next(key, &r);
    // 未命中或仅探测存在性时无需解引用。
    if (!found || !next)
      return found;
    next->first = r.first;
    ceph_assert(r.second);
    // 在缓存锁外复制值，缓存锁并不保护对象内容。
    next->second = *(r.second);
    return found;
  }

  // 精确查找同时恢复驻留，只有记录正在注销时才等待。
  VPtr lookup(const K& key) {
    VPtr val;
    std::list<VPtr> to_release;
    {
      // 允许等待时让出锁，使最后一个引用的删除器可以完成注销。
      std::unique_lock l{lock};
      ++waiting;
      cond.wait(l, [this, &key, &val, &to_release] {
        // 每次重试重新定位键，检查登记是否已经移除。
        if (auto i = weak_refs.find(key); i != weak_refs.end()) {
          // 弱引用提升成功才刷新链表，超额对象留待锁外释放。
          if (val = i->second.first.lock(); val) {
            lru_add(key, val, &to_release);
            return true;
          } else {
            // 已失效但仍登记时暂不报告缺失，等待清理方通知。
            return false;
          }
        } else {
          // 没有登记即可返回空指针，无需等别人创建。
          return true;
        }
      });
      --waiting;
    }
    return val;
  }
  // 在同一临界区内复用现有对象或登记默认构造的新对象。
  VPtr lookup_or_create(const K &key) {
    VPtr val;
    std::list<VPtr> to_release;
    {
      // 持锁从查找到登记，避免并发调用为同键各建一个值。
      std::unique_lock l{lock};
      cond.wait(l, [this, &key, &val] {
        // 存在登记时尝试提升，不能把注销中的对象当成空缺。
        if (auto i = weak_refs.find(key); i != weak_refs.end()) {
          if (val = i->second.first.lock(); val) {
            return true;
          } else {
            // 释放锁等待旧删除器摘除记录，再从头判定。
            return false;
          }
        } else {
          // 没有弱登记时结束等待，允许下方创建。
          return true;
        }
      });
      // 仅在未取得现有对象时分配，绑定最后释放时的注销操作。
      if (!val) {
        val = VPtr{new V{}, Cleanup{this, key}};
        // 同时登记弱引用和原地址，供后续身份核对。
        weak_refs.insert(make_pair(key, make_pair(val, val.get())));
      }
      // 无论新建或复用都提升到表头，裁剪引用在锁外归还。
      lru_add(key, val, &to_release);
    }
    return val;
  }

  /**
   * empty()
   *
   * Returns true iff there are no live references left to anything that has been
   * in the cache.
   */
  // 在锁内判断弱登记是否为空，主动清除过的外借值不在统计内。
  bool empty() {
    std::lock_guard l{lock};
    return weak_refs.empty();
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
  // 仅在键缺失时接管传入裸指针，命中时调用者仍须自行释放候选。
  VPtr add(const K& key, V *value, bool *existed = NULL) {
    VPtr val;
    std::list<VPtr> to_release;
    {
      typename std::map<K, std::pair<WeakVPtr, V*>, C>::iterator actual;
      // 唤醒后继续持锁完成插入，防止同键检查与登记之间被抢入。
      std::unique_lock l{lock};
      cond.wait(l, [this, &key, &actual, &val] {
	  // 重新计算下界，既用于判断同键也可作为插入提示。
	  actual = weak_refs.lower_bound(key);
	  // 下界可能是更大的键，必须核对相等才可复用。
	  if (actual != weak_refs.end() && actual->first == key) {
	    val = actual->second.first.lock();
	    // 已有对象仍存活时立即结束等待。
	    if (val) {
	      return true;
	    } else {
	      // 旧对象的最后引用已释放，等待删除器移除弱登记。
	      return false;
	    }
	  } else {
	    // 无同键登记即可继续插入。
	    return true;
	  }
      });

      // 复用命中值时不包装传入指针，按需告知调用方释放它。
      if (val) {
	if (existed) {
	  *existed = true;
	}
      } else {
	// 未命中时向调用方报告所有权将转入缓存返回的共享指针。
	if (existed) {
	  *existed = false;
	}
	// 绑定清理器并用先前的下界位置登记新对象。
	val = VPtr(value, Cleanup(this, key));
	weak_refs.insert(actual, make_pair(key, make_pair(val, value)));
      }
      // 两条路径都刷新访问顺序，淘汰对象在离开临界区后释放。
      lru_add(key, val, &to_release);
    }
    return val;
  }

  friend class SharedLRUTest;
};

#endif
