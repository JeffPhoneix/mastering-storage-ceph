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

#ifndef CEPH_SHAREDPTR_REGISTRY_H
#define CEPH_SHAREDPTR_REGISTRY_H

#include <map>
#include <memory>
#include "common/ceph_mutex.h"
#include "include/ceph_assert.h"

/**
 * Provides a registry of shared_ptr<V> indexed by K while
 * the references are alive.
 */
// 同一键可复用仍在使用的对象，注册表自身不延长对象寿命。
template <class K, class V, class C = std::less<K> >
class SharedPtrRegistry {
public:
  // 扫描结果写入时，映射缓存把强引用交给事务应用回调持有，最后一份释放才触发删除器。
  typedef std::shared_ptr<V> VPtr;
  // 表内只保留弱引用，查找时必须尝试提升。
  typedef std::weak_ptr<V> WeakVPtr;
  // 统计已进入查找流程且尚未退出的调用，包括暂时释放锁的等待者。
  int waiting;
private:
  // 以整张表为粒度串行化查找、登记和删除器摘除条目。
  ceph::mutex lock = ceph::make_mutex("SharedPtrRegistry::lock");
  // 所有键共用通知，唤醒后要重新查找自己的键。
  ceph::condition_variable cond;
  // 弱引用用来取得所有权，裸地址只用来辨认删除器对应的实例。
  std::map<K, std::pair<WeakVPtr, V*>, C> contents;

  // 最后一份强引用释放时先解除登记，再销毁对象。
  class OnRemoval {
    // 删除器借用注册表，外部必须保证表活到所有删除器用完它。
    SharedPtrRegistry<K,V,C> *parent;
    // 复制键以便原始查找参数离开作用域后仍可定位条目。
    K key;
  public:
    // 将注册表和键绑定到强引用的控制块。
    OnRemoval(SharedPtrRegistry<K,V,C> *parent, K key) :
      parent(parent), key(key) {}
    // 清理时可能已有同键新对象，不能只按键删除。
    void operator()(V *to_remove) {
      {
	// 与显式移除及重新登记互斥，查找和地址比较必须在同一临界区。
	std::lock_guard l(parent->lock);
	typename std::map<K, std::pair<WeakVPtr, V*>, C>::iterator i =
	  parent->contents.find(key);
	// 只有当前登记仍指向待销毁实例时，旧删除器才有权摘除。
	if (i != parent->contents.end() &&
	    i->second.second == to_remove) {
	  // 先清掉过期弱引用，再唤醒等待该键的查找者。
	  parent->contents.erase(i);
	  parent->cond.notify_all();
	}
      }
      // 锁外执行对象析构，此时同键的新实例可能已经登记。
      delete to_remove;
    }
  };
  friend class OnRemoval;

public:
  // 初建时尚无查找者占用注册表。
  SharedPtrRegistry() :
    waiting(0)
  {}

  // 重置不自行加锁，调用方需排除并发访问。
  void reset() {
    // 等待者可能已放开互斥锁，仍不能在其等待期间清表。
    ceph_assert(!waiting);
    // 只丢弃索引，外部持有的强引用继续有效。
    contents.clear();
  }

  // 在表锁内判断是否还有登记项，包括尚未摘除的过期项。
  bool empty() {
    std::lock_guard l(lock);
    return contents.empty();
  }

  // 按键顺序寻找严格靠后的存活对象，可只探测是否存在。
  bool get_next(const K &key, std::pair<K, VPtr> *next) {
    std::pair<K, VPtr> r;
    {
      // 持锁遍历以免删除器使迭代器失效。
      std::lock_guard l(lock);
      VPtr next_val;
      // 从上次返回键的后继开始，避免分页重复。
      typename std::map<K, std::pair<WeakVPtr, V*>, C>::iterator i =
	contents.upper_bound(key);
      // 提升失败说明已无强引用，顺序遍历直接跳过该条目。
      while (i != contents.end() &&
	     !(next_val = i->second.first.lock()))
	++i;
      // 到达表尾时保持调用方输出不变。
      if (i == contents.end())
	return false;
      // 需要结果时在锁内固定键和强引用。
      if (next)
	r = std::make_pair(i->first, next_val);
    }
    // 锁外覆盖旧输出，避免释放其最后引用时删除器重入表锁。
    if (next)
      *next = r;
    return true;
  }

  
  // 按值复制后继对象，返回后调用方无需持有其强引用。
  bool get_next(const K &key, std::pair<K, V> *next) {
    // 强引用先于锁构造，退出时先解锁再释放引用。
    VPtr next_val;
    // 复制键和值期间保持登记表稳定，表锁不保护外部对值的修改。
    std::lock_guard l(lock);
    // 查找严格大于输入键的第一项。
    typename std::map<K, std::pair<WeakVPtr, V*>, C>::iterator i =
      contents.upper_bound(key);
    // 逐项跳过已进入删除流程的对象。
    while (i != contents.end() &&
	   !(next_val = i->second.first.lock()))
      ++i;
    // 没有可提升的候选时报告遍历结束。
    if (i == contents.end())
      return false;
    // 仅在请求输出时解引用并复制对象。
    if (next)
      *next = std::make_pair(i->first, *next_val);
    return true;
  }

  // 精确查找需要等过期条目摘除，缺键时返回空引用。
  VPtr lookup(const K &key) {
    // 用可释放再获取的锁衔接查表和条件等待。
    std::unique_lock l(lock);
    // 在首次查找前计入，等待期间也保持计数。
    waiting++;
    while (1) {
      // 每次醒来重新取迭代器，原条目可能已经替换。
      typename std::map<K, std::pair<WeakVPtr, V*>, C>::iterator i =
	contents.find(key);
      // 有登记不等于对象仍存活，需要在表锁内尝试取得强引用。
      if (i != contents.end()) {
	VPtr retval = i->second.first.lock();
	// 提升成功后由返回值维持对象寿命，退出前撤销本次计数。
	if (retval) {
	  waiting--;
	  return retval;
	}
      } else {
	// 已无登记时无需等待将来可能发生的创建。
	break;
      }
      // 弱引用已失效，等待时让删除器取得锁，醒来后重新检查。
      cond.wait(l);
    }
    // 未命中也要结束本次查找的计数。
    waiting--;
    return VPtr();
  }

  // 让竞争同一缺失键的调用在锁内完成检查和默认构造。
  VPtr lookup_or_create(const K &key) {
    // 直到发布新条目或复用现有实例才结束临界区，等待时暂时让锁。
    std::unique_lock l(lock);
    // 将可能跨越多次等待的调用只计入一次。
    waiting++;
    while (1) {
      // 每轮重新查询，其他等待者可能先一步完成创建。
      typename std::map<K, std::pair<WeakVPtr, V*>, C>::iterator i =
	contents.find(key);
      // 对已有登记尝试提升，不能直接使用表内裸地址。
      if (i != contents.end()) {
	VPtr retval = i->second.first.lock();
	// 命中时撤销计数并返回同一控制块的强引用。
	if (retval) {
	  waiting--;
	  return retval;
	}
      } else {
	// 确认键已空出才进入构造路径。
	break;
      }
      // 等待过期条目被移除，其他键的通知也会使本轮重新查表。
      cond.wait(l);
    }
    // 持锁构造使后续同键查找只能看到登记后的结果。
    V *ptr = new V();
    // 首份强引用安装删除器，负责最终摘除和释放。
    VPtr retval(ptr, OnRemoval(this, key));
    // 同时登记弱引用及实例地址，便于以后核对删除目标。
    contents.insert(std::make_pair(key, make_pair(retval, ptr)));
    // 新条目已可供后续查找，结束本次计数。
    waiting--;
    return retval;
  }

  // 在锁内统计登记数，过期但尚未摘除的条目也算在内。
  unsigned size() {
    std::lock_guard l(lock);
    return contents.size();
  }

  // 主动解除键的登记，不强制回收仍有使用者的对象。
  void remove(const K &key) {
    // 与旧实例删除器互斥，允许之后为同键登记新实例。
    std::lock_guard l(lock);
    contents.erase(key);
    // 即使旧对象仍存活也通知等待者重新判断键是否可用。
    cond.notify_all();
  }

  // 带参创建只在键空缺时使用实参，命中不会覆盖现有内容。
  template<class A>
  VPtr lookup_or_create(const K &key, const A &arg) {
    // 在同一把表锁下决定复用还是用实参初始化。
    std::unique_lock l(lock);
    // 登记在途调用，等待时重置路径仍能看到该计数。
    waiting++;
    while (1) {
      // 每次重获锁都重新定位目标键。
      typename std::map<K, std::pair<WeakVPtr, V*>, C>::iterator i =
	contents.find(key);
      // 尝试取得已有实例的强引用以延续其寿命。
      if (i != contents.end()) {
	VPtr retval = i->second.first.lock();
	// 命中时忽略构造参数，映射缓存需要在返回后另行写入新值。
	if (retval) {
	  waiting--;
	  return retval;
	}
      } else {
	// 只有键已不存在才允许使用参数创建。
	break;
      }
      // 释放锁让旧删除器摘除条目，再竞争同键创建机会。
      cond.wait(l);
    }
    // 用调用方参数初始化首次登记的值，例如纠删码对象的哈希信息。
    V *ptr = new V(arg);
    // 将最终清理责任绑定到新实例的共享控制块。
    VPtr retval(ptr, OnRemoval(this, key));
    // 发布弱引用和对应的裸地址，注册表不持有强引用。
    contents.insert(std::make_pair(key, make_pair(retval, ptr)));
    // 撤销在途计数，将强引用交给创建者。
    waiting--;
    return retval;
  }

  friend class SharedPtrRegistryTest;
};

#endif
