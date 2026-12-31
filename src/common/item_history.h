// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <list>
#include <mutex>

/*

Keep a history of item values so that readers can dereference the pointer to
the latest value and continue using it as long as they want.  This container
is only appropriate for values that are updated a handful of times over their
total lifetime.

*/

// 消息连接更新地址后仍保留旧版本，已借出的引用只在容器存活期间有效。
template<class T>
class safe_item_history {
private:
  // 互斥量只串行化写者，读者不经此锁。
  std::mutex lock;
  // 链表追加不会移动旧节点，所有版本随容器一起释放。
  std::list<T> history;
  // 当前指针不是原子变量，并发读写该指针仍需外部同步。
  T *current = nullptr;

public:
  // 先建立默认版本，使首次赋值之前也能解引用。
  safe_item_history() {
    history.emplace_back(T());
    // 当前指针借用链表节点，不单独释放。
    current = &history.back();
  }

  // readers are lock-free
  // 直接借出读取时选中的版本，之后追加不会修改这个对象。
  const T& operator*() const {
    return *current;
  }
  // 通过只读指针访问成员，调用方不会取得节点所有权。
  const T *operator->() const {
    return current;
  }

  // writes are serialized
  // 复制出独立版本后才切换当前地址。
  const T& operator=(const T& other) {
    // 将追加和取尾节点放在同一临界区，避免另一写者先追加自己的版本。
    std::lock_guard l(lock);
    // 若复制抛出异常，当前指针尚未改动，作用域退出时自动解锁。
    history.push_back(other);
    current = &history.back();
    // 在释放写锁前确定返回引用，后续写者只会追加新节点。
    return *current;
  }

};
