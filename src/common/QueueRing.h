// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef QUEUE_RING_H
#define QUEUE_RING_H

#include "common/ceph_mutex.h"

#include <list>
#include <atomic>
#include <vector>

// 读写双方各自按票号循环选桶，只在选中的桶里等待或交付。
template <class T>
class QueueRing {
  // 每个桶独立维护先进先出的链表和等待者。
  struct QueueBucket {
    // 同一把锁覆盖判空、追加和摘取，其他桶可同时进出。
    ceph::mutex lock = ceph::make_mutex("QueueRing::QueueBucket::lock");
    // 只有分到本桶的读者在这里等待。
    ceph::condition_variable cond;
    // 节点保存值的副本，出队时再赋给调用者。
    typename std::list<T> entries;

    // 新桶没有积压项，也没有等待者。
    QueueBucket() {}
    // 复制时源桶需保持稳定，新桶独立构造锁和条件变量。
    QueueBucket(const QueueBucket& rhs) {
      entries = rhs.entries;
    }

    // 在桶内完成空到非空的通知与数据发布。
    void enqueue(const T& entry) {
      // 先排除正在检查链表的读者。
      lock.lock();
      // 只在空桶迎来首项时唤醒本桶所有等待者。
      if (entries.empty()) {
        cond.notify_all();
      }
      // 通知后仍持锁，读者重新取得锁时才能看到追加的副本。
      entries.push_back(entry);
      // 释放桶锁后等待者才可竞争队首。
      lock.unlock();
    }

    // 阻塞到本桶可读，调用者提供可写的结果地址。
    void dequeue(T *entry) {
      // 等待和取值共享同一个可暂时释放的锁。
      std::unique_lock l(lock);
      // 其他被唤醒的读者可能先取走元素，每次醒来都要重查。
      while (entries.empty()) {
        // 睡眠期间释放桶锁，让写者能够追加。
        cond.wait(l);
      };
      ceph_assert(!entries.empty());
      // 先复制结果，再销毁链表持有的那一份。
      *entry = entries.front();
      entries.pop_front();
    };
  };

  // 固定桶数组使等待读写期间桶地址保持稳定。
  std::vector<QueueBucket> buckets;
  // 读写取模共用构造时的桶数。
  int num_buckets;

  // 读票只决定等待哪个桶，不能证明已有对应数据。
  std::atomic<int64_t> cur_read_bucket = { 0 };
  // 写票在实际追加之前领取，并发写入可能按不同次序完成。
  std::atomic<int64_t> cur_write_bucket = { 0 };

public:
  // 桶数必须为正，后续每次选桶都用它作除数。
  QueueRing(int n) : buckets(n), num_buckets(n) {
  }

  // 写票从一开始，原子递增只负责分配票号。
  void enqueue(const T& entry) {
    buckets[++cur_write_bucket % num_buckets].enqueue(entry);
  };

  // 读票也从一开始，即使别的桶有数据也不跨桶取用。
  void dequeue(T *entry) {
    buckets[++cur_read_bucket % num_buckets].dequeue(entry);
  }
};

#endif
