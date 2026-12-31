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

#ifndef PRIORITY_QUEUE_H
#define PRIORITY_QUEUE_H

#include "include/ceph_assert.h"

#include "common/Formatter.h"
#include "common/OpQueue.h"

/**
 * Manages queue for normal and strict priority items
 *
 * On dequeue, the queue will select the lowest priority queue
 * such that the q has bucket > cost of front queue item.
 *
 * If there is no such queue, we choose the next queue item for
 * the highest priority queue.
 *
 * Before returning a dequeued item, we place into each bucket
 * cost * (priority/total_priority) tokens.
 *
 * enqueue_strict and enqueue_strict_front queue items into queues
 * which are serviced in strict priority order before items queued
 * with enqueue and enqueue_front
 *
 * Within a priority class, we schedule round robin based on the class
 * of type K used to enqueue items.  e.g. you could use entity_inst_t
 * to provide fairness for different clients.
 */
// 消息分发用队列标识作轮转键，外层锁需覆盖选队、移出和令牌更新。
template <typename T, typename K>
class PrioritizedQueue : public OpQueue <T, K> {
  // 只累加活跃普通级别的优先级，每级只计一次。
  int64_t total_priority;
  // 普通级别共用这一容量上限，也用它截断单项成本。
  int64_t max_tokens_per_subqueue;
  // 小任务按此下限计费，之后仍受桶容量限制。
  int64_t min_cost;

  // 成本和任务一起排队，选择时只需查看当前键的首项。
  typedef std::list<std::pair<unsigned, T> > ListPairs;

  // 一个优先级共享一桶令牌，桶内按键逐次轮转。
  struct SubQueue {
  private:
    // 每个键对应独立的有序任务链。
    typedef std::map<K, ListPairs> Classes;
    // 排空即删键，保证轮转时能直接访问链首。
    Classes q;
    // 余额与容量同用调度成本单位，严格队列无需充值。
    unsigned tokens, max_tokens;
    // 统计所有键下的任务数，与键的数量分开。
    int64_t size;
    // 游标指向下一次服务的键，空表时等于尾后位置。
    typename Classes::iterator cur;
  public:
    // 副本保留余额和积压量，游标从新表首键开始。
    SubQueue(const SubQueue &other)
      : q(other.q),
	tokens(other.tokens),
	max_tokens(other.max_tokens),
	size(other.size),
	cur(q.begin()) {}
    // 初建没有令牌，普通桶由外层补设容量。
    SubQueue()
      : tokens(0),
	max_tokens(0),
	size(0), cur(q.begin()) {}
    // 创建普通级别时写入容量，此操作不补发令牌。
    void set_max_tokens(unsigned mt) {
      max_tokens = mt;
    }
    // 返回桶能累积的最大余额。
    unsigned get_max_tokens() const {
      return max_tokens;
    }
    // 选队时读取当前余额，尚未扣费。
    unsigned num_tokens() const {
      return tokens;
    }
    // 累加本轮分得的份额并限制结余。
    void put_tokens(unsigned t) {
      tokens += t;
      // 超过容量的部分不留给下一轮。
      if (tokens > max_tokens) {
	tokens = max_tokens;
      }
    }
    // 扣减服务成本，余额不足时避免无符号下溢。
    void take_tokens(unsigned t) {
      // 只有扣完仍有结余才直接相减。
      if (tokens > t) {
	tokens -= t;
      } else {
	tokens = 0;
      }
    }
    // 将任务所有权交给指定键的链尾。
    void enqueue(K cl, unsigned cost, T &&item) {
      q[cl].push_back(std::make_pair(cost, std::move(item)));
      // 首个键出现时建立游标，后续插入不抢当前轮次。
      if (cur == q.end())
	cur = q.begin();
      // 每次入队按任务计数，即使复用已有键。
      size++;
    }
    // 头插只改变键内次序，不提前该键在本级的轮次。
    void enqueue_front(K cl, unsigned cost, T &&item) {
      q[cl].push_front(std::make_pair(cost, std::move(item)));
      // 没有当前键时才从表首启动轮转。
      if (cur == q.end())
	cur = q.begin();
      size++;
    }
    // 返回当前键首项的引用，移除节点后不可再用。
    std::pair<unsigned, T> &front() const {
      // 非空表和有效游标是读取成本及移动任务的共同前提。
      ceph_assert(!(q.empty()));
      ceph_assert(cur != q.end());
      return cur->second.front();
    }
    // 每次取一个任务就轮换一次，即使本键仍有积压。
    T pop_front() {
      ceph_assert(!(q.empty()));
      ceph_assert(cur != q.end());
      // 先移动载荷再销毁节点，外层若已取走载荷则忽略此返回值。
      T ret = std::move(cur->second.front().second);
      cur->second.pop_front();
      // 最后一项出队时先推进游标，再擦除旧键。
      if (cur->second.empty()) {
	q.erase(cur++);
      } else {
	// 保留仍有任务的键，下一轮从它的后继开始。
	++cur;
      }
      // 到尾后绕回最小键，表空时首尾相等。
      if (cur == q.end()) {
	cur = q.begin();
      }
      // 只减去本次取走的一项。
      size--;
      return ret;
    }
    // 返回任务总数，转无符号前检查是否多扣。
    unsigned length() const {
      ceph_assert(size >= 0);
      return (unsigned)size;
    }
    // 没有活跃键就没有待取任务。
    bool empty() const {
      return q.empty();
    }
    // 从本级撤销整个键，并修复可能指向该键的游标。
    void remove_by_class(K k, std::list<T> *out) {
      typename Classes::iterator i = q.find(k);
      // 该键可能只在别的优先级排队。
      if (i == q.end()) {
	return;
      }
      // 一次扣掉该键下所有任务。
      size -= i->second.size();
      // 必须在删除映射前移开当前游标。
      if (i == cur) {
	++cur;
      }
      // 有接收方时才转移载荷，否则随键销毁。
      if (out) {
	// 逆序遍历再头插，保留本链原先的先后次序。
	for (typename ListPairs::reverse_iterator j =
	       i->second.rbegin();
	     j != i->second.rend();
	     ++j) {
	  out->push_front(std::move(j->second));
	}
      }
      // 此时可连同成本记录一起释放整条链。
      q.erase(i);
      // 被删的是末键时从剩余首键继续。
      if (cur == q.end()) {
	cur = q.begin();
      }
    }

    void dump(ceph::Formatter *f) const {
      f->dump_int("tokens", tokens);
      f->dump_int("max_tokens", max_tokens);
      f->dump_int("size", size);
      f->dump_int("num_keys", q.size());
      if (!empty()) {
	f->dump_int("first_item_cost", front().first);
      }
    }
  };

  // 按优先级数值升序存储，反向首项即最高级。
  typedef std::map<unsigned, SubQueue> SubQueues;
  // 严格级别独立排队，不参加普通令牌分配。
  SubQueues high_queue;
  // 普通级别仅在有任务时占用一个桶。
  SubQueues queue;

  // 查找或创建普通桶，同级追加不重复增加权重。
  SubQueue *create_queue(unsigned priority) {
    typename SubQueues::iterator p = queue.find(priority);
    // 复用既有游标与余额。
    if (p != queue.end()) {
      return &p->second;
    }
    // 新级别从下一次分配开始参与分母。
    total_priority += priority;
    SubQueue *sq = &queue[priority];
    // 初始余额为零，只设置可积累上限。
    sq->set_max_tokens(max_tokens_per_subqueue);
    return sq;
  }

  // 普通级别排空后同时移除桶和分配权重。
  void remove_queue(unsigned priority) {
    // 必须是已登记的级别，防止重复减权。
    ceph_assert(queue.count(priority));
    queue.erase(priority);
    total_priority -= priority;
    // 所有剩余权重都非负。
    ceph_assert(total_priority >= 0);
  }

  // 每次普通出队后按剩余活跃级别分配本次成本。
  void distribute_tokens(unsigned cost) {
    // 队列排空或只剩零优先级时不能用总权重作除数。
    if (total_priority == 0) {
      return;
    }
    // 遍历仍有任务的桶，刚获服务但未排空的桶也参与。
    for (typename SubQueues::iterator i = queue.begin();
	 i != queue.end();
	 ++i) {
      // 整数份额向下取整后再加一，份额为零也能获得令牌。
      i->second.put_tokens(((i->first * cost) / total_priority) + 1);
    }
  }

public:
  // 保存普通队列的容量与成本参数，尚无活跃级别。
  PrioritizedQueue(unsigned max_per, unsigned min_c)
    : total_priority(0),
      max_tokens_per_subqueue(max_per),
      min_cost(min_c)
  {}

  // 分别累加两组中各级的任务数。
  unsigned length() const {
    unsigned total = 0;
    // 普通桶存在就应至少有一项。
    for (typename SubQueues::const_iterator i = queue.begin();
	 i != queue.end();
	 ++i) {
      ceph_assert(i->second.length());
      total += i->second.length();
    }
    // 严格桶虽不参与权重，也占用待处理名额。
    for (typename SubQueues::const_iterator i = high_queue.begin();
	 i != high_queue.end();
	 ++i) {
      ceph_assert(i->second.length());
      total += i->second.length();
    }
    return total;
  }

  // 跨所有级别撤销同一键，消息分发方可逐项清退节流额度。
  void remove_by_class(K k, std::list<T> *out = 0) final {
    // 先按升序清普通级别，每批结果插在此前结果之前。
    for (typename SubQueues::iterator i = queue.begin();
	 i != queue.end();
	 ) {
      // 只移除该键，其他键继续轮转。
      i->second.remove_by_class(k, out);
      // 最后一个键离开后须同步扣除本级权重。
      if (i->second.empty()) {
	unsigned priority = i->first;
	// 先保存下一位置，删除后原迭代器失效。
	++i;
	remove_queue(priority);
      } else {
	++i;
      }
    }
    // 再清严格级别，其移出项会排在普通项之前。
    for (typename SubQueues::iterator i = high_queue.begin();
	 i != high_queue.end();
	 ) {
      // 在每个严格级别查找相同的键。
      i->second.remove_by_class(k, out);
      // 空的严格桶可直接删除，无需改普通权重。
      if (i->second.empty()) {
	high_queue.erase(i++);
      } else {
	++i;
      }
    }
  }

  // 严格任务不计成本，同键按到达次序追加。
  void enqueue_strict(K cl, unsigned priority, T&& item) final {
    high_queue[priority].enqueue(cl, 0, std::move(item));
  }

  // 只把任务提前到指定严格级别的同键队首。
  void enqueue_strict_front(K cl, unsigned priority, T&& item) final {
    high_queue[priority].enqueue_front(cl, 0, std::move(item));
  }

  // 普通尾插先确定实际记账成本。
  void enqueue(K cl, unsigned priority, unsigned cost, T&& item) final {
    // 过小的成本提升到配置下限。
    if (cost < min_cost)
      cost = min_cost;
    // 成本最多记一桶，等于容量时仍无法通过严格小于判断。
    if (cost > max_tokens_per_subqueue)
      cost = max_tokens_per_subqueue;
    // 在对应级别登记权重后交给键内链表。
    create_queue(priority)->enqueue(cl, cost, std::move(item));
  }

  // 普通头插与尾插采用相同的成本边界。
  void enqueue_front(K cl, unsigned priority, unsigned cost, T&& item) final {
    // 先应用下限，避免头插绕过最低收费。
    if (cost < min_cost)
      cost = min_cost;
    // 若下限超过容量，以最后应用的容量为准。
    if (cost > max_tokens_per_subqueue)
      cost = max_tokens_per_subqueue;
    // 保留本级游标，把任务放在该键已有任务之前。
    create_queue(priority)->enqueue_front(cl, cost, std::move(item));
  }

  // 判空需检查两张表，零权重也可能有普通任务。
  bool empty() const final {
    ceph_assert(total_priority >= 0);
    // 有正权重时必须能找到普通桶。
    ceph_assert((total_priority == 0) || !(queue.empty()));
    return queue.empty() && high_queue.empty();
  }

  // 调用者持有外层同步保护并确认有任务后才能取出。
  T dequeue() final {
    ceph_assert(!empty());

    // 只要严格队列有积压，就跳过普通选队与充值。
    if (!(high_queue.empty())) {
      // 从最高严格级别取当前键的载荷。
      T ret = std::move(high_queue.rbegin()->second.front().second);
      // 摘掉已移动的节点并轮转该级的键。
      high_queue.rbegin()->second.pop_front();
      // 本级耗尽后移除，下一次重新确定最高级别。
      if (high_queue.rbegin()->second.empty()) {
	high_queue.erase(high_queue.rbegin()->first);
      }
      return ret;
    }

    // if there are multiple buckets/subqueues with sufficient tokens,
    // we behave like a strict priority queue among all subqueues that
    // are eligible to run.
    // 从数值最小的普通级别开始，遇到首个合格桶就返回。
    for (typename SubQueues::iterator i = queue.begin();
	 i != queue.end();
	 ++i) {
      ceph_assert(!(i->second.empty()));
      // 余额必须严格大于首项成本，相等时继续查找。
      if (i->second.front().first < i->second.num_tokens()) {
	unsigned cost = i->second.front().first;
	// 仅命中令牌条件的路径主动扣费。
	i->second.take_tokens(cost);
	// 在弹出节点前接管任务，随后只使用保存的成本。
	T ret = std::move(i->second.front().second);
	i->second.pop_front();
	// 先删空桶，避免向已排空级别分配份额。
	if (i->second.empty()) {
	  remove_queue(i->first);
	}
	// 用更新后的总权重给余下各桶充值。
	distribute_tokens(cost);
	return ret;
      }
    }

    // if no subqueues have sufficient tokens, we behave like a strict
    // priority queue.
    // 所有桶均未达标时直接选最高普通级别，无需等待令牌。
    unsigned cost = queue.rbegin()->second.front().first;
    T ret = std::move(queue.rbegin()->second.front().second);
    // 兜底路径轮转键但不扣令牌。
    queue.rbegin()->second.pop_front();
    // 若本级刚好排空，先从分母去掉它。
    if (queue.rbegin()->second.empty()) {
      remove_queue(queue.rbegin()->first);
    }
    // 即使兜底也按本次成本给剩余桶充值。
    distribute_tokens(cost);
    return ret;
  }

  void dump(ceph::Formatter *f) const final {
    f->dump_int("total_priority", total_priority);
    f->dump_int("max_tokens_per_subqueue", max_tokens_per_subqueue);
    f->dump_int("min_cost", min_cost);
    f->open_array_section("high_queues");
    for (typename SubQueues::const_iterator p = high_queue.begin();
	 p != high_queue.end();
	 ++p) {
      f->open_object_section("subqueue");
      f->dump_int("priority", p->first);
      p->second.dump(f);
      f->close_section();
    }
    f->close_section();
    f->open_array_section("queues");
    for (typename SubQueues::const_iterator p = queue.begin();
	 p != queue.end();
	 ++p) {
      f->open_object_section("subqueue");
      f->dump_int("priority", p->first);
      p->second.dump(f);
      f->close_section();
    }
    f->close_section();
  }

  void print(std::ostream &ostream) const final {
    ostream << get_op_queue_type_name(get_type());
  }

  // 对外标识采用令牌分配的优先队列策略。
  op_queue_type_t get_type() const final {
    return op_queue_type_t::PrioritizedQueue;
  }
};

#endif
