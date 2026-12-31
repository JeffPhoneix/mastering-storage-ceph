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

#ifndef WP_QUEUE_H
#define WP_QUEUE_H

#include "OpQueue.h"

#include <optional>
#include <vector>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/rbtree.hpp>
#include <boost/intrusive/avl_set.hpp>

#include "include/ceph_assert.h"

namespace bi = boost::intrusive;

// 用裸键查侵入式树，查找阶段无需先分配节点。
template <typename T, typename S>
class MapKey
{
  public:
  // 判断查找键是否排在节点之前。
  bool operator()(const S i, const T &k) const
  {
    return i < k.key;
  }
  // 反向比较用于区分等键和后继。
  bool operator()(const T &k, const S i) const
  {
    return k.key < i;
  }
};

// 侵入式容器只负责脱链，由此删除器释放堆节点。
template <typename T>
class DelItem
{
  public:
  // 只在节点已从容器移除后销毁它。
  void operator()(T* delete_this)
    { delete delete_this; }
};

// 严格队列优先，普通队列按优先级抽选后再按成本筛选。
template <typename T, typename K>
class WeightedPriorityQueue :  public OpQueue <T, K>
{
  private:
    // 链表钩子嵌在任务节点中，摘链和销毁须配对。
    class ListPair : public bi::list_base_hook<>
    {
      public:
        // 保存入队成本，按资格出队时可由回调重新估价。
        unsigned cost;
        // 若载荷是裸指针，节点销毁不会释放指向的对象。
        T item;
        // 构造节点时接管载荷并记录本次报价。
        ListPair(unsigned c, T&& i) :
          cost(c),
          item(std::move(i))
	{}
    };
    // 每个分类键在本级红黑树中只占一个节点。
    class Klass : public bi::set_base_hook<>
    {
      // 同键任务串成双向链表，支持两端插入。
      typedef bi::list<ListPair> ListPairs;
      // 批量撤销时沿此迭代器逆向摘链。
      typedef typename ListPairs::iterator Lit;
      public:
        // 复制键值，挂树期间排序依据须保持不变。
        K key;		// klass
        // 链首决定本键下一次能交付的任务。
        ListPairs lp;
        // 新键先建立空链，由插入方紧接着放入首项。
        Klass(K& k) :
          key(k) {
        }
        // 销毁分类时递归释放尚未出队的任务节点。
        ~Klass() {
          lp.clear_and_dispose(DelItem<ListPair>());
        }
      // 按分类键升序组织同级轮转顺序。
      friend bool operator< (const Klass &a, const Klass &b)
        { return a.key < b.key; }
      // 较大键在同级树中靠后。
      friend bool operator> (const Klass &a, const Klass &b)
        { return a.key > b.key; }
      // 只比较键，积压数量不影响分类身份。
      friend bool operator== (const Klass &a, const Klass &b)
        { return a.key == b.key; }
      // 为每个任务单独分配节点并选择挂入端。
      void insert(unsigned cost, T&& item, bool front) {
        // 头插可让重新排队的任务先于本键积压项。
        if (front) {
          lp.push_front(*new ListPair(cost, std::move(item)));
        } else {
          // 正常到达的任务接在链尾。
          lp.push_back(*new ListPair(cost, std::move(item)));
        }
      }
      //Get the cost of the next item to dequeue
      // 普通抽选读取首项的入队成本，不移动游标。
      unsigned get_cost() const {
        ceph_assert(!empty());
        return lp.begin()->cost;
      }
      // 从非空链首移交一项并回收其节点。
      T pop() {
	ceph_assert(!lp.empty());
	// 先移出载荷，防止销毁节点时连同结果一起释放。
	T ret = std::move(lp.begin()->item);
        // 摘链后立即删除容器不负责管理的节点。
        lp.erase_and_dispose(lp.begin(), DelItem<ListPair>());
        return ret;
      }
      // 本键排空后上层可撤掉对应树节点。
      bool empty() const {
        return lp.empty();
      }
      // 返回当前键的链长，不包括同级其他键。
      unsigned get_size() const {
	return lp.size();
      }
      // 撤销已挂树的非空分类，可选择接收其全部载荷。
      void filter_class(std::list<T>* out) {
        // 从末项向前走，配合头插保持键内顺序。
        for (Lit i = --lp.end();; --i) {
          // 未提供接收链表时直接销毁节点。
          if (out) {
            out->push_front(std::move(i->item));
          }
          // 删除操作返回后继，下一轮递减才回到前一项。
          i = lp.erase_and_dispose(i, DelItem<ListPair>());
          // 删除原首项后停止，避免越过链首。
          if (i == lp.begin()) {
            break;
          }
        }
      }
    };
    // 每个优先级保存独立的分类树与轮转位置。
    class SubQueue : public bi::set_base_hook<>
    {
      // 分类树只链接已有节点，节点由本级负责释放。
      typedef bi::rbtree<Klass> Klasses;
      // 迭代器沿分类键递增方向轮换。
      typedef typename Klasses::iterator Kit;
      // 插入、删除和推进后统一修复尾后游标。
      void check_end() {
        // 有剩余键就绕回首键，空树则仍为尾后位置。
        if (next == klasses.end()) {
          next = klasses.begin();
        }
      }
      public:
	// 外层树用此优先级排序，普通抽选也用它作权重。
	unsigned key;	// priority
        // 只保留尚有任务的分类。
        Klasses klasses;
	// 下一轮从此键开始查找可运行任务。
	Kit next;
	// 新建级别尚无分类，首次插入后再定位首键。
	SubQueue(unsigned& p) :
	  key(p),
	  next(klasses.begin()) {
	}
	// 本级销毁时逐个删除分类并由其析构释放任务。
	~SubQueue() {
	  klasses.clear_and_dispose(DelItem<Klass>());
	}
      // 外层树按优先级数值排列节点。
      friend bool operator< (const SubQueue &a, const SubQueue &b)
        { return a.key < b.key; }
      // 较大的优先级在严格出队时先被访问。
      friend bool operator> (const SubQueue &a, const SubQueue &b)
        { return a.key > b.key; }
      // 同一优先级的不同分类共用一个子队列。
      friend bool operator== (const SubQueue &a, const SubQueue &b)
        { return a.key == b.key; }
      // 分类全部移除后此级别即可回收。
      bool empty() const {
        return klasses.empty();
      }
      // 复用同键分类，只有查无此键才分配节点。
      void insert(K cl, unsigned cost, T&& item, bool front = false) {
        // 保存查找确定的插入位置，提交前不能穿插树修改。
        typename Klasses::insert_commit_data insert_data;
      	std::pair<Kit, bool> ret =
          klasses.insert_unique_check(cl, MapKey<Klass, K>(), insert_data);
        // 树中没有同键节点时才创建分类。
      	if (ret.second) {
      	  ret.first = klasses.insert_unique_commit(*new Klass(cl), insert_data);
          // 首个分类使空树游标获得有效起点。
          check_end();
	}
	// 新旧分类都按调用者指定的一端接收任务。
	ret.first->insert(cost, std::move(item), front);
      }
      // 估价与实际弹出必须针对同一轮转位置。
      unsigned get_cost() const {
        ceph_assert(!empty());
        return next->get_cost();
      }
      // 交付当前键首项并把下一轮让给后继。
      T pop() {
        // 先取载荷，随后才能判断本键是否排空。
        T ret = next->pop();
        // 空分类脱链并释放，返回值已指向后继。
        if (next->empty()) {
          next = klasses.erase_and_dispose(next, DelItem<Klass>());
        } else {
	  // 本键仍有任务也只服务一次。
	  ++next;
	}
        // 末键之后绕回首键。
        check_end();
	return ret;
      }
      // Find the next eligible owner without advancing the round-robin
      // cursor. A blocked owner keeps its turn until work can run.
      // 从当前轮次探查一圈，回调返回有值的零成本也算可运行。
      template <typename Cost>
      std::optional<unsigned> eligible_cost(Cost cost) {
        // 用局部迭代器探查，未选中的级别不改变轮次。
        auto current = next;
        do {
          // 只问每个键的首项，受限时不越过它检查本键后项。
          if (auto value = cost(current->lp.front().item)) {
            return value;
          }
          // 越过末键后还要检查起点之前的键。
          if (++current == klasses.end()) {
            current = klasses.begin();
          }
        } while (current != next);
        // 一圈都受限，保留全部任务等待下一次调度。
        return std::nullopt;
      }
      // 调用前须已找到候选，重复调用回调时至少一个键仍须合格。
      template <typename Cost>
      T pop_eligible(Cost cost) {
        // 实际取出才推进持久游标，跳过暂时受限的键。
        while (!cost(next->lp.front().item)) {
          ++next;
          check_end();
        }
        // 取走首个合格项并完成正常轮转。
        return pop();
      }
      // 按键撤销本级任务，未命中时不改变轮次。
      void filter_class(K& cl, std::list<T>* out) {
        Kit i = klasses.find(cl, MapKey<Klass, K>());
        // 找到对应分类才可逆向清空非空链表。
        if (i != klasses.end()) {
          // 先移交或销毁所有载荷。
          i->filter_class(out);
	  // 删除分类，保留其后继供游标修复。
	  Kit tmp = klasses.erase_and_dispose(i, DelItem<Klass>());
	  // 若轮转游标原先指向被删分类，就改用删除操作返回的后继。
	  if (next == i) {
            next = tmp;
          }
          // 后继为尾后位置时重新定位。
          check_end();
        }
      }
      // this is intended for unit tests and should be never used on hot paths
      unsigned get_size_slow() const {
	unsigned count = 0;
	for (const auto& klass : klasses) {
	  count += klass.get_size();
	}
	return count;
      }
      void dump(ceph::Formatter *f) const {
        f->dump_int("num_keys", next->get_size());
        if (!empty()) {
          f->dump_int("first_item_cost", next->get_cost());
        }
      }
    };
    // 严格和普通路径各持有一棵优先级树。
    class Queue {
      // 每个不同的优先级在树中只出现一次。
      typedef bi::rbtree<SubQueue> SubQueues;
      // 选中后通过迭代器直接操作该级别。
      typedef typename SubQueues::iterator Sit;
      // 树节点在本级最后一项被取走时释放。
      SubQueues queues;
      // 普通抽选使用活跃级别权重之和，严格弹出不依赖此值。
      unsigned total_prio;
      // 保留见过的最大成本，任务离队时不向下重算。
      unsigned max_cost;
      public:
	// 空树尚无权重和成本样本。
	Queue() :
	  total_prio(0),
	  max_cost(0) {
	}
	// 逐层释放优先级、分类及其剩余任务。
	~Queue() {
	  queues.clear_and_dispose(DelItem<SubQueue>());
	}
	// 树中无级别才表示没有排队项。
	bool empty() const {
	  return queues.empty();
	}
	// 先按优先级定位，再交给本级按分类键排队。
	void insert(unsigned p, K cl, unsigned cost, T&& item, bool front = false) {
	  // 复用查重得到的树位置，避免新建后再次搜索。
	  typename SubQueues::insert_commit_data insert_data;
      	  std::pair<typename SubQueues::iterator, bool> ret =
      	    queues.insert_unique_check(p, MapKey<SubQueue, unsigned>(), insert_data);
          // 只在首次出现该级别时分配并增加一次权重。
      	  if (ret.second) {
      	    ret.first = queues.insert_unique_commit(*new SubQueue(p), insert_data);
	    total_prio += p;
      	  }
	  // 头插标志传到键内链表，不改变级别权重。
	  ret.first->insert(cl, cost, std::move(item), front);
	  // 高于历史最大值时才扩大随机成本范围。
	  if (cost > max_cost) {
	    max_cost = cost;
	  }
	}
	// 从非空树取一项，严格模式直接从最大键开始服务。
	T pop(bool strict = false) {
	  Sit i = --queues.end();
	  // 严格路径跳过权重抽签和成本筛选。
	  if (strict) {
	    T ret = i->pop();
	    // 该级别耗尽即释放，严格路径不靠总权重选队。
	    if (i->empty()) {
	      queues.erase_and_dispose(i, DelItem<SubQueue>());
	    }
	    return ret;
	  }
	  // 只有一个级别时直接服务，避免反复抽中同一项。
	  if (queues.size() > 1) {
	    // 成本筛选未通过时重新抽取级别。
	    while (true) {
	      // Pick a new priority out of the total priority.
	      // 抽取从一开始的票号，各级所占区间长度为其优先级。
	      unsigned prio = rand() % total_prio + 1;
	      // 去掉最高级区间后得到较低级别的权重总和。
	      unsigned tp = total_prio - i->key;
	      // Find the priority corresponding to the picked number.
	      // Subtract high priorities to low priorities until the picked number
	      // is more than the total and try to dequeue that priority.
	      // Reverse the direction from previous implementation because there is a higher
	      // chance of dequeuing a high priority op so spend less time spinning.
	      // 票号还落在低级区间就逐级向前缩小范围。
	      while (prio <= tp) {
		--i;
		tp -= i->key;
	      }
	      // Flip a coin to see if this priority gets to run based on cost.
	      // The next op's cost is multiplied by .9 and subtracted from the
	      // max cost seen. Ops with lower costs will have a larger value
	      // and allow them to be selected easier than ops with high costs.
	      // 历史成本为零时直接放行，否则首项成本越高通常越难通过。
	      if (max_cost == 0 || rand() % max_cost <=
		  (max_cost - ((i->get_cost() * 9) / 10))) {
		break;
	      }
	      // 未获放行时回到最大键，下一轮重新定位。
	      i = --queues.end();
	    }
	  }
	  // 抽选完成后才移动该级的轮转游标。
	  T ret = i->pop();
	  // 普通级别排空后下轮不能再把它算入抽签范围。
	  if (i->empty()) {
	    total_prio -= i->key;
	    // 扣权后才能销毁保存优先级的节点。
	    queues.erase_and_dispose(i, DelItem<SubQueue>());
	  }
	  return ret;
	}

        // The callback supplies the eligible head's cost, or nullopt when
        // this owner is blocked. Keep blocked owners in place so temporarily
        // losing eligibility does not reset the round-robin cursor.
        // 先按回调筛选能服务的级别，所有键都受限时允许空返回。
        template <typename Cost>
        std::optional<T> pop_eligible(Cost cost, bool strict = false) {
          // 每个合格级别只留一个轮转候选。
          struct Candidate {
            // 保存树位置，选定后再访问该级别。
            Sit queue;
            // 采用回调给出的当前成本，可能不同于入队值。
            unsigned cost;
          };
          // 临时列表仅用于本轮普通抽选。
          std::vector<Candidate> eligible;
          // 分母排除本轮没有合格首项的级别。
          unsigned eligible_prio = 0;
          // 从最高级往下探查，严格模式可在首次命中时结束。
          for (auto i = queues.end(); i != queues.begin();) {
            --i;
            // 回调无值的级别保持原位并跳过。
            if (auto value = i->eligible_cost(cost)) {
              // 最高可运行严格级别无需参加随机选择。
              if (strict) {
                // 重新查找并弹出该级首个可运行键的任务。
                T ret = i->pop_eligible(cost);
                // 末项离开后释放严格级别。
                if (i->empty()) {
                  queues.erase_and_dispose(i, DelItem<SubQueue>());
                }
                return ret;
              }
              // 普通路径暂存候选，此时尚未摘除任务。
              eligible.push_back({i, *value});
              // 只按级别加权一次，不按合格键数放大。
              eligible_prio += i->key;
              // 动态估价也会提高历史成本上限。
              max_cost = std::max(max_cost, *value);
            }
          }
          // 没有候选不表示树空，调用方可在限流放宽后再试。
          if (eligible.empty()) {
            return std::nullopt;
          }
          // 单一候选无需进行成本筛选。
          auto selected = eligible.begin();
          // 多个候选才按合格总权重抽签。
          if (eligible.size() > 1) {
            while (true) {
              // 每次重抽都从候选表首项开始计算区间。
              unsigned prio = rand() % eligible_prio + 1;
              selected = eligible.begin();
              // 扣去已越过的权重，直到票号落入当前级别。
              while (prio > selected->queue->key) {
                prio -= selected->queue->key;
                ++selected;
              }
              // 未通过成本筛选会重抽，最大成本为零则避免取模。
              if (max_cost == 0 || rand() % max_cost <=
                  max_cost - ((selected->cost * 9) / 10)) {
                break;
              }
            }
          }
          auto i = selected->queue;
          // 选定级别后才按同一资格条件实际弹出。
          T ret = i->pop_eligible(cost);
          // 空级别需从持久总权重中扣除并释放。
          if (i->empty()) {
            total_prio -= i->key;
            queues.erase_and_dispose(i, DelItem<SubQueue>());
          }
          return ret;
        }
	// 同一个键可能出现在多个级别，必须逐级清退。
	void filter_class(K& cl, std::list<T>* out) {
	  for (Sit i = queues.begin(); i != queues.end();) {
	    // 先清分类，再判断是否连级别一起回收。
	    i->filter_class(cl, out);
	    // 删除空级别时用返回的后继继续遍历。
	    if (i->empty()) {
	      total_prio -= i->key;
	      i = queues.erase_and_dispose(i, DelItem<SubQueue>());
	    } else {
	      // 保留的级别显式前进一次。
	      ++i;
	    }
	  }
	}
	// this is intended for unit tests and should be never used on hot paths
	unsigned get_size_slow() const {
	  unsigned count = 0;
	  for (const auto& queue : queues) {
	    count += queue.get_size_slow();
	  }
	  return count;
	}
	void dump(ceph::Formatter *f) const {
	  for (typename SubQueues::const_iterator i = queues.begin();
	        i != queues.end(); ++i) {
	    f->dump_int("total_priority", total_prio);
	    f->dump_int("max_cost", max_cost);
	    f->open_object_section("subqueue");
	    f->dump_int("priority", i->key);
	    i->dump(f);
	    f->close_section();
	  }
	}
    };

    // 严格任务有可运行项时先行。
    Queue strict;
    // 普通任务独立维护抽签权重与成本记录。
    Queue normal;
  public:
    // 两个参数用于兼容构造接口，此实现不按令牌上下限裁剪成本。
    WeightedPriorityQueue(unsigned max_per, unsigned min_c) :
      strict(),
      normal()
      {
	// 按秒初始化共享随机数状态，其他实例也会受影响。
	std::srand(time(0));
      }
    // 两棵树都要查找该键，后处理的普通项会头插到已有结果前。
    void remove_by_class(K cl, std::list<T>* removed = 0) final {
      // 先清严格任务并按需移交载荷。
      strict.filter_class(cl, removed);
      // 再清普通任务，空级别同时退出抽签。
      normal.filter_class(cl, removed);
    }
    // 两棵树都空才表示没有积压。
    bool empty() const final {
      return strict.empty() && normal.empty();
    }
    // 严格尾插无需提供参与抽签的成本。
    void enqueue_strict(K cl, unsigned p, T&& item) final {
      strict.insert(p, cl, 0, std::move(item));
    }
    // 严格头插只提前同键任务的次序。
    void enqueue_strict_front(K cl, unsigned p, T&& item) final {
      strict.insert(p, cl, 0, std::move(item), true);
    }
    // 普通尾插保存调用者给出的原始成本。
    void enqueue(K cl, unsigned p, unsigned cost, T&& item) final {
      normal.insert(p, cl, cost, std::move(item));
    }
    // 普通头插使新首项影响本键下次估价。
    void enqueue_front(K cl, unsigned p, unsigned cost, T&& item) final {
      normal.insert(p, cl, cost, std::move(item), true);
    }
    // 无资格限制时调用者须先确认队列非空。
    T dequeue() override {
      ceph_assert(!empty());
      // 严格树有任务就不访问普通树。
      if (!strict.empty()) {
	return strict.pop(true);
      }
      // 严格树排空后才走普通抽选。
      return normal.pop();
    }
    // Crimson 用限流级别查询可运行首项，返回空值表示暂时无法交付。
    template <typename Cost>
    std::optional<T> dequeue_eligible(Cost cost) {
      // 优先尝试所有严格级别中的可运行项。
      if (auto item = strict.pop_eligible(cost, true)) {
        return item;
      }
      // 严格项全部受限时仍可从普通树取出任务。
      return normal.pop_eligible(cost);
    }
    unsigned get_size_slow() {
      return strict.get_size_slow() + normal.get_size_slow();
    }
    void dump(ceph::Formatter *f) const override {
      f->open_array_section("high_queues");
      strict.dump(f);
      f->close_section();
      f->open_array_section("queues");
      normal.dump(f);
      f->close_section();
    }

    void print(std::ostream &ostream) const final {
      ostream << get_op_queue_type_name(get_type());
    }

    // 返回加权随机调度对应的策略标识。
    op_queue_type_t get_type() const final {
      return op_queue_type_t::WeightedPriorityQueue;
    }
};

#endif
