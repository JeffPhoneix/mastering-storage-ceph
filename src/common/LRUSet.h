// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <boost/intrusive/list.hpp>
#include <boost/intrusive/unordered_set.hpp>
#include "include/encoding.h"

// 用哈希表判断日志键是否见过，用链表记录插入先后，查询不会改变顺序。
/// Combination of an LRU with fast hash-based membership lookup
template<class T, int NUM_BUCKETS=128>
class LRUSet {
  /// internal node
  // 每份值只有一个节点，基类挂钩负责加入哈希表。
  struct Node
    : boost::intrusive::unordered_set_base_hook<> {
    // actual payload
    // 持有键的副本，节点在表内时不能改变其哈希值。
    T value;

    // for the lru
    // 独立挂钩允许同一节点同时参加淘汰排序。
    boost::intrusive::list_member_hook<> lru_item;

    // 查找也可用值临时构造未挂链的节点。
    Node(const T& v) : value(v) {}

    // 按值选桶，使临时查找节点与常驻节点落入同一桶。
    friend std::size_t hash_value(const Node &node) {
      return std::hash<T>{}(node.value);
    }
    // 小于关系沿用键本身的顺序。
    friend bool operator<(const Node &a, const Node &b) {
      return a.value < b.value;
    }
    // 反向比较同样忽略节点地址。
    friend bool operator>(const Node &a, const Node &b) {
      return a.value > b.value;
    }
    // 相同值在集合内只占一个位置。
    friend bool operator==(const Node &a, const Node &b) {
      return a.value == b.value;
    }
  };

  // 侵入式容器摘链后还需显式回收节点。
  struct NodeDeleteDisposer {
    // 只在两套挂钩均已解除时释放。
    void operator()(Node *n) { delete n; }
  };

  // lru
  // 表头最旧，长度由哈希表维护，链表不再重复计数。
  boost::intrusive::list<
    Node,
    boost::intrusive::constant_time_size<false>,
    boost::intrusive::member_hook<Node,
				  boost::intrusive::list_member_hook<>,
				  &Node::lru_item>
    > lru;

  // hash-based set
  // 桶数组随集合存活，桶数不限制可存键数。
  typename boost::intrusive::unordered_set<Node>::bucket_type base_buckets[NUM_BUCKETS];
  // 通过基类挂钩查到的节点也能直接定位链表位置。
  boost::intrusive::unordered_set<Node> set;

 public:
  // 用本对象的桶初始化索引，节点按需另行分配。
  LRUSet()
    : set(typename boost::intrusive::unordered_set<Node>::bucket_traits(base_buckets,
									NUM_BUCKETS))
    {}
  // 销毁桶和链表前逐个摘除并释放节点。
  ~LRUSet() {
    clear();
  }

  // 副本使用自己的桶和节点，不能复用源集合的挂钩。
  LRUSet(const LRUSet& other)
    : set(typename boost::intrusive::unordered_set<Node>::bucket_traits(base_buckets,
									NUM_BUCKETS)) {
    // 从最旧到最新重新插入，保留原淘汰顺序。
    for (auto & i : other.lru) {
      insert(i.value);
    }
  }
  // 赋值先释放旧节点，若源就是自身则也会被清空。
  const LRUSet& operator=(const LRUSet& other) {
    clear();
    // 逐个复制源链表中的值并重建两个索引。
    for (auto& i : other.lru) {
      insert(i.value);
    }
    return *this;
  }

  // 从哈希表取得去重后的键数。
  size_t size() const {
    return set.size();
  }

  // 没有索引项就没有待淘汰节点。
  bool empty() const {
    return set.empty();
  }

  // 只判断成员资格，命中不会推迟该键被淘汰的时间。
  bool contains(const T& item) const {
    return set.count(item) > 0;
  }

  // 把保留上限降至零，复用逐项释放路径。
  void clear() {
    prune(0);
  }

  // 重复插入也将该值移到最新位置。
  void insert(const T& item) {
    // 先移除同值旧节点，防止链表出现重复记录。
    erase(item);
    Node *n = new Node(item);
    // 新节点同时加入队尾和哈希索引。
    lru.push_back(*n);
    set.insert(*n);
  }

  // 删除指定值并报告是否实际移除了节点。
  bool erase(const T& item) {
    auto p = set.find(item);
    // 未命中时两个容器都保持原状。
    if (p == set.end()) {
      return false;
    }
    // 用节点反查链表位置，先解除排序挂钩。
    lru.erase(lru.iterator_to(*p));
    // 最后从哈希表摘除并释放同一节点。
    set.erase_and_dispose(p, NodeDeleteDisposer());
    return true;
  }

  // 仅在调用方要求裁剪时丢弃过旧的键。
  void prune(size_t max) {
    // 每轮从最旧端取一个节点，直到键数不超过上限。
    while (set.size() > max) {
      auto p = lru.begin();
      // 先解除哈希挂钩，再由链表的处置器删除节点。
      set.erase(*p);
      lru.erase_and_dispose(p, NodeDeleteDisposer());
    }
  }

  // 持久化集合成员，编码顺序不承诺保留最近插入次序。
  void encode(bufferlist& bl) const {
    using ceph::encode;
    // 写入版本一的结构头，结束时补齐长度。
    ENCODE_START(1, 1, bl);
    // 元素数按三十二位无符号数编码。
    uint32_t n = set.size();
    encode(n, bl);
    // 实际遍历哈希表，不能用解码顺序推断原链表的冷热。
    auto p = set.begin();
    // 每轮只编码一个值，跳过两个进程内挂钩。
    while (n--) {
      encode(p->value, bl);
      ++p;
    }
    ENCODE_FINISH(bl);
  }
  
  // 按输入顺序并入现有集合，调用前不会自动清空。
  void decode(bufferlist::const_iterator& p) {
    using ceph::decode;
    // 检查结构版本并取得本段边界。
    DECODE_START(1, p);
    uint32_t n;
    decode(n, p);
    // 依照编码数量逐个读取，遇到异常时先前插入的值仍在。
    while (n--) {
      T v;
      decode(v, p);
      // 重复键沿用正常插入的去重和移尾规则。
      insert(v);
    }
    // 消费到本段结尾，后续字段由外层继续解码。
    DECODE_FINISH(p);
  }
};
