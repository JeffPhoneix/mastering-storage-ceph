// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <boost/intrusive/set.hpp>
#include <boost/intrusive/list.hpp>

namespace ceph::common {

/**
 * intrusive_lru: lru implementation with embedded map and list hook
 *
 * Elements with live references are guarranteed to remain accessible.
 * Elements without live references may remain accessible -- implementation
 * will release unreferenced elements based on lru_target_size.
 *
 * Accesses, mutations, and references must be confined to a single thread or
 * serialized via some other mechanism.
 */

// 将索引键、实际节点类型和取键函数绑定成同一份缓存配置。
template <typename K, typename V, typename VToK>
struct intrusive_lru_config {
  // 查找与范围失效使用的键类型。
  using key_type = K;
  // 实际对象继承缓存基类，索引直接链接对象内部的钩子。
  using value_type = V;
  // 取键函数返回的键须在节点留在索引期间保持稳定。
  using key_of_value = VToK;
};

// 缓存负责索引和淘汰，外部引用通过基类回到所属缓存。
template <typename Config>
class intrusive_lru;

// 每个节点自带引用计数和两条互不占用的链接。
template <typename Config>
class intrusive_lru_base;

// 侵入式指针构造或复制时增加外部引用数。
template <typename Config>
void intrusive_ptr_add_ref(intrusive_lru_base<Config> *p);

// 最后一个引用释放时决定回到空闲链表还是直接销毁。
template <typename Config>
void intrusive_ptr_release(intrusive_lru_base<Config> *p);


// 用归属指针和外部引用数区分使用中、空闲及已失效对象。
template <typename Config>
class intrusive_lru_base {
  /* object invariants
   *
   * intrusive_lru objects may be in one of three states:
   * 1. referenced
   *    - accessible via intrusive_lru
   *    - intrusive_lru_base::lru is points to parent intrusive_lru
   *    - present in intrusive_lru::lru_set
   *    - absent from intrusive_lru::unreferenced_list
   *    - use_count > 0
   *    - not eligible for eviction
   *    - intrusive_lru_release may be invoked externally
   * 2. unreferenced
   *    - accessible via intrusive_lru
   *    - intrusive_lru_base::lru is null
   *    - present in intrusive_lru::lru_set
   *    - present in intrusive_lru::unreferenced_list
   *    - use_count == 0
   *    - eligible for eviction
   *    - intrusive_lru_release cannot be invoked
   * 3. invalidated
   *    - inaccessible via intrusive_lru
   *    - intrusive_lru_base::lru is null
   *    - absent from intrusive_lru::lru_set
   *    - absent from intrusive_lru::unreferenced_list
   *    - use_count > 0
   *    - intrusive_lru_release may be invoked externally
   */
  // 只计外部指针，索引持有节点不增加此计数。
  unsigned use_count = 0;

  // See above, points at intrusive_lru iff referenced
  // 仅活跃且仍可查找的节点保留回指，失效后不得再回到原缓存。
  intrusive_lru<Config> *lru = nullptr;

public:
  // 有回指表示节点处于缓存内的活跃状态。
  bool is_referenced() const {
    return static_cast<bool>(lru);
  }
  // 无回指且无使用者时可进入淘汰候选链表。
  bool is_unreferenced() const {
    return !is_referenced() && use_count == 0;
  }
  // 已经脱离缓存但仍有外部引用，需延迟销毁。
  bool is_invalidated() const {
    return !is_referenced() && use_count > 0;
  }
  // 有序索引通过此钩子同时覆盖活跃和空闲节点。
  boost::intrusive::set_member_hook<> set_hook;
  // 空闲节点另用独立钩子按最后释放时间排队。
  boost::intrusive::list_member_hook<> list_hook;

  // 智能指针持有具体对象，并通过下方钩子增减计数。
  using Ref = boost::intrusive_ptr<typename Config::value_type>;
  // 回指类型必须与本节点的取键规则一致。
  using lru_t = intrusive_lru<Config>;

  friend intrusive_lru<Config>;
  friend void intrusive_ptr_add_ref<>(intrusive_lru_base<Config> *);
  friend void intrusive_ptr_release<>(intrusive_lru_base<Config> *);

  // 返回当前外部引用数，读取也受调用方串行化约束。
  unsigned get_use_count() const { return use_count; }

  // 淘汰路径通过基类指针删除，需执行实际对象的析构函数。
  virtual ~intrusive_lru_base() {}
};

// 所有访问和引用增减都要由调用方串行化，缓存内部没有锁。
template <typename Config>
class intrusive_lru {
  using base_t = intrusive_lru_base<Config>;
  using K = typename Config::key_type;
  using T = typename Config::value_type;
  using TRef = typename base_t::Ref;

  // 以基类的集合钩子组织节点，避免另分配索引包装对象。
  using lru_set_option_t = boost::intrusive::member_hook<
    base_t,
    boost::intrusive::set_member_hook<>,
    &base_t::set_hook>;

  using VToK = typename Config::key_of_value;
  // 将基类节点转回配置指定的实际类型后再提取键。
  struct VToKWrapped {
    using type = typename VToK::type;
    // 返回节点内的键引用，取键器不能返回临时对象。
    const type &operator()(const base_t &obc) {
      return VToK()(static_cast<const T&>(obc));
    }
  };
  // 每个键只允许一个处于索引中的实例。
  using lru_set_t = boost::intrusive::set<
    base_t,
    lru_set_option_t,
    boost::intrusive::key_of_value<VToKWrapped>
    >;
  // 索引大小包括被外部引用固定住的节点。
  lru_set_t lru_set;

  // 空闲链表只需判空和取首尾，不额外维护常数时间计数。
  using lru_list_t = boost::intrusive::list<
    base_t,
    boost::intrusive::constant_time_size<false>,
    boost::intrusive::member_hook<
      base_t,
      boost::intrusive::list_member_hook<>,
      &base_t::list_hook>>;
  // 表头最早变为空闲，表尾最近释放最后一个引用。
  lru_list_t unreferenced_list;

  // 目标按索引节点数计，活跃对象可能使实际数量超过目标。
  size_t lru_target_size = 0;

  // when the lru_set exceeds its target size, evict
  // only unreferenced elements from it (if any).
  // 尽量收缩到指定数量，绝不为满足目标删除活跃节点。
  void evict(unsigned target_size) {
    // 没有空闲候选或索引已达目标就停止。
    while (!unreferenced_list.empty() &&
	   lru_set.size() > target_size) {
      // 每轮挑出最早释放的节点，并核对其已无外部引用。
      auto &evict_target = unreferenced_list.front();
      assert(evict_target.is_unreferenced());
      // 先摘空闲链，再从索引摘除并销毁同一节点。
      unreferenced_list.pop_front();
      lru_set.erase_and_dispose(
	lru_set.iterator_to(evict_target),
	[](auto *p) { delete p; }
      );
    }
  }

  // access an existing element in the lru_set.
  // mark as referenced if necessary.
  // 把命中的节点转为可交出外部引用的状态。
  void access(base_t &b) {
    // 已经活跃的节点不在空闲链上，不能重复摘链。
    if (b.is_referenced())
      return;
    // 从候选链摘除后恢复回指，最后释放时才能重新入链。
    unreferenced_list.erase(lru_list_t::s_iterator_to(b));
    b.lru = this;
  }

  // insert a new element to the lru_set.
  // attempt to evict if possible.
  // 接管新节点并尝试回收旧的空闲对象。
  void insert(base_t &b) {
    // 新节点此时尚未构造首个外部引用。
    assert(b.is_unreferenced());
    // 创建路径已经提交索引位置，唯一键集合不会为同键再增加一项。
    lru_set.insert(b);
    // 建立回指后新节点不在空闲链中，本轮淘汰不会选中它。
    b.lru = this;
    evict(lru_target_size);
  }

  // an element in the lru_set has no users,
  // mark it as unreferenced and try to evict.
  // 最后一个使用者离开时重新评估缓存容量。
  void mark_as_unreferenced(base_t &b) {
    assert(b.is_referenced());
    // 在尾部登记最近空闲的节点，保留按键查找能力。
    unreferenced_list.push_back(b);
    // 清空回指以标识空闲，接下来的淘汰可能立即销毁本节点。
    b.lru = nullptr;
    evict(lru_target_size);
  }

  /// clear [from, to) invoking f upon and invalidating any live references
  // 按迭代器半开区间移除节点，只有仍被使用的对象需要通知。
  template <typename F>
  void clear_range(
    typename lru_set_t::iterator from, typename lru_set_t::iterator to,
    F &&f) {
    // 每轮用删除操作返回的后继继续，避免再访问已摘除的节点。
    while (from != to) {
      // 索引里没有回指的节点必为空闲，可同时摘掉两处链接并释放。
      if (!(*from).lru) {
	unreferenced_list.erase(lru_list_t::s_iterator_to(*from));
	from = lru_set.erase_and_dispose(from, [](auto *p) { delete p; } );
      } else {
	// 活跃节点先通知调用方，便于对象上下文记录失效状态。
	std::invoke(f, static_cast<T&>(*from));
	// 断开回指，使旧引用释放时不再接触缓存。
	from->lru = nullptr;
	assert(from->is_invalidated());
	// 此处仅删除索引链接，最后一个外部引用负责销毁实体。
	from = lru_set.erase_and_dispose(
	  from, [](auto *p) { assert(p->use_count > 0); });
      }
    }
  }

public:
  /**
   * Returns the TRef corresponding to k if it exists or
   * creates it otherwise.  Return is:
   * std::pair(reference_to_val, found)
   */
  // 查找或创建并返回强引用，布尔值为真表示复用了已有对象。
  std::pair<TRef, bool> get_or_create(const K &k) {
    typename lru_set_t::insert_commit_data icd;
    // 一次查找同时取得命中位置或可供后续提交的插入位置。
    auto [iter, missing] = lru_set.insert_check(
      k,
      icd);
    // 允许插入才分配节点，命中时避免构造新对象。
    if (missing) {
      auto ret = new T(k);
      // 使用检查阶段保存的位置挂入索引，再建立归属并触发容量检查。
      lru_set.insert_commit(*ret, icd);
      insert(*ret);
      // 首个智能指针接手引用，返回假让配额缓存知道还需抓取统计。
      return {TRef(ret), false};
    } else {
      // 命中空闲对象时先撤销淘汰资格，再增加引用计数。
      access(*iter);
      return {TRef(static_cast<T*>(&*iter)), true};
    }
  }

  /**
   * clear_range
   *
   * Clears elements from the lru set in [from, to] invoking F upon and
   * invalidating any with outstanding references
   */
  // 按键清除闭区间，端点相同也能使单个键失效。
  template <typename F>
  void clear_range(const K& from, const K& to, F &&f) {
    // 起点取首个不小于下界的节点。
    auto from_iter = lru_set.lower_bound(from);
    // 终点取首个严格大于上界的节点，转换成内部半开区间。
    auto to_iter = lru_set.upper_bound(to);
    clear_range(from_iter, to_iter, std::forward<F>(f));
  }

  /**
   * clear
   *
   * Clears all elements from the lru set invoking F upon and
   * invalidating any with outstanding references
   */
  // 全量清除时也保留尚未释放的外部引用。
  template <typename F>
  void clear(F &&f) {
    clear_range(lru_set.begin(), lru_set.end(), std::forward<F>(f));
  }

  // 按键顺序遍历，回调拿到能独立持有节点的智能指针。
  template <class F>
  void for_each(F&& f) {
    for (auto& v : lru_set) {
      // 空闲节点也先恢复活跃状态，临时引用释放时会重新参与淘汰。
      access(v);
      f(TRef{static_cast<T*>(&v)});
    }
  }

  /**
   * Returns the TRef corresponding to k if it exists or
   * nullptr otherwise.
   */
  // 只查找已有对象，未命中不分配。
  TRef get(const K &k) {
    if (auto iter = lru_set.find(k); iter != std::end(lru_set)) {
      // 恢复缓存归属后才把节点包装成外部引用。
      access(*iter);
      return TRef(static_cast<T*>(&*iter));
    } else {
      // 空指针让调用方区分缺失与命中。
      return nullptr;
    }
  }

  // 更新容量目标后立即尝试淘汰，无需等待下一次插入。
  void set_target_size(size_t target_size) {
    lru_target_size = target_size;
    evict(lru_target_size);
  }

  // 析构只会回收空闲节点，活跃引用须事先释放或通过清除操作断开回指。
  ~intrusive_lru() {
    set_target_size(0);
  }

  friend void intrusive_ptr_add_ref<>(intrusive_lru_base<Config> *);
  friend void intrusive_ptr_release<>(intrusive_lru_base<Config> *);
};

// 新引用也可能来自已失效对象的现存持有者。
template <typename Config>
void intrusive_ptr_add_ref(intrusive_lru_base<Config> *p) {
  assert(p);
  // 非原子递增要求引用复制和释放遵守同一串行化约束。
  p->use_count++;
  assert(p->is_referenced() || p->is_invalidated());
}

// 释放一个使用者，只有计数归零时才转移清理责任。
template <typename Config>
void intrusive_ptr_release(intrusive_lru_base<Config> *p) {
  /* See object invariants above -- intrusive_ptr_release can only be invoked on
   * is_referenced() or is_invalidated() objects with live external references */
  assert(p);
  // 检查计数和归属，防止对空闲节点重复释放。
  assert(p->use_count > 0);
  assert(p->is_referenced() || p->is_invalidated());
  --p->use_count;
  // 还有其他使用者时不改链表和索引。
  if (p->use_count == 0) {
    // 回指仍有效就交回缓存，由当前容量决定是否保留。
    if (p->lru) {
      p->lru->mark_as_unreferenced(*p);
    } else {
      // 已失效的节点不再属于索引，最后释放者直接删除它。
      delete p;
    }
  }
}


}
