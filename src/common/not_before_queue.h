// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive/set.hpp>

#include "include/utime.h"

#include <numeric> // for std::accumulate()
#include <optional>

#ifdef WITH_CRIMSON
#include "crimson/common/log.h"
#define CRIMSON_SET_SUBSYS(...) SET_SUBSYS(__VA_ARGS__)
#define CRIMSON_LOG_PREFIX(...) LOG_PREFIX(__VA_ARGS__)
#define CRIMSON_DEBUG(...) DEBUG(__VA_ARGS__)
#else
#define CRIMSON_SET_SUBSYS(...)
#define CRIMSON_LOG_PREFIX(...)
#define CRIMSON_DEBUG(...)
#endif
/**
 * not_before_queue_t
 *
 * Implements a generic priority queue with two additional properties:
 * - Items are not eligible to be dequeued until their not_before value
 *   is after the current time (see project_not_before and advance_time)
 * - Items can be dequeued efficiently by removal_class (see
 *   project_removal_class and remove_by_class)
 *
 * User must define the following free functions:
 *  - bool operator<(const V &lhs, const V &rhs)
 *  - const T &project_not_before(const V&)
 *  - const K &project_removal_class(const V&)
 *
 * operator< above should be defined such that if lhs is more urgent than
 * rhs, lhs < rhs evaluates to true.
 *
 * project_removal_class returns a reference to a type K used in
 * remove_by_class.
 *
 * project_not_before returns a time value comparable to the time type T.
 *
 * V must also have a copy constructor.
 *
 * The purpose of this queue implementation is to add a not_before concept
 * to allow specifying a point in time before which the item will not be
 * eligible for dequeueing orthogonal to the main priority.  Once that point
 * is passed, ordering is determined by priority as defined by the operator<
 * definition.
 */
// 调度方负责串行访问，经典巡检队列在同一把任务锁内推进时间并筛选出队。
template <typename V, typename T=utime_t>
class not_before_queue_t {

  // 节点状态指明共用的队列钩子当前挂在哪个集合中。
  enum class status_t {
    INVALID,  // Not queued, only possible during construction and destruction
    INELIGIBLE,	 // Queued in ineligible_queue
    ELIGIBLE	 // Queued in eligible_queue
  };

  /**
   * container_t
   *
   * Each item has a single container_t.  Every container_t is linked
   * into and owned by removal_registry_t.  Additionally, every element
   * will be linked into exactly one of ineligible_queue and eligible_queue.
   */
  // 基类钩子用于按类别登记，成员钩子用于等待或就绪排序。
  struct container_t : boost::intrusive::set_base_hook<> // see removal_registry
  {
    // see ineligible_queue and eligible_queue
    using queue_hook_t = boost::intrusive::set_member_hook<>;
    // 同一钩子不能同时入两队，迁移必须先摘后挂。
    queue_hook_t queue_hook;

    // 构造后尚未入队，释放前也必须恢复此状态。
    status_t status = status_t::INVALID;

    // 队内值只读，避免原地修改破坏时间、优先级或类别排序。
    const V v;

    // 转发入队参数，在节点内直接构造一份任务。
    template <typename... Args>
    container_t(Args&&... args) : v(std::forward<Args>(args)...) {}
    // 销毁前检查调度状态已清除。
    ~container_t() {
      assert(status == status_t::INVALID);
    }
  };

  // 两个调度集合都通过同一成员定位节点。
  using queue_hook_option_t = boost::intrusive::member_hook<
    container_t,
    typename container_t::queue_hook_t,
    &container_t::queue_hook>;

  /**
   * ineligible_queue
   *
   * - Contained items have project_not_before(v) > current_time.
   * - Contained elements have status set to INELIGIBLE.
   * - Contained elements are contained and owned by removal_registry_t
   * - Uses same hook as and is mutually exclusive with eligible_queue.
   */
  // 等待队列只按最早允许执行的时间排序。
  struct compare_by_nb_t {
    bool operator()(const container_t &lhs, const container_t &rhs) const {
      // 时间相同的任务可以并存，尚不按紧急程度筛选。
      return project_not_before(lhs.v) < project_not_before(rhs.v);
    }
  };
  using ineligible_queue_t = boost::intrusive::multiset<
    container_t,
    queue_hook_option_t,
    boost::intrusive::compare<compare_by_nb_t>>;
  // 队首先到期，推进时间时无需扫描尚未到期的尾部。
  ineligible_queue_t ineligible_queue;

  /**
   * eligible_queue
   *
   * - Contains items where project_not_before(v) <= current_time.
   * - Contained elements have status set to ELIGIBLE.
   * - Contained elements are contained and owned by removal_registry_t
   * - Uses same hook as and is mutually exclusive with ineligible_queue.
   */
  // 就绪后改由任务类型定义优先级。
  struct compare_by_user_order_t {
    bool operator()(const container_t &lhs, const container_t &rhs) const {
      // 排序较小的任务优先接受出队检查。
      return lhs.v < rhs.v;
    }
  };
  using eligible_queue_t = boost::intrusive::multiset<
    container_t,
    queue_hook_option_t,
    boost::intrusive::compare<compare_by_user_order_t>>;
  // 保存已到时间门槛的任务，其他调度限制仍可阻止出队。
  eligible_queue_t eligible_queue;

  /**
   * removal_registry_t
   *
   * - Used to efficiently remove items by removal_class.
   * - Contains an entry for every item in not_before_queue_t
   *   (ELIGIBLE or INELIGIBLE)
   * - Owns every contained item.
   */
  // 按移除类别聚集同组任务，跨越等待和就绪两种状态。
  struct compare_by_removal_class_t {
    bool operator()(const container_t &lhs, const container_t &rhs) const {
      // 巡检任务按归置组分组，可一次定位同组的深浅两类任务。
      return project_removal_class(lhs.v) < project_removal_class(rhs.v);
    }

    // 允许直接用类别键查下界，无需临时构造完整节点。
    template <typename U>
    bool operator()(const U &lhs, const container_t &rhs) const {
      // 整数键使用能正确比较不同符号类型的比较函数。
      if constexpr (std::is_integral_v<U>) {
	return std::cmp_less(lhs, project_removal_class(rhs.v));
      } else {
	// 其他键沿用其自身的顺序关系。
	return lhs < project_removal_class(rhs.v);
      }
    }

    // 反向比较供异构范围查找确定另一侧边界。
    template <typename U>
    bool operator()(const container_t &lhs, const U &rhs) const {
      // 同样避免有符号类别值被隐式转为大正数。
      if constexpr (std::is_integral_v<U>) {
	return std::cmp_less(project_removal_class(lhs.v), rhs);
      } else {
	return project_removal_class(lhs.v) < rhs;
      }
    }
  };
  // 登记表摘除节点后统一负责销毁。
  struct removal_registry_disposer_t {
    void operator()(container_t *p) {
      // 析构检查要求状态已失效，调用前还须摘掉调度钩子。
      p->status = status_t::INVALID;
      delete p;
    }
  };
  using removal_registry_t = boost::intrusive::multiset<
    container_t,
    boost::intrusive::compare<compare_by_removal_class_t>>;
  // 每个任务在这里登记一次，调度队列仅借用节点。
  removal_registry_t removal_registry;

  /// current time, see advance_time
  // 记录最近接受的时间界限，入队不会自行读取系统时钟。
  T current_time;
public:
  /// Enqueue item constructed constructible from args...
  // 创建任务并按已有时间界限决定放入哪条队列。
  template <typename... Args>
  void enqueue(Args&&... args) {
    // 分配独立节点后先登记，便于按类别统一回收。
    auto *item = new container_t(std::forward<Args>(args)...);
    removal_registry.insert(*item);

    CRIMSON_SET_SUBSYS(osd);
    CRIMSON_LOG_PREFIX(not_before_queue_t::enqueue);

    // 只有严格晚于当前界限才等待，相等时已可参与调度。
    if (project_not_before(item->v) > current_time) {
      CRIMSON_DEBUG("enqueue item: {} to ineligible_queue, current_time {}, item not before {}",
        item->v, current_time, project_not_before(item->v));

      // 设置等待状态并按允许执行时间挂入集合。
      item->status = status_t::INELIGIBLE;
      ineligible_queue.insert(*item);
    } else {
      CRIMSON_DEBUG("enqueue item: {} to eligible_queue, current_time {}, item not before {}",
        item->v, current_time, project_not_before(item->v));
      // 已到期任务直接按用户优先级入队。
      item->status = status_t::ELIGIBLE;
      eligible_queue.insert(*item);
    }
  }

  /// Dequeue next item, return std::nullopt there are no eligible items
  // 取优先级最高的就绪任务，返回值独立于队列节点。
  std::optional<V> dequeue() {
    // 等待队列即使非空也不能提供本次结果。
    if (eligible_queue.empty()) {
      return std::nullopt;
    }

    // 就绪集合的首项按用户顺序优先。
    auto iter = eligible_queue.begin();
    assert(iter->status == status_t::ELIGIBLE);

    // 先摘调度钩子，登记表暂时仍持有实体。
    eligible_queue.erase(
      typename eligible_queue_t::const_iterator(iter));
    iter->status = status_t::INVALID;

    // 复制任务值后才能从登记表删除并释放原节点。
    std::optional<V> ret(iter->v);
    removal_registry.erase_and_dispose(
      removal_registry_t::s_iterator_to(std::as_const(*iter)),
      removal_registry_disposer_t{});
    return ret;
  }

  /// Dequeue 1st eligible item that satisfies pred, std::nullopt if none
  // 按优先级寻找首个满足额外调度条件的就绪任务。
  template <typename PRED>
  std::optional<V> dequeue_by_pred(const PRED& pred) {
    CRIMSON_SET_SUBSYS(osd);
    CRIMSON_LOG_PREFIX(not_before_queue_t::dequeue_by_pred);
    CRIMSON_DEBUG("eligible_queue size {}, ineligible_queue size {}", eligible_queue.size(), ineligible_queue.size());

    // 只遍历就绪集合，被谓词拒绝的任务保留原位置。
    auto iter = std::find_if(
      eligible_queue.begin(), eligible_queue.end(),
      [&pred](const auto &i) {
      CRIMSON_LOG_PREFIX(not_before_queue_t::dequeue_by_pred);
      // 调用方可在这里检查本轮巡检资源和限制。
      const auto res = pred(i.v);
      CRIMSON_DEBUG("checking item: {}, pred(item): {}", i.v, res);
      return res;
    });

    // 没有匹配项时两个索引均保持原状。
    if (iter == eligible_queue.end()) {
      return std::nullopt;
    }

    assert(iter->status == status_t::ELIGIBLE);
    // 命中后只摘除选中的调度节点。
    eligible_queue.erase(typename eligible_queue_t::const_iterator(iter));
    iter->status = status_t::INVALID;

    // 在登记表释放节点前复制结果，调用方得到独立值。
    std::optional<V> ret(iter->v);
    removal_registry.erase_and_dispose(
	removal_registry_t::s_iterator_to(std::as_const(*iter)),
	removal_registry_disposer_t{});
    return ret;
  }

  /**
   * advance_time
   *
   * Advances the eligibility cutoff.
   * Argument should be non-decreasing in successive calls.
   *
   * As for the scrub queue the cutoff is a time value, and as we have
   * encountered rare cases of clock resets (even the monotonic clock
   * can be slightly adjusted backwards on some kernels), "backward"
   * updates will be tolerated - ignored and not assert.
   *
   * \retval: true if the cutoff was advanced. False if we
   *          had to ignore the update.
   */
  // 接受不倒退的时间界限，并将所有到期任务迁入就绪队列。
  bool advance_time(T next_time) {
    CRIMSON_SET_SUBSYS(osd);
    CRIMSON_LOG_PREFIX(not_before_queue_t::advance_time);
    CRIMSON_DEBUG("current_time {}, next_time {}", current_time, next_time);
    // 时钟回退时保留原界限和已就绪任务，调用者仍可尝试出队。
    if (next_time < current_time) {
      return false;
    }
    // 相同时间也会进入扫描，返回真不代表发生了迁移。
    current_time = next_time;
    while (true) {
      // 没有等待项时无需读取队首。
      if (ineligible_queue.empty()) {
	break;
      }

      // 每轮重新取最早到期项，上一轮可能已经摘除了队首。
      auto iter = ineligible_queue.begin();
      auto &item = *iter;
      assert(item.status == status_t::INELIGIBLE);

      // 首项尚未到期意味着余下任务也必须继续等待。
      if (project_not_before(item.v) > current_time) {
        CRIMSON_DEBUG("next item is still ineligible item: {} not before {} , current_time : {}",
          item.v, project_not_before(item.v), current_time);
        break;
      }

      CRIMSON_DEBUG("next item is eligible, item: {}", item.v);

      // 迁移只改状态和调度链接，按类别登记的节点不变。
      item.status = status_t::ELIGIBLE;
      // 先释放共用钩子，再按优先级插入就绪集合。
      ineligible_queue.erase(typename ineligible_queue_t::const_iterator(iter));
      eligible_queue.insert(item);
    }
    return true;
  }

  /**
   * remove_by_class
   *
   * Remove all items such that project_removal_class(item) == k
   */
  // 按类别删除全部任务，不受是否到期影响。
  template <typename K>
  void remove_by_class(const K &k) {
    // 从该类别的首项遍历到第一个更大类别之前。
    for (auto iter = removal_registry.lower_bound(
	   k, compare_by_removal_class_t{});
	 iter != removal_registry.upper_bound(
	   k, compare_by_removal_class_t{}); ) {
      // 根据状态选择摘链位置，同一节点只在其中一队。
      if (iter->status == status_t::INELIGIBLE) {
	ineligible_queue.erase(
	  ineligible_queue_t::s_iterator_to(std::as_const(*iter)));
      } else if (iter->status == status_t::ELIGIBLE) {
	eligible_queue.erase(
	  eligible_queue_t::s_iterator_to(std::as_const(*iter)));
      } else {
	// 已登记的稳定节点不应处于无效状态。
	assert(0 == "impossible status");
      }
      iter->status = status_t::INVALID;
      // 先递增迭代器保留后继，再从登记表删除并释放当前节点。
      removal_registry.erase_and_dispose(
	typename removal_registry_t::const_iterator(iter++),
	removal_registry_disposer_t{});
    }
  }

  /**
   * remove_if_by_class
   *
   * Remove up to 'max_removed' items for which project_removal_class(item) == k
   * AND PRED(item) == true
   *
   * Returns the number of items removed
   */
  // 在同一类别中按谓词选择任务，可限制实际删除数量。
  template <typename K, typename PRED>
  int remove_if_by_class(
      const K& k,
      PRED&& pred,
      std::optional<int> max_removed = std::nullopt) {
    // 只累计已销毁的节点，跳过的任务不消耗额度。
    int removed = 0;
    // 利用登记表的类别顺序限制扫描范围。
    for (auto iter =
	     removal_registry.lower_bound(k, compare_by_removal_class_t{});
	 iter !=
	 removal_registry.upper_bound(k, compare_by_removal_class_t{});) {

      // 谓词不匹配时只移动游标，原任务继续排队。
      if (!pred(iter->v)) {
	++iter;
	continue;
      }

      // 即使任务尚未到期也允许由调用方取消。
      if (iter->status == not_before_queue_t::status_t::INELIGIBLE) {
	ineligible_queue.erase(
	    ineligible_queue_t::s_iterator_to(std::as_const(*iter)));
      } else if (iter->status == not_before_queue_t::status_t::ELIGIBLE) {
	// 已到期的匹配项从优先级集合摘除。
	eligible_queue.erase(
	    eligible_queue_t::s_iterator_to(std::as_const(*iter)));
      } else {
	// 无效状态无法确定调度链接所属集合。
	assert(0 == "impossible status");
      }
      iter->status = not_before_queue_t::status_t::INVALID;
      // 保留下一位置并回收匹配节点，随后才计入删除数。
      removal_registry.erase_and_dispose(
	typename removal_registry_t::const_iterator(iter++),
	removal_registry_disposer_t{});
      removed++;
      // 上限在删除后检查，传零也会先删除首个匹配项。
      if (max_removed && removed >= *max_removed) {
	break;
      }
    }
    // 返回实际删除数，巡检调度用上限一取消指定级别的任务。
    return removed;
  }

  /**
   * accumulate
   *
   * (mimics std::accumulate() for a binary operator)
   * Accumulate (performing a 'left fold') over all entries.  Invokes passed
   * function with three params:
   * f(acc, v, eligible_for_dequeue);
   */
  // 先折叠就绪任务再接续等待任务，回调第三个参数标明是否到期。
  template <class ACC, typename BOP>
  ACC accumulate(BOP&& op) const {
    // 初值取自累加器的默认构造，类型需提供可用的起始状态。
    ACC acc;
    acc = std::accumulate(
	eligible_queue.begin(), eligible_queue.end(), std::move(acc),
	[op](ACC&& acc, const auto& i) {
	  // 每步把上一次结果交给回调，就绪任务标记为真。
	  return op(std::move(acc), i.v, true);
	});
    // 将第一轮结果移入第二轮，等待任务标记为假。
    acc = std::accumulate(
	ineligible_queue.begin(), ineligible_queue.end(), std::move(acc),
	[op](ACC&& acc, const auto& i) {
	  return op(std::move(acc), i.v, false);
	});
    return acc;
  }

  /**
   * for_each
   *
   * Traverse contents of queue.  Invokes passed function with two params:
   * f(val, eligible_for_dequeue);
   */
  // 只读遍历两队，回调收到借用的任务值和就绪状态。
  template <typename F>
  void for_each(F&& f) const {
    // 先按调度优先级访问已到期任务。
    for (auto&& i : eligible_queue) {
      std::invoke(f, i.v, true);
    }
    // 再按最早执行时间访问等待项。
    for (auto&& i : ineligible_queue) {
      std::invoke(f, i.v, false);
    }
  }

  // 两队共享访问次数上限，优先展示就绪任务。
  template <typename F>
  void for_each_n(F&& f, int up_to) const {
    for (auto&& i : eligible_queue) {
      // 剩余额度非正就直接结束，本项不触发回调。
      if (up_to-- <= 0) {
	return;
      }
      std::invoke(f, i.v, true);
    }
    // 等待项只能使用第一轮剩下的额度。
    for (auto&& i : ineligible_queue) {
      if (up_to-- <= 0) {
	return;
      }
      std::invoke(f, i.v, false);
    }
  }

  // 两个调度集合互斥，相加即可得到任务总数。
  int total_count() const {
    return ineligible_queue.size() + eligible_queue.size();
  }

  // 只统计已跨过时间门槛的任务，不应用出队谓词。
  int eligible_count() const { return eligible_queue.size(); }

  // 批量清空时先解除两队链接，避免销毁仍被引用的钩子。
  void clear() {
    ineligible_queue.clear();
    eligible_queue.clear();
    // 由唯一持有节点的登记表逐项释放内存。
    removal_registry.clear_and_dispose(removal_registry_disposer_t{});
  }

  // 析构复用清空路径，未到期的任务也一并回收。
  ~not_before_queue_t() {
    clear();
  }
};
