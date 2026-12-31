// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <deque>
#include <mutex>
#include <system_error>
#include <boost/intrusive/avl_set.hpp>
#include "include/ceph_assert.h"
#include "include/types.h"
#include "common/async/yield_context.h"
#include "common/dout.h"

namespace bi = boost::intrusive;

class RGWPeriod;
namespace rgw::sal { class ConfigStore; }

/**
 * RGWPeriodHistory tracks the relative history of all inserted periods,
 * coordinates the pulling of missing intermediate periods, and provides a
 * Cursor object for traversing through the connected history.
 */
// 按领域代次维护连续历史段，只有接入当前段的位置才向外提供有效游标。
class RGWPeriodHistory final {
 private:
  /// an ordered history of consecutive periods
  // 每段内部代次连续，段之间仍有待补齐的周期。
  class History;

  // comparisons for avl_set ordering
  // 以每段最新代次排列互不重叠的区间。
  friend bool operator<(const History& lhs, const History& rhs);
  // 支持直接用领域代次查找候选段。
  friend struct NewestEpochLess;

  // 将历史节点的所有权和合并操作集中到实现对象。
  class Impl;
  // 实现销毁时释放全部历史，借出的游标也随之失效。
  std::unique_ptr<Impl> impl;

 public:
  /**
   * Puller is a synchronous interface for pulling periods from the master
   * zone. The abstraction exists mainly to support unit testing.
   */
  // 历史补链通过此接口按标识获取缺失的前驱周期。
  class Puller {
   public:
    // 允许通过接口指针销毁具体拉取器。
    virtual ~Puller() = default;

    // 返回零时输出可插入的周期，失败时错误码交给补链方。
    virtual int pull(const DoutPrefixProvider *dpp, const std::string& period_id, RGWPeriod& period,
		     optional_yield y, rgw::sal::ConfigStore* cfgstore) = 0;
  };

  // 复制当前周期作为锚点，拉取器由外部维持有效。
  RGWPeriodHistory(CephContext* cct, Puller* puller,
                   const RGWPeriod& current_period);
  // 销毁历史前调用者须停止使用所有借出的位置。
  ~RGWPeriodHistory();

  /**
   * Cursor tracks a position in the period history and allows forward and
   * backward traversal. Only periods that are fully connected to the
   * current_period are reachable via a Cursor, because other histories are
   * temporary and can be merged away. Cursors to periods in disjoint
   * histories, as provided by insert() or lookup(), are therefore invalid and
   * their operator bool() will return false.
   */
  // 游标借用历史段并保存独立的领域代次，复制后可分别移动。
  class Cursor final {
   public:
    // 默认空游标表示没有可达位置且没有记录错误。
    Cursor() = default;
    // 失败游标保留错误码，不能用于访问周期。
    explicit Cursor(int error) : error(error) {}

    // 用错误码区分补链失败和单纯未连通。
    int get_error() const { return error; }

    /// return false for a default-constructed or error Cursor
    // 有效性只检查段指针，移动时仍须自行检查边界。
    operator bool() const { return history != nullptr; }

    // 返回领域代次，区别于周期内部的修订号。
    epoch_t get_epoch() const { return epoch; }
    // 返回历史中对象的引用，访问锁不会随引用交给调用者。
    const RGWPeriod& get_period() const;

    // 检查连续段内是否还有更早的周期。
    bool has_prev() const;
    // 检查当前段内是否已接上后继。
    bool has_next() const;

    // 调用方须先确认有前驱，移动本身不拉取缺失记录。
    void prev() { epoch--; }
    // 调用方须先确认有后继，避免跨过段尾。
    void next() { epoch++; }

    // 按段地址和位置比较，错误码不参与判等。
    friend bool operator==(const Cursor& lhs, const Cursor& rhs);
    // 与位置相等判断互为取反。
    friend bool operator!=(const Cursor& lhs, const Cursor& rhs);

   private:
    // private constructors for RGWPeriodHistory
    // 只有内部实现可从历史节点创建有位置的游标。
    friend class RGWPeriodHistory::Impl;

    // 同时借用段与其保护锁，不增加任何所有权引用。
    Cursor(const History* history, std::mutex* mutex, epoch_t epoch)
      : history(history), mutex(mutex), epoch(epoch) {}

    // 零值也可能对应尚未接通的空位置。
    int error{0};
    // 外部有效游标指向合并时保留的当前段。
    const History* history{nullptr};
    // 查周期和检查边界时与插入路径共用这把锁。
    std::mutex* mutex{nullptr};
    // 保存绝对代次，段首前插后仍能重新计算正确下标。
    epoch_t epoch{0}; //< realm epoch of cursor position
  };

  /// return a cursor to the current period
  // 取构造时的当前周期位置，后续追加不会自动移动它。
  Cursor get_current() const;

  /// build up a connected period history that covers the span between
  /// current_period and the given period, reading predecessor periods or
  /// fetching them from the master as necessary. returns a cursor at the
  /// given period that can be used to traverse the current_history
  // 插入并按需拉取前驱，直至请求的位置连到当前段或出现错误。
  Cursor attach(const DoutPrefixProvider *dpp, RGWPeriod&& period, optional_yield y, rgw::sal::ConfigStore* cfgstore);

  /// insert the given period into an existing history, or create a new
  /// unconnected history. similar to attach(), but it doesn't try to fetch
  /// missing periods. returns a cursor to the inserted period iff it's in
  /// the current_history
  // 只插入不拉取，尚未接通时返回无错误的空游标。
  Cursor insert(RGWPeriod&& period);

  /// search for a period by realm epoch, returning a valid Cursor iff it's in
  /// the current_history
  // 仅查询当前连续段，未命中不会触发远端访问。
  Cursor lookup(epoch_t realm_epoch);
};
