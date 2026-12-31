// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_period_history.h"
#include "rgw_zone.h"

#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "rgw period history: ")

/// an ordered history of consecutive periods
// 每个侵入式树节点代表一段无缺口的领域历史。
class RGWPeriodHistory::History : public bi::avl_set_base_hook<> {
 public:
  // 从旧到新保存周期，两端都可接入相邻代次。
  std::deque<RGWPeriod> periods;

  // 段首代次是计算数组偏移的基准。
  epoch_t get_oldest_epoch() const {
    return periods.front().get_realm_epoch();
  }
  // 段尾代次也是这段历史在有序树中的键。
  epoch_t get_newest_epoch() const {
    return periods.back().get_realm_epoch();
  }
  // 两端都包含在内，段内连续才能只检查边界。
  bool contains(epoch_t epoch) const {
    return get_oldest_epoch() <= epoch && epoch <= get_newest_epoch();
  }
  // 插入路径已确认代次在段内，可直接定位需要更新的周期。
  RGWPeriod& get(epoch_t epoch) {
    return periods[epoch - get_oldest_epoch()];
  }
  // 只读游标同样用绝对代次减去当前段首重新定位。
  const RGWPeriod& get(epoch_t epoch) const {
    return periods[epoch - get_oldest_epoch()];
  }
  // 向过去补链时需要最旧成员指向的前驱标识。
  const std::string& get_predecessor_id() const {
    return periods.front().get_predecessor();
  }
};

/// value comparison for avl_set
// 不相交的段只需按各自的右端点排序。
bool operator<(const RGWPeriodHistory::History& lhs,
               const RGWPeriodHistory::History& rhs)
{
  return lhs.get_newest_epoch() < rhs.get_newest_epoch();
}

/// key-value comparison for avl_set
// 让下界查询直接比较段尾与目标代次。
struct NewestEpochLess {
  // 为真说明整段都早于目标，可以跳过。
  bool operator()(const RGWPeriodHistory::History& value, epoch_t key) const {
    return value.get_newest_epoch() < key;
  }
};


using Cursor = RGWPeriodHistory::Cursor;

// 读取有效游标所在周期，返回引用仍由历史拥有。
const RGWPeriod& Cursor::get_period() const
{
  // 计算偏移期间阻止并发前插或合并改变段首。
  std::lock_guard<std::mutex> lock(*mutex);
  // 离开函数即解锁，引用不会冻结同一周期后续的修订更新。
  return history->get(epoch);
}
// 判断是否能在当前连续段内后退一步。
bool Cursor::has_prev() const
{
  // 与前插共用互斥锁，读取更新后的最旧边界。
  std::lock_guard<std::mutex> lock(*mutex);
  return epoch > history->get_oldest_epoch();
}
// 判断是否能直接前进到下一代次。
bool Cursor::has_next() const
{
  // 与尾部追加共用互斥锁，检查时不跨越历史缺口。
  std::lock_guard<std::mutex> lock(*mutex);
  return epoch < history->get_newest_epoch();
}

// 只有指向同一段的同一代次才视为相等，空游标也按此比较。
bool operator==(const Cursor& lhs, const Cursor& rhs)
{
  return lhs.history == rhs.history && lhs.epoch == rhs.epoch;
}

// 复用位置比较，错误原因需另查错误码。
bool operator!=(const Cursor& lhs, const Cursor& rhs)
{
  return !(lhs == rhs);
}

// 实现层管理不相交的各段并保持当前段地址稳定。
class RGWPeriodHistory::Impl final {
 public:
  // 以传入周期初始化当前段，缺少标识时保持空历史。
  Impl(CephContext* cct, Puller* puller, const RGWPeriod& current_period);
  // 移除并释放侵入式树中所有节点。
  ~Impl();

  // 返回锚点副本，移动副本不改变管理器的当前位置。
  Cursor get_current() const { return current_cursor; }
  // 允许在补链时释放锁并通过拉取器读取前驱。
  Cursor attach(const DoutPrefixProvider *dpp, RGWPeriod&& period, optional_yield y, rgw::sal::ConfigStore* cfgstore);
  // 仅尝试接入已知段，不执行外部读取。
  Cursor insert(RGWPeriod&& period);
  // 查找指定领域代次在当前段的位置。
  Cursor lookup(epoch_t realm_epoch);

 private:
  /// an intrusive set of histories, ordered by their newest epoch. although
  /// the newest epoch of each history is mutable, the ordering cannot change
  /// because we prevent the histories from overlapping
  // 每段使用自身挂钩入树，树的排序依赖各段互不重叠。
  using Set = bi::avl_set<RGWPeriodHistory::History>;

  /// insert the given period into the period history, creating new unconnected
  /// histories or merging existing histories as necessary. expects the caller
  /// to hold a lock on mutex. returns a valid cursor regardless of whether it
  /// ends up in current_history, though cursors in other histories are only
  /// valid within the context of the lock
  // 需要持锁调用，返回的临时游标可能属于稍后会消失的段。
  Cursor insert_locked(RGWPeriod&& period);

  /// merge the periods from the src history onto the end of the dst history,
  /// and return an iterator to the merged history
  // 合并相邻段并返回仍存活的节点位置。
  Set::iterator merge(Set::iterator dst, Set::iterator src);

  /// construct a Cursor object using Cursor's private constructor
  // 让游标借用本管理器的锁与节点。
  Cursor make_cursor(Set::const_iterator history, epoch_t epoch);

  // 用于报告周期身份冲突的运行上下文。
  CephContext *const cct;
  // 外部持有的拉取器负责访问配置存储或主站点。
  Puller *const puller; //< interface for pulling missing periods
  // 固定在构造时的当前周期，用作补链方向的参照。
  Cursor current_cursor; //< Cursor to realm's current period

  // 插入、合并以及游标读取段内容时共用，不保护外部游标自身的移动。
  mutable std::mutex mutex; //< protects the histories

  /// set of disjoint histories that are missing intermediate periods needed to
  /// connect them together
  // 未接入当前段的记录仍保留在树中，可由后续插入连通。
  Set histories;

  /// iterator to the history that contains the realm's current period
  // 合并时必须保留此节点，避免已返回游标悬空。
  Set::const_iterator current_history;
};

// 用已有当前周期建立第一段，作为可对外访问的历史锚点。
RGWPeriodHistory::Impl::Impl(CephContext* cct, Puller* puller,
                             const RGWPeriod& current_period)
  : cct(cct), puller(puller)
{
  // 只有非空周期标识才能建立锚点。
  if (!current_period.get_id().empty()) {
    // copy the current period into a new history
    // 新节点持有当前周期的副本，独立于调用者的对象。
    auto history = new History;
    history->periods.push_back(current_period);

    // insert as our current history
    // coverity[leaked_storage:SUPPRESS]
    current_history = histories.insert(*history).first;

    // get a cursor to the current period
    // 锚点记录绝对代次，后续向两端扩展不会改变它。
    current_cursor = make_cursor(current_history, current_period.get_realm_epoch());
  } else {
    // 空历史用尾后迭代器表示，插入和补链会拒绝此状态。
    current_history = histories.end();
  }
}

// 侵入式容器不自动拥有节点，销毁时显式逐个释放。
RGWPeriodHistory::Impl::~Impl()
{
  // clear the histories and delete each entry
  histories.clear_and_dispose(std::default_delete<History>{});
}

// 从较新的历史段反向取前驱，直到原请求代次接入当前段。
Cursor RGWPeriodHistory::Impl::attach(const DoutPrefixProvider *dpp, RGWPeriod&& period, optional_yield y,
                                      rgw::sal::ConfigStore* cfgstore)
{
  // 缺失当前段就无法判定补链目标。
  if (current_history == histories.end()) {
    return Cursor{-EINVAL};
  }

  // 保留最初要返回的代次，后续会反复复用传入的周期对象。
  const auto epoch = period.get_realm_epoch();

  std::string predecessor_id;
  // 每轮插入一个已取得的周期，再决定是否还有缺口。
  for (;;) {
    {
      // hold the lock over insert, and while accessing the unsafe cursor
      // 从插入到复制前驱标识一直持锁，临时段不能在中间被其他插入合并释放。
      std::lock_guard<std::mutex> lock(mutex);

      // 本轮可能与另一拉取者重复，交给锁内插入统一判重。
      auto cursor = insert_locked(std::move(period));
      // 身份冲突等错误直接随游标返回，作用域退出时释放锁。
      if (!cursor) {
        return cursor;
      }
      // 必须检查原始目标，刚拉到的中间周期接通并不足以结束。
      if (current_history->contains(epoch)) {
        break; // the history is complete
      }

      // take the predecessor id of the most recent history
      // 新记录在锚点之后时，从它所在段的最旧成员继续往回找。
      if (cursor.get_epoch() > current_cursor.get_epoch()) {
        predecessor_id = cursor.history->get_predecessor_id();
      } else {
        // 目标较旧时改从当前段向前追溯。
        predecessor_id = current_history->get_predecessor_id();
      }
    }

    // 仍未连通却已无前驱标识，无法继续填补缺口。
    if (predecessor_id.empty()) {
      ldpp_dout(dpp, -1) << "reached a period with an empty predecessor id" << dendl;
      return Cursor{-EINVAL};
    }

    // pull the period outside of the lock
    // 已复制标识并释放互斥锁，存储或网络等待期间其他插入仍可推进。
    int r = puller->pull(dpp, predecessor_id, period, y, cfgstore);
    // 拉取失败保留已插入的段，重试时可复用这些记录。
    if (r < 0) {
      return Cursor{r};
    }
  }

  // return a cursor to the requested period
  // 返回原始代次在稳定当前段中的位置。
  return make_cursor(current_history, epoch);
}

// 接收单个周期，允许暂存与当前段不相连的记录。
Cursor RGWPeriodHistory::Impl::insert(RGWPeriod&& period)
{
  // 未初始化锚点时用错误游标区分于普通的未接通。
  if (current_history == histories.end()) {
    return Cursor{-EINVAL};
  }

  // 序列化树查找、段合并及对返回节点寿命的判断。
  std::lock_guard<std::mutex> lock(mutex);

  // 先插入再判断连通性，本次插入本身可能填平缺口。
  auto cursor = insert_locked(std::move(period));

  // 有明确错误时保留错误码，不降为普通未命中。
  if (cursor.get_error()) {
    return cursor;
  }
  // we can only provide cursors that are safe to use outside of the mutex if
  // they're within the current_history, because other histories can disappear
  // in a merge. see merge() for the special handling of current_history
  // 只有合并时不会被销毁的当前段可以借给外部。
  if (cursor.history == &*current_history) {
    return cursor;
  }
  // 记录仍留在树内，空游标表示尚不能安全遍历。
  return Cursor{};
}

// 只查询当前段的覆盖范围，不查未接通的暂存段。
Cursor RGWPeriodHistory::Impl::lookup(epoch_t realm_epoch)
{
  // 此处直接读取段边界，没有像游标边界检查那样取得互斥锁。
  if (current_history != histories.end() &&
      current_history->contains(realm_epoch)) {
    return make_cursor(current_history, realm_epoch);
  }
  // 缺少锚点或代次不在当前段均视作未命中。
  return Cursor{};
}

// 持锁把新记录归入连续区间，必要时连接左右两段。
Cursor RGWPeriodHistory::Impl::insert_locked(RGWPeriod&& period)
{
  // 用领域代次定位历史位置，周期内部修订号只用于同位置更新。
  auto epoch = period.get_realm_epoch();

  // find the first history whose newest epoch comes at or after this period
  // 第一段尾部不早于目标的历史可能包含目标，也可能整体在其右侧。
  auto i = histories.lower_bound(epoch, NewestEpochLess{});

  // 没有这样的段时只需考虑最后一段能否向后扩展。
  if (i == histories.end()) {
    // epoch is past the end of our newest history
    // 调用方已确认存在当前段，树非空才能从尾后位置回退。
    auto last = --Set::iterator{i}; // last = i - 1

    // 恰好相邻才能追加，否则会破坏下标与代次的对应关系。
    if (epoch == last->get_newest_epoch() + 1) {
      // insert at the back of the last history
      // 追加到最末段不会越过其他段的排序键。
      last->periods.emplace_back(std::move(period));
      return make_cursor(last, epoch);
    }

    // create a new history for this period
    // 超出末尾且中间有缺口时单独建段，等待前驱到来。
    auto history = new History;
    history->periods.emplace_back(std::move(period));
    // coverity[leaked_storage:SUPPRESS]
    histories.insert(last, *history);

    // 直接由侵入式节点取得新段位置。
    i = Set::s_iterator_to(*history);
    return make_cursor(i, epoch);
  }

  // 命中已有代次时先核对周期标识，再比较修订号。
  if (i->contains(epoch)) {
    // already resident in this history
    auto& existing = i->get(epoch);
    // verify that the period ids match; otherwise we've forked the history
    // 同一领域代次出现不同周期意味着历史分叉，拒绝覆盖。
    if (period.get_id() != existing.get_id()) {
      lderr(cct) << "Got two different periods, " << period.get_id()
          << " and " << existing.get_id() << ", with the same realm epoch "
          << epoch << "! This indicates a fork in the period history." << dendl;
      return Cursor{-EEXIST};
    }
    // update the existing period if we got a newer period epoch
    // 同标识仅接纳更高修订，重复或旧记录不回退现有内容。
    if (period.get_epoch() > existing.get_epoch()) {
      existing = std::move(period);
    }
    // 即使没有发生覆盖，也返回已有记录的位置。
    return make_cursor(i, epoch);
  }

  // 目标正好填在右段之前，先向右段头部扩展。
  if (epoch + 1 == i->get_oldest_epoch()) {
    // insert at the front of this history
    // 前插不会改变右段用于排序的最新代次。
    i->periods.emplace_front(std::move(period));

    // try to merge with the previous history
    // 若还有左邻段，本次插入可能恰好补齐最后一个缺口。
    if (i != histories.begin()) {
      auto prev = --Set::iterator{i};
      // 只有两段连续时才允许释放其中一个节点。
      if (epoch == prev->get_newest_epoch() + 1) {
        // 合并可能保留任一侧，必须改用返回的迭代器。
        i = merge(prev, i);
      }
    }
    return make_cursor(i, epoch);
  }

  // 不与右段相邻时，仍可能接在左段末尾。
  if (i != histories.begin()) {
    auto prev = --Set::iterator{i};
    // 左段最新代次与目标之间不能有缺失记录。
    if (epoch == prev->get_newest_epoch() + 1) {
      // insert at the back of the previous history
      // 右侧仍有间隔，扩展后树中相对顺序不变。
      prev->periods.emplace_back(std::move(period));
      return make_cursor(prev, epoch);
    }
  }

  // create a new history for this period
  // 两侧都接不上时为这条记录建立独立节点。
  auto history = new History;
  history->periods.emplace_back(std::move(period));
  // coverity[leaked_storage:SUPPRESS]
  histories.insert(i, *history);

  // 该段目前可能只允许在持锁期间使用。
  i = Set::s_iterator_to(*history);
  return make_cursor(i, epoch);
}

// 合并按时间排列的相邻段，优先保证当前段对象地址不变。
RGWPeriodHistory::Impl::Set::iterator
RGWPeriodHistory::Impl::merge(Set::iterator dst, Set::iterator src)
{
  // 合并依赖严格连续，否则按代次计算的下标会错位。
  ceph_assert(dst->get_newest_epoch() + 1 == src->get_oldest_epoch());

  // always merge into current_history
  // 右段是当前段时反转通常的搬移方向。
  if (src == current_history) {
    // move the periods from dst onto the front of src
    // 按原顺序把左侧较旧记录移到当前段开头。
    src->periods.insert(src->periods.begin(),
                        std::make_move_iterator(dst->periods.begin()),
                        std::make_move_iterator(dst->periods.end()));
    // 从树中摘除并释放已经搬空的左段。
    histories.erase_and_dispose(dst, std::default_delete<History>{});
    return src;
  }

  // move the periods from src onto the end of dst
  // 其余情况保留左段并在末尾接上右侧记录。
  dst->periods.insert(dst->periods.end(),
                      std::make_move_iterator(src->periods.begin()),
                      std::make_move_iterator(src->periods.end()));
  // 释放右段后只能通过返回的左段迭代器访问合并结果。
  histories.erase_and_dispose(src, std::default_delete<History>{});
  return dst;
}

// 创建借用型游标，临时段的游标不得逃逸锁作用域。
Cursor RGWPeriodHistory::Impl::make_cursor(Set::const_iterator history,
                                           epoch_t epoch) {
  return Cursor{&*history, &mutex, epoch};
}


// 将历史存储与拉取依赖集中交给内部实现。
RGWPeriodHistory::RGWPeriodHistory(CephContext* cct, Puller* puller,
                                   const RGWPeriod& current_period)
  : impl(new Impl(cct, puller, current_period)) {}

// 释放实现对象时所有借用型游标随之失效。
RGWPeriodHistory::~RGWPeriodHistory() = default;

// 取得当前周期的独立游标副本。
Cursor RGWPeriodHistory::get_current() const
{
  return impl->get_current();
}
// 转交待连接周期和补取历史所需的存储上下文。
Cursor RGWPeriodHistory::attach(const DoutPrefixProvider *dpp, RGWPeriod&& period, optional_yield y,
                                rgw::sal::ConfigStore* cfgstore)
{
  return impl->attach(dpp, std::move(period), y, cfgstore);
}
// 仅移交已有周期，不等待缺失前驱。
Cursor RGWPeriodHistory::insert(RGWPeriod&& period)
{
  return impl->insert(std::move(period));
}
// 按领域代次查询已经接通的历史。
Cursor RGWPeriodHistory::lookup(epoch_t realm_epoch)
{
  return impl->lookup(realm_epoch);
}
