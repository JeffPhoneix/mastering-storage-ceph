// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/types.h" // for epoch_t
#include "include/utime.h"
#include "common/Formatter.h"

#include <stack>
#include <tuple>
#include <vector>
#include <boost/circular_buffer.hpp>

class PGStateHistory;

// 状态记录器通过此接口取所属 PG 正在使用的地图版本。
struct EpochSource {
  // 退出状态时才取值，允许状态存续期间 PG 继续推进地图。
  virtual epoch_t get_osdmap_epoch() const = 0;
  // 允许从接口销毁具体实现，历史记录器本身只借用版本来源。
  virtual ~EpochSource() {}
};

// 用状态对象的构造和析构配对记录进入与退出，嵌套顺序由状态机决定。
struct NamedState {
  // 借用所属状态机的记录器，快照裁剪等不记入此历史的状态传空指针。
  PGStateHistory *pgsh;
  // 只保存名称指针，调用方提供的字符串须在历史记录保留期间持续有效。
  const char *state_name;
  // 构造时采样的进入时刻，也供各状态退出时统计驻留时间。
  utime_t enter_time;
  // 返回此状态自身的名字，即使它下面还有活动子状态。
  const char *get_state_name() { return state_name; }
  // 创建状态时确定名称和进入时刻，有记录器时同时登记活动层次。
  NamedState(
    PGStateHistory *pgsh,
    const char *state_name_);
  // 析构时结束本层记录，要求内层状态已经先退出。
  virtual ~NamedState();
};

// 已退出状态按进入时刻、退出时刻、名称排列，保留父子状态各自的完整区间。
using state_history_entry = std::tuple<utime_t, utime_t, const char*>;
// 尚未退出的状态只需保存进入时刻和名称。
using embedded_state = std::pair<utime_t, const char*>;

// 从最外层状态进入到它退出算一组，期间可多次切换子状态或推进地图。
struct PGStateInstance {
  // Time spent in pg states

  // 每次退出都覆盖版本，归档时留下最外层退出所见的地图版本。
  void setepoch(const epoch_t current_epoch) {
    this_epoch = current_epoch;
  }

  // 进入子状态时保留父状态的起点，稍后可分别闭合两段时间区间。
  void enter_state(const utime_t entime, const char* state) {
    embedded_states.push(std::make_pair(entime, state));
  }

  // 调用方须保证已有匹配的进入记录，按后进先出顺序结束最内层状态。
  void exit_state(const utime_t extime) {
    // 取出这一层登记的起点和名称，避免用父状态的起点计算子状态时间。
    embedded_state this_state = embedded_states.top();
    // 按退出顺序追加，子状态的完整记录会排在其父状态之前。
    state_history.push_back(state_history_entry{
        this_state.first, extime, this_state.second});
    // 弹出后若仍有父状态，它重新成为当前状态。
    embedded_states.pop();
  }

  // 只检查是否还有活动层次，已完成的记录仍保留到整组归档。
  bool empty() const {
    return embedded_states.empty();
  }

  // 最近一次退出采样的版本，不能据此推断所有子状态的进入版本。
  epoch_t this_epoch;
  // 本组已闭合的时间区间，父状态的区间包含子状态耗时。
  std::vector<state_history_entry> state_history;
  // 栈底是仍在运行的最外层状态，栈顶是当前活动的最内层状态。
  std::stack<embedded_state> embedded_states;
};

// 为单个 PG 跟踪状态机的活动层次和近期退出记录，权威日志选择不读取这份时间历史。
class PGStateHistory {
public:
  // 环形缓冲区保留最近十组已结束的记录，当前活动组单独持有。
  PGStateHistory(const EpochSource &es) : buffer(10), es(es) {}

  // 登记新进入的一层，使用状态对象已经采样的时刻。
  void enter(const utime_t entime, const char* state);

  // 必须与最近一次未闭合的进入配对，传入名称不会用于查找或校验。
  void exit(const char* state);

  // 最外层退出后交出整组记录，下一次进入时再新建活动组。
  void reset() {
    // 移交所有权，缓冲区满时最早一组随覆盖而释放。
    buffer.push_back(std::move(pi));
    pi = nullptr;
  }

  void dump(ceph::Formatter* f) const;

  // 只查询活动组，组间空档不会把上一组最后退出的状态当作当前状态。
  const char *get_current_state() const {
    // 首次进入前和整组归档后都没有可查询的栈顶。
    if (pi == nullptr) return "unknown";
    // 最后一层退出会立即归档，因此对外查询时存在活动组就有栈顶。
    return std::get<1>(pi->embedded_states.top());
  }

private:
  // 独占尚未归档的一组记录，随最外层状态的生命周期创建和移交。
  std::unique_ptr<PGStateInstance> pi;
  // 按整组退出的先后保存历史，容量限制针对组数而非单个状态数。
  boost::circular_buffer<std::unique_ptr<PGStateInstance>> buffer;
  // 借用 PG 提供的版本来源，状态退出时仍须有效。
  const EpochSource &es;
};
