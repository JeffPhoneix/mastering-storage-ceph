// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd_types.h"

// 对象上下文保存当前状态，操作上下文另存拟提交的副本。
struct ObjectState {
  // 对象标识、内部版本、用户版本和持久订阅记录都随这份元数据传递。
  object_info_t oi;
  // 存储对象存在时仍可能带有 whiteout 删除标记，读取时还要检查元数据。
  bool exists;         ///< the stored object exists (i.e., we will remember the object_info_t)

  // 尚未查到对象时默认按不存在处理。
  ObjectState() : exists(false) {}

  // 保留调用方的元数据，单独指定存储对象的存在性。
  ObjectState(const object_info_t &oi_, bool exists_)
    : oi(oi_), exists(exists_) {}
  // 接管可移交的元数据，避免复制其中的订阅等容器。
  ObjectState(object_info_t &&oi_, bool exists_)
    : oi(std::move(oi_)), exists(exists_) {}
  // 即使对象尚不存在，也要用对象标识定位上下文和锁。
  ObjectState(const hobject_t &obj) : oi(obj), exists(false) {}
};

// 记录单个对象跨请求的锁占用，等待队列由外层对象上下文维护。
struct RWState {
  // 当前模式决定后来的请求能否加入同一批持有者。
  enum State {
    // 没有持有者，此时仍可能有后台任务等待重试。
    RWNONE,
    // 允许多个读请求共享，阻止写入。
    RWREAD,
    // 允许多个有序写在途，阻止普通读越过它们。
    RWWRITE,
    // 需要读数据的有序操作独占对象，连同类请求也要等待。
    RWEXCL,
  };
  static const char *get_state_name(State s) {
    switch (s) {
    case RWNONE: return "none";
    case RWREAD: return "read";
    case RWWRITE: return "write";
    case RWEXCL: return "excl";
    default: return "???";
    }
  }
  const char *get_state_name() const {
    return get_state_name(state);
  }

  // 只统计已获准且尚未释放的请求，最后一个退出时才切换模式。
  int count;              ///< number of readers or writers
  // 外层登记的等待数用于阻止新请求持续插队。
  int waiters = 0;        ///< number waiting

  // 模式和计数共同描述占用，调用方要串行更新两者。
  State state:4;               ///< rw state
  /// if set, restart backfill when we can get a read lock
  // 恢复读尝试前就置位，普通写须为它让路。
  bool recovery_read_marker:1;
  /// if set, requeue snaptrim on lock release
  // 修剪快照未能取写锁时可要求在对象空闲后重新调度。
  bool snaptrimmer_write_marker:1;
  /// if set, restart pool migration on lock release
  // 池迁移写受阻时留下重试信号，和普通请求队列分开维护。
  bool pool_migration_write_marker:1;

  // 初始无持有者，也没有需要唤醒的后台任务。
  RWState()
    : count(0),
      state(RWNONE),
      recovery_read_marker(false),
      snaptrimmer_write_marker(false),
      pool_migration_write_marker(false)
  {}

  /// this function adjusts the counts if necessary
  // 尝试加入读批次，失败时由调用方决定是否把请求入队。
  bool get_read_lock() {
    // don't starve anybody!
    // 即便已有读者，也让排队中的请求先获得重试机会。
    if (waiters > 0) {
      return false;
    }
    switch (state) {
    // 首次读取先切换模式，再与已有读者共用计数逻辑。
    case RWNONE:
      ceph_assert(count == 0);
      state = RWREAD;
      // fall through
    case RWREAD:
      // 每个成功的读者都须配对释放一次。
      count++;
      return true;
    // 在途写可能尚未完成，普通读不能提前观察数据。
    case RWWRITE:
      return false;
    // 独占操作执行期间禁止共享读。
    case RWEXCL:
      return false;
    default:
      // 非法模式说明锁状态已损坏，不能按普通竞争重试。
      ceph_abort_msg("unhandled case");
      return false;
    }
  }

  // 贪心写只跳过排队和恢复优先级检查，仍须满足模式兼容性。
  bool get_write_lock(bool greedy=false) {
    if (!greedy) {
      // don't starve anybody!
      // 普通写遇到等待者或恢复读标记就退让，避免写批次无限延长。
      if (waiters > 0 ||
	  recovery_read_marker) {
	return false;
      }
    }
    switch (state) {
    // 空闲时建立写批次，首个写也从下方统一计数。
    case RWNONE:
      ceph_assert(count == 0);
      state = RWWRITE;
      // fall through
    case RWWRITE:
      // 已在写模式时允许继续流水提交，无需等前一个写释放。
      count++;
      return true;
    // 读者必须全部退出才能切到写模式。
    case RWREAD:
      return false;
    // 独占期间即使贪心写也不能加入。
    case RWEXCL:
      return false;
    default:
      ceph_abort_msg("unhandled case");
      return false;
    }
  }
  // 独占申请直接检查占用模式，不检查等待数。
  bool get_excl_lock() {
    switch (state) {
    // 仅空闲对象能接纳唯一的独占持有者。
    case RWNONE:
      ceph_assert(count == 0);
      state = RWEXCL;
      count = 1;
      return true;
    // 任何在途写、共享读或已有独占都会阻止本次申请。
    case RWWRITE:
      return false;
    case RWREAD:
      return false;
    case RWEXCL:
      return false;
    default:
      ceph_abort_msg("unhandled case");
      return false;
    }
  }
  /// same as get_write_lock, but ignore starvation
  // 只在已有写批次时无视等待者追加持有计数。
  bool take_write_lock() {
    if (state == RWWRITE) {
      count++;
      return true;
    }
    // 尚无写批次时仍按普通写的优先级规则申请。
    return get_write_lock();
  }
  // 返回真表示最后一个持有者已退出，外层可以唤醒等待队列。
  bool dec() {
    // 拒绝没有对应获取操作的多余释放。
    ceph_assert(count > 0);
    count--;
    // 尚有同批请求时必须保持原模式。
    if (count == 0) {
      state = RWNONE;
      return true;
    } else {
      return false;
    }
  }
  // 读锁只能归还给读批次，返回值交给外层决定是否唤醒。
  bool put_read() {
    ceph_assert(state == RWREAD);
    return dec();
  }
  // 归还一个在途写的份额，其他写仍可能占用对象。
  bool put_write() {
    ceph_assert(state == RWWRITE);
    return dec();
  }
  // 独占者退出后正常情况下对象立即空闲。
  bool put_excl() {
    ceph_assert(state == RWEXCL);
    return dec();
  }
  // 请求实际加入外层等待队列时才增加计数。
  void inc_waiters() {
    ++waiters;
  }
  // 外层整体移走等待队列时一并撤销插队限制。
  void release_waiters() {
    waiters = 0;
  }
  // 只移走部分等待者时保留剩余请求的优先级。
  void dec_waiters(int count) {
    // 移出的数量不能超过已登记的等待数。
    ceph_assert(waiters >= count);
    waiters -= count;
  }
  // 这里只判断有无持有者，不检查等待队列和后台标记。
  bool empty() const { return state == RWNONE; }

  // 允许修剪流程单独登记一次写锁释放后的重试。
  void snaptrimmer_set_write_marker() {
    snaptrimmer_write_marker = true;
  }
  // 修剪快照遵循普通写规则，调用方可选择失败后是否安排唤醒。
  bool get_snaptrimmer_write(bool mark_if_unsuccessful) {
    // 申请成功已计入写批次，无需额外登记重试。
    if (get_write_lock()) {
      return true;
    } else {
      // 仅在调用方依赖释放路径重新调度时置位。
      if (mark_if_unsuccessful)
	snaptrimmer_write_marker = true;
      return false;
    }
  }
  // 恢复读在争用期间也要阻止后来的普通写抢先进入。
  bool get_recovery_read() {
    // 成功后由恢复读释放路径清除，失败时留给解锁路径触发重试。
    recovery_read_marker = true;
    // 沿用共享读的排队检查，标记本身不授予读锁。
    if (get_read_lock()) {
      return true;
    }
    return false;
  }
  // 池迁移按普通写申请，失败后由释放路径通知迁移流程。
  bool get_pool_migration_write() {
    if (get_write_lock()) {
      return true;
    } else {
      // 即使没有普通请求入队，也保留迁移重试需求。
      pool_migration_write_marker = true;
      return false;
    }
  }
};

inline std::ostream& operator<<(std::ostream& out, const RWState& rw)
{
  return out << "rwstate(" << rw.get_state_name()
	     << " n=" << rw.count
	     << " w=" << rw.waiters
	     << ")";
}
