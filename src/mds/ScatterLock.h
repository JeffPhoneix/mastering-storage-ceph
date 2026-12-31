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


#ifndef CEPH_SCATTERLOCK_H
#define CEPH_SCATTERLOCK_H

#include "SimpleLock.h"

#include "include/xlist.h"

class MDSContext;

// 在普通锁状态机之上跟踪分散更新、汇聚写回与恢复状态。
class ScatterLock : public SimpleLock {
public:
  // 复用父缓存对象与锁类型，由类型选择具体状态表。
  ScatterLock(MDSCacheObject *o, const LockType *lt) :
    SimpleLock(o, lt) {}
  // 销毁前更新队列节点和时间戳必须已随清脏释放。
  ~ScatterLock() override {
    ceph_assert(!_more);
  }

  // 让通用锁处理路径识别需要额外写回检查的锁。
  bool is_scatterlock() const override {
    return true;
  }

  // 除同步且无人持锁外，还要求没有待合并或正在写回的更新。
  bool is_sync_and_unlocked() const {
    return
      SimpleLock::is_sync_and_unlocked() && 
      !is_dirty() &&
      !is_flushing();
  }

  // 只依据当前状态判断能否固定分散锁，传入的独占客户端不参与。
  bool can_scatter_pin(client_t loner) {
    /*
      LOCK : NOT okay because it can MIX and force replicas to journal something
      TSYN : also not okay for same reason
      EXCL : also not okay

      MIX  : okay, replica can stall before sending AC_SYNCACK
      SYNC : okay, replica can stall before sending AC_MIXACK or AC_LOCKACK
    */   
    // 同步态和混合态允许副本在发确认前暂停，其余状态不放行。
    return
      get_state() == LOCK_SYNC ||
      get_state() == LOCK_MIX;
  }

  // 截断等待快照同步时，将文件独占锁转入专用状态并登记重试。
  void set_xlock_snap_sync(MDSContext *c)
  {
    // 此过渡只适用于文件锁，不能用于目录分片树或递归统计锁。
    ceph_assert(get_type() == CEPH_LOCK_IFILE);
    // 要求仍处在独占操作或独占完成阶段。
    ceph_assert(state == LOCK_XLOCK || state == LOCK_XLOCKDONE);
    // 先记录等待快照同步的状态，再把回调挂到稳定事件。
    state = LOCK_XLOCKSNAP;
    // 回调由父对象代管，锁重新稳定后再重试截断。
    add_waiter(WAIT_STABLE, c);
  }

  // 取得可挂入更新列表的内嵌节点，重复标脏可据此检查是否已入列。
  xlist<ScatterLock*>::item *get_updated_item() { return &more()->item_updated; }

  // 读取本轮入列时间，没有扩展记录时返回默认时间。
  utime_t get_update_stamp() {
    return _more ? _more->update_stamp : utime_t();
  }

  // 首次入列记录时钟值，供周期检查计算已等待时长。
  void set_update_stamp(utime_t t) { more()->update_stamp = t; }

  // 记下希望进入分散写状态的请求，实际迁移由锁管理器推进。
  void set_scatter_wanted() {
    state_flags |= SCATTER_WANTED;
  }
  // 记下希望收拢分散更新的请求，不立即改变锁状态。
  void set_unscatter_wanted() {
    state_flags |= UNSCATTER_WANTED;
  }
  // 清掉分散意向，保留独立的收拢标志。
  void clear_scatter_wanted() {
    state_flags &= ~SCATTER_WANTED;
  }
  // 清掉收拢意向，不影响仍在进行的写回。
  void clear_unscatter_wanted() {
    state_flags &= ~UNSCATTER_WANTED;
  }
  // 查询是否还有进入分散状态的意向。
  bool get_scatter_wanted() const {
    return state_flags & SCATTER_WANTED;
  }
  // 查询是否需要从分散状态收拢。
  bool get_unscatter_wanted() const {
    return state_flags & UNSCATTER_WANTED;
  }

  // 有尚未转入写回批次的更新时为真。
  bool is_dirty() const override {
    return state_flags & DIRTY;
  }
  // 上一批已开始写回但尚未结束时为真。
  bool is_flushing() const override {
    return state_flags & FLUSHING;
  }
  // 记录一批写回已经结束，不能由此断定没有新脏数据。
  bool is_flushed() const override {
    return state_flags & FLUSHED;
  }
  // 判断父对象是否仍需为分散更新保留固定引用。
  bool is_dirty_or_flushing() const {
    return is_dirty() || is_flushing();
  }

  // 为尚未汇聚的更新标脏，与在途批次共享一份父对象引用。
  void mark_dirty() { 
    // 已脏时重复标记无需再固定父对象。
    if (!is_dirty()) {
      // 若旧批次仍在写回，它持有的引用可覆盖这次新增更新。
      if (!is_flushing())
	parent->get(MDSCacheObject::PIN_DIRTYSCATTERED);
      // 即使已有在途批次，也要单独记住此后产生的更新。
      set_dirty();
    }
  }
  // 将当前脏批次转为写回中，真正的日志提交由调用方发起。
  void start_flush() {
    // 没有待写更新时不创建新的写回批次。
    if (is_dirty()) {
      // 先设置在途标志，固定引用跨越清除脏标志的过程。
      set_flushing();
      // 摘除本轮更新节点，让后续修改可以重新排队。
      clear_dirty();
    }
  }
  // 延迟写回回调应用变更后在此结束本批，副本也可在收到完成通知时调用。
  void finish_flush() {
    // 没有在途批次时忽略完成动作，避免重复释放。
    if (is_flushing()) {
      // 结束旧批次的在途状态，不清除新一轮脏标志。
      clear_flushing();
      // 留下本轮完成标志供锁状态推进路径消费。
      set_flushed();
      // 写回期间若有新更新，仍需保留父对象引用及脏记录。
      if (!is_dirty()) {
	// 最后一轮更新完成后归还首次标脏取得的引用。
	parent->put(MDSCacheObject::PIN_DIRTYSCATTERED);
	// 按锁类型清理父对象对应的分散更新记录。
	parent->clear_dirty_scattered(get_type());
      }
    }
  }
  // 清除已消费的完成标志，不影响下一轮更新。
  void clear_flushed() override {
    state_flags &= ~FLUSHED;
  }
  // 复用状态切换清理脏记录，本函数本身不提交日志。
  void remove_dirty() {
    // 将现有脏标志和更新列表节点一并收起。
    start_flush();
    // 通过完成路径释放无需保留的固定引用。
    finish_flush();
    // 清理结束不留下待消费的完成标志。
    clear_flushed();
  }

  // 根据强重加入消息推断本地状态，避免漏掉副本可能保有的写锁。
  void infer_state_from_strong_rejoin(int rstate, bool locktoo) {
    // 混合态或正从混合态退出的副本都按仍可能分散写处理。
    if (rstate == LOCK_MIX || 
	rstate == LOCK_MIX_LOCK || // replica still has wrlocks?
	rstate == LOCK_MIX_SYNC)
      state = LOCK_MIX;
    // 只有调用方允许同时恢复锁定态时才采纳对端的锁定报告。
    else if (locktoo && rstate == LOCK_LOCK)
      state = LOCK_LOCK;
  }

  // 为指定重加入副本编码状态，并标记本端是否需等待回放。
  void encode_state_for_rejoin(ceph::buffer::list& bl, int rep) {
    // 通常发送状态表给出的副本视图。
    __s16 s = get_replica_state();
    // 尚欠该副本确认时需保留过渡信息，不能直接宣告稳定。
    if (is_gathering(rep)) {
      // the recovering mds may hold rejoined wrlocks
      // 正往同步态收拢时传递相同方向，其余待确认情形编码为向锁定态收拢。
      if (state == LOCK_MIX_SYNC)
	s = LOCK_MIX_SYNC;
      else
	s = LOCK_MIX_LOCK;
    }

    // If there is a recovering mds who replcated an object when it failed
    // and scatterlock in the object was in MIX state, It's possible that
    // the recovering mds needs to take wrlock on the scatterlock when it
    // replays unsafe requests. So this mds should delay taking rdlock on
    // the scatterlock until the recovering mds finishes replaying unsafe.
    // Otherwise unsafe requests may get replayed after current request.
    //
    // For example:
    // The recovering mds is auth mds of a dirfrag, this mds is auth mds
    // of corresponding inode. when 'rm -rf' the direcotry, this mds should
    // delay the rmdir request until the recovering mds has replayed unlink
    // requests.
    // 对端可能需要重放写操作时，本端读锁路径须检查恢复进度。
    if (s == LOCK_MIX || s == LOCK_MIX_LOCK || s == LOCK_MIX_SYNC)
      mark_need_recover();

    using ceph::encode;
    // 发送的是为该副本选出的十六位状态值。
    encode(s, bl);
  }

  // 恢复副本锁状态，把中断的写回重新列为待处理更新。
  void decode_state_rejoin(ceph::buffer::list::const_iterator& p, std::vector<MDSContext*>& waiters, bool survivor) {
    // 先由基类安装重加入状态并移出可重试的等待者。
    SimpleLock::decode_state_rejoin(p, waiters, survivor);
    // 旧写回未完成时不能把它当作已经写回。
    if (is_flushing()) {
      // 复用原有固定引用恢复脏标志，避免再次取引用。
      set_dirty();
      // 取消旧在途标记，不设置完成标志。
      clear_flushing();
    }
  }

  // 删除副本时判断是否应从待确认集合中移除该秩。
  bool remove_replica(int from, bool rejoin) {
    // 重加入期间列出的混合态及过渡态保留原等待关系。
    if (rejoin &&
	(state == LOCK_MIX ||
	 state == LOCK_MIX_SYNC ||
	 state == LOCK_MIX_LOCK2 ||
	 state == LOCK_MIX_TSYN ||
	 state == LOCK_MIX_EXCL))
      return false;
    // 其他场景沿用基类判断，只有移走最后一个待确认者才返回真。
    return SimpleLock::remove_replica(from);
  }

  void print(std::ostream& out) const override {
    out << "(";
    _print(out);
    if (is_dirty())
      out << " dirty";
    if (is_flushing())
      out << " flushing";
    if (is_flushed())
      out << " flushed";
    if (get_scatter_wanted())
      out << " scatter_wanted";
    out << ")";
  }

private:
  // 仅为需要跟踪更新队列的锁分配这组附加字段。
  struct more_bits_t {
    // 节点内保存锁指针，供锁管理器从更新列表找回本锁。
    xlist<ScatterLock*>::item item_updated;
    // 本轮挂入更新列表的时间，用于判断是否达到催写间隔。
    utime_t update_stamp;

    // 构造时将内嵌节点绑定到所属锁。
    explicit more_bits_t(ScatterLock *lock) :
      item_updated(lock)
    {}
  };

  // 首次访问更新节点或写入时间戳时才分配存储。
  more_bits_t *more() {
    // 已有记录必须复用，否则会丢失现有链表位置。
    if (!_more)
      _more.reset(new more_bits_t(this));
    return _more.get();
  }

  // 使用基类标志字段的高位，避开租约、恢复和缓存位。
  enum {
    // 期望允许分散更新。
    SCATTER_WANTED   = 1 << 8,
    // 期望收拢分散更新。
    UNSCATTER_WANTED = 1 << 9,
    // 尚有更新未转入写回。
    DIRTY            = 1 << 10,
    // 有一批更新处于写回阶段。
    FLUSHING         = 1 << 11,
    // 写回完成事件尚未清除。
    FLUSHED          = 1 << 12,
  };

  // 仅改在途位，不负责发起存储操作。
  void set_flushing() {
    state_flags |= FLUSHING;
  }
  // 撤销在途标志，正常完成和重加入恢复都可使用。
  void clear_flushing() {
    state_flags &= ~FLUSHING;
  }
  // 为后续状态判断保留完成信息。
  void set_flushed() {
    state_flags |= FLUSHED;
  }
  // 只设置脏位，固定引用由外层按写回阶段管理。
  void set_dirty() {
    state_flags |= DIRTY;
  }
  // 清除待写标志并释放本轮排队信息。
  void clear_dirty() {
    state_flags &= ~DIRTY;
    // 未建队列节点的锁无需为清理分配记录。
    if (_more) {
      // 先摘链再释放节点所在内存，避免更新列表留下悬空指针。
      _more->item_updated.remove_myself();
      _more.reset();
    }
  }

  // 由本锁独占更新记录，与基类的持锁扩展记录分开管理。
  mutable std::unique_ptr<more_bits_t> _more;
};

#endif
