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

#ifndef CEPH_OSD_SESSION_H
#define CEPH_OSD_SESSION_H

#include "common/RefCountedObj.h"
#include "common/ceph_mutex.h"
#include "global/global_context.h"
#include "include/spinlock.h"
#include "OSDCap.h"
#include "OpRequest.h"
#include "Watch.h"
#include "OSDMap.h"
#include "PeeringState.h"

//#define PG_DEBUG_REFS

class PG;
#ifdef PG_DEBUG_REFS
#include "common/tracked_int_ptr.hpp"
typedef TrackedIntPtr<PG> PGRef;
#else
typedef boost::intrusive_ptr<PG> PGRef;
#endif

/*
 * A Backoff represents one instance of either a PG or an OID
 * being plugged at the client.  It's refcounted and linked from
 * the PG {pg_oid}_backoffs map and from the client Session
 * object.
 *
 * The Backoff has a lock that protects it's internal fields.
 *
 * The PG has a backoff_lock that protects it's maps to Backoffs.
 * This lock is *inside* of Backoff::lock.
 *
 * The Session has a backoff_lock that protects it's map of pg and
 * oid backoffs.  This lock is *inside* the Backoff::lock *and*
 * PG::backoff_lock.
 *
 * That's
 *
 *    Backoff::lock
 *       PG::backoff_lock
 *         Session::backoff_lock
 *
 * When the Session goes away, we move our backoff lists aside,
 * then we lock each of the Backoffs we
 * previously referenced and clear the Session* pointer.  If the PG
 * is still linked, we unlink it, too.
 *
 * When the PG clears the backoff, it will send an unblock message
 * if the Session* is still non-null, and unlink the session.
 *
 */

// PG 与会话共同引用一次限流记录，客户端按会话内编号确认暂停。
struct Backoff : public RefCountedObject {
  // 状态描述暂停通知和确认的先后关系，解除时可能仍有确认在途。
  enum {
    STATE_NEW = 1,     ///< backoff in flight to client
    STATE_ACKED = 2,   ///< backoff acked
    STATE_DELETING = 3 ///< backoff deleted, but un-acked
  };
  // 会话处理确认与 PG 解除暂停分别持锁，单独读写状态用原子量。
  std::atomic<int> state = {STATE_NEW};
  // 分片标识把相同对象范围在不同 PG 下的记录隔开。
  spg_t pgid;          ///< owning pgid
  // 创建时取会话递增序号，防止旧确认命中同范围的新记录。
  uint64_t id = 0;     ///< unique id (within the Session)

  // PG 解除时若仍未见确认，就保留会话侧记录等待迟到的确认。
  bool is_new() const {
    return state.load() == STATE_NEW;
  }
  // 客户端已确认暂停，解除时可以直接从会话索引移除。
  bool is_acked() const {
    return state.load() == STATE_ACKED;
  }
  // PG 已解除但确认尚待处理，此时仍可能在会话中查到。
  bool is_deleting() const {
    return state.load() == STATE_DELETING;
  }
  const char *get_state_name() const {
    switch (state.load()) {
    case STATE_NEW: return "new";
    case STATE_ACKED: return "acked";
    case STATE_DELETING: return "deleting";
    default: return "???";
    }
  }

  // 清理两侧引用时先锁单条记录，再进入 PG 或会话的索引锁。
  ceph::mutex lock = ceph::make_mutex("Backoff::lock");
  // NOTE: the owning PG and session are either
  //   - *both* set, or
  //   - both null (teardown), or
  //   - only session is set (and state == DELETING)
  // PG 解除或会话清场时断开此引用，避免记录继续占住 PG。
  PGRef pg;             ///< owning pg
  // 等待迟到确认时可单独保留会话引用。
  ceph::ref_t<struct Session> session;   ///< owning session
  // 起点也用作索引键，两端相等专指该对象。
  hobject_t begin, end; ///< [) range to block, unless ==, then single obj

  friend ostream& operator<<(ostream& out, const Backoff& b) {
    return out << "Backoff(" << &b << " " << b.pgid << " " << b.id
	       << " " << b.get_state_name()
	       << " [" << b.begin << "," << b.end << ") "
	       << " session " << b.session
	       << " pg " << b.pg << ")";
  }

private:
  FRIEND_MAKE_REF(Backoff);
  // 创建时同时保存两个所有者和用于通知客户端的范围。
  Backoff(spg_t pgid, PGRef pg, ceph::ref_t<Session> s,
	  uint64_t i,
	  const hobject_t& b, const hobject_t& e);
};



// 连接私有区保存会话，供接入、PG 鉴权和客户端限流共用。
struct Session : public RefCountedObject {
  // 快速认证时从连接取得的对端身份。
  EntityName entity_name;
  // PG 根据这里的授权核对普通读写及每次对象类调用。
  OSDCap caps;
  // 重置先清空连接引用，让并发检查能识别已经断开的会话。
  ConnectionRef con;
  // 保存连接建立时的对端套接字地址，供网段授权使用。
  entity_addr_t socket_addr;
  // 维护此连接关联的对象监听状态。
  WatchConState wstate;

  // 收包、映射更新重派和重置清队列都持此锁，避免同一节点被重复摘除。
  ceph::mutex session_dispatch_lock =
    ceph::make_mutex("Session::session_dispatch_lock");
  // 需要借助映射定位分片的请求按序挂入，队首版本不足时后续请求一起等。
  // 入链前显式增加请求引用，重派摘链后归还，重置则由 Putter 逐项归还。
  boost::intrusive::list<OpRequest, boost::intrusive::constant_time_size<false>> waiting_on_map;

  // 串行更新对端映射版本估计和本次应发送的起始版本。
  ceph::spinlock projected_epoch_lock;
  // 从零开始，按对端报告或已安排发送的版本向前推算，不代表收到确认。
  epoch_t projected_epoch = 0;

  /// protects backoffs; orders inside Backoff::lock *and* PG::backoff_lock
  // 会话索引锁覆盖分桶与计数的同步修改，持锁时不能反向取得单条记录锁。
  ceph::mutex backoff_lock = ceph::make_mutex("Session::backoff_lock");
  // 零值允许查询跳过加锁，非零时仍须在锁内查找具体范围。
  std::atomic<int> backoff_count= {0};  ///< simple count of backoffs
  // 先按 PG 分片再按起点分桶，同一起点可以保留多个不同编号。
  std::map<spg_t, std::map<hobject_t, std::set<ceph::ref_t<Backoff>>>> backoffs;

  // 各 PG 共用一个原子序号，创建记录前先递增。
  std::atomic<uint64_t> backoff_seq = {0};

  // for heartbeat connections only
  // 心跳会话记录对端 OSD 编号，负值表示尚未指定。
  int peer = -1;
  // 保存心跳往返所用的共享时间记录。
  HeartbeatStampsRef stamps;

  // 返回会话缓存的实际对端地址，供 PG 传给网络匹配逻辑。
  entity_addr_t& get_peer_socket_addr() {
    return socket_addr;
  }

  // 按分片、起点和编号确认暂停，终点仅随消息传入。
  void ack_backoff(
    CephContext *cct,
    spg_t pgid,
    uint64_t id,
    const hobject_t& start,
    const hobject_t& end);

  // 返回覆盖目标的记录引用，离开索引锁后调用者仍能持有它。
  ceph::ref_t<Backoff> have_backoff(spg_t pgid, const hobject_t& oid) {
    // 快速排除当前没有任何暂停记录的会话。
    if (!backoff_count.load()) {
      return nullptr;
    }
    // 与插入、移除和整表移交互斥，查找期间各层迭代器保持有效。
    std::lock_guard l(backoff_lock);
    // 校验计数归零与最外层索引为空一致。
    ceph_assert(!backoff_count == backoffs.empty());
    // 只在请求所属分片内比较对象顺序。
    auto i = backoffs.find(pgid);
    // 其他分片即使存在同名对象也不能阻塞本次请求。
    if (i == backoffs.end()) {
      return nullptr;
    }
    // 先定位第一个不小于目标的起点。
    auto p = i->second.lower_bound(oid);
    // 未精确命中且有前驱时，退到最近一个可能覆盖目标的起点。
    if (p != i->second.begin() &&
	(p == i->second.end() || p->first > oid)) {
      --p;
    }
    // 空桶或没有可检查的起点时直接落到未命中。
    if (p != i->second.end()) {
      int r = cmp(oid, p->first);
      // 目标排在首个起点之前时不可能被该范围覆盖。
      if (r == 0 || r > 0) {
	// 同起点的记录终点可能不同，逐一检查到首次命中为止。
	for (auto& q : p->second) {
	  // 起点相等也覆盖单对象暂停，否则严格排除右端点。
	  if (r == 0 || oid < q->end) {
	    // 在锁内取得强引用，避免返回后记录随索引删除而失效。
	    return &(*q);
	  }
	}
      }
    }
    // 当前候选范围均未覆盖目标。
    return nullptr;
  }

  // 返回真时 PG 应停止处理，原因也可能是会话已断连。
  bool check_backoff(
    CephContext *cct, spg_t pgid, const hobject_t& oid, const Message *m);

  // PG 建立暂停记录后，把同一记录挂到客户端一侧。
  void add_backoff(ceph::ref_t<Backoff> b) {
    // 与确认和会话重置互斥地发布索引及计数。
    std::lock_guard l(backoff_lock);
    ceph_assert(!backoff_count == backoffs.empty());
    // 将传入的引用移入相应起点集合，保留同起点的其他记录。
    backoffs[b->pgid][b->begin].insert(std::move(b));
    // 调用方每次传入新记录，计数按记录而非分桶累加。
    ++backoff_count;
  }

  // called by PG::release_*_backoffs and PG::clear_backoffs()
  // PG 解除时只摘指定记录，允许会话清场已先取走整表。
  void rm_backoff(const ceph::ref_t<Backoff>& b) {
    // 在调用方持有单条记录锁的前提下进入会话索引锁。
    std::lock_guard l(backoff_lock);
    // 确认清理期间记录的会话归属不会被另一条清理路径改写。
    ceph_assert(ceph_mutex_is_locked_by_me(b->lock));
    ceph_assert(b->session == this);
    // 先定位所属分片，找不到时无需再扣计数。
    auto i = backoffs.find(b->pgid);
    if (i != backoffs.end()) {
      // may race with clear_backoffs()
      // 在分片内按原始起点定位，同范围的其他编号仍可存活。
      auto p = i->second.find(b->begin);
      if (p != i->second.end()) {
	// 按引用查找本次要解除的那一条记录。
	auto q = p->second.find(b);
	// 只有实际找到记录才同时更新集合和总数。
	if (q != p->second.end()) {
	  p->second.erase(q);
	  --backoff_count;
	  // 最后一条记录移除后回收起点桶，避免空桶干扰前驱查找。
	  if (p->second.empty()) {
	    i->second.erase(p);
	    // 分片下再无起点时一并移除外层条目。
	    if (i->second.empty()) {
	      backoffs.erase(i);
	    }
	  }
	}
      }
    }
    // 无论哪一方先清理，计数与索引的空状态都应相符。
    ceph_assert(!backoff_count == backoffs.empty());
  }
  // 会话重置时移交全部记录，再逐条解除对 PG 的引用。
  void clear_backoffs();

private:
  FRIEND_MAKE_REF(Session);
  // 绑定连接并保存地址快照，同时初始化本连接的监听状态。
  explicit Session(CephContext *cct, Connection *con_) :
    RefCountedObject(cct),
    con(con_),
    socket_addr(con_->get_peer_socket_addr()),
    wstate(cct)
    {}
};

#endif
