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

#ifndef CEPH_MDSTABLECLIENT_H
#define CEPH_MDSTABLECLIENT_H

#include "include/buffer.h"
#include "include/types.h"
#include "include/cephfs/types.h" // for mds_rank_t
#include "common/ref.h" // for cref_t
#include "LogSegmentRef.h"

#include <list>
#include <map>
#include <set>

class MDSContext;
class MMDSTableRequest;
class MMDSTableQuery;
class MDSRank;
class LogSegment;
using ceph::bufferlist;
using ceph::cref_t;

// 维护本 rank 发往表服务端的两阶段事务及其日志段依赖。
class MDSTableClient {
public:
  // 绑定发送消息和记日志所用的 rank 与表类型。
  MDSTableClient(MDSRank *m, int tab) :
    mds(m), table(tab) {}
  // 允许按客户端基类释放具体表的实现。
  virtual ~MDSTableClient() {}

  // 分派表回复，恢复早期只在即将进入 resolve 时保留消息。
  void handle_request(const cref_t<MMDSTableRequest> &m);

  // 异步准备变更，调用者须保留事务号和可选回复缓冲区直到收到同意。
  void _prepare(bufferlist& mutation, version_t *ptid, bufferlist *pbl, MDSContext *onfinish);
  // 将已同意的事务关联到记录它的日志段，再按服务端状态决定是否发送。
  void commit(version_t tid, LogSegmentRef const& ls);

  // 对仍未收到确认的事务沿用原事务号重发提交。
  void resend_commits();
  // 先给积压请求编号，再发送所有尚未获同意的变更。
  void resend_prepares();

  // for recovery (by me)
  // 从元数据日志恢复待提交事务及其所属段。
  void got_journaled_agree(version_t tid, LogSegmentRef const& ls);
  // 重放确认记录时撤销相应的待提交标记。
  void got_journaled_ack(version_t tid);

  // 仅检查是否还在等服务端确认，不能据此推断本地确认日志已经写完。
  bool has_committed(version_t tid) const {
    return pending_commit.count(tid) == 0;
  }
  // 在事务仍待确认时登记，已有等待者由确认日志回调唤醒。
  void wait_for_ack(version_t tid, MDSContext *c) {
    ack_waiters[tid].push_back(c);
  }

  // 复制尚未确认的事务号，供 resolve 阶段交换表提交信息。
  std::set<version_t> get_journaled_tids() const {
    std::set<version_t> tids;
    // 只导出事务号，日志段引用留在本 rank。
    for (auto p : pending_commit)
      tids.insert(p.first);
    return tids;
  }

  // 表服务端故障时暂停发送，保留请求供恢复后重发。
  void handle_mds_failure(mds_rank_t mds);

  // 只有收到服务端就绪消息后才能立即发送新请求。
  bool is_server_ready(void) const {
    return server_ready;
  }

  // child must implement
  // 服务端重新就绪后由子类恢复查询。
  virtual void resend_queries() = 0;
  // 子类按具体表的协议解析查询结果。
  virtual void handle_query_result(const cref_t<MMDSTableRequest> &m) = 0;
  // 处理服务端广播的准备通知，与发起者收到同意分开。
  virtual void handle_notify_prep(const cref_t<MMDSTableRequest> &m) = 0;
  // 在线提交和重放都会通知子类更新本地缓存。
  virtual void notify_commit(version_t tid) = 0;
protected:
  // prepares
  // 保存一次准备请求的输入和输出位置，可跨越服务端故障。
  struct _pending_prepare {
    // 映射按请求号首次访问时先建立空记录。
    _pending_prepare() {}
    // 尚不能分配请求号时也要完整保存调用参数。
    _pending_prepare(MDSContext *c, version_t *pt, bufferlist *pb, bufferlist& m) :
      onfinish(c), ptid(pt), pbl(pb), mutation(m) {}

    // 同意后完成的可选回调，收到确认前就可能执行。
    MDSContext *onfinish = nullptr;
    // 调用方提供的必填输出，收到同意时填入服务端事务号。
    version_t *ptid = nullptr;
    // 可选的表特定回复内容，空指针表示无需复制。
    bufferlist *pbl = nullptr;
    // 保留原变更载荷，重发时不要求上层重新编码。
    bufferlist mutation;
  };

  // 允许日志回调调用受保护的确认完成入口。
  friend class C_LoggedAck;

  // 这里只声明查询接口，实际查询回复由 handle_request 转给子类。
  void handle_reply(class MMDSTableQuery *m);
  // 只负责唤醒已登记的等待者，待提交索引在收到确认时已移除。
  void _logged_ack(version_t tid);

  // 借用本地 rank 获取当前服务端、消息通道和元数据日志。
  MDSRank *mds;
  // 表类型同时区分消息和日志段中的待确认集合。
  int table;

  // 全一表示尚未取得编号基线，之后保存最后分配的请求号。
  uint64_t last_reqid = ~0ULL;

  // 初始和故障期间为假，此时变更留在本地。
  bool server_ready = false;

  // 按客户端请求号查找等待同意的输入及回调。
  std::map<uint64_t, _pending_prepare> pending_prepare;
  // 服务端事务号映射回原请求号，用于核对重复同意。
  std::map<version_t, uint64_t> prepared_update;
  // 首次就绪前按到达顺序暂存尚无请求号的准备操作。
  std::list<_pending_prepare> waiting_for_reqid;

  // pending commits
  // 每个待确认事务持有所属段引用，收到确认后撤销关联。
  std::map<version_t, LogSegmentRef> pending_commit;
  // 按事务号保存等待本地确认日志完成的回调，可有多个等待者。
  std::map<version_t, std::vector<MDSContext*> > ack_waiters;
};
#endif
