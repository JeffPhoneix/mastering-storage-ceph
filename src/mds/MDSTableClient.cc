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

#include "MDSTableClient.h"
#include "MDSMap.h"

#include "MDSContext.h"
#include "mds_table_types.h"
#include "RetryMessage.h"
#include "msg/Messenger.h"

#include "messages/MMDSTableRequest.h"

#include "MDSRank.h"
#include "MDLog.h"
#include "LogSegment.h"

#include "events/ETableClient.h"

#include "common/config.h"
#include "common/debug.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << ".tableclient(" << get_mdstable_name(table) << ") "


// 让确认事件随 MDLog 的安全回调唤醒正在等待的日志段。
class C_LoggedAck : public MDSLogContextBase {
  // 借用收到服务端确认的表客户端。
  MDSTableClient *tc;
  // 保存事务号，回调时待提交索引已不存在。
  version_t tid;
  // 日志基类通过所属 rank 取得锁并在回调后推进日志安全位置。
  MDSRank *get_mds() override { return tc->mds; }
public:
  // 将这次确认与对应客户端绑定到日志完成路径。
  C_LoggedAck(MDSTableClient *a, version_t t) : tc(a), tid(t) {}
  // 日志回调按事务号查等待者，无需再次解析网络消息。
  void finish(int r) override {
    tc->_logged_ack(tid);
  }
};


// 根据恢复阶段和本地事务记录处理服务端回复。
void MDSTableClient::handle_request(const cref_t<MMDSTableRequest> &m)
{
  dout(10) << "handle_request " << *m << dendl;
  // 消息必须已按表类型路由到对应客户端。
  ceph_assert(m->table == table);

  // 进入 resolve 之前本地重放可能还没重建待提交事务。
  if (mds->get_state() < MDSMap::STATE_RESOLVE) {
    // 已请求切换到 resolve 时保留原消息，待状态切换后重新分派。
    if (mds->get_want_state() == CEPH_MDS_STATE_RESOLVE) {
      mds->wait_for_resolve(new C_MDS_RetryMessage(mds, m));
    }
    // 其余早期消息在这里直接返回，不更新事务状态。
    return;
  }

  // 服务端事务号用于提交与确认，客户端请求号用于匹配准备回复。
  version_t tid = m->get_tid();
  uint64_t reqid = m->reqid;

  switch (m->op) {
  case TABLESERVER_OP_QUERY_REPLY:
    // 查询载荷交给具体表解释。
    handle_query_result(m);
    break;

  case TABLESERVER_OP_NOTIFY_PREP:
    ceph_assert(g_conf()->mds_kill_mdstable_at != 9);
    // 准备通知由子类更新缓存，不在此完成发起者的请求。
    handle_notify_prep(m);
    break;
    
  case TABLESERVER_OP_AGREE:
    // 首次同意按客户端请求号找到输出位置和完成通知。
    if (pending_prepare.count(reqid)) {
      dout(10) << "got agree on " << reqid << " atid " << tid << dendl;

      ceph_assert(g_conf()->mds_kill_mdstable_at != 3);

      // 删除准备记录前先取出回调并写回服务端分配的事务号。
      MDSContext *onfinish = pending_prepare[reqid].onfinish;
      *pending_prepare[reqid].ptid = tid;
      // 只有请求方提供了输出缓冲区才复制附加结果。
      if (pending_prepare[reqid].pbl)
	*pending_prepare[reqid].pbl = m->bl;
      // 先把索引从请求号切换到事务号，再允许上层回调重入提交。
      pending_prepare.erase(reqid);
      prepared_update[tid] = reqid;
      // 此时只完成准备阶段，提交仍需上层驱动。
      if (onfinish) {
        onfinish->complete(0);
      }
    }
    // 恢复期间可能重收同意，已准备的事务无需再次通知上层。
    else if (prepared_update.count(tid)) {
      dout(10) << "got duplicated agree on " << reqid << " atid " << tid << dendl;
      // 同一事务必须对应原请求，且服务端尚未宣告就绪。
      ceph_assert(prepared_update[tid] == reqid);
      ceph_assert(!server_ready);
    }
    // 本地已决定提交的事务不能因重复同意而回滚。
    else if (pending_commit.count(tid)) {
      dout(10) << "stray agree on " << reqid << " tid " << tid
	       << ", already committing, will resend COMMIT" << dendl;
      ceph_assert(!server_ready);
      // will re-send commit when receiving the server ready message
    }
    // 本地既无准备请求也无提交依据，要求服务端撤销遗留准备。
    else {
      dout(10) << "stray agree on " << reqid << " tid " << tid
	       << ", sending ROLLBACK" << dendl;
      ceph_assert(!server_ready);
      // 回滚只需服务端事务号，按当前 MDSMap 选择目的 rank。
      auto req = make_message<MMDSTableRequest>(table, TABLESERVER_OP_ROLLBACK, 0, tid);
      mds->send_message_mds(req, mds->get_mds_map()->get_tableserver());
    }
    break;

  case TABLESERVER_OP_ACK:
    // 同时核对客户端索引和所属段的表事务集合，过滤重复或无关确认。
    if (pending_commit.count(tid) &&
	pending_commit[tid]->pending_commit_tids[table].count(tid)) {
      dout(10) << "got ack on tid " << tid << ", logging" << dendl;
      
      ceph_assert(g_conf()->mds_kill_mdstable_at != 7);
      
      // remove from committing list
      // 先撤销段上的依赖，再释放客户端持有的段引用。
      pending_commit[tid]->pending_commit_tids[table].erase(tid);
      pending_commit.erase(tid);

      // log ACK.
      // 将确认作为独立事件提交，已排队的段等待者要等日志回调。
      mds->mdlog->submit_entry(new ETableClient(table, TABLESERVER_OP_ACK, tid),
				     new C_LoggedAck(this, tid));
    } else {
      // 已清除索引的重复确认不会再写一次日志。
      dout(10) << "got stray ack on tid " << tid << ", ignoring" << dendl;
    }
    break;

  case TABLESERVER_OP_SERVER_READY:
    // 每次恢复只接受一次就绪通知，随后允许立即发消息。
    ceph_assert(!server_ready);
    server_ready = true;

    // 只有首次握手采用服务端给出的请求号基线，重连保留本地进度。
    if (last_reqid == ~0ULL)
      last_reqid = reqid;

    // 依次恢复查询、未获同意的准备和已决定的提交。
    resend_queries();
    resend_prepares();
    resend_commits();
    break;

  default:
    // 未知操作无法安全推断事务阶段。
    ceph_abort_msg("unrecognized mds_table_client request op");
  }
}


// 确认日志到达完成点后，把先前挂起的日志段检查交还 MDS。
void MDSTableClient::_logged_ack(version_t tid)
{
  dout(10) << "_logged_ack " << tid << dendl;
  // kick any waiters (LogSegment trim)
  // 收到确认时可能还没有任何日志段在等待。
  if (ack_waiters.count(tid)) {
    dout(15) << "kicking ack waiters on tid " << tid << dendl;
    // 移交给 rank 的等待队列后移除本地记录，避免重复唤醒。
    mds->queue_waiters(ack_waiters[tid]);
    ack_waiters.erase(tid);
  }
}

// 保存准备阶段的重发材料，并在具备编号和服务端地址时发送。
void MDSTableClient::_prepare(bufferlist& mutation, version_t *ptid, bufferlist *pbl,
			      MDSContext *onfinish)
{
  // 尚无编号基线时不能自行从零开始分配。
  if (last_reqid == ~0ULL) {
    dout(10) << "tableserver is not ready yet, waiting for request id" << dendl;
    // 按到达顺序保存变更和输出位置，首次就绪后统一编号。
    waiting_for_reqid.push_back(_pending_prepare(onfinish, ptid, pbl, mutation));
    return;
  }

  // 在已知的最后请求号上递增，重发时复用这个号码。
  uint64_t reqid = ++last_reqid;
  dout(10) << "_prepare " << reqid << dendl;

  // 发送前保留变更副本和调用方输出，保证回复可匹配、故障可重发。
  pending_prepare[reqid].mutation = mutation;
  pending_prepare[reqid].ptid = ptid;
  pending_prepare[reqid].pbl = pbl;
  pending_prepare[reqid].onfinish = onfinish;

  // 已有编号但服务端未就绪时，记录留在 pending_prepare 中。
  if (server_ready) {
    // send message
    // 准备阶段用请求号标识变更，服务端将在同意时分配事务号。
    auto req = make_message<MMDSTableRequest>(table, TABLESERVER_OP_PREPARE, reqid);
    req->bl = mutation;
    // 发送到当前映射指定的表服务端。
    mds->send_message_mds(req, mds->get_mds_map()->get_tableserver());
  } else
    dout(10) << "tableserver is not ready yet, deferring request" << dendl;
}

// 把已同意的变更转为等待服务端确认的提交。
void MDSTableClient::commit(version_t tid, LogSegmentRef const& ls)
{
  dout(10) << "commit " << tid << dendl;

  // 只允许消费一次准备结果，之后重复同意按提交中处理。
  ceph_assert(prepared_update.count(tid));
  prepared_update.erase(tid);

  // 同一事务只能挂在一个待确认日志段上。
  ceph_assert(pending_commit.count(tid) == 0);
  // 客户端保存段引用，段按表反查阻止过期的事务号。
  pending_commit[tid] = ls;
  ls->pending_commit_tids[table].insert(tid);

  // 先把本地提交决定告知子类，即使当前还不能发消息。
  notify_commit(tid);

  ceph_assert(g_conf()->mds_kill_mdstable_at != 4);

  // 故障期间保留两处索引，收到就绪通知后再重发。
  if (server_ready) {
    // send message
    // 提交使用服务端事务号，原准备请求号不再参与匹配。
    auto req = make_message<MMDSTableRequest>(table, TABLESERVER_OP_COMMIT, 0, tid);
    mds->send_message_mds(req, mds->get_mds_map()->get_tableserver());
  } else
    dout(10) << "tableserver is not ready yet, deferring request" << dendl;
}



// recovery

// 从日志重建提交决定，等服务端就绪再补发消息。
void MDSTableClient::got_journaled_agree(version_t tid, LogSegmentRef const& ls)
{
  dout(10) << "got_journaled_agree " << tid << dendl;
  // 同时恢复段的过期依赖和客户端的重发索引。
  ls->pending_commit_tids[table].insert(tid);
  pending_commit[tid] = ls;

  // 让子类缓存看到与正常提交相同的本地决定。
  notify_commit(tid);
}

// 重放确认事件时消除之前日志记录留下的提交依赖。
void MDSTableClient::got_journaled_ack(version_t tid)
{
  dout(10) << "got_journaled_ack " << tid << dendl;
  // 原段可能已裁剪，找不到对应事务就无需清理。
  if (pending_commit.count(tid)) {
    // 先通过段引用清除事务号，再释放该引用。
    pending_commit[tid]->pending_commit_tids[table].erase(tid);
    pending_commit.erase(tid);
  }
}

// 就绪后补发所有仍有本地提交依据的事务。
void MDSTableClient::resend_commits()
{
  // 每轮沿用一个未确认事务的服务端编号，索引留到确认到达。
  for (auto p = pending_commit.begin(); p != pending_commit.end(); ++p) {
    dout(10) << "resending commit on " << p->first << dendl;
    auto req = make_message<MMDSTableRequest>(table, TABLESERVER_OP_COMMIT, 0, p->first);
    // 重新查询当前服务端，避免沿用故障前的目标。
    mds->send_message_mds(req, mds->get_mds_map()->get_tableserver());
  }
}

// 恢复等待编号及已经编号但未获同意的两类请求。
void MDSTableClient::resend_prepares()
{
  // 依次把无编号请求转入可按回复查找的映射。
  while (!waiting_for_reqid.empty()) {
    // 先分配新号码并保存完整记录，再弹出队首。
    pending_prepare[++last_reqid] = waiting_for_reqid.front();
    waiting_for_reqid.pop_front();
  }

  // 统一发送新编号和原先已有编号的记录，保留原变更内容。
  for (auto p = pending_prepare.begin(); p != pending_prepare.end(); ++p) {
    dout(10) << "resending prepare on " << p->first << dendl;
    auto req = make_message<MMDSTableRequest>(table, TABLESERVER_OP_PREPARE, p->first);
    req->bl = p->second.mutation;
    // 目标取自当前映射，等待同意期间仍可再次重发。
    mds->send_message_mds(req, mds->get_mds_map()->get_tableserver());
  }
}

// 仅在表服务端故障时关闭即时发送。
void MDSTableClient::handle_mds_failure(mds_rank_t who)
{
  // 其他 rank 的故障不改变本客户端的握手状态。
  if (who != mds->get_mds_map()->get_tableserver())
    return; // do nothing.

  dout(7) << "tableserver mds." << who << " fails" << dendl;
  // 保留编号和各阶段记录，下次就绪仅重发未完成部分。
  server_ready = false;
}
