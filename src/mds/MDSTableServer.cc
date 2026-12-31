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

#include "MDSTableServer.h"
#include "MDSContext.h"
#include "MDSRank.h"
#include "MDLog.h"
#include "msg/Messenger.h"

#include "events/ETableServer.h"
#include "common/debug.h"

#include "messages/MMDSTableRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << rank << ".tableserver(" << get_mdstable_name(table) << ") "

using namespace std;

// 一轮通知只在内存中等待，服务端重启后按表状态重新发起。
struct MDSTableServer::notify_info_t {
  // 建立空等待项，发起通知的路径再填入目标和完成动作。
  notify_info_t() {}
  // 保存本轮尚未确认的 MDS，收到确认或成员退出时逐个删除。
  std::set<mds_rank_t> notify_ack_gather;
  // 普通通知记录应答目的地，整体恢复用 MDS_RANK_NONE 表示没有单一请求方。
  mds_rank_t mds;
  // 持有尚未发送的 AGREE，发起方提前退出时可改作回滚请求。
  ref_t<MMDSTableRequest> reply = NULL;
  // 仅整体恢复设置此回调，由最后解除等待的路径调用 complete。
  MDSContext *onfinish = nullptr;
};

// 关闭按 MDS 编号命名的选项，让接管者按同一表名加载状态。
MDSTableServer::MDSTableServer(MDSRank *m, int tab) :
    MDSTable(m, get_mdstable_name(tab), false), table(tab) {}

// 默认析构释放容器和消息引用，未在此驱动异步完成。
MDSTableServer::~MDSTableServer() = default;

// 沿用成员复制语义，通知记录中的回调指针也按值复制。
MDSTableServer::MDSTableServer(const MDSTableServer &) = default;
// 赋值复制当前状态，不会为副本重新发送通知。
MDSTableServer &MDSTableServer::operator=(const MDSTableServer &) = default;

// 在线回调和重放都先推进版本，让具体表以该版本暂存变更。
void MDSTableServer::_note_prepare(mds_rank_t mds, uint64_t reqid, bool replay) {
  // 本次准备占用的新版本同时就是事务号。
  version++;
  // 重放没有提前分配版本，在线回调则要保留后续事件已经预订的版本。
  if (replay)
    projected_version = version;
  // 记住原请求方，恢复时只向该 MDS 重发结果。
  pending_for_mds[version].mds = mds;
  // 请求号供发起方匹配仍在等待的准备请求。
  pending_for_mds[version].reqid = reqid;
  // 补发 AGREE 时还需携带服务端分配的事务号。
  pending_for_mds[version].tid = version;
}

// 提交事件有自己的版本，删除记录时仍使用原准备事务号。
void MDSTableServer::_note_commit(uint64_t tid, bool replay) {
  // 即使准备时已推进过版本，提交仍对应另一条日志事件。
  version++;
  // 重放后下一次在线分配必须从已应用的提交版本继续。
  if (replay)
    projected_version = version;
  // 在线路径已提前删除，重放路径依靠这里清除待决项。
  pending_for_mds.erase(tid);
}

// 回滚也必须占用日志中的版本，不能倒退到准备前的版本。
void MDSTableServer::_note_rollback(uint64_t tid, bool replay) {
  // 计入刚应用的撤销事件。
  version++;
  // 重放时同步分配起点，避免下一笔变更复用回滚版本。
  if (replay)
    projected_version = version;
  // 重放时删除原准备记录，在线路径重复删除无副作用。
  pending_for_mds.erase(tid);
}

// 内部更新的载荷已由具体表消费，公共层仅维护版本。
void MDSTableServer::_note_server_update(bufferlist& bl, bool replay) {
  // 将这次无客户端事务的变更计入表版本。
  version++;
  // 仅在重放时用已应用版本覆盖预计版本。
  if (replay)
    projected_version = version;
}

// 重置公共事务状态，经基类 reset 调用时还会在返回后对齐预计版本。
void MDSTableServer::reset_state() {
  // 旧表的准备结果不能再用于恢复重发。
  pending_for_mds.clear();
  // 让重置后的表拥有新的版本。
  ++version;
}

// MDSRank 已按表号选定服务端，此处按操作码分派同一类消息。
void MDSTableServer::handle_request(const cref_t<MMDSTableRequest> &req)
{
  // 负操作码属于表客户端，不能进入服务端状态机。
  ceph_assert(req->op >= 0);
  // 只有协议定义的服务端请求可以继续执行。
  switch (req->op) {
  // 查询直接交给具体表生成结果。
  case TABLESERVER_OP_QUERY: return handle_query(req);
  // 准备阶段需要分配新的事务号。
  case TABLESERVER_OP_PREPARE: return handle_prepare(req);
  // 提交按准备时返回的事务号查找变更。
  case TABLESERVER_OP_COMMIT: return handle_commit(req);
  // 撤销发起方不再需要的准备结果。
  case TABLESERVER_OP_ROLLBACK: return handle_rollback(req);
  // 通知确认只解除等待，不产生新的表版本。
  case TABLESERVER_OP_NOTIFY_ACK: return handle_notify_ack(req);
  // 未知操作无法解释，立即中止以暴露协议错误。
  default: ceph_abort_msg("unrecognized mds_table_server request op");
  }
}

// 将准备请求保留到日志安全回调，期间其他请求可继续预订版本。
class C_Prepare : public MDSLogContextBase {
  // 借用所属表服务端，回调不负责释放它。
  MDSTableServer *server;
  // 强引用保留原始变更、请求号和来源，分派返回后仍可访问。
  cref_t<MMDSTableRequest> req;
  // 固定排队时分配的版本，完成时不能改读已前移的预计版本。
  version_t tid;
  // 基类通过所属 MDS 获取保护表状态的主锁。
  MDSRank *get_mds() override { return server->mds; }
public:

  // 将请求引用和本次版本一起交给日志完成路径。
  C_Prepare(MDSTableServer *s, const cref_t<MMDSTableRequest> r, version_t v) : server(s), req(r), tid(v) {}
  // 常规和批量安全回调都在持有主锁时进入，避免与请求分派交错修改待决表。
  void finish(int r) override {
    // 完成准备处理后，MDLog 才推进用于日志段清理的安全位置。
    server->_prepare_logged(req, tid);
  }
};

// prepare
// 为准备操作预订版本并提交可独立重放的日志事件。
void MDSTableServer::handle_prepare(const cref_t<MMDSTableRequest> &req)
{
  dout(7) << "handle_prepare " << *req << dendl;
  // 取消息来源的 MDS 编号，与请求号一起标识发起方的请求。
  mds_rank_t from = mds_rank_t(req->get_source().num());

  ceph_assert(g_conf()->mds_kill_mdstable_at != 1);

  // 先分配预计版本，已应用版本要等日志安全后才前移。
  projected_version++;

  // 准备事件的事务号和事件版本相同，后续提交会沿用前者并另分配版本。
  ETableServer *le = new ETableServer(table, TABLESERVER_OP_PREPARE, req->reqid, from,
				      projected_version, projected_version);
  // 保存原始变更，重放时即使消息已消失也能重建暂存状态。
  le->mutation = req->bl;
  // MDLog 将事件版本记入日志段，再由提交线程追加日志并按结束字节位置安排回调。
  mds->mdlog->submit_entry(le, new C_Prepare(this, req, projected_version));
  // 主动请求刷新以推动应答，返回时不保证 Journaler 的安全位置已覆盖该事件。
  mds->mdlog->flush();
}

// 日志安全后先建立待决事务，再决定何时向发起方放行。
void MDSTableServer::_prepare_logged(const cref_t<MMDSTableRequest> &req, version_t tid)
{
  dout(7) << __func__ << ": req=" << *req << " tid " << tid << dendl;
  // 从保留的原请求取回应答目标。
  mds_rank_t from = mds_rank_t(req->get_source().num());

  ceph_assert(g_conf()->mds_kill_mdstable_at != 2);

  // 先登记归属并递增实际版本，具体表随后才能用该版本索引变更。
  _note_prepare(from, req->reqid);
  // 暂存本次准备要返回的业务结果，例如新分配的快照编号。
  bufferlist out;
  // 用原始载荷生成待决变更，此时尚未执行提交。
  _prepare(req->bl, req->reqid, from, out);
  // 校验按日志顺序实际应用的版本恰好等于预订的事务号。
  ceph_assert(version == tid);

  // 应答同时携带客户端请求号和服务端事务号，供两阶段分别匹配。
  auto reply = make_message<MMDSTableRequest>(table, TABLESERVER_OP_AGREE, req->reqid, tid);
  // 将业务结果移交给可能延迟发送的消息。
  reply->bl = std::move(out);

  // 快照表先广播含待决变更的状态，要求各成员处理后再确认。
  if (_notify_prep(tid)) {
    // 用本次事务号关联随后到达的通知确认。
    auto& p = pending_notifies[tid];
    // 固定本轮接收者，本轮不等待后来加入的成员。
    p.notify_ack_gather = active_clients;
    // 记住发起方，成员退出时据此区分回滚和缩减等待集合。
    p.mds = from;
    // 持有应答直到最后一份确认到达或发起方退出。
    p.reply = reply;
  } else {
    // 无需通知的表可以直接返回准备结果。
    mds->send_message_mds(reply, from);
  }
}

// 只让本轮尚未确认的成员推进通知完成条件。
void MDSTableServer::handle_notify_ack(const cref_t<MMDSTableRequest> &m)
{
  dout(7) << __func__ << " " << *m << dendl;
  // 按实际发送者消除等待，重复确认不能替其他成员完成。
  mds_rank_t from = mds_rank_t(m->get_source().num());
  // 普通通知携带准备事务号，恢复通知携带广播时的表版本。
  version_t tid = m->get_tid();

  // 只查找现有轮次，迟到的确认不能重新创建等待项。
  auto p = pending_notifies.find(tid);
  // 只有仍在等待的轮次才允许修改确认集合。
  if (p != pending_notifies.end()) {
    // 只有首次删除等待中的来源才需要重新检查是否收齐。
    if (p->second.notify_ack_gather.erase(from)) {
      // 仍有其他成员未确认时继续保留应答或恢复回调。
      if (p->second.notify_ack_gather.empty()) {
	// 整体恢复等待的是继续恢复的回调。
	if (p->second.onfinish)
	  // 在当前主锁保护下继续补发待决事务和就绪消息。
	  p->second.onfinish->complete(0);
	else
	  // 普通准备在所有接收者处理完通知后才发出 AGREE。
	  mds->send_message_mds(p->second.reply, p->second.mds);
	// 完成动作已执行，删除记录以免迟到的确认再次触发。
	pending_notifies.erase(p);
      }
    // 来源不在等待集合内，可能重复确认或已被移出。
    } else {
      dout(0) << "got unexpected notify ack for tid " <<  tid << " from mds." << from << dendl;
    }
  // 该轮已结束或从未登记，无需产生新的应答。
  } else {
    dout(0) << __func__ << ": tid=" << tid << " from mds." << from
	    << " not tracked in pending notifies" << dendl;
  }
}

// 把首次提交请求保留到提交事件安全，重复提交不另建回调。
class C_Commit : public MDSLogContextBase {
  // 借用负责应用待决变更的表服务端。
  MDSTableServer *server;
  // 保留事务号与发送方，完成时据此构造确认。
  cref_t<MMDSTableRequest> req;
  // 让日志完成路径在所属 MDS 的主锁下操作事务索引。
  MDSRank *get_mds() override { return server->mds; }
public:
  // 复制消息引用，使异步完成不依赖分派栈的生命周期。
  C_Commit(MDSTableServer *s, const cref_t<MMDSTableRequest> &r) : server(s), req(r) {}
  // 日志完成路径负责进入主锁，回调自身不再取锁。
  void finish(int r) override {
    // 由服务端应用变更并发送本次提交的确认。
    server->_commit_logged(req);
  }
};

// commit
// 依据待决索引和已应用版本区分首次提交、在途重发和补发确认。
void MDSTableServer::handle_commit(const cref_t<MMDSTableRequest> &req)
{
  dout(7) << "handle_commit " << *req << dendl;

  // 提交引用准备事务号，不能用当前表版本代替。
  version_t tid = req->get_tid();

  // 仍有准备记录才可能需要写新的提交事件。
  if (pending_for_mds.count(tid)) {

    // 提交和回滚共用在途集合，已有收尾事件时不能再排一条。
    if (committing_tids.count(tid)) {
      dout(0) << "got commit for tid " << tid << ", already committing, waiting." << dendl;
      // 此次重发不另行应答，原收尾路径继续执行。
      return;
    }

    ceph_assert(g_conf()->mds_kill_mdstable_at != 5);

    // 为提交分配独立的事件版本，原事务号保持不变。
    projected_version++;
    // 在异步移交前标记在途，阻止另一条请求重复提交。
    committing_tids.insert(tid);

    // 重放按事务号定位准备记录，无需再记来源和请求号，此处不单独请求刷新。
    mds->mdlog->submit_entry(new ETableServer(table, TABLESERVER_OP_COMMIT, 0, MDS_RANK_NONE, 
						    tid, projected_version),
				   new C_Commit(this, req));
  }
  // 已应用范围内且没有待决记录的事务按已提交处理，不再改表。
  else if (tid <= version) {
    dout(0) << "got commit for tid " << tid << " <= " << version
	    << ", already committed, sending ack." << dendl;
    // 即使先前确认丢失，也能用重发请求中的标识重新构造确认。
    auto reply = make_message<MMDSTableRequest>(table, TABLESERVER_OP_ACK, req->reqid, tid);
    // 直接沿本次重发使用的连接回复。
    mds->send_message(reply, req->get_connection());
  } 
  // 没有准备记录且事务号超前，无法按历史重发处理。
  else {
    // wtf.
    dout(0) << "got commit for tid " << tid << " > " << version << dendl;
    // 协议要求先收到准备结果，因此提交号不应超过已应用版本。
    ceph_assert(tid <= version);
  }
}

// 提交日志安全后，在同一主锁临界区内完成状态变更和应答。
void MDSTableServer::_commit_logged(const cref_t<MMDSTableRequest> &req)
{
  dout(7) << "_commit_logged, sending ACK" << dendl;

  ceph_assert(g_conf()->mds_kill_mdstable_at != 6);
  // 用原事务号定位具体表中暂存的内容。
  version_t tid = req->get_tid();

  // 结束公共层的待决状态，后续重发将按版本判断。
  pending_for_mds.erase(tid);
  // 解除本次提交占用的在途标记。
  committing_tids.erase(tid);

  // 先将具体表的暂存变更转为已提交状态。
  _commit(tid, req);
  // 再计入提交事件版本，与重放时的应用顺序一致。
  _note_commit(tid);

  // 表变更已应用，客户端可据此记录自己的 ACK 日志。
  auto reply = make_message<MMDSTableRequest>(table, TABLESERVER_OP_ACK, req->reqid, req->get_tid());
  // 按原请求方的 MDS 编号发送异步确认。
  mds->send_message_mds(reply, mds_rank_t(req->get_source().num()));
}

// 持有撤销请求直到回滚日志安全，避免提前丢弃暂存内容。
class C_Rollback : public MDSLogContextBase {
  // 借用保有待决事务的服务端。
  MDSTableServer *server;
  // 保留携带原事务号的消息，也可能是本地改写的未发应答。
  cref_t<MMDSTableRequest> req;
  // 为完成路径提供保护待决表的 MDS 主锁。
  MDSRank *get_mds() override { return server->mds; }
public:
  // 排队时持有消息引用，允许调用方释放自己的引用。
  C_Rollback(MDSTableServer *s, const cref_t<MMDSTableRequest> &r) : server(s), req(r) {}
  // 在日志安全回调中执行撤销，不另开应答阶段。
  void finish(int r) override {
    // 把保留的事务标识交回服务端清理。
    server->_rollback_logged(req);
  }
};

// ROLLBACK
// 回滚只允许作用于尚未开始收尾的准备事务。
void MDSTableServer::handle_rollback(const cref_t<MMDSTableRequest> &req)
{
  dout(7) << "handle_rollback " << *req << dendl;

  ceph_assert(g_conf()->mds_kill_mdstable_at != 8);
  // 本地故障清理和远端撤销都以消息中的事务号为准。
  version_t tid = req->get_tid();
  // 未知或已经结束的事务不能再次回滚。
  ceph_assert(pending_for_mds.count(tid));
  // 若已有提交或回滚在途，再撤销就会为同一准备记录生成两个结局。
  ceph_assert(!committing_tids.count(tid));

  // 撤销也要占用一个新版本以保持重放序列连续。
  projected_version++;
  // 与提交共用标记，覆盖从排队到回调之间的窗口。
  committing_tids.insert(tid);

  // 只需记录原事务号和新的事件版本，暂存内容等日志安全后再删除。
  mds->mdlog->submit_entry(new ETableServer(table, TABLESERVER_OP_ROLLBACK, 0, MDS_RANK_NONE,
						  tid, projected_version),
				 new C_Rollback(this, req));
}

// 在日志回调中完成撤销，协议不要求向请求方返回 ACK。
void MDSTableServer::_rollback_logged(const cref_t<MMDSTableRequest> &req)
{
  dout(7) << "_rollback_logged " << *req << dendl;

  // 取出准备阶段生成的事务号以匹配两层状态。
  version_t tid = req->get_tid();

  // 移除恢复时用于补发 AGREE 的归属记录。
  pending_for_mds.erase(tid);
  // 结束该事务的在途回滚。
  committing_tids.erase(tid);

  // 释放具体表按事务号暂存的变更。
  _rollback(tid);
  // 推进已应用版本，使下一条日志能按连续版本重放。
  _note_rollback(tid);
}



// SERVER UPDATE
// 服务端内部更新没有请求消息，回调自行保存更新载荷。
class C_ServerUpdate : public MDSLogContextBase {
  // 借用需要应用更新的具体表实例。
  MDSTableServer *server;
  // 保存独立的缓冲列表，调用方返回后仍能读取更新内容。
  bufferlist bl;
  // 让完成路径使用与外部表请求相同的 MDS 主锁。
  MDSRank *get_mds() override { return server->mds; }
public:
  // 在提交时复制缓冲列表，不依赖调用者的局部变量。
  C_ServerUpdate(MDSTableServer *s, bufferlist &b)  : server(s), bl(b) {}
  // 等到更新日志安全后才允许改变具体表。
  void finish(int r) override {
    // 将保留的载荷交给服务端解码并记账。
    server->_server_update_logged(bl);
  }
};

// 将内部变更纳入表的日志序列，例如移除已清理的快照编号。
void MDSTableServer::do_server_update(bufferlist& bl)
{
  dout(10) << "do_server_update len " << bl.length() << dendl;

  // 内部事件也要与客户端事务按同一版本序列排序。
  projected_version++;

  // 没有发起方、请求号或准备事务号，只有表号和新的事件版本参与定位。
  ETableServer *le = new ETableServer(table, TABLESERVER_OP_SERVER_UPDATE, 0, MDS_RANK_NONE, 0, projected_version);
  // 日志保留更新内容，供重放时独立应用。
  le->mutation = bl;
  // 交给 MDLog 排队，回调持有在线应用所需的另一份缓冲列表。
  mds->mdlog->submit_entry(le, new C_ServerUpdate(this, bl));
}

// 内部更新完成后只改变表状态，不产生客户端应答。
void MDSTableServer::_server_update_logged(bufferlist& bl)
{
  dout(10) << "_server_update_logged len " << bl.length() << dendl;
  // 先由具体表解码并应用更新。
  _server_update(bl);
  // 再推进公共版本，供后续保存和重放比较。
  _note_server_update(bl);
}

// recovery

// 恢复通知收齐后在现有主锁下继续恢复，无需再次等待日志。
class C_ServerRecovery : public MDSContext {
  // 借用正在恢复的服务端以访问最新成员集合。
  MDSTableServer *server;
  // 普通 MDSContext 要求调用者已持有所属 MDS 的主锁。
  MDSRank *get_mds() override { return server->mds; }
public:
  // 本轮恢复只需保存服务端指针，无单个客户端请求。
  C_ServerRecovery(MDSTableServer *s)  : server(s) {}
  // 最后一份确认到达或最后一个等待成员退出时进入。
  void finish(int r) override {
    // 重新读取当前活跃成员，包含等待期间新加入的 MDS。
    server->_do_server_recovery();
  }
};

// 恢复时先补发所有可达请求方的准备结果，再允许客户端重发请求。
void MDSTableServer::_do_server_recovery()
{
  dout(7) << __func__ << " " << active_clients <<  dendl;
  // 分别计算各 MDS 的请求号起点，未出现的成员默认取零。
  map<mds_rank_t, uint64_t> next_reqids;

  // 扫描从表对象和日志重建的全部未决事务。
  for (auto p : pending_for_mds) {
    // 按原发起方归并请求号并确定应答目的地。
    mds_rank_t who = p.second.mds;
    // 暂时离线的成员留待单独恢复，不删除其准备记录。
    if (!active_clients.count(who))
      continue;

    // 取该成员待决请求号的最大值加一，避免恢复后与旧请求混淆。
    if (p.second.reqid >= next_reqids[who])
      next_reqids[who] = p.second.reqid + 1;

    // 沿用原准备版本，不能用恢复结束时的最新表版本替代。
    version_t tid = p.second.tid;
    // 用原请求号和事务号恢复客户端匹配所需的标识。
    auto reply = make_message<MMDSTableRequest>(table, TABLESERVER_OP_AGREE, p.second.reqid, tid);
    // 从具体表的暂存状态重建原应答内容，无需重新分配快照编号。
    _get_reply_buffer(tid, &reply->bl);
    // 在 SERVER_READY 前发送，客户端可据本地状态识别孤立的准备结果。
    mds->send_message_mds(reply, who);
  }

  // 即使某个成员没有待决事务，也要通知它可以继续请求。
  for (auto p : active_clients) {
    // 客户端仅在请求号尚未初始化时采用此值，之后分配时还会先递增。
    auto reply = make_message<MMDSTableRequest>(table, TABLESERVER_OP_SERVER_READY, next_reqids[p]);
    // 就绪消息触发客户端重发查询、准备和提交。
    mds->send_message_mds(reply, p);
  }
  // 已发出全部就绪消息，新恢复的成员此后可单独处理。
  recovered = true;
}

// 将可重建事务的状态写入表对象，通知等待集合和在途标记不随表保存。
void MDSTableServer::encode_state(bufferlist& bl) const {
  // 先保存具体表的数据及按事务号暂存的变更。
  encode_server_state(bl);
  // 再保存事务号到原请求方的映射，以便恢复时定向补发。
  encode(pending_for_mds, bl);
}

// 按写入顺序从表对象恢复两层状态。
void MDSTableServer::decode_state(bufferlist::const_iterator& bl) {
  // 先恢复能生成应答内容的具体表数据。
  decode_server_state(bl);
  // 再恢复每个待决事务的来源和客户端请求号。
  decode(pending_for_mds, bl);
}

// 表服务端进入 RESOLVE 时，先让存活成员同步可能漏收的准备状态。
void MDSTableServer::finish_recovery(set<mds_rank_t>& active)
{
  dout(7) << __func__ << dendl;

  // 以当前达到恢复阶段的成员为通知对象，后续由成员变化路径维护。
  active_clients = active;

  // don't know if survivor mds have received all 'notify prep' messages.
  // so we need to send 'notify prep' again.
  // 有待决事务才尝试广播，具体表要求确认时延后全部恢复应答。
  if (!pending_for_mds.empty() && _notify_prep(version)) {
    // 用当前表版本标识这一轮汇总通知，无需逐笔重发通知。
    auto& q = pending_notifies[version];
    // 只等待本轮广播时已在集合中的成员。
    q.notify_ack_gather = active_clients;
    // 本轮没有单一发起方，任何成员退出都只应缩减等待集合。
    q.mds = MDS_RANK_NONE;
    // 由最后解除等待的路径完成回调并继续恢复。
    q.onfinish = new C_ServerRecovery(this);
  } else {
    // 没有待决事务或无需通知时直接补发并宣布就绪。
    _do_server_recovery();
  }
}

// 已运行的服务端为新进入恢复阶段或重启的成员补发状态。
void MDSTableServer::handle_mds_recovery(mds_rank_t who)
{
  dout(7) << "handle_mds_recovery mds." << who << dendl;

  // 先纳入活跃集合，确保整体恢复尚未结束时也能覆盖它。
  active_clients.insert(who);
  // 本端还在等待恢复通知时不能提前宣布就绪。
  if (!recovered) {
    dout(7) << " still not recovered, delaying" << dendl;
    // 整体恢复稍后会遍历更新后的成员集合。
    return;
  }

  // 没有遗留请求时向该成员报告零作为初始化值。
  uint64_t next_reqid = 0;
  // resend agrees for recovered mds
  // 逐笔检查遗留准备记录，只重建该成员的应答。
  for (auto p = pending_for_mds.begin(); p != pending_for_mds.end(); ++p) {
    // 其他成员的请求号与本次恢复无关。
    if (p->second.mds != who)
      continue;
    // 该成员的未发应答应已在退出时转入回滚，不能绕过通知等待。
    ceph_assert(!pending_notifies.count(p->second.tid));

    // 单独计算此成员待决请求号的上界，规则与整体恢复一致。
    if (p->second.reqid >= next_reqid)
      next_reqid = p->second.reqid + 1;

    // 将原请求号与原准备版本配对，供恢复中的客户端辨认。
    auto reply = make_message<MMDSTableRequest>(table, TABLESERVER_OP_AGREE, p->second.reqid, p->second.tid);
    // 从具体表重建该事务的返回值。
    _get_reply_buffer(p->second.tid, &reply->bl);
    // 在就绪消息之前发出该成员的准备结果。
    mds->send_message_mds(reply, who);
  }

  // 再告知请求号起点，允许客户端恢复发送。
  auto reply = make_message<MMDSTableRequest>(table, TABLESERVER_OP_SERVER_READY, next_reqid);
  // 只通知此次恢复的成员，其他成员已经就绪。
  mds->send_message_mds(reply, who);
}

// 成员离开时区分仍有应答待发的发起方和普通通知接收者。
void MDSTableServer::handle_mds_failure_or_stop(mds_rank_t who)
{
  dout(7) << __func__ << " mds." << who << dendl;

  // 后续广播不再把该成员列入等待集合。
  active_clients.erase(who);

  // 暂存需要撤销的应答，遍历结束后统一进入回滚日志路径。
  list<ref_t<MMDSTableRequest>> rollback;
  // 每轮通知都可能在等待同一个退出成员。
  for (auto p = pending_notifies.begin(); p != pending_notifies.end(); ) {
    // 先移动迭代器，当前轮次可能在本次循环内删除。
    auto q = p++;
    // 服务端尚未向该发起方发送 AGREE，优先撤销，不能因等待集合清空而发出应答。
    if (q->second.mds == who) {
      // haven't sent reply yet.
      // 保留带事务号的消息引用，删除等待项后仍可用来回滚。
      rollback.push_back(q->second.reply);
      // 取消本轮应答，后续迟到的确认将找不到该轮次。
      pending_notifies.erase(q);
    // 非发起方退出时只解除它本人的等待，已确认过则无需动作。
    } else if (q->second.notify_ack_gather.erase(who)) {
      // the failed mds will reload snaptable when it recovers.
      // so we can remove it from the gather set.
      // 若它是最后一个等待成员，执行与收到最后一份确认相同的收尾。
      if (q->second.notify_ack_gather.empty()) {
	// 恢复广播没有单一应答目标。
	if (q->second.onfinish)
	  // 继续向剩余活跃成员补发事务并宣布就绪。
	  q->second.onfinish->complete(0);
	else
	  // 普通通知已无等待者，向仍在的发起方发送准备结果。
	  mds->send_message_mds(q->second.reply, q->second.mds);
	// 清除已完成的轮次，避免再次发送或重复完成回调。
	pending_notifies.erase(q);
      }
    }
  }

  // 只回滚本次取消的未发应答，已发送的准备结果仍保留给恢复流程。
  for (auto &req : rollback) {
    // 复用消息中的原事务号，将未发出的 AGREE 改作本地撤销请求。
    req->op = TABLESERVER_OP_ROLLBACK;
    // 走同一条日志路径，等回滚安全后才真正删除待决变更。
    handle_rollback(req);
  }
}
