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

#ifndef CEPH_MDSTABLESERVER_H
#define CEPH_MDSTABLESERVER_H

#include <map>
#include <set>

#include "MDSTable.h"
#include "mdstypes.h" // for mds_table_pending_t
#include "mds_table_types.h" // for get_mdstable_name()

#include "common/ref.h" // for cref_t

// 恢复通知收齐后，在持有 MDS 主锁的上下文中继续恢复。
class MDSContext;
// 同一种消息承载表请求、通知和应答，由操作码区分方向。
class MMDSTableRequest;

// 为具体元数据表统一管理日志版本、两阶段事务和跨 MDS 恢复。
class MDSTableServer : public MDSTable {
public:
  // 允许通知完成回调继续发送恢复期间积压的应答。
  friend class C_ServerRecovery;

  // 用所属 MDS 和表号定位各个 rank 共享的表对象。
  MDSTableServer(MDSRank *m, int tab);
  // 由表的持有者管理生命周期，日志回调只借用服务端指针。
  ~MDSTableServer();

  // required by DencoderImplFeatureful::copy()
  // 默认复制包含待决事务在内的成员状态。
  MDSTableServer(const MDSTableServer &);
  // 赋值沿用成员的复制语义，不会重新注册异步回调。
  MDSTableServer &operator=(const MDSTableServer &);

  // 查询内容和应答格式由具体表决定。
  virtual void handle_query(const cref_t<MMDSTableRequest> &m) = 0;
  // 按当前表版本暂存请求方的变更，在线处理时将结果写入应答缓冲区。
  virtual void _prepare(const bufferlist &bl, uint64_t reqid, mds_rank_t bymds, bufferlist& out) = 0;
  // 恢复重发时按准备阶段的事务号重建应答载荷。
  virtual void _get_reply_buffer(version_t tid, bufferlist *pbl) const = 0;
  // 使指定事务生效，日志重放时没有原始请求可传。
  virtual void _commit(version_t tid, cref_t<MMDSTableRequest> req) = 0;
  // 撤销指定事务在具体表中暂存的变更。
  virtual void _rollback(version_t tid) = 0;
  // 支持内部更新的表必须自行解释载荷，否则收到该操作即中止。
  virtual void _server_update(bufferlist& bl) { ceph_abort(); }
  // 返回真表示已发起通知，调用方须等确认收齐才能继续。
  virtual bool _notify_prep(version_t tid) { return false; };

  // 登记准备事件的来源和请求号，重放时还要同步预计版本。
  void _note_prepare(mds_rank_t mds, uint64_t reqid, bool replay=false);
  // 提交生效后推进版本并清除准备记录，重放也走此入口。
  void _note_commit(uint64_t tid, bool replay=false);
  // 回滚同样占用一个表版本并终结原事务。
  void _note_rollback(uint64_t tid, bool replay=false);
  // 内部更新只推进版本，载荷由具体表处理。
  void _note_server_update(bufferlist& bl, bool replay=false);

  // 重置公共待决记录，具体表另行清理自己的数据。
  void reset_state() override;

  // 接收 MDSRank 按表号分派的服务端操作。
  void handle_request(const cref_t<MMDSTableRequest> &m);
  // 把服务端自行产生的变更交给日志，调用返回时可能尚未应用。
  void do_server_update(bufferlist& bl);

  // 先写具体表的数据和暂存变更，再由公共层写事务归属。
  virtual void encode_server_state(bufferlist& bl) const = 0;
  // 消费具体表的编码部分，将迭代器留在公共记录起点。
  virtual void decode_server_state(bufferlist::const_iterator& bl) = 0;

  // 为基类保存表对象提供可恢复的业务状态和待决事务。
  void encode_state(bufferlist& bl) const override;
  // 从同一份表对象恢复业务数据和事务索引。
  void decode_state(bufferlist::const_iterator& bl) override;

  // recovery
  // 本端进入恢复阶段时以给定成员集启动通知和应答重发。
  void finish_recovery(std::set<mds_rank_t>& active);
  // 通知条件满足后先补发准备结果，再宣告服务端就绪。
  void _do_server_recovery();

  // 新加入或重启的 MDS 需要单独补齐自己的待决事务。
  void handle_mds_recovery(mds_rank_t who);
  // 对端退出时解除通知等待，撤销尚未向该发起方发出的准备结果。
  void handle_mds_failure_or_stop(mds_rank_t who);
protected:
  // 协议表号同时用于消息路由和日志段内的版本索引。
  int table;
  // 初始为假，向活跃成员发完就绪消息后才允许单独补发。
  bool recovered = false;
  // 当前参与表同步的 MDS 编号，发通知时复制到各轮等待集合。
  std::set<mds_rank_t> active_clients;
private:
  // 每轮通知保留尚未确认的成员和收齐后的动作。
  struct notify_info_t;

  // 准备日志完成后才能进入私有的准备应答路径。
  friend class C_Prepare;
  // 提交日志完成后由回调应用变更并确认。
  friend class C_Commit;
  // 回滚日志完成后由回调清理暂存变更。
  friend class C_Rollback;
  // 内部更新回调保留载荷直到日志完成。
  friend class C_ServerUpdate;

  // 为准备事件分配事务号并请求刷新日志。
  void handle_prepare(const cref_t<MMDSTableRequest> &m);
  // 按排队时保留的事务号应用准备操作，必要时延迟应答。
  void _prepare_logged(const cref_t<MMDSTableRequest> &m, version_t tid);

  // 区分待提交、正在收尾和已处理的事务号。
  void handle_commit(const cref_t<MMDSTableRequest> &m);
  // 提交事件安全后清理在途标记并向发起方发送确认。
  void _commit_logged(const cref_t<MMDSTableRequest> &m);

  // 只接受已准备且尚未开始收尾的事务。
  void handle_rollback(const cref_t<MMDSTableRequest> &m);
  // 回滚事件安全后撤销变更，无需发送提交确认。
  void _rollback_logged(const cref_t<MMDSTableRequest> &m);

  // 将已记入日志的内部更新应用到具体表。
  void _server_update_logged(bufferlist& bl);

  // 按事务号和来源匹配通知确认，最后一份确认触发后续动作。
  void handle_notify_ack(const cref_t<MMDSTableRequest> &m);

  // 以准备版本为事务号，持久保存发起方及其请求号，供恢复时重发。
  std::map<version_t,mds_table_pending_t> pending_for_mds;  // ** child should encode this! **
  // 记录已排队但回调尚未清理的提交和回滚，防止重复收尾。
  std::set<version_t> committing_tids;

  // 普通通知按准备事务号索引，整体恢复通知按恢复时的表版本索引。
  std::map<version_t, notify_info_t> pending_notifies;
};
#endif
