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

#ifndef CEPH_MDSTABLETYPES_H
#define CEPH_MDSTABLETYPES_H

// MDS TABLES

#include <string_view>

#include "include/ceph_assert.h" // for ceph_abort()

// 表号随表请求和日志事件传递，重放时据此查找对应的表服务端或客户端。
enum {
  // 保留旧锚点表的编号，当前 MDSRank 对该表返回空指针。
  TABLE_ANCHOR,
  // 快照表的事务由 SnapClient 和 SnapServer 分别跟踪。
  TABLE_SNAP,
};

// 表服务端构造 MDSTable 时用此名称标识持久化的表。
inline std::string_view get_mdstable_name(int t) {
  switch (t) {
  case TABLE_ANCHOR: return "anchortable";
  case TABLE_SNAP: return "snaptable";
  // 未知表号没有可用名称，直接终止以免选错表。
  default: ceph_abort(); return std::string_view();
  }
}

// MDSRank 按消息操作码的符号分派，负值交给表客户端，正值交给表服务端。
enum {
  // 客户端请求同步快照表，携带请求号以便识别应答。
  TABLESERVER_OP_QUERY        =  1,
  // 服务端回送表状态，客户端根据请求号判断能否完成本轮同步。
  TABLESERVER_OP_QUERY_REPLY  = -2,
  // 请求预备变更，服务端先把变更内容和分配的事务号写入日志。
  TABLESERVER_OP_PREPARE      =  3,
  // 按请求号交回预备结果和事务号，发起方可将事务号记入元数据事件。
  TABLESERVER_OP_AGREE        = -4,
  // 发起方在元数据日志回调中按事务号要求服务端提交预备变更。
  TABLESERVER_OP_COMMIT       =  5,
  // 客户端收到提交确认后移除待提交记录，确认入日志后唤醒已登记的清理等待者。
  TABLESERVER_OP_ACK          = -6,
  // 恢复时若收到本地已无对应事务的预备应答，请服务端撤销该事务。
  TABLESERVER_OP_ROLLBACK     =  7,
  // 服务端自主更新使用的日志操作码，重放时直接应用变更，不走请求分派。
  TABLESERVER_OP_SERVER_UPDATE = 8,
  // 服务端就绪后，客户端补发尚未完成的查询、预备和提交。
  TABLESERVER_OP_SERVER_READY = -9,
  // 服务端按事务号逐个移除已确认的客户端，收齐后继续预备流程。
  TABLESERVER_OP_NOTIFY_ACK   = 10,
  // 服务端向活跃客户端通告预备状态，需要确认时暂缓向发起方发送 AGREE。
  TABLESERVER_OP_NOTIFY_PREP  = -11,
};

inline std::string_view get_mdstableserver_opname(int op) {
  switch (op) {
  case TABLESERVER_OP_QUERY: return "query";
  case TABLESERVER_OP_QUERY_REPLY: return "query_reply";
  case TABLESERVER_OP_PREPARE: return "prepare";
  case TABLESERVER_OP_AGREE: return "agree";
  case TABLESERVER_OP_COMMIT: return "commit";
  case TABLESERVER_OP_ACK: return "ack";
  case TABLESERVER_OP_ROLLBACK: return "rollback";
  case TABLESERVER_OP_SERVER_UPDATE: return "server_update";
  case TABLESERVER_OP_SERVER_READY: return "server_ready";
  case TABLESERVER_OP_NOTIFY_ACK: return "notify_ack";
  case TABLESERVER_OP_NOTIFY_PREP: return "notify_prep";
  default: ceph_abort(); return std::string_view();
  }
}

// 这些操作码编码在预备请求的变更数据中，由快照表解释具体修改。
enum {
  // 带名字时分配快照号，只有 inode 号时记录空操作并返回当前序号。
  TABLE_OP_CREATE,
  // 按已有快照号暂存新名字和时间戳，供重命名提交。
  TABLE_OP_UPDATE,
  // 暂存待删除的快照号，同时推进供快照域使用的序号。
  TABLE_OP_DESTROY,
};

inline std::string_view get_mdstable_opname(int op) {
  switch (op) {
  case TABLE_OP_CREATE: return "create";
  case TABLE_OP_UPDATE: return "update";
  case TABLE_OP_DESTROY: return "destroy";
  default: ceph_abort(); return std::string_view();
  }
}

#endif
