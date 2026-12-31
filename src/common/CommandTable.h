// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef COMMAND_TABLE_H_
#define COMMAND_TABLE_H_

#include <map>
#include <set>
#include <string>
#include <vector>

#include "include/buffer_fwd.h"
#include "include/types.h" // for ceph_tid_t
#include "messages/MCommand.h"
#include "messages/MMgrCommand.h"
#include "msg/Connection.h" // for ConnectionRef

// 完成通知由具体客户端在填好输出后触发。
class Context;

// 保存一条在途命令的重发材料、回包标识和调用方提供的结果位置。
class CommandOp
{
  public:
  // MDS 客户端保留目标连接引用，便于后续识别对应会话。
  ConnectionRef con;
  // 消息携带的事务号，回包按它查找本次操作，零也有效。
  ceph_tid_t tid;
  // multi_target_id == 0 means single target command
  // 同一次多目标请求共享组号，零表示不参与分组。
  ceph_tid_t multi_target_id;

  // 保存命令参数，重连时可据此重新构造消息。
  std::vector<std::string> cmd;
  // 保留输入缓冲链，首次发送后仍可用于重发。
  ceph::buffer::list    inbl;
  // 可选完成回调，由回包或失败处理路径调用，表本身不负责完成。
  Context      *on_finish;
  // 借用调用方的二进制输出位置，多目标请求可共用同一条链。
  ceph::buffer::list   *outbl;
  // 可选的文字结果位置，须保持有效直到客户端写回。
  std::string  *outs;

  // 按协商的消息类型重新封装命令，保留原事务号以匹配回复。
  MessageRef get_message(const uuid_d &fsid,
			 bool mgr=false) const
  {
    // 支持管理器专用协议时创建 MMgrCommand。
    if (mgr) {
      auto m = ceph::make_message<MMgrCommand>(fsid);
      // 把参数和数据装入新消息，操作记录仍保留原始输入。
      m->cmd = cmd;
      m->set_data(inbl);
      // 重发沿用同一事务号，不能再登记一条操作。
      m->set_tid(tid);
      return m;
    } else {
      // MDS、管理器定向命令及旧协议走通用消息，保留调用方传入的集群标识。
      auto m = ceph::make_message<MCommand>(fsid);
      m->cmd = cmd;
      // 通用消息同样附带输入链和用于回包匹配的事务号。
      m->set_data(inbl);
      m->set_tid(tid);
      return m;
    }
  }

  // 只给事务号时按单目标初始化，尚未绑定输出或回调。
  CommandOp(const ceph_tid_t t) : tid(t), multi_target_id(0), on_finish(nullptr),
                                  outbl(nullptr), outs(nullptr) {}
  // 默认构造未初始化组号，不能由事务号为零推断分组状态。
  CommandOp() : tid(0), on_finish(nullptr), outbl(nullptr), outs(nullptr) {}
  // 命令表同时传入本条事务号和所属组号，再由客户端补齐结果位置。
  CommandOp(const ceph_tid_t t, const ceph_tid_t multi_id) : tid(t), multi_target_id(multi_id),
                                                             on_finish(nullptr), outbl(nullptr), outs(nullptr) {}
};

/**
 * Hold client-side state for a collection of in-flight commands
 * to a remote service.
 */
// 由客户端在外层串行维护主表和分组索引，MDS 命令路径使用 command_lock。
template<typename T>
class CommandTable
{
protected:
  // 保存下一次分配的事务号，首条命令取零。
  ceph_tid_t last_tid;
  // 记录最近一次分配的组号，预先递增以避开单目标标记。
  ceph_tid_t last_multi_target_id;

  // 以事务号持有操作对象，删除条目会使对它的引用失效。
  std::map<ceph_tid_t, T> commands;
  // 每组只记录仍未移除的事务号，便于回包时判断是否为最后一条。
  std::map<ceph_tid_t, std::set<ceph_tid_t> > multi_targets;

public:

  // 两套编号各自从零初始化，分配时采用不同的递增顺序。
  CommandTable()
    : last_tid(0), last_multi_target_id(0)
  {}

  // 析构时检查调用方已清走所有命令，不在这里代发完成通知。
  ~CommandTable()
  {
    ceph_assert(commands.empty());
    // 查询可能留下空组，逐组检查没有残余事务号即可。
    for (const auto& pair : multi_targets) {
      ceph_assert(pair.second.empty());
    }
  }

  // 一次多目标请求先分配一个非零组号，再逐目标登记。
  ceph_tid_t get_new_multi_target_id()
  {
    return ++last_multi_target_id;
  }

  // 先建立在途记录再交给发送方填充，使后续回包能按号查找。
  T& start_command(ceph_tid_t multi_id=0)
  {
    // 取当前值后再递增，首个事务号与保留的组号零互不冲突。
    ceph_tid_t tid = last_tid++;
    // 构造实际客户端派生的操作类型并存入主表。
    commands.insert(std::make_pair(tid, T(tid, multi_id)) );

    // 只有多个目标需要额外跟踪组内未完成成员。
    if (multi_id != 0) {
      multi_targets[multi_id].insert(tid);
    }

    // 返回表内对象的引用，调用方可直接绑定输入、输出和回调。
    return commands.at(tid);
  }

  // 重连时遍历现存操作重发，返回的只读视图不复制条目。
  const std::map<ceph_tid_t, T> &get_commands() const
  {
    return commands;
  }

  // 先检查事务号是否仍在途，未知或已处理的回复可直接丢弃。
  bool exists(ceph_tid_t tid) const
  {
    return commands.count(tid) > 0;
  }

  // 返回尚未删除的成员数，当前回复在删除前也占一个名额。
  std::size_t count_multi_commands(ceph_tid_t multi_id)
  {
    // 下标访问会给不存在的组建立空集合。
    return multi_targets[multi_id].size();
  }

  // 按已确认存在的事务号借用记录，缺失时 at 不会新建条目。
  T& get_command(ceph_tid_t tid)
  {
    return commands.at(tid);
  }

  // 完成通知由调用方处理后，再同时撤销主表和组内登记。
  void erase(ceph_tid_t tid)
  {
    // 先取出组号，删除主表记录后就不能再读该对象。
    ceph_tid_t multi_id = commands.at(tid).multi_target_id;
    commands.erase(tid);
    // 从所属集合剔除本条事务号，单目标路径可能临时生成空组。
    multi_targets[multi_id].erase(tid);

    // 最后一个成员退出后回收组索引。
    if(count_multi_commands(multi_id) == 0) {
      multi_targets.erase(multi_id);
    }
  }

  // 批量移除两套记录，不重置编号，也不调用各记录的裸回调指针。
  void clear() {
    commands.clear();
    multi_targets.clear();
  }
};

#endif

