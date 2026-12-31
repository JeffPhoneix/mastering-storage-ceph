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

#ifndef CEPH_MDSTABLE_H
#define CEPH_MDSTABLE_H

#include "include/buffer.h"
#include "include/object.h" // for object_t
#include "include/types.h" // for version_t
#include "include/cephfs/types.h" // for mds_rank_t

#include <map>
#include <string>
#include <string_view>
#include <vector>

class Context;
class MDSContext;
class MDSRank;

// 为派生的元数据表管理整表读写和按版本等待保存的回调。
class MDSTable {
public:
  // 读写回调需要访问表名并把结果交还原表。
  friend class C_IO_MT_Load;
  friend class C_IO_MT_Save;

  // 保存表名和对象命名方式，分 rank 的表稍后绑定编号。
  MDSTable(MDSRank *m, std::string_view n, bool is_per_mds) :
    mds(m), table_name(n), per_mds(is_per_mds) {}
  // 允许通过基类指针销毁具体表。
  virtual ~MDSTable() {}

  // 初始化号段或生成分 rank 的对象名之前设置所属编号。
  void set_rank(mds_rank_t r)
  {
    rank = r;
  }

  // 返回内存中已应用的版本，重放据此跳过旧事件。
  version_t get_version() const { return version; }
  // 日志段用已成功写回的版本判断能否免去保存。
  version_t get_committed_version() const { return committed_version; }
  // 返回最近发起写入的版本，写完后仍保留此值。
  version_t get_committing_version() const { return committing_version; }
  // 返回包含在途修改的版本，供请求写入日志。
  version_t get_projected_version() const { return projected_version; }
  
  // 重放补齐版本缺口时只校正内存进度，不改变对象写回记录。
  void force_replay_version(version_t v) {
    version = projected_version = v;
  }

  //version_t project_version() { return ++projected_version; }
  //version_t inc_version() { return ++version; }

  // load/save from disk (hack)
  // 尚未启动加载或重置时才允许首次读取。
  bool is_undef() const { return state == STATE_UNDEF; }
  // 表处于可操作状态，写入在途期间也保持该状态。
  bool is_active() const { return state == STATE_ACTIVE; }
  // 已发起加载，尚未进入读回调的处理阶段。
  bool is_opening() const { return state == STATE_OPENING; }

  // 创建初始内存状态，持久化由调用者发起。
  void reset();
  // 非零目标可复用覆盖该版本的写入，零表示直接保存当前状态。
  void save(MDSContext *onfinish=0, version_t need=0);
  // 按发起写入时捕获的版本处理完成结果。
  void save_2(int r, version_t v);

  // 关闭时仅对活动表发起异步保存，不在此等待完成。
  void shutdown() {
    if (is_active()) save(0);
  }

  // 返回元数据池中的对象名，供整表读写共用。
  object_t get_object_name() const;
  // 首次异步读表，解码完成后通知可选的等待者。
  void load(MDSContext *onfinish);
  // 处理读结果和表体，无法恢复时交给 MDS 处置。
  void load_2(int, bufferlist&, Context *onfinish);

  // child must overload these
  // 子类负责按当前归属建立初始内容。
  virtual void reset_state() = 0;
  // 在公共版本字段之后解析子类表体。
  virtual void decode_state(bufferlist::const_iterator& p) = 0;
  // 追加与当前已应用版本对应的表体。
  virtual void encode_state(bufferlist& bl) const = 0;

  // 在线读写借用所属 rank，离线编解码时可为空。
  MDSRank *mds;
protected:
  // 初始状态尚无可保存的表内容。
  static const int STATE_UNDEF   = 0;
  // 防止重复启动同一张表的读取。
  static const int STATE_OPENING = 1;
  // 初始化或读回调进入活动阶段，另用版本跟踪保存进度。
  static const int STATE_ACTIVE  = 2;
  //static const int STATE_COMMITTING = 3;

  // 对象名中标识表种类的固定部分。
  std::string table_name;
  // 为真时对象名包含 rank，否则各 rank 使用同一名称。
  bool per_mds;
  // 未绑定时使用无效编号，分表初始化前由上层设置。
  mds_rank_t rank = MDS_RANK_NONE;

  // 表的打开状态独立于对象写入是否完成。
  int state = STATE_UNDEF;

  // 依次为已应用、最近送写、已写回和已预留版本，初值均为零。
  version_t version = 0, committing_version = 0, committed_version = 0, projected_version = 0;

  // 按所需最低版本聚合等待者，成功写回后从最小版本开始摘取。
  std::map<version_t, std::vector<MDSContext*> > waitfor_save;
};
#endif
