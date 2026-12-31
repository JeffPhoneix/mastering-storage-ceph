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

#ifndef CEPH_MDS_EUPDATE_H
#define CEPH_MDS_EUPDATE_H

#include <string_view>

#include "../LogEvent.h"
#include "EMetaBlob.h"

// 把一次元数据变更及其恢复所需的会话、跨 MDS 提交信息封装为同一条日志事件。
class EUpdate : public LogEvent {
public:
  // 保存目录项、索引节点等变更，重放先据此还原元数据，再处理下面的附加状态。
  EMetaBlob metablob;
  // 保存调用方给出的操作名（如 rename），日志解码仍按基类的 EVENT_UPDATE 分派。
  std::string type;
  // 重命名导入索引节点时依次编码客户端实例表和元数据表，空缓冲区表示无需补开会话。
  bufferlist client_map;
  // 有导入数据时记录会话表的预期版本，重放只在本地版本落后时补开会话。
  version_t cmapv;
  // 有其他 MDS 见证时，用此请求标识把主协调方的更新与后续 ECommitted 配对。
  metareqid_t reqid;
  // 标记是否需要跟踪其他 MDS 的提交，重放时还要通过恢复流程确认参与者名单。
  bool had_peers;

  // 解码器先构造空事件，缺少会话表版本的旧记录沿用零值。
  EUpdate() : LogEvent(EVENT_UPDATE), cmapv(0), had_peers(false) { }
  // 新建事件时复制操作名，构造函数不保存 mdlog，所属日志段由 MDLog 入队时绑定。
  EUpdate(MDLog *mdlog, std::string_view s) :
    LogEvent(EVENT_UPDATE),
    type(s), cmapv(0), had_peers(false) { }
  
  void print(std::ostream& out) const override {
    if (type.length())
      out << "EUpdate " << type << " ";
    out << metablob;
  }

  // 借出事件内的变更记录，供 MDLog 在入队前为涉及的索引节点更新最近日志序号。
  EMetaBlob *get_metablob() override { return &metablob; }

  // 将事件追加到输出缓冲区，特性位传给 metablob，已编码的客户端映射直接写入。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 按记录版本推进输入迭代器，从第 2 版起读取时间戳，从第 3 版起读取会话表版本。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<EUpdate> generate_test_instances();

  // 提交前和重放末尾都要登记段依赖，清理时据此等待表版本持久化和跨 MDS 提交完成。
  void update_segment() override;
  // MDLog 持有 mds_lock 时调用，恢复元数据后按需重建未提交请求并补开会话。
  void replay(MDSRank *mds) override;
};
// 为通用编解码入口转发成员调用，编码时由调用方显式提供特性位。
WRITE_CLASS_ENCODER_FEATURES(EUpdate)

#endif
