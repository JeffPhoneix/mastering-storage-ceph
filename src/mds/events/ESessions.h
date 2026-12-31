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

#ifndef CEPH_MDS_ESESSIONS_H
#define CEPH_MDS_ESESSIONS_H

#include "common/config.h"
#include "include/types.h"

#include "../LogEvent.h"

// 在迁移或重新加入集群时批量记录需要打开的客户端会话。
class ESessions : public LogEvent {
protected:
  // 这批会话全部打开后预期达到的会话表版本。
  version_t cmapv;  // client map version
  // 事件工厂根据旧事件类型设置此标记，不从载荷猜测格式。
  bool old_style_encode;

public:
  // 以客户端编号关联要恢复的实体实例。
  std::map<client_t,entity_inst_t> client_map;
  // 用相同编号匹配客户端属性，旧格式可能没有这张表。
  std::map<client_t,client_metadata_t> client_metadata_map;

  // 默认按带版本头的新格式解码。
  ESessions() : LogEvent(EVENT_SESSIONS), cmapv(0), old_style_encode(false) { }
  // 接管两张映射和预先分配的目标版本，供异步提交使用。
  ESessions(version_t pv, std::map<client_t,entity_inst_t>&& cm,
	    std::map<client_t,client_metadata_t>&& cmm) :
    LogEvent(EVENT_SESSIONS),
    cmapv(pv), old_style_encode(false),
    client_map(std::move(cm)),
    client_metadata_map(std::move(cmm)) {}

  // 只有工厂识别到旧事件编号后才切换解码路径。
  void mark_old_encoding() { old_style_encode = true; }

  // 新记录使用带版本头的格式保存实例、目标版本、时间和属性。
  void encode(bufferlist &bl, uint64_t features) const override;
  // 旧格式直接读取实例表和版本，剩余数据存在时才读时间戳。
  void decode_old(bufferlist::const_iterator &bl);
  // 新格式从第二版起还可读出客户端属性表。
  void decode_new(bufferlist::const_iterator &bl);
  // 按工厂预先选定的格式解释同一个输入游标。
  void decode(bufferlist::const_iterator &bl) override {
    // 旧记录没有新格式的版本头，不能先消费版本字段。
    if (old_style_encode) decode_old(bl);
    // 常规事件按结构版本选择可用字段。
    else decode_new(bl);
  }
  void dump(Formatter *f) const override;
  static std::list<ESessions> generate_test_instances();

  void print(std::ostream& out) const override {
    out << "ESessions " << client_map.size() << " opens cmapv " << cmapv;
  }
  
  // 让段过期检查覆盖本批会话的目标版本。
  void update_segment() override;
  // 仅当会话表落后时批量打开，跳过重复批次也要更新段依赖。
  void replay(MDSRank *mds) override;  
};
WRITE_CLASS_ENCODER_FEATURES(ESessions)

#endif
