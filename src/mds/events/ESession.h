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

#ifndef CEPH_MDS_ESESSION_H
#define CEPH_MDS_ESESSION_H

#include "common/config.h"
#include "include/types.h"

#include "../LogEvent.h"

// 记录单个客户端的会话开关及关闭时遗留的编号处置。
class ESession : public LogEvent {
 protected:
  // 客户端实例用于建立会话，关闭时按其中的实体名查找。
  entity_inst_t client_inst;
  // 真值打开会话，假值关闭或重置已重连的会话。
  bool open;    // open or close
  // 会话表已达到该版本时跳过开关动作，仍需单独检查编号表。
  version_t cmapv{0};  // client map version

  // 关闭时可直接归还给编号表的区间。
  interval_set<inodeno_t> inos_to_free;
  // 归还后的编号表版本，零表示不据此重放归还。
  version_t inotablev{0};

  // 必须先清理的区间，重放先挂到本段，完成后由 EPurged 核销。
  interval_set<inodeno_t> inos_to_purge;
  
  // Client metadata stored during open
  // 打开时恢复客户端提供的会话属性。
  client_metadata_t client_metadata;

  // persist auth_name to allow journal recreated session to be reclaimed
  // 重建会话时仅补入缺失的认证身份，供后续认领。
  EntityName auth_name;

 public:
  // 供事件解码使用，实际开关方向从日志读取。
  ESession() : LogEvent(EVENT_SESSION), open(false) { }
  // 打开路径保存客户端属性和认证名，不附带编号释放操作。
  ESession(const entity_inst_t& inst, bool o, version_t v,
	   const client_metadata_t& cm, EntityName auth_name_) :
    LogEvent(EVENT_SESSION),
    client_inst(inst), open(o), cmapv(v), inotablev(0),
    client_metadata(cm), auth_name(auth_name_) { }
  // 关闭路径分开携带可立即归还和必须延后清理的编号。
  ESession(const entity_inst_t& inst, bool o, version_t v,
	   const interval_set<inodeno_t>& to_free, version_t iv,
	   const interval_set<inodeno_t>& to_purge, EntityName auth_name_) :
    LogEvent(EVENT_SESSION), client_inst(inst), open(o), cmapv(v),
    inos_to_free(to_free), inotablev(iv), inos_to_purge(to_purge),
    auth_name(auth_name_) {}

  // 同时保存会话版本和编号表版本，以便两者独立追赶。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 按记录版本还原关闭清单和可用的客户端身份字段。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<ESession> generate_test_instances();

  void print(std::ostream& out) const override {
    if (open)
      out << "ESession " << client_inst << " open cmapv " << cmapv;
    else
      out << "ESession " << client_inst << " close cmapv " << cmapv;
    if (inos_to_free.size() || inos_to_purge.size())
      out << " (" << inos_to_free.size() << " to free, v" << inotablev
	  << ", " << inos_to_purge.size() << " to purge)";
  }
  
  // 登记会话表版本，仅在有直接归还且版本有效时登记编号表版本。
  void update_segment() override;
  // 会话版本应逐次推进，跳版时要求允许清空会话表才能重置版本。
  void replay(MDSRank *mds) override;
  // 返回实例副本，调用方无需持有事件对象。
  entity_inst_t get_client_inst() const {return client_inst;}
};
WRITE_CLASS_ENCODER_FEATURES(ESession)

#endif
