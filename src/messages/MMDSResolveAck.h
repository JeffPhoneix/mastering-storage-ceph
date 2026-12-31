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

#ifndef CEPH_MMDSRESOLVEACK_H
#define CEPH_MMDSRESOLVEACK_H

#include "include/types.h"
#include "messages/MMDSOp.h"


// 领导者逐项返回未决请求的裁决，参与方仍需执行提交或回滚。
class MMDSResolveAck final : public MMDSOp {
  // 第一版将提交映射和回滚列表分开发送。
  static constexpr int HEAD_VERSION = 1;
  // 最低兼容版要求能读取两类裁决。
  static constexpr int COMPAT_VERSION = 1;
public:
  // 键存在就表示提交，值非空时还携带领导者分配的客户端能力导入信息。
  std::map<metareqid_t, ceph::buffer::list> commit;
  // 找不到对应领导者未决记录且参与方尚未开始提交时，按请求号指示回滚。
  std::vector<metareqid_t> abort;

protected:
  // 工厂创建空裁决，领导者遍历对端报告后逐项填入。
  MMDSResolveAck() : MMDSOp{MSG_MDS_RESOLVEACK, HEAD_VERSION, COMPAT_VERSION} {}
  // 裁决消息释放不代表回滚日志已经完成。
  ~MMDSResolveAck() final {}

public:
  std::string_view get_type_name() const override { return "resolve_ack"; }
  /*void print(ostream& out) const {
    out << "resolve_ack.size()
	<< "+" << ambiguous_imap.size()
	<< " imports +" << peer_requests.size() << " peer requests)";
  }
  */
  
  // 先建立空值提交项，若有能力交接再把导入表编码到该值中。
  void add_commit(metareqid_t r) {
    commit[r].clear();
  }
  // 仅追加需要撤销的请求号，回滚类型和原始数据由参与方本地记录提供。
  void add_abort(metareqid_t r) {
    abort.push_back(r);
  }

  // 固定先发送可带附加信息的提交项，再发送中止编号。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(commit, payload);
    encode(abort, payload);
  }
  // 接收方还要检查来源仍在等待集合且已进入恢复阶段，过期应答直接忽略。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 回放时提交项触发提交日志，完成回调再向领导者发送 OP_COMMITTED。
    decode(commit, p);
    // 回放时按原操作回滚链接、重命名或目录移除，回滚日志未完成会阻止进入子树阶段。
    decode(abort, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
