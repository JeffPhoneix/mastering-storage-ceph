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

#ifndef CEPH_MPOOLOPREPLY_H
#define CEPH_MPOOLOPREPLY_H

#include "common/errno.h"

// 监视器回传池操作结果，Objecter 还要检查本地 OSDMap 是否达到应答要求。
class MPoolOpReply : public PaxosServiceMessage {
public:
  // 从请求复制集群标识，事务匹配使用消息头中的编号。
  uuid_d fsid;
  // 线上保存三十二位返回值，Objecter 转回有符号整数后将负值解释为错误。
  __u32 replyCode = 0;
  // 本地 OSDMap 落后时，Objecter 将回调交给等图路径，服务前缀另记监视器已提交版本。
  epoch_t epoch = 0;
  // 承载操作附带的返回数据，Objecter 匹配请求后将缓冲移给完成路径。
  ceph::buffer::list response_data;

  // 解码前建立空应答，附加缓冲初始为空。
  MPoolOpReply() : PaxosServiceMessage{CEPH_MSG_POOLOP_REPLY, 0}
  {}
  // 无附加数据时分别记录操作结果、可见性所需版本和已提交版本。
  MPoolOpReply( uuid_d& f, ceph_tid_t t, int rc, int e, version_t v) :
    PaxosServiceMessage{CEPH_MSG_POOLOP_REPLY, v},
    fsid(f),
    replyCode(rc),
    epoch(e) {
    // 沿用请求事务号，迟到应答若已无对应操作就被忽略。
    set_tid(t);
  }
  // 允许监视器在构造应答时一并交出返回缓冲。
  MPoolOpReply(uuid_d& f, ceph_tid_t t, int rc, int e, version_t v,
	       ceph::buffer::list *blp) :
    PaxosServiceMessage{CEPH_MSG_POOLOP_REPLY, v},
    fsid(f),
    replyCode(rc),
    epoch(e) {
    // Objecter 升级读写锁时会短暂放锁，随后必须按此事务号复查请求是否已被取消。
    set_tid(t);
    // 指针非空时接管其内容，调用方仍拥有缓冲列表对象本身。
    if (blp)
      response_data = std::move(*blp);
  }

  std::string_view get_type_name() const override { return "poolopreply"; }

  void print(std::ostream& out) const override {
    out << "pool_op_reply(tid " << get_tid()
	<< " " << cpp_strerror(-replyCode)
	<< " v" << version << ")";
  }

  // 固定结果字段之后用存在标志区分是否还要读取缓冲列表。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 写入监视器已提交的服务版本，供客户端更新已见版本。
    paxos_encode();
    // 集群、操作返回值和等待目标版本始终随应答发送。
    encode(fsid, payload);
    encode(replyCode, payload);
    encode(epoch, payload);
    // 仅非空缓冲写入真标志并紧跟数据。
    if (response_data.length()) {
      encode(true, payload);
      encode(response_data, payload);
    } else
      // 无内容时只写假标志，接收方不再读取长度。
      encode(false, payload);
  }
  // 从公共服务前缀开始恢复结果及可选返回数据。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复服务进度，再读取该操作自身要求的图版本和结果。
    paxos_decode(p);
    decode(fsid, p);
    decode(replyCode, p);
    decode(epoch, p);
    // 存在标志决定后面是否还有一个编码的缓冲列表。
    bool has_response_data;
    decode(has_response_data, p);
    // 标志为假时保留新消息的空缓冲。
    if (has_response_data) {
      decode(response_data, p);
    }
  }
private:
  // 消息工厂可以直接构造带可选返回数据的应答。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
