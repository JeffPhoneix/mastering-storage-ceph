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

#ifndef CEPH_MEXPORTDIRNOTIFY_H
#define CEPH_MEXPORTDIRNOTIFY_H

#include "messages/MMDSOp.h"

// 迁移两端用同一种通知告知旁观副本，指定子树的权威归属应从哪一对 MDS 变到哪一对。
class MExportDirNotify final : public MMDSOp {
private:
  // 通知的当前格式与最低兼容格式均为第 1 版。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 以根目录的 inode 号和分片号定位本次调整的起点。
  dirfrag_t base;
  // 发送方需要等待旁观者回信时置真，部分回滚通知无需回信。
  bool ack;
  // 预警将第二项从 CDIR_AUTH_UNKNOWN 改为导入方，最终通知再将它恢复为 CDIR_AUTH_UNKNOWN。
  std::pair<__s32,__s32> old_auth, new_auth;
  // 边界分片以下的嵌套子树保留自己的权威归属。
  std::list<dirfrag_t> bounds;  // bounds; these dirs are _not_ included (tho the dirfragdes are)

 public:
  // 旁观者用根分片查本地缓存，查不到也可能回信。
  dirfrag_t get_dirfrag() const { return base; }
  // 仅当本地权威仍与旧值相符时才应用这次变更。
  std::pair<__s32,__s32> get_old_auth() const { return old_auth; }
  // 返回待设置的权威对，回信也照抄这对值。
  std::pair<__s32,__s32> get_new_auth() const { return new_auth; }
  // 通过接收端运行状态检查后，是否回信独立于本地是否修改了子树。
  bool wants_ack() const { return ack; }
  // 接收端把这些分片标识映射成本地已有的边界目录。
  const std::list<dirfrag_t>& get_bounds() const { return bounds; }
  // 发送端可逐个填入本次导出的子树边界。
  std::list<dirfrag_t>& get_bounds() { return bounds; }

protected:
  // 解码工厂先确定通知类型，具体变更由载荷给出。
  MExportDirNotify() :
    MMDSOp{MSG_MDS_EXPORTDIRNOTIFY, HEAD_VERSION, COMPAT_VERSION} {}
  // 用同一迁移事务号串起预警、最终通知或撤销通知。
  MExportDirNotify(dirfrag_t i, uint64_t tid, bool a, std::pair<__s32,__s32> oa,
		   std::pair<__s32,__s32> na) :
    MMDSOp{MSG_MDS_EXPORTDIRNOTIFY, HEAD_VERSION, COMPAT_VERSION},
    base(i), ack(a), old_auth(oa), new_auth(na) {
    // 事务号放入消息头，旁观者构造回信时原样带回。
    set_tid(tid);
  }
  ~MExportDirNotify() final {}

public:
  std::string_view get_type_name() const override { return "ExNot"; }
  void print(std::ostream& o) const override {
    o << "export_notify(" << base;
    o << " " << old_auth << " -> " << new_auth;
    if (ack) 
      o << " ack)";
    else
      o << " no ack)";
  }
  
  // 调用方已有有序列表时直接替换整份边界。
  void copy_bounds(std::list<dirfrag_t>& ex) {
    this->bounds = ex;
  }
  // 集合重载按集合顺序追加，已有边界不会被清空。
  void copy_bounds(std::set<dirfrag_t>& ex) {
    // 每轮复制一个分片标识，列表本身不去重。
    for (auto i = ex.begin(); i != ex.end(); ++i)
      bounds.push_back(*i);
  }

  // 按固定布局写入权威变更条件和作用范围。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先标识子树和回信要求，两者在目录缺失时仍可用于应答。
    encode(base, payload);
    encode(ack, payload);
    // 旧值用来核对，随后才是目标值。
    encode(old_auth, payload);
    encode(new_auth, payload);
    // 最后给出本次权威调整应止步的位置。
    encode(bounds, payload);
  }
  // 消息层已装入消息头和载荷，此处只还原通知内容。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先取根分片及回信标志，再读两对权威值。
    decode(base, p);
    decode(ack, p);
    decode(old_auth, p);
    decode(new_auth, p);
    // 边界读完后才具备调整有界子树所需的全部信息。
    decode(bounds, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
