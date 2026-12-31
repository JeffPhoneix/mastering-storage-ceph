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


#ifndef CEPH_MDIRUPDATE_H
#define CEPH_MDIRUPDATE_H

#include "messages/MMDSOp.h"

// 向其他 MDS 传播目录复制策略，缺失分片时可借此触发受次数限制的路径发现。
class MDirUpdate final : public MMDSOp {
public:
  // 返回载荷记录的更新发起者。
  mds_rank_t get_source_mds() const { return from_mds; }
  // 以目标分片键检查本地目录缓存是否命中。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  // 提供目录复制模式，接收端仅在未尝试发现时直接应用。
  int get_dir_rep() const { return dir_rep; }
  // 借用指定复制节点的集合，用于替换本地旧名单。
  const std::set<int32_t>& get_dir_rep_by() const { return dir_rep_by; }
  // 只有剩余尝试次数大于零，缓存未命中时才继续沿路径发现。
  bool should_discover() const { return discover > tried_discover; }
  // 返回发起者提供的路径，接收端复制后用于路径遍历。
  const filepath& get_path() const { return path; }

  // 一旦尝试过发现，重入处理时就不再用这条旧更新覆盖目录策略。
  bool has_tried_discover() const { return tried_discover > 0; }
  // 遍历前先记一次尝试，异步回调重新分发同一消息时仍能看到次数。
  void inc_tried_discover() const { ++tried_discover; }

  std::string_view get_type_name() const override { return "dir_update"; }
  void print(std::ostream& out) const override {
    out << "dir_update(" << get_dirfrag() << ")";
  }

  // 解出发送端指定的总预算，本地已尝试次数不从网络恢复。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(from_mds, p);
    decode(dirfrag, p);
    // 复制模式与发现次数相邻，前者控制副本策略，后者只控制缺失时的查找。
    decode(dir_rep, p);
    decode(discover, p);
    decode(dir_rep_by, p);
    decode(path, p);
  }

  // 把目录身份、复制策略和补查路径一并发送，省去另行查询路径。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(from_mds, payload);
    encode(dirfrag, payload);
    encode(dir_rep, payload);
    // 传输的是允许尝试的总次数，后面才是复制名单和路径。
    encode(discover, payload);
    encode(dir_rep_by, payload);
    encode(path, payload);
  }

protected:
  // 异步重试放开最后一个引用后，消息持有的路径与名单一起释放。
  ~MDirUpdate() final {}
  // 接收时先按版本构造，字段默认值会由载荷覆盖。
  MDirUpdate() : MMDSOp(MSG_MDS_DIRUPDATE, HEAD_VERSION, COMPAT_VERSION) {}
  // 发送方复制目录当前的复制策略和路径，广播时可开启主动发现。
  MDirUpdate(mds_rank_t f,
	     dirfrag_t dirfrag,
             int dir_rep,
             const std::set<int32_t>& dir_rep_by,
             filepath& path,
             bool discover = false) :
    MMDSOp(MSG_MDS_DIRUPDATE, HEAD_VERSION, COMPAT_VERSION), from_mds(f), dirfrag(dirfrag),
    dir_rep(dir_rep), dir_rep_by(dir_rep_by), path(path) {
    // 开启发现允许尝试五次，关闭时只更新本地已有的分片。
    this->discover = discover ? 5 : 0;
  }
  // 复制业务字段时连同本地重试进度一起保留，避免重新获得整份预算。
  MDirUpdate(const MDirUpdate& m)
  : MMDSOp{MSG_MDS_DIRUPDATE},
    from_mds(m.from_mds),
    dirfrag(m.dirfrag),
    dir_rep(m.dir_rep),
    discover(m.discover),
    dir_rep_by(m.dir_rep_by),
    path(m.path),
    tried_discover(m.tried_discover)
  {}

  // 记录发起更新的 MDS 编号，未填充时为无效编号。
  mds_rank_t from_mds = -1;
  // 即使路径已变化，打开远端分片前仍需核对目标 inode。
  dirfrag_t dirfrag;
  // 保存 CDir 的复制模式，发送构造会用目录的实际模式替换初值。
  int32_t dir_rep = 5;
  // 发现预算按尝试次数计，发送构造可显式置零。
  int32_t discover = 5;
  // 列表复制模式下列出参与复制的 MDS 编号。
  std::set<int32_t> dir_rep_by;
  // 缓存未命中时用于重新定位目标目录。
  filepath path;
  // 仅本地维护，允许通过只读消息引用记录已发起的路径遍历次数。
  mutable int tried_discover = 0; // XXX HACK

private:
  // 第 1 版只传发现预算，已用次数始终属于接收端。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;
  // 为两套工厂开放受保护的目录更新构造函数。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
