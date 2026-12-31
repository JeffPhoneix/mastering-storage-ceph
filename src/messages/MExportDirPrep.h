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


#ifndef CEPH_MEXPORTDIRPREP_H
#define CEPH_MEXPORTDIRPREP_H

#include "include/types.h"
#include "messages/MMDSOp.h"

// 导出端冻结子树后先发送副本和边界信息，让导入端在接收正式导出数据前备好缓存。
class MExportDirPrep final : public MMDSOp {
private:
  // 准备消息采用第 1 版布局，接收方至少要支持该版。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 用根目录分片匹配发现阶段建立的导入记录。
  dirfrag_t dirfrag;
public:
  // 根分片的副本编码由导入端结合已发现的目录 inode 解开。
  ceph::buffer::list basedir;
  // 列出不随本次迁移转移的嵌套子树根，导入端按本地分片树展开到叶子。
  std::list<dirfrag_t> bounds;
  // 每个边界附一段路径编码，多条路径可复用前面已经引入的目录和 inode。
  std::list<ceph::buffer::list> traces;
private:
  // 记录根分片副本中除导入方以外的 MDS，导入回滚时可能需要通知它们。
  std::set<mds_rank_t> bystanders;
  // 该标志只存在于消息对象中，当前迁移器回调另用 did_assim 参数区分重入。
  bool b_did_assim = false;

public:
  // 首次处理用根分片找 inode，重入时用它找已建立的目录副本。
  dirfrag_t get_dirfrag() const { return dirfrag; }
  // 允许导入端按 inode 汇总各边界的分片集合。
  const std::list<dirfrag_t>& get_bounds() const { return bounds; }
  // 首次并入副本时将旁观者集合保存到导入状态。
  const std::set<mds_rank_t> &get_bystanders() const { return bystanders; }

  // 查询消息本地标志，无法据此判断对端是否已准备完毕。
  bool did_assim() const { return b_did_assim; }
  // 只修改当前实例，重新编码不会传递这个标志。
  void mark_assim() { b_did_assim = true; }

protected:
  // 接收对象由工厂默认构造，随后消息层装入收到的头部。
  MExportDirPrep() = default;
  // 导出端创建准备请求时沿用已冻结子树的迁移事务号。
  MExportDirPrep(dirfrag_t df, uint64_t tid) :
    MMDSOp{MSG_MDS_EXPORTDIRPREP, HEAD_VERSION, COMPAT_VERSION},
    dirfrag(df)
  {
    // 异步打开边界后可用头部事务号排除旧迁移的回调。
    set_tid(tid);
  }
  ~MExportDirPrep() final {}

public:
  std::string_view get_type_name() const override { return "ExP"; }
  void print(std::ostream& o) const override {
    o << "export_prep(" << dirfrag << ")";
  }

  // 导出端固定一个边界目录后记录它的分片标识。
  void add_bound(dirfrag_t df) {
    bounds.push_back( df );
  }
  // 保留本轮生成的路径缓冲区，供接收方按追加顺序并入副本。
  void add_trace(ceph::buffer::list& bl) {
    traces.push_back(bl);
  }
  // 按 MDS 编号去重，避免同一旁观者被重复计入集合。
  void add_bystander(mds_rank_t who) {
    bystanders.insert(who);
  }

  // 只拆出各段缓冲区，路径内容留到迁移器首次处理时解析。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先读取根标识和副本数据，后续路径以已有缓存为基础。
    decode(dirfrag, p);
    decode(basedir, p);
    // 分别恢复边界列表和路径列表，缺失的叶分片由迁移器异步打开。
    decode(bounds, p);
    decode(traces, p);
    // 最后读出旁观者，重入时沿用导入状态中保存的集合。
    decode(bystanders, p);
  }

  // 封装导入准备所需的五项数据，事务号已在消息头中。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 根分片标识和对应的副本编码占据前两项。
    encode(dirfrag, payload);
    encode(basedir, payload);
    // 保留边界及路径的构造顺序，末尾附上可供回滚使用的旁观者集合。
    encode(bounds, payload);
    encode(traces, payload);
    encode(bystanders, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
