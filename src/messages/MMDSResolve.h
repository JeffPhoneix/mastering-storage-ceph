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

#ifndef CEPH_MMDSRESOLVE_H
#define CEPH_MMDSRESOLVE_H

#include "include/types.h"
#include "mds/Capability.h"
#include "messages/MMDSOp.h"

// 恢复时先按领导者核对未决协作请求，再交换子树归属和表事务，两阶段共用此消息。
class MMDSResolve final : public MMDSOp {
  // 第一版外层负载依次包含两类子树、协作请求和表客户端记录。
  static constexpr int HEAD_VERSION = 1;
  // 接收方须理解第一版恢复集合布局。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 键为发送方主张的子树根，值为从该范围排除的下级子树根。
  std::map<dirfrag_t, std::vector<dirfrag_t>> subtrees;
  // 导入是否成功尚未确定的根及其边界，接收方按来源暂存以待裁决。
  std::map<dirfrag_t, std::vector<dirfrag_t>> ambiguous_imports;

  // 重命名的导出方在恢复时重报客户端能力，使领导者能为重新加入准备导入记录。
  class peer_inode_cap {
  public:
    // 领导者用此编号把能力导出关联到本地已有的 inode。
    inodeno_t ino;
    // 每个客户端各有一份导出状态，导入时分配新能力编号并沿用迁移序号。
    std::map<client_t,Capability::Export> cap_exports;
    // 接收端先构造空记录，再从请求内嵌的缓冲区展开。
    peer_inode_cap() {}
    // 发送方把目标 inode 和当时导出的客户端能力作为同一份记录保存。
    peer_inode_cap(inodeno_t a, std::map<client_t, Capability::Export> b) : ino(a), cap_exports(b) {}
    // 将能力记录独立封装，使无需转移能力的请求可以省去整段内容。
    void encode(ceph::buffer::list &bl) const 
    {
      ENCODE_START(1, 1, bl);
      // 先写能力所属的 inode，再按客户端写出导出状态。
      encode(ino, bl);
      encode(cap_exports, bl);
      ENCODE_FINISH(bl);
    }
    // 仅当领导者发现请求附带能力字节时才展开此结构。
    void decode(ceph::buffer::list::const_iterator &blp)
    {
      DECODE_START(1, blp);
      // 按编码顺序还原目标和导出表，实际能力交接留到重新加入阶段。
      decode(ino, blp);
      decode(cap_exports, blp);
      DECODE_FINISH(blp);
    }
  };
  WRITE_CLASS_ENCODER(peer_inode_cap)

  // 每个协作请求单独报告是否已经提交中，以及是否有待交接的能力。
  struct peer_request {
    // 非空时保存编码后的 peer_inode_cap，普通未决请求无需提供。
    ceph::buffer::list inode_caps;
    // 已在提交的参与方仍需回报 OP_COMMITTED，但领导者不再重复下达提交决定。
    bool committing;
    // 默认按尚未开始提交处理，附带能力的重载也沿用该初值。
    peer_request() : committing(false) {}
    // 在独立版本段内同时保存可选能力和提交进度。
    void encode(ceph::buffer::list &bl) const {
      ENCODE_START(1, 1, bl);
      // 空缓冲区也要编码，以便紧随其后的布尔值可定位。
      encode(inode_caps, bl);
      encode(committing, bl);
      ENCODE_FINISH(bl);
    }
    // 恢复请求状态时暂不解析内部能力数据。
    void decode(ceph::buffer::list::const_iterator &blp) {
      DECODE_START(1, blp);
      // 先保留能力字节，再恢复是否已进入提交流程。
      decode(inode_caps, blp);
      decode(committing, blp);
      DECODE_FINISH(blp);
    }
  };

  // 按元数据请求号对照领导者的 uncommitted_leaders，有此类条目时先走请求裁决分支。
  std::map<metareqid_t, peer_request> peer_requests;

  // table client information
  // 随子树消息同步一张表中已记日志而仍待提交确认的事务。
  struct table_client {
    // 表编号决定接收方从 MDSRank 获取哪个表客户端。
    __u8 type;
    // 按事务号去重，接收端逐个调用对应客户端的 notify_commit。
    std::set<version_t> pending_commits;

    // 解码前以零初始化表号，事务集合初始为空。
    table_client() : type(0) {}
    // 复制本轮待提交集合，避免后续表状态变化影响在途消息。
    table_client(int _type, const std::set<version_t>& commits)
      : type(_type), pending_commits(commits) {}

    // 表记录直接写编号与事务集合，不额外套入能力记录的版本段。
    void encode(ceph::buffer::list& bl) const {
      using ceph::encode;
      encode(type, bl);
      encode(pending_commits, bl);
    }
    // 先确定事务所属表，再恢复该表的待提交编号。
    void decode(ceph::buffer::list::const_iterator& bl) {
      using ceph::decode;
      decode(type, bl);
      decode(pending_commits, bl);
    }
  };

  // 可按表附加多组记录，当前子树恢复路径传递快照表事务。
  std::list<table_client> table_clients;

protected:
  // 先创建空消息，发送方按目标 rank 分别累积恢复信息。
  MMDSResolve() : MMDSOp{MSG_MDS_RESOLVE, HEAD_VERSION, COMPAT_VERSION}
 {}
  // 消息释放时清理自有集合，已转存的恢复状态由 MDCache 继续维护。
  ~MMDSResolve() final {}

public:
  std::string_view get_type_name() const override { return "mds_resolve"; }

  void print(std::ostream& out) const override {
    out << "mds_resolve(" << subtrees.size()
	<< "+" << ambiguous_imports.size()
	<< " subtrees +" << peer_requests.size() << " peer requests)";
  }
  
  // 为子树根建立无边界记录，重复调用会清掉已有边界。
  void add_subtree(dirfrag_t im) {
    subtrees[im].clear();
  }
  // 将一个排除范围追加到指定子树，根不存在时会先建立空列表。
  void add_subtree_bound(dirfrag_t im, dirfrag_t ex) {
    subtrees[im].push_back(ex);
  }

  // 以本轮边界集合覆盖该根此前的未决导入描述。
  void add_ambiguous_import(dirfrag_t im, const std::vector<dirfrag_t>& m) {
    ambiguous_imports[im] = m;
  }

  // 从回放记录或活跃请求填入提交进度，保留同一请求已有的能力数据。
  void add_peer_request(metareqid_t reqid, bool committing) {
    peer_requests[reqid].committing = committing;
  }

  // 将重命名导出缓冲区移入请求，调用方不再依赖原缓冲区内容。
  void add_peer_request(metareqid_t reqid, ceph::buffer::list& bl) {
    peer_requests[reqid].inode_caps = std::move(bl);
  }

  // 为当前表追加一份事务快照，不与此前的表记录合并。
  void add_table_commits(int table, const std::set<version_t>& pending_commits) {
    table_clients.push_back(table_client(table, pending_commits));
  }

  // 两阶段共用固定顺序，不涉及的集合仍写出空值。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先区分明确主张的范围和待判定的导入，再附请求与表信息。
    encode(subtrees, payload);
    encode(ambiguous_imports, payload);
    encode(peer_requests, payload);
    encode(table_clients, payload);
  }
  // 解出集合后由 handle_resolve 决定处理请求还是处理子树。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 对端裁决或本地回滚未完成时，子树消息会被保留到稍后处理。
    decode(subtrees, p);
    decode(ambiguous_imports, p);
    decode(peer_requests, p);
    decode(table_clients, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

inline std::ostream& operator<<(std::ostream& out, const MMDSResolve::peer_request&) {
    return out;
}

WRITE_CLASS_ENCODER(MMDSResolve::peer_request)
WRITE_CLASS_ENCODER(MMDSResolve::table_client)
WRITE_CLASS_ENCODER(MMDSResolve::peer_inode_cap)
#endif
