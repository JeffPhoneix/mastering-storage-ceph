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


#ifndef CEPH_MDISCOVERREPLY_H
#define CEPH_MDISCOVERREPLY_H

#include "common/filepath.h"
#include "messages/MMDSOp.h"

#include <string>



/**
 * MDiscoverReply - return new replicas (of inodes, dirs, dentries)
 *
 * we group returned items by (dir, dentry, inode).  each
 * item in each set shares an index (it's "depth").
 *
 * we can start and end with any type.
 *   no_base_dir    = true if the first group has an inode but no dir
 *   no_base_dentry = true if the first group has an inode but no dentry
 * they are false if there is no returned data, ie the first group is empty.
 *
 * we also return errors:
 *   error_flag_dn(std::string) - the specified dentry dne
 *   error_flag_dir        - the last item wasn't a dir, so we couldn't continue.
 *
 * and sometimes,
 *   dir_auth_hint         - where we think the dir auth is
 *
 * depth() gives us the number of depth units/indices for which we have 
 * information.  this INCLUDES those for which we have errors but no data.
 *
 * see MDCache::handle_discover, handle_discover_reply.
 *
 *
 * so basically, we get
 *
 *   dir den ino   i
 *            x    0
 *    x   x   x    1
 * or
 *        x   x    0
 *    x   x   x    1
 * or
 *    x   x   x    0
 *    x   x   x    1
 * ...and trail off however we want.    
 * 
 * 
 */

// 返回可用的副本路径、错误或权威端提示，MDCache 据此唤醒等待者或重新发起发现。
class MDiscoverReply final : public MMDSOp {
private:
  // 当前版本和最低兼容版本均为 2，解码时按统一布局读取。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 2;

  // info about original request
  // 用于衔接请求方已有的起始 inode，轨迹也可能直接携带该 inode。
  inodeno_t base_ino;
  // 记录起始分片，首组省略目录时可改为服务端实际选中的分片。
  frag_t base_dir_frag;  
  // 保留请求方是否等待起始分片，以便分片变化时唤醒原等待者。
  bool wanted_base_dir = false;
  // 重新发现未完成的路径时沿用原来的锁定条件。
  bool path_locked = false;
  // 与目录项名称一起限定要唤醒的快照等待者。
  snapid_t wanted_snapid;

  // and the response
  // 标记目录项查找失败，例如目标正在清理且尚无可返回的前缀。
  bool flag_error_dn = false;
  // 表示当前目录无法继续遍历，既可能遇到非目录，也可能需要重查分片。
  bool flag_error_dir = false;
  // 记录失败或需要重新定位的名称，仅有名称并不代表查找失败。
  std::string error_dentry;   // dentry that was not found (to trigger waiters on asker)
  // 单独标识主动发送的结果，构造应答时默认关闭。
  bool unsolicited = false;

  // 提示可继续查询的权威 MDS，构造业务应答时用 CDIR_AUTH_UNKNOWN 表示未知。
  mds_rank_t dir_auth_hint = 0;

 public:
  // 首个副本记录的类型，只有轨迹非空时才需要据此解码。
  __u8 starts_with = 0;
  // 连续存放已编码的副本，遇到远程链接或空链接可在目录项处结束。
  ceph::buffer::list trace;

  // 首项可为目录、目录项或基础 inode，后续按遍历顺序恢复。
  enum { DIR, DENTRY, INODE };

  // accessors
  // 接收方先按起点查本地 inode，再衔接返回的副本。
  inodeno_t get_base_ino() const { return base_ino; }
  // 省略首个目录记录时，用此分片定位目录项的父目录。
  frag_t get_base_dir_frag() const { return base_dir_frag; }
  // 用于判断权威端变化时是否还需重发分片查询。
  bool get_wanted_base_dir() const { return wanted_base_dir; }
  // 重试目录项发现时传回原有路径锁条件。
  bool is_path_locked() const { return path_locked; }
  // 避免对同名但不同快照的等待者交付结果。
  snapid_t get_wanted_snapid() const { return wanted_snapid; }

  // 接收方可据此收集目录项错误等待者，以 -ENOENT 完成。
  bool is_flag_error_dn() const { return flag_error_dn; }
  // 接收方还要检查当前 inode 是否为目录，才能区分失败与重新发现。
  bool is_flag_error_dir() const { return flag_error_dir; }
  // 借用待处理名称，用于重选分片和查找等待队列。
  const std::string& get_error_dentry() const { return error_dentry; }

  // 返回轨迹首项类型，零对应目录记录。
  int get_starts_with() const { return starts_with; }

  // 给出候选权威端，接收方会排除指向自己的提示。
  mds_rank_t get_dir_auth_hint() const { return dir_auth_hint; }

  // 查询结果是否被显式标记为主动发送。
  bool is_unsolicited() const { return unsolicited; }
  // 只改变主动发送标志，不会改写头部事务号。
  void mark_unsolicited() { unsolicited = true; }

  // 首项直接返回目录项时，把实际父分片告知请求方。
  void set_base_dir_frag(frag_t df) { base_dir_frag = df; }

protected:
  // 接收对象依赖解码填入提示值和首项类型。
  MDiscoverReply() : MMDSOp{MSG_MDS_DISCOVERREPLY, HEAD_VERSION, COMPAT_VERSION} { }
  // 从原请求复制起点、快照及锁定条件，初始没有错误或重定向提示。
  MDiscoverReply(const MDiscover &dis) :
    MMDSOp{MSG_MDS_DISCOVERREPLY, HEAD_VERSION, COMPAT_VERSION},
    base_ino(dis.get_base_ino()),
    base_dir_frag(dis.get_base_dir_frag()),
    wanted_base_dir(dis.wants_base_dir()),
    path_locked(dis.is_path_locked()),
    wanted_snapid(dis.get_snapid()),
    flag_error_dn(false),
    flag_error_dir(false),
    unsolicited(false),
    // 未知提示和空轨迹使新应答可进入等待重试分支。
    dir_auth_hint(CDIR_AUTH_UNKNOWN),
    starts_with(DIR)
  {
    // 请求方按非零事务号移除对应的在途发现记录。
    header.tid = dis.get_tid();
  }
  // 仅给出目录分片时使用当前视图，不继承任何请求的锁定条件。
  MDiscoverReply(dirfrag_t df) :
    MMDSOp{MSG_MDS_DISCOVERREPLY, HEAD_VERSION, COMPAT_VERSION},
    base_ino(df.ino),
    base_dir_frag(df.frag),
    wanted_base_dir(false),
    path_locked(false),
    wanted_snapid(CEPH_NOSNAP),
    flag_error_dn(false),
    flag_error_dir(false),
    unsolicited(false),
    dir_auth_hint(CDIR_AUTH_UNKNOWN),
    starts_with(DIR)
  {
    // 零事务号不匹配在途发现记录，主动发送标志仍须单独设置。
    header.tid = 0;
  }
  // 所持轨迹与错误名称随最后一个消息引用释放。
  ~MDiscoverReply() final {}

public:
  std::string_view get_type_name() const override { return "discover_reply"; }
  void print(std::ostream& out) const override {
    out << "discover_reply(" << header.tid << " " << base_ino << ")";
  }

  // builders
  // 判断是否还没有可回送的结果，已有前缀时可先回复而不等待整条路径。
  bool is_empty() const {
    // 即使轨迹为空，任一错误标志或有效权威端提示也足以构成应答。
    return trace.length() == 0 &&
      !flag_error_dn &&
      !flag_error_dir &&
      dir_auth_hint == CDIR_AUTH_UNKNOWN;
  }

  //  void set_flag_forward() { flag_forward = true; }
  // 同时标明目录项失败并复制名称，让对端找到对应等待者。
  void set_flag_error_dn(std::string_view dn) { 
    flag_error_dn = true;
    error_dentry = dn;
  }
  // 标记遍历在目录层中断，已编码的前缀仍然有效。
  void set_flag_error_dir() {
    flag_error_dir = true;
  }
  // 仅给出下一次查询的候选节点，是否重发取决于本地是否还有等待者。
  void set_dir_auth_hint(int a) {
    dir_auth_hint = a;
  }
  // 只记录需要重查的名称，配合权威端提示时不会置目录项错误位。
  void set_error_dentry(std::string_view dn) {
    error_dentry = dn;
  }


  // ...
  // 先恢复原查询上下文，后面再读结果标志和副本轨迹。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(base_ino, p);
    decode(base_dir_frag, p);
    decode(wanted_base_dir, p);
    decode(path_locked, p);
    decode(wanted_snapid, p);
    // 错误位与名称分别解码，名称也可能只用于重定向。
    decode(flag_error_dn, p);
    decode(flag_error_dir, p);
    decode(error_dentry, p);
    decode(dir_auth_hint, p);
    decode(unsolicited, p);

    // 先取首项类型，轨迹内部的副本交由 MDCache 依次恢复。
    decode(starts_with, p);
    decode(trace, p);
  }
  // 回送原查询条件，使接收端能对照现有缓存处理部分结果。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(base_ino, payload);
    encode(base_dir_frag, payload);
    encode(wanted_base_dir, payload);
    encode(path_locked, payload);
    encode(wanted_snapid, payload);
    // 分别发送失败类型、关联名称和权威端线索，允许无轨迹回复。
    encode(flag_error_dn, payload);
    encode(flag_error_dir, payload);
    encode(error_dentry, payload);
    encode(dir_auth_hint, payload);
    encode(unsolicited, payload);

    // 首项标签紧挨轨迹，解码端据此确定从哪一类副本开始。
    encode(starts_with, payload);
    encode(trace, payload);
  }
private:
  // 两套消息工厂均可用原请求或目录分片创建应答。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
