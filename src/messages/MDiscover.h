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


#ifndef CEPH_MDISCOVER_H
#define CEPH_MDISCOVER_H

#include "common/filepath.h"
#include "messages/MMDSOp.h"

#include <string>


// MDS 从已知 inode 出发向对端请求路径副本，允许只返回当前能取得的前缀。
class MDiscover final : public MMDSOp {
private:
  // 第 1 版同时传递路径起点、快照和遍历约束。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 已知起点的 inode 号，查询基础 inode 时也用它指明目标。
  inodeno_t       base_ino;          // 1 -> root
  // 路径为空时指定要打开的分片，有路径时服务端按下一段名称选择分片。
  frag_t          base_dir_frag;

  // 限定查询所见的快照版本，CEPH_NOSNAP 表示当前视图。
  snapid_t        snapid;
  // 保存从起点继续查找的路径，空路径可单独请求起始分片。
  filepath        want;   // ... [/]need/this/stuff

  // 为真时要求带回起始目录分片，已有该分片的请求方可省略它。
  bool want_base_dir = true;
  // 调用方声明路径已锁定，服务端仍要检查独占锁下是否存在未提交的投影。
  bool path_locked = false;

 public:
  // 用于查找遍历起点，并由应答带回以关联本地缓存。
  inodeno_t get_base_ino() const { return base_ino; }
  // 供空路径查询定位分片，分片已拆分时服务端会重新选择叶分片。
  frag_t    get_base_dir_frag() const { return base_dir_frag; }
  // 目录项查找与等待者匹配都要沿用这次请求的快照。
  snapid_t  get_snapid() const { return snapid; }

  // 服务端从路径深度决定逐段遍历还是仅处理起点。
  const filepath& get_want() const { return want; }
  // 按从零开始的深度借用名称，调用方需先确认该段存在。
  std::string_view get_dentry(int n) const { return want[n]; }

  // 决定首组副本是否需要编码目录分片本身。
  bool wants_base_dir() const { return want_base_dir; }
  // 路径已锁定且目录项没有投影时，允许继续经过被独占锁定的目录项。
  bool is_path_locked() const { return path_locked; }
  
  // 允许在发出查询前修正起始分片，保留原 inode 与路径。
  void set_base_dir_frag(frag_t f) { base_dir_frag = f; }

protected:
  // 创建用于接收的发现请求，随后由载荷填充具体查询条件。
  MDiscover() : MMDSOp(MSG_MDS_DISCOVER, HEAD_VERSION, COMPAT_VERSION) { }
  // 复制路径和遍历条件，MDCache 发送前另将发现记录的事务号写入消息头。
  MDiscover(inodeno_t base_ino_,
	    frag_t base_frag_,
	    snapid_t s,
            filepath& want_path_,
            bool want_base_dir_ = true,
	    bool path_locked_ = false) :
    MMDSOp{MSG_MDS_DISCOVER},
    base_ino(base_ino_),
    base_dir_frag(base_frag_),
    snapid(s),
    want(want_path_),
    want_base_dir(want_base_dir_),
    path_locked(path_locked_) { }
  // 等待解冻或读取目录的回调放开消息引用后，路径副本才可随消息释放。
  ~MDiscover() final {}

public:
  std::string_view get_type_name() const override { return "Dis"; }
  void print(std::ostream &out) const override {
    out << "discover(" << header.tid << " " << base_ino << "." << base_dir_frag
	<< " " << want << ")";
  }

  // 先恢复起点及快照，再取路径和控制首组返回内容的条件。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(base_ino, p);
    decode(base_dir_frag, p);
    decode(snapid, p);
    decode(want, p);
    // 两个标志分别约束返回范围和锁等待，不可交换。
    decode(want_base_dir, p);
    decode(path_locked, p);
  }
  // 按接收端遍历所需的顺序写入查询参数，事务号随消息头传递。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(base_ino, payload);
    encode(base_dir_frag, payload);
    encode(snapid, payload);
    encode(want, payload);
    // 保留请求方是否已有起始目录以及是否锁定路径的区别。
    encode(want_base_dir, payload);
    encode(path_locked, payload);
  }
private:
  // 经典和 Crimson 工厂都可通过受保护的构造函数建立发现请求。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
