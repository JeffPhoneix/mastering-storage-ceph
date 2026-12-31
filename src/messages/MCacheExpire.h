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

#ifndef CEPH_MCACHEEXPIRE_H
#define CEPH_MCACHEEXPIRE_H

#include <string_view>
#include "mds/mdstypes.h"
#include "messages/MMDSOp.h"

// 副本 MDS 淘汰缓存后通知权威端移除对应的副本登记，迁移期间可按子树延后处理。
class MCacheExpire final : public MMDSOp {
private:
  // 保存实际淘汰缓存的 MDS 编号，延后重组消息时仍用它查副本代号。
  __s32 from;

public:
  /*
    group things by realm (auth delgation root), since that's how auth is determined.
    that makes it less work to process when exports are in progress.
  */
  // 同一权威子树的三类对象共用迁移判断，各自记录复制时取得的代号。
  struct realm {
    // 按 inode 号和快照版本定位副本，旧代号不能删除新登记。
    std::map<vinodeno_t, uint32_t> inodes;
    // 按目录分片记录副本代号，接收时还要考虑目录重新分片。
    std::map<dirfrag_t, uint32_t> dirs;
    // 先按父目录分片分组，再用名称和快照区间上界区分同名目录项。
    std::map<dirfrag_t, std::map<std::pair<std::string,snapid_t>,uint32_t> > dentries;

    // 延迟队列合并同一来源的通知，重复键保留先前收集的代号。
    void merge(const realm& o) {
      // 范围插入只补缺失的 inode 和目录分片，不覆盖已有记录。
      inodes.insert(o.inodes.begin(), o.inodes.end());
      dirs.insert(o.dirs.begin(), o.dirs.end());
      // 逐个父分片归并目录项，避免同一目录下的其他淘汰记录丢失。
      for (const auto &p : o.dentries) {
        // 首次遇到该分片时一次复制其全部目录项。
        auto em = dentries.emplace(std::piecewise_construct, std::forward_as_tuple(p.first), std::forward_as_tuple(p.second));
        // 分片已有记录时，仅插入其中尚未出现的名称与快照组合。
        if (!em.second) {
	  em.first->second.insert(p.second.begin(), p.second.end());
        }
      }
    }

    // 把一个子树内三类对象及其代号按固定顺序写入外层映射。
    void encode(ceph::buffer::list &bl) const {
      using ceph::encode;
      encode(inodes, bl);
      encode(dirs, bl);
      encode(dentries, bl);
    }
    // 沿外层传入的游标读完一个子树，后续子树从当前位置继续。
    void decode(ceph::buffer::list::const_iterator &bl) {
      using ceph::decode;
      decode(inodes, bl);
      decode(dirs, bl);
      decode(dentries, bl);
    }
  };
  // 让嵌套记录能通过通用编码接口写入容器。
  WRITE_CLASS_ENCODER(realm)

  // 以权威委派根为键，根的 inode 号为零时接收端跳过父子树迁移检查。
  std::map<dirfrag_t, realm> realms;

  // 权威端按来源核对副本代号，删除登记后再检查受影响的锁是否已收齐响应。
  int get_from() const { return from; }

protected:
  // 接收对象在解码来源前使用无效的 MDS 编号。
  MCacheExpire() : MMDSOp{MSG_MDS_CACHEEXPIRE}, from(-1) {}
  // 新建淘汰批次或延迟批次时都保留原副本所在的 MDS。
  MCacheExpire(int f) :
    MMDSOp{MSG_MDS_CACHEEXPIRE},
    from(f) { }
  // 消息引用释放时一并销毁所收集的子树映射。
  ~MCacheExpire() final {}

public:
  std::string_view get_type_name() const override { return "cache_expire";}

  // 同一批次再次记录同一版本的 inode 时，以这次提交的代号为准。
  void add_inode(dirfrag_t r, vinodeno_t vino, unsigned nonce) {
    realms[r].inodes[vino] = nonce;
  }
  // 将被淘汰的分片归入所属子树，分片本身未必是子树根。
  void add_dir(dirfrag_t r, dirfrag_t df, unsigned nonce) {
    realms[r].dirs[df] = nonce;
  }
  // 将名称视图复制为自有字符串，供缓存目录项释放后继续发送。
  void add_dentry(dirfrag_t r, dirfrag_t df, std::string_view dn, snapid_t last, unsigned nonce) {
    realms[r].dentries[df][std::pair<std::string,snapid_t>(dn,last)] = nonce;
  }

  // 迁移期间按原子树根收集暂时不能执行的整组淘汰通知。
  void add_realm(dirfrag_t df, const realm& r) {
    // 新根直接复制整组记录，原消息可在分发结束后释放。
    auto em = realms.emplace(std::piecewise_construct, std::forward_as_tuple(df), std::forward_as_tuple(r));
    // 同一根已有延迟通知时，把本次新增对象并入原批次。
    if (!em.second) {
      em.first->second.merge(r);
    }
  }

  // 先恢复来源，再读出可分别处理或延迟的子树批次。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(from, p);
    decode(realms, p);
  }

  // 每条消息只写一次来源，所有子树共享这个副本身份。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(from, payload);
    encode(realms, payload);
  }
private:
  // 允许经典和 Crimson 消息工厂调用受保护的构造函数。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

// 为类外使用嵌套子树类型的编码调用提供重载。
WRITE_CLASS_ENCODER(MCacheExpire::realm)

#endif
