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

#ifndef CEPH_MDS_EFRAGMENT_H
#define CEPH_MDS_EFRAGMENT_H

#include "../LogEvent.h"
#include "EMetaBlob.h"

// 每个原分片保留一份分片前的目录元数据，恢复时按原顺序取回。
struct dirfrag_rollback {
  // 保留原版本和统计量，回滚后据此判断哪些统计仍需向上汇总。
  CDir::fnode_const_ptr fnode;
  // 准备阶段由调用者填入调整分片前的快照。
  dirfrag_rollback() { }
  // 将单个原分片的快照追加到回滚字节流。
  void encode(bufferlist& bl) const;
  // 恢复时从当前游标读出下一份目录快照。
  void decode(bufferlist::const_iterator& bl);
};
WRITE_CLASS_ENCODER(dirfrag_rollback)

// 按目录和基准分片串起一次拆分或合并的准备、决议与清理。
class EFragment : public LogEvent {
public:
  // 携带调整后的目录状态，重放先调整已有缓存再应用这部分内容。
  EMetaBlob metablob;
  // 阶段码决定重放动作，零只是待解码初值。
  __u8 op{0};
  // 同一目录的所有参与分片共享这个 inode 号。
  inodeno_t ino;
  // 拆分时指向原叶子，合并时指向结果分片。
  frag_t basefrag;
  // 有符号的分片位数变化，旧格式回滚通过取反恢复布局。
  __s32 bits{0};         // positive for split (from basefrag), negative for merge (to basefrag)
  // 保存原叶子列表，合并前各叶子的深度可以不同。
  frag_vec_t orig_frags;
  // 准备时按原叶子顺序编码，供恢复期间逐个还原 fnode。
  bufferlist rollback;

  // 事件工厂先创建空记录，再读取实际阶段。
  EFragment() : LogEvent(EVENT_FRAGMENT) { }
  // 各阶段复用同一个基准分片键和带符号位数。
  EFragment(MDLog *mdlog, int o, dirfrag_t df, int b) :
    LogEvent(EVENT_FRAGMENT),
    op(o), ino(df.ino), basefrag(df.frag), bits(b) { }

  void print(std::ostream& out) const override {
    out << "EFragment " << op_name(op) << " " << ino << " " << basefrag << " by " << bits << " " << metablob;
  }

  // 阶段值随日志持久化，决定是否还需要恢复旧布局或清理对象。
  enum {
    // 登记未完成操作并保存撤销资料，再重排已缓存的分片。
    OP_PREPARE = 1,
    // 确认新布局，有旧分片待删时仍保留原段的等待项。
    OP_COMMIT = 2,
    // 恢复原叶子，把被替换的新分片转为待清理对象。
    OP_ROLLBACK = 3,
    // 清理结束后才可移除剩余的分片依赖并唤醒等待者。
    OP_FINISH = 4 // finish deleting orphan dirfrags
  };
  // 未知阶段在展示时有占位名，重放遇到未知阶段仍会中止。
  static std::string_view op_name(int o) {
    switch (o) {
    case OP_PREPARE: return "prepare";
    case OP_COMMIT: return "commit";
    case OP_ROLLBACK: return "rollback";
    case OP_FINISH: return "finish";
    default: return "???";
    }
  }

  // 准备记录携带原快照，回滚记录只需列出要恢复的叶子。
  void add_orig_frag(frag_t df, dirfrag_rollback *drb=NULL) {
    using ceph::encode;
    // 先固定分片顺序，恢复端按此顺序消费连续的回滚数据。
    orig_frags.push_back(df);
    // 未提供快照时只追加标识，不在流中写占位数据。
    if (drb)
      // 立即编码调用者的临时快照，无需保留其指针。
      encode(*drb, rollback);
  }

  // 让提交路径能标记本次目录布局变更涉及的 inode。
  EMetaBlob *get_metablob() override { return &metablob; }

  // 一并持久化阶段、分片键、目录变更和撤销资料。
  void encode(bufferlist &bl, uint64_t features) const override;
  // 按版本读出原分片和回滚数据，旧记录可能没有原叶子列表。
  void decode(bufferlist::const_iterator &bl) override;
  void dump(Formatter *f) const override;
  static std::list<EFragment> generate_test_instances();
  // 按阶段更新未决分片索引，再重放元数据块补齐缓存。
  void replay(MDSRank *mds) override;
};
WRITE_CLASS_ENCODER_FEATURES(EFragment)

#endif
