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

#ifndef CEPH_MMDSSCRUB_H
#define CEPH_MMDSSCRUB_H

#include "messages/MMDSOp.h"

#include "include/types.h"
#include "include/frag.h"

// 跨 rank 转交元数据巡检或广播控制操作，入队确认只结束本次转交等待。
class MMDSScrub : public MMDSOp {
public:
  // 请求目录分片的权威端将指定范围内的叶分片入队。
  static constexpr int OP_QUEUEDIR	= 1;
  // 返回实际排队的分片集合，可能只覆盖原请求的一部分。
  static constexpr int OP_QUEUEDIR_ACK	= -1;
  // 将 inode 和已排队的分片记录移交给其权威端。
  static constexpr int OP_QUEUEINO	= 2;
  // 对端接手 inode 后，发送方可将其从本地等待队列移除。
  static constexpr int OP_QUEUEINO_ACK 	= -2;
  // 通知对端中止巡检并清理队列。
  static constexpr int OP_ABORT		= 3;
  // 请求暂停继续调度巡检。
  static constexpr int OP_PAUSE		= 4;
  // 允许暂停的巡检恢复调度。
  static constexpr int OP_RESUME	= 5;

  static const char *get_opname(int o) {
    switch (o) {
    case OP_QUEUEDIR: return "queue_dir";
    case OP_QUEUEDIR_ACK: return "queue_dir_ack";
    case OP_QUEUEINO: return "queue_ino";
    case OP_QUEUEINO_ACK: return "queue_ino_ack";
    case OP_ABORT: return "abort";
    case OP_PAUSE: return "pause";
    case OP_RESUME: return "resume";
    default: ceph_abort(); return nullptr;
    }
  }

  std::string_view get_type_name() const override { return "mds_scrub"; }

  void print(std::ostream& out) const override {
    out << "mds_scrub(" << get_opname(op) << " "
	<< ino << " " << frags << " " << tag;
    if (is_force()) out << " force";
    if (is_recursive()) out << " recursive";
    if (is_repair()) out << " repair";
    if (is_remote_dirfrag_dirty()) out << " dirty_remote_dirfrag";
    out << ")";
  }
  // 控制消息和入队消息都保留相同的字段布局。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写操作与目标，再写分片范围和用于关联任务的标签。
    encode(op, payload);
    encode(ino, payload);
    encode(frags, payload);
    encode(tag, payload);
    // 起始 inode 和选项跟随标签，转交到其他 rank 后仍能恢复原任务设置。
    encode(origin, payload);
    encode(flags, payload);
  }
  // 解码后由 ScrubStack 按操作区分排队、确认或状态控制。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复目标及分片，再读取与原巡检关联的标签、起点和标志。
    decode(op, p);
    decode(ino, p);
    decode(frags, p);
    decode(tag, p);
    decode(origin, p);
    decode(flags, p);
  }
  // 查找本次排队或等待确认的 inode。
  inodeno_t get_ino() const {
    return ino;
  }
  // 目录请求借此选择叶分片，目录应答用它合并实际已排队的范围。
  const fragset_t& get_frags() const {
    return frags;
  }
  // 以标签复用本地巡检头，确认时还要与在途记录的标签相符。
  const std::string& get_tag() const {
    return tag;
  }
  // 获取整次巡检的起始 inode，可与当前转交的子对象不同。
  inodeno_t get_origin() const {
    return origin;
  }
  // 选择 ScrubStack 的接收分支，控制操作无需查目标对象。
  int get_op() const {
    return op;
  }
  // 区分内部产生的标签与外部指定的标签，供反向路径校验使用。
  bool is_internal_tag() const {
    return flags & FLAG_INTERNAL_TAG;
  }
  // 强制时不因目录项自上次巡检以来未变而跳过它。
  bool is_force() const {
    return flags & FLAG_FORCE;
  }
  // 指示接收方是否继续检查下级对象。
  bool is_recursive() const {
    return flags & FLAG_RECURSIVE;
  }
  // 指示发现可修复问题时是否允许执行修复。
  bool is_repair() const {
    return flags & FLAG_REPAIR;
  }
  // 目录确认携带对端排队时观察到的脏分片信息。
  bool is_remote_dirfrag_dirty() const {
    return flags & FLAG_DIRTY_REMOTE_DIRFRAG;
  }

protected:
  // 当前布局采用第二版。
  static constexpr int HEAD_VERSION = 2;
  // 最低兼容版也是二，不能按第一版布局解释此消息。
  static constexpr int COMPAT_VERSION = 2;

  // 接收工厂在解码操作码之前建立巡检消息。
  MMDSScrub() : MMDSOp(MSG_MDS_SCRUB, HEAD_VERSION, COMPAT_VERSION) {}
  // 广播暂停、恢复或中止时只需指定操作。
  MMDSScrub(int o)
    : MMDSOp(MSG_MDS_SCRUB, HEAD_VERSION, COMPAT_VERSION), op(o) {}
  // 入队和确认共用构造入口，确认可以省略原任务选项。
  MMDSScrub(int o, inodeno_t i, fragset_t&& _frags, std::string_view _tag,
	    inodeno_t _origin=inodeno_t(), bool internal_tag=false,
	    bool force=false, bool recursive=false, bool repair=false,
	    bool remote_dirfrag_dirty=false)
    : MMDSOp(MSG_MDS_SCRUB, HEAD_VERSION, COMPAT_VERSION),
    // 接管分片集合并复制标签内容，消息无需借用调用方的字符串视图。
    op(o), ino(i), frags(std::move(_frags)), tag(_tag), origin(_origin) {
    // 保留标签来源，使远端按相同规则处理标签。
    if (internal_tag) flags |= FLAG_INTERNAL_TAG;
    // 独立传递强制检查选项，避免跨 rank 后恢复增量跳过策略。
    if (force) flags |= FLAG_FORCE;
    // 递归任务转交后仍需继续向下遍历。
    if (recursive) flags |= FLAG_RECURSIVE;
    // 只有发起方允许时才传递修复意图。
    if (repair) flags |= FLAG_REPAIR;
    // 目录应答用这一位反馈脏分片，无需再附一份分片列表。
    if (remote_dirfrag_dirty) flags |= FLAG_DIRTY_REMOTE_DIRFRAG;
  }

  // 解冻等待期间重试上下文可保留消息，最终释放由引用计数决定。
  ~MMDSScrub() override {}
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);

  // 标签来源位与标签字符串分开传递。
  static constexpr unsigned FLAG_INTERNAL_TAG	= 1<<0;
  // 强制位控制是否沿用上轮巡检的跳过条件。
  static constexpr unsigned FLAG_FORCE		= 1<<1;
  // 递归位限定巡检向下延伸的范围。
  static constexpr unsigned FLAG_RECURSIVE	= 1<<2;
  // 修复位允许接收端沿用原任务的修复策略。
  static constexpr unsigned FLAG_REPAIR		= 1<<3;
  // 脏分片位在目录移交确认中反馈给发送方。
  static constexpr unsigned FLAG_DIRTY_REMOTE_DIRFRAG	= 1<<4;

  // 有符号操作码允许同一字段表示正值请求与负值入队确认。
  int32_t op;
  // 本次移交的目标，目录操作使用目录 inode 号。
  inodeno_t ino;
  // 目录请求携带待查范围，inode 移交则携带已经排队的范围。
  fragset_t frags;
  // 多次转交使用同一标签，把不同 rank 上的工作关联到同一任务。
  std::string tag;
  // 最初发起巡检的 inode，确认消息可以使用默认值。
  inodeno_t origin;
  // 选项可组合，默认不启用任何位。
  uint32_t flags = 0;
};
#endif // CEPH_MMDSSCRUB_H
