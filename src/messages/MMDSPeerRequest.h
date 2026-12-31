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


#ifndef CEPH_MMDSPEERREQUEST_H
#define CEPH_MMDSPEERREQUEST_H

#include "mds/mdstypes.h"
#include "messages/MMDSOp.h"

// 跨 rank 的同一元数据请求可先固定权威对象、再取锁和预备变更，各阶段复用请求号与尝试轮次。
class MMDSPeerRequest final : public MMDSOp {
  // 第一版为所有操作保留统一字段顺序，具体用途由操作码区分。
  static constexpr int HEAD_VERSION = 1;
  // 对端至少需要识别第一版协作请求。
  static constexpr int COMPAT_VERSION = 1;
public:
  // 请求权威端独占指定对象上的锁。
  static constexpr int OP_XLOCK =       1;
  // 权威端取得独占锁后回传受锁保护的状态，发起方据此更新副本。
  static constexpr int OP_XLOCKACK =   -1;
  // 释放指定独占锁，权威端按需重新发放客户端能力，无需再回包。
  static constexpr int OP_UNXLOCK =     2;
  // 请求权威端固定一组缓存对象，避免取锁期间权威归属发生变化。
  static constexpr int OP_AUTHPIN =     3;
  // 同一应答码既可报告暂时阻塞，也可返回最终固定结果。
  // 对端找不到对象或已失去权威时也可能返回空列表且不带错误位，发起方仍须重新检查固定情况。
  static constexpr int OP_AUTHPINACK = -3;

  // 由目标 inode 的权威端预备增加链接计数。
  static constexpr int OP_LINKPREP =     4;
  // 预备减少链接计数，与增加链接共用应答码。
  static constexpr int OP_UNLINKPREP =   5;
  // 链接变更的预备应答尚未表示整个请求提交完成。
  static constexpr int OP_LINKPREPACK = -4;

  // 请见证方核对重命名涉及的路径和参与者并预备变更。
  static constexpr int OP_RENAMEPREP =     7;
  // 可返回额外见证方或源 inode 导出数据，发起方据此继续重命名。
  static constexpr int OP_RENAMEPREPACK = -7;

  // 请对端代持写锁，发起方记录远端持锁的 rank。
  static constexpr int OP_WRLOCK = 8;
  // 写锁应答按对象和锁类型登记，无需像独占锁那样解码状态。
  static constexpr int OP_WRLOCKACK = -8;
  // 结束远端写锁，和释放独占锁一样不等待应答。
  static constexpr int OP_UNWRLOCK = 9;

  // 请参与方预备移除目录。
  static constexpr int OP_RMDIRPREP = 10;
  // 告知发起方目录移除的预备结果及是否记过日志。
  static constexpr int OP_RMDIRPREPACK = -10;

  // 批量释放该请求持有的锁，保留请求以便后续继续协作。
  static constexpr int OP_DROPLOCKS	= 11;

  // 源目录项权威端借此确认旁观节点已收到本次通知之前的消息。
  static constexpr int OP_RENAMENOTIFY = 12;
  // 旁观节点沿原连接立即确认，无需创建新的协作请求。
  static constexpr int OP_RENAMENOTIFYACK = -12;

  // 结束参与方请求，附带中止位时走取消分支。
  static constexpr int OP_FINISH = 17;
  // 参与方报告提交完成，领导者直接按请求号和来源核销提交等待。
  static constexpr int OP_COMMITTED = -18;

  // 恢复专用的中止操作码，普通结束消息通过标志位表达中止。
  static constexpr int OP_ABORT =  20;  // used for recovery only
  //static constexpr int OP_COMMIT = 21;  // used for recovery only


  static const char *get_opname(int o) {
    switch (o) {
    case OP_XLOCK: return "xlock";
    case OP_XLOCKACK: return "xlock_ack";
    case OP_UNXLOCK: return "unxlock";
    case OP_AUTHPIN: return "authpin";
    case OP_AUTHPINACK: return "authpin_ack";

    case OP_LINKPREP: return "link_prep";
    case OP_LINKPREPACK: return "link_prep_ack";
    case OP_UNLINKPREP: return "unlink_prep";

    case OP_RENAMEPREP: return "rename_prep";
    case OP_RENAMEPREPACK: return "rename_prep_ack";

    case OP_FINISH: return "finish"; // commit
    case OP_COMMITTED: return "committed";

    case OP_WRLOCK: return "wrlock";
    case OP_WRLOCKACK: return "wrlock_ack";
    case OP_UNWRLOCK: return "unwrlock";

    case OP_RMDIRPREP: return "rmdir_prep";
    case OP_RMDIRPREPACK: return "rmdir_prep_ack";

    case OP_DROPLOCKS: return "drop_locks";

    case OP_RENAMENOTIFY: return "rename_notify";
    case OP_RENAMENOTIFYACK: return "rename_notify_ack";

    case OP_ABORT: return "abort";
      //case OP_COMMIT: return "commit";

    default: ceph_abort(); return 0;
    }
  }

 private:
  // 在各 rank 的请求表中关联同一笔元数据操作。
  metareqid_t reqid;
  // 同一请求重新尝试时用轮次隔离旧消息，新请求可结束旧轮次。
  __u32 attempt;
  // 符号决定请求或应答分发，具体数值选择阶段。
  __s16 op;
  // 允许恢复和等待路径通过只读消息引用标记中断或清除一次性通知。
  mutable __u16 flags; /* XXX HACK for mark_interrupted */

  // 当前无法固定时要求立即返回，避免排队等待解冻。
  static constexpr unsigned FLAG_NONBLOCKING	= 1<<0;
  // 反馈非阻塞固定失败，由发起方映射为 -EAGAIN。
  static constexpr unsigned FLAG_WOULDBLOCK	= 1<<1;
  // 标明参与方没有为预备变更写日志，影响后续提交跟踪。
  static constexpr unsigned FLAG_NOTJOURNALED	= 1<<2;
  // 权威端只读导致固定失败，发起方记录 -EROFS。
  static constexpr unsigned FLAG_EROFS		= 1<<3;
  // 区分正常结束和取消尚在进行的对端请求。
  static constexpr unsigned FLAG_ABORT		= 1<<4;
  // 表示重命名预备被打断，不能据此新增已完成的见证方。
  static constexpr unsigned FLAG_INTERRUPTED	= 1<<5;
  // 已持锁的发起方要求在对端进入等待时收到一次通知。
  static constexpr unsigned FLAG_NOTIFYBLOCKING	= 1<<6;
  // 标明这是等待中的临时应答，发起方须放锁但保留对端等待项。
  static constexpr unsigned FLAG_REQBLOCKED	= 1<<7;

  // for locking
  // 与父对象标识一起定位具体锁，同一 inode 上可有多类锁。
  __u16 lock_type;  // lock object type
  // 按操作复用为锁的父对象、链接目标或需要冻结固定的源 inode。
  MDSCacheObjectInfo object_info;

  // for authpins
  // 请求列出需要固定的对象，应答列出该参与方当前仍固定的对象。
  std::vector<MDSCacheObjectInfo> authpins;

 public:
  // for rename prep
  // 从起始目录 inode 沿目录项名称定位重命名的源。
  filepath srcdnpath;
  // 记录目标路径，供参与方在本地缓存中重建目标目录项。
  filepath destdnpath;
  // 保留客户端指定的备用名称，在线上放在两个快照字段之后。
  std::string alternate_name;
  // 请求列出已知见证方，预备应答非空时表示还需补充见证方。
  std::set<mds_rank_t> witnesses;
  // 重命名时传递 inode 导出或能力导入信息，独占锁应答复用此缓冲区。
  ceph::buffer::list inode_export;
  // 与导出的 inode 状态配套，接收方一并保存到导入记录。
  version_t inode_export_v;
  // 标识源目录项的权威 rank，未指定时为 MDS_RANK_NONE。
  mds_rank_t srcdn_auth;
  // 把发起方选定的操作时间带给参与方，避免各自重新取时。
  utime_t op_stamp;

  // 携带暂存目录和目录项的副本编码，供被替换对象转入暂存目录。
  mutable ceph::buffer::list straybl;  // stray dir + dentry
  // 源 inode 的快照域变更可随重命名预备一并传送。
  ceph::buffer::list srci_snapbl;
  // 目标 inode 有快照域更新时另行携带，避免与源对象混用。
  ceph::buffer::list desti_snapbl;

public:
  // 按此标识查找或创建协作请求。
  metareqid_t get_reqid() const { return reqid; }
  // 普通应答必须与本地尝试轮次相同，提交完成通知在轮次检查前处理。
  __u32 get_attempt() const { return attempt; }
  // 供 Server 在同一类消息内选择锁、预备或结束分支。
  int get_op() const { return op; }
  // 所有负操作码都走应答入口，不能靠取反推导成对操作码。
  bool is_reply() const { return op < 0; }

  // 由 Locker 结合对象信息找到具体的 SimpleLock。
  int get_lock_type() const { return lock_type; }
  // 接收方借用对象描述查找锁或链接目标。
  const MDSCacheObjectInfo &get_object_info() const { return object_info; }
  // 发送方在消息内直接填入缓存对象的可传输标识。
  MDSCacheObjectInfo &get_object_info() { return object_info; }
  // 将冻结目标与固定列表逐项比较，空描述也可表示本次已解除冻结。
  const MDSCacheObjectInfo &get_authpin_freeze() const { return object_info; }
  // 发送方用同一字段指定需防止新增固定的重命名源 inode。
  // 若等取齐锁后才禁止新的固定，另一请求可能先固定源 inode 再等这些锁，使双方互等。
  MDSCacheObjectInfo &get_authpin_freeze() { return object_info; }

  // 最终应答按完整列表核对新增与撤销的远端固定记录。
  const std::vector<MDSCacheObjectInfo>& get_authpins() const { return authpins; }
  // 组包方按权威 rank 收集对象，连同先前仍需保留的固定一起发送。
  std::vector<MDSCacheObjectInfo>& get_authpins() { return authpins; }
  // 设置立即失败策略，不请求进入等待后的通知。
  void mark_nonblocking() { flags |= FLAG_NONBLOCKING; }
  // 对端不能固定时据此选择立即失败或注册解冻重试。
  bool is_nonblocking() const { return (flags & FLAG_NONBLOCKING); }
  // 对端放下本地固定后标明本次会阻塞。
  void mark_error_wouldblock() { flags |= FLAG_WOULDBLOCK; }
  // 发起方在最终应答中据此记录可重试错误。
  bool is_error_wouldblock() const { return (flags & FLAG_WOULDBLOCK); }
  // 预备无需写日志时显式标记，避免多等一次提交确认。
  void mark_not_journaled() { flags |= FLAG_NOTJOURNALED; }
  // 见证方预备成功且未设置此位时才计入已记日志的参与方。
  bool is_not_journaled() const { return (flags & FLAG_NOTJOURNALED); }
  // 对端因只读拒绝固定时携带此错误。
  void mark_error_rofs() { flags |= FLAG_EROFS; }
  // 发起方优先检查只读错误，再检查是否需要重试。
  bool is_error_rofs() const { return (flags & FLAG_EROFS); }
  // 结束请求时据此决定是否设为已中止。
  bool is_abort() const { return (flags & FLAG_ABORT); }
  // 让对端取消尚未完成的取锁或固定操作。
  void mark_abort() { flags |= FLAG_ABORT; }
  // 重命名预备重入时检查恢复路径是否已将它中断。
  bool is_interrupted() const { return (flags & FLAG_INTERRUPTED); }
  // 恢复路径在保留的消息上记下中断，后续预备应答可回显。
  void mark_interrupted() const { flags |= FLAG_INTERRUPTED; }
  // 只有发起方要求通知，进入阻塞路径时才额外回包。
  bool should_notify_blocking() const { return (flags & FLAG_NOTIFYBLOCKING); }
  // 发起方已持锁时启用通知，以便对端阻塞后及时解除循环等待。
  void mark_notify_blocking() { flags |= FLAG_NOTIFYBLOCKING; }
  // 发过临时应答后关闭通知，解冻重试再次等待时不重复发送。
  void clear_notify_blocking() const { flags &= ~FLAG_NOTIFYBLOCKING; }
  // 收到临时应答时禁用锁缓存并放锁，仍等待最终固定结果。
  bool is_req_blocked() const { return (flags & FLAG_REQBLOCKED); }
  // 等待回调已经登记后标明请求尚未完成。
  void mark_req_blocked() { flags |= FLAG_REQBLOCKED; }

  // 发锁请求或确认时写入目标锁类型。
  void set_lock_type(int t) { lock_type = t; }
  // 发起方从独占锁应答中读取权威端编码的受锁状态。
  const ceph::buffer::list& get_lock_data() const { return inode_export; }
  // 权威端取得独占锁后将状态直接编码到复用缓冲区。
  ceph::buffer::list& get_lock_data() { return inode_export; }

protected:
  // 工厂接收路径依赖负载解码填充操作和标志等标量。
  MMDSPeerRequest() : MMDSOp{MSG_MDS_PEER_REQUEST, HEAD_VERSION, COMPAT_VERSION} { }
  // 新一轮协作消息从无标志、无锁类型和未指定源权威端开始。
  MMDSPeerRequest(metareqid_t ri, __u32 att, int o) :
    MMDSOp{MSG_MDS_PEER_REQUEST, HEAD_VERSION, COMPAT_VERSION},
    reqid(ri), attempt(att), op(o), flags(0), lock_type(0),
    inode_export_v(0), srcdn_auth(MDS_RANK_NONE) { }
  // 消息不持有实际的锁，锁和固定记录随 MDRequest 管理。
  ~MMDSPeerRequest() final {}

public:
  // 各阶段均写出完整布局，空字段仍占据约定位置。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先标识请求及轮次，再写本次阶段和处理标志。
    encode(reqid, payload);
    encode(attempt, payload);
    encode(op, payload);
    encode(flags, payload);
    // 锁类型、对象和固定列表相邻，冻结目标复用对象字段。
    encode(lock_type, payload);
    encode(object_info, payload);
    encode(authpins, payload);
    // 路径与见证集合之后保存各方共用的操作时间。
    encode(srcdnpath, payload);
    encode(destdnpath, payload);
    encode(witnesses, payload);
    encode(op_stamp, payload);
    // 导出内容后紧跟版本与源权威端，独占锁应答也沿用该布局。
    encode(inode_export, payload);
    encode(inode_export_v, payload);
    encode(srcdn_auth, payload);
    // 两个快照域按源、目标顺序排列，备用名称最后写入。
    encode(straybl, payload);
    encode(srci_snapbl, payload);
    encode(desti_snapbl, payload);
    encode(alternate_name, payload);
  }
  // 顺序解出全部字段，后续由 Server 按操作码解释复用的数据。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 恢复请求标识、轮次和分发所需的操作及标志。
    decode(reqid, p);
    decode(attempt, p);
    decode(op, p);
    decode(flags, p);
    // 这里仅恢复对象描述，实际取锁要等对端定位缓存对象。
    decode(lock_type, p);
    decode(object_info, p);
    decode(authpins, p);
    // 重建路径和见证集合，参与方新建请求时沿用发起时间。
    decode(srcdnpath, p);
    decode(destdnpath, p);
    decode(witnesses, p);
    decode(op_stamp, p);
    // 保留导出字节，等确定是锁应答还是重命名后再展开。
    decode(inode_export, p);
    decode(inode_export_v, p);
    decode(srcdn_auth, p);
    // 分开恢复暂存目录项与两端快照域，最后读取备用名称。
    decode(straybl, p);
    decode(srci_snapbl, p);
    decode(desti_snapbl, p);
    decode(alternate_name, p);
  }

  std::string_view get_type_name() const override { return "peer_request"; }
  void print(std::ostream& out) const override {
    out << "peer_request(" << reqid
	<< "." << attempt
	<< " " << get_opname(op)
	<< ")";
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
