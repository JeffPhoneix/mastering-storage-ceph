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


#ifndef CEPH_CAPABILITY_H
#define CEPH_CAPABILITY_H

#include "include/buffer_fwd.h"
#include "include/ceph_fs.h" // for CEPH_CAP_*
#include "include/client_t.h"
#include "include/counter.h"
#include "include/mempool.h"
#include "include/object.h" // for snapid_t
#include "include/types.h" // for version_t
#include "include/utime.h"
#include "include/xlist.h"
#include "include/elist.h"


/*

  Capability protocol notes.

- two types of cap events from mds -> client:
  - cap "issue" in a MClientReply, or an MClientCaps IMPORT op.
  - cap "update" (revocation or grant) .. an MClientCaps message.
- if client has cap, the mds should have it too.

- if client has no dirty data, it can release it without waiting for an mds ack.
  - client may thus get a cap _update_ and not have the cap.  ignore it.

- mds should track seq of last issue.  any release
  attempt will only succeed if the client has seen the latest.

- a UPDATE updates the clients issued caps, wanted, etc.  it may also flush dirty metadata.
  - 'caps' are which caps the client retains.
    - if 0, client wishes to release the cap
  - 'wanted' is which caps the client wants.
  - 'dirty' is which metadata is to be written.
    - client gets a FLUSH_ACK with matching dirty flags indicating which caps were written.

- a FLUSH_ACK acks a FLUSH.
  - 'dirty' is the _original_ FLUSH's dirty (i.e., which metadata was written back)
  - 'seq' is the _original_ FLUSH's seq.
  - 'caps' is the _original_ FLUSH's caps (not actually important)
  - client can conclude that (dirty & ~caps) bits were successfully cleaned.

- a FLUSHSNAP flushes snapshot metadata.
  - 'dirty' indicates which caps, were dirty, if any.
  - mds writes metadata.  if dirty!=0, replies with FLUSHSNAP_ACK.

 */

class CInode;
class Session;
class MDLockCache;

namespace ceph {
  class Formatter;
}

// MDS 为单个 inode 与客户端维护一份能力记录，区分需求、授权目标和可能仍在使用的权限。
class Capability : public Counter<Capability> {
public:
  // 对象分配由对应的 MDS 内存池工厂记账。
  MEMPOOL_CLASS_HELPERS();

  // 导出方按客户端保存迁移快照，接收方据此与本地已有授权合并。
  struct Export {
    // 先用字段默认值构造，供容器插入和后续解码。
    Export() {}
    // 一次捕获源端授权状态，迁移序号由调用者预先推进。
    Export(int64_t id, int w, int i, int p, snapid_t cf,
	   ceph_seq_t s, ceph_seq_t m, utime_t lis, unsigned st) :
      cap_id(id), wanted(w), issued(i), pending(p), client_follows(cf),
      seq(s), mseq(m), last_issue_stamp(lis), state(st) {}
    // 按导出协议写入快照，不传输本地链表节点。
    void encode(ceph::buffer::list &bl) const;
    // 消费一条导出记录，版本三以前的输入不覆盖状态字。
    void decode(ceph::buffer::list::const_iterator &p);
    void dump(ceph::Formatter *f) const;
    static std::list<Export> generate_test_instances();

    // 源端能力编号，导入通知用它指明迁移前的能力。
    int64_t cap_id = 0;
    // 客户端向源端请求保留的权限位。
    int32_t wanted = 0;
    // 源端认为客户端可能仍持有的全部位，包含回收中的部分。
    int32_t issued = 0;
    // 源端最近要求客户端保留的位，可能小于实际持有范围。
    int32_t pending = 0;
    // 客户端快照刷新已跟进的位置，单位为快照编号。
    snapid_t client_follows;
    // 迁移前源端最近一次能力更新的发送序号。
    ceph_seq_t seq = 0;
    // 交给新权威端使用的迁移序号。
    ceph_seq_t mseq = 0;
    // 源端记录的最近签发时刻，包含秒和纳秒分量。
    utime_t last_issue_stamp;
    // 导出时保存完整状态，合并时只接纳允许迁移的标志。
    uint32_t state = 0;
  };
  // 导入方回传的对端信息，供导出方向客户端指明新的能力身份。
  struct Import {
    // 允许导入映射先占位，再逐项填入接收端信息。
    Import() {}
    // 用接收端编号及两种序号组成一条回传记录。
    Import(int64_t i, ceph_seq_t s, ceph_seq_t m) : cap_id(i), issue_seq(s), mseq(m) {}
    // 写入客户端匹配迁移两端所需的三个字段。
    void encode(ceph::buffer::list &bl) const;
    // 从回传缓冲区读取一条导入结果。
    void decode(ceph::buffer::list::const_iterator &p);
    void dump(ceph::Formatter *f) const;
    static std::list<Import> generate_test_instances();

    // 目标 MDS 上这份能力的编号。
    int64_t cap_id = 0;
    // 目标端为此次签发预留的序号，可能在实际发送前填好。
    ceph_seq_t issue_seq = 0;
    // 与目标能力配套的迁移序号，取值取决于是否移交权威能力。
    ceph_seq_t mseq = 0;
  };
  // 每次缩减目标时保存一条历史，供迟到确认和并发释放分别定位。
  struct revoke_info {
    // 解码前以空位图和零序号占位。
    revoke_info() {}
    // 记录目标改变前的位图及当时两个序号，随后发送序号才递增。
    revoke_info(__u32 b, ceph_seq_t s, ceph_seq_t li) : before(b), seq(s), last_issue(li) {}
    // 按列表顺序逐条保存尚需追踪的回收。
    void encode(ceph::buffer::list& bl) const;
    // 还原旧位图和两个独立的清理边界。
    void decode(ceph::buffer::list::const_iterator& bl);
    void dump(ceph::Formatter *f) const;
    static std::list<revoke_info> generate_test_instances();

    // 初始为回收前的目标，收到对应序号的回报后可改为客户端保留位。
    __u32 before = 0;
    // 旧目标对应的发送序号，用于匹配客户端更新。
    ceph_seq_t seq = 0;
    // 当时最近的签发序号，用于判断整项释放覆盖了哪些回收。
    ceph_seq_t last_issue = 0;
  };

  // 会话将需优先扫描的能力集中在链表前部。
  const static unsigned STATE_NOTABLE		= (1<<0);
  // 新登记的能力等待随请求应答签发，普通增授权暂时跳过它。
  const static unsigned STATE_NEW		= (1<<1);
  // 标识导入过程中暂存的能力，撤销导入时据此识别。
  const static unsigned STATE_IMPORTING		= (1<<2);
  // 恢复时记录客户端可能还有待刷新的快照元数据。
  const static unsigned STATE_NEEDSNAPFLUSH	= (1<<3);
  // 该客户端有写入范围需要跟踪，即使当前没有回收也需重点扫描。
  const static unsigned STATE_CLIENTWRITEABLE	= (1<<4);
  // 连接不支持内联数据，影响含内联数据文件的读写授权。
  const static unsigned STATE_NOINLINE		= (1<<5);
  // 连接不支持布局中的存储池命名空间。
  const static unsigned STATE_NOPOOLNS		= (1<<6);
  // 连接不支持配额通知。
  const static unsigned STATE_NOQUOTA		= (1<<7);

  // 导入只继承写范围和特性限制，会话排序及迁移阶段由本地维护。
  const static unsigned MASK_STATE_EXPORTED =
    (STATE_CLIENTWRITEABLE | STATE_NOINLINE | STATE_NOPOOLNS | STATE_NOQUOTA);

  // 绑定 inode、会话及能力编号，允许先构造未绑定对象。
  Capability(CInode *i=nullptr, Session *s=nullptr, uint64_t id=0);
  // 内嵌节点指向当前实例，不能复制出第二份链表身份。
  Capability(const Capability& other) = delete;

  // 禁止赋值覆盖已挂链的能力及其在途历史。
  const Capability& operator=(const Capability& other) = delete;

  // 读取 MDS 当前希望客户端保留的权限集合。
  int pending() const {
    return _pending;
  }
  // 判断锁冲突时还要计入可能尚未交回的旧权限。
  int issued() const {
    return _issued;
  }
  // 可能持有却已从目标删除的位才是待回收部分。
  int revoking() const {
    return _issued & ~_pending;
  }
  // 将目标替换为完整位图并返回本次发送序号，消息由调用方发送。
  ceph_seq_t issue(unsigned c, bool reval=false) {
    // 只有调用者要求重新验证时才对齐会话代次。
    if (reval)
      revalidate();

    // 只要撤去任一旧位就走回收路径，即使同时增加了别的位。
    if (_pending & ~c) {
      // revoking (and maybe adding) bits.  note caps prior to this revocation
      // 在覆盖旧目标和递增发送序号之前保留回收依据。
      _revokes.emplace_back(_pending, last_sent, last_issue);
      // 目标立即收窄，实际可能持有的范围只能先扩大。
      _pending = c;
      _issued |= c;
      // 首次进入重点跟踪时移到会话队首，防止过期扫描漏掉回收。
      if (!is_notable())
	mark_notable();
    // 走到这里已知没有删位，只需处理新增授权。
    } else if (~_pending & c) {
      // adding bits only.  remove obsolete revocations?
      // 先记住此前是否有回收，以识别重新授权消除最后差额的情况。
      bool was_revoking = revoking();
      // 新授予的位同时进入目标和可能持有集合。
      _pending |= c;
      _issued |= c;
      // 去掉尾部已被新目标完全覆盖的旧记录。
      drop_obsolete_revokes();
      // 重授可能已结束回收，无需再等客户端确认。
      maybe_finish_revoking(was_revoking);
    } else {
      // no change.
      // 无增减时验证目标确实相同，仍为本次更新分配序号。
      ceph_assert(_pending == c);
    }
    //last_issue = 
    // 每次更新推进发送序号，签发边界另由调用者设置。
    inc_last_seq();
    // 返回的序号用于客户端后续回报。
    return last_sent;
  }
  // 应答或重连时只追加授权，输入未包含的旧目标位仍保留。
  ceph_seq_t issue_norevoke(unsigned c, bool reval=false) {
    // 正常应答可刷新代次，重建状态时默认沿用原代次。
    if (reval)
      revalidate();

    // 在追加前记下是否需要检查回收结束。
    bool was_revoking = revoking();
    // 两个集合都取并集，避免应答隐式撤掉此前授权。
    _pending |= c;
    _issued |= c;
    // 清理重授已覆盖的历史，再决定是否退出回收跟踪。
    drop_obsolete_revokes();
    maybe_finish_revoking(was_revoking);
    // 已纳入签发流程，允许后续常规授权更新。
    clear_new();

    // 即使追加集合为空也推进本次序号。
    inc_last_seq();
    return last_sent;
  }
  // 结合回报序号和保留位更新历史，返回刚刚收回的位图。
  int confirm_receipt(ceph_seq_t seq, unsigned caps);
  // we may get a release racing with revocations, which means our revokes will be ignored
  // by the client.  clean them out of our _revokes history so we don't wait on them.
  // 旧释放不能删除新签发的能力，只能清掉其签发序号覆盖的回收。
  void clean_revoke_from(ceph_seq_t li) {
    // 记录是否实际删过历史，避免无变化时重算持有位。
    bool changed = false;
    // 从最早记录开始，遇到属于更新签发的回收就停止。
    while (!_revokes.empty() && _revokes.front().last_issue <= li) {
      // 客户端释放后可能忽略这些更新，不再等待对应回报。
      _revokes.pop_front();
      changed = true;
    }
    // 只在历史缩短时重新判断仍可能持有的权限。
    if (changed) {
      // 此时位图尚未重算，仍能取得清理前是否正在回收。
      bool was_revoking = revoking();
      // 剩余历史与最新目标共同决定新的持有范围。
      calc_issued();
      // 若最后一项差额已消失，同步退出回收链表。
      maybe_finish_revoking(was_revoking);
    }
  }
  // 读取迁移序号，供释放路径过滤旧 MDS 阶段的消息。
  ceph_seq_t get_mseq() const { return mseq; }
  // 恢复流程需要区分新旧迁移时推进本地序号。
  void inc_mseq() { mseq++; }

  // 取得最近签发的绝对时刻，迁移时一并保留。
  utime_t get_last_issue_stamp() const { return last_issue_stamp; }
  // 取得本轮回收的计时起点，供检查等待时长。
  utime_t get_last_revoke_stamp() const { return last_revoke_stamp; }

  // 将当前发送序号定为签发边界，旧释放不能越过它删除能力。
  void set_last_issue() { last_issue = last_sent; }
  // 由签发路径记录时钟值，单纯推进序号不会更新时间。
  void set_last_issue_stamp(utime_t t) { last_issue_stamp = t; }
  // 发起回收时记录当前时刻，后续据此计算超时。
  void set_last_revoke_stamp(utime_t t) { last_revoke_stamp = t; }
  // 新一轮回收从零次告警开始。
  void reset_num_revoke_warnings() { num_revoke_warnings = 0; }
  // 记录本轮又发出一次回收告警。
  void inc_num_revoke_warnings() { ++num_revoke_warnings; }
  // 读取本轮累计次数，供回收检查选择告警时机。
  unsigned get_num_revoke_warnings() const { return num_revoke_warnings; }

  // 重连或恢复导入记录时采用已分配的能力编号。
  void set_cap_id(uint64_t i) { cap_id = i; }
  // 读取消息中用于区分同一客户端新旧能力的编号。
  uint64_t get_cap_id() const { return cap_id; }

  // 抑制期间跳过普通增授，必须执行的回收仍可进行。
  bool is_suppress() const { return suppress > 0; }
  // 进入可能触发锁评估的区段，暂缓单独发送授权。
  void inc_suppress() { suppress++; }
  // 退出一层抑制，最外层退出后才恢复普通增授。
  void dec_suppress() { suppress--; }

  // 判断需求中是否有写类权限或文件读写位，供 inode 计数使用。
  static bool is_wanted_notable(int wanted) {
    return wanted & (CEPH_CAP_ANY_WR|CEPH_CAP_FILE_WR|CEPH_CAP_FILE_RD);
  }
  // 按当前已保存的需求判断，未计入写范围和在途回收。
  bool is_wanted_notable() const {
    return is_wanted_notable(wanted());
  }
  // 会话扫描看的是实际标记，不能单凭需求位推断。
  bool is_notable() const { return state & STATE_NOTABLE; }

  // 查询所属会话当前是否过期。
  bool is_stale() const;
  // 检查记录的代次是否仍匹配，恢复会话后也可能尚未匹配。
  bool is_valid() const;
  // 判断是否仍需随应答首次签发。
  bool is_new() const { return state & STATE_NEW; }
  // 新建能力时暂缓常规增授，直到应答携带它。
  void mark_new() { state |= STATE_NEW; }
  // 追加签发后解除新建标志。
  void clear_new() { state &= ~STATE_NEW; }
  // 导入回滚时识别尚未完成交接的能力。
  bool is_importing() const { return state & STATE_IMPORTING; }
  // 在暂存导入能力时标记其来源。
  void mark_importing() { state |= STATE_IMPORTING; }
  // 导入合并完成后解除暂存标记。
  void clear_importing() { state &= ~STATE_IMPORTING; }
  // 判断恢复路径是否仍需考虑尚未刷新的快照。
  bool need_snapflush() const { return state & STATE_NEEDSNAPFLUSH; }
  // 重建快照跟踪时保留可能还有脏元数据的提示。
  void mark_needsnapflush() { state |= STATE_NEEDSNAPFLUSH; }
  // 客户端更新表明没有待处理快照时撤销提示。
  void clear_needsnapflush() { state &= ~STATE_NEEDSNAPFLUSH; }

  // 查询是否为此客户端跟踪写范围，和文件写权限位分开维护。
  bool is_clientwriteable() const { return state & STATE_CLIENTWRITEABLE; }
  // 写范围存在期间将能力留在会话重点扫描区。
  void mark_clientwriteable() {
    // 仅在首次获得写范围时调整状态。
    if (!is_clientwriteable()) {
      state |= STATE_CLIENTWRITEABLE;
      // 已因需求或回收排在前部时不再移动。
      if (!is_notable())
	mark_notable();
    }
  }
  // 取消写范围跟踪后重新检查其他重点扫描条件。
  void clear_clientwriteable() {
    // 重复清除时不触碰链表。
    if (is_clientwriteable()) {
      state &= ~STATE_CLIENTWRITEABLE;
      // 先清写范围位，再检查需求和回收是否仍要求保留标记。
      maybe_clear_notable();
    }
  }

  // 判断含内联数据的文件是否需要限制读写授权。
  bool is_noinline() const { return state & STATE_NOINLINE; }
  // 判断布局使用非空池命名空间时是否需要限制读写授权。
  bool is_nopoolns() const { return state & STATE_NOPOOLNS; }
  // 配额推送路径据此跳过不支持通知的客户端。
  bool is_noquota() const { return state & STATE_NOQUOTA; }

  // 返回借用的 inode 指针，未绑定时为空。
  CInode *get_inode() const { return inode; }
  // 返回关联会话，调用者不能据此延长会话寿命。
  Session *get_session() const { return session; }
  // 返回会话的客户端编号，无会话时为负一。
  client_t get_client() const;

  // caps this client wants to hold
  // 客户端需求可能超出锁状态当前允许签发的范围。
  int wanted() const { return _wanted; }
  // 更新需求时一并维护 inode 计数和会话扫描标记。
  void set_wanted(int w);

  // 为能力消息推进发送序号，不改变最近签发边界。
  void inc_last_seq() { last_sent++; }
  // 读取当前发送进度，供构造消息及匹配回报。
  ceph_seq_t get_last_seq() const {
    return last_sent;
  }
  // 整项释放需与此签发序号比较，普通更新不一定推进它。
  ceph_seq_t get_last_issue() const { return last_issue; }

  // 重连新建能力后从零开始记录更新和签发，迁移序号保持独立。
  void reset_seq() {
    last_sent = 0;
    last_issue = 0;
  }
  
  // -- exports --
  // 打包当前状态并为接收端预留下一迁移序号，本地序号不变。
  Export make_export() const {
    return Export(cap_id, wanted(), issued(), pending(), client_follows, get_last_seq(), mseq+1, last_issue_stamp, state);
  }
  // 将导出快照合入已有能力，是否承接迁移序号由权威身份决定。
  void merge(const Export& other, bool auth_cap) {
    // issued + pending
    // 先保留两端都已许诺过的目标位。
    int newpending = other.pending | pending();
    // 若源端还有未交回的旧位，导入后也要把这些位纳入目标。
    if (other.issued & ~newpending)
      issue(other.issued | newpending);
    else
      // 即使无额外旧位也走签发更新，推进本地发送序号。
      issue(newpending);
    // 沿用源端记录的签发时刻和快照进度。
    last_issue_stamp = other.last_issue_stamp;

    client_follows = other.client_follows;

    // 只并入可迁移标志，保留本地已有状态。
    state |= other.state & MASK_STATE_EXPORTED;
    // 写范围随迁移转入时，接收会话也必须优先扫描这份能力。
    if ((other.state & STATE_CLIENTWRITEABLE) && !is_notable())
      mark_notable();

    // wanted
    // 合并双方需求并通过统一入口更新本地计数。
    set_wanted(wanted() | other.wanted);
    // 只有接收权威能力时才接管导出方准备的迁移序号。
    if (auth_cap)
      mseq = other.mseq;
  }
  // 重连报告只有需求和持有位时，将它们合入本地已有记录。
  void merge(int otherwanted, int otherissued) {
    // issued + pending
    // 以本地目标为起点，避免重连覆盖已发出的权限。
    int newpending = pending();
    // 客户端还持有目标以外的位时先补回，留待后续锁评估。
    if (otherissued & ~newpending)
      issue(otherissued | newpending);
    else
      // 已覆盖客户端持有位时仍推进一次更新序号。
      issue(newpending);

    // wanted
    // 重连需求只追加，不丢弃本地已知需求。
    set_wanted(wanted() | otherwanted);
  }

  // 由调用方判定可以本地结束回收后，按最新目标模拟确认。
  int revoke() {
    // 仅在还有差额时走确认路径，不撤销目标中保留的权限。
    if (revoking())
      return confirm_receipt(last_sent, pending());
    // 没有在途回收时返回空位图。
    return 0;
  }

  // serializers
  // 保存发送进度、需求、目标及回收历史。
  void encode(ceph::buffer::list &bl) const;
  // 恢复更新记录并重算可能持有的权限。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<Capability> generate_test_instances();

  // 客户端跟进的快照编号，创建能力时可按 inode 的首个快照边界初始化。
  snapid_t client_follows = 0;
  // 最近为该客户端编码的扩展属性版本，用于决定是否重发内容。
  version_t client_xattr_version = 0;
  // 最近向该客户端提供的内联数据版本，落后时需补发数据。
  version_t client_inline_version = 0;
  // 上次记录的递归字节数，供配额通知比较用量变化。
  int64_t last_rbytes = 0;
  // 上次记录的递归文件与子目录数量之和，单位为项。
  int64_t last_rsize = 0;

  // 会话内的排序节点，重点能力排在普通能力之前。
  xlist<Capability*>::item item_session_caps;
  // 接入所属快照域的能力列表，供域内遍历。
  elist<Capability*>::item item_snaprealm_caps;
  // 接入 Locker 全局回收列表，供超时检查。
  elist<Capability*>::item item_revoking_caps;
  // 接入按客户端划分的回收列表，便于按客户端跟踪。
  elist<Capability*>::item item_client_revoking_caps;

  // 串起依赖这份目录能力的锁缓存，移除能力前需解除关联。
  elist<MDLockCache*> lock_caches;
  // 查询缓存允许额外授予的目录操作位。
  int get_lock_cache_allowed() const { return lock_cache_allowed; }
  // 加入新缓存支持的操作，保留其他已允许位。
  void set_lock_cache_allowed(int c) { lock_cache_allowed |= c; }
  // 缓存失效时仅撤掉指定操作位。
  void clear_lock_cache_allowed(int c) { lock_cache_allowed &= ~c; }

private:
  // 根据目标和仍有效的回收历史重建客户端可能持有的权限。
  void calc_issued() {
    // 最新目标中的位始终计入。
    _issued = _pending;
    // 每条未清理记录都可能代表客户端仍在使用的旧权限。
    for (const auto &r : _revokes) {
      _issued |= r.before;
    }
  }

  // drop old _revokes with no bits we don't have
  // 从最新一条开始清理已完全重授的历史。
  void drop_obsolete_revokes() {
    // 遇到仍有目标外权限的记录就停止，保留它和更早的历史。
    while (!_revokes.empty() &&
	   (_revokes.back().before & ~_pending) == 0)
      _revokes.pop_back();
  }

  /*
   * A revocation is over once _issued == _pending: either the client acked
   * it, or the revoked bits were issued to the client again. Unlink the cap
   * from the revoking lists then. Otherwise caps_tick() keeps warning about
   * (and mds_cap_revoke_eviction_timeout may evict the client for) a revoke
   * the client has nothing left to ack.
   */
  // 在回收从进行中转为结束时统一撤销跟踪。
  void maybe_finish_revoking(bool was_revoking) {
    // 同时检查原先有差额和现在无差额，避免普通授权误触发清理。
    if (was_revoking && _issued == _pending) {
      // 退出全局超时扫描，防止已结束的回收继续触发告警。
      item_revoking_caps.remove_myself();
      // 同步解除按客户端组织的回收记录。
      item_client_revoking_caps.remove_myself();
      // 写范围或读写需求仍在时继续保留重点标记。
      maybe_clear_notable();
    }
  }

  // 重新签发时把能力代次更新为会话当前值。
  void revalidate();

  // 将能力标为重点并移动到会话队首。
  void mark_notable();
  // 所有重点条件均消失后清除标记并移到队尾。
  void maybe_clear_notable();

  // 所属缓存 inode，能力本身不拥有它。
  CInode *inode;
  // 关联客户端会话，未绑定的对象可为空。
  Session *session;

  // 该能力实例的协议编号，重新创建后可与旧消息区分。
  uint64_t cap_id;
  // 上次验证时记住的会话代次，会话批量失效时不会逐项改写。
  uint32_t cap_gen;

  // 客户端请求位图，零表示未提出权限需求。
  __u32 _wanted = 0;     // what the client wants (ideally)

  // 最近一次签发的时间戳，以秒和纳秒表示。
  utime_t last_issue_stamp;
  // 最近一次发起回收的时间戳，用于计算等待时长。
  utime_t last_revoke_stamp;
  // 自上次重置以来的回收告警次数。
  unsigned num_revoke_warnings = 0;

  // track in-flight caps --------------
  //  - add new caps to _pending
  //  - track revocations in _revokes list
  // 前者是最新授权目标，后者还包括客户端可能未交回的旧位。
  __u32 _pending = 0, _issued = 0;
  // 按发生顺序保存回收记录，旧确认从队首处理，重授从队尾清理。
  mempool::mds_co::list<revoke_info> _revokes;

  // 最近分配的发送序号，授权和回收更新都会推进。
  ceph_seq_t last_sent = 0;
  // 最近一次明确签发时记下的序号，供整项释放校验。
  ceph_seq_t last_issue = 0;
  // 跨 MDS 迁移序号，与同一 MDS 内的更新序号分别比较。
  ceph_seq_t mseq = 0;

  // 暂缓普通授权的嵌套层数，调用者须配对增减。
  int suppress = 0;
  // 本地跟踪、迁移阶段和客户端特性限制共用的标志字。
  uint32_t state = 0;

  // 由有效锁缓存支持的额外目录操作位，初始为空。
  int lock_cache_allowed = 0;
};

// 为导出快照提供可嵌入容器编码的重载。
WRITE_CLASS_ENCODER(Capability::Export)
// 为导入端回传信息提供对应的编解码入口。
WRITE_CLASS_ENCODER(Capability::Import)
// 让回收历史列表按单条记录的版本格式读写。
WRITE_CLASS_ENCODER(Capability::revoke_info)
// 将能力自身的状态格式接入通用编解码接口。
WRITE_CLASS_ENCODER(Capability)



#endif
