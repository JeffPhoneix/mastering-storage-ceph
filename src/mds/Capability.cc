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

#include "Capability.h"
#include "BatchOp.h"
#include "CInode.h"
#include "Mutation.h" // for struct MDLockCache
#include "SessionMap.h"

#include "common/debug.h"
#include "common/Formatter.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "Capability "


/*
 * Capability::Export
 */

// 将导出端的能力快照按版本三写出，兼容可跳过新增尾部的版本二读端。
void Capability::Export::encode(ceph::buffer::list &bl) const
{
  // 先留出结构长度，写完所有字段后再回填。
  ENCODE_START(3, 2, bl);
  // 用原能力编号关联迁移前的客户端记录。
  encode(cap_id, bl);
  // 依次保留客户端需求、可能持有的位和最新目标，导入时要分别合并。
  encode(wanted, bl);
  encode(issued, bl);
  encode(pending, bl);
  // 随能力带走客户端已跟进的快照位置。
  encode(client_follows, bl);
  // 分别传递源端发送序号和本次迁移序号。
  encode(seq, bl);
  encode(mseq, bl);
  // 保留最近签发时间，导入合并时沿用该时间。
  encode(last_issue_stamp, bl);
  // 写出完整状态字，接收方合并时才按掩码筛选。
  encode(state, bl);
  // 封闭本条记录，下一条能力从该边界之后开始。
  ENCODE_FINISH(bl);
}

// 从迭代器恢复导出记录，旧格式按自身版本解析头部。
void Capability::Export::decode(ceph::buffer::list::const_iterator &p)
{
  // 从版本二起才有兼容版本和长度字段。
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, p);
  // 先取回源端编号，随后按发送顺序区分需求和两种授权集合。
  decode(cap_id, p);
  decode(wanted, p);
  decode(issued, p);
  decode(pending, p);
  // 恢复快照进度以及能力更新、迁移各自的序号。
  decode(client_follows, p);
  decode(seq, p);
  decode(mseq, p);
  // 签发时间位于所有支持版本的公共部分。
  decode(last_issue_stamp, p);
  // 旧版没有状态字，跳过时保留对象原值，新建对象默认为零。
  if (struct_v >= 3)
    decode(state, p);
  // 对带长度的记录跳过未知尾部，使迭代器对准下一项。
  DECODE_FINISH(p);
}

void Capability::Export::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("cap_id", cap_id);
  f->dump_stream("wanted") << ccap_string(wanted);
  f->dump_stream("issued") << ccap_string(issued);
  f->dump_stream("pending") << ccap_string(pending);
  f->dump_unsigned("client_follows", client_follows);
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("migrate_seq", mseq);
  f->dump_stream("last_issue_stamp") << last_issue_stamp;
}

std::list<Capability::Export> Capability::Export::generate_test_instances()
{
  std::list<Capability::Export> ls;
  ls.push_back(Export());
  ls.push_back(Export(1, 2, 3, 4, 5, 6, 7, utime_t(8, 9), 10));
  return ls;
}

// 把导入端分配的身份和序号回传给导出端，供其填写客户端迁移消息。
void Capability::Import::encode(ceph::buffer::list &bl) const
{
  // 这份回传记录有独立的版本号和长度。
  ENCODE_START(1, 1, bl);
  // 客户端靠目标编号、签发序号和迁移序号匹配对端能力。
  encode(cap_id, bl);
  encode(issue_seq, bl);
  encode(mseq, bl);
  ENCODE_FINISH(bl);
}

// 按回传格式恢复目标 MDS 的能力标识。
void Capability::Import::decode(ceph::buffer::list::const_iterator &bl)
{
  // 校验回传记录版本，再按约定顺序读取三个关联字段。
  DECODE_START(1, bl);
  decode(cap_id, bl);
  decode(issue_seq, bl);
  decode(mseq, bl);
  // 将迭代器推进到这条回传记录的末尾。
  DECODE_FINISH(bl);
}

void Capability::Import::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("cap_id", cap_id);
  f->dump_unsigned("issue_seq", issue_seq);
  f->dump_unsigned("migrate_seq", mseq);
}

std::list<Capability::Import> Capability::Import::generate_test_instances()
{
  std::list<Capability::Import> ls;
  ls.push_back(Import());
  ls.push_back(Import(1, 2, 3));
  return ls;
}
/*
 * Capability::revoke_info
 */

// 序列化一次回收前的状态，使恢复后仍能判断客户端可能持有哪些位。
void Capability::revoke_info::encode(ceph::buffer::list& bl) const
{
  // 版本二为单条历史记录标明兼容版本和长度。
  ENCODE_START(2, 2, bl)
  // 同时保存旧目标、当时的发送序号和最近签发序号，分别供确认与释放使用。
  encode(before, bl);
  encode(seq, bl);
  encode(last_issue, bl);
  ENCODE_FINISH(bl);
}

// 恢复一条回收历史，外层列表负责保留先后顺序。
void Capability::revoke_info::decode(ceph::buffer::list::const_iterator& bl)
{
  // 兼容没有长度头的早期记录。
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 先读位图，再分别还原更新确认和整项释放所用的序号。
  decode(before, bl);
  decode(seq, bl);
  decode(last_issue, bl);
  DECODE_FINISH(bl);
}

void Capability::revoke_info::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("before", before);
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("last_issue", last_issue);
}

std::list<Capability::revoke_info> Capability::revoke_info::generate_test_instances()
{
  std::list<Capability::revoke_info> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().before = 1;
  ls.back().seq = 2;
  ls.back().last_issue = 3;
  return ls;
}


/*
 * Capability
 */
// 将一个客户端在一个 inode 上的能力接入会话，并记录连接协商出的限制。
Capability::Capability(CInode *i, Session *s, uint64_t id) :
  // 会话链表通过内嵌节点直接定位这份能力。
  item_session_caps(this),
  // 用锁缓存中的专用节点反查依赖此能力的各个缓存。
  lock_caches(member_offset(MDLockCache, item_cap_lock_cache)),
  // 借用所属 inode 和会话，编号由创建方提供。
  inode(i), session(s), cap_id(id)
{
  // 只有关联会话时才能加入能力列表并取得有效代次。
  if (session) {
    // 新能力先放在队尾，出现重点需求或回收任务时再移到队首。
    session->touch_cap_bottom(this);
    // 记下创建时的会话代次，后续可识别会话失效前留下的能力。
    cap_gen = session->get_cap_gen();
    // 已过期会话中新建的能力也必须与当前代次错开。
    if (session->is_stale())
      --cap_gen; // not valid

    // 迁移等场景下会话可能还没有连接。
    auto& conn = session->get_connection();
    // 仅在有连接时按协商特性记录限制。
    if (conn) {
      // 客户端不懂内联数据时，后续对含内联数据的文件限制授权。
      if (!conn->has_feature(CEPH_FEATURE_MDS_INLINE_DATA))
	state |= STATE_NOINLINE;
      // 未协商新版布局时，不能假定客户端能识别存储池命名空间。
      if (!conn->has_feature(CEPH_FEATURE_FS_FILE_LAYOUT_V2))
	state |= STATE_NOPOOLNS;
      // 未协商配额特性时，后续跳过向该客户端推送配额。
      if (!conn->has_feature(CEPH_FEATURE_MDS_QUOTA))
	state |= STATE_NOQUOTA;
    }
  } else {
    // 无会话对象不参与代次比较。
    cap_gen = 0;
  }
}

// 从会话取得客户端编号，未绑定时返回负一。
client_t Capability::get_client() const
{
  return session ? session->get_client() : client_t(-1);
}

// 按客户端报告的保留位更新在途授权，返回本次确实收回的位。
int Capability::confirm_receipt(ceph_seq_t seq, unsigned caps) {
  // 先保留回报前仍在回收的位，避免把主动放弃的其他位也算进去。
  int was_revoking = revoking();
  // 命中最近发送序号时，客户端已看到最新目标。
  if (seq == last_sent) {
    // 旧历史已由本次报告覆盖，直接以报告值更新可能持有的集合。
    _revokes.clear();
    _issued = caps;
    // don't add bits
    // 目标只能缩小，不能把仍未交回的位重新授权。
    _pending &= caps;

    // if the revoking is not totally finished just add the
    // new revoking caps back.
    // 原来在回收且报告后仍有差额时，不能把这次确认视作全部完成。
    if (was_revoking && revoking()) {
      CInode *in = get_inode();
      dout(10) << "revocation is not totally finished yet on " << *in
               << ", the session " << *session << dendl;
      // 用收窄后的目标和当前两个序号重建一条历史。
      _revokes.emplace_back(_pending, last_sent, last_issue);
      // 未完成的回收仍需会话优先扫描。
      if (!is_notable())
        mark_notable();
    }
  } else {
    // can i forget any revocations?
    // 非最新回报只能淘汰序号严格早于它的历史，等号对应的记录仍有用。
    while (!_revokes.empty() && _revokes.front().seq < seq)
      _revokes.pop_front();
    // 若还有历史，较新的在途变化也要计入可能持有的范围。
    if (!_revokes.empty()) {
      // 只有队首恰好对应这次回报，才能用报告值替换该条旧位图。
      if (_revokes.front().seq == seq)
        _revokes.begin()->before = caps;
      // 用最新目标和所有剩余历史重算，避免旧回报抹去后续授权。
      calc_issued();
    } else {
      // seq < last_sent
      // 没有历史可供重算时，同时保留客户端报告位和之后发出的目标位。
      _issued = caps | _pending;
    }
  }

  // 从有差额变为无差额时才退出两条回收跟踪链。
  maybe_finish_revoking(was_revoking);
  // 调用方据此判断是否需要重新评估目录操作的锁缓存。
  return was_revoking & ~_issued; // return revoked
}

// 会话过期状态由会话维护，无会话时不作过期处理。
bool Capability::is_stale() const
{
  return session ? session->is_stale() : false;
}

// 比较能力记下的代次和当前会话代次，无会话时免检。
bool Capability::is_valid() const
{
  return !session || session->get_cap_gen() == cap_gen;
}

// 重新签发时可将旧能力对齐到当前会话代次。
void Capability::revalidate()
{
  // 代次不符才需读取会话，此时会话必定存在。
  if (!is_valid())
    cap_gen = session->get_cap_gen();
}

// 将需要优先处理的能力移到会话队首。
void Capability::mark_notable()
{
  // 先设置标记，让按标记提前停止的扫描能识别此项。
  state |= STATE_NOTABLE;
  // 复用原有链表节点调整顺序。
  session->touch_cap(this);
}

// 仅在三种重点跟踪理由都消失后将能力移回队尾。
void Capability::maybe_clear_notable()
{
  // 必须没有在途回收、客户端写范围和需重点跟踪的读写需求。
  if ((_issued == _pending) &&
      !is_clientwriteable() &&
      !is_wanted_notable(_wanted)) {
    // 只有已标记的能力才能执行降级。
    ceph_assert(is_notable());
    state &= ~STATE_NOTABLE;
    // 让会话的快速扫描可以在普通能力处停止。
    session->touch_cap_bottom(this);
  }
}

// 按新旧需求是否跨过读写门槛调整 inode 计数。
void Capability::set_wanted(int w) {
  CInode *in = get_inode();
  // 未绑定 inode 时仅保存需求位图。
  if (in) {
    // 首次出现重点需求时为该 inode 增加一项计数。
    if (!is_wanted_notable(_wanted) && is_wanted_notable(w)) {
      in->adjust_num_caps_notable(1);
      // 其他原因可能已将此能力移到队首，无需重复移动。
      if (!is_notable())
	mark_notable();
    // 失去最后一个重点需求位时扣减计数，即使仍有回收任务。
    } else if (is_wanted_notable(_wanted) && !is_wanted_notable(w)) {
      in->adjust_num_caps_notable(-1);
      // 此处检查读取的仍是旧需求，因此本次不会仅凭新需求清除标记。
      maybe_clear_notable();
    }
  }
  // 完成新旧值比较后才覆盖需求位图。
  _wanted = w;
}

// 编码能力自身的更新状态，和跨 MDS 导出的快照使用不同格式。
void Capability::encode(ceph::buffer::list& bl) const
{
  // 版本二记录从最近发送序号和签发时间开始。
  ENCODE_START(2, 2, bl)
  encode(last_sent, bl);
  encode(last_issue_stamp, bl);

  // 保存需求、目标及有序回收历史，省去可由后两者重算的持有位图。
  encode(_wanted, bl);
  encode(_pending, bl);
  encode(_revokes, bl);
  ENCODE_FINISH(bl);
}

// 恢复能力更新状态，所属 inode 和会话沿用对象原有绑定。
void Capability::decode(ceph::buffer::list::const_iterator &bl)
{
  // 按版本读取结构头，再恢复发送进度和时间。
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl)
  decode(last_sent, bl);
  decode(last_issue_stamp, bl);

  // 先读入临时值，保留旧需求供计数调整时比较。
  __u32 tmp_wanted;
  decode(tmp_wanted, bl);
  // 走正常需求变更路径，同步已绑定 inode 的统计。
  set_wanted(tmp_wanted);
  // 目标与回收历史必须一起读完才能推算可能持有的位。
  decode(_pending, bl);
  decode(_revokes, bl);
  DECODE_FINISH(bl);
  
  // 结构解码完成后再合并尚未确认的旧授权。
  calc_issued();
}

void Capability::dump(ceph::Formatter *f) const
{
  if (inode)
    f->dump_stream("ino") << inode->ino();
  f->dump_unsigned("last_sent", last_sent);
  f->dump_stream("last_issue_stamp") << last_issue_stamp;
  f->dump_stream("wanted") << ccap_string(_wanted);
  f->dump_stream("pending") << ccap_string(_pending);

  f->open_array_section("revokes");
  for (const auto &r : _revokes) {
    f->open_object_section("revoke");
    r.dump(f);
    f->close_section();
  }
  f->close_section();
}

std::list<Capability> Capability::generate_test_instances()
{
  std::list<Capability> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().last_sent = 11;
  ls.back().last_issue_stamp = utime_t(12, 13);
  ls.back().set_wanted(14);
  ls.back()._pending = 15;
  {
    auto &r = ls.back()._revokes.emplace_back();
    r.before = 16;
    r.seq = 17;
    r.last_issue = 18;
  }
  {
    auto &r = ls.back()._revokes.emplace_back();
    r.before = 19;
    r.seq = 20;
    r.last_issue = 21;
  }
  return ls;
}

// 将能力对象的分配计入 MDS 缓存对象内存池。
MEMPOOL_DEFINE_OBJECT_FACTORY(Capability, co_cap, mds_co);
