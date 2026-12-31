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

#include "CInode.h"

#include <string>

#include "CDir.h"
#include "CDentry.h"
#include "BatchOp.h"
#include "SnapRealm.h"

#include "MDSRank.h"
#include "MDCache.h"
#include "MDLog.h"
#include "Locker.h"
#include "Mutation.h"
#include "MDBalancer.h"
#include "cephfs_features.h" // for CEPHFS_FEATURE_REPLY_ENCODING

#include "events/EUpdate.h"

#include "osdc/Objecter.h"

#include "snap.h"

#include "LogSegment.h"

#include "common/Clock.h"
#include "common/ceph_json.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "global/global_context.h"
#include "include/denc.h"
#include "include/denc_contiguous.h"
#include "include/ceph_assert.h"
#include "include/cephfs/json.h"
#include "include/int_types.h"
#include "include/random.h" // for ceph::util::generate_random_number()

#include "mds/MDSContinuation.h"
#include "mds/InoTable.h"
#include "osdc/Objecter.h"

#include "messages/MClientCaps.h"
#include "messages/MClientReply.h" // for struct InodeStat

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mdcache->mds->get_nodeid() << ".cache.ino(" << ino() << ") "

using namespace std;
using ceph::encode_contiguous;
using ceph::raw_bytes;

// 把单个池的反向路径更新组装进对象操作，提交由调用方负责。
void CInodeCommitOperation::update(ObjectOperation &op, inode_backtrace_t &bt) {
  using ceph::encode;

  // 沿用本次写回的优先级，允许目标对象已经存在。
  op.priority = priority;
  op.create(false);

  bufferlist parent_bl;
  // 将祖先链和池信息一起写入 parent 属性。
  encode(bt, parent_bl);
  op.setxattr("parent", parent_bl);

  // for the old pool there is no need to update the layout and symlink
  // 仅需指向新池的操作到此结束，保留对象原有布局。
  if (!update_layout_symlink)
    return;

  bufferlist layout_bl;
  // 按准备操作时保存的特性位编码布局。
  encode(_layout, layout_bl, _features);
  op.setxattr("layout", layout_bl);

  // 空目标不会删除已有的 symlink 属性，非空时才把借用的路径编码进操作。
  if (!_symlink.empty()) {
    bufferlist symlink_bl;
    encode(_symlink, symlink_bl);
    op.setxattr("symlink", symlink_bl);
  }
}

// 基类取得 mds_lock 后分派完成事件，停机时丢弃，遭屏蔽或超时则触发 MDS 重启。
class CInodeIOContext : public MDSIOContextBase
{
protected:
  // 这里只保存裸指针，异步期间须由外层维持 inode 的生命期。
  CInode *in;
  // 回调归属与该缓存对象所在的 rank 一致。
  MDSRank *get_mds() override {return in->mdcache->mds;}
public:
  // 后续取 rank 要解引用 inode，构造时拒绝空指针。
  explicit CInodeIOContext(CInode *in_) : in(in_) {
    ceph_assert(in != NULL);
  }
};

// 未投影快照域用独立哨兵表示，空指针另表示合并掉现有域。
sr_t* const CInode::projected_inode::UNDEF_SRNODE = (sr_t*)(unsigned long)-1;

// 静默锁协调暂停修改，版本锁协调同一 inode 上的版本推进。
const LockType CInode::quiescelock_type(CEPH_LOCK_IQUIESCE);
const LockType CInode::versionlock_type(CEPH_LOCK_IVERSION);
// 权属、链接数和目录分片树分别同步，避免把各字段当作同一份锁状态。
const LockType CInode::authlock_type(CEPH_LOCK_IAUTH);
const LockType CInode::linklock_type(CEPH_LOCK_ILINK);
const LockType CInode::dirfragtreelock_type(CEPH_LOCK_IDFT);
// 文件锁也承载目录直属统计，扩展属性另行同步。
const LockType CInode::filelock_type(CEPH_LOCK_IFILE);
const LockType CInode::xattrlock_type(CEPH_LOCK_IXATTR);
// 快照域与递归统计各有锁，后者可由多个分片分别累积。
const LockType CInode::snaplock_type(CEPH_LOCK_ISNAP);
const LockType CInode::nestlock_type(CEPH_LOCK_INEST);
// 文件范围锁记录与目录布局等策略使用不同的锁类型。
const LockType CInode::flocklock_type(CEPH_LOCK_IFLOCK);
const LockType CInode::policylock_type(CEPH_LOCK_IPOLICY);

// 销毁前拆除从属缓存，并核对仍需此对象的工作都已退出。
CInode::~CInode() {
  // 逐片解除目录引用，再处理快照域关系和文件锁记录。
  close_dirfrags();
  close_snaprealm();
  clear_file_locks();
  // 投影域、需跟踪的能力及迁移计数都必须已由各自路径结清。
  ceph_assert(num_projected_srnodes == 0);
  ceph_assert(num_caps_notable == 0);
  ceph_assert(num_subtree_roots == 0);
  ceph_assert(num_exporting_dirs == 0);
  // 批处理队列不能再持有等待此 inode 的操作。
  ceph_assert(batch_ops.empty());
}

std::string_view CInode::pin_name(int p) const
{
  switch (p) {
    case PIN_DIRFRAG: return "dirfrag";
    case PIN_CAPS: return "caps";
    case PIN_IMPORTING: return "importing";
    case PIN_OPENINGDIR: return "openingdir";
    case PIN_REMOTEPARENT: return "remoteparent";
    case PIN_BATCHOPENJOURNAL: return "batchopenjournal";
    case PIN_SCATTERED: return "scattered";
    case PIN_STICKYDIRS: return "stickydirs";
      //case PIN_PURGING: return "purging";
    case PIN_FREEZING: return "freezing";
    case PIN_FROZEN: return "frozen";
    case PIN_IMPORTINGCAPS: return "importingcaps";
    case PIN_EXPORTINGCAPS: return "exportingcaps";
    case PIN_PASTSNAPPARENT: return "pastsnapparent";
    case PIN_OPENINGSNAPPARENTS: return "openingsnapparents";
    case PIN_TRUNCATING: return "truncating";
    case PIN_STRAY: return "stray";
    case PIN_NEEDSNAPFLUSH: return "needsnapflush";
    case PIN_DIRTYRSTAT: return "dirtyrstat";
    case PIN_DIRTYPARENT: return "dirtyparent";
    case PIN_DIRWAITER: return "dirwaiter";
    default: return generic_pin_name(p);
  }
}

//int cinode_pins[CINODE_NUM_PINS];  // counts
ostream& CInode::print_db_line_prefix(ostream& out) const
{
  return out << ceph_clock_now() << " mds." << mdcache->mds->get_nodeid() << ".cache.ino(" << ino() << ") ";
}

/*
 * write caps and lock ids
 */
// 按锁列出可能让客户端修改对应字段的能力位。
struct cinode_lock_info_t cinode_lock_info[] = {
  { CEPH_LOCK_IFILE, CEPH_CAP_ANY_FILE_WR },
  { CEPH_LOCK_IAUTH, CEPH_CAP_AUTH_EXCL },
  { CEPH_LOCK_ILINK, CEPH_CAP_LINK_EXCL },
  { CEPH_LOCK_IXATTR, CEPH_CAP_XATTR_EXCL },
};
// 快照写回收尾按此长度逐锁归还写锁。
int num_cinode_locks = sizeof(cinode_lock_info) / sizeof(cinode_lock_info[0]);

ostream& operator<<(ostream& out, const CInode& in)
{
  string path;
  in.make_trimmed_path_string(path);

  out << "[inode " << in.ino();
  out << " [" 
      << (in.is_multiversion() ? "...":"")
      << in.first << "," << in.last << "]";
  out << " " << path << (in.is_dir() ? "/":"");

  if (in.is_auth()) {
    out << " auth";
    if (in.is_replicated()) 
      out << in.get_replicas();
  } else {
    mds_authority_t a = in.authority();
    out << " rep@" << a.first;
    if (a.second != CDIR_AUTH_UNKNOWN)
      out << "," << a.second;
    out << "." << in.get_replica_nonce();
  }

  if (in.is_symlink())
    out << " symlink='" << in.symlink << "'";
  if (in.is_dir() && !in.dirfragtree.empty())
    out << " " << in.dirfragtree;
  
  out << " v" << in.get_version();
  if (in.get_projected_version() > in.get_version())
    out << " pv" << in.get_projected_version();

  if (in.get_num_auth_pins()) {
    out << " ap=" << in.get_num_auth_pins();
#ifdef MDS_AUTHPIN_SET
    in.print_authpin_set(out);
#endif
  }

  if (in.snaprealm)
    out << " sr=" << in.snaprealm;

  if (in.state_test(CInode::STATE_AMBIGUOUSAUTH)) out << " AMBIGAUTH";
  if (in.state_test(CInode::STATE_NEEDSRECOVER)) out << " NEEDSRECOVER";
  if (in.state_test(CInode::STATE_RECOVERING)) out << " RECOVERING";
  if (in.state_test(CInode::STATE_DIRTYPARENT)) out << " DIRTYPARENT";
  if (in.state_test(CInode::STATE_MISSINGOBJS)) out << " MISSINGOBJS";
  if (in.is_ephemeral_dist()) out << " DISTEPHEMERALPIN";
  if (in.is_ephemeral_rand()) out << " RANDEPHEMERALPIN";
  if (in.is_freezing_inode()) out << " FREEZING=" << in.auth_pin_freeze_allowance;
  if (in.is_frozen_inode()) out << " FROZEN";
  if (in.is_frozen_auth_pin()) out << " FROZEN_AUTHPIN";

  const auto& pi = in.get_projected_inode();
  if (pi->is_truncating())
    out << " truncating(" << pi->truncate_from << " to " << pi->truncate_size << ")";

  if (in.is_dir()) {
    out << " " << in.get_inode()->dirstat;
    if (g_conf()->mds_debug_scatterstat && in.is_projected()) {
      out << "->" << pi->dirstat;
    }
  } else {
    out << " s=" << in.get_inode()->size;
    if (in.get_inode()->nlink != 1)
      out << " nl=" << in.get_inode()->nlink;
  }

  // rstat
  out << " " << in.get_inode()->rstat;
  if (!(in.get_inode()->rstat == in.get_inode()->accounted_rstat))
    out << "/" << in.get_inode()->accounted_rstat;
  if (g_conf()->mds_debug_scatterstat && in.is_projected()) {
    out << "->" << pi->rstat;
    if (!(pi->rstat == pi->accounted_rstat))
      out << "/" << pi->accounted_rstat;
  }

  if (in.is_any_old_inodes()) {
    out << " old_inodes=" << in.get_old_inodes()->size();
  }

  if (!in.client_need_snapflush.empty())
    out << " need_snapflush=" << in.client_need_snapflush;

  // locks
  if (!in.authlock.is_sync_and_unlocked())
    out << " " << in.authlock;
  if (!in.linklock.is_sync_and_unlocked())
    out << " " << in.linklock;
  if (in.get_inode()->is_dir()) {
    if (!in.dirfragtreelock.is_sync_and_unlocked())
      out << " " << in.dirfragtreelock;
    if (!in.snaplock.is_sync_and_unlocked())
      out << " " << in.snaplock;
    if (!in.nestlock.is_sync_and_unlocked())
      out << " " << in.nestlock;
    if (!in.policylock.is_sync_and_unlocked())
      out << " " << in.policylock;
  } else  {
    if (!in.flocklock.is_sync_and_unlocked())
      out << " " << in.flocklock;
  }
  if (!in.filelock.is_sync_and_unlocked())
    out << " " << in.filelock;
  if (!in.xattrlock.is_sync_and_unlocked())
    out << " " << in.xattrlock;
  if (in.versionlock.is_locked())
    out << " " << in.versionlock;
  if (in.quiescelock.is_locked())
    out << " " << in.quiescelock;

  // hack: spit out crap on which clients have caps
  if (in.get_inode()->client_ranges.size())
    out << " cr=" << in.get_inode()->client_ranges;

  if (!in.get_client_caps().empty()) {
    out << " caps={";
    bool first = true;
    for (const auto &p : in.get_client_caps()) {
      if (!first) out << ",";
      out << p.first << "="
	  << ccap_string(p.second.pending());
      if (p.second.issued() != p.second.pending())
	out << "/" << ccap_string(p.second.issued());
      out << "/" << ccap_string(p.second.wanted())
	  << "@" << p.second.get_last_seq();
      first = false;
    }
    out << "}";
    if (in.get_loner() >= 0 || in.get_wanted_loner() >= 0) {
      out << ",l=" << in.get_loner();
      if (in.get_loner() != in.get_wanted_loner())
	out << "(" << in.get_wanted_loner() << ")";
    }
  }
  if (!in.get_mds_caps_wanted().empty()) {
    out << " mcw={";
    bool first = true;
    for (const auto &p : in.get_mds_caps_wanted()) {
      if (!first)
	out << ',';
      out << p.first << '=' << ccap_string(p.second);
      first = false;
    }
    out << '}';
  }

  if (in.get_num_ref()) {
    out << " |";
    in.print_pin_set(out);
  }

  if (in.get_inode()->export_pin != MDS_RANK_NONE) {
    out << " export_pin=" << in.get_inode()->export_pin;
  }
  if (in.state_test(CInode::STATE_DISTEPHEMERALPIN)) {
    out << " distepin";
  }
  if (in.state_test(CInode::STATE_RANDEPHEMERALPIN)) {
    out << " randepin";
  }
  if (in.get_inode()->get_quiesce_block()) {
    out << " qblock";
  }
  if (in.get_inode()->optmetadata.size() > 0) {
    out << " " << in.get_inode()->optmetadata;
  }

  out << " " << &in;
  out << "]";
  return out;
}

// 为缓存中的一个快照区间建立独立的队列节点和锁实例。
CInode::CInode(MDCache *c, bool auth, snapid_t f, snapid_t l) :
    // 首尾快照号限定该版本覆盖的区间。
    mdcache(c), first(f), last(l),
    // 脏元数据、客户端能力和打开文件可同时挂在不同链表上。
    item_dirty(this),
    item_caps(this),
    item_open_file(this),
    // 反向路径与三种分散锁的待写回状态分别跟踪。
    item_dirty_parent(this),
    item_dirty_dirfrag_dir(this),
    item_dirty_dirfrag_nest(this),
    item_dirty_dirfrag_dirfragtree(this),
    // Locker 用此节点排队等待旧版本的客户端快照刷回。
    item_to_flush(this),
    // 访问热度按缓存配置的速率衰减。
    pop(c->decayrate),
    // 每把锁都能反查所属 inode，锁类型决定其状态机。
    quiescelock(this, &quiescelock_type),
    versionlock(this, &versionlock_type),
    authlock(this, &authlock_type),
    linklock(this, &linklock_type),
    dirfragtreelock(this, &dirfragtreelock_type),
    filelock(this, &filelock_type),
    xattrlock(this, &xattrlock_type),
    snaplock(this, &snaplock_type),
    nestlock(this, &nestlock_type),
    flocklock(this, &flocklock_type),
    policylock(this, &policylock_type)
{
  // 副本构造时不设置本地权威标志。
  if (auth)
    state_set(STATE_AUTH);
}

void CInode::print(ostream& out) const
{
  out << *this;
}

// 在头版本按快照号登记尚需回传快照数据的客户端。
void CInode::add_need_snapflush(CInode *snapin, snapid_t snapid, client_t client)
{
  dout(10) << __func__ << " client." << client << " snapid " << snapid << " on " << snapin << dendl;

  // 第一笔待刷记录同时固定头版本的缓存和权威归属。
  if (client_need_snapflush.empty()) {
    get(CInode::PIN_NEEDSNAPFLUSH);

    // FIXME: this is non-optimal, as we'll block freezes/migrations for potentially
    // long periods waiting for clients to flush their snaps.
    auth_pin(this);   // pin head get_inode()->..
  }

  auto &clients = client_need_snapflush[snapid];
  // 同一快照的客户端共享一次旧版本权威固定。
  if (clients.empty())
    // 每个快照号独立固定一次，即使几个快照共用同一旧 inode。
    snapin->auth_pin(this);  // ...and pin snapped/old inode!
  
  // 集合去重，重复登记不会增加待完成数。
  clients.insert(client);
}

// 按快照和客户端配对撤销待刷登记，移除记录本身不代表日志写完。
void CInode::remove_need_snapflush(CInode *snapin, snapid_t snapid, client_t client)
{
  dout(10) << __func__ << " client." << client << " snapid " << snapid << " on " << snapin << dendl;
  auto it = client_need_snapflush.find(snapid);
  // 快照已清空时没有可释放的引用。
  if (it == client_need_snapflush.end()) {
    dout(10) << " snapid not found" << dendl;
    return;
  }
  size_t n = it->second.erase(client);
  // 该客户端不在集合中时也不能扣减固定计数。
  if (n == 0) {
    dout(10) << " client not found" << dendl;
    return;
  }
  // 最后一个客户端完成后才释放这个快照对应的旧版本。
  if (it->second.empty()) {
    client_need_snapflush.erase(it);
    snapin->auth_unpin(this);

    // 待刷表清空即可解除头版本固定，旧版本的刷回仍可能在途。
    if (client_need_snapflush.empty()) {
      put(CInode::PIN_NEEDSNAPFLUSH);
      auth_unpin(this);
    }
  }
}

// 写时复制拆分区间后，分别返回新旧两段是否仍需刷回。
pair<bool,bool> CInode::split_need_snapflush(CInode *cowin, CInode *in)
{
  dout(10) << __func__ << " [" << cowin->first << "," << cowin->last << "] for " << *cowin << dendl;
  bool cowin_need_flush = false;
  bool orig_need_flush = false;
  // 从新副本的首个快照起，只迁移原版本新下界以前的记录。
  auto it = client_need_snapflush.lower_bound(cowin->first);
  while (it != client_need_snapflush.end() && it->first < in->first) {
    ceph_assert(!it->second.empty());
    // 落在副本区间的记录改由副本承担权威固定。
    if (cowin->last >= it->first) {
      cowin->auth_pin(this);
      cowin_need_flush = true;
      ++it;
    } else {
      // 两个区间之间的空洞已无对应版本，删除后接着检查下一项。
      it = client_need_snapflush.erase(it);
    }
    // 每条移走或删除的记录都要归还原版本的一次固定。
    in->auth_unpin(this);
  }

  // 有序表中下一项若仍在原区间内，就无需继续扫描。
  if (it != client_need_snapflush.end() && it->first <= in->last)
    orig_need_flush = true;

  return make_pair(cowin_need_flush, orig_need_flush);
}

// 把尚未向上汇总的递归统计挂到投影父目录。
void CInode::mark_dirty_rstat()
{
  // 重复修改共享一个脏引用和一个链表节点。
  if (!state_test(STATE_DIRTYRSTAT)) {
    dout(10) << __func__ << dendl;
    state_set(STATE_DIRTYRSTAT);
    get(PIN_DIRTYRSTAT);
    // 重命名在途时应按预期生效的父目录归集增量。
    CDentry *pdn = get_projected_parent_dn();
    if (pdn->is_auth()) {
      CDir *pdir = pdn->dir;
      // 先让父分片能找到子项，再通知 Locker 推进递归统计锁。
      pdir->dirty_rstat_inodes.push_back(&dirty_rstat_item);
      mdcache->mds->locker->mark_updated_scatterlock(&pdir->inode->nestlock);
    } else {
      // under cross-MDS rename.
      // DIRTYRSTAT flag will get cleared when rename finishes
      // 非权威父项仅允许出现在归属未决的过渡期。
      ceph_assert(state_test(STATE_AMBIGUOUSAUTH));
    }
  }
}
// 撤掉递归统计的脏标志、缓存引用和父分片队列成员。
void CInode::clear_dirty_rstat()
{
  // 未标脏时没有对应引用，重复清理不会再次扣减。
  if (state_test(STATE_DIRTYRSTAT)) {
    dout(10) << __func__ << dendl;
    state_clear(STATE_DIRTYRSTAT);
    put(PIN_DIRTYRSTAT);
    dirty_rstat_item.remove_myself();
  }
}

// 为一次元数据变更准备可写版本，后来的变更接续队尾状态。
CInode::projected_inode CInode::project_inode(const MutationRef& mut,
					      bool xattr, bool snap)
{
  // 同一变更再次访问时复用投影，不能在这里临时追加属性或快照副本。
  if (mut && mut->is_projected(this)) {
    ceph_assert(!xattr && !snap);
    // 只返回可写 inode，调用者不会再拿到新的属性映射。
    auto _inode = std::const_pointer_cast<mempool_inode>(projected_nodes.back().inode);
    return projected_inode(std::move(_inode), xattr_map_ptr());
  }

  // 从最新投影复制，避免覆盖前一笔尚未应用的修改。
  auto pi = allocate_inode(*get_projected_inode());

  // 把积压的巡检时间和版本带入本次写回，随后释放可回收的辅助状态。
  if (scrub_infop && scrub_infop->last_scrub_dirty) {
    pi->last_scrub_stamp = scrub_infop->last_scrub_stamp;
    pi->last_scrub_version = scrub_infop->last_scrub_version;
    scrub_infop->last_scrub_dirty = false;
    scrub_maybe_delete_info();
  }

  const auto& ox = get_projected_xattrs();
  xattr_map_ptr px;
  // 仅写扩展属性时复制映射，普通投影可共享旧映射。
  if (xattr) {
    px = allocate_xattr_map();
    if (ox)
      *px = *ox;
  }

  sr_t* ps = projected_inode::UNDEF_SRNODE;
  // 需要修改快照域时才分配独立节点并计入待应用数。
  if (snap) {
    ps = prepare_new_srnode(0);
    ++num_projected_srnodes;
  }

  // 队尾保存完整视图，调用者只拿到请求写入的属性副本。
  projected_nodes.emplace_back(pi, xattr ? px : ox , ps);
  // 有变更对象时登记 inode，供其应用阶段按序取回。
  if (mut)
    mut->add_projected_node(this);
  dout(15) << __func__ << " " << pi->ino << dendl;
  return projected_inode(std::move(pi), std::move(px), ps);
}

// for quarantine inode on replica
// 仅应用队首 inode 并撤销变更登记，适用于无需登记日志段脏项的副本。
void CInode::pop_and_apply_projected_inode(const MutationRef& mut)
{
  // 从队首消费已轮到应用的版本，队尾可能还有更新的操作。
  auto front = std::move(projected_nodes.front());
  projected_nodes.pop_front();
  mut->remove_projected_node(this);
  reset_inode(std::move(front.inode));
}

// 按日志顺序应用最早的投影，把后续写回责任交给对应日志段。
void CInode::pop_and_dirty_projected_inode(LogSegmentRef const& ls, const MutationRef& mut)
{
  ceph_assert(!projected_nodes.empty());

  // 出队前比较投影与当前扩展属性中的均衡范围。
  bool bal_rank_mask_updated = get_bal_rank_mask_from_xattrs(true) != get_bal_rank_mask_from_xattrs(false);

  // 取出队首后保留其余投影，不能把整个队列一并清空。
  auto front = std::move(projected_nodes.front());
  dout(15) << __func__ << " v" << front.inode->version << dendl;

  projected_nodes.pop_front();
  // 显式传入变更时由这里移除登记。
  if (mut)
    mut->remove_projected_node(this);

  // 替换当前值前辨别换池与目录放置策略变化。
  bool pool_updated = get_inode()->layout.pool_id != front.inode->layout.pool_id;
  bool pin_updated = (get_inode()->export_pin != front.inode->export_pin) ||
		     (get_inode()->get_ephemeral_distributed_pin() !=
		      front.inode->get_ephemeral_distributed_pin());

  reset_inode(std::move(front.inode));
  // 共享同一映射时无需替换扩展属性。
  if (front.xattrs != get_xattrs())
    reset_xattrs(std::move(front.xattrs));

  // 跳过未改动或已提前应用的域，防止重复消费节点。
  if (front.snapnode != projected_inode::UNDEF_SRNODE) {
    --num_projected_srnodes;
    pop_projected_snaprealm(front.snapnode, false);
  }

  // 登记 inode 写回，反向路径有更新时再单独跟踪父链。
  mark_dirty(ls);
  if (get_inode()->is_backtrace_updated())
    mark_dirty_parent(ls, pool_updated);

  // 放置约束发生变化时重新评估已有分片。
  if (pin_updated || bal_rank_mask_updated)
    maybe_export_pin(true);
}

// 复制最近的快照域状态，首次建域则补齐继承边界。
sr_t *CInode::prepare_new_srnode(snapid_t snapid)
{
  const sr_t *cur_srnode = get_projected_srnode();
  sr_t *new_srnode;

  if (cur_srnode) {
    new_srnode = new sr_t(*cur_srnode);
  } else {
    // 零表示未指定创建序号，取全局域当前最新值。
    if (snapid == 0)
      snapid = mdcache->get_global_snaprealm()->get_newest_seq();
    new_srnode = new sr_t();
    new_srnode->seq = snapid;
    new_srnode->created = snapid;
    // 从最老可见快照起继承父域，并延续原有变更计数。
    new_srnode->current_parent_since = get_oldest_snap();
    SnapRealm *sr = find_snaprealm();
    dout(20) << __func__ << ": inheriting change_attr from " << *sr
             << dendl;
    new_srnode->change_attr = sr->srnode.change_attr;
  }
  return new_srnode;
}

// 由新向旧找最近一次显式投影，包含明确撤销域的空值。
const sr_t *CInode::get_projected_srnode() const {
  if (num_projected_srnodes > 0) {
    for (auto it = projected_nodes.rbegin(); it != projected_nodes.rend(); ++it)
      if (it->snapnode != projected_inode::UNDEF_SRNODE)
	return it->snapnode;
  }
  // 没有覆盖时回退到已应用的本地域。
  if (snaprealm)
    return &snaprealm->srnode;
  else
    return NULL;
}

// 将快照域修改附加到队尾，每个投影只能登记一次。
void CInode::project_snaprealm(sr_t *new_srnode)
{
  dout(10) << __func__ << " " << new_srnode << dendl;
  // 哨兵和空指针含义不同，已安排撤销的投影也不能被覆盖。
  ceph_assert(projected_nodes.back().snapnode == projected_inode::UNDEF_SRNODE);
  projected_nodes.back().snapnode = new_srnode;
  ++num_projected_srnodes;
}

// 非目录改用全局域时暂存原父域的起始快照。
void CInode::mark_snaprealm_global(sr_t *new_srnode)
{
  ceph_assert(!is_dir());
  // 'last_destroyed' is no longer used, use it to store origin 'current_parent_since'
  new_srnode->last_destroyed = new_srnode->current_parent_since;
  // 新的继承范围从当前全局序号之后开始。
  new_srnode->current_parent_since = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
  new_srnode->mark_parent_global();
}

// 恢复原父域边界并把域序号推进到全局进度。
void CInode::clear_snaprealm_global(sr_t *new_srnode)
{
  // restore 'current_parent_since'
  new_srnode->current_parent_since = new_srnode->last_destroyed;
  new_srnode->last_destroyed = 0;
  new_srnode->seq = mdcache->get_global_snaprealm()->get_newest_seq();
  new_srnode->clear_parent_global();
}

// 判断后续变更将看到的父域类型。
bool CInode::is_projected_snaprealm_global() const
{
  const sr_t *srnode = get_projected_srnode();
  if (srnode && srnode->is_parent_global())
    return true;
  return false;
}

// 在可写域副本中记录换父之前仍可见的快照。
void CInode::project_snaprealm_past_parent(SnapRealm *newparent)
{
  sr_t *new_snap = project_snaprealm();
  record_snaprealm_past_parent(new_snap, newparent);
}


/* if newparent != parent, add parent to past_parents
 if parent DNE, we need to find what the parent actually is and fill that in */
// 切换普通父域时保存旧父域贡献的历史快照。
void CInode::record_snaprealm_past_parent(sr_t *new_snap, SnapRealm *newparent)
{
  ceph_assert(!new_snap->is_parent_global());
  SnapRealm *oldparent;
  // 没有独立域时从祖先查找，否则取本地域的直接父域。
  if (!snaprealm) {
    oldparent = find_snaprealm();
  } else {
    oldparent = snaprealm->parent;
  }

  // 同域移动不切断现有继承区间。
  if (newparent != oldparent) {
    snapid_t oldparentseq = oldparent->get_newest_seq();
    // 旧域序号覆盖继承起点时才有历史需要检查。
    if (oldparentseq + 1 > new_snap->current_parent_since) {
      // copy old parent's snaps
      const set<snapid_t>& snaps = oldparent->get_snaps();
      // 排除挂入该父域之前的快照。
      auto p = snaps.lower_bound(new_snap->current_parent_since);
      if (p != snaps.end())
	new_snap->past_parent_snaps.insert(p, snaps.end());
      // 本域序号不能落后于已纳入的旧父域。
      if (oldparentseq > new_snap->seq)
	new_snap->seq = oldparentseq;
    }
    // 新父域只贡献切换之后的快照。
    new_snap->current_parent_since = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
  }
}

// 全局父域下按硬链接各自的有效期补录快照。
void CInode::record_snaprealm_parent_dentry(sr_t *new_snap, SnapRealm *oldparent,
					    CDentry *dn, bool primary_dn)
{
  ceph_assert(new_snap->is_parent_global());

  // 未提供旧域时从该目录项所在目录查找。
  if (!oldparent)
    oldparent = dn->get_dir()->inode->find_snaprealm();
  auto& snaps = oldparent->get_snaps();

  // 次链接只从自身出现时开始贡献快照。
  if (!primary_dn) {
    auto p = snaps.lower_bound(dn->first);
    if (p != snaps.end())
      new_snap->past_parent_snaps.insert(p, snaps.end());
  } else {
    // 'last_destroyed' is used as 'current_parent_since'
    // 主链接使用切入全局域时暂存的继承起点。
    auto p = snaps.lower_bound(new_snap->last_destroyed);
    if (p != snaps.end())
      new_snap->past_parent_snaps.insert(p, snaps.end());
    // 已记录的主链接区间不再参与下一轮收集。
    new_snap->last_destroyed = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
  }
}

// 允许先应用队首快照域，保留同一投影的其余字段。
void CInode::early_pop_projected_snaprealm()
{
  ceph_assert(!projected_nodes.empty());
  if (projected_nodes.front().snapnode != projected_inode::UNDEF_SRNODE) {
    pop_projected_snaprealm(projected_nodes.front().snapnode, true);
    // 恢复哨兵，常规出队时不再释放同一个节点。
    projected_nodes.front().snapnode = projected_inode::UNDEF_SRNODE;
    --num_projected_srnodes;
  }
}

// 消费投影节点，提前应用和正常出队共用同一套域变更。
void CInode::pop_projected_snaprealm(sr_t *next_snaprealm, bool early)
{
  if (next_snaprealm) {
    dout(10) << __func__ << (early ? " (early) " : " ")
	     << next_snaprealm << " seq " << next_snaprealm->seq << dendl;
    // 首次取得独立域时先建立内存中的父子关系。
    if (!snaprealm)
      open_snaprealm();

    auto old_flags = snaprealm->srnode.flags;
    // 接管内容后释放投影副本。
    snaprealm->srnode = *next_snaprealm;
    delete next_snaprealm;

    // 全局父域标志翻转才需要重新选择父域。
    if ((snaprealm->srnode.flags ^ old_flags) & sr_t::PARENT_GLOBAL) {
      snaprealm->adjust_parent();
    }

    if (snaprealm->parent)
      dout(10) << " realm " << *snaprealm << " parent " << *snaprealm->parent << dendl;
  } else {
    dout(10) << __func__ << (early ? " (early) null" : " null") << dendl;
    ceph_assert(snaprealm);
    // 显式空投影要求将已有域合并出去。
    snaprealm->merge_to(NULL);
  }
}


// ====== CInode =======

// dirfrags

// 共享只读空值供尚未装入实际元数据的存储对象使用。
InodeStoreBase::inode_const_ptr InodeStoreBase::empty_inode = InodeStoreBase::allocate_inode();

// 按目录布局指定的算法散列目录项名字节。
__u32 InodeStoreBase::hash_dentry_name(std::string_view dn)
{
  int which = inode->dir_layout.dl_dir_hash;
  // 布局未指定算法时沿用 Linux 字符串散列。
  if (!which)
    which = CEPH_STR_HASH_LINUX;
  // 算法编号必须受支持，散列输入按字节长度传递。
  ceph_assert(ceph_str_hash_valid(which));
  return ceph_str_hash(which, dn.data(), dn.length());
}

// 将名字映射到分片树当前的叶子。
frag_t InodeStoreBase::pick_dirfrag(std::string_view dn)
{
  // 未分裂目录只有根片，可省去散列计算。
  if (dirfragtree.empty())
    return frag_t();          // avoid the string hash if we can.

  __u32 h = hash_dentry_name(dn);
  return dirfragtree[h];
}

// 同时报告目标范围是否被覆盖及其中已打开的分片。
std::pair<bool, std::vector<CDir*>> CInode::get_dirfrags_under(frag_t fg)
{
  std::pair<bool, std::vector<CDir*>> result;
  auto& all = result.first;
  auto& dirs = result.second;
  all = false;
  
  // 精确命中时单个分片就覆盖整个范围。
  if (auto it = dirfrags.find(fg); it != dirfrags.end()){
    all = true;
    dirs.push_back(it->second);
    return result;
  }
  
  int total = 0;
  // 遍历缓存中的分片，按前缀关系区分祖先与子片。
  for(auto &[_fg, _dir] : dirfrags){
    // frag_t.bits() can indicate the depth of the partition in the directory tree
    // e.g. 
    // 01*  : bit = 2, on the second floor
    // *
    // 0*      1*
    // 00* 01* 10* 11*     -- > level 2, bit = 2
    // so fragA.bits > fragB.bits means fragA is deeper than fragB

    if (fg.bits() >= _fg.bits()) {
      // 已打开的祖先也表示完整覆盖，但不会作为子片加入结果。
      if (_fg.contains(fg)) {
	all = true;
	return result;
      }
    } else {
      // 仅累加目标前缀以内的子片。
      if (fg.contains(_fg)) {
	dirs.push_back(_dir);
	// we can calculate how many sub slices a slice can be divided into
	// frag_t(*) can be divided into two frags belonging to the first layer(0* 1*)
	//           or 2^2 frags belonging to the second layer(00* 01* 10* 11*)
	//           or (1 << (24 - frag_t(*).bits)) frags belonging to the 24th level
	// 散列空间为 24 位，剩余位数决定子片覆盖的槽数。
	total += 1 << (24 - _fg.bits());
      }
    }
  }

  // we convert all the frags into the frags of 24th layer to calculate whether all the frags are included in the memory cache
  // 子片覆盖量等于目标容量才算齐全。
  all = ((1<<(24-fg.bits())) == total);
  return result;
}

// 检查已打开的分片是否仍与当前树的叶子对齐。
void CInode::verify_dirfrags()
{
  bool bad = false;
  for (const auto &p : dirfrags) {
    if (!dirfragtree.is_leaf(p.first)) {
      dout(0) << "have open dirfrag " << p.first << " but not leaf in " << dirfragtree
	      << ": " << *p.second << dendl;
      bad = true;
    }
  }
  ceph_assert(!bad);
}

// 已打开分片与树不符时，按现有叶子重新对齐缓存。
void CInode::force_dirfrags()
{
  bool bad = false;
  for (auto &p : dirfrags) {
    if (!dirfragtree.is_leaf(p.first)) {
      dout(0) << "have open dirfrag " << p.first << " but not leaf in " << dirfragtree
	      << ": " << *p.second << dendl;
      bad = true;
    }
  }

  // 先结束旧映射的遍历，再允许缓存调整分片。
  if (bad) {
    frag_vec_t leaves;
    dirfragtree.get_leaves(leaves);
    for (const auto& leaf : leaves) {
      mdcache->get_force_dirfrag(dirfrag_t(ino(), leaf), true);
    }
  }

  // 调整后不应再有非叶分片。
  verify_dirfrags();
}

// 在分裂或合并前后寻找可代表目标范围的已打开分片。
CDir *CInode::get_approx_dirfrag(frag_t fg)
{
  CDir *dir = get_dirfrag(fg);
  if (dir) return dir;

  // find a child?
  // 精确查找失败先取一个子片，无需整个范围都已打开。
  auto&& p = get_dirfrags_under(fg);
  if (!p.second.empty())
    return p.second.front();

  // try parents?
  // 没有子片再逐级缩短前缀，直到根片。
  while (fg.bits() > 0) {
    fg = fg.parent();
    dir = get_dirfrag(fg);
    if (dir) return dir;
  }
  return NULL;
}	

// 查找或建立分片缓存，创建对象本身并不读取目录项。
CDir *CInode::get_or_open_dirfrag(MDCache *mdcache, frag_t fg)
{
  ceph_assert(is_dir());

  // have it?
  CDir *dir = get_dirfrag(fg);
  if (!dir) {
    // create it.
    // 常规路径只有权威端能就地创建，重放允许例外。
    ceph_assert(is_auth() || mdcache->mds->is_any_replay());
    dir = new CDir(this, fg, mdcache, is_auth());
    add_dirfrag(dir);
  }
  return dir;
}

// 以分片编号唯一登记目录片并继承当前保留策略。
CDir *CInode::add_dirfrag(CDir *dir)
{
  auto em = dirfrags.emplace(std::piecewise_construct, std::forward_as_tuple(dir->dirfrag().frag), std::forward_as_tuple(dir));
  // 同一编号只能对应一个打开的分片对象。
  ceph_assert(em.second);

  // 已有保留请求时，新片也必须立即取得固定引用。
  if (stickydir_ref > 0) {
    dir->state_set(CDir::STATE_STICKY);
    dir->get(CDir::PIN_STICKY);
  }

  // 分片出现后重新检查目录是否需要迁移。
  maybe_export_pin();

  return dir;
}

// 关闭已登记的分片，清除缓存记账并核实无人持有。
void CInode::close_dirfrag(frag_t fg)
{
  dout(14) << __func__ << " " << fg << dendl;
  ceph_assert(dirfrags.count(fg));
  
  CDir *dir = dirfrags[fg];
  // 先移除负查找留下的空目录项。
  dir->remove_null_dentries();
  
  // clear dirty flag
  // 此处清除脏状态本身不会提交存储写入。
  if (dir->is_dirty())
    dir->mark_clean();
  
  // 解除打开时继承的保留引用。
  if (stickydir_ref > 0) {
    dir->state_clear(CDir::STATE_STICKY);
    dir->put(CDir::PIN_STICKY);
  }

  // 子树根离开映射时同步扣减计数。
  if (dir->is_subtree_root())
    num_subtree_roots--;
  
  // dump any remaining dentries, for debugging purposes
  for (const auto &p : dir->items)
    dout(14) << __func__ << " LEFTOVER dn " << *p.second << dendl;

  // 还有外部引用时不能释放分片对象。
  ceph_assert(dir->get_num_ref() == 0);
  delete dir;
  dirfrags.erase(fg);
}

// 每次关闭都会删掉映射项，下一轮重新取首项。
void CInode::close_dirfrags()
{
  while (!dirfrags.empty()) 
    close_dirfrag(dirfrags.begin()->first);
}

// 查询子树根，可按主权威 rank 过滤。
bool CInode::has_subtree_root_dirfrag(int auth)
{
  if (num_subtree_roots > 0) {
    // 传入负一表示接受任意权威端。
    if (auth == -1)
      return true;
    for (const auto &p : dirfrags) {
      if (p.second->is_subtree_root() &&
	  p.second->dir_auth.first == auth)
	return true;
    }
  }
  return false;
}

// 迁移在途的分片也要计入目录边界判断。
bool CInode::has_subtree_or_exporting_dirfrag()
{
  if (num_subtree_roots > 0 || num_exporting_dirs > 0)
    return true;
  return false;
}

// 第一个保留者同时固定 inode 和当前全部分片。
void CInode::get_stickydirs()
{
  if (stickydir_ref == 0) {
    get(PIN_STICKYDIRS);
    for (const auto &p : dirfrags) {
      p.second->state_set(CDir::STATE_STICKY);
      p.second->get(CDir::PIN_STICKY);
    }
  }
  // 后续保留者只累加共享计数。
  stickydir_ref++;
}

// 最后一个保留者退出时才逐片撤销固定。
void CInode::put_stickydirs()
{
  // 释放次数不能超过此前的保留次数。
  ceph_assert(stickydir_ref > 0);
  stickydir_ref--;
  if (stickydir_ref == 0) {
    put(PIN_STICKYDIRS);
    for (const auto &p : dirfrags) {
      p.second->state_clear(CDir::STATE_STICKY);
      p.second->put(CDir::PIN_STICKY);
    }
  }
}





// pins

void CInode::bad_put(int by) {
  generic_dout(0) << " bad put " << *this << " by " << by << " " << pin_name(by) << " was " << ref
#ifdef MDS_REF_SET
		  << " (" << ref_map << ")"
#endif
		  << dendl;
#ifdef MDS_REF_SET
  ceph_assert(ref_map[by] > 0);
#endif
  ceph_assert(ref > 0);
}

void CInode::bad_get(int by) {
  generic_dout(0) << " bad get " << *this << " by " << by << " " << pin_name(by) << " was " << ref
#ifdef MDS_REF_SET
		  << " (" << ref_map << ")"
#endif
		  << dendl;
#ifdef MDS_REF_SET
  ceph_assert(ref_map[by] >= 0);
#endif
}

// 首个引用通过主目录项维持向上的缓存路径。
void CInode::first_get()
{
  // pin my dentry?
  if (parent) 
    parent->get(CDentry::PIN_INODEPIN);
}

// 最后一个引用退出时归还主目录项的对应固定。
void CInode::last_put() 
{
  // unpin my dentry?
  if (parent) 
    parent->put(CDentry::PIN_INODEPIN);
}

// 只剩 inode 和父链的脏引用时，允许缓存重新评估孤置项。
void CInode::_put()
{
  if (get_num_ref() == (int)is_dirty() + (int)is_dirty_parent())
    mdcache->maybe_eval_stray(this, true);
}

// 所有远程硬链接的缓存目录项共享一个 inode 引用。
void CInode::add_remote_parent(CDentry *p) 
{
  if (remote_parents.empty())
    get(PIN_REMOTEPARENT);
  remote_parents.insert(p);
}
// 最后一个远程父项脱离后归还共享引用。
void CInode::remove_remote_parent(CDentry *p) 
{
  remote_parents.erase(p);
  if (remote_parents.empty())
    put(PIN_REMOTEPARENT);
}




// 返回已生效主目录项所在的分片，无父项时返回空。
CDir *CInode::get_parent_dir()
{
  if (parent)
    return parent->dir;
  return NULL;
}
// 按投影后的链接关系定位分片，供在途变更使用。
CDir *CInode::get_projected_parent_dir()
{
  CDentry *p = get_projected_parent_dn();
  if (p)
    return p->dir;
  return NULL;
}
// 通过主目录项和分片回到上一级目录 inode。
CInode *CInode::get_parent_inode() 
{
  if (parent) 
    return parent->dir->inode;
  return NULL;
}

// 沿最早父链检查包含关系，可复用针对同一祖先的目录判定。
bool CInode::is_ancestor_of(const CInode *other, std::unordered_map<CInode const*,bool>* visited) const
{
  std::vector<CInode const*> my_visited = {};
  while (other) {
    // 仅为目录缓存结果，便于同一路径下的其他查找复用。
    if (visited && other->is_dir()) {
      if (auto it = visited->find(other); it != visited->end()) {
        // 将已知后缀的结论回填到本次新走过的目录。
        for (auto& in : my_visited) {
          (*visited)[in] = it->second;
        }
        return it->second;
      }
      my_visited.push_back(other);  /* N.B.: this being non-empty means visited is assumed non-null */
    }
    // 包含自身，命中后沿途目录也都属于目标子树。
    if (other == this) {
      for (auto& in : my_visited) {
        (*visited)[in] = true;
      }
      return true;
    }
    const CDentry *pdn = other->get_oldest_parent_dn();
    // 只有基础 inode 可以正常结束无父项的上溯。
    if (!pdn) {
      ceph_assert(other->is_base());
      break;
    }
    other = pdn->get_dir()->get_inode();
  }
  // 到达链顶仍未命中，为沿途目录缓存否定结果。
  for (auto& in : my_visited) {
    (*visited)[in] = false;
  }
  return false;
}

// 从直接父目录开始检查路径上是否存在本地副本。
bool CInode::is_any_ancestor_inode_a_replica() {
  CDentry *pdn = get_parent_dn();
  while (pdn) {
    CInode *diri = pdn->get_dir()->get_inode();
    if (!diri->is_auth()) {
      return true;
    }
    pdn = diri->get_parent_dn();
  }

  return false;
}

// 沿投影父链判断变更生效后的包含关系，同样包含自身。
bool CInode::is_projected_ancestor_of(const CInode *other) const
{
  while (other) {
    if (other == this)
      return true;
    const CDentry *pdn = other->get_projected_parent_dn();
    if (!pdn) {
      ceph_assert(other->is_base());
      break;
    }
    other = pdn->get_dir()->get_inode();
  }
  return false;
}

/*
 * Because a non-directory inode may have multiple links, the use_parent
 * argument allows selecting which parent to use for path construction. This
 * argument is only meaningful for the final component (i.e. the first of the
 * nested calls) because directories cannot have multiple hard links. If
 * use_parent is NULL and projected is true, the primary parent's projected
 * inode is used all the way up the path chain. Otherwise the primary parent
 * stable inode is used.
 *
 * path_comp_count = path components count. default value is -1, which implies
 * generate full path.
 */
// 从指定硬链接或主父项向上拼接路径，可选择投影视图。
void CInode::make_path_string(string& s, bool projected,
			      const CDentry *use_parent,
			      int path_comp_count) const
{
  if (!use_parent) {
    use_parent = projected ? get_projected_parent_dn() : parent;
  }

  if (use_parent) {
    // 负一不限层数，正数每经一层耗掉一个分量。
    if (path_comp_count == -1) {
      use_parent->make_path_string(s, projected, path_comp_count);
    } else if (path_comp_count >= 1) {
      --path_comp_count;
      use_parent->make_path_string(s, projected, path_comp_count);
    // 预算用尽时以省略号代替更高层路径。
    } else if (path_comp_count == 0) {
      // this indicates that path has been shortened.
      s = "...";
      return;
    }
  // 根目录提供空前缀，内部 MDS 目录则从编号还原 rank。
  } else if (is_root()) {
    s = "";
  } else if (is_mdsdir()) {
    char t[40];
    uint64_t eino(ino());
    eino -= MDS_INO_MDSDIR_OFFSET;
    snprintf(t, sizeof(t), "~mds%" PRId64, eino);
    s = t;
  } else {
    char n[40];
    // 缺少可追溯父项时以十六进制 inode 号标识起点。
    uint64_t eino(ino());
    snprintf(n, sizeof(n), "#%" PRIx64, eino);
    s += n;
  }
}

/* XXX Generating more than 10 components of a path for printing in logs will
 * consume too much time when the path is too long (imagine a path with 2000
 * components) since the path would've to be generated indidividually for each
 * log entry.
 *
 * Besides consuming too much time, such long paths in logs are not only not
 * useful but also it makes reading logs harder. Therefore, shorten the path
 * when used for logging.
 *
 * path_comp_count = path components count. default value is 10, which implies
 * generate full path.
 */
void CInode::make_trimmed_path_string(string& s, bool projected,
				      const CDentry* use_parent,
				      int path_comp_count) const
{
  make_path_string(s, projected, use_parent, path_comp_count);
}

// 构造带基准 inode 的路径，父项选择贯穿递归过程。
void CInode::make_path(filepath& fp, bool projected, int path_comp_count) const
{
  const CDentry *use_parent = projected ? get_projected_parent_dn() : parent;
  if (use_parent) {
    ceph_assert(!is_base());
    use_parent->make_path(fp, projected, path_comp_count);
  } else {
    // 无父项时直接将本 inode 作为相对路径基点。
    fp = filepath(ino());
  }
}

// 孤置目录用十六进制 inode 号命名，脱离原目录后仍能定位。
void CInode::name_stray_dentry(string& dname)
{
  char s[20];
  snprintf(s, sizeof(s), "%llx", (unsigned long long)ino().val);
  dname = s;
}

// 在修改入日志前为投影预留与父目录项协调的版本。
version_t CInode::pre_dirty()
{
  version_t pv;
  CDentry* _cdentry = get_projected_parent_dn(); 
  if (_cdentry) {
    // 以现有投影版本为下界向即将生效的父项申请版本。
    pv = _cdentry->pre_dirty(get_projected_version());
    dout(10) << "pre_dirty " << pv << " (current v " << get_inode()->version << ")" << dendl;
  } else {
    // 基础 inode 没有父目录项，独立递增版本。
    ceph_assert(is_base());
    pv = get_projected_version() + 1;
  }
  // force update backtrace for old format inode (see mempool_inode::decode)
  // 已应用值与投影都缺少反向路径版本时才补记本次更新。
  if (get_inode()->backtrace_version == 0 && !projected_nodes.empty()) {
    auto pi = _get_projected_inode();
    if (pi->backtrace_version == 0)
      pi->update_backtrace(pv);
  }
  return pv;
}

// 首次变脏时固定缓存，后续变更可将写回责任移到更新的日志段。
void CInode::_mark_dirty(LogSegmentRef const& ls)
{
  if (!state_test(STATE_DIRTY)) {
    state_set(STATE_DIRTY);
    get(PIN_DIRTY);
    // 首次挂脏必须有日志段接管，后续调用才允许省略。
    ceph_assert(ls);
  }
  
  // move myself to this segment's dirty list
  // 未指定新段时保留原有链表归属。
  if (ls) 
    ls->dirty_inodes.push_back(&item_dirty);
}

// 权威端即使已经持有脏引用，也要向主目录项传播最新版本。
void CInode::mark_dirty(LogSegmentRef const& ls) {
  
  dout(10) << __func__ << " " << *this << dendl;

  /*
    NOTE: I may already be dirty, but this fn _still_ needs to be called so that
    the directory is (perhaps newly) dirtied, and so that parent_dir_version is 
    updated below.
  */
  
  // only auth can get dirty.  "dirty" async data in replicas is relative to
  // filelock state, not the dirty flag.
  ceph_assert(is_auth());
  
  // touch my private version
  _mark_dirty(ls);

  // mark dentry too
  // 普通 inode 随主目录项持久化，基础 inode 没有这一步。
  if (parent)
    parent->mark_dirty(get_version(), ls);
}


// 清除 inode 本体的脏引用和日志段挂接，父链另行结算。
void CInode::mark_clean()
{
  dout(10) << __func__ << " " << *this << dendl;
  if (state_test(STATE_DIRTY)) {
    state_clear(STATE_DIRTY);
    put(PIN_DIRTY);
    
    // remove myself from ls dirty list
    item_dirty.remove_myself();
  }
}    


// --------------
// per-inode storage
// (currently for root inode only)

// 保存提交时版本，供异步写回完成后辨别过期结果。
struct C_IO_Inode_Stored : public CInodeIOContext {
  // 版本取自本次编码的已应用 inode。
  version_t version;
  // 上层完成通知交给版本检查路径触发。
  Context *fin;
  C_IO_Inode_Stored(CInode *i, version_t v, Context *f) : CInodeIOContext(i), version(v), fin(f) {}
  // 将存储结果和原版本一起送回缓存对象。
  void finish(int r) override {
    in->_stored(r, version, fin);
  }
  void print(ostream& out) const override {
    out << "inode_store(" << in->ino() << ")";
  }
};

// 用十六进制 inode 号、八位分片号和用途后缀定位对象。
object_t InodeStoreBase::get_object_name(inodeno_t ino, frag_t fg, std::string_view suffix)
{
  char n[60];
  snprintf(n, sizeof(n), "%llx.%08llx", (long long unsigned)ino, (long long unsigned)fg);
  // 第三个参数只限制读取的后缀长度，调用方须确保名字、后缀和末尾空字符能放进 n。
  ceph_assert(strlen(n) + suffix.size() < sizeof n);
  strncat(n, suffix.data(), suffix.size());
  return object_t(n);
}

// 将基础 inode 完整写到元数据池的独立对象。
void CInode::store(MDSContext *fin)
{
  dout(10) << __func__ << " " << get_version() << dendl;
  // 普通 inode 的存储位置由主目录项决定，不能直接走独立对象路径。
  ceph_assert(is_base());

  // 编码前剔除已无快照引用的历史区间。
  if (snaprealm)
    purge_stale_snap_data(snaprealm->get_snaps());

  // encode
  bufferlist bl;
  string magic = CEPH_FS_ONDISK_MAGIC;
  using ceph::encode;
  // 先写文件系统格式标识，读取时据此拒绝错误内容。
  encode(magic, bl);
  encode_store(bl, mdcache->mds->mdsmap->get_up_features());

  // write it.
  SnapContext snapc;
  ObjectOperation m;
  // 覆盖整个对象，避免新编码短于旧编码时残留尾部。
  m.write_full(bl);

  object_t oid = CInode::get_object_name(ino(), frag_t(), ".inode");
  object_locator_t oloc(mdcache->mds->get_metadata_pool());

  // 通过 Finisher 移交完成事件，保留提交时的版本。
  Context *newfin =
    new C_OnFinisher(new C_IO_Inode_Stored(this, get_version(), fin),
		     mdcache->mds->finisher);
  // 此处仅发起写入，是否清脏由回调决定。
  mdcache->mds->objecter->mutate(oid, oloc, m, snapc,
				 ceph::real_clock::now(), 0,
				 newfin);
}

// 按写入结果和版本决定能否解除脏引用。
void CInode::_stored(int r, version_t v, Context *fin)
{
  if (r < 0) {
    dout(1) << "store error " << r << " v " << v << " on " << *this << dendl;
    mdcache->mds->clog->error() << "failed to store inode " << ino()
                                << " object: " << cpp_strerror(r);
    // 写错误策略若返回，向上交付原错误并保留脏状态，此处不重提写入。
    mdcache->mds->handle_write_error(r);
    fin->complete(r);
    return;
  }

  dout(10) << __func__ << " " << v << " on " << *this << dendl;
  // 写出的是已应用版本，但清脏要比对最新投影，避免漏掉排队中的更新。
  if (v == get_projected_version())
    mark_clean();

  // 成功只表示本次写入完成。
  fin->complete(0);
}

// 汇合反向路径与元数据本体两类独立写回。
void CInode::flush(MDSContext *fin)
{
  dout(10) << __func__ << " " << *this << dendl;
  // 仅权威端且允许固定归属时才能启动。
  ceph_assert(is_auth() && can_auth_pin());

  MDSGatherBuilder gather(g_ceph_context);

  // 父链可单独变脏，不能依赖本体的脏标志。
  if (is_dirty_parent()) {
    store_backtrace(gather.new_sub());
  }
  if (is_dirty()) {
    // 基础 inode 独立写出，普通 inode 交给主目录项所在分片提交。
    if (is_base()) {
      store(gather.new_sub());
    } else {
      // 零让分片以当前版本登记提交等待者，首个等待者还会固定分片的权威归属。
      parent->dir->commit(0, gather.new_sub());
    }
  }

  // 启用汇合后，所有已登记的写回都交回结果才能完成 fin。
  if (gather.has_subs()) {
    gather.set_finisher(fin);
    gather.activate();
  } else {
    // 没有待写内容时直接完成调用者。
    fin->complete(0);
  }
}

// 两条兼容读取路径共用一个完成对象，分别保留结果缓冲区。
struct C_IO_Inode_Fetched : public CInodeIOContext {
  // 第一份来自旧属性，第二份来自独立对象。
  bufferlist bl, bl2;
  // 最终结果由选中内容的解码路径交付。
  Context *fin;
  C_IO_Inode_Fetched(CInode *i, Context *f) : CInodeIOContext(i), fin(f) {}
  // 进入 finish 后只按缓冲内容选择格式，普通读错误不会直接传给 fin。
  void finish(int r) override {
    // Ignore 'r', because we fetch from two places, so r is usually ENOENT
    in->_fetched(bl, bl2, fin);
  }
  void print(ostream& out) const override {
    out << "inode_fetch(" << in->ino() << ")";
  }
};

// 并发读取旧格式属性和新格式对象，等两路都结束再选择。
void CInode::fetch(MDSContext *fin)
{
  dout(10) << __func__  << dendl;

  C_IO_Inode_Fetched *c = new C_IO_Inode_Fetched(this, fin);
  C_GatherBuilder gather(g_ceph_context, new C_OnFinisher(c, mdcache->mds->finisher));

  object_t oid = CInode::get_object_name(ino(), frag_t(), "");
  object_locator_t oloc(mdcache->mds->get_metadata_pool());

  // Old on-disk format: inode stored in xattr of a dirfrag
  ObjectOperation rd;
  // 读取无后缀对象上的旧 inode 属性。
  rd.getxattr("inode", &c->bl, NULL);
  mdcache->mds->objecter->read(oid, oloc, rd, CEPH_NOSNAP, (bufferlist*)NULL, 0, gather.new_sub());

  // Current on-disk format: inode stored in a .inode object
  object_t oid2 = CInode::get_object_name(ino(), frag_t(), ".inode");
  // 从偏移零读取整个独立对象的当前版本。
  mdcache->mds->objecter->read(oid2, oloc, 0, 0, CEPH_NOSNAP, &c->bl2, 0, gather.new_sub());

  // 两个读请求均已登记，允许汇合器调度完成回调。
  gather.activate();
}

// 优先解释独立对象，仅当它为空时尝试旧属性。
void CInode::_fetched(bufferlist& bl, bufferlist& bl2, Context *fin)
{
  dout(10) << __func__ << " got " << bl.length() << " and " << bl2.length() << dendl;
  bufferlist::const_iterator p;
  if (bl2.length()) {
    p = bl2.cbegin();
  } else if (bl.length()) {
    p = bl.cbegin();
  } else {
    derr << "No data while reading inode " << ino() << dendl;
    // 两份缓冲都为空时统一报告找不到 inode。
    fin->complete(-ENOENT);
    return;
  }

  using ceph::decode;
  // Attempt decode
  try {
    string magic;
    // 先解码格式标识，格式错误和正文截断均由此处捕获。
    decode(magic, p);
    dout(10) << " magic is '" << magic << "' (expecting '"
             << CEPH_FS_ONDISK_MAGIC << "')" << dendl;
    // 选定内容的标识错误直接报错，不回退到另一份。
    if (magic != CEPH_FS_ONDISK_MAGIC) {
      dout(0) << "on disk magic '" << magic << "' != my magic '" << CEPH_FS_ONDISK_MAGIC
              << "'" << dendl;
      fin->complete(-EINVAL);
    } else {
      // 装入元数据和快照域后才通知成功。
      decode_store(p);
      dout(10) << "_fetched " << *this << dendl;
      fin->complete(0);
    }
  // 缓冲区解码异常也按无效格式返回。
  } catch (buffer::error &err) {
    derr << "Corrupt inode " << ino() << ": " << err.what() << dendl;
    fin->complete(-EINVAL);
    return;
  }
}

// 从当前主目录项向上构造从近到远的反向路径。
void CInode::build_backtrace(int64_t pool, inode_backtrace_t& bt)
{
  bt.ino = ino();
  bt.ancestors.clear();
  bt.pool = pool;

  CInode *in = this;
  CDentry *pdn = get_parent_dn();
  while (pdn) {
    CInode *diri = pdn->get_dir()->get_inode();
    // 每一跳记录父目录号、项名和该层子 inode 的版本。
    bt.ancestors.push_back(inode_backpointer_t(diri->ino(), pdn->get_name(), in->get_inode()->version));
    in = diri;
    pdn = in->get_parent_dn();
  }
  bt.old_pools.reserve(get_inode()->old_pools.size());
  for (auto &p : get_inode()->old_pools) {
    // don't add our own pool id to old_pools to avoid looping (e.g. setlayout 0, 1, 0)
    // 历史池列表排除当前目标池，避免指回自身。
    if (p != pool)
      bt.old_pools.push_back(p);
  }
}

// 将多池写入的汇合结果交给反向路径版本检查。
struct C_IO_Inode_StoredBacktrace : public CInodeIOContext {
  // 保存的是反向路径版本，可能与本体最新版本不同。
  version_t version;
  // 批量提交可由外层收集结果，允许没有单独的通知。
  Context *fin;
  C_IO_Inode_StoredBacktrace(CInode *i, version_t v, Context *f) : CInodeIOContext(i), version(v), fin(f) {}
  // 由 inode 统一判断缺池错误和清脏条件。
  void finish(int r) override {
    in->_stored_backtrace(r, version, fin);
  }
  void print(ostream& out) const override {
    out << "backtrace_store(" << in->ino() << ")";
  }
};


// 将准备好的每个池操作分别提交并登记到同一个汇合器。
void CInode::_commit_ops(int r, C_GatherBuilder &gather_bld,
                         std::vector<CInodeCommitOperation> &ops_vec,
                         inode_backtrace_t &bt)
{
  dout(10) << __func__ << dendl;

  // 前序失败时走带锁的写错误处理，不再派发对象操作。
  if (r < 0) {
    mdcache->mds->handle_write_error_with_lock(r);
    return;
  }

  SnapContext snapc;
  object_t oid = get_object_name(ino(), frag_t(), "");

  // 各池使用相同对象名，定位器选择实际写入池。
  for (auto &op : ops_vec) {
    ObjectOperation obj_op;
    object_locator_t oloc(op.get_pool());
    // 按目标池用途补齐属性，每笔写入占一个子回调。
    op.update(obj_op, bt);
    mdcache->mds->objecter->mutate(oid, oloc, obj_op, snapc,
                                   ceph::real_clock::now(),
                                   0, gather_bld.new_sub());
  }
}

// 固定权威归属并准备当前池和可选旧池的写入描述。
void CInode::_store_backtrace(std::vector<CInodeCommitOperation> &ops_vec,
                              inode_backtrace_t &bt, int op_prio, bool ignore_old_pools)
{
  dout(10) << __func__ << " on " << *this << dendl;
  // 调用方必须已登记父链脏引用，写回期间另外固定权威归属。
  ceph_assert(is_dirty_parent());

  // 负优先级表示使用默认消息优先级。
  if (op_prio < 0)
    op_prio = CEPH_MSG_PRIO_DEFAULT;

  // 固定跨越排队和写入，回调在写入成功或确认缺池可忽略时归还。
  auth_pin(this);

  const int64_t pool = get_backtrace_pool();
  // 让所有目标池的反向路径指向同一个当前池。
  build_backtrace(pool, bt);

  std::string_view slink = "";
  // 启用恢复时描述符只借用链接目标，直到 update 编码时仍需原字符串有效。
  if (is_symlink() && mdcache->get_symlink_recovery()) {
    slink = symlink;
  }

  // 当前池同时保存恢复所需的布局和编码特性。
  ops_vec.emplace_back(op_prio, pool, get_inode()->layout,
                       mdcache->mds->mdsmap->get_up_features(), slink);

  // 未换池、没有历史池或调用者另行处理旧池时只准备当前池。
  if (!state_test(STATE_DIRTYPOOL) || get_inode()->old_pools.empty() || ignore_old_pools) {
    dout(20) << __func__ << ": no dirtypool or no old pools or ignore_old_pools" << dendl;
    return;
  }

  // In the case where DIRTYPOOL is set, we update all old pools backtraces
  // such that anyone reading them will see the new pool ID in
  // inode_backtrace_t::pool and go read everything else from there.
  for (const auto &p : get_inode()->old_pools) {
    // 已重新成为当前池的历史项不能再次提交。
    if (p == pool)
      continue;

    dout(20) << __func__ << ": updating old pool " << p << dendl;

    // 旧池只更新反向路径，便于从旧位置找到新池。
    ops_vec.emplace_back(op_prio, p);
  }
}

// 直接提交反向路径写入，所有池共用一次版本核对。
void CInode::store_backtrace(MDSContext *fin, int op_prio)
{
  std::vector<CInodeCommitOperation> ops_vec;
  inode_backtrace_t bt;
  // 记录组装前的版本，异步期间父链可能再次改变。
  auto version = get_inode()->backtrace_version;

  _store_backtrace(ops_vec, bt, op_prio, false);

  // 等全部子写结束再由 Finisher 调用 inode 的收尾逻辑。
  C_GatherBuilder gather(g_ceph_context,
			 new C_OnFinisher(
			   new C_IO_Inode_StoredBacktrace(this, version, fin),
			   mdcache->mds->finisher));
  // 注册所有目标池的子回调，再开放汇合器完成入口。
  _commit_ops(0, gather, ops_vec, bt);
  // 当前池至少贡献一笔写入。
  ceph_assert(gather.has_subs());
  gather.activate();
}

// 此重载只准备操作，日志段过期时传入 ignore_old_pools=true，换池所需的旧池写由调用方另行排队。
void CInode::store_backtrace(CInodeCommitOperations &op, int op_prio,
			     bool ignore_old_pools)
{
  // 保留版本和原 inode，供批量回调逐项结算。
  op.version = get_inode()->backtrace_version;
  op.in = this;

  // update backtraces in old pools
  _store_backtrace(op.ops_vec, op.bt, op_prio, ignore_old_pools);
}

// 直接写回在此接收多池汇合结果，日志段批量写回则只传入当前池的结果。
int CInode::_stored_backtrace(int r, version_t v, Context *fin)
{
  // 汇合结果不带失败池号，即使错误来自旧池，这里查的也是回调时的当前池。
  if (r == -ENOENT) {
    const int64_t pool = get_backtrace_pool();
    bool exists = mdcache->mds->objecter->with_osdmap(
        [pool](const OSDMap &osd_map) {
          return osd_map.have_pg_pool(pool);
        });

    // This ENOENT is because the pool doesn't exist (the user deleted it
    // out from under us), so the backtrace can never be written, so pretend
    // to succeed so that the user can proceed to e.g. delete the file.
    // 只有确认当前池已删除才把缺失视为可忽略。
    if (!exists) {
      dout(4) << __func__ << " got ENOENT: a data pool was deleted "
                 "beneath us!" << dendl;
      r = 0;
    }
  }

  // 其他错误交给 MDS 写错误策略，提前返回会跳过下方解固定与清脏。
  if (r < 0) {
    dout(1) << "store backtrace error " << r << " v " << v << dendl;
    mdcache->mds->clog->error() << "failed to store backtrace on ino "
				<< ino() << " object"
                                << ", pool " << get_backtrace_pool()
                                << ", errno " << r;
    mdcache->mds->handle_write_error(r);
    if (fin)
      fin->complete(r);
    return r;
  }

  dout(10) << __func__ << " v " << v <<  dendl;

  // 成功后归还本次固定，即使版本已过期也要归还。
  auth_unpin(this);
  // 比对已应用的反向路径版本，不用本体写回所检查的最新投影版本。
  if (v == get_inode()->backtrace_version)
    clear_dirty_parent();
  // 批量路径传空指针，C_BacktraceStored 汇总各项返回值，最后一项完成时报告首个错误或成功。
  if (fin)
    fin->complete(0);
  return 0;
}

/*
 * LogSegment::try_to_expire() writes the backtrace to the old pools apart
 * from the one in the inode's own pool.  Such a write only drops its pin:
 * dirty parent is cleared by the write to the inode's own pool, which may
 * still be in flight, and scrub passes a missing backtrace there only while
 * the inode is dirty parent.  Like _stored_backtrace(), returns 0 for an
 * ENOENT from a deleted pool, else r.
 */
// 日志段单独提交的旧池写只结算自身的权威固定。
int CInode::_stored_old_pool_backtrace(int r, int64_t pool)
{
  if (r == -ENOENT) {
    // 按实际提交的旧池号检查删池，不能用当前布局代替。
    bool exists = mdcache->mds->objecter->with_osdmap(
        [pool](const OSDMap &osd_map) {
          return osd_map.have_pg_pool(pool);
        });
    if (!exists) {
      dout(4) << __func__ << " got ENOENT: old pool " << pool
	      << " was deleted beneath us!" << dendl;
      r = 0;
    }
  }

  // 未被删池检查消解的错误交给 MDS，提前返回不执行下方解固定。
  if (r < 0) {
    dout(1) << "store backtrace in old pool " << pool << " error " << r
	    << dendl;
    mdcache->mds->clog->error() << "failed to store backtrace on ino "
				<< ino() << " object"
				<< ", pool " << pool
				<< ", errno " << r;
    mdcache->mds->handle_write_error(r);
    return r;
  }

  dout(10) << __func__ << " pool " << pool << dendl;
  // 每个旧池各还一次固定，父链清脏只由当前池回调决定，与两者完成顺序无关。
  auth_unpin(this);
  return 0;
}

// 由缓存按 inode 号及当前反向路径池发起异步读取。
void CInode::fetch_backtrace(Context *fin, bufferlist *backtrace)
{
  mdcache->fetch_backtrace(ino(), get_backtrace_pool(), *backtrace, fin);
}

// 独立跟踪反向路径写回，首次变脏才增加引用。
void CInode::mark_dirty_parent(LogSegmentRef const& ls, bool dirty_pool)
{
  // 父链在不同日志段反复更新时只占一次缓存固定。
  if (!state_test(STATE_DIRTYPARENT)) {
    dout(10) << __func__ << dendl;
    state_set(STATE_DIRTYPARENT);
    get(PIN_DIRTYPARENT);
    ceph_assert(ls);
  }
  // 后续普通父链更新不能抹掉尚未完成的换池标记。
  if (dirty_pool)
    state_set(STATE_DIRTYPOOL);
  // 有新日志段时迁移父链写回节点。
  if (ls)
    ls->dirty_parent_inodes.push_back(&item_dirty_parent);
}

// 同时撤销父链和换池标记，归还引用并从日志段摘链。
void CInode::clear_dirty_parent()
{
  if (state_test(STATE_DIRTYPARENT)) {
    dout(10) << __func__ << dendl;
    state_clear(STATE_DIRTYPARENT);
    state_clear(STATE_DIRTYPOOL);
    put(PIN_DIRTYPARENT);
    item_dirty_parent.remove_myself();
  }
}

// 对稳定的权威目录核验最近一跳，必要时安排重写。
void CInode::verify_diri_backtrace(bufferlist &bl, int err)
{
  // 基础对象无普通父项，待写父链和副本也不能据此判坏。
  if (is_base() || is_dirty_parent() || !is_auth())
    return;

  dout(10) << __func__ << dendl;

  if (err == 0) {
    inode_backtrace_t backtrace;
    using ceph::decode;
    decode(backtrace, bl);
    CDentry *pdn = get_parent_dn();
    // 缺少祖先或名字、父目录号不匹配都视为无效。
    if (backtrace.ancestors.empty() ||
	backtrace.ancestors[0].dname != pdn->get_name() ||
	backtrace.ancestors[0].dirino != pdn->get_dir()->ino())
      err = -EINVAL;
  }

  if (err) {
    MDSRank *mds = mdcache->mds;
    mds->clog->error() << "bad backtrace on directory inode " << ino();
    // 严格模式触发断言，否则登记当前段并推动日志刷新。
    ceph_assert(!"bad backtrace" == (g_conf()->mds_verify_backtrace > 1));

    mark_dirty_parent(mds->mdlog->get_current_segment(), false);
    mds->mdlog->flush();
  }
}

// ------------------
// parent dir


// 缺少扩展属性映射时仍编码零个条目以保持字段对齐。
void InodeStoreBase::encode_xattrs(bufferlist &bl) const {
  using ceph::encode;
  if (xattrs)
    encode(*xattrs, bl);
  else
    encode((__u32)0, bl);
}

// 独立解码属性值，空表恢复为无映射状态。
void InodeStoreBase::decode_xattrs(bufferlist::const_iterator &p) {
  using ceph::decode;
  mempool_xattr_map tmp;
  // 属性值脱离输入缓冲，避免小属性长期持有整块读取结果。
  decode_noshare(tmp, p);
  if (tmp.empty()) {
    reset_xattrs(xattr_map_ptr());
  } else {
    reset_xattrs(allocate_xattr_map(std::move(tmp)));
  }
}

// 按协商特性写出历史版本映射，空指针编码为空表。
void InodeStoreBase::encode_old_inodes(bufferlist &bl, uint64_t features) const {
  using ceph::encode;
  if (old_inodes)
    encode(*old_inodes, bl, features);
  else
    encode((__u32)0, bl);
}

// 恢复快照区间映射，只有非空时才保留分配的容器。
void InodeStoreBase::decode_old_inodes(bufferlist::const_iterator &p) {
  using ceph::decode;
  mempool_old_inode_map tmp;
  decode(tmp, p);
  if (tmp.empty()) {
    reset_old_inodes(old_inode_map_ptr());
  } else {
    reset_old_inodes(allocate_old_inode_map(std::move(tmp)));
  }
}

// 按固定顺序编码不含外层版本头的 inode 内容。
void InodeStoreBase::encode_bare(bufferlist &bl, uint64_t features,
				 const bufferlist *snap_blob) const
{
  using ceph::encode;
  encode(*inode, bl, features);
  // 只有符号链接类型才占用目标字符串字段。
  if (inode->is_symlink())
    encode(symlink, bl);
  encode(dirfragtree, bl);
  encode_xattrs(bl);

  // 没有独立快照域也要写空缓冲，后面的历史版本才能对齐。
  if (snap_blob)
    encode(*snap_blob, bl);
  else
    encode(bufferlist(), bl);
  encode_old_inodes(bl, features);
  encode(oldest_snap, bl);
  encode(damage_flags, bl);
}

// 在裸内容外添加版本和兼容边界。
void InodeStoreBase::encode(bufferlist &bl, uint64_t features,
			    const bufferlist *snap_blob) const
{
  ENCODE_START(6, 4, bl);
  encode_bare(bl, features, snap_blob);
  ENCODE_FINISH(bl);
}

// 单独编码快照域，实际存储特性取自当前在线 MDS 集合。
void CInode::encode_store(bufferlist& bl, uint64_t features)
{
  bufferlist snap_blob;
  encode_snap_blob(snap_blob);
  InodeStoreBase::encode(bl, mdcache->mds->mdsmap->get_up_features(),
			 &snap_blob);
}

// 按存储版本还原各字段，快照域字节交由上层解释。
void InodeStoreBase::decode_bare(bufferlist::const_iterator &bl,
			      bufferlist& snap_blob, __u8 struct_v)
{
  using ceph::decode;

  auto _inode = allocate_inode();
  decode(*_inode, bl);

  // 先读 inode 类型才能判断是否消费链接目标。
  if (_inode->is_symlink()) {
    std::string tmp;
    decode(tmp, bl);
    symlink = std::string_view(tmp);
  }
  // 分片树、扩展属性和域数据依次恢复，历史版本紧跟域数据。
  decode(dirfragtree, bl);
  decode_xattrs(bl);
  decode(snap_blob, bl);

  decode_old_inodes(bl);
  // 旧版目录额外保存默认布局，须按原顺序消费。
  if (struct_v == 2 && _inode->is_dir()) {
    bool default_layout_exists;
    decode(default_layout_exists, bl);
    if (default_layout_exists) {
      decode(struct_v, bl); // this was a default_file_layout
      decode(_inode->layout, bl); // but we only care about the layout portion
    }
  }

  // 较新格式的尾部字段仍逐项检查剩余数据。
  if (struct_v >= 5) {
    // InodeStore is embedded in dentries without proper versioning, so
    // we consume up to the end of the buffer
    if (!bl.end()) {
      decode(oldest_snap, bl);
    }

    if (!bl.end()) {
      decode(damage_flags, bl);
    }
  }

  // 完成字段解析后才替换主 inode 指针。
  reset_inode(std::move(_inode));
}


// 兼容旧版长度头，将读出的结构版本交给裸内容解码器。
void InodeStoreBase::decode(bufferlist::const_iterator &bl, bufferlist& snap_blob)
{
  DECODE_START_LEGACY_COMPAT_LEN(5, 4, 4, bl);
  decode_bare(bl, snap_blob, struct_v);
  DECODE_FINISH(bl);
}

// 装入基础字段后再按快照域内容建立内存关系。
void CInode::decode_store(bufferlist::const_iterator& bl)
{
  bufferlist snap_blob;
  InodeStoreBase::decode(bl, snap_blob);
  decode_snap_blob(snap_blob);
}

// ------------------
// locking

// 将协议锁编号解析为本 inode 上的锁实例，未知编号返回空。
SimpleLock* CInode::get_lock(int type)
{
  switch (type) {
    case CEPH_LOCK_IVERSION: return &versionlock;
    case CEPH_LOCK_IFILE: return &filelock;
    case CEPH_LOCK_IAUTH: return &authlock;
    case CEPH_LOCK_ILINK: return &linklock;
    case CEPH_LOCK_IDFT: return &dirfragtreelock;
    case CEPH_LOCK_IXATTR: return &xattrlock;
    case CEPH_LOCK_ISNAP: return &snaplock;
    case CEPH_LOCK_INEST: return &nestlock;
    case CEPH_LOCK_IFLOCK: return &flocklock;
    case CEPH_LOCK_IPOLICY: return &policylock;
    case CEPH_LOCK_IQUIESCE: return &quiescelock;
  }
  return 0;
}

// 用 inode 号和区间末端快照号共同标识缓存版本。
void CInode::set_object_info(MDSCacheObjectInfo &info)
{
  info.ino = ino();
  info.snapid = last;
}

// 权属锁同步权限、属主、属组和加密授权信息。
void CInode::encode_lock_iauth(bufferlist& bl)
{
  ENCODE_START(2, 1, bl);
  encode(get_inode()->version, bl);
  encode(get_inode()->ctime, bl);
  encode(get_inode()->mode, bl);
  encode(get_inode()->uid, bl);
  encode(get_inode()->gid, bl);
  encode(get_inode()->fscrypt_auth, bl);
  ENCODE_FINISH(bl);
}

// 副本在现有 inode 副本上覆盖权属字段，保留其他锁负责的数据。
void CInode::decode_lock_iauth(bufferlist::const_iterator& p)
{
  ceph_assert(!is_auth());
  auto _inode = allocate_inode(*get_inode());
  DECODE_START(2, p);
  decode(_inode->version, p);
  utime_t tm;
  decode(tm, p);
  // 多把锁都会携带变更时间，只接受较新的值。
  if (_inode->ctime < tm) _inode->ctime = tm;
  decode(_inode->mode, p);
  decode(_inode->uid, p);
  decode(_inode->gid, p);
  // 第二版起才带加密授权字段。
  if (struct_v >= 2)
    decode(_inode->fscrypt_auth, p);
  DECODE_FINISH(p);
  reset_inode(std::move(_inode));
}

// 链接锁将硬链接数与产生该值的版本一起发送。
void CInode::encode_lock_ilink(bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  encode(get_inode()->version, bl);
  encode(get_inode()->ctime, bl);
  encode(get_inode()->nlink, bl);
  ENCODE_FINISH(bl);
}

// 副本更新链接数，避免较早的锁消息倒退变更时间。
void CInode::decode_lock_ilink(bufferlist::const_iterator& p)
{
  ceph_assert(!is_auth());
  auto _inode = allocate_inode(*get_inode());
  DECODE_START(2, p);
  decode(_inode->version, p);
  utime_t tm;
  decode(tm, p);
  if (_inode->ctime < tm) _inode->ctime = tm;
  decode(_inode->nlink, p);
  DECODE_FINISH(p);
  reset_inode(std::move(_inode));
}

// 分片树锁双向交换树形和发送端实际负责的分片。
void CInode::encode_lock_idft(bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  // 权威端发送版本，副本回报尚未完成写回的修改。
  if (is_auth()) {
    encode(get_inode()->version, bl);
  } else {
    // treat flushing as dirty when rejoining cache
    bool dirty = dirfragtreelock.is_dirty_or_flushing();
    encode(dirty, bl);
  }
  {
    // encode the raw tree
    // 原始树之外还要附上发送端负责的叶子集合。
    encode(dirfragtree, bl);

    // also specify which frags are mine
    set<frag_t> myfrags;
    auto&& dfls = get_dirfrags();
    // 逐片筛出本地权威叶子，供对端识别树中必须保留的边界。
    for (const auto& dir : dfls) {
      if (dir->is_auth()) {
	frag_t fg = dir->get_frag();
	myfrags.insert(fg);
      }
    }
    encode(myfrags, bl);
  }
  ENCODE_FINISH(bl);
}

// 按本端角色合并分片边界，避免覆盖已打开分片的形状。
void CInode::decode_lock_idft(bufferlist::const_iterator& p)
{
  inode_ptr _inode;

  DECODE_START(1, p);
  if (is_auth()) {
    bool replica_dirty;
    decode(replica_dirty, p);
    // 权威端接管副本报告的待写状态。
    if (replica_dirty) {
      dout(10) << __func__ << " setting dftlock dirty flag" << dendl;
      dirfragtreelock.mark_dirty();  // ok bc we're auth and caller will handle
    }
  } else {
    _inode = allocate_inode(*get_inode());
    // 副本才从消息头读取 inode 版本。
    decode(_inode->version, p);
  }
  {
    fragtree_t temp;
    decode(temp, p);
    set<frag_t> authfrags;
    decode(authfrags, p);
    if (is_auth()) {
      // auth.  believe replica's auth frags only.
      // 权威端只依据对方负责的分片修正本地树。
      for (auto fg : authfrags) {
        if (!dirfragtree.is_leaf(fg)) {
          dout(10) << " forcing frag " << fg << " to leaf (split|merge)" << dendl;
          // 强制调整叶子会改变树形，须一并登记待写。
          dirfragtree.force_to_leaf(g_ceph_context, fg);
          dirfragtreelock.mark_dirty();  // ok bc we're auth and caller will handle
        }
      }
    } else {
      // replica.  take the new tree, BUT make sure any open
      //  dirfrags remain leaves (they may have split _after_ this
      //  dft was scattered, or we may still be be waiting on the
      //  notify from the auth)
      // 副本先采用权威树，再恢复本地已打开的叶子。
      dirfragtree.swap(temp);
      for (const auto &p : dirfrags) {
        if (!dirfragtree.is_leaf(p.first)) {
          dout(10) << " forcing open dirfrag " << p.first << " to leaf (racing with split|merge)" << dendl;
          dirfragtree.force_to_leaf(g_ceph_context, p.first);
        }
	// 原树中已经对齐的本地权威片可解除树脏标记。
	if (p.second->is_auth())
	  p.second->state_clear(CDir::STATE_DIRTYDFT);
      }
    }
    if (g_conf()->mds_debug_frag)
      verify_dirfrags();
  }
  DECODE_FINISH(p);

  // 只有副本从权威端接收了新的 inode 版本。
  if (_inode)
    reset_inode(std::move(_inode));
}

// 文件锁下发文件元数据，并双向携带目录分片直属统计。
void CInode::encode_lock_ifile(bufferlist& bl)
{
  ENCODE_START(2, 1, bl);
  if (is_auth()) {
    encode(get_inode()->version, bl);
    encode(get_inode()->ctime, bl);
    encode(get_inode()->mtime, bl);
    encode(get_inode()->atime, bl);
    encode(get_inode()->time_warp_seq, bl);
    // 非目录额外同步文件布局、字节大小、截断进度和客户端写入范围。
    if (!is_dir()) {
      encode(get_inode()->layout, bl, mdcache->mds->mdsmap->get_up_features());
      encode(get_inode()->size, bl);
      encode(get_inode()->truncate_seq, bl);
      encode(get_inode()->truncate_size, bl);
      encode(get_inode()->client_ranges, bl);
      encode(get_inode()->inline_data, bl);
    }
  } else {
    // treat flushing as dirty when rejoining cache
    // 副本上报脏状态时也包含正在刷写的修改。
    bool dirty = filelock.is_dirty_or_flushing();
    encode(dirty, bl);
  }
  dout(15) << __func__ << " inode.dirstat is " << get_inode()->dirstat << dendl;
  encode(get_inode()->dirstat, bl);  // only meaningful if i am auth.
  bufferlist tmp;
  __u32 n = 0;
  for (const auto &p : dirfrags) {
    frag_t fg = p.first;
    CDir *dir = p.second;
    // 权威端发送所有已打开片，副本只上报自己负责的片。
    if (is_auth() || dir->is_auth()) {
      const auto& pf = dir->get_projected_fnode();
      dout(15) << fg << " " << *dir << dendl;
      dout(20) << fg << "           fragstat " << pf->fragstat << dendl;
      dout(20) << fg << " accounted_fragstat " << pf->accounted_fragstat << dendl;
      encode(fg, tmp);
      encode(dir->first, tmp);
      // 同时发送当前值和已入账值，接收端才能计算增量。
      encode(pf->fragstat, tmp);
      encode(pf->accounted_fragstat, tmp);
      n++;
    }
  }
  // 实际入选片数写在临时缓冲内容之前。
  encode(n, bl);
  bl.claim_append(tmp);
  // 加密文件信息仅随权威端的完整字段下发。
  if (is_auth())
    encode(get_inode()->fscrypt_file, bl);
  ENCODE_FINISH(bl);
}

// 区分权威端汇入分片与副本接收目录总数两条路径。
void CInode::decode_lock_ifile(bufferlist::const_iterator& p)
{
  inode_ptr _inode;

  DECODE_START(2, p);
  // 副本先复制现有 inode，只更新文件锁负责的字段。
  if (!is_auth()) {
    _inode = allocate_inode(*get_inode());

    decode(_inode->version, p);
    utime_t tm;
    decode(tm, p);
    if (_inode->ctime < tm) _inode->ctime = tm;
    decode(_inode->mtime, p);
    decode(_inode->atime, p);
    decode(_inode->time_warp_seq, p);
    // 目录布局由策略锁传递，这里只解码非目录布局。
    if (!is_dir()) {
      decode(_inode->layout, p);
      decode(_inode->size, p);
      decode(_inode->truncate_seq, p);
      decode(_inode->truncate_size, p);
      decode(_inode->client_ranges, p);
      decode(_inode->inline_data, p);
    }
  } else {
    bool replica_dirty;
    decode(replica_dirty, p);
    // 权威端把副本未完成的写回纳入本地文件锁。
    if (replica_dirty) {
      dout(10) << __func__ << " setting filelock dirty flag" << dendl;
      filelock.mark_dirty();  // ok bc we're auth and caller will handle
    }
  }
 
  frag_info_t dirstat;
  decode(dirstat, p);
  // 副本可以采用总数，权威端只消费该字段以推进解码位置。
  if (!is_auth()) {
    dout(10) << " taking inode dirstat " << dirstat << " for " << *this << dendl;
    _inode->dirstat = dirstat;    // take inode summation if replica
  }
  __u32 n;
  decode(n, p);
  dout(10) << " ...got " << n << " fragstats on " << *this << dendl;
  // 按发送端给出的片数逐一读取区间、统计及基线。
  while (n--) {
    frag_t fg;
    snapid_t fgfirst;
    frag_info_t fragstat;
    frag_info_t accounted_fragstat;
    decode(fg, p);
    decode(fgfirst, p);
    decode(fragstat, p);
    decode(accounted_fragstat, p);
    dout(10) << fg << " [" << fgfirst << ",head] " << dendl;
    dout(10) << fg << "           fragstat " << fragstat << dendl;
    dout(20) << fg << " accounted_fragstat " << accounted_fragstat << dendl;

    CDir *dir = get_dirfrag(fg);
    if (is_auth()) {
      // 权威端必须已打开回报的分片，才能保存两份统计。
      ceph_assert(dir);                // i am auth; i had better have this dir open
      dout(10) << fg << " first " << dir->first << " -> " << fgfirst
               << " on " << *dir << dendl;
      // 将快照起点和两份统计一起接入分片，保留其他分片元数据。
      dir->first = fgfirst;
      auto _fnode = CDir::allocate_fnode(*dir->get_fnode());
      _fnode->fragstat = fragstat;
      _fnode->accounted_fragstat = accounted_fragstat;
      dir->reset_fnode(std::move(_fnode));
      // 两值不同表明还有增量需要在收拢文件锁时入账。
      if (!(fragstat == accounted_fragstat)) {
        dout(10) << fg << " setting filelock updated flag" << dendl;
        filelock.mark_dirty();  // ok bc we're auth and caller will handle
      }
    } else {
      // 副本只为自己负责的已打开分片推进基线。
      if (dir && dir->is_auth()) {
        dout(10) << fg << " first " << dir->first << " -> " << fgfirst
                 << " on " << *dir << dendl;
        dir->first = fgfirst;
        const auto& pf = dir->get_projected_fnode();
        // 使用新总数的版本检查本地投影，避免直接覆盖本地统计。
        finish_scatter_update(&filelock, dir,
                              _inode->dirstat.version, pf->accounted_fragstat.version);
      }
    }
  }
  // 对端为权威且格式支持时才有加密尾字段。
  if (!is_auth() && struct_v >= 2)
    decode(_inode->fscrypt_file, p);
  DECODE_FINISH(p);

  if (_inode)
    reset_inode(std::move(_inode));
}

// 递归统计锁交换子树汇总、分片基线及历史快照增量。
void CInode::encode_lock_inest(bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  if (is_auth()) {
    encode(get_inode()->version, bl);
  } else {
    // treat flushing as dirty when rejoining cache
    // 副本在重连期间也要报告仍在写回的递归统计。
    bool dirty = nestlock.is_dirty_or_flushing();
    encode(dirty, bl);
  }
  dout(15) << __func__ << " inode.rstat is " << get_inode()->rstat << dendl;
  encode(get_inode()->rstat, bl);  // only meaningful if i am auth.
  bufferlist tmp;
  __u32 n = 0;
  for (const auto &p : dirfrags) {
    frag_t fg = p.first;
    CDir *dir = p.second;
    // inode 副本只能代表本地权威分片提供增量。
    if (is_auth() || dir->is_auth()) {
      const auto& pf = dir->get_projected_fnode();
      dout(10) << __func__ << " " << fg << " dir " << *dir << dendl;
      dout(10) << __func__ << " " << fg << " rstat " << pf->rstat << dendl;
      dout(10) << __func__ << " " << fg << " accounted_rstat " << pf->rstat << dendl;
      dout(10) << __func__ << " " << fg << " dirty_old_rstat " << dir->dirty_old_rstat << dendl;
      encode(fg, tmp);
      encode(dir->first, tmp);
      encode(pf->rstat, tmp);
      encode(pf->accounted_rstat, tmp);
      // 历史区间的未结算值须与头版本一起传输。
      encode(dir->dirty_old_rstat, tmp);
      n++;
    }
  }
  encode(n, bl);
  bl.claim_append(tmp);
  ENCODE_FINISH(bl);
}

// 接收子树统计时按 inode 和分片各自的权威归属分工。
void CInode::decode_lock_inest(bufferlist::const_iterator& p)
{
  inode_ptr _inode;

  DECODE_START(1, p);
  if (is_auth()) {
    bool replica_dirty;
    decode(replica_dirty, p);
    // 副本报告脏状态后由权威端继续推动汇总。
    if (replica_dirty) {
      dout(10) << __func__ << " setting nestlock dirty flag" << dendl;
      nestlock.mark_dirty();  // ok bc we're auth and caller will handle
    }
  } else {
    _inode = allocate_inode(*get_inode());
    decode(_inode->version, p);
  }
  nest_info_t rstat;
  // 两端都消费总数字段，权威端仍以自己的汇总为准。
  decode(rstat, p);
  // 仅副本用收到的汇总替换本地 inode 统计。
  if (!is_auth()) {
    dout(10) << __func__ << " taking inode rstat " << rstat << " for " << *this << dendl;
    _inode->rstat = rstat;    // take inode summation if replica
  }
  __u32 n;
  decode(n, p);
  // 逐片读取头版本和旧快照区间的递归统计。
  while (n--) {
    frag_t fg;
    snapid_t fgfirst;
    nest_info_t rstat;
    nest_info_t accounted_rstat;
    decltype(CDir::dirty_old_rstat) dirty_old_rstat;
    decode(fg, p);
    decode(fgfirst, p);
    decode(rstat, p);
    decode(accounted_rstat, p);
    decode(dirty_old_rstat, p);
    dout(10) << __func__ << " " << fg << " [" << fgfirst << ",head]" << dendl;
    dout(10) << __func__ << " " << fg << " rstat " << rstat << dendl;
    dout(10) << __func__ << " " << fg << " accounted_rstat " << accounted_rstat << dendl;
    dout(10) << __func__ << " " << fg << " dirty_old_rstat " << dirty_old_rstat << dendl;
    CDir *dir = get_dirfrag(fg);
    if (is_auth()) {
      // inode 权威端需要已有的分片对象来承接远端统计。
      ceph_assert(dir);                // i am auth; i had better have this dir open
      dout(10) << fg << " first " << dir->first << " -> " << fgfirst
               << " on " << *dir << dendl;
      dir->first = fgfirst;
      auto _fnode = CDir::allocate_fnode(*dir->get_fnode());
      _fnode->rstat = rstat;
      _fnode->accounted_rstat = accounted_rstat;
      dir->reset_fnode(std::move(_fnode));
      // 接管历史区间后，即使头版本没有增量也可能需要汇总。
      dir->dirty_old_rstat.swap(dirty_old_rstat);
      if (!(rstat == accounted_rstat) || !dir->dirty_old_rstat.empty()) {
        dout(10) << fg << " setting nestlock updated flag" << dendl;
        nestlock.mark_dirty();  // ok bc we're auth and caller will handle
      }
    } else {
      // 本地仅负责分片时，依据权威总数版本检查自己的入账进度。
      if (dir && dir->is_auth()) {
        dout(10) << fg << " first " << dir->first << " -> " << fgfirst
                 << " on " << *dir << dendl;
        dir->first = fgfirst;
        const auto& pf = dir->get_projected_fnode();
        finish_scatter_update(&nestlock, dir,
                              _inode->rstat.version, pf->accounted_rstat.version);
      }
    }
  }
  DECODE_FINISH(p);

  if (_inode)
    reset_inode(std::move(_inode));
}

// 属性锁同时传递完整属性表及客户端缓存使用的属性版本。
void CInode::encode_lock_ixattr(bufferlist& bl)
{
  ENCODE_START(2, 1, bl);
  encode(get_inode()->version, bl);
  encode(get_inode()->ctime, bl);
  encode_xattrs(bl);
  encode(get_inode()->xattr_version, bl);
  ENCODE_FINISH(bl);
}

// 在副本替换属性前后比较允许参与均衡的 rank 范围。
void CInode::decode_lock_ixattr(bufferlist::const_iterator& p)
{
  std::string prev_bal_rank_mask = get_bal_rank_mask_from_xattrs(false);

  ceph_assert(!is_auth());
  auto _inode = allocate_inode(*get_inode());
  DECODE_START(2, p);
  decode(_inode->version, p);
  utime_t tm;
  decode(tm, p);
  // 其他锁可能已推进变更时间，不能以旧值覆盖。
  if (_inode->ctime < tm)
    _inode->ctime = tm;
  decode_xattrs(p);
  // 旧格式没有独立属性版本，保留当前值。
  if (struct_v >= 2) {
    decode(_inode->xattr_version, p);
  }
  DECODE_FINISH(p);
  reset_inode(std::move(_inode));

  std::string bal_rank_mask = get_bal_rank_mask_from_xattrs(false);
  // 将范围是否改变传给迁移策略检查。
  maybe_export_pin(prev_bal_rank_mask != bal_rank_mask);
}

// 快照锁携带域内容和可追溯的最老快照。
void CInode::encode_lock_isnap(bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  encode(get_inode()->version, bl);
  encode(get_inode()->ctime, bl);
  encode_snap(bl);
  ENCODE_FINISH(bl);
}

// 副本按快照锁消息恢复域关系，并保留较新的变更时间。
void CInode::decode_lock_isnap(bufferlist::const_iterator& p)
{
  ceph_assert(!is_auth());
  auto _inode = allocate_inode(*get_inode());
  DECODE_START(1, p);
  decode(_inode->version, p);
  utime_t tm;
  decode(tm, p);
  if (_inode->ctime < tm) _inode->ctime = tm;
  decode_snap(p);
  DECODE_FINISH(p);
  reset_inode(std::move(_inode));
}

// 将文件锁记录与对应的 inode 版本一起同步。
void CInode::encode_lock_iflock(bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  encode(get_inode()->version, bl);
  _encode_file_locks(bl);
  ENCODE_FINISH(bl);
}

// 副本恢复客户端文件锁记录，不触及其他字段锁的内容。
void CInode::decode_lock_iflock(bufferlist::const_iterator& p)
{
  ceph_assert(!is_auth());
  auto _inode = allocate_inode(*get_inode());
  DECODE_START(1, p);
  decode(_inode->version, p);
  _decode_file_locks(p);
  DECODE_FINISH(p);
  reset_inode(std::move(_inode));
}

// 策略锁按目录与非目录区分布局、配额和可选元数据。
void CInode::encode_lock_ipolicy(bufferlist& bl)
{
  ENCODE_START(4, 1, bl);
  // 只有目录携带默认布局、配额及导出策略。
  if (is_dir()) {
    encode(get_inode()->version, bl);
    encode(get_inode()->ctime, bl);
    encode(get_inode()->layout, bl, mdcache->mds->mdsmap->get_up_features());
    encode(get_inode()->quota, bl);
    encode(get_inode()->export_pin, bl);
    encode(get_inode()->flags, bl);
    encode(get_inode()->export_ephemeral_random_pin, bl);
    encode(get_inode()->optmetadata, bl);
  } else {
    // 非目录只传策略标志和可选元数据。
    encode(get_inode()->flags, bl);
    encode(get_inode()->optmetadata, bl);
  }
  ENCODE_FINISH(bl);
}

// 副本应用策略后再通知迁移与隔离处理路径。
void CInode::decode_lock_ipolicy(bufferlist::const_iterator& p)
{
  ceph_assert(!is_auth());
  // 提前保留旧隔离状态，便于识别真正的状态切换。
  const bool was_quarantined = get_inode()->has_quarantined();
  auto _inode = allocate_inode(*get_inode());
  DECODE_START(4, p);
  if (is_dir()) {
    decode(_inode->version, p);
    utime_t tm;
    decode(tm, p);
    if (_inode->ctime < tm)
      _inode->ctime = tm;
    decode(_inode->layout, p);
    decode(_inode->quota, p);
    decode(_inode->export_pin, p);
    // 第二版起目录才传标志和随机固定概率。
    if (struct_v >= 2) {
      decode(_inode->flags, p);
      decode(_inode->export_ephemeral_random_pin, p);
    }
    // 第四版增加可选元数据。
    if (struct_v >= 4) {
      decode(_inode->optmetadata, p);
    }
  } else {
    // 非目录直到第三版才携带策略标志。
    if (struct_v >= 3) {
      decode(_inode->flags, p);
    }
    if (struct_v >= 4) {
      decode(_inode->optmetadata, p);
    }
  }
  DECODE_FINISH(p);

  const bool is_quarantined = _inode->has_quarantined();
  // 用替换前后的显式目标和分布式固定标志判定放置变化。
  bool pin_updated = (get_inode()->export_pin != _inode->export_pin) ||
		     (get_inode()->get_ephemeral_distributed_pin() !=
		      _inode->get_ephemeral_distributed_pin());
  reset_inode(std::move(_inode));
  // 先发布新 inode，迁移判断才能读到新策略。
  maybe_export_pin(pin_updated);

  // 只有子卷根的隔离状态翻转才通知缓存更新。
  if (snaprealm && snaprealm->get_subvolume_ino() == ino() &&
      was_quarantined != is_quarantined) {
    mdcache->handle_quarantine_policy_update(this, was_quarantined,
                                             is_quarantined);
  }
}

// 各锁共用快照区间前缀，负载按锁类型单独选择。
void CInode::encode_lock_state(int type, bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  encode(first, bl);
  // 基础 inode 无主目录项，编码时省去第二个起点。
  if (!is_base())
    encode(parent->first, bl);

  // 每次只发送该锁所保护的数据，接收方须使用相同类型。
  switch (type) {
  case CEPH_LOCK_IAUTH:
    encode_lock_iauth(bl);
    break;

  case CEPH_LOCK_ILINK:
    encode_lock_ilink(bl);
    break;

  case CEPH_LOCK_IDFT:
    encode_lock_idft(bl);
    break;

  case CEPH_LOCK_IFILE:
    encode_lock_ifile(bl);
    break;

  case CEPH_LOCK_INEST:
    encode_lock_inest(bl);
    break;
    
  case CEPH_LOCK_IXATTR:
    encode_lock_ixattr(bl);
    break;

  case CEPH_LOCK_ISNAP:
    encode_lock_isnap(bl);
    break;

  case CEPH_LOCK_IFLOCK:
    encode_lock_iflock(bl);
    break;

  case CEPH_LOCK_IPOLICY:
    encode_lock_ipolicy(bl);
    break;
  
  default:
    // 本地协调锁等没有对应的同步格式，不能走此接口。
    ceph_abort();
  }
  ENCODE_FINISH(bl);
}

/* for more info on scatterlocks, see comments by Locker::scatter_writebehind */

// 先同步快照区间，再将剩余字节交给指定锁的解码器。
void CInode::decode_lock_state(int type, const bufferlist& bl)
{
  auto p = bl.cbegin();

  DECODE_START(1, p);

  snapid_t newfirst;
  using ceph::decode;
  decode(newfirst, p);
  // inode 为本地权威时保留自己的区间起点。
  if (!is_auth() && newfirst != first) {
    dout(10) << __func__ << " first " << first << " -> " << newfirst << dendl;
    first = newfirst;
  }
  if (!is_base()) {
    decode(newfirst, p);
    // 主目录项的权威归属单独判断，不能套用 inode 的角色。
    if (!parent->is_auth() && newfirst != parent->first) {
      dout(10) << __func__ << " parent first " << first << " -> " << newfirst << dendl;
      parent->first = newfirst;
    }
  }

  // 按发端相同的锁编号解码，不能由剩余字节推测字段类型。
  switch (type) {
  case CEPH_LOCK_IAUTH:
    decode_lock_iauth(p);
    break;

  case CEPH_LOCK_ILINK:
    decode_lock_ilink(p);
    break;

  case CEPH_LOCK_IDFT:
    decode_lock_idft(p);
    break;

  case CEPH_LOCK_IFILE:
    decode_lock_ifile(p);
    break;

  case CEPH_LOCK_INEST:
    decode_lock_inest(p);
    break;

  case CEPH_LOCK_IXATTR:
    decode_lock_ixattr(p);
    break;

  case CEPH_LOCK_ISNAP:
    decode_lock_isnap(p);
    break;

  case CEPH_LOCK_IFLOCK:
    decode_lock_iflock(p);
    break;

  case CEPH_LOCK_IPOLICY:
    decode_lock_ipolicy(p);
    break;

  default:
    ceph_abort();
  }
  DECODE_FINISH(p);
}


// 任一分散锁仍脏或正在刷写都算尚未结清。
bool CInode::is_dirty_scattered()
{
  return
    filelock.is_dirty_or_flushing() ||
    nestlock.is_dirty_or_flushing() ||
    dirfragtreelock.is_dirty_or_flushing();
}

// 同时移除直属统计、递归统计和分片树的锁内脏记录。
void CInode::clear_scatter_dirty()
{
  filelock.remove_dirty();
  nestlock.remove_dirty();
  dirfragtreelock.remove_dirty();
}

// 按锁类型摘除对应的日志段节点，保留其余待写项。
void CInode::clear_dirty_scattered(int type)
{
  dout(10) << __func__ << " " << type << " on " << *this << dendl;
  ceph_assert(is_dir());
  switch (type) {
  case CEPH_LOCK_IFILE:
    item_dirty_dirfrag_dir.remove_myself();
    break;

  case CEPH_LOCK_INEST:
    item_dirty_dirfrag_nest.remove_myself();
    break;

  case CEPH_LOCK_IDFT:
    item_dirty_dirfrag_dirfragtree.remove_myself();
    break;

  default:
    ceph_abort();
  }
}


/*
 * when we initially scatter a lock, we need to check if any of the dirfrags
 * have out of date accounted_rstat/fragstat.  if so, mark the lock stale.
 */
/* for more info on scatterlocks, see comments by Locker::scatter_writebehind */
// 权威端开始分散更新前检查本地分片是否跟上汇总版本。
void CInode::start_scatter(ScatterLock *lock)
{
  dout(10) << __func__ << " " << *lock << " on " << *this << dendl;
  ceph_assert(is_auth());
  const auto& pi = get_projected_inode();

  for (const auto &p : dirfrags) {
    frag_t fg = p.first;
    CDir *dir = p.second;
    const auto& pf = dir->get_projected_fnode();
    dout(20) << fg << " " << *dir << dendl;

    // 远端负责的分片由其权威端更新基线。
    if (!dir->is_auth())
      continue;

    switch (lock->get_type()) {
    case CEPH_LOCK_IFILE:
      // 直属统计以目录汇总版本对照分片已入账版本。
      finish_scatter_update(lock, dir, pi->dirstat.version, pf->accounted_fragstat.version);
      break;

    case CEPH_LOCK_INEST:
      // 递归统计使用独立版本，不能和直属统计混用。
      finish_scatter_update(lock, dir, pi->rstat.version, pf->accounted_rstat.version);
      break;

    case CEPH_LOCK_IDFT:
      // 分片树没有数值基线，直接撤销分片上的待同步标志。
      dir->state_clear(CDir::STATE_DIRTYDFT);
      break;
    }
  }
}


// 让分片基线变更存活到日志完成，再应用投影和释放锁。
class C_Inode_FragUpdate : public MDSLogContextBase {
protected:
  // 所属 inode 提供 MDS 和完成入口。
  CInode *in;
  // 分片在日志等待期间由变更持有权威固定。
  CDir *dir;
  // 强引用保留投影、锁和日志段归属。
  MutationRef mut;
  // 日志回调与分片所属缓存共用同一个 MDS。
  MDSRank *get_mds() override {return in->mdcache->mds;}
  // 此回调不按 r 分支，进入 finish 就应用投影并清理变更。
  void finish(int r) override {
    in->_finish_frag_update(dir, mut);
  }    

public:
  C_Inode_FragUpdate(CInode *i, CDir *d, MutationRef& m) : in(i), dir(d), mut(m) {}
};

// 在分片权威端把过期入账基线推进到 inode 汇总版本。
void CInode::finish_scatter_update(ScatterLock *lock, CDir *dir,
				   version_t inode_version, version_t dir_accounted_version)
{
  frag_t fg = dir->get_frag();
  ceph_assert(dir->is_auth());

  // 已冻结或尚未载入的分片本轮不写基线。
  if (dir->is_frozen()) {
    dout(10) << __func__ << " " << fg << " frozen, marking " << *lock << " stale " << *dir << dendl;
  } else if (dir->get_version() == 0) {
    dout(10) << __func__ << " " << fg << " not loaded, marking " << *lock << " stale " << *dir << dendl;
  } else {
    // 版本一致时无需另起一笔日志更新。
    if (dir_accounted_version != inode_version) {
      dout(10) << __func__ << " " << fg << " journaling accounted scatterstat update v" << inode_version << dendl;

      MDLog *mdlog = mdcache->mds->mdlog;
      MutationRef mut(new MutationImpl());
      // 将后续分片投影和可能产生的脏锁归入当前段。
      mut->ls = mdlog->get_current_segment();

      auto pf = dir->project_fnode(mut);

      std::string_view ename;
      switch (lock->get_type()) {
      case CEPH_LOCK_IFILE:
	// 以当前直属统计重新建立基线，避免下一轮重复累加。
	pf->fragstat.version = inode_version;
	pf->accounted_fragstat = pf->fragstat;
	ename = "lock ifile accounted scatter stat update";
	break;
      case CEPH_LOCK_INEST:
	// 递归统计也先对齐，再吸收本地尚未传播的变化。
	pf->rstat.version = inode_version;
	pf->accounted_rstat = pf->rstat;
	ename = "lock inest accounted scatter stat update";

	// inode 为副本且锁允许分散写时，将子项增量并入权威片。
	if (!is_auth() && lock->get_state() == LOCK_MIX) {
	  dout(10) << __func__ << " try to assimilate dirty rstat on " 
	    << *dir << dendl; 
	  dir->assimilate_dirty_rstat_inodes(mut);
       }

	break;
      default:
	ceph_abort();
      }
	
      EUpdate *le = new EUpdate(mdlog, ename);
      // 把分片及其路径上下文放入同一日志事件。
      le->metablob.add_dir_context(dir);
      le->metablob.add_dir(dir, true);
      
      ceph_assert(!dir->is_frozen());
      // 固定分片归属直至日志回调清理变更。
      mut->auth_pin(dir);

      if (lock->get_type() == CEPH_LOCK_INEST && 
	  !is_auth() && lock->get_state() == LOCK_MIX) {
        dout(10) << __func__ << " finish assimilating dirty rstat on " 
          << *dir << dendl; 
        // 将刚吸收的子项变更也附在本次日志中。
        dir->assimilate_dirty_rstat_inodes_finish(&le->metablob);

        // 吸收后仍有差额时必须保留下一轮递归汇总任务。
        if (!(pf->rstat == pf->accounted_rstat)) {
          if (!mut->is_wrlocked(&nestlock)) {
            // 变更尚未持有递归统计写锁时补取，直到投影应用后才释放。
            mdcache->mds->locker->wrlock_force(&nestlock, mut);
          }

          // 同时通知锁管理器并让日志段跟踪待归集的分片。
          mdcache->mds->locker->mark_updated_scatterlock(&nestlock);
          mut->ls->dirty_dirfrag_nest.push_back(&item_dirty_dirfrag_nest);
        }
      }

      // 为此次分片更新预留版本，提交后由日志上下文接手。
      pf->version = dir->pre_dirty();
      
      // 将变更交给日志完成上下文，不能在提交点提前放锁。
      mdlog->submit_entry(le, new C_Inode_FragUpdate(this, dir, mut));
    } else {
      dout(10) << __func__ << " " << fg << " accounted " << *lock
	       << " scatter stat unchanged at v" << dir_accounted_version << dendl;
    }
  }
}

// 日志完成后先发布投影，再放锁并清理变更的固定引用。
void CInode::_finish_frag_update(CDir *dir, MutationRef& mut)
{
  dout(10) << __func__ << " on " << *dir << dendl;
  mut->apply();
  mdcache->mds->locker->drop_locks(mut.get());
  mut->cleanup();
}


/*
 * when we gather a lock, we need to assimilate dirfrag changes into the inode
 * state.  it's possible we can't update the dirfrag accounted_rstat/fragstat
 * because the frag is auth and frozen, or that the replica couldn't for the same
 * reason.  hopefully it will get updated the next time the lock cycles.
 *
 * we have two dimensions of behavior:
 *  - we may be (auth and !frozen), and able to update, or not.
 *  - the frag may be stale, or not.
 *
 * if the frag is non-stale, we want to assimilate the diff into the
 * inode, regardless of whether it's auth or updateable.
 *
 * if we update the frag, we want to set accounted_fragstat = frag,
 * both if we took the diff or it was stale and we are making it
 * un-stale.
 */
/* for more info on scatterlocks, see comments by Locker::scatter_writebehind */
// Locker 已取分散锁的写锁并投影 inode，此处汇总增量并用完整分片集校验总数。
void CInode::finish_scatter_gather_update(int type, MutationRef& mut)
{
  LogChannelRef clog = mdcache->mds->clog;

  dout(10) << __func__ << " " << type << " on " << *this << dendl;
  ceph_assert(is_auth());

  switch (type) {
  case CEPH_LOCK_IFILE:
    {
      // 临时树用于核对覆盖范围，不改变正式路由。
      fragtree_t tmpdft = dirfragtree;
      struct frag_info_t dirstat;
      bool dirstat_valid = true;

      // adjust summation
      ceph_assert(is_auth());
      auto pi = _get_projected_inode();

      bool touched_mtime = false, touched_chattr = false;
      dout(20) << "  orig dirstat " << pi->dirstat << dendl;
      // 先推进汇总版本，此轮只接受以上一版为基线的增量。
      pi->dirstat.version++;
      for (const auto &p : dirfrags) {
	frag_t fg = p.first;
	CDir *dir = p.second;
	dout(20) << fg << " " << *dir << dendl;

	bool update;
	// 未载入片会使全量校验失效，只有本地未冻结权威片可写。
	if (dir->get_version() != 0) {
	  update = dir->is_auth() && !dir->is_frozen();
	} else {
	  update = false;
	  dirstat_valid = false;
	}

	CDir::fnode_const_ptr pf;
	// 可写片先固定再投影，其他片仍能提供已有统计。
	if (update) {
	  mut->auth_pin(dir);
	  pf = dir->project_fnode(mut);
	} else {
	  // 无权修改分片时仍读取其最新投影参与差额判断。
	  pf = dir->get_projected_fnode();
	}

	// 基线落后时跳过差额，以免重复计入此前已吸收的变化。
	if (pf->accounted_fragstat.version == pi->dirstat.version - 1) {
	  dout(20) << fg << "           fragstat " << pf->fragstat << dendl;
	  dout(20) << fg << " accounted_fragstat " << pf->accounted_fragstat << dendl;
	  // 汇总差额时同时记录时间和变更计数是否需要传播。
	  pi->dirstat.add_delta(pf->fragstat, pf->accounted_fragstat, &touched_mtime, &touched_chattr);
	} else {
	  dout(20) << fg << " skipping STALE accounted_fragstat " << pf->accounted_fragstat << dendl;
	}

	// 文件或子目录计数为负时按校验配置报错，允许继续时归零。
	if (pf->fragstat.nfiles < 0 ||
	    pf->fragstat.nsubdirs < 0) {
	  clog->error() << "bad/negative dir size on "
			<< dir->dirfrag() << " " << pf->fragstat;
	  ceph_assert(!"bad/negative fragstat" == g_conf()->mds_verify_scatter);

	  auto _pf = const_cast<fnode_t*>(pf.get());
	  if (pf->fragstat.nfiles < 0)
	    _pf->fragstat.nfiles = 0;
	  if (pf->fragstat.nsubdirs < 0)
	    _pf->fragstat.nsubdirs = 0;
	}

	// 可写片即使跳过了过期差额也要重建基线并预留分片版本。
	if (update) {
	  auto _pf = const_cast<fnode_t*>(pf.get());
	  _pf->accounted_fragstat = _pf->fragstat;
	  _pf->fragstat.version = _pf->accounted_fragstat.version = pi->dirstat.version;
	  _pf->version = dir->pre_dirty();
	  dout(10) << fg << " updated accounted_fragstat " << pf->fragstat << " on " << *dir << dendl;
	}

	// 独立累加分片总数，供增量结果交叉核对。
	tmpdft.force_to_leaf(g_ceph_context, fg);
	dirstat.add(pf->fragstat);
      }
      // 只有分片增量触及相应字段时才推进目录时间或变更计数。
      if (touched_mtime)
	pi->mtime = pi->ctime = pi->dirstat.mtime;
      if (touched_chattr)
	pi->change_attr++;

      dout(20) << " final dirstat " << pi->dirstat << dendl;

      // 两种结果不一致时先检查是否缺片，部分和不能替代总数。
      if (dirstat_valid && !dirstat.same_sums(pi->dirstat)) {
        frag_vec_t leaves;
        tmpdft.get_leaves_under(frag_t(), leaves);
	for (const auto& leaf : leaves) {
	  if (!dirfrags.count(leaf)) {
	    dirstat_valid = false;
	    break;
	  }
        }
	if (dirstat_valid) {
	  // 主动修复允许出现差异，正常汇总则按校验设置报告。
	  if (state_test(CInode::STATE_REPAIRSTATS)) {
	    dout(20) << " dirstat mismatch, fixing" << dendl;
	  } else {
	    clog->error() << "unmatched fragstat on " << ino() << ", inode has "
			  << pi->dirstat << ", dirfrags have " << dirstat;
	    ceph_assert(!"unmatched fragstat" == g_conf()->mds_verify_scatter);
	  }
	  // trust the dirfrags for now
	  // 全量纠正计数时保留本轮版本及较新的时间和变更计数。
	  version_t v = pi->dirstat.version;
	  if (pi->dirstat.mtime > dirstat.mtime)
	    dirstat.mtime = pi->dirstat.mtime;
	  if (pi->dirstat.change_attr > dirstat.change_attr)
	    dirstat.change_attr = pi->dirstat.change_attr;
	  pi->dirstat = dirstat;
	  pi->dirstat.version = v;
	}
      }

      // 最后检查目录总数，缺片时也不能让负数继续传播。
      if (pi->dirstat.nfiles < 0 || pi->dirstat.nsubdirs < 0) {
        std::string path;
	make_trimmed_path_string(path);
	clog->error() << "Inconsistent statistics detected: fragstat on inode "
                      << ino() << " (" << path << "), inode has " << pi->dirstat;
	ceph_assert(!"bad/negative fragstat" == g_conf()->mds_verify_scatter);

	// 非严格校验路径分别把负的文件数和子目录数截到零。
	if (pi->dirstat.nfiles < 0)
	  pi->dirstat.nfiles = 0;
	if (pi->dirstat.nsubdirs < 0)
	  pi->dirstat.nsubdirs = 0;
      }
    }
    break;

  case CEPH_LOCK_INEST:
    {
      // adjust summation
      ceph_assert(is_auth());

      fragtree_t tmpdft = dirfragtree;
      nest_info_t rstat;
      bool rstat_valid = true;

      // 递归目录数包含自身，快照数先计入本地域创建的快照。
      rstat.rsubdirs = 1;
      if (const sr_t *srnode = get_projected_srnode(); srnode)
	rstat.rsnaps = srnode->snaps.size();

      auto pi = _get_projected_inode();
      dout(20) << "  orig rstat " << pi->rstat << dendl;
      // 单独推进递归版本，逐片核对上次已入账的递归统计。
      pi->rstat.version++;
      for (const auto &p : dirfrags) {
	frag_t fg = p.first;
	CDir *dir = p.second;
	dout(20) << fg << " " << *dir << dendl;

	bool update;
	// 零版本片未载入，既不能更新也不能用来验证全量结果。
	if (dir->get_version() != 0) {
	  update = dir->is_auth() && !dir->is_frozen();
	} else {
	  update = false;
	  rstat_valid = false;
	}

	CDir::fnode_const_ptr pf;
	if (update) {
	  // 只有可写片需要随本次变更固定并创建投影。
	  mut->auth_pin(dir);
	  pf = dir->project_fnode(mut);
	} else {
	  pf = dir->get_projected_fnode();
	}

	// 仅基线与上一轮吻合时才传播该片的未入账差额。
	if (pf->accounted_rstat.version == pi->rstat.version-1) {
	  // only pull this frag's dirty rstat inodes into the frag if
	  // the frag is non-stale and updateable.  if it's stale,
	  // that info will just get thrown out!
	  if (update)
	    // 先吸收子 inode 积压的变化，随后再计算分片差额。
	    dir->assimilate_dirty_rstat_inodes(mut);

	  dout(20) << fg << "           rstat " << pf->rstat << dendl;
	  dout(20) << fg << " accounted_rstat " << pf->accounted_rstat << dendl;
	  dout(20) << fg << " dirty_old_rstat " << dir->dirty_old_rstat << dendl;
	  // 头版本从分片起点一直覆盖到当前视图。
	  mdcache->project_rstat_frag_to_inode(pf->rstat, pf->accounted_rstat,
					       dir->first, CEPH_NOSNAP, this, true);
	  // 旧快照差额按各自闭区间投到对应的历史版本。
	  for (auto &p : dir->dirty_old_rstat) {
	    mdcache->project_rstat_frag_to_inode(p.second.rstat, p.second.accounted_rstat,
						 p.second.first, p.first, this, true);
          }
	  if (update)  // dir contents not valid if frozen or non-auth
	    dir->check_rstats();
	} else {
	  dout(20) << fg << " skipping STALE accounted_rstat " << pf->accounted_rstat << dendl;
	}
	// 可写片对齐新基线并清空已处理的旧区间记录。
	if (update) {
	  auto _pf = const_cast<fnode_t*>(pf.get());
	  _pf->accounted_rstat = pf->rstat;
	  _pf->rstat.version = _pf->accounted_rstat.version = pi->rstat.version;
	  _pf->version = dir->pre_dirty();
	  // 基线更新后旧快照差额不能留给下一轮再次计算。
	  dir->dirty_old_rstat.clear();
	  dir->check_rstats();
	  dout(10) << fg << " updated accounted_rstat " << pf->rstat << " on " << *dir << dendl;
	}

	// 用分片当前值另算递归总数，同时核对叶子覆盖。
	tmpdft.force_to_leaf(g_ceph_context, fg);
	rstat.add(pf->rstat);
      }
      dout(20) << " final rstat " << pi->rstat << dendl;

      // 总数不匹配时，必须确认没有缺片才允许用重算值纠正。
      if (rstat_valid && !rstat.same_sums(pi->rstat)) {
        frag_vec_t leaves;
        tmpdft.get_leaves_under(frag_t(), leaves);
        for (const auto& leaf : leaves) {
          if (!dirfrags.count(leaf)) {
	    rstat_valid = false;
	    break;
	  }
        }
	if (rstat_valid) {
	  if (state_test(CInode::STATE_REPAIRSTATS)) {
	    dout(20) << " rstat mismatch, fixing" << dendl;
	  } else {
	    clog->error() << "inconsistent rstat on inode " << ino()
                          << ", inode has " << pi->rstat
                          << ", directory fragments have " << rstat;
	    ceph_assert(!"unmatched rstat" == g_conf()->mds_verify_scatter);
	  }
	  // trust the dirfrag for now
	  // 重算不能倒退递归变更时间或丢失本轮版本。
	  version_t v = pi->rstat.version;
	  if (pi->rstat.rctime > rstat.rctime)
	    rstat.rctime = pi->rstat.rctime;
	  pi->rstat = rstat;
	  pi->rstat.version = v;
	}
      }

      // 递归用量汇总后通知客户端更新配额视图。
      mdcache->broadcast_quota_to_client(this);
    }
    break;

  // 分片树锁不需要数值汇总。
  case CEPH_LOCK_IDFT:
    break;

  default:
    ceph_abort();
  }
}

// 把刚更新的入账基线和相关子项纳入同一元数据日志。
void CInode::finish_scatter_gather_update_accounted(int type, EMetaBlob *metablob)
{
  dout(10) << __func__ << " " << type << " on " << *this << dendl;
  ceph_assert(is_auth());

  for (const auto &p : dirfrags) {
    CDir *dir = p.second;
    // 跳过未投影的远端、未载入和冻结分片。
    if (!dir->is_auth() || dir->get_version() == 0 || dir->is_frozen())
      continue;
    
    if (type == CEPH_LOCK_IDFT)
      continue;  // nothing to do.

    // 递归汇总还要补入吸收过的子 inode 记录。
    if (type == CEPH_LOCK_INEST)
      dir->assimilate_dirty_rstat_inodes_finish(metablob);

    dout(10) << " journaling updated frag accounted_ on " << *dir << dendl;
    // 这里消费前面准备的投影，不能在填日志时重新取一份基线。
    ceph_assert(dir->is_projected());
    // 把可写片的投影作为脏目录写入日志体。
    metablob->add_dir(dir, true);
  }
}

// waiting

// 自身冻结或父分片冻结都能阻止正常修改。
bool CInode::is_frozen() const
{
  if (is_frozen_inode()) return true;
  if (parent && parent->dir->is_frozen()) return true;
  return false;
}

// 只查询从父分片继承的目录冻结状态。
bool CInode::is_frozen_dir() const
{
  if (parent && parent->dir->is_frozen_dir()) return true;
  return false;
}

// 同时检查 inode 和上层分片是否正在等待冻结。
bool CInode::is_freezing() const
{
  if (is_freezing_inode()) return true;
  if (parent && parent->dir->is_freezing()) return true;
  return false;
}

// 按分片号排队，整张等待表共享一个缓存固定。
void CInode::add_dir_waiter(frag_t fg, MDSContext *c)
{
  if (waiting_on_dir.empty())
    get(PIN_DIRWAITER);
  waiting_on_dir[fg].push_back(c);
  dout(10) << __func__ << " frag " << fg << " " << c << " on " << *this << dendl;
}

// 只取走指定分片的回调，实际调度由调用者负责。
void CInode::take_dir_waiting(frag_t fg, MDSContext::vec& ls)
{
  if (waiting_on_dir.empty())
    return;

  auto it = waiting_on_dir.find(fg);
  if (it != waiting_on_dir.end()) {
    dout(10) << __func__ << " frag " << fg << " on " << *this << dendl;
    auto& waiting = it->second;
    ls.insert(ls.end(), waiting.begin(), waiting.end());
    waiting_on_dir.erase(it);

    // 最后一个分片队列移走后才能解除等待引用。
    if (waiting_on_dir.empty())
      put(PIN_DIRWAITER);
  }
}

// 将等待者放到实际能解除阻塞的 inode 或父分片。
void CInode::add_waiter(uint64_t tag, MDSContext *c) 
{
  dout(10) << __func__ << " tag " << std::hex << tag << std::dec << " " << c
	   << " !ambig " << !state_test(STATE_AMBIGUOUSAUTH)
	   << " !frozen " << !is_frozen_inode()
	   << " !freezing " << !is_freezing_inode()
	   << dendl;
  // wait on the directory?
  //  make sure its not the inode that is explicitly ambiguous|freezing|frozen
  // 本地没有对应的归属歧义或冻结时，等待条件来自上层。
  if (((tag & WAIT_SINGLEAUTH) && !state_test(STATE_AMBIGUOUSAUTH)) ||
      ((tag & WAIT_UNFREEZE) &&
       !is_frozen_inode() && !is_freezing_inode() && !is_frozen_auth_pin())) {
    dout(15) << "passing waiter up tree" << dendl;
    parent->dir->add_waiter(tag, c);
    return;
  }
  dout(15) << "taking waiter here" << dendl;
  // 本 inode 自身的阻塞由本地状态切换唤醒。
  MDSCacheObject::add_waiter(tag, c);
}

// 按事件掩码移交回调，目录事件还要排空分片专用队列。
void CInode::take_waiting(uint64_t mask, MDSContext::vec& ls)
{
  if ((mask & WAIT_DIR) && !waiting_on_dir.empty()) {
    // take all dentry waiters
    // 通用目录事件不区分分片号，要把各片的回调全部移交。
    while (!waiting_on_dir.empty()) {
      auto it = waiting_on_dir.begin();
      dout(10) << __func__ << " dirfrag " << it->first << " on " << *this << dendl;
      auto& waiting = it->second;
      ls.insert(ls.end(), waiting.begin(), waiting.end());
      waiting_on_dir.erase(it);
    }
    // 全部分片只共享一次固定，排空后统一释放。
    put(PIN_DIRWAITER);
  }

  // waiting
  // 继续收集通用等待队列中匹配的事件。
  MDSCacheObject::take_waiting(mask, ls);
}

// 权威固定减少后检查是否满足延迟冻结条件。
void CInode::maybe_finish_freeze_inode()
{
  CDir *dir = get_parent_dir();
  // 仍有多余固定或父分片暂时禁止冻结时继续等待。
  if (auth_pins > auth_pin_freeze_allowance || dir->frozen_inode_suppressed)
    return;

  dout(10) << "maybe_finish_freeze_inode - frozen" << dendl;
  ceph_assert(auth_pins == auth_pin_freeze_allowance);
  // 先取得冻结引用再放掉过渡引用，保持对象存活。
  get(PIN_FROZEN);
  put(PIN_FREEZING);
  state_clear(STATE_FREEZING);
  state_set(STATE_FROZEN);

  // 从等待链转入父分片冻结计数后才通知等待者。
  item_freezing_inode.remove_myself();
  dir->num_frozen_inodes++;

  finish_waiting(WAIT_FROZEN);
}

// 尝试冻结 inode，允许发起方保留指定数量的权威固定。
bool CInode::freeze_inode(int auth_pin_allowance)
{
  CDir *dir = get_parent_dir();
  ceph_assert(dir);

  // 保留量必须为正，且不能超过当前持有数。
  ceph_assert(auth_pin_allowance > 0);  // otherwise we need to adjust parent's nested_auth_pins
  ceph_assert(auth_pins >= auth_pin_allowance);
  // 已达到保留量且父分片允许时可以同步完成。
  if (auth_pins == auth_pin_allowance && !dir->frozen_inode_suppressed) {
    dout(10) << "freeze_inode - frozen" << dendl;
    // 重复检查已冻结对象不能再次增加父分片计数。
    if (!state_test(STATE_FROZEN)) {
      get(PIN_FROZEN);
      state_set(STATE_FROZEN);
      dir->num_frozen_inodes++;
    }
    return true;
  }

  dout(10) << "freeze_inode - waiting for auth_pins to drop to " << auth_pin_allowance << dendl;
  // 保存完成门槛并在父分片登记尚未冻结的 inode。
  auth_pin_freeze_allowance = auth_pin_allowance;
  dir->freezing_inodes.push_back(&item_freezing_inode);

  // 过渡引用维持等待期间的生命期，完成冻结时换成冻结引用。
  get(PIN_FREEZING);
  state_set(STATE_FREEZING);

  // 缓存的锁可能留有权威固定，先失效父分片上的相关缓存。
  if (!dir->lock_caches_with_auth_pins.empty())
    mdcache->mds->locker->invalidate_lock_caches(dir);

  static const int lock_types[] = {
    CEPH_LOCK_IQUIESCE,
    CEPH_LOCK_IVERSION,
    CEPH_LOCK_IFILE,
    CEPH_LOCK_IAUTH,
    CEPH_LOCK_ILINK,
    CEPH_LOCK_IDFT,
    CEPH_LOCK_IXATTR,
    CEPH_LOCK_ISNAP,
    CEPH_LOCK_INEST,
    CEPH_LOCK_IFLOCK,
    CEPH_LOCK_IPOLICY,
    0
  };
  // 逐个检查 inode 字段锁，迫使缓存持有者归还引用。
  for (int i = 0; lock_types[i]; ++i) {
    auto lock = get_lock(lock_types[i]);
    if (lock->is_cached())
      mdcache->mds->locker->invalidate_lock_caches(lock);
  }
  // invalidate_lock_caches() may decrease dir->frozen_inode_suppressed
  // and finish freezing the inode
  // 失效过程中可能已经完成冻结，返回当下的实际状态。
  return state_test(STATE_FROZEN);
}

// 取消在途冻结或解除已完成冻结，分别回收对应的记账。
void CInode::unfreeze_inode(MDSContext::vec& finished) 
{
  dout(10) << __func__ << dendl;
  if (state_test(STATE_FREEZING)) {
    state_clear(STATE_FREEZING);
    put(PIN_FREEZING);
    // 尚在等待时只需从父分片待冻链摘除。
    item_freezing_inode.remove_myself();
  } else if (state_test(STATE_FROZEN)) {
    state_clear(STATE_FROZEN);
    put(PIN_FROZEN);
    // 已完成冻结的对象才占用父分片冻结计数。
    get_parent_dir()->num_frozen_inodes--;
  } else 
    ceph_abort();
  // 收集解冻等待者，交由调用方决定何时调度。
  take_waiting(WAIT_UNFREEZE, finished);
}

// 解冻只把等待者交给 MDS 调度，Locker 登记的重试请求还要重新分派并检查锁。
void CInode::unfreeze_inode()
{
    MDSContext::vec finished;
    unfreeze_inode(finished);
    mdcache->mds->queue_waiters(finished);
}

// 在已经冻结的 inode 上额外禁止取得权威固定。
void CInode::freeze_auth_pin()
{
  ceph_assert(state_test(CInode::STATE_FROZEN));
  state_set(CInode::STATE_FROZENAUTHPIN);
  get_parent_dir()->num_frozen_inodes++;
}

// 撤销额外限制并归还其单独占用的父分片计数。
void CInode::unfreeze_auth_pin()
{
  ceph_assert(state_test(CInode::STATE_FROZENAUTHPIN));
  state_clear(CInode::STATE_FROZENAUTHPIN);
  get_parent_dir()->num_frozen_inodes--;
  // 常规冻结仍有效时保留等待者，避免过早重试。
  if (!state_test(STATE_FREEZING|STATE_FROZEN)) {
    MDSContext::vec finished;
    take_waiting(WAIT_UNFREEZE, finished);
    mdcache->mds->queue_waiters(finished);
  }
}

// 确认权威归属唯一后提取等待这一条件的请求。
void CInode::clear_ambiguous_auth(MDSContext::vec& finished)
{
  ceph_assert(state_test(CInode::STATE_AMBIGUOUSAUTH));
  state_clear(CInode::STATE_AMBIGUOUSAUTH);
  // 先清除歧义标志，再移交需要唯一权威端的请求。
  take_waiting(CInode::WAIT_SINGLEAUTH, finished);
}

// 将解除归属歧义后可重试的请求交给 MDS 调度。
void CInode::clear_ambiguous_auth()
{
  MDSContext::vec finished;
  clear_ambiguous_auth(finished);
  mdcache->mds->queue_waiters(finished);
}

// auth_pins
// 检查本地和父链是否允许取得权威固定，可选返回阻塞原因。
bool CInode::can_auth_pin(int *err_ret) const {
  int err;
  // 副本无权固定，权威端处于冻结阶段则报告导出阻塞。
  if (!is_auth()) {
    dout(20) << __func__ << ": error - no auth" << dendl;
    err = ERR_NOT_AUTH;
  } else if (is_freezing_inode() || is_frozen_inode() || is_frozen_auth_pin()) {
    dout(20) << __func__ << ": error - exporting inode" << dendl;
    err = ERR_EXPORTING_INODE;
  } else {
    // 本地通过仍要检查父目录项所在子树的限制。
    if (parent)
      return parent->can_auth_pin(err_ret);
    dout(20) << __func__ << ": auth!" << dendl;
    err = 0;
  }
  // 仅失败时填写可选错误输出。
  if (err && err_ret)
    *err_ret = err;
  return !err;
}

// 此处只记账，调用者须自行判断能否固定，已冻结时也不会在这里排队。
void CInode::auth_pin(void *by) 
{
  // 零到一时才额外取得缓存引用。
  if (auth_pins == 0)
    get(PIN_AUTHPIN);
  auth_pins++;

#ifdef MDS_AUTHPIN_SET
  auth_pin_set.insert(by);
#endif

  dout(10) << "auth_pin by " << by << " on " << *this << " now " << auth_pins << dendl;
  
  // 上层冻结判断依赖实际固定次数，不能只在首次固定时递增。
  if (parent)
    parent->adjust_nested_auth_pins(1, this);
}

// 归还权威固定，并在父链计数同步后复查延迟冻结。
void CInode::auth_unpin(void *by) 
{
  auth_pins--;

#ifdef MDS_AUTHPIN_SET
  {
    auto it = auth_pin_set.find(by);
    ceph_assert(it != auth_pin_set.end());
    auth_pin_set.erase(it);
  }
#endif

  // 最后一次释放才解除共享缓存引用。
  if (auth_pins == 0)
    put(PIN_AUTHPIN);
  
  dout(10) << "auth_unpin by " << by << " on " << *this << " now " << auth_pins << dendl;
  
  ceph_assert(auth_pins >= 0);

  if (parent)
    // 每次归还都抵消父项的一次嵌套固定。
    parent->adjust_nested_auth_pins(-1, by);

  // 计数降至保留量可能让等待冻结的操作继续。
  if (is_freezing_inode())
    maybe_finish_freeze_inode();
}

// authority

// 优先使用显式归属，否则从主父项继承权威信息。
mds_authority_t CInode::authority() const
{
  if (inode_auth.first >= 0) 
    return inode_auth;

  if (parent)
    return parent->dir->authority();

  // new items that are not yet linked in (in the committed plane) belong
  // to their first parent.
  // 尚无正式父项时取最早的投影父项，仍无来源则返回未定义。
  if (!projected_parent.empty())
    return projected_parent.front()->dir->authority();

  return CDIR_AUTH_UNDEF;
}


// SNAP

// 比较现存版本的最早起点与另行保存的历史下界。
snapid_t CInode::get_oldest_snap()
{
  snapid_t t = first;
  if (is_any_old_inodes())
    t = get_old_inodes()->begin()->second.first;
  return std::min(t, oldest_snap);
}

// 以快照上界为键保存旧 inode，并推进头版本的可见起点。
const CInode::mempool_old_inode& CInode::cow_old_inode(snapid_t follows, bool cow_head)
{
  ceph_assert(follows >= first);

  // 根据是否复制当前头部选择最新或前一份投影，属性随同选择。
  const auto& pi = cow_head ? get_projected_inode() : get_previous_projected_inode();
  const auto& px = cow_head ? get_projected_xattrs() : get_previous_projected_xattrs();

  auto _old_inodes = allocate_old_inode_map();
  // 复制原映射再插入，避免改动仍被其他读者引用的版本。
  if (old_inodes)
    *_old_inodes = *old_inodes;

  // 旧记录覆盖从原起点到指定快照的闭区间。
  mempool_old_inode &old = (*_old_inodes)[follows];
  old.first = first;
  old.inode = *pi;
  // 对应版本若有扩展属性，复制其内容以隔离后续变更。
  if (px) {
    dout(10) << " " << px->size() << " xattrs cowed, " << *px << dendl;
    old.xattrs = *px;
  }

  if (first < oldest_snap)
    oldest_snap = first;

  // 按快照上界裁剪历史版本中的客户端范围。
  old.inode.trim_client_ranges(follows);

  // 启用快照递归统计时保留尚未向上结算的区间。
  if (g_conf()->mds_snap_rstat &&
      !(old.inode.rstat == old.inode.accounted_rstat))
    dirty_old_rstats.insert(follows);
  
  // 新旧区间相邻，头版本从上界的下一个序号开始。
  first = follows+1;

  dout(10) << __func__ << " " << (cow_head ? "head" : "previous_head" )
	   << " to [" << old.first << "," << follows << "] on "
	   << *this << dendl;

  reset_old_inodes(std::move(_old_inodes));
  return old;
}

// 修改前选择快照序号，避免为不相交的区间重复复制。
void CInode::pre_cow_old_inode()
{
  snapid_t follows;
  bool using_global_snaprealm_seq = true;
  SnapRealm *realm = find_snaprealm();
  //bool use_global_snaprealm_seq = mdcache->use_global_snaprealm_seq;

  // 全局模式统一以最新全局序号划界。
  if (mdcache->get_use_global_snaprealm_seq()) {
    follows = mdcache->get_global_snaprealm()->get_newest_seq();
  // 局部模式下子卷或尚无有效快照的域使用自身进度。
  } else if (realm->get_subvolume_ino() || realm->get_newest_seq() <= 1 ) {
    /* Config is disabled :
     1. If it's a subvolume realm, obviously use realm's seq number.
     2. If there are no snaps on that directory, use realm's seq number.
         a. In a pure subvolume use case, updates outside the subvolume directory
            from group directory (/volumes/<group>/<subvol> to root would use realm's
            seq number to avoid unnecessary cow of old inodes.
         b. In a non subvolume use case, use realm's seq number only if there are
            no snaps. If there are snaps, always use global snaprealm's seq as there
            could be hardlinks/renames.
    */
    follows = realm->get_newest_seq();
    using_global_snaprealm_seq = false;
  } else {
    /* Config is disabled:
     * 1. In a pure subvolume use case, if there is atleast one snap in the realm (between
     *    root and subvolume snap path), use global snaprealm's seq number.
     * 2. In a non subvolume use case, if there is atleast one snap in the realm,
     *    use global snaprealm's seq number.
     */
    // 其他已有快照的域仍需考虑跨目录硬链接和改名。
    follows = mdcache->get_global_snaprealm()->get_newest_seq();
  }

  dout(20) << __func__ << " using_global_snaprealm_seq:" << (using_global_snaprealm_seq ? "yes ":"no ")
           << " follows " << follows << " on " << *this << " snaprealm=" << *realm << dendl;
  // 只有当前版本覆盖该边界才需要保存旧值。
  if (first <= follows)
    cow_old_inode(follows, true);
}

// 先检查当前闭区间，再到按上界排序的历史映射中查找。
bool CInode::has_snap_data(snapid_t snapid)
{
  bool found = snapid >= first && snapid <= last;
  if (!found && is_any_old_inodes()) {
    auto p = old_inodes->lower_bound(snapid);
    if (p != old_inodes->end()) {
      // 候选区间起点过晚时尝试前项，最终仍须核实两端。
      if (p->second.first > snapid) {
	if  (p != old_inodes->begin())
	  --p;
      }
      if (p->second.first <= snapid && snapid <= p->first) {
	found = true;
      }
    }
  }
  return found;
}

// 删除与存活快照集合没有交集的旧版本。
void CInode::purge_stale_snap_data(const set<snapid_t>& snaps)
{
  dout(10) << __func__ << " " << snaps << dendl;

  if (!get_old_inodes())
    return;

  std::vector<snapid_t> to_remove;
  for (auto p : *get_old_inodes()) {
    const snapid_t &id = p.first;
    // 找到不早于区间起点的首个快照，超过上界即无交集。
    const auto &s = snaps.lower_bound(p.second.first);
    if (s == snaps.end() || *s > id) {
      dout(10) << " purging old_inode [" << p.second.first << "," << id << "]" << dendl;
      to_remove.push_back(id);
    }
  }

  // 全部失效直接释放映射，部分失效才复制后逐项删除。
  if (to_remove.size() == get_old_inodes()->size()) {
    reset_old_inodes(old_inode_map_ptr());
  } else if (!to_remove.empty()) {
    auto _old_inodes = allocate_old_inode_map(*get_old_inodes());
    // 按区间上界从新映射中删除，遍历期间保留原映射不变。
    for (auto id : to_remove)
      _old_inodes->erase(id);
    reset_old_inodes(std::move(_old_inodes));
  }
}

/*
 * pick/create an old_inode
 */
// 返回覆盖目标快照的历史区间上界，零表示未命中。
snapid_t CInode::pick_old_inode(snapid_t snap) const
{
  if (is_any_old_inodes()) {
    auto it = old_inodes->lower_bound(snap);  // p is first key >= to snap
    // 上界满足条件还须检查起点，防止把区间空洞当成命中。
    if (it != old_inodes->end() && it->second.first <= snap) {
      dout(10) << __func__ << " snap " << snap << " -> [" << it->second.first << "," << it->first << "]" << dendl;
      return it->first;
    }
  }
  dout(10) << __func__ << " snap " << snap << " -> nothing" << dendl;
  return 0;
}

// 首次建立本地域前先找出原先继承的父域。
void CInode::open_snaprealm(bool nosplit)
{
  if (!snaprealm) {
    SnapRealm *parent = find_snaprealm();
    snaprealm = new SnapRealm(mdcache, this);
    if (parent) {
      dout(10) << __func__ << " " << *snaprealm
	       << " parent is " << *parent
	       << dendl;
      dout(30) << " siblings are " << parent->open_children << dendl;
      snaprealm->parent = parent;
      // 允许拆分时调整域内成员，随后登记为已打开子域。
      if (!nosplit)
	parent->split_at(snaprealm);
      parent->open_children.insert(snaprealm);
    }
  }
}
// 从父域的打开子域集合摘除本域并释放，当前实现未执行合并。
void CInode::close_snaprealm(bool nojoin)
{
  if (snaprealm) {
    dout(15) << __func__ << " " << *snaprealm << dendl;
    if (snaprealm->parent) {
      snaprealm->parent->open_children.erase(snaprealm);
      //if (!nojoin)
      //snaprealm->parent->join(snaprealm);
    }
    delete snaprealm;
    snaprealm = 0;
  }
}

// 从自身沿最早父项查找最近的已打开快照域。
SnapRealm *CInode::find_snaprealm() const
{
  const CInode *cur = this;
  while (!cur->snaprealm) {
    const CDentry *pdn = cur->get_oldest_parent_dn();
    if (!pdn)
      break;
    cur = pdn->get_dir()->get_inode();
  }
  return cur->snaprealm;
}

// 仅独立域写出域节点，继承父域时不追加内容。
void CInode::encode_snap_blob(bufferlist &snapbl)
{
  if (snaprealm) {
    using ceph::encode;
    encode(snaprealm->srnode, snapbl);
    dout(20) << __func__ << " " << *snaprealm << dendl;
  }
}
// 根据域数据恢复父子关系，重放时还可能撤销旧域。
void CInode::decode_snap_blob(const bufferlist& snapbl)
{
  using ceph::decode;
  if (snapbl.length()) {
    // 先保证本地域存在，再比较解码前后的父域标志。
    open_snaprealm();
    auto old_flags = snaprealm->srnode.flags;
    auto p = snapbl.cbegin();
    decode(snaprealm->srnode, p);
    // 非基础 inode 的全局父域标志改变时重新挂接。
    if (!is_base()) {
      if ((snaprealm->srnode.flags ^ old_flags) & sr_t::PARENT_GLOBAL) {
	snaprealm->adjust_parent();
      }
    }
    dout(20) << __func__ << " " << *snaprealm << dendl;
  // 根和内部目录保留自身域，其他已有域只允许在重放时据空值合并。
  } else if (snaprealm &&
	     !is_root() && !is_mdsdir()) { // see https://tracker.ceph.com/issues/42675
    ceph_assert(mdcache->mds->is_any_replay());
    snaprealm->merge_to(NULL);
  }
}

// 将域数据与最老快照号一起包装为锁同步负载。
void CInode::encode_snap(bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  bufferlist snapbl;
  encode_snap_blob(snapbl);
  encode(snapbl, bl);
  encode(oldest_snap, bl);
  ENCODE_FINISH(bl);
}

// 先恢复历史下界再解释域数据，保持与编码顺序一致。
void CInode::decode_snap(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  bufferlist snapbl;
  decode(snapbl, p);
  decode(oldest_snap, p);
  decode_snap_blob(snapbl);
  DECODE_FINISH(p);
}

// =============================================

// 筛选可作为唯一优先持有者的客户端，负一表示没有合适人选。
client_t CInode::calc_ideal_loner()
{
  // 只读缓存或其他 MDS 有能力需求时不选独占候选。
  if (mdcache->is_readonly())
    return -1;
  if (!get_mds_caps_wanted().empty())
    return -1;
  
  int n = 0;
  client_t loner = -1;
  for (const auto &p : client_caps) {
    // 排除失效能力，目录还须没有子树根或导出片，文件则看读写需求。
    if (!p.second.is_stale() &&
	(is_dir() ?
	 !has_subtree_or_exporting_dirfrag() :
	 (p.second.wanted() & (CEPH_CAP_ANY_WR|CEPH_CAP_FILE_RD)))) {
      // 第二个合格客户端出现就失去唯一性。
      if (n)
	return -1;
      n++;
      loner = p.first;
    }
  }
  return loner;
}

// 分开记录期望人选和当前人选，返回实际身份是否变化。
bool CInode::choose_ideal_loner()
{
  want_loner_cap = calc_ideal_loner();
  int changed = false;
  if (loner_cap >= 0 && loner_cap != want_loner_cap) {
    // 旧持有者仍有超额能力时暂缓切换，保留期望值供稍后重试。
    if (!try_drop_loner())
      return false;
    changed = true;
  }

  if (want_loner_cap >= 0) {
    // 旧身份已释放才可安装新候选。
    if (loner_cap < 0) {
      set_loner_cap(want_loner_cap);
      changed = true;
    } else
      ceph_assert(loner_cap == want_loner_cap);
  }
  // 返回值反映是否发生切换，保持原人选也会返回假。
  return changed;
}

// 尝试启用已选候选，不能直接覆盖另一位持有者。
bool CInode::try_set_loner()
{
  ceph_assert(want_loner_cap >= 0);
  if (loner_cap >= 0 && loner_cap != want_loner_cap)
    return false;
  set_loner_cap(want_loner_cap);
  return true;
}

// 将同一客户端身份同步到四把能授予客户端能力的锁。
void CInode::set_loner_cap(client_t l)
{
  loner_cap = l;
  authlock.set_excl_client(loner_cap);
  filelock.set_excl_client(loner_cap);
  linklock.set_excl_client(loner_cap);
  xattrlock.set_excl_client(loner_cap);
}

// 只有旧持有者已经适用普通能力上限时才撤销特殊身份。
bool CInode::try_drop_loner()
{
  if (loner_cap < 0)
    return true;

  Capability *cap = get_client_cap(loner_cap);
  // 能力记录已删除时无需等待回收。
  if (!cap) {
    set_loner_cap(-1);
    return true;
  }
  auto fs_name = mdcache->mds->get_mds_map()->get_fs_name();
  std::string path;
  // 用投影路径核对该会话在隔离范围内的授权。
  make_path_string(path, true);
  auto session = mdcache->mds->sessionmap.get_session(entity_name_t::CLIENT(cap->get_client().v));
  bool has_qtine_auth_caps = session->auth_caps.quarantine_access_in_caps(fs_name, path);

  // 比较实际已发能力，撤回尚未确认的位也可能阻止降级。
  int other_allowed = get_caps_allowed_by_type(has_qtine_auth_caps, CAP_ANY);
  if (!cap ||
      (cap->issued() & ~other_allowed) == 0) {
    set_loner_cap(-1);
    return true;
  }
  return false;
}


// choose new lock state during recovery, based on issued caps
// 按该锁对应的已发能力位恢复兼容的锁状态。
void CInode::choose_lock_state(SimpleLock *lock, int allissued)
{
  // 将全局位图平移到当前锁的局部位段。
  int shift = lock->get_cap_shift();
  int issued = (allissued >> shift) & lock->get_cap_mask();
  if (is_auth()) {
    // 已被排他持有或处于混合态的锁保留原状态。
    if (lock->is_xlocked()) {
      // do nothing here
    } else if (lock->get_state() != LOCK_MIX) {
      // 独占或写缓冲能力要求权威端维持独占状态。
      if (issued & (CEPH_CAP_GEXCL | CEPH_CAP_GBUFFER))
	lock->set_state(LOCK_EXCL);
      else if (issued & CEPH_CAP_GWR) {
        // 写能力与缓存或共享能力并存时也不能降到混合态。
        if (issued & (CEPH_CAP_GCACHE | CEPH_CAP_GSHARED))
          lock->set_state(LOCK_EXCL);
        else
          lock->set_state(LOCK_MIX);
      // 无上述能力但仍脏时，有副本需保留混合态，否则本地锁住。
      } else if (lock->is_dirty()) {
	if (is_replicated())
	  lock->set_state(LOCK_MIX);
	else
	  lock->set_state(LOCK_LOCK);
      } else
	lock->set_state(LOCK_SYNC);
    }
  } else {
    // our states have already been chosen during rejoin.
    // 副本不自行重选状态，只核实排他持有时的约束。
    if (lock->is_xlocked())
      ceph_assert(lock->get_state() == LOCK_LOCK);
  }
}
 
// 将恢复出的脏能力也纳入重新选择，避免遗漏客户端尚未提交的写入。
void CInode::choose_lock_states(int dirty_caps)
{
  int issued = get_caps_issued() | dirty_caps;
  // 权威端先确定唯一持有者，再逐锁恢复兼容状态。
  if (is_auth() && (issued & (CEPH_CAP_ANY_EXCL|CEPH_CAP_ANY_WR)))
    choose_ideal_loner();
  choose_lock_state(&filelock, issued);
  choose_lock_state(&nestlock, issued);
  choose_lock_state(&dirfragtreelock, issued);
  choose_lock_state(&authlock, issued);
  choose_lock_state(&xattrlock, issued);
  choose_lock_state(&linklock, issued);
}

// 统计仍有效的客户端能力记录数。
int CInode::count_nonstale_caps()
{
  int n = 0;
  for (const auto &p : client_caps) {
    if (!p.second.is_stale())
      n++;
  }
  return n;
}

// 只问是否有竞争者，找到第二个有效客户端就结束。
bool CInode::multiple_nonstale_caps()
{
  int n = 0;
  for (const auto &p : client_caps) {
    if (!p.second.is_stale()) {
      if (n)
	return true;
      n++;
    }
  }
  return false;
}

// 整体交换远端能力需求表，所有 rank 合占一份打开文件跟踪计数。
void CInode::set_mds_caps_wanted(mempool::mds_co::compact_map<int32_t,int32_t>& m)
{
  bool old_empty = mds_caps_wanted.empty();
  mds_caps_wanted.swap(m);
  // 只有空表与非空表互换才改变跟踪计数。
  if (old_empty != (bool)mds_caps_wanted.empty()) {
    if (old_empty)
      adjust_num_caps_notable(1);
    else
      adjust_num_caps_notable(-1);
  }
}

// 按 rank 更新需求，零掩码撤销该端登记。
void CInode::set_mds_caps_wanted(mds_rank_t mds, int32_t wanted)
{
  bool old_empty = mds_caps_wanted.empty();
  if (wanted) {
    mds_caps_wanted[mds] = wanted;
    // 第一个远端需求触发跟踪，后续只改位图。
    if (old_empty)
      adjust_num_caps_notable(1);
  } else if (!old_empty) {
    mds_caps_wanted.erase(mds);
    // 删除最后一项后才撤销整张表的计数。
    if (mds_caps_wanted.empty())
      adjust_num_caps_notable(-1);
  }
}

// 在头版本为客户端建立唯一能力记录并接入快照域。
Capability *CInode::add_client_cap(client_t client, Session *session,
				   SnapRealm *conrealm, bool new_inode)
{
  ceph_assert(last == CEPH_NOSNAP);
  // 首个客户端固定 inode，并把它加入所属域的能力链表。
  if (client_caps.empty()) {
    get(PIN_CAPS);
    // 优先使用调用方已定位的域，缺省沿父链查找。
    if (conrealm)
      containing_realm = conrealm;
    else
      containing_realm = find_snaprealm();
    // 域链表只登记一次 inode，客户端级索引稍后逐项登记。
    containing_realm->inodes_with_caps.push_back(&item_caps);
    dout(10) << __func__ << " first cap, joining realm " << *containing_realm << dendl;

    // 缓存与父分片统计的是有能力的 inode 数，后续客户端不重复增加。
    mdcache->num_inodes_with_caps++;
    if (parent)
      parent->dir->adjust_num_inodes_with_caps(1);
  }

  // 新建 inode 使用初始编号，其他情况取缓存递增编号。
  uint64_t cap_id = new_inode ? 1 : ++mdcache->last_cap_id;
  auto ret = client_caps.emplace(std::piecewise_construct, std::forward_as_tuple(client),
                                 std::forward_as_tuple(this, session, cap_id));
  // 同一客户端不能重复插入，重连已有记录应走合并路径。
  ceph_assert(ret.second == true);
  Capability *cap = &ret.first->second;

  // 将跟随边界设在当前区间之前，并登记域内客户端索引。
  cap->client_follows = first-1;
  containing_realm->add_cap(client, cap);

  return cap;
}

// 解除客户端能力及其文件锁，必要时唤醒冲突等待者。
void CInode::remove_client_cap(client_t client)
{
  auto it = client_caps.find(client);
  ceph_assert(it != client_caps.end());
  Capability *cap = &it->second;
  
  // 删除映射元素前先从会话、撤回队列和快照域移除裸引用。
  cap->item_session_caps.remove_myself();
  cap->item_revoking_caps.remove_myself();
  cap->item_client_revoking_caps.remove_myself();
  // 域索引仍需要能力地址，必须在销毁映射元素前解除。
  containing_realm->remove_cap(client, cap);
  
  // 被移除者若是当前唯一持有者，清空其身份。
  if (client == loner_cap)
    loner_cap = -1;

  // 释放记录前结清它对打开文件表的跟踪贡献。
  if (cap->is_wanted_notable())
    adjust_num_caps_notable(-1);

  client_caps.erase(it);
  // 最后一个客户端离开才归还共享引用和两级计数。
  if (client_caps.empty()) {
    dout(10) << __func__ << " last cap, leaving realm " << *containing_realm << dendl;
    put(PIN_CAPS);
    item_caps.remove_myself();
    containing_realm = NULL;
    mdcache->num_inodes_with_caps--;
    if (parent)
      parent->dir->adjust_num_inodes_with_caps(-1);
  }

  //clean up advisory locks
  // 两种文件锁都要清理，不能因第一种已删除就跳过另一种。
  bool fcntl_removed = fcntl_locks ? fcntl_locks->remove_all_from(client) : false;
  bool flock_removed = flock_locks ? flock_locks->remove_all_from(client) : false; 
  // 实际移除过文件锁才重新调度等待者检查冲突。
  if (fcntl_removed || flock_removed) {
    MDSContext::vec waiters;
    take_waiting(CInode::WAIT_FLOCK, waiters);
    mdcache->mds->queue_waiters(waiters);
  }
}

// 迁移所有客户端的域索引，再切换 inode 自身的链表和域指针。
void CInode::move_to_realm(SnapRealm *realm)
{
  dout(20) << __func__ << " joining realm " << *realm
	   << ", leaving realm " << *containing_realm << dendl;
  // 每份能力先从原域摘下再加入目标域，客户端编号保持不变。
  for (auto& p : client_caps) {
    containing_realm->remove_cap(p.first, &p.second);
    realm->add_cap(p.first, &p.second);
  }
  item_caps.remove_myself();
  realm->inodes_with_caps.push_back(&item_caps);
  containing_realm = realm;
}

// 根据重连报告合并已有能力或重建客户端记录。
Capability *CInode::reconnect_cap(client_t client, const cap_reconnect_t& icr, Session *session)
{
  Capability *cap = get_client_cap(client);
  if (cap) {
    // FIXME?
    // 已有记录保留本地状态并合入客户端报告的需求和已发位。
    cap->merge(icr.capinfo.wanted, icr.capinfo.issued);
  } else {
    // 新记录恢复原能力编号和授权，重新开始序列跟踪。
    cap = add_client_cap(client, session);
    cap->set_cap_id(icr.capinfo.cap_id);
    cap->set_wanted(icr.capinfo.wanted);
    cap->issue_norevoke(icr.capinfo.issued);
    cap->reset_seq();
  }
  // 两条路径都以当前时刻刷新发放时间。
  cap->set_last_issue_stamp(ceph_clock_now());
  return cap;
}

// 导出完成后逐项解除客户端关联，并清空候选身份与远端需求。
void CInode::clear_client_caps_after_export()
{
  while (!client_caps.empty())
    remove_client_cap(client_caps.begin()->first);
  loner_cap = -1;
  want_loner_cap = -1;
  if (!get_mds_caps_wanted().empty()) {
    mempool::mds_co::compact_map<int32_t,int32_t> empty;
    // 经统一设置入口清表，确保打开文件计数也随之调整。
    set_mds_caps_wanted(empty);
  }
}

// 按客户端号生成迁移副本，原记录留到导出收尾再清理。
void CInode::export_client_caps(map<client_t,Capability::Export>& cl)
{
  for (const auto &p : client_caps) {
    cl[p.first] = p.second.make_export();
  }
}

// 隔离范围内缺少专门授权时只保留固定能力。
int CInode::get_caps_quarantine_mask(bool has_qtine_auth_caps) const
{
  if (is_under_quarantine()) {
    // dout(20) << __func__ << "  has_qtine_auth_caps: " << has_qtine_auth_caps << dendl;
    if (has_qtine_auth_caps) {
      return CEPH_CAP_ANY;
    } else {
      return CEPH_CAP_PIN;
    }
  } else {
    return CEPH_CAP_ANY;
  }
}

// 静默期间限制新授权，掩码仍保留读、缓存、缓冲和固定能力。
int CInode::get_caps_quiesce_mask() const
{
  if (is_quiesced()) {
    // what we allow to our clients for a quiesced node
    return CEPH_CAP_ANY_RD | CEPH_CAP_FILE_CACHE | CEPH_CAP_FILE_BUFFER | CEPH_CAP_PIN;
  } else {
    return CEPH_CAP_ANY;
  }
}

  // caps allowed
// 计算回复时倾向主动授予的能力，仍须受锁状态限制。
int CInode::get_caps_liked() const
{
  if (is_dir()) {
    // 目录只偏好固定、共享和独占位，不主动要求文件数据读写。
    return get_caps_quiesce_mask() & (CEPH_CAP_PIN | CEPH_CAP_ANY_EXCL | CEPH_CAP_ANY_SHARED); // but not, say, FILE_RD|WR|WRBUFFER
  } else {
    return get_caps_quiesce_mask() & (CEPH_CAP_ANY & ~CEPH_CAP_FILE_LAZYIO);
  }
}

/* The cap masks below shift each lock's bits by a constant: the lock types
 * are fixed when the inode is constructed, and get_cap_shift() would look
 * each up with an out-of-line call, for every inode a readdir issues caps
 * on. */
// 合并各锁可能允许的能力上限，并按 inode 类型裁剪。
int CInode::get_caps_allowed_ever() const
{
  int allowed;
  if (is_dir())
    allowed = CEPH_CAP_PIN | CEPH_CAP_ANY_EXCL | CEPH_CAP_ANY_SHARED;
  else
    allowed = CEPH_CAP_ANY;
  return allowed & 
    (CEPH_CAP_PIN |
     (filelock.gcaps_allowed_ever() << CEPH_CAP_SFILE) |
     (authlock.gcaps_allowed_ever() << CEPH_CAP_SAUTH) |
     (xattrlock.gcaps_allowed_ever() << CEPH_CAP_SXATTR) |
     (linklock.gcaps_allowed_ever() << CEPH_CAP_SLINK));
}

// 按持有者角色取各锁当前允许位，再叠加隔离和静默限制。
int CInode::get_caps_allowed_by_type(bool has_qtine_auth_caps, int type) const
{
  return get_caps_quarantine_mask(has_qtine_auth_caps) & get_caps_quiesce_mask() & (
    CEPH_CAP_PIN |
    (filelock.gcaps_allowed(type) << CEPH_CAP_SFILE) |
    (authlock.gcaps_allowed(type) << CEPH_CAP_SAUTH) |
    (xattrlock.gcaps_allowed(type) << CEPH_CAP_SXATTR) |
    (linklock.gcaps_allowed(type) << CEPH_CAP_SLINK)
  );
}

// 汇总各锁需谨慎发放的位，仍服从当前访问限制。
int CInode::get_caps_careful(bool has_qtine_auth_caps) const
{
  return get_caps_quarantine_mask(has_qtine_auth_caps) & get_caps_quiesce_mask() & (
    (filelock.gcaps_careful() << CEPH_CAP_SFILE) |
    (authlock.gcaps_careful() << CEPH_CAP_SAUTH) |
    (xattrlock.gcaps_careful() << CEPH_CAP_SXATTR) |
    (linklock.gcaps_careful() << CEPH_CAP_SLINK)
  );
}

// 按客户端逐锁提取排他持有者对应位，并核对路径隔离授权。
int CInode::get_xlocker_mask(client_t client) const
{
  Session *session = mdcache->mds->sessionmap.get_session(entity_name_t::CLIENT(client.v));
  auto fs_name = mdcache->mds->get_mds_map()->get_fs_name();
  std::string path;
  make_path_string(path, true);
  bool has_qtine_auth_caps = session->auth_caps.quarantine_access_in_caps(fs_name, path);

  return get_caps_quarantine_mask(has_qtine_auth_caps) & get_caps_quiesce_mask() & (
    (filelock.gcaps_xlocker_mask(client) << CEPH_CAP_SFILE) |
    (authlock.gcaps_xlocker_mask(client) << CEPH_CAP_SAUTH) |
    (xattrlock.gcaps_xlocker_mask(client) << CEPH_CAP_SXATTR) |
    (linklock.gcaps_xlocker_mask(client) << CEPH_CAP_SLINK)
  );
}

// 结合会话身份、锁角色及客户端格式支持计算本次授权上限。
int CInode::get_caps_allowed_for_client(Session *session, Capability *cap,
					const mempool_inode *file_i) const
{
  client_t client = session->get_client();
  int allowed;
  std::string path;

  // 隔离授权同时依赖文件系统名和投影路径。
  make_path_string(path, true);
  auto fs_name = mdcache->mds->get_mds_map()->get_fs_name();
  bool has_qtine_auth_caps = session->auth_caps.quarantine_access_in_caps(fs_name, path);

  // 唯一持有者还可取得其实际排他持有字段所允许的额外能力。
  if (client == get_loner()) {
    // as the loner, we get the loner_caps AND any xlocker_caps for things we have xlocked
    allowed =
      get_caps_allowed_by_type(has_qtine_auth_caps, CAP_LONER) |
      (get_caps_allowed_by_type(has_qtine_auth_caps, CAP_XLOCKER) & get_xlocker_mask(client));
  } else {
    // 普通客户端只使用通用角色的允许集合。
    allowed = get_caps_allowed_by_type(has_qtine_auth_caps, CAP_ANY);
  }

  if (is_dir()) {
    // 目录操作位先全部移除，只有文件独占能力配合已有锁缓存才恢复。
    allowed &= ~CEPH_CAP_ANY_DIR_OPS;
    // 具备独占位也只能补回锁缓存明确允许的目录操作。
    if (cap && (allowed & CEPH_CAP_FILE_EXCL))
      allowed |= cap->get_lock_cache_allowed();
  } else {
    // 无内联内容且无池命名空间时无需额外检查客户端格式支持。
    if (file_i->inline_data.version == CEPH_INLINE_NONE &&
	file_i->layout.pool_ns.empty()) {
      // noop
    } else if (cap) {
      // 已有能力记录保存了客户端不支持的特性，命中时去掉文件读写位。
      if ((file_i->inline_data.version != CEPH_INLINE_NONE &&
	   cap->is_noinline()) ||
	  (!file_i->layout.pool_ns.empty() &&
	   cap->is_nopoolns()))
	allowed &= ~(CEPH_CAP_FILE_RD | CEPH_CAP_FILE_WR);
    } else {
      // 尚未建立记录时直接查询连接协商的特性。
      auto& conn = session->get_connection();
      if ((file_i->inline_data.version != CEPH_INLINE_NONE &&
	   !conn->has_feature(CEPH_FEATURE_MDS_INLINE_DATA)) ||
	  (!file_i->layout.pool_ns.empty() &&
	   !conn->has_feature(CEPH_FEATURE_FS_FILE_LAYOUT_V2)))
	allowed &= ~(CEPH_CAP_FILE_RD | CEPH_CAP_FILE_WR);
    }
  }
  return allowed;
}

// caps issued, wanted
// 汇总已发能力，可按锁位段输出唯一持有者、其余客户端和排他持有者三组。
int CInode::get_caps_issued(int *ploner, int *pother, int *pxlocker,
			    int shift, int mask)
{
  int c = 0;
  int loner = 0, other = 0, xlocker = 0;
  // 副本不保留权威端专用的唯一持有者身份。
  if (!is_auth()) {
    loner_cap = -1;
  }

  for (const auto &p : client_caps) {
    // 使用已发集合以覆盖撤回在途期间客户端仍可能持有的位。
    int i = p.second.issued();
    c |= i;
    if (p.first == loner_cap)
      loner |= i;
    else
      other |= i;
    // 排他持有者按字段另算，可能与前两组重叠。
    xlocker |= get_xlocker_mask(p.first) & i;
  }
  // 可选输出和总返回值都按同一偏移量与掩码截取。
  if (ploner) *ploner = (loner >> shift) & mask;
  if (pother) *pother = (other >> shift) & mask;
  if (pxlocker) *pxlocker = (xlocker >> shift) & mask;
  return (c >> shift) & mask;
}

// 检查是否有客户端声明需求，此处不合并其他 MDS 的需求。
bool CInode::is_any_caps_wanted() const
{
  for (const auto &p : client_caps) {
    if (p.second.wanted())
      return true;
  }
  return false;
}

// 汇总有效客户端需求，权威端还要代表远端副本计入需求。
int CInode::get_caps_wanted(int *ploner, int *pother, int shift, int mask) const
{
  int w = 0;
  int loner = 0, other = 0;
  for (const auto &p : client_caps) {
    // 失效客户端的旧需求不能推动新授权。
    if (!p.second.is_stale()) {
      int t = p.second.wanted();
      w |= t;
      if (p.first == loner_cap)
	loner |= t;
      else
	other |= t;	
    }
    //cout << " get_caps_wanted client " << it->first << " " << cap_string(it->second.wanted()) << endl;
  }
  // 其他 rank 的需求归入普通持有者组。
  if (is_auth())
    for (const auto &p : mds_caps_wanted) {
      w |= p.second;
      other |= p.second;
      //cout << " get_caps_wanted mds " << it->first << " " << cap_string(it->second) << endl;
    }

  // we adjust wanted caps to prevent unnecessary lock transitions
  // don't worry, when the quiesce lock is dropped
  // the whole thing will get evaluated again, with a fixed mask
  // 静默时同时裁剪分组和总需求，避免被禁止的位继续驱动锁转换。
  loner &= get_caps_quiesce_mask();
  other &= get_caps_quiesce_mask();
  w &= get_caps_quiesce_mask();

  if (ploner) *ploner = (loner >> shift) & mask;
  if (pother) *pother = (other >> shift) & mask;
  return (w >> shift) & mask;
}

// 检查目标锁是否仍需等待客户端归还不兼容的能力。
bool CInode::issued_caps_need_gather(SimpleLock *lock)
{
  int loner_issued, other_issued, xlocker_issued;
  // 只取该锁对应位段，其他字段的能力不影响本次收拢。
  get_caps_issued(&loner_issued, &other_issued, &xlocker_issued,
		  lock->get_cap_shift(), lock->get_cap_mask());
  // 任一组超出相应角色的允许位，Locker 就不能直接结束收拢。
  if ((loner_issued & ~lock->gcaps_allowed(CAP_LONER)) ||
      (other_issued & ~lock->gcaps_allowed(CAP_ANY)) ||
      (xlocker_issued & ~lock->gcaps_allowed(CAP_XLOCKER)))
    return true;
  return false;
}

// 按需跟踪的能力数跨零时维护打开文件表。
void CInode::adjust_num_caps_notable(int d)
{
  // 客户端可写状态已独立维持表项，此时只调整计数。
  if (!is_clientwriteable()) {
    if (!num_caps_notable && d > 0)
      mdcache->open_file_table.add_inode(this);
    // 本次减少恰好清空剩余计数时才移除表项。
    else if (num_caps_notable > 0 && num_caps_notable == -d)
      mdcache->open_file_table.remove_inode(this);
  }

  // 增减量可使计数归零，但不能透支已有跟踪项。
  num_caps_notable +=d;
  ceph_assert(num_caps_notable >= 0);
}

// 为客户端可写的头版本维持打开文件表记录。
void CInode::mark_clientwriteable()
{
  // 快照版本不参加可写跟踪。
  if (last != CEPH_NOSNAP)
    return;
  if (!state_test(STATE_CLIENTWRITEABLE)) {
    // 已有能力在跟踪时复用同一个表项。
    if (num_caps_notable == 0)
      mdcache->open_file_table.add_inode(this);
    state_set(STATE_CLIENTWRITEABLE);
  }
}

// 解除可写状态，仍有需跟踪的能力时保留表项。
void CInode::clear_clientwriteable()
{
  if (state_test(STATE_CLIENTWRITEABLE)) {
    if (num_caps_notable == 0)
      mdcache->open_file_table.remove_inode(this);
    state_clear(STATE_CLIENTWRITEABLE);
  }
}

// =============================================

// 为回复选择客户端可见字段并附带能力，读目录时可先按估算大小筛掉放不下的条目。
int CInode::encode_inodestat(bufferlist& bl, Session *session,
			     SnapRealm *dir_realm,
			     snapid_t snapid,
			     unsigned max_bytes,
			     int getattr_caps)
{
  client_t client = session->get_client();
  // 头版本用专用哨兵表示，零不是有效的查询快照号。
  ceph_assert(snapid);
  
  bool valid = true;

  // pick a version!
  // 分别保留已应用值和最新投影，后面按字段锁选择。
  const mempool_inode *oi = get_inode().get();
  const mempool_inode *pi = get_projected_inode().get();

  const mempool_xattr_map *pxattrs = nullptr;

  if (snapid != CEPH_NOSNAP) {

    // for now at least, old_inodes is only defined/valid on the auth
    // 副本提供的快照视图标为无效，限制后续授权。
    if (!is_auth())
      valid = false;

    // 未命中历史区间时保留原来的两个视图，区间不匹配本身不会改变 valid。
    if (is_any_old_inodes()) {
      // 以快照号找首个可能覆盖它的历史区间。
      auto it = old_inodes->lower_bound(snapid);
      if (it != old_inodes->end()) {
	// 候选起点晚于查询时再检查前一个历史区间。
	if (it->second.first > snapid) {
	  if  (it != old_inodes->begin())
	    --it;
	}
	// 必须同时落在区间两端之内才采用历史记录。
	if (it->second.first <= snapid && snapid <= it->first) {
	  dout(15) << __func__ << " snapid " << snapid
		   << " to old_inode [" << it->second.first << "," << it->first << "]"
		   << " " << it->second.inode.rstat
		   << dendl;
	  // 命中历史版本时两个视图都指向旧值，属性也取同一区间。
	  pi = oi = &it->second.inode;
	  pxattrs = &it->second.xattrs;
	} else {
	  // snapshoted remote dentry can result this
	  dout(0) << __func__ << " old_inode for snapid " << snapid
		  << " not found" << dendl;
	}
      }
    } else if (snapid < first || snapid > last) {
      // snapshoted remote dentry can result this
      dout(0) << __func__ << " [" << first << "," << last << "]"
	      << " not match snapid " << snapid << dendl;
    }
  }

  utime_t snap_btime;
  std::map<std::string, std::string> snap_metadata;
  SnapRealm *realm = find_snaprealm();
  // 单独按精确快照号查创建时间和附加元数据。
  if (snapid != CEPH_NOSNAP && realm) {
    // add snapshot timestamp vxattr
    map<snapid_t,const SnapInfo*> infomap;
    realm->get_snap_info(infomap,
                         snapid,  // min
                         snapid); // max
    // 查不到时保留默认值，命中时至多应有一项。
    if (!infomap.empty()) {
      ceph_assert(infomap.size() == 1);
      const SnapInfo *si = infomap.begin()->second;
      snap_btime = si->stamp;
      snap_metadata = si->metadata;
    }
  }


  // 会话失效、跨域、冻结或能力迁移期间都抑制常规头版本授权。
  bool no_caps = !valid ||
		 session->is_stale() ||
		 (dir_realm && realm != dir_realm) ||
		 is_frozen() ||
		 state_test(CInode::STATE_EXPORTINGCAPS);
  if (no_caps)
    dout(20) << __func__ << " no caps"
	     << (!valid?", !valid":"")
	     << (session->is_stale()?", session stale ":"")
	     << ((dir_realm && realm != dir_realm)?", snaprealm differs ":"")
	     << (is_frozen()?", frozen inode":"")
	     << (state_test(CInode::STATE_EXPORTINGCAPS)?", exporting caps":"")
	     << dendl;


  // "fake" a version that is odd (stable) version, +1 if projected.
  // 以所选基础版本的两倍为底，最低位只标识 inode 有无投影，不能据此判断日志是否安全。
  version_t version = (oi->version * 2) + is_projected();

  Capability *cap = get_client_cap(client);
  // 提前回复也按字段检查排他锁归属或 loner 身份，仅用 pin 保留 inode 不会让全部投影可见。
  bool pfile = filelock.is_xlocked_by_client(client) || get_loner() == client;
  //(cap && (cap->issued() & CEPH_CAP_FILE_EXCL));
  bool pauth = authlock.is_xlocked_by_client(client) || get_loner() == client;
  bool plink = linklock.is_xlocked_by_client(client) || get_loner() == client;
  bool pxattr = xattrlock.is_xlocked_by_client(client) || get_loner() == client;

  // 版本锁上最后的写客户端也能看到公共变更字段的投影。
  bool plocal = versionlock.get_last_wrlock_client() == client;
  bool ppolicy = policylock.is_xlocked_by_client(client) || get_loner()==client;

  // 公共时间等字段按这五项合并判断，策略锁另管布局和配额。
  const mempool_inode *any_i = (pfile|pauth|plink|pxattr|plocal) ? pi : oi;

  dout(20) << " pfile " << pfile << " pauth " << pauth
	   << " plink " << plink << " pxattr " << pxattr
	   << " plocal " << plocal
	   << " mtime " << any_i->mtime
	   << " ctime " << any_i->ctime
	   << " change_attr " << any_i->change_attr
	   << " valid=" << valid << dendl;

  // file
  const mempool_inode *file_i = pfile ? pi:oi;
  // A reference, not a copy: file_layout_t carries the pool namespace as a
  // std::string, and this runs for every inode a readdir encodes.
  // 目录布局服从策略锁，文件布局服从文件锁。
  const file_layout_t& layout = is_dir() ? (ppolicy ? pi : oi)->layout
                                         : file_i->layout;

  // max_size is min of projected, actual
  // 写入上限取两个视图中较小的字节边界，不能提前放大授权范围。
  uint64_t max_size =
    std::min(oi->get_client_range(client),
	     pi->get_client_range(client));

  // inline data
  version_t inline_version = 0;
  bufferlist inline_data;
  // 无内联数据的哨兵与本次省略内容的零版本含义不同。
  if (file_i->inline_data.version == CEPH_INLINE_NONE) {
    inline_version = CEPH_INLINE_NONE;
  // 首次授权、客户端版本落后或显式请求读取时准备内联内容。
  } else if ((!cap && !no_caps) ||
	     (cap && cap->client_inline_version < file_i->inline_data.version) ||
	     (getattr_caps & CEPH_CAP_FILE_RD)) { // client requests inline data
    inline_version = file_i->inline_data.version;
    // 零长度仍可携带版本，只有非空数据才需要提取内容。
    if (file_i->inline_data.length() > 0)
      file_i->inline_data.get_data(inline_data);
  }

  // nest (do same as file... :/)
  // 已有能力记录保存本次选取的递归用量，供后续变化比较。
  if (cap) {
    cap->last_rbytes = file_i->rstat.rbytes;
    cap->last_rsize = file_i->rstat.rsize();
  }

  // auth
  // 权属、链接数和扩展属性分别选择版本，不能沿用文件锁的选择。
  const mempool_inode *auth_i = pauth ? pi:oi;

  // link
  const mempool_inode *link_i = plink ? pi:oi;
  
  // xattr
  const mempool_inode *xattr_i = pxattr ? pi:oi;

  using ceph::encode;
  // xattr
  version_t xattr_version;
  // 首次授权、属性有更新或查询明确需要属性时才准备属性版本。
  if ((!cap && !no_caps) ||
      (cap && cap->client_xattr_version < xattr_i->xattr_version) ||
      (getattr_caps & CEPH_CAP_XATTR_SHARED)) { // client requests xattrs
    // 优先保留快照命中的属性表，否则按属性锁选择当前值或投影。
    if (!pxattrs)
      pxattrs = pxattr ? get_projected_xattrs().get() : get_xattrs().get();
    xattr_version = xattr_i->xattr_version;
  } else {
    // 零版本指示本次省略属性负载。
    xattr_version = 0;
  }

  bufferlist optmdbl;
  {
    decltype(InodeStat::optmetadata) optmetadata;
    using kind_t = decltype(optmetadata)::optkind_t;

    // 将投影中的字符映射规则复制到回复的可选元数据。
    auto* csp = get_charmap();
    if (csp) {
      dout(25) << *csp << dendl;
      auto& opt = optmetadata.get_or_create_opt(kind_t::CHARMAP);
      auto& cs = opt.template get_meta< charmap_md_t >();
      cs = *csp;
      dout(25) << "cs now " << cs << dendl;
    }

    // 本 inode 已标记隔离时附加对应的可选项。
    if (has_quarantined()) {
      auto& opt = optmetadata.get_or_create_opt(kind_t::QUARANTINE);
      auto& qs = opt.template get_meta< quarantine_md_t >();
      dout(25) << "qtine now " << qs << dendl;
    }

    // 先编码可选字段，以便将其实际长度计入估算。
    encode(optmetadata, optmdbl);
  }

  // do we have room?
  // 非零预算按字节预估当前条目开销，零表示跳过此检查。
  if (max_bytes) {
    unsigned bytes =
      8 + 8 + 4 + 8 + 8 + sizeof(ceph_mds_reply_cap) +
      sizeof(struct ceph_file_layout) +
      sizeof(struct ceph_timespec) * 3 + 4 + // ctime ~ time_warp_seq
      8 + 8 + 8 + 4 + 4 + 4 + 4 + 4 + // size ~ nlink
      8 + 8 + 8 + 8 + 8 + sizeof(struct ceph_timespec) + // dirstat.nfiles ~ rstat.rctime
      sizeof(__u32) + sizeof(__u32) * 2 * dirfragtree._splits.size() + // dirfragtree
      sizeof(__u32) + symlink.length() + // symlink
      sizeof(struct ceph_dir_layout) // dir_layout
      + 4 + file_i->fscrypt_auth.size() // len + data
      + 4 + file_i->fscrypt_file.size() // len + data
      + optmdbl.length()
      ;

    // 带属性时还要计算外层长度、条数及各键值的长度前缀。
    if (xattr_version) {
      bytes += sizeof(__u32) + sizeof(__u32); // xattr buffer len + number entries
      if (pxattrs) {
	for (const auto &p : *pxattrs)
	  bytes += sizeof(__u32) * 2 + p.first.length() + p.second.length();
      }
    } else {
      bytes += sizeof(__u32); // xattr buffer len
    }
    // 内联数据和池命名空间等变长部分也会占用目录回复空间。
    bytes +=
      sizeof(version_t) + sizeof(__u32) + inline_data.length() + // inline data
      1 + 1 + 8 + 8 + 4 + // quota
      4 + layout.pool_ns.size() + // pool ns
      sizeof(struct ceph_timespec) + 8; // btime + change_attr

    // 在新建或发放能力前报告空间不足，读目录方可撤掉本条名字和租约字节。
    if (bytes > max_bytes)
      return -ENOSPC;
  }


  // encode caps
  struct ceph_mds_reply_cap ecap;
  // 快照回复单独计算能力，不推进头版本能力的发放序列。
  if (snapid != CEPH_NOSNAP) {
    /*
     * snapped inodes (files or dirs) only get read-only caps.  always
     * issue everything possible, since it is read only.
     *
     * if a snapped inode has caps, limit issued caps based on the
     * lock state.
     *
     * if it is a live inode, limit issued caps based on the lock
     * state.
     *
     * do NOT adjust cap issued state, because the client always
     * tracks caps per-snap and the mds does either per-interval or
     * multiversion.
     */
    auto fs_name = mdcache->mds->get_mds_map()->get_fs_name();
    std::string path;
    make_path_string(path, true);
    bool has_qtine_auth_caps = session->auth_caps.quarantine_access_in_caps(fs_name, path);

    // 无效快照只给基础状态位，有效快照按当前角色和隔离授权裁剪。
    ecap.caps = valid ? get_caps_allowed_by_type(has_qtine_auth_caps, CAP_ANY) : CEPH_STAT_CAP_INODE;
    // 头版本或已有能力的对象还须满足具体客户端的限制。
    if (last == CEPH_NOSNAP || is_any_caps())
      ecap.caps = ecap.caps & get_caps_allowed_for_client(session, nullptr, file_i);
    // 快照回复将普通能力序列、迁移序列和域编号置零。
    ecap.seq = 0;
    ecap.mseq = 0;
    ecap.realm = 0;
  } else {
    // 头版本允许授权且尚无记录时才接入客户端和快照域。
    if (!no_caps && !cap) {
      // add a new cap
      cap = add_client_cap(client, session, realm);
      // 权威端新增客户端后重新评估唯一持有者。
      if (is_auth())
	choose_ideal_loner();
    }

    int issue = 0;
    if (!no_caps && cap) {
      // 合并主动授予位和客户端需求，再与本次允许位取交集。
      int likes = get_caps_liked();
      int allowed = get_caps_allowed_for_client(session, cap, file_i);
      issue = (cap->wanted() | likes) & allowed;
      // 此回复只追加授权，最终携带合并后的待生效集合。
      cap->issue_norevoke(issue, true);
      // 回复采用合并后的能力集合，可能包含此前已发的位。
      issue = cap->pending();
      dout(10) << "encode_inodestat issuing " << ccap_string(issue)
	       << " seq " << cap->get_last_seq() << dendl;
    // 未传目录域且已有新能力时，即使常规授权受阻也要让客户端获知这条记录。
    } else if (cap && cap->is_new() && !dir_realm) {
      // alway issue new caps to client, otherwise the caps get lost
      ceph_assert(cap->is_stale());
      ceph_assert(!cap->pending());
      // 只固定 inode，不借此恢复失效会话的其他能力。
      issue = CEPH_CAP_PIN;
      cap->issue_norevoke(issue, true);
      dout(10) << "encode_inodestat issuing " << ccap_string(issue)
	       << " seq " << cap->get_last_seq()
	       << "(stale&new caps)" << dendl;
    }

    // 实际发放时记录序列与时间，并带回能力编号、迁移序列和所属域。
    if (issue) {
      cap->set_last_issue();
      cap->set_last_issue_stamp(ceph_clock_now());
      ecap.caps = issue;
      ecap.wanted = cap->wanted();
      ecap.cap_id = cap->get_cap_id();
      ecap.seq = cap->get_last_seq();
      ecap.mseq = cap->get_mseq();
      ecap.realm = realm->inode->ino();
    } else {
      // 未发放时清空能力标识和序列，避免客户端将其当作新授权。
      ecap.cap_id = 0;
      ecap.caps = 0;
      ecap.seq = 0;
      ecap.mseq = 0;
      ecap.realm = 0;
      ecap.wanted = 0;
    }
  }
  // 单独标明回复来自 inode 权威端还是副本。
  ecap.flags = is_auth() ? CEPH_CAP_FLAG_AUTH : 0;
  dout(10) << "encode_inodestat caps " << ccap_string(ecap.caps)
	   << " seq " << ecap.seq << " mseq " << ecap.mseq
	   << " xattrv " << xattr_version << dendl;

  if (inline_data.length() && cap) {
    // 有能力记录时还须核对文件共享位，满足才记下客户端内联版本。
    if ((cap->pending() | getattr_caps) & CEPH_CAP_FILE_SHARED) {
      dout(10) << "including inline version " << inline_version << dendl;
      cap->client_inline_version = inline_version;
    } else {
      dout(10) << "dropping inline version " << inline_version << dendl;
      // 缺少共享位时同时撤掉内联版本和内容。
      inline_version = 0;
      inline_data.clear();
    }
  }

  // include those xattrs?
  if (xattr_version && cap) {
    // 属性共享位可来自当前能力或本次查询掩码。
    if ((cap->pending() | getattr_caps) & CEPH_CAP_XATTR_SHARED) {
      dout(10) << "including xattrs version " << xattr_version << dendl;
      cap->client_xattr_version = xattr_version;
    } else {
      dout(10) << "dropping xattrs version " << xattr_version << dendl;
      // 无权附带属性时置零，让下方编码器省略整个属性表。
      xattr_version = 0;
    }
  }

  // The end result of encode_xattrs() is equivalent to:
  // {
  //   bufferlist xbl;
  //   if (xattr_version) {
  //     if (pxattrs)
  //       encode(*pxattrs, bl);
  //     else
  //       encode((__u32)0, bl);
  //   }
  //   encode(xbl, bl);
  // }
  //
  // But encoding xattrs into the 'xbl' requires a memory allocation.
  // The 'bl' should have enough pre-allocated memory in most cases.
  // Encoding xattrs directly into it can avoid the extra allocation.
  // 直接在回复缓冲中写属性，避免再分配中间缓冲。
  auto encode_xattrs = [xattr_version, pxattrs, &bl]() {
    using ceph::encode;
    if (xattr_version) {
      ceph_le32 xbl_len;
      // 先预留小端长度字段，正文完成后按实际字节数回填。
      auto filler = bl.append_hole(sizeof(xbl_len));
      const auto starting_bl_len = bl.length();
      if (pxattrs)
	encode(*pxattrs, bl);
      else
	// 有版本但表为空时仍需编码零个条目。
	encode((__u32)0, bl);
      // 回填长度不包括长度字段本身。
      xbl_len = bl.length() - starting_bl_len;
      filler.copy_in(sizeof(xbl_len), (char *)&xbl_len);
    } else {
      // 没有属性版本时只写零长度，省略条目数。
      encode((__u32)0, bl);
    }
  };

  /*
   * note: encoding matches MClientReply::InodeStat
   */
  // 支持版本化回复的会话按 InodeStat 约定连续写入字段。
  if (session->info.has_feature(CEPHFS_FEATURE_REPLY_ENCODING)) {
    ENCODE_START(9, 1, bl);
    ceph_file_layout legacy_layout;
    layout.to_legacy(&legacy_layout);
    // 固定部分依次写对象标识、能力、兼容布局和各锁选出的统计。
    encode_contiguous(bl,
      std::tuple{
        oi->ino,
        snapid,
        oi->rdev,
        version,
        xattr_version,
      },
      raw_bytes(ecap),
      raw_bytes(legacy_layout),
      std::tuple{
        any_i->ctime,
        file_i->mtime,
        file_i->atime,
        file_i->time_warp_seq,
        file_i->size,
        max_size,
        file_i->truncate_size,
        file_i->truncate_seq,
        auth_i->mode,
        (uint32_t)auth_i->uid,
        (uint32_t)auth_i->gid,
        link_i->nlink,
        file_i->dirstat.nfiles,
        file_i->dirstat.nsubdirs,
        file_i->rstat.rbytes,
        file_i->rstat.rfiles,
        file_i->rstat.rsubdirs,
        file_i->rstat.rctime,
      });
    // 分片树、链接目标和属性表按协议顺序紧跟固定部分。
    dirfragtree.encode(bl);
    encode_contiguous(bl, symlink, raw_bytes(file_i->dir_layout));
    encode_xattrs();
    // encode(inline_data) is its length and then its buffers, shared rather
    // than copied.
    // 内联内容先写版本和字节数，再附加实际数据。
    encode_contiguous(bl, inline_version, (uint32_t)inline_data.length());
    if (inline_data.length())
      bl.append(inline_data);
    // 配额与目录布局使用同一个策略锁视图。
    const mempool_inode *policy_i = ppolicy ? pi : oi;
    encode(policy_i->quota, bl);
    // 布局命名空间、快照信息与加密字段按新版顺序追加。
    encode_contiguous(bl,
      layout.pool_ns,
      any_i->btime,
      any_i->change_attr,
      file_i->export_pin,
      snap_btime,
      file_i->rstat.rsnaps,
      snap_metadata,
      !file_i->fscrypt_auth.empty(),
      file_i->fscrypt_auth,
      file_i->fscrypt_file);
    // 可选元数据已经编码，直接追加后再写子卷标识。
    encode_nohead(optmdbl, bl);
    encode(get_subvolume_id(), bl);
    // encode inodestat
    ENCODE_FINISH(bl);
  }
  else {
    // 旧式回复依赖连接协商结果决定各扩展字段是否占位。
    ceph_assert(session->get_connection());

    encode(oi->ino, bl);
    encode(snapid, bl);
    encode(oi->rdev, bl);
    encode(version, bl);
    encode(xattr_version, bl);
    encode(ecap, bl);
    {
      ceph_file_layout legacy_layout;
      layout.to_legacy(&legacy_layout);
      encode(legacy_layout, bl);
    }
    encode(any_i->ctime, bl);
    encode(file_i->mtime, bl);
    encode(file_i->atime, bl);
    encode(file_i->time_warp_seq, bl);
    encode(file_i->size, bl);
    encode(max_size, bl);
    encode(file_i->truncate_size, bl);
    encode(file_i->truncate_seq, bl);
    encode(auth_i->mode, bl);
    encode((uint32_t)auth_i->uid, bl);
    encode((uint32_t)auth_i->gid, bl);
    encode(link_i->nlink, bl);
    encode(file_i->dirstat.nfiles, bl);
    encode(file_i->dirstat.nsubdirs, bl);
    encode(file_i->rstat.rbytes, bl);
    encode(file_i->rstat.rfiles, bl);
    encode(file_i->rstat.rsubdirs, bl);
    encode(file_i->rstat.rctime, bl);
    dirfragtree.encode(bl);
    encode(symlink, bl);
    auto& conn = session->get_connection();
    // 对端支持目录散列布局时才在属性前插入该字段。
    if (conn->has_feature(CEPH_FEATURE_DIRLAYOUTHASH)) {
      encode(file_i->dir_layout, bl);
    }
    encode_xattrs();
    // 内联数据、配额、池命名空间和创建时间各自按特性开关编码。
    if (conn->has_feature(CEPH_FEATURE_MDS_INLINE_DATA)) {
      encode(inline_version, bl);
      encode(inline_data, bl);
    }
    if (conn->has_feature(CEPH_FEATURE_MDS_QUOTA)) {
      // 即使旧协议支持配额，也必须按策略锁选择可见值。
      const mempool_inode *policy_i = ppolicy ? pi : oi;
      encode(policy_i->quota, bl);
    }
    if (conn->has_feature(CEPH_FEATURE_FS_FILE_LAYOUT_V2)) {
      encode(layout.pool_ns, bl);
    }
    if (conn->has_feature(CEPH_FEATURE_FS_BTIME)) {
      encode(any_i->btime, bl);
      encode(any_i->change_attr, bl);
    }
  }

  // 副本编码快照后返回零，读目录只在负值时截掉本条记录。
  return valid;
}

// 填充独立能力消息，按客户端对各字段的控制权选择数据版本。
void CInode::encode_cap_message(const ref_t<MClientCaps> &m, Capability *cap)
{
  ceph_assert(cap);

  client_t client = cap->get_client();

  // 文件字段还认可已发的文件独占能力，其余字段分别检查排他锁。
  bool pfile = filelock.is_xlocked_by_client(client) || (cap->issued() & CEPH_CAP_FILE_EXCL);
  bool pauth = authlock.is_xlocked_by_client(client);
  bool plink = linklock.is_xlocked_by_client(client);
  bool pxattr = xattrlock.is_xlocked_by_client(client);
 
  const mempool_inode *oi = get_inode().get();
  const mempool_inode *pi = get_projected_inode().get();
  const mempool_inode *i = (pfile|pauth|plink|pxattr) ? pi : oi;

  dout(20) << __func__ << " pfile " << pfile
	   << " pauth " << pauth << " plink " << plink << " pxattr " << pxattr
	   << " mtime " << i->mtime << " ctime " << i->ctime << " change_attr " << i->change_attr << dendl;

  // 布局、大小、截断、时间和目录统计统一取文件视图。
  i = pfile ? pi:oi;
  m->set_layout(i->layout);
  m->size = i->size;
  m->truncate_seq = i->truncate_seq;
  m->truncate_size = i->truncate_size;
  m->fscrypt_file.assign(i->fscrypt_file.begin(), i->fscrypt_file.end());
  m->fscrypt_auth.assign(i->fscrypt_auth.begin(), i->fscrypt_auth.end());
  m->mtime = i->mtime;
  m->atime = i->atime;
  m->ctime = i->ctime;
  m->btime = i->btime;
  m->change_attr = i->change_attr;
  m->time_warp_seq = i->time_warp_seq;
  m->nfiles = i->dirstat.nfiles;
  m->nsubdirs = i->dirstat.nsubdirs;

  // 仅客户端内联版本落后时附带更新并推进记录。
  if (cap->client_inline_version < i->inline_data.version) {
    m->inline_version = cap->client_inline_version = i->inline_data.version;
    if (i->inline_data.length() > 0)
      i->inline_data.get_data(m->inline_data);
  } else {
    // 零版本告诉接收端本次没有新的内联内容。
    m->inline_version = 0;
  }

  // max_size is min of projected, actual.
  // 与查询回复相同，限制在当前和投影写入范围的交集内。
  uint64_t oldms = oi->get_client_range(client);
  uint64_t newms = pi->get_client_range(client);
  m->max_size = std::min(oldms, newms);

  // 属主和权限由权属锁选择，链接计数由链接锁单独选择。
  i = pauth ? pi:oi;
  m->head.mode = i->mode;
  m->head.uid = i->uid;
  m->head.gid = i->gid;

  i = plink ? pi:oi;
  m->head.nlink = i->nlink;

  using ceph::encode;
  // 属性版本与属性映射必须来自同一视图。
  i = pxattr ? pi:oi;
  const auto& ix = pxattr ? get_projected_xattrs() : get_xattrs();
  // 仅待生效能力允许共享属性且版本更新时才发送完整映射。
  if ((cap->pending() & CEPH_CAP_XATTR_SHARED) &&
      i->xattr_version > cap->client_xattr_version) {
    dout(10) << "    including xattrs v " << i->xattr_version << dendl;
    if (ix)
      encode(*ix, m->xattrbl);
    else
      // 零条目也要发送新版本，使客户端可以清除旧属性。
      encode((__u32)0, m->xattrbl);
    m->head.xattr_version = i->xattr_version;
    cap->client_xattr_version = i->xattr_version;
  }
}



// 编码 MDS 间传递的基础视图，包含历史版本和快照域。
void CInode::_encode_base(bufferlist& bl, uint64_t features)
{
  ENCODE_START(1, 1, bl);
  encode(first, bl);
  encode(*get_inode(), bl, features);
  encode(symlink, bl);
  encode(dirfragtree, bl);
  encode_xattrs(bl);
  // 历史区间和域状态一并传输，接收端可据此解释旧快照。
  encode_old_inodes(bl, features);
  encode(damage_flags, bl);
  encode_snap(bl);
  ENCODE_FINISH(bl);
}
// 按基础视图顺序恢复当前 inode、目录路由及快照历史。
void CInode::_decode_base(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(first, p);
  {
    auto _inode = allocate_inode();
    decode(*_inode, p);
    reset_inode(std::move(_inode));
  }
  {
    std::string tmp;
    decode(tmp, p);
    symlink = std::string_view(tmp);
  }
  decode(dirfragtree, p);
  decode_xattrs(p);
  decode_old_inodes(p);
  decode(damage_flags, p);
  decode_snap(p);
  DECODE_FINISH(p);
}

// 迁移权威归属时按固定顺序传递完整字段锁和唯一持有者身份。
void CInode::_encode_locks_full(bufferlist& bl)
{
  using ceph::encode;
  encode(authlock, bl);
  encode(linklock, bl);
  encode(dirfragtreelock, bl);
  encode(filelock, bl);
  encode(xattrlock, bl);
  encode(snaplock, bl);
  encode(nestlock, bl);
  encode(flocklock, bl);
  encode(policylock, bl);
  encode(loner_cap, bl);
}
// 导入端逐锁恢复状态，再补齐依赖客户端身份的锁内记录。
void CInode::_decode_locks_full(bufferlist::const_iterator& p)
{
  using ceph::decode;
  decode(authlock, p);
  decode(linklock, p);
  decode(dirfragtreelock, p);
  decode(filelock, p);
  decode(xattrlock, p);
  decode(snaplock, p);
  decode(nestlock, p);
  decode(flocklock, p);
  decode(policylock, p);
  decode(loner_cap, p);
  // 将导入的身份同步到各锁，暂用作下一次评估前的候选。
  set_loner_cap(loner_cap);
  want_loner_cap = loner_cap;  // for now, we'll eval() shortly.
}

// 向副本传递各锁的副本视图及恢复提示。
void CInode::_encode_locks_state_for_replica(bufferlist& bl, bool need_recover)
{
  ENCODE_START(1, 1, bl);
  authlock.encode_state_for_replica(bl);
  linklock.encode_state_for_replica(bl);
  dirfragtreelock.encode_state_for_replica(bl);
  filelock.encode_state_for_replica(bl);
  nestlock.encode_state_for_replica(bl);
  xattrlock.encode_state_for_replica(bl);
  snaplock.encode_state_for_replica(bl);
  flocklock.encode_state_for_replica(bl);
  policylock.encode_state_for_replica(bl);
  encode(need_recover, bl);
  ENCODE_FINISH(bl);
}

// 重加入时按目标副本编号单独生成三把分散锁的状态。
void CInode::_encode_locks_state_for_rejoin(bufferlist& bl, int rep)
{
  // TODO versioning?
  authlock.encode_state_for_replica(bl);
  linklock.encode_state_for_replica(bl);
  // 分片树、文件和递归统计锁须考虑该副本在收拢中的位置。
  dirfragtreelock.encode_state_for_rejoin(bl, rep);
  filelock.encode_state_for_rejoin(bl, rep);
  nestlock.encode_state_for_rejoin(bl, rep);
  xattrlock.encode_state_for_replica(bl);
  snaplock.encode_state_for_replica(bl);
  flocklock.encode_state_for_replica(bl);
  policylock.encode_state_for_replica(bl);
}

// 解码副本锁状态时将是否新建传给各锁。
void CInode::_decode_locks_state_for_replica(bufferlist::const_iterator& p, bool is_new)
{
  DECODE_START(1, p);
  authlock.decode_state(p, is_new);
  linklock.decode_state(p, is_new);
  dirfragtreelock.decode_state(p, is_new);
  filelock.decode_state(p, is_new);
  nestlock.decode_state(p, is_new);
  xattrlock.decode_state(p, is_new);
  snaplock.decode_state(p, is_new);
  flocklock.decode_state(p, is_new);
  policylock.decode_state(p, is_new);

  bool need_recover;
  decode(need_recover, p);

  // 恢复提示只对新建副本生效，已有锁不重复设置。
  if (need_recover && is_new) {
    // Auth mds replicated this inode while it's recovering. Auth mds may take xlock on the lock
    // and change the object when replaying unsafe requests.
    authlock.mark_need_recover();
    linklock.mark_need_recover();
    dirfragtreelock.mark_need_recover();
    filelock.mark_need_recover();
    nestlock.mark_need_recover();
    xattrlock.mark_need_recover();
    snaplock.mark_need_recover();
    flocklock.mark_need_recover();
    policylock.mark_need_recover();
  }
  DECODE_FINISH(p);
}
// 重加入时收集可唤醒请求，并记录仍需重新评估的分散锁。
void CInode::_decode_locks_rejoin(bufferlist::const_iterator& p, MDSContext::vec& waiters,
				  list<SimpleLock*>& eval_locks, bool survivor)
{
  authlock.decode_state_rejoin(p, waiters, survivor);
  linklock.decode_state_rejoin(p, waiters, survivor);
  dirfragtreelock.decode_state_rejoin(p, waiters, survivor);
  filelock.decode_state_rejoin(p, waiters, survivor);
  nestlock.decode_state_rejoin(p, waiters, survivor);
  xattrlock.decode_state_rejoin(p, waiters, survivor);
  snaplock.decode_state_rejoin(p, waiters, survivor);
  flocklock.decode_state_rejoin(p, waiters, survivor);
  policylock.decode_state_rejoin(p, waiters, survivor);

  // 只把不稳定且无人持写锁的分散锁加入待评估列表。
  if (!dirfragtreelock.is_stable() && !dirfragtreelock.is_wrlocked())
    eval_locks.push_back(&dirfragtreelock);
  if (!filelock.is_stable() && !filelock.is_wrlocked())
    eval_locks.push_back(&filelock);
  if (!nestlock.is_stable() && !nestlock.is_wrlocked())
    eval_locks.push_back(&nestlock);
}


// IMPORT/EXPORT

// 导出基础字段、缓存状态、边界统计及锁，供新权威端接管。
void CInode::encode_export(bufferlist& bl)
{
  ENCODE_START(5, 4, bl);
  _encode_base(bl, mdcache->mds->mdsmap->get_up_features());

  encode(state, bl);

  encode(pop, bl);

  encode(get_replicas(), bl);

  // include scatterlock info for any bounding CDirs
  bufferlist bounding;
  if (get_inode()->is_dir())
    for (const auto &p : dirfrags) {
      CDir *dir = p.second;
      // 只为导出边界片补送直属与递归统计及其入账基线。
      if (dir->state_test(CDir::STATE_EXPORTBOUND)) {
	encode(p.first, bounding);
	encode(dir->get_fnode()->fragstat, bounding);
	encode(dir->get_fnode()->accounted_fragstat, bounding);
	encode(dir->get_fnode()->rstat, bounding);
	encode(dir->get_fnode()->accounted_rstat, bounding);
	dout(10) << " encoded fragstat/rstat info for " << *dir << dendl;
      }
    }
  encode(bounding, bl);

  // 元数据锁状态与客户端文件锁记录分别编码。
  _encode_locks_full(bl);

  _encode_file_locks(bl);

  ENCODE_FINISH(bl);

  // 导出信息已生成，保留临时引用直到迁移收尾。
  get(PIN_TEMPEXPORTING);
}

// 导出端只保留允许留存的状态，清除热度和唯一身份后释放引用。
void CInode::finish_export()
{
  state &= MASK_STATE_EXPORT_KEPT;

  pop.zero();

  // just in case!
  //dirlock.clear_updated();

  loner_cap = -1;

  put(PIN_TEMPEXPORTING);
}

// 导入端重建本地权威状态及日志段写回责任。
void CInode::decode_import(bufferlist::const_iterator& p,
			   LogSegmentRef const& ls)
{
  DECODE_START(5, p);

  _decode_base(p);

  {
    unsigned s;
    decode(s, p);
    // 仅接纳可迁移的状态位，临时固定还要恢复缓存集合成员关系。
    s &= MASK_STATE_EXPORTED;

    set_ephemeral_pin((s & STATE_DISTEPHEMERALPIN),
		      (s & STATE_RANDEPHEMERALPIN));
    // 显式取得权威身份，其余状态只保留掩码允许迁入的部分。
    state_set(STATE_AUTH | s);
  }

  // 脏位已随消息设置，须显式补拿引用再挂入本地日志段。
  if (is_dirty()) {
    get(PIN_DIRTY);
    _mark_dirty(ls);
  }
  // 父链待写也要独立恢复引用和段归属。
  if (is_dirty_parent()) {
    get(PIN_DIRTYPARENT);
    mark_dirty_parent(ls);
  }

  decode(pop, p);

  decode(get_replicas(), p);
  // 有远端副本时维持复制引用，本端已不再使用副本序号。
  if (is_replicated())
    get(PIN_REPLICATED);
  replica_nonce = 0;

  // decode fragstat info on bounding cdirs
  bufferlist bounding;
  decode(bounding, p);
  auto q = bounding.cbegin();
  // 逐个读取已打开的导出边界片，分别决定两组统计能否采用。
  while (!q.end()) {
    frag_t fg;
    decode(fg, q);
    CDir *dir = get_dirfrag(fg);
    ceph_assert(dir);  // we should have all bounds open

    // Only take the remote's fragstat/rstat if we are non-auth for
    // this dirfrag AND the lock is NOT in a scattered (MIX) state.
    // We know lock is stable, and MIX is the only state in which
    // the inode auth (who sent us this data) may not have the best
    // info.

    // HMM: Are there cases where dir->is_auth() is an insufficient
    // check because the dirfrag is under migration?  That implies
    // it is frozen (and in a SYNC or LOCK state).  FIXME.

    auto _fnode = CDir::allocate_fnode(*dir->get_fnode());
    // 本地负责该片或文件锁为混合态时保留本地直属统计，仍消费两项输入。
    if (dir->is_auth() ||
        filelock.get_state() == LOCK_MIX) {
      dout(10) << " skipped fragstat info for " << *dir << dendl;
      frag_info_t f;
      decode(f, q);
      decode(f, q);
    } else {
      decode(_fnode->fragstat, q);
      decode(_fnode->accounted_fragstat, q);
      dout(10) << " took fragstat info for " << *dir << dendl;
    }
    // 递归统计独立按递归锁判断，不能沿用文件锁结论。
    if (dir->is_auth() ||
        nestlock.get_state() == LOCK_MIX) {
      dout(10) << " skipped rstat info for " << *dir << dendl;
      nest_info_t n;
      decode(n, q);
      decode(n, q);
    } else {
      decode(_fnode->rstat, q);
      decode(_fnode->accounted_rstat, q);
      dout(10) << " took rstat info for " << *dir << dendl;
    }
    // 两组统计均处理完后一次替换边界片的元数据。
    dir->reset_fnode(std::move(_fnode));
  }

  // 边界比较依赖原有锁状态，完成后才装入导出端的完整锁记录。
  _decode_locks_full(p);

  _decode_file_locks(p);

  DECODE_FINISH(p);
}


void InodeStoreBase::dump(Formatter *f) const
{
  inode->dump(f);
  f->dump_string("symlink", symlink);

  f->open_array_section("xattrs");
  if (xattrs) {
    for (const auto& [key, val] : *xattrs) {
      f->open_object_section("xattr");
      f->dump_string("key", key);
      if (val.length()) {
        f->dump_string("val", std::string(val.c_str(), val.length()));
      } else {
        f->dump_string("val", "");
      }
      f->close_section();
    }
  }
  f->close_section();
  f->open_object_section("dirfragtree");
  dirfragtree.dump(f);
  f->close_section(); // dirfragtree
  
  f->open_array_section("old_inodes");
  if (old_inodes) {
    for (const auto &p : *old_inodes) {
      f->open_object_section("old_inode");
      // The key is the last snapid, the first is in the mempool_old_inode
      f->dump_int("last", p.first);
      p.second.dump(f);
      f->close_section();  // old_inode
    }
  }
  f->close_section();  // old_inodes

  f->dump_unsigned("oldest_snap", oldest_snap);
  f->dump_unsigned("damage_flags", damage_flags);
}

template <>
void decode_json_obj(mempool::mds_co::string& t, JSONObj *obj){

  t = mempool::mds_co::string(std::string_view(obj->get_data()));
}

void InodeStoreBase::decode_json(JSONObj *obj)
{
  {
    auto _inode = allocate_inode();
    _inode->decode_json(obj);
    reset_inode(std::move(_inode));
  }

  JSONDecoder::decode_json("symlink", symlink, obj, true);
  // JSONDecoder::decode_json("dirfragtree", dirfragtree, obj, true); // cann't decode it now
  //
  //
  {
    mempool_xattr_map tmp;
    JSONDecoder::decode_json("xattrs", tmp, xattrs_cb, obj, true);
    if (tmp.empty())
      reset_xattrs(xattr_map_ptr());
    else
      reset_xattrs(allocate_xattr_map(std::move(tmp)));
  }
  // JSONDecoder::decode_json("old_inodes", old_inodes, InodeStoreBase::old_indoes_cb, obj, true); // cann't decode old_inodes now
  JSONDecoder::decode_json("oldest_snap", oldest_snap.val, obj, true);
  JSONDecoder::decode_json("damage_flags", damage_flags, obj, true);
  //sr_t srnode;
  //JSONDecoder::decode_json("snap_blob", srnode, obj, true);   // cann't decode it now
  //snap_blob = srnode;
}

void InodeStoreBase::xattrs_cb(InodeStoreBase::mempool_xattr_map& c, JSONObj *obj){

  string k;
  JSONDecoder::decode_json("key", k, obj, true);
  string v;
  JSONDecoder::decode_json("val", v, obj, true);
  c[k.c_str()] = buffer::copy(v.c_str(), v.size());
}

void InodeStoreBase::old_indoes_cb(InodeStoreBase::mempool_old_inode_map& c, JSONObj *obj){

  snapid_t s;
  JSONDecoder::decode_json("last", s.val, obj, true);
  InodeStoreBase::mempool_old_inode i;
  // i.decode_json(obj); // cann't decode now, simon
  c[s] = i;
}

std::list<InodeStore> InodeStore::generate_test_instances()
{
  std::list<InodeStore> ls;
  InodeStore populated;
  populated.get_inode()->ino = 0xdeadbeef;
  populated.get_inode()->mode = S_IFLNK | 0777;
  populated.symlink = "rhubarb";
  ls.push_back(std::move(populated));
  return ls;
}

std::list<InodeStoreBare> InodeStoreBare::generate_test_instances()
{
  std::list<InodeStoreBare> ls;
  InodeStoreBare populated;
  populated.get_inode()->ino = 0xdeadbeef;
  populated.get_inode()->mode = S_IFLNK | 0777;
  populated.symlink = "rhubarb";
  ls.push_back(std::move(populated));
  return ls;
}

void CInode::validate_disk_state(CInode::validated_data *results,
                                 MDSContext *fin)
{
  class ValidationContinuation : public MDSContinuation {
  public:
    MDSContext *fin;
    CInode *in;
    CInode::validated_data *results;
    bufferlist bl;
    CInode *shadow_in;

    enum {
      START = 0,
      BACKTRACE,
      INODE,
      DIRFRAGS,
      SNAPREALM,
    };

    ValidationContinuation(CInode *i,
                           CInode::validated_data *data_r,
                           MDSContext *fin_) :
                             MDSContinuation(i->mdcache->mds->server),
                             fin(fin_),
                             in(i),
                             results(data_r),
                             shadow_in(NULL) {
      set_callback(START, static_cast<Continuation::stagePtr>(&ValidationContinuation::_start));
      set_callback(BACKTRACE, static_cast<Continuation::stagePtr>(&ValidationContinuation::_backtrace));
      set_callback(INODE, static_cast<Continuation::stagePtr>(&ValidationContinuation::_inode_disk));
      set_callback(DIRFRAGS, static_cast<Continuation::stagePtr>(&ValidationContinuation::_dirfrags));
    }

    ~ValidationContinuation() override {
      if (shadow_in) {
	delete shadow_in;
	in->mdcache->num_shadow_inodes--;
      }
    }

    /**
     * Fetch backtrace and set tag if tag is non-empty
     */
    void fetch_backtrace_and_tag(CInode *in,
                                 std::string_view tag, bool is_internal,
                                 Context *fin, int *bt_r, bufferlist *bt)
    {
      const int64_t pool = in->get_backtrace_pool();
      object_t oid = CInode::get_object_name(in->ino(), frag_t(), "");

      ObjectOperation fetch;
      fetch.getxattr("parent", bt, bt_r);
      in->mdcache->mds->objecter->read(oid, object_locator_t(pool), fetch, CEPH_NOSNAP,
				       NULL, 0, fin);
      if (in->mdcache->mds->logger) {
        in->mdcache->mds->logger->inc(l_mds_openino_backtrace_fetch);
        in->mdcache->mds->logger->inc(l_mds_scrub_backtrace_fetch);
      }

      using ceph::encode;
      if (!is_internal) {
        ObjectOperation scrub_tag;
        bufferlist tag_bl;
        encode(tag, tag_bl);
        scrub_tag.setxattr("scrub_tag", tag_bl);
        SnapContext snapc;
        in->mdcache->mds->objecter->mutate(oid, object_locator_t(pool), scrub_tag, snapc,
					   ceph::real_clock::now(),
					   0, NULL);
        if (in->mdcache->mds->logger)
          in->mdcache->mds->logger->inc(l_mds_scrub_set_tag);
      }
    }

    bool _start(int rval) {
      ceph_assert(in->can_auth_pin());
      in->auth_pin(this);

      if (in->is_dirty()) {
	MDCache *mdcache = in->mdcache;  // For the benefit of dout
	auto ino = [this]() { return in->ino(); }; // For the benefit of dout
	dout(20) << "validating a dirty CInode; results will be inconclusive"
	  << dendl;
      }

      C_OnFinisher *conf = new C_OnFinisher(get_io_callback(BACKTRACE),
					    in->mdcache->mds->finisher);

      std::string_view tag = in->scrub_infop->header->get_tag();
      bool is_internal = in->scrub_infop->header->is_internal_tag();
      // Rather than using the usual CInode::fetch_backtrace,
      // use a special variant that optionally writes a tag in the same
      // operation.
      fetch_backtrace_and_tag(in, tag, is_internal, conf, &results->backtrace.ondisk_read_retval, &bl);
      return false;
    }

    bool _backtrace(int rval) {
      // set up basic result reporting and make sure we got the data
      results->performed_validation = true; // at least, some of it!
      results->backtrace.checked = true;

      const int64_t pool = in->get_backtrace_pool();
      inode_backtrace_t& memory_backtrace = results->backtrace.memory_value;
      in->build_backtrace(pool, memory_backtrace);
      bool equivalent, divergent;
      int memory_newer;

      MDCache *mdcache = in->mdcache;  // For the benefit of dout
      auto ino = [this]() { return in->ino(); }; // For the benefit of dout

      // Ignore rval because it's the result of a FAILOK operation
      // from fetch_backtrace_and_tag: the real result is in
      // backtrace.ondisk_read_retval
      dout(20) << "ondisk_read_retval: " << results->backtrace.ondisk_read_retval << dendl;
      if (results->backtrace.ondisk_read_retval != 0) {
        results->backtrace.error_str << "failed to read off disk; see retval";
        // we probably have a new unwritten file!
        // so skip the backtrace scrub for this entry and say that all's well
        if (in->is_mdsdir()){
          dout(20) << "forcing backtrace as passed since mdsdir actually doesn't have backtrace" << dendl;
          results->backtrace.passed = true;
        }
        if (in->is_dirty_parent()) {
          dout(20) << "forcing backtrace as passed since inode is dirty parent" << dendl;
          results->backtrace.passed = true;
        }
        goto next;
      }

      // extract the backtrace, and compare it to a newly-constructed one
      try {
        auto p = bl.cbegin();
	using ceph::decode;
        decode(results->backtrace.ondisk_value, p);
        dout(10) << "decoded " << bl.length() << " bytes of backtrace successfully" << dendl;
      } catch (buffer::error&) {
        if (results->backtrace.ondisk_read_retval == 0 && rval != 0) {
          // Cases where something has clearly gone wrong with the overall
          // fetch op, though we didn't get a nonzero rc from the getxattr
          // operation.  e.g. object missing.
          results->backtrace.ondisk_read_retval = rval;
        }
        results->backtrace.error_str << "failed to decode on-disk backtrace ("
                                     << bl.length() << " bytes)!";
        // we probably have a new unwritten file!
        // so skip the backtrace scrub for this entry and say that all's well
        if (in->is_dirty_parent()) {
          dout(20) << "decode failed; forcing backtrace as passed since "
                      "inode is dirty parent" << dendl;
          results->backtrace.passed = true;
        }

	goto next;
      }

      memory_newer = memory_backtrace.compare(results->backtrace.ondisk_value,
					      &equivalent, &divergent);

      if (divergent || memory_newer < 0) {
        // we're divergent, or on-disk version is newer
        results->backtrace.error_str << "On-disk backtrace is divergent or newer";
        /* if the backtraces are divergent and the link count is 0, then
         * most likely its a stray entry that's being purged and things are
         * well and there's no reason for alarm
         */
        if (divergent && (in->is_dirty_parent() || in->get_inode()->nlink == 0)) {
          results->backtrace.passed = true;
          dout(20) << "divergent backtraces are acceptable when dn "
                      "is being purged or has been renamed or moved to a "
                      "different directory " << *in << dendl;
        } else if (in->is_any_ancestor_inode_a_replica()) {
          results->backtrace.passed = true;
          dout(20) << "divergent backtraces are acceptable when some "
	              "ancestor inodes are replicas " << *in << dendl;
	}
      } else {
        results->backtrace.passed = true;
      }
next:

      if (!results->backtrace.passed && in->scrub_infop->header->get_repair()) {
        std::string path;
	in->make_trimmed_path_string(path);
        in->mdcache->mds->clog->warn() << "bad backtrace on inode " << in->ino()
                                       << "(" << path << "), rewriting it";
        in->mark_dirty_parent(in->mdcache->mds->mdlog->get_current_segment(),
                           false);
        // Flag that we repaired this BT so that it won't go into damagetable
        results->backtrace.repaired = true;
        in->mdcache->mds->damage_table.remove_backtrace_damage_entry(in->ino());
        if (in->mdcache->mds->logger)
          in->mdcache->mds->logger->inc(l_mds_scrub_backtrace_repaired);
      }

      // If the inode's number was free in the InoTable, fix that
      // (#15619)
      {
        InoTable *inotable = mdcache->mds->inotable;

        dout(10) << "scrub: inotable ino = " << in->ino() << dendl;
        dout(10) << "scrub: inotable free says "
          << inotable->is_marked_free(in->ino()) << dendl;

        if (inotable->is_marked_free(in->ino())) {
          LogChannelRef clog = in->mdcache->mds->clog;
          clog->error() << "scrub: inode wrongly marked free: " << in->ino();

          if (in->scrub_infop->header->get_repair()) {
            bool repaired = inotable->repair(in->ino());
            if (repaired) {
              clog->error() << "inode table repaired for inode: " << in->ino();

              inotable->save();
              if (in->mdcache->mds->logger)
                in->mdcache->mds->logger->inc(l_mds_scrub_inotable_repaired);
            } else {
              clog->error() << "Cannot repair inotable while other operations"
                " are in progress";
            }
          }
        }
      }


      if (in->is_dir()) {
        if (in->mdcache->mds->logger)
          in->mdcache->mds->logger->inc(l_mds_scrub_dir_inodes);
	return validate_directory_data();
      } else {
        if (in->mdcache->mds->logger)
          in->mdcache->mds->logger->inc(l_mds_scrub_file_inodes);
	// TODO: validate on-disk inode for normal files
	return true;
      }
    }

    bool validate_directory_data() {
      ceph_assert(in->is_dir());

      if (in->is_base()) {
	if (!shadow_in) {
	  shadow_in = new CInode(in->mdcache);
	  in->mdcache->create_unlinked_system_inode(shadow_in, in->ino(), in->get_inode()->mode);
	  in->mdcache->num_shadow_inodes++;
	}
        shadow_in->fetch(get_internal_callback(INODE));
        if (in->mdcache->mds->logger)
          in->mdcache->mds->logger->inc(l_mds_scrub_dir_base_inodes);
        return false;
      } else {
	// TODO: validate on-disk inode for non-base directories
        if (in->mdcache->mds->logger)
          in->mdcache->mds->logger->inc(l_mds_scrub_dirfrag_rstats);
	results->inode.passed = true;
	return check_dirfrag_rstats();
      }
    }

    bool _inode_disk(int rval) {
      const auto& si = shadow_in->get_inode();
      const auto& i = in->get_inode();

      results->inode.checked = true;
      results->inode.ondisk_read_retval = rval;
      results->inode.ondisk_value = *si;
      results->inode.memory_value = *i;

      if (si->version > i->version) {
        // uh, what?
        results->inode.error_str << "On-disk inode is newer than in-memory one; ";
	goto next;
      } else {
        bool divergent = false;
        int r = i->compare(*si, &divergent);
        results->inode.passed = !divergent && r >= 0;
        if (!results->inode.passed) {
          results->inode.error_str <<
              "On-disk inode is divergent or newer than in-memory one; ";
	  goto next;
        }
      }
next:
      return check_dirfrag_rstats();
    }

    bool check_dirfrag_rstats() {
      if (in->has_subtree_root_dirfrag()) {
	in->mdcache->rdlock_dirfrags_stats(in, get_internal_callback(DIRFRAGS));
	return false;
      } else {
	return immediate(DIRFRAGS, 0);
      }
    }

    bool _dirfrags(int rval) {
      // basic reporting setup
      results->raw_stats.checked = true;
      results->raw_stats.ondisk_read_retval = rval;

      results->raw_stats.memory_value.dirstat = in->get_inode()->dirstat;
      results->raw_stats.memory_value.rstat = in->get_inode()->rstat;
      frag_info_t& dir_info = results->raw_stats.ondisk_value.dirstat;
      nest_info_t& nest_info = results->raw_stats.ondisk_value.rstat;
      bool has_local_dirty_dirfrag = false;

      if (rval != 0) {
        results->raw_stats.error_str << "Failed to read dirfrags off disk";
	goto next;
      }

      // check each dirfrag...
      for (const auto &p : in->dirfrags) {
	CDir *dir = p.second;
        /* If the dirfrag is damaged, we can not do any checks on the fragment. */
        if (in->mdcache->mds->damage_table.is_dirfrag_damaged(dir)) {
          results->raw_stats.error_str << "one or more dirfrags are damaged";
          goto next;
        } else {
	  ceph_assert(dir->get_version() > 0);
	  nest_info.add(dir->get_fnode()->accounted_rstat);
	  dir_info.add(dir->get_fnode()->accounted_fragstat);
          if (dir->is_auth() && dir->is_dirty())
              has_local_dirty_dirfrag = true;
        }
      }
      nest_info.rsubdirs++; // it gets one to account for self
      if (const sr_t *srnode = in->get_projected_srnode(); srnode)
	nest_info.rsnaps += srnode->snaps.size();

      // ...and that their sum matches our inode settings
      if (!dir_info.same_sums(in->get_inode()->dirstat) ||
	  !nest_info.same_sums(in->get_inode()->rstat)) {
	if (in->scrub_infop->header->get_repair()) {
	  results->raw_stats.error_str
	    << "freshly-calculated rstats don't match existing ones (will be fixed)";
	  in->mdcache->repair_inode_stats(in);
          results->raw_stats.repaired = true;
	} else {
	  results->raw_stats.error_str
	    << "freshly-calculated rstats don't match existing ones";
	}
        if (in->is_dirty()) {
          MDCache *mdcache = in->mdcache; // for dout()
          auto ino = [this]() { return in->ino(); }; // for dout()
          dout(20) << "raw stats most likely wont match since inode is dirty; "
                      "please rerun scrub when system is stable; "
                      "assuming passed for now;" << dendl;
          results->raw_stats.passed = true;
        } else if (has_local_dirty_dirfrag || in->has_dirty_remote_dirfrag_scrubbed()) {
          MDCache *mdcache = in->mdcache; // for dout()
          auto ino = [this]() { return in->ino(); }; // for dout()
          dout(20) << (has_local_dirty_dirfrag ? "local": "remote") << " dirfrag : "
	              "raw stats most likely wont match since it's a directory "
	              "inode and a dirfrag is dirty; please rerun scrub when "
		      "system is stable; assuming passed for now;" << dendl;
          results->raw_stats.passed = true;
	  if (in->has_dirty_remote_dirfrag_scrubbed())
	    in->clear_dirty_remote_dirfrag_scrubbed();
	}
	goto next;
      }

      results->raw_stats.passed = true;
      {
        MDCache *mdcache = in->mdcache; // for dout()
        auto ino = [this]() { return in->ino(); }; // for dout()
        dout(20) << "raw stats check passed on " << *in << dendl;
      }

next:
      return true;
    }

    void _done() override {
      if ((!results->raw_stats.checked || results->raw_stats.passed) &&
	  (!results->backtrace.checked || results->backtrace.passed) &&
	  (!results->inode.checked || results->inode.passed))
	results->passed_validation = true;

      // Flag that we did some repair work so that our repair operation
      // can be flushed at end of scrub
      if (results->backtrace.repaired ||
	  results->inode.repaired ||
	  results->raw_stats.repaired)
	in->scrub_infop->header->set_repaired();
      if (fin)
	fin->complete(get_rval());

      in->auth_unpin(this);
    }
  };


  dout(10) << "scrub starting validate_disk_state on " << *this << dendl;
  ValidationContinuation *vc = new ValidationContinuation(this,
                                                          results,
                                                          fin);
  vc->begin();
}

void CInode::validated_data::dump(Formatter *f) const
{
  f->open_object_section("results");
  {
    f->dump_bool("performed_validation", performed_validation);
    f->dump_bool("passed_validation", passed_validation);
    f->open_object_section("backtrace");
    {
      f->dump_bool("checked", backtrace.checked);
      f->dump_bool("passed", backtrace.passed);
      f->dump_int("read_ret_val", backtrace.ondisk_read_retval);
      f->dump_stream("ondisk_value") << backtrace.ondisk_value;
      f->dump_stream("memoryvalue") << backtrace.memory_value;
      f->dump_string("error_str", backtrace.error_str.str());
    }
    f->close_section(); // backtrace
    f->open_object_section("raw_stats");
    {
      f->dump_bool("checked", raw_stats.checked);
      f->dump_bool("passed", raw_stats.passed);
      f->dump_int("read_ret_val", raw_stats.ondisk_read_retval);
      f->dump_stream("ondisk_value.dirstat") << raw_stats.ondisk_value.dirstat;
      f->dump_stream("ondisk_value.rstat") << raw_stats.ondisk_value.rstat;
      f->dump_stream("memory_value.dirstat") << raw_stats.memory_value.dirstat;
      f->dump_stream("memory_value.rstat") << raw_stats.memory_value.rstat;
      f->dump_string("error_str", raw_stats.error_str.str());
    }
    f->close_section(); // raw_stats
    // dump failure return code
    int rc = 0;
    if (backtrace.checked && backtrace.ondisk_read_retval)
      rc = backtrace.ondisk_read_retval;
    if (inode.checked && inode.ondisk_read_retval)
      rc = inode.ondisk_read_retval;
    if (raw_stats.checked && raw_stats.ondisk_read_retval)
      rc = raw_stats.ondisk_read_retval;
    f->dump_int("return_code", rc);
  }
  f->close_section(); // results
}

bool CInode::validated_data::all_damage_repaired() const
{
  bool unrepaired =
    (raw_stats.checked && !raw_stats.passed && !raw_stats.repaired)
    ||
    (backtrace.checked && !backtrace.passed && !backtrace.repaired)
    ||
    (inode.checked && !inode.passed && !inode.repaired);

  return !unrepaired;
}

void CInode::dump(Formatter *f, int flags) const
{
  if (flags & DUMP_PATH) {
    std::string path;
    make_path_string(path, true);
    if (path.empty())
      path = "/";
    f->dump_string("path", path);
  }

  if (flags & DUMP_INODE_STORE_BASE)
    InodeStoreBase::dump(f);
  
  if (flags & DUMP_MDS_CACHE_OBJECT)
    MDSCacheObject::dump(f);

  if (flags & DUMP_LOCKS) {
    f->open_object_section("versionlock");
    versionlock.dump(f);
    f->close_section();

    f->open_object_section("authlock");
    authlock.dump(f);
    f->close_section();

    f->open_object_section("linklock");
    linklock.dump(f);
    f->close_section();

    f->open_object_section("dirfragtreelock");
    dirfragtreelock.dump(f);
    f->close_section();

    f->open_object_section("filelock");
    filelock.dump(f);
    f->close_section();

    f->open_object_section("xattrlock");
    xattrlock.dump(f);
    f->close_section();

    f->open_object_section("snaplock");
    snaplock.dump(f);
    f->close_section();

    f->open_object_section("nestlock");
    nestlock.dump(f);
    f->close_section();

    f->open_object_section("flocklock");
    flocklock.dump(f);
    f->close_section();

    f->open_object_section("policylock");
    policylock.dump(f);
    f->close_section();

    f->open_object_section("quiescelock");
    quiescelock.dump(f);
    f->close_section();
  }

  if (flags & DUMP_STATE) {
    f->open_array_section("states");
    MDSCacheObject::dump_states(f);
    if (state_test(STATE_EXPORTING))
      f->dump_string("state", "exporting");
    if (state_test(STATE_OPENINGDIR))
      f->dump_string("state", "openingdir");
    if (state_test(STATE_FREEZING))
      f->dump_string("state", "freezing");
    if (state_test(STATE_FROZEN))
      f->dump_string("state", "frozen");
    if (state_test(STATE_AMBIGUOUSAUTH))
      f->dump_string("state", "ambiguousauth");
    if (state_test(STATE_EXPORTINGCAPS))
      f->dump_string("state", "exportingcaps");
    if (state_test(STATE_NEEDSRECOVER))
      f->dump_string("state", "needsrecover");
    if (state_test(STATE_PURGING))
      f->dump_string("state", "purging");
    if (state_test(STATE_DIRTYPARENT))
      f->dump_string("state", "dirtyparent");
    if (state_test(STATE_DIRTYRSTAT))
      f->dump_string("state", "dirtyrstat");
    if (state_test(STATE_STRAYPINNED))
      f->dump_string("state", "straypinned");
    if (state_test(STATE_FROZENAUTHPIN))
      f->dump_string("state", "frozenauthpin");
    if (state_test(STATE_DIRTYPOOL))
      f->dump_string("state", "dirtypool");
    if (state_test(STATE_ORPHAN))
      f->dump_string("state", "orphan");
    if (state_test(STATE_MISSINGOBJS))
      f->dump_string("state", "missingobjs");
    f->close_section();
  }

  if (flags & DUMP_CAPS) {
    f->open_array_section("client_caps");
    for (const auto &p : client_caps) {
      auto &client = p.first;
      auto cap = &p.second;
      f->open_object_section("client_cap");
      f->dump_int("client_id", client.v);
      f->dump_string("pending", ccap_string(cap->pending()));
      f->dump_string("issued", ccap_string(cap->issued()));
      f->dump_string("wanted", ccap_string(cap->wanted()));
      f->dump_int("last_sent", cap->get_last_seq());
      f->close_section();
    }
    f->close_section();

    f->dump_int("loner", loner_cap.v);
    f->dump_int("want_loner", want_loner_cap.v);

    f->open_array_section("mds_caps_wanted");
    for (const auto &p : mds_caps_wanted) {
      f->open_object_section("mds_cap_wanted");
      f->dump_int("rank", p.first);
      f->dump_string("cap", ccap_string(p.second));
      f->close_section();
    }
    f->close_section();
  }

  if (flags & DUMP_DIRFRAGS) {
    f->open_array_section("dirfrags");
    auto&& dfs = get_dirfrags();
    for(const auto &dir: dfs) {
      f->open_object_section("dir");
      dir->dump(f, CDir::DUMP_DEFAULT | CDir::DUMP_ITEMS);
      dir->check_rstats();
      f->close_section();
    }
    f->close_section();
  }

  auto realm = find_snaprealm();
  inodeno_t subvol_ino = realm->get_subvolume_ino();
  bool is_subvol = (subvol_ino && subvol_ino == ino());
  f->dump_bool("is_subvolume", is_subvol);
}

/****** Scrub Stuff *****/
void CInode::scrub_info_create() const
{
  dout(25) << __func__ << dendl;
  ceph_assert(!scrub_infop);

  // break out of const-land to set up implicit initial state
  CInode *me = const_cast<CInode*>(this);
  const auto& pi = me->get_projected_inode();

  std::unique_ptr<scrub_info_t> si(new scrub_info_t());
  si->last_scrub_stamp = pi->last_scrub_stamp;
  si->last_scrub_version = pi->last_scrub_version;

  me->scrub_infop.swap(si);
}

void CInode::scrub_maybe_delete_info()
{
  if (scrub_infop &&
      !scrub_infop->scrub_in_progress &&
      !scrub_infop->uninline_in_progress &&
      !scrub_infop->last_scrub_dirty) {
    scrub_infop.reset();
  }
}

void CInode::scrub_initialize(ScrubHeaderRef& header)
{
  dout(20) << __func__ << " with scrub_version " << get_version() << dendl;

  scrub_info();
  scrub_infop->scrub_in_progress = true;
  scrub_infop->uninline_in_progress = false;
  scrub_infop->queued_frags.clear();
  scrub_infop->header = header;
  header->inc_num_pending();
  // right now we don't handle remote inodes
}

void CInode::uninline_initialize()
{
  dout(20) << __func__ << " with scrub_version " << get_version() << dendl;
  scrub_infop->uninline_in_progress = true;
}

void CInode::scrub_aborted() {
  dout(20) << __func__ << dendl;
  ceph_assert(scrub_is_in_progress());

  scrub_infop->scrub_in_progress = false;
  scrub_infop->uninline_in_progress = false;
  scrub_infop->header->dec_num_pending();
  scrub_maybe_delete_info();
}

void CInode::common_finished() {
  if (!scrub_is_in_progress()) {
    scrub_infop->last_scrub_version = get_version();
    scrub_infop->last_scrub_stamp = ceph_clock_now();
    scrub_infop->last_scrub_dirty = true;
    scrub_infop->header->dec_num_pending();
  }
}

void CInode::scrub_finished() {
  dout(20) << __func__ << dendl;
  ceph_assert(scrub_is_in_progress());

  scrub_infop->scrub_in_progress = false;
  common_finished();
}

void CInode::uninline_finished() {
  dout(20) << __func__ << dendl;
  ceph_assert(scrub_is_in_progress());

  scrub_infop->uninline_in_progress = false;
  common_finished();
}

// 目录的反向路径随元数据池定位，其他类型使用当前布局中的池号。
int64_t CInode::get_backtrace_pool() const
{
  if (is_dir()) {
    return mdcache->mds->get_metadata_pool();
  } else {
    // Files are required to have an explicit layout that specifies
    // a pool
    // 非目录必须有有效池号才能构造对象定位器。
    ceph_assert(get_inode()->layout.pool_id != -1);
    return get_inode()->layout.pool_id;
  }
}

// 从最近快照域取得子卷号，没有域时以零表示。
inodeno_t CInode::get_subvolume_id() const {
  auto snapr = find_snaprealm();
  return snapr ? snapr->get_subvolume_ino() : inodeno_t(0);
}

// 检查本地权威片是否需要调整子树边界或迁移目标。
void CInode::queue_export_pin(mds_rank_t export_pin)
{
  // 每个 inode 只入队一次，实际导出留给后续调度。
  if (state_test(CInode::STATE_QUEUEDEXPORTPIN))
    return;

  mds_rank_t target;
  // 显式 rank 直接使用，随机固定按 inode 号确定目标桶。
  if (export_pin >= 0)
    target = export_pin;
  else if (export_pin == MDS_RANK_EPHEMERAL_RAND)
    target = mdcache->hash_into_rank_bucket(ino());
  // 范围约束保留专用标记，分布式目标稍后按片计算。
  else if (export_pin == MDS_RANK_MASK)
    target = MDS_RANK_MASK;
  else
    target = MDS_RANK_NONE;

  unsigned min_frag_bits = mdcache->get_ephemeral_dist_frag_bits();
  bool queue = false;
  for (auto& p : dirfrags) {
    CDir *dir = p.second;
    // 副本无权安排分片迁移。
    if (!dir->is_auth())
      continue;

    if (export_pin == MDS_RANK_EPHEMERAL_DIST) {
      // 分片前缀位数不足时先排队处理分裂需求。
      if (dir->get_frag().bits() < min_frag_bits) {
	// needs split
	queue = true;
	break;
      }
      // 分布式固定同时使用目录号和分片号选择 rank。
      target = mdcache->hash_into_rank_bucket(ino(), dir->get_frag());
    }

    if (target != MDS_RANK_NONE) {
      // 已是子树根仍须核对辅助边界标志和当前权威端。
      if (dir->is_subtree_root()) {
	// set auxsubtree bit or export it
	if (!dir->state_test(CDir::STATE_AUXSUBTREE) ||
	    target != dir->get_dir_auth().first)
	  queue = true;
      } else {
	// create aux subtree or export it
	// 有固定目标但尚无子树边界时也需要入队。
	queue = true;
      }
    } else {
      // clear aux subtrees ?
      // 取消固定时只需清理已有的辅助子树。
      queue = dir->state_test(CDir::STATE_AUXSUBTREE);
    }

    // 任意一片需要调整就足以将整个 inode 入队。
    if (queue)
      break;
  }
  if (queue) {
    // 在状态位和缓存队列中同时登记待处理目录。
    state_set(CInode::STATE_QUEUEDEXPORTPIN);
    mdcache->export_pin_queue.insert(this);
  }
}

// 按本目录的显式策略或均衡范围决定是否检查导出。
void CInode::maybe_export_pin(bool update)
{
  auto&& balancer = mdcache->mds->balancer;
  // 关闭固定策略或对象不是普通目录时无需调度。
  if (!balancer->get_bal_export_pin())
    return;
  if (!is_dir() || !is_normal())
    return;

  dout(15) << __func__ << " update=" << update << " " << *this << dendl;

  // 这里只看本层策略，继承判断由其他调用场景选择。
  mds_rank_t export_pin = get_export_pin(false);
  if (export_pin == MDS_RANK_NONE) {
    // 没有直接目标时，本地范围属性也能触发调度。
    if (has_bal_rank_mask()) {
      // no pin of its own: the mask makes it an aux subtree
      export_pin = MDS_RANK_MASK;
    // 无目标也无范围时，只有显式要求复查才继续处理可能遗留的旧边界。
    } else if (!update) {
      return;
    }
  }

  // 先同步临时固定标志，再按分片现状决定是否排队。
  check_pin_policy(export_pin);
  queue_export_pin(export_pin);
}

// 按参数增加分布式或随机固定标志，统一维护缓存集合。
void CInode::set_ephemeral_pin(bool dist, bool rand)
{
  unsigned state = 0;
  if (dist)
    state |= STATE_DISTEPHEMERALPIN;
  if (rand)
    state |= STATE_RANDEPHEMERALPIN;
  // 两种标志都未请求时不改已有策略。
  if (!state)
    return;

  if (state_test(state) != state) {
    dout(10) << "set ephemeral (" << (dist ? "dist" : "")
	     << (rand ? " rand" : "") << ") pin on " << *this << dendl;
    // 首次取得任一临时标志才插入全局跟踪集合。
    if (!is_ephemerally_pinned()) {
      auto p = mdcache->export_ephemeral_pins.insert(this);
      ceph_assert(p.second);
    }
    state_set(state);
  }
}

// 只撤销指定类型，另一种固定仍可保持集合成员身份。
void CInode::clear_ephemeral_pin(bool dist, bool rand)
{
  unsigned state = 0;
  if (dist)
    state |= STATE_DISTEPHEMERALPIN;
  if (rand)
    state |= STATE_RANDEPHEMERALPIN;

  if (state_test(state)) {
    dout(10) << "clear ephemeral (" << (dist ? "dist" : "")
	     << (rand ? " rand" : "") << ") pin on " << *this << dendl;
    state_clear(state);
    // 两类标志都已清空时才从缓存跟踪集合移除。
    if (!is_ephemerally_pinned()) {
      auto count = mdcache->export_ephemeral_pins.erase(this);
      ceph_assert(count == 1);
    }
  }
}

// 按概率为仍有链接的普通目录选取随机固定策略。
void CInode::maybe_ephemeral_rand(double threshold)
{
  // 配置关闭时清除遗留随机标志。
  if (!mdcache->get_export_ephemeral_random_config()) {
    dout(15) << __func__ << " config false: cannot ephemeral random pin " << *this << dendl;
    clear_ephemeral_pin(false, true);
    return;
  // 非普通目录或链接数为零时不再参与随机选择。
  } else if (!is_dir() || !is_normal()) {
    dout(15) << __func__ << " !dir or !normal: cannot ephemeral random pin " << *this << dendl;
    clear_ephemeral_pin(false, true);
    return;
  } else if (get_inode()->nlink == 0) {
    dout(15) << __func__ << " unlinked directory: cannot ephemeral random pin " << *this << dendl;
    clear_ephemeral_pin(false, true);
    return;
  // 已被选中的目录只需重新核对迁移队列，无需再次抽样。
  } else if (state_test(CInode::STATE_RANDEPHEMERALPIN)) {
    dout(10) << __func__ << " already ephemeral random pinned: requeueing " << *this << dendl;
    queue_export_pin(MDS_RANK_EPHEMERAL_RAND);
    return;
  }

  /* not precomputed? */
  // 负阈值表示尚未预计算，沿父链读取有效概率。
  if (threshold < 0.0) {
    threshold = get_ephemeral_rand();
  }
  // 零概率直接跳过，避免随机数恰为零时误选。
  if (threshold <= 0.0) {
    return;
  }
  // 在零到一之间抽样，阈值和样本使用相同的概率尺度。
  double n = ceph::util::generate_random_number(0.0, 1.0);

  dout(15) << __func__ << " rand " << n << " <?= " << threshold
           << " " << *this << dendl;

  // 命中概率阈值后先登记临时状态，再检查导出目标。
  if (n <= threshold) {
    dout(10) << __func__ << " randomly export pinning " << *this << dendl;
    set_ephemeral_pin(false, true);
    queue_export_pin(MDS_RANK_EPHEMERAL_RAND);
  }
}

// 把随机概率写入可写目录投影，供后续策略选择使用。
void CInode::setxattr_ephemeral_rand(double probability)
{
  ceph_assert(is_dir());
  _get_projected_inode()->export_ephemeral_random_pin = probability;
}

// 在目录投影中设置按分片分布的策略位。
void CInode::setxattr_ephemeral_dist(bool val)
{
  ceph_assert(is_dir());
  _get_projected_inode()->set_ephemeral_distributed_pin(val);
}

// 读取均衡范围，比较即将应用的变更时取队首属性。
std::string CInode::get_bal_rank_mask_from_xattrs(bool projected_node)
{
  // 队尾可能属于更晚的变更，此处只比较本次待出队的属性。
  const auto& pxattrs = (projected_node && !projected_nodes.empty())
                        ? projected_nodes.front().xattrs : get_xattrs();
  if (pxattrs) {
    auto it = pxattrs->find("ceph.dir.bal.mask");
    if (it != pxattrs->end()) {
        // 按缓冲区实际字节数取值，未找到属性时返回空串。
        std::string val(it->second.c_str(), it->second.length());
        return val;
    }
  }
  return "";
}

// 检查已应用属性中键是否存在，空值也算存在。
bool CInode::has_bal_rank_mask() const
{
  static const mempool::mds_co::string name("ceph.dir.bal.mask");
  const auto& px = get_xattrs();
  return px && !px->empty() && px->count(name) > 0;
}

// 沿主父链定位最近的范围策略或停止继承的边界。
CInode *CInode::get_rank_mask_inode(bool inherit)
{
  // 固定功能关闭时直接返回起点。
  if (!mdcache->get_bal_export_pin())
    return this;

  CInode *in = this;
  const CDir *dir = nullptr;

  while (true) {
    // 系统对象、未挂接对象和零链接对象都终止上溯。
    if (in->is_system()) {
      break;
    }

    const CDentry *pdn = in->get_parent_dn();
    if (!pdn) {
      break;
    }

    if (in->get_inode()->nlink == 0) {
      // ignore export pin for unlinked directory
      break;
    }

    // 本层已有范围或调用者不允许继承时保留当前节点。
    if (in->has_bal_rank_mask()) {
      break;
    }

    if (!inherit) {
      break;
    }
    dir = pdn->get_dir();
    in = dir->inode;
  }

  // 返回停止位置，调用方仍需检查该处是否真的有属性。
  return in;
}

// 设置目录投影的显式目标并触发策略复查。
void CInode::set_export_pin(mds_rank_t rank)
{
  ceph_assert(is_dir());
  _get_projected_inode()->export_pin = rank;
  // 此处触发检查，投影正式应用时还会按实际变化复查。
  maybe_export_pin(true);
}

// 从最新投影借用字符映射规则，未配置时返回空指针。
charmap_md_t<mempool::mds_co::pool_allocator> const* CInode::get_charmap() const
{
  dout(25) << __func__ << ": " << *this << dendl;
  auto const& pi = get_projected_inode();
  if (pi->has_charmap()) {
    return &pi->get_charmap();
  }
  return nullptr;
}

// 从本目录向上解析固定策略，可限制为只检查自身。
mds_rank_t CInode::get_export_pin(bool inherit) const
{
  auto&& balancer = mdcache->mds->balancer;
  auto export_pin = balancer->get_bal_export_pin();
  // 全局开关关闭时没有有效导出目标。
  if (!export_pin)
    return MDS_RANK_NONE;

  /* An inode that is export pinned may not necessarily be a subtree root, we
   * need to traverse the parents. A base or system inode cannot be pinned.
   * N.B. inodes not yet linked into a dir (i.e. anonymous inodes) will not
   * have a parent yet.
   */
  mds_rank_t r_target = MDS_RANK_NONE;
  const CInode *in = this;
  const CDir *dir = nullptr;
  while (true) {
    // 遇到系统目录、无主父项或零链接时停止继承。
    if (in->is_system())
      break;
    const CDentry *pdn = in->get_parent_dn();
    if (!pdn)
      break;
    if (in->get_inode()->nlink == 0) {
      // ignore export pin for unlinked directory
      break;
    }

    // 同一层的显式 rank 优先于临时固定策略。
    if (in->get_inode()->export_pin >= 0) {
      return in->get_inode()->export_pin;
    } else if (in->get_inode()->get_ephemeral_distributed_pin() &&
	       mdcache->get_export_ephemeral_distributed_config()) {
      // 继承分布式策略时按路径经过的分片选桶，本目录则保留按片计算标记。
      if (in != this)
	return mdcache->hash_into_rank_bucket(in->ino(), dir->get_frag());
      return MDS_RANK_EPHEMERAL_DIST;
    // 已有随机候选且遇到概率来源时才确认候选。
    } else if (r_target != MDS_RANK_NONE && in->get_inode()->export_ephemeral_random_pin > 0.0) {
      return r_target;
    } else if (r_target == MDS_RANK_NONE && in->is_ephemeral_rand() &&
	       mdcache->get_export_ephemeral_random_config()) {
      /* If a parent overrides a grandparent ephemeral pin policy with an export pin, we use that export pin instead. */
      // 不允许继承时直接报告本地随机标志。
      if (!inherit)
	return MDS_RANK_EPHEMERAL_RAND;
      // 允许继承时暂存候选，祖先显式目标仍可能覆盖它。
      if (in == this)
	r_target = MDS_RANK_EPHEMERAL_RAND;
      else
	r_target = mdcache->hash_into_rank_bucket(in->ino());
    }

    /* The nearest policy up the tree wins: a ceph.dir.bal.mask hides the
     * export pins of the directories above it. A pin on the directory
     * that carries the mask was returned above and wins over the mask. */
    // 尚无随机候选时，本层均衡范围阻断更高层的固定策略。
    if (r_target == MDS_RANK_NONE && in->has_bal_rank_mask()) {
      break;
    }

    if (!inherit)
      break;
    // 保留路径上的分片，供上一层分布式策略计算目标。
    dir = pdn->get_dir();
    in = dir->inode;
  }
  // 到达边界仍未确认候选时返回无固定目标。
  return MDS_RANK_NONE;
}

// 使临时固定标志与当前有效策略一致。
void CInode::check_pin_policy(mds_rank_t export_pin)
{
  if (export_pin == MDS_RANK_EPHEMERAL_DIST) {
    // 先设置新类型再清旧类型，切换时保留集合成员身份。
    set_ephemeral_pin(true, false);
    clear_ephemeral_pin(false, true);
  } else if (export_pin == MDS_RANK_EPHEMERAL_RAND) {
    set_ephemeral_pin(false, true);
    clear_ephemeral_pin(true, false);
  } else if (is_ephemerally_pinned()) {
    // export_pin >= 0 || export_pin == MDS_RANK_NONE
    // 退出临时策略后，继承目标可能要求先撤销原有辅助边界。
    clear_ephemeral_pin(true, true);
    if (export_pin != get_inode()->export_pin) // inherited export_pin
      queue_export_pin(MDS_RANK_NONE);
  }
}

// 查找最近的正随机概率并按缓存配置的上限裁剪。
double CInode::get_ephemeral_rand() const
{
  /* N.B. inodes not yet linked into a dir (i.e. anonymous inodes) will not
   * have a parent yet.
   */
  const CInode *in = this;
  double max = mdcache->export_ephemeral_random_max;
  while (true) {
    // 系统对象、匿名对象或已解除链接的目录不再向上查找。
    if (in->is_system())
      break;
    const CDentry *pdn = in->get_parent_dn();
    if (!pdn)
      break;
    // ignore export pin for unlinked directory
    if (in->get_inode()->nlink == 0)
      break;

    // 本层概率优先于本层用于阻断继承的其他策略。
    if (in->get_inode()->export_ephemeral_random_pin > 0.0)
      return std::min(in->get_inode()->export_ephemeral_random_pin, max);

    /* An export_pin overrides only if no closer parent (incl. this one) has a
     * random pin set.
     */
    // 尚未找到概率就遇到显式或分布式固定时，禁用更高层的随机策略。
    if (in->get_inode()->export_pin >= 0 ||
	in->get_inode()->get_ephemeral_distributed_pin())
      return 0.0;

    in = pdn->get_dir()->inode;
  }
  return 0.0;
}

// 将仍属于上级子树的已打开分片追加到调用方列表。
void CInode::get_nested_dirfrags(std::vector<CDir*>& v) const
{
  for (const auto &p : dirfrags) {
    const auto& dir = p.second;
    if (!dir->is_subtree_root())
      v.push_back(dir);
  }
}

// 只收集自身构成子树边界的已打开分片。
void CInode::get_subtree_dirfrags(std::vector<CDir*>& v) const
{
  for (const auto &p : dirfrags) {
    const auto& dir = p.second;
    if (dir->is_subtree_root())
      v.push_back(dir);
  }
}

// 静默要求专用内部请求持有排他锁，单看锁被占用还不够。
bool CInode::is_quiesced() const { 
  if (!quiescelock.is_xlocked()) {
    return false;
  }
  // check that it's the quiesce op that's holding the lock
  // 反查持锁变更的请求类型，排除其他排他操作。
  auto mut = quiescelock.get_xlock_by();
  ceph_assert(mut); /* that would be weird */
  auto* mdr = dynamic_cast<MDRequestImpl*>(mut.get());
  ceph_assert(mdr); /* also would be weird */
  return mdr->internal_op == CEPH_MDS_OP_QUIESCE_INODE;
}

// 读取本 inode 已生效的隔离标志，不上溯子卷。
bool CInode::has_quarantined() const { 
  return get_inode()->has_quarantined();
}

// return true if the immediate parent snaprealm inode is quarantined
// 沿快照域链核对子卷根，同时考虑隔离变更的在途状态。
bool CInode::is_under_quarantine() const {
  auto snaprealm = find_snaprealm();
  while (snaprealm) {
    inodeno_t subvol_ino = snaprealm->get_subvolume_ino();
    auto *subvol_in = mdcache->get_inode(subvol_ino);
    if (subvol_in) {
      // 解除操作优先于尚未清除的旧隔离标志。
      if (subvol_in->is_quarantine_being_removed()) {
        return false;
      }
      // 正在进入隔离的子卷也要提前限制授权。
      if (subvol_in->is_being_quarantined() || subvol_in->has_quarantined()) {
        return true;
      }
    // 已知子卷号但根未缓存时此处返回否，访问检查另行获取根。
    } else if (subvol_ino) {
      // Subvolume root not in cache — return false rather than
      // fail-closed. Returning true would incorrectly block access to
      // ALL inodes under ANY uncached subvolume (e.g. breaking
      // 'subvolume ls' when only one subvolume is quarantined).
      // Safety is maintained by check_access() fetching the subvolume
      // root when evaluating client requests, and by the quarantine
      // cap revocation walk reaching all inodes under the subtree.
      return false;
    }
    // 当前域未给出结论时才继续检查父域。
    snaprealm = snaprealm->parent;
  }
  return false;
}

// 判断请求是否还需等待静默锁允许写入。
bool CInode::will_block_for_quiesce(const MDRequestRef& mdr) {
  // 请求已持有这把写锁时不因重复检查而阻塞。
  if (mdr && mdr->is_wrlocked(&quiescelock)) {
    return false;
  }
  // 尚未持锁时以当前写锁准入条件预测是否阻塞。
  return !quiescelock.can_wrlock();
}

MEMPOOL_DEFINE_OBJECT_FACTORY(CInode, co_inode, mds_co);
