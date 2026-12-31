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

#include <string_view>
#include <algorithm>

#include "include/types.h"

#include "CDir.h"
#include "CDentry.h"
#include "CInode.h"
#include "Mutation.h"

#include "MDSContext.h"
#include "MDSMap.h"
#include "MDSRank.h"
#include "MDCache.h"
#include "Locker.h"
#include "MDLog.h"
#include "LogSegment.h"
#include "MDBalancer.h"
#include "SnapClient.h"
#include "SnapRealm.h"
#include "cephfs_features.h" // for CEPHFS_FEATURE_REPLY_ENCODING

#include "events/EMetaBlob.h"

#include "common/bloom_filter.hpp"
#include "common/debug.h"
#include "common/likely.h"
#include "include/Context.h"
#include "common/Clock.h"

#include "osdc/Objecter.h"

#include "common/config.h"
#include "include/ceph_assert.h"
#include "include/compat.h"

#include "messages/MClientReply.h" // for struct DirStat

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mdcache->mds->get_nodeid() << ".cache.dir(" << this->dirfrag() << ") "

using namespace std;

// 全局计数让没有冻结树时的成员查询直接返回。
int CDir::num_frozen_trees = 0;
// 正在排空权威引用的树单独计数，完成冻结时转入上一项。
int CDir::num_freezing_trees = 0;

// 新分片共用只读空头，首次原地初始化前必须分配私有副本。
CDir::fnode_const_ptr CDir::empty_fnode = CDir::allocate_fnode();

// 在已持有 MDS 主锁的回调中，通过目标分片定位所属 rank。
class CDirContext : public MDSContext
{
protected:
  // 这里只借用分片指针，排队方负责让它活到回调结束。
  CDir *dir;
  // 基类通过这个入口检查回调执行时的锁归属。
  MDSRank* get_mds() override {return dir->mdcache->mds;}

public:
  // 空分片无法为完成路径提供 MDS 上下文。
  explicit CDirContext(CDir *d) : dir(d) {
    ceph_assert(dir != NULL);
  }
};


// 对象读取和写回完成时，基类先取得 MDS 主锁，避免与请求派发同时改动分片。
class CDirIOContext : public MDSIOContextBase
{
protected:
  // 读写期间由发起路径另持引用，裸指针本身不阻止回收。
  CDir *dir;
  // 定位原分片所在的 MDS，基类在停机时放弃完成，遇到超时或被列入阻止名单时触发重启。
  MDSRank* get_mds() override {return dir->mdcache->mds;}

public:
  // 构造时要求分片有效，完成时还要通过它找到 MDS 主锁。
  explicit CDirIOContext(CDir *d) : dir(d) {
    ceph_assert(dir != NULL);
  }
};


// PINS
//int cdir_pins[CDIR_NUM_PINS] = { 0,0,0,0,0,0,0,0,0,0,0,0,0,0 };


ostream& operator<<(ostream& out, const CDir& dir)
{
  out << "[dir " << dir.dirfrag() << " " << dir.get_trimmed_path() << "/"
      << " [" << dir.first << ",head]";
  if (dir.is_auth()) {
    out << " auth";
    if (dir.is_replicated())
      out << dir.get_replicas();

    if (dir.is_projected())
      out << " pv=" << dir.get_projected_version();
    out << " v=" << dir.get_version();
    out << " cv=" << dir.get_committing_version();
    out << "/" << dir.get_committed_version();
  } else {
    mds_authority_t a = dir.authority();
    out << " rep@" << a.first;
    if (a.second != CDIR_AUTH_UNKNOWN)
      out << "," << a.second;
    out << "." << dir.get_replica_nonce();
  }

  if (dir.is_rep()) out << " REP";

  if (dir.get_dir_auth() != CDIR_AUTH_DEFAULT) {
    if (dir.get_dir_auth().second == CDIR_AUTH_UNKNOWN)
      out << " dir_auth=" << dir.get_dir_auth().first;
    else
      out << " dir_auth=" << dir.get_dir_auth();
  }
  
  if (dir.get_auth_pins() || dir.get_dir_auth_pins()) {
    out << " ap=" << dir.get_auth_pins() 
	<< "+" << dir.get_dir_auth_pins();
#ifdef MDS_AUTHPIN_SET
    dir.print_authpin_set(out);
#endif
  }

  out << " state=" << dir.get_state();
  if (dir.state_test(CDir::STATE_COMPLETE)) out << "|complete";
  if (dir.state_test(CDir::STATE_FREEZINGTREE)) out << "|freezingtree";
  if (dir.state_test(CDir::STATE_FROZENTREE)) out << "|frozentree";
  if (dir.state_test(CDir::STATE_AUXSUBTREE)) out << "|auxsubtree";
  if (dir.state_test(CDir::STATE_FROZENDIR)) out << "|frozendir";
  if (dir.state_test(CDir::STATE_FREEZINGDIR)) out << "|freezingdir";
  if (dir.state_test(CDir::STATE_EXPORTBOUND)) out << "|exportbound";
  if (dir.state_test(CDir::STATE_IMPORTBOUND)) out << "|importbound";
  if (dir.state_test(CDir::STATE_BADFRAG)) out << "|badfrag";
  if (dir.state_test(CDir::STATE_FRAGMENTING)) out << "|fragmenting";
  if (dir.state_test(CDir::STATE_CREATING)) out << "|creating";
  if (dir.state_test(CDir::STATE_COMMITTING)) out << "|committing";
  if (dir.state_test(CDir::STATE_FETCHING)) out << "|fetching";
  if (dir.state_test(CDir::STATE_EXPORTING)) out << "|exporting";
  if (dir.state_test(CDir::STATE_IMPORTING)) out << "|importing";
  if (dir.state_test(CDir::STATE_STICKY)) out << "|sticky";
  if (dir.state_test(CDir::STATE_DNPINNEDFRAG)) out << "|dnpinnedfrag";
  if (dir.state_test(CDir::STATE_ASSIMRSTAT)) out << "|assimrstat";

  // fragstat
  out << " " << dir.get_fnode()->fragstat;
  if (!(dir.get_fnode()->fragstat == dir.get_fnode()->accounted_fragstat))
    out << "/" << dir.get_fnode()->accounted_fragstat;
  if (g_conf()->mds_debug_scatterstat && dir.is_projected()) {
    const auto& pf = dir.get_projected_fnode();
    out << "->" << pf->fragstat;
    if (!(pf->fragstat == pf->accounted_fragstat))
      out << "/" << pf->accounted_fragstat;
  }
  
  // rstat
  out << " " << dir.get_fnode()->rstat;
  if (!(dir.get_fnode()->rstat == dir.get_fnode()->accounted_rstat))
    out << "/" << dir.get_fnode()->accounted_rstat;
  if (g_conf()->mds_debug_scatterstat && dir.is_projected()) {
    const auto& pf = dir.get_projected_fnode();
    out << "->" << pf->rstat;
    if (!(pf->rstat == pf->accounted_rstat))
      out << "/" << pf->accounted_rstat;
 }

  out << " hs=" << dir.get_num_head_items() << "+" << dir.get_num_head_null();
  out << ",ss=" << dir.get_num_snap_items() << "+" << dir.get_num_snap_null();
  if (dir.get_num_dirty())
    out << " dirty=" << dir.get_num_dirty();
  
  if (dir.get_num_ref()) {
    out << " |";
    dir.print_pin_set(out);
  }

  out << " " << &dir;
  return out << "]";
}


void CDir::print(ostream& out) const
{
  out << *this;
}




ostream& CDir::print_db_line_prefix(ostream& out) const
{
  return out << ceph_clock_now() << " mds." << mdcache->mds->get_nodeid() << ".cache.dir(" << this->dirfrag() << ") ";
}



// -------------------------------------------------------------------
// CDir

// 将目录 inode 的一个哈希分片接入缓存，权威身份由创建方指定。
CDir::CDir(CInode *in, frag_t fg, MDCache *mdc, bool auth) :
  mdcache(mdc), inode(in), frag(fg),
  // 各链表使用对象内不同的挂钩，同一 inode 可同时参与统计、冻结和热度跟踪。
  dirty_rstat_inodes(member_offset(CInode, dirty_rstat_item)),
  dirty_dentries(member_offset(CDentry, item_dir_dirty)),
  // 分片可同时挂在日志段的新建列表和脏列表上。
  item_dirty(this), item_new(this),
  // 保存持有权威引用的锁缓存，冻结时可逐个要求失效。
  lock_caches_with_auth_pins(member_offset(MDLockCache::DirItem, item_dir)),
  freezing_inodes(member_offset(CInode, item_freezing_inode)),
  // 初始不指定复制目标，热度按本缓存的衰减率累计。
  dir_rep(REP_NONE),
  pop_me(mdc->decayrate),
  pop_nested(mdc->decayrate),
  pop_auth_subtree(mdc->decayrate),
  pop_auth_subtree_nested(mdc->decayrate),
  pop_lru_subdirs(member_offset(CInode, item_pop_lru)),
  // 默认沿目录 inode 继承权威，显式划分子树时再覆盖。
  dir_auth(CDIR_AUTH_DEFAULT)
{
  // auth
  // 普通文件不能承载目录分片。
  ceph_assert(in->is_dir());
  // 本地权威标志与是否独立划为子树是两个判断。
  if (auth)
    state_set(STATE_AUTH);
}

// 分片移除前由调用方拆除目录项和外部引用。
CDir::~CDir() noexcept = default;

/**
 * Check the recursive statistics on size for consistency.
 * If mds_debug_scatterstat is enabled, assert for correctness,
 * otherwise just print out the mismatch and continue.
 */
bool CDir::check_rstats(bool scrub)
{
  if (!g_conf()->mds_debug_scatterstat && !scrub)
    return true;

  dout(25) << "check_rstats on " << this << dendl;
  if (!is_complete() || !is_auth() || is_frozen()) {
    dout(3) << "check_rstats " << (scrub ? "(scrub) " : "")
            << "bailing out -- incomplete or non-auth or frozen dir on " 
            << *this << dendl;
    return !scrub;
  }

  frag_info_t frag_info;
  nest_info_t nest_info;
  for (auto i = items.begin(); i != items.end(); ++i) {
    if (i->second->last != CEPH_NOSNAP)
      continue;
    CDentry::linkage_t *dnl = i->second->get_linkage();
    if (dnl->is_primary()) {
      CInode *in = dnl->get_inode();
      nest_info.add(in->get_inode()->accounted_rstat);
      if (in->is_dir())
	frag_info.nsubdirs++;
      else
	frag_info.nfiles++;
    } else if (dnl->is_remote())
      frag_info.nfiles++;
  }

  bool good = true;
  // fragstat
  if(!frag_info.same_sums(fnode->fragstat)) {
    dout(1) << "mismatch between head items and fnode.fragstat! printing dentries" << dendl;
    dout(1) << "get_num_head_items() = " << get_num_head_items()
             << "; fnode.fragstat.nfiles=" << fnode->fragstat.nfiles
             << " fnode.fragstat.nsubdirs=" << fnode->fragstat.nsubdirs << dendl;
    good = false;
  } else {
    dout(20) << "get_num_head_items() = " << get_num_head_items()
             << "; fnode.fragstat.nfiles=" << fnode->fragstat.nfiles
             << " fnode.fragstat.nsubdirs=" << fnode->fragstat.nsubdirs << dendl;
  }

  // rstat
  if (!nest_info.same_sums(fnode->rstat)) {
    dout(1) << "mismatch between child accounted_rstats and my rstats!" << dendl;
    dout(1) << "total of child dentries: " << nest_info << dendl;
    dout(1) << "my rstats:              " << fnode->rstat << dendl;
    good = false;
  } else {
    dout(20) << "total of child dentries: " << nest_info << dendl;
    dout(20) << "my rstats:              " << fnode->rstat << dendl;
  }

  if (!good) {
    if (!scrub) {
      for (auto i = items.begin(); i != items.end(); ++i) {
	CDentry *dn = i->second;
	if (dn->get_linkage()->is_primary()) {
	  CInode *in = dn->get_linkage()->inode;
	  dout(1) << *dn << " rstat " << in->get_inode()->accounted_rstat << dendl;
	} else {
	  dout(1) << *dn << dendl;
	}
      }

      ceph_assert(frag_info.nfiles == fnode->fragstat.nfiles);
      ceph_assert(frag_info.nsubdirs == fnode->fragstat.nsubdirs);
      ceph_assert(nest_info.rbytes == fnode->rstat.rbytes);
      ceph_assert(nest_info.rfiles == fnode->rstat.rfiles);
      ceph_assert(nest_info.rsubdirs == fnode->rstat.rsubdirs);
    }
  }
  dout(10) << "check_rstats complete on " << this << dendl;
  return good;
}

// 获得首份能力、失去最后一份能力或迁移主链接时，按 inode 数调整分片跟踪。
void CDir::adjust_num_inodes_with_caps(int d)
{
  // FIXME: smarter way to decide if adding 'this' to open file table
  // 第一个带能力的子 inode 使分片进入跟踪范围。
  if (num_inodes_with_caps == 0 && d > 0)
    mdcache->open_file_table.add_dirfrag(this);
  // 本次扣减恰好清空计数时撤销跟踪，允许一次移走多个 inode。
  else if (num_inodes_with_caps > 0 && num_inodes_with_caps == -d)
    mdcache->open_file_table.remove_dirfrag(this);

  // 先按旧值处理边界，再应用增量并检查有无重复扣减。
  num_inodes_with_caps += d;
  ceph_assert(num_inodes_with_caps >= 0);
}

// 按快照查找同名缓存项，路径遍历命中后还要检查投影链接并按请求要求取锁。
CDentry *CDir::lookup(std::string_view name, snapid_t snap)
{ 
  dout(20) << "lookup (" << name << ", '" << snap << "')" << dendl;
  // 有序键先比较哈希与名称，再按快照末端找第一个不早于目标的候选。
  auto iter = items.lower_bound(dentry_key_t(snap, name, inode->hash_dentry_name(name)));
  // 已越过索引尾部，缓存中没有候选项。
  if (iter == items.end())
    return 0;
  // 下界可能指向其他名称或落在版本间隙，必须复核名称和快照闭区间。
  if (iter->second->get_name() == name &&
      iter->second->first <= snap &&
      iter->second->last >= snap) {
    dout(20) << "  hit -> " << iter->first << dendl;
    return iter->second;
  }
  dout(20) << "  miss -> " << iter->first << dendl;
  // 候选不覆盖目标时只表示缓存未命中，是否需要读后端由路径遍历决定。
  return 0;
}

// 精确匹配区间末端，允许同名的其他历史版本并存。
CDentry *CDir::lookup_exact_snap(std::string_view name, snapid_t last) {
  dout(20) << __func__ << " (" << last << ", '" << name << "')" << dendl;
  // 按与插入时相同的目录哈希构造键，避免只凭文件名误取历史版本。
  auto p = items.find(dentry_key_t(last, name, inode->hash_dentry_name(name)));
  // 只有完整键相等才能复用该目录项。
  if (p == items.end())
    return NULL;
  return p->second;
}

// 随链接类型和权威身份变化调整目录项所在的回收队列。
void CDir::adjust_dentry_lru(CDentry *dn)
{
  bool bottom_lru;
  // 主链接仅在非权威的 stray 目录中进入低优先级队列。
  if (dn->get_linkage()->is_primary()) {
    bottom_lru = !is_auth() && inode->is_stray();
  // 远程链接留在普通队列，空链接则取决于本地是否权威。
  } else if (dn->get_linkage()->is_remote()) {
    bottom_lru = false;
  } else {
    bottom_lru = !is_auth();
  }
  // 队列切换前先检查原位置，目录项只能挂在其中一条链上。
  if (bottom_lru) {
    // 已在目标队列时保持原有次序，避免重复挂链。
    if (!dn->state_test(CDentry::STATE_BOTTOMLRU)) {
      // 先从普通队列摘除，再插入低优先级队列并同步位置标志。
      mdcache->lru.lru_remove(dn);
      mdcache->bottom_lru.lru_insert_mid(dn);
      dn->state_set(CDentry::STATE_BOTTOMLRU);
    }
  } else {
    // 重新具备普通优先级时反向迁移，后续删除依赖这个标志。
    if (dn->state_test(CDentry::STATE_BOTTOMLRU)) {
      mdcache->bottom_lru.lru_remove(dn);
      mdcache->lru.lru_insert_mid(dn);
      dn->state_clear(CDentry::STATE_BOTTOMLRU);
    }
  }
}

/***
 * linking fun
 */

// 为指定快照区间建立空链接，给负查找或后续建链保留位置。
CDentry* CDir::add_null_dentry(std::string_view dname,
			       snapid_t first, snapid_t last)
{
  // foreign
  // 同名同末端的键只能对应一个缓存对象。
  ceph_assert(lookup_exact_snap(dname, last) == 0);
   
  // create dentry
  // 哈希取自所属目录，空链接暂时没有备用名称。
  CDentry* dn = new CDentry(dname, inode->hash_dentry_name(dname), "", first, last);
  dn->dir = this;
  // 从已预留的分片版本起步，避免落后于在途修改。
  dn->version = get_projected_version();
  // 按加载路径核验快照区间，记住首次观察时是否已经异常。
  dn->check_corruption(true);
  // 权威空项放在普通队列，副本上的空项优先回收。
  if (is_auth()) {
    dn->state_set(CDentry::STATE_AUTH);
    mdcache->lru.lru_insert_mid(dn);
  } else {
    mdcache->bottom_lru.lru_insert_mid(dn);
    dn->state_set(CDentry::STATE_BOTTOMLRU);
  }
  
  // add to dir
  ceph_assert(items.count(dn->key()) == 0);
  //assert(null_items.count(dn->get_name()) == 0);

  // 发布索引后按末端是否为当前视图分别统计空项。
  items[dn->key()] = dn;
  if (last == CEPH_NOSNAP)
    num_head_null++;
  else
    num_snap_null++;

  // 重分片已固定现存目录项，新加入的项也要持有同类引用。
  if (state_test(CDir::STATE_DNPINNEDFRAG)) {
    dn->get(CDentry::PIN_FRAGMENTING);
    dn->state_set(CDentry::STATE_FRAGMENTING);
  }    

  dout(12) << __func__ << " " << *dn << dendl;

  // pin?
  // 即使只有空项，首个子项也要阻止分片被回收。
  if (get_num_any() == 1)
    get(PIN_CHILD);
  
  // 四类计数的总和必须覆盖索引中的每个键。
  ceph_assert(get_num_any() == items.size());
  return dn;
}


// 新建主链接并将目标 inode 的父关系接到本分片。
CDentry* CDir::add_primary_dentry(std::string_view dname, CInode *in,
                                  mempool::mds_co::string alternate_name,
				  snapid_t first, snapid_t last) 
{
  // primary
  // 禁止覆盖已有区间末端，否则旧对象的引用将失去索引。
  ceph_assert(lookup_exact_snap(dname, last) == 0);
  
  // create dentry
  // 把备用名称移入目录项，主链接稍后再接入 inode。
  CDentry* dn = new CDentry(dname, inode->hash_dentry_name(dname), std::move(alternate_name), first, last);
  dn->dir = this;
  // 目录项继承当前投影版本和分片的权威身份。
  dn->version = get_projected_version();
  // 在关联目标前记录主项起点是否超出允许的快照范围。
  dn->check_corruption(true);
  if (is_auth()) 
    dn->state_set(CDentry::STATE_AUTH);
  // 只有 stray 的非权威副本降低主链接的缓存优先级。
  if (is_auth() || !inode->is_stray()) {
    mdcache->lru.lru_insert_mid(dn);
  } else {
    mdcache->bottom_lru.lru_insert_mid(dn);
    dn->state_set(CDentry::STATE_BOTTOMLRU);
  }

  // add to dir
  ceph_assert(items.count(dn->key()) == 0);
  //assert(null_items.count(dn->get_name()) == 0);

  // 先建立可查找的键，再接通指向 inode 的正反向关系。
  items[dn->key()] = dn;

  // 先写入正向指针，父关系登记时会校验目标一致。
  dn->get_linkage()->inode = in;

  // 同步父指针、能力计数、冻结引用和快照域。
  link_inode_work(dn, in);

  // 历史主链接与当前主链接分开计数。
  if (dn->last == CEPH_NOSNAP)
    num_head_items++;
  else
    num_snap_items++;
  
  // 新主链接必须随同本轮重分片一起固定。
  if (state_test(CDir::STATE_DNPINNEDFRAG)) {
    dn->get(CDentry::PIN_FRAGMENTING);
    dn->state_set(CDentry::STATE_FRAGMENTING);
  }    

  dout(12) << __func__ << " " << *dn << dendl;

  // pin?
  // 从空分片变成非空时只获取一次子项引用。
  if (get_num_any() == 1)
    get(PIN_CHILD);
  ceph_assert(get_num_any() == items.size());
  return dn;
}

// 用 inode 号和文件类型建立远程链接，无需先加载目标 inode。
CDentry* CDir::add_remote_dentry(std::string_view dname, inodeno_t ino, unsigned char d_type,
                                 mempool::mds_co::string alternate_name,
				 snapid_t first, snapid_t last) 
{
  // foreign
  // 同一键不能同时容纳远程链接和主链接。
  ceph_assert(lookup_exact_snap(dname, last) == 0);

  // create dentry
  // 将远端标识与备用名称一起保存，供后续查找和编码。
  CDentry* dn = new CDentry(dname, inode->hash_dentry_name(dname), std::move(alternate_name), ino, d_type, first, last);
  dn->dir = this;
  // 以分片投影版本初始化，并按本地身份设置权威标志。
  dn->version = get_projected_version();
  // 检查快照起止次序，快照客户端已同步时再核对起点上界。
  dn->check_corruption(true);
  if (is_auth()) 
    dn->state_set(CDentry::STATE_AUTH);
  // 远程链接无论权威归属都进入普通回收队列。
  mdcache->lru.lru_insert_mid(dn);
  
  // add to dir
  ceph_assert(items.count(dn->key()) == 0);
  //assert(null_items.count(dn->get_name()) == 0);

  // 远程链接也占用一个非空键，按快照末端归类。
  items[dn->key()] = dn;
  if (last == CEPH_NOSNAP)
    num_head_items++;
  else
    num_snap_items++;

  // 分片正在迁移目录项时禁止提前淘汰此远程链接。
  if (state_test(CDir::STATE_DNPINNEDFRAG)) {
    dn->get(CDentry::PIN_FRAGMENTING);
    dn->state_set(CDentry::STATE_FRAGMENTING);
  }    

  dout(12) << __func__ << " " << *dn << dendl;

  // pin?
  // 首个远程链接也足以让分片保持驻留。
  if (get_num_any() == 1)
    get(PIN_CHILD);
  
  ceph_assert(get_num_any() == items.size());
  return dn;
}



// 彻底销毁缓存项，调用者不能再使用传入的指针。
void CDir::remove_dentry(CDentry *dn) 
{
  dout(12) << __func__ << " " << *dn << dendl;

  // there should be no client leases at this point!
  // 客户端租约必须先由上层解除。
  ceph_assert(dn->client_leases.empty());

  // 配对释放重分片期间为每个目录项取得的引用。
  if (state_test(CDir::STATE_DNPINNEDFRAG)) {
    dn->put(CDentry::PIN_FRAGMENTING);
    dn->state_clear(CDentry::STATE_FRAGMENTING);
  }    

  // 删除前按原链接类型和快照区间扣减对应计数。
  if (dn->get_linkage()->is_null()) {
    if (dn->last == CEPH_NOSNAP)
      num_head_null--;
    else
      num_snap_null--;
  } else {
    // 主链接和远程链接都从非空项计数中扣除。
    if (dn->last == CEPH_NOSNAP)
      num_head_items--;
    else
      num_snap_items--;
  }

  // 非空项还需解除反向关联，此处不会留下空占位。
  if (!dn->get_linkage()->is_null())
    // detach inode and dentry
    unlink_inode_work(dn);
  
  // remove from list
  // 验证键唯一后从索引移除，避免保留悬空指针。
  ceph_assert(items.count(dn->key()) == 1);
  items.erase(dn->key());

  // clean?
  // 销毁脏项前先退出脏链表并释放脏引用。
  if (dn->is_dirty())
    dn->mark_clean();

  // 位置标志决定应从哪条回收队列摘除。
  if (dn->state_test(CDentry::STATE_BOTTOMLRU))
    mdcache->bottom_lru.lru_remove(dn);
  else
    mdcache->lru.lru_remove(dn);
  // 索引、链接和回收队列全部脱离后才能释放对象。
  delete dn;

  // unpin?
  // 最后一个键消失后才释放整个分片共享的子项引用。
  if (get_num_any() == 0)
    put(PIN_CHILD);
  ceph_assert(get_num_any() == items.size());
}

// 从投影模式取文件类型，以便尚未应用的类型也能写入远程链接。
void CDir::link_remote_inode(CDentry *dn, CInode *in)
{
  link_remote_inode(dn, in->ino(), IFTODT(in->get_projected_inode()->mode));
}

// 原位把空项改为远程链接，保留原索引键。
void CDir::link_remote_inode(CDentry *dn, inodeno_t ino, unsigned char d_type)
{
  dout(12) << __func__ << " " << *dn << " remote " << ino << dendl;
  // 覆盖非空链接会遗漏旧目标的解绑工作。
  ceph_assert(dn->get_linkage()->is_null());

  // 直接填充远端编号及类型，此时不建立本地主父关系。
  dn->get_linkage()->set_remote(ino, d_type);

  // 远程链接不沿用非权威空项的低优先级。
  if (dn->state_test(CDentry::STATE_BOTTOMLRU)) {
    mdcache->bottom_lru.lru_remove(dn);
    mdcache->lru.lru_insert_mid(dn);
    dn->state_clear(CDentry::STATE_BOTTOMLRU);
  }

  // 在同一快照类别内把一个空项转成实项，总数不变。
  if (dn->last == CEPH_NOSNAP) {
    num_head_items++;
    num_head_null--;
  } else {
    num_snap_items++;
    num_snap_null--;
  }
  ceph_assert(get_num_any() == items.size());
}

// 在已有空项上建立 inode 的主父关系。
void CDir::link_primary_inode(CDentry *dn, CInode *in)
{
  dout(12) << __func__ << " " << *dn << " " << *in << dendl;
  // 只有空占位允许直接填入主链接指针。
  ceph_assert(dn->get_linkage()->is_null());

  // 将现有占位指向目标，索引键和已有等待关系无需替换。
  dn->get_linkage()->inode = in;

  // 目标指针就绪后才能把 inode 现有引用传到父项。
  link_inode_work(dn, in);

  // 非权威 stray 仍保留低优先级，其余主项移回普通队列。
  if (dn->state_test(CDentry::STATE_BOTTOMLRU) &&
      (is_auth() || !inode->is_stray())) {
    mdcache->bottom_lru.lru_remove(dn);
    mdcache->lru.lru_insert_mid(dn);
    dn->state_clear(CDentry::STATE_BOTTOMLRU);
  }
  
  // 按当前或历史视图成对调整实项和空项计数。
  if (dn->last == CEPH_NOSNAP) {
    num_head_items++;
    num_head_null--;
  } else {
    num_snap_items++;
    num_snap_null--;
  }

  ceph_assert(get_num_any() == items.size());
}

// 把 inode 已有的缓存状态沿新主链接接入目录层次。
void CDir::link_inode_work( CDentry *dn, CInode *in)
{
  ceph_assert(dn->get_linkage()->get_inode() == in);
  // 此后 inode 能从主父项反查所在分片。
  in->set_primary_parent(dn);

  // set inode version
  //in->inode.version = dn->get_version();
  
  // pin dentry?
  // 已被引用的 inode 需要父项同步驻留。
  if (in->get_num_ref())
    dn->get(CDentry::PIN_INODEPIN);

  // 已在打开文件表中的 inode 要更新其父路径。
  if (in->state_test(CInode::STATE_TRACKEDBYOFT))
    mdcache->open_file_table.notify_link(in);
  // 同一 inode 即使有多个客户端能力也只计一次。
  if (in->is_any_caps())
    adjust_num_inodes_with_caps(1);
  
  // adjust auth pin count
  // 把已有权威引用沿新父项补记，防止冻结漏算。
  if (in->auth_pins)
    dn->adjust_nested_auth_pins(in->auth_pins, NULL);

  // 正在冻结的 inode 需要后续唤醒，已冻结的只累计数量。
  if (in->is_freezing_inode())
    freezing_inodes.push_back(&in->item_freezing_inode);
  else if (in->is_frozen_inode() || in->is_frozen_auth_pin())
    num_frozen_inodes++;

  // verify open snaprealm parent
  // 自带快照域时重接上级域，否则带能力的 inode 跟随新父域。
  if (in->snaprealm)
    in->snaprealm->adjust_parent();
  // 无独立域且已有能力时，客户端快照跟踪随父目录迁移。
  else if (in->is_any_caps())
    in->move_to_realm(inode->find_snaprealm());

  // 父目录已静默时把新接入的子项纳入静默范围。
  bool is_quiesced = inode->is_quiesced();
  if (is_quiesced) {
    mdcache->add_quiesce(inode, in);
  }
}

// 解除链接但保留空目录项，供后续重连或记录删除。
void CDir::unlink_inode(CDentry *dn, bool adjust_lru)
{
  if (dn->get_linkage()->is_primary()) {
    dout(12) << __func__ << " " << *dn << " " << *dn->get_linkage()->get_inode() << dendl;
  } else {
    dout(12) << __func__ << " " << *dn << dendl;
  }

  // 先拆除此项对应的父关系，远程链接不改变目标的主父项。
  unlink_inode_work(dn);

  // 调用者允许调整时才降低非权威空项的回收优先级。
  if (adjust_lru && !is_auth() &&
      !dn->state_test(CDentry::STATE_BOTTOMLRU)) {
    mdcache->lru.lru_remove(dn);
    mdcache->bottom_lru.lru_insert_mid(dn);
    dn->state_set(CDentry::STATE_BOTTOMLRU);
  }

  // 当前项和历史项各自在原类别内由实转空。
  if (dn->last == CEPH_NOSNAP) {
    num_head_items--;
    num_head_null++;
  } else {
    num_snap_items--;
    num_snap_null++;
  }
  ceph_assert(get_num_any() == items.size());
}

// 尝试丢弃新建后又解除链接的空占位。
void CDir::try_remove_unlinked_dn(CDentry *dn)
{
  ceph_assert(dn->dir == this);
  ceph_assert(dn->get_linkage()->is_null());
  
  // no pins (besides dirty)?
  // 脏标志最多解释一个引用，其余持有者仍需此项。
  if (dn->get_num_ref() != dn->is_dirty()) 
    return;

  // was the dn new?
  // 旧项可能还要向对象存储提交删除，只有新项可直接撤销。
  if (dn->is_new()) {
    dout(10) << __func__ << " " << *dn << " in " << *this << dendl;
    // 先撤销尚未提交的脏记录再销毁占位。
    if (dn->is_dirty())
      dn->mark_clean();
    remove_dentry(dn);

    // NOTE: we may not have any more dirty dentries, but the fnode
    // still changed, so the directory must remain dirty.
  }
}


// 按原链接类型拆除反向关系，目录项计数由外层维护。
void CDir::unlink_inode_work(CDentry *dn)
{
  CInode *in = dn->get_linkage()->get_inode();

  // 远程目标可能没有载入，只有已有指针时才拆反向链接。
  if (dn->get_linkage()->is_remote()) {
    // remote
    // 仅带远端编号的目录项没有本地反向引用需要释放。
    if (in) 
      dn->unlink_remote(dn->get_linkage());

    // 清空远端编号和类型后恢复为空链接。
    dn->get_linkage()->set_remote(0, 0);
  } else if (dn->get_linkage()->is_primary()) {
    // primary
    // unpin dentry?
    // 释放因目标 inode 驻留而附加的父项引用。
    if (in->get_num_ref())
      dn->put(CDentry::PIN_INODEPIN);

    // 趁原父关系仍可查时通知打开文件表断链。
    if (in->state_test(CInode::STATE_TRACKEDBYOFT))
      mdcache->open_file_table.notify_unlink(in);
    // 带能力的 inode 离开后可能使整个分片退出跟踪。
    if (in->is_any_caps())
      adjust_num_inodes_with_caps(-1);
    
    // unlink auth_pin count
    // 从旧路径扣除嵌套权威引用，可能触发冻结完成。
    if (in->auth_pins)
      dn->adjust_nested_auth_pins(-in->auth_pins, nullptr);

    // 按冻结阶段撤销等待链挂钩或完成计数。
    if (in->is_freezing_inode())
      in->item_freezing_inode.remove_myself();
    else if (in->is_frozen_inode() || in->is_frozen_auth_pin())
      num_frozen_inodes--;

    // detach inode
    // 最后断开主父关系，子目录还要离开旧父的热度队列。
    in->remove_primary_parent(dn);
    if (in->is_dir())
      in->item_pop_lru.remove_myself();
    dn->get_linkage()->inode = 0;
  } else {
    ceph_assert(!dn->get_linkage()->is_null());
  }
}

// 在淘汰当前视图的目录项时记录名称，供不完整分片排除未出现的名字。
void CDir::add_to_bloom(CDentry *dn)
{
  // 历史快照不参与当前名字的否定判断。
  ceph_assert(dn->last == CEPH_NOSNAP);
  if (!bloom) {
    /* not create bloom filter for incomplete dir that was added by log replay */
    // 首次建表必须从完整缓存开始，否则先前缺失的名字会被误判。
    if (!is_complete())
      return;

    /* don't maintain bloom filters in standby replay (saves cycles, and also
     * avoids need to implement clearing it in EExport for #16924) */
    // 备用回放不维护这个仅在本地有效的过滤器。
    if (mdcache->mds->is_standby_replay()) {
      return;
    }

    // 用实项数估算容量，下限为一百项，误报概率取容量倒数。
    unsigned size = get_num_head_items() + get_num_snap_items();
    if (size < 100) size = 100;
    bloom.reset(new bloom_filter(size, 1.0 / size, 0));
  }
  /* This size and false positive probability is completely random.*/
  // 按名称实际字节数插入，不编码快照号。
  bloom->insert(dn->get_name().data(), dn->get_name().size());
}

// 返回可能命中，调用者必须先区分无过滤器和确定未命中。
bool CDir::is_in_bloom(std::string_view name)
{
  if (!bloom)
    // 调用方若未先确认过滤器存在，不能把这个返回值当作名称缺失的依据。
    return false;
  return bloom->contains(name.data(), name.size());
}

// 清除本地过滤器后不能再凭它跳过后端读取。
void CDir::remove_bloom() {
  bloom.reset();
}

// 清理没有投影修改的空项，结束时要求两类空项都已清空。
void CDir::remove_null_dentries() {
  dout(12) << __func__ << " " << *this << dendl;

  auto p = items.begin();
  // 按索引遍历所有视图，既检查当前空项也检查历史空项。
  while (p != items.end()) {
    CDentry *dn = p->second;
    // 先推进迭代器，删除当前键会使其失效。
    ++p;
    // 投影中的空项可能即将建链，不能提前销毁。
    if (dn->get_linkage()->is_null() && !dn->is_projected())
      remove_dentry(dn);
  }

  ceph_assert(num_snap_null == 0);
  ceph_assert(num_head_null == 0);
  ceph_assert(get_num_any() == items.size());
}

/** remove dirty null dentries for deleted directory. the dirfrag will be
 *  deleted soon, so it's safe to not commit dirty dentries.
 *
 *  This is called when a directory is being deleted, a prerequisite
 *  of which is that its children have been unlinked: we expect to only see
 *  null, unprojected dentries here.
 */
// 目录已移入 stray 后，按快照保留需求回收剩余目录项。
void CDir::try_remove_dentries_for_stray()
{
  dout(10) << __func__ << dendl;
  ceph_assert(get_parent_dir()->inode->is_stray());

  // clear dirty only when the directory was not snapshotted
  // 没有独立快照域时才允许放弃脏记录。
  bool clear_dirty = !inode->snaprealm;

  auto p = items.begin();
  // 当前项须已解链，历史项则可能仍保有主链接。
  while (p != items.end()) {
    CDentry *dn = p->second;
    ++p;
    // 当前视图应已完成解链，不应再有投影修改。
    if (dn->last == CEPH_NOSNAP) {
      ceph_assert(!dn->is_projected());
      ceph_assert(dn->get_linkage()->is_null());
      // 即将随目录删除的空项无需单独写回。
      if (clear_dirty && dn->is_dirty())
	dn->mark_clean();
      // It's OK to remove lease prematurely because we will never link
      // the dentry to inode again.
      // 经 Locker 撤销租约后重新检查是否还有引用。
      if (dn->is_any_leases())
	dn->remove_client_leases(mdcache->mds->locker);
      // 仍有持有者时保留缓存对象。
      if (dn->get_num_ref() == 0)
	remove_dentry(dn);
    } else {
      ceph_assert(!dn->is_projected());
      CDentry::linkage_t *dnl= dn->get_linkage();
      CInode *in = NULL;
      // 历史主链接还拥有对应的 inode，必要时一起清脏。
      if (dnl->is_primary()) {
	in = dnl->get_inode();
	if (clear_dirty && in->is_dirty())
	  in->mark_clean();
      }
      // 历史目录项自身也可能持有脏引用。
      if (clear_dirty && dn->is_dirty())
	dn->mark_clean();
      // 先删无引用的父项，再从缓存移除其主链接目标。
      if (dn->get_num_ref() == 0) {
	remove_dentry(dn);
	// 只有保存过主链接目标时才从 inode 缓存一并移除。
	if (in)
	  mdcache->remove_inode(in);
      }
    }
  }

  // 子项处理完后按同一条件撤销分片的脏状态。
  if (clear_dirty && is_dirty())
    mark_clean();
}

// 仅当没有存活快照和外部引用需要该历史项时才裁剪。
bool CDir::try_trim_snap_dentry(CDentry *dn, const set<snapid_t>& snaps)
{
  // 当前视图永远不能按过期快照回收。
  if (dn->last == CEPH_NOSNAP) {
    return false;
  }
  // 首个不早于区间起点的快照即可判定两者是否相交。
  set<snapid_t>::const_iterator p = snaps.lower_bound(dn->first);
  CDentry::linkage_t *dnl= dn->get_linkage();
  CInode *in = 0;
  // 远程项不拥有目标 inode 的回收权。
  if (dnl->is_primary())
    in = dnl->get_inode();
  // 区间无交集且双方最多只剩脏引用，才可放弃写回。
  if ((p == snaps.end() || *p > dn->last) &&
      (dn->get_num_ref() == dn->is_dirty()) &&
      (!in || in->get_num_ref() == in->is_dirty())) {
    dout(10) << " purging snapped " << *dn << dendl;
    // 先移除 inode 的脏引用，再拆除父项并回收目标。
    if (in && in->is_dirty())
      in->mark_clean();
    remove_dentry(dn);
    // 主链接目标已失去父项，满足引用条件时一并移出缓存。
    if (in) {
      dout(10) << " purging snapped " << *in << dendl;
      mdcache->remove_inode(in);
    }
    // 返回成功表示传入的目录项已被销毁。
    return true;
  }
  return false;
}


/**
 * steal_dentry -- semi-violently move a dentry from one CDir to another
 * (*) violently, in that nitems, most pins, etc. are not correctly maintained 
 * on the old CDir corpse; must call finish_old_fragment() when finished.
 */
// 分裂或合并时直接搬移目录项，旧分片的残余账目留给最终清理。
void CDir::steal_dentry(CDentry *dn)
{
  dout(15) << __func__ << " " << *dn << dendl;

  // 在更换反向指针前利用旧分片定位并移除原键。
  items[dn->key()] = dn;

  dn->dir->items.erase(dn->key());
  // 旧索引清空时释放子项引用，新分片首项则补取引用。
  if (dn->dir->items.empty())
    dn->dir->put(PIN_CHILD);

  // 新片尚未统计本项，此时零计数表示正在接收首项。
  if (get_num_any() == 0)
    get(PIN_CHILD);
  // 空项只影响缓存数量，不计入目录文件统计。
  if (dn->get_linkage()->is_null()) {
    if (dn->last == CEPH_NOSNAP)
      num_head_null++;
    else
      num_snap_null++;
  // 当前实项需要重建新分片的直接统计和递归统计。
  } else if (dn->last == CEPH_NOSNAP) {
      num_head_items++;

    auto _fnode = _get_fnode();

    // 主链接携带目标 inode，能重建直接类型及已上报的递归贡献。
    if (dn->get_linkage()->is_primary()) {
      CInode *in = dn->get_linkage()->get_inode();
      // 从投影 inode 取已向上记账的部分，未传播的差额另行保留。
      const auto& pi = in->get_projected_inode();
      if (in->is_dir()) {
	_fnode->fragstat.nsubdirs++;
	// 子目录的热度挂钩随主链接迁移。
	if (in->item_pop_lru.is_on_list())
	  pop_lru_subdirs.push_back(&in->item_pop_lru);
      } else {
	_fnode->fragstat.nfiles++;
      }
      // 分别累加字节、文件、子目录和快照数，变更时间取较新者。
      _fnode->rstat.rbytes += pi->accounted_rstat.rbytes;
      _fnode->rstat.rfiles += pi->accounted_rstat.rfiles;
      _fnode->rstat.rsubdirs += pi->accounted_rstat.rsubdirs;
      _fnode->rstat.rsnaps += pi->accounted_rstat.rsnaps;
      // 多个子项的递归变化时间取最大值，不能像数量那样累加。
      if (pi->accounted_rstat.rctime > fnode->rstat.rctime)
	_fnode->rstat.rctime = pi->accounted_rstat.rctime;

      // 带能力的主链接使新分片参与打开文件跟踪。
      if (in->is_any_caps())
	adjust_num_inodes_with_caps(1);

      // move dirty inode rstat to new dirfrag
      // 尚有递归差额的 inode 改挂新分片等待汇入。
      if (in->is_dirty_rstat())
	dirty_rstat_inodes.push_back(&in->dirty_rstat_item);
    } else if (dn->get_linkage()->is_remote()) {
      // 远程项依赖记录的类型，只贡献直接计数。
      if (dn->get_linkage()->get_remote_d_type() == DT_DIR)
	_fnode->fragstat.nsubdirs++;
      else
	_fnode->fragstat.nfiles++;
    }
  } else {
    // 历史实项不计入当前规模，但仍要转移尚未汇入的统计。
    num_snap_items++;
    if (dn->get_linkage()->is_primary()) {
      CInode *in = dn->get_linkage()->get_inode();
      // 历史目标仍可能需要传播快照期间积累的统计变化。
      if (in->is_dirty_rstat())
	dirty_rstat_inodes.push_back(&in->dirty_rstat_item);
    }
  }

  {
    // 在覆盖父指针之前从旧分片向新分片转移嵌套引用。
    int dap = dn->get_num_dir_auth_pins();
    if (dap) {
      // 先让新片接管引用，再从旧片扣除，后者可能触发冻结检查。
      adjust_nested_auth_pins(dap, NULL);
      dn->dir->adjust_nested_auth_pins(-dap, NULL);
    }
  }

  // 脏项随新分片写回，链表挂钩和数量必须同步迁移。
  if (dn->is_dirty()) {
    dirty_dentries.push_back(&dn->item_dir_dirty);
    num_dirty++;
  }

  // 所有依赖旧父指针的调整完成后才切换归属。
  dn->dir = this;
}

// 拆分或合并前暂存按名称和快照等待的回调。
void CDir::prepare_old_fragment(map<string_snap_t, MDSContext::vec >& dentry_waiters, bool replay)
{
  // auth_pin old fragment for duration so that any auth_pinning
  // during the dentry migration doesn't trigger side effects
  // 在线权威分片在搬迁期间额外固定，回放不参与现场冻结。
  if (!replay && is_auth())
    auth_pin(this);

  // 同键等待者追加到公共容器，避免合并时相互覆盖。
  if (!waiting_on_dentry.empty()) {
    for (const auto &p : waiting_on_dentry) {
      std::copy(p.second.begin(), p.second.end(),
		std::back_inserter(dentry_waiters[p.first]));
    }
    // 全部转出后释放旧分片为等待队列持有的引用。
    waiting_on_dentry.clear();
    put(PIN_DNWAITER);
  }
}

// 发布新分片前为在线权威对象建立冻结和完整状态。
void CDir::prepare_new_fragment(bool replay)
{
  if (!replay && is_auth()) {
    // 迁移期间先阻止新操作进入，再声明内容完整。
    _freeze_dir();
    mark_complete();
  }
  // 将新分片登记到所属目录 inode。
  inode->add_dirfrag(this);
}

// 回收已搬空的旧分片，把需要重新调度的等待者交还调用方。
void CDir::finish_old_fragment(MDSContext::vec& waiters, bool replay)
{
  // take waiters _before_ unfreeze...
  // 仅在线操作需要转交等待者并解除迁移时的冻结。
  if (!replay) {
    take_waiting(WAIT_ANY_MASK, waiters);
    if (is_auth()) {
      // 先配对释放准备阶段的权威引用，再撤销单分片冻结。
      auth_unpin(this);  // pinned in prepare_old_fragment
      ceph_assert(is_frozen_dir());
      // 解除冻结会释放冻结引用，并恢复原片上的解冻等待者。
      unfreeze_dir();
    }
  }

  // 收尾时不应再有留在旧路径上的嵌套或直接权威引用。
  ceph_assert(dir_auth_pins == 0);
  ceph_assert(auth_pins == 0);

  // 搬移时只累加了新分片的计数，旧分片在这里统一归零。
  num_head_items = num_head_null = 0;
  num_snap_items = num_snap_null = 0;
  // 一次扣完带能力的 inode 数，解除旧分片的打开文件跟踪。
  adjust_num_inodes_with_caps(-num_inodes_with_caps);

  // this mirrors init_fragment_pins()
  // 权威方清除旧副本映射，脏记录不再由旧分片提交。
  if (is_auth()) 
    clear_replica_map();
  // 旧分片不再写回，需从原日志段的脏链表摘除。
  if (is_dirty())
    mark_clean();
  // 导入边界、导出边界和子树根各有独立的驻留引用。
  if (state_test(STATE_IMPORTBOUND))
    put(PIN_IMPORTBOUND);
  if (state_test(STATE_EXPORTBOUND))
    put(PIN_EXPORTBOUND);
  if (is_subtree_root())
    put(PIN_SUBTREE);

  // 前面已断言直接权威引用归零，正常收尾不会进入此分支。
  if (auth_pins > 0)
    put(PIN_AUTHPIN);

  // 此时只允许目录 inode 要求保留的粘性引用存在。
  ceph_assert(get_num_ref() == (state_test(STATE_STICKY) ? 1:0));
}

// 为直接继承状态位的新分片补齐对应的缓存引用。
void CDir::init_fragment_pins()
{
  // 有副本时保留分片，直到副本映射清空。
  if (is_replicated())
    get(PIN_REPLICATED);
  // 继承脏位不会自动执行首次标脏的取引用动作。
  if (state_test(STATE_DIRTY))
    get(PIN_DIRTY);
  // 迁移边界和独立子树根分别阻止新分片被提前淘汰。
  if (state_test(STATE_EXPORTBOUND))
    get(PIN_EXPORTBOUND);
  if (state_test(STATE_IMPORTBOUND))
    get(PIN_IMPORTBOUND);
  if (is_subtree_root())
    get(PIN_SUBTREE);
}

// 按当前投影规模加历史实项数判断是否超过拆分阈值。
bool CDir::should_split() const {
  uint64_t split_size = mdcache->mds->balancer->get_bal_split_size();
  uint64_t items = get_frag_size() + get_num_snap_items();
  // 阈值为零时关闭此判断，恰好等于阈值也不拆。
  return split_size > 0 && items > split_size;
}

// 按新增哈希位拆分目录，同时重分配键、等待者和统计差额。
void CDir::split(int bits, std::vector<CDir*>* subs, MDSContext::vec& waiters, bool replay)
{
  dout(10) << "split by " << bits << " bits on " << *this << dendl;

  // 在线拆分权威分片必须掌握全部目录项。
  ceph_assert(replay || is_complete() || !is_auth());

  frag_vec_t frags;
  // 每增加一位就把候选子分片数量翻倍。
  frag.split(bits, frags);

  vector<CDir*> subfrags(1 << bits);
  
  // 缺少逐键热度时把原有负载等分给所有子分片。
  double fac = 1.0 / (double)(1 << bits);  // for scaling load vecs

  // 以目录 inode 的投影统计版本判定旧记账基线是否有效。
  version_t rstat_version = inode->get_projected_inode()->rstat.version;
  version_t dirstat_version = inode->get_projected_inode()->dirstat.version;

  nest_info_t rstatdiff;
  frag_info_t fragstatdiff;
  // 仅保留同一版本下已记账量与实际量的递归差额。
  if (fnode->accounted_rstat.version == rstat_version)
    rstatdiff.add_delta(fnode->accounted_rstat, fnode->rstat);
  // 直接文件统计使用独立的目录统计版本。
  if (fnode->accounted_fragstat.version == dirstat_version)
    fragstatdiff.add_delta(fnode->accounted_fragstat, fnode->fragstat);
  dout(10) << " rstatdiff " << rstatdiff << " fragstatdiff " << fragstatdiff << dendl;

  map<string_snap_t, MDSContext::vec > dentry_waiters;
  // 搬移前先取出等待者，缺失的键也可能有请求在等。
  prepare_old_fragment(dentry_waiters, replay);

  // create subfrag dirs
  int n = 0;
  // 为每个哈希范围建立与原分片权威身份一致的对象。
  for (const auto& fg : frags) {
    CDir *f = new CDir(inode, fg, mdcache, is_auth());
    // 仅继承可迁移状态和完整位，另行复制副本映射。
    f->state_set(state & (MASK_STATE_FRAGMENT_KEPT | STATE_COMPLETE));
    f->get_replicas() = get_replicas();
    // 各种口径的负载分别缩放，避免拆分放大总热度。
    f->pop_me = pop_me;
    f->pop_me.scale(fac);

    // FIXME; this is an approximation
    // 同步拆分嵌套热度和权威范围内的两种累计值。
    f->pop_nested = pop_nested;
    f->pop_nested.scale(fac);
    f->pop_auth_subtree = pop_auth_subtree;
    f->pop_auth_subtree.scale(fac);
    f->pop_auth_subtree_nested = pop_auth_subtree_nested;
    f->pop_auth_subtree_nested.scale(fac);

    dout(10) << " subfrag " << fg << " " << *f << dendl;
    // 下标表服务于后续路由，输出向量交给调用者持有。
    subfrags[n++] = f;
    subs->push_back(f);

    // 继承原权威边界和共享冻结状态后再登记分片。
    f->set_dir_auth(get_dir_auth());
    f->freeze_tree_state = freeze_tree_state;
    // 在线权威新片在接收目录项前就以冻结状态登记。
    f->prepare_new_fragment(replay);
    // 依据拷贝来的状态补取引用。
    f->init_fragment_pins();
  }
  
  // repartition dentries
  // 每次搬走首项，旧索引清空即完成重分布。
  while (!items.empty()) {
    auto p = items.begin();
    
    CDentry *dn = p->second;
    // 用更新后的分片树选目标，只截取此次新增的哈希位作为下标。
    frag_t subfrag = inode->pick_dirfrag(dn->get_name());
    int n = (subfrag.value() & (subfrag.mask() ^ frag.mask())) >> subfrag.mask_shift();
    dout(15) << " subfrag " << subfrag << " n=" << n << " for " << p->first << dendl;
    CDir *f = subfrags[n];
    // 保留目录项对象本身，迁移它的归属和记账。
    f->steal_dentry(dn);
  }

  // 即使目录项尚未出现，等待者也要按同一名称规则重新路由。
  for (const auto &p : dentry_waiters) {
    frag_t subfrag = inode->pick_dirfrag(p.first.name);
    int n = (subfrag.value() & (subfrag.mask() ^ frag.mask())) >> subfrag.mask_shift();
    CDir *f = subfrags[n];

    // 各目标分片只为首组等待者持有一次引用。
    if (f->waiting_on_dentry.empty())
      f->get(PIN_DNWAITER);
    // 保留完整的名称与快照键，防止不同视图相互唤醒。
    std::copy(p.second.begin(), p.second.end(),
	      std::back_inserter(f->waiting_on_dentry[p.first]));
  }

  // FIXME: handle dirty old rstat

  // fix up new frag fragstats
  // 逐个以搬入的内容重建统计基线，包括没有目录项的子分片。
  for (int i = 0; i < n; i++) {
    CDir *f = subfrags[i];
    auto _fnode = f->_get_fnode();
    // 子分片从原已应用版本继续分配版本号。
    _fnode->version = f->projected_version = get_version();
    _fnode->rstat.version = rstat_version;
    // 先假定重新累计的统计都已上报，再补回原有差额。
    _fnode->accounted_rstat = _fnode->rstat;
    _fnode->fragstat.version = dirstat_version;
    _fnode->accounted_fragstat = _fnode->fragstat;
    dout(10) << " rstat " << _fnode->rstat << " fragstat " << _fnode->fragstat
	     << " on " << *f << dendl;

    // 差额只落在首个子分片，避免下一次汇总时重复计算。
    if (i == 0) {
      // give any outstanding frag stat differential to first frag
      dout(10) << " giving rstatdiff " << rstatdiff << " fragstatdiff" << fragstatdiff
	       << " to " << *subfrags[0] << dendl;
      // 两种统计差额分别补到对应的已上报基线，保留后续汇总方向。
      _fnode->accounted_rstat.add(rstatdiff);
      _fnode->accounted_fragstat.add(fragstatdiff);
    }
  }

  // 所有键和等待者转移完成后再释放原分片状态。
  finish_old_fragment(waiters, replay);
}

// 将同一权威和冻结范围内的多个分片合为一个。
void CDir::merge(const std::vector<CDir*>& subs, MDSContext::vec& waiters, bool replay)
{
  dout(10) << "merge " << subs << dendl;

  // 至少需要一个来源来确定目标权威和冻结上下文。
  ceph_assert(subs.size() > 0);

  // 从首个来源取得显式委派和共享冻结对象，随后逐片核对。
  set_dir_auth(subs.front()->get_dir_auth());
  freeze_tree_state = subs.front()->freeze_tree_state;

  // 合并不能跨越独立的权威边界或冻结树。
  for (const auto& dir : subs) {
    ceph_assert(get_dir_auth() == dir->get_dir_auth());
    ceph_assert(freeze_tree_state == dir->freeze_tree_state);
  }

  // 先把目标登记到目录 inode，再接收来源分片的内容。
  prepare_new_fragment(replay);

  auto _fnode = _get_fnode();

  nest_info_t rstatdiff;
  frag_info_t fragstatdiff;
  bool touched_mtime, touched_chattr;
  // 直接统计与递归统计各自对照目录投影版本。
  version_t rstat_version = inode->get_projected_inode()->rstat.version;
  version_t dirstat_version = inode->get_projected_inode()->dirstat.version;

  map<string_snap_t, MDSContext::vec > dentry_waiters;

  // 依次搬空每个来源，保留跨分片的差额和等待队列。
  for (const auto& dir : subs) {
    dout(10) << " subfrag " << dir->get_frag() << " " << *dir << dendl;
    // 在线权威来源缺项时无法由目录项重建完整统计。
    ceph_assert(!dir->is_auth() || dir->is_complete() || replay);

    // 只有上报版本相符的来源才能贡献递归差额。
    if (dir->get_fnode()->accounted_rstat.version == rstat_version)
      rstatdiff.add_delta(dir->get_fnode()->accounted_rstat, dir->get_fnode()->rstat);
    // 直接统计也要排除过期基线。
    if (dir->get_fnode()->accounted_fragstat.version == dirstat_version)
      fragstatdiff.add_delta(dir->get_fnode()->accounted_fragstat, dir->get_fnode()->fragstat,
			     &touched_mtime, &touched_chattr);

    // 先转存该来源等待者，再逐键迁移并重算目标统计。
    dir->prepare_old_fragment(dentry_waiters, replay);

    // steal dentries
    // 搬移会删除来源键，每轮重新取首项直到该片为空。
    while (!dir->items.empty()) 
      steal_dentry(dir->items.begin()->second);
    
    // merge replica map
    // 同一副本在不同来源上的序号取最大值。
    for (const auto &p : dir->get_replicas()) {
      unsigned cur = get_replicas()[p.first];
      if (p.second > cur)
	get_replicas()[p.first] = p.second;
    }

    // merge version
    // 目标版本不低于任一来源已应用的版本。
    if (dir->get_version() > _fnode->version)
      _fnode->version = projected_version = dir->get_version();

    // merge state
    // 合并保留位后即可清理来源并从目录 inode 注销。
    state_set(dir->get_state() & MASK_STATE_FRAGMENT_KEPT);

    // 先解除等待和驻留引用，随后关闭来源在 inode 上的登记。
    dir->finish_old_fragment(waiters, replay);
    inode->close_dirfrag(dir->get_frag());
  }

  // 合并后的等待表只持有一个分片引用。
  if (!dentry_waiters.empty()) {
    get(PIN_DNWAITER);
    // 按原来的名称与快照键恢复全部回调，避免不同快照相互干扰。
    for (const auto &p : dentry_waiters) {
      std::copy(p.second.begin(), p.second.end(),
		std::back_inserter(waiting_on_dentry[p.first]));
    }
  }

  // 在线权威合并已遍历全部来源，可声明内容完整。
  if (is_auth() && !replay)
    mark_complete();

  // FIXME: merge dirty old rstat
  // 在重算的递归总量上加回各来源保留的记账差额。
  _fnode->rstat.version = rstat_version;
  _fnode->accounted_rstat = _fnode->rstat;
  _fnode->accounted_rstat.add(rstatdiff);

  // 直接统计按相同方式恢复，供后续增量汇总。
  _fnode->fragstat.version = dirstat_version;
  _fnode->accounted_fragstat = _fnode->fragstat;
  _fnode->accounted_fragstat.add(fragstatdiff);

  // 全部来源状态已汇齐，此时统一补取引用。
  init_fragment_pins();
}




// 将投影分片的直接统计基线对齐目录当前统计轮次。
void CDir::resync_accounted_fragstat()
{
  auto pf = _get_projected_fnode();
  const auto& pi = inode->get_projected_inode();

  // 版本不同时用现值重建已上报量，避免跨轮次做差。
  if (pf->accounted_fragstat.version != pi->dirstat.version) {
    pf->fragstat.version = pi->dirstat.version;
    dout(10) << __func__ << " " << pf->accounted_fragstat << " -> " << pf->fragstat << dendl;
    pf->accounted_fragstat = pf->fragstat;
  }
}

/*
 * resync rstat and accounted_rstat with inode
 */
// 将递归统计的已上报量同步到目录投影版本。
void CDir::resync_accounted_rstat()
{
  auto pf = _get_projected_fnode();
  const auto& pi = inode->get_projected_inode();
  
  // 版本一致时保留尚未向上传播的增量。
  if (pf->accounted_rstat.version != pi->rstat.version) {
    pf->rstat.version = pi->rstat.version;
    dout(10) << __func__ << " " << pf->accounted_rstat << " -> " << pf->rstat << dendl;
    pf->accounted_rstat = pf->rstat;
    // 旧轮次积累的快照区间差额也不再适用。
    dirty_old_rstat.clear();
  }
}

// 在同一变更中将可更新的子 inode 递归增量投影到本分片。
void CDir::assimilate_dirty_rstat_inodes(MutationRef& mut)
{
  dout(10) << __func__ << dendl;
  // 逐个检查挂在本分片的脏统计来源。
  for (elist<CInode*>::iterator p = dirty_rstat_inodes.begin_use_current();
       !p.end(); ++p) {
    CInode *in = *p;
    ceph_assert(in->is_auth());
    // 已冻结的目标留在脏链表中等待下一轮。
    if (in->is_frozen())
      continue;

    // 由变更持有权威引用，直到这批投影完成处理。
    mut->auth_pin(in);

    // 为子 inode 的记账更新预留独立版本。
    auto pi = in->project_inode(mut);
    pi.inode->version = in->pre_dirty();

    // 把子项与上次记账的差额传入分片投影。
    mdcache->project_rstat_inode_to_frag(mut, in, this, 0, 0, nullptr);
  }
  // 标记本轮有汇入阶段，供日志构造时配对收尾。
  state_set(STATE_ASSIMRSTAT);
  dout(10) << __func__ << " done" << dendl;
}

// 将已汇入的子 inode 连同投影父项写入元数据日志描述。
void CDir::assimilate_dirty_rstat_inodes_finish(EMetaBlob *blob)
{
  // 没有启动汇入时不能直接清空脏链表。
  if (!state_test(STATE_ASSIMRSTAT))
    return;
  // 先消费本轮汇入标志，重复收尾不会再写同一批记录。
  state_clear(STATE_ASSIMRSTAT);
  dout(10) << __func__ << dendl;
  elist<CInode*>::iterator p = dirty_rstat_inodes.begin_use_current();
  while (!p.end()) {
    CInode *in = *p;
    // 清脏会摘掉当前挂钩，因此预先移动迭代器。
    ++p;

    // 保留冻结项，不能把未汇入的统计记为完成。
    if (in->is_frozen())
      continue;

    // 采用投影父项，确保日志反映本次变更后的主链接。
    CDentry *dn = in->get_projected_parent_dn();

    // 从待汇入链摘除并将主项作为脏记录加入日志。
    in->clear_dirty_rstat();
    blob->add_primary_dentry(dn, in, true);
  }

  // 有遗留项时重新标记递归统计锁，安排后续汇总。
  if (!dirty_rstat_inodes.empty())
    mdcache->mds->locker->mark_updated_scatterlock(&inode->nestlock);
}




/****************************************
 * WAITING
 */

// 按名称和快照集中保存同一查找目标的多个回调。
void CDir::add_dentry_waiter(std::string_view dname, snapid_t snapid, MDSContext *c) 
{
  // 首次排队时固定分片，直到所有键的等待者都转出。
  if (waiting_on_dentry.empty())
    get(PIN_DNWAITER);
  waiting_on_dentry[string_snap_t(dname, snapid)].push_back(c);
  dout(10) << __func__ << " dentry " << dname
	   << " snap " << snapid
	   << " " << c << " on " << *this << dendl;
}

// 转出指定名称且快照落在闭区间内的回调，暂不执行。
void CDir::take_dentry_waiting(std::string_view dname, snapid_t first, snapid_t last,
			       MDSContext::vec& ls)
{
  // 空表没有持有等待引用，直接返回。
  if (waiting_on_dentry.empty())
    return;
  
  string_snap_t lb(dname, first);
  string_snap_t ub(dname, last);
  // 从区间下界起扫描，超过同名上界便停止。
  auto it = waiting_on_dentry.lower_bound(lb);
  while (it != waiting_on_dentry.end() &&
	 !(ub < it->first)) {
    dout(10) << __func__ << " " << dname
	     << " [" << first << "," << last << "] found waiter on snap "
	     << it->first.snapid
	     << " on " << *this << dendl;
    // 复制给调用者后移除原队列，使用删除返回的后继继续。
    std::copy(it->second.begin(), it->second.end(), std::back_inserter(ls));
    it = waiting_on_dentry.erase(it);
  }

  // 其他名称或快照仍在等待时不能释放分片。
  if (waiting_on_dentry.empty())
    put(PIN_DNWAITER);
}

// 将等待条件挂到实际负责发出通知的缓存对象。
void CDir::add_waiter(uint64_t tag, MDSContext *c) 
{
  // hierarchical?
  
  // at subtree root?
  // 等待权威归一的事件沿父链上移到子树根。
  if (tag & WAIT_ATSUBTREEROOT) {
    if (!is_subtree_root()) {
      // try parent
      dout(10) << "add_waiter " << std::hex << tag << std::dec << " " << c << " should be ATSUBTREEROOT, " << *this << " is not root, trying parent" << dendl;
      // 转交后立即返回，避免同一上下文重复登记。
      inode->parent->dir->add_waiter(tag, c);
      return;
    }
  }

  // 只有创建尚未完成时才会再收到创建通知。
  ceph_assert(!(tag & WAIT_CREATED) || state_test(STATE_CREATING));

  // 其余按位等待由缓存对象基类统一管理。
  MDSCacheObject::add_waiter(tag, c);
}



/* NOTE: this checks dentry waiters too */
// 按掩码收集待唤醒者，包括按键登记的独立等待表。
void CDir::take_waiting(uint64_t mask, MDSContext::vec& ls)
{
  // 请求全部目录项事件时不再按名称或快照筛选。
  if ((mask & WAIT_DENTRY) && !waiting_on_dentry.empty()) {
    // take all dentry waiters
    // 每个键的全部回调都加入输出，空槽也随表一起清理。
    for (const auto &p : waiting_on_dentry) {
      dout(10) << "take_waiting dentry " << p.first.name
	       << " snap " << p.first.snapid << " on " << *this << dendl;
      std::copy(p.second.begin(), p.second.end(), std::back_inserter(ls));
    }
    // 转移完毕后清空原表并释放其唯一引用。
    waiting_on_dentry.clear();
    put(PIN_DNWAITER);
  }
  
  // waiting
  // 同时收集基类登记的匹配事件。
  MDSCacheObject::take_waiting(mask, ls);
}


// 先摘出等待者，再依据结果决定立即完成还是重新调度。
void CDir::finish_waiting(uint64_t mask, int result) 
{
  dout(11) << __func__ << " mask " << hex << mask << dec << " result " << result << " on " << *this << dendl;

  MDSContext::vec finished;
  // 先将回调移出原队列，失败回调重入时不会再次取到自己。
  take_waiting(mask, finished);
  // 失败直接把负错误码交给各回调。
  if (result < 0)
    finish_contexts(g_ceph_context, finished, result);
  else
    // 成功时回调进入 MDS 等待队列，路径请求再由重试回调重新派发。
    mdcache->mds->queue_waiters(finished);
}



// dirty/clean

// 为变更生成可写的分片头投影，保留已发布的只读版本。
CDir::fnode_ptr CDir::project_fnode(const MutationRef& mut)
{
  // 尚未初始化的分片必须先取得有效版本。
  ceph_assert(get_version() != 0);

  // 同一变更再次访问复用队尾，避免一次变更对应多个出队动作。
  if (mut && mut->is_projected(this))
    return std::const_pointer_cast<fnode_t>(projected_fnode.back());

  // 从最近投影复制，保留前面尚未应用的修改。
  auto pf = allocate_fnode(*get_projected_fnode());

  // 有待保存的巡检时间和版本时一并纳入新头。
  if (scrub_infop && scrub_infop->last_scrub_dirty) {
    pf->localized_scrub_stamp = scrub_infop->last_local.time;
    pf->localized_scrub_version = scrub_infop->last_local.version;
    pf->recursive_scrub_stamp = scrub_infop->last_recursive.time;
    pf->recursive_scrub_version = scrub_infop->last_recursive.version;
    // 副本已承接这些字段，可以尝试释放闲置的巡检状态。
    scrub_infop->last_scrub_dirty = false;
    scrub_maybe_delete_info();
  }

  // 队尾承接新修改，变更对象记录稍后需要应用的分片。
  projected_fnode.emplace_back(pf);
  if (mut)
    // 记录本次变更涉及的分片，后续调用据此识别已有投影。
    mut->add_projected_node(this);
  dout(10) << __func__ <<  " " << pf.get() << dendl;
  return pf;
}

// 按投影顺序发布最早一份分片头并纳入日志段的写回范围。
void CDir::pop_and_dirty_projected_fnode(LogSegmentRef const& ls, const MutationRef& mut)
{
  ceph_assert(!projected_fnode.empty());
  // 从队首取出本次要应用的版本，后续投影继续留队。
  auto pf = std::move(projected_fnode.front());
  dout(15) << __func__ << " " << pf.get() << " v" << pf->version << dendl;

  projected_fnode.pop_front();
  // 已应用的分片从本次变更的待处理集合移除。
  if (mut)
    mut->remove_projected_node(this);

  // 替换可见头后标脏，后端提交仍是独立阶段。
  reset_fnode(std::move(pf));
  _mark_dirty(ls);
}

// 预留严格大于调用者下限和已有投影版本的序号。
version_t CDir::pre_dirty(version_t min)
{
  // 先追平外部下限再递增，避免重复分配该下限本身。
  if (min > projected_version)
    projected_version = min;
  ++projected_version;
  dout(10) << __func__ << " " << projected_version << dendl;
  return projected_version;
}

// 核对权威身份和投影顺序后登记分片脏状态。
void CDir::mark_dirty(LogSegmentRef const& ls, version_t pv)
{
  ceph_assert(is_auth());

  // 零值表示无需为本次标脏校验指定投影版本。
  if (pv) {
    // 日志完成次序可能交错，已应用到同版或更高版本就跳过旧通知。
    if (unlikely(get_version() >= pv)) {
      // When multiple mutations project the same directory and
      // their journal commits complete out of order, a later
      // projection may already have advanced get_version() past
      // the pv of an earlier one.  This is harmless: the dir is
      // already dirty at a newer version, and the dentry/inode
      // versions are already set by their own mark_dirty before
      // reaching here.  Skip the stale version mark.
      dout(10) << __func__ << " version already advanced, "
               << "get_version()=" << get_version() << " pv=" << pv
               << " " << *this << dendl;
      return;
    }
    // 未应用的版本不能超过已预留序号和最早待生效的投影。
    ceph_assert(pv <= projected_version);
    ceph_assert(!projected_fnode.empty() &&
	        pv <= projected_fnode.front()->version);
  }

  // 通过版本检查才把分片纳入本次日志段的写回范围。
  _mark_dirty(ls);
}

// 将脏分片挂入负责后续提交的日志段。
void CDir::_mark_dirty(LogSegmentRef const& ls)
{
  // 首次变脏时取得驻留引用并要求提供日志段。
  if (!state_test(STATE_DIRTY)) {
    dout(10) << __func__ << " (was clean) " << *this << " version " << get_version() << dendl;
    _set_dirty_flag();
    ceph_assert(ls);
  } else {
    dout(10) << __func__ << " (already dirty) " << *this << " version " << get_version() << dendl;
  }
  // 再次修改可把脏挂钩移到新的日志段。
  if (ls) {
    ls->dirty_dirfrags.push_back(&item_dirty);

    // if i've never committed, i need to be before _any_ mention of me is trimmed from the journal.
    // 从未提交过的分片还要保留首次创建的日志段归属。
    if (committed_version == 0 && !item_new.is_on_list())
      ls->new_dirfrags.push_back(&item_new);
  }
}

// 创建记录已记入日志段，解除等待创建的请求。
void CDir::mark_new(LogSegmentRef const& ls)
{
  // 先登记新建挂钩，恢复的调用者才能正确识别首次提交。
  ls->new_dirfrags.push_back(&item_new);
  // 清除创建中标志不代表分片对象已经写入后端。
  state_clear(STATE_CREATING);

  MDSContext::vec waiters;
  // 先取出所有创建等待者，再交给 MDS 调度。
  take_waiting(CDir::WAIT_CREATED, waiters);
  mdcache->mds->queue_waiters(waiters);
}

// 安装可信的初始分片头并建立统一的版本基线。
void CDir::set_fresh_fnode(fnode_const_ptr&& ptr) {
  // 目录 inode 必须权威，且不能覆盖排队投影或在途提交。
  ceph_assert(inode->is_auth());
  ceph_assert(!is_projected());
  ceph_assert(!state_test(STATE_COMMITTING));
  reset_fnode(std::move(ptr));
  // 同时初始化预留、提交中和已提交版本。
  projected_version = committing_version = committed_version = get_version();

  // 重加入期间补全占位分片后通知缓存继续恢复。
  if (state_test(STATE_REJOINUNDEF)) {
    ceph_assert(mdcache->mds->is_rejoin());
    state_clear(STATE_REJOINUNDEF);
    // 将原先未定义的分片交回重加入流程继续处理。
    mdcache->opened_undef_dirfrag(this);
  }
}

// 清除日志段对分片的写回跟踪并放弃脏引用。
void CDir::mark_clean()
{
  dout(10) << __func__ << " " << *this << " version " << get_version() << dendl;
  // 只在仍为脏时摘除两个挂钩，避免重复释放。
  if (state_test(STATE_DIRTY)) {
    item_dirty.remove_myself();
    item_new.remove_myself();

    state_clear(STATE_DIRTY);
    put(PIN_DIRTY);
  }
}

// caller should hold auth pin of this
// 为读取时发现的待修正内容安排后续写回。
void CDir::log_mark_dirty()
{
  // 已脏或有更高预留版本时复用已有修改路径。
  if (is_dirty() || projected_version > get_version())
    return; // noop if it is already dirty or will be dirty

  // 复制现有头并分配新版本，避免改动日志共享的对象。
  auto _fnode = allocate_fnode(*get_fnode());
  _fnode->version = pre_dirty();
  reset_fnode(std::move(_fnode));
  // 由当前日志段跟踪这次额外写回。
  mark_dirty(mdcache->mds->mdlog->get_current_segment());
}

// 完整缓存可直接判断缺失，同时丢弃淘汰时维护的名称过滤器。
void CDir::mark_complete() {
  state_set(STATE_COMPLETE);
  bloom.reset();
}

// 分片首次被引用时连带固定所属目录 inode。
void CDir::first_get()
{
  inode->get(CInode::PIN_DIRFRAG);
}

// 最后一个分片引用消失时解除对目录 inode 的固定。
void CDir::last_put()
{
  inode->put(CInode::PIN_DIRFRAG);
}



/******************************************************************************
 * FETCH and COMMIT
 */

// -----------------------
// FETCH
// 为不完整的权威分片选择读取粒度，路径遍历提交重试回调后暂停，待重新派发时复查。
void CDir::fetch(std::string_view dname, snapid_t last,
		 MDSContext *c, bool ignore_authpinnability)
{
  if (dname.empty())
    dout(10) << "fetch on " << *this << dendl;
  else
    dout(10) << "fetch key(" << dname << ", '" << last << "')" << dendl;
  
  // 副本缺项由上层发现或转发，完整分片无需再读。
  ceph_assert(is_auth());
  ceph_assert(!is_complete());

  // 未明确绕过检查时，冻结限制会阻止新读取进入。
  if (!ignore_authpinnability && !can_auth_pin()) {
    if (c) {
      dout(7) << "fetch waiting for authpinnable" << dendl;
      // 路径遍历传入重试回调时先等解冻，恢复后重新查缓存，不在这里发送读取。
      add_waiter(WAIT_UNFREEZE, c);
    } else
      dout(7) << "fetch not authpinnable and no context" << dendl;
    return;
  }

  // unlinked directory inode shouldn't have any entry
  // 已移入 stray 且没有快照域的目录可直接按空目录完成。
  if (CDir *pdir = get_parent_dir();
      pdir && pdir->inode->is_stray() && !inode->snaprealm) {
    dout(7) << "fetch dirfrag for unlinked directory, mark complete" << dendl;
    // 尚无头时建立版本一，避免后续仍把它视作未加载。
    if (get_version() == 0) {
      auto _fnode = allocate_fnode();
      _fnode->version = 1;
      set_fresh_fnode(std::move(_fnode));
    }
    // 先发布完整状态，再排队恢复调用者。
    mark_complete();

    // 没有调用方等待时只更新分片状态，不额外创建回调。
    if (c)
      mdcache->mds->queue_waiter(c);
    return;
  }

  // FIXME: to fetch a snap dentry, we need to get omap key in range
  //       [(name, last), (name, CEPH_NOSNAP))
  // 只有具名的当前视图能精确构造单键，历史查询需查覆盖区间。
  if (!dname.empty() && last == CEPH_NOSNAP) {
    dentry_key_t key(last, dname, inode->hash_dentry_name(dname));
    bool prefetch = g_conf().get_val<bool>("mds_dir_prefetch");

    // A dirfrag that was closed after trimming comes back without its
    // fnode; estimate its size from the directory's then.
    // 有头时取分片规模，否则按哈希位数折算整个目录的项数。
    int64_t nr_dentries = get_version() > 0 ? get_frag_size() :
      inode->get_projected_inode()->dirstat.size() >> get_frag().bits();
    // 预取空间不足时退回单键读取，负估值按零项检查。
    if (prefetch &&
        !mdcache->cache_has_room_for(std::max<int64_t>(nr_dentries, 0))) {
      // With the cache full, trimming would drop the other entries of the
      // dirfrag again before most of them are used, and each lookup that
      // misses would load the whole dirfrag once more.
      dout(10) << "fetch no room in cache for " << nr_dentries
               << " entries, fetching the key only" << dendl;
      // 该分支直接返回，跳过下方关闭前台预取时的后台触发判断。
      fetch_keys({key}, c);
      return;
    }

    // 关闭前台预取时先把请求交给按键路径。
    if (!prefetch) {
      // prefetch disabled: only fetch the requested key
      // 让按键等待表接管回调，后续是否预取整片与本次按键请求分开判断。
      fetch_keys({key}, c);

      // backend mode: launch background full fetch only after
      // mds_dir_prefetch_backend_hit_threshold accesses.
      // avoids wasted omap reads for directories hit only once.
      // (throttled by mds_dir_prefetch_backend_max)
      // saturated increment: avoid uint8_t wrap-around on hot dirfrags
      // 累计触发按键路径的次数，达到配置门槛后不再递增。
      auto threshold = g_conf().get_val<uint64_t>("mds_dir_prefetch_backend_hit_threshold");
      // 计数器只有八位，配置门槛超过其表示范围时无法靠该计数达到门槛。
      if (backend_hit_count < threshold) {
        ++backend_hit_count;
      }
      // 后台全读还要求本片无全读在途且全局并发未达上限。
      if (g_conf().get_val<bool>("mds_dir_prefetch_backend") &&
	  !state_test(CDir::STATE_FETCHING) &&
	  backend_hit_count >= threshold &&
	  mdcache->num_backend_fetching < g_conf().get_val<uint64_t>("mds_dir_prefetch_backend_max")) {
	// 先固定权威并登记后台额度，再发起不另传完成回调的全读。
	auth_pin(this);
	state_set(CDir::STATE_FETCHING);
	state_set(CDir::STATE_BACKEND_FETCH);
	++mdcache->num_backend_fetching;
	// 后台全读不另带回调，若先返回也会摘走按键等待者。
	_omap_fetch(nullptr, nullptr);

	if (mdcache->mds->logger)
	  mdcache->mds->logger->inc(l_mds_dir_fetch_background);
	// 将后台读取计入负载采样。
	mdcache->mds->balancer->hit_dir(this, META_POP_FETCH);
      }
      return;
    }
    // prefetch enabled, backend has no effect — fall through to full fetch
  }

  // 空名称、历史快照和允许整片预取的请求都等全读，已有后台全读也能接纳它们。
  if (c)
    add_waiter(WAIT_COMPLETE, c);
  
  // already fetching?
  // 同一分片已有全读负责唤醒等待者，无需重复发起。
  if (state_test(CDir::STATE_FETCHING)) {
    dout(7) << "already fetching; waiting" << dendl;
    return;
  }

  // 权威引用跨越所有分页，最终由读取收尾路径释放。
  auth_pin(this);
  state_set(CDir::STATE_FETCHING);

  // 空键集指针表示全读，回调已由完整事件队列持有。
  _omap_fetch(nullptr, nullptr);

  // 只有实际发起全量读取时才在这里记录一次访问。
  mdcache->mds->balancer->hit_dir(this, META_POP_FETCH);
}

// 按当前视图的键合并重复读取，并为一批键只登记一次回调。
void CDir::fetch_keys(const std::vector<dentry_key_t>& keys, MDSContext *c)
{
  dout(10) << __func__ << " " << keys.size() << " keys on " << *this << dendl;
  ceph_assert(is_auth());
  ceph_assert(!is_complete());

  // 无快照域的 stray 子目录交回全读入口走空目录捷径。
  if (CDir *pdir = get_parent_dir();
      pdir && pdir->inode->is_stray() && !inode->snaprealm) {
    // 复用空目录处理并跳过再次检查冻结许可。
    fetch(c, true);
    return;
  }

  MDSContext::vec_alloc<mempool::mds_co::pool_allocator> *fallback_waiting = nullptr;
  std::set<std::string> str_keys;
  // 遍历请求键，以等待表是否已有该键判断能否复用在途读取。
  for (auto& key : keys) {
    ceph_assert(key.snapid == CEPH_NOSNAP);
    // 即使本次没有回调，首个在途键也要固定分片。
    if (waiting_on_dentry.empty())
      get(PIN_DNWAITER);
    // 尝试创建名称和快照对应的等待槽。
    auto em = waiting_on_dentry.emplace(std::piecewise_construct,
					std::forward_as_tuple(key.name, key.snapid),
					std::forward_as_tuple());
    // 重复键不再发送，只记住首个可接纳回调的旧队列。
    if (!em.second) {
      if (!fallback_waiting)
	fallback_waiting = &em.first->second;
      continue;
    }

    // 只把回调挂到首个新键，已有在途键可能在它之后才返回。
    if (c) {
      em.first->second.push_back(c);
      c = nullptr;
    }

    string str;
    // 仅把新键编码为后端使用的字符串。
    key.encode(str);
    str_keys.emplace(std::move(str));
  }

  // 没有新增键时优先把回调并入已有请求。
  if (str_keys.empty()) {
    if (c && fallback_waiting) {
      // 全是重复键时只等首个旧槽，任一覆盖该槽的读取都能唤醒回调。
      fallback_waiting->push_back(c);
      c = nullptr;
    }

    // 头版本已知就无需再读，零版本仍可能需要只取对象头。
    if (get_version() > 0) {
      dout(7) << "fetch keys, all are already being fetched" << dendl;
      ceph_assert(!c);
      return;
    }
  }

  // 前台全读能覆盖按键等待，后台预取则允许前台按键并行。
  if (state_test(CDir::STATE_FETCHING) && !state_test(CDir::STATE_BACKEND_FETCH)) {
    dout(7) << "fetch keys, waiting for full fetch" << dendl;
    // 尚未分配到具体键的回调改等完整事件。
    if (c)
      add_waiter(WAIT_COMPLETE, c);
    return;
  }

  // 独立持有权威引用，后台全读先取走等待者也不能提前释放本次读取的引用。
  auth_pin(this);
  // 空键集仍会取头，不枚举目录项，未入等待表的回调随 I/O 上下文移交。
  _omap_fetch(&str_keys, c);

  if (mdcache->mds->logger)
    mdcache->mds->logger->inc(l_mds_dir_fetch_keys);
  // 走到实际提交分支才计入本次按键读取热度。
  mdcache->mds->balancer->hit_dir(this, META_POP_FETCH);
}

// 续页上下文持有先前的头和累计键值，直到末页或整轮重读。
class C_IO_Dir_OMAP_FetchedMore : public CDirIOContext {
  // 只有全读会续页，入口要求 fin 为空，实际请求仍在分片等待表中。
  MDSContext *fin;
public:
  // 首次读取时记录的提交版本贯穿所有页。
  const version_t omap_version;
  // 保留首页读取的分片头。
  bufferlist hdrbl;
  // 后端指示本页之后是否仍有键。
  bool more = false;
  // 累积先前页的有序结果。
  map<string, bufferlist> omap;      ///< carry-over from before
  // 单独接收本页，合并后再找下一个起点。
  map<string, bufferlist> omap_more; ///< new batch
  // 接收续页子操作结果，末页传给分片的是整体结果 r。
  int ret;
  // 续页沿用原版本标记和最终回调。
  C_IO_Dir_OMAP_FetchedMore(CDir *d, version_t v, MDSContext *f) :
    CDirIOContext(d), fin(f), omap_version(v), ret(0) { }
  // 判断分页期间是否发生了使累计结果过时的提交。
  void finish(int r) {
    // 已提交版本超过起始标记时丢弃旧页，从头重读。
    if (omap_version < dir->get_committed_version()) {
      omap.clear();
      // 沿用本轮全读的权威引用和等待表，重新取头并记录新的提交中版本。
      dir->_omap_fetch(nullptr, fin);
      return;
    }

    // merge results
    // 尚无累计键值时直接接管本页，否则把新键并入已有结果。
    if (omap.empty()) {
      omap.swap(omap_more);
    } else {
      omap.insert(omap_more.begin(), omap_more.end());
    }
    // 还有数据就把累计结果和回调继续移交。
    if (more) {
      dir->_omap_fetch_more(omap_version, hdrbl, omap, fin);
    } else {
      // 到达末页才把累计键值交给分片，统一处理全片和按键等待者。
      dir->_omap_fetched(hdrbl, omap, true, {}, r);
      // 当前全读入口不会传入独立回调。
      if (fin)
	fin->complete(r);
    }
  }
  void print(ostream& out) const override {
    out << "dirfrag_fetch_more(" << dir->dirfrag() << ")";
  }
};

// 首页上下文同时承接按键读取和全量枚举结果。
class C_IO_Dir_OMAP_Fetched : public CDirIOContext {
  // 保存未由等待队列接管的完成回调。
  MDSContext *fin;
public:
  // 发起时的提交中版本用于发现跨页更新。
  const version_t omap_version;
  // 按键模式会清除此标志，禁止据此声明分片完整。
  bool complete = true;
  // 保留请求键以识别后端未返回的名称。
  std::set<string> keys;
  // 分片头与目录项分别接收。
  bufferlist hdrbl;
  // 只有分页枚举会要求继续读取。
  bool more = false;
  // 保存首批返回的键值。
  map<string, bufferlist> omap;
  // 可选的父路径扩展属性用于校验目录回溯信息。
  bufferlist btbl;
  // 依次接收头、键值和回溯属性子操作的结果。
  int ret1, ret2, ret3;

  // 创建时截取版本，避免完成时误用更新后的基线。
  C_IO_Dir_OMAP_Fetched(CDir *d, MDSContext *f) :
    CDirIOContext(d), fin(f),
    omap_version(d->get_committing_version()),
    ret1(0), ret2(0), ret3(0) { }
  // 汇总首页错误并决定移交续页还是装载缓存。
  void finish(int r) override {
    // check the correctness of backtrace
    // 仅在整体请求成功且实际读取了父属性时核验回溯。
    if (r >= 0 && ret3 != -ECANCELED)
      dir->inode->verify_diri_backtrace(btbl, ret3);
    // 优先保留整体错误，其次取头错误，再取键值错误。
    if (r >= 0) r = ret1;
    if (r >= 0) r = ret2;

    // 需要续页时先检查首页是否已经被更新提交越过。
    if (more) {
      if (omap_version < dir->get_committed_version()) {
	// 重新读取对象头和首批键，不沿用已经过时的游标。
	dir->_omap_fetch(nullptr, fin);
      } else {
	// 版本仍可用就沿用首页的头和键值继续枚举。
	dir->_omap_fetch_more(omap_version, hdrbl, omap, fin);
      }
      return;
    }

    // 单页结果按原读取模式处理，之后再执行附加回调。
    dir->_omap_fetched(hdrbl, omap, complete, keys, r);
    if (fin)
      // 单独取头的回调收到读取结果，头解码失败时这里的 r 仍可能为零。
      fin->complete(r);
  }
  void print(ostream& out) const override {
    out << "dirfrag_fetch(" << dir->dirfrag() << ")";
  }
};

// 在元数据池对同一目录对象组合读取分片头和目录项。
void CDir::_omap_fetch(std::set<string> *keys, MDSContext *c)
{
  // 让上下文持有异步输出缓冲区，跨越本次调用。
  C_IO_Dir_OMAP_Fetched *fin = new C_IO_Dir_OMAP_Fetched(this, c);
  object_t oid = get_ondisk_object();
  object_locator_t oloc(mdcache->mds->mdsmap->get_metadata_pool());
  ObjectOperation rd;
  // 两种读取都请求对象头，供尚无版本的分片初始化。
  rd.omap_get_header(&fin->hdrbl, &fin->ret1);
  // 有键集指针时移交请求集合，空集合也不会转为全量枚举。
  if (keys) {
    fin->complete = false;
    fin->keys.swap(*keys);
    // 只请求给定键，保留下来的原始请求集合还要用于判定缺项。
    rd.omap_get_vals_by_keys(fin->keys, &fin->omap, &fin->ret2);
  } else {
    // 全读的请求方已排在等待表中，每页受配置键数限制。
    ceph_assert(!c);
    rd.omap_get_vals("", "", g_conf()->mds_dir_keys_per_op,
		     &fin->omap, &fin->more, &fin->ret2);
  }
  // check the correctness of backtrace
  // 仅对编号为默认值的分片按配置附读父属性。
  if (g_conf()->mds_verify_backtrace > 0 && frag == frag_t()) {
    rd.getxattr("parent", &fin->btbl, &fin->ret3);
    // 允许附加属性读取失败，主读取仍可独立完成。
    rd.set_last_op_flags(CEPH_OSD_OP_FLAG_FAILOK);
  } else {
    // 用取消码区分未请求属性与属性读取失败。
    fin->ret3 = -ECANCELED;
  }

  // 从当前对象读取，完成经 Finisher 转交持锁的 MDS 回调。
  mdcache->mds->objecter->read(oid, oloc, rd, CEPH_NOSNAP, NULL, 0,
			     new C_OnFinisher(fin, mdcache->mds->finisher));
}

// 从上一批最后一个键之后继续枚举同一对象。
void CDir::_omap_fetch_more(version_t omap_version, bufferlist& hdrbl,
			    map<string, bufferlist>& omap, MDSContext *c)
{
  // we have more omap keys to fetch!
  object_t oid = get_ondisk_object();
  // 沿用元数据池和分片对象标识，不在分页间切换目标。
  object_locator_t oloc(mdcache->mds->mdsmap->get_metadata_pool());
  // 把起始版本、头和累计键值移入新回调，旧上下文可以释放。
  auto fin = new C_IO_Dir_OMAP_FetchedMore(this, omap_version, c);
  fin->hdrbl = std::move(hdrbl);
  fin->omap.swap(omap);
  ObjectOperation rd;
  // 有序表最大键作为排他游标，无需重复获取对象头。
  rd.omap_get_vals(fin->omap.rbegin()->first,
		   "", /* filter prefix */
		   g_conf()->mds_dir_keys_per_op,
		   &fin->omap_more,
		   &fin->more,
		   &fin->ret);
  // 续页同样经 Finisher 进入分片完成路径。
  mdcache->mds->objecter->read(oid, oloc, rd, CEPH_NOSNAP, NULL, 0,
			     new C_OnFinisher(fin, mdcache->mds->finisher));
}

// 解码一个后端键值，优先保留缓存中已存在的更新或恢复占位。
CDentry *CDir::_load_dentry(
    std::string_view key,
    std::string_view dname,
    const snapid_t last,
    bufferlist &bl,
    const int pos,
    const std::set<snapid_t> *snaps,
    double rand_threshold,
    bool *force_dirty)
{
  auto q = bl.cbegin();

  snapid_t first;
  // 键保存区间末端，值的首字段补齐起点。
  decode(first, q);

  // marker
  char type;
  // 类型字节同时区分主链接、远程链接和编码代际。
  decode(type, q);

  dout(20) << "_fetched pos " << pos << " marker '" << type << "' dname '" << dname
           << " [" << first << "," << last << "]"
           << dendl;

  bool stale = false;
  // 只有拿到有效快照集合时才能判定历史版本是否失效。
  if (snaps && last != CEPH_NOSNAP) {
    set<snapid_t>::const_iterator p = snaps->lower_bound(first);
    // 第一个不早于起点的快照已越过末端，整个区间都可淘汰。
    if (p == snaps->end() || *p > last) {
      dout(10) << " skipping stale dentry on [" << first << "," << last << "]" << dendl;
      stale = true;
    }
  }

  /*
   * look for existing dentry for _last_ snap, because unlink +
   * create may leave a "hole" (epochs during which the dentry
   * doesn't exist) but for which no explicit negative dentry is in
   * the cache.
   */
  CDentry *dn;
  // 过期项只匹配原键，避免把覆盖该时刻的其他版本当作待删项。
  if (stale)
    dn = lookup_exact_snap(dname, last);
  else
    // 普通项按末端查可见版本，允许同名项在删除重建间存在空档。
    dn = lookup(dname, last);

  // 大小写两种标签都表示远程链接。
  if (type == 'L' || type == 'l') {
    // hard link
    inodeno_t ino;
    unsigned char d_type;
    mempool::mds_co::string alternate_name;

    // 还原远端编号、目录项类型及格式支持的备用名称。
    CDentry::decode_remote(type, ino, d_type, alternate_name, q);

    // 过期远程键没有缓存对应项时登记待删，已有项交给缓存路径处理。
    if (stale) {
      if (!dn) {
        stale_items.insert(mempool::mds_co::string(key));
        // 即使没有其他修改也要安排一次写回以清除旧键。
        *force_dirty = true;
      }
      return dn;
    }

    // 已有缓存项时不能用后端旧值覆盖当前链接。
    if (dn) {
      CDentry::linkage_t *dnl = dn->get_linkage();
      dout(12) << "_fetched had " << (dnl->is_null() ? "NEG" : "") << " dentry " << *dn << dendl;
      // 首次读回且远端编号、类型和备用名全相符时，可撤销回放产生的脏标记。
      if (committed_version == 0 &&
	  dnl->is_remote() &&
	  dn->is_dirty() &&
	  ino == dnl->get_remote_ino() &&
	  d_type == dnl->get_remote_d_type() &&
          alternate_name == dn->get_alternate_name()) {
	// see comment below
	dout(10) << "_fetched  had underwater dentry " << *dn << ", marking clean" << dendl;
	// 仅撤销已经由后端相同远程记录覆盖的脏状态。
	dn->mark_clean();
      }
    } else {
      // (remote) link
      // 缺项时先建立只含远端标识的链接。
      dn = add_remote_dentry(dname, ino, d_type, std::move(alternate_name), first, last);

      // link to inode?
      // 尝试复用本地已加载的目标，不为此额外发起读取。
      CInode *in = mdcache->get_inode(ino);   // we may or may not have it.
      // 正在清除的目标不能重新挂接远程引用。
      if (in && in->state_test(CInode::STATE_PURGING)) {
        // Nothing may take a new reference on a purging inode. Leave the
        // dentry unlinked, as if we did not have the inode in cache.
        dout(10) << "_fetched  got remote link " << ino << " to purging " << *in
                 << ", not linking" << dendl;
      } else if (in) {
        // 目标可用时补建双向关联。
        dn->link_remote(dn->get_linkage(), in);
        dout(12) << "_fetched  got remote link " << ino << " which we have " << *in << dendl;
      } else {
        dout(12) << "_fetched  got remote link " << ino << " (don't have it)" << dendl;
      }
    }
  // 主链接的值内嵌 inode 数据，需要按标签选择解码布局。
  } else if (type == 'I' || type == 'i') {
    InodeStore inode_data;
    mempool::mds_co::string alternate_name;
    // inode
    // Load inode data before looking up or constructing CInode
    // 小写格式带版本封装，第二版才包含备用名称。
    if (type == 'i') {
      DECODE_START(2, q);
      if (struct_v >= 2) {
        decode(alternate_name, q);
      }
      inode_data.decode(q);
      DECODE_FINISH(q);
    } else {
      // 旧格式直接读取裸 inode 数据。
      inode_data.decode_bare(q);
    }

    // 对无存活快照覆盖的主项只安排删除，不实例化目标。
    if (stale) {
      if (!dn) {
        stale_items.insert(mempool::mds_co::string(key));
        *force_dirty = true;
      }
      return dn;
    }

    bool undef_inode = false;
    // 已存在的主项可能是重加入时尚待补全的占位。
    if (dn) {
      CDentry::linkage_t *dnl = dn->get_linkage();
      dout(12) << "_fetched had " << (dnl->is_null() ? "NEG" : "") << " dentry " << *dn << dendl;

      // 已缓存的空项或远程项不能按主链接目标解引用。
      if (dnl->is_primary()) {
	CInode *in = dnl->get_inode();
	// 未定义的 inode 必须继续装载，不能按普通缓存命中返回。
	if (in->state_test(CInode::STATE_REJOINUNDEF)) {
	  undef_inode = true;
	// 首次读回时核对 inode 号和版本，识别故障前已经写回的日志项。
	} else if (committed_version == 0 &&
		   dn->is_dirty() &&
		   inode_data.inode->ino == in->ino() &&
		   inode_data.inode->version == in->get_version()) {
	  /* clean underwater item?
	   * Underwater item is something that is dirty in our cache from
	   * journal replay, but was previously flushed to disk before the
	   * mds failed.
	   *
	   * We only do this is committed_version == 0. that implies either
	   * - this is a fetch after from a clean/empty CDir is created
	   *   (and has no effect, since the dn won't exist); or
	   * - this is a fetch after _recovery_, which is what we're worried
	   *   about.  Items that are marked dirty from the journal should be
	   *   marked clean if they appear on disk.
	   */
	  dout(10) << "_fetched  had underwater dentry " << *dn << ", marking clean" << dendl;
	  // 后端已包含该版本，目录项和目标 inode 都可撤销脏标记。
	  dn->mark_clean();
	  dout(10) << "_fetched  had underwater inode " << *dnl->get_inode() << ", marking clean" << dendl;
	  in->mark_clean();
	}
      }
    }

    // 仅在缺项或需要补全占位时安装后端 inode 内容。
    if (!dn || undef_inode) {
      // add inode
      // 按编号和快照末端检查是否已有同一版本的 inode。
      CInode *in = mdcache->get_inode(inode_data.inode->ino, last);
      if (!in || undef_inode) {
        // 找到重加入占位就复用并校正起点，否则分配新的权威对象。
        if (undef_inode && in)
          in->first = first;
        else
          in = new CInode(mdcache, true, first, last);
        
        // 将解码出的主体和扩展属性转入缓存对象。
        in->reset_inode(std::move(inode_data.inode));
        in->reset_xattrs(std::move(inode_data.xattrs));
        // symlink?
        // 只有符号链接需要恢复目标路径。
        if (in->is_symlink()) 
          in->symlink = inode_data.symlink;
        
        // 恢复目录分片树和历史版本后再校正可见区间。
        in->dirfragtree.swap(inode_data.dirfragtree);
        in->reset_old_inodes(std::move(inode_data.old_inodes));
        // 若有历史版本，先检查其末端是否侵入当前区间。
        if (in->is_any_old_inodes()) {
	  // 当前版本起点不能与最后一个历史版本的末端重叠。
	  snapid_t min_first = in->get_old_inodes()->rbegin()->first + 1;
	  if (min_first > in->first)
	    in->first = min_first;
	}

        // 恢复最早快照及快照域，决定能否沿用父域的有效集合。
        in->oldest_snap = inode_data.oldest_snap;
        in->decode_snap_blob(inode_data.snap_blob);
        // 没有独立域时按传入集合清除失效的历史数据。
        if (snaps && !in->snaprealm)
          in->purge_stale_snap_data(*snaps);

        // 重加入占位已有关联，普通新对象才需要登记并建立主链接。
        if (!undef_inode) {
          mdcache->add_inode(in); // add
	  // 标记该编号已被占用，再把 inode 接到目录项索引。
	  mdcache->insert_taken_inos(in->ino());
          dn = add_primary_dentry(dname, in, std::move(alternate_name), first, last); // link
        }
        // 从 stray 目录加载时恢复待清理身份。
        if (inode->is_stray()) {
          // A stray that was trimmed from the cache and is loaded again.
          // Mark it as scan_stray_dir() marks what it finds when the rank
          // starts, or nothing evaluates it when its last reference is
          // dropped.
          dn->state_set(CDentry::STATE_STRAY);
          // 链接数为零的目标还需标成孤儿。
          if (in->get_inode()->nlink == 0)
            in->state_set(CInode::STATE_ORPHAN);
        }
        dout(12) << "_fetched  got " << *dn << " " << *in << dendl;

        // 递归统计未对齐时重新挂入待汇入列表。
        if (in->get_inode()->is_dirty_rstat())
          in->mark_dirty_rstat();

        // 按目录提供的阈值评估临时随机放置策略。
        in->maybe_ephemeral_rand(rand_threshold);
        //in->hack_accessed = false;
        //in->hack_load_stamp = ceph_clock_now();
        //num_new_inodes_loaded++;
      // 只有显式容忍无效元数据时才尝试复用重复的 inode。
      } else if (g_conf().get_val<bool>("mds_hack_allow_loading_invalid_metadata")) {
	dout(20) << "hack: adding duplicate dentry for " << *in << dendl;
	dn = add_primary_dentry(dname, in, std::move(alternate_name), first, last);
      } else {
        dout(0) << "_fetched  badness: got (but i already had) " << *in
                << " mode " << in->get_inode()->mode
                << " mtime " << in->get_inode()->mtime << dendl;
        string dirpath, inopath;
        this->inode->make_path_string(dirpath);
        in->make_path_string(inopath);
        mdcache->mds->clog->error() << "loaded dup inode " << inode_data.inode->ino
          << " [" << first << "," << last << "] v" << inode_data.inode->version
          << " at " << dirpath << "/" << dname
          << ", but inode " << in->vino() << " v" << in->get_version()
	  << " already exists at " << inopath;
        // 默认记录重复主链接冲突后返回，不再创建同号对象。
        return dn;
      }
    }
  } else {
    CachedStackStringStream css;
    *css << "Invalid tag char '" << type << "' pos " << pos;
    // 无法识别的标签交给外层按单个损坏目录项处置。
    throw buffer::malformed_input(css->str());
  }

  return dn;
}

// 汇总读取结果，先校验头，再装载目录项并恢复被阻塞的请求。
void CDir::_omap_fetched(bufferlist& hdrbl, map<string, bufferlist>& omap,
			 bool complete, const std::set<string>& keys, int r)
{
  LogChannelRef clog = mdcache->mds->clog;
  dout(10) << "_fetched header " << hdrbl.length() << " bytes "
	   << omap.size() << " keys for " << *this << dendl;

  // 此处只接受成功、对象不存在或没有数据，且分片仍须权威并未冻结。
  ceph_assert(r == 0 || r == -ENOENT || r == -ENODATA);
  ceph_assert(is_auth());
  ceph_assert(!is_frozen());

  // 缺少分片头不能证明目录为空，转入分片损坏处理。
  if (hdrbl.length() == 0) {
    dout(0) << "_fetched missing object for " << *this << dendl;

    clog->error() << "dir " << dirfrag() << " object missing on disk; some "
                     "files may be lost (" << get_trimmed_path() << ")";

    // 按本次是全读还是局部读取选择坏片收尾范围。
    go_bad(complete);
    return;
  }

  fnode_t got_fnode;
  {
    auto p = hdrbl.cbegin();
    try {
      // 先解到临时对象，避免部分解码污染已发布的分片头。
      decode(got_fnode, p);
    } catch (const buffer::error &err) {
      derr << "Corrupt fnode in dirfrag " << dirfrag()
	   << ": " << err.what() << dendl;
      clog->warn() << "Corrupt fnode header in " << dirfrag() << ": "
		   << err.what() << " (" << get_trimmed_path() << ")";
      // 头解码异常时停止装载整批键值。
      go_bad(complete);
      return;
    }
    // 解码后仍有尾随字节也视为头损坏。
    if (!p.end()) {
      clog->warn() << "header buffer of dir " << dirfrag() << " has "
		  << hdrbl.length() - p.get_off() << " extra bytes ("
                  << get_trimmed_path() << ")";
      // 不接受只解出前缀的分片头，也不继续使用其目录项。
      go_bad(complete);
      return;
    }
  }

  dout(10) << "_fetched version " << got_fnode.version << dendl;
  
  // take the loaded fnode?
  // only if we are a fresh CDir* with no prior state.
  // 仅在本地版本尚未建立时安装后端头，保留已有内存修改。
  if (get_version() == 0) {
    set_fresh_fnode(allocate_fnode(got_fnode));
  }

  // 暂存重加入时补全的 inode，等本批目录项装好后统一通知。
  list<CInode*> undef_inodes;

  // purge stale snaps?
  // 读取也可能发现需要下次提交清除的旧快照键。
  bool force_dirty = false;
  const set<snapid_t> *snaps = NULL;
  // 由目录所在快照域提供删除进度和存活快照集合。
  SnapRealm *realm = inode->find_snaprealm();
  // 清理进度落后于快照域的删除序号时才取存活集合。
  if (fnode->snap_purged_thru < realm->get_last_destroyed()) {
    snaps = &realm->get_snaps();
    dout(10) << " snap_purged_thru " << fnode->snap_purged_thru
	     << " < " << realm->get_last_destroyed()
	     << ", snap purge based on " << *snaps << dendl;
    // a partial fetch should not advance the marker otherwise a later
    // fetch will skip the stale check for snap dentries it never saw.
    // 全读且缓存没有历史实项时推进清理进度，并安排写回。
    if (complete && get_num_snap_items() == 0) {
      const_cast<snapid_t&>(fnode->snap_purged_thru) = realm->get_last_destroyed();
      force_dirty = true;
    }
  }


  // 将待恢复的请求与需要补建空项的名称分开收集。
  MDSContext::vec finished;
  std::vector<string_snap_t> null_keys;

  // 请求键和等待表都从尾部开始，与返回键的逆序扫描配合。
  auto k_it = keys.rbegin();
  auto w_it = waiting_on_dentry.rbegin();
  std::string_view last_name = "";

  // 从等待表摘出精确匹配的回调，返回该项是否被请求关注。
  auto proc_waiters = [&](const string_snap_t& key) {
    bool touch = false;
    // 编码键顺序与名称顺序可能不同，名称反向跳大时重新定位游标。
    if (last_name < key.name) {
      // string_snap_t and key string are not in the same order
      w_it = decltype(w_it)(waiting_on_dentry.upper_bound(key));
    }
    // 在等待表中倒序跳过比目标大的键，越过目标即可结束。
    while (w_it != waiting_on_dentry.rend()) {
      int cmp = w_it->first.compare(key);
      if (cmp < 0)
	break;
      // 同键的所有回调一次转出，避免重复唤醒。
      if (cmp == 0) {
	touch = true;
	std::copy(w_it->second.begin(), w_it->second.end(),
		  std::back_inserter(finished));
	// 用反向迭代器对应的正向位置删除当前组。
	waiting_on_dentry.erase(std::next(w_it).base());
	// 最后一组移走时归还等待表引用。
	if (waiting_on_dentry.empty())
	  put(PIN_DNWAITER);
	break;
      }
      ++w_it;
    }
    return touch;
  };
  // 将按键请求与实际返回值归并，找出后端没有返回的当前项。
  auto proc_nulls_and_waiters = [&](const string& str_key, const string_snap_t& key) {
    bool touch = false;
    int count = 0;

    // 只消费不小于当前返回键的请求，较小者留给下一轮。
    while (k_it != keys.rend()) {
      int cmp = k_it->compare(str_key);
      if (cmp < 0)
	break;
      // 相等时当前键存在，收集等待者并推进请求游标。
      if (cmp == 0) {
	touch = true;
	proc_waiters(key);
	++k_it;
	break;
      }
      // 较大的请求键已经被返回序列跳过，解码后登记为缺失项。
      string_snap_t n_key;
      dentry_key_t::decode_helper(*k_it, n_key.name, n_key.snapid);
      ceph_assert(n_key.snapid == CEPH_NOSNAP);
      // 缺失键也要恢复等待者，待空项建好后再调度。
      proc_waiters(n_key);
      last_name = std::string_view(k_it->c_str(), n_key.name.length());
      null_keys.emplace_back(std::move(n_key));
      ++k_it;

      // 批量扫描期间定期重置心跳，避免长循环被误判为停滞。
      if (!(++count % mdcache->mds->heartbeat_reset_grace()))
        mdcache->mds->heartbeat_reset();
    }
    return touch;
  };

  int count = 0;
  // 逆序扫描仍保留原始位置供解码错误定位。
  unsigned pos = omap.size() - 1;
  // 从所属目录取得对子 inode 应用的随机放置阈值。
  double rand_threshold = get_inode()->get_ephemeral_rand();
  // 逐个解码返回键，按读取模式匹配相应等待者。
  for (auto p = omap.rbegin(); p != omap.rend(); ++p, --pos) {
    string_snap_t key;
    dentry_key_t::decode_helper(p->first, key.name, key.snapid);
    bool touch = false;

    // 当前视图可以按名称精确匹配，历史区间另由装载逻辑判断。
    if (key.snapid == CEPH_NOSNAP) {
      // 全读只对照等待表，按键读取还需检测未返回的键。
      if (complete) {
	touch = proc_waiters(key);
      } else {
	// 对照请求键补出遗漏项，不能仅凭返回键恢复等待者。
	touch = proc_nulls_and_waiters(p->first, key);
      }
      last_name = std::string_view(p->first.c_str(), key.name.length());
    }

    if (!(++count % mdcache->mds->heartbeat_reset_grace()))
      mdcache->mds->heartbeat_reset();

    CDentry *dn = nullptr;
    try {
      // 将有效快照集合传给装载器，并收集是否需额外标脏。
      dn = _load_dentry(
            p->first, key.name, key.snapid, p->second, pos, snaps,
            rand_threshold, &force_dirty);
    } catch (const buffer::error &err) {
      mdcache->mds->clog->warn() << "Corrupt dentry '" << key.name << "' in "
                                  "dir frag " << dirfrag() << ": "
                               << err.what() << "(" << get_trimmed_path() << ")";

      // Remember that this dentry is damaged.  Subsequent operations
      // that try to act directly on it will get their EIOs, but this
      // dirfrag as a whole will continue to look okay (minus the
      // mysteriously-missing dentry)
      // 单项解码失败按名称和快照上报，非致命时继续装载其他键。
      go_bad_dentry(key.snapid, key.name);

      // Anyone who was WAIT_DENTRY for this guy will get kicked
      // to RetryRequest, and hit the DamageTable-interrogating path.
      // Stats will now be bogus because we will think we're complete,
      // but have 1 or more missing dentries.
      continue;
    }

    // 过期项或冲突项可能没有生成缓存对象。
    if (!dn)
      continue;

    // 实际被请求的项提高缓存热度，避免与纯预取项等同。
    if (touch) {
      dout(10) << " touching wanted dn " << *dn << dendl;
      mdcache->touch_dentry(dn);
    }

    CDentry::linkage_t *dnl = dn->get_linkage();
    // 只收集已经通过主链接补全但仍挂着重加入标记的对象。
    if (dnl->is_primary() && dnl->get_inode()->state_test(CInode::STATE_REJOINUNDEF))
      undef_inodes.push_back(dnl->get_inode());
  }

  // 全量枚举结束后，剩余按键等待者也都可以重新查找。
  if (complete) {
    if (!waiting_on_dentry.empty()) {
      for (auto &p : waiting_on_dentry) {
	std::copy(p.second.begin(), p.second.end(), std::back_inserter(finished));
	// 仅为当前视图的缺失名称补空项。
	if (p.first.snapid == CEPH_NOSNAP)
	  null_keys.emplace_back(p.first);
      }
      // 全部等待者已转移，清空表并释放驻留引用。
      waiting_on_dentry.clear();
      put(PIN_DNWAITER);
    }
  } else {
    // 用空字符串下界扫完比最后一个返回键更小的请求键。
    proc_nulls_and_waiters("", string_snap_t());
  }

  // 所有返回项处理完后才补空项，以免遮住同批实际装载的链接。
  if (!null_keys.empty()) {
    // 新空项从最新全局快照序号之后开始，不能覆盖历史视图。
    snapid_t first = mdcache->get_global_snaprealm()->get_newest_seq() + 1;
    for (auto& key : null_keys) {
      // 在途读取期间可能已经建链，补空项前重新查缓存。
      CDentry* dn = lookup(key.name, key.snapid);
      if (dn) {
	dout(12) << "_fetched got null for key " << key << ", have " << *dn << dendl;
      } else {
	// 仍然缺失时才创建负缓存，避免覆盖新内容。
	dn = add_null_dentry(key.name, first, key.snapid);
	dout(12) << "_fetched got null for key " << key << ", added " << *dn << dendl;
      }
      // 让刚请求过的空项也参与热度更新。
      mdcache->touch_dentry(dn);

      if (!(++count % mdcache->mds->heartbeat_reset_grace(2)))
        mdcache->mds->heartbeat_reset();
    }
  }

  //cache->mds->logger->inc("newin", num_new_inodes_loaded);

  // mark complete, !fetching
  // 只有全量读取才改变完整状态并归还后台预取额度。
  if (complete) {
    if (mdcache->mds->logger)
      mdcache->mds->logger->inc(l_mds_dir_fetch_complete);
    // 先发布完整状态再结束在途标志。
    mark_complete();
    state_clear(STATE_FETCHING);

    // 后台读取还占用了全局并发名额，完成后配对扣减。
    if (state_test(STATE_BACKEND_FETCH)) {
      state_clear(STATE_BACKEND_FETCH);
      --mdcache->num_backend_fetching;
    }

    // 合并等待全片的请求与此前按键收集的请求。
    take_waiting(WAIT_COMPLETE, finished);
  }

  // open & force frags
  // 所有目录项已安装，此时再逐个通知重加入恢复路径。
  while (!undef_inodes.empty()) {
    CInode *in = undef_inodes.front();

    undef_inodes.pop_front();
    // 先撤销未定义标记，后续恢复代码才能使用已装载的 inode。
    in->state_clear(CInode::STATE_REJOINUNDEF);
    mdcache->opened_undef_inode(in);

    if (!(++count % mdcache->mds->heartbeat_reset_grace()))
      mdcache->mds->heartbeat_reset();
  }

  // dirty myself to remove stale snap dentries
  // 只读缓存不能为清理旧快照键发起额外写回。
  if (force_dirty && !mdcache->is_readonly())
    log_mark_dirty();

  // 释放本次读取的权威引用，可能使等待中的冻结继续。
  auth_unpin(this);

  // 最后将请求交回 MDS 调度，重试时重新查目录项。
  if (!finished.empty())
    mdcache->mds->queue_waiters(finished);
}

// 按目录、分片、快照末端和名称登记单项损坏。
void CDir::go_bad_dentry(snapid_t last, std::string_view dname)
{
  dout(10) << __func__ << " " << dname << dendl;
  std::string path(get_path());
  path += "/";
  path += dname;
  // 将可定位的路径和精确键交给损坏表判断是否致命。
  const bool fatal = mdcache->mds->damage_table.notify_dentry(
      inode->ino(), frag, last, dname, path);
  // 致命损坏由 rank 接管恢复，不能继续使用当前实例。
  if (fatal) {
    mdcache->mds->damaged();
    ceph_abort();  // unreachable, damaged() respawns us
  }
}

// 处理整个分片对象缺失或头损坏，并结束本次读取等待。
void CDir::go_bad(bool complete)
{
  dout(10) << __func__ << " " << frag << dendl;
  // 先由损坏表决定是否还能留在当前 rank 继续处理。
  const bool fatal = mdcache->mds->damage_table.notify_dirfrag(
      inode->ino(), frag, get_path());
  // 达到致命损坏条件时由 MDS 执行损坏处理，不走局部失败通知。
  if (fatal) {
    mdcache->mds->damaged();
    ceph_abort();  // unreachable, damaged() respawns us
  }

  // 全读失败才建立带坏片标记的完整状态，按键失败不作全片断言。
  if (complete) {
    // 为无版本的坏片建立最小头，避免继续处于未初始化状态。
    if (get_version() == 0) {
      auto _fnode = allocate_fnode();
      _fnode->version = 1;
      set_fresh_fnode(std::move(_fnode));
    }
    
    // 完整位与坏片位可以同时存在，调用方仍需检查损坏记录。
    state_set(STATE_BADFRAG);
    mark_complete();
  }

  // 按键读失败也会清除 FETCHING，但这里不清后台标志或扣减后台计数。
  state_clear(STATE_FETCHING);
  auth_unpin(this);
  /*
   * fetch_keys() parks its completion contexts in waiting_on_dentry
   * rather than in the IO callback chain.  If the dirfrag object is
   * missing/corrupt, complete them with -EIO too, otherwise callers
   * such as MDCache::open_ino_traverse_dir() wait forever and (during
   * rejoin) OpenFileTable::_prefetch_inodes() never finishes,
   * wedging the MDS in up:rejoin.
   */
  // 两类等待者同步收到 -EIO，C_MDS_RetryRequest 忽略结果并重新派发，遍历时再查损坏表。
  finish_waiting(WAIT_COMPLETE | WAIT_DENTRY, -EIO);
}

// -----------------------
// COMMIT

/**
 * commit
 *
 * @param want - min version i want committed
 * @param c - callback for completion
 */
// 按最低版本登记提交等待者，日志段回收时用汇合子回调等待本片写回。
void CDir::commit(version_t want, MDSContext *c, bool ignore_authpinnability, int op_prio)
{
  dout(10) << "commit want " << want << " on " << *this << dendl;
  // 零表示采用当前已应用版本，不包括尚未发布的投影。
  if (want == 0) want = get_version();

  // preconditions
  // 目标必须尚未提交，已知本地版本时还不能要求未来版本。
  ceph_assert(want <= get_version() || get_version() == 0);    // can't commit the future
  ceph_assert(want > committed_version); // the caller is stupid
  // 只有权威分片可写，调用方可明确跳过冻结许可检查。
  ceph_assert(is_auth());
  ceph_assert(ignore_authpinnability || can_auth_pin());

  // note: queue up a noop if necessary, so that we always
  // get an auth_pin.
  // 缺少用户回调时用空操作保留同一套等待和释放流程。
  if (!c)
    c = new C_MDSInternalNoop;

  // auth_pin on first waiter
  // 整张提交等待表共享一次权威引用，跨越可能的多轮写回。
  if (waiting_for_commit.empty())
    auth_pin(this);
  // 同一目标版本可以同时满足多个调用者。
  waiting_for_commit[want].push_back(c);
  
  // ok.
  // 登记后再判断已有提交能否覆盖该版本。
  _commit(want, op_prio);
}

// 所有写批次汇合后，携带本轮目标版本回到持锁完成路径。
class C_IO_Dir_Committed : public CDirIOContext {
  // 保存发起时的版本，完成时分片可能已经再次修改。
  version_t version;
public:
  // 将原始提交版本绑定到汇合回调，避免完成时读取更高的版本。
  C_IO_Dir_Committed(CDir *d, version_t v) : CDirIOContext(d), version(v) { }
  // 将汇总结果连同原始版本交回分片核销。
  void finish(int r) override {
    dir->_committed(r, version);
  }
  void print(ostream& out) const override {
    out << "dirfrag_committed(" << dir->dirfrag() << ")";
  }
};

// 由普通 Context 在 Finisher 上组装并发出写请求，此阶段不会像完成回调那样自动取得 MDS 主锁。
class C_IO_Dir_Commit_Ops : public Context {
public:
  // 接管待写项、分片树字节串及两类待删除键。
  C_IO_Dir_Commit_Ops(CDir* d, int pr, auto&& s, auto&& bl, auto&& r, auto&& stales)
  :
    dir(d),
    op_prio(pr),
    to_set(std::forward<decltype(s)>(s)),
    dfts(std::forward<decltype(bl)>(bl)),
    to_remove(std::forward<decltype(r)>(r)),
    stale_items(std::forward<decltype(stales)>(stales))
  {
    // 排队前取得元数据池、版本和新建状态，供异步组装使用。
    metapool = dir->mdcache->mds->get_metadata_pool();
    version = dir->get_version();
    is_new = dir->is_new();
  }

  // 进入批量写入阶段，真正的提交完成由汇合回调负责。
  void finish(int r) override {
    dir->_omap_commit_ops(r, op_prio, metapool, version, is_new, to_set, dfts,
			  to_remove, stale_items);
  }

private:
  // 提交等待表持有权威引用期间使用该分片。
  CDir *dir;
  // 所有子操作使用同一消息优先级。
  int op_prio;
  // 对象定位使用排队前取得的元数据池编号。
  int64_t metapool;
  // 本轮完成通知所覆盖的版本。
  version_t version;
  // 新建对象允许首次写入时尚不存在。
  bool is_new;
  // 待编码的远程或主链接记录。
  vector<CDir::dentry_commit_item> to_set;
  // 按待写顺序拼接的目录分片树编码。
  bufferlist dfts;
  // 空链接及裁剪项对应的删除键。
  vector<string> to_remove;
  // 读取时已判定过期且无缓存对象的历史键。
  mempool::mds_co::compact_set<mempool::mds_co::string> stale_items;
};

// This is doing the same thing with the InodeStoreBase::encode()
// 按持久化格式编码主链接中内嵌的 inode 主体。
void CDir::_encode_primary_inode_base(dentry_commit_item &item, bufferlist &dfts,
                                      bufferlist &bl)
{
  ENCODE_START(6, 4, bl);
  // 使用采集时的集群特性编码 inode。
  encode(*item.inode, bl, item.features);

  // 有符号链接内容时追加目标字节。
  if (!item.symlink.empty())
    encode(item.symlink, bl);

  // dirfragtree
  // 按记录长度从共享缓冲区头部取走本项的分片树编码。
  dfts.splice(0, item.dft_len, &bl);

  // 缺少扩展属性时仍需写入空映射的长度。
  if (item.xattrs)
    encode(*item.xattrs, bl);
  else
    encode((__u32)0, bl);

  // 快照域单独封装为字节串，无域时也保留空字段。
  if (item.snaprealm) {
    bufferlist snapr_bl;
    encode(item.srnode, snapr_bl);
    encode(snapr_bl, bl);
  } else {
    encode(bufferlist(), bl);
  }

  // 历史 inode 映射与主体使用相同的特性集合。
  if (item.old_inodes)
    encode(*item.old_inodes, bl, item.features);
  else
    encode((__u32)0, bl);

  // 末尾保存最早快照和损坏标志，供重新装载时恢复。
  encode(item.oldest_snap, bl);
  encode(item.damage_flags, bl);
  ENCODE_FINISH(bl);
}

// This is not locked by mds_lock
// 在异步阶段按字节预算拆分对象更新，将分片头留到末批。
void CDir::_omap_commit_ops(int r, int op_prio, int64_t metapool, version_t version, bool _new,
			    vector<dentry_commit_item> &to_set, bufferlist &dfts,
                            vector<string>& to_remove,
			    mempool::mds_co::compact_set<mempool::mds_co::string> &stales)
{
  dout(10) << __func__ << dendl;

  // 进入写入前已有错误时通过带锁入口交给 MDS，不发新批次。
  if (r < 0) {
    mdcache->mds->handle_write_error_with_lock(r);
    return;
  }

  // 汇合器保留最先收到的负错误码，激活且所有批次都返回后才经 Finisher 通知分片。
  C_GatherBuilder gather(g_ceph_context,
                         new C_OnFinisher(new C_IO_Dir_Committed(this, version),
			 mdcache->mds->finisher));

  SnapContext snapc;
  // 同一轮各批都定位到相同元数据池的同一分片对象。
  object_t oid = get_ondisk_object();
  object_locator_t oloc(metapool);

  // 待设置与待删除的键在批次内分开聚合。
  map<string, bufferlist> _set;
  set<string> _rm;

  // 配置和累计量都按字节估算，单个键值不会拆开编码。
  unsigned max_write_size = mdcache->max_dir_commit_size;
  unsigned write_size = 0;

  // 发送当前批次，只有最后一次调用携带分片头。
  auto commit_one = [&](bool header=false) {
    ObjectOperation op;

    /*
     * Shouldn't submit empty op to Rados, which could cause
     * the cephfs to become readonly.
     */
    // 不允许提交既无键更新也无对象头的空操作。
    ceph_assert(header || !_set.empty() || !_rm.empty());


    // don't create new dirfrag blindly
    // 旧对象先检查存在性，避免对已消失的分片静默重建。
    if (!_new)
      op.stat(nullptr, nullptr, nullptr);

    /*
     * save the header at the last moment.. If we were to send it off before
     * other updates, but die before sending them all, we'd think that the
     * on-disk state was fully committed even though it wasn't! However, since
     * the messages are strictly ordered between the MDS and the OSD, and
     * since messages to a given PG are strictly ordered, if we simply send
     * the message containing the header off last, we cannot get our header
     * into an incorrect state.
     */
    // 依靠同一对象的请求顺序把头放在末批，发出前无需逐批等应答。
    if (header) {
      bufferlist header;
      // 这里读取执行时的分片头，汇合回调携带的版本则在排队前已保存。
      encode(*fnode, header);
      op.omap_set_header(header);
    }

    // 将选定优先级传给每个对象操作。
    op.priority = op_prio;
    // 存在待写目录项时才添加批量设置操作。
    if (!_set.empty())
      op.omap_set(_set);
    // 同一对象操作还可携带该批要删除的键。
    if (!_rm.empty())
      op.omap_rm_keys(_rm);
    // 发出异步修改并登记汇合子项，此时不能清脏。
    mdcache->mds->objecter->mutate(oid, oloc, op, snapc,
                                   ceph::real_clock::now(),
                                   0, gather.new_sub());
    // 复用批次容器前清零累计字节并清空两组键。
    write_size = 0;
    _set.clear();
    _rm.clear();
  };

  int count = 0;
  // 先消化读取时积累的过期快照键。
  for (auto &key : stales) {
    // 删除键的预算包括名称字节和长度字段。
    unsigned size = key.length() + sizeof(__u32);
    // 只有已有内容时才提前发送，超大单键仍可独占一批。
    if (write_size > 0 && write_size + size > max_write_size)
      commit_one();

    write_size += size;
    _rm.emplace(key);

    if (!(++count % mdcache->mds->heartbeat_reset_grace(2)))
      mdcache->mds->heartbeat_reset();
  }

  // 再处理本轮扫描发现的空链接或裁剪项。
  for (auto &key : to_remove) {
    unsigned size = key.length() + sizeof(__u32);
    // 当前批容不下下一个删除键时先发送已有操作。
    if (write_size > 0 && write_size + size > max_write_size)
      commit_one();

    write_size += size;
    // 键所有权移入集合，同一批内相同删除键只保留一份。
    _rm.emplace(std::move(key));

    if (!(++count % mdcache->mds->heartbeat_reset_grace(2)))
      mdcache->mds->heartbeat_reset();
  }

  // the last omap commit includes the omap header, so account for
  // that size early on so that when we reach `commit_one(true)`,
  // there is enough space for the header.
  // 把分片头的内存大小计入估算，实际头在末批编码。
  write_size += sizeof(fnode_t);
  using ceph::encode;
  // 依次构造目录项值，区间起点在值中而末端在键中。
  for (auto &item : to_set) {
    bufferlist bl;
    encode(item.first, bl);
    // 远程链接只编码目标标识、类型和备用名。
    if (item.is_remote) {
      // remote link
      CDentry::encode_remote(item.ino, item.d_type, item.alternate_name, bl);
    } else {
      // marker, name, inode, [symlink string]
      // 主链接使用带版本的记录，备用名排在 inode 主体之前。
      bl.append('i');         // inode

      ENCODE_START(2, 1, bl);
      // WARNING: always put new fields at the end of bl
      encode(item.alternate_name, bl);
      // 顺序消费对应的分片树字节，必须与采集顺序一致。
      _encode_primary_inode_base(item, dfts, bl);
      ENCODE_FINISH(bl);
    }

    // 设置操作的估算还包括键和值各自的长度字段。
    unsigned size = item.key.length() + bl.length() + 2 * sizeof(__u32);
    if (write_size > 0 && write_size + size > max_write_size) {
      // 即使估算已超限，只有实际积累了键操作时才可提前发批。
      if (!_set.empty() || !_rm.empty()) {
        commit_one();
      } else {
        dout(1) << "skipping empty commit, inode size exceeded max_dir_commit_size ("
                << size << " vs. " << max_write_size << ")" << dendl;
      }
    }

    // 超大单项保留完整编码加入当前批，阈值并非硬性单项限制。
    write_size += size;
    _set[std::move(item.key)] = std::move(bl);

    if (!(++count % mdcache->mds->heartbeat_reset_grace()))
      mdcache->mds->heartbeat_reset();
  }

  // 即使没有剩余目录项，也要发送最终的分片头。
  commit_one(true);
  // 所有子回调已登记，若它们已全部返回，激活时就会转交完成通知。
  gather.activate();
}

/**
 * Flush out the modified dentries in this dir. Keep the bufferlist
 * below max_write_size;
 */
// 采集一次提交所需的目录项和历史键，交给异步编码阶段。
void CDir::_omap_commit(int op_prio)
{
  dout(10) << __func__ << dendl;

  // 未指定优先级时沿用默认消息优先级。
  if (op_prio < 0)
    op_prio = CEPH_MSG_PRIO_DEFAULT;

  // snap purge?
  const set<snapid_t> *snaps = NULL;
  SnapRealm *realm = inode->find_snaprealm();
  // 快照删除进度领先分片时，取存活集合以便裁剪。
  if (fnode->snap_purged_thru < realm->get_last_destroyed()) {
    snaps = &realm->get_snaps();
    dout(10) << " snap_purged_thru " << fnode->snap_purged_thru
	     << " < " << realm->get_last_destroyed()
	     << ", snap purge based on " << *snaps << dendl;
    // fnode.snap_purged_thru = realm->get_last_destroyed();
  }

  size_t items_count = 0;
  // 重分片产生的新对象需要写入全部实项，普通提交只估算脏链长度。
  if (state_test(CDir::STATE_FRAGMENTING) && is_new()) {
    items_count = get_num_head_items() + get_num_snap_items();
  } else {
    // 增量路径以脏链长度估算容量，包含需要删除的空项。
    for (elist<CDentry*>::iterator it = dirty_dentries.begin(); !it.end(); ++it)
      ++items_count;
  }

  vector<string> to_remove;
  // reverve enough memories, which maybe larger than the actually needed
  // 两类操作按候选数量预留容量，实际归类由扫描决定。
  to_remove.reserve(items_count);

  vector<dentry_commit_item> to_set;
  // reverve enough memories, which maybe larger than the actually needed
  to_set.reserve(items_count);

  // for dir fragtrees
  // 多个主链接共用按页分配的分片树编码缓冲区。
  bufferlist dfts(CEPH_PAGE_SIZE);

  // 为一个目录项选择删除或设置，并保留异步阶段需要的数据。
  auto write_one = [&](CDentry *dn) {
    string key;
    // 先编码键，后面的快照裁剪可能直接销毁目录项。
    dn->key().encode(key);

    // 对首次加载时未标损坏的项执行写前检查。
    if (!dn->corrupt_first_loaded) {
      dn->check_corruption(false);
    }

    // 裁剪成功后只能使用之前保存的键，不能再访问原指针。
    if (snaps && try_trim_snap_dentry(dn, *snaps)) {
      dout(10) << " rm " << key << dendl;
      to_remove.emplace_back(std::move(key));
      return;
    }

    // 空链接表示删除后端键，不写入负缓存对象。
    if (dn->get_linkage()->is_null()) {
      dout(10) << " rm " << dn->get_name() << " " << *dn << dendl;
      to_remove.emplace_back(std::move(key));
    } else {
      dout(10) << " set " << dn->get_name() << " " << *dn << dendl;

      // 保存当前字节偏移，以追加前后长度差确定本项范围。
      uint64_t off = dfts.length();
      // try to reserve new size if there has less
      // than 1/8 page space
      uint64_t left = CEPH_PAGE_SIZE - off % CEPH_PAGE_SIZE;
      // 页尾不足八分之一时为下一页预留空间。
      if (left < CEPH_PAGE_SIZE / 8)
        dfts.reserve(left + CEPH_PAGE_SIZE);

      // 把键和链接内容装入同一记录，单独记下分片树字节数。
      auto& item = to_set.emplace_back();
      item.key = std::move(key);
      // 先采集当前链接，再记录本项实际追加到共享缓冲区的长度。
      _parse_dentry(dn, item, snaps, dfts);
      item.dft_len = dfts.length() - off;
    }
  };

  int count = 0;
  // 重分片的新对象还没有已提交版本，必须覆盖所有非空项。
  if (state_test(CDir::STATE_FRAGMENTING) && is_new()) {
    ceph_assert(committed_version == 0);
    for (auto p = items.begin(); p != items.end(); ) {
      CDentry *dn = p->second;
      // 写前裁剪可能摘除当前项，提前推进索引迭代器。
      ++p;
      // 全新对象上无需为没有旧值的空项发送删除。
      if (dn->get_linkage()->is_null())
	continue;
      // 即使迁入的实项原本干净，也要在新分片对象中建立记录。
      write_one(dn);

      if (!(++count % mdcache->mds->heartbeat_reset_grace()))
        mdcache->mds->heartbeat_reset();
    }
  } else {
    // 增量提交仅扫描脏链，空项在此路径需要显式删除。
    for (auto p = dirty_dentries.begin(); !p.end(); ) {
      CDentry *dn = *p;
      // 在可能销毁目录项之前记住下一项。
      ++p;
      write_one(dn);

      if (!(++count % mdcache->mds->heartbeat_reset_grace()))
        mdcache->mds->heartbeat_reset();
    }
  }

  // 移交本轮数据及积累的过期键，后续新发现的键另行累计。
  auto c = new C_IO_Dir_Commit_Ops(this, op_prio, std::move(to_set), std::move(dfts),
                                   std::move(to_remove), std::move(stale_items));
  stale_items.clear(); /* in CDir */
  // 排队只表示编码工作已移交，提交版本仍待汇合回调确认。
  mdcache->mds->finisher->queue(c);
}

// 从当前已应用链接采集编码材料，隔离后续目录项变化。
void CDir::_parse_dentry(CDentry *dn, dentry_commit_item &item,
			 const set<snapid_t> *snaps, bufferlist &bl)
{
  // clear dentry NEW flag, if any.  we can no longer silently drop it.
  // 即将发出写入后不能再按从未写过的新空项直接丢弃。
  dn->clear_new();

  // 快照区间末端已编码到键中，值只需补上起点。
  item.first = dn->first;

  // primary or remote?
  // 读取实际链接和备用名称，尚未生效的投影不参与本轮采集。
  auto& linkage = dn->linkage;
  item.alternate_name = dn->get_alternate_name();
  // 远程项只需复制编号和类型，无需目标在缓存中。
  if (linkage.is_remote()) {
    item.is_remote = true;
    item.ino = linkage.get_remote_ino();
    item.d_type = linkage.get_remote_d_type();
    dout(14) << " dn '" << dn->get_name() << "' remote ino " << item.ino << dendl;
  } else if (linkage.is_primary()) {
    // primary link
    // 主链接必须能取得其内嵌 inode 的源对象。
    CInode *in = linkage.get_inode();
    ceph_assert(in);

    dout(14) << " dn '" << dn->get_name() << "' inode " << *in << dendl;

    // 多版本目标先按适用的快照域清理无效历史。
    if (in->is_multiversion()) {
      if (!in->snaprealm) {
	// 没有独立域时只在调用方提供集合后裁剪。
	if (snaps)
	  in->purge_stale_snap_data(*snaps);
      } else {
	// 自有快照域的目标使用自己的存活集合。
	in->purge_stale_snap_data(in->snaprealm->get_snaps());
      }
    }

    // 复制快照域节点，异步编码不再依赖域对象的生命周期。
    if (in->snaprealm) {
      item.snaprealm = true;
      item.srnode = in->snaprealm->srnode;
    }
    // 记录当前可用特性和只读 inode 引用。
    item.features = mdcache->mds->mdsmap->get_up_features();
    item.inode = in->inode;
    // 符号链接目标需要单独复制。
    if (in->inode->is_symlink())
      item.symlink = in->symlink;
    using ceph::encode;
    // 可变的分片树立即编码，属性与历史映射则保留只读引用。
    encode(in->dirfragtree, bl);
    item.xattrs = in->xattrs;
    item.old_inodes = in->old_inodes;
    item.oldest_snap = in->oldest_snap;
    item.damage_flags = in->damage_flags;
  } else {
    // 空项应在外层归为删除，不能进入设置编码。
    ceph_assert(!linkage.is_null());
  }
}

// 串行推进分片写回，尽量用一次提交满足多组最低版本要求。
void CDir::_commit(version_t want, int op_prio)
{
  dout(10) << "_commit want " << want << " on " << *this << dendl;

  // we can't commit things in the future.
  // (even the projected future.)
  ceph_assert(want <= get_version() || get_version() == 0);

  // check pre+postconditions.
  ceph_assert(is_auth());

  // already committed?
  // 已提交版本覆盖目标就无需发起写入。
  if (committed_version >= want) {
    dout(10) << "already committed " << committed_version << " >= " << want << dendl;
    return;
  }
  // already committing >= want?
  // 在途版本足够时等待其汇合回调处理当前请求。
  if (committing_version >= want) {
    dout(10) << "already committing " << committing_version << " >= " << want << dendl;
    ceph_assert(state_test(STATE_COMMITTING));
    return;
  }

  // alrady committed an older version?
  // 在途版本不足也不能并发覆盖，待旧批完成后再检查等待表。
  if (committing_version > committed_version) {
    dout(10) << "already committing older " << committing_version << ", waiting for that to finish" << dendl;
    return;
  }
  
  // commit.
  // 选当前已应用版本作为本轮目标，可以顺带覆盖更高的等待版本。
  committing_version = get_version();

  // mark committing (if not already)
  // 在移交编码前公布提交中状态。
  if (!state_test(STATE_COMMITTING)) {
    dout(10) << "marking committing" << dendl;
    state_set(STATE_COMMITTING);
  }
  
  if (mdcache->mds->logger) mdcache->mds->logger->inc(l_mds_dir_commit);

  // 记录写入热度后开始采集目录项。
  mdcache->mds->balancer->hit_dir(this, META_POP_STORE);

  // 从脏链或新片索引收集本轮数据，完成由异步写回路径通知。
  _omap_commit(op_prio);
}


/**
 * _committed
 *
 * @param v version i just committed
 */
// 核销本轮写回，只清除其版本范围内的脏记录和等待者。
void CDir::_committed(int r, version_t v)
{
  if (r < 0) {
    // the directory could be partly purged during MDS failover
    // 非基础目录已移入 stray 且尚无已提交版本时，允许对象不存在。
    if (r == -ENOENT && committed_version == 0 &&
	!inode->is_base() && get_parent_dir()->inode->is_stray()) {
      r = 0;
      // 有快照域时记录对象缺失，供后续清理判断。
      if (inode->snaprealm)
	inode->state_set(CInode::STATE_MISSINGOBJS);
    }
    // 其余写错误交由 MDS 处置，不推进版本也不成功唤醒。
    if (r < 0) {
      dout(1) << "commit error " << r << " v " << v << dendl;
      mdcache->mds->clog->error() << "failed to commit dir " << dirfrag() << " object,"
				<< " errno " << r;
      // 交由 rank 按策略重启、转只读或忽略，本函数保留等待表和在途状态，不自行重发。
      mdcache->mds->handle_write_error(r);
      return;
    }
  }

  dout(10) << "_committed v " << v << " on " << *this << dendl;
  ceph_assert(is_auth());

  bool stray = inode->is_stray();

  // take note.
  // 完成版本必须单调前进且不超过曾经发起的版本。
  ceph_assert(v > committed_version);
  ceph_assert(v <= committing_version);
  committed_version = v;

  // _all_ commits done?
  // 追平在途版本后才清除提交状态。
  if (committing_version == committed_version) 
    state_clear(CDir::STATE_COMMITTING);

  // _any_ commit, even if we've been redirtied, means we're no longer new.
  // 首轮提交完成后不再按全新分片跟踪。
  item_new.remove_myself();
  
  // dir clean?
  // 写入期间发生的新修改必须留脏，不能随旧批一起清除。
  if (committed_version == get_version()) 
    mark_clean();

  int count = 0;

  // dentries clean?
  // 逐个核对脏项版本，先推进迭代器以允许清脏摘链。
  for (auto p = dirty_dentries.begin(); !p.end(); ) {
    CDentry *dn = *p;
    ++p;
    
    // inode?
    // 主链接同时持久化目标 inode，需单独核对其版本。
    if (dn->linkage.is_primary()) {
      CInode *in = dn->linkage.get_inode();
      ceph_assert(in);
      ceph_assert(in->is_auth());
      
      // 只为本轮覆盖的 inode 释放脏引用。
      if (committed_version >= in->get_version()) {
	if (in->is_dirty()) {
	  dout(15) << " dir " << committed_version << " >= inode " << in->get_version() << " now clean " << *in << dendl;
	  in->mark_clean();
	}
      } else {
	dout(15) << " dir " << committed_version << " < inode " << in->get_version() << " still dirty " << *in << dendl;
	// 更高版本通常仍应为脏，快照写时复制的历史对象允许例外。
	ceph_assert(in->is_dirty() || in->last < CEPH_NOSNAP);  // special case for cow snap items (not predirtied)
      }
    }

    // dentry
    // 目录项与 inode 各自判断版本，不能互相代替。
    if (committed_version >= dn->get_version()) {
      dout(15) << " dir " << committed_version << " >= dn " << dn->get_version() << " now clean " << *dn << dendl;
      dn->mark_clean();

      // drop clean null stray dentries immediately
      // stray 中已无引用、投影或链接的占位可以立即移除。
      if (stray &&
	  dn->get_num_ref() == 0 &&
	  !dn->is_projected() &&
	  dn->get_linkage()->is_null())
	remove_dentry(dn);
    } else {
      dout(15) << " dir " << committed_version << " < dn " << dn->get_version() << " still dirty " << *dn << dendl;
      // 超过本次提交版本的目录项必须继续等待写回。
      ceph_assert(dn->is_dirty());
    }

    if (!(++count % mdcache->mds->heartbeat_reset_grace()))
      mdcache->mds->heartbeat_reset();
  }

  // finishers?
  // 记录本轮是否持有提交等待表对应的权威引用。
  bool were_waiters = !waiting_for_commit.empty();

  auto it = waiting_for_commit.begin();
  // 按最低目标版本递增遍历，一次唤醒所有已满足的组。
  while (it != waiting_for_commit.end()) {
    // 遇到首个未满足版本便触发下一轮，更高目标暂留表中。
    if (it->first > committed_version) {
      dout(10) << " there are waiters for " << it->first << ", committing again" << dendl;
      // 用默认优先级推进下一轮，未满足的回调仍留在原表。
      _commit(it->first, -1);
      break;
    }
    MDSContext::vec t;
    // 同版本回调全部转交调度队列后再删除该组。
    for (const auto &waiter : it->second)
      t.push_back(waiter);
    // 排入 MDS 后续调度，避免在遍历等待表时同步重入提交。
    mdcache->mds->queue_waiters(t);
    it = waiting_for_commit.erase(it);

    if (!(++count % mdcache->mds->heartbeat_reset_grace()))
      mdcache->mds->heartbeat_reset();
  }

  // try drop dentries in this dirfrag if it's about to be purged
  // 带快照域的 stray 子目录完成写回后重新评估能否清理。
  if (!inode->is_base() && get_parent_dir()->inode->is_stray() &&
      inode->snaprealm)
    mdcache->maybe_eval_stray(inode, true);

  // unpin if we kicked the last waiter.
  // 只有从有等待者变为全部满足时才释放共享权威引用。
  if (were_waiters &&
      waiting_for_commit.empty())
    auth_unpin(this);
}




// IMPORT/EXPORT

// 将目录的导出策略解析为具体目标 rank 或未指定标记。
mds_rank_t CDir::get_export_pin(bool inherit) const
{
  mds_rank_t export_pin = inode->get_export_pin(inherit);
  // 分散策略把分片号也纳入哈希，同一目录的分片可落到不同节点。
  if (export_pin == MDS_RANK_EPHEMERAL_DIST)
    export_pin = mdcache->hash_into_rank_bucket(ino(), get_frag());
  // 随机策略只按目录编号选桶，保持同目录各片的选择一致。
  else if (export_pin == MDS_RANK_EPHEMERAL_RAND)
    export_pin = mdcache->hash_into_rank_bucket(ino());
  return export_pin;
}

// 检查目标是否满足目录继承或显式指定的导出位置。
bool CDir::is_exportable(mds_rank_t dest) const
{
  mds_rank_t export_pin = get_export_pin();
  // 与固定目标一致时允许导出。
  if (export_pin == dest)
    return true;
  // 已指定其他非负目标时拒绝，未固定位置则放行。
  if (export_pin >= 0)
    return false;
  return true;
}

// 导出已应用的分片状态，并临时固定对象直到完成或撤销。
void CDir::encode_export(bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  // 迁移格式不携带投影队列，导出前必须排空。
  ceph_assert(!is_projected());
  encode(first, bl);
  encode(*fnode, bl);
  // 连同历史递归差额传递已提交版本，接收方据此继续写回。
  encode(dirty_old_rstat, bl);
  encode(committed_version, bl);

  // 保存状态和复制策略，导入时只采纳允许迁移的位。
  encode(state, bl);
  encode(dir_rep, bl);

  // 仅传递本片和本权威子树的热度，其余累计值由接收方调整。
  encode(pop_me, bl);
  encode(pop_auth_subtree, bl);

  // 复制目标策略与实际副本序号表分别编码。
  encode(dir_rep_by, bl);  
  encode(get_replicas(), bl);

  // 导出结束或中止时必须归还这次临时引用。
  get(PIN_TEMPEXPORTING);
  ENCODE_FINISH(bl);
}

// 导出成功后撤去本地权威状态及已经转交的热度。
void CDir::finish_export()
{
  // 只留下本地边界、冻结及驻留等需要继续维护的状态。
  state &= MASK_STATE_EXPORT_KEPT;
  // 从嵌套累计量扣除移走的子树负载，再清零自身贡献。
  pop_nested.sub(pop_auth_subtree);
  pop_auth_subtree_nested.sub(pop_auth_subtree);
  pop_me.zero();
  pop_auth_subtree.zero();
  // 释放导出引用并清除已交给新权威的历史统计差额。
  put(PIN_TEMPEXPORTING);
  dirty_old_rstat.clear();
}

// 接管分片权威，恢复脏记录、副本及尚待汇总的统计锁。
void CDir::decode_import(bufferlist::const_iterator& blp, LogSegmentRef const& ls)
{
  DECODE_START(1, blp);
  decode(first, blp);
  {
    // 先解入新对象再替换分片头，避免原地改写共享内容。
    auto _fnode = allocate_fnode();
    decode(*_fnode, blp);
    reset_fnode(std::move(_fnode));
  }
  // 后续预留版本从导入的已应用版本继续。
  update_projected_version();

  // 接收上个权威尚未汇总的历史区间，以及后端已确认的写回进度。
  decode(dirty_old_rstat, blp);
  decode(committed_version, blp);
  // 导入方从对端已确认的版本起步，不继承对端在途请求。
  committing_version = committed_version;

  unsigned s;
  decode(s, blp);
  // 保留本地迁移上下文，再叠加对端可传递的状态及权威位。
  state &= MASK_STATE_IMPORT_KEPT;
  state_set(STATE_AUTH | (s & MASK_STATE_EXPORTED));

  // 直接导入的脏位还没有本地引用，补取后挂入日志段。
  if (is_dirty()) {
    get(PIN_DIRTY);
    // 已有脏位时内部标脏只补挂日志段，不会重复获得脏引用。
    _mark_dirty(ls);
  }

  // 先恢复复制策略，实际副本集合在热度字段之后读取。
  decode(dir_rep, blp);

  // 恢复接管的热度并加到本地的嵌套统计。
  decode(pop_me, blp);
  decode(pop_auth_subtree, blp);
  pop_nested.add(pop_auth_subtree);
  pop_auth_subtree_nested.add(pop_auth_subtree);

  // 恢复指定复制集合和已有副本映射，非空映射需要驻留引用。
  decode(dir_rep_by, blp);
  decode(get_replicas(), blp);
  // 接管非空副本表后，直到最后一份副本撤销前都需保留本片。
  if (is_replicated()) get(PIN_REPLICATED);

  // 现在是权威方，原来作为副本使用的序号失效。
  replica_nonce = 0;  // no longer defined

  // did we import some dirty scatterlock data?
  // 历史差额或当前递归差额都要求继续汇总递归统计。
  if (dirty_old_rstat.size() ||
      !(fnode->rstat == fnode->accounted_rstat)) {
    // 通知 Locker 更新嵌套统计锁，同时让日志段跟踪未完成的汇总。
    mdcache->mds->locker->mark_updated_scatterlock(&inode->nestlock);
    ls->dirty_dirfrag_nest.push_back(&inode->item_dirty_dirfrag_nest);
  }
  // 直接统计差额通过文件锁传播，单独登记日志挂钩。
  if (!(fnode->fragstat == fnode->accounted_fragstat)) {
    mdcache->mds->locker->mark_updated_scatterlock(&inode->filelock);
    ls->dirty_dirfrag_dir.push_back(&inode->item_dirty_dirfrag_dir);
  }
  // 分片树带脏位时需结合目录分片树锁的实际状态判断。
  if (is_dirty_dft()) {
    // 锁已稳定且不处于混合模式时清除导入的旧脏位。
    if (inode->dirfragtreelock.get_state() != LOCK_MIX &&
	inode->dirfragtreelock.is_stable()) {
      // clear stale dirtydft
      state_clear(STATE_DIRTYDFT);
    } else {
      // 否则保留待汇总状态，交给 Locker 和日志段继续跟踪。
      mdcache->mds->locker->mark_updated_scatterlock(&inode->dirfragtreelock);
      ls->dirty_dirfrag_dirfragtree.push_back(&inode->item_dirty_dirfrag_dirfragtree);
    }
  }
  DECODE_FINISH(blp);
}

// 导入撤销时退回副本身份，取消本地权威方的写回责任。
void CDir::abort_import()
{
  ceph_assert(is_auth());
  // 撤销权威后不再使用本地名称过滤器和权威副本表。
  state_clear(CDir::STATE_AUTH);
  remove_bloom();
  clear_replica_map();
  // 设置导出副本序号，脏分片同时脱离日志段。
  set_replica_nonce(CDir::EXPORT_NONCE);
  if (is_dirty())
    mark_clean();

  // 扣回导入时加入的子树热度，清空本地权威贡献。
  pop_nested.sub(pop_auth_subtree);
  pop_auth_subtree_nested.sub(pop_auth_subtree);
  pop_me.zero();
  pop_auth_subtree.zero();
}

// 按会话协商的回复格式编码分片编号、权威节点和分布集合。
void CDir::encode_dirstat(bufferlist& bl, const session_info_t& info, const DirStat& ds) {
  // 支持新回复格式时加版本封装，旧客户端直接读取相同顺序的字段。
  if (info.has_feature(CEPHFS_FEATURE_REPLY_ENCODING)) {
    ENCODE_START(1, 1, bl);
    encode(ds.frag, bl);
    encode(ds.auth, bl);
    encode(ds.dist, bl);
    ENCODE_FINISH(bl);
  }
  else {
    encode(ds.frag, bl);
    encode(ds.auth, bl);
    encode(ds.dist, bl);
  }
}

/********************************
 * AUTHORITY
 */

/*
 * if dir_auth.first == parent, auth is same as inode.
 * unless .second != unknown, in which case that sticks.
 */
// 解析实际权威，只有独立子树根才使用本片显式记录。
mds_authority_t CDir::authority() const
{
  if (is_subtree_root()) 
    return dir_auth;
  else
    // 普通分片沿目录 inode 继承权威。
    return inode->authority();
}

/** is_subtree_root()
 * true if this is an auth delegation point.  
 * that is, dir_auth != default (parent,unknown)
 *
 * some key observations:
 *  if i am auth:
 *    - any region bound will be an export, or frozen.
 *
 * note that this DOES heed dir_auth.pending
 */
/*
bool CDir::is_subtree_root()
{
  if (dir_auth == CDIR_AUTH_DEFAULT) {
    //dout(10) << "is_subtree_root false " << dir_auth << " != " << CDIR_AUTH_DEFAULT
    //<< " on " << ino() << dendl;
    return false;
  } else {
    //dout(10) << "is_subtree_root true " << dir_auth << " != " << CDIR_AUTH_DEFAULT
    //<< " on " << ino() << dendl;
    return true;
  }
}
*/

/** contains(x)
 * true if we are x, or an ancestor of x
 */
// 沿投影父链检查包含关系，考虑尚未应用的重命名。
bool CDir::contains(CDir *x)
{
  while (1) {
    // 分片自身也属于检查范围。
    if (x == this)
      return true;
    // 逐级向上，走到无父目录的位置仍未命中才返回否。
    x = x->get_inode()->get_projected_parent_dir();
    if (x == 0)
      return false;    
  }
}

// 按复制策略和活动节点数判断是否还有扩展副本的空间。
bool CDir::can_rep() const
{
  // 尚未启用复制时允许进入复制流程。
  if (!is_rep()) 
    return true;

  unsigned mds_num = mdcache->mds->get_mds_map()->get_num_mds(MDSMap::STATE_ACTIVE);
  // 从活动节点数扣除自身，再和已有副本数比较。
  if ((mds_num - 1) > get_replicas().size()) 
    return true;
  
  return false;
}


/** set_dir_auth
 */
// 切换权威边界时配对修正父 inode 引用并恢复等待权威归一的请求。
void CDir::set_dir_auth(const mds_authority_t &a)
{ 
  dout(10) << "setting dir_auth=" << a
	   << " from " << dir_auth
	   << " on " << *this << dendl;
  
  // 覆盖前保存旧边界和双权威状态，用于判断本次发生的转换。
  bool was_subtree = is_subtree_root();
  bool was_ambiguous = dir_auth.second >= 0;

  // set it.
  dir_auth = a;

  // new subtree root?
  // 成为独立子树根后不再通过父 inode 维持单片冻结约束。
  if (!was_subtree && is_subtree_root()) {
    dout(10) << " new subtree root, adjusting auth_pins" << dendl;

    // 已参与树冻结时只允许正在冻结的根在此建立边界。
    if (freeze_tree_state) {
      // only by CDir::_freeze_tree()
      ceph_assert(is_freezing_tree_root());
    }

    // 同一目录的多个分片可以分别成为子树根。
    inode->num_subtree_roots++;   
    
    // unpin parent of frozen dir/tree?
    // 只有本地权威 inode 才需要调整冻结所持的父级引用。
    if (inode->is_auth()) {
      ceph_assert(!is_frozen_tree_root());
      // 原来因单片冻结取得的父权威引用现在可以释放。
      if (is_frozen_dir())
	inode->auth_unpin(this);
    }
  } 
  // 取消子树根身份后恢复对父层级的依赖。
  if (was_subtree && !is_subtree_root()) {
    dout(10) << " old subtree root, adjusting auth_pins" << dendl;

    inode->num_subtree_roots--;

    // pin parent of frozen dir/tree?
    // 变回继承权威的分片后，按目录 inode 的本地身份决定是否补取引用。
    if (inode->is_auth()) {
      ceph_assert(!is_frozen_tree_root());
      // 仍在单片冻结中就补回父权威引用，防止上层提前冻结。
      if (is_frozen_dir())
	inode->auth_pin(this);
    }
  }

  // newly single auth?
  // 只有从双权威变为单一权威才重新调度等待者。
  if (was_ambiguous && dir_auth.second == CDIR_AUTH_UNKNOWN) {
    MDSContext::vec ls;
    // 先摘出该边界上的等待者，再由 MDS 重新派发。
    take_waiting(WAIT_SINGLEAUTH, ls);
    mdcache->mds->queue_waiters(ls);
  }
}

/*****************************************
 * AUTH PINS and FREEZING
 *
 * the basic plan is that auth_pins only exist in auth regions, and they
 * prevent a freeze (and subsequent auth change).  
 *
 * however, we also need to prevent a parent from freezing if a child is frozen.
 * for that reason, the parent inode of a frozen directory is auth_pinned.
 *
 * the oddity is when the frozen directory is a subtree root.  if that's the case,
 * the parent inode isn't frozen.  which means that when subtree authority is adjusted
 * at the bounds, inodes for any frozen bound directories need to get auth_pins at that
 * time.
 *
 */

// 记录阻止权威迁移的直接引用，调用者负责事先判断能否进入。
void CDir::auth_pin(void *by) 
{
  // 多个权威引用共用一个缓存驻留引用。
  if (auth_pins == 0)
    get(PIN_AUTHPIN);
  auth_pins++;

#ifdef MDS_AUTHPIN_SET
  auth_pin_set.insert(by);
#endif

  dout(10) << "auth_pin by " << by << " on " << *this << " count now " << auth_pins << dendl;

  // 已加入冻结树后，新增引用还要计入整树排空条件。
  if (freeze_tree_state)
    freeze_tree_state->auth_pins += 1;
}

// 归还一次直接权威引用，并检查是否解除最后一个冻结阻碍。
void CDir::auth_unpin(void *by) 
{
  auth_pins--;

#ifdef MDS_AUTHPIN_SET
  {
    auto it = auth_pin_set.find(by);
    ceph_assert(it != auth_pin_set.end());
    auth_pin_set.erase(it);
  }
#endif
  // 最后一次归还时才撤销缓存驻留引用。
  if (auth_pins == 0)
    put(PIN_AUTHPIN);

  dout(10) << "auth_unpin by " << by << " on " << *this << " count now " << auth_pins << dendl;
  ceph_assert(auth_pins >= 0);

  // 先更新整树计数，再判定树根能否结束等待。
  if (freeze_tree_state)
    freeze_tree_state->auth_pins -= 1;

  // 减计数的分片也可能正等待单片冻结。
  maybe_finish_freeze();  // pending freeze?
}

// 汇入或扣除从目录项传来的嵌套权威引用。
void CDir::adjust_nested_auth_pins(int dirinc, void *by)
{
  ceph_assert(dirinc);
  // 增量带符号，迁出与迁入在各自所属分片记账。
  dir_auth_pins += dirinc;
  
  dout(15) << __func__ << " " << dirinc << " on " << *this
	   << " by " << by << " count now "
	   << auth_pins << "/" << dir_auth_pins << dendl;
  ceph_assert(dir_auth_pins >= 0);

  // 树冻结同时统计直接引用和嵌套引用。
  if (freeze_tree_state)
    freeze_tree_state->auth_pins += dirinc;

  // 只有减少引用才可能满足冻结门槛。
  if (dirinc < 0)
    maybe_finish_freeze();  // pending freeze?
}

#ifdef MDS_VERIFY_FRAGSTAT
void CDir::verify_fragstat()
{
  ceph_assert(is_complete());
  if (inode->is_stray())
    return;

  frag_info_t c;
  memset(&c, 0, sizeof(c));

  for (auto it = items.begin();
       it != items.end();
       ++it) {
    CDentry *dn = it->second;
    if (dn->is_null())
      continue;
    
    dout(10) << " " << *dn << dendl;
    if (dn->is_primary())
      dout(10) << "     " << *dn->inode << dendl;

    if (dn->is_primary()) {
      if (dn->inode->is_dir())
	c.nsubdirs++;
      else
	c.nfiles++;
    }
    if (dn->is_remote()) {
      if (dn->get_remote_d_type() == DT_DIR)
	c.nsubdirs++;
      else
	c.nfiles++;
    }
  }

  if (c.nsubdirs != fnode->fragstat.nsubdirs ||
      c.nfiles != fnode->fragstat.nfiles) {
    dout(0) << "verify_fragstat failed " << fnode->fragstat << " on " << *this << dendl;
    dout(0) << "               i count " << c << dendl;
    ceph_abort();
  } else {
    dout(0) << "verify_fragstat ok " << fnode->fragstat << " on " << *this << dendl;
  }
}
#endif

/*****************************************************************************
 * FREEZING
 */

// FREEZE TREE

// 广度优先访问本片下的嵌套分片，由回调决定是否继续深入。
void CDir::_walk_tree(std::function<bool(CDir*)> callback)
{
  deque<CDir*> dfq;
  // 起点本身只负责展开，回调作用于发现的后代。
  dfq.push_back(this);

  while (!dfq.empty()) {
    CDir *dir = dfq.front();
    dfq.pop_front();

    // 逐个展开主链接指向的子目录，不沿远程链接跨入其他路径。
    for (auto& p : *dir) {
      CDentry *dn = p.second;
      if (!dn->get_linkage()->is_primary())
	continue;
      CInode *in = dn->get_linkage()->get_inode();
      // 普通文件没有可继续遍历的目录分片。
      if (!in->is_dir())
	continue;

      // 只取已打开且并非独立子树根的分片。
      auto&& dfv = in->get_nested_dirfrags();
      for (auto& dir : dfv) {
	auto ret = callback(dir);
	// 回调返回假时剪掉这一支，不影响同层其他分片。
	if (ret)
	  dfq.push_back(dir);
      }
    }
  }
}

// 为整棵树建立共享冻结状态，排空除发起者之外的权威引用。
bool CDir::freeze_tree()
{
  // 禁止在已有冻结或冻结请求上再次启动。
  ceph_assert(!is_frozen());
  ceph_assert(!is_freezing());
  ceph_assert(!freeze_tree_state);

  // 保留发起者自己的引用，等待期间以剩余一个为完成门槛。
  auth_pin(this);

  // Travese the subtree to mark dirfrags as 'freezing' (set freeze_tree_state)
  // and to accumulate auth pins and record total count in freeze_tree_state.
  // when auth unpin an 'freezing' object, the counter in freeze_tree_state also
  // gets decreased. Subtree become 'frozen' when the counter reaches zero.
  // 先把根的直接和嵌套引用纳入同一计数。
  freeze_tree_state = std::make_shared<freeze_tree_state_t>(this);
  freeze_tree_state->auth_pins += get_auth_pins() + get_dir_auth_pins();
  // 让 Locker 使持有本片权威引用的锁缓存失效，推动引用归还。
  if (!lock_caches_with_auth_pins.empty())
    mdcache->mds->locker->invalidate_lock_caches(this);

  // 遍历嵌套分片，逐片加入共享状态并累计尚未归还的引用。
  _walk_tree([this](CDir *dir) {
      // 已有冻结状态的分支不再加入本次遍历，以免覆盖其共享计数。
      if (dir->freeze_tree_state)
	return false;
      // 先接入共享状态，随后锁缓存释放的引用才能从树总数扣除。
      dir->freeze_tree_state = freeze_tree_state;
      freeze_tree_state->auth_pins += dir->get_auth_pins() + dir->get_dir_auth_pins();
      // 子分片的锁缓存也可能阻碍整棵树冻结。
      if (!dir->lock_caches_with_auth_pins.empty())
	mdcache->mds->locker->invalidate_lock_caches(dir);
      return true;
    }
  );

  // 排除自身引用后已满足条件就同步完成并释放发起引用。
  if (is_freezeable(true)) {
    _freeze_tree();
    auth_unpin(this);
    return true;
  } else {
    // 否则保留引用和等待状态，后续减引用时再检查。
    state_set(STATE_FREEZINGTREE);
    ++num_freezing_trees;
    dout(10) << "freeze_tree waiting " << *this << dendl;
    return false;
  }
}

// 落实树冻结，为权威树建立明确边界并固定根分片。
void CDir::_freeze_tree()
{
  dout(10) << __func__ << " " << *this << dendl;
  ceph_assert(is_freezeable(true));

  // 权威路径已在准备阶段建好共享状态，副本在这里补建。
  if (freeze_tree_state) {
    ceph_assert(is_auth());
  } else {
    ceph_assert(!is_auth());
    freeze_tree_state = std::make_shared<freeze_tree_state_t>(this);
  }
  // 让共享该状态的所有分片同时看到冻结完成。
  freeze_tree_state->frozen = true;

  // 权威方负责调整子树映射，副本只同步冻结状态。
  if (is_auth()) {
    mds_authority_t auth;
    bool was_subtree = is_subtree_root();
    // 已有独立边界时沿用其权威记录。
    if (was_subtree) {
      auth = get_dir_auth();
    } else {
      // temporarily prevent parent subtree from becoming frozen.
      // 临时固定目录 inode，避免建立新边界期间上层树先冻结。
      inode->auth_pin(this);
      // create new subtree
      auth = authority();
    }

    // 把不共享本次冻结状态的后代隔到独立边界之外。
    _walk_tree([this, &auth] (CDir *dir) {
	if (dir->freeze_tree_state != freeze_tree_state) {
	  // 沿用原权威并停止下探，避免冻结根的权威变化传入该分支。
	  mdcache->adjust_subtree_auth(dir, auth);
	  return false;
	}
	return true;
      }
    );

    // 起始权威必须唯一，把同一 rank 写入两槽作为冻结期间的双权威标记。
    ceph_assert(auth.first >= 0);
    ceph_assert(auth.second == CDIR_AUTH_UNKNOWN);
    auth.second = auth.first;
    // 调整子树边界完成后即可撤销父层临时引用。
    mdcache->adjust_subtree_auth(this, auth);
    if (!was_subtree)
      inode->auth_unpin(this);
  } else {
    // importing subtree ?
    // 副本不调整权威映射，只向嵌套分片传播共享冻结状态。
    _walk_tree([this] (CDir *dir) {
	ceph_assert(!dir->freeze_tree_state);
	dir->freeze_tree_state = freeze_tree_state;
	return true;
      }
    );
  }

  // twiddle state
  // 仅异步等待过的根需要扣减冻结中计数。
  if (state_test(STATE_FREEZINGTREE)) {
    state_clear(STATE_FREEZINGTREE);
    --num_freezing_trees;
  }

  // 发布已冻结根状态并持有驻留引用直到解冻。
  state_set(STATE_FROZENTREE);
  ++num_frozen_trees;
  get(PIN_FROZEN);
}

// 解除已冻结的树，或撤销尚在等待引用排空的冻结请求。
void CDir::unfreeze_tree()
{
  dout(10) << __func__ << " " << *this << dendl;

  MDSContext::vec unfreeze_waiters;
  // 根不在遍历回调范围内，先单独收集其解冻等待者。
  take_waiting(WAIT_UNFREEZE, unfreeze_waiters);

  // 取消排空和正常解冻都需要解除同一范围内的共享状态。
  if (freeze_tree_state) {
    _walk_tree([this, &unfreeze_waiters](CDir *dir) {
	// 不越过其他冻结树的边界，避免唤醒仍受阻的请求。
	if (dir->freeze_tree_state != freeze_tree_state)
	  return false;
	// 后代脱离共享状态后再取出它们的等待者。
	dir->freeze_tree_state.reset();
	dir->take_waiting(WAIT_UNFREEZE, unfreeze_waiters);
	return true;
      }
    );
  }

  // 已完成冻结时撤销根标志、全局计数和驻留引用。
  if (state_test(STATE_FROZENTREE)) {
    // frozen.  unfreeze.
    state_clear(STATE_FROZENTREE);
    --num_frozen_trees;

    // 释放冻结期间保留根对象的引用，等待者仍由本次解冻统一调度。
    put(PIN_FROZEN);

    // 权威根还要把临时双权威标记恢复为单一权威。
    if (is_auth()) {
      // must be subtree
      ceph_assert(is_subtree_root());
      // for debug purpose, caller should ensure 'dir_auth.second == dir_auth.first'
      mds_authority_t auth = get_dir_auth();
      ceph_assert(auth.first >= 0);
      // 两个槽应仍指向同一节点，清空第二槽才解除歧义。
      ceph_assert(auth.second == auth.first);
      auth.second = CDIR_AUTH_UNKNOWN;
      // 恢复单一权威后由缓存更新边界并处理依赖该变化的等待者。
      mdcache->adjust_subtree_auth(this, auth);
    }
    freeze_tree_state.reset();
  } else {
    // 尚未冻结就被取消时撤销排空状态，不走已冻结的释放路径。
    ceph_assert(state_test(STATE_FREEZINGTREE));

    // freezing.  stop it.
    state_clear(STATE_FREEZINGTREE);
    --num_freezing_trees;
    freeze_tree_state.reset();

    // 等待冻结完成的调用者收到失败，发起者自己的引用也要归还。
    finish_waiting(WAIT_FROZEN, -1);
    auth_unpin(this);
  }

  // 等待解冻的请求在两种路径下均可重新调度。
  mdcache->mds->queue_waiters(unfreeze_waiters);
}

// 重命名移出冻结范围时，从旧树扣除迁出分支的引用。
void CDir::adjust_freeze_after_rename(CDir *dir)
{
  // 只有原来共享本次冻结状态的对象需要调整。
  if (!freeze_tree_state || dir->freeze_tree_state != freeze_tree_state)
    return;
  CDir *newdir = dir->get_inode()->get_parent_dir();
  // 仍在原树内移动时共享计数和等待关系不变。
  if (newdir == this || newdir->freeze_tree_state == freeze_tree_state)
    return;

  // 仅在冻结尚未完成且旧路径仍持有嵌套引用时允许移出。
  ceph_assert(!freeze_tree_state->frozen);
  ceph_assert(get_dir_auth_pins() > 0);

  MDSContext::vec unfreeze_waiters;

  // 仅解绑属于原树的分片，遇到独立冻结状态停止深入。
  auto unfreeze = [this, &unfreeze_waiters](CDir *dir) {
    if (dir->freeze_tree_state != freeze_tree_state)
      return false;
    // 每个迁出分片扣除自身的直接与嵌套引用。
    int dec = dir->get_auth_pins() + dir->get_dir_auth_pins();
    // shouldn't become zero because srcdn of rename was auth pinned 
    // 原树至少还保留发起冻结的引用。
    ceph_assert(freeze_tree_state->auth_pins > dec);
    freeze_tree_state->auth_pins -= dec;
    // 解除关联后收集迁出分片上等待解冻的请求。
    dir->freeze_tree_state.reset();
    dir->take_waiting(WAIT_UNFREEZE, unfreeze_waiters);
    return true;
  };

  // 先解绑迁出根，再遍历不含根的嵌套分片。
  unfreeze(dir);
  dir->_walk_tree(unfreeze);

  // 全部分片都已脱离旧树后再调度这些请求。
  mdcache->mds->queue_waiters(unfreeze_waiters);
}

// 判断新操作能否取得权威引用，失败时可返回具体阻塞原因。
bool CDir::can_auth_pin(int *err_ret) const
{
  int err;
  // 本地非权威时无权接纳新的权威操作。
  if (!is_auth()) {
    dout(20) << __func__ << ": error - no auth" << dendl;
    err = ERR_NOT_AUTH;
  // 单片冻结或排空统一报告分片调整冲突。
  } else if (is_freezing_dir() || is_frozen_dir()) {
    dout(20) << __func__ << ": error - fragmenting dir ("
	     << (is_freezing_dir() ? "freezing" : "frozen")
	     << ")" << dendl;
    err = ERR_FRAGMENTING_DIR;
  } else {
    // 树冻结通过共享状态判断，后代不必自己带根标志。
    auto p = is_freezing_or_frozen_tree();
    if (p.first) {
      dout(20) << __func__ << ": error - exporting tree" << dendl;
      err = ERR_EXPORTING_TREE;
    // 已冻结和正在冻结都阻止新引用进入该树。
    } else if (p.second) {
      dout(20) << __func__ << ": error - exporting tree" << dendl;
      err = ERR_EXPORTING_TREE;
    } else {
      dout(20) << __func__ << ": auth!" << dendl;
      err = 0;
    }
  }
  // 只在失败且调用者要求原因时写入输出参数。
  if (err && err_ret)
    *err_ret = err;
  return !err;
}

// 借助 inode 解冻通知重新触发分片的冻结条件检查。
class C_Dir_AuthUnpin : public CDirContext {
  public:
  explicit C_Dir_AuthUnpin(CDir *d) : CDirContext(d) {}
  // 无论通知结果如何都归还以目录 inode 为来源的临时引用。
  void finish(int r) override {
    dir->auth_unpin(dir->get_inode());
  }
};

// 在权威引用减少后分别尝试完成单片冻结和整树冻结。
void CDir::maybe_finish_freeze()
{
  // 仍有嵌套引用时当前分片尚不能完成排空。
  if (dir_auth_pins != 0)
    return;

  // we can freeze the _dir_ even with nested pins...
  // 当前分片的单片冻结与所属树的冻结分别检查。
  if (state_test(STATE_FREEZINGDIR)) {
    // 嵌套引用已归零，直接引用只剩发起者时就完成单片冻结。
    if (auth_pins == 1) {
      _freeze_dir();
      auth_unpin(this);
      // 冻结状态已经可见，等待者恢复后可以执行依赖冻结的操作。
      finish_waiting(WAIT_FROZEN);
    }
  }

  // 该分片还可能参与一棵共享冻结树。
  if (freeze_tree_state) {
    // 树已冻结或剩余引用数不为一时，暂不推进。
    if (freeze_tree_state->frozen ||
	freeze_tree_state->auth_pins != 1)
      return;

    // 最后一次减引用可能发生在后代，由共享状态找到根来收尾。
    if (freeze_tree_state->dir != this) {
      freeze_tree_state->dir->maybe_finish_freeze();
      return;
    }

    ceph_assert(state_test(STATE_FREEZINGTREE));

    // 非独立根还要等所属目录 inode 解冻。
    if (!is_subtree_root() && inode->is_frozen()) {
      dout(10) << __func__ << " !subtree root and frozen inode, waiting for unfreeze on " << inode << dendl;
      // retake an auth_pin...
      // 先增加临时引用，防止等待通知期间重复进入完成路径。
      auth_pin(inode);
      // and release it when the parent inode unfreezes
      // 回调归还该引用时会再次检查整树条件。
      inode->add_waiter(WAIT_UNFREEZE, new C_Dir_AuthUnpin(this));
      return;
    }

    // 先建立冻结边界，再归还发起引用并排队通知。
    _freeze_tree();
    auth_unpin(this);
    // 树根完成状态转换后才通知发起迁移等操作的等待者。
    finish_waiting(WAIT_FROZEN);
  }
}



// FREEZE DIR

// 发起仅针对当前分片的冻结，返回是否当场完成。
bool CDir::freeze_dir()
{
  ceph_assert(!is_frozen());
  ceph_assert(!is_freezing());
  
  // 用自身权威引用维持冻结请求的生命周期。
  auth_pin(this);
  // 检查时扣除刚取得的发起引用，满足条件即可同步完成。
  if (is_freezeable_dir(true)) {
    _freeze_dir();
    auth_unpin(this);
    return true;
  } else {
    // 在请求锁缓存退出前发布排空状态，供减引用路径识别正在等待的冻结。
    state_set(STATE_FREEZINGDIR);
    if (!lock_caches_with_auth_pins.empty())
      // 使占用本片权威引用的锁缓存失效，等待引用实际归还。
      mdcache->mds->locker->invalidate_lock_caches(this);
    dout(10) << "freeze_dir + wait " << *this << dendl;
    return false;
  } 
}

// 将单片置为已冻结，也用于重分片时直接建立新片状态。
void CDir::_freeze_dir()
{
  dout(10) << __func__ << " " << *this << dendl;
  //assert(is_freezeable_dir(true));
  // not always true during split because the original fragment may have frozen a while
  // ago and we're just now getting around to breaking it up.

  // 用冻结驻留引用承接排空阶段的保护。
  state_clear(STATE_FREEZINGDIR);
  state_set(STATE_FROZENDIR);
  get(PIN_FROZEN);

  // 非独立的权威分片在冻结期间还要阻止所属 inode 的权威迁移。
  if (is_auth() && !is_subtree_root())
    inode->auth_pin(this);  // auth_pin for duration of freeze
}


// 解除单片冻结，区分正常解冻和取消未完成请求。
void CDir::unfreeze_dir()
{
  dout(10) << __func__ << " " << *this << dendl;

  // 已冻结分片释放驻留引用并按当前边界归还父引用。
  if (state_test(STATE_FROZENDIR)) {
    state_clear(STATE_FROZENDIR);
    put(PIN_FROZEN);

    // unpin  (may => FREEZEABLE)   FIXME: is this order good?
    // 依据解冻时的权威边界配对释放，冻结期间边界可能已经改变。
    if (is_auth() && !is_subtree_root())
      inode->auth_unpin(this);

    // 约束解除后恢复因无法取得权威引用而挂起的操作。
    finish_waiting(WAIT_UNFREEZE);
  } else {
    // 尚在排空时取消，等待冻结成功的一方必须得到失败。
    finish_waiting(WAIT_FROZEN, -1);

    // still freezing. stop.
    ceph_assert(state_test(STATE_FREEZINGDIR));
    // 先撤销冻结中标志再归还发起引用，避免再次触发冻结。
    state_clear(STATE_FREEZINGDIR);
    auth_unpin(this);
    
    // 即使冻结未完成，原先等待解冻的请求也可以重试。
    finish_waiting(WAIT_UNFREEZE);
  }
}

// 解除一次锁缓存对本片子 inode 冻结的抑制。
void CDir::enable_frozen_inode()
{
  ceph_assert(frozen_inode_suppressed > 0);
  // 只有最后一个抑制者退出时才重新尝试完成各 inode 的冻结。
  if (--frozen_inode_suppressed == 0) {
    for (auto p = freezing_inodes.begin(); !p.end(); ) {
      CInode *in = *p;
      // 完成冻结可能摘掉当前挂钩，调用前先推进迭代器。
      ++p;
      ceph_assert(in->is_freezing_inode());
      // 每个 inode 仍需自行核对其余冻结条件。
      in->maybe_finish_freeze_inode();
    }
  }
}

/**
 * Slightly less complete than operator<<, because this is intended
 * for identifying a directory and its state rather than for dumping
 * debug output.
 */
void CDir::dump(Formatter *f, int flags) const
{
  ceph_assert(f != NULL);
  if (flags & DUMP_PATH) {
    f->dump_stream("path") << get_path();
  }
  if (flags & DUMP_DIRFRAG) {
    f->dump_stream("dirfrag") << dirfrag();
  }
  if (flags & DUMP_SNAPID_FIRST) {
    f->dump_int("snapid_first", first);
  }
  if (flags & DUMP_VERSIONS) {
    f->dump_stream("projected_version") << get_projected_version();
    f->dump_stream("version") << get_version();
    f->dump_stream("committing_version") << get_committing_version();
    f->dump_stream("committed_version") << get_committed_version();
  }
  if (flags & DUMP_REP) {
    f->dump_bool("is_rep", is_rep());
  }
  if (flags & DUMP_DIR_AUTH) {
    if (get_dir_auth() != CDIR_AUTH_DEFAULT) {
      if (get_dir_auth().second == CDIR_AUTH_UNKNOWN) {
        f->dump_stream("dir_auth") << get_dir_auth().first;
      } else {
        f->dump_stream("dir_auth") << get_dir_auth();
      }
    } else {
      f->dump_string("dir_auth", "");
    }
  }
  if (flags & DUMP_STATES) {
    f->open_array_section("states");
    MDSCacheObject::dump_states(f);
    if (state_test(CDir::STATE_COMPLETE)) f->dump_string("state", "complete");
    if (state_test(CDir::STATE_FREEZINGTREE)) f->dump_string("state", "freezingtree");
    if (state_test(CDir::STATE_FROZENTREE)) f->dump_string("state", "frozentree");
    if (state_test(CDir::STATE_FROZENDIR)) f->dump_string("state", "frozendir");
    if (state_test(CDir::STATE_FREEZINGDIR)) f->dump_string("state", "freezingdir");
    if (state_test(CDir::STATE_EXPORTBOUND)) f->dump_string("state", "exportbound");
    if (state_test(CDir::STATE_IMPORTBOUND)) f->dump_string("state", "importbound");
    if (state_test(CDir::STATE_BADFRAG)) f->dump_string("state", "badfrag");
    f->close_section();
  }
  if (flags & DUMP_MDS_CACHE_OBJECT) {
    MDSCacheObject::dump(f);
  }
  if (flags & DUMP_ITEMS) {
    f->open_array_section("dentries");
    for (auto &p : items) {
      CDentry *dn = p.second;
      f->open_object_section("dentry");
      dn->dump(f);
      f->close_section();
    }
    f->close_section();
  }
}

void CDir::dump_load(Formatter *f)
{
  f->dump_stream("path") << get_path();
  f->dump_stream("dirfrag") << dirfrag();

  f->open_object_section("pop_me");
  pop_me.dump(f);
  f->close_section();

  f->open_object_section("pop_nested");
  pop_nested.dump(f);
  f->close_section();

  f->open_object_section("pop_auth_subtree");
  pop_auth_subtree.dump(f);
  f->close_section();

  f->open_object_section("pop_auth_subtree_nested");
  pop_auth_subtree_nested.dump(f);
  f->close_section();
}

/****** Scrub Stuff *******/

void CDir::scrub_info_create() const
{
  ceph_assert(!scrub_infop);

  // break out of const-land to set up implicit initial state
  CDir *me = const_cast<CDir*>(this);
  const auto& pf = me->get_projected_fnode();

  std::unique_ptr<scrub_info_t> si(new scrub_info_t());

  si->last_recursive.version = pf->recursive_scrub_version;
  si->last_recursive.time = pf->recursive_scrub_stamp;

  si->last_local.version = pf->localized_scrub_version;
  si->last_local.time = pf->localized_scrub_stamp;

  me->scrub_infop.swap(si);
}

void CDir::scrub_initialize(const ScrubHeaderRef& header)
{
  ceph_assert(header);
  // FIXME: weird implicit construction, is someone else meant
  // to be calling scrub_info_create first?
  scrub_info();
  scrub_infop->directory_scrubbing = true;
  scrub_infop->header = header;
  header->inc_num_pending();
}

void CDir::scrub_aborted() {
  dout(20) << __func__ << dendl;
  ceph_assert(scrub_is_in_progress());

  scrub_infop->last_scrub_dirty = false;
  scrub_infop->directory_scrubbing = false;
  scrub_infop->header->dec_num_pending();
  scrub_infop.reset();
}

void CDir::scrub_finished()
{
  dout(20) << __func__ << dendl;
  ceph_assert(scrub_is_in_progress());

  scrub_infop->last_local.time = ceph_clock_now();
  scrub_infop->last_local.version = get_version();
  if (scrub_infop->header->get_recursive())
    scrub_infop->last_recursive = scrub_infop->last_local;

  scrub_infop->last_scrub_dirty = true;

  scrub_infop->directory_scrubbing = false;
  scrub_infop->header->dec_num_pending();
}

void CDir::scrub_maybe_delete_info()
{
  if (scrub_infop &&
      !scrub_infop->directory_scrubbing &&
      !scrub_infop->last_scrub_dirty)
    scrub_infop.reset();
}

bool CDir::scrub_local()
{
  ceph_assert(is_complete());
  bool good = check_rstats(true);
  if (!good && scrub_infop->header->get_repair()) {
    mdcache->repair_dirfrag_stats(this);
    scrub_infop->header->set_repaired();
    good = true;
    mdcache->mds->damage_table.remove_dentry_damage_entry(this);
  }
  return good;
}

/* XXX: Return string containing only final 10 components of the path. This
 * shortened path is to be used usually for only logging. This prevents the
 * unnecessary generation of full version of a very long path (imagine a path
 * with 2000 components) from inode because not only repeatedly printing long
 * path in logs is unnecessary and unreadable but more importantly because it
 * is an expensive process (since it's done for more or less individual log
 * entries).
 */
std::string CDir::get_trimmed_path() const
{
  std::string path;
  get_inode()->make_trimmed_path_string(path, true);
  return path;
}

std::string CDir::get_path(bool trim_path) const
{
  std::string path;
  get_inode()->make_path_string(path, true);
  return path;
}

// 用快速阈值筛选可能需要立即拆分的目录分片。
bool CDir::should_split_fast() const
{
  // Max size a fragment can be before trigger fast splitting
  auto&& balancer = mdcache->mds->balancer;
  auto split_size = balancer->get_bal_split_size();
  auto fragment_fast_factor = balancer->get_bal_fragment_fast_factor();
  // 普通拆分项数乘快速拆分系数，得到本轮比较上限。
  int64_t fast_limit = split_size * fragment_fast_factor;

  // Fast path: the sum of accounted size and null dentries does not
  // exceed threshold: we definitely are not over it.
  // 即使计入所有当前空项也未超限，就跳过逐项扫描。
  if (get_frag_size() + get_num_head_null() <= fast_limit) {
    return false;
  }

  // Fast path: the accounted size of the frag exceeds threshold: we
  // definitely are over it
  // 投影直接统计本身已超限时立即返回。
  if (get_frag_size() > fast_limit) {
    return true;
  }

  int64_t effective_size = 0;

  // 落在两种快速判断之间时逐项检查投影链接。
  for (const auto &p : items) {
    const CDentry *dn = p.second;
    // 此处遍历整个索引，历史版本的非空投影也计入阈值。
    if (!dn->get_projected_linkage()->is_null()) {
      effective_size++;

      if (effective_size > fast_limit) [[unlikely]]
	return true;
    }
  }

  return false;
}

// 结合分片层级、临时分布策略和项数判断是否允许合并。
bool CDir::should_merge() const
{
  // 未拆分的根片没有可再合并的上一级。
  if (get_frag() == frag_t())
    return false;

  // 临时分散策略要求合并后仍满足最少哈希位数。
  if (inode->is_ephemeral_dist()) {
    unsigned min_frag_bits = mdcache->get_ephemeral_dist_frag_bits();
    if (min_frag_bits > 0 && get_frag().bits() < min_frag_bits + 1)
      return false;
  }

  // 当前投影规模加历史实项数严格小于合并阈值才入选。
  uint64_t merge_size = mdcache->mds->balancer->get_bal_merge_size();
  uint64_t items = get_frag_size() + get_num_snap_items();
  return items < merge_size;
}

MEMPOOL_DEFINE_OBJECT_FACTORY(CDir, co_dir, mds_co);
MEMPOOL_DEFINE_OBJECT_FACTORY(CDir::scrub_info_t, scrub_info_t, mds_co)
