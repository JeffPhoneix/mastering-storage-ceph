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

#include "Locker.h"
#include "cephfs_features.h" // for CEPHFS_FEATURE_*
#include "MDCache.h"
#include "CDir.h"
#include "CDentry.h"
#include "CInode.h"
#include "common/config.h"
#include "common/debug.h"
#include "events/EOpen.h"
#include "events/EUpdate.h"
#include "MDBalancer.h"
#include "MDCache.h"
#include "MDLog.h"
#include "MDSRank.h"
#include "MDSMap.h"
#include "RetryMessage.h"
#include "RetryRequest.h"
#include "SimpleLock.h"
#include "SnapClient.h"
#include "SnapRealm.h"
#include "messages/MClientCaps.h"
#include "messages/MClientCapRelease.h"
#include "messages/MClientLease.h"
#include "messages/MClientReply.h"
#include "messages/MClientRequest.h"
#include "messages/MLock.h"
#include "messages/MInodeFileCaps.h"
#include "messages/MMDSPeerRequest.h"
#include "Migrator.h"
#include "msg/Messenger.h"
#include "osdc/Objecter.h"

#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_context g_ceph_context
#define dout_prefix _prefix(_dout, mds)

using namespace std;

static ostream& _prefix(std::ostream *_dout, MDSRank *mds) {
  return *_dout << "mds." << mds->get_nodeid() << ".locker ";
}


// 普通等待回调通过所属 Locker 找回执行请求的 MDS。
class LockerContext : public MDSContext {
protected:
  // 借用调度器，回调本身不延长其生命期。
  Locker *locker;
  // 向上下文基类提供回调所在的 rank。
  MDSRank *get_mds() override
  {
    return locker->mds;
  }

public:
  // 构造时排除没有调度目标的回调。
  explicit LockerContext(Locker *locker_) : locker(locker_) {
    ceph_assert(locker != NULL);
  }
};

// 日志正常完成时，逐条和批量回调都在持有 mds_lock 时进入派生类的 finish。
class LockerLogContext : public MDSLogContextBase {
protected:
  // 借用发起方，日志回调只负责保留各自的变更和目标对象。
  Locker *locker;
  // 日志上下文从同一 rank 取得执行环境。
  MDSRank *get_mds() override
  {
    return locker->mds;
  }

public:
  // 日志完成时必须仍能定位发起方。
  explicit LockerLogContext(Locker *locker_) : locker(locker_) {
    ceph_assert(locker != NULL);
  }
};

// 用对象内嵌的链表节点分别跟踪撤权和快照回写。
Locker::Locker(MDSRank *m, MDCache *c) :
  revoking_caps(member_offset(Capability, item_revoking_caps)),
  need_snapflush_inodes(member_offset(CInode, item_to_flush)),
  mds(m), mdcache(c) {}

// out of line: caps_waiting_for_snap holds refs to MClientCaps, which is
// only forward declared in Locker.h
// 两个服务指针由外部管理，析构不接管它们。
Locker::~Locker() = default;

// 按协议消息类型分派，普通元数据请求由 Server 直接调用取锁接口。
void Locker::dispatch(const cref_t<Message> &m)
{

  switch (m->get_type()) {
    // inter-mds locking
  case MSG_MDS_LOCK:
    // MDS 间的状态迁移和确认共用锁消息。
    handle_lock(ref_cast<MLock>(m));
    break;
    // inter-mds caps
  case MSG_MDS_INODEFILECAPS:
    // 副本把本地客户端所需的文件能力汇总给权威端。
    handle_inode_file_caps(ref_cast<MInodeFileCaps>(m));
    break;
    // client sync
  case CEPH_MSG_CLIENT_CAPS:
    // 单条能力消息还可能带脏元数据或快照回写。
    handle_client_caps(ref_cast<MClientCaps>(m));
    break;
  case CEPH_MSG_CLIENT_CAPRELEASE:
    // 批量归还逐项核验能力身份与序号。
    handle_client_cap_release(ref_cast<MClientCapRelease>(m));
    break;
  case CEPH_MSG_CLIENT_LEASE:
    // 目录项租约有独立的续期和撤销协议。
    handle_client_lease(ref_cast<MClientLease>(m));
    break;
  // 未知类型说明上层路由与这里的协议集合不一致。
  default:
    derr << "locker unknown message " << m->get_type() << dendl;
    ceph_abort_msg("locker unknown message");
  }
}

// 周期推进分散更新和快照回写，同时检查超时未归还的能力。
void Locker::tick()
{
  scatter_tick();
  caps_tick();
}

/*
 * locks vs rejoin
 *
 * 
 *
 */

// 将不带状态数据的动作逐一发给父对象的副本。
void Locker::send_lock_message(SimpleLock *lock, int msg)
{
  for (const auto &it : lock->get_parent()->get_replicas()) {
    // 降级时跳过还没进入重新加入阶段的 rank。
    if (mds->is_cluster_degraded() &&
	mds->mdsmap->get_state(it.first) < MDSMap::STATE_REJOIN)
      continue;
    // 每个目标单独构造消息，携带本端编号供对方应答。
    auto m = make_message<MLock>(lock, msg, mds->get_nodeid());
    mds->send_message_mds(m, it.first);
  }
}

// 将同一份锁保护的数据随动作发往各副本。
void Locker::send_lock_message(SimpleLock *lock, int msg, const bufferlist &data)
{
  for (const auto &it : lock->get_parent()->get_replicas()) {
    // 恢复阶段沿用无载荷广播的接收门槛。
    if (mds->is_cluster_degraded() &&
	mds->mdsmap->get_state(it.first) < MDSMap::STATE_REJOIN)
      continue;
    auto m = make_message<MLock>(lock, msg, mds->get_nodeid());
    // 先挂上编码后的状态，接收端据此更新本地副本。
    m->set_data(data);
    mds->send_message_mds(m, it.first);
  }
}

// 沿投影父链保护快照视图，按需查找最近的继承布局。
bool Locker::try_rdlock_snap_layout(CInode *in, const MDRequestRef& mdr,
				    int n, bool want_layout)
{
  dout(10) << __func__ << " " << *mdr << " " << *in << dendl;
  // rdlock ancestor snaps
  inodeno_t root;
  // 起点深度为零，每跨过一个父目录再加一。
  int depth = -1;
  bool found_locked = false;
  bool found_layout = false;
  bool dropped_locks = false;
  std::string_view err;

  // 请求只有一个目录布局槽，只有第零条路径能填它。
  ceph_assert(!want_layout || n == 0);

  client_t client = mdr->get_client();

  CInode *t = in;
  while (true) {
    ++depth;

    // 遇到请求已保护的祖先后，后续仍要向上计算根和深度。
    if (!found_locked && mdr->is_rdlocked(&t->snaplock))
      found_locked = true;

    if (!found_locked) {
      // 这里只尝试立即读，不能在持有下层锁时阻塞等祖先。
      if (!t->snaplock.can_rdlock(client)) {
        err = "failed to acquire snap lock"sv;
	// 先登记整笔请求重试，再到公共失败路径退锁。
	t->snaplock.add_waiter(SimpleLock::WAIT_RD, new C_MDS_RetryRequest(mdcache, mdr));
	goto failed;
      }
      // 同时记入锁计数和请求持锁表，方便失败时成批回退。
      t->snaplock.get_rdlock();
      mdr->locks.emplace(&t->snaplock, MutationImpl::LockOp::RDLOCK);
      dout(20) << " got rdlock on " << t->snaplock << " " << *t << dendl;
    }
    // 找到布局后停止加策略锁，快照链仍需走完。
    if (want_layout && !found_layout) {
      if (!mdr->is_rdlocked(&t->policylock)) {
	// 策略正被修改时不能据此决定新对象的布局。
	if (!t->policylock.can_rdlock(client)) {
          err = "failed to acquire policy lock"sv;
	  // 等策略可读后从请求入口重新解析路径。
	  t->policylock.add_waiter(SimpleLock::WAIT_RD, new C_MDS_RetryRequest(mdcache, mdr));
	  goto failed;
	}
	// 策略锁保护接下来读取的投影布局。
	t->policylock.get_rdlock();
	mdr->locks.emplace(&t->policylock, MutationImpl::LockOp::RDLOCK);
	dout(20) << " got rdlock on " << t->policylock << " " << *t << dendl;
      }
      // 从下往上首次命中的显式布局优先。
      if (t->get_projected_inode()->has_layout()) {
	mdr->dir_layout = t->get_projected_inode()->layout;
	found_layout = true;
      }
    }
    // 按尚未提交的父子关系继续，避免混用新旧路径。
    CDentry* pdn = t->get_projected_parent_dn();
    if (!pdn) {
      root = t->ino();
      break;
    }
    t = pdn->get_dir()->get_inode();
  }

  // 只有整条链成功才公布对应路径的根与深度。
  mdr->dir_root[n] = root;
  mdr->dir_depth[n] = depth;
  return true;

failed:
  dout(10) << __func__ << " failed" << dendl;

  mdr->mark_event(err);
  // 放弃已取得的锁和本地权威固定，让阻塞方先完成。
  if (!dropped_locks) {
    drop_locks(mdr.get(), nullptr);
    mdr->drop_local_auth_pins();
  }
  return false;
}

struct MarkEventOnDestruct {
  MDRequestRef mdr;
  std::string_view message;
  bool mark_event;
  MarkEventOnDestruct(const MDRequestRef& _mdr, std::string_view _message) :
      mdr(_mdr),
      message(_message),
      mark_event(true) {}
  ~MarkEventOnDestruct() {
    if (mark_event)
      mdr->mark_event(message);
  }
};

/* If this function returns false, the mdr has been placed
 * on the appropriate wait list */
// 先固定权威归属，再按统一顺序取锁，返回假时调用者必须停止本轮操作。
bool Locker::acquire_locks(const MDRequestRef& mdr,
			   MutationImpl::LockOpVec& lov,
			   CInode* auth_pin_freeze,
			   bool auth_pin_nonblocking,
                           bool skip_quiesce)
{
  dout(10) << "acquire_locks " << *mdr << dendl;
  dout(20) << " lov = " << lov << dendl;
  if (auth_pin_freeze) {
    dout(20) << " auth_pin_freeze = " << *auth_pin_freeze << dendl;
  }
  dout(20) << " auth_pin_nonblocking=" << auth_pin_nonblocking << dendl;

  MarkEventOnDestruct marker(mdr, "failed to acquire_locks");

  client_t client = mdr->get_client();

  // 同一对象的多个锁只需固定一次，冻结目标即使没有锁也要纳入。
  std::set<MDSCacheObject*> mustpin;
  if (auth_pin_freeze)
    mustpin.insert(auth_pin_freeze);

  // xlocks
  // 允许跳过静默检查的请求不会被自动补入静默写锁。
  bool need_quiescelock = !skip_quiesce;
  // 按下标遍历，因为补入版本锁等操作会改变向量。
  for (size_t i = 0; i < lov.size(); ++i) {
    auto& p = lov[i];
    SimpleLock *lock = p.lock;
    MDSCacheObject *object = lock->get_parent();
    auto t = lock->get_type();

    if (p.is_xlock()) {
      // 降级期间限制主请求新取快照或策略独占锁，排除排队重放的请求。
      if ((lock->get_type() == CEPH_LOCK_ISNAP ||
	   lock->get_type() == CEPH_LOCK_IPOLICY) &&
	  mds->is_cluster_degraded() &&
	  mdr->is_leader() &&
	  !mdr->is_queued_for_replay()) {
	// waiting for recovering mds, to guarantee replayed requests and mksnap/setlayout
	// get processed in proper order.
	bool wait = false;
	if (object->is_auth()) {
	  // 本端有权威且尚未持锁时，逐个检查副本能否参与。
	  if (!mdr->is_xlocked(lock)) {
	    set<mds_rank_t> ls;
	    object->list_replicas(ls);
	    for (auto m : ls) {
	      if (mds->mdsmap->get_state(m) < MDSMap::STATE_ACTIVE) {
		wait = true;
		break;
	      }
	    }
	  }
	} else {
	  // if the lock is the latest locked one, it's possible that peer mds got the lock
	  // while there are recovering mds.
	  // 在副本上，尚未取得或最后取得的这把独占锁都可能需要等待。
	  if (!mdr->is_xlocked(lock) || mdr->is_last_locked(lock))
	    wait = true;
	}
	if (wait) {
	  dout(10) << " must xlock " << *lock << " " << *object
		   << ", waiting for cluster recovered" << dendl;
	  // 等集群恢复前释放已有锁和本地固定，重试时重新判断归属。
	  drop_locks(mdr.get(), NULL);
	  mdr->drop_local_auth_pins();
	  mds->wait_for_cluster_recovered(new C_MDS_RetryRequest(mdcache, mdr));
	  return false;
	}
      }

      dout(20) << " must xlock " << *lock << " " << *object << dendl;

      // only take the authpin for the quiesce lock on the auth
      // 副本上的静默锁只在本地协调，无须向权威端申请固定。
      if (lock->get_type() != CEPH_LOCK_IQUIESCE || object->is_auth()) {
        mustpin.insert(object);
      }

      // augment xlock with a versionlock?
      // 目录项的版本由权威端串行管理。
      if (lock->get_type() == CEPH_LOCK_DN) {
	CDentry *dn = static_cast<CDentry*>(object);
	if (!dn->is_auth())
	  continue;
	// 主请求允许版本写锁并存，参与方用独占锁隔离可回滚的修改。
	if (mdr->is_leader()) {
	  // leader.  wrlock versionlock so we can pipeline dentry updates to journal.
	  lov.add_wrlock(&dn->versionlock, i + 1);
	} else {
	  // peer.  exclusively lock the dentry version (i.e. block other journal updates).
	  // this makes rollback safe.
	  lov.add_xlock(&dn->versionlock, i + 1);
	}
      }
      if (is_inode_lock(t)) {
        switch (t) {
          // 版本锁与静默锁自身不再递归补锁。
          case CEPH_LOCK_IVERSION:
          case CEPH_LOCK_IQUIESCE:
            break;
          default:
            CInode* in = static_cast<CInode*>(object);
            // 首次遇到关联能力的锁时加静默写锁，和静默操作的独占锁互斥。
            if (need_quiescelock && (lock->get_cap_shift() > 0)) {
              dout(20) << "need shared quiesce lock for " << p << " on " << SimpleLock::get_lock_type_name(t) << " of " << in << dendl;
              need_quiescelock = false;
              CInode *in = static_cast<CInode*>(object);
              lov.add_wrlock(&in->quiescelock, i + 1);
            }
	    // 副本跳过本地版本保护，由权威端安排版本顺序。
	    if (!in->is_auth())
	      continue;
	    // inode version lock?
	    // 主端可流水更新版本，参与端需要独占到事务结果确定。
	    if (mdr->is_leader()) {
	      // leader.  wrlock versionlock so we can pipeline inode updates to journal.
	      lov.add_wrlock(&in->versionlock, i + 1);
	    } else {
	      // peer.  exclusively lock the inode version (i.e. block other journal updates).
	      // this makes rollback safe.
	      lov.add_xlock(&in->versionlock, i + 1);
	    }
            break;
        }
      }
    } else if (p.is_wrlock()) {
      dout(20) << " must wrlock " << *lock << " " << *object << dendl;
      // 本地写锁无需触发跨节点状态切换。
      if (!lock->is_locallock()) {
        // 固定锁状态时按独占客户端身份判定能否写入。
        client_t _client = p.is_state_pin() ? lock->get_excl_client() : client;
        if (object->is_auth()) {
	  mustpin.insert(object);
        // 副本若需申请分散写，先固定权威端，参与请求已由主端代办。
        } else if (!object->is_auth() &&
		   !lock->can_wrlock(_client) &&  // we might have to request a scatter
		   !mdr->is_peer()) {           // if we are peer (remote_wrlock), the leader already authpinned
	  dout(15) << " will also auth_pin " << *object
		   << " in case we need to request a scatter" << dendl;
	  mustpin.insert(object);
        }
        // 写入同样要与静默互斥，本轮只自动补一次。
        if (need_quiescelock && (lock->get_cap_shift() > 0)) {
          dout(20) << "need shared quiesce lock for " << p << " on " << SimpleLock::get_lock_type_name(t) << " of " << object << dendl;
          need_quiescelock = false;
          CInode *in = static_cast<CInode*>(object);
          lov.add_wrlock(&in->quiescelock, i + 1);
        }
      }
    // 远端写锁要跨消息等待，必须先稳定对象归属。
    } else if (p.is_remote_wrlock()) {
      dout(20) << " must remote_wrlock on mds." << p.wrlock_target << " "
	       << *lock << " " << *object << dendl;
      mustpin.insert(object);
      // 即使写锁由对端取得，本地也要参加静默协调。
      if (need_quiescelock && (lock->get_cap_shift() > 0)) {
        dout(20) << "need shared quiesce lock for " << p << " on " << SimpleLock::get_lock_type_name(t) << " of " << object << dendl;
        need_quiescelock = false;
        CInode *in = static_cast<CInode*>(object);
        lov.add_wrlock(&in->quiescelock, i + 1);
      }
    } else if (p.is_rdlock()) {
      dout(20) << " must rdlock " << *lock << " " << *object << dendl;
      ceph_assert(!lock->is_locallock());
      // 权威端读锁需要固定对象，副本只在可能向外请求读权时固定。
      if (object->is_auth()) {
	mustpin.insert(object);
      } else if (!object->is_auth() &&
		 !lock->can_rdlock(client)) {      // we might have to request an rdlock
	dout(15) << " will also auth_pin " << *object
		 << " in case we need to request a rdlock" << dendl;
	mustpin.insert(object);
      }
    } else {
      ceph_assert(0 == "locker unknown lock operation");
    }
  }

  // 合并同一锁的多种需求，按统一顺序避免请求交叉等待。
  lov.sort_and_merge();
 
  // AUTH PINS
  // 远端按 rank 分组，每个目标收到一份对象集合。
  map<mds_rank_t, set<MDSCacheObject*> > mustpin_remote;  // mds -> (object set)
  
  // can i auth pin them all now?
  marker.message = "failed to authpin local pins";
  for (const auto &p : mustpin) {
    MDSCacheObject *object = p;

    dout(10) << " must authpin " << *object << dendl;

    // 普通固定可以复用，冻结要求还需匹配之前冻结的 inode。
    if (mdr->is_auth_pinned(object)) {
      if (object != (MDSCacheObject*)auth_pin_freeze)
	continue;
      if (mdr->more()->is_remote_frozen_authpin) {
	if (mdr->more()->rename_inode == auth_pin_freeze)
	  continue;
	// unfreeze auth pin for the wrong inode
	// 保留旧权威端的分组，即使该组这次没有新增对象。
	mustpin_remote[mdr->more()->rename_inode->authority().first].size();
      }
    }
    
    if (!object->is_auth()) {
      if (mdr->lock_cache) { // debug
	ceph_assert(mdr->lock_cache->opcode == CEPH_MDS_OP_UNLINK);
	CDentry *dn = mdr->dn[0].back();
	ceph_assert(dn->get_projected_linkage()->is_remote());
      }

      // 迁移期间无法选定唯一接收方，先退出缓存并让出已有资源。
      if (object->is_ambiguous_auth()) {
	// wait
	dout(10) << " ambiguous auth, waiting to authpin " << *object << dendl;
	mdr->disable_lock_cache();
	drop_locks(mdr.get());
	mdr->drop_local_auth_pins();
	marker.message = "waiting for single auth, object is being migrated";
	// 归属唯一后从请求入口重算所需对象。
	object->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, new C_MDS_RetryRequest(mdcache, mdr));
	return false;
      }
      // 这里只收集目标，所有本地检查完成后才发消息。
      mustpin_remote[object->authority().first].insert(object);
      continue;
    }
    int err = 0;
    // 先检查整组能否固定，避免只固定一半就阻塞在冻结上。
    if (!object->can_auth_pin(&err)) {
      if (mdr->lock_cache) {
	CDir *dir;
	// 从投影父目录或目录项所属分片判断是否落在缓存覆盖范围。
	if (CInode *in = dynamic_cast<CInode*>(object)) {
	  ceph_assert(!in->is_frozen_inode() && !in->is_frozen_auth_pin());
	  dir = in->get_projected_parent_dir();
	} else if (CDentry *dn = dynamic_cast<CDentry*>(object)) {
	  dir = dn->get_dir();
	} else {
	  ceph_abort_msg("unknown type of lock parent");
	}
	// 同一缓存目录已有保护，允许继续本轮固定流程。
	if (dir->get_inode() == mdr->lock_cache->get_dir_inode()) {
	  // forcibly auth pin if there is lock cache on parent dir
	  continue;
	}

	{ // debug
	  ceph_assert(mdr->lock_cache->opcode == CEPH_MDS_OP_UNLINK);
	  CDentry *dn = mdr->dn[0].back();
	  ceph_assert(dn->get_projected_linkage()->is_remote());
	}
      }

      // wait
      // 不能借用缓存时释放锁和本地固定，避免妨碍冻结结束。
      mdr->disable_lock_cache();
      drop_locks(mdr.get());
      mdr->drop_local_auth_pins();
      // 本地固定失败且不允许阻塞时，置 aborted 返回，不登记解冻重试。
      if (auth_pin_nonblocking) {
	dout(10) << " can't auth_pin (freezing?) " << *object << ", nonblocking" << dendl;
	mdr->aborted = true;
	return false;
      }
      if (err == MDSCacheObject::ERR_EXPORTING_TREE) {
	marker.message = "failed to authpin, subtree is being exported";
      } else if (err == MDSCacheObject::ERR_FRAGMENTING_DIR) {
	marker.message = "failed to authpin, dir is being fragmented";
      } else if (err == MDSCacheObject::ERR_EXPORTING_INODE) {
	marker.message = "failed to authpin, inode is being exported";
      }
      dout(10) << " can't auth_pin (freezing?), waiting to authpin " << *object << dendl;
      if (CDentry* dn = dynamic_cast<CDentry*>(object)) {
        dout(10) << " can't auth_pin dir: " << *dn->get_dir() << dendl;
      }
      // 阻塞调用等解冻后再从头申请。
      object->add_waiter(MDSCacheObject::WAIT_UNFREEZE, new C_MDS_RetryRequest(mdcache, mdr));

      // 仍持远端固定时，把潜在的跨节点等待反馈给冻结方。
      if (mdr->is_any_remote_auth_pin())
	notify_freeze_waiter(object);

      return false;
    }
  }

  // ok, grab local auth pins
  // 全部检查通过后，只给尚未固定的本地权威对象加引用。
  for (const auto& p : mustpin) {
    MDSCacheObject *object = p;
    if (mdr->is_auth_pinned(object)) {
      dout(10) << " already auth_pinned " << *object << dendl;
    } else if (object->is_auth()) {
      dout(10) << " auth_pinning " << *object << dendl;
      mdr->auth_pin(object);
    }
  }

  // request remote auth_pins
  // 还有远端固定需求时，本轮不会进入真正取锁阶段。
  if (!mustpin_remote.empty()) {
    marker.message = "requesting remote authpins";
    // 同一目标已持有的固定也要带上，避免对端按新集合误删。
    for (const auto& p : mdr->object_states) {
      if (p.second.remote_auth_pinned == MDS_RANK_NONE)
	continue;
      ceph_assert(p.second.remote_auth_pinned == p.first->authority().first);
      auto q = mustpin_remote.find(p.second.remote_auth_pinned);
      if (q != mustpin_remote.end())
	q->second.insert(p.first);
    }

    for (auto& p : mustpin_remote) {
      dout(10) << "requesting remote auth_pins from mds." << p.first << dendl;

      // wait for active auth
      // 对端尚不能处理请求时，已有在途应答也能驱动下一轮重试。
      if (mds->is_cluster_degraded() &&
	  !mds->mdsmap->is_clientreplay_or_active_or_stopping(p.first)) {
	dout(10) << " mds." << p.first << " is not active" << dendl;
	if (mdr->more()->waiting_on_peer.empty())
	  mds->wait_for_active_peer(p.first, new C_MDS_RetryRequest(mdcache, mdr));
	return false;
      }
      
      // 用请求号和尝试次数关联这轮跨节点操作。
      auto req = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt,
						MMDSPeerRequest::OP_AUTHPIN);
      for (auto& o : p.second) {
	dout(10) << " req remote auth_pin of " << *o << dendl;
	MDSCacheObjectInfo info;
	// 发送可跨节点定位的对象信息，本地另持引用防止等待中被淘汰。
	o->set_object_info(info);
	req->get_authpins().push_back(info);
	// 单独指出还要求冻结权威固定的对象。
	if (o == auth_pin_freeze)
	  o->set_object_info(req->get_authpin_freeze());
	mdr->pin(o);
      }
      // 非阻塞请求要求立即反馈，已有锁的阻塞请求要求通知阻塞状态。
      if (auth_pin_nonblocking)
	req->mark_nonblocking();
      else if (!mdr->locks.empty())
	req->mark_notify_blocking();

      mds->send_message_mds(req, p.first);

      // put in waiting list
      // 阻塞通知让主端禁用缓存并退锁，最终应答才移除该 rank，收齐后再分派请求。
      auto ret = mdr->more()->waiting_on_peer.insert(p.first);
      ceph_assert(ret.second);
    }
    return false;
  }

  // caps i'll need to issue
  // 收集撤销旧取锁尝试后需要重新授权的 inode。
  set<CInode*> issue_set;
  bool result = false;

  // acquire locks.
  // make sure they match currently acquired locks.
  // 重试沿用已经满足的锁，按合并后的顺序补齐其余部分。
  for (const auto& p : lov) {
    auto lock = p.lock;
    auto t = lock->get_type();
    if (p.is_xlock()) {
      if (mdr->is_xlocked(lock)) {
	dout(10) << " already xlocked " << *lock << " " << *lock->get_parent() << dendl;
	continue;
      }
      // 取锁目标改变时先撤掉旧目标的过渡状态。
      if (mdr->locking && lock != mdr->locking)
	cancel_locking(mdr.get(), &issue_set);
      if (!xlock_start(lock, mdr)) {
        // 静默冲突要额外释放祖先锁，以免阻塞快照创建。
        if (t == CEPH_LOCK_IQUIESCE) {
          handle_quiesce_failure(mdr, marker.message);
        } else {
          marker.message = "failed to xlock, waiting";
        }
	goto out;
      }
      dout(10) << " got xlock on " << *lock << " " << *lock->get_parent() << dendl;
    } else if (p.is_wrlock() || p.is_remote_wrlock()) {
      auto it = mdr->locks.find(lock);
      // 同一项可兼有本地和远端写需求，先确认远端部分。
      if (p.is_remote_wrlock()) {
	if (it != mdr->locks.end() && it->is_remote_wrlock()) {
	  dout(10) << " already remote_wrlocked " << *lock << " " << *lock->get_parent() << dendl;
	} else {
	  if (mdr->locking && lock != mdr->locking)
	    cancel_locking(mdr.get(), &issue_set);
	  marker.message = "waiting for remote wrlocks";
	  // 对端未就绪时等激活，否则等写锁确认，重入后再检查本地部分。
	  remote_wrlock_start(lock, p.wrlock_target, mdr);
          marker.message = "failed to wrlock, dropping remote wrlock and waiting";
	  goto out;
	}
      }
      if (p.is_wrlock()) {
	if (it != mdr->locks.end() && it->is_wrlock()) {
	  dout(10) << " already wrlocked " << *lock << " " << *lock->get_parent() << dendl;
	  continue;
	}
	// 固定状态的操作借用独占者身份检查兼容性。
	client_t _client = p.is_state_pin() ? lock->get_excl_client() : client;
	if (p.is_remote_wrlock()) {
	  // nowait if we have already gotten remote wrlock
          ceph_assert(t != CEPH_LOCK_IQUIESCE);
	  // 两端必须同时可写，本地失败时归还远端锁并重新申请。
	  if (!wrlock_try(lock, mdr, _client)) {
	    // can't take the wrlock because the scatter lock is gathering. need to
	    // release the remote wrlock, so that the gathering process can finish.
	    ceph_assert(it != mdr->locks.end());
	    remote_wrlock_finish(it, mdr.get());
	    remote_wrlock_start(lock, p.wrlock_target, mdr);
	    goto out;
	  }
	} else {
	  // 普通写锁可以由状态机登记等待，静默冲突另作整组回退。
	  if (!wrlock_start(p, mdr)) {
	    ceph_assert(!p.is_remote_wrlock());
            if (t == CEPH_LOCK_IQUIESCE) {
              handle_quiesce_failure(mdr, marker.message);
            } else {
	      marker.message = "failed to wrlock, waiting";
            }
	    goto out;
	  }
	}
	dout(10) << " got wrlock on " << *lock << " " << *lock->get_parent() << dendl;
      }
    } else {
      if (mdr->is_rdlocked(lock)) {
	dout(10) << " already rdlocked " << *lock << " " << *lock->get_parent() << dendl;
	continue;
      }

      ceph_assert(mdr->is_leader());
      // 重加入留下的恢复标记会阻止普通请求读取未恢复的数据。
      if (lock->needs_recover()) {
	if (mds->is_cluster_degraded()) {
	  if (!mdr->is_queued_for_replay()) {
	    // see comments in SimpleLock::set_state_rejoin() and
	    // ScatterLock::encode_state_for_rejoin()
	    // 释放持锁等集群恢复，排队重放的请求不走这条等待路径。
	    drop_locks(mdr.get());
	    mds->wait_for_cluster_recovered(new C_MDS_RetryRequest(mdcache, mdr));
	    dout(10) << " rejoin recovering " << *lock << " " << *lock->get_parent()
		     << ", waiting for cluster recovered" << dendl;
	    marker.message = "rejoin recovering lock, waiting for cluster recovered";
	    return false;
	  }
	} else {
	  // 集群已恢复时就地清掉过期标记。
	  lock->clear_need_recover();
	}
      }

      // 读锁启动失败时等待已由下层安排。
      if (!rdlock_start(lock, mdr)) {
        ceph_assert(t != CEPH_LOCK_IQUIESCE); // rdlock is undefined for LocalLock
        marker.message = "failed to rdlock, waiting";
	goto out;
      }
      dout(10) << " got rdlock on " << *lock << " " << *lock->get_parent() << dendl;
    }
  }

  // 全部锁就绪才记录本轮操作的 MDS 时间。
  mdr->set_mds_stamp(ceph_clock_now());
  result = true;
  marker.message = "acquired locks";

 out:
  // 即使本轮中途等待，也要处理撤锁留下的能力变更。
  issue_caps_set(issue_set);
  return result;
}

/* Dropping *all* locks here is necessary so parent directory
 * snap/layout/quiesce locks are unlocked for a future mksnap.  This is the
 * primary purpose of the new quiescelock. An op, e.g. getattr, cannot block
 * waiting for another lock held by quiesce_inode, e.g. filelock,
 * which will prevent a mksnap on a subvolume inode (because getattr will
 * already have gotten parent snaplocks, see Locker::try_rdlock_snap_layout).
 */

// 静默锁冲突时连父目录快照锁也要让出，打断与创建快照的循环等待。
void Locker::handle_quiesce_failure(const MDRequestRef& mdr, std::string_view& marker)
{
  dout(10) << " failed to acquire quiesce lock; dropping all locks" << dendl;
  marker = "failed to acquire quiesce lock"sv;
  // 先结束对端参与，再释放本地锁和权威固定。
  request_drop_locks(mdr);
  mdr->drop_local_auth_pins();
}

// 按参与 rank 结束远端请求，同时去掉本地持锁表中的远端部分。
void Locker::request_drop_remote_locks(const MDRequestRef& mdr)
{
  // 没有扩展请求状态就没有参与方需要通知。
  if (!mdr->has_more())
    return;

  // clean up peers
  //  (will implicitly drop remote dn pins)
  for (set<mds_rank_t>::iterator p = mdr->more()->peers.begin();
       p != mdr->more()->peers.end();
       ++p) {
    auto r = make_message<MMDSPeerRequest>(mdr->reqid, mdr->attempt,
					    MMDSPeerRequest::OP_FINISH);

    // 已进入提交阶段的请求即使被终止也不再要求对端回滚。
    if (mdr->killed && !mdr->committing) {
      r->mark_abort();
    // 源目录项权威端需要接收此次导入对应的导出信息。
    } else if (mdr->more()->srcdn_auth_mds == *p &&
	       mdr->more()->inode_import.length() > 0) {
      // information about rename imported caps
      r->inode_export = std::move(mdr->more()->inode_import);
    }

    mds->send_message_mds(r, *p);
  }

  /* strip foreign xlocks out of lock lists, since the OP_FINISH drops them
   * implicitly. Note that we don't call the finishers -- there shouldn't
   * be any on a remote lock and the request finish wakes up all
   * the waiters anyway! */

  // 对端收到结束消息会隐式退锁，本地不能再逐把发解锁请求。
  for (auto it = mdr->locks.begin(); it != mdr->locks.end(); ) {
    SimpleLock *lock = it->lock;
    if (!lock->is_locallock() && it->is_xlock() && !lock->get_parent()->is_auth()) {
      dout(10) << "request_drop_remote_locks forgetting lock " << *lock
	       << " on " << lock->get_parent() << dendl;
      // 撤掉副本上代表远端独占权的引用。
      lock->put_xlock();
      mdr->locks.erase(it++);
    } else if (it->is_remote_wrlock()) {
      dout(10) << "request_drop_remote_locks forgetting remote_wrlock " << *lock
	       << " on mds." << it->wrlock_target << " on " << *lock->get_parent() << dendl;
      // 组合写锁保留本地部分，交给后续本地退锁路径。
      if (it->is_wrlock()) {
	it->clear_remote_wrlock();
	++it;
      } else {
	mdr->locks.erase(it++);
      }
    } else {
      ++it;
    }
  }

  // 清空参与者，防止再次清理时重复通知。
  mdr->more()->peers.clear(); /* we no longer have requests out to them, and
                                * leaving them in can cause double-notifies as
                                * this function can get called more than once */
}

// 结束远端参与后保留本地读锁。
void Locker::request_drop_non_rdlocks(const MDRequestRef& mdr)
{
  // NB: request_drop_remote_locks must be called before the local drop locks
  //     Otherwise, OP_FINISH won't be called and the authpins will stay on the remote objects
  request_drop_remote_locks(mdr);
  drop_non_rdlocks(mdr.get());
}

// 请求结束时先通知参与方，再完整清理本地状态。
void Locker::request_drop_locks(const MDRequestRef& mdr)
{
  // NB: request_drop_remote_locks must be called before the local drop locks
  //     Otherwise, OP_FINISH won't be called and the authpins will stay on the remote objects
  request_drop_remote_locks(mdr);
  drop_locks(mdr.get());
}

// 将持有远端固定的等待计入对应分片或导出树。
void Locker::notify_freeze_waiter(MDSCacheObject *o)
{
  CDir *dir = NULL;
  // 根 inode 没有父目录，目录项则直接归属所在分片。
  if (CInode *in = dynamic_cast<CInode*>(o)) {
    if (!in->is_root())
      dir = in->get_parent_dir();
  } else if (CDentry *dn = dynamic_cast<CDentry*>(o)) {
    dir = dn->get_dir();
  } else {
    dir = dynamic_cast<CDir*>(o);
    ceph_assert(dir);
  }
  if (dir) {
    // 分片冻结和子树冻结分别维护等待计数。
    if (dir->is_freezing_dir())
      mdcache->fragment_freeze_inc_num_waiters(dir);
    if (dir->is_freezing_tree()) {
      // 导出等待按冻结树根归集，不能只记在叶目录。
      while (!dir->is_freezing_tree_root())
	dir = dir->get_parent_dir();
      mdcache->migrator->export_freeze_inc_num_waiters(dir);
    }
  }
}

// 早回复前清除锁对请求的反向引用，退锁时才由 put_xlock 递减独占计数。
void Locker::set_xlocks_done(MutationImpl *mut, bool skip_dentry)
{
  for (const auto &p : mut->locks) {
    if (!p.is_xlock())
      continue;
    MDSCacheObject *obj = p.lock->get_parent();
    ceph_assert(obj->is_auth());
    // 重命名完成时不会另发链接变更通知，保留目录项及其版本锁以免新副本看到投影链接。
    if (skip_dentry &&
	(p.lock->get_type() == CEPH_LOCK_DN || p.lock->get_type() == CEPH_LOCK_DVERSION))
      continue;
    dout(10) << "set_xlocks_done on " << *p.lock << " " << *obj << dendl;
    p.lock->set_xlock_done();
  }
}

// 按持锁模式退锁，合并同一远端的释放通知和同一 inode 的授权需求。
void Locker::_drop_locks(MutationImpl *mut, set<CInode*> *pneed_issue,
			 bool drop_rdlocks)
{
  set<mds_rank_t> peers;

  for (auto it = mut->locks.begin(); it != mut->locks.end(); ) {
    SimpleLock *lock = it->lock;
    MDSCacheObject *obj = lock->get_parent();

    if (it->is_xlock()) {
      // 权威锁和纯本地锁都由本端执行独占结束状态机。
      if (obj->is_auth() || lock->is_locallock()) {
	bool ni = false;
	xlock_finish(it++, mut, &ni);
	if (ni)
	  pneed_issue->insert(static_cast<CInode*>(obj));
      } else {
	ceph_assert(lock->get_sm()->can_remote_xlock);
	// 远端独占权只在本地撤销记录，稍后统一通知权威端。
	peers.insert(obj->authority().first);
	lock->put_xlock();
	mut->locks.erase(it++);
      }
    } else if (it->is_wrlock() || it->is_remote_wrlock()) {
      // 先剥离远端标志，再独立判断是否还有本地写引用。
      if (it->is_remote_wrlock()) {
	peers.insert(it->wrlock_target);
	it->clear_remote_wrlock();
      }
      if (it->is_wrlock()) {
	bool ni = false;
	wrlock_finish(it++, mut, &ni);
	if (ni)
	  pneed_issue->insert(static_cast<CInode*>(obj));
      } else {
	mut->locks.erase(it++);
      }
    // 仅完整清理才递减读引用，部分退锁保留读视图。
    } else if (drop_rdlocks && it->is_rdlock()) {
      bool ni = false;
      rdlock_finish(it++, mut, &ni);
      if (ni)
	pneed_issue->insert(static_cast<CInode*>(obj));
    } else {
      ++it;
    }
  }

  // 完整退锁也要归还请求借用的锁缓存引用。
  if (drop_rdlocks) {
    if (mut->lock_cache) {
      put_lock_cache(mut->lock_cache);
      mut->lock_cache = nullptr;
    }
  }

  // 每个参与方只发一次退锁消息，降级时避开尚未重加入的目标。
  for (set<mds_rank_t>::iterator p = peers.begin(); p != peers.end(); ++p) {
    if (!mds->is_cluster_degraded() ||
	mds->mdsmap->get_state(*p) >= MDSMap::STATE_REJOIN) {
      dout(10) << "_drop_non_rdlocks dropping remote locks on mds." << *p << dendl;
      auto peerreq = make_message<MMDSPeerRequest>(mut->reqid, mut->attempt,
						     MMDSPeerRequest::OP_DROPLOCKS);
      mds->send_message_mds(peerreq, *p);
    }
  }
}

// 撤销尚在争取的锁，区分已预留和仍在收敛的独占状态。
void Locker::cancel_locking(MutationImpl *mut, set<CInode*> *pneed_issue)
{
  SimpleLock *lock = mut->locking;
  ceph_assert(lock);
  dout(10) << "cancel_locking " << *lock << " on " << *mut << dendl;

  if (lock->get_parent()->is_auth()) {
    bool need_issue = false;
    // 预留成功但尚未交给请求时按无客户端的独占结束处理。
    if (lock->get_state() == LOCK_PREXLOCK) {
      _finish_xlock(lock, -1, &need_issue);
    } else if (lock->get_state() == LOCK_LOCK_XLOCK) {
      // 已启动的收敛仍需走完，改为独占完成再检查剩余条件。
      lock->set_state(LOCK_XLOCKDONE);
      eval_gather(lock, true, &need_issue);
    }
    if (need_issue)
      pneed_issue->insert(static_cast<CInode *>(lock->get_parent()));
  }
  // 清除请求对当前取锁目标的跟踪。
  mut->finish_locking(lock);
}

// 完整退锁同时取消未完成的取锁尝试。
void Locker::drop_locks(MutationImpl *mut, set<CInode*> *pneed_issue)
{
  // leftover locks
  set<CInode*> my_need_issue;
  // 调用者没传集合时，由本次调用负责集中重新授权。
  if (!pneed_issue)
    pneed_issue = &my_need_issue;

  // 先撤在途目标，再释放持锁表中的引用。
  if (mut->locking)
    cancel_locking(mut, pneed_issue);
  _drop_locks(mut, pneed_issue, true);

  if (pneed_issue == &my_need_issue)
    issue_caps_set(*pneed_issue);
  // 清除路径和快照等取锁进度，重试不能沿用已经释放的保护。
  mut->locking_state = 0;
}

// 部分退锁仍可把授权工作合并到调用者的集合。
void Locker::drop_non_rdlocks(MutationImpl *mut, set<CInode*> *pneed_issue)
{
  set<CInode*> my_need_issue;
  if (!pneed_issue)
    pneed_issue = &my_need_issue;

  // 保留读锁和缓存引用，释放写与独占部分。
  _drop_locks(mut, pneed_issue, false);

  if (pneed_issue == &my_need_issue)
    issue_caps_set(*pneed_issue);
}

// Server 已发出 unsafe 应答并提交日志，此处只提前释放部分读锁。
void Locker::handle_locks_for_early_reply(MutationImpl *mut)
{
  set<CInode*> need_issue;
  bool nudged = false;

  dout(10) << __func__ << ": " << *mut << dendl;

  for (auto it = mut->locks.begin(); it != mut->locks.end(); ) {
    SimpleLock *lock = it->lock;
    // 首次发起日志刷新后不再重复催刷，仍要逐把检查能否退读锁。
    if (!nudged) {
      /* A request may finally early reply only after another request has
       * triggered an unstable state change. We need to nudge the log now to
       * move things along.
       */
      nudged = nudge_log(lock);
    }
    // 写锁和独占锁留给最终应答路径，标记独占完成并未退锁。
    if (!it->is_rdlock()) {
      ++it;
      continue;
    }
    // make later mksnap/setlayout (at other mds) wait for this unsafe request
    // 保留快照和策略读锁，让其他 rank 的建快照或改布局操作等到本请求清理。
    if (lock->get_type() == CEPH_LOCK_ISNAP ||
	lock->get_type() == CEPH_LOCK_IPOLICY) {
      ++it;
      continue;
    }
    bool ni = false;
    // 释放其余读锁后合并由状态转换产生的能力发放。
    rdlock_finish(it++, mut, &ni);
    if (ni)
      need_issue.insert(static_cast<CInode*>(lock->get_parent()));
  }

  issue_caps_set(need_issue);
}

// 只结束指定锁对应的本地持有模式。
void Locker::drop_lock(MutationImpl* mut, SimpleLock* what)
{
  dout(20) << __func__ << ": " << *what << dendl;

  for (auto it = mut->locks.begin(); it != mut->locks.end(); ++it) {
    auto* lock = it->lock;
    if (lock == what) {
      dout(20) << __func__ << ": found lock " << *lock << dendl;
      bool ni = false;
      // 各模式分别维护引用和等待者，不能只删除持锁记录。
      if (it->is_xlock()) {
        xlock_finish(it, mut, &ni);
      } else if (it->is_wrlock()) {
        wrlock_finish(it, mut, &ni);
      } else if (it->is_rdlock()) {
        rdlock_finish(it, mut, &ni);
      }
      // 此接口没有外部汇总集合，需要就地处理授权变化。
      if (ni) {
        set<CInode*> need_issue;
        need_issue.insert(static_cast<CInode*>(lock->get_parent()));
        issue_caps_set(need_issue);
      }
      return;
    }
  }
  dout(20) << __func__ << ": not found!" << dendl;
}

// 分片解冻前保留目录分片树锁，先让出其他写锁。
void Locker::drop_locks_for_fragment_unfreeze(MutationImpl *mut)
{
  set<CInode*> need_issue;

  for (auto it = mut->locks.begin(); it != mut->locks.end(); ) {
    SimpleLock *lock = it->lock;
    // 分片树仍需保护，交给后续阶段释放。
    if (lock->get_type() == CEPH_LOCK_IDFT) {
      ++it;
      continue;
    }
    bool ni = false;
    // 其他写锁结束后再统一发放受影响的能力。
    wrlock_finish(it++, mut, &ni);
    if (ni)
      need_issue.insert(static_cast<CInode*>(lock->get_parent()));
  }
  issue_caps_set(need_issue);
}

// 最后一个使用者退出后，在等待队列里完成缓存销毁。
class C_MDL_DropCache : public LockerContext {
  // 暂存已脱链但仍持有锁的缓存对象。
  MDLockCache *lock_cache;
public:
  C_MDL_DropCache(Locker *l, MDLockCache *lc) :
    LockerContext(l), lock_cache(lc) { }
  // 先退锁和清理固定，再删除缓存，避免在失效遍历中重入。
  void finish(int r) override {
    locker->drop_locks(lock_cache);
    lock_cache->cleanup();
    delete lock_cache;
  }
};

// 归还一个缓存引用，只有失效且无人使用时才能拆除。
void Locker::put_lock_cache(MDLockCache* lock_cache)
{
  dout(20) << __func__ << ": " << *lock_cache << dendl;

  ceph_assert(lock_cache->ref > 0);
  // 其他请求或能力仍持引用时必须继续保护缓存中的锁。
  if (--lock_cache->ref > 0)
    return;

  ceph_assert(lock_cache->invalidating);

  /* The lock cache is only removed from the cap's list when the cap is removed
   * or the lock cache is finally deleted.
   */
  // 同时断开能力链和锁的反向索引，阻止再次查到旧缓存。
  lock_cache->item_cap_lock_cache.remove_myself();
  lock_cache->detach_locks();

  CInode *diri = lock_cache->get_dir_inode();
  // 只恢复创建时为目标目录各分片禁用的 inode 冻结。
  for (auto dir : lock_cache->auth_pinned_dirfrags) {
    if (dir->get_inode() != diri)
      continue;
    dir->enable_frozen_inode();
  }

  // 延后真正的退锁，当前调用栈仍可能访问缓存。
  mds->queue_waiter(new C_MDL_DropCache(this, lock_cache));
}

// 禁止新的缓存授权，等客户端交还对应权限后再归还能力引用。
void Locker::invalidate_lock_cache(MDLockCache *lock_cache)
{
  dout(15) << __func__ << ": " << *lock_cache << dendl;

  // 只有首次失效才需要从分片索引摘除。
  if (!lock_cache->invalidating) {
    lock_cache->invalidating = true;
    lock_cache->detach_dirfrags();
  }

  Capability *cap = lock_cache->client_cap;
  if (cap) {
    int cap_bit = lock_cache->get_cap_bit();
    // 清除允许位，下一次发放能力时才能要求客户端撤权。
    cap->clear_lock_cache_allowed(cap_bit);
    // 客户端仍可能持有该位，保留引用等确认。
    if (cap->issued() & cap_bit) {
      issue_caps(lock_cache->get_dir_inode(), cap);
    } else {
      cap = nullptr;
    }
  } else {
    /* cap is removed but the lock_cache may not yet be 0 ref */
    // 能力本身已移除，不能继续挂在它的链表上。
    lock_cache->item_cap_lock_cache.remove_myself();
  }
  if (!cap) {
    /* the cap is removed or we lost relevant op rights */
    // 只归还能力持有的那一份引用，已附着的请求各自退锁时再归还。
    if (lock_cache->cap_ref) {
      put_lock_cache(lock_cache);
      lock_cache->cap_ref = false;
    }
    /* N.B.: the lock cache may still be associated with the cap even when
     * invalidated so a new lock cache is not created.
     */
  }
}

// 按客户端仍持有的权限逐个复查目录操作缓存。
void Locker::eval_lock_caches(Capability *cap)
{
  for (auto p = cap->lock_caches.begin(); !p.end(); ) {
    MDLockCache *lock_cache = *p;
    // 失效可能摘掉当前元素，提前移到下一项。
    ++p;
    int cap_bit = lock_cache->get_cap_bit();
    if (!(cap->issued() & cap_bit)) {
      dout(20) << __func__ << ": lost " << ccap_string(cap_bit) << " on " << *lock_cache << dendl;
      invalidate_lock_cache(lock_cache);
    }
  }
}

// ask lock caches to release auth pins
// 逐个解除该目录分片上由缓存维持的固定关联。
void Locker::invalidate_lock_caches(CDir *dir)
{
  dout(10) << "invalidate_lock_caches on " << *dir << dendl;
  auto &lock_caches = dir->lock_caches_with_auth_pins;
  while (!lock_caches.empty()) {
    invalidate_lock_cache(lock_caches.front()->parent);
  }
}

// ask lock caches to release locks
// 只向尚未失效的缓存发起撤权，已在等客户端归还的缓存不重复处理。
void Locker::invalidate_lock_caches(SimpleLock *lock)
{
  dout(10) << "invalidate_lock_caches " << *lock << " on " << *lock->get_parent() << dendl;
  if (lock->is_cached()) {
    auto&& lock_caches = lock->get_active_caches();
    for (auto& lc : lock_caches)
      invalidate_lock_cache(lc);
  }
}

// 把可复用的目录和祖先锁从请求移交给客户端对应的操作缓存。
void Locker::create_lock_cache(const MDRequestRef& mdr, CInode *diri, file_layout_t *dir_layout)
{
  // 已借用缓存的请求无需再次建立。
  if (mdr->lock_cache)
    return;

  client_t client = mdr->get_client();
  int opcode = mdr->client_request->get_op();
  dout(10) << __func__ << ": for client." << client << "/" << ceph_mds_op_name(opcode)<< " on " << *diri << dendl;

  // 只有目录权威端能为这些分片保留长期固定。
  if (!diri->is_auth()) {
    dout(10) << " dir inode is not auth, noop" << dendl;
    return;
  }

  // 跨节点请求结束时对端会释放资源，不能留给下一笔操作。
  if (mdr->has_more() && !mdr->more()->peers.empty()) {
    dout(10) << " there are peers requests for " << *mdr << ", noop" << dendl;
    return;
  }

  // 缓存必须绑定当前客户端在目录上的能力。
  Capability *cap = diri->get_client_cap(client);
  if (!cap) {
    dout(10) << " there is no cap for client." << client << ", noop" << dendl;
    return;
  }

  // 即使旧缓存正在失效，同一操作也不能重复创建。
  for (auto p = cap->lock_caches.begin(); !p.end(); ++p) {
    if ((*p)->opcode == opcode) {
      dout(10) << " lock cache already exists for " << ceph_mds_op_name(opcode) << ", noop" << dendl;
      return;
    }
  }

  // 目录操作对应的能力位必须已经发给客户端。
  int cap_bit = MDLockCache::get_cap_bit_for_lock_cache(opcode);
  if (!(cap->issued() & cap_bit)) {
    dout(10) << " client cap lacks rights for lock cache: " << ccap_string(cap_bit) << dendl;
    return;
  }

  // 沿投影父链划定可复用的祖先集合。
  set<MDSCacheObject*> ancestors;
  for (CInode *in = diri; ; ) {
    CDentry *pdn = in->get_projected_parent_dn();
    if (!pdn)
      break;
    // ancestors.insert(pdn);
    in = pdn->get_dir()->get_inode();
    ancestors.insert(in);
  }

  // 只核对准备延长生命期的对象，跳过请求私有的目标。
  for (auto& p : mdr->object_states) {
    if (p.first != diri && !ancestors.count(p.first))
      continue;
    auto& stat = p.second;
    if (stat.auth_pinned) {
      // 即将冻结的对象不能再被缓存长期固定。
      if (!p.first->can_auth_pin()) {
	dout(10) << " can't auth_pin(freezing?) lock parent " << *p.first << ", noop" << dendl;
	return;
      }
      // 父关系有投影时，新父分片也必须能固定。
      if (CInode *in = dynamic_cast<CInode*>(p.first); in->is_parent_projected()) {
	CDir *dir = in->get_projected_parent_dir();
	if (!dir->can_auth_pin()) {
	  dout(10) << " can't auth_pin(!auth|freezing?) dirfrag " << *dir << ", noop" << dendl;
	  return;
	}
      }
    }
  }

  std::vector<CDir*> dfv;
  dfv.reserve(diri->get_num_dirfrags());

  // 检查目录当前所有分片，任一分片不满足就放弃整份缓存。
  diri->get_dirfrags(dfv);
  for (auto dir : dfv) {
    if (!dir->is_auth() || !dir->can_auth_pin()) {
      dout(10) << " can't auth_pin(!auth|freezing?) dirfrag " << *dir << ", noop" << dendl;
      return;
    }
    // 已开始冻结子 inode 时不能再禁用这项冻结。
    if (dir->is_any_freezing_or_frozen_inode()) {
      dout(10) << " there is freezing/frozen inode in " << *dir << ", noop" << dendl;
      return;
    }
  }

  // 过渡态的锁尚有未完成的协调，不能转交后续请求。
  for (auto& p : mdr->locks) {
    MDSCacheObject *obj = p.lock->get_parent();
    if (obj != diri && !ancestors.count(obj))
      continue;
    if (!p.lock->is_stable()) {
      dout(10) << " unstable " << *p.lock << " on " << *obj << ", noop" << dendl;
      return;
    }
  }

  // 所有前置检查通过后才分配并开放对应能力位。
  auto lock_cache = new MDLockCache(cap, opcode);
  // 保存本次解析的布局，复用时无需再次向上查找。
  if (dir_layout)
    lock_cache->set_dir_layout(*dir_layout);
  cap->set_lock_cache_allowed(lock_cache->get_cap_bit());

  // 逐片固定并禁止冻结子 inode，最后一个引用消失时恢复。
  for (auto dir : dfv) {
    // prevent subtree migration
    lock_cache->auth_pin(dir);
    // prevent frozen inode
    dir->disable_frozen_inode();
  }

  // 将原请求对目录及祖先的保护复制到独立的缓存生命期。
  for (auto& p : mdr->object_states) {
    if (p.first != diri && !ancestors.count(p.first))
      continue;
    auto& stat = p.second;
    // 权威固定与普通防淘汰引用必须按原模式区分。
    if (stat.auth_pinned)
      lock_cache->auth_pin(p.first);
    else
      lock_cache->pin(p.first);

    // 同时收集父分片，便于反向查找受冻结影响的缓存。
    if (CInode *in = dynamic_cast<CInode*>(p.first)) {
      CDentry *pdn = in->get_projected_parent_dn();
      if (pdn)
	dfv.push_back(pdn->get_dir());
    } else if (CDentry *dn = dynamic_cast<CDentry*>(p.first)) {
	dfv.push_back(dn->get_dir());
    } else {
      ceph_assert(0 == "unknown type of lock parent");
    }
  }
  // 把收集到的分片挂入失效索引。
  lock_cache->attach_dirfrags(std::move(dfv));

  // 转移持锁记录时直接从请求擦除，锁引用计数保持不变。
  for (auto it = mdr->locks.begin(); it != mdr->locks.end(); ) {
    MDSCacheObject *obj = it->lock->get_parent();
    if (obj != diri && !ancestors.count(obj)) {
      ++it;
      continue;
    }
    unsigned lock_flag = 0;
    // 只转移目标目录的写锁，祖先写锁仍由本次请求负责。
    if (it->is_wrlock()) {
      // skip wrlocks that were added by MDCache::predirty_journal_parent()
      if (obj == diri)
	lock_flag = MutationImpl::LockOp::WRLOCK;
    } else {
      // 可复用范围内的读锁一起保留。
      ceph_assert(it->is_rdlock());
      lock_flag = MutationImpl::LockOp::RDLOCK;
    }
    if (lock_flag) {
      lock_cache->emplace_lock(it->lock, lock_flag);
      mdr->locks.erase(it++);
    } else {
      ++it;
    }
  }
  // 建立从锁到缓存的反向关联，状态切换时可主动失效。
  lock_cache->attach_locks();

  dout(20) << __func__ << ": created " << *lock_cache << dendl;

  // 本次请求也借用缓存，退锁时归还这份引用。
  mdr->lock_cache = lock_cache;
  lock_cache->ref++; /* for mdr */
}

// 按目录、客户端和操作码查找仍允许附着的缓存。
bool Locker::find_and_attach_lock_cache(const MDRequestRef& mdr, CInode *diri)
{
  // 重入时不能重复增加请求引用。
  if (mdr->lock_cache)
    return true;

  Capability *cap = diri->get_client_cap(mdr->get_client());
  if (!cap)
    return false;

  int opcode = mdr->client_request->get_op();
  for (auto p = cap->lock_caches.begin(); !p.end(); ++p) {
    MDLockCache *lock_cache = *p;
    // 撤权在途时仍可附着，直到能力被移除或缓存放掉 cap_ref。
    if (lock_cache->opcode == opcode && lock_cache->attachable()) {
      dout(10) << "found lock cache " << *lock_cache << " on " << *diri << dendl;
      mdr->lock_cache = lock_cache;
      mdr->lock_cache->ref++; /* for mdr */
      return true;
    }
  }
  return false;
}

// generics

// 判断过渡态能否前进，区分副本确认、权威汇总和最终唤醒。
void Locker::eval_gather(SimpleLock *lock, bool first, bool *pneed_issue, MDSContext::vec *pfinishers)
{
  dout(10) << "eval_gather " << *lock << " on " << *lock->get_parent() << dendl;
  ceph_assert(!lock->is_stable());

  // 后续兼容性检查针对目标状态，部分协议还会改去第二等待阶段。
  int next = lock->get_next_state();

  CInode *in = 0;
  bool caps = lock->get_cap_shift();
  // 目录项锁没有对应的 inode 能力。
  if (lock->get_type() != CEPH_LOCK_DN)
    in = static_cast<CInode *>(lock->get_parent());

  bool need_issue = false;

  int loner_issued = 0, other_issued = 0, xlocker_issued = 0;
  ceph_assert(!caps || in != NULL);
  // 只统计当前版本上该锁管理的能力位，按三种持有者分别判断。
  if (caps && in->is_head()) {
    in->get_caps_issued(&loner_issued, &other_issued, &xlocker_issued,
			lock->get_cap_shift(), lock->get_cap_mask());
    dout(10) << " next state is " << lock->get_state_name(next) 
	     << " issued/allows loner " << gcap_string(loner_issued)
	     << "/" << gcap_string(lock->gcaps_allowed(CAP_LONER, next))
	     << " xlocker " << gcap_string(xlocker_issued)
	     << "/" << gcap_string(lock->gcaps_allowed(CAP_XLOCKER, next))
	     << " other " << gcap_string(other_issued)
	     << "/" << gcap_string(lock->gcaps_allowed(CAP_ANY, next))
	     << dendl;

    // 初次进入收敛时若有越权位，需要主动触发撤回。
    if (first && ((~lock->gcaps_allowed(CAP_ANY, next) & other_issued) ||
		  (~lock->gcaps_allowed(CAP_LONER, next) & loner_issued) ||
		  (~lock->gcaps_allowed(CAP_XLOCKER, next) & xlocker_issued)))
      need_issue = true;
  }

#define IS_TRUE_AND_LT_AUTH(x, auth) (x && ((auth && x <= AUTH) || (!auth && x < AUTH)))
  bool auth = lock->get_parent()->is_auth();
  // 副本确认必须收齐，本地读写、独占和租约也要与目标状态兼容。
  if (!lock->is_gathering() &&
      (IS_TRUE_AND_LT_AUTH(lock->get_sm()->states[next].can_rdlock, auth) || !lock->is_rdlocked()) &&
      (IS_TRUE_AND_LT_AUTH(lock->get_sm()->states[next].can_wrlock, auth) || !lock->is_wrlocked()) &&
      (IS_TRUE_AND_LT_AUTH(lock->get_sm()->states[next].can_xlock, auth) || !lock->is_xlocked()) &&
      (IS_TRUE_AND_LT_AUTH(lock->get_sm()->states[next].can_lease, auth) || !lock->is_leased()) &&
      // 权威端还要等分散回写结束以及三类客户端归还冲突位。
      !(lock->get_parent()->is_auth() && lock->is_flushing()) &&  // i.e. wait for scatter_writebehind!
      (!caps || ((~lock->gcaps_allowed(CAP_ANY, next) & other_issued) == 0 &&
		 (~lock->gcaps_allowed(CAP_LONER, next) & loner_issued) == 0 &&
		 (~lock->gcaps_allowed(CAP_XLOCKER, next) & xlocker_issued) == 0)) &&
      // 第二阶段需要显式协议消息，扫描前状态则由文件恢复推进。
      lock->get_state() != LOCK_SYNC_MIX2 &&  // these states need an explicit trigger from the auth mds
      lock->get_state() != LOCK_MIX_SYNC2 &&
      lock->get_state() != LOCK_PRE_SCAN      // waits for file_recover(), see identify_files_to_recover()
      ) {
    dout(7) << "eval_gather finished gather on " << *lock
	    << " on " << *lock->get_parent() << dendl;

    if (lock->get_sm() == &sm_filelock) {
      ceph_assert(in);
      // 已开始恢复时由恢复完成路径接手，避免重复排队。
      if (in->state_test(CInode::STATE_RECOVERING)) {
	dout(7) << "eval_gather finished gather, but still recovering" << dendl;
	return;
      } else if (in->state_test(CInode::STATE_NEEDSRECOVER)) {
	dout(7) << "eval_gather finished gather, but need to recover" << dendl;
	// 文件状态未核实时先交给缓存恢复队列，不能直接宣布锁稳定。
	mds->mdcache->queue_file_recover(in);
	mds->mdcache->do_file_recover();
	return;
      }
    }

    if (!lock->get_parent()->is_auth()) {
      // replica: tell auth
      mds_rank_t auth = lock->get_parent()->authority().first;

      // 双方正在重加入时让恢复协议协调，避免发送过早的确认。
      if (lock->get_parent()->is_rejoining() &&
	  mds->mdsmap->get_state(auth) == MDSMap::STATE_REJOIN) {
	dout(7) << "eval_gather finished gather, but still rejoining "
		<< *lock->get_parent() << dendl;
	return;
      }

      // 降级时只向已进入重加入阶段的权威端回报。
      if (!mds->is_cluster_degraded() ||
	  mds->mdsmap->get_state(auth) >= MDSMap::STATE_REJOIN) {
	switch (lock->get_state()) {
	case LOCK_SYNC_LOCK:
	  // 同步读者已退出，副本可以确认锁定。
	  mds->send_message_mds(make_message<MLock>(lock, LOCK_AC_LOCKACK, mds->get_nodeid()), auth);
	  break;

	case LOCK_MIX_SYNC:
	  {
	    // 退出分散写时把本地更新随确认传回，等待权威端广播合并结果。
	    auto reply = make_message<MLock>(lock, LOCK_AC_SYNCACK, mds->get_nodeid());
	    lock->encode_locked_state(reply->get_data());
	    mds->send_message_mds(reply, auth);
	    next = LOCK_MIX_SYNC2;
	    // 标记数据在途，发送确认本身不能证明回写完成。
	    (static_cast<ScatterLock *>(lock))->start_flush();
	  }
	  break;

	case LOCK_MIX_SYNC2:
	  (static_cast<ScatterLock *>(lock))->finish_flush();
	  (static_cast<ScatterLock *>(lock))->clear_flushed();

	case LOCK_SYNC_MIX2:
	  // do nothing, we already acked
	  break;
	  
	case LOCK_SYNC_MIX:
	  { 
	    // 同意进入分散写后还要等权威端下发起始数据。
	    auto reply = make_message<MLock>(lock, LOCK_AC_MIXACK, mds->get_nodeid());
	    mds->send_message_mds(reply, auth);
	    next = LOCK_SYNC_MIX2;
	  }
	  break;

	case LOCK_MIX_LOCK:
	  {
	    bufferlist data;
	    // 从分散写转到锁定也必须交出本地更新。
	    lock->encode_locked_state(data);
	    mds->send_message_mds(make_message<MLock>(lock, LOCK_AC_LOCKACK, mds->get_nodeid(), data), auth);
	    (static_cast<ScatterLock *>(lock))->start_flush();
	    // we'll get an AC_LOCKFLUSHED to complete
	  }
	  break;

	default:
	  ceph_abort();
	}
      }
    } else {
      // auth

      // once the first (local) stage of mix->lock gather complete we can
      // gather from replicas
      // 权威端先等本地收敛，再通知各副本停止分散写。
      if (lock->get_state() == LOCK_MIX_LOCK &&
	  lock->get_parent()->is_replicated()) {
	dout(10) << " finished (local) gather for mix->lock, now gathering from replicas" << dendl;
	send_lock_message(lock, LOCK_AC_LOCK);
	// 建立待确认集合，第二阶段避免重复广播。
	lock->init_gather();
	lock->set_state(LOCK_MIX_LOCK2);
	return;
      }

      // 尚未写回的脏状态交给日志回调，完成后重新检查。
      if (lock->is_dirty() && !lock->is_flushed()) {
	scatter_writebehind(static_cast<ScatterLock *>(lock));
	return;
      }
      lock->clear_flushed();
      
      switch (lock->get_state()) {
	// to mixed
      case LOCK_TSYN_MIX:
      case LOCK_SYNC_MIX:
      case LOCK_EXCL_MIX:
      case LOCK_XSYN_MIX:
	// 建立本轮分散更新的起点，再将受保护数据广播给副本。
	in->start_scatter(static_cast<ScatterLock *>(lock));
	if (lock->get_parent()->is_replicated()) {
	  bufferlist softdata;
	  lock->encode_locked_state(softdata);
	  send_lock_message(lock, LOCK_AC_MIX, softdata);
	}
	// 此轮分散请求已经满足，清掉延迟标记。
	(static_cast<ScatterLock *>(lock))->clear_scatter_wanted();
	break;

      case LOCK_XLOCK:
      case LOCK_XLOCKDONE:
	// 独占结束只有转向同步时才需沿用同步广播。
	if (next != LOCK_SYNC)
	  break;
	// fall-thru

	// to sync
      case LOCK_EXCL_SYNC:
      case LOCK_LOCK_SYNC:
      case LOCK_MIX_SYNC:
      case LOCK_XSYN_SYNC:
	if (lock->get_parent()->is_replicated()) {
	  bufferlist softdata;
	  // 把汇总后的状态随同步动作下发，副本据此恢复读视图。
	  lock->encode_locked_state(softdata);
	  send_lock_message(lock, LOCK_AC_SYNC, softdata);
	}
	break;
      case LOCK_XLOCKSNAP:
	if (lock->get_sm() == &sm_filelock) {
	  int pending = lock->gcaps_allowed(CAP_ANY) ||
	                lock->gcaps_allowed(CAP_LONER) ||
			lock->gcaps_allowed(CAP_XLOCKER);
	  int revoke = ~pending & (loner_issued | other_issued | xlocker_issued);

	  // wait for 'Fb' to be revoked
	  // 快照独占锁仍有待收回的缓冲权时继续等待。
	  if (revoke & CEPH_CAP_GBUFFER) {
	    return;
	  }
	}
	break;
      }

    }

    // 前置条件全部满足后才发布目标状态或第二阶段状态。
    lock->set_state(next);
    
    // 只有权威端真正到达稳定态才能解除过渡期间的固定。
    if (lock->get_parent()->is_auth() &&
	lock->is_stable())
      lock->get_parent()->auth_unpin(lock);

    // drop loner before doing waiters
    if (caps &&
	in->is_head() &&
	in->is_auth() &&
	in->get_wanted_loner() != in->get_loner()) {
      dout(10) << "  trying to drop loner" << dendl;
      // 旧独占客户端可以退出时，重新计算各客户端授权。
      if (in->try_drop_loner()) {
	dout(10) << "  dropped loner" << dendl;
	need_issue = true;
      }
    }

    // 批量评估先取走回调，避免中途唤醒的请求改变其他锁。
    if (pfinishers)
      lock->take_waiting(SimpleLock::WAIT_STABLE|SimpleLock::WAIT_WR|SimpleLock::WAIT_RD|SimpleLock::WAIT_XLOCK,
			 *pfinishers);
    else
      lock->finish_waiters(SimpleLock::WAIT_STABLE|SimpleLock::WAIT_WR|SimpleLock::WAIT_RD|SimpleLock::WAIT_XLOCK);
    
    // 当前版本的能力上限可能随锁状态改变。
    if (caps && in->is_head())
      need_issue = true;

    // 刚稳定的权威锁还需检查过渡期间积累的新需求。
    if (lock->get_parent()->is_auth() &&
	lock->is_stable())
      try_eval(lock, &need_issue);
  }

  // 有外层汇总时仅置位，否则就地通知客户端。
  if (need_issue) {
    if (pneed_issue)
      *pneed_issue = true;
    else if (in->is_head())
      issue_caps(in);
  }

}

// 按掩码联合评估 inode 的多把锁，统一完成等待者并重新授权。
bool Locker::eval(CInode *in, int mask, bool caps_imported)
{
  // 导入能力后即使锁没变也要核对已有授权。
  bool need_issue = caps_imported;
  MDSContext::vec finishers;
  
  dout(10) << "eval " << mask << " " << *in << dendl;

  // choose loner?
  if (in->is_auth() && in->is_head()) {
    client_t orig_loner = in->get_loner();
    // 独占客户端的选择影响整组能力，扩大为全量评估。
    if (in->choose_ideal_loner()) {
      dout(10) << "eval set loner: client." << orig_loner << " -> client." << in->get_loner() << dendl;
      need_issue = true;
      mask = -1;
    } else if (in->get_wanted_loner() != in->get_loner()) {
      dout(10) << "eval want loner: client." << in->get_wanted_loner() << " but failed to set it" << dendl;
      mask = -1;
    }
  }

 retry:
  // 文件锁决定数据访问和缓冲权限。
  if (mask & CEPH_LOCK_IFILE)
    eval_any(&in->filelock, &need_issue, &finishers, caps_imported);
  // 属主与权限字段由认证属性锁保护。
  if (mask & CEPH_LOCK_IAUTH)
    eval_any(&in->authlock, &need_issue, &finishers, caps_imported);
  // 链接计数和扩展属性分别按自己的状态推进。
  if (mask & CEPH_LOCK_ILINK)
    eval_any(&in->linklock, &need_issue, &finishers, caps_imported);
  if (mask & CEPH_LOCK_IXATTR)
    eval_any(&in->xattrlock, &need_issue, &finishers, caps_imported);
  // 目录递归统计、文件记录锁和策略可独立触发评估。
  if (mask & CEPH_LOCK_INEST)
    eval_any(&in->nestlock, &need_issue, &finishers, caps_imported);
  if (mask & CEPH_LOCK_IFLOCK)
    eval_any(&in->flocklock, &need_issue, &finishers, caps_imported);
  if (mask & CEPH_LOCK_IPOLICY)
    eval_any(&in->policylock, &need_issue, &finishers, caps_imported);
  // LocalLocks should not be eval'd

  // drop loner?
  // 重新检查旧独占者是否已在本轮收敛中交还冲突能力。
  if (in->is_auth() && in->is_head() && in->get_wanted_loner() != in->get_loner()) {
    if (in->try_drop_loner()) {
      need_issue = true;
      if (in->get_wanted_loner() >= 0) {
	dout(10) << "eval end set loner to client." << in->get_wanted_loner() << dendl;
	// 切换到新独占者后，按新身份重算所有锁。
	bool ok = in->try_set_loner();
	ceph_assert(ok);
	mask = -1;
	goto retry;
      }
    }
  }

  // 所有锁评估完再执行暂存的等待回调。
  finish_contexts(g_ceph_context, finishers);

  // 快照版本不走当前 inode 的能力发放路径。
  if (need_issue && in->is_head())
    issue_caps(in);

  dout(10) << "eval done" << dendl;
  return need_issue;
}

// 等权威归属明确或解冻后，重新按掩码评估对象。
class C_Locker_Eval : public LockerContext {
  // 等待期间用专门引用保留目标对象。
  MDSCacheObject *p;
  // 保存被推迟的锁类型集合。
  int mask;
public:
  C_Locker_Eval(Locker *l, MDSCacheObject *pp, int m) : LockerContext(l), p(pp), mask(m) {
    // We are used as an MDSCacheObject waiter, so should
    // only be invoked by someone already holding the big lock.
    // 在持有 rank 互斥锁时增加等待引用，防止缓存淘汰插入。
    ceph_assert(ceph_mutex_is_locked_by_me(locker->mds->mds_lock));
    p->get(MDSCacheObject::PIN_PTRWAITER);    
  }
  // 重试可能再次排队，先取得下一轮保护再放掉本轮引用。
  void finish(int r) override {
    locker->try_eval(p, mask);
    p->put(MDSCacheObject::PIN_PTRWAITER);
  }
};

// 从对象级回调恢复评估，重新核实迁移和冻结状态。
void Locker::try_eval(MDSCacheObject *p, int mask)
{
  // unstable and ambiguous auth?
  // 归属未定时无法选择权威端或副本路径。
  if (p->is_ambiguous_auth()) {
    dout(7) << "try_eval ambiguous auth, waiting on " << *p << dendl;
    p->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, new C_Locker_Eval(this, p, mask));
    return;
  }

  // 已冻结的权威对象等待解冻，不在迁移中修改锁状态。
  if (p->is_auth() && p->is_frozen()) {
    dout(7) << "try_eval frozen, waiting on " << *p << dendl;
    p->add_waiter(MDSCacheObject::WAIT_UNFREEZE, new C_Locker_Eval(this, p, mask));
    return;
  }

  // 目录项在这里仅评估名称锁，无需发放 inode 能力。
  if (mask & CEPH_LOCK_DN) {
    ceph_assert(mask == CEPH_LOCK_DN);
    bool need_issue = false;  // ignore this, no caps on dentries
    CDentry *dn = static_cast<CDentry *>(p);
    eval_any(&dn->lock, &need_issue);
  } else {
    CInode *in = static_cast<CInode *>(p);
    eval(in, mask);
  }
}

// 为单把权威锁选择下一动作，优先兑现已等待的分散请求。
void Locker::try_eval(SimpleLock *lock, bool *pneed_issue)
{
  MDSCacheObject *p = lock->get_parent();

  // unstable and ambiguous auth?
  // 归属可能变化，回调保留对象和锁类型重新查验。
  if (p->is_ambiguous_auth()) {
    dout(7) << "try_eval " << *lock << " ambiguousauth, waiting on " << *p << dendl;
    p->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, new C_Locker_Eval(this, p, lock->get_type()));
    return;
  }
  
  // 副本不能自行决定新的稳定状态。
  if (!p->is_auth()) {
    dout(7) << "try_eval " << *lock << " not auth for " << *p << dendl;
    return;
  }

  // 完全冻结时连分散请求也要延后。
  if (p->is_frozen()) {
    dout(7) << "try_eval " << *lock << " frozen, waiting on " << *p << dendl;
    p->add_waiter(MDSCacheObject::WAIT_UNFREEZE, new C_Locker_Eval(this, p, lock->get_type()));
    return;
  }

  /*
   * We could have a situation like:
   *
   * - mds A authpins item on mds B
   * - mds B starts to freeze tree containing item
   * - mds A tries wrlock_start on A, sends REQSCATTER to B
   * - mds B lock is unstable, sets scatter_wanted
   * - mds B lock stabilizes, calls try_eval.
   *
   * We can defer while freezing without causing a deadlock.  Honor
   * scatter_wanted flag here.  This will never get deferred by the
   * checks above due to the auth_pin held by the leader.
   */
  if (lock->is_scatterlock()) {
    ScatterLock *slock = static_cast<ScatterLock *>(lock);
    // 冻结尚未完成时先允许持远端固定的请求取得分散写权。
    if (slock->get_scatter_wanted() &&
	slock->get_state() != LOCK_MIX) {
      scatter_mix(slock, pneed_issue);
      // 新过渡尚未完成时不能继续启动另一轮状态变更。
      if (!lock->is_stable())
	return;
    // 要求停止分散时转为集中锁定，等待各方归还更新。
    } else if (slock->get_unscatter_wanted() &&
        slock->get_state() != LOCK_LOCK) {
      simple_lock(slock, pneed_issue);
      if (!lock->is_stable()) {
        return;
      }
    }
  }

  // 冻结中的普通 inode 锁延后，目录项、快照和策略锁例外。
  if (lock->get_type() != CEPH_LOCK_DN &&
      lock->get_type() != CEPH_LOCK_ISNAP &&
      lock->get_type() != CEPH_LOCK_IPOLICY &&
      p->is_freezing()) {
    dout(7) << "try_eval " << *lock << " freezing, waiting on " << *p << dendl;
    p->add_waiter(MDSCacheObject::WAIT_UNFREEZE, new C_Locker_Eval(this, p, lock->get_type()));
    return;
  }

  eval(lock, pneed_issue);
}

// 客户端归还能力后只复查可能受影响的过渡锁。
void Locker::eval_cap_gather(CInode *in, set<CInode*> *issue_set)
{
  bool need_issue = false;
  MDSContext::vec finishers;

  // kick locks now
  // 文件、权限、链接和扩展属性各自检查剩余冲突位。
  if (!in->filelock.is_stable())
    eval_gather(&in->filelock, false, &need_issue, &finishers);
  if (!in->authlock.is_stable())
    eval_gather(&in->authlock, false, &need_issue, &finishers);
  if (!in->linklock.is_stable())
    eval_gather(&in->linklock, false, &need_issue, &finishers);
  if (!in->xattrlock.is_stable())
    eval_gather(&in->xattrlock, false, &need_issue, &finishers);

  // 需要再授权时可以交给外层按 inode 去重。
  if (need_issue && in->is_head()) {
    if (issue_set)
      issue_set->insert(in);
    else
      issue_caps(in);
  }

  // 整组检查完成后再允许请求重入。
  finish_contexts(g_ceph_context, finishers);
}

// 联合推进文件、递归统计和目录分片树的分散收敛。
void Locker::eval_scatter_gathers(CInode *in)
{
  bool need_issue = false;
  MDSContext::vec finishers;

  dout(10) << "eval_scatter_gathers " << *in << dendl;

  // kick locks now
  if (!in->filelock.is_stable())
    eval_gather(&in->filelock, false, &need_issue, &finishers);
  if (!in->nestlock.is_stable())
    eval_gather(&in->nestlock, false, &need_issue, &finishers);
  if (!in->dirfragtreelock.is_stable())
    eval_gather(&in->dirfragtreelock, false, &need_issue, &finishers);
  
  // 当前版本先调整能力，再唤醒本轮收集的等待者。
  if (need_issue && in->is_head())
    issue_caps(in);
  
  finish_contexts(g_ceph_context, finishers);
}

// 由锁类型选择稳定态策略，文件锁另需考虑客户端数据能力。
void Locker::eval(SimpleLock *lock, bool *need_issue)
{
  switch (lock->get_type()) {
  case CEPH_LOCK_IFILE:
    return file_eval(static_cast<ScatterLock*>(lock), need_issue);
  case CEPH_LOCK_IDFT:
  case CEPH_LOCK_INEST:
    return scatter_eval(static_cast<ScatterLock*>(lock), need_issue);
  default:
    return simple_eval(lock, need_issue);
  }
}


// ------------------
// rdlock

// 尝试促成可读状态，返回真表示本端可立即重新检查。
bool Locker::_rdlock_kick(SimpleLock *lock, bool as_anon)
{
  // kick the lock
  if (lock->is_stable()) {
    if (lock->get_parent()->is_auth()) {
      // 权威端把普通分散锁转回同步读视图。
      if (lock->get_sm() == &sm_scatterlock) {
	// not until tempsync is fully implemented
	//if (lock->get_parent()->is_replicated())
	//scatter_tempsync((ScatterLock*)lock);
	//else
	simple_sync(lock);
      } else if (lock->get_sm() == &sm_filelock) {
	CInode *in = static_cast<CInode*>(lock->get_parent());
	// 非匿名普通文件读可保留独占客户端，匿名读必须走同步路径。
	if (lock->get_state() == LOCK_EXCL &&
	    in->get_target_loner() >= 0 &&
	    !in->is_dir() && !as_anon)   // as_anon => caller wants SYNC, not XSYN
	  file_xsyn(lock);
	else
	  simple_sync(lock);
      } else
	simple_sync(lock);
      return true;
    } else {
      // request rdlock state change from auth
      mds_rank_t auth = lock->get_parent()->authority().first;
      // 副本只向能接收请求的权威端申请读权，随后等待状态消息。
      if (!mds->is_cluster_degraded() ||
	  mds->mdsmap->is_clientreplay_or_active_or_stopping(auth)) {
	dout(10) << "requesting rdlock from auth on "
		 << *lock << " on " << *lock->get_parent() << dendl;
	mds->send_message_mds(make_message<MLock>(lock, LOCK_AC_REQRDLOCK, mds->get_nodeid()), auth);
      }
      return false;
    }
  }
  if (lock->get_type() == CEPH_LOCK_IFILE) {
    CInode *in = static_cast<CInode *>(lock->get_parent());
    // 正在恢复的文件有读者等待时提高恢复优先级。
    if (in->state_test(CInode::STATE_RECOVERING)) {
      mds->mdcache->recovery_queue.prioritize(in);
    }
  }

  return false;
}

// 探测读权限并尝试推进一次，不增加读引用。
bool Locker::rdlock_try(SimpleLock *lock, client_t client)
{
  dout(7) << "rdlock_try on " << *lock << " on " << *lock->get_parent() << dendl;  

  // can read?  grab ref.
  if (lock->can_rdlock(client)) 
    return true;
  
  _rdlock_kick(lock, false);

  // 状态切换可能同步完成，必须再次判断。
  if (lock->can_rdlock(client)) 
    return true;

  return false;
}

// 为请求实际取得读引用，暂不可读时安排整笔请求重试。
bool Locker::rdlock_start(SimpleLock *lock, const MDRequestRef& mut, bool as_anon)
{
  dout(7) << "rdlock_start  on " << *lock << " on " << *lock->get_parent() << dendl;  

  // client may be allowed to rdlock the same item it has xlocked.
  //  UNLESS someone passes in as_anon, or we're reading snapped version here.
  // 快照读取不能借用当前版本独占客户端的读特权。
  if (mut->snapid != CEPH_NOSNAP)
    as_anon = true;
  client_t client = as_anon ? -1 : mut->get_client();

  CInode *in = 0;
  if (lock->get_type() != CEPH_LOCK_DN)
    in = static_cast<CInode *>(lock->get_parent());

  /*
  if (!lock->get_parent()->is_auth() &&
      lock->fw_rdlock_to_auth()) {
    mdcache->request_forward(mut, lock->get_parent()->authority().first);
    return false;
  }
  */

  while (1) {
    // can read?  grab ref.
    if (lock->can_rdlock(client)) {
      // 锁引用与请求持锁表配对，重试和退锁都依赖这份记录。
      lock->get_rdlock();
      mut->emplace_lock(lock, MutationImpl::LockOp::RDLOCK);
      return true;
    }

    // hmm, wait a second.
    // 历史版本仍在同步时，先推动当前版本交出相关脏数据。
    if (in && !in->is_head() && in->is_auth() &&
	lock->get_state() == LOCK_SNAP_SYNC) {
      // okay, we actually need to kick the head's lock to get ourselves synced up.
      CInode *head = mdcache->get_inode(in->ino());
      ceph_assert(head);
      // 优先同步文件锁，已同步再找同类型的锁。
      SimpleLock *hlock = head->get_lock(CEPH_LOCK_IFILE);
      if (hlock->get_state() == LOCK_SYNC)
	hlock = head->get_lock(lock->get_type());

      if (hlock->get_state() != LOCK_SYNC) {
	dout(10) << "rdlock_start trying head inode " << *head << dendl;
	// 递归申请使用匿名身份，失败后沿用内层登记的等待。
	if (!rdlock_start(hlock, mut, true)) // ** as_anon, no rdlock on EXCL **
	  return false;
	// oh, check our lock again then
      }
    }

    // 本端可推进时循环重验，否则转入等待。
    if (!_rdlock_kick(lock, as_anon))
      break;
  }

  // wait!
  int wait_on;
  // 稳定的权威锁等可读，其余等稳定后重发可能被忽略的请求。
  if (lock->get_parent()->is_auth() && lock->is_stable())
    wait_on = SimpleLock::WAIT_RD;
  else
    wait_on = SimpleLock::WAIT_STABLE;  // REQRDLOCK is ignored if lock is unstable, so we need to retry.
  dout(7) << "rdlock_start waiting on " << *lock << " on " << *lock->get_parent() << dendl;
  // 先登记等待者，nudge_log 才能识别有人在等持锁变更完成。
  lock->add_waiter(wait_on, new C_MDS_RetryRequest(mdcache, mut));
  nudge_log(lock);
  return false;
}

// 只有权威端的过渡锁仍被占用且有人等待时才催刷日志。
bool Locker::nudge_log(SimpleLock *lock)
{
   // as with xlockdone, or cap flush
  if (lock->get_parent()->is_auth() && lock->is_unstable_and_locked() && lock->has_any_waiter()) {
    dout(10) << __func__ << " YES " << *lock << " on " << *lock->get_parent() << dendl;
    // 返回真只表示发起刷新，实际完成仍由日志路径通知。
    mds->mdlog->flush();
    return true;
  } else {
    dout(20) << __func__ << " NO " << *lock << " on " << *lock->get_parent() << dendl;
    return false;
  }
}

// 释放读引用，最后一位读者退出才可能解除读侧阻塞。
void Locker::rdlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut, bool *pneed_issue)
{
  ceph_assert(it->is_rdlock());
  SimpleLock *lock = it->lock;
  // drop ref
  lock->put_rdlock();
  // 传入变更对象时同步从持锁表移除。
  if (mut)
    mut->locks.erase(it);

  dout(7) << "rdlock_finish on " << *lock << " on " << *lock->get_parent() << dendl;
  
  // last one?
  if (!lock->is_rdlocked()) {
    // 过渡中继续收敛，稳定的权威锁重新选择状态。
    if (!lock->is_stable())
      eval_gather(lock, false, pneed_issue);
    else if (lock->get_parent()->is_auth())
      try_eval(lock, pneed_issue);
  }
}

// 请求版成组取读锁，遇到首个冲突即登记重试并整体回退。
bool Locker::rdlock_try_set(MutationImpl::LockOpVec& lov, const MDRequestRef& mdr)
{
  dout(10) << __func__  << dendl;
  for (const auto& p : lov) {
    auto lock = p.lock;
    ceph_assert(p.is_rdlock());
    // 已持有时只跳过可读性探测，下方仍会增加读引用。
    if (!mdr->is_rdlocked(lock) && !rdlock_try(lock, mdr->get_client())) {
      lock->add_waiter(SimpleLock::WAIT_STABLE|SimpleLock::WAIT_RD,
                       new C_MDS_RetryRequest(mdcache, mdr));
      goto failed;
    }
    lock->get_rdlock();
    mdr->emplace_lock(lock, MutationImpl::LockOp::RDLOCK);
    dout(20) << " got rdlock on " << *lock << " " << *lock->get_parent() << dendl;
  }

  return true;
failed:
  dout(10) << __func__ << " failed" << dendl;
  // 回退范围包括请求原有的锁及本地权威固定。
  drop_locks(mdr.get(), nullptr);
  mdr->drop_local_auth_pins();
  return false;
}

// 普通变更版只做即时检查，失败时此前取得的引用留给调用方清理。
bool Locker::rdlock_try_set(MutationImpl::LockOpVec& lov, MutationRef& mut)
{
  dout(10) << __func__  << dendl;
  for (const auto& p : lov) {
    auto lock = p.lock;
    ceph_assert(p.is_rdlock());
    // 首个不可读项直接返回，不建立等待者。
    if (!lock->can_rdlock(mut->get_client()))
      return false;
    p.lock->get_rdlock();
    mut->emplace_lock(p.lock, MutationImpl::LockOp::RDLOCK);
  }
  return true;
}

// ------------------
// wrlock

// 在调用方已负责写入条件时强制取得写引用。
void Locker::wrlock_force(SimpleLock *lock, MutationRef& mut)
{
  switch  (lock->get_type()) {
    case CEPH_LOCK_DVERSION:
    case CEPH_LOCK_IVERSION:
    case CEPH_LOCK_IQUIESCE:
      // 版本和静默锁仅维护本地计数。
      return local_wrlock_grab(static_cast<LocalLockC*>(lock), mut);
    default:
      break;
  }

  dout(7) << "wrlock_force  on " << *lock
	  << " on " << *lock->get_parent() << dendl;  
  lock->get_wrlock(true);
  auto it = mut->emplace_lock(lock, MutationImpl::LockOp::WRLOCK);
  // 与已有的远端写标志合并，不能覆盖对端持有记录。
  it->flags |= MutationImpl::LockOp::WRLOCK; // may already remote_wrlocked
}

// 尝试立即取得写权，只推动无需分散或回写的本地转换。
bool Locker::wrlock_try(SimpleLock *lock, const MutationRef& mut, client_t client)
{
  dout(10) << "wrlock_try " << *lock << " on " << *lock->get_parent() << dendl;
  // 未指定客户端时采用变更发起者。
  if (client == -1)
    client = mut->get_client();

  while (1) {
    if (lock->can_wrlock(client)) {
      lock->get_wrlock();
      auto it = mut->emplace_lock(lock, MutationImpl::LockOp::WRLOCK);
      it->flags |= MutationImpl::LockOp::WRLOCK; // may already remote_wrlocked
      return true;
    }
    // 过渡态或副本都不能在这里自行切换到集中写。
    if (!lock->is_stable())
      break;
    CInode *in = static_cast<CInode *>(lock->get_parent());
    if (!in->is_auth())
      break;
    // caller may already has a log entry open. To avoid calling
    // scatter_writebehind or start_scatter. don't change nest lock
    // state if it has dirty scatterdata.
    // 脏锁可能需要异步回写，留给可等待路径。
    if (lock->is_dirty())
      break;
    // To avoid calling scatter_writebehind or start_scatter. don't
    // change nest lock state to MIX.
    ScatterLock *slock = static_cast<ScatterLock*>(lock);
    // 子树边界或已有分散需求不适合强行集中。
    if (slock->get_scatter_wanted() || in->has_subtree_or_exporting_dirfrag())
      break;

    // 切换后回到循环重新检查可写性。
    simple_lock(lock);
  }
  return false;
}

// 为请求选择本地写、集中写或跨副本分散写。
bool Locker::wrlock_start(const MutationImpl::LockOp &op, const MDRequestRef& mut)
{
  SimpleLock *lock = op.lock;
  switch  (lock->get_type()) {
    case CEPH_LOCK_DVERSION:
    case CEPH_LOCK_IVERSION:
    case CEPH_LOCK_IQUIESCE:
      // 本地锁由本 rank 的等待队列协调。
      return local_wrlock_start(static_cast<LocalLockC*>(lock), mut);
    default:
      break;
  }

  dout(10) << "wrlock_start " << *lock << " on " << *lock->get_parent() << dendl;

  CInode *in = static_cast<CInode *>(lock->get_parent());
  client_t client = op.is_state_pin() ? lock->get_excl_client() : mut->get_client();
  // 存在子树边界或分散请求时，权威端需要等待混合状态。
  bool want_scatter = lock->get_parent()->is_auth() &&
		      (in->has_subtree_or_exporting_dirfrag() ||
		       static_cast<ScatterLock*>(lock)->get_scatter_wanted());

  while (1) {
    // wrlock?
    // 即便当前可以写，也不能越过尚未满足的分散需求。
    if (lock->can_wrlock(client) &&
	(!want_scatter || lock->get_state() == LOCK_MIX)) {
      lock->get_wrlock();
      auto it = mut->emplace_lock(lock, MutationImpl::LockOp::WRLOCK);
      it->flags |= MutationImpl::LockOp::WRLOCK; // may already remote_wrlocked
      return true;
    }

    // 被恢复阻塞的文件写请求也要提升恢复优先级。
    if (lock->get_type() == CEPH_LOCK_IFILE &&
	in->state_test(CInode::STATE_RECOVERING)) {
      mds->mdcache->recovery_queue.prioritize(in);
    }

    // 状态尚未稳定时停止循环，等待已有转换完成。
    if (!lock->is_stable())
      break;

    if (in->is_auth()) {
      // 权威端按分散需求选择混合写或集中锁定。
      if (want_scatter)
	scatter_mix(static_cast<ScatterLock*>(lock));
      else
	simple_lock(lock);
    } else {
      // replica.
      // auth should be auth_pinned (see acquire_locks wrlock weird mustpin case).
      mds_rank_t auth = lock->get_parent()->authority().first;
      // 副本没有自行开放写入的权限，向可服务的权威端请求分散。
      if (!mds->is_cluster_degraded() ||
	  mds->mdsmap->is_clientreplay_or_active_or_stopping(auth)) {
	dout(10) << "requesting scatter from auth on "
		 << *lock << " on " << *lock->get_parent() << dendl;
	mds->send_message_mds(make_message<MLock>(lock, LOCK_AC_REQSCATTER, mds->get_nodeid()), auth);
      }
      break;
    }
  }

  dout(7) << "wrlock_start waiting on " << *lock << " on " << *lock->get_parent() << dendl;
  // 稳定后重新按请求身份和子树状态检查写权。
  lock->add_waiter(SimpleLock::WAIT_STABLE, new C_MDS_RetryRequest(mdcache, mut));
  nudge_log(lock);
    
  return false;
}

// 释放本地写引用，同时保留组合锁中尚未归还的远端部分。
void Locker::wrlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut, bool *pneed_issue)
{
  ceph_assert(it->is_wrlock());
  SimpleLock* lock = it->lock;

  switch  (lock->get_type()) {
    case CEPH_LOCK_DVERSION:
    case CEPH_LOCK_IVERSION:
    case CEPH_LOCK_IQUIESCE:
      return local_wrlock_finish(it, mut);
    default:
      break;
  }



  dout(7) << "wrlock_finish on " << *lock << " on " << *lock->get_parent() << dendl;
  lock->put_wrlock();

  // 只有远端部分也不存在时才能删除整条记录。
  if (it->is_remote_wrlock())
    it->clear_wrlock();
  else
    mut->locks.erase(it);

  if (lock->is_wrlocked()) {
    // Evaluate unstable lock after scatter_writebehind_finish(). Because
    // eval_gather() does not change lock's state when lock is flushing.
    // 即使还有写者，权威端回写完成也可能满足收敛条件。
    if (!lock->is_stable() && lock->is_flushed() &&
	lock->get_parent()->is_auth())
      eval_gather(lock, false, pneed_issue);
  } else {
    // 最后一个写者退出后推进过渡或重选稳定状态。
    if (!lock->is_stable())
      eval_gather(lock, false, pneed_issue);
    else if (lock->get_parent()->is_auth())
      try_eval(lock, pneed_issue);
  }
}


// remote wrlock

// 向指定参与方申请写锁，由应答路径补记实际持锁。
void Locker::remote_wrlock_start(SimpleLock *lock, mds_rank_t target, const MDRequestRef& mut)
{
  dout(7) << "remote_wrlock_start mds." << target << " on " << *lock << " on " << *lock->get_parent() << dendl;

  // wait for active target
  // 目标尚不可用时只在没有其他在途应答时登记激活重试。
  if (mds->is_cluster_degraded() &&
      !mds->mdsmap->is_clientreplay_or_active_or_stopping(target)) {
    dout(7) << " mds." << target << " is not active" << dendl;
    if (mut->more()->waiting_on_peer.empty())
      mds->wait_for_active_peer(target, new C_MDS_RetryRequest(mdcache, mut));
    return;
  }

  // send lock request
  // 记录目标锁和参与方，以便取消或结束时找到对端。
  mut->start_locking(lock, target);
  mut->more()->peers.insert(target);
  auto r = make_message<MMDSPeerRequest>(mut->reqid, mut->attempt, MMDSPeerRequest::OP_WRLOCK);
  // 用对象标识和锁类型定位对端的同一把锁。
  r->set_lock_type(lock->get_type());
  lock->get_parent()->set_object_info(r->get_object_info());
  mds->send_message_mds(r, target);

  // Server 收到匹配本轮 attempt 的 WRLOCKACK 后才登记远端写权并重派请求。
  ceph_assert(mut->more()->waiting_on_peer.count(target) == 0);
  mut->more()->waiting_on_peer.insert(target);
}

// 单独归还远端写权，本地写引用可能仍在使用。
void Locker::remote_wrlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut)
{
  ceph_assert(it->is_remote_wrlock());
  SimpleLock *lock = it->lock;
  mds_rank_t target = it->wrlock_target;

  // 删除记录前先保留发送解锁消息需要的目标。
  if (it->is_wrlock())
    it->clear_remote_wrlock();
  else
    mut->locks.erase(it);
  
  dout(7) << "remote_wrlock_finish releasing remote wrlock on mds." << target
	  << " " << *lock->get_parent()  << dendl;
  // 对端达到重加入阶段才发送本次尝试对应的解锁通知。
  if (!mds->is_cluster_degraded() ||
      mds->mdsmap->get_state(target) >= MDSMap::STATE_REJOIN) {
    auto peerreq = make_message<MMDSPeerRequest>(mut->reqid, mut->attempt, MMDSPeerRequest::OP_UNWRLOCK);
    peerreq->set_lock_type(lock->get_type());
    lock->get_parent()->set_object_info(peerreq->get_object_info());
    mds->send_message_mds(peerreq, target);
  }
}


// ------------------
// xlock

// 申请独占权，权威端推进锁状态，副本交给远端请求协议。
bool Locker::xlock_start(SimpleLock *lock, const MDRequestRef& mut)
{
  switch  (lock->get_type()) {
    case CEPH_LOCK_DVERSION:
    case CEPH_LOCK_IVERSION:
    case CEPH_LOCK_IQUIESCE:
      // 版本和静默独占只需检查本地持有者。
      return local_xlock_start(static_cast<LocalLockC*>(lock), mut);
    default:
      break;
  }


  dout(7) << "xlock_start on " << *lock << " on " << *lock->get_parent() << dendl;
  client_t client = mut->get_client();

  CInode *in = nullptr;
  if (lock->get_cap_shift())
    in = static_cast<CInode *>(lock->get_parent());

  // auth?
  if (lock->get_parent()->is_auth()) {
    // auth
    while (1) {
      // 只允许正在申请的请求接手预留权，冲突能力仍未归还时继续等待。
      if (mut->locking && // started xlock (not preempt other request)
	  lock->can_xlock(client) &&
	  !(lock->get_state() == LOCK_LOCK_XLOCK &&	// client is not xlocker or
	    in && in->issued_caps_need_gather(lock))) { // xlocker does not hold shared cap
	// 确认独占后记录客户端和变更所有者，结束在途申请。
	lock->set_state(LOCK_XLOCK);
	lock->get_xlock(mut, client);
	auto it = mut->emplace_lock(lock, MutationImpl::LockOp::XLOCK);
	ceph_assert(it->is_xlock());
	mut->finish_locking(lock);
	return true;
      }
      
      // 文件恢复阻塞独占时优先恢复该 inode。
      if (lock->get_type() == CEPH_LOCK_IFILE &&
	  in->state_test(CInode::STATE_RECOVERING)) {
	mds->mdcache->recovery_queue.prioritize(in);
      }

      // 独占完成态仅允许同一客户端且无稳定等待者时尝试衔接。
      if (!lock->is_stable() && (lock->get_state() != LOCK_XLOCKDONE ||
                                lock->get_xlock_by_client() != client ||
                                lock->is_waiter_for(SimpleLock::WAIT_STABLE)))
	break;
      // Avoid unstable XLOCKDONE state reset,
      // see: https://tracker.ceph.com/issues/49132
      // 文件锁不能沿用这条连续独占路径。
      if (lock->get_state() == LOCK_XLOCKDONE &&
          lock->get_type() == CEPH_LOCK_IFILE)
	break;

      // 先集中锁定，再把独占过渡与当前请求绑定。
      if (lock->get_state() == LOCK_LOCK || lock->get_state() == LOCK_XLOCKDONE) {
	mut->start_locking(lock);
	simple_xlock(lock);
      } else {
	simple_lock(lock);
      }
    }
    
    // 写条件改变或锁稳定后重试，并推动可能阻塞的日志。
    lock->add_waiter(SimpleLock::WAIT_WR|SimpleLock::WAIT_STABLE, new C_MDS_RetryRequest(mdcache, mut));
    nudge_log(lock);
    return false;
  } else {
    // replica
    ceph_assert(lock->get_sm()->can_remote_xlock);
    ceph_assert(!mut->peer_request);
    
    // wait for single auth
    // 迁移尚未选定权威端时先等归属唯一。
    if (lock->get_parent()->is_ambiguous_auth()) {
      lock->get_parent()->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, 
				     new C_MDS_RetryRequest(mdcache, mut));
      return false;
    }
    
    // wait for active auth
    mds_rank_t auth = lock->get_parent()->authority().first;
    // 目标正在恢复时等待可服务状态，避免重复注册重试。
    if (mds->is_cluster_degraded() &&
	!mds->mdsmap->is_clientreplay_or_active_or_stopping(auth)) {
      dout(7) << " mds." << auth << " is not active" << dendl;
      if (mut->more()->waiting_on_peer.empty())
	mds->wait_for_active_peer(auth, new C_MDS_RetryRequest(mdcache, mut));
      return false;
    }

    // send lock request
    // 记录参与方和申请目标，发消息后仍未持有独占权。
    mut->more()->peers.insert(auth);
    mut->start_locking(lock, auth);
    auto r = make_message<MMDSPeerRequest>(mut->reqid, mut->attempt, MMDSPeerRequest::OP_XLOCK);
    r->set_lock_type(lock->get_type());
    lock->get_parent()->set_object_info(r->get_object_info());
    mds->send_message_mds(r, auth);

    ceph_assert(mut->more()->waiting_on_peer.count(auth) == 0);
    // Server 收到本轮 XLOCKACK 后先解码锁状态、登记独占权，再重派请求。
    mut->more()->waiting_on_peer.insert(auth);

    return false;
  }
}

// 独占退出时尝试直接交还给唯一客户端，否则走常规收敛。
void Locker::_finish_xlock(SimpleLock *lock, client_t xlocker, bool *pneed_issue)
{
  // 排除目录项、快照、策略以及还有其他引用或租约的情况。
  if (lock->get_type() != CEPH_LOCK_DN &&
      lock->get_type() != CEPH_LOCK_ISNAP &&
      lock->get_type() != CEPH_LOCK_IPOLICY &&
      lock->get_num_rdlocks() == 0 &&
      lock->get_num_wrlocks() == 0 &&
      !lock->is_leased() &&
      lock->get_state() != LOCK_XLOCKSNAP) {
    CInode *in = static_cast<CInode*>(lock->get_parent());
    client_t loner = in->get_target_loner();
    // 目标客户端要与原独占者兼容，负值表示没有指定原客户端。
    if (loner >= 0 && (xlocker < 0 || xlocker == loner)) {
      lock->set_state(LOCK_EXCL);
      // 稳定后解除权威固定并唤醒等待读写的请求。
      lock->get_parent()->auth_unpin(lock);
      lock->finish_waiters(SimpleLock::WAIT_STABLE|SimpleLock::WAIT_WR|SimpleLock::WAIT_RD);
      if (lock->get_cap_shift())
	*pneed_issue = true;
      // 唤醒后再次核实权威与稳定性，避免按旧状态继续评估。
      if (lock->get_parent()->is_auth() &&
	  lock->is_stable())
	try_eval(lock, pneed_issue);
      return;
    }
  }
  // the xlocker may have CEPH_CAP_GSHARED, need to revoke it if next state is LOCK_LOCK
  // 快照独占状态已进入收敛，避免重复启动撤权。
  eval_gather(lock, lock->get_state() != LOCK_XLOCKSNAP, pneed_issue);
}

// 从变更中撤掉独占引用，并按权威所在位置完成解锁。
void Locker::xlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut, bool *pneed_issue)
{
  ceph_assert(it->is_xlock());
  SimpleLock *lock = it->lock;

  switch  (lock->get_type()) {
    case CEPH_LOCK_DVERSION:
    case CEPH_LOCK_IVERSION:
    case CEPH_LOCK_IQUIESCE:
      return local_xlock_finish(it, mut);
    default:
      break;
  }


  dout(10) << "xlock_finish on " << *lock << " " << *lock->get_parent() << dendl;

  // 先保留客户端身份，最后一个引用释放后它可能被清除。
  client_t xlocker = lock->get_xlock_by_client();

  // drop ref
  lock->put_xlock();
  ceph_assert(mut);
  mut->locks.erase(it);
  
  bool do_issue = false;

  // remote xlock?
  // 副本将单锁释放通知发往当前权威端。
  if (!lock->get_parent()->is_auth()) {
    ceph_assert(lock->get_sm()->can_remote_xlock);

    // tell auth
    dout(7) << "xlock_finish releasing remote xlock on " << *lock->get_parent()  << dendl;
    mds_rank_t auth = lock->get_parent()->authority().first;
    if (!mds->is_cluster_degraded() ||
	mds->mdsmap->get_state(auth) >= MDSMap::STATE_REJOIN) {
      auto peerreq = make_message<MMDSPeerRequest>(mut->reqid, mut->attempt, MMDSPeerRequest::OP_UNXLOCK);
      peerreq->set_lock_type(lock->get_type());
      lock->get_parent()->set_object_info(peerreq->get_object_info());
      mds->send_message_mds(peerreq, auth);
    }
    // others waiting?
    // 本地等待者可重新检查可用性。
    lock->finish_waiters(SimpleLock::WAIT_STABLE |
			 SimpleLock::WAIT_WR | 
			 SimpleLock::WAIT_RD, 0); 
  } else {
    // 最后一个独占者退出且无人接手时才结束独占状态。
    if (lock->get_num_xlocks() == 0 &&
        lock->get_state() != LOCK_LOCK_XLOCK) { // no one is taking xlock
      _finish_xlock(lock, xlocker, &do_issue);
    }
  }
  
  if (do_issue) {
    CInode *in = static_cast<CInode*>(lock->get_parent());
    // 当前版本需要重新授权时优先交给外层合并。
    if (in->is_head()) {
      if (pneed_issue)
	*pneed_issue = true;
      else
	issue_caps(in);
    }
  }
}

// 导出期间移除原端独占记录，避免执行普通结束时的授权。
void Locker::xlock_export(const MutationImpl::lock_iterator& it, MutationImpl *mut)
{
  ceph_assert(it->is_xlock());
  SimpleLock *lock = it->lock;
  dout(10) << "xlock_export on " << *lock << " " << *lock->get_parent() << dendl;

  lock->put_xlock();
  mut->locks.erase(it);

  MDSCacheObject *p = lock->get_parent();
  ceph_assert(p->state_test(CInode::STATE_AMBIGUOUSAUTH));  // we are exporting this (inode)

  // 非稳定锁还持有过渡固定，原端必须一并释放。
  if (!lock->is_stable())
    lock->get_parent()->auth_unpin(lock);

  lock->set_state(LOCK_LOCK);
}

// 导入端接替原端保留独占过渡所需的权威固定。
void Locker::xlock_import(SimpleLock *lock)
{
  dout(10) << "xlock_import on " << *lock << " " << *lock->get_parent() << dendl;
  lock->get_parent()->auth_pin(lock);
}

// file i/o -----------------------------------------

// 返回 inode 已记录的数据版本，此处不递增。
version_t Locker::issue_file_data_version(CInode *in)
{
  dout(7) << "issue_file_data_version on " << *in << dendl;
  return in->get_inode()->file_data_version;
}

// 文件更新日志完成后携带原变更和可选确认继续收尾。
class C_Locker_FileUpdate_finish : public LockerLogContext {
  // 通过等待引用保留本次修改的 inode。
  CInode *in;
  // 持有尚待应用的投影及其锁。
  MutationRef mut;
  // 位标志决定共享上限、补发能力和快照清理。
  unsigned flags;
  // 客户端编号用于完成时重新查找会话。
  client_t client;
  // 可空的确认消息随日志回调保存。
  ref_t<MClientCaps> ack;
public:
  C_Locker_FileUpdate_finish(Locker *l, CInode *i, MutationRef& m, unsigned f,
                             const ref_t<MClientCaps> &ack, client_t c=-1)
    : LockerLogContext(l), in(i), mut(m), flags(f), client(c), ack(ack) {
    // 日志等待期间禁止回收目标 inode。
    in->get(CInode::PIN_PTRWAITER);
  }
  // 基类遇到 -EBLOCKLISTED 或 -ETIMEDOUT 会重启 MDS，这里不按 r 重试。
  void finish(int r) override {
    locker->file_update_finish(in, mut, flags, client, ack);
    // 投影应用、确认处理和退锁都结束后，才归还回调自己的引用。
    in->put(CInode::PIN_PTRWAITER);
  }
};

enum {
  // 提交后可能需要把新写入上限通知客户端。
  UPDATE_SHAREMAX = 1,
  // 此次更新可能还欠发起者所需的能力。
  UPDATE_NEEDSISSUE = 2,
  // 完成后要核销快照版本的客户端回写。
  UPDATE_SNAPFLUSH = 4,
};

// 日志完成后应用文件变更、按会话发送确认并释放锁。
void Locker::file_update_finish(CInode *in, MutationRef& mut, unsigned flags,
				client_t client, const ref_t<MClientCaps> &ack)
{
  dout(10) << "file_update_finish on " << *in << dendl;

  // 先发布投影，再让客户端看到回写完成。
  mut->apply();

  if (ack) {
    Session *session = mds->get_session(client);
    // 会话已关闭时跳过发送，后面的退锁清理仍要执行。
    if (session && !session->is_closed()) {
      // "oldest flush tid" > 0 means client uses unique TID for each flush
      // 支持事务去重时先登记完成号再发确认。
      if (ack->get_oldest_flush_tid() > 0)
        session->add_completed_flush(ack->get_client_tid());
      mds->send_message_client_counted(ack, session);
    } else {
      dout(10) << " no session for client." << client << " " << *ack << dendl;
    }
  }

  set<CInode*> need_issue;
  // 退锁产生的授权需求按 inode 合并。
  drop_locks(mut.get(), &need_issue);

  if (in->is_head()) {
    // 若整组授权尚未覆盖本 inode，单独检查发起者缺少的权限。
    if ((flags & UPDATE_NEEDSISSUE) && need_issue.count(in) == 0) {
      Capability *cap = in->get_client_cap(client);
      if (cap && (cap->wanted() & ~cap->pending()))
	issue_caps(in, cap);
    }

    // 权威端仍允许写或缓冲时才共享新上限。
    if ((flags & UPDATE_SHAREMAX) && in->is_auth() &&
	(in->filelock.gcaps_allowed(CAP_LONER) & (CEPH_CAP_GWR|CEPH_CAP_GBUFFER)))
      share_inode_max_size(in);

  } else if ((flags & UPDATE_SNAPFLUSH) && !in->client_snap_caps.empty()) {
    dout(10) << " client_snap_caps " << in->client_snap_caps << dendl;
    // check for snap writeback completion
    // 只核销本次客户端，最后一位完成后才能释放快照保护。
    in->client_snap_caps.erase(client);
    if (in->client_snap_caps.empty()) {
      for (int i = 0; i < num_cinode_locks; i++) {
	SimpleLock *lock = in->get_lock(cinode_lock_info[i].lock);
	ceph_assert(lock);
	// 逐把归还快照等待期间保留的写引用。
	lock->put_wrlock();
      }
      // 移出打开和待回写链表后重新检查能力收敛。
      in->item_open_file.remove_myself();
      in->item_to_flush.remove_myself();
      eval_cap_gather(in, &need_issue);
    }
  }
  // 统一发放退锁释放出的权限。
  issue_caps_set(need_issue);

  mds->balancer->hit_inode(in, META_POP_IWR);

  // auth unpin after issuing caps
  // 最后归还变更持有的对象引用。
  mut->cleanup();
}

// 打开或创建时按访问模式建立能力，允许随请求应答一起返回。
Capability* Locker::issue_new_caps(CInode *in,
				   int mode,
				   const MDRequestRef& mdr,
				   SnapRealm *realm)
{
  dout(7) << "issue_new_caps for mode " << mode << " on " << *in << dendl;
  Session *session = mdr->session;
  // 本次分配或消耗预分配编号都表示新建 inode。
  bool new_inode = (mdr->alloc_ino || mdr->used_prealloc_ino);

  // With mds_replay_unsafe_with_closed_session the replayed requests of a
  // session that was closed in reconnect or clientreplay are still
  // executed.  The session is no longer in the sessionmap and its client
  // will never use or release the caps, so don't issue any.
  // 会话已关闭时不再创建能力，调用方可能收到空指针。
  if (session->is_closed()) {
    dout(7) << "issue_new_caps session closed, not issuing caps to "
	    << session->info.inst.name << dendl;
    mds->logger->inc(l_mds_closed_session_caps_skipped);
    return nullptr;
  }

  // if replay or async, try to reconnect cap, and otherwise do nothing.
  // 重放新建请求时直接返回重连结果，即使没有找回能力也不在此处新建。
  if (new_inode && mdr->client_request->is_queued_for_replay())
    return mds->mdcache->try_reconnect_cap(in, session);

  // my needs
  ceph_assert(session->info.inst.name.is_client());
  client_t my_client = session->get_client();
  // 将打开模式转换为客户端实际需要的权限位。
  int my_want = ceph_caps_for_mode(mode);

  // register a capability
  Capability *cap = in->get_client_cap(my_client);
  // 首次建立时绑定会话和快照域，标记待首次发放。
  if (!cap) {
    // new cap
    cap = in->add_client_cap(my_client, session, realm, new_inode);
    cap->set_wanted(my_want);
    cap->mark_new();
  } else {
    // make sure it wants sufficient caps
    // 再次打开只能合并需求，不能覆盖其他打开者已有的需求。
    if (my_want & ~cap->wanted()) {
      // augment wanted caps for this client
      cap->set_wanted(cap->wanted() | my_want);
    }
  }
  // 暂时抑制单独授权消息，让请求应答携带结果。
  cap->inc_suppress(); // suppress file cap messages (we'll bundle with the request reply)

  if (in->is_auth()) {
    // [auth] twiddle mode?
    // 权威端先按新增需求评估锁，再检查仍被阻塞的能力。
    eval(in, CEPH_CAP_LOCKS);

    std::string path;
    auto fs_name = mds->get_mds_map()->get_fs_name();
    in->make_path_string(path, true);

    // 按文件系统和路径核实会话的隔离访问权限。
    bool has_qtine_auth_caps = session->auth_caps.quarantine_access_in_caps(fs_name, path);
    AllowedCapsCache caps_cache;
    int allowed = get_allowed_caps(has_qtine_auth_caps, in, cap, caps_cache);

    // 缺失权限若被在途变更占用，催刷日志以推进退锁。
    if (_need_flush_mdlog(in, my_want & ~allowed, true))
      mds->mdlog->flush();

  } else {
    // [replica] tell auth about any new caps wanted
    // 副本只能将本地需求汇总给权威端。
    request_inode_file_caps(in);
  }

  // issue caps (pot. incl new one)
  //issue_caps(in);  // note: _eval above may have done this already...

  // re-issue whatever we can
  //cap->issue(cap->pending());

  // 结束本次抑制，后续状态变化可正常发消息。
  cap->dec_suppress();

  return cap;
}

// 有确认消息和目标 inode 时补上子卷标识。
void Locker::maybe_set_subvolume_id(const CInode* inode, ref_t<MClientCaps>& ack) {
 if (ack && inode) {
   ack->subvolume_id = inode->get_subvolume_id();
   dout(10) << "setting subvolume id " << ack->subvolume_id << " for inode " << inode->ino().val << dendl;
 }
}

// 按去重后的 inode 集合逐个重新计算客户端授权。
void Locker::issue_caps_set(set<CInode*>& inset)
{
  for (set<CInode*>::iterator p = inset.begin(); p != inset.end(); ++p)
    issue_caps(*p);
}

// 延迟回收失效能力，避免在发放遍历中直接改变能力集合。
class C_Locker_RevokeStaleCap : public LockerContext {
  // 用等待引用保留 inode，能力本身可能已消失。
  CInode *in;
  // 保存客户端编号，完成时重新查找对应能力。
  client_t client;
public:
  C_Locker_RevokeStaleCap(Locker *l, CInode *i, client_t c) :
    LockerContext(l), in(i), client(c) {
    // 等待队列持有期间禁止淘汰 inode。
    in->get(CInode::PIN_PTRWAITER);
  }
  // 尝试回收后释放本轮等待引用。
  void finish(int r) override {
    locker->revoke_stale_cap(in, client);
    in->put(CInode::PIN_PTRWAITER);
  }
};

// 合并锁状态、隔离权限、独占身份与客户端特性，计算可授予的上限。
int Locker::get_allowed_caps(bool has_qtine_auth_caps, CInode *in, Capability *cap,
                             AllowedCapsCache& cache)
{
  ceph_assert(cap->get_session());

  client_t client = cap->get_client();
  // 两种隔离访问资格分开缓存，防止跨会话复用错误掩码。
  int cache_idx = has_qtine_auth_caps ? 1 : 0;

  // 负一表示本轮尚未计算，零则是有效的空权限。
  if (cache.all_allowed[cache_idx] == -1)
    cache.all_allowed[cache_idx] = in->get_caps_allowed_by_type(has_qtine_auth_caps, CAP_ANY);
  if (cache.loner_allowed[cache_idx] == -1)
    cache.loner_allowed[cache_idx] = in->get_caps_allowed_by_type(has_qtine_auth_caps, CAP_LONER);
  if (cache.xlocker_allowed[cache_idx] == -1)
    cache.xlocker_allowed[cache_idx] = in->get_caps_allowed_by_type(has_qtine_auth_caps, CAP_XLOCKER);

  client_t loner = in->get_loner();
  if (loner >= 0) {
    dout(7) << "get_allowed_caps loner client." << loner
	    << " allowed=" << ccap_string(cache.loner_allowed[cache_idx])
	    << ", xlocker allowed=" << ccap_string(cache.xlocker_allowed[cache_idx])
	    << ", others allowed=" << ccap_string(cache.all_allowed[cache_idx])
	    << " on " << *in << dendl;
  } else {
    dout(7) << "get_allowed_caps allowed=" << ccap_string(cache.all_allowed[cache_idx])
	    << ", xlocker allowed=" << ccap_string(cache.xlocker_allowed[cache_idx])
	    << " on " << *in << dendl;
  }

  int allowed;
  // 唯一客户端采用专属上限，其他客户端从公共权限起算。
  if (loner == client)
    allowed = cache.loner_allowed[cache_idx];
  else
    allowed = cache.all_allowed[cache_idx];

  // 独占者特权只覆盖该客户端实际独占的锁。
  allowed |= cache.xlocker_allowed[cache_idx] & in->get_xlocker_mask(client);
  if (in->is_dir()) {
    // 目录操作位先清空，具备文件独占权时再按锁缓存恢复。
    allowed &= ~CEPH_CAP_ANY_DIR_OPS;
    if (allowed & CEPH_CAP_FILE_EXCL)
      allowed |= cap->get_lock_cache_allowed();
  }

  // 无法解释内联数据或池命名空间的客户端不能直接读写文件。
  if ((in->get_inode()->inline_data.version != CEPH_INLINE_NONE &&
       cap->is_noinline()) ||
      (!in->get_inode()->layout.pool_ns.empty() &&
       cap->is_nopoolns()))
    allowed &= ~(CEPH_CAP_FILE_RD | CEPH_CAP_FILE_WR);

  return allowed;
}

// 对照期望、已通知和当前允许的权限，决定撤回或增发。
int Locker::issue_caps(CInode *in, Capability *only_cap)
{
  dout(20) << __func__ << ": " << *in;
  if (only_cap) {
    *_dout << " for " << only_cap->get_client();
  }
  *_dout << dendl;

  int nissued = 0;
  AllowedCapsCache caps_cache;

  // 这里只为当前版本发放能力，历史版本另走快照回写。
  ceph_assert(in->is_head());

  // client caps
  map<client_t, Capability>::iterator it;
  // 指定能力时从该客户端开始，一般路径从头遍历。
  if (only_cap)
    it = in->client_caps.find(only_cap->get_client());
  else
    it = in->client_caps.begin();
  auto fs_name = mds->get_mds_map()->get_fs_name();
  std::string path;
  // 同一 inode 路径可复用，但隔离访问资格必须逐会话检查。
  in->make_path_string(path, true);
  for (; it != in->client_caps.end(); ++it) {
    Capability *cap = &it->second;
    Session *session = mds->sessionmap.get_session(entity_name_t::CLIENT(it->first.v));
    bool has_qtine_auth_caps = session->auth_caps.quarantine_access_in_caps(fs_name, path);
    // 区分锁允许的上限、最近通知的目标和客户端想要的集合。
    int allowed = get_allowed_caps(has_qtine_auth_caps, in, cap, caps_cache);
    int pending = cap->pending();
    int wanted = cap->wanted();

    dout(20) << " client." << it->first
	     << " pending " << ccap_string(pending) 
	     << " allowed " << ccap_string(allowed) 
	     << " wanted " << ccap_string(wanted)
	     << dendl;

    // 没有越权位时才允许因新建、抑制或会话失效而跳过。
    if (!(pending & ~allowed)) {
      // skip if suppress or new, and not revocation
      if (cap->is_new() || cap->is_suppress() || cap->is_stale()) {
	dout(20) << "  !revoke and new|suppressed|stale, skipping client." << it->first << dendl;
	continue;
      }
    } else {
      ceph_assert(!cap->is_new());
      // 失效客户端仍有冲突权限时先缩小目标，再排队完成回收。
      if (cap->is_stale()) {
	dout(20) << "  revoke stale cap from client." << it->first << dendl;
	ceph_assert(!cap->is_valid());
	cap->issue(allowed & pending, false);
	mds->queue_waiter_front(new C_Locker_RevokeStaleCap(this, in, it->first));
	continue;
      }

      // 旧授权已失效且超出基础固定权时，先重新发出原目标权限。
      if (!cap->is_valid() && (pending & ~CEPH_CAP_PIN)) {
	// After stale->resume circle, client thinks it only has CEPH_CAP_PIN.
	// mds needs to re-issue caps, then do revocation.
	long seq = cap->issue(pending, true);

	dout(7) << "   sending MClientCaps to client." << it->first
		<< " seq " << seq << " re-issue " << ccap_string(pending) << dendl;

        if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_grant);

	auto m = make_message<MClientCaps>(CEPH_CAP_OP_GRANT, in->ino(),
					   in->find_snaprealm()->inode->ino(),
					   cap->get_cap_id(), cap->get_last_seq(),
					   pending, wanted, 0, cap->get_mseq(),
                                           cap->get_last_issue(),
					   mds->get_osd_epoch_barrier());
	in->encode_cap_message(m, cap);

	mds->send_message_client_counted(m, cap->get_session());
      }
    }

    // notify clients about deleted inode, to make sure they release caps ASAP.
    // 最后一个链接消失后主动要求共享链接信息，让客户端获知变化。
    if (in->get_inode()->nlink == 0)
      wanted |= CEPH_CAP_LINK_SHARED;

    // are there caps that the client _wants_ and can have, but aren't pending?
    // or do we need to revoke?
    // 撤权、补齐允许的需求或恢复失效授权都需要更新序号。
    if ((pending & ~allowed) ||			// need to revoke ~allowed caps.
	((wanted & allowed) & ~pending) ||	// missing wanted+allowed caps
	!cap->is_valid()) {			// after stale->resume circle
      // issue
      nissued++;

      // include caps that clients generally like, while we're at it.
      int likes = in->get_caps_liked();      
      int before = pending;
      long seq;
      // 撤回期间与原目标取交集，禁止同一轮顺带发放新权限。
      if (pending & ~allowed)
	seq = cap->issue((wanted|likes) & allowed & pending, true);  // if revoking, don't issue anything new.
      else
	seq = cap->issue((wanted|likes) & allowed, true);
      // 以实际记录的新目标构造消息，客户端可能尚未确认。
      int after = cap->pending();

      dout(7) << "   sending MClientCaps to client." << it->first
	      << " seq " << seq << " new pending " << ccap_string(after)
	      << " was " << ccap_string(before) << dendl;

      // 只要有旧位消失就按撤回协议发送。
      int op = (before & ~after) ? CEPH_CAP_OP_REVOKE : CEPH_CAP_OP_GRANT;
      if (op == CEPH_CAP_OP_REVOKE) {
	if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_revoke);
	// 全局和按客户端两套链表共用这次撤回的计时起点。
	revoking_caps.push_back(&cap->item_revoking_caps);
	auto em = revoking_caps_by_client.emplace(cap->get_client(),
						  member_offset(Capability, item_client_revoking_caps));
	em.first->second.push_back(&cap->item_client_revoking_caps);
	cap->set_last_revoke_stamp(ceph_clock_now());
	cap->reset_num_revoke_warnings();
      } else {
        if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_grant);
      }

      // 携带能力身份、迁移序号和存储集群纪元屏障。
      auto m = make_message<MClientCaps>(op, in->ino(),
					 in->find_snaprealm()->inode->ino(),
					 cap->get_cap_id(), cap->get_last_seq(),
					 after, wanted, 0, cap->get_mseq(),
                                         cap->get_last_issue(),
					 mds->get_osd_epoch_barrier());
      // 隔离中的对象还要把当前会话能否访问告知客户端。
      if (in->is_under_quarantine()) {
        auto *session = cap->get_session();
        std::string_view fs_name = mds->mdsmap->get_fs_name();
        std::string path;
        in->make_path_string(path, true);
        bool has_qtine_caps = session->auth_caps.quarantine_access_in_caps(fs_name, path);
        m->set_errno(has_qtine_caps ? 0 : -EQUARANTINED);
      }
      // 编入锁对应的元数据后通过能力所属会话发送。
      in->encode_cap_message(m, cap);

      mds->send_message_client_counted(m, cap->get_session());
    }

    // 指定目标时走到本轮末尾即停止，前面的提前跳过分支例外。
    if (only_cap)
      break;
  }

  // 返回进入授权更新分支的次数，不代表对端已确认。
  return nissued;
}

// 把截断后的文件状态通知每个持有能力的客户端。
void Locker::issue_truncate(CInode *in)
{
  dout(7) << "issue_truncate on " << *in << dendl;
  
  for (auto &p : in->client_caps) {
    if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_trunc);
    Capability *cap = &p.second;
    auto m = make_message<MClientCaps>(CEPH_CAP_OP_TRUNC,
                                       in->ino(),
                                       in->find_snaprealm()->inode->ino(),
                                       cap->get_cap_id(), cap->get_last_seq(),
                                       cap->pending(), cap->wanted(), 0,
                                       cap->get_mseq(),
                                       cap->get_last_issue(),
                                       mds->get_osd_epoch_barrier());
    // 沿用各自能力序号和权限，编码最新截断信息。
    in->encode_cap_message(m, cap);			     
    mds->send_message_client_counted(m, cap->get_session());
  }

  // should we increase max_size?
  // 权威文件还要核实截断后的写入范围。
  if (in->is_auth() && in->is_file())
    check_inode_max_size(in);
}


// 从等待队列恢复后按客户端重新定位失效能力。
void Locker::revoke_stale_cap(CInode *in, client_t client)
{
  dout(7) << __func__ << " client." << client << " on " << *in << dendl;
  Capability *cap = in->get_client_cap(client);
  // 等待中能力可能已删除，此时无需再撤回。
  if (!cap)
    return;

  // 正在撤销写权时不能假设脏数据已交回，转入客户端驱逐。
  if (cap->revoking() & CEPH_CAP_ANY_WR) {
    CachedStackStringStream css;
    mds->evict_client(client.v, false, g_conf()->mds_session_blocklist_on_timeout, *css, nullptr);
    return;
  }

  // 其余情况直接撤销，再检查是否遗留可写范围。
  cap->revoke();

  // 权威端仍有该客户端的范围记录时标记需要恢复。
  if (in->is_auth() && in->get_inode()->client_ranges.count(cap->get_client()))
    in->state_set(CInode::STATE_NEEDSRECOVER);

  // 能力正在导出时不在原端继续评估。
  if (in->state_test(CInode::STATE_EXPORTINGCAPS))
    return;

  // 逐把推动可能在等待能力归还的过渡锁。
  if (!in->filelock.is_stable())
    eval_gather(&in->filelock);
  if (!in->linklock.is_stable())
    eval_gather(&in->linklock);
  if (!in->authlock.is_stable())
    eval_gather(&in->authlock);
  if (!in->xattrlock.is_stable())
    eval_gather(&in->xattrlock);

  // 权威端重选锁状态，副本报告本地需求变化。
  if (in->is_auth())
    try_eval(in, CEPH_CAP_LOCKS);
  else
    request_inode_file_caps(in);
}

// 按会话批量撤销失效权限，遇到尚在撤回的写权返回失败。
bool Locker::revoke_stale_caps(Session *session)
{
  dout(10) << "revoke_stale_caps for " << session->info.inst.name << dendl;

  // invalidate all caps
  // 推进会话代次，使原代次的能力失效。
  session->inc_cap_gen();

  bool ret = true;
  std::vector<CInode*> to_eval;

  for (auto p = session->caps.begin(); !p.end(); ) {
    Capability *cap = *p;
    ++p;
    // 需关注的能力集中在链表前段，遇到首个普通项即可停止。
    if (!cap->is_notable()) {
      // the rest ones are not being revoked and don't have writeable range
      // and don't want exclusive caps or want file read/write. They don't
      // need recover, they don't affect eval_gather()/try_eval()
      break;
    }

    int revoking = cap->revoking();
    // 未在撤权的能力不参与这轮强制回收。
    if (!revoking)
      continue;

    // 发现写权时停止扫描，但此前已撤销的项仍要收尾。
    if (revoking & CEPH_CAP_ANY_WR) {
      ret = false;
      break;
    }

    int issued = cap->issued();
    CInode *in = cap->get_inode();
    dout(10) << " revoking " << ccap_string(issued) << " on " << *in << dendl;
    int revoked = cap->revoke();
    // 目录操作权限失去后，对应锁缓存也不能继续使用。
    if (revoked & CEPH_CAP_ANY_DIR_OPS)
      eval_lock_caches(cap);

    // 遗留写入范围可能对应未上报的文件长度。
    if (in->is_auth() &&
	in->get_inode()->client_ranges.count(cap->get_client()))
      in->state_set(CInode::STATE_NEEDSRECOVER);

    // eval lock/inode may finish contexts, which may modify other cap's position
    // in the session->caps.
    to_eval.push_back(in);
  }

  // 扫描结束后再评估受影响对象，避免重入改变链表次序。
  for (auto in : to_eval) {
    // 正在导出能力的 inode 由迁移路径接手。
    if (in->state_test(CInode::STATE_EXPORTINGCAPS))
      continue;

    if (!in->filelock.is_stable())
      eval_gather(&in->filelock);
    if (!in->linklock.is_stable())
      eval_gather(&in->linklock);
    if (!in->authlock.is_stable())
      eval_gather(&in->authlock);
    if (!in->xattrlock.is_stable())
      eval_gather(&in->xattrlock);

    // 根据当前归属在本地调整或上报需求。
    if (in->is_auth())
      try_eval(in, CEPH_CAP_LOCKS);
    else
      request_inode_file_caps(in);
  }

  return ret;
}

// 会话恢复后重新检查旧能力是否需要补发。
void Locker::resume_stale_caps(Session *session)
{
  dout(10) << "resume_stale_caps for " << session->info.inst.name << dendl;

  bool lazy = session->info.has_feature(CEPHFS_FEATURE_LAZY_CAP_WANTED);
  for (xlist<Capability*>::iterator p = session->caps.begin(); !p.end(); ) {
    Capability *cap = *p;
    ++p;
    // 支持延迟上报需求时只扫描前部需关注的能力。
    if (lazy && !cap->is_notable())
      break; // see revoke_stale_caps()

    CInode *in = cap->get_inode();
    ceph_assert(in->is_head());
    dout(10) << " clearing stale flag on " << *in << dendl;

    // 导出期间记录待评估标记，避免与迁移同时发放。
    if (in->state_test(CInode::STATE_EXPORTINGCAPS)) {
      // if export succeeds, the cap will be removed. if export fails,
      // we need to re-issue the cap if it's not stale.
      in->state_set(CInode::STATE_EVALSTALECAPS);
      continue;
    }

    // 副本或没有触发整组发放的权威端单独补发此能力。
    if (!in->is_auth() || !eval(in, CEPH_CAP_LOCKS))
      issue_caps(in, cap);
  }
}

// 清除失效会话的目录项租约，使锁能继续收敛。
void Locker::remove_stale_leases(Session *session)
{
  dout(10) << "remove_stale_leases for " << session->info.inst.name << dendl;
  xlist<ClientLease*>::iterator p = session->leases.begin();
  while (!p.end()) {
    ClientLease *l = *p;
    // 删除会使当前节点脱链，先保存下一项。
    ++p;
    CDentry *parent = static_cast<CDentry*>(l->parent);
    dout(15) << " removing lease on " << *parent << dendl;
    parent->remove_client_lease(l, this);
  }
}


// 权威端未定或尚未激活时保留 inode，稍后重新汇总需求。
class C_MDL_RequestInodeFileCaps : public LockerContext {
  // 等待期间通过指针引用防止副本被逐出。
  CInode *in;
public:
  C_MDL_RequestInodeFileCaps(Locker *l, CInode *i) : LockerContext(l), in(i) {
    in->get(CInode::PIN_PTRWAITER);
  }
  void finish(int r) override {
    // 若本端已经成为权威端，就无需再向外申请。
    if (!in->is_auth())
      locker->request_inode_file_caps(in);
    in->put(CInode::PIN_PTRWAITER);
  }
};

// 副本只在汇总需求改变时向权威端报告。
void Locker::request_inode_file_caps(CInode *in)
{
  ceph_assert(!in->is_auth());

  // 排除永远不允许的位和仅在本地需要的固定权。
  int wanted = in->get_caps_wanted() & in->get_caps_allowed_ever() & ~CEPH_CAP_PIN;
  if (wanted != in->replica_caps_wanted) {
    // wait for single auth
    // 迁移期间等归属明确后重新计算，避免发往旧端。
    if (in->is_ambiguous_auth()) {
      in->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, 
                     new C_MDL_RequestInodeFileCaps(this, in));
      return;
    }

    mds_rank_t auth = in->authority().first;
    // 权威端仍在重加入时，延后到可处理请求再发送。
    if (mds->is_cluster_degraded() &&
	mds->mdsmap->get_state(auth) == MDSMap::STATE_REJOIN) {
      mds->wait_for_active_peer(auth, new C_MDL_RequestInodeFileCaps(this, in));
      return;
    }

    dout(7) << "request_inode_file_caps " << ccap_string(wanted)
            << " was " << ccap_string(in->replica_caps_wanted) 
            << " on " << *in << " to mds." << auth << dendl;

    // 记录本轮汇总值，用于后续比较去重。
    in->replica_caps_wanted = wanted;

    if (!mds->is_cluster_degraded() ||
	mds->mdsmap->is_clientreplay_or_active_or_stopping(auth))
      mds->send_message_mds(make_message<MInodeFileCaps>(in->ino(), in->replica_caps_wanted), auth);
  }
}

// 权威端按来源 rank 更新该副本的客户端需求。
void Locker::handle_inode_file_caps(const cref_t<MInodeFileCaps> &m)
{
  // nobody should be talking to us during recovery.
  // 已准备进入重放阶段时保留原消息，其他过早消息视为异常。
  if (mds->get_state() < MDSMap::STATE_CLIENTREPLAY) {
    if (mds->get_want_state() >= MDSMap::STATE_CLIENTREPLAY) {
      mds->wait_for_replay(new C_MDS_RetryMessage(mds, m));
      return;
    }
    ceph_abort_msg("got unexpected message during recovery");
  }

  // ok
  // 消息所指 inode 应已在本端缓存且由本端管理。
  CInode *in = mdcache->get_inode(m->get_ino());
  mds_rank_t from = mds_rank_t(m->get_source().num());

  ceph_assert(in);
  ceph_assert(in->is_auth());

  dout(7) << "handle_inode_file_caps replica mds." << from << " wants caps " << ccap_string(m->get_caps()) << " on " << *in << dendl;

  if (mds->logger) mds->logger->inc(l_mdss_handle_inode_file_caps);

  // 替换该来源的需求后重新评估受能力影响的锁。
  in->set_mds_caps_wanted(from, m->get_caps());

  try_eval(in, CEPH_CAP_LOCKS);
}


// 解冻或文件锁稳定后重新检查写入范围。
class C_MDL_CheckMaxSize : public LockerContext {
  // 等待引用保护的是原 inode，完成时仍需验证归属。
  CInode *in;
  // 保存申请的写入上限，单位为字节。
  uint64_t new_max_size;
  // 保存上报的文件长度，零表示本次不更新长度。
  uint64_t newsize;
  // 与文件长度一起重验的修改时间。
  utime_t mtime;

public:
  C_MDL_CheckMaxSize(Locker *l, CInode *i, uint64_t _new_max_size,
                     uint64_t _newsize, utime_t _mtime) :
    LockerContext(l), in(i),
    new_max_size(_new_max_size), newsize(_newsize), mtime(_mtime)
  {
    // 在异步等待期间保留对象。
    in->get(CInode::PIN_PTRWAITER);
  }
  void finish(int r) override {
    // 只在本端仍有权威时按正常取锁规则重试。
    if (in->is_auth())
      locker->check_inode_max_size(in, false, new_max_size, newsize, mtime);
    in->put(CInode::PIN_PTRWAITER);
  }
};

// 按文件布局为后续写入预留空间，结果为字节数。
uint64_t Locker::calc_new_max_size(const CInode::inode_const_ptr &pi, uint64_t size)
{
  // 先加一再翻倍，空文件也有非零增长起点。
  uint64_t new_max = (size + 1) << 1;
  uint64_t max_inc = g_conf()->mds_client_writeable_range_max_inc_objs;
  // 正数限制以对象数配置，转换为字节后约束本次增量。
  if (max_inc > 0) {
    max_inc *= pi->layout.object_size;
    new_max = std::min(new_max, size + max_inc);
  }
  // 最后按布局步长向上对齐，结果可能超过对齐前的限制。
  return round_up_to(new_max, pi->get_layout_size_increment());
}

// 只读比较投影范围与当前写者，返回真表示需要修改。
bool Locker::check_client_ranges(CInode *in, uint64_t size)
{
  const auto& latest = in->get_projected_inode();
  uint64_t ms;
  // 缺少布局时没有可据以扩展的字节上限。
  if (latest->has_layout()) {
    ms = calc_new_max_size(latest, size);
  } else {
    // Layout-less directories like ~mds0/, have zero size
    ms = 0;
  }

  auto it = latest->client_ranges.begin();
  // 按客户端编号同步遍历两张有序表。
  for (auto &p : in->client_caps) {
    // 已有写权或仍在申请写权的客户端都需要范围。
    if ((p.second.issued() | p.second.wanted()) & CEPH_CAP_ANY_FILE_WR) {
      if (it == latest->client_ranges.end())
	return true;
      if (it->first != p.first)
	return true;
      // 现有范围只扩不缩，较大的旧上限无需更新。
      if (ms > it->second.range.last)
	return true;
      ++it;
    }
  }
  // 范围表剩余记录属于已退出的写者。
  return it != latest->client_ranges.end();
}

// 在可写投影上合并客户端范围，另行报告是否新增或扩大。
bool Locker::calc_new_client_ranges(CInode *in, uint64_t size, bool *max_increased)
{
  const auto& latest = in->get_projected_inode();
  uint64_t ms;
  if (latest->has_layout()) {
    ms = calc_new_max_size(latest, size);
  } else {
    // Layout-less directories like ~mds0/, have zero size
    ms = 0;
  }

  auto pi = in->_get_projected_inode();
  bool updated = false;

  // increase ranges as appropriate.
  // shrink to 0 if no WR|BUFFER caps issued.
  // 两个有序集合共用单向游标，避免为每位写者重新查找。
  auto it = pi->client_ranges.begin();
  for (auto &p : in->client_caps) {
    if ((p.second.issued() | p.second.wanted()) & CEPH_CAP_ANY_FILE_WR) {
      // 当前写者之前未匹配的记录已经失效。
      while (it != pi->client_ranges.end() && it->first < p.first) {
	it = pi->client_ranges.erase(it);
	updated = true;
      }

      if (it != pi->client_ranges.end() && it->first == p.first) {
	// 同一客户端保留原范围，只提高末端上限。
	if (ms > it->second.range.last) {
	  it->second.range.last = ms;
	  updated = true;
	  if (max_increased)
	    *max_increased = true;
	}
      } else {
	// 新写者从当前 inode 版本前一个快照边界开始跟踪。
	it = pi->client_ranges.emplace_hint(it, std::piecewise_construct,
					    std::forward_as_tuple(p.first),
					    std::forward_as_tuple());
	it->second.range.last = ms;
	it->second.follows = in->first - 1;
	updated = true;
	if (max_increased)
	  *max_increased = true;
      }
      // 同步能力上的可写标志，供后续回收检查。
      p.second.mark_clientwriteable();
      ++it;
    } else {
      p.second.clear_clientwriteable();
    }
  }
  // 清除最后一位写者之后残留的旧范围。
  while (it != pi->client_ranges.end()) {
    it = pi->client_ranges.erase(it);
    updated = true;
  }
  if (updated) {
    // 范围表是否为空决定整个 inode 的可写跟踪状态。
    if (pi->client_ranges.empty())
      in->clear_clientwriteable();
    else
      in->mark_clientwriteable();
  }
  return updated;
}

// 权威文件长度或写入范围变化时，提交一笔受文件写锁保护的更新。
bool Locker::check_inode_max_size(CInode *in, bool force_wrlock,
				  uint64_t new_max_size, uint64_t new_size,
				  utime_t new_mtime)
{
  ceph_assert(in->is_auth());
  ceph_assert(in->is_file());

  const auto& latest = in->get_projected_inode();
  uint64_t size = latest->size;
  // 零长度在此接口表示不更新，不能用它请求截断。
  bool update_size = new_size > 0;

  if (update_size) {
    // 只采纳不倒退的长度和时间，避免旧上报覆盖新投影。
    new_size = size = std::max(size, new_size);
    new_mtime = std::max(new_mtime, latest->mtime);
    if (latest->size == new_size && latest->mtime == new_mtime)
      update_size = false;
  }

  // 以请求上限和文件长度中的较大值检查写者范围。
  bool new_ranges = check_client_ranges(in, std::max(new_max_size, size));
  // 两类数据都未变化时不提交日志。
  if (!update_size && !new_ranges) {
    dout(20) << "check_inode_max_size no-op on " << *in << dendl;
    return false;
  }

  dout(10) << "check_inode_max_size new_ranges " << new_ranges
	   << " update_size " << update_size
	   << " on " << *in << dendl;

  // 冻结期间保存参数，解冻后重新比较，当前返回假。
  if (in->is_frozen()) {
    dout(10) << "check_inode_max_size frozen, waiting on " << *in << dendl;
    in->add_waiter(CInode::WAIT_UNFREEZE,
		   new C_MDL_CheckMaxSize(this, in, new_max_size, new_size, new_mtime));
    return false;
  // 非强制路径必须先使文件锁允许当前独占客户端写入。
  } else if (!force_wrlock && !in->filelock.can_wrlock(in->get_loner())) {
    // lock?
    if (in->filelock.is_stable()) {
      auto wanted = in->get_caps_wanted();
      // 有唯一写者时优先独占，否则切换为集中锁定。
      if (in->get_target_loner() >= 0 && (wanted & CEPH_CAP_ANY_FILE_WR)) {
        dout(10) << "check_inode_max_size requesting file_excl for wanted caps " << ccap_string(wanted) << " " << *in << dendl;
        file_excl(&in->filelock);
      } else {
        simple_lock(&in->filelock);
      }
    }
    // 状态变化可能异步完成，仍不可写才登记稳定等待。
    if (!in->filelock.can_wrlock(in->get_loner())) {
      dout(10) << "check_inode_max_size can't wrlock, waiting on " << *in << dendl;
      in->filelock.add_waiter(SimpleLock::WAIT_STABLE,
			      new C_MDL_CheckMaxSize(this, in, new_max_size, new_size, new_mtime));
      return false;
    }
  }

  // 为投影绑定当前日志段并预留新的 inode 版本。
  MutationRef mut(new MutationImpl());
  mut->ls = mds->mdlog->get_current_segment();
    
  auto pi = in->project_inode(mut);
  pi.inode->version = in->pre_dirty();

  bool max_increased = false;
  // 区分范围发生变化和上限实际扩大，后者需要及时催刷。
  if (new_ranges &&
      calc_new_client_ranges(in, std::max(new_max_size, size), &max_increased)) {
    dout(10) << "check_inode_max_size client_ranges "
	     << in->get_previous_projected_inode()->client_ranges
	     <<  " -> " << pi.inode->client_ranges << dendl;
  }

  if (update_size) {
    dout(10) << "check_inode_max_size size " << pi.inode->size << " -> " << new_size << dendl;
    // 文件长度与递归字节统计同步更新。
    pi.inode->size = new_size;
    pi.inode->rstat.rbytes = new_size;
    dout(10) << "check_inode_max_size mtime " << pi.inode->mtime << " -> " << new_mtime << dendl;
    pi.inode->mtime = new_mtime;
    // 修改时间前进时连带推进变更时间及递归统计时间。
    if (new_mtime > pi.inode->ctime) {
      pi.inode->ctime = new_mtime;
      if (new_mtime > pi.inode->rstat.rctime)
	pi.inode->rstat.rctime = new_mtime;
    }
  }

  // use EOpen if the file is still open; otherwise, use EUpdate.
  // this is just an optimization to push open files forward into
  // newer log segments.
  LogEvent *le;
  EMetaBlob *metablob;
  // 仍有能力需求的当前版本用打开事件保留恢复信息。
  if (in->is_any_caps_wanted() && in->last == CEPH_NOSNAP) {   
    EOpen *eo = new EOpen(mds->mdlog);
    eo->add_ino(in->ino());
    metablob = &eo->metablob;
    le = eo;
  } else {
    // 其余情况只记录普通元数据更新。
    EUpdate *eu = new EUpdate(mds->mdlog, "check_inode_max_size");
    metablob = &eu->metablob;
    le = eu;
  }

  // 将父目录统计、主目录项和脏 inode 放入同一日志事件。
  mdcache->predirty_journal_parents(mut, metablob, in, 0, PREDIRTY_PRIMARY);
  // no cow, here!
  CDentry *parent = in->get_projected_parent_dn();
  metablob->add_primary_dentry(parent, in, true);
  mdcache->journal_dirty_inode(mut.get(), metablob, in);

  // 提交后由文件更新回调发布投影并共享上限。
  mds->mdlog->submit_entry(le, new C_Locker_FileUpdate_finish(this, in, mut,
      UPDATE_SHAREMAX, ref_t<MClientCaps>()));
  // 在日志完成前用写引用和权威固定保护本次变更。
  wrlock_force(&in->filelock, mut);  // wrlock for duration of journal
  mut->auth_pin(in);

  // make max_size _increase_ timely
  // 扩大上限时主动催刷，减少客户端等待，返回真仅表示已提交。
  if (max_increased)
    mds->mdlog->flush();

  return true;
}


// 按最近通知的目标权限筛选写者，向其发送最新写入上限。
void Locker::share_inode_max_size(CInode *in, Capability *only_cap)
{
  /*
   * only share if currently issued a WR cap.  if client doesn't have it,
   * file_max doesn't matter, and the client will get it if/when they get
   * the cap later.
   */
  dout(10) << "share_inode_max_size on " << *in << dendl;
  map<client_t, Capability>::iterator it;
  if (only_cap)
    it = in->client_caps.find(only_cap->get_client());
  else
    it = in->client_caps.begin();
  for (; it != in->client_caps.end(); ++it) {
    const client_t client = it->first;
    Capability *cap = &it->second;
    // 抑制期间跳过单独通知，此处也会跳过循环末尾的 only_cap 退出判断。
    if (cap->is_suppress())
      continue;
    if (cap->pending() & (CEPH_CAP_FILE_WR|CEPH_CAP_FILE_BUFFER)) {
      dout(10) << "share_inode_max_size with client." << client << dendl;
      if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_grant);
      // 权限位不变也要增加消息序号，区分新的范围通知。
      cap->inc_last_seq();
      auto m = make_message<MClientCaps>(CEPH_CAP_OP_GRANT,
                                         in->ino(),
                                         in->find_snaprealm()->inode->ino(),
                                         cap->get_cap_id(),
                                         cap->get_last_seq(),
                                         cap->pending(),
                                         cap->wanted(), 0,
                                         cap->get_mseq(),
                                         cap->get_last_issue(),
                                         mds->get_osd_epoch_barrier());
      // 编码各客户端自己的范围并交给所属会话。
      in->encode_cap_message(m, cap);
      mds->send_message_client_counted(m, cap->get_session());
    }
    if (only_cap)
      break;
  }
}

// 判断缺失的能力是否正在等待持锁变更完成。
bool Locker::_need_flush_mdlog(CInode *in, int wanted, bool lock_state_any)
{
  /* flush log if caps are wanted by client but corresponding lock is unstable and locked by
   * pending mutations. */
  // 宽松模式检查所有占用，通常只检查过渡中仍被持有的对应锁。
  if (((wanted & (CEPH_CAP_FILE_RD|CEPH_CAP_FILE_WR|CEPH_CAP_FILE_SHARED|CEPH_CAP_FILE_EXCL)) &&
       (lock_state_any ? in->filelock.is_locked() : in->filelock.is_unstable_and_locked())) ||
      ((wanted & (CEPH_CAP_AUTH_SHARED|CEPH_CAP_AUTH_EXCL)) &&
       (lock_state_any ? in->authlock.is_locked() : in->authlock.is_unstable_and_locked())) ||
      ((wanted & (CEPH_CAP_LINK_SHARED|CEPH_CAP_LINK_EXCL)) &&
       (lock_state_any ? in->linklock.is_locked() : in->linklock.is_unstable_and_locked())) ||
      ((wanted & (CEPH_CAP_XATTR_SHARED|CEPH_CAP_XATTR_EXCL)) &&
       (lock_state_any ? in->xattrlock.is_locked() : in->xattrlock.is_unstable_and_locked())))
    return true;
  return false;
}

// 按发放序号合并客户端需求，避免迟到消息误删新需求。
void Locker::adjust_cap_wanted(Capability *cap, int wanted, int issue_seq)
{
  // 序号吻合才可整体替换期望集合。
  if (ceph_seq_cmp(issue_seq, cap->get_last_issue()) == 0) {
    dout(10) << " wanted " << ccap_string(cap->wanted())
	     << " -> " << ccap_string(wanted) << dendl;
    cap->set_wanted(wanted);
  // 旧消息只接受新增位，纯缩减直接忽略。
  } else if (wanted & ~cap->wanted()) {
    dout(10) << " wanted " << ccap_string(cap->wanted())
	     << " -> " << ccap_string(wanted)
	     << " (added caps even though we had seq mismatch!)" << dendl;
    cap->set_wanted(wanted | cap->wanted());
  } else {
    dout(10) << " NOT changing wanted " << ccap_string(cap->wanted())
	     << " -> " << ccap_string(wanted)
	     << " (issue_seq " << issue_seq << " != last_issue "
	     << cap->get_last_issue() << ")" << dendl;
    return;
  }

  CInode *cur = cap->get_inode();
  // 副本更新汇总后即返回，打开事件由权威端记录。
  if (!cur->is_auth()) {
    request_inode_file_caps(cur);
    return;
  }

  if (cap->wanted()) {
    // 有数据读写需求的恢复对象优先处理。
    if (cur->state_test(CInode::STATE_RECOVERING) &&
	(cap->wanted() & (CEPH_CAP_FILE_RD |
			  CEPH_CAP_FILE_WR))) {
      mds->mdcache->recovery_queue.prioritize(cur);
    }

    // 打开文件表要求记录时把当前版本写入打开事件。
    if (mdcache->open_file_table.should_log_open(cur)) {
      ceph_assert(cur->last == CEPH_NOSNAP);
      EOpen *le = new EOpen(mds->mdlog);
      le->add_clean_inode(cur);
      mds->mdlog->submit_entry(le);
    }
  }
}

// 通过推动当前版本同步，促使客户端交还历史版本数据。
void Locker::snapflush_nudge(CInode *in)
{
  ceph_assert(in->last != CEPH_NOSNAP);
  // 已没有快照能力持有者时无需催促。
  if (in->client_snap_caps.empty())
    return;

  CInode *head = mdcache->get_inode(in->ino());
  // head inode gets unpinned when snapflush starts. It might get trimmed
  // before snapflush finishes.
  // 当前版本可能不在缓存中，不能继续访问其锁。
  if (!head)
    return;

  ceph_assert(head->is_auth());
  // 当前版本已无待回写记录时结束。
  if (head->client_need_snapflush.empty())
    return;

  SimpleLock *hlock = head->get_lock(CEPH_LOCK_IFILE);
  // 文件锁无法推进时改找另一把稳定但未同步的锁。
  if (hlock->get_state() == LOCK_SYNC || !hlock->is_stable()) {
    hlock = NULL;
    for (int i = 0; i < num_cinode_locks; i++) {
      SimpleLock *lock = head->get_lock(cinode_lock_info[i].lock);
      if (lock->get_state() != LOCK_SYNC && lock->is_stable()) {
	hlock = lock;
	break;
      }
    }
  }
  if (hlock) {
    // 用匿名读要求同步，避免保留独占写权限。
    _rdlock_kick(hlock, true);
  } else {
    // also, requeue, in case of unstable lock
    // 暂无可推进的锁，重新加入待回写链表。
    need_snapflush_inodes.push_back(&in->item_to_flush);
  }
}

// 首次入队时记录等待起点，重复标记不延后检查。
void Locker::mark_need_snapflush_inode(CInode *in)
{
  ceph_assert(in->last != CEPH_NOSNAP);
  if (!in->item_to_flush.is_on_list()) {
    need_snapflush_inodes.push_back(&in->item_to_flush);
    utime_t now = ceph_clock_now();
    in->last_dirstat_prop = now;
    dout(10) << "mark_need_snapflush_inode " << *in << " - added at " << now << dendl;
  }
}

// 按客户端查询是否还有未完成的撤权。
bool Locker::is_revoking_any_caps_from(client_t client)
{
  auto it = revoking_caps_by_client.find(client);
  // 客户端不存在或对应链表为空都表示没有在途撤回。
  if (it == revoking_caps_by_client.end())
    return false;
  return !it->second.empty();
}

// 为指定客户端补齐严格早于上界的空快照回写。
void Locker::_do_null_snapflush(CInode *head_in, client_t client, snapid_t last)
{
  dout(10) << "_do_null_snapflush client." << client << " on " << *head_in << dendl;
  for (auto p = head_in->client_need_snapflush.begin();
       p != head_in->client_need_snapflush.end() && p->first < last; ) {
    snapid_t snapid = p->first;
    auto &clients = p->second;
    // 先移动游标，移除最后一个客户端可能同时删除当前快照项。
    ++p;  // be careful, q loop below depends on this

    if (clients.count(client)) {
      dout(10) << " doing async NULL snapflush on " << snapid << " from client." << client << dendl;
      // 定位覆盖该快照的旧版本，以零脏位走同一套完成流程。
      CInode *sin = mdcache->pick_inode_snap(head_in, snapid - 1);
      ceph_assert(sin);
      ceph_assert(sin->first <= snapid);
      _do_snap_update(sin, snapid, 0, sin->first - 1, client, ref_t<MClientCaps>(), ref_t<MClientCaps>());
      // 从当前版本核销该客户端的快照等待。
      head_in->remove_need_snapflush(sin, snapid, client);
    }
  }
}


// 消息回写和请求附带的归还共用冻结判断，保持先后顺序。
bool Locker::should_defer_client_cap_frozen(CInode *in)
{
  // 已冻结时一律延后。
  if (in->is_frozen())
    return true;

  /*
   * This policy needs to be AT LEAST as permissive as allowing a client
   * request to go forward, or else a client request can release something,
   * the release gets deferred, but the request gets processed and deadlocks
   * because when the caps can't get revoked.
   *
   * No auth_pin implies that there is no unstable lock and @in is not auth
   * pinnned by client request. If parent dirfrag is auth pinned by a lock
   * cache, later request from lock cache owner may forcibly auth pin the @in.
   */
  // 正在冻结且没有权威固定时，还需检查父分片的锁缓存。
  if (in->is_freezing() && in->get_num_auth_pins() == 0) {
    CDir* dir = in->get_parent_dir();
    // 缓存可能允许后续请求继续固定对象，不能把它依赖的归还堵住。
    if (!dir || !dir->is_auth_pinned_by_lock_cache())
      return true;
  }
  return false;
}

// 快照表提交后按 inode 编号唤回整队能力消息。
class C_Locker_RetryClientCapsForSnap : public LockerContext {
  // 只记录编号，重试时重新查找可能已经迁移的对象。
  inodeno_t ino;
public:
  C_Locker_RetryClientCapsForSnap(Locker *l, inodeno_t i) :
    LockerContext(l), ino(i) {}
  // 回调触发重新分派，消息可能还需等待另一笔快照事务。
  void finish(int r) override {
    locker->retry_client_caps_for_snap(ino);
  }
};

/*
 * A snap create/destroy is prepared on every rank (notify_prep) before the
 * snapserver agrees. Once the requesting rank commits it, it notifies the
 * clients and sends MMDSSnapUpdate to the other ranks at the same time.
 * Until a rank handles that update, its realms do not know the new seq,
 * but a client may already have flushed caps to it with follows set to
 * the new seq (or a FLUSHSNAP for the new snap). The COW for that flush
 * would find no snap in the realm and silently skip the snapped inode and
 * dentry, losing the snapshot's view of the inode. Wait for the snap
 * update instead.
 *
 * Later cap messages for the same inode are queued behind a held one so
 * that they are still handled in order.
 */
// 识别客户端已看到、但本 rank 尚未提交的快照，避免写时复制遗漏旧版本。
bool Locker::should_defer_client_caps_for_snap(const cref_t<MClientCaps> &m)
{
  const inodeno_t ino = m->get_ino();
  // 同一 inode 已有等待消息时直接排到队尾，后到消息不能超车。
  if (auto it = caps_waiting_for_snap.find(ino); it != caps_waiting_for_snap.end()) {
    dout(7) << "handle_client_caps on " << ino << " tid " << m->get_client_tid()
	    << " queued behind " << it->second.size()
	    << " cap message(s) waiting for snap update" << dendl;
    it->second.push_back(m);
    return true;
  }

  CInode *head_in = mdcache->get_inode(ino);
  // 只有本地权威版本会据此更新快照数据。
  if (!head_in || !head_in->is_auth()) {
    return false;
  }

  const snapid_t follows = m->get_snap_follows();
  snapid_t first, last = CEPH_NOSNAP;
  // 快照回写对应客户端所知的下一个快照。
  if (m->get_op() == CEPH_CAP_OP_FLUSHSNAP) {
    /*
     * The capsnap is for the first snap after follows that the client
     * knows of, and the flush goes to the first snap after follows in the
     * realm here. That is the same snap unless one between follows and it
     * is not committed on this rank yet: this rank knows no snap after
     * follows, or ops from different ranks committed here out of order.
     * Snaps after the one the realm has do not matter; notify_prep makes
     * every new op pending here before any client is told about it.
     */
    // 从紧随客户端边界的编号开始查找尚未提交的快照。
    first = follows + 1;
    SnapRealm *realm = head_in->find_snaprealm();
    // 本地已知的下一个快照本身不在待查区间内。
    if (snapid_t next = realm->get_snap_following(follows); next != CEPH_NOSNAP) {
      last = next - 1;
    }
  // 普通脏回写只有越过本地快照域最新序号才可能需要等待。
  } else if (m->get_dirty() && follows > 0) {
    // follows is the client's realm seq
    SnapRealm *realm = head_in->find_snaprealm();
    if (follows <= realm->get_newest_seq()) {
      return false;
    }
    // 从客户端报告的边界起查，上界沿用 CEPH_NOSNAP。
    first = follows;
  } else {
    return false;
  }

  // 在闭区间内选快照编号最小的待提交事务，编号有缺口但没有待提交事务时无需等待。
  version_t tid = mds->snapclient->get_pending_tid(first, last);
  if (!tid) {
    return false;
  }

  dout(7) << "handle_client_caps " << ceph_cap_op_name(m->get_op())
	  << " follows " << follows << " on " << *head_in
	  << ", waiting for snap update (snap table tid " << tid << ")" << dendl;
  // 队列持有消息引用，提交回调只保存 inode 号，后续消息共用这次等待。
  caps_waiting_for_snap[ino].push_back(m);
  mds->snapclient->wait_for_commit(tid, new C_Locker_RetryClientCapsForSnap(this, ino));
  return true;
}

// 逐条重新投递被快照提交挡住的消息。
void Locker::retry_client_caps_for_snap(inodeno_t ino)
{
  auto it = caps_waiting_for_snap.find(ino);
  // 队列已经取走时无需重复处理。
  if (it == caps_waiting_for_snap.end()) {
    return;
  }
  // 先移出旧队列再重入，允许首条消息为下一个事务重建队列。
  auto msgs = std::move(it->second);
  caps_waiting_for_snap.erase(it);

  dout(10) << __func__ << " " << ino << " retrying " << msgs.size()
	   << " cap message(s)" << dendl;
  // in order: if the first one has to wait again, the rest queue behind it
  // 按到达顺序走普通消息重试入口，重新验证会话和权威。
  for (auto& m : msgs) {
    (new C_MDS_RetryMessage(mds, m))->complete(0);
  }
}

// 接收客户端能力更新，分别处理恢复、去重、快照回写与当前版本回写。
void Locker::handle_client_caps(const cref_t<MClientCaps> &m)
{
  client_t client = m->get_source().num();
  snapid_t follows = m->get_snap_follows();
  auto op = m->get_op();
  auto dirty = m->get_dirty();
  dout(7) << "handle_client_caps"
	  << " on " << m->get_ino()
	  << " tid " << m->get_client_tid() << " follows " << follows
	  << " op " << ceph_cap_op_name(op)
	  << " flags 0x" << std::hex << m->flags << std::dec << dendl;

  Session *session = mds->get_session(m);
  // 服务尚未就绪时，只有仍存活的会话值得保留消息。
  if (!mds->is_clientreplay() && !mds->is_active() && !mds->is_stopping()) {
    if (!session) {
      dout(5) << " no session, dropping " << *m << dendl;
      return;
    }
    if (session->is_closed() ||
	session->is_closing() ||
	session->is_killing()) {
      dout(7) << " session closed|closing|killing, dropping " << *m << dendl;
      return;
    }
    // 重连阶段提前登记未完成的脏权限，供缓存恢复判断。
    if ((mds->is_reconnect() || mds->get_want_state() == MDSMap::STATE_RECONNECT) &&
	dirty && m->get_client_tid() > 0 &&
	!session->have_completed_flush(m->get_client_tid())) {
      mdcache->set_reconnected_dirty_caps(client, m->get_ino(), dirty,
					  op == CEPH_CAP_OP_FLUSHSNAP);
    }
    // 原消息等客户端重放阶段再处理。
    mds->wait_for_replay(new C_MDS_RetryMessage(mds, m));
    return;
  }

  // 快照顺序检查先于事务去重，后到的消息也不能越过队首。
  if (should_defer_client_caps_for_snap(m)) {
    return;
  }

  if (mds->logger) mds->logger->inc(l_mdss_handle_client_caps);
  if (dirty) {
      if (mds->logger) mds->logger->inc(l_mdss_handle_client_caps_dirty);
  }

  CInode *head_in = mdcache->get_inode(m->get_ino());
  // 已完成的正事务号表示重发，只补确认而不重复应用脏字段。
  if (m->get_client_tid() > 0 && session &&
      session->have_completed_flush(m->get_client_tid())) {
    dout(7) << "handle_client_caps already flushed tid " << m->get_client_tid()
	    << " for client." << client << dendl;
    ref_t<MClientCaps> ack;
    // 快照确认和普通确认的能力标识字段不同。
    if (op == CEPH_CAP_OP_FLUSHSNAP) {
      if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_flushsnap_ack);
      ack = make_message<MClientCaps>(CEPH_CAP_OP_FLUSHSNAP_ACK, m->get_ino(), 0, 0, 0, 0, 0, dirty, 0, 0, mds->get_osd_epoch_barrier());
      maybe_set_subvolume_id(head_in, ack);
    } else {
      if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_flush_ack);
      ack = make_message<MClientCaps>(CEPH_CAP_OP_FLUSH_ACK, m->get_ino(), 0, m->get_cap_id(), m->get_seq(), m->get_caps(), 0, dirty, 0, 0, mds->get_osd_epoch_barrier());
      maybe_set_subvolume_id(head_in, ack);
    }
    // 原样返回客户端的快照边界和事务号，便于匹配在途请求。
    ack->set_snap_follows(follows);
    ack->set_client_tid(m->get_client_tid());
    mds->send_message_client_counted(ack, m->get_connection());
    // 重复快照回写到此结束，普通回写还可能附带新的能力需求。
    if (op == CEPH_CAP_OP_FLUSHSNAP) {
      return;
    } else {
      // fall-thru because the message may release some caps
      // 清掉本地脏标记，余下部分按普通更新继续。
      dirty = false;
      op = CEPH_CAP_OP_UPDATE;
    }
  }

  // "oldest flush tid" > 0 means client uses unique TID for each flush
  // 客户端给出的最早在途编号允许会话裁剪更早的去重记录。
  if (m->get_oldest_flush_tid() > 0 && session) {
    if (session->trim_completed_flushes(m->get_oldest_flush_tid())) {
      // 将变化的会话记到当前日志段，供后续持久化。
      mds->mdlog->get_current_segment()->touched_sessions.insert(session->info.inst.name);

      if (session->get_num_trim_flushes_warnings() > 0 &&
	  session->get_num_completed_flushes() * 2 < g_conf()->mds_max_completed_flushes)
	session->reset_num_trim_flushes_warnings();
    } else {
      if (session->get_num_completed_flushes() >=
	  (g_conf()->mds_max_completed_flushes << session->get_num_trim_flushes_warnings())) {
	session->inc_num_trim_flushes_warnings();
	CachedStackStringStream css;
	*css << "client." << session->get_client() << " does not advance its oldest_flush_tid ("
	     << m->get_oldest_flush_tid() << "), "
	     << session->get_num_completed_flushes()
	     << " completed flushes recorded in session";
	mds->clog->warn() << css->strv();
	dout(20) << __func__ << " " << css->strv() << dendl;
      }
    }
  }

  if (!head_in) {
    // 重放时创建请求可能还没恢复 inode，等重连后再找。
    if (mds->is_clientreplay()) {
      dout(7) << "handle_client_caps on unknown ino " << m->get_ino()
	<< ", will try again after replayed client requests" << dendl;
      mdcache->wait_replay_cap_reconnect(m->get_ino(), new C_MDS_RetryMessage(mds, m));
      return;
    }

    /*
     * "handle_client_caps on unknown ino xxx” is normal after migrating a subtree
     * Sequence of events that cause this are:
     *   - client sends caps message to mds.a
     *   - mds finishes subtree migration, send cap export to client
     *   - mds trim its cache
     *   - mds receives cap messages from client
     */
    dout(7) << "handle_client_caps on unknown ino " << m->get_ino() << ", dropping" << dendl;
    // 正常服务期间迁移后的迟到消息可以直接丢弃。
    return;
  }

  // 本地尚未看到客户端指定的存储映射时设置纪元屏障。
  if (m->osd_epoch_barrier && !mds->objecter->have_map(m->osd_epoch_barrier)) {
    // Pause RADOS operations until we see the required epoch
    mds->objecter->set_epoch_barrier(m->osd_epoch_barrier);
  }

  // rank 的屏障只能前进，后续应答会带上它。
  if (mds->get_osd_epoch_barrier() < m->osd_epoch_barrier) {
    // Record the barrier so that we will retransmit it to clients
    mds->set_osd_epoch_barrier(m->osd_epoch_barrier);
  }

  dout(10) << " head inode " << *head_in << dendl;

  Capability *cap = 0;
  cap = head_in->get_client_cap(client);
  // 对应客户端能力已消失时不能继续应用消息。
  if (!cap) {
    dout(7) << "handle_client_caps no cap for client." << client << " on " << *head_in << dendl;
    return;
  }  
  ceph_assert(cap);

  // freezing|frozen?
  // 冻结期间保留完整消息，解冻后重新校验身份与序号。
  if (should_defer_client_cap_frozen(head_in)) {
    dout(7) << "handle_client_caps freezing|frozen on " << *head_in << dendl;
    head_in->add_waiter(CInode::WAIT_UNFREEZE, new C_MDS_RetryMessage(mds, m));
    return;
  }
  // 早于当前迁移代次的消息属于旧权威关系。
  if (ceph_seq_cmp(m->get_mseq(), cap->get_mseq()) < 0) {
    dout(7) << "handle_client_caps mseq " << m->get_mseq() << " < " << cap->get_mseq()
	    << ", dropping" << dendl;
    return;
  }

  bool need_unpin = false;

  // flushsnap?
  // 快照回写按快照域定位历史版本，只有权威端能落日志。
  if (op == CEPH_CAP_OP_FLUSHSNAP) {
    if (!head_in->is_auth()) {
      dout(7) << " not auth, ignoring flushsnap on " << *head_in << dendl;
      goto out;
    }

    SnapRealm *realm = head_in->find_snaprealm();
    // 选择严格晚于客户端边界的首个快照。
    snapid_t snap = realm->get_snap_following(follows);
    dout(10) << "  flushsnap follows " << follows << " -> snap " << snap << dendl;

    auto p = head_in->client_need_snapflush.begin();
    // 若还有更早的缺口，临时固定权威并先补空回写。
    if (p != head_in->client_need_snapflush.end() && p->first < snap) {
      head_in->auth_pin(this); // prevent subtree frozen
      need_unpin = true;
      _do_null_snapflush(head_in, client, snap);
    }

    CInode *in = head_in;
    if (snap != CEPH_NOSNAP) {
      // 从快照前一边界定位覆盖目标的 inode 版本。
      in = mdcache->pick_inode_snap(head_in, snap - 1);
      if (in != head_in)
	dout(10) << " snapped inode " << *in << dendl;
    }

    // we can prepare the ack now, since this FLUSHEDSNAP is independent of any
    // other cap ops.  (except possibly duplicate FLUSHSNAP requests, but worst
    // case we get a dup response, so whatever.)
    ref_t<MClientCaps> ack;
    // 只有脏回写需要构造带事务号的确认。
    if (dirty) {
      ack = make_message<MClientCaps>(CEPH_CAP_OP_FLUSHSNAP_ACK, in->ino(), 0, 0, 0, 0, 0, dirty, 0, 0, mds->get_osd_epoch_barrier());
      ack->set_snap_follows(follows);
      ack->set_client_tid(m->get_client_tid());
      ack->set_oldest_flush_tid(m->get_oldest_flush_tid());
      maybe_set_subvolume_id(head_in, ack);
    }

    // 历史版本只接受还在等待该客户端的回写。
    if (in == head_in ||
	(head_in->client_need_snapflush.count(snap) &&
	 head_in->client_need_snapflush[snap].count(client))) {
      dout(7) << " flushsnap snap " << snap
	      << " client." << client << " on " << *in << dendl;

      // this cap now follows a later snap (i.e. the one initiating this flush, or later)
      // 目标仍是当前版本时推进客户端已跟随的快照边界。
      if (in == head_in)
	cap->client_follows = snap < CEPH_NOSNAP ? snap : realm->get_newest_seq();
   
      // 有目标快照时把确认交给日志回调，否则可直接确认。
      _do_snap_update(in, snap, dirty, follows, client, m, ack);

      // 提交后先从当前版本移除该客户端的等待项，历史版本的写引用留到日志完成后释放。
      if (in != head_in)
	head_in->remove_need_snapflush(in, snap, client);
    } else {
      dout(7) << " not expecting flushsnap " << snap << " from client." << client << " on " << *in << dendl;
      // 已经不再等待该客户端时只补发确认。
      if (ack) {
        if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_flushsnap_ack);
	mds->send_message_client_counted(ack, m->get_connection());
      }
    }
    goto out;
  }

  // 普通更新必须匹配能力实例，旧实例的消息不影响新授权。
  if (cap->get_cap_id() != m->get_cap_id()) {
    dout(7) << " ignoring client capid " << m->get_cap_id() << " != my " << cap->get_cap_id() << dendl;
  } else {
    CInode *in = head_in;
    if (follows > 0) {
      in = mdcache->pick_inode_snap(head_in, follows);
      // intermediate snap inodes
      // 逐段跨过客户端边界之后的历史版本，最终回到当前版本。
      while (in != head_in) {
	ceph_assert(in->last != CEPH_NOSNAP);
	if (in->is_auth() && dirty) {
	  dout(10) << " updating intermediate snapped inode " << *in << dendl;
	  // 历史权威版本也需合入脏字段，但不分别发送确认。
	  _do_cap_update(in, NULL, dirty, follows, m, ref_t<MClientCaps>());
	}
	in = mdcache->pick_inode_snap(head_in, in->last);
      }
    }
 
    // head inode, and cap
    ref_t<MClientCaps> ack;

    int caps = m->get_caps();
    // 将客户端声称保留的位限制在服务端曾发出的范围内。
    if (caps & ~cap->issued()) {
      dout(10) << " confirming not issued caps " << ccap_string(caps & ~cap->issued()) << dendl;
      caps &= cap->issued();
    }
    
    // 按消息序号确认实际交还的位，不能只看最近一次通知目标。
    int revoked = cap->confirm_receipt(m->get_seq(), caps);
    dout(10) << " follows " << follows
	     << " retains " << ccap_string(m->get_caps())
	     << " dirty " << ccap_string(dirty)
	     << " on " << *in << dendl;

    // 目录操作权限交还后再检查依赖它的锁缓存。
    if (revoked & CEPH_CAP_ANY_DIR_OPS)
      eval_lock_caches(cap);

    // missing/skipped snapflush?
    //  The client MAY send a snapflush if it is issued WR/EXCL caps, but
    //  presently only does so when it has actual dirty metadata.  But, we
    //  set up the need_snapflush stuff based on the issued caps.
    //  We can infer that the client WONT send a FLUSHSNAP once they have
    //  released all WR/EXCL caps (the FLUSHSNAP always comes before the cap
    //  update/release).
    if (!head_in->client_need_snapflush.empty()) {
      // 已无文件写权且客户端没有待发快照时才可补齐空回写。
      if (!(cap->issued() & CEPH_CAP_ANY_FILE_WR) &&
	  !(m->flags & MClientCaps::FLAG_PENDING_CAPSNAP)) {
	head_in->auth_pin(this); // prevent subtree frozen
	need_unpin = true;
	_do_null_snapflush(head_in, client);
      } else {
	dout(10) << " revocation in progress, not making any conclusions about null snapflushes" << dendl;
      }
    }
    // 客户端确认没有排队快照后清理催促标记。
    if (cap->need_snapflush() && !(m->flags & MClientCaps::FLAG_PENDING_CAPSNAP))
      cap->clear_needsnapflush();

    // 只有权威端为当前版本的脏字段准备普通回写确认。
    if (dirty && in->is_auth()) {
      dout(7) << " flush client." << client << " dirty " << ccap_string(dirty)
	      << " seq " << m->get_seq() << " on " << *in << dendl;
      ack = make_message<MClientCaps>(CEPH_CAP_OP_FLUSH_ACK, in->ino(), 0, cap->get_cap_id(), m->get_seq(),
          m->get_caps(), 0, dirty, 0, cap->get_last_issue(), mds->get_osd_epoch_barrier());
      ack->set_client_tid(m->get_client_tid());
      ack->set_oldest_flush_tid(m->get_oldest_flush_tid());
      maybe_set_subvolume_id(head_in, ack);
    }

    // filter wanted based on what we could ever give out (given auth/replica status)
    // 显式同步请求要求催刷，缺失的权限也可能触发同一动作。
    bool need_flush = m->flags & MClientCaps::FLAG_SYNC;
    int new_wanted = m->get_wanted();
    if (new_wanted != cap->wanted()) {
      // 新需求尚未满足时检查是否有在途日志阻塞对应的锁。
      if (!need_flush && in->is_auth() && (new_wanted & ~cap->pending())) {
	// exapnding caps.  make sure we aren't waiting for a log flush
	need_flush = _need_flush_mdlog(head_in, new_wanted & ~cap->pending());
      }

      // 用发放序号防止迟到的需求缩减覆盖新请求。
      adjust_cap_wanted(cap, new_wanted, m->get_issue_seq());
    }

    // 已提交更新时确认随日志回调发送，本轮只重新评估锁。
    if (in->is_auth() &&
	_do_cap_update(in, cap, dirty, follows, m, ack, &need_flush)) {
      // updated
      eval(in, CEPH_CAP_LOCKS);

      // 评估后仍缺权限时重新判断是否需要刷新日志。
      if (!need_flush && (cap->wanted() & ~cap->pending()))
	need_flush = _need_flush_mdlog(in, cap->wanted() & ~cap->pending());
    } else {
      // no update, ack now.
      // 没有异步更新接管时才直接发送已有确认。
      if (ack) {
        if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_flush_ack);
	mds->send_message_client_counted(ack, m->get_connection());
      }
      
      bool did_issue = eval(in, CEPH_CAP_LOCKS);
      // 整体评估没有发放时单独补齐发起者的需求。
      if (!did_issue && (cap->wanted() & ~cap->pending()))
	issue_caps(in, cap);

      // 尚无发送序号的写者还需收到初始写入上限。
      if (cap->get_last_seq() == 0 &&
	  (cap->pending() & (CEPH_CAP_FILE_WR|CEPH_CAP_FILE_BUFFER))) {
	share_inode_max_size(in, cap);
      }
    }

    // 合并各分支的催刷请求，只在末尾发起一次。
    if (need_flush)
      mds->mdlog->flush();
  }

 out:
  // 归还补空快照时临时持有的固定，日志变更另有自己的固定。
  if (need_unpin)
    head_in->auth_unpin(this);
}


// 请求附带的归还被解冻等待拆出后，独立重试能力部分。
class C_Locker_RetryRequestCapRelease : public LockerContext {
  // 保存归还者身份，不能依赖原请求仍存在。
  client_t client;
  // 复制协议项，避免等待期间引用原消息缓冲区。
  ceph_mds_request_release item;
public:
  C_Locker_RetryRequestCapRelease(Locker *l, client_t c, const ceph_mds_request_release& it) :
    LockerContext(l), client(c), item(it) { }
  // 目录项租约已先处理，重试传空名称和空请求引用。
  void finish(int r) override {
    string dname;
    MDRequestRef null_ref;
    locker->process_request_cap_release(null_ref, client, item, dname);
  }
};

// 解析请求顺带归还的目录项租约和 inode 能力。
void Locker::process_request_cap_release(const MDRequestRef& mdr, client_t client, const ceph_mds_request_release& item,
					 std::string_view dname)
{
  inodeno_t ino = (uint64_t)item.ino;
  uint64_t cap_id = item.cap_id;
  int caps = item.caps;
  int wanted = item.wanted;
  int seq = item.seq;
  int issue_seq = item.issue_seq;
  int mseq = item.mseq;

  CInode *in = mdcache->get_inode(ino);
  // 目标已不在缓存时无需重建对象来归还。
  if (!in)
    return;

  // 带名称时先按当前分片定位目录项，租约独立于能力序号。
  if (dname.length()) {
    frag_t fg = in->pick_dirfrag(dname);
    CDir *dir = in->get_dirfrag(fg);
    if (dir) {
      CDentry *dn = dir->lookup(dname);
      if (dn) {
	// 只移除本客户端仍持有的租约。
	ClientLease *l = dn->get_client_lease(client);
	if (l) {
	  dout(10) << __func__ << " removing lease on " << *dn << dendl;
	  dn->remove_client_lease(l, this);
	} else {
	  dout(7) << __func__ << " client." << client
		  << " doesn't have lease on " << *dn << dendl;
	}
      } else {
	dout(7) << __func__ << " client." << client << " released lease on dn "
		<< dir->dirfrag() << "/" << dname << " which dne" << dendl;
      }
    }
  }

  Capability *cap = in->get_client_cap(client);
  // 目录项部分完成后，缺少能力就无需继续。
  if (!cap)
    return;

  dout(10) << __func__ << " client." << client << " " << ccap_string(caps) << " on " << *in
	   << (mdr ? "" : " (DEFERRED, no mdr)")
	   << dendl;
    
  // 旧迁移代次和旧能力实例都不能修改当前授权。
  if (ceph_seq_cmp(mseq, cap->get_mseq()) < 0) {
    dout(7) << " mseq " << mseq << " < " << cap->get_mseq() << ", dropping" << dendl;
    return;
  }

  if (cap->get_cap_id() != cap_id) {
    dout(7) << " cap_id " << cap_id << " != " << cap->get_cap_id() << ", dropping" << dendl;
    return;
  }

  // 与单独能力消息共用冻结判断，避免归还与请求顺序倒置。
  if (should_defer_client_cap_frozen(in)) {
    dout(7) << " frozen, deferring" << dendl;
    in->add_waiter(CInode::WAIT_UNFREEZE, new C_Locker_RetryRequestCapRelease(this, client, item));
    return;
  }
    
  if (mds->logger) mds->logger->inc(l_mdss_process_request_cap_release);

  // 对端保留集合不能扩大已发放范围。
  if (caps & ~cap->issued()) {
    dout(10) << " confirming not issued caps " << ccap_string(caps & ~cap->issued()) << dendl;
    caps &= cap->issued();
  }
  // 确认撤权后检查目录缓存是否已失去依赖位。
  int revoked = cap->confirm_receipt(seq, caps);
  if (revoked & CEPH_CAP_ANY_DIR_OPS)
    eval_lock_caches(cap);

  // 写权已经交清时补掉该客户端遗留的快照等待。
  if (!in->client_need_snapflush.empty() &&
      (cap->issued() & CEPH_CAP_ANY_FILE_WR) == 0) {
    _do_null_snapflush(in, client);
  }

  // 按发放代次合并客户端下一步需求。
  adjust_cap_wanted(cap, wanted, issue_seq);
  
  // 原请求仍在时暂时抑制单独授权，延迟重试没有这一层保护。
  if (mdr)
    cap->inc_suppress();
  eval(in, CEPH_CAP_LOCKS);
  if (mdr)
    cap->dec_suppress();
  
  // take note; we may need to reissue on this cap later
  // 保存版本化 inode 和最新序号，后续只补发未被其他消息覆盖的授权。
  if (mdr)
    mdr->cap_releases[in->vino()] = cap->get_last_seq();
}

// 冻结结束后重试被请求暂缓的授权。
class C_Locker_RetryKickIssueCaps : public LockerContext {
  // 等待引用保护目标 inode。
  CInode *in;
  // 完成时按编号重新取得能力。
  client_t client;
  // 记录抑制结束时的序号，识别等待期间的新发放。
  ceph_seq_t seq;
public:
  C_Locker_RetryKickIssueCaps(Locker *l, CInode *i, client_t c, ceph_seq_t s) :
    LockerContext(l), in(i), client(c), seq(s) {
    in->get(CInode::PIN_PTRWAITER);
  }
  // 复核并尝试发放后归还等待引用。
  void finish(int r) override {
    locker->kick_issue_caps(in, client, seq);
    in->put(CInode::PIN_PTRWAITER);
  }
};

// 仅当原能力仍存在且序号未前进时才补发。
void Locker::kick_issue_caps(CInode *in, client_t client, ceph_seq_t seq)
{
  Capability *cap = in->get_client_cap(client);
  if (!cap || cap->get_last_seq() != seq)
    return;
  // 冻结期间保存原序号，解冻后重新比较。
  if (in->is_frozen()) {
    dout(10) << "kick_issue_caps waiting for unfreeze on " << *in << dendl;
    in->add_waiter(CInode::WAIT_UNFREEZE,
	new C_Locker_RetryKickIssueCaps(this, in, client, seq));
    return;
  }
  dout(10) << "kick_issue_caps released at current seq " << seq
    << ", reissuing" << dendl;
  issue_caps(in, cap);
}

// 遍历本请求记录的归还项，逐个检查是否仍欠授权。
void Locker::kick_cap_releases(const MDRequestRef& mdr)
{
  client_t client = mdr->get_client();
  for (map<vinodeno_t,ceph_seq_t>::iterator p = mdr->cap_releases.begin();
       p != mdr->cap_releases.end();
       ++p) {
    CInode *in = mdcache->get_inode(p->first);
    // 已被淘汰的版本不再处理。
    if (!in)
      continue;
    kick_issue_caps(in, client, p->second);
  }
}

// 累加扩展属性键和值的字节数，不计协议封装。
__u32 Locker::get_xattr_total_length(CInode::mempool_xattr_map &xattr)
{
  __u32 total = 0;

  for (const auto &p : xattr)
    total += (p.first.length() + p.second.length());
  return total;
}

// 先解码到临时映射，校验总长度后才替换投影内容。
void Locker::decode_new_xattrs(CInode::mempool_inode *inode,
			       CInode::mempool_xattr_map *px,
			       const cref_t<MClientCaps> &m)
{
  CInode::mempool_xattr_map tmp;

  auto p = m->xattrbl.cbegin();
  // 独立复制属性数据，避免长期引用消息缓冲区。
  decode_noshare(tmp, p);
  __u32 total = get_xattr_total_length(tmp);
  inode->xattr_version = m->head.xattr_version;
  // 超限时保留原属性并推进版本，让客户端识别旧副本。
  if (total > mds->mdsmap->get_max_xattr_size()) {
    dout(1) << "Maximum xattr size exceeded: " << total
	    << " max size: " << mds->mdsmap->get_max_xattr_size() << dendl;
    // Ignore new xattr (!!!) but increase xattr version
    // XXX how to force the client to drop cached xattrs?
    inode->xattr_version++;
  } else {
    // 合规时整体接管新映射。
    *px = std::move(tmp);
  }
}

/**
 * m and ack might be NULL, so don't dereference them unless dirty != 0
 */
// 把快照回写应用到覆盖该边界的历史记录，空回写也需推进范围。
void Locker::_do_snap_update(CInode *in, snapid_t snap, int dirty, snapid_t follows, client_t client, const cref_t<MClientCaps> &m, const ref_t<MClientCaps> &ack)
{
  dout(10) << "_do_snap_update dirty " << ccap_string(dirty)
	   << " follows " << follows << " snap " << snap
	   << " on " << *in << dendl;

  // 找不到 follows 之后的快照时无需记日志，有确认就直接返回给客户端。
  if (snap == CEPH_NOSNAP) {
    // hmm, i guess snap was already deleted?  just ack!
    dout(10) << " wow, the snap following " << follows
	     << " was already deleted.  nothing to record, just ack." << dendl;
    if (ack) {
      if (ack->get_op() == CEPH_CAP_OP_FLUSHSNAP_ACK) {
          if (mds->logger) mds->logger->inc(l_mdss_ceph_cap_op_flushsnap_ack);
      }
      mds->send_message_client_counted(ack, m->get_connection());
    }
    return;
  }

  // 为仍存在的快照建立单独的日志变更。
  EUpdate *le = new EUpdate(mds->mdlog, "snap flush");
  MutationRef mut = new MutationImpl();
  mut->ls = mds->mdlog->get_current_segment();

  // normal metadata updates that we can apply to the head as well.

  // update xattrs?
  CInode::mempool_xattr_map *px = nullptr;
  // 只有独占脏位、非空载荷和更新的版本同时成立才替换属性。
  bool xattrs = (dirty & CEPH_CAP_XATTR_EXCL) &&
                m->xattrbl.length() &&
                m->head.xattr_version > in->get_projected_inode()->xattr_version;

  CInode::mempool_old_inode *oi = nullptr;
  CInode::old_inode_map_ptr _old_inodes;
  if (in->is_any_old_inodes()) {
    // 查找 inode 内嵌的旧版本区间。
    auto last = in->pick_old_inode(snap);
    if (last) {
      // 先复制旧版本表，避免原地改动其他快照共享的数据。
      _old_inodes = CInode::allocate_old_inode_map(*in->get_old_inodes());
      oi = &_old_inodes->at(last);
      // 回写落在区间内部时拆出前半段，修改只从目标快照开始。
      if (snap > oi->first) {
	(*_old_inodes)[snap - 1] = *oi;;
	oi->first = snap;
      }
    }
  }

  CInode::mempool_inode *i;
  if (oi) {
    dout(10) << " writing into old inode" << dendl;
    // 外层投影负责版本推进，实际字段写入选中的历史记录。
    auto pi = in->project_inode(mut);
    pi.inode->version = in->pre_dirty();
    i = &oi->inode;
    if (xattrs)
      px = &oi->xattrs;
  } else {
    // 未命中内嵌旧版本时直接使用 inode 投影。
    auto pi = in->project_inode(mut, xattrs);
    pi.inode->version = in->pre_dirty();
    i = pi.inode.get();
    if (xattrs)
      px = pi.xattrs.get();
  }

  // 按脏位更新字段，空回写不会解引用消息。
  _update_cap_fields(in, dirty, m, i);

  // xattr
  if (xattrs) {
    dout(7) << " xattrs v" << i->xattr_version << " -> " << m->head.xattr_version
            << " len " << m->xattrbl.length() << dendl;
    decode_new_xattrs(i, px, m);
  }

  {
    // 当前范围在此快照结束时删除，否则把跟随边界向前推进。
    auto it = i->client_ranges.find(client);
    if (it != i->client_ranges.end()) {
      if (in->last == snap) {
        dout(10) << "  removing client_range entirely" << dendl;
        i->client_ranges.erase(it);
      } else {
        dout(10) << "  client_range now follows " << snap << dendl;
        it->second.follows = snap;
      }
    }
  }

  // 重新挂入已拆分和更新的历史表。
  if (_old_inodes)
    in->reset_old_inodes(std::move(_old_inodes));

  // 固定权威并按客户端快照边界记录父目录和 inode。
  mut->auth_pin(in);
  mdcache->predirty_journal_parents(mut, &le->metablob, in, 0, PREDIRTY_PRIMARY, 0, follows);
  mdcache->journal_dirty_inode(mut.get(), &le->metablob, in, follows);

  // "oldest flush tid" > 0 means client uses unique TID for each flush
  // 去重信息与脏数据写进同一事件，恢复后仍能辨认重发。
  if (ack && ack->get_oldest_flush_tid() > 0)
    le->metablob.add_client_flush(metareqid_t(m->get_source(), ack->get_client_tid()),
				  ack->get_oldest_flush_tid());

  // 日志完成回调接手确认和快照写锁清理。
  mds->mdlog->submit_entry(le, new C_Locker_FileUpdate_finish(this, in, mut, UPDATE_SNAPFLUSH,
							      ack, client));
}

// 仅把客户端有权修改且符合版本条件的字段合入目标投影。
void Locker::_update_cap_fields(CInode *in, int dirty, const cref_t<MClientCaps> &m, CInode::mempool_inode *pi)
{
  // 空快照回写可不带消息，必须在读取连接前退出。
  if (dirty == 0)
    return;

  /* m must be valid if there are dirty caps */
  ceph_assert(m);
  uint64_t features = m->get_connection()->get_features();

  // 变更时间及递归变更时间只接受更新的值。
  if (m->get_ctime() > pi->ctime) {
    dout(7) << "  ctime " << pi->ctime << " -> " << m->get_ctime()
	    << " for " << *in << dendl;
    pi->ctime = m->get_ctime();
    if (m->get_ctime() > pi->rstat.rctime)
      pi->rstat.rctime = m->get_ctime();
  }

  // 对端支持变更属性时才比较其单调计数。
  if ((features & CEPH_FEATURE_FS_CHANGE_ATTR) &&
      m->get_change_attr() > pi->change_attr) {
    dout(7) << "  change_attr " << pi->change_attr << " -> " << m->get_change_attr()
	    << " for " << *in << dendl;
    pi->change_attr = m->get_change_attr();
  }

  // file
  // 文件独占和写权限覆盖的字段并不完全相同。
  if (dirty & (CEPH_CAP_FILE_EXCL|CEPH_CAP_FILE_WR)) {
    utime_t atime = m->get_atime();
    utime_t mtime = m->get_mtime();
    uint64_t size = m->get_size();
    version_t inline_version = m->inline_version;
    
    // 普通写只能推进修改时间，独占者还可以主动调早。
    if (((dirty & CEPH_CAP_FILE_WR) && mtime > pi->mtime) ||
	((dirty & CEPH_CAP_FILE_EXCL) && mtime != pi->mtime)) {
      dout(7) << "  mtime " << pi->mtime << " -> " << mtime
	      << " for " << *in << dendl;
      pi->mtime = mtime;
      if (mtime > pi->rstat.rctime)
	pi->rstat.rctime = mtime;
    }
    // 仅普通文件可由回写扩大长度，同时更新递归字节数。
    if (in->is_file() &&   // ONLY if regular file
	size > pi->size) {
      dout(7) << "  size " << pi->size << " -> " << size
	      << " for " << *in << dendl;
      pi->size = size;
      pi->rstat.rbytes = size;
    }
    // 新版本的内联内容只接受文件写者上报。
    if (in->is_file() &&
        (dirty & CEPH_CAP_FILE_WR) &&
        inline_version > pi->inline_data.version) {
      pi->inline_data.version = inline_version;
      // 对端取消内联或没有数据时释放旧载荷。
      if (inline_version != CEPH_INLINE_NONE && m->inline_data.length() > 0)
	pi->inline_data.set_data(m->inline_data);
      else
	pi->inline_data.free_data();
    }
    // 访问时间允许向前或向后设置，要求文件独占权。
    if ((dirty & CEPH_CAP_FILE_EXCL) && atime != pi->atime) {
      dout(7) << "  atime " << pi->atime << " -> " << atime
	      << " for " << *in << dendl;
      pi->atime = atime;
    }
    // 按序号比较时间调整代次，避免旧消息倒退。
    if ((dirty & CEPH_CAP_FILE_EXCL) &&
	ceph_seq_cmp(pi->time_warp_seq, m->get_time_warp_seq()) < 0) {
      dout(7) << "  time_warp_seq " << pi->time_warp_seq << " -> " << m->get_time_warp_seq()
	      << " for " << *in << dendl;
      pi->time_warp_seq = m->get_time_warp_seq();
    }
    // 有载荷时同步文件相关的加密元数据。
    if (m->fscrypt_file.size())
      pi->fscrypt_file.assign(m->fscrypt_file.begin(), m->fscrypt_file.end());
  }
  // auth
  // 属主、属组和模式只能随认证属性独占回写变更。
  if (dirty & CEPH_CAP_AUTH_EXCL) {
    if (m->head.uid != pi->uid) {
      dout(7) << "  uid " << pi->uid
	      << " -> " << m->head.uid
	      << " for " << *in << dendl;
      pi->uid = m->head.uid;
    }
    if (m->head.gid != pi->gid) {
      dout(7) << "  gid " << pi->gid
	      << " -> " << m->head.gid
	      << " for " << *in << dendl;
      pi->gid = m->head.gid;
    }
    if (m->head.mode != pi->mode) {
      dout(7) << "  mode " << oct << pi->mode
	      << " -> " << m->head.mode << dec
	      << " for " << *in << dendl;
      pi->mode = m->head.mode;
    }
    // 协商支持创建时间后才采纳该字段。
    if ((features & CEPH_FEATURE_FS_BTIME) && m->get_btime() != pi->btime) {
      dout(7) << "  btime " << oct << pi->btime
	      << " -> " << m->get_btime() << dec
	      << " for " << *in << dendl;
      pi->btime = m->get_btime();
    }
    // 认证侧的加密元数据与文件数据分开更新。
    if (m->fscrypt_auth.size())
      pi->fscrypt_auth.assign(m->fscrypt_auth.begin(), m->fscrypt_auth.end());
  }
}

/*
 * update inode based on cap flush|flushsnap|wanted.
 *  adjust max_size, if needed.
 * if we update, return true; otherwise, false (no updated needed).
 */
// 合并能力回写与写入上限变更，返回真表示日志回调接管收尾。
bool Locker::_do_cap_update(CInode *in, Capability *cap,
			    int dirty, snapid_t follows,
			    const cref_t<MClientCaps> &m, const ref_t<MClientCaps> &ack,
			    bool *need_flush)
{
  dout(10) << "_do_cap_update dirty " << ccap_string(dirty)
	   << " issued " << ccap_string(cap ? cap->issued() : 0)
	   << " wanted " << ccap_string(cap ? cap->wanted() : 0)
	   << " on " << *in << dendl;
  ceph_assert(in->is_auth());
  client_t client = m->get_source().num();
  const auto& latest = in->get_projected_inode();

  // increase or zero max_size?
  uint64_t size = m->get_size();
  bool change_max = false;
  // 以最新投影中的客户端范围为基准，单位为字节。
  uint64_t old_max = latest->get_client_range(client);
  uint64_t new_max = old_max;
  
  if (in->is_file()) {
    bool forced_change_max = false;
    dout(20) << "inode is file" << dendl;
    // 当前能力仍有或需要写权且静默掩码允许时才扩展范围。
    if (cap && ((cap->issued() | cap->wanted()) & CEPH_CAP_ANY_FILE_WR & in->get_caps_quiesce_mask())) {
      dout(20) << "client has write caps; m->get_max_size="
               << m->get_max_size() << "; old_max=" << old_max << dendl;
      // 显式要求超过旧上限时保留强制扩展意图，供等待后重算。
      if (m->get_max_size() > new_max) {
	dout(10) << "client requests file_max " << m->get_max_size()
		 << " > max " << old_max << dendl;
	change_max = true;
	forced_change_max = true;
	new_max = calc_new_max_size(latest, m->get_max_size());
      } else {
	// 普通上报按文件长度预留增长空间，避免缩小已有范围。
	new_max = calc_new_max_size(latest, size);

	if (new_max > old_max)
	  change_max = true;
	else
	  new_max = old_max;
      }
    } else {
      // 未传 cap 或已发与申请的写权都未通过静默掩码时，将旧范围标为待删除。
      if (old_max) {
	change_max = true;
	new_max = 0;
      }
    }

    // 当前版本既不能正常写也不能强制写时，先尝试切换文件锁。
    if (in->last == CEPH_NOSNAP &&
	change_max &&
	!in->filelock.can_wrlock(client) &&
	!in->filelock.can_force_wrlock(client)) {
      dout(10) << " i want to change file_max, but lock won't allow it (yet)" << dendl;
      if (in->filelock.is_stable()) {
	bool need_issue = false;
	// 转换期间暂缓单独给当前客户端发放能力。
	if (cap)
	  cap->inc_suppress();
	// 没有其他 rank 的需求且能确定唯一客户端时优先转独占。
	if (in->get_mds_caps_wanted().empty() &&
	    (in->get_loner() >= 0 || (in->get_wanted_loner() >= 0 && in->try_set_loner()))) {
	  if (in->filelock.get_state() != LOCK_EXCL)
	    file_excl(&in->filelock, &need_issue);
	} else
	  simple_lock(&in->filelock, &need_issue);
	// 处理转换要求的授权后恢复原客户端的消息发送。
	if (need_issue)
	  issue_caps(in);
	if (cap)
	  cap->dec_suppress();
      }
      // 再次检查仍不可写时，只推迟范围变更，脏字段可以继续处理。
      if (!in->filelock.can_wrlock(client) &&
	  !in->filelock.can_force_wrlock(client)) {
	C_MDL_CheckMaxSize *cms = new C_MDL_CheckMaxSize(this, in,
	                                                 forced_change_max ? new_max : 0,
	                                                 0, utime_t());

	// 稳定后重算范围，当前投影不抢先修改上限。
	in->filelock.add_waiter(SimpleLock::WAIT_STABLE, cms);
	change_max = false;
      }
    }
  }

  // 随消息恢复两组文件锁，分别维护每个客户端的持锁数。
  if (m->flockbl.length()) {
    int32_t num_locks;
    auto bli = m->flockbl.cbegin();
    decode(num_locks, bli);
    // 第一组记录锁按起始偏移插入，客户端身份取消息来源。
    for ( int i=0; i < num_locks; ++i) {
      ceph_filelock decoded_lock;
      decode(decoded_lock, bli);
      decoded_lock.client = client.v;
      in->get_fcntl_lock_state()->held_locks.
	insert(pair<uint64_t, ceph_filelock>(decoded_lock.start, decoded_lock));
      ++in->get_fcntl_lock_state()->client_held_lock_counts[(client_t)(decoded_lock.client)];
    }
    // 第二组属于整文件锁，使用独立的状态表。
    decode(num_locks, bli);
    for ( int i=0; i < num_locks; ++i) {
      ceph_filelock decoded_lock;
      decode(decoded_lock, bli);
      decoded_lock.client = client.v;
      in->get_flock_lock_state()->held_locks.
	insert(pair<uint64_t, ceph_filelock>(decoded_lock.start, decoded_lock));
      ++in->get_flock_lock_state()->client_held_lock_counts[(client_t)(decoded_lock.client)];
    }
  }

  // 没有脏字段和范围变化时无需提交，即使上面已恢复文件锁。
  if (!dirty && !change_max)
    return false;

  // do the update.
  EUpdate *le = new EUpdate(mds->mdlog, "cap update");

  // 仅对更新的扩展属性版本分配可写投影。
  bool xattr = (dirty & CEPH_CAP_XATTR_EXCL) &&
               m->xattrbl.length() &&
               m->head.xattr_version > in->get_projected_inode()->xattr_version;

  MutationRef mut(new MutationImpl());
  mut->ls = mds->mdlog->get_current_segment();

  // 预留元数据版本并按脏位合并客户端字段。
  auto pi = in->project_inode(mut, xattr);
  pi.inode->version = in->pre_dirty();

  _update_cap_fields(in, dirty, m, pi.inode.get());

  if (change_max) {
    dout(7) << "  max_size " << old_max << " -> " << new_max
	    << " for " << *in << dendl;
    // 非零上限建立从零开始的写入范围，并记录对应快照边界。
    if (new_max) {
      auto &cr = pi.inode->client_ranges[client];
      cr.range.first = 0;
      cr.range.last = new_max;
      cr.follows = in->first - 1;
      in->mark_clientwriteable();
      if (cap)
	cap->mark_clientwriteable();
    } else {
      // 上限清零时移除该客户端，最后一项消失再清除 inode 标记。
      pi.inode->client_ranges.erase(client);
      if (pi.inode->client_ranges.empty())
	in->clear_clientwriteable();
      if (cap)
	cap->clear_clientwriteable();
    }
  }
    
  // 文件内容或范围变化都必须持有文件写引用直到日志完成。
  if (change_max || (dirty & (CEPH_CAP_FILE_EXCL|CEPH_CAP_FILE_WR))) 
    wrlock_force(&in->filelock, mut);  // wrlock for duration of journal

  // auth
  // 认证属性修改用独立的写引用保护。
  if (dirty & CEPH_CAP_AUTH_EXCL)
    wrlock_force(&in->authlock, mut);

  // xattrs update?
  // 属性解码后同样将对应写锁交给变更管理。
  if (xattr) {
    dout(7) << " xattrs v" << pi.inode->xattr_version << " -> " << m->head.xattr_version << dendl;
    decode_new_xattrs(pi.inode.get(), pi.xattrs.get(), m);
    wrlock_force(&in->xattrlock, mut);
  }
  
  // 固定权威，按快照边界把父目录与脏 inode 记入事件。
  mut->auth_pin(in);
  mdcache->predirty_journal_parents(mut, &le->metablob, in, 0, PREDIRTY_PRIMARY, 0, follows);
  mdcache->journal_dirty_inode(mut.get(), &le->metablob, in, follows);

  // "oldest flush tid" > 0 means client uses unique TID for each flush
  // 支持去重时将客户端事务号与本次更新一同记录。
  if (ack && ack->get_oldest_flush_tid() > 0)
    le->metablob.add_client_flush(metareqid_t(m->get_source(), ack->get_client_tid()),
				  ack->get_oldest_flush_tid());

  unsigned update_flags = 0;
  // 范围变化需要通知写者，当前能力还可能有待满足的需求。
  if (change_max)
    update_flags |= UPDATE_SHAREMAX;
  if (cap)
    update_flags |= UPDATE_NEEDSISSUE;
  // 日志回调持有变更和可选确认，提交点不直接答复。
  mds->mdlog->submit_entry(le, new C_Locker_FileUpdate_finish(this, in, mut, update_flags,
							      ack, client));
  // 扩大范围或锁转换受阻时向外层请求催刷，不覆盖已有要求。
  if (need_flush && !*need_flush &&
      ((change_max && new_max) || // max INCREASE
       _need_flush_mdlog(in, dirty) ||
       // a client range released while the filelock changes state, e.g.
       // in answer to a revoke: the change waits for the wrlock held
       // above until this update is journaled.  Dirty Fx/Fw is covered
       // by _need_flush_mdlog(), as that wrlock is already taken.
       (change_max && !in->filelock.is_stable())))
    *need_flush = true;

  return true;
}

// 接收整批能力释放，先处理恢复阶段和存储纪元屏障。
void Locker::handle_client_cap_release(const cref_t<MClientCapRelease> &m)
{
  client_t client = m->get_source().num();
  dout(10) << "handle_client_cap_release " << *m << dendl;

  // 还未进入客户端重放时保留整条消息。
  if (!mds->is_clientreplay() && !mds->is_active() && !mds->is_stopping()) {
    mds->wait_for_replay(new C_MDS_RetryMessage(mds, m));
    return;
  }

  if (mds->logger) mds->logger->inc(l_mdss_handle_client_cap_release);

  // 存储映射尚未追上客户端时约束后续对象操作。
  if (m->osd_epoch_barrier && !mds->objecter->have_map(m->osd_epoch_barrier)) {
    // Pause RADOS operations until we see the required epoch
    mds->objecter->set_epoch_barrier(m->osd_epoch_barrier);
  }

  // 同步提高本 rank 对外传递的纪元下界。
  if (mds->get_osd_epoch_barrier() < m->osd_epoch_barrier) {
    // Record the barrier so that we will retransmit it to clients
    mds->set_osd_epoch_barrier(m->osd_epoch_barrier);
  }

  Session *session = mds->get_session(m);

  // 每项单独校验编号和代次，某一项延后不影响其他项。
  for (const auto &cap : m->caps) {
    _do_cap_release(client, inodeno_t((uint64_t)cap.ino) , cap.cap_id, cap.migrate_seq, cap.issue_seq);
  }

  // 会话按消息项数记账，其中可能包含迟到或待重试的释放。
  if (session) {
    session->notify_cap_release(m->caps.size());
  }
}

// 解冻后用原协议身份重新尝试完整释放。
class C_Locker_RetryCapRelease : public LockerContext {
  // 以发送者编号定位客户端。
  client_t client;
  // 按编号重查对象，避免保留旧缓存地址。
  inodeno_t ino;
  // 能力实例号用于识别删除后的重新授权。
  uint64_t cap_id;
  // 迁移代次用于排除旧权威端的消息。
  ceph_seq_t migrate_seq;
  // 发放序号决定能否移除整个能力。
  ceph_seq_t issue_seq;
public:
  C_Locker_RetryCapRelease(Locker *l, client_t c, inodeno_t i, uint64_t id,
			   ceph_seq_t mseq, ceph_seq_t seq) :
    LockerContext(l), client(c), ino(i), cap_id(id), migrate_seq(mseq), issue_seq(seq) {}
  // 再走同一校验入口，等待期间能力可能已变化。
  void finish(int r) override {
    locker->_do_cap_release(client, ino, cap_id, migrate_seq, issue_seq);
  }
};

// 按客户端、对象、能力实例和代次确认是否能删除授权。
void Locker::_do_cap_release(client_t client, inodeno_t ino, uint64_t cap_id,
			     ceph_seq_t mseq, ceph_seq_t seq)
{
  CInode *in = mdcache->get_inode(ino);
  // 对象或对应能力已经消失时，重复释放可忽略。
  if (!in) {
    dout(7) << "_do_cap_release missing ino " << ino << dendl;
    return;
  }
  Capability *cap = in->get_client_cap(client);
  if (!cap) {
    dout(7) << "_do_cap_release no cap for client" << client << " on "<< *in << dendl;
    return;
  }

  dout(7) << "_do_cap_release for client." << client << " on "<< *in << dendl;
  // 旧实例的释放不能删除后来创建的能力。
  if (cap->get_cap_id() != cap_id) {
    dout(7) << " capid " << cap_id << " != " << cap->get_cap_id() << ", ignore" << dendl;
    return;
  }
  // 迁移前发出的释放不能作用于迁移后的记录。
  if (ceph_seq_cmp(mseq, cap->get_mseq()) < 0) {
    dout(7) << " mseq " << mseq << " < " << cap->get_mseq() << ", ignore" << dendl;
    return;
  }
  // 冻结期间保存完整身份信息，解冻后从头检查。
  if (should_defer_client_cap_frozen(in)) {
    dout(7) << " freezing|frozen, deferring" << dendl;
    in->add_waiter(CInode::WAIT_UNFREEZE,
                  new C_Locker_RetryCapRelease(this, client, ino, cap_id, mseq, seq));
    return;
  }
  // 早于最新发放的释放只能清理旧撤回记录。
  if (seq < cap->get_last_issue()) {
    dout(7) << " issue_seq " << seq << " < " << cap->get_last_issue() << dendl;
    // clean out any old revoke history
    cap->clean_revoke_from(seq);
    // 旧记录清理后仍可能解除其他锁的等待。
    eval_cap_gather(in);
    return;
  }
  // 确认没有更新的发放后才移除整个能力。
  remove_client_cap(in, cap);
}

// 删除能力前解除快照等待和锁缓存关联，再检查剩余写者。
void Locker::remove_client_cap(CInode *in, Capability *cap, bool kill)
{
  client_t client = cap->get_client();
  // clean out any pending snapflush state
  // 客户端不再持有能力，补完其遗留的快照等待。
  if (!in->client_need_snapflush.empty())
    _do_null_snapflush(in, client);

  // 先断开缓存到能力的指针，失效过程会将缓存摘链。
  while (!cap->lock_caches.empty()) {
    MDLockCache* lock_cache = cap->lock_caches.front();
    lock_cache->client_cap = nullptr;
    invalidate_lock_cache(lock_cache);
  }

  // 删除前保存是否需要继续评估，删除后不能再访问原能力。
  bool notable = cap->is_notable();
  in->remove_client_cap(client);
  if (!notable)
    return;

  if (in->is_auth()) {
    // make sure we clear out the client byte range
    // 未链接且已经没有能力时跳过写入范围调整。
    if (in->get_projected_inode()->client_ranges.count(client) &&
	!(in->get_inode()->nlink == 0 && !in->is_any_caps())) {  // unless it's unlink + stray
      // 强制清理时标记恢复，正常归还则按剩余写者重算范围。
      if (kill)
	in->state_set(CInode::STATE_NEEDSRECOVER);
      else
	check_inode_max_size(in);
    }
  } else {
    // 副本上报缩减后的需求，再按当前状态尝试评估。
    request_inode_file_caps(in);
  }
  
  try_eval(in, CEPH_CAP_LOCKS);
}

// 按秒判断撤权是否超时，返回仍有逾期能力的客户端集合。
std::set<client_t> Locker::get_late_revoking_clients(double timeout)
{
  // 各链表按撤销时间排队，只需比较最早一项。
  auto any_late_revoking = [timeout](elist<Capability*> &revoking) {
    auto p = revoking.begin();
    if (p.end())
      // No revoking caps at the moment
      return false;

    utime_t now = ceph_clock_now();
    return now - (*p)->get_last_revoke_stamp() > timeout;
  };

  std::set<client_t> result;
  // 全局队首尚未超时时无需遍历每个客户端。
  if (!any_late_revoking(revoking_caps)) {
    // Fast path: no misbehaving clients, execute in O(1)
  } else {
    // Slow path: execute in O(N_clients)
    for (auto it = revoking_caps_by_client.begin();
	 it != revoking_caps_by_client.end(); ) {
      // 扫描时顺便移除已经没有在途撤销的客户端索引。
      if (it->second.empty()) {
	revoking_caps_by_client.erase(it++);
	continue;
      }
      if (any_late_revoking(it->second))
	result.insert(it->first);
      ++it;
    }
  }
  return result;
}

// Hard-code instead of surfacing a config settings because this is
// really a hack that should go away at some point when we have better
// inspection tools for getting at detailed cap state (#7316)
#define MAX_WARN_CAPS 100

// 周期检查被快照回写长期固定的对象，推动其释放。
void Locker::caps_tick()
{
  utime_t now = ceph_clock_now();

  if (!need_snapflush_inodes.empty()) {
    // snap inodes that needs flush are auth pinned, they affect
    // subtree/difrarg freeze.
    utime_t cutoff = now;
    // 用子树冻结超时时间的三分之一作为催促阈值。
    cutoff -= g_conf()->mds_freeze_tree_timeout / 3;

    // 保存本轮原队尾，避免重新入队的对象被无限处理。
    CInode *last = need_snapflush_inodes.back();
    while (!need_snapflush_inodes.empty()) {
      CInode *in = need_snapflush_inodes.front();
      if (in->last_dirstat_prop >= cutoff)
	break;
      // 先摘链再催促，暂时无法推进时允许重新排队。
      in->item_to_flush.remove_myself();
      snapflush_nudge(in);
      if (in == last)
	break;
    }
  }


  now = ceph_clock_now();
  int n = 0;
  for (auto p = revoking_caps.begin(); !p.end(); ++p) {
    Capability *cap = *p;

    utime_t age = now - cap->get_last_revoke_stamp();
    dout(20) << __func__ << " age = " << age << " client." << cap->get_client() << "." << cap->get_inode()->ino() << dendl;
    if (age <= mds->mdsmap->get_session_timeout()) {
      dout(20) << __func__ << " age below timeout " << mds->mdsmap->get_session_timeout() << dendl;
      break;
    } else {
      ++n;
      if (n > MAX_WARN_CAPS) {
        dout(1) << __func__ << " more than " << MAX_WARN_CAPS << " caps are late"
          << "revoking, ignoring subsequent caps" << dendl;
        break;
      }
    }
    // exponential backoff of warning intervals
    if (age > mds->mdsmap->get_session_timeout() * (1 << cap->get_num_revoke_warnings())) {
      cap->inc_num_revoke_warnings();
      CachedStackStringStream css;
      *css << "client." << cap->get_client() << " isn't responding to mclientcaps(revoke), ino "
	   << cap->get_inode()->ino() << " pending " << ccap_string(cap->pending())
	   << " issued " << ccap_string(cap->issued()) << ", sent " << age << " seconds ago";
      mds->clog->warn() << css->strv();
      dout(20) << __func__ << " " << css->strv() << dendl;
    } else {
      dout(20) << __func__ << " silencing log message (backoff) for " << "client." << cap->get_client() << "." << cap->get_inode()->ino() << dendl;
    }
  }
}


// 根据目录版本、名称和客户端定位租约，再处理归还或续期。
void Locker::handle_client_lease(const cref_t<MClientLease> &m)
{
  dout(10) << "handle_client_lease " << *m << dendl;

  ceph_assert(m->get_source().is_client());
  client_t client = m->get_source().num();

  // 查找消息指定的目录版本，缓存已失效时忽略。
  CInode *in = mdcache->get_inode(m->get_ino(), m->get_last());
  if (!in) {
    dout(7) << "handle_client_lease don't have ino " << m->get_ino() << "." << m->get_last() << dendl;
    return;
  }
  CDentry *dn = 0;

  // 用当前分片规则重新定位名称，目录项可能已经删除。
  frag_t fg = in->pick_dirfrag(m->dname);
  CDir *dir = in->get_dirfrag(fg);
  if (dir) 
    dn = dir->lookup(m->dname);
  if (!dn) {
    dout(7) << "handle_client_lease don't have dn " << m->get_ino() << " " << m->dname << dendl;
    return;
  }
  dout(10) << " on " << *dn << dendl;

  // replica and lock
  // 只接受仍在该目录项持有租约的客户端。
  ClientLease *l = dn->get_client_lease(client);
  if (!l) {
    dout(7) << "handle_client_lease didn't have lease for client." << client << " of " << *dn << dendl;
    return;
  } 

  switch (m->get_action()) {
  case CEPH_MDS_LEASE_REVOKE_ACK:
  case CEPH_MDS_LEASE_RELEASE:
    // 撤回确认和主动释放都必须匹配最新序号，避免误删续租。
    if (l->seq != m->get_seq()) {
      dout(7) << "handle_client_lease release - seq " << l->seq << " != provided " << m->get_seq() << dendl;
    } else {
      dout(7) << "handle_client_lease client." << client
	      << " on " << *dn << dendl;
      dn->remove_client_lease(l, this);
    }
    break;

  case CEPH_MDS_LEASE_RENEW:
    {
      dout(7) << "handle_client_lease client." << client << " renew on " << *dn
	      << (!dn->lock.can_lease(client)?", revoking lease":"") << dendl;
      // 续期需要目录项锁仍允许出租，否则不返回新租期。
      if (dn->lock.can_lease(client)) {
        auto reply = ceph::make_message<MClientLease>(*m);
	int pool = 1;   // fixme.. do something smart!
	// 配置以秒计，线上时长换算为毫秒并递增序号。
	reply->h.duration_ms = (int)(1000 * mdcache->client_lease_durations[pool]);
	reply->h.seq = ++l->seq;
	reply->clear_payload();

	utime_t now = ceph_clock_now();
	// 本地到期队列使用绝对时间，更新后再发送应答。
	now += mdcache->client_lease_durations[pool];
	mdcache->touch_client_lease(l, pool, now);

	mds->send_message_client_counted(reply, m->get_connection());
      }
    }
    break;

  default:
    ceph_abort(); // implement me
    break;
  }
}


// 目录级检查可供一次遍历中的多个目录项复用。
bool Locker::can_lease_dentries_in(CInode *diri, const MDRequestRef& mdr)
{
  client_t client = mdr->get_client();
  // 排除快照、暂存失去主链接对象的 stray 目录和已有目录级保护的情形。
  return mdr->snapid == CEPH_NOSNAP &&
	 !diri->is_stray() &&  // do not issue dn leases in stray dir!
	 !diri->filelock.can_lease(client) &&
	 !(diri->get_client_cap_pending(client) & (CEPH_CAP_FILE_SHARED | CEPH_CAP_FILE_EXCL));
}

// 单项发放先从目录项获取父目录的租约资格。
void Locker::issue_client_lease(CDentry *dn, CInode *in, const MDRequestRef& mdr, utime_t now,
                                bufferlist &bl)
{
  issue_client_lease(dn, in, mdr, now, bl,
		     can_lease_dentries_in(dn->get_dir()->get_inode(), mdr));
}

// 结合目录级判断和当前目录项锁状态，编码本项租约。
void Locker::issue_client_lease(CDentry *dn, CInode *in, const MDRequestRef& mdr, utime_t now,
                                bufferlist &bl, bool dir_leasable)
{
  client_t client = mdr->get_client();
  Session *session = mdr->session;

  // 两层都允许才建立服务器端租约记录。
  if (dir_leasable && dn->lock.can_lease(client)) {
    int mask = 0;
    // 按当前请求可见的链接判断主链接、远端链接或负目录项。
    CDentry::linkage_t *dnl = dn->get_linkage(client, mdr);
    if (dnl->is_primary()) {
      ceph_assert(dnl->get_inode() == in);
      mask = CEPH_LEASE_PRIMARY_LINK;
    } else {
      // 远端链接核对编号，空链接允许目标 inode 为空。
      if (dnl->is_remote())
        ceph_assert(dnl->get_remote_ino() == in->ino());
      else
        ceph_assert(!in);
    }
    // issue a dentry lease
    // 同时维护目录项和会话的租约跟踪。
    ClientLease *l = dn->add_client_lease(session);
    session->touch_lease(l);
    
    int pool = 1;   // fixme.. do something smart!
    // 将相对租期加到当前时间，更新缓存到期队列。
    now += mdcache->client_lease_durations[pool];
    mdcache->touch_client_lease(l, pool, now);

    LeaseStat lstat;
    // 应答带有效位、毫秒时长和新序号，后续撤销按该序号匹配。
    lstat.mask = CEPH_LEASE_VALID | mask;
    lstat.duration_ms = (uint32_t)(1000 * mdcache->client_lease_durations[pool]);
    lstat.seq = ++l->seq;
    lstat.alternate_name = std::string(dn->alternate_name);
    encode_lease(bl, session->info, lstat);
    dout(20) << "issue_client_lease seq " << lstat.seq << " dur " << lstat.duration_ms << "ms "
	     << " on " << *dn << dendl;
  } else {
    // null lease
    // 不发租约也编码无效记录，以便携带备用名称。
    LeaseStat lstat;
    lstat.mask = 0;
    lstat.alternate_name = std::string(dn->alternate_name);
    encode_lease(bl, session->info, lstat);
    dout(20) << "issue_client_lease no/null lease on " << *dn << dendl;
  }
}


// 向每位租约持有者发撤销消息，实际移除等确认或过期。
void Locker::revoke_client_leases(SimpleLock *lock)
{
  CDentry *dn = static_cast<CDentry*>(lock->get_parent());
  for (ClientLease& l : dn->client_leases) {
    
    ceph_assert(lock->get_type() == CEPH_LOCK_DN);

    CDentry *dn = static_cast<CDentry*>(lock->get_parent());
    // 同时携带新旧目录项标志以兼容不同客户端。
    int mask = 1 | CEPH_LOCK_DN; // old and new bits

    // i should also revoke the dir ICONTENT lease, if they have it!
    CInode *diri = dn->get_dir()->get_inode();
    // 以父目录、名称和本次序号标识要撤销的租约。
    auto lease = make_message<MClientLease>(CEPH_MDS_LEASE_REVOKE, l.seq, mask, diri->ino(), diri->first, CEPH_NOSNAP, dn->get_name());
    mds->send_message_client_counted(lease, l.session);
  }
}

// 按会话协商的应答编码能力选择租约格式。
void Locker::encode_lease(bufferlist& bl, const session_info_t& info,
			  const LeaseStat& ls)
{
  // 新格式带版本封装和备用名称。
  if (info.has_feature(CEPHFS_FEATURE_REPLY_ENCODING)) {
    dout(25) << "encode lease reply encoding: " << ls << dendl;
    ENCODE_START(2, 1, bl);
    // The fixed-size fields in one append rather than three: readdir encodes
    // a lease for every entry it returns.
    encode(std::tuple{ls.mask, ls.duration_ms, ls.seq}, bl, 0);
    encode(ls.alternate_name, bl);
    ENCODE_FINISH(bl);
  }
  else {
    dout(25) << "encode lease NO reply encoding: " << ls << dendl;
    // 旧客户端只读取掩码、毫秒时长和序号。
    encode(ls.mask, bl);
    encode(ls.duration_ms, bl);
    encode(ls.seq, bl);
  }
}

// locks ----------------------------------------------------------------

// 将协议对象描述映射为本地缓存中的锁，未命中返回空指针。
SimpleLock *Locker::get_lock(int lock_type, const MDSCacheObjectInfo &info) 
{
  switch (lock_type) {
  case CEPH_LOCK_DN:
    {
      // be careful; info.dirfrag may have incorrect frag; recalculate based on dname.
      CInode *diri = mdcache->get_inode(info.dirfrag.ino);
      frag_t fg;
      CDir *dir = 0;
      CDentry *dn = 0;
      if (diri) {
	// 按当前目录分片布局重算名称位置，再按快照查找目录项。
	fg = diri->pick_dirfrag(info.dname);
	dir = diri->get_dirfrag(fg);
	if (dir) 
	  dn = dir->lookup(info.dname, info.snapid);
      }
      // 缺少目录、分片或目录项时都不能继续处理这条锁消息。
      if (!dn) {
	dout(7) << "get_lock don't have dn " << info.dirfrag.ino << " " << info.dname << dendl;
	return 0;
      }
      return &dn->lock;
    }

  case CEPH_LOCK_IAUTH:
  case CEPH_LOCK_ILINK:
  case CEPH_LOCK_IDFT:
  case CEPH_LOCK_IFILE:
  case CEPH_LOCK_INEST:
  case CEPH_LOCK_IXATTR:
  case CEPH_LOCK_ISNAP:
  case CEPH_LOCK_IFLOCK:
  case CEPH_LOCK_IPOLICY:
  case CEPH_LOCK_IQUIESCE:
    {
      // inode 号和快照号共同定位需要协调的版本。
      CInode *in = mdcache->get_inode(info.ino, info.snapid);
      if (!in) {
	dout(7) << "get_lock don't have ino " << info.ino << dendl;
	return 0;
      }
      // 同一 inode 上各类元数据各有自己的锁实例。
      switch (lock_type) {
      case CEPH_LOCK_IAUTH: return &in->authlock;
      case CEPH_LOCK_ILINK: return &in->linklock;
      case CEPH_LOCK_IDFT: return &in->dirfragtreelock;
      case CEPH_LOCK_IFILE: return &in->filelock;
      case CEPH_LOCK_INEST: return &in->nestlock;
      case CEPH_LOCK_IXATTR: return &in->xattrlock;
      case CEPH_LOCK_ISNAP: return &in->snaplock;
      case CEPH_LOCK_IFLOCK: return &in->flocklock;
      case CEPH_LOCK_IPOLICY: return &in->policylock;
      case CEPH_LOCK_IQUIESCE: return &in->quiescelock;
      }
    }

  // 未知锁类型属于协议错误，与缓存未命中分别处理。
  default:
    dout(7) << "get_lock don't know lock_type " << lock_type << dendl;
    ceph_abort();
    break;
  }

  return 0;  
}

// 在允许锁协调的 rank 阶段按对象类型路由消息。
void Locker::handle_lock(const cref_t<MLock> &m)
{
  // nobody should be talking to us during recovery.
  ceph_assert(mds->is_rejoin() || mds->is_clientreplay() || mds->is_active() || mds->is_stopping());

  SimpleLock *lock = get_lock(m->get_lock_type(), m->get_object_info());
  // 缓存中已没有目标时丢弃迟到的消息。
  if (!lock) {
    dout(10) << "don't have object " << m->get_object_info() << ", must have trimmed, dropping" << dendl;
    return;
  }

  switch (lock->get_type()) {
  case CEPH_LOCK_DN:
  case CEPH_LOCK_IQUIESCE:
  case CEPH_LOCK_IAUTH:
  case CEPH_LOCK_ILINK:
  case CEPH_LOCK_ISNAP:
  case CEPH_LOCK_IXATTR:
  case CEPH_LOCK_IFLOCK:
  case CEPH_LOCK_IPOLICY:
    // 目录项和普通属性走简单锁协议。
    handle_simple_lock(lock, m);
    break;
    
  case CEPH_LOCK_IDFT:
  case CEPH_LOCK_INEST:
    //handle_scatter_lock((ScatterLock*)lock, m);
    //break;

  case CEPH_LOCK_IFILE:
    // 分片树和递归统计与文件锁共用分散消息处理入口。
    handle_file_lock(static_cast<ScatterLock*>(lock), m);
    break;
    
  default:
    dout(7) << "handle_lock got otype " << m->get_lock_type() << dendl;
    ceph_abort();
    break;
  }
}
 




// ==========================================================================
// simple lock

/** This function may take a reference to m if it needs one, but does
 * not put references. */
// 响应副本读权请求，权威端需要提供同步视图。
void Locker::handle_reqrdlock(SimpleLock *lock, const cref_t<MLock> &m)
{
  MDSCacheObject *parent = lock->get_parent();
  // 非权威、已同步或已冻结时不再启动同步。
  if (parent->is_auth() &&
      lock->get_state() != LOCK_SYNC &&
      !parent->is_frozen()) {
    dout(7) << "handle_reqrdlock got rdlock request on " << *lock
	    << " on " << *parent << dendl;
    ceph_assert(parent->is_auth()); // replica auth pinned if they're doing this!
    // 稳定时立即切换，否则保留原消息等状态改变。
    if (lock->is_stable()) {
      simple_sync(lock);
    } else {
      dout(7) << "handle_reqrdlock delaying request until lock is stable" << dendl;
      lock->add_waiter(SimpleLock::WAIT_STABLE | MDSCacheObject::WAIT_UNFREEZE,
                       new C_MDS_RetryMessage(mds, m));
    }
  } else {
    dout(7) << "handle_reqrdlock dropping rdlock request on " << *lock
	    << " on " << *parent << dendl;
    // replica should retry
  }
}

// 在副本执行同步或锁定指令，在权威端汇集锁定确认。
void Locker::handle_simple_lock(SimpleLock *lock, const cref_t<MLock> &m)
{
  int from = m->get_asker();
  
  dout(10) << "handle_simple_lock " << *m
	   << " on " << *lock << " " << *lock->get_parent() << dendl;

  // 本端与目标对象都在重加入时忽略普通协调消息。
  if (mds->is_rejoin()) {
    if (lock->get_parent()->is_rejoining()) {
      dout(7) << "handle_simple_lock still rejoining " << *lock->get_parent()
	      << ", dropping " << *m << dendl;
      return;
    }
  }

  switch (m->get_action()) {
    // -- replica --
  case LOCK_AC_SYNC:
    ceph_assert(lock->get_state() == LOCK_LOCK);
    // 副本先解码权威数据，再发布同步状态并唤醒读者。
    lock->decode_locked_state(m->get_data());
    lock->set_state(LOCK_SYNC);
    lock->finish_waiters(SimpleLock::WAIT_RD|SimpleLock::WAIT_STABLE);
    break;
    
  case LOCK_AC_LOCK:
    ceph_assert(lock->get_state() == LOCK_SYNC);
    // 停止开放同步读，撤回目录项租约后检查剩余读者。
    lock->set_state(LOCK_SYNC_LOCK);
    if (lock->is_leased())
      revoke_client_leases(lock);
    eval_gather(lock, true);
    // 仍被占用时使锁缓存失效并催刷在途日志。
    if (lock->is_unstable_and_locked()) {
      if (lock->is_cached())
	invalidate_lock_caches(lock);
      mds->mdlog->flush();
    }
    break;


    // -- auth --
  case LOCK_AC_LOCKACK:
    ceph_assert(lock->get_state() == LOCK_SYNC_LOCK ||
	   lock->get_state() == LOCK_SYNC_EXCL);
    // 只接受待确认集合中的发送方，每次去掉一个。
    ceph_assert(lock->is_gathering(from));
    lock->remove_gather(from);
    
    if (lock->is_gathering()) {
      dout(7) << "handle_simple_lock " << *lock << " on " << *lock->get_parent() << " from " << from
	      << ", still gathering " << lock->get_gather_set() << dendl;
    } else {
      dout(7) << "handle_simple_lock " << *lock << " on " << *lock->get_parent() << " from " << from
	      << ", last one" << dendl;
      // 最后一个副本确认到达才重新检查本地收敛条件。
      eval_gather(lock);
    }
    break;

  case LOCK_AC_REQRDLOCK:
    // 副本读请求复用权威端同步入口。
    handle_reqrdlock(lock, m);
    break;

  }
}

/* unused, currently.

class C_Locker_SimpleEval : public Context {
  Locker *locker;
  SimpleLock *lock;
public:
  C_Locker_SimpleEval(Locker *l, SimpleLock *lk) : locker(l), lock(lk) {}
  void finish(int r) {
    locker->try_simple_eval(lock);
  }
};

void Locker::try_simple_eval(SimpleLock *lock)
{
  // unstable and ambiguous auth?
  if (!lock->is_stable() &&
      lock->get_parent()->is_ambiguous_auth()) {
    dout(7) << "simple_eval not stable and ambiguous auth, waiting on " << *lock->get_parent() << dendl;
    //if (!lock->get_parent()->is_waiter(MDSCacheObject::WAIT_SINGLEAUTH))
    lock->get_parent()->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, new C_Locker_SimpleEval(this, lock));
    return;
  }

  if (!lock->get_parent()->is_auth()) {
    dout(7) << "try_simple_eval not auth for " << *lock->get_parent() << dendl;
    return;
  }

  if (!lock->get_parent()->can_auth_pin()) {
    dout(7) << "try_simple_eval can't auth_pin, waiting on " << *lock->get_parent() << dendl;
    //if (!lock->get_parent()->is_waiter(MDSCacheObject::WAIT_SINGLEAUTH))
    lock->get_parent()->add_waiter(MDSCacheObject::WAIT_UNFREEZE, new C_Locker_SimpleEval(this, lock));
    return;
  }

  if (lock->is_stable())
    simple_eval(lock);
}
*/


// 权威端根据冻结状态、只读模式和独占需求选择简单锁状态。
void Locker::simple_eval(SimpleLock *lock, bool *need_issue)
{
  dout(10) << "simple_eval " << *lock << " on " << *lock->get_parent() << dendl;

  ceph_assert(lock->get_parent()->is_auth());
  ceph_assert(lock->is_stable());

  if (lock->get_parent()->is_freezing_or_frozen()) {
    // dentry/snap lock in unreadable state can block path traverse
    // 正在冻结时只让部分未同步的目录项、快照和策略锁继续，完全冻结则退出。
    if ((lock->get_type() != CEPH_LOCK_DN &&
	 lock->get_type() != CEPH_LOCK_ISNAP &&
	 lock->get_type() != CEPH_LOCK_IPOLICY) ||
	 lock->get_state() == LOCK_SYNC ||
	 lock->get_parent()->is_frozen())
      return;
  }

  // 只读缓存优先恢复同步视图，跳过独占选择。
  if (mdcache->is_readonly()) {
    if (lock->get_state() != LOCK_SYNC) {
      dout(10) << "simple_eval read-only FS, syncing " << *lock << " on " << *lock->get_parent() << dendl;
      simple_sync(lock, need_issue);
    }
    return;
  }

  CInode *in = 0;
  int wanted = 0;
  // 只提取本锁对应的需求位，目录项没有客户端能力集合。
  if (lock->get_cap_shift()) {
    in = static_cast<CInode*>(lock->get_parent());
    in->get_caps_wanted(&wanted, NULL, lock->get_cap_shift());
  }
  
  // -> excl?
  // 有明确的唯一客户端且需要独占权限时启动独占转换。
  if (lock->get_state() != LOCK_EXCL &&
      in && in->get_target_loner() >= 0 &&
      (wanted & CEPH_CAP_GEXCL)) {
    dout(7) << "simple_eval stable, going to excl " << *lock 
	    << " on " << *lock->get_parent() << dendl;
    simple_excl(lock, need_issue);
  }

  // stable -> sync?
  // 没有写引用且独占需求消失或失去唯一客户端时尝试同步。
  else if (lock->get_state() != LOCK_SYNC &&
	   !lock->is_wrlocked() &&
	   ((!(wanted & CEPH_CAP_GEXCL) && !lock->is_waiter_for(SimpleLock::WAIT_WR)) ||
	    (lock->get_state() == LOCK_EXCL && in && in->get_target_loner() < 0))) {
    dout(7) << "simple_eval stable, syncing " << *lock 
	    << " on " << *lock->get_parent() << dendl;
    simple_sync(lock, need_issue);
  }
}


// mid

// 从稳定态发起同步，返回真表示已在本次调用中切到同步态。
bool Locker::simple_sync(SimpleLock *lock, bool *need_issue)
{
  dout(7) << "simple_sync on " << *lock << " on " << *lock->get_parent() << dendl;
  ceph_assert(lock->get_parent()->is_auth());
  ceph_assert(lock->is_stable());

  CInode *in = 0;
  if (lock->get_cap_shift())
    in = static_cast<CInode *>(lock->get_parent());

  int old_state = lock->get_state();

  // 临时同步状态可直接进入最终广播，其余状态先登记转换方向。
  if (old_state != LOCK_TSYN) {

    switch (lock->get_state()) {
    case LOCK_MIX: lock->set_state(LOCK_MIX_SYNC); break;
    case LOCK_LOCK: lock->set_state(LOCK_LOCK_SYNC); break;
    case LOCK_XSYN: lock->set_state(LOCK_XSYN_SYNC); break;
    case LOCK_EXCL: lock->set_state(LOCK_EXCL_SYNC); break;
    default: ceph_abort();
    }

    int gather = 0;
    // 现有写者退出前不能对外公布同步视图。
    if (lock->is_wrlocked()) {
      gather++;
      // 缓存可能长期保留写引用，先发起失效，等最后一个引用归还后再退锁。
      if (lock->is_cached())
	invalidate_lock_caches(lock);

      // After a client request is early replied the mdlog won't be flushed
      // immediately, but before safe replied the request will hold the write
      // locks. So if the client sends another request to a different MDS
      // daemon, which then needs to request read lock from current MDS daemon,
      // then that daemon maybe stuck at most for 5 seconds. Which will lead
      // the client stuck at most 5 seconds.
      //
      // Let's try to flush the mdlog when the write lock is held, which will
      // release the write locks after mdlog is successfully flushed.
      // 催刷持锁变更，让日志完成回调尽快释放写引用。
      mds->mdlog->flush();
    }
    
    // 退出分散写时先发无数据的同步请求，等待各副本回传更新。
    if (lock->get_parent()->is_replicated() && old_state == LOCK_MIX) {
      send_lock_message(lock, LOCK_AC_SYNC);
      lock->init_gather();
      gather++;
    }
    
    if (in && in->is_head()) {
      // 目标状态不允许的已发权限必须先收回。
      if (in->issued_caps_need_gather(lock)) {
	if (need_issue)
	  *need_issue = true;
	else
	  issue_caps(in);
	gather++;
      }
    }
    
    bool need_recover = false;
    if (lock->get_type() == CEPH_LOCK_IFILE) {
      ceph_assert(in);
      // 文件元数据待恢复时把恢复也计入同步前置条件。
      if (in->state_test(CInode::STATE_NEEDSRECOVER)) {
        mds->mdcache->queue_file_recover(in);
	need_recover = true;
        gather++;
      }
    }
    
    // 无其他阻塞但有脏统计时，固定权威并交给异步回写。
    if (!gather && lock->is_dirty()) {
      lock->get_parent()->auth_pin(lock);
      scatter_writebehind(static_cast<ScatterLock*>(lock));
      return false;
    }

    // 有未决条件时固定对象，恢复和确认路径将再次评估。
    if (gather) {
      lock->get_parent()->auth_pin(lock);
      if (need_recover)
	mds->mdcache->do_file_recover();
      return false;
    }
  }

  // 所有前提满足后才向副本广播带数据的同步消息。
  if (lock->get_parent()->is_replicated()) {    // FIXME
    bufferlist data;
    lock->encode_locked_state(data);
    send_lock_message(lock, LOCK_AC_SYNC, data);
  }
  // 发布同步态后唤醒读者，再按新状态调整当前版本能力。
  lock->set_state(LOCK_SYNC);
  lock->finish_waiters(SimpleLock::WAIT_RD|SimpleLock::WAIT_STABLE);
  if (in && in->is_head()) {
    if (need_issue)
      *need_issue = true;
    else
      issue_caps(in);
  }
  return true;
}

// 让简单锁转向唯一客户端独占，先排空不兼容的读写引用。
void Locker::simple_excl(SimpleLock *lock, bool *need_issue)
{
  dout(7) << "simple_excl on " << *lock << " on " << *lock->get_parent() << dendl;
  ceph_assert(lock->get_parent()->is_auth());
  ceph_assert(lock->is_stable());

  CInode *in = 0;
  if (lock->get_cap_shift())
    in = static_cast<CInode *>(lock->get_parent());

  // 来源状态决定是否还需通知副本锁定。
  switch (lock->get_state()) {
  case LOCK_LOCK: lock->set_state(LOCK_LOCK_EXCL); break;
  case LOCK_SYNC: lock->set_state(LOCK_SYNC_EXCL); break;
  case LOCK_XSYN: lock->set_state(LOCK_XSYN_EXCL); break;
  default: ceph_abort();
  }
  
  int gather = 0;
  if (lock->is_rdlocked())
    gather++;
  if (lock->is_wrlocked())
    gather++;
  // 缓存持有的读写锁也会阻止独占，必须触发失效。
  if (gather && lock->is_cached())
    invalidate_lock_caches(lock);

  // 从同步态进入独占时副本可能仍允许读，需要逐一确认。
  if (lock->get_parent()->is_replicated() && 
      lock->get_state() != LOCK_LOCK_EXCL &&
      lock->get_state() != LOCK_XSYN_EXCL) {
    send_lock_message(lock, LOCK_AC_LOCK);
    lock->init_gather();
    gather++;
  }
  
  if (in && in->is_head()) {
    // 检查已发能力是否超出新状态上限，必要时要求归还。
    if (in->issued_caps_need_gather(lock)) {
      if (need_issue)
	*need_issue = true;
      else
	issue_caps(in);
      gather++;
    }
  }
  
  // 还需等待时固定权威，否则立即开放独占态并唤醒写者。
  if (gather) {
    lock->get_parent()->auth_pin(lock);
  } else {
    lock->set_state(LOCK_EXCL);
    lock->finish_waiters(SimpleLock::WAIT_WR|SimpleLock::WAIT_STABLE);
    // 新稳定态可能允许额外权限，交给外层或本端发放。
    if (in) {
      if (need_issue)
	*need_issue = true;
      else
	issue_caps(in);
    }
  }
}

// 将锁收回到权威端集中控制，协调租约、读者、能力和副本。
void Locker::simple_lock(SimpleLock *lock, bool *need_issue)
{
  dout(7) << "simple_lock on " << *lock << " on " << *lock->get_parent() << dendl;
  ceph_assert(lock->get_parent()->is_auth());
  ceph_assert(lock->is_stable());
  ceph_assert(lock->get_state() != LOCK_LOCK);
  
  CInode *in = 0;
  if (lock->get_cap_shift())
    in = static_cast<CInode *>(lock->get_parent());

  int old_state = lock->get_state();

  switch (lock->get_state()) {
  case LOCK_SYNC: lock->set_state(LOCK_SYNC_LOCK); break;
  case LOCK_XSYN: lock->set_state(LOCK_XSYN_LOCK); break;
  case LOCK_EXCL: lock->set_state(LOCK_EXCL_LOCK); break;
  // 离开分散态时已响应集中请求，清掉待处理标记。
  case LOCK_MIX: lock->set_state(LOCK_MIX_LOCK);
    (static_cast<ScatterLock *>(lock))->clear_unscatter_wanted();
    break;
  case LOCK_TSYN: lock->set_state(LOCK_TSYN_LOCK); break;
  default: ceph_abort();
  }

  int gather = 0;
  // 正在出租的目录项必须先等客户端撤租。
  if (lock->is_leased()) {
    gather++;
    revoke_client_leases(lock);
  }
  // 等待读者退出时还要解除缓存长期持有的读引用。
  if (lock->is_rdlocked()) {
    if (lock->is_cached())
      invalidate_lock_caches(lock);
    gather++;
  }
  if (in && in->is_head()) {
    // 目标锁定状态不允许保留的能力也算一项等待条件。
    if (in->issued_caps_need_gather(lock)) {
      if (need_issue)
	*need_issue = true;
      else
	issue_caps(in);
      gather++;
    }
  }

  bool need_recover = false;
  if (lock->get_type() == CEPH_LOCK_IFILE) {
    ceph_assert(in);
    // 需要文件恢复时先入队，获得权威固定后再启动。
    if(in->state_test(CInode::STATE_NEEDSRECOVER)) {
      mds->mdcache->queue_file_recover(in);
      need_recover = true;
      gather++;
    }
  }

  // 分散写转锁定且本地尚未收敛时，推迟向副本发锁定指令。
  if (lock->get_parent()->is_replicated() &&
      lock->get_state() == LOCK_MIX_LOCK &&
      gather) {
    dout(10) << " doing local stage of mix->lock gather before gathering from replicas" << dendl;
  } else {
    // move to second stage of gather now, so we don't send the lock action later.
    // 第二阶段表示可以开始收集副本更新。
    if (lock->get_state() == LOCK_MIX_LOCK)
      lock->set_state(LOCK_MIX_LOCK2);

    // 原状态已使副本锁定时无需重复发送。
    if (lock->get_parent()->is_replicated() &&
	lock->get_sm()->states[old_state].replica_state != LOCK_LOCK) {  // replica may already be LOCK
      gather++;
      send_lock_message(lock, LOCK_AC_LOCK);
      lock->init_gather();
    }
  }

  // 无待确认项但仍有脏数据时先完成日志回写。
  if (!gather && lock->is_dirty()) {
    lock->get_parent()->auth_pin(lock);
    scatter_writebehind(static_cast<ScatterLock*>(lock));
    return;
  }

  // 过渡期间保留权威固定，防止对象在等待中被迁移。
  if (gather) {
    lock->get_parent()->auth_pin(lock);
    if (need_recover)
      mds->mdcache->do_file_recover();
  } else {
    // 立即完成时通知独占、写入及稳定等待者重新竞争。
    lock->set_state(LOCK_LOCK);
    lock->finish_waiters(ScatterLock::WAIT_XLOCK|ScatterLock::WAIT_WR|ScatterLock::WAIT_STABLE);
  }

  // The gather also waits for the locks held here, often by requests that
  // were early-replied and drop them only once journaled.  The requests
  // that wait for this lock may all be on the replicas, where nudge_log()
  // cannot reach our log: flush it rather than wait for the next tick, as
  // the replicas do when they get LOCK_AC_LOCK.
  // 过渡仍被持锁变更挡住时推动日志完成。
  if (lock->is_unstable_and_locked())
    mds->mdlog->flush();
}


// 为请求预留独占位置，真正的持有者由取锁入口登记。
void Locker::simple_xlock(SimpleLock *lock)
{
  dout(7) << "simple_xlock on " << *lock << " on " << *lock->get_parent() << dendl;
  ceph_assert(lock->get_parent()->is_auth());
  //assert(lock->is_stable());
  ceph_assert(lock->get_state() != LOCK_XLOCK);
  
  CInode *in = 0;
  if (lock->get_cap_shift())
    in = static_cast<CInode *>(lock->get_parent());

  // 从稳定态进入时新增固定，连续独占沿用原有固定。
  if (lock->is_stable())
    lock->get_parent()->auth_pin(lock);

  // 只能从集中锁定或前一笔独占完成态发起。
  switch (lock->get_state()) {
  case LOCK_LOCK: 
  case LOCK_XLOCKDONE: lock->set_state(LOCK_LOCK_XLOCK); break;
  default: ceph_abort();
  }

  int gather = 0;
  // 缓存中的读写引用也会阻塞预独占，存在冲突时启动撤权。
  if (lock->is_rdlocked())
    gather++;
  if (lock->is_wrlocked())
    gather++;
  if (gather && lock->is_cached())
    invalidate_lock_caches(lock);
  
  if (in && in->is_head()) {
    // 现有客户端权限与独占冲突时立即要求归还。
    if (in->issued_caps_need_gather(lock)) {
      issue_caps(in);
      gather++;
    }
  }

  // 无阻塞只进入预独占状态，还没有把锁交给请求。
  if (!gather) {
    lock->set_state(LOCK_PREXLOCK);
    //assert("shouldn't be called if we are already xlockable" == 0);
  }
}





// ==========================================================================
// scatter lock

/*

Some notes on scatterlocks.

 - The scatter/gather is driven by the inode lock.  The scatter always
   brings in the latest metadata from the fragments.

 - When in a scattered/MIX state, fragments are only allowed to
   update/be written to if the accounted stat matches the inode's
   current version.

 - That means, on gather, we _only_ assimilate diffs for frag metadata
   that match the current version, because those are the only ones
   written during this scatter/gather cycle.  (Others didn't permit
   it.)  We increment the version and journal this to disk.

 - When possible, we also simultaneously update our local frag
   accounted stats to match.

 - On scatter, the new inode info is broadcast to frags, both local
   and remote.  If possible (auth and !frozen), the dirfrag auth
   should update the accounted state (if it isn't already up to date).
   Note that this may occur on both the local inode auth node and
   inode replicas, so there are two potential paths. If it is NOT
   possible, they need to mark_stale to prevent any possible writes.

 - A scatter can be to MIX (potentially writeable) or to SYNC (read
   only).  Both are opportunities to update the frag accounted stats,
   even though only the MIX case is affected by a stale dirfrag.

 - Because many scatter/gather cycles can potentially go by without a
   frag being able to update its accounted stats (due to being frozen
   by exports/refragments in progress), the frag may have (even very)
   old stat versions.  That's fine.  If when we do want to update it,
   we can update accounted_* and the version first.

*/

// 分散回写的日志回调保留锁和变更，完成后继续收敛。
class C_Locker_ScatterWB : public LockerLogContext {
  // 记录需要结束本轮刷新的分散锁。
  ScatterLock *lock;
  // 变更持有投影与回写期间的写引用。
  MutationRef mut;
public:
  C_Locker_ScatterWB(Locker *l, ScatterLock *sl, MutationRef& m) :
    LockerLogContext(l), lock(sl), mut(m) {}
  // 日志完成后统一应用变更并通知等待方。
  void finish(int r) override { 
    locker->scatter_writebehind_finish(lock, mut); 
  }
};

// 汇总分片增量，将新的 inode 统计与已计入的分片基准一起记日志。
void Locker::scatter_writebehind(ScatterLock *lock)
{
  CInode *in = static_cast<CInode*>(lock->get_parent());
  dout(10) << "scatter_writebehind " << in->get_inode()->mtime << " on " << *lock << " on " << *in << dendl;

  // journal
  MutationRef mut(new MutationImpl());
  mut->ls = mds->mdlog->get_current_segment();

  // forcefully take a wrlock
  // 即使锁在转换中也要保留写引用，阻止回写前提前稳定。
  lock->get_wrlock(true);
  auto it = mut->emplace_lock(lock, MutationImpl::LockOp::WRLOCK);
  ceph_assert(it->is_wrlock());

  // 建立新投影前先保护旧快照版本。
  in->pre_cow_old_inode();  // avoid cow mayhem

  auto pi = in->project_inode(mut);
  pi.inode->version = in->pre_dirty();

  // 按锁类型合并本轮分片更新，然后标记刷新在途。
  in->finish_scatter_gather_update(lock->get_type(), mut);
  lock->start_flush();

  EUpdate *le = new EUpdate(mds->mdlog, "scatter_writebehind");

  // 将父链和脏 inode 纳入同一元数据事件。
  mdcache->predirty_journal_parents(mut, &le->metablob, in, 0, PREDIRTY_PRIMARY);
  mdcache->journal_dirty_inode(mut.get(), &le->metablob, in);
  
  // 记录已计入的统计基准，后续轮次据此计算增量。
  in->finish_scatter_gather_update_accounted(lock->get_type(), &le->metablob);

  // 日志回调接手锁与变更，主动催刷以推进收敛。
  mds->mdlog->submit_entry(le, new C_Locker_ScatterWB(this, lock, mut));
  mds->mdlog->flush();
}

// 应用分散回写结果，按转换方向通知副本并释放保护。
void Locker::scatter_writebehind_finish(ScatterLock *lock, MutationRef& mut)
{
  CInode *in = static_cast<CInode*>(lock->get_parent());
  dout(10) << "scatter_writebehind_finish on " << *lock << " on " << *in << dendl;

  // 先使投影生效，再把本次刷新标为结束。
  mut->apply();

  lock->finish_flush();

  // if replicas may have flushed in a mix->lock state, send another
  // message so they can finish_flush().
  // 部分离开混合态的路径没有后续同步广播，需要单独通知刷新完成。
  if (in->is_replicated()) {
    switch (lock->get_state()) {
    case LOCK_MIX_LOCK:
    case LOCK_MIX_LOCK2:
    case LOCK_MIX_EXCL:
    case LOCK_MIX_TSYN:
      send_lock_message(lock, LOCK_AC_LOCKFLUSHED);
    }
  }

  // 归还写引用会再次评估锁，随后清理变更资源。
  drop_locks(mut.get());
  mut->cleanup();

  // 确认已稳定再唤醒等待稳定的调用者。
  if (lock->is_stable())
    lock->finish_waiters(ScatterLock::WAIT_STABLE);

  //scatter_eval_gather(lock);
}

// 为目录分片树和递归统计选择集中、分散或同步状态。
void Locker::scatter_eval(ScatterLock *lock, bool *need_issue)
{
  dout(10) << "scatter_eval " << *lock << " on " << *lock->get_parent() << dendl;

  ceph_assert(lock->get_parent()->is_auth());
  ceph_assert(lock->is_stable());

  // 冻结期间不启动新的常规分散转换。
  if (lock->get_parent()->is_freezing_or_frozen()) {
    dout(20) << "  freezing|frozen" << dendl;
    return;
  }

  // 只读模式无需保留分散写能力。
  if (mdcache->is_readonly()) {
    if (lock->get_state() != LOCK_SYNC) {
      dout(10) << "scatter_eval read-only FS, syncing " << *lock << " on " << *lock->get_parent() << dendl;
      simple_sync(lock, need_issue);
    }
    return;
  }
  
  // 读者退出后优先响应显式分散请求。
  if (!lock->is_rdlocked() &&
      lock->get_state() != LOCK_MIX &&
      lock->get_scatter_wanted()) {
    dout(10) << "scatter_eval scatter_wanted, bump to mix " << *lock
	     << " on " << *lock->get_parent() << dendl;
    scatter_mix(lock, need_issue);
    return;
  }

  // 递归统计在存在副本时允许分散更新，否则集中在本地。
  if (lock->get_type() == CEPH_LOCK_INEST) {
    // in general, we want to keep INEST writable at all times.
    if (!lock->is_rdlocked()) {
      if (lock->get_parent()->is_replicated()) {
	if (lock->get_state() != LOCK_MIX)
	  scatter_mix(lock, need_issue);
      } else {
	if (lock->get_state() != LOCK_LOCK)
	  simple_lock(lock, need_issue);
      }
    }
    return;
  }

  CInode *in = static_cast<CInode*>(lock->get_parent());
  // 不处于子树边界或属于基础 inode 时，写者退出后可同步分片树。
  if (!in->has_subtree_or_exporting_dirfrag() || in->is_base()) {
    // i _should_ be sync.
    if (!lock->is_wrlocked() &&
	lock->get_state() != LOCK_SYNC) {
      dout(10) << "scatter_eval no wrlocks|xlocks, not subtree root inode, syncing" << dendl;
      simple_sync(lock, need_issue);
    }
  }
}


/*
 * mark a scatterlock to indicate that the dir fnode has some dirty data
 */
// 标记分片统计有新变化，按首次入队时间安排后续汇总。
void Locker::mark_updated_scatterlock(ScatterLock *lock)
{
  lock->mark_dirty();
  // 已排队的更新保留原时间，持续写入不会推迟首次催促。
  if (lock->get_updated_item()->is_on_list()) {
    dout(10) << "mark_updated_scatterlock " << *lock
	     << " - already on list since " << lock->get_update_stamp() << dendl;
  } else {
    updated_scatterlocks.push_back(lock->get_updated_item());
    utime_t now = ceph_clock_now();
    lock->set_update_stamp(now);
    dout(10) << "mark_updated_scatterlock " << *lock
	     << " - added at " << now << dendl;
  }
}

/*
 * this is called by scatter_tick and LogSegment::try_to_trim() when
 * trying to flush dirty scattered data (i.e. updated fnode) back to
 * the inode.
 *
 * we need to lock|scatter in order to push fnode changes into the
 * inode.dirstat.
 */
// 周期催促不带回调，日志段过期检查则传入子回调，唤醒后还要重查过期条件。
void Locker::scatter_nudge(ScatterLock *lock, MDSContext *c, bool forcelockchange)
{
  CInode *p = static_cast<CInode *>(lock->get_parent());

  // 冻结期间将回调挂到解冻事件，无回调的脏锁重新排队。
  if (p->is_frozen() || p->is_freezing()) {
    dout(10) << "scatter_nudge waiting for unfreeze on " << *p << dendl;
    if (c) 
      p->add_waiter(MDSCacheObject::WAIT_UNFREEZE, c);
    else if (lock->is_dirty())
      // just requeue.  not ideal.. starvation prone..
      updated_scatterlocks.push_back(lock->get_updated_item());
    return;
  }

  // 权威不明时先等迁移结束，再决定本地推进还是通知远端。
  if (p->is_ambiguous_auth()) {
    dout(10) << "scatter_nudge waiting for single auth on " << *p << dendl;
    if (c) 
      p->add_waiter(MDSCacheObject::WAIT_SINGLEAUTH, c);
    else if (lock->is_dirty())
      // just requeue.  not ideal.. starvation prone..
      updated_scatterlocks.push_back(lock->get_updated_item());
    return;
  }

  if (p->is_auth()) {
    int count = 0;
    // 权威端通过改变稳定状态迫使分片数据汇入 inode。
    while (true) {
      if (lock->is_stable()) {
	// can we do it now?
	//  (only if we're not replicated.. if we are, we really do need
	//   to nudge the lock state!)
	/*
	  actually, even if we're not replicated, we can't stay in MIX, because another mds
	  could discover and replicate us at any time.  if that happens while we're flushing,
	  they end up in MIX but their inode has the old scatterstat version.

	if (!forcelockchange && !lock->get_parent()->is_replicated() && lock->can_wrlock(-1)) {
	  dout(10) << "scatter_nudge auth, propagating " << *lock << " on " << *p << dendl;
	  scatter_writebehind(lock);
	  if (c)
	    lock->add_waiter(SimpleLock::WAIT_STABLE, c);
	  return;
	}
	*/

	// 只读时至多发起同步就退出，此分支没有把 c 挂到稳定等待队列。
	if (mdcache->is_readonly()) {
	  if (lock->get_state() != LOCK_SYNC) {
	    dout(10) << "scatter_nudge auth, read-only FS, syncing " << *lock << " on " << *p << dendl;
	    simple_sync(static_cast<ScatterLock*>(lock));
	  }
	  break;
	}

	// adjust lock state
	dout(10) << "scatter_nudge auth, scatter/unscattering " << *lock << " on " << *p << dendl;
	// 按锁类型选择转换，已有副本时优先进入分散态以更新基准。
	switch (lock->get_type()) {
	case CEPH_LOCK_IFILE:
	  if (p->is_replicated() && lock->get_state() != LOCK_MIX)
	    scatter_mix(static_cast<ScatterLock*>(lock));
	  else if (lock->get_state() != LOCK_LOCK)
	    simple_lock(static_cast<ScatterLock*>(lock));
	  else
	    simple_sync(static_cast<ScatterLock*>(lock));
	  break;
	  
	case CEPH_LOCK_IDFT:
	case CEPH_LOCK_INEST:
	  // 分片树与递归统计也通过切换集中或同步状态推动回写。
	  if (p->is_replicated() && lock->get_state() != LOCK_MIX)
	    scatter_mix(lock);
	  else if (lock->get_state() != LOCK_LOCK)
	    simple_lock(lock);
	  else
	    simple_sync(lock);
	  break;
	default:
	  ceph_abort();
	}
	++count;
	// 两次同步转换仍未进入等待时停止，避免无回调路径空转。
	if (lock->is_stable() && count == 2) {
	  dout(10) << "scatter_nudge oh, stable after two cycles." << dendl;
	  // this should only realy happen when called via
	  // handle_file_lock due to AC_NUDGE, because the rest of the
	  // time we are replicated or have dirty data and won't get
	  // called.  bailing here avoids an infinite loop.
	  ceph_assert(!c); 
	  break;
	}
      } else {
	dout(10) << "scatter_nudge auth, waiting for stable " << *lock << " on " << *p << dendl;
	// 已进入过渡态时把调用者交给稳定等待队列。
	if (c)
	  lock->add_waiter(SimpleLock::WAIT_STABLE, c);
	return;
      }
    }
  } else {
    dout(10) << "scatter_nudge replica, requesting scatter/unscatter of " 
	     << *lock << " on " << *p << dendl;
    // request unscatter?
    mds_rank_t auth = lock->get_parent()->authority().first;
    // 副本只能向可处理请求的权威端发送催促。
    if (!mds->is_cluster_degraded() || mds->mdsmap->is_clientreplay_or_active_or_stopping(auth)) {
      mds->send_message_mds(make_message<MLock>(lock, LOCK_AC_NUDGE, mds->get_nodeid()), auth);
    }

    // wait...
    // 有回调则等待稳定，仍脏的锁也保留周期重试机会。
    if (c)
      lock->add_waiter(SimpleLock::WAIT_STABLE, c);

    // also, requeue, in case we had wrong auth or something
    if (lock->is_dirty())
      updated_scatterlocks.push_back(lock->get_updated_item());
  }
}

// 按入队时间推进到期的分散更新，限制本轮扫描次数。
void Locker::scatter_tick()
{
  dout(10) << "scatter_tick" << dendl;
  
  // updated
  utime_t now = ceph_clock_now();
  // 以初始队长为上限，催促期间可能有对象重新入队。
  int n = updated_scatterlocks.size();
  while (!updated_scatterlocks.empty()) {
    ScatterLock *lock = updated_scatterlocks.front();

    if (n-- == 0) break;  // scatter_nudge() may requeue; avoid looping
    
    // 已经清洁的队首可以直接移除。
    if (!lock->is_dirty()) {
      updated_scatterlocks.pop_front();
      dout(10) << " removing from updated_scatterlocks " 
	       << *lock << " " << *lock->get_parent() << dendl;
      continue;
    }
    // 队首尚未达到配置的秒数时停止本轮检查。
    if (now - lock->get_update_stamp() < g_conf()->mds_scatter_nudge_interval)
      break;
    // 先摘下再催促，允许未完成的锁回到队尾。
    updated_scatterlocks.pop_front();
    scatter_nudge(lock, 0);
  }
  // 统一推动本轮产生的日志写入。
  mds->mdlog->flush();
}


// 临时同步入口尚未实现，断言后会直接终止，后续转换代码不可达。
void Locker::scatter_tempsync(ScatterLock *lock, bool *need_issue)
{
  dout(10) << "scatter_tempsync " << *lock
	   << " on " << *lock->get_parent() << dendl;
  ceph_assert(lock->get_parent()->is_auth());
  ceph_assert(lock->is_stable());

  ceph_abort_msg("not fully implemented, at least not for filelock");

  CInode *in = static_cast<CInode *>(lock->get_parent());

  switch (lock->get_state()) {
  case LOCK_SYNC: ceph_abort();   // this shouldn't happen
  case LOCK_LOCK: lock->set_state(LOCK_LOCK_TSYN); break;
  case LOCK_MIX: lock->set_state(LOCK_MIX_TSYN); break;
  default: ceph_abort();
  }

  int gather = 0;
  if (lock->is_wrlocked()) {
    if (lock->is_cached())
      invalidate_lock_caches(lock);
    gather++;
  }

  if (lock->get_cap_shift() &&
      in->is_head() &&
      in->issued_caps_need_gather(lock)) {
    if (need_issue)
      *need_issue = true;
    else
      issue_caps(in);
    gather++;
  }

  if (lock->get_state() == LOCK_MIX_TSYN &&
      in->is_replicated()) {
    lock->init_gather();
    send_lock_message(lock, LOCK_AC_LOCK);
    gather++;
  }

  if (gather) {
    in->auth_pin(lock);
  } else {
    // do tempsync
    lock->set_state(LOCK_TSYN);
    lock->finish_waiters(ScatterLock::WAIT_RD|ScatterLock::WAIT_STABLE);
    if (lock->get_cap_shift()) {
      if (need_issue)
	*need_issue = true;
      else
	issue_caps(in);
    }
  }
}



// ==========================================================================
// local lock

// 调用者已确认本地可写时，登记客户端写引用与持锁记录。
void Locker::local_wrlock_grab(LocalLockC *lock, MutationRef& mut)
{
  dout(7) << "local_wrlock_grab  on " << *lock
	  << " on " << *lock->get_parent() << dendl;  
  
  ceph_assert(lock->can_wrlock());
  lock->get_wrlock(mut->get_client());

  auto it = mut->emplace_lock(lock, MutationImpl::LockOp::WRLOCK);
  ceph_assert(it->is_wrlock());
}

// 立即尝试本地写锁，冲突则等待写条件变化。
bool Locker::local_wrlock_start(LocalLockC *lock, const MDRequestRef& mut)
{
  dout(7) << "local_wrlock_start  on " << *lock
	  << " on " << *lock->get_parent() << dendl;  
  
  if (lock->can_wrlock()) {
    // 成功后由请求持锁表负责配对释放。
    lock->get_wrlock(mut->get_client());
    auto it = mut->emplace_lock(lock, MutationImpl::LockOp::WRLOCK);
    ceph_assert(it->is_wrlock());
    return true;
  } else {
    // 只等待本地写事件，无需向副本发送锁消息。
    lock->add_waiter(SimpleLock::WAIT_WR, new C_MDS_RetryRequest(mdcache, mut));
    return false;
  }
}

// 释放本地写引用，最后一个写者退出后优先唤醒独占申请。
void Locker::local_wrlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut)
{
  ceph_assert(it->is_wrlock());
  LocalLockC *lock = static_cast<LocalLockC*>(it->lock);
  dout(7) << "local_wrlock_finish  on " << *lock
	  << " on " << *lock->get_parent() << dendl;  
  lock->put_wrlock();
  mut->locks.erase(it);
  // 有独占者排队才会阻挡后来的写者。
  if (lock->get_num_wrlocks() == 0) {
    /* wrlocks do not wait unless an xlocker is waiting */
    ceph_assert(!lock->is_waiter_for(SimpleLock::WAIT_WR) || lock->is_waiter_for(SimpleLock::WAIT_XLOCK));
    lock->finish_waiters(SimpleLock::WAIT_XLOCK);
  }
}

// 申请本地独占前先发起缓存失效，缓存持有的引用可能尚未释放。
bool Locker::local_xlock_start(LocalLockC *lock, const MDRequestRef& mut)
{
  dout(7) << "local_xlock_start  on " << *lock
	  << " on " << *lock->get_parent() << dendl;  
  
  if (lock->is_cached()) {
    invalidate_lock_caches(lock);
  }
  // 现有持有者尚未退出时把整笔请求挂到独占等待队列。
  if (!lock->can_xlock_local()) {
    lock->add_waiter(SimpleLock::WAIT_XLOCK, new C_MDS_RetryRequest(mdcache, mut));
    return false;
  }

  // 将独占权绑定到变更及其客户端。
  lock->get_xlock(mut, mut->get_client());
  auto it = mut->emplace_lock(lock, MutationImpl::LockOp::XLOCK);
  ceph_assert(it->is_xlock());
  return true;
}

// 本地独占结束后先唤醒竞争者，再恢复静默期间受限的能力。
void Locker::local_xlock_finish(const MutationImpl::lock_iterator& it, MutationImpl *mut)
{
  ceph_assert(it->is_xlock());
  LocalLockC *lock = static_cast<LocalLockC*>(it->lock);
  dout(7) << "local_xlock_finish  on " << *lock
	  << " on " << *lock->get_parent() << dendl;  
  lock->put_xlock();
  mut->locks.erase(it);

  // 同时通知等待读、写和独占的请求重新检查条件。
  lock->finish_waiters(SimpleLock::WAIT_XLOCK |
		       SimpleLock::WAIT_WR |
		       SimpleLock::WAIT_RD);

  /* Evaluate locks only after finishing waiters so blocked requests have a
   * chance to acquire ifile/ixattr/etc. before issuing back caps.
   */
  // 静默解除后重算文件、认证、链接和扩展属性权限。
  if (lock->get_type() == CEPH_LOCK_IQUIESCE) {
    auto in = static_cast<CInode*>(lock->get_parent());
    // reevaluate everything related related to caps
    eval(in, CEPH_LOCK_IFILE | CEPH_LOCK_IAUTH | CEPH_LOCK_ILINK | CEPH_LOCK_IXATTR, true);
  }
}



// ==========================================================================
// file lock


// 根据唯一客户端、其他客户端和目录分片需求评估文件锁。
void Locker::file_eval(ScatterLock *lock, bool *need_issue)
{
  CInode *in = static_cast<CInode*>(lock->get_parent());
  int loner_wanted, other_wanted;
  // 分开汇总两类客户端，判断独占是否还能满足全部请求。
  int wanted = in->get_caps_wanted(&loner_wanted, &other_wanted, CEPH_CAP_SFILE);
  dout(7) << "file_eval wanted=" << gcap_string(wanted)
	  << " loner_wanted=" << gcap_string(loner_wanted)
	  << " other_wanted=" << gcap_string(other_wanted)
	  << "  filelock=" << *lock << " on " << *lock->get_parent()
	  << dendl;

  ceph_assert(lock->get_parent()->is_auth());
  ceph_assert(lock->is_stable());

  // 冻结期间不主动切换文件锁。
  if (lock->get_parent()->is_freezing_or_frozen())
    return;

  // 只读模式下统一转向同步读。
  if (mdcache->is_readonly()) {
    if (lock->get_state() != LOCK_SYNC) {
      dout(10) << "file_eval read-only FS, syncing " << *lock << " on " << *lock->get_parent() << dendl;
      simple_sync(lock, need_issue);
    }
    return;
  }

  // excl -> *?
  if (lock->get_state() == LOCK_EXCL) {
    dout(20) << " is excl" << dendl;
    int loner_issued, other_issued, xlocker_issued;
    // 判断是否退出独占还要考虑尚未交回的写权限。
    in->get_caps_issued(&loner_issued, &other_issued, &xlocker_issued, CEPH_CAP_SFILE);
    dout(7) << "file_eval loner_issued=" << gcap_string(loner_issued)
            << " other_issued=" << gcap_string(other_issued)
	    << " xlocker_issued=" << gcap_string(xlocker_issued)
	    << dendl;
    // 唯一写者消失、其他客户端竞争或目录有多个有效持有者时重新选态。
    if (!((loner_wanted|loner_issued) & (CEPH_CAP_ANY_FILE_WR >> CEPH_CAP_SFILE)) ||
	(other_wanted & (CEPH_CAP_GEXCL|CEPH_CAP_GWR|CEPH_CAP_GRD)) ||
	(in->is_dir() && in->multiple_nonstale_caps())) {  // FIXME.. :/
      dout(20) << " should lose it" << dendl;
      // we should lose it.
      //  loner  other   want
      //  R      R       SYNC
      //  R      R|W     MIX
      //  R      W       MIX
      //  R|W    R       MIX
      //  R|W    R|W     MIX
      //  R|W    W       MIX
      //  W      R       MIX
      //  W      R|W     MIX
      //  W      W       MIX
      // -> any writer means MIX; RD doesn't matter.
      // 仍有写需求或写等待者就转混合态，否则等现有写者退出再同步。
      if (((other_wanted|loner_wanted) & CEPH_CAP_GWR) ||
	  lock->is_waiter_for(SimpleLock::WAIT_WR))
	scatter_mix(lock, need_issue);
      else if (!lock->is_wrlocked())   // let excl wrlocks drain first
	simple_sync(lock, need_issue);
      else
	dout(10) << " waiting for wrlock to drain" << dendl;
    }    
  }

  // * -> excl?
  // 没有读者且能选出唯一客户端时再检查独占条件。
  else if (lock->get_state() != LOCK_EXCL &&
	   !lock->is_rdlocked() &&
	   //!lock->is_waiter_for(SimpleLock::WAIT_WR) &&
	   in->get_target_loner() >= 0 &&
	   // 目录要求没有分片委派边界，文件要求有写需求。
	   (in->is_dir() ?
	    !in->has_subtree_or_exporting_dirfrag() :
	    (wanted & (CEPH_CAP_ANY_FILE_WR >> CEPH_CAP_SFILE)))) {
    dout(7) << "file_eval stable, bump to loner " << *lock
	    << " on " << *lock->get_parent() << dendl;
    file_excl(lock, need_issue);
  }

  // * -> mixed?
  // 读者已退出时，显式分散请求或没有唯一客户端的写需求可推动混合转换。
  else if (lock->get_state() != LOCK_MIX &&
	   !lock->is_rdlocked() &&
	   //!lock->is_waiter_for(SimpleLock::WAIT_WR) &&
	   (lock->get_scatter_wanted() ||
	    (in->get_target_loner() < 0 && (wanted & CEPH_CAP_GWR)))) {
    dout(7) << "file_eval stable, bump to mixed " << *lock
	    << " on " << *lock->get_parent() << dendl;
    scatter_mix(lock, need_issue);
  }
  
  // * -> sync?
  // 转回同步必须排空写者和写等待，委派边界上的目录保留混合态。
  else if (lock->get_state() != LOCK_SYNC &&
	   !lock->is_wrlocked() &&   // drain wrlocks first!
	   !lock->is_waiter_for(SimpleLock::WAIT_WR) &&
	   !(wanted & CEPH_CAP_GWR) &&
	   !((lock->get_state() == LOCK_MIX) &&
	     in->is_dir() && in->has_subtree_or_exporting_dirfrag())  // if we are a delegation point, stay where we are
	   //((wanted & CEPH_CAP_RD) || 
	   //in->is_replicated() || 
	   //lock->is_leased() ||
	   //(!loner && lock->get_state() == LOCK_EXCL)) &&
	   ) {
    dout(7) << "file_eval stable, bump to sync " << *lock 
	    << " on " << *lock->get_parent() << dendl;
    simple_sync(lock, need_issue);
  }
  // 没有其他转换接手时主动安排遗留的文件恢复。
  else if (in->state_test(CInode::STATE_NEEDSRECOVER)) {
    mds->mdcache->queue_file_recover(in);
    mds->mdcache->do_file_recover();
  }
}



// 进入混合态前确保副本从同一份统计基准开始更新。
void Locker::scatter_mix(ScatterLock *lock, bool *need_issue)
{
  dout(7) << "scatter_mix " << *lock << " on " << *lock->get_parent() << dendl;

  CInode *in = static_cast<CInode*>(lock->get_parent());
  ceph_assert(in->is_auth());
  ceph_assert(lock->is_stable());

  // 集中锁定时副本已不再写，可以直接初始化分散更新。
  if (lock->get_state() == LOCK_LOCK) {
    in->start_scatter(lock);
    if (in->is_replicated()) {
      // data
      bufferlist softdata;
      // 编码当前受保护状态，随混合指令发送起始数据。
      lock->encode_locked_state(softdata);

      // bcast to replicas
      send_lock_message(lock, LOCK_AC_MIX, softdata);
    }

    // change lock
    // 发布混合态并清掉已经满足的分散需求。
    lock->set_state(LOCK_MIX);
    lock->clear_scatter_wanted();
    if (lock->get_cap_shift()) {
      if (need_issue)
	*need_issue = true;
      else
	issue_caps(in);
    }
  } else {
    // gather?
    // 其他来源先进入对应过渡态，等待冲突资源退出。
    switch (lock->get_state()) {
    case LOCK_SYNC: lock->set_state(LOCK_SYNC_MIX); break;
    case LOCK_EXCL: lock->set_state(LOCK_EXCL_MIX); break;
    case LOCK_XSYN: lock->set_state(LOCK_XSYN_MIX); break;
    case LOCK_TSYN: lock->set_state(LOCK_TSYN_MIX); break;
    default: ceph_abort();
    }

    int gather = 0;
    // 缓存也可能持有读引用，发起失效以便读者退出。
    if (lock->is_rdlocked()) {
      if (lock->is_cached())
	invalidate_lock_caches(lock);
      gather++;
    }
    if (in->is_replicated()) {
      // 同步副本尚能读，先发不带数据的混合请求收集确认。
      if (lock->get_state() == LOCK_SYNC_MIX) { // for the rest states, replicas are already LOCK
	send_lock_message(lock, LOCK_AC_MIX);
	lock->init_gather();
	gather++;
      }
    }
    // 尚有租约时必须等待客户端归还。
    if (lock->is_leased()) {
      revoke_client_leases(lock);
      gather++;
    }
    // 当前版本已有权限超出混合态上限时启动撤权。
    if (lock->get_cap_shift() &&
	in->is_head() &&
	in->issued_caps_need_gather(lock)) {
      if (need_issue)
	*need_issue = true;
      else
	issue_caps(in);
      gather++;
    }
    bool need_recover = false;
    // 文件需要恢复时不能以未核实的数据作为新基准。
    if (in->state_test(CInode::STATE_NEEDSRECOVER)) {
      mds->mdcache->queue_file_recover(in);
      need_recover = true;
      gather++;
    }

    // 有待决事项时固定权威，交给后续收敛路径完成广播。
    if (gather) {
      lock->get_parent()->auth_pin(lock);
      if (need_recover)
	mds->mdcache->do_file_recover();
    } else {
      // 无须等待时就地启动分散更新并通知副本。
      in->start_scatter(lock);
      lock->set_state(LOCK_MIX);
      lock->clear_scatter_wanted();
      if (in->is_replicated()) {
	bufferlist softdata;
	lock->encode_locked_state(softdata);
	send_lock_message(lock, LOCK_AC_MIX, softdata);
      }
      // 新状态影响客户端能力时合并或立即发放。
      if (lock->get_cap_shift()) {
	if (need_issue)
	  *need_issue = true;
	else
	  issue_caps(in);
      }
    }
  }
}


// 为唯一客户端争取文件独占权，协调本地引用、远端写者和恢复。
void Locker::file_excl(ScatterLock *lock, bool *need_issue)
{
  CInode *in = static_cast<CInode*>(lock->get_parent());
  dout(7) << "file_excl " << *lock << " on " << *lock->get_parent() << dendl;  

  ceph_assert(in->is_auth());
  ceph_assert(lock->is_stable());

  // 常规独占要求没有其他 rank 的需求，独占同步态回转是例外。
  ceph_assert((in->get_loner() >= 0 && in->get_mds_caps_wanted().empty()) ||
	 (lock->get_state() == LOCK_XSYN));  // must do xsyn -> excl -> <anything else>
  
  // 保存来源状态，后续据此判断副本是否已经锁定。
  switch (lock->get_state()) {
  case LOCK_SYNC: lock->set_state(LOCK_SYNC_EXCL); break;
  case LOCK_MIX: lock->set_state(LOCK_MIX_EXCL); break;
  case LOCK_LOCK: lock->set_state(LOCK_LOCK_EXCL); break;
  case LOCK_XSYN: lock->set_state(LOCK_XSYN_EXCL); break;
  default: ceph_abort();
  }
  int gather = 0;
  
  // 尚有读写引用时启动缓存失效，等实际退锁后再检查独占条件。
  if (lock->is_rdlocked())
    gather++;
  if (lock->is_wrlocked())
    gather++;
  if (gather && lock->is_cached())
    invalidate_lock_caches(lock);

  // 只有副本尚未锁定时才需要广播并等待确认。
  if (in->is_replicated() &&
      lock->get_state() != LOCK_LOCK_EXCL &&
      lock->get_state() != LOCK_XSYN_EXCL) {  // if we were lock, replicas are already lock.
    send_lock_message(lock, LOCK_AC_LOCK);
    lock->init_gather();
    gather++;
  }
  // 未归还租约也会阻塞独占。
  if (lock->is_leased()) {
    revoke_client_leases(lock);
    gather++;
  }
  // 新独占者接手前要收回其他客户端不兼容的权限。
  if (in->is_head() &&
      in->issued_caps_need_gather(lock)) {
    if (need_issue)
      *need_issue = true;
    else
      issue_caps(in);
    gather++;
  }
  bool need_recover = false;
  // 恢复未完成时先排队，不提前发放独占能力。
  if (in->state_test(CInode::STATE_NEEDSRECOVER)) {
    mds->mdcache->queue_file_recover(in);
    need_recover = true;
    gather++;
  }
  
  // 等待期间固定权威，条件已齐则直接切换并调整授权。
  if (gather) {
    lock->get_parent()->auth_pin(lock);
    if (need_recover)
      mds->mdcache->do_file_recover();
  } else {
    lock->set_state(LOCK_EXCL);
    if (need_issue)
      *need_issue = true;
    else
      issue_caps(in);
  }
}

// 从文件独占态开放受限同步读，同时保留唯一客户端身份。
void Locker::file_xsyn(SimpleLock *lock, bool *need_issue)
{
  dout(7) << "file_xsyn on " << *lock << " on " << *lock->get_parent() << dendl;
  CInode *in = static_cast<CInode *>(lock->get_parent());
  ceph_assert(in->is_auth());
  // 这条路径要求已有唯一客户端且其他 rank 没有能力需求。
  ceph_assert(in->get_loner() >= 0 && in->get_mds_caps_wanted().empty());

  switch (lock->get_state()) {
  case LOCK_EXCL: lock->set_state(LOCK_EXCL_XSYN); break;
  default: ceph_abort();
  }
  
  int gather = 0;
  // 写引用尚在时先使相关锁缓存失效。
  if (lock->is_wrlocked()) {
    if (lock->is_cached())
      invalidate_lock_caches(lock);
    gather++;
  }

  // 客户端也必须交回妨碍同步读取的能力。
  if (in->is_head() &&
      in->issued_caps_need_gather(lock)) {
    if (need_issue)
      *need_issue = true;
    else
      issue_caps(in);
    gather++;
  }
  
  // 有冲突则固定权威等待，否则唤醒读者并调整授权。
  if (gather) {
    lock->get_parent()->auth_pin(lock);
  } else {
    lock->set_state(LOCK_XSYN);
    lock->finish_waiters(SimpleLock::WAIT_RD|SimpleLock::WAIT_STABLE);
    if (need_issue)
      *need_issue = true;
    else
      issue_caps(in);
  }
}

// 启动文件扫描前先清理与恢复冲突的客户端权限。
void Locker::file_recover(ScatterLock *lock)
{
  CInode *in = static_cast<CInode *>(lock->get_parent());
  dout(7) << "file_recover " << *lock << " on " << *in << dendl;

  ceph_assert(in->is_auth());
  //assert(lock->is_stable());
  // 入口只接受缓存恢复流程准备好的预扫描状态。
  ceph_assert(lock->get_state() == LOCK_PRE_SCAN); // only called from MDCache::start_files_to_recover()

  int gather = 0;
  
  /*
  if (in->is_replicated()
      lock->get_sm()->states[oldstate].replica_state != LOCK_LOCK) {
    send_lock_message(lock, LOCK_AC_LOCK);
    lock->init_gather();
    gather++;
  }
  */
  // 当前版本需要撤权时先发送新的权限目标。
  if (in->is_head() &&
      in->issued_caps_need_gather(lock)) {
    issue_caps(in);
    gather++;
  }

  // 进入扫描态后，有待确认项就标记稍后恢复，否则直接入队。
  lock->set_state(LOCK_SCAN);
  if (gather)
    in->state_set(CInode::STATE_NEEDSRECOVER);
  else
    mds->mdcache->queue_file_recover(in);
}


// messenger
// 文件、递归统计和分片树共用分散锁消息协议。
void Locker::handle_file_lock(ScatterLock *lock, const cref_t<MLock> &m)
{
  CInode *in = static_cast<CInode*>(lock->get_parent());
  int from = m->get_asker();

  // 重加入中的对象由恢复流程对齐状态，跳过普通锁消息。
  if (mds->is_rejoin()) {
    if (in->is_rejoining()) {
      dout(7) << "handle_file_lock still rejoining " << *in
	      << ", dropping " << *m << dendl;
      return;
    }
  }

  dout(7) << "handle_file_lock a=" << lock->get_lock_action_name(m->get_action())
	  << " on " << *lock
	  << " from mds." << from << " " 
	  << *in << dendl;

  // 只有映射到能力位的锁才需在状态变化后通知客户端。
  bool caps = lock->get_cap_shift();
  
  switch (m->get_action()) {
    // -- replica --
  case LOCK_AC_SYNC:
    ceph_assert(lock->get_state() == LOCK_LOCK ||
	   lock->get_state() == LOCK_MIX ||
	   lock->get_state() == LOCK_MIX_SYNC ||
	   lock->get_state() == LOCK_MIX_SYNC2);
    
    // 混合态收到第一次同步指令时先交回本地更新，等待第二次广播。
    if (lock->get_state() == LOCK_MIX) {
      lock->set_state(LOCK_MIX_SYNC);
      eval_gather(lock, true);
      // 仍有持锁者时发起缓存失效，并推动在途日志释放引用。
      if (lock->is_unstable_and_locked()) {
	if (lock->is_cached())
	  invalidate_lock_caches(lock);
	mds->mdlog->flush();
      }
      break;
    }

    // 收到最终同步数据时核销上一轮在途刷新。
    (static_cast<ScatterLock *>(lock))->finish_flush();
    (static_cast<ScatterLock *>(lock))->clear_flushed();

    // ok
    // 先解码合并结果再发布可读状态。
    lock->decode_locked_state(m->get_data());
    lock->set_state(LOCK_SYNC);

    // 临时持有读引用，覆盖能力发放和等待者唤醒期间。
    lock->get_rdlock();
    if (caps)
      issue_caps(in);
    lock->finish_waiters(SimpleLock::WAIT_RD|SimpleLock::WAIT_STABLE);
    lock->put_rdlock();
    break;
    
  case LOCK_AC_LOCK:
    // 副本按原状态选择退出同步读或退出分散写。
    switch (lock->get_state()) {
    case LOCK_SYNC: lock->set_state(LOCK_SYNC_LOCK); break;
    case LOCK_MIX: lock->set_state(LOCK_MIX_LOCK); break;
    default: ceph_abort();
    }

    // 先检查能否立即确认，仍被占用才失效缓存并催刷。
    eval_gather(lock, true);
    if (lock->is_unstable_and_locked()) {
      if (lock->is_cached())
	invalidate_lock_caches(lock);
      mds->mdlog->flush();
    }

    break;

  // 权威端单独通知回写完成时清理本端刷新标记。
  case LOCK_AC_LOCKFLUSHED:
    (static_cast<ScatterLock *>(lock))->finish_flush();
    (static_cast<ScatterLock *>(lock))->clear_flushed();
    // wake up scatter_nudge waiters
    // 锁本身也已稳定才通知稳定等待者。
    if (lock->is_stable())
      lock->finish_waiters(SimpleLock::WAIT_STABLE);
    break;
    
  case LOCK_AC_MIX:
    ceph_assert(lock->get_state() == LOCK_SYNC ||
           lock->get_state() == LOCK_LOCK ||
	   lock->get_state() == LOCK_SYNC_MIX2);
    
    // 从同步态收到首次混合指令时只收敛读者，不能直接开始写。
    if (lock->get_state() == LOCK_SYNC) {
      // MIXED
      lock->set_state(LOCK_SYNC_MIX);
      eval_gather(lock, true);
      // 在途变更仍持锁时催刷日志，避免权威端一直等待。
      if (lock->is_unstable_and_locked()) {
	if (lock->is_cached())
	  invalidate_lock_caches(lock);
	mds->mdlog->flush();
      }
      break;
    } 

    // ok
    // 已锁定或完成第一阶段后接收分散基准并开放混合写。
    lock->set_state(LOCK_MIX);
    lock->decode_locked_state(m->get_data());

    // 更新客户端权限后再通知等待写入的请求。
    if (caps)
      issue_caps(in);
    
    lock->finish_waiters(SimpleLock::WAIT_WR|SimpleLock::WAIT_STABLE);
    break;


    // -- auth --
  case LOCK_AC_LOCKACK:
    ceph_assert(lock->get_state() == LOCK_SYNC_LOCK ||
           lock->get_state() == LOCK_MIX_LOCK ||
           lock->get_state() == LOCK_MIX_LOCK2 ||
           lock->get_state() == LOCK_MIX_EXCL ||
           lock->get_state() == LOCK_SYNC_EXCL ||
           lock->get_state() == LOCK_SYNC_MIX ||
	   lock->get_state() == LOCK_MIX_TSYN);
    // 锁定确认必须来自本轮仍在等待的副本。
    ceph_assert(lock->is_gathering(from));
    lock->remove_gather(from);
    
    // 只有退出混合态的确认才携带需要合并的分片数据。
    if (lock->get_state() == LOCK_MIX_LOCK ||
	lock->get_state() == LOCK_MIX_LOCK2 ||
	lock->get_state() == LOCK_MIX_EXCL ||
	lock->get_state() == LOCK_MIX_TSYN) {
      lock->decode_locked_state(m->get_data());
      // replica is waiting for AC_LOCKFLUSHED, eval_gather() should not
      // delay calling scatter_writebehind().
      // 新增副本数据后不能沿用之前的刷新完成标记。
      lock->clear_flushed();
    }

    if (lock->is_gathering()) {
      dout(7) << "handle_file_lock " << *in << " from " << from
	      << ", still gathering " << lock->get_gather_set() << dendl;
    } else {
      dout(7) << "handle_file_lock " << *in << " from " << from
	      << ", last one" << dendl;
      // 最后一个锁定确认到达后重新检查全部收敛条件。
      eval_gather(lock);
    }
    break;
    
  case LOCK_AC_SYNCACK:
    ceph_assert(lock->get_state() == LOCK_MIX_SYNC);
    ceph_assert(lock->is_gathering(from));
    // 同步确认逐个核销，先合并该副本返回的更新。
    lock->remove_gather(from);
    
    lock->decode_locked_state(m->get_data());

    if (lock->is_gathering()) {
      dout(7) << "handle_file_lock " << *in << " from " << from
	      << ", still gathering " << lock->get_gather_set() << dendl;
    } else {
      dout(7) << "handle_file_lock " << *in << " from " << from
	      << ", last one" << dendl;
      // 所有副本交回数据后才能开始最终同步或日志回写。
      eval_gather(lock);
    }
    break;

  case LOCK_AC_MIXACK:
    ceph_assert(lock->get_state() == LOCK_SYNC_MIX);
    ceph_assert(lock->is_gathering(from));
    // 混合确认只表示副本已退出同步读，不带分片增量。
    lock->remove_gather(from);
    
    if (lock->is_gathering()) {
      dout(7) << "handle_file_lock " << *in << " from " << from
	      << ", still gathering " << lock->get_gather_set() << dendl;
    } else {
      dout(7) << "handle_file_lock " << *in << " from " << from
	      << ", last one" << dendl;
      // 全部同意后由权威端决定何时广播混合基准。
      eval_gather(lock);
    }
    break;


    // requests....
  case LOCK_AC_REQSCATTER:
    // 副本已有权威固定，正在冻结时也可响应其分散请求。
    if (lock->is_stable()) {
      /* NOTE: we can do this _even_ if !can_auth_pin (i.e. freezing)
       *  because the replica should be holding an auth_pin if they're
       *  doing this (and thus, we are freezing, not frozen, and indefinite
       *  starvation isn't an issue).
       */
      dout(7) << "handle_file_lock got scatter request on " << *lock
	      << " on " << *lock->get_parent() << dendl;
      // 若并发转换已满足请求，无需重复进入混合态。
      if (lock->get_state() != LOCK_MIX)  // i.e., the reqscatter didn't race with an actual mix/scatter
	scatter_mix(lock);
    } else {
      dout(7) << "handle_file_lock got scatter request, !stable, marking scatter_wanted on " << *lock
	      << " on " << *lock->get_parent() << dendl;
      // 锁尚未稳定时记住需求，由后续评估兑现。
      lock->set_scatter_wanted();
    }
    break;

  case LOCK_AC_REQUNSCATTER:
    // 停止分散请求只对仍处于混合态的稳定锁立即生效。
    if (lock->is_stable()) {
      /* NOTE: we can do this _even_ if !can_auth_pin (i.e. freezing)
       *  because the replica should be holding an auth_pin if they're
       *  doing this (and thus, we are freezing, not frozen, and indefinite
       *  starvation isn't an issue).
       */
      dout(7) << "handle_file_lock got unscatter request on " << *lock
	      << " on " << *lock->get_parent() << dendl;
      if (lock->get_state() == LOCK_MIX)  // i.e., the reqscatter didn't race with an actual mix/scatter
	simple_lock(lock);  // FIXME tempsync?
    } else {
      dout(7) << "handle_file_lock ignoring unscatter request on " << *lock
	      << " on " << *lock->get_parent() << dendl;
      // 过渡中保留集中锁定需求，等待重新评估。
      lock->set_unscatter_wanted();
    }
    break;

  case LOCK_AC_REQRDLOCK:
    // 请求同步读时复用普通锁的权威端判断。
    handle_reqrdlock(lock, m);
    break;

  case LOCK_AC_NUDGE:
    // 权威已经迁移或不再有副本时忽略迟到的催促。
    if (!lock->get_parent()->is_auth()) {
      dout(7) << "handle_file_lock IGNORING nudge on non-auth " << *lock
	      << " on " << *lock->get_parent() << dendl;
    } else if (!lock->get_parent()->is_replicated()) {
      dout(7) << "handle_file_lock IGNORING nudge on non-replicated " << *lock
	      << " on " << *lock->get_parent() << dendl;
    } else {
      dout(7) << "handle_file_lock trying nudge on " << *lock
	      << " on " << *lock->get_parent() << dendl;
      // 仍管理副本时推动状态转换并催刷本端日志。
      scatter_nudge(lock, 0, true);
      mds->mdlog->flush();
    }
    break;

  // 未定义的动作不能按已知确认继续推进。
  default:
    ceph_abort();
  }  
}
