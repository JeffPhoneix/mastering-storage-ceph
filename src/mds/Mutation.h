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

#ifndef CEPH_MDS_MUTATION_H
#define CEPH_MDS_MUTATION_H

#include <list>
#include <map>
#include <optional>
#include <ostream>
#include <set>
#include <unordered_map>
#include <vector>
#include <memory>

#include "common/ref.h" // for cref_t
#include "include/cephfs/types.h" // for mds_rank_t
#include "include/Context.h"
#include "include/interval_set.h"
#include "include/elist.h"
#include "common/filepath.h"

#include "Capability.h"
#include "LogSegmentRef.h"
#include "mdstypes.h" // for dirfrag_t
#include "metareqid_t.h"

#include "common/StackStringStream.h"
#include "common/TrackedOp.h"

#include "messages/MMDSPeerRequest.h"

class LogSegment;
class BatchOp;
class CInode;
class CDir;
class CDentry;
class MDSCacheObject;
class MDSContext;
class Session;
class ScatterLock;
class SimpleLock;
struct sr_t;
struct MDLockCache;
class Message;
class MClientRequest;
class MMDSPeerRequest;
class QuarantineTracker;

// 请求可在隔离跟踪器登记到 MDSRank 前代持其共享引用。
using QtineMgrRef = std::shared_ptr<QuarantineTracker>;

// 一次元数据变更集中管理对象引用、持锁记录和等待应用的投影。
struct MutationImpl : public TrackedOp {
public:
  // -- my pins and auth_pins --
  // 每个缓存对象在同一次变更中分别记录驻留引用和权威归属保护。
  struct ObjectState {
    // 是否已取得一份防止对象被淘汰的请求引用。
    bool pinned = false;
    // 是否已在本地权威对象上登记本变更，冻结需等这份固定释放。
    bool auth_pinned = false;
    // 代为固定对象的远端 MDS 编号，未获确认时为空值。
    mds_rank_t remote_auth_pinned = MDS_RANK_NONE;
  };

  // held locks
  // 同一结构既描述待申请的锁模式，也记录实际取得的模式。
  struct LockOp {
    // 各位可组合，合并时独占模式覆盖其他本地模式。
    enum {
      // 申请或持有共享读访问。
      RDLOCK		= 1,
      // 本地写模式可与远端写模式分别取得和释放。
      WRLOCK		= 2,
      // 目录项变更等需要排他访问时使用。
      XLOCK		= 4,
      // 写锁由指定 MDS 代持，需另存目标编号。
      REMOTE_WRLOCK	= 8,
      // 仅维持分散锁状态，申请后不据此读写受保护的数据。
      STATE_PIN		= 16, // no RW after locked, just pin lock state
    };

    // 仅传锁指针即可构造集合查找键，远端写操作还需给出目标。
    LockOp(SimpleLock *l, unsigned f=0, mds_rank_t t=MDS_RANK_NONE) :
      lock(l), flags(f), wrlock_target(t) {}

    // 检查是否登记读模式，独占位不会隐含设置此位。
    bool is_rdlock() const { return !!(flags & RDLOCK); }
    // 判断是否需要按独占模式处理该锁。
    bool is_xlock() const { return !!(flags & XLOCK); }
    // 检查本地写模式，不把远端确认当作本地写锁。
    bool is_wrlock() const { return !!(flags & WRLOCK); }
    // 归还本地写锁后仍可保留同一记录中的远端写模式。
    void clear_wrlock() const { flags &= ~WRLOCK; }
    // 检查是否还有对端代持的写锁。
    bool is_remote_wrlock() const { return !!(flags & REMOTE_WRLOCK); }
    // 清除远端写模式时一并忘记原目标。
    void clear_remote_wrlock() const {
      flags &= ~REMOTE_WRLOCK;
      // 避免后续释放或重试沿用旧的 MDS 编号。
      wrlock_target = MDS_RANK_NONE;
    }
    // Locker 据此在仅固定状态时使用锁的独占客户端身份。
    bool is_state_pin() const { return !!(flags & STATE_PIN); }
    // 持锁集合只按地址判重，申请顺序另由 LockOpVec 决定。
    bool operator<(const LockOp& r) const {
      return lock < r.lock;
    }

    void print(std::ostream& out) const;

    // 指向缓存对象内的具体锁，也是持锁集合的唯一键。
    SimpleLock* lock;
    // 模式变化不改变排序键，允许在集合内分步撤销各模式。
    mutable unsigned flags;
    // 远端写锁的目标可随模式一同清除。
    mutable mds_rank_t wrlock_target;
  };

  // 收集本轮取锁需求，调用方先排好不同对象之间的顺序。
  struct LockOpVec : public std::vector<LockOp> {
    // 预留一批槽位，减少沿路径追加锁时的重新分配。
    LockOpVec() {
      reserve(32);
    }

    // 登记读需求，默认追加，也可插入指定下标之前。
    void add_rdlock(SimpleLock *lock, int idx=-1) {
      add_lock(LockOp(lock, LockOp::RDLOCK), idx);
    }
    // 仅撤销最后一个匹配的待读项。
    void erase_rdlock(SimpleLock *lock);
    // 将独占需求放到调用方指定的取锁位置。
    void add_xlock(SimpleLock *lock, int idx=-1) {
      add_lock(LockOp(lock, LockOp::XLOCK), idx);
    }
    // 为本地写访问预定申请顺序。
    void add_wrlock(SimpleLock *lock, int idx=-1) {
      add_lock(LockOp(lock, LockOp::WRLOCK), idx);
    }
    // 在队尾登记由指定权威端代持的写锁。
    void add_remote_wrlock(SimpleLock *lock, mds_rank_t rank) {
      // 缺少目标时无法向对端发送写锁请求。
      ceph_assert(rank != MDS_RANK_NONE);
      add_lock(LockOp(lock, LockOp::REMOTE_WRLOCK, rank), -1);
    }
    // 目录导出或分片调整时，借写模式稳定分散锁的状态。
    void lock_scatter_gather(SimpleLock *lock) {
      add_lock(LockOp(lock, LockOp::WRLOCK | LockOp::STATE_PIN), -1);
    }
    // 在每个连续的同对象区间内排序，再折叠相邻的重复锁。
    void sort_and_merge();

  protected:
    // 统一解释插入下标，保持调用方安排的跨对象顺序。
    void add_lock(LockOp op, int idx) {
      // 非负下标是插入位置，原有元素依次后移。
      if (idx >= 0) {
        emplace(cbegin() + idx, op);
      } else {
        // 负值沿用已收集的顺序，在末尾追加。
        emplace_back(op);
      }
    }
  };

  // 按锁指针唯一登记本变更直接持有的锁。
  using lock_set = std::set<LockOp>;
  // 释放部分模式时通过迭代器定位原记录。
  using lock_iterator = lock_set::iterator;

  // keep our default values synced with MDRequestParam's
  // 独立变更和锁缓存可不绑定请求跟踪器，起始时间取当前时刻。
  MutationImpl() : TrackedOp(nullptr, ceph_clock_now()) {}
  // 请求变更继承入口时间、请求号、尝试轮次和可选的主导端编号。
  MutationImpl(OpTracker *tracker, utime_t initiated,
	       const metareqid_t &ri, __u32 att=0, mds_rank_t peer_to=MDS_RANK_NONE)
    : TrackedOp(tracker, initiated),
      reqid(ri), attempt(att),
      peer_to_mds(peer_to) {}
  // 销毁前必须由执行和清理路径主动归还所持资源。
  ~MutationImpl() override {
    // 不能遗留尚未收尾的取锁操作。
    ceph_assert(!locking);
    // 借用的目录锁缓存应已交回 Locker。
    ceph_assert(!lock_cache);
    // 所有普通请求引用都应已归还。
    ceph_assert(num_pins == 0);
    // 本地权威固定必须成对释放。
    ceph_assert(num_auth_pins == 0);
  }

  // 只查当前变更的记录，未登记时返回空指针。
  const ObjectState* find_object_state(MDSCacheObject *obj) const {
    auto it = object_states.find(obj);
    return it != object_states.end() ? &it->second : nullptr;
  }

  // 只要有一个远端已确认固定，就需要考虑跨 MDS 协调。
  bool is_any_remote_auth_pin() const { return num_remote_auth_pins > 0; }

  // 当前请求重试时禁止再次尝试借用目录锁缓存。
  void disable_lock_cache() {
    lock_cache_disabled = true;
  }

  // 记录已取得的锁并返回集合位置，已存在的键不会自动合并模式。
  lock_iterator emplace_lock(SimpleLock *l, unsigned f=0, mds_rank_t t=MDS_RANK_NONE) {
    // 单独记下最近登记的锁，集合的地址顺序无法表示申请先后。
    last_locked = l;
    // 按锁地址插入，目标编号只用于远端写模式。
    return locks.emplace(l, f, t).first;
  }

  // 读模式允许由本请求或已挂接的锁缓存提供。
  bool is_rdlocked(SimpleLock *lock) const;
  // 查询本地写模式时也会检查借用的锁缓存。
  bool is_wrlocked(SimpleLock *lock) const;
  // 独占模式只查请求自身，目录锁缓存不接管独占锁。
  bool is_xlocked(SimpleLock *lock) const {
    auto it = locks.find(lock);
    // 记录存在且带独占位才算命中。
    return it != locks.end() && it->is_xlock();
  }
  // 查询本请求直接登记的远端写模式。
  bool is_remote_wrlocked(SimpleLock *lock) const {
    auto it = locks.find(lock);
    // 仅有本地写模式时仍可能需要向权威端申请。
    return it != locks.end() && it->is_remote_wrlock();
  }
  // 供 Locker 在重入时判断这把锁是否为最近登记的一把。
  bool is_last_locked(SimpleLock *lock) const {
    return lock == last_locked;
  }

  // 没有代其他 MDS 执行时本地是主导方，内部操作也可满足该条件。
  bool is_leader() const { return peer_to_mds == MDS_RANK_NONE; }
  // 对端角色由主导方编号确定，即使暂时没有待处理消息也不变。
  bool is_peer() const { return peer_to_mds != MDS_RANK_NONE; }

  // 从请求发起者提取客户端身份。
  client_t get_client() const {
    // 只有客户端实体的编号可以用作能力持有者。
    if (reqid.name.is_client())
      return client_t(reqid.name.num());
    // 内部 MDS 等其他发起者用负一表示没有对应客户端。
    return -1;
  }

  // 记录本地执行时刻，供未指定操作时间的路径使用。
  void set_mds_stamp(utime_t t) {
    mds_stamp = t;
  }
  // 直接读取本地时间，不受客户端时间影响。
  utime_t get_mds_stamp() const {
    return mds_stamp;
  }
  // 保存客户端指定或主导端传递的操作时间。
  void set_op_stamp(utime_t t) {
    op_stamp = t;
  }
  // 取本次元数据更新应使用的时间。
  utime_t get_op_stamp() const {
    // 非零操作时间优先，使跨节点处理可沿用同一时间。
    if (op_stamp != utime_t())
      return op_stamp;
    // 未提供操作时间时回退到本地记录。
    return get_mds_stamp();
  }

  // pin items in cache
  // 在本变更范围内按对象去重持有普通缓存引用。
  void pin(MDSCacheObject *object);
  // 提前交还一个已持有的请求引用。
  void unpin(MDSCacheObject *object);
  // 为跨节点重命名保住源目录的分片，切换目标会释放旧目录。
  void set_stickydirs(CInode *in);
  // 清理时归还目录分片引用，未设置目标时可直接调用。
  void put_stickydirs();
  // 释放仍登记为持有的全部普通引用。
  void drop_pins();

  // 开始跟踪一把正在申请的锁，默认无远端目标。
  void start_locking(SimpleLock *lock, int target=-1);
  // 按同一锁地址结束跟踪，实际持锁状态另行登记。
  void finish_locking(SimpleLock *lock);

  // auth pins
  // 本地已固定或远端已确认均满足该查询。
  bool is_auth_pinned(MDSCacheObject *object) const;
  // 由本地权威对象为本变更保留一份固定。
  void auth_pin(MDSCacheObject *object);
  // 按持有者身份归还单个本地固定。
  void auth_unpin(MDSCacheObject *object);
  // 批量撤销本地固定，远端确认单独管理。
  void drop_local_auth_pins();
  // 按应答来源登记对端持有的固定。
  void set_remote_auth_pinned(MDSCacheObject* object, mds_rank_t from);
  // 仅清除已确认的远端记录及其计数。
  void _clear_remote_auth_pinned(ObjectState& stat);

  // 将本次修改的 inode 或目录分片登记到待应用集合。
  void add_projected_node(MDSCacheObject* obj) {
    projected_nodes.insert(obj);
  }
  // 调用方自行弹出投影时移除记录，避免 apply 再次弹出。
  void remove_projected_node(MDSCacheObject* obj) {
    projected_nodes.erase(obj);
  }
  // 判断当前变更能否复用已创建的投影。
  bool is_projected(MDSCacheObject *obj) const {
    return projected_nodes.count(obj);
  }
  // 延迟到应用阶段标记分散锁有更新。
  void add_updated_lock(ScatterLock *lock);
  // 保留写时复制的 inode，应用时再关联日志段。
  void add_cow_inode(CInode *in);
  // 登记写时复制目录项及当时的投影版本。
  void add_cow_dentry(CDentry *dn);
  // 将投影写入内存状态并标脏，不负责发送应答。
  void apply();
  // 在放锁之外归还本地权威固定和普通缓存引用。
  void cleanup();

  virtual void print(std::ostream &out) const {
    out << "mutation(" << this << ")";
  }

  virtual void dump(ceph::Formatter *f) const {
    _dump(f);
  }
  using TrackedOp::dump;
  void _dump_op_descriptor(std::ostream& stream) const override;

  // 发起实体与事务号共同标识请求，MDCache 据此查找在途操作。
  metareqid_t reqid;
  // 未设置表示尚无结果，已设置的零表示成功。
  std::optional<int> result;
  // 客户端入口取转发次数，对端入口沿用主导端的轮次。
  __u32 attempt = 0;      // which attempt for this request
  // 保存接收本次变更的日志段，供应用时登记脏对象。
  LogSegmentRef ls = nullptr;  // the log segment i'm committing to

  // flag mutation as peer
  // 作为协作方时保存主导 MDS 的编号。
  mds_rank_t peer_to_mds = MDS_RANK_NONE;  // this is a peer request if >= 0.

  // 以对象地址聚合三类固定状态，条目存在不代表仍持有引用。
  std::unordered_map<MDSCacheObject*, ObjectState> object_states;
  // 持有普通引用的对象数，重复固定同一对象只计一次。
  int num_pins = 0;
  // 本地权威固定的对象数，释放时逐项扣减。
  int num_auth_pins = 0;
  // 已确认远端固定的对象数，同一 MDS 可代持多个对象。
  int num_remote_auth_pins = 0;
  // cache pins (so things don't expire)
  // 当前保留分片的目录，空指针表示无需归还。
  CInode* stickydiri = nullptr;

  // 仅包含直接取得的锁，借来的锁由缓存自己登记。
  lock_set locks;  // full ordering
  // 当前请求借用的目录锁缓存，释放时需减少其引用数。
  MDLockCache* lock_cache = nullptr;
  // 失败回退后禁止同一请求再次走缓存查找路径。
  bool lock_cache_disabled = false;
  // 最近经 emplace_lock 登记的锁，用于重入时识别取锁进度。
  SimpleLock *last_locked = nullptr;
  // Lock we are currently trying to acquire. If we give up for some reason,
  // be sure to eval() this.
  // 正在等待完成的单个申请，与已经取得的锁分开。
  SimpleLock *locking = nullptr;
  // 当前取锁申请的目标 MDS，负一表示未指定。
  mds_rank_t locking_target_mds = -1;

  // if this flag is set, do not attempt to acquire further locks.
  //  (useful for wrlock, which may be a moving auth target)
  // 各阶段分别记录，重入时可跳过已稳定的部分。
  enum {
    // 第一条路径已完成祖先快照锁阶段。
    SNAP_LOCKED		= 1,
    // 第二条路径单独记录祖先快照锁进度。
    SNAP2_LOCKED	= 2,
    // 已完成路径锁定，可按已锁路径继续遍历。
    PATH_LOCKED		= 4,
    // 当前所需锁已齐备，需求改变时须重新检查该位。
    ALL_LOCKED		= 8,
  };
  // 初值为零，放弃整轮持锁后由 Locker 重置。
  int locking_state = 0;

  // 已进入提交阶段，尚不能由此推断日志回调已完成。
  bool committing = false;
  // 请求需要中止，对端准备过的变更据此进入回滚。
  bool aborted = false;
  // 已要求终止，批次挑选接替者时跳过此请求。
  bool killed = false;
  // 已进入最终清理，迟到的重试不得重新执行。
  bool dead = false;

  // for applying projected inode changes
  // 同一对象每次变更只登记一次，供 apply 分类型弹出投影。
  std::set<MDSCacheObject*> projected_nodes;
  // 应用完对象后需标脏的分散锁。
  std::list<ScatterLock*> updated_locks;

  // 等待随本次变更标脏的写时复制 inode。
  std::list<CInode*> dirty_cow_inodes;
  // 目录项与登记时的版本成对保存，防止串用下一次投影。
  std::list<std::pair<CDentry*,version_t> > dirty_cow_dentries;

private:
  // 本地记录的实际时间，精度由 utime_t 表示。
  utime_t mds_stamp; ///< mds-local timestamp (real time)
  // 操作发起方的时间，零值表示沿用本地时间。
  utime_t op_stamp;  ///< op timestamp (client provided)
};

/**
 * MDRequestImpl: state we track for requests we are currently processing.
 * mostly information about locks held, so that we can drop them all
 * the request is finished or forwarded. see request_*().
 */
// 在变更资源之外保存跨越等待、重试、应答和清理的请求上下文。
struct MDRequestImpl : public MutationImpl {
  // TrackedOp stuff
  // 活跃请求表和异步回调通过侵入式引用共同维持请求寿命。
  typedef boost::intrusive_ptr<MDRequestImpl> Ref;

  // break rarely-used fields into a separately allocated structure 
  // to save memory for most ops
  // 跨节点协调、快照和内部查找等较少使用的状态按需分配。
  struct More {
    // 首次访问时以各字段的默认值开始，后续重试复用本实例。
    More() {}

    // 对端返回的只读或暂不可用等错误，零表示未记录错误。
    int peer_error = 0;
    // 参与本请求的对端集合，结束时需通知这些节点。
    std::set<mds_rank_t> peers;           // mds nodes that have peer requests to me (implies client_request)
    // 尚未收到本轮回复的对端，收到确认后逐个移除。
    std::set<mds_rank_t> waiting_on_peer; // peers i'm waiting for peerreq replies from.

    // for rename/link/unlink
    // 已确认准备的见证节点，重入时无需重复请求它们。
    std::set<mds_rank_t> witnessed;       // nodes who have journaled a RenamePrepare
    // 保存目录项预先分配的版本，重命名应用时按对象取回。
    std::map<MDSCacheObject*,version_t> pvmap;

    // 主导方据此判断是否已有对端写日志，影响提前应答资格。
    bool has_journaled_peers = false;
    // 本协作方是否记录过准备更新，决定提交和回滚时的日志处理。
    bool peer_update_journaled = false;
    // 已交给回滚路径，不能按正常提交再次收尾。
    bool peer_rolling_back = false;
    
    // for rename
    // 源目录项权威端补充的副本列表，主导方还需联系这些见证者。
    std::set<mds_rank_t> extra_witnesses; // replica list from srcdn auth (rename)
    // 记录本次重命名的源目录项权威端，初始尚未选定。
    mds_rank_t srcdn_auth_mds = MDS_RANK_NONE;
    // 暂存从源端收到的 inode 导出内容。
    ceph::buffer::list inode_import;
    // 与导入内容对应的版本，零表示尚无导出版本。
    version_t inode_import_v = 0;
    // 正在冻结或暂时无法确定权威端的重命名源 inode。
    CInode* rename_inode = nullptr;
    // 本地已发起冻结，包含等待其他固定释放的阶段。
    bool is_freeze_authpin = false;
    // 本请求负责在归属明确后清除 inode 的权威不明状态。
    bool is_ambiguous_auth = false;
    // 远端已确认冻结，不能按本地冻结直接解除。
    bool is_remote_frozen_authpin = false;
    // 当前协作方负责导出 inode，提交和回滚时需处理导出状态。
    bool is_inode_exporter = false;
    // 已用读锁做过预检查，需要修改时转入更强的锁模式。
    bool rdonly_checks = false;

    // 按客户端记录待导入会话和状态序号，完成时跳过已改变的会话。
    std::map<client_t, std::pair<Session*, uint64_t> > imported_session_map;
    // 先按 inode 再按客户端保存迁入的能力信息。
    std::map<CInode*, std::map<client_t,Capability::Export> > cap_imports;
    
    // for lock/flock
    // 文件锁重试时区分首次申请和已经排队的申请。
    bool flock_was_waiting = false;

    // for snaps
    // 快照表事务号，零值触发准备请求，提交时沿用返回的编号。
    version_t stid = 0;
    // 保存快照表准备阶段返回的编码数据，供后续解出快照编号。
    ceph::buffer::list snapidbl;

    // 源 inode 因链接关系变化而待更新的快照域节点。
    sr_t *srci_srnode = nullptr;
    // 目标原有 inode 在被替换或移除时需要的快照域状态。
    sr_t *desti_srnode = nullptr;

    // called when peer commits or aborts
    // 对端准备完成后留下的回调，request_finish 取走后以成功或中止结果驱动它。
    Context *peer_commit = nullptr;
    // 保存中止时恢复原目录项和 inode 状态所需的编码数据。
    ceph::buffer::list rollback_bl;

    // 同一请求号的后续消息可在此等待，清理时再排队唤醒。
    std::vector<MDSContext*> waiting_for_finish;

    // 按 inode 记录静止操作的子请求号，父请求清理时终止仍在途的子请求。
    std::map<inodeno_t, metareqid_t> quiesce_ops;

    // export & fragment
    // 目录导出跨阶段使用的目标分片。
    CDir* export_dir = nullptr;
    // 目录分片调整的起始目录编号和分片标识。
    dirfrag_t fragment_base;

    // for internal ops doing lookup
    // 无客户端消息时供内部遍历使用的第一条路径。
    filepath filepath1;
    // 内部双路径操作的第二条路径，独立于第一条保存。
    filepath filepath2;
  // 请求独占这块扩展区，未使用时保持为空。
  } *_more = nullptr;

  // ---------------------------------------------------
  // 汇合客户端、对端和内部三类入口交给请求跟踪器的创建参数。
  struct Params {
    // keep these default values synced to MutationImpl's
    // 默认构造时不指定对端或内部操作。
    Params();
    // 参数销毁时释放创建阶段暂存的消息引用。
    ~Params() noexcept;
    // 向跟踪器提供接收起点，内部操作使用创建时间。
    const utime_t& get_recv_stamp() const {
      return initiated;
    }
    // 返回消息限流阶段的时间戳。
    const utime_t& get_throttle_stamp() const {
      return throttled;
    }
    // 返回消息全部读完的时刻。
    const utime_t& get_recv_complete_stamp() const {
      return all_read;
    }
    // 返回消息进入分派阶段的时刻。
    const utime_t& get_dispatch_stamp() const {
      return dispatched;
    }
    // 标识允许持续存在的内部请求，例如路径静止操作。
    bool is_continuous() const {
      return continuous;
    }
    // 在活跃请求表中使用的请求身份。
    metareqid_t reqid;
    // 传入跨 MDS 使用的轮次，本地回调重入不递增它。
    __u32 attempt = 0;
    // 客户端入口保留原消息，供分派和构造应答使用。
    ceph::cref_t<MClientRequest> client_req;
    // 对端入口暂存触发消息，当前待处理消息另由 reset_peer_request 设置。
    ceph::cref_t<Message> triggering_peer_req;
    // 代其他节点处理时填写发起该协作请求的 MDS 编号。
    mds_rank_t peer_to = MDS_RANK_NONE;
    // 消息接收或内部操作创建时刻。
    utime_t initiated;
    // 分别记录限流、读完和分派时刻，内部操作可使用同一创建时间。
    utime_t throttled, all_read, dispatched;
    // 负一表示没有内部操作码，其他值供内部请求分派。
    int internal_op = -1;
    // 长期持锁等内部操作可显式标为持续请求。
    bool continuous = false;
  };
  // 从创建参数复制跨阶段状态，参数对象本身无需随请求保留。
  MDRequestImpl(const Params* params, OpTracker *tracker);
  // 请求引用耗尽时释放扩展区，业务收尾应在此前完成。
  ~MDRequestImpl() override;
  
  // 可写访问在首次调用时创建扩展区。
  More* more();
  // 只读访问要求扩展区已经存在。
  More const* more() const;
  // 终止已被请求或最终清理已经开始时均不可视作存活。
  bool is_live() const { return !(killed || dead); }
  // 不触发分配地检查扩展区是否存在。
  bool has_more() const;
  // 判断是否已有对端确认见证。
  bool has_witnesses();
  // 检查协作方是否留下待执行的提交回调。
  bool peer_did_prepare();
  // 检查协作更新是否正在回滚。
  bool peer_rolling_back();
  // 尝试冻结新增权威固定，返回假时需等 inode 冻结后重试。
  bool freeze_auth_pin(CInode *inode);
  // 按实际阶段撤销冻结，默认保留源 inode 指针。
  void unfreeze_auth_pin(bool clear_inode=false);
  // 登记远端的冻结确认，不在本地执行冻结。
  void set_remote_frozen_auth_pin(CInode *inode);
  // 常规准入失败时只允许本请求重用自己冻结的目标。
  bool can_auth_pin(MDSCacheObject *object);
  // 先撤销本请求的本地冻结，再归还本地权威固定。
  void drop_local_auth_pins();
  // 标记源 inode 暂时没有唯一可用的权威归属。
  void set_ambiguous_auth(CInode *inode);
  // 清除归属不明标记并通知等待者。
  void clear_ambiguous_auth();
  // 借用客户端消息或内部扩展区保存的第一条路径。
  const filepath& get_filepath() const;
  // 取得同一来源的第二条路径。
  const filepath& get_filepath2() const;
  // 仅无客户端消息时可设置内部第一条路径。
  void set_filepath(const filepath& fp);
  // 仅无客户端消息时可设置内部第二条路径。
  void set_filepath2(const filepath& fp);
  // 查询消息是否排入重放队列，内部操作返回假。
  bool is_queued_for_replay() const;
  // 清理时检查是否已有其他阶段安排下一笔重放。
  bool get_queued_next_replay_op() const {
    return queued_next_replay_op;
  }
  // 记录已推进重放队列，防止结束路径重复推进。
  void set_queued_next_replay_op() {
    queued_next_replay_op = true;
  }
  // 按树根和深度比较两条路径，零表示还需由调用方打破平局。
  int compare_paths();

  // 初筛无持锁负担的直接取属性或单级名称查询。
  bool can_batch();
  // 只有负责从对象表中取走批次的请求保留该指针。
  bool is_batch_head() {
    return batch_op_map != nullptr;
  }
  // 移出本掩码对应的批次并撤销批头身份，交给应答或转发路径。
  std::unique_ptr<BatchOp> release_batch_op();

  void print(std::ostream &out) const override;
  void dump_with_mds_lock(ceph::Formatter* f) const {
    return _dump(f, true);
  }

  // 向转发方提供消息引用，同时保留请求自己的引用。
  ceph::cref_t<MClientRequest> release_client_request();
  // 替换当前协作消息，默认参数用于处理完后清空。
  void reset_peer_request(const ceph::cref_t<MMDSPeerRequest>& req=nullptr);

  // 关联的客户端会话，内部请求可能没有会话。
  Session *session = nullptr;
  // 将请求直接挂入会话的在途列表，清理时从该列表摘除。
  elist<MDRequestImpl*>::item item_session_request;  // if not on list, op is aborted.

  // -- i am a client (leader) request
  // 保存客户端原始操作和路径，重试无需重建消息。
  ceph::cref_t<MClientRequest> client_request; // client request (if any)

  // tree and depth info of path1 and path2
  // 下标零和一对应两条路径，记录沿投影父链找到的树根编号。
  inodeno_t dir_root[2] = {0, 0};
  // 从各自起点向根上溯的层数，负一表示尚未计算。
  int dir_depth[2] = {-1, -1};
  // 从第一条路径祖先的布局策略中取得，供创建子项时继承。
  file_layout_t dir_layout;
  // store up to two sets of dn vectors, inode pointers, for request path1 and path2.
  // 分别保留两次遍历经过的目录项，末项可用于构造查找应答。
  std::vector<CDentry*> dn[2];
  // 与两条路径对应的目标 inode，尚未解析时为空。
  CInode *in[2] = {};
  // 移除主链接时为原 inode 准备的 stray 目录项。
  CDentry *straydn = nullptr;
  // 当前遍历的快照编号，默认访问实时视图。
  snapid_t snapid = CEPH_NOSNAP;
  // 比较两个快照的目录差异时记录另一侧编号。
  snapid_t snapid_diff_other = CEPH_NOSNAP;

  // 应答轨迹中的目标 inode，合批查询由批头传给跟随者。
  CInode *tracei = nullptr;
  // 需要返回目录项信息时记录末级目录项，直接取属性可为空。
  CDentry *tracedn = nullptr;

  // 分别记录新分配和从会话预留池取出的 inode 号，零表示未使用该来源。
  inodeno_t alloc_ino = 0, used_prealloc_ino = 0;
  // 此次额外预留、待交给会话的 inode 号区间。
  interval_set<inodeno_t> prealloc_inos;

  // 打开快照文件时用于应答的能力位。
  int snap_caps = 0;
  // 取属性请求希望返回的字段掩码，供编码元数据时使用。
  int getattr_caps = 0;		///< caps requested by getattr
  // 当前操作禁止提前应答，需等待正常完成路径。
  bool no_early_reply = false;
  // 已发过提前应答，最终应答时避免重复发放租约。
  bool did_early_reply = false;
  // 打开操作包含截断变更，不能当作单纯打开处理。
  bool o_trunc = false;		///< request is an O_TRUNC mutation
  // 会话已记录该请求完成，重发时避免再次执行截断等副作用。
  bool has_completed = false;	///< request has already completed

  // 应答附带的编码数据，提前应答已取走时这里可为空。
  ceph::buffer::list reply_extra_bl;

  // inos we did a embedded cap release on, and may need to eval if we haven't since reissued
  // 按 inode 及快照编号保存释放时的能力序号，收尾时检查是否已经重新发放。
  std::map<vinodeno_t, ceph_seq_t> cap_releases;

  // -- i am a peer request
  // 当前尚待处理的协作消息，清空后请求仍可保持协作方身份。
  ceph::cref_t<MMDSPeerRequest> peer_request; // peer request (if one is pending; implies peer == true)

  // -- i am an internal op
  // 由 MDCache 按此操作码选择内部分派函数。
  int internal_op;
  // 内部请求通过完成回调交还结果，无需构造客户端应答。
  Context *internal_op_finish = nullptr;
  // 由具体操作解释和清理的私有上下文，不能统一按同一类型释放。
  void *internal_op_private = nullptr;

  // indicates how may retries of request have been made
  // 重试回调实际触发的次数，与跨节点转发轮次分开。
  int retry = 0;

  // 批头借用目标目录项或 inode 的批次表，整数键为属性掩码。
  std::map<int, std::unique_ptr<BatchOp> > *batch_op_map = nullptr;

  // indicator for vxattr osdmap update
  // 虚拟扩展属性处理已等待过 OSDMap，重入时避免因缺少版本号反复等待。
  bool waited_for_osdmap = false;

  // quarantine fields
  // 当前隔离操作类型，默认无隔离任务。
  unsigned qtine_op = QUARANTINE_NONE;
  // qtine_mgr is a temporary pointer holder until the pointer is registered
  // with the MDSRank. This typically happens when the cli command handler
  // creates an MDR and forwards the request to traverse the path on the auth
  // mds to find the inode number of the subvol. During request handling, the
  // first thing that the handler does is register the qtine_mgr with the
  // MDSRank against the subvol root inode number.
  // 在确定子卷根并注册之前，代持隔离跟踪器。
  QtineMgrRef qtine_mgr;
  // 子卷根 inode 号，确定后可据此查回已注册的跟踪器。
  inodeno_t qtine_root_ino = 0;

protected:
  void _dump(ceph::Formatter *f) const override {
    _dump(f, false);
  }
  void _dump(ceph::Formatter *f, bool has_mds_lock) const;
  void _dump_op_descriptor(std::ostream& stream) const override;
  // 记录下一笔重放是否已排队，供请求清理兜底检查。
  bool queued_next_replay_op = false;
};

// 恢复期间保存尚未确定提交或回滚的协作更新。
struct MDPeerUpdate {
  // 记录原操作类型并接管回滚数据。
  MDPeerUpdate(int oo, ceph::buffer::list &rbl) :
    origop(oo) {
    // 转移缓冲区所有权，使调用方退出后仍能回滚。
    rollback = std::move(rbl);
  }
  // 更新记录销毁时通知等待其处理完毕的路径。
  ~MDPeerUpdate() {
    // 仅在登记了等待者时通知，零表示等待结束。
    if (waiter)
      waiter->complete(0);
  }
  // 用于选择对应回滚逻辑的原始操作类型。
  int origop;
  // 保存准备阶段留下的恢复数据。
  ceph::buffer::list rollback;
  // 可选的完成通知，由析构路径触发一次。
  Context *waiter = nullptr;
  // 重命名移出的旧目录，最后一笔相关更新结束后才考虑裁剪非权威子树。
  std::set<CInode*> olddirs;
  // 已解除链接的 inode，待相关更新结束且仍无父目录项时再移除。
  std::set<CInode*> unlinked;
};

// 每把被缓存的锁通过独立节点反查所属缓存。
struct MDLockCacheItem {
  // 锁发生冲突时由此定位需要失效的缓存。
  MDLockCache *parent = nullptr;
  // 挂入具体锁的缓存列表，摘除前节点地址必须稳定。
  elist<MDLockCacheItem*>::item item_lock;
};

// 将目录及祖先的部分锁和固定绑定到客户端能力，供同类操作复用。
struct MDLockCache : public MutationImpl {
  // 锁侧挂接数组使用的节点类型。
  using LockItem = MDLockCacheItem;

  // 分片准备冻结时通过此节点定位仍持有权威固定的缓存。
  struct DirItem {
    // 指回需要被 Locker 置为失效的缓存。
    MDLockCache *parent = nullptr;
    // 挂入分片的权威固定缓存列表。
    elist<DirItem*>::item item_dir;
  };

  // 以能力所属目录和操作码限定可复用范围。
  MDLockCache(Capability *cap, int op) :
    MutationImpl(), diri(cap->get_inode()), client_cap(cap), opcode(op) {
    // 先登记到能力的缓存列表，使撤权路径可以找到它。
    client_cap->lock_caches.push_back(&item_cap_lock_cache);
  }

  // 返回缓存所服务的目录，供核对分片归属。
  CInode *get_dir_inode() { return diri; }
  // 复制创建操作需要继承的目录布局。
  void set_dir_layout(file_layout_t& layout) {
    dir_layout = layout;
  }
  // 复用缓存时直接借用已保存的布局。
  const file_layout_t& get_dir_layout() const {
    return dir_layout;
  }

  void print(std::ostream& out) const;
  // 为每把接管的锁建立反向索引。
  void attach_locks();
  // 接管并去重分片列表，登记分片到缓存的反向链接。
  void attach_dirfrags(std::vector<CDir*>&& dfv);
  // 最后一个引用释放后摘除锁侧链接，实际放锁另行排队。
  void detach_locks();
  // 首次进入失效流程时先从各分片的列表摘除。
  void detach_dirfrags();
  /* Is the lock cache still attached to a capability and does that capability
   * still have issued the rights (create/unlink) associated with the cap?
   */
  // 能否挂接取决于能力关联和对应权利的引用，撤权过程中仍可能满足。
  bool attachable() const {
    return client_cap && cap_ref;
  }
  // 仅创建和删除目录项定义了对应的目录能力位。
  static int get_cap_bit_for_lock_cache(int opcode);
  // 按本缓存创建时固定的操作码查询所需权利。
  int get_cap_bit() const {
    return get_cap_bit_for_lock_cache(opcode);
  }

  // 缓存覆盖的目录 inode，来自客户端能力。
  CInode *diri;
  // 能力被移除后可为空，此时仍可能有请求持有缓存。
  Capability *client_cap;
  // 同一目录下创建与删除使用不同缓存，操作类型创建后不变。
  const int opcode;
  // 供后续创建请求复用的继承布局。
  file_layout_t dir_layout;

  // 能力侧链表节点，能力移除或缓存最终释放时摘除。
  elist<MDLockCache*>::item item_cap_lock_cache;

  // link myself to locked locks
  // 按持锁集合遍历顺序保存每把锁的反向链接。
  std::unique_ptr<LockItem[]> items_lock;

  // link myself to auth-pinned dirfrags
  // 与去重后的分片向量一一对应，首次失效时释放。
  std::unique_ptr<DirItem[]> items_dir;
  // 摘链后仍保存分片指针，供最终释放时恢复目录下的 inode 冻结。
  std::vector<CDir*> auth_pinned_dirfrags;

  // 初始一份由能力持有，挂接请求各加一份，归零后排队释放资源。
  int ref = 1;
  // 已开始失效流程，防止重复摘除分片节点。
  bool invalidating = false;
  // 能力仍为对应权利持有缓存引用，撤权完成后只归还一次。
  bool cap_ref = true; /* does the cap still have issued&cap_bit ? */
};

// 允许日志回调等只依赖通用变更状态的路径保留对象。
typedef boost::intrusive_ptr<MutationImpl> MutationRef;
// 请求专用强引用，使等待和重新分派期间的上下文保持有效。
typedef boost::intrusive_ptr<MDRequestImpl> MDRequestRef;

#endif
