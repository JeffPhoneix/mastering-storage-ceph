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


#ifndef CEPH_SIMPLELOCK_H
#define CEPH_SIMPLELOCK_H

#include <ostream>
#include <set>
#include <string_view>
#include <vector>

#include <boost/intrusive_ptr.hpp>

#include "MDSCacheObject.h"

// -- lock types --
// see CEPH_LOCK_*

extern "C" {
#include "locks.h"
}

// 普通客户端使用基础能力集合。
#define CAP_ANY     0
// 单独持有能力的客户端可获得状态表允许的额外位。
#define CAP_LONER   1
// 独占锁关联的客户端单独核算可保留的能力。
#define CAP_XLOCKER 2

struct MDLockCache;
struct MDLockCacheItem;
struct MutationImpl;
class MDSContext;
// 用侵入式引用让独占锁在操作阶段保留对应变更对象。
typedef boost::intrusive_ptr<MutationImpl> MutationRef;

// 将所保护的元数据类别绑定到描述允许操作和状态迁移的表。
struct LockType {
  // 构造时一次选择状态机，后续以当前状态为下标查询。
  explicit LockType(int t) : type(t) {
    switch (type) {
    // 目录项和这些普通索引节点字段使用简单锁协议。
    case CEPH_LOCK_DN:
    case CEPH_LOCK_IAUTH:
    case CEPH_LOCK_ILINK:
    case CEPH_LOCK_IXATTR:
    case CEPH_LOCK_ISNAP:
    case CEPH_LOCK_IFLOCK:
    case CEPH_LOCK_IPOLICY:
      sm = &sm_simplelock;
      break;
    // 分片树和递归统计允许分散更新及汇聚。
    case CEPH_LOCK_IDFT:
    case CEPH_LOCK_INEST:
      sm = &sm_scatterlock;
      break;
    // 文件锁有独立状态表，需协调客户端文件读写和缓冲能力。
    case CEPH_LOCK_IFILE:
      sm = &sm_filelock;
      break;
    // 版本及静默控制使用本地锁状态表。
    case CEPH_LOCK_DVERSION:
    case CEPH_LOCK_IVERSION:
    case CEPH_LOCK_IQUIESCE:
      sm = &sm_locallock;
      break;
    // 未识别类型不绑定状态机，不能继续按状态下标查询。
    default:
      sm = 0;
    }
  }

  // 保留原始锁类别，供等待位和能力分组定位。
  int type;
  // 借用共享状态表，锁实例只保存自身的状态下标。
  const sm_t *sm;
};


// 每个实例协调一个缓存对象上的一类元数据，实际取锁和重试由锁管理器驱动。
class SimpleLock {
public:
  // waiting
  // 读锁暂不可得时等待重新尝试。
  static const uint64_t WAIT_RD          = (1<<0);  // to read
  // 写锁等待者在允许写入时重新竞争。
  static const uint64_t WAIT_WR          = (1<<1);  // to write
  // 独占等待与稳定等待共用位，唤醒后必须重查条件。
  static const uint64_t WAIT_XLOCK       = (1<<2);  // to xlock   (** dup)
  // 稳定仅说明状态过渡结束，不保证获得独占锁。
  static const uint64_t WAIT_STABLE      = (1<<2);  // for a stable state
  // 等待远端独占锁结果使用单独事件位。
  static const uint64_t WAIT_REMOTEXLOCK = (1<<3);  // for a remote xlock
  // 每种锁在父对象等待掩码中占四个连续位。
  static const int WAIT_BITS        = 4;
  // 只覆盖本锁的全部事件，映射后不干扰同对象其他锁。
  static const uint64_t WAIT_ALL         = ((1<<WAIT_BITS)-1);

  static std::string_view get_state_name(int n) {
    switch (n) {
    case LOCK_UNDEF: return "UNDEF";
    case LOCK_SYNC: return "sync";
    case LOCK_LOCK: return "lock";

    case LOCK_PREXLOCK: return "prexlock";
    case LOCK_XLOCK: return "xlock";
    case LOCK_XLOCKDONE: return "xlockdone";
    case LOCK_XLOCKSNAP: return "xlocksnap";
    case LOCK_LOCK_XLOCK: return "lock->xlock";

    case LOCK_SYNC_LOCK: return "sync->lock";
    case LOCK_LOCK_SYNC: return "lock->sync";
    case LOCK_REMOTEXLOCK: return "remote_xlock";
    case LOCK_EXCL: return "excl";
    case LOCK_EXCL_SYNC: return "excl->sync";
    case LOCK_EXCL_LOCK: return "excl->lock";
    case LOCK_SYNC_EXCL: return "sync->excl";
    case LOCK_LOCK_EXCL: return "lock->excl";      

    case LOCK_XSYN: return "xsyn";
    case LOCK_XSYN_EXCL: return "xsyn->excl";
    case LOCK_EXCL_XSYN: return "excl->xsyn";
    case LOCK_XSYN_SYNC: return "xsyn->sync";
    case LOCK_XSYN_LOCK: return "xsyn->lock";
    case LOCK_XSYN_MIX: return "xsyn->mix";

    case LOCK_SYNC_MIX: return "sync->mix";
    case LOCK_SYNC_MIX2: return "sync->mix(2)";
    case LOCK_LOCK_TSYN: return "lock->tsyn";
      
    case LOCK_MIX_LOCK: return "mix->lock";
    case LOCK_MIX_LOCK2: return "mix->lock(2)";
    case LOCK_MIX: return "mix";
    case LOCK_MIX_TSYN: return "mix->tsyn";
      
    case LOCK_TSYN_MIX: return "tsyn->mix";
    case LOCK_TSYN_LOCK: return "tsyn->lock";
    case LOCK_TSYN: return "tsyn";

    case LOCK_MIX_SYNC: return "mix->sync";
    case LOCK_MIX_SYNC2: return "mix->sync(2)";
    case LOCK_EXCL_MIX: return "excl->mix";
    case LOCK_MIX_EXCL: return "mix->excl";

    case LOCK_PRE_SCAN: return "*->scan";
    case LOCK_SCAN: return "scan";

    case LOCK_SNAP_SYNC: return "snap->sync";

    default: ceph_abort(); return std::string_view();
    }
  }

  static std::string_view get_lock_type_name(int t) {
    switch (t) {
      case CEPH_LOCK_DN: return "dn";
      case CEPH_LOCK_DVERSION: return "dversion";
      case CEPH_LOCK_IVERSION: return "iversion";
      case CEPH_LOCK_IFILE: return "ifile";
      case CEPH_LOCK_IAUTH: return "iauth";
      case CEPH_LOCK_ILINK: return "ilink";
      case CEPH_LOCK_IDFT: return "idft";
      case CEPH_LOCK_INEST: return "inest";
      case CEPH_LOCK_IXATTR: return "ixattr";
      case CEPH_LOCK_ISNAP: return "isnap";
      case CEPH_LOCK_IFLOCK: return "iflock";
      case CEPH_LOCK_IPOLICY: return "ipolicy";
      case CEPH_LOCK_IQUIESCE: return "iquiesce";
      default: return "unknown";
    }
  }

  static std::string_view get_lock_action_name(int a) {
    switch (a) {
      case LOCK_AC_SYNC: return "sync";
      case LOCK_AC_MIX: return "mix";
      case LOCK_AC_LOCK: return "lock";
      case LOCK_AC_LOCKFLUSHED: return "lockflushed";

      case LOCK_AC_SYNCACK: return "syncack";
      case LOCK_AC_MIXACK: return "mixack";
      case LOCK_AC_LOCKACK: return "lockack";

      case LOCK_AC_REQSCATTER: return "reqscatter";
      case LOCK_AC_REQUNSCATTER: return "requnscatter";
      case LOCK_AC_NUDGE: return "nudge";
      case LOCK_AC_REQRDLOCK: return "reqrdlock";
      default: return "???";
    }
  }

  //for dencoder only
  SimpleLock() :
    type(nullptr),
    parent(nullptr)
  {}

  // 绑定所属缓存对象与共享类型描述，二者均由外部维护。
  SimpleLock(MDSCacheObject *o, const LockType *lt) :
    type(lt),
    parent(o)
  {}
  // 允许派生锁在销毁时检查其额外资源。
  virtual ~SimpleLock() {}

  // 读取单独享有能力的客户端，负值表示未指定。
  client_t get_excl_client() const {
    return have_more() ? more()->excl_client : -1;
  }
  // 索引节点选择独占客户端时将编号同步到相关锁。
  void set_excl_client(client_t c) {
    // 默认为无客户端，清除空记录无需分配扩展块。
    if (c < 0 && !have_more())
      return;  // default is -1
    // 此身份独立于某次变更取得独占锁时记录的客户端。
    more()->excl_client = c;
  }

  // 普通锁不需要分散写回，派生锁可改变这一判断。
  virtual bool is_scatterlock() const {
    return false;
  }
  // 本地锁派生类据此绕过部分分布式状态检查。
  virtual bool is_locallock() const {
    return false;
  }

  // parent
  // 返回受保护的目录项或索引节点，供固定对象和检查权威归属。
  MDSCacheObject *get_parent() { return parent; }
  // 未绑定类型时返回零，正常实例返回协议锁类别。
  int get_type() const { return (type != nullptr) ? type->type : 0; }
  // 借用类型关联的状态表，未绑定时无法查询状态权限。
  const sm_t* get_sm() const { return (type != nullptr) ? type->sm : nullptr; }

  // 获取此字段在完整客户端能力掩码中的位移。
  int get_cap_shift() const;
  // 截取本组能力时使用的低位掩码。
  int get_cap_mask() const;

  // 让父对象按锁类别解码受保护的数据，不改锁状态编号。
  void decode_locked_state(const ceph::buffer::list& bl) {
    parent->decode_lock_state(type->type, bl);
  }
  // 由父对象选取对应字段，编码供副本同步的内容。
  void encode_locked_state(ceph::buffer::list& bl) {
    parent->encode_lock_state(type->type, bl);
  }

  // 沿用缓存对象的宽掩码，容纳多个锁的等待事件。
  using waitmask_t = MDSCacheObject::waitmask_t;
  // 附加顺序标记，让父对象为回调登记排队顺序。
  static constexpr auto WAIT_ORDERED = waitmask_t(MDSCacheObject::WAIT_ORDERED);
  // 取得当前锁在专用等待区域内的起始偏移。
  int get_wait_shift() const;
  // 将本锁的局部事件位转换为父对象的全局等待位。
  MDSCacheObject::waitmask_t getmask(uint64_t mask) const {
    /* See definition of MDSCacheObject::waitmask_t for waiter bits reserved
     * for SimpleLock.
     */
    // 低六十四位留给对象事件，锁等待从第六十四位起排布。
    static constexpr int simplelock_shift = 64;
    // 先转为宽掩码，避免后续左移丢掉高位。
    auto waitmask = waitmask_t(mask);
    // 同一对象上的各类锁按固定槽位隔离。
    int shift = get_wait_shift();
    // 类型偏移必须落在为锁预留的六十四位范围内。
    ceph_assert(shift < 64);
    // 加上锁区域基址后再整体移动事件组合。
    shift += simplelock_shift;
    waitmask <<= shift;
    return waitmask;
  }
  // 从父对象取下匹配回调并以指定结果完成，默认结果为零。
  void finish_waiters(uint64_t mask, int r=0) {
    parent->finish_waiting(getmask(mask), r);
  }
  // 仅将等待者移交给调用方列表，方便重加入等路径延后执行。
  void take_waiting(uint64_t mask, std::vector<MDSContext*>& ls) {
    parent->take_waiting(getmask(mask), ls);
  }
  // 父对象为首个等待者固定自身并按序保存回调，唤醒后仍须重试取锁。
  void add_waiter(uint64_t mask, MDSContext *c) {
    parent->add_waiter(getmask(mask) | WAIT_ORDERED, c);
  }
  // 查询本锁指定事件是否有等待者。
  bool is_waiter_for(uint64_t mask) const {
    return parent->is_waiter_for(getmask(mask));
  }
  // 检查本锁所有等待位，供判断是否需要催促日志等操作。
  bool has_any_waiter() const {
    return is_waiter_for(WAIT_ALL);
  }

  // 标志表示仍有关联缓存项，其中可能已有正在失效的项。
  bool is_cached() const {
    return state_flags & CACHED;
  }
  // 将锁缓存项挂入反向索引。
  void add_cache(MDLockCacheItem& item);
  // 摘除缓存项，最后一项消失时清除缓存标志。
  void remove_cache(MDLockCacheItem& item);
  // 收集尚未进入失效过程的缓存指针。
  std::vector<MDLockCache*> get_active_caches();

  // state
  // 返回本地状态编号，过渡态也有独立编号。
  int get_state() const { return state; }
  // 直接写入状态并返回，不代替调用方完成等待者通知。
  int set_state(int s) { 
    state = s; 
    //assert(!is_stable() || gather_set.size() == 0);  // gather should be empty in stable states.
    return s;
  }
  // 副本重加入时接收权威方状态，并把可重试回调移给上层。
  void set_state_rejoin(int s, std::vector<MDSContext*>& waiters, bool survivor) {
    // 权威对象不能按副本路径覆盖自己的状态。
    ceph_assert(!get_parent()->is_auth());

    // If lock in the replica object was not in SYNC state when auth mds of the object failed.
    // Auth mds of the object may take xlock on the lock and change the object when replaying
    // unsafe requests.
    // 非幸存方或原先未同步的副本要防范回放期间的独占修改。
    if (!survivor || state != LOCK_SYNC)
      mark_need_recover();

    // 先依据旧状态决定恢复标志，再安装收到的新状态。
    state = s;

    // 仅新状态稳定时取出本锁全部等待者，由调用者安排重试。
    if (is_stable())
      take_waiting(SimpleLock::WAIT_ALL, waiters);
  }

  // 状态表没有后继过渡才算稳定，与本地持锁计数无关。
  bool is_stable() const {
    return get_sm()->states[state].next == 0;
  }
  // 过渡中仍有本地持锁者时，等待路径可能需要催促日志。
  bool is_unstable_and_locked() const {
    return (!is_stable() && is_locked());
  }
  // 只统计读、写和独占持有，目录项租约由另一标记表示。
  bool is_locked() const {
    return is_rdlocked() || is_wrlocked() || is_xlocked();
  }
  // 返回状态表要求推进到的目标，零表示无需继续迁移。
  int get_next_state() {
    return get_sm()->states[state].next;
  }

  // 快速判断同步空闲，存在客户端租约时即使无人持锁也不满足。
  bool is_sync_and_unlocked() const {
    return
      get_state() == LOCK_SYNC &&
      !is_rdlocked() &&
      !is_leased() &&
      !is_wrlocked() &&
      !is_xlocked();
  }

  /*
  bool fw_rdlock_to_auth() {
    return get_sm()->states[state].can_rdlock == FW;
  }
  */
  // 状态表要求向权威方请求读锁时，副本不能自行授予。
  bool req_rdlock_from_auth() {
    return get_sm()->states[state].can_rdlock == REQ;
  }

  // gather set
  // 无扩展记录时共用空集合，避免只读查询引发分配。
  static std::set<int32_t> empty_gather_set;

  // int32_t: <0 is client, >=0 is MDS rank
  // 返回当前仍需等待的确认方，集合由锁维护。
  const std::set<int32_t>& get_gather_set() const {
    return have_more() ? more()->gather_set : empty_gather_set;
  }

  // 将父对象当前的副本秩加入本轮待确认集合。
  void init_gather() {
    // 逐个取副本映射的秩键，集合插入会去重但不会清空历史项。
    for (const auto& p : parent->get_replicas()) {
      more()->gather_set.insert(p.first);
    }
  }
  // 还有任一确认未到就不能仅凭本地条件结束汇聚。
  bool is_gathering() const {
    return have_more() && !more()->gather_set.empty();
  }
  // 按编号检查特定确认方是否仍在集合中。
  bool is_gathering(int32_t i) const {
    return have_more() && more()->gather_set.count(i);
  }
  // 放弃整轮确认记录，不在此推进锁状态。
  void clear_gather() {
    if (have_more())
      more()->gather_set.clear();
  }
  // 消去一方的等待项，重复移除不会影响其他成员。
  void remove_gather(int32_t i) {
    if (have_more())
      more()->gather_set.erase(i);
  }

  // 普通锁没有分散更新的待写标记。
  virtual bool is_dirty() const { return false; }
  // 基类默认不报告陈旧状态。
  virtual bool is_stale() const { return false; }
  // 基类无需等待分散写回。
  virtual bool is_flushing() const { return false; }
  // 普通锁不产生分散写回完成信号。
  virtual bool is_flushed() const { return false; }
  // 统一接口允许锁管理器对普通锁执行空清理。
  virtual void clear_flushed() { }

  // can_*
  // 按当前状态判断能否发目录项租约，许可本身不会创建租约。
  bool can_lease(client_t client) const {
    // 任意节点可授予、仅权威方可授予和仅独占客户端可获授分别判断。
    return get_sm()->states[state].can_lease == ANY ||
      (get_sm()->states[state].can_lease == AUTH && parent->is_auth()) ||
      (get_sm()->states[state].can_lease == XCL && client >= 0 && get_xlock_by_client() == client);
  }
  // 路径遍历可据此直接读取目录项，检查成功不会增加读锁计数。
  bool can_read(client_t client) const {
    // 受独占身份限制时必须有有效客户端且与独占记录一致。
    return get_sm()->states[state].can_read == ANY ||
      (get_sm()->states[state].can_read == AUTH && parent->is_auth()) ||
      (get_sm()->states[state].can_read == XCL && client >= 0 && get_xlock_by_client() == client);
  }
  // 读取尚未正式应用的投影版本使用单独的许可列。
  bool can_read_projected(client_t client) const {
    // 只有该列明确允许当前角色时才可读投影内容。
    return get_sm()->states[state].can_read_projected == ANY ||
      (get_sm()->states[state].can_read_projected == AUTH && parent->is_auth()) ||
      (get_sm()->states[state].can_read_projected == XCL && client >= 0 && get_xlock_by_client() == client);
  }
  // 锁管理器据此决定能否登记读引用，未获准时可能推动状态迁移或挂起请求。
  bool can_rdlock(client_t client) const {
    // 匿名读用负编号，不能借用独占客户端的读锁例外。
    return get_sm()->states[state].can_rdlock == ANY ||
      (get_sm()->states[state].can_rdlock == AUTH && parent->is_auth()) ||
      (get_sm()->states[state].can_rdlock == XCL && client >= 0 && get_xlock_by_client() == client);
  }
  // 判断能否取得写锁，独占条件还认可索引节点选定的独占客户端。
  bool can_wrlock(client_t client) const {
    // 任意方许可直接通过，权威许可仍需核对父对象归属。
    return get_sm()->states[state].can_wrlock == ANY ||
      (get_sm()->states[state].can_wrlock == AUTH && parent->is_auth()) ||
      (get_sm()->states[state].can_wrlock == XCL && client >= 0 && (get_xlock_by_client() == client ||
								    get_excl_client() == client));
  }
  // 强制写使用独立许可列，不能由普通写许可直接推出。
  bool can_force_wrlock(client_t client) const {
    // 强制写受独占限制时也接受两种客户端归属。
    return get_sm()->states[state].can_force_wrlock == ANY ||
      (get_sm()->states[state].can_force_wrlock == AUTH && parent->is_auth()) ||
      (get_sm()->states[state].can_force_wrlock == XCL && client >= 0 && (get_xlock_by_client() == client ||
									  get_excl_client() == client));
  }
  // 判断是否能进入独占操作，受限时只认可已有独占操作的客户端。
  bool can_xlock(client_t client) const {
    // 仅权威方许可不适用于普通副本。
    return get_sm()->states[state].can_xlock == ANY ||
      (get_sm()->states[state].can_xlock == AUTH && parent->is_auth()) ||
      (get_sm()->states[state].can_xlock == XCL && client >= 0 && get_xlock_by_client() == client);
  }

  // rdlock
  // 读引用非零意味着至少一个操作尚未归还读锁。
  bool is_rdlocked() const { return num_rdlock > 0; }
  // 锁管理器先核对许可，再取读引用并将本锁登记到请求的持锁集合。
  int get_rdlock() { 
    // 首个读者固定父对象，后续读者共享这份固定引用。
    if (!num_rdlock)
      parent->get(MDSCacheObject::PIN_LOCK);
    return ++num_rdlock; 
  }
  // 归还读引用，调用方根据剩余计数决定是否重新评估过渡。
  int put_rdlock() {
    // 无读者时释放会破坏首取末放的配对。
    ceph_assert(num_rdlock>0);
    --num_rdlock;
    // 最后一名读者退出才允许释放这份对象引用。
    if (num_rdlock == 0)
      parent->put(MDSCacheObject::PIN_LOCK);
    return num_rdlock;
  }
  // 返回当前读者数，不包括客户端租约。
  int get_num_rdlocks() const {
    return num_rdlock;
  }

  // wrlock
  // 登记写引用，当前实现不依据强制参数再次核验许可。
  void get_wrlock(bool force=false) {
    //assert(can_wrlock() || force);
    // 首个写者单独固定父对象，不依赖读锁持有的引用。
    if (more()->num_wrlock == 0)
      parent->get(MDSCacheObject::PIN_LOCK);
    ++more()->num_wrlock;
  }
  // 释放一份写引用，调用方必须保证已有写者。
  void put_wrlock() {
    --more()->num_wrlock;
    // 最后一份写引用消失时归还对象固定引用。
    if (more()->num_wrlock == 0) {
      parent->put(MDSCacheObject::PIN_LOCK);
      // 若仍有独占身份、缓存或待确认方则保留扩展记录。
      try_clear_more();
    }
  }
  // 未分配扩展记录时必然没有写引用。
  bool is_wrlocked() const {
    return have_more() && more()->num_wrlock > 0;
  }
  // 读取写计数，供状态推进和能力限制判断。
  int get_num_wrlocks() const {
    return have_more() ? more()->num_wrlock : 0;
  }

  // xlock
  // 为变更及其客户端登记独占持有关系。
  void get_xlock(MutationRef who, client_t client);
  // 提前应答路径可先断开变更引用，独占计数留到实际释放时递减。
  void set_xlock_done();
  // 归还独占引用，最后一次释放同时清除客户端身份。
  void put_xlock();
  // 按计数判断独占持有，完成标记不会使计数归零。
  bool is_xlocked() const {
    return have_more() && more()->num_xlock > 0;
  }
  // 返回仍需配对释放的独占引用数。
  int get_num_xlocks() const {
    return have_more() ? more()->num_xlock : 0;
  }
  // 获取关联独占操作的客户端编号，无记录时为负一。
  client_t get_xlock_by_client() const {
    return have_more() ? more()->xlock_by_client : -1;
  }
  // 直接比较已保存的编号，调用方需要自行保证传入有效客户端。
  bool is_xlocked_by_client(client_t c) const {
    return have_more() ? more()->xlock_by_client == c : false;
  }
  // 借助强引用取得当前关联的变更对象。
  MutationRef get_xlock_by() const;
  // 检查变更引用是否仍在，独占完成后可能为假。
  bool has_xlock_by() const noexcept {
    return have_more() && more()->xlock_by;
  }
  // 比较变更对象身份，区分同一客户端的不同请求。
  bool is_xlocked_by(const MutationRef &who) const noexcept {
    return have_more() && more()->xlock_by == who;
  }
  
  // lease
  // 表示父目录项上仍有客户端租约，租约明细由目录项维护。
  bool is_leased() const {
    return state_flags & LEASED;
  }
  // 首份租约建立时设置汇总标志，不能按每个客户端重复设置。
  void get_client_lease() {
    ceph_assert(!is_leased());
    state_flags |= LEASED;
  }
  // 最后一份租约撤除时清除此位，状态过渡可重新检查。
  void put_client_lease() {
    ceph_assert(is_leased());
    state_flags &= ~LEASED;
  }

  // 查询取锁前是否还需考虑故障回放。
  bool needs_recover() const {
    return state_flags & NEED_RECOVER;
  }
  // 标记可能受未安全完成的请求回放影响。
  void mark_need_recover() {
    state_flags |= NEED_RECOVER;
  }
  // 恢复条件满足后取消这一额外限制。
  void clear_need_recover() {
    state_flags &= ~NEED_RECOVER;
  }

  // encode/decode
  // 版本二只保存状态和待确认集合，不传递本地引用计数或变更指针。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(state, bl);
    // 没有扩展记录时仍须写入空集合，保持编码布局一致。
    if (have_more())
      encode(more()->gather_set, bl);
    else
      encode(empty_gather_set, bl);
    ENCODE_FINISH(bl);
  }
  
  // 按版本恢复状态及待确认集合，局部持锁关系另行重建。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(2, p);
    decode(state, p);
    // 先解到临时集合，避免为空集合分配扩展记录。
    std::set<__s32> g;
    decode(g, p);
    // 仅非空时交换，收到空集合不会清除对象已有的等待项。
    if (!g.empty())
      more()->gather_set.swap(g);
    DECODE_FINISH(p);
  }
  // 发送状态表给出的副本视图，只编码十六位状态号。
  void encode_state_for_replica(ceph::buffer::list& bl) const {
    __s16 s = get_replica_state();
    using ceph::encode;
    encode(s, bl);
  }
  // 始终消费输入中的状态值，已有对象可保留本地状态。
  void decode_state(ceph::buffer::list::const_iterator& p, bool is_new=true) {
    using ceph::decode;
    __s16 s;
    decode(s, p);
    // 仅新建副本直接采用收到的状态。
    if (is_new)
      state = s;
  }
  // 重加入需要同时处理恢复标志和等待者，不能只赋状态值。
  void decode_state_rejoin(ceph::buffer::list::const_iterator& p, std::vector<MDSContext*>& waiters, bool survivor) {
    __s16 s;
    using ceph::decode;
    decode(s, p);
    // 将幸存标记与回调列表交给副本恢复路径。
    set_state_rejoin(s, waiters, survivor);
  }

  // caps
  // 查询当前状态是否区分独享能力的客户端和普通客户端。
  bool is_loner_mode() const {
    return get_sm()->states[state].loner;
  }
  // 按权威或副本角色取跨状态允许的能力上界。
  int gcaps_allowed_ever() const {
    return parent->is_auth() ? get_sm()->allowed_ever_auth : get_sm()->allowed_ever_replica;
  }
  // 计算一组通用能力位，允许传入目标状态预判哪些已发能力需要收回。
  int gcaps_allowed(int who, int s=-1) const {
    // 缺省使用当前状态，显式传入时按该行读取能力掩码。
    if (s < 0) s = state;
    // 权威方区分客户端角色，副本只使用副本列。
    if (parent->is_auth()) {
      // 存在有效独占客户端且查询该类别时，在基础位上加独占操作权限。
      if (get_xlock_by_client() >= 0 && who == CAP_XLOCKER)
	return get_sm()->states[s].xlocker_caps | get_sm()->states[s].caps; // xlocker always gets more
      // 是否处于独享模式看当前状态，即使查询的是后继状态。
      else if (is_loner_mode() && who == CAP_ANY)
	return get_sm()->states[s].caps;
      else 
	// 其余权威方分支返回基础位与独享附加位的并集。
	return get_sm()->states[s].loner_caps | get_sm()->states[s].caps;  // loner always gets more
    } else 
      // 副本不叠加权威方的独占或独享能力。
      return get_sm()->states[s].replica_caps;
  }
  // 有写引用时返回需谨慎授予的能力集合。
  int gcaps_careful() const {
    // 无写者时不施加这组额外限制。
    if (get_num_wrlocks())
      return get_sm()->careful;
    return 0;
  }

  // 对匹配独占客户端编号的请求给出该锁可用的独占能力掩码。
  int gcaps_xlocker_mask(client_t client) const {
    if (client == get_xlock_by_client())
      // 文件锁取低四位，其他锁取通用共享和独占位。
      return type->type == CEPH_LOCK_IFILE ? 0xf : (CEPH_CAP_GSHARED|CEPH_CAP_GEXCL);
    return 0;
  }

  // simplelock specifics
  // 从状态表映射副本应看到的状态，可能不同于权威方过渡态。
  int get_replica_state() const {
    return get_sm()->states[state].replica_state;
  }
  // 导出后原权威方切换到副本视图。
  void export_twiddle() {
    // 先清除原权威方负责等待的确认集合。
    clear_gather();
    // 按原状态查表后覆盖本地状态。
    state = get_replica_state();
  }

  // 副本退出时只在它恰好消除最后一个待确认项时报告真。
  bool remove_replica(int from) {
    // 已经确认的副本离开不会触发新的汇聚完成提示。
    if (is_gathering(from)) {
      remove_gather(from);
      // 集合为空只提示上层重评，仍需核对持锁、租约、写回和已发能力。
      if (!is_gathering())
	return true;
    }
    return false;
  }
  // 导入时排除迁移两端，判断过渡态是否需要重新评估。
  bool do_import(int from, int to) {
    // 稳定状态没有需要推进的迁移过程。
    if (!is_stable()) {
      // 原权威方和接管方不再作为本轮待确认副本。
      remove_gather(from);
      remove_gather(to);
      // 若没有其他确认方，调用者可继续检查本地过渡条件。
      if (!is_gathering())
	return true;
    }
    // 最终判断仍要求状态未稳定且集合为空。
    if (!is_stable() && !is_gathering())
      return true;
    return false;
  }

  void _print(std::ostream& out) const;

  /**
   * Write bare values (caller must be in an object section)
   * to formatter, or nothing if is_sync_and_unlocked.
   */
  void dump(ceph::Formatter *f) const;
  static std::list<SimpleLock> generate_test_instances();

  virtual void print(std::ostream& out) const {
    out << "(";
    _print(out);
    out << ")";
  }

  // 共享类型描述决定状态表及等待事件分组。
  const LockType *type;

protected:
  // parent (what i lock)
  // 借用所属缓存对象，持锁期间以固定引用约束其回收。
  MDSCacheObject *parent;

  // lock state
  // 初始同步态，编号用于索引本锁的状态表。
  __s16 state = LOCK_SYNC;
  // 独立保存租约、恢复、缓存及派生锁使用的标志。
  __s16 state_flags = 0;

  // 低位由基类占用，分散锁另用高位。
  enum {
    // 目录项仍有租约。
    LEASED		= 1 << 0,
    // 读锁前需检查恢复进度。
    NEED_RECOVER	= 1 << 1,
    // 存在反向链接的锁缓存项。
    CACHED		= 1 << 2,
  };

private:
  // XXX not in mempool
  // 将较少使用的持锁、汇聚和缓存信息放在按需分配的记录中。
  struct unstable_bits_t {
    // 构造时初始化缓存项的侵入式链表。
    unstable_bits_t();
    // 销毁扩展字段时释放其中持有的引用。
    ~unstable_bits_t() noexcept;

    // 所有计数、身份、待确认方与缓存关联均清空才能回收。
    bool empty() {
      return
	gather_set.empty() &&
	num_wrlock == 0 &&
	num_xlock == 0 &&
	xlock_by.get() == NULL &&
	xlock_by_client == -1 &&
	excl_client == -1 &&
	lock_caches.empty();
    }

    // 非负编号表示待确认的秩，负编号保留给客户端。
    std::set<__s32> gather_set;  // auth+rep.  >= 0 is mds, < 0 is client

    // local state
    // 写与独占分别计数，固定父对象的配对规则不同。
    int num_wrlock = 0, num_xlock = 0;
    // 当前独占变更的强引用，完成标记可提前释放它。
    MutationRef xlock_by;
    // 独占操作的客户端编号可在变更引用释放后继续保留。
    client_t xlock_by_client = -1;
    // 索引节点指定的独享客户端，与独占变更持有者分别记录。
    client_t excl_client = -1;

    // 反向列出依赖本锁的缓存项，便于按锁触发失效。
    elist<MDLockCacheItem*> lock_caches;
  };

  // 只探测记录是否存在，不为读取默认值分配内存。
  bool have_more() const { return _unstable ? true : false; }
  // 需要写入扩展状态时惰性创建并返回记录。
  unstable_bits_t *more() const;
  // 复核所有字段后尝试释放扩展存储。
  void try_clear_more();

  // 常用读锁计数直接内嵌，纯读路径无需分配扩展记录。
  int num_rdlock = 0;

  // 扩展记录归本锁独占，存在与否不能代替状态机的稳定性判断。
  mutable std::unique_ptr<unstable_bits_t> _unstable;
};
WRITE_CLASS_ENCODER(SimpleLock)

#endif
