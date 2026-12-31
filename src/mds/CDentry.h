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

#ifndef CEPH_CDENTRY_H
#define CEPH_CDENTRY_H

#include <string>
#include <string_view>

#include "include/counter.h"
#include "include/types.h"
#include "include/buffer_fwd.h"
#include "include/lru.h"
#include "include/elist.h"
#include <boost/intrusive/set.hpp>

#include "MDSCacheObject.h"
#include "SimpleLock.h"
#include "LocalLockC.h"
#include "LogSegmentRef.h"

class filepath;
class BatchOp;
class CInode;
class CDir;
class Locker;
class CDentry;
class LogSegment;
class MDSContext;

class Session;

// 同一份目录项租约同时供目录项查找、会话清理和缓存到期回收使用。
struct ClientLease : public boost::intrusive::set_base_hook<>
{
  MEMPOOL_CLASS_HELPERS();

  // 构造时绑定两端对象，发放租约时才把两个链表节点挂入各自队列。
  ClientLease(CDentry *p, Session *s) :
    parent(p), session(s),
    item_session_lease(this),
    item_lease(this) { }
  // 租约必须能回到所属目录项和会话。
  ClientLease() = delete;
  // 以会话的客户端编号作为目录项内的唯一键。
  client_t get_client() const;

  // 释放或到期时通过此指针从目录项摘除租约。
  CDentry *parent;
  // 会话关闭时沿会话链表撤掉尚未到期的租约。
  Session *session;

  // 新建时从会话取初值，发放和续租再递增，供回收时识别旧确认。
  ceph_seq_t seq = 0;
  // 缓存按绝对到期时间回收，协议另传以毫秒计的有效时长。
  utime_t ttl;
  // 会话按客户端集中管理跨目录项的租约。
  xlist<ClientLease*>::item item_session_lease; // per-session list
  // 缓存按租期池维护到期队列。
  xlist<ClientLease*>::item item_lease;         // global list
};
// 侵入式集合直接从租约取键，查找时只需客户端编号。
struct client_is_key
{
  // 查找键与会话返回的客户端编号类型一致。
  typedef client_t type;
  // 同一客户端在本目录项上重复申请会命中已有节点。
  const type operator() (const ClientLease& l) const {
    return l.get_client();
  }
};

// define an ordering
// 在同类缓存对象间按父目录编号、名称、快照上界依次比较。
bool operator<(const CDentry& l, const CDentry& r);

// dentry
// 目录分片为每个名称及快照区间维护一个可被锁定和淘汰的缓存对象。
class CDentry : public MDSCacheObject, public LRUObject, public Counter<CDentry> {
public:
  MEMPOOL_CLASS_HELPERS();
  // 分片负责安装父指针并同步维护链接和目录项计数。
  friend class CDir;

  // 一份链接描述一个视图中的目标，当前状态和各次投影分别保存。
  struct linkage_t {
    // 主链接必有目标对象，远程链接只在目标已缓存并关联后才有指针。
    CInode *inode = nullptr;
    // 非零编号标识远程链接，即使已有目标指针也保留该编号。
    inodeno_t remote_ino = 0;
    // 保存远程目标的目录项类型码，目标未载入时仍可编码。
    unsigned char remote_d_type = 0;
    
    // 默认构造得到空链接，可作为创建前的占位或删除后的投影。
    linkage_t() {}

    // dentry type is primary || remote || null
    // inode ptr is required for primary, optional for remote, undefined for null
    // 只有未指定远程编号的非空指针才表示主链接。
    bool is_primary() const { return remote_ino == 0 && inode != 0; }
    // 判断远程链接不依赖目标是否驻留本地缓存。
    bool is_remote() const { return remote_ino > 0; }
    // 同时缺少编号和指针才表示这个名称没有目标。
    bool is_null() const { return remote_ino == 0 && inode == 0; }

    // 取当前视图关联的缓存对象，调用方须处理尚未解析的远程目标。
    CInode *get_inode() { return inode; }
    // 只读视图不允许借此修改目标对象。
    const CInode *get_inode() const { return inode; }
    // 远程目标未打开时仍可凭此编号查找或打开它。
    inodeno_t get_remote_ino() const { return remote_ino; }
    // 返回目录项类型码，区别于包含权限位的文件模式。
    unsigned char get_remote_d_type() const { return remote_d_type; }
    std::string get_remote_d_type_string() const;

    // 用编号和类型重设远程目标，旧缓存指针不能沿用。
    void set_remote(inodeno_t ino, unsigned char d_type) {
      remote_ino = ino;
      remote_d_type = d_type;
      // 后续由关联远程目标的路径单独维护反向引用。
      inode = 0;
    }
  };


  // -- state --
  // 新建后尚未清除此标记的空项可由分片在无额外引用时直接移除。
  static const int STATE_NEW =          (1<<0);
  // 分片拆分或合并期间记录哪些目录项参与本轮调整。
  static const int STATE_FRAGMENTING =  (1<<1);
  // 清理进行中，路径遍历遇到该项按名称不存在返回。
  static const int STATE_PURGING =      (1<<2);
  // 远程目标打开失败后可标记坏编号，供读目录时跳过。
  static const int STATE_BADREMOTEINO = (1<<3);
  // 阻止清理条件检查因释放引用而递归进入自身。
  static const int STATE_EVALUATINGSTRAY = (1<<4);
  // 记录清理流程是否已持有专用引用，避免再次入队时重复获取。
  static const int STATE_PURGINGPINNED =  (1<<5);
  // 记录节点当前位于缓存的低优先级淘汰队列。
  static const int STATE_BOTTOMLRU =    (1<<6);
  // stray dentry needs notification of releasing reference
  // 借用基类的引用释放通知，在引用减少后重新评估孤儿项。
  static const int STATE_STRAY =	STATE_NOTIFYREF;
  // 导入时保留本地队列归属，其余状态按接管规则重建。
  static const int MASK_STATE_IMPORT_KEPT = STATE_BOTTOMLRU;

  // -- pins --
  // 主链接的目标被引用时，父目录项也要留在缓存中。
  static const int PIN_INODEPIN =     1;  // linked inode is pinned
  // 分片调整期间固定参与迁移的目录项。
  static const int PIN_FRAGMENTING = -2;  // containing dir is refragmenting
  // 清理工作尚未结束时阻止目录项被淘汰。
  static const int PIN_PURGING =      3;
  // 为巡检父项预留的引用类别。
  static const int PIN_SCRUBPARENT =  4;

  // 导出端转为副本时使用的初始副本标识。
  static const unsigned EXPORT_NONCE = 1;


  // 先建立空项，分片可随后安装主链接。
  CDentry(std::string_view n, __u32 h,
          mempool::mds_co::string alternate_name,
	  snapid_t f, snapid_t l);
  // 直接带入远程目标编号和类型，无须先打开目标。
  CDentry(std::string_view n, __u32 h,
          mempool::mds_co::string alternate_name,
          inodeno_t ino, unsigned char dt,
          snapid_t f, snapid_t l);

  // 析构前必须清空依附于本项的批量请求。
  ~CDentry() override;

  std::string_view pin_name(int p) const override {
    switch (p) {
    case PIN_INODEPIN: return "inodepin";
    case PIN_FRAGMENTING: return "fragmenting";
    case PIN_PURGING: return "purging";
    case PIN_SCRUBPARENT: return "scrubparent";
    default: return generic_pin_name(p);
    }
  }

  // -- wait --
  //static const int WAIT_LOCK_OFFSET = 8;

  // 解冻与权威归属确定由分片唤醒，其余等待留在目录项。
  void add_waiter(uint64_t tag, MDSContext *c) override;

  // 基类在同类对象之间调用此比较，因而可将对端视作目录项。
  bool is_lt(const MDSCacheObject *r) const override {
    return *this < *static_cast<const CDentry*>(r);
  }

  // 分片索引用快照上界区分同名历史项，并复用名称哈希。
  dentry_key_t key() {
    return dentry_key_t(last, name, hash);
  }

  // 返回是否发现快照边界异常，加载阶段还标记已有损坏。
  bool check_corruption(bool load);

  // 只读访问所属分片，构造后挂入前可能为空。
  const CDir *get_dir() const { return dir; }
  // 由分片维护归属，调用方借用指针。
  CDir *get_dir() { return dir; }
  // 名称视图引用目录项自身的存储，对象销毁后不能继续使用。
  std::string_view get_name() const { return std::string_view(name); }
  // 备用名称可为空，更新备用名称后应重新获取视图。
  std::string_view get_alternate_name() const {
    return std::string_view(alternate_name);
  }
  // 已有内存池字符串时直接接管其存储。
  void set_alternate_name(mempool::mds_co::string altn) {
    alternate_name = std::move(altn);
  }
  // 从外部视图复制字节，避免依赖请求缓冲区的寿命。
  void set_alternate_name(std::string_view altn) {
    alternate_name = mempool::mds_co::string(altn);
  }

  // 复用父目录按名称计算的哈希值。
  __u32 get_hash() const { return hash; }

  // linkage
  // 读取已经应用的链接，忽略等待回调的后续变更。
  const linkage_t *get_linkage() const { return &linkage; }
  // 分片更新当前链接时使用可写视图。
  linkage_t *get_linkage() { return &linkage; }

  // 每次变更新增独立节点，后续投影不能覆盖早先回调的目标。
  linkage_t *_project_linkage() {
    projected.push_back(linkage_t());
    // 返回新节点供调用方填写，旧投影仍在队首等待应用。
    return &projected.back();
  }
  // 追加空链接，表示本次变更将移除名称对应的目标。
  void push_projected_linkage();
  // 仅凭远程编号和类型即可排入一次远程链接变更。
  void push_projected_linkage(inodeno_t ino, char d_type) {
    // 新节点的目标指针保持为空，解析目标可稍后进行。
    linkage_t *p = _project_linkage();
    p->remote_ino = ino;
    p->remote_d_type = d_type;
  }
  // 投影主链接时同步推进目标节点的父项视图。
  void push_projected_linkage(CInode *inode); 
  // 按提交顺序应用最早的投影，返回仍然有效的当前链接地址。
  linkage_t *pop_projected_linkage();

  // 队列非空就有尚未应用的链接变更，包括删除投影。
  bool is_projected() const { return !projected.empty(); }

  // 需要叠加前序变更时读取最新投影。
  linkage_t *get_projected_linkage() {
    // 队尾代表所有排队变更依次应用后的结果。
    if (!projected.empty())
      return &projected.back();
    // 无排队变更时两种视图相同。
    return &linkage;
  }

  // 只读调用方同样按队尾优先的规则选取链接。
  const linkage_t *get_projected_linkage() const {
    if (!projected.empty())
      return &projected.back();
    return &linkage;
  }

  // 空链接和未关联缓存对象的远程链接都可能返回空指针。
  CInode *get_projected_inode() {
    return get_projected_linkage()->inode;
  }

  // 按目录项锁状态和请求身份判断是否可以看到在途变更。
  bool use_projected(client_t client, const MutationRef& mut) const {
    // 锁状态可允许特定客户端读取投影，持排他锁的变更本身也可读取。
    return lock.can_read_projected(client) || 
      lock.is_xlocked_by(mut);
  }
  // 发放租约时须按该请求可见的链接判断是否为主链接。
  linkage_t *get_linkage(client_t client, const MutationRef& mut) {
    return use_projected(client, mut) ? get_projected_linkage() : get_linkage();
  }

  // ref counts: pin ourselves in the LRU when we're pinned.
  // 首个引用使目录项暂时不能被缓存淘汰。
  void first_get() override {
    lru_pin();
  }
  // 最后一个引用释放后恢复淘汰资格。
  void last_put() override {
    lru_unpin();
  }
  // 启用孤儿项通知时，每次减引用都可能触发延后检查。
  void _put() override;

  // auth pins
  // 由所属分片判断能否固定权威归属，可选输出拒绝原因。
  bool can_auth_pin(int *err_ret=nullptr) const override;
  // 为持有者登记一次阻止冻结完成的引用。
  void auth_pin(void *by) override;
  // 按持有者配对归还，并让分片重查冻结条件。
  void auth_unpin(void *by) override;
  // 将下层权威引用的有符号增量传给分片。
  void adjust_nested_auth_pins(int diradj, void *by);
  // 查询所属分片是否已经冻结。
  bool is_frozen() const override;
  // 查询所属分片是否处于冻结过程中。
  bool is_freezing() const override;
  // 分片转移目录项时统计随之迁移的权威引用，要求没有投影。
  int get_num_dir_auth_pins() const;
  
  // remote links
  // 将已打开的目标关联到指定的当前或投影远程链接。
  void link_remote(linkage_t *dnl, CInode *in);
  // 解除缓存对象关联，保留远程编号及类型。
  void unlink_remote(linkage_t *dnl);
  
  // copy cons
  // 此处仅声明拷贝构造接口。
  CDentry(const CDentry& m);
  // 禁止用赋值覆盖已经挂入缓存和锁队列的对象。
  CDentry& operator=(const CDentry& right) = delete;

  // misc
  void make_trimmed_path_string(std::string& s, bool projected,
				int path_comp_count=10) const;
  // 沿父链拼出字符串，可按投影视图追踪尚未应用的父项变化。
  void make_path_string(std::string& s, bool projected=false,
		        int path_comp_count=-1) const;
  // 生成结构化路径，负一表示不限层数，正数包含本项在内。
  void make_path(filepath& fp, bool projected=false,
		 int path_comp_count=-1) const;
  void make_trimmed_path(filepath& fp, bool projected=false,
			 int path_comp_count=10) const;

  // -- version --
  // 返回最近一次已应用变更对应的分片版本。
  version_t get_version() const { return version; }
  // 初始化或恢复版本时让当前值和预留值从同一位置开始。
  void set_version(version_t v) { projected_version = version = v; }
  // 后续变更可在前一版本应用前取得更大的预留版本。
  version_t get_projected_version() const { return projected_version; }
  // 单独调整预留版本，不推进已应用版本。
  void set_projected_version(version_t v) { projected_version = v; }
  
  // 查询权威归属时跟随所在分片。
  mds_authority_t authority() const override;

  // 在目录分片上预留严格大于给定下限的版本。
  version_t pre_dirty(version_t min=0);
  // 只登记目录项脏状态及所属日志段，导入时可单独调用。
  void _mark_dirty(LogSegmentRef const& ls);
  // 应用指定预留版本并将所属分片一起标脏。
  void mark_dirty(version_t pv, LogSegmentRef const& ls);
  // 解除目录和日志段的脏项跟踪并释放脏引用。
  void mark_clean();

  // 标记新项，供删除时判断是否需要保留空项。
  void mark_new();
  // 判断新建标志是否仍在，不能据此判断链接是否为空。
  bool is_new() const { return state_test(STATE_NEW); }
  // 分片准备写出目录项时就清除此标志，避免再被直接丢弃。
  void clear_new() { state_clear(STATE_NEW); }

  // 接管权威职责时重新检查淘汰队列归属。
  void mark_auth();
  // 退为副本时按分片和链接类型调整队列。
  void clear_auth();
  
  // 巡检以全局最新快照序号加一为上界，返回真表示已发现损坏。
  bool scrub(snapid_t next_seq);

  // -- exporting
  // note: this assumes the dentry already exists.  
  // i.e., the name is already extracted... so we just need the other state.
  // 迁移方另行传递目录项键和链接，这里封装接管所需的缓存状态。
  void encode_export(ceph::buffer::list& bl) {
    ENCODE_START(1, 1, bl);
    // 快照上界已在键中，补传区间下界即可恢复范围。
    encode(first, bl);
    // 接收方从状态位中提取脏标记。
    encode(state, bl);
    // 同时传递当前和预留版本，保留两者之间的进度差。
    encode(version, bl);
    encode(projected_version, bl);
    // 传递目录项锁状态，本地版本锁不参与此编码。
    encode(lock, bl);
    // 新权威端需要接续管理原有副本。
    encode(get_replicas(), bl);
    // 导出结果确定前固定本项，成功与取消路径各自负责归还。
    get(PIN_TEMPEXPORTING);
    ENCODE_FINISH(bl);
  }
  // 导出成功后将本地权威项转成副本。
  void finish_export() {
    // twiddle
    // 原端不再管理其他副本，清空映射及其引用。
    clear_replica_map();
    // 设置本地作为副本的标识。
    replica_nonce = EXPORT_NONCE;
    // 角色改变后重新检查淘汰队列位置。
    clear_auth();
    // 脏项跟踪已交给接收端，原端只清理仍然挂账的项。
    if (is_dirty())
      mark_clean();
    // 所有角色和引用调整完成后释放导出引用。
    put(PIN_TEMPEXPORTING);
  }
  // 导出取消时保留原权威状态，只撤销临时固定。
  void abort_export() {
    put(PIN_TEMPEXPORTING);
  }
  // 在已定位的目录项上恢复权威端状态，脏项归入接收端的日志段。
  void decode_import(ceph::buffer::list::const_iterator& blp, LogSegmentRef const& ls) {
    DECODE_START(1, blp);
    // 恢复与键中快照上界配对的下界。
    decode(first, blp);
    __u32 nstate;
    // 先将发送端状态读入临时值，避免直接覆盖本地队列标记。
    decode(nstate, blp);
    // 分别恢复已应用版本与在途更新预留的版本。
    decode(version, blp);
    decode(projected_version, blp);
    // 恢复分布式目录项锁和需要继续跟踪的副本集合。
    decode(lock, blp);
    decode(get_replicas(), blp);

    // twiddle
    // 本地链表位置没有随迁移改变，保留对应标志。
    state &= MASK_STATE_IMPORT_KEPT;
    // 以新权威身份重新判断是否需要移动队列。
    mark_auth();
    // 发送端带脏标记时，在本地重建引用和两条脏链。
    if (nstate & STATE_DIRTY)
      _mark_dirty(ls);
    // 有副本时要防止权威项先被淘汰。
    if (is_replicated())
      get(PIN_REPLICATED);
    // 接管后不再沿用本地原先的副本标识。
    replica_nonce = 0;
    DECODE_FINISH(blp);
  }

  // -- locking --
  // 跨节点按类型查锁只接受目录项锁，本地版本锁由 Locker 直接访问。
  SimpleLock* get_lock(int type) override {
    ceph_assert(type == CEPH_LOCK_DN);
    return &lock;
  }
  // 填入对端定位这个名称和快照版本所需的键。
  void set_object_info(MDSCacheObjectInfo &info) override;
  // 编码当前链接的快照下界和可选目标信息。
  void encode_lock_state(int type, ceph::buffer::list& bl) override;
  // 接收锁状态时核对链接形态，不能靠该消息单独建立目标关联。
  void decode_lock_state(int type, const ceph::buffer::list& bl) override;

  // ---------------------------------------------
  // replicas (on clients)

  // 判断是否还有任何客户端持有此名称的租约。
  bool is_any_leases() const {
    return !client_leases.empty();
  }
  // 按客户端查租约，未命中返回空指针且不创建记录。
  const ClientLease *get_client_lease(client_t c) const {
    auto it = client_leases.find(c);
    if (it != client_leases.end())
      return &(*it);
    return nullptr;
  }
  // 返回可供续期或撤销的租约节点，移除后该指针失效。
  ClientLease *get_client_lease(client_t c) {
    auto it = client_leases.find(c);
    if (it != client_leases.end())
      return &(*it);
    return nullptr;
  }
  // 只检查指定客户端在当前目录项上是否有记录。
  bool have_client_lease(client_t c) const {
    return client_leases.count(c);
  }

  // 同一客户端复用原记录，由发放方另行刷新期限和序号。
  ClientLease *add_client_lease(Session *session);
  // 删除指定记录，必要时让 Locker 重新检查锁转换条件。
  void remove_client_lease(ClientLease *r, Locker *locker);  // returns remaining mask (if any), and kicks locker eval_gathers
  // 逐个撤销本项的全部租约，最后一份沿用单项收尾规则。
  void remove_client_leases(Locker *locker);

  std::ostream& print_db_line_prefix(std::ostream& out) const override;
  void print(std::ostream& out) const override;
  void dump(ceph::Formatter *f) const;

  // 将远程目标及备用名称写入带版本的目录记录。
  static void encode_remote(inodeno_t& ino, unsigned char d_type,
                            std::string_view alternate_name,
                            bufferlist &bl);
  // 兼容两种远程记录标记，旧格式没有备用名称字段。
  static void decode_remote(char icode, inodeno_t& ino, unsigned char& d_type,
                            mempool::mds_co::string& alternate_name,
                            ceph::buffer::list::const_iterator& bl);

  // 父目录计算的名称哈希，供分片索引构造键时使用。
  __u32 hash;
  // 快照可见区间两端均包含，末端为 CEPH_NOSNAP 时表示当前版本。
  snapid_t first, last;
  // 首次检查就发现损坏时置位，提交前据此跳过新增损坏检查。
  bool corrupt_first_loaded = false; /* for Postgres corruption detection */

  // 前者挂入日志段脏链，后者挂入所属分片脏链。
  elist<CDentry*>::item item_dirty, item_dir_dirty;
  // 延后评估孤儿项时用此节点去重和摘链。
  elist<CDentry*>::item item_stray;

  // lock
  // 目录项锁的状态机由分布式名称锁类型决定。
  static const LockType lock_type;
  // 本地版本锁使用独立的锁类型。
  static const LockType versionlock_type;

  // 路径遍历读锁与名称变更排他锁在这里协调，租约也参与锁转换。
  SimpleLock lock; // FIXME referenced containers not in mempool
  // 权威端主请求以写锁允许日志更新排队，协作端以排他锁隔离回滚。
  LocalLockC versionlock; // FIXME referenced containers not in mempool

  // 租约节点自己携带集合挂钩，移除节点时需另行销毁对象。
  typedef boost::intrusive::set<
    ClientLease, boost::intrusive::key_of_value<client_is_key>> ClientLeaseMap;
  // 每个客户端在此名称上至多占一个节点。
  ClientLeaseMap client_leases;

  // 同一目录项上按属性掩码合并查询，由批次负责人统一应答。
  std::map<int, std::unique_ptr<BatchOp>> batch_ops;

  // 记录进行中的重新归并请求编号，清零后才可再次发起。
  ceph_tid_t reintegration_reqid = 0;


protected:
  friend class Migrator;
  friend class Locker;
  friend class MDCache;
  friend class StrayManager;
  friend class CInode;
  friend class C_MDC_XlockRequest;

  // 分片安装此反向指针，目录项借它取得权威归属和版本。
  CDir *dir = nullptr;     // containing dirfrag
  // 已应用的名称映射仍可能处于脏状态，等待分片提交。
  linkage_t linkage; /* durable */
  // 队尾供新请求读取最新结果，队首供完成回调依次取走。
  mempool::mds_co::list<linkage_t> projected;

  // 当前映射最近一次被修改时对应的目录分片版本。
  version_t version = 0;  // dir version when last touched.
  // 已预留的版本可领先当前版本，前序回调不能将其回退。
  version_t projected_version = 0;  // what it will be when i unlock/commit.

private:
  // 目录项拥有名称字节，查找键从这里引用名称。
  mempool::mds_co::string name;
  // 备用名称随远程记录和租约传递，不参与本项的排序。
  mempool::mds_co::string alternate_name;
};

std::ostream& operator<<(std::ostream& out, const CDentry& dn);


#endif
