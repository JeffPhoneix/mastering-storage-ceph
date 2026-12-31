#ifndef CEPH_MDSCACHEOBJECT_H
#define CEPH_MDSCACHEOBJECT_H

#include <bitset>
#include <ostream>
#include <string_view>

#include "common/config.h"

#include "include/ceph_assert.h"
#include "include/cephfs/types.h" // for mds_rank_t
#include "include/mempool.h"
#include "include/types.h"

#include "mdstypes.h"
#include "include/elist.h"

#define MDS_REF_SET      // define me for improved debug output, sanity checking
//#define MDS_AUTHPIN_SET  // define me for debugging auth pin leaks
//#define MDS_VERIFY_FRAGSTAT    // do (slow) sanity checking on frags

class MLock;
class SimpleLock;
class MDSCacheObject;
class MDSContext;

namespace ceph {
class Formatter;
}

// print hack
struct mdsco_db_line_prefix {
  explicit mdsco_db_line_prefix(MDSCacheObject *o) : object(o) {}
  MDSCacheObject *object;
};

// 目录分片、目录项和 inode 共用这套引用、副本和等待管理，具体权威归属由子类判断。
class MDSCacheObject {
 public:
  // 权威端按对端 MDS 的 rank 保存副本代号，用于核对后来收到的缓存过期通知。
  typedef mempool::mds_co::compact_map<mds_rank_t,unsigned> replica_map_type;

  /* Mask for waiters. It is 128 bits to accomodate lock waiters. Its layout:
   *
   *  Most-significant                 Least significant
   * [   SimpleLock 64 bits  |   MDSCacheObject 64 bits ]
   *
   * It is organized this way for simplicity not for compactness and because
   * the total bits will be >64 bits.
   */
  // 低半区记录对象事件，高半区由 SimpleLock 按锁类型分配，合并通知时可同时检查多位。
  using waitmask_t = std::bitset<128>;

  // 让有序容器按缓存对象自身的比较规则排列指针。
  struct ptr_lt {
    // 比较交给左侧对象的具体类型，避免用内存地址决定顺序。
    bool operator()(const MDSCacheObject* l, const MDSCacheObject* r) const {
      return l->is_lt(r);
    }
  };

  // -- pins --
  // 权威端只要还登记着远端副本，就为整张副本表保留一份引用。
  const static int PIN_REPLICATED =  1000;
  // 脏对象在清除脏标记前需要留在缓存中。
  const static int PIN_DIRTY      =  1001;
  // 读锁等持锁状态借此保留承载锁的对象，同一对象可有多把锁。
  const static int PIN_LOCK       = -1002;
  // 请求通过 MutationImpl 固定后续阶段还要访问的对象。
  const static int PIN_REQUEST    = -1003;
  // 同一对象的通用等待队列从空变为非空时取得一次引用。
  const static int PIN_WAITER     =  1004;
  // 分散锁还有脏数据需要汇总时，保留其父对象。
  const static int PIN_DIRTYSCATTERED = -1005;
  // 直接权威固定计数从零变为非零时取得的普通引用。
  static const int PIN_AUTHPIN    =  1006;
  // 回调另存对象指针时可单独固定对象，覆盖从出队到回调释放指针的间隔。
  static const int PIN_PTRWAITER  = -1007;
  // 导出编码后仍要访问原对象，直到导出收尾才解除临时固定。
  const static int PIN_TEMPEXPORTING = 1008;  // temp pin between encode_ and finish_export
  // 目录项有客户端租约时保留对象，最后一份租约移除时释放。
  static const int PIN_CLIENTLEASE = 1009;
  // 路径发现期间保留用作查找起点的 inode。
  static const int PIN_DISCOVERBASE = 1010;
  // 巡检队列持有待检查的 inode 或目录分片。
  static const int PIN_SCRUBQUEUE = 1011;     // for scrub of inode and dir

  // -- state --
  // 本地缓存副本承担权威职责，具体 rank 由 authority 给出。
  const static int STATE_AUTH      = (1<<30);
  // 记录本地脏状态，引用的增减仍由标脏和清理路径负责。
  const static int STATE_DIRTY     = (1<<29);
  // 要求每次成功减引用后通知子类，以便检查遗留 inode 是否可回收。
  const static int STATE_NOTIFYREF = (1<<28); // notify dropping ref drop through _put()
  // 副本尚在重新加入权威端的过程中。
  const static int STATE_REJOINING = (1<<27);  // replica has not joined w/ primary copy
  // 重加入时对象内容尚未确定，单凭对象存在无法确认元数据有效。
  const static int STATE_REJOINUNDEF = (1<<26);  // contents undefined.

  // -- wait --
  // 登记时申请有序排队，写入等待记录前会去掉这一位。
  const static uint64_t WAIT_ORDERED	 = (1ull<<61);
  // 权威归属有歧义时暂停，待归属唯一后再选取操作的 MDS。
  const static uint64_t WAIT_SINGLEAUTH  = (1ull<<60);
  // 冻结阻碍权威固定时等待解冻，唤醒后仍要重新检查能否固定。
  const static uint64_t WAIT_UNFREEZE    = (1ull<<59); // pka AUTHPINNABLE

  // 内嵌链表节点把对象挂入巡检队列，生命周期由相应引用维持。
  elist<MDSCacheObject*>::item item_scrub;   // for scrub inode or dir

  // 基类从零状态、零引用和空队列起步，子类按对象来源设置角色。
  MDSCacheObject() {}
  // 允许经基类指针析构子类，基类析构本身不负责唤醒等待者。
  virtual ~MDSCacheObject() {}

  std::string_view generic_pin_name(int p) const;

  // printing
  virtual void print(std::ostream& out) const = 0;
  virtual std::ostream& print_db_line_prefix(std::ostream& out) const {
    return out << "mdscacheobject(" << this << ") "; 
  }

  // 返回完整状态字，包含子类定义的标志。
  unsigned get_state() const { return state; }
  // 返回掩码内实际置位的各位，用作条件时命中任一位即成立。
  unsigned state_test(unsigned mask) const { return (state & mask); }
  // 只撤销指定标志，保留其他并存状态。
  void state_clear(unsigned mask) { state &= ~mask; }
  // 追加标志时保留已有状态，调用方另行维护关联引用。
  void state_set(unsigned mask) { state |= mask; }
  // 用传入的完整状态替换旧值，未传入的标志也会消失。
  void state_reset(unsigned s) { state = s; }

  // 检查本地权威位，迁移时还需另查权威归属是否唯一。
  bool is_auth() const { return state_test(STATE_AUTH); }
  // 只检查对象自身的脏位，不汇总下级对象。
  bool is_dirty() const { return state_test(STATE_DIRTY); }
  // 清洁与本对象的脏位互斥。
  bool is_clean() const { return !is_dirty(); }
  // 检查重加入流程是否仍在进行，内容是否确定另有状态位。
  bool is_rejoining() const { return state_test(STATE_REJOINING); }

  // --------------------------------------------
  // authority
  // 由具体对象返回权威 rank 对，目录项可从所属目录继承归属。
  virtual mds_authority_t authority() const = 0;
  // 默认以第二个权威位置是否仍有值判断歧义，inode 还可补充自身状态。
  virtual bool is_ambiguous_auth() const {
    return authority().second != CDIR_AUTH_UNKNOWN;
  }

  // 启用分类计数时仅非负编号查询单类引用，负编号即使是 PIN_LOCK 也返回总数。
  int get_num_ref(int by = -1) const {
#ifdef MDS_REF_SET
    if (by >= 0) {
      if (ref_map.find(by) == ref_map.end()) {
	return 0;
      } else {
        return ref_map.find(by)->second;
      }
    }
#endif
    // 未按类别查询或未编入分类表时，返回所有固定原因合计的引用数。
    return ref;
  }
  virtual std::string_view pin_name(int by) const = 0;
  //bool is_pinned_by(int by) { return ref_set.count(by); }
  //multiset<int>& get_ref_set() { return ref_set; }

  // 最后一个引用释放后由子类解除关联固定，例如 inode 放开父目录项。
  virtual void last_put() {}
  // 总数或启用检查的分类计数不足时进入断言路径，避免继续扣减。
  virtual void bad_put(int by) {
#ifdef MDS_REF_SET
    ceph_assert(ref_map[by] > 0);
#endif
    ceph_assert(ref > 0);
  }
  // 子类可在减引用后检查剩余引用是否仍阻碍清理。
  virtual void _put() {}
  // 按取得引用时的原因归还一次，计数归零仅触发钩子。
  void put(int by) {
#ifdef MDS_REF_SET
    if (ref == 0 || ref_map[by] == 0) {
#else
    if (ref == 0) {
#endif
      // 释放没有取得的引用属于内部配对错误，交给错误钩子。
      bad_put(by);
    } else {
      // 先更新总数和启用的分类计数，让后续钩子看到释放后的状态。
      ref--;
#ifdef MDS_REF_SET
      ref_map[by]--;
#endif
      // 只有从一降到零才解除首次固定时建立的关联。
      if (ref == 0)
	last_put();
      // 在 last_put 之后复查通知位，仍有引用时也可能需要调用 _put。
      if (state_test(STATE_NOTIFYREF))
	_put();
    }
  }

  // 从无引用转为被固定时，子类可先固定父对象。
  virtual void first_get() {}
  // 该错误钩子会终止进程，下面的 get 路径没有调用它来限制重复固定。
  virtual void bad_get(int by) {
#ifdef MDS_REF_SET
    ceph_assert(by < 0 || ref_map[by] == 0);
#endif
    ceph_abort();
  }
  // 每次固定都增加总引用，启用分类表时还按原因累计次数。
  void get(int by) {
    // 首次固定的钩子执行时总数仍为零。
    if (ref == 0)
      first_get();
    // 后续固定只累加次数，不会重复调用 first_get。
    ref++;
#ifdef MDS_REF_SET
    if (ref_map.find(by) == ref_map.end())
      ref_map[by] = 0;
    ref_map[by]++;
#endif
  }

  void print_pin_set(std::ostream& out) const {
#ifdef MDS_REF_SET
    for(auto const &p : ref_map) {
      out << " " << pin_name(p.first) << "=" << p.second;
    }
#else
    out << " nref=" << ref;
#endif
  }

  // 只返回直接固定在本对象上的权威引用次数，子树累积值由派生类另计。
  int get_num_auth_pins() const { return auth_pins; }
#ifdef MDS_AUTHPIN_SET
  void print_authpin_set(std::ostream& out) const {
    out << " (" << auth_pin_set << ")";
  }
#endif

  void dump_states(ceph::Formatter *f) const;
  void dump(ceph::Formatter *f) const;

  // auth pins
  // 这些原因供 Locker 区分权威固定受阻的位置，不能直接当客户端错误码返回。
  enum {
    // can_auth_pin() error codes
    // 本地不承担权威职责，无法在这里取得权威固定。
    ERR_NOT_AUTH = 1,
    // 所在目录树正在冻结或已冻结，子树导出会阻止新固定。
    ERR_EXPORTING_TREE,
    // 目录分片自身正在冻结或已冻结，分片调整期间需等待解冻。
    ERR_FRAGMENTING_DIR,
    // inode 自身的冻结或权威固定限制阻碍了新的固定。
    ERR_EXPORTING_INODE,
  };
  // 预检本对象及相关祖先是否允许固定，失败时可通过非空指针取得原因。
  virtual bool can_auth_pin(int *err_code=nullptr) const = 0;
  // 以 who 标记持有者，固定权威以阻止相关冻结完成，数据访问仍需相应的锁。
  virtual void auth_pin(void *who) = 0;
  // 按持有者归还一次固定，最后一次释放可能推进正在等待的冻结。
  virtual void auth_unpin(void *who) = 0;
  // 查询适用于本对象的冻结是否已完成。
  virtual bool is_frozen() const = 0;
  // 查询冻结是否已经开始但仍在等待条件满足。
  virtual bool is_freezing() const = 0;
  // 需要避开冻结全过程的调用方同时检查两个阶段。
  virtual bool is_freezing_or_frozen() const {
    return is_frozen() || is_freezing();
  }

  // 权威端有任一远端登记就需要考虑副本同步。
  bool is_replicated() const { return !get_replicas().empty(); }
  // 按对端 rank 判断是否登记，读该端代号前可先检查此条件。
  bool is_replica(mds_rank_t mds) const { return get_replicas().count(mds); }
  // 按不同的远端 rank 计数，同一端的多次更新只算一份。
  int num_replicas() const { return get_replicas().size(); }
  // 权威端为本次发送分配副本代号，接收过期通知时据此识别旧副本。
  unsigned add_replica(mds_rank_t mds) {
    // 再次向同一端发放副本时推进代号，旧通知便不能删除新登记。
    if (get_replicas().count(mds))
      return ++get_replicas()[mds];  // inc nonce
    // 从无副本转为有副本时固定一次对象，新增其他 rank 共用此引用。
    if (get_replicas().empty())
      get(PIN_REPLICATED);
    // 首次登记该 rank 从一开始，同时把代号返回给发送方。
    return get_replicas()[mds] = 1;
  }
  // 已有明确代号时直接登记或覆盖，例如恢复副本关系时沿用对端代号。
  void add_replica(mds_rank_t mds, unsigned nonce) {
    if (get_replicas().empty())
      get(PIN_REPLICATED);
    // 保留传入的代号，避免自行递增后与对端过期通知失配。
    get_replicas()[mds] = nonce;
  }
  // 从权威端的表读取指定副本代号，缺少登记属于调用错误。
  unsigned get_replica_nonce(mds_rank_t mds) {
    ceph_assert(get_replicas().count(mds));
    return get_replicas()[mds];
  }
  // 按 rank 注销副本，处理过期通知的调用方须事先核对代号。
  void remove_replica(mds_rank_t mds) {
    ceph_assert(get_replicas().count(mds));
    // 只移除目标端，其他端仍可独立更新或过期。
    get_replicas().erase(mds);
    // 最后一端退出后才释放副本表共用的引用。
    if (get_replicas().empty()) {
      put(PIN_REPLICATED);
    }
  }
  // 整表作废时仅为原本非空的表归还一次引用。
  void clear_replica_map() {
    if (!get_replicas().empty())
      put(PIN_REPLICATED);
    // 放开固定后丢弃所有远端代号。
    replica_map.clear();
  }
  // 返回可写表，直接修改成员数量时需自行维护副本引用。
  replica_map_type& get_replicas() { return replica_map; }
  // 只读访问权威端的登记表，避免复制所有 rank 和代号。
  const replica_map_type& get_replicas() const { return replica_map; }
  // 将副本所在 rank 并入已有集合，保留调用方先前收集的目标。
  void list_replicas(std::set<mds_rank_t>& ls) const {
    // 每个对端只取键，发送目标集合无需携带副本代号。
    for (const auto &p : get_replicas()) {
      ls.insert(p.first);
    }
  }

  // 副本端读取自身的代号，向权威端报告缓存过期时原样带回。
  unsigned get_replica_nonce() const { return replica_nonce; }
  // 副本端记下权威端给本次副本分配的代号。
  void set_replica_nonce(unsigned n) { replica_nonce = n; }

  /* A uint64_t mask is accepted to accomodate existing code that expects the
   * mask to actually be a 64 bit integer.
   */
  // 整数掩码只覆盖低半区，查询锁事件须使用完整位集。
  bool is_waiter_for(uint64_t mask) {
    return is_waiter_for(waitmask_t(mask));
  }
  // 按事件交集查询当前队列，不消耗回调。
  bool is_waiter_for(waitmask_t mask);

  // 这里按顺序号键精确计数，传入 WAIT_UNFREEZE 也不会逐项匹配解冻事件位。
  inline size_t count_waiters(uint64_t mask) const { return waiting.count(mask); }

  // 整数入口允许派生类把等待转交实际控制条件的对象，例如目录项把解冻等待交给目录。
  virtual void add_waiter(uint64_t mask, MDSContext *c) {
    add_waiter(waitmask_t(mask), c);
  }
  // 完整位集入口直接登记在当前对象，SimpleLock 通过此处保存锁事件和重试回调。
  void add_waiter(waitmask_t mask, MDSContext *c) {
    // 首项入队时固定对象，之后即使还有其他事件等待也无需逐项加引用。
    if (waiting.empty())
      get(PIN_WAITER);

    // 顺序号只决定同一对象内的取出次序，不参与事件匹配。
    waiter_seq_t seq = 0;
    // 锁等待携带排序标志，按登记先后排在普通等待之后。
    if ((mask & waitmask_t(WAIT_ORDERED)).any()) {
      // 跨对象共用递增计数器，登记路径本身没有为取号单独加锁。
      seq = ++last_wait_seq;
      // 剥离控制位，避免排序要求被当成可唤醒回调的事件。
      mask &= ~waitmask_t(WAIT_ORDERED);
    } else {
      /* always at the front */
      // 普通等待共用零键，排在已经登记的正序号之前。
      seq = 0;
    }
    // 同一顺序号可保留多条记录，回调留在队列中直到匹配项被取走。
    waiting.insert(std::pair<waiter_seq_t, waiter>(seq, waiter{mask, c}));
  }
  // 整数入口允许子类一并收集专用队列中的回调。
  virtual void take_waiting(uint64_t mask, std::vector<MDSContext*>& ls) {
    take_waiting(waitmask_t(mask), ls);
  }
  // 完整位集入口只摘取当前通用队列的匹配项，调用方负责完成追加的回调。
  void take_waiting(waitmask_t mask, std::vector<MDSContext*>& ls);
  // 低半区事件默认以零通知，显式给出的结果会传给同批回调。
  void finish_waiting(uint64_t mask, int result = 0) {
    finish_waiting(waitmask_t(mask), result);
  }
  // 先摘取再同步完成，回调重入时可为尚未满足的条件重新登记。
  void finish_waiting(waitmask_t mask, int result = 0);

  // ---------------------------------------------
  // locking
  // noop unless overloaded.
  // 按锁类型定位对象内的锁，未实现这些锁接口的对象走到基类实现会中止进程。
  virtual SimpleLock* get_lock(int type) { ceph_abort(); return 0; }
  // 由具体对象填入可供对端定位锁所属对象的标识。
  virtual void set_object_info(MDSCacheObjectInfo &info) { ceph_abort(); }
  // 把指定锁保护的元数据编码到缓冲区，供锁状态同步使用。
  virtual void encode_lock_state(int type, ceph::buffer::list& bl) { ceph_abort(); }
  // 按同一锁类型解释对端发来的受保护数据并更新本地对象。
  virtual void decode_lock_state(int type, const ceph::buffer::list& bl) { ceph_abort(); }
  // 此虚接口没有默认完成逻辑，SimpleLock 实际通过位集调用 finish_waiting。
  virtual void finish_lock_waiters(int type, uint64_t mask, int r=0) { ceph_abort(); }
  // 基类不接受按类型直接登记，SimpleLock 先把锁事件移到高半区再调用 add_waiter。
  virtual void add_lock_waiter(int type, uint64_t mask, MDSContext *c) { ceph_abort(); }
  // 直接调用基类实现会中止，实际锁等待查询使用移位后的 is_waiter_for。
  virtual bool is_lock_waiting(int type, uint64_t mask) { ceph_abort(); return false; }

  // 由目录 inode 按锁类型从对应的分散更新脏链表摘除节点。
  virtual void clear_dirty_scattered(int type) { ceph_abort(); }

  // ---------------------------------------------
  // ordering
  // 调用方须提供子类可比较的对象，例如 inode 按编号和快照区间末端排序。
  virtual bool is_lt(const MDSCacheObject *r) const = 0;

  // state
 protected:
  // 通用标志与派生类标志共用这个状态字，初值未声明本地为权威。
  __u32 state = 0;     // state bits

  // pins
  // 普通引用总数按固定次数累计，启用分类记录时 ref_map 另按原因记账。
  __s32      ref = 0;       // reference count
#ifdef MDS_REF_SET
  mempool::mds_co::flat_map<int,int> ref_map;
#endif

  // 直接权威固定次数单独累计，多个持有者共用一份 PIN_AUTHPIN 引用。
  int auth_pins = 0;
#ifdef MDS_AUTHPIN_SET
  mempool::mds_co::multiset<void*> auth_pin_set;
#endif

  // replication (across mds cluster)
  // 副本端保存最近接收的本地代号，初始值为零。
  unsigned replica_nonce = 0; // [replica] defined on replica
    // 权威端为每个远端独立保存代号，空表无需持有副本引用。
    replica_map_type replica_map;   // [auth] mds -> nonce

  // ---------------------------------------------
  // waiting
 private:
  // 队列键是排序序号，普通等待使用零，有序等待使用递增值。
  using waiter_seq_t = uint64_t;
  // 每条登记把可触发它的事件集合与一次完成回调绑定。
  struct waiter {
    // 登记后只保留事件位，其中任一位匹配就能取出整条记录。
    waitmask_t mask;
    // 出队时把回调指针交给接收者，删除记录本身不会执行回调。
    MDSContext* c;
  };
  // 同键允许多个等待者，遍历顺序决定同批回调追加到结果向量的顺序。
  mempool::mds_co::compact_multimap<waiter_seq_t, struct waiter> waiting;
  // 各对象共享最近分配的有序等待编号，队列清空时不重置。
  static waiter_seq_t last_wait_seq;
};

inline std::ostream& operator<<(std::ostream& out, const mdsco_db_line_prefix& o) {
  o.object->print_db_line_prefix(out);
  return out;
}
#endif
