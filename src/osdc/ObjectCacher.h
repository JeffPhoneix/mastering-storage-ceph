// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OBJECTCACHER_H
#define CEPH_OBJECTCACHER_H

#include "include/types.h"
#include "include/lru.h"
#include "include/Context.h"
#include "include/object.h"
#include "include/xlist.h"
#include "include/common_fwd.h"

#include "common/Cond.h"
#include "common/Finisher.h"
#include "common/snap_types.h" // for class SnapContext
#include "common/Thread.h"
#include "common/zipkin_trace.h"

#include "Striper.h"

#include <unordered_map>

class WritebackHandler;

enum {
  l_objectcacher_first = 25000,

  l_objectcacher_cache_ops_hit, // ops we satisfy completely from cache
  l_objectcacher_cache_ops_miss, // ops we don't satisfy completely from cache

  l_objectcacher_cache_bytes_hit, // bytes read directly from cache

  l_objectcacher_cache_bytes_miss, // bytes we couldn't read directly

				   // from cache

  l_objectcacher_data_read, // total bytes read out
  l_objectcacher_data_written, // bytes written to cache
  l_objectcacher_data_flushed, // bytes flushed to WritebackHandler
  l_objectcacher_overwritten_in_flush, // bytes overwritten while
				       // flushing is in progress

  l_objectcacher_write_ops_blocked, // total write ops we delayed due
				    // to dirty limits
  l_objectcacher_write_bytes_blocked, // total number of write bytes
				      // we delayed due to dirty
				      // limits
  l_objectcacher_write_time_blocked, // total time in seconds spent
				     // blocking a write due to dirty
				     // limits

  l_objectcacher_last,
};

// 按池、对象和快照缓存字节区间，CephFS 的能力检查由调用它的 Client 完成。
class ObjectCacher {
  PerfCounters *perfcounter;
 public:
  // 借用客户端上下文读取回写配置。
  CephContext *cct;
  // 同一对象的不同快照分别维护区间。
  class Object;
  // CephFS 用一个集合归集同一 inode 的缓存对象。
  struct ObjectSet;
  // 每次实际下发的读都有独立的回填上下文。
  class C_ReadFinish;

  //pair is <offset, len>
  // 零区间记录对象内的字节偏移和长度。
  using ObjHole = std::pair<uint64_t, uint64_t>;

  // 集合的脏及在写字节归零时通知上层释放相应引用。
  typedef void (*flush_set_callback_t) (void *p, ObjectSet *oset);

  // read scatter/gather
  // 一笔读可跨多个对象，重试沿用原来的条带映射。
  struct OSDRead {
    // 每项同时描述对象范围和结果缓冲区中的片段。
    std::vector<ObjectExtent> extents;
    // 用读取的快照号区分同名对象的版本。
    snapid_t snap;
    // 借用调用方输出，空指针表示只填缓存或计算长度。
    ceph::buffer::list *bl;
    // 缓存按提示调整淘汰顺序，缺块时再交给读后端自行解释。
    int fadvise_flags;
    // 先保存跨重试不变的参数，条带由调用方补齐。
    OSDRead(snapid_t s, ceph::buffer::list *b, int f)
      : snap(s), bl(b), fadvise_flags(f) {}
  };

  // 分配读描述符，交给 readx 后由读路径管理。
  OSDRead *prepare_read(snapid_t snap, ceph::buffer::list *b, int f) const {
    return new OSDRead(snap, b, f);
  }

  // write scatter/gather
  // 将同一笔写的输入片段和回写所需的版本信息放在一起。
  struct OSDWrite {
    // 同一对象的连续范围可对应多个不连续的输入片段。
    std::vector<ObjectExtent> extents;
    // 写入当前版本时须保留当时的快照上下文。
    SnapContext snapc;
    // 按值保存输入列表，供各对象按片段取数。
    ceph::buffer::list bl;
    // 记录调用方给出的修改时间，实际脏块时间由 writex 采样。
    ceph::real_time mtime;
    // 除淘汰提示外，FUA 还会要求等待范围提交。
    int fadvise_flags;
    // 零表示这笔写没有关联的日志事务。
    ceph_tid_t journal_tid;
    // 构造时保存写入参数，尚未修改任何缓存块。
    OSDWrite(const SnapContext& sc, const ceph::buffer::list& b, ceph::real_time mt,
	     int f, ceph_tid_t _journal_tid)
      : snapc(sc), bl(b), mtime(mt), fadvise_flags(f),
	journal_tid(_journal_tid) {}
  };

  // 调用方填好对象范围后交给 writex 释放。
  OSDWrite *prepare_write(const SnapContext& sc,
			  const ceph::buffer::list &b,
			  ceph::real_time mt,
			  int f,
			  ceph_tid_t journal_tid) const {
    return new OSDWrite(sc, b, mt, f, journal_tid);
  }



  // ******* BufferHead *********
  // 每块覆盖对象内一个左闭右开的连续区间，状态决定能否读出或淘汰。
  class BufferHead : public LRUObject {
  public:
    // states
    // 只占住映射空隙，尚未发起读取。
    static const int STATE_MISSING = 0;
    // 已有可读数据且无需回写。
    static const int STATE_CLEAN = 1;
    // 已知全零，按需生成字节即可。
    static const int STATE_ZERO = 2;   // NOTE: these are *clean* zeros
    // 本地数据可读，尚需下发写入。
    static const int STATE_DIRTY = 3;
    // 正在读入，后来的读可挂到同一块上。
    static const int STATE_RX = 4;
    // 写已下发，等待相应事务的提交回调。
    static const int STATE_TX = 5;
    // 保留读失败结果供原请求重试时取回。
    static const int STATE_ERROR = 6; // a read error occurred

  private:
    // my fields
    // 已入表的块通过 bh_set_state 同步更新索引和统计。
    int state;
    // 引用从零变为非零时禁止 LRU 自动淘汰该块。
    int ref;
    // 起点作为对象区间表的键，长度按字节计。
    struct {
      loff_t start, length;   // bh extent in object
    } ex;
    // 整块用完后可优先淘汰。
    bool dontneed; //indicate bh don't need by anyone
    // 本次访问不要求保留，新写入的缺块会记住此提示。
    bool nocache; //indicate bh don't need by this caller

  public:
    // 所属对象提供定位信息和集合级记账入口。
    Object *ob;
    // 实际数据可为空，例如只记录逻辑长度的零块。
    ceph::buffer::list  bl;
    // 用最近一次下发的写事务号筛掉过期提交。
    ceph_tid_t last_write_tid;  // version of bh (if non-zero)
    // 回填前比对读序号，防止旧数据覆盖重新发起的读。
    ceph_tid_t last_read_tid;   // tid of last read op (if any)
    // 后台按此时间筛选达到回写年龄的脏块。
    ceph::real_time last_write;
    // 脏块延迟下发时仍使用写入时的快照信息。
    SnapContext snapc;
    // 覆盖或丢弃前须处理旧日志事务对该段的依赖。
    ceph_tid_t journal_tid;
    // 读失败时存负错误码，离开错误态时清零。
    int error; // holds return value for failed reads

    // 按等待位置的对象内偏移分组，分裂时据此迁移回调。
    std::map<loff_t, std::list<Context*> > waitfor_read;

    // cons
    // 新块从空范围开始，由映射路径填好边界再入表。
    explicit BufferHead(Object *o) :
      state(STATE_MISSING),
      ref(0),
      dontneed(false),
      nocache(false),
      ob(o),
      last_write_tid(0),
      last_read_tid(0),
      journal_tid(0),
      error(0) {
      ex.start = ex.length = 0;
    }

    // extent
    // 返回对象内第一个字节的位置。
    loff_t start() const { return ex.start; }
    // 入表前确定起点，直接修改已入表的键会破坏查找。
    void set_start(loff_t s) { ex.start = s; }
    // 逻辑字节数也用于没有实体数据的占位块。
    loff_t length() const { return ex.length; }
    // 已记账的块改长度前后需先扣旧值再加新值。
    void set_length(loff_t l) { ex.length = l; }
    // 右界是紧邻块的合法起点。
    loff_t end() const { return ex.start + ex.length; }
    // 非空区间最后一个字节比右界小一。
    loff_t last() const { return end() - 1; }

    // states
    // 仅切换本块状态及固定引用，外层负责迁移 LRU。
    void set_state(int s) {
      // 先取得新在途引用，避免两种在途状态切换时短暂恢复淘汰资格。
      if (s == STATE_RX || s == STATE_TX) get();
      // 退出旧的在途状态时对称归还引用。
      if (state == STATE_RX || state == STATE_TX) put();
      state = s;
    }
    // 返回当前记账所依据的状态。
    int get_state() const { return state; }

    // 取回此前保存的读错误码。
    inline int get_error() const {
      return error;
    }
    // 记录失败原因，状态转换另行进行。
    inline void set_error(int _error) {
      error = _error;
    }

    // 查询覆盖前需通知的日志事务。
    inline ceph_tid_t get_journal_tid() const {
      return journal_tid;
    }
    // 直接写入编号，不会代替 replace_journal_tid 通知后端。
    inline void set_journal_tid(ceph_tid_t _journal_tid) {
      journal_tid = _journal_tid;
    }

    // 判断当前范围是否还没有数据来源。
    bool is_missing() const { return state == STATE_MISSING; }
    // 只有待写块才需新发回写。
    bool is_dirty() const { return state == STATE_DIRTY; }
    // 干净数据可直接读出并允许回收。
    bool is_clean() const { return state == STATE_CLEAN; }
    // 零块读出时无需从数据列表截取。
    bool is_zero() const { return state == STATE_ZERO; }
    // 提交回调只认仍在写出的块。
    bool is_tx() const { return state == STATE_TX; }
    // 在读块可供其他请求等待。
    bool is_rx() const { return state == STATE_RX; }
    // 外部新读可重新获取错误块。
    bool is_error() const { return state == STATE_ERROR; }

    // reference counting
    // 首次引用时固定块，防止在途数据被容量回收。
    int get() {
      ceph_assert(ref >= 0);
      if (ref == 0) lru_pin();
      return ++ref;
    }
    // 最后一次归还只恢复淘汰资格，删除由缓存负责。
    int put() {
      ceph_assert(ref > 0);
      if (ref == 1) lru_unpin();
      --ref;
      return ref;
    }

    // 记录整块可降到淘汰队尾的提示。
    void set_dontneed(bool v) {
      dontneed = v;
    }
    // 状态迁移时按此标记选择插入位置。
    bool get_dontneed() const {
      return dontneed;
    }

    // 保存本次访问的缓存偏好。
    void set_nocache(bool v) {
      nocache = v;
    }
    // 读命中或提交后据此降低干净块优先级。
    bool get_nocache() const {
      return nocache;
    }

    // 合并后只能保留一个日志编号，因此要求两边一致。
    inline bool can_merge_journal(BufferHead *bh) const {
      return (get_journal_tid() == bh->get_journal_tid());
    }

    // 让同一集合、同一对象的脏块和在写块集中排列。
    struct ptr_lt {
      // 顺序由归属及对象偏移决定，与写入先后无关。
      bool operator()(const BufferHead* l, const BufferHead* r) const {
	const Object *lob = l->ob;
	const Object *rob = r->ob;
	const ObjectSet *loset = lob->oset;
	const ObjectSet *roset = rob->oset;
	// 集合指针划定 flush_set 双向扫描的边界。
	if (loset != roset)
	  return loset < roset;
	// 跨对象时必须结束当前分散写批次。
	if (lob != rob)
	  return lob < rob;
	// 对象内部按起始字节递增排列。
	if (l->start() != r->start())
	  return l->start() < r->start();
	// 同位置用地址区分临时查找键和真实块。
	return l < r;
      }
    };
  };

  // ******* Object *********
  // 管理一个对象版本的缓存区间、在途读和提交等待者。
  class Object : public LRUObject {
  private:
    // ObjectCacher::Object fields
    // 非空区间表和每笔在途写分别持有引用。
    int ref;
    // 通过所属缓存更新全局队列和字节数。
    ObjectCacher *oc;
    // 对象名与快照号共同构成池内查找键。
    sobject_t oid;
    friend struct ObjectSet;

  public:
    // 条带映射给出的对象序号，读后端可据此定位。
    uint64_t object_no;
    // 回指所属集合以汇总尚未完成的写。
    ObjectSet *oset;
    // 嵌入节点使对象能直接从集合摘除。
    xlist<Object*>::item set_item;
    // 下发时携带池和命名空间等定位信息。
    object_locator_t oloc;
    // 对象内截断字节位置与文件截断序号一同传给后端。
    uint64_t truncate_size, truncate_seq;

    // 为真时映射中的空白可解释为零。
    bool complete;
    // 为假表示已有对象不存在的缓存结论，初始真值不保证后端存在。
    bool exists;

    // 以起始字节为键保存互不重叠的块。
    std::map<loff_t, BufferHead*>     data;

    // 最近下发的事务号是刷新等待的目标。
    ceph_tid_t last_write_tid;  // version of bh (if non-zero)
    // 已处理的最新提交回调编号，失败回调也会推进它。
    ceph_tid_t last_commit_tid; // last update committed.

    // 本对象处于 DIRTY 或 TX 的逻辑字节总数。
    int dirty_or_tx;

    // 每个提交编号可同时唤醒刷新、丢弃或重试读。
    std::map< ceph_tid_t, std::list<Context*> > waitfor_commit;
    // 跟踪尚未结束的后端读，便于撤销对缺失结果的信任。
    xlist<C_ReadFinish*> reads;

    // 链表节点和等待队列绑定对象地址，禁止复制。
    Object(const Object&) = delete;
    // 覆写对象同样会破坏已有索引。
    Object& operator=(const Object&) = delete;

    // 新建时未掌握完整内容，也没有可等待的写事务。
    Object(ObjectCacher *_oc, sobject_t o, uint64_t ono, ObjectSet *os,
	   object_locator_t& l, uint64_t ts, uint64_t tq) :
      ref(0),
      oc(_oc),
      oid(o), object_no(ono), oset(os), set_item(this), oloc(l),
      truncate_size(ts), truncate_seq(tq),
      complete(false), exists(true),
      last_write_tid(0), last_commit_tid(0),
      dirty_or_tx(0) {
      // add to set
      // 构造即加入集合，便于按文件遍历。
      os->objects.push_back(&set_item);
    }
    // 销毁前必须已释放所有块和写引用。
    ~Object() {
      // 解开尚未回来的读节点，回调仍可凭池和对象键查表。
      reads.clear();
      ceph_assert(ref == 0);
      ceph_assert(data.empty());
      ceph_assert(dirty_or_tx == 0);
      // 解除与上层集合的链接。
      set_item.remove_myself();
    }

    // 返回可用于缓存查找的版本化键。
    sobject_t get_soid() const { return oid; }
    // 后端接口单独接收不含快照的对象名。
    object_t get_oid() { return oid.oid; }
    // 读取时把快照号另传给后端。
    snapid_t get_snap() { return oid.snap; }
    // 取得用于整组刷新的所属集合。
    ObjectSet *get_object_set() const { return oset; }
    // 从定位信息取得对象命名空间。
    std::string get_namespace() { return oloc.nspace; }
    // 返回条带映射分配的对象编号。
    uint64_t get_object_number() const { return object_no; }

    // 借用对象当前定位信息发起请求。
    const object_locator_t& get_oloc() const { return oloc; }
    // 更新后续请求的定位参数，不迁移池内索引。
    void set_object_locator(object_locator_t& l) { oloc = l; }

    // 只有未被固定且没有数据或提交等待者的对象才能关闭。
    bool can_close() const {
      if (lru_is_expireable()) {
	ceph_assert(data.empty());
	ceph_assert(waitfor_commit.empty());
	return true;
      }
      return false;
    }

    /**
     * Check buffers and waiters for consistency
     * - no overlapping buffers
     * - index in map matches BH
     * - waiters fall within BH
     */
    void audit_buffers();

    /**
     * find first buffer that includes or follows an offset
     *
     * @param offset object byte offset
     * @return iterator pointing to buffer, or data.end()
     */
    // 从包含目标字节的块开始，空隙则定位到后一块。
    std::map<loff_t,BufferHead*>::const_iterator data_lower_bound(loff_t offset) const {
      // 按键查找只能直接找到起点不小于目标的块。
      auto p = data.lower_bound(offset);
      // 没有精确命中时，前驱可能跨过目标位置。
      if (p != data.begin() &&
	  (p == data.end() || p->first > offset)) {
	--p;     // might overlap!
	// 前驱右界不包含在内，恰好相等也要退回原候选。
	if (p->first + p->second->length() <= offset)
	  ++p;   // doesn't overlap.
      }
      return p;
    }

    // bh
    // add to my map
    // 从空表加入第一块时为整个区间表取得一次对象引用。
    void add_bh(BufferHead *bh) {
      if (data.empty())
	get();
      // 同一起点只能对应一个块。
      ceph_assert(data.count(bh->start()) == 0);
      data[bh->start()] = bh;
    }
    // 摘掉最后一块时释放区间表持有的引用。
    void remove_bh(BufferHead *bh) {
      ceph_assert(data.count(bh->start()));
      data.erase(bh->start());
      if (data.empty())
	put();
    }

    // 只检查区间，空对象仍可能等候写提交。
    bool is_empty() const { return data.empty(); }

    // mid-level
    // 在对象偏移处分裂，返回新建的右半块。
    BufferHead *split(BufferHead *bh, loff_t off);
    // 右块内容和等待者并入左块后销毁右块。
    void merge_left(BufferHead *left, BufferHead *right);
    // 检查相邻范围能否共用状态和提交身份。
    bool can_merge_bh(BufferHead *left, BufferHead *right);
    // 尝试吸收两侧邻居，传入指针可能随合并失效。
    void try_merge_bh(BufferHead *bh);
    // 仅当碎片浪费足够大时重建数据列表。
    void maybe_rebuild_buffer(BufferHead *bh);

    // 检查请求是否被映射连续覆盖，包含在途块。
    bool is_cached(loff_t off, loff_t len) const;
    // 反向检查请求是否包住对象的所有缓存块。
    bool include_all_cached_data(loff_t off, loff_t len);
    // 以本次实际访问的位置为键分出可读、缺失、在读和错误块。
    int map_read(ObjectExtent &ex,
                 std::map<loff_t, BufferHead*>& hits,
                 std::map<loff_t, BufferHead*>& missing,
                 std::map<loff_t, BufferHead*>& rx,
		 std::map<loff_t, BufferHead*>& errors);
    // 切开写入边界并把覆盖部分整理为一个目标块。
    BufferHead *map_write(ObjectExtent &ex, ceph_tid_t tid);

    // 通知后端旧日志关联被覆盖，再登记新编号。
    void replace_journal_tid(BufferHead *bh, ceph_tid_t tid);
    // 丢弃对象偏移 s 起的缓存尾部。
    void truncate(loff_t s);
    // 丢弃指定范围，可选地为已下发写登记提交等待。
    void discard(loff_t off, loff_t len, C_GatherBuilder* commit_gather);

    // reference counting
    // 首次被区间表或回写持有时固定对象。
    int get() {
      ceph_assert(ref >= 0);
      if (ref == 0) lru_pin();
      return ++ref;
    }
    // 归还最后一份引用后对象可由 LRU 回收。
    int put() {
      ceph_assert(ref > 0);
      if (ref == 1) lru_unpin();
      --ref;
      return ref;
    }
  };


  // 按上层归属组织多个对象，CephFS 将其嵌在 inode 中。
  struct ObjectSet {
    // 集合变干净时供回调找回所属 inode。
    void *parent;

    // 文件条带映射用此编号生成对象名。
    inodeno_t ino;
    // 文件级截断序号和字节位置，后者需再换算为对象位置。
    uint64_t truncate_seq, truncate_size;

    // 范围刷新和丢弃以此选择池内索引。
    int64_t poolid;
    // 包含仍有数据的对象和暂时保留的空对象。
    xlist<Object*> objects;

    // 只统计仍在映射中的 DIRTY 和 TX 字节，丢弃后即使旧写未返回也会扣除。
    int dirty_or_tx;
    // 仅单对象范围可要求直接返回不存在错误。
    bool return_enoent;

    // 初始没有脏数据，默认将可信的缺失范围按零读取。
    ObjectSet(void *p, int64_t _poolid, inodeno_t i)
      : parent(p), ino(i), truncate_seq(0),
	truncate_size(0), poolid(_poolid), dirty_or_tx(0),
	return_enoent(false) {}

  };


  // ******* ObjectCacher *********
  // ObjectCacher fields
 private:
  // 借用上层提供的后端，CephFS 由 ObjecterWriteback 转发。
  WritebackHandler& writeback_handler;
  // 后端支持时可把同一对象的多个离散区间一次提交。
  bool scattered_write;

  // 用实例名区分缓存统计。
  std::string name;
  // CephFS 共享 client_lock，串行化映射变更、后台选块和完成回调。
  ceph::mutex& lock;

  // 依次为脏字节限额、后台目标字节数、缓存字节预算和对象数上限。
  uint64_t max_dirty, target_dirty, max_size, max_objects;
  // 与最近写入时间配合判断脏块是否到龄。
  ceph::timespan max_dirty_age;
  // 默认是否在发起线程等待写入条件满足。
  bool cfg_block_writes_upfront;

  // 读写子操作沿用本缓存的跟踪端点。
  ZTracer::Endpoint trace_endpoint;

  // 集合不再含脏块或在写块时调用，丢弃也可能触发。
  flush_set_callback_t flush_set_callback;
  // 原样交回注册方，CephFS 在此保存 Client 指针。
  void *flush_set_callback_arg;

  // indexed by pool_id
  // 外层按池号寻址，内层按对象名及快照查找。
  std::vector<std::unordered_map<sobject_t, Object*>> objects;

  // 读入字节预算不足时暂存整笔读的重试回调。
  std::list<Context*> waitfor_read;

  // 跨对象递增的本地读序号，用于拒绝迟到的回填。
  ceph_tid_t last_read_tid;

  // 按集合和对象聚集所有脏块及在写块，便于分批刷新。
  std::set<BufferHead*, BufferHead::ptr_lt> dirty_or_tx_bh;
  // 待下发脏块独占一条链，其余状态共用另一条链。
  LRU   bh_lru_dirty, bh_lru_rest;
  // 单独约束对象数量，空对象也占一个位置。
  LRU   ob_lru;

  // 写入压力或停止请求可提前唤醒后台线程。
  ceph::condition_variable flusher_cond;
  // 持锁设置退出标志，后台还需等待读回调排空。
  bool flusher_stop;
  // 按字节、块数或年龄选择待写区间。
  void flusher_entry();
  // 将线程入口绑定到缓存实例。
  class FlusherThread : public Thread {
    // 线程退出并汇合前缓存必须存活。
    ObjectCacher *oc;
  public:
    // 构造只绑定实例，start 才启动线程。
    explicit FlusherThread(ObjectCacher *o) : oc(o) {}
    // 后台循环返回后线程随之结束。
    void *entry() override {
      oc->flusher_entry();
      return 0;
    }
  } flusher_thread;

  // 把非前台写的限流等待转移给独立执行线程。
  Finisher finisher;

  // objects
  // 仅查询已缓存对象，池或版本缺失时不创建条目。
  Object *get_object_maybe(sobject_t oid, object_locator_t &l) {
    // have it?
    // 先检查池下标，避免访问尚未扩展的向量。
    if (((uint32_t)l.pool < objects.size()) &&
	(objects[l.pool].count(oid)))
      return objects[l.pool][oid];
    return NULL;
  }

  // 复用对象时刷新截断参数，未命中则创建并入表。
  Object *get_object(sobject_t oid, uint64_t object_no, ObjectSet *oset,
		     object_locator_t &l, uint64_t truncate_size,
		     uint64_t truncate_seq);
  // 将可关闭对象从所有索引摘除后释放。
  void close_object(Object *ob);

  // bh stats
  // 写者等待脏字节或块数下降，醒来后重新检查。
  ceph::condition_variable  stat_cond;

  // 有实体数据的干净区间字节数。
  loff_t stat_clean;
  // 逻辑为零且无需回写的字节数。
  loff_t stat_zero;
  // 等待发出的脏字节数。
  loff_t stat_dirty;
  // 正在读入的逻辑字节数，用于限制并发读。
  loff_t stat_rx;
  // 已发出且仍处于 TX 的字节数。
  loff_t stat_tx;
  // 已映射而尚未下发的缺失字节数。
  loff_t stat_missing;
  // 保留失败状态的区间字节数。
  loff_t stat_error;
  // 当前阻塞写者对应的请求字节总量。
  loff_t stat_dirty_waiting;   // bytes that writers are waiting on to write

  // 阻塞写者个数，用于调整块数阈值。
  size_t stat_nr_dirty_waiters;

  void verify_stats() const;

  // 按当前长度和状态加账，必要时唤醒写者。
  void bh_stat_add(BufferHead *bh);
  // 变更状态或长度前按旧值扣账。
  void bh_stat_sub(BufferHead *bh);

  // 正常访问会同时提升块和所属对象的保留优先级。
  void touch_bh(BufferHead *bh) {
    // 只有 DIRTY 在专用链上，TX 仍在普通链上。
    if (bh->is_dirty())
      bh_lru_dirty.lru_touch(bh);
    else
      bh_lru_rest.lru_touch(bh);

    // 新访问撤销之前留下的两种淘汰提示。
    bh->set_dontneed(false);
    bh->set_nocache(false);
    touch_ob(bh->ob);
  }
  // 提升对象在独立对象链上的位置。
  void touch_ob(Object *ob) {
    ob_lru.lru_touch(ob);
  }
  // 整个对象都可放弃时优先让它被回收。
  void bottouch_ob(Object *ob) {
    ob_lru.lru_bottouch(ob);
  }

  // bh states
  // 统一切换状态并维护两条链、写集合及字节数。
  void bh_set_state(BufferHead *bh, int s);
  // 只复制状态，目标块按自身长度重新记账。
  void copy_bh_state(BufferHead *bh1, BufferHead *bh2) {
    bh_set_state(bh2, bh1->get_state());
  }

  // 标明该区间仍需取数。
  void mark_missing(BufferHead *bh) {
    bh_set_state(bh,BufferHead::STATE_MISSING);
  }
  // 读取成功或写提交成功后允许正常淘汰。
  void mark_clean(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_CLEAN);
  }
  // 标明无需后端读取即可补零。
  void mark_zero(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_ZERO);
  }
  // 发起读前固定该块。
  void mark_rx(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_RX);
  }
  // 写下发后移出待写链，仍计入集合未完成字节。
  void mark_tx(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_TX); }
  // 保留失败区间让读重试取得错误。
  void mark_error(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_ERROR);
  }
  // 新写或失败重排时把块提升到脏链前端。
  void mark_dirty(BufferHead *bh) {
    bh_set_state(bh, BufferHead::STATE_DIRTY);
    bh_lru_dirty.lru_touch(bh);
    //bh->set_dirty_stamp(ceph_clock_now());
  }

  // 把新块同时登记到对象映射和缓存索引。
  void bh_add(Object *ob, BufferHead *bh);
  // 解除索引和记账，块内存由调用者释放。
  void bh_remove(Object *ob, BufferHead *bh);

  // io
  // 为缺块发起一次有读序号的后端请求。
  void bh_read(BufferHead *bh, int op_flags,
               const ZTracer::Trace &parent_trace);
  // 下发单块并保存后端返回的提交编号。
  void bh_write(BufferHead *bh, const ZTracer::Trace &parent_trace);
  // 同一对象的一批范围共用一次提交回调。
  void bh_write_scattered(std::list<BufferHead*>& blist);
  // 从候选块向两侧挑选到龄脏块，扣减可选预算。
  void bh_write_adjacencies(BufferHead *bh, ceph::real_time cutoff,
			    int64_t *amount, int *max_count);

  // 按干净字节、块数和对象数回收可淘汰项。
  void trim();
  // 按字节或块数目标启动回写，两者均零时不限量。
  void flush(ZTracer::Trace *trace, loff_t amount=0, int max_bhs=0);

  /**
   * flush a range of buffers
   *
   * Flush any buffers that intersect the specified extent.  If len==0,
   * flush *all* buffers for the object.
   *
   * @param o object
   * @param off start offset
   * @param len extent length, or 0 for entire object
   * @return true if object was already clean/flushed.
   */
  // 扫描对象范围，返回假表示还需要等提交。
  bool flush(Object *o, loff_t off, loff_t len,
             ZTracer::Trace *trace);
  // 释放可丢弃的块并返回留下的字节数。
  loff_t release(Object *o);
  // 不等待写入就清空对象缓存。
  void purge(Object *o);

  // 记录尚未结束的后端读次数，即使对应块已经移除。
  int64_t reads_outstanding;
  // 停止线程时等待最后一批读回调退出。
  ceph::condition_variable read_cond;

  // 首次读取和被唤醒后的重试共用映射与组装逻辑。
  int _readx(OSDRead *rd, ObjectSet *oset, Context *onfinish,
	     bool external_call, ZTracer::Trace *trace,
             std::vector<ObjHole> *holes);
  // 在读入预算恢复后依次重试排队请求。
  void retry_waiting_reads();

 public:
  // 供上层选择同步写调用是否就地等待。
  bool CFG_block_writes_upfront(void) { return cfg_block_writes_upfront; }
  // 持锁依据原始范围和读序号回填仍匹配的区间。
  void bh_read_finish(int64_t poolid, sobject_t oid, ceph_tid_t tid,
		      loff_t offset, uint64_t length,
		      ceph::buffer::list &bl, int r,
		      bool trust_enoent);
  // 按事务号处理各写入范围并唤醒对应等待者。
  void bh_write_commit(int64_t poolid, sobject_t oid,
		       std::vector<std::pair<loff_t, uint64_t> >& ranges,
		       ceph_tid_t t, int r);

  // 保存写提交时需要重新定位的范围。
  class C_WriteCommit;
  // 在后台代替发起线程等待写预算。
  class C_WaitForWrite;

  void perf_start();
  void perf_stop();

  // 取仍在等待提交的缓存字节数。
  loff_t get_stat_tx() const { return stat_tx; }
  // 取已为读入预留的字节数。
  loff_t get_stat_rx() const { return stat_rx; }
  // 取尚需下发的字节数。
  loff_t get_stat_dirty() const { return stat_dirty; }
  // 取可用于容量比较的干净数据字节数。
  loff_t get_stat_clean() const { return stat_clean; }
  // 取单独记账的零区间长度。
  loff_t get_stat_zero() const { return stat_zero; }
  // 取正在等待预算的写请求总字节数。
  loff_t get_stat_dirty_waiting() const { return stat_dirty_waiting; }
  // 取阻塞请求数以调整脏块上限。
  size_t get_stat_nr_dirty_waiters() const { return stat_nr_dirty_waiters; }



  // 由上层传入共享锁、后端、集合回调和各项缓存预算。
  ObjectCacher(CephContext *cct_, std::string name, WritebackHandler& wb, ceph::mutex& l,
	       flush_set_callback_t flush_callback,
	       void *flush_callback_arg,
	       uint64_t max_bytes, uint64_t max_objects,
	       uint64_t max_dirty, uint64_t target_dirty, double max_age,
	       bool block_writes_upfront);
  // 销毁前须停止回写线程并清空对象索引。
  ~ObjectCacher();

  // 在上层准备好回调环境后启动周期回写。
  void start() {
    flusher_thread.create("flusher");
  }
  // 调用者须在共享锁外停止线程，以便后台重新取锁退出。
  void stop() {
    ceph_assert(flusher_thread.is_started());
    // 在后台检查退出条件的同一把锁下发布停止请求。
    lock.lock();  // hmm.. watch out for deadlock!
    flusher_stop = true;
    flusher_cond.notify_all();
    // 先交还锁，后台才能排空读回调并结束。
    lock.unlock();
    flusher_thread.join();
  }


  // 单个等待点就绪时重查整笔读的所有范围。
  class C_RetryRead;


  // non-blocking.  async.

  /**
   * @note total read size must be <= INT_MAX, since
   * the return value is total bytes read
   */
  // 非空读返回非零时未调用 onfinish，返回零时由重试路径接管传入的回调。
  int readx(OSDRead *rd, ObjectSet *oset, Context *onfinish,
	    ZTracer::Trace *parent_trace = nullptr,
            std::vector<ObjHole> *holes = nullptr);
  // 异步模式须提供 onfreespace，返回零后由它报告限流结束或强制刷新的结果。
  int writex(OSDWrite *wr, ObjectSet *oset, Context *onfreespace,
	     ZTracer::Trace *parent_trace,
	     bool block_writes_upfront);
  // 未显式指定等待方式时采用实例配置。
  int writex(OSDWrite *wr, ObjectSet *oset, Context *onfreespace,
	     ZTracer::Trace *parent_trace = nullptr) {
    return writex(wr, oset, onfreespace, parent_trace, cfg_block_writes_upfront);
  }
  // 指定快照的所有对象区间都被覆盖才返回真。
  bool is_cached(ObjectSet *oset, std::vector<ObjectExtent>& extents,
		 snapid_t snapid);

private:
  // write blocking
  // 按脏限额和 FUA 决定等待预算还是等待提交。
  int _wait_for_write(OSDWrite *wr, uint64_t len, ObjectSet *oset,
                      ZTracer::Trace *trace, Context *onfreespace,
                      bool block_writes_upfront);
  // 等待时暂放共享锁，返回时仍由调用者持有。
  void _maybe_wait_for_writeback(uint64_t len, ZTracer::Trace *trace);
  // 有子任务则异步汇合，否则立即完成并返回真。
  bool _flush_set_finish(C_GatherBuilder *gather, Context *onfinish);

  // 只处理集合中已缓存的当前对象版本。
  void _discard(ObjectSet *oset, const std::vector<ObjectExtent>& exls,
                C_GatherBuilder* gather);
  // 在无需等待提交时同步完成丢弃通知。
  void _discard_finish(ObjectSet *oset, bool was_dirty, Context* on_finish);

public:
  // 所有对象都没有区间时返回真。
  bool set_is_empty(ObjectSet *oset);
  // 只要存在非 DIRTY 且非 TX 的块就返回真。
  bool set_is_cached(ObjectSet *oset);
  // 任一对象有待写或在写区间即返回真。
  bool set_is_dirty_or_committing(ObjectSet *oset);

  // 全组刷新要求非空回调，返回真时已同步调用。
  bool flush_set(ObjectSet *oset, Context *onfinish=0);
  // 按范围选块，按对象最新写编号等待，须提供非空回调。
  bool flush_set(ObjectSet *oset, std::vector<ObjectExtent>& ex,
                 ZTracer::Trace *trace, Context *onfinish = 0);
  // 跨所有集合刷新，调用者同样须提供完成回调。
  bool flush_all(Context *onfinish = 0);

  // 强制清空，可能丢弃尚未提交的数据。
  void purge_set(ObjectSet *oset);

  // returns # of bytes not released (ie non-clean)
  // 返回本集合未能释放的字节数。
  loff_t release_set(ObjectSet *oset);
  // 跨池累计仍需保留的字节数。
  uint64_t release_all();

  // 直接失效指定区间，不等待已发出的写。
  void discard_set(ObjectSet *oset, const std::vector<ObjectExtent>& ex);
  // 遇到在写区间时延后通知，可不提供调用方回调。
  void discard_writeback(ObjectSet *oset, const std::vector<ObjectExtent>& ex,
                         Context* on_finish);

  /**
   * Retry any in-flight reads that get -ENOENT instead of marking
   * them zero, and get rid of any cached -ENOENTs.
   * After this is called and the cache's lock is unlocked,
   * any new requests will treat -ENOENT normally.
   */
  // 取消已有缺失结论，并标记当下在途读的缺失结果不可信。
  void clear_nonexistence(ObjectSet *oset);


  // cache sizes
  // 单位为字节，设为零会使后续写走范围刷新。
  void set_max_dirty(uint64_t v) {
    max_dirty = v;
  }
  // 调整后台回写的目标脏字节数。
  void set_target_dirty(int64_t v) {
    target_dirty = v;
  }
  // 修改干净数据及在读预算，单位为字节。
  void set_max_size(int64_t v) {
    max_size = v;
  }
  // 将配置给出的秒数转换为后台使用的时长。
  void set_max_dirty_age(double a) {
    max_dirty_age = ceph::make_timespan(a);
  }
  // 设置对象链可保留的条目数。
  void set_max_objects(int64_t v) {
    max_objects = v;
  }


  // file functions

  /*** async+caching (non-blocking) file interface ***/
  // 将文件字节范围换算成对象范围后检查指定快照的覆盖情况。
  int file_is_cached(ObjectSet *oset, file_layout_t *layout,
		     snapid_t snapid, loff_t offset, uint64_t len) {
    std::vector<ObjectExtent> extents;
    // 条带换算同时使用文件截断位置。
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, extents);
    // 全部对象都覆盖才算命中此查询。
    return is_cached(oset, extents, snapid);
  }

  // CephFS 预读省略输出列表，仍传入回调以便异步结束时归还能力引用。
  int file_read(ObjectSet *oset, file_layout_t *layout, snapid_t snapid,
		loff_t offset, uint64_t len, ceph::buffer::list *bl, int flags,
		Context *onfinish) {
    // 把输出和快照绑定到可能多次重试的请求上。
    OSDRead *rd = prepare_read(snapid, bl, flags);
    // 除对象偏移外还要保存每段在返回缓冲区的位置。
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, rd->extents);
    // 同步命中直接返回字节数，缺块则交读路径继续。
    return readx(rd, oset, onfinish);
  }

  // 扩展读还接收零块对应的对象内偏移和长度。
  int file_read_ex(ObjectSet *oset, file_layout_t *layout, snapid_t snapid,
                   loff_t offset, uint64_t len, ceph::buffer::list *bl, int flags,
                   std::vector<ObjHole> *holes,
                   Context *onfinish) {
    // 读描述符与调用方提供的空洞列表分别传递。
    OSDRead *rd = prepare_read(snapid, bl, flags);
    // 用相同布局生成对象区间和结果片段映射。
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, rd->extents);
    // 首轮直接追加到调用方列表，异步重试新增的空洞只留在回调副本中。
    return readx(rd, oset, onfinish, nullptr, holes);
  }

  // Client 启用缓存且有 FILE_BUFFER 或 FILE_LAZYIO 时可走缓冲写，O_DIRECT 会屏蔽这两位。
  int file_write(ObjectSet *oset, file_layout_t *layout,
		 const SnapContext& snapc, loff_t offset, uint64_t len,
		 ceph::buffer::list& bl, ceph::real_time mtime, int flags,
		 Context *onfreespace, bool block_writes_upfront) {
    // 文件写路径不关联额外的日志事务。
    OSDWrite *wr = prepare_write(snapc, bl, mtime, flags, 0);
    // 同一对象接收的多个条带可来自输入列表的不同位置。
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, wr->extents);
    // 由本次调用指定是否在前台等待写入条件。
    return writex(wr, oset, onfreespace, nullptr, block_writes_upfront);
  }

  // 文件范围刷新只定位当前对象版本，不发起新的文件写。
  bool file_flush(ObjectSet *oset, file_layout_t *layout,
		  const SnapContext& snapc, loff_t offset, uint64_t len,
		  Context *onfinish) {
    std::vector<ObjectExtent> extents;
    // 复用读写时的布局把文件范围投影到各对象。
    Striper::file_to_extents(cct, oset->ino, layout, offset, len,
			     oset->truncate_size, extents);
    ZTracer::Trace trace;
    // 将各对象的提交等待汇合为一次完成通知。
    return flush_set(oset, extents, &trace, onfinish);
  }
};


inline std::ostream& operator<<(std::ostream &out,
				const ObjectCacher::BufferHead &bh)
{
  out << "bh[ " << &bh << " "
      << bh.start() << "~" << bh.length()
      << " " << bh.ob
      << " (" << bh.bl.length() << ")"
      << " v " << bh.last_write_tid;
  if (bh.get_journal_tid() != 0) {
    out << " j " << bh.get_journal_tid();
  }
  if (bh.is_tx()) out << " tx";
  if (bh.is_rx()) out << " rx";
  if (bh.is_dirty()) out << " dirty";
  if (bh.is_clean()) out << " clean";
  if (bh.is_zero()) out << " zero";
  if (bh.is_missing()) out << " missing";
  if (bh.bl.length() > 0) out << " firstbyte=" << (int)bh.bl[0];
  if (bh.error) out << " error=" << bh.error;
  out << "]";
  out << " waiters = {";
  for (auto it = bh.waitfor_read.begin(); it != bh.waitfor_read.end(); ++it) {
    out << " " << it->first << "->[";
    for (auto lit = it->second.begin();
	 lit != it->second.end(); ++lit) {
	 out << *lit << ", ";
    }
    out << "]";
  }
  out << "}";
  return out;
}

inline std::ostream& operator<<(std::ostream &out,
				const ObjectCacher::ObjectSet &os)
{
  return out << "objectset[" << os.ino
	     << " ts " << os.truncate_seq << "/" << os.truncate_size
	     << " objects " << os.objects.size()
	     << " dirty_or_tx " << os.dirty_or_tx
	     << "]";
}

inline std::ostream& operator<<(std::ostream &out,
				const ObjectCacher::Object &ob)
{
  out << "object["
      << ob.get_soid() << " oset " << ob.oset << std::dec
      << " wr " << ob.last_write_tid << "/" << ob.last_commit_tid;

  if (ob.complete)
    out << " COMPLETE";
  if (!ob.exists)
    out << " !EXISTS";

  out << "]";
  return out;
}

#endif
