// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_BLUESTORE_BLUESTORE_COMPONENTS_H
#define CEPH_OSD_BLUESTORE_BLUESTORE_COMPONENTS_H

#include "BlueStore_objects.h"
#include "common/dout.h"

namespace bluestore {

  // 每次普通写单独估算压缩残片的搬迁收益，实际读回和重新分配由写路径执行。
  /// Compressed Blob Garbage collector
  /*
  The primary idea of the collector is to estimate a difference between
  allocation units(AU) currently present for compressed blobs and new AUs
  required to store that data uncompressed.
  Estimation is performed for protrusive extents within a logical range
  determined by a concatenation of old_extents collection and specific(current)
  write request.
  The root cause for old_extents use is the need to handle blob ref counts
  properly. Old extents still hold blob refs and hence we need to traverse
  the collection to determine if blob to be released.
  Protrusive extents are extents that fit into the blob std::set in action
  (ones that are below the logical range from above) but not removed totally
  due to the current write.
  E.g. for
  extent1 <loffs = 100, boffs = 100, len  = 100> ->
    blob1<compressed, len_on_disk=4096, logical_len=8192>
  extent2 <loffs = 200, boffs = 200, len  = 100> ->
    blob2<raw, len_on_disk=4096, llen=4096>
  extent3 <loffs = 300, boffs = 300, len  = 100> ->
    blob1<compressed, len_on_disk=4096, llen=8192>
  extent4 <loffs = 4096, boffs = 0, len  = 100>  ->
    blob3<raw, len_on_disk=4096, llen=4096>
  write(300~100)
  protrusive extents are within the following ranges <0~300, 400~8192-400>
  In this case existing AUs that might be removed due to GC (i.e. blob1)
  use 2x4K bytes.
  And new AUs expected after GC = 0 since extent1 to be merged into blob2.
  Hence we should do a collect.
  */
  class GarbageCollector
  {
  public:
    // 在旧映射列表清空前调用，结果以最小分配单元计，允许为负。
    /// return amount of allocation units that might be saved due to GC
    int64_t estimate(
      uint64_t offset,
      uint64_t length,
      const bluestore::ExtentMap& extent_map,
      const bluestore::old_extent_map_t& old_extents,
      uint64_t min_alloc_size);

    // 借用本次估算选出的逻辑字节范围，调用方通过总收益检查后再合并。
    /// return a collection of extents to perform GC on
    const interval_set<uint64_t>& get_extents_to_collect() const {
      return extents_to_collect;
    }
    // 借用存储上下文，实例内的收益累计值从零开始。
    GarbageCollector(CephContext* _cct) : cct(_cct) {}

  private:
    // 按压缩 Blob 汇总尚未覆盖的引用和重写成本，不修改真实引用表。
    struct BlobInfo {
      // 从当前引用字节数扣除已扫描残片，归零才考虑整块释放。
      uint64_t referenced_bytes = 0;    ///< amount of bytes referenced in blob
      // 按逻辑单元去重并扣除可与未压缩段合并的份额。
      int64_t expected_allocations = 0; ///< new alloc units required
                                        ///< in case of gc fulfilled
      // 首次记录外围映射后置位，此前不能使用下面的迭代器。
      bool collect_candidate = false;   ///< indicate if blob has any extents
                                        ///< eligible for GC.
      // 记录此 Blob 第一段候选在当前映射表中的位置。
      extent_map_t::const_iterator first_lextent; ///< points to the first
                                                  ///< lextent referring to
                                                  ///< the blob if any.
                                                  ///< collect_candidate flag
                                                  ///< determines the validity
      // 最后一段也要参与回扫，首尾之间可能夹有别的 Blob。
      extent_map_t::const_iterator last_lextent;  ///< points to the last
                                                  ///< lextent referring to
                                                  ///< the blob if any.

      // 用覆盖后仍存活的引用量初始化估算副本。
      BlobInfo(uint64_t ref_bytes) :
        referenced_bytes(ref_bytes) {
      }
    };
    // 沿用所属存储实例的日志上下文。
    CephContext* cct;
    // 借用旧映射和当前映射持有的 Blob 指针，同一对象只建一份账。
    std::map<Blob*, BlobInfo> affected_blobs; ///< compressed blobs and their ref_map
                                         ///< copies that are affected by the
                                         ///< specific write

    ///< protrusive extents that should be collected if GC takes place
    // 合并相邻候选区间，保存对象偏移和长度而非设备地址。
    interval_set<uint64_t> extents_to_collect;

    // 上一段末单元的逻辑编号，空值表示尚未扫描，零是合法编号。
    boost::optional<uint64_t > used_alloc_unit; ///< last processed allocation
                                                ///<  unit when traversing
                                                ///< protrusive extents.
                                                ///< Other extents mapped to
                                                ///< this AU to be ignored
                                                ///< (except the case where
                                                ///< uncompressed extent follows
                                                ///< compressed one - see below).
    // 保留可被下一未压缩段抵扣的账目，遇到未压缩段后清空。
    BlobInfo* blob_info_counted = nullptr; ///< std::set if previous allocation unit
                                           ///< caused expected_allocations
					   ///< counter increment at this blob.
                                           ///< if uncompressed extent follows
                                           ///< a decrement for the
					   ///< expected_allocations counter
                                           ///< is needed
    // 累加通过单体门槛的重写成本，按估算器实例计数。
    int64_t expected_allocations = 0;      ///< new alloc units required in case
                                           ///< of gc fulfilled
    // 累加同批候选的盘上容量折算出的可释放单元数。
    int64_t expected_for_release = 0;      ///< alloc units currently used by
                                           ///< compressed blobs that might
                                           ///< gone after GC

  protected:
    // 扫描扩展范围并结合原写区间识别残片，两组右界均不包含在区间内。
    void process_protrusive_extents(const BlueStore::ExtentMap& extent_map,
				    uint64_t start_offset,
				    uint64_t end_offset,
				    uint64_t start_touch_offset,
				    uint64_t end_touch_offset,
				    uint64_t min_alloc_size);
  };
  // 设备完成路径通过同一接口区分普通事务和延迟批次。
  struct AioContext {
    // 由具体上下文把完成事件交回所属 BlueStore 继续推进。
    virtual void aio_finish(BlueStore* store) = 0;
    // 允许通过公共接口析构实际上下文。
    virtual ~AioContext() {}
  };

  // 一批对象事务共用一个上下文，从进入集合队列一直保留到按序回收。
  struct TransContext final : public AioContext {
    MEMPOOL_CLASS_HELPERS();

    // 状态顺序也用于等待谓词，达到提交、提交完成和退出队列是不同条件。
    typedef enum {
      // 已可登记进排序器，仍在准备映射、设备写和数据库操作。
      STATE_PREPARE,
      // 存在前置异步写时停在这里，由设备回调重新进入状态机。
      STATE_AIO_WAIT,
      // 前置写已完成或无需写，仍可能被同一队列的前序事务阻挡。
      STATE_IO_DONE,
      // 已取得提交顺序，可直接提交或交给同步线程。
      STATE_KV_QUEUED,     // queued for kv_sync_thread submission
      // KV 已接收事务，等待同步批次完成后才安排提交通知。
      STATE_KV_SUBMITTED,  // submitted to kv; not yet synced
      // 提交回调在此阶段排队，延迟数据仍可能尚未写入目标位置。
      STATE_KV_DONE,
      // 已进入延迟批次，等待设备提交或完成。
      STATE_DEFERRED_QUEUED,    // in deferred_queue (pending or running)
      // 延迟设备写已完成，待数据稳定并同步删除重放记录。
      STATE_DEFERRED_CLEANUP,   // remove deferred kv record
      // 枚举保留此值，当前清理路径从 CLEANUP 直接进入 FINISHING。
      STATE_DEFERRED_DONE,
      // 结束写中缓存并移交已删除集合，再置为完成。
      STATE_FINISHING,
      // 只有从队首开始连续完成的事务才能出队并归还释放空间。
      STATE_DONE,
    } state_t;

    const char* get_state_name() {
      switch (state) {
      case STATE_PREPARE: return "prepare";
      case STATE_AIO_WAIT: return "aio_wait";
      case STATE_IO_DONE: return "io_done";
      case STATE_KV_QUEUED: return "kv_queued";
      case STATE_KV_SUBMITTED: return "kv_submitted";
      case STATE_KV_DONE: return "kv_done";
      case STATE_DEFERRED_QUEUED: return "deferred_queued";
      case STATE_DEFERRED_CLEANUP: return "deferred_cleanup";
      case STATE_DEFERRED_DONE: return "deferred_done";
      case STATE_FINISHING: return "finishing";
      case STATE_DONE: return "done";
      }
      return "???";
    }

#if defined(WITH_LTTNG)
    const char* get_state_latency_name(int state) {
      switch (state) {
      case l_bluestore_state_prepare_lat: return "prepare";
      case l_bluestore_state_aio_wait_lat: return "aio_wait";
      case l_bluestore_state_io_done_lat: return "io_done";
      case l_bluestore_state_kv_queued_lat: return "kv_queued";
      case l_bluestore_state_kv_committing_lat: return "kv_committing";
      case l_bluestore_state_kv_done_lat: return "kv_done";
      case l_bluestore_state_deferred_queued_lat: return "deferred_queued";
      case l_bluestore_state_deferred_cleanup_lat: return "deferred_cleanup";
      case l_bluestore_state_finishing_lat: return "finishing";
      case l_bluestore_state_done_lat: return "done";
      }
      return "???";
    }
#endif

    // 记录当前阶段，队列唤醒和回调移交由各状态的推进方负责。
    inline void set_state(state_t s) {
      state = s;
#ifdef WITH_BLKIN
      if (trace) {
	trace.event(get_state_name());
      }
#endif
    }
    // 读取阶段供状态机和排序器比较，本方法不等待状态变化。
    inline state_t get_state() {
      return state;
    }

    // 保持集合存活，提交时还需访问其回调队列。
    CollectionRef ch;
    // 保持关联排序器存活，集合被移除时在途事务仍需按序退出。
    OpSequencerRef osr;  // this should be ch->osr
    // 连接集合事务队列，独立于下方延迟批次的挂钩。
    boost::intrusive::list_member_hook<> sequencer_item;

    // 编码字节数加上每次 I/O 的计费形成限流成本，次数含一次 KV 提交。
    uint64_t bytes = 0, ios = 0, cost = 0;

    // 待编码的对象元数据按引用去重，提交前还要登记在途计数。
    std::set<OnodeRef> onodes;     ///< these need to be updated/written
    // 保持仅逻辑变更对象的引用，编码阶段会剔除与上面集合重复的项。
    std::set<OnodeRef> modified_objects;  ///< objects we modified (and need a ref)

    // 待更新的共享引用表，编码时空表对应删除数据库键。
    std::set<SharedBlobRef> shared_blobs;  ///< these need to be updated/written

    // 同一 KV 事务承载元数据以及存在时的延迟写重放记录。
    KeyValueDB::Transaction t; ///< then we will commit this
    // 收集原始提交回调和后来追加的等待者，KV 完成时整批移交。
    std::list<Context*> oncommits;  ///< more commit completions
    // 暂留被移除集合的引用，最终收尾时交给回收队列。
    std::list<CollectionRef> removed_collections; ///< colls we removed

    // 延迟批次借此挂入事务，同时保留它在集合队列中的位置。
    boost::intrusive::list_member_hook<> deferred_queue_item;
    // 按需创建的延迟写记录由本上下文拥有，空指针允许跳过延迟阶段。
    bluestore_deferred_transaction_t* deferred_txn = nullptr; ///< if any

    // 本事务分配和释放的设备字节区间，释放空间须等前序事务完成才能复用。
    interval_set<uint64_t> allocated, released;
    // 汇集本次对象变更带来的逻辑、分配和压缩字节增减。
    volatile_statfs statfs_delta;	   ///< overall store statistics delta
    // 按池合并统计时使用的标识，初始归入元数据池。
    uint64_t osd_pool_id = META_POOL_ID;    ///< osd pool id we're operating on

    // 聚合 KV 提交前的设备操作，延迟批次另有自己的 I/O 上下文。
    IOContext ioc;
    // 仅实际发起前置异步写才置位，供提交路径跟踪尚未稳定的数据。
    bool had_ios = false;  ///< true if we submitted IOs before our kv txn

    //uint64_t seq = 0;
    // 以单调时钟记录事务创建时间，用于计算整体延迟。
    ceph::mono_clock::time_point start;
    // 初始等于创建时间，推进阶段时用于计算分段耗时。
    ceph::mono_clock::time_point last_stamp;

    // 记录新分配的对象编号高位，触及预留上限时须走同步线程。
    uint64_t last_nid = 0;     ///< if non-zero, highest new nid we allocated
    // 共享 Blob 编号也要检查预留上限，零表示尚无新编号。
    uint64_t last_blobid = 0;  ///< if non-zero, highest new blobid we allocated

#if defined(WITH_LTTNG)
    bool tracing = false;
#endif

#ifdef WITH_BLKIN
    ZTracer::Trace trace;
#endif

    // 保护写中范围列表和登记历史，收尾必须释放此锁再进入缓存分片。
    ceph::mutex writings_lock = ceph::make_mutex("bluestore::TransContextWritings::lock");
    // 用对象和逻辑区间重查缓冲，允许登记后缓存被拆分或覆盖。
    struct WriteObserverEntry {
      // 借用目标对象指针，条目本身不增加对象引用。
      Onode* onode;
      // 写中缓冲在对象内的起始字节。
      uint32_t offset;
      // 复查范围的字节数，完成时还需匹配所属事务。
      uint32_t length;
      // 登记时保存范围快照，避免依赖原缓冲的生命周期。
      WriteObserverEntry(Onode* _o, uint32_t off, uint32_t len)
	: onode(_o), offset(off), length(len) {
      }
    };
    // 写中范围节点使用写入内存池，收尾可直接交换整张表。
    using write_list_t = mempool::bluestore_writing::list<WriteObserverEntry>;
    // 待处理的缓存观察项，允许同一对象出现多个区间。
    write_list_t writings;
    // 首次登记后保持为真，使空表能表示收尾已接管。
    bool were_writings = false;

    // 返回假时调用方应当场丢弃免缓存项或把其余项转为干净状态。
    bool add_writing(Onode* o, uint32_t off, uint32_t len);
    // 取走已登记区间，逐个通知对象结束仍属于本事务的缓存写。
    void finish_writing();

    // 绑定集合与排序器，以自身作为前置设备操作的完成上下文。
    explicit TransContext(CephContext* cct, BlueStore::Collection* c, OpSequencer* o,
      std::list<Context*>* on_commits)
      : ch(c),
      osr(o),
      ioc(cct, this),
      start(ceph::mono_clock::now()) {
      // 第一段状态耗时从事务创建时开始计算。
      last_stamp = start;
      // 允许没有提交回调，提供列表时直接接管其中全部项。
      if (on_commits) {
	oncommits.swap(*on_commits);
      }
    }
    // 正常路径在按序出队后销毁上下文。
    ~TransContext() {
#ifdef WITH_BLKIN
      if (trace) {
	trace.event("txc destruct");
      }
#endif
      // 释放内存中的延迟记录，持久化键另由同步批次清理。
      delete deferred_txn;
    }

    // 登记需要重编码的对象，重复修改只需写出最终版本。
    inline void write_onode(OnodeRef& o) {
      onodes.insert(o);
    }
    // 保留共享引用表到编码阶段，同一共享项只登记一次。
    inline void write_shared_blob(const SharedBlobRef& sb) {
      shared_blobs.insert(sb);
    }
    // 解除共享后撤销待编码项，避免再访问已拆除的共享引用表。
    inline void unshare_blob(SharedBlobRef sb) {
      shared_blobs.erase(sb);
    }

    // 对象内容虽变但无需重写元数据时，仍纳入提交等待计数。
    /// note we logically modified object (when onode itself is unmodified)
    inline void note_modified_object(OnodeRef& o) {
      // onode itself isn't written, though
      modified_objects.insert(o);
    }
    // 删除对象后保留在途引用，同时撤销此前安排的元数据写回。
    inline void note_removed_object(OnodeRef& o) {
      modified_objects.insert(o);
      // 防止编码阶段把已删除的对象键重新写入。
      onodes.erase(o);
    }

    // 前置设备操作完成后交回事务状态机，仍需按集合顺序推进 KV。
    void aio_finish(BlueStore* store) override {
      store->txc_aio_finish(this);
    }
  private:
    // 构造即处于准备阶段，尚未发起设备写或提交 KV。
    state_t state = STATE_PREPARE;
  };
  // 延迟批次使用独立挂钩串起事务，数据被后写覆盖的事务仍要完成清理。
  typedef boost::intrusive::list<
    TransContext,
    boost::intrusive::member_hook<
    TransContext,
    boost::intrusive::list_member_hook<>,
    &TransContext::deferred_queue_item> > deferred_queue_t;

  // 同一排序器将多笔延迟写合并为一批设备操作。
  struct DeferredBatch final : public AioContext {
    // 借用批次所属排序器，批内事务持有其引用。
    OpSequencer* osr;
    // 每段只保留最后覆盖该物理区间的数据及其来源。
    struct deferred_io {
      // 缓冲长度就是该段从映射键开始覆盖的字节数。
      ceph::buffer::list bl;    ///< data
      // 来源延迟记录的序号，旧段拆分后两侧仍沿用原序号。
      uint64_t seq;     ///< deferred transaction seq
    };
    // 按设备字节偏移排序的互不重叠片段，提交时可串接相邻段。
    std::map<uint64_t, deferred_io> iomap; ///< map of ios in this batch
    // 保留批内全部事务，以便逐笔移除重放键并完成收尾。
    deferred_queue_t txcs;           ///< txcs in this batch
    // 汇集这批设备写，完成时回调批次而非单个事务。
    IOContext ioc;                   ///< our aios
#if defined(DEBUG_DEFERRED)
    /// bytes of pending io for each deferred seq (may be 0)
    std::map<uint64_t, int> seq_bytes;
    void _audit(CephContext* cct);
#endif
    // 从尚未提交的映射裁去指定物理范围，保留未重叠的前后缀。
    void _discard(CephContext* cct, uint64_t offset, uint64_t length);

    // 把批次自身登记为设备完成事件的接收者。
    DeferredBatch(CephContext* cct, OpSequencer* osr)
      : osr(osr), ioc(cct, this) {
    }

    // 在排序器延迟锁下消耗迭代器中的指定字节，覆盖批内同址旧写。
    /// prepare a write
    void prepare_write(CephContext* cct,
      uint64_t seq, uint64_t offset, uint64_t length,
      ceph::buffer::list::const_iterator& p);

    // 通知排序器腾出运行槽，完成批次还要等待稳定和重放记录清理。
    void aio_finish(BlueStore* store) override {
      store->_deferred_aio_finish(osr);
    }
  };

  // 在同一集合内约束 KV 提交与资源回收顺序，允许设备乱序完成。
  class OpSequencer : public RefCountedObject {
  public:
    // 保护队列结构、队首推进以及追加提交回调与移交之间的互斥。
    ceph::mutex qlock = ceph::make_mutex("BlueStore::OpSequencer::qlock");
    // 提交进度和队列缩短共用此条件变量，等待者须复查各自谓词。
    ceph::condition_variable qcond;
    // 通过事务内嵌挂钩维持入队顺序，不复制事务上下文。
    typedef boost::intrusive::list<
      TransContext,
      boost::intrusive::member_hook<
      TransContext,
      boost::intrusive::list_member_hook<>,
      &TransContext::sequencer_item> > q_list_t;
    // 队首决定可释放的连续前缀，队尾用于判断提交进度。
    q_list_t q;  ///< transactions

    // 让整个排序器进入存储实例的延迟调度队列。
    boost::intrusive::list_member_hook<> deferred_osr_queue_item;

    // 已交给设备路径的唯一批次，完成回调将此槽清空。
    DeferredBatch* deferred_running = nullptr;
    // 等待提交的合并批次，前一批运行期间仍能接收新写。
    DeferredBatch* deferred_pending = nullptr;

    // 保护本排序器的两个批次槽和待提交映射，转为运行后解锁再发设备写。
    ceph::mutex deferred_lock = ceph::make_mutex("BlueStore::OpSequencer::deferred_lock");

    // 借用所属存储实例以访问其上下文。
    BlueStore* store;
    // 记录集合标识，集合移除后仍可按此识别排序器。
    coll_t cid;

    // 统计带有尚待稳定前置写的事务，阻止后续事务提前走直接提交路径。
    std::atomic_int txc_with_unstable_io = { 0 };  ///< num txcs with unstable io

    // 已交同步线程串行提交的事务数，非零时后继不能越过它们。
    std::atomic_int kv_committing_serially = { 0 };

    // 记录等待 KV 提交的线程数，提交路径据此决定是否唤醒。
    std::atomic_int kv_submitted_waiters = { 0 };

    // 集合移除时标记排序器进入待清理集合，仍可能留有在途事务。
    std::atomic_bool zombie = { false };    ///< in zombie_osr std::set (collection going away)

    // 创建时分配的排序器标识，生命周期内保持不变。
    const uint32_t sequencer_id;

    // 返回排序器自身的编号，同队列的多笔事务共享该值。
    uint32_t get_sequencer_id() const {
      return sequencer_id;
    }

    // 在解析对象操作前先占据队尾，固定本批事务的相对顺序。
    void queue_new(TransContext* txc) {
      // 与完成出队和等待者检查队尾使用同一把锁。
      std::lock_guard l(qlock);
      q.push_back(*txc);
    }
    // 仅撤下准备失败的队尾事务，上层负责销毁上下文。
    void undo_queue(TransContext* txc) {
      // 持锁核对身份再弹出，避免误删后来入队的事务。
      std::lock_guard l(qlock);
      // 若失败项已不在队尾，此撤销方式不再成立。
      ceph_assert(&q.back() == txc);
      q.pop_back();
    }

    // 等到整个队列清空，包含延迟写的最终收尾。
    void drain() {
      // 等待期间让出队列锁，唤醒后重新持锁检查队列。
      std::unique_lock l(qlock);
      // 其他进度通知也会唤醒这里，只有空队列才退出。
      while (!q.empty())
	qcond.wait(l);
    }

    // 调用者保证目标仍在队列中，只等它前面的事务全部出队。
    void drain_preceding(TransContext* txc) {
      // 与完成路径摘除队首互斥，阻塞时由条件变量释放锁。
      std::unique_lock l(qlock);
      // 目标成为队首即可继续，等待它自身完成会阻塞当前操作。
      while (&q.front() != txc)
	qcond.wait(l);
    }

    // 在非空队列上利用按序提交的约束，以队尾代表全部在途事务。
    bool _is_all_kv_submitted() {
      // caller must hold qlock & q.empty() must not empty
      // 调用方持队列锁并先排除空队列，才能安全取得尾项。
      ceph_assert(!q.empty());
      TransContext* txc = &q.back();
      // 到达提交阶段即可满足条件，无需等待 KV 同步或延迟写清理。
      if (txc->get_state() >= TransContext::STATE_KV_SUBMITTED) {
	return true;
      }
      return false;
    }

    // 等待当前队列的 KV 提交进度，不要求事务已出队。
    void flush() {
      bool res;
      // 持锁登记等待者并检查队尾，配合提交路径的条件通知。
      std::unique_lock l(qlock);
      // 让推进提交的线程知道需要唤醒等待者。
      ++kv_submitted_waiters;
      do {
        // 每轮等待最多一秒，阻塞时释放队列锁，返回前重新持锁。
        res = qcond.wait_for(l, std::chrono::seconds(1), [&]() {
          // 队列已空或最新尾项已提交均可结束等待。
          return q.empty() || _is_all_kv_submitted();
        });
        // 超时只记录等待过久，下一轮继续检查，不能当作提交成功。
        if (!res) {
          lgeneric_subdout(store->cct, bluestore, 1) << "flush() timed out after 1s" << dendl;
        }
      } while (!res);
      // 满足条件后撤销本线程的等待登记。
      --kv_submitted_waiters;
    }

    // 当前操作本身占据队尾时，只等待排在它之前的 KV 提交。
    void flush_all_but_last() {
      bool res;
      // 持锁检查队列长度和倒数第二项，避免出队使迭代器失效。
      std::unique_lock l(qlock);
      // 调用时至少有当前操作自身这一项。
      ceph_assert(q.size() >= 1);
      // 将本次等待计入提交路径需要通知的人数。
      ++kv_submitted_waiters;
      do {
        // 每次定时等待都重新定位目标，睡眠期间允许前序事务退出。
        res = qcond.wait_for(l, std::chrono::seconds(1), [&]() {
          // 至多剩下尾项时已经没有需要等待的前序事务。
          if (q.size() <= 1) {
            return true;
          }
          // 逆向跳过当前尾项，检查最后一笔前序事务。
          auto it = q.rbegin();
          it++;
          // 前序已提交即可继续，不必等它移交提交回调。
          return it->get_state() >= TransContext::STATE_KV_SUBMITTED;
        });
        // 一秒超时后继续等待，调用方不会收到超时错误。
        if (!res) {
          lgeneric_subdout(store->cct, bluestore, 1) << "flush_all_but_last() timeouted after 1s" << dendl;
        }
      } while (!res);
      // 返回前撤销本次提交等待登记。
      --kv_submitted_waiters;
    }

    // 已达到 KV 完成条件时返回真且不接管回调，否则登记回调并返回假。
    bool flush_commit(Context* c) {
      // 与提交完成路径共用队列锁，避免检查后恰好错过回调移交。
      std::lock_guard l(qlock);
      // 空队列没有需要追踪的事务。
      if (q.empty()) {
	return true;
      }
      // 按序提交使当前尾项足以代表调用时已有的事务。
      TransContext* txc = &q.back();
      // 即使还有延迟数据待写，KV 完成后也无需再追加通知。
      if (txc->get_state() >= TransContext::STATE_KV_DONE) {
	return true;
      }
      // 将回调交给尾项，提交完成时由集合回调队列或通用完成线程接收。
      txc->oncommits.push_back(c);
      return false;
    }
  private:
    FRIEND_MAKE_REF(OpSequencer);
    // 通过引用计数工厂创建排序器，绑定存储实例、编号和集合。
    OpSequencer(BlueStore* store, uint32_t sequencer_id, const coll_t& c)
      : RefCountedObject(store->cct),
      store(store), cid(c), sequencer_id(sequencer_id) {
    }
    // 释放最后一份引用时不应再有挂链事务。
    ~OpSequencer() {
      ceph_assert(q.empty());
    }
  };

  // 侵入式智能指针取得排序器时增加其自身引用计数。
  inline void intrusive_ptr_add_ref(OpSequencer *o) { o->get(); }
  // 引用释放交给基类计数，最后一份引用决定销毁时机。
  inline void intrusive_ptr_release(OpSequencer *o) { o->put(); }

  // 全局延迟调度按排序器挂链，每个排序器内部另行维护批次。
  struct deferred_osr_queue_t : public
    boost::intrusive::list<
    OpSequencer,
    boost::intrusive::member_hook<
    OpSequencer,
    boost::intrusive::list_member_hook<>,
    &OpSequencer::deferred_osr_queue_item> > {
  };

  // 汇集一次对象写的策略、待分配数据和被替换映射，供分配与收尾阶段消费。
  struct WriteContext {
    // 决定完成后是否保留缓存，关闭时仍会暂存写中数据。
    bool buffered = false;          ///< buffered write
    // 控制是否按压缩策略规划写入，实际压缩结果逐项决定。
    bool compress = false;          ///< compressed write
    // 分配阶段用此引擎尝试压缩，空引用会跳过压缩尝试。
    CompressorRef compressor;       ///< effective compression engine
    // 允许的压缩后大小与原大小之比，用于计算接受上限。
    double crr = 0.0;               ///< compression required ratio
    // 为新 Blob 选择的校验算法编号。
    uint8_t csum_type = 0;          ///< checksum type for new blobs
    // 目标校验块字节数的以二为底的指数，实际粒度还受对齐限制。
    unsigned csum_order = 0;        ///< target checksum chunk order
    // 规划大写分段时使用的目标 Blob 字节上限。
    uint64_t target_blob_size = 0;  ///< target (max) blob size

    // 被替换的旧映射，估算残片收益后由写收尾清空。
    old_extent_map_t old_extents;       ///< must deref these blobs
    // 待额外读回重写的逻辑区间，可与压缩回收候选取并集。
    interval_set<uint64_t> extents_to_gc;      ///< extents for garbage collection

    // 从零开始且覆盖原对象全长时置位，可跳过部分复用尝试。
    bool full_write = false;        /// < whether full object is overwritten

    // 同时保留原始请求与补齐后的布局，避免把填充字节映射给对象。
    struct write_item {
      // 原始数据在对象内的起始字节。
      uint64_t logical_offset;      ///< write logical offset
      // 持有新建或复用的 Blob 到分配和映射完成。
      BlobRef b;
      // 压缩前计划分配的字节长度，可能大于实际写入的数据量。
      uint64_t blob_length;
      // 补齐后数据在 Blob 内的起始字节。
      uint64_t b_off;
      // 未压缩的写缓冲，可含首尾填充，缓存原数据时要剔除填充。
      ceph::buffer::list bl;
      // 原数据在 Blob 内的偏移，与补齐起点之差就是前置填充量。
      uint64_t b_off0; ///< original offset in a blob prior to padding
      // 原始逻辑长度，用于建立映射并检查分配单元冲突。
      uint64_t length0; ///< original data length prior to padding

      // 要求为未压缩 Blob 标记本次写之外的未用前后缀。
      bool mark_unused;
      // 区分新建布局和向已有 Blob 补充分配。
      bool new_blob; ///< whether new blob was created

      // 压缩结果满足大小要求后才置位，与请求允许压缩分开判断。
      bool compressed = false;
      // 包括压缩头及分配对齐填充的实际写出缓冲。
      ceph::buffer::list compressed_bl;
      // 包含压缩头但排除末尾对齐填充的有效字节数。
      size_t compressed_len = 0;

      // 捕获本次写的两套偏移和缓冲引用，压缩结果留到分配阶段填入。
      inline write_item(uint64_t logical_offs,
			BlobRef b,
			uint64_t blob_len,
			uint64_t o,
			ceph::buffer::list& bl,
			uint64_t o0,
			uint64_t l0,
			bool _mark_unused,
			bool _new_blob) :
	logical_offset(logical_offs),
	b(b),
	blob_length(blob_len),
	b_off(o),
	bl(bl),
	b_off0(o0),
	length0(l0),
	mark_unused(_mark_unused),
	new_blob(_new_blob) {}

    };
    // 按规划顺序保存待分配项，后续复用判断也会遍历这些项。
    std::vector<write_item> writes;                 ///< blobs we're writing

    // 回收重写只继承部分策略，不复制原写列表、压缩引擎或要求比例。
    /// partial clone of the context
    void fork(const WriteContext& other) {
      // 继承缓存和压缩开关以及目标大小，回收范围独立规划。
      buffered = other.buffered;
      compress = other.compress;
      target_blob_size = other.target_blob_size;
      // 沿用原写的校验算法与目标粒度。
      csum_type = other.csum_type;
      csum_order = other.csum_order;
    }
    // 追加一项待分配写，调用时同时提供补齐布局和原始逻辑范围。
    inline void write(uint64_t loffs,
		      BlobRef b,
		      uint64_t blob_len,
		      uint64_t o,
		      ceph::buffer::list& bl,
		      uint64_t o0,
		      uint64_t len0,
		      bool _mark_unused,
		      bool _new_blob) {
      // 直接在计划末尾构造条目，此处尚未申请设备空间。
      writes.emplace_back(loffs, b, blob_len,
	o, bl, o0, len0, _mark_unused, _new_blob);
    }
    // 用对齐后的逻辑半开区间检查同一 Blob 的待写单元是否重叠。
    /// Checks for writes to the same pextent within a blob
    bool has_conflict(
      BlobRef b,
      uint64_t loffs,
      uint64_t loffs_end,
      uint64_t min_alloc_size);
  };
  // 对象元数据缓存分片负责淘汰与计数，按对象标识查找由集合索引负责。
  /// A Generic onode Cache Shard
  struct OnodeCacheShard : public BlueStore::CacheShard {
    std::array<std::pair<ghobject_t, ceph::mono_clock::time_point>, 64> dumped_onodes;

  public:
    // 初始化分片共用的锁和年龄统计结构。
    OnodeCacheShard(CephContext* cct) : BlueStore::CacheShard(cct) {}
    // 返回新分片，当前对象缓存统一使用最近最少使用策略。
    static OnodeCacheShard* create(CephContext* cct, std::string type,
      PerfCounters* logger);

    //The following methods prefixed with '_' to be called under
    // Shard's lock
    // 在分片锁内登记对象，正级别优先放在热端。
    virtual void _add(Onode* o, int level) = 0;
    // 在分片锁内撤销缓存标志和分片记账。
    virtual void _rm(Onode* o) = 0;
    // 集合拆分持有两端锁并固定对象时，转移它所属的分片。
    virtual void _move_pinned(OnodeCacheShard* to, Onode* o) = 0;

    // 内部取锁并复查分片和固定引用，决定是否重新进入淘汰链。
    virtual void maybe_unpin(Onode* o) = 0;
    // 将本分片总数和未入链数量累加到调用方的计数中。
    virtual void add_stats(uint64_t* onodes, uint64_t* pinned_onodes) = 0;
    // 按分片总数判空，仅有固定对象时仍属于非空。
    bool empty() {
      return _get_num() == 0;
    }
  };
  
  // 保存大写中一段可原位延迟覆盖的试算结果，头尾两段分别检查。
  struct BigDeferredWriteContext {
    // 这段原始请求在对象中的起始字节，补读不会改变它。
    uint64_t off = 0;     // original logical offset
    // 向前对齐后的 Blob 内字节偏移，供校验和物理映射使用。
    uint32_t b_off = 0;   // blob relative offset
    // 本 Blob 承接的原始请求字节数，调用方据此计算剩余量。
    uint32_t used = 0;
    // 首块中请求起点之前需补读的字节数。
    uint64_t head_read = 0;
    // 尾块中请求终点之后需补读的字节数。
    uint64_t tail_read = 0;
    // 预检成功后保留目标引用，直到生成延迟操作。
    BlobRef blob_ref;
    // Blob 在对象逻辑空间的起点，供还原原请求的相对偏移。
    uint64_t blob_start = 0;
    // 保存映射出的设备区间，全部检查通过后才转给延迟写操作。
    PExtentVector res_extents;

    // 计算含两端补读的实际覆盖字节数，用于比较阈值和映射设备段。
    inline uint64_t blob_aligned_len() const {
      return used + head_read + tail_read;
    }

    // 检查可变性、补齐长度与已有分配，成功也可能只覆盖请求前部。
    bool can_defer(bluestore::extent_map_t::iterator ep,
      uint64_t prefer_deferred_size,
      uint64_t block_size,
      uint64_t offset,
      uint64_t l);
    // 生成物理写段，返回假时调用方应放弃本轮已收集的结果。
    bool apply_defer();
  };
}

#endif