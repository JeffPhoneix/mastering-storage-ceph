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

#ifndef CEPH_OSD_BLUESTORE_BLUESTORE_OBJECTS_H
#define CEPH_OSD_BLUESTORE_BLUESTORE_OBJECTS_H

#include "BlueStore_fwd.h"

/*
 * extent map blob encoding
 *
 * we use the low bits of the blobid field to indicate some common scenarios
 * and spanning vs local ids.  See ExtentMap::{encode,decode}_some().
 */
// 连续映射省去与上一段末尾之间的间隔。
#define BLOBID_FLAG_CONTIGUOUS 0x1  // this extent starts at end of previous
// 起点在 Blob 首字节时省去内部偏移。
#define BLOBID_FLAG_ZEROOFFSET 0x2  // blob_offset is 0
// 与前一段等长时沿用解码器保存的长度。
#define BLOBID_FLAG_SAMELENGTH 0x4  // length matches previous extent
// 置位后高位编号索引对象的跨分片表，编号零也有效。
#define BLOBID_FLAG_SPANNING   0x8  // has spanning blob id
// 高位存编号，低四位保留给上述编码标志。
#define BLOBID_SHIFT_BITS        4

namespace bluestore {

/*
 * object name key structure
 *
 * encoded u8: shard + 2^7 (so that it sorts properly)
 * encoded u64: poolid + 2^63 (so that it sorts properly)
 * encoded u32: hash (bit reversed)
 *
 * escaped string: namespace
 *
 * escaped string: key or object name
 * 1 char: '<', '=', or '>'.  if =, then object key == object name, and
 *         we are done.  otherwise, we are followed by the object name.
 * escaped string: object name (unless '=' above)
 *
 * encoded u64: snap
 * encoded u64: generation
 * 'o'
 */
  // 同一对象前缀下用此后缀定位 Onode 主记录。
  static constexpr char ONODE_KEY_SUFFIX = 'o';

/*
 * extent shard key
 *
 * object prefix key
 * u32
 * 'x'
 */
  // 分片键以对象前缀和逻辑起始字节定位，末字节区别于主记录。
  static constexpr char EXTENT_SHARD_KEY_SUFFIX = 'x';

  struct printer {
    static constexpr uint16_t PTR = 1;   // pointer to Blob
    static constexpr uint16_t NICK = 2;  // a nickname of this Blob
    static constexpr uint16_t DISK = 4;  // disk allocations of Blob
    static constexpr uint16_t SDISK = 8; // shortened version of disk allocaitons
    static constexpr uint16_t USE = 16;  // use tracker
    static constexpr uint16_t SUSE = 32; // shortened use tracker
    static constexpr uint16_t CHK = 64;  // checksum, full dump
    static constexpr uint16_t SCHK = 128; // only base checksum info
    static constexpr uint16_t BUF = 256;  // print Blob's buffers (takes cache lock)
    static constexpr uint16_t SBUF = 512; // short print Blob's buffers (takes cache lock)
    static constexpr uint16_t ATTRS = 1024; // print attrs in onode
    static constexpr uint16_t JUSTID = 2048; // used to suppress printing length, spanning and shared blob
  };

  // 按对象内的跨分片编号持有 Blob，供各分片解码时复用。
  typedef mempool::bluestore_cache_meta::map<int, BlobRef> blob_map_t;
  /// a logical extent, pointing to (some portion of) a blob
  // 索引链接嵌在映射节点内，摘链后仍须销毁节点。
  typedef boost::intrusive::set_base_hook<boost::intrusive::optimize_size<true> > ExtentBase; //making an alias to avoid build warnings

  // 将对象的一段逻辑字节映射到一个 Blob 内的等长区间。
  struct Extent : public ExtentBase {
    MEMPOOL_CLASS_HELPERS();

    // 对象内的起始字节，也是有序索引的唯一比较键。
    uint32_t logical_offset = 0;      ///< logical offset
    // 相对 Blob 逻辑起点的字节数，压缩时按解压后的数据计算。
    uint32_t blob_offset = 0;         ///< blob offset
    // 只计本段映射覆盖的字节，可能短于整个 Blob。
    uint32_t length = 0;              ///< length
    // 持有底层描述符，映射拆分后两段可指向同一实例。
    BlobRef  blob;                    ///< the blob with our data

    /// ctor for lookup only
    // 只构造查找键，不关联缓存计数。
    explicit Extent(uint32_t lo) : ExtentBase(), logical_offset(lo) {}
    /// ctor for delayed initialization (see decode_some())
    // 解码器先取得空节点，读完编号后再绑定 Blob。
    explicit Extent() : ExtentBase() {
    }
    /// ctor for general usage
    // 用对象偏移、Blob 内偏移和字节长度构造实际映射。
    Extent(uint32_t lo, uint32_t o, uint32_t l, BlobRef& b)
      : ExtentBase(),
      logical_offset(lo), blob_offset(o), length(l) {
      // 绑定时将新映射计入所属缓存分片。
      assign_blob(b);
    }
    // 仅已绑定的节点需要归还映射计数。
    ~Extent();
    struct printer : public bluestore::printer {
      const Extent& ext;
      uint16_t mode;
      printer(const Extent& ext, uint16_t mode)
	:ext(ext), mode(mode) {
      }
    };
    friend std::ostream& operator<<(std::ostream& out, const printer& p);
    printer print(uint16_t mode) const {
      return printer(*this, mode);
    }

    void dump(ceph::Formatter* f) const;

    // 首次绑定要求原引用为空，逻辑使用量另由调用者维护。
    void assign_blob(const BlobRef& b);

    // comparators for intrusive_set
    // 按对象偏移升序排列，便于查找右邻。
    friend bool operator<(const Extent& a, const Extent& b) {
      return a.logical_offset < b.logical_offset;
    }
    // 反向比较仍只看对象内起点。
    friend bool operator>(const Extent& a, const Extent& b) {
      return a.logical_offset > b.logical_offset;
    }
    // 起点相同即视为同一索引键，不比较长度和数据。
    friend bool operator==(const Extent& a, const Extent& b) {
      return a.logical_offset == b.logical_offset;
    }

    // 由当前映射反推整个 Blob 在对象坐标中的起点。
    uint32_t blob_start() const {
      return logical_offset - blob_offset;
    }

    // 用 Blob 的完整逻辑长度计算排他末端。
    uint32_t blob_end() const;

    // 返回当前映射之后的第一个字节位置。
    uint32_t logical_end() const {
      return logical_offset + length;
    }

    // return true if any piece of the blob is out of
    // the given range [o, o + l].
    // 任一侧越界都需考虑拆分或登记跨片编号，贴边仍在范围内。
    bool blob_escapes_range(uint32_t o, uint32_t l) const {
      return blob_start() < o || blob_end() > o + l;
    }
  };

  std::ostream& operator<<(std::ostream& out, const Extent& e);

  // 每个对象按逻辑起点索引已载入的映射。
  typedef boost::intrusive::set<Extent> extent_map_t;

  // 集合内按对象名缓存元数据，允许暂存逻辑上不存在的节点。
  struct OnodeSpace {
    // 同一分片锁协调名字表与可淘汰队列的变化。
    bluestore::OnodeCacheShard* cache;

  private:
    /// forward lookups
    // 表项持有强引用，查找者另取引用后才能离锁使用。
    mempool::bluestore_cache_meta::unordered_map<ghobject_t, OnodeRef> onode_map;

    // 集合迁移需同时调整源和目标的名字表。
    friend struct Collection;         // for split_cache()
    // 释放引用时可能触发缓存解除固定。
    friend struct Onode;              // for put()
    // 淘汰路径在分片锁内摘除对应名字。
    friend struct LruOnodeCacheShard; // for _remove()
    // 调用方负责持锁和缓存记账，这里只撤销表引用。
    void _remove(const ghobject_t& oid);
  public:
    // 借用所属元数据分片，名字索引由集合独享。
    OnodeSpace(bluestore::OnodeCacheShard* c) : cache(c) {}
    // 析构前先从缓存撤销所有登记。
    ~OnodeSpace() {
      clear();
    }

    // 并发装入同名对象时必须使用返回的胜出节点。
    OnodeRef add_onode(const ghobject_t& oid, OnodeRef& o);
    // 返回空引用仅表示未缓存，命中后仍需检查 exists。
    OnodeRef lookup(const ghobject_t& o);
    // 将原节点移到新名，调用者须保留写回的旧名占位，防止提交前按旧键重新装入。
    void rename(OnodeRef& o, const ghobject_t& old_oid,
      const ghobject_t& new_oid,
      const mempool::bluestore_cache_meta::string& new_okey);
    // 清理缓存登记和名字引用，不修改数据库。
    void clear();
    // 在分片锁内判断名字表是否为空。
    bool empty();

    template <int LogLevelV>
    void dump(CephContext* cct);

    /// return true if f true for any item
    // 持锁借出节点给谓词，首次匹配立即停止。
    bool map_any(std::function<bool(Onode*)> f);
  };

  std::ostream& operator<<(std::ostream& out, const bluestore::SharedBlob& sb);

  /// a lookup table of SharedBlobs
  // 集合按共享编号查找活跃实例，表本身不延长实例寿命。
  struct SharedBlobSet {
    /// protect lookup, insertion, removal
    // 查找并取得引用与最后一次释放时的核验共用此锁。
    ceph::mutex lock = ceph::make_mutex("BlueStore::SharedBlobSet::lock");

    // we use a bare pointer because we don't want to affect the ref
    // count
    // 裸指针可能正等待移除，查找时须核对引用数。
    mempool::bluestore_cache_meta::unordered_map<uint64_t, SharedBlob*> sb_map;

    // 编号缺失或引用已经归零时返回空。
    SharedBlobRef lookup(uint64_t sbid);

    // 登记编号并同步实例所属集合。
    void add(Collection* coll, SharedBlob* sb);

    // 可要求引用仍为零，且只摘除仍指向本实例的表项。
    bool remove(SharedBlob* sb, bool verify_nref_is_zero = false);

    // 在登记和移除互斥的时刻检查是否还有共享记录。
    bool empty() {
      std::lock_guard l(lock);
      return sb_map.empty();
    }
    template <int LogLevelV>
    void dump(CephContext * cct) {
      std::lock_guard l(lock);
      for (auto& i : sb_map) {
	lgeneric_subdout(cct, bluestore, LogLevelV) << i.first << " : " << *i.second << dendl;
      }
    }
  };

  // 记录覆盖掉的逻辑片段和本地引用归零后交给上层核算的物理段。
  struct OldExtent {
    // 将旧映射串入写上下文的待处理列表。
    boost::intrusive::list_member_hook<> old_extent_item;
    // 保留原偏移与 Blob 引用，供后续核算共享和压缩空间。
    Extent e;
    // 本地释放的物理区间还可能被其他克隆引用。
    PExtentVector r;
    // 标记本次扣减是否用尽整个 Blob，避免重复扣除压缩载荷。
    bool blob_empty; // flag to track the last removed extent that makes blob
    // empty - required to update compression stat properly
    // 先保存旧映射，扣减后才能判定是否为最后一段。
    OldExtent(uint32_t lo, uint32_t o, uint32_t l, BlobRef& b)
      : e(lo, o, l, b), blob_empty(false) {
    }
    // 创建记录时即扣除 Blob 内相应字节的逻辑引用。
    static OldExtent* create(CollectionRef c,
      uint32_t lo,
      uint32_t o,
      uint32_t l,
      BlobRef& b);
  };

  // 侵入式列表串联一次覆盖产生的旧片段，由消费方回收节点。
  typedef boost::intrusive::list<
      OldExtent,
      boost::intrusive::member_hook<
        OldExtent,
    boost::intrusive::list_member_hook<>,
    &OldExtent::old_extent_item> > old_extent_map_t;

  // 将集合的事务顺序、对象缓存和存储池策略关联起来。
  struct Collection : public ObjectStore::CollectionImpl {
    // 所属存储实例提供 KV、分配粒度和运行配置。
    BlueStore* store;
    // 集合事务按此队列推进，等待提交时检查队尾状态。
    OpSequencerRef osr;
    // 对象数据缓冲使用的分片，和元数据缓存分别加锁。
    BlueStore::BufferCacheShard* cache;       ///< our cache shard
    // 持久化的集合信息，其中 bits 决定 PG 匹配位数。
    bluestore_cnode_t cnode;
    // 读路径可共享集合锁，创建及修改对象时需排他持有。
    ceph::shared_mutex lock =
      ceph::make_shared_mutex("BlueStore::Collection::lock", true, false);

    // 集合的逻辑存在性与集合句柄的引用寿命分开维护。
    bool exists;

    // 已打开的共享记录按编号复用，引用表可以延迟加载。
    SharedBlobSet shared_blob_set;      ///< open SharedBlobs

    // cache onodes on a per-collection basis to avoid lock
    // contention.
    // 只索引本集合的对象名，分裂时按目标 PG 迁移。
    OnodeSpace onode_space;

    //pool options
    // 保存池级选项，下面的可选值区分未配置和显式覆盖。
    pool_opts_t pool_opts;
    // 指定池选用的压缩算法。
    std::optional<int> compression_algorithm;
    // 决定写入时采用的压缩策略。
    std::optional<int> compression_mode;
    // 指定新数据使用的校验类型。
    std::optional<int> csum_type;
    // 压缩 Blob 的池级最小目标字节数。
    std::optional<int64_t> comp_min_blob_size;
    // 池级压缩上限以字节计，也参与新对象分段大小选择。
    std::optional<int64_t> comp_max_blob_size;
    // 压缩结果相对原始长度需达到的比例要求。
    std::optional<double> compression_req_ratio;

    // 可选的回调队列，未设置时由存储实例的 finisher 接收通知。
    ContextQueue* commit_queue;
    // 按需创建并复用写入压缩估算器。
    std::unique_ptr<BlueStore::Estimator> estimator;

    // 累加实际读路径采样的碎片分值。
    std::atomic<uint64_t> runtime_frag_count{ 0 };
    // 记录与运行时碎片分值对应的读样本数。
    std::atomic<uint64_t> runtime_read_samples{ 0 };
    // 累计按对象映射估算的布局碎片分值。
    std::atomic<uint64_t> static_frag_score{ 0 };
    // 记录参与布局分值统计的对象读取样本数。
    std::atomic<uint64_t> object_read_samples{ 0 };

    // 从名字空间取得元数据分片，迁移后应重新取值。
    OnodeCacheShard* get_onode_cache() const {
      return onode_space.cache;
    }
    // create 允许缺失时返回占位节点，is_createop 允许缓存未命中时跳过查库。
    OnodeRef get_onode(const ghobject_t& oid, bool create, bool is_createop = false);

    // the terminology is confusing here, sorry!
    //
    //  blob_t     shared_blob_t
    //  !shared    unused                -> open
    //  shared     !loaded               -> open + shared
    //  shared     loaded                -> open + shared + loaded
    //
    // i.e.,
    //  open = SharedBlob is instantiated
    //  shared = blob_t shared flag is std::set; SharedBlob is hashed.
    //  loaded = SharedBlob::shared_blob_t is loaded from kv store
    // 根据共享标志关联编号，暂不读取物理引用表。
    void open_shared_blob(uint64_t sbid, BlobRef b);
    // 需要修改共享引用时才从 KV 补齐持久状态。
    void load_shared_blob(SharedBlobRef sb);
    // 首次共享时为原有有效物理区间各登记一次引用。
    void make_blob_shared(uint64_t sbid, BlobRef b);
    // 解除共享后返回原编号，供调用者删除对应的 KV 键。
    uint64_t make_blob_unshared(SharedBlob* sb);

    // 分配归属本集合的 Blob 并增加缓存分片计数。
    inline BlobRef new_blob();

    // 根据集合类型判断对象是否属于当前集合。
    bool contains(const ghobject_t& oid) {
      // 元数据集合只接收特殊池号为负一的对象。
      if (cid.is_meta())
	return oid.hobj.pool == -1;
      spg_t spgid;
      // PG 集合要求哈希前缀与分片号同时匹配。
      if (cid.is_pg(&spgid))
	return
	spgid.pgid.contains(cnode.bits, oid) &&
	oid.shard_id == spgid.shard;
      // 其余集合类型没有匹配规则。
      return false;
    }

    // 返回用于构造分池键的存储池编号。
    int64_t pool() const {
      return cid.pool();
    }

    // 将匹配目标 PG 的缓存对象及其关联状态迁往目标集合。
    void split_cache(Collection* dest);

    // 队列为空或队尾已到 KV_DONE 时返回真并由调用者保留回调，否则队尾接管回调。
    bool flush_commit(Context* c) override;
    // 等到队列为空或队尾达到 KV_SUBMITTED。
    void flush() override;
    // 排除正在构造的队尾事务，只等前序事务提交给 KV。
    void flush_all_but_last();

    // 分别接收元数据与数据缓存分片，初始化集合身份。
    Collection(BlueStore* ns, OnodeCacheShard* oc, BlueStore::BufferCacheShard* bc, coll_t c);
  };
  // 侵入式引用让在用的集合句柄保留集合实例。
  typedef boost::intrusive_ptr<Collection> CollectionRef;

  /// in-memory shared blob state (incl cached buffers)
  // 在多个 Blob 间共享按物理地址记账的引用表。
  struct SharedBlob {
    MEMPOOL_CLASS_HELPERS();

    // 只跟踪内存强引用，与磁盘区间的共享次数无关。
    std::atomic_int nref = {0}; ///< reference count
    // 决定联合体当前保存编号还是持久记录指针。
    bool loaded = false;

    // 保持所属集合存活，迁移时随共享记录换属。
    CollectionRef collection;
    // 两种加载状态共用存储，切换前须保存编号。
    union {
      // 未加载时凭此编号查库，解除共享后置零。
      uint64_t sbid_unloaded;              ///< sbid if persistent isn't loaded
      // 已加载时由当前实例拥有物理引用表。
      bluestore_shared_blob_t *persistent; ///< persistent part of the shared blob if any
    };

    // 构造尚未关联有效共享编号的实例。
    SharedBlob(bluestore::Collection *_coll) : collection(_coll), sbid_unloaded(0) {
    }
    // 按非零编号创建可延迟加载的记录。
    SharedBlob(uint64_t i, bluestore::Collection *_coll);
    // 仅在联合体持有持久记录时释放它。
    ~SharedBlob();

    // 统一两种状态下的编号读取方式。
    uint64_t get_sbid() const {
      return loaded ? persistent->sbid : sbid_unloaded;
    }

    // 复制智能指针时增加内存引用。
    friend void intrusive_ptr_add_ref(SharedBlob *b) { b->get(); }
    // 最后一次释放需与集合索引的查找协调。
    friend void intrusive_ptr_release(SharedBlob *b) { b->put(); }

    void dump(ceph::Formatter* f) const;
    friend std::ostream& operator<<(std::ostream& out, const SharedBlob& sb);

    // 为持有者增加一次实例引用。
    void get() {
      ++nref;
    }
    // 引用归零后复核所属集合及是否被重新引用。
    void put();

    /// get logical references
    // 按磁盘字节偏移和长度增加物理引用。
    void get_ref(uint64_t offset, uint32_t length);

    /// put logical references, and get back any released extents
    // 返回共享引用归零的段，可选地报告解除共享的可能性。
    void put_ref(uint64_t offset, uint32_t length,
		 PExtentVector *r, bool *unshare);
    // 相等性按共享编号判断，与是否已加载无关。
    friend bool operator==(const SharedBlob &l, const SharedBlob &r) {
      return l.get_sbid() == r.get_sbid();
    }
    // 从当前集合获取迁移与销毁时要锁定的数据缓存分片。
    inline BlueStore::BufferCacheShard* get_cache() {
      return collection ? collection->cache : nullptr;
    }
    // 未关联集合时没有可移除的父索引。
    inline bluestore::SharedBlobSet* get_parent() {
      return collection ? &(collection->shared_blob_set) : nullptr;
    }
    // 调用者据此判断能否直接访问持久记录。
    inline bool is_loaded() const {
      return loaded;
    }

  };
  // 共享状态由各持有者共同保活，索引只存裸指针。
  typedef boost::intrusive_ptr<SharedBlob> SharedBlobRef;

  /// in-memory blob metadata and associated cached buffers (if any)
  // 关联物理布局、逻辑使用量和可选的跨对象共享状态。
  struct Blob {
    MEMPOOL_CLASS_HELPERS();

    // 内存引用决定描述符寿命，不能用来判定磁盘空间可否回收。
    std::atomic_int nref = {0};     ///< reference count
    // 非负编号在本对象跨分片表中有效，负值表示局部 Blob。
    int16_t id = -1;                ///< id, for spanning blobs only, >= 0
    // 编码、克隆及迁移各自重置并借用此临时编号去重。
    int16_t last_encoded_id = -1;   ///< (ephemeral) used during encoding only
    // 所属集合决定缓存记账位置。
    CollectionRef collection;

    // 绑定尚未设置的共享状态并确认存在数据缓存。
    void set_shared_blob(SharedBlobRef sb) {
      // 绑定必须提供有效实例且只能执行一次。
      ceph_assert((bool)sb);
      ceph_assert(!shared_blob);
      // 断言表达式中会给共享记录的集合字段赋值。
      ceph_assert(sb->collection = collection);
      // 保存强引用以便后续加载和修改共享表。
      shared_blob = sb;
      ceph_assert(get_cache());
    }
    // 新实例先关联集合，布局由写入或解码路径填充。
    Blob(CollectionRef collection) : collection(collection) {}
  private:
    // 可为空，存在时仍可能只持有共享编号。
    SharedBlobRef shared_blob;      ///< shared blob state (if any)
    // 保存物理段、压缩标志和校验信息。
    mutable bluestore_blob_t blob;  ///< decoded blob metadata
    /// refs from this shard.  ephemeral if id<0, persisted if spanning.
    // 局部引用可从映射重建，跨片时须把计数随 Blob 编码。
    bluestore_blob_use_tracker_t used_in_blob;

  public:

    // 持有 BlobRef 时增加描述符引用。
    friend void intrusive_ptr_add_ref(Blob *b) { b->get(); }
    // 销毁 BlobRef 时交由最后一位持有者回收。
    friend void intrusive_ptr_release(Blob *b) { b->put(); }

    void dump(ceph::Formatter* f) const;
    friend std::ostream& operator<<(std::ostream& out, const Blob &b);
    struct printer : public bluestore::printer {
      const Blob& blob;
      uint16_t mode;
      printer(const Blob& blob, uint16_t mode)
      :blob(blob), mode(mode) {}
    };
    friend std::ostream& operator<<(std::ostream& out, const printer &p);
    printer print(uint16_t mode) const {
      return printer(*this, mode);
    }
    // 只读查看各释放单元的逻辑使用量。
    const bluestore_blob_use_tracker_t& get_blob_use_tracker() const {
      return used_in_blob;
    }
    // 合并布局时直接更新目标计数。
    bluestore_blob_use_tracker_t& dirty_blob_use_tracker() {
      return used_in_blob;
    }

    // 只读借用共享句柄，不额外取得引用。
    const SharedBlobRef& get_shared_blob() const {
      return shared_blob;
    }

    // 供修改共享状态的路径访问句柄本身。
    SharedBlobRef& get_dirty_shared_blob() {
      return shared_blob;
    }

    // 仍有逻辑字节被引用时不能整体释放。
    bool is_referenced() const {
      return used_in_blob.is_not_empty();
    }
    // 返回逻辑引用字节总量，重复引用也计入。
    uint32_t get_referenced_bytes() const {
      return used_in_blob.get_referenced_bytes();
    }

    // 编号零也是合法的跨分片编号。
    bool is_spanning() const {
      return id >= 0;
    }

    // 引用计数和底层布局都支持切分时才能尝试。
    bool can_split() {
      // splitting a BufferSpace writing list is too hard; don't try.
      return used_in_blob.can_split() &&
             get_blob().can_split();
    }

    // 验证同起点候选的布局兼容性，成功时输出来源跨度。
    bool can_merge_blob(const Blob* other, uint32_t& blob_end) const;
    // 合入互补的物理段与计数，返回合并后的逻辑字节长度。
    uint32_t merge_blob(Blob* blob_to_dissolve);

    // 切点还须同时满足计数单元和底层布局的边界要求。
    bool can_split_at(uint32_t blob_offset) const {
      return used_in_blob.can_split_at(blob_offset) &&
             get_blob().can_split_at(blob_offset);
    }

    // 成功时可能缩短输出长度并扩展当前布局，调用方须使用回写值。
    bool can_reuse_blob(uint32_t min_alloc_size,
			uint32_t target_blob_size,
			uint32_t b_offset,
			uint32_t *length0);

    // 将当前布局与共享句柄复制给目标，引用计数由克隆路径另建。
    void dup(Blob& o) {
      o.set_shared_blob(shared_blob);
      o.blob = blob;
    }

    // 同步扩展 Blob 和引用表到新的逻辑字节长度。
    inline void add_tail(uint32_t new_blob_size,
                         uint32_t min_release_size) {
      // 末端必须落在最小释放单元边界。
      ceph_assert(p2phase(new_blob_size, min_release_size) == 0);
      dirty_blob().add_tail(new_blob_size);
      // 按相同容量追加引用计数，避免新尾部无计数可用。
      used_in_blob.add_tail(new_blob_size, min_release_size);
    }

    // 从来源整体复制布局，可选择是否继承逻辑计数。
    void dup(const Blob& from, bool copy_used_in_blob);
    // 按释放粒度补齐物理映射，仅对请求字节增加逻辑使用量。
    void copy_from(const Blob& from,
		   uint32_t min_release_size, uint32_t start, uint32_t len);
    // 区分可能重复的两端单元和中间待复制区间。
    void copy_extents(const Blob& from, uint32_t start,
		      uint32_t pre_len, uint32_t main_len, uint32_t post_len);
    // 目标区间须为空洞，复制后登记新增的共享物理引用。
    void copy_extents_over_empty(const Blob& from, uint32_t start, uint32_t len);

    // 只读访问已解码的布局。
    inline const bluestore_blob_t& get_blob() const {
      return blob;
    }
    // 返回可修改布局，调用者另行标记受影响的映射分片。
    inline bluestore_blob_t& dirty_blob() {
      return blob;
    }

    /// get logical references
    // 按 Blob 内逻辑字节区间累加使用量。
    void get_ref(bluestore::Collection *coll, uint32_t offset, uint32_t length);
    /// put logical references, and get back any released extents
    // 覆写输出向量，报告释放后布局是否已空。
    bool put_ref(bluestore::Collection *coll, uint32_t offset, uint32_t length,
		 PExtentVector *r);
    // 追加物理释放段并返回本次释放的字节数。
    uint32_t put_ref_accumulate(
      bluestore::Collection* coll,
      uint32_t offset,
      uint32_t length,
      PExtentVector *released_disk);
    /// split the blob
    // 以 Blob 内字节偏移为切点，将右半交给另一个实例。
    void split(bluestore::Collection *coll, uint32_t blob_offset, Blob *o);

    // 允许裁剪时同时缩短尾部空洞和计数表。
    void maybe_prune_tail();

    // 复制引用只延长描述符寿命。
    void get() {
      ++nref;
    }
    // 释放内存引用，最后一份负责销毁。
    void put() {
      // 已独占时直接删除，省去原子递减。
      if (nref.load(std::memory_order_acquire) == 1) {
        delete this;
        return;
      }
      // 并发释放以递减结果判定最后一位持有者。
      if (--nref == 0)
	delete this;
    }
    // 同时具备共享句柄和持久引用表才算加载完成。
    bool is_shared_loaded() const {
      return shared_blob && shared_blob->is_loaded();
    }
    // 未绑定集合的实例不参与缓存记账。
    inline BlueStore::BufferCacheShard* get_cache() {
      return collection ? collection->cache : nullptr;
    }
    // 没有关联共享记录时以零表示无编号。
    uint64_t get_sbid() const {
      return shared_blob ? shared_blob->get_sbid() : 0;
    }
    // 按值返回集合引用以维持其寿命。
    CollectionRef get_collection() const {
      return collection;
    }

    // 销毁时从当前所属缓存扣除 Blob 计数。
    ~Blob();

    // 依照实际编码顺序累加所需字节上界。
    void bound_encode(
      size_t& p,
      uint64_t struct_v,
      uint64_t sbid,
      bool include_ref_map) const {
      denc(blob, p, struct_v);
      // 只有共享布局才占用额外的共享编号字段。
      if (blob.is_shared()) {
        denc(sbid, p);
      }
      // 跨片记录还需预留逻辑引用计数空间。
      if (include_ref_map) {
	used_in_blob.bound_encode(p);
      }
    }
    // 按指定版本依次写入布局、可选编号和引用表。
    void encode(
      ceph::buffer::list::contiguous_appender& p,
      uint64_t struct_v,
      uint64_t sbid,
      bool include_ref_map) const {
      denc(blob, p, struct_v);
      // 共享标志决定解码端是否读取编号。
      if (blob.is_shared()) {
        denc(sbid, p);
      }
      // 仅跨片编码保留无法从单片恢复的使用量。
      if (include_ref_map) {
	used_in_blob.encode(p);
      }
    }
    // 按模板参数决定是否解出校验数据，布局版本由外层记录传入。
    template <bool decode_csum = true>
    void decode(
      ceph::buffer::ptr::const_iterator& p,
      uint64_t struct_v,
      uint64_t* sbid,
      bool include_ref_map,
      bluestore::Collection *coll) {
      if constexpr (decode_csum)
        blob.decode<true>(p, struct_v);
      else
        blob.decode<false>(p, struct_v);
      // 只有记录声明共享时才写回编号。
      if (blob.is_shared()) {
        denc(*sbid, p);
      }
      // 局部 Blob 的计数由随后解出的映射逐段建立。
      if (include_ref_map) {
        // 新版直接恢复使用量跟踪器。
        if (struct_v > 1) {
          used_in_blob.decode(p);
        } else {
          // 旧版先清空当前计数，再消费旧区间引用表。
          used_in_blob.clear();
          bluestore_extent_ref_map_t legacy_ref_map;
          legacy_ref_map.decode(p);
          // 有集合时才能确定释放粒度并重建计数。
          if (coll) {
            // 每个旧区间按引用次数乘长度换算引用字节。
            for (const auto& r : legacy_ref_map.ref_map) {
              get_ref(coll, r.first, r.second.refs * r.second.length);
            }
          }
        }
      }
    }
  };

  /// a sharded extent map, mapping offsets to lextents to blobs
  // 维护对象逻辑地址到 Blob 的映射，支持内联保存或按范围分片。
  struct ExtentMap {

    // 反向关联宿主，用于取得对象键、集合和分片目录。
    Onode *onode;
    // 只包含已经解码或刚写入的映射，缺片时先按范围加载。
    extent_map_t extent_map;        ///< map of Extents to Blobs
    // 跨片 Blob 随主记录加载，尚未读取的分片也能按编号引用。
    blob_map_t spanning_blob_map;   ///< blobs that span shards

    // 将持久目录项与当前装入、修改状态配对。
    struct Shard {
      // 借用宿主目录中的元素地址，目录重分配后须重新绑定。
      bluestore_onode_t::shard_info *shard_info = nullptr;
      // 上次解码或编码得到的映射条数，用于估算分片大小。
      unsigned extents = 0;  ///< count extents in this shard
      // 标记是否已将该片的映射放入内存索引。
      bool loaded = false;   ///< true if shard is loaded
      // 标记下一次更新是否需要重新编码此片。
      bool dirty = false;    ///< true if shard is dirty and needs reencoding
    };

    // 与宿主分片目录按相同下标排列，空表表示内联布局。
    mempool::bluestore_cache_meta::vector<Shard> shards;    ///< shards

    // 内联编码可复用，清空后由 update 重建。
    ceph::buffer::list inline_bl;    ///< cached encoded map, if unsharded; empty=>dirty

    // 待重分片范围的逻辑起始字节。
    uint32_t needs_reshard_begin = 0;
    // 排他末端不大于起点时没有待处理请求。
    uint32_t needs_reshard_end = 0;

    // 加载范围内的共享状态，按 Blob 起点收集未压缩候选。
    void scan_shared_blobs(uint64_t start, uint64_t length,
			   std::multimap<uint64_t /*blob_start*/, Blob*>& candidates);
    // 返回可接纳来源布局的同起点候选，并输出来源扫描宽度。
    Blob* find_mergable_companion(Blob* blob_to_dissolve, uint32_t blob_start, uint32_t& blob_width,
				  std::multimap<uint64_t /*blob_start*/, Blob*>& candidates);
    // 将给定范围内引用旧 Blob 的映射改指合并目标。
    void reblob_extents(uint32_t blob_start, uint32_t blob_end,
			BlobRef from_blob, BlobRef to_blob);
    // 克隆前共享源区间，必要时把源对象的布局变化登记到事务。
    void make_range_shared_maybe_merge(TransContext* txc, OnodeRef& onode,
				       uint64_t srcoff, uint64_t length);

    // 普通克隆按源 Blob 复制布局，再为目标交集建立逻辑引用。
    void dup(BlueStore* b, TransContext*, CollectionRef&, OnodeRef&, OnodeRef&,
      uint64_t&, uint64_t&, uint64_t&);
    // 弹性共享路径可只复制未压缩 Blob 中涉及的释放单元。
    void dup_esb(BlueStore* b, TransContext*, CollectionRef&, OnodeRef&, OnodeRef&,
      uint64_t&, uint64_t&, uint64_t&);

    // 用非空区间表示下一轮编码前需要重排分片。
    bool needs_reshard() const {
      return needs_reshard_end > needs_reshard_begin;
    }
    // 完成边界调整后撤销本轮请求。
    void clear_needs_reshard() {
      needs_reshard_begin = needs_reshard_end = 0;
    }
    // 将多次请求合并为一个覆盖区间，初始左界为零。
    void request_reshard(uint32_t begin, uint32_t end) {
      // 仅允许把左界向更小的对象偏移扩展。
      if (begin < needs_reshard_begin) {
	needs_reshard_begin = begin;
      }
      // 保留所有请求中最远的排他末端。
      if (end > needs_reshard_end) {
	needs_reshard_end = end;
      }
    }
    // signals that there was a modification on range <begin, end)
    // if this spans over a shard boundary, then shards no longer
    // can be encoded separately, and reshard run is needed
    // 只有修改跨越现有分片边界才在这里触发重排。
    void maybe_reshard(uint32_t begin, uint32_t end) {
      if (spans_shard(begin, end - begin)) {
	// 登记范围，实际重排由记录 Onode 的路径执行。
	request_reshard(begin, end);
      }
    }

    // 侵入式集合只摘链，释放器负责删除节点。
    struct DeleteDisposer {
      // 销毁映射同时释放它持有的 Blob 引用。
      void operator()(Extent *e) { delete e; }
    };

    // 关联宿主并按配置的字节数预留内联缓冲。
    ExtentMap(Onode *o, size_t inline_shard_prealloc_size);
    // 销毁映射表时逐个回收侵入式节点。
    ~ExtentMap() {
      extent_map.clear_and_dispose(DeleteDisposer());
    }

    // 重置映射、分片和待重排区间，此处未清空跨片表。
    void clear() {
      // 先销毁节点以归还各自的缓存计数。
      extent_map.clear_and_dispose(DeleteDisposer());
      // 撤销分片指针并使内联编码失效。
      shards.clear();
      inline_bl.clear();
      // 丢弃针对旧布局的边界请求。
      clear_needs_reshard();
    }

    void dump(ceph::Formatter* f) const;

    // 返回真表示需重分片，成功时向缓冲追加编码并可回填条数。
    bool encode_some(
      uint32_t offset, uint32_t length, ceph::buffer::list& bl, unsigned *pn,
      bool complain_extent_overlap, //verification; in debug mode assert if extents overlap
      bool complain_shard_spanning  //verification; in debug mode assert if extent spans shards;
                                    //must be used only on encode after reshard
    );

    // 解析映射字节流，把实例创建和登记交给具体解码器。
    class ExtentDecoder {
      // 前一映射的排他末端，用于还原间隔编码。
      uint64_t pos = 0;
      // 保存上一段的字节长度以支持等长省略。
      uint64_t prev_len = 0;
      // 当前映射在编码序列中的零基序号。
      uint64_t extent_pos = 0;
    protected:
      // Decodes Blob from bitstream.
      // The returned Blob is then used in \ref consume_blob or \ref consume_spanning_blob
      // 按版本创建 Blob，按需读取使用量并输出共享编号。
      virtual BlobRef decode_create_blob(
        bptr_c_it_t& p,
        __u8 struct_v,
        uint64_t* sbid,      // shared blobid, is Blob turns out to be shared blob
        bool include_ref_map, // only spanning blobs have references stored
        bluestore::Collection* c) = 0;

      // 引用已知 Blob 时依据跨片标志选择编号表。
      virtual void consume_blobid(Extent* le,
                                  bool spanning,
                                  uint64_t blobid) = 0;
      // 首次出现的局部 Blob 按映射序号登记。
      virtual void consume_blob(Extent* le,
                                uint64_t extent_no,
                                uint64_t sbid,
                                BlobRef b) = 0;
      // 先接收主记录中的跨片实例，再解析各片引用。
      virtual void consume_spanning_blob(uint64_t sbid, BlobRef b) = 0;
      // 提供一个可填写的映射节点。
      virtual Extent* get_next_extent() = 0;
      // 完整解析后才将节点交给目标索引。
      virtual void add_extent(Extent*) = 0;

      // 从当前读位置还原单段映射并推进差分状态。
      void decode_extent(Extent* le,
                         __u8 struct_v,
                         bptr_c_it_t& p,
                         bluestore::Collection* c);
    public:
      // 允许经基类释放具体解码器的暂存资源。
      virtual ~ExtentDecoder() {
      }

      // 读取连续缓冲里的映射并校验实际条数。
      unsigned decode_some(const ceph::buffer::list& bl, bluestore::Collection* c);
      // 从主记录读取带使用量的跨片 Blob 表。
      void decode_spanning_blobs(bptr_c_it_t& p, bluestore::Collection* c);
    };

    // 完整解码器构造可用于对象读写的映射索引。
    class ExtentDecoderFull : public ExtentDecoder {
      // 借用目标表，解出的节点由其管理。
      ExtentMap& extent_map;
      // 按首次出现的映射序号存放片内 Blob。
      std::vector<BlobRef> blobs;
      // owns the Extent from get_next_extent() until add_extent() inserts it,
      // so a throw during decode_extent() can't leak it
      // 插入前由独占指针托管，解码抛错时自动销毁当前节点。
      std::unique_ptr<Extent> pending_extent;
    protected:
      // 在所属集合分配实例并恢复校验数据。
      BlobRef decode_create_blob(
        bptr_c_it_t& p,
        __u8 struct_v,
        uint64_t* sbid,
        bool include_ref_map,
        bluestore::Collection* c) override;

      // 跨片引用已有计数，局部引用须逐段累加。
      void consume_blobid(Extent* le, bool spanning, uint64_t blobid) override;
      // 保存首次定义并将其绑定到当前映射。
      void consume_blob(Extent* le,
                        uint64_t extent_no,
                        uint64_t sbid,
                        BlobRef b) override;
      // 将跨片编号和可选共享状态关联起来。
      void consume_spanning_blob(uint64_t sbid, BlobRef b) override;
      // 为下一段建立临时所有权。
      Extent* get_next_extent() override;
      // 将已解码节点的所有权移交映射表。
      void add_extent(Extent* ) override;
    public:
      // 绑定本次解码接收数据的对象索引。
      ExtentDecoderFull (ExtentMap& _extent_map) : extent_map(_extent_map) {
      }
    };

    // 为每个分片创建独立解码器，返回映射条数。
    unsigned decode_some(ceph::buffer::list& bl);

    // 累加跨片编号、布局及使用量的编码上界。
    void bound_encode_spanning_blobs(size_t& p);
    // 把跨片表写到主记录，供各片按编号复用。
    void encode_spanning_blobs(ceph::buffer::list::contiguous_appender& p);
    // 查询必须命中主记录中已解出的编号，否则解码失败。
    BlobRef& get_spanning_blob(int id) {
      auto p = spanning_blob_map.find(id);
      ceph_assert_decode(p != spanning_blob_map.end());
      return p->second;
    }

    // 将稳定布局的脏分片加入 KV 事务，重排后不再按大小调整。
    void update(
      KeyValueDB::Transaction t,
      bool just_after_reshard //true to indicate that update should now respect shard boundaries
    );                        //as no further resharding will be done
    // 分配本对象内尚未使用的非负跨片编号。
    decltype(bluestore::Blob::id) allocate_spanning_blob_id();

    // 同时描述待替换的旧目录区间与需检查的 Blob 覆盖范围。
    struct ReshardPlan {
      // 新片起点列表，整对象退回内联时可为空。
      std::vector<bluestore_onode_t::shard_info> new_shard_info;
      // 第一个被替换的旧片下标。
      unsigned shard_index_begin;
      // 被替换区间之后的首个下标。
      unsigned shard_index_end;
      // 为取齐跨片引用向左扩展的逻辑字节起点。
      uint32_t spanning_scan_begin;
      // 为取齐跨片引用向右扩展的排他末端。
      uint32_t spanning_scan_end;
    };

    // 按映射编码估计值和对象分段大小选择新边界。
    ReshardPlan reshard_decision(uint32_t segment_size);

    // 载入必要的旧片，在事务中撤销旧键并重建映射归属。
    void reshard_action(
      ReshardPlan& plan,
      KeyValueDB *db,
      KeyValueDB::Transaction t);

    // 先规划再执行，更新后的分片由下一轮 update 编码。
    void reshard(
      KeyValueDB *db,
      KeyValueDB::Transaction t,
      uint32_t segment_size);

    /// initialize Shards from the onode
    // 按目录建立运行时分片，调用者指定是否已载入和待写回。
    void init_shards(bool loaded, bool dirty);

    /// return index of shard containing offset
    /// or -1 if not found
    // 二分查找包含目标字节的分片下标。
    int seek_shard(uint32_t offset) {
      size_t end = shards.size();
      size_t mid, left = 0;
      size_t right = end; // one passed the right end

      // 在左闭右开的候选区间内逐轮排除一半。
      while (left < right) {
        mid = left + (right - left) / 2;
        // 起点不大于目标时，还要检查下一片是否已经开始。
        if (offset >= shards[mid].shard_info->offset) {
          size_t next = mid + 1;
          // 最后一片或严格位于下一片之前才命中当前片。
          if (next >= end || offset < shards[next].shard_info->offset)
            return mid;
          //continue to search forwards
          // 目标至少落在下一片，排除当前片及左侧。
          left = next;
        } else {
          //continue to search backwards
          // 当前起点过大，继续搜索左侧。
          right = mid;
        }
      }

      // 空目录或目标早于首片时无匹配下标。
      return -1; // not found
    }

    /// check if a range spans a shard
    // 判断非溢出的字节区间是否伸入下一片。
    bool spans_shard(uint32_t offset, uint32_t length) {
      // 内联映射没有片间边界。
      if (shards.empty()) {
	return false;
      }
      // 分片布局要求起始字节能定位到有效目录项。
      int s = seek_shard(offset);
      ceph_assert(s >= 0);
      // 末片之后没有另一片可跨越。
      if (s == (int)shards.size() - 1) {
	return false; // last shard
      }
      // 排他末端恰等于下一片起点仍属单片。
      if (offset + length <= shards[s+1].shard_info->offset) {
	return false;
      }
      return true;
    }

    /// end of offset~length, clamped to OBJECT_MAX_SIZE instead of
    /// wrapping around 2^32
    // 先扩宽到六十四位再将末端限制到对象上界。
    static uint32_t range_end(uint32_t offset, uint32_t length) {
      return std::min<uint64_t>((uint64_t)offset + length,
                                BlueStore::OBJECT_MAX_SIZE);
    }

    /// ensure that a range of the map is loaded
    // 按起点和截断后的末端补载映射，末端所在片也会被查到。
    void fault_range(KeyValueDB *db,
		     uint32_t offset, uint32_t length);
    /// ensure that a range of the map is loaded
    /// return range that is encompassed by affected shards
    // 同时返回所覆盖分片的左右边界，第二项是位置而非长度。
    std::pair<uint32_t, uint32_t> fault_range_ex(
      KeyValueDB *db,
      uint32_t offset,
      uint32_t length);
    // 按含首尾的分片下标区间加载尚未驻留的片。
    void maybe_load_shard(
      KeyValueDB *db,
      int begin_shard,
      int end_shard);

    /// ensure a range of the map is marked dirty
    // 标脏已载入的相交分片，内联时直接作废编码。
    void dirty_range(uint32_t offset, uint32_t length);

    /// for seek_lextent test
    extent_map_t::iterator find(uint64_t offset);

    /// seek to the first lextent including or after offset
    // 查找包含目标字节的映射，空洞中返回右邻。
    extent_map_t::iterator seek_lextent(uint64_t offset);
    // 只读查询也须检查起点之前可能覆盖该字节的映射。
    extent_map_t::const_iterator seek_lextent(uint64_t offset) const;
    /// seek to the exactly the extent, or after offset
    // 仅按起点找不早于目标的首段。
    extent_map_t::iterator seek_nextent(uint64_t offset);

    /// split extent
    // 切点须严格位于段内，返回右半段迭代器。
    extent_map_t::iterator split_at(extent_map_t::iterator p, uint32_t offset);
    /// if inside extent split it, if not return extent on right
    // 空洞或已有边界无需拆分，直接返回右侧位置。
    extent_map_t::iterator maybe_split_at(uint32_t offset);
    /// add a new Extent
    // 插入映射节点，调用方负责维护逻辑引用。
    void add(uint32_t lo, uint32_t o, uint32_t l, BlobRef& b) {
      extent_map.insert(*new Extent(lo, o, l, b));
    }

    /// remove (and delete) an Extent
    // 摘除并销毁节点，逻辑引用扣减由上层决定。
    void rm(extent_map_t::iterator p) {
      extent_map.erase_and_dispose(p, DeleteDisposer());
    }

    // 检查非空查询区间是否与驻留映射相交。
    bool has_any_lextents(uint64_t offset, uint64_t length);

    /// consolidate adjacent lextents in extent_map
    // 合并同片内双向偏移都连续的邻段，返回删掉的节点数。
    int compress_extent_map(uint64_t offset, uint64_t length);

    /// punch a logical hole.  add lextents to deref to target list.
    // 移除覆盖范围，旧片段和本地释放结果交给调用者继续核算。
    void punch_hole(CollectionRef &c,
		    uint64_t offset, uint64_t length,
		    bluestore::old_extent_map_t *old_extents);

    /// Empties range [offset~length] of object o that is in collection c.
    /// Collects unused elements:
    /// released - sequence of allocation units that are no longer used
    /// pruned_blobs - set of blobs that are no longer used
    /// shared_changed - set of shared blobs that are modified,
    ///                  including the case of shared blob being empty
    /// statfs_delta - delta of stats
    /// returns: iterator to ExtentMap following last element removed
    // 就地扣减共享引用和空间统计，返回洞右侧首个节点。
    extent_map_t::iterator punch_hole_2(
      Collection * c,
      OnodeRef & o,
      uint32_t offset,
      uint32_t length,
      PExtentVector& released,
      std::vector<BlobRef>& pruned_blobs,
      std::set<SharedBlobRef>& shared_changed,
      volatile_statfs& statfs_delta);

    /// put new lextent into lextent_map overwriting existing ones if
    /// any and update references accordingly
    // 先取得新引用，提供旧段列表时再移除原有映射。
    Extent *set_lextent(CollectionRef &c,
			uint64_t logical_offset,
			uint64_t offset, uint64_t length,
                        BlobRef b,
			bluestore::old_extent_map_t *old_extents);

    /// split a blob (and referring extents)
    // 同时给出 Blob 内切点和对象内位置，返回切出的右侧实例。
    BlobRef split_blob(BlobRef lb, uint32_t blob_offset, uint32_t pos);

    /// allocation unit status
    struct debug_au_state_t {
      uint64_t disk_offset; //< offset of the data on disk (in bytes)
      uint32_t disk_length; //< length of the data on disk
                            //  <offset, offset + length) never crosses AU boundary
      uint32_t chksum;      //< checksum of the AU
      uint32_t ref_cnts;    //< how many times AU is shared
      debug_au_state_t(
	uint64_t disk_offset, uint32_t disk_length,
	uint32_t chksum, uint32_t ref_cnts)
	: disk_offset(disk_offset)
	, disk_length(disk_length)
	, chksum(chksum)
	, ref_cnts(ref_cnts) {}
    };
    using debug_au_vector_t = std::vector<debug_au_state_t>;
    /// Produces a sequence of allocation units representing logical offsets.
    /// If there is a discontinuity, it is encoded as disk_offset==-1.
    debug_au_vector_t debug_list_disk_layout();

    friend std::ostream& operator<<(std::ostream& out, const debug_au_vector_t& auv);
  };

  /// an in-memory object
  // 对象在内存中的身份、持久元数据、逻辑映射与写缓冲。
  struct Onode {
    MEMPOOL_CLASS_HELPERS();

    // 所有强引用归零后才删除实例。
    std::atomic_int nref = 0;      ///< reference count
    // 独立跟踪固定状态，便于在最终释放前回到缓存锁内复查。
    std::atomic_int pin_nref = 0;  ///< reference count replica to track pinning
    // 借用所属集合，分裂迁移会改写此指针。
    bluestore::Collection *c;
    // 当前缓存索引的对象名，重命名时与键同步更新。
    ghobject_t oid;

    /// key under PREFIX_OBJ where we are stored
    // 对象主记录的二进制键，也用来派生分片键。
    mempool::bluestore_cache_meta::string key;

    // 嵌入淘汰链表的链接，是否挂链与 cached 分开判断。
    boost::intrusive::list_member_hook<> lru_item;

    // 待编码的对象大小、属性、编号及分片目录等元数据。
    bluestore_onode_t onode;  ///< metadata stored as value in kv store
    // 占位节点可命中缓存但此值为假。
    bool exists;              ///< true if object logically exists
    // 记录是否已登记到缓存，固定期间也可为真。
    bool cached;              ///< Onode is logically in the cache
                              /// (it can be pinned and hence physically out
                              /// of it at the moment though)
    // 上次计入统计的跨片数量，用于更新差值及析构扣减。
    uint16_t prev_spanning_cnt = 0; /// spanning blobs count
    // 关联本对象已加载的逻辑映射及跨片表。
    ExtentMap extent_map;
    // 按对象字节范围保存数据，读路径即使绕过干净缓存也会查找在写缓冲。
    BlueStore::BufferSpace bc;             ///< buffer cache

    // track txc's that have not been committed to kv store (and whose
    // effects cannot be read via the kvdb read methods)
    // _txc_write_nodes 对重写节点和仅登记修改的对象去重计数，_txc_apply_kv 在 KV_SUBMITTED 后扣减。
    std::atomic<int> flushing_count = {0};
    // 等待者先登记，最后一次扣减据此决定是否需要通知。
    std::atomic<int> waiting_count = {0};
    /// protect flush_txns
    // 将等待前的计数复查与提交方的唤醒配对。
    ceph::mutex flush_lock = ceph::make_mutex("BlueStore::Onode::flush_lock");
    // 唤醒后还须复查在途计数。
    ceph::condition_variable flush_cond;   ///< wait here for uncommitted txns
    // 记录所在缓存年龄桶，移动或摘链时调整桶计数。
    std::shared_ptr<int64_t> cache_age_bin;  ///< cache age bin

    // 以给定名字和键创建尚未存在、尚未登记的节点。
    Onode(bluestore::Collection *c, const ghobject_t& o,
	  const mempool::bluestore_cache_meta::string& k)
      : c(c),
	oid(o),
	key(k),
	exists(false),
        cached(false),
	// 映射反向关联本节点，预留空间按配置的字节数计算。
	extent_map(this,
	  c->store->cct->_conf->
	    bluestore_extent_map_inline_shard_prealloc_size),
	// 写缓冲也绑定到本节点以跟踪写入范围。
	bc(*this) {
    }
    // 仅有上下文时构造无集合节点，不能据此访问集合缓存。
    Onode(CephContext* cct)
      : c(nullptr),
        exists(false),
        cached(false),
        extent_map(this,
	  cct->_conf->
	    bluestore_extent_map_inline_shard_prealloc_size),
	bc(*this) {
    }

    // 释放对象前清理其数据缓冲及跨片统计。
    ~Onode() {
      // 无集合节点没有对应分片可清理。
      if (c) {
        // 与数据缓存的写入完成路径互斥，避免清理时仍修改缓冲索引。
        std::lock_guard l(c->cache->lock);
        // 从缓存分片撤下本对象的缓冲。
        bc._clear(c->cache);
        // 只冲销此前实际计入的跨片数量。
        if (prev_spanning_cnt > 0) {
          c->store->logger->dec(l_bluestore_spanning_blobs, prev_spanning_cnt);
        }
      }
    }

    // 按分段格式解码主记录，交由指定解码器处理 Blob 和映射。
    static void decode_raw(
      bluestore::Onode* on,
      const bufferlist& v,
      ExtentMap::ExtentDecoder& dencoder,
      bool use_onode_segmentation);

    // 允许空值时可创建缺失占位，成功后由调用者接管裸指针。
    static Onode* create_decode(
      CollectionRef c,
      const ghobject_t& oid,
      const std::string& key,
      const ceph::buffer::list& v,
      bool allow_empty,
      bool use_onode_segmentation);

    // 获取强引用同时更新固定计数。
    friend void intrusive_ptr_add_ref(Onode* o) { o->get(); }
    // 释放时先处理缓存固定状态，再决定是否析构。
    friend void intrusive_ptr_release(Onode *o) { o->put(); }

    void dump(ceph::Formatter* f) const;

    // 等到 flushing_count 归零即可直接查库，无需等待提交回调执行。
    void flush();
    // 同时增加生命周期计数和固定计数。
    void get();
    // 降至仅余一份固定计数时让缓存复核是否可淘汰。
    void put();

    // 查询缓存登记状态，不推断对象存在性。
    inline bool is_cached() const {
      return cached;
    }
    // 登记前断言未重复加入。
    inline void set_cached() {
      ceph_assert(!cached);
      cached = true;
    }
    // 只有已登记节点才能撤销缓存标记。
    inline void clear_cached() {
      ceph_assert(cached);
      cached = false;
    }

    // 根据布局标志选择 OMAP 所在的 KV 前缀。
    static const std::string& calc_omap_prefix(uint8_t flags);
    // 追加排在用户键之前的头记录键。
    static void calc_omap_header(uint8_t flags, const Onode* o,
      std::string* out);
    // 在指定布局的对象标识后追加分隔符和用户键。
    static void calc_omap_key(uint8_t flags, const Onode* o,
      const std::string& key, std::string* out);
    // 生成排序在本对象所有用户键之后的上界。
    static void calc_omap_tail(uint8_t flags, const Onode* o,
      std::string* out);

    // 使用当前对象保存的布局选取键空间。
    const std::string& get_omap_prefix() {
      return calc_omap_prefix(onode.flags);
    }
    // 按当前对象身份定位头记录。
    void get_omap_header(std::string* out) {
      calc_omap_header(onode.flags, this, out);
    }
    // 把调用者提供的用户键编码到本对象名下。
    void get_omap_key(const std::string& key, std::string* out) {
      calc_omap_key(onode.flags, this, key, out);
    }
    // 为本对象的范围扫描生成结束键。
    void get_omap_tail(std::string* out) {
      calc_omap_tail(onode.flags, this, out);
    }

    // 按相同布局替换对象标识并保留原键后缀。
    void rewrite_omap_key(const std::string& old, std::string *out);
    // 返回跳过布局字段、对象编号和分隔符所需的字节数。
    size_t calc_userkey_offset_in_omap_key() const;
    // 从内部键提取用户可见的二进制键。
    void decode_omap_key(const std::string& key, std::string *user_key);

    // 按对象内字节偏移和长度收尾，借用 txc 辨认仍属于这笔事务的写缓冲。
    void finish_write(TransContext* txc, uint32_t offset, uint32_t length);

    // 从驻留映射估算读布局的碎片分值，压缩 Blob 按实例去重。
    int get_fragmentation_score();

    struct printer : public bluestore::printer {
      const Onode &onode;
      uint16_t mode;
      uint32_t from = 0;
      uint32_t end = BlueStore::OBJECT_MAX_SIZE;
      printer(const Onode &onode, uint16_t mode) : onode(onode), mode(mode) {}
      printer(const Onode &onode, uint16_t mode, uint32_t from, uint32_t end)
          : onode(onode), mode(mode), from(from), end(end) {}
    };
    friend std::ostream &operator<<(std::ostream &out, const printer &p);
    printer print(uint16_t mode) const { return printer(*this, mode); }
    printer print(uint16_t mode, uint32_t from, uint32_t end) const {
      return printer(*this, mode, from, end);
    }
  };
} // namespace bluestore

template <int LogLevelV>
inline void _dump_extent_map(CephContext *cct, const bluestore::ExtentMap &em)
{
  uint64_t pos = 0;
  for (auto& s : em.shards) {
    lgeneric_subdout(cct, bluestore, LogLevelV) << __func__ << "  shard " << *s.shard_info
		    << (s.loaded ? " (loaded)" : "")
		    << (s.dirty ? " (dirty)" : "")
		    << dendl;
  }
  for (auto& e : em.extent_map) {
    lgeneric_subdout(cct, bluestore, LogLevelV) << __func__ << "  " << e << dendl;
    ceph_assert(e.logical_offset >= pos);
    pos = e.logical_offset + e.length;
    const bluestore_blob_t& blob = e.blob->get_blob();
    if (blob.has_csum()) {
      std::vector<uint64_t> v;
      unsigned n = blob.get_csum_count();
      for (unsigned i = 0; i < n; ++i)
	v.push_back(blob.get_csum_item(i));
      lgeneric_subdout(cct, bluestore, LogLevelV) << __func__ << "      csum: "
		      << std::hex << v << std::dec << dendl;
    }
  }
}

template <int LogLevelV>
inline void _dump_onode(CephContext *cct, const bluestore::Onode& o)
{
  if (!cct->_conf->subsys.should_gather<ceph_subsys_bluestore, LogLevelV>())
    return;
  lgeneric_subdout(cct, bluestore, LogLevelV) << __func__ << " " << &o << " " << o.oid
		  << " nid " << o.onode.nid
		  << " size 0x" << std::hex << o.onode.size
		  << " (" << std::dec << o.onode.size << ")"
		  << " expected_object_size " << o.onode.expected_object_size
		  << " expected_write_size " << o.onode.expected_write_size
		  << " in " << o.onode.extent_map_shards.size() << " shards"
		  << ", " << o.extent_map.spanning_blob_map.size()
		  << " spanning blobs"
		  << dendl;
  for (auto& [zone, offset] : o.onode.zone_offset_refs) {
    lgeneric_subdout(cct, bluestore, LogLevelV) << __func__ << " zone ref 0x"
		    << std::hex << zone << " offset 0x" << offset << std::dec << dendl;
  }
  for (auto p = o.onode.attrs.begin(); p != o.onode.attrs.end(); ++p) {
    lgeneric_subdout(cct, bluestore, LogLevelV) << __func__ << "  attr " << p->first
		    << " len " << p->second.length() << dendl;
  }
  _dump_extent_map<LogLevelV>(cct, o.extent_map);

  for (auto& b : o.bc.buffer_map) {
    lgeneric_subdout(cct, bluestore, LogLevelV) << __func__ << "       0x"
                    << std::hex << b.offset << "~" << b.length << std::dec
                    << " " << b << dendl;
  }
}

// 用主键和分片起始字节生成分片键，交给调用者提供的操作。
template<typename S>
void generate_extent_shard_key_and_apply(
  const S& onode_key,
  uint32_t offset,
  std::string *key,
  std::function<void(const std::string& final_key)> apply);

// 从对象主键还原对象标识并返回解析状态。
template<typename S>
  int get_key_object(const S& key, ghobject_t *oid);
#endif
