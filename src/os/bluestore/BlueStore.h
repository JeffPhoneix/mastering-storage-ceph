// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_BLUESTORE_H
#define CEPH_OSD_BLUESTORE_H

#include "acconfig.h"

#include <tuple>
#include <unistd.h>

#include <atomic>
#include <bit>
#include <chrono>
#include <ratio>
#include <mutex>
#include <queue>
#include <shared_mutex> // for std::shared_lock
#include <unordered_map>
#include <condition_variable>
#include <string>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/unordered_set.hpp>
#include <boost/intrusive/set.hpp>
#include <boost/functional/hash.hpp>
#include <boost/dynamic_bitset.hpp>
#include <boost/circular_buffer.hpp>
#include <boost/optional.hpp>
#include <utility>

#include "include/cpp-btree/btree_set.h"

#include "include/ceph_assert.h"
#include "include/interval_set.h"
#include "include/mempool.h"
#include "include/hash.h"
#include "common/bloom_filter.hpp"
#include "common/Finisher.h"
#include "common/ceph_mutex.h"
#include "common/Throttle.h"
#include "common/perf_counters.h"
#include "common/PriorityCache.h"
#include "compressor/Compressor.h"
#include "os/ObjectStore.h"

#include "bluestore_types.h"
#include "BlueStore_fwd.h"
#include "BlueFS.h"
#include "common/EventTrace.h"
#include "common/admin_socket.h"
#include "kv/KeyValueDB.h"
#ifdef WITH_CPUTRACE
struct cpucounter_group;
#endif

#ifdef WITH_BLKIN
#include "common/zipkin_trace.h"
#endif

// 内存分配器选择可写入的物理区间。
class Allocator;
// 空闲表管理器负责把需要持久化的空间变化编入事务。
class FreelistManager;
class BlueStoreRepairer;
// 启动重建时用位图标记已占用的最小分配单元。
class SimpleBitmap;

//#define DEBUG_CACHE
//#define DEBUG_DEFERRED
#ifdef WITH_CPUTRACE
//change to #define to enable
#undef BLUESTORE_COMMON_CPUTRACE
#endif
// constants for Buffer::optimize()
#define MAX_BUFFER_SLOP_RATIO_DEN  8  // so actually 1/N
#define CEPH_BLUESTORE_TOOL_RESTORE_ALLOCATION

// kv store prefixes
// 超级块字段保存格式版本、编号上界等全局状态。
extern const std::string PREFIX_SUPER;
// 容量统计使用独立键空间，支持按池累加。
extern const std::string PREFIX_STAT;
// 集合名对应集合元数据，挂载时据此恢复集合。
extern const std::string PREFIX_COLL;
// 对象节点和从节点键派生的映射分片共用此前缀。
extern const std::string PREFIX_OBJ;
// 旧式对象映射按内部编号和用户键定位。
extern const std::string PREFIX_OMAP;
// 元数据对象的映射键与普通对象隔离。
extern const std::string PREFIX_PGMETA_OMAP;
// 池级布局在内部编号前编码池号。
extern const std::string PREFIX_PERPOOL_OMAP;
// 归置组布局再纳入哈希值，缩小同组遍历范围。
extern const std::string PREFIX_PERPG_OMAP;
// 序号对应可重放的延迟操作及数据，与对象元数据一起提交。
extern const std::string PREFIX_DEFERRED;
// 空闲表按物理起点记录区间长度。
extern const std::string PREFIX_ALLOC;
// 位图管理器用独立前缀保存空间分配位图。
extern const std::string PREFIX_ALLOC_BITMAP;
// 通过共享编号找到跨对象的物理引用记录。
extern const std::string PREFIX_SHARED_BLOB;

// 旧布局通过固定键读取全局容量统计。
extern const std::string BLUESTORE_GLOBAL_STATFS_KEY;

enum {
  l_bluestore_first = 732430,
  // space utilization stats
  //****************************************
  l_bluestore_allocated,
  l_bluestore_stored,
  l_bluestore_omap,
  l_bluestore_fragmentation,
  l_bluestore_alloc_unit,
  //****************************************

  // Update op processing state latencies
  //****************************************
  l_bluestore_state_prepare_lat,
  l_bluestore_state_aio_wait_lat,
  l_bluestore_state_io_done_lat,
  l_bluestore_state_kv_queued_lat,
  l_bluestore_state_kv_committing_lat,
  l_bluestore_state_kv_done_lat,
  l_bluestore_state_finishing_lat,
  l_bluestore_state_done_lat,

  l_bluestore_state_deferred_queued_lat,
  l_bluestore_state_deferred_aio_wait_lat,
  l_bluestore_state_deferred_cleanup_lat,

  l_bluestore_commit_lat,
  //****************************************

  // Update Transaction stats
  //****************************************
  l_bluestore_throttle_lat,
  l_bluestore_submit_lat,
  l_bluestore_txc,
  //****************************************

  // Read op stats
  //****************************************
  l_bluestore_read_onode_meta_lat,
  l_bluestore_read_wait_aio_lat,
  l_bluestore_csum_lat,
  l_bluestore_read_eio,
  l_bluestore_reads_with_retries,
  l_bluestore_read_lat,
  //****************************************

  // kv_thread latencies
  //****************************************
  l_bluestore_kv_flush_lat,
  l_bluestore_kv_commit_lat,
  l_bluestore_kv_sync_lat,
  l_bluestore_kv_final_lat,
  //****************************************

  // write op stats
  //****************************************
  l_bluestore_write_lat,
  l_bluestore_write_big,
  l_bluestore_write_big_bytes,
  l_bluestore_write_big_blobs,
  l_bluestore_write_big_deferred,

  l_bluestore_write_small,
  l_bluestore_write_small_bytes,
  l_bluestore_write_small_unused,
  l_bluestore_write_small_pre_read,

  l_bluestore_write_pad_bytes,
  l_bluestore_write_penalty_read_ops,
  l_bluestore_write_new,

  l_bluestore_issued_deferred_writes,
  l_bluestore_issued_deferred_write_bytes,
  l_bluestore_submitted_deferred_writes,
  l_bluestore_submitted_deferred_write_bytes,

  l_bluestore_write_big_skipped_blobs,
  l_bluestore_write_big_skipped_bytes,
  l_bluestore_write_small_skipped,
  l_bluestore_write_small_skipped_bytes,
  //****************************************

  // compressions stats
  //****************************************
  l_bluestore_compressed,
  l_bluestore_compressed_allocated,
  l_bluestore_compressed_original,
  l_bluestore_compress_lat,
  l_bluestore_decompress_lat,
  l_bluestore_compress_success_count,
  l_bluestore_compress_rejected_count,
  //****************************************

  // onode cache stats
  //****************************************
  l_bluestore_onodes,
  l_bluestore_pinned_onodes,
  l_bluestore_onode_hits,
  l_bluestore_onode_misses,
  l_bluestore_onode_shard_hits,
  l_bluestore_onode_shard_misses,
  l_bluestore_extents,
  l_bluestore_blobs,
  l_bluestore_spanning_blobs,
  l_bluestore_onode_miss_lat,  
  l_bluestore_onode_shard_miss_lat,           
  //****************************************

  // buffer cache stats
  //****************************************
  l_bluestore_buffers,
  l_bluestore_buffer_bytes,
  l_bluestore_buffer_hit_bytes,
  l_bluestore_buffer_miss_bytes,
  l_bluestore_buffer_miss_lat, ////cost per miss
  //****************************************

  // internal stats
  //****************************************
  l_bluestore_onode_reshard,
  l_bluestore_blob_split,
  l_bluestore_extent_compress,
  l_bluestore_gc_merged,
  //****************************************

  // misc
  //****************************************
  l_bluestore_omap_iterator_count,
  l_bluestore_omap_rmkeys_count,
  l_bluestore_omap_rmkey_ranges_count,
  l_bluestore_omap_setheader_count,
  l_bluestore_omap_setheader_bytes,
  l_bluestore_omap_setkeys_count,
  l_bluestore_omap_setkeys_records,
  l_bluestore_omap_setkeys_bytes,
  //****************************************

  // other client ops latencies
  //****************************************
  l_bluestore_omap_upper_bound_lat,
  l_bluestore_omap_lower_bound_lat,
  l_bluestore_omap_next_lat,
  l_bluestore_omap_get_keys_lat,
  l_bluestore_omap_get_values_lat,
  l_bluestore_omap_clear_lat,
  l_bluestore_clist_lat,
  l_bluestore_remove_lat,
  l_bluestore_truncate_lat,
  l_bluestore_exists_lat,
  l_bluestore_stat_lat,
  l_bluestore_getattr_lat,      // shared: getattr/getattrs
  l_bluestore_fiemap_lat,
  l_bluestore_omap_get_lat,
  l_bluestore_clone_lat,
  l_bluestore_change_attr_lat,      // shared: setattr/setattrs/rmattr/rmattrs
  l_bluestore_touch_lat,
  l_bluestore_zero_lat,
  l_bluestore_omap_set_lat,   // shared: omap setkeys/setheader/rmkeys/rmkey_range
  l_bluestore_rename_lat,
  l_bluestore_collection_lat,   // shared read: list/exists/bits
  l_bluestore_other_ops_lat,        // shared write: set_alloc_hint, set_collection_opts, collection create
  l_bluestore_split_collection_lat,
  l_bluestore_merge_collection_lat,
  l_bluestore_remove_collection_lat,
  //****************************************

  // allocation stats
  //****************************************
  l_bluestore_allocate_hist,
  l_bluestore_allocator_lat,
  //****************************************

  // slow op counter
  //****************************************
  l_bluestore_slow_aio_wait_count,
  l_bluestore_slow_committed_kv_count,
  l_bluestore_slow_read_onode_meta_count,
  l_bluestore_slow_read_wait_aio_count,
  l_bluestore_slow_op_normal_count,
  l_bluestore_slow_op_scrub_count,
  //****************************************

  // Fragmentation tracking
  //****************************************
  l_bluestore_runtime_frag_lat,
  l_bluestore_static_frag_lat,
  //****************************************
  l_bluestore_last
};

#define META_POOL_ID ((uint64_t)-1ull)
// 以只读游标解析缓冲片段，调用方保留底层数据。
using bptr_c_it_t = buffer::ptr::const_iterator;

// 设备标签可有多个副本，位置表按设备字节偏移定位。
extern const std::vector<uint64_t> bdev_label_positions;

// 将集合上的对象操作转换为块设备数据写和键值库元数据事务，同时接收配置变更。
class BlueStore : public ObjectStore,
		  public md_config_obs_t {
  // -----------------------------------------------------
  // types
public:
  // config observer
  // 只订阅本存储后端需要动态更新的配置项。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 按变更键刷新写入策略和缓存参数，避免每次写都重新解析配置。
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set<std::string> &changed) override;

  //handler for discard event
  // 设备完成异步丢弃后才把这些物理区间交还分配器。
  void handle_discard(interval_set<uint64_t>& to_release);

  // 更新新写入选择的校验算法，已有数据仍按自身记录校验。
  void _set_csum();
  // 刷新压缩模式、算法和参与压缩的块大小范围。
  void _set_compression();
  // 优先采用显式单次操作成本，未指定时按介质选择折算字节数。
  void _set_throttle_params();
  // 计算各缓存的预算比例，调用方需检查配置是否有效。
  int _set_cache_sizes();
  // 以秒为单位更新两次延迟提交之间允许的等待时间。
  void _set_max_defer_interval() {
    max_defer_interval =
	cct->_conf.get_val<double>("bluestore_max_defer_interval");
  }

  // 按对象逻辑起点保存已就绪的数据，供读结果按序拼接。
  typedef std::map<uint64_t, ceph::buffer::list> ready_regions_t;

  // aliases for types from bluestore namespace
  // 集合持有对象索引和顺序器，引用可跨异步阶段保活。
  using Collection = bluestore::Collection;
  friend struct bluestore::Collection;
  using CollectionRef = bluestore::CollectionRef;

  // 一个数据块可经多个逻辑区间引用，物理布局记录在块内。
  using Blob = bluestore::Blob;
  using BlobRef = bluestore::BlobRef;

  // 对象节点承载属性、逻辑映射以及本对象的缓存区间。
  using Onode = bluestore::Onode;
  friend struct bluestore::Onode;
  using OnodeRef = bluestore::OnodeRef;
  // 集合内查找对象节点，淘汰策略由节点缓存分片管理。
  using OnodeSpace = bluestore::OnodeSpace;
  using OnodeCacheShard = bluestore::OnodeCacheShard;

  // 逻辑映射把对象字节区间指向数据块内的对应位置。
  using Extent = bluestore::Extent;
  using ExtentMap = bluestore::ExtentMap;
  friend struct bluestore::ExtentMap;
  // 覆盖时暂存旧映射，等写布局确定后再结算引用。
  using OldExtent = bluestore::OldExtent;

  // 跨对象共享时按共享编号维护物理区间的引用。
  using SharedBlob = bluestore::SharedBlob;
  using SharedBlobRef = bluestore::SharedBlobRef;
  using SharedBlobSet = bluestore::SharedBlobSet;

  // 同次入队的多笔操作共用一个上下文，贯穿设备写、元数据提交和回收。
  using TransContext = bluestore::TransContext;

  // 将同一顺序器上的延迟操作合并为可提交的设备写批次。
  using DeferredBatch = bluestore::DeferredBatch;
  friend struct bluestore::DeferredBatch;

  // 顺序器限制同一集合内事务越过前序事务的时机。
  using OpSequencer = bluestore::OpSequencer;
  using OpSequencerRef = bluestore::OpSequencerRef;
  // 全局队列按顺序器组织，每个顺序器可积累多笔事务。
  using deferred_osr_queue_t = bluestore::deferred_osr_queue_t;

  // 单次写的策略和待分配区间与整批事务的状态分开保存。
  using WriteContext = bluestore::WriteContext;

  // 大写复用原布局时暂存可延迟覆盖的范围。
  using BigDeferredWriteContext = bluestore::BigDeferredWriteContext;

  // 评估重写仍有效的数据能否释放更多分配单元。
  using GarbageCollector = bluestore::GarbageCollector;

  using printer = bluestore::printer;
  ///////////////////////////////

  // BlueStore's forward declarations
  // 每个对象独立索引其缓存范围。
  struct BufferSpace;

  // 压缩写在给定边界内扫描相邻映射，寻找可合并的范围。
  class Scanner;

  // 按写入策略估算候选范围的重写代价。
  class Estimator;

  // 多个对象共用分片的淘汰队列和锁。
  struct BufferCacheShard;

  // 第二版写路径由写入器安排数据布局。
  class Writer;
  friend class Writer;

  class SocketHook;
  friend class SocketHook;
  friend class UT_bluestore_cache_shards;

  /////////////////////////////

  // 压缩写首次需要估算时创建，由集合接管并复用。
  Estimator* create_estimator();

  // 对象长度上界由逻辑区间的三十二位表示限制。
  static constexpr uint32_t OBJECT_MAX_SIZE = 0xffffffff; // 32 bits
  // 一个条目覆盖对象内的半开字节区间，历史条目可以只有范围。
  /// cached buffer
  struct Buffer {
    MEMPOOL_CLASS_HELPERS();

    // 读路径依据状态决定能否取数，写入中的新值也能命中。
    enum {
      STATE_EMPTY,     ///< empty buffer -- used for cache history
      STATE_CLEAN,     ///< clean data that is up to date
      STATE_WRITING,   ///< data that is being written (io not yet complete)
    };
    static const char *get_state_name(int s) {
      switch (s) {
      case STATE_EMPTY: return "empty";
      case STATE_CLEAN: return "clean";
      case STATE_WRITING: return "writing";
      default: return "???";
      }
    }
    // Short version of state name.
    // Not print "clean", as it is most frequent.
    static const char *get_state_name_short(int s) {
      switch (s) {
      case STATE_EMPTY: return ",empty";
      case STATE_CLEAN: return "";
      case STATE_WRITING: return ",writing";
      default: return "???";
      }
    }
    // 禁止留存只在写完时生效，写入期间仍要遮住设备上的旧值。
    enum {
      FLAG_NOCACHE = 1,  ///< trim when done WRITING (do not become CLEAN)
      // NOTE: fix operator<< when you define a second flag
    };
    static const char *get_flag_name(int s) {
      switch (s) {
      case FLAG_NOCACHE: return "nocache";
      default: return "???";
      }
    }

    // 通过所属空间从对象区间索引摘除本条目。
    BufferSpace *space;
    // 状态决定本条目由事务跟踪还是由缓存策略管理。
    uint16_t state;             ///< STATE_*
    // 覆盖范围时可继承被裁条目的策略信息，零表示没有继承信息。
    uint16_t cache_private = 0; ///< opaque (to us) value used by Cache impl
    // 保存写入方对完成后是否保留数据的要求。
    uint32_t flags;             ///< FLAG_*
    // 写入时借用所属事务指针，完成时据此排除后来覆盖同一区间的新写。
    TransContext* txc;
    // 起点和长度均以对象内字节计，起点同时是索引键。
    uint32_t offset, length;
    // 历史记录可不持有数据，不能用链长代替区间长度。
    ceph::buffer::list data;
    // 保留计入的年龄桶，轮转后仍能从原桶扣除占用。
    std::shared_ptr<int64_t> cache_age_bin;  ///< cache age bin

    // 淘汰顺序与对象内的偏移顺序各用一个挂钩。
    boost::intrusive::list_member_hook<> lru_item;
    // 对象区间索引通过此挂钩定位条目，写入期间也保持链接。
    boost::intrusive::set_member_hook<>  set_item;

    // 按实例计数，拆分一个缓存区间可能增加条目数。
    static std::atomic<uint64_t> total;

    // 只指定范围时不分配等长的数据载荷。
    Buffer(BufferSpace *space, unsigned s, TransContext* _txc,
           uint32_t o, uint32_t l, unsigned f = 0)
      : space(space), state(s), flags(f), txc(_txc), offset(o), length(l) { total++; }
    // 复制缓冲链的引用，调用方仍可使用原链。
    Buffer(BufferSpace *space, unsigned s, TransContext* _txc,
           uint32_t o, ceph::buffer::list& b, unsigned f = 0)
      : space(space), state(s), flags(f), txc(_txc), offset(o),
	length(b.length()), data(b) { total++; }
    // 移交缓冲链前先记录长度，避免从移走后的链取值。
    Buffer(BufferSpace *space, unsigned s, TransContext* _txc,
           uint32_t o, ceph::buffer::list&& b, unsigned f = 0)
      : space(space), state(s), flags(f), txc(_txc), offset(o),
	length(b.length()), data(std::move(b)) { total++; }

    // 条目销毁时抵消构造阶段的实例计数。
    ~Buffer() { total--; }

    // 只有访问历史的条目不能满足读请求。
    bool is_empty() const {
      return state == STATE_EMPTY;
    }
    // 干净数据可受绕过缓存的读策略影响。
    bool is_clean() const {
      return state == STATE_CLEAN;
    }
    // 在写数据需保留到对应事务收尾或被新写覆盖。
    bool is_writing() const {
      return state == STATE_WRITING;
    }

    // 返回首个不属于本区间的偏移，恰好相邻的条目不重叠。
    uint32_t end() const {
      return offset + length;
    }

    // 裁掉缓存条目尾部，保留起点使现有索引键继续有效。
    void truncate(uint32_t newlen) {
      // 此处只接受严格缩短，扩展不能凭空补出有效数据。
      ceph_assert(newlen < length);
      // 空历史条目也要缩短范围，但没有载荷可以切片。
      if (data.length()) {
	ceph::buffer::list t;
	// 从原链起点截取前缀，偏移相对于缓冲链。
	t.substr_of(data, 0, newlen);
	// 用前缀替换旧链，释放对多余片段的引用。
	data = std::move(t);
      }
      // 同步逻辑长度，使后续重叠查找忽略已裁尾部。
      length = newlen;
    }
    // 裁剪后或转入干净缓存时，权衡重建开销与底层内存占用。
    void maybe_rebuild() {
      // 非空链有多段，或单段浪费超过有效长度的八分之一时才重建。
      if (data.length() &&
	  (data.get_num_buffers() > 1 ||
	   data.front().wasted() > data.length() / MAX_BUFFER_SLOP_RATIO_DEN)) {
	// 把有效字节收拢，避免小切片长期占住大块内存。
	data.rebuild();
      }
    }

    void dump(ceph::Formatter *f) const {
      f->dump_string("state", get_state_name(state));
      f->dump_unsigned("txc", (uint64_t)txc);
      f->dump_unsigned("offset", offset);
      f->dump_unsigned("length", length);
      f->dump_unsigned("data_length", data.length());
    }
    friend std::ostream& operator<<(std::ostream& out, const Buffer& b);
  };

  // 在同一分片锁下维护对象区间和分片淘汰记录。
  /// map logical extent range (object) onto buffers
  struct BufferSpace {
    // 绕过干净缓存时仍须读取在写数据，设备可能尚未收到新值。
    enum {
      BYPASS_CLEAN_CACHE = 0x1,  // bypass clean cache
    };

    // 只用区间起点排序，查找覆盖点时还需检查前驱。
    struct BufferKey {
      using type = uint32_t;
      const type &operator() (const Buffer& b) {
        return b.offset;
      }
    };
    // 直接把条目挂进有序集合，擦除挂钩后还需释放条目。
    typedef boost::intrusive::set<
      Buffer,
      boost::intrusive::member_hook<
        Buffer,
	boost::intrusive::set_member_hook<>,
	&Buffer::set_item>,
	boost::intrusive::key_of_value<BufferKey> > buffer_map_t;

    // 同一对象的有效区间互不重叠，新写先裁旧范围再插入。
    buffer_map_t buffer_map;

    // 登记事务在写范围时用此引用定位所属对象。
    Onode& onode;

    // 空间随对象节点建立，节点须比空间活得久。
    BufferSpace(Onode& _onode) : onode(_onode) {}
    // 销毁前应已清空索引，否则条目仍指向即将失效的空间。
    ~BufferSpace() {
      ceph_assert(buffer_map.empty());
    }

    // 在写条目向事务登记，若事务已收尾则按标志直接丢弃或转干净。
    void _add_buffer(BufferCacheShard* cache,
                     Buffer* b,
                     uint16_t cache_private, int level, Buffer *near);

    // 对外层已定位的条目先检查挂钩，防止重复摘除。
    void _rm_buffer(BufferCacheShard* cache,
                    Buffer* b) {
      ceph_assert(b->set_item.is_linked());
      // 统一处理淘汰队列记账和对象索引删除。
      __rm_buffer(cache, b);
    }
    // 在写条目尚未参加淘汰，只需从对象索引删除。
    void __rm_buffer(BufferCacheShard* cache, Buffer* b);
    // 仅解除区间索引并销毁条目，调用方负责其余挂钩。
    void __erase_from_map(Buffer* b);

    // 找到覆盖查询点或位于其后的首个条目。
    buffer_map_t::iterator _data_lower_bound(uint32_t offset) {
      // 按起点查找会漏掉从更早位置跨过查询点的条目。
      auto i = buffer_map.lower_bound(offset);
      // 只有存在前驱时才可回退，末尾迭代器也可能需要回退。
      if (i != buffer_map.begin()) {
	--i;
	// 前驱在查询点之前或恰好到此结束时恢复原位置。
	if (i->offset + i->length <= offset)
	  ++i;
      }
      return i;
    }

    // 调用方持有分片锁时逐个摘除条目并更新缓存记账。
    // must be called under protection of the Cache lock
    void _clear(BufferCacheShard* cache);

    // 使指定逻辑范围失效，返回被裁条目中最大的策略值。
    // return value is the highest cache_private of a trimmed buffer, or 0.
    int discard(BufferCacheShard* cache,
                uint32_t offset, uint32_t length) {
      // 分片锁让裁剪与并发读命中、写完成和淘汰互斥。
      std::lock_guard l(cache->lock);
      // 中间挖孔可能把旧条目一分为二，保留两侧未覆盖字节。
      int ret = _discard(cache, offset, length);
      // 拆分后的缓存占用按当前分片预算重新检查。
      cache->_trim();
      return ret;
    }
    // 供已经持锁的覆盖路径使用，避免裁剪与插入之间暴露空洞。
    int _discard(BufferCacheShard* cache,
                 uint32_t offset, uint32_t length);

    // 接管调用方的缓冲链并在对象索引中发布在写数据。
    void write(BufferCacheShard* cache,
               TransContext* txc, uint32_t offset, ceph::buffer::list&& bl,
	       unsigned flags) {
      // 持锁跨过旧值失效和新值插入，读者只能看到替换前或替换后。
      std::lock_guard l(cache->lock);
      // 移走缓冲链前按其实际长度裁剪旧范围并取回策略信息。
      uint16_t cache_private = _discard(cache, offset, bl.length());
      // 记录事务归属，禁止留存的写使用零级提示。
      _add_buffer(cache,
                  new Buffer(this, Buffer::STATE_WRITING, txc, offset, std::move(bl), flags),
                  cache_private, (flags & Buffer::FLAG_NOCACHE) ? 0 : 1, nullptr);
      // 只裁减可淘汰的缓存，在写条目尚未加入淘汰队列。
      cache->_trim();
    }
    // 调用方还要用原链安排设备写时，通过左值版本共享数据。
    void write(BufferCacheShard* cache,
               TransContext* txc, uint32_t offset, ceph::buffer::list& bl,
	       unsigned flags) {
      // 与移动版本使用同一把锁，防止并发覆盖留下重叠区间。
      std::lock_guard l(cache->lock);
      // 只使本次写到的字节失效，保留旧条目未覆盖的部分。
      uint16_t cache_private = _discard(cache, offset, bl.length());
      // 构造时保留原链，后续收尾仍按事务指针识别本次写。
      _add_buffer(cache,
                  new Buffer(this, Buffer::STATE_WRITING, txc, offset, bl, flags),
                  cache_private, (flags & Buffer::FLAG_NOCACHE) ? 0 : 1,
                  nullptr);
      // 新范围登记完毕后再按预算淘汰。
      cache->_trim();
    }
    // 只结算范围内仍属于该事务的在写条目，按标志删除或转干净。
    void _finish_write(BufferCacheShard* cache, TransContext* txc,
                       uint32_t offset, uint32_t length);
    // 将读回的数据移入干净缓存，无须等待写事务收尾。
    void did_read(BufferCacheShard* cache,
                  uint32_t offset, ceph::buffer::list&& bl) {
      // 分片锁保护回填时的索引替换和淘汰记账。
      std::lock_guard l(cache->lock);
      // 回填前清除相交记录，避免同一字节同时对应多个条目。
      uint16_t cache_private = _discard(cache, offset, bl.length());
      // 读回条目没有所属写事务，可直接加入淘汰队列。
      _add_buffer(
          cache,
          new Buffer(this, Buffer::STATE_CLEAN, 0, offset, std::move(bl), 0),
          cache_private, 1, nullptr);
      // 回填也可能超过预算，在解锁前执行裁减。
      cache->_trim();
    }

    // 同时返回命中数据和覆盖范围，读路径只为剩余缺口安排读盘。
    void read(BufferCacheShard* cache,
              uint32_t offset, uint32_t length,
	      BlueStore::ready_regions_t& res,
	      interval_set<uint32_t>& res_intervals,
	      int flags = 0);

    // 从新对象尾部开始丢弃缓存，长度取到可表示的最大右端点。
    void truncate(BufferCacheShard* cache,
                  uint32_t offset) {
      discard(cache, offset, (uint32_t)-1 - offset);
    }

    // 克隆范围时复制相交的在写片段，目标不能只依赖设备旧数据。
    void _dup_writing(TransContext* txc, Collection* collection, OnodeRef onode, uint32_t offset, uint32_t length);

    void dump(BufferCacheShard* cache, ceph::Formatter *f) const {
      std::lock_guard l(cache->lock);
      f->open_array_section("buffers");
      for (auto& b : buffer_map) {
	f->open_object_section("buffer");
	b.dump(f);
	f->close_section();
      }
      f->close_section();
    }
    friend std::ostream& operator<<(std::ostream& out, const BufferSpace& bc);
  };

  // 分片统一提供容量和年龄统计，具体淘汰顺序由缓存实现决定。
  /// A generic Cache Shard
  struct CacheShard {
    // 从存储实例借用配置上下文以读取回收策略。
    CephContext *cct;
    PerfCounters *logger;

    /// protect lru and other structures
    // 节点写完成先锁定并复查分片归属，再重入此锁更新区间与淘汰队列。
    ceph::recursive_mutex lock = {
      ceph::make_recursive_mutex("BlueStore::CacheShard::lock") };

    // 上限由调优线程发布，数据缓存按字节、节点缓存按条目解释。
    std::atomic<uint64_t> max = {0};
    // 当前条目数供限制单轮淘汰步数时采样。
    std::atomic<uint64_t> num = {0};
    // 最新年龄桶位于队首，条目可继续引用已经滚出窗口的桶。
    boost::circular_buffer<std::shared_ptr<int64_t>> age_bins;

    // 初始化一个当前桶，让首批条目有可记账的位置。
    CacheShard(CephContext* cct) : cct(cct), logger(nullptr), age_bins(1) {
      shift_bins();
    }
    virtual ~CacheShard() {}

    // 更新上限时根据配置决定是否立即执行一轮有限回收。
    void set_max(uint64_t max_) {
      max = max_;
      // 启用即时回收才需要与读写路径竞争分片锁。
      if (cct->_conf->bluestore_cache_meta_evict_in_autotune) {
        std::lock_guard l(lock);
        // 在锁内选取并摘除淘汰对象，防止命中路径同时移动它们。
        _trim_some();
      }
    }

    // 读取条目数快照，不遍历淘汰队列。
    uint64_t _get_num() {
      return num;
    }

    // 子类按自身计量单位尽量裁到目标值。
    virtual void _trim_to(uint64_t new_size) = 0;
    // 调用者已持锁，常规回收使用当前分片上限。
    void _trim() {
      // 下层丢弃写请求时，淘汰会使缓存中的数据无法从设备恢复。
      if (cct->_conf->objectstore_blackhole) {
	// do not trim if we are throwing away IOs a layer down
	return;
      }
      _trim_to(max);
    }
    // 限制调优线程一次持锁执行的回收量。
    void _trim_some() {
      int32_t max_steps = cct->_conf->bluestore_cache_meta_evict_limit;
      // 默认目标为配置上限，步数限制只能把目标抬高。
      int64_t new_level = max.load();
      // 步数至少为二才启用限制，避免一轮直接降到远低于当前值的目标。
      if (max_steps >= 2) {
        new_level = std::max((int64_t)num.load() - max_steps, new_level);
      }
      _trim_to(new_level);
    }
    // 未持锁的调用方从此处进入常规回收。
    void trim() {
      std::lock_guard l(lock);
      _trim();
    }
    // 清缓存以零为目标，不承担块设备刷盘职责。
    void flush() {
      std::lock_guard l(lock);
      // we should not be shutting down after the blackhole is enabled
      // 下层丢弃写时禁止强制清空唯一的缓存副本。
      ceph_assert(!cct->_conf->objectstore_blackhole);
      _trim_to(0);
    }

    // 轮转时锁住环形队列，防止统计读到移动中的桶。
    void shift_bins() {
      std::lock_guard l(lock);
      // 新访问从零开始累计，超过容量时最老桶退出窗口。
      age_bins.push_front(std::make_shared<int64_t>(0));
    }
    // 返回配置容量，刚扩容时实际有效桶可能更少。
    uint32_t get_bin_count() {
      std::lock_guard l(lock);
      return age_bins.capacity();
    }
    // 持锁调整窗口长度，避免与轮转同时修改桶位置。
    void set_bin_count(uint32_t count) {
      std::lock_guard l(lock);
      age_bins.set_capacity(count);
    }
    // 汇总左闭右开的年龄范围，锁内固定桶顺序和计数。
    uint64_t sum_bins(uint32_t start, uint32_t end) {
      std::lock_guard l(lock);
      auto size = age_bins.size();
      // 起点超过已有历史时没有可计入的条目。
      if (size < start) {
        return 0;
      }
      uint64_t count = 0;
      // 末端最多取到已填充桶数，不能按预留容量遍历。
      end = (size < end) ? size : end;
      // 逐桶解引用累计该年龄段仍保留的占用。
      for (auto i = start; i < end; i++) {
        count += *(age_bins[i]);
      }
      return count;
    }

#ifdef DEBUG_CACHE
    virtual void _audit(const char *s) = 0;
#else
    void _audit(const char *s) { /* no-op */ }
#endif
  };

  // 数据分片把映射对象的数量与实际缓存的数据字节分开记录。
  /// A Generic buffer Cache Shard
  struct BufferCacheShard : public CacheShard {
    // 逻辑映射和数据块可被独立创建或释放，各自原子计数。
    std::atomic<uint64_t> num_extents = {0};
    std::atomic<uint64_t> num_blobs = {0};
    // 缓存策略在加入、裁剪和移除条目时维护字节总量。
    uint64_t buffer_bytes = 0;
  public:
    // 复用所属存储的配置上下文初始化分片。
    BufferCacheShard(BlueStore* store)
      : CacheShard(store->cct) {
    }
    // 销毁分片前应已释放所有归属它的数据块和映射。
    virtual ~BufferCacheShard() {
      ceph_assert(num_blobs == 0);
      ceph_assert(num_extents == 0);
    }
    // 按策略名称构造具体淘汰实现并接入统计。
    static BufferCacheShard *create(BlueStore* store, std::string type,
                                    PerfCounters *logger);
    // 新条目按级别或相邻条目定位，拆分时可延续原有顺序。
    virtual void _add(Buffer *b, int level, Buffer *near) = 0;
    // 摘除淘汰挂钩并扣减分片占用。
    virtual void _rm(Buffer *b) = 0;
    // 分片迁移时从源分片接管条目的淘汰记账。
    virtual void _move(BufferCacheShard *src, Buffer *b) = 0;
    // 读命中后更新条目的访问位置。
    virtual void _touch(Buffer *b) = 0;
    // 原地裁短条目时按有符号字节差额修正占用。
    virtual void _adjust_size(Buffer *b, int64_t delta) = 0;

    // 返回分片记录的数据量，供缓存调优采样。
    uint64_t _get_bytes() {
      return buffer_bytes;
    }

    // 映射归入分片时增加逻辑区间数。
    void add_extent() {
      ++num_extents;
    }
    // 解除映射归属时抵消对应计数。
    void rm_extent() {
      --num_extents;
    }

    // 新的数据块归入分片时单独计数。
    void add_blob() {
      ++num_blobs;
    }
    // 数据块离开分片时扣除，不能按映射数推算。
    void rm_blob() {
      --num_blobs;
    }

    // 将当前分片的映射、数据块、条目和字节数累加到调用方统计。
    virtual void add_stats(uint64_t *extents,
                           uint64_t *blobs,
                           uint64_t *buffers,
                           uint64_t *bytes) = 0;

    // 锁内检查的是已记账字节，零字节仍可能存在历史条目。
    bool empty() {
      std::lock_guard l(lock);
      return _get_bytes() == 0;
    }
  };

  // 将请求字节和操作次数折算成成本，分别限制普通提交和延迟写积压。
  class BlueStoreThrottle {
#if defined(WITH_LTTNG)
    const std::chrono::time_point<ceph::mono_clock> time_base = ceph::mono_clock::now();

    // Time of last chosen io (microseconds)
    std::atomic<uint64_t> previous_emitted_tp_time_mono_mcs = {0};
    std::atomic<uint64_t> ios_started_since_last_traced = {0};
    std::atomic<uint64_t> ios_completed_since_last_traced = {0};

    std::atomic_uint pending_kv_ios = {0};
    std::atomic_uint pending_deferred_ios = {0};

    // Min period between trace points (microseconds)
    std::atomic<uint64_t> trace_period_mcs = {0};

    bool should_trace(
      uint64_t *started,
      uint64_t *completed) {
      uint64_t min_period_mcs = trace_period_mcs.load(
	std::memory_order_relaxed);

      if (min_period_mcs == 0) {
	*started = 1;
	*completed = ios_completed_since_last_traced.exchange(0);
	return true;
      } else {
	ios_started_since_last_traced++;
	auto now_mcs = ceph::to_microseconds<uint64_t>(
	  ceph::mono_clock::now() - time_base);
	uint64_t previous_mcs = previous_emitted_tp_time_mono_mcs;
	uint64_t period_mcs = now_mcs - previous_mcs;
	if (period_mcs > min_period_mcs) {
	  if (previous_emitted_tp_time_mono_mcs.compare_exchange_strong(
		previous_mcs, now_mcs)) {
	    // This would be racy at a sufficiently extreme trace rate, but isn't
	    // worth the overhead of doing it more carefully.
	    *started = ios_started_since_last_traced.exchange(0);
	    *completed = ios_completed_since_last_traced.exchange(0);
	    return true;
	  }
	}
	return false;
      }
    }
#endif

#if defined(WITH_LTTNG)
    void emit_initial_tracepoint(
      KeyValueDB &db,
      TransContext &txc,
      ceph::mono_clock::time_point);
#else
    void emit_initial_tracepoint(
      KeyValueDB &db,
      TransContext &txc,
      ceph::mono_clock::time_point) {}
#endif

    // 同步线程在等待数据库同步提交之前批量归还这部分额度。
    Throttle throttle_bytes;           ///< submit to commit
    // 只有携带延迟记录的事务再扣一份成本，延迟设备写完成才归还。
    Throttle throttle_deferred_bytes;  ///< submit to deferred complete

  public:
    // 更新峰值与对应时间时共用此锁，阻塞申请额度前先解锁。
    ceph::mutex lock = ceph::make_mutex("BlueStoreThrottle::max_lock");

    // 进入限流的事务数随同步线程批量归还额度而下降。
    std::atomic<uint64_t> transactions = 0;

    int64_t  bytes_observed_max = 0;
    utime_t  bytes_max_ts;
    uint64_t transactions_observed_max = 0;
    utime_t  transactions_max_ts;

    // 只查询普通提交占用的折算字节数。
    uint64_t get_current() {
      return throttle_bytes.get_current();
    }

  public:
    // 两个限流器先创建，再从同一份配置设置上限。
    BlueStoreThrottle(CephContext *cct) :
      throttle_bytes(cct, "bluestore_throttle_bytes", 0),
      throttle_deferred_bytes(cct, "bluestore_throttle_deferred_bytes", 0)
    {
      reset_throttle(cct->_conf);
    }

#if defined(WITH_LTTNG)
    void complete_kv(TransContext &txc);
    void complete(TransContext &txc);
#else
    void complete_kv(TransContext &txc) {}
    void complete(TransContext &txc) {}
#endif

    ceph::mono_clock::duration log_state_latency(
      TransContext &txc, PerfCounters *logger, int state);
    // 普通额度可以阻塞等待，返回假只表示延迟额度暂时不足。
    bool try_start_transaction(
      KeyValueDB &db,
      TransContext &txc,
      ceph::mono_clock::time_point);
    // 调用方先催交积压写，再阻塞补取延迟额度，不重复扣普通额度。
    void finish_start_transaction(
      KeyValueDB &db,
      TransContext &txc,
      ceph::mono_clock::time_point);
    // 按同步线程摘走的一批事务归还成本并扣减计数。
    void release_kv_throttle(uint64_t cost, uint64_t txcs) {
      throttle_bytes.put(cost);
      transactions -= txcs;
    }
    // 按延迟批次的实际事务成本唤醒等待额度的提交者。
    void release_deferred_throttle(uint64_t cost) {
      throttle_deferred_bytes.put(cost);
    }
    // 占用越过中点就可以提前发批，无需等到事务数阈值。
    bool should_submit_deferred() {
      return throttle_deferred_bytes.past_midpoint();
    }
    // 配置变更时分别更新两个等待队列的上限。
    void reset_throttle(const ConfigProxy &conf) {
      throttle_bytes.reset_max(conf->bluestore_throttle_bytes);
      // 延迟写上限包含普通预算，配置的延迟额度是额外余量。
      throttle_deferred_bytes.reset_max(
	conf->bluestore_throttle_bytes +
	conf->bluestore_throttle_deferred_bytes);
#if defined(WITH_LTTNG)
      double rate = conf.get_val<double>("bluestore_throttle_trace_rate");
      trace_period_mcs = rate > 0 ? std::floor((1/rate) * 1000000.0) : 0;
#endif
    }
  } throttle;

  // 同步线程负责设备刷盘、提交尚未提交的事务和等待数据库同步。
  struct KVSyncThread : public Thread {
    // 借用启动线程的存储实例，关闭数据库前必须结束线程。
    BlueStore *store;
    explicit KVSyncThread(BlueStore *s) : store(s) {}
    // 将线程入口交给持续消费提交队列的循环。
    void *entry() override {
      store->_kv_sync_thread();
      return NULL;
    }
  };
  // 收尾线程接收已同步批次，推进通知和延迟写清理。
  struct KVFinalizeThread : public Thread {
    // 与同步线程共享存储实例，通过独立队列移交批次。
    BlueStore *store;
    explicit KVFinalizeThread(BlueStore *s) : store(s) {}
    // 在收尾线程中重入事务状态机，避免同步线程承担回调排队工作。
    void *entry() override {
      store->_kv_finalize_thread();
      return NULL;
    }
  };

  // --------------------------------------------------------
  // members
private:
  // 启用时由内部文件系统承载数据库文件。
  BlueFS *bluefs = nullptr;
  // 设备是否由数据和数据库共用决定同步时能否借用同一次刷盘。
  bluefs_layout_t bluefs_layout;
  utime_t next_dump_on_bluefs_alloc_failure;

  // 对象元数据、分配变化和延迟写记录在这里组成键值事务。
  KeyValueDB *db = nullptr;
  // 普通数据写和延迟写最终都提交到主块设备。
  BlockDevice *bdev = nullptr;
  // 持久化的空闲空间管理方式决定启动时如何恢复分配状态。
  std::string freelist_type;
  // 采用持久化空闲表时，分配与释放随对象事务一起更新。
  FreelistManager *fm = nullptr;

  std::string ebd_health_alert; ///< used to report ExtBlkDev plugin problem up the health chain

  // 在内存选择可用物理区间，旧块需等顺序器允许才可归还。
  Allocator *alloc = nullptr;   ///< allocator consumed by BlueStore
  // 记录内部文件系统使用的分配器以及与主分配器的共享关系。
  bluefs_shared_alloc_context_t shared_alloc; ///< consumed by BlueFS (may be == alloc)

  // 存储实例标识用于核对目录和设备是否匹配。
  uuid_d fsid;
  // 目录描述符是打开实例文件的相对路径基准，负值表示未打开。
  int path_fd = -1;  ///< open handle to $path
  // 挂载期间保留加锁的标识文件，阻止另一实例同时占用。
  int fsid_fd = -1;  ///< open handle (locked) to $path/fsid
  // 正常挂载在恢复流程和后台线程启动后置位，失败清理据此判断是否拆除资源。
  bool mounted = false;

  // 分配恢复默认严格解码，跳过损坏节点必须由调用方明确选择。
  // Whether a caller may tolerate undecodable onodes during allocation recovery
  enum class alloc_recovery_policy_t {
    // 正常挂载要求完整恢复，不能把无法解码的对象占用当作空闲。
    strict,
    // 允许跳过还受配置约束，仅适合不会写回分配结果的分析路径。
    tolerate_corrupt_onodes,
  };

  // store open_db options:
  // 关闭时需区分数据库是否以只读方式打开。
  bool db_was_opened_read_only = true;
  // 标记关闭时是否还需将分配状态写回文件。
  bool need_to_destage_allocation_file = false;

  // 保存本次打开指定的恢复策略，避免默认忽略缺失的物理引用。
  alloc_recovery_policy_t alloc_recovery_policy = alloc_recovery_policy_t::strict;
  // 并发扫描时分别发现的不可解码节点汇总到同一计数。
  std::atomic<uint64_t> alloc_recovery_skipped_onodes = {0};
  // 由恢复路径统一判断是否允许跳过损坏节点。
  bool _alloc_recovery_tolerates_corruption() const;

  // 查找集合共享读锁，创建、删除和转移待建集合时独占修改集合表。
  ///< rwlock to protect coll_map/new_coll_map
  ceph::shared_mutex coll_lock = ceph::make_shared_mutex("BlueStore::coll_lock");
  // 正式集合表以集合标识为键，持有可供事务使用的引用。
  mempool::bluestore_cache_other::unordered_map<coll_t, CollectionRef> coll_map;
  // 打开集合时记录是否遇到异常，供后续调用方检查。
  bool collections_had_errors = false;
  // 先为待建集合保留句柄，创建操作生效后再进入正式表。
  std::map<coll_t,CollectionRef> new_coll_map;

  // 集合选择的数据分片负责缓冲区间的淘汰和记账。
  mempool::bluestore_cache_buffer::vector<BufferCacheShard*> buffer_cache_shards;
  // 对象节点另用一组分片，容量按节点数调节。
  mempool::bluestore_cache_onode::vector<OnodeCacheShard*> onode_cache_shards;

public:
  struct CacheStatsSnapshot {
    using tavg_t = std::pair<uint64_t, uint64_t>; // that's in fact a result of PerfCounters::get_tavg_ns

    ceph::mono_time timestamp;
    uint64_t onode_hits;
    uint64_t onode_misses;
    tavg_t onode_miss_latency;
    uint64_t onode_shard_hits;
    uint64_t onode_shard_misses;
    tavg_t onode_shard_miss_latency;
    uint64_t buffer_hit_bytes;
    uint64_t buffer_miss_bytes;
    tavg_t buffer_miss_latency;

    CacheStatsSnapshot()
      : timestamp(ceph::mono_clock::zero()),
        onode_hits(0), onode_misses(0), onode_miss_latency({0,0}),
        onode_shard_hits(0), onode_shard_misses(0), onode_shard_miss_latency({0,0}),
        buffer_hit_bytes(0), buffer_miss_bytes(0), buffer_miss_latency({0,0}) {}

    CacheStatsSnapshot delta(const CacheStatsSnapshot& older) const {
      auto sub = [](uint64_t a, uint64_t b) { return a >= b ? a - b : 0; };
      auto sub_tavg = [&](const tavg_t& a, const tavg_t& b) { return tavg_t(sub(a.first, b.first), sub(a.second, b.second)); };
      CacheStatsSnapshot d;
      d.timestamp = timestamp;
      d.onode_hits = sub(onode_hits, older.onode_hits);
      d.onode_misses = sub(onode_misses, older.onode_misses);
      d.onode_miss_latency = sub_tavg(onode_miss_latency, older.onode_miss_latency);
      d.onode_shard_hits = sub(onode_shard_hits, older.onode_shard_hits);
      d.onode_shard_misses = sub(onode_shard_misses, older.onode_shard_misses);
      d.onode_shard_miss_latency = sub_tavg(onode_shard_miss_latency, older.onode_shard_miss_latency);
      d.buffer_hit_bytes = sub(buffer_hit_bytes, older.buffer_hit_bytes);
      d.buffer_miss_bytes = sub(buffer_miss_bytes, older.buffer_miss_bytes);
      d.buffer_miss_latency = sub_tavg(buffer_miss_latency, older.buffer_miss_latency);
      return d;
    }
  };

private:
  ceph::mutex cache_stats_lock = ceph::make_mutex("BlueStore::cache_stats_lock");
  std::deque<CacheStatsSnapshot> cache_stats_snapshots;
  static constexpr size_t MAX_CACHE_SNAPSHOTS = 5;

  /// take a fresh cache-stats snapshot and return it alongside the
  /// most-recent and oldest snapshots retained for short/long term tracking
  void get_snapshot_windows(CacheStatsSnapshot& current,
                            CacheStatsSnapshot& most_recent,
                            CacheStatsSnapshot& oldest);


  // 同一集合删除与重建可能相遇，锁内登记或取回旧顺序器。
  /// protect zombie_osr_set
  ceph::mutex zombie_osr_lock = ceph::make_mutex("BlueStore::zombie_osr_lock");
  // 仅新建顺序器时递增，复用已有顺序器保留其编号。
  uint32_t next_sequencer_id = 0;
  // 集合从正式表移除后仍保留顺序器，防止重建后越过旧写。
  std::map<coll_t,OpSequencerRef> zombie_osr_set; ///< std::set of OpSequencers for deleted collections

  // 最近分出的对象内部编号随新节点分配推进。
  std::atomic<uint64_t> nid_last = {0};
  // 事务触及预留上界时交同步线程扩充编号范围。
  std::atomic<uint64_t> nid_max = {0};
  // 共享数据块有独立的编号序列。
  std::atomic<uint64_t> blobid_last = {0};
  // 共享编号也须在持久化预留范围内才能走直接提交路径。
  std::atomic<uint64_t> blobid_max = {0};

  // 全局锁保护待提交顺序器列表和上次尝试时间，单个批次另用顺序器自己的锁。
  ceph::mutex deferred_lock = ceph::make_mutex("BlueStore::deferred_lock");
  ceph::mutex atomic_alloc_and_submit_lock =
      ceph::make_mutex("BlueStore::atomic_alloc_and_submit_lock");
  // 为延迟记录生成键，同一事务的多次覆盖共用一个序号。
  std::atomic<uint64_t> deferred_seq = {0};
  // 扫描时先在全局锁下取强引用，再解锁逐个检查待发批次。
  std::unique_ptr<deferred_osr_queue_t> deferred_queue; ///< osr's with deferred io pending
  // 统计尚未转入运行批次的事务数，一个顺序器可贡献多笔。
  std::atomic_int deferred_queue_size = {0};         ///< num txc's queued across all osrs
  // 排空或限流受阻时递增，促使延迟写和同步线程尽快推进。
  std::atomic_int deferred_aggressive = {0}; ///< aggressive wakeup of kv thread
  // 集合未提供回调队列时由此执行异步可读和提交通知。
  Finisher  finisher;
  // 记录最近一次尝试提交的时刻，即使当次没有可发批次也更新。
  utime_t  deferred_last_submitted = utime_t();

  // 消费准备就绪的事务和设备已完成的延迟批次。
  KVSyncThread kv_sync_thread;
  // 生产者入队和同步线程换出整批工作共用此锁，刷盘时释放。
  ceph::mutex kv_lock = ceph::make_mutex("BlueStore::kv_lock");
  // 入队方按运行标志决定是否唤醒同步线程。
  ceph::condition_variable kv_cond;
  // 仅打开数据库环境时跳过完整挂载才有的资源收尾。
  bool _kv_only = false;
  // 启动方据此确认同步线程进入工作循环。
  bool kv_sync_started = false;
  // 请求同步循环在没有待处理工作时退出。
  bool kv_stop = false;
  // 单独记录收尾线程就绪，避免把同步线程启动当作两者均就绪。
  bool kv_finalize_started = false;
  // 收尾队列排空后允许收尾线程退出。
  bool kv_finalize_stop = false;
  // 所有就绪事务都进此队列，包括还需同步线程代交的子集。
  std::deque<TransContext*> kv_queue;             ///< ready, already submitted
  // 仅保留未直接提交的事务，顺序受前序写和编号预留约束。
  std::deque<TransContext*> kv_queue_unsubmitted; ///< ready, need submit by kv thread
  // 同步线程换出的当前批次在同步成功后整体移交收尾线程。
  std::deque<TransContext*> kv_committing;        ///< currently syncing
  // 延迟设备写已经返回，仍需确认数据稳定才能删除重放键。
  std::deque<DeferredBatch*> deferred_done_queue;   ///< deferred ios done
  // 锁内合并重复唤醒，线程准备等待时恢复可唤醒状态。
  bool kv_sync_in_progress = false;

  // 消费已提交事务与已清理延迟记录的批次。
  KVFinalizeThread kv_finalize_thread;
  // 收尾线程换出两条队列后解锁，再调用可能销毁事务的状态机。
  ceph::mutex kv_finalize_lock = ceph::make_mutex("BlueStore::kv_finalize_lock");
  // 同步线程移交批次或关闭时唤醒收尾循环。
  ceph::condition_variable kv_finalize_cond;
  // 等待转入提交完成状态并分发回调的普通事务。
  std::deque<TransContext*> kv_committing_to_finalize;   ///< pending finalization
  // 已满足稳定性要求且清理事务已同步，可结束对应延迟写。
  std::deque<DeferredBatch*> deferred_stable_to_finalize; ///< pending finalization
  // 标记收尾循环正在工作，避免每次移交都重复通知。
  bool kv_finalize_in_progress = false;

  PerfCounters *logger = nullptr;

  // 删除集合后暂存引用，收尾线程再检查是否可以回收。
  std::list<CollectionRef> removed_collections;

  ceph::shared_mutex debug_read_error_lock =
    ceph::make_shared_mutex("BlueStore::debug_read_error_lock");
  std::set<ghobject_t> debug_data_error_objects;
  std::set<ghobject_t> debug_mdata_error_objects;

  // 新数据的默认校验类型可随配置改变。
  std::atomic<int> csum_type = {Checksummer::CSUM_CRC32C};

  // 设备块字节数用于对齐读写，可能小于最小空间分配单位。
  uint64_t block_size = 0;     ///< block size of block device (power of 2)
  // 与偏移按位相与可清除块内低位，得到所在块的起点。
  uint64_t block_mask = 0;     ///< mask to get just the block offset
  // 块大小为二的幂，可用移位在块号和字节偏移间转换。
  size_t block_size_order = 0; ///< bits to shift to get block size
  // 按设备报告的字节数选择合适的请求粒度。
  uint64_t optimal_io_size = 0;///< best performance io size for block device

  // 空间按此字节粒度分配，非对齐覆盖可能需要保留相邻旧数据。
  uint64_t min_alloc_size;     ///< minimum allocation unit (power of 2)
  // 由最小分配单位的尾零数得到换算位数。
  uint8_t  min_alloc_size_order = 0;///< bits to shift to get min_alloc_size
  // 低位掩码与偏移或长度相与为零时满足分配对齐。
  uint64_t min_alloc_size_mask;///< mask for fast checking of allocation alignment
  static_assert(std::numeric_limits<uint8_t>::max() >
		std::numeric_limits<decltype(min_alloc_size)>::digits,
		"not enough bits for min_alloc_size");
  // 克隆时允许按实际范围减少需要共享的数据块。
  bool elastic_shared_blobs = false; ///< use smart ExtentMap::dup to reduce shared blob count
  // 普通写入口据此选择传统布局或第二版写入器。
  bool use_write_v2 = false; ///< use new write path
  bool debug_extent_map_encode_check = false;

  // 布局编号会写入数据库，改变数值会使旧数据按错误前缀查找。
  enum {
    // Please preserve the order since it's DB persistent
    // 旧布局共用键空间。
    OMAP_BULK = 0,
    // 按池划分键空间，使同池记录相邻。
    OMAP_PER_POOL = 1,
    // 进一步按归置组组织对象映射键。
    OMAP_PER_PG = 2,
    } per_pool_omap = OMAP_BULK;

  // 单次分配的上界与最小对齐单位分别配置。
  ///< maximum allocation unit (power of 2)
  std::atomic<uint64_t> max_alloc_size = {0};

  // 收尾线程按全局待发事务数判断是否催交延迟写。
  ///< number threshold for forced deferred writes
  std::atomic<int> deferred_batch_ops = {0};

  // 以字节数判断是否倾向延迟写，仍须满足具体布局的复用条件。
  ///< size threshold for forced deferred writes
  std::atomic<uint64_t> prefer_deferred_size = {0};

  // 每次操作折算为字节成本，计算时还要计入一次数据库提交。
  ///< approx cost per io, in bytes
  std::atomic<uint64_t> throttle_cost_per_io = {0};

  // 默认压缩模式与对象分配提示共同决定是否尝试压缩。
  std::atomic<Compressor::CompressionMode> comp_mode =
    {Compressor::COMP_NONE}; ///< compression mode
  // 未指定池级算法时使用的压缩器编号。
  std::atomic<int> def_compressor_alg = {Compressor::COMP_ALG_NONE};
  // 按算法编号查找压缩器，读取旧数据时需匹配原算法。
  std::vector<CompressorRef> compressors;
  // 太小的数据块可跳过压缩以减少额外开销。
  std::atomic<uint64_t> comp_min_blob_size = {0};
  // 限制压缩块的目标字节数，避免单次解压范围过大。
  std::atomic<uint64_t> comp_max_blob_size = {0};

  // 限制常规数据块大小，较长写入可分成多个块。
  std::atomic<uint64_t> max_blob_size = {0};  ///< maximum blob size
  // 零使用旧版节点编码，非零时启用分段编码。
  std::atomic<uint32_t> segment_size = {0}; ///< snapshot of conf value "bluestore_onode_segment_size"
                                            /// When 0 onode_bluestore_t v2 is in force, otherwise v3 is used.
                                            /// Ability to disable is important for efficient testing.

  // 统计当前队列中带普通设备写的事务数，用来决定是否刷盘。
  uint64_t kv_ios = 0;
  // 同步线程换出队列时一并取走累计成本，供批量归还。
  uint64_t kv_throttle_costs = 0;
  // 与成本对应的事务笔数，用于扣减限流中的事务计数。
  uint64_t kv_throttle_txcs = 0;

  // cache trim control
  // 调整前的总字节预算由元数据、键值库和对象数据分摊。
  uint64_t cache_size = 0;       ///< total cache size
  // 元数据预算还需按每个节点的估计开销换算成条目数。
  double cache_meta_ratio = 0;   ///< cache ratio dedicated to metadata
  // 为数据库缓存预留的预算占比。
  double cache_kv_ratio = 0;     ///< cache ratio dedicated to kv (e.g., rocksdb)
  // 允许单独给数据库的对象节点列族分配预算。
  double cache_kv_onode_ratio = 0; ///< cache ratio dedicated to kv onodes (e.g., rocksdb onode CF)
  // 缓存对象内容的份额最终分摊到数据分片。
  double cache_data_ratio = 0;   ///< cache ratio dedicated to object data
  // 启用时由后台线程根据占用重新分配各类缓存预算。
  bool cache_autotune = false;   ///< cache autotune setting
  // 年龄桶每隔指定秒数轮转一次。
  double cache_age_bin_interval = 0; ///< time to wait between cache age bin rotations
  // 启用时根据各分片持有字节数加权分配数据预算。
  std::atomic<bool> cache_data_shard_weighted = {true}; ///< size data cache shards by the bytes they hold
  // 缓存类别之间重新平衡的时间间隔，单位为秒。
  double cache_autotune_interval = 0; ///< time to wait between cache rebalancing
  // 各向量依次给出中间优先级的年龄桶右边界。
  std::vector<uint64_t> kv_bins; ///< kv autotune bins
  // 独立列族可使用不同于主数据库缓存的年龄分组。
  std::vector<uint64_t> kv_onode_bins; ///< kv onode autotune bins
  // 节点年龄统计用于估计元数据各优先级的需求。
  std::vector<uint64_t> meta_bins; ///< meta autotune bins
  // 数据年龄统计按保留字节数计入需求。
  std::vector<uint64_t> data_bins; ///< data autotune bins
  // 自动调节以整个进程的目标内存为基准。
  uint64_t osd_memory_target = 0;   ///< OSD memory target when autotuning cache
  // 估算缓存余量时为非缓存开销预留基础字节数。
  uint64_t osd_memory_base = 0;     ///< OSD base memory when autotuning cache
  // 按预计碎片比例折减可用内存。
  double osd_memory_expected_fragmentation = 0; ///< expected memory fragmentation
  // 约束自动收缩时仍应保留的缓存字节数。
  uint64_t osd_memory_cache_min = 0; ///< Min memory to assign when autotuning cache
  // 重新估算总预算的周期与各类缓存间的再平衡周期独立。
  double osd_memory_cache_resize_interval = 0; ///< Time to wait between cache resizing 
  // 低负载下由后台线程按秒检查，防止延迟写一直凑不齐批次。
  double max_defer_interval = 0; ///< Time to wait between last deferred submit
  // 通过版本变化让后台线程识别需要重读的设置。
  std::atomic<uint32_t> config_changed = {0}; ///< Counter to determine if there is a configuration change.

  // caching of bdev_label
  // 仅在存在有效标签位置时使用缓存的设备标签。
  bluestore_bdev_label_t bdev_label;                 // this value is valid if
  // 保存已验证副本的字节位置，供后续更新。
  std::vector<uint64_t>  bdev_label_valid_locations; // this has any elements
  // 标记主设备采用多副本标签布局。
  bool bdev_label_multi = false;
  // 多副本按代次选择新值，负值表示尚无有效代次。
  int64_t bdev_label_epoch = -1;
  // 控制校验时是否要求所有预期副本都存在。
  bool bluestore_bdev_label_require_all = false;
  // 非零时保留扩容前的边界，以便恢复分配器时加入新增空间。
  uint64_t before_expansion_bdev_size = 0; // having non-zero indicates we need
                                           // to expand allocator in NCB mode,
                                           // perhaps could be removed when
                                           // https://tracker.ceph.com/issues/70008
                                           // is resolved.

  // 按池编号维护独立的内存空间统计。
  typedef std::map<uint64_t, volatile_statfs> osd_pools_map;

  // 更新全局与池级统计时共用锁，防止并发增量丢失。
  ceph::mutex vstatfs_lock = ceph::make_mutex("BlueStore::vstatfs_lock");
  // 汇总运行中的存储空间变化，供容量查询发布快照。
  volatile_statfs vstatfs;
  // 每笔事务按所属池合并增量。
  osd_pools_map osd_pools; // protected by vstatfs_lock as well

  // 兼容仅保存全局空间统计的旧布局。
  bool per_pool_stat_collection = true;

  AdminSocketHook* asok_hook = nullptr;

  // 控制分配查找是否利用上次搜索位置。
  bool use_last_allocator_lookup_position = true;

  // 后台线程按不同周期轮转年龄桶、重分预算并催交低流量下的延迟写。
  struct MempoolThread : public Thread {
  public:
    // 线程借用存储实例访问各分片，关闭时须先等线程退出。
    BlueStore *store;

    // 定时等待可被关闭请求提前唤醒。
    ceph::condition_variable cond;
    // 检查退出条件和进入等待共用锁，避免关闭通知落在两者之间。
    ceph::mutex lock = ceph::make_mutex("BlueStore::MempoolThread::lock");
    // 置位后工作循环不再开始下一轮调节。
    bool stop = false;
    // 数据库提供分桶接口时才参与年龄统计。
    std::shared_ptr<PriorityCache::PriCache> binned_kv_cache = nullptr;
    // 节点列族可独立接入预算管理，空指针表示没有此接口。
    std::shared_ptr<PriorityCache::PriCache> binned_kv_onode_cache = nullptr;
    // 未启用优先级管理时仍可按配置直接调整分片。
    std::shared_ptr<PriorityCache::Manager> pcm = nullptr;

    // 把内存池实际占用换算为各优先级还需要申请的字节数。
    struct MempoolCache : public PriorityCache::PriCache {
      // 子类借此访问同一存储实例的节点或数据分片。
      BlueStore *store;
      // 以优先级为下标保存对应年龄区间的右端点。
      uint64_t bins[PriorityCache::Priority::LAST+1] = {0};
      // 本轮已分配的预算按优先级累计，申请时只补差额。
      int64_t cache_bytes[PriorityCache::Priority::LAST+1] = {0};
      // 提交后的预算与本轮仍在调整的分项分开保存。
      int64_t committed_bytes = 0;
      // 管理器平衡各缓存时参考的目标份额。
      double cache_ratio = 0;

      // 绑定实例后由具体缓存解释占用和年龄单位。
      MempoolCache(BlueStore *s) : store(s) {};

      // 返回该类缓存当前占用的总字节数。
      virtual uint64_t _get_used_bytes() const = 0;
      // 汇总指定年龄窗口，右端桶不参与计算。
      virtual uint64_t _sum_bins(uint32_t start, uint32_t end) const = 0;

      /// Ask for `scale` of the binned bytes by age and for the rest of the
      /// bytes used at LAST.
      // 按比例折算分桶需求，返回尚缺字节或不支持该优先级的错误。
      int64_t _request_cache_bytes(
          PriorityCache::Priority pri, double scale) const {
        // 同一轮可能多次分配，已有额度不能重复申请。
        int64_t assigned = get_cache_bytes(pri);

        switch (pri) {
        // 最高优先级没有对应的年龄区间，走末尾的不支持返回。
        case PriorityCache::Priority::PRI0:
	  {
            // BlueStore caches currently don't put anything in PRI0
	    break;
	  }
        // 最低优先级接收总占用中未由缩放后的年龄桶解释的部分。
        case PriorityCache::Priority::LAST:
          {
            // 取整个窗口的容量，实际求和时由分片限制有效范围。
            uint32_t max = get_bin_count();
	    int64_t request = _get_used_bytes() -
	      static_cast<int64_t>(_sum_bins(0, max) * scale);
            // 预算已经覆盖需求时返回零，不在申请阶段扣回差额。
            return(request > assigned) ? request - assigned : 0;
          }
        default:
	  {
	    // 中间优先级必须有合法前驱，才能确定本档起点。
	    ceph_assert(pri > 0 && pri < PriorityCache::Priority::LAST);
            auto prev_pri = static_cast<PriorityCache::Priority>(pri - 1);
            // 上一档的右边界也是本档第一个桶。
            uint64_t start = get_bins(prev_pri);
            uint64_t end = get_bins(pri);
            // 只缩放本档覆盖的部分，避免重复计算更热的数据。
            int64_t request =
              static_cast<int64_t>(_sum_bins(start, end) * scale);
            // 仅申请超过已分配额度的正差额。
            return(request > assigned) ? request - assigned : 0;
	  }
	}
        // 显式区分不支持的档位和需求恰好为零。
        return -EOPNOTSUPP;
      }

      // 默认完全按实测年龄分布申请，数据缓存可覆盖这一策略。
      virtual int64_t request_cache_bytes(
          PriorityCache::Priority pri, uint64_t total_cache) const {
        return _request_cache_bytes(pri, 1.0);
      }
 
      // 查询单档预算供本轮增量分配使用。
      virtual int64_t get_cache_bytes(PriorityCache::Priority pri) const {
        return cache_bytes[pri];
      }
      // 汇总所有档位得到尚未按分配粒度取整的预算。
      virtual int64_t get_cache_bytes() const { 
        int64_t total = 0;

        // 两端的特殊优先级也可能已有分配，须一并计入。
        for (int i = 0; i < PriorityCache::Priority::LAST + 1; i++) {
          PriorityCache::Priority pri = static_cast<PriorityCache::Priority>(i);
          total += get_cache_bytes(pri);
        }
        return total;
      }
      // 新一轮分配时可直接重置某档额度。
      virtual void set_cache_bytes(PriorityCache::Priority pri, int64_t bytes) {
        cache_bytes[pri] = bytes;
      }
      // 管理器追加份额时保留该档先前分配。
      virtual void add_cache_bytes(PriorityCache::Priority pri, int64_t bytes) {
        cache_bytes[pri] += bytes;
      }
      // 将各档合计按管理器的分配粒度换算，保存本轮最终字节数。
      virtual int64_t commit_cache_size(uint64_t total_cache) {
        committed_bytes = PriorityCache::get_chunk(
            get_cache_bytes(), total_cache);
        return committed_bytes;
      }
      // 分片调节使用最近提交值，避免读取中间分配结果。
      virtual int64_t get_committed_size() const {
        return committed_bytes;
      }
      // 只有中间档有显式边界，首档返回零使下一档从最新桶开始。
      virtual uint64_t get_bins(PriorityCache::Priority pri) const {
        if (pri > PriorityCache::Priority::PRI0 &&
            pri < PriorityCache::Priority::LAST) {
          return bins[pri];
        }
        return 0;
      }
      // 变更某档边界后按全部档位重新确定窗口大小。
      virtual void set_bins(PriorityCache::Priority pri, uint64_t end_bin) {
        // 两个特殊档位不接收年龄边界设置。
        if (pri <= PriorityCache::Priority::PRI0 ||
            pri >= PriorityCache::Priority::LAST) {
          return;
        }
        bins[pri] = end_bin;
        uint64_t max = 0;
        // 重新查找最远边界，原最大值缩小时也能同步缩短窗口。
        for (int pri = 1; pri < PriorityCache::Priority::LAST; pri++) {
          if (bins[pri] > max) {
            max = bins[pri];
          }
        }
        // 让实际分片拥有足够多的桶覆盖全部配置区间。
        set_bin_count(max);
      }
      // 从配置批量导入边界，只在全部更新后调整一次容量。
      virtual void import_bins(const std::vector<uint64_t> &bins_v) {
        uint64_t max = 0;
        // 逐个设置中间档，配置数组从首个中间档开始编号。
        for (int pri = 1; pri < PriorityCache::Priority::LAST; pri++) {
          unsigned i = (unsigned) pri - 1;
          // 配置项存在时同时维护需要保留的最大桶数。
          if (i < bins_v.size()) {
            bins[pri] = bins_v[i];
            if (bins[pri] > max) {
              max = bins[pri];
            }
          } else {
            // 缺失项清零，避免沿用上次较长配置的尾部。
            bins[pri] = 0;
          }
        }
        // 一次性将最大右端点下发给各分片。
        set_bin_count(max);
      }
      // 读取该类缓存参与预算分配的份额。
      virtual double get_cache_ratio() const {
        return cache_ratio;
      }
      // 重新平衡前接受存储实例最新的比例配置。
      virtual void set_cache_ratio(double ratio) {
        cache_ratio = ratio;
      }
      // 向优先级管理器标识缓存类别。
      virtual std::string get_cache_name() const = 0;
      // 由具体分片给出年龄窗口容量。
      virtual uint32_t get_bin_count() const = 0;
      // 子类负责将窗口调整传递给对应分片。
      virtual void set_bin_count(uint32_t count) = 0;
    };

    // 节点缓存按条目限制容量，需从多个内存池估算每个节点的开销。
    struct MetaCache : public MempoolCache {
      // 复用存储实例中的节点分片参与调优。
      MetaCache(BlueStore *s) : MempoolCache(s) {};

      // 获取节点分片使用的统一窗口宽度。
      virtual uint32_t get_bin_count() const;
      // 同步调整各节点分片的历史容量。
      virtual void set_bin_count(uint32_t count);
      // 把映射、数据块描述和节点等附属结构一起计入元数据开销。
      virtual uint64_t _get_used_bytes() const {
        return mempool::bluestore_blob::allocated_bytes() +
          mempool::bluestore_extent::allocated_bytes() +
          mempool::bluestore_cache_buffer::allocated_bytes() +
          mempool::bluestore_cache_meta::allocated_bytes() +
          mempool::bluestore_cache_other::allocated_bytes() +
	   mempool::bluestore_cache_onode::allocated_bytes() +
          mempool::bluestore_shared_blob::allocated_bytes() +
          mempool::bluestore_inline_bl::allocated_bytes();
      }
      // 推进节点分片的年龄窗口。
      virtual void shift_bins();
      // 汇总指定年龄段对应的元数据需求。
      virtual uint64_t _sum_bins(uint32_t start, uint32_t end) const;
      // 注册到管理器时与对象内容缓存区分。
      virtual std::string get_cache_name() const {
        return "BlueStore Meta Cache";
      }
      // 用节点内存池的实例数作为摊销分母。
      uint64_t _get_num_onodes() const {
        uint64_t onode_num =
            mempool::bluestore_cache_onode::allocated_items();
        // 分母至少取二，启动时没有节点也可计算。
        return (2 > onode_num) ? 2 : onode_num;
      }
      // 用综合元数据字节数估算每个节点的平均成本。
      double get_bytes_per_onode() const {
        return (double)_get_used_bytes() / (double)_get_num_onodes();
      }
    };
    // 线程保留元数据缓存接口，便于按平均成本换算分片上限。
    std::shared_ptr<MetaCache> meta_cache;

    // 对象内容直接按字节计量，各分片的实际负载可能相差很大。
    struct DataCache : public MempoolCache {
      // 借用存储中的数据分片，不另建数据副本。
      DataCache(BlueStore *s) : MempoolCache(s) {};

      // 所有分片统一设置容量，读取首分片要求已经建立分片。
      virtual uint32_t get_bin_count() const {
        return store->buffer_cache_shards[0]->get_bin_count();
      }
      // 调整时逐个更新分片，保持年龄桶下标含义一致。
      virtual void set_bin_count(uint32_t count) {
        for (auto i : store->buffer_cache_shards) {
          i->set_bin_count(count);
        }
      }
      // 把各分片的字节采样相加，结果用于估算预算。
      virtual uint64_t _get_used_bytes() const {
        uint64_t bytes = 0;
        // 依次读取各分片，采样期间其他分片仍可能变化。
        for (auto i : store->buffer_cache_shards) {
          bytes += i->_get_bytes();
        }
        return bytes; 
      }
      // 每轮让所有数据分片各推进一个年龄桶。
      virtual void shift_bins() {
        for (auto i : store->buffer_cache_shards) {
          i->shift_bins();
        }
      }
      // 对相同年龄区间逐分片求和，得到全局保留字节数。
      virtual uint64_t _sum_bins(uint32_t start, uint32_t end) const {
        uint64_t bytes = 0;
        // 每个分片只在自身求和期间持锁。
        for (auto i : store->buffer_cache_shards) {
          bytes += i->sum_bins(start, end);
        }
        return bytes;
      }
      /// A shard keeps MIN_EVEN_RATIO of an even split whatever it holds, so
      /// a shard that receives its first PG can take data before the next
      /// resize.
      // 每个分片至少预留均分份额的八分之一，按整字节取整。
      static constexpr double MIN_EVEN_RATIO = 0.125;

      /// Split `alloc` among the shards: the floor each, the rest in
      /// proportion to the bytes held. The limits sum to at most alloc; with
      /// nothing held the split is even, and full shards at the even split
      /// stay there.
      // 以当前持有量为权重分配总预算，返回值与输入分片一一对应。
      static std::vector<uint64_t> weighted_limits(
          uint64_t alloc, const std::vector<uint64_t>& held) {
        size_t shards = held.size();
        std::vector<uint64_t> limits(shards, 0);
        // 没有分片直接返回空结果，避免计算均值时除零。
        if (shards == 0) {
          return limits;
        }
        // 先按整数均分确定每个分片的基础份额。
        uint64_t even = alloc / shards;
        uint64_t min_limit = static_cast<uint64_t>(even * MIN_EVEN_RATIO);
        // 扣去全部保底额度后只对剩余预算加权。
        uint64_t rest = alloc - min_limit * shards;
        uint64_t total_held = 0;
        // 累加所有分片的持有量作为权重分母。
        for (auto h : held) {
          total_held += h;
        }
        // 每个输出位置对应原序号的分片，便于直接设置上限。
        for (size_t s = 0; s < shards; ++s) {
          // 尚无缓存数据时没有负载依据，所有分片等额分配。
          if (total_held == 0) {
            limits[s] = even;
          } else {
            // double: rest * held overflows uint64 past 4 GiB each
            // 按字节占比追加份额，向下取整的余数不再分配。
            limits[s] = min_limit + static_cast<uint64_t>(
              static_cast<double>(rest) * held[s] / total_held);
          }
        }
        return limits;
      }

      /// The fraction of the bytes held that an even split of `alloc` would
      /// have held: a shard over its even share counts as full, one under it
      /// as is.
      // 估算若恢复均分，当前持有数据中仍能留存的比例。
      static double even_split_fraction(
          uint64_t alloc, const std::vector<uint64_t>& held) {
        size_t shards = held.size();
        // 没有分片或尚无预算时采用一倍系数，避免压低初始需求。
        if (shards == 0 || alloc == 0) {
          return 1.0;
        }
        uint64_t even = alloc / shards;
        uint64_t total = 0;
        uint64_t capped = 0;
        // 同时累计实际占用和受均分上限约束后的占用。
        for (auto h : held) {
          total += h;
          // 冷分片未用完的额度不能抵消热分片超出的字节。
          capped += std::min(h, even);
        }
        // 空缓存没有可比较样本，保持原始申请比例。
        return total ? static_cast<double>(capped) / total : 1.0;
      }

      // With weighted shard limits the cache can hold its whole commit, and
      // the autotuner commits what is held plus headroom: asking for all of
      // it by age would grow the commit at every balance out of the other
      // caches' age bins. Ask by age only for what an even split would have
      // held, as before the weighting, and for the rest at LAST, which the
      // tuner serves from the memory no cache claimed by age. The commit
      // grows into unclaimed memory and never into another cache's content.
      // 用均分下可保留的比例修正加权分片的年龄需求。
      int64_t request_cache_bytes(
          PriorityCache::Priority pri, uint64_t total_cache) const override {
        // 禁用加权时直接使用完整年龄统计。
        if (!store->cache_data_shard_weighted) {
          return _request_cache_bytes(pri, 1.0);
        }
        std::vector<uint64_t> held;
        held.reserve(store->buffer_cache_shards.size());
        // 采集各分片持有量，不为估算而同时锁住全部分片。
        for (auto i : store->buffer_cache_shards) {
          // lockless, like _get_used_bytes()
          held.push_back(i->_get_bytes());
        }
        // 用本类缓存上次提交的预算估算均分效果，避免拿全局预算作分母。
        return _request_cache_bytes(
          pri, even_split_fraction(get_committed_size(), held));
      }
      // 管理器按该名称区分数据预算和元数据预算。
      virtual std::string get_cache_name() const {
        return "BlueStore Data Cache";
      }
    };
    // 保留数据缓存调优接口，用于周期性分配和轮转。
    std::shared_ptr<DataCache> data_cache;

  public:
    // 启动线程前先为同一存储建立两类缓存接口。
    explicit MempoolThread(BlueStore *s)
      : store(s),
        meta_cache(new MetaCache(s)),
        data_cache(new DataCache(s)) {}

    // 周期循环也检查配置版本，变更后刷新内存管理参数。
    void *entry() override;
    // 仅在尚未请求停止时启动后台工作。
    void init() {
      ceph_assert(stop == false);
      create("bstore_mempool");
    }
    // 关闭时先发布停止条件，再唤醒可能处于定时等待的线程。
    void shutdown() {
      // 与循环检查停止条件使用同一把锁。
      lock.lock();
      stop = true;
      // 提前结束等待，关闭无需等下一个调优周期。
      cond.notify_all();
      // 等待线程退出前解锁，让被唤醒方能重新取得锁并检查停止条件。
      lock.unlock();
      // 确认后台不再访问分片后才允许调用方继续拆除资源。
      join();
    }

  private:
    // 将新的进程内存目标和预留量同步给已启用的管理器。
    void _update_cache_settings();
    // 节点预算换成条目上限，数据预算按均分或加权结果下发。
    void _resize_shards(bool interval_stats);

    mono_clock::time_point last_fragmentation_check;
  } mempool_thread;

  struct ClaimRangeStressThread : public Thread {
  public:
    BlueStore *store;
    ceph::condition_variable cond;
    ceph::mutex lock = ceph::make_mutex("Bluestore::ClaimRangeStressThread::lock");
    bool stop = false;

    // bluestore_debug_claim_range_stress_*, read by init() at every mount
    uint64_t max_claims = 0, claim_len = 0, free_p = 0, min_free = 0;
    uint64_t sentinel_samples = 0;
    bool write_sentinel = false;
    double interval = 0;

    explicit ClaimRangeStressThread(BlueStore *s) : store(s) {}

    void *entry() override;
    void init();
    void shutdown() {
      if (!is_started()) {
        return;
      }
      lock.lock();
      stop = true;
      cond.notify_all();
      lock.unlock();
      join();
    }
  } claim_range_stress_thread;

#ifdef WITH_BLKIN
  ZTracer::Endpoint trace_endpoint {"0.0.0.0", 0, "BlueStore"};
#endif

  // --------------------------------------------------------
  // private methods

  void _init_logger();
  void _shutdown_logger();
  int _reload_logger();

  // 先打开实例目录，后续按目录描述符访问标识文件。
  int _open_path();
  // 路径打开后的失败分支最终在此释放目录描述符。
  void _close_path();
  // 创建实例时允许新建标识文件，挂载时要求文件已存在。
  int _open_fsid(bool create);
  // 对标识文件加排他锁，失败时不得继续打开数据设备。
  int _lock_fsid();
  // 从文件读出实例标识供后续设备核对。
  int _read_fsid(uuid_d *f);
  // 将本实例标识写入已打开的标识文件。
  int _write_fsid();
  // 关闭描述符时一并结束对实例的独占。
  void _close_fsid();
  // 根据设备和配置刷新分配大小及偏好延迟写的阈值。
  void _set_alloc_sizes();
  // 按配置和分配粒度确定写入时的目标块大小。
  void _set_blob_size();
  void _set_finisher_num();
  // 选择对象映射键布局，后续按持久化格式解释。
  void _set_per_pool_omap();
  // 重新读取自动调节所需的进程内存预算。
  void _update_osd_memory_options();
  // 将查找起点策略传给空间分配器。
  void _update_allocator_lookup_policy();

  // 打开主块设备并建立异步完成路径，失败则由上层释放标识文件。
  int _open_bdev(bool create);
  // Verifies if disk space is enough for reserved + min bluefs
  // and alters the latter if needed.
  // Depends on min_alloc_size hence should be called after
  // its initialization (and outside of _open_bdev)
  // 检查主设备能否满足当前布局的容量要求。
  void _validate_bdev();
  // 结束主设备访问，调用方须先关闭依赖它的数据库。
  void _close_bdev();

  // 先准备内部文件系统及其设备，供后续格式化或挂载。
  int _minimal_open_bluefs(bool create);
  // 撤销最小打开阶段持有的内部文件系统资源。
  void _minimal_close_bluefs();
  // 按创建和只读模式准备数据库所依赖的文件系统。
  int _open_bluefs(bool create, bool read_only);
  // 数据库不再使用内部文件系统后卸载并释放它。
  void _close_bluefs();

  // 返回值报告探测错误，输出参数单独表示是否使用内部文件系统。
  int _is_bluefs(bool create, bool* ret);
  // 先只读加载分配状态，再按目标模式重开数据库，只有可写打开才允许重放。
  /*
  * opens both DB and dependant super_meta, FreelistManager and allocator
  * in the proper order
  */
  // 正常挂载在重开前收集重放键，未检查重放返回值，重开后仍会同步删除收集到的键。
  int _open_db_and_around(
    bool read_only,
    bool to_repair = false,
    alloc_recovery_policy_t policy = alloc_recovery_policy_t::strict,
    bool replay_deferred = false);
  // 关闭数据库和依赖资源，与分阶段打开路径配对。
  void _close_db_and_around();
  // 单独清理数据库外围资源，供数据库已关闭的路径使用。
  void _close_around_db();

  // 解析数据库后端和目录，供后续实例化键值库。
  int _prepare_db_environment(bool create, bool read_only,
			      std::string* kv_dir, std::string* kv_backend);

  // 正常打开与修复打开的文件锁约束不同，首次读取超级块时使用只读模式。
  /*
   * @warning to_repair_db means that we open this db to repair it, will not
   * hold the rocksdb's file lock.
   */
  int _open_db(bool create,
	       bool to_repair_db=false,
	       bool read_only = false);
  // 释放当前数据库实例，切换打开模式前也要调用。
  void _close_db();
  // 按持久化类型建立空闲空间管理器，恢复时可另行指定重建模式。
  int _open_fm(KeyValueDB::Transaction t,
               bool read_only,
               bool db_avail,
               bool fm_restore = false);
  // 分配器不再依赖空闲表后释放其管理器。
  void _close_fm();
  // 将目标设备容量对应的空闲表元数据写回数据库。
  int _write_out_fm_meta(uint64_t target_size);
  // 创建供主设备分配空间的内存分配器。
  int _create_alloc();
  // 从空闲表或恢复信息装入初始可分配范围。
  int _init_alloc();
  // 可写重开后，空管理器模式须使旧分配文件失效，失败会触发断言。
  void _post_init_alloc();
  // 先等设备丢弃回调全部结束，再关闭并销毁回调所用的分配器。
  void _close_alloc();
  // 加载集合记录并关联顺序器，分配恢复也可能提前调用。
  int _open_collections();
  void _fsck_collections(int64_t* errors);
  // 卸载时释放集合表所持引用。
  void _close_collections();

  int _setup_block_symlink_or_file(std::string name, std::string path, uint64_t size,
				   bool create);

public:
  // 后台线程读取最近一次尝试时间，用于判断是否要催交延迟写。
  utime_t get_deferred_last_submitted() {
    // 与提交方更新时间使用同一把锁，取得完整时间值。
    std::lock_guard l(deferred_lock);
    return deferred_last_submitted;
  }
private:
  // 按指定字节位置列表写入设备标签副本。
  static int _write_bdev_label(
    CephContext* cct,
    BlockDevice* bdev,
    const std::string &path,
    bluestore_bdev_label_t label,
    std::vector<uint64_t> locations);
  // 读取单个位置的标签，向上返回读取或解码错误。
  static int _read_bdev_label(
    CephContext* cct, BlockDevice* bdev, const std::string &path,
    bluestore_bdev_label_t *label, uint64_t disk_position);
  // 新建设备时写入身份信息，已有设备需核对归属。
  int _check_or_set_bdev_label(BlockDevice* bdev, const std::string& path,
                               const std::string& desc, bool create);
  // 根据当前设备容量和副本模式设置主设备标签。
  int _set_main_bdev_label();
  // 打开主设备时核对标签并缓存有效副本位置。
  int _check_main_bdev_label();
  // 按实例标识筛选副本，可选返回有效位置、多副本标志和代次。
  static int _read_multi_bdev_label(
    CephContext* cct,
    BlockDevice* bdev,
    const std::string& path,
    uuid_d fsid,
    bluestore_bdev_label_t *out_label,
    std::vector<uint64_t>* out_valid_positions = nullptr,
    bool* out_is_multi = nullptr,
    int64_t* out_epoch = nullptr);
  // 为标签副本尝试预留空间，防止对象数据覆盖。
  void _main_bdev_label_try_reserve();
  // 将首个标签以外的有效副本区间重新加入指定分配器的空闲空间。
  void _main_bdev_label_remove(Allocator* alloc);

  // 读取持久化格式、分配粒度和预留编号等挂载前提。
  int _open_super_meta();

  // 从已保存统计建立内存中的容量基线。
  void _open_statfs();
  // 将全局占用和设备空间信息发布到查询结果。
  void _get_statfs_overall(struct store_statfs_t *buf);

  void _dump_alloc_on_failure();

  // 持集合表读锁查找正式集合，未找到时返回空引用。
  CollectionRef _get_collection(const coll_t& cid);
  // 在读锁下遍历归置组集合，返回包含目标对象的集合。
  CollectionRef _get_collection_by_oid(const ghobject_t& oid);
  // 事务收尾时移交已删集合引用，与回收操作在同一线程串行执行。
  void _queue_reap_collection(CollectionRef& c);
  // 仍有节点等待提交的集合留到下一轮，其余清空节点缓存。
  void _reap_collections();

  // 给新节点分配内部编号，并记录本事务触及的编号上界。
  void _assign_nid(TransContext *txc, OnodeRef& o);
  // 分配共享块编号，供同步线程判断是否需要扩大持久化预留。
  uint64_t _assign_blobid(TransContext *txc);

  friend void _dump_transaction(CephContext *cct, Transaction *t);

  // 创建数据库事务，接管提交通知并在解析操作前排入集合顺序器。
  TransContext *_txc_create(Collection *c, OpSequencer *osr,
			    std::list<Context*> *on_commits,
			    TrackedOpRef osd_op=TrackedOpRef());
  // 仅在空间增量非空时更新统计，避免空事务产生额外记录。
  void _txc_update_store_statfs(TransContext *txc);
  // 按操作码解析单笔事务，未获容许的错误通常触发中止，不能按部分成功继续。
  void _txc_add_transaction(TransContext *txc, Transaction *t);
  // 成本等于请求字节数加设备操作和一次键值提交的折算成本。
  void _txc_calc_cost(TransContext *txc);
  // 编码修改过的节点和共享块，增加待提交计数供后续读者等待。
  void _txc_write_nodes(TransContext *txc, KeyValueDB::Transaction t);
  // 有普通异步写时先提交并返回，无待写请求时直接进入顺序检查。
  void _txc_state_proc(TransContext *txc);
  // 把本事务已准备的请求交给主设备，完成后由设备回调继续。
  void _txc_aio_submit(TransContext *txc);
public:
  // 回调参数指向原事务上下文，顺序器仍保留这笔在途事务。
  void txc_aio_finish(void *p) {
    // 从等待设备写的状态重入，此时尚不能发出提交通知。
    _txc_state_proc(static_cast<TransContext*>(p));
  }
private:
  // 锁住顺序器标记设备完成，前序未就绪则等待，否则连续推进就绪事务。
  void _txc_finish_io(TransContext *txc);
  // 抵消本事务分配和释放的重叠区间，再更新持久化空闲表及空间统计。
  void _txc_finalize_kv(TransContext *txc, KeyValueDB::Transaction t);
  // 异步提交成功后唤醒提交等待者，已持顺序器锁的调用方无需重复加锁。
  void _txc_apply_kv(TransContext *txc, bool osr_lock_held);
  // 键值同步后在顺序器锁内标记提交完成并排队通知，此时延迟写还未入设备队列。
  void _txc_committed_kv(TransContext *txc);
  // 结束在写缓存跟踪，仅从队首连续移走已完成事务，避免旧延迟写覆盖复用块。
  void _txc_finish(TransContext *txc);
  // 异步丢弃排队成功则由设备回调归还空间，否则直接交还分配器。
  void _txc_release_alloc(TransContext *txc);

  // 调用方已持集合表锁，同名集合重建时优先复用原顺序器。
  void _osr_attach(Collection *c);
  // 集合删除时按标识保留旧顺序器，使未结束的事务仍受原顺序约束。
  void _osr_register_zombie(OpSequencer *osr);
  // 催交积压的延迟写并等待指定顺序器清空。
  void _osr_drain(OpSequencer *osr);
  // 只等待当前事务之前的队列成员，不能把仍在准备的自己算入等待目标。
  void _osr_drain_preceding(TransContext *txc);
  // 卸载前排空各顺序器，避免拆除设备时还有异步写。
  void _osr_drain_all();

  // 在对外接收事务前启动同步和收尾线程。
  void _kv_start();
  // 等待后台线程退出后才可拆除数据库及回调依赖。
  void _kv_stop();
  // 依据设备共享关系决定刷盘，补交未提交事务，同步提交失败会触发断言。
  void _kv_sync_thread();
  // 将已同步事务送回状态机，延迟批次先摘链再推进，因为收尾可能销毁事务。
  void _kv_finalize_thread();

  // 首次使用时创建延迟记录，再追加一个操作，长度按字节计入统计。
  bluestore_deferred_op_t *_get_deferred_op(TransContext *txc, uint64_t len);
  // 提交通知排队后才合并延迟写，在顺序器的延迟写锁内按物理区间准备批次。
  void _deferred_queue(TransContext *txc);
public:
  // 先取顺序器引用快照，逐个加锁，只提交有待发且无运行批次的队列。
  void deferred_try_submit();
private:
  // 持顺序器的延迟写锁将待发批次转为运行中，解锁后合并连续区间发往设备。
  void _deferred_submit_unlock(OpSequencer *osr);
  // 设备完成时归还延迟额度并移交同步线程，重放记录还须等数据稳定后清理。
  void _deferred_aio_finish(OpSequencer *osr);
  // 按键重放并等待设备写后刷盘，解码失败记下 -EIO 并继续扫描。
  int _deferred_replay(std::vector<std::string>* keys_to_remove);
  // 剔除已归内部文件系统的物理范围及对应数据，返回是否仍有字节需要写入。
  bool _eliminate_outdated_deferred(bluestore_deferred_transaction_t* deferred_txn,
				    interval_set<uint64_t>& bluefs_extents);

public:
  using mempool_dynamic_bitset =
    boost::dynamic_bitset<uint64_t,
			  mempool::bluestore_fsck::pool_allocator<uint64_t>>;
  using  per_pool_statfs =
    mempool::bluestore_fsck::map<uint64_t, store_statfs_t>;

  struct pool_fsck_stats_t {
    uint64_t num_objects = 0;
    uint64_t shared_blobs = 0;
    uint64_t omaps = 0;
    uint64_t omap_key_size = 0;
    uint64_t omap_val_size = 0;
    uint64_t stored = 0;
    uint64_t allocated = 0;

    void add(const pool_fsck_stats_t& other) {
      num_objects += other.num_objects;
      shared_blobs += other.shared_blobs;
      omaps += other.omaps;
      omap_key_size += other.omap_key_size;
      omap_val_size += other.omap_val_size;
      stored += other.stored;
      allocated += other.allocated;
    }
    friend std::ostream& operator<<(std::ostream& out, const pool_fsck_stats_t& s);
  };
  using  per_pool_fsck_stats_t =
    mempool::bluestore_fsck::map<int64_t, pool_fsck_stats_t>; // pool_id -> stats

  enum FSCKDepth {
    FSCK_REGULAR,
    FSCK_DEEP,
    FSCK_SHALLOW
  };
  enum {
    MAX_FSCK_ERROR_LINES = 100,
  };

private:
  int _fsck_check_extents(
    std::string_view ctx_descr,
    const PExtentVector& extents,
    bool compressed,
    mempool_dynamic_bitset &used_blocks,
    uint64_t granularity,
    BlueStoreRepairer* repairer,
    store_statfs_t& expected_statfs,
    pool_fsck_stats_t& pool_fsck_stat,
    FSCKDepth depth);

  void _fsck_check_statfs(
    const store_statfs_t& expected_store_statfs,
    const per_pool_statfs& expected_pool_statfs,
    int64_t& errors,
    int64_t &warnings,
    BlueStoreRepairer* repairer);
  // When cb returns false stops iterating.
  void _fsck_foreach_shared_blob(
    std::function< bool (coll_t, ghobject_t, uint64_t, const bluestore_blob_t&)> cb);
  void _fsck_repair_shared_blobs(
    BlueStoreRepairer& repairer,
    shared_blob_2hash_tracker_t& sb_ref_counts,
    sb_info_space_efficient_map_t& sb_info);

  int _fsck(FSCKDepth depth, bool repair, bluestore_stats_t *store_stats = nullptr);
  int _fsck_on_open(BlueStore::FSCKDepth depth, bool repair, bluestore_stats_t *store_stats);

  // 按节点所属集合选择数据分片，把可移交的写入链放入对象缓存。
  void _buffer_cache_write(
    TransContext *txc,
    OnodeRef onode,
    uint32_t offset,
    ceph::buffer::list&& bl,
    unsigned flags);

  // 后续还要补齐或安排写盘时保留调用方原链，仅共享缓存数据。
  void _buffer_cache_write(
    TransContext *txc,
    OnodeRef onode,
    uint32_t offset,
    ceph::buffer::list& bl,
    unsigned flags);

  // 按起止对象和数量上限列出一页，兼容模式由两个公开入口选择。
  int _collection_list(
    Collection *c, const ghobject_t& start, const ghobject_t& end,
    int max, bool legacy, std::vector<ghobject_t> *ls, ghobject_t *next);

  // 将可选覆盖值与调用方给出的默认策略合并。
  template <typename T, typename F>
  T select_option(const std::string& opt_name, T val1, F f) {
    //NB: opt_name reserved for future use
    // 只求值一次，避免读取配置时得到两个不同版本。
    std::optional<T> val2 = f();
    // 判断是否提供了值，显式设置的零或假也应优先采用。
    if (val2) {
      return *val2;
    }
    // 缺少覆盖项时保留原选择。
    return val1;
  }

  // 按已确认可补零的头尾字节数扩展缓冲链。
  void _apply_padding(uint64_t head_pad,
		      uint64_t tail_pad,
		      ceph::buffer::list& padded);

  // 先更新映射分片，必要时重分片并重写，再编码对象节点。
  void _record_onode(OnodeRef &o, KeyValueDB::Transaction &txn);

  // -- ondisk version ---
public:
  // 新建或升级超级块时写入当前格式版本。
  const int32_t latest_ondisk_format = 4;        ///< our version
  // 低于此版本的旧格式无法由本实现直接读取。
  const int32_t min_readable_ondisk_format = 1;  ///< what we can read
  // 写入兼容下限，供较早版本判断能否打开。
  const int32_t min_compat_ondisk_format = 3;    ///< who can read us

private:
  // 挂载时读出的实际格式用于决定是否升级。
  int32_t ondisk_format = 0;  ///< value detected on mount
  // 记录上层选择的快速关闭方式。
  bool    m_fast_shutdown = false;
  // 打开超级块后按版本升级，失败则中止挂载。
  int _upgrade_super();  ///< upgrade (called during open_super)
  // 将设备头部保留空间向上取整到最小分配单位。
  uint64_t _get_ondisk_reserved() const;
  // 把格式版本及兼容信息加入给定的超级块事务。
  void _prepare_ondisk_format_super(KeyValueDB::Transaction& t);

  // --- public interface ---
public:
  // 绑定实例目录和配置上下文，设备在打开阶段取得。
  BlueStore(CephContext *cct, const std::string& path);
  BlueStore(CephContext *cct, const std::string& path, uint64_t min_alloc_size); // Ctor for UT only
  // 销毁存储实例时结束对关联资源的持有。
  ~BlueStore() override;

  // 返回用于识别存储后端的类型名。
  std::string get_type() override {
    return "bluestore";
  }

  // 延迟记录随数据库提交，无需单独的对象存储日志。
  bool needs_journal() override { return false; };
  // 不向上层请求额外日志设备。
  bool wants_journal() override { return false; };
  // 不接受由通用对象存储接口另配的日志。
  bool allows_journal() override { return false; };

  // 关闭前标记快速退出请求，供卸载路径判断。
  void prepare_for_fast_shutdown() override;
  // 判断当前空闲表是否采用不逐笔持久化更新的模式。
  bool has_null_manager() const override;

  // 返回本实例的最小分配字节数，供上层估算空间开销。
  uint64_t get_min_alloc_size() const override {
    return min_alloc_size;
  }

  // 汇总后端使用的设备，可能包含独立数据库设备。
  int get_devices(std::set<std::string> *ls) override;

  // 查询主数据路径采用的介质策略。
  bool is_rotational() override;
  // 启用内部文件系统时查询预写日志设备，否则沿用主设备策略。
  bool is_journal_rotational() override;
  // 数据库介质与主设备可能不同，单独查询其策略。
  bool is_db_rotational();
  // 当前以是否采用空管理器判断能否重建容量统计。
  bool is_statfs_recoverable() const;

  // 从设备元数据推导默认类别，缺少类型字段时保留空字符串。
  std::string get_default_device_class() override {
    std::string device_class;
    std::map<std::string, std::string> metadata;
    // 收集后端元数据后按主块设备类型查找。
    collect_metadata(&metadata);
    auto it = metadata.find("bluestore_bdev_type");
    // 仅在存在类型字段时采用其值。
    if (it != metadata.end()) {
      device_class = it->second;
    }
    return device_class;
  }

  // 汇总设备所属内存节点，单独返回未能定位的设备。
  int get_numa_node(
    int *numa_node,
    std::set<int> *nodes,
    std::set<std::string> *failed) override;

  // 从块设备标签读取存储实例标识，无需完整挂载。
  static int get_block_device_fsid(CephContext* cct, const std::string& path,
				   uuid_d *fsid);

  // 尝试锁定标识文件，只有锁定失败才判定实例正被占用。
  bool test_mount_in_use() override;

private:
  // 可写挂载先恢复分配和延迟记录，再加载集合并启动提交线程。
  int _mount();
  // 只读挂载使用独立打开路径，避免启动正常写入流程。
  int _mount_readonly();
  // 释放只读模式建立的资源。
  int _umount_readonly();

public:
  // 按只读方式提供集合和对象查询。
  int mount_readonly() override;
  // 结束只读访问并传回关闭结果。
  int umount_readonly() override;

  // 向上层原样返回挂载错误，失败时内部按打开进度清理。
  int mount() override {
    return _mount();
  }
  // 排空在途事务并停止后台工作后关闭存储。
  int umount() override;

  // 只打开数据库及所需外围资源，调用者通过输出参数取得数据库。
  int open_db_environment(KeyValueDB **pdb, bool read_only, bool to_repair);
  // 与仅打开数据库环境的入口配对。
  int close_db_environment();
  // 借用内部文件系统实例，未启用时可能为空。
  BlueFS* get_bluefs();

  // 有有效标签时先更新副本，随后沿用通用元数据文件写入路径。
  int write_meta(const std::string& key, const std::string& value) override;
  // 优先读取设备标签中的值，找不到时回退到实例目录。
  int read_meta(const std::string& key, std::string *value) override;
  int read_meta_check(const std::string& key, std::string *value);

  // 在完整挂载前核对元数据、配置和运行环境。
  int read_meta_conf_check_env();

  // open in read-only and limited mode
  int cold_open();
  int cold_close();

  int fsck(bool deep) override {
    return _fsck(deep ? FSCK_DEEP : FSCK_REGULAR, false);
  }
  int repair(bool deep) override {
    return _fsck(deep ? FSCK_DEEP : FSCK_REGULAR, true);
  }
  int revert_wal_to_plain();
  int quick_fix() override {
    return _fsck(FSCK_SHALLOW, true);
  }

  // 建立对象节点和数据缓存分片，后续集合按分片访问。
  void set_cache_shards(unsigned num) override;
  void dump_cache_stats(ceph::Formatter *f) override;
  void dump_cache_stats(std::ostream& ss) override;

  // 对象键在此直接通过，写入范围仍由写入口独立检查。
  int validate_hobject_key(const hobject_t &obj) const override {
    return 0;
  }
  // 对外公布属性名长度上限，供调用方预检。
  unsigned get_max_attr_name_length() override {
    return 256;  // arbitrary; there is no real limit internally
  }

  // 初始化实例标识、设备布局及数据库初始状态。
  int mkfs() override;
  // 无需创建额外对象日志，兼容入口直接成功。
  int mkjournal() override {
    return 0;
  }

  void get_db_statistics(ceph::Formatter *f) override;
  void generate_db_histogram(ceph::Formatter *f) override;
  // 关闭时清理集合持有的节点和数据缓存。
  void _shutdown_cache();
  // 请求清退内存缓存，与事务同步提交分开执行。
  int flush_cache(std::ostream *os = NULL) override;
  void dump_perf_counters(ceph::Formatter *f) override {
    f->open_object_section("perf_counters");
    logger->dump_formatted(f, false, select_labeled_t::unlabeled);
    f->close_section();
  }

  int add_new_bluefs_device(int id, const std::string& path);
  int migrate_to_existing_bluefs_device(const std::set<int>& devs_source,
    int id);
  int migrate_to_new_bluefs_device(const std::set<int>& devs_source,
    int id,
    const std::string& path);
  int expand_devices(std::ostream& out);
  std::string get_device_path(unsigned id);

  bool get_db_sharding(std::string& res_sharding);

  int dump_bluefs_sizes(std::ostream& out);
  void trim_free_space(const std::string& type, std::ostream& outss);
  static int zap_device(CephContext* cct, const std::string& dev);


public:
  int fsck_with_stats(bool deep, bluestore_stats_t &store_stats) {
    return _fsck(deep ? FSCK_DEEP : FSCK_REGULAR, false, &store_stats);
  }
  // 查询整个实例的容量及已用空间。
  int statfs(struct store_statfs_t *buf,
             osd_alert_list_t* alerts = nullptr) override;
  // 按池查询空间统计，依赖当前统计布局。
  int pool_statfs(uint64_t pool_id, struct store_statfs_t *buf,
		  bool *per_pool_omap) override;

  void collect_metadata(std::map<std::string,std::string> *pm) override;

  // 集合已删除或找不到有效对象节点时返回假。
  bool exists(CollectionHandle &c, const ghobject_t& oid) override;
  // 设置集合级选项，供写策略选择时覆盖默认值。
  int set_collection_opts(
    CollectionHandle& c,
    const pool_opts_t& opts) override;
  // 通过对象节点读取大小等信息，允许调用方指定输入输出错误处理方式。
  int stat(
    CollectionHandle &c,
    const ghobject_t& oid,
    struct stat *st,
    bool allow_eio = false) override;
  // 集合读锁下查找对象，偏移与长度同时为零表示读整个对象。
  int read(
    CollectionHandle &c,
    const ghobject_t& oid,
    uint64_t offset,
    size_t len,
    ceph::buffer::list& bl,
    uint32_t op_flags = 0) override;

private:

  // --------------------------------------------------------
  // intermediate data structures used while reading
  // 记录原始逻辑需求，使对齐和合并后的设备结果能切回对象范围。
  struct region_t {
    // 返回数据在对象内的逻辑起点。
    uint64_t logical_offset;
    // 对应内容在数据块内的字节位置，独立于对象坐标。
    uint64_t blob_xoffset;   //region offset within the blob
    // 只向调用方返回原始长度，不包含对齐附带的数据。
    uint64_t length;

    // used later in read process
    // 从合并后的读取结果起点跳过的字节数，合并时还要加上请求间距。
    uint64_t front = 0;

    // 未向前扩读且没有合并前段时默认从结果起点取数。
    region_t(uint64_t offset, uint64_t b_offs, uint64_t len, uint64_t front = 0)
      : logical_offset(offset),
      blob_xoffset(b_offs),
      length(len),
      front(front){}
    // 复制区域时保留切片位置，避免丢失合并产生的偏移。
    region_t(const region_t& from)
      : logical_offset(from.logical_offset),
      blob_xoffset(from.blob_xoffset),
      length(from.length),
      front(from.front){}

    friend std::ostream& operator<<(std::ostream& out, const region_t& r) {
      return out << "0x" << std::hex << r.logical_offset << ":"
        << r.blob_xoffset << "~" << r.length << std::dec;
    }
  };

  // merged blob read request
  // 同一数据块上的相交或相邻对齐区间可以合为一个读请求。
  struct read_req_t {
    // 数据块内向下对齐后的请求起点。
    uint64_t r_off = 0;
    // 实际请求跨度包括头尾补齐字节。
    uint64_t r_len = 0;
    // 存放读回的整段数据，供各原始区域切片。
    ceph::buffer::list bl;
    // 一个请求可能服务多个不同对象偏移的片段。
    std::list<region_t> regs; // original read regions

    // 先确定对齐范围，再逐个追加原始需求。
    read_req_t(uint64_t off, uint64_t len) : r_off(off), r_len(len) {}

    friend std::ostream& operator<<(std::ostream& out, const read_req_t& r) {
      out << "{<0x" << std::hex << r.r_off << ", 0x" << r.r_len << "> : [";
      for (const auto& reg : r.regs)
        out << reg;
      return out << "]}" << std::dec;
    }
  };

  // 保留同一数据块上的请求顺序，以便与队尾尝试合并。
  typedef std::list<read_req_t> regions2read_t;
  // 以数据块引用分组，同时维持读期间的块生命周期。
  typedef std::map<BlueStore::BlobRef, regions2read_t> blobs2read_t;

  // 将缓存命中放入就绪表，未命中的映射区间按数据块收集。
  void _read_cache(
    OnodeRef& o,
    uint64_t offset,
    size_t length,
    int read_cache_policy,
    ready_regions_t& ready_regions,
    blobs2read_t& blobs2read);


  // 转换为物理读请求，压缩块另留完整缓冲供校验和解压。
  int _prepare_read_ioc(
    blobs2read_t& blobs2read,
    std::vector<ceph::buffer::list>* compressed_blob_bls,
    IOContext* ioc);

  // 校验并切回各逻辑片段，按需回填缓存，单独报告可重试的校验错误。
  int _generate_read_result_bl(
    OnodeRef& o,
    uint64_t offset,
    size_t length,
    ready_regions_t& ready_regions,
    std::vector<ceph::buffer::list>& compressed_blob_bls,
    blobs2read_t& blobs2read,
    bool buffered,
    bool* csum_error,
    ceph::buffer::list& bl);

  void _measure_runtime_frag(Collection *c, const blobs2read_t& blobs2read);

  void _measure_static_frag(Collection *c, const OnodeRef& o);

  // 按对象尾部裁短请求，校验失败时有限重读，耗尽次数返回输入输出错误。
  int _do_read(
    Collection *c,
    OnodeRef& o,
    uint64_t offset,
    size_t len,
    ceph::buffer::list& bl,
    uint32_t op_flags = 0,
    uint64_t retry_count = 0);

  // 局部覆盖先读保留部分，短读尾部补零，负返回值触发断言。
  void _do_read_and_pad(
    Collection* c,
    OnodeRef& o,
    uint32_t offset,
    uint32_t length,
    ceph::buffer::list& bl);

  // 将多个逻辑区间的缺口集中准备，校验重试时保留原区间集合。
  int _do_readv(
    Collection *c,
    OnodeRef& o,
    const interval_set<uint64_t>& m,
    ceph::buffer::list& bl,
    uint32_t op_flags = 0,
    uint64_t retry_count = 0);

  // 从对象映射中提取有数据的逻辑区间，跳过空洞。
  int _fiemap(CollectionHandle &c_, const ghobject_t& oid,
	      uint64_t offset, size_t len, interval_set<uint64_t>& destset);
public:
  // 将逻辑区间编码到缓冲链，供需要序列化结果的调用方使用。
  int fiemap(CollectionHandle &c, const ghobject_t& oid,
	     uint64_t offset, size_t len, ceph::buffer::list& bl) override;
  // 按起点和长度返回映射，调用方无需自行解码。
  int fiemap(CollectionHandle &c, const ghobject_t& oid,
	     uint64_t offset, size_t len, std::map<uint64_t, uint64_t>& destmap) override;

  // 按给定区间集合读取同一对象，结果写入一条缓冲链。
  int readv(
    CollectionHandle &c_,
    const ghobject_t& oid,
    interval_set<uint64_t>& m,
    ceph::buffer::list& bl,
    uint32_t op_flags) override;

  int dump_onode(CollectionHandle &c, const ghobject_t& oid,
    const std::string& section_name, ceph::Formatter *f) override;

  // 按属性名查找对象扩展属性，缺失属性与缺失对象分别报告。
  int getattr(CollectionHandle &c, const ghobject_t& oid, const char *name,
	      ceph::buffer::ptr& value) override;

  // 批量返回节点保存的扩展属性。
  int getattrs(CollectionHandle &c, const ghobject_t& oid,
	       std::map<std::string,ceph::buffer::ptr, std::less<>>& aset) override;

  // 从正式集合表枚举当前集合标识。
  int list_collections(std::vector<coll_t>& ls) override;

  // 按标识取得现有集合句柄，查找失败返回空引用。
  CollectionHandle open_collection(const coll_t &c) override;
  // 为待建集合准备句柄和顺序器，实际创建由后续事务完成。
  CollectionHandle create_new_collection(const coll_t& cid) override;
  // 非空队列可绑定正式或待建集合，接收异步可读和提交通知。
  void set_collection_commit_queue(const coll_t& cid,
				   ContextQueue *commit_queue) override;

  // 判断集合是否已进入正式表。
  bool collection_exists(const coll_t& c) override;
  // 至多列举一个对象判断是否为空，列举错误直接返回。
  int collection_empty(CollectionHandle& c, bool *empty) override;
  // 读取决定集合对象归属的哈希位数。
  int collection_bits(CollectionHandle& c) override;

  // 从指定对象起分批列举，通过下一位置继续遍历。
  int collection_list(CollectionHandle &c,
		      const ghobject_t& start,
		      const ghobject_t& end,
		      int max,
		      std::vector<ghobject_t> *ls, ghobject_t *next) override;

  // 旧式遍历保留相同的分页输出，内部选择兼容路径。
  int collection_list_legacy(CollectionHandle &c,
                             const ghobject_t& start,
                             const ghobject_t& end,
                             int max,
                             std::vector<ghobject_t> *ls,
                             ghobject_t *next) override;

  // 一次读取对象映射头和全部用户键值。
  int omap_get(
    CollectionHandle &c,     ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value map
    ) override;
  // 从集合定位对象节点后交给节点级读取。
  int _omap_get(
    Collection *c,     ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value map
    );
  // 已持有节点时直接按其键布局读取，避免再次查找对象。
  int _onode_omap_get(
    const OnodeRef& o,           ///< [in] Object containing omap
    ceph::buffer::list *header,          ///< [out] omap header
    std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value map
  );


  /// Get omap header
  // 只取映射头，调用方可选择允许返回输入输出错误。
  int omap_get_header(
    CollectionHandle &c,                ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    ceph::buffer::list *header,      ///< [out] omap header
    bool allow_eio = false ///< [in] don't assert on eio
    ) override;

  /// Get key values
  // 按用户提供的键集合提取存在的值，避免全量遍历。
  int omap_get_values(
    CollectionHandle &c,         ///< [in] Collection containing oid
    const ghobject_t &oid,       ///< [in] Object containing omap
    const std::set<std::string> &keys,     ///< [in] Keys to get
    std::map<std::string, ceph::buffer::list> *out ///< [out] Returned keys and values
    ) override;

  // 只返回实际存在的键名，不复制对应值。
  /// Filters keys into out which are defined on oid
  int omap_check_keys(
    CollectionHandle &c,                ///< [in] Collection containing oid
    const ghobject_t &oid,   ///< [in] Object containing omap
    const std::set<std::string> &keys, ///< [in] Keys to check
    std::set<std::string> *out         ///< [out] Subset of keys defined on oid
    ) override;

  // 从指定定位方式开始逐键回调，由回调结果决定是否继续。
  int omap_iterate(
    CollectionHandle &c,   ///< [in] collection
    const ghobject_t &oid, ///< [in] object
    omap_iter_seek_t start_from, ///< [in] where the iterator should point to at the beginning
    std::function<omap_iter_ret_t(std::string_view, std::string_view)> f
  ) override;

  // 设置内存中的实例标识，持久化另由标识文件写入完成。
  void set_fsid(uuid_d u) override {
    fsid = u;
  }
  // 返回当前实例标识的副本。
  uuid_d get_fsid() override {
    return fsid;
  }

  // 按固定单对象成本估算元数据开销，结果单位为字节。
  uint64_t estimate_objects_overhead(uint64_t num_objects) override {
    return num_objects * 300; //assuming per-object overhead is 300 bytes
  }

  struct BSPerfTracker {
    PerfCounters::avg_tracker<uint64_t> os_commit_latency_ns;
    PerfCounters::avg_tracker<uint64_t> os_apply_latency_ns;

    objectstore_perf_stat_t get_cur_stats() const {
      objectstore_perf_stat_t ret;
      ret.os_commit_latency_ns = os_commit_latency_ns.current_avg();
      ret.os_apply_latency_ns = os_apply_latency_ns.current_avg();
      return ret;
    }

    void update_from_perfcounters(PerfCounters &logger);
  } perf_tracker;

  objectstore_perf_stat_t get_cur_stats() override {
    perf_tracker.update_from_perfcounters(*logger);
    return perf_tracker.get_cur_stats();
  }
  const PerfCounters* get_perf_counters() const override {
    return logger;
  }
  void refresh_perf_counters() override;

  const PerfCounters* get_bluefs_perf_counters() const {
    return bluefs->get_perf_counters();
  }
  // 返回当前数据库的借用指针，关闭后不能继续使用。
  KeyValueDB* get_kv() {
    return db;
  }
  // 返回主设备的借用指针，生命周期受存储打开状态约束。
  BlockDevice* get_bdev() {
    return bdev;
  }

  // 同批操作共用事务上下文，启动状态机后执行同步可读回调并排队异步可读回调，返回零不保证持久化。
  int queue_transactions(
    CollectionHandle& ch,
    std::vector<Transaction>& tls,
    TrackedOpRef op = TrackedOpRef(),
    ThreadPool::TPHandle *handle = NULL) override;

  // error injection
  void inject_data_error(const ghobject_t& o) override {
    std::unique_lock l(debug_read_error_lock);
    debug_data_error_objects.insert(o);
  }
  void inject_mdata_error(const ghobject_t& o) override {
    std::unique_lock l(debug_read_error_lock);
    debug_mdata_error_objects.insert(o);
  }

  /// methods to inject various errors fsck can repair
  int get_shared_blob(const std::string& key,
		       ceph::buffer::list& bl);
  void inject_broken_shared_blob_key(const std::string& key,
			 const ceph::buffer::list& bl);
  void inject_no_shared_blob_key();
  void inject_stray_shared_blob_key(uint64_t sbid);

  void inject_leaked(uint64_t len);
  void inject_false_free(coll_t cid, ghobject_t oid);
  void inject_statfs(const std::string& key, const store_statfs_t& new_statfs);
  void inject_global_statfs(const store_statfs_t& new_statfs);
  void inject_misreference(coll_t cid1, ghobject_t oid1,
			   coll_t cid2, ghobject_t oid2,
			   uint64_t offset);
  void inject_zombie_spanning_blob(coll_t cid, ghobject_t oid, int16_t blob_id);
  // resets global per_pool_omap in DB
  void inject_legacy_omap();
  // resets per_pool_omap | pgmeta_omap for onode
  void inject_legacy_omap(coll_t cid, ghobject_t oid);
  void inject_stray_omap(uint64_t head, const std::string& name);
  void inject_bluefs_file(std::string_view dir,
                          std::string_view name,
                          size_t new_size);
  void debug_force_reshard(
    coll_t cid, ghobject_t oid,
    const std::vector<bluestore_onode_t::shard_info>& new_shard_info,
    unsigned shard_index_begin,
    unsigned shard_index_end,
    uint32_t spanning_scan_begin,
    uint32_t spanning_scan_end);

  int compact() override;
  // 后端具备数据校验能力，具体数据按写入时记录的算法验证。
  bool has_builtin_csum() const override {
    return true;
  }

  static int debug_write_bdev_label(
    CephContext* cct, BlockDevice* bdev, const std::string &path,
    const bluestore_bdev_label_t& label, uint64_t disk_position) {
      return _write_bdev_label(cct, bdev, path, label,
        std::vector<uint64_t>({disk_position}));
    }
  static int read_bdev_label_at_pos(
    CephContext* cct,
    const std::string &bdev_path,
    uint64_t disk_position,
    bluestore_bdev_label_t *label);
  static int read_bdev_label(
    CephContext* cct,
    const std::string &path,
    bluestore_bdev_label_t *out_label,
    std::vector<uint64_t>* out_valid_positions = nullptr,
    bool* out_is_multi = nullptr,
    int64_t* out_epoch = nullptr);
  static int write_bdev_label(
    CephContext* cct, const std::string &path,
    const bluestore_bdev_label_t& label, uint64_t disk_position = 0);

  Allocator*& debug_get_alloc() {
    return alloc;
  }
  void debug_set_block_size(uint64_t _block_size) {
    block_size = _block_size;
    block_mask = ~(block_size - 1);
    block_size_order = std::countr_zero(block_size);
  }
  void debug_set_prefer_deferred_size(uint64_t s) {
    prefer_deferred_size = s;
  }
  OnodeRef debug_get_onode(const coll_t& cid, const ghobject_t& hoid);

  // a debug punch_hole function, to use internals of _wctx_finish
  // to remove old_extents from object
  void debug_punch_hole(
    CollectionRef& c,
    OnodeRef& o,
    uint32_t off,
    uint32_t len);
  void debug_punch_hole_2(
    CollectionRef& c,
    OnodeRef& o,
    uint32_t offset,
    uint32_t length,
    PExtentVector& released,
    std::vector<BlobRef>& pruned_blobs,
    std::set<SharedBlobRef>& shared_changed,
    volatile_statfs& statfs_delta);

  inline void log_latency(const char* name,
    int idx,
    const ceph::timespan& lat,
    double lat_threshold,
    const char* info = "",
    int idx2 = l_bluestore_first);

  inline void log_latency_scrub(const char* name,
    int idx,
    const ceph::timespan& l,
    double lat_threshold,
    const char* info = "",
    int idx2 = l_bluestore_first);

  inline void log_latency_fn(const char* name,
    int idx,
    const ceph::timespan& lat,
    double lat_threshold,
    std::function<std::string (const ceph::timespan& lat)> fn,
    int idx2 = l_bluestore_first);

  inline void log_latency_fn_scrub(const char* name,
    int idx,
    const ceph::timespan& lat,
    double lat_threshold,
    std::function<std::string (const ceph::timespan& lat)> fn,
    int idx2 = l_bluestore_first);

  debug_point_t<std::function<void()>> dtr_deferred_replay_start;
  debug_point_t<std::function<void()>> dtr_deferred_replay_end;
  debug_point_t<std::function<void()>> dtr_init_alloc_done;
  debug_point_t<std::function<void(const bluestore_deferred_transaction_t&)>>
    dtr_deferred_replay_track;

private:
  bool _debug_data_eio(const ghobject_t& o) {
    if (!cct->_conf->bluestore_debug_inject_read_err) {
      return false;
    }
    std::shared_lock l(debug_read_error_lock);
    return debug_data_error_objects.count(o);
  }
  bool _debug_mdata_eio(const ghobject_t& o) {
    if (!cct->_conf->bluestore_debug_inject_read_err) {
      return false;
    }
    std::shared_lock l(debug_read_error_lock);
    return debug_mdata_error_objects.count(o);
  }
  void _debug_obj_on_delete(const ghobject_t& o) {
    if (cct->_conf->bluestore_debug_inject_read_err) {
      std::unique_lock l(debug_read_error_lock);
      debug_data_error_objects.erase(o);
      debug_mdata_error_objects.erase(o);
    }
  }
private:
  ceph::mutex qlock = ceph::make_mutex("BlueStore::Alerts::qlock");
  std::string failed_cmode;
  std::set<std::string> failed_compressors;
  std::string spillover_alert;
  std::string legacy_statfs_alert;
  std::string no_per_pool_omap_alert;
  std::string no_per_pg_omap_alert;
  std::string disk_size_mismatch_alert;
  std::string spurious_read_errors_alert;
  std::string no_db_sharding_alert;
  std::string legacy_min_alloc_size_alert;
  std::queue <std::pair<ceph::mono_clock::time_point, bool>> slow_op_event_queue;
  size_t slow_op_event_count = 0;
  size_t slow_scrub_op_event_count = 0;

  std::pair<size_t, size_t> _trim_slow_op_event_queue(ceph::mono_clock::time_point cur_time);
  void _add_slow_op_event();
  void _add_slow_scrub_op_event();
  void _log_alerts(osd_alert_list_t& alerts);
  bool _set_compression_alert(bool cmode, const char* s) {
    std::lock_guard l(qlock);
    if (cmode) {
      bool ret = failed_cmode.empty();
      failed_cmode = s;
      return ret;
    }
    return failed_compressors.emplace(s).second;
  }
  void _clear_compression_alert() {
    std::lock_guard l(qlock);
    failed_compressors.clear();
    failed_cmode.clear();
  }

  void _check_legacy_statfs_alert();
  void _check_no_per_pg_or_pool_omap_alert();
  void _check_no_db_sharding_alert();
  // 先看是否选用设备最优粒度，再检查显式配置，最后按介质取默认值。
  uint64_t _get_default_min_alloc_size();
  void _check_legacy_min_alloc_size_alert();
  void _set_disk_size_mismatch_alert(const std::string& s) {
    std::lock_guard l(qlock);
    disk_size_mismatch_alert = s;
  }
  void _set_spurious_read_errors_alert(const std::string& s) {
    std::lock_guard l(qlock);
    spurious_read_errors_alert = s;
  }

private:

  // --------------------------------------------------------
  // read processing internal methods
  // 按数据块内偏移检查校验值，保留对象逻辑位置供定位错误。
  int _verify_csum(
    OnodeRef& o,
    const bluestore_blob_t* blob,
    uint64_t blob_xoffset,
    const ceph::buffer::list& bl,
    uint64_t logical_offset);
  // 根据压缩头选择算法，将解压结果写入输出链并返回处理状态。
  int _decompress(ceph::buffer::list& source, ceph::buffer::list* result);


  // --------------------------------------------------------
  // write ops
  private:
  // 不足一个分配单元的写先查邻近映射，整对象覆盖跳过复用尝试。
  void _do_write_small(
    TransContext *txc,
    CollectionRef &c,
    OnodeRef& o,
    uint64_t offset, uint64_t length,
    ceph::buffer::list::iterator& blp,
    WriteContext *wctx);

  // 返回零表示已安排写入，返回一个最小分配单位表示还需重新布局。
  /// Determines if small write can reuse existing blob
  /// and hence omit blob relocation.
  /// Returns the amount of remaining bytes which need relocation,
  /// effectively the possibe return values are for now:
  /// * 0 - blob has been reused and writing has been staged
  /// * min_alloc_size - no writing staged, blob to be relocated.
  uint32_t _do_write_small_with_maybe_blob_reuse(
    TransContext* txc,
    CollectionRef& c,
    OnodeRef& o,
    uint64_t offset, uint64_t length,
    bufferlist& bl,
    WriteContext* wctx);
  // 读回需保留的头尾字节，拼入新值并按旧物理布局生成延迟操作。
  void _do_write_big_apply_deferred(
    TransContext* txc,
    CollectionRef& c,
    OnodeRef& o,
    BigDeferredWriteContext& dctx,
    bufferlist::iterator& blp,
    WriteContext* wctx);
  // 对齐部分按目标块大小推进，非压缩且非整对象覆盖时可尝试复用。
  void _do_write_big(
    TransContext *txc,
    CollectionRef &c,
    OnodeRef& o,
    uint64_t offset, uint64_t length,
    ceph::buffer::list::iterator& blp,
    WriteContext *wctx);
  // 预分配不足时退还已取得的区间并返回空间不足，成功后按实际传输总量选择延迟或直接写。
  int _do_alloc_write(
    TransContext *txc,
    CollectionRef c,
    OnodeRef& o,
    WriteContext *wctx);
  // 消耗旧映射并结算空间差额，共享区间需减完引用才列入待释放集合。
  void _wctx_finish(
    TransContext *txc,
    CollectionRef& c,
    OnodeRef& o,
    WriteContext *wctx,
    std::set<SharedBlob*> *maybe_unshared_blobs=0);

  // 写入右端达到对象上限即返回过大错误，否则分配节点编号并按配置选择写路径。
  int _write(TransContext *txc,
	     CollectionRef& c,
	     OnodeRef& o,
	     uint64_t offset, size_t len,
	     ceph::buffer::list& bl,
	     uint32_t fadvise_flags);
  // 按指定粒度在首尾补零，并把块内起点移到对齐边界。
  void _pad_zeros(ceph::buffer::list *bl, uint64_t *offset,
		  uint64_t chunk_size);

  // 根据集合选项、对象提示和访问标志决定缓存、校验与压缩策略。
  void _choose_write_options(CollectionRef& c,
                             OnodeRef& o,
                             uint32_t fadvise_flags,
                             WriteContext *wctx);

  // 读回仍有效的区间重新布局，扩大脏范围以覆盖额外改写的映射。
  int _do_gc(TransContext *txc,
             CollectionRef& c,
             OnodeRef& o,
             const WriteContext& wctx,
             uint64_t *dirty_start,
             uint64_t *dirty_end);

  // 传统路径先分配写入，再于旧映射清空前估算回收收益，最后更新对象长度和脏范围。
  int _do_write(TransContext *txc,
		CollectionRef &c,
		OnodeRef& o,
		uint64_t offset, uint64_t length,
		ceph::buffer::list& bl,
		uint32_t fadvise_flags);
  // 同一分配单元内的短写只处理一次，跨单元时拆为非对齐首尾和对齐中段。
  void _do_write_data(TransContext *txc,
                      CollectionRef& c,
                      OnodeRef& o,
                      uint64_t offset,
                      uint64_t length,
                      ceph::buffer::list& bl,
                      WriteContext *wctx);
  // 第二版按对象分段限制压缩扫描，未压缩时由写入器返回受影响的映射范围。
  int _do_write_v2(
    TransContext *txc,
    CollectionRef &c,
    OnodeRef& o,
    uint64_t offset, uint64_t length,
    ceph::buffer::list& bl,
    uint32_t fadvise_flags);
  // 在给定左右边界内加载邻近映射，估算哪些区域适合一起重写压缩。
  int _do_write_v2_compressed(
    TransContext *txc,
    CollectionRef &c,
    OnodeRef& o,
    WriteContext& wctx,
    uint32_t offset, uint32_t length,
    ceph::buffer::list& bl,
    uint32_t scan_left, uint32_t scan_right);
  // 创建空对象也需取得内部编号并登记节点更新。
  int _touch(TransContext *txc,
	     CollectionRef& c,
	     OnodeRef& o);
  // 对目标范围挖孔并清除缓存，非空范围越过原尾部时扩展对象长度。
  int _do_zero(TransContext *txc,
	       CollectionRef& c,
	       OnodeRef& o,
	       uint64_t offset, size_t len);
  // 检查右端上限并确保节点存在后再执行逻辑清零。
  int _zero(TransContext *txc,
	    CollectionRef& c,
	    OnodeRef& o,
	    uint64_t offset, size_t len);
  // 缩短时释放尾部映射并检查分片边界，扩展时只改长度，相等则直接返回。
  void _do_truncate(TransContext *txc,
		   CollectionRef& c,
		   OnodeRef& o,
		   uint64_t offset,
		   std::set<SharedBlob*> *maybe_unshared_blobs=0);
  // 新长度达到对象上限时返回过大错误，不进入裁剪路径。
  int _truncate(TransContext *txc,
		CollectionRef& c,
		OnodeRef& o,
		uint64_t offset);
  // 将删除结果交回事务解释器，物理空间还须等顺序器允许复用。
  int _remove(TransContext *txc,
	      CollectionRef& c,
	      OnodeRef& o);
  // 先截断数据并清除对象映射键，再删除分片和节点记录并重置内存节点。
  int _do_remove(TransContext *txc,
		 CollectionRef& c,
		 OnodeRef& o);
  // 删除快照或特定版本后检查当前对象能否独占剩余共享区间。
  int _maybe_unshare_on_remove(TransContext *txc,
                               CollectionRef& c,
                               OnodeRef& head_o,
                               std::set<SharedBlob*>&& maybe_unshared_blobs);
  // 修改节点内单个扩展属性，将节点加入本事务待写集合。
  int _setattr(TransContext *txc,
	       CollectionRef& c,
	       OnodeRef& o,
	       const std::string& name,
	       ceph::buffer::list& val);
  // 批量合入给定属性，未指定的原属性继续保留。
  int _setattrs(TransContext *txc,
		CollectionRef& c,
		OnodeRef& o,
		const std::map<std::string,ceph::buffer::ptr>& aset);
  // 属性不存在时按成功返回，实际删除才登记节点修改。
  int _rmattr(TransContext *txc,
	      CollectionRef& c,
	      OnodeRef& o,
	      const std::string& name);
  // 属性表已空时省去节点重写。
  int _rmattrs(TransContext *txc,
	       CollectionRef& c,
	       OnodeRef& o);
  // 删除从映射头开始的键范围，另删右端标记并清除节点布局标志。
  void _do_omap_clear(TransContext *txc, OnodeRef& o);
  // 已有映射时先等前序修改提交，再清理键空间并登记节点变化。
  int _omap_clear(TransContext *txc,
		  CollectionRef& c,
		  OnodeRef& o);
  // 首次写键建立布局标志和尾键，已有映射只需跟踪对象修改并逐项写值。
  int _omap_setkeys(TransContext *txc,
		    CollectionRef& c,
		    OnodeRef& o,
		    ceph::buffer::list& bl);
  // 把映射头写到该对象专用的头键，首次创建时建立布局信息。
  int _omap_setheader(TransContext *txc,
		      CollectionRef& c,
		      OnodeRef& o,
		      ceph::buffer::list& header);
  // 没有映射时直接成功，否则逐个解码键名并加上对象前缀删除。
  int _omap_rmkeys(TransContext *txc,
		   CollectionRef& c,
		   OnodeRef& o,
		   ceph::buffer::list& bl);
  // 等待前序提交后删除左闭右开的用户键区间，保留终止键。
  int _omap_rmkey_range(TransContext *txc,
			CollectionRef& c,
			OnodeRef& o,
			const std::string& first, const std::string& last);
  // 保存预期对象大小、写入大小和分配提示供后续布局决策使用。
  int _set_alloc_hint(
    TransContext *txc,
    CollectionRef& c,
    OnodeRef& o,
    uint64_t expected_object_size,
    uint64_t expected_write_size,
    uint32_t flags);
  // 装入源和目标映射，丢弃目标旧缓存后按共享策略复制区间。
  int _do_clone_range(TransContext *txc,
		      CollectionRef& c,
		      OnodeRef& oldo,
		      OnodeRef& newo,
		      uint64_t srcoff, uint64_t length, uint64_t dstoff);
  // 要求源和目标哈希相同，清空目标数据后克隆内容、属性和对象映射。
  int _clone(TransContext *txc,
	     CollectionRef& c,
	     OnodeRef& oldo,
	     OnodeRef& newo);
  // 校验两端范围和源长度，再选择共享映射或读出重写，读写失败向上传递。
  int _clone_range(TransContext *txc,
		   CollectionRef& c,
		   OnodeRef& oldo,
		   OnodeRef& newo,
		   uint64_t srcoff, uint64_t length, uint64_t dstoff);
  // 目标已存在则拒绝覆盖，否则删除旧键并标记分片按新对象键重写。
  int _rename(TransContext *txc,
	      CollectionRef& c,
	      OnodeRef& oldo,
	      OnodeRef& newo,
	      const ghobject_t& new_oid);
  // 在集合表独占锁内把待建句柄转为正式集合，再将哈希位数编码入事务。
  int _create_collection(TransContext *txc, const coll_t &cid,
			 unsigned bits, CollectionRef *c);
  // 等待前序提交后检查缓存和持久化对象，仍有对象则返回非空错误。
  int _remove_collection(TransContext *txc, const coll_t &cid,
                         CollectionRef *c);
  // 从正式表移除集合并保留其顺序器，事务收尾后再回收节点缓存。
  void _do_remove_collection(TransContext *txc, CollectionRef *c);
  // 依次独占源和目标集合，排空当前事务之前的写后再迁移归属子集合的缓存。
  int _split_collection(TransContext *txc,
			CollectionRef& c,
			CollectionRef& d,
			unsigned bits, int rem);
  // 依次锁住源和目标，排空源顺序器后更新目标位数、迁移缓存并删除源集合。
  int _merge_collection(TransContext *txc,
			CollectionRef *c,
			CollectionRef& d,
			unsigned bits);

  void _collect_allocation_stats(uint64_t need, uint32_t alloc_size,
                                 const PExtentVector&);
  void _record_allocation_stats();
private:
  uint64_t probe_count = 0;
  std::atomic<uint64_t> alloc_stats_count = {0};
  std::atomic<uint64_t> alloc_stats_fragments = { 0 };
  std::atomic<uint64_t> alloc_stats_size = { 0 };
  // 
  std::array<std::tuple<uint64_t, uint64_t, uint64_t>, 5> alloc_stats_history =
  { std::make_tuple(0ul, 0ul, 0ul) };

  // 主设备尚未打开时临时打开探测，失败时保留旋转介质默认值。
  bool _is_main_rotational();
  // 结合策略覆盖项和主设备类型选择写入参数。
  inline bool _use_rotational_settings();

public:
  typedef btree::btree_set<
    uint64_t, std::less<uint64_t>,
    mempool::bluestore_fsck::pool_allocator<uint64_t>> uint64_t_btree_t;

  struct FSCK_ObjectCtx {
    int64_t& errors;
    int64_t& warnings;
    uint64_t& num_objects;
    uint64_t& num_extents;
    uint64_t& num_blobs;
    uint64_t& num_sharded_objects;
    uint64_t& num_spanning_blobs;

    mempool_dynamic_bitset* used_blocks;
    uint64_t_btree_t* used_omap_head;
    std::vector<std::unordered_map<ghobject_t, uint64_t>> *zone_refs;

    ceph::mutex* sb_info_lock;
    sb_info_space_efficient_map_t& sb_info;
    // approximate amount of references per <shared blob, chunk>
    shared_blob_2hash_tracker_t& sb_ref_counts;

    store_statfs_t& expected_store_statfs;
    per_pool_statfs& expected_pool_statfs;
    per_pool_fsck_stats_t& per_pool_fsck_stats;
    BlueStoreRepairer* repairer;

    FSCK_ObjectCtx(int64_t& e,
                   int64_t& w,
                   uint64_t& _num_objects,
                   uint64_t& _num_extents,
                   uint64_t& _num_blobs,
                   uint64_t& _num_sharded_objects,
                   uint64_t& _num_spanning_blobs,
                   mempool_dynamic_bitset* _ub,
                   uint64_t_btree_t* _used_omap_head,
		   std::vector<std::unordered_map<ghobject_t, uint64_t>> *_zone_refs,

                   ceph::mutex* _sb_info_lock,
                   sb_info_space_efficient_map_t& _sb_info,
		   shared_blob_2hash_tracker_t& _sb_ref_counts,
                   store_statfs_t& _store_statfs,
                   per_pool_statfs& _pool_statfs,
		   per_pool_fsck_stats_t& _per_pool_fsck_stats,
                   BlueStoreRepairer* _repairer) :
      errors(e),
      warnings(w),
      num_objects(_num_objects),
      num_extents(_num_extents),
      num_blobs(_num_blobs),
      num_sharded_objects(_num_sharded_objects),
      num_spanning_blobs(_num_spanning_blobs),
      used_blocks(_ub),
      used_omap_head(_used_omap_head),
      zone_refs(_zone_refs),
      sb_info_lock(_sb_info_lock),
      sb_info(_sb_info),
      sb_ref_counts(_sb_ref_counts),
      expected_store_statfs(_store_statfs),
      expected_pool_statfs(_pool_statfs),
      per_pool_fsck_stats(_per_pool_fsck_stats),
      repairer(_repairer) {
    }
  };

  OnodeRef fsck_check_objects_shallow(
    FSCKDepth depth,
    int64_t pool_id,
    CollectionRef c,
    const ghobject_t& oid,
    const std::string& key,
    const ceph::buffer::list& value,
    mempool::bluestore_fsck::list<std::string>* expecting_shards,
    std::map<BlobRef, bluestore_blob_t::unused_t>* referenced,
    BlueStore::FSCK_ObjectCtx& ctx);
#ifdef CEPH_BLUESTORE_TOOL_RESTORE_ALLOCATION
  int  push_allocation_to_rocksdb();
  int  read_allocation_from_drive_for_bluestore_tool();
#endif
  int compare_allocation_recovery_for_bluestore_tool(std::ostream& out);

  // 检查起点和长度均按最小分配单位对齐，再标记位图中的占用区间。
  void set_allocation_in_simple_bmap(SimpleBitmap* sbmap, uint64_t offset, uint64_t length);

private:
  int allocation_recover_and_compare(
    SimpleBitmap *sbmap,
    read_alloc_stats_t &stats,
    std::ostream* extra_out = nullptr);

  friend std::ostream& operator<<(std::ostream& out, const read_alloc_stats_t& stats) {
    out << "==========================================================" << std::endl
        << "onode_count             = " ;out.width(10);out << stats.onode_count << std::endl
        << "shard_count             = " ;out.width(10);out << stats.shard_count << std::endl
        << "shared_blob_count       = " ;out.width(10);out << stats.shared_blob_count << std::endl
        << "compressed_blob_count   = " ;out.width(10);out << stats.compressed_blob_count << std::endl
        << "spanning_blob_count     = " ;out.width(10);out << stats.spanning_blob_count << std::endl
        << "skipped_illegal_extent  = " ;out.width(10);out << stats.skipped_illegal_extent << std::endl
        << "extent_count            = " ;out.width(10);out << stats.extent_count << std::endl
        << "insert_count            = " ;out.width(10);out << stats.insert_count << std::endl;
    store_statfs_t s;
    stats.actual_store_vstatfs.publish(&s);
    out << "store " << s << std::endl;
    for (auto& ps :stats.actual_pool_vstatfs) {
      store_statfs_t s;
      ps.second.publish(&s);
      out << "pool " << ps.first << " " << s << std::endl;
    }
    out << "==========================================================" << std::endl;
    return out;
  }

  int  compare_allocators(Allocator* alloc1, Allocator* alloc2, uint64_t req_extent_count, uint64_t memory_target);
  // 按设备容量建立临时位图分配器，隔离未验证完的恢复内容。
  Allocator* create_bitmap_allocator(uint64_t bdev_size);
  int  add_existing_bluefs_allocation(Allocator* allocator, read_alloc_stats_t& stats);
  int  allocator_add_restored_entries(Allocator *allocator, const void *buff, unsigned extent_count, uint64_t *p_read_alloc_size,
				      uint64_t  *p_extent_count, const void *v_header, BlueFS::FileReader *p_handle, uint64_t offset);

  // 遍历源分配器的空闲区间并复制到目标，输出参数记录条目数量。
  int  copy_allocator(Allocator* src_alloc, Allocator *dest_alloc, uint64_t* p_num_entries);
  // 关闭数据库以停止后台分配后，才把空闲区间保存到内部文件系统。
  int  store_allocator(Allocator* allocator);
  // 可写挂载使旧分配文件失效，避免异常退出后沿用过期空间状态。
  int  invalidate_allocation_file_on_bluefs();
  // 读取并校验分配文件，将恢复区间写入给定分配器并统计数量和字节数。
  int  __restore_allocator(Allocator* allocator, uint64_t *num, uint64_t *bytes);
  // 先在临时位图中恢复，文件恢复失败时直接返回，不向目标复制半成品。
  int  restore_allocator(Allocator* allocator, uint64_t *num, uint64_t *bytes);
  // 启动重建时提前打开集合，扫描成功后才把位图转换为可分配空间。
  int  read_allocation_from_drive_on_startup();
  // 先按配置选择节点扫描方式，再标记超级块占用并在锁内重建空间统计。
  int  reconstruct_allocations(SimpleBitmap *smbmp, read_alloc_stats_t &stats);
  // 单线程从对象节点及映射记录还原已占用的物理区间。
  int  read_allocation_from_onodes(SimpleBitmap *smbmp, read_alloc_stats_t& stats);
  // 配置恢复线程数非零时可并行扫描节点，合并到重建位图。
  int  read_allocation_from_onodes_mt(SimpleBitmap *smbmp, read_alloc_stats_t& stats);
  // 并行扫描器需要访问存储内部的节点解码和分配状态。
  class OnodeScanMT;
  friend OnodeScanMT;
  // 同步保存空闲表类型，决定下次启动从数据库还是分配文件恢复。
  int  commit_freelist_type();
  // 切换为空管理器后持久化类型，后续分配变化不再逐笔更新位图表。
  int  commit_to_null_manager();
  int  commit_to_real_manager();
  int  db_cleanup(int ret);
  int  reset_fm_for_restore();
  int  verify_rocksdb_allocations(Allocator *allocator);
  Allocator* clone_allocator_without_bluefs(Allocator *src_allocator);
  Allocator* initialize_allocator_from_freelist(FreelistManager *real_fm);
  void copy_allocator_content_to_fm(Allocator *allocator, FreelistManager *real_fm);


  void _fsck_check_object_omap(FSCKDepth depth,
    OnodeRef& o,
    const BlueStore::FSCK_ObjectCtx& ctx);

  void _fsck_check_objects(FSCKDepth depth,
    FSCK_ObjectCtx& ctx);

public:
  static int create_bdev_labels(CephContext *cct,
                          const std::string& path,
                          const std::vector<std::string>& devs,
			  std::vector<uint64_t>* valid_positions,
			  bool force);

#ifdef BLUESTORE_COMMON_CPUTRACE
  static cpucounter_group cputrace_bluestore;
#define BLUE_SCOPE(y) MEASURE_SCOPE(BlueStore::cputrace_bluestore, y)
#else //BLUESTORE_COMMON_CPUTRACE
#define BLUE_SCOPE(y)
#endif //BLUESTORE_COMMON_CPUTRACE
};

class BlueStoreRepairer
{
  ceph::mutex lock = ceph::make_mutex("BlueStore::BlueStoreRepairer::lock");

public:
  // to simplify future potential migration to mempools
  using fsck_interval = interval_set<uint64_t>;

  // Structure to track what pextents are used for specific cid/oid.
  // Similar to Bloom filter positive and false-positive matches are 
  // possible only.
  // Maintains two lists of bloom filters for both cids and oids
  //   where each list entry is a BF for specific disk pextent
  //   The length of the extent per filter is measured on init.
  // Allows to filter out 'uninteresting' pextents to speadup subsequent
  //  'is_used' access. 
  struct StoreSpaceTracker {
    const uint64_t BLOOM_FILTER_SALT_COUNT = 2;
    const uint64_t BLOOM_FILTER_TABLE_SIZE = 32; // bytes per single filter
    const uint64_t BLOOM_FILTER_EXPECTED_COUNT = 16; // arbitrary selected
    static const uint64_t DEF_MEM_CAP = 128 * 1024 * 1024;

    typedef mempool::bluestore_fsck::vector<bloom_filter> bloom_vector;
    bloom_vector collections_bfs;
    bloom_vector objects_bfs;
    
    bool was_filtered_out = false; 
    uint64_t granularity = 0; // extent length for a single filter

    StoreSpaceTracker() {
    }
    StoreSpaceTracker(const StoreSpaceTracker& from) :
      collections_bfs(from.collections_bfs),
      objects_bfs(from.objects_bfs),
      granularity(from.granularity) {
    }

    void init(uint64_t total,
	      uint64_t min_alloc_size,
	      uint64_t mem_cap = DEF_MEM_CAP) {
      ceph_assert(!granularity); // not initialized yet
      ceph_assert(std::has_single_bit(min_alloc_size));
      ceph_assert(mem_cap);
      
      total = round_up_to(total, min_alloc_size);
      granularity = total * BLOOM_FILTER_TABLE_SIZE * 2 / mem_cap;

      if (!granularity) {
	granularity = min_alloc_size;
      } else {
	granularity = round_up_to(granularity, min_alloc_size);
      }

      uint64_t entries = round_up_to(total, granularity) / granularity;
      collections_bfs.resize(entries,
        bloom_filter(BLOOM_FILTER_SALT_COUNT,
                     BLOOM_FILTER_TABLE_SIZE,
                     0,
                     BLOOM_FILTER_EXPECTED_COUNT));
      objects_bfs.resize(entries, 
        bloom_filter(BLOOM_FILTER_SALT_COUNT,
                     BLOOM_FILTER_TABLE_SIZE,
                     0,
                     BLOOM_FILTER_EXPECTED_COUNT));
    }
    inline uint32_t get_hash(const coll_t& cid) const {
      return cid.hash_to_shard(1);
    }
    inline void set_used(uint64_t offset, uint64_t len,
			 const coll_t& cid, const ghobject_t& oid) {
      ceph_assert(granularity); // initialized
      
      // can't call this func after filter_out has been applied
      ceph_assert(!was_filtered_out);
      if (!len) {
	return;
      }
      auto pos = offset / granularity;
      auto end_pos = (offset + len - 1) / granularity;
      while (pos <= end_pos) {
        collections_bfs[pos].insert(get_hash(cid));
        objects_bfs[pos].insert(oid.hobj.get_hash());
        ++pos;
      }
    }
    // filter-out entries unrelated to the specified(broken) extents.
    // 'is_used' calls are permitted after that only
    size_t filter_out(const fsck_interval& extents);

    // determines if collection's present after filtering-out 
    inline bool is_used(const coll_t& cid) const {
      ceph_assert(was_filtered_out);
      for(auto& bf : collections_bfs) {
        if (bf.contains(get_hash(cid))) {
          return true;
        }
      }
      return false;
    }
    // determines if object's present after filtering-out 
    inline bool is_used(const ghobject_t& oid) const {
      ceph_assert(was_filtered_out);
      for(auto& bf : objects_bfs) {
        if (bf.contains(oid.hobj.get_hash())) {
          return true;
        }
      }
      return false;
    }
    // determines if collection's present before filtering-out 
    inline bool is_used(const coll_t& cid, uint64_t offs) const {
      ceph_assert(granularity); // initialized
      ceph_assert(!was_filtered_out);
      auto &bf = collections_bfs[offs / granularity];
      if (bf.contains(get_hash(cid))) {
        return true;
      }
      return false;
    }
    // determines if object's present before filtering-out 
    inline bool is_used(const ghobject_t& oid, uint64_t offs) const {
      ceph_assert(granularity); // initialized
      ceph_assert(!was_filtered_out);
      auto &bf = objects_bfs[offs / granularity];
      if (bf.contains(oid.hobj.get_hash())) {
        return true;
      }
      return false;
    }
  };

public:
  void fix_per_pool_omap(KeyValueDB *db, int);
  bool remove_key(KeyValueDB *db, const std::string& prefix, const std::string& key);
  bool fix_shared_blob(KeyValueDB::Transaction txn,
			uint64_t sbid,
			bluestore_extent_ref_map_t* ref_map,
			size_t repaired = 1);
  bool fix_statfs(KeyValueDB *db, const std::string& key,
    const store_statfs_t& new_statfs);

  bool fix_leaked(KeyValueDB *db,
		  FreelistManager* fm,
		  uint64_t offset, uint64_t len);
  bool fix_false_free(KeyValueDB *db,
		      FreelistManager* fm,
		      uint64_t offset, uint64_t len);
  bool fix_spanning_blobs(
    KeyValueDB* db,
    std::function<void(KeyValueDB::Transaction)> f);

  bool preprocess_misreference(KeyValueDB *db);

  unsigned apply(KeyValueDB* db);

  void note_misreference(uint64_t offs, uint64_t len, bool inc_error) {
    std::lock_guard l(lock);
    misreferenced_extents.union_insert(offs, len);
    if (inc_error) {
      ++to_repair_cnt;
    }
  }
  //////////////////////
  //In fact two methods below are the only ones in this class which are thread-safe!!
  void inc_repaired(size_t n = 1) {
    to_repair_cnt += n;
  }
  void request_compaction() {
    need_compact = true;
  }
  //////////////////////

  void init_space_usage_tracker(
    uint64_t total_space, uint64_t lres_tracking_unit_size)
  {
    //NB: not for use in multithreading mode!!!
    space_usage_tracker.init(total_space, lres_tracking_unit_size);
  }
  void set_space_used(uint64_t offset, uint64_t len,
    const coll_t& cid, const ghobject_t& oid) {
    std::lock_guard l(lock);
    space_usage_tracker.set_used(offset, len, cid, oid);
  }
  inline bool is_used(const coll_t& cid) const {
    //NB: not for use in multithreading mode!!!
    return space_usage_tracker.is_used(cid);
  }
  inline bool is_used(const ghobject_t& oid) const {
    //NB: not for use in multithreading mode!!!
    return space_usage_tracker.is_used(oid);
  }

  const fsck_interval& get_misreferences() const {
    //NB: not for use in multithreading mode!!!
    return misreferenced_extents;
  }
  KeyValueDB::Transaction get_fix_misreferences_txn() {
    //NB: not for use in multithreading mode!!!
    return fix_misreferences_txn;
  }

private:
  std::atomic<unsigned> to_repair_cnt = { 0 };
  std::atomic<bool> need_compact = { false };
  KeyValueDB::Transaction fix_per_pool_omap_txn;
  KeyValueDB::Transaction fix_fm_leaked_txn;
  KeyValueDB::Transaction fix_fm_false_free_txn;
  KeyValueDB::Transaction remove_key_txn;
  KeyValueDB::Transaction fix_statfs_txn;
  KeyValueDB::Transaction fix_shared_blob_txn;

  KeyValueDB::Transaction fix_misreferences_txn;
  KeyValueDB::Transaction fix_onode_txn;

  StoreSpaceTracker space_usage_tracker;

  // non-shared extents with multiple references
  fsck_interval misreferenced_extents;

};

#endif
