// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef SNAPMAPPER_H
#define SNAPMAPPER_H

#include <atomic>
#include <cstring>
#include <map>
#include <set>
#include <string>
#include <utility>

#include "common/hobject.h"
#include "common/map_cacher.hpp"
#ifdef WITH_CRIMSON
#  include "crimson/os/futurized_store.h"
#  include "crimson/os/futurized_collection.h"
#endif
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/object.h"
#include "os/ObjectStore.h"
#include "osd/OSDMap.h"
#include "osd/SnapMapReaderI.h"

// 将缓存的键值操作限定到一个集合内的指定元数据对象。
class OSDriver : public MapCacher::StoreDriver<std::string, ceph::buffer::list> {
// 经典路径借用 ObjectStore 指针，Crimson 路径保存可分派到具体存储的后端句柄。
#ifdef WITH_CRIMSON
  using ObjectStoreT = crimson::os::BackendStore;
  using CollectionHandleT = crimson::os::FuturizedStore::Shard::CollectionRef;
  ObjectStoreT os;
#else
  using ObjectStoreT = ObjectStore;
  using CollectionHandleT = ObjectStoreT::CollectionHandle;
  ObjectStoreT *os;
#endif

  // 读请求使用已打开的集合，写事务也从这里取得集合标识。
  CollectionHandleT ch;
  // 绑定快照映射或已清理区间所在的对象，避免两类写入混用目标。
  ghobject_t hoid;

public:
  // 适配器只向调用者已有的事务追加操作，生命周期内由调用者持有底层事务。
  class OSTransaction : public MapCacher::Transaction<std::string, ceph::buffer::list> {
    friend class OSDriver;
    // 复制集合标识，使写操作与驱动的读路径指向同一集合。
    coll_t cid;
    // 每条 omap 指令都使用绑定时选定的元数据对象。
    ghobject_t hoid;
    // 借用事务指针，提交时机由组织 PG 或 OSD 更新的一方决定。
    ceph::os::Transaction *t;
    // 仅由驱动将读目标和调用者的事务配对。
    OSTransaction(
      const coll_t &cid,
      const ghobject_t &hoid,
      ceph::os::Transaction *t)
      : cid(cid), hoid(hoid), t(t) {}
  public:
    // 将新的编码值按键批量写入事务。
    void set_keys(
      const std::map<std::string, ceph::buffer::list> &to_set) override {
      // 相同键由新值覆盖，其他映射行保持不变。
      t->omap_setkeys(cid, hoid, to_set);
    }
    // 把已失效的映射键加入删除集。
    void remove_keys(
      const std::set<std::string> &to_remove) override {
      // 仅删除指定的 omap 行，保留承载其他映射的对象。
      t->omap_rmkeys(cid, hoid, to_remove);
    }
    // 让事务应用回调持有缓存更新的引用，直至本地应用。
    void add_callback(
      Context *c) override {
      // 回调交由事务管理，此处没有等待副本提交。
      t->register_on_applied(c);
    }
  };

  // 为一次外层事务创建轻量适配器，供多个映射改动共用。
  OSTransaction get_transaction(
    ceph::os::Transaction *t) const {
    // 用集合句柄取出写入所需的标识，沿用当前驱动的对象。
    return OSTransaction(ch->get_cid(), hoid, t);
  }

// 经典路径若只提供集合标识，先打开集合再交给接收句柄的构造函数。
#ifndef WITH_CRIMSON
  OSDriver(ObjectStoreT *os, const coll_t& cid, const ghobject_t &hoid) :
    OSDriver(os, os->open_collection(cid), hoid) {}
#endif

// 两种后端都保存调用者传入的集合句柄，后续逐键访问复用该句柄。
#ifdef WITH_CRIMSON
  OSDriver(ObjectStoreT os, CollectionHandleT ch, const ghobject_t &hoid) :
    os(os),
    ch(ch),
    hoid(hoid) {}
#else
  OSDriver(ObjectStoreT *os, CollectionHandleT ch, const ghobject_t &hoid) :
    os(os),
    ch(ch),
    hoid(hoid) {}
#endif

  // 批量点查成功后仍需检查缺键，经典路径透传读取结果，Crimson 将读取错误转成负错误码。
  int get_keys(
    const std::set<std::string> &keys,
    std::map<std::string, ceph::buffer::list> *out) override;
  // 严格越过给定键，经典路径取首行，Crimson 跳过非映射行，两者耗尽时都返回 -ENOENT。
  int get_next(
    const std::string &key,
    std::pair<std::string, ceph::buffer::list> *next) override;
  // 经典路径按包含起始键的下界定位区间，Crimson 点查成功时要求恰好返回一行。
  int get_next_or_current(
    const std::string &key,
    std::pair<std::string, ceph::buffer::list> *next_or_current) override;
};

/**
 * SnapMapper
 *
 * Manages two mappings:
 *  1) hobject_t -> {snapid}
 *  2) snapid -> {hobject_t}
 *
 * We accomplish this using two sets of keys:
 *  1) OBJECT_PREFIX + obj.str() -> encoding of object_snaps
 *  2) MAPPING_PREFIX + poolid + snapid_t + obj.str() -> encoding of std::pair<snapid_t, obj>
 *
 * The on disk strings and encodings are implemented in to_raw, to_raw_key,
 * from_raw, to_object_key.
 *
 * The object -> {snapid} mapping is primarily included so that the
 * SnapMapper state can be verified against the external PG state during
 * scrub etc.
 *
 * The 2) mapping is arranged such that all objects in a particular
 * snap will sort together, and so that all objects in a pg for a
 * particular snap will group under up to 8 prefixes.
 */
// 按 PG 的哈希范围与分片维护双向映射，并为清理任务保留跨批次的扫描位置。
class SnapMapper : public Scrub::SnapMapReaderI {
  friend class MapperVerifier; // unit-test support
  friend class DirectMapper; // unit-test support
  friend class ScrubberRunTest; // unit-test support
  friend std::ostream& operator<<(std::ostream &lhs, const SnapMapper &sm);

public:
  // 使用所属 Ceph 上下文读取快照校验配置。
  CephContext* cct;
  // 每个 OBJ_ 值保存一份克隆标识及其全部快照引用。
  struct object_snaps {
    // 保存被引用的对象版本，供解码时还原完整记录。
    hobject_t oid;
    // 集合中的每个快照都应有一条指向该克隆的 SNA_ 行。
    std::set<snapid_t> snaps;
    // 构造写回所需的独立记录，后续编码不依赖调用者持有集合。
    object_snaps(hobject_t oid, const std::set<snapid_t> &snaps)
      : oid(oid), snaps(snaps) {}
    // 读取时先创建空记录，再从对象行填充两个字段。
    object_snaps() {}
    // 以带版本的格式写入整个对象行。
    void encode(ceph::buffer::list &bl) const;
    // 按写入顺序恢复克隆和引用集合。
    void decode(ceph::buffer::list::const_iterator &bp);
    void dump(ceph::Formatter *f) const;
    static std::list<object_snaps> generate_test_instances();
  };

  // 每个 SNA_ 值只表示一个快照对一个克隆的引用。
  struct Mapping {
    // 记录用于枚举的快照编号，同一克隆可被多个快照引用。
    snapid_t snap;
    // 保存清理任务需要的完整克隆标识，免去解析键中的对象名。
    hobject_t hoid;
    // 用同一个引用对构造键和值，保持两者指向一致。
    explicit Mapping(const std::pair<snapid_t, hobject_t> &in)
      : snap(in.first), hoid(in.second) {}
    // 零值仅用于解码前初始化，实际编号取自存储值。
    Mapping() : snap(0) {}
    // 以版本一的布局依次编码快照编号和克隆。
    void encode(ceph::buffer::list &bl) const {
      ENCODE_START(1, 1, bl);
      encode(snap, bl);
      encode(hoid, bl);
      ENCODE_FINISH(bl);
    }
    // 按映射值的版本边界读取一对引用信息。
    void decode(ceph::buffer::list::const_iterator &bl) {
      DECODE_START(1, bl);
      decode(snap, bl);
      decode(hoid, bl);
      DECODE_FINISH(bl);
    }
    void dump(ceph::Formatter *f) const {
      f->dump_unsigned("snap", snap);
      f->dump_stream("hoid") << hoid;
    }
    static std::list<Mapping> generate_test_instances() {
      std::list<Mapping> o;
      o.emplace_back();
      o.emplace_back();
      o.back().snap = 1;
      o.back().hoid = hobject_t(object_t("objname"), "key", 123, 456, 0, "");
      return o;
    }
  };

// 经典 OSD 巡检从两个元数据对象比对已清理区间和残留映射，发现中止请求后由调用方舍弃不完整结果。
#ifndef WITH_CRIMSON
  struct Scrubber {
    CephContext *cct;
    ObjectStore *store;
    ObjectStore::CollectionHandle ch;
    ghobject_t mapping_hoid;
    ghobject_t purged_snaps_hoid;

    int64_t pool;
    snapid_t begin, end;

    bool _parse_p(std::string_view key, std::string_view value);

    Mapping mapping;
    shard_id_t shard;

    bool _parse_m(std::string_view key, std::string_view value);

    std::vector<std::tuple<int64_t, snapid_t, uint32_t, shard_id_t>> stray;

    /// if set (by another thread) while run() is walking the keys, run()
    /// stops early, and sets 'aborted'
    const std::atomic<bool>* abort_requested;
    /// true if run() stopped before scanning all the mapping keys: 'stray'
    /// may then be incomplete
    bool aborted{false};

    Scrubber(
      CephContext *cct,
      ObjectStore *store,
      ObjectStore::CollectionHandle& ch,
      ghobject_t mapping_hoid,
      ghobject_t purged_snaps_hoid,
      const std::atomic<bool>* abort_requested = nullptr)
      : cct(cct),
	store(store),
	ch(ch),
	mapping_hoid(mapping_hoid),
	purged_snaps_hoid(purged_snaps_hoid),
	abort_requested(abort_requested) {}

    void run();

  private:
    bool should_abort() {
      if (abort_requested &&
	  abort_requested->load(std::memory_order_relaxed)) {
	aborted = true;
      }
      return aborted;
    }
  };
#endif

  // 按版本和池接收已清理区间，把邻接合并产生的删改追加到调用者事务。
  static void record_purged_snaps(
    CephContext *cct,
    OSDriver& backend,
    OSDriver::OSTransaction&& txn,
    std::map<epoch_t,mempool::osdmap::map<int64_t,snap_interval_set_t>> purged_snaps);

private:
  // 返回覆盖指定快照的同池半开区间，只有成功时两个边界才可使用。
  static int _lookup_purged_snap(
    CephContext *cct,
    OSDriver& backend,
    int64_t pool, snapid_t snap,
    snapid_t *begin, snapid_t *end);
  // 把区间编码到待写表，同池同末项的记录共用一个键。
  static void make_purged_snap_key_value(
    int64_t pool, snapid_t begin,
    snapid_t end, std::map<std::string,ceph::buffer::list> *m);
  // 按区间内最后一个快照编号构造可定位的行键。
  static std::string make_purged_snap_key(int64_t pool, snapid_t last);

  // note: marked 'mutable', as functions as a cache and used in some 'const'
  // functions.
  // 在存储结果上叠加尚未应用的写入和删除，供点查和顺序扫描共用。
  mutable MapCacher::MapCacher<std::string, ceph::buffer::list> backend;

  // 生成指定池和快照的扫描起点，尚未限定 PG。
  static std::string get_prefix(int64_t pool, snapid_t snap);
  // 从引用对生成单条反向键，用于按旧集合清除索引。
  std::string to_raw_key(
    const std::pair<snapid_t, hobject_t> &to_map) const;

  // 按快照编号和克隆生成巡检预期的反向键。
  std::string to_raw_key(snapid_t snap, const hobject_t& clone) const;

  // 同时生成供批量插入的反向键与编码值。
  std::pair<std::string, ceph::buffer::list> to_raw(
    const std::pair<snapid_t, hobject_t> &to_map) const;

  // 扫描时从键值对的值中取出快照编号和对象。
  static std::pair<snapid_t, hobject_t> from_raw(
    const std::pair<std::string, ceph::buffer::list> &image);

  // 点查核对时直接解码命中行的值。
  static std::pair<snapid_t, hobject_t> from_raw(
    const ceph::buffer::list& image);

  // 按本分片和克隆定位唯一的集合记录。
  std::string to_object_key(const hobject_t &hoid) const;

  // 向使用整数错误码的内部调用者返回完整对象行。
  int get_snaps(const hobject_t &oid, object_snaps *out) const;

  // 将对象行声明的每个引用展开成一个待核查键。
  std::set<std::string> to_raw_keys(
    const hobject_t &clone,
    const std::set<snapid_t> &snaps) const;

  // 只替换对象行，反向索引由外层按变更类型维护。
  void set_snaps(
    const hobject_t &oid,
    const object_snaps &out,
    MapCacher::Transaction<std::string, ceph::buffer::list> *t);

  // 只删除对象行，调用方须事先取得清理反向键所需的旧集合。
  void clear_snaps(
    const hobject_t &oid,
    MapCacher::Transaction<std::string, ceph::buffer::list> *t);

  // True if hoid belongs in this mapping based on mask_bits and match
  // 只检查哈希低位是否匹配 PG 种子，池和分片由键空间限定。
  bool check(const hobject_t &hoid) const;

  // 读出旧引用后将两个方向的删除加入同一事务。
  int _remove_oid(
    const hobject_t &oid,    ///< [in] oid to remove
    MapCacher::Transaction<std::string, ceph::buffer::list> *t ///< [out] transaction
    );

  /// Get snaps (as an 'object_snaps' object) for oid
  // 统一对象行读取和错误分类，供两套返回接口复用。
  tl::expected<object_snaps, SnapMapReaderI::result_t> get_snaps_common(
    const hobject_t &hoid) const;

  /// \returns vector with the first objects with @snap as a snap
  // 从当前前缀起最多收集指定数量的克隆，跨调用保留前缀位置。
  std::vector<hobject_t> get_objects_by_prefixes(
    snapid_t snap,
    unsigned max);

  // 有序保存当前 PG 可匹配的分片和哈希前缀组合。
  std::set<std::string>           prefixes;
  // maintain a current active prefix
  // 指向仍需检查的前缀，批次填满时留在原处。
  std::set<std::string>::iterator prefix_itr;
  // associate the active prefix with a snap
  // 标明游标所属快照，CEPH_NOSNAP 表示未绑定清理任务。
  snapid_t                        prefix_itr_snap;

  // reset the prefix iterator to the first prefix hash
  // 切换快照或重建前缀后回到首项，字符串仅用于记录重置原因。
  void reset_prefix_itr(snapid_t snap, const char *s);
 public:
  // 生成两个方向共用的分片部分，使不同纠删码分片的键互不混淆。
  static std::string make_shard_prefix(shard_id_t shard) {
    // 无分片编号时省略整个分片段，兼容副本池的键格式。
    if (shard == shard_id_t::NO_SHARD)
      return std::string();
    char buf[20];
    // 用点号引出十六进制分片编号，末尾的下划线将它与对象文本分开。
    int r = snprintf(buf, sizeof(buf), ".%x", (int)shard);
    ceph_assert(r < (int)sizeof(buf));
    return std::string(buf, r) + '_';
  }

  // 只识别反向索引前缀，不校验后续编号或值。
  static bool is_mapping(const std::string &to_test);

  // 当前用于判断对象归属的哈希低位数，分裂或合并后会变化。
  uint32_t mask_bits;
  // 固定的 PG 种子，与对象哈希的有效低位比较。
  const uint32_t match;
  std::string last_key_checked;
  // 限定清理扫描的池，避免混入其他池相同编号的快照。
  const int64_t pool;
  // 标识本地 PG 分片，无分片时取 NO_SHARD。
  const shard_id_t shard;
  // 预先格式化供读写键复用的分片字符串。
  const std::string shard_prefix;
  // 绑定存储驱动和 PG 归属信息，初始化首次扫描的前缀集合。
  SnapMapper(
    CephContext* cct,
    MapCacher::StoreDriver<std::string, ceph::buffer::list> *driver,
    uint32_t match,  ///< [in] pgid
    uint32_t bits,   ///< [in] current split bits
    int64_t pool,    ///< [in] pool
    shard_id_t shard ///< [in] shard
    );

  /// Update bits in case of pg split or merge
  // 同步更新归属判断与扫描范围，使旧游标失效。
  void update_bits(
    uint32_t new_bits  ///< [in] new split bits
    );

  /**
   * The key prefixes of the objects that belong to this PG. In a mapping
   * key, the prefix follows the pool and the snap (see
   * ceph::osd::purged_snaps::mapping_key_object()).
   * Crimson keeps a snap-mapper object per PG, and that object may hold
   * keys of objects that are no longer in the PG (following a PG split).
   */
  // 返回内部前缀集合的引用，跨分裂保留旧范围时需自行复制。
  const std::set<std::string>& get_object_prefixes() const {
    return prefixes;
  }

  /**
   * The key prefixes of the objects of a PG (or of a shard of it).
   * In the keys of both mappings, one of these prefixes follows the
   * fixed part of the key (see is_key_under_prefixes()).
   */
  // 在实际迁移键前可直接按子 PG 参数计算目标范围。
  static std::set<std::string> make_object_prefixes(
    uint32_t bits,    ///< [in] the split bits of the PG
    uint32_t match,   ///< [in] the PG's seed
    int64_t pool,     ///< [in] pool
    shard_id_t shard  ///< [in] shard
    );

  /**
   * Is 'key' a key - of either the object-to-snaps or the snap-to-object
   * mapping - of an object under one of 'prefixes'?
   *
   * Used when a PG that has a snap-mapper object of its own (Crimson) is
   * split: the keys of the objects that move to the child PG must move
   * to the child's snap-mapper object.
   */
  // 分裂时仅凭键文本筛出应随对象迁移的两个方向的记录。
  static bool is_key_under_prefixes(
    std::string_view key,
    const std::set<std::string>& prefixes  ///< [in] see make_object_prefixes()
    );

  // 返回当前迭代位置，重建前缀集合后旧迭代器失效。
  const std::set<std::string>::iterator get_prefix_itr() {
    return prefix_itr;
  }

  /// Flush pending snap-mapper writes into the provided transaction,
  /// then reset the MapCacher backend. This should be called on pg
  /// interval change to ensure in-flight snap-mapper state is persisted
  /// before the cache is cleared.
  // PG 区间切换时将缓存中未应用的改动转入指定事务。
  void flush_and_reset_backend(
    MapCacher::Transaction<std::string, ceph::buffer::list> *t) {
    // 先追加写入和删除再重置缓存，外层仍须提交事务。
    backend.flush_and_reset(t);
  }

  /// Update snaps for oid, empty new_snaps removes the mapping
  // 已有映射按引用缩减处理，非空新集合遇到缺行时改走完整创建。
  int update_snaps(
    const hobject_t &oid,       ///< [in] oid to update
    const std::set<snapid_t> &new_snaps, ///< [in] new snap std::set
    const std::set<snapid_t> *old_snaps, ///< [in] old snaps (for debugging)
    MapCacher::Transaction<std::string, ceph::buffer::list> *t ///< [out] transaction
    ); ///@ return error, 0 on success

  /// Add mapping for oid, must not already be mapped
  // 新建克隆时同时写入对象行及每个快照的反向行。
  void add_oid(
    const hobject_t &oid,       ///< [in] oid to add
    const std::set<snapid_t>& new_snaps, ///< [in] snaps
    MapCacher::Transaction<std::string, ceph::buffer::list> *t ///< [out] transaction
    );

  /// Returns first object with snap as a snap
  // 返回至多 max 个候选克隆，空结果供清理状态机判断是否出队。
  std::optional<std::vector<hobject_t>> get_next_objects_to_trim(
    snapid_t snap,              ///< [in] snap to check
    unsigned max                ///< [in] max to get
    );  ///< @return nullopt if no more objects

  /// Remove mapping for oid
  // 删除对象行及其列出的所有反向行，缺少对象行时无法枚举旧引用。
  int remove_oid(
    const hobject_t &oid,    ///< [in] oid to remove
    MapCacher::Transaction<std::string, ceph::buffer::list> *t ///< [out] transaction
    ); ///< @return error, -ENOENT if the object is not mapped

  /// Get snaps for oid
  // 可传空输出指针仅检查读取结果，失败保留原输出。
  int get_snaps(
    const hobject_t &oid,     ///< [in] oid to get snaps for
    std::set<snapid_t> *snaps ///< [out] snaps
    ) const; ///< @return error, -ENOENT if oid is not recorded

  // 按克隆的 PG 日志类型选择新建、缩减或移除双向映射。
  void update_snap_map(
    const pg_log_entry_t& i,
    MapCacher::Transaction<std::string, ceph::buffer::list> *t);

  /// Get snaps for oid - alternative interface
  // 为只需对象行的读者保留分类错误。
  tl::expected<std::set<snapid_t>, SnapMapReaderI::result_t> get_snaps(
    const hobject_t &hoid) const final;

  /**
   * get_snaps_check_consistency
   *
   * Returns snaps for hoid as in get_snaps(), but additionally validates the
   * snap->hobject_t mappings ('SNA_' entries).
   */
  // 核对预期反向行的对象和快照集合，修复决定留给巡检后端。
  tl::expected<std::set<snapid_t>, SnapMapReaderI::result_t>
  get_snaps_check_consistency(const hobject_t &hoid) const final;
};
WRITE_CLASS_ENCODER(SnapMapper::object_snaps)
WRITE_CLASS_ENCODER(SnapMapper::Mapping)

inline std::ostream& operator<<(std::ostream& os, const SnapMapper& sm)
{
  os << fmt::format(" [pg_id:{:x}, match:{}, mask_bits:{}, "
                    "last_key_checked:{}, pool:{}, shard:{}, "
                    "shard_prefix: {}, prefixes: {}] ",
                    sm.match, sm.match, sm.mask_bits, sm.last_key_checked,
                    sm.pool, sm.shard.id, sm.shard_prefix, sm.prefixes);
  return os;
}

#endif
