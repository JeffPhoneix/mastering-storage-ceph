// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <vector>

#include "common/map_cacher.hpp"
#include "osd/osd_types_fmt.h"
#include "osd/SnapMapper.h"  // for OSDriver

namespace librados {
struct object_id_t;
}

struct inconsistent_obj_wrapper;
struct inconsistent_snapset_wrapper;
class PgScrubber;

namespace Scrub {

/**
 * Storing errors detected during scrubbing.
 *
 * From both functional and internal perspectives, the store is a pair of key-value
 * databases: one maps objects to shallow errors detected during their scrubbing,
 * and other stores deep errors.
 * Note that the first store is updated in both shallow and in deep scrubs. The
 * second - only while deep scrubbing.
 *
 * The DBs can be consulted by the operator, when trying to list 'errors known
 * at this point in time'. Whenever a scrub starts - the relevant entries in the
 * DBs are removed. Specifically - the shallow errors DB is recreated each scrub,
 * while the deep errors DB is recreated only when a deep scrub starts.
 *
 * When queried - the data from both DBs is merged for each named object, and
 * returned to the operator.
 *
 * Implementation:
 * Each of the two DBs is implemented as OMAP entries of a single, uniquely named,
 * object. Both DBs are cached using the general KV Cache mechanism.
 */

// 每个 PG 分片用两个临时对象保存巡检结果，浅巡检后仍可查询上次深巡检记录。
class Store {
 public:
  // 析构要求两级暂存区都已排空，事务完成由外层管理。
  ~Store();

  // 借用巡检器和对象存储，把两个临时对象的创建操作加入调用方事务。
  Store(
      PgScrubber& scrubber,
      ObjectStore& osd_store,
      ObjectStore::Transaction* t,
      const spg_t& pgid,
      const coll_t& coll);


  /// mark down detected errors, either shallow or deep
  // 以池和对象标识为键暂存错误，深巡检还会保留完整编码。
  void add_object_error(int64_t pool, const inconsistent_obj_wrapper& e);

  // 快照集错误只进入浅层库，与普通对象错误使用不同键前缀。
  void add_snap_error(int64_t pool, const inconsistent_snapset_wrapper& e);

  // and a variant-friendly interface:
  // 供变体访问器按对象错误类型分派，无需调用方拆解分片信息。
  void add_error(int64_t pool, const inconsistent_obj_wrapper& e);
  // 访问器遇到快照集记录时转入专用键空间。
  void add_error(int64_t pool, const inconsistent_snapset_wrapper& e);

  // 只检查尚未交给缓存的记录，不能据此判断已有 OMAP 是否为空。
  [[nodiscard]] bool is_empty() const;
  // 传入事务时追加两库写入，空指针则只丢弃暂存记录。
  void flush(ObjectStore::Transaction*);

  /// remove both shallow and deep errors DBs. Called on interval.
  // PG 区间切换时安排删除两个对象，调用方持有本实例直到事务完成。
  void cleanup(ObjectStore::Transaction*);

  /**
   * prepare the Store object for a new scrub session.
   * This involves clearing one or both of the errors DBs, and resetting
   * the cache.
   *
   * @param level: the scrub level to prepare for. Whenever a deep scrub
   * is requested, both the shallow and deep errors DBs are cleared.
   * If, on the other hand, a shallow scrub is requested, only the shallow
   * errors DB is cleared.
   */
  // 指定本轮级别并重置要重建的库，复用实例前由调用方先排空暂存区。
  void reinit(ObjectStore::Transaction* t, scrub_level_t level);

  // 从指定快照集之后开始取页，空名称表示从该池范围开头读。
  std::vector<ceph::buffer::list> get_snap_errors(
    int64_t pool,
    const librados::object_id_t& start,
    uint64_t max_return) const;

  // 按对象键归并两库，同一对象合并后只占一个返回名额。
  std::vector<ceph::buffer::list> get_object_errors(
    int64_t pool,
    const librados::object_id_t& start,
    uint64_t max_return) const;

  std::ostream& gen_prefix(std::ostream& out, std::string_view fn) const;

 private:
  /**
   * at_level_t
   *
   * The machinery for caching and storing errors at a specific scrub level.
   */
  // 每一级独立持有 OMAP 驱动、在途缓存以及尚未写入事务的结果。
  struct at_level_t {
    // 先接管驱动再让缓存引用成员地址，避免指向传入的临时驱动。
    at_level_t(const spg_t& pgid, const ghobject_t& err_obj, OSDriver&& drvr)
	: errors_hoid{err_obj}
	, driver{std::move(drvr)}
	, backend{&driver}
    {}

    /// the object in the PG store, where the errors are stored
    // 清空键或删除整个库时用此临时对象标识定位目标。
    ghobject_t errors_hoid;

    /// abstracted key fetching
    // 将读写绑定到本级对象和 PG 集合，供缓存访问底层存储。
    OSDriver driver;

    /// a K,V cache for the errors that are detected during the scrub
    /// session. The errors marked for a specific object are stored as
    /// an OMap entry with the object's name as the key.
    // 查询时同时考虑已交给事务的在途键和底层 OMAP 键。
    MapCacher::MapCacher<std::string, ceph::buffer::list> backend;

    /// a temp object mapping seq-id to inconsistencies
    // 按编码后的对象或快照集键暂存，同一批内同键以后一次赋值为准。
    std::map<std::string, ceph::buffer::list> results;
  };

  // 游标把本条编码值和下一次查询要排除的键一起返回。
  using CacherPosData =
      MapCacher::MapCacher<std::string, ceph::buffer::list>::PosAndData;
  // 无值时携带错误码，包括遍历到底时的 -ENOENT。
  using ExpCacherPosData = tl::expected<CacherPosData, int>;

  /// access to the owning Scrubber object, for logging mostly
  // 借用拥有本库的巡检器，供读取 PG 上下文。
  PgScrubber& m_scrubber;

  /// the OSD's storage backend
  // 两个驱动共用 OSD 的对象存储，库自身不接管其生命周期。
  ObjectStore& object_store;

  /// the collection (i.e. - the PG store) in which the errors are stored
  // 固定两级临时对象所属的 PG 集合。
  const coll_t coll;

  // 由 reinit 设置，控制深库是否更新以及查询时如何取舍同键记录。
  scrub_level_t current_level;

  /**
   * the machinery (backend details, cache, etc.) for storing both levels
   * of errors (note: 'optional' to allow delayed creation w/o dynamic
   * allocations; and 'mutable', as the caching mechanism is used in const
   * methods)
   */
  // 每轮都重建浅库，常量查询仍可经缓存读取在途值。
  mutable std::optional<at_level_t> shallow_db;
  // 仅深巡检重建深库，浅巡检期间保留此前数据。
  mutable std::optional<at_level_t> deep_db;

  // 在两个开区间边界之间按键排序返回，最多取指定条数。
  std::vector<ceph::buffer::list> get_errors(
      const std::string& start,
      const std::string& end,
      uint64_t max_return) const;

  // 另一侧用尽后从当前游标继续单库读取，沿用本页剩余额度。
  void collect_specific_store(
      MapCacher::MapCacher<std::string, ceph::buffer::list>& backend,
      ExpCacherPosData& latest,
      std::vector<bufferlist>& errors,
      std::string_view end_key,
      uint64_t max_return) const;

  /**
   * Clear the DB of errors at a specific scrub level by performing an
   * omap_clear() on the DB object, and resetting the MapCacher.
   */
  // 在事务中清空指定对象的键，同时重置对应的在途缓存。
  void clear_level_db(
      ObjectStore::Transaction* t,
      at_level_t& db,
      std::string_view db_name);

  /**
   * merge the two error wrappers - fetched from both DBs for the same object.
   * Specifically, the object errors are or'ed, and so are the per-shard
   * entries.
   */
  // 同键时依据最近巡检级别和对象用户版本选取结果，分片字段分别处理。
  bufferlist merge_encoded_error_wrappers(
      ExpCacherPosData& latest_sh,
      ExpCacherPosData& latest_dp) const;
};
}  // namespace Scrub
