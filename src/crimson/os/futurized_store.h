// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <limits>
#include <string>
#include <string_view>
#include <map>
#include <optional>
#include <vector>

#include <seastar/core/future.hh>

#include "os/Transaction.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/smp_helpers.h"
#include "crimson/osd/exceptions.h"
#include "include/buffer_fwd.h"
#include "include/uuid.h"
#include "osd/osd_types.h"
#include "os/ObjectStore.h"

namespace ceph::os {
class Transaction;
}

namespace crimson::os {
class FuturizedStore;
// 跨核传递的是后端引用和定位信息，具体分片留到目标核上查找。
struct BackendStore {
  // 借用启动流程创建的存储实例，复制路由不会延长实例寿命。
  FuturizedStore &f_store;  // indicate alienstore/seastore/cyanstore, not shard store
  // 目标核号也可取 GLOBAL_STORE，表示该后端允许在任意核上调用。
  store_shard_t shard_id;       // indicate on which core it should run
  // 同一核可以承载多个分片，此索引只在选定核的本地分片表内解释。
  store_index_t store_index;    // indicate which shard store on this core
  // 保存后端给出的核号与索引组合，构造路由本身不切换执行核。
  BackendStore(FuturizedStore &f_store, store_shard_t shard_id, store_index_t store_index)
    : f_store(f_store), shard_id(shard_id), store_index(store_index) {}
};

// True when the store shard can be used on this reactor. GLOBAL_STORE
// (AlienStore) is not pinned to one core.
// 判断能否直接调用分片，避免将全局后端的特殊值当作实际核号。
inline bool is_store_local(const BackendStore& store) {
  return store.shard_id == seastar::this_shard_id() ||
         store.shard_id == GLOBAL_STORE;
}

// 存储实例管理整库生命周期，对象和事务操作由下层分片接口承担。
class FuturizedStore {
public:
  // 每个分片提供集合内的读写入口，调用前须先按后端路由选到正确的实例。
  class Shard {
  public:
    // 分片的设备、队列等运行状态留给具体后端初始化。
    Shard() = default;
    // 允许经分片基类指针释放后端持有的资源。
    virtual ~Shard() = default;
    // no copying
    // 分片与其运行位置绑定，禁止复制构造或用另一分片覆盖现有实例。
    explicit Shard(const Shard& o) = delete;
    const Shard& operator=(const Shard& o) = delete;

    // 按核内索引逐轮分配分片，每轮依次覆盖所有反应器核。
    bool is_shard_store_active(store_index_t store_index, uint32_t store_shard_nums) {
      // 全局序号从零开始，最后一轮可能只有部分核分到有效分片。
      if(seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index >= store_shard_nums) {
        // store_index is out of range {} - inactivating this store shard
        // 超出实际分片总数的槽位不得接收存储请求。
        return false;
      }
      // 序号落在分配范围内，当前核可以启用这个槽位。
      return true;
    }

    // Returns true when the local store is full (failsafe limit); checked at
    // OSDOp boundary, where data-allocating ops are dropped with -EAGAIN so
    // the client resends. Default false.
    // 未实现本地容量保护的后端默认放行，覆盖实现可让 OSD 在分配前拒绝写入。
    virtual bool is_storage_full() const { return false; }

    // 按值传递集合引用，让异步任务可以继续持有后端句柄。
    using CollectionRef = boost::intrusive_ptr<FuturizedCollection>;
    // 存在性查询以布尔值表达缺失，单独保留输入输出错误。
    using base_errorator = crimson::errorator<crimson::ct_error::input_output_error>;
    // 读路径还须区分对象不存在和设备读失败。
    using read_errorator = crimson::errorator<crimson::ct_error::enoent,
					      crimson::ct_error::input_output_error>;
    // 从集合中指定对象的字节偏移开始读，操作标志默认为零。
    virtual read_errorator::future<ceph::bufferlist> read(
      CollectionRef c,
      const ghobject_t& oid,
      uint64_t offset,
      // SeaStore 将零长度解释为读至对象末尾，起点已到末尾则返回空缓冲区。
      size_t len,
      uint32_t op_flags = 0) = 0;

    // 按区间顺序拼接对象内容，结果不为区间之间的空隙补字节。
    virtual read_errorator::future<ceph::bufferlist> readv(
      CollectionRef c,
      const ghobject_t& oid,
      // 区间以字节偏移和长度表示，异步遍历结束前须保留被引用的区间集。
      interval_set<uint64_t>& m,
      uint32_t op_flags = 0) = 0;

    // 只查询对象是否存在，调用方可据此区分缺失与查询失败。
    virtual base_errorator::future<bool> exists(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) = 0;

    // 对象缺失报 ENOENT，指定属性不存在时可报 ENODATA。
    using get_attr_errorator = crimson::errorator<
      crimson::ct_error::enoent,
      crimson::ct_error::enodata>;
    // 按名称读取一个扩展属性，名称视图本身不持有字符数据。
    virtual get_attr_errorator::future<ceph::bufferlist> get_attr(
      CollectionRef c,
      const ghobject_t& oid,
      std::string_view name,
      uint32_t op_flags = 0) const = 0;

    // 批量读取允许属性表为空，缺少对象则走错误通道。
    using get_attrs_ertr = crimson::errorator<
      crimson::ct_error::enoent>;
    // 用属性名索引二进制值，透明比较器允许直接用字符串视图查找。
    using attrs_t = std::map<std::string, ceph::bufferlist, std::less<>>;
    // 一次取回对象的属性表，后端若共用属性存储，表中也可能包含 OMAP 头。
    virtual get_attrs_ertr::future<attrs_t> get_attrs(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) = 0;

    // 获取对象状态时保留对象缺失和输入输出失败两种错误。
    using stat_ertr = crimson::errorator<
      crimson::ct_error::enoent,
      crimson::ct_error::input_output_error>;
    // 读取单个对象的大小等状态，与整库存储空间统计分开。
    virtual stat_ertr::future<struct stat> stat(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) = 0;

    // OMAP 查询也按字符串键返回缓冲区，复用属性表的表示。
    using omap_values_t = attrs_t;
    // 输入键集合去重，同一个键只需查询一次。
    using omap_keys_t = std::set<std::string>;
    // 只取指定键对应的已有条目，调用方按返回表中的键匹配结果。
    virtual read_errorator::future<omap_values_t> omap_get_values(
      CollectionRef c,
      const ghobject_t& oid,
      const omap_keys_t& keys,
      uint32_t op_flags = 0) = 0;

    /**
     * Iterate over object map with user-provided callable
     *
     * Warning! f cannot block or perform IO and must not wait on a future.
     *
     * @param c collection
     * @param oid object
     * @param start_from where the iterator should point to at
     *                   the beginning
     * @param f callable that takes OMAP key and corresponding
     *          value as string_views and controls iteration
     *          by the return. It is executed for every object's
     *          OMAP entry from `start_from` till end of the
     *          object's OMAP or till the iteration is stopped
     *          by `STOP`. Please note that if there is no such
     *          entry, `visitor` will be called 0 times.
     * @return omap_iter_ret_t on success
     *         omap_iter_ret_t::STOP means omap_iterate() is stopped by f,
     *         omap_iter_ret_t::NEXT means omap_iterate() reaches the end of omap tree
     */
    // 每次访问只借用当前键值视图，回调须同步决定继续或停止。
    using omap_iterate_cb_t = std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)>;
    // 冲突后重访前可由调用方清理上轮累积结果，或要求停止遍历。
    using omap_iterate_conf_t = std::function<ObjectStore::omap_iter_ret_t()>;
    // 从指定查找位置遍历，返回 STOP 表示提前停止，NEXT 表示已遍历到末尾。
    virtual read_errorator::future<ObjectStore::omap_iter_ret_t> omap_iterate(
      CollectionRef c,   ///< [in] collection
      const ghobject_t &oid, ///< [in] object
      ObjectStore::omap_iter_seek_t start_from, ///< [in] where the iterator should point to at the beginning
      omap_iterate_cb_t callback,
      ///< [in] the callback function for each OMAP entry after start_from till end of the OMAP or
      /// till the iteration is stopped by `STOP`.
      uint32_t op_flags = 0,
      // SeaStore 首轮不调用此钩子，重试时仅在提供钩子后才询问是否继续。
      omap_iterate_conf_t on_conflict = nullptr
      ) = 0;

    // 单独取得对象的 OMAP 头，避免为了读头而扫描键值条目。
    virtual get_attr_errorator::future<bufferlist> omap_get_header(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) = 0;

    // 按对象标识范围分页，返回本页对象及下次继续查找的位置。
    virtual seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>> list_objects(
      CollectionRef c,
      const ghobject_t& start,
      const ghobject_t& end,
      // 上限按对象个数计，与单个对象的数据长度无关。
      uint64_t limit,
      uint32_t op_flags = 0) const = 0;

    // 先为新集合取得句柄，创建集合的持久化操作还需写入事务。
    virtual seastar::future<CollectionRef> create_new_collection(const coll_t& cid) = 0;

    // 打开已有集合，SeaStore 在当前核及索引下找不到该集合时返回空引用。
    virtual seastar::future<CollectionRef> open_collection(const coll_t& cid) = 0;

    // 将池选项传给集合，SeaStore 当前直接返回成功而未应用这些选项。
    virtual seastar::future<> set_collection_opts(CollectionRef c,
                                        const pool_opts_t& opts) = 0;

  public:
    // 接收已摘除回调的事务，后端以返回的期约向外层报告完成。
    virtual seastar::future<> do_transaction_no_callbacks(
      CollectionRef ch,
      ceph::os::Transaction&& txn) = 0;

  public:
    // 已取得正确分片时直接提交，由此包装层负责成功通知。
    seastar::future<> do_transaction(
      CollectionRef ch,
      ceph::os::Transaction&& txn) {
      // 先从事务移出三组上下文，合并后由唯一指针持有直到提交结束。
      std::unique_ptr<Context> on_commit(
	ceph::os::Transaction::collect_all_contexts(txn));
      // 移交集合引用和事务，后端期约失败会跳过成功回调并向上传播异常。
      return do_transaction_no_callbacks(
	std::move(ch), std::move(txn)
      ).then([on_commit=std::move(on_commit)]() mutable {
	// 成功后解除智能指针所有权，因为 complete 会自行销毁上下文。
	auto c = on_commit.release();
	// 空事务也可能未登记任何通知，仅在存在回调时报告成功。
	if (c) c->complete(0);
	// 等同步回调返回后再完成对调用方的通知。
	return seastar::now();
      });
    }


    /**
     * flush
     *
     * Flushes outstanding transactions on ch, returned future resolves
     * after any previously submitted transactions on ch have committed.
     *
     * @param ch [in] collection on which to flush
     */
    // 默认借用同一集合的事务顺序建立屏障，SeaStore 另有覆盖实现。
    virtual seastar::future<> flush(CollectionRef ch) {
      // 排入空事务并等待其完成，使此前提交的事务先越过提交点。
      return do_transaction(ch, ceph::os::Transaction{});
    }

    // error injection
    virtual seastar::future<> inject_data_error(const ghobject_t& o) {
      return seastar::now();
    }

    virtual seastar::future<> inject_mdata_error(const ghobject_t& o) {
      return seastar::now();
    }

    // 以对象内起始字节偏移为键，值为对应数据区间的字节数。
    using fiemap_ret_t = std::map<uint64_t, uint64_t>;
    // 查询指定范围的数据分布，SeaStore 对零长度查询延伸到对象末尾。
    virtual read_errorator::future<fiemap_ret_t> fiemap(
      CollectionRef ch,
      const ghobject_t& oid,
      uint64_t off,
      uint64_t len,
      uint32_t op_flags = 0) = 0;

    // 返回扩展属性名的字节上限，供构造写事务前校验。
    virtual unsigned get_max_attr_name_length() const = 0;

    /// The allocation unit of the store, in bytes; 0 if the store has
    /// none. Fixed once the store is mounted.
    // 挂载后可据此按字节估算分配粒度，默认零表示没有指定分配单元。
    virtual uint64_t get_min_alloc_size() const {
      return 0;
    }

    /// Size limits, in bytes, of the xattr and omap entries that the
    /// store can keep. A store transaction cannot fail, so the OSD must
    /// reject a larger entry before it builds the transaction.
    // 汇集单条扩展属性和 OMAP 的字节限制，供 OSD 提交前拒绝超长输入。
    struct kv_limits_t {
      // 属性名上限由具体后端给出，独立于整条键值的上限。
      uint64_t max_attr_name_len;
      /// key + value of one xattr or one omap entry
      // 键与值的合计字节数受此限制，默认最大整数表示不另设限。
      uint64_t max_kv_len = std::numeric_limits<uint64_t>::max();
      // 即使键值总长合规，OMAP 键本身仍须满足单键上限。
      uint64_t max_omap_key_len = std::numeric_limits<uint64_t>::max();
      // OMAP 头单独计长，不计入任一普通条目的键值长度。
      uint64_t max_omap_header_len = std::numeric_limits<uint64_t>::max();
    };

    /**
     * get_kv_limits
     *
     * All the limits in one call. The default has only the attribute
     * name limit, and no limit for the other sizes.
     */
    // 默认只查询属性名限制，其余字段沿用各自的最大值。
    virtual kv_limits_t get_kv_limits() const {
      return kv_limits_t{.max_attr_name_len = get_max_attr_name_length()};
    }
  };

public:
  // 按配置创建单一后端实例，调用方接管所有权并负责后续启动。
  static std::unique_ptr<FuturizedStore> create(const std::string& type,
                                                const std::string& data,
                                                const ConfigValues& values);
  // 记录构造时所在核，供后端检查整库管理操作的执行位置。
  FuturizedStore()
  : primary_core(seastar::this_shard_id())
  {}

  // 工厂返回基类独占指针，释放时须调用实际后端的析构函数。
  virtual ~FuturizedStore() = default;

  // no copying
  // 启动流程用唯一指针管理整库实例，OSD 和分片路由只借用它，禁止复制和赋值。
  explicit FuturizedStore(const FuturizedStore& o) = delete;
  const FuturizedStore& operator=(const FuturizedStore& o) = delete;

  //return the number of store shards
  // 启动后端并返回存储分片总数，供上层安排集合与分片的对应关系。
  virtual seastar::future<uint32_t> start() = 0;

  // 结束后端运行并等待分片服务停止，与卸载已挂载的存储分开。
  virtual seastar::future<> stop() = 0;

  // 挂载失败通过带具体错误码的期约交还调用方。
  using mount_ertr = crimson::errorator<crimson::stateful_ec>;
  // 打开已有存储并等待后端完成挂载，SeaStore 在此阶段恢复已有状态。
  virtual mount_ertr::future<> mount() = 0;

  // 等待后端关闭已挂载的存储，之后才能释放相应运行资源。
  virtual seastar::future<> umount() = 0;

  // 格式化也保留后端返回的具体错误码，供初始化流程判断失败原因。
  using mkfs_ertr = crimson::errorator<crimson::stateful_ec>;
  // 用给定的 OSD 标识初始化存储布局，后续挂载读取这份身份信息。
  virtual mkfs_ertr::future<> mkfs(uuid_d new_osd_fsid) = 0;

  // 汇总整库容量与使用量，总量有余仍可能有单个分片已满。
  virtual seastar::future<store_statfs_t> stat() const = 0;

  // 按池编号查询空间统计，统计范围由后端实现决定。
  virtual seastar::future<store_statfs_t> pool_statfs(int64_t pool_id) const = 0;

  /// true if any store shard is past its local full limit
  /// (Shard::is_storage_full()), the limit at which the OSD rejects writes.
  /// One shard can reach it while stat() still shows space left overall.
  // 整库查询默认返回假，需要分片保护的后端自行汇总各分片状态。
  virtual seastar::future<bool> is_any_shard_storage_full() const {
    return seastar::make_ready_future<bool>(false);
  }

  virtual seastar::future<> report_stats() { return seastar::now(); }

  // 读取本地存储标识，OSD 用它填写超级块中的 osd_fsid。
  virtual uuid_d get_fsid() const  = 0;

  /// Override to report a tighter per-object cap than osd_max_object_size.
  // 默认采用 OSD 配置的单对象字节上限，后端可进一步收紧。
  virtual uint64_t get_max_object_size() const {
    return crimson::common::local_conf()->osd_max_object_size;
  }

  /// The name of the xattr that holds the omap header, for a store that
  /// keeps the omap header with the xattrs of the object. Then
  /// Shard::get_attrs() returns the omap header with the xattrs, under
  /// this name; no such xattr means no omap header.
  // 默认不指定承载 OMAP 头的属性名，调用方不能据此判定对象没有头。
  virtual std::optional<std::string_view> get_omap_header_attr_name() const {
    return std::nullopt;
  }

  // 按键写入存储实例的元数据，与集合内对象的扩展属性分开。
  virtual seastar::future<> write_meta(const std::string& key,
				       const std::string& value) = 0;

  // called on the shard and get this FuturizedStore::shard;
  // 取得可随请求传递的路由，SeaStore 可将没有本地分片的核映射到其他核。
  virtual BackendStore get_backend_store(store_index_t store_index) = 0;
  // 在目标核按索引取回分片引用，省略索引时选该核的第一个槽位。
  virtual Shard& get_sharded_store(store_index_t store_index = 0) = 0;

  // 同时返回状态和值，SeaStore 缺键返回负一和空串，不能仅凭空串判错。
  virtual seastar::future<std::tuple<int, std::string>> read_meta(
    const std::string& key) = 0;

  // 每条记录把集合标识关联到所属核及该核内的存储索引。
  using coll_core_t = std::pair<coll_t, std::pair<core_id_t, store_index_t>>;
  // 枚举已有集合及其位置，便于上层在相应分片重新打开集合。
  virtual seastar::future<std::vector<coll_core_t>> list_collections() = 0;

  // 提供 OSD 选择默认设备类别时使用的名称。
  virtual seastar::future<std::string> get_default_device_class() = 0;

  // 查询数据设备的后端类型，默认返回空字符串表示未提供名称。
  virtual seastar::future<std::string> get_data_backend_type_name() {
    return seastar::make_ready_future<std::string>();
  }

  // 缓存设备类型独立查询，SeaStore 没有缓存设备时也返回空字符串。
  virtual seastar::future<std::string> get_cache_backend_type_name() {
    return seastar::make_ready_future<std::string>();
  }

  /// Run garbage collection on all shards until space ratios are acceptable.
  /// Default implementation is a no-op (for stores that don't need GC).
  // 默认不做回收，SeaStore 覆盖此入口并在有效分片上等待清理器达到空间目标。
  virtual seastar::future<> do_gc() { return seastar::now(); }
protected:
  // 保留创建核号，SeaStore 用它约束启动和读写整库元数据等操作。
  const core_id_t primary_core;
};

// 按路由调用分片成员，把同步值和异步结果统一交给发起核的调用方。
template<auto MemberFunc, typename... Args>
auto with_store(BackendStore store, Args&&... args)
{
  // 只在编译期推导成员返回类型，实际调用留到选好分片之后。
  using raw_return_type = decltype((std::declval<crimson::os::FuturizedStore::Shard>().*MemberFunc)(std::forward<Args>(args)...));

  // 先识别带类型化错误的期约，以便跨核后恢复原有错误集合。
  constexpr bool is_errorator = is_errorated_future_v<raw_return_type>;
  // 普通 Seastar 期约无需剥离或重建错误包装。
  constexpr bool is_seastar_future = seastar::is_future<raw_return_type>::value && !is_errorator;
  // 同步返回值在本地也要包装成期约，使调用方式与跨核路径一致。
  constexpr bool is_plain = !is_errorator && !is_seastar_future;
  // 保存发起核号，后续传回结果时不使用存储分片的核号。
  const auto original_core = seastar::this_shard_id();
  // 要求分区数与反应器数匹配时，非全局后端不应出现需要跨核的路由。
  if(crimson::common::get_conf<bool>("seastore_require_partition_count_match_reactor_count") &&
     !is_store_local(store) &&
     store.shard_id != GLOBAL_STORE) {
    // 到此已判定目标非本地，触发断言以暴露违反配置约束的映射。
    ceph_assert(store.shard_id == seastar::this_shard_id());
  }
  // 同核分片和全局后端均可直接使用当前核上的接口。
  if (is_store_local(store)) {
    // 同步成员先在当前核求值，再用结果构造已就绪的期约。
    if constexpr (is_plain) {
      return seastar::make_ready_future<raw_return_type>(
        (store.f_store.get_sharded_store(store.store_index).*MemberFunc)(std::forward<Args>(args)...));
    } else {
      // 异步成员直接返回原期约，保留后端的完成时间和错误类型。
      return (store.f_store.get_sharded_store(store.store_index).*MemberFunc)(std::forward<Args>(args)...);
    }
  } else {
    // 跨核调用带类型化错误的成员时，先用底层期约通过调度接口。
    if constexpr (is_errorator) {
      // 在存储核执行成员调用，发起核只等待提交返回的结果。
      auto fut = seastar::smp::submit_to(
        store.shard_id,
        // 元组按值保存转发参数，显式传入的引用包装仍要求原对象在调用期间存活。
        [store, args=std::make_tuple(std::forward<Args>(args)...)]() mutable {
          // 在目标核展开参数，移动元组使其中持有的值可以交给分片。
          return std::apply([store](auto&&... args) {
            // 先按核内索引调用成员，再用 to_base 暂时去掉类型化错误包装。
            return (store.f_store.get_sharded_store(store.store_index).*MemberFunc)(
              std::forward<decltype(args)>(args)...).to_base();
          }, std::move(args));
        // 仅成功值进入回送步骤，失败沿底层期约传播。
        }).then([original_core] (auto&& result) {
          // 把结果捕获到发起核的任务中，避免继续借用当前回调参数。
          return seastar::smp::submit_to(original_core,
            [result = std::forward<decltype(result)>(result)]() mutable {
              return std::forward<decltype(result)>(result);
          });
        });
      // 重建成员声明的错误期约，让调用方仍能按原错误类型处理失败。
      return raw_return_type(std::move(fut));
    } else {
      // 普通期约和同步值都由跨核提交接口接收，无需转换错误类型。
      auto fut = seastar::smp::submit_to(
        store.shard_id,
        // 让排队任务持有参数元组，等目标核开始执行再展开。
        [store, args=std::make_tuple(std::forward<Args>(args)...)]() mutable {
        return std::apply([store](auto&&... args) {
          // 在目标核解析分片索引并转发参数，提交接口等待异步成员完成。
          return (store.f_store.get_sharded_store(store.store_index).*MemberFunc)(
            std::forward<decltype(args)>(args)...);
        }, std::move(args));
      });
      // 无返回值的期约成功时没有结果可搬移，只需发回完成信号。
      if constexpr (std::is_same_v<raw_return_type, seastar::future<>>) {
        return fut.then([original_core] {
          // 等待发起核执行空通知，目标端异常会跳过这个成功分支。
          return seastar::smp::submit_to(original_core, [] {
            return seastar::make_ready_future<>();
          });
        });
      } else {
        // 有值时把成功结果交给发起核，异常继续沿期约传递。
        return fut.then([original_core](auto&& result) {
          return seastar::smp::submit_to(original_core,
            [result = std::forward<decltype(result)>(result)]() mutable {
              // 从回送任务持有的结果构造返回值，供发起方继续使用。
              return std::forward<decltype(result)>(result);
          });
        });
      }
    }
  }
}

// 事务单独路由，以便在移动事务之前摘出回调并留在发起核完成。
seastar::future<> with_store_do_transaction(
  BackendStore store,
  FuturizedStore::Shard::CollectionRef ch,
  ceph::os::Transaction&& txn);

}
