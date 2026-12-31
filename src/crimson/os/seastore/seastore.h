// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <deque>
#include <map>
#include <optional>
#include <string>
#include <typeinfo>
#include <unordered_map>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics_types.hh>

#include "include/uuid.h"

#include "os/Transaction.h"
#include "crimson/common/throttle.h"
#include "crimson/common/smp_helpers.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"

#include "crimson/os/seastore/device.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/transaction_interruptor.h"
#include "crimson/os/seastore/onode_manager.h"
#include "crimson/os/seastore/omap_manager.h"
#include "crimson/os/seastore/collection_manager.h"
#include "crimson/os/seastore/collection_manager/flat_collection_manager.h"
#include "crimson/os/seastore/object_data_handler.h"

namespace crimson::os::seastore {

// 对象节点承载布局和树根，具体实现由对象索引管理器提供。
class Onode;
// 异步查找和批内缓存通过侵入式引用保持节点存活。
using OnodeRef = boost::intrusive_ptr<Onode>;
// 每个有效分片使用独立事务管理器协调索引、日志和回收。
class TransactionManager;

enum class op_type_t : uint8_t {
    DO_TRANSACTION = 0,
    READ,
    GET_ATTR,
    GET_ATTRS,
    STAT,
    OMAP_GET_VALUES,
    OMAP_ITERATE,
    MAX
};

enum class txn_stage_t : uint8_t {
    THROTTLER_WAIT = 0, // waiting for a throttler slot
    WRITER_RESERVE,    // reserving projected usage before the writer gate
    WRITER_GATE_WAIT,  // waiting for the writer gate (other writers, background)
    BUILD,             // building the transaction (_do_transaction_step loop)
    BUILD_GET_ONODE,   // onode_manager get/get_or_create calls within BUILD
    SUBMIT_TOTAL,      // the whole submit_transaction (pipeline + journal write)
    // Sub-phases of submit_transaction:
    SUBMIT_RESERVE,        // enter(reserve_projected_usage) + epm reserve_projected_usage
    SUBMIT_OOL_WRITE,      // write_delayed + write_preallocated OOL extents (device I/O)
    SUBMIT_LBA_UPDATE,     // update_lba_mappings
    SUBMIT_PREPARE_ENTER,  // enter(prepare) pipeline stage (global OrderedExclusive wait)
    SUBMIT_PREPARE_RECORD, // prepare_record (record encoding)
    SUBMIT_JOURNAL,        // journal->submit_record -- POST-lock (not part of the hold)
    // Sampled per op in dispatch_batches(), not per batch with the stages above:
    QUEUE_WAIT,            // enqueue in pending_txns -> start of the batch carrying it
    MAX
};

// 集合句柄保存集合身份，取得句柄本身不创建盘上记录。
class SeastoreCollection final : public FuturizedCollection {
public:
  // 转发集合构造参数，句柄由分片按集合标识复用。
  template <typename... T>
  SeastoreCollection(T&&... args) :
    FuturizedCollection(std::forward<T>(args)...) {}
};

// 一个集合可能横跨两个不连续的排序区间，分别保留左右边界。
/**
 * col_obj_ranges_t
 *
 * Represents the two ghobject_t ranges spanned by a PG collection.
 * Temp objects will be within [temp_begin, temp_end) and normal objects
 * will be in [obj_begin, obj_end).
 */
struct col_obj_ranges_t {
  // 临时池内第一个候选对象键。
  ghobject_t temp_begin;
  // 临时对象扫描的排他上界，与起点重合时范围为空。
  ghobject_t temp_end;
  // 普通对象所在池的起始排序键。
  ghobject_t obj_begin;
  // 普通对象的排他上界，用于裁剪调用者的结束键。
  ghobject_t obj_end;
};

// 负责全库设备和跨核路由，具体对象操作由本地存储分片执行。
class SeaStore final : public FuturizedStore {
public:
  // 提供挂载前即可使用的键值接口，生产实现读写目录文件。
  class MDStore {
  public:
    // 元数据写沿用存储基础错误集合。
    using write_meta_ertr = base_ertr;
    // 完成结果只传递成功或错误，不返回写入长度。
    using write_meta_ret = write_meta_ertr::future<>;
    // 保存一个键的文本值，调用者须等待写入完成。
    virtual write_meta_ret write_meta(
      const std::string &key,
      const std::string &val
    ) = 0;

    // 元数据读取允许传递文件层基础错误。
    using read_meta_ertr = base_ertr;
    // 可选值区分键不存在和存在但值为空。
    using read_meta_ret = write_meta_ertr::future<std::optional<std::string>>;
    // 读取指定键，缺键通过空可选值返回。
    virtual read_meta_ret read_meta(const std::string &key) = 0;

    // 允许外层通过接口指针销毁具体存储实现。
    virtual ~MDStore() {}
  };
  // 外层存储独占元数据实现的生命周期。
  using MDStoreRef = std::unique_ptr<MDStore>;

  // 一个实例对应当前核的一个存储槽，独立维护事务队列和管理器。
  class Shard : public FuturizedStore::Shard {
  public:
    // 用本地槽号取得设备分片，依据盘上分片总数决定是否激活。
    Shard(
      std::string root,
      Device* device,
      std::vector<Device*> &cache_devices,
      std::vector<Device*> &data_devices,
      bool is_test,
      uint32_t store_shard_nums,
      store_index_t store_index = 0);
    // 管理器和设备的异步关闭由卸载路径完成。
    ~Shard() = default;

    // 返回对象逻辑大小和按设备块大小估算的块数。
    stat_ertr::future<struct stat> stat(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    // 从字节偏移读取，长度为零表示读至对象末尾。
    read_errorator::future<ceph::bufferlist> read(
      CollectionRef c,
      const ghobject_t& oid,
      uint64_t offset,
      size_t len,
      uint32_t op_flags = 0) override final;

    // 逐区间独立读取并顺序拼接，各段可能来自不同事务视图。
    read_errorator::future<ceph::bufferlist> readv(
      CollectionRef c,
      const ghobject_t& oid,
      interval_set<uint64_t>& m,
      uint32_t op_flags = 0) override final;

    // 对象索引中找不到节点时返回假。
    base_errorator::future<bool> exists(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    // 查询单个扩展属性，属性缺失可与对象缺失区分。
    get_attr_errorator::future<ceph::bufferlist> get_attr(
      CollectionRef c,
      const ghobject_t& oid,
      std::string_view name,
      uint32_t op_flags = 0) const override final;

    // 合并属性树和节点内联区的内容。
    get_attrs_ertr::future<attrs_t> get_attrs(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    // 只返回给定键集中实际存在的映射项。
    read_errorator::future<omap_values_t> omap_get_values(
      CollectionRef c,
      const ghobject_t& oid,
      const omap_keys_t& keys,
      uint32_t op_flags = 0) override final;

    // 从指定位置遍历，重试时可由冲突回调决定是否停止。
    read_errorator::future<ObjectStore::omap_iter_ret_t> omap_iterate(
      CollectionRef c,
      const ghobject_t &oid,
      ObjectStore::omap_iter_seek_t start_from,
      omap_iterate_cb_t callback,
      uint32_t op_flags = 0,
      omap_iterate_conf_t on_conflict = nullptr) override final;

    // 对象映射头通过保留的扩展属性键访问。
    get_attr_errorator::future<bufferlist> omap_get_header(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    // 按集合范围和数量上限返回对象及续读游标。
    /// std::get<1>(ret) returns end if and only if the listing has listed all
    /// the items within the range, otherwise it returns the next key to be listed.
    seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>> list_objects(
      CollectionRef c,
      const ghobject_t& start,
      const ghobject_t& end,
      uint64_t limit,
      uint32_t op_flags = 0) const override final;

    // 只准备内存句柄，持久化创建需要另交集合操作。
    seastar::future<CollectionRef> create_new_collection(const coll_t& cid) override final;
    // 仅在本核本槽的集合列表中找到记录时返回句柄。
    seastar::future<CollectionRef> open_collection(const coll_t& cid) override final;
    // 当前接口接受池选项但不持久化这些设置。
    seastar::future<> set_collection_opts(CollectionRef c,
                                        const pool_opts_t& opts) override final;

    // 接管已分离回调的事务，返回的 future 只确认所在批次的本地提交。
    seastar::future<> do_transaction_no_callbacks(
      CollectionRef ch,
      ceph::os::Transaction&& txn) override final;

    // 先让空事务通过本地队列，再等待事务管理器刷新日志。
    /* Note, flush() machinery must go through the same pipeline
     * stages and locks as do_transaction. */
    seastar::future<> flush(CollectionRef ch) override final;

    // 查询对象字节范围内的数据映射，长度为零时查到末尾。
    read_errorator::future<fiemap_ret_t> fiemap(
      CollectionRef ch,
      const ghobject_t& oid,
      uint64_t off,
      uint64_t len,
      uint32_t op_flags = 0) override final;

    // 扩展属性名长度上限以字节计。
    unsigned get_max_attr_name_length() const override final {
      return 256;
    }

    // 最小分配粒度取主设备逻辑块的字节数。
    uint64_t get_min_alloc_size() const override final {
      return primary_device->get_block_size();
    }

    // 将映射管理器的键值容量换算为上层各项字节限制。
    kv_limits_t get_kv_limits() const override final {
      // 单条键值总预算由底层映射格式决定。
      const uint64_t max_kv_len = omap_manager::get_max_kv_length();
      return kv_limits_t{
        .max_attr_name_len = get_max_attr_name_length(),
        .max_kv_len = max_kv_len,
        .max_omap_key_len = omap_manager::get_max_key_length(),
        // The header is kept in the xattr tree with the key
        // OMAP_HEADER_XATTR_KEY (see _omap_set_header()).
        // 头部与保留键共用容量，需扣除键名占用的字节。
        .max_omap_header_len = max_kv_len - OMAP_HEADER_XATTR_KEY.size(),
      };
    }

    // 事务管理器尚未创建时不报告本槽已满。
    bool is_storage_full() const override final {
      return transaction_manager ? transaction_manager->is_storage_full() : false;
    }

    // 获取日志型和普通对象映射共用的根，调用方再按类型分派。
    omap_root_t select_log_omap_root(Onode& onode) const;

    // Error injection
    seastar::future<> inject_data_error(const ghobject_t& o) override final;
    seastar::future<> inject_mdata_error(const ghobject_t& o) override final;

  // only exposed to SeaStore
  public:
    // 等待本分片批处理退出后关闭管理器和设备。
    base_ertr::future<> umount();
    // 停止后台循环并按主清理器的空间条件执行显式回收。
    seastar::future<> do_gc();
    // init managers and mount transaction_manager
    // 有效分片先核验设备，再挂载事务管理器进行恢复。
    seastar::future<> mount_managers();

    // 返回集合标识及其所在核和本地槽号。
    seastar::future<std::vector<coll_core_t>> list_collections();

    // 仅更新本槽的事务根元数据，目录副本由外层写入。
    seastar::future<> write_meta(const std::string& key,
                                 const std::string& value);

    // 分片级设备类别查询声明，外层同名接口直接读取数据层配置。
    seastar::future<std::string> get_default_device_class();

    // 返回本槽的空间统计，空槽贡献零值。
    seastar::future<store_statfs_t> stat() const;

    // 从主设备元数据读取本存储标识。
    uuid_d get_fsid() const;

    // 创建事务层布局并提交对象索引和集合表的初始根。
    TransactionManager::alloc_extent_ertr::future<> mkfs_managers();

    // 按本槽的设备组合重建三类相互依赖的管理器。
    void init_managers();

    double reset_report_interval() const;

    device_stats_t get_device_stats(bool report_detail, double seconds) const;

    shard_stats_t get_io_stats(bool report_detail, double seconds) const;

    uint64_t get_num_batches() const {
      return stats.batch_txns.sample_count;
    }

    void set_batch_limits(uint64_t max_txns, uint64_t max_bytes) {
      batch_max_txns = max_txns;
      batch_max_bytes = max_bytes;
    }

    cache_stats_t get_cache_stats(bool report_detail, double seconds) const;

    // 返回核内槽号，配合核号才能定位存储分片。
    unsigned int get_store_index() const {
      return store_index;
    }

    // 标明槽位是否对应实际分区，不表示挂载已经完成。
    bool get_status() const {
      return store_active;
    }
  private:
    // 检查挂载设备的组标记、成员清单和编号唯一性。
    void validate_devices();
    // 在一次批提交期间同时持有原始操作流和内部写事务。
    struct internal_context_t {
      // 按队列顺序持有外部事务，供迭代器借用操作缓冲区并构造自己的集合和对象表。
      std::vector<ceph::os::Transaction> ext_transactions;

      // 移入两类事务的所有权，使解码与提交可安全跨越等待点。
      internal_context_t(
        std::vector<ceph::os::Transaction> &&_ext_transactions,
        TransactionRef &&transaction)
        : ext_transactions(std::move(_ext_transactions)),
          transaction(std::move(transaction)) {}

      // 本批所有操作修改同一个内部事务，最后只提交一次。
      TransactionRef transaction;

      // 累积整批操作构造耗时，包含查找节点的时间。
      seastar::lowres_clock::duration build_time{0};
      // 单独累计源节点查树耗时，缓存命中不计入。
      seastar::lowres_clock::duration get_onode_time{0};
      // 计量等待事务管理器提交的时间，不含队列等待。
      seastar::lowres_clock::duration submit_time{0};

    };

    // 每条排队请求保留独立的完成端和合批判据。
    struct batch_entry_t {
      // 入队后由分片持有原事务及其编码数据。
      ceph::os::Transaction txn;
      // 等待端返回给调用方，完成端随出队转入调度协程。
      seastar::promise<> pr;
      // 预扫操作码后置为假表示必须独占整批。
      bool batchable = true;
      // 外部事务的编码字节数，用于批量大小限制。
      uint64_t bytes = 0;
      // 额外计入每个操作的对齐和元数据预算，用于日志写入上限。
      uint64_t journal_bytes = 0;
      // 用单调时钟记录入队时刻，按请求计算排队时间。
      std::chrono::steady_clock::time_point enqueued;
    };
    // 本槽所有集合共用先进先出队列，出队后由调度协程接管。
    std::deque<batch_entry_t> pending_txns;
    // 从启动调度到排空一直为真，队列为空时仍可能有批次正在提交。
    bool batch_in_flight = false;

    // 事务数上限为零时不按个数封批。
    uint64_t batch_max_txns = 0;
    // 零表示不限制编码字节数，追加第二条及后续事务时仍检查日志长度上限。
    uint64_t batch_max_bytes = 0;

    // 串行执行各批，整批成功后才通知该批每个请求。
    seastar::future<> dispatch_batches();
    // 取走连续兼容的队首事务，按同序移出完成端和时间戳。
    std::vector<ceph::os::Transaction> build_next_batch(
      std::vector<seastar::promise<>>& pending_txns_promises,
      std::vector<std::chrono::steady_clock::time_point>& enqueued);
    // 在写门内将一批外部操作构造并提交为一个内部事务。
    seastar::future<> run_one_batch(std::vector<ceph::os::Transaction>&& txns);

    // 查询当前集合分裂位数，空值表示集合不存在。
    TransactionManager::read_extent_iertr::future<std::optional<unsigned>>
    get_coll_bits(CollectionRef ch, Transaction &t) const;

    static void transaction_dump(ceph::os::Transaction &t);

    // 为只读操作反复取得一致的事务和节点，冲突时重做整个回调。
    template <typename Ret, typename F>
    auto repeat_with_onode(
      CollectionRef ch,
      const ghobject_t &oid,
      Transaction::src_t src,
      const char* tname,
      op_type_t op_type,
      cache_hint_t cache_hint_flags,
      F &&f) const {
      auto begin_time = seastar::lowres_clock::now();
      // 在尝试之间保存对象标识、结果容器和可重复调用的函数。
      return seastar::do_with(
        oid, Ret{}, std::forward<F>(f),
        [this, ch, src, op_type, begin_time, tname, cache_hint_flags
        ](auto &oid, auto &ret, auto &f)
      {
        // 只有 EAGAIN 会重开读事务，已执行的用户回调不会随冲突撤销。
        return repeat_eagain([&, this, ch, src, tname, cache_hint_flags] {
          // 写事务不能复用这条无写门的重试路径。
          assert(src == Transaction::src_t::READ);
          ++(shard_stats.repeat_read_num);

          // 每次尝试都新建读事务，保留访问提示和请求名称。
          return transaction_manager->with_transaction_intr(
            src,
            tname,
	    cache_hint_flags,
            [&, this, ch, tname](auto& t)
          {
            LOG_PREFIX(SeaStoreS::repeat_with_onode);
            SUBDEBUGT(seastore, "{} cid={} oid={} ...",
                      t, tname, ch->get_cid(), oid);
            // 按集合及对象联合定位，缺失时跳过业务回调。
            return onode_manager->get_onode(t, ch->get_cid(), oid
            ).si_then([&](auto onode) {
              // 让节点引用覆盖回调返回的完整异步操作。
              return seastar::do_with(std::move(onode), [&](auto& onode) {
                // 回调读到的布局和数据必须属于同一个事务视图。
                return f(t, *onode);
              });
            }).si_then([&ret](auto _ret) {
              // 只有本轮回调成功才替换待返回结果。
              ret = _ret;
            });
          });
        }).safe_then([&ret, op_type, begin_time, this] {
          const_cast<Shard*>(this)->add_latency_sample(op_type,
                     seastar::lowres_clock::now() - begin_time);
          // 重试结束后才把成功结果交给调用者。
          return seastar::make_ready_future<Ret>(ret);
        });
      });
    }

    friend class SeaStoreOmapIterator;

    // 在现有事务内按节点长度裁剪读取区间。
    base_iertr::future<ceph::bufferlist> _read( 
      Transaction& t,
      Onode& onode,
      uint64_t offset,
      std::size_t len,
      uint32_t op_flags);

    // 单键查询在基础错误之外还需要表示键不存在。
    using omaptree_get_value_iertr = base_iertr::extend<
      crimson::ct_error::enodata
      >;
    // 异步返回属性的原始字节，空内容仍可表示命中。
    using omaptree_get_value_ret = omaptree_get_value_iertr::future<ceph::bufferlist>;
    // 先查内联属性，未命中再查扩展属性树。
    omaptree_get_value_ret _get_attr(
      Transaction& t,
      Onode& onode,
      std::string_view name) const;

    // 汇集同一节点的树上属性和内联属性。
    base_iertr::future<attrs_t> _get_attrs(
      Transaction& t,
      Onode& onode);

    // 由节点布局构造对象状态，不读取数据块。
    seastar::future<struct stat> _stat(
      Transaction& t,
      Onode& onode,
      const ghobject_t& oid);

    // 在已有读事务中查询裁剪后的映射范围。
    base_iertr::future<fiemap_ret_t> _fiemap(
      Transaction &t,
      Onode &onode,
      uint64_t off,
      uint64_t len) const;

    // 内部修改允许上报键值超出存储格式容量的错误。
    using tm_iertr = base_iertr::extend<
      crimson::ct_error::value_too_large>;
    // 单步完成只表示本步修改已加入事务，整批由外层提交。
    using tm_ret = tm_iertr::future<>;
    // 同一外部事务按数字索引查节点，同一批内跨事务则按真实身份查找。
    // Node-based per-txn onode cache (references stay valid as entries are
    // added) plus a cross-txn dedupe map for multi-txn batches.
    struct onode_cache_t {
      // 对集合和对象组成的联合键计算散列。
      struct pair_hash {
        // 合并两个散列值，键相等性仍由完整标识对判定。
        size_t operator()(const std::pair<coll_t, ghobject_t>& p) const noexcept {
          size_t h1 = std::hash<coll_t>{}(p.first);
          size_t h2 = std::hash<ghobject_t>{}(p.second);
          return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
        }
      };
      // 只有批内存在多个外部事务才维护第二级索引。
      bool track_cross_txn = false;
      // 高低各 32 位分别保存当前事务的集合索引和对象索引。
      std::unordered_map<uint64_t, OnodeRef> per_txn;
      // 同名对象可属于不同集合，跨事务缓存必须同时使用两种标识。
      std::unordered_map<std::pair<coll_t, ghobject_t>, OnodeRef, pair_hash> cross;

      // 创建缓存时一次确定本批是否需要跨事务复用。
      explicit onode_cache_t(bool multi_txn) : track_cross_txn(multi_txn) {}

      // 切换外部事务时数字索引重新编号，只清理第一级映射。
      void reset_for_txn() {
        per_txn.clear();
      }

      // 返回可回填的引用槽，未命中时先创建空引用。
      OnodeRef& slot(uint32_t cid_idx, uint32_t oid_idx) {
        // 先扩成 64 位再移位，保留完整的集合索引。
        return per_txn[(uint64_t(cid_idx) << 32) | oid_idx];
      }

      // 按真实身份查找同批先前操作已取得的节点。
      OnodeRef find_cross(const coll_t& cid, const ghobject_t& oid) const {
        // 单事务批次和空表直接返回空引用。
        if (!track_cross_txn || cross.empty()) {
          return {};
        }
        // 命中时复制引用，缓存本身仍持有节点。
        if (auto it = cross.find({cid, oid}); it != cross.end()) {
          return it->second;
        }
        return {};
      }

      // 将新查到或创建的节点登记给本批后续事务。
      void put_cross(const coll_t& cid, const ghobject_t& oid, const OnodeRef& ref) {
        // 单事务批次省去实名表的插入开销。
        if (track_cross_txn) {
          cross[{cid, oid}] = ref;
        }
      }

      // 删除或改名成功后撤销旧身份，避免同批后续操作复用失效节点。
      void erase_cross(const coll_t& cid, const ghobject_t& oid) {
        // 仅在启用跨事务缓存时需要清除该条目。
        if (track_cross_txn) {
          cross.erase({cid, oid});
        }
      }
    };
    // 消费一个操作头及对应载荷，等待该步完成再推进迭代器。
    tm_ret _do_transaction_step(
      internal_context_t &ctx,
      onode_cache_t &onodes,
      ceph::os::Transaction::iterator &i);

    // 清空两类映射和对象数据后移除节点。
    tm_ret _remove(
      internal_context_t &ctx,
      const coll_t &cid,
      OnodeRef &onode,
      const ghobject_t &oid);
    // 初始化已取得的对象节点所需的数据布局。
    tm_ret _touch(
      internal_context_t &ctx,
      Onode &onode);
    // 写入给定字节范围，超过旧末端时同步增长逻辑长度。
    tm_ret _write(
      internal_context_t &ctx,
      Onode &onode,
      uint64_t offset, size_t len,
      ceph::bufferlist &&bl,
      uint32_t fadvise_flags);
    // 复制整个对象，活动版本和快照的方向决定是否交换布局。
    tm_ret _clone(
      internal_context_t &ctx,
      Onode &onode,
      Onode &d_onode);
    // 按节点共享状态决定是否在修改前分离布局。
    tm_ret _maybe_copy_on_write(
      internal_context_t &ctx,
      Onode &onode,
      ObjectDataHandler &handler);
    // 在同一集合内迁移到已准备的目标节点。
    tm_ret _rename(
      internal_context_t &ctx,
      const coll_t &cid,
      OnodeRef &onode,
      OnodeRef &d_onode);
    // 将数据和元数据迁入目标，再从指定源集合移除旧节点。
    tm_ret _migrate_onode(
      internal_context_t &ctx,
      coll_t src_cid,
      OnodeRef &onode,
      OnodeRef &d_onode);
    // 指定源偏移、字节数和独立的目标偏移进行范围克隆。
    tm_ret _clone_range(
      internal_context_t &ctx,
      OnodeRef &src_onode,
      OnodeRef &dst_onode,
      extent_len_t srcoff,
      extent_len_t length,
      extent_len_t dstoff);
    // 在对象上限内将指定范围置零并保留较大的逻辑长度。
    tm_ret _zero(
      internal_context_t &ctx,
      Onode &onode,
      objaddr_t offset, extent_len_t len);
    // 把映射头作为保留扩展属性写入。
    tm_ret _omap_set_header(
      internal_context_t &ctx,
      Onode &onode,
      ceph::bufferlist &&header);
    // 同时清除映射头与映射键值。
    tm_ret _omap_clear(
      internal_context_t &ctx,
      Onode &onode);
    // 按新字节长度调整节点及底层数据范围。
    tm_ret _truncate(
      internal_context_t &ctx,
      Onode &onode, uint64_t size);
    // 接管属性集合，按内联容量分流到节点或属性树。
    tm_ret _setattrs(
      internal_context_t &ctx,
      Onode &onode,
      std::map<std::string,bufferlist>&& aset);
    // 按实际存储位置删除指定属性。
    tm_ret _rmattr(
      internal_context_t &ctx,
      Onode &onode,
      std::string name);
    // 清除两项内联属性和整棵扩展属性树。
    tm_ret _rmattrs(
      internal_context_t &ctx,
      Onode &onode);
    // 建立集合表记录并为普通集合初始化对象树。
    tm_ret _create_collection(
      internal_context_t &ctx,
      const coll_t& cid, int bits);
    // 依据位数和余数挑选迁入目标集合的对象。
    tm_ret _split_collection(
      internal_context_t &ctx,
      const coll_t cid, int bits, int rem, const coll_t dest_cid);
    // 将源对象全部迁入目标，调整目标位数并移除源集合。
    tm_ret _merge_collection(
      internal_context_t &ctx,
      coll_t cid,
      coll_t dest_cid,
      int bits);
    // 保留对象树根，只调整集合散列位数。
    tm_ret _collection_set_bits(
      internal_context_t &ctx,
      const coll_t cid, int bits);
    // 删除集合表项并撤销本槽缓存。
    tm_ret _remove_collection(
      internal_context_t &ctx,
      const coll_t& cid);

    // 按集合标识持有可复用句柄，缓存命中不证明盘上集合存在。
    std::map<coll_t, boost::intrusive_ptr<SeastoreCollection>> coll_map;
    // 查找或创建内存句柄，调用者自行决定是否先核实集合存在。
    boost::intrusive_ptr<SeastoreCollection> _get_collection(const coll_t& cid);

    static constexpr auto LAT_MAX = static_cast<std::size_t>(op_type_t::MAX);

    // Histogram bucket upper bounds in milliseconds (1ms–100ms).
    // Ops above 100ms land in the last bucket as overflow. The smallest
    // bucket is 1ms: sub-ms latencies are below lowres_clock resolution
    // (~task_quota) and cannot be resolved, so no finer buckets are kept.
    static constexpr std::array<double, 12> lat_hist_bounds_ms = {
      1,
      1.5, 2, 3,
      5,
      7.5, 10,
      15, 20,
      30, 50,
      100
    };

    static constexpr auto STAGE_MAX = static_cast<std::size_t>(txn_stage_t::MAX);
    // Upper bounds (milliseconds) for the per-stage do_transaction latency
    // histograms. Smallest bucket is 1ms; sub-ms is below lowres_clock
    // resolution (~task_quota) and cannot be resolved.
    static constexpr std::array<double, 12> STAGE_LAT_BUCKETS_MS = {
      1, 1.5, 2, 3, 5, 7.5,
      10, 15, 20, 30, 50, 100
    };

    // Upper bounds (bytes) for the size of one key + value written to
    // the xattr omap tree. 16384 is just above the largest entry that a
    // 64 KiB leaf accepts (16,382 B).
    static constexpr std::array<double, 10> XATTR_KV_SIZE_BUCKETS = {
      64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 65536
    };

    static constexpr std::array<double, 13> BATCH_TXNS_BUCKETS = {
      1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64, 128
    };
    static constexpr std::array<double, 11> BATCH_BYTES_BUCKETS = {
      4096, 16384, 65536, 131072, 262144, 524288,
      1048576, 2097152, 4194304, 8388608, 16777216
    };

    // Clock for the xattr change time: the change of one attr takes
    // microseconds, below the lowres_clock resolution.
    using xattr_clock_t = std::chrono::steady_clock;

    static constexpr double TAIL_SLOW_MS = 5;        // 5 ms
    static constexpr double TAIL_VERY_SLOW_MS = 10;  // 10 ms

    struct {
      std::array<seastar::metrics::histogram, LAT_MAX> op_lat;
      std::array<seastar::metrics::histogram, STAGE_MAX> stage_lat;
      uint64_t onode_lookups = 0;      // tree lookups
      uint64_t onode_lookup_nodes = 0; // nodes searched (~depth/lookup)
      uint64_t onode_str_cmp_count = 0;// ns/oid memcmp calls
      uint64_t onode_inserts = 0;
      uint64_t onode_updates = 0;
      uint64_t onode_erases = 0;
      int64_t  onode_extents_delta = 0;
      uint64_t oi_inline = 0;          // OI stored in the onode's inline slot
      uint64_t oi_overflow = 0;        // OI too large, stored in the xattr omap tree
      uint64_t ss_inline = 0;          // SnapSet stored in the onode's inline slot
      uint64_t ss_overflow = 0;        // SnapSet too large, stored in the xattr omap tree

      // xattr ops, like the classic chgattr_lat (setattr/setattrs/rmattr/rmattrs).
      // Counted for each build of the transaction, so conflict replays
      // count again.
      uint64_t xattr_set_ops = 0;      // OP_SETATTR + OP_SETATTRS
      uint64_t xattr_rm_ops = 0;       // OP_RMATTR + OP_RMATTRS
      uint64_t xattr_change_count = 0; // all four ops
      uint64_t xattr_change_usec = 0;  // time to apply them, sum
      // Entries written to the xattr omap tree (not the inline OI/SnapSet)
      uint64_t xattr_tree_set_records = 0;
      uint64_t xattr_tree_set_bytes = 0;   // key + value
      seastar::metrics::histogram xattr_tree_kv_size;
      seastar::metrics::histogram batch_txns;
      seastar::metrics::histogram batch_bytes;

      // same metrics collected two more times for high tail txns.
      std::array<seastar::metrics::histogram, STAGE_MAX> stage_lat_slow;
      std::array<seastar::metrics::histogram, STAGE_MAX> stage_lat_very_slow;
    } stats;

    void add_onode_tree_sample(const Transaction::tree_stats_t& ts) {
      stats.onode_lookups        += ts.lookup_count;
      stats.onode_lookup_nodes   += ts.nodes_visited;
      stats.onode_str_cmp_count  += ts.string_cmp_count;
      stats.onode_inserts        += ts.num_inserts;
      stats.onode_updates        += ts.num_updates;
      stats.onode_erases         += ts.num_erases;
      stats.onode_extents_delta  += ts.extents_num_delta;
    }

    void add_xattr_change_sample(xattr_clock_t::time_point start) {
      ++stats.xattr_change_count;
      stats.xattr_change_usec += std::chrono::duration_cast<
        std::chrono::microseconds>(xattr_clock_t::now() - start).count();
    }

    // Record the entries that _setattrs() writes to the xattr omap tree.
    // Buckets are cumulative, as Prometheus expects: each bucket counts the
    // entries up to its upper_bound, and the +Inf bucket (sample_count)
    // counts all entries. So histogram_quantile() works on this metric.
    void add_xattr_tree_sample(
        const std::map<std::string, ceph::bufferlist>& aset) {
      auto& hist = stats.xattr_tree_kv_size;
      for (const auto& [key, val] : aset) {
        const uint64_t len = key.size() + val.length();
        ++stats.xattr_tree_set_records;
        stats.xattr_tree_set_bytes += len;
        if (hist.buckets.empty()) {
          // register_metrics() did not run (store inactive)
          continue;
        }
        for (auto& b : hist.buckets) {
          if (len <= b.upper_bound) {
            ++b.count;
          }
        }
        ++hist.sample_count;
        hist.sample_sum += len;
      }
    }

    static void add_batch_hist_sample(
        seastar::metrics::histogram& hist, uint64_t value) {
      if (hist.buckets.empty()) {
        return;
      }
      for (auto& b : hist.buckets) {
        if (value <= b.upper_bound) {
          ++b.count;
        }
      }
      ++hist.sample_count;
      hist.sample_sum += value;
    }

    void add_batch_sample(uint64_t num_txns, uint64_t num_bytes) {
      add_batch_hist_sample(stats.batch_txns, num_txns);
      add_batch_hist_sample(stats.batch_bytes, num_bytes);
    }

    seastar::metrics::histogram& get_latency(
      op_type_t op_type) {
      assert(static_cast<std::size_t>(op_type) < stats.op_lat.size());
      return stats.op_lat[static_cast<std::size_t>(op_type)];
    }

    void add_latency_sample(op_type_t op_type,
        seastar::lowres_clock::duration dur) {
      seastar::metrics::histogram& lat = get_latency(op_type);
      auto ms = std::chrono::duration_cast<
        std::chrono::duration<double, std::milli>>(dur).count();
      lat.sample_count++;
      lat.sample_sum += ms;
      bool found = false;
      for (auto& b : lat.buckets) {
        if (ms <= b.upper_bound) {
          ++b.count;
          found = true;
          break;
        }
      }
      if (!found && !lat.buckets.empty()) {
        ++lat.buckets.back().count;
      }
    }

    // Record the latency of one do_transaction stage (milliseconds). Buckets are
    // non-cumulative (bucket = first upper_bound >= value); values above the top
    // bound aren't bucketed but still land in sample_count/sample_sum.
    void add_stage_latency_sample(
        std::array<seastar::metrics::histogram, STAGE_MAX>& arr,
        txn_stage_t stage,
        seastar::lowres_clock::duration dur) {
      auto& hist = arr[static_cast<std::size_t>(stage)];
      if (hist.buckets.empty()) {
        // register_metrics() did not run (store inactive); nothing to record.
        return;
      }
      auto ms = std::chrono::duration_cast<
        std::chrono::duration<double, std::milli>>(dur).count();
      for (auto& b : hist.buckets) {
        if (ms <= b.upper_bound) {
          ++b.count;
          break;
        }
      }
      ++hist.sample_count;
      hist.sample_sum += ms;
    }

    /*
     * omaptree interfaces
     */

    // 以主设备块大小构造元数据提示，从节点保存的根恢复运行时地址信息。
    omap_root_t get_omap_root(omap_type_t type, Onode& onode) const {
      return onode.get_root(type).get(
        onode.get_metadata_hint(primary_device->get_block_size()));
    }

    // 查找一个键，空根或缺键时返回无数据错误。
    omaptree_get_value_ret omaptree_get_value(
      Transaction& t,
      omap_root_t&& root,
      std::string_view key) const;

    // 分页结果携带列举完成标志与本页键值。
    using omaptree_list_bare_ret = OMapManager::omap_list_bare_ret;
    // 异步列举允许上报事务中断或底层错误。
    using omaptree_list_ret = OMapManager::omap_list_ret;
    // B 树按配置列举，日志型映射沿用日志管理器自身的范围和完成语义。
    omaptree_list_ret omaptree_list(
      Transaction& t,
      omap_root_t&& root,
      const std::optional<std::string>& start,
      OMapManager::omap_list_config_t config) const;

    // 遍历结果保留键值回调的继续或停止决定。
    using omaptree_iterate_ret = OMapManager::omap_iterate_ret;
    // 按根类型调用相应管理器，从传入位置驱动回调。
    omaptree_iterate_ret omaptree_iterate(
      Transaction& t,
      omap_root_t&& root,
      ObjectStore::omap_iter_seek_t &start_from,
      omap_iterate_cb_t callback
      );

    // 批量读取指定键，结果中忽略未命中项。
    base_iertr::future<omap_values_t> omaptree_get_values(
      Transaction& t,
      omap_root_t&& root,
      const omap_keys_t& keys) const;

    // 首项为底层返回的完成标志，日志管理器即使已取完键值也返回假。
    using omap_values_paged_t = std::tuple<bool, omap_values_t>;
    // 排除指定起始键并取消默认数量限制后读取映射。
    base_iertr::future<omap_values_paged_t> omaptree_get_values(
      Transaction& t,
      omap_root_t&& root,
      const std::optional<std::string>& start) const;

    // 写入错误集中包含单项键值过大的情况。
    using omaptree_set_keys_iertr = base_iertr::extend<
      crimson::ct_error::value_too_large>;
    // 必要时初始化根，写入后将变化的根同步回节点。
    omaptree_set_keys_iertr::future<> omaptree_set_keys(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode,
      std::map<std::string, ceph::bufferlist>&& aset);

    // 删除一个键并按需更新节点根。
    base_iertr::future<> omaptree_rm_key(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode,
      std::string&& name);

    // 批量移除离散键，空根时直接成功。
    base_iertr::future<> omaptree_rm_keys(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode,
      omap_keys_t&& aset);

    // 按起止键删除连续范围，起点不得大于终点。
    base_iertr::future<> omaptree_rm_keyrange(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode,
      std::string first,
      std::string last);

    // 将指定类型映射的键值从源节点复制到目标节点。
    base_iertr::future<> omaptree_clone(
      Transaction& t,
      omap_type_t type,
      Onode& onode,
      Onode& d_onode);

    // 要求根非空，清除后把置空的根交还调用者。
    base_iertr::future<omap_root_t> omaptree_do_clear(
      Transaction& t,
      omap_root_t&& root);

    // 对象即将删除时无需回写空根。
    base_iertr::future<> omaptree_clear_no_onode(
      Transaction& t,
      omap_root_t&& root);

    // 保留对象时必须把清空结果记录到节点。
    base_iertr::future<> omaptree_clear(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode);

  private:
    // 保存所属存储目录的副本。
    std::string root;
    // 数据处理器使用的单对象逻辑地址预留上限，以字节计。
    const uint32_t max_object_size;
    bool is_test;

    // 借用本槽主设备视图，用于读取块大小和存储标识。
    Device* primary_device = nullptr;
    // 缓存层的本地设备视图，未配置缓存时为空。
    std::vector<Device*> cache_devices;
    // 数据层本地设备视图，挂载校验会读取首台的成员清单。
    std::vector<Device*> data_devices;
    // 本分片的提交、恢复、写门及区间放置入口。
    TransactionManagerRef transaction_manager;
    // 管理集合标识到分裂位数和对象树根的映射。
    collection_manager::FlatCollectionManagerRef collection_manager;
    // 按集合维护对象索引，节点变更归入当前事务。
    OnodeManagerRef onode_manager;

    // 限制进入写入路径的并发量，每次批提交占一个名额。
    common::Throttle throttler;
    // 同一核可管理多个存储分片，此值区分本地槽。
    store_index_t store_index;
    // 构造时按核号和槽号计算，超出实际分区数时置为假。
    bool store_active = true;

    seastar::metrics::metric_group metrics;
    void register_metrics(store_index_t store_index);

    mutable shard_stats_t shard_stats;
    mutable seastar::lowres_clock::time_point last_tp =
      seastar::lowres_clock::time_point::min();
    mutable shard_stats_t last_shard_stats;

    // Error injection support (no locks needed - single reactor per shard)
    std::set<ghobject_t> debug_data_error_objects;
    std::set<ghobject_t> debug_mdata_error_objects;

    bool _debug_data_eio(const ghobject_t& o) const;
    bool _debug_mdata_eio(const ghobject_t& o) const;
    void _debug_obj_on_delete(const ghobject_t& o);
  };

public:
  // 绑定目录和元数据实现，启动阶段再发现实际设备。
  SeaStore(
    const std::string& root,
    MDStoreRef mdstore);
  // 异步卸载和停止工作由显式生命周期接口负责。
  ~SeaStore();

  // 发现并启动设备和各核服务，返回实际存储分片数。
  seastar::future<uint32_t> start() override;
  // 停止设备服务和各核容器，调用方需先完成卸载。
  seastar::future<> stop() override;

  // 挂载设备及分片管理器，保留设备层错误类型。
  Device::access_ertr::future<> _mount();


  // 对外挂载接口将设备错误转换为统一的有状态错误码。
  // FuturizedStore::mount_ertr/mkfs_ertr only supports a stateful_ec
  // to keep the interface intact, convert to stateful_ec.
  crimson::os::FuturizedStore::mount_ertr::future<> mount() override {
    return _mount().handle_error(
      Device::access_ertr::all_same_way([](auto& code) {
        // 保留原始错误码供上层识别失败原因。
        return crimson::stateful_ec{code};
    }));
  }
  // 等待所有核上的有效槽关闭事务管理器和设备。
  seastar::future<> umount() override;

  // 存在完成标记时跳过初始化，否则建立设备布局及各分片索引。
  Device::access_ertr::future<> _mkfs(uuid_d new_osd_fsid);

  // 将格式化过程中的设备错误适配到公共存储接口。
  crimson::os::FuturizedStore::mkfs_ertr::future<> mkfs(uuid_d new_osd_fsid) override {
    return _mkfs(new_osd_fsid).handle_error(
      Device::access_ertr::all_same_way([](auto& code) {
        // 把具体设备错误封装为上层接受的错误类型。
        return crimson::stateful_ec{code};
    }));
  }

  // 汇总各核各槽的容量数据。
  seastar::future<store_statfs_t> stat() const override;
  // 当前按池查询沿用全库统计，不区分池的用量。
  seastar::future<store_statfs_t> pool_statfs(int64_t pool_id) const override;
  // 跨核合并各槽的空间耗尽状态，任一槽满即返回真。
  seastar::future<bool> is_any_shard_storage_full() const override;

  seastar::future<> report_stats() override;

  // 由主核第零槽提供全库标识。
  uuid_d get_fsid() const override {
    ceph_assert(seastar::this_shard_id() == primary_core);
    return shard_stores.local().mshard_stores[0]->get_fsid();
  }

  // 对外公布的对象上限同时受存储配置和守护进程配置约束。
  uint64_t get_max_object_size() const override final {
    return std::min<uint64_t>(
      crimson::common::local_conf()->osd_max_object_size,
      crimson::common::get_conf<uint64_t>("seastore_default_max_object_size"_ckey));
  }

  // 公开映射头使用的保留扩展属性名。
  std::optional<std::string_view> get_omap_header_attr_name() const override {
    // see Shard::_omap_set_header()
    return OMAP_HEADER_XATTR_KEY;
  }

  // 在主核第零槽提交根元数据后写目录副本。
  seastar::future<> write_meta(const std::string& key, const std::string& value) override;

  // 从目录层读取元数据，返回状态码和文本值。
  seastar::future<std::tuple<int, std::string>> read_meta(const std::string& key) override;

  // 列出全库集合以及每个集合所在的核与槽。
  seastar::future<std::vector<coll_core_t>> list_collections() override;

  // 返回配置中的数据介质类别。
  seastar::future<std::string> get_default_device_class() final;

  // 查询首台数据设备的分配后端名称。
  seastar::future<std::string> get_data_backend_type_name() final;

  // 无缓存层时返回空名称，否则取首台缓存设备的后端。
  seastar::future<std::string> get_cache_backend_type_name() final;

  // 向各核分片分派显式清理请求并等待结束。
  seastar::future<> do_gc() override;

  // 根据当前核和请求槽号构造供上层转发操作的后端句柄。
  BackendStore get_backend_store(store_index_t store_index) override {
    // 路由前必须已经启动本地容器。
    assert(!shard_stores.local().mshard_stores.empty());
    // 允许尚未指定槽号的哨兵值，显式槽号则必须在容器范围内。
    if (store_index != NULL_STORE_INDEX) {
      assert(store_index < shard_stores.local().mshard_stores.size());
    }
    auto this_id = seastar::this_shard_id();
    // 当前核有存储分区时保留本核作为请求目标。
    if (this_id < store_shard_nums) {
      return BackendStore(*this, this_id, store_index);
    } else {
      // 核数多于分区数时把多余核按取模结果映射到有效核。
      auto shard_id = this_id % store_shard_nums;
      return BackendStore(*this, shard_id, store_index);
    }
  }

  // 仅在目标核上取得实际分片，省略槽号时使用第零槽。
  FuturizedStore::Shard& get_sharded_store(store_index_t store_index = 0) override
  {
    // 先校验下标再解引用本核持有的分片。
    assert(store_index < shard_stores.local().mshard_stores.size());
    auto &shard_store = *(shard_stores.local().mshard_stores[store_index]);
    // 容器尾部可能有空槽，不能向未激活的实例发送请求。
    assert(shard_store.get_status() == true);
    return shard_store;
  }

  // 用集合身份和分裂位数生成临时及普通对象的排序范围。
  static col_obj_ranges_t
  get_objs_range(CollectionRef ch, unsigned bits);

// for test
public:
  mount_ertr::future<> test_mount();
  mkfs_ertr::future<> test_mkfs(uuid_d new_osd_fsid);

  seastar::future<> test_start(
    Device* dev,
    std::vector<DeviceRef> &&cache_devices,
    std::vector<DeviceRef> &&data_devices);

  Device* get_primary_device() {
    return primary_device;
  }
  std::vector<DeviceRef> take_cache_devices() {
    return std::move(cache_devices);
  }
  std::vector<DeviceRef> take_data_devices() {
    return std::move(data_devices);
  }

private:
  // 写入缺失的存储标识，已有标识不符时拒绝继续。
  seastar::future<> write_fsid(uuid_d new_osd_fsid);

  // 在分片初始化后核对目录身份并按需写入格式化标记。
  seastar::future<> prepare_meta(uuid_d new_osd_fsid);

  // 未格式化时取核数，否则从设备恢复已存分片数。
  seastar::future<> get_shard_nums(Device&);
  // 根据分片数和核数计算每核槽位并启动容器。
  seastar::future<> shard_stores_start(bool is_test);
  // 等待跨核分片容器停止。
  seastar::future<> shard_stores_stop();

  // 枚举根目录的数据设备，缺失时创建默认设备。
  seastar::future<> start_data_devices();
  // 以缓存设备数为默认数据设备编号起点。
  seastar::future<> create_data_device(device_type_t dtype, backend_type_t btype);
  // 先枚举缓存子目录，为数据层确定编号偏移。
  seastar::future<> start_cache_devices();
  // 创建编号零的默认缓存设备并设为主设备。
  seastar::future<> create_cache_device(
    std::string &cache_dev_path,
    device_type_t dtype,
    backend_type_t btype);

private:
  // 每个核持有一个容器，以统一槽数承载不等量的有效分区。
  class MultiShardStores {
  public:
    // 下标为核内槽号，每个实例由容器独占。
    std::vector<std::unique_ptr<SeaStore::Shard>> mshard_stores;

  public:
    // 在目标核根据共享设备列表构造各槽的本地视图。
    MultiShardStores(size_t count,
                     const std::string& root,
                     Device* device,
                     std::vector<Device*> &cache_devs,
                     std::vector<Device*> &data_devs,
                     bool is_test,
                     uint32_t store_shard_nums)
    : mshard_stores() {
      // 一次预留全部槽位，包含可能不激活的末尾槽。
      mshard_stores.reserve(count); // Reserve space for the shards
      // 逐槽传递本地索引，由分片构造函数判断是否激活。
      for (size_t store_index = 0; store_index < count; ++store_index) {
        mshard_stores.emplace_back(std::make_unique<SeaStore::Shard>(
          root, device, cache_devs, data_devs, is_test,
          store_shard_nums, store_index));
      }
    }
    // 停止容器时释放本核所有分片实例。
    ~MultiShardStores() {
      mshard_stores.clear();
    }
  };
  // 设备发现路径与文件元数据共用的根目录。
  std::string root;
  // 独占目录元数据接口，早于分片挂载即可读取。
  MDStoreRef mdstore;
  // 借用编号零的设备，实际所有权由下方设备列表持有。
  Device* primary_device = nullptr; // the lowest-id device in
                                    // cache_devices or data_devices
                                    // if cache_devices is empty.
  // 持有可选缓存层设备，优先发现以确定主设备。
  std::vector<DeviceRef> cache_devices;
  // 持有数据设备，至少要有一台才能校验设备清单。
  std::vector<DeviceRef> data_devices;
  // 按核管理本地槽容器，负责跨核启动、调用与停止。
  seastar::sharded<SeaStore::MultiShardStores> shard_stores;
  // 存储分区总数可与当前运行核数不同，用于路由和过滤空槽。
  uint32_t store_shard_nums = 0;

  mutable seastar::lowres_clock::time_point last_tp =
    seastar::lowres_clock::time_point::min();
  mutable std::vector<device_stats_t> shard_device_stats;
  mutable std::vector<shard_stats_t> shard_io_stats;
  mutable std::vector<cache_stats_t> shard_cache_stats;
};

// 由公共存储工厂调用，参数为设备发现和元数据共用的目录。
std::unique_ptr<SeaStore> make_seastore(
  const std::string &device);

std::unique_ptr<SeaStore> make_test_seastore(
  SeaStore::MDStoreRef mdstore);
}
