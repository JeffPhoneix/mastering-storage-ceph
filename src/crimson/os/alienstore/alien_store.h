// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/shared_mutex.hh>

#include "common/ceph_context.h"
#include "os/ObjectStore.h"
#include "osd/osd_types.h"

#include "crimson/common/gated.h"
#include "crimson/os/alienstore/thread_pool.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"

namespace ceph::os {
class Transaction;
}

namespace crimson::os {
// 集合枚举沿用统一接口的集合、核心号和存储索引组合。
using coll_core_t = FuturizedStore::coll_core_t;
// 传统 ObjectStore 共用一个适配器，既提供全局管理接口也接收各分片的对象请求。
class AlienStore final : public FuturizedStore,
                         public FuturizedStore::Shard {
public:
  // 保存后端类型、数据目录和配置快照，等 start 再创建后端。
  AlienStore(const std::string& type,
             const std::string& path,
             const ConfigValues& values);
  // 上层须先卸载并停池，析构时才可等待工作线程退出。
  ~AlienStore() override;

  // 建立传统上下文和线程池，返回可提交请求的反应器分片数。
  seastar::future<uint32_t> start() override;
  // 在工作线程销毁后端和上下文，随后停止任务提交。
  seastar::future<> stop() override;
  // 在线程池挂载已有存储，失败时保留后端错误码。
  mount_ertr::future<> mount() override;
  // 排空受门保护的操作，在工作线程释放集合句柄并卸载。
  seastar::future<> umount() override;

  // 按集合句柄和对象标识查存在性，底层接口不接收操作标志。
  base_errorator::future<bool> exists(
    CollectionRef c,
    const ghobject_t& oid,
    uint32_t op_flags = 0) override;
  // 先设置指定的 OSD 标识，再由传统后端初始化存储。
  mkfs_ertr::future<> mkfs(uuid_d new_osd_fsid) override;
  // 按字节偏移和长度读取对象，返回实际读出的缓冲链。
  read_errorator::future<ceph::bufferlist> read(CollectionRef c,
                                   const ghobject_t& oid,
                                   uint64_t offset,
                                   size_t len,
                                   uint32_t op_flags = 0) override;
  // 按区间集合读取对象，调用者须让区间集合活到异步调用完成。
  read_errorator::future<ceph::bufferlist> readv(CollectionRef c,
						 const ghobject_t& oid,
						 interval_set<uint64_t>& m,
						 uint32_t op_flags = 0) override;

  // 按名读取扩展属性，区分对象不存在和属性不存在。
  get_attr_errorator::future<ceph::bufferlist> get_attr(
    CollectionRef c,
    const ghobject_t& oid,
    std::string_view name,
    uint32_t op_flags = 0) const override;
  // 一次取回对象的全部扩展属性，以属性名索引。
  get_attrs_ertr::future<attrs_t> get_attrs(
    CollectionRef c,
    const ghobject_t& oid,
    uint32_t op_flags = 0) override;

  // 只取指定键集合在对象映射中命中的值。
  read_errorator::future<omap_values_t> omap_get_values(
    CollectionRef c,
    const ghobject_t& oid,
    const omap_keys_t& keys,
    uint32_t op_flags = 0) override;

  // 枚举左闭右开的对象范围，同时返回本批对象和下一次起点。
  seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>> list_objects(
    CollectionRef c,
    const ghobject_t& start,
    const ghobject_t& end,
    uint64_t limit,
    uint32_t op_flags = 0) const override;

  // 工作线程从指定键边界开始回调，返回提前停止或继续标志。
  read_errorator::future<ObjectStore::omap_iter_ret_t> omap_iterate(
    CollectionRef c,
    const ghobject_t &oid,
    ObjectStore::omap_iter_seek_t start_from,
    omap_iterate_cb_t callback,
    uint32_t op_flags = 0,
    omap_iterate_conf_t on_conflict = nullptr) override;

  // 取得待建集合的句柄，仍要用它提交包含创建操作的事务。
  seastar::future<CollectionRef> create_new_collection(const coll_t& cid) override;
  // 打开已有集合，后端未给出句柄时返回空引用。
  seastar::future<CollectionRef> open_collection(const coll_t& cid) override;
  // 枚举集合但不指定专属反应器或存储索引。
  seastar::future<std::vector<coll_core_t>> list_collections() override;
  // 将池选项应用到指定集合对应的底层句柄。
  seastar::future<> set_collection_opts(CollectionRef c,
                                        const pool_opts_t& opts) override;

  // 上层已取走原回调，本层另注册提交通知来完成返回的 future。
  seastar::future<> do_transaction_no_callbacks(
    CollectionRef c,
    ceph::os::Transaction&& txn) override;

  // error injection
  seastar::future<> inject_data_error(const ghobject_t& o) override;
  seastar::future<> inject_mdata_error(const ghobject_t& o) override;

  // 写入存储级元数据，调用方只接收完成通知。
  seastar::future<> write_meta(const std::string& key,
                  const std::string& value) override;
  // 读取元数据时一并返回后端状态码，失败时字符串为空。
  seastar::future<std::tuple<int, std::string>> read_meta(
    const std::string& key) override;
  // 同步取得底层存储使用的文件系统标识。
  uuid_d get_fsid() const override;
  // 查询整个后端的空间统计，不收集告警列表。
  seastar::future<store_statfs_t> stat() const override;
  // 按池编号查询空间统计，不单独返回对象映射统计能力。
  seastar::future<store_statfs_t> pool_statfs(int64_t pool_id) const override;
  // 向上层报告固定的扩展属性名长度上限。
  unsigned get_max_attr_name_length() const override;
  // 挂载后直接读取最小分配单元的字节数。
  uint64_t get_min_alloc_size() const override;
  // 查询单个对象的状态，与无参的全局容量统计分开。
  stat_ertr::future<struct stat> stat(
    CollectionRef,
    const ghobject_t&,
    uint32_t op_flags = 0) override;
  // 从底层存储取得默认设备类别。
  seastar::future<std::string> get_default_device_class() final;
  // 单独读取对象映射头，不必遍历键值。
  get_attr_errorator::future<ceph::bufferlist> omap_get_header(
    CollectionRef,
    const ghobject_t&,
    uint32_t) override;
  // 返回对象数据区间的字节偏移到长度映射，供稀疏读取使用。
  read_errorator::future<std::map<uint64_t, uint64_t>> fiemap(
    CollectionRef,
    const ghobject_t&,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags) override;

  // 保留调用者的存储索引，GLOBAL_STORE 允许当前反应器直接发起请求。
  BackendStore get_backend_store(store_index_t store_index) override {
    return BackendStore(*this, GLOBAL_STORE, store_index);
  }

  // 所有索引共用同一个适配器，实际工作队列在提交时另选。
  FuturizedStore::Shard& get_sharded_store(store_index_t store_index = 0) override {
    return *this;
  }

private:

  // 同时管理请求的在途计数和跨异步阶段借用的对象。
  template <class... Args>
  auto do_with_op_gate(Args&&... args) const {
    // 在发起分片进入操作门，使卸载能等到整个返回链结束。
    return op_gates.simple_dispatch("AlienStore::do_with_op_gate",
      // perfect forwarding in lambda's closure isn't available in C++17
      // using tuple as workaround; see: https://stackoverflow.com/a/49902823
      // 将参数和末尾的回调一起移入闭包，避免调度后引用外层参数包。
      [args = std::make_tuple(std::forward<Args>(args)...)] () mutable {
      return std::apply([] (auto&&... args) {
        // 展开后由 do_with 持有前面的对象，直到末尾回调返回的 future 完成。
        return seastar::do_with(std::forward<decltype(args)>(args)...);
      }, std::move(args));
    });
  }

  // 供各分片把阻塞操作移到普通线程，启动前可能为空。
  mutable std::unique_ptr<crimson::os::ThreadPool> tp;
  // 传给传统存储工厂的类型名，实际支持范围取决于编译选项。
  const std::string type;
  // 后端打开或初始化存储时使用的数据目录。
  const std::string path;
  // 启动时复制到传统 CephContext 的配置快照。
  const ConfigValues values;
  // 字节计数初值为零，本实现的容量查询直接读取后端统计。
  uint64_t used_bytes = 0;
  // 各反应器共享的传统后端，停止时先于上下文销毁。
  std::unique_ptr<ObjectStore> store;
  // 拥有后端所需的配置和日志设施，全局指针只借用它。
  std::unique_ptr<CephContext> cct;
  // 各反应器独立登记操作，卸载时跨分片统一关闭。
  mutable crimson::common::gate_per_shard op_gates;

  /**
   * coll_map
   *
   * Contains a reference to every CollectionRef returned to the upper layer.
   * It's important that ObjectStore::CollectionHandle instances (in particular,
   * those from BlueStore) not be released from seastar reactor threads.
   * Keeping a reference here and breaking the
   * CollectionRef->ObjectStore::CollectionHandle links in AlienStore::stop()
   * ensures that all CollectionHandle's are released in the alien thread pool.
   *
   * Long term, we probably want to drop this map.  To do that two things need
   * to happen:
   * 1. ~AlienCollection() needs to submit the ObjectStore::CollectionHandle
   *    instance to the alien thread pool to be released.
   * 2. OSD shutdown needs to *guarantee* that all outstanding CollectionRefs
   *    are released before unmounting and stopping the store.
   *
   * coll_map is accessed exclusively from alien threadpool threads under the
   * coll_map_lock.
   */
  // 这把锁保护缓存查找、替换与清空，实际断开句柄的位置在 umount 中。
  std::mutex coll_map_lock;
  // 按集合标识保留强引用，避免上层最后一个引用在反应器上释放底层句柄。
  std::unordered_map<coll_t, CollectionRef> coll_map;
  // 工作线程传入非空句柄，命中缓存时复用包装对象及其提交锁。
  CollectionRef get_alien_coll_ref(ObjectStore::CollectionHandle c);
};
}
