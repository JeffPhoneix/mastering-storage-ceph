// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <unordered_map>
#include <map>
#include <typeinfo>
#include <vector>

#include <optional>
#include <seastar/core/future.hh>
#include <seastar/core/future-util.hh>

#include "osd/osd_types.h"
#include "include/uuid.h"

#include "crimson/os/cyanstore/cyan_object.h"
#include "crimson/os/cyanstore/cyan_collection.h"
#include "crimson/os/futurized_store.h"

namespace ceph::os {
class Transaction;
}

namespace crimson::os {
// 由后端工厂在类型为 cyanstore 时构造，事务修改分片内存，卸载时保存集合。
class CyanStore final : public FuturizedStore {
public:
  // 一个实例管理当前核上的一组集合，数据操作要求该实例处于活动状态。
  class Shard : public FuturizedStore::Shard {
  public:
    // 结合当前核号、核内下标和总分片数判断该实例是否承载数据。
    Shard(std::string path,
      uint32_t store_shard_nums,
      store_index_t store_index);
    // 销毁只释放内存成员，保存文件需要先调用卸载接口。
    ~Shard() = default;

    // 只填充对象逻辑大小，缺失对象返回不存在错误。
    stat_ertr::future<struct stat> stat(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    // 集合标志无效或查不到对象时都返回假。
    base_errorator::future<bool> exists(
      CollectionRef ch,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    // 按字节读取，偏移和长度同为零时取整个对象。
    read_errorator::future<ceph::bufferlist> read(
      CollectionRef c,
      const ghobject_t& oid,
      uint64_t offset,
      size_t len,
      uint32_t op_flags = 0) override final;

    // 按区间顺序拼接读取结果，调用方需保持区间集合存活到完成。
    read_errorator::future<ceph::bufferlist> readv(
      CollectionRef c,
      const ghobject_t& oid,
      interval_set<uint64_t>& m,
      uint32_t op_flags = 0) override final;

    // 区分对象不存在和对象存在但指定属性缺失。
    get_attr_errorator::future<ceph::bufferlist> get_attr(
      CollectionRef c,
      const ghobject_t& oid,
      std::string_view name,
      uint32_t op_flags = 0) const override final;

    // 返回对象的全部扩展属性，空属性集也可成功。
    get_attrs_ertr::future<attrs_t> get_attrs(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    // 只返回指定键中实际存在的键值对。
    read_errorator::future<omap_values_t> omap_get_values(
      CollectionRef c,
      const ghobject_t& oid,
      const omap_keys_t& keys,
      uint32_t op_flags = 0) override final;

    // 从包含或排除起始键的位置遍历，回调可要求提前停止。
    read_errorator::future<ObjectStore::omap_iter_ret_t> omap_iterate(
      CollectionRef c,
      const ghobject_t &oid,
      ObjectStore::omap_iter_seek_t start_from,
      omap_iterate_cb_t callback,
      uint32_t op_flags = 0,
      omap_iterate_conf_t on_conflict = nullptr
    ) override final;

    // 单独读取映射头，未设置时可返回空缓冲链。
    get_attr_errorator::future<ceph::bufferlist> omap_get_header(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    // 返回左闭右开范围内至多指定数量的对象标识和续查位置。
    seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>>
    list_objects(
      CollectionRef c,
      const ghobject_t& start,
      const ghobject_t& end,
      uint64_t limit,
      uint32_t op_flags = 0) const override final;

    // 先为创建事务预留句柄，正式登记要等创建操作执行。
    seastar::future<CollectionRef> create_new_collection(const coll_t& cid) override final;

    // 仅打开正式集合，找不到时返回空引用。
    seastar::future<CollectionRef> open_collection(const coll_t& cid) override final;

    // 将池选项保存在给定集合实例上。
    seastar::future<> set_collection_opts(
      CollectionRef c,
      const pool_opts_t& opts) override final;

    // 顺序应用事务中的操作，完成回调由外层接口持有。
    seastar::future<> do_transaction_no_callbacks(
      CollectionRef ch,
      ceph::os::Transaction&& txn) override final;

    // 返回覆盖整个逻辑对象的一段映射，忽略请求的子范围。
    read_errorator::future<std::map<uint64_t, uint64_t>>
    fiemap(
      CollectionRef c,
      const ghobject_t& oid,
      uint64_t off,
      uint64_t len,
      uint32_t op_flags) override final;

    // 向上层报告属性名的字节长度上限。
    unsigned get_max_attr_name_length() const override final;

  public:
    // only exposed to CyanStore
    // 按分片清单逐个恢复集合并累计逻辑用量。
    mount_ertr::future<> mount();

    // 等各集合文件写完后再写出分片清单。
    seastar::future<> umount();

    // 为活动实例写入空集合清单。
    seastar::future<> mkfs();

    // 此处仅声明携带新标识的初始化接口，实际创建集合由事务分派。
    mkfs_ertr::future<> mkcoll(uuid_d new_osd_fsid);

    // 枚举结果把集合标识与所在核号、核内下标配对。
    using coll_core_t = FuturizedStore::coll_core_t;
    // 只枚举已登记的集合，供全局汇总。
    seastar::future<std::vector<coll_core_t>> list_collections();

    // 非活动槽位不参与容量汇总。
    uint64_t get_used_bytes() const {
      if (!store_active) {
        return 0;
      }
      return used_bytes;
    }

    // 返回核内下标，需与核号组合才能定位存储分片。
    unsigned int get_store_index() const {
      return store_index;
    }
    // 供本地取分片时检查该槽位是否可用。
    bool get_status() const {
      return store_active;
    }

  private:
    // 从两张索引移除对象并扣除其逻辑字节。
    int _remove(const coll_t& cid, const ghobject_t& oid);
    // 确保对象存在，已有内容保持不变。
    int _touch(const coll_t& cid, const ghobject_t& oid);
    // 在已登记集合中按字节偏移写入，允许首次创建对象。
    int _write(const coll_t& cid, const ghobject_t& oid,
	       uint64_t offset, size_t len, const ceph::bufferlist& bl,
	       uint32_t fadvise_flags);
    // 用等长零数据走普通写入路径。
    int _zero(const coll_t& cid, const ghobject_t& oid,
	      uint64_t offset, size_t len);
    // 同时清空已有对象的映射头和键值。
    int _omap_clear(
      const coll_t& cid,
      const ghobject_t& oid);
    // 按键覆盖或新增值，保留本批以外的条目。
    int _omap_set_values(
      const coll_t& cid,
      const ghobject_t& oid,
      std::map<std::string, ceph::bufferlist> &&aset);
    // 只替换映射头，不修改键值内容。
    int _omap_set_header(
      const coll_t& cid,
      const ghobject_t& oid,
      const ceph::bufferlist &header);
    // 按键集合删除，未命中的键可直接跳过。
    int _omap_rmkeys(
      const coll_t& cid,
      const ghobject_t& oid,
      const omap_keys_t& aset);
    // 删除从首键开始且严格小于末键的条目。
    int _omap_rmkeyrange(
      const coll_t& cid,
      const ghobject_t& oid,
      const std::string &first,
      const std::string &last);
    // 调整已有对象的逻辑字节数并更新分片用量。
    int _truncate(const coll_t& cid, const ghobject_t& oid, uint64_t size);
    // 在同一集合内复制源对象的数据和元数据到目标标识。
    int _clone(const coll_t& cid, const ghobject_t& oid,
	       const ghobject_t& noid);
    // 合并已有对象的属性，输入值可转移给属性表。
    int _setattrs(const coll_t& cid, const ghobject_t& oid,
		  std::map<std::string,bufferlist>&& aset);
    // 删除单个属性，缺少该名称时返回无数据错误。
    int _rm_attr(const coll_t& cid, const ghobject_t& oid,
		 std::string_view name);
    // 清空扩展属性，保留对象数据和有序键值。
    int _rm_attrs(const coll_t& cid, const ghobject_t& oid);
    // 将预留句柄登记到正式表并设置划分位数。
    int _create_collection(const coll_t& cid, int bits);
    // 把源集合的对象引用并入目标，再撤销源集合登记。
    int _merge_collection(const coll_t& cid, const coll_t& dest_cid, int bits);
    // 仅移除集合登记，不逐个执行对象删除。
    int _remove_collection(const coll_t& cid);
    // 事务按操作中的集合标识查正式表，找不到返回空引用。
    boost::intrusive_ptr<Collection> _get_collection(const coll_t& cid);

  private:
    // 以字节记录挂载与对象变更累计的逻辑用量。
    uint64_t used_bytes = 0;
    // 各分片共用的数据目录，文件名后缀区分分片。
    const std::string path;
    // 正式表供事务查找、集合枚举和卸载保存。
    std::unordered_map<coll_t, boost::intrusive_ptr<Collection>> coll_map;
    // 暂存已返回给调用方但尚未经创建事务发布的句柄。
    std::map<coll_t, boost::intrusive_ptr<Collection>> new_coll_map;
    // 当前核内的实例序号，从零开始。
    store_index_t store_index;
    // 全局编号超出已有分片数的槽位在构造时停用。
    bool store_active = true;
  };

  // 保存数据目录，推迟到启动阶段探测分片数量。
  CyanStore(const std::string& path);
  // 由调用方在析构前安排卸载和分片服务停止。
  ~CyanStore() override;

  // 在主核启动各核服务并返回存储分片总数。
  seastar::future<uint32_t> start() override;

  // 停止各核服务，调用本身不写集合文件。
  seastar::future<> stop() override;

  // 在各核恢复活动分片，等待所有核完成。
  mount_ertr::future<> mount() override;

  // 汇合各核的集合和清单写出任务。
  seastar::future<> umount() override;

  // 建立或核验实例标识后写后端类型和初始清单。
  mkfs_ertr::future<> mkfs(uuid_d new_osd_fsid) override;

  // 按配置容量及所有分片的逻辑用量计算可用字节。
  seastar::future<store_statfs_t> stat() const override;

  // 当前实现忽略池编号，返回全局容量。
  seastar::future<store_statfs_t> pool_statfs(int64_t pool_id) const override;

  // 主核读取内存中缓存的实例标识。
  uuid_d get_fsid() const override;

  // 将指定元数据作为带换行的文本写入数据目录。
  seastar::future<> write_meta(const std::string& key,
		  const std::string& value) override;

  // 返回访问后端所需的核号和实例下标，调用者可据此跨核提交。
  BackendStore get_backend_store(store_index_t store_index) override {
    // 路由前要求本核服务已建立至少一个槽位。
    assert(!shard_stores.local().mshard_stores.empty());
    // 空下标哨兵可透传，显式下标必须在本核向量内。
    if (store_index != NULL_STORE_INDEX) {
      assert(store_index < shard_stores.local().mshard_stores.size());
    }
    auto this_id = seastar::this_shard_id();
    // 当前核号落在存储分片数以内时沿用本核。
    if (this_id < store_shard_nums) {
      return BackendStore(*this, this_id, store_index);
    } else {
      // 核数多于存储分片时，将多出的核映射回已有编号。
      auto shard_id = this_id % store_shard_nums;
      return BackendStore(*this, shard_id, store_index);
    }
  }

  // 直接取得当前核的活动实例，默认使用第一个槽位。
  FuturizedStore::Shard& get_sharded_store(store_index_t store_index = 0) override
  {
    // 先检查下标再解引用，向量末尾还可能有停用槽位。
    assert(store_index < shard_stores.local().mshard_stores.size());
    auto &shard_store = *(shard_stores.local().mshard_stores[store_index]);
    // 即使槽位存在也不能用它访问超出分片总数的数据。
    assert(shard_store.get_status() == true);
    return shard_store;
  }

  // 同时返回原始读取结果和去掉尾部空白的文本。
  seastar::future<std::tuple<int, std::string>>
  read_meta(const std::string& key) override;

  // 汇总所有核的集合及路由信息。
  seastar::future<std::vector<coll_core_t>> list_collections() override;

  // 空字符串表示此后端没有指定默认设备类别。
  seastar::future<std::string> get_default_device_class() override;

  // 以清单名前缀计数，未找到时按当前核数初始化。
  seastar::future<> get_shard_nums();


private:
// 每个运行核各有一个容器，可承载多个存储分片。
class MultiShardStores {
  public:
    // 每个槽位独占一个分片实例，按核内下标访问。
    std::vector<std::unique_ptr<CyanStore::Shard>> mshard_stores;

  public:
    // 各核按相同数量构造槽位，末组多余实例自行停用。
    MultiShardStores(size_t count,
                     const std::string path,
                     uint32_t store_shard_nums)
    : mshard_stores() {
      mshard_stores.reserve(count); // Reserve space for the shards
      // 逐个传入核内下标，供实例计算全局编号。
      for (size_t store_index = 0; store_index < count; ++store_index) {
        mshard_stores.emplace_back(std::make_unique<CyanStore::Shard>(
          path, store_shard_nums, store_index));
      }
    }
    // 容器销毁时释放本核所有分片及其索引引用。
    ~MultiShardStores() {
      mshard_stores.clear();
    }
  };
  // 通过分核服务在实例所属核执行挂载、卸载和统计。
  seastar::sharded<CyanStore::MultiShardStores> shard_stores;
  // 存储分片总数在启动时确定，可能与当前运行核数不同。
  uint32_t store_shard_nums = 0;
  // 工厂传入的数据根目录，同时存放元数据和各分片文件。
  const std::string path;
  // 缓存初始化时生成或从文件解析出的实例标识。
  uuid_d osd_fsid;
};
}
