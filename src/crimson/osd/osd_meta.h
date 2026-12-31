// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <map>
#include <string>
#include <vector>
#include <seastar/core/future.hh>
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osd/purged_snaps.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"

namespace ceph::os {
  class Transaction;
}

namespace crimson::os {
  class FuturizedCollection;
  class FuturizedStore;
}

// 沿用存储分片的读取错误集合，让上层按对象类型决定缺失时的动作。
using read_errorator = crimson::os::FuturizedStore::Shard::read_errorator;

/// metadata shared across PGs, or put in another way,
/// metadata not specific to certain PGs.
// 把跨 PG 的持久状态集中到元数据集合，写操作由外层统一提交。
class OSDMeta {
  // 集合句柄按侵入式引用计数共享。
  template<typename T> using Ref = boost::intrusive_ptr<T>;

  // 标明访问元数据所用的后端，供跨核存储调用选择执行位置。
  crimson::os::BackendStore store;
  // 持有元数据集合，供读操作和事务定位对象。
  Ref<crimson::os::FuturizedCollection> coll;

public:
  // 绑定已经打开或准备创建的集合与其后端。
  OSDMeta(Ref<crimson::os::FuturizedCollection> coll,
          crimson::os::BackendStore store)
    : store{store}, coll{coll}
  {}

  // 返回持有引用的句柄，调用方用它提交本集合的事务。
  auto collection() {
    return coll;
  }
  // 只追加建集合指令，首次写超级块时一起提交。
  void create(ceph::os::Transaction& t);

  // 将指定版本的完整编码加入事务。
  void store_map(ceph::os::Transaction& t,
                 epoch_t e, const bufferlist& m);
  // 增量与完整地图使用不同对象名，可以同时保存。
  void store_inc_map(ceph::os::Transaction& t,
                 epoch_t e, const bufferlist& m);
  // 裁剪历史时只移除该版本的完整对象。
  void remove_map(ceph::os::Transaction& t, epoch_t e);
  // 增量对象需要独立加入删除事务。
  void remove_inc_map(ceph::os::Transaction& t, epoch_t e);

  // 完整地图是回退读取的依据，缺失会触发断言。
  seastar::future<bufferlist> load_map(epoch_t e);
  // 保留增量读取错误，供组装地图消息时回退到完整版本。
  read_errorator::future<ceph::bufferlist> load_inc_map(epoch_t e);

  // 将超级块快照编码到调用者的事务，便于与地图同步更新。
  void store_superblock(ceph::os::Transaction& t,
                        const OSDSuperblock& sb);

  // 保留底层错误类型，使初始化能辨认对象尚不存在。
  using load_superblock_ertr = crimson::os::FuturizedStore::Shard::read_errorator;
  // 成功时交付已解码的超级块。
  using load_superblock_ret = load_superblock_ertr::future<OSDSuperblock>;
  // 启动与首次建库共用读取接口，各自决定如何处理缺失。
  load_superblock_ret load_superblock();

  // 按名称保存纠删码参数，复制池使用空表。
  using ec_profile_t = std::map<std::string, std::string>;
  // 池已从地图消失时，按池号读取最后的定义、名称和纠删码参数。
  seastar::future<std::tuple<pg_pool_t,
			     std::string,
			     ec_profile_t>> load_final_pool_info(int64_t pool);
  // 对比前一版与本批各版，把消失的池定义加入地图事务。
  void store_final_pool_info(
    ceph::os::Transaction&,
    LocalOSDMapRef lastmap,
    std::map<epoch_t, LocalOSDMapRef>&);

  // --- the purged_snaps object (see osd/purged_snaps.h)

  /// the object holding the purged snaps of all pools. Same as Classic's.
  // 所有池共用一个对象，池号编码在行键中。
  static ghobject_t purged_snaps_oid();

  /// apply 'upd' to the rows. The object is created, if missing.
  // 把合并区间产生的删键和写键放入同一事务。
  void update_purged_snaps(
    ceph::os::Transaction& t,
    const ceph::osd::purged_snaps::row_update_t& upd);

  /// all the purged_snaps rows, in key order. None if there is no object.
  // 全量扫描有效区间供清理核查使用。
  seastar::future<std::vector<ceph::osd::purged_snaps::interval_t>>
  load_purged_snaps();

  /**
   * the rows of iv.pool that overlap or touch 'iv'
   *
   * Relies on the rows of the pool being disjoint and non-adjacent (as
   * written by Crimson), i.e. on their key order (by 'end') being their
   * 'begin' order as well.
   */
  // 仅取同池重叠或相邻的旧行，供增量合并使用。
  seastar::future<std::vector<ceph::osd::purged_snaps::interval_t>>
  load_purged_snaps_touching(const ceph::osd::purged_snaps::interval_t& iv);

private:
  /// the rows starting at the key 'from', as long as their keys
  /// have 'prefix' and they are not 'is_past'
  // 从包含起点的下界扫描，前缀或区间谓词决定终点。
  seastar::future<std::vector<ceph::osd::purged_snaps::interval_t>>
  load_purged_rows(
    std::string from,
    std::string prefix,
    std::function<bool(const ceph::osd::purged_snaps::interval_t&)> is_past);

  // 完整地图按版本寻址。
  static ghobject_t osdmap_oid(epoch_t epoch);
  // 增量使用独立前缀隔离同版本完整地图。
  static ghobject_t inc_osdmap_oid(epoch_t epoch);
  // 按池号定位删除前留下的定义。
  static ghobject_t final_pool_info_oid(int64_t pool);
  // 固定对象名允许启动时在未知地图版本的情况下读取超级块。
  static ghobject_t superblock_oid();
};
