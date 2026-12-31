// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd_meta.h"

#include <fmt/format.h>
#include <fmt/ostream.h>

#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"
#include "os/Transaction.h"
#include "osd/OSDMap.h"

SET_SUBSYS(osd);

using std::string;
namespace purged_snaps = ceph::osd::purged_snaps;

// 首次初始化把建集合和写超级块安排在同一事务内。
void OSDMeta::create(ceph::os::Transaction& t)
{
  // 元数据集合无需按 PG 哈希位拆分。
  t.create_collection(coll->get_cid(), 0);
}

// 保存上层提供的完整地图编码，版本取自对象名。
void OSDMeta::store_map(ceph::os::Transaction& t,
                        epoch_t e, const bufferlist& m)
{
  // 从字节偏移零写入整个缓冲区，提交时机由调用者决定。
  t.write(coll->get_cid(), osdmap_oid(e), 0, m.length(), m);
}

// 保存相对前一版的增量，供后续按版本分发。
void OSDMeta::store_inc_map(ceph::os::Transaction& t,
                        epoch_t e, const bufferlist& m)
{
  // 使用增量专属对象，避免覆盖同版完整编码。
  t.write(coll->get_cid(), inc_osdmap_oid(e), 0, m.length(), m);
}

// 将过期完整地图的删除排入裁剪事务。
void OSDMeta::remove_map(ceph::os::Transaction& t, epoch_t e)
{
  t.remove(coll->get_cid(), osdmap_oid(e));
}

// 单独裁剪增量，保留完整版本与否由上层决定。
void OSDMeta::remove_inc_map(ceph::os::Transaction& t, epoch_t e)
{
  t.remove(coll->get_cid(), inc_osdmap_oid(e));
}

// 读取已知应存在的完整版本，供缓存缺失时装载。
seastar::future<bufferlist> OSDMeta::load_map(epoch_t e)
{
  // 交给集合对应的后端，从偏移零按零长度约定读至末尾。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
                    store, coll,
                    osdmap_oid(e), 0, 0,
                    CEPH_OSD_OP_FLAG_FADVISE_WILLNEED).handle_error(
    // 完整版本缺失违反此读取路径的前提。
    read_errorator::assert_all("{} read gave enoent on {}",
                                   __func__, osdmap_oid(e)));
}

// 增量可能未保存，读取失败交给调用者选择完整地图。
read_errorator::future<ceph::bufferlist> OSDMeta::load_inc_map(epoch_t e)
{
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
                    store, coll,
                    inc_osdmap_oid(e), 0, 0,
                    // 提示后端这些数据即将使用，读取结果仍是原始编码。
                    CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
}

// 在构造事务时固定超级块内容，后续内存修改不会改变这份编码。
void OSDMeta::store_superblock(ceph::os::Transaction& t,
                               const OSDSuperblock& superblock)
{
  bufferlist bl;
  encode(superblock, bl);
  // 按编码字节数从固定对象起始位置写入。
  t.write(coll->get_cid(), superblock_oid(), 0, bl.length(), bl);
}

// 异步读完整对象，保留缺失错误供首次初始化判断。
OSDMeta::load_superblock_ret OSDMeta::load_superblock()
{
  LOG_PREFIX(OSDMeta::load_superblock);
  DEBUG("");
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
    store,
    coll, superblock_oid(), 0, 0, 0
  // 只有读取成功才进入解码回调。
  ).safe_then([FNAME] (bufferlist&& bl) {
    DEBUG("successfully read superblock");
    auto p = bl.cbegin();
    OSDSuperblock superblock;
    DEBUG("decoding superblock bufferlist");
    // 从缓冲区开头还原磁盘记录的身份和地图进度。
    decode(superblock, p);
    // 转移解码结果，调用者无需继续持有读取缓冲区。
    return seastar::make_ready_future<OSDSuperblock>(std::move(superblock));
  });
}

// 从池删除前保存的对象恢复解释旧 PG 所需的信息。
seastar::future<std::tuple<pg_pool_t,
			   std::string,
			   OSDMeta::ec_profile_t>>
OSDMeta::load_final_pool_info(int64_t pool) {
  // 用池号定位历史定义，当前地图可能已查不到该池。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
                     store, coll, final_pool_info_oid(pool),
                     0, 0, 0).safe_then([] (bufferlist&& bl) {
    auto p = bl.cbegin();
    pg_pool_t pi;
    string name;
    ec_profile_t ec_profile;
    // 顺序必须与写入端一致，复制池也要解码末尾的空参数表。
    decode(pi, p);
    decode(name, p);
    decode(ec_profile, p);
    // 将三个结果一起移交，避免返回指向临时缓冲区的视图。
    return seastar::make_ready_future<std::tuple<pg_pool_t,
						 string,
						 ec_profile_t>>(
      std::make_tuple(std::move(pi),
		      std::move(name),
		      std::move(ec_profile)));
  },read_errorator::assert_all_func([pool](const auto&) {
    // 无法取得历史定义时报告具体对象名，不能用默认池参数继续。
    throw std::runtime_error(fmt::format("read gave enoent on {}",
                                         final_pool_info_oid(pool)));
  }));
}

// 逐版比较池集合，捕获一批地图中途发生的删除。
void OSDMeta::store_final_pool_info(
  ceph::os::Transaction &t,
  LocalOSDMapRef previous,
  std::map<epoch_t, LocalOSDMapRef> &added_map)
{
  // 按版本升序处理，每轮结束后滚动比较基准。
  for (auto [e, map] : added_map) {
    // 无前序地图时先建立基准，无法从首版单独推断删除。
    if (!previous) {
      previous = map;
      continue;
    }
    // 遍历旧版的池，因为新版已经不含被删项。
    for (auto &[pool_id, pool] : previous->get_pools()) {
      // 只为本次消失的池留下最后一份可用定义。
      if (!map->have_pg_pool(pool_id)) {
	ghobject_t obj = final_pool_info_oid(pool_id);
	bufferlist bl;
	// 按完整特性编码旧池定义，随后追加同版名称。
	encode(pool, bl, CEPH_FEATURES_ALL);
	string name = previous->get_pool_name(pool_id);
	encode(name, bl);
	std::map<string, string> profile;
	// 纠删码池还依赖可能随池一起移除的配置。
	if (pool.is_erasure()) {
	  profile = previous->get_erasure_code_profile(
	    pool.erasure_code_profile);
	}
	// 始终写入第三项，保持两种池的解码顺序一致。
	encode(profile, bl);
	// 与对应的地图变更一起交给外层事务提交。
	t.write(coll->get_cid(), obj, 0, bl.length(), bl);
      }
    }
    // 下一轮只与刚处理的版本比较。
    previous = map;
  }
}

// 与经典 OSD 共用清理区间对象的名称和快照编号。
ghobject_t OSDMeta::purged_snaps_oid()
{
  return ghobject_t(hobject_t(sobject_t(object_t("purged_snaps"), 0)));
}

// 将区间合并结果转成同一对象上的有序事务操作。
void OSDMeta::update_purged_snaps(
  ceph::os::Transaction& t,
  const purged_snaps::row_update_t& upd)
{
  // 首次写入时先确保承载键值的对象存在。
  t.touch(coll->get_cid(), purged_snaps_oid());
  // 删除被新区间吸收的旧键，空集合无需发指令。
  if (!upd.rm_keys.empty()) {
    t.omap_rmkeys(coll->get_cid(), purged_snaps_oid(), upd.rm_keys);
  }
  // 再写合并后的行，同名键最终以新内容为准。
  if (!upd.set_rows.empty()) {
    t.omap_setkeys(coll->get_cid(), purged_snaps_oid(), upd.set_rows);
  }
}

// 从公共前缀开始遍历所有池，不设额外区间上限。
seastar::future<std::vector<purged_snaps::interval_t>>
OSDMeta::load_purged_snaps()
{
  return load_purged_rows(
    std::string{purged_snaps::row_prefix},
    std::string{purged_snaps::row_prefix},
    [](const auto&) { return false; });
}

// 按区间末端索引查找同池可能与目标合并的行。
seastar::future<std::vector<purged_snaps::interval_t>>
OSDMeta::load_purged_snaps_touching(const purged_snaps::interval_t& iv)
{
  // the first row that may touch 'iv' is the one ending at iv.begin
  // 键存最后一个包含的快照号，向左多取一位覆盖相邻行并防止零下溢。
  const snapid_t first_last = iv.begin > 0 ? iv.begin - 1 : 0;
  return load_purged_rows(
    purged_snaps::make_key(iv.pool, first_last),
    // 用池前缀阻止扫描越入下一池。
    purged_snaps::make_pool_prefix(iv.pool),
    // 起点等于右开边界仍相邻，严格越过才终止。
    [end = iv.end](const auto& row) { return row.begin > end; });
}

// 让全量核查和局部合并共用有序扫描与冲突重试规则。
seastar::future<std::vector<purged_snaps::interval_t>>
OSDMeta::load_purged_rows(
  std::string from,
  std::string prefix,
  std::function<bool(const purged_snaps::interval_t&)> is_past)
{
  LOG_PREFIX(OSDMeta::load_purged_rows);
  std::vector<purged_snaps::interval_t> rows;
  // the callbacks may run on the store's core or thread: they only
  // collect the malformed rows, which are logged once the iteration is done
  std::size_t malformed = 0;
  std::string first_malformed;

  // 回调借用协程帧中的结果容器，迭代结束前必须保持有效。
  auto collect = [&](std::string_view key, std::string_view value) {
    // 有序键已离开目标前缀，后续行都可跳过。
    if (!key.starts_with(prefix)) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    // 联合解析键和值，以还原池号和区间两端。
    const auto row = purged_snaps::decode_row(key, value);
    // 损坏行不参与合并，也不妨碍继续读取后面的有效行。
    if (!row) {
      // 只复制首个坏键，避免迭代器推进后继续引用临时视图。
      if (malformed++ == 0) {
        first_malformed = key;
      }
      return ObjectStore::omap_iter_ret_t::NEXT;
    }
    // 区间已越界时立即停止，不把该行放入结果。
    if (is_past(*row)) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    // 保持扫描顺序，供调用者按池合并。
    rows.push_back(*row);
    return ObjectStore::omap_iter_ret_t::NEXT;
  };
  // on a conflict, the store restarts the iteration from 'from'
  // 后端从原下界重试前丢弃本轮结果，防止重复计入。
  auto restart = [&] {
    rows.clear();
    // 坏行统计也只反映最终一轮扫描。
    malformed = 0;
    first_malformed.clear();
    return ObjectStore::omap_iter_ret_t::NEXT;
  };

  // 等待后端彻底结束迭代后再访问回调收集的状态。
  co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::omap_iterate>(
      store, coll, purged_snaps_oid(),
      ObjectStore::omap_iter_seek_t{
        std::move(from),
        // 包含恰好命中起始键的行，以免漏掉左邻区间。
        ObjectStore::omap_iter_seek_t::LOWER_BOUND},
      std::move(collect), 0, std::move(restart)
  ).handle_error(
    // 对象尚未建立时允许返回空结果。
    crimson::ct_error::enoent::handle([FNAME] {
      DEBUG("no purged_snaps object");
      return ObjectStore::omap_iter_ret_t::NEXT;
    }),
    // 其他迭代错误不能当作扫描成功。
    crimson::ct_error::assert_all("purged_snaps omap_iterate error"));
  // 回到调用侧后统一报告坏行，避免在存储线程逐行记录。
  if (malformed > 0) {
    WARN("ignoring {} malformed purged_snaps row(s), the first: '{}'",
         malformed, first_malformed);
  }
  DEBUG("{} rows", rows.size());
  // 只交付有效且位于选定范围内的区间。
  co_return rows;
}

// 以十进制版本生成完整地图对象名，快照编号固定为零。
ghobject_t OSDMeta::osdmap_oid(epoch_t epoch)
{
  string name = fmt::format("osdmap.{}", epoch);
  return ghobject_t(hobject_t(sobject_t(object_t(name), 0)));
}

// 增量通过不同前缀与同版本完整地图共存。
ghobject_t OSDMeta::inc_osdmap_oid(epoch_t epoch)
{
  string name = fmt::format("inc_osdmap.{}", epoch);
  return ghobject_t(hobject_t(sobject_t(object_t(name), 0)));
}

// 池历史定义按池号命名并使用无快照标识。
ghobject_t OSDMeta::final_pool_info_oid(int64_t pool)
{
  string name = fmt::format("final_pool_{}", pool);
  return ghobject_t(hobject_t(sobject_t(object_t(name), CEPH_NOSNAP)));
}

// 超级块使用固定的无快照对象，读取前无需先知道版本。
ghobject_t OSDMeta::superblock_oid()
{
  return ghobject_t(hobject_t(sobject_t(object_t("osd_superblock"), CEPH_NOSNAP)));
}
