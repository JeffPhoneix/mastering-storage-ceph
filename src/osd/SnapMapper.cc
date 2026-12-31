// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "SnapMapper.h"

#include <algorithm>
#include <fmt/ranges.h>

#include "common/ceph_context.h"
#include "common/debug.h"
#include "global/global_context.h"
#include "osd/osd_types_fmt.h"
#include "SnapMapReaderI.h"
#include "osd/purged_snaps.h"

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix *_dout << "snap_mapper "

using std::make_pair;
using std::map;
using std::pair;
using std::set;
using std::string;
using std::vector;

using ceph::decode;
using ceph::encode;
using ceph::timespan_str;
// 将巡检接口的分类结果用于对象行和反向行两阶段读取。
using result_t = Scrub::SnapMapReaderI::result_t;
// 两阶段即使收到相同的底层错误，也可返回不同的巡检分类。
using code_t = Scrub::SnapMapReaderI::result_t::code_t;
// 与 Crimson 共用区间编码及快照前缀规则。
namespace purged_snaps = ceph::osd::purged_snaps;

// 按快照查克隆时从反向索引的键空间起扫。
static const std::string MAPPING_PREFIX{purged_snaps::mapping_prefix};
// 对象行定位一份完整引用集合，用来推导待删或待查的反向键。
static const std::string OBJECT_PREFIX = "OBJ_";
// 区间查找越过此键空间后不能继续按已清理记录解码。
static const std::string PURGED_SNAP_PREFIX{purged_snaps::row_prefix};

/*

  We have a bidirectional mapping, (1) from each snap+obj to object,
  sorted by snapshot, such that we can enumerate to identify all clones
  mapped to a particular snapshot, and (2) from object to snaps, so we
  can identify which reverse mappings exist for any given object (and,
  e.g., clean up on deletion).

  "SNA_"
  + ("%lld" % poolid) + "_"

  + ("%016x" % snapid) + "_"

  // shard_id formatting is skipped for shard_id_t::NO_SHARD (See: make_shard_prefix)
  + (".%x" % shard_id) + "_"

  + hobject_t::to_str() ("%llx.%8x.%lx.name...." % pool, hash, snap)

  -> SnapMapping::Mapping { snap, hoid }

  -----

  "OBJ_" +

  // shard_id formatting is skipped for shard_id_t::NO_SHARD (See: make_shard_prefix)
  + (".%x" % shard_id)

  + hobject_t::to_str()

   -> SnapMapper::object_snaps { oid, set<snapid_t> }

  -----

  Key formats when shard exists (EC):

  <SNA_><pool>_<snapid>_.<shardid>_<hobject_t::to_str()>

  <OBJ_>_.<shardid>_<hobject_t::to_str()>

  Otherwise, for shard_id_t::NO_SHARD (Replicated):

  <SNA_><pool>_<snapid>_<hobject_t::to_str()>

  <OBJ_>_<hobject_t::to_str()>


  */

// 经典驱动迭代失败会中止进程，Crimson 查后继时将读取错误转为 -EINVAL，包含当前键的点查报错则改查后继。
#ifdef WITH_CRIMSON
#include "crimson/common/log.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
  template <typename ValuesT = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, ValuesT>;
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;

SET_SUBSYS(osd);
int OSDriver::get_keys(
  const std::set<std::string> &keys,
  std::map<std::string, ceph::buffer::list> *out)
{
  LOG_PREFIX("OSDriver::get_keys");
  DEBUG("");
  using crimson::os::FuturizedStore;
  return interruptor::green_get(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_values>(
    os,
    ch, hoid, keys, 0
  ).safe_then([out] (FuturizedStore::Shard::omap_values_t&& vals) {
    // just the difference in comparator (`std::less<>` in omap_values_t`)
    reinterpret_cast<FuturizedStore::Shard::omap_values_t&>(*out) = std::move(vals);
    return 0;
  }, FuturizedStore::Shard::read_errorator::all_same_way([] (auto& e) {
    ceph_assert(e.value() > 0);
    return -e.value();
  }))); // this requires seastar::thread
}

int OSDriver::get_next(
  const std::string &key,
  std::pair<std::string, ceph::buffer::list> *next)
{
  LOG_PREFIX("OSDriver::get_next");
  DEBUG("key {}", key);
  using crimson::os::FuturizedStore;
  ObjectStore::omap_iter_seek_t start_from{
    key,
    ObjectStore::omap_iter_seek_t::UPPER_BOUND
  };
  std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
    [FNAME, key, next] (std::string_view _key, std::string_view _value)
  {
    DEBUG("key {} got omap values", key);
    if (!SnapMapper::is_mapping(std::string(_key))) {
      DEBUG("key {} no more values", key);
      return ObjectStore::omap_iter_ret_t::NEXT;
    } else {
      DEBUG("returning next: {}, ", _key);
      ceph_assertf(_key > key,
        "Key order violation: input_key='%s' got_key='%s'",
         key.c_str(), std::string(_key).c_str());
      ceph::bufferlist bl;
      bl.append(_value);
      *next = std::make_pair(_key, bl);
      return ObjectStore::omap_iter_ret_t::STOP;
    }
  };
  return interruptor::green_get(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_iterate>(
      os, ch, hoid, start_from, callback, 0, nullptr
    ).safe_then([FNAME, key] (auto ret) {
      if (ret == ObjectStore::omap_iter_ret_t::NEXT) {
        DEBUG("key {} no more values", key);
        return -ENOENT;
      }
      return 0; // found and Stopped
    }, FuturizedStore::Shard::read_errorator::all_same_way([FNAME] {
        DEBUG("saw error returning EINVAL");
        return -EINVAL;
      })
    )
  ); // this requires seastar::thread
}

int OSDriver::get_next_or_current(
  const std::string &key,
  std::pair<std::string, ceph::buffer::list> *next_or_current)
{
  LOG_PREFIX("OSDriver::get_next_or_current");
  DEBUG("key {}", key);
  using crimson::os::FuturizedStore;
  // let's try to get current first
  return interruptor::green_get(crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::omap_get_values>(
    os,
    ch, hoid, FuturizedStore::Shard::omap_keys_t{key}, 0
  ).safe_then([FNAME, &key, next_or_current] (FuturizedStore::Shard::omap_values_t&& vals) {
    DEBUG("returning {}", key);
    ceph_assert(vals.size() == 1);
    *next_or_current = std::make_pair(key, std::move(vals.begin()->second));
    return 0;
  }, FuturizedStore::Shard::read_errorator::all_same_way(
    [FNAME, next_or_current, &key, this] {
    DEBUG("no current, try next {}", key);
    // no current, try next
    return get_next(key, next_or_current);
  }))); // this requires seastar::thread
}
#else
int OSDriver::get_keys(
  const std::set<std::string> &keys,
  std::map<std::string, ceph::buffer::list> *out)
{
  return os->omap_get_values(ch, hoid, keys, out);
}

int OSDriver::get_next(
  const std::string &seek_key,
  std::pair<std::string, ceph::buffer::list> *next)
{
  using omap_iter_seek_t = ObjectStore::omap_iter_seek_t;
  const auto result = os->omap_iterate(
    ch, hoid,
    ObjectStore::omap_iter_seek_t{
      .seek_position = seek_key,
      .seek_type = omap_iter_seek_t::UPPER_BOUND
    },
    [next] (std::string_view key, std::string_view value) mutable {
      next->first = key;
      next->second.clear();
      next->second.append(value);
      return ObjectStore::omap_iter_ret_t::STOP;
    });
  if (result < 0) {
    ceph_abort();
  } else if (!result) {
    return -ENOENT;
  } else {
    return 0; // found and STOPped
  }
}

int OSDriver::get_next_or_current(
  const std::string &seek_key,
  std::pair<std::string, ceph::buffer::list> *next_or_current)
{
  using omap_iter_seek_t = ObjectStore::omap_iter_seek_t;
  const auto result = os->omap_iterate(
    ch, hoid,
    ObjectStore::omap_iter_seek_t{
      .seek_position = seek_key,
      .seek_type = omap_iter_seek_t::LOWER_BOUND
    },
    [next_or_current] (std::string_view key, std::string_view value) mutable {
      next_or_current->first = key;
      next_or_current->second.clear();
      next_or_current->second.append(value);
      return ObjectStore::omap_iter_ret_t::STOP;
    });
  if (result < 0) {
    ceph_abort();
  } else if (!result) {
    return -ENOENT;
  } else {
    return 0; // found and STOPped
  }
}
#endif // WITH_CRIMSON

  // 将存储驱动、PG 种子和分片绑定到同一个映射器。
  SnapMapper::SnapMapper(
    CephContext* cct,
    MapCacher::StoreDriver<std::string, ceph::buffer::list> *driver,
    uint32_t match,  ///< [in] pgid
    uint32_t bits,   ///< [in] current split bits
    int64_t pool,    ///< [in] pool
    shard_id_t shard ///< [in] shard
    )
    : cct(cct), backend(driver), mask_bits(bits), match(match), pool(pool),
      shard(shard), shard_prefix(make_shard_prefix(shard)) {
    dout(10) << *this << __func__ << dendl;
    // 复用分裂时的初始化路径，同时建立哈希前缀并解除游标绑定。
    update_bits(mask_bits);
  }

// 统一读写双方使用的池号与快照编号格式。
string SnapMapper::get_prefix(int64_t pool, snapid_t snap)
{
  static_assert(sizeof(pool) == 8, "assumed by the formatting code");
  // 复用巡检解析器对应的定宽大写十六进制编码。
  return purged_snaps::make_mapping_prefix(pool, snap);
}

// 为删除或插入单条引用生成含分片的完整反向键。
string SnapMapper::to_raw_key(
  const pair<snapid_t, hobject_t> &in) const
{
  // 池号取自克隆，前缀中的快照号取自引用它的快照。
  return get_prefix(in.second.pool, in.first) + shard_prefix + in.second.to_str();
}

// 巡检用对象行中的一个快照编号直接定位预期反向行。
std::string SnapMapper::to_raw_key(snapid_t snap, const hobject_t &clone) const
{
  return get_prefix(clone.pool, snap) + shard_prefix + clone.to_str();
}

// 为新增引用同时准备可排序的键和可解码的值。
pair<string, ceph::buffer::list> SnapMapper::to_raw(
  const pair<snapid_t, hobject_t> &in) const
{
  ceph::buffer::list bl;
  // 把快照和克隆一起写入值，清理扫描无需解析对象文本。
  encode(Mapping(in), bl);
  // 从同一对输入生成键，确保枚举前缀与编码内容对应。
  return make_pair(to_raw_key(in), bl);
}

// 清理扫描已经按文本前缀筛过键，这里只从值恢复引用。
pair<snapid_t, hobject_t> SnapMapper::from_raw(
  const pair<std::string, ceph::buffer::list> &image)
{
  using ceph::decode;
  Mapping map;
  ceph::buffer::list bl(image.second);
  auto bp = bl.cbegin();
  // 解码异常直接向外传播，调用者另行断言快照和 PG 归属。
  decode(map, bp);
  return make_pair(map.snap, map.hoid);
}

// 巡检批量点查时只需把每行的编码值还原为引用对。
std::pair<snapid_t, hobject_t> SnapMapper::from_raw(
  const ceph::buffer::list &image)
{
  using ceph::decode;
  Mapping map;
  auto bp = image.cbegin();
  // 此处没有把反向行解码异常转换为巡检错误码。
  decode(map, bp);
  return make_pair(map.snap, map.hoid);
}

// 仅判断键是否进入 SNA_ 命名空间，完整前缀由枚举方再比较。
bool SnapMapper::is_mapping(const string &to_test)
{
  return to_test.compare(0, MAPPING_PREFIX.size(), MAPPING_PREFIX) == 0;
}

// 对象行以分片和对象版本定位，无需预先知道有哪些快照引用它。
string SnapMapper::to_object_key(const hobject_t &hoid) const
{
  return OBJECT_PREFIX + shard_prefix + hoid.to_str();
}

// 将克隆及其全部引用编码成一条带版本的对象记录。
void SnapMapper::object_snaps::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(1, 1, bl);
  // 先写对象标识再写集合，读取端依此顺序还原。
  encode(oid, bl);
  encode(snaps, bl);
  ENCODE_FINISH(bl);
}

// 按对象行格式解码，读取失败由外层对象查询转换成错误结果。
void SnapMapper::object_snaps::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  // 一次恢复完整记录，供删除路径在移除对象行后继续枚举旧引用。
  decode(oid, bl);
  decode(snaps, bl);
  DECODE_FINISH(bl);
}

void SnapMapper::object_snaps::dump(ceph::Formatter *f) const
{
  f->dump_stream("oid") << oid;
  f->dump_stream("snaps") << snaps;
}

auto SnapMapper::object_snaps::generate_test_instances() -> std::list<object_snaps>
{
  std::list<object_snaps> o;
  o.emplace_back();
  o.emplace_back();
  o.back().oid = hobject_t(sobject_t("name", CEPH_NOSNAP));
  o.back().snaps.insert(1);
  o.back().snaps.insert(2);
  return o;
}

// 按当前分裂位数校验对象是否落在本 PG 的哈希范围。
bool SnapMapper::check(const hobject_t &hoid) const
{
  // 只比较哈希有效低位与种子，不能靠此检查区分池或分片。
  if (hoid.match(mask_bits, match)) {
    return true;
  }
  derr << __func__ << " " << hoid << " mask_bits " << mask_bits
       << " match 0x" << std::hex << match << std::dec << " is false"
       << dendl;
  return false;
}

// 将分类查询适配为内部增删路径使用的整数返回码。
int SnapMapper::get_snaps(const hobject_t &oid, object_snaps *out) const
{
  // 复用单行查询，避免在更新前额外遍历所有反向记录。
  auto snaps = get_snaps_common(oid);
  // 仅在成功时改写输出，失败由调用者按错误码决定是否重建。
  if (snaps) {
    *out = *snaps;
    return 0;
  }
  // 旧接口保留底层负错误码，但无法单独表达索引不一致。
  switch (auto e = snaps.error(); e.code) {
    case code_t::backend_error:
      return e.backend_error;
    case code_t::not_found:
      return -ENOENT;
    // 为兼容只识别缺行的调用者，将不一致也映射到缺失。
    case code_t::inconsistent:
      // As this is a legacy interface, we cannot surprise the user with
      // a new error code here.
      return -ENOENT;
    // 成功状态不应进入错误分支，出现未知分类直接中止。
    default:
      // Can't happen. Just to keep the compiler happy.
      ceph_abort("get_snaps_common() returned invalid error code");
  }
}

// 为巡检读者剥离对象标识，同时保留失败分类。
tl::expected<std::set<snapid_t>, Scrub::SnapMapReaderI::result_t>
SnapMapper::get_snaps(const hobject_t &oid) const
{
  // 从对象行获取引用集合，此入口不做反向核对。
  auto snaps = get_snaps_common(oid);
  // 读到空集合也属于有值结果，不能按缺行处理。
  if (snaps) {
    return snaps->snaps;
  }
  // 保留原始错误供巡检区分缺行和读取失败。
  return tl::unexpected(snaps.error());
}

// 通过缓存读取并解码单个 OBJ_ 行，统一两套接口的错误语义。
tl::expected<SnapMapper::object_snaps, Scrub::SnapMapReaderI::result_t>
SnapMapper::get_snaps_common(const hobject_t &oid) const
{
  // 先核对 PG 归属，避免在错误的哈希范围内解释缺行。
  ceph_assert(check(oid));
  // 仅请求当前分片上该克隆的对象行。
  set<string> keys{to_object_key(oid)};
  dout(20) << fmt::format("{}: key string: {} oid:{}", __func__, keys, oid)
	   << dendl;

  map<string, ceph::buffer::list> got;
  // 未应用的缓存写入优先于存储旧值，缓存删除会屏蔽对应旧行。
  int r = backend.get_keys(keys, &got);
  // 读取请求本身失败时保留错误码，不能据此推断对象没有映射。
  if (r < 0) {
    dout(10) << __func__ << " " << oid << " got err " << r << dendl;
    return tl::unexpected(result_t{code_t::backend_error, r});
  }
  // 成功查询却未命中时才报告缺行，供恢复路径补建索引。
  if (got.empty()) {
    dout(10) << __func__ << " " << oid << " got.empty()" << dendl;
    return tl::unexpected(result_t{code_t::not_found, -ENOENT});
  }

  object_snaps out;
  auto bp = got.begin()->second.cbegin();
  try {
    // 按对象行版本还原克隆和快照集合。
    decode(out, bp);
  // 编码损坏与查无此键分开报告，避免按缺行静默补建。
  } catch (...) {
    dout(1) << __func__ << ": " << oid << " decode failed" << dendl;
    return tl::unexpected(result_t{code_t::backend_error, -EIO});
  }

  dout(20) << __func__ << " " << oid << " " << out.snaps << dendl;
  // 已存在的空集合违反正常建表约束，普通模式仍将它返回。
  if (out.snaps.empty()) {
    dout(1) << __func__ << " " << oid << " empty snapset" << dendl;
    // 开启严格快照校验后在发现空集合处中止。
    ceph_assert(!cct->_conf->osd_debug_verify_snaps);
  }
  return out;
}

// 展开克隆声明的全部引用，为批量核对准备精确键集。
std::set<std::string> SnapMapper::to_raw_keys(
  const hobject_t &clone,
  const std::set<snapid_t> &snaps) const
{
  std::set<std::string> keys;
  // 每个快照分别生成一个指向同一克隆的反向键。
  for (auto snap : snaps) {
    keys.insert(to_raw_key(snap, clone));
  }
  dout(20) << fmt::format(
		"{}: clone:{} snaps:{} -> keys: {}", __func__, clone, snaps,
		keys)
	   << dendl;
  return keys;
}

// 核对对象行所列的引用，范围不包括集合外的多余反向键。
tl::expected<std::set<snapid_t>, result_t>
SnapMapper::get_snaps_check_consistency(const hobject_t &hoid) const
{
  // derive the set of snaps from the 'OBJ_' entry
  // 先以对象行确定检查范围，外部元数据的比较由巡检后端完成。
  auto obj_snaps = get_snaps(hoid);
  // 对象行不可用时直接传回分类，无法据此推导预期反向键。
  if (!obj_snaps) {
    return obj_snaps;
  }

  // make sure we have the expected set of SNA_ entries:
  // we have the clone oid and the set of snaps relevant to this clone.
  // Let's construct all expected SNA_ key, then fetch them.

  // 用查询目标和已读集合生成反向键，无需扫描整个池。
  auto mapping_keys = to_raw_keys(hoid, *obj_snaps);
  map<string, ceph::buffer::list> kvmap;
  // 一次读取预期键，缺失的行不会出现在返回表中。
  auto r = backend.get_keys(mapping_keys, &kvmap);
  // 反向核对阶段的读取错误按内部不一致上报，保留底层错误码。
  if (r < 0) {
    dout(10) << fmt::format(
		  "{}: backend error ({}) for cobject {}", __func__, r, hoid)
	     << dendl;
    // that's a backend error, but for the SNA_ entries. Let's treat it as an
    // internal consistency error (although a backend error would have made
    // sense too).
    return tl::unexpected(result_t{code_t::inconsistent, r});
  }

  std::set<snapid_t> snaps_from_mapping;
  // 逐条检查命中值指向的克隆，并从值重新汇总快照编号。
  for (auto &[k, v] : kvmap) {
    dout(20) << __func__ << " " << hoid << " " << k << dendl;
    // extract the object ID from the value fetched for an SNA mapping key
    // 解码的是值中的编号，后续按集合比较而不逐键核对编号。
    auto [sn, obj] = SnapMapper::from_raw(v);
    // 只要有一行指向其他对象，即使编号集合相同也判为不一致。
    if (obj != hoid) {
      dout(1) << fmt::format(
		   "{}: unexpected object ID {} for key{} (expected {})",
		   __func__, obj, k, hoid)
	      << dendl;
      return tl::unexpected(result_t{code_t::inconsistent});
    }
    // 用集合折叠重复编号，避免重复引用掩盖缺失的快照。
    snaps_from_mapping.insert(sn);
  }

  // 实际编号集合必须与对象行相等，少一条预期引用也会触发重建。
  if (snaps_from_mapping != *obj_snaps) {
    dout(10) << fmt::format(
		  "{}: hoid:{} -> mapper internal inconsistency ({} vs {})",
		  __func__, hoid, *obj_snaps, snaps_from_mapping)
	     << dendl;
    return tl::unexpected(result_t{code_t::inconsistent});
  }
  dout(10) << fmt::format(
		"{}: snaps for {}: {}", __func__, hoid, snaps_from_mapping)
	   << dendl;
  // 内部核对通过后交回原集合，再由巡检与对象元数据比较。
  return obj_snaps;
}

// 将对象行的删除加入事务，反向键由持有旧集合的调用者清理。
void SnapMapper::clear_snaps(
  const hobject_t &oid,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(10) << __func__ << " " << oid << dendl;
  // 删除前确认克隆仍属于当前 PG 的哈希范围。
  ceph_assert(check(oid));
  set<string> to_remove;
  // 只选中本分片的对象行，不扩大到同名对象的其他版本。
  to_remove.insert(to_object_key(oid));
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_remove) {
      dout(20) << __func__ << "::rm " << i << dendl;
    }
  }
  // 缓存先记录删除，使同一映射器后续读取不再看到存储旧值。
  backend.remove_keys(to_remove, t);
}

// 用完整引用集合替换单条对象行。
void SnapMapper::set_snaps(
  const hobject_t &oid,
  const object_snaps &in,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  // 限制写入范围与读取时使用的 PG 掩码一致。
  ceph_assert(check(oid));
  map<string, ceph::buffer::list> to_set;
  ceph::buffer::list bl;
  // 编码整个对象记录，避免按快照分散保存正向集合。
  encode(in, bl);
  // 用调用者指定的对象定位本分片的键。
  to_set[to_object_key(oid)] = bl;
  dout(20) << __func__ << " " << oid << " " << in.snaps << dendl;
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_set) {
      dout(20) << __func__ << "::set " << i.first << dendl;
    }
  }
  // 把新值交给缓存及外层事务，此时尚未收到应用回调。
  backend.set_keys(to_set, t);
}

// 将 PG 哈希范围展开成两个方向都能复用的对象前缀。
std::set<std::string> SnapMapper::make_object_prefixes(
  uint32_t bits,
  uint32_t match,
  int64_t pool,
  shard_id_t shard)
{
  // 分片部分紧跟各自的固定键头，无分片时为空串。
  const auto shard_prefix = make_shard_prefix(shard);
  std::set<std::string> prefixes;
  // 分裂位数未对齐十六进制位时，需枚举多个前缀才能覆盖全部低位组合。
  for (const auto& hash_prefix : hobject_t::get_prefixes(bits, match, pool)) {
    // 每个哈希前缀都加上相同的分片限制，防止跨分片枚举。
    prefixes.insert(shard_prefix + hash_prefix);
  }
  return prefixes;
}

/*
 * Does this snap mapper key belong to an object of a specific PG? The
 * PG is identified by the key prefixes of its objects (see
 * make_object_prefixes()). The answer is based on the text of the key
 * alone: the value is not decoded, and is not checked against the key.
 *
 * The keys of both mappings end with the same text - the (optional)
 * shard, followed by the object (hobject_t::to_str()):
 *
 *  object -> its snaps:
 *    "OBJ_" + [shard] + object
 *    e.g. OBJ_.1_0000000000000014.76543210.14.test%uobject..
 *
 *  snap -> object:
 *    "SNA_" + pool + "_" + snap (16 hex digits) + "_" + [shard] + object
 *    e.g. SNA_20_0000000000000019_.1_0000000000000014.76543210.14.test%uobject..
 *
 * The text of an object starts with its pool (16 hex digits), a dot, and
 * the object's hash with its nibbles reversed. As the hash is reversed,
 * all the objects of a PG start with one of a small set of strings: the
 * PG's prefixes. There are up to 8 of them, as split bits that do not end
 * on a nibble boundary require multiple hex prefixes.
 *
 * For example: the hash of the object above is 0x01234567. With 5 split
 * bits, its low bits are 0x07. Thus, the key is under the prefixes of the
 * PG with seed 0x07, and is not under those of the PG with seed 0x17
 * (which is the child of PG 0x07, when splitting from 4 to 5 bits).
 *
 * Keys that are of neither mapping (e.g. the "PSN_" purged snaps
 * records), and malformed keys, are under no prefix.
 */
// 分裂时仅根据键中的对象部分判断是否属于目标 PG。
bool SnapMapper::is_key_under_prefixes(
  std::string_view key,
  const std::set<std::string>& prefixes)
{
  // step 1: skip the fixed part of the key. What is left is the
  // (optional) shard and the object.
  // 对象行去掉类型标记后直接从可选分片和对象开始。
  if (key.starts_with(OBJECT_PREFIX)) {
    key.remove_prefix(OBJECT_PREFIX.size());
  // 反向行还要越过长度可变的池号和定宽的快照号。
  } else if (key.starts_with(MAPPING_PREFIX)) {
    // skip the pool and the snap. Nothing is left of a malformed key.
    // 使用共用解析规则保留与对象行相同的后缀布局。
    key = purged_snaps::mapping_key_object(key);
    // 无合法公共字段或无对象后缀时不能归入子 PG。
    if (key.empty()) {
      return false;
    }
  // 其他元数据行不随克隆迁移。
  } else {
    return false;
  }

  // step 2: is what is left under one of the prefixes?
  // 命中任一哈希前缀即可归入目标范围，这里不验证值与键的对应关系。
  return std::ranges::any_of(prefixes, [key](const auto& prefix) {
    return key.starts_with(prefix);
  });
}

// PG 分裂或合并后同步替换归属掩码、扫描前缀和游标。
void SnapMapper::update_bits(
  uint32_t new_bits)  ///< [in] new split bits
{
    dout(20) << *this << __func__ << " new_bits: " << new_bits << dendl;
    // 后续单对象校验使用新的有效位数。
    mask_bits = new_bits;
    // 从同一掩码重新展开范围，避免点查与扫描采用不同的 PG 边界。
    prefixes = make_object_prefixes(mask_bits, match, pool, shard);
    dout(20) << *this <<__func__ << " prefix updated" << dendl;

    // 原集合的迭代器已失效，下一次清理须重新绑定快照。
    reset_prefix_itr(CEPH_NOSNAP, "update_bits");
  }

// 缩减已有克隆的引用集合，缺少旧对象行时按新集合重建双向映射。
int SnapMapper::update_snaps(
  const hobject_t &oid,
  const set<snapid_t> &new_snaps,
  const set<snapid_t> *old_snaps_check,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(20) << *this << __func__ << " " << oid << " " << new_snaps
	   << " was " << (old_snaps_check ? *old_snaps_check : set<snapid_t>())
	   << dendl;
  // 在选择整条删除或部分缩减前统一核对克隆归属。
  ceph_assert(check(oid));
  // 不再有任何快照引用时连对象行一起删除，不写空集合。
  if (new_snaps.empty())
    return remove_oid(oid, t);

  object_snaps out;
  // 读出旧集合以便只删除已经失效的反向键。
  int r = get_snaps(oid, &out);
  // Tolerate missing keys but not disk errors
  // 除缺行外的读取失败直接返回，避免在旧引用未知时改写对象行。
  if (r < 0 && r != -ENOENT)
    return r;
  // 恢复后的副本可能尚无对象行，此时无法按旧集合求差。
  if (r == -ENOENT) {
    // Recently recovered replicas may observe missing snap-mapper state.
    // Avoid creating an inconsistent state (OBJ_ without matching SNA_ entries) that
    // would be detected by scrub later on - instead rebuild the mapping from scratch.
    dout(10) << fmt::format("{}: {} no existing snap mapping, creating for {}",
	       __func__, oid, new_snaps) << dendl;
    // 按非空新集合补齐每个反向键，避免只写出孤立的对象行。
    add_oid(oid, new_snaps, t);
    return 0;
  }
  // 仅当调用者提供旧集合且已读到记录时，才断言两者完全一致。
  if (old_snaps_check)
    ceph_assert(out.snaps == *old_snaps_check);

  object_snaps in(oid, new_snaps);
  // 先把保留的引用写入对象行，随后在同一事务中清除失效引用。
  set_snaps(oid, in, t);

  set<string> to_remove;
  // 只遍历旧集合，因此此分支不会为新集合额外出现的编号补建反向键。
  for (set<snapid_t>::iterator i = out.snaps.begin();
       i != out.snaps.end();
       ++i) {
    // 仍在新集合中的快照继续沿用原反向记录。
    if (!new_snaps.count(*i)) {
      // 将失去该克隆引用的快照转换为精确删除键。
      to_remove.insert(to_raw_key(make_pair(*i, oid)));
    }
  }
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_remove) {
      dout(20) << __func__ << " rm " << i << dendl;
    }
  }
  // 将差集删除交给缓存和事务，返回成功只表示映射改动已安排。
  backend.remove_keys(to_remove, t);
  return 0;
}

// 为一个克隆建立对象行及全部按快照枚举的反向行。
void SnapMapper::add_oid(
  const hobject_t &oid,
  const set<snapid_t>& snaps,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(20) << __func__ << " " << oid << " " << snaps << dendl;
  // 新建必须有至少一个快照引用，无引用时应走删除路径。
  ceph_assert(!snaps.empty());
  // 按当前 PG 掩码检查克隆标识后再探测旧映射。
  ceph_assert(check(oid));
  {
    object_snaps out;
    // 先检查是否已有需要清掉的旧引用，防止覆盖对象行后失去删除依据。
    int r = get_snaps(oid, &out);
    // 只有缺行符合新建预期，其他读取错误也会进入这一分支。
    if (r != -ENOENT) {
      derr << *this << __func__ << " found existing snaps mapped on " << oid
	   << ", removing" << dendl;
      // 严格校验模式下遇到非缺行结果直接中止。
      ceph_assert(!cct->_conf->osd_debug_verify_snaps);
      // 普通模式尝试删除旧映射，此处未检查删除返回码便继续写入。
      remove_oid(oid, t);
    }
  }

  object_snaps _snaps(oid, snaps);
  // 先建立从克隆查全部快照的对象行。
  set_snaps(oid, _snaps, t);

  map<string, ceph::buffer::list> to_add;
  // 为每个引用构造一条独立反向记录，便于按快照连续扫描。
  for (set<snapid_t>::iterator i = snaps.begin();
       i != snaps.end();
       ++i) {
    // 从同一引用对生成键和值，保留快照编号与克隆标识。
    to_add.insert(to_raw(make_pair(*i, oid)));
  }
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_add) {
      dout(20) << *this << __func__ << " set " << i.first << dendl;
    }
  }
  // 批量追加反向行，与对象行共用调用者事务。
  backend.set_keys(to_add, t);
}

// reset the prefix iterator to the first prefix hash
// 将游标绑定到指定快照的首个前缀，传入保留编号可解除绑定。
void SnapMapper::reset_prefix_itr(snapid_t snap, const char *s)
{
  if (prefix_itr_snap == CEPH_NOSNAP) {
    dout(10) << *this << __func__ << "::from <CEPH_NOSNAP> to <" << snap << "> ::" << s << dendl;
  }
  else if (snap == CEPH_NOSNAP) {
    dout(10) << *this << __func__ << "::from <"<< prefix_itr_snap << "> to <CEPH_NOSNAP> ::" << s << dendl;
  }
  else if (prefix_itr_snap == snap) {
    dout(10) << *this << __func__ << "::with the same snapid <" << snap << "> ::" << s << dendl;
  }
  else {
    // This is unexpected!!
    dout(10) << *this << __func__ << "::from <"<< prefix_itr_snap << "> to <" << snap << "> ::" << s << dendl;
  }
  // 无论重置原因如何，都以本次传入的编号取代旧任务。
  prefix_itr_snap = snap;
  // 回到有序集合开头，使先前跳过的前缀可再次检查。
  prefix_itr      = prefixes.begin();
}

// 从尚未耗尽的前缀枚举一批候选克隆，实际清理由上层发起。
vector<hobject_t> SnapMapper::get_objects_by_prefixes(
  snapid_t snap,
  unsigned max)
{
  vector<hobject_t> out;
  out.reserve(max);

  /// maintain the prefix_itr between calls to avoid searching depleted prefixes
  // 只有正常耗尽当前前缀才前移，满批返回时保留当前位置。
  for ( ; prefix_itr != prefixes.end(); prefix_itr++) {
    // 将池、目标快照与分片哈希范围拼成完整扫描边界。
    const string prefix(get_prefix(pool, snap) + *prefix_itr);
    // 每次进入该前缀都从头查，未成功清理的键仍可在下批被选中。
    string pos = prefix;
    // 上限按本批累计对象数计算，跨前缀时不清零。
    while (out.size() < max) {
      pair<string, ceph::buffer::list> next;
      // access RocksDB (an expensive operation!)
      // 按键序合并缓存与存储的后继，跳过缓存中已标记删除的行。
      int r = backend.get_next(pos, &next);
      dout(20) << *this << __func__ << " get_next(" << pos << ") returns " << r
	       << " " << next.first << dendl;
      // 任意非零结果都结束本次扫描并保留已收集对象，此接口不单独传递读取错误。
      if (r != 0) {
	return out; // Done
      }

      // 返回行应仍属于反向索引，其他类型不能按 Mapping 解码。
      ceph_assert(is_mapping(next.first));

      // 有序扫描遇到不同前缀就已越过本段，下一段要从自己的边界重新定位。
      if (next.first.compare(0, prefix.size(), prefix) != 0) {
	// TBD: we access the DB twice for the first object of each iterator...
	dout(20) << fmt::format("{}: breaking, prefix expected {} got key {} with a different prefix",
	                        __func__, prefix, next.first)
	         << dendl;
	break; // Done with this prefix
      }

      dout(20) <<  *this << __func__ << " found " << next.first << dendl;
      // 从值取得实际引用的快照编号和待处理克隆。
      pair<snapid_t, hobject_t> next_decoded(from_raw(next));
      // 键前缀命中后还要求值中的快照编号一致。
      ceph_assert(next_decoded.first == snap);
      // 确认解码出的对象哈希属于本 PG 再交给清理状态机。
      ceph_assert(check(next_decoded.second));
      out.emplace_back(std::move(next_decoded.second));

      // 本轮以刚命中的完整键为排他下界，避免重复收集同一行。
      pos = next.first;
    }

    // 满批立即返回，不能把尚有剩余键的前缀标成已耗尽。
    if (out.size() >= max) {
      dout(20) << *this << fmt::format("{}: reached max of: {} returning",
                                       __func__, out.size())
               << dendl;
      return out;
    }
  }
  return out;
}

// 为快照清理提供有上限的候选批次，首次查空后从头复查。
std::optional<vector<hobject_t>> SnapMapper::get_next_objects_to_trim(
  snapid_t snap,
  unsigned max)
{
  dout(20) << *this << __func__ << "snapid=" << snap << dendl;

  // if max would be 0, we return ENOENT and the caller would mistakenly
  // trim the snaptrim queue
  // 零容量会让有记录的扫描也返回空，导致上层提前移除清理队列项。
  ceph_assert(max > 0);

  // The prefix_itr is bound to a prefix_itr_snap so if we trim another snap
  // we must reset the prefix_itr (should not happen normally)
  // 前缀进度只对绑定的快照有效，切换目标后必须从头开始。
  if (prefix_itr_snap != snap) {
    // 未绑定表示首次扫描或上次任务已重置。
    if (prefix_itr_snap == CEPH_NOSNAP) {
      reset_prefix_itr(snap, "Trim begins");
    }
    else {
      // 即使意外切换快照，也不能沿用上一快照耗尽的前缀范围。
      reset_prefix_itr(snap, "Unexpected snap change");
    }
  }

  // when reaching the end of the DB reset the prefix_ptr and verify
  // we didn't miss objects which were added after we started trimming
  // This should never happen in reality because the snap was logically deleted
  // before trimming starts (and so no new clone-objects could be added)
  // For more info see PG::filter_snapc()
  //
  // We still like to be extra careful and run one extra loop over all prefixes
  // 优先沿用上一批的前缀位置，减少反复访问空范围。
  auto objs = get_objects_by_prefixes(snap, max);
  // 只有本次完全没有候选时才回查此前跳过的前缀。
  if (unlikely(objs.size() == 0)) {
    // 复查仍绑定当前目标，起点改回首个哈希前缀。
    reset_prefix_itr(snap, "Second pass trim");
    // 使用相同批次上限收集可能遗漏的引用。
    objs = get_objects_by_prefixes(snap, max);

    // 复查有结果时记录异常，找到的克隆仍交给调用方处理。
    if (unlikely(objs.size() > 0)) {
      derr << *this << __func__ << " New Clone-Objects were added to Snap " << snap
	   << " after trimming was started" << dendl;
    }
    // 无论复查是否命中都解除绑定，后续调用会重新选择扫描起点。
    reset_prefix_itr(CEPH_NOSNAP, "Trim was completed successfully");
  }

  // 两轮均空才向状态机返回无候选信号，副本完成情况由调用者另行跟踪。
  if (objs.size() == 0) {
    return std::nullopt;
  } else {
    // 返回的是待处理对象列表，此时尚未对这些对象发起清理写入。
    return objs;
  }
}


// 在公开删除入口核对 PG 归属，再按旧引用删除两个方向的记录。
int SnapMapper::remove_oid(
  const hobject_t &oid,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(10) << *this << __func__ << " " << oid << dendl;
  // 对象归属错误属于调用约束违例，不能按缺行忽略。
  ceph_assert(check(oid));
  // 透传旧集合查询的错误，供日志应用或巡检决定能否容忍。
  return _remove_oid(oid, t);
}

// 先保存旧引用再删除对象行，避免失去构造反向键的依据。
int SnapMapper::_remove_oid(
  const hobject_t &oid,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(20) << *this << __func__ << " " << oid << dendl;
  object_snaps out;
  // 精确读取该克隆列出的快照，无需扫描其他克隆。
  int r = get_snaps(oid, &out);
  // 缺行或读取失败时尚未追加删除，原样返回错误。
  if (r < 0)
    return r;

  // 将对象行标记为删除，后续循环只依赖局部保存的集合。
  clear_snaps(oid, t);

  set<string> to_remove;
  // 遍历旧集合的全部引用，集合外的孤立反向行不会被枚举。
  for (set<snapid_t>::iterator i = out.snaps.begin();
       i != out.snaps.end();
       ++i) {
    // 用旧快照编号和待删克隆生成对应分片的键。
    to_remove.insert(to_raw_key(make_pair(*i, oid)));
  }
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_remove) {
      dout(20) << *this << __func__ << "::rm " << i << dendl;
    }
  }
  // 两个方向共用同一事务，缓存同步屏蔽这些待删键。
  backend.remove_keys(to_remove, t);
  return 0;
}

// 为整数返回码接口提供可选的快照集合输出。
int SnapMapper::get_snaps(
  const hobject_t &oid,
  std::set<snapid_t> *snaps) const
{
  // 即使调用者只查询存在性，也要求对象哈希与本 PG 匹配。
  ceph_assert(check(oid));
  object_snaps out;
  // 通过完整对象行接口沿用已有的错误码转换。
  int r = get_snaps(oid, &out);
  // 读取失败时不触碰调用者原来的集合。
  if (r < 0)
    return r;
  // 传空指针时仅返回状态，否则以读到的集合替换原内容。
  if (snaps)
    snaps->swap(out.snaps);
  return 0;
}

// 将一条克隆日志的映射变化并入调用者已有的存储事务。
void SnapMapper::update_snap_map(
  const pg_log_entry_t& i,
  MapCacher::Transaction<std::string, ceph::buffer::list> *_t)
{
  // PG 已过滤头对象等保留编号，这里再次约束日志目标。
  ceph_assert(i.soid.snap < CEPH_MAXSNAP);
  dout(20) << __func__ << " " << i << dendl;
  // 删除日志按旧对象行清除引用，无需从日志取得新集合。
  if (i.is_delete()) {
    // 把两个方向的删除追加到应用该日志的事务。
    int r = remove_oid(
      i.soid,
      _t);
    if (r)
      dout(20) << *this << __func__ << " remove_oid " << i.soid << " failed with " << r << dendl;
    // On removal tolerate missing key corruption
    // 映射已缺失时容忍重复删除，其他读取错误触发断言。
    ceph_assert(r == 0 || r == -ENOENT);
  // 更新类日志按操作类型决定建立、缩减或保留索引。
  } else if (i.is_update()) {
    // 更新记录必须携带编码数据，编码后的空容器也有长度。
    ceph_assert(i.snaps.length() > 0);
    std::vector<snapid_t> snaps;
    bufferlist snapbl = i.snaps;
    auto p = snapbl.cbegin();
    try {
      // 先按日志中的向量格式解码，再转换为去重的快照集合。
      decode(snaps, p);
    // 解码失败清空可能只读了一部分的向量，仍继续按操作类型分派。
    } catch (...) {
      dout(20) << *this << __func__ << " decode snaps failure on " << i << dendl;
      snaps.clear();
    }
    // 空集合进入修改路径会触发删除，进入新建路径则违反非空断言。
    std::set<snapid_t> _snaps(snaps.begin(), snaps.end());

    // 克隆创建或提升需要从完整集合建立两个方向的映射。
    if (i.is_clone() || i.is_promote()) {
      add_oid(
        i.soid,
        _snaps,
        _t);
    // 修改或替换沿用旧映射，传空指针跳过调用方旧集合校验。
    } else if (i.is_modify() || i.is_replace()) {
      int r = update_snaps(
        i.soid,
        _snaps,
        0,
        _t);
      // 此路径要求更新成功，空集合删除遇到缺行也会触发断言。
      ceph_assert(r == 0);
    } else {
      // 剩余更新必须是清洁标记，不改动映射。
      ceph_assert(i.is_clean());
    }
  }
}

// -- purged snaps --

// 用区间中最后一个有效编号构造查找或删除所需的键。
string SnapMapper::make_purged_snap_key(int64_t pool, snapid_t last)
{
  // 使用与共享区间编码一致的池号和定宽末项格式。
  return purged_snaps::make_key(pool, last);
}

// 将合并后的半开区间暂存到本批待写表。
void SnapMapper::make_purged_snap_key_value(
  int64_t pool, snapid_t begin, snapid_t end, map<string,ceph::buffer::list> *m)
{
  const purged_snaps::interval_t iv{pool, begin, end};
  // 键只取池与末项，左边界变化时用新值覆盖同键记录。
  (*m)[purged_snaps::make_key(iv)] = purged_snaps::encode_value(iv);
}

// 从后端寻找末项不小于目标的首行，再核对它是否实际覆盖该编号。
int SnapMapper::_lookup_purged_snap(
  CephContext *cct,
  OSDriver& backend,
  int64_t pool, snapid_t snap,
  snapid_t *begin, snapid_t *end)
{
  // 把待查编号当作最小可能末项，构造包含等号的查找起点。
  string k = make_purged_snap_key(pool, snap);
  std::pair<std::string, ceph::buffer::list> kv;
  // 允许目标恰为区间末项，后端没有候选行时直接报告未找到。
  if (auto ret = backend.get_next_or_current(k, &kv); ret == -ENOENT) {
    dout(20) << __func__ << " pool " << pool << " snap " << snap
	     << " key '" << k << "' lower_bound not found" << dendl;
    return -ENOENT;
  }
  // 下界可能已落入另一类元数据，不能按已清理区间解码。
  if (kv.first.find(PURGED_SNAP_PREFIX) != 0) {
    dout(20) << __func__ << " pool " << pool << " snap " << snap
	     << " key '" << k << "' lower_bound got mismatched prefix '"
	     << kv.first << "'" << dendl;
    return -ENOENT;
  }
  ceph::buffer::list v = kv.second;
  auto p = v.cbegin();
  int64_t gotpool;
  // 直接按磁盘布局解出池和边界，此路径没有捕获解码异常。
  decode(gotpool, p);
  decode(*begin, p);
  decode(*end, p);
  // 下界可能越过当前池，即使编号范围匹配也必须拒绝。
  if (gotpool != pool) {
    dout(20) << __func__ << " got wrong pool " << gotpool << dendl;
    return -ENOENT;
  }
  // 末项足够大仍可能落在区间之前，排他终点本身也不算命中。
  if (snap < *begin || snap >= *end) {
    dout(20) << __func__ << " pool " << pool << " snap " << snap
	     << " found [" << *begin << "," << *end << "), no overlap" << dendl;
    return -ENOENT;
  }
  return 0;
}

// 经典 OSD 按新增区间两侧的存储记录生成本批删改，交给外层事务提交。
void SnapMapper::record_purged_snaps(
  CephContext *cct,
  OSDriver& backend,
  OSDriver::OSTransaction&& txn,
  map<epoch_t,mempool::osdmap::map<int64_t,snap_interval_set_t>> purged_snaps)
{
  dout(10) << __func__ << " purged_snaps " << purged_snaps << dendl;
  // 暂存末项键到新区间值的映射，后续邻居查询不会读取这张表。
  map<string,ceph::buffer::list> m;
  // 收集在合并后失去原末项的旧键，重复删除只保留一次。
  set<string> rm;
  // 逐版本消费报告，最终区间键不包含版本号。
  for (auto& [epoch, bypool] : purged_snaps) {
    // index by (pool, snap)
    // 相同编号可能属于不同池，两侧查询始终限定在本池。
    for (auto& [pool, snaps] : bypool) {
      // 每次以一个连续区间为单位探测左右邻居。
      for (auto i = snaps.begin();
	   i != snaps.end();
	   ++i) {
	// 新区间包含起点，终点取首个不属于新区间的编号。
	snapid_t begin = i.get_start();
	snapid_t end = i.get_end();
	snapid_t before_begin, before_end;
	snapid_t after_begin, after_end;
	// 查询起点的前一个编号，命中时可沿用左侧记录的起点。
	int b = _lookup_purged_snap(cct, backend,
				    pool, begin - 1, &before_begin, &before_end);
	// 排他终点正是右侧相邻编号，命中时可沿用右侧记录的末项键。
	int a = _lookup_purged_snap(cct, backend,
				    pool, end, &after_begin, &after_end);
	// 两侧都命中时以新区间桥接左右范围。
	if (!b && !a) {
	  dout(10) << __func__
		   << " [" << begin << "," << end << ") - joins ["
		   << before_begin << "," << before_end << ") and ["
		   << after_begin << "," << after_end << ")" << dendl;
	  // erase only the begin record; we'll overwrite the end one
	  // 左侧原末项不再作为独立边界，需要删除它对应的键。
	  rm.insert(make_purged_snap_key(pool, before_end - 1));
	  // 用左侧起点和右侧终点覆盖右侧记录。
	  make_purged_snap_key_value(pool, before_begin, after_end, &m);
	// 仅命中左侧时合并结果的末项随新区间向右移动。
	} else if (!b) {
	  dout(10) << __func__
		   << " [" << begin << "," << end << ") - join with earlier ["
		   << before_begin << "," << before_end << ")" << dendl;
	  // 删除左侧旧键，避免同一段留下两个不同末项。
	  rm.insert(make_purged_snap_key(pool, before_end - 1));
	  // 用新区间的终点生成替代键并保留左侧起点。
	  make_purged_snap_key_value(pool, before_begin, end, &m);
	// 仅命中右侧时只需提前起点，原末项键仍然有效。
	} else if (!a) {
	  dout(10) << __func__
		   << " [" << begin << "," << end << ") - join with later ["
		   << after_begin << "," << after_end << ")" << dendl;
	  // overwrite after record
	  // 在右侧键下写入扩展后的区间值。
	  make_purged_snap_key_value(pool, begin, after_end, &m);
	} else {
	  // 两端均未命中存储记录时按原范围写入，同批相邻段可能仍然分开。
	  make_purged_snap_key_value(pool, begin, end, &m);
	}
      }
    }
  }
  // 先安排移除过时的末项键，再让待写表决定最终值。
  txn.remove_keys(rm);
  // 此处仅追加 omap 写入，外层 OSD 负责将事务送交存储。
  txn.set_keys(m);
  dout(10) << __func__ << " rm " << rm.size() << " keys, set " << m.size()
	   << " keys" << dendl;
}


// 经典巡检先按池归并已清理区间，再逐条核对反向映射并收集池、快照、对象哈希和分片供 OSD 重新排队。
#ifndef WITH_CRIMSON
bool SnapMapper::Scrubber::_parse_p(std::string_view key, std::string_view value)
{
  if (key.find(PURGED_SNAP_PREFIX) != 0) {
    pool = -1;
    return false;
  }
  ceph::buffer::list v;
  v.append(value);
  auto p = v.cbegin();
  ceph::decode(pool, p);
  ceph::decode(begin, p);
  ceph::decode(end, p);
  dout(20) << __func__ << " purged_snaps pool " << pool
	   << " [" << begin << "," << end << ")" << dendl;
  return true;
}

bool SnapMapper::Scrubber::_parse_m(
  std::string_view key,
  std::string_view value)
{
  if (key.find(MAPPING_PREFIX) != 0) {
    return false;
  }
  ceph::bufferlist v;
  v.append(value); // create_static if decoding if anyhow visible a flamegraph
  auto p = v.cbegin();
  mapping.decode(p);

  {
    unsigned long long p, s;
    long sh;
    int r = sscanf(key.data(), "SNA_%lld_%llx_.%lx", &p, &s, &sh);
    if (r != 3) {
      shard = shard_id_t::NO_SHARD;
    } else {
      shard = shard_id_t(sh);
    }
  }
  dout(20) << __func__ << " mapping pool " << mapping.hoid.pool
	   << " snap " << mapping.snap
	   << " shard " << shard
	   << " " << mapping.hoid << dendl;
  return true;
}

namespace {
// one purged_snaps interval; sorted and merged by (pool, begin) in
// Scrubber::run()
struct purged_range_t {
  int64_t pool;
  snapid_t begin;
  snapid_t end;
  bool operator<(const purged_range_t& o) const {
    return std::tie(pool, begin) < std::tie(o.pool, o.begin);
  }
};
}

void SnapMapper::Scrubber::run()
{
  dout(10) << __func__ << dendl;
  if (should_abort()) {
    dout(10) << __func__ << " aborted" << dendl;
    return;
  }

  // Collect the purged_snaps rows up front, then walk the mapping keys
  // once: O(M log P) instead of a fresh purged_snaps omap walk per
  // mapping key, O(M*P). The on-disk key order is not numeric in the
  // pool (decimal string), so sort numerically by (pool, begin); rows
  // of one pool may overlap or touch on disk (record_purged_snaps()
  // merges a new interval only with rows already on disk, so
  // intervals carried in one call do not see each other), so merge
  // same-pool rows into disjoint ranges: one binary search per
  // mapping key, and the last row that starts at or before the snap
  // is the only one that can cover it.
  std::vector<purged_range_t> purged;
  const auto result = store->omap_iterate(
    ch, purged_snaps_hoid,
    ObjectStore::omap_iter_seek_t{
      .seek_position = PURGED_SNAP_PREFIX,
      .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
    },
    [this, &purged] (std::string_view key, std::string_view value) mutable {
      if (should_abort() || !_parse_p(key, value)) {
        return ObjectStore::omap_iter_ret_t::STOP;
      }
      purged.push_back({pool, begin, end});
      return ObjectStore::omap_iter_ret_t::NEXT;
    });
  if (result < 0) {
    derr << "omap_iterate() on purged_snaps_hoid returns " << result << dendl;
    return;
  }
  if (aborted) {
    dout(10) << __func__ << " aborted" << dendl;
    return;
  }
  if (purged.empty()) {
    dout(10) << __func__ << " no purged_snaps, rest ok" << dendl;
    return;
  }
  std::sort(purged.begin(), purged.end());
  // merge overlapping and adjacent same-pool rows; the ranges stay
  // sorted by (pool, begin) and become disjoint
  size_t n = 0;
  for (size_t i = 1; i < purged.size(); ++i) {
    if (purged[i].pool == purged[n].pool &&
        purged[i].begin <= purged[n].end) {
      purged[n].end = std::max(purged[n].end, purged[i].end);
    } else {
      purged[++n] = purged[i];
    }
  }
  purged.resize(n + 1);

  store->omap_iterate(
    ch, mapping_hoid,
    ObjectStore::omap_iter_seek_t{
      .seek_position = MAPPING_PREFIX,
      .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
    },
    [this, &purged] (std::string_view key, std::string_view value) mutable {
      if (should_abort() || !_parse_m(key, value)) {
        return ObjectStore::omap_iter_ret_t::STOP;
      }
      // O(log P): the merged rows are disjoint, so the last row that
      // starts at or before this mapping's snap is the only one that
      // can cover it
      auto it = std::upper_bound(purged.begin(), purged.end(),
                                 purged_range_t{mapping.hoid.pool,
                                                mapping.snap, 0});
      const purged_range_t *covering = nullptr;
      if (it != purged.begin()) {
        --it;
        if (it->pool == mapping.hoid.pool && mapping.snap < it->end) {
          covering = &*it;
        }
      }
      if (!covering) {
        // ok
        dout(20) << fmt::format(
                      "{} ok {} snap {} not in any purged_snaps interval",
                      __func__, mapping.hoid, mapping.snap)
                 << dendl;
      } else {
        // invalid
        dout(10) << fmt::format(
                      "{} stray {} snap {} in pool {} shard {} purged_snaps "
                      "[{}, {})",
                      __func__, mapping.hoid, mapping.snap, mapping.hoid.pool,
                      shard, covering->begin, covering->end)
                 << dendl;
        stray.emplace_back(std::tuple<int64_t,snapid_t,uint32_t,shard_id_t>(
                           mapping.hoid.pool, mapping.snap,
                           mapping.hoid.get_hash(), shard
                           ));
      }
      return ObjectStore::omap_iter_ret_t::NEXT;
    });
  dout(10) << __func__ << (aborted ? " aborted" : " end") << ", found "
	   << stray.size() << " stray" << dendl;
}
#endif // !WITH_CRIMSON
