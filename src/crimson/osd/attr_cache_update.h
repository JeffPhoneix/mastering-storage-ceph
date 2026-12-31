// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <optional>
#include <span>
#include <string>

#include "common/hobject.h"
#include "include/buffer.h"
#include "os/Transaction.h"

namespace crimson::osd {

// 每个对象按属性名保存编码后的值，用户属性与内部元数据共用这张表。
/// the xattrs of one object, as in ObjectContext::attr_cache
using attr_map_t = std::map<std::string, ceph::buffer::list, std::less<>>;

// 已知为空用零长度缓冲区表示，未知时才需要向存储后端读取。
/// the omap header of one object, as in ObjectContext::omap_header:
/// std::nullopt if it is not known
using omap_header_t = std::optional<ceph::buffer::list>;

// 复制后端临时借用对象上下文的成员，仅在同步重放期间使用这些指针。
/// one object whose xattrs (and omap header, if omap_header is not
/// nullptr) update_attr_cache() keeps up to date
struct tracked_attrs_t {
  // 有效条目必须提供对象标识，匹配时直接解引用并区分快照。
  const hobject_t* oid = nullptr;
  // 指向要原地更新的属性表，找不到表时跳过该对象的属性变更。
  attr_map_t* attrs = nullptr;
  // 空指针表示不跟踪头部，与跟踪了但尚不知道内容的空可选值不同。
  omap_header_t* omap_header = nullptr;
};

// 客户端写入在 PG 提交锁内进入复制后端，统一重放使本请求的属性读取仍看到提交前的值。
/**
 * update_attr_cache
 *
 * Apply the xattr and omap header changes of txn to the xattr maps and
 * omap headers in objs.
 *
 * The ops of a request write only to txn. As on the classic OSD, the
 * attr_cache of an obc changes when the request is submitted, so all the
 * xattr reads of a request see the xattrs as they were before the
 * request. On EC pools, ECTransaction does this. On replicated pools,
 * ReplicatedBackend::submit_transaction() calls this function: it replays
 * the ops of txn in order, as the store will apply them, so each map
 * holds the same xattrs as the store after the transaction.
 *
 * An op on an object that is not in objs does not change any map.
 *
 * The omap header follows the same rules. An op whose effect on the
 * omap header depends on the store (RMATTRS) makes it unknown
 * (std::nullopt), so that the next read goes to the store.
 *
 * Aborts on an op that it does not know, and on a CLONE to an object in
 * objs from an object that is not in objs: in both cases the map could no
 * longer match the store, and a wrong attr_cache fails silently later.
 */
void update_attr_cache(
  ceph::os::Transaction& txn,
  std::span<const tracked_attrs_t> objs);

// 执行器确认无需重放其他属性变更时，保留写入事务的同一份编码结果。
/// Pre-encoded metadata attrs for the pure-data-write fast path, avoiding a
/// full Transaction decode in update_attr_cache().
struct pending_meta_attrs_t {
  // 对象信息随本次元数据更新一起替换。
  ceph::buffer::list oi;
  // 只有写入快照集时才携带新值，缺省时沿用原缓存。
  std::optional<ceph::buffer::list> ss;
};

// 仅当提交只涉及当前对象且已备好元数据时，才可跳过整笔事务解码。
void update_attr_cache_meta(
  attr_map_t& attrs,
  pending_meta_attrs_t&& pending);

} // namespace crimson::osd
