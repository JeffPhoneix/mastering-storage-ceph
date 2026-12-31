// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/attr_cache_update.h"

#include <fmt/format.h>

#include "include/ceph_assert.h"
#include "osd/osd_types.h"

namespace crimson::osd {

// 复制后端在首次挂起前按存储执行顺序更新缓存，此时尚未等到落盘或副本确认。
void update_attr_cache(
  ceph::os::Transaction& txn,
  std::span<const tracked_attrs_t> objs)
{
  using ceph::os::Transaction;
  // 调用方只传入本次涉及的对象、克隆、回滚源和头对象中的有效项。
  const auto find_obj = [objs](const ghobject_t& oid) -> const tracked_attrs_t* {
    // 逐项查找借来的上下文，首个匹配项决定本次修改落在哪张表上。
    for (const auto& obj : objs) {
      // 只比较包含快照号的逻辑对象标识，不比较存储分片号和代次。
      if (*obj.oid == oid.hobj) {
	return &obj;
      }
    }
    // 事务还可能涉及没有对象上下文的临时对象。
    return nullptr;
  };
  // 属性查找只返回可写表，不为未跟踪对象新建缓存。
  const auto find = [&find_obj](const ghobject_t& oid) -> attr_map_t* {
    auto obj = find_obj(oid);
    return obj ? obj->attrs : nullptr;
  };
  // nullptr if the object is not in objs or its omap header is not tracked
  // 头部单独查找，使调用方可以只跟踪扩展属性。
  const auto find_header = [&find_obj](const ghobject_t& oid) -> omap_header_t* {
    auto obj = find_obj(oid);
    return obj ? obj->omap_header : nullptr;
  };
  // The data of the ops is decoded in order, so also decode the data of
  // the ops that do not change xattrs or the omap header.
  // 操作记录和变长数据分别推进，即便不更新缓存也要消费对应载荷。
  for (auto i = txn.begin(); i.have_op(); ) {
    // 先取操作码和对象索引，再依操作类型读取名称、值或键集合。
    const auto* op = i.decode_op();
    switch (op->op) {
    case Transaction::OP_SETATTR: {
      // 无论是否跟踪该对象，都先顺序读出属性名和二进制值。
      auto name = i.decode_string();
      ceph::bufferlist bl;
      i.decode_bl(bl);
      // 只更新命中的对象，同名属性以事务内最后一次写入为准。
      if (auto attrs = find(i.get_oid(op->oid)); attrs) {
	(*attrs)[std::move(name)] = std::move(bl);
      }
      break;
    }
    case Transaction::OP_SETATTRS: {
      attr_map_t aset;
      // 批量写的载荷是一组名称和值，未跟踪对象也要完整解码。
      i.decode_attrset(aset);
      // 命中后逐键合并，保留本次没有列出的旧属性。
      if (auto attrs = find(i.get_oid(op->oid)); attrs) {
	for (auto& [name, bl] : aset) {
	  // 将解码出的缓冲区交给缓存，临时表随后即可销毁。
	  (*attrs)[name] = std::move(bl);
	}
      }
      break;
    }
    case Transaction::OP_RMATTR: {
      // 单项删除只携带名称，不消耗值缓冲区。
      auto name = i.decode_string();
      if (auto attrs = find(i.get_oid(op->oid)); attrs) {
	// 属性已不存在时擦除不产生额外变更。
	attrs->erase(name);
      }
      break;
    }
    case Transaction::OP_RMATTRS:
      // 清空跟踪表中的全部扩展属性，头部的结果还取决于存储实现。
      if (auto attrs = find(i.get_oid(op->oid)); attrs) {
	attrs->clear();
      }
      // A store that keeps the omap header with the xattrs (SeaStore)
      // removes the omap header too, other stores do not.
      if (auto header = find_header(i.get_oid(op->oid)); header) {
	// 将头部标为未知，对象仍有映射时下次读头部需向存储确认。
	header->reset();
      }
      break;
    case Transaction::OP_REMOVE:
      // 删除对象使旧属性全部失效，同一事务随后重建时从空表开始。
      if (auto attrs = find(i.get_oid(op->oid)); attrs) {
	attrs->clear();
      }
      if (auto header = find_header(i.get_oid(op->oid)); header) {
	// 对象删除后可以确定头部为空，保留已知状态即可。
	header->emplace();
      }
      break;
    case Transaction::OP_CLONE:
      // the destination gets all the xattrs and the omap of the source
      // 仅当目标有缓存时才需要从源对象复制整张属性表。
      if (auto dst = find(i.get_oid(op->dest_oid)); dst) {
	auto src = find(i.get_oid(op->oid));
	// 缺少源表就无法推导目标内容，直接断言以免留下看似有效的旧值。
	ceph_assert(src);
	// 复制源在此操作发生时的状态，覆盖目标独有的旧属性。
	*dst = *src;
      }
      // 目标跟踪头部时，连同源头部的已知或未知状态一起复制。
      if (auto dst = find_header(i.get_oid(op->dest_oid)); dst) {
	if (auto src = find_header(i.get_oid(op->oid)); src) {
	  *dst = *src;
	} else {
	  // 源未跟踪头部时仍能安全失效目标，后续读取再查存储。
	  dst->reset();
	}
      }
      break;
    case Transaction::OP_COLL_MOVE_RENAME:
    case Transaction::OP_TRY_RENAME:
      // only used on temp objects, which have no obc
      // 改名路径不维护缓存迁移，源和目标都必须没有被跟踪的属性表。
      ceph_assert(!find(i.get_oid(op->oid)));
      ceph_assert(!find(i.get_oid(op->dest_oid)));
      break;
    case Transaction::OP_COLL_ADD:
    case Transaction::OP_COLL_REMOVE:
      // these ops have no dest_oid
      // 集合增删只校验唯一的对象索引，避免读取不存在的目标字段。
      ceph_assert(!find(i.get_oid(op->oid)));
      break;
    case Transaction::OP_OMAP_SETHEADER: {
      ceph::bufferlist bl;
      // 即使不缓存头部也要读完它的二进制载荷。
      i.decode_bl(bl);
      if (auto header = find_header(i.get_oid(op->oid)); header) {
	// 用新头部替换旧状态，零长度值也属于已知内容。
	*header = std::move(bl);
      }
      break;
    }
    case Transaction::OP_OMAP_CLEAR:
      // removes the omap header too
      if (auto header = find_header(i.get_oid(op->oid)); header) {
	// 清空整个映射会一并删除头部，可直接缓存空值。
	header->emplace();
      }
      break;
    case Transaction::OP_WRITE:
    case Transaction::OP_COLL_HINT: {
      ceph::bufferlist bl;
      // 数据写入和集合提示都带一个缓冲区，跳过它才能对齐下一项。
      i.decode_bl(bl);
      break;
    }
    case Transaction::OP_OMAP_SETKEYS: {
      ceph::bufferlist bl;
      // 键值更新不改头部，按属性集合格式消费编码数据。
      i.decode_attrset_bl(&bl);
      break;
    }
    case Transaction::OP_OMAP_RMKEYS: {
      ceph::bufferlist bl;
      // 删除指定键只携带键集合，不能按键值对解码。
      i.decode_keyset_bl(&bl);
      break;
    }
    case Transaction::OP_OMAP_RMKEYRANGE:
      // 范围删除依次消耗起止键，二者都不进入属性表。
      std::ignore = i.decode_string();
      std::ignore = i.decode_string();
      break;
    // 这一组操作无需读取额外载荷，也不改变所跟踪的两类缓存。
    case Transaction::OP_NOP:
    case Transaction::OP_CREATE:
    case Transaction::OP_TOUCH:
    case Transaction::OP_TOUCH_TEMP:
    case Transaction::OP_ZERO:
    case Transaction::OP_TRUNCATE:
    case Transaction::OP_CLONERANGE2:
    case Transaction::OP_SETALLOCHINT:
    case Transaction::OP_MKCOLL:
    case Transaction::OP_RMCOLL:
    case Transaction::OP_COLL_SET_BITS:
    case Transaction::OP_SPLIT_COLLECTION2:
    case Transaction::OP_MERGE_COLLECTION:
      // no xattr or omap header change, and no data
      break;
    default:
      // 未识别操作的载荷和副作用都无法推断，终止以免静默污染缓存。
      ceph_abort_msg(
	fmt::format("unexpected op {} in a client transaction",
		    static_cast<unsigned>(op->op)));
    }
  }
}

// 单对象快速路径直接接管已编码的元数据，省去扫描数据写入载荷。
void update_attr_cache_meta(
  attr_map_t& attrs,
  pending_meta_attrs_t&& pending)
{
  // 每次都以新对象信息覆盖内部属性。
  attrs[OI_ATTR] = std::move(pending.oi);
  // 本次未编码快照集时保留原值，缺省不表示删除。
  if (pending.ss) {
    attrs[SS_ATTR] = std::move(*pending.ss);
  }
}

} // namespace crimson::osd
