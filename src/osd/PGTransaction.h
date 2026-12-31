// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef PGTRANSACTION_H
#define PGTRANSACTION_H

#include <map>
#include <memory>
#include <optional>
#include <variant>

#include "common/hobject.h"
#ifndef WITH_CRIMSON
#include "osd/osd_internal_types.h"
#else
#include "crimson/osd/object_context.h"
typedef crimson::osd::ObjectContextRef ObjectContextRef;
#endif
#include "common/interval_map.h"
#include "common/inline_variant.h"

// 主 PG 每次重入 execute_ctx 都重新汇总对象变更，提交时另传版本、请求标识和完成回调。
/**
 * This class represents transactions which can be submitted to
 * a PGBackend.  For expediency, there are some constraints on
 * the operations submitted:
 * 1) Rename sources may only be referenced prior to the rename
 *    operation to the destination.
 * 2) The graph formed by edges of source->destination for clones
 *    (Create) and Renames must be acyclic.
 * 3) clone_range sources must not be modified by the same
 *    transaction
 */
class PGTransaction {
public:
  // 按对象标识保留上下文引用供后端查找，持有引用本身不代表已取得对象读写锁。
  std::map<hobject_t, ObjectContextRef> obc_map;

  // 同一目标的多次操作折叠为一份变更，后端按初始化、元数据和数据区间等信息生成存储事务。
  class ObjectOperation {
  public:
    // 初始化方式决定后续修改以哪份对象内容为起点。
    struct Init
    {
      // 不生成初始化动作，是否仅删除由 delete_first 决定。
      struct None {};
      // 从空对象开始，后续写入无需继承旧内容。
      struct Create {};
      // 先复制整个源对象，再应用目标自己的变更。
      struct Clone {
	// 快照写时复制可在这里记录尚未被本次写入修改的头对象。
	hobject_t source;
      };
      // 将临时对象移到正式目标名下，源名随之消失。
      struct Rename {
	// 保存后端执行移动时仍需使用的临时对象标识。
	hobject_t source; // must be temp object
      };
    };
    // 每个目标至多选一种初始化方式，因此整对象依赖至多有一个来源。
    using InitType = std::variant<
      Init::None,
      Init::Create,
      Init::Clone,
      Init::Rename>;

    // 默认沿用原对象，单独写属性或数据无需显式创建。
    InitType init_type = Init::None();
    // 独立记录是否先移除旧目标，后续重建仍须保留此标记。
    bool delete_first = false;

    /**
     * is_none() && is_delete() indicates that we are deleting an
     * object which already exists and not recreating it. delete_first means
     * that the transaction logically removes the object.

     * There are really 4 cases:

     * 1) We are modifying an existing object (is_none() &&
     *    !is_delete())
     *    a) If it's an append, we just write into the log entry the old size
     *    b) If it's an actual overwrite, we save the old versions of the
     *       extents being overwritten and write those offsets into the log
     *       entry
     * 2) We are removing and then recreating an object (!is_none() && is_delete())
     *    -- stash
     * 3) We are removing an object (is_none() && is_delete()) -- stash
     * 4) We are creating an object (!is_none() && !is_delete()) -- create (no
     *    stash)
     *
     * Create, Clone, Rename are the three ways we can recreate it.
     * ECBackend transaction planning needs this context
     * to figure out how to perform the transaction.
     */
    // 后端判断是否要先处理旧对象时用此值，覆盖纯删除和删除后重建两种情况。
    bool deletes_first() const {
      return delete_first;
    }
    // 只有删除且未重建才是纯删除，与下方 is_none() 互斥。
    bool is_delete() const {
      return std::holds_alternative<Init::None>(init_type) && delete_first;
    }
    // 未指定初始化且未删除仍可含写入，不能据此判定事务为空。
    bool is_none() const {
      return std::holds_alternative<Init::None>(init_type) && !delete_first;
    }
    // 只看目标是否有新的内容起点，旧目标被删后重建也返回真。
    bool is_fresh_object() const {
      return !std::holds_alternative<Init::None>(init_type);
    }
    // 重命名会消耗临时源，后续删除不能按普通新建来抵消。
    bool is_rename() const {
      return std::holds_alternative<Init::Rename>(init_type);
    }
    // 查询整对象依赖时可省略输出指针，只有克隆和重命名会返回源标识。
    bool has_source(hobject_t *source = nullptr) const {
      // 按初始化方式建边，区间克隆不参与这张依赖图。
      return match(
	init_type,
	[&](const Init::Clone &op) -> bool {
	  // 仅查询有无依赖时跳过源标识复制。
	  if (source)
	    *source = op.source;
	  return true;
	},
	[&](const Init::Rename &op) -> bool {
	  // 需要建图时返回移动前的临时名称。
	  if (source)
	    *source = op.source;
	  return true;
	},
	// 原地修改和从空对象创建都不依赖另一个对象。
	[&](const Init::None &) -> bool { return false; },
	[&](const Init::Create &) -> bool { return false; });
    }

    // 清空标记先于后续键更新生效，允许同一事务清空后再填入新键。
    bool clear_omap = false;

    /**
     * truncate
     * <lowest, last> ?
     *
     * truncate is represented as a pair because in the event of
     * multiple truncates within a single transaction we need to
     * remember the lowest truncate and the final object size
     * (the last truncate).  We also adjust the buffers map
     * to account for truncates overriding previous writes */
    // 两个值以字节计，先缩到最低点再扩到末次截断位置，后续写仍可延长对象。
    std::optional<std::pair<uint64_t, uint64_t> > truncate = std::nullopt;

    // 每个扩展属性只保留末次操作，缺值表示删除，有值但长度为零表示写入空值。
    std::map<std::string, std::optional<ceph::buffer::list> > attr_updates;

    // 键写入、按键删除和范围删除可能重叠，按调用顺序保留操作类型和编码参数。
    std::vector<std::pair<OmapUpdateType, ceph::buffer::list> > omap_updates;

    // 缺值表示没有待设置的表头，清空旧表头由清空标记表达。
    std::optional<ceph::buffer::list> omap_header;

    /// (old, new) -- only valid with no truncate or buffer updates
    // 纠删码后端可将旧快照集合记入回滚描述，并把新集合编码到日志项。
    std::optional<std::pair<std::set<snapid_t>, std::set<snapid_t>>> updated_snaps;

    // 汇集交给存储层的分配提示，不据此改变对象长度。
    struct alloc_hint_t {
      // 预计整个对象的字节数。
      uint64_t expected_object_size;
      // 预计单次写入的字节数。
      uint64_t expected_write_size;
      // 随大小提示传递的分配策略标志。
      uint32_t flags;
    };
    // 未设置时后端无需发出分配提示。
    std::optional<alloc_hint_t> alloc_hint;

    // 每个目标字节区间只保留最后生效的一种数据操作。
    struct BufferUpdate {
      // 普通写携带实际数据及其访问提示。
      struct Write {
	// 缓冲链的总字节数必须与目标区间长度一致。
	ceph::buffer::list buffer;
	// 切分后各段沿用原访问提示，提示不同的相邻写不能合并。
	uint32_t fadvise_flags;
      };
      // 置零只描述范围，无需在事务中存放等长的零缓冲。
      struct Zero {
	// 此段连续置零的字节数。
	uint64_t len;
      };
      // 区间克隆记录数据来源，目标起点由外层区间表保存。
      struct CloneRange {
	// 调用方须保证同一事务不修改这个源对象。
	hobject_t from;
	// 从源对象开头算起的字节偏移，切分时随保留片段移动。
	uint64_t offset;
	// 从源复制到目标的字节数。
	uint64_t len;
      };
    };
    // 后端按区间所持的具体类型选择写入、置零或克隆。
    using BufferUpdateType = std::variant<
      BufferUpdate::Write,
      BufferUpdate::Zero,
      BufferUpdate::CloneRange>;

  private:
    // 为区间表提供覆盖时的残段切分和相邻区间的合并规则。
    struct SplitMerger {
      // 从原更新内的相对字节偏移 offset 开始保留 len 字节。
      BufferUpdateType split(
	uint64_t offset,
	uint64_t len,
	const BufferUpdateType &bu) const {
	// 覆盖或截断只留下原区间的一部分时，载荷也必须同步裁剪。
	return match(
	  bu,
	  [&](const BufferUpdate::Write &w) -> BufferUpdateType {
	    ceph::buffer::list bl;
	    // 按段内偏移截取原写入数据，不能直接使用对象的绝对偏移。
	    bl.substr_of(w.buffer, offset, len);
	    // 保留原提示供后续相邻写合并时比较。
	    return BufferUpdate::Write{bl, w.fadvise_flags};
	  },
	  [&](const BufferUpdate::Zero &) -> BufferUpdateType {
	    // 置零内容处处相同，残段只需更新长度。
	    return BufferUpdate::Zero{len};
	  },
	  [&](const BufferUpdate::CloneRange &c) -> BufferUpdateType {
	    // 保留片段跳过多少字节，源读取偏移就要增加多少字节。
	    return BufferUpdate::CloneRange{c.from, c.offset + offset, len};
	  });
      }
      // 区间表插入时用载荷长度核对目标区间的字节数。
      uint64_t length(
	const BufferUpdateType &left) const {
	return match(
	  left,
	  [&](const BufferUpdate::Write &w) -> uint64_t {
	    // 普通写以缓冲链实际长度为准。
	    return w.buffer.length();
	  },
	  [&](const BufferUpdate::Zero &z) -> uint64_t {
	    // 置零没有数据缓冲，直接使用记录的字节数。
	    return z.len;
	  },
	  [&](const BufferUpdate::CloneRange &c) -> uint64_t {
	    // 克隆的源读取长度也就是目标覆盖长度。
	    return c.len;
	  });
      }
      // 区间表已检查左右相邻，这里只判断两段操作能否由一个载荷表达。
      bool can_merge(
	const BufferUpdateType &left,
	const BufferUpdateType &right) const {
	return match(
	  left,
	  [&](const BufferUpdate::Write &w) -> bool {
	    // 先确认右侧也是普通写，才可读取它的访问提示。
	    auto r = std::get_if<BufferUpdate::Write>(&right);
	    // 合并后只能传一组提示，任一标志不同都要分开。
	    return r != nullptr && (w.fadvise_flags == r->fadvise_flags);
	  },
	  [&](const BufferUpdate::Zero &) -> bool {
	    // 连续的两段置零可以直接延长为一段。
	    return std::holds_alternative<BufferUpdate::Zero>(right);
	  },
	  [&](const BufferUpdate::CloneRange &c) -> bool {
	    // 即使来自同一对象，当前策略也不合并区间克隆。
	    return false;
	  });
      }
      // 仅对通过相邻性和兼容性检查的两段按目标偏移顺序合并。
      BufferUpdateType merge(
	BufferUpdateType &&left,
	BufferUpdateType &&right) const {
	return match(
	  left,
	  [&](const BufferUpdate::Write &w) -> BufferUpdateType {
	    auto r = std::get_if<BufferUpdate::Write>(&right);
	    // 再次断言类型和提示一致，防止错误调用丢失右段提示。
	    ceph_assert(r && w.fadvise_flags == r->fadvise_flags);
	    // 以低偏移段为起点，再接上高偏移段的缓冲链。
	    ceph::buffer::list bl = w.buffer;
	    bl.append(r->buffer);
	    // 合并后的整段共用原访问提示。
	    return BufferUpdate::Write{bl, w.fadvise_flags};
	  },
	  [&](const BufferUpdate::Zero &z) -> BufferUpdateType {
	    auto r = std::get_if<BufferUpdate::Zero>(&right);
	    // 只有另一段也是置零时才能相加长度。
	    ceph_assert(r != nullptr);
	    // 相邻区间没有重叠，合并后的字节数为两段之和。
	    return BufferUpdate::Zero{z.len + r->len};
	  },
	  [&](const BufferUpdate::CloneRange &c) -> BufferUpdateType {
	    // 走到这里说明调用方违反合并前提，直接终止进程。
	    ceph_abort_msg("violates can_merge condition");
	    return left;
	  });
      }
    };
  public:
    // 以目标对象内的字节偏移索引互不重叠的更新区间。
    using buffer_update_type = interval_map<
      uint64_t, BufferUpdateType, SplitMerger>;
    // 插入新区间会裁掉旧操作的重叠部分，再尝试合并兼容的相邻段。
    buffer_update_type buffer_updates;

    // 外层事务负责协调单个对象的各类更新。
    friend class PGTransaction;
  };
  // 按目标对象收集变更，键的排序不能替代克隆和重命名的依赖顺序。
  std::map<hobject_t, ObjectOperation> op_map;
private:
  // 普通修改统一检查目标是否仍处于纯删除状态。
  ObjectOperation &get_object_op_for_modify(const hobject_t &hoid) {
    // 首次访问按默认原地修改状态建项，后续访问复用同一项。
    auto &op = op_map[hoid];
    // 删除后须先明确重建方式，不能直接追加普通修改。
    ceph_assert(!op.is_delete());
    return op;
  }
  // 快照集合更新走此入口，允许取得已有的纯删除项。
  ObjectOperation &get_object_op(const hobject_t &hoid) {
    // 缺项时也会登记对象，使仅含快照变更的目标参与遍历。
    return op_map[hoid];
  }
public:
  // 提交前保存后端需要访问的对象上下文。
  void add_obc(
    ObjectContextRef obc) {
    // 空引用无法提供对象标识，属于调用约定错误。
    ceph_assert(obc);
    // 以对象信息中的完整标识为键，同一对象再次登记会替换旧引用。
    obc_map[obc->obs.oi.soid] = obc;
  }
  // 为目标登记空对象初始化，保留可能已有的先删标记。
  /// Sets up state for new object
  void create(
    const hobject_t &hoid
    ) {
    auto &op = op_map[hoid];
    // 只允许尚无初始化方式的目标，避免覆盖已有克隆或移动来源。
    ceph_assert(op.is_none() || op.is_delete());
    // 仅更换初始化方式，先删再建仍会让后端先移除旧目标。
    op.init_type = ObjectOperation::Init::Create();
  }

  // 登记整对象克隆，遍历时先让目标取得源对象的旧内容。
  /// Sets up state for target cloned from source
  void clone(
    const hobject_t &target,       ///< [in] obj to clone to
    const hobject_t &source        ///< [in] obj to clone from
    ) {
    // 变更记在目标名下，源对象可独立登记稍后执行的修改。
    auto &op = op_map[target];
    // 重复指定初始化方式会使目标来源不明确。
    ceph_assert(op.is_none() || op.is_delete());
    // 保存源标识，实际复制由后端生成的存储操作完成。
    op.init_type = ObjectOperation::Init::Clone{source};
  }

  // 把临时对象上已累积的变更归到正式目标，之后不得再引用源名。
  /// Sets up state for target renamed from source
  void rename(
    const hobject_t &target,       ///< [in] to, must not exist, be non-temp
    const hobject_t &source        ///< [in] source (must be a temp object)
    ) {
    // 移动方向限定为临时源到非临时目标。
    ceph_assert(source.is_temp());
    ceph_assert(!target.is_temp());
    auto &op = op_map[target];
    // 目标尚不能有其他初始化动作，此处没有查询磁盘上的存在性。
    ceph_assert(op.is_none() || op.is_delete());

    // 暂存旧目标的删除要求，避免复制源变更时被覆盖。
    bool del_first = op.is_delete();
    // 临时源可能在此前的事务中已写好，本次未必有源条目。
    auto iter = op_map.find(source);
    if (iter != op_map.end()) {
      // 将本次对临时源的写入和元数据修改一并带到目标。
      op = iter->second;
      // 移除源条目，避免后端再次以旧名执行这些修改。
      op_map.erase(iter);
      // 恢复目标自己的删除要求，不能继承源的删除标记。
      op.delete_first = del_first;
    }

    // 即使没有源条目也要登记移动，后端仍需按源名找到临时对象。
    op.init_type = ObjectOperation::Init::Rename{source};
  }

  // 依据是否已指定初始化方式，决定保留删除动作还是撤销整项。
  /// Remove -- must not be called on rename target
  void remove(
    const hobject_t &hoid          ///< [in] obj to remove
    ) {
    // 纯删除不能重复登记。
    auto &op = get_object_op_for_modify(hoid);
    // 没有新初始化时，删除会取代本次对原对象的普通修改。
    if (!op.is_fresh_object()) {
      // 重置整项会丢失快照变更，因此要求此时尚未登记快照集合。
      ceph_assert(!op.updated_snaps);
      // 丢弃旧数据区间、属性和其他已被删除覆盖的变更。
      op = ObjectOperation();
      // 保留删除意图，使随后创建能表达先删再建。
      op.delete_first = true;
    } else {
      // 撤销重命名目标还会影响临时源的去向，此接口禁止该组合。
      ceph_assert(!op.is_rename());
      // 此分支直接擦除整项，即使原先带有先删标记也不会单独留下删除操作。
      op_map.erase(hoid); // make it a noop if it's a fresh object
    }
  }

  // 保存快照集合变更的前后状态，供支持回滚的后端分别使用。
  void update_snaps(
    const hobject_t &hoid,         ///< [in] object for snaps
    std::set<snapid_t> &&old_snaps,///< [in] old snaps value
    std::set<snapid_t> &&new_snaps ///< [in] new snaps value
    ) {
    // 允许在删除项上记录快照变化，保留回滚所需的旧集合。
    auto &op = get_object_op(hoid);
    // 每个对象只接受一对集合，重复登记会覆盖原始状态。
    ceph_assert(!op.updated_snaps);
    // 快照集合变更不得和数据区间更新或截断混用。
    ceph_assert(op.buffer_updates.empty());
    ceph_assert(!op.truncate);
    // 将两组集合移入事务，先旧后新的顺序与后端读取顺序一致。
    op.updated_snaps = make_pair(
      std::move(old_snaps),
      std::move(new_snaps));
  }

  // 以清空为新的起点，之后登记的表头和键操作仍然有效。
  /// Clears, truncates
  void omap_clear(
    const hobject_t &hoid          ///< [in] object to clear omap
    ) {
    // 需要可修改的对象，纯删除项不能再操作键表。
    auto &op = get_object_op_for_modify(hoid);
    // 即使没有新键也要让后端清除已有键表。
    op.clear_omap = true;
    // 清空之前排队的插入和删除都已失效。
    op.omap_updates.clear();
    // 同时撤销之前待设置的表头。
    op.omap_header = std::nullopt;
  }
  // 按新的字节长度裁剪待写数据，并保留本次事务中最短和最后的截断位置。
  void truncate(
    const hobject_t &hoid,         ///< [in] object
    uint64_t off                   ///< [in] offset to truncate to
    ) {
    // 取得可修改项，后续裁剪只作用于这个目标。
    auto &op = get_object_op_for_modify(hoid);
    // 已登记快照集合变化时禁止再截断对象。
    ceph_assert(!op.updated_snaps);
    // 从 off 擦到可表示的区间末端，跨界写只保留前缀，用减法避免终点溢出。
    op.buffer_updates.erase(
      off,
      std::numeric_limits<uint64_t>::max() - off);
    // 首次截断或进一步缩短时，最低点和末次位置都变为 off。
    if (!op.truncate || off < op.truncate->first) {
      op.truncate = std::pair<uint64_t, uint64_t>(off, off);
    } else {
      // 再扩长时仍要先截到最低点，防止原有尾部数据重新出现。
      op.truncate->second = off;
    }
  }

  // 批量设置扩展属性，每个名称独立覆盖此前的写入或删除。
  /// Attr ops
  void setattrs(
    const hobject_t &hoid,         ///< [in] object to write
    std::map<std::string, ceph::buffer::list, std::less<>> &attrs ///< [in] attrs, may be cleared
    ) {
    // 在可修改的目标上汇总这一批属性。
    auto &op = get_object_op_for_modify(hoid);
    // 逐个处理传入的键，未列出的属性保持原有安排。
    for (auto &[key, val]: attrs) {
      // 取得该名称的最终操作记录，缺项时新建。
      auto& d = op.attr_updates[key];
      d = val;
      // 把事务中的属性值重建为连续缓冲，空值仍表示设置属性。
      d->rebuild();
    }
  }
  // 设置单个扩展属性，与批量设置共用按名称覆盖的规则。
  void setattr(
    const hobject_t &hoid,         ///< [in] object to write
    const std::string &attrname,        ///< [in] attr to write
    ceph::buffer::list &bl                 ///< [in] val to write, may be claimed
    ) {
    // 先排除纯删除目标，再定位此属性的待执行操作。
    auto &op = get_object_op_for_modify(hoid);
    auto& d = op.attr_updates[attrname];
    // 写入有值状态可以抵消此前同名的删除。
    d = bl;
    // 重建事务副本的缓冲链，使非空属性值连续存放。
    d->rebuild();
  }
  // 登记删除扩展属性，保留键名供后端发出删除操作。
  void rmattr(
    const hobject_t &hoid,         ///< [in] object to write
    const std::string &attrname         ///< [in] attr to remove
    ) {
    // 删除属性也要求对象尚可修改。
    auto &op = get_object_op_for_modify(hoid);
    // 用缺值覆盖此前设置，直接删除映射项会丢失删除意图。
    op.attr_updates[attrname] = std::nullopt;
  }

  // 为目标记录存储分配提示，调用方负责满足对象存在的前提。
  /// set alloc hint
  void set_alloc_hint(
    const hobject_t &hoid,         ///< [in] object (must exist)
    uint64_t expected_object_size, ///< [in]
    uint64_t expected_write_size,
    uint32_t flags
    ) {
    // 此处只检查事务内的删除状态，不查询存储层。
    auto &op = get_object_op_for_modify(hoid);
    // 后一次提示整体替换前一次的预计对象大小、写入大小和标志。
    op.alloc_hint = ObjectOperation::alloc_hint_t{
      expected_object_size, expected_write_size, flags};
  }

  // 把普通写折叠到目标字节区间，访问提示默认置零。
  /// Buffer updates
  void write(
    const hobject_t &hoid,         ///< [in] object to write
    uint64_t off,                  ///< [in] off at which to write
    uint64_t len,                  ///< [in] len to write from bl
    ceph::buffer::list &bl,                ///< [in] bl to write will be claimed to len
    uint32_t fadvise_flags = 0     ///< [in] fadvise hint
    ) {
    // 复用该目标已有的区间表，拒绝向纯删除项写数据。
    auto &op = get_object_op_for_modify(hoid);
    // 快照集合单独更新时不能再登记数据写入。
    ceph_assert(!op.updated_snaps);
    // 区间表只接受非空区间，零长度请求须由上层另行处理。
    ceph_assert(len > 0);
    // 要求载荷恰好覆盖整个区间，不会只取缓冲链前 len 字节。
    ceph_assert(len == bl.length());
    // 按目标偏移插入数据和提示，重叠旧写仅保留未覆盖部分。
    op.buffer_updates.insert(
      off,
      len,
      ObjectOperation::BufferUpdate::Write{bl, fadvise_flags});
  }
  // 将源对象从 fromoff 开始的 len 字节映射到目标的 tooff 处。
  void clone_range(
    const hobject_t &from,         ///< [in] from
    const hobject_t &to,           ///< [in] to
    uint64_t fromoff,              ///< [in] offset
    uint64_t len,                  ///< [in] len
    uint64_t tooff                 ///< [in] offset
    ) {
    // 只登记目标变更，源在同一事务内保持不变由调用方保证。
    auto &op = get_object_op_for_modify(to);
    // 区间克隆属于数据更新，同样排斥快照集合变更。
    ceph_assert(!op.updated_snaps);
    // 外层按目标偏移处理覆盖，载荷保留源偏移供后端读取。
    op.buffer_updates.insert(
      tooff,
      len,
      ObjectOperation::BufferUpdate::CloneRange{from, fromoff, len});
  }
  // 把目标从 off 起的 len 字节标为置零，长度须满足区间表的非零要求。
  void zero(
    const hobject_t &hoid,         ///< [in] object
    uint64_t off,                  ///< [in] offset to start zeroing at
    uint64_t len                   ///< [in] amount to zero
    ) {
    // 置零也要检查目标没有被单独删除。
    auto &op = get_object_op_for_modify(hoid);
    // 禁止与仅更新快照集合的操作混用。
    ceph_assert(!op.updated_snaps);
    // 以置零段取代重叠数据，相邻置零段可合并。
    op.buffer_updates.insert(
      off,
      len,
      ObjectOperation::BufferUpdate::Zero{len});
  }

  // 接收已编码的键值映射，保留这批设置在键操作序列中的位置。
  /// Omap updates
  void omap_setkeys(
    const hobject_t &hoid,         ///< [in] object to write
    ceph::buffer::list &keys_bl            ///< [in] encoded map<string, ceph::buffer::list>
    ) {
    // 先确认目标仍允许更新键表。
    auto &op = get_object_op_for_modify(hoid);
    // 追加插入操作，后来的按键或范围删除仍可覆盖它。
    op.omap_updates.emplace_back(
      std::make_pair(
	OmapUpdateType::Insert,
	keys_bl));
  }
  // 将内存中的键值映射转换为后端接收的编码形式。
  void omap_setkeys(
    const hobject_t &hoid,         ///< [in] object to write
    std::map<std::string, ceph::buffer::list> &keys  ///< [in] omap keys, may be cleared
    ) {
    using ceph::encode;
    ceph::buffer::list bl;
    // 一次编码整批键值，保留每个键对应的二进制值。
    encode(keys, bl);
    // 复用已编码入口，统一记录插入与删除的先后顺序。
    omap_setkeys(hoid, bl);
  }
  // 登记按键删除，参数只编码键名集合。
  void omap_rmkeys(
    const hobject_t &hoid,         ///< [in] object to write
    ceph::buffer::list &keys_bl            ///< [in] encode set<string>
    ) {
    // 纯删除目标不能再追加键操作。
    auto &op = get_object_op_for_modify(hoid);
    // 删除排在此前的插入之后，后续插入仍能恢复同名键。
    op.omap_updates.emplace_back(
      std::make_pair(
	OmapUpdateType::Remove,
	keys_bl));
  }
  // 将待删除的键名集合打包为一条键表操作。
  void omap_rmkeys(
    const hobject_t &hoid,         ///< [in] object to write
    std::set<std::string> &keys              ///< [in] omap keys, may be cleared
    ) {
    using ceph::encode;
    ceph::buffer::list bl;
    // 编码集合本身，无需为每个键构造空值。
    encode(keys, bl);
    // 交给已编码入口追加删除记录。
    omap_rmkeys(hoid, bl);
  }
  // 保存已编码的范围删除，后端按起止键解释这段载荷。
  void omap_rmkeyrange(
    const hobject_t &hoid,         ///< [in] object to write
    ceph::buffer::list &range_bl           ///< [in] encode string[2]
    ) {
    // 在可修改的对象上登记范围操作。
    auto &op = get_object_op_for_modify(hoid);
    // 保留范围删除和逐键更新的相对顺序，避免误删随后写入的键。
    op.omap_updates.emplace_back(
      std::make_pair(
	OmapUpdateType::RemoveRange,
	range_bl));
  }
  // 构造左闭右开的删除范围，结束键本身保留。
  void omap_rmkeyrange(
    const hobject_t &hoid,         ///< [in] object to write
    std::string& key_begin,        ///< [in] first key in range
    std::string& key_end           ///< [in] first key past range, range is [first,last)
    ) {
    ceph::buffer::list bl;
    // 按起点、终点顺序连续编码两个字符串，供后端顺序解码。
    ::encode(key_begin, bl);
    ::encode(key_end, bl);
    // 将两个边界作为同一条范围删除入列。
    omap_rmkeyrange(hoid, bl);
  }
  // 单独登记键表头，以最后一次设置为准。
  void omap_setheader(
    const hobject_t &hoid,         ///< [in] object to write
    ceph::buffer::list &header             ///< [in] header
    ) {
    // 设置表头与更新键一样要求目标仍可修改。
    auto &op = get_object_op_for_modify(hoid);
    // 即使表头长度为零也保留设置动作，后续清空才会撤销它。
    op.omap_header = header;
  }

  // 仅按目标条目判断是否为空，单独保留上下文引用不算变更。
  bool empty() const {
    return op_map.empty();
  }

  // 统计折叠后所有数据区间的逻辑字节数，不含元数据和副本放大。
  uint64_t get_bytes_written() const {
    uint64_t ret = 0;
    // 分别累计每个目标，跨对象的相同偏移各自计数。
    for (auto &&i: op_map) {
      // 同一目标的区间已消除重叠，覆盖部分只计一次。
      for (auto &&j: i.second.buffer_updates) {
	// 普通写、置零和区间克隆均按目标长度计入。
	ret += j.get_len();
      }
    }
    return ret;
  }

  // 为无需实际写数据的操作保留目标条目，使事务仍能被上层识别为非空。
  void nop(
    const hobject_t &hoid ///< [in] obj to which we are doing nothing
    ) {
    // 取项即可完成登记，已有修改保持不变，纯删除项仍会触发断言。
    get_object_op_for_modify(hoid);
  }

  void dump(ceph::Formatter *f) const {
    f->open_array_section("ops");
    int op_num = 0;
    for (const auto &[hoid, op] : op_map) {
      f->open_object_section("op");
      f->dump_int("op_num", op_num);
      f->dump_stream("object") << hoid;

      // Dump init_type
      match(
        op.init_type,
        [&](const ObjectOperation::Init::None &) {
          if (op.delete_first) {
            f->dump_string("init_type", "delete");
          } else {
            f->dump_string("init_type", "none");
          }
        },
        [&](const ObjectOperation::Init::Create &) {
          f->dump_string("init_type", "create");
        },
        [&](const ObjectOperation::Init::Clone &c) {
          f->dump_string("init_type", "clone");
          f->dump_stream("clone_source") << c.source;
        },
        [&](const ObjectOperation::Init::Rename &r) {
          f->dump_string("init_type", "rename");
          f->dump_stream("rename_source") << r.source;
        });

      f->dump_bool("delete_first", op.delete_first);

      // Dump clear_omap
      if (op.clear_omap) {
        f->dump_bool("clear_omap", true);
      }

      // Dump truncate
      if (op.truncate) {
        f->open_object_section("truncate");
        f->dump_unsigned("lowest", op.truncate->first);
        f->dump_unsigned("final_size", op.truncate->second);
        f->close_section();
      }

      // Dump attr_updates
      if (!op.attr_updates.empty()) {
        f->open_object_section("attr_updates");
        for (const auto &[key, val] : op.attr_updates) {
          if (val) {
            f->dump_unsigned(key.c_str(), val->length());
          } else {
            f->dump_string(key.c_str(), "remove");
          }
        }
        f->close_section();
      }

      // Dump omap_updates
      if (!op.omap_updates.empty()) {
        f->open_array_section("omap_updates");
        for (const auto &[type, bl] : op.omap_updates) {
          f->open_object_section("omap_update");
          switch (type) {
            case OmapUpdateType::Remove:
              f->dump_string("type", "remove");
              break;
            case OmapUpdateType::Insert:
              f->dump_string("type", "insert");
              break;
            case OmapUpdateType::RemoveRange:
              f->dump_string("type", "remove_range");
              break;
          }
          f->dump_unsigned("data_length", bl.length());
          f->close_section();
        }
        f->close_section();
      }

      // Dump omap_header
      if (op.omap_header) {
        f->dump_unsigned("omap_header_length", op.omap_header->length());
      }

      // Dump updated_snaps
      if (op.updated_snaps) {
        f->open_object_section("updated_snaps");
        f->open_array_section("old_snaps");
        for (const auto &snap : op.updated_snaps->first) {
          f->dump_unsigned("snap", snap);
        }
        f->close_section();
        f->open_array_section("new_snaps");
        for (const auto &snap : op.updated_snaps->second) {
          f->dump_unsigned("snap", snap);
        }
        f->close_section();
        f->close_section();
      }

      // Dump alloc_hint
      if (op.alloc_hint) {
        f->open_object_section("alloc_hint");
        f->dump_unsigned("expected_object_size", op.alloc_hint->expected_object_size);
        f->dump_unsigned("expected_write_size", op.alloc_hint->expected_write_size);
        f->dump_unsigned("flags", op.alloc_hint->flags);
        f->close_section();
      }

      // Dump buffer_updates
      if (!op.buffer_updates.empty()) {
        f->open_array_section("buffer_updates");
        for (const auto &it : op.buffer_updates) {
          f->open_object_section("buffer_update");
          f->dump_unsigned("offset", it.get_off());
          f->dump_unsigned("length", it.get_len());
          const auto &update = it.get_val();
          match(
            update,
            [&](const ObjectOperation::BufferUpdate::Write &w) {
              f->dump_string("type", "write");
              f->dump_unsigned("buffer_length", w.buffer.length());
              f->dump_unsigned("fadvise_flags", w.fadvise_flags);
            },
            [&](const ObjectOperation::BufferUpdate::Zero &z) {
              f->dump_string("type", "zero");
              f->dump_unsigned("zero_length", z.len);
            },
            [&](const ObjectOperation::BufferUpdate::CloneRange &c) {
              f->dump_string("type", "clone_range");
              f->dump_stream("from") << c.from;
              f->dump_unsigned("from_offset", c.offset);
              f->dump_unsigned("clone_length", c.len);
            });
          f->close_section();
        }
        f->close_section();
      }

      f->close_section();
      op_num++;
    }
    f->close_section();
  }

  friend inline std::ostream& operator<<(std::ostream& out, const PGTransaction& t) {
    Formatter *f = Formatter::create("json");
    t.dump(f);
    f->flush(out);
    delete f;
    return out;
  }

  /* Calls t() on all pair<hobject_t, ObjectOperation> & such that clone/rename
   * sinks are always called before clone sources
   *
   * TODO: add a fast path for the single object case and possibly the single
   * object clone from source case (make_writeable made a clone).
   *
   * This structure only requires that the source->sink graph be acyclic.
   * This is much more general than is actually required by PrimaryLogPG.
   * Only 4 flavors of multi-object transactions actually happen:
   * 1) rename temp -> object for copyfrom
   * 2) clone head -> clone, modify head for make_writeable on normal head write
   * 3) clone clone -> head for rollback
   * 4) 2 + 3
   *
   * We can bypass the below logic for single object transactions trivially
   * (including case 1 above since temp doesn't show up again).
   * For 2-3, we could add something ad-hoc to ensure that they happen in the
   * right order, but it actually seems easier to just do the graph construction.
   */
  // 在整对象依赖无环的前提下先回调目标再回调源，使克隆先取得修改前的内容。
  template <typename T>
  void safe_create_traverse(T &&t) {
    // 从每个源指向所有依赖它的目标，一个目标最多有一个初始化来源。
    std::map<hobject_t, std::list<hobject_t>> dgraph;
    // 栈顶是下一步要检查的节点，展开时把子节点插到父节点前面。
    std::list<hobject_t> stack;

    // Populate stack with roots, dgraph with edges
    // 每个待修改对象按初始化来源决定是挂到源下还是直接作为根。
    for (auto &&opair: op_map) {
      hobject_t source;
      // 只有整对象克隆和重命名需要先处理目标再处理源。
      if (opair.second.has_source(&source)) {
	// 同一源可供多个目标使用，共享一份子节点列表。
	auto &l = dgraph[source];
	// 没有自身操作的源不会在外层循环出现，仅在首次遇到时补作根。
	if (l.empty() && !op_map.count(source)) {
	  /* Source oids not in op_map need to be added as roots
	   * (but only once!) */
	  // 这个根只负责引出目标，遍历到它时无需生成存储操作。
	  stack.push_back(source);
	}
	// 记录源到目标的边，源自身的修改必须等这些目标处理完。
	l.push_back(opair.first);
      } else {
	// 无初始化来源的对象直接入栈，它仍可能是其他对象的源。
	stack.push_back(opair.first);
      }
    }

    /* Why don't we need to worry about accessing the same node
     * twice?  dgraph nodes always have in-degree at most 1 because
     * the inverse graph nodes (source->dest) can have out-degree
     * at most 1 (only one possible source).  We do a post-order
     * depth-first traversal here to ensure we call f on children
     * before parents.
     */
    // 每轮展开一个有子节点的源，或处理并弹出一个已无待展开依赖的节点。
    while (!stack.empty()) {
      // 引用栈顶节点，若有子树则展开后还要回到它。
      hobject_t &cur = stack.front();
      auto diter = dgraph.find(cur);
      // 没有出边表示原本就是叶子，或其所有目标均已先行处理。
      if (diter == dgraph.end()) {
	/* Leaf: pop and call t() */
	// 仅查找实际操作，避免为只读源隐式创建空条目。
	auto opiter = op_map.find(cur);
	// 跳过建图时补入但不在事务中的源。
	if (opiter != op_map.end())
	  // 将原映射项交给后端，目标的存储操作由此排在源修改之前。
	  t(*opiter);
	// 当前节点无需再次访问，转向下一个兄弟或父节点。
	stack.pop_front();
      } else {
	/* Internal node: push children onto stack, remove edge,
	 * recurse.  When this node is encountered again, it'll
	 * be a leaf */
	// 有出边的源至少应有一个尚待展开的目标。
	ceph_assert(!diter->second.empty());
	// 把所有直接目标移到栈顶，当前源留在这些目标之后等待回访。
	stack.splice(stack.begin(), diter->second);
	// 删除已展开的边，回访时源就能按叶子处理。
	dgraph.erase(diter);
      }
    }
  }
};
// 操作上下文独占待提交的事务，issue_repop 将所有权移交后端，提交完成由回调另行通知。
using PGTransactionUPtr = std::unique_ptr<PGTransaction>;

#endif
