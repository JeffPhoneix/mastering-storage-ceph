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

#pragma once

#include <map>
#include <list>
#include <vector>
#include <utility>
#include <optional>
#include <boost/intrusive/set.hpp>
#include <boost/intrusive/list.hpp>
#include "include/interval_set.h"
#include "common/interval_map.h"
#include "include/buffer.h"
#include "common/hobject.h"

/**
   ECExtentCacheL

   The main purpose of this cache is to ensure that we can pipeline
   overlapping partial overwrites.

   To that end we need to ensure that an extent pinned for an operation is
   live until that operation completes.  However, a particular extent
   might be pinned by multiple operations (several pipelined writes
   on the same object).

   1) When we complete an operation, we only look at extents owned only
      by that operation.
   2) Per-extent overhead is fixed size.
   2) Per-operation metadata is fixed size.

   This is simple enough to realize with two main structures:
   - extent: contains a pointer to the pin owning it and intrusive list
             pointers to other extents owned by the same pin
   - pin_state: contains the list head for extents owned by it

   This works as long as we only need to remember one "owner" for
   each extent.  To make this work, we'll need to leverage some
   invariants guaranteed by higher layers:

   1) Writes on a particular object must be ordered
   2) A particular object will have outstanding reads or writes, but not
      both (note that you can have a read while a write is committed, but
      not applied).

   Our strategy therefore will be to have whichever in-progress op will
   finish "last" be the owner of a particular extent.  For now, we won't
   cache reads, so 2) simply means that we can assume that reads and
   recovery operations imply no unstable extents on the object in
   question.

   Write: WaitRead -> WaitCommit -> Complete

   Invariant 1) above actually indicates that we can't have writes
   bypassing the WaitRead state while there are writes waiting on
   Reads.  Thus, the set of operations pinning a particular extent
   must always complete in order or arrival.

   This suggests that a particular extent may be in only the following
   states:


   0) Empty (not in the map at all)
   1) Write Pending N
      - Some write with reqid <= N is currently fetching the data for
        this extent
      - The extent must persist until Write reqid N completes
      - All ops pinning this extent are writes in the WaitRead state of
        the Write pipeline (there must be an in progress write, so no
	reads can be in progress).
   2) Write Pinned N:
      - This extent has data corresponding to some reqid M <= N
      - The extent must persist until Write reqid N commits
      - All ops pinning this extent are writes in some Write
        state (all are possible).  Reads are not possible
	in this state (or the others) due to 2).

   All of the above suggests that there are 3 things users can
   ask of the cache corresponding to the 3 Write pipelines
   states.
 */

namespace ECLegacy {
/// If someone wants these types, but not ECExtentCacheL, move to another file
// 区间映射按逻辑字节拆合缓冲链，覆盖其中一段时保留两侧内容。
struct bl_split_merge {
  // 截取相对当前缓冲起点的子区间。
  ceph::buffer::list split(
    uint64_t offset,
    uint64_t length,
    ceph::buffer::list &bl) const {
    ceph::buffer::list out;
    out.substr_of(bl, offset, length);
    return out;
  }
  // 相邻数据即使来自不同缓冲也能拼接。
  bool can_merge(const ceph::buffer::list &left, const ceph::buffer::list &right) const {
    return true;
  }
  // 按低地址在前的顺序接管两段数据。
  ceph::buffer::list merge(ceph::buffer::list &&left, ceph::buffer::list &&right) const {
    ceph::buffer::list bl{std::move(left)};
    bl.claim_append(right);
    return bl;
  }
  // 用缓冲字节数核对映射跨度。
  uint64_t length(const ceph::buffer::list &b) const { return b.length(); }
};
// 读写计划仅用偏移和长度描述逻辑范围。
using extent_set = interval_set<uint64_t>;
// 重建结果还要携带各段对应的数据。
using extent_map = interval_map<uint64_t, ceph::buffer::list, bl_split_merge>;

// 兼容写流水线按完成顺序保留重叠范围，最后使用它的写负责释放。
class ECExtentCacheL {
  // 每个对象独立组织偏移索引。
  struct object_extent_set;
  // 一笔写可跨对象持有多个区间。
  struct pin_state;
private:

  // 同一节点同时参与对象查找和写完成时的回收。
  struct extent {
    // 拆分和删除时据此找回所属对象。
    object_extent_set *parent_extent_set = nullptr;
    // 当前负责回收的写可能晚于填入数据的写。
    pin_state *parent_pin_state = nullptr;
    // 按起点挂入对象内的有序集合。
    boost::intrusive::set_member_hook<> extent_set_member;
    // 按归属挂入写操作的释放链。
    boost::intrusive::list_member_hook<> pin_list_member;

    // 对象内的逻辑字节起点。
    uint64_t offset;
    // 即使尚未取得数据也要记录预留字节数。
    uint64_t length;
    // 未赋值表示已预留但仍在等前序写填充。
    std::optional<ceph::buffer::list> bl;

    // 范围查找可直接使用预留长度。
    uint64_t get_length() const {
      return length;
    }

    // 只有占位节点尚不能为后续写提供旧值。
    bool is_pending() const {
      return bl == std::nullopt;
    }

    // 读取或更新前核实节点仍受写操作保护。
    bool pinned_by_write() const {
      ceph_assert(parent_pin_state);
      return parent_pin_state->is_write();
    }

    // 返回缓存内部的持有序号。
    uint64_t pin_tid() const {
      ceph_assert(parent_pin_state);
      return parent_pin_state->tid;
    }

    // 带数据建段时由缓冲决定跨度。
    extent(uint64_t offset, ceph::buffer::list _bl)
      : offset(offset), length(_bl.length()), bl(_bl) {}

    // 预留空洞时仅记录范围。
    extent(uint64_t offset, uint64_t length)
      : offset(offset), length(length) {}

    // 同一对象内不允许两个节点共用起点。
    bool operator<(const extent &rhs) const {
      return offset < rhs.offset;
    }
  private:
    // can briefly violate the two link invariant, used in unlink() and move()
    // 将释放责任登记到指定写操作。
    void _link_pin_state(pin_state &pin_state);
    // 转交或销毁前先撤销原持有关系。
    void _unlink_pin_state();
  public:
    // 同时退出两个索引后才可删除节点。
    void unlink();
    // 新节点必须同时具备对象归属和释放者。
    void link(object_extent_set &parent_extent_set, pin_state &pin_state);
    // 仅转交释放责任，保留对象内的位置。
    void move(pin_state &to);
  };

  // 每个活跃对象维护一组互不重叠的逻辑区间。
  struct object_extent_set : boost::intrusive::set_base_hook<> {
    // 完整对象标识区分不同快照。
    hobject_t oid;
    // 首次预留时建立空索引。
    explicit object_extent_set(const hobject_t &oid) : oid(oid) {}

    // 指定对象索引专用的挂钩，避免占用释放链的链接。
    using set_member_options = boost::intrusive::member_hook<
      extent,
      boost::intrusive::set_member_hook<>,
      &extent::extent_set_member>;
    // 有序集合直接引用区间节点。
    using set = boost::intrusive::set<extent, set_member_options>;
    // 各写操作共享这里的占位和已填充区间。
    set extent_set;

    // 全局缓存按对象标识定位这棵区间树。
    bool operator<(const object_extent_set &rhs) const {
      return oid < rhs.oid;
    }

    // 支持用裸字节偏移双向比较，查边界时无需构造节点。
    struct uint_cmp {
      // 查上界时判断给定位置是否早于节点。
      bool operator()(uint64_t lhs, const extent &rhs) const {
	return lhs < rhs.offset;
      }
      // 查下界时跳过起点更小的节点。
      bool operator()(const extent &lhs, uint64_t rhs) const {
	return lhs.offset < rhs;
      }
    };
    // 返回与请求半开区间相交的迭代器范围。
    std::pair<set::iterator, set::iterator> get_containing_range(
      uint64_t offset, uint64_t length);

    // 声明按逻辑字节范围移除区间的接口。
    void erase(uint64_t offset, uint64_t length);

    // 回调分别决定是否更换持有者和是否填入数据。
    struct update_action {
      // 归属变更与缓冲替换可以独立发生。
      enum type {
	// 保持原有节点归属，空洞也不建段。
	NONE,
	// 将交集交给本次写，缺段时新建占位。
	UPDATE_PIN
      };
      // 默认遍历不改变释放责任。
      type action = NONE;
      // 提供新值时必须恰好覆盖当前回调范围。
      std::optional<ceph::buffer::list> bl;
    };
    // 按地址顺序把请求拆成已有片段与空洞，逐段执行调用者的更新策略。
    template <typename F>
    void traverse_update(
      pin_state &pin,
      uint64_t offset,
      uint64_t length,
      F &&f) {
      // 先限定原节点范围，避免重复访问拆分后插入的节点。
      auto range = get_containing_range(offset, length);

      // 首节点未覆盖请求起点时先单独处理前导空洞。
      if (range.first == range.second || range.first->offset > offset) {
	// 全部未命中时一次覆盖完整请求。
	uint64_t extlen = range.first == range.second ?
	  length : range.first->offset - offset;

	update_action action;
	// 空指针让预留方识别首次需要取数的范围。
	f(offset, extlen, nullptr, &action);
	ceph_assert(!action.bl || action.bl->length() == extlen);
	// 只有接管空洞的写才建立索引项。
	if (action.action == update_action::UPDATE_PIN) {
	  // 根据回调有无数据区分立即可读与等待填充。
	  extent *ext = action.bl ?
	    new extent(offset, *action.bl) :
	    new extent(offset, extlen);
	  // 在进入后续遍历前登记新段的释放者。
	  ext->link(*this, pin);
	} else {
	  // 没有节点承接时不允许回调留下数据。
	  ceph_assert(!action.bl);
	}
      }

      // 每轮处理一个原节点及其后紧邻的空洞。
      for (auto p = range.first; p != range.second;) {
	extent *ext = &*p;
	// 旧节点可能被拆除，先保存后继位置。
	++p;

	// 左右两端都裁到请求范围内。
	uint64_t extoff = std::max(ext->offset, offset);
	uint64_t extlen = std::min(
	  ext->length - (extoff - ext->offset),
	  offset + length - extoff);

	update_action action;
	// 让调用者针对交集决定是否换手。
	f(extoff, extlen, ext, &action);
	ceph_assert(!action.bl || action.bl->length() == extlen);
	extent *final_extent = nullptr;
	// 保留归属时可直接在原节点读取或整段回填。
	if (action.action == update_action::NONE) {
	  final_extent = ext;
	} else {
	  // 保存原持有者供交集外的残段继续使用。
	  pin_state *ps = ext->parent_pin_state;
	  // 先移除旧索引，腾出相同起点给拆出的片段。
	  ext->unlink();
	  // 请求从节点中间开始时把前缀留给旧写。
	  if ((ext->offset < offset) &&
	      (ext->offset + ext->get_length() > offset)) {
	    extent *head = nullptr;
	    // 已有数据的前缀按原缓冲起点切片。
	    if (ext->bl) {
	      ceph::buffer::list bl;
	      bl.substr_of(
		*(ext->bl),
		0,
		offset - ext->offset);
	      head = new extent(ext->offset, bl);
	    } else {
	      // 未填充的前缀继续保留占位。
	      head = new extent(
		ext->offset, offset - ext->offset);
	    }
	    // 前缀不参与本次持有权转移。
	    head->link(*this, *ps);
	  }
	  // 节点跨过请求终点时同样保留后缀。
	  if ((ext->offset + ext->length > offset + length) &&
	      (offset + length > ext->offset)) {
	    uint64_t nlen =
	      (ext->offset + ext->get_length()) - (offset + length);
	    extent *tail = nullptr;
	    // 有值时从原缓冲末端反推后缀起点。
	    if (ext->bl) {
	      ceph::buffer::list bl;
	      bl.substr_of(
		*(ext->bl),
		ext->get_length() - nlen,
		nlen);
	      tail = new extent(offset + length, bl);
	    } else {
	      // 尚未填充的后缀仅继承预留长度。
	      tail = new extent(offset + length, nlen);
	    }
	    // 后缀仍随原写释放。
	    tail->link(*this, *ps);
	  }
	  // 仅交集部分改由新写保留。
	  if (action.action == update_action::UPDATE_PIN) {
	    // 已填充的交集继续提供前序写留下的数据。
	    if (ext->bl) {
	      ceph::buffer::list bl;
	      bl.substr_of(
		*(ext->bl),
		extoff - ext->offset,
		extlen);
	      final_extent = new ECExtentCacheL::extent(
		extoff,
		bl);
	    } else {
	      // 尚未取回的交集随新持有者继续等待。
	      final_extent = new ECExtentCacheL::extent(
		extoff, extlen);
	    }
	    // 更换持有者后原写完成也不会释放这段数据。
	    final_extent->link(*this, pin);
	  }
	  // 所有保留部分已重新挂接，原节点可以销毁。
	  delete ext;
	}

	// 回填在拆分之后进行，确保替换范围与节点等长。
	if (action.bl) {
	  ceph_assert(final_extent);
	  ceph_assert(final_extent->length == action.bl->length());
	  // 只替换内容，不再改变持有者。
	  final_extent->bl = *(action.bl);
	}

	// 最后一个节点以请求终点作为空洞上界。
	uint64_t next_off = p == range.second ?
	  offset + length : p->offset;
	// 两段不相接时还要处理间隙或末尾空洞。
	if (extoff + extlen < next_off) {
	  uint64_t tailoff = extoff + extlen;
	  uint64_t taillen = next_off - tailoff;

	  update_action action;
	  // 与前导空洞一样，缺段由回调决定是否预留。
	  f(tailoff, taillen, nullptr, &action);
	  ceph_assert(!action.bl || action.bl->length() == taillen);
	  // 接管间隙时按有无初值创建对应节点。
	  if (action.action == update_action::UPDATE_PIN) {
	    extent *ext = action.bl ?
	      new extent(tailoff, *action.bl) :
	      new extent(tailoff, taillen);
	    // 新段同时进入对象树和本次写的释放链。
	    ext->link(*this, pin);
	  } else {
	    // 跳过间隙时不能丢弃回调提供的值。
	    ceph_assert(!action.bl);
	  }
	}
      }
    }
  };
  // 按对象标识直接查询侵入式集合。
  struct Cmp {
    // 在插入检查中比较待查标识与已有对象。
    bool operator()(const hobject_t &oid, const object_extent_set &rhs) const {
      return oid < rhs.oid;
    }
    // 反向比较用于判定两个对象键是否等价。
    bool operator()(const object_extent_set &lhs, const hobject_t &oid) const {
      return lhs.oid < oid;
    }
  };

  // 首次预留才为对象分配区间树。
  object_extent_set &get_or_create(const hobject_t &oid);
  // 只探测已有对象，未找到时返回空指针。
  object_extent_set *get_if_exists(const hobject_t &oid);

  // 最后一段脱离后回收对象索引。
  void remove_and_destroy_if_empty(object_extent_set &set);
  // 对象节点自身携带集合链接。
  using cache_set = boost::intrusive::set<object_extent_set>;
  // 按对象隔离同时在途的多个写计划。
  cache_set per_object_caches;

  // 写持有序号从一开始，零留给关闭状态。
  uint64_t next_write_tid = 1;
  // 预留的读序号在这里的写缓存路径中未使用。
  uint64_t next_read_tid = 1;
  // 持有状态嵌在写操作中，节点反向引用其固定地址。
  struct pin_state {
    // 缓存内序号归零表示已释放。
    uint64_t tid = 0;
    // 标记当前是否已为写打开。
    enum pin_type_t {
      NONE,
      WRITE,
    };
    // 初始状态尚未关联任何写。
    pin_type_t pin_type = NONE;
    // 用类型判定当前节点是否由写持有。
    bool is_write() const { return pin_type == WRITE; }

    // 复制或搬移会破坏区间指向持有者的反向指针。
    pin_state(const pin_state &other) = delete;
    pin_state &operator=(const pin_state &other) = delete;
    pin_state(pin_state &&other) = delete;
    pin_state() = default;

    // 释放链使用与对象树独立的挂钩。
    using list_member_options = boost::intrusive::member_hook<
      extent,
      boost::intrusive::list_member_hook<>,
      &extent::pin_list_member>;
    // 释放只需遍历链表，无需维护常数时间的长度统计。
    using list = boost::intrusive::list<extent, boost::intrusive::constant_time_size<false>, list_member_options>;
    // 已转给后续写的区间会离开这条链。
    list pin_list;
    // 析构前要求流水线已显式释放全部区间并复位。
    ~pin_state() {
      ceph_assert(pin_list.empty());
      ceph_assert(tid == 0);
      ceph_assert(pin_type == NONE);
    }
    // 只允许用非零序号打开空闲状态。
    void _open(uint64_t in_tid, pin_type_t in_type) {
      ceph_assert(pin_type == NONE);
      ceph_assert(in_tid > 0);
      tid = in_tid;
      pin_type = in_type;
    }
  };

  // 完成或取消时只销毁仍归本写持有的节点。
  void release_pin(pin_state &p) {
    // 逐段从所属对象摘除，可能涉及多个对象。
    for (auto iter = p.pin_list.begin(); iter != p.pin_list.end(); ) {
      // 临时接管节点，等两个索引都摘除后自动销毁。
      std::unique_ptr<extent> extent(&*iter); // we now own this
      iter++; // unlink will invalidate
      ceph_assert(extent->parent_extent_set);
      auto &eset = *(extent->parent_extent_set);
      // 先解除节点对对象和持有者的引用。
      extent->unlink();
      // 若其他写仍持有该对象的区间则保留对象树。
      remove_and_destroy_if_empty(eset);
    }
    // 释放后恢复未打开状态，满足析构约束。
    p.tid = 0;
    p.pin_type = pin_state::NONE;
  }

public:
  // 写操作持有此句柄直到按序完成或流水线重置。
  class write_pin : private pin_state {
    friend class ECExtentCacheL;
  private:
    // 限定此句柄只能以写类型打开。
    void open(uint64_t in_tid) {
      // 将缓存内序号登记为写持有关系。
      _open(in_tid, pin_state::WRITE);
    }
  public:
    // 构造时尚未分配缓存序号。
    write_pin() : pin_state() {}
  };

  // 为本次预留分配独立于后端请求号的递增序号。
  void open_write_pin(write_pin &pin) {
    // 每次打开都消耗一个序号，与分片消息使用的事务号无关。
    pin.open(next_write_tid++);
  }

  /**
   * Reserves extents required for rmw, and learn
   * which need to be read
   *
   * Pins all extents in to_write.  Returns subset of to_read not
   * currently present in the cache.  Caller must obtain those
   * extents before calling get_remaining_extents_for_rmw.
   *
   * Transition table:
   * - Empty -> Write Pending pin.reqid
   * - Write Pending N -> Write Pending pin.reqid
   * - Write Pinned N -> Write Pinned pin.reqid
   *
   * @param oid [in] object undergoing rmw
   * @param pin [in,out] pin to use (obtained from create_write_pin)
   * @param to_write [in] extents which will be written
   * @param to_read [in] extents to read prior to write (must be subset
   *                     of to_write)
   * @return subset of to_read which isn't already present or pending
   */
  // 预留全部写范围，只返回旧值需求中没有前序写覆盖的字节。
  extent_set reserve_extents_for_rmw(
    const hobject_t &oid,
    write_pin &pin,
    const extent_set &to_write,
    const extent_set &to_read);

  /**
   * Gets extents required for rmw not returned from
   * reserve_extents_for_rmw
   *
   * Requested extents (to_get) must be the set to_read \ the set
   * returned from reserve_extents_for_rmw.  No transition table,
   * all extents at this point must be present and already pinned
   * for this pin by reserve_extents_for_rmw.
   *
   * @param oid [in] object
   * @param pin [in,out] pin associated with this IO
   * @param to_get [in] extents to get (see above for restrictions)
   * @return map of buffers from to_get
   */
  // 轮到本写生成事务时取出此前未安排远读的部分。
  extent_map get_remaining_extents_for_rmw(
    const hobject_t &oid,
    write_pin &pin,
    const extent_set &to_get);

  /**
   * Updates the cache to reflect the rmw write
   *
   * All presented extents must already have been specified in
   * reserve_extents_for_rmw under to_write.
   *
   * Transition table:
   * - Empty -> invalid, must call reserve_extents_for_rmw first
   * - Write Pending N -> Write Pinned N, update buffer
   *     (assert N >= pin.reqid)
   * - Write Pinned N -> Update buffer (assert N >= pin.reqid)
   *
   * @param oid [in] object
   * @param pin [in,out] pin associated with this IO
   * @param extents [in] map of buffers to update
   * @return void
   */
  // 发布本次生成的逻辑数据，保留后来写已经接手的区间归属。
  void present_rmw_update(
    const hobject_t &oid,
    write_pin &pin,
    const extent_map &extents);

  /**
   * Release all buffers pinned by pin
   */
  // 关闭句柄并释放没有后继写接管的范围。
  void release_write_pin(
    write_pin &pin) {
    // 共用释放路径逐段摘链，最后复位句柄。
    release_pin(pin);
  }

  std::ostream &print(std::ostream &out) const;
};

std::ostream &operator <<(std::ostream &lhs, const ECExtentCacheL &cache);
} // namespace ECLegacy