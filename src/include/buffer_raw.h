// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_BUFFER_RAW_H
#define CEPH_BUFFER_RAW_H

#include <map>
#include <utility>
#include <type_traits>
#include "common/ceph_atomic.h"
#include "include/buffer.h"
#include "include/mempool.h"
#include "include/spinlock.h"

namespace ceph::buffer {
inline namespace v15_2_0 {

  // 同一分配上的所有切片共用引用计数、内存池归属和一项校验缓存。
  class raw {
  public:
    // In the future we might want to have a slab allocator here with few
    // embedded slots. This would allow to avoid the "if" in dtor of ptr_node.
    // 预留能容纳一个链节点的对齐槽，当前 create_hypercombined 仍单独分配节点。
    struct alignas(ptr_node) {
      unsigned char data[sizeof(ptr_node)];
    } bptr_storage;
  protected:
    // 指向整块数据的首字节，具体子类决定如何归还这段存储。
    char *data;
    // 以字节计的整块长度，切片缩短不会改变这里的记账量。
    unsigned len;
  public:
    // 新建时尚无视图，首个接管者置一，最后一个视图释放时销毁对象。
    ceph::atomic<unsigned> nref { 0 };
    // 记录整块分配的统计归属，引用计数不保护并发改池。
    int mempool;

    // 键为相对块首的左闭右开字节区间，两个最大值标记无效项。
    std::pair<size_t, size_t> last_crc_offset {std::numeric_limits<size_t>::max(), std::numeric_limits<size_t>::max()};
    // 依次保存进入该区间前的种子和处理完该区间后的校验值。
    std::pair<uint32_t, uint32_t> last_crc_val;

    // 同一把锁保护区间与校验值的对应关系，数据读写仍由调用者协调。
    mutable ceph::spinlock crc_spinlock;

    // 子类自行分配数据时先登记容量，随后再填入数据地址。
    explicit raw(unsigned l, int mempool=mempool::mempool_buffer_anon)
      : data(nullptr), len(l), nref(0), mempool(mempool) {
      // 按一块及其字节数入账，新增切片不会再次计费。
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(1, len);
    }
    // 包装已有地址也按整块长度计费，是否拥有数据由子类约定。
    raw(char *c, unsigned l, int mempool=mempool::mempool_buffer_anon)
      : data(c), len(l), nref(0), mempool(mempool) {
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(1, len);
    }
    // 派生类完成自身清理后，从当前所属池扣回对象和字节数。
    virtual ~raw() {
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(
	-1, -(int)len);
    }

    // 同步调整记录长度和池统计，此处不重新分配数据。
    void _set_len(unsigned l) {
      // 先用旧长度冲销，避免以新长度扣除原来的占用。
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(
	-1, -(int)len);
      len = l;
      // 将同一对象按更新后的字节数重新入账。
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(1, len);
    }

    // 改池影响所有共享视图，调用方需串行化归属变更。
    void reassign_to_mempool(int pool) {
      // 已在目标池时跳过两次统计更新。
      if (pool == mempool) {
	return;
      }
      // 在覆盖池编号前从旧池扣除整块占用。
      mempool::get_pool(mempool::pool_index_t(mempool)).adjust_count(
	-1, -(int)len);
      mempool = pool;
      // 新池接收相同的对象数和字节数，数据地址保持不变。
      mempool::get_pool(mempool::pool_index_t(pool)).adjust_count(1, len);
    }

    // 只认领匿名分配，保留已有业务池的归属。
    void try_assign_to_mempool(int pool) {
      if (mempool == mempool::mempool_buffer_anon) {
	// 满足匿名条件后复用完整的跨池记账流程。
	reassign_to_mempool(pool);
      }
    }

private:
    // 禁止按值复制底层分配，共享应通过持有引用的视图完成。
    // no copying.
    // cppcheck-suppress noExplicitConstructor
    raw(const raw &other) = delete;
    const raw& operator=(const raw &other) = delete;
public:
    // 返回借用地址，直接写入后需自行使旧校验失效。
    char *get_data() const {
      return data;
    }
    // 供切片检查边界及计算尾部余量。
    unsigned get_len() const {
      return len;
    }
    // 仅在区间完全一致时填写输出，种子差异交给链表层修正。
    bool get_crc(const std::pair<size_t, size_t> &fromto,
		 std::pair<uint32_t, uint32_t> *crc) const {
      // 从匹配键到复制结果一直持锁，避免另一切片替换中途读到错配值。
      std::lock_guard lg(crc_spinlock);
      if (last_crc_offset == fromto) {
        // 在锁释放前复制两个值，调用方可在锁外使用副本。
        *crc = last_crc_val;
        return true;
      }
      // 未命中时保留输出原值，调用方需读取数据重新计算。
      return false;
    }
    // 用最近一次计算覆盖旧区间，多个切片不会各留一份结果。
    void set_crc(const std::pair<size_t, size_t> &fromto,
		 const std::pair<uint32_t, uint32_t> &crc) {
      // 与查询和失效操作互斥，离开作用域时统一解锁。
      std::lock_guard lg(crc_spinlock);
      last_crc_offset = fromto;
      last_crc_val = crc;
    }
    // 覆写路径使整项失效，即使只改了区间的一部分。
    void invalidate_crc() {
      // 持锁重置键即可阻止后续正常区间命中残留的值。
      std::lock_guard lg(crc_spinlock);
      last_crc_offset.first = std::numeric_limits<size_t>::max();
      last_crc_offset.second = std::numeric_limits<size_t>::max();
    }
  };

} // inline namespace v15_2_0
} // namespace ceph::buffer

#endif // CEPH_BUFFER_RAW_H
