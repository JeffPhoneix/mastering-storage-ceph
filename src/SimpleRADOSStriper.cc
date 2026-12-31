// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2021 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 *
 */

#include <boost/smart_ptr/intrusive_ptr.hpp>

#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <iomanip>
#include <iostream>
#include <regex>
#include <sstream>
#include <string_view>

#include <limits.h>
#include <string.h>

#include "include/ceph_assert.h"
#include "include/container_ios.h"
#include "include/rados/librados.hpp"

#include "cls/lock/cls_lock_client.h"

#include "common/ceph_argparse.h"
#include "common/ceph_mutex.h"
#include "common/common_init.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/strtol.h" // for strict_strtoll()
#include "common/version.h"

#include "SimpleRADOSStriper.h"

using ceph::bufferlist;

#define dout_subsys ceph_subsys_cephsqlite
#undef dout_prefix
#define dout_prefix *_dout << "client." << ioctx.get_instance_id() << ": SimpleRADOSStriper(" << cookie_dstr << "): " << __func__ << ": " << oid << ": "
#define d(lvl) ldout((CephContext*)ioctx.cct(), (lvl))

enum {
  P_FIRST = 0xe0000,
  P_UPDATE_METADATA,
  P_UPDATE_ALLOCATED,
  P_UPDATE_SIZE,
  P_UPDATE_VERSION,
  P_SHRINK,
  P_SHRINK_BYTES,
  P_LOCK,
  P_UNLOCK,
  P_LAST,
};

// 为本地未持有写者资格的句柄查询文件上的写者状态。
int SimpleRADOSStriper::check_reservation(bool* is_reserved)
{
  d(5) << dendl;

  // 租约已不可信时让上层处理连接失效，不能报告无人预留。
  if (blocklisted.load()) return -EBLOCKLISTED;

  bufferlist bl_state;
  // 锁状态随首对象保存，其他分片没有独立的写者标志。
  auto ext = get_first_extent();
  // 单独读取状态，避免用上次加锁时的缓存回答其他客户端是否占位。
  if (int rc = ioctx.getxattr(ext.soid, XATTR_STATE, bl_state); rc < 0) {
    // 对象或属性不存在都按没有预留处理，其他读取错误原样上送。
    if (rc == -ENOENT || rc == -ENODATA) {
      *is_reserved = false;
      return 0;
    }
    d(-1) << " getxattr failed: " << cpp_strerror(rc) << dendl;
    return rc;
  }
  auto state = bl_state.to_str();
  // 等宽十进制串可直接比较，Pending 和 Exclusive 也算已预留。
  *is_reserved = (state >= state2bl(LockLevel::Reserved).to_str());

  d(5) << " = " << *is_reserved << dendl;
  return 0;
}

int SimpleRADOSStriper::config_logger(CephContext* cct, std::string_view name, std::shared_ptr<PerfCounters>* l)
{
  PerfCountersBuilder plb(cct, name.data(), P_FIRST, P_LAST);
  plb.add_u64_counter(P_UPDATE_METADATA, "update_metadata", "Number of metadata updates");
  plb.add_u64_counter(P_UPDATE_ALLOCATED, "update_allocated", "Number of allocated updates");
  plb.add_u64_counter(P_UPDATE_SIZE, "update_size", "Number of size updates");
  plb.add_u64_counter(P_UPDATE_VERSION, "update_version", "Number of version updates");
  plb.add_u64_counter(P_SHRINK, "shrink", "Number of allocation shrinks");
  plb.add_u64_counter(P_SHRINK_BYTES, "shrink_bytes", "Bytes shrunk");
  plb.add_u64_counter(P_LOCK, "lock", "Number of locks");
  plb.add_u64_counter(P_UNLOCK, "unlock", "Number of unlocks");
  l->reset(plb.create_perf_counters());
  return 0;
}

// 在成员销毁前结束在途写入和使用本实例的续租线程。
SimpleRADOSStriper::~SimpleRADOSStriper()
{
  // 先等待已排队的完成句柄，此处不检查返回值，也不主动提交脏长度。
  wait_for_aios(true);

  // 线程即使已因续租失败退出，仍可能需要回收。
  if (lock_keeper.joinable()) {
    {
      // 与续租线程进入条件等待使用同一把锁来发布退出请求。
      std::scoped_lock l(lock_keeper_mutex);
      shutdown = true;
    }
    // 释放互斥量后唤醒并等待线程，避免它重新取锁时被析构方挡住。
    lock_keeper_cvar.notify_all();
    lock_keeper.join();
  }

  // 未绑定池的实例不能发出解锁操作。
  if (ioctx.is_valid()) {
    d(5) << dendl;

    // 若仍有租约则尝试完全释放，独占降级还会经过 flush。
    if (is_locked()) {
      unlock(LockLevel::None);
    }
  }
}

// 将文件区间的起始部分限制到一个对象内。
SimpleRADOSStriper::extent SimpleRADOSStriper::get_next_extent(uint64_t off, size_t len) const
{
  extent e;
  {
    // 每 4 MiB 切换一个对象，右移得到从零开始的序号。
    uint64_t stripe = (off>>object_size);
    CachedStackStringStream css;
    *css << oid;
    *css << ".";
    // 固定十六位十六进制后缀让不同请求能定位到相同分片。
    *css << std::setw(16) << std::setfill('0') << std::hex << stripe;
    e.soid = css->str();
  }
  // 低位给出对象内偏移，剩余空间不足时由调用方继续切分。
  e.off = off & ((1<<object_size)-1);
  e.len = std::min<size_t>(len, (1<<object_size)-e.off);
  return e;
}

// 在 Delete 取得独占锁后按尾对象、首对象的顺序删除文件。
int SimpleRADOSStriper::remove()
{
  d(5) << dendl;

  // 失去租约后不再尝试破坏性操作。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  // 等完此前的写入，若有失败则本次报告并停止删除。
  if (int rc = wait_for_aios(true); rc < 0) {
    // 清除已经交付的首错，避免下次等待重复返回。
    aios_failure = 0;
    return rc;
  }

  // 提交零长度并触发分配回收，保留首对象直到尾部清理通过。
  if (int rc = set_metadata(0, true); rc < 0) {
    return rc;
  }

  auto ext = get_first_extent();
  // 同步删除携带属性和主锁的首对象，失败时保留本地锁记录。
  if (int rc = ioctx.remove(ext.soid); rc < 0) {
    d(1) << " remove failed: " << cpp_strerror(rc) << dendl;
    return rc;
  }

  // 主锁随首对象消失，析构时无需再对它解锁。
  locked = LockLevel::None;

  return 0;
}

// 按请求字节数更新逻辑末尾，尾对象由分配策略决定是否删除。
int SimpleRADOSStriper::truncate(uint64_t size)
{
  d(5) << size << dendl;

  // 失效实例不能再修改长度属性。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  /* TODO: (not currently used by SQLite) handle growth + sparse */
  // 此处没有逐片补零，也没有统一等待此前的数据写。
  if (int rc = set_metadata(size, true); rc < 0) {
    return rc;
  }

  return 0;
}

// 按提交顺序收割完成句柄，将首个失败保留到同步方取走。
int SimpleRADOSStriper::wait_for_aios(bool block)
{
  // 后提交的分片即使先完成，也要等队首出队。
  while (!aios.empty()) {
    auto& aiocp = aios.front();
    int rc;
    // 同步和析构需要等完全部已入队操作。
    if (block) {
      // 等待只确认完成标志，操作结果另从完成对象取得。
      aiocp->wait_for_complete();
      rc = aiocp->get_return_value();
    } else {
      // 普通写路径只回收已完成的前缀。
      if (aiocp->is_complete()) {
        rc = aiocp->get_return_value();
      } else {
        // 队首仍在途时直接返回零，之前记录的失败仍在成员中。
        return 0;
      }
    }
    // 队列中只有写类操作，成功返回零。
    if (rc) {
      d(1) << " aio failed: " << cpp_strerror(rc) << dendl;
      // 保留按队列顺序遇到的第一个错误，后续失败不覆盖它。
      if (aios_failure == 0) {
        aios_failure = rc;
      }
    }
    // 取完结果才释放本层持有的完成句柄。
    aios.pop();
  }
  // 队列原本为空也要交付此前轮询留下的错误。
  return aios_failure;
}

// 为 SQLite 同步和独占锁降级提交长度并检查在途写结果。
int SimpleRADOSStriper::flush()
{
  d(5) << dendl;

  // 本地已停用时直接失败，不在这里排空队列。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  // 多次增长可以合并成一次最终长度更新。
  if (size_dirty) {
    // 元数据步骤报错会提前返回，尚未收割的写仍留在队列中。
    if (int rc = set_metadata(size, true); rc < 0) {
      return rc;
    }
  }

  // 等待数据和长度写的完成结果，包括先前非阻塞回收留下的首错。
  if (int rc = wait_for_aios(true); rc < 0) {
    // 报告后清除记录，此处不会重新提交失败的写。
    aios_failure = 0;
    return rc;
  }

  return 0;
}

// 返回本句柄看到的逻辑大小，供 SQLite 查询文件长度。
int SimpleRADOSStriper::stat(uint64_t* s)
{
  d(5) << dendl;

  // 租约失效时拒绝返回可能过期的缓存值。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  // 直接取字节数，因此尚未发布到首对象的增长也可见。
  *s = size;

  d(5) << " = " << size << dendl;
  return 0;
}

// 用单个首对象写操作建立空文件的全部初始属性。
int SimpleRADOSStriper::create()
{
  d(5) << oid << dendl;

  // 已失效的连接不能创建新文件。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  // 即使文件为空也必须有保存属性和锁的第零号对象。
  auto ext = get_first_extent();
  /* create and init if not exists: */
  {
    auto op = librados::ObjectWriteOperation();
    /* exclusive create ensures we do none of these setxattrs happen if it fails */
    // 排他创建失败会使同批属性写失效，避免清空已有数据库。
    op.create(1);
    // 从零开始维护条带版本。
    op.setxattr(XATTR_VERSION, uint2bl(0));
    // 空地址配合 Shared 状态允许读者进入，此时尚未取得主锁。
    op.setxattr(XATTR_EXCL, bufferlist());
    op.setxattr(XATTR_STATE, state2bl(LockLevel::Shared));
    // 写者代次在首次独占升级时才递增。
    op.setxattr(XATTR_WRITE_EPOCH, uint2bl(0));
    // 初始长度和分配上界都为零，首次写入再扩展。
    op.setxattr(XATTR_SIZE, uint2bl(0));
    op.setxattr(XATTR_ALLOCATED, uint2bl(0));
    // 固定布局同时记录条带参数和按指数换算的对象字节数。
    op.setxattr(XATTR_LAYOUT_STRIPE_UNIT, uint2bl(1));
    op.setxattr(XATTR_LAYOUT_STRIPE_COUNT, uint2bl(1));
    op.setxattr(XATTR_LAYOUT_OBJECT_SIZE, uint2bl(1<<object_size));
    // 创建成功或其他错误直接返回，只有对象已存在才继续打开。
    if (int rc = ioctx.operate(ext.soid, &op); rc != -EEXIST) {
      return rc;
    }
  }

  d(5) << " already exists, opening" << dendl;
  // 复用旧文件的升级检查和元数据读取。
  return open();
}

void SimpleRADOSStriper::print(std::ostream& os) const
{
  os << "SimpleRADOSStriper"
     << "(oid: " << oid
     << " self_state: " << std::to_underlying(locked)
     << " disk_state: " << std::to_underlying(disk_state)
     << " size: " << size
     << " allocated: " << allocated
     << " version: " << version
     << " write_epoch: " << write_epoch
     << " cookie: " << cookie_dstr << "..."
     << ")";
}

// 一次读取首对象的属性，分项解析到本句柄的缓存。
int SimpleRADOSStriper::get_metadata()
{
  d(5) << oid << dendl;

  // 禁止用失效租约对应的实例继续刷新文件视图。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  auto ext = get_first_extent();
  // 各子操作分别保存输出和返回码，整体结果另由 operate 提供。
  auto op = librados::ObjectReadOperation();
  bufferlist bl_excl, bl_epoch, bl_size, bl_alloc, bl_version, bl_state, pbl;
  bufferlist bl_layout_su, bl_layout_sc, bl_layout_os;
  int prval_excl, prval_epoch, prval_size, prval_alloc, prval_version, prval_state;
  int prval_layout_su, prval_layout_sc, prval_layout_os;

  // 读取回收上界和写者地址，后者允许为空。
  op.getxattr(XATTR_ALLOCATED, &bl_alloc, &prval_alloc);
  op.getxattr(XATTR_EXCL, &bl_excl, &prval_excl);
  // 取回文件声明的布局，分片算法仍使用编译期对象大小。
  op.getxattr(XATTR_LAYOUT_OBJECT_SIZE, &bl_layout_os, &prval_layout_os);
  op.getxattr(XATTR_LAYOUT_STRIPE_COUNT, &bl_layout_sc, &prval_layout_sc);
  op.getxattr(XATTR_LAYOUT_STRIPE_UNIT, &bl_layout_su, &prval_layout_su);
  // 同批取得逻辑长度、锁级别、条带版本和写者代次。
  op.getxattr(XATTR_SIZE, &bl_size, &prval_size);
  op.getxattr(XATTR_STATE, &bl_state, &prval_state);
  op.getxattr(XATTR_VERSION, &bl_version, &prval_version);
  op.getxattr(XATTR_WRITE_EPOCH, &bl_epoch, &prval_epoch);

  // 整批读取失败就停止，避免解析未取得的属性。
  if (int rc = ioctx.operate(ext.soid, &op, &pbl); rc < 0) {
    d(1) << " getxattr failed: " << cpp_strerror(rc) << dendl;
    return rc;
  }

  // 数值属性仅在成功且非空时覆盖缓存，否则沿用旧值。
  if (prval_alloc >= 0 && bl_alloc.length() > 0) {
    auto sstr = bl_alloc.to_str();
    std::string err;
    // 按十进制还原分配字节数，格式错误触发断言。
    allocated = strict_strtoll(sstr.c_str(), 10, &err);
    ceph_assert(err.empty());
    d(20) << XATTR_ALLOCATED << "=" << sstr << " (rval=" << prval_alloc << ")" << dendl;
  } else {
    d(20) << XATTR_ALLOCATED << " is missing or empty (rval=" << prval_alloc << ")" << dendl;
  }
  // 地址属性允许空串，子操作失败时也要清掉旧写者。
  if (prval_excl >= 0) {
    exclusive_holder = bl_excl.to_str();
    d(20) << XATTR_EXCL << "=" << exclusive_holder << " (rval=" << prval_excl << ")" << dendl;
  } else {
    exclusive_holder.clear();
    d(20) << XATTR_EXCL << " is missing (rval=" << prval_excl << ")" << dendl;
  }
  // 只有非空布局值才能更新对象大小。
  if (prval_layout_os >= 0 && bl_layout_os.length() > 0) {
    auto sstr = bl_layout_os.to_str();
    std::string err;
    // 恢复对象字节数，解析错误不会退回默认布局。
    layout_object_size = strict_strtoll(sstr.c_str(), 10, &err);
    ceph_assert(err.empty());
    d(20) << XATTR_LAYOUT_OBJECT_SIZE << "=" << sstr << " (rval=" << prval_layout_os << ")" << dendl;
  } else {
    d(20) << XATTR_LAYOUT_OBJECT_SIZE << " is missing or empty (rval=" << prval_layout_os << ")" << dendl;
  }
  // 缺失或为空时不修改已缓存的条带数。
  if (prval_layout_sc >= 0 && bl_layout_sc.length() > 0) {
    auto sstr = bl_layout_sc.to_str();
    std::string err;
    // 用十进制读取条带数并校验转换结果。
    layout_stripe_count = strict_strtoll(sstr.c_str(), 10, &err);
    ceph_assert(err.empty());
    d(20) << XATTR_LAYOUT_STRIPE_COUNT << "=" << sstr << " (rval=" << prval_layout_sc << ")" << dendl;
  } else {
    d(20) << XATTR_LAYOUT_STRIPE_COUNT << " is missing or empty (rval=" << prval_layout_sc << ")" << dendl;
  }
  // 仅在条带单元有内容时解析。
  if (prval_layout_su >= 0 && bl_layout_su.length() > 0) {
    auto sstr = bl_layout_su.to_str();
    std::string err;
    // 保留属性声明的条带单元数值。
    layout_stripe_unit = strict_strtoll(sstr.c_str(), 10, &err);
    ceph_assert(err.empty());
    d(20) << XATTR_LAYOUT_STRIPE_UNIT << "=" << sstr << " (rval=" << prval_layout_su << ")" << dendl;
  } else {
    d(20) << XATTR_LAYOUT_STRIPE_UNIT << " is missing or empty (rval=" << prval_layout_su << ")" << dendl;
  }
  // 新长度必须来自成功且非空的属性读取。
  if (prval_size >= 0 && bl_size.length() > 0) {
    auto sstr = bl_size.to_str();
    std::string err;
    // 恢复 SQLite 查询及后续增长判断使用的字节数。
    size = strict_strtoll(sstr.c_str(), 10, &err);
    ceph_assert(err.empty());
    d(20) << XATTR_SIZE << "=" << sstr << " (rval=" << prval_size << ")" << dendl;
  } else {
    d(20) << XATTR_SIZE << " is missing or empty (rval=" << prval_size << ")" << dendl;
  }
  // 此字段只反映首对象状态，不改变本实例持锁等级。
  if (prval_state >= 0 && bl_state.length() > 0) {
    auto sstr = bl_state.to_str();
    std::string err;
    // 数字转换成功后按 SQLite 共有的等级编号解释。
    disk_state = static_cast<LockLevel>(strict_strtoll(sstr.c_str(), 10, &err));
    ceph_assert(err.empty());
    d(20) << XATTR_STATE << "=" << sstr << " (rval=" << prval_state << ")" << dendl;
  } else {
    d(20) << XATTR_STATE << " is missing or empty (rval=" << prval_state << ")" << dendl;
  }
  // 只在取得版本文本时更新本地递增基数。
  if (prval_version >= 0 && bl_version.length() > 0) {
    auto sstr = bl_version.to_str();
    std::string err;
    // 这里读取条带层自管版本，不用于 RADOS 的 assert_version。
    version = strict_strtoll(sstr.c_str(), 10, &err);
    ceph_assert(err.empty());
    d(20) << XATTR_VERSION << "=" << sstr << " (rval=" << prval_version << ")" << dendl;
  } else {
    d(20) << XATTR_VERSION << " is missing or empty (rval=" << prval_version << ")" << dendl;
  }
  // 写者代次缺值时沿用原值。
  if (prval_epoch >= 0 && bl_epoch.length() > 0) {
    auto sstr = bl_epoch.to_str();
    std::string err;
    // 下一次独占升级将比较这个代次以识别期间发生的写者切换。
    write_epoch = strict_strtoll(sstr.c_str(), 10, &err);
    ceph_assert(err.empty());
    d(20) << XATTR_WRITE_EPOCH << "=" << sstr << " (rval=" << prval_epoch << ")" << dendl;
  } else {
    d(20) << XATTR_WRITE_EPOCH << " is missing or empty (rval=" << prval_epoch << ")" << dendl;
  }

  d(10) << *this << dendl;
  return 0;
}

// 先探测旧文件缺哪些属性，补齐后再正式加载数值。
int SimpleRADOSStriper::open()
{
  d(5) << oid << dendl;

  // 已停用的句柄不能执行可能写回属性的打开流程。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  auto ext = get_first_extent();

  // 版本冲突时重新探测所有字段，避免照旧清单覆盖并发更新。
  while (true) {
    librados::ObjectReadOperation batch_op;
    int rval_version = 0, rval_excl = 0, rval_state = 0, rval_epoch = 0;
    int rval_size = 0, rval_alloc = 0, rval_su = 0, rval_sc = 0, rval_os = 0;

    // 只收集各项返回码，每次设置的容错标志作用于紧邻的前一项。
    batch_op.getxattr(XATTR_VERSION, nullptr, &rval_version);
    batch_op.set_op_flags2(librados::OP_FAILOK);
    // 分别探测写者地址、锁状态和代次，允许旧文件缺少其中一项。
    batch_op.getxattr(XATTR_EXCL, nullptr, &rval_excl);
    batch_op.set_op_flags2(librados::OP_FAILOK);
    batch_op.getxattr(XATTR_STATE, nullptr, &rval_state);
    batch_op.set_op_flags2(librados::OP_FAILOK);
    batch_op.getxattr(XATTR_WRITE_EPOCH, nullptr, &rval_epoch);
    batch_op.set_op_flags2(librados::OP_FAILOK);
    // 区分缺失的长度或分配属性与已存在的零值。
    batch_op.getxattr(XATTR_SIZE, nullptr, &rval_size);
    batch_op.set_op_flags2(librados::OP_FAILOK);
    batch_op.getxattr(XATTR_ALLOCATED, nullptr, &rval_alloc);
    batch_op.set_op_flags2(librados::OP_FAILOK);
    // 逐项检查布局，后面只补确实缺失的成员。
    batch_op.getxattr(XATTR_LAYOUT_STRIPE_UNIT, nullptr, &rval_su);
    batch_op.set_op_flags2(librados::OP_FAILOK);
    batch_op.getxattr(XATTR_LAYOUT_STRIPE_COUNT, nullptr, &rval_sc);
    batch_op.set_op_flags2(librados::OP_FAILOK);
    batch_op.getxattr(XATTR_LAYOUT_OBJECT_SIZE, nullptr, &rval_os);
    batch_op.set_op_flags2(librados::OP_FAILOK);

    bufferlist out_bl;
    // 在首对象上批量探测，保留本次读取对应的对象版本供升级使用。
    int batch_rc = ioctx.operate(ext.soid, &batch_op, &out_bl);
    // 属性缺失可继续分析，找不到整个对象等错误则直接返回。
    if (batch_rc < 0 && batch_rc != -ENODATA) {
      return batch_rc;
    }

    // Fallback: at least one xattr is missing (upgrade path).
    // Initialize missing ones individually.
    // 版本是识别已有文件的必要标记，缺失时拒绝就地初始化。
    if (rval_version == -ENODATA) {
      d(-1) << "backing database exists but there is no " << XATTR_VERSION << dendl;
      return -EINVAL;
    }

    librados::ObjectWriteOperation write_op;
    // 只有确实需要补属性才提交第二个对象操作。
    bool need_write = false;

    // 缺写者记录时用空串，已有记录不能被覆盖。
    if (rval_excl == -ENODATA) { write_op.setxattr(XATTR_EXCL, bufferlist()); need_write = true; }
    // 缺状态时允许共享读，不代表当前句柄已拿锁。
    if (rval_state == -ENODATA) { write_op.setxattr(XATTR_STATE, state2bl(LockLevel::Shared)); need_write = true; }
    // 旧文件没有代次时从零起算。
    if (rval_epoch == -ENODATA) { write_op.setxattr(XATTR_WRITE_EPOCH, uint2bl(0)); need_write = true; }
    // 缺少逻辑大小时按空文件补值。
    if (rval_size == -ENODATA) { write_op.setxattr(XATTR_SIZE, uint2bl(0)); need_write = true; }
    // 未登记的分配上界从零开始。
    if (rval_alloc == -ENODATA) { write_op.setxattr(XATTR_ALLOCATED, uint2bl(0)); need_write = true; }
    // 缺失的布局分量沿用新建文件时的常量。
    if (rval_su == -ENODATA) { write_op.setxattr(XATTR_LAYOUT_STRIPE_UNIT, uint2bl(1)); need_write = true; }
    if (rval_sc == -ENODATA) { write_op.setxattr(XATTR_LAYOUT_STRIPE_COUNT, uint2bl(1)); need_write = true; }
    if (rval_os == -ENODATA) { write_op.setxattr(XATTR_LAYOUT_OBJECT_SIZE, uint2bl(1<<object_size)); need_write = true; }

    // 将所有补写合并到一个带版本约束的操作。
    if (need_write) {
      // 获取上次操作的 RADOS 版本，区别于文件自身的版本属性。
      uint64_t obj_ver = ioctx.get_last_version();
      // 要求对象版本仍与探测时一致。
      write_op.assert_version(obj_ver);
      // 同步检查补写结果，失败时尚未进入正式读取。
      if (int rc = ioctx.operate(ext.soid, &write_op); rc < 0) {
        // 对象版本超前或落后都须重读并重建补写清单。
        if (rc == -ERANGE || rc == -EOVERFLOW) {
          continue;
        }
        // 其他失败不在此循环内重试。
        return rc;
      }
    }
    break;
  }

  // 即使无需升级也要重新读取实际属性内容。
  return get_metadata();
}

// 回收分配范围内的尾对象，确认删除后再缩小首对象上的上界。
int SimpleRADOSStriper::shrink_alloc(uint64_t a)
{
  d(5) << dendl;
  // 删除请求单独成批等待，不混入普通写队列。
  std::vector<aiocompletionptr> removes;

  // 目标上界只能缩小，调用方传入零或对象对齐的字节数。
  ceph_assert(a <= allocated);
  // 即使缩到零也从第二个对象开始删，首对象仍要保存文件属性。
  uint64_t prune = std::max<uint64_t>(a, (1u << object_size)); /* never delete first extent here */
  // 从保留区域末端算出待扫描的字节跨度。
  uint64_t len = allocated - prune;
  const uint64_t bytes_removed = len;
  uint64_t offset = prune;
  // 每轮跳到下一个对象，直到覆盖旧分配上界。
  while (len > 0) {
    // 通过文件偏移生成待删除的对象名。
    auto ext = get_next_extent(offset, len);
    // 每个删除各有完成句柄，先并行提交再逐个检查。
    auto aiocp = aiocompletionptr(librados::Rados::aio_create_completion());
    // 提交失败立即返回，已经受理的删除不会被撤销。
    if (int rc = ioctx.aio_remove(ext.soid, aiocp.get()); rc < 0) {
      d(1) << " aio_remove failed: " << cpp_strerror(rc) << dendl;
      return rc;
    }
    // 保留成功提交的句柄，按本段字节数推进剩余范围。
    removes.emplace_back(std::move(aiocp));
    len -= ext.len;
    offset += ext.len;
  }

  int aio_rc = 0;
  // 遍历本批全部完成结果，即使已有失败也要继续等待。
  for (auto& aiocp : removes) {
    // 等待通知后才能判断删除是否真正成功。
    aiocp->wait_for_complete();
    // 预留区可能从未写过，目标对象不存在也满足回收要求。
    if (int rc = aiocp->get_return_value(); rc < 0 && rc != -ENOENT) {
      d(1) << " aio_remove failed: " << cpp_strerror(rc) << dendl;
      // 记录第一个非缺失错误。
      if (aio_rc == 0) {
        aio_rc = rc;
      }
    }
  }
  // 只要有删除失败就保留旧上界，后续仍能按原范围扫描。
  if (aio_rc != 0) {
    return aio_rc;
  }

  // 尾部回收通过后才修改首对象。
  auto ext = get_first_extent();
  auto op = librados::ObjectWriteOperation();
  auto aiocp = aiocompletionptr(librados::Rados::aio_create_completion());
  // 同批写入目标分配字节数和递增后的条带版本。
  op.setxattr(XATTR_ALLOCATED, uint2bl(a));
  d(15) << " updating allocated to " << a << dendl;
  op.setxattr(XATTR_VERSION, uint2bl(version+1));
  d(15) << " updating version to " << (version+1) << dendl;
  // 未能提交时不能把本地分配上界改小。
  if (int rc = ioctx.aio_operate(ext.soid, aiocp.get(), &op); rc < 0) {
    d(1) << " update failed: " << cpp_strerror(rc) << dendl;
    return rc;
  }
  /* we need to wait so we don't have dangling extents */
  d(10) << " waiting for allocated update" << dendl;
  // 等待这次属性更新，不把它留给后续 flush。
  aiocp->wait_for_complete();
  // 完成阶段失败时尾对象可能已删除，但缓存仍保留原上界。
  if (int rc = aiocp->get_return_value(); rc < 0) {
    d(1) << " update failure: " << cpp_strerror(rc) << dendl;
    return rc;
  }
  if (logger) {
    logger->inc(P_UPDATE_METADATA);
    logger->inc(P_UPDATE_ALLOCATED);
    logger->inc(P_UPDATE_VERSION);
    logger->inc(P_SHRINK);
    logger->inc(P_SHRINK_BYTES, bytes_removed);
  }

  // 只有更新确认后才推进本地版本和分配边界。
  version += 1;
  allocated = a;
  return 0;
}

// 用预留空间和回收阈值减少文件大小反复变化引起的对象删除。
int SimpleRADOSStriper::maybe_shrink_alloc()
{
  d(15) << dendl;

  // 空文件无需保留增长余量。
  if (size == 0) {
    // 只有仍有登记范围时才需要回收并更新上界。
    if (allocated > 0) {
      d(10) << "allocation shrink to 0" << dendl;
      return shrink_alloc(0);
    } else {
      return 0;
    }
  }

  // 非空文件先向上对齐到对象边界，再预留 128 MiB。
  uint64_t mask = (1<<object_size)-1;
  uint64_t new_allocated = min_growth + ((size + mask) & ~mask); /* round up base 2 */
  // 扣除预留后仍能释放超过 128 MiB 才触发实际删除。
  if (allocated > new_allocated && ((allocated-new_allocated) > min_growth)) {
    d(10) << "allocation shrink to " << new_allocated << dendl;
    return shrink_alloc(new_allocated);
  }

  return 0;
}

// 将地址按原字节写入缓冲链，保留用于比较的文本形式。
bufferlist SimpleRADOSStriper::str2bl(std::string_view sv)
{
  bufferlist bl;
  bl.append(sv);
  return bl;
}

// 用十进制文本存放长度、版本和代次。
bufferlist SimpleRADOSStriper::uint2bl(uint64_t v)
{
  CachedStackStringStream css;
  // 不足十六位时左侧补零，更长的值不会截断。
  *css << std::dec << std::setw(16) << std::setfill('0') << v;
  bufferlist bl;
  bl.append(css->strv());
  return bl;
}

// 将逻辑锁等级转换成首对象上的可排序文本。
bufferlist SimpleRADOSStriper::state2bl(LockLevel l)
{
  CachedStackStringStream css;
  // 等宽八位十进制让字节比较能判断是否达到预留门槛。
  *css << std::dec << std::setw(8) << std::setfill('0') << std::to_underlying(l);
  bufferlist bl;
  bl.append(css->strv());
  return bl;
}

// 按需扩大分配上界或更新逻辑长度，两者对完成时机的要求不同。
int SimpleRADOSStriper::set_metadata(uint64_t new_size, bool update_size)
{
  d(10) << " new_size: " << new_size
        << " update_size: " << update_size
        << " allocated: " << allocated
        << " size: " << size
        << " version: " << version
        << dendl;

  // 只请求预留且原范围足够时无需发出对象操作。
  bool do_op = false;
  // 暂存候选上界，确认写入前不改变已知的分配范围。
  auto new_allocated = allocated;
  auto ext = get_first_extent();
  auto op = librados::ObjectWriteOperation();
  // 请求末端越过上界才需要扩大回收扫描范围。
  if (new_size > allocated) {
    uint64_t mask = (1<<object_size)-1;
    // 先向上对齐到完整对象，再多留一个增长单位。
    new_allocated = min_growth + ((new_size + mask) & ~mask); /* round up base 2 */
    // 只登记范围，范围内的数据对象仍由后续写入创建。
    op.setxattr(XATTR_ALLOCATED, uint2bl(new_allocated));
    do_op = true;
    if (logger) logger->inc(P_UPDATE_ALLOCATED);
    d(15) << " updating allocated to " << new_allocated << dendl;
  }
  // 显式截断和同步会发布长度，普通写前的预留跳过此项。
  if (update_size) {
    op.setxattr(XATTR_SIZE, uint2bl(new_size));
    do_op = true;
    if (logger) logger->inc(P_UPDATE_SIZE);
    d(15) << " updating size to " << new_size << dendl;
  }
  // 同一批属性变化只推进一次条带版本。
  if (do_op) {
    if (logger) logger->inc(P_UPDATE_METADATA);
    if (logger) logger->inc(P_UPDATE_VERSION);
    // 版本和长度或分配边界一起写入首对象。
    op.setxattr(XATTR_VERSION, uint2bl(version+1));
    d(15) << " updating version to " << (version+1) << dendl;
    // 这次复合写只有一个完成结果。
    auto aiocp = aiocompletionptr(librados::Rados::aio_create_completion());
    // 提交失败立即返回，本地版本在受理后才递增。
    if (int rc = ioctx.aio_operate(ext.soid, aiocp.get(), &op); rc < 0) {
      d(1) << " update failure: " << cpp_strerror(rc) << dendl;
      return rc;
    }
    // 这里先推进版本，后续完成失败没有对应的回退。
    version += 1;
    // 扩容必须先确认上界，才能让数据写越过旧范围。
    if (allocated != new_allocated) {
      /* we need to wait so we don't have dangling extents */
      d(10) << "waiting for allocated update" << dendl;
      // 就地等待元数据操作完成，避免新分片落在已登记范围之外。
      aiocp->wait_for_complete();
      // 收到负结果时阻止调用方继续使用新范围。
      if (int rc = aiocp->get_return_value(); rc < 0) {
        d(1) << " update failure: " << cpp_strerror(rc) << dendl;
        return rc;
      }
      // 已检查的句柄无需再入队，随后启用新上界。
      aiocp.reset();
      allocated = new_allocated;
    }
    // 仅改长度时把完成检查交给后续队列收割。
    if (aiocp) {
      aios.emplace(std::move(aiocp));
    }
    // 发布长度后立即更新本地视图，即使对应写仍在途。
    if (update_size) {
      size = new_size;
      // 清除的是待提交标记，实际成败仍要看完成结果。
      size_dirty = false;
      // 以新长度重新计算是否能释放多余尾对象。
      return maybe_shrink_alloc();
    }
  }
  return 0;
}

// 按对象边界拆分 SQLite 写请求，返回已提交字节数或提交阶段错误。
ssize_t SimpleRADOSStriper::write(const void* data, size_t len, uint64_t off)
{
  d(5) << off << "~" << len << dendl;

  // 续租已失败时拒绝再向旧连接提交数据。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  // 用文件偏移加长度得到写入末端，超过上界必须先登记。
  if (allocated < (len+off)) {
    // 本次只扩分配范围，待所有分片受理后再决定是否增长逻辑长度。
    if (int rc = set_metadata(len+off, false); rc < 0) {
      return rc;
    }
  }

  // 已提交字节数同时用作输入缓冲区和文件位置的增量。
  size_t w = 0;
  int write_err = 0;
  // 每轮只提交剩余区间在当前对象内的部分。
  while ((len-w) > 0) {
    // 将文件偏移转换成对象名、对象内偏移和本段字节数。
    auto ext = get_next_extent(off+w, len-w);
    // 不安装用户回调，每段由独立完成句柄保存结果。
    auto aiocp = aiocompletionptr(librados::Rados::aio_create_completion());
    bufferlist bl;
    // 复制当前片段，使 SQLite 返回后可以复用原缓冲区。
    bl.append((const char*)data+w, ext.len);
    // C++ 接口交给 IoCtxImpl 登记并向 Objecter 提交，返回零不保证写入成功。
    if (int rc = ioctx.aio_write(ext.soid, aiocp.get(), bl, ext.len, ext.off); rc < 0) {
      // 停止提交余下分片，此前已受理的写仍可能生效。
      write_err = rc;
      break;
    }
    // 将句柄移交给本文件队列，与 IoCtxImpl 内部的在途登记分开。
    aios.emplace(std::move(aiocp));
    // 只有受理成功的分片才计入提交进度。
    w += ext.len;
  }

  // 轮询只清理连续完成的队首，完成错误保存在 aios_failure 中。
  wait_for_aios(false); // clean up finished completions

  // 即使前几段已提交，仍返回提交错误并跳过本次长度更新。
  if (write_err) {
    d(-1) << "write failed: " << cpp_strerror(write_err) << dendl;
    return write_err;
  }

  // 覆盖原范围不会缩短文件，只有越过原末尾才需同步新长度。
  if (size < (len+off)) {
    size = len+off;
    // 先让本地查询看见增长，脏标志留给 flush 合并发布。
    size_dirty = true;
    d(10) << " dirty size: " << size << dendl;
  }

  // 返回值没有包含逐对象完成结果。
  return (ssize_t)w;
}

// 先并行提交各段读取，再按文件顺序拼接实际返回的数据。
ssize_t SimpleRADOSStriper::read(void* data, size_t len, uint64_t off)
{
  d(5) << off << "~" << len << dendl;

  // 租约失效时拒绝继续使用本句柄读取。
  if (blocklisted.load()) {
    return -EBLOCKLISTED;
  }

  // 提交阶段按请求字节数推进，收取阶段再按实读字节数累计。
  size_t r = 0;
  // Don't use std::vector to store bufferlists (e.g for parallelizing aio_reads),
  // as they are being moved whenever the vector resizes
  // and will cause invalidated references.
  // 每一项将输出缓冲链和对应的完成句柄放在一起。
  std::deque<std::pair<bufferlist, aiocompletionptr>> reads;
  // 按剩余区间逐对象切分，后段无需等待前段应答。
  while ((len-r) > 0) {
    auto ext = get_next_extent(off+r, len-r);
    // 先在双端队列中固定输出位置，再将其地址交给异步读。
    auto& [bl, aiocp] = reads.emplace_back();
    aiocp = aiocompletionptr(librados::Rados::aio_create_completion());
    // 提交错误直接返回，这条路径不会逐一等待先前已提交的读。
    if (int rc = ioctx.aio_read(ext.soid, aiocp.get(), &bl, ext.len, ext.off); rc < 0) {
      d(1) << " read failure: " << cpp_strerror(rc) << dendl;
      return rc;
    }
    // 以本次请求长度定位下一段，此时还不知道实际读到多少。
    r += ext.len;
  }

  // 从输出缓冲区开头重新累计复制位置。
  r = 0;
  // 即使完成顺序不同，也按原始提交顺序取出结果。
  for (auto& [bl, aiocp] : reads) {
    // 等待该段完成后再访问接收缓冲链。
    aiocp->wait_for_complete();
    // 任一段失败即返回错误，已复制的前缀不会回滚，也不再等待余项。
    if (int rc = aiocp->get_return_value(); rc < 0) {
      d(1) << " read failure: " << cpp_strerror(rc) << dendl;
      return rc;
    }
    // 仅复制实际返回的数据，后续段紧接已复制的前缀。
    bl.begin().copy(bl.length(), ((char*)data)+r);
    r += bl.length();
  }
  // 总量允许小于请求长度，SQLite 层负责末尾补零和短读通知。
  ceph_assert(r <= len);

  return r;
}

int SimpleRADOSStriper::print_lockers(std::ostream& out)
{
  int exclusive;
  std::string tag;
  std::list<librados::locker_t> lockers;
  auto ext = get_first_extent();
  if (int rc = ioctx.list_lockers(ext.soid, primary, &exclusive, &tag, &lockers); rc < 0) {
    d(1) << " list_lockers failure: " << cpp_strerror(rc) << dendl;
    return rc;
  }
  if (lockers.empty()) {
    out << " primary: none";
  } else {
    out << " primary: exclusive=" << exclusive  << " tag=" << tag << " lockers=[";
    bool first = true;
    for (const auto& l : lockers) {
      if (!first) out << ",";
      out << l.client << ":" << l.cookie << ":" << l.address;
    }
    out << "]";
  }

  if (int rc = get_metadata(); rc < 0) {
    return rc;
  }

  out << " " << *this;

  return 0;
}

/* Do lock renewal in a separate thread: while it's unlikely sqlite chews on
 * something for multiple seconds without calling into the VFS (where we could
 * initiate a lock renewal), it's not impossible with complex queries. Also, we
 * want to allow "PRAGMA locking_mode = exclusive" where the application may
 * not use the sqlite3 database connection for an indeterminate amount of time.
 */
// 即使 SQLite 长时间没有调用文件接口，也按当前锁类型维持租约。
void SimpleRADOSStriper::lock_keeper_main(void)
{
  d(20) << dendl;
  // 所有逻辑等级都续租同一个首对象主锁。
  const auto ext = get_first_extent();
  // 析构方置位后，线程在下一次循环检查时退出。
  while (!shutdown) {
    d(20) << "tick" << dendl;
    // 与前台升降锁互斥，避免依据旧等级续租已经转换的主锁。
    std::unique_lock lock(lock_keeper_mutex);
    auto now = clock::now();
    // 以最近成功取得或续租的时刻计算间隔。
    auto since = now-last_renewal;

    // 空闲句柄保留线程但不发锁请求，刚完成升级也无需立即续租。
    if (since >= lock_keeper_interval && locked > LockLevel::None) {
      d(10) << "renewing lock" << dendl;
      // 传给集群的是租约有效期，与后台检查间隔分开。
      auto tv = ceph::to_timeval(lock_keeper_timeout);
      int rc = 0;
      // 独占阶段要求原独占租约仍存在，不能在丢锁后重新创建。
      if (locked >= LockLevel::Exclusive) {
        rc = ioctx.lock_exclusive(ext.soid, primary, cookie.to_string(), lockdesc, &tv, LIBRADOS_LOCK_FLAG_MUST_RENEW);
      // Reserved 和 Pending 的底层锁仍是共享租约。
      } else if (locked >= LockLevel::Shared) {
        rc = ioctx.lock_shared(ext.soid, primary, cookie.to_string(), "", lockdesc, &tv, LIBRADOS_LOCK_FLAG_MUST_RENEW);
      }
      // 任何续租错误都使该句柄失去继续访问的依据。
      if (rc) {
        /* If lock renewal fails, we cannot continue the application. Return
         * -EBLOCKLISTED for all calls into the striper for this instance, even
         * if we're not actually blocklisted.
         */
        d(-1) << "lock renewal failed: " << cpp_strerror(rc) << dendl;
        // 向前台发布停用标记并结束线程，不在后台重新争锁。
        blocklisted = true;
        break;
      }
      // 只在续租成功后重置本地计时起点。
      last_renewal = clock::now();
    }

    // 等待时释放互斥量供前台转换锁，超时或被唤醒后再取回。
    lock_keeper_cvar.wait_for(lock, lock_keeper_interval);
  }
}

// 在升级条件不再满足时核实写者是否仍有租约，再尝试接管。
int SimpleRADOSStriper::recover_lock()
{
  d(5) << "attempting to recover lock" << dendl;

  // 写者登记和实际持锁名单必须来自同一首对象。
  const auto ext = get_first_extent();

  librados::ObjectReadOperation op;
  int prval_excl = 0;
  int prval_lockers = 0;
  bufferlist bl_excl;
  bufferlist bl_lockers;

  // 将地址属性和主锁查询放入同一个读操作，减少跨次读取的状态变化。
  op.getxattr(XATTR_EXCL, &bl_excl, &prval_excl);
  rados::cls::lock::get_lock_info_start(&op, primary, &bl_lockers, &prval_lockers);

  bufferlist out_bl;
  // 同步取回两项结果，尚未对原写者采取任何动作。
  if (int rc = ioctx.operate(ext.soid, &op, &out_bl); rc < 0) {
    // 对象或属性消失可能是并发清理，交回争锁循环重判。
    if (rc == -ENOENT || rc == -ENODATA) {
      d(20) << "someone else cleaned up?" << dendl;
      return -EBUSY;
    } else {
      d(-1) << "could not recover exclusive locker" << dendl;
      // 无法核实写者时不能继续接管。
      return -EIO;
    }
  }

  // 地址读取失败或为空时没有可用于条件清理的写者身份。
  if (prval_excl < 0 || bl_excl.length() == 0) {
    return -EBUSY; // Cleaned up
  }
  // 保存本次观察到的原始文本，后续清理要逐字节比较。
  exclusive_holder = bl_excl.to_str();

  // 没有写者地址时按争用处理。
  if (exclusive_holder.empty()) {
    d(5) << "someone else cleaned up" << dendl;
    return -EBUSY;
  }
  entity_addrvec_t excl_addrv;
  // 要求能解析出至少一个网络地址，避免用无效身份判断失活。
  if (!excl_addrv.parse(exclusive_holder.c_str()) || excl_addrv.v.empty()) {
    d(-1) << "failed to parse exclusive holder address: " << exclusive_holder << dendl;
    return -EINVAL;
  }

  // 主锁查询失败不能当作持锁名单为空。
  if (prval_lockers < 0) {
    d(-1) << "failed to get lock info: " << cpp_strerror(prval_lockers) << dendl;
    return -EIO;
  }

  auto it = bl_lockers.cbegin();
  std::map<rados::cls::lock::locker_id_t, rados::cls::lock::locker_info_t> lockers;
  ClsLockType lock_type;
  std::string tag;
  // 解码主锁持有者，用其中的网络地址核对写者登记。
  if (int rc = rados::cls::lock::get_lock_info_finish(&it, &lockers, &lock_type, &tag); rc < 0) {
    d(-1) << "failed to get lock info: " << cpp_strerror(rc) << dendl;
    return rc;
  }

  bool active = false;
  // 遍历所有持锁者，不能只检查第一把共享锁。
  for (const auto& [locker_id, l] : lockers) {
    d(20) << "locker " << locker_id << ": " << l.addr << dendl;
    // 写者可能有多个地址，任一近似匹配就视为仍在持锁。
    for (const auto& a : excl_addrv.v) {
      if (l.addr.probably_equals(a)) {
        d(15) << "  found locker: " << a << dendl;
        active = true;
        break;
      }
    }
    // 找到匹配后无需再检查其他租约。
    if (active) {
      break;
    }
  }

  // 有活动持锁者时保留登记，让上层按超时预算重试。
  if (active) {
    d(5) << "exclusive lock holder " << exclusive_holder << " is still active" << dendl;
    return -EBUSY;
  }

  d(5) << "exclusive lock holder " << exclusive_holder << " is dead, recovering" << dendl;

  // 仅在配置启用时要求先隔离失去租约的旧写者。
  if (blocklist_the_dead) {
    // 借用当前连接向监视器提交地址隔离请求。
    auto R = librados::Rados(ioctx);
    std::string_view b = "blocklist";
retry:
    // 逐个处理地址，兼容旧命令名时从头再遍历。
    for (auto& a : excl_addrv.v) {
      CachedStackStringStream css;
      *css << "{\"prefix\":\"osd " << b << "\", \"" << b << "op\":\"add\",";
      *css << "\"addr\":\"";
      *css << a;
      *css << "\"}";
      std::vector<std::string> cmd = {css->str()};
      d(5) << "sending blocklist command: " << cmd << dendl;
      std::string out;
      // 等监视器接受本地址的请求后才处理下一个。
      if (int rc = R.mon_command(css->str(), bufferlist(), nullptr, &out); rc < 0) {
        // 新命令名不被接受时仅切换一次旧拼写。
        if (rc == -EINVAL && b == "blocklist") {
          b = "blacklist";
          goto retry;
        }
        d(-1) << "Cannot proceed with recovery because I have failed to blocklist the old client: " << cpp_strerror(rc) << ", out = " << out << dendl;
        // 隔离未全部成功就停止，不能继续清除写者登记。
        return -EIO;
      }
    }
    /* Ensure our osd_op requests have the latest epoch. */
    // 等待客户端追上最新映射，此处没有检查等待返回值。
    R.wait_for_latest_osdmap();
  }

  d(5) << "attempting to clean up the lock state" << dendl;
  {
    auto op = librados::ObjectWriteOperation();
    // 将配置的租期换成对象锁接口要求的时间格式。
    auto tv = ceph::to_timeval(lock_keeper_timeout);
    utime_t duration; duration.set_from_timeval(&tv);
    // 接管者可能已经持有共享锁，允许续用同一凭据。
    int flags = LOCK_FLAG_MAY_RENEW;
    // 只清理刚才核实过的地址，避免覆盖已经接手的新写者。
    op.cmpxattr(XATTR_EXCL, LIBRADOS_CMPXATTR_OP_EQ, str2bl(exclusive_holder));
    // 清空占位并恢复允许共享读的状态。
    op.setxattr(XATTR_EXCL, bufferlist());
    op.setxattr(XATTR_STATE, state2bl(LockLevel::Shared));
    // 同批取得或续用本实例的共享租约。
    rados::cls::lock::lock(&op, primary, ClsLockType::SHARED, cookie.to_string(), "", lockdesc, duration, flags);
    // 由首对象一次执行比较、属性修改和主锁操作。
    if (int rc = ioctx.operate(ext.soid, &op); rc < 0) {
      // 比较不符时交给外层重试，不再清理变化后的登记。
      if (rc == -ECANCELED) {
        d(5) << "another client recovered the lock concurrently" << dendl;
        return -ECANCELED;
      } else {
        d(-1) << "could not recover lock: " << cpp_strerror(rc) << dendl;
        // 其余失败统一当作恢复过程的输入输出错误。
        return -EIO;
      }
    }
    // 成功后按共享锁重置续租起点，目标更高时仍需继续升级。
    last_renewal = clock::now();
    locked = LockLevel::Shared;
    d(5) << "cleaned up lock state and acquired Shared lock" << dendl;
  }

  return 0;
}

// 将 SQLite 的目标等级转换成首对象上的主锁与属性条件。
int SimpleRADOSStriper::lock(LockLevel ilock)
{
  using enum LockLevel;

  d(5) << "locked=" << std::to_underlying(locked) << " ilock=" << std::to_underlying(ilock) << dendl;

  // 保留进入时的级别用于回退，下一步可临时改为 Pending。
  LockLevel const initial_lock = locked;
  LockLevel const target_lock = ilock;
  LockLevel next_lock = ilock;

  /* Recursive locks are a bug. */
  // 同级请求应由 VFS 消化，底层拒绝重复申请。
  if (target_lock == initial_lock) {
    return -EINVAL;
  }
  /* Cannot directly request Pending. */
  // Pending 仅供独占争用时内部过渡。
  if (target_lock == Pending) {
    return -EINVAL;
  }
  /* Cannot downgrade */
  // 降级必须走会检查写入结果的解锁路径。
  if (target_lock < initial_lock) {
    return -EINVAL;
  }
  /* Exclusive from Shared or higher */
  // 申请写者资格前必须至少持有共享锁。
  if (target_lock >= Reserved && initial_lock < Shared) {
    return -EINVAL;
  }

  // 所有重试共用同一个单调计时起点。
  auto start_time = std::chrono::steady_clock::now();
  auto last_print_time = start_time;
  bool first_print = true;
  auto ext = get_first_extent();
  // 主锁租期来自续租配置，与本次争用预算无关。
  auto tv = ceph::to_timeval(lock_keeper_timeout);
  utime_t duration; duration.set_from_timeval(&tv);

  // 无锁起步时先读取最新的写者代次等属性。
  if (locked == None) {
    // 读取失败时尚未发出加锁操作。
    if (int rc = get_metadata(); rc < 0) {
      return rc;
    }
  }

  // 中间等级成功后继续尝试，直到到达原始目标。
  while (locked < target_lock) {
    // 每轮都检查等待期间后台是否已宣布租约失效。
    if (blocklisted.load()) {
      return -EBLOCKLISTED;
    }
    // 持锁构造并执行本轮转换，防止续租线程同时按旧类型操作。
    std::unique_lock l(lock_keeper_mutex);

    auto op = librados::ObjectWriteOperation();
    // 升级时允许复用本实例已有的主锁凭据。
    int flags = LOCK_FLAG_MAY_RENEW;

    /* XXX N.B.: CMPXATTR is weird. It is read as:
     *    <arg> OP <ondisk>
     */

    // 共享读者可与预留写者并存。
    if (next_lock == Shared) {
      d(10) << "escalating to Shared" << dendl;
      /* allow Shared lock if lock state < Pending */
      // 将共享租约和状态比较绑定到同一操作。
      rados::cls::lock::lock(&op, primary, ClsLockType::SHARED, cookie.to_string(), "", lockdesc, duration, flags);
      // 左操作数是传入的 Pending，因此磁盘状态必须严格低于它。
      op.cmpxattr(XATTR_STATE, LIBRADOS_CMPXATTR_OP_GT, state2bl(LockLevel::Pending));
    // 预留阶段占用写者名额，但不排斥其他读者。
    } else if (next_lock == Reserved) {
      d(10) << "escalating to Reserved" << dendl;
      /* allow Reserve lock if lock state < Reserved */
      // 延续共享主锁，写者唯一性还依赖下方的地址比较。
      rados::cls::lock::lock(&op, primary, ClsLockType::SHARED, cookie.to_string(), "", lockdesc, duration, flags);
      // 仅当现有状态低于 Reserved 才能登记预留。
      op.cmpxattr(XATTR_STATE, LIBRADOS_CMPXATTR_OP_GT, state2bl(LockLevel::Reserved));
      op.setxattr(XATTR_STATE, state2bl(LockLevel::Reserved));
    // 独占遇忙后尝试先挡住新读者。
    } else if (next_lock == Pending) {
      d(10) << "escalating to Pending" << dendl;
      /* allow Pending lock if lock state <= Reserved */
      // 等已有读者退出时仍持有共享租约。
      rados::cls::lock::lock(&op, primary, ClsLockType::SHARED, cookie.to_string(), "", lockdesc, duration, flags);
      // 只允许从不高于 Reserved 的状态进入 Pending。
      op.cmpxattr(XATTR_STATE, LIBRADOS_CMPXATTR_OP_GTE, state2bl(LockLevel::Reserved));
      op.setxattr(XATTR_STATE, state2bl(LockLevel::Pending));
    // 直接升级或等待后重试都在此申请独占。
    } else if (next_lock == Exclusive) {
      d(10) << "escalating to Exclusive" << dendl;
      /* allow Exclusive lock if Shared <= lock state <= Pending */
      // 申请独占主锁，由对象锁检查是否还有冲突的持有者。
      rados::cls::lock::lock(&op, primary, ClsLockType::EXCLUSIVE, cookie.to_string(), "", lockdesc, duration, flags);
      // 传入下界和上界分别与磁盘值比较，允许 Shared 到 Pending。
      op.cmpxattr(XATTR_STATE, LIBRADOS_CMPXATTR_OP_LTE, state2bl(LockLevel::Shared));
      op.cmpxattr(XATTR_STATE, LIBRADOS_CMPXATTR_OP_GTE, state2bl(LockLevel::Pending));
      // 要求读到的代次仍有效，阻止沿用旧视图取得独占。
      op.cmpxattr(XATTR_WRITE_EPOCH, LIBRADOS_CMPXATTR_OP_EQ, uint2bl(write_epoch));
      // 同批发布独占状态并推进写者代次。
      op.setxattr(XATTR_STATE, state2bl(LockLevel::Exclusive));
      op.setxattr(XATTR_WRITE_EPOCH, uint2bl(write_epoch + 1));
    }

    // 首次跨入写者等级时必须争取空的地址槽。
    if (locked < Reserved && next_lock >= Reserved) {
      op.cmpxattr(XATTR_EXCL, LIBRADOS_CMPXATTR_OP_EQ, bufferlist());
      // 登记当前连接地址，供后续升级、降级和失活恢复核对。
      op.setxattr(XATTR_EXCL, str2bl(myaddrs));
    // 已经占位的句柄必须证明写者地址仍属于自己。
    } else if (locked >= Reserved) {
      op.cmpxattr(XATTR_EXCL, LIBRADOS_CMPXATTR_OP_EQ, str2bl(myaddrs));
    }

    // 首对象复合操作成功后才能更新本地等级和续租起点。
    if (int rc = ioctx.operate(ext.soid, &op); rc == 0) {
      locked = next_lock;
      last_renewal = clock::now();
      // 只在独占成功后跟进已经写到首对象的新代次。
      if (next_lock >= Exclusive) {
        write_epoch++;
      }
      // 到达最终目标才退出，否则从过渡等级继续。
      if (locked == target_lock) {
        break;
      } else {
        // 取得 Pending 后立即重试原始独占请求。
        next_lock = target_lock;
        continue; /* continue to next_lock */
      }
    // 主锁冲突与属性比较失败采用不同恢复路径。
    } else if (rc == -EBUSY) {
      d(10) << "lock is busy" << dendl;
      // 尚未进入 Pending 的独占申请遇忙时先尝试限制新读者。
      if (next_lock == Exclusive && locked <= Reserved) {
        d(20) << "will try to promote to Pending" << dendl;
        next_lock = Pending;
        continue;
      }
    // 条件比较失败说明所依据的属性已不再满足升级要求。
    } else if (rc == -ECANCELED) {
      // 已占位时按失去预留处理，停用句柄以防继续写入。
      if (locked >= Reserved) {
        blocklisted = true;
        return -EBLOCKLISTED; /* We lost our reservation */
      }
      // 未占位才尝试辨别遗留写者，仍持有续租互斥量。
      switch (int rc = recover_lock()) {
        case 0:
          /* we now have Shared, retry */
          // 恢复成功至少持有共享锁，回到循环重新判断目标。
          ceph_assert(locked == Shared);
          continue;
        // 并发清理或写者仍活跃都转入统一的争用等待。
        case -ECANCELED:
        case -EBUSY:
          break;
        default:
          // 恢复硬错误时尝试撤销中间升级，返回原恢复错误。
          if (locked > initial_lock) {
            _unlock(initial_lock);
          }
          return rc;
      }
    } else {
      d(-1) << " lock failed: " << cpp_strerror(rc) << dendl;
      // 其他提交错误也只回退本轮新增的等级，忽略回退返回值。
      if (locked > initial_lock) {
        _unlock(initial_lock);
      }
      return rc;
    }

    ceph_assert(target_lock != locked);

    auto now = std::chrono::steady_clock::now();
    // 争用时间以毫秒计，包含先前各次对象操作耗时。
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - start_time);

    // 零预算在进入此检查时立即超时，不限制单次远端操作耗时。
    if (elapsed >= acquire_timeout) {
      d(10) << "acquire_timeout exceeded" << dendl;
      // 只有本次已改变等级时才需判断是否撤回。
      if (locked > initial_lock) {
        switch (initial_lock) {
          /* Here are the cases:
           *   initial_lock = None                               -> target_lock must be Shared, no need to unwind
           *   initial_lock = Shared, target_lock = Reserved     -> this branch is unreachable
           *   initial_lock = Shared, target_lock = Exclusive    -> unwind back to Shared, Reserved/Pending is invalid intermediate
           *   initial_lock = Reserved, target_lock = Exclusive  -> intermediate Pending is okay/expected
           *   initial_lock = Pending, target_lock = Exclusive   -> no change to lock state
           *   initial_lock = *, target_lock = Pending           -> illegal (checked at start)
           */
          // 从无锁到共享没有合法中间等级。
          case None:
            ceph_assert(target_lock == Shared);
            ceph_abort("No intermediate state between None and Shared");
            break;
          // 从共享直升独占失败时不能遗留写者占位。
          case Shared:
            d(10) << "unwinding back to original lock state: " << std::to_underlying(initial_lock) << dendl;
            ceph_assert(target_lock == Exclusive);
            ceph_assert(Reserved <= locked && locked <= Pending);
            // 仍持有互斥量，直接调用内部降级函数尝试恢复共享。
            _unlock(initial_lock);
            break;
          // 原本已预留的写者可保留 Pending，以便下一次继续争取独占。
          case Reserved:
            ceph_assert(target_lock == Exclusive);
            ceph_assert(Reserved <= locked && locked <= Pending);
            break;
          // 从 Pending 出发无法再取得低于独占的中间等级。
          case Pending:
            ceph_assert(target_lock == Exclusive);
            ceph_abort("No intermediate state after Pending on to Exclusive");
            break;
          default:
            ceph_abort("should be unreachable");
            break;
        }
      }
      // 以忙通知 SQLite，调用方可稍后重新请求。
      return -EBUSY;
    }

    if (first_print || std::chrono::duration_cast<std::chrono::milliseconds>(now - last_print_time).count() >= 500) {
      d(10) << "waiting for locks: ";
      print_lockers(*_dout);
      *_dout << dendl;
      last_print_time = now;
      first_print = false;
    }

    // 退避前释放互斥量，允许后台在前台等待期间续租。
    l.unlock();
    // 固定休眠五毫秒，不按剩余预算裁剪。
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    // 重新读取属性，避免重试时沿用旧写者代次。
    if (int rc = get_metadata(); rc < 0) {
      // 读取失败先重新与续租串行，再尝试回退临时等级。
      l.lock();
      if (locked > initial_lock) {
        _unlock(initial_lock);
      }
      return rc;
    }
    // 下一轮重新以最终目标为准。
    next_lock = target_lock;
  }

  // 拿锁后再刷新一次，取得受当前锁约束的长度和版本。
  if (int rc = get_metadata(); rc < 0) {
    // 刷新失败时重新持有互斥量，再撤销本次升级。
    std::scoped_lock l(lock_keeper_mutex);
    if (locked > initial_lock) {
      _unlock(initial_lock);
    }
    return rc;
  }

  // 首次成功后才需要启动后台线程，之后的升降级复用它。
  if (!lock_keeper.joinable()) {
    // 让新线程在前台完成持锁状态检查后才能进入续租区间。
    std::scoped_lock l(lock_keeper_mutex);
    if (locked > None) {
      // 线程引用当前实例，析构时必须等待它退出。
      lock_keeper = std::thread(&SimpleRADOSStriper::lock_keeper_main, this);
    }
  }

  d(5) << " = 0" << dendl;
  if (logger) logger->inc(P_LOCK);
  return 0;
}

// 从前台进入降级流程，串行化主锁变更和续租。
int SimpleRADOSStriper::unlock(LockLevel ilock)
{
  using enum LockLevel;

  d(5) << "ilock=" << std::to_underlying(ilock) << dendl;
  // 已失效的句柄不再尝试用旧身份改写锁状态。
  if (blocklisted.load()) return -EBLOCKLISTED;

  // 持锁覆盖写入同步和对象锁变更，期间后台不能续租。
  std::scoped_lock l(lock_keeper_mutex);
  return _unlock(ilock);
}

// 在调用方已持续租互斥量时执行正常降级或升级失败回退。
int SimpleRADOSStriper::_unlock(LockLevel ilock)
{
  using enum LockLevel;

  // 离开独占阶段前必须先检查本文件的待提交长度和在途写入。
  if (locked >= Exclusive && ilock < Exclusive) {
    // 同步失败立即返回，尚未向集群发出降级请求。
    if (int rc = flush(); rc < 0) {
      return rc;
    }
  }

  auto ext = get_first_extent();
  // 保留共享主锁时沿用配置的租期。
  auto tv = ceph::to_timeval(lock_keeper_timeout);
  utime_t duration; duration.set_from_timeval(&tv);

  auto op = librados::ObjectWriteOperation();

  // 曾取得写者资格就必须先核实首对象仍登记本连接。
  if (locked >= Reserved) {
    op.cmpxattr(XATTR_EXCL, LIBRADOS_CMPXATTR_OP_EQ, str2bl(myaddrs));
    // 退到读者或完全解锁时清空写者，并恢复允许读取的状态。
    if (ilock < Reserved) {
      op.setxattr(XATTR_EXCL, bufferlist());
      op.setxattr(XATTR_STATE, state2bl(LockLevel::Shared));
    // 退回预留时保留写者地址，重新允许新读者。
    } else if (ilock == Reserved) {
      op.setxattr(XATTR_STATE, state2bl(LockLevel::Reserved));
    // 保留 Pending 时仍要阻止新读者。
    } else if (ilock == Pending) {
      op.setxattr(XATTR_STATE, state2bl(LockLevel::Pending));
    }
  }

  // 目标仍需持锁时以相同凭据申请共享主锁。
  if (ilock >= Shared) {
    rados::cls::lock::lock(&op, primary, ClsLockType::SHARED, cookie.to_string(), "", lockdesc, duration, LOCK_FLAG_MAY_RENEW);
  } else {
    // 完全释放时仅撤销本实例凭据对应的主锁。
    rados::cls::lock::unlock(&op, primary, cookie.to_string());
  }

  // 让属性变更与主锁转换一起成功或失败。
  if (int rc = ioctx.operate(ext.soid, &op); rc < 0) {
    switch (rc) {
      // 对象消失、所有权不符或已被隔离都使本地持锁依据失效。
      case -ENOENT:
      case -ECANCELED:
      case -EBLOCKLISTED:
        blocklisted = true;
        return -EBLOCKLISTED;
      // 其他错误原样返回，不提前修改本地等级。
      default:
        return rc;
    }
  }

  // 远端操作确认后才让续租线程看到新等级。
  locked = ilock;
  d(5) << " = 0" << dendl;
  if (logger) logger->inc(P_UNLOCK);
  return 0;
}
