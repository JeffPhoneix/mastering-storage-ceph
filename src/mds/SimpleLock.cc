// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#include "SimpleLock.h"
#include "Mutation.h"
#include "include/container_ios.h"

// 按需分配写锁、独占锁、待确认集合及锁缓存共用的扩展记录。
SimpleLock::unstable_bits_t *SimpleLock::more() const {
  // 只在首次需要时分配，后续取用必须保留原持有者和计数。
  if (!_unstable)
    _unstable.reset(new unstable_bits_t);
  return _unstable.get();
}

// 检查所有扩展字段后才能回收记录，单一计数归零还不够。
void SimpleLock::try_clear_more() {
  // 仍有待确认副本或缓存节点时必须保留整块记录。
  if (_unstable && _unstable->empty()) {
    _unstable.reset();
  }
}

// 为已经通过状态检查的变更登记独占锁持有者及其客户端。
void SimpleLock::get_xlock(MutationRef who, client_t client) { 
  // 同一时刻只能有一个关联的变更，已完成阶段可只保留独占计数。
  ceph_assert(!has_xlock_by());
  // 普通锁应已切到独占态，本地锁和对端协作的锁有各自入口。
  ceph_assert(state == LOCK_XLOCK || is_locallock() ||
	      state == LOCK_LOCK /* if we are a peer */);
  // 给父缓存对象增加固定引用，防止持锁期间被回收。
  parent->get(MDSCacheObject::PIN_LOCK);
  // 每次取得独占锁都需一次对应释放。
  more()->num_xlock++;
  // 保存变更的强引用，供后续按请求判断归属。
  more()->xlock_by = who; 
  // 单独记下客户端编号，清除变更引用后仍可用于能力判断。
  more()->xlock_by_client = client;
}

// 结束当前变更的独占操作阶段，保留计数和父对象引用待正式解锁。
void SimpleLock::set_xlock_done() {
  // 只有仍关联变更的独占锁才可标记完成。
  ceph_assert(more()->xlock_by);
  // 完成阶段接受与取得时相同的本地锁和对端例外。
  ceph_assert(state == LOCK_XLOCK || is_locallock() ||
	      state == LOCK_LOCK /* if we are a peer */);
  // 本地锁不切换到分布式独占完成态。
  if (!is_locallock())
    state = LOCK_XLOCKDONE;
  // 断开对变更的强引用，此时按计数查询仍可能显示独占。
  more()->xlock_by.reset();
}

// 释放一份独占持有记录，最后一份消失时清理身份信息。
void SimpleLock::put_xlock() {
  // 允许在快照同步、对端协作和状态过渡等路径释放既有引用。
  ceph_assert(state == LOCK_XLOCK || state == LOCK_XLOCKDONE ||
	      state == LOCK_XLOCKSNAP || state == LOCK_LOCK_XLOCK ||
	      state == LOCK_LOCK  || /* if we are a leader of a peer */
	      state == LOCK_PREXLOCK || state == LOCK_SYNC ||
	      is_locallock());
  // 计数和父对象固定引用按取得次数逐一归还。
  --more()->num_xlock;
  parent->put(MDSCacheObject::PIN_LOCK);
  // 仍有独占引用时不能提前忘记客户端。
  if (more()->num_xlock == 0) {
    // 兼容未经完成标记就直接释放的路径。
    more()->xlock_by.reset();
    // 恢复无客户端哨兵，后续检查不再沿用旧身份。
    more()->xlock_by_client = -1;
    // 仅在其他扩展字段也已清空时释放内存。
    try_clear_more();
  }
}

// 返回当前变更的强引用，未分配记录或已标记完成时为空。
MutationRef SimpleLock::get_xlock_by() const {
  return have_more() ? more()->xlock_by : MutationRef();
}

void SimpleLock::dump(ceph::Formatter *f) const {
  ceph_assert(f != NULL);
  if (is_sync_and_unlocked()) {
    return;
  }

  f->open_array_section("gather_set");
  if (have_more()) {
    for(const auto &i : more()->gather_set) {
      f->dump_int("rank", i);
    }
  }
  f->close_section();

  f->dump_string("state", get_state_name(get_state()));
  f->dump_string("type", get_lock_type_name(get_type()));
  f->dump_bool("is_leased", is_leased());
  f->dump_int("num_rdlocks", get_num_rdlocks());
  f->dump_int("num_wrlocks", get_num_wrlocks());
  f->dump_int("num_xlocks", get_num_xlocks());
  f->open_object_section("xlock_by");
  if (auto mut = get_xlock_by(); mut) {
    f->dump_object("reqid", mut->reqid);
  }
  f->close_section();
}

std::list<SimpleLock> SimpleLock::generate_test_instances() {
  std::list<SimpleLock> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().set_state(LOCK_SYNC);
  return ls;
}


// 为同一缓存对象上的不同锁分配互不重叠的四位等待事件区间。
int SimpleLock::get_wait_shift() const {
  switch (get_type()) {
    // 目录项锁使用首组，其余偏移按锁类别固定分配。
    case CEPH_LOCK_DN:       return 0;
    case CEPH_LOCK_DVERSION: return 1*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_IAUTH:    return 2*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_ILINK:    return 3*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_IDFT:     return 4*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_IFILE:    return 5*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_IVERSION: return 6*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_IXATTR:   return 7*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_ISNAP:    return 8*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_INEST:    return 9*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_IFLOCK:   return 10*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_IPOLICY:  return 11*SimpleLock::WAIT_BITS;
    case CEPH_LOCK_IQUIESCE: return 12*SimpleLock::WAIT_BITS;
    // 未知锁类型没有合法等待位置，不能回退到其他锁的槽位。
    default:
      ceph_abort();
  }
}

// 返回本锁通用能力位在客户端完整能力掩码中的起始偏移。
int SimpleLock::get_cap_shift() const {
  switch (get_type()) {
    // 只有属主属性、链接、文件和扩展属性锁映射到这些能力分组。
    case CEPH_LOCK_IAUTH: return CEPH_CAP_SAUTH;
    case CEPH_LOCK_ILINK: return CEPH_CAP_SLINK;
    case CEPH_LOCK_IFILE: return CEPH_CAP_SFILE;
    case CEPH_LOCK_IXATTR: return CEPH_CAP_SXATTR;
    // 零偏移供调用者判断此锁无需参与能力收回检查。
    default: return 0;
  }
}

// 提取移位后的单组能力，屏蔽相邻分组。
int SimpleLock::get_cap_mask() const {
  switch (get_type()) {
    // 文件锁还含读写、缓冲等位，使用更宽的掩码。
    case CEPH_LOCK_IFILE: return (1 << CEPH_CAP_FILE_BITS) - 1;
    // 其他普通能力分组采用共享和独占位的宽度。
    default: return (1 << CEPH_CAP_SIMPLE_BITS) - 1;
  }
}

// 用锁侧链表节点的成员偏移建立从锁到缓存项的反向索引。
SimpleLock::unstable_bits_t::unstable_bits_t() :
  lock_caches(member_offset(MDLockCache::LockItem, item_lock)) {}

// 随扩展记录析构其容器及持有的变更引用。
SimpleLock::unstable_bits_t::~unstable_bits_t() noexcept = default;

// 把缓存项挂到此锁，供后续按锁查找需失效的缓存。
void SimpleLock::add_cache(MDLockCacheItem& item) {
  // 链接的是缓存项内嵌节点，缓存对象本身仍归原持有者。
  more()->lock_caches.push_back(&item.item_lock);
  // 标记已有缓存关联，快速查询无需遍历链表。
  state_flags |= CACHED;
}

// 解除单个缓存项与锁的关联，其他关联保留。
void SimpleLock::remove_cache(MDLockCacheItem& item) {
  auto& lock_caches = more()->lock_caches;
  // 从锁侧链表摘除该项，不销毁所属缓存。
  item.item_lock.remove_myself();
  // 仅最后一个节点消失后才能清除缓存标记。
  if (lock_caches.empty()) {
    state_flags &= ~CACHED;
    // 摘链后再判断是否还需要保留扩展记录。
    try_clear_more();
  }
}

// 为失效处理收集仍活跃的缓存，返回借用指针列表。
std::vector<MDLockCache*> SimpleLock::get_active_caches() {
  std::vector<MDLockCache*> result;
  // 没有扩展记录时直接返回空列表，避免为查询分配空间。
  if (have_more()) {
    // 逐个从锁侧节点找回所属缓存。
    for (auto it = more()->lock_caches.begin_use_current(); !it.end(); ++it) {
      auto lock_cache = (*it)->parent;
      // 已在失效流程中的缓存仍可能挂链，跳过以免重复发起。
      if (!lock_cache->invalidating)
	result.push_back(lock_cache);
    }
  }
  return result;
}

void SimpleLock::_print(std::ostream& out) const
{
  out << get_lock_type_name(get_type()) << " ";
  out << get_state_name(get_state());
  if (!get_gather_set().empty())
    out << " g=" << get_gather_set();
  {
    std::string flags;
    if (is_leased())
      flags += "l";
    if (is_cached())
      flags += "c";
    if (needs_recover())
      flags += "r";
    if (!flags.empty()) {
      out << " " << flags;
    }
  }
  if (is_rdlocked())
    out << " r=" << get_num_rdlocks();
  if (is_wrlocked())
    out << " w=" << get_num_wrlocks();
  if (is_xlocked()) {
    out << " x=" << get_num_xlocks();
    if (auto mut = get_xlock_by(); mut) {
      out << " by " << *mut;
    }
  }
#if 0
  if (is_stable())
    out << " stable";
  else
    out << " unstable";
#endif
}
