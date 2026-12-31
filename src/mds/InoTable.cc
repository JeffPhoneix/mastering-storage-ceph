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

#include "InoTable.h"
#include "MDSRank.h"

#include "include/types.h"

#include "common/config.h"
#include "common/debug.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << rank << "." << table_name << ": "

// 为当前 rank 建立独立的 inode 编号空间。
void InoTable::reset_state()
{
  // use generic range. FIXME THIS IS CRAP
  // 重置会丢弃旧的空闲区间。
  free.clear();
  //#ifdef __LP64__
  // 起点为 (rank + 1) × 2⁴⁰，每个 rank 占 2⁴⁰ 个号码，跳过最低一段。
  uint64_t start = (uint64_t)(rank+1) << 40;
  uint64_t len = (uint64_t)1 << 40;
  //#else
  //# warning this looks like a 32-bit system, using small inode numbers.
  //  uint64_t start = (uint64_t)(mds->get_nodeid()+1) << 25;
  //  uint64_t end = ((uint64_t)(mds->get_nodeid()+2) << 25) - 1;
  //#endif
  // 第二个参数是长度，末端 start 加 len 不在区间内。
  free.insert(start, len);

  // 首次预留从完整的初始号段开始。
  projected_free = free;
}

// 为创建请求预留一个号码，返回值随后可记入元数据日志。
inodeno_t InoTable::project_alloc_id(inodeno_t id) 
{
  dout(10) << "project_alloc_id " << id << " to " << projected_free << "/" << free << dendl;
  // 必须先完成初始化，且调用者要保证有号可取。
  ceph_assert(is_active());
  // 零表示自动选择最小空闲号，非零号码由调用者事先核验。
  if (!id)
    id = projected_free.range_start();
  // 先从预留视图移除，后续请求不能再次领到它。
  projected_free.erase(id);
  // 日志记录预留版本，此时可保存的版本还没有变化。
  ++projected_version;
  return id;
}
// 将单号分配应用到表，正常应答和发现号码已被占用时都可走到这里。
void InoTable::apply_alloc_id(inodeno_t id)
{
  dout(10) << "apply_alloc_id " << id << " to " << projected_free << "/" << free << dendl;
  // 预留时已改过另一份视图，此处只扣除已应用集合中的号码。
  free.erase(id);
  // 每应用一次分配就追上一个预留版本。
  ++version;
}

// 为会话补足预分配号码，允许一批跨越多个不连续的空闲区间。
void InoTable::project_alloc_ids(interval_set<inodeno_t>& ids, int want) 
{
  // 只从已启用的表中预留，调用者须保证余量足够。
  ceph_assert(is_active());
  // 每轮消耗最靠前的一段，直到剩余需求归零。
  while (want > 0) {
    inodeno_t start = projected_free.range_start();
    // 取当前连续区间的排他上界，避免跨过已占用的号码。
    inodeno_t end = projected_free.end_after(start);
    inodeno_t num = end - start;
    // 最后一段只取尚缺的数量，余下部分留给其他请求。
    if (num > (inodeno_t)want)
      num = want;
    // 先登记占用，再把同一段交给请求记录。
    projected_free.erase(start, num);
    ids.insert(start, num);
    // 按实际取到的号码个数递减，下一轮重新定位首段。
    want -= num;
  }
  dout(10) << "project_alloc_ids " << ids << " to " << projected_free << "/" << free << dendl;
  // 递增在循环外，传零也会占一个版本，正常补号路径要求结果非空。
  ++projected_version;
}
// 应答路径把整批预分配号码交给会话时同步更新表。
void InoTable::apply_alloc_ids(interval_set<inodeno_t>& ids)
{
  dout(10) << "apply_alloc_ids " << ids << " to " << projected_free << "/" << free << dendl;
  // 即便覆盖多段也只对应一次预留。
  free.subtract(ids);
  ++version;
}


// 会话关闭或清理时先将待归还号码提供给后续预留。
void InoTable::project_release_ids(const interval_set<inodeno_t>& ids) 
{
  dout(10) << "project_release_ids " << ids << " to " << projected_free << "/" << free << dendl;
  // 已应用视图仍保持原样，待相应日志回调再归还。
  projected_free.insert(ids);
  ++projected_version;
}
// 将已记日志的归还操作纳入下一份表快照。
void InoTable::apply_release_ids(const interval_set<inodeno_t>& ids) 
{
  dout(10) << "apply_release_ids " << ids << " to " << projected_free << "/" << free << dendl;
  // 只更新已应用区间，避免覆盖后续请求对这些号码的新预留。
  free.insert(ids);
  ++version;
}


//

// 上层按日志中的表版本筛过事件后，在两份视图中重放单号分配。
void InoTable::replay_alloc_id(inodeno_t id) 
{
  // 异常号码需要通过在线 MDS 报告给集群。
  ceph_assert(mds);  // Only usable in online mode

  dout(10) << "replay_alloc_id " << id << dendl;
  // 仅当表中仍有这个号码时才执行两次删除。
  if (free.contains(id)) {
    free.erase(id);
    projected_free.erase(id);
  } else {
    // 已占用时保留集合并报错，仍按一笔分配记账。
    mds->clog->error() << "journal replay alloc " << id
      << " not in free " << free;
  }
  // 重放没有独立的预留阶段，两个版本一起前进。
  projected_version = ++version;
}
// 重放一批会话预分配，容许其中部分号码已经不在空闲表。
void InoTable::replay_alloc_ids(interval_set<inodeno_t>& ids) 
{
  // 交集不完整时需要在线 MDS 记录差异。
  ceph_assert(mds);  // Only usable in online mode

  dout(10) << "replay_alloc_ids " << ids << dendl;
  interval_set<inodeno_t> is;
  // 先筛出可以安全扣除的部分，保留原请求集合供后续使用。
  is.intersection_of(free, ids);
  // 交集小于请求说明表与日志有出入。
  if (!(is==ids)) {
    mds->clog->error() << "journal replay alloc " << ids << ", only "
	<< is << " is in free " << free;
  }
  // 两份视图都只扣除交集，避免重复删除非空闲号码。
  free.subtract(is);
  projected_free.subtract(is);

  // 即使交集为空，日志中的批量操作仍对应一个版本。
  projected_version = ++version;
}
// 按日志把整批号码重新开放给分配器。
void InoTable::replay_release_ids(interval_set<inodeno_t>& ids) 
{
  dout(10) << "replay_release_ids " << ids << dendl;
  // 调用方负责按版本排除已应用的归还，随后两份集合一起更新。
  free.insert(ids);
  projected_free.insert(ids);
  projected_version = ++version;
}


// 重放日志重置时保守避开可能已分配但记录丢失的号码。
void InoTable::replay_reset()
{
  dout(10) << "replay_reset " << free << dendl;
  // 从最低空闲号起跳过一千万的编号跨度。
  skip_inos(inodeno_t(10000000));  // a lot!
  // skip_inos 内已推进一次版本，重置在此又推进一次。
  projected_free = free;
  projected_version = ++version;
}


// 按编号跨度跳过空闲号，不能把跨度当作实际扣除的个数。
void InoTable::skip_inos(inodeno_t i)
{
  dout(10) << "skip_inos was " << free << dendl;
  // 从首个空闲号码开始构造候选区间。
  inodeno_t first = free.range_start();
  interval_set<inodeno_t> s;
  s.insert(first, i);
  // 只删除与空闲表重叠的部分，已占用的空洞无需再次扣减。
  s.intersection_of(free);
  free.subtract(s);
  // 用新基线覆盖预留视图，因此不能保留独立的在途预留。
  projected_free = free;
  projected_version = ++version;
  dout(10) << "skip_inos now " << free << dendl;
}

void InoTable::dump(Formatter *f) const
{
  f->open_object_section("inotable");

  f->open_array_section("projected_free");
  for (interval_set<inodeno_t>::const_iterator i = projected_free.begin(); i != projected_free.end(); ++i) {
    f->open_object_section("range");
    f->dump_int("start", (*i).first);
    f->dump_int("len", (*i).second);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("free");
  for (interval_set<inodeno_t>::const_iterator i = free.begin(); i != free.end(); ++i) {
    f->open_object_section("range");
    f->dump_int("start", (*i).first);
    f->dump_int("len", (*i).second);
    f->close_section();
  }
  f->close_section();

  f->close_section();
}


std::list<InoTable> InoTable::generate_test_instances()
{
  std::list<InoTable> ls;
  ls.push_back(InoTable());
  return ls;
}


// 核查现存 inode 时，两份视图只要有一份仍可分配就值得检查。
bool InoTable::is_marked_free(inodeno_t id) const
{
  return free.contains(id) || projected_free.contains(id);
}

// 检查会话预分配与已应用空闲区间是否冲突。
bool InoTable::intersects_free(
    const interval_set<inodeno_t> &other,
    interval_set<inodeno_t> *intersection)
{
  interval_set<inodeno_t> i;
  // 仅使用已应用视图，以便对照恢复出的会话状态。
  i.intersection_of(free, other);
  // 调用者若需要定位冲突号码，再复制实际交集。
  if (intersection != nullptr) {
    *intersection = i;
  }
  // 只要有一个重叠号码就报告冲突。
  return !(i.empty());
}

// 把核查发现的已用号码从空闲表中移除。
bool InoTable::repair(inodeno_t id)
{
  // 预留还未全部应用时，直接修复会打乱版本对应关系。
  if (projected_version != version) {
    // Can't do the repair while other things are in flight
    return false;
  }

  // 调用者必须已经确认该号被误标为空闲。
  ceph_assert(is_marked_free(id));
  dout(10) << "repair: before status. ino = " << id << " pver =" << projected_version << " ver= " << version << dendl;
  // 同时阻止再次分配和写出错误的空闲记录。
  free.erase(id);
  projected_free.erase(id);
  // 让两份版本一起前进，由调用者另行触发保存。
  projected_version = ++version;
  dout(10) << "repair: after status. ino = " << id << " pver =" << projected_version << " ver= " << version << dendl;
  return true;
}

bool InoTable::force_consume_to(inodeno_t ino)
{
  inodeno_t first = free.range_start();
  if (first > ino)
    return false;

  skip_inos(inodeno_t(ino + 1 - first));
  return true;
}
