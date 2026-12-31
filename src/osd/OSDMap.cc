// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "OSDMap.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <iomanip>
#include <optional>
#include <random>
#include <sstream>
#include <fmt/format.h>

#include <boost/algorithm/string.hpp>

#include "common/ceph_context.h"
#include "common/config.h"
#include "common/errno.h"
#include "common/Formatter.h"
#include "common/TextTable.h"
#include "include/ceph_features.h"
#include "include/common_fwd.h"
#include "include/str_map.h"

#include "common/code_environment.h"
#include "mon/health_check.h"

#include "crush/CrushTreeDumper.h"
#include "crush/CrushWrapper.h"
#include "common/Clock.h"
#include "mon/PGMap.h"
#include "common/pick_address.h"

using std::list;
using std::make_pair;
using std::map;
using std::multimap;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::unordered_map;
using std::vector;

using ceph::decode;
using ceph::encode;
using ceph::Formatter;

#define dout_subsys ceph_subsys_osd

// 完整地图和增量分别登记对象类型，内存开销均归入地图内存池。
MEMPOOL_DEFINE_OBJECT_FACTORY(OSDMap, osdmap, osdmap);
MEMPOOL_DEFINE_OBJECT_FACTORY(OSDMap::Incremental, osdmap_inc, osdmap);


// ----------------------------------
// osd_info_t

void osd_info_t::dump(Formatter *f) const
{
  f->dump_int("last_clean_begin", last_clean_begin);
  f->dump_int("last_clean_end", last_clean_end);
  f->dump_int("up_from", up_from);
  f->dump_int("up_thru", up_thru);
  f->dump_int("down_at", down_at);
  f->dump_int("lost_at", lost_at);
}

// 按固定顺序保存单个 OSD 的状态历史，各时间边界均用地图 epoch 表示。
void osd_info_t::encode(ceph::buffer::list& bl) const
{
  using ceph::encode;
  // 首字节标识记录格式，和后面的地图版本分开编码。
  __u8 struct_v = 1;
  encode(struct_v, bl);
  // 最近一次干净区间包含起点，不包含终点。
  encode(last_clean_begin, bl);
  encode(last_clean_end, bl);
  // up_from 记录标记上线的版本，up_thru 只证明 OSD 已开始处理相应版本。
  encode(up_from, bl);
  encode(up_thru, bl);
  // down_at 记录标记下线的版本，只有另行宣告丢失才更新 lost_at。
  encode(down_at, bl);
  encode(lost_at, bl);
}

// 从当前位置消费一条历史记录，迭代器随后指向下一条数据。
void osd_info_t::decode(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  __u8 struct_v;
  // 当前实现读过版本字节后直接按固定布局取值。
  decode(struct_v, bl);
  // 恢复监视器从 OSD 上报的 mounted 和 clean_thru 取得的干净区间。
  decode(last_clean_begin, bl);
  decode(last_clean_end, bl);
  // 对等协商会用主 OSD 的 up_from 和 up_thru 判断旧区间是否可能可写。
  decode(up_from, bl);
  decode(up_thru, bl);
  decode(down_at, bl);
  decode(lost_at, bl);
}

list<osd_info_t> osd_info_t::generate_test_instances()
{
  list<osd_info_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().last_clean_begin = 1;
  o.back().last_clean_end = 2;
  o.back().up_from = 30;
  o.back().up_thru = 40;
  o.back().down_at = 5;
  o.back().lost_at = 6;
  return o;
}

ostream& operator<<(ostream& out, const osd_info_t& info)
{
  out << "up_from " << info.up_from
      << " up_thru " << info.up_thru
      << " down_at " << info.down_at
      << " last_clean_interval [" << info.last_clean_begin << "," << info.last_clean_end << ")";
  if (info.lost_at)
    out << " lost_at " << info.lost_at;
  return out;
}

// ----------------------------------
// osd_xinfo_t

void osd_xinfo_t::dump(Formatter *f) const
{
  f->dump_stream("down_stamp") << down_stamp;
  f->dump_float("laggy_probability", laggy_probability);
  f->dump_int("laggy_interval", laggy_interval);
  f->dump_int("features", features);
  f->dump_unsigned("old_weight", old_weight);
  f->dump_stream("last_purged_snaps_scrub") << last_purged_snaps_scrub;
  f->dump_int("dead_epoch", dead_epoch);
}

// 根据接收端能力选择 OSD 扩展状态的编码版本。
void osd_xinfo_t::encode(ceph::buffer::list& bl, uint64_t enc_features) const
{
  uint8_t v = 4;
  // 缺少 Octopus 特性时省去第四版追加的两个字段。
  if (!HAVE_FEATURE(enc_features, SERVER_OCTOPUS)) {
    v = 3;
  }
  ENCODE_START(v, 1, bl);
  // 下线时刻使用时间戳，区别于历史记录中的下线 epoch。
  encode(down_stamp, bl);
  // 将迟滞概率按无符号 32 位整数的满量程缩放后传输。
  __u32 lp = laggy_probability * float(0xfffffffful);
  encode(lp, bl);
  // 迟滞间隔以秒为单位，记录监视器根据下线到恢复时长更新的加权值。
  encode(laggy_interval, bl);
  // 保留该守护进程宣告的能力和先前权重，供能力求交及恢复权重使用。
  encode(features, bl);
  encode(old_weight, bl);
  // 仅第四版才追加巡检和死亡确认信息，旧版在先前权重处结束。
  if (v >= 4) {
    // 巡检用时间戳，确认死亡用地图版本，后者比单纯下线多一层确认。
    encode(last_purged_snaps_scrub, bl);
    encode(dead_epoch, bl);
  }
  ENCODE_FINISH(bl);
}

// 读取扩展状态时按发送端版本补齐缺失字段。
void osd_xinfo_t::decode(ceph::buffer::list::const_iterator& bl)
{
  DECODE_START(4, bl);
  decode(down_stamp, bl);
  __u32 lp;
  decode(lp, bl);
  // 用编码端相同的比例恢复概率，精度受量化限制。
  laggy_probability = (float)lp / (float)0xffffffff;
  decode(laggy_interval, bl);
  // 第一版没有能力位，不能据此推断支持新特性。
  if (struct_v >= 2)
    decode(features, bl);
  else
    features = 0;
  // 第三版之前没有可供恢复的旧权重。
  if (struct_v >= 3)
    decode(old_weight, bl);
  else
    old_weight = 0;
  // 旧布局没有死亡版本，回退为零。
  if (struct_v >= 4) {
    decode(last_purged_snaps_scrub, bl);
    decode(dead_epoch, bl);
  } else {
    dead_epoch = 0;
  }
  DECODE_FINISH(bl);
}

list<osd_xinfo_t> osd_xinfo_t::generate_test_instances()
{
  list<osd_xinfo_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().down_stamp = utime_t(2, 3);
  o.back().laggy_probability = .123;
  o.back().laggy_interval = 123456;
  o.back().old_weight = 0x7fff;
  return o;
}

ostream& operator<<(ostream& out, const osd_xinfo_t& xi)
{
  return out << "down_stamp " << xi.down_stamp
	     << " laggy_probability " << xi.laggy_probability
	     << " laggy_interval " << xi.laggy_interval
	     << " old_weight " << xi.old_weight
	     << " last_purged_snaps_scrub " << xi.last_purged_snaps_scrub
	     << " dead_epoch " << xi.dead_epoch;
}

// ----------------------------------
// PGTempMap

// 临时表索引指向缓冲区内的成员计数，重建时按记录偏移恢复各 PG 的指针。
#if 1

PGTempMap::PGTempMap() = default;
PGTempMap::~PGTempMap() = default;

void PGTempMap::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  uint32_t n = map.size();
  encode(n, bl);
  for (auto &p : map) {
    encode(p.first, bl);
    bl.append((char*)p.second, (*p.second + 1) * sizeof(ceph_le32));
  }
}

void PGTempMap::decode(ceph::buffer::list::const_iterator& p) {
  using ceph::decode;
  data.clear();
  map.clear();
  uint32_t n;
  decode(n, p);
  if (!n)
    return;
  auto pstart = p;
  size_t start_off = pstart.get_off();
  std::vector<std::pair<pg_t,size_t>> offsets;
  offsets.resize(n);
  for (unsigned i=0; i<n; ++i) {
    pg_t pgid;
    decode(pgid, p);
    offsets[i].first = pgid;
    offsets[i].second = p.get_off() - start_off;
    uint32_t vn;
    decode(vn, p);
    p += vn * sizeof(int32_t);
  }
  size_t len = p.get_off() - start_off;
  pstart.copy(len, data);
  if (data.get_num_buffers() > 1) {
    data.rebuild();
  }
  //map.reserve(n);
  char *start = data.c_str();
  for (auto i : offsets) {
    map.insert(map.end(), std::make_pair(i.first, (ceph_le32*)(start + i.second)));
  }
}

void PGTempMap::set(pg_t pgid, const mempool::osdmap::vector<int32_t>& v) {
  using ceph::encode;
  size_t need = sizeof(ceph_le32) * (1 + v.size());
  if (need < data.get_append_buffer_unused_tail_length()) {
    ceph::buffer::ptr z(data.get_append_buffer_unused_tail_length());
    z.zero();
    data.append(z.c_str(), z.length());
  }
  encode(v, data);
  map[pgid] = (ceph_le32*)(data.back().end_c_str()) - (1 + v.size());
}

mempool::osdmap::vector<int32_t> PGTempMap::get(pg_t pgid) {
  mempool::osdmap::vector<int32_t> v;
  ceph_le32 *p = map[pgid];
  size_t n = *p++;
  v.resize(n);
  for (size_t i = 0; i < n; ++i, ++p) {
    v[i] = *p;
  }
  return v;
}

#endif

// ----------------------------------
// OSDMap::Incremental

// 构造目标版本的空增量，负值表示对应全局属性沿用旧图。
OSDMap::Incremental::Incremental(epoch_t e) :
  encode_features(0),
  epoch(e), new_pool_max(-1), new_flags(-1), new_max_osd(-1),
  have_crc(false), full_crc(0), inc_crc(0) {
}

// 从缓冲区起点解出增量，调用方无需维护游标。
OSDMap::Incremental::Incremental(ceph::buffer::list &bl) {
  auto p = std::cbegin(bl);
  decode(p);
}

// 从外部游标读取一份增量并推进到其末尾。
OSDMap::Incremental::Incremental(ceph::buffer::list::const_iterator &p) {
  decode(p);
}

OSDMap::Incremental::~Incremental() = default;

// 以旧图为基准计算移出放置集合的净增量。
int OSDMap::Incremental::get_net_marked_out(const OSDMap *previous) const
{
  int n = 0;
  // 只统计权重跨越零值的变化，非零权重之间的调整不改变成员数。
  for (auto &weight : new_weight) {
    if (weight.second == CEPH_OSD_OUT && !previous->is_out(weight.first))
      n++;  // marked out
    else if (weight.second != CEPH_OSD_OUT && previous->is_out(weight.first))
      n--;  // marked in
  }
  return n;
}

// 根据状态翻转位估算下线数的净变化。
int OSDMap::Incremental::get_net_marked_down(const OSDMap *previous) const
{
  int n = 0;
  for (auto &state : new_state) { // 
    // 这里只统计显式携带 UP 位的翻转，应用阶段兼容的零掩码不会计入。
    if (state.second & CEPH_OSD_UP) {
      if (previous->is_up(state.first))
	n++;  // marked down
      else
	n--;  // marked up
    }
  }
  return n;
}

// 只在本次新增或替换的 UUID 中反查编号，未命中返回负值。
int OSDMap::Incremental::identify_osd(uuid_d u) const
{
  for (auto &uuid : new_uuid)
    if (uuid.second == u)
      return uuid.first;
  return -1;
}

// 把基础池的快照和应用属性同步到同一增量内的缓存层。
int OSDMap::Incremental::propagate_base_properties_to_tiers(CephContext *cct,
							    const OSDMap& osdmap)
{
  // 必须紧接基准图，才能用旧图补出未单独修改的层。
  ceph_assert(epoch == osdmap.get_epoch() + 1);

  // 只从有下属层的变更池向下传播。
  for (auto &new_pool : new_pools) {
    if (!new_pool.second.tiers.empty()) {
      pg_pool_t& base = new_pool.second;

      // 单独查找本轮删除的快照区间，避免把历史记录当成新增删除。
      auto new_rem_it = new_removed_snaps.find(new_pool.first);

      for (const auto &tier_pool : base.tiers) {
	const auto &r = new_pools.find(tier_pool);
	pg_pool_t *tier = 0;
	// 层尚未进入增量时，先从旧图取得完整配置。
	if (r == new_pools.end()) {
	  const pg_pool_t *orig = osdmap.get_pg_pool(tier_pool);
	  // 缺失被引用的层时终止，前面已填入的增量项不会自动撤销。
	  if (!orig) {
	    lderr(cct) << __func__ << " no pool " << tier_pool << dendl;
	    return -EIO;
	  }
	  // 在增量副本上修改，保留旧图供其他读取者使用。
	  tier = get_new_pool(tier_pool, orig);
	} else {
	  // 复用本轮已修改的层，保留其余待提交属性。
	  tier = &r->second;
	}
	// 反向引用必须指回当前基础池，否则拒绝跨池传播。
	if (tier->tier_of != new_pool.first) {
	  lderr(cct) << __func__ << " " << r->first << " tier_of != " << new_pool.first << dendl;
	  return -EIO;
	}

        ldout(cct, 10) << __func__ << " from " << new_pool.first << " to "
                       << tier_pool << dendl;
	// 快照序列、版本、存量与删除记录必须属于同一视图。
	tier->snap_seq = base.snap_seq;
	tier->snap_epoch = base.snap_epoch;
	tier->snaps = base.snaps;
	tier->removed_snaps = base.removed_snaps;
	// 只合入两种快照模式位，保留缓存层自己的其他标志。
	tier->flags |= base.flags & (pg_pool_t::FLAG_SELFMANAGED_SNAPS|
				     pg_pool_t::FLAG_POOL_SNAPS);

	// 把本次删除区间也登记到对应层的增量中。
	if (new_rem_it != new_removed_snaps.end()) {
	  new_removed_snaps[tier_pool] = new_rem_it->second;
	}

	// 层继承基础池的应用元数据。
	tier->application_metadata = base.application_metadata;
      }
    }
  }
  return 0;
}

// ----------------------------------
// OSDMap

// 从零版本空图起步，首次应用增量时确立集群身份。
OSDMap::OSDMap() : epoch(0), 
	     pool_max(0),
	     flags(0),
	     // 已存在、在线和参与放置的数量分别维护，不能用编号上界代替。
	     num_osd(0), num_up_osd(0), num_in_osd(0),
	     max_osd(0),
	     // 地址、临时映射和身份表可由多个地图副本共享。
	     osd_addrs(std::make_shared<addrs_s>()),
	     pg_temp(std::make_shared<PGTempMap>()),
	     primary_temp(std::make_shared<mempool::osdmap::map<pg_t,int32_t>>()),
	     osd_uuid(std::make_shared<mempool::osdmap::vector<uuid_d>>()),
	     // 集群快照名只在标记它的版本有效。
	     cluster_snapshot_epoch(0),
	     new_blocklist_entries(false),
	     cached_up_osd_features(0),
	     // 初始图还没有可验证的编码校验值。
	     crc_defined(false), crc(0),
	     crush(std::make_shared<CrushWrapper>()),
	     stretch_mode_enabled(false), stretch_bucket_count(0),
	     degraded_stretch_mode(0), recovering_stretch_mode(0), stretch_mode_bucket(0) {
}

OSDMap::~OSDMap() = default;

// 默认复制会共享指针成员，需要独立修改时另见 deepish_copy_from。
OSDMap::OSDMap(const OSDMap& other) = default;
OSDMap& OSDMap::operator=(const OSDMap& other) = default;

// 全局、单盘、祖先桶或设备类任一层禁止上线即生效。
bool OSDMap::is_noup(int osd) const {
  if (test_flag(CEPH_OSDMAP_NOUP)) // global?
    return true;
  if (is_noup_by_osd(osd)) // by osd?
    return true;
  if (get_osd_crush_node_flags(osd) & CEPH_OSD_NOUP) // by crush-node?
    return true;
  // 无设备类的 OSD 跳过最后一级检查。
  if (auto class_id = crush->get_item_class_id(osd); class_id >= 0 &&
      get_device_class_flags(class_id) & CEPH_OSD_NOUP) // by device-class?
    return true;
  return false;
}

// 检查是否禁止将该 OSD 标为下线。
bool OSDMap::is_nodown(int osd) const {
  if (test_flag(CEPH_OSDMAP_NODOWN))
    return true;
  if (is_nodown_by_osd(osd))
    return true;
  // 祖先桶的禁令覆盖其下属 OSD，即使单盘没有设置。
  if (get_osd_crush_node_flags(osd) & CEPH_OSD_NODOWN)
    return true;
  // 仅在能解析设备类时查询该类的下线限制。
  if (auto class_id = crush->get_item_class_id(osd); class_id >= 0 &&
      get_device_class_flags(class_id) & CEPH_OSD_NODOWN)
    return true;
  return false;
}

// 汇总各级禁止自动加入放置集合的标志。
bool OSDMap::is_noin(int osd) const {
  if (test_flag(CEPH_OSDMAP_NOIN))
    return true;
  if (is_noin_by_osd(osd))
    return true;
  // 设备自身未设限制时继续检查故障域和设备类。
  if (get_osd_crush_node_flags(osd) & CEPH_OSD_NOIN)
    return true;
  if (auto class_id = crush->get_item_class_id(osd); class_id >= 0 &&
      get_device_class_flags(class_id) & CEPH_OSD_NOIN)
    return true;
  return false;
}

// 判断该盘是否受禁止自动移出的策略保护。
bool OSDMap::is_noout(int osd) const {
  if (test_flag(CEPH_OSDMAP_NOOUT))
    return true;
  if (is_noout_by_osd(osd))
    return true;
  // 节点和设备类的限制都能单独阻止自动移出。
  if (get_osd_crush_node_flags(osd) & CEPH_OSD_NOOUT)
    return true;
  if (auto class_id = crush->get_item_class_id(osd); class_id >= 0 &&
      get_device_class_flags(class_id) & CEPH_OSD_NOOUT)
    return true;
  return false;
}

// 递归确认桶内所有设备均下线，只缓存已经核实的桶。
bool OSDMap::subtree_is_down(int id, set<int> *down_cache) const
{
  // 非负编号直接对应叶子 OSD。
  if (id >= 0)
    return is_down(id);

  // 命中此次遍历的全下线缓存即可跳过整棵子树。
  if (down_cache &&
      down_cache->count(id)) {
    return true;
  }

  list<int> children;
  // 逐个检查直接子节点，找到一个在线后代就能否定整桶下线。
  crush->get_children(id, &children);
  for (const auto &child : children) {
    if (!subtree_is_down(child, down_cache)) {
      return false;
    }
  }
  // 到达这里说明没有在线后代，空桶也会走到这里。
  if (down_cache) {
    down_cache->insert(id);
  }
  return true;
}

// 从当前节点向上查找达到指定层级且整体下线的故障域。
bool OSDMap::containing_subtree_is_down(CephContext *cct, int id, int subtree_type, set<int> *down_cache) const
{
  // use a stack-local down_cache if we didn't get one from the
  // caller.  then at least this particular call will avoid duplicated
  // work.
  set<int> local_down_cache;
  // 调用方未提供缓存时，仅在这次向上遍历中复用子树结果。
  if (!down_cache) {
    down_cache = &local_down_cache;
  }

  int current = id;
  while (true) {
    int type;
    // 叶子的层级为零，负编号的桶由 CRUSH 提供类型。
    if (current >= 0) {
      type = 0;
    } else {
      type = crush->get_bucket_type(current);
    }
    ceph_assert(type >= 0);

    // 当前子树已有在线节点，所有祖先也都不满足条件。
    if (!subtree_is_down(current, down_cache)) {
      ldout(cct, 30) << "containing_subtree_is_down(" << id << ") = false" << dendl;
      return false;
    }

    // is this a big enough subtree to be marked as down?
    // 层级可能跳级，到达或越过目标类型即可停止。
    if (type >= subtree_type) {
      ldout(cct, 30) << "containing_subtree_is_down(" << id << ") = true ... " << type << " >= " << subtree_type << dendl;
      return true;
    }

    // 到根仍未达到要求时不能判为目标域下线。
    int r = crush->get_immediate_parent_id(current, &current);
    if (r < 0) {
      return false;
    }
  }
}

// 按池规则实际选取的根收集各伸展区域内的 OSD。
void OSDMap::get_stretch_zones(const pg_pool_t& pool,
                               map<int, set<int>>* zone_osds) const
{
  set<int> rule_roots;
  // 一条规则可能从多个根取设备，需合并各条路径。
  crush->find_takes_by_rule(pool.crush_rule, &rule_roots);
  for (int root : rule_roots) {
    vector<int> zones;
    // A device-class rule takes a shadow root, whose zones are shadow buckets
    // 以对等协商配置的桶类型划分区域。
    crush->get_children_of_type(root, pool.peering_crush_bucket_barrier, &zones,
                                false);
    for (int zone : zones) {
      vector<int> osds;
      // 类型零对应区域内的叶子设备。
      crush->get_children_of_type(zone, 0, &osds);
      // A zone with no OSDs the rule can use cannot hold any of the pool.
      // A rule can take a zone with several device classes.
      // 忽略空区域，并将设备类影子桶归并到原始区域编号。
      if (!osds.empty()) {
        (*zone_osds)[crush->get_non_shadow_id(zone)].insert(osds.begin(),
                                                            osds.end());
      }
    }
  }
}

// 计算 acting 距离可写门槛还缺多少个有效位置。
unsigned OSDMap::num_acting_below_min_size(const pg_pool_t& pool,
                                           const vector<int>& acting) const
{
  if (!pool.is_stretch_pool()) {
    // 普通池只计实际成员，纠删码空槽不贡献副本。
    const unsigned num_acting = std::count_if(
      acting.begin(), acting.end(), [](int osd) {
        return osd != CRUSH_ITEM_NONE;
      });
    return num_acting < pool.min_size ? pool.min_size - num_acting : 0;
  }
  // Special case for 3-zone clusters with 2 peering crush buckets, and pools
  // of one zone (stretch values from an older 'osd pool stretch set')
  // 单区及三选二区域配置按全局成员总数计算缺口。
  if (pool.num_zones < 2 ||
      (pool.num_zones == 3 && pool.peering_crush_bucket_count == 2)) {
    // 将每区最低要求乘以区域总数，得到整个集合的门槛。
    const auto cluster_min_size = pool.min_size * pool.num_zones;
    const auto cluster_acting = std::count_if(
      acting.begin(), acting.end(), [](int osd) {
        return osd != CRUSH_ITEM_NONE;
      });
    return cluster_acting < cluster_min_size
      ? cluster_min_size - cluster_acting
      : 0;
  } else {
    // General case for stretch pools with num_zones < 3
    map<int, set<int>> zones;
    // 其余伸展配置逐区检查，富余区域不能抵消另一区域的缺口。
    get_stretch_zones(pool, &zones);
    int deficit = 0;
    for (const auto& [zone, zone_osd_set] : zones) {
      // 指定必选区域时只累计该区域的不足。
      if (pool.peering_crush_mandatory_member != CRUSH_ITEM_NONE &&
          zone != (int)pool.peering_crush_mandatory_member) {
        continue;
      }
      unsigned zone_acting = 0;
      for (int osd : acting) {
        // 同时排除空槽和落在其他区域的成员。
        if (osd != CRUSH_ITEM_NONE && zone_osd_set.find(osd) != zone_osd_set.end()) {
          ++zone_acting;
        }
      }
      // 仅对不足的区域做减法，避免无符号差值回绕。
      if (zone_acting < pool.min_size) {
        deficit += (pool.min_size - zone_acting);
      }
    }
    return deficit;
  }
}

bool OSDMap::subtree_type_is_down(
  CephContext *cct,
  int id,
  int subtree_type,
  set<int> *down_in_osds,
  set<int> *up_in_osds,
  set<int> *subtree_up,
  unordered_map<int, set<int> > *subtree_type_down) const
{
  if (id >= 0) {
    bool is_down_ret = is_down(id);
    if (!is_out(id) && !(osd_state[id] & CEPH_OSD_NEW)) {
      if (is_down_ret) {
        down_in_osds->insert(id);
      } else {
        up_in_osds->insert(id);
      }
    }
    return is_down_ret;
  }

  if (subtree_type_down &&
      (*subtree_type_down)[subtree_type].count(id)) {
    return true;
  }

  list<int> children;
  crush->get_children(id, &children);
  for (const auto &child : children) {
    if (!subtree_type_is_down(
	  cct, child, crush->get_bucket_type(child),
	  down_in_osds, up_in_osds, subtree_up, subtree_type_down)) {
      subtree_up->insert(id);
      return false;
    }
  }
  if (subtree_type_down) {
    (*subtree_type_down)[subtree_type].insert(id);
  }
  return true;
}

// 为只识别旧 PG 编号的客户端写出第五版增量。
void OSDMap::Incremental::encode_client_old(ceph::buffer::list& bl) const
{
  using ceph::encode;
  __u16 v = 5;
  encode(v, bl);
  // 集群标识和目标 epoch 决定增量可接在哪张图上。
  encode(fsid, bl);
  encode(epoch, bl);
  encode(modified, bl);
  // 旧布局把池编号上界缩窄为有符号 32 位。
  int32_t new_t = new_pool_max;
  encode(new_t, bl);
  encode(new_flags, bl);
  // 整图替换和单独更新 CRUSH 分别占用一个缓冲区。
  encode(fullmap, bl);
  encode(crush, bl);

  encode(new_max_osd, bl);
  // for encode(new_pools, bl);
  __u32 n = new_pools.size();
  encode(n, bl);
  // 逐池写入窄编号，并用无新特性的布局编码池属性。
  for (const auto &new_pool : new_pools) {
    n = new_pool.first;
    encode(n, bl);
    encode(new_pool.second, bl, 0);
  }
  // for encode(new_pool_names, bl);
  n = new_pool_names.size();
  encode(n, bl);

  // 名称表也按同样宽度的池编号索引。
  for (const auto &new_pool_name : new_pool_names) {
    n = new_pool_name.first;
    encode(n, bl);
    encode(new_pool_name.second, bl);
  }
  // for encode(old_pools, bl);
  n = old_pools.size();
  encode(n, bl);
  // 删除集合只传编号，不再携带池内容。
  for (auto &old_pool : old_pools) {
    n = old_pool;
    encode(n, bl);
  }
  // 旧客户端只接收其能解析的地址格式。
  encode(new_up_client, bl, 0);
  {
    // legacy is map<int32_t,uint8_t>
    map<int32_t, uint8_t> os;
    for (auto p : new_state) {
      // new_state may only inculde some new flags(e.g., CEPH_OSD_NOOUT)
      // that an old client could not understand.
      // skip those!
      // 旧协议仅能表达状态翻转掩码的低八位。
      uint8_t s = p.second;
      // 高位变化截断成零时必须省略，否则接收端会按旧约定翻转 UP。
      if (p.second != 0 && s == 0)
        continue;
      os[p.first] = s;
    }
    // 按过滤后的实际条数写入，避免解码越过状态表。
    uint32_t n = os.size();
    encode(n, bl);
    for (auto p : os) {
      encode(p.first, bl);
      encode(p.second, bl);
    }
  }
  encode(new_weight, bl);
  // for encode(new_pg_temp, bl);
  n = new_pg_temp.size();
  encode(n, bl);

  // 将临时成员表的键转换成旧 PG 布局，保留成员顺序。
  for (const auto &pg_temp : new_pg_temp) {
    old_pg_t opg = pg_temp.first.get_old_pg();
    encode(opg, bl);
    encode(pg_temp.second, bl);
  }
}

// 按是否支持宽 PG 编号选择传统增量格式。
void OSDMap::Incremental::encode_classic(ceph::buffer::list& bl, uint64_t features) const
{
  using ceph::encode;
  // 不支持宽编号时，短格式已包含客户端所需的全部内容。
  if ((features & CEPH_FEATURE_PGID64) == 0) {
    encode_client_old(bl);
    return;
  }

  // base
  // 第六版可直接编码以宽池编号为键的容器。
  __u16 v = 6;
  encode(v, bl);
  encode(fsid, bl);
  encode(epoch, bl);
  encode(modified, bl);
  encode(new_pool_max, bl);
  encode(new_flags, bl);
  encode(fullmap, bl);
  encode(crush, bl);

  encode(new_max_osd, bl);
  // 池配置和地址仍需遵守接收方的特性集合。
  encode(new_pools, bl, features);
  encode(new_pool_names, bl);
  encode(old_pools, bl);
  encode(new_up_client, bl, features);
  {
    map<int32_t, uint8_t> os;
    for (auto p : new_state) {
      // new_state may only inculde some new flags(e.g., CEPH_OSD_NOOUT)
      // that an old client could not understand.
      // skip those!
      // 宽 PG 编号并不意味着可以传输宽状态掩码。
      uint8_t s = p.second;
      // 丢弃仅改变高位的项，保留原本就表示翻转上线位的零值。
      if (p.second != 0 && s == 0)
        continue;
      os[p.first] = s;
    }
    uint32_t n = os.size();
    encode(n, bl);
    for (auto p : os) {
      encode(p.first, bl);
      encode(p.second, bl);
    }
  }
  // 权重决定参与放置的程度，临时成员另表传递。
  encode(new_weight, bl);
  encode(new_pg_temp, bl);

  // extended
  // 扩展段独立编号，后续字段只供理解该段的接收方使用。
  __u16 ev = 10;
  encode(ev, bl);
  // 先写后端心跳地址，再写存活、干净区间和丢失记录。
  encode(new_hb_back_up, bl, features);
  encode(new_up_thru, bl);
  encode(new_last_clean_interval, bl);
  encode(new_lost, bl);
  // 封禁的增加与移除分别传输，之后才是集群内部地址。
  encode(new_blocklist, bl, features);
  encode(old_blocklist, bl, features);
  encode(new_up_cluster, bl, features);
  encode(cluster_snapshot, bl);
  // 身份和运行特性随前端心跳地址一起送达。
  encode(new_uuid, bl);
  encode(new_xinfo, bl, features);
  encode(new_hb_front_up, bl, features);
}

// 把增量地址表降为每个编号一个旧协议地址。
template<class T>
static void encode_addrvec_map_as_addr(const T& m, ceph::buffer::list& bl, uint64_t f)
{
  uint32_t n = m.size();
  encode(n, bl);
  for (auto& i : m) {
    encode(i.first, bl);
    encode(i.second.legacy_addr(), bl, f);
  }
}

// 把整图地址数组降为单地址布局，保留编号对应的槽位。
template<class T>
static void encode_addrvec_pvec_as_addr(const T& m, ceph::buffer::list& bl, uint64_t f)
{
  uint32_t n = m.size();
  encode(n, bl);
  for (auto& i : m) {
    // 有地址向量时只选旧协议端点。
    if (i) {
      encode(i->legacy_addr(), bl, f);
    } else {
      // 空指针也输出一个空地址，避免后续 OSD 下标前移。
      encode(entity_addr_t(), bl, f);
    }
  }
}

/* for a description of osdmap incremental versions, and when they were
 * introduced, please refer to
 *    doc/dev/osd_internals/osdmap_versions.txt
 */
// 把增量分成客户端可读段和 OSD 扩展段，并为整个记录计算校验值。
void OSDMap::Incremental::encode(ceph::buffer::list& bl, uint64_t features) const
{
  using ceph::encode;
  // 未协商分段编码时直接使用传统格式。
  if ((features & CEPH_FEATURE_OSDMAP_ENC) == 0) {
    encode_classic(bl, features);
    return;
  }

  // only a select set of callers should *ever* be encoding new
  // OSDMaps.  others should be passing around the canonical encoded
  // buffers from on high.  select out those callers by passing in an
  // "impossible" feature bit.
  // 要求调用方显式授权此次编码，内部标记不传给接收端。
  ceph_assert(features & CEPH_FEATURE_RESERVED);
  features &= ~CEPH_FEATURE_RESERVED;

  // 记录本条增量的起点，排除缓冲区中已有的数据。
  size_t start_offset = bl.length();
  size_t tail_offset;
  size_t crc_offset;
  std::optional<ceph::buffer::list::contiguous_filler> crc_filler;

  // meta-encoding: how we include client-used and osd-specific data
  ENCODE_START(8, 7, bl);

  {
    // 按对端支持的发行版选择客户端段布局，与外层版本独立。
    uint8_t v = 9;
    if (!HAVE_FEATURE(features, SERVER_LUMINOUS)) {
      v = 3;
    } else if (!HAVE_FEATURE(features, SERVER_MIMIC)) {
      v = 5;
    } else if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      v = 6;
    } else if (!HAVE_FEATURE(features, SERVER_REEF)) {
      v = 8;
    }
    ENCODE_START(v, 1, bl); // client-usable data
    // 先写所属集群和目标版本，再写可替换原图的整图及规则数据。
    encode(fsid, bl);
    encode(epoch, bl);
    encode(modified, bl);
    encode(new_pool_max, bl);
    encode(new_flags, bl);
    encode(fullmap, bl);
    encode(crush, bl);

    // 编号空间调整在各个池和设备变更之前传输。
    encode(new_max_osd, bl);
    encode(new_pools, bl, features);
    encode(new_pool_names, bl);
    encode(old_pools, bl);
    // 第七版起保留同一 OSD 的多个协议端点。
    if (v >= 7) {
      encode(new_up_client, bl, features);
    } else {
      encode_addrvec_map_as_addr(new_up_client, bl, features);
    }
    // 第五版起才可无损传输完整状态掩码。
    if (v >= 5) {
      encode(new_state, bl);
    } else {
      map<int32_t, uint8_t> os;
      for (auto p : new_state) {
        // new_state may only inculde some new flags(e.g., CEPH_OSD_NOOUT)
        // that an old client could not understand.
        // skip those!
        uint8_t s = p.second;
        // 截断造成的零不能被误解为旧式下线事件。
        if (p.second != 0 && s == 0)
          continue;
        os[p.first] = s;
      }
      uint32_t n = os.size();
      encode(n, bl);
      for (auto p : os) {
        encode(p.first, bl);
        encode(p.second, bl);
      }
    }
    // 临时成员、临时主和主亲和力分别更新，不能相互推导。
    encode(new_weight, bl);
    encode(new_pg_temp, bl);
    encode(new_primary_temp, bl);
    encode(new_primary_affinity, bl);
    // 纠删码配置的增删用不同容器表达。
    encode(new_erasure_code_profiles, bl);
    encode(old_erasure_code_profiles, bl);
    // 整组覆盖和逐项替换各自都有新增表与撤销表。
    if (v >= 4) {
      encode(new_pg_upmap, bl);
      encode(old_pg_upmap, bl);
      encode(new_pg_upmap_items, bl);
      encode(old_pg_upmap_items, bl);
    }
    // 区分逻辑删除的快照和已完成清理的快照。
    if (v >= 6) {
      encode(new_removed_snaps, bl);
      encode(new_purged_snaps, bl);
    }
    // 在线集合和参与放置集合的最近变化时刻独立记录。
    if (v >= 8) {
      encode(new_last_up_change, bl);
      encode(new_last_in_change, bl);
    }
    // 第九版才携带持久主选择的增加与撤销。
    if (v >= 9) {
      encode(new_pg_upmap_primary, bl);
      encode(old_pg_upmap_primary, bl);
    }
    ENCODE_FINISH(bl); // client-usable data
  }

  {
    // OSD 扩展段先按能力选基础版本，再按实际变更提高下限。
    uint8_t target_v = 9; // if bumping this, be aware of allow_crimson 12
    if (!HAVE_FEATURE(features, SERVER_LUMINOUS)) {
      target_v = 2;
    } else if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      target_v = 6;
    }
    // 切换伸展模式必须带齐区域与降级状态。
    if (change_stretch_mode) {
      target_v = std::max((uint8_t)10, target_v);
    }
    // 仅删除封禁网段也需要第十一版。
    if (!new_range_blocklist.empty() ||
	!old_range_blocklist.empty()) {
      target_v = std::max((uint8_t)11, target_v);
    }
    // 显式修改 Crimson 许可需要能表达该操作的布局。
    if (mutate_allow_crimson != mutate_allow_crimson_t::NONE) {
      target_v = std::max((uint8_t)12, target_v);
    }
    ENCODE_START(target_v, 1, bl); // extended, osd-only data
    // 后端心跳地址在旧段中只能保留一个端点。
    if (target_v < 7) {
      encode_addrvec_map_as_addr(new_hb_back_up, bl, features);
    } else {
      encode(new_hb_back_up, bl, features);
    }
    // 存活历史和地址封禁是 OSD 侧应用增量所需的信息。
    encode(new_up_thru, bl);
    encode(new_last_clean_interval, bl);
    encode(new_lost, bl);
    encode(new_blocklist, bl, features);
    encode(old_blocklist, bl, features);
    // 集群通信端点同样按第七版分界。
    if (target_v < 7) {
      encode_addrvec_map_as_addr(new_up_cluster, bl, features);
    } else {
      encode(new_up_cluster, bl, features);
    }
    // 快照标记之后保存身份和扩展运行状态。
    encode(cluster_snapshot, bl);
    encode(new_uuid, bl);
    encode(new_xinfo, bl, features);
    // 前端心跳通道沿用本段的地址兼容策略。
    if (target_v < 7) {
      encode_addrvec_map_as_addr(new_hb_front_up, bl, features);
    } else {
      encode(new_hb_front_up, bl, features);
    }
    // 保存本次实际使用的特性，供重编码时复现布局。
    encode(features, bl);         // NOTE: features arg, not the member
    // 容量阈值与回填限制随扩展段传递。
    if (target_v >= 3) {
      encode(new_nearfull_ratio, bl);
      encode(new_full_ratio, bl);
      encode(new_backfillfull_ratio, bl);
    }
    // 5 was string-based new_require_min_compat_client
    // 分开声明客户端兼容下限和 OSD 必需版本。
    if (target_v >= 6) {
      encode(new_require_min_compat_client, bl);
      encode(new_require_osd_release, bl);
    }
    // 桶级限制与设备类限制从不同版本开始生效。
    if (target_v >= 8) {
      encode(new_crush_node_flags, bl);
    }
    if (target_v >= 9) {
      encode(new_device_class_flags, bl);
    }
    // 变更标记决定接收方是否应用整组伸展参数。
    if (target_v >= 10) {
      encode(change_stretch_mode, bl);
      encode(new_stretch_bucket_count, bl);
      encode(new_degraded_stretch_mode, bl);
      encode(new_recovering_stretch_mode, bl);
      encode(new_stretch_mode_bucket, bl);
      encode(stretch_mode_enabled, bl);
    }
    // 网段封禁有独立于单地址的增删集合。
    if (target_v >= 11) {
      encode(new_range_blocklist, bl, features);
      encode(old_range_blocklist, bl, features);
    }
    // 此处传输修改意图，允许区分未变与显式关闭。
    if (target_v >= 12) {
      encode(mutate_allow_crimson, bl);
    }
    ENCODE_FINISH(bl); // osd-only data
  }

  // 先给增量自身的校验值留四字节空位。
  crc_offset = bl.length();
  crc_filler = bl.append_hole(sizeof(uint32_t));
  tail_offset = bl.length();

  // 目标整图的校验值也属于增量校验覆盖范围。
  encode(full_crc, bl);

  // 外层长度回填完毕后才能计算最终字节序列的校验值。
  ENCODE_FINISH(bl); // meta-encoding wrapper

  // fill in crc
  ceph::buffer::list front;
  // 从本记录开头累计到占位符之前。
  front.substr_of(bl, start_offset, crc_offset - start_offset);
  inc_crc = front.crc32c(-1);
  ceph::buffer::list tail;
  // 跳过校验值自身，接着累计尾段。
  tail.substr_of(bl, tail_offset, bl.length() - tail_offset);
  inc_crc = tail.crc32c(inc_crc);
  ceph_le32 crc_le;
  crc_le = inc_crc;
  // 按小端序回填后才标记本次编码具备校验值。
  crc_filler->copy_in(4u, (char*)&crc_le);
  have_crc = true;
}

// 按传统增量的主版本和扩展版本分别恢复字段。
void OSDMap::Incremental::decode_classic(ceph::buffer::list::const_iterator &p)
{
  using ceph::decode;
  __u32 n, t;
  // base
  __u16 v;
  decode(v, p);
  decode(fsid, p);
  decode(epoch, p);
  decode(modified, p);
  // 第四、五版使用窄池编号，第六版起直接读当前宽度。
  if (v == 4 || v == 5) {
    decode(n, p);
    new_pool_max = n;
  } else if (v >= 6)
    decode(new_pool_max, p);
  decode(new_flags, p);
  decode(fullmap, p);
  decode(crush, p);

  decode(new_max_osd, p);
  // 旧池表逐项扩宽键，不能按当前容器布局整体读取。
  if (v < 6) {
    new_pools.clear();
    decode(n, p);
    while (n--) {
      decode(t, p);
      decode(new_pools[t], p);
    }
  } else {
    decode(new_pools, p);
  }
  // 第五版把名称表放入客户端段，更早的版本在扩展段读取。
  if (v == 5) {
    new_pool_names.clear();
    decode(n, p);
    while (n--) {
      decode(t, p);
      decode(new_pool_names[t], p);
    }
  } else if (v >= 6) {
    decode(new_pool_names, p);
  }
  // 删除项也要先按旧宽度取出再放入当前集合。
  if (v < 6) {
    old_pools.clear();
    decode(n, p);
    while (n--) {
      decode(t, p);
      old_pools.insert(t);
    }
  } else {
    decode(old_pools, p);
  }
  decode(new_up_client, p);
  {
    // 从单字节还原翻转掩码，保留旧协议中的零值约定。
    map<int32_t,uint8_t> ns;
    decode(ns, p);
    for (auto q : ns) {
      new_state[q.first] = q.second;
    }
  }
  decode(new_weight, p);

  // 旧临时映射先读取定长 PG 键，再转换为当前键类型。
  if (v < 6) {
    new_pg_temp.clear();
    decode(n, p);
    while (n--) {
      old_pg_t opg;
      ceph::decode_raw(opg, p);
      decode(new_pg_temp[pg_t(opg)], p);
    }
  } else {
    decode(new_pg_temp, p);
  }

  // decode short map, too.
  // 仅含客户端段的第五版记录在此正常结束。
  if (v == 5 && p.end())
    return;

  // extended
  __u16 ev = 0;
  // 老版本没有独立扩展版本号，只能读取基础字段。
  if (v >= 5)
    decode(ev, p);
  decode(new_hb_back_up, p);
  // 补读早期布局中位于心跳地址之后的名称表。
  if (v < 5)
    decode(new_pool_names, p);
  decode(new_up_thru, p);
  decode(new_last_clean_interval, p);
  decode(new_lost, p);
  decode(new_blocklist, p);
  decode(old_blocklist, p);
  // 按扩展版号依次恢复集群地址、快照、身份、扩展状态和前端心跳。
  if (ev >= 6)
    decode(new_up_cluster, p);
  if (ev >= 7)
    decode(cluster_snapshot, p);
  if (ev >= 8)
    decode(new_uuid, p);
  if (ev >= 9)
    decode(new_xinfo, p);
  if (ev >= 10)
    decode(new_hb_front_up, p);
}

/* for a description of osdmap incremental versions, and when they were
 * introduced, please refer to
 *    doc/dev/osd_internals/osdmap_versions.txt
 */
// 解出本次变更并在返回前验证传输记录的完整性。
void OSDMap::Incremental::decode(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  /**
   * Older encodings of the Incremental had a single struct_v which
   * covered the whole encoding, and was prior to our modern
   * stuff which includes a compatv and a size. So if we see
   * a struct_v < 7, we must rewind to the beginning and use our
   * classic decoder.
   */
  // 保存原始游标位置，兼顾旧格式回退和现代格式校验。
  size_t start_offset = bl.get_off();
  size_t tail_offset = 0;
  ceph::buffer::list crc_front, crc_tail;

  DECODE_START_LEGACY_COMPAT_LEN(8, 7, 7, bl); // wrapper
  // 传统格式需要从头重新读取双字节版本号。
  if (struct_v < 7) {
    bl.seek(start_offset);
    decode_classic(bl);
    encode_features = 0;
    // 旧记录只能从布局推断是否支持宽 PG 编号。
    if (struct_v >= 6)
      encode_features = CEPH_FEATURE_PGID64;
    else
      encode_features = 0;
    return;
  }
  {
    // 客户端段的版本只决定本段字段，不能作为目标 epoch。
    DECODE_START(9, bl); // client-usable data
    decode(fsid, bl);
    decode(epoch, bl);
    decode(modified, bl);
    decode(new_pool_max, bl);
    decode(new_flags, bl);
    // 先保留内嵌整图与规则字节，应用时再选择替换路径。
    decode(fullmap, bl);
    decode(crush, bl);

    decode(new_max_osd, bl);
    decode(new_pools, bl);
    decode(new_pool_names, bl);
    decode(old_pools, bl);
    decode(new_up_client, bl);
    // 旧段逐条扩展状态位，新段直接读完整掩码。
    if (struct_v >= 5) {
      decode(new_state, bl);
    } else {
      map<int32_t,uint8_t> ns;
      decode(ns, bl);
      for (auto q : ns) {
	new_state[q.first] = q.second;
      }
    }
    // 权重之后分别恢复临时成员和临时主。
    decode(new_weight, bl);
    decode(new_pg_temp, bl);
    decode(new_primary_temp, bl);
    // 第一版没有亲和力变更，需清除先前残留的项。
    if (struct_v >= 2)
      decode(new_primary_affinity, bl);
    else
      new_primary_affinity.clear();
    // 第三版以前不能携带纠删码配置的增删。
    if (struct_v >= 3) {
      decode(new_erasure_code_profiles, bl);
      decode(old_erasure_code_profiles, bl);
    } else {
      new_erasure_code_profiles.clear();
      old_erasure_code_profiles.clear();
    }
    // 第四版开始区分整组和成对的放置修正。
    if (struct_v >= 4) {
      decode(new_pg_upmap, bl);
      decode(old_pg_upmap, bl);
      decode(new_pg_upmap_items, bl);
      decode(old_pg_upmap_items, bl);
    }
    // 两类快照进度分别驱动删除登记和清理。
    if (struct_v >= 6) {
      decode(new_removed_snaps, bl);
      decode(new_purged_snaps, bl);
    }
    // 第八版提供最近一次上下线与进出集合的时间。
    if (struct_v >= 8) {
      decode(new_last_up_change, bl);
      decode(new_last_in_change, bl);
    }
    // 主选择覆盖独立于成员覆盖，旧段没有这两张表。
    if (struct_v >= 9) {
      decode(new_pg_upmap_primary, bl);
      decode(old_pg_upmap_primary, bl);
    }
    DECODE_FINISH(bl); // client-usable data
  }

  {
    // 进入单独编号的扩展段，恢复心跳、存活和封禁历史。
    DECODE_START(12, bl); // extended, osd-only data
    decode(new_hb_back_up, bl);
    decode(new_up_thru, bl);
    decode(new_last_clean_interval, bl);
    decode(new_lost, bl);
    decode(new_blocklist, bl);
    decode(old_blocklist, bl);
    decode(new_up_cluster, bl);
    decode(cluster_snapshot, bl);
    decode(new_uuid, bl);
    decode(new_xinfo, bl);
    decode(new_hb_front_up, bl);
    // 没有记录编码特性时只能假设分段格式所需的基础能力。
    if (struct_v >= 2)
      decode(encode_features, bl);
    else
      encode_features = CEPH_FEATURE_PGID64 | CEPH_FEATURE_OSDMAP_ENC;
    // 缺失的容量阈值用负数表示本轮不修改。
    if (struct_v >= 3) {
      decode(new_nearfull_ratio, bl);
      decode(new_full_ratio, bl);
    } else {
      new_nearfull_ratio = -1;
      new_full_ratio = -1;
    }
    // 回填上限比另外两个阈值晚一版出现。
    if (struct_v >= 4) {
      decode(new_backfillfull_ratio, bl);
    } else {
      new_backfillfull_ratio = -1;
    }
    // 第五版用发行版名称表达客户端下限，空串不触发转换。
    if (struct_v == 5) {
      string r;
      decode(r, bl);
      if (r.length()) {
	new_require_min_compat_client = ceph_release_from_name(r);
      }
    }
    // 第六版起直接读取两个发行版枚举。
    if (struct_v >= 6) {
      decode(new_require_min_compat_client, bl);
      decode(new_require_osd_release, bl);
    } else {
      // 旧段仅在确有新标志时才从高到低推断必需版本。
      if (new_flags >= 0 && (new_flags & CEPH_OSDMAP_REQUIRE_LUMINOUS)) {
	// only for compat with post-kraken pre-luminous test clusters
	new_require_osd_release = ceph_release_t::luminous;
	// 独立字段接管要求后清除旧式版本标志。
	new_flags &= ~(CEPH_OSDMAP_LEGACY_REQUIRE_FLAGS);
      } else if (new_flags >= 0 && (new_flags & CEPH_OSDMAP_REQUIRE_KRAKEN)) {
	new_require_osd_release = ceph_release_t::kraken;
      } else if (new_flags >= 0 && (new_flags & CEPH_OSDMAP_REQUIRE_JEWEL)) {
	new_require_osd_release = ceph_release_t::jewel;
      } else {
	// 旧标志未指明发行版时写入未知枚举，应用端对此值另有比较条件。
	new_require_osd_release = ceph_release_t::unknown;
      }
    }
    // 节点与设备类策略各有独立的引入版本。
    if (struct_v >= 8) {
      decode(new_crush_node_flags, bl);
    }
    if (struct_v >= 9) {
      decode(new_device_class_flags, bl);
    }
    // 读取伸展参数时同时保留是否生效的变更开关。
    if (struct_v >= 10) {
      decode(change_stretch_mode, bl);
      decode(new_stretch_bucket_count, bl);
      decode(new_degraded_stretch_mode, bl);
      decode(new_recovering_stretch_mode, bl);
      decode(new_stretch_mode_bucket, bl);
      decode(stretch_mode_enabled, bl);
    }
    // 网段变更不能并入逐地址封禁表。
    if (struct_v >= 11) {
      decode(new_range_blocklist, bl);
      decode(old_range_blocklist, bl);
    }
    // 最后读取是否改变 Crimson 许可的操作。
    if (struct_v >= 12) {
      decode(mutate_allow_crimson, bl);
    }
    DECODE_FINISH(bl); // osd-only data
  }

  // 这里已回到外层版本，第八版起同时记录增量和整图校验值。
  if (struct_v >= 8) {
    have_crc = true;
    // 保留原始前缀，跳过增量校验字段后再记下尾段位置。
    crc_front.substr_of(bl.get_bl(), start_offset, bl.get_off() - start_offset);
    decode(inc_crc, bl);
    tail_offset = bl.get_off();
    decode(full_crc, bl);
  } else {
    // 较早的外层格式没有可核验的校验值。
    have_crc = false;
    full_crc = 0;
    inc_crc = 0;
  }

  // 先把游标推进到外层记录末尾，包含本地尚不认识的尾部字段。
  DECODE_FINISH(bl); // wrapper

  if (have_crc) {
    // verify crc
    uint32_t actual = crc_front.crc32c(-1);
    // full_crc 的字节也参与增量校验，目标整图是否匹配要等调用方重编码后才能判断。
    if (tail_offset < bl.get_off()) {
      ceph::buffer::list tail;
      tail.substr_of(bl.get_bl(), tail_offset, bl.get_off() - tail_offset);
      actual = tail.crc32c(actual);
    }
    // 校验不符时抛出输入损坏异常，调用方不能继续应用已读字段。
    if (inc_crc != actual) {
      ostringstream ss;
      ss << "bad crc, actual " << actual << " != expected " << inc_crc;
      string s = ss.str();
      throw ceph::buffer::malformed_input(s.c_str());
    }
  }
}

void OSDMap::Incremental::dump(Formatter *f) const
{
  f->dump_int("epoch", epoch);
  f->dump_stream("fsid") << fsid;
  f->dump_stream("modified") << modified;
  f->dump_stream("new_last_up_change") << new_last_up_change;
  f->dump_stream("new_last_in_change") << new_last_in_change;
  f->dump_int("new_pool_max", new_pool_max);
  f->dump_int("new_flags", new_flags);
  f->dump_float("new_full_ratio", new_full_ratio);
  f->dump_float("new_nearfull_ratio", new_nearfull_ratio);
  f->dump_float("new_backfillfull_ratio", new_backfillfull_ratio);
  f->dump_int("new_require_min_compat_client", to_integer<int>(new_require_min_compat_client));
  f->dump_int("new_require_osd_release", to_integer<int>(new_require_osd_release));
  f->dump_unsigned("mutate_allow_crimson", static_cast<unsigned>(mutate_allow_crimson));

  if (fullmap.length()) {
    f->open_object_section("full_map");
    OSDMap full;
    ceph::buffer::list fbl = fullmap;  // kludge around constness.
    auto p = fbl.cbegin();
    full.decode(p);
    full.dump(f);
    f->close_section();
  }
  if (crush.length()) {
    f->open_object_section("crush");
    CrushWrapper c;
    ceph::buffer::list tbl = crush;  // kludge around constness.
    auto p = tbl.cbegin();
    c.decode(p);
    c.dump(f);
    f->close_section();
  }

  f->dump_int("new_max_osd", new_max_osd);

  f->open_array_section("new_pools");

  for (const auto &new_pool : new_pools) {
    f->open_object_section("pool");
    f->dump_int("pool", new_pool.first);
    new_pool.second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("new_pool_names");

  for (const auto &new_pool_name : new_pool_names) {
    f->open_object_section("pool_name");
    f->dump_int("pool", new_pool_name.first);
    f->dump_string("name", new_pool_name.second);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("old_pools");

  for (const auto &old_pool : old_pools)
    f->dump_int("pool", old_pool);
  f->close_section();

  f->open_array_section("new_up_osds");

  for (const auto &upclient : new_up_client) {
    f->open_object_section("osd");
    f->dump_int("osd", upclient.first);
    f->dump_stream("public_addr") << upclient.second.legacy_addr();
    f->dump_object("public_addrs", upclient.second);
    if (auto p = new_up_cluster.find(upclient.first);
	p != new_up_cluster.end()) {
      f->dump_stream("cluster_addr") << p->second.legacy_addr();
      f->dump_object("cluster_addrs", p->second);
    }
    if (auto p = new_hb_back_up.find(upclient.first);
	p != new_hb_back_up.end()) {
      f->dump_object("heartbeat_back_addrs", p->second);
    }
    if (auto p = new_hb_front_up.find(upclient.first);
	p != new_hb_front_up.end()) {
      f->dump_object("heartbeat_front_addrs", p->second);
    }
    f->close_section();
  }
  f->close_section();

  f->open_array_section("new_weight");

  for (const auto &weight : new_weight) {
    f->open_object_section("osd");
    f->dump_int("osd", weight.first);
    f->dump_int("weight", weight.second);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("osd_state_xor");
  for (const auto &ns : new_state) {
    f->open_object_section("osd");
    f->dump_int("osd", ns.first);
    set<string> st;
    calc_state_set(new_state.find(ns.first)->second, st);
    f->open_array_section("state_xor");
    for (auto &state : st)
      f->dump_string("state", state);
    f->close_section();
    f->close_section();
  }
  f->close_section();

  f->open_array_section("new_pg_temp");

  for (const auto &pg_temp : new_pg_temp) {
    f->open_object_section("pg");
    f->dump_stream("pgid") << pg_temp.first;
    f->open_array_section("osds");

    for (const auto &osd : pg_temp.second)
      f->dump_int("osd", osd);
    f->close_section();
    f->close_section();    
  }
  f->close_section();

  f->open_array_section("primary_temp");

  for (const auto &primary_temp : new_primary_temp) {
    f->dump_stream("pgid") << primary_temp.first;
    f->dump_int("osd", primary_temp.second);
  }
  f->close_section(); // primary_temp

  f->open_array_section("new_pg_upmap");
  for (auto& i : new_pg_upmap) {
    f->open_object_section("mapping");
    f->dump_stream("pgid") << i.first;
    f->open_array_section("osds");
    for (auto osd : i.second) {
      f->dump_int("osd", osd);
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_array_section("old_pg_upmap");
  for (auto& i : old_pg_upmap) {
    f->dump_stream("pgid") << i;
  }
  f->close_section();

  f->open_array_section("new_pg_upmap_items");
  for (auto& i : new_pg_upmap_items) {
    f->open_object_section("mapping");
    f->dump_stream("pgid") << i.first;
    f->open_array_section("mappings");
    for (auto& p : i.second) {
      f->open_object_section("mapping");
      f->dump_int("from", p.first);
      f->dump_int("to", p.second);
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_array_section("old_pg_upmap_items");
  for (auto& i : old_pg_upmap_items) {
    f->dump_stream("pgid") << i;
  }
  f->close_section();

  // dump upmap_primaries
  f->open_array_section("new_pg_upmap_primaries");
  for (auto& [pg, osd] : new_pg_upmap_primary) {
    f->open_object_section("primary_mapping");
    f->dump_stream("pgid") << pg;
    f->dump_int("primary_osd", osd);
    f->close_section();
  }
  f->close_section();  // new_pg_upmap_primaries

  // dump old_pg_upmap_primaries (removed primary mappings)
  f->open_array_section("old_pg_upmap_primaries");
  for (auto& pg : old_pg_upmap_primary) {
    f->dump_stream("pgid") << pg;
  }
  f->close_section();  // old_pg_upmap_primaries

  f->open_array_section("new_up_thru");

  for (const auto &up_thru : new_up_thru) {
    f->open_object_section("osd");
    f->dump_int("osd", up_thru.first);
    f->dump_int("up_thru", up_thru.second);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("new_lost");

  for (const auto &lost : new_lost) {
    f->open_object_section("osd");
    f->dump_int("osd", lost.first);
    f->dump_int("epoch_lost", lost.second);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("new_last_clean_interval");

  for (const auto &last_clean_interval : new_last_clean_interval) {
    f->open_object_section("osd");
    f->dump_int("osd", last_clean_interval.first);
    f->dump_int("first", last_clean_interval.second.first);
    f->dump_int("last", last_clean_interval.second.second);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("new_blocklist");
  for (const auto &blist : new_blocklist) {
    stringstream ss;
    ss << blist.first;
    f->dump_stream(ss.str().c_str()) << blist.second;
  }
  f->close_section();
  f->open_array_section("old_blocklist");
  for (const auto &blist : old_blocklist)
    f->dump_stream("addr") << blist;
  f->close_section();
  f->open_array_section("new_range_blocklist");
  for (const auto &blist : new_range_blocklist) {
    stringstream ss;
    ss << blist.first;
    f->dump_stream(ss.str().c_str()) << blist.second;
  }
  f->close_section();
  f->open_array_section("old_range_blocklist");
  for (const auto &blist : old_range_blocklist)
    f->dump_stream("addr") << blist;
  f->close_section();

  f->open_array_section("new_xinfo");
  for (const auto &xinfo : new_xinfo) {
    f->open_object_section("xinfo");
    f->dump_int("osd", xinfo.first);
    xinfo.second.dump(f);
    f->close_section();
  }
  f->close_section();

  if (cluster_snapshot.size())
    f->dump_string("cluster_snapshot", cluster_snapshot);

  f->open_array_section("new_uuid");
  for (const auto &uuid : new_uuid) {
    f->open_object_section("osd");
    f->dump_int("osd", uuid.first);
    f->dump_stream("uuid") << uuid.second;
    f->close_section();
  }
  f->close_section();

  OSDMap::dump_erasure_code_profiles(new_erasure_code_profiles, f);
  f->open_array_section("old_erasure_code_profiles");
  for (const auto &erasure_code_profile : old_erasure_code_profiles) {
    f->dump_string("old", erasure_code_profile);
  }
  f->close_section();

  f->open_array_section("new_removed_snaps");
  for (auto& p : new_removed_snaps) {
    f->open_object_section("pool");
    f->dump_int("pool", p.first);
    f->open_array_section("snaps");
    for (auto q = p.second.begin(); q != p.second.end(); ++q) {
      f->open_object_section("interval");
      f->dump_unsigned("begin", q.get_start());
      f->dump_unsigned("length", q.get_len());
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_array_section("new_purged_snaps");
  for (auto& p : new_purged_snaps) {
    f->open_object_section("pool");
    f->dump_int("pool", p.first);
    f->open_array_section("snaps");
    for (auto q = p.second.begin(); q != p.second.end(); ++q) {
      f->open_object_section("interval");
      f->dump_unsigned("begin", q.get_start());
      f->dump_unsigned("length", q.get_len());
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->open_array_section("new_crush_node_flags");
  for (auto& i : new_crush_node_flags) {
    f->open_object_section("node");
    f->dump_int("id", i.first);
    set<string> st;
    calc_state_set(i.second, st);
    for (auto& j : st) {
      f->dump_string("flag", j);
    }
    f->close_section();
  }
  f->close_section();
  f->open_array_section("new_device_class_flags");
  for (auto& i : new_device_class_flags) {
    f->open_object_section("device_class");
    f->dump_int("id", i.first);
    set<string> st;
    calc_state_set(i.second, st);
    for (auto& j : st) {
      f->dump_string("flag", j);
    }
    f->close_section();
  }
  f->close_section();
  f->open_object_section("stretch_mode");
  {
    f->dump_bool("change_stretch_mode", change_stretch_mode);
    f->dump_bool("stretch_mode_enabled", stretch_mode_enabled);
    f->dump_unsigned("new_stretch_bucket_count", new_stretch_bucket_count);
    f->dump_unsigned("new_degraded_stretch_mode", new_degraded_stretch_mode);
    f->dump_unsigned("new_recovering_stretch_mode", new_recovering_stretch_mode);
    f->dump_int("new_stretch_mode_bucket", new_stretch_mode_bucket);
  }
  f->close_section();
  f->close_section();
}

auto OSDMap::Incremental::generate_test_instances() -> list<Incremental>
{
  list<Incremental> o;
  o.emplace_back();
  return o;
}

// ----------------------------------
// OSDMap

// 显式重设整图版本时，把所有池的最近变更版本一并对齐。
void OSDMap::set_epoch(epoch_t e)
{
  epoch = e;
  for (auto &pool : pools)
    pool.second.last_change = e;
}

// 空网段按 IPv4 初始化，掩码和地址位均置零。
OSDMap::range_bits::range_bits() : ipv6(false) {
  memset(&bits, 0, sizeof(bits));
}

// 从封禁条目预计算匹配所需的网络地址和掩码。
OSDMap::range_bits::range_bits(const entity_addr_t& addr) : ipv6(false) {
  memset(&bits, 0, sizeof(bits));
  parse(addr);
}

// 把网络序的 IPv6 地址按高低各 64 位转换为主机序。
void OSDMap::range_bits::get_ipv6_bytes(unsigned const char *addr,
					uint64_t *upper, uint64_t *lower)
{
  *upper = ((uint64_t)(ntohl(*(uint32_t*)(addr)))) << 32 |
    ((uint64_t)(ntohl(*(uint32_t*)(&addr[4]))));
  *lower = ((uint64_t)(ntohl(*(uint32_t*)(&addr[8])))) << 32 |
    ((uint64_t)(ntohl(*(uint32_t*)(&addr[12]))));
}

// 网段条目的 nonce 保存前缀位数，匹配时只比较这些位。
void OSDMap::range_bits::parse(const entity_addr_t& addr) {
  // parse it into meaningful data
  if (addr.is_ipv6()) {
    get_ipv6_bytes(addr.in6_addr().sin6_addr.s6_addr,
		   &bits.ipv6.upper_64_bits, &bits.ipv6.lower_64_bits);
    // 先算低半部要忽略的主机位，短前缀会屏蔽整个低半部。
    int32_t lower_shift = std::min(128-
				   static_cast<int32_t>(addr.get_nonce()), 64);
    // 前缀超过 64 位时高半部全部参与比较。
    int32_t upper_shift = std::max(64- //(128-b.first.get_nonce())-64
				   static_cast<int32_t>(addr.get_nonce()), 0); 

    auto get_mask = [](int32_t shift) -> uint64_t {
      // 整半部都要屏蔽时直接返回零，避免按字长移位。
      if (shift >= 0 && shift < 64) {
	return UINT64_MAX << shift;
      }
      return 0;
    };

    bits.ipv6.lower_mask = get_mask(lower_shift);
    bits.ipv6.upper_mask = get_mask(upper_shift);
    ipv6 = true;
  } else if (addr.is_ipv4()) {
    // 转成主机序后才能按前缀长度从最高位生成掩码。
    bits.ipv4.ip_32_bits = ntohl(addr.in4_addr().sin_addr.s_addr);
    if (addr.get_nonce() > 0) {
      bits.ipv4.mask = UINT32_MAX << (32-addr.get_nonce());
    } else {
      // 零长度前缀覆盖整个 IPv4 地址空间。
      bits.ipv4.mask = 0;
    }
  } else {
    // uh...
  }
}

// 仅比较同一地址族中的网络前缀。
bool OSDMap::range_bits::matches(const entity_addr_t& addr) const {
  if (addr.is_ipv4() && !ipv6) {
    return ((ntohl(addr.in4_addr().sin_addr.s_addr) & bits.ipv4.mask) ==
	    (bits.ipv4.ip_32_bits & bits.ipv4.mask));
  } else if (addr.is_ipv6() && ipv6) {
    uint64_t upper_64, lower_64;
    // IPv6 上下两段都命中才属于该网段。
    get_ipv6_bytes(addr.in6_addr().sin6_addr.s6_addr, &upper_64, &lower_64);
    return (((upper_64 & bits.ipv6.upper_mask) ==
	     (bits.ipv6.upper_64_bits & bits.ipv6.upper_mask)) &&
	    ((lower_64 & bits.ipv6.lower_mask) ==
	     (bits.ipv6.lower_64_bits & bits.ipv6.lower_mask)));
  }
  return false;
}

// 依次检查具体端点、整机 IP 和网段，命中任一级即可拒绝。
bool OSDMap::is_blocklisted(const entity_addr_t& orig, CephContext *cct) const
{
  if (cct) ldout(cct, 25) << "is_blocklisted: " << orig << dendl;
  // 两类封禁表都为空时无需转换地址。
  if (blocklist.empty() && range_blocklist.empty()) {
    if (cct) ldout(cct, 30) << "not blocklisted: " << orig << dendl;
    return false;
  }

  // all blocklist entries are type ANY for nautilus+
  // FIXME: avoid this copy!
  entity_addr_t a = orig;
  // 按集群要求的版本统一协议类型，查找键须与写入时一致。
  if (require_osd_release < ceph_release_t::nautilus) {
    a.set_type(entity_addr_t::TYPE_LEGACY);
  } else {
    a.set_type(entity_addr_t::TYPE_ANY);
  }

  // this specific instance?
  // 首轮保留端口和实例标识，以匹配单个进程。
  if (blocklist.count(a)) {
    if (cct) ldout(cct, 20) << "blocklist contains " << a << dendl;
    return true;
  }

  // is entire ip blocklisted?
  if (a.is_ip()) {
    // 清除端口与实例标识，再检查是否封禁整个主机地址。
    a.set_port(0);
    a.set_nonce(0);
    if (blocklist.count(a)) {
      if (cct) ldout(cct, 20) << "blocklist contains " << a << dendl;
      return true;
    }
  }

  // is it in a blocklisted range?
  // 复用应用地图时生成的掩码，查询本身不清理过期条目。
  for (const auto& i : calculated_ranges) {
    bool blocked = i.second.matches(a);
    if (blocked) {
      if (cct) ldout(cct, 20) << "range_blocklist contains " << a << dendl;
      return true;
    }
  }

  if (cct) ldout(cct, 25) << "not blocklisted: " << orig << dendl;
  return false;
}

// 同一实体的任一通道命中封禁即视为被封禁。
bool OSDMap::is_blocklisted(const entity_addrvec_t& av, CephContext *cct) const
{
  if (blocklist.empty() && range_blocklist.empty())
    return false;

  for (auto& a : av.v) {
    if (is_blocklisted(a, cct)) {
      return true;
    }
  }

  return false;
}

// 分别追加单地址和网段记录，保留每条记录的到期时间。
void OSDMap::get_blocklist(list<pair<entity_addr_t,utime_t> > *bl,
			   std::list<std::pair<entity_addr_t,utime_t> > *rl) const
{
   std::copy(blocklist.begin(), blocklist.end(), std::back_inserter(*bl));
   std::copy(range_blocklist.begin(), range_blocklist.end(),
	     std::back_inserter(*rl));
}

// 仅收集两类封禁键时由输出集合去重。
void OSDMap::get_blocklist(std::set<entity_addr_t> *bl,
			   std::set<entity_addr_t> *rl) const
{
  for (const auto &i : blocklist) {
    bl->insert(i.first);
  }
  for (const auto &i : range_blocklist) {
    rl->insert(i.first);
  }
}

// 统一调整所有以 OSD 编号为下标的表，编号上界本身不可用。
void OSDMap::set_max_osd(int m)
{
  max_osd = m;
  // 新槽位默认不存在且权重为零，扩容不会自动加入放置集合。
  osd_state.resize(max_osd, 0);
  osd_weight.resize(max_osd, CEPH_OSD_OUT);
  osd_info.resize(max_osd);
  osd_xinfo.resize(max_osd);
  // 四类通信地址和身份表必须使用相同的编号空间。
  osd_addrs->client_addrs.resize(max_osd);
  osd_addrs->cluster_addrs.resize(max_osd);
  osd_addrs->hb_back_addrs.resize(max_osd);
  osd_addrs->hb_front_addrs.resize(max_osd);
  osd_uuid->resize(max_osd);
  // 仅在已启用亲和力表时为新增槽位补默认值。
  if (osd_primary_affinity)
    osd_primary_affinity->resize(max_osd, CEPH_OSD_DEFAULT_PRIMARY_AFFINITY);

  // 缩容可能截掉有效成员，需重算统计值。
  calc_num_osds();
}

// 从现存槽位重建成员、在线和参与放置三项计数。
int OSDMap::calc_num_osds()
{
  num_osd = 0;
  num_up_osd = 0;
  num_in_osd = 0;
  for (int i=0; i<max_osd; i++) {
    // 编号空洞即使留有其他位也不计入成员。
    if (osd_state[i] & CEPH_OSD_EXISTS) {
      ++num_osd;
      if (osd_state[i] & CEPH_OSD_UP) {
	++num_up_osd;
      }
      // 权重非零即计入集合，下线的 OSD 也可能仍在其中。
      if (get_weight(i) != CEPH_OSD_OUT) {
	++num_in_osd;
      }
    }
  }
  return num_osd;
}

// 将设备容量状态按 CRUSH 规则反查到可能受影响的池。
void OSDMap::get_full_pools(CephContext *cct,
                            set<int64_t> *full,
                            set<int64_t> *backfillfull,
                            set<int64_t> *nearfull) const
{
  ceph_assert(full);
  ceph_assert(backfillfull);
  ceph_assert(nearfull);
  // 输出集合只保留当前地图的结果。
  full->clear();
  backfillfull->clear();
  nearfull->clear();

  vector<int> full_osds;
  vector<int> backfillfull_osds;
  vector<int> nearfull_osds;
  for (int i = 0; i < max_osd; ++i) {
    // 只考虑存在、在线且参与放置的设备。
    if (exists(i) && is_up(i) && is_in(i)) {
      // 同一设备按最严重的容量状态归类。
      if (osd_state[i] & CEPH_OSD_FULL)
        full_osds.push_back(i);
      else if (osd_state[i] & CEPH_OSD_BACKFILLFULL)
	backfillfull_osds.push_back(i);
      else if (osd_state[i] & CEPH_OSD_NEARFULL)
	nearfull_osds.push_back(i);
    }
  }

  // 各类设备分别反查池，同一个池可能出现在多个集合中。
  for (auto i: full_osds) {
    get_pool_ids_by_osd(cct, i, full);
  }
  for (auto i: backfillfull_osds) {
    get_pool_ids_by_osd(cct, i, backfillfull);
  }
  for (auto i: nearfull_osds) {
    get_pool_ids_by_osd(cct, i, nearfull);
  }
}

void OSDMap::get_full_osd_counts(set<int> *full, set<int> *backfill,
				 set<int> *nearfull) const
{
  full->clear();
  backfill->clear();
  nearfull->clear();
  for (int i = 0; i < max_osd; ++i) {
    if (exists(i) && is_up(i) && is_in(i)) {
      if (osd_state[i] & CEPH_OSD_FULL)
	full->emplace(i);
      else if (osd_state[i] & CEPH_OSD_BACKFILLFULL)
	backfill->emplace(i);
      else if (osd_state[i] & CEPH_OSD_NEARFULL)
	nearfull->emplace(i);
    }
  }
}

void OSDMap::get_out_of_subnet_osd_counts(CephContext *cct,
                                          std::string const &public_network,
                                          set<int> *unreachable) const
{
  unreachable->clear();
  for (int i = 0; i < max_osd; i++) {
    if (exists(i) && is_up(i)) {
      if (const auto& addrs = get_addrs(i).v; !addrs.empty()) {
        for (const auto& addr : addrs) {
          if (!is_addr_in_subnet(cct, public_network, addr)) {
            unreachable->emplace(i);
          }
        }
      }
    }
  }
}

// 向调用方集合追加所有现存编号，跳过编号空洞。
void OSDMap::get_all_osds(set<int32_t>& ls) const
{
  for (int i=0; i<max_osd; i++)
    if (exists(i))
      ls.insert(i);
}

// 在线成员按 UP 状态筛选，不要求权重非零。
void OSDMap::get_up_osds(set<int32_t>& ls) const
{
  for (int i = 0; i < max_osd; i++) {
    if (is_up(i))
      ls.insert(i);
  }
}

// 找出仍保留身份但已退出放置的设备。
void OSDMap::get_out_existing_osds(set<int32_t>& ls) const
{
  for (int i = 0; i < max_osd; i++) {
    if (exists(i) && get_weight(i) == CEPH_OSD_OUT)
      ls.insert(i);
  }
}

void OSDMap::get_flag_set(set<string> *flagset) const
{
  for (unsigned i = 0; i < sizeof(flags) * 8; ++i) {
    if (flags & (1<<i)) {
      flagset->insert(get_flag_string(flags & (1<<i)));
    }
  }
}

void OSDMap::calc_state_set(int state, set<string>& st)
{
  unsigned t = state;
  for (unsigned s = 1; t; s <<= 1) {
    if (t & s) {
      t &= ~s;
      st.insert(ceph_osd_state_name(s));
    }
  }
}

// 以输入中的最大权重为满权重，将相对值写入待应用增量。
void OSDMap::adjust_osd_weights(const map<int,double>& weights, Incremental& inc) const
{
  float max = 0;
  // 先找归一化分母，非空输入需有正权重才能用于下方除法。
  for (const auto &weight : weights) {
    if (weight.second > max)
      max = weight.second;
  }

  for (const auto &weight : weights) {
    // 按 OSD 权重定点刻度截取整数，当前地图保持不变。
    inc.new_weight[weight.first] = (unsigned)((weight.second / max) * CEPH_OSD_IN);
  }
}

// 用客户端或集群通道地址反查首个现存 OSD，未命中返回负值。
int OSDMap::identify_osd(const entity_addr_t& addr) const
{
  for (int i=0; i<max_osd; i++)
    if (exists(i) && (get_addrs(i).contains(addr) ||
		      get_cluster_addrs(i).contains(addr)))
      return i;
  return -1;
}

// UUID 必须属于现存槽位，已撤销的编号不参与身份匹配。
int OSDMap::identify_osd(const uuid_d& u) const
{
  for (int i=0; i<max_osd; i++)
    if (exists(i) && get_uuid(i) == u)
      return i;
  return -1;
}

// 将查找范围扩大到两条心跳通道，任一端点匹配即可。
int OSDMap::identify_osd_on_all_channels(const entity_addr_t& addr) const
{
  for (int i=0; i<max_osd; i++)
    if (exists(i) && (get_addrs(i).contains(addr) ||
		      get_cluster_addrs(i).contains(addr) ||
		      get_hb_back_addrs(i).contains(addr) ||
		      get_hb_front_addrs(i).contains(addr)))
      return i;
  return -1;
}

// 按主机地址查找首个匹配设备，同机多个 OSD 时不能据此唯一识别。
int OSDMap::find_osd_on_ip(const entity_addr_t& ip) const
{
  for (int i=0; i<max_osd; i++)
    if (exists(i) && (get_addrs(i).is_same_host(ip) ||
		      get_cluster_addrs(i).is_same_host(ip)))
      return i;
  return -1;
}


// 汇总指定实体理解当前地图所需的能力，可另行返回参与协商的掩码。
uint64_t OSDMap::get_features(int entity_type, uint64_t *pmask) const
{
  uint64_t features = 0;  // things we actually have
  uint64_t mask = 0;      // things we could have

  // 不同代的非默认 CRUSH 参数可能分别改变放置结果。
  if (crush->has_nondefault_tunables())
    features |= CEPH_FEATURE_CRUSH_TUNABLES;
  if (crush->has_nondefault_tunables2())
    features |= CEPH_FEATURE_CRUSH_TUNABLES2;
  if (crush->has_nondefault_tunables3())
    features |= CEPH_FEATURE_CRUSH_TUNABLES3;
  if (crush->has_v4_buckets())
    features |= CEPH_FEATURE_CRUSH_V4;
  if (crush->has_nondefault_tunables5())
    features |= CEPH_FEATURE_CRUSH_TUNABLES5;
  // 无法兼容旧表示的选择参数需要接收端显式支持。
  if (crush->has_incompat_choose_args())
    features |= CEPH_FEATUREMASK_CRUSH_CHOOSE_ARGS;
  // 使用多步重试规则或其非默认参数都会提高能力要求。
  if (crush->has_nondefault_tunables_msr() ||
      crush->has_msr_rules())
    features |= CEPH_FEATUREMASK_CRUSH_MSR;
  mask |= CEPH_FEATURES_CRUSH;

  // 整组和逐项修正共用成员覆盖能力。
  if (!pg_upmap.empty() || !pg_upmap_items.empty())
    features |= CEPH_FEATUREMASK_OSDMAP_PG_UPMAP;
  mask |= CEPH_FEATUREMASK_OSDMAP_PG_UPMAP;
  // 即使没有成员修正，单独覆盖主也需要 Reef 能力。
  if (!pg_upmap_primaries.empty())
    features |= CEPH_FEATUREMASK_SERVER_REEF;
  mask |= CEPH_FEATUREMASK_SERVER_REEF;

  // 所有池的要求取并集，一个池使用新算法就会影响整图兼容性。
  for (auto &pool: pools) {
    if (pool.second.has_flag(pg_pool_t::FLAG_HASHPSPOOL)) {
      features |= CEPH_FEATURE_OSDHASHPSPOOL;
    }
    // 基础池和缓存层任一侧都需要分层支持。
    if (!pool.second.tiers.empty() ||
	pool.second.is_tier()) {
      features |= CEPH_FEATURE_OSD_CACHEPOOL;
    }
    int ruleid = pool.second.get_crush_rule();
    // 仅对有效的非负规则编号检查各代规则能力。
    if (ruleid >= 0) {
      if (crush->is_v2_rule(ruleid))
	features |= CEPH_FEATURE_CRUSH_V2;
      if (crush->is_v3_rule(ruleid))
	features |= CEPH_FEATURE_CRUSH_TUNABLES3;
      if (crush->is_v5_rule(ruleid))
	features |= CEPH_FEATURE_CRUSH_TUNABLES5;
    }
  }
  // once the operator requires clients that can follow a pool migration,
  // the others stay out, after a migration too: a client that holds a
  // migrated pool's old id cannot follow the redirect. MDSs are clients of
  // the OSDs, which require this of everything but mons and OSDs
  // 迁移要求只在标志启用时约束客户端与元数据服务器。
  if ((entity_type == CEPH_ENTITY_TYPE_CLIENT ||
       entity_type == CEPH_ENTITY_TYPE_MDS) &&
      test_flag(CEPH_OSDMAP_REQUIRE_POOL_MIGRATION)) {
    features |= CEPH_FEATUREMASK_POOL_MIGRATION;
  }
  mask |= CEPH_FEATURE_OSDHASHPSPOOL | CEPH_FEATURE_OSD_CACHEPOOL |
          CEPH_FEATUREMASK_POOL_MIGRATION;

  // 仅分配亲和力数组不会提高要求，至少一个值偏离默认才生效。
  if (osd_primary_affinity) {
    for (int i = 0; i < max_osd; ++i) {
      if ((*osd_primary_affinity)[i] != CEPH_OSD_DEFAULT_PRIMARY_AFFINITY) {
	features |= CEPH_FEATURE_OSD_PRIMARY_AFFINITY;
	break;
      }
    }
  }
  mask |= CEPH_FEATURE_OSD_PRIMARY_AFFINITY;

  // 守护进程的发行版与伸展能力要求单独计算。
  if (entity_type == CEPH_ENTITY_TYPE_OSD) {
    const uint64_t jewel_features = CEPH_FEATURE_SERVER_JEWEL;
    if (require_osd_release >= ceph_release_t::jewel) {
      features |= jewel_features;
    }
    mask |= jewel_features;

    // Kraken 要求还包含新版地址消息支持。
    const uint64_t kraken_features = CEPH_FEATUREMASK_SERVER_KRAKEN
      | CEPH_FEATURE_MSG_ADDR2;
    if (require_osd_release >= ceph_release_t::kraken) {
      features |= kraken_features;
    }
    mask |= kraken_features;

    // 启用集群伸展模式时将对应能力纳入协商。
    if (stretch_mode_enabled) {
      features |= CEPH_FEATUREMASK_STRETCH_MODE;
      mask |= CEPH_FEATUREMASK_STRETCH_MODE;
    }
    // an OSD of an earlier release would judge stretch pools by its rules
    // 分区放置的能力位与伸展模式开关分开判断。
    if (stretch_zones()) {
      features |= CEPH_FEATUREMASK_OSD_STRETCH_ZONES;
    }
    mask |= CEPH_FEATUREMASK_OSD_STRETCH_ZONES;
  }

  // 客户端下限已到 Nautilus 时所有实体都要求新版认证。
  if (require_min_compat_client >= ceph_release_t::nautilus) {
    // if min_compat_client is >= nautilus, require v2 cephx signatures
    // from everyone
    features |= CEPH_FEATUREMASK_CEPHX_V2;
  } else if (require_osd_release >= ceph_release_t::nautilus &&
	     entity_type == CEPH_ENTITY_TYPE_OSD) {
    // if osds are >= nautilus, at least require the signatures from them
    features |= CEPH_FEATUREMASK_CEPHX_V2;
  }
  mask |= CEPH_FEATUREMASK_CEPHX_V2;

  // 调用方可只取实际需求，忽略可协商范围。
  if (pmask)
    *pmask = mask;
  return features;
}

// 按新到旧匹配客户端能力，首个命中项确定兼容下限。
ceph_release_t OSDMap::get_min_compat_client() const
{
  uint64_t f = get_features(CEPH_ENTITY_TYPE_CLIENT, nullptr);

  if (HAVE_FEATURE(f, SERVER_VAMPIRE)) {
    return ceph_release_t::vampire;
  }
  // 池迁移使用单独定义的最低兼容版本。
  if (HAVE_FEATURE(f, POOL_MIGRATION)) {
    return POOL_MIGRATION_MIN_COMPAT_CLIENT;
  }
  if (HAVE_FEATURE(f, CRUSH_MSR)) {
    return ceph_release_t::squid;        // v19.2.0
  }
  // 仅主覆盖也会将最低版本提高到 Reef。
  if (HAVE_FEATURE(f, SERVER_REEF)) {	 // v18.2.3 (upmap-primary; see #61948)
    return ceph_release_t::reef;
  }
  // 成员覆盖和非兼容选择参数都要求至少 Luminous。
  if (HAVE_FEATURE(f, OSDMAP_PG_UPMAP) ||      // v12.0.0-1733-g27d6f43
      HAVE_FEATURE(f, CRUSH_CHOOSE_ARGS)) {    // v12.0.1-2172-gef1ef28
    return ceph_release_t::luminous;  // v12.2.0
  }
  if (HAVE_FEATURE(f, CRUSH_TUNABLES5)) {      // v10.0.0-612-g043a737
    return ceph_release_t::jewel;     // v10.2.0
  }
  if (HAVE_FEATURE(f, CRUSH_V4)) {             // v0.91-678-g325fc56
    return ceph_release_t::hammer;    // v0.94.0
  }
  if (HAVE_FEATURE(f, OSD_PRIMARY_AFFINITY) || // v0.76-553-gf825624
      HAVE_FEATURE(f, CRUSH_TUNABLES3) ||      // v0.76-395-ge20a55d
      HAVE_FEATURE(f, OSD_CACHEPOOL)) {        // v0.67-401-gb91c1c5
    return ceph_release_t::firefly;   // v0.80.0
  }
  if (HAVE_FEATURE(f, CRUSH_TUNABLES2) ||      // v0.54-684-g0cc47ff
      HAVE_FEATURE(f, OSDHASHPSPOOL)) {        // v0.57-398-g8cc2b0f
    return ceph_release_t::dumpling;  // v0.67.0
  }
  if (HAVE_FEATURE(f, CRUSH_TUNABLES)) {       // v0.48argonaut-206-g6f381af
    return ceph_release_t::argonaut;  // v0.48argonaut-206-g6f381af
  }
  // 未用到更高版本特性时返回这里支持的最低档。
  return ceph_release_t::argonaut;    // v0.48argonaut-206-g6f381af
}

// 返回显式配置的客户端下限，区别于按实际特性推导的结果。
ceph_release_t OSDMap::get_require_min_compat_client() const
{
  return require_min_compat_client;
}

// 重算在线 OSD 有效能力的交集，无有效报告时保留零。
void OSDMap::_calc_up_osd_features()
{
  bool first = true;
  cached_up_osd_features = 0;
  for (int osd = 0; osd < max_osd; ++osd) {
    // 离线成员不参与本次能力协商。
    if (!is_up(osd))
      continue;
    const osd_xinfo_t &xi = get_xinfo(osd);
    // 跳过全零的异常报告，避免抹掉其他成员的共同能力。
    if (xi.features == 0)
      continue;  // bogus xinfo, maybe #20751 or similar, skipping
    // 首份有效报告提供初值，后续只保留各方都有的位。
    if (first) {
      cached_up_osd_features = xi.features;
      first = false;
    } else {
      cached_up_osd_features &= xi.features;
    }
  }
}

// 返回最近一次重算的在线成员能力，不在读路径重新扫描。
uint64_t OSDMap::get_up_osd_features() const
{
  return cached_up_osd_features;
}

// 只要在线成员的迟滞概率或间隔仍非零就报告存在迟滞记录。
bool OSDMap::any_osd_laggy() const
{
  for (int osd = 0; osd < max_osd; ++osd) {
    if (!is_up(osd)) { continue; }
    const auto &xi = get_xinfo(osd);
    if (xi.laggy_probability || xi.laggy_interval) {
      return true;
    }
  }
  return false;
}

// 让不同版本的地图共享内容相同的存储，减少历史地图占用。
void OSDMap::dedup(const OSDMap *o, OSDMap *n)
{
  using ceph::encode;
  if (o->epoch == n->epoch)
    return;

  int diff = 0;

  // do addrs match?
  // 编号上界不同只能复用共同范围内的单项。
  if (o->max_osd != n->max_osd)
    diff++;
  for (int i = 0; i < o->max_osd && i < n->max_osd; i++) {
    // 客户端地址向量必须双方存在且内容相同才可替换指针。
    if ( n->osd_addrs->client_addrs[i] &&  o->osd_addrs->client_addrs[i] &&
	*n->osd_addrs->client_addrs[i] == *o->osd_addrs->client_addrs[i])
      n->osd_addrs->client_addrs[i] = o->osd_addrs->client_addrs[i];
    else
      diff++;
    // 集群通道可独立复用，不依赖客户端地址是否相同。
    if ( n->osd_addrs->cluster_addrs[i] &&  o->osd_addrs->cluster_addrs[i] &&
	*n->osd_addrs->cluster_addrs[i] == *o->osd_addrs->cluster_addrs[i])
      n->osd_addrs->cluster_addrs[i] = o->osd_addrs->cluster_addrs[i];
    else
      diff++;
    // 两条心跳通道分别比较，缺失指针也会阻止整表共享。
    if ( n->osd_addrs->hb_back_addrs[i] &&  o->osd_addrs->hb_back_addrs[i] &&
	*n->osd_addrs->hb_back_addrs[i] == *o->osd_addrs->hb_back_addrs[i])
      n->osd_addrs->hb_back_addrs[i] = o->osd_addrs->hb_back_addrs[i];
    else
      diff++;
    if ( n->osd_addrs->hb_front_addrs[i] &&  o->osd_addrs->hb_front_addrs[i] &&
	*n->osd_addrs->hb_front_addrs[i] == *o->osd_addrs->hb_front_addrs[i])
      n->osd_addrs->hb_front_addrs[i] = o->osd_addrs->hb_front_addrs[i];
    else
      diff++;
  }
  // 长度和所有通道都通过比较后才共享整个地址表。
  if (diff == 0) {
    // zoinks, no differences at all!
    n->osd_addrs = o->osd_addrs;
  }

  // does crush match?
  ceph::buffer::list oc, nc;
  // 用同一组特性编码两份 CRUSH，避免因编码布局差异误判。
  encode(*o->crush, oc, CEPH_FEATURES_SUPPORTED_DEFAULT);
  encode(*n->crush, nc, CEPH_FEATURES_SUPPORTED_DEFAULT);
  if (oc.contents_equal(nc)) {
    n->crush = o->crush;
  }

  // does pg_temp match?
  // 临时成员表相同即可共享，不要求主覆盖表也相同。
  if (*o->pg_temp == *n->pg_temp)
    n->pg_temp = o->pg_temp;

  // does primary_temp match?
  // 临时主表先比条数，再核对每个 PG 的主编号。
  if (o->primary_temp->size() == n->primary_temp->size()) {
    if (*o->primary_temp == *n->primary_temp)
      n->primary_temp = o->primary_temp;
  }

  // do uuids match?
  // 身份向量需长度及各槽位 UUID 完全一致。
  if (o->osd_uuid->size() == n->osd_uuid->size() &&
      *o->osd_uuid == *n->osd_uuid)
    n->osd_uuid = o->osd_uuid;
}

// 用候选地图判断临时覆盖是否仍必要，把清理动作写回待提交增量。
void OSDMap::clean_temps(CephContext *cct,
			 const OSDMap& oldmap,
			 const OSDMap& nextmap,
			 Incremental *pending_inc)
{
  ldout(cct, 10) << __func__ << dendl;

  // 逐个检查应用本轮变化后仍存在的临时成员表。
  for (auto pg : *nextmap.pg_temp) {
    // if pool does not exist, remove any existing pg_temps associated with
    // it.  we don't care about pg_temps on the pending_inc either; if there
    // are new_pg_temp entries on the pending, clear them out just as well.
    // 池已删除时用空向量通知接收端撤销该项。
    if (!nextmap.have_pg_pool(pg.first.pool())) {
      ldout(cct, 10) << __func__ << " removing pg_temp " << pg.first
		     << " for nonexistent pool " << pg.first.pool() << dendl;
      pending_inc->new_pg_temp[pg.first].clear();
      continue;
    }
    // 池仍在也可能因 PG 数量缩减而失去这个 PG。
    if (!nextmap.pg_exists(pg.first)) {
      ldout(cct, 10) << __func__ << " removing pg_temp " << pg.first
                     << " for nonexistent pg " << dendl;
      pending_inc->new_pg_temp[pg.first].clear();
      continue;
    }
    // all osds down?
    unsigned num_up = 0;
    // 这里只需证明至少一个成员在线，首次命中即可停止。
    for (auto o : pg.second) {
      if (!nextmap.is_down(o)) {
	++num_up;
	break;
      }
    }
    // 全部下线的临时集合无法提供服务，撤销后允许回退到 up。
    if (num_up == 0) {
      ldout(cct, 10) << __func__ << "  removing pg_temp " << pg.first
		     << " with all down osds" << pg.second << dendl;
      pending_inc->new_pg_temp[pg.first].clear();
      continue;
    }
    // redundant pg_temp?
    vector<int> raw_up;
    int primary;
    // 以不含临时覆盖的 up 为基准，pg_to_raw_up 给出的参考主可能已被过滤。
    nextmap.pg_to_raw_up(pg.first, &raw_up, &primary);
    bool remove = false;
    const pg_pool_t *pool = nextmap.get_pg_pool(pg.first.pool());
    // 先还原分片顺序，避免把主前置的存储布局误判为成员变化。
    auto acting_set = nextmap.pgtemp_undo_primaryfirst(*pool, pg.first, pg.second);
    if (raw_up == acting_set) {
      bool keep = false;
      // Optimized EC pools may set acting to be the same as up to
      // force a change of primary shard - do not remove pg_temp
      // if it is being used for this purpose
      // 优化纠删码池即使成员相同也可能需要临时指定主分片。
      if (pool->allows_ecoptimizations()) {
        // primary might not be in raw_up - so keep pg_temp unless
	// proven that the primary is not a non-primary shard
	keep = true;
        // 只检查首个与参考主同号的位置，未找到或该分片不能任主时不判为冗余。
        for (unsigned int i = 0; i < raw_up.size(); ++i) {
	  if (raw_up[i] == primary) {
	    if (!pool->is_nonprimary_shard(shard_id_t(i))) {
	      // pg_temp not required
	      keep = false;
	    }
	    break;
	  }
	}
      }
      // 普通池成员一致或已证实无需纠正主时才标记删除。
      if (!keep) {
	ldout(cct, 10) << __func__ << "  removing pg_temp " << pg.first << " "
		       << pg.second << " that matches raw_up mapping" << dendl;
	remove = true;
      }
    }
    // oversized pg_temp?
    // 临时成员数超过新池大小时无条件撤销。
    if (pg.second.size() > nextmap.get_pg_pool(pg.first.pool())->get_size()) {
      ldout(cct, 10) << __func__ << "  removing pg_temp " << pg.first << " "
		     << pg.second << " exceeds pool size" << dendl;
      remove = true;
    }
    if (remove) {
      // 已发布的项要发送删除标记，仅在本轮新增的项直接撤回。
      if (oldmap.pg_temp->count(pg.first))
	pending_inc->new_pg_temp[pg.first].clear();
      else
	pending_inc->new_pg_temp.erase(pg.first);
    }
  }
  
  // 临时主独立清理，即使没有临时成员表也会检查。
  for (auto &pg : *nextmap.primary_temp) {
    // primary down?
    // 目标已下线时用负一撤销临时主。
    if (nextmap.is_down(pg.second)) {
      ldout(cct, 10) << __func__ << "  removing primary_temp " << pg.first
		     << " to down " << pg.second << dendl;
      pending_inc->new_primary_temp[pg.first] = -1;
      continue;
    }
    // redundant primary_temp?
    vector<int> real_up, templess_up;
    int real_primary, templess_primary;
    pg_t pgid = pg.first;
    // 对比当前 acting 主与不使用临时表时的主。
    nextmap.pg_to_acting_osds(pgid, &real_up, &real_primary);
    nextmap.pg_to_raw_up(pgid, &templess_up, &templess_primary);
    if (real_primary == templess_primary){
      ldout(cct, 10) << __func__ << "  removing primary_temp "
		     << pgid << " -> " << real_primary
		     << " (unnecessary/redundant)" << dendl;
      // 旧图已有覆盖就显式删除，否则只取消尚未发布的设置。
      if (oldmap.primary_temp->count(pgid))
	pending_inc->new_primary_temp[pgid] = -1;
      else
	pending_inc->new_primary_temp.erase(pgid);
    }
  }
}

// 汇集三种持久覆盖的 PG 键，同一 PG 可能被追加多次。
void OSDMap::get_upmap_pgs(vector<pg_t> *upmap_pgs) const
{
  upmap_pgs->reserve(pg_upmap.size() + pg_upmap_items.size() + pg_upmap_primaries.size());
  for (auto& p : pg_upmap)
    upmap_pgs->push_back(p.first);
  for (auto& p : pg_upmap_items)
    upmap_pgs->push_back(p.first);
  for (auto& p : pg_upmap_primaries)
    upmap_pgs->push_back(p.first);
}

// 在当前图上筛出须整项撤销、仅撤主或可精简的放置修正。
bool OSDMap::check_pg_upmaps(
  CephContext *cct,
  const vector<pg_t>& to_check,
  vector<pg_t> *to_cancel,
  vector<pg_t> *to_cancel_upmap_primary_only,
  set<uint64_t> *affected_pools,
  map<pg_t, mempool::osdmap::vector<pair<int,int>>> *to_remap) const
{
  bool any_change = false;
  // 同一规则下的多个 PG 共用本轮计算出的设备权重表。
  map<int, map<int, float>> rule_weight_map;
  for (auto& pg : to_check) {
    const pg_pool_t *pi = get_pg_pool(pg.pool());
    // 按待生效的 PG 数量排除已删除的池及即将消失的合并源。
    if (!pi || pg.ps() >= pi->get_pg_num_pending()) {
      ldout(cct, 0) << __func__ << " pg " << pg << " is gone or merge source"
		    << dendl;
      to_cancel->push_back(pg);
      affected_pools->emplace(pg.pool());
      continue;
    }
    // 合并中的 PG 也撤销覆盖，并登记需要重新检查主分布的池。
    if (pi->is_pending_merge(pg, nullptr)) {
      ldout(cct, 0) << __func__ << " pg " << pg << " is pending merge"
		    << dendl;
      to_cancel->push_back(pg);
      affected_pools->emplace(pg.pool());
      continue;
    }
    vector<int> raw, up;
    // up 在这里已应用成员和主覆盖，但还没过滤下线设备，也没按亲和力选主。
    pg_to_raw_upmap(pg, &raw, &up);
    auto crush_rule = get_pg_pool_crush_rule(pg);
    // 让 CRUSH 按池规则和目标宽度验证修正后的成员。
    auto r = crush->verify_upmap(cct,
                                 crush_rule,
                                 get_pg_pool_size(pg),
                                 up);
    // 规则验证失败时整项作废，跳过后续精简。
    if (r < 0) {
      ldout(cct, 0) << __func__ << " verify_upmap of pg " << pg
                    << " returning " << r
                    << dendl;
      to_cancel->push_back(pg);
      continue;
    }
    // 成员合法仍可能破坏伸展区域的连续分块。
    if (!keeps_zone_blocks(*pi, crush_rule, up)) {
      ldout(cct, 0) << __func__ << " pg " << pg << " upmap " << up
                    << " does not keep the pool's zone blocks"
                    << dendl;
      to_cancel->push_back(pg);
      continue;
    }
    // below we check against crush-topology changing..
    auto rule_entry = rule_weight_map.find(crush_rule);
    // 首次遇到该规则才展开其可选设备及权重。
    if (rule_entry == rule_weight_map.end()) {
      rule_entry = rule_weight_map.emplace(crush_rule, map<int, float>()).first;
      auto r = crush->get_rule_weight_osd_map(crush_rule, &rule_entry->second);
      // 获取失败时丢掉未完成的缓存，跳过本 PG 而不直接宣告覆盖无效。
      if (r < 0) {
        lderr(cct) << __func__ << " unable to get crush weight_map for "
                   << "crush_rule " << crush_rule
                   << dendl;
        rule_weight_map.erase(rule_entry);
        continue;
      }
    }
    const map<int, float> &weight_map = rule_entry->second;
    ldout(cct, 10) << __func__ << " pg " << pg
                   << " weight_map " << weight_map
                   << dendl;
    // 修正后的每个成员都必须还在当前规则可达的设备中。
    for (auto osd : up) {
      auto it = weight_map.find(osd);
      if (it == weight_map.end()) {
        ldout(cct, 10) << __func__ << " pg " << pg << ": osd " << osd << " is gone or has "
	              << "been moved out of the specific crush-tree"
		      << dendl;
        to_cancel->push_back(pg);
        break;
      }
      // 将 CRUSH 规则权重乘以设备的调整系数，任一为零都会排除该目标。
      auto adjusted_weight = get_weightf(it->first) * it->second;
      if (adjusted_weight == 0) {
        ldout(cct, 10) << __func__ << " pg " << pg << ": osd " << osd
	              << " is out/crush-out"
		    << dendl;
        to_cancel->push_back(pg);
        break;
      }
    }
    // 已判定整项撤销的 PG 不再生成局部修正。
    if (!to_cancel->empty() && to_cancel->back() == pg)
      continue;

    // okay, upmap is valid
    // continue to check if it is still necessary
    auto i = pg_upmap.find(pg);
    if (i != pg_upmap.end()) {
      // 整组覆盖与原始向量完全一致时已经多余。
      if (i->second == raw) {
        ldout(cct, 10) << __func__ << "removing redundant pg_upmap " << i->first << " "
                       << i->second << dendl;
        to_cancel->push_back(pg);
        continue;
      }
      // 池大小改变后，旧向量可能不再满足副本数要求。
      if ((int)i->second.size() != get_pg_pool_size(pg)) {
        ldout(cct, 10) << __func__ << "removing pg_upmap " << i->first << " "
                       << i->second << " != pool size " << get_pg_pool_size(pg)
                       << dendl;
        to_cancel->push_back(pg);
        continue;
      }
    }
    auto j = pg_upmap_items.find(pg);
    if (j != pg_upmap_items.end()) {
      mempool::osdmap::vector<pair<int,int>> newmap;
      // 按原顺序重建仍可用的替换对。
      for (auto& p : j->second) {
	auto osd_from = p.first;
	auto osd_to = p.second;
        // 源已不在原始集合中时，这一对没有可替换的位置。
        if (std::find(raw.begin(), raw.end(), osd_from) == raw.end()) {
          // cancel mapping if source osd does not exist anymore
          ldout(cct, 20) << __func__ << " pg_upmap_items (source osd does not exist) " << pg_upmap_items << dendl;
          continue;
        }
        // 目标是有效编号且权重为零时舍弃该对，空槽标记另行对待。
        if (osd_to != CRUSH_ITEM_NONE && osd_to < max_osd &&
            osd_to >= 0 && osd_weight[osd_to] == 0) {
          // cancel mapping if target osd is out
          ldout(cct, 20) << __func__ << " pg_upmap_items (target osd is out) " << pg_upmap_items << dendl;
          continue;
        }
        newmap.push_back(p);
      }
      // 没有剩余替换时撤销整项。
      if (newmap.empty()) {
        ldout(cct, 10) << __func__ << " removing no-op pg_upmap_items "
                       << j->first << " " << j->second
                       << dendl;
        to_cancel->push_back(pg);
      // 仅部分失效时用精简后的列表覆盖旧值。
      } else if (newmap != j->second) {
        // check partial no-op here.
        ldout(cct, 10) << __func__ << " simplifying partially no-op pg_upmap_items "
                       << j->first << " " << j->second
                       << " -> " << newmap
                       << dendl;
        to_remap->insert({pg, newmap});
        any_change = true;
      }
    }
    // Cancel any pg_upmap_primary mapping where the mapping is set
    //   to an OSD outside the raw set, or if the mapping is redundant
    auto k = pg_upmap_primaries.find(pg);
    if (k != pg_upmap_primaries.end()) {
      auto curr_prim = k->second;
      bool valid_prim = false;
      // 此处按原始成员检查主编号，原首位上的覆盖也判为冗余。
      for (auto osd : raw) {
        if ((curr_prim == osd) &&
	    (curr_prim != raw.front())) {
	  valid_prim = true;
          break;
	}
      }
      // 仅主选择不合适时保留独立的成员修正。
      if (!valid_prim) {
        ldout(cct, 10) << __func__ << " pg_upmap_primary (PG " << pg << " has an invalid or redundant primary: "
		      << curr_prim << " -> " << raw << ")" << dendl;
        to_cancel_upmap_primary_only->push_back(pg);
        any_change = true;
      }
    }
  }
  // 除局部改写外，两类撤销任一非空也意味着有变更。
  any_change = any_change || !to_cancel->empty() || !to_cancel_upmap_primary_only->empty();
  return any_change;
}

// 将核查结果转换为增量中的新增、替换和撤销项。
void OSDMap::clean_pg_upmaps(
  CephContext *cct,
  Incremental *pending_inc,
  const vector<pg_t>& to_cancel,
  const vector<pg_t>& to_cancel_upmap_primary_only,
  const set<uint64_t>& affected_pools,
  const map<pg_t, mempool::osdmap::vector<pair<int,int>>>& to_remap) const
{
  // 全量撤销需逐一清理三种覆盖，避免残留另一种修正。
  for (auto &pg: to_cancel) {
    auto i = pending_inc->new_pg_upmap.find(pg);
    // 尚未提交的整组覆盖直接从新增表移除。
    if (i != pending_inc->new_pg_upmap.end()) {
      ldout(cct, 10) << __func__ << " cancel invalid pending "
                     << "pg_upmap entry "
                     << i->first << "->" << i->second
                     << dendl;
      pending_inc->new_pg_upmap.erase(i);
    }
    auto j = pg_upmap.find(pg);
    // 图上已存在的整组覆盖还需要独立的删除指令。
    if (j != pg_upmap.end()) {
      ldout(cct, 10) << __func__ << " cancel invalid pg_upmap entry "
                     << j->first << "->" << j->second
                     << dendl;
      pending_inc->old_pg_upmap.insert(pg);
    }
    // 同时取消本轮提议的主，避免它指向已撤销的成员。
    auto k = pending_inc->new_pg_upmap_primary.find(pg);
    if (k != pending_inc->new_pg_upmap_primary.end()) {
      ldout(cct, 10) << __func__ << " cancel invalid pending "
	             << "pg_upmap_primaries entry "
		     << k->first << "->" << k->second
		     << dendl;
      pending_inc->new_pg_upmap_primary.erase(k);
    }
    // 已生效的主选择要在旧项集合中登记。
    auto l = pg_upmap_primaries.find(pg);
    if (l != pg_upmap_primaries.end()) {
      ldout(cct, 10) << __func__ << " cancel invalid pg_upmap_primaries entry "
	             << l->first << "->" << l->second
		     << dendl;
      pending_inc->old_pg_upmap_primary.insert(pg);
    }
    // 逐项替换也可能仅存在于待提交增量。
    auto p = pending_inc->new_pg_upmap_items.find(pg);
    if (p != pending_inc->new_pg_upmap_items.end()) {
      ldout(cct, 10) << __func__ << " cancel invalid pending "
                     << "pg_upmap_items entry "
                     << p->first << "->" << p->second
                     << dendl;
      pending_inc->new_pg_upmap_items.erase(p);
    }
    // 当前图有替换对时要求接收端删除整张配对列表。
    auto q = pg_upmap_items.find(pg);
    if (q != pg_upmap_items.end()) {
      ldout(cct, 10) << __func__ << " cancel invalid "
                     << "pg_upmap_items entry "
                     << q->first << "->" << q->second
                     << dendl;
      pending_inc->old_pg_upmap_items.insert(pg);
    }
  }
  // 部分有效的列表作为新值整体写回。
  for (auto& i : to_remap)
    pending_inc->new_pg_upmap_items[i.first] = i.second;

  // Cancel mappings that are only invalid for pg_upmap_primary.
  //   For example, if a selected primary OSD does not exist
  //   in that PG's up set, it should be canceled. But this
  //   could be valid for pg_upmap/pg_upmap_items.
  // 只撤主的路径不触及成员向量及替换对。
  for (auto &pg_prim: to_cancel_upmap_primary_only) {
    auto k = pending_inc->new_pg_upmap_primary.find(pg_prim);
    if (k != pending_inc->new_pg_upmap_primary.end()) {
      ldout(cct, 10) << __func__ << " cancel invalid pending "
                     << "pg_upmap_primaries entry "
                     << k->first << "->" << k->second
                     << dendl;
      pending_inc->new_pg_upmap_primary.erase(k);
    }
    // 分别处理已发布的主和刚才取消的待发布主。
    auto l = pg_upmap_primaries.find(pg_prim);
    if (l != pg_upmap_primaries.end()) {
      ldout(cct, 10) << __func__ << " cancel invalid pg_upmap_primaries entry "
                     << l->first << "->" << l->second
                     << dendl;
      pending_inc->old_pg_upmap_primary.insert(pg_prim);
    }
  }

  // Clean all pg_upmap_primary entries where the pool size was changed,
  // as old records no longer make sense optimization-wise.
  // PG 合并等变化会改变全池分布，按池清理主覆盖。
  for (auto pid : affected_pools) {
    ldout(cct, 10) << __func__ << " cancel all pg_upmap_primaries for pool " << pid
	          << " since pg_num changed" << dendl;
    rm_all_upmap_prims(cct, pending_inc, pid);
  }
}

// 串联持久覆盖的收集、校验与增量改写。
bool OSDMap::clean_pg_upmaps(
  CephContext *cct,
  Incremental *pending_inc) const
{
  ldout(cct, 10) << __func__ << dendl;
  vector<pg_t> to_check;
  vector<pg_t> to_cancel;
  vector<pg_t> to_cancel_upmap_primary_only;
  set<uint64_t> affected_pools;
  map<pg_t, mempool::osdmap::vector<pair<int,int>>> to_remap;

  // 先收齐候选键，再统一计算各类清理动作。
  get_upmap_pgs(&to_check);
  auto any_change = check_pg_upmaps(cct, to_check, &to_cancel, &to_cancel_upmap_primary_only,
		                    &affected_pools, &to_remap);
  // 检查阶段结束后才修改调用方的待提交增量。
  clean_pg_upmaps(cct, pending_inc, to_cancel, to_cancel_upmap_primary_only, affected_pools, to_remap);
  return any_change;
}

// 将紧邻当前版本的一份增量原地应用到地图。
int OSDMap::apply_incremental(const Incremental &inc)
{
  // 新增封禁提示只描述这一轮，即使后面集群校验失败也已重置。
  new_blocklist_entries = false;
  // 首版确立集群标识，后续异集群增量返回参数错误。
  if (inc.epoch == 1)
    fsid = inc.fsid;
  else if (inc.fsid != fsid)
    return -EINVAL;
  
  // 跳版属于调用方违反前提，此处用断言拦截，不负责补图。
  ceph_assert(inc.epoch == epoch+1);

  // 在解码内嵌数据前就推进版本，后续异常没有就地回滚。
  epoch++;
  modified = inc.modified;

  // full map?
  // 携带完整地图时直接替换并返回，不再叠加零散变更。
  if (inc.fullmap.length()) {
    ceph::buffer::list bl(inc.fullmap);
    decode(bl);
    return 0;
  }

  // nope, incremental.
  // 负值表示保留原有全局标志，零则会清空它们。
  if (inc.new_flags >= 0) {
    flags = inc.new_flags;
    // the below is just to cover a newly-upgraded luminous mon
    // cluster that has to set require_jewel_osds or
    // require_kraken_osds before the osds can be upgraded to
    // luminous.
    // 兼容旧图用标志表达的版本要求，此处只提高已有下限。
    if (flags & CEPH_OSDMAP_REQUIRE_KRAKEN) {
      if (require_osd_release < ceph_release_t::kraken) {
	require_osd_release = ceph_release_t::kraken;
      }
    } else if (flags & CEPH_OSDMAP_REQUIRE_JEWEL) {
      if (require_osd_release < ceph_release_t::jewel) {
	require_osd_release = ceph_release_t::jewel;
      }
    }
  }

  // 先调整编号空间，后面的各类变更才能直接按 OSD 编号访问。
  if (inc.new_max_osd >= 0)
    set_max_osd(inc.new_max_osd);

  // 池编号上界独立于现存池数，负一表示保持原值。
  if (inc.new_pool_max != -1)
    pool_max = inc.new_pool_max;

  // 新建和替换都把本轮 epoch 记为池的最近变更版本。
  for (const auto &pool : inc.new_pools) {
    pools[pool.first] = pool.second;
    pools[pool.first].last_change = epoch;
  }

  // 保留本版快照事件，同时维护跨版本积累的待清理区间。
  new_removed_snaps = inc.new_removed_snaps;
  new_purged_snaps = inc.new_purged_snaps;
  for (auto p = new_removed_snaps.begin();
       p != new_removed_snaps.end();
       ++p) {
    // 并入本轮逻辑删除的范围，重叠区间不会重复排队。
    removed_snaps_queue[p->first].union_of(p->second);
  }
  for (auto p = new_purged_snaps.begin();
       p != new_purged_snaps.end();
       ++p) {
    auto q = removed_snaps_queue.find(p->first);
    // 已清理快照必须有对应的待清理池记录。
    ceph_assert(q != removed_snaps_queue.end());
    // 扣除实际清理的区间，池内已无积压时释放空项。
    q->second.subtract(p->second);
    if (q->second.empty()) {
      removed_snaps_queue.erase(q);
    }
  }

  // 两个零时间戳都表示相应集合本轮没有新的变化时间。
  if (inc.new_last_up_change != utime_t()) {
    last_up_change = inc.new_last_up_change;
  }
  if (inc.new_last_in_change != utime_t()) {
    last_in_change = inc.new_last_in_change;
  }

  // 改名先删除旧反向索引，防止旧名仍能找到原池。
  for (const auto &pname : inc.new_pool_names) {
    auto pool_name_entry = pool_name.find(pname.first);
    if (pool_name_entry != pool_name.end()) {
      name_pool.erase(pool_name_entry->second);
      pool_name_entry->second = pname.second;
    } else {
      pool_name[pname.first] = pname.second;
    }
    // 新建和改名最终都必须建立名称到编号的映射。
    name_pool[pname.second] = pname.first;
  }
  
  // 删除池时同步移除正反两张名称表。
  for (const auto &pool : inc.old_pools) {
    pools.erase(pool);
    name_pool.erase(pool_name[pool]);
    pool_name.erase(pool);
  }

  // 设备权重独立于在线位，先落入本轮新的放置权重。
  for (const auto &weight : inc.new_weight) {
    set_weight(weight.first, weight.second);

    // if we are marking in, clear the AUTOOUT and NEW bits, and clear
    // xinfo old_weight.
    // 非零权重表明已加入放置，清除自动移出和新建标记及旧权重。
    if (weight.second) {
      osd_state[weight.first] &= ~(CEPH_OSD_AUTOOUT | CEPH_OSD_NEW);
      osd_xinfo[weight.first].old_weight = 0;
    }
  }

  // 主亲和力只作用于选主，独立于设备参与放置的权重。
  for (const auto &primary_affinity : inc.new_primary_affinity) {
    set_primary_affinity(primary_affinity.first, primary_affinity.second);
  }

  // erasure_code_profiles
  // 纠删码配置先删后加，同名重建以新配置为准。
  for (const auto &profile : inc.old_erasure_code_profiles)
    erasure_code_profiles.erase(profile);
  
  for (const auto &profile : inc.new_erasure_code_profiles) {
    set_erasure_code_profile(profile.first, profile.second);
  }
  
  // up/down
  // 状态增量是异或掩码，必须结合原有状态解释。
  for (const auto &state : inc.new_state) {
    const auto osd = state.first;
    // 保留旧协议约定，零掩码也要求翻转 UP 位。
    int s = state.second ? state.second : CEPH_OSD_UP;
    // 原来在线且将翻转上线位时，同时记录下线版本和时间戳。
    if ((osd_state[osd] & CEPH_OSD_UP) &&
	(s & CEPH_OSD_UP)) {
      osd_info[osd].down_at = epoch;
      osd_xinfo[osd].down_stamp = modified;
    }
    // 已存在的槽位翻转存在位表示删除，需清除该身份的历史。
    if ((osd_state[osd] & CEPH_OSD_EXISTS) &&
	(s & CEPH_OSD_EXISTS)) {
      // osd is destroyed; clear out anything interesting.
      (*osd_uuid)[osd] = uuid_d();
      osd_info[osd] = osd_info_t();
      osd_xinfo[osd] = osd_xinfo_t();
      // 恢复默认亲和力并换掉四类端点，避免复用编号时继承旧地址。
      set_primary_affinity(osd, CEPH_OSD_DEFAULT_PRIMARY_AFFINITY);
      osd_addrs->client_addrs[osd].reset(new entity_addrvec_t());
      osd_addrs->cluster_addrs[osd].reset(new entity_addrvec_t());
      osd_addrs->hb_front_addrs[osd].reset(new entity_addrvec_t());
      osd_addrs->hb_back_addrs[osd].reset(new entity_addrvec_t());
      // 删除直接清零状态，忽略同一掩码中的其他翻转位。
      osd_state[osd] = 0;
    } else {
      // 其余情况只翻转指定的位，保留未提及的状态。
      osd_state[osd] ^= s;
    }
  }

  // 上线登记晚于状态翻转，同一版本可以先下线再以新地址上线。
  for (const auto &client : inc.new_up_client) {
    osd_state[client.first] |= CEPH_OSD_EXISTS | CEPH_OSD_UP;
    // 重新上线会解除此前的停止标记。
    osd_state[client.first] &= ~CEPH_OSD_STOP; // if any
    osd_addrs->client_addrs[client.first].reset(
      new entity_addrvec_t(client.second));
    // 每条上线记录都要求增量中有同编号的前后端心跳地址。
    osd_addrs->hb_back_addrs[client.first].reset(
      new entity_addrvec_t(inc.new_hb_back_up.find(client.first)->second));
    osd_addrs->hb_front_addrs[client.first].reset(
      new entity_addrvec_t(inc.new_hb_front_up.find(client.first)->second));

    // 本轮版本成为新一段在线历史的起点。
    osd_info[client.first].up_from = epoch;
  }

  // 集群内部地址可独立于客户端上线记录更新。
  for (const auto &cluster : inc.new_up_cluster)
    osd_addrs->cluster_addrs[cluster.first].reset(
      new entity_addrvec_t(cluster.second));

  // info
  // 已确认存活到的版本由上报给出，不能直接设为当前版本。
  for (const auto &thru : inc.new_up_thru)
    osd_info[thru.first].up_thru = thru.second;
  
  // 干净区间的两个边界来自同一次更新。
  for (const auto &interval : inc.new_last_clean_interval) {
    osd_info[interval.first].last_clean_begin = interval.second.first;
    osd_info[interval.first].last_clean_end = interval.second.second;
  }
  
  // 宣告丢失的版本独立于最近一次下线版本。
  for (const auto &lost : inc.new_lost)
    osd_info[lost.first].lost_at = lost.second;

  // xinfo
  // 整条扩展信息后写入，可覆盖前面更新过的扩展字段。
  for (const auto &xinfo : inc.new_xinfo)
    osd_xinfo[xinfo.first] = xinfo.second;

  // uuid
  // 最后按编号安装新身份，允许复用已清理的槽位。
  for (const auto &uuid : inc.new_uuid)
    (*osd_uuid)[uuid.first] = uuid.second;

  // pg rebuild
  // 临时成员表使用空向量表示删除，非空向量保留发送端的顺序。
  for (const auto &pg : inc.new_pg_temp) {
    if (pg.second.empty())
      pg_temp->erase(pg.first);
    else
      pg_temp->set(pg.first, pg.second);
  }
  // 批量增删后只重编码索引仍指向的记录，再解码以重建缓冲区内的指针。
  if (!inc.new_pg_temp.empty()) {
    // make sure pg_temp is efficiently stored
    pg_temp->rebuild();
  }

  // 临时主用负一撤销，零是合法 OSD 编号。
  for (const auto &pg : inc.new_primary_temp) {
    if (pg.second == -1)
      primary_temp->erase(pg.first);
    else
      (*primary_temp)[pg.first] = pg.second;
  }

  // 三种持久修正均先写新值再删旧项，同键冲突时删除生效。
  for (auto& p : inc.new_pg_upmap) {
    pg_upmap[p.first] = p.second;
  }
  for (auto& pg : inc.old_pg_upmap) {
    pg_upmap.erase(pg);
  }
  // 配对表单独增删，查询时可在整组覆盖的结果上继续替换。
  for (auto& p : inc.new_pg_upmap_items) {
    pg_upmap_items[p.first] = p.second;
  }
  for (auto& pg : inc.old_pg_upmap_items) {
    pg_upmap_items.erase(pg);
  }

  // 持久主覆盖只保存目标编号，不重写成员表。
  for (auto& [pg, prim] : inc.new_pg_upmap_primary) {
    pg_upmap_primaries[pg] = prim;
  }
  for (auto& pg : inc.old_pg_upmap_primary) {
    pg_upmap_primaries.erase(pg);
  }

  // blocklist
  // 单地址新增触发提示，单纯删除不会设置该标志。
  if (!inc.new_blocklist.empty()) {
    blocklist.insert(inc.new_blocklist.begin(),inc.new_blocklist.end());
    new_blocklist_entries = true;
  }
  for (const auto &addr : inc.old_blocklist)
    blocklist.erase(addr);

  // 网段同时保存到期记录和预计算掩码，后者直接供查询使用。
  for (const auto& addr_p : inc.new_range_blocklist) {
    range_blocklist.insert(addr_p);
    calculated_ranges.emplace(addr_p.first, addr_p.first);
    new_blocklist_entries = true;
  }
  // 解封时两份记录必须一并移除。
  for (const auto &addr : inc.old_range_blocklist) {
    calculated_ranges.erase(addr);
    range_blocklist.erase(addr);
  }

  // 节点策略为零表示取消该桶的显式限制。
  for (auto& i : inc.new_crush_node_flags) {
    if (i.second) {
      crush_node_flags[i.first] = i.second;
    } else {
      crush_node_flags.erase(i.first);
    }
  }

  // 设备类限制单独维护，同样用零撤销整项。
  for (auto& i : inc.new_device_class_flags) {
    if (i.second) {
      device_class_flags[i.first] = i.second;
    } else {
      device_class_flags.erase(i.first);
    }
  }

  // cluster snapshot?
  // 集群快照只标记本轮，未携带名称时清除上一轮的标记。
  if (inc.cluster_snapshot.length()) {
    cluster_snapshot = inc.cluster_snapshot;
    cluster_snapshot_epoch = inc.epoch;
  } else {
    cluster_snapshot.clear();
    cluster_snapshot_epoch = 0;
  }

  // 三项容量比例各自以负值表示不更新，零仍会写入。
  if (inc.new_nearfull_ratio >= 0) {
    nearfull_ratio = inc.new_nearfull_ratio;
  }
  if (inc.new_backfillfull_ratio >= 0) {
    backfillfull_ratio = inc.new_backfillfull_ratio;
  }
  if (inc.new_full_ratio >= 0) {
    full_ratio = inc.new_full_ratio;
  }
  // 客户端下限必须明确高于未知值才覆盖当前配置。
  if (inc.new_require_min_compat_client > ceph_release_t::unknown) {
    require_min_compat_client = inc.new_require_min_compat_client;
  }
  // OSD 侧比较包含未知值，不能套用客户端的严格大于判断。
  if (inc.new_require_osd_release >= ceph_release_t::unknown) {
    require_osd_release = inc.new_require_osd_release;
    // 达到 Luminous 后改用独立版本要求，并启用恢复删除语义。
    if (require_osd_release >= ceph_release_t::luminous) {
      flags &= ~(CEPH_OSDMAP_LEGACY_REQUIRE_FLAGS);
      flags |= CEPH_OSDMAP_RECOVERY_DELETES;
    }
  }

  if (inc.new_require_osd_release >= ceph_release_t::unknown) {
    require_osd_release = inc.new_require_osd_release;
    // Nautilus 及以上还要启用 PG 日志硬上限。
    if (require_osd_release >= ceph_release_t::nautilus) {
      flags |= CEPH_OSDMAP_PGLOG_HARDLIMIT;
    }
  }
  // do new crush map last (after up/down stuff)
  // 只有携带新的 CRUSH 数据才替换规则对象。
  if (inc.crush.length()) {
    ceph::buffer::list bl(inc.crush);
    auto blp = bl.cbegin();
    // 在新对象中解码，避免改写仍由其他地图引用的旧规则。
    crush.reset(new CrushWrapper);
    crush->decode(blp);
    // 仅当本次替换规则图且要求的 OSD 版本至少为 Luminous 时才递增 crush_version。
    if (require_osd_release >= ceph_release_t::luminous) {
      // only increment if this is a luminous-encoded osdmap, lest
      // the mon's crush_version diverge from what the osds or others
      // are decoding and applying on their end.  if we won't encode
      // it in the canonical version, don't change it.
      ++crush_version;
    }
    // 规则替换后删除已不存在的设备类对应的限制。
    for (auto it = device_class_flags.begin();
         it != device_class_flags.end();) {
      const char* class_name = crush->get_class_name(it->first);
      if (!class_name) // device class is gone
        it = device_class_flags.erase(it);
      else
        it++;
    }
  }

  // 仅在变更开关打开时整体替换伸展拓扑及降级恢复状态。
  if (inc.change_stretch_mode) {
    stretch_mode_enabled = inc.stretch_mode_enabled;
    stretch_bucket_count = inc.new_stretch_bucket_count;
    degraded_stretch_mode = inc.new_degraded_stretch_mode;
    recovering_stretch_mode = inc.new_recovering_stretch_mode;
    stretch_mode_bucket = inc.new_stretch_mode_bucket;
  }

  // 三态操作分别表达维持、允许和禁止 Crimson。
  switch (inc.mutate_allow_crimson) {
  case Incremental::mutate_allow_crimson_t::NONE:
    break;
  case Incremental::mutate_allow_crimson_t::SET:
    allow_crimson = true;
    break;
  case Incremental::mutate_allow_crimson_t::CLEAR:
    allow_crimson = false;
    break;
  }

  // 刷新成员数和在线能力交集后内存更新即完成，整图校验和持久化由调用方安排。
  calc_num_osds();
  _calc_up_osd_features();
  return 0;
}

// mapping
// 将对象定位信息转换为保留完整哈希值的原始 PG。
int OSDMap::map_to_pg(
  int64_t poolid,
  const string& name,
  const string& key,
  const string& nspace,
  pg_t *pg) const
{
  // calculate ps (placement seed)
  const pg_pool_t *pool = get_pg_pool(poolid);
  // 池不存在就无法确定哈希算法，返回错误且不写结果。
  if (!pool)
    return -ENOENT;
  ps_t ps;
  // 显式定位键优先于对象名，两条路径都把命名空间交给池的哈希函数。
  if (!key.empty())
    ps = pool->hash_key(key, nspace);
  else
    ps = pool->hash_key(name, nspace);
  // 此处尚未按 pg_num 归并，不能直接用该值索引临时表。
  *pg = pg_t(ps, poolid);
  return 0;
}

// 定位器提供非负哈希时复用它，否则按键或对象名计算。
int OSDMap::object_locator_to_pg(
  const object_t& oid, const object_locator_t& loc, pg_t &pg) const
{
  if (loc.hash >= 0) {
    // 即使哈希已知也要确认当前图仍有这个池。
    if (!get_pg_pool(loc.get_pool())) {
      return -ENOENT;
    }
    pg = pg_t(loc.hash, loc.get_pool());
    return 0;
  }
  // 透传池查找错误，让调用方决定是否等待新图。
  return map_to_pg(loc.get_pool(), oid.name, loc.key, loc.nspace, &pg);
}

// 为旧对象布局构造使用指定池和命名空间的定位器。
ceph_object_layout OSDMap::make_object_layout(
  object_t oid, int pg_pool, string nspace) const
{
  object_locator_t loc(pg_pool, nspace);

  ceph_object_layout ol;
  pg_t pgid = object_locator_to_pg(oid, loc);
  // 旧接口只保留旧式 PG 表示，条带单元在这里置零。
  ol.ol_pgid = pgid.get_old_pg().v;
  ol.ol_stripe_unit = 0;
  return ol;
}

// 从规则输出中剔除已不存在的设备，此步仍保留存在但下线的设备。
void OSDMap::_remove_nonexistent_osds(const pg_pool_t& pool,
				      vector<int>& osds) const
{
  // 复制池允许移动成员，按累计空缺数向前压紧。
  if (pool.can_shift_osds()) {
    unsigned removed = 0;
    for (unsigned i = 0; i < osds.size(); i++) {
      if (!exists(osds[i])) {
	removed++;
	continue;
      }
      // 首个缺口之后的有效成员保持原有相对顺序。
      if (removed) {
	osds[i - removed] = osds[i];
      }
    }
    // 最后一次缩短向量，去掉尾部失效位置。
    if (removed)
      osds.resize(osds.size() - removed);
  } else {
    // 纠删码下标就是分片号，只能以空槽标记替换缺失设备。
    for (auto& osd : osds) {
      if (!exists(osd))
	osd = CRUSH_ITEM_NONE;
    }
  }
}

// 按池配置执行 CRUSH，得到尚未应用覆盖的原始成员。
void OSDMap::_pg_to_raw_osds(
  const pg_pool_t& pool, pg_t pg,
  vector<int> *osds,
  ps_t *ppps) const
{
  // map to osds[]
  // 按 pgp_num 归并后，启用 HASHPSPOOL 时与池号一起哈希，旧算法则加上池号。
  ps_t pps = pool.raw_pg_to_pps(pg);  // placement ps
  // 池要求的放置宽度是规则输出上限，实际结果可能更短。
  unsigned size = pool.get_size();

  // what crush rule?
  int ruleno = pool.get_crush_rule();
  // 负规则号跳过执行，此分支本身不会清空传入向量。
  if (ruleno >= 0)
    // 传入逐盘权重并以池号查选择参数，包装层把规则执行负返回转为空结果。
    crush->do_rule(ruleno, pps, *osds, size, osd_weight, pg.pool());

  // 规则树可能仍引用地图中已删除的设备，先按池类型修正空缺。
  _remove_nonexistent_osds(pool, *osds);

  // 需要调整主亲和力的调用方复用同一放置种子。
  if (ppps)
    *ppps = pps;
}

// 按给定向量顺序取首个非空槽，全部为空时返回负一。
int OSDMap::_pick_primary(const vector<int>& osds) const
{
  for (auto osd : osds) {
    if (osd != CRUSH_ITEM_NONE) {
      return osd;
    }
  }
  return -1;
}

// 在原始向量上依次尝试整组指定、成对替换和持久主选择。
void OSDMap::_apply_upmap(const pg_pool_t& pi, pg_t raw_pg, vector<int> *raw) const
{
  // 覆盖表以实际 PG 为键，同一 PG 内不同对象必须查到同一条记录。
  pg_t pg = pi.raw_pg_to_pg(raw_pg);
  auto p = pg_upmap.find(pg);
  if (p != pg_upmap.end()) {
    // make sure targets aren't marked out
    // 整组生效前先检查所有目标，避免只安装一部分成员。
    for (auto osd : p->second) {
      if (osd != CRUSH_ITEM_NONE && osd < max_osd && osd >= 0 &&
          osd_weight[osd] == 0) {
	// reject/ignore the explicit mapping
	// 发现有效编号的目标权重为零就退出整个函数，连后面的逐项替换和主覆盖也跳过。
	return;
      }
    }
    // 整组替换成功后仍继续执行后两类修正。
    *raw = vector<int>(p->second.begin(), p->second.end());
    // continue to check and apply pg_upmap_items if any
  }

  auto q = pg_upmap_items.find(pg);
  if (q != pg_upmap_items.end()) {
    // NOTE: this approach does not allow a bidirectional swap,
    // e.g., [[1,2],[2,1]] applied to [0,1,2] -> [0,2,1].
    // 每一对都在前面各对已经修改过的向量中查找。
    for (auto& [osd_from, osd_to] : q->second) {
      // A capcaity change upmap (repace osd in the pg with osd not in the pg)
      // make sure the replacement value doesn't already appear
      bool exists = false;
      ssize_t pos = -1;
      for (unsigned i = 0; i < raw->size(); ++i) {
	int osd = (*raw)[i];
	// 目标已经存在时放弃本对，避免把同一设备放进两个位置。
	if (osd == osd_to) {
	  exists = true;
	  break;
	}
	// ignore mapping if target is marked out (or invalid osd id)
	// 只记首个源位置，权重检查仅排除范围内的零权重目标，不能据此认定目标存在。
	if (osd == osd_from &&
	    pos < 0 &&
	    !(osd_to != CRUSH_ITEM_NONE && osd_to < max_osd &&
	    osd_to >= 0 && osd_weight[osd_to] == 0)) {
	  pos = i;
	  }
      }
      // 扫描结束确认目标未重复后才原位替换，两组互为反向的配对无法直接交换已有成员。
      if (!exists && pos >= 0) {
	(*raw)[pos] = osd_to;
      }
    }
  }
  // 持久主覆盖在成员修正后的集合中寻找目标。
  auto r = pg_upmap_primaries.find(pg);
  if (r != pg_upmap_primaries.end()) {
    auto new_prim = r->second;	
    // Apply mapping only if new primary is not marked out and valid osd id
    // 指定主须是范围内且权重非零的设备，这里尚未筛除下线成员。
    if (new_prim != CRUSH_ITEM_NONE && new_prim < max_osd && new_prim >= 0 &&
	osd_weight[new_prim] != 0) {
      int new_prim_idx = 0;
      // 从第二位开始查，首位已经是目标时无需交换。
      for (int i = 1 ; i < (int)raw->size(); i++) {  // start from 1 on purpose
        if ((*raw)[i] == new_prim) {
	  new_prim_idx = i;
	  break;
        }
      }
      // 只交换已有成员，不会为指定主引入新副本。
      if (new_prim_idx > 0) {
	// swap primary
        (*raw)[new_prim_idx] = (*raw)[0];
        (*raw)[0] = new_prim;
      }
    }
  }
}

// pg -> (up osd list)
// 将经过持久修正的候选集合按当前在线状态转换为 up。
void OSDMap::_raw_to_up_osds(const pg_pool_t& pool, const vector<int>& raw,
                             vector<int> *up) const
{
  if (pool.can_shift_osds()) {
    // shift left
    // 复制池重新收集有效成员，跳过不存在或已下线的编号。
    up->clear();
    up->reserve(raw.size());
    for (unsigned i=0; i<raw.size(); i++) {
      if (!exists(raw[i]) || is_down(raw[i]))
	continue;
      up->push_back(raw[i]);
    }
  } else {
    // set down/dne devices to NONE
    // 纠删码池保留向量宽度，缺席成员留下原分片位置。
    up->resize(raw.size());
    for (int i = raw.size() - 1; i >= 0; --i) {
      if (!exists(raw[i]) || is_down(raw[i])) {
	(*up)[i] = CRUSH_ITEM_NONE;
      } else {
	(*up)[i] = raw[i];
      }
    }
  }
}

// 根据放置种子与各成员的主亲和力确定首选主。
void OSDMap::_apply_primary_affinity(ps_t seed,
				     const pg_pool_t& pool,
				     vector<int> *osds,
				     int *primary) const
{
  // do we have any non-default primary_affinity values for these osds?
  // 未配置亲和力时保留调用方已经选出的主。
  if (!osd_primary_affinity)
    return;

  bool any = false;
  // 只检查本组的有效成员，其他 PG 的非默认值不影响这里。
  for (const auto osd : *osds) {
    if (osd != CRUSH_ITEM_NONE &&
	(*osd_primary_affinity)[osd] != CEPH_OSD_DEFAULT_PRIMARY_AFFINITY) {
      any = true;
      break;
    }
  }
  // 全部为默认亲和力时无需计算候选哈希。
  if (!any)
    return;

  // pick the primary.  feed both the seed (for the pg) and the osd
  // into the hash/rng so that a proportional fraction of an osd's pgs
  // get rejected as primary.
  int pos = -1;
  // 按原顺序尝试候选，空分片不参加选主。
  for (unsigned i = 0; i < osds->size(); ++i) {
    int o = (*osds)[i];
    if (o == CRUSH_ITEM_NONE)
      continue;
    unsigned a = (*osd_primary_affinity)[o];
    // 用种子和设备号的哈希高十六位与亲和力比较，使相同输入得到相同选择。
    if (a < CEPH_OSD_MAX_PRIMARY_AFFINITY &&
	(crush_hash32_2(CRUSH_HASH_RJENKINS1,
			seed, o) >> 16) >= a) {
      // we chose not to use this primary.  note it anyway as a
      // fallback in case we don't pick anyone else, but keep looking.
      // 首个落选者作为兜底，所有候选都落选时也能返回一个成员。
      if (pos < 0)
	pos = i;
    } else {
      // 首个通过筛选的成员覆盖兜底位置并结束搜索。
      pos = i;
      break;
    }
  }
  // 没有可用位置时不改写主编号。
  if (pos < 0)
    return;

  *primary = (*osds)[pos];

  // 仅允许移动的池把主前置，纠删码池只改主编号。
  if (pool.can_shift_osds() && pos > 0) {
    // move the new primary to the front.
    // 从后向前挪动前缀，保持其余副本的相对顺序。
    for (int i = pos; i > 0; --i) {
      (*osds)[i] = (*osds)[i-1];
    }
    (*osds)[0] = *primary;
  }
}

/* EC pools with allow_ec_optimizations set have some shards that cannot
 * become the primary because they are not updated on every I/O. To avoid
 * requiring clients to be upgraded to use these new pools the logic in
 * OSDMap which selects a primary cannot be changed. Instead choose_acting
 * is modified to set pgtemp when it is necessary to override the choice
 * of primary, and this vector is reordered so that shards that are
 * permitted to be the primary are listed first. The existing OSDMap code
 * will then choose a suitable shard as primary except when the pg is
 * incomplete and the choice of primary doesn't matter. This function is
 * called by OSDMonitor when setting pg_temp to transform the vector.
 *
 * Example: Optimized EC pool 4+2
 * acting_set = {NONE, 6, 7, 8, 9, 10}
 * non_primary_shards = {1, 2, 3} # data shards other than shard 0
 * pg_temp = {NONE, 9, 10, 6, 7, 8} # non-primary shards at end
 * primary will be OSD 9(1)
 */
// 监视器写入临时表前将可担任主的分片排到前段。
const std::vector<int> OSDMap::pgtemp_primaryfirst(const pg_pool_t& pool,
			 const std::vector<int>& pg_temp) const
{
  // Only perform the transform for pools with allow_ec_optimizations set
  // 只有启用纠删码优化的池需要转换旧客户端可见的顺序。
  if (pool.allows_ecoptimizations()) {
    std::vector<int> result;
    std::vector<int> nonprimary;
    int shard = 0;
    for (auto osd : pg_temp) {
      // 按原分片号分组，空槽也占用一个位置。
      if (pool.is_nonprimary_shard(shard_id_t(shard))) {
	nonprimary.emplace_back(osd);
      } else {
	result.emplace_back(osd);
      }
      shard++;
    }
    // 两组内各自保持顺序，便于按相同的分片分类逆变换。
    result.insert(result.end(), nonprimary.begin(), nonprimary.end());
    return result;
  }
  return pg_temp;
}

/* The function above reorders the pg_temp vector. This transformation needs
 * to be reversed by OSDs (but not clients) and is called by PeeringState
 * when initializing the the acting set.
 */
// 将临时表的主候选优先布局还原成实际分片顺序。
const std::vector<int> OSDMap::pgtemp_undo_primaryfirst(const pg_pool_t& pool,
	const pg_t pg, const std::vector<int>& acting) const
{
  // Only perform the transform for pools with allow_ec_optimizations set
  // that also have pg_temp set
  if (pool.allows_ecoptimizations()) {
    // 只有实际 PG 在临时表中才需要还原，普通 up 向量本身已有正确下标。
    if (has_pgtemp(pool.raw_pg_to_pg(pg))) {
      std::vector<int> result;
      int primaryshard = 0;
      // 后段游标从池大小减去非主分片集合大小处起步，两段各自按顺序取值。
      int nonprimaryshard = pool.size - pool.nonprimary_shards.size();
      // 逆变换依赖完整宽度，缺失分片也必须有占位符。
      ceph_assert(acting.size() == pool.size);
      for (auto shard = 0; shard < pool.size; shard++) {
	// 按目标分片能否担任主，从相应分段依次取回设备。
	if (pool.is_nonprimary_shard(shard_id_t(shard))) {
	  result.emplace_back(acting[nonprimaryshard++]);
	} else {
	  result.emplace_back(acting[primaryshard++]);
	}
      }
      return result;
    }
  }
  return acting;
}

// 只转换一个旧布局位置时，按两段游标反查实际分片编号。
shard_id_t OSDMap::pgtemp_undo_primaryfirst(const pg_pool_t& pool,
                                            const pg_t pg, const shard_id_t primary_first_pos) const
{
  // 无分片、零号分片以及没有重排的映射可原样使用。
  if ((primary_first_pos == shard_id_t::NO_SHARD) ||
      (primary_first_pos == shard_id_t(0)) ||
      !pool.allows_ecoptimizations() ||
      !has_pgtemp(pool.raw_pg_to_pg(pg))) {
    return primary_first_pos;
  }
  shard_id_t i(0);
  // 后段起点沿用向量逆变换的计算方式。
  shard_id_t j(pool.size - pool.nonprimary_shards.size());
  for (shard_id_t shard(0); shard < pool.size; ++shard) {
    // 逐个实际分片推进所属分段，命中输入位置即返回原分片号。
    if (pool.is_nonprimary_shard(shard_id_t(shard))) {
      if (j == primary_first_pos) {
        return shard;
      }
      ++j;
    } else {
      if (i == primary_first_pos) {
        return shard;
      }
      ++i;
    }
  }
  // 两段均未命中意味着输入位置超出约定范围。
  ceph_abort("Shard out of range!");
}

// 修正旧客户端按未分区布局解释多区域优化池时得到的分片号。
bool OSDMap::undo_pre_stretch_zones_primaryfirst(spg_t *pgid) const
{
  const pg_pool_t *pool = get_pg_pool(pgid->pool());
  // 池已消失或分片越界时无法安全转换。
  if (!pool || pgid->shard >= pool->size) {
    return false;
  }
  // 单区域及未发生临时重排的请求无需改写即可继续。
  if (pool->get_num_zones() < 2 ||
      pgid->shard == shard_id_t::NO_SHARD ||
      pgid->shard == shard_id_t(0) ||
      !pool->allows_ecoptimizations() ||
      !has_pgtemp(pool->raw_pg_to_pg(pgid->pgid))) {
    return true;
  }
  // the client gave position p, after the primary, the shard p - parity, and
  // a parity position the shard p + size - parity - 1
  const int size = pool->size;
  // 先按旧布局计算校验分片数，扣除可担任主的零号数据分片。
  const int parity = size - pool->nonprimary_shards.size() - 1;
  const int shard = pgid->shard.id;
  // 旧末尾的校验分片紧随零号，其余数据分片往后移。
  const int pos = shard >= size - parity ? shard - size + parity + 1
                                         : shard + parity;
  // 由主候选优先位置反推出当前池的真实分片号。
  pgid->reset_shard(pgtemp_undo_primaryfirst(*pool, pgid->pgid, shard_id_t(pos)));
  return true;
}

// 比较两版地图的分区编码能力，判断是否需要重发池配置。
bool OSDMap::pool_format_changes(const OSDMap& from, const OSDMap& to)
{
  return HAVE_FEATURE(from.get_encoding_features(), OSD_STRETCH_ZONES) !=
    HAVE_FEATURE(to.get_encoding_features(), OSD_STRETCH_ZONES);
}

// 格式切换时把下一版中的所有池重新纳入增量。
void OSDMap::Incremental::resend_pools(const OSDMap& next)
{
  for (const auto& [id, pool] : next.get_pools()) {
    pg_pool_t& p = new_pools[id];
    p = pool;
    // 优化纠删码池的分片解释可能改变，以此版本要求旧请求重发。
    if (p.is_erasure() && p.allows_ecoptimizations()) {
      p.set_last_force_op_resend(epoch);
    }
  }
}

// 修正 Tentacle 之前客户端直接使用临时表位置的分片号。
bool OSDMap::undo_pre_tentacle_primaryfirst(spg_t *pgid) const
{
  const pg_pool_t *pool = get_pg_pool(pgid->pool());
  // 缺池或分片越界时向接收路径报告转换失败。
  if (!pool || pgid->shard >= pool->size) {
    return false;
  }
  // 保留 PG 标识，仅还原分片部分。
  pgid->reset_shard(pgtemp_undo_primaryfirst(*pool, pgid->pgid, pgid->shard));
  return true;
}

// 成员数达到最低要求后，还必须满足伸展池的对等协商约束。
bool OSDMap::acting_set_writeable(const pg_pool_t& pool,
                                  const std::vector<int>& acting,
                                  std::ostream *out) const
{
  return num_acting_below_min_size(pool, acting) == 0 &&
    pool.stretch_set_can_peer(acting, *this, out);
}

// 验证持久修正是否仍遵守池的区域分布。
bool OSDMap::keeps_zone_blocks(const pg_pool_t& pool, int crush_rule,
                               const std::vector<int>& up) const
{
  // 非伸展池和单区域池没有跨区域分块约束。
  if (!pool.is_stretch_pool() || pool.get_num_zones() <= 1) {
    return true;
  }
  std::map<int, int> block_zone, zone_block, zone_osds;
  for (unsigned i = 0; i < up.size(); ++i) {
    // 空槽没有可查的物理区域，跳过该位置。
    if (up[i] == CRUSH_ITEM_NONE) {
      continue;
    }
    // 沿当前规则查找设备所属的区域桶。
    const int zone = crush->get_parent_of_type(
      up[i], pool.peering_crush_bucket_barrier, crush_rule);
    // 复制池只限制同一区域的成员数，不按分片号划块。
    if (!pool.is_erasure()) {
      if (++zone_osds[zone] > pool.get_zone_size()) {
        return false;
      }
      continue;
    }
    // 纠删码池按位置确定逻辑块，要求块与实际区域一一对应。
    const int block = pool.get_shard_zone(shard_id_t(i));
    // 任一方向已绑定不同对象都说明修正破坏了分区。
    if (block_zone.emplace(block, zone).first->second != zone ||
        zone_block.emplace(zone, block).first->second != block) {
      return false;
    }
  }
  return true;
}

// 读取当前 PG 的临时成员与临时主，两项可以分别存在。
void OSDMap::_get_temp_osds(const pg_pool_t& pool, pg_t pg,
                            vector<int> *temp_pg, int *temp_primary) const
{
  vector<int> temp;
  // 先把原始哈希归并为实际 PG，再查两张临时表。
  pg = pool.raw_pg_to_pg(pg);
  const auto p = pg_temp->find(pg);
  // 未命中时也清空成员输出，向上层表示可以回退到 up。
  temp_pg->clear();
  if (p != pg_temp->end()) {
    for (unsigned i=0; i<p->second.size(); i++) {
      // 临时成员同样要过滤已删除和已下线的设备。
      if (!exists(p->second[i]) || is_down(p->second[i])) {
	// 复制池可直接跳过，纠删码池必须留下分片空槽。
	if (pool.can_shift_osds()) {
	  continue;
	} else {
	  temp.push_back(CRUSH_ITEM_NONE);
	}
      } else {
	temp.push_back(p->second[i]);
      }
    }
    // 对外返回实际分片顺序，局部向量仍保留客户端选主顺序。
    *temp_pg = pgtemp_undo_primaryfirst(pool, pg, temp);
  }
  const auto &pp = primary_temp->find(pg);
  // 无主以 -1 表示，命中临时主表时直接取值，不复查在线状态或成员资格。
  *temp_primary = -1;
  if (pp != primary_temp->end()) {
    *temp_primary = pp->second;
  // 未指定临时主时按还原前的顺序选主，优化纠删码池的主未必在实际分片首位。
  } else if (!temp.empty()) { // apply pg_temp's primary
    for (unsigned i = 0; i < temp.size(); ++i) {
      if (temp[i] != CRUSH_ITEM_NONE) {
	*temp_primary = temp[i];
	break;
      }
    }
  }
}

// 仅取规则原始结果及首个非空成员，供需要绕过覆盖的调用方使用。
void OSDMap::pg_to_raw_osds(pg_t pg, vector<int> *raw, int *primary) const
{
  const pg_pool_t *pool = get_pg_pool(pg.pool());
  // 缺池时清空结果并以负一表示无主。
  if (!pool) {
    *primary = -1;
    raw->clear();
    return;
  }
  _pg_to_raw_osds(*pool, pg, raw, NULL);
  *primary = _pick_primary(*raw);
}

// 同时返回应用持久修正前后的向量，供检查覆盖是否仍有效。
void OSDMap::pg_to_raw_upmap(pg_t pg, vector<int>*raw,
                             vector<int> *raw_upmap) const
{
  auto pool = get_pg_pool(pg.pool());
  // 缺池只清空修正后输出，原始输出在此分支未被改写。
  if (!pool) {
    raw_upmap->clear();
    return;
  }
  _pg_to_raw_osds(*pool, pg, raw, NULL);
  // 保留原始副本，避免原地修正破坏比较基准。
  *raw_upmap = *raw;
  _apply_upmap(*pool, pg, raw_upmap);
}

// 计算不考虑临时表的 up 和参考主，供清理临时覆盖时比较。
void OSDMap::pg_to_raw_up(pg_t pg, vector<int> *up, int *primary) const
{
  const pg_pool_t *pool = get_pg_pool(pg.pool());
  if (!pool) {
    *primary = -1;
    up->clear();
    return;
  }
  vector<int> raw;
  ps_t pps;
  // 取得原始成员与放置种子后，先修正成员再筛选在线设备。
  _pg_to_raw_osds(*pool, pg, &raw, &pps);
  _apply_upmap(*pool, pg, &raw);
  _raw_to_up_osds(*pool, raw, up);
  // 此辅助路径从 raw 取初选主，可能已不在过滤后的 up 中。
  *primary = _pick_primary(raw);
  // 只有亲和力逻辑实际选出候选时才改写初选主。
  _apply_primary_affinity(pps, *pool, up, primary);
}

// 将 PG 转成主分片标识，复制池无需计算具体主设备。
bool OSDMap::get_primary_shard(const pg_t& pgid, spg_t *out) const {
  auto i = get_pools().find(pgid.pool());
  // 当前图缺池时无法确定是否需要分片号。
  if (i == get_pools().end()) {
    return false;
  }
  // 复制池使用无分片标识，成功不表示已找到在线主。
  if (!i->second.is_erasure()) {
    *out = spg_t(pgid);
    return true;
  }
  int primary;
  std::vector<int> acting;
  // 纠删码池以实际服务集合及其主为准。
  pg_to_acting_osds(pgid, &acting, &primary);
  for (uint8_t i = 0; i < acting.size(); ++i) {
    // 此处取首个同号位置，Objecter 对带临时表的优化纠删码池则优先匹配能任主的分片。
    if (acting[i] == primary) {
      *out = spg_t(pgid, shard_id_t(i));
      return true;
    }
  }
  // 找不到对应位置时不生成主分片标识。
  return false;
}

// 同时返回主设备和主分片标识，复制池也需查询 acting。
bool OSDMap::get_primary_shard(const pg_t& pgid, int *primary, spg_t *out) const {
  auto poolit = get_pools().find(pgid.pool());
  if (poolit == get_pools().end()) {
    return false;
  }
  std::vector<int> acting;
  // 先输出主设备，即使后续分片匹配失败也已写入该值。
  pg_to_acting_osds(pgid, &acting, primary);
  if (poolit->second.is_erasure()) {
    // 纠删码按实际成员顺序查找首个同号位置，不能假设主占第零位。
    for (uint8_t i = 0; i < acting.size(); ++i) {
      if (acting[i] == *primary) {
        *out = spg_t(pgid, shard_id_t(i));
	return true;
      }
    }
  } else {
    // 复制池的主设备单独返回，标识中不附分片号。
    *out = spg_t(pgid);
    return true;
  }
  return false;
}

// 从名称反查池编号，当前版本没有该名字时返回不存在错误。
int64_t OSDMap::lookup_pg_pool_name(std::string_view name) const {
  auto p = name_pool.find(name);
  if (p == name_pool.end())
    return -ENOENT;
  return p->second;
}

// 在同一地图版本内按需返回目标集合 up、服务集合 acting 及各自的主。
void OSDMap::_pg_to_up_acting_osds(
  const pg_t& pg, vector<int> *up, int *up_primary,
  vector<int> *acting, int *acting_primary,
  bool raw_pg_to_pg) const
{
  // Objecter 仅在实际 PG 和 epoch 都匹配时复用缓存，单改临时表也会换版重算。
  const pg_pool_t *pool = get_pg_pool(pg.pool());
  // 要求输入为实际 PG 时额外拒绝越界编号，原始哈希则允许后续归并。
  if (!pool ||
      (!raw_pg_to_pg && pg.ps() >= pool->get_pg_num())) {
    // 缺池或编号无效时只重置调用方请求的输出，集合置空且主置为负一。
    if (up)
      up->clear();
    if (up_primary)
      *up_primary = -1;
    if (acting)
      acting->clear();
    if (acting_primary)
      *acting_primary = -1;
    return;
  }
  vector<int> raw;
  vector<int> _up;
  vector<int> _acting;
  int _up_primary;
  int _acting_primary;
  ps_t pps;
  // 先过滤临时成员，全部下线时复制池得到空向量，纠删码池仍保留原有槽位。
  _get_temp_osds(*pool, pg, &_acting, &_acting_primary);
  // 只求 acting 且临时向量非空时可跳过 CRUSH，全为空槽的定长向量也算非空。
  if (_acting.empty() || up || up_primary) {
    // 由池规则和设备权重得到原始候选，同时保存选主所需种子。
    _pg_to_raw_osds(*pool, pg, &raw, &pps);
    // 先应用持久覆盖，此时仍可能包含已下线的设备。
    _apply_upmap(*pool, pg, &raw);
    // 按当前在线状态压紧复制组或为纠删码分片保留空槽。
    _raw_to_up_osds(*pool, raw, &_up);
    // 这条完整映射路径从已过滤的 up 选择初始主。
    _up_primary = _pick_primary(_up);
    // 主亲和力仍可改变经过持久主覆盖后的选择。
    _apply_primary_affinity(pps, *pool, &_up, &_up_primary);
    // 临时成员为空时才继承 up，不能用有效成员个数代替向量是否为空。
    if (_acting.empty()) {
      _acting = _up;
      // 即使成员继承 up，单独设置的临时主仍然有效。
      if (_acting_primary == -1) {
        _acting_primary = _up_primary;
      }
    }
  
    // 分别按需交付 up 及其主，避免调用方必须接收整套结果。
    if (up)
      up->swap(_up);
    if (up_primary)
      *up_primary = _up_primary;
  }

  // 只交付当前图的路由结果，可写性还要由调用方结合成员数和对等协商状态判断。
  if (acting)
    acting->swap(_acting);
  if (acting_primary)
    // 默认写路由使用 acting 主，主编号可能与 up 主不同。
    *acting_primary = _acting_primary;
}

// 检查指定设备和分片是否出现在目标集合或服务集合中。
bool OSDMap::is_up_acting_osd_shard(spg_t pg, int osd) const {
  std::vector<int> up, acting;
  // 输入已是实际 PG，禁止把越界编号重新折回其他 PG。
  _pg_to_up_acting_osds(pg.pgid, &up, NULL, &acting, NULL, false);
  // 迁移期间属于任一集合即可，纠删码还要匹配位置。
  if (calc_pg_role(pg_shard_t(osd, pg.shard), acting) >= 0 ||
      calc_pg_role(pg_shard_t(osd, pg.shard), up) >= 0) {
	return true;
      }
  return false;
}

// 旧兼容路径只按设备编号查找首个位置，无法区分同盘不同分片。
int OSDMap::calc_pg_role_broken(int osd, const vector<int>& acting, int nrep)
{
  // This implementation is broken for EC PGs since the osd may appear
  // multiple times in the acting set.  See
  // https://tracker.ceph.com/issues/43213
  // 传零表示搜索整个向量，否则只检查指定前缀。
  if (!nrep)
    nrep = acting.size();
  for (int i=0; i<nrep; i++) 
    if (acting[i] == osd)
      return i;
  return -1;
}

// 根据设备和可选分片号返回成员位置，未匹配返回负一。
int OSDMap::calc_pg_role(pg_shard_t who, const vector<int>& acting)
{
  int nrep = acting.size();
  // 无分片约束时按设备编号顺序搜索。
  if (who.shard == shard_id_t::NO_SHARD) {
    for (int i=0; i<nrep; i++) {
      if (acting[i] == who.osd) {
	return i;
      }
    }
  } else {
    // 有分片号时只允许指定下标上的设备匹配。
    if (who.shard < nrep && acting[static_cast<int>(who.shard)] == who.osd) {
      return static_cast<int>(who.shard);
    }
  }
  return -1;
}

// 在当前实际服务集合中查询指定分片的角色。
int OSDMap::get_pg_acting_role(spg_t pg, int osd) const {
  std::vector<int> group;
  pg_to_acting_osds(pg.pgid, group);
  return calc_pg_role(pg_shard_t(osd, pg.shard), group);
}

// 沿用旧位置算法判断主是否变化，其他副本变化本身不算换主。
bool OSDMap::primary_changed_broken(
  int oldprimary,
  const vector<int> &oldacting,
  int newprimary,
  const vector<int> &newacting)
{
  // 两边都为空时无主可换，只有一边为空则发生切换。
  if (oldacting.empty() && newacting.empty())
    return false;    // both still empty
  if (oldacting.empty() ^ newacting.empty())
    return true;     // was empty, now not, or vice versa
  if (oldprimary != newprimary)
    return true;     // primary changed
  // 即使编号相同，主在成员中的位置变化也会触发旧判定。
  if (calc_pg_role_broken(oldprimary, oldacting) !=
      calc_pg_role_broken(newprimary, newacting))
    return true;
  return false;      // same primary (tho replicas may have changed)
}

// 从影响规范编码的能力集合出发，按当前地图要求去除不可用布局。
uint64_t OSDMap::get_encoding_features() const
{
  uint64_t f = SIGNIFICANT_FEATURES;
  // The flag is set at the release whose monitors all have the bit, and
  // only then: a client's map is encoded with no more than this, and the
  // monitors must be able to encode it among themselves.
  // 未启用分区能力时仍按旧池格式编码。
  if (!stretch_zones()) {
    f &= ~CEPH_FEATURE_OSD_STRETCH_ZONES;
  }
  // 各发行版门槛独立裁剪，不能只移除最高版本的一位。
  if (require_osd_release < ceph_release_t::vampire) {
    f &= ~CEPH_FEATURE_SERVER_VAMPIRE;
  }
  if (require_osd_release < ceph_release_t::umbrella) {
    f &= ~CEPH_FEATURE_SERVER_UMBRELLA;
  }
  if (require_osd_release < ceph_release_t::tentacle) {
    f &= ~CEPH_FEATURE_SERVER_TENTACLE;
  }
  // 低于 Reef 时客户端段不会写入持久主覆盖。
  if (require_osd_release < ceph_release_t::reef) {
    f &= ~CEPH_FEATURE_SERVER_REEF;
  }
  // 低于 Octopus 时扩展状态不能带第四版字段。
  if (require_osd_release < ceph_release_t::octopus) {
    f &= ~CEPH_FEATURE_SERVER_OCTOPUS;
  }
  // Nautilus 门槛还影响地址向量能否完整编码。
  if (require_osd_release < ceph_release_t::nautilus) {
    f &= ~CEPH_FEATURE_SERVER_NAUTILUS;
  }
  if (require_osd_release < ceph_release_t::mimic) {
    f &= ~CEPH_FEATURE_SERVER_MIMIC;
  }
  // Luminous 之前同时去除规则选择参数能力。
  if (require_osd_release < ceph_release_t::luminous) {
    f &= ~(CEPH_FEATURE_SERVER_LUMINOUS |
	   CEPH_FEATURE_CRUSH_CHOOSE_ARGS);
  }
  // Kraken 之前还要使用旧地址消息布局。
  if (require_osd_release < ceph_release_t::kraken) {
    f &= ~(CEPH_FEATURE_SERVER_KRAKEN |
	   CEPH_FEATURE_MSG_ADDR2);
  }
  // Jewel 之前连同新版操作编码和第五代规则参数一起裁剪。
  if (require_osd_release < ceph_release_t::jewel) {
    f &= ~(CEPH_FEATURE_SERVER_JEWEL |
	   CEPH_FEATURE_NEW_OSDOP_ENCODING |
	   CEPH_FEATURE_CRUSH_TUNABLES5);
  }
  return f;
}

// 为试算下一版地图复制可独立变更的容器，仍允许共享未替换的内容。
void OSDMap::deepish_copy_from(const OSDMap& o) {
  // 先沿用普通赋值，CRUSH 由应用新规则时另建对象替换。
  *this = o;
  // 临时主、临时成员索引和 UUID 表分开复制，临时成员记录在重建前仍可共享底层缓冲区。
  primary_temp.reset(new mempool::osdmap::map<pg_t,int32_t>(*o.primary_temp));
  pg_temp.reset(new PGTempMap(*o.pg_temp));
  osd_uuid.reset(new mempool::osdmap::vector<uuid_d>(*o.osd_uuid));

  // 没有专用亲和力表时继续用默认值，避免额外分配。
  if (o.osd_primary_affinity)
    osd_primary_affinity.reset(new mempool::osdmap::vector<__u32>(*o.osd_primary_affinity));

  // NOTE: this still references shared entity_addrvec_t's.
  // 复制各通道的指针数组，具体地址向量可继续共享直到被替换。
  osd_addrs.reset(new addrs_s(*o.osd_addrs));

  // NOTE: we do not copy crush.  note that apply_incremental will
  // allocate a new CrushWrapper, though.
}

// serialize, unserialize
// 按第五版客户端格式输出完整路由视图。
void OSDMap::encode_client_old(ceph::buffer::list& bl) const
{
  using ceph::encode;
  __u16 v = 5;
  encode(v, bl);

  // base
  // 集群标识和版本之后同时带上建图与修改时间。
  encode(fsid, bl);
  encode(epoch, bl);
  encode(created, bl);
  encode(modified, bl);

  // for encode(pools, bl);
  __u32 n = pools.size();
  encode(n, bl);

  // 池属性使用无额外特性的编码，键按旧协议收窄。
  for (const auto &pool : pools) {
    n = pool.first;
    encode(n, bl);
    encode(pool.second, bl, 0);
  }
  // for encode(pool_name, bl);
  n = pool_name.size();
  encode(n, bl);
  // 名称表与池属性表使用相同的窄编号。
  for (const auto &pname : pool_name) {
    n = pname.first;
    encode(n, bl);
    encode(pname.second, bl);
  }
  // for encode(pool_max, bl);
  // 池编号上界也按旧宽度传输。
  n = pool_max;
  encode(n, bl);

  encode(flags, bl);

  encode(max_osd, bl);
  {
    uint32_t n = osd_state.size();
    encode(n, bl);
    // 旧客户端只认识每个槽位状态的低八位。
    for (auto s : osd_state) {
      encode((uint8_t)s, bl);
    }
  }
  // 设备权重与客户端端点沿用相同的编号顺序。
  encode(osd_weight, bl);
  encode(osd_addrs->client_addrs, bl, 0);

  // for encode(pg_temp, bl);
  n = pg_temp->size();
  encode(n, bl);
  // 逐条降级临时表的 PG 键，向量顺序必须保留。
  for (const auto& pg : *pg_temp) {
    old_pg_t opg = pg.first.get_old_pg();
    encode(opg, bl);
    encode(pg.second, bl);
  }

  // crush
  ceph::buffer::list cbl;
  // 规则图单独按旧表示编码，再作为带长度的字节串写入。
  crush->encode(cbl, 0 /* legacy (no) features */);
  encode(cbl, bl);
}

// 输出支持宽 PG 编号但尚无分段封装的传统整图。
void OSDMap::encode_classic(ceph::buffer::list& bl, uint64_t features) const
{
  using ceph::encode;
  // 不具备宽编号能力时退回旧客户端专用格式。
  if ((features & CEPH_FEATURE_PGID64) == 0) {
    encode_client_old(bl);
    return;
  }

  __u16 v = 6;
  encode(v, bl);

  // base
  encode(fsid, bl);
  encode(epoch, bl);
  encode(created, bl);
  encode(modified, bl);

  // 第六版直接传输池容器、名称和编号上界。
  encode(pools, bl, features);
  encode(pool_name, bl);
  encode(pool_max, bl);

  encode(flags, bl);

  encode(max_osd, bl);
  {
    uint32_t n = osd_state.size();
    encode(n, bl);
    // 传统整图即使支持宽 PG 编号仍只写单字节状态。
    for (auto s : osd_state) {
      encode((uint8_t)s, bl);
    }
  }
  encode(osd_weight, bl);
  encode(osd_addrs->client_addrs, bl, features);

  // 临时表已能直接使用宽 PG 键。
  encode(*pg_temp, bl);

  // crush
  ceph::buffer::list cbl;
  // 内嵌规则图仍采用传统布局。
  crush->encode(cbl, 0 /* legacy (no) features */);
  encode(cbl, bl);

  // extended
  // 扩展版本独立控制心跳、历史、封禁及身份等 OSD 侧信息。
  __u16 ev = 10;
  encode(ev, bl);
  encode(osd_addrs->hb_back_addrs, bl, features);
  encode(osd_info, bl);
  encode(blocklist, bl, features);
  encode(osd_addrs->cluster_addrs, bl, features);
  // 快照名与所属版本成对传输，随后补齐 UUID 和扩展状态。
  encode(cluster_snapshot_epoch, bl);
  encode(cluster_snapshot, bl);
  encode(*osd_uuid, bl);
  encode(osd_xinfo, bl, features);
  encode(osd_addrs->hb_front_addrs, bl, features);
}

/* for a description of osdmap versions, and when they were introduced, please
 * refer to
 *    doc/dev/osd_internals/osdmap_versions.txt
 */
// 按指定能力编码一份完整地图，并记录这份字节表示的校验值。
void OSDMap::encode(ceph::buffer::list& bl, uint64_t features) const
{
  using ceph::encode;
  // 缺少分段能力时走传统编码，不执行后面的校验回填。
  if ((features & CEPH_FEATURE_OSDMAP_ENC) == 0) {
    encode_classic(bl, features);
    return;
  }

  // only a select set of callers should *ever* be encoding new
  // OSDMaps.  others should be passing around the canonical encoded
  // buffers from on high.  select out those callers by passing in an
  // "impossible" feature bit.
  // 校验调用方已显式指定编码能力，去掉仅供本地检查的保留位。
  ceph_assert(features & CEPH_FEATURE_RESERVED);
  features &= ~CEPH_FEATURE_RESERVED;

  // 记录当前缓冲区末尾，避免校验此前已追加的其他消息。
  size_t start_offset = bl.length();
  size_t tail_offset;
  size_t crc_offset;
  std::optional<ceph::buffer::list::contiguous_filler> crc_filler;

  // meta-encoding: how we include client-used and osd-specific data
  ENCODE_START(8, 7, bl);

  {
    // NOTE: any new encoding dependencies must be reflected by
    // SIGNIFICANT_FEATURES
    // 整图客户端段单独选版，同名字段在增量中可能使用不同版号。
    uint8_t v = 10;
    if (!HAVE_FEATURE(features, SERVER_LUMINOUS)) {
      v = 3;
    } else if (!HAVE_FEATURE(features, SERVER_MIMIC)) {
      v = 6;
    } else if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      v = 7;
    } else if (!HAVE_FEATURE(features, SERVER_REEF)) {
      v = 9;
    }
    ENCODE_START(v, 1, bl); // client-usable data
    // base
    // 身份、版本和时间共同描述这份完整视图。
    encode(fsid, bl);
    encode(epoch, bl);
    encode(created, bl);
    encode(modified, bl);

    // 输出池配置和正向名称表，反向索引由接收方重建。
    encode(pools, bl, features);
    encode(pool_name, bl);
    encode(pool_max, bl);

    // 为旧段临时合成版本标志，不改变内存中的真实标志。
    if (v < 4) {
      decltype(flags) f = flags;
      // 旧表示只区分到 Luminous，达到该门槛同时标明恢复删除能力。
      if (require_osd_release >= ceph_release_t::luminous)
	f |= CEPH_OSDMAP_REQUIRE_LUMINOUS | CEPH_OSDMAP_RECOVERY_DELETES;
      else if (require_osd_release == ceph_release_t::kraken)
	f |= CEPH_OSDMAP_REQUIRE_KRAKEN;
      else if (require_osd_release == ceph_release_t::jewel)
	f |= CEPH_OSDMAP_REQUIRE_JEWEL;
      encode(f, bl);
    } else {
      encode(flags, bl);
    }

    encode(max_osd, bl);
    // 第五版前按设备截取低八位，这里传的是完整状态而非翻转掩码。
    if (v >= 5) {
      encode(osd_state, bl);
    } else {
      uint32_t n = osd_state.size();
      encode(n, bl);
      for (auto s : osd_state) {
	encode((uint8_t)s, bl);
      }
    }
    encode(osd_weight, bl);
    // 整图客户端段从第八版起保留每个槽位的全部地址。
    if (v >= 8) {
      encode(osd_addrs->client_addrs, bl, features);
    } else {
      encode_addrvec_pvec_as_addr(osd_addrs->client_addrs, bl, features);
    }

    // 先写临时成员及主，再写影响默认选主的设备亲和力。
    encode(*pg_temp, bl);
    encode(*primary_temp, bl);
    if (osd_primary_affinity) {
      encode(*osd_primary_affinity, bl);
    } else {
      // 空向量表示整张图都使用默认亲和力。
      vector<__u32> v;
      encode(v, bl);
    }

    // crush
    ceph::buffer::list cbl;
    // 以内嵌字节串隔离规则图的编码边界，使用本次协商的特性。
    crush->encode(cbl, features);
    encode(cbl, bl);
    encode(erasure_code_profiles, bl);

    // 第四版起可携带整组和逐项成员修正。
    if (v >= 4) {
      encode(pg_upmap, bl);
      encode(pg_upmap_items, bl);
    } else {
      // 旧段无法表达这些覆盖，必须确认不存在才能继续。
      ceph_assert(pg_upmap.empty());
      ceph_assert(pg_upmap_items.empty());
    }
    // 第六版单独记录 CRUSH 版本，不从地图 epoch 反推。
    if (v >= 6) {
      encode(crush_version, bl);
    }
    // 本轮快照事件与扩展段的累积待清理队列分开传输。
    if (v >= 7) {
      encode(new_removed_snaps, bl);
      encode(new_purged_snaps, bl);
    }
    // 两个时间戳分别描述在线与参与放置集合的变化。
    if (v >= 9) {
      encode(last_up_change, bl);
      encode(last_in_change, bl);
    }
    // 持久主覆盖要求整图客户端段至少为第十版。
    if (v >= 10) {
      encode(pg_upmap_primaries, bl);
    } else {
      // 降级时禁止静默丢弃会改变主选择的记录。
      ceph_assert(pg_upmap_primaries.empty());
    }
    ENCODE_FINISH(bl); // client-usable data
  }

  {
    // NOTE: any new encoding dependencies must be reflected by
    // SIGNIFICANT_FEATURES
    // OSD 扩展段有自己的基础版本和必需字段。
    uint8_t target_v = 9; // when bumping this, be aware of allow_crimson
    if (!HAVE_FEATURE(features, SERVER_LUMINOUS)) {
      target_v = 1;
    } else if (!HAVE_FEATURE(features, SERVER_MIMIC)) {
      target_v = 5;
    } else if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      target_v = 6;
    }
    // 开启伸展模式时至少要能表达降级与恢复状态。
    if (stretch_mode_enabled) {
      target_v = std::max((uint8_t)10, target_v);
    }
    // 存在网段封禁时不能退回只支持单地址的布局。
    if (!range_blocklist.empty()) {
      target_v = std::max((uint8_t)11, target_v);
    }
    // 已允许 Crimson 时必须保留该许可位。
    if (allow_crimson) {
      target_v = std::max((uint8_t)12, target_v);
    }
    ENCODE_START(target_v, 1, bl); // extended, osd-only data
    // 第七版前只传每个槽位的传统后端心跳地址。
    if (target_v < 7) {
      encode_addrvec_pvec_as_addr(osd_addrs->hb_back_addrs, bl, features);
    } else {
      encode(osd_addrs->hb_back_addrs, bl, features);
    }
    // 历史表按设备编号记录上下线和干净区间。
    encode(osd_info, bl);
    {
      // put this in a sorted, ordered map<> so that we encode in a
      // deterministic order.
      // 先按地址稳定排序，避免容器遍历顺序改变整图校验值。
      map<entity_addr_t,utime_t> blocklist_map;
      for (const auto &addr : blocklist)
	blocklist_map.insert(make_pair(addr.first, addr.second));
      encode(blocklist_map, bl, features);
    }
    // 集群端点也需按扩展版本降级为单地址。
    if (target_v < 7) {
      encode_addrvec_pvec_as_addr(osd_addrs->cluster_addrs, bl, features);
    } else {
      encode(osd_addrs->cluster_addrs, bl, features);
    }
    // 快照标记之后为设备身份及扩展运行信息。
    encode(cluster_snapshot_epoch, bl);
    encode(cluster_snapshot, bl);
    encode(*osd_uuid, bl);
    encode(osd_xinfo, bl, features);
    // 前端心跳地址与后端采用相同的版本分界。
    if (target_v < 7) {
      encode_addrvec_pvec_as_addr(osd_addrs->hb_front_addrs, bl, features);
    } else {
      encode(osd_addrs->hb_front_addrs, bl, features);
    }
    // 依次保存接近满、已满和禁止回填的容量比例。
    if (target_v >= 2) {
      encode(nearfull_ratio, bl);
      encode(full_ratio, bl);
      encode(backfillfull_ratio, bl);
    }
    // 4 was string-based new_require_min_compat_client
    // 新布局直接表达客户端下限和必需的 OSD 版本。
    if (target_v >= 5) {
      encode(require_min_compat_client, bl);
      encode(require_osd_release, bl);
    }
    // 待清理队列跨版本累积，不能只依赖本轮快照事件恢复。
    if (target_v >= 6) {
      encode(removed_snaps_queue, bl);
    }
    // 桶级和设备类级别的策略分别由第八、九版引入。
    if (target_v >= 8) {
      encode(crush_node_flags, bl);
    }
    if (target_v >= 9) {
      encode(device_class_flags, bl);
    }
    // 伸展模式需连同桶数、降级及恢复进度一起恢复。
    if (target_v >= 10) {
      encode(stretch_mode_enabled, bl);
      encode(stretch_bucket_count, bl);
      encode(degraded_stretch_mode, bl);
      encode(recovering_stretch_mode, bl);
      encode(stretch_mode_bucket, bl);
    }
    // 单独输出网段条目，预计算的掩码不占用传输空间。
    if (target_v >= 11) {
      ::encode(range_blocklist, bl, features);
    }
    // 整图保存当前许可值，区别于增量里的三态操作。
    if (target_v >= 12) {
      ::encode(allow_crimson, bl);
    }
    ENCODE_FINISH(bl); // osd-only data
  }

  // 预留整图校验字段并记住跳过它之后的位置。
  crc_offset = bl.length();
  crc_filler = bl.append_hole(sizeof(uint32_t));
  tail_offset = bl.length();

  // 先回填外层长度，确保校验覆盖最终的记录头。
  ENCODE_FINISH(bl); // meta-encoding wrapper

  // fill in crc
  ceph::buffer::list front;
  // 只取本条记录开头到校验字段之前的字节。
  front.substr_of(bl, start_offset, crc_offset - start_offset);
  crc = front.crc32c(-1);
  // 若校验字段后还有内容，则接着累计尾段。
  if (tail_offset < bl.length()) {
    ceph::buffer::list tail;
    tail.substr_of(bl, tail_offset, bl.length() - tail_offset);
    crc = tail.crc32c(crc);
  }
  ceph_le32 crc_le;
  crc_le = crc;
  // 回填四字节小端校验值，经典 OSD 重编码后若与增量携带的 full_crc 不符就请求整图。
  crc_filler->copy_in(4, (char*)&crc_le);
  crc_defined = true;
}

/* for a description of osdmap versions, and when they were introduced, please
 * refer to
 *    doc/dev/osd_internals/osdmap_versions.txt
 */
// 从缓冲区起点进入支持多种版本的整图解码路径。
void OSDMap::decode(ceph::buffer::list& bl)
{
  auto p = bl.cbegin();
  decode(p);
}

// 按传统主版本和扩展版本恢复旧地图。
void OSDMap::decode_classic(ceph::buffer::list::const_iterator& p)
{
  using ceph::decode;
  __u32 n, t;
  __u16 v;
  decode(v, p);

  // base
  decode(fsid, p);
  decode(epoch, p);
  decode(created, p);
  decode(modified, p);

  // 第六版以前的池表使用窄键，编号上界位置也随版本变化。
  if (v < 6) {
    // 第四版前先读有符号池上界，再取池表。
    if (v < 4) {
      int32_t max_pools = 0;
      decode(max_pools, p);
      pool_max = max_pools;
    }
    pools.clear();
    decode(n, p);
    // 逐项将窄池号转换为当前容器的键。
    while (n--) {
      decode(t, p);
      decode(pools[t], p);
    }
    // 第四版紧跟池表存上界，第五版中间还插有名称表。
    if (v == 4) {
      decode(n, p);
      pool_max = n;
    } else if (v == 5) {
      pool_name.clear();
      decode(n, p);
      while (n--) {
	decode(t, p);
	decode(pool_name[t], p);
      }
      decode(n, p);
      pool_max = n;
    }
  } else {
    // 宽编号格式可直接解码三项池元数据。
    decode(pools, p);
    decode(pool_name, p);
    decode(pool_max, p);
  }
  // kludge around some old bug that zeroed out pool_max (#2307)
  // 修正旧图过小的上界，至少覆盖当前最大池号。
  if (pools.size() && pool_max < pools.rbegin()->first) {
    pool_max = pools.rbegin()->first;
  }

  decode(flags, p);

  decode(max_osd, p);
  {
    // 从旧状态数组逐项扩宽，保持设备编号与下标一致。
    vector<uint8_t> os;
    decode(os, p);
    osd_state.resize(os.size());
    for (unsigned i = 0; i < os.size(); ++i) {
      osd_state[i] = os[i];
    }
  }
  decode(osd_weight, p);
  decode(osd_addrs->client_addrs, p);
  // 第五版及以前须逐条转换临时表的旧 PG 键。
  if (v <= 5) {
    pg_temp->clear();
    decode(n, p);
    while (n--) {
      old_pg_t opg;
      ceph::decode_raw(opg, p);
      mempool::osdmap::vector<int32_t> v;
      decode(v, p);
      // 转换后的键指向原成员序列，主候选顺序不变。
      pg_temp->set(pg_t(opg), v);
    }
  } else {
    decode(*pg_temp, p);
  }

  // crush
  ceph::buffer::list cbl;
  // 取出内嵌规则数据，用独立游标交给 CRUSH 解码。
  decode(cbl, p);
  auto cblp = cbl.cbegin();
  crush->decode(cblp);

  // extended
  __u16 ev = 0;
  // 第五版起才有单独的扩展版本字段。
  if (v >= 5)
    decode(ev, p);
  decode(osd_addrs->hb_back_addrs, p);
  decode(osd_info, p);
  // 更早的池名称表位于 OSD 历史之后。
  if (v < 5)
    decode(pool_name, p);

  decode(blocklist, p);
  // 没有集群地址的旧图仍需按客户端地址数预留槽位。
  if (ev >= 6)
    decode(osd_addrs->cluster_addrs, p);
  else
    osd_addrs->cluster_addrs.resize(osd_addrs->client_addrs.size());

  // 第七版起有可关联到具体 epoch 的集群快照名。
  if (ev >= 7) {
    decode(cluster_snapshot_epoch, p);
    decode(cluster_snapshot, p);
  }

  // 旧格式缺失 UUID 和扩展状态时按编号上界补齐表长度。
  if (ev >= 8) {
    decode(*osd_uuid, p);
  } else {
    osd_uuid->resize(max_osd);
  }
  if (ev >= 9)
    decode(osd_xinfo, p);
  else
    osd_xinfo.resize(max_osd);

  // 缺失前端心跳表时按后端表大小补槽。
  if (ev >= 10)
    decode(osd_addrs->hb_front_addrs, p);
  else
    osd_addrs->hb_front_addrs.resize(osd_addrs->hb_back_addrs.size());

  // 传统整图没有自定义亲和力，撤销已有专用表。
  osd_primary_affinity.reset();

  // 统一重建不随旧格式传输的派生索引和统计。
  post_decode();
}

// 从当前游标恢复整图，验证原始记录后重建派生数据。
void OSDMap::decode(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  /**
   * Older encodings of the OSDMap had a single struct_v which
   * covered the whole encoding, and was prior to our modern
   * stuff which includes a compatv and a size. So if we see
   * a struct_v < 7, we must rewind to the beginning and use our
   * classic decoder.
   */
  // 保存记录起点，旧格式回退和校验前缀都依赖这个偏移。
  size_t start_offset = bl.get_off();
  size_t tail_offset = 0;
  ceph::buffer::list crc_front, crc_tail;

  DECODE_START_LEGACY_COMPAT_LEN(8, 7, 7, bl); // wrapper
  // 第七版之前的头部没有现代分段信息，回退后由传统解码器收尾。
  if (struct_v < 7) {
    bl.seek(start_offset);
    decode_classic(bl);
    return;
  }
  /**
   * Since we made it past that hurdle, we can use our normal paths.
   */
  {
    // 客户端段先恢复地图身份、池定义和设备编号空间。
    DECODE_START(10, bl); // client-usable data
    // base
    decode(fsid, bl);
    decode(epoch, bl);
    decode(created, bl);
    decode(modified, bl);

    decode(pools, bl);
    decode(pool_name, bl);
    decode(pool_max, bl);

    decode(flags, bl);

    decode(max_osd, bl);
    // 新版直接读状态向量，旧版保留下标逐项扩宽。
    if (struct_v >= 5) {
      decode(osd_state, bl);
    } else {
      vector<uint8_t> os;
      decode(os, bl);
      osd_state.resize(os.size());
      for (unsigned i = 0; i < os.size(); ++i) {
	osd_state[i] = os[i];
      }
    }
    // 权重和地址与状态向量共用设备编号。
    decode(osd_weight, bl);
    decode(osd_addrs->client_addrs, bl);

    // 分别恢复临时成员与临时主，后者允许独立存在。
    decode(*pg_temp, bl);
    decode(*primary_temp, bl);
    // dates back to firefly. version increased from 2 to 3 still in firefly.
    // do we really still need to keep this around? even for old clients?
    // 第二版起才可能有非默认主亲和力。
    if (struct_v >= 2) {
      osd_primary_affinity.reset(new mempool::osdmap::vector<__u32>);
      decode(*osd_primary_affinity, bl);
      // 空表与缺少此字段都恢复成默认亲和力路径。
      if (osd_primary_affinity->empty())
	osd_primary_affinity.reset();
    } else {
      osd_primary_affinity.reset();
    }

    // crush
    ceph::buffer::list cbl;
    // 独立读取规则图缓冲区，不让内部游标影响后续字段边界。
    decode(cbl, bl);
    auto cblp = cbl.cbegin();
    crush->decode(cblp);
    // added in firefly; version increased in luminous, so it affects
    // giant, hammer, infernallis, jewel, and kraken. probably should be left
    // alone until we require clients to be all luminous?
    // 第三版以前无纠删码配置，不能沿用旧对象的表。
    if (struct_v >= 3) {
      decode(erasure_code_profiles, bl);
    } else {
      erasure_code_profiles.clear();
    }
    // version increased from 3 to 4 still in luminous, so same as above
    // applies.
    // 无成员覆盖字段时清掉两类旧修正，防止污染新视图。
    if (struct_v >= 4) {
      decode(pg_upmap, bl);
      decode(pg_upmap_items, bl);
    } else {
      pg_upmap.clear();
      pg_upmap_items.clear();
    }
    // again, version increased from 5 to 6 still in luminous, so above
    // applies.
    // 第六版开始直接恢复规则版本。
    if (struct_v >= 6) {
      decode(crush_version, bl);
    }
    // version increase from 6 to 7 in mimic
    // 本轮已删除与已清理的快照集合分开保存。
    if (struct_v >= 7) {
      decode(new_removed_snaps, bl);
      decode(new_purged_snaps, bl);
    }
    // version increase from 7 to 8, 8 to 9, in nautilus.
    // 第九版才携带两类成员变化时间。
    if (struct_v >= 9) {
      decode(last_up_change, bl);
      decode(last_in_change, bl);
    }
    // 不支持持久主的布局必须清除旧图的主覆盖。
    if (struct_v >= 10) {
      decode(pg_upmap_primaries, bl);
    } else {
      pg_upmap_primaries.clear();
    }
    DECODE_FINISH(bl); // client-usable data
  }

  {
    // 切换到 OSD 扩展段后重新解释内部版本号。
    DECODE_START(12, bl); // extended, osd-only data
    decode(osd_addrs->hb_back_addrs, bl);
    decode(osd_info, bl);
    decode(blocklist, bl);
    decode(osd_addrs->cluster_addrs, bl);
    // 恢复快照、设备身份与扩展状态，最后读取前端心跳表。
    decode(cluster_snapshot_epoch, bl);
    decode(cluster_snapshot, bl);
    decode(*osd_uuid, bl);
    decode(osd_xinfo, bl);
    decode(osd_addrs->hb_front_addrs, bl);
    // 
    // 整图缺失比例时补零，区别于增量中表示不修改的负值。
    if (struct_v >= 2) {
      decode(nearfull_ratio, bl);
      decode(full_ratio, bl);
    } else {
      nearfull_ratio = 0;
      full_ratio = 0;
    }
    // 回填上限从扩展段第三版才开始读取。
    if (struct_v >= 3) {
      decode(backfillfull_ratio, bl);
    } else {
      backfillfull_ratio = 0;
    }
    // 第四版只用名称传递客户端下限，非空时才转换为枚举。
    if (struct_v == 4) {
      string r;
      decode(r, bl);
      if (r.length())
	require_min_compat_client = ceph_release_from_name(r.c_str());
    }
    // 第五版起直接取得两种版本要求，并恢复相应隐含标志。
    if (struct_v >= 5) {
      decode(require_min_compat_client, bl);
      decode(require_osd_release, bl);
      // 达到 Nautilus 后必须启用 PG 日志硬上限。
      if (require_osd_release >= ceph_release_t::nautilus) {
	flags |= CEPH_OSDMAP_PGLOG_HARDLIMIT;
      }
      // 达到 Luminous 后清除旧版本位并开启恢复删除语义。
      if (require_osd_release >= ceph_release_t::luminous) {
	flags &= ~(CEPH_OSDMAP_LEGACY_REQUIRE_FLAGS);
	flags |= CEPH_OSDMAP_RECOVERY_DELETES;
      }
    } else {
      // 缺少独立字段时按最高可识别的旧标志推断发行版。
      if (flags & CEPH_OSDMAP_REQUIRE_LUMINOUS) {
	// only for compat with post-kraken pre-luminous test clusters
	require_osd_release = ceph_release_t::luminous;
	flags &= ~(CEPH_OSDMAP_LEGACY_REQUIRE_FLAGS);
	flags |= CEPH_OSDMAP_RECOVERY_DELETES;
      } else if (flags & CEPH_OSDMAP_REQUIRE_KRAKEN) {
	require_osd_release = ceph_release_t::kraken;
      } else if (flags & CEPH_OSDMAP_REQUIRE_JEWEL) {
	require_osd_release = ceph_release_t::jewel;
      } else {
	require_osd_release = ceph_release_t::unknown;
      }
    }
    // 恢复跨版本尚未完成的快照清理区间。
    if (struct_v >= 6) {
      decode(removed_snaps_queue, bl);
    }
    // 旧段没有桶级策略时清空残留值。
    if (struct_v >= 8) {
      decode(crush_node_flags, bl);
    } else {
      crush_node_flags.clear();
    }
    // 设备类策略另有自己的版本门槛。
    if (struct_v >= 9) {
      decode(device_class_flags, bl);
    } else {
      device_class_flags.clear();
    }
    // 伸展参数成组恢复，旧图将开关和进度一起复位。
    if (struct_v >= 10) {
      decode(stretch_mode_enabled, bl);
      decode(stretch_bucket_count, bl);
      decode(degraded_stretch_mode, bl);
      decode(recovering_stretch_mode, bl);
      decode(stretch_mode_bucket, bl);
    } else {
      stretch_mode_enabled = false;
      stretch_bucket_count = 0;
      degraded_stretch_mode = 0;
      recovering_stretch_mode = 0;
      stretch_mode_bucket = 0;
    }
    // 网段表到达后根据地址及前缀重新生成查询用的掩码。
    if (struct_v >= 11) {
      decode(range_blocklist, bl);
      calculated_ranges.clear();
      for (const auto& i : range_blocklist) {
	calculated_ranges.emplace(i.first, i.first);
      }
    }
    // 第十二版起可以直接恢复 Crimson 许可。
    if (struct_v >= 12) {
      decode(allow_crimson, bl);
    }
    DECODE_FINISH(bl); // osd-only data
  }

  // 回到外层版本后判断整图是否带校验值。
  if (struct_v >= 8) {
    crc_front.substr_of(bl.get_bl(), start_offset, bl.get_off() - start_offset);
    decode(crc, bl);
    // 记住校验字段之后的位置，计算时排除字段本身。
    tail_offset = bl.get_off();
    crc_defined = true;
  } else {
    crc_defined = false;
    crc = 0;
  }

  // 外层结束位置限定校验范围，后续记录不应计入。
  DECODE_FINISH(bl); // wrapper

  if (tail_offset) {
    // verify crc
    uint32_t actual = crc_front.crc32c(-1);
    // 若有本地未解析的尾部字段，仍按原始字节继续累计。
    if (tail_offset < bl.get_off()) {
      ceph::buffer::list tail;
      tail.substr_of(bl.get_bl(), tail_offset, bl.get_off() - tail_offset);
      actual = tail.crc32c(actual);
    }
    // 不一致时抛出损坏异常，已写入的字段不会自动回滚。
    if (crc != actual) {
      ostringstream ss;
      ss << "bad crc, actual " << actual << " != expected " << crc;
      string s = ss.str();
      throw ceph::buffer::malformed_input(s.c_str());
    }
  }

  // 完成可用的完整性检查后才刷新派生视图。
  post_decode();
}

// 两种整图格式共用名称反查、计数和能力缓存的重建路径。
void OSDMap::post_decode()
{
  // index pool names
  // 先清除旧名称，避免已改名或删除的池仍可被查到。
  name_pool.clear();
  for (const auto &pname : pool_name) {
    name_pool[pname.second] = pname.first;
  }

  // 以刚解出的状态和权重重算数量，再对在线设备的能力求交。
  calc_num_osds();
  _calc_up_osd_features();
}

void OSDMap::dump_erasure_code_profiles(
  const mempool::osdmap::map<string,map<string,string>>& profiles,
  Formatter *f)
{
  f->open_object_section("erasure_code_profiles");
  for (const auto &profile : profiles) {
    f->open_object_section(profile.first.c_str());
    for (const auto &profm : profile.second) {
      f->dump_string(profm.first.c_str(), profm.second);
    }
    f->close_section();
  }
  f->close_section();
}

void OSDMap::dump_osds(Formatter *f) const
{
  f->open_array_section("osds");
  for (int i=0; i<get_max_osd(); i++) {
    if (exists(i)) {
      dump_osd(i, f);
    }
  }
  f->close_section();
}

void OSDMap::dump_osd(int id, Formatter *f) const
{
  ceph_assert(f != nullptr);
  if (!exists(id)) {
    return;
  }

  f->open_object_section("osd_info");
  f->dump_int("osd", id);
  f->dump_stream("uuid") << get_uuid(id);
  f->dump_int("up", is_up(id));
  f->dump_int("in", is_in(id));
  f->dump_float("weight", get_weightf(id));
  f->dump_float("primary_affinity", get_primary_affinityf(id));
  get_info(id).dump(f);
  f->dump_object("public_addrs", get_addrs(id));
  f->dump_object("cluster_addrs", get_cluster_addrs(id));
  f->dump_object("heartbeat_back_addrs", get_hb_back_addrs(id));
  f->dump_object("heartbeat_front_addrs", get_hb_front_addrs(id));
  // compat
  f->dump_stream("public_addr") << get_addrs(id).get_legacy_str();
  f->dump_stream("cluster_addr") << get_cluster_addrs(id).get_legacy_str();
  f->dump_stream("heartbeat_back_addr")
    << get_hb_back_addrs(id).get_legacy_str();
  f->dump_stream("heartbeat_front_addr")
    << get_hb_front_addrs(id).get_legacy_str();

  set<string> st;
  get_state(id, st);
  f->open_array_section("state");
  for (const auto &state : st)
    f->dump_string("state", state);
  f->close_section();

  f->close_section();
}

void OSDMap::dump_pool(CephContext *cct,
		       int64_t pid,
                       const pg_pool_t &pdata,
		       ceph::Formatter *f,
		       bool with_read_balance) const
{
  std::string name("<unknown>");
  const auto &pni = pool_name.find(pid);
  if (pni != pool_name.end())
    name = pni->second;
  f->open_object_section("pool");
  f->dump_int("pool", pid);
  f->dump_string("pool_name", name);
  pdata.dump(f);
  if (with_read_balance) {
    dump_read_balance_score(cct, pid, pdata, f);
  }
  f->close_section(); // pool
}

void OSDMap::dump_read_balance_score(CephContext *cct,
				     int64_t pid,
				     const pg_pool_t &pdata,
				     ceph::Formatter *f) const
{
  if (pdata.is_replicated()) {
    // Add rb section with values for score, optimal score, raw score
    //       // and primary_affinity average
    OSDMap::read_balance_info_t rb_info;
    auto rc = calc_read_balance_score(cct, pid, &rb_info);
    if (rc >= 0) {
      f->open_object_section("read_balance");
      string score_type_str;
      switch (rb_info.score_type) {
      case RBS_FAIR:
        score_type_str = "Fair distribution";
        break;
      case RBS_SIZE_OPTIMAL:
        score_type_str = "OSD size aware";
        break;
      default:
        score_type_str = "Unknown";
        break;
      }
      f->dump_string("score_type", score_type_str);
      f->dump_float("score_acting", rb_info.acting_adj_score);
      f->dump_float("score_stable", rb_info.adjusted_score);
      if (rb_info.score_type == RBS_FAIR) {
        f->dump_float("optimal_score", rb_info.optimal_score);
        f->dump_float("raw_score_acting", rb_info.acting_raw_score);
        f->dump_float("raw_score_stable", rb_info.raw_score);
        f->dump_float("primary_affinity_weighted", rb_info.pa_weighted);
        f->dump_float("average_primary_affinity", rb_info.pa_avg);
        f->dump_float("average_primary_affinity_weighted", rb_info.pa_weighted_avg);
      } else if (rb_info.score_type == RBS_SIZE_OPTIMAL) {
        f->dump_int("average_osd_load", rb_info.avg_osd_load);
        f->open_object_section("most_loaded_osd");
        f->dump_int("osd", rb_info.max_osd);
        f->dump_int("pgs", rb_info.max_osd_pgs);
        f->dump_int("primaries", rb_info.max_osd_prims);
        f->dump_int("load", rb_info.max_osd_load);
        f->close_section();
        if (rb_info.max_osd != rb_info.max_acting_osd) {
          f->open_object_section("most_loaded_acting_osd");
          f->dump_int("osd", rb_info.max_acting_osd);
          f->dump_int("pgs", rb_info.max_acting_osd_pgs);
          f->dump_int("primaries", rb_info.max_acting_osd_prims);
          f->dump_int("load", rb_info.max_acting_osd_load);
          f->close_section();
        }
      }
      if (rb_info.err_msg.length() > 0) {
        f->dump_string("error_message", rb_info.err_msg);
      }
      f->close_section(); // read_balance
    }
    else {
      if (rb_info.err_msg.length() > 0) {
        f->open_object_section("read_balance");
        f->dump_string("error_message", rb_info.err_msg);
        f->dump_float("score_acting", rb_info.acting_adj_score);
        f->dump_float("score_stable", rb_info.adjusted_score);
        f->close_section(); // read_balance
      }
    }
  }
}

void OSDMap::dump(Formatter *f, CephContext *cct,
		  bool with_read_balance) const
{
  f->dump_int("epoch", get_epoch());
  f->dump_stream("fsid") << get_fsid();
  f->dump_stream("created") << get_created();
  f->dump_stream("modified") << get_modified();
  f->dump_stream("last_up_change") << last_up_change;
  f->dump_stream("last_in_change") << last_in_change;
  f->dump_string("flags", get_flag_string());
  f->dump_unsigned("flags_num", flags);
  f->open_array_section("flags_set");
  set<string> flagset;
  get_flag_set(&flagset);
  for (auto p : flagset) {
    f->dump_string("flag", p);
  }
  f->close_section();
  f->dump_unsigned("crush_version", get_crush_version());
  f->dump_float("full_ratio", full_ratio);
  f->dump_float("backfillfull_ratio", backfillfull_ratio);
  f->dump_float("nearfull_ratio", nearfull_ratio);
  f->dump_string("cluster_snapshot", get_cluster_snapshot());
  f->dump_int("pool_max", get_pool_max());
  f->dump_int("max_osd", get_max_osd());
  f->dump_string("require_min_compat_client",
		 to_string(require_min_compat_client));
  f->dump_string("min_compat_client",
		 to_string(get_min_compat_client()));
  f->dump_string("require_osd_release",
		 to_string(require_osd_release));

  f->dump_bool("allow_crimson", allow_crimson);
  f->open_array_section("pools");
  for (const auto &[pid, pdata] : pools) {
    dump_pool(cct, pid, pdata, f, with_read_balance);
  }
  f->close_section();

  dump_osds(f);

  f->open_array_section("osd_xinfo");
  for (int i=0; i<get_max_osd(); i++) {
    if (exists(i)) {
      f->open_object_section("xinfo");
      f->dump_int("osd", i);
      osd_xinfo[i].dump(f);
      f->close_section();
    }
  }
  f->close_section();

  f->open_array_section("pg_upmap");
  for (auto& p : pg_upmap) {
    f->open_object_section("mapping");
    f->dump_stream("pgid") << p.first;
    f->open_array_section("osds");
    for (auto q : p.second) {
      f->dump_int("osd", q);
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();

  f->open_array_section("pg_upmap_items");
  for (auto& [pgid, mappings] : pg_upmap_items) {
    f->open_object_section("mapping");
    f->dump_stream("pgid") << pgid;
    f->open_array_section("mappings");
    for (auto& [from, to] : mappings) {
      f->open_object_section("mapping");
      f->dump_int("from", from);
      f->dump_int("to", to);
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();

  f->open_array_section("pg_upmap_primaries");
  for (const auto& [pg, osd] : pg_upmap_primaries) {
    f->open_object_section("primary_mapping");
    f->dump_stream("pgid") << pg;
    f->dump_int("primary_osd", osd);
    f->close_section();
  }
  f->close_section(); // primary_temp

  f->open_array_section("pg_temp");
  pg_temp->dump(f);
  f->close_section();

  f->open_array_section("primary_temp");
  for (const auto &pg : *primary_temp) {
    f->dump_stream("pgid") << pg.first;
    f->dump_int("osd", pg.second);
  }
  f->close_section(); // primary_temp

  f->open_object_section("blocklist");
  for (const auto &addr : blocklist) {
    stringstream ss;
    ss << addr.first;
    f->dump_stream(ss.str().c_str()) << addr.second;
  }
  f->close_section();
  f->open_object_section("range_blocklist");
  for (const auto &addr : range_blocklist) {
    stringstream ss;
    ss << addr.first;
    f->dump_stream(ss.str().c_str()) << addr.second;
  }
  f->close_section();

  dump_erasure_code_profiles(erasure_code_profiles, f);

  f->open_array_section("removed_snaps_queue");
  for (auto& p : removed_snaps_queue) {
    f->open_object_section("pool");
    f->dump_int("pool", p.first);
    f->open_array_section("snaps");
    for (auto q = p.second.begin(); q != p.second.end(); ++q) {
      f->open_object_section("interval");
      f->dump_unsigned("begin", q.get_start());
      f->dump_unsigned("length", q.get_len());
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_array_section("new_removed_snaps");
  for (auto& p : new_removed_snaps) {
    f->open_object_section("pool");
    f->dump_int("pool", p.first);
    f->open_array_section("snaps");
    for (auto q = p.second.begin(); q != p.second.end(); ++q) {
      f->open_object_section("interval");
      f->dump_unsigned("begin", q.get_start());
      f->dump_unsigned("length", q.get_len());
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_array_section("new_purged_snaps");
  for (auto& p : new_purged_snaps) {
    f->open_object_section("pool");
    f->dump_int("pool", p.first);
    f->open_array_section("snaps");
    for (auto q = p.second.begin(); q != p.second.end(); ++q) {
      f->open_object_section("interval");
      f->dump_unsigned("begin", q.get_start());
      f->dump_unsigned("length", q.get_len());
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_object_section("crush_node_flags");
  for (auto& i : crush_node_flags) {
    string s = crush->item_exists(i.first) ? crush->get_item_name(i.first)
      : stringify(i.first);
    f->open_array_section(s.c_str());
    set<string> st;
    calc_state_set(i.second, st);
    for (auto& j : st) {
      f->dump_string("flag", j);
    }
    f->close_section();
  }
  f->close_section();
  f->open_object_section("device_class_flags");
  for (auto& i : device_class_flags) {
    const char* class_name = crush->get_class_name(i.first);
    string s = class_name ? class_name : stringify(i.first);
    f->open_array_section(s.c_str());
    set<string> st;
    calc_state_set(i.second, st);
    for (auto& j : st) {
      f->dump_string("flag", j);
    }
    f->close_section();
  }
  f->close_section();
  f->open_object_section("stretch_mode");
  {
    f->dump_bool("stretch_mode_enabled", stretch_mode_enabled);
    f->dump_unsigned("stretch_bucket_count", stretch_bucket_count);
    f->dump_unsigned("degraded_stretch_mode", degraded_stretch_mode);
    f->dump_unsigned("recovering_stretch_mode", recovering_stretch_mode);
    f->dump_int("stretch_mode_bucket", stretch_mode_bucket);
  }
  f->close_section();
}

list<OSDMap> OSDMap::generate_test_instances()
{
  list<OSDMap> o;
  o.emplace_back();

  CephContext *cct = new CephContext(CODE_ENVIRONMENT_UTILITY);
  o.emplace_back();
  uuid_d fsid;
  o.back().build_simple(cct, 1, fsid, 16);
  o.back().created = o.back().modified = utime_t(1, 2);  // fix timestamp
  o.back().blocklist[entity_addr_t()] = utime_t(5, 6);
  cct->put();
  return o;
}

string OSDMap::get_flag_string(unsigned f)
{
  string s;
  if (f & CEPH_OSDMAP_PAUSERD)
    s += ",pauserd";
  if (f & CEPH_OSDMAP_PAUSEWR)
    s += ",pausewr";
  if (f & CEPH_OSDMAP_PAUSEREC)
    s += ",pauserec";
  if (f & CEPH_OSDMAP_NOUP)
    s += ",noup";
  if (f & CEPH_OSDMAP_NODOWN)
    s += ",nodown";
  if (f & CEPH_OSDMAP_NOOUT)
    s += ",noout";
  if (f & CEPH_OSDMAP_NOIN)
    s += ",noin";
  if (f & CEPH_OSDMAP_NOBACKFILL)
    s += ",nobackfill";
  if (f & CEPH_OSDMAP_NOREBALANCE)
    s += ",norebalance";
  if (f & CEPH_OSDMAP_NORECOVER)
    s += ",norecover";
  if (f & CEPH_OSDMAP_NOSCRUB)
    s += ",noscrub";
  if (f & CEPH_OSDMAP_NODEEP_SCRUB)
    s += ",nodeep-scrub";
  if (f & CEPH_OSDMAP_NOTIERAGENT)
    s += ",notieragent";
  if (f & CEPH_OSDMAP_NOSNAPTRIM)
    s += ",nosnaptrim";
  if (f & CEPH_OSDMAP_SORTBITWISE)
    s += ",sortbitwise";
  if (f & CEPH_OSDMAP_REQUIRE_JEWEL)
    s += ",require_jewel_osds";
  if (f & CEPH_OSDMAP_REQUIRE_KRAKEN)
    s += ",require_kraken_osds";
  if (f & CEPH_OSDMAP_REQUIRE_LUMINOUS)
    s += ",require_luminous_osds";
  if (f & CEPH_OSDMAP_RECOVERY_DELETES)
    s += ",recovery_deletes";
  if (f & CEPH_OSDMAP_PURGED_SNAPDIRS)
    s += ",purged_snapdirs";
  if (f & CEPH_OSDMAP_PGLOG_HARDLIMIT)
    s += ",pglog_hardlimit";
  if (f & CEPH_OSDMAP_NOAUTOSCALE)
    s += ",noautoscale";
  if (f & CEPH_OSDMAP_STRETCH_ZONES)
    s += ",stretch_zones";
  if (f & CEPH_OSDMAP_REQUIRE_POOL_MIGRATION)
    s += ",require_pool_migration";
  if (s.length())
    s.erase(0, 1);
  return s;
}

string OSDMap::get_flag_string() const
{
  return get_flag_string(flags);
}

void OSDMap::print_pools(CephContext *cct, ostream& out,
                         bool show_rule_names, bool show_all,
                         bool flat) const
{
  const CrushWrapper *crush_for_names = show_rule_names ? crush.get() : nullptr;
  // Emits the full detail line for pool epid with the given indent prefix.
  auto emit_pool = [&](int64_t epid, const std::string& indent) {
    const auto &epdata = pools.at(epid);
    std::string name("<unknown>");
    const auto &pni = pool_name.find(epid);
    if (pni != pool_name.end())
      name = pni->second;
    char rb_score_str[32] = "";
    int rc = 0;
    read_balance_info_t rb_info;
    if (epdata.is_replicated()) {
      rc = calc_read_balance_score(cct, epid, &rb_info);
      if (rc >= 0)
        snprintf(rb_score_str, sizeof(rb_score_str),
                 " read_balance_score %.2f", rb_info.acting_adj_score);
    }
    out << indent << "pool " << epid << " '" << name << "' ";
    epdata.print(out, crush_for_names);
    out << rb_score_str << "\n";
    if (rb_info.err_msg.length() > 0) {
      out << indent << (rc < 0 ? " ERROR: " : " Warning: ") << rb_info.err_msg << "\n";
    }
    for (const auto &snap : epdata.snaps)
      out << indent << "\tsnap " << snap.second.snapid << " '" << snap.second.name << "' " << snap.second.stamp << "\n";
    if (!epdata.removed_snaps.empty())
      out << indent << "\tremoved_snaps " << epdata.removed_snaps << "\n";
    auto p = removed_snaps_queue.find(epid);
    if (p != removed_snaps_queue.end()) {
      out << indent << "\tremoved_snaps_queue " << p->second << "\n";
    }
  };

  std::vector<int64_t> displayed_pools;

  for (const auto &[pid, pdata] : pools) {
    if (flat) {
      emit_pool(pid, "");
      continue;
    }

    // Without --show-all, suppress source/intermediate pools and only
    // show the tip of each migration chain (the target pool).
    if (!show_all && pdata.is_migration_src()) {
      continue;
    }

    if (show_all) {
      // Skip if already output as part of a cascade.
      if (std::find(displayed_pools.begin(), displayed_pools.end(), pid) != displayed_pools.end()) {
        continue;
      }

      // Resolve the tip: if this pool is a src use its migration_target,
      // otherwise it is already the tip (or standalone).
      int64_t check_id = pdata.migration_target.value_or(pid);

      // Collect all src pools pointing at check_id (ascending ID order
      // because pools map is ordered by key).
      std::vector<int64_t> cascade;
      for (const auto &[pool_id, pool_data] : pools) {
        if (pool_data.migration_target.has_value() &&
            *pool_data.migration_target == check_id) {
          cascade.push_back(pool_id);
        }
      }

      if (cascade.empty()) {
        // Standalone pool — not part of any migration cascade.
        emit_pool(pid, "");
      } else {
        // Root (lowest ID, cascade[0]) is unindented; all others indented;
        // tip (check_id) is printed last, also indented.
        emit_pool(cascade.front(), "");
        displayed_pools.push_back(cascade.front());
        for (size_t i = 1; i < cascade.size(); i++) {
          emit_pool(cascade[i], "    ");
          displayed_pools.push_back(cascade[i]);
        }
        emit_pool(check_id, "    ");
        displayed_pools.push_back(check_id);
      }
    } else {
      // Default (no --show-all): show only the tip, use root pool's ID.
      int64_t display_pid = pid;
      int64_t root = get_pool_migration_root_from_target(pid);
      if (root >= 0)
        display_pid = root;
      std::string name("<unknown>");
      const auto &pni = pool_name.find(pid);
      if (pni != pool_name.end())
        name = pni->second;
      char rb_score_str[32] = "";
      int rc = 0;
      read_balance_info_t rb_info;
      if (pdata.is_replicated()) {
        rc = calc_read_balance_score(cct, pid, &rb_info);
        if (rc >= 0)
          snprintf(rb_score_str, sizeof(rb_score_str),
                   " read_balance_score %.2f", rb_info.acting_adj_score);
      }
      out << "pool " << display_pid << " '" << name << "' ";
      pdata.print(out, crush_for_names);
      out << rb_score_str << "\n";
      if (rb_info.err_msg.length() > 0) {
        out << (rc < 0 ? " ERROR: " : " Warning: ") << rb_info.err_msg << "\n";
      }
      //TODO - print error messages here.
      for (const auto &snap : pdata.snaps)
        out << "\tsnap " << snap.second.snapid << " '" << snap.second.name << "' " << snap.second.stamp << "\n";
      if (!pdata.removed_snaps.empty())
        out << "\tremoved_snaps " << pdata.removed_snaps << "\n";
      auto p = removed_snaps_queue.find(pid);
      if (p != removed_snaps_queue.end()) {
        out << "\tremoved_snaps_queue " << p->second << "\n";
      }
    }
  }
  out << std::endl;
}

void OSDMap::print_osds(ostream& out) const
{
  for (int i=0; i<get_max_osd(); i++) {
    if (exists(i)) {
      print_osd(i, out);
    }
  }
}
void OSDMap::print_osd(int id, ostream& out) const
{
  if (!exists(id)) {
    return;
  }

  out << "osd." << id;
  out << (is_up(id) ? " up  ":" down");
  out << (is_in(id) ? " in ":" out");
  out << " weight " << get_weightf(id);
  if (get_primary_affinity(id) != CEPH_OSD_DEFAULT_PRIMARY_AFFINITY) {
    out << " primary_affinity " << get_primary_affinityf(id);
  }
  const osd_info_t& info(get_info(id));
  out << " " << info;
  out << " " << get_addrs(id) << " " << get_cluster_addrs(id);
  set<string> st;
  get_state(id, st);
  out << " " << st;
  if (!get_uuid(id).is_zero()) {
    out << " " << get_uuid(id);
  }
  out << "\n";
}

void OSDMap::print(CephContext *cct, ostream& out) const
{
  out << "epoch " << get_epoch() << "\n"
      << "fsid " << get_fsid() << "\n"
      << "created " << get_created() << "\n"
      << "modified " << get_modified() << "\n";

  out << "flags " << get_flag_string() << "\n";
  out << "crush_version " << get_crush_version() << "\n";
  out << "full_ratio " << full_ratio << "\n";
  out << "backfillfull_ratio " << backfillfull_ratio << "\n";
  out << "nearfull_ratio " << nearfull_ratio << "\n";
  if (require_min_compat_client != ceph_release_t::unknown) {
    out << "require_min_compat_client "
	<< require_min_compat_client << "\n";
  }
  out << "min_compat_client " << get_min_compat_client()
      << "\n";
  if (require_osd_release > ceph_release_t::unknown) {
    out << "require_osd_release " << require_osd_release
	<< "\n";
  }
  out << "stretch_mode_enabled " << (stretch_mode_enabled ? "true" : "false") << "\n";
  if (stretch_mode_enabled) {
    out << "stretch_bucket_count " << stretch_bucket_count << "\n";
    out << "degraded_stretch_mode " << degraded_stretch_mode << "\n";
    out << "recovering_stretch_mode " << recovering_stretch_mode << "\n";
    out << "stretch_mode_bucket " << stretch_mode_bucket << "\n";
  }
  if (get_cluster_snapshot().length())
    out << "cluster_snapshot " << get_cluster_snapshot() << "\n";
  if (allow_crimson) {
    out << "allow_crimson=true\n";
  }
  out << "\n";

  // osd dump is a raw view of the map: show every pool, including migration
  // source stubs, under its own id, as the JSON form does.
  print_pools(cct, out, false, false, true);

  out << "max_osd " << get_max_osd() << "\n";
  print_osds(out);
  out << std::endl;

  for (auto& p : pg_upmap) {
    out << "pg_upmap " << p.first << " " << p.second << "\n";
  }
  for (auto& p : pg_upmap_items) {
    out << "pg_upmap_items " << p.first << " " << p.second << "\n";
  }

  for (auto& [pg, osd] : pg_upmap_primaries) {
    out << "pg_upmap_primary " << pg << " " << osd << "\n";
  }

  for (const auto& pg : *pg_temp)
    out << "pg_temp " << pg.first << " " << pg.second << "\n";

  for (const auto& pg : *primary_temp)
    out << "primary_temp " << pg.first << " " << pg.second << "\n";

  for (const auto &addr : blocklist)
    out << "blocklist " << addr.first << " expires " << addr.second << "\n";
  for (const auto &addr : range_blocklist)
    out << "range blocklist " << addr.first << " expires " << addr.second << "\n";
}

class OSDTreePlainDumper : public CrushTreeDumper::Dumper<TextTable> {
public:
  typedef CrushTreeDumper::Dumper<TextTable> Parent;

  OSDTreePlainDumper(const CrushWrapper *crush, const OSDMap *osdmap_,
		     unsigned f)
    : Parent(crush, osdmap_->get_pool_names()), osdmap(osdmap_), filter(f) { }

  bool should_dump_leaf(int i) const override {
    if (!filter) {
      return true; // normal case
    }
    if (((filter & OSDMap::DUMP_UP) && osdmap->is_up(i)) ||
	((filter & OSDMap::DUMP_DOWN) && osdmap->is_down(i)) ||
	((filter & OSDMap::DUMP_IN) && osdmap->is_in(i)) ||
	((filter & OSDMap::DUMP_OUT) && osdmap->is_out(i)) ||
        ((filter & OSDMap::DUMP_DESTROYED) && osdmap->is_destroyed(i))) {
      return true;
    }
    return false;
  }

  bool should_dump_empty_bucket() const override {
    return !filter;
  }

  void init_table(TextTable *tbl) {
    tbl->define_column("ID", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("CLASS", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("WEIGHT", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("TYPE NAME", TextTable::LEFT, TextTable::LEFT);
    tbl->define_column("STATUS", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("REWEIGHT", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("PRI-AFF", TextTable::LEFT, TextTable::RIGHT);
  }
  void dump(TextTable *tbl, string& bucket) {
    init_table(tbl);

    if (!bucket.empty()) {
      set_root(bucket);
      Parent::dump(tbl);
    } else {
      Parent::dump(tbl);
      for (int i = 0; i < osdmap->get_max_osd(); i++) {
	if (osdmap->exists(i) && !is_touched(i) && should_dump_leaf(i)) {
	  dump_item(CrushTreeDumper::Item(i, 0, 0, 0), tbl);
	}
      }
    }
  }

protected:
  void dump_item(const CrushTreeDumper::Item &qi, TextTable *tbl) override {
    const char *c = crush->get_item_class(qi.id);
    if (!c)
      c = "";
    *tbl << qi.id
	 << c
	 << weightf_t(qi.weight);

    ostringstream name;
    for (int k = 0; k < qi.depth; k++)
      name << "    ";
    if (qi.is_bucket()) {
      name << crush->get_type_name(crush->get_bucket_type(qi.id)) << " "
	   << crush->get_item_name(qi.id);
    } else {
      name << "osd." << qi.id;
    }
    *tbl << name.str();

    if (!qi.is_bucket()) {
      if (!osdmap->exists(qi.id)) {
	*tbl << "DNE"
	     << 0;
      } else {
        string s;
        if (osdmap->is_up(qi.id)) {
          s = "up";
        } else if (osdmap->is_destroyed(qi.id)) {
          s = "destroyed";
        } else {
          s = "down";
        }
	*tbl << s
	     << weightf_t(osdmap->get_weightf(qi.id))
	     << weightf_t(osdmap->get_primary_affinityf(qi.id));
      }
    }
    *tbl << TextTable::endrow;
  }

private:
  const OSDMap *osdmap;
  const unsigned filter;
};

class OSDTreeFormattingDumper : public CrushTreeDumper::FormattingDumper {
public:
  typedef CrushTreeDumper::FormattingDumper Parent;

  OSDTreeFormattingDumper(const CrushWrapper *crush, const OSDMap *osdmap_,
			  unsigned f)
    : Parent(crush, osdmap_->get_pool_names()), osdmap(osdmap_), filter(f) { }

  bool should_dump_leaf(int i) const override {
    if (!filter) {
      return true; // normal case
    }
    if (((filter & OSDMap::DUMP_UP) && osdmap->is_up(i)) ||
        ((filter & OSDMap::DUMP_DOWN) && osdmap->is_down(i)) ||
        ((filter & OSDMap::DUMP_IN) && osdmap->is_in(i)) ||
        ((filter & OSDMap::DUMP_OUT) && osdmap->is_out(i)) ||
        ((filter & OSDMap::DUMP_DESTROYED) && osdmap->is_destroyed(i))) {
      return true;
    }
    return false;
  }

  bool should_dump_empty_bucket() const override {
    return !filter;
  }

  void dump(Formatter *f, string& bucket) {
    if (!bucket.empty()) {
      set_root(bucket);
      f->open_array_section("nodes");
      Parent::dump(f);
      f->close_section();
    } else {
      f->open_array_section("nodes");
      Parent::dump(f);
      f->close_section();
      f->open_array_section("stray");
      for (int i = 0; i < osdmap->get_max_osd(); i++) {
	if (osdmap->exists(i) && !is_touched(i) && should_dump_leaf(i))
	  dump_item(CrushTreeDumper::Item(i, 0, 0, 0), f);
      }
      f->close_section();
    }
  }

protected:
  void dump_item_fields(const CrushTreeDumper::Item &qi, Formatter *f) override {
    Parent::dump_item_fields(qi, f);
    if (!qi.is_bucket())
    {
      string s;
      if (osdmap->is_up(qi.id)) {
        s = "up";
      } else if (osdmap->is_destroyed(qi.id)) {
        s = "destroyed";
      } else {
        s = "down";
      }
      f->dump_unsigned("exists", (int)osdmap->exists(qi.id));
      f->dump_string("status", s);
      f->dump_float("reweight", osdmap->get_weightf(qi.id));
      f->dump_float("primary_affinity", osdmap->get_primary_affinityf(qi.id));
    }
  }

private:
  const OSDMap *osdmap;
  const unsigned filter;
};

void OSDMap::print_tree(Formatter *f, ostream *out, unsigned filter, string bucket) const
{
  if (f) {
    OSDTreeFormattingDumper(crush.get(), this, filter).dump(f, bucket);
  } else {
    ceph_assert(out);
    TextTable tbl;
    OSDTreePlainDumper(crush.get(), this, filter).dump(&tbl, bucket);
    *out << tbl;
  }
}

void OSDMap::print_summary(Formatter *f, ostream& out,
			   const string& prefix, bool extra) const
{
  if (f) {
    f->dump_int("epoch", get_epoch());
    f->dump_int("num_osds", get_num_osds());
    f->dump_int("num_up_osds", get_num_up_osds());
    f->dump_int("osd_up_since", last_up_change.to_msec() / 1000);
    f->dump_int("num_in_osds", get_num_in_osds());
    f->dump_int("osd_in_since", last_in_change.to_msec() / 1000);
    f->dump_unsigned("num_remapped_pgs", get_num_pg_temp());
  } else {
    utime_t now = ceph_clock_now();
    out << get_num_osds() << " osds: "
	<< get_num_up_osds() << " up";
    if (last_up_change != utime_t()) {
      out << " (since " << utimespan_str(now - last_up_change) << ")";
    }
    out << ", " << get_num_in_osds() << " in";
    if (last_in_change != utime_t()) {
      out << " (since " << utimespan_str(now - last_in_change) << ")";
    }
    if (extra)
      out << "; epoch: e" << get_epoch();
    if (get_num_pg_temp())
      out << "; " << get_num_pg_temp() << " remapped pgs";
    out << "\n";
    uint64_t important_flags = flags & ~CEPH_OSDMAP_SEMIHIDDEN_FLAGS;
    if (important_flags)
      out << prefix << "flags " << get_flag_string(important_flags) << "\n";
  }
}

void OSDMap::print_oneline_summary(ostream& out) const
{
  out << "e" << get_epoch() << ": "
      << get_num_osds() << " total, "
      << get_num_up_osds() << " up, "
      << get_num_in_osds() << " in";
}

// 判断是否仍有池直接引用该规则，首次命中即可结束。
bool OSDMap::crush_rule_in_use(int rule_id) const
{
  for (const auto &pool : pools) {
    if (pool.second.crush_rule == rule_id)
      return true;
  }
  return false;
}

// 安装候选 CRUSH 前，逐池核对现有规则引用是否还能成立。
int OSDMap::validate_crush_rules(CrushWrapper *newcrush,
				 ostream *ss) const
{
  for (auto& i : pools) {
    auto& pool = i.second;
    // 使用现有池配置中的规则号去查询候选图。
    int ruleno = pool.get_crush_rule();
    // 缺少正在使用的规则时返回参数错误并指出受影响的池。
    if (!newcrush->rule_exists(ruleno)) {
      *ss << "pool " << i.first << " references crush_rule " << ruleno
	  << " but it is not present";
      return -EINVAL;
    }
    // 同号规则也必须适用于原池类型，不能用复制规则替代纠删码规则。
    if (!newcrush->rule_valid_for_pool_type(ruleno, pool.get_type())) {
      *ss << "pool " << i.first << " type does not match rule " << ruleno;
      return -EINVAL;
    }
  }
  return 0;
}

// 初始化基础地图，监视器可从零个设备和无默认池的状态起步。
int OSDMap::build_simple_optioned(CephContext *cct, epoch_t e, uuid_d &fsid,
				  int nosd, int pg_bits, int pgp_bits,
				  bool default_pool)
{
  ldout(cct, 10) << "build_simple on " << nosd
		 << " osds" << dendl;
  // 初始版本与集群身份由建图方指定。
  epoch = e;
  set_fsid(fsid);
  // a cluster of this release, unless the monitor creates it for an upgrade
  // 新图默认声明分区布局能力，创建和修改时间从同一时刻开始。
  set_flag(CEPH_OSDMAP_STRETCH_ZONES);
  created = modified = ceph_clock_now();

  // 明确给出设备数时直接预留编号槽位，零也有效。
  if (nosd >=  0) {
    set_max_osd(nosd);
  } else {
    // count osds
    int maxosd = 0;
    const auto& conf = cct->_conf;
    vector<string> sections;
    conf.get_all_sections(sections);

    for (auto &section : sections) {
      if (section.find("osd.") != 0)
	continue;

      const char *begin = section.c_str() + 4;
      char *end = (char*)begin;
      int o = strtol(begin, &end, 10);
      if (*end != '\0')
	continue;

      if (o > cct->_conf->mon_max_osd) {
	lderr(cct) << "[osd." << o << "] in config has id > mon_max_osd " << cct->_conf->mon_max_osd << dendl;
	return -ERANGE;
      }

      if (o > maxosd)
	maxosd = o;
    }

    // 最大编号本身要可寻址，因此编号上界还要加一。
    set_max_osd(maxosd + 1);
  }


  stringstream ss;
  int r;
  // 按设备数量的来源选择基本拓扑或按配置组织的拓扑。
  if (nosd >= 0)
    r = build_simple_crush_map(cct, *crush, nosd, &ss);
  else
    r = build_simple_crush_map_from_conf(cct, *crush, &ss);
  // 建图入口要求拓扑构建成功，失败触发断言。
  ceph_assert(r == 0);

  int poolbase = get_max_osd() ? get_max_osd() : 1;

  // 取得默认复制规则号，即使本次不创建默认池也会检查它。
  const int default_replicated_rule = crush->get_osd_pool_default_crush_replicated_rule(cct);
  ceph_assert(default_replicated_rule >= 0);

  // 只有明确要求预建池的入口才初始化下面的池属性。
  if (default_pool) {
    // pgp_num <= pg_num
    if (pgp_bits > pg_bits)
      pgp_bits = pg_bits;

    vector<string> pool_names;
    pool_names.push_back("rbd");
    for (auto &plname : pool_names) {
      int64_t pool = ++pool_max;
      pools[pool].type = pg_pool_t::TYPE_REPLICATED;
      pools[pool].flags = cct->_conf->osd_pool_default_flags;
      if (cct->_conf->osd_pool_default_flag_hashpspool)
	pools[pool].set_flag(pg_pool_t::FLAG_HASHPSPOOL);
      if (cct->_conf->osd_pool_default_flag_nodelete)
	pools[pool].set_flag(pg_pool_t::FLAG_NODELETE);
      if (cct->_conf->osd_pool_default_flag_nopgchange)
	pools[pool].set_flag(pg_pool_t::FLAG_NOPGCHANGE);
      if (cct->_conf->osd_pool_default_flag_nosizechange)
	pools[pool].set_flag(pg_pool_t::FLAG_NOSIZECHANGE);
      if (cct->_conf->osd_pool_default_flag_bulk)
        pools[pool].set_flag(pg_pool_t::FLAG_BULK);
      pools[pool].size = cct->_conf.get_val<uint64_t>("osd_pool_default_size");
      pools[pool].replica = pools[pool].size;
      pools[pool].min_size = cct->_conf.get_osd_pool_default_min_size(
                                 pools[pool].size);
      pools[pool].crush_rule = default_replicated_rule;
      pools[pool].object_hash = CEPH_STR_HASH_RJENKINS;
      pools[pool].set_pg_num(poolbase << pg_bits);
      pools[pool].set_pgp_num(poolbase << pgp_bits);
      pools[pool].set_pg_num_target(poolbase << pg_bits);
      pools[pool].set_pgp_num_target(poolbase << pgp_bits);
      pools[pool].last_change = epoch;
      pools[pool].application_metadata.insert(
        {pg_pool_t::APPLICATION_NAME_RBD, {}});
      if (auto m = pg_pool_t::get_pg_autoscale_mode_by_name(
            cct->_conf.get_val<string>("osd_pool_default_pg_autoscale_mode"));
	  m != pg_pool_t::pg_autoscale_mode_t::UNKNOWN) {
	pools[pool].pg_autoscale_mode = m;
      } else {
	pools[pool].pg_autoscale_mode = pg_pool_t::pg_autoscale_mode_t::OFF;
      }
      pool_name[pool] = plname;
      name_pool[plname] = pool;
    }
  }

  map<string,string> profile_map;
  // 默认纠删码配置与是否预建复制池无关。
  r = get_erasure_code_profile_default(cct, profile_map, &ss);
  // 解析失败向上返回错误，已初始化的基础图不会在这里撤回。
  if (r < 0) {
    lderr(cct) << ss.str() << dendl;
    return r;
  }
  // 以固定名称保存配置，供后续创建纠删码池引用。
  set_erasure_code_profile("default", profile_map);
  return 0;
}

// 将默认纠删码配置解析成字符串键值表，错误信息写入调用方提供的流。
int OSDMap::get_erasure_code_profile_default(CephContext *cct,
					     map<string,string> &profile_map,
					     ostream *ss)
{
  int r = get_json_str_map(cct->_conf.get_val<string>("osd_pool_default_erasure_code_profile"),
		      *ss,
		      &profile_map);
  return r;
}

// 为基础规则图登记从设备到根的层级编号，并返回根类型。
int OSDMap::_build_crush_types(CrushWrapper& crush)
{
  // 零号类型固定为叶子设备，向上依次定义可选的故障域。
  crush.set_type_name(0, "osd");
  crush.set_type_name(1, "host");
  crush.set_type_name(2, "chassis");
  crush.set_type_name(3, "rack");
  crush.set_type_name(4, "row");
  crush.set_type_name(5, "pdu");
  crush.set_type_name(6, "pod");
  crush.set_type_name(7, "room");
  crush.set_type_name(8, "datacenter");
  crush.set_type_name(9, "zone");
  crush.set_type_name(10, "region");
  crush.set_type_name(11, "root");
  return 11;
}

// 创建带默认根和复制规则的初始 CRUSH 图。
int OSDMap::build_simple_crush_map(CephContext *cct, CrushWrapper& crush,
				   int nosd, ostream *ss)
{
  crush.create();

  // root
  // 先登记层级，再以返回的根类型创建空桶。
  int root_type = _build_crush_types(crush);
  int rootid;
  int r = crush.add_bucket(0, 0, CRUSH_HASH_DEFAULT,
			   root_type, 0, NULL, NULL, &rootid);
  ceph_assert(r == 0);
  // 默认复制规则将以这个名称定位起始桶。
  crush.set_item_name(rootid, "default");

  // 这条入口把预置设备放在同一台主机和机架下。
  map<string,string> loc{
    {"host", "localhost"},
    {"rack", "localrack"},
    {"root", "default"}
  };
  for (int o=0; o<nosd; o++) {
    ldout(cct, 10) << " adding osd." << o << " at " << loc << dendl;
    char name[32];
    snprintf(name, sizeof(name), "osd.%d", o);
    // 初始 CRUSH 权重为一，设备是否加入放置还取决于地图权重。
    crush.insert_item(cct, o, 1.0, name, loc);
  }

  // 即使没有预置设备也会尝试建立默认复制规则。
  build_simple_crush_rules(cct, crush, "default", ss);

  // 完成桶和规则的初始化，供后续放置查询使用。
  crush.finalize();

  return 0;
}

int OSDMap::build_simple_crush_map_from_conf(CephContext *cct,
					     CrushWrapper& crush,
					     ostream *ss)
{
  const auto& conf = cct->_conf;

  crush.create();

  // root
  int root_type = _build_crush_types(crush);
  int rootid;
  int r = crush.add_bucket(0, 0,
			   CRUSH_HASH_DEFAULT,
			   root_type, 0, NULL, NULL, &rootid);
  ceph_assert(r == 0);
  crush.set_item_name(rootid, "default");

  // add osds
  vector<string> sections;
  conf.get_all_sections(sections);

  for (auto &section : sections) {
    if (section.find("osd.") != 0)
      continue;

    const char *begin = section.c_str() + 4;
    char *end = (char*)begin;
    int o = strtol(begin, &end, 10);
    if (*end != '\0')
      continue;

    string host, rack, row, room, dc, pool;
    vector<string> sectiontmp;
    sectiontmp.push_back("osd");
    sectiontmp.push_back(section);
    conf.get_val_from_conf_file(sectiontmp, "host", host, false);
    conf.get_val_from_conf_file(sectiontmp, "rack", rack, false);
    conf.get_val_from_conf_file(sectiontmp, "row", row, false);
    conf.get_val_from_conf_file(sectiontmp, "room", room, false);
    conf.get_val_from_conf_file(sectiontmp, "datacenter", dc, false);
    conf.get_val_from_conf_file(sectiontmp, "root", pool, false);

    if (host.length() == 0)
      host = "unknownhost";
    if (rack.length() == 0)
      rack = "unknownrack";

    map<string,string> loc;
    loc["host"] = host;
    loc["rack"] = rack;
    if (row.size())
      loc["row"] = row;
    if (room.size())
      loc["room"] = room;
    if (dc.size())
      loc["datacenter"] = dc;
    loc["root"] = "default";

    ldout(cct, 5) << " adding osd." << o << " at " << loc << dendl;
    crush.insert_item(cct, o, 1.0, section, loc);
  }

  build_simple_crush_rules(cct, crush, "default", ss);

  crush.finalize();

  return 0;
}


// 为给定根安装按指定故障域选取副本的基础规则。
int OSDMap::build_simple_crush_rules(
  CephContext *cct,
  CrushWrapper& crush,
  const string& root,
  ostream *ss)
{
  // 规则编号和选叶层级分别由默认复制规则及故障域设置决定。
  int crush_rule = crush.get_osd_pool_default_crush_replicated_rule(cct);
  string failure_domain =
    crush.get_type_name(cct->_conf->osd_crush_chooseleaf_type);

  int r;
  // 使用复制池的 firstn 选择方式，从指定根开始放置。
  r = crush.add_simple_rule_at(
    "replicated_rule", root, failure_domain, "",
    "firstn", pg_pool_t::TYPE_REPLICATED,
    crush_rule, ss);
  // 规则创建失败时由本函数返回底层错误码。
  if (r < 0)
    return r;
  // do not add an erasure rule by default or else we will implicitly
  // require the crush_v2 feature of clients
  return 0;
}

int OSDMap::summarize_mapping_stats(
  OSDMap *newmap,
  const set<int64_t> *pools,
  std::string *out,
  Formatter *f) const
{
  set<int64_t> ls;
  if (pools) {
    ls = *pools;
  } else {
    for (auto &p : get_pools())
      ls.insert(p.first);
  }

  unsigned total_pg = 0;
  unsigned moved_pg = 0;
  vector<unsigned> base_by_osd(get_max_osd(), 0);
  vector<unsigned> new_by_osd(get_max_osd(), 0);
  for (int64_t pool_id : ls) {
    const pg_pool_t *pi = get_pg_pool(pool_id);
    vector<int> up, up2;
    int up_primary;
    for (unsigned ps = 0; ps < pi->get_pg_num(); ++ps) {
      pg_t pgid(ps, pool_id);
      total_pg += pi->get_size();
      pg_to_up_acting_osds(pgid, &up, &up_primary, nullptr, nullptr);
      for (int osd : up) {
	if (osd >= 0 && osd < get_max_osd())
	  ++base_by_osd[osd];
      }
      if (newmap) {
	newmap->pg_to_up_acting_osds(pgid, &up2, &up_primary, nullptr, nullptr);
	for (int osd : up2) {
	  if (osd >= 0 && osd < get_max_osd())
	    ++new_by_osd[osd];
	}
	if (pi->is_erasure()) {
	  for (unsigned i=0; i<up.size(); ++i) {
	    if (up[i] != up2[i]) {
	      ++moved_pg;
	    }
	  }
	} else if (pi->is_replicated()) {
	  for (int osd : up) {
	    if (std::find(up2.begin(), up2.end(), osd) == up2.end()) {
	      ++moved_pg;
	    }
	  }
	} else {
	  ceph_abort_msg("unhandled pool type");
	}
      }
    }
  }

  unsigned num_up_in = 0;
  for (int osd = 0; osd < get_max_osd(); ++osd) {
    if (is_up(osd) && is_in(osd))
      ++num_up_in;
  }
  if (!num_up_in) {
    return -EINVAL;
  }

  float avg_pg = (float)total_pg / (float)num_up_in;
  float base_stddev = 0, new_stddev = 0;
  int min = -1, max = -1;
  unsigned min_base_pg = 0, max_base_pg = 0;
  unsigned min_new_pg = 0, max_new_pg = 0;
  for (int osd = 0; osd < get_max_osd(); ++osd) {
    if (is_up(osd) && is_in(osd)) {
      float base_diff = (float)base_by_osd[osd] - avg_pg;
      base_stddev += base_diff * base_diff;
      float new_diff = (float)new_by_osd[osd] - avg_pg;
      new_stddev += new_diff * new_diff;
      if (min < 0 || base_by_osd[osd] < min_base_pg) {
	min = osd;
	min_base_pg = base_by_osd[osd];
	min_new_pg = new_by_osd[osd];
      }
      if (max < 0 || base_by_osd[osd] > max_base_pg) {
	max = osd;
	max_base_pg = base_by_osd[osd];
	max_new_pg = new_by_osd[osd];
      }
    }
  }
  base_stddev = sqrt(base_stddev / num_up_in);
  new_stddev = sqrt(new_stddev / num_up_in);

  float edev = sqrt(avg_pg * (1.0 - (1.0 / (double)num_up_in)));

  ostringstream ss;
  if (f)
    f->open_object_section("utilization");
  if (newmap) {
    if (f) {
      f->dump_unsigned("moved_pgs", moved_pg);
      f->dump_unsigned("total_pgs", total_pg);
    } else {
      float percent = 0;
      if (total_pg)
        percent = (float)moved_pg * 100.0 / (float)total_pg;
      ss << "moved " << moved_pg << " / " << total_pg
	 << " (" << percent << "%)\n";
    }
  }
  if (f) {
    f->dump_float("avg_pgs", avg_pg);
    f->dump_float("std_dev", base_stddev);
    f->dump_float("expected_baseline_std_dev", edev);
    if (newmap)
      f->dump_float("new_std_dev", new_stddev);
  } else {
    ss << "avg " << avg_pg << "\n";
    ss << "stddev " << base_stddev;
    if (newmap)
      ss << " -> " << new_stddev;
    ss << " (expected baseline " << edev << ")\n";
  }
  if (min >= 0) {
    if (f) {
      f->dump_unsigned("min_osd", min);
      f->dump_unsigned("min_osd_pgs", min_base_pg);
      if (newmap)
	f->dump_unsigned("new_min_osd_pgs", min_new_pg);
    } else {
      ss << "min osd." << min << " with " << min_base_pg;
      if (newmap)
	ss << " -> " << min_new_pg;
      ss << " pgs (" << (float)min_base_pg / avg_pg;
      if (newmap)
	ss << " -> " << (float)min_new_pg / avg_pg;
      ss << " * mean)\n";
    }
  }
  if (max >= 0) {
    if (f) {
      f->dump_unsigned("max_osd", max);
      f->dump_unsigned("max_osd_pgs", max_base_pg);
      if (newmap)
	f->dump_unsigned("new_max_osd_pgs", max_new_pg);
    } else {
      ss << "max osd." << max << " with " << max_base_pg;
      if (newmap)
	ss << " -> " << max_new_pg;
      ss << " pgs (" << (float)max_base_pg / avg_pg;
      if (newmap)
	ss << " -> " << (float)max_new_pg / avg_pg;
      ss << " * mean)\n";
    }
  }
  if (f)
    f->close_section();
  if (out)
    *out = ss.str();
  return 0;
}

// 尝试在遵守池规则的前提下，把部分成员从偏多设备移到偏少设备。
bool OSDMap::try_pg_upmap(
  CephContext *cct,
  pg_t pg,                       ///< pg to potentially remap
  const set<int>& overfull,      ///< osds we'd want to evacuate
  const vector<int>& underfull,  ///< osds to move to, in order of preference
  const vector<int>& more_underfull,  ///< more osds only slightly underfull
  vector<int> *orig,
  vector<int> *out)              ///< resulting alternative mapping
{
  const pg_pool_t *pool = get_pg_pool(pg.pool());
  // 缺池或没有有效规则编号时无法生成候选。
  if (!pool)
    return false;
  int rule = pool->get_crush_rule();
  if (rule < 0)
    return false;

  // make sure there is something there to remap
  bool any = false;
  // 原集合至少命中一个待迁出的设备才值得重新选取。
  for (auto osd : *orig) {
    if (overfull.count(osd)) {
      any = true;
      break;
    }
  }
  if (!any) {
    return false;
  }

  // 向 CRUSH 同时提供优先目标和轻度不足的备选目标。
  int r = crush->try_remap_rule(
    cct,
    rule,
    pool->get_size(),
    overfull, underfull,
    more_underfull,
    *orig,
    out);
  // 规则执行失败或输出没有变化都不算找到可用方案。
  if (r < 0)
    return false;
  if (*out == *orig)
    return false;
  return true;
}


// 在试算图上调整复制池的主分布，将改善评分的主覆盖留在增量中。
int OSDMap::balance_primaries(
  CephContext *cct,
  int64_t pid,
  OSDMap::Incremental *pending_inc,
  OSDMap& tmp_osd_map,
  const std::optional<rb_policy>& rbp) const
{
  // This function only handles replicated pools.
  // 调用方须提供现存池，当前算法只接受复制池。
  const pg_pool_t* pool = get_pg_pool(pid);
  if (! pool->is_replicated()) {
    ldout(cct, 10) << __func__ << " skipping erasure pool "
               << get_pool_name(pid) << dendl;
    return -EINVAL;
  }

  // Info to be used in verify_upmap
  int pool_size = pool->get_size();
  int crush_rule = pool->get_crush_rule();

  // Get pgs by osd (map of osd -> pgs)
  // Get primaries by osd (map of osd -> primary)
  map<uint64_t,set<pg_t>> pgs_by_osd;
  map<uint64_t,set<pg_t>> prim_pgs_by_osd;
  map<uint64_t,set<pg_t>> acting_prims_by_osd;
  // 分别统计目标成员、目标主和实际主，为试算建立基线。
  pgs_by_osd = tmp_osd_map.get_pgs_by_osd(cct, pid, &prim_pgs_by_osd, &acting_prims_by_osd);

  // Construct information about the pgs and osds we will consider in new primary mappings,
  // as well as a map of all pgs and their original primary osds.
  map<pg_t,bool> prim_pgs_to_check;
  vector<uint64_t> osds_to_check;
  map<pg_t, uint64_t> orig_prims;
  // 以原有目标主分组登记要检查的 PG，并记住可撤回的初始选择。
  for (const auto & [osd, pgs] : prim_pgs_by_osd) {
    osds_to_check.push_back(osd);
    for (const auto & pg : pgs) {
      prim_pgs_to_check.insert({pg, false});
      orig_prims.insert({pg, osd});
    }
  }

  // calculate desired primary distribution for each osd
  map<uint64_t,float> desired_prim_dist;
  int rc = 0;
  // 先按策略算出每个候选设备应承担的主数量。
  rc = calc_desired_primary_distribution(cct, pid, osds_to_check, desired_prim_dist, rbp);
  // 目标分布无法计算时终止，不进入逐个换主的循环。
  if (rc < 0) {
    ldout(cct, 10) << __func__ << " Error in calculating desired primary distribution" << dendl;
    return -EINVAL;
  }
  map<uint64_t,float> prim_dist_scores;
  float actual;
  float desired;
  for (auto osd : osds_to_check) {
    actual = prim_pgs_by_osd[osd].size();
    desired = desired_prim_dist[osd];
    // 正数表示当前主过多，负数表示仍可承接主。
    prim_dist_scores[osd] = actual - desired;
    ldout(cct, 10) << __func__ << " desired distribution for osd." << osd << " " << desired << dendl;
  }

  // get read balance score before balancing
  float read_balance_score_before = 0.0;
  read_balance_info_t rb_info;
  // 保存调整前的分数，最终是否保留方案由整池评分决定。
  rc = tmp_osd_map.calc_read_balance_score(cct, pid, &rb_info);
  if (rc >= 0) {
    read_balance_score_before = rb_info.adjusted_score;
  }
  // 即使评分函数返回非负值，附带的错误说明也会阻止换主。
  if (rb_info.err_msg.length() > 0) {
    ldout(cct, 10) << __func__ << (rc < 0 ? " ERROR: " : " Warning: ") << rb_info.err_msg << dendl;
    return -EINVAL;
  }

  // get ready to swap pgs
  // 每轮重扫全部候选 PG，直到一整轮都没有交换。
  while (true) {
    int curr_num_changes = 0;
    vector<int> up_osds;
    vector<int> acting_osds;
    int up_primary, acting_primary;
    for (const auto & [pg, mapped] : prim_pgs_to_check) {
      // fill in the up, up primary, acting, and acting primary for the current PG
      // 从试算图重新读取 up，使前几轮写入的主覆盖参与选择。
      tmp_osd_map.pg_to_up_acting_osds(pg, &up_osds, &up_primary,
	  &acting_osds, &acting_primary);
      
      // find the OSD that would make the best swap based on its score
      // We start by first testing the OSD that is currently primary for the PG we are checking.
      // 以当前主为默认选择，只在已有目标成员之间转移主职责。
      uint64_t curr_best_osd = up_primary;
      float prim_score = prim_dist_scores[up_primary];
      for (auto potential_osd : up_osds) {
	float potential_score = prim_dist_scores[potential_osd];
	// 源须有盈余、目标须有缺口且允许做主，差值超过一才值得转移一个 PG。
	if ((prim_score > 0) && // taking 1 pg from the prim would not make its score worse
	    (potential_score < 0) && // adding 1 pg to the potential would not make its score worse
	    ((prim_score - potential_score) > 1) && // swapping a pg would not just keep the scores the same
	    (desired_prim_dist[potential_osd] > 0)) // the potential is not off limits (the primary affinity is above 0)
	{
	  // 继续遍历会覆盖上次候选，最终采用最后一个满足条件的成员。
	  curr_best_osd = potential_osd;
	}
      }

      // Make the swap only if:
      //    1. The swap is legal
      //    2. The balancer has chosen a new primary
      // 用当前池的规则核验候选，失败时维持原主。
      auto legal_swap = crush->verify_upmap(cct,
                                 crush_rule,
                                 pool_size,
                                 {(int)curr_best_osd});
      // 通过校验且确实换主时才更新两端的偏差。
      if (legal_swap >= 0 &&
	  ((int)curr_best_osd != up_primary)) {
	// Update prim_dist_scores
	prim_dist_scores[curr_best_osd] += 1;
	prim_dist_scores[up_primary] -= 1;

	// Update the mappings
	// 立即更新试算图，让后续轮次能看到这次选择。
	tmp_osd_map.pg_upmap_primaries[pg] = curr_best_osd;
	// 选回基线主时撤销待提交的新增覆盖，试算图仍保留刚写入的选择。
	if (curr_best_osd == orig_prims[pg]) {
          pending_inc->new_pg_upmap_primary.erase(pg);
          prim_pgs_to_check[pg] = false;
	} else {
	  // 与原主不同则按 PG 覆写待提交选择，多次换主只保留最终值。
	  pending_inc->new_pg_upmap_primary[pg] = curr_best_osd;
          prim_pgs_to_check[pg] = true; // mark that this pg changed mappings
	}

	curr_num_changes++;
      }
      ldout(cct, 20) << __func__ << " curr_num_changes: " << curr_num_changes << dendl;
    }
    // If there are no changes after one pass through the pgs, then no further optimizations can be made.
    // 没有交换说明当前候选已经无法继续改善局部偏差。
    if (curr_num_changes == 0) {
      ldout(cct, 20) << __func__ << " curr_num_changes is 0; no further optimizations can be made." << dendl;
      break;
    }
  }

  // get read balance score after balancing
  float read_balance_score_after = 0.0;
  // 重新计算整个试算池的读均衡分数。
  rc = tmp_osd_map.calc_read_balance_score(cct, pid, &rb_info);
  if (rc >= 0) {
    read_balance_score_after = rb_info.adjusted_score;
  }
  // 评分报告错误时直接返回，之前写入的试算项不会在此分支清除。
  if (rb_info.err_msg.length() > 0) {
    ldout(cct, 10) << __func__ << (rc < 0 ? " ERROR: " : " Warning: ") << rb_info.err_msg << dendl;
    return -EINVAL;
  }

  // Tally total number of changes
  int num_changes = 0;
  // 只有分数严格降低才统计最终仍换主的 PG 数。
  if (read_balance_score_after < read_balance_score_before) {
    for (auto [pg, mapped] : prim_pgs_to_check) {
      if (mapped) {
        num_changes++;
      }
    }
  } else { // clear out any mappings that were made since the score didn't improve
    // 持平或变差时撤销新增项，试算图本身没有在这里复原。
    for (auto [pg, mapped] : prim_pgs_to_check) {
      if (mapped) {
	pending_inc->new_pg_upmap_primary.erase(pg);
      }
    }
  }

  ldout(cct, 10) << __func__ << " num_changes " << num_changes << dendl;
  return num_changes;
}

// 按池撤销当前目标主索引能枚举到的 PG 主覆盖。
void OSDMap::rm_all_upmap_prims(
  CephContext *cct,
  OSDMap::Incremental *pending_inc,
  uint64_t pid) const
{
  map<uint64_t,set<pg_t>> prim_pgs_by_osd;
  // 先按主设备反查该池的 PG，再逐项处理待提交和已有覆盖。
  get_pgs_by_osd(cct, pid, &prim_pgs_by_osd);
  for (auto &[_, pgs] : prim_pgs_by_osd) {
    for (auto &pg : pgs) {
      // 本轮尚未生效的覆盖可直接取消。
      if (pending_inc->new_pg_upmap_primary.contains(pg)) {
        ldout(cct, 30) << __func__ << " Removing pending pg_upmap_prim for pg " << pg << dendl;
        pending_inc->new_pg_upmap_primary.erase(pg);
      }
      // 已存在的覆盖必须发出撤销记录。
      if (pg_upmap_primaries.contains(pg)) {
        ldout(cct, 30) << __func__ << " Removing pg_upmap_prim for pg " << pg << dendl;
        pending_inc->old_pg_upmap_primary.insert(pg);
      }
    }
  }
}

// 遍历当前图中已生效的主覆盖，生成跨池撤销增量。
void OSDMap::rm_all_upmap_prims(
  CephContext *cct,
  OSDMap::Incremental *pending_inc) const
{
  for (const auto& [pg, _] : pg_upmap_primaries) {
    // 同键若有待提交替换也要移除，避免与删除操作并存。
    if (pending_inc->new_pg_upmap_primary.contains(pg)) {
        ldout(cct, 30) << __func__ << "Removing pending pg_upmap_prim for pg " << pg << dendl;
        pending_inc->new_pg_upmap_primary.erase(pg);
      }
    ldout(cct, 30) << __func__ << "Removing pg_upmap_prim for pg " << pg << dendl;
    pending_inc->old_pg_upmap_primary.insert(pg);
  }
}

// 按策略选择目标主数量的估算方式。
int OSDMap::calc_desired_primary_distribution(
  CephContext *cct,
  int64_t pid,
  const vector<uint64_t> &osds,
  map<uint64_t, float>& desired_primary_distribution,
  const std::optional<rb_policy>& rbp) const
{
  rb_policy policy;
  // 调用方没有指定时采用按副本数和亲和力分配的简单策略。
  if (rbp) {
    policy = rbp.value();
  }
  else {
    //TODO: Change this to support policy parameters in the future
    policy = RB_SIMPLE;
  }

  switch (policy) {
    case RB_SIMPLE:
      return calc_desired_primary_distribution_simple(cct, pid, osds, desired_primary_distribution);
    // 容量优化策略按读写比例估算主与从副本的负载差。
    case RB_OSDSIZEOPT:
      return calc_desired_primary_distribution_osdsize_opt(cct, pid, osds, desired_primary_distribution);
    // 未识别的策略不能默默套用默认算法。
    default:
      ldout(cct, 10) << __func__ << " invalid read balance policy" << int(policy) << dendl;
      return -EINVAL;
  }

}

// 用本盘承载的 PG 数与主亲和力估算目标主数量。
int OSDMap::calc_desired_primary_distribution_simple(
  CephContext *cct,
  int64_t pid,
  const vector<uint64_t> &osds,
  map<uint64_t, float>& desired_primary_distribution) const
{
  // will return a perfect distribution of floats
  // without calculating the floor of each value
  //
  // This function only handles replicated pools.
  const pg_pool_t* pool = get_pg_pool(pid);
  // 该估算假设每个复制组有一个主，不能直接用于纠删码池。
  if (pool->is_replicated()) {
    ldout(cct, 20) << __func__ << " calculating simple distribution for replicated pool "
                   << get_pool_name(pid) << dendl;
    uint64_t replica_count = pool->get_size();
    // 副本数是计算初始份额的分母，不能为零。
    if (replica_count == 0) {
      ldout(cct, 10) << __func__ << " pool " << get_pool_name(pid)
                     << " has size 0 - can't calculate primary distribution" << dendl;
      return -EINVAL;
    }
    
    map<uint64_t,set<pg_t>> pgs_by_osd;
    // 从当前 up 成员反查各盘实际承载的 PG。
    pgs_by_osd = get_pgs_by_osd(cct, pid);

    // First calculate the distribution using primary affinity and tally up the sum
    auto distribution_sum = 0.0;
    for (const auto & osd : osds) {
      // 先等分每个 PG 的主职责，再按设备亲和力缩放。
      float osd_primary_count = ((float)pgs_by_osd[osd].size() / (float)replica_count) * get_primary_affinityf(osd);
      desired_primary_distribution.insert({osd, osd_primary_count});
      distribution_sum += osd_primary_count;
    }
    // 总份额非正时无法归一化到全池 PG 数。
    if (distribution_sum <= 0) {
      ldout(cct, 10) << __func__ << " Unable to calculate primary distribution, likely because primary affinity is"
	                    << " set to 0 on all OSDs." << dendl;
      return -EINVAL;
    }

    // Then, stretch the value (necessary when primary affinity is smaller than 1)
    // 用每个 PG 恰有一个主的约束求共同缩放系数。
    double factor = (double)pool->get_pg_num() / distribution_sum;
    double distribution_sum_desired = 0.0;

    // factor is mathematically >= 1.0 (distribution_sum <= pg_num), but
    // float rounding of the per-OSD terms can push distribution_sum a
    // fraction above pg_num. Tolerate that noise and clamp to 1.0; anything
    // further below 1.0 means the distribution is inconsistent with the
    // pool, so log it and skip the pool rather than abort the caller.
    // 系数明显小于一说明初始份额超过了应有的主总量。
    if (factor < 1.0 - 1e-6) {
      ldout(cct, 10) << __func__ << " pool " << get_pool_name(pid)
                     << " desired primary distribution sum " << distribution_sum
                     << " exceeds pg_num " << pool->get_pg_num()
                     << " (factor " << factor << ") - skipping" << dendl;
      return -EINVAL;
    }
    // 仅允许浮点舍入造成的微小偏差，并将系数下限钳到一。
    factor = std::max(factor, 1.0);
    for (auto & [osd, osd_primary_count] : desired_primary_distribution) {
      // 保留小数目标供后续按偏差挑选设备，不逐盘取整。
      double scaled = (double)osd_primary_count * factor;
      osd_primary_count = (float)scaled;
      distribution_sum_desired += scaled;
    }
    // the stretched distribution sums back to pg_num by construction; verify
    // with a double accumulator and a tolerance that scales with pg_num, so
    // per-element float rounding cannot fail the check on large pools. If it
    // still fails, skip the pool instead of aborting.
    // 用绝对和相对容差中较大者检查归一化后的主总数。
    double tolerance = std::max(0.01, (double)pool->get_pg_num() * 1e-4);
    if (fabs(distribution_sum_desired - pool->get_pg_num()) >= tolerance) {
      ldout(cct, 10) << __func__ << " pool " << get_pool_name(pid)
                     << " stretched primary distribution sums to "
                     << distribution_sum_desired << ", expected pg_num "
                     << pool->get_pg_num() << " (tolerance " << tolerance
                     << ") - skipping" << dendl;
      return -EINVAL;
    }
  } else {
    ldout(cct, 10) << __func__ <<" skipping erasure pool "
                   << get_pool_name(pid) << dendl;
    return -EINVAL;
  }

  return 0;
}

//
// For read balancing with different osd sizes - calculate the desired number of primaries
// per OSD for a given pool with constraints (forced*) that are set by previous
// assignments.
//
// 在已固定部分主从角色后，求达到设备负载预算还需多少主。
float OSDMap::calc_desired_prims_for_osdsizeopt(int npgs, int forced_primaries,
                                                int forced_secondaries, int iops_per_osd,
                                                int write_ratio) const {
  // 以主承担一百份负载为基准，从副本只承担写入部分。
  int forced_iops_per_pg = forced_primaries * 100 + forced_secondaries * write_ratio;
  int pgs_left = npgs - forced_primaries - forced_secondaries;
  int iops_left = iops_per_osd - forced_iops_per_pg;
  // 无剩余 PG 或没有读流量时，换主不能再分摊读负载。
  if (pgs_left <= 0 || write_ratio >= 100)
    return float(forced_primaries);   // write_ratio 100 (no reads) - nothing to balance
  else
    // 先扣掉剩余副本必担的写负载，再按每次升主增加的读负载折算。
    return float(forced_primaries) + float(iops_left - pgs_left * write_ratio) / float(100 - write_ratio);
}

// 按读写比例逐步固定无法达到平均负载的设备，再分配剩余主。
int OSDMap::calc_desired_primary_distribution_osdsize_opt(
  CephContext *cct,
  int64_t pid,
  const vector<uint64_t> &osds,
  map<uint64_t, float>& desired_primary_distribution) const
{
  const pg_pool_t* pool = get_pg_pool(pid);
  // 只有多副本复制池才有通过换主转移读负载的空间。
  if (!pool->is_replicated()) {   // read balancing works only for replicated pools
    ldout(cct, 10) << __func__ <<" skipping erasure pool "
                   << get_pool_name(pid) << dendl;
    return -EINVAL;
  } else if (pool->get_size() <= 1) {
    ldout(cct, 10) << __func__ << " skipping replicated pool "
                   << get_pool_name(pid) <<  " with a single replica" << dendl;
    return -EINVAL;
  } else {
    int replica_count = pool->get_size();
    int pg_num = pool->get_pg_num();
    map<uint64_t,set<pg_t>> pgs_by_osd;
    // 先核对所有设备承载的副本总量。
    pgs_by_osd = get_pgs_by_osd(cct, pid);
    int sum_pgs = 0;
    for (auto& [_, pgs] : pgs_by_osd) {
      sum_pgs += pgs.size();
    }
    // 副本缺失时理论负载与实际成员不符，停止估算。
    if (sum_pgs != pg_num * replica_count) {
      ldout(cct, 10) << __func__ << " Some of the PGs for pool '"
                     << get_pool_name(pid) << "' don't have" << replica_count << " replicas "
                     << "- can't perform osd-size-optimized read balancing " << dendl;
      return -EINVAL;
    }
    ldout(cct, 20) << __func__ << " calculating OSD size optimized primary distribution for replicated pool "
                   << get_pool_name(pid) << dendl;

    int64_t read_ratio = 0;
    {
      // new scope since it is not allowed to use def_read_ratio after std::move
      uint64_t def_read_ratio = cct->_conf.get_val<uint64_t>("osd_pool_default_read_ratio");
      // 池内读比例优先，未配置则取集群默认百分比。
      read_ratio = pool->opts.value_or<int64_t>(pool_opts_t::key_t::READ_RATIO, std::move(def_read_ratio));
    }
    // 读比例必须大于零且不超过百分之百。
    if (read_ratio <= 0 || read_ratio > 100) {
      ldout(cct, 10) << __func__ << " pool '" << get_pool_name(pid)
                     << "' has invalid read_ratio " << read_ratio
                     << " - can't perform osd-size-optimized read balancing" << dendl;
      return -EINVAL;
    }
    int write_ratio = 100 - read_ratio;
    ldout(cct, 30) << __func__ << " Pool: " << pid << " read ratio: " << read_ratio << " write ratio: " << write_ratio << dendl;
    int num_osds = osds.size();
    // PG 大小可能不均时只给出提示，仍按等量负载继续计算。
    if (pg_num != int((pool->get_pgp_num_mask() + 1))) {
      // TODO: handle pgs with different sizes
      //pool_t op:  unsigned get_pg_num_divisor(pg_t pgid) const;
      ldout(cct, 10) << __func__ << " number of PGs for pool '"
                     << get_pool_name(pid) << "' is not a power of 2 "
                     << "- read balance calculation is not optinmal" << dendl;
    }

    // 完成标记按输入列表位置索引，已指定主的 PG 另用集合去重。
    vector<bool> osds_set(num_osds, false);
    int osd_set_count = 0;
    set<pg_t> pgs_used;
    int osds_left = num_osds;
    // 每组总负载由一份完整主负载和其余副本的写负载组成。
    int iops_left = pg_num * (100 + ((replica_count - 1) * write_ratio));
    int primaries_left = pg_num;
    bool cont = true;
    int iops_per_osd;

    // first loop - mark OSDs in which all PGs should be primary (very small one, if exist)
    // for OSDs selected in this loop we "force" the primary to be on these OSDs so that there
    // is only little freedom to the balancer (in cases where one PG is mapped to more than 1 of these OSDs).
    //
    // 第一阶段寻找即使尽量担任主也达不到均值的设备。
    while (cont) {
      cont = false;
      // 可分配设备、负载或主名额用尽时结束本阶段。
      if (osds_left <= 0 || iops_left <= 0 || primaries_left <= 0)
        break;    // We are done here
      // 每轮按剩余设备数重算整数平均负载。
      iops_per_osd = iops_left / osds_left;
      int p_pgs;

      for (int i = 0 ; i < num_osds ; i++) {
        int npgs = pgs_by_osd[osds[i]].size();
        p_pgs = npgs;
        // 已固定设备不参与后续分配。
        if (osds_set[i])
          continue;   // We are already done with this OSD
        // 已在其他设备上固定主的 PG 在本盘只能按从副本计费。
        for (auto &p : pgs_by_osd[osds[i]]) {
          if (pgs_used.contains(p))
            p_pgs--;   // We already force primary on this pg
        }
        int osd_max_io_load = p_pgs * 100 + ((npgs - p_pgs) * write_ratio);
        //
        // Check if for this OSD we can mark all non-set PGs to primaries
        //
        // 最大负载仍不足时把所有可选主名额分给这台设备。
        if (osd_max_io_load < iops_per_osd) {
          osds_set[i] = true;
          osd_set_count++;
          desired_primary_distribution.insert({osds[i], float(p_pgs)});
          // 同步扣除负载、设备数和主名额，下一轮据此重算均值。
          iops_left -= osd_max_io_load;
          osds_left--;
          primaries_left -= p_pgs;
          cont = true;
          // 登记这些 PG 已有主，不能在其他设备重复分配。
          for (auto &p : pgs_by_osd[osds[i]]) {
            // Doesn't matter that we count some PGs twice - if we are here all
            // PGs of this OSD are already forced to choose a primary
            if (!pgs_used.contains(p))
              pgs_used.insert(p);
          }
          if (osd_set_count == num_osds) {
            break;    // We are done here
          }
        }
      }
    }
    ldout(cct, 30) << __func__ << " read-balancer: All primaries OSDs for pool '"
                   << get_pool_name(pid) << "': " << osds_set << dendl;
    ldout(cct, 30) << __func__ << " read-balancer: PGs with primaries fixes " << pgs_used << dendl;
    //
    // Second loop - mark all OSDs which should have no primaries (if any) - these
    // are the large OSDs which will make the disk fully loaded only with write operations
    //
    cont = true;
    // 第二阶段记录每个未定主 PG 已经被固定为从的副本数。
    map <pg_t, int> wo_pgs;  // count PGs which are not yet marked as primaries
    while (cont) {
      cont = false;
      if (osds_left <= 0 || iops_left <= 0 || primaries_left <= 0)
        break;    // We are done here
      // 对剩余设备重新求均值，找出最低负载也超出均值的设备。
      iops_per_osd = iops_left / osds_left;
      int p_pgs;

      for (int i = 0 ; i < num_osds; i++) {
        int npgs = pgs_by_osd[osds[i]].size();
        p_pgs = 0;
        if (osds_set[i])
          continue;   // We are already done with this OSD
        // Check minimal load on this device - all the pgs are secondary but those
        // which are already marked asecondaries (size - 1) times.
        for (auto &p : pgs_by_osd[osds[i]]) {
          // 已指定主的 PG 不再参与强制选主判断。
          if (!pgs_used.contains(p)) {   // no mark for the primary of this PG yet
            // so we count that no more than (size - 1) PGs are marked as secondaries
            if (wo_pgs.contains(p)) {
              // 其他副本都已固定为从时，只能由当前设备承担主。
              if (wo_pgs[p] >= (replica_count - 1)) {
                // the >= instead of == will allow us to later increase the number of wo_pgs[p] without
                // knowing which PGs secondaries and which are primaries
                p_pgs++;   // We force primary on this pg since all other OSDs in this PG are secondaries
              }
            }
          }
        }
        int osd_min_io_load = p_pgs * 100 + (npgs - p_pgs) * write_ratio;
        // 最低负载仍超标时，只分配不得不承担的主。
        if (osd_min_io_load > iops_per_osd) {
          osds_set[i] = true;
          osd_set_count++;
          desired_primary_distribution.insert({osds[i], float(p_pgs)});
          //iops_left -= iops_per_osd;  //TODO: consider replaceing with -= osd_min_io_load
          // 扣除固定部分后重新计算余量，继续传播角色限制。
          iops_left -= osd_min_io_load;
          osds_left--;
          primaries_left -= p_pgs;
          cont = true;
          // 对未在第一阶段定主的 PG 累加已处理的副本数。
          for (auto &p : pgs_by_osd[osds[i]]) {
            if (!pgs_used.contains(p)) {
              if (wo_pgs.contains(p)) {
                wo_pgs[p]++;
              } else {
                wo_pgs.insert({p, 1});
              }
            }
          }
          if (osds_left == 0) {
            break;    // We are done here
          }
        }
      }
    }
    ldout(cct, 30) << __func__ << " read-balancer: OSDs with all primaries or no primaries '"
                   << get_pool_name(pid) << "': " << osds_set << dendl;
    ldout(cct, 30) << __func__ << " read-balancer: wo_pgs " << wo_pgs << dendl;

    //TODO: should we iterate over the above 2 loops or one iteration is enough? ^^
    //
    // Now split the rest of the primaries between the remaining OSDs (if any) based on the
    // number of PGs mapped to them
    //
    // 还有未固定设备时用剩余负载计算最后一轮平均值。
    if (osds_left > 0) {
      iops_per_osd = iops_left / osds_left;

      ldout(cct, 30) << __func__
                    << " read-balancer: primaries_left [" << primaries_left
                    << "] osds_left [" << osds_left
                    << "] iops_left [" << iops_left
                    << "] iops_per_osd [" << iops_per_osd << "]" << dendl;

      for (int i = 0 ; i < num_osds ; i++) {
        // 跳过前两阶段已经给出目标数量的设备。
        if (desired_primary_distribution.contains(osds[i]))
          continue;   // We are already done with this OSD
        int npgs = pgs_by_osd[osds[i]].size();
        int forced_primaries = 0;
        int forced_secondaries = 0;
        for (auto &p : pgs_by_osd[osds[i]]) {
          // 已经定主的 PG 强制为从，其余副本都被排除的 PG 强制为主。
          if (pgs_used.contains(p)) {
            forced_secondaries++;
          } else if (wo_pgs.contains(p) && wo_pgs[p] >= (replica_count - 1)) {
            forced_primaries++;
          }
        }
        // 由固定角色消耗和剩余预算求出可带小数的主数量目标。
        float nprims = calc_desired_prims_for_osdsizeopt(npgs, forced_primaries, forced_secondaries, iops_per_osd, write_ratio);
        desired_primary_distribution.insert({osds[i], nprims});
      }
    }
  }

  ldout(cct, 30) << __func__ << " read-balancer: desired_primary_distribution: "
                 << desired_primary_distribution << dendl;

  return 0;

}
// 在地图副本上迭代试算成员替换，把接受的变更累计到调用方增量。
int OSDMap::calc_pg_upmaps(
  CephContext *cct,
  uint32_t max_deviation,
  int max,
  const set<int64_t>& only_pools,
  OSDMap::Incremental *pending_inc,
  std::random_device::result_type *p_seed)
{
  ldout(cct, 10) << __func__ << " pools " << only_pools << dendl;
  OSDMap tmp_osd_map;
  // Can't be less than 1 pg
  // 偏差按 PG 位置个数衡量，最小容许值为一。
  if (max_deviation < 1)
    max_deviation = 1;
  // 试算图承接已接受的覆盖，原图继续作为基准。
  tmp_osd_map.deepish_copy_from(*this);
  int num_changed = 0;
  map<int,set<pg_t>> pgs_by_osd;
  int total_pgs = 0;
  float osd_weight_total = 0;
  map<int,float> osd_weight;

  // 没有迭代预算时不产生变更。
  if (max <= 0) {
    lderr(cct) << __func__ << " abort due to max <= 0" << dendl;
    return 0;
  }

  // 汇总指定池的设备权重、期望位置总量和当前成员分布。
  osd_weight_total = build_pool_pgs_info(cct, only_pools, tmp_osd_map, 
                                         total_pgs, pgs_by_osd, osd_weight);
  // 没有可用权重时无法计算单位权重的目标数。
  if (osd_weight_total == 0) {
    lderr(cct) << __func__ << " abort due to osd_weight_total == 0" << dendl;
    return 0;
  }

  // 每单位有效权重承担的副本位置数作为统一基线。
  float pgs_per_weight = total_pgs / osd_weight_total;
  ldout(cct, 10) << " osd_weight_total " << osd_weight_total << dendl;
  ldout(cct, 10) << " pgs_per_weight " << pgs_per_weight << dendl;

  double bal_score = 0; // how balanced the pgs are. 0 is perfect.
  map<int,float> osd_deviation;       // osd, deviation(pgs)
  multimap<float,int> deviation_osd;  // deviation(pgs), osd
  // 同时求出最大绝对偏差和全局评分，前者决定是否需要搜索。
  float cur_max_deviation = calc_deviations(cct, pgs_by_osd, osd_weight, pgs_per_weight,
				      	    osd_deviation, deviation_osd, bal_score);

  ldout(cct, 10) << " bal_score " << bal_score << " max_deviation " << cur_max_deviation << dendl;
  // 所有设备都在容差内时直接返回零。
  if (cur_max_deviation <= max_deviation) {
    ldout(cct, 10) << __func__ << " distribution is almost perfect"
                   << dendl;
    return 0;
  }

  bool skip_overfull = false;
  // 激进模式允许失败后改试其他候选，快速选项只在此模式下生效。
  auto aggressive =
    cct->_conf.get_val<bool>("osd_calc_pg_upmaps_aggressively");
  auto fast_aggressive = aggressive &&
    cct->_conf.get_val<bool>("osd_calc_pg_upmaps_aggressively_fast");
  // 本地回退次数限制同一轮内尝试其他 PG 的次数。
  auto local_fallback_retries =
    cct->_conf.get_val<uint64_t>("osd_calc_pg_upmaps_local_fallback_retries");
    
  // 每进入一轮消耗一次预算，轮内重试走下面的标签。
  while (max--) {
    ldout(cct, 30) << "Top of loop #" << max+1 << dendl;
    // build overfull and underfull
    set<int> overfull;
    set<int> more_overfull;
    bool using_more_overfull = false;
    vector<int> underfull;
    vector<int> more_underfull;
    // 根据当前偏差重新划分超额、缺额及未超阈值的备选设备。
    fill_overfull_underfull(cct, deviation_osd, max_deviation, 
    			    overfull, more_overfull,
			    underfull, more_underfull);

    // 两端都没有越界设备时搜索结束。
    if (underfull.empty() && overfull.empty()) {
      ldout(cct, 20) << __func__ << " failed to build overfull and underfull" << dendl;
      break;
    }
    // 只有缺额端越界时也允许从轻微超额的设备迁出。
    if (overfull.empty() && !underfull.empty()) {
      ldout(cct, 20) << __func__ << " Using more_overfull since we still have underfull" << dendl;
      overfull = more_overfull;
      using_more_overfull = true;
    }

    ldout(cct, 10) << " overfull " << overfull
                   << " underfull " << underfull
                   << dendl;
    // 本轮排除集跨局部重试保留，下一轮重新建立。
    set<pg_t> to_skip;
    uint64_t local_fallback_retried = 0;

    // Used to prevent some of the unsuccessful loop iterations (save runtime)
    // If we can't find a change per OSD we skip further iterations for this OSD
    uint n_changes = 0, prev_n_changes = 0;
    set<int> osd_to_skip;

  retry:

    // 每次重试都丢弃未接受的增删列表和模拟成员变化。
    set<pg_t> to_unmap;
    map<pg_t, mempool::osdmap::vector<pair<int32_t,int32_t>>> to_upmap;
    auto temp_pgs_by_osd = pgs_by_osd;
    // always start with fullest, break if we find any changes to make
    // 从正偏差最大的设备开始尝试移出 PG。
    for (auto p = deviation_osd.rbegin(); p != deviation_osd.rend(); ++p) {
      // 切换到缺额优先且确有缺额时跳过迁出搜索。
      if (skip_overfull && !underfull.empty()) {
        ldout(cct, 10) << " skipping overfull " << dendl;
        break; // fall through to check underfull
      }
      int osd = p->second;
      float deviation = p->first;
      // 快速模式跳过本轮已无可用调整的设备。
      if (fast_aggressive && osd_to_skip.count(osd)) {
	ldout(cct, 20) << " Fast aggressive mode: skipping osd " << osd 
	               << " osd_to_skip size = " << osd_to_skip.size() << dendl;
	continue;
      }

      // 进入负偏差区间后，后续设备都不适合作为超额源。
      if (deviation < 0) {
        ldout(cct, 10) << " hitting underfull osds now"
                       << " when trying to remap overfull osds"
                       << dendl;
        break;
      }
      float target = osd_weight[osd] * pgs_per_weight;
      ldout(cct, 10) << " Overfull search osd." << osd
                       << " target " << target
                       << " deviation " << deviation
		       << dendl;
      ceph_assert(target > 0);
      // 未启用轻微超额备选时，到达容差内即可停止向下搜索。
      if (!using_more_overfull && deviation <= max_deviation) {
	ldout(cct, 10) << " osd." << osd
                       << " target " << target
                       << " deviation " << deviation
                       << " < max deviation " << max_deviation
                       << dendl;
	break;
      }

      vector<pg_t> pgs;
      pgs.reserve(pgs_by_osd[osd].size());
      // 收集源设备上的 PG，排除本轮已试过且评分变差的候选。
      for (auto& pg : pgs_by_osd[osd]) {
        if (to_skip.count(pg))
          continue;
        pgs.push_back(pg);
      }
      // 激进模式打乱尝试顺序，降低固定遍历顺序的影响。
      if (aggressive) {
        // shuffle PG list so they all get equal (in)attention
        std::shuffle(pgs.begin(), pgs.end(), get_random_engine(cct, p_seed));
      }
      // look for remaps we can un-remap
      // 优先撤销原先迁入这台设备的替换，找到方案就直接试算评分。
      if (try_drop_remap_overfull(cct, pgs, tmp_osd_map, osd,
				  temp_pgs_by_osd, to_unmap, to_upmap, osd_deviation))
	goto test_change;

      // try upmap
      for (auto pg : pgs) {
        auto temp_it = tmp_osd_map.pg_upmap.find(pg);
        // 已有整组指定的 PG 不在这里追加逐项替换。
        if (temp_it != tmp_osd_map.pg_upmap.end()) {
          // leave pg_upmap alone
          // it must be specified by admin since balancer does not
          // support pg_upmap yet
	  ldout(cct, 10) << " " << pg << " already has pg_upmap "
                         << temp_it->second << ", skipping"
                         << dendl;
	  continue;
	}
        auto pg_pool_size = tmp_osd_map.get_pg_pool_size(pg);
        mempool::osdmap::vector<pair<int32_t,int32_t>> new_upmap_items;
        set<int> existing;
        auto it = tmp_osd_map.pg_upmap_items.find(pg);
        // 有旧替换时先核对剩余位置并收集已使用的两端编号。
        if (it != tmp_osd_map.pg_upmap_items.end()) {
	  auto& um_items = it->second;
          // 替换对数达到池宽度时不再追加。
          if (um_items.size() >= (size_t)pg_pool_size) {
            ldout(cct, 10) << " " << pg << " already has full-size pg_upmap_items "
                           << um_items << ", skipping"
                           << dendl;
            continue;
          } else {
            ldout(cct, 10) << " " << pg << " already has pg_upmap_items "
                           << um_items
                           << dendl;
            // 保留旧列表，新增的替换不得复用其源或目标。
            new_upmap_items = um_items;
            // build existing too (for dedup)
            for (auto [um_from, um_to] : um_items) {
              existing.insert(um_from);
              existing.insert(um_to);
            }
	  }
          // fall through
          // to see if we can append more remapping pairs
	}
	ldout(cct, 10) << " trying " << pg << dendl;
        vector<int> raw, orig, out;
        // 以已有覆盖生效后的向量作为本次调整起点。
        tmp_osd_map.pg_to_raw_upmap(pg, &raw, &orig); // including existing upmaps too
	// 让规则尝试给出新的合法放置，没有变化就换下一个 PG。
	if (!try_pg_upmap(cct, pg, overfull, underfull, more_underfull, &orig, &out)) {
	  continue;
	}
	ldout(cct, 10) << " " << pg << " " << orig << " -> " << out << dendl;
	// 逐项替换不能改变向量宽度。
	if (orig.size() != out.size()) {
	  continue;
	}
	ceph_assert(orig != out);
	// 在候选差异中选取源端正偏差最大的未用位置。
	int pos = find_best_remap(cct, orig, out, existing, osd_deviation);
	if (pos != -1) {
          // append new remapping pairs slowly
          // This way we can make sure that each tiny change will
          // definitely make distribution of PGs converging to
          // the perfect status.
	  // 只加入一对替换，先在临时反向索引上模拟其效果。
	  add_remap_pair(cct, orig[pos], out[pos], pg, (size_t)pg_pool_size, 
	  		 osd, existing, temp_pgs_by_osd,
			 new_upmap_items, to_upmap);
          goto test_change;
	}
      }
      if (fast_aggressive) {
	// 快速模式记下没有产生变化的源，局部重试可跳过它。
	if (prev_n_changes == n_changes) {  // no changes for prev OSD
		osd_to_skip.insert(osd);
	}
	else {
		prev_n_changes = n_changes;
	}
      }

    }

    // 到这里迁出方向没有找到方案，待试变更应仍为空。
    ceph_assert(!(to_unmap.size() || to_upmap.size()));
    ldout(cct, 10) << " failed to find any changes for overfull osds"
                   << dendl;
    {
      // 按旧替换的源设备反查可通过撤销迁出而补回的 PG。
      const auto candidates_by_osd = build_candidates_by_osd(
        cct, tmp_osd_map, to_skip, only_pools, aggressive, p_seed);
      // 从缺额最大的设备开始，越过优先缺额集合就停止。
      for (auto& [deviation, osd] : deviation_osd) {
        if (std::find(underfull.begin(), underfull.end(), osd) ==
                      underfull.end())
          break;
        float target = osd_weight[osd] * pgs_per_weight;
        ceph_assert(target > 0);
        // 偏差绝对值不足阈值时不再尝试撤销。
        if (fabsf(deviation) < max_deviation) {
          // respect max_deviation too
          ldout(cct, 10) << " osd." << osd
                         << " target " << target
                         << " deviation " << deviation
                         << " -> absolute " << fabsf(deviation)
                         << " < max " << max_deviation
                         << dendl;
          break;
        }
        // look for remaps we can un-remap
        auto candidates = candidates_by_osd.find(osd);
        // 找到从该盘迁走的记录时，尝试恢复原成员并统一评分。
        if (candidates != candidates_by_osd.end() &&
            try_drop_remap_underfull(cct, candidates->second, osd,
                                     temp_pgs_by_osd, to_unmap, to_upmap)) {
	  goto test_change;
        }
      }
    }

    ceph_assert(!(to_unmap.size() || to_upmap.size()));
    ldout(cct, 10) << " failed to find any changes for underfull osds"
                   << dendl;
    // 普通模式无候选即结束，激进模式检查过两个方向后也停止。
    if (!aggressive) {
      ldout(cct, 10) << " break due to aggressive mode not enabled" << dendl;
      break;
    } else if (!skip_overfull) {
      // safe to quit because below here we know
      // we've done checking both overfull and underfull osds..
      ldout(cct, 10) << " break due to not being able to find any"
                     << " further optimizations"
                     << dendl;
      break;
    }
    // restart with fullest and do exhaustive searching
    // 本轮仅搜过缺额端时，下轮恢复从超额端开始。
    skip_overfull = false;
    continue;

  test_change:

    // test change, apply if change is good
    // 两条搜索路径汇合时必须至少有一项候选变更。
    ceph_assert(to_unmap.size() || to_upmap.size());
    double new_bal_score = 0;
    map<int,float> temp_osd_deviation;
    multimap<float,int> temp_deviation_osd;
    // 只对模拟分布重算偏差和评分，尚未改写待提交增量。
    float cur_max_deviation = calc_deviations(cct, temp_pgs_by_osd, osd_weight,
    					      pgs_per_weight, temp_osd_deviation,
					      temp_deviation_osd, new_bal_score);
    // log the delta too: the totals are printed with the stream's default
    // precision, so a small but real improvement is invisible in them
    ldout(cct, 10) << " bal_score " << bal_score << " -> " << new_bal_score
                   << " (delta " << new_bal_score - bal_score << ")" << dendl;
    // reject the change if it makes things worse
    // 分数增加表示分布变差，普通模式就此停止。
    if (new_bal_score > bal_score) {
      if (!aggressive) {
        ldout(cct, 10) << " break because bal_score is not decreasing"
                       << " and aggressive mode is not enabled"
                       << dendl;
        break;
      }
      local_fallback_retried++;
      // 达到局部重试上限时切换搜索方向并消耗下一轮预算。
      if (local_fallback_retried >= local_fallback_retries) {
        // does not make progress
        // flip *skip_overfull* so both overfull and underfull
        // get equal (in)attention
        skip_overfull = !skip_overfull;
        ldout(cct, 10) << " hit local_fallback_retries "
                       << local_fallback_retries
                       << dendl;
        continue;
      }
      // 否则记录本次未通过的 PG，避免原样重复尝试。
      for (auto& i : to_unmap)
        to_skip.insert(i);
      for (auto& i : to_upmap)
        to_skip.insert(i.first);
      ldout(cct, 20) << " local_fallback_retried " << local_fallback_retried
                     << " to_skip " << to_skip
                     << dendl;
      // 从上次接受的分布重新试算，保留本轮排除集和重试计数，不再扣减外层预算。
      goto retry;
    }

    // ready to go
    // 允许评分持平，接受后同时切换分布和两种偏差索引。
    ceph_assert(new_bal_score <= bal_score);
    bal_score = new_bal_score;
    pgs_by_osd = temp_pgs_by_osd;
    osd_deviation = temp_osd_deviation;
    deviation_osd = temp_deviation_osd;
    n_changes++;


    // 只更新试算图和待提交增量，后续轮次能看到变更，当前路由图仍保持原样。
    num_changed += pack_upmap_results(cct, to_unmap, to_upmap, tmp_osd_map, pending_inc);

    ldout(cct, 10) << " bal_score " << bal_score << " max_deviation " << cur_max_deviation << dendl;
    // 最大偏差已在容差内时不再耗用剩余轮次。
    if (cur_max_deviation <= max_deviation) {
      ldout(cct, 10) << __func__ << " Optimization plan is almost perfect"
                     << dendl;
      break;
    }
  }
  ldout(cct, 10) << " num_changed = " << num_changed << dendl;
  // 返回累计接受的变更项数，同一个 PG 跨轮可能重复计数。
  return num_changed;
}

// 按设备反查池内目标 PG，可同时建立 up 主与 acting 主两份索引。
map<uint64_t,set<pg_t>> OSDMap::get_pgs_by_osd(
    CephContext *cct,
    int64_t pid,
    map<uint64_t, set<pg_t>> *p_primaries_by_osd,
    map<uint64_t, set<pg_t>> *p_acting_primaries_by_osd) const
{
  // Set up map to return
  map<uint64_t,set<pg_t>> pgs_by_osd;

  // Get the pool from the provided pool id
  const pg_pool_t* pool = get_pg_pool(pid);
  // 找不到池时返回空成员表，不修改调用方的主索引。
  if (!pool) {
    ldout(cct, 20) << __func__ << " pool " << pid
	          << " does not exist" << dendl;
    return pgs_by_osd;
  }

  // build array of pgs from the pool
  // 只枚举当前已生效的 PG 编号。
  for (unsigned ps = 0; ps < pool->get_pg_num(); ++ps) {
    pg_t pg(ps, pid);
    vector<int> up;
    int primary;
    int acting_prim;
    // 成员取自 up，实际服务侧只请求主编号以减少输出。
    pg_to_up_acting_osds(pg, &up, &primary, nullptr, &acting_prim);
    if (cct != nullptr)
      ldout(cct, 20) << __func__ << " " << pg
                     << " up " << up
		     << " primary " << primary
		     << " acting_primary " << acting_prim
		     << dendl;

    // up 为空时本轮连同两份主索引一起跳过。
    if (!up.empty()) {  // up can be empty is test generated files
			// in this case, we return empty result
      for (auto osd : up) {
        // 纠删码空槽不能当作设备加入成员索引。
        if (osd != CRUSH_ITEM_NONE)
          pgs_by_osd[osd].insert(pg);
      }
      // 两份主索引独立可选，此处仅排除空槽常量。
      if (p_primaries_by_osd != nullptr) {
        if (primary != CRUSH_ITEM_NONE)
	  (*p_primaries_by_osd)[primary].insert(pg);
      }
      if (p_acting_primaries_by_osd != nullptr) {
        if (acting_prim != CRUSH_ITEM_NONE)
	  (*p_acting_primaries_by_osd)[acting_prim].insert(pg);
      }
    }
  }
  return pgs_by_osd;
}

// 汇总某池规则下的有效权重，并累加到跨池设备表。
float OSDMap::get_osds_weight(
  CephContext *cct,
  const OSDMap& tmp_osd_map,
  int64_t pid,
  map<int,float>& osds_weight) const
{
  map<int,float> pmap;
  // 取规则前要求基准图中存在该池。
  ceph_assert(pools.count(pid));
  int ruleno = pools.at(pid).get_crush_rule();
  // 由试算图展开该规则可达的叶子及其规则权重。
  tmp_osd_map.crush->get_rule_weight_osd_map(ruleno, &pmap);
    ldout(cct,20) << __func__ << " pool " << pid
                  << " ruleno " << ruleno
                  << " weight-map " << pmap
                  << dendl;
  float osds_weight_total = 0;
  for (auto [oid, oweight] : pmap) {
    // 将规则权重乘以设备的调整系数，零值不计入目标份额。
    auto adjusted_weight = tmp_osd_map.get_weightf(oid) * oweight;
    if (adjusted_weight != 0) {
      osds_weight[oid] += adjusted_weight;
      osds_weight_total += adjusted_weight;
    }
  }
  return osds_weight_total;
}

// 构建均衡器需要的成员反查表、理论副本位置总数和设备权重。
float OSDMap::build_pool_pgs_info (
  CephContext *cct,
  const std::set<int64_t>& only_pools,        ///< [optional] restrict to pool
  const OSDMap& tmp_osd_map,
  int& total_pgs,
  map<int,set<pg_t>>& pgs_by_osd,
  map<int,float>& osds_weight)
{
  //
  // This function builds some data structures that are used by calc_pg_upmaps.
  // Specifically it builds pgs_by_osd and osd_weight maps, updates total_pgs 
  // and returns the osd_weight_total
  //
  float osds_weight_total = 0.0;
  for (auto& [pid, pdata] : pools) {
    // 池过滤集合为空时包含所有池。
    if (!only_pools.empty() && !only_pools.count(pid))
      continue;
    for (unsigned ps = 0; ps < pdata.get_pg_num(); ++ps) {
      pg_t pg(ps, pid);
      vector<int> up;
      // 只按目标集合计算长期分布，临时 acting 不参与计数。
      tmp_osd_map.pg_to_up_acting_osds(pg, &up, nullptr, nullptr, nullptr);
      ldout(cct, 20) << __func__ << " " << pg << " up " << up << dendl;
      for (auto osd : up) {
        // 按 PG 去重并跳过缺失分片的占位符。
        if (osd != CRUSH_ITEM_NONE)
	  pgs_by_osd[osd].insert(pg);
      }
    }
    // 理论总量按配置宽度计算，即使实际有空槽也不缩减目标。
    total_pgs += pdata.get_size() * pdata.get_pg_num();

    // 同一设备可被多条池规则选中，其有效权重要累加。
    osds_weight_total += get_osds_weight(cct, tmp_osd_map, pid, osds_weight);
  }
  // 有目标权重却尚未承载 PG 的设备也必须进入偏差计算。
  for (auto& [oid, oweight] : osds_weight) {
    int pgs = 0;
    auto p = pgs_by_osd.find(oid);
    if (p != pgs_by_osd.end())
      pgs = p->second.size();
    else
      pgs_by_osd.emplace(oid, set<pg_t>());
    ldout(cct, 20) << " osd." << oid << " weight " << oweight
		   << " pgs " << pgs << dendl;
  }
  return osds_weight_total;

} // return total weight of all OSDs

// 用目标位置数计算设备偏差，并以加权相对偏差平方和衡量全局分布。
float OSDMap::calc_deviations (
  CephContext *cct,
  const map<int,set<pg_t>>& pgs_by_osd,
  const map<int,float>& osd_weight,
  float pgs_per_weight,
  map<int,float>& osd_deviation,
  multimap<float,int>& deviation_osd,
  double& bal_score)  // return current max deviation
{
  //
  // This function calculates the map's osd_deviation and deviation_osd, which
  // hold the deviation between the current number of PGs which map to an OSD
  // and the optimal number. It also calculates a bal_score of the deviations and
  // returns the current max deviation.
  //
  // NOTE - bal_score is accumulated in double. A single PG moving between two
  //        OSDs changes one term of a sum taken over every OSD in the crush
  //        tree; in float that delta can fall below the ULP of the total, so
  //        two genuinely different mappings compare equal and the balancer
  //        stalls.
  //
  float cur_max_deviation = 0.0;
  bal_score = 0.0;
  // 每个参与统计的设备都须有正的目标份额。
  for (auto& [oid, opgs] : pgs_by_osd) {
    // make sure osd is still there (belongs to this crush-tree)
    ceph_assert(osd_weight.count(oid));
    float weight = osd_weight.at(oid);
    float pgs = (float)opgs.size();
    float target = weight * pgs_per_weight;
    // 实际减目标，正数表示应迁出，负数表示可接收。
    float deviation = pgs - target;
    ceph_assert(target > 0);
    ldout(cct, 20) << " osd." << oid
                   << "\tweight " << weight
                   << "\tpgs " << pgs
                   << "\ttarget " << target
                   << "\tdeviation " << deviation
                   << dendl;
    // 同时支持按设备查偏差和按偏差排序，允许多台设备同分。
    osd_deviation[oid] = deviation;
    deviation_osd.insert(make_pair(deviation, oid));
    // (pgs / target - 1) is the relative deviation, computed from the already
    // known absolute deviation to avoid cancellation when pgs is close to target
    // 按目标归一化后再乘权重，避免只比较位置数的绝对差。
    double rel_deviation = (double)deviation / target;
    bal_score += rel_deviation * rel_deviation * weight;
    // 停止条件使用最大绝对位置差，和上面的全局评分单位不同。
    if (fabsf(deviation) > cur_max_deviation)
      cur_max_deviation = fabsf(deviation);
  }
  return cur_max_deviation;
}

// 将正负偏差分别划为首选与备选，阈值边界归入备选。
void OSDMap::fill_overfull_underfull (
  CephContext *cct,
  const std::multimap<float,int>& deviation_osd,
  int max_deviation,
  std::set<int>& overfull,
  std::set<int>& more_overfull,
  std::vector<int>& underfull,
  std::vector<int>& more_underfull)
{
  // 
  // This function just fills the overfull and underfull data structures for the
  // use of calc_pg_upmaps
  //
  // 从最高偏差向下扫描，只把严格超出上限的设备列为优先迁出源。
  for (auto i = deviation_osd.rbegin(); i != deviation_osd.rend(); i++) {
    auto& odev = i->first;
    auto& oid = i->second;
    ldout(cct, 30) << " check " << odev << " <= " << max_deviation << dendl;
    if (odev <= 0)
      break;
    if (odev > max_deviation) {
      ldout(cct, 30) << " add overfull osd." << oid << dendl;
      overfull.insert(oid);
    } else {
      more_overfull.insert(oid);
    }
  }

  // 从最低偏差向上扫描，保留目标由最缺到较缺的顺序。
  for (auto i = deviation_osd.begin(); i != deviation_osd.end(); i++) {
    auto& odev = i->first;
    auto& oid = i->second;
    ldout(cct, 30) << " check " << odev << " >= " << -(int)max_deviation << dendl;
    if (odev >= 0)
      break;
    // 缺额严格超过阈值才优先接收，其余负偏差设备留作后备。
    if (odev < -(int)max_deviation) {
      ldout(cct, 30) << " add underfull osd." << oid << dendl;
      underfull.push_back(oid);
    } else {
      more_underfull.push_back(oid);
    }
  }
}

// 将已通过评分的逐项覆盖变更同时写入试算图和输出增量。
int OSDMap::pack_upmap_results(
  CephContext *cct,
  const std::set<pg_t>& to_unmap,
  const std::map<pg_t, mempool::osdmap::vector<std::pair<int, int>>>& to_upmap,
  OSDMap& tmp_osd_map,
  OSDMap::Incremental *pending_inc) 
{
  //
  // This function takes the input from the local variables to_unmap and to_upmap
  // and updates tmp_osd_map (so that another iteration can run) and pending_inc
  // (so that the results are visible outside calc_pg_upmaps)
  //
  int num_changed = 0;
  for (auto& i : to_unmap) {
    ldout(cct, 10) << " unmap pg " << i << dendl;
    // 撤销必须针对试算图已有的列表，并登记给增量接收方。
    ceph_assert(tmp_osd_map.pg_upmap_items.count(i));
    tmp_osd_map.pg_upmap_items.erase(i);
    pending_inc->old_pg_upmap_items.insert(i);
    ++num_changed;
  }
  // 新增和精简都以完整替换列表为单位写回。
  for (auto& [pg, um_items] : to_upmap) {
    ldout(cct, 10) << " upmap pg " << pg
                   << " new pg_upmap_items " << um_items
                   << dendl;
    tmp_osd_map.pg_upmap_items[pg] = um_items;
    pending_inc->new_pg_upmap_items[pg] = um_items;
    ++num_changed;
  }

  // 计数单位为发生变更的列表项，不是列表中的替换对数。
  return num_changed; 
}

// 为均衡候选的随机遍历构造本次使用的随机引擎。
std::default_random_engine OSDMap::get_random_engine(
  CephContext *cct,
  std::random_device::result_type *p_seed)
{
  //
  // This function creates a random_engine to be used for shuffling.
  // When p_seed == nullptr it generates random engine with a seed from /dev/random
  // when p_seed is not null, it uses (*p_seed + seed_set) as the seed and 
  // increments seed_set. This is used in order to craete regression test without 
  // random effect on the results. 
  //
  static std::random_device::result_type seed_set = 0;
  std::random_device::result_type seed;
  // 未指定种子时从随机设备取得起点。
  if (p_seed == nullptr) {
    std::random_device rd;
    seed = rd();
  }
  else {
    seed = *p_seed + seed_set;
    ldout(cct, 30) << " Starting random engine with seed " 
		   << seed << dendl;
    seed_set++;
  }
  return std::default_random_engine{seed};
}

// 尝试撤销迁入超额设备的旧替换，优先减少已有覆盖。
bool OSDMap::try_drop_remap_overfull(
  CephContext *cct,
  const std::vector<pg_t>& pgs,
  const OSDMap& tmp_osd_map,
  int osd,
  map<int,std::set<pg_t>>& temp_pgs_by_osd,
  set<pg_t>& to_unmap,
  map<pg_t, mempool::osdmap::vector<pair<int32_t,int32_t>>>& to_upmap,
  const map<int,float>& osd_deviation)
{
  //
  // This function tries to drop existimg upmap items which map data to overfull 
  // OSDs. It updates temp_pgs_by_osd, to_unmap and to_upmap and rerturns true 
  // if it found an item that can be dropped, false if not. 
  //
  const float osd_dev = osd_deviation.at(osd);
  // 逐个扫描当前源上的 PG，没有逐项覆盖就无从撤销。
  for (auto pg : pgs) {
    auto p = tmp_osd_map.pg_upmap_items.find(pg);
    if (p == tmp_osd_map.pg_upmap_items.end())
      continue;
    mempool::osdmap::vector<pair<int32_t,int32_t>> new_upmap_items;
    auto& pg_upmap_items = p->second;
    for (auto& um_pair : pg_upmap_items) {
      auto& um_from = um_pair.first;
      auto& um_to = um_pair.second;
      // +1: dropping this pair moves one PG from um_to back to um_from. Skip
      // the drop if it would leave um_from at least as overfull as osd is today.
      // 只有原设备接回一个位置后偏差仍小于当前设备才尝试回迁。
      if (um_to == osd && osd_deviation.at(um_from) + 1 < osd_dev) {
        ldout(cct, 10) << " will try dropping existing"
                       << " remapping pair "
                       << um_from << " -> " << um_to
                       << " which remapped " << pg
                       << " into overfull osd." << osd
                       << dendl;
        // 模拟从替换目标移除并放回原设备，原图暂时不变。
        temp_pgs_by_osd[um_to].erase(pg);
        temp_pgs_by_osd[um_from].insert(pg);
        } else {
          // 不满足回迁条件的替换继续保留。
          new_upmap_items.push_back(um_pair);
        }
    }
    // 不剩任何替换时安排删除整个 PG 的覆盖。
    if (new_upmap_items.empty()) {
      // drop whole item
      ldout(cct, 10) << " existing pg_upmap_items " << pg_upmap_items
                     << " remapped " << pg << " into overfull osd." << osd
                     << ", will try cancelling it entirely"
                     << dendl;
      to_unmap.insert(pg);
      return true;
    // 仅撤销部分替换时提交缩短后的列表，首个有效方案即返回。
    } else if (new_upmap_items.size() != pg_upmap_items.size()) {
      // drop single remapping pair, updating
      ceph_assert(new_upmap_items.size() < pg_upmap_items.size());
      ldout(cct, 10) << " existing pg_upmap_items " << pg_upmap_items
                     << " remapped " << pg << " into overfull osd." << osd
                     << ", new_pg_upmap_items now " << new_upmap_items
                     << dendl;
      to_upmap[pg] = new_upmap_items;
      return true;
    }
  }
  return false;
}

// 从缺额设备出发，尝试撤销先前把它替换出去的记录。
bool OSDMap::try_drop_remap_underfull(
    CephContext *cct,
    const candidates_t& candidates,
    int osd,
    map<int,std::set<pg_t>>& temp_pgs_by_osd,
    set<pg_t>& to_unmap,
    map<pg_t, mempool::osdmap::vector<std::pair<int32_t,int32_t>>>& to_upmap)
{
  // 
  // This function tries to drop existimg upmap items which map data from underfull
  // OSDs. It updates temp_pgs_by_osd, to_unmap and to_upmap and rerturns true 
  // if it found an item that can be dropped, false if not. 
  //
  // 候选以 PG 为单位，保留同组中不涉及该源的其他替换。
  for (auto& [pg, um_pairs] : candidates) {
    mempool::osdmap::vector<pair<int32_t,int32_t>> new_upmap_items;
    for (auto& ump : um_pairs) {
      auto& um_from = ump.first;
      auto& um_to = ump.second;
      // 源编号命中时将模拟成员关系从旧目标移回该盘。
      if (um_from == osd) {
        ldout(cct, 10) << " will try dropping existing"
                       << " remapping pair "
                       << um_from << " -> " << um_to
                       << " which remapped " << pg
                       << " out from underfull osd." << osd
                       << dendl;
        temp_pgs_by_osd[um_to].erase(pg);
        temp_pgs_by_osd[um_from].insert(pg);
      } else {
        new_upmap_items.push_back(ump);
      }
    }
    // 全部撤销时用删除集合表达，部分撤销则用新列表表达。
    if (new_upmap_items.empty()) {
      // drop whole item
      ldout(cct, 10) << " existing pg_upmap_items " << um_pairs
                     << " remapped " << pg
                     << " out from underfull osd." << osd
                     << ", will try cancelling it entirely"
                     << dendl;
      to_unmap.insert(pg);
      return true;
    // 找到第一组能缩短的列表就交给外层统一评分。
    } else if (new_upmap_items.size() != um_pairs.size()) {
      // drop single remapping pair, updating
      ceph_assert(new_upmap_items.size() < um_pairs.size());
      ldout(cct, 10) << " existing pg_upmap_items " << um_pairs
                     << " remapped " << pg
                     << " out from underfull osd." << osd
                     << ", new_pg_upmap_items now " << new_upmap_items
                     << dendl;
      to_upmap[pg] = new_upmap_items;
      return true;
    }
  }
  return false;
}

// 把一次位置替换追加到已有配对中，并同步试算用的成员反查表。
void OSDMap::add_remap_pair(
  CephContext *cct,
  int orig,
  int out, 
  pg_t pg,
  size_t pg_pool_size,
  int osd,
  set<int>& existing,
  map<int,set<pg_t>>& temp_pgs_by_osd,
  mempool::osdmap::vector<pair<int32_t,int32_t>> new_upmap_items,
  map<pg_t, mempool::osdmap::vector<pair<int32_t,int32_t>>>& to_upmap) 
{
  //
  // add a single remap pair (in pg <pg> remap osd from <orig> to <out>) to all 
  // the relevant data structures
  //
  ldout(cct, 10) << " will try adding new remapping pair "
                 << orig << " -> " << out << " for " << pg
		 << (orig != osd ? " NOT selected osd" : "")
                 << dendl;
  // 两端都标为已使用，避免同一设备再参与交叠替换。
  existing.insert(orig);
  existing.insert(out);
  // 反向索引先移除原归属再增加新归属。
  temp_pgs_by_osd[orig].erase(pg);
  temp_pgs_by_osd[out].insert(pg);
  // 每个位置至多贡献一对，追加前须确认列表还有空间。
  ceph_assert(new_upmap_items.size() < pg_pool_size);
  new_upmap_items.push_back(make_pair(orig, out));
  // append new remapping pairs slowly
  // This way we can make sure that each tiny change will
  // definitely make distribution of PGs converging to
  // the perfect status.
  // 输出的是保留旧配对后的完整列表。
  to_upmap[pg] = new_upmap_items;

}

// 比较等长候选向量，返回最值得迁出的可用位置。
int OSDMap::find_best_remap (
  CephContext *cct,
  const vector<int>& orig,
  const vector<int>& out,
  const set<int>& existing,
  const map<int,float> osd_deviation) 
{
  //
  // Find the best remap from the suggestions in orig and out - the best remap 
  // is the one which maps from the OSD with the largest deviatoion (from the 
  // OSDs which are part of orig)
  //
  int best_pos = -1;
  float max_dev = 0;
  for (unsigned i = 0; i < out.size(); ++i) {
    // 成员未变的位置不需要覆盖。
    if (orig[i] == out[i])
      continue; // skip invalid remappings
    // 任一端已被旧配对使用就跳过，避免形成替换链。
    if (existing.count(orig[i]) || existing.count(out[i]))
      continue; // we want new remappings only!
    // 从零开始只接受更大正偏差，没有可选项时保留负一。
    if (osd_deviation.at(orig[i]) > max_dev) {
      max_dev = osd_deviation.at(orig[i]);
      best_pos = i;
      ldout(cct, 30) << "Max osd." << orig[i] << " pos " << i << " dev " << osd_deviation.at(orig[i]) << dendl;
    }
  }
  return best_pos;
}

// 为缺额方向的回迁搜索建立源设备到候选 PG 的索引。
OSDMap::candidates_by_osd_t OSDMap::build_candidates_by_osd(
  CephContext *cct,
  const OSDMap& tmp_osd_map,
  const set<pg_t> to_skip,
  const set<int64_t>& only_pools,
  bool aggressive,
  std::random_device::result_type *p_seed)
{
  //
  // build the candidates data structure
  //
  candidates_t candidates;
  candidates.reserve(tmp_osd_map.pg_upmap_items.size());
  for (auto& [pg, um_pair] : tmp_osd_map.pg_upmap_items) {
    // 先排除本轮失败项和指定池范围之外的 PG。
    if (to_skip.count(pg))
      continue;
    if (!only_pools.empty() && !only_pools.count(pg.pool()))
      continue;
    candidates.push_back(make_pair(pg, um_pair));
  }
  // 激进模式先打乱候选，再按源设备分组。
  if (aggressive) {
    // shuffle candidates so they all get equal (in)attention
    std::shuffle(candidates.begin(), candidates.end(), get_random_engine(cct, p_seed));
  }
  candidates_by_osd_t candidates_by_osd;
  for (auto& candidate : candidates) {
    // 每个源都要能取回该 PG 的完整配对列表，便于只撤销其中一项。
    for (auto& mapping : candidate.second) {
      candidates_by_osd[mapping.first].push_back(candidate);
    }
  }
  return candidates_by_osd;
}

// return -1 if all PGs are OK, else the first PG which includes only zero PA OSDs
// 返回首个 acting 中找不到非零主亲和力成员的 PG 序号。
int64_t OSDMap::has_zero_pa_pgs(CephContext *cct, int64_t pool_id) const
{
  const pg_pool_t* pool = get_pg_pool(pool_id);
  for (unsigned ps = 0; ps < pool->get_pg_num(); ++ps) {
    pg_t pg(ps, pool_id);
    vector<int> acting;
    // 这里按实际服务成员判断，临时覆盖也会影响结果。
    pg_to_up_acting_osds(pg, nullptr, nullptr, &acting, nullptr);
    if (cct != nullptr) {
      ldout(cct, 30) << __func__ << " " << pg << " acting " << acting << dendl;
    }
    bool pg_zero_pa = true;
    for (auto osd : acting) {
      // 找到任一可选成员即可排除本 PG。
      if (get_primary_affinityf(osd) != 0) {
        pg_zero_pa = false;
        break;
      }
    }
    // 空 acting 也会保留初始真值，不能把这种返回解读为一定有副本。
    if (pg_zero_pa) {
      if (cct != nullptr) {
        ldout(cct, 20) << __func__ << " " << pg << " - maps only to OSDs with primiary affinity 0" << dendl;
      }
      return (int64_t)ps;
    }
  }
  return -1;
}

// 重置两类读均衡评分共用的统计项和错误说明。
void OSDMap::zero_rbi(read_balance_info_t &rbi) const {
  rbi.score_type = RBS_FAIR;
  rbi.pa_avg = 0.;
  rbi.pa_weighted = 0.;
  rbi.pa_weighted_avg = 0.;
  rbi.raw_score = 0.;
  rbi.optimal_score = 0.;
  rbi.adjusted_score = 0.;
  // 目标主和实际主可能不同，分别初始化峰值与评分。
  rbi.acting_raw_score = 0.;
  rbi.acting_adj_score = 0.;
  rbi.max_osd = 0;
  rbi.max_osd_load = 0;
  rbi.max_osd_pgs = 0;
  rbi.max_osd_prims = 0;
  rbi.max_acting_osd = 0;
  rbi.max_acting_osd_load = 0;
  rbi.max_acting_osd_pgs = 0;
  rbi.max_acting_osd_prims = 0;
  rbi.err_msg = "";
}

// 对照可担任主的设备数和权重，计算公平策略的读均衡分数。
int OSDMap::set_rbi_fair(
    CephContext *cct,
    read_balance_info_t &rbi,
    int64_t pool_id,
    float total_w_pa,
    float pa_sum,
    int osd_pa_count,
    float total_osd_weight,
    uint num_pgs,
    uint max_prims_per_osd,
    uint max_acting_prims_per_osd,
    float avg_prims_per_osd,
    bool prim_on_zero_pa,
    bool acting_on_zero_pa,
    float max_osd_score) const
{
  // put all the ugly code here, so rest of code is nicer.
  //TODO: split this function to 2 (or just rename) according to score type

  const pg_pool_t* pool = get_pg_pool(pool_id);
  // 复用结果对象时先清除上一轮的评分与错误信息。
  zero_rbi(rbi);

  rbi.score_type = RBS_FAIR;

  // Sanity check the values we are about to divide by. These are not expected in
  // a healthy cluster, but may happen with artificially generated osdmaps - and
  // dividing by them yields inf / nan scores.
  auto pool_size = pool->get_size();
  // 拒绝零副本以及不能作为可靠分母的权重或平均主数量。
  if (pool_size == 0 ||
      !std::isfinite(total_osd_weight) || total_osd_weight <= 0. ||
      !std::isfinite(avg_prims_per_osd) || avg_prims_per_osd <= 0. ||
      !std::isfinite(total_w_pa)) {
    ldout(cct, 10) << __func__ << " pool " << pool_id << " size " << pool_size
                   << " total_osd_weight " << total_osd_weight
                   << " avg_prims_per_osd " << avg_prims_per_osd << dendl;
    rbi.err_msg = fmt::format(
              "pool {} has size {}, total OSD weight {} and {} primaries per OSD on average, "
              "can't calculate a reliable read balance score",
              pool_id, pool_size, total_osd_weight, avg_prims_per_osd);
    return -EINVAL;
  }

  // 加权平均亲和力不足副本数的倒数时，当前模型无法可靠评分。
  if (total_w_pa / total_osd_weight < 1. / float(pool_size)) {
    ldout(cct, 20) << __func__ << " pool " << pool_id << " average primary affinity is lower than"
                    << 1. / float(pool_size) << dendl;
    rbi.err_msg = fmt::format(
              "pool {} average primary affinity is lower than {:.2f}, read balance score is not reliable",
              pool_id, 1. / float(pool_size));
    return -EINVAL;
  }
  rbi.pa_weighted = total_w_pa;

  // weighted_prim_affinity_avg
  // 按规则权重计算平均亲和力，和下方按设备数平均的含义不同。
  rbi.pa_weighted_avg = rbi_round(rbi.pa_weighted / total_osd_weight); // in [0..1]
  // p_rbi->pa_weighted / osd_pa_count; // in [0..1]

  // Keep the unrounded scores for the divisions below, so that the adjusted
  // scores are not the result of dividing already rounded values.
  // 目标主峰值除以全池平均主数，得到未经调整的集中程度。
  float raw_score = (float)max_prims_per_osd / avg_prims_per_osd; // >=1
  float acting_raw_score;
  rbi.raw_score = rbi_round(raw_score);
  // 实际主落在零亲和力设备时改用备用估值，并留下不可靠提示。
  if (acting_on_zero_pa) {
    acting_raw_score = max_osd_score;
    rbi.err_msg = fmt::format(
              "pool {} has acting primaries on OSD(s) with primary affinity 0, read balance score is not accurate",
              pool_id);
  } else {
    acting_raw_score = (float)max_acting_prims_per_osd / avg_prims_per_osd;
  }
  rbi.acting_raw_score = rbi_round(acting_raw_score);

  // 仅非零亲和力设备计入可担任主的设备数。
  if (osd_pa_count != 0) {
    // this implies that pa_sum > 0
    rbi.pa_avg = rbi_round(pa_sum / osd_pa_count);  // in [0..1]
  } else {
    rbi.pa_avg = 0.;
  }

  if (rbi.pa_avg != 0.) {
    int64_t zpg;
    // 全局均值非零仍可能有单个 PG 无候选，发现后拒绝给出可靠分数。
    if ((zpg = has_zero_pa_pgs(cct, pool_id)) >= 0) {
      pg_t pg(zpg, pool_id);
      std::stringstream ss;
      ss << pg;
      ldout(cct, 10) << __func__ << " pool " << pool_id << " has some PGs where all OSDs are with primary_affinity 0 (" << pg << ",...)" << dendl;
      rbi.err_msg = fmt::format(
                      "pool {} has some PGs where all OSDs are with primary_affinity 0 (at least pg {}), read balance score may not be reliable",
                      pool_id, ss.str());
      return -EINVAL;
    }
    // The number of primaries the busiest OSD would have in a perfectly balanced
    // pool. Primaries can only be placed on the osd_pa_count OSDs which have a
    // non-zero primary affinity, and when the PGs can't be spread evenly between
    // them (e.g. a pool with fewer PGs than OSDs) even a perfectly balanced pool
    // has ceil() primaries on some OSD.
    // 主数只能取整数，理想分布中最忙设备的主数向上取整。
    float optimal_prims_per_osd = std::ceil(float(num_pgs) / float(osd_pa_count));
    // osd_pa_count counts only OSDs which hold PGs of this pool, so it is never
    // larger than the number of OSDs the average is taken over, which makes the
    // optimal score always >= 1.
    // 用理想峰值与平均值之比校正无法整除造成的偏差。
    float optimal_score = optimal_prims_per_osd / avg_prims_per_osd; // >= 1
    rbi.optimal_score = rbi_round(optimal_score);
    // adjust the score to the primary affinity setting (if prim affinity is set
    // the raw score can't be 1 and the optimal (perfect) score is hifgher than 1)
    // When total system primary affinity is too low (average < 1 / pool replica count)
    // the score is negative in order to grab the user's attention.
    // Divide by the unrounded optimal score, so that rounding can never turn the
    // divisor into 0 (and the score into infinity). The result is the number of
    // primaries on the busiest OSD relative to the best achievable one, so a
    // perfectly balanced pool scores exactly 1 - whatever its number of PGs is.
    // 分别归一化目标主与实际主分数，均衡器据前者比较换主效果。
    rbi.adjusted_score = rbi_round(raw_score / optimal_score); // >= 1 if PA is not low
    rbi.acting_adj_score = rbi_round(acting_raw_score / optimal_score); // >= 1 if PA is not low

  } else {
    // We should never get here - this condition is checked before calling this function - this is just sanity check code.
    // 没有有效亲和力时无法计算理想峰值，报告参数错误。
    rbi.err_msg = fmt::format(
            "pool {} all OSDs have zero primary affinity, can't calculate a reliable read balance score",
            pool_id);
    return -EINVAL;
  }

  return 0;
}

// 从成员和主反查表提取公平评分需要的权重、峰值和亲和力。
int OSDMap::calc_rbs_fair(CephContext *cct, int64_t pool_id,
                          const pg_pool_t *pgpool, read_balance_info_t &rbi) const
{
  auto num_pgs = pgpool->get_pg_num();

  map<uint64_t,set<pg_t>> pgs_by_osd;
  map<uint64_t,set<pg_t>> prim_pgs_by_osd;
  map<uint64_t,set<pg_t>> acting_prims_by_osd;

  // 同时统计目标主和实际主，以区分正常分布和临时覆盖的影响。
  pgs_by_osd = get_pgs_by_osd(cct, pool_id, &prim_pgs_by_osd, &acting_prims_by_osd);

  if (cct != nullptr)
    ldout(cct,30) << __func__ << " Primaries for pool: "
		  << prim_pgs_by_osd << dendl;

  // 没有成员样本或 PG 数为零时不能计算平均值。
  if (pgs_by_osd.empty() || num_pgs == 0) {
    // no err_msg - it would show up on every pool of an osdmap with no up OSDs
    if (cct != nullptr) {
      ldout(cct, 20) << __func__ << " pool " << pool_id
                     << " has no PGs mapped to OSDs - can't calculate read balance score" << dendl;
    }
    return -EINVAL;
  }
  if (cct != nullptr) {
    for (auto& [osd,pgs] : prim_pgs_by_osd) {
      ldout(cct,20) << __func__ << " Pool " << pool_id << " OSD." << osd
                    << " has " << pgs.size() << " primary PGs, "
		    << acting_prims_by_osd[osd].size() << " acting primaries."
		    << dendl;
    }
  }

  int num_osds = pgs_by_osd.size();

  // 平均主数以实际持有目标成员的设备数为分母。
  float avg_prims_per_osd = (float)num_pgs / (float)num_osds;
  size_t max_prims_per_osd = 0;
  size_t max_acting_prims_per_osd = 0;
  float    max_osd_score = 0.;
  bool     prim_on_zero_pa = false;
  bool     acting_on_zero_pa = false;

  float prim_affinity_sum = 0.;
  float total_osd_weight = 0.;
  float total_weighted_pa = 0.;

  map<int,float> osds_crush_weight;
  // Set up the OSDMap
  int ruleno = pools.at(pool_id).get_crush_rule();
  // 用池规则权重给各设备的主亲和力加权。
  crush->get_rule_weight_osd_map(ruleno, &osds_crush_weight);

  if (cct != nullptr) {
    ldout(cct,20) << __func__ << " pool " << pool_id
                  << " ruleno " << ruleno
                  << " weight-map " << osds_crush_weight
                  << dendl;
  }
  uint osd_pa_count = 0;

  for (auto [osd, oweight] : osds_crush_weight) {  // loop over the OSDs of the pool's crush rule
    // Take into account only OSDs which actually hold PGs of this pool. Otherwise,
    // for a pool which is mapped to just a few OSDs of a large cluster (e.g. the
    // .mgr pool with a single PG), osd_pa_count would count all the OSDs of the
    // crush rule and could be much larger than num_osds. That makes the optimal
    // score (num_osds / osd_pa_count) smaller than 1 - and once it is rounded down
    // to 0 the read balance score, which is divided by it, goes to infinity.
    // 规则可达但当前没有目标 PG 的设备不参与评分。
    if (!pgs_by_osd.contains(osd)) {
      if (cct != nullptr) {
        ldout(cct, 20) << __func__ << " pool " << pool_id << " ignoring OSD." << osd
                       << " which holds no PGs of this pool" << dendl;
      }
      continue;
    }
    total_osd_weight += oweight;
    float osd_pa = get_primary_affinityf(osd);
    // 加权亲和力与非零设备数量分别供两种平均值使用。
    total_weighted_pa += oweight * osd_pa;
    if (osd_pa != 0.) {
      osd_pa_count++;
    }
    // 从目标主索引寻找单盘主数峰值。
    if (prim_pgs_by_osd.count(osd)) {
      auto n_prims = prim_pgs_by_osd.at(osd).size();
      max_prims_per_osd = std::max(max_prims_per_osd, n_prims);
      if (osd_pa == 0.) {
        prim_on_zero_pa = true;
      }
    }
    // 实际主峰值独立统计，不能直接沿用目标主的结果。
    if (acting_prims_by_osd.count(osd)) {
      auto n_aprims = acting_prims_by_osd.at(osd).size();
      max_acting_prims_per_osd = std::max(max_acting_prims_per_osd, n_aprims);
      // 非零亲和力才允许作除数，零值则标记实际主分布异常。
      if (osd_pa != 0.) {
        max_osd_score = std::max(max_osd_score, float(n_aprims) / osd_pa);
      }
      else {
        acting_on_zero_pa = true;
      }
    }

    prim_affinity_sum += osd_pa;
    if (cct != nullptr) {
      auto np = prim_pgs_by_osd.count(osd) ? prim_pgs_by_osd.at(osd).size() : 0;
      auto nap = acting_prims_by_osd.count(osd) ? acting_prims_by_osd.at(osd).size() : 0;
      auto wt = osds_crush_weight.count(osd) ? osds_crush_weight.at(osd) : 0.;
      ldout(cct,30) << __func__ << " OSD." << osd << " info: "
		    << " num_primaries " << np
		    << " num_acting_prims " << nap
		    << " prim_affinity " << get_primary_affinityf(osd)
		    << " weight " << wt
		    << dendl;
    }
  }
  if (cct != nullptr) {
    ldout(cct,30) << __func__ << " pool " << pool_id
		  << " total_osd_weight " << total_osd_weight
		  << " total_weighted_pa " << total_weighted_pa
		  << dendl;
  }

  // 所有参与者亲和力均为零时清空评分并返回范围错误。
  if (prim_affinity_sum == 0.0) {
    if (cct != nullptr) {
      ldout(cct, 10) << __func__ << " pool " << pool_id
	         << " has primary_affinity set to zero on all of its OSDs" << dendl;
    }
    zero_rbi(rbi);
    rbi.err_msg = fmt::format("pool {} has primary_affinity set to zero on all of its OSDs", pool_id);

    return -ERANGE;   // score has a different meaning now.
  }
  else {
    // 按全体参与设备的平均亲和力缩放备用估值。
    max_osd_score *= prim_affinity_sum / num_osds;
  }

  // 交给统一的公平评分逻辑检查有效性并计算调整分数。
  int rc = set_rbi_fair(cct, rbi, pool_id, total_weighted_pa,
                        prim_affinity_sum, osd_pa_count,
                        total_osd_weight, num_pgs, max_prims_per_osd,
                        max_acting_prims_per_osd, avg_prims_per_osd,
                        prim_on_zero_pa, acting_on_zero_pa, max_osd_score);

  if (cct != nullptr) {
    ldout(cct,30) << __func__ << " pool " << get_pool_name(pool_id)
                  << " pa_avg " << rbi.pa_avg
                  << " pa_weighted " << rbi.pa_weighted
                  << " pa_weighted_avg " << rbi.pa_weighted_avg
                  << " optimal_score " << rbi.optimal_score
                  << " adjusted_score " << rbi.adjusted_score
                  << " acting_adj_score " << rbi.acting_adj_score
                  << dendl;
    ldout(cct,20) << __func__ << " pool " << get_pool_name(pool_id)
		  << " raw_score: " << rbi.raw_score
		  << " acting_raw_score: " << rbi.acting_raw_score
		  << dendl;
    ldout(cct,10) << __func__ << " pool " << get_pool_name(pool_id)
		  << " wl_score: " << rbi.acting_adj_score << dendl;
  }

  return rc;

}

// 用配置的读比例估算单盘主从负载，比较峰值与平均负载。
int OSDMap::calc_rbs_size_optimal(CephContext *cct, int64_t pool_id,
                                  const pg_pool_t *pgpool, read_balance_info_t &rbi) const
{
  zero_rbi(rbi);
  rbi.score_type = RBS_SIZE_OPTIMAL;

  auto num_pgs = pgpool->get_pg_num();

  // 空池没有可用于计算的负载样本。
  if (num_pgs == 0) {
    rbi.err_msg = fmt::format("ERROR: pool {} has no PGs", pool_id);
    if (cct != nullptr) {
      ldout(cct, 20) << __func__ << " pool " << pool_id
                     << " has no PGs - can't calculate size-optimal read balancer score" << dendl;
    }
    return -EINVAL;
  }

  map<uint64_t,set<pg_t>> pgs_by_osd;
  map<uint64_t,set<pg_t>> prim_pgs_by_osd;
  map<uint64_t,set<pg_t>> acting_prims_by_osd;

  // 以目标成员数为基础，分别统计目标主和实际主承担的读流量。
  pgs_by_osd = get_pgs_by_osd(cct, pool_id, &prim_pgs_by_osd, &acting_prims_by_osd);
  auto num_osds = pgs_by_osd.size();
  int64_t num_pg_osd_legs = 0;
  // Iterate over the OSDs which hold PGs of this pool, keyed by OSD id.
  for (const auto& [osd, pgs] : pgs_by_osd) {
    // 该模型忽略非默认主亲和力，但会留下警告供调用方判断。
    if (get_primary_affinity(int(osd)) != CEPH_OSD_DEFAULT_PRIMARY_AFFINITY) {
      if (cct != nullptr) {
        ldout(cct, 30) << __func__ << " pool " << pool_id
                           << " has primary_affinity set to non-default value on some OSDs" << dendl;
      }
      if (rbi.err_msg.empty()) {
        rbi.err_msg = fmt::format("Warning: pool {} has primary_affinity set to non-default value on some OSDs, "
                                  "this is ignored by the size-optimal read balancer", pool_id);
      }
    }
    num_pg_osd_legs += pgs.size();
  }
  // 已统计的位置数必须与池的理论副本总数一致。
  if (num_pg_osd_legs != num_pgs * pgpool->get_size()) {
    if (cct != nullptr) {
      ldout(cct, 30) << __func__ << " pool " << pool_id
                     << " has " << num_pg_osd_legs << " PG OSD legs, expected " << num_pgs * pgpool->get_size()
                     << " - can't calculate size-optimal read balancer score" << dendl;
    }
    rbi.err_msg = fmt::format("ERROR: pool {} has {} PG OSD legs, expected {} - Can't calculate size-optimal read balancer score",
                              pool_id, num_pg_osd_legs, num_pgs * pgpool->get_size());
    return -EINVAL;
  }
  int64_t rr = 0;
  // 此路径直接读取池内设置的百分比，零或大于一百都无效。
  pgpool->opts.get(pool_opts_t::READ_RATIO, &rr);
  if (rr <= 0 || rr > 100) {
    if (cct != nullptr) {
      ldout(cct, 30) << __func__ << " pool " << pool_id
                      << " has invalid read_ratio " << rr << " - can't calculate size-optimal read balancer score" << dendl;
    }
    rbi.err_msg = fmt::format("ERROR: pool {} has invalid read_ratio {} - Can't calculate size-optimal read balancer score",
                              pool_id, rr);
    return -EINVAL;
  }
  // 每组主承担全部请求，其余副本只承担写入比例。
  uint64_t load_per_pg = 100 + (pgpool->get_size() - 1) * (100 - rr);
  uint64_t total_load = load_per_pg * num_pgs;
  // 没有参与设备时不能计算每盘均值。
  if (num_osds == 0) {
    rbi.err_msg = fmt::format("ERROR: pool {} has no active OSDs, can't calculate loads and read balance score", pool_id);
    return -EINVAL;
  }
  // Floating point division - integer division loses precision and can even
  // truncate the average load to 0 (which is used as a divisor below).
  float load_per_osd = float(total_load) / float(num_osds);
  rbi.max_osd = -1;
  rbi.max_acting_osd = -1;
  rbi.avg_osd_load = int(load_per_osd);
  // 逐盘以相同的目标 PG 数为基数，再代入两种主数量。
  for (auto &[o, pgs] : pgs_by_osd) {
    int64_t npgs = pgs.size();
    int64_t nprims = prim_pgs_by_osd.contains(o) ? prim_pgs_by_osd.at(o).size() : 0;
    int64_t nacting_prims = acting_prims_by_osd.contains(o) ? acting_prims_by_osd.at(o).size() : 0;
    int64_t load = nprims * 100 + (npgs - nprims) * (100 - rr);
    int64_t acting_load = nacting_prims * 100 + (npgs - nacting_prims) * (100 - rr);
    // 保存目标负载峰值及对应设备的成员和主数量。
    if (load > rbi.max_osd_load) {
      rbi.max_osd_load = load;
      rbi.max_osd = o;
      rbi.max_osd_pgs = npgs;
      rbi.max_osd_prims = nprims;
    }
    // 实际主的峰值可能落在另一台设备，需独立比较。
    if (acting_load > rbi.max_acting_osd_load) {
      rbi.max_acting_osd_load = acting_load;
      rbi.max_acting_osd = o;
      rbi.max_acting_osd_pgs = npgs;
      rbi.max_acting_osd_prims = nacting_prims;
    }
  }
  // 找不到实际负载峰值时无法提供有效评分。
  if (rbi.max_acting_osd < 0) {
    rbi.err_msg = fmt::format("ERROR: Could not find max_acting_load for pool {}", pool_id);
    return -EINVAL;
  }
  // All conditions that can cause load_per_osd to be 0 were checked before this
  // point, but never divide by it if we got here anyway.
  // 平均负载必须为正才能用来归一化。
  if (load_per_osd <= 0.0) {
    rbi.err_msg = fmt::format("ERROR: pool {} has an average OSD load of 0, "
                              "can't calculate read balance score", pool_id);
    return -EINVAL;
  }
  // 实际峰值和目标峰值都以同一均值为参照。
  rbi.acting_adj_score = rbi_round(float(rbi.max_acting_osd_load / load_per_osd));
  // 缺少目标峰值仅记录警告，保留已得到的实际评分。
  if (rbi.max_osd < 0) {
    // This is just a warning since the important value is the rbi.acting_adj_score
    rbi.err_msg = fmt::format("Warning: Could not find max_load for pool {}", pool_id);
  } else {
    rbi.adjusted_score = rbi_round(float(rbi.max_osd_load / load_per_osd));
  }
  return 0;
}

// 选择读均衡评分模型，并区分输出参数、池存在性和池类型错误。
int OSDMap::calc_read_balance_score(CephContext *cct, int64_t pool_id,
				    read_balance_info_t *p_rbi) const
{
  //TODO: the size-optimal score still compares the load of the busiest OSD to the
  //      theoretical average load, so a pool with very few PGs scores above 1 even
  //      when it is as balanced as it can possibly be.
  if (cct != nullptr)
    ldout(cct,20) << __func__ << " pool " << get_pool_name(pool_id) << dendl;

  // 调用方必须提供结果对象才能接收分数及说明。
  if (p_rbi == nullptr) {
    // The only case where error message is not set - this is not tested in the unit test.
    if (cct != nullptr)
      ldout(cct,30) << __func__ << " p_rbi is nullptr." << dendl;
    return -EINVAL;
  }

  // 找不到池时清空旧结果，并返回不存在错误。
  if (pools.count(pool_id) == 0) {
    if (cct != nullptr)
      ldout(cct,30) << __func__ << " pool " << pool_id << " not found." << dendl;
    zero_rbi(*p_rbi);
    p_rbi->err_msg = fmt::format("pool {} not found", pool_id);
    return -ENOENT;
  }

  const pg_pool_t* pool = get_pg_pool(pool_id);
  // 非复制池不适用这两种主负载模型。
  if (!pool->is_replicated()) {
    zero_rbi(*p_rbi);
    p_rbi->err_msg = fmt::format("pool {} is not a replicated pool, read balance score is meaningless", pool_id);
    return -EPERM;
  }
  // 显式设置读比例即采用负载模型，否则按主数公平性评分。
  if (pool->opts.is_set(pool_opts_t::READ_RATIO)) {
    // if read_ratio is set use osd-size-aware read balance score
    return calc_rbs_size_optimal(cct, pool_id, pool, *p_rbi);
  } else {
    // if read ratio is not set use fair read balance score
    return calc_rbs_fair(cct, pool_id, pool, *p_rbi);
  }
}

// 通过桶名收集下属叶子设备，并将 CRUSH 查询结果直接交还调用方。
int OSDMap::get_osds_by_bucket_name(const string &name, set<int> *osds) const
{
  return crush->get_leaves(name, osds);
}

// 将显式使用给定规则的池追加到输出集合。
void OSDMap::get_pool_ids_by_rule(int rule_id, std::set<int64_t> *pool_ids) const {
  ceph_assert(pool_ids);
  for (auto &p: pools) {
    if (p.second.get_crush_rule() == rule_id) {
      pool_ids->insert(p.first);
    }
  }
}

// get pools whose crush rules might reference the given osd
// 从设备反查可能选中它的池，结果表示规则可达性。
void OSDMap::get_pool_ids_by_osd(CephContext *cct,
                                int osd,
                                set<int64_t> *pool_ids) const
{
  ceph_assert(pool_ids);
  set<int> raw_rules;
  // 先从规则图取得可能引用此设备的全部规则。
  int r = crush->get_rules_by_osd(osd, &raw_rules);
  // 查询失败被视为内部前提遭破坏，记录错误后触发断言。
  if (r < 0) {
    lderr(cct) << __func__ << " get_rules_by_osd failed: " << cpp_strerror(r)
               << dendl;
    ceph_assert(r >= 0);
  }
  set<int> rules;
  // 排除当前没有任何池引用的规则。
  for (auto &i: raw_rules) {
    // exclude any dead rule
    if (crush_rule_in_use(i)) {
      rules.insert(i);
    }
  }
  // 将各条在用规则对应的池合并到输出集合。
  for (auto &r: rules) {
    get_pool_ids_by_rule(r, pool_ids);
  }
}

template <typename F>
class OSDUtilizationDumper : public CrushTreeDumper::Dumper<F> {
public:
  typedef CrushTreeDumper::Dumper<F> Parent;

  OSDUtilizationDumper(const CrushWrapper *crush, const OSDMap *osdmap_,
                       const PGMap& pgmap_, bool tree_,
                       const string& filter) :
    Parent(crush, osdmap_->get_pool_names()),
    osdmap(osdmap_),
    pgmap(pgmap_),
    tree(tree_),
    min_var(-1),
    max_var(-1),
    stddev(0),
    sum(0) {
    if (osdmap->crush->name_exists(filter)) {
      // filter by crush node
      auto item_id = osdmap->crush->get_item_id(filter);
      allowed.insert(item_id);
      osdmap->crush->get_all_children(item_id, &allowed);
    } else if (osdmap->crush->class_exists(filter)) {
      // filter by device class
      class_id = osdmap->crush->get_class_id(filter);
    } else if (auto pool_id = osdmap->lookup_pg_pool_name(filter);
               pool_id >= 0) {
      // filter by pool
      auto crush_rule = osdmap->get_pool_crush_rule(pool_id);
      set<int> roots;
      osdmap->crush->find_takes_by_rule(crush_rule, &roots);
      allowed = roots;
      for (auto r : roots)
        osdmap->crush->get_all_children(r, &allowed);
    }
    average_util = average_utilization();
  }

  void dump(F *f) {
    if (tree) {
      CrushTreeDumper::Dumper<F>::dump(f);
    } else {
      this->reset();
      CrushTreeDumper::Item qi;
      std::vector<CrushTreeDumper::Item> flat_items;

      while (this->next(qi)) {
        if (!qi.is_bucket()) {
          flat_items.push_back(qi);
        }
      }

      std::sort(flat_items.begin(), flat_items.end(),
                [](const auto& a, const auto& b) { return a.id < b.id; });

      for (const auto& item : flat_items) {
        this->dump_item(item, f);
      }
    }
  }

protected:

  bool should_dump(int id) const {
    if (!allowed.empty() && !allowed.count(id)) // filter by name
      return false;
    if (id >= 0 && class_id >= 0) {
      auto item_class_id = osdmap->crush->get_item_class_id(id);
      if (item_class_id < 0 || // not bound to a class yet
          item_class_id != class_id) // or already bound to a different class
        return false;
    }
    return true;
  }

  set<int> get_dumped_osds() {
    if (allowed.empty() && class_id < 0) {
      // old way, all
      return {};
    }
    return dumped_osds;
  }

  void dump_stray(F *f) {
    for (int i = 0; i < osdmap->get_max_osd(); i++) {
      if (osdmap->exists(i) && !this->is_touched(i))
	dump_item(CrushTreeDumper::Item(i, 0, 0, 0), f);
    }
  }

  void dump_item(const CrushTreeDumper::Item &qi, F *f) override {
    if (!tree && (qi.is_bucket() || dumped_osds.count(qi.id)))
      return;
    if (!should_dump(qi.id))
      return;

    if (!qi.is_bucket())
      dumped_osds.insert(qi.id);
    float reweight = qi.is_bucket() ? -1 : osdmap->get_weightf(qi.id);
    int64_t kb = 0, kb_used = 0, kb_used_data = 0, kb_used_omap = 0,
      kb_used_meta = 0, kb_avail = 0;
    double util = 0;
    if (get_bucket_utilization(qi.id, &kb, &kb_used, &kb_used_data,
			       &kb_used_omap, &kb_used_meta, &kb_avail))
      if (kb_used && kb)
        util = 100.0 * (double)kb_used / (double)kb;

    double var = 1.0;
    if (average_util)
      var = util / average_util;

    size_t num_pgs = qi.is_bucket() ? 0 : pgmap.get_num_pg_by_osd(qi.id);

    dump_item(qi, reweight, kb, kb_used,
	      kb_used_data, kb_used_omap, kb_used_meta,
	      kb_avail, util, var, num_pgs, f);

    if (!qi.is_bucket() && reweight > 0) {
      if (min_var < 0 || var < min_var)
	min_var = var;
      if (max_var < 0 || var > max_var)
	max_var = var;

      double dev = util - average_util;
      dev *= dev;
      stddev += reweight * dev;
      sum += reweight;
    }
  }

  virtual void dump_item(const CrushTreeDumper::Item &qi,
			 float &reweight,
			 int64_t kb,
			 int64_t kb_used,
			 int64_t kb_used_data,
			 int64_t kb_used_omap,
			 int64_t kb_used_meta,
			 int64_t kb_avail,
			 double& util,
			 double& var,
			 const size_t num_pgs,
			 F *f) = 0;

  double dev() {
    return sum > 0 ? sqrt(stddev / sum) : 0;
  }

  double average_utilization() {
    int64_t kb = 0, kb_used = 0;
    for (int i = 0; i < osdmap->get_max_osd(); i++) {
      if (!osdmap->exists(i) ||
           osdmap->get_weight(i) == 0 ||
          !should_dump(i))
	continue;
      int64_t kb_i, kb_used_i, kb_used_data_i, kb_used_omap_i, kb_used_meta_i,
	kb_avail_i;
      if (get_osd_utilization(i, &kb_i, &kb_used_i, &kb_used_data_i,
			      &kb_used_omap_i, &kb_used_meta_i, &kb_avail_i)) {
	kb += kb_i;
	kb_used += kb_used_i;
      }
    }
    return kb > 0 ? 100.0 * (double)kb_used / (double)kb : 0;
  }

  bool get_osd_utilization(int id, int64_t* kb, int64_t* kb_used,
			   int64_t* kb_used_data,
			   int64_t* kb_used_omap,
			   int64_t* kb_used_meta,
			   int64_t* kb_avail) const {
    const osd_stat_t *p = pgmap.get_osd_stat(id);
    if (!p) return false;
    *kb = p->statfs.kb();
    *kb_used = p->statfs.kb_used_raw();
    *kb_used_data = p->statfs.kb_used_data();
    *kb_used_omap = p->statfs.kb_used_omap();
    *kb_used_meta = p->statfs.kb_used_internal_metadata();
    *kb_avail = p->statfs.kb_avail();
    
    return true;
  }

  bool get_bucket_utilization(int id, int64_t* kb, int64_t* kb_used,
			      int64_t* kb_used_data,
			      int64_t* kb_used_omap,
			      int64_t* kb_used_meta,
			      int64_t* kb_avail) const {
    if (id >= 0) {
      if (osdmap->is_out(id) || !should_dump(id)) {
        *kb = 0;
        *kb_used = 0;
	*kb_used_data = 0;
	*kb_used_omap = 0;
	*kb_used_meta = 0;
        *kb_avail = 0;
        return true;
      }
      return get_osd_utilization(id, kb, kb_used, kb_used_data,
				 kb_used_omap, kb_used_meta, kb_avail);
    }

    *kb = 0;
    *kb_used = 0;
    *kb_used_data = 0;
    *kb_used_omap = 0;
    *kb_used_meta = 0;
    *kb_avail = 0;

    for (int k = osdmap->crush->get_bucket_size(id) - 1; k >= 0; k--) {
      int item = osdmap->crush->get_bucket_item(id, k);
      int64_t kb_i = 0, kb_used_i = 0, kb_used_data_i = 0,
	kb_used_omap_i = 0, kb_used_meta_i = 0, kb_avail_i = 0;
      if (!get_bucket_utilization(item, &kb_i, &kb_used_i,
				  &kb_used_data_i, &kb_used_omap_i,
				  &kb_used_meta_i, &kb_avail_i))
	return false;
      *kb += kb_i;
      *kb_used += kb_used_i;
      *kb_used_data += kb_used_data_i;
      *kb_used_omap += kb_used_omap_i;
      *kb_used_meta += kb_used_meta_i;
      *kb_avail += kb_avail_i;
    }
    return true;
  }

protected:
  const OSDMap *osdmap;
  const PGMap& pgmap;
  bool tree;
  double average_util;
  double min_var;
  double max_var;
  double stddev;
  double sum;
  int class_id = -1;
  set<int> allowed;
  set<int> dumped_osds;
};


class OSDUtilizationPlainDumper : public OSDUtilizationDumper<TextTable> {
public:
  typedef OSDUtilizationDumper<TextTable> Parent;

  OSDUtilizationPlainDumper(const CrushWrapper *crush, const OSDMap *osdmap,
                            const PGMap& pgmap, bool tree,
                            const string& filter) :
    Parent(crush, osdmap, pgmap, tree, filter) {}

  void dump(TextTable *tbl) {
    tbl->define_column("ID", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("CLASS", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("WEIGHT", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("REWEIGHT", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("SIZE", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("RAW USE", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("DATA", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("OMAP", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("META", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("AVAIL", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("%USE", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("VAR", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("PGS", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("STATUS", TextTable::LEFT, TextTable::RIGHT);
    if (tree)
      tbl->define_column("TYPE NAME", TextTable::LEFT, TextTable::LEFT);

    Parent::dump(tbl);

    dump_stray(tbl);

    auto sum = pgmap.get_osd_sum(get_dumped_osds());
    *tbl << ""
	 << ""
	 << "" << "TOTAL"
	 << byte_u_t(sum.statfs.total)
	 << byte_u_t(sum.statfs.get_used_raw())
	 << byte_u_t(sum.statfs.allocated)
	 << byte_u_t(sum.statfs.omap_allocated)
	 << byte_u_t(sum.statfs.internal_metadata)
	 << byte_u_t(sum.statfs.available)
	 << lowprecision_t(average_util)
	 << ""
   << sum.num_pgs
	 << TextTable::endrow;
  }

protected:
  struct lowprecision_t {
    float v;
    explicit lowprecision_t(float _v) : v(_v) {}
  };
  friend std::ostream &operator<<(ostream& out, const lowprecision_t& v);

  using OSDUtilizationDumper<TextTable>::dump_item;
  void dump_item(const CrushTreeDumper::Item &qi,
			 float &reweight,
			 int64_t kb,
			 int64_t kb_used,
			 int64_t kb_used_data,
			 int64_t kb_used_omap,
			 int64_t kb_used_meta,
			 int64_t kb_avail,
			 double& util,
			 double& var,
			 const size_t num_pgs,
			 TextTable *tbl) override {
    const char *c = crush->get_item_class(qi.id);
    if (!c)
      c = "";
    *tbl << qi.id
	 << c
	 << weightf_t(qi.weight)
	 << weightf_t(reweight)
	 << byte_u_t(kb << 10)
	 << byte_u_t(kb_used << 10)
	 << byte_u_t(kb_used_data << 10)
	 << byte_u_t(kb_used_omap << 10)
	 << byte_u_t(kb_used_meta << 10)
	 << byte_u_t(kb_avail << 10)
	 << lowprecision_t(util)
	 << lowprecision_t(var);

    if (qi.is_bucket()) {
      *tbl << "-";
      *tbl << "";
    } else {
      *tbl << num_pgs;
      if (osdmap->is_up(qi.id)) {
        *tbl << "up";
      } else if (osdmap->is_destroyed(qi.id)) {
        *tbl << "destroyed";
      } else {
        *tbl << "down";
      }
    }

    if (tree) {
      ostringstream name;
      for (int k = 0; k < qi.depth; k++)
	name << "    ";
      if (qi.is_bucket()) {
	int type = crush->get_bucket_type(qi.id);
	name << crush->get_type_name(type) << " "
	     << crush->get_item_name(qi.id);
      } else {
	name << "osd." << qi.id;
      }
      *tbl << name.str();
    }

    *tbl << TextTable::endrow;
  }

public:
  string summary() {
    ostringstream out;
    out << "MIN/MAX VAR: " << lowprecision_t(min_var)
	<< "/" << lowprecision_t(max_var) << "  "
	<< "STDDEV: " << lowprecision_t(dev());
    return out.str();
  }
};

ostream& operator<<(ostream& out,
		    const OSDUtilizationPlainDumper::lowprecision_t& v)
{
  if (v.v < -0.01) {
    return out << "-";
  } else if (v.v < 0.001) {
    return out << "0";
  } else {
    std::streamsize p = out.precision();
    return out << std::fixed << std::setprecision(2) << v.v << std::setprecision(p);
  }
}

class OSDUtilizationFormatDumper : public OSDUtilizationDumper<Formatter> {
public:
  typedef OSDUtilizationDumper<Formatter> Parent;

  OSDUtilizationFormatDumper(const CrushWrapper *crush, const OSDMap *osdmap,
                             const PGMap& pgmap, bool tree,
                             const string& filter) :
    Parent(crush, osdmap, pgmap, tree, filter) {}

  void dump(Formatter *f) {
    f->open_array_section("nodes");
    Parent::dump(f);
    f->close_section();

    f->open_array_section("stray");
    dump_stray(f);
    f->close_section();
  }

protected:
  using OSDUtilizationDumper<Formatter>::dump_item;
  void dump_item(const CrushTreeDumper::Item &qi,
		 float &reweight,
		 int64_t kb,
		 int64_t kb_used,
		 int64_t kb_used_data,
		 int64_t kb_used_omap,
		 int64_t kb_used_meta,
		 int64_t kb_avail,
		 double& util,
		 double& var,
		 const size_t num_pgs,
		 Formatter *f) override {
    f->open_object_section("item");
    CrushTreeDumper::dump_item_fields(crush, weight_set_names, qi, f);
    f->dump_float("reweight", reweight);
    f->dump_int("kb", kb);
    f->dump_int("kb_used", kb_used);
    f->dump_int("kb_used_data", kb_used_data);
    f->dump_int("kb_used_omap", kb_used_omap);
    f->dump_int("kb_used_meta", kb_used_meta);
    f->dump_int("kb_avail", kb_avail);
    f->dump_float("utilization", util);
    f->dump_float("var", var);
    f->dump_unsigned("pgs", num_pgs);
    if (!qi.is_bucket()) {
      if (osdmap->is_up(qi.id)) {
        f->dump_string("status", "up");
      } else if (osdmap->is_destroyed(qi.id)) {
        f->dump_string("status", "destroyed");
      } else {
        f->dump_string("status", "down");
      }
    }
    CrushTreeDumper::dump_bucket_children(crush, qi, f);
    f->close_section();
  }

public:
  void summary(Formatter *f) {
    f->open_object_section("summary");
    auto sum = pgmap.get_osd_sum(get_dumped_osds());
    auto& s = sum.statfs;

    f->dump_int("total_kb", s.kb());
    f->dump_int("total_kb_used", s.kb_used_raw());
    f->dump_int("total_kb_used_data", s.kb_used_data());
    f->dump_int("total_kb_used_omap", s.kb_used_omap());
    f->dump_int("total_kb_used_meta", s.kb_used_internal_metadata());
    f->dump_int("total_kb_avail", s.kb_avail());
    f->dump_float("average_utilization", average_util);
    f->dump_float("min_var", min_var);
    f->dump_float("max_var", max_var);
    f->dump_float("dev", dev());
    f->close_section();
  }
};

void print_osd_utilization(const OSDMap& osdmap,
                           const PGMap& pgmap,
                           ostream& out,
                           Formatter *f,
                           bool tree,
                           const string& filter)
{
  const CrushWrapper *crush = osdmap.crush.get();
  if (f) {
    f->open_object_section("df");
    OSDUtilizationFormatDumper d(crush, &osdmap, pgmap, tree, filter);
    d.dump(f);
    d.summary(f);
    f->close_section();
    f->flush(out);
  } else {
    OSDUtilizationPlainDumper d(crush, &osdmap, pgmap, tree, filter);
    TextTable tbl;
    d.dump(&tbl);
    out << tbl << d.summary() << "\n";
  }
}

void OSDMap::check_health(CephContext *cct,
			  health_check_map_t *checks) const
{
  int num_osds = get_num_osds();

  // OSD_DOWN
  // OSD_$subtree_DOWN
  // OSD_ORPHAN
  if (num_osds >= 0) {
    int num_in_osds = 0;
    int num_down_in_osds = 0;
    set<int> osds;
    set<int> down_in_osds;
    set<int> up_in_osds;
    set<int> subtree_up;
    unordered_map<int, set<int> > subtree_type_down;
    unordered_map<int, int> num_osds_subtree;
    int max_type = crush->get_max_type_id();

    for (int i = 0; i < get_max_osd(); i++) {
      if (!exists(i)) {
        if (crush->item_exists(i)) {
          osds.insert(i);
        }
	continue;
      }
      if (is_out(i) || (osd_state[i] & CEPH_OSD_NEW))
        continue;
      ++num_in_osds;
      if (down_in_osds.count(i) || up_in_osds.count(i))
	continue;
      if (!is_up(i)) {
	down_in_osds.insert(i);
	int parent_id = 0;
	int current = i;
	for (int type = 0; type <= max_type; type++) {
	  if (!crush->get_type_name(type))
	    continue;
	  int r = crush->get_immediate_parent_id(current, &parent_id);
	  if (r == -ENOENT)
	    break;
	  // break early if this parent is already marked as up
	  if (subtree_up.count(parent_id))
	    break;
	  type = crush->get_bucket_type(parent_id);
	  if (!subtree_type_is_down(
		cct, parent_id, type,
		&down_in_osds, &up_in_osds, &subtree_up, &subtree_type_down))
	    break;
	  current = parent_id;
	}
      }
    }

    // calculate the number of down osds in each down subtree and
    // store it in num_osds_subtree
    for (int type = 1; type <= max_type; type++) {
      if (!crush->get_type_name(type))
	continue;
      for (auto j = subtree_type_down[type].begin();
	   j != subtree_type_down[type].end();
	   ++j) {
	list<int> children;
	int num = 0;
	int num_children = crush->get_children(*j, &children);
	if (num_children == 0)
	  continue;
	for (auto l = children.begin(); l != children.end(); ++l) {
	  if (*l >= 0) {
	    ++num;
	  } else if (num_osds_subtree[*l] > 0) {
	    num = num + num_osds_subtree[*l];
	  }
	}
	num_osds_subtree[*j] = num;
      }
    }
    num_down_in_osds = down_in_osds.size();
    ceph_assert(num_down_in_osds <= num_in_osds);
    if (num_down_in_osds > 0) {
      // summary of down subtree types and osds
      for (int type = max_type; type > 0; type--) {
	if (!crush->get_type_name(type))
	  continue;
	if (subtree_type_down[type].size() > 0) {
	  ostringstream ss;
	  ss << subtree_type_down[type].size() << " "
	     << crush->get_type_name(type);
	  if (subtree_type_down[type].size() > 1) {
	    ss << "s";
	  }
	  int sum_down_osds = 0;
	  for (auto j = subtree_type_down[type].begin();
	       j != subtree_type_down[type].end();
	       ++j) {
	    sum_down_osds = sum_down_osds + num_osds_subtree[*j];
	  }
          ss << " (" << sum_down_osds << " osds) down";
	  string err = string("OSD_") +
	    string(crush->get_type_name(type)) + "_DOWN";
	  boost::to_upper(err);
	  auto& d = checks->add(err, HEALTH_WARN, ss.str(),
				subtree_type_down[type].size());
	  for (auto j = subtree_type_down[type].rbegin();
	       j != subtree_type_down[type].rend();
	       ++j) {
	    ostringstream ss;
	    ss << crush->get_type_name(type);
	    ss << " ";
	    ss << crush->get_item_name(*j);
	    // at the top level, do not print location
	    if (type != max_type) {
              ss << " (";
              ss << crush->get_full_location_ordered_string(*j);
              ss << ")";
	    }
	    int num = num_osds_subtree[*j];
	    ss << " (" << num << " osds)";
	    ss << " is down";
	    d.detail.push_back(ss.str());
	  }
	}
      }
      ostringstream ss;
      ss << down_in_osds.size() << " osds down";
      auto& d = checks->add("OSD_DOWN", HEALTH_WARN, ss.str(),
			    down_in_osds.size());
      for (auto it = down_in_osds.begin(); it != down_in_osds.end(); ++it) {
	ostringstream ss;
	ss << "osd." << *it << " (";
	ss << crush->get_full_location_ordered_string(*it);
	ss << ") is down";
	d.detail.push_back(ss.str());
      }
    }

    if (!osds.empty()) {
      ostringstream ss;
      ss << osds.size() << " osds exist in the crush map but not in the osdmap";
      auto& d = checks->add("OSD_ORPHAN", HEALTH_WARN, ss.str(),
			    osds.size());
      for (auto osd : osds) {
	ostringstream ss;
	ss << "osd." << osd << " exists in crush map but not in osdmap";
	d.detail.push_back(ss.str());
      }
    }
  }

  std::list<std::string> scrub_messages;
  bool noscrub = false, nodeepscrub = false;
  for (const auto &p : pools) {
    if (p.second.flags & pg_pool_t::FLAG_NOSCRUB) {
      ostringstream ss;
      ss << "Pool " << get_pool_name(p.first) << " has noscrub flag";
      scrub_messages.push_back(ss.str());
      noscrub = true;
    }
    if (p.second.flags & pg_pool_t::FLAG_NODEEP_SCRUB) {
      ostringstream ss;
      ss << "Pool " << get_pool_name(p.first) << " has nodeep-scrub flag";
      scrub_messages.push_back(ss.str());
      nodeepscrub = true;
    }
  }
  if (noscrub || nodeepscrub) {
    string out = "";
    out += noscrub ? string("noscrub") + (nodeepscrub ? ", " : "") : "";
    out += nodeepscrub ? "nodeep-scrub" : "";
    auto& d = checks->add("POOL_SCRUB_FLAGS", HEALTH_OK,
			  "Some pool(s) have the " + out + " flag(s) set", 0);
    d.detail.splice(d.detail.end(), scrub_messages);
  }

  // OSD_OUT_OF_ORDER_FULL
  {
    // An osd could configure failsafe ratio, to something different
    // but for now assume it is the same here.
    float fsr = cct->_conf->osd_failsafe_full_ratio;
    if (fsr > 1.0) fsr /= 100;
    float fr = get_full_ratio();
    float br = get_backfillfull_ratio();
    float nr = get_nearfull_ratio();

    list<string> detail;
    // These checks correspond to how OSDService::check_full_status() in an OSD
    // handles the improper setting of these values.
    if (br < nr) {
      ostringstream ss;
      ss << "backfillfull_ratio (" << br
	 << ") < nearfull_ratio (" << nr << "), increased";
      detail.push_back(ss.str());
      br = nr;
    }
    if (fr < br) {
      ostringstream ss;
      ss << "full_ratio (" << fr << ") < backfillfull_ratio (" << br
	 << "), increased";
      detail.push_back(ss.str());
      fr = br;
    }
    if (fsr < fr) {
      ostringstream ss;
      ss << "osd_failsafe_full_ratio (" << fsr << ") < full_ratio (" << fr
	 << "), increased";
      detail.push_back(ss.str());
    }
    if (!detail.empty()) {
      auto& d = checks->add("OSD_OUT_OF_ORDER_FULL", HEALTH_ERR,
			    "full ratio(s) out of order", 0);
      d.detail.swap(detail);
    }
  }

  // OSD_FULL
  // OSD_NEARFULL
  // OSD_BACKFILLFULL
  // OSD_FAILSAFE_FULL
  {
    set<int> full, backfillfull, nearfull;
    get_full_osd_counts(&full, &backfillfull, &nearfull);
    if (full.size()) {
      ostringstream ss;
      ss << full.size() << " full osd(s)";
      auto& d = checks->add("OSD_FULL", HEALTH_ERR, ss.str(), full.size());
      for (auto& i: full) {
	ostringstream ss;
	ss << "osd." << i << " is full";
	d.detail.push_back(ss.str());
      }
    }
    if (backfillfull.size()) {
      ostringstream ss;
      ss << backfillfull.size() << " backfillfull osd(s)";
      auto& d = checks->add("OSD_BACKFILLFULL", HEALTH_WARN, ss.str(),
			    backfillfull.size());
      for (auto& i: backfillfull) {
	ostringstream ss;
	ss << "osd." << i << " is backfill full";
	d.detail.push_back(ss.str());
      }
    }
    if (nearfull.size()) {
      ostringstream ss;
      ss << nearfull.size() << " nearfull osd(s)";
      auto& d = checks->add("OSD_NEARFULL", HEALTH_WARN, ss.str(), nearfull.size());
      for (auto& i: nearfull) {
	ostringstream ss;
	ss << "osd." << i << " is near full";
	d.detail.push_back(ss.str());
      }
    }
  }

  // OSDMAP_FLAGS
  {
    // warn about flags
    uint64_t warn_flags =
      CEPH_OSDMAP_PAUSERD |
      CEPH_OSDMAP_PAUSEWR |
      CEPH_OSDMAP_PAUSEREC |
      CEPH_OSDMAP_NOUP |
      CEPH_OSDMAP_NODOWN |
      CEPH_OSDMAP_NOIN |
      CEPH_OSDMAP_NOOUT |
      CEPH_OSDMAP_NOBACKFILL |
      CEPH_OSDMAP_NORECOVER |
      CEPH_OSDMAP_NOSCRUB |
      CEPH_OSDMAP_NODEEP_SCRUB |
      CEPH_OSDMAP_NOTIERAGENT |
      CEPH_OSDMAP_NOSNAPTRIM |
      CEPH_OSDMAP_NOREBALANCE;
    if (test_flag(warn_flags)) {
      ostringstream ss;
      string s = get_flag_string(get_flags() & warn_flags);
      ss << s << " flag(s) set";
      checks->add("OSDMAP_FLAGS", HEALTH_WARN, ss.str(),
		  s.size() /* kludgey but sufficient */);
    }
  }

  // OSD_FLAGS
  {
    list<string> detail;
    const unsigned flags =
      CEPH_OSD_NOUP |
      CEPH_OSD_NOIN |
      CEPH_OSD_NODOWN |
      CEPH_OSD_NOOUT;
    for (int i = 0; i < max_osd; ++i) {
      if (osd_state[i] & flags) {
	ostringstream ss;
	set<string> states;
	OSDMap::calc_state_set(osd_state[i] & flags, states);
	ss << "osd." << i << " has flags " << states;
	detail.push_back(ss.str());
      }
    }
    for (auto& i : crush_node_flags) {
      if (i.second && crush->item_exists(i.first)) {
	ostringstream ss;
	set<string> states;
	OSDMap::calc_state_set(i.second, states);
	int t = i.first >= 0 ? 0 : crush->get_bucket_type(i.first);
	const char *tn = crush->get_type_name(t);
	ss << (tn ? tn : "node") << " "
	   << crush->get_item_name(i.first) << " has flags " << states;
	detail.push_back(ss.str());
      }
    }
    for (auto& i : device_class_flags) {
      const char* class_name = crush->get_class_name(i.first);
      if (i.second && class_name) {
        ostringstream ss;
        set<string> states;
        OSDMap::calc_state_set(i.second, states);
        ss << "device class '" << class_name << "' has flags " << states;
        detail.push_back(ss.str());
      }
    }
    if (!detail.empty()) {
      ostringstream ss;
      ss << detail.size() << " OSDs or CRUSH nodes/device-classes have one or more of these flags set: NOUP, NODOWN, NOIN, NOOUT";
      auto& d = checks->add("OSD_FLAGS", HEALTH_WARN, ss.str(), detail.size());
      d.detail.swap(detail);
    }
  }

  // OLD_CRUSH_TUNABLES
  if (cct->_conf->mon_warn_on_legacy_crush_tunables) {
    string min = crush->get_min_required_version();
    if (min < cct->_conf->mon_crush_min_required_version) {
      ostringstream ss;
      ss << "crush map has legacy tunables (require " << min
	 << ", min is " << cct->_conf->mon_crush_min_required_version << ")";
      auto& d = checks->add("OLD_CRUSH_TUNABLES", HEALTH_WARN, ss.str(), 0);
      d.detail.push_back("see http://docs.ceph.com/en/latest/rados/operations/crush-map/#tunables");
    }
  }

  // OLD_CRUSH_STRAW_CALC_VERSION
  if (cct->_conf->mon_warn_on_crush_straw_calc_version_zero) {
    if (crush->get_straw_calc_version() == 0) {
      ostringstream ss;
      ss << "crush map has straw_calc_version=0";
      auto& d = checks->add("OLD_CRUSH_STRAW_CALC_VERSION", HEALTH_WARN, ss.str(), 0);
      d.detail.push_back(
	"see http://docs.ceph.com/en/latest/rados/operations/crush-map/#tunables");
    }
  }

  // CACHE_POOL_NO_HIT_SET
  if (cct->_conf->mon_warn_on_cache_pools_without_hit_sets) {
    list<string> detail;
    for (auto p = pools.cbegin(); p != pools.cend(); ++p) {
      const pg_pool_t& info = p->second;
      if (info.cache_mode_requires_hit_set() &&
	  info.hit_set_params.get_type() == HitSet::TYPE_NONE) {
	ostringstream ss;
	ss << "pool '" << get_pool_name(p->first)
	   << "' with cache_mode " << info.get_cache_mode_name()
	   << " needs hit_set_type to be set but it is not";
	detail.push_back(ss.str());
      }
    }
    if (!detail.empty()) {
      ostringstream ss;
      ss << detail.size() << " cache pools are missing hit_sets";
      auto& d = checks->add("CACHE_POOL_NO_HIT_SET", HEALTH_WARN, ss.str(),
			    detail.size());
      d.detail.swap(detail);
    }
  }

  // OSD_NO_SORTBITWISE
  if (!test_flag(CEPH_OSDMAP_SORTBITWISE)) {
    ostringstream ss;
    ss << "'sortbitwise' flag is not set";
    checks->add("OSD_NO_SORTBITWISE", HEALTH_WARN, ss.str(), 0);
  }

  // OSD_UPGRADE_FINISHED
  if (auto require_release = pending_require_osd_release()) {
    ostringstream ss;
    ss << "all OSDs are running " << *require_release << " or later but"
       << " require_osd_release < " << *require_release;
    auto& d = checks->add("OSD_UPGRADE_FINISHED", HEALTH_WARN, ss.str(), 0);
    d.detail.push_back(ss.str());
  }

  // POOL_NEARFULL/BACKFILLFULL/FULL
  {
    list<string> full_detail, backfillfull_detail, nearfull_detail;
    for (auto it : get_pools()) {
      const pg_pool_t &pool = it.second;
      const string& pool_name = get_pool_name(it.first);
      if (pool.has_flag(pg_pool_t::FLAG_FULL)) {
	stringstream ss;
        if (pool.has_flag(pg_pool_t::FLAG_FULL_QUOTA)) {
          // may run out of space too,
          // but we want EQUOTA taking precedence
          ss << "pool '" << pool_name << "' is full (running out of quota)";
        } else {
          ss << "pool '" << pool_name << "' is full (no space)";
        }
	full_detail.push_back(ss.str());
      } else if (pool.has_flag(pg_pool_t::FLAG_BACKFILLFULL)) {
        stringstream ss;
        ss << "pool '" << pool_name << "' is backfillfull";
        backfillfull_detail.push_back(ss.str());
      } else if (pool.has_flag(pg_pool_t::FLAG_NEARFULL)) {
        stringstream ss;
        ss << "pool '" << pool_name << "' is nearfull";
        nearfull_detail.push_back(ss.str());
      }
    }
    if (!full_detail.empty()) {
      ostringstream ss;
      ss << full_detail.size() << " pool(s) full";
      auto& d = checks->add("POOL_FULL", HEALTH_WARN, ss.str(), full_detail.size());
      d.detail.swap(full_detail);
    }
    if (!backfillfull_detail.empty()) {
      ostringstream ss;
      ss << backfillfull_detail.size() << " pool(s) backfillfull";
      auto& d = checks->add("POOL_BACKFILLFULL", HEALTH_WARN, ss.str(),
			    backfillfull_detail.size());
      d.detail.swap(backfillfull_detail);
    }
    if (!nearfull_detail.empty()) {
      ostringstream ss;
      ss << nearfull_detail.size() << " pool(s) nearfull";
      auto& d = checks->add("POOL_NEARFULL", HEALTH_WARN, ss.str(),
			    nearfull_detail.size());
      d.detail.swap(nearfull_detail);
    }
  }

  // POOL_PG_NUM_NOT_POWER_OF_TWO
  if (cct->_conf.get_val<bool>("mon_warn_on_pool_pg_num_not_power_of_two")) {
    list<string> detail;
    for (auto it : get_pools()) {
      if (!std::has_single_bit(it.second.get_pg_num_target())) {
	ostringstream ss;
	ss << "pool '" << get_pool_name(it.first)
	   << "' pg_num " << it.second.get_pg_num_target()
	   << " is not a power of two";
	detail.push_back(ss.str());
      }
    }
    if (!detail.empty()) {
      ostringstream ss;
      ss << detail.size() << " pool(s) have non-power-of-two pg_num";
      auto& d = checks->add("POOL_PG_NUM_NOT_POWER_OF_TWO", HEALTH_WARN,
			    ss.str(), detail.size());
      d.detail.swap(detail);
    }
  }

  // POOL_NO_REDUNDANCY
  if (cct->_conf.get_val<bool>("mon_warn_on_pool_no_redundancy"))
  {
    list<string> detail;
    for (auto it : get_pools()) {
      if (it.second.get_size() == 1) {
        ostringstream ss;
        ss << "pool '" << get_pool_name(it.first)
           << "' has no replicas configured";
        detail.push_back(ss.str());
      }
    }
    if (!detail.empty()) {
      ostringstream ss;
      ss << detail.size() << " pool(s) have no replicas configured";
      auto& d = checks->add("POOL_NO_REDUNDANCY", HEALTH_WARN,
        ss.str(), detail.size());
      d.detail.swap(detail);
    }
  }

  // DEGRADED STRETCH MODE
  if (cct->_conf.get_val<bool>("mon_warn_on_degraded_stretch_mode")) {
    if (recovering_stretch_mode) {
      stringstream ss;
      ss << "We are recovering stretch mode buckets, only requiring "
	 << degraded_stretch_mode << " of " << stretch_bucket_count << " buckets to peer" ;
      checks->add("RECOVERING_STRETCH_MODE", HEALTH_WARN,
			    ss.str(), 0);
    } else if (degraded_stretch_mode) {
      stringstream ss;
      ss << "We are missing stretch mode buckets, only requiring "
	 << degraded_stretch_mode << " of " << stretch_bucket_count << " buckets to peer" ;
      checks->add("DEGRADED_STRETCH_MODE", HEALTH_WARN,
			    ss.str(), 0);
    }
  }
  // INCORRECT_NUM_BUCKETS_STRETCH_MODE
  if (stretch_mode_enabled) {
    vector<int> subtrees;
    crush->get_subtree_of_type(stretch_mode_bucket, &subtrees);
    if (subtrees.size() != 2) {
      stringstream ss;
      ss << "Stretch mode buckets != 2";
      checks->add("INCORRECT_NUM_BUCKETS_STRETCH_MODE", HEALTH_WARN, ss.str(), 0);
      return;
    }
    // STRETCH_MODE_BUCKET_WEIGHT_IMBALANCE
    int weight1 = crush->get_item_weight(subtrees[0]);
    int weight2 = crush->get_item_weight(subtrees[1]);
    double stretch_max_weight_delta = cct->_conf.get_val<double>("mon_stretch_max_bucket_weight_delta");
    stringstream ss;
    if (abs(weight1 - weight2) >
      (stretch_max_weight_delta * std::min(weight1, weight2))) {
      ss << "Stretch mode buckets differ in weight by more than " << (stretch_max_weight_delta * 100) << "%";
      checks->add("STRETCH_MODE_BUCKET_WEIGHT_IMBALANCE", HEALTH_WARN, ss.str(), 0);
    }
  }

  // PUBLIC ADDRESS IS IN SUBNET MASK
  {
    auto public_network = cct->_conf.get_val<std::string>("public_network");

    if (!public_network.empty()) {
      set<int> unreachable;
      get_out_of_subnet_osd_counts(cct, public_network, &unreachable);
      if (unreachable.size()) {
        ostringstream ss;
        ss << unreachable.size()
           << " osds(s) "
           << (unreachable.size() == 1 ? "is" : "are")
           << " not reachable";
        auto& d = checks->add("OSD_UNREACHABLE", HEALTH_ERR, ss.str(), unreachable.size());
        for (auto& i: unreachable) {
          ostringstream ss;
          ss << "osd." << i << "'s public address is not in '" << public_network << "' subnet";
          d.detail.push_back(ss.str());
        }
      }
    }
  }
}

int OSDMap::parse_osd_id_list(const vector<string>& ls, set<int> *out,
			      ostream *ss) const
{
  out->clear();
  for (auto i = ls.begin(); i != ls.end(); ++i) {
    if (i == ls.begin() &&
	(*i == "any" || *i == "all" || *i == "*")) {
      get_all_osds(*out);
      break;
    }
    long osd = ceph::common::parse_osd_id(i->c_str(), ss);
    if (osd < 0) {
      *ss << "invalid osd id '" << *i << "'";
      return -EINVAL;
    }
    out->insert(osd);
  }
  return 0;
}

// 为心跳补选其他故障域的在线设备，尽量分散故障报告来源。
void OSDMap::get_random_up_osds_by_subtree(int n,     // whoami
                                           string &subtree,
                                           int limit, // how many
                                           set<int> skip,
                                           set<int> *want) const {
  // 没有剩余名额时不再查询拓扑。
  if (limit <= 0)
    return;
  // 配置必须解析为桶层级，叶子类型和未知类型均不参与抽取。
  int subtree_type = crush->get_type_id(subtree);
  if (subtree_type < 1)
    return;
  vector<int> subtrees;
  // 收集该类型的所有子树，随机打乱故障域的访问顺序。
  crush->get_subtree_of_type(subtree_type, &subtrees);
  std::random_device rd;
  std::default_random_engine rng{rd()};
  std::shuffle(subtrees.begin(), subtrees.end(), rng);
  // 每个候选子树最多选一个设备，名额用完即停。
  for (auto s : subtrees) {
    if (limit <= 0)
      break;
    // 排除本机所在子树，避免补选同一故障域内的节点。
    if (crush->subtree_contains(s, n))
      continue;
    vector<int> osds;
    // 从其余故障域展开类型为零的叶子设备。
    crush->get_children_of_type(s, 0, &osds);
    if (osds.empty())
      continue;
    vector<int> up_osds;
    // 只保留在线且不在调用方排除集合中的设备。
    for (auto o : osds) {
      if (is_up(o) && !skip.count(o))
        up_osds.push_back(o);
    }
    // 没有合适设备的子树不消耗名额。
    if (up_osds.empty())
      continue;
    auto it = up_osds.begin();
    // 域内按本机编号取模选取一个候选，随机性来自前面的域顺序。
    std::advance(it, (n % up_osds.size()));
    want->insert(*it);
    --limit;
  }
}

// 按池冗余布局估算每单位逻辑数据对应的原始存储量。
float OSDMap::pool_raw_used_rate(int64_t poolid) const
{
  const pg_pool_t *pool = get_pg_pool(poolid);
  // 调用方必须传入当前地图中存在的池。
  ceph_assert(pool != nullptr);

  switch (pool->get_type()) {
  case pg_pool_t::TYPE_REPLICATED:
    // 复制池的每份逻辑数据按完整副本数放大。
    return pool->get_size();
  case pg_pool_t::TYPE_ERASURE:
  {
    // 纠删码池从所引用的配置读取数据分片数和校验分片数。
    auto& ecp =
      get_erasure_code_profile(pool->erasure_code_profile);
    auto pm = ecp.find("m");
    auto pk = ecp.find("k");
    // 两个参数都存在才能计算每区的编码开销。
    if (pm != ecp.end() && pk != ecp.end()) {
      int k = atoi(pk->second.c_str());
      int m = atoi(pm->second.c_str());
      int mk = m + k;
      ceph_assert(mk != 0);
      ceph_assert(k != 0);
      // 单区放大倍数为总分片数除以数据分片数，再乘区域数。
      return (float)mk * pool->get_num_zones() / k;
    } else {
      // 缺少编码参数时返回零，不能据此推断没有存储成本。
      return 0.0;
    }
  }
  break;
  default:
    ceph_abort_msg("unrecognized pool type");
  }
}

// 汇总设备所在 CRUSH 路径上各级桶的限制位。
unsigned OSDMap::get_osd_crush_node_flags(int osd) const
{
  unsigned flags = 0;
  // 没有节点策略时跳过完整位置查询。
  if (!crush_node_flags.empty()) {
    // the map will contain type -> name
    std::map<std::string,std::string> ploc = crush->get_full_location(osd);
    // 位置表给出层级名称，先反查桶编号才能索引策略。
    for (auto& i : ploc) {
      int id = crush->get_item_id(i.second);
      auto p = crush_node_flags.find(id);
      // 各祖先桶的禁令按位合并，下级未设置不会取消上级限制。
      if (p != crush_node_flags.end()) {
	flags |= p->second;
      }
    }
  }
  return flags;
}

// 只取指定节点直接设置的标志，查不到时返回零。
unsigned OSDMap::get_crush_node_flags(int id) const
{
  unsigned flags = 0;
  auto it = crush_node_flags.find(id);
  if (it != crush_node_flags.end())
    flags = it->second;
  return flags;
}

// 按设备类编号读取独立策略，未配置的类不额外施加限制。
unsigned OSDMap::get_device_class_flags(int id) const
{
  unsigned flags = 0;
  auto it = device_class_flags.find(id);
  if (it != device_class_flags.end())
    flags = it->second;
  return flags;
}

std::optional<std::string> OSDMap::pending_require_osd_release() const
{
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_VAMPIRE) &&
      require_osd_release < ceph_release_t::vampire) {
    return "vampire";
  }
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_UMBRELLA) &&
      require_osd_release < ceph_release_t::umbrella) {
    return "umbrella";
  }
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_TENTACLE) &&
      require_osd_release < ceph_release_t::tentacle) {
    return "tentacle";
  }
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_SQUID) &&
      require_osd_release < ceph_release_t::squid) {
    return "squid";
  }
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_REEF) &&
      require_osd_release < ceph_release_t::reef) {
    return "reef";
  }
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_QUINCY) &&
      require_osd_release < ceph_release_t::quincy) {
    return "quincy";
  }
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_PACIFIC) &&
      require_osd_release < ceph_release_t::pacific) {
    return "pacific";
  }
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_OCTOPUS) &&
      require_osd_release < ceph_release_t::octopus) {
    return "octopus";
  }
  if (HAVE_FEATURE(get_up_osd_features(), SERVER_NAUTILUS) &&
      require_osd_release < ceph_release_t::nautilus) {
    return "nautilus";
  }

  return std::nullopt;
}
