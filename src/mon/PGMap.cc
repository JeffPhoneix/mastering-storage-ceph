// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "PGMap.h"
#include "mon/health_check.h"
#include "common/ceph_context.h"

#include "include/rados.h"

#define dout_subsys ceph_subsys_mon
#include "common/debug.h"
#include "common/Clock.h"
#include "common/Formatter.h"
#include "common/TextTable.h"
#include "global/global_context.h"
#include "include/ceph_features.h"
#include "include/health.h"
#include "include/stringify.h"

#include "osd/osd_types.h"
#include "osd/OSDMap.h"

#include "crush/CrushWrapper.h"

#include <boost/algorithm/string.hpp>
#include <boost/range/adaptor/reversed.hpp>

#include <iomanip> // for std::setw()
#include <sstream>
#include <algorithm>
#include <vector>

#define dout_context g_ceph_context

using std::list;
using std::make_pair;
using std::map;
using std::pair;
using std::ostream;
using std::ostringstream;
using std::set;
using std::string;
using std::stringstream;
using std::vector;

using ceph::bufferlist;
using ceph::fixed_u_to_string;
using ceph::common::cmd_getval;
using ceph::common::cmd_getval_or;
using ceph::common::cmd_putval;

// 三种对象分别登记到 pgmap 内存池，便于区分摘要、完整映射和待应用批次。
MEMPOOL_DEFINE_OBJECT_FACTORY(PGMapDigest, pgmap_digest, pgmap);
MEMPOOL_DEFINE_OBJECT_FACTORY(PGMap, pgmap, pgmap);
MEMPOOL_DEFINE_OBJECT_FACTORY(PGMap::Incremental, pgmap_inc, pgmap);


// ---------------------
// PGMapDigest

// 初始计数由成员默认值给出，派生表等到汇总时再填充。
PGMapDigest::PGMapDigest() noexcept = default;
// 摘要持有的统计容器随对象销毁，无需另行交还报告消息。
PGMapDigest::~PGMapDigest() noexcept = default;

// mgr 写报告和监视器写待提交状态都走此格式，调用方分别提供特性集合。
void PGMapDigest::encode(bufferlist& bl, uint64_t features) const
{
  // NOTE: see PGMap::encode_digest
  // 这里的版本号描述摘要布局，与 PGMap 的统计批次无关。
  uint8_t v = 5;
  // 写端要求具备 Nautilus 服务端特性，缺失时触发断言而非改写旧格式。
  ceph_assert(HAVE_FEATURE(features, SERVER_NAUTILUS));
  // 结构头同时记录当前格式和最低兼容版本，结束时再回填长度。
  ENCODE_START(v, 1, bl);
  // 先写 PG 总数、活跃数、未知数及 OSD 记录数，接收端可直接计算比例。
  encode(num_pg, bl);
  encode(num_pg_active, bl);
  encode(num_pg_unknown, bl);
  encode(num_osd, bl);
  // 嵌套的池、全局 PG 和设备统计沿用外层指定的编码特性。
  encode(pg_pool_sum, bl, features);
  encode(pg_sum, bl, features);
  encode(osd_sum, bl, features);
  // 保留状态组合、设备角色和池三个维度的计数，省去逐 PG 传输。
  encode(num_pg_by_state, bl);
  encode(num_pg_by_osd, bl);
  encode(num_pg_by_pool, bl);
  // 将各设备已纳入汇总的报告序号一并交给接收方。
  encode(osd_last_seq, bl);
  // 逐池仅传窗口结果、最近采样时间和累计时长，历史队列留在 mgr。
  encode(per_pool_sum_delta, bl, features);
  encode(per_pool_sum_deltas_stamps, bl);
  // 全局统计差和覆盖时长成对写入，供接收端换算速率。
  encode(pg_sum_delta, bl, features);
  encode(stamp_delta, bl);
  // 规则容量由持有 CRUSH 映射和设备明细的一侧预先估算。
  encode(avail_space_by_rule, bl);
  // 传递可供监视器核对的快照清除交集和按设备类汇总的统计。
  encode(purged_snaps, bl);
  encode(osd_sum_by_class, bl, features);
  // 第五版在末尾追加逐池不可用 PG 列表，空列表也要编码。
  encode(pool_pg_unavailable_map, bl);
  // 回填摘要长度，mgrstat 写入事务时会在这段之后追加服务映射。
  ENCODE_FINISH(bl);
}

// 从报告或已提交的 mgrstat 记录中按写入顺序恢复摘要。
void PGMapDigest::decode(bufferlist::const_iterator& p)
{
  // 先检查兼容版本和声明长度，后续解码异常向外传播，已写入的成员不会回滚。
  DECODE_START(5, p);
  // 本实现还要求实际格式至少为第四版，过旧输入会触发断言。
  ceph_assert(struct_v >= 4);
  // 恢复比例计算所需的总数和两个独立的状态计数。
  decode(num_pg, p);
  decode(num_pg_active, p);
  decode(num_pg_unknown, p);
  decode(num_osd, p);
  // 先还原各池和集群总量，再读按状态、设备及池划分的计数。
  decode(pg_pool_sum, p);
  decode(pg_sum, p);
  decode(osd_sum, p);
  decode(num_pg_by_state, p);
  decode(num_pg_by_osd, p);
  decode(num_pg_by_pool, p);
  // 读回以 OSD 编号为下标的报告进度。
  decode(osd_last_seq, p);
  // 分别还原逐池和全局速率窗口的分子与时间基准。
  decode(per_pool_sum_delta, p);
  decode(per_pool_sum_deltas_stamps, p);
  decode(pg_sum_delta, p);
  decode(stamp_delta, p);
  // 直接使用发送方算出的规则容量、快照交集及设备分类汇总。
  decode(avail_space_by_rule, p);
  decode(purged_snaps, p);
  decode(osd_sum_by_class, p);
  // 第四版没有这个尾字段，复用对象解码时此分支也不会清空旧表。
  if (struct_v >= 5) {
    decode(pool_pg_unavailable_map, p);
  }
  // 跳到摘要结束处，留下外层记录的其余内容供调用者继续解码。
  DECODE_FINISH(p);
}

void PGMapDigest::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("num_pg", num_pg);
  f->dump_unsigned("num_pg_active", num_pg_active);
  f->dump_unsigned("num_pg_unknown", num_pg_unknown);
  f->dump_unsigned("num_osd", num_osd);
  f->dump_object("pool_sum", pg_sum);
  f->dump_object("osd_sum", osd_sum);

  f->open_object_section("osd_sum_by_class");
  for (auto& i : osd_sum_by_class) {
    f->dump_object(i.first.c_str(), i.second);
  }
  f->close_section();

  f->open_array_section("pool_stats");
  for (auto& p : pg_pool_sum) {
    f->open_object_section("pool_stat");
    f->dump_int("poolid", p.first);
    auto q = num_pg_by_pool.find(p.first);
    if (q != num_pg_by_pool.end())
      f->dump_unsigned("num_pg", q->second);
    p.second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("osd_stats");
  int i = 0;
  // TODO: this isn't really correct since we can dump non-existent OSDs
  // I dunno what osd_last_seq is set to in that case...
  for (auto& p : osd_last_seq) {
    f->open_object_section("osd_stat");
    f->dump_int("osd", i);
    f->dump_unsigned("seq", p);
    f->close_section();
    ++i;
  }
  f->close_section();
  f->open_array_section("num_pg_by_state");
  for (auto& p : num_pg_by_state) {
    f->open_object_section("count");
    f->dump_string("state", pg_state_string(p.first));
    f->dump_unsigned("num", p.second);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("pool_pg_unavailable_map");
  for (auto& p : pool_pg_unavailable_map) {
    f->open_object_section("pool_pg_unavailable_map");
    f->dump_string("poolid", std::to_string(p.first));
    f->open_array_section("pgs");
    for (const auto& pg : p.second) {
      f->dump_stream("pg") << pg;
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_array_section("num_pg_by_osd");
  for (auto& p : num_pg_by_osd) {
    f->open_object_section("count");
    f->dump_unsigned("osd", p.first);
    f->dump_unsigned("num_primary_pg", p.second.primary);
    f->dump_unsigned("num_acting_pg", p.second.acting);
    f->dump_unsigned("num_up_not_acting_pg", p.second.up_not_acting);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("purged_snaps");
  for (auto& j : purged_snaps) {
    f->open_object_section("pool");
    f->dump_int("pool", j.first);
    f->open_object_section("purged_snaps");
    for (auto i = j.second.begin(); i != j.second.end(); ++i) {
      f->open_object_section("interval");
      f->dump_stream("start") << i.get_start();
      f->dump_stream("length") << i.get_len();
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
}

list<PGMapDigest> PGMapDigest::generate_test_instances()
{
  list<PGMapDigest> ls;
  ls.emplace_back();
  return ls;
}

inline std::string percentify(const float& a) {
  std::stringstream ss;
  if (a < 0.01)
    ss << "0";
  else
    ss << std::fixed << std::setprecision(2) << a;
  return ss.str();
}

void PGMapDigest::print_summary(ceph::Formatter *f, ostream *out) const
{
  if (f)
    f->open_array_section("pgs_by_state");

  // list is descending numeric order (by count)
  std::multimap<int,uint64_t> state_by_count;  // count -> state
  for (auto p = num_pg_by_state.begin();
       p != num_pg_by_state.end();
       ++p) {
    state_by_count.insert(make_pair(p->second, p->first));
  }
  if (f) {
    for (auto p = state_by_count.rbegin();
         p != state_by_count.rend();
         ++p)
    {
      f->open_object_section("pgs_by_state_element");
      f->dump_string("state_name", pg_state_string(p->second));
      f->dump_unsigned("count", p->first);
      f->close_section();
    }
  }
  if (f)
    f->close_section();

  if (f) {
    f->dump_unsigned("num_pgs", num_pg);
    f->dump_unsigned("num_pools", pg_pool_sum.size());
    f->dump_unsigned("num_objects", pg_sum.stats.sum.num_objects);
    f->dump_unsigned("data_bytes", pg_sum.stats.sum.num_bytes);
    f->dump_unsigned("bytes_used", osd_sum.statfs.get_used_raw());
    f->dump_unsigned("bytes_avail", osd_sum.statfs.available);
    f->dump_unsigned("bytes_total", osd_sum.statfs.total);
  } else {
    *out << "    pools:   " << pg_pool_sum.size() << " pools, "
         << num_pg << " pgs\n";
    *out << "    objects: " << si_u_t(pg_sum.stats.sum.num_objects) << " objects, "
         << byte_u_t(pg_sum.stats.sum.num_bytes) << "\n";
    *out << "    usage:   "
         << byte_u_t(osd_sum.statfs.get_used_raw()) << " used, "
         << byte_u_t(osd_sum.statfs.available) << " / "
         << byte_u_t(osd_sum.statfs.total) << " avail\n";
    *out << "    pgs:     ";
  }

  bool pad = false;

  if (num_pg_unknown > 0) {
    float p = (float)num_pg_unknown / (float)num_pg;
    if (f) {
      f->dump_float("unknown_pgs_ratio", p);
    } else {
      char b[20];
      snprintf(b, sizeof(b), "%.3lf", p * 100.0);
      *out << b << "% pgs unknown\n";
      pad = true;
    }
  }

  int num_pg_inactive = num_pg - num_pg_active - num_pg_unknown;
  if (num_pg_inactive > 0) {
    float p = (float)num_pg_inactive / (float)num_pg;
    if (f) {
      f->dump_float("inactive_pgs_ratio", p);
    } else {
      if (pad) {
        *out << "             ";
      }
      char b[20];
      snprintf(b, sizeof(b), "%.3f", p * 100.0);
      *out << b << "% pgs not active\n";
      pad = true;
    }
  }

  list<string> sl;
  overall_recovery_summary(f, &sl);
  if (!f && !sl.empty()) {
    for (auto p = sl.begin(); p != sl.end(); ++p) {
      if (pad) {
        *out << "             ";
      }
      *out << *p << "\n";
      pad = true;
    }
  }
  sl.clear();

  if (!f) {
    unsigned max_width = 1;
    for (auto p = state_by_count.rbegin(); p != state_by_count.rend(); ++p)
    {
      std::stringstream ss;
      ss << p->first;
      max_width = std::max<size_t>(ss.str().size(), max_width);
    }

    for (auto p = state_by_count.rbegin(); p != state_by_count.rend(); ++p)
    {
      if (pad) {
        *out << "             ";
      }
      pad = true;
      out->setf(std::ios::left);
      *out << std::setw(max_width) << p->first
           << " " << pg_state_string(p->second) << "\n";
      out->unsetf(std::ios::left);
    }
  }

  ostringstream ss_rec_io;
  overall_recovery_rate_summary(f, &ss_rec_io);
  ostringstream ss_mig_io;
  overall_migration_rate_summary(f, &ss_mig_io);
  ostringstream ss_client_io;
  overall_client_io_rate_summary(f, &ss_client_io);
  ostringstream ss_cache_io;
  overall_cache_io_rate_summary(f, &ss_cache_io);

  if (!f && (ss_client_io.str().length() || ss_rec_io.str().length()
             || ss_mig_io.str().length() || ss_cache_io.str().length())) {
    *out << "\n \n";
    *out << "  io:\n";
  }

  if (!f && ss_client_io.str().length())
    *out << "    client:   " << ss_client_io.str() << "\n";
  if (!f && ss_rec_io.str().length())
    *out << "    recovery: " << ss_rec_io.str() << "\n";
  if (!f && ss_mig_io.str().length())
    *out << "    migration: " << ss_mig_io.str() << "\n";
  if (!f && ss_cache_io.str().length())
    *out << "    cache:    " << ss_cache_io.str() << "\n";
}

void PGMapDigest::print_oneline_summary(ceph::Formatter *f, ostream *out) const
{
  std::stringstream ss;

  if (f)
    f->open_array_section("num_pg_by_state");
  for (auto p = num_pg_by_state.begin();
       p != num_pg_by_state.end();
       ++p) {
    if (f) {
      f->open_object_section("state");
      f->dump_string("name", pg_state_string(p->first));
      f->dump_unsigned("num", p->second);
      f->close_section();
    }
    if (p != num_pg_by_state.begin())
      ss << ", ";
    ss << p->second << " " << pg_state_string(p->first);
  }
  if (f)
    f->close_section();

  string states = ss.str();
  if (out)
    *out << num_pg << " pgs: "
         << states << "; "
         << byte_u_t(pg_sum.stats.sum.num_bytes) << " data, "
         << byte_u_t(osd_sum.statfs.get_used()) << " used, "
         << byte_u_t(osd_sum.statfs.available) << " / "
         << byte_u_t(osd_sum.statfs.total) << " avail";
  if (f) {
    f->dump_unsigned("num_pgs", num_pg);
    f->dump_unsigned("num_bytes", pg_sum.stats.sum.num_bytes);
    f->dump_int("total_bytes", osd_sum.statfs.total);
    f->dump_int("total_avail_bytes", osd_sum.statfs.available);
    f->dump_int("total_used_bytes", osd_sum.statfs.get_used());
    f->dump_int("total_used_raw_bytes", osd_sum.statfs.get_used_raw());
  }

  // make non-negative; we can get negative values if osds send
  // uncommitted stats and then "go backward" or if they are just
  // buggy/wrong.
  pool_stat_t pos_delta = pg_sum_delta;
  pos_delta.floor(0);
  if (pos_delta.stats.sum.num_rd ||
      pos_delta.stats.sum.num_wr) {
    if (out)
      *out << "; ";
    if (pos_delta.stats.sum.num_rd) {
      int64_t rd = (pos_delta.stats.sum.num_rd_kb << 10) / (double)stamp_delta;
      if (out)
	*out << byte_u_t(rd) << "/s rd, ";
      if (f)
	f->dump_unsigned("read_bytes_sec", rd);
    }
    if (pos_delta.stats.sum.num_wr) {
      int64_t wr = (pos_delta.stats.sum.num_wr_kb << 10) / (double)stamp_delta;
      if (out)
	*out << byte_u_t(wr) << "/s wr, ";
      if (f)
	f->dump_unsigned("write_bytes_sec", wr);
    }
    int64_t iops = (pos_delta.stats.sum.num_rd + pos_delta.stats.sum.num_wr) / (double)stamp_delta;
    if (out)
      *out << si_u_t(iops) << " op/s";
    if (f)
      f->dump_unsigned("io_sec", iops);
  }

  list<string> sl;
  overall_recovery_summary(f, &sl);
  if (out)
    for (auto p = sl.begin(); p != sl.end(); ++p)
      *out << "; " << *p;
  std::stringstream ssr;
  overall_recovery_rate_summary(f, &ssr);
  if (out && ssr.str().length())
    *out << "; " << ssr.str() << " recovering";

  std::stringstream ssm;
  overall_migration_rate_summary(f, &ssm);
  if (out && ssm.str().length())
    *out << "; " << ssm.str() << " migrating";
}

// 为跨站点恢复判断提供四个比例，副本和 PG 各自使用不同分母。
void PGMapDigest::get_recovery_stats(
    double *misplaced_ratio,
    double *degraded_ratio,
    double *inactive_pgs_ratio,
    double *unknown_pgs_ratio) const
{
  // 用对象副本总数归一化降级数，无降级或无有效分母时写零。
  if (pg_sum.stats.sum.num_objects_degraded &&
      pg_sum.stats.sum.num_object_copies > 0) {
    *degraded_ratio = (double)pg_sum.stats.sum.num_objects_degraded /
      (double)pg_sum.stats.sum.num_object_copies;
  } else {
    *degraded_ratio = 0;
  }
  // 错位副本可能仍有完整冗余，OSDMonitor 正常退出跨站点恢复时不要求错位比例归零。
  if (pg_sum.stats.sum.num_objects_misplaced &&
      pg_sum.stats.sum.num_object_copies > 0) {
    *misplaced_ratio = (double)pg_sum.stats.sum.num_objects_misplaced /
      (double)pg_sum.stats.sum.num_object_copies;
  } else {
    *misplaced_ratio = 0;
  }
  // 有 PG 时才做除法，未知状态单列以免与不活跃重复计算。
  if (num_pg > 0) {
    int num_pg_inactive = num_pg - num_pg_active - num_pg_unknown;
    *inactive_pgs_ratio = (double)num_pg_inactive / (double)num_pg;
    *unknown_pgs_ratio = (double)num_pg_unknown / (double)num_pg;
 } else {
    // 空映射没有可用的 PG 分母，两个输出都置零。
    *inactive_pgs_ratio = 0;
    *unknown_pgs_ratio = 0;
  }
}

void PGMapDigest::recovery_summary(ceph::Formatter *f, list<string> *psl,
                             const pool_stat_t& pool_sum) const
{
  if (pool_sum.stats.sum.num_objects_degraded && pool_sum.stats.sum.num_object_copies > 0) {
    double pc = (double)pool_sum.stats.sum.num_objects_degraded /
                (double)pool_sum.stats.sum.num_object_copies * (double)100.0;
    char b[20];
    snprintf(b, sizeof(b), "%.3lf", pc);
    if (f) {
      f->dump_unsigned("degraded_objects", pool_sum.stats.sum.num_objects_degraded);
      f->dump_unsigned("degraded_total", pool_sum.stats.sum.num_object_copies);
      f->dump_float("degraded_ratio", pc / 100.0);
    } else {
      ostringstream ss;
      ss << pool_sum.stats.sum.num_objects_degraded
         << "/" << pool_sum.stats.sum.num_object_copies << " objects degraded (" << b << "%)";
      psl->push_back(ss.str());
    }
  }
  if (pool_sum.stats.sum.num_objects_misplaced && pool_sum.stats.sum.num_object_copies > 0) {
    double pc = (double)pool_sum.stats.sum.num_objects_misplaced /
                (double)pool_sum.stats.sum.num_object_copies * (double)100.0;
    char b[20];
    snprintf(b, sizeof(b), "%.3lf", pc);
    if (f) {
      f->dump_unsigned("misplaced_objects", pool_sum.stats.sum.num_objects_misplaced);
      f->dump_unsigned("misplaced_total", pool_sum.stats.sum.num_object_copies);
      f->dump_float("misplaced_ratio", pc / 100.0);
    } else {
      ostringstream ss;
      ss << pool_sum.stats.sum.num_objects_misplaced
         << "/" << pool_sum.stats.sum.num_object_copies << " objects misplaced (" << b << "%)";
      psl->push_back(ss.str());
    }
  }
  if (pool_sum.stats.sum.num_objects_unfound && pool_sum.stats.sum.num_objects) {
    double pc = (double)pool_sum.stats.sum.num_objects_unfound /
                (double)pool_sum.stats.sum.num_objects * (double)100.0;
    char b[20];
    snprintf(b, sizeof(b), "%.3lf", pc);
    if (f) {
      f->dump_unsigned("unfound_objects", pool_sum.stats.sum.num_objects_unfound);
      f->dump_unsigned("unfound_total", pool_sum.stats.sum.num_objects);
      f->dump_float("unfound_ratio", pc / 100.0);
    } else {
      ostringstream ss;
      ss << pool_sum.stats.sum.num_objects_unfound
         << "/" << pool_sum.stats.sum.num_objects << " objects unfound (" << b << "%)";
      psl->push_back(ss.str());
    }
  }
}

void PGMapDigest::recovery_rate_summary(ceph::Formatter *f, ostream *out,
                                  const pool_stat_t& delta_sum,
                                  utime_t delta_stamp) const
{
  // make non-negative; we can get negative values if osds send
  // uncommitted stats and then "go backward" or if they are just
  // buggy/wrong.
  pool_stat_t pos_delta = delta_sum;
  pos_delta.floor(0);
  if (pos_delta.stats.sum.num_objects_recovered ||
      pos_delta.stats.sum.num_bytes_recovered ||
      pos_delta.stats.sum.num_keys_recovered) {
    int64_t objps = pos_delta.stats.sum.num_objects_recovered / (double)delta_stamp;
    int64_t bps = pos_delta.stats.sum.num_bytes_recovered / (double)delta_stamp;
    int64_t kps = pos_delta.stats.sum.num_keys_recovered / (double)delta_stamp;
    if (f) {
      f->dump_int("recovering_objects_per_sec", objps);
      f->dump_int("recovering_bytes_per_sec", bps);
      f->dump_int("recovering_keys_per_sec", kps);
      f->dump_int("num_objects_recovered", pos_delta.stats.sum.num_objects_recovered);
      f->dump_int("num_bytes_recovered", pos_delta.stats.sum.num_bytes_recovered);
      f->dump_int("num_keys_recovered", pos_delta.stats.sum.num_keys_recovered);
    } else {
      *out << byte_u_t(bps) << "/s";
      if (pos_delta.stats.sum.num_keys_recovered)
	*out << ", " << si_u_t(kps) << " keys/s";
      *out << ", " << si_u_t(objps) << " objects/s";
    }
  }
}

void PGMapDigest::overall_recovery_rate_summary(ceph::Formatter *f, ostream *out) const
{
  recovery_rate_summary(f, out, pg_sum_delta, stamp_delta);
}

void PGMapDigest::overall_recovery_summary(ceph::Formatter *f, list<string> *psl) const
{
  recovery_summary(f, psl, pg_sum);
}

void PGMapDigest::pool_recovery_rate_summary(ceph::Formatter *f, ostream *out,
                                       uint64_t poolid) const
{
  auto p = per_pool_sum_delta.find(poolid);
  if (p == per_pool_sum_delta.end())
    return;

  auto ts = per_pool_sum_deltas_stamps.find(p->first);
  ceph_assert(ts != per_pool_sum_deltas_stamps.end());
  recovery_rate_summary(f, out, p->second.first, ts->second);
}

void PGMapDigest::pool_recovery_summary(ceph::Formatter *f, list<string> *psl,
                                  uint64_t poolid) const
{
  auto p = pg_pool_sum.find(poolid);
  if (p == pg_pool_sum.end())
    return;

  recovery_summary(f, psl, p->second);
}

void PGMapDigest::migration_rate_summary(ceph::Formatter *f,
                                         ostream *out,
                                         const pool_stat_t& delta_sum,
                                         utime_t delta_stamp) const
{
  // make non-negative; we can get negative values if osds send
  // uncommitted stats and then "go backward" or if they are just
  // buggy/wrong.
  pool_stat_t pos_delta = delta_sum;
  pos_delta.floor(0);
  if (pos_delta.stats.sum.num_objects_migrated ||
      pos_delta.stats.sum.num_bytes_migrated) {
    int64_t objps = pos_delta.stats.sum.num_objects_migrated / (double)delta_stamp;
    int64_t bps = pos_delta.stats.sum.num_bytes_migrated / (double)delta_stamp;
    if (f) {
      f->dump_int("migrating_objects_per_sec", objps);
      f->dump_int("migrating_bytes_per_sec", bps);
      f->dump_int("num_objects_migrated", pos_delta.stats.sum.num_objects_migrated);
      f->dump_int("num_bytes_migrated", pos_delta.stats.sum.num_bytes_migrated);
    } else {
      *out << byte_u_t(bps) << "/s";
      *out << ", " << si_u_t(objps) << " objects/s";
    }
  }
}

void PGMapDigest::overall_migration_rate_summary(ceph::Formatter *f, ostream *out) const
{
  migration_rate_summary(f, out, pg_sum_delta, stamp_delta);
}

void PGMapDigest::pool_migration_rate_summary(ceph::Formatter *f, ostream *out,
                                       uint64_t poolid) const
{
  auto p = per_pool_sum_delta.find(poolid);
  if (p == per_pool_sum_delta.end())
    return;

  auto ts = per_pool_sum_deltas_stamps.find(p->first);
  ceph_assert(ts != per_pool_sum_deltas_stamps.end());
  migration_rate_summary(f, out, p->second.first, ts->second);
}

void PGMapDigest::client_io_rate_summary(ceph::Formatter *f, ostream *out,
                                   const pool_stat_t& delta_sum,
                                   utime_t delta_stamp) const
{
  pool_stat_t pos_delta = delta_sum;
  pos_delta.floor(0);
  if (pos_delta.stats.sum.num_rd ||
      pos_delta.stats.sum.num_wr) {
    if (pos_delta.stats.sum.num_rd) {
      int64_t rd = (pos_delta.stats.sum.num_rd_kb << 10) / (double)delta_stamp;
      if (f) {
	f->dump_int("read_bytes_sec", rd);
      } else {
	*out << byte_u_t(rd) << "/s rd, ";
      }
    }
    if (pos_delta.stats.sum.num_wr) {
      int64_t wr = (pos_delta.stats.sum.num_wr_kb << 10) / (double)delta_stamp;
      if (f) {
	f->dump_int("write_bytes_sec", wr);
      } else {
	*out << byte_u_t(wr) << "/s wr, ";
      }
    }
    int64_t iops_rd = pos_delta.stats.sum.num_rd / (double)delta_stamp;
    int64_t iops_wr = pos_delta.stats.sum.num_wr / (double)delta_stamp;
    if (f) {
      f->dump_int("read_op_per_sec", iops_rd);
      f->dump_int("write_op_per_sec", iops_wr);
    } else {
      *out << si_u_t(iops_rd) << " op/s rd, " << si_u_t(iops_wr) << " op/s wr";
    }
  }
}

void PGMapDigest::overall_client_io_rate_summary(ceph::Formatter *f, ostream *out) const
{
  client_io_rate_summary(f, out, pg_sum_delta, stamp_delta);
}

void PGMapDigest::pool_client_io_rate_summary(ceph::Formatter *f, ostream *out,
                                        uint64_t poolid) const
{
  auto p = per_pool_sum_delta.find(poolid);
  if (p == per_pool_sum_delta.end())
    return;

  auto ts = per_pool_sum_deltas_stamps.find(p->first);
  ceph_assert(ts != per_pool_sum_deltas_stamps.end());
  client_io_rate_summary(f, out, p->second.first, ts->second);
}

void PGMapDigest::cache_io_rate_summary(ceph::Formatter *f, ostream *out,
                                  const pool_stat_t& delta_sum,
                                  utime_t delta_stamp) const
{
  pool_stat_t pos_delta = delta_sum;
  pos_delta.floor(0);
  bool have_output = false;

  if (pos_delta.stats.sum.num_flush) {
    int64_t flush = (pos_delta.stats.sum.num_flush_kb << 10) / (double)delta_stamp;
    if (f) {
      f->dump_int("flush_bytes_sec", flush);
    } else {
      *out << byte_u_t(flush) << "/s flush";
      have_output = true;
    }
  }
  if (pos_delta.stats.sum.num_evict) {
    int64_t evict = (pos_delta.stats.sum.num_evict_kb << 10) / (double)delta_stamp;
    if (f) {
      f->dump_int("evict_bytes_sec", evict);
    } else {
      if (have_output)
	*out << ", ";
      *out << byte_u_t(evict) << "/s evict";
      have_output = true;
    }
  }
  if (pos_delta.stats.sum.num_promote) {
    int64_t promote = pos_delta.stats.sum.num_promote / (double)delta_stamp;
    if (f) {
      f->dump_int("promote_op_per_sec", promote);
    } else {
      if (have_output)
	*out << ", ";
      *out << si_u_t(promote) << " op/s promote";
      have_output = true;
    }
  }
  if (pos_delta.stats.sum.num_flush_mode_low) {
    if (f) {
      f->dump_int("num_flush_mode_low", pos_delta.stats.sum.num_flush_mode_low);
    } else {
      if (have_output)
	*out << ", ";
      *out << si_u_t(pos_delta.stats.sum.num_flush_mode_low) << " PGs flushing";
      have_output = true;
    }
  }
  if (pos_delta.stats.sum.num_flush_mode_high) {
    if (f) {
      f->dump_int("num_flush_mode_high", pos_delta.stats.sum.num_flush_mode_high);
    } else {
      if (have_output)
	*out << ", ";
      *out << si_u_t(pos_delta.stats.sum.num_flush_mode_high) << " PGs flushing (high)";
      have_output = true;
    }
  }
  if (pos_delta.stats.sum.num_evict_mode_some) {
    if (f) {
      f->dump_int("num_evict_mode_some", pos_delta.stats.sum.num_evict_mode_some);
    } else {
      if (have_output)
	*out << ", ";
      *out << si_u_t(pos_delta.stats.sum.num_evict_mode_some) << " PGs evicting";
      have_output = true;
    }
  }
  if (pos_delta.stats.sum.num_evict_mode_full) {
    if (f) {
      f->dump_int("num_evict_mode_full", pos_delta.stats.sum.num_evict_mode_full);
    } else {
      if (have_output)
	*out << ", ";
      *out << si_u_t(pos_delta.stats.sum.num_evict_mode_full) << " PGs evicting (full)";
    }
  }
}

void PGMapDigest::overall_cache_io_rate_summary(ceph::Formatter *f, ostream *out) const
{
  cache_io_rate_summary(f, out, pg_sum_delta, stamp_delta);
}

void PGMapDigest::pool_cache_io_rate_summary(ceph::Formatter *f, ostream *out,
                                       uint64_t poolid) const
{
  auto p = per_pool_sum_delta.find(poolid);
  if (p == per_pool_sum_delta.end())
    return;

  auto ts = per_pool_sum_deltas_stamps.find(p->first);
  ceph_assert(ts != per_pool_sum_deltas_stamps.end());
  cache_io_rate_summary(f, out, p->second.first, ts->second);
}

// 依据可选的数据池选择 statfs 口径，向请求方返回以 KiB 计的容量。
ceph_statfs PGMapDigest::get_statfs(OSDMap &osdmap,
				    std::optional<int64_t> data_pool) const
{
  ceph_statfs statfs;
  bool filter = false;
  object_stat_sum_t sum;

  // 指定池仍需命中摘要，OSDMap 已有新池时其首份统计可能尚未到达。
  if (data_pool) {
    auto i = pg_pool_sum.find(*data_pool);
    // 只有找到该池对象统计后才切换到逐池计算。
    if (i != pg_pool_sum.end()) {
      sum = i->second.stats.sum;
      filter = true;
    }
  }

  // 池视角使用逻辑数据量，分别舍去已用和可用字节中不足一 KiB 的部分。
  if (filter) {
    statfs.kb_used = (sum.num_bytes >> 10);
    // 从规则余量中扣除冗余开销后再转换单位。
    statfs.kb_avail = get_pool_free_space(osdmap, *data_pool) >> 10;
    statfs.num_objects = sum.num_objects;
    // 池总量由已用量和估计还能写入的量相加得到。
    statfs.kb = statfs.kb_used + statfs.kb_avail;
  } else {
    // these are in KB.
    // 未指定池或摘要缺项时使用设备原始容量，仍从 PG 汇总取对象数。
    statfs.kb = osd_sum.statfs.kb();
    statfs.kb_used = osd_sum.statfs.kb_used_raw();
    statfs.kb_avail = osd_sum.statfs.kb_avail();
    statfs.num_objects = pg_sum.stats.sum.num_objects;
  }

  return statfs;
}

void PGMapDigest::dump_pool_stats_full(
  const OSDMap &osd_map,
  stringstream *ss,
  ceph::Formatter *f,
  bool verbose) const
{
  TextTable tbl;

  if (f) {
    f->open_array_section("pools");
  } else {
    tbl.define_column("POOL", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("ID", TextTable::RIGHT, TextTable::RIGHT);
    tbl.define_column("PGS", TextTable::RIGHT, TextTable::RIGHT);
    tbl.define_column("STORED", TextTable::RIGHT, TextTable::RIGHT);
    if (verbose) {
      tbl.define_column("(DATA)", TextTable::RIGHT, TextTable::RIGHT);
      tbl.define_column("(OMAP)", TextTable::RIGHT, TextTable::RIGHT);
    }
    tbl.define_column("OBJECTS", TextTable::RIGHT, TextTable::RIGHT);
    tbl.define_column("USED", TextTable::RIGHT, TextTable::RIGHT);
    if (verbose) {
      tbl.define_column("(DATA)", TextTable::RIGHT, TextTable::RIGHT);
      tbl.define_column("(OMAP)", TextTable::RIGHT, TextTable::RIGHT);
    }
    tbl.define_column("%USED", TextTable::RIGHT, TextTable::RIGHT);
    tbl.define_column("MAX AVAIL", TextTable::RIGHT, TextTable::RIGHT);

    if (verbose) {
      tbl.define_column("QUOTA OBJECTS", TextTable::RIGHT, TextTable::RIGHT);
      tbl.define_column("QUOTA BYTES", TextTable::RIGHT, TextTable::RIGHT);
      tbl.define_column("DIRTY", TextTable::RIGHT, TextTable::RIGHT);
      tbl.define_column("USED COMPR", TextTable::RIGHT, TextTable::RIGHT);
      tbl.define_column("UNDER COMPR", TextTable::RIGHT, TextTable::RIGHT);
    }
  }

  map<int,uint64_t> avail_by_rule;
  for (auto p = osd_map.get_pools().begin();
       p != osd_map.get_pools().end(); ++p) {
    int64_t pool_id = p->first;
    if ((pool_id < 0) || (pg_pool_sum.count(pool_id) == 0))
      continue;

    const string& pool_name = osd_map.get_pool_name(pool_id);
    auto pool_pg_num = osd_map.get_pg_num(pool_id);
    const pool_stat_t &stat = pg_pool_sum.at(pool_id);

    const pg_pool_t *pool = osd_map.get_pg_pool(pool_id);
    int ruleno = pool->get_crush_rule();
    int64_t avail;
    if (avail_by_rule.count(ruleno) == 0) {
      // FIXME: we don't guarantee avail_space_by_rule is up-to-date before this function is invoked
      avail = get_rule_avail(ruleno);
      if (avail < 0)
	avail = 0;
      avail_by_rule[ruleno] = avail;
    } else {
      avail = avail_by_rule[ruleno];
    }
    if (f) {
      f->open_object_section("pool");
      f->dump_string("name", pool_name);
      f->dump_int("id", pool_id);
      f->open_object_section("stats");
    } else {
      tbl << pool_name
          << pool_id
          << pool_pg_num;
    }
    float raw_used_rate = osd_map.pool_raw_used_rate(pool_id);
    bool per_pool = use_per_pool_stats();
    bool per_pool_omap = use_per_pool_omap_stats();
    dump_object_stat_sum(tbl, f, stat, avail, raw_used_rate, verbose, per_pool,
			 per_pool_omap, pool);
    if (f) {
      f->close_section();  // stats
      f->close_section();  // pool
    } else {
      tbl << TextTable::endrow;
    }
  }
  if (f)
    f->close_section();
  else {
    ceph_assert(ss != nullptr);
    *ss << "--- POOLS ---\n";
    *ss << tbl;
  }
}

void PGMapDigest::dump_cluster_stats(stringstream *ss,
				     ceph::Formatter *f,
				     bool verbose) const
{
  if (f) {
    f->open_object_section("stats");
    f->dump_int("total_bytes", osd_sum.statfs.total);
    f->dump_int("total_avail_bytes", osd_sum.statfs.available);
    f->dump_int("total_used_bytes", osd_sum.statfs.get_used());
    f->dump_int("total_used_raw_bytes", osd_sum.statfs.get_used_raw());
    f->dump_float("total_used_raw_ratio", osd_sum.statfs.get_used_raw_ratio());
    f->dump_unsigned("num_osds", osd_sum.num_osds);
    f->dump_unsigned("num_per_pool_osds", osd_sum.num_per_pool_osds);
    f->dump_unsigned("num_per_pool_omap_osds", osd_sum.num_per_pool_omap_osds);
    f->close_section();
    f->open_object_section("stats_by_class");
    for (auto& i : osd_sum_by_class) {
      f->open_object_section(i.first.c_str());
      f->dump_int("total_bytes", i.second.statfs.total);
      f->dump_int("total_avail_bytes", i.second.statfs.available);
      f->dump_int("total_used_bytes", i.second.statfs.get_used());
      f->dump_int("total_used_raw_bytes", i.second.statfs.get_used_raw());
      f->dump_float("total_used_raw_ratio",
		    i.second.statfs.get_used_raw_ratio());
      f->close_section();
    }
    f->close_section();
  } else {
    ceph_assert(ss != nullptr);
    TextTable tbl;
    tbl.define_column("CLASS", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("SIZE", TextTable::RIGHT, TextTable::RIGHT);
    tbl.define_column("AVAIL", TextTable::RIGHT, TextTable::RIGHT);
    tbl.define_column("USED", TextTable::RIGHT, TextTable::RIGHT);
    tbl.define_column("RAW USED", TextTable::RIGHT, TextTable::RIGHT);
    tbl.define_column("%RAW USED", TextTable::RIGHT, TextTable::RIGHT);


    for (auto& i : osd_sum_by_class) {
      tbl << i.first;
      tbl << stringify(byte_u_t(i.second.statfs.total))
	  << stringify(byte_u_t(i.second.statfs.available))
	  << stringify(byte_u_t(i.second.statfs.get_used()))
	  << stringify(byte_u_t(i.second.statfs.get_used_raw()))
	  << percentify(i.second.statfs.get_used_raw_ratio()*100.0)
	  << TextTable::endrow;
    }
    tbl << "TOTAL";
    tbl << stringify(byte_u_t(osd_sum.statfs.total))
        << stringify(byte_u_t(osd_sum.statfs.available))
        << stringify(byte_u_t(osd_sum.statfs.get_used()))
        << stringify(byte_u_t(osd_sum.statfs.get_used_raw()))
	<< percentify(osd_sum.statfs.get_used_raw_ratio()*100.0)
	<< TextTable::endrow;

    *ss << "--- RAW STORAGE ---\n";
    *ss << tbl;
  }
}

void PGMapDigest::dump_object_stat_sum(
  TextTable &tbl, ceph::Formatter *f,
  const pool_stat_t &pool_stat, uint64_t avail,
  float raw_used_rate, bool verbose, bool per_pool, bool per_pool_omap,
  const pg_pool_t *pool)
{
  const object_stat_sum_t &sum = pool_stat.stats.sum;
  const store_statfs_t statfs = pool_stat.store_stats;

  uint64_t used_data_bytes = pool_stat.get_allocated_data_bytes(per_pool);
  uint64_t used_omap_bytes = pool_stat.get_allocated_omap_bytes(per_pool_omap);
  uint64_t used_bytes = used_data_bytes + used_omap_bytes;

  float used = 0.0;
  // note avail passed in is raw_avail, calc raw_used here.
  if (avail) {
    used = used_bytes;
    used /= used + avail;
  } else if (used_bytes) {
    used = 1.0;
  }
  auto avail_res = raw_used_rate ? avail / raw_used_rate : 0;
  // an approximation for actually stored user data
  auto stored_data_normalized = pool_stat.get_user_data_bytes(
    raw_used_rate, per_pool);
  auto stored_omap_normalized = pool_stat.get_user_omap_bytes(
    raw_used_rate, per_pool_omap);
  auto stored_normalized = stored_data_normalized + stored_omap_normalized;
  // same, amplied by replication or EC
  auto stored_raw = stored_normalized * raw_used_rate;
  if (f) {
    f->dump_int("stored", stored_normalized);
    if (verbose) {
      f->dump_int("stored_data", stored_data_normalized);
      f->dump_int("stored_omap", stored_omap_normalized);
    }
    f->dump_int("objects", sum.num_objects);
    f->dump_int("kb_used", shift_round_up(used_bytes, 10));
    f->dump_int("bytes_used", used_bytes);
    if (verbose) {
      f->dump_int("data_bytes_used", used_data_bytes);
      f->dump_int("omap_bytes_used", used_omap_bytes);
    }
    f->dump_float("percent_used", used);
    f->dump_unsigned("max_avail", avail_res);
    if (verbose) {
      f->dump_int("quota_objects", pool->quota_max_objects);
      f->dump_int("quota_bytes", pool->quota_max_bytes);
      if (pool->is_tier()) {
        f->dump_int("dirty", sum.num_objects_dirty);
      } else {
        f->dump_int("dirty", 0);
      }
      f->dump_int("rd", sum.num_rd);
      f->dump_int("rd_bytes", sum.num_rd_kb * 1024ull);
      f->dump_int("wr", sum.num_wr);
      f->dump_int("wr_bytes", sum.num_wr_kb * 1024ull);
      f->dump_int("compress_bytes_used", statfs.data_compressed_allocated);
      f->dump_int("compress_under_bytes", statfs.data_compressed_original);
      // Stored by user amplified by replication
      f->dump_int("stored_raw", stored_raw);
      f->dump_unsigned("avail_raw", avail);
    }
  } else {
    tbl << stringify(byte_u_t(stored_normalized));
    if (verbose) {
      tbl << stringify(byte_u_t(stored_data_normalized));
      tbl << stringify(byte_u_t(stored_omap_normalized));
    }
    tbl << stringify(si_u_t(sum.num_objects));
    tbl << stringify(byte_u_t(used_bytes));
    if (verbose) {
      tbl << stringify(byte_u_t(used_data_bytes));
      tbl << stringify(byte_u_t(used_omap_bytes));
    }
    tbl << percentify(used*100);
    tbl << stringify(byte_u_t(avail_res));
    if (verbose) {
      if (pool->quota_max_objects == 0)
        tbl << "N/A";
      else
        tbl << stringify(si_u_t(pool->quota_max_objects));
      if (pool->quota_max_bytes == 0)
        tbl << "N/A";
      else
        tbl << stringify(byte_u_t(pool->quota_max_bytes));
      if (pool->is_tier()) {
        tbl << stringify(si_u_t(sum.num_objects_dirty));
      } else {
        tbl << "N/A";
      }
      tbl << stringify(byte_u_t(statfs.data_compressed_allocated));
      tbl << stringify(byte_u_t(statfs.data_compressed_original));
    }
  }
}

// 将规则级的原始余量换算成指定池还能容纳的逻辑数据量。
int64_t PGMapDigest::get_pool_free_space(const OSDMap &osd_map,
					 int64_t poolid) const
{
  // 这里直接解引用池配置，监视器在处理 statfs 请求时先排除已删除的池。
  const pg_pool_t *pool = osd_map.get_pg_pool(poolid);
  int ruleno = pool->get_crush_rule();
  int64_t avail;
  // 同一规则的池共享摘要估值，规则缺项时查询返回零。
  avail = get_rule_avail(ruleno);
  // 不把规则计算的负错误码当成可用字节返回。
  if (avail < 0)
    avail = 0;

  // 按当前池的副本或纠删码开销折算，返回整数字节。
  return avail / osd_map.pool_raw_used_rate(poolid);
}

// 从零版开始接收本地统计批次，两个映射标记尚未设置。
PGMap::PGMap() noexcept
  : version(0),
    last_osdmap_epoch(0), last_pg_scan(0)
{}

// 完整映射销毁时一并释放逐项统计及其索引。
PGMap::~PGMap() noexcept = default;

// 假定新增写入按规则权重分摊，以最先触及满阈值的设备限制总量。
int64_t PGMap::get_rule_avail(const OSDMap& osdmap, int ruleno) const
{
  map<int,float> wm;
  // 先求规则分给每个 OSD 的权重份额，用它将单盘余量反推为整体余量。
  int r = osdmap.crush->get_rule_weight_osd_map(ruleno, &wm);
  // CRUSH 无法解析规则时保留原错误码，交由调用方决定如何展示容量。
  if (r < 0) {
    return r;
  }
  // 规则没有候选设备时没有可分配容量。
  if (wm.empty()) {
    return 0;
  }

  // 预留从满阈值到物理满盘的空间，不能把全部空闲量都算作可写。
  float fratio = osdmap.get_full_ratio();

  // 若有候选设备却全部缺统计或被跳过，保留负哨兵值。
  int64_t min = -1;
  // 逐个核对规则中的设备，只有可用的容量样本才参与最小值比较。
  for (auto p = wm.begin(); p != wm.end(); ++p) {
    auto osd_info = osd_stat.find(p->first);
    if (osd_info != osd_stat.end()) {
      // 空容量报告无法反映实际余量，零份额设备也不能作为除数。
      if (osd_info->second.statfs.total == 0 || p->second == 0) {
	// osd must be out, hence its stats have been zeroed
	// (unless we somehow managed to have a disk with size 0...)
	//
	// (p->second == 0), if osd weight is 0, no need to
	// calculate proj below.
	continue;
      }
      // 按总容量的保留比例计算不可用的 KiB 数。
      double unusable = (double)osd_info->second.statfs.kb() *
	(1.0 - fratio);
      // 已达满阈值的设备将整条规则的估计余量压到零。
      double avail = std::max(0.0, (double)osd_info->second.statfs.kb_avail() - unusable);
      // 先将单盘余量还原为字节，再除以它承担的写入比例。
      avail *= 1024.0;
      int64_t proj = (int64_t)(avail / (double)p->second);
      // 首个有效估值替换哨兵，后续只保留更紧的约束。
      if (min < 0 || proj < min) {
	min = proj;
      }
    } else {
      // 在线但还未上报的设备也跳过，不把缺报等同于磁盘已满。
      if (osdmap.is_up(p->first)) {
        // This is a level 4 rather than an error, because we might have
        // only just started, and not received the first stats message yet.
        dout(4) << "OSD " << p->first << " is up, but has no stats" << dendl;
      }
    }
  }
  return min;
}

// 按本次映射中出现且已有统计的池重建规则容量表。
void PGMap::get_rules_avail(const OSDMap& osdmap,
			    std::map<int,int64_t> *avail_map) const
{
  // 去掉上一次计算后已没有池使用的规则。
  avail_map->clear();
  for (auto p : osdmap.get_pools()) {
    int64_t pool_id = p.first;
    // 无效池号和还没有汇总的池不触发规则查询。
    if ((pool_id < 0) || (pg_pool_sum.count(pool_id) == 0))
      continue;
    const pg_pool_t *pool = osdmap.get_pg_pool(pool_id);
    int ruleno = pool->get_crush_rule();
    // 多个池引用同一规则时只需扫描一次设备权重。
    if (avail_map->count(ruleno) == 0)
      (*avail_map)[ruleno] = get_rule_avail(osdmap, ruleno);
  }
}

// ---------------------
// PGMap

void PGMap::Incremental::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("version", version);
  f->dump_stream("stamp") << stamp;
  f->dump_unsigned("osdmap_epoch", osdmap_epoch);
  f->dump_unsigned("pg_scan_epoch", pg_scan);

  f->open_array_section("pg_stat_updates");
  for (auto p = pg_stat_updates.begin(); p != pg_stat_updates.end(); ++p) {
    f->open_object_section("pg_stat");
    f->dump_stream("pgid") << p->first;
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("osd_stat_updates");
  for (auto p = osd_stat_updates.begin(); p != osd_stat_updates.end(); ++p) {
    f->open_object_section("osd_stat");
    f->dump_int("osd", p->first);
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("pool_statfs_updates");
  for (auto p = pool_statfs_updates.begin(); p != pool_statfs_updates.end(); ++p) {
    f->open_object_section("pool_statfs");
    f->dump_stream("poolid/osd") << p->first;
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("osd_stat_removals");
  for (auto p = osd_stat_rm.begin(); p != osd_stat_rm.end(); ++p)
    f->dump_int("osd", *p);
  f->close_section();

  f->open_array_section("pg_removals");
  for (auto p = pg_remove.begin(); p != pg_remove.end(); ++p)
    f->dump_stream("pgid") << *p;
  f->close_section();
}

list<PGMap::Incremental> PGMap::Incremental::generate_test_instances()
{
  list<PGMap::Incremental> o;
  o.emplace_back();
  o.emplace_back();
  o.back().version = 1;
  o.back().stamp = utime_t(123,345);
  o.emplace_back();
  o.back().version = 2;
  o.back().pg_stat_updates[pg_t(1,2)] = pg_stat_t();
  o.back().osd_stat_updates[5] = osd_stat_t();
  o.emplace_back();
  o.back().version = 3;
  o.back().osdmap_epoch = 1;
  o.back().pg_scan = 2;
  o.back().pg_stat_updates[pg_t(4,5)] = pg_stat_t();
  o.back().osd_stat_updates[6] = osd_stat_t();
  o.back().pg_remove.insert(pg_t(1,2));
  o.back().osd_stat_rm.insert(5);
  o.back().pool_statfs_updates[std::make_pair(1234,4)] = store_statfs_t();
  return o;
}

// --

// 在调用方持有的 ClusterState 锁内合并本批统计，避免读者看到撤旧尚未加新的中间值。
void PGMap::apply_incremental(CephContext *cct, const Incremental& inc)
{
  // 重放或跳版会破坏差值基线，直接断言要求紧邻上一版。
  ceph_assert(inc.version == version+1);
  // 即使本批没有明细变化也消耗一个本地版本，尚未涉及监视器提交。
  version++;

  // 在任何替换之前保存全局和逐池基线，后面统一计算整批变化。
  pool_stat_t pg_sum_old = pg_sum;
  mempool::pgmap::unordered_map<int32_t, pool_stat_t> pg_pool_sum_old;
  pg_pool_sum_old = pg_pool_sum;

  // 每条 PG 更新都是完整替换值，先校正明细和索引再处理设备空间报告。
  for (auto p = inc.pg_stat_updates.begin();
       p != inc.pg_stat_updates.end();
       ++p) {
    const pg_t &update_pg(p->first);
    auto update_pool = update_pg.pool();
    const pg_stat_t &update_stat(p->second);

    // 查找旧明细，同时为首次出现的池准备空汇总。
    auto pg_stat_iter = pg_stat.find(update_pg);
    pool_stat_t &pool_sum_ref = pg_pool_sum[update_pool];
    // 新 PG 没有需要撤销的旧贡献，直接建立明细。
    if (pg_stat_iter == pg_stat.end()) {
      pg_stat.insert(make_pair(update_pg, update_stat));
    } else {
      // 旧状态和旧副本列表仍在时，先从全局统计与反向索引中撤销。
      stat_pg_sub(update_pg, pg_stat_iter->second);
      // 池汇总由调用方单独维护，必须赶在覆盖旧明细之前扣减。
      pool_sum_ref.sub(pg_stat_iter->second);
      pg_stat_iter->second = update_stat;
    }
    // 新增和替换共用加回步骤，每份新报告只贡献一次。
    stat_pg_add(update_pg, update_stat);
    pool_sum_ref.add(update_stat);
  }

  // 设备上报的逐池空间按池号和设备号共同定位，不覆盖同池其他设备。
  for (auto p = inc.pool_statfs_updates.begin();
       p != inc.pool_statfs_updates.end();
       ++p) {
    auto update_pool = p->first.first;
    auto update_osd =  p->first.second;
    auto& statfs_inc = p->second;

    auto pool_statfs_iter =
      pool_statfs.find(std::make_pair(update_pool, update_osd));
    // 池可能已被删除，不能仅凭迟到的空间报告重新创建池汇总。
    if (pg_pool_sum.count(update_pool)) {
      pool_stat_t &pool_sum_ref = pg_pool_sum[update_pool];
      // 首报直接保存，后续报告先扣除同一设备的旧值，两条路径都要加回新值。
      if (pool_statfs_iter == pool_statfs.end()) {
        pool_statfs.emplace(std::make_pair(update_pool, update_osd), statfs_inc);
      } else {
        // 扣掉旧空间后再替换，避免将累计量当作本轮新增量。
        pool_sum_ref.sub(pool_statfs_iter->second);
        pool_statfs_iter->second = statfs_inc;
      }
      // 把这份设备空间计入池汇总，独立于前面的 PG 对象统计。
      pool_sum_ref.add(statfs_inc);
    }
  }

  // 随后应用设备级报告，维护全局容量和每个 OSD 的报告进度。
  for (auto p = inc.get_osd_stat_updates().begin();
       p != inc.get_osd_stat_updates().end();
       ++p) {
    int osd = p->first;
    const osd_stat_t &new_stats(p->second);

    auto t = osd_stat.find(osd);
    // 首次上报的设备直接加入明细，已有设备需先撤旧。
    if (t == osd_stat.end()) {
      osd_stat.insert(make_pair(osd, new_stats));
    } else {
      // 用旧报告抵消全局贡献并清零序号槽，再覆盖明细。
      stat_osd_sub(t->first, t->second);
      t->second = new_stats;
    }
    // 将当前报告及其序号一起纳入新版本。
    stat_osd_add(osd, new_stats);
  }
  // 暂存已失去最后一个 PG 的池，等本批差值算完再清理历史。
  set<int64_t> deleted_pools;
  // 删除排在更新之后，同一 PG 即使本批又收到状态也会被移除。
  for (auto p = inc.pg_remove.begin();
       p != inc.pg_remove.end();
       ++p) {
    const pg_t &removed_pg(*p);
    auto s = pg_stat.find(removed_pg);
    bool pool_erased = false;
    // 没有对应明细时跳过，避免重复扣减。
    if (s != pg_stat.end()) {
      // 仅此处使用池计数归零的结果，普通替换随后还会把 PG 加回。
      pool_erased = stat_pg_sub(removed_pg, s->second);

      // decrease pool stats if pg was removed
      auto pool_stats_it = pg_pool_sum.find(removed_pg.pool());
      // 池汇总尚在时扣掉被删 PG 的统计，再释放原明细。
      if (pool_stats_it != pg_pool_sum.end()) {
        pool_stats_it->second.sub(s->second);
      }

      pg_stat.erase(s);
      // 合并部分 PG 不会删除整个池，只有计数归零才登记清理。
      if (pool_erased) {
        deleted_pools.insert(removed_pg.pool());
      }
    }
  }

  // 移除设备既要撤销全局统计，也要逐池撤销它的空间贡献。
  for (auto p = inc.get_osd_stat_rm().begin();
       p != inc.get_osd_stat_rm().end();
       ++p) {
    auto t = osd_stat.find(*p);
    // 仅当明细还在时扣减设备数和汇总。
    if (t != osd_stat.end()) {
      stat_osd_sub(t->first, t->second);
      osd_stat.erase(t);
    }
    // 即使缺失设备明细也继续查找该编号遗留的逐池记录。
    for (auto i = pool_statfs.begin();  i != pool_statfs.end();) {
      if (i->first.second == *p) {
	// 在擦除原值前扣减相应池的空间，擦除后从返回的位置继续。
	pg_pool_sum[i->first.first].sub(i->second);
	i = pool_statfs.erase(i);
      } else {
        ++i;
      }
    }
  }

  // skip calculating delta while sum was not synchronized
  // 初次采样或旧对象统计全零时只建立基线，避免把累计量当成瞬时流量。
  if (!stamp.is_zero() && !pg_sum_old.stats.sum.is_zero()) {
    utime_t delta_t;
    // 以两批采样时间之差作为这一份全局统计差的覆盖时长。
    delta_t = inc.stamp;
    delta_t -= stamp;
    // calculate a delta, and average over the last 2 deltas.
    // 只对统计字段求差，得到整批更新和删除共同造成的变化。
    pool_stat_t d = pg_sum;
    d.stats.sub(pg_sum_old.stats);
    // 将统计差与时长成对入队，同时累加速率的分子和分母。
    pg_sum_deltas.push_back(make_pair(d, delta_t));
    stamp_delta += delta_t;
    pg_sum_delta.stats.add(d.stats);
    // 实际窗口大小由配置决定，没有上下文时只保留一个间隔。
    auto smooth_intervals =
      cct ? cct->_conf.get_val<uint64_t>("mon_stat_smooth_intervals") : 1;
    // 窗口缩小时可能连续淘汰多项，统计量与时长必须同步扣除。
    while (pg_sum_deltas.size() > smooth_intervals) {
      pg_sum_delta.stats.sub(pg_sum_deltas.front().first.stats);
      stamp_delta -= pg_sum_deltas.front().second;
      pg_sum_deltas.pop_front();
    }
  }
  // 即使本轮跳过计算也推进采样时间，供下一批使用。
  stamp = inc.stamp;

  // 用替换前保存的各池汇总逐一更新独立窗口。
  update_pool_deltas(cct, inc.stamp, pg_pool_sum_old);

  // 旧基线中仍有本批删掉的池，必须在窗口更新后再清理。
  for (auto p : deleted_pools) {
    if (cct)
      dout(20) << " deleted pool " << p << dendl;
    // 删除该池所有设备空间记录、分类计数及差值历史。
    deleted_pool(p);
  }

  // 只有非零值才更新映射进度，notify_osdmap 校正统计时没有填写此字段。
  if (inc.osdmap_epoch)
    last_osdmap_epoch = inc.osdmap_epoch;
  // 扫描进度单独更新，无需本批同时携带 OSDMap 版本。
  if (inc.pg_scan)
    last_pg_scan = inc.pg_scan;
}

/*
  Returns a map of all pools in a cluster. Each value lists any PGs that 
  are in any of the following states: 
  - non-active 
  - stale 

  Any PG that has unfound objects is also added to the map. 

  Eg: {1=[1.0],2=[],3=[]}
  Here the cluster has 3 pools with id 1,2,3 and pool 1 has an inactive PG 1.0
*/
// 生成摘要时从 PG 明细重建池可用性，当前实现不直接枚举 OSDMap 的池。
void PGMap::get_unavailable_pg_in_pool_map(const OSDMap& osdmap)
{
  dout(20) << __func__ << dendl;
  // 先丢弃上一轮清单，使已经恢复的 PG 自动退出。
  pool_pg_unavailable_map.clear();
  utime_t now(ceph_clock_now());
  // 整轮共用同一个截止时刻，配置的持续时间以秒计。
  utime_t cutoff = now - utime_t(g_conf().get_val<int64_t>("mon_pg_stuck_threshold"), 0);
  // 逐条检查 PG，多个异常条件命中时也只追加一次。
  for (auto i = pg_stat.begin();
       i != pg_stat.end();
       ++i) {
    const auto poolid = i->first.pool();
    // 即使全部 PG 正常也留下池键，供监视器区分可用与未列出。
    pool_pg_unavailable_map[poolid];
    utime_t val = cutoff;

    // 未置 ACTIVE 位也包括状态字为零的占位记录。
    if (!(i->second.state & PG_STATE_ACTIVE)) { // This case covers unknown state since unknow state bit == 0;
      if (i->second.last_active < val)
	val = i->second.last_active;
    }

    // STALE 可与 ACTIVE 并存，因此还要独立检查上次未失联的时刻。
    if (i->second.state & PG_STATE_STALE) {
      if (i->second.last_unstale < val)
	val = i->second.last_unstale;
    }

    // 只有相关时间严格早于截止时刻才算持续超时，恰好相等不计。
    if (val < cutoff) {
      pool_pg_unavailable_map[poolid].push_back(i->first);
      dout(20) << "pool: " << poolid << " pg: " << i->first
         << " is stuck unavailable" << " state: " << i->second.state << dendl;
    } else if (i->second.stats.sum.num_objects_unfound) {
      // 有未找到的对象时无需等到超时，也不重复加入已超时的 PG。
      pool_pg_unavailable_map[poolid].push_back(i->first);
      dout(20) << "pool: " << poolid << " pg: " << i->first
         << " has " << i->second.stats.sum.num_objects_unfound << " unfound objects" << dendl;
    }
  }
}

// 全量解码没有携带派生计数，按各类明细重建更新路径依赖的汇总。
void PGMap::calc_stats()
{
  // 清零记录数和独立状态计数，避免把旧总数与新明细相加。
  num_pg = 0;
  num_pg_active = 0;
  num_pg_unknown = 0;
  num_osd = 0;
  // 清除池分组和设备反查表，再重置两类全局累计值。
  pg_pool_sum.clear();
  num_pg_by_pool.clear();
  pg_by_osd.clear();
  pg_sum = pool_stat_t();
  osd_sum = osd_stat_t();
  // 设备分类要等待可用的 OSDMap，当前只清空旧分类。
  osd_sum_by_class.clear();
  // 状态组合和角色计数都将从逐项明细重新生成。
  num_pg_by_state.clear();
  num_pg_by_pool_state.clear();
  num_pg_by_osd.clear();

  // stat_pg_add 还会累加 blocked_by_sum 并登记创建中的 PG，这两类索引在上面没有清空。
  for (auto p = pg_stat.begin();
       p != pg_stat.end();
       ++p) {
    auto pg = p->first;
    // 复用增量加入路径，使全局统计和设备索引采用相同口径。
    stat_pg_add(pg, p->second);
    pg_pool_sum[pg.pool()].add(p->second);
  }
  // 再合入每个设备对各池的空间贡献，不重复增加 PG 数。
  for (auto p = pool_statfs.begin();
       p != pool_statfs.end();
       ++p) {
    auto pool = p->first.first;
    pg_pool_sum[pool].add(p->second);
  }
  // 最后按设备明细恢复总容量及各 OSD 的序号槽。
  for (auto p = osd_stat.begin();
       p != osd_stat.end();
       ++p)
    stat_osd_add(p->first, p->second);
}

// 加入单个 PG 的全局贡献和分类索引，池内对象汇总由上层另加。
void PGMap::stat_pg_add(const pg_t &pgid, const pg_stat_t &s,
                        bool sameosds)
{
  auto pool = pgid.pool();
  // 无论是否复用设备索引都要更新全局对象统计。
  pg_sum.add(s);

  num_pg++;
  // 以完整状态字为键，同一个 PG 在两级分布中各占一项。
  num_pg_by_state[s.state]++;
  num_pg_by_pool_state[pgid.pool()][s.state]++;
  num_pg_by_pool[pool]++;

  // 只跟踪不带父分裂位的创建记录，排除从父 PG 分裂的情形。
  if ((s.state & PG_STATE_CREATING) &&
      s.parent_split_bits == 0) {
    creating_pgs.insert(pgid);
    // 已选出实际主 OSD 时才能按主设备和映射版本建立第二层索引。
    if (s.acting_primary >= 0) {
      creating_pgs_by_osd_epoch[s.acting_primary][s.mapping_epoch].insert(pgid);
    }
  }

  // 活跃按位判断，因此同时处于其他状态的 PG 也可能计入。
  if (s.state & PG_STATE_ACTIVE) {
    ++num_pg_active;
  }
  // 全零才表示未知，单纯缺少 ACTIVE 位并不够。
  if (s.state == 0) {
    ++num_pg_unknown;
  }

  // 调用方确认设备关系可复用时，连同阻塞方计数一起保留。
  if (sameosds)
    return;

  // 对每个阻塞方累计正在等待它的 PG 数。
  for (auto p = s.blocked_by.begin();
       p != s.blocked_by.end();
       ++p) {
    ++blocked_by_sum[*p];
  }

  // 先登记实际服务成员，后面以集合成员关系识别重叠的目标设备。
  for (auto p = s.acting.begin(); p != s.acting.end(); ++p) {
    pg_by_osd[*p].insert(pgid);
    num_pg_by_osd[*p].acting++;
  }
  // 再补入目标集合中独有的成员，维护两种角色的并集。
  for (auto p = s.up.begin(); p != s.up.end(); ++p) {
    auto& t = pg_by_osd[*p];
    // 已在 acting 中的设备不能再次计入仅属于 up 的数量。
    if (t.find(pgid) == t.end()) {
      t.insert(pgid);
      num_pg_by_osd[*p].up_not_acting++;
    }
  }

  // 主角色以目标主设备为准，主设备未定时不计。
  if (s.up_primary >= 0) {
    num_pg_by_osd[s.up_primary].primary++;
  }
}

// 从旧报告撤回全局贡献，返回池内 PG 数是否暂时降到零。
bool PGMap::stat_pg_sub(const pg_t &pgid, const pg_stat_t &s,
                        bool sameosds)
{
  bool pool_erased = false;
  // 在旧状态消失前扣除其对象统计及完整状态组合计数。
  pg_sum.sub(s);

  num_pg--;
  int end = --num_pg_by_state[s.state];
  // 出现负计数说明撤销与加入不配对，不能继续维护该索引。
  ceph_assert(end >= 0);
  // 最后一个具有此状态组合的 PG 离开时清除全局键。
  if (end == 0)
    num_pg_by_state.erase(s.state);
  // 同步删掉该池中已空的状态分组。
  if (--num_pg_by_pool_state[pgid.pool()][s.state] == 0) {
    num_pg_by_pool_state[pgid.pool()].erase(s.state);
  }
  end = --num_pg_by_pool[pgid.pool()];
  // 替换也可能短暂归零，是否删除池由调用方根据本批操作决定。
  if (end == 0) {
    pool_erased = true;
  }

  // 按加入时相同的条件撤回创建索引，避免误删分裂产生的 PG。
  if ((s.state & PG_STATE_CREATING) &&
      s.parent_split_bits == 0) {
    creating_pgs.erase(pgid);
    // 只有旧记录已指定实际主设备时才存在相应版本分组。
    if (s.acting_primary >= 0) {
      map<epoch_t,set<pg_t> >& r = creating_pgs_by_osd_epoch[s.acting_primary];
      r[s.mapping_epoch].erase(pgid);
      // 先清空版本键，若该设备再无其他版本则连设备键也删除。
      if (r[s.mapping_epoch].empty())
	r.erase(s.mapping_epoch);
      if (r.empty())
	creating_pgs_by_osd_epoch.erase(s.acting_primary);
    }
  }

  // 分别撤回活跃和未知计数，保持与加入时的判断一致。
  if (s.state & PG_STATE_ACTIVE) {
    --num_pg_active;
  }
  if (s.state == 0) {
    --num_pg_unknown;
  }

  // 复用设备关系仍需将池计数归零的结果返回上层。
  if (sameosds)
    return pool_erased;

  // 逐个撤销本 PG 对阻塞方的引用，最后一个等待者离开后删键。
  for (auto p = s.blocked_by.begin();
       p != s.blocked_by.end();
       ++p) {
    auto q = blocked_by_sum.find(*p);
    // 被撤销的阻塞关系必须已由加入路径登记。
    ceph_assert(q != blocked_by_sum.end());
    --q->second;
    if (q->second == 0)
      blocked_by_sum.erase(q);
  }

  // 记下实际服务集合，稍后区分目标设备中哪些从未计入独有角色。
  set<int32_t> actingset;
  for (auto p = s.acting.begin(); p != s.acting.end(); ++p) {
    actingset.insert(*p);
    auto& oset = pg_by_osd[*p];
    // 从设备反查表移除此 PG，空集合不再占用设备键。
    oset.erase(pgid);
    if (oset.empty())
      pg_by_osd.erase(*p);
    auto it = num_pg_by_osd.find(*p);
    // 只递减已有的正数，角色计数可以保留零值。
    if (it != num_pg_by_osd.end() && it->second.acting > 0)
      it->second.acting--;
  }
  // 目标集合中的成员也要解除反向关联，即使它未参与实际服务。
  for (auto p = s.up.begin(); p != s.up.end(); ++p) {
    auto& oset = pg_by_osd[*p];
    oset.erase(pgid);
    if (oset.empty())
      pg_by_osd.erase(*p);
    // 重叠成员的 acting 计数已扣除，它从未增加仅属于 up 的计数。
    if (actingset.count(*p))
      continue;
    auto it = num_pg_by_osd.find(*p);
    if (it != num_pg_by_osd.end() && it->second.up_not_acting > 0)
      it->second.up_not_acting--;
  }

  // 根据旧报告的目标主设备撤回主角色，不能用新映射反查。
  if (s.up_primary >= 0) {
    auto it = num_pg_by_osd.find(s.up_primary);
    if (it != num_pg_by_osd.end() && it->second.primary > 0)
      it->second.primary--;
  }
  return pool_erased;
}

// 按现有 PG 明细求清除交集，OSDMonitor 裁剪前还要与待移除快照队列求交。
void PGMap::calc_purged_snaps()
{
  // 每次重新求交，避免把上一轮的结果当作本轮第一个样本。
  purged_snaps.clear();
  set<int64_t> unknown;
  // PG 遍历顺序不固定，必须记住哪些池已经遇到未知状态。
  for (auto& i : pg_stat) {
    // 一个未知 PG 就足以推翻整个池先前得到的交集。
    if (i.second.state == 0) {
      unknown.insert(i.first.pool());
      purged_snaps.erase(i.first.pool());
      continue;
    } else if (unknown.count(i.first.pool())) {
      // 后续即使遇到已知 PG 也不能重新为该池建立结果。
      continue;
    }
    auto j = purged_snaps.find(i.first.pool());
    // 第一份已知报告提供初始区间，直接从空集合求交会永远为空。
    if (j == purged_snaps.end()) {
      // base case
      purged_snaps[i.first.pool()] = i.second.purged_snaps;
    } else {
      // 后续每份报告都只能缩小该池共同确认的范围。
      j->second.intersection_of(i.second.purged_snaps);
    }
  }
}

// 按本轮 CRUSH 分类重新归并设备统计，设备改类后不会残留旧贡献。
void PGMap::calc_osd_sum_by_class(const OSDMap& osdmap)
{
  osd_sum_by_class.clear();
  // 以已上报的设备为遍历范围，再从当前映射查询类别。
  for (auto& i : osd_stat) {
    const char *class_name = osdmap.crush->get_item_class(i.first);
    // 没有类别名的设备不单列分组，全局设备汇总仍保留它。
    if (class_name) {
      osd_sum_by_class[class_name].add(i.second);
    }
  }
}

// 将设备计入全局汇总，并让摘要能按设备号查询本次报告序号。
void PGMap::stat_osd_add(int osd, const osd_stat_t &s)
{
  num_osd++;
  osd_sum.add(s);
  // 编号可能稀疏，数组长度必须覆盖编号本身，中间空槽默认归零。
  if (osd >= (int)osd_last_seq.size()) {
    osd_last_seq.resize(osd + 1);
  }
  // 记录实际纳入汇总的序号，不自行推算下一次报告进度。
  osd_last_seq[osd] = s.seq;
}

// 撤销旧设备统计，后续若为替换操作会重新写入新序号。
void PGMap::stat_osd_sub(int osd, const osd_stat_t &s)
{
  num_osd--;
  osd_sum.sub(s);
  // 加入时必须已为该设备分配槽位，撤销只清值以保持其他下标不变。
  ceph_assert(osd < (int)osd_last_seq.size());
  osd_last_seq[osd] = 0;
}

// send_report 先持有 ClusterState 锁合并本批统计，再持有 Objecter 读锁生成摘要。
void PGMap::encode_digest(const OSDMap& osdmap,
			  bufferlist& bl, uint64_t features)
{
  // 利用同一份 OSDMap 重算各池使用的规则还剩多少原始空间。
  get_rules_avail(osdmap, &avail_space_by_rule);
  // 设备所属类别可能随映射变化，不能沿用上轮分类。
  calc_osd_sum_by_class(osdmap);
  // 逐池核对快照清除范围，供 OSDMonitor 后续裁剪时参考。
  calc_purged_snaps();
  // 重新按当前时间判断持续不可用的 PG，即使状态未变也可能刚刚超时。
  get_unavailable_pg_in_pool_map(osdmap);
  // 只把摘要写入报告的数据段，退出两层锁后由 send_report 将消息移交 MonClient。
  // 监视器不逐份应答，重开会话可能丢弃排队的报告，下一轮会重新编码最新汇总。
  PGMapDigest::encode(bl, features);
}

// 完整映射格式保留可重建统计的明细，不复用报告摘要布局。
void PGMap::encode(bufferlist &bl, uint64_t features) const
{
  // 写入第八版结构，最低兼容版本也设为八。
  ENCODE_START(8, 8, bl);
  // 统计版本与 PG、设备明细对应，嵌套设备统计沿用指定特性。
  encode(version, bl);
  encode(pg_stat, bl);
  encode(osd_stat, bl, features);
  // 两个映射进度和采样时间分别保存，便于恢复后继续更新。
  encode(last_osdmap_epoch, bl);
  encode(last_pg_scan, bl);
  encode(stamp, bl);
  // 逐池空间需要原始设备分项，后续单项替换才能扣回旧值。
  encode(pool_statfs, bl, features);
  ENCODE_FINISH(bl);
}

// 从完整映射恢复明细，全部读完后才据此生成汇总。
void PGMap::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(8, bl);
  // 先读统计版本和两类明细，随后恢复映射进度与时间基线。
  decode(version, bl);
  decode(pg_stat, bl);
  decode(osd_stat, bl);
  decode(last_osdmap_epoch, bl);
  decode(last_pg_scan, bl);
  decode(stamp, bl);
  // 补齐逐池设备空间后才结束本段解码。
  decode(pool_statfs, bl);
  DECODE_FINISH(bl);

  // 全量格式未保存滚动样本，重算汇总也不会重置复用对象已有的速率窗口。
  calc_stats();
}

void PGMap::dump(ceph::Formatter *f, bool with_net) const
{
  dump_basic(f);
  dump_pg_stats(f, false);
  dump_pool_stats(f);
  dump_osd_stats(f, with_net);
}

void PGMap::dump_basic(ceph::Formatter *f) const
{
  f->dump_unsigned("version", version);
  f->dump_stream("stamp") << stamp;
  f->dump_unsigned("last_osdmap_epoch", last_osdmap_epoch);
  f->dump_unsigned("last_pg_scan", last_pg_scan);

  f->open_object_section("pg_stats_sum");
  pg_sum.dump(f);
  f->close_section();

  f->open_object_section("osd_stats_sum");
  osd_sum.dump(f);
  f->close_section();

  dump_delta(f);
}

void PGMap::dump_delta(ceph::Formatter *f) const
{
  f->open_object_section("pg_stats_delta");
  pg_sum_delta.dump(f);
  f->dump_stream("stamp_delta") << stamp_delta;
  f->close_section();
}

void PGMap::dump_pg_stats(ceph::Formatter *f, bool brief) const
{
  f->open_array_section("pg_stats");
  for (auto i = pg_stat.begin();
       i != pg_stat.end();
       ++i) {
    f->open_object_section("pg_stat");
    f->dump_stream("pgid") << i->first;
    if (brief)
      i->second.dump_brief(f);
    else
      i->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

void PGMap::dump_pg_progress(ceph::Formatter *f) const
{
  f->open_object_section("pgs");
  for (auto& i : pg_stat) {
    std::string n = stringify(i.first);
    f->open_object_section(n.c_str());
    f->dump_int("num_bytes_recovered", i.second.stats.sum.num_bytes_recovered);
    f->dump_int("num_bytes", i.second.stats.sum.num_bytes);
    f->dump_unsigned("reported_epoch", i.second.reported_epoch);
    f->dump_string("state", pg_state_string(i.second.state));
    f->close_section();
  }
  f->close_section();
}

void PGMap::dump_pool_stats(ceph::Formatter *f) const
{
  f->open_array_section("pool_stats");
  for (auto p = pg_pool_sum.begin();
       p != pg_pool_sum.end();
       ++p) {
    f->open_object_section("pool_stat");
    f->dump_int("poolid", p->first);
    auto q = num_pg_by_pool.find(p->first);
    if (q != num_pg_by_pool.end())
      f->dump_unsigned("num_pg", q->second);
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

void PGMap::dump_osd_stats(ceph::Formatter *f, bool with_net) const
{
  f->open_array_section("osd_stats");
  for (auto q = osd_stat.begin();
       q != osd_stat.end();
       ++q) {
    f->open_object_section("osd_stat");
    f->dump_int("osd", q->first);
    q->second.dump(f, with_net);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("pool_statfs");
  for (auto& p : pool_statfs) {
    f->open_object_section("item");
    f->dump_int("poolid", p.first.first);
    f->dump_int("osd", p.first.second);
    p.second.dump(f);
    f->close_section();
  }
  f->close_section();
}

void PGMap::dump_osd_ping_times(ceph::Formatter *f) const
{
  f->open_array_section("osd_ping_times");
  for (const auto& [osd, stat] : osd_stat) {
    f->open_object_section("osd_ping_time");
    f->dump_int("osd", osd);
    stat.dump_ping_time(f);
    f->close_section();
  }
  f->close_section();
}

// note: dump_pg_stats_plain() is static
void PGMap::dump_pg_stats_plain(
  ostream& ss,
  const mempool::pgmap::unordered_map<pg_t, pg_stat_t>& pg_stats,
  bool brief)
{
  TextTable tab;

  if (brief){
    tab.define_column("PG_STAT", TextTable::LEFT, TextTable::LEFT);
    tab.define_column("STATE", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("UP", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("UP_PRIMARY", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("ACTING", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("ACTING_PRIMARY", TextTable::LEFT, TextTable::RIGHT);
  }
  else {
    tab.define_column("PG_STAT", TextTable::LEFT, TextTable::LEFT);
    tab.define_column("OBJECTS", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("MISSING_ON_PRIMARY", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("DEGRADED", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("MISPLACED", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("UNFOUND", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("BYTES", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("OMAP_BYTES*", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("OMAP_KEYS*", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("LOG", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("LOG_DUPS", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("DISK_LOG", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("STATE", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("STATE_STAMP", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("VERSION", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("REPORTED", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("UP", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("UP_PRIMARY", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("ACTING", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("ACTING_PRIMARY", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("LAST_SCRUB", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("SCRUB_STAMP", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("LAST_DEEP_SCRUB", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("DEEP_SCRUB_STAMP", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("SNAPTRIMQ_LEN", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("LAST_SCRUB_DURATION", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("SCRUB_SCHEDULING", TextTable::LEFT, TextTable::LEFT);
    tab.define_column("OBJECTS_SCRUBBED", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("OBJECTS_TRIMMED", TextTable::LEFT, TextTable::RIGHT);
  }

  for (const auto& [pg, st] : pg_stats) {
    if (brief) {
      tab << pg
          << pg_state_string(st.state)
          << st.up
          << st.up_primary
          << st.acting
          << st.acting_primary
          << TextTable::endrow;
    } else {
      ostringstream reported;
      reported << st.reported_epoch << ":" << st.reported_seq;

      tab << pg
          << st.stats.sum.num_objects
          << st.stats.sum.num_objects_missing_on_primary
          << st.stats.sum.num_objects_degraded
          << st.stats.sum.num_objects_misplaced
          << st.stats.sum.num_objects_unfound
          << st.stats.sum.num_bytes
          << st.stats.sum.num_omap_bytes
          << st.stats.sum.num_omap_keys
          << st.log_size
          << st.log_dups_size
          << st.ondisk_log_size
          << pg_state_string(st.state)
          << st.last_change
          << st.version
          << reported.str()
          << pg_vector_string(st.up)
          << st.up_primary
          << pg_vector_string(st.acting)
          << st.acting_primary
          << st.last_scrub
          << st.last_scrub_stamp
          << st.last_deep_scrub
          << st.last_deep_scrub_stamp
          << st.snaptrimq_len
          << st.last_scrub_duration
          << st.dump_scrub_schedule()
          << st.objects_scrubbed
          << st.objects_trimmed
          << TextTable::endrow;
    }
  }

  ss << tab;
}

void PGMap::dump(ostream& ss) const
{
  dump_basic(ss);
  dump_pg_stats(ss, false);
  dump_pool_stats(ss, false);
  dump_pg_sum_stats(ss, false);
  dump_osd_stats(ss);
}

void PGMap::dump_basic(ostream& ss) const
{
  ss << "version " << version << std::endl;
  ss << "stamp " << stamp << std::endl;
  ss << "last_osdmap_epoch " << last_osdmap_epoch << std::endl;
  ss << "last_pg_scan " << last_pg_scan << std::endl;
}

void PGMap::dump_pg_stats(ostream& ss, bool brief) const
{
  dump_pg_stats_plain(ss, pg_stat, brief);
}

void PGMap::dump_pool_stats(ostream& ss, bool header) const
{
  TextTable tab;

  if (header) {
    tab.define_column("POOLID", TextTable::LEFT, TextTable::LEFT);
    tab.define_column("OBJECTS", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("MISSING_ON_PRIMARY", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("DEGRADED", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("MISPLACED", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("UNFOUND", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("BYTES", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("OMAP_BYTES*", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("OMAP_KEYS*", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("LOG", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("DISK_LOG", TextTable::LEFT, TextTable::RIGHT);
  } else {
    tab.define_column("", TextTable::LEFT, TextTable::LEFT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
  }

  for (auto p = pg_pool_sum.begin();
       p != pg_pool_sum.end();
       ++p) {
    tab << p->first
        << p->second.stats.sum.num_objects
        << p->second.stats.sum.num_objects_missing_on_primary
        << p->second.stats.sum.num_objects_degraded
        << p->second.stats.sum.num_objects_misplaced
        << p->second.stats.sum.num_objects_unfound
        << p->second.stats.sum.num_bytes
        << p->second.stats.sum.num_omap_bytes
        << p->second.stats.sum.num_omap_keys
        << p->second.log_size
        << p->second.ondisk_log_size
        << TextTable::endrow;
  }

  ss << tab;
}

void PGMap::dump_pg_sum_stats(ostream& ss, bool header) const
{
  TextTable tab;

  if (header) {
    tab.define_column("PG_STAT", TextTable::LEFT, TextTable::LEFT);
    tab.define_column("OBJECTS", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("MISSING_ON_PRIMARY", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("DEGRADED", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("MISPLACED", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("UNFOUND", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("BYTES", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("OMAP_BYTES*", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("OMAP_KEYS*", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("LOG", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("DISK_LOG", TextTable::LEFT, TextTable::RIGHT);
  } else {
    tab.define_column("", TextTable::LEFT, TextTable::LEFT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
    tab.define_column("", TextTable::LEFT, TextTable::RIGHT);
  };

  tab << "sum"
      << pg_sum.stats.sum.num_objects
      << pg_sum.stats.sum.num_objects_missing_on_primary
      << pg_sum.stats.sum.num_objects_degraded
      << pg_sum.stats.sum.num_objects_misplaced
      << pg_sum.stats.sum.num_objects_unfound
      << pg_sum.stats.sum.num_bytes
      << pg_sum.stats.sum.num_omap_bytes
      << pg_sum.stats.sum.num_omap_keys
      << pg_sum.log_size
      << pg_sum.ondisk_log_size
      << TextTable::endrow;

  ss << tab;
}

void PGMap::dump_osd_stats(ostream& ss) const
{
  TextTable tab;

  tab.define_column("OSD_STAT", TextTable::LEFT, TextTable::LEFT);
  tab.define_column("USED", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("AVAIL", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("USED_RAW", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("TOTAL", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("HB_PEERS", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("PG_SUM", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("PRIMARY_PG_SUM", TextTable::LEFT, TextTable::RIGHT);

  for (auto p = osd_stat.begin();
       p != osd_stat.end();
       ++p) {
    tab << p->first
        << byte_u_t(p->second.statfs.get_used())
        << byte_u_t(p->second.statfs.available)
        << byte_u_t(p->second.statfs.get_used_raw())
        << byte_u_t(p->second.statfs.total)
        << p->second.hb_peers
        << get_num_pg_by_osd(p->first)
        << get_num_primary_pg_by_osd(p->first)
        << TextTable::endrow;
  }

  tab << "sum"
      << byte_u_t(osd_sum.statfs.get_used())
      << byte_u_t(osd_sum.statfs.available)
      << byte_u_t(osd_sum.statfs.get_used_raw())
      << byte_u_t(osd_sum.statfs.total)
      << TextTable::endrow;

  ss << tab;
}

void PGMap::dump_osd_sum_stats(ostream& ss) const
{
  TextTable tab;

  tab.define_column("OSD_STAT", TextTable::LEFT, TextTable::LEFT);
  tab.define_column("USED", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("AVAIL", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("USED_RAW", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("TOTAL", TextTable::LEFT, TextTable::RIGHT);

  tab << "sum"
      << byte_u_t(osd_sum.statfs.get_used())
      << byte_u_t(osd_sum.statfs.available)
      << byte_u_t(osd_sum.statfs.get_used_raw())
      << byte_u_t(osd_sum.statfs.total)
      << TextTable::endrow;

  ss << tab;
}

void PGMap::get_stuck_stats(
  int types, const utime_t cutoff,
  mempool::pgmap::unordered_map<pg_t, pg_stat_t>& stuck_pgs) const
{
  ceph_assert(types != 0);
  for (auto i = pg_stat.begin();
       i != pg_stat.end();
       ++i) {
    utime_t val = cutoff; // don't care about >= cutoff so that is infinity

    if ((types & STUCK_INACTIVE) && !(i->second.state & PG_STATE_ACTIVE)) {
      if (i->second.last_active < val)
	val = i->second.last_active;
    }

    if ((types & STUCK_UNCLEAN) && !(i->second.state & PG_STATE_CLEAN)) {
      if (i->second.last_clean < val)
	val = i->second.last_clean;
    }

    if ((types & STUCK_DEGRADED) && (i->second.state & PG_STATE_DEGRADED)) {
      if (i->second.last_undegraded < val)
	val = i->second.last_undegraded;
    }

    if ((types & STUCK_UNDERSIZED) && (i->second.state & PG_STATE_UNDERSIZED)) {
      if (i->second.last_fullsized < val)
	val = i->second.last_fullsized;
    }

    if ((types & STUCK_STALE) && (i->second.state & PG_STATE_STALE)) {
      if (i->second.last_unstale < val)
	val = i->second.last_unstale;
    }

    if ((types & STUCK_PEERING) && (i->second.state & PG_STATE_PEERING)) {
      utime_t latest = std::max(i->second.last_active, i->second.last_peered);
      if (latest < val)
	val = latest;
    }
    // val is now the earliest any of the requested stuck states began
    if (val < cutoff) {
      stuck_pgs[i->first] = i->second;
    }
  }
}

void PGMap::dump_stuck(ceph::Formatter *f, int types, utime_t cutoff) const
{
  mempool::pgmap::unordered_map<pg_t, pg_stat_t> stuck_pg_stats;
  get_stuck_stats(types, cutoff, stuck_pg_stats);
  f->open_array_section("stuck_pg_stats");
  for (auto i = stuck_pg_stats.begin();
       i != stuck_pg_stats.end();
       ++i) {
    f->open_object_section("pg_stat");
    f->dump_stream("pgid") << i->first;
    i->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

void PGMap::dump_stuck_plain(ostream& ss, int types, utime_t cutoff) const
{
  mempool::pgmap::unordered_map<pg_t, pg_stat_t> stuck_pg_stats;
  get_stuck_stats(types, cutoff, stuck_pg_stats);
  if (!stuck_pg_stats.empty())
    dump_pg_stats_plain(ss, stuck_pg_stats, true);
}

int PGMap::dump_stuck_pg_stats(
  stringstream &ds,
  ceph::Formatter *f,
  int threshold,
  vector<string>& args) const
{
  int stuck_types = 0;

  for (auto i = args.begin(); i != args.end(); ++i) {
    if (*i == "inactive")
      stuck_types |= PGMap::STUCK_INACTIVE;
    else if (*i == "unclean")
      stuck_types |= PGMap::STUCK_UNCLEAN;
    else if (*i == "undersized")
      stuck_types |= PGMap::STUCK_UNDERSIZED;
    else if (*i == "degraded")
      stuck_types |= PGMap::STUCK_DEGRADED;
    else if (*i == "stale")
      stuck_types |= PGMap::STUCK_STALE;
    else if (*i == "peering")
      stuck_types |= PGMap::STUCK_PEERING;
    else {
      ds << "Unknown type: " << *i << std::endl;
      return -EINVAL;
    }
  }

  utime_t now(ceph_clock_now());
  utime_t cutoff = now - utime_t(threshold, 0);

  if (!f) {
    dump_stuck_plain(ds, stuck_types, cutoff);
  } else {
    dump_stuck(f, stuck_types, cutoff);
    f->flush(ds);
  }

  return 0;
}

std::vector<std::pair<int32_t, osd_stat_t>> PGMap::get_sorted_osd_stats() const
{
  std::vector<std::pair<int32_t, osd_stat_t>> sorted_stats(osd_stat.begin(), osd_stat.end());

  std::sort(sorted_stats.begin(), sorted_stats.end(), [](const auto& a, const auto& b) {
    return a.first < b.first;
  });

  return sorted_stats;
}

void PGMap::dump_osd_perf_stats(ceph::Formatter *f) const
{
  f->open_array_section("osd_perf_infos");

  for (const auto& [osd_id, stat] : get_sorted_osd_stats()) {
    f->open_object_section("osd");
    f->dump_int("id", osd_id);
    {
      f->open_object_section("perf_stats");
      stat.os_perf_stat.dump(f);
      f->close_section();
    }
    f->close_section();
  }
  f->close_section();
}
void PGMap::print_osd_perf_stats(std::ostream *ss) const
{
  TextTable tab;
  tab.define_column("osd", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("commit_latency(ms)", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("apply_latency(ms)", TextTable::LEFT, TextTable::RIGHT);

  for (const auto& [osd_id, stat] : get_sorted_osd_stats()) {
    tab << osd_id;
    tab << stat.os_perf_stat.os_commit_latency_ns / 1000000ull;
    tab << stat.os_perf_stat.os_apply_latency_ns / 1000000ull;
    tab << TextTable::endrow;
  }
  (*ss) << tab;
}

void PGMap::dump_osd_blocked_by_stats(ceph::Formatter *f) const
{
  f->open_array_section("osd_blocked_by_infos");
  for (auto i = blocked_by_sum.begin();
       i != blocked_by_sum.end();
       ++i) {
    f->open_object_section("osd");
    f->dump_int("id", i->first);
    f->dump_int("num_blocked", i->second);
    f->close_section();
  }
  f->close_section();
}
void PGMap::print_osd_blocked_by_stats(std::ostream *ss) const
{
  TextTable tab;
  tab.define_column("osd", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("num_blocked", TextTable::LEFT, TextTable::RIGHT);
  for (auto i = blocked_by_sum.begin();
       i != blocked_by_sum.end();
       ++i) {
    tab << i->first;
    tab << i->second;
    tab << TextTable::endrow;
  }
  (*ss) << tab;
}


/**
 * update aggregated delta
 *
 * @param cct               ceph context
 * @param ts                Timestamp for the stats being delta'ed
 * @param old_pool_sum      Previous stats sum
 * @param last_ts           Last timestamp for pool
 * @param result_pool_sum   Resulting stats
 * @param result_pool_delta Resulting pool delta
 * @param result_ts_delta   Resulting timestamp delta
 * @param delta_avg_list    List of last N computed deltas, used to average
 */
// 为一个池维护按采样次数限制的窗口，累计统计差和对应的实际计入时长。
void PGMap::update_delta(
  CephContext *cct,
  const utime_t ts,
  const pool_stat_t& old_pool_sum,
  utime_t *last_ts,
  const pool_stat_t& current_pool_sum,
  pool_stat_t *result_pool_delta,
  utime_t *result_ts_delta,
  mempool::pgmap::list<pair<pool_stat_t,utime_t> > *delta_avg_list)
{
  /* @p ts is the timestamp we want to associate with the data
   * in @p old_pool_sum, and on which we will base ourselves to
   * calculate the delta, stored in 'delta_t'.
   */
  // 先用旧采样时刻求间隔，即使本轮不入队也要推进下一轮的基线。
  utime_t delta_t;
  delta_t = ts;         // start with the provided timestamp
  delta_t -= *last_ts;  // take the last timestamp we saw
  *last_ts = ts;        // @p ts becomes the last timestamp we saw

  // adjust delta_t, quick start if there is no update in a long period
  // 新建逐池窗口的上次时刻为零，首次间隔也受两倍重置间隔限制，无上下文时上限为二十秒。
  delta_t = std::min(delta_t,
                    utime_t(2 * (cct ? cct->_conf->mon_delta_reset_interval : 10), 0));

  // calculate a delta, and average over the last 6 deltas by default.
  /* start by taking a copy of our current @p result_pool_sum, and by
   * taking out the stats from @p old_pool_sum.  This generates a stats
   * delta.  Stash this stats delta in @p delta_avg_list, along with the
   * timestamp delta for these results.
   */
  // 仅对前后两次的统计字段求差，保留原汇总供其他读取者使用。
  pool_stat_t d = current_pool_sum;
  d.stats.sub(old_pool_sum.stats);

  /* Aggregate current delta, and take out the last seen delta (if any) to
   * average it out.
   * Skip calculating delta while sum was not synchronized.
   */
  // 旧对象统计全零时不把新累计值当成一个间隔内的增量。
  if(!old_pool_sum.stats.sum.is_zero()) {
    // 同时保存本次样本并更新窗口时长和统计差，供后续速率计算。
    delta_avg_list->push_back(make_pair(d,delta_t));
    *result_ts_delta += delta_t;
    result_pool_delta->stats.add(d.stats);
  }
  // 无上下文时窗口只保留一次采样，否则读取当前配置。
  size_t s = cct ? cct->_conf.get_val<uint64_t>("mon_stat_smooth_intervals") : 1;
  // 即使本轮未入队也按新上限逐个淘汰最旧样本。
  while (delta_avg_list->size() > s) {
    // 先从两个累计量中移除队首贡献，再释放样本。
    result_pool_delta->stats.sub(delta_avg_list->front().first.stats);
    *result_ts_delta -= delta_avg_list->front().second;
    delta_avg_list->pop_front();
  }
}

/**
 * Update a given pool's deltas
 *
 * @param cct           Ceph Context
 * @param ts            Timestamp for the stats being delta'ed
 * @param pool          Pool's id
 * @param old_pool_sum  Previous stats sum
 */
// 将同一池的累计值、上次时间、累计时长和历史队列配对传递。
void PGMap::update_one_pool_delta(
  CephContext *cct,
  const utime_t ts,
  const int64_t pool,
  const pool_stat_t& old_pool_sum)
{
  // 若尚无历史队列，另外两张表也不应残留同一池的旧基线。
  if (per_pool_sum_deltas.count(pool) == 0) {
    ceph_assert(per_pool_sum_deltas_stamps.count(pool) == 0);
    ceph_assert(per_pool_sum_delta.count(pool) == 0);
  }

  // 取出或建立该池的累计统计差和最近采样时间。
  auto& sum_delta = per_pool_sum_delta[pool];

  // 第二成员接收本次绝对时刻，独立的时长表累加截断后的间隔。
  update_delta(cct, ts, old_pool_sum, &sum_delta.second, pg_pool_sum[pool],
               &sum_delta.first, &per_pool_sum_deltas_stamps[pool],
               &per_pool_sum_deltas[pool]);
}

/**
 * Update pools' deltas
 *
 * @param cct               CephContext
 * @param ts                Timestamp for the stats being delta'ed
 * @param pg_pool_sum_old   Map of pool stats for delta calcs.
 */
// 按应用前的池表选择本轮有对照值的池。
void PGMap::update_pool_deltas(
  CephContext *cct, const utime_t ts,
  const mempool::pgmap::unordered_map<int32_t,pool_stat_t>& pg_pool_sum_old)
{
  // 新池暂不参与，刚被删空的池则会在调用方完成本轮更新后统一清理。
  for (auto it = pg_pool_sum_old.begin();
       it != pg_pool_sum_old.end(); ++it) {
    update_one_pool_delta(cct, ts, it->first, it->second);
  }
}

// 只重置全局窗口，逐池采样状态不随之丢弃。
void PGMap::clear_delta()
{
  // 一起清除累计统计差、可淘汰样本和累计时长。
  pg_sum_delta = pool_stat_t();
  pg_sum_deltas.clear();
  stamp_delta = utime_t();
}

list<PGMap> PGMap::generate_test_instances()
{
  list<PGMap> o;
  o.emplace_back();
  list<Incremental> inc = Incremental::generate_test_instances();
  inc.pop_front();
  while (!inc.empty()) {
    PGMap pmp = o.back();
    o.push_back(pmp);
    o.back().apply_incremental(nullptr, inc.front());
    inc.pop_front();
  }
  return o;
}

void PGMap::get_filtered_pg_stats(uint64_t state, int64_t poolid, int64_t osdid,
                                  bool primary, set<pg_t>& pgs) const
{
  for (auto i = pg_stat.begin();
       i != pg_stat.end();
       ++i) {
    if ((poolid >= 0) && (poolid != i->first.pool()))
      continue;
    if ((osdid >= 0) && !(i->second.is_acting_osd(osdid,primary)))
      continue;
    if (state == (uint64_t)-1 ||                 // "all"
	(i->second.state & state) ||             // matches a state bit
	(state == 0 && i->second.state == 0)) {  // matches "unknown" (== 0)
      pgs.insert(i->first);
    }
  }
}

void PGMap::dump_filtered_pg_stats(ceph::Formatter *f, set<pg_t>& pgs) const
{
  f->open_array_section("pg_stats");
  for (auto i = pgs.begin(); i != pgs.end(); ++i) {
    const pg_stat_t& st = pg_stat.at(*i);
    f->open_object_section("pg_stat");
    f->dump_stream("pgid") << *i;
    st.dump(f);
    f->close_section();
  }
  f->close_section();
}

void PGMap::dump_filtered_pg_stats(ostream& ss, set<pg_t>& pgs) const
{
  TextTable tab;
  utime_t now = ceph_clock_now();

  tab.define_column("PG", TextTable::LEFT, TextTable::LEFT);
  tab.define_column("OBJECTS", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("DEGRADED", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("MISPLACED", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("UNFOUND", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("BYTES", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("OMAP_BYTES*", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("OMAP_KEYS*", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("LOG", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("LOG_DUPS", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("STATE", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("SINCE", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("VERSION", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("REPORTED", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("UP", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("ACTING", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("SCRUB_STAMP", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("DEEP_SCRUB_STAMP", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("LAST_SCRUB_DURATION", TextTable::LEFT, TextTable::RIGHT);
  tab.define_column("SCRUB_SCHEDULING", TextTable::LEFT, TextTable::LEFT);

  for (auto i = pgs.begin(); i != pgs.end(); ++i) {
    const pg_stat_t& st = pg_stat.at(*i);

    ostringstream reported;
    reported << st.reported_epoch << ":" << st.reported_seq;

    ostringstream upstr, actingstr;
    upstr << pg_vector_string(st.up) << 'p' << st.up_primary;
    actingstr << pg_vector_string(st.acting) << 'p' << st.acting_primary;
    tab << *i
        << st.stats.sum.num_objects
        << st.stats.sum.num_objects_degraded
        << st.stats.sum.num_objects_misplaced
        << st.stats.sum.num_objects_unfound
        << st.stats.sum.num_bytes
        << st.stats.sum.num_omap_bytes
        << st.stats.sum.num_omap_keys
        << st.log_size
        << st.log_dups_size
        << pg_state_string(st.state)
        << utimespan_str(now - st.last_change)
        << st.version
        << reported.str()
        << upstr.str()
        << actingstr.str()
        << st.last_scrub_stamp
        << st.last_deep_scrub_stamp
        << st.last_scrub_duration
        << st.dump_scrub_schedule()
      << TextTable::endrow;
  }

  ss << tab;
}

void PGMap::dump_pool_stats_and_io_rate(int64_t poolid, const OSDMap &osd_map,
                                        ceph::Formatter *f,
                                        stringstream *rs) const {
  const string& pool_name = osd_map.get_pool_name(poolid);
  if (f) {
    f->open_object_section("pool");
    f->dump_string("pool_name", pool_name.c_str());
    f->dump_int("pool_id", poolid);
    f->open_object_section("recovery");
  }
  list<string> sl;
  stringstream tss;
  pool_recovery_summary(f, &sl, poolid);
  if (!f && !sl.empty()) {
    for (auto &p : sl)
      tss << "  " << p << "\n";
  }
  if (f) {
    f->close_section(); // object section recovery
    f->open_object_section("recovery_rate");
  }
  ostringstream rss;
  pool_recovery_rate_summary(f, &rss, poolid);
  if (!f && !rss.str().empty())
    tss << "  recovery io " << rss.str() << "\n";
  if (f) {
    f->close_section(); // object section recovery_rate
    f->open_object_section("client_io_rate");
  }
  rss.clear();
  rss.str("");
  pool_client_io_rate_summary(f, &rss, poolid);
  if (!f && !rss.str().empty())
    tss << "  client io " << rss.str() << "\n";
  // dump cache tier IO rate for cache pool
  const pg_pool_t *pool = osd_map.get_pg_pool(poolid);
  if (pool->is_tier()) {
    if (f) {
      f->close_section(); // object section client_io_rate
      f->open_object_section("cache_io_rate");
    }
    rss.clear();
    rss.str("");
    pool_cache_io_rate_summary(f, &rss, poolid);
    if (!f && !rss.str().empty())
      tss << "  cache tier io " << rss.str() << "\n";
  }
  if (f) {
    f->close_section(); // object section cache_io_rate
    f->close_section(); // object section pool
  } else {
    *rs << "pool " << pool_name << " id " << poolid << "\n";
    if (!tss.str().empty())
      *rs << tss.str() << "\n";
    else
      *rs << "  nothing is going on\n\n";
  }
}

// Get crush parentage for an osd (skip root)
// 为慢心跳报告提取端点的 CRUSH 上级名称。
set<std::string> PGMap::osd_parentage(const OSDMap& osdmap, int id) const
{
  set<std::string> reporters_by_subtree;
  auto reporter_subtree_level = g_conf().get_val<string>("mon_osd_reporter_subtree_level");

  // 取出设备的完整层级位置，按名称去重后返回。
  auto loc = osdmap.crush->get_full_location(id);
  for (auto& [parent_bucket_type, parent_id] : loc) {
    // Should we show the root?  Might not be too informative like "default"
    // 排除根和配置的报告子树层级，仅保留其他上级名称。
    if (parent_bucket_type != "root" &&
        parent_bucket_type != reporter_subtree_level) {
      reporters_by_subtree.insert(parent_id);
    }
  }
  return reporters_by_subtree;
}

// mgr 将此轮 PG 和设备健康项合入同一份报告，摘要字节与健康项分别传递。
void PGMap::get_health_checks(
  CephContext *cct,
  const OSDMap& osdmap,
  health_check_map_t *checks) const
{
  // 固定检查时刻，使同一轮的持续时间判断共用基准。
  utime_t now = ceph_clock_now();
  // 读取明细数量限制，后续仍需独立统计触发次数。
  const auto max = cct->_conf.get_val<uint64_t>("mon_health_max_detail");
  // 用当前池配置核对统计，允许两者尚未完全同步。
  const auto& pools = osdmap.get_pools();

  // 多个状态位可能产生同一种后果，按后果归并监视器健康项。
  typedef enum pg_consequence_t {
    UNAVAILABLE = 1,   // Client IO to the pool may block
    DEGRADED = 2,      // Fewer than the requested number of replicas are present
    BACKFILL_FULL = 3, // Backfill is blocked for space considerations
                       // This may or may not be a deadlock condition.
    DAMAGED = 4,        // The data may be missing or inconsistent on disk and
                       //  requires repair
    RECOVERY_FULL = 5  // Recovery is blocked because OSDs are full
  } pg_consequence_t;

  // For a given PG state, how should it be reported at the pool level?
  // 每条规则把一个状态位映射到后果、计时方式和匹配方向。
  class PgStateResponse {
    public:
    // 指定命中后应归入的健康问题。
    pg_consequence_t consequence;
    // 回调从一份 PG 报告提取判断持续时间所需的时刻。
    typedef std::function< utime_t(const pg_stat_t&) > stuck_cb;
    // 空回调表示立即报告，无需等待超过卡住阈值。
    stuck_cb stuck_since;
    // 置真时检查状态位缺失，适用于未激活的 PG。
    bool invert;

    // 默认按状态位存在匹配，接管调用方给出的时间提取函数。
    PgStateResponse(const pg_consequence_t& c, stuck_cb&& s)
      : consequence(c), stuck_since(std::move(s)), invert(false)
    {
    }

    // 反向规则显式指定匹配极性，仍可使用延时判断。
    PgStateResponse(const pg_consequence_t& c, stuck_cb&& s, bool i)
      : consequence(c), stuck_since(std::move(s)), invert(i)
    {
    }
  };

  // Record the PG state counts that contributed to a reported pool state
  // 分开保存每个原因的次数、涉及的 PG 集合以及有限的详情。
  class PgCauses {
    public:
    // Map of PG_STATE_* to number of pgs in that state.
    // 同一 PG 命中多个原因时，各原因分别计数。
    std::map<unsigned, unsigned> states;

    // List of all PG IDs that had a state contributing
    // to this health condition.
    // 同一后果下按 PG 标识去重，避免重复记录成员。
    std::set<pg_t> pgs;

    // 同一 PG 的后续说明可覆盖先前说明，计数仍保留。
    std::map<pg_t, std::string> pg_messages;
  };

  // Map of PG state to how to respond to it
  // 规则表同时决定哪些异常立即生效，哪些要给状态切换留出时间。
  std::map<unsigned, PgStateResponse> state_to_response = {
    // Immediate reports
    { PG_STATE_INCONSISTENT,     {DAMAGED,     {}} },
    { PG_STATE_INCOMPLETE,       {UNAVAILABLE, {}} },
    { PG_STATE_SNAPTRIM_ERROR,   {DAMAGED,     {}} },
    { PG_STATE_RECOVERY_UNFOUND, {DAMAGED,     {}} },
    { PG_STATE_BACKFILL_UNFOUND, {DAMAGED,     {}} },
    { PG_STATE_BACKFILL_TOOFULL, {BACKFILL_FULL, {}} },
    { PG_STATE_RECOVERY_TOOFULL, {RECOVERY_FULL, {}} },
    { PG_STATE_DEGRADED,         {DEGRADED,    {}} },
    { PG_STATE_DOWN,             {UNAVAILABLE, {}} },
    // Delayed (wait until stuck) reports
    // 正在建立对等关系时，从最近一次活跃或完成对等中较晚的时刻起算。
    { PG_STATE_PEERING,          {UNAVAILABLE, [](const pg_stat_t &p){return std::max(p.last_active, p.last_peered);}    } },
    // 副本不足和失联各用最后一次满足正常条件的时刻。
    { PG_STATE_UNDERSIZED,       {DEGRADED,    [](const pg_stat_t &p){return p.last_fullsized;} } },
    { PG_STATE_STALE,            {UNAVAILABLE, [](const pg_stat_t &p){return p.last_unstale;}   } },
    // Delayed and inverted reports
    // 缺少 ACTIVE 位才命中此规则，状态全零也进入延时检查。
    { PG_STATE_ACTIVE,           {UNAVAILABLE, [](const pg_stat_t &p){return p.last_active;}, true} }
  };

  // Specialized state printer that takes account of inversion of
  // ACTIVE, CLEAN checks.
  auto state_name = [](const uint64_t &state) {
    // Special cases for the states that are inverted checks
    if (state == PG_STATE_CLEAN) {
      return std::string("unclean");
    } else if (state == PG_STATE_ACTIVE) {
      return std::string("inactive");
    } else {
      return pg_state_string(state);
    }
  };

  // Map of what is wrong to information about why, implicitly also stores
  // the list of what is wrong.
  // 已触发的问题按后果集中保存，随后分别选择健康码和严重程度。
  std::map<pg_consequence_t, PgCauses> detected;

  // Optimisation: trim down the number of checks to apply based on
  // the summary counters
  std::map<unsigned, PgStateResponse> possible_responses;
  // 先用全局状态组合判断本轮是否有必要逐个检查 PG。
  for (const auto &i : num_pg_by_state) {
    for (const auto &j : state_to_response) {
      // 正向规则只需在任一组合中找到对应位就可能触发。
      if (!j.second.invert) {
        // Check for normal tests by seeing if any pgs have the flag
        if (i.first & j.first) {
          possible_responses.insert(j);
        }
      }
    }
  }

  for (const auto &j : state_to_response) {
    if (j.second.invert) {
      // Check for inverted tests by seeing if not-all pgs have the flag
      // 这里精确查找完整状态字，带其他位的活跃 PG 仍可能触发后续扫描。
      const auto &found = num_pg_by_state.find(j.first);
      if (found == num_pg_by_state.end() || found->second != num_pg) {
        possible_responses.insert(j);
      }
    }
  }

  // 将配置秒数换成截止时刻，恰好落在边界的状态仍可继续等待。
  utime_t cutoff = now - utime_t(cct->_conf.get_val<int64_t>("mon_pg_stuck_threshold"), 0);
  // Loop over all PGs, if there are any possibly-unhealthy states in there
  // 候选集只决定是否扫描，非空时仍对每个 PG 使用完整规则表。
  if (!possible_responses.empty()) {
    for (const auto& i : pg_stat) {
      const auto &pg_id = i.first;
      const auto &pg_info = i.second;

      for (const auto &j : state_to_response) {
        const auto &pg_response_state = j.first;
        const auto &pg_response = j.second;

        // Apply the state test
        // 正向要求置位，反向要求缺位，不符合的规则立即跳过。
        if (!(bool(pg_info.state & pg_response_state) != pg_response.invert)) {
          continue;
        }

        // Apply stuckness test if needed
        // 只有定义了时间提取函数的规则才延迟报告。
        if (pg_response.stuck_since) {
          // Delayed response, check for stuckness
          utime_t last_whatever = pg_response.stuck_since(pg_info);
          // 尚无对应时间但最近刚发生状态变化时，给 PG 留出收敛时间。
          if (last_whatever.is_zero() &&
            pg_info.last_change >= cutoff) {
            // still moving, ignore
            continue;
          } else if (last_whatever >= cutoff) {
            // 已有正常时间且仍在宽限期内，同样不报告。
            // Not stuck enough, ignore.
            continue;
          } else {

          }
        }

        // 先记录所有命中再限制明细，避免截断详情改变告警计数。
        auto &causes = detected[pg_response.consequence];
        causes.states[pg_response_state]++;
        causes.pgs.insert(pg_id);

        // Don't bother composing detail string if we have already recorded
        // too many
        // 已有条数严格大于上限才跳过，等于上限时仍可能再写一条。
        if (causes.pg_messages.size() > max) {
          continue;
        }

        std::ostringstream ss;
        if (pg_response.stuck_since) {
          utime_t since = pg_response.stuck_since(pg_info);
          ss << "pg " << pg_id << " is stuck " << state_name(pg_response_state);
          if (since == utime_t()) {
            ss << " since forever";
          } else {
            utime_t dur = now - since;
            ss << " for " << utimespan_str(dur);
          }
          ss << ", current state " << pg_state_string(pg_info.state)
             << ", last acting " << pg_vector_string(pg_info.acting);
        } else {
          ss << "pg " << pg_id << " is "
             << pg_state_string(pg_info.state);
          ss << ", acting " << pg_vector_string(pg_info.acting);
          if (pg_info.stats.sum.num_objects_unfound) {
            ss << ", " << pg_info.stats.sum.num_objects_unfound
               << " unfound";
          }
        }

        // 仅在池仍存在且最小副本要求大于一时补充恢复提示。
        if (pg_info.state & PG_STATE_INCOMPLETE) {
          const pg_pool_t *pi = osdmap.get_pg_pool(pg_id.pool());
          if (pi && pi->min_size > 1) {
            ss << " (reducing pool "
               << osdmap.get_pool_name(pg_id.pool())
               << " min_size from " << (int)pi->min_size
               << " may help; search ceph.com/docs for 'incomplete')";
          }
        }

        // 同一后果下每个 PG 只保留最后写入的一条说明。
        causes.pg_messages[pg_id] = ss.str();
      }
    }
  } else {
    dout(10) << __func__ << " skipping loop over PGs: counters look OK" << dendl;
  }

  // 每种后果生成一个健康项，多种状态可以共同解释同一项。
  for (const auto &i : detected) {
    std::string health_code;
    health_status_t sev;
    std::string summary;
    // 可用性下降、冗余下降和回填受阻为警告，数据损坏和恢复受阻为错误。
    switch(i.first) {
      case UNAVAILABLE:
        health_code = "PG_AVAILABILITY";
        sev = HEALTH_WARN;
        summary = "Reduced data availability: ";
        break;
      case DEGRADED:
        health_code = "PG_DEGRADED";
        summary = "Degraded data redundancy: ";
        sev = HEALTH_WARN;
        break;
      case BACKFILL_FULL:
        health_code = "PG_BACKFILL_FULL";
        summary = "Low space hindering backfill (add storage if this doesn't resolve itself): ";
        sev = HEALTH_WARN;
        break;
      case DAMAGED:
        health_code = "PG_DAMAGED";
        summary = "Possible data damage: ";
        sev = HEALTH_ERR;
        break;
      case RECOVERY_FULL:
        health_code = "PG_RECOVERY_FULL";
        summary = "Full OSDs blocking recovery: ";
        sev = HEALTH_ERR;
        break;
      // 新增后果若未定义对应健康码则触发不可恢复的内部错误。
      default:
        ceph_abort();
    }

    // 降级项有有效副本总数时额外计算受影响的副本比例。
    if (i.first == DEGRADED) {
      if (pg_sum.stats.sum.num_objects_degraded &&
          pg_sum.stats.sum.num_object_copies > 0) {
        double pc = (double)pg_sum.stats.sum.num_objects_degraded /
          (double)pg_sum.stats.sum.num_object_copies * (double)100.0;
        char b[20];
        snprintf(b, sizeof(b), "%.3lf", pc);
        ostringstream ss;
        ss << pg_sum.stats.sum.num_objects_degraded
           << "/" << pg_sum.stats.sum.num_object_copies << " objects degraded ("
           << b << "%)";

        // Throw in a comma for the benefit of the following PG counts
        summary += ss.str() + ", ";
      }
    }

    // Compose summary message saying how many PGs in what states led
    // to this health check failing
    std::vector<std::string> pg_msgs;
    int64_t count = 0;
    // 按原因累加命中次数，因此一个 PG 可以贡献多次。
    for (const auto &j : i.second.states) {
      std::ostringstream msg;
      msg << j.second << (j.second > 1 ? " pgs " : " pg ") << state_name(j.first);
      pg_msgs.push_back(msg.str());
      count += j.second;
    }
    summary += joinify(pg_msgs.begin(), pg_msgs.end(), std::string(", "));

    // 将健康码、严重程度和累计次数写入报告，再附上按 PG 保存的明细。
    health_check_t *check = &checks->add(
        health_code,
        sev,
        summary,
	count);

    // Compose list of PGs contributing to this health check failing
    for (const auto &j : i.second.pg_messages) {
      check->detail.push_back(j.second);
    }
  }

  //Output the status of a pool migration
  int64_t total_migrated_objects = 0;
  int64_t total_migrating_objects = 0;
  int64_t total_migrating_pools = 0;
  int64_t total_migrating_pgs = 0;

  //For each pg check if its pool is a migration src or targets and then increment the totals above.
  // 对照当前池角色汇总迁移对象，映射里已不存在的池不参与。
  for (auto &&[pg_id, pg] : pg_stat) {
    const pg_pool_t *pi = osdmap.get_pg_pool(pg_id.pool());
    if (!pi) {
      continue;
    }
    // 源池对象只计入分母，目标池对象同时计入已迁移量和总量。
    if (pi->is_migration_src()) {
      total_migrating_objects += pg.stats.sum.num_objects;
    } else if (pi->is_migration_target()) {
      total_migrated_objects += pg.stats.sum.num_objects;
      total_migrating_objects += pg.stats.sum.num_objects;
    }
  }
  //for each of the pools if its in a migration then increment the pools and pgs defined above counter above.
  // 只按目标池累计池数和当前 PG 数，避免把源端也算一次。
  for (auto &&[pool_id, pool] : pools) {
    if (pool.is_migration_target()) {
      total_migrating_pools ++;
      total_migrating_pgs += pool.get_pg_num();
    }
  }

  // 同时存在迁移对象和目标池时才能给出有意义的进度。
  if (total_migrating_objects != 0 && total_migrating_pools != 0) {
    double percent_migrated = (double)total_migrated_objects /
      (double)total_migrating_objects * (double)100.0;
    char pm[20];
    snprintf(pm, sizeof(pm), "%.3lf", percent_migrated);
    ostringstream ss;
    ss << "Pool migration: " << total_migrated_objects << "/"
    << total_migrating_objects << " objects migrated (" << pm << "%), "
    << total_migrating_pools << (total_migrating_pools > 1 ? " pools " : " pool ")
    << "migrating, "
    << total_migrating_pgs << (total_migrating_pgs > 1 ? " pgs " : " pg ")
    << "migrating";

    // 迁移状态以目标池数作为健康项计数。
    checks->add(
        "POOL_MIGRATION",
        HEALTH_WARN,
        ss.str(),
        total_migrating_pools);
  } else {
    //If there are no migrating pgs then output the totals to help with debugging
    dout(20) << "number of migrated objects: " << total_migrated_objects << dendl;
    dout(20) << "number of object in the migration " << total_migrating_objects << dendl;
    dout(20) << "number of migrating pools: " << total_migrating_pools << dendl;
    dout(20) << "number of migrating pgs: " << total_migrating_pgs << dendl;
  }


  // OSD_SCRUB_ERRORS
  // 汇总中只要存在校验错误就产生错误级健康项。
  if (pg_sum.stats.sum.num_scrub_errors) {
    ostringstream ss;
    ss << pg_sum.stats.sum.num_scrub_errors << " scrub errors";
    checks->add("OSD_SCRUB_ERRORS", HEALTH_ERR, ss.str(),
		pg_sum.stats.sum.num_scrub_errors);
  }

  // LARGE_OMAP_OBJECTS
  // 全局发现大 OMAP 对象后再按当前池定位来源。
  if (pg_sum.stats.sum.num_large_omap_objects) {
    list<string> detail;
    for (auto &pool : pools) {
      const string& pool_name = osdmap.get_pool_name(pool.first);
      auto it2 = pg_pool_sum.find(pool.first);
      // 映射中已有池但统计尚未到达时，无法给出该池的对象数。
      if (it2 == pg_pool_sum.end()) {
        continue;
      }
      const pool_stat_t *pstat = &it2->second;
      if (pstat == nullptr) {
        continue;
      }
      const object_stat_sum_t& sum = pstat->stats.sum;
      // 仅为确实含大 OMAP 对象的池保留明细。
      if (sum.num_large_omap_objects) {
        stringstream ss;
        ss << sum.num_large_omap_objects << " large objects found in pool "
           << "'" << pool_name << "'";
        detail.push_back(ss.str());
      }
    }
    // 至少能定位一个当前池才登记此警告。
    if (!detail.empty()) {
      ostringstream ss;
      ss << pg_sum.stats.sum.num_large_omap_objects << " large omap objects";
      auto& d = checks->add("LARGE_OMAP_OBJECTS", HEALTH_WARN, ss.str(),
			    pg_sum.stats.sum.num_large_omap_objects);
      stringstream tip;
      tip << "Search the cluster log for 'Large omap object found' for more "
          << "details.";
      detail.push_back(tip.str());
      d.detail.swap(detail);
    }
  }

  // CACHE_POOL_NEAR_FULL
  {
    list<string> detail;
    unsigned num_pools = 0;
    for (auto& p : pools) {
      // 既无缓存目标也就没有比较基准，缺少池统计时同样跳过。
      if ((!p.second.target_max_objects && !p.second.target_max_bytes) ||
	  !pg_pool_sum.count(p.first)) {
	continue;
      }
      bool nearfull = false;
      const string& name = osdmap.get_pool_name(p.first);
      // 从池汇总取得当前用量，分别与对象数和字节数目标比较。
      const pool_stat_t& st = get_pg_pool_sum_stat(p.first);
      // 以百万分比表示目标满度，再按配置比例取目标到全满之间的余量。
      uint64_t ratio = p.second.cache_target_full_ratio_micro +
	((1000000 - p.second.cache_target_full_ratio_micro) *
	 cct->_conf->mon_cache_target_full_warn_ratio);
      // 对象数扣除命中集归档后，严格超过折算目标才告警。
      if (p.second.target_max_objects &&
	  (uint64_t)(st.stats.sum.num_objects -
		     st.stats.sum.num_objects_hit_set_archive) >
	  p.second.target_max_objects * (ratio / 1000000.0)) {
	ostringstream ss;
	ss << "cache pool '" << name << "' with "
	   << si_u_t(st.stats.sum.num_objects)
	   << " objects at/near target max "
	   << si_u_t(p.second.target_max_objects) << " objects";
	detail.push_back(ss.str());
	nearfull = true;
      }
      // 字节数独立判断，也要扣除归档自身占用。
      if (p.second.target_max_bytes &&
	  (uint64_t)(st.stats.sum.num_bytes -
		     st.stats.sum.num_bytes_hit_set_archive) >
	  p.second.target_max_bytes * (ratio / 1000000.0)) {
	ostringstream ss;
	ss << "cache pool '" << name
	   << "' with " << byte_u_t(st.stats.sum.num_bytes)
	   << " at/near target max "
	   << byte_u_t(p.second.target_max_bytes);
	detail.push_back(ss.str());
	nearfull = true;
      }
      // 同一池两项都超标时可以有两条明细，但只累计一个池。
      if (nearfull) {
	++num_pools;
      }
    }
    // 仅当至少一个缓存目标超限时才附加池级健康项。
    if (!detail.empty()) {
      ostringstream ss;
      ss << num_pools << " cache pools at or near target size";
      auto& d = checks->add("CACHE_POOL_NEAR_FULL", HEALTH_WARN, ss.str(),
			    num_pools);
      d.detail.swap(detail);
    }
  }

  // TOO_FEW_PGS
  // 以仍在集群分配范围内的 OSD 数作为平均值分母。
  unsigned num_in = osdmap.get_num_in_osds();
  // 目标副本统计不足时至少按每条 PG 明细贡献一次估算。
  auto sum_pg_up = std::max(static_cast<size_t>(pg_sum.up), pg_stat.size());
  const auto min_pg_per_osd =
    cct->_conf.get_val<uint64_t>("mon_pg_warn_min_per_osd");
  // 已有池、分母非零且启用下限时才检查 PG 不足。
  if (num_in && min_pg_per_osd > 0 && osdmap.get_pools().size() > 0) {
    auto per = sum_pg_up / num_in;
    // 整数平均值为零时不触发过少警告，其他情况按差额计数。
    if (per < min_pg_per_osd && per) {
      ostringstream ss;
      ss << "too few PGs per OSD (" << per
	 << " < min " << min_pg_per_osd << ")";
      checks->add("TOO_FEW_PGS", HEALTH_WARN, ss.str(),
		  min_pg_per_osd - per);
    }
  }

  // TOO_MANY_PGS
  auto max_pg_per_osd = cct->_conf.get_val<uint64_t>("mon_max_pg_per_osd");
  // 上限检查也要求存在参与分配的设备和正阈值。
  if (num_in && max_pg_per_osd > 0) {
    auto per = sum_pg_up / num_in;
    // 仅在超过上限时登记超出的平均 PG 数。
    if (per > max_pg_per_osd) {
      ostringstream ss;
      ss << "too many PGs per OSD (" << per
	 << " > max " << max_pg_per_osd << ")";
      checks->add("TOO_MANY_PGS", HEALTH_WARN, ss.str(),
		  per - max_pg_per_osd);
    }
  }

  // TOO_FEW_OSDS
  auto warn_too_few_osds = cct->_conf.get_val<bool>("mon_warn_on_too_few_osds");
  const auto pool_size = cct->_conf.get_osd_pool_default_total_size();
  // 这里比较设备总数与默认池所需的总副本数，受独立开关控制。
  if (warn_too_few_osds && osdmap.get_num_osds() < pool_size) {
    ostringstream ss;
    ss << "OSD count " << osdmap.get_num_osds()
       << " < osd_pool_default_num_zones * osd_pool_default_size "
       << pool_size;
    checks->add("TOO_FEW_OSDS", HEALTH_WARN, ss.str(),
                pool_size - osdmap.get_num_osds());
  }

  // SLOW_PING_TIME
  // Convert milliseconds to microseconds
  auto warn_slow_ping_time = cct->_conf.get_val<double>("mon_warn_on_slow_ping_time") * 1000;
  auto grace = cct->_conf.get_val<int64_t>("osd_heartbeat_grace");
  // 显式毫秒阈值为零时，改用心跳宽限秒数乘比例并转成微秒。
  if (warn_slow_ping_time == 0) {
    double ratio = cct->_conf.get_val<double>("mon_warn_on_slow_ping_ratio");
    warn_slow_ping_time = grace;
    warn_slow_ping_time *= 1000000 * ratio; // Seconds of grace to microseconds at ratio
  }
  // 正阈值才遍历设备，读修复次数检查也位于这个分支内。
  if (warn_slow_ping_time > 0) {

    // 每条有向心跳记录保留用于排序的时延和两端设备编号。
    struct mon_ping_item_t {
      // 取三个窗口中最大的微秒值作为比较依据。
      uint32_t pingtime;
      // 上报心跳观测的源 OSD。
      int from;
      // 与源设备通信的对端 OSD。
      int to;
      // 趋势标记只补充说明，不参与超限判断。
      bool improving;

      // 时延相同时再比较源和对端，避免集合合并不同链路。
      bool operator<(const mon_ping_item_t& rhs) const {
        if (pingtime < rhs.pingtime)
          return true;
        if (pingtime > rhs.pingtime)
          return false;
        if (from < rhs.from)
          return true;
        if (from > rhs.from)
          return false;
        return to < rhs.to;
      }
    };

    list<string> detail_back;
    list<string> detail_front;
    list<string> detail;
    set<mon_ping_item_t> back_sorted, front_sorted;
    // 对每个上报设备分别检查其所有对端的前后端心跳。
    for (auto i : osd_stat) {
      for (auto j : i.second.hb_pingtime) {

	// Maybe source info is old
	// 距上次更新超过六十倍心跳宽限时间的样本不再参与。
	if (now.sec() - j.second.last_update > grace * 60)
	  continue;

	mon_ping_item_t back;
	// 后端三个窗口任一超限就保留该方向的最慢值。
	back.pingtime = std::max(j.second.back_pingtime[0], j.second.back_pingtime[1]);
	back.pingtime = std::max(back.pingtime, j.second.back_pingtime[2]);
	back.from = i.first;
	back.to = j.first;
	// 只有慢链路才检查短窗口时延是否逐级下降并加入排序集合。
	if (back.pingtime > warn_slow_ping_time) {
	  back.improving = (j.second.back_pingtime[0] < j.second.back_pingtime[1]
			    && j.second.back_pingtime[1] < j.second.back_pingtime[2]);
	  back_sorted.emplace(back);
	}

	mon_ping_item_t front;
	// 前端同样以自身三个窗口的最大值判定超限。
	front.pingtime = std::max(j.second.front_pingtime[0], j.second.front_pingtime[1]);
	front.pingtime = std::max(front.pingtime, j.second.front_pingtime[2]);
	front.from = i.first;
	front.to = j.first;
	if (front.pingtime > warn_slow_ping_time) {
	  // 此处趋势比较最后取的是后端第三个窗口，前端超限判断不受它影响。
	  front.improving = (j.second.front_pingtime[0] < j.second.front_pingtime[1]
			     && j.second.front_pingtime[1] < j.second.back_pingtime[2]);
	  front_sorted.emplace(front);
	}
      }
      // 每台设备遍历完对端后只检查一次已修复的分片数。
      if (i.second.num_shards_repaired >
		      cct->_conf.get_val<uint64_t>("mon_osd_warn_num_repaired")) {
        ostringstream ss;
	ss << "osd." << i.first << " had " << i.second.num_shards_repaired << " reads repaired";
        detail.push_back(ss.str());
      }
    }
    // 有设备超过修复阈值时按设备数登记警告。
    if (!detail.empty()) {
      ostringstream ss;
      ss << "Too many repaired reads on " << detail.size() << " OSDs";
      auto& d = checks->add("OSD_TOO_MANY_REPAIRS", HEALTH_WARN, ss.str(),
		      detail.size());
      d.detail.swap(detail);
    }
    int max_detail = 10;
    // 反向遍历使最慢的后端链路优先占用有限的明细名额。
    for (auto &sback : boost::adaptors::reverse(back_sorted)) {
      ostringstream ss;
      if (max_detail == 0) {
	ss << "Truncated long network list.  Use ceph daemon mgr.# dump_osd_network for more information";
        detail_back.push_back(ss.str());
        break;
      }
      max_detail--;
      ss << "Slow OSD heartbeats on back from osd." << sback.from
	 << " [" << osd_parentage(osdmap, sback.from) << "]"
         << (osdmap.is_down(sback.from) ? " (down)" : "")
	 << " to osd." << sback.to
	 << " [" << osd_parentage(osdmap, sback.to) << "]"
         << (osdmap.is_down(sback.to) ? " (down)" : "")
	 << " " << fixed_u_to_string(sback.pingtime, 3) << " msec"
	 << (sback.improving ? " possibly improving" : "");
      detail_back.push_back(ss.str());
    }
    // 前端另有十条明细额度，与后端互不挤占。
    max_detail = 10;
    for (auto &sfront : boost::adaptors::reverse(front_sorted)) {
      ostringstream ss;
      if (max_detail == 0) {
	ss << "Truncated long network list.  Use ceph daemon mgr.# dump_osd_network for more information";
        detail_front.push_back(ss.str());
        break;
      }
      max_detail--;
      // Get crush parentage for each osd
      ss << "Slow OSD heartbeats on front from osd." << sfront.from
	 << " [" << osd_parentage(osdmap, sfront.from) << "]"
         << (osdmap.is_down(sfront.from) ? " (down)" : "")
         << " to osd." << sfront.to
	 << " [" << osd_parentage(osdmap, sfront.to) << "]"
         << (osdmap.is_down(sfront.to) ? " (down)" : "")
	 << " " << fixed_u_to_string(sfront.pingtime, 3) << " msec"
	 << (sfront.improving ? " possibly improving" : "");
      detail_front.push_back(ss.str());
    }
    // 两张网络各自生成健康项，最慢时延从对应有序集合取得。
    if (detail_back.size() != 0) {
      ostringstream ss;
      ss << "Slow OSD heartbeats on back (longest "
	 << fixed_u_to_string(back_sorted.rbegin()->pingtime, 3) << "ms)";
      auto& d = checks->add("OSD_SLOW_PING_TIME_BACK", HEALTH_WARN, ss.str(),
		      back_sorted.size());
      d.detail.swap(detail_back);
    }
    if (detail_front.size() != 0) {
      ostringstream ss;
      ss << "Slow OSD heartbeats on front (longest "
	 << fixed_u_to_string(front_sorted.rbegin()->pingtime, 3) << "ms)";
      auto& d = checks->add("OSD_SLOW_PING_TIME_FRONT", HEALTH_WARN, ss.str(),
		      front_sorted.size());
      d.detail.swap(detail_front);
    }
  }

  // SMALLER_PGP_NUM
  // MANY_OBJECTS_PER_PG
  // 依赖全局 PG 数求平均值，空映射不作池间比较。
  if (!pg_stat.empty()) {
    list<string> pgp_detail, many_detail;
    const auto mon_pg_warn_min_objects =
      cct->_conf.get_val<int64_t>("mon_pg_warn_min_objects");
    const auto mon_pg_warn_min_pool_objects =
      cct->_conf.get_val<int64_t>("mon_pg_warn_min_pool_objects");
    const auto mon_pg_warn_max_object_skew =
      cct->_conf.get_val<double>("mon_pg_warn_max_object_skew");
    // 逐池核对目标分布和对象密度，已从映射移除的池跳过。
    for (auto p = pg_pool_sum.begin();
         p != pg_pool_sum.end();
         ++p) {
      const pg_pool_t *pi = osdmap.get_pg_pool(p->first);
      if (!pi)
	continue;   // in case osdmap changes haven't propagated to PGMap yet
      const string& name = osdmap.get_pool_name(p->first);
      // NOTE: we use pg_num_target and pgp_num_target for the purposes of
      // the warnings.  If the cluster is failing to converge on the target
      // values that is a separate issue!
      // 比较两个目标值，启用模拟删除时排除带删除标记的池。
      if (pi->get_pg_num_target() > pi->get_pgp_num_target() &&
	  !(name.find(".DELETED") != string::npos &&
	    cct->_conf->mon_fake_pool_delete)) {
	ostringstream ss;
	ss << "pool " << name << " pg_num "
	   << pi->get_pg_num_target()
	   << " > pgp_num " << pi->get_pgp_num_target();
	pgp_detail.push_back(ss.str());
      }
      // 全局平均按已有 PG 明细求值，先检查全局和池内样本是否足够。
      int average_objects_per_pg = pg_sum.stats.sum.num_objects / pg_stat.size();
      if (average_objects_per_pg > 0 &&
          pg_sum.stats.sum.num_objects >= mon_pg_warn_min_objects &&
          p->second.stats.sum.num_objects >= mon_pg_warn_min_pool_objects) {
	// 池内密度按目标 PG 数估算，再与全局平均比较。
	int objects_per_pg = p->second.stats.sum.num_objects /
	  pi->get_pg_num_target();
	float ratio = (float)objects_per_pg / (float)average_objects_per_pg;
	// 正阈值才启用偏斜检查，等于阈值不触发。
	if (mon_pg_warn_max_object_skew > 0 &&
	    ratio > mon_pg_warn_max_object_skew) {
	  ostringstream ss;
	  // 已启用自动伸缩的池不加入对象密度过高的告警列表。
	  if (pi->pg_autoscale_mode != pg_pool_t::pg_autoscale_mode_t::ON) {
	      ss << "pool " << name << " objects per pg ("
		 << objects_per_pg << ") is more than " << ratio
		 << " times cluster average ("
		 << average_objects_per_pg << ")";
	      many_detail.push_back(ss.str());
	  }
	}
      }
    }
    // 目标 PG 数不匹配和对象密度偏高分别形成健康项。
    if (!pgp_detail.empty()) {
      ostringstream ss;
      ss << pgp_detail.size() << " pools have pg_num > pgp_num";
      auto& d = checks->add("SMALLER_PGP_NUM", HEALTH_WARN, ss.str(),
			    pgp_detail.size());
      d.detail.swap(pgp_detail);
    }
    if (!many_detail.empty()) {
      ostringstream ss;
      ss << many_detail.size() << " pools have many more objects per pg than"
	 << " average";
      auto& d = checks->add("MANY_OBJECTS_PER_PG", HEALTH_WARN, ss.str(),
			    many_detail.size());
      d.detail.swap(many_detail);
    }
  }

  // POOL_FULL
  // POOL_NEAR_FULL
  {
    // 将两个配额百分数转换为比例，分别判定警告和严重级别。
    float warn_threshold = (float)g_conf().get_val<int64_t>("mon_pool_quota_warn_threshold")/100;
    float crit_threshold = (float)g_conf().get_val<int64_t>("mon_pool_quota_crit_threshold")/100;
    list<string> full_detail, nearfull_detail;
    unsigned full_pools = 0, nearfull_pools = 0;
    // 仅检查当前映射中已有用量统计的池。
    for (auto it : pools) {
      auto it2 = pg_pool_sum.find(it.first);
      if (it2 == pg_pool_sum.end()) {
	continue;
      }
      const pool_stat_t *pstat = &it2->second;
      const object_stat_sum_t& sum = pstat->stats.sum;
      const string& pool_name = osdmap.get_pool_name(it.first);
      const pg_pool_t &pool = it.second;
      bool full = false, nearfull = false;
      // 对象数配额为零表示不按对象数限制。
      if (pool.quota_max_objects > 0) {
	stringstream ss;
	// 已达到硬配额时此分支留空，只有尚未到顶的用量才比较严重和警告阈值。
	if ((uint64_t)sum.num_objects >= pool.quota_max_objects) {
	} else if (crit_threshold > 0 &&
		   sum.num_objects >= pool.quota_max_objects*crit_threshold) {
	  ss << "pool '" << pool_name
	     << "' has " << sum.num_objects << " objects"
	     << " (max " << pool.quota_max_objects << ")";
	  full_detail.push_back(ss.str());
	  full = true;
	} else if (warn_threshold > 0 &&
		   sum.num_objects >= pool.quota_max_objects*warn_threshold) {
	  ss << "pool '" << pool_name
	     << "' has " << sum.num_objects << " objects"
	     << " (max " << pool.quota_max_objects << ")";
	  nearfull_detail.push_back(ss.str());
	  nearfull = true;
	}
      }
      // 字节配额独立检查，同一池可能同时命中两个维度。
      if (pool.quota_max_bytes > 0) {
	stringstream ss;
	// 字节达到硬配额时也跳过本段的两级预警。
	if ((uint64_t)sum.num_bytes >= pool.quota_max_bytes) {
	} else if (crit_threshold > 0 &&
		   sum.num_bytes >= pool.quota_max_bytes*crit_threshold) {
	  ss << "pool '" << pool_name
	     << "' has " << byte_u_t(sum.num_bytes)
	     << " (max " << byte_u_t(pool.quota_max_bytes) << ")";
	  full_detail.push_back(ss.str());
	  full = true;
	} else if (warn_threshold > 0 &&
		   sum.num_bytes >= pool.quota_max_bytes*warn_threshold) {
	  ss << "pool '" << pool_name
	     << "' has " << byte_u_t(sum.num_bytes)
	     << " (max " << byte_u_t(pool.quota_max_bytes) << ")";
	  nearfull_detail.push_back(ss.str());
	  nearfull = true;
	}
      }
      // 两种严重程度分别按池计数，同一级别命中两个维度只计一次。
      if (full) {
	++full_pools;
      }
      if (nearfull) {
	++nearfull_pools;
      }
    }
    // 严重阈值对应错误级健康项，普通阈值对应警告。
    if (full_pools) {
      ostringstream ss;
      ss << full_pools << " pools full";
      auto& d = checks->add("POOL_FULL", HEALTH_ERR, ss.str(), full_pools);
      d.detail.swap(full_detail);
    }
    if (nearfull_pools) {
      ostringstream ss;
      ss << nearfull_pools << " pools nearfull";
      auto& d = checks->add("POOL_NEAR_FULL", HEALTH_WARN, ss.str(), nearfull_pools);
      d.detail.swap(nearfull_detail);
    }
  }

  // OBJECT_MISPLACED
  // 错位告警可单独关闭，计算占比还要求副本总数为正。
  if (pg_sum.stats.sum.num_objects_misplaced &&
      pg_sum.stats.sum.num_object_copies > 0 &&
      cct->_conf->mon_warn_on_misplaced) {
    double pc = (double)pg_sum.stats.sum.num_objects_misplaced /
      (double)pg_sum.stats.sum.num_object_copies * (double)100.0;
    char b[20];
    snprintf(b, sizeof(b), "%.3lf", pc);
    ostringstream ss;
    ss << pg_sum.stats.sum.num_objects_misplaced
       << "/" << pg_sum.stats.sum.num_object_copies << " objects misplaced ("
       << b << "%)";
    checks->add("OBJECT_MISPLACED", HEALTH_WARN, ss.str(),
		pg_sum.stats.sum.num_objects_misplaced);
  }

  // OBJECT_UNFOUND
  // 未找到的对象按逻辑对象总数计算比例，分母与错位检查不同。
  if (pg_sum.stats.sum.num_objects_unfound &&
      pg_sum.stats.sum.num_objects) {
    double pc = (double)pg_sum.stats.sum.num_objects_unfound /
      (double)pg_sum.stats.sum.num_objects * (double)100.0;
    char b[20];
    snprintf(b, sizeof(b), "%.3lf", pc);
    ostringstream ss;
    ss << pg_sum.stats.sum.num_objects_unfound
       << "/" << pg_sum.stats.sum.num_objects << " objects unfound (" << b << "%)";
    auto& d = checks->add("OBJECT_UNFOUND", HEALTH_WARN, ss.str(),
			  pg_sum.stats.sum.num_objects_unfound);

    // 只为确有未找到对象的 PG 追加入选明细，不改变全局对象计数。
    for (auto& p : pg_stat) {
      if (p.second.stats.sum.num_objects_unfound) {
	ostringstream ss;
	ss << "pg " << p.first
	   << " has " << p.second.stats.sum.num_objects_unfound
	   << " unfound objects";
	d.detail.push_back(ss.str());
	if (d.detail.size() > max) {
	  d.detail.push_back("(additional pgs left out for brevity)");
	  break;
	}
      }
    }
  }

  // REQUEST_SLOW
  // REQUEST_STUCK
  // SLOW_OPS unifies them in mimic.
  // 旧版本集群才从排队直方图生成慢请求告警，先用全局上界过滤。
  if (osdmap.require_osd_release < ceph_release_t::mimic &&
      cct->_conf->mon_osd_warn_op_age > 0 &&
      !osd_sum.op_queue_age_hist.h.empty() &&
      osd_sum.op_queue_age_hist.upper_bound() / 1000.0 >
      cct->_conf->mon_osd_warn_op_age) {
    list<string> warn_detail, error_detail;
    unsigned warn = 0, error = 0;
    // 用告警秒数乘错误倍率得到更严重的阻塞阈值。
    float err_age =
      cct->_conf->mon_osd_warn_op_age * cct->_conf->mon_osd_err_op_age_ratio;
    const pow2_hist_t& h = osd_sum.op_queue_age_hist;
    // 从最长等待桶向下扫描，将毫秒边界转成秒，低于警戒线即可结束。
    for (unsigned i = h.h.size() - 1; i > 0; --i) {
      float ub = (float)(1 << i) / 1000.0;
      if (ub < cct->_conf->mon_osd_warn_op_age)
	break;
      if (h.h[i]) {
	ostringstream ss;
	ss << h.h[i] << " ops are blocked > " << ub << " sec";
	// 按桶上界是否严格超过错误阈值，将操作数分入两个等级。
	if (ub > err_age) {
	  error += h.h[i];
	  error_detail.push_back(ss.str());
	} else {
	  warn += h.h[i];
	  warn_detail.push_back(ss.str());
	}
      }
    }

    map<float,set<int>> warn_osd_by_max; // max -> osds
    map<float,set<int>> error_osd_by_max; // max -> osds
    // 全局发现超时后才逐设备定位各自最长的非空超时桶。
    if (!warn_detail.empty() || !error_detail.empty()) {
      for (auto& p : osd_stat) {
	const pow2_hist_t& h = p.second.op_queue_age_hist;
	for (unsigned i = h.h.size() - 1; i > 0; --i) {
	  float ub = (float)(1 << i) / 1000.0;
	  if (ub < cct->_conf->mon_osd_warn_op_age)
	    break;
	  if (h.h[i]) {
	    if (ub > err_age) {
	      error_osd_by_max[ub].insert(p.first);
	    } else {
	      warn_osd_by_max[ub].insert(p.first);
	    }
	    // 每台设备只按最严重的一档归组，避免在多档中重复列出。
	    break;
	  }
	}
      }
    }

    // 慢请求和阻塞请求分别用各档累计操作数生成健康项。
    if (!warn_detail.empty()) {
      ostringstream ss;
      ss << warn << " slow requests are blocked > "
	 << cct->_conf->mon_osd_warn_op_age << " sec";
      auto& d = checks->add("REQUEST_SLOW", HEALTH_WARN, ss.str(), warn);
      d.detail.swap(warn_detail);
      int left = max;
      for (auto& p : warn_osd_by_max) {
	ostringstream ss;
	if (p.second.size() > 1) {
	  ss << "osds " << p.second
             << " have blocked requests > " << p.first << " sec";
	} else {
	  ss << "osd." << *p.second.begin()
             << " has blocked requests > " << p.first << " sec";
	}
	d.detail.push_back(ss.str());
	if (--left == 0) {
	  break;
	}
      }
    }
    if (!error_detail.empty()) {
      ostringstream ss;
      ss << error << " stuck requests are blocked > "
	 << err_age << " sec";
      auto& d = checks->add("REQUEST_STUCK", HEALTH_ERR, ss.str(), error);
      d.detail.swap(error_detail);
      int left = max;
      for (auto& p : error_osd_by_max) {
	ostringstream ss;
	if (p.second.size() > 1) {
	  ss << "osds " << p.second
             << " have stuck requests > " << p.first << " sec";
	} else {
	  ss << "osd." << *p.second.begin()
             << " has stuck requests > " << p.first << " sec";
	}
	d.detail.push_back(ss.str());
	if (--left == 0) {
	  break;
	}
      }
    }
  }

  // OBJECT_STORE_WARN
  // 将按设备保存的存储后端告警转为按告警码归类的统计。
  if (osd_sum.os_alerts.size()) {
    map<string, pair<size_t, list<string>>> os_alerts_sum;

    // 每台设备重新分配明细额度，再逐条合并相同的告警码。
    for (auto& a : osd_sum.os_alerts) {
      int left = max;
      string s0 = " osd.";
      s0 += stringify(a.first);
      for (auto& aa : a.second) {
        string s(s0);
        s += " ";
        s += aa.second;
        auto it = os_alerts_sum.find(aa.first);
        // 首次遇到该告警码时建立计数和说明列表，后续设备继续追加。
        if (it == os_alerts_sum.end()) {
          list<string> d;
          d.emplace_back(s);
          os_alerts_sum.emplace(aa.first, std::make_pair(1, d));
        } else {
          auto& p = it->second;
          ++p.first;
          p.second.emplace_back(s);
        }
	// 额度耗尽只结束当前设备的遍历，下一台设备仍参与汇总。
	if (--left == 0) {
	  break;
	}
      }
    }

    // 每个告警码生成一项警告，已知类型附上对应的原因说明。
    for (auto& asum : os_alerts_sum) {
      string summary = stringify(asum.second.first) + " OSD(s)";
      if (asum.first == "BLUEFS_SPILLOVER") {
	summary += " experiencing BlueFS spillover";
      } else if (asum.first == "BLUESTORE_NO_COMPRESSION") {
	summary += " have broken BlueStore compression";
      } else if (asum.first == "BLUESTORE_LEGACY_STATFS") {
	summary += " reporting legacy (not per-pool) BlueStore stats";
      } else if (asum.first == "BLUESTORE_DISK_SIZE_MISMATCH") {
	summary += " have dangerous mismatch between BlueStore block device and free list sizes";
      } else if (asum.first == "BLUESTORE_NO_PER_PG_OMAP") {
	summary += " reporting legacy (not per-pg) BlueStore omap";
      } else if (asum.first == "BLUESTORE_NO_PER_POOL_OMAP") {
	summary += " reporting legacy (not per-pool) BlueStore omap usage stats";
      } else if (asum.first == "BLUESTORE_NO_DB_SHARDING") {
	summary += " not using RocksDB column family sharding";
      } else if (asum.first == "BLUESTORE_LEGACY_MIN_ALLOC_SIZE") {
	summary += " using a BlueStore allocation unit that differs from the current default";
      } else if (asum.first == "BLUESTORE_SPURIOUS_READ_ERRORS") {
        summary += " have spurious read errors";
      } else if (asum.first == "BLUESTORE_SLOW_OP_ALERT") {
        summary += " experiencing slow operations in BlueStore";
      } else if (asum.first == "BLOCK_DEVICE_STALLED_READ_ALERT") {
        summary += " experiencing stalled read in block device of BlueStore";
      } else if (asum.first == "WAL_DEVICE_STALLED_READ_ALERT") {
        summary += " experiencing stalled read in wal device of BlueFS";
      } else if (asum.first == "BLUESTORE_BLUEFS_OVERSIZED") {
        summary += " have BlueFS usage exceeding configured ratio of main device size";
      } else if (asum.first == "DB_DEVICE_STALLED_READ_ALERT") {
        summary += " experiencing stalled read in db device of BlueFS";
      } else if (asum.first.find("_DISCARD_QUEUE") != std::string::npos) {
        summary += " experiencing slow discard operations";
      } else if (asum.first == "BLUESTORE_FREE_FRAGMENTATION") {
        summary += " experiencing high free space fragmentation of BlueStore";
      } else if (asum.first == "EXTBLKDEV") {
        summary += " reporting problems with ExtBlkDev plugin";
      }

      // 保留原告警码和已收集的设备计数，供监视器按类型合并。
      auto& d = checks->add(asum.first, HEALTH_WARN, summary, asum.second.first);
      for (auto& s : asum.second.second) {
        d.detail.push_back(s);
      }
    }
  }
  // PG_NOT_SCRUBBED
  // PG_NOT_DEEP_SCRUBBED
  // 普通校验或深度校验任一检查启用时才遍历 PG。
  if (cct->_conf->mon_warn_pg_not_scrubbed_ratio ||
        cct->_conf->mon_warn_pg_not_deep_scrubbed_ratio) {
    list<string> detail, deep_detail;
    int detail_max = max, deep_detail_max = max;
    int detail_more = 0, deep_detail_more = 0;
    int detail_total = 0, deep_detail_total = 0;
    // 两种校验共用池查询，已删除的池不再检查其周期。
    for (auto& p : pg_stat) {
      int64_t pnum =  p.first.pool();
      auto pool = osdmap.get_pg_pool(pnum);
      if (!pool)
        continue;
      if (cct->_conf->mon_warn_pg_not_scrubbed_ratio) {
        double scrub_max_interval = 0;
        // 普通校验优先使用池配置，未给出正间隔时回退到全局值。
        pool->opts.get(pool_opts_t::SCRUB_MAX_INTERVAL, &scrub_max_interval);
        if (scrub_max_interval <= 0) {
          scrub_max_interval = cct->_conf->osd_scrub_max_interval;
        }
        // 允许时长为正常周期再加按比例计算的宽限时间。
        const double age = (cct->_conf->mon_warn_pg_not_scrubbed_ratio * scrub_max_interval) +
          scrub_max_interval;
        utime_t cutoff = now;
        cutoff -= age;
        // 上次校验早于截止时刻才计入，明细写满后仍累计超期总数。
        if (p.second.last_scrub_stamp < cutoff) {
          if (detail_max > 0) {
            ostringstream ss;
            ss << "pg " << p.first << " not scrubbed since "
               << p.second.last_scrub_stamp;
            detail.push_back(ss.str());
            --detail_max;
          } else {
            ++detail_more;
          }
          ++detail_total;
        }
      }
      // 深度校验独立启用，使用自己的周期、时间戳和明细额度。
      if (cct->_conf->mon_warn_pg_not_deep_scrubbed_ratio) {
        double deep_scrub_interval = 0;
        pool->opts.get(pool_opts_t::DEEP_SCRUB_INTERVAL, &deep_scrub_interval);
        // 池级深度校验周期无效时改用设备默认周期。
        if (deep_scrub_interval <= 0) {
          deep_scrub_interval = cct->_conf->osd_deep_scrub_interval;
        }
        double deep_age = (cct->_conf->mon_warn_pg_not_deep_scrubbed_ratio * deep_scrub_interval) +
          deep_scrub_interval;
        utime_t deep_cutoff = now;
        deep_cutoff -= deep_age;
        // 只与上次深度校验比较，普通校验不能消除此项超期。
        if (p.second.last_deep_scrub_stamp < deep_cutoff) {
          if (deep_detail_max > 0) {
            ostringstream ss;
            ss << "pg " << p.first << " not deep-scrubbed since "
               << p.second.last_deep_scrub_stamp;
            deep_detail.push_back(ss.str());
            --deep_detail_max;
          } else {
            ++deep_detail_more;
          }
          ++deep_detail_total;
        }
      }
    }
    // 普通与深度校验分别按超期总数报告，截断只影响展示的详情。
    if (detail_total) {
      ostringstream ss;
      ss << detail_total << " pgs not scrubbed in time";
      auto& d = checks->add("PG_NOT_SCRUBBED", HEALTH_WARN, ss.str(), detail_total);

      if (!detail.empty()) {
        d.detail.swap(detail);

        if (detail_more) {
          ostringstream ss;
          ss << detail_more << " more pgs... ";
          d.detail.push_back(ss.str());
        }
      }
    }
    if (deep_detail_total) {
      ostringstream ss;
      ss << deep_detail_total << " pgs not deep-scrubbed in time";
      auto& d = checks->add("PG_NOT_DEEP_SCRUBBED", HEALTH_WARN, ss.str(),
			    deep_detail_total);

      if (!deep_detail.empty()) {
        d.detail.swap(deep_detail);

        if (deep_detail_more) {
          ostringstream ss;
          ss << deep_detail_more << " more pgs... ";
          d.detail.push_back(ss.str());
        }
      }
    }
  }

  // POOL_APP
  // 启用应用标记检查后才逐池判断是否缺少应用元数据。
  if (g_conf().get_val<bool>("mon_warn_on_pool_no_app")) {
    list<string> detail;
    for (auto &it : pools) {
      const pg_pool_t &pool = it.second;
      const string& pool_name = osdmap.get_pool_name(it.first);
      // application metadata is not encoded until luminous is minimum
      // required release
      // 分层池无需单独声明应用，其他池缺少元数据时才检查创建时间。
      if (pool.application_metadata.empty() && !pool.is_tier()) {
        utime_t now(ceph::real_clock::now());
        // 新池创建后的宽限秒数内暂不报告，给调用方留出设置应用的时间。
        if ((now - pool.get_create_time()) >
            g_conf().get_val<std::chrono::seconds>("mon_warn_on_pool_no_app_grace").count()) {
          stringstream ss;
          ss << "application not enabled on pool '" << pool_name << "'";
          detail.push_back(ss.str());
        }
      }
    }
    if (!detail.empty()) {
      ostringstream ss;
      ss << detail.size() << " pool(s) do not have an application enabled";
      auto& d = checks->add("POOL_APP_NOT_ENABLED", HEALTH_WARN, ss.str(),
			    detail.size());
      stringstream tip;
      tip << "use 'ceph osd pool application enable <pool-name> "
          << "<app-name>', where <app-name> is 'cephfs', 'rbd', 'rgw', "
          << "or freeform for custom applications.";
      detail.push_back(tip.str());
      d.detail.swap(detail);
    }
  }

  // PG_SLOW_SNAP_TRIMMING
  // 有 PG 且队列阈值为正时才统计快照清理积压。
  if (!pg_stat.empty() && cct->_conf->mon_osd_snap_trim_queue_warn_on > 0) {
    uint32_t snapthreshold = cct->_conf->mon_osd_snap_trim_queue_warn_on;
    uint64_t snaptrimq_exceeded = 0;
    uint32_t longest_queue = 0;
    const pg_t* longest_q_pg = nullptr;
    list<string> detail;

    // 即使明细已满仍遍历所有 PG，保留准确的超限数和最长队列。
    for (auto& i: pg_stat) {
      uint32_t current_len = i.second.snaptrimq_len;
      // 队列长度等于阈值也算超限。
      if (current_len >= snapthreshold) {
        snaptrimq_exceeded++;
        // 并列最长时保留本次遍历较晚遇到的 PG。
        if (longest_queue <= current_len) {
          longest_q_pg = &i.first;
          longest_queue = current_len;
        }
        // 为省略提示预留位置，达到明细上限后仅继续统计。
        if (detail.size() < max - 1) {
          stringstream ss;
          ss << "snap trim queue for pg " << i.first << " at " << current_len;
          detail.push_back(ss.str());
          continue;
        }
        if (detail.size() < max) {
          detail.push_back("...more pgs affected");
          continue;
        }
      }
    }

    // 至少一次超限才会解引用最长队列对应的 PG 标识。
    if (snaptrimq_exceeded) {
      {
         ostringstream ss;
         ss << "longest queue on pg " << *longest_q_pg << " at " << longest_queue;
         detail.push_back(ss.str());
      }

      stringstream ss;
      ss << "snap trim queue for " << snaptrimq_exceeded << " pg(s) >= " << snapthreshold << " (mon_osd_snap_trim_queue_warn_on)";
      auto& d = checks->add("PG_SLOW_SNAP_TRIMMING", HEALTH_WARN, ss.str(),
			    snaptrimq_exceeded);
      detail.push_back("try decreasing \"osd snap trim sleep\" and/or increasing \"osd pg max concurrent snap trims\".");
      d.detail.swap(detail);
    }
  }
}

void PGMap::print_summary(ceph::Formatter *f, ostream *out) const
{
  if (f) {
    f->open_array_section("pgs_by_pool_state");
    for (auto& i: num_pg_by_pool_state) {
      f->open_object_section("per_pool_pgs_by_state");
      f->dump_int("pool_id", i.first);
      f->open_array_section("pg_state_counts");
      for (auto& j : i.second) {
        f->open_object_section("pg_state_count");
        f->dump_string("state_name", pg_state_string(j.first));
        f->dump_int("count", j.second);
        f->close_section();
      }
      f->close_section();
      f->close_section();
    }
    f->close_section();
  }
  PGMapDigest::print_summary(f, out);
}

int process_pg_map_command(
  const string& orig_prefix,
  const cmdmap_t& orig_cmdmap,
  const PGMap& pg_map,
  const OSDMap& osdmap,
  ceph::Formatter *f,
  stringstream *ss,
  bufferlist *odata)
{
  string prefix = orig_prefix;
  auto cmdmap = orig_cmdmap;

  string omap_stats_note =
      "\n* NOTE: Omap statistics are gathered during deep scrub and "
      "may be inaccurate soon afterwards depending on utilization. See "
      "http://docs.ceph.com/en/latest/dev/placement-group/#omap-statistics "
      "for further details.\n";
  bool omap_stats_note_required = false;

  // perhaps these would be better in the parsing, but it's weird
  bool primary = false;
  if (prefix == "pg dump_json") {
    vector<string> v;
    v.push_back(string("all"));
    cmd_putval(g_ceph_context, cmdmap, "dumpcontents", v);
    prefix = "pg dump";
  } else if (prefix == "pg dump_pools_json") {
    vector<string> v;
    v.push_back(string("pools"));
    cmd_putval(g_ceph_context, cmdmap, "dumpcontents", v);
    prefix = "pg dump";
  } else if (prefix == "pg ls-by-primary") {
    primary = true;
    prefix = "pg ls";
  } else if (prefix == "pg ls-by-osd") {
    prefix = "pg ls";
  } else if (prefix == "pg ls-by-pool") {
    prefix = "pg ls";
    string poolstr;
    cmd_getval(cmdmap, "poolstr", poolstr);
    int64_t pool = osdmap.lookup_pg_pool_name(poolstr.c_str());
    if (pool < 0) {
      *ss << "pool " << poolstr << " does not exist";
      return -ENOENT;
    }
    cmd_putval(g_ceph_context, cmdmap, "pool", pool);
  }

  stringstream ds;
  if (prefix == "pg stat") {
    if (f) {
      f->open_object_section("pg_summary");
      pg_map.print_oneline_summary(f, NULL);
      f->close_section();
      f->flush(ds);
    } else {
      ds << pg_map;
    }
    odata->append(ds);
    return 0;
  }

  if (prefix == "pg getmap") {
    pg_map.encode(*odata);
    *ss << "got pgmap version " << pg_map.version;
    return 0;
  }

  if (prefix == "pg dump") {
    string val;
    vector<string> dumpcontents;
    set<string> what;
    if (cmd_getval(cmdmap, "dumpcontents", dumpcontents)) {
      copy(dumpcontents.begin(), dumpcontents.end(),
           inserter(what, what.end()));
    }
    if (what.empty())
      what.insert("all");
    if (f) {
      if (what.count("all")) {
	f->open_object_section("pg_map");
	pg_map.dump(f);
	f->close_section();
      } else if (what.count("summary") || what.count("sum")) {
	f->open_object_section("pg_map");
	pg_map.dump_basic(f);
	f->close_section();
      } else {
	if (what.count("pools")) {
	  pg_map.dump_pool_stats(f);
	}
	if (what.count("osds")) {
	  pg_map.dump_osd_stats(f);
	}
	if (what.count("pgs")) {
	  pg_map.dump_pg_stats(f, false);
	}
	if (what.count("pgs_brief")) {
	  pg_map.dump_pg_stats(f, true);
	}
	if (what.count("delta")) {
	  f->open_object_section("delta");
	  pg_map.dump_delta(f);
	  f->close_section();
	}
      }
      f->flush(*odata);
    } else {
      if (what.count("all")) {
	pg_map.dump(ds);
        omap_stats_note_required = true;
      } else if (what.count("summary") || what.count("sum")) {
	pg_map.dump_basic(ds);
	pg_map.dump_pg_sum_stats(ds, true);
	pg_map.dump_osd_sum_stats(ds);
        omap_stats_note_required = true;
      } else {
	if (what.count("pgs_brief")) {
	  pg_map.dump_pg_stats(ds, true);
	}
	bool header = true;
	if (what.count("pgs")) {
	  pg_map.dump_pg_stats(ds, false);
	  header = false;
          omap_stats_note_required = true;
	}
	if (what.count("pools")) {
	  pg_map.dump_pool_stats(ds, header);
          omap_stats_note_required = true;
	}
	if (what.count("osds")) {
	  pg_map.dump_osd_stats(ds);
	}
      }
      odata->append(ds);
      if (omap_stats_note_required) {
        odata->append(omap_stats_note);
      }
    }
    *ss << "dumped " << what;
    return 0;
  }

  if (prefix == "pg ls") {
    int64_t osd = -1;
    int64_t pool = -1;
    vector<string>states;
    set<pg_t> pgs;
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "osd", osd);
    cmd_getval(cmdmap, "states", states);
    if (pool >= 0 && !osdmap.have_pg_pool(pool)) {
      *ss << "pool " << pool << " does not exist";
      return -ENOENT;
    }
    if (osd >= 0 && !osdmap.is_up(osd)) {
      *ss << "osd " << osd << " is not up";
      return -EAGAIN;
    }
    if (states.empty())
      states.push_back("all");

    uint64_t state = 0;

    while (!states.empty()) {
      string state_str = states.back();

      if (state_str == "all") {
        state = -1;
        break;
      } else {
        auto filter = pg_string_state(state_str);
        if (!filter) {
          *ss << "'" << state_str << "' is not a valid pg state,"
              << " available choices: " << pg_state_string(0xFFFFFFFF);
          return -EINVAL;
        }
        state |= *filter;
      }

      states.pop_back();
    }

    pg_map.get_filtered_pg_stats(state, pool, osd, primary, pgs);

    if (f && !pgs.empty()) {
      pg_map.dump_filtered_pg_stats(f, pgs);
      f->flush(*odata);
    } else if (!pgs.empty()) {
      pg_map.dump_filtered_pg_stats(ds, pgs);
      odata->append(ds);
      odata->append(omap_stats_note);
    }
    return 0;
  }

  if (prefix == "pg dump_stuck") {
    vector<string> stuckop_vec;
    cmd_getval(cmdmap, "stuckops", stuckop_vec);
    if (stuckop_vec.empty())
      stuckop_vec.push_back("unclean");
    const int64_t threshold = cmd_getval_or<int64_t>(
      cmdmap, "threshold",
      g_conf().get_val<int64_t>("mon_pg_stuck_threshold"));

    if (pg_map.dump_stuck_pg_stats(ds, f, (int)threshold, stuckop_vec) < 0) {
      *ss << "failed";
    } else {
      *ss << "ok";
    }
    odata->append(ds);
    return 0;
  }

  if (prefix == "pg debug") {
    const string debugop = cmd_getval_or<string>(
      cmdmap, "debugop",
      "unfound_objects_exist");
    if (debugop == "unfound_objects_exist") {
      bool unfound_objects_exist = false;
      for (const auto& p : pg_map.pg_stat) {
	if (p.second.stats.sum.num_objects_unfound > 0) {
	  unfound_objects_exist = true;
	  break;
	}
      }
      if (unfound_objects_exist)
	ds << "TRUE";
      else
	ds << "FALSE";
      odata->append(ds);
      return 0;
    }
    if (debugop == "degraded_pgs_exist") {
      bool degraded_pgs_exist = false;
      for (const auto& p : pg_map.pg_stat) {
	if (p.second.stats.sum.num_objects_degraded > 0) {
	  degraded_pgs_exist = true;
	  break;
	}
      }
      if (degraded_pgs_exist)
	ds << "TRUE";
      else
	ds << "FALSE";
      odata->append(ds);
      return 0;
    }
  }

  if (prefix == "osd perf") {
    if (f) {
      f->open_object_section("osdstats");
      pg_map.dump_osd_perf_stats(f);
      f->close_section();
      f->flush(ds);
    } else {
      pg_map.print_osd_perf_stats(&ds);
    }
    odata->append(ds);
    return 0;
  }

  if (prefix == "osd blocked-by") {
    if (f) {
      f->open_object_section("osd_blocked_by");
      pg_map.dump_osd_blocked_by_stats(f);
      f->close_section();
      f->flush(ds);
    } else {
      pg_map.print_osd_blocked_by_stats(&ds);
    }
    odata->append(ds);
    return 0;
  }

  return -EOPNOTSUPP;
}

// mgr 收到 OSDMap 后先校正待应用增量，保留已应用明细供后续撤销统计。
void PGMapUpdater::check_osd_map(
  CephContext *cct,
  const OSDMap& osdmap,
  const PGMap& pgmap,
  PGMap::Incremental *pending_inc)
{
  // 逐个检查已有统计的设备，删除、退出分配和暂时离线采用不同处理。
  for (auto& p : pgmap.osd_stat) {
    // 映射已没有该编号时撤销待更新项，并安排移除设备和逐池空间。
    if (!osdmap.exists(p.first)) {
      // remove osd_stat
      pending_inc->rm_stat(p.first);
    } else if (osdmap.is_out(p.first)) {
      // 设备仍存在但已 out 时保留记录，优先于后面的 down 判断。
      // zero osd_stat
      // 仅在旧报告仍有容量时安排空统计替换。
      if (p.second.statfs.total != 0) {
	pending_inc->stat_osd_out(p.first);
      }
    } else if (!osdmap.is_up(p.first)) {
      // 仍参与分配但已离线的设备保留容量，只清失效的排队时长分布。
      // zero the op_queue_age_hist
      // 旧直方图非空时优先修改本批报告，避免抹掉其他新统计。
      if (!p.second.op_queue_age_hist.empty()) {
	pending_inc->stat_osd_down_up(p.first, pgmap);
      }
    }
  }

  // deleted pgs (pools)?
  // 以旧池汇总为起点，找出从当前映射消失的池。
  for (auto& p : pgmap.pg_pool_sum) {
    if (!osdmap.have_pg_pool(p.first)) {
      ldout(cct, 10) << __func__ << " pool " << p.first << " gone, removing pgs"
		     << dendl;
      // 逐条登记该池已应用的 PG，稍后统一撤销各自贡献。
      for (auto& q : pgmap.pg_stat) {
	if (q.first.pool() == p.first) {
	  pending_inc->pg_remove.insert(q.first);
	}
      }
      // 还要清除同池尚未应用的报告，避免已删池因新报告重新出现。
      auto q = pending_inc->pg_stat_updates.begin();
      while (q != pending_inc->pg_stat_updates.end()) {
	if (q->first.pool() == p.first) {
	  // 擦除返回后继迭代器，下一轮继续检查相邻报告。
	  q = pending_inc->pg_stat_updates.erase(q);
	} else {
	  ++q;
	}
      }
    }
  }

  // new (split or new pool) or merged pgs?
  // 记录每个现存池的有效编号上界，末尾还要检查整批待更新项。
  map<int64_t,unsigned> new_pg_num;
  // 以新映射的池集合为准，逐池比较已记账数量和当前配置。
  for (auto& p : osdmap.get_pools()) {
    int64_t poolid = p.first;
    const pg_pool_t& pi = p.second;
    // 首次见到的池从零开始补齐，已有池沿用已应用的 PG 数。
    auto q = pgmap.num_pg_by_pool.find(poolid);
    unsigned my_pg_num = 0;
    if (q != pgmap.num_pg_by_pool.end())
      my_pg_num = q->second;
    // 对齐当前生效的 pg_num，不能提前按最终目标创建或删除统计。
    unsigned pg_num = pi.get_pg_num();
    new_pg_num[poolid] = pg_num;
    // 新池或分裂增加了 PG，需要为尚无报告的编号占位。
    if (my_pg_num < pg_num) {
      ldout(cct,10) << __func__ << " pool " << poolid << " pg_num " << pg_num
		    << " > my pg_num " << my_pg_num << dendl;
      // 按连续编号从原数量补到新上界之前。
      for (unsigned ps = my_pg_num; ps < pg_num; ++ps) {
	pg_t pgid(ps, poolid);
	// 已有待应用报告时保留真实状态，不用默认记录覆盖。
	if (pending_inc->pg_stat_updates.count(pgid) == 0) {
	  ldout(cct,20) << __func__ << " adding " << pgid << dendl;
	  // 默认状态为未知，收到有效报告后再由增量替换。
	  pg_stat_t &stats = pending_inc->pg_stat_updates[pgid];
	  // 用映射修改时刻初始化各状态计时基准，避免新 PG 立即因零时间超时。
	  stats.last_fresh = osdmap.get_modified();
	  stats.last_active = osdmap.get_modified();
	  stats.last_change = osdmap.get_modified();
	  stats.last_peered = osdmap.get_modified();
	  stats.last_clean = osdmap.get_modified();
	  stats.last_unstale = osdmap.get_modified();
	  stats.last_undegraded = osdmap.get_modified();
	  stats.last_fullsized = osdmap.get_modified();
	  // 校验时间也从同一基准起算，这些初值不代表已经执行过校验。
	  stats.last_scrub_stamp = osdmap.get_modified();
	  stats.last_deep_scrub_stamp = osdmap.get_modified();
	  stats.last_clean_scrub_stamp = osdmap.get_modified();
	}
      }
    } else if (my_pg_num > pg_num) {
      // 合并后高编号 PG 已失效，需要同时清理明细和本轮待更新项。
      ldout(cct,10) << __func__ << " pool " << poolid << " pg_num " << pg_num
		    << " < my pg_num " << my_pg_num << dendl;
      // 新数量本身就是第一个越界编号，依次处理到原范围末尾。
      for (unsigned i = pg_num; i < my_pg_num; ++i) {
	pg_t pgid(i, poolid);
	ldout(cct,20) << __func__ << " removing merged " << pgid << dendl;
	// 只为确实存在的旧明细登记删除。
	if (pgmap.pg_stat.count(pgid)) {
	  pending_inc->pg_remove.insert(pgid);
	}
	// 即使没有旧明细也要丢弃该编号迟到的报告。
	pending_inc->pg_stat_updates.erase(pgid);
      }
    }
  }
  // 复核全部暂存报告，覆盖只在本批出现、旧表中没有的池和 PG。
  auto i = pending_inc->pg_stat_updates.begin();
  while (i != pending_inc->pg_stat_updates.end()) {
    auto j = new_pg_num.find(i->first.pool());
    // 池已不存在或编号超出当前范围时都不能并入新版本。
    if (j == new_pg_num.end() ||
	i->first.ps() >= j->second) {
      ldout(cct,20) << __func__ << " removing pending update to old "
		    << i->first << dendl;
      // 删除后直接沿返回的迭代器继续，合法项才手动前进。
      i = pending_inc->pg_stat_updates.erase(i);
    } else {
      ++i;
    }
  }
}

// 从已应用状态发现失联候选，再用待应用报告复核实际主设备。
static void _try_mark_pg_stale(
  const OSDMap& osdmap,
  pg_t pgid,
  const pg_stat_t& cur,
  PGMap::Incremental *pending_inc)
{
  // 已标失联、没有实际主设备或主设备仍在线时均不改动。
  if ((cur.state & PG_STATE_STALE) == 0 &&
      cur.acting_primary != -1 &&
      osdmap.is_down(cur.acting_primary)) {
    pg_stat_t *newstat;
    // 先找本批更近的报告，避免旧主设备离线覆盖已经发生的切主。
    auto q = pending_inc->pg_stat_updates.find(pgid);
    if (q != pending_inc->pg_stat_updates.end()) {
      // 主设备未变时，即使待应用报告已标失联也刷新计时，换主后则要求新主离线且报告未标失联。
      if ((q->second.acting_primary == cur.acting_primary) ||
	  ((q->second.state & PG_STATE_STALE) == 0 &&
	   q->second.acting_primary != -1 &&
	   osdmap.is_down(q->second.acting_primary))) {
	// 就地修改本批报告，保留其中比已应用版本更新的统计。
	newstat = &q->second;
      } else {
	// 若新主可用、未指定或换主后已标失联，就保留待应用状态。
	// pending update is no longer down or already stale
	return;
      }
    } else {
      // 没有新报告时复制旧明细，不能提前改动撤销汇总所需的旧状态。
      newstat = &pending_inc->pg_stat_updates[pgid];
      *newstat = cur;
    }
    dout(10) << __func__ << " marking pg " << pgid
	     << " stale (acting_primary " << newstat->acting_primary
	     << ")" << dendl;
    // 仅追加失联位，原有的活跃等状态位仍然保留。
    newstat->state |= PG_STATE_STALE;
    // 记录本次判断的时间，后续持续失联检查以此计算等待期。
    newstat->last_unstale = ceph_clock_now();
  }

}

// 选择全量扫描或按设备反查候选，只向本批增量写入失联标记。
void PGMapUpdater::check_down_pgs(
    const OSDMap &osdmap,
    const PGMap &pg_map,
    bool check_all,
    const set<int>& need_check_down_pg_osds,
    PGMap::Incremental *pending_inc)
{
  // if a large number of osds changed state, just iterate over the whole
  // pg map.
  // 变动设备数严格超过配置比例时强制全扫，不会取消调用方已要求的全扫。
  if (need_check_down_pg_osds.size() > (unsigned)osdmap.get_num_osds() *
      g_conf().get_val<double>("mon_pg_check_down_all_threshold")) {
    check_all = true;
  }

  // ClusterState 通知映射变化时显式传真，逐个复核已有 PG。
  if (check_all) {
    for (const auto& p : pg_map.pg_stat) {
      _try_mark_pg_stale(osdmap, p.first, p.second, pending_inc);
    }
  } else {
    // 局部路径只访问候选中当前仍然离线的设备。
    for (auto osd : need_check_down_pg_osds) {
      if (osdmap.is_down(osd)) {
	auto p = pg_map.pg_by_osd.find(osd);
	// 设备没有关联 PG 时无需继续查找。
	if (p == pg_map.pg_by_osd.end()) {
	  continue;
	}
	// 从反向索引取出标识后回查对应的已应用明细。
	for (auto pgid : p->second) {
	  const pg_stat_t &stat = pg_map.pg_stat.at(pgid);
	  // 此路径断言候选设备是实际主设备，而反向索引本身还包含其他成员。
	  ceph_assert(stat.acting_primary == osd);
	  // 即使通过局部筛选也要核对同批报告是否已切换主设备。
	  _try_mark_pg_stale(osdmap, pgid, stat, pending_inc);
	}
      }
    }
  }
}

// 计算候选权重并在映射副本上估算迁移影响，实际提交由 DaemonServer 决定。
int reweight::by_utilization(
    const OSDMap &osdmap,
    const PGMap &pgm,
    int oload,
    double max_changef,
    int max_osds,
    bool by_pg, const set<int64_t> *pools,
    bool no_increasing,
    mempool::osdmap::map<int32_t, uint32_t>* new_weights,
    std::stringstream *ss,
    std::string *out_str,
    ceph::Formatter *f)
{
  // 过载阈值按平均值的百分数传入，必须大于百分之一百才接受。
  if (oload <= 100) {
    *ss << "You must give a percentage higher than 100. "
      "The reweighting threshold will be calculated as <average-utilization> "
      "times <input-percentage>. For example, an argument of 200 would "
      "reweight OSDs which are twice as utilized as the average OSD.\n";
    return -EINVAL;
  }

  // 按设备编号预留副本计数槽，供按 PG 调权时复用。
  vector<int> pgs_by_osd(osdmap.get_max_osd());

  // Avoid putting a small number (or 0) in the denominator when calculating
  // average_util
  double average_util;
  // 按 PG 模式比较每单位 CRUSH 权重承载的实际副本数。
  if (by_pg) {
    // by pg mapping
    double weight_sum = 0.0;      // sum up the crush weights
    unsigned num_pg_copies = 0;
    int num_osds = 0;
    // 遍历 PG 明细，可选池集合只限制此处统计的副本范围。
    for (const auto& pg : pgm.pg_stat) {
      // 空指针表示不筛选，传入空集合则没有任何池入选。
      if (pools && pools->count(pg.first.pool()) == 0)
	continue;
      // 一个 PG 按实际服务成员逐份计数，尚未进入 acting 的目标不算。
      for (const auto acting : pg.second.acting) {
        // 映射已移除的成员不能参与当前权重计算。
        if (!osdmap.exists(acting)) {
          continue;
        }
	// 后续直接以设备号为下标，正常路径依赖有效编号小于映射给出的上界。
	if (acting >= (int)pgs_by_osd.size())
	  pgs_by_osd.resize(acting);
	// 每台设备首次遇到有效副本时才把其权重加入分母。
	if (pgs_by_osd[acting] == 0) {
          // 无法取得正权重的设备既不计入设备数，也不累计副本。
          if (osdmap.crush->get_item_weightf(acting) <= 0) {
            //skip if we currently can not identify item
            continue;
          }
	  weight_sum += osdmap.crush->get_item_weightf(acting);
	  ++num_osds;
	}
	// 分别累计单设备和所有入选设备的副本数。
	++pgs_by_osd[acting];
	++num_pg_copies;
      }
    }

    // 没有有效设备或每台平均副本数过少时返回域错误，避免小样本调权。
    if (!num_osds || (num_pg_copies / num_osds < g_conf()->mon_reweight_min_pgs_per_osd)) {
      *ss << "Refusing to reweight: we only have " << num_pg_copies
	  << " PGs across " << num_osds << " osds!\n";
      return -EDOM;
    }

    // 用总副本数除以参与设备的权重之和，得到比较基准。
    average_util = (double)num_pg_copies / weight_sum;
  } else {
    // by osd utilization
    // 容量模式按设备记录数检查样本下限，空表时将除数保底为一。
    int num_osd = std::max<size_t>(1, pgm.osd_stat.size());
    // 平均总容量达不到配置的字节下限时拒绝计算。
    if ((uint64_t)pgm.osd_sum.statfs.total / num_osd
	< g_conf()->mon_reweight_min_bytes_per_osd) {
      *ss << "Refusing to reweight: we only have " << pgm.osd_sum.statfs.kb()
	  << " kb across all osds!\n";
      return -EDOM;
    }
    // 即使总容量足够，平均原始已用字节太少也返回域错误。
    if ((uint64_t)pgm.osd_sum.statfs.get_used_raw() / num_osd
	< g_conf()->mon_reweight_min_bytes_per_osd) {
      *ss << "Refusing to reweight: we only have "
	  << pgm.osd_sum.statfs.kb_used_raw()
	  << " kb used across all osds!\n";
      return -EDOM;
    }

    // 以全局已用原始字节除以总容量，容量较大的设备占比更高。
    average_util = (double)pgm.osd_sum.statfs.get_used_raw() /
      (double)pgm.osd_sum.statfs.total;
  }

  // adjust down only if we are above the threshold
  // 降权要求达到平均负载乘指定百分比后的阈值。
  const double overload_util = average_util * (double)oload / 100.0;

  // but aggressively adjust weights up whenever possible.
  // 升权以平均值为界，两条界线之间的设备保持原权重。
  const double underload_util = average_util;

  // 将单次调整幅度从浮点比例换算为 OSDMap 的定点权重单位。
  const unsigned max_change = (unsigned)(max_changef * (double)CEPH_OSD_IN);

  ostringstream oss;
  if (f) {
    f->open_object_section("reweight_by_utilization");
    f->dump_int("overload_min", oload);
    f->dump_float("max_change", max_changef);
    f->dump_int("max_change_osds", max_osds);
    f->dump_float("average_utilization", average_util);
    f->dump_float("overload_utilization", overload_util);
  } else {
    oss << "oload " << oload << "\n";
    oss << "max_change " << max_changef << "\n";
    oss << "max_change_osds " << max_osds << "\n";
    oss.precision(4);
    oss << "average_utilization " << std::fixed << average_util << "\n";
    oss << "overload_utilization " << overload_util << "\n";
  }
  int num_changed = 0;

  // precompute util for each OSD
  std::vector<std::pair<int, float> > util_by_osd;
  // 只对有设备明细的 OSD 计算负载，后续按偏离程度统一排序。
  for (const auto& p : pgm.osd_stat) {
    std::pair<int, float> osd_util;
    osd_util.first = p.first;
    if (by_pg) {
      // 设备未落入计数范围或没有选中池的副本时不参与按 PG 调权。
      if (p.first >= (int)pgs_by_osd.size() ||
        pgs_by_osd[p.first] == 0) {
        // skip if this OSD does not contain any pg
        // belonging to the specified pool(s).
        continue;
      }

      // 计算密度前再次确认当前 CRUSH 权重可作分母。
      if (osdmap.crush->get_item_weightf(p.first) <= 0) {
        // skip if we are unable to locate item.
        continue;
      }

      // 用该设备的实际副本数除以 CRUSH 权重，与全局密度同量纲。
      osd_util.second =
	pgs_by_osd[p.first] / osdmap.crush->get_item_weightf(p.first);
    } else {
      // 容量模式直接使用本设备原始已用比例，此处未单独过滤零容量。
      osd_util.second =
	(double)p.second.statfs.get_used_raw() / (double)p.second.statfs.total;
    }
    util_by_osd.push_back(osd_util);
  }

  // sort by absolute deviation from the mean utilization,
  // in descending order.
  // 优先处理离平均值最远的设备，让升权和降权共用本轮调整名额。
  std::sort(util_by_osd.begin(), util_by_osd.end(),
    [average_util](std::pair<int, float> l, std::pair<int, float> r) {
      return abs(l.second - average_util) > abs(r.second - average_util);
    }
  );

  if (f)
    f->open_array_section("reweights");

  // 按偏差顺序取当前 OSDMap 权重，它与计算副本密度的 CRUSH 权重不同。
  for (const auto& p : util_by_osd) {
    unsigned weight = osdmap.get_weight(p.first);
    // 零权重表示已退出分配，不通过自动调权将其重新加入。
    if (weight == 0) {
      // skip if OSD is currently out
      continue;
    }
    float util = p.second;

    // 达到过载线时按平均负载与当前负载之比缩小原权重。
    if (util >= overload_util) {
      // Assign a lower weight to overloaded OSDs. The current weight
      // is a factor to take into account the original weights,
      // to represent e.g. differing storage capacities
      unsigned new_weight = (unsigned)((average_util / util) * (float)weight);
      // 仅当无符号减法不会下溢时才设置单次降权的下界。
      if (weight > max_change)
	new_weight = std::max(new_weight, weight - max_change);
      // 建议写入调用方的结果表，原始 OSDMap 此时仍未改变。
      new_weights->insert({p.first, new_weight});
      if (f) {
	f->open_object_section("osd");
	f->dump_int("osd", p.first);
	f->dump_float("weight", (float)weight / (float)CEPH_OSD_IN);
	f->dump_float("new_weight", (float)new_weight / (float)CEPH_OSD_IN);
	f->close_section();
      } else {
        oss << "osd." << p.first << " weight "
            << (float)weight / (float)CEPH_OSD_IN << " -> "
            << (float)new_weight / (float)CEPH_OSD_IN << "\n";
      }
      // 每条降权建议占用一个名额，达到上限立即停止选择。
      if (++num_changed >= max_osds)
	break;
    }
    // 允许升权且负载不高于均值时才尝试提高权重。
    if (!no_increasing && util <= underload_util) {
      // assign a higher weight.. if we can.
      unsigned new_weight = (unsigned)((average_util / util) * (float)weight);
      // 先限制单次增幅，再限制到完全参与分配的权重上限。
      new_weight = std::min(new_weight, weight + max_change);
      if (new_weight > CEPH_OSD_IN)
	new_weight = CEPH_OSD_IN;
      // 舍入或封顶后没有实际增加时不写建议，也不占用名额。
      if (new_weight > weight) {
	new_weights->insert({p.first, new_weight});
        oss << "osd." << p.first << " weight "
            << (float)weight / (float)CEPH_OSD_IN << " -> "
            << (float)new_weight / (float)CEPH_OSD_IN << "\n";
	// 升权与降权合计达到设备数上限时终止遍历。
	if (++num_changed >= max_osds)
	  break;
      }
    }
  }
  if (f) {
    f->close_section();
  }

  // 构造临时映射预演变更，不在此函数内提交监视器事务。
  OSDMap newmap;
  newmap.deepish_copy_from(osdmap);
  OSDMap::Incremental newinc;
  // 预演增量必须属于同一集群且紧接当前映射版本。
  newinc.fsid = newmap.get_fsid();
  newinc.epoch = newmap.get_epoch() + 1;
  // 将整批建议一次应用到副本上，比较组合后的放置效果。
  newinc.new_weight = *new_weights;
  newmap.apply_incremental(newinc);

  // 对照原映射和预演结果估算映射变化，可按指定池限定比较范围。
  osdmap.summarize_mapping_stats(&newmap, pools, out_str, f);

  if (f) {
    f->close_section();
  } else {
    *out_str += "\n";
    *out_str += oss.str();
  }
  // 有建议且非试算时，DaemonServer 才发送 osd reweightn，由 ReplyOnFinish 持有请求并回传命令结果。
  return num_changed;
}
