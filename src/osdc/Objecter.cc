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

#include "Objecter.h"
#include "Striper.h"

#include <algorithm>
#include <sstream>
#include <tuple>

#include "osd/OSDMap.h"
#include "osd/error_code.h"
#include "osd/osd_types_fmt.h"
#include "Filer.h"

#include "mon/MonClient.h"
#include "mon/error_code.h"

#include "msg/Messenger.h"
#include "msg/Message.h"

#include "messages/MPing.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDMap.h"

#include "messages/MPoolOp.h"
#include "messages/MPoolOpReply.h"

#include "messages/MGetPoolStats.h"
#include "messages/MGetPoolStatsReply.h"
#include "messages/MStatfs.h"
#include "messages/MStatfsReply.h"

#include "messages/MMonCommand.h"

#include "messages/MCommand.h"
#include "messages/MCommandReply.h"

#include "messages/MWatchNotify.h"


#include "common/Cond.h"
#include "common/config.h"
#include "common/perf_counters.h"
#include "common/scrub_types.h"
#include "include/str_list.h"
#include "common/errno.h"
#include "common/EventTrace.h"
#include "common/async/waiter.h"
#include "error_code.h"

#include "neorados/RADOSImpl.h"

#include "osdc/SplitOp.h"

using std::list;
using std::make_pair;
using std::map;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::vector;

using ceph::decode;
using ceph::encode;
using ceph::Formatter;

using std::defer_lock;
using std::scoped_lock;
using std::shared_lock;
using std::unique_lock;

using ceph::real_time;
using ceph::real_clock;

using ceph::mono_clock;
using ceph::mono_time;

using ceph::timespan;

using ceph::shunique_lock;
using ceph::acquire_shared;
using ceph::acquire_unique;
using namespace std::literals;

namespace bc = boost::container;
namespace bs = boost::system;
namespace ca = ceph::async;
namespace cb = ceph::buffer;
namespace asio = boost::asio;

#define dout_subsys ceph_subsys_objecter
#undef dout_prefix
#define dout_prefix *_dout << messenger->get_myname() << ".objecter "


enum {
  l_osdc_first = 123200,
  l_osdc_op_active,
  l_osdc_op_laggy,
  l_osdc_op_send,
  l_osdc_op_send_bytes,
  l_osdc_op_resend,
  l_osdc_op_reply,
  l_osdc_op_latency,
  l_osdc_op_inflight,
  l_osdc_oplen_avg,

  l_osdc_op,
  l_osdc_op_r,
  l_osdc_op_w,
  l_osdc_op_rmw,
  l_osdc_op_pg,

  l_osdc_osdop_stat,
  l_osdc_osdop_create,
  l_osdc_osdop_read,
  l_osdc_osdop_write,
  l_osdc_osdop_writefull,
  l_osdc_osdop_writesame,
  l_osdc_osdop_append,
  l_osdc_osdop_zero,
  l_osdc_osdop_truncate,
  l_osdc_osdop_delete,
  l_osdc_osdop_mapext,
  l_osdc_osdop_sparse_read,
  l_osdc_osdop_clonerange,
  l_osdc_osdop_getxattr,
  l_osdc_osdop_setxattr,
  l_osdc_osdop_cmpxattr,
  l_osdc_osdop_rmxattr,
  l_osdc_osdop_resetxattrs,
  l_osdc_osdop_call,
  l_osdc_osdop_watch,
  l_osdc_osdop_notify,
  l_osdc_osdop_src_cmpxattr,
  l_osdc_osdop_pgls,
  l_osdc_osdop_pgls_filter,
  l_osdc_osdop_other,

  l_osdc_linger_active,
  l_osdc_linger_send,
  l_osdc_linger_resend,
  l_osdc_linger_ping,

  l_osdc_poolop_active,
  l_osdc_poolop_send,
  l_osdc_poolop_resend,

  l_osdc_poolstat_active,
  l_osdc_poolstat_send,
  l_osdc_poolstat_resend,

  l_osdc_statfs_active,
  l_osdc_statfs_send,
  l_osdc_statfs_resend,

  l_osdc_command_active,
  l_osdc_command_send,
  l_osdc_command_resend,

  l_osdc_map_epoch,
  l_osdc_map_full,
  l_osdc_map_inc,

  l_osdc_osd_sessions,
  l_osdc_osd_session_open,
  l_osdc_osd_session_close,
  l_osdc_osd_laggy,

  l_osdc_osdop_omap_wr,
  l_osdc_osdop_omap_rd,
  l_osdc_osdop_omap_del,

  l_osdc_replica_read_sent,
  l_osdc_replica_read_bounced,
  l_osdc_replica_read_completed,

  l_osdc_split_op_reads,

  l_osdc_op_send_core,
  l_osdc_core_hint_change,
  l_osdc_core_route_switch,
  l_osdc_core_cons,
  l_osdc_core_con_open,
  l_osdc_core_con_reset,
  l_osdc_op_send_switch_pending,
  l_osdc_core_switch_hold,
  l_osdc_core_switch_hold_expired,
  l_osdc_op_switch_held,
  l_osdc_core_switch_hold_time,
  l_osdc_op_unanswered,
  l_osdc_op_unanswered_answered,
  l_osdc_op_unanswered_reset,
  l_osdc_op_unanswered_forgotten,
  l_osdc_op_send_switch_unanswered,
  l_osdc_core_switch_delayed_unanswered,
  l_osdc_core_switch_hold_expired_unanswered,
  l_osdc_core_switch_delay,
  l_osdc_core_switch_delay_histogram,
  l_osdc_core_pgs_switch_pending,
  l_osdc_core_pgs_holding,
  l_osdc_core_con_timeout,
  l_osdc_core_hint_blocked,
  l_osdc_core_con_dead,
  l_osdc_core_main_keepalive,
  l_osdc_core_con_close,
  l_osdc_core_linger_resend,
  l_osdc_core_hint_over_limit,

  l_osdc_last,
};

namespace {
// 把负返回值转换为存储节点错误，非负结果统一表示没有错误。
inline bs::error_code osdcode(int r) {
  return (r < 0) ? bs::error_code(-r, osd_category()) : bs::error_code();
}
}

// config obs ----------------------------

class Objecter::RequestStateHook : public AdminSocketHook {
  Objecter *m_objecter;
public:
  explicit RequestStateHook(Objecter *objecter);
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& ss,
	   cb::list& out) override;
};

// 同一会话按基础对象名选择完成锁，返回时尚未加锁。
std::unique_lock<std::mutex> Objecter::OSDSession::get_lock(object_t& oid)
{
  // 没有对象名的分组操作跳过按名串行化。
  if (oid.name.empty())
    return {};

  static constexpr uint32_t HASH_PRIME = 1021;
  // 先对名字节做哈希再折入有限锁槽，不同名称也可能共用一把锁。
  uint32_t h = ceph_str_hash_linux(oid.name.c_str(), oid.name.size())
    % HASH_PRIME;

  return {completion_locks[h % num_locks], std::defer_lock};
}

// 列出影响寻址、超时和连接维护的配置，供观察者订阅。
std::vector<std::string> Objecter::get_tracked_keys() const noexcept
{
  return {
    "crush_location"s,
    "rados_mon_op_timeout"s,
    "rados_osd_op_timeout"s,
    "osd_min_split_replica_read_size"s,
    "rados_replica_read_policy"s,
    "objecter_use_osd_core_hints"s,
    "objecter_osd_core_switch_grace"s,
    "objecter_osd_core_switch_max_hold"s,
    "objecter_timeout"s,
    "ms_connection_ready_timeout"s,
    "objecter_osd_core_max_connections"s,
    "ms_connection_idle_timeout"s,
  };
}

// 把核路由开关、等待时长和连接上限读成一份配置快照。
osdc::core_route::config_t Objecter::read_core_cfg(const ConfigProxy& conf)
{
  return osdc::core_route::config_t{
    .enabled = conf.get_val<bool>("objecter_use_osd_core_hints"),
    // 切换宽限期与实际暂停发送的最长时间分别按秒换算。
    .grace = ceph::make_timespan(
      conf.get_val<double>("objecter_osd_core_switch_grace")),
    .max_hold = ceph::make_timespan(
      conf.get_val<double>("objecter_osd_core_switch_max_hold")),
    // 建连等待和存活探测使用各自的期限。
    .connect_deadline = std::chrono::seconds(
      conf.get_val<uint64_t>("ms_connection_ready_timeout")),
    .probe_deadline = ceph::make_timespan(
      conf.get_val<double>("objecter_timeout")),
    // (bounded by the option's 'max')
    .max_core_cons = static_cast<uint16_t>(
      conf.get_val<uint64_t>("objecter_osd_core_max_connections")),
  };
}

// 根据连接空闲时限推算保活间隔，最长六十秒。
ceph::timespan Objecter::read_main_keepalive_interval(const ConfigProxy& conf)
{
  // a quarter of the idle timeout, and at most a minute
  // 先换算为毫秒再取四分之一，避免短间隔被截成整秒。
  const auto idle = std::chrono::milliseconds(
    conf.get_val<uint64_t>("ms_connection_idle_timeout") * 1000);
  return std::min<ceph::timespan>(idle / 4, std::chrono::seconds(60));
}

// 按发生变化的配置项更新后续请求使用的策略。
void Objecter::handle_conf_change(const ConfigProxy& conf,
				  const std::set <std::string> &changed)
{
  // 客户端位置变化会影响就近读取的距离比较。
  if (changed.count("crush_location")) {
    update_crush_location();
  }
  // 监视器事务和对象请求分别使用各自的秒级时限。
  if (changed.count("rados_mon_op_timeout")) {
    mon_timeout = conf.get_val<std::chrono::seconds>("rados_mon_op_timeout");
  }
  if (changed.count("rados_osd_op_timeout")) {
    osd_timeout = conf.get_val<std::chrono::seconds>("rados_osd_op_timeout");
  }
  // 任一核路由参数变化都重新读取整组配置。
  if (changed.count("objecter_use_osd_core_hints") ||
      changed.count("objecter_osd_core_switch_grace") ||
      changed.count("objecter_osd_core_switch_max_hold") ||
      changed.count("objecter_timeout") ||
      changed.count("ms_connection_ready_timeout") ||
      changed.count("objecter_osd_core_max_connections")) {
    // read by the routing events, with rwlock locked. Turned off: each PG
    // returns to its main connection once its ops drain, and tick() closes
    // the core connections no longer used
    auto cfg = read_core_cfg(conf);
    // 独占替换路由配置，避免发送和巡检读到混合版本。
    unique_lock wl(rwlock);
    core_cfg = cfg;
    // 一旦用过提示就保留此标记，停用后仍可能有旧路由待清理。
    if (cfg.enabled) {
      core_hints_used = true;
    }
  }
  // 空闲时限变化后同步更新巡检使用的主连接保活间隔。
  if (changed.count("ms_connection_idle_timeout")) {
    auto interval = read_main_keepalive_interval(conf);
    unique_lock wl(rwlock);
    main_keepalive_interval = interval;
  }
  if (changed.count("osd_min_split_replica_read_size")) {
    min_split_replica_read_size
      = conf.get_val<uint64_t>("osd_min_split_replica_read_size");
    // 拆分读门槛允许零值，非零字节数必须达到实现下限。
    ceph_assert(min_split_replica_read_size >= SplitOp::REPLICA_MIN_SPLIT_SIZE ||
                min_split_replica_read_size == 0);
  }
  // 将策略名转换为请求标志，其他取值清除附加的副本选择。
  if (changed.count("rados_replica_read_policy")) {
    auto read_policy = conf.get_val<std::string>("rados_replica_read_policy");
    if (read_policy == "localize") {
      extra_read_flags = CEPH_OSD_FLAG_LOCALIZE_READS;
    } else if (read_policy == "balance") {
      extra_read_flags = CEPH_OSD_FLAG_BALANCE_READS;
    } else {
      extra_read_flags = 0;
    }
  }
}

// 独占更新客户端位置，避免就近选副本时读到半份层次信息。
void Objecter::update_crush_location()
{
  unique_lock wl(rwlock);
  crush_location = cct->crush_location.get_location();
}

// messages ------------------------------

/*
 * initialize only internal data structures, don't initiate cluster interaction
 */
class Objecter::SessionStrandHook : public AdminSocketHook {
  Objecter *m_objecter;
public:
  explicit SessionStrandHook(Objecter *objecter) : m_objecter(objecter) {}
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&, Formatter *f,
	   std::ostream& ss, cb::list& out) override {
    m_objecter->dump_session_strands(f);
    return 0;
  }
};

// 建立本地运行状态，集群交互由后续启动阶段发起。
void Objecter::init()
{
  ceph_assert(!initialized);

  if (!logger) {
    PerfCountersBuilder pcb(cct, "objecter", l_osdc_first, l_osdc_last);

    pcb.add_u64(l_osdc_op_active, "op_active", "Operations active", "actv",
		PerfCountersBuilder::PRIO_CRITICAL);
    pcb.add_u64(l_osdc_op_laggy, "op_laggy", "Laggy operations");
    pcb.add_u64_counter(l_osdc_op_send, "op_send", "Sent operations");
    pcb.add_u64_counter(l_osdc_op_send_bytes, "op_send_bytes", "Sent data", NULL, 0, unit_t(UNIT_BYTES));
    pcb.add_u64_counter(l_osdc_op_resend, "op_resend", "Resent operations");
    pcb.add_u64_counter(l_osdc_op_reply, "op_reply", "Operation reply");
    pcb.add_time_avg(l_osdc_op_latency, "op_latency", "Operation latency");
    pcb.add_u64(l_osdc_op_inflight, "op_inflight", "Operations in flight");
    pcb.add_u64_avg(l_osdc_oplen_avg, "oplen_avg", "Average length of operation vector");

    pcb.add_u64_counter(l_osdc_op, "op", "Operations");
    pcb.add_u64_counter(l_osdc_op_r, "op_r", "Read operations", "rd",
			PerfCountersBuilder::PRIO_CRITICAL);
    pcb.add_u64_counter(l_osdc_op_w, "op_w", "Write operations", "wr",
			PerfCountersBuilder::PRIO_CRITICAL);
    pcb.add_u64_counter(l_osdc_op_rmw, "op_rmw", "Read-modify-write operations",
			"rdwr", PerfCountersBuilder::PRIO_INTERESTING);
    pcb.add_u64_counter(l_osdc_op_pg, "op_pg", "PG operation");

    pcb.add_u64_counter(l_osdc_osdop_stat, "osdop_stat", "Stat operations");
    pcb.add_u64_counter(l_osdc_osdop_create, "osdop_create",
			"Create object operations");
    pcb.add_u64_counter(l_osdc_osdop_read, "osdop_read", "Read operations");
    pcb.add_u64_counter(l_osdc_osdop_write, "osdop_write", "Write operations");
    pcb.add_u64_counter(l_osdc_osdop_writefull, "osdop_writefull",
			"Write full object operations");
    pcb.add_u64_counter(l_osdc_osdop_writesame, "osdop_writesame",
                        "Write same operations");
    pcb.add_u64_counter(l_osdc_osdop_append, "osdop_append",
			"Append operation");
    pcb.add_u64_counter(l_osdc_osdop_zero, "osdop_zero",
			"Set object to zero operations");
    pcb.add_u64_counter(l_osdc_osdop_truncate, "osdop_truncate",
			"Truncate object operations");
    pcb.add_u64_counter(l_osdc_osdop_delete, "osdop_delete",
			"Delete object operations");
    pcb.add_u64_counter(l_osdc_osdop_mapext, "osdop_mapext",
			"Map extent operations");
    pcb.add_u64_counter(l_osdc_osdop_sparse_read, "osdop_sparse_read",
			"Sparse read operations");
    pcb.add_u64_counter(l_osdc_osdop_clonerange, "osdop_clonerange",
			"Clone range operations");
    pcb.add_u64_counter(l_osdc_osdop_getxattr, "osdop_getxattr",
			"Get xattr operations");
    pcb.add_u64_counter(l_osdc_osdop_setxattr, "osdop_setxattr",
			"Set xattr operations");
    pcb.add_u64_counter(l_osdc_osdop_cmpxattr, "osdop_cmpxattr",
			"Xattr comparison operations");
    pcb.add_u64_counter(l_osdc_osdop_rmxattr, "osdop_rmxattr",
			"Remove xattr operations");
    pcb.add_u64_counter(l_osdc_osdop_resetxattrs, "osdop_resetxattrs",
			"Reset xattr operations");
    pcb.add_u64_counter(l_osdc_osdop_call, "osdop_call",
			"Call (execute) operations");
    pcb.add_u64_counter(l_osdc_osdop_watch, "osdop_watch",
			"Watch by object operations");
    pcb.add_u64_counter(l_osdc_osdop_notify, "osdop_notify",
			"Notify about object operations");
    pcb.add_u64_counter(l_osdc_osdop_src_cmpxattr, "osdop_src_cmpxattr",
			"Extended attribute comparison in multi operations");
    pcb.add_u64_counter(l_osdc_osdop_pgls, "osdop_pgls");
    pcb.add_u64_counter(l_osdc_osdop_pgls_filter, "osdop_pgls_filter");
    pcb.add_u64_counter(l_osdc_osdop_other, "osdop_other", "Other operations");

    pcb.add_u64(l_osdc_linger_active, "linger_active",
		"Active lingering operations");
    pcb.add_u64_counter(l_osdc_linger_send, "linger_send",
			"Sent lingering operations");
    pcb.add_u64_counter(l_osdc_linger_resend, "linger_resend",
			"Resent lingering operations");
    pcb.add_u64_counter(l_osdc_linger_ping, "linger_ping",
			"Sent pings to lingering operations");

    pcb.add_u64(l_osdc_poolop_active, "poolop_active",
		"Active pool operations");
    pcb.add_u64_counter(l_osdc_poolop_send, "poolop_send",
			"Sent pool operations");
    pcb.add_u64_counter(l_osdc_poolop_resend, "poolop_resend",
			"Resent pool operations");

    pcb.add_u64(l_osdc_poolstat_active, "poolstat_active",
		"Active get pool stat operations");
    pcb.add_u64_counter(l_osdc_poolstat_send, "poolstat_send",
			"Pool stat operations sent");
    pcb.add_u64_counter(l_osdc_poolstat_resend, "poolstat_resend",
			"Resent pool stats");

    pcb.add_u64(l_osdc_statfs_active, "statfs_active", "Statfs operations");
    pcb.add_u64_counter(l_osdc_statfs_send, "statfs_send", "Sent FS stats");
    pcb.add_u64_counter(l_osdc_statfs_resend, "statfs_resend",
			"Resent FS stats");

    pcb.add_u64(l_osdc_command_active, "command_active", "Active commands");
    pcb.add_u64_counter(l_osdc_command_send, "command_send",
			"Sent commands");
    pcb.add_u64_counter(l_osdc_command_resend, "command_resend",
			"Resent commands");

    pcb.add_u64(l_osdc_map_epoch, "map_epoch", "OSD map epoch");
    pcb.add_u64_counter(l_osdc_map_full, "map_full",
			"Full OSD maps received");
    pcb.add_u64_counter(l_osdc_map_inc, "map_inc",
			"Incremental OSD maps received");

    pcb.add_u64(l_osdc_osd_sessions, "osd_sessions",
		"Open sessions");  // open sessions
    pcb.add_u64_counter(l_osdc_osd_session_open, "osd_session_open",
			"Sessions opened");
    pcb.add_u64_counter(l_osdc_osd_session_close, "osd_session_close",
			"Sessions closed");
    pcb.add_u64(l_osdc_osd_laggy, "osd_laggy", "Laggy OSD sessions");

    pcb.add_u64_counter(l_osdc_osdop_omap_wr, "omap_wr",
			"OSD OMAP write operations");
    pcb.add_u64_counter(l_osdc_osdop_omap_rd, "omap_rd",
			"OSD OMAP read operations");
    pcb.add_u64_counter(l_osdc_osdop_omap_del, "omap_del",
			"OSD OMAP delete operations");

    pcb.add_u64_counter(l_osdc_replica_read_sent, "replica_read_sent",
			"Operations sent to replica");
    pcb.add_u64_counter(l_osdc_replica_read_bounced, "replica_read_bounced",
			"Operations bounced by replica to be resent to primary");
    pcb.add_u64_counter(l_osdc_replica_read_completed, "replica_read_completed",
			"Operations completed by replica");
    pcb.add_u64_counter(l_osdc_split_op_reads, "split_op_reads",
                    "Client read ops split by SplitOp");

    // routing ops to the OSD core owning their PG (objecter_use_osd_core_hints)
    pcb.add_u64_counter(l_osdc_op_send_core, "op_send_core",
                        "Operations sent to the OSD core owning their PG");
    pcb.add_u64_counter(l_osdc_core_hint_change, "core_hint_change",
                        "PGs hinted (by OSDs) to a new core");
    pcb.add_u64_counter(l_osdc_core_route_switch, "core_route_switch",
                        "PGs switched to another OSD connection");
    pcb.add_u64(l_osdc_core_cons, "core_cons",
                "Open connections to OSD cores");
    pcb.add_u64_counter(l_osdc_core_con_open, "core_con_open",
                        "Connections to OSD cores opened");
    pcb.add_u64_counter(l_osdc_core_con_reset, "core_con_reset",
                        "Connections to OSD cores reset");
    pcb.add_u64_counter(l_osdc_op_send_switch_pending, "op_send_switch_pending",
                        "Operations sent while their PG was due to switch to "
                        "another OSD connection, but had ops in flight");
    pcb.add_u64_counter(l_osdc_core_switch_hold, "core_switch_hold",
                        "PGs holding their new ops, for their ops in flight "
                        "to drain before switching to another OSD connection");
    pcb.add_u64_counter(l_osdc_core_switch_hold_expired,
                        "core_switch_hold_expired",
                        "PG holds that ended before their ops in flight "
                        "drained (objecter_osd_core_switch_max_hold)");
    pcb.add_u64_counter(l_osdc_op_switch_held, "op_switch_held",
                        "Operations held for their PG to switch to another "
                        "OSD connection");
    pcb.add_time_avg(l_osdc_core_switch_hold_time, "core_switch_hold_time",
                     "Time PGs held their new ops (max_inc: the longest)");
    // ops canceled after being sent, and not answered (yet): they keep
    // their PG from switching to another OSD connection
    pcb.add_u64_counter(l_osdc_op_unanswered, "op_unanswered",
                        "Operations canceled after being sent, their answer "
                        "awaited before their PG switches OSD connections");
    pcb.add_u64_counter(l_osdc_op_unanswered_answered,
                        "op_unanswered_answered",
                        "Canceled operations answered by the OSD");
    pcb.add_u64_counter(l_osdc_op_unanswered_reset, "op_unanswered_reset",
                        "Canceled operations not answered, their connection "
                        "reset");
    pcb.add_u64_counter(l_osdc_op_unanswered_forgotten,
                        "op_unanswered_forgotten",
                        "Canceled operations not answered within "
                        "objecter_osd_core_switch_max_hold, no longer awaited");
    pcb.add_u64_counter(l_osdc_op_send_switch_unanswered,
                        "op_send_switch_unanswered",
                        "Operations sent while their PG was due to switch to "
                        "another OSD connection, kept from it only by canceled "
                        "operations not answered yet");
    pcb.add_u64_counter(l_osdc_core_switch_delayed_unanswered,
                        "core_switch_delayed_unanswered",
                        "PG switches to another OSD connection that were "
                        "delayed only by canceled operations not answered yet");
    pcb.add_u64_counter(l_osdc_core_switch_hold_expired_unanswered,
                        "core_switch_hold_expired_unanswered",
                        "PG holds that expired with no operation in flight, "
                        "but canceled ones not answered yet");
    // how long PGs take to switch to another OSD connection, once due to
    pcb.add_time_avg(l_osdc_core_switch_delay, "core_switch_delay",
                     "Time PGs due to switch to another OSD connection took "
                     "to do so, kept by their ops in flight (max_inc: the "
                     "longest)");
    PerfHistogramCommon::axis_config_d switch_delay_axis{
      "Delay (usec)",
      PerfHistogramCommon::SCALE_LOG2,
      0,          ///< start at 0
      1'000'000,  ///< 1ms quantization (values are in nanoseconds)
      20,         ///< up to ~4 minutes
    };
    PerfHistogramCommon::axis_config_d switch_holds_axis{
      "Holds",
      PerfHistogramCommon::SCALE_LINEAR,
      0,  ///< start at 0
      1,  ///< 1 hold per bucket
      6,  ///< 0..3, and 4 or more (bucket 0 is for values below 0)
    };
    pcb.add_u64_counter_histogram(
      l_osdc_core_switch_delay_histogram, "core_switch_delay_histogram",
      switch_delay_axis, switch_holds_axis,
      "Histogram of the delays of PG switches to another OSD connection, "
      "by the number of holds of their new ops it took");
    pcb.add_u64(l_osdc_core_pgs_switch_pending, "core_pgs_switch_pending",
                "PGs due to switch to another OSD connection, kept by their "
                "ops in flight (updated on tick)");
    pcb.add_u64(l_osdc_core_pgs_holding, "core_pgs_holding",
                "PGs holding their new ops to switch to another OSD "
                "connection (updated on tick)");
    pcb.add_u64_counter(l_osdc_core_con_timeout, "core_con_timeout",
                        "Connections to OSD cores given up on, not connected "
                        "in time (ms_connection_ready_timeout); their hosts "
                        "are then blocked for a while");
    pcb.add_u64_counter(l_osdc_core_hint_blocked, "core_hint_blocked",
                        "Hints not followed, connecting to the OSD's cores "
                        "being blocked (after a connection to them timed out)");
    pcb.add_u64_counter(l_osdc_core_linger_resend, "core_linger_resend",
                        "Watches and notifies registered again, as the OSD core "
                        "connection they were registered on went away or was "
                        "no longer used");
    pcb.add_u64_counter(l_osdc_core_con_close, "core_con_close",
                        "Connections to OSD cores closed, no longer used with "
                        "objecter_use_osd_core_hints turned off");
    pcb.add_u64_counter(l_osdc_core_con_dead, "core_con_dead",
                        "Connections to OSD cores given up on: carrying laggy "
                        "ops, they did not answer a keepalive in time "
                        "(objecter_timeout)");
    pcb.add_u64_counter(l_osdc_core_main_keepalive, "core_main_keepalive",
                        "Keepalives sent on main OSD connections, to keep them "
                        "from timing out while their sessions' PGs use core "
                        "connections");
    pcb.add_u64_counter(l_osdc_core_hint_over_limit, "core_hint_over_limit",
                        "Hints not followed, naming a new core of an OSD with "
                        "objecter_osd_core_max_connections connections to its "
                        "cores already");

    logger = pcb.create_perf_counters();
    cct->get_perfcounters_collection()->add(logger);
  }

  m_request_state_hook = new RequestStateHook(this);
  auto admin_socket = cct->get_admin_socket();

  std::string cmd_name = "objecter_requests";
  if (!m_admin_socket_name.empty()) {
    cmd_name += ".";
    cmd_name += m_admin_socket_name;
  }
  int ret = admin_socket->register_command(
      cmd_name, m_request_state_hook, "show in-progress osd requests");

  if (ret == -EEXIST && m_admin_socket_name.empty()) {
    /* Don't warn on EEXIST for unnamed clients, happens if multiple ceph
     * clients are instantiated from one process.  Only the first
     * registration wins */
    ldout(cct, 1)
        << "admin socket command " << cmd_name
        << " is already registered by another objecter in this process; "
           "requests issued by this objecter will not be shown. Call "
           "set_objecter_admin_socket_name() to register under a distinct name"
        << dendl;
  } else if (ret < 0) {
    lderr(cct) << "error registering admin socket command: "
	       << cpp_strerror(ret) << dendl;
  }

  m_session_strand_hook = new SessionStrandHook(this);
  ret = admin_socket->register_command("objecter_session_strands",
				       m_session_strand_hook,
				       "dump queued messages in per-OSD session strands");

  if (ret < 0 && ret != -EEXIST) {
    lderr(cct) << "error registering admin socket command: "
	       << cpp_strerror(ret) << dendl;
  }

  // 初始化就近读取所需的位置，再订阅运行期配置变化。
  update_crush_location();

  cct->_conf.add_observer(this);

  // 本地状态就绪后才允许提交和接收请求。
  initialized = true;
}

/*
 * ok, cluster interaction can happen
 */
// 启动周期维护，并从调用方提供的图或监视器取得起始映射。
void Objecter::start(const OSDMap* o)
{
  shared_lock rl(rwlock);

  // 安排首次巡检，后续由巡检自身续排。
  start_tick();
  if (o) {
    // 复制已有映射后清理不再适用的分组缓存。
    osdmap->deepish_copy_from(*o);
    prune_pg_mapping(osdmap->get_pools());
  // 未传图且本地版本为零时才主动订阅首张图。
  } else if (osdmap->get_epoch() == 0) {
    _maybe_request_map();
  }
}

// 先关闭异步入口，再按会话和查询索引逐层解除持有关系。
void Objecter::shutdown()
{
  ceph_assert(initialized);

  unique_lock wl(rwlock);

  // 在独占锁内发布停机状态，让随后进入的回复和定时器退出。
  initialized = false;

  // 注销观察者可能等待正在取全局锁的配置回调，先放锁再注销。
  wl.unlock();
  cct->_conf.remove_observer(this);
  wl.lock();

  // 逐个关闭真实会话，把未完成项集中转到暂存会话。
  while (!osd_sessions.empty()) {
    auto p = osd_sessions.begin();
    close_session(p->second);
  }

  // 解除长驻请求为查询最新映射额外持有的引用。
  while(!check_latest_map_lingers.empty()) {
    auto i = check_latest_map_lingers.begin();
    i->second->put();
    check_latest_map_lingers.erase(i->first);
  }

  // 普通事务的查图引用与会话中的请求引用分别释放。
  while(!check_latest_map_ops.empty()) {
    auto i = check_latest_map_ops.begin();
    i->second->put();
    check_latest_map_ops.erase(i->first);
  }

  // 命令也可能正在等监视器确认目标是否存在。
  while(!check_latest_map_commands.empty()) {
    auto i = check_latest_map_commands.begin();
    i->second->put();
    check_latest_map_commands.erase(i->first);
  }

  // 清空尚未收到池统计回复的请求。
  while(!poolstat_ops.empty()) {
    auto i = poolstat_ops.begin();
    delete i->second;
    poolstat_ops.erase(i->first);
  }

  // 文件系统统计请求由独立事务表持有。
  while(!statfs_ops.empty()) {
    auto i = statfs_ops.begin();
    delete i->second;
    statfs_ops.erase(i->first);
  }

  // 回收未完成的池管理请求，阻止后续重连重发。
  while(!pool_ops.empty()) {
    auto i = pool_ops.begin();
    delete i->second;
    pool_ops.erase(i->first);
  }

  ldout(cct, 20) << __func__ << " clearing up homeless session..." << dendl;
  // 逐项从暂存会话和两个全局长驻索引中摘除注册。
  while(!homeless_session->linger_ops.empty()) {
    auto i = homeless_session->linger_ops.begin();
    ldout(cct, 10) << " linger_op " << i->first << dendl;
    LingerOp *lop = i->second;
    {
      // 会话锁保护摘链及暂存计数，全局索引仍由外层写锁保护。
      std::unique_lock swl(homeless_session->lock);
      _session_linger_op_remove(homeless_session, lop);
    }
    linger_ops.erase(lop->linger_id);
    linger_ops_set.erase(lop);
    lop->put();
  }

  // 普通请求先删事务索引再释放对象引用。
  while(!homeless_session->ops.empty()) {
    auto i = homeless_session->ops.begin();
    ldout(cct, 10) << " op " << i->first << dendl;
    auto op = i->second;
    {
      std::unique_lock swl(homeless_session->lock);
      _session_op_remove(homeless_session, op);
    }
    op->put();
  }

  // 暂存的命令也要解除会话归属后才能释放。
  while(!homeless_session->command_ops.empty()) {
    auto i = homeless_session->command_ops.begin();
    ldout(cct, 10) << " command_op " << i->first << dendl;
    auto cop = i->second;
    {
      std::unique_lock swl(homeless_session->lock);
      _session_command_op_remove(homeless_session, cop);
    }
    cop->put();
  }

  // Split ops can only contain standard ops...
  // 拆分父请求独立存放，已投递的汇总回调可能仍保留引用。
  while(!splitop_session->ops.empty()) {
    auto i = splitop_session->ops.begin();
    ldout(cct, 10) << " op " << i->first << dendl;
    auto op = i->second;
    {
      std::unique_lock swl(splitop_session->lock);
      _session_op_remove(splitop_session, op);
    }
    op->put();
  }

  // 尝试撤销已排队的巡检，已进入的回调还会检查停机标记。
  if (tick_event) {
    if (timer.cancel_event(tick_event)) {
      ldout(cct, 10) <<  " successfully canceled tick" << dendl;
    }
    tick_event = 0;
  }

  if (logger) {
    cct->get_perfcounters_collection()->remove(logger);
    delete logger;
    logger = NULL;
  }

  // Let go of Objecter write lock so timer thread can shutdown
  wl.unlock();

  // Outside of lock to avoid cycle WRT calls to RequestStateHook
  // This is safe because we guarantee no concurrent calls to
  // shutdown() with the ::initialized check at start.
  if (m_request_state_hook) {
    auto admin_socket = cct->get_admin_socket();
    admin_socket->unregister_commands(m_request_state_hook);
    delete m_request_state_hook;
    m_request_state_hook = NULL;
  }

  if (m_session_strand_hook) {
    auto admin_socket = cct->get_admin_socket();
    admin_socket->unregister_commands(m_session_strand_hook);
    delete m_session_strand_hook;
    m_session_strand_hook = NULL;
  }
}

// 将长驻状态转换成一次可由普通回复路径完成的注册请求。
void Objecter::_send_linger(LingerOp *info,
			    ceph::shunique_lock<ceph::shared_mutex>& sul)
{
  ceph_assert(sul.owns_lock() && sul.mutex() == &rwlock);

  fu2::unique_function<Op::OpSig> oncommit;
  osdc_opvec opv;
  // 读取注册状态时持监听锁，避免与提交确认并发决定注册方式。
  std::shared_lock watchl(info->watch_lock);
  cb::list *poutbl = nullptr;
  // 已登记的监听重连只需复用原标识并推进注册代次。
  if (info->registered && info->is_watch) {
    ldout(cct, 15) << "send_linger " << info->linger_id << " reconnect"
		   << dendl;
    opv.push_back(OSDOp());
    opv.back().op.op = CEPH_OSD_OP_WATCH;
    opv.back().op.watch.cookie = info->get_cookie();
    opv.back().op.watch.op = CEPH_OSD_WATCH_OP_RECONNECT;
    // 新代次使旧探测回复无法更新当前监听的有效时间。
    opv.back().op.watch.gen = ++info->register_gen;
    oncommit = CB_Linger_Reconnect(this, info);
  } else {
    ldout(cct, 15) << "send_linger " << info->linger_id << " register"
		   << dendl;
    // 首次监听和通知均复制原操作，保留长驻项供以后重建。
    opv = info->ops;
    // TODO Augment ca::Completion with an equivalent of
    // target so we can handle these cases better.
    auto c = std::make_unique<CB_Linger_Commit>(this, info);
    // 通知重发先清空旧通知号，回复数据交给提交回调解码。
    if (!info->is_watch) {
      info->notify_id = 0;
      poutbl = &c->outbl;
    }
    // 闭包接管回调及其输出缓冲区，直至本次注册结束。
    oncommit = [c = std::move(c)](bs::error_code ec) mutable {
		 std::move(*c)(ec);
	       };
  }
  // 构造临时操作前释放监听锁，后续提交可能进入会话锁域。
  watchl.unlock();
  auto o = new Op(info->target.base_oid, info->target.base_oloc,
		  std::move(opv), info->target.flags | CEPH_OSD_FLAG_READ,
		  std::move(oncommit), info->pobjver);
  o->outbl = poutbl;
  o->snapid = info->snap;
  o->snapc = info->snapc;
  o->mtime = info->mtime;

  // 沿用长驻目标但为这次注册分配独立事务号。
  o->target = info->target;
  o->tid = ++last_tid;

  // do not resend this; we will send a new op to reregister
  // 映射变化时由长驻层重建，临时操作不独立重发或归还预算。
  o->should_resend = false;
  o->ctx_budgeted = true;
  // the OSD ties the watch (notify) to the connection this goes on
  // 将本次发送使用的核与稳定的长驻编号关联。
  o->registers_linger = info->linger_id;

  // 上一次注册可能仍在等待，先在当前会话内按旧号核实。
  if (info->register_tid) {
    // repeat send.  cancel old registration op, if any.
    // 会话锁保护按旧注册号查表和撤销，已正常结束的尝试无需再取消。
    std::unique_lock sl(info->session->lock);
    if (info->session->ops.count(info->register_tid)) {
      auto o = info->session->ops[info->register_tid];
      // 取消旧查询并保留可能迟到的答复记录，再静默结束旧尝试。
      _op_cancel_map_check(o);
      // the new registration op must not overtake it
      // 已发送的旧注册即使本地撤销，也可能留下待答复的路由记录。
      _op_retire_canceled(o);
      _cancel_linger_op(o);
    }
    sl.unlock();
  }

  // 在会话锁外提交并保存本次编号，非负的上下文预算使注册跳过普通限流。
  _op_submit_with_budget(o, sul, &info->register_tid, &info->ctx_budget);

  logger->inc(l_osdc_linger_send);
}

// 监听锁内消费注册完成通知，并为后续通知消息保存匹配信息。
void Objecter::_linger_commit(LingerOp *info, bs::error_code ec,
			      cb::list& outbl)
{
  std::unique_lock wl(info->watch_lock);
  ldout(cct, 10) << "_linger_commit " << info->linger_id << dendl;
  // 将注册结果交给执行器，注册确认与通知完成是两次不同事件。
  if (info->on_reg_commit) {
    asio::defer(service.get_executor(),
		asio::append(std::move(info->on_reg_commit),
			     ec, cb::list{}));
  }
  // 注册失败时通知也无法继续等待，向第二个等待者传递同一错误。
  if (ec && info->on_notify_finish) {
    asio::defer(service.get_executor(),
		asio::append(std::move(info->on_notify_finish),
			     ec, cb::list{}));
  }

  // only tell the user the first time we do this
  // 即使回包带错也会置位，此字段不能单独证明监听有效。
  info->registered = true;
  // 后续重连不再向首次注册的版本输出地址写入。
  info->pobjver = NULL;

  // 只有通知操作从返回数据中提取通知号。
  if (!info->is_watch) {
    // make note of the notify_id
    auto p = outbl.cbegin();
    try {
      decode(info->notify_id, p);
      ldout(cct, 10) << "_linger_commit  notify_id=" << info->notify_id
		     << dendl;
    }
    // 解码失败在此捕获，已经移交的注册回调不会被撤回。
    catch (cb::error& e) {
    }
  }
}

// 把监听错误带到完成队列，执行前再检查注册是否取消。
class CB_DoWatchError {
  // 借助所属实例的全局锁读取取消状态。
  Objecter *objecter;
  // 排队期间持有注册引用，防止注销提前销毁对象。
  boost::intrusive_ptr<Objecter::LingerOp> info;
  // 保存这次异步通知要传递的错误。
  bs::error_code ec;
public:
  // 建立回调时即计入尚未完成的异步工作。
  CB_DoWatchError(Objecter *o,
		  boost::intrusive_ptr<Objecter::LingerOp> i,
		  bs::error_code ec)
    : objecter(o), info(std::move(i)), ec(ec) {
    info->_queued_async();
  }
  // 在实际执行时复查取消状态，避免向已撤销的监听交付旧错误。
  void operator()() {
    std::unique_lock wl(objecter->rwlock);
    bool canceled = info->canceled;
    // 用户处理器可能重入对象接口，调用前释放全局锁。
    wl.unlock();

    // 已取消时跳过用户通知，仍保留下面的异步收尾。
    if (!canceled) {
      info->handle(ec, 0, info->get_cookie(), 0, {});
    }

    // 即使因取消跳过处理器也必须结清异步记录。
    info->finished_async();
  }
};

// 将监听上下文中的对象缺失转换成连接已断开的语义。
bs::error_code Objecter::_normalize_watch_error(bs::error_code ec)
{
  // translate ENOENT -> ENOTCONN so that a delete->disconnection
  // notification and a failure to reconnect because we raced with
  // the delete appear the same to the user.
  if (ec == bs::errc::no_such_file_or_directory)
    ec = bs::error_code(ENOTCONN, osd_category());
  return ec;
}

// 重连结果在监听锁内更新，首次进入错误状态才排队通知。
void Objecter::_linger_reconnect(LingerOp *info, bs::error_code ec)
{
  ldout(cct, 10) << __func__ << " " << info->linger_id << " = " << ec 
		 << " (last_error " << info->last_error << ")" << dendl;
  std::unique_lock wl(info->watch_lock);
  if (ec) {
    // 统一重连和探测失败向监听者呈现的错误。
    ec = _normalize_watch_error(ec);
    // 只在此前没有记录错误时投递一次断连通知。
    if (!info->last_error) {
      // 仅有处理器时才把错误投到串行完成队列。
      if (info->handle) {
	asio::defer(finish_strand, CB_DoWatchError(this, info, ec));
      }
    }
  }

  // 保存最近重连结果，成功也会清除先前错误。
  info->last_error = ec;
}

// 为当前注册发送独立探测，探测失败由监听状态机接管。
void Objecter::_send_linger_ping(LingerOp *info)
{
  // rwlock is locked unique
  // info->session->lock is locked

  if (cct->_conf->objecter_inject_no_watch_ping) {
    ldout(cct, 10) << __func__ << " " << info->linger_id << " SKIPPING"
		   << dendl;
    return;
  }
  // 全局暂停读取时不发带读标志的探测操作。
  if (osdmap->test_flag(CEPH_OSDMAP_PAUSERD)) {
    ldout(cct, 10) << __func__ << " PAUSERD" << dendl;
    return;
  }

  // 记录发出时刻，成功回复只证明这个时刻的监听状态。
  ceph::coarse_mono_time now = ceph::coarse_mono_clock::now();
  ldout(cct, 10) << __func__ << " " << info->linger_id << " now " << now
		 << dendl;

  osdc_opvec opv(1);
  opv[0].op.op = CEPH_OSD_OP_WATCH;
  opv[0].op.watch.cookie = info->get_cookie();
  opv[0].op.watch.op = CEPH_OSD_WATCH_OP_PING;
  // 探测携带注册代次，用来区分重连前后的回复。
  opv[0].op.watch.gen = info->register_gen;

  Op *o = new Op(info->target.base_oid, info->target.base_oloc,
		 std::move(opv), info->target.flags | CEPH_OSD_FLAG_READ,
		 CB_Linger_Ping(this, info, now),
		 nullptr, nullptr);
  // 直接复用当前会话的目标，不把探测当作可重发的普通读。
  o->target = info->target;
  o->should_resend = false;
  // 直接发送绕过普通提交，因此在这里补齐记账和编号。
  _send_op_account(o);
  o->tid = ++last_tid;
  // 先登记再发送，回复才能按事务号找到探测回调。
  _session_op_assign(info->session, o);
  // 探测和普通操作共用发送检查，也可能被退避规则暂缓。
  _send_op(o);
  info->ping_tid = o->tid;

  logger->inc(l_osdc_linger_ping);
}

// 仅用当前注册代次的探测结果更新有效时间或报告首次失败。
void Objecter::_linger_ping(LingerOp *info, bs::error_code ec, ceph::coarse_mono_time sent,
			    uint32_t register_gen)
{
  // 探测结果与重连回调共用监听锁，代次比较和更新不能分开。
  std::unique_lock l(info->watch_lock);
  ldout(cct, 10) << __func__ << " " << info->linger_id
		 << " sent " << sent << " gen " << register_gen << " = " << ec
		 << " (last_error " << info->last_error
		 << " register_gen " << info->register_gen << ")" << dendl;
  // 重连前发出的探测即使成功也不能为新注册续期。
  if (info->register_gen == register_gen) {
    if (!ec) {
      // 采用发送时间，避免把网络往返延迟计入已确认有效期。
      info->watch_valid_thru = sent;
    // 已记录错误时不反复通知同一次失联。
    } else if (ec && !info->last_error) {
      ec = _normalize_watch_error(ec);
      info->last_error = ec;
      if (info->handle) {
	asio::post(finish_strand, CB_DoWatchError(this, info, ec));
      }
    }
  } else {
    ldout(cct, 20) << " ignoring old gen" << dendl;
  }
}

// 返回距离最后可确认时刻的时长，已知错误优先返回。
tl::expected<ceph::timespan,
	     bs::error_code> Objecter::linger_check(LingerOp *info)
{
  // 共享读取最后确认时间、待执行队列和错误，保持三者来自同一时刻。
  std::shared_lock l(info->watch_lock);

  ceph::coarse_mono_time stamp = info->watch_valid_thru;
  // 尚有回调排队时取更早的时刻，把用户侧积压也计入等待。
  if (!info->watch_pending_async.empty())
    stamp = std::min(info->watch_valid_thru, info->watch_pending_async.front());
  auto age = ceph::coarse_mono_clock::now() - stamp;

  ldout(cct, 10) << __func__ << " " << info->linger_id
		 << " err " << info->last_error
		 << " age " << age << dendl;
  // 监听已失败时返回保存的错误，不能再用时长表示健康度。
  if (info->last_error)
    return tl::unexpected(info->last_error);
  // return a safe upper bound (we are truncating to ms)
  return age;
}

// 以全局写锁串行化注销、查找和会话迁移。
void Objecter::linger_cancel(LingerOp *info)
{
  unique_lock wl(rwlock);
  _linger_cancel(info);
}

// 注销一次长驻状态，已排队回调仍可持有自己的引用。
void Objecter::_linger_cancel(LingerOp *info)
{
  // rwlock is locked unique
  ldout(cct, 20) << __func__ << " linger_id=" << info->linger_id << dendl;
  // 已取消时跳过重复摘链和引用释放。
  if (!info->canceled) {
    OSDSession *s = info->session;
    // 在会话锁内解除注册归属，再处理全局索引。
    std::unique_lock sl(s->lock);
    _session_linger_op_remove(s, info);
    sl.unlock();

    // 编号与指针索引必须同时移除，以拒绝随后到达的通知。
    linger_ops.erase(info->linger_id);
    linger_ops_set.erase(info);
    ceph_assert(linger_ops.size() == linger_ops_set.size());

    // 释放注册引用前设置取消标志，供已排队的回调复查。
    info->canceled = true;
    info->put();

    logger->dec(l_osdc_linger_active);
  }
}

// 在注册表稳定时把外部标识转换为持有引用的长驻对象。
auto Objecter::linger_by_cookie(uint64_t cookie)
  -> boost::intrusive_ptr<LingerOp>
{
  auto lock = std::shared_lock{rwlock};
  return _linger_by_cookie(cookie);
}

// 仅将标识作为候选地址，必须在活动集合中命中后才能使用。
auto Objecter::_linger_by_cookie(uint64_t cookie)
  -> boost::intrusive_ptr<LingerOp>
{
  auto info = reinterpret_cast<LingerOp*>(cookie);
  // 未注册或已注销的地址不再生成新引用。
  if (!linger_ops_set.contains(info)) {
    return nullptr; // invalid or canceled op
  }
  return info;
}

// 建立独立于单次事务的长驻身份，实际操作稍后提交。
auto Objecter::linger_register(const object_t& oid,
			       const object_locator_t& oloc,
			       int flags)
  -> boost::intrusive_ptr<LingerOp>
{
  // 独占分配长驻编号并维护两份全局索引。
  unique_lock l(rwlock);
  // Acquire linger ID
  auto info = new LingerOp(this, ++max_linger_id);
  info->target.base_oid = oid;
  info->target.base_oloc = oloc;
  // 定位键与对象名相同时清空冗余键，沿用按对象名定位的规则。
  if (info->target.base_oloc.key == oid)
    info->target.base_oloc.key.clear();
  // linger ops (watch, notify, notify_ack) must be handled by the primary;
  // strip any replica-read flags so Objecter does not route them to a replica.
  // 长驻注册不能随随机或就近策略分散到不同副本。
  info->target.flags = flags &
                       ~(CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS);
  // 首次探测前以本地登记时刻作为有效时间起点。
  info->watch_valid_thru = ceph::coarse_mono_clock::now();
  ldout(cct, 10) << __func__ << " info " << info
		 << " linger_id " << info->linger_id
		 << " cookie " << info->get_cookie()
		 << dendl;
  // 编号供内部重注册查找，地址集合供外部通知标识验证。
  linger_ops[info->linger_id] = info;
  linger_ops_set.insert(info);
  ceph_assert(linger_ops.size() == linger_ops_set.size());

  return info;
}

// 保存监听写入上下文和首次注册回调，返回稳定的长驻编号。
ceph_tid_t Objecter::linger_watch(LingerOp *info,
				  ObjectOperation& op,
				  const SnapContext& snapc,
				  real_time mtime,
				  cb::list& inbl,
				  decltype(info->on_reg_commit)&& oncommit,
				  version_t *objver)
{
  info->is_watch = true;
  info->snapc = snapc;
  info->mtime = mtime;
  // 监听注册带写语义，后续重建仍需原始操作和修改时间。
  info->target.flags |= CEPH_OSD_FLAG_WRITE;
  info->ops = op.ops;
  info->inbl = inbl;
  info->pobjver = objver;
  info->on_reg_commit = std::move(oncommit);

  // 预置预算标记，首次注册和重连都不再单独申请额度。
  info->ctx_budget = take_linger_budget(info);

  // 取得独占权限后才能把注册放入目标会话表。
  shunique_lock sul(rwlock, ceph::acquire_unique);
  // 持全局写锁提交，允许首次定位时建立新会话。
  _linger_submit(info, sul);
  logger->inc(l_osdc_linger_active);

  // 已复制必要状态，清空调用方的操作容器。
  op.clear();
  return info->linger_id;
}

// 以指定读快照发起通知，保留提交确认所需的输出位置。
ceph_tid_t Objecter::linger_notify(LingerOp *info,
				   ObjectOperation& op,
				   snapid_t snap, cb::list& inbl,
				   decltype(LingerOp::on_reg_commit)&& onfinish,
				   version_t *objver)
{
  info->snap = snap;
  info->target.flags |= CEPH_OSD_FLAG_READ;
  info->ops = op.ops;
  info->inbl = inbl;
  info->pobjver = objver;
  // 移交注册阶段回调，通知终态另由监听消息交付。
  info->on_reg_commit = std::move(onfinish);
  info->ctx_budget = take_linger_budget(info);

  // 通知首次投递也可能创建会话，提交前先取得全局写锁。
  shunique_lock sul(rwlock, ceph::acquire_unique);
  // 通知也先绑定长驻项，再提交本次发送用的临时请求。
  _linger_submit(info, sul);
  logger->inc(l_osdc_linger_active);

  // 提交后调用方容器不再保存已移交的操作。
  op.clear();
  return info->linger_id;
}

// 为已编号且已取得预算的长驻项建立首次会话绑定。
void Objecter::_linger_submit(LingerOp *info,
			      ceph::shunique_lock<ceph::shared_mutex>& sul)
{
  ceph_assert(sul.owns_lock() && sul.mutex() == &rwlock);
  ceph_assert(info->linger_id);
  ceph_assert(info->ctx_budget != -1); // caller needs to have taken budget already!

  // Populate Op::target
  OSDSession *s = NULL;
  // 首次定位遇到显式池错误时直接交付失败。
  int r = _calc_target(&info->target, info->snap);
  switch (r) {
  case RECALC_OP_TARGET_POOL_EIO:
    _check_linger_pool_eio(info);
    return;
  }

  // Create LingerOp<->OSDSession relation
  // 没有实际目标也能先挂入暂存会话。
  r = _get_session(info->target.osd, &s, sul);
  ceph_assert(r == 0);
  // 锁住会话建立长驻索引，再释放查找引用。
  unique_lock sl(s->lock);
  _session_linger_op_assign(s, info);
  sl.unlock();
  put_session(s);

  // 放开会话锁后提交临时操作，避免重复获取该锁。
  _send_linger(info, sul);
}

// 将监听消息与目标注册一起保留到串行队列实际执行。
struct CB_DoWatchNotify {
  // 所属实例负责在交付前检查取消状态。
  Objecter *objecter;
  // 持有注册引用跨越队列等待。
  boost::intrusive_ptr<Objecter::LingerOp> info;
  // 保留原始消息，稍后向用户处理器提供通知内容。
  cref_t<MWatchNotify> msg;
  // 构造队列项时即登记等待时间。
  CB_DoWatchNotify(Objecter *o,
                   boost::intrusive_ptr<Objecter::LingerOp> i,
                   cref_t<MWatchNotify> m)
    : objecter(o), info(std::move(i)), msg(std::move(m)) {
    info->_queued_async();
  }
  // 执行时移交两个引用，由实际处理函数完成异步记账。
  void operator()() {
    objecter->_do_watch_notify(std::move(info), std::move(msg));
  }
};

// 按活动注册标识区分断连、通知方完成和监听方收件。
void Objecter::handle_watch_notify(cref_t<MWatchNotify> m)
{
  // 共享锁保证按外部标识查找期间注册不会被并发注销。
  shared_lock l(rwlock);
  // 关停后不再为新通知排队。
  if (!initialized) {
    return;
  }

  // 只允许仍在注册集合中的标识进入监听锁域。
  boost::intrusive_ptr info = _linger_by_cookie(m->cookie);
  // 找不到仍有效的注册时直接忽略该消息。
  if (!info) {
    ldout(cct, 7) << __func__ << " cookie " << m->cookie << " dne" << dendl;
    return;
  }
  // 监听锁保护错误、通知编号和一次性完成对象。
  std::unique_lock wl(info->watch_lock);
  if (m->opcode == CEPH_WATCH_EVENT_DISCONNECT) {
    // 首次断连记录错误，重复断连不再通知。
    if (!info->last_error) {
      info->last_error = bs::error_code(ENOTCONN, osd_category());
      if (info->handle) {
	boost::system::error_code ec = info->last_error;
	// 将错误交给串行完成队列，执行前还会检查取消状态。
	asio::defer(finish_strand, CB_DoWatchError(this, std::move(info), ec));
      }
    }
  } else if (!info->is_watch) {
    // we have CEPH_WATCH_EVENT_NOTIFY_COMPLETE; we can do this inline
    // since we know the only user (librados) is safe to call in
    // fast-dispatch context
    // 已知通知编号才排除不匹配消息，编号尚未解出时允许提前完成。
    if (info->notify_id &&
	info->notify_id != m->notify_id) {
      ldout(cct, 10) << __func__ << " reply notify " << m->notify_id
		     << " != " << info->notify_id << ", ignoring" << dendl;
    } else if (info->on_notify_finish) {
      // 通知方收到远端返回码和汇总数据，回调只移交一次。
      asio::defer(service.get_executor(),
		  asio::append(std::move(info->on_notify_finish),
			       osdcode(m->return_code),
			       bufferlist(m->get_data())));
      // if we race with reconnect we might get a second notify; only
      // notify the caller once!
      info->on_notify_finish = nullptr;
    }
  } else {
    // 监听方收到的消息交给串行队列，避免在分派栈中调用用户代码。
    asio::defer(finish_strand, CB_DoWatchNotify(this, std::move(info), std::move(m)));
  }
}

// 实际消费排队通知，复查注册后在全局锁外调用监听者。
void Objecter::_do_watch_notify(boost::intrusive_ptr<LingerOp> info,
                                cref_t<MWatchNotify> m)
{
  ldout(cct, 10) << __func__ << " " << *m << dendl;

  // 与注销共用全局锁，出队后不能沿用入队时的活动判断。
  shared_lock l(rwlock);
  ceph_assert(initialized);

  // 等待期间已注销则跳过交付，仍进入公共收尾。
  if (info->canceled) {
    l.unlock();
    goto out;
  }

  // notify completion?
  ceph_assert(info->is_watch);
  ceph_assert(info->handle);
  ceph_assert(m->opcode != CEPH_WATCH_EVENT_DISCONNECT);

  // 释放全局锁后才允许用户处理器重入。
  l.unlock();

  switch (m->opcode) {
  case CEPH_WATCH_EVENT_NOTIFY:
    // 将通知编号、注册标识、发送者和负载一并交付。
    info->handle({}, m->notify_id, m->cookie, m->notifier_gid, bufferlist{m->bl});
    break;
  }

 out:
  // 配对排队时的登记，取消和正常交付共用此出口。
  info->finished_async();
}

// 快速分派承接对象回复和监听通知，可按会话排队执行。
void Objecter::ms_fast_dispatch2(const MessageRef& m)
{
  ldout(cct, 10) << __func__ << " " << cct << " " << *m << dendl;
  switch (m->get_type()) {
  case CEPH_MSG_OSD_OPREPLY: {
    auto priv = m->get_connection()->get_priv();
    auto s = static_cast<OSDSession*>(priv.get());
    // 有会话且启用串行队列时，闭包保留消息和会话引用直到处理结束。
    if (s && dispatch_to_session_strand) {
      s->track_enqueue(m, [this, priv, s, m]() {
        handle_osd_op_reply(cref_cast<MOSDOpReply>(m));
        // 处理函数返回后才结束本条消息的排队跟踪。
        s->track_dequeue(m);
      });
    } else {
      // 直接分派仍由回复处理函数复核连接归属。
      handle_osd_op_reply(cref_cast<MOSDOpReply>(m));
    }
    return;
  }

  case CEPH_MSG_WATCH_NOTIFY: {
    auto priv = m->get_connection()->get_priv();
    auto s = static_cast<OSDSession*>(priv.get());
    // 通知与对象回复共用会话队列，未启用时就地处理。
    if (s && dispatch_to_session_strand) {
      s->track_enqueue(m, [this, priv, s, m]() {
        handle_watch_notify(cref_cast<MWatchNotify>(m));
        s->track_dequeue(m);
      });
    } else {
      handle_watch_notify(cref_cast<MWatchNotify>(m));
    }
    return;
  }
  default: ceph_abort("should be unreachable"); break;
  }
}

// 普通分派处理退避、命令、监视器事务和映射更新。
Dispatcher::dispatch_result_t Objecter::ms_dispatch2(const MessageRef& m)
{
  ldout(cct, 10) << __func__ << " " << cct << " " << *m << dendl;
  switch (m->get_type()) {
  case CEPH_MSG_OSD_OPREPLY: ceph_abort("should be fast dispatched"); break;

  case CEPH_MSG_OSD_BACKOFF: {
    auto priv = m->get_connection()->get_priv();
    auto s = static_cast<OSDSession*>(priv.get());
    // 退避消息也可排到同一会话队列中修改发送限制。
    if (s && dispatch_to_session_strand) {
      s->track_enqueue(m, [this, priv, s, m]() {
        handle_osd_backoff(cref_cast<MOSDBackoff>(m));
        s->track_dequeue(m);
      });
    } else {
      handle_osd_backoff(cref_cast<MOSDBackoff>(m));
    }
    return Dispatcher::HANDLED();
  }

  case CEPH_MSG_WATCH_NOTIFY: ceph_abort("should be fast dispatched"); break;

  case MSG_COMMAND_REPLY:
    // 这里只接管来自存储节点的命令回复，其他来源留给后续分派器。
    if (m->get_source().type() == CEPH_ENTITY_TYPE_OSD) {
      auto priv = m->get_connection()->get_priv();
      auto s = static_cast<OSDSession*>(priv.get());
      // 排队时保留接收连接关联的会话，直到命令回复处理结束。
      if (s && dispatch_to_session_strand) {
        s->track_enqueue(m, [this, priv, s, m]() {
          handle_command_reply(cref_cast<MCommandReply>(m));
          s->track_dequeue(m);
        });
      } else {
        handle_command_reply(cref_cast<MCommandReply>(m));
      }
      return Dispatcher::HANDLED();
    } else {
      return Dispatcher::UNHANDLED();
    }

  case MSG_GETPOOLSTATSREPLY:
    // 池统计处理器会释放传入的消息，先为它增加一次引用。
    m->get(); /* ref to be consumed */
    handle_get_pool_stats_reply(ref_cast<MGetPoolStatsReply>(m).get());
    return Dispatcher::HANDLED();

  case CEPH_MSG_POOLOP_REPLY:
    // 池操作回复的原始指针也移交一份引用。
    m->get(); /* ref to be consumed */
    handle_pool_op_reply(ref_cast<MPoolOpReply>(m).get());
    return Dispatcher::HANDLED();

  case CEPH_MSG_STATFS_REPLY:
    // 文件系统统计处理器负责消费这次额外引用。
    m->get(); /* ref to be consumed */
    handle_fs_stats_reply(ref_cast<MStatfsReply>(m).get());
    return Dispatcher::HANDLED();

    // these we give others a chance to inspect

    // MDS, OSD
  case CEPH_MSG_OSD_MAP:
    /* ref not consumed! */
    // 映射处理只借用消息，返回已知晓以便其他分派器继续接收。
    handle_osd_map(ref_cast<MOSDMap>(m).get());
    return Dispatcher::ACKNOWLEDGED();

  default:
    break;
  }
  return Dispatcher::UNHANDLED();
}

// 在一版映射上扫描单个会话，将需重投的三类请求分开收集。
void Objecter::_scan_requests(
  OSDSession *s,
  bool skipped_map,
  bool cluster_full,
  map<int64_t, bool> *pool_full_map,
  map<ceph_tid_t, Op*>& need_resend,
  list<LingerOp*>& need_resend_linger,
  map<ceph_tid_t, CommandOp*>& need_resend_command,
  ceph::shunique_lock<ceph::shared_mutex>& sul)
{
  // 全局写锁稳定映射和会话表，允许重算时迁移长驻注册。
  ceph_assert(sul.owns_lock() && sul.mutex() == &rwlock);

  list<LingerOp*> unregister_lingers;

  // 会话写锁排除回复摘链，扫描期间可以直接修改事务表。
  std::unique_lock sl(s->lock);

  // check for changed linger mappings (_before_ regular ops)
  auto lp = s->linger_ops.begin();
  // 逐个复核长驻注册，迁移后的注册可能不再属于当前会话。
  while (lp != s->linger_ops.end()) {
    auto op = lp->second;
    ceph_assert(op->session == s);
    // check_linger_pool_dne() may touch linger_ops; prevent iterator
    // invalidation
    // 重算可能移走当前注册，提前保存下一位置。
    ++lp;
    ldout(cct, 10) << " checking linger op " << op->linger_id << dendl;
    bool unregister, force_resend_writes = cluster_full;
    // 长驻项按完整区间复算，必要时立即更换所属会话。
    int r = _recalc_linger_op_target(op, sul);
    // 合并全局和基础池曾经满载的状态，防止漏掉恢复后的注册。
    if (pool_full_map)
      force_resend_writes = force_resend_writes ||
	(*pool_full_map)[op->target.base_oloc.pool];
    switch (r) {
    case RECALC_OP_TARGET_NO_ACTION:
      // 跳过中间图或出现容量限制时，即使目标相同也继续进入重发分支。
      if (!skipped_map && !force_resend_writes)
	break;
      // -- fall-thru --
    case RECALC_OP_TARGET_NEED_RESEND:
      // 暂存待注册项并撤销已经失去依据的缺池查询。
      need_resend_linger.push_back(op);
      // 新路由已可重试，旧版本查询不应再判定注册失败。
      _linger_cancel_map_check(op);
      break;
    case RECALC_OP_TARGET_POOL_DNE:
      // 先确认池是否确实消失，再决定是否需要注销。
      _check_linger_pool_dne(op, &unregister);
      if (unregister) {
	ldout(cct, 10) << " need to unregister linger op "
		       << op->linger_id << dendl;
	// 临时引用跨越会话解锁，避免注销时再次取得同一把锁。
	op->get();
	unregister_lingers.push_back(op);
      }
      break;
    case RECALC_OP_TARGET_POOL_EIO:
      // 池错误直接通知长驻等待者，统一留到锁外注销。
      _check_linger_pool_eio(op);
      ldout(cct, 10) << " need to unregister linger op "
		     << op->linger_id << dendl;
      op->get();
      unregister_lingers.push_back(op);
      break;
    }
  }

  // check for changed request mappings
  auto p = s->ops.begin();
  // 普通事务逐个判断，等待后续映射的项继续留在原表中。
  while (p != s->ops.end()) {
    Op *op = p->second;
    // 缺池或池错误可能结束当前事务，检查前先推进迭代器。
    ++p;   // check_op_pool_dne() may touch ops; prevent iterator invalidation
    ldout(cct, 10) << " checking op " << op->tid << dendl;
    // 每应用一版图就剔除新删除的快照，不能只看最后一版。
    _prune_snapc(osdmap->get_new_removed_snaps(), op);
    bool force_resend_writes = cluster_full;
    // 只有调用方提供逐池历史时才叠加基础池的满载记录。
    if (pool_full_map)
      force_resend_writes = force_resend_writes ||
	(*pool_full_map)[op->target.base_oloc.pool];
    // 以当前请求保留的旧目标为基准计算是否重发。
    int r = _calc_target(&op->target, op->snapid);
    switch (r) {
    case RECALC_OP_TARGET_NO_ACTION:
      // 即使目标未变，跳版也会触发重发，满载则只影响遵守容量限制的写和有序读。
      if (!skipped_map && !(force_resend_writes && op->target.respects_full()))
	break;
      // -- fall-thru --
    case RECALC_OP_TARGET_NEED_RESEND:
      // 从旧会话摘除后按原事务号排序，等待整批图应用完毕。
      _session_op_remove(op->session, op);
      need_resend[op->tid] = op;
      // 已重新定位的请求不再接受此前的缺池查询结果。
      _op_cancel_map_check(op);
      break;
    case RECALC_OP_TARGET_POOL_DNE:
      // 传入已持有的会话锁，让缺池收尾无需重复加锁。
      _check_op_pool_dne(op, &sl);
      break;
    case RECALC_OP_TARGET_POOL_EIO:
      // 明确的池错误直接结束在途请求。
      _check_op_pool_eio(op, &sl);
      break;
    }
  }

  // commands
  auto cp = s->command_ops.begin();
  // 命令有独立的目标错误和索引，不能复用普通事务的重发表。
  while (cp != s->command_ops.end()) {
    auto c = cp->second;
    // 命令重算可能摘除当前项，先保存后继。
    ++cp;
    ldout(cct, 10) << " checking command " << c->tid << dendl;
    bool force_resend_writes = cluster_full;
    if (pool_full_map)
      force_resend_writes = force_resend_writes ||
	(*pool_full_map)[c->target_pg.pool()];
    // 按显式节点或目标分组重新检查命令去向。
    int r = _calc_command_target(c, sul);
    switch (r) {
    case RECALC_OP_TARGET_NO_ACTION:
      // resend if skipped map; otherwise do nothing.
      // 即使命令目标未变，跳版或曾经满载也会使它进入重发队列。
      if (!skipped_map && !force_resend_writes)
	break;
      // -- fall-thru --
    case RECALC_OP_TARGET_NEED_RESEND:
      // 延迟到本批映射结束再绑定命令，撤销旧会话和版本查询。
      need_resend_command[c->tid] = c;
      _session_command_op_remove(c->session, c);
      // 从命令查询表移除旧记录，阻止迟到的版本回复结束新尝试。
      _command_cancel_map_check(c);
      break;
    case RECALC_OP_TARGET_POOL_DNE:
    case RECALC_OP_TARGET_OSD_DNE:
    case RECALC_OP_TARGET_OSD_DOWN:
      // 目标池、节点缺失或节点离线都要核实本地图是否足够新。
      _check_command_map_dne(c);
      break;
    }
  }

  // 注销会自行取会话锁，先结束本轮扫描的锁域。
  sl.unlock();

  for (auto iter = unregister_lingers.begin();
       iter != unregister_lingers.end();
       ++iter) {
    // 先注销，再释放扫描期间保留的临时引用。
    _linger_cancel(*iter);
    (*iter)->put();
  }
}

// 逐版应用同一集群的映射，批末按最终路由重发并唤醒版本等待者。
void Objecter::handle_osd_map(MOSDMap *m)
{
  // 独占更新图和会话表，阻止并发提交读到迁移中的事务。
  ceph::shunique_lock sul(rwlock, acquire_unique);
  // 已进入关停时不再改图或重建会话。
  if (!initialized)
    return;

  ceph_assert(osdmap);

  // 集群标识不匹配时拒绝整批映射。
  if (m->fsid != monc->get_fsid()) {
    ldout(cct, 0) << "handle_osd_map fsid " << m->fsid
		  << " != " << monc->get_fsid() << dendl;
    return;
  }

  // 保存更新前的暂停与容量状态，恢复发送也可能需要续订。
  bool was_pauserd = osdmap->test_flag(CEPH_OSDMAP_PAUSERD);
  bool cluster_full = _osdmap_full_flag();
  bool was_pausewr = osdmap->test_flag(CEPH_OSDMAP_PAUSEWR) || cluster_full ||
    _osdmap_has_pool_full();
  map<int64_t, bool> pool_full_map;
  // 用旧图初始化各池满载记录，随后逐版累积。
  for (auto it = osdmap->get_pools().begin();
       it != osdmap->get_pools().end(); ++it)
    pool_full_map[it->first] = _osdmap_pool_full(it->second);

  // 普通请求和命令按事务号排序，长驻项由单独列表保留。
  list<LingerOp*> need_resend_linger;
  map<ceph_tid_t, Op*> need_resend;
  map<ceph_tid_t, CommandOp*> need_resend_command;

  // 不比本地更新的消息跳过应用，后面仍可检查版本等待者。
  if (m->get_last() <= osdmap->get_epoch()) {
    ldout(cct, 3) << "handle_osd_map ignoring epochs ["
		  << m->get_first() << "," << m->get_last()
		  << "] <= " << osdmap->get_epoch() << dendl;
  } else {
    ldout(cct, 3) << "handle_osd_map got epochs ["
		  << m->get_first() << "," << m->get_last()
		  << "] > " << osdmap->get_epoch() << dendl;

    // 已有基线才能连续应用增量，初次收图另走全量分支。
    if (osdmap->get_epoch()) {
      bool skipped_map = false;
      // we want incrementals
      // 按版本递增检查，不能从末版推断全部中间变化。
      for (epoch_t e = osdmap->get_epoch() + 1;
	   e <= m->get_last();
	   e++) {

	// 增量要求当前图恰好是前一版，避免跨缺口套用差量。
	if (osdmap->get_epoch() == e-1 &&
	    m->incremental_maps.count(e)) {
	  ldout(cct, 3) << "handle_osd_map decoding incremental epoch " << e
			<< dendl;
	  OSDMap::Incremental inc(m->incremental_maps[e]);
	  // 增量直接修改当前图，新增屏蔽事件可从增量中取得。
	  osdmap->apply_incremental(inc);

          emit_blocklist_events(inc);

	  logger->inc(l_osdc_map_inc);
	}
	// 无法接续增量时可用该版本的完整图替换。
	else if (m->maps.count(e)) {
	  ldout(cct, 3) << "handle_osd_map decoding full epoch " << e << dendl;
          auto new_osdmap = std::make_unique<OSDMap>();
          new_osdmap->decode(m->maps[e]);

          // 替换前比较新旧屏蔽集合，保留新增事件。
          emit_blocklist_events(*osdmap, *new_osdmap);
          osdmap = std::move(new_osdmap);

	  logger->inc(l_osdc_map_full);
	}
	else {
	  // 缺失版本仍在集群保留范围内时重新请求，暂停本批推进。
	  if (e >= m->cluster_osdmap_trim_lower_bound) {
	    ldout(cct, 3) << "handle_osd_map requesting missing epoch "
			  << osdmap->get_epoch()+1 << dendl;
	    _maybe_request_map();
	    break;
	  }
	  ldout(cct, 3) << "handle_osd_map missing epoch "
			<< osdmap->get_epoch()+1
			<< ", jumping to "
			<< m->cluster_osdmap_trim_lower_bound << dendl;
	  // 已裁剪的历史无法补齐，下一轮从保留下界开始并保守重发。
	  e = m->cluster_osdmap_trim_lower_bound - 1;
	  skipped_map = true;
	  continue;
	}
	logger->set(l_osdc_map_epoch, osdmap->get_epoch());

        // 每次成功更新后按现有池清理分组缓存。
        prune_pg_mapping(osdmap->get_pools());
	// 累计中途出现的容量限制，即使末版已恢复也不丢失。
	cluster_full = cluster_full || _osdmap_full_flag();
	update_pool_full_map(pool_full_map);

	// check all outstanding requests on every epoch
	// 先前已摘链的请求不再被会话扫描覆盖，单独追补快照删除。
	for (auto& i : need_resend) {
	  _prune_snapc(osdmap->get_new_removed_snaps(), i.second);
	}
	// 优先扫描暂存区，让原先无目标的请求有机会重新定位。
	_scan_requests(homeless_session, skipped_map, cluster_full,
		       &pool_full_map, need_resend,
		       need_resend_linger, need_resend_command, sul);
	// 逐会话收集受本版映射影响的请求。
	for (auto p = osd_sessions.begin();
	     p != osd_sessions.end(); ) {
	  auto s = p->second;
	  _scan_requests(s, skipped_map, cluster_full,
			 &pool_full_map, need_resend,
			 need_resend_linger, need_resend_command, sul);
	  // 关闭会话会从全局表擦除当前项，必须先推进游标。
	  ++p;
	  // osd down or addr change?
	  // 节点离线或地址更换时，旧连接不能继续承载剩余事务。
	  if (!osdmap->is_up(s->osd) ||
	      (s->con &&
	       s->con->get_peer_addrs() != osdmap->get_addrs(s->osd))) {
	    close_session(s);
	  }
	}

	ceph_assert(e == osdmap->get_epoch());
      }

    } else {
      // first map.  we want the full thing.
      // 没有本地基线时要求消息包含末版完整图。
      if (m->maps.count(m->get_last())) {
	// 首图分支先扫描已有真实会话，解码之后再处理暂存区。
	for (auto p = osd_sessions.begin();
	     p != osd_sessions.end(); ++p) {
	  OSDSession *s = p->second;
	  _scan_requests(s, false, false, NULL, need_resend,
			 need_resend_linger, need_resend_command, sul);
	}
	ldout(cct, 3) << "handle_osd_map decoding full epoch "
		      << m->get_last() << dendl;
	// 首图直接解码为本地基线，刷新分组缓存后重查暂存请求。
	osdmap->decode(m->maps[m->get_last()]);
        prune_pg_mapping(osdmap->get_pools());

	// 首图使先前无法解析的池和节点有机会获得实际去向。
	_scan_requests(homeless_session, false, false, NULL,
		       need_resend, need_resend_linger,
		       need_resend_command, sul);
      } else {
	ldout(cct, 3) << "handle_osd_map hmm, i want a full map, requesting"
		      << dendl;
	// 仅收到增量时从版本零发起一次性订阅以获取完整图。
	monc->sub_want("osdmap", 0, CEPH_SUBSCRIBE_ONETIME);
    last_osdmap_request_time = ceph::coarse_mono_clock::now();
	monc->renew_subs();
      }
    }
  }

  // discard pool migration watermarks for PGs that have finished migrating
  // 删除池已消失或分组已退出迁移的水位，避免用于下一轮迁移。
  std::erase_if(pool_migration_watermarks, [&](const auto& item) {
    auto const& [pg, watermark] = item;
    auto p = osdmap->get_pg_pool(pg.pool());
    return !p || !p->is_pg_migrating(pg);
  });

  // make sure need_resend targets reflect latest map
  // 早先摘链的请求可能错过后续版本，发出前检查最终目标。
  for (auto p = need_resend.begin(); p != need_resend.end(); ) {
    Op *op = p->second;
    if (op->target.epoch < osdmap->get_epoch()) {
      ldout(cct, 10) << __func__ << "  checking op " << p->first << dendl;
      // 只给计算版本落后的请求补算，避免沿中间版路由投递。
      int r = _calc_target(&op->target, op->snapid);
      if (r == RECALC_OP_TARGET_POOL_DNE) {
	// 最终图中缺池时移出重发队列，此时不持有原会话锁。
	p = need_resend.erase(p);
	_check_op_pool_dne(op, nullptr);
      } else {
	++p;
      }
    } else {
      ++p;
    }
  }

  bool pauserd = osdmap->test_flag(CEPH_OSDMAP_PAUSERD);
  bool pausewr = osdmap->test_flag(CEPH_OSDMAP_PAUSEWR) || _osdmap_full_flag()
    || _osdmap_has_pool_full();

  // was/is paused?
  // 暂停状态发生过或尚未越过版本屏障时继续请求映射。
  if (was_pauserd || was_pausewr || pauserd || pausewr ||
      osdmap->get_epoch() < epoch_barrier) {
    _maybe_request_map();
  }

  // resend requests
  // 按事务号重建普通请求的会话归属。
  for (auto p = need_resend.begin();
       p != need_resend.end(); ++p) {
    auto op = p->second;
    auto s = op->session;
    bool mapped_session = false;
    // 扫描阶段已解除旧绑定的事务需要重新选择会话。
    if (!s) {
      // 已经摘链的请求按最终映射取新会话。
      int r = _map_session(&op->target, op->snapid, &s, sul);
      ceph_assert(r == 0);
      mapped_session = true;
    } else {
      // 仍有绑定时临时加引用，使两条路径在循环末统一释放。
      get_session(s);
    }
    // 在目标会话写锁内恢复索引并检查发送条件。
    std::unique_lock sl(s->lock);
    // 仅为本轮新定位的请求建立反向指针和事务号索引。
    if (mapped_session) {
      _session_op_assign(s, op);
    }
    // 仅普通可重发请求直接复用旧操作。
    if (op->should_resend) {
      // 暂存或暂停的项保留索引，交给之后的映射处理。
      if (!op->session->is_homeless() && !op->target.paused) {
	logger->inc(l_osdc_op_resend);
	// 保留原事务号再次进入发送层，实际组包时才增加尝试号。
	_send_op(op);
      }
    } else {
      // 长驻注册的临时操作不能独立重发，由长驻层重建。
      _op_cancel_map_check(op);
      // 静默结束旧临时操作，防止其完成回调与新注册竞争。
      _cancel_linger_op(op);
    }
    sl.unlock();
    put_session(s);
  }
  // 普通事务恢复后再按长驻记录重建临时操作。
  for (auto p = need_resend_linger.begin();
       p != need_resend_linger.end(); ++p) {
    LingerOp *op = *p;
    ceph_assert(op->session);
    // 已有真实会话的长驻项重新发起注册。
    if (!op->session->is_homeless()) {
      logger->inc(l_osdc_linger_resend);
      _send_linger(op, sul);
    }
  }
  // 命令沿用原事务号，最后按各自的目标节点重建绑定。
  for (auto p = need_resend_command.begin();
       p != need_resend_command.end(); ++p) {
    auto c = p->second;
    // 命令有明确目标后才重新绑定并通过真实会话发送。
    if (c->target.osd >= 0) {
      _assign_command_session(c, sul);
      // 会话分配后再次排除暂存项，命令发送要求存在主连接。
      if (c->session && !c->session->is_homeless()) {
	_send_command(c);
      }
    }
  }

  // the PGs whose ops drained, being resent elsewhere or canceled
  // 请求迁移可能使旧核上的等待排空，批末检查受影响会话。
  if (core_hints_used) {
    for (auto& [osd, s] : osd_sessions) {
      // 只对有已排空等待的会话补取写锁。
      if (s->core_routes.has_drained_holds()) {
        // 在会话写锁内放行，避免与超时路径重复投递。
        std::unique_lock sl(s->lock);
        // 旧请求迁出后若原连接已排空，重新发送本轮等待的请求。
        _release_drained_holds(s);
      }
    }
  }

  _dump_active();

  // finish any Contexts that were waiting on a map update
  // 等待表按目标版本排序，只取已经达到的前缀。
  auto p = waiting_for_map.begin();
  while (p != waiting_for_map.end() &&
	 p->first <= osdmap->get_epoch()) {
    //go through the list and call the onfinish methods
    // 同一版本的每个回调携带各自保存的结果异步执行。
    for (auto& [c, ec] : p->second) {
      asio::post(service.get_executor(), asio::append(std::move(c), ec));
    }
    // 删除已投递的整组等待者，避免下一张图重复通知。
    p = waiting_for_map.erase(p);
  }

  // 向订阅端报告实际应用到的版本，可能低于消息末版。
  monc->sub_got("osdmap", osdmap->get_epoch());

  // 仍有更高版本的等待者时继续索取映射。
  if (!waiting_for_map.empty()) {
    _maybe_request_map();
  }
}

// 在全局写锁下开启后续映射的新增屏蔽事件收集。
void Objecter::enable_blocklist_events()
{
  unique_lock wl(rwlock);

  blocklist_events_enabled = true;
}

// 独占取走累计事件，与收图时的集合更新互斥。
void Objecter::consume_blocklist_events(std::set<entity_addr_t> *events)
{
  unique_lock wl(rwlock);

  // 空目标可交换集合，非空目标需合并以保留原有事件。
  if (events->empty()) {
    events->swap(blocklist_events);
  } else {
    for (const auto &i : blocklist_events) {
      events->insert(i);
    }
    blocklist_events.clear();
  }
}

// 从增量直接收集新增屏蔽地址，未启用时跳过。
void Objecter::emit_blocklist_events(const OSDMap::Incremental &inc)
{
  if (!blocklist_events_enabled) {
    return;
  }

  for (const auto &i : inc.new_blocklist) {
    blocklist_events.insert(i.first);
  }
}

// 完整图没有增量记录，分别比较单地址和地址范围。
void Objecter::emit_blocklist_events(const OSDMap &old_osd_map,
                                     const OSDMap &new_osd_map)
{
  if (!blocklist_events_enabled) {
    return;
  }

  std::set<entity_addr_t> old_set;
  std::set<entity_addr_t> new_set;
  std::set<entity_addr_t> old_range_set;
  std::set<entity_addr_t> new_range_set;

  old_osd_map.get_blocklist(&old_set, &old_range_set);
  new_osd_map.get_blocklist(&new_set, &new_range_set);

  std::set<entity_addr_t> delta_set;
  // 新集合减去旧集合，只上报新增项。
  std::set_difference(
      new_set.begin(), new_set.end(), old_set.begin(), old_set.end(),
      std::inserter(delta_set, delta_set.begin()));
  // 地址范围另做差集，再与单地址结果合并去重。
  std::set_difference(
      new_range_set.begin(), new_range_set.end(),
      old_range_set.begin(), old_range_set.end(),
      std::inserter(delta_set, delta_set.begin()));
  blocklist_events.insert(delta_set.begin(), delta_set.end());
}

// op pool check

// 监视器返回版本后按事务号重新查找仍在等待的请求。
void Objecter::CB_Op_Map_Latest::operator()(bs::error_code e,
					    version_t latest, version_t)
{
  // 查询暂不可用或被取消时不把返回值用作缺池证据。
  if (e == bs::errc::resource_unavailable_try_again ||
      e == bs::errc::operation_canceled)
    return;

  lgeneric_subdout(objecter->cct, objecter, 10)
    << "op_map_latest r=" << e << " tid=" << tid
    << " latest " << latest << dendl;

  // 独占访问查图索引，与重映射撤销和请求取消互斥。
  unique_lock wl(objecter->rwlock);

  auto iter = objecter->check_latest_map_ops.find(tid);
  // 查询记录已撤销时忽略迟到结果。
  if (iter == objecter->check_latest_map_ops.end()) {
    lgeneric_subdout(objecter->cct, objecter, 10)
      << "op_map_latest op "<< tid << " not found" << dendl;
    return;
  }

  Op *op = iter->second;
  // 从索引取走引用，检查完成后再释放。
  objecter->check_latest_map_ops.erase(iter);

  lgeneric_subdout(objecter->cct, objecter, 20)
    << "op_map_latest op "<< op << dendl;

  // 只在尚无确认界限时采用监视器报告的版本。
  if (op->map_dne_bound == 0)
    op->map_dne_bound = latest;

  // 延迟取得会话锁，仅真正结束请求时才需要改事务表。
  unique_lock sl(op->session->lock, defer_lock);
  objecter->_check_op_pool_dne(op, &sl);

  op->put();
}

// 在同一版图中按名称查池快照，迁移时优先查根池。
int Objecter::pool_snap_by_name(int64_t poolid, const char *snap_name,
				snapid_t *snap) const
{
  // 共享锁覆盖迁移根池选择和快照表扫描，防止跨版本拼接结果。
  shared_lock rl(rwlock);

  int64_t root = osdmap->get_pool_migration_root(poolid);
  if (root >= 0)
    poolid = root;
  auto& pools = osdmap->get_pools();
  auto iter = pools.find(poolid);
  // 池不存在与遍历后未找到名称都返回缺项错误。
  if (iter == pools.end()) {
    return -ENOENT;
  }
  const pg_pool_t& pg_pool = iter->second;
  // 快照表按编号索引，按名查询须逐项比较。
  for (auto p = pg_pool.snaps.begin();
       p != pg_pool.snaps.end();
       ++p) {
    // 名称命中后输出对应编号并停止遍历。
    if (p->second.name == snap_name) {
      *snap = p->first;
      return 0;
    }
  }
  return -ENOENT;
}

// 按快照编号从迁移根池或原池复制快照信息。
int Objecter::pool_snap_get_info(int64_t poolid, snapid_t snap,
				 pool_snap_info_t *info) const
{
  // 在复制快照信息前保持池元数据有效。
  shared_lock rl(rwlock);

  int64_t root = osdmap->get_pool_migration_root(poolid);
  if (root >= 0)
    poolid = root;
  auto& pools = osdmap->get_pools();
  auto iter = pools.find(poolid);
  if (iter == pools.end()) {
    return -ENOENT;
  }
  const pg_pool_t& pg_pool = iter->second;
  // 仅找到池还不够，指定编号也必须仍在快照表中。
  auto p = pg_pool.snaps.find(snap);
  if (p == pg_pool.snaps.end())
    return -ENOENT;
  *info = p->second;

  return 0;
}

// 在映射共享锁下将根池的快照编号追加到调用方列表。
int Objecter::pool_snap_list(int64_t poolid, vector<uint64_t> *snaps)
{
  // 读取整个编号序列期间阻止映射替换快照表。
  shared_lock rl(rwlock);

  int64_t root = osdmap->get_pool_migration_root(poolid);
  if (root >= 0)
    poolid = root;
  const pg_pool_t *pi = osdmap->get_pg_pool(poolid);
  // 缺池返回错误，存在但无快照则循环为空并成功。
  if (!pi)
    return -ENOENT;
  for (auto p = pi->snaps.begin();
       p != pi->snaps.end();
       ++p) {
    snaps->push_back(p->first);
  }
  return 0;
}

// sl may be unlocked.
// 结合曾见池记录和监视器版本区分映射滞后与确定缺池。
void Objecter::_check_op_pool_dne(Op *op, std::unique_lock<std::shared_mutex> *sl)
{
  // rwlock is locked unique

  // 曾经定位成功后又缺失，可直接以本地图版本为确认界限。
  if (op->target.pool_ever_existed) {
    // the pool previously existed and now it does not, which means it
    // was deleted.
    op->map_dne_bound = osdmap->get_epoch();
    ldout(cct, 10) << "check_op_pool_dne tid " << op->tid
		   << " pool previously exists but now does not"
		   << dendl;
  } else {
    ldout(cct, 10) << "check_op_pool_dne tid " << op->tid
		   << " current " << osdmap->get_epoch()
		   << " map_dne_bound " << op->map_dne_bound
		   << dendl;
  }
  // 正值表示已取得判断依据，零值还要异步查询最新版本。
  if (op->map_dne_bound > 0) {
    // 未追上界限时保持请求在途，留给下轮收图检查。
    if (osdmap->get_epoch() >= op->map_dne_bound) {
      // we had a new enough map
      ldout(cct, 10) << "check_op_pool_dne tid " << op->tid
		     << " concluding pool " << op->target.base_pgid.pool()
		     << " dne" << dendl;
      // 取走待完成名额后向调用方报告最终错误。
      if (op->has_completion()) {
	num_in_flight--;
        // If FORCE_OSD is set, the forced OSD doesn't exist in the current map.
        // This may be transient (OSD temporarily down) or permanent (OSD removed).
        // Return -EAGAIN instead of -ENOENT to allow caller to retry.
        // 强制指定节点时整数回调收到可重试的错误，错误码回调仍收到缺池错误。
        int rc = (op->target.flags & CEPH_OSD_FLAG_FORCE_OSD) ? -EAGAIN : -ENOENT;
        op->complete(make_error_code(osdc_errc::pool_dne), rc, service.get_executor());
      }

      // 先撤销查图引用，满足最终回收时的索引约束。
      _op_cancel_map_check(op);
      OSDSession *s = op->session;
      // 有会话绑定才需要调用方提供对应的锁对象。
      if (s) {
	ceph_assert(s != NULL);
	ceph_assert(sl->mutex() == &s->lock);
	// 扫描方可能已持会话锁，版本回调则只提供延迟锁。
	bool session_locked = sl->owns_lock();
	if (!session_locked) {
	  sl->lock();
	}
	// 锁内清除事务号索引，防止正常回复再找到已失败的请求。
	_finish_op(op, 0);
	// 仅释放本函数补取的锁，保留扫描方原有锁状态。
	if (!session_locked) {
	  sl->unlock();
	}
      } else {
	// 已从重发队列摘除且没有会话时直接回收。
	_finish_op(op, 0);	// no session
      }
    }
  } else {
    // 从未确认过该池且没有版本界限，向监视器查询。
    _send_op_map_check(op);
  }
}

// sl may be unlocked.
// 映射显式标记池错误时结束请求，无需等待缺池确认。
void Objecter::_check_op_pool_eio(Op *op, std::unique_lock<std::shared_mutex> *sl)
{
  // rwlock is locked unique

  // we had a new enough map
  ldout(cct, 10) << "check_op_pool_eio tid " << op->tid
		 << " concluding pool " << op->target.base_pgid.pool()
		 << " has eio" << dendl;
  // 只为带完成对象的请求扣减待通知计数。
  if (op->has_completion()) {
    num_in_flight--;
    // 分别向结构化和整数接口传递池错误与输入输出错误。
    op->complete(make_error_code(osdc_errc::pool_eio), -EIO,
		 service.get_executor());
  }

  OSDSession *s = op->session;
  if (s) {
    ceph_assert(s != NULL);
    ceph_assert(sl->mutex() == &s->lock);
    // 按调用方的原持锁状态决定是否需要补锁摘链。
    bool session_locked = sl->owns_lock();
    if (!session_locked) {
      sl->lock();
    }
    // 先从会话摘链再释放请求，避免保留悬空的事务表项。
    _finish_op(op, 0);
    if (!session_locked) {
      sl->unlock();
    }
  } else {
    // 已解绑的请求仍需归还预算和在途名额。
    _finish_op(op, 0);	// no session
  }
}

// 每个事务号最多保留一条最新版本查询。
void Objecter::_send_op_map_check(Op *op)
{
  // rwlock is locked unique
  // ask the monitor
  if (check_latest_map_ops.count(op->tid) == 0) {
    // 查图表持有额外引用，回调只携带事务号。
    op->get();
    check_latest_map_ops[op->tid] = op;
    monc->get_version("osdmap", CB_Op_Map_Latest(this, op->tid));
  }
}

// 解除查询引用并删除索引，使后来返回的版本失去匹配项。
void Objecter::_op_cancel_map_check(Op *op)
{
  // rwlock is locked unique
  auto iter = check_latest_map_ops.find(op->tid);
  // 只有找到查询记录才归还它额外持有的引用。
  if (iter != check_latest_map_ops.end()) {
    Op *op = iter->second;
    op->put();
    check_latest_map_ops.erase(iter);
  }
}

// linger pool check

// 用长驻编号验证版本回调仍有效，再决定是否注销。
void Objecter::CB_Linger_Map_Latest::operator()(bs::error_code e,
						version_t latest,
						version_t)
{
  // 暂时失败或取消不能作为池已删除的判断依据。
  if (e == bs::errc::resource_unavailable_try_again ||
      e == bs::errc::operation_canceled) {
    // ignore callback; we will retry in resend_mon_ops()
    return;
  }

  // 写锁下核对长驻编号，防止注销和版本回调同时取得查询记录。
  unique_lock wl(objecter->rwlock);

  auto iter = objecter->check_latest_map_lingers.find(linger_id);
  // 注册已改投或撤销时丢弃旧查询结果。
  if (iter == objecter->check_latest_map_lingers.end()) {
    return;
  }

  auto op = iter->second;
  objecter->check_latest_map_lingers.erase(iter);

  // 保留已有判断界限，首次查询才写入监视器版本。
  if (op->map_dne_bound == 0)
    op->map_dne_bound = latest;

  bool unregister;
  objecter->_check_linger_pool_dne(op, &unregister);

  // 缺池已经确认时注销，随后释放查询持有的引用。
  if (unregister) {
    objecter->_linger_cancel(op);
  }

  op->put();
}

// 将是否需要注销通过输出参数交给能安全取会话锁的调用方。
void Objecter::_check_linger_pool_dne(LingerOp *op, bool *need_unregister)
{
  // rwlock is locked unique

  *need_unregister = false;

  // 已有重注册代次时按曾经存在处理。
  if (op->register_gen > 0) {
    ldout(cct, 10) << "_check_linger_pool_dne linger_id " << op->linger_id
		   << " pool previously existed but now does not"
		   << dendl;
    op->map_dne_bound = osdmap->get_epoch();
  } else {
    ldout(cct, 10) << "_check_linger_pool_dne linger_id " << op->linger_id
		   << " current " << osdmap->get_epoch()
		   << " map_dne_bound " << op->map_dne_bound
		   << dendl;
  }
  // 没有版本界限时不能仅凭本地缺池结束注册。
  if (op->map_dne_bound > 0) {
    // 本地图达到界限后才在监听锁内取走尚未完成的回调。
    if (osdmap->get_epoch() >= op->map_dne_bound) {
      std::unique_lock wl{op->watch_lock};
      // 注册确认和通知完成各自独立，可能只有其中一项仍在等。
      if (op->on_reg_commit) {
	asio::defer(service.get_executor(),
		    asio::append(std::move(op->on_reg_commit),
				 make_error_code(osdc_errc::pool_dne),
				 cb::list{}));
	op->on_reg_commit = nullptr;
      }
      // 通知等待者同样需要收到缺池错误，不能继续等待远端消息。
      if (op->on_notify_finish) {
	asio::defer(service.get_executor(),
		    asio::append(std::move(op->on_notify_finish),
				 make_error_code(osdc_errc::pool_dne),
				 cb::list{}));
        op->on_notify_finish = nullptr;
      }
      // 两类通知均已移交，允许外层移除长驻状态。
      *need_unregister = true;
    }
  } else {
    // 缺少确认界限时先异步查询版本。
    _send_linger_map_check(op);
  }
}

// 长驻项遇池错误时，这里的两个回调实际都使用缺池错误码。
void Objecter::_check_linger_pool_eio(LingerOp *op)
{
  // rwlock is locked unique

  // 监听锁保护回调移交，防止正常通知同时消费。
  std::unique_lock wl{op->watch_lock};
  // 注册确认尚未交付时将其作为失败投递。
  if (op->on_reg_commit) {
    asio::defer(service.get_executor(),
		asio::append(std::move(op->on_reg_commit),
			     make_error_code(osdc_errc::pool_dne), cb::list{}));
  }
  // 通知结果仍在等待时也需要单独唤醒。
  if (op->on_notify_finish) {
    asio::defer(service.get_executor(),
		asio::append(std::move(op->on_notify_finish),
			     make_error_code(osdc_errc::pool_dne), cb::list{}));
  }
}

// 以稳定的长驻编号去重，注册尝试换号不改变查询键。
void Objecter::_send_linger_map_check(LingerOp *op)
{
  // ask the monitor
  if (check_latest_map_lingers.count(op->linger_id) == 0) {
    // 额外引用由版本回调或撤销路径二者之一释放。
    op->get();
    check_latest_map_lingers[op->linger_id] = op;
    monc->get_version("osdmap", CB_Linger_Map_Latest(this, op->linger_id));
  }
}

// 撤销长驻版本查询，迟到回调查不到编号即退出。
void Objecter::_linger_cancel_map_check(LingerOp *op)
{
  // rwlock is locked unique

  auto iter = check_latest_map_lingers.find(op->linger_id);
  if (iter != check_latest_map_lingers.end()) {
    LingerOp *op = iter->second;
    op->put();
    check_latest_map_lingers.erase(iter);
  }
}

// command pool check

// 命令版本回调按事务号核对是否仍需确认目标状态。
void Objecter::CB_Command_Map_Latest::operator()(bs::error_code e,
						 version_t latest, version_t)
{
  // 取消或暂时不可用的版本查询不能完成命令。
  if (e == bs::errc::resource_unavailable_try_again ||
      e == bs::errc::operation_canceled) {
    // ignore callback; we will retry in resend_mon_ops()
    return;
  }

  // 独占锁保护命令查图表，避免和取消路径重复释放。
  unique_lock wl(objecter->rwlock);

  auto iter = objecter->check_latest_map_commands.find(tid);
  // 目标恢复或命令已结束时忽略迟到回调。
  if (iter == objecter->check_latest_map_commands.end()) {
    return;
  }

  auto c = iter->second;
  objecter->check_latest_map_commands.erase(iter);

  // 只填充尚未建立的版本界限，保留已有确认依据。
  if (c->map_dne_bound == 0)
    c->map_dne_bound = latest;

  // 全局写锁之后再取会话锁，保护命令最终摘链。
  unique_lock sul(c->session->lock);
  objecter->_check_command_map_dne(c);
  sul.unlock();

  // 结束检查后归还独立的查询引用。
  c->put();
}

// 等本地图达到确认界限后返回寻址时保存的具体命令错误。
void Objecter::_check_command_map_dne(CommandOp *c)
{
  // rwlock is locked unique
  // session is locked unique

  ldout(cct, 10) << "_check_command_map_dne tid " << c->tid
		 << " current " << osdmap->get_epoch()
		 << " map_dne_bound " << c->map_dne_bound
		 << dendl;
  if (c->map_dne_bound > 0) {
    // 本地版本尚低时保留命令，等待后续收图重新判断。
    if (osdmap->get_epoch() >= c->map_dne_bound) {
      // 使用此前区分出的缺池、节点不存在或离线原因完成命令。
      _finish_command(c, osdcode(c->map_check_error),
		      std::move(c->map_check_error_str), {});
    }
  } else {
    // 尚未取得界限时才需要查询最新版本。
    _send_command_map_check(c);
  }
}

// 按命令事务号合并重复的版本确认请求。
void Objecter::_send_command_map_check(CommandOp *c)
{
  // rwlock is locked unique
  // session is locked unique

  // ask the monitor
  if (check_latest_map_commands.count(c->tid) == 0) {
    // 查询索引单独持有命令，回调无需捕获裸命令指针。
    c->get();
    check_latest_map_commands[c->tid] = c;
    monc->get_version("osdmap", CB_Command_Map_Latest(this, c->tid));
  }
}

// 命令重发或结束时删除查图记录并归还引用。
void Objecter::_command_cancel_map_check(CommandOp *c)
{
  // rwlock is locked uniqe

  auto iter = check_latest_map_commands.find(c->tid);
  if (iter != check_latest_map_commands.end()) {
    auto c = iter->second;
    c->put();
    check_latest_map_commands.erase(iter);
  }
}


// 在全局锁下按节点取得会话，只有独占持锁者能补建缺项。
/**
 * Look up OSDSession by OSD id.
 *
 * @returns 0 on success, or -EAGAIN if the lock context requires
 * promotion to write.
 */
int Objecter::_get_session(int osd, OSDSession **session,
			   shunique_lock<ceph::shared_mutex>& sul)
{
  ceph_assert(sul && sul.mutex() == &rwlock);

  // 无有效节点时返回常驻暂存会话，无需为此次查找加引用。
  if (osd < 0) {
    *session = homeless_session;
    ldout(cct, 20) << __func__ << " osd=" << osd << " returning homeless"
		   << dendl;
    return 0;
  }

  auto p = osd_sessions.find(osd);
  // 复用现有会话时给调用方单独一份临时引用。
  if (p != osd_sessions.end()) {
    auto s = p->second;
    s->get();
    *session = s;
    ldout(cct, 20) << __func__ << " s=" << s << " osd=" << osd << " "
		   << s->get_nref() << dendl;
    return 0;
  }
  // 共享锁不能改会话表，要求调用方换锁并复核映射。
  if (!sul.owns_lock()) {
    return -EAGAIN;
  }
  // 新会话以节点号入表，主连接使用当前映射公布的地址。
  auto s = new OSDSession(cct, osd, service.get_executor());
  osd_sessions[osd] = s;
  s->con = messenger->connect_to_osd(osdmap->get_addrs(osd));
  // 连接持有会话引用，回复可由接收连接反查事务表。
  s->con->set_priv(RefCountedPtr{s});
  logger->inc(l_osdc_osd_session_open);
  logger->set(l_osdc_osd_sessions, osd_sessions.size());
  // 调用方取得的引用独立于会话表与连接。
  s->get();
  *session = s;
  ldout(cct, 20) << __func__ << " s=" << s << " osd=" << osd << " "
		 << s->get_nref() << dendl;
  return 0;
}

// 仅对真实会话归还查找或绑定取得的引用。
void Objecter::put_session(Objecter::OSDSession *s)
{
  if (s && !s->is_homeless()) {
    ldout(cct, 20) << __func__ << " s=" << s << " osd=" << s->osd << " "
		   << s->get_nref() << dendl;
    s->put();
  }
}

// 真实会话在有请求挂接期间需要额外保持存活。
void Objecter::get_session(Objecter::OSDSession *s)
{
  ceph_assert(s != NULL);

  if (!s->is_homeless()) {
    ldout(cct, 20) << __func__ << " s=" << s << " osd=" << s->osd << " "
		   << s->get_nref() << dendl;
    s->get();
  }
}

// 保留会话中的事务表，替换主连接并推进连接代次。
void Objecter::_reopen_session(OSDSession *s)
{
  // rwlock is locked unique
  // s->lock is locked

  auto addrs = osdmap->get_addrs(s->osd);
  ldout(cct, 10) << "reopen_session osd." << s->osd << " session, addr now "
		 << addrs << dendl;
  if (s->con) {
    // 先切断旧连接的反查入口，再通知消息层关闭。
    s->con->set_priv(NULL);
    s->con->mark_down();
    logger->inc(l_osdc_osd_session_close);
  }
  // 旧核连接和路由也依赖旧会话连接状态，一并清除。
  _close_core_cons(s);
  s->con = messenger->connect_to_osd(addrs);
  // 新连接重新关联原会话，后续发送记录新的代次。
  s->con->set_priv(RefCountedPtr{s});
  s->incarnation++;
  logger->inc(l_osdc_osd_session_open);
}

// 关闭失效会话时保留未完成请求，等待新图重新分配。
void Objecter::close_session(OSDSession *s)
{
  // rwlock is locked unique

  ldout(cct, 10) << "close_session for osd." << s->osd << dendl;
  if (s->con) {
    // 先断开主连接到会话的反向引用。
    s->con->set_priv(NULL);
    s->con->mark_down();
    logger->inc(l_osdc_osd_session_close);
  }
  // 在会话写锁下撤销核连接并取走三类待处理项。
  unique_lock sl(s->lock);
  // 会话关闭时撤销全部核路由，剩余操作随后统一转入暂存区。
  _close_core_cons(s);

  std::list<LingerOp*> homeless_lingers;
  std::list<CommandOp*> homeless_commands;
  std::list<Op*> homeless_ops;

  // 长驻注册先移入临时列表，摘链会清除旧核归属。
  while (!s->linger_ops.empty()) {
    auto i = s->linger_ops.begin();
    ldout(cct, 10) << " linger_op " << i->first << dendl;
    homeless_lingers.push_back(i->second);
    _session_linger_op_remove(s, i->second);
  }

  // 普通事务只解除路由和会话绑定，保留编号与完成对象。
  while (!s->ops.empty()) {
    auto i = s->ops.begin();
    ldout(cct, 10) << " op " << i->first << dendl;
    homeless_ops.push_back(i->second);
    _session_op_remove(s, i->second);
  }

  // 命令单独迁出，避免与普通事务表混用。
  while (!s->command_ops.empty()) {
    auto i = s->command_ops.begin();
    ldout(cct, 10) << " command_op " << i->first << dendl;
    homeless_commands.push_back(i->second);
    _session_command_op_remove(s, i->second);
  }

  // 从全局表删除后先解会话锁，再归还表持有的引用。
  osd_sessions.erase(s->osd);
  sl.unlock();
  put_session(s);

  // Assign any leftover ops to the homeless session
  {
    // 放开旧会话后再锁暂存会话，分批恢复各自索引。
    unique_lock hsl(homeless_session->lock);
    // 先恢复长驻项的稳定编号，下一次重注册仍能找到它。
    for (auto i = homeless_lingers.begin();
	 i != homeless_lingers.end(); ++i) {
      _session_linger_op_assign(homeless_session, *i);
    }
    // 暂存普通请求仍按原编号可查，便于后续重映射或取消。
    for (auto i = homeless_ops.begin();
	 i != homeless_ops.end(); ++i) {
      _session_op_assign(homeless_session, *i);
    }
    // 命令等待下一轮按节点或分组重新定位。
    for (auto i = homeless_commands.begin();
	 i != homeless_commands.end(); ++i) {
      _session_command_op_assign(homeless_session, *i);
    }
  }

  logger->set(l_osdc_osd_sessions, osd_sessions.size());
}

// 重置整条会话的核路由并关闭返回的所有专用连接。
void Objecter::_close_core_cons(OSDSession *s)
{
  // s->lock is locked
  // (the ops, and the held ones, are resent, or moved to the homeless
  // session, by our caller, along with all of the session's ops)
  auto reset = s->core_routes.reset_session();
  // 逐条清除连接私有引用，旧回复将失去会话入口。
  for (auto& [core, con] : reset.cons) {
    ldout(cct, 10) << fmt::format(
      "{} osd.{} core {} {}",
      __func__, s->osd, core, fmt::ptr(con.get())) << dendl;
    con->set_priv(nullptr);
    con->mark_down();
  }
  logger->dec(l_osdc_core_cons, reset.cons.size());
  // the OSD drops what it still had of these connections
  logger->inc(l_osdc_op_unanswered_reset, reset.forgotten.size());
}

// 单条核连接失效时只重驱受影响的事务，并收集待重注册项。
bool Objecter::_drop_core_con(OSDSession *s,
                              const ConnectionRef& con,
                              osdc::core_route::drop_why_t why,
                              map<uint64_t, LingerOp *>& lresend)
{
  // rwlock is locked unique
  // s->lock is locked
  using osdc::core_route::drop_why_t;

  // the PGs routed via that core fall back to the main connection. The
  // hints to that core are forgotten, so that the next one reconnects
  // (unless the host is blocked: see connect_timeout).
  // TODO: back off reconnecting to a core whose connection keeps resetting
  // after having connected
  // 按失效原因移除路由，建连超时还会影响同主机后续尝试。
  auto dropped = s->core_routes.drop_core_con(
    con, why, ceph::coarse_mono_clock::now(), core_host_blocks);
  // 连接已不归此路由表管理时无需重复关闭。
  if (!dropped) {
    // reset, replaced or connected meanwhile
    return false;
  }
  const auto core = dropped->core;
  switch (why) {
  case drop_why_t::reset:
    ldout(cct, 1) << fmt::format(
      "{} osd.{} core {} {}: reset",
      __func__, s->osd, core, fmt::ptr(con.get())) << dendl;
    break;
  case drop_why_t::unresponsive:
    ldout(cct, 1) << fmt::format(
      "{} osd.{} core {} {}: laggy ops, and no answer to a keepalive within "
      "{}s: giving up on it",
      __func__, s->osd, core, fmt::ptr(con.get()),
      cct->_conf->objecter_timeout) << dendl;
    logger->inc(l_osdc_core_con_dead);
    break;
  case drop_why_t::connect_timeout:
    // no op was routed to it: there is nothing to resend
    ldout(cct, 1) << fmt::format(
      "{} osd.{} core {} {}: not connected after {}s; not connecting to the "
      "cores of {} for {}",
      __func__, s->osd, core, fmt::ptr(con.get()),
      cct->_conf->ms_connection_ready_timeout, con->get_peer_addrs(),
      fmt::streamed(dropped->blocked_for)) << dendl;
    logger->inc(l_osdc_core_con_timeout);
    break;
  case drop_why_t::unused:
    ldout(cct, 10) << fmt::format(
      "{} osd.{} core {} {}: unused",
      __func__, s->osd, core, fmt::ptr(con.get())) << dendl;
    break;
  }
  // 解除反向引用后关闭连接，避免旧连接继续匹配该会话。
  dropped->con->set_priv(nullptr);
  dropped->con->mark_down();
  logger->dec(l_osdc_core_cons);
  logger->inc(why == drop_why_t::unused ?
              l_osdc_core_con_close : l_osdc_core_con_reset);
  // the canceled ops sent on that connection will not be answered
  logger->inc(l_osdc_op_unanswered_reset, dropped->forgotten.size());

  // as in _kick_requests(), for the ops sent on that connection (no
  // longer accounted for as in flight). All of a PG's ops in flight were
  // sent on the same connection, so resending them in tid order (and
  // before any new op) keeps them in order. The ops of the holds that
  // ended are sent along.
  std::set<uint64_t> released;
  // 记下此次解除的等待序号，区分同一会话中其他分组的等待。
  for (const auto& [pgid, seq] : dropped->released_holds) {
    released.insert(seq);
  }
  map<ceph_tid_t, Op*> resend;
  // 遍历前先准备按事务号排序的重发表，取消子操作可能擦除当前项。
  for (auto p = s->ops.begin(); p != s->ops.end();) {
    Op *op = p->second;
    ++p;
    const auto& route = op->core_route;
    // 正在等待切换的请求按等待序号筛选，尚无本次发送可供匹配。
    if (route.hold_seq) {
      // not sent yet, so even if !should_resend. If paused, to be sent
      // when unpaused
      // 仅唤醒本轮解除且未被映射暂停的请求。
      if (released.contains(route.hold_seq) && !op->target.paused) {
        resend[op->tid] = op;
      }
      continue;
    }
    // 其他核上的在途请求继续等待原连接回复。
    if (route.core != core) {
      continue;
    }
    // 可重发的普通请求沿用原编号，暂停项留给后续映射。
    if (op->should_resend) {
      // 已暂停的普通请求等待后续图更新，不随故障立即发送。
      if (!op->target.paused) {
        resend[op->tid] = op;
      }
      // (else to be sent when unpaused)
    } else {
      // 长驻请求的临时操作由注册层重建，先撤销查图和旧操作。
      _op_cancel_map_check(op);
      _cancel_linger_op(op);
    }
  }

  logger->inc(l_osdc_op_resend, resend.size());
  // 按编号依次重走发送检查，让路由层选择剩余连接。
  for (auto& [tid, op] : resend) {
    _send_op(op);
  }

  // the OSD drops the watches (notifies) registered on that connection,
  // wherever their PGs' ops go now
  // 收集注册在失效连接上的长驻项，交给外层重新注册。
  _lingers_registered_on(s, core, lresend);
  return true;
}

// 为一次发送选择连接，空引用表示请求已进入切换等待。
ConnectionRef Objecter::_op_route_or_hold(Op *op)
{
  // rwlock is locked
  // op->session->lock is locked
  auto s = op->session;
  // 从未使用核提示时直接使用主连接。
  if (!core_hints_used || s->osd < 0) {
    ceph_assert(s->con);
    return s->con;
  }

  using what_t = osdc::core_route::routing_t::what_t;
  const auto& pgid = op->target.actual_pgid;
  const auto now = ceph::coarse_mono_clock::now();
  // 按实际分片查询路由，同时登记本次尝试的核或等待序号。
  const auto out = s->core_routes.route_or_hold(pgid, op->core_route, now,
                                                core_cfg);
  // 记录本次决策中不再等待的已取消事务。
  _note_forgotten(s, out.forgotten);
  switch (out.what) {
  case what_t::held:
    // 只有开始一轮等待的请求负责安排超时，后续请求共享该轮次。
    if (out.hold_started) {
      // to end the hold if it does not drain in time. Not canceled if it
      // does: see core_route::pg_route_t::holding
      // 定时器保存节点、分片和序号，触发时重新查会话。
      timer.add_event(
        core_cfg.max_hold,
        [this, osd = s->osd, pgid, seq = out.hold_seq] {
          core_switch_hold_expired(osd, pgid, seq);
        });
      logger->inc(l_osdc_core_switch_hold);
      const auto& route = *s->core_routes.route_of(pgid);
      ldout(cct, 5) << fmt::format(
        "{} osd.{} pg {}: due to switch to core {} for {}, holding its ops "
        "until {} ops in flight and {} canceled ones are answered (hold {})",
        __func__, s->osd, pgid,
        route.hinted_core ? std::to_string(*route.hinted_core) : "none",
        fmt::streamed(now - *route.switch_pending_since), route.in_flight,
        route.unanswered, out.hold_seq) << dendl;
    }
    ldout(cct, 20) << fmt::format(
      "{} holding tid {} of {} on osd.{}",
      __func__, op->tid, pgid, s->osd) << dendl;
    logger->inc(l_osdc_op_switch_held);
    // 暂缓期间不构造消息，也不消耗新的尝试号。
    return nullptr;
  case what_t::stayed:
    break;
  // 路由已切换，本次发送可采用新选择。
  case what_t::switched:
    ldout(cct, 15) << fmt::format(
      "{} osd.{} pg {}: switched to core {}",
      __func__, s->osd, pgid,
      out.desired ? std::to_string(*out.desired) : "none") << dendl;
    if (out.switch_delay) {
      logger->tinc_with_max(l_osdc_core_switch_delay, *out.switch_delay);
      logger->hinc(l_osdc_core_switch_delay_histogram,
                   std::chrono::nanoseconds(*out.switch_delay).count(),
                   out.switch_holds);
    }
    logger->inc(l_osdc_core_route_switch);
    break;
  // 切换尚未完成时本次仍能沿当前连接发出。
  case what_t::pending:
    if (out.pending_started) {
      const auto& route = *s->core_routes.route_of(pgid);
      ldout(cct, 15) << fmt::format(
        "{} osd.{} pg {}: to switch to core {} once {} ops in flight (this "
        "one included) and {} canceled ones are answered",
        __func__, s->osd, pgid,
        out.desired ? std::to_string(*out.desired) : "none", route.in_flight,
        route.unanswered) << dendl;
    }
    logger->inc(l_osdc_op_send_switch_pending);
    if (out.pending_unanswered) {
      logger->inc(l_osdc_op_send_switch_unanswered);
      if (out.first_delayed_by_unanswered) {
        logger->inc(l_osdc_core_switch_delayed_unanswered);
      }
    }
    break;
  }

  // 注册操作需要记下实际使用的核，以便连接失效后找回长驻项。
  if (op->registers_linger) {
    // a watch (notify) registration: the OSD ties it to this connection
    // 注册可能已经撤销，仅更新仍在会话索引中的项。
    if (auto l = s->linger_ops.find(op->registers_linger);
        l != s->linger_ops.end()) {
      l->second->registered_core = out.core;
    }
  }
  // 有专用连接就采用它，否则回到会话主连接。
  if (out.con) {
    logger->inc(l_osdc_op_send_core);
    return out.con;
  }
  ceph_assert(s->con);
  return s->con;
}

// 撤销旧尝试占用的路由状态，供摘链或在原会话内重发。
void Objecter::_op_retire(Op *op)
{
  // op->session->lock is locked
  op->session->core_routes.retire_op(op->core_route);
}

// 本地取消后仍可能收到远端答复，交由路由表决定是否继续等它。
void Objecter::_op_retire_canceled(Op *op)
{
  // op->session->lock is locked
  auto s = op->session;
  const auto awaited = s->core_routes.retire_canceled_op(
    op->tid, op->core_route, ceph::coarse_mono_clock::now());
  // 没有需要等待的发送记录时跳过未答复记账。
  if (!awaited) {
    // never sent, or the connection it was sent on is gone
    return;
  }
  ldout(cct, 10) << fmt::format(
    "{} osd.{} pg {} tid {} on core {}",
    __func__, s->osd, awaited->pgid, op->tid,
    awaited->core ? std::to_string(*awaited->core) : "none") << dendl;
  logger->inc(l_osdc_op_unanswered);
}

// 对已无活动请求的事务号尝试解除取消后遗留的等待。
void Objecter::_op_answered_late(OSDSession *s, ceph_tid_t tid)
{
  // s->lock is locked
  // 只有命中取消记录才影响切换等待，不会再次调用用户回调。
  if (auto pgid = s->core_routes.canceled_op_answered(tid); pgid) {
    ldout(cct, 10) << fmt::format(
      "{} osd.{} pg {} tid {}", __func__, s->osd, *pgid, tid) << dendl;
    logger->inc(l_osdc_op_unanswered_answered);
  }
}

void Objecter::_note_forgotten(OSDSession *s,
                               const osdc::core_route::forgotten_t& forgotten)
{
  if (forgotten.empty()) {
    return;
  }
  for (const auto& [tid, pgid] : forgotten) {
    ldout(cct, 5) << fmt::format(
      "{} osd.{} pg {} tid {}: no answer, giving up on it",
      __func__, s->osd, pgid, tid) << dendl;
  }
  logger->inc(l_osdc_op_unanswered_forgotten, forgotten.size());
}

// 等待结束后重新投递仍属于这一轮的请求。
void Objecter::_send_held_ops(OSDSession *s,
                              const osdc::core_route::hold_end_t& ended)
{
  // rwlock is locked
  // s->lock is locked
  const auto& pgid = ended.pgid;
  logger->tinc_with_max(l_osdc_core_switch_hold_time, ended.held_for);
  // 正常排空和超时结束均能放行，超时并不表示已完成切换。
  if (ended.drained) {
    ldout(cct, 10) << fmt::format(
      "{} osd.{} pg {}: drained after {} (hold {})",
      __func__, s->osd, pgid, fmt::streamed(ended.held_for),
      ended.hold_seq) << dendl;
  } else {
    // the held ops go on the current connection
    const auto& route = *s->core_routes.route_of(pgid);
    logger->inc(l_osdc_core_switch_hold_expired);
    if (route.in_flight == 0) {
      logger->inc(l_osdc_core_switch_hold_expired_unanswered);
    }
    ldout(cct, 1) << fmt::format(
      "{} osd.{} pg {}: not drained after {}, {} ops in flight and {} "
      "canceled ones still unanswered; not switching to core {} (hold {})",
      __func__, s->osd, pgid, fmt::streamed(ended.held_for), route.in_flight,
      route.unanswered,
      route.hinted_core ? std::to_string(*route.hinted_core) : "none",
      ended.hold_seq) << dendl;
  }

  // in tid order. If drained, the first one switches the PG's route. A
  // paused one is no longer held: it is sent when unpaused
  std::vector<Op*> held;
  // 从当前事务表重新收集，等待期间被取消或迁出的请求已不在其中。
  for (auto& [tid, op] : s->ops) {
    // 同一轮次还需排除已因映射暂停的项。
    if (op->core_route.hold_seq == ended.hold_seq && !op->target.paused) {
      held.push_back(op);
    }
  }
  ldout(cct, 10) << fmt::format(
    "{} osd.{} pg {}: sending {} held ops",
    __func__, s->osd, pgid, held.size()) << dendl;
  // 逐项重新检查退避和路由，不能直接复用旧连接。
  for (auto op : held) {
    _send_op(op);
  }
}

// 持会话锁取出已排空的等待轮次并逐轮恢复发送。
void Objecter::_release_drained_holds(OSDSession *s)
{
  // rwlock is locked
  // s->lock is locked
  // 一次取出当前满足排空条件的轮次，逐轮按原序号筛选事务。
  for (const auto& ended : s->core_routes.release_drained_holds(
         ceph::coarse_mono_clock::now())) {
    _send_held_ops(s, ended);
  }
}

// 回复路径退出原锁域后重新按全局锁、会话锁的顺序检查等待。
void Objecter::release_drained_holds(OSDSession *s)
{
  // 没有已排空轮次时避免为每条回复重新取锁。
  if (!s->core_routes.has_drained_holds()) {
    return;
  }
  shared_lock rl(rwlock);
  // 停机后不再从旧会话发出请求。
  if (!initialized) {
    return;
  }
  // 获取会话写锁后由路由表重新取出可释放的轮次。
  unique_lock sl(s->lock);
  _release_drained_holds(s);
}

// 切换等待到期时按原轮次查找，防止旧定时器误放行新请求。
void Objecter::core_switch_hold_expired(int osd, spg_t pgid, uint64_t hold_seq)
{
  shared_lock rl(rwlock);
  // 定时器可能晚于关停标记到达，此时不再访问会话表。
  if (!initialized) {
    return;
  }
  auto si = osd_sessions.find(osd);
  // 节点会话已关闭时该轮等待已随路由销毁。
  if (si == osd_sessions.end()) {
    return;
  }
  auto s = si->second;
  // 在会话写锁内核对分片和序号，和正常排空路径互斥。
  unique_lock sl(s->lock);
  const auto ended = s->core_routes.expire_hold(
    pgid, hold_seq, ceph::coarse_mono_clock::now(), core_cfg);
  // 已提前结束的轮次无需再次发送。
  if (!ended) {
    // the hold has ended already
    return;
  }
  // 超时可能同时放弃部分旧答复，先记录再恢复发送。
  _note_forgotten(s, ended->forgotten);
  // 只恢复本轮未暂停项，实际连接仍由发送路径决定。
  _send_held_ops(s, *ended);
}

// 接收有效回复附带的核提示，更新对应分片的候选连接。
void Objecter::_session_apply_core_hint(OSDSession *s,
                                        const spg_t& pgid,
                                        const osd_core_hint_t& hint)
{
  // rwlock is locked
  // s->lock is locked
  using what_t = osdc::core_route::hint_followed_t::what_t;
  const auto out = s->core_routes.follow_hint(
    pgid, hint, s->con, ceph::coarse_mono_clock::now(), core_host_blocks,
    // 由路由表按需调用建连函数，新连接也要能反查原会话。
    [this, s](const entity_addr_t& addr) {
      auto con = messenger->connect_to_osd(entity_addrvec_t(addr));
      // 只有建连返回有效对象才建立会话反向引用。
      if (con) {
        con->set_priv(RefCountedPtr{s});
      }
      return con;
    },
    // the session's ops, accounted for when the session's first hint
    // activates it
    [s](const osdc::core_route::op_visitor_t& visit) {
      // 逐项提供现有请求的分片与路由状态，供路由表建立跟踪。
      for (auto& [tid, op] : s->ops) {
        visit(op->target.actual_pgid, op->core_route);
      }
    },
    core_cfg);
  switch (out.what) {
  case what_t::unchanged:
    // the common case
    return;
  // 主机处于暂避期时不继续尝试专用连接。
  case what_t::blocked:
    ldout(cct, 20) << fmt::format(
      "{} osd.{} pg {}: not following hint {}: connecting to its host is "
      "blocked",
      __func__, s->osd, pgid, hint) << dendl;
    logger->inc(l_osdc_core_hint_blocked);
    return;
  // 无法从提示构成独立可用地址时保留原路由。
  case what_t::invalid:
    ldout(cct, 1) << fmt::format(
      "{} osd.{} pg {}: ignoring hint {}: no port (or the main "
      "connection's), or no msgr2 address in {}",
      __func__, s->osd, pgid, hint,
      s->con ? s->con->get_peer_addrs() : entity_addrvec_t{}) << dendl;
    return;
  // 达到连接上限时放弃新增连接。
  case what_t::too_many_cores:
    ldout(cct, 5) << fmt::format(
      "{} osd.{} pg {}: not following hint {}: {} core connections already "
      "(objecter_osd_core_max_connections)",
      __func__, s->osd, pgid, hint, s->core_routes.num_core_cons()) << dendl;
    logger->inc(l_osdc_core_hint_over_limit);
    return;
  // 建连失败仅忽略这次提示，不改变当前回复结果。
  case what_t::connect_failed:
    ldout(cct, 1) << fmt::format(
      "{} osd.{} pg {}: not following hint {}: could not connect to {}",
      __func__, s->osd, pgid, hint, out.addr) << dendl;
    return;
  case what_t::changed:
    break;
  }

  ldout(cct, 15) << fmt::format(
    "{} osd.{} pg {}: core {} (was {})",
    __func__, s->osd, pgid, hint.core,
    out.prev_core ? std::to_string(*out.prev_core) : "none") << dendl;
  logger->inc(l_osdc_core_hint_change);
  if (out.opened) {
    // not routed to until connected (see ms_handle_connect())
    ldout(cct, 10) << fmt::format(
      "{} osd.{} core {}: connecting to {} {}",
      __func__, s->osd, hint.core, out.addr,
      fmt::ptr(out.opened.get())) << dendl;
    logger->inc(l_osdc_core_cons);
    logger->inc(l_osdc_core_con_open);
  }
}

// 同步等待本地映射至少达到指定版本。
void Objecter::wait_for_osd_map(epoch_t e)
{
  unique_lock l(rwlock);
  // 已达到目标就直接返回，不额外建立等待项。
  if (osdmap->get_epoch() >= e) {
    l.unlock();
    return;
  }

  ca::waiter<bs::error_code> w;
  // 等待期间保持执行器有未完成工作。
  auto ex = boost::asio::prefer(
    service.get_executor(),
    boost::asio::execution::outstanding_work.tracked);
  // 检查版本和插入等待表共用全局写锁，避免错过中间到达的图。
  waiting_for_map[e].emplace_back(asio::bind_executor(
				    service.get_executor(),
				    w.ref()),
				  bs::error_code{});
  // 阻塞前放锁，让收图路径能推进版本并投递唤醒。
  l.unlock();
  w.wait();
}

// 将监视器返回的最新版本转换成本地映射可见性条件。
void Objecter::_get_latest_version(epoch_t oldest, epoch_t newest,
				   OpCompletion fin,
				   std::unique_lock<ceph::shared_mutex>&& l)
{
  ceph_assert(fin);
  // 已追上时先释放写锁，再异步交付成功。
  if (osdmap->get_epoch() >= newest) {
    ldout(cct, 10) << __func__ << " latest " << newest << ", have it" << dendl;
    l.unlock();
    asio::defer(service.get_executor(),
		asio::append(std::move(fin), bs::error_code{}));
  } else {
    ldout(cct, 10) << __func__ << " latest " << newest << ", waiting" << dendl;
    // 尚未追上则移交完成对象，等本地应用到目标版本。
    _wait_for_new_map(std::move(fin), newest, bs::error_code{});
    l.unlock();
  }
}

// 对外提供持共享锁的订阅入口，稳定当前映射。
void Objecter::maybe_request_map()
{
  shared_lock rl(rwlock);
  _maybe_request_map();
}

// 依据全局暂停状态选择持续订阅或一次性索取。
void Objecter::_maybe_request_map()
{
  // rwlock is locked
  int flag = 0;
  // 全局满载或读写暂停时持续收图，单个池满载本身不会触发持续订阅。
  if (_osdmap_full_flag()
      || osdmap->test_flag(CEPH_OSDMAP_PAUSERD)
      || osdmap->test_flag(CEPH_OSDMAP_PAUSEWR)) {
    ldout(cct, 10) << "_maybe_request_map subscribing (continuous) to next "
      "osd map (FULL flag is set)" << dendl;
  } else {
    ldout(cct, 10)
      << "_maybe_request_map subscribing (onetime) to next osd map" << dendl;
    flag = CEPH_SUBSCRIBE_ONETIME;
  }
  // 保存单调时钟时间，巡检据此判断是否需要重新订阅。
  last_osdmap_request_time = ceph::coarse_mono_clock::now();
  // 有基线从下一版开始，无基线以零请求初始映射。
  epoch_t epoch = osdmap->get_epoch() ? osdmap->get_epoch()+1 : 0;
  // 只有订阅需求发生变化时才通知监视器更新。
  if (monc->sub_want("osdmap", epoch, flag)) {
    monc->renew_subs();
  }
}

// 将回调和原业务结果一起挂到指定版本，满足后原样交付。
void Objecter::_wait_for_new_map(OpCompletion c, epoch_t epoch,
				 bs::error_code ec)
{
  // rwlock is locked unique
  waiting_for_map[epoch].emplace_back(std::move(c), ec);
  // 先登记后请求，确保新图到达时能找到等待者。
  _maybe_request_map();
}


// 在共享锁下判断本地版本是否已经越过调用方要求的下界。
/**
 * Use this together with wait_for_map: this is a pre-check to avoid
 * allocating a Context for wait_for_map if we can see that we
 * definitely already have the epoch.
 *
 * This does *not* replace the need to handle the return value of
 * wait_for_map: just because we don't have it in this pre-check
 * doesn't mean we won't have it when calling back into wait_for_map,
 * since the objecter lock is dropped in between.
 */
bool Objecter::have_map(const epoch_t epoch)
{
  shared_lock rl(rwlock);
  if (osdmap->get_epoch() >= epoch) {
    return true;
  } else {
    return false;
  }
}

// 会话重连后清空旧退避，按请求类型恢复发送。
void Objecter::_kick_requests(OSDSession *session,
			      map<uint64_t, LingerOp *>& lresend)
{
  // rwlock is locked unique

  // clear backoffs
  // 退避区间和编号反查表必须同步清除。
  session->backoffs.clear();
  session->backoffs_by_id.clear();

  // resend ops
  map<ceph_tid_t,Op*> resend;  // resend in tid order
  // 先遍历收集，取消长驻子操作可能擦除当前迭代项。
  for (auto p = session->ops.begin(); p != session->ops.end();) {
    Op *op = p->second;
    ++p;
    // 可独立重发的操作与由长驻状态重建的操作分别处理。
    if (op->should_resend) {
      // 暂停项仍留在会话表，等待映射放行。
      if (!op->target.paused)
	resend[op->tid] = op;
    } else {
      // 旧注册尝试由长驻项重建，先撤销查图再静默回收。
      _op_cancel_map_check(op);
      _cancel_linger_op(op);
    }
  }

  logger->inc(l_osdc_op_resend, resend.size());
  // 普通事务按原编号从小到大重发。
  while (!resend.empty()) {
    _send_op(resend.begin()->second);
    resend.erase(resend.begin());
  }

  // resend lingers
  logger->inc(l_osdc_linger_resend, session->linger_ops.size());
  // 长驻项留给外层解开会话锁后重新注册。
  for (auto j = session->linger_ops.begin();
       j != session->linger_ops.end(); ++j) {
    LingerOp *op = j->second;
    // 临时引用保证离开会话遍历后注册对象仍有效。
    op->get();
    ceph_assert(lresend.count(j->first) == 0);
    lresend[j->first] = op;
  }

  // resend commands
  logger->inc(l_osdc_command_resend, session->command_ops.size());
  map<uint64_t,CommandOp*> cresend;  // resend in order
  // 命令单独按编号收集，和普通请求使用不同消息。
  for (auto k = session->command_ops.begin();
       k != session->command_ops.end(); ++k) {
    cresend[k->first] = k->second;
  }
  while (!cresend.empty()) {
    // 每次发送最小的剩余命令号，直到临时表清空。
    _send_command(cresend.begin()->second);
    cresend.erase(cresend.begin());
  }
}

// 在全局独占锁下逐项重建注册，完成后归还锁的所有权。
void Objecter::_linger_ops_resend(map<uint64_t, LingerOp *>& lresend,
				  unique_lock<ceph::shared_mutex>& ul)
{
  ceph_assert(ul.owns_lock());
  // 把调用方的独占锁移入提交接口接受的锁类型，全程沿用同一把锁。
  shunique_lock sul(std::move(ul));
  while (!lresend.empty()) {
    LingerOp *op = lresend.begin()->second;
    // 已取消的注册只释放暂存引用，不能重新激活。
    if (!op->canceled) {
      _send_linger(op, sul);
    }
    // 无论是否发送都归还收集时取得的引用。
    op->put();
    lresend.erase(lresend.begin());
  }
  ul = sul.release_to_unique();
}

// 安排唯一的首个巡检事件，间隔由秒级配置换算。
void Objecter::start_tick()
{
  ceph_assert(tick_event == 0);
  tick_event =
    timer.add_event(ceph::make_timespan(cct->_conf->objecter_tick_interval),
		    &Objecter::tick, this);
}

// 周期检查滞留请求、监听有效性、订阅进度和核连接健康。
void Objecter::tick()
{
  // 共享锁稳定巡检期间的会话地址，修改路由前还会按需换锁。
  shared_lock rl(rwlock);

  ldout(cct, 10) << "tick" << dendl;

  // we are only called by C_Tick
  // 当前事件已进入执行，清除旧句柄以区分尚未触发的定时器。
  tick_event = 0;

  // 停机后退出且不再续排。
  if (!initialized) {
    // we raced with shutdown
    ldout(cct, 10) << __func__ << " raced with shutdown" << dendl;
    return;
  }

  // 按会话去重，同一节点多个慢请求只需一次主连接探测。
  set<OSDSession*> toping;
  using osdc::core_route::drop_why_t;
  // core connections with laggy ops, to probe with a keepalive (see
  // SessionRoutes::periodic_timeouts_check())
  std::vector<ConnectionRef> toprobe_core_cons;
  // main connections to keep alive (see main_keepalive_interval)
  std::vector<ConnectionRef> keepalive_main_cons;
  // core connections to give up on: not answering a probe, or not
  // connected in time: (osd, connection, why)
  // 保存待放弃连接及原因，等换成全局写锁后再处理。
  std::vector<std::tuple<int, ConnectionRef, drop_why_t>> giveup_core_cons;
  // unused core connections with watches still registered on them, with
  // objecter_use_osd_core_hints off: (osd, core)
  std::vector<std::pair<int, uint32_t>> rewatch_cores;
  const auto now = ceph::coarse_mono_clock::now();
  const auto probe_now = ceph_clock_now();

  // look for laggy requests
  auto cutoff = now;
  // 以单调时钟减去滞留阈值，命中只触发探测而非直接取消。
  cutoff -= ceph::make_timespan(cct->_conf->objecter_timeout);  // timeout

  unsigned laggy_ops = 0;
  // see objecter_use_osd_core_hints
  uint64_t pgs_switch_pending = 0;
  uint64_t pgs_holding = 0;

  // 在全局共享锁保护下遍历现有节点会话。
  for (auto siter = osd_sessions.begin();
       siter != osd_sessions.end(); ++siter) {
    auto s = siter->second;
    // 锁住单个会话，稳定事务表及对应的核路由记录。
    scoped_lock l(s->lock);
    bool found = false;
    // the cores whose connections carry laggy ops
    std::set<uint32_t> laggy_cores;
    // 扫描该节点的全部普通事务，多个超时项可能指向同一核。
    for (auto p = s->ops.begin(); p != s->ops.end(); ++p) {
      auto op = p->second;
      ceph_assert(op->session);
      // 按最近发送时间判断滞留，记录需要探测的会话。
      if (op->stamp < cutoff) {
	ldout(cct, 2) << " tid " << p->first << " on osd." << op->session->osd
		      << " is laggy" << dendl;
	found = true;
	++laggy_ops;
        // 仅将仍在该核上等待回复的请求计入对应连接的探测依据。
        if (op->core_route.core &&
            s->core_routes.is_in_flight(op->core_route)) {
          laggy_cores.insert(*op->core_route.core);
        }
      }
    }
    if (core_hints_used) {
      // 核路由表分别检查建连期限、存活应答和取消遗留记录。
      auto checked = s->core_routes.periodic_timeouts_check(
        now, probe_now, laggy_cores, core_cfg);
      _note_forgotten(s, checked.forgotten);
      // with its PGs on core connections, the main connection may carry
      // nothing: keep it from faulting on its idle timeout
      // (ms_connection_idle_timeout), which would reset the whole session,
      // core connections included (see _reopen_session())
      // 有专用连接分流且达到正保活间隔时，主连接也要主动保活。
      if (s->con && s->core_routes.num_core_cons() > 0 &&
          main_keepalive_interval > ceph::timespan::zero() &&
          now - s->last_main_keepalive >= main_keepalive_interval) {
        s->last_main_keepalive = now;
        keepalive_main_cons.push_back(s->con);
      }
      pgs_holding += checked.pgs_holding;
      pgs_switch_pending += checked.pgs_switch_pending;
      toprobe_core_cons.insert(toprobe_core_cons.end(),
                               checked.to_probe.begin(),
                               checked.to_probe.end());
      // 已连接但探测无响应与一直未建连分别记录，后续暂避策略不同。
      for (auto& [core, con] : checked.unresponsive) {
        giveup_core_cons.emplace_back(s->osd, std::move(con),
                                      drop_why_t::unresponsive);
      }
      // 建连期限耗尽单独归类，后续会影响到同主机的连接策略。
      for (auto& [core, con] : checked.connect_timed_out) {
        giveup_core_cons.emplace_back(s->osd, std::move(con),
                                      drop_why_t::connect_timeout);
      }
      // 空闲核连接可先在会话锁内关闭，受影响的监听稍后重注册。
      if (!checked.unused.empty()) {
        _close_unused_core_cons(s, checked.unused, rewatch_cores);
      }
    }
    // a fallback: holds drain mostly on replies (handle_osd_op_reply())
    // 本轮清理可能使切换条件满足，立即检查暂存请求。
    _release_drained_holds(s);
    // 逐一核实长驻注册，只有符合条件的监听会额外发探测操作。
    for (auto p = s->linger_ops.begin();
	p != s->linger_ops.end();
	++p) {
      auto op = p->second;
      // 在会话锁内再取监听锁，读取当前注册代次与错误状态。
      std::unique_lock wl(op->watch_lock);
      ceph_assert(op->session);
      ldout(cct, 10) << " pinging osd that serves lingering tid " << p->first
		     << " (osd." << op->session->osd << ")" << dendl;
      found = true;
      // 仅探测已登记且尚未报错的监听，普通通知无需续期。
      if (op->is_watch && op->registered && !op->last_error)
	_send_linger_ping(op);
    }
    // 未完成的命令也要求本轮探测所属主连接。
    for (auto p = s->command_ops.begin();
	p != s->command_ops.end();
	++p) {
      auto op = p->second;
      ceph_assert(op->session);
      ldout(cct, 10) << " pinging osd that serves command tid " << p->first
		     << " (osd." << op->session->osd << ")" << dendl;
      found = true;
    }
    // 一个节点只要有慢操作、长驻项或命令就进入本轮探测集合。
    if (found)
      toping.insert(s);
  }

  // 暂存请求或需探测的会话都可能受益于更新映射。
  if (num_homeless_ops || !toping.empty()) {
    _maybe_request_map();
  // 空闲时仅对曾请求过映射的实例检查订阅是否滞后。
  } else if (last_osdmap_request_time != ceph::coarse_mono_clock::time_point()) {
    const epoch_t epoch = osdmap->get_epoch() ? osdmap->get_epoch() + 1 : 0;
    auto now = ceph::coarse_mono_clock::now();
    auto elapsed = now - last_osdmap_request_time;
    // 用两次巡检间隔作为重新检查的时间窗口。
    auto stale_window = ceph::make_timespan(cct->_conf->objecter_tick_interval) * 2;
    auto exist_sub = monc->get_start("osdmap");
    ldout(cct, 20) << __func__ << ": elapsed since last osdmap request "
      << std::chrono::duration<double>(elapsed).count() << "s"
      << ", stale_window "
      << std::chrono::duration<double>(stale_window).count() << "s"
      << ", epoch " << epoch
      << ", monc->get_start(osdmap) " << exist_sub
      << dendl;
    // check that:
    //  1) we passed stale_window since last request AND
    //  2) we don't have any osdmap subscription in flight OR
    //     we have subscription - but the epoch we need is newer than the one we subscribed for
    // 超过窗口且订阅起点缺失或落后时重新声明需求。
    if (elapsed > stale_window &&
       ((exist_sub == 0) || (epoch > exist_sub))) {
      double elapsed_s = std::chrono::duration<double>(elapsed).count();
      double thresh_s  = std::chrono::duration<double>(stale_window).count();
      ldout(cct, 20) << __func__ << ": osdmap stale: " << elapsed_s
        << "s > " << thresh_s << "s, maybe requesting map" << dendl;
      _maybe_request_map();
    }
  }

  logger->set(l_osdc_op_laggy, laggy_ops);
  logger->set(l_osdc_core_pgs_switch_pending, pgs_switch_pending);
  logger->set(l_osdc_core_pgs_holding, pgs_holding);
  logger->set(l_osdc_osd_laggy, toping.size());

  if (!toping.empty()) {
    // send a ping to these osds, to ensure we detect any session resets
    // (osd reply message policy is lossy)
    // 每个选中的会话通过主连接发送一次探测消息。
    for (auto i = toping.begin(); i != toping.end(); ++i) {
      (*i)->con->send_message(new MPing);
    }
  }
  // unlike an MPing, a keepalive is answered: its answer tells a core
  // connection that silently stopped working from one with slow ops
  // 专用连接单独发送保活帧，供后续检查应答时间。
  for (auto& con : toprobe_core_cons) {
    con->send_keepalive();
  }
  // 对分流后可能长期空闲的主连接补发保活。
  for (auto& con : keepalive_main_cons) {
    con->send_keepalive();
  }
  logger->inc(l_osdc_core_main_keepalive, keepalive_main_cons.size());

  std::unique_lock<ceph::shared_mutex> wl;
  // 只有需要改路由或重注册时才从共享锁切换到独占锁。
  if (!giveup_core_cons.empty() || !rewatch_cores.empty()) {
    rl.unlock();
    wl = std::unique_lock{rwlock};
    // 放锁期间会话可能变化，由下层按节点重新查找。
    _give_up_core_cons(giveup_core_cons, wl);
    // 原核已无普通流量时，把仍依赖它的监听重新注册到可用连接。
    _reregister_off_cores(rewatch_cores, wl);
  }

  // Make sure we don't reschedule if we wake up after shutdown
  // 换锁期间可能已经关停，续排前必须复查。
  if (initialized) {
    tick_event = timer.reschedule_me(ceph::make_timespan(
				       cct->_conf->objecter_tick_interval));
  }
}

// 监视器重连后按各事务表恢复尚未完成的请求和版本查询。
void Objecter::resend_mon_ops()
{
  // 全局写锁使重发遍历与监视器回复摘链互斥。
  unique_lock wl(rwlock);

  ldout(cct, 10) << "resend_mon_ops" << dendl;

  // 复用既有池统计事务号，避免建立第二个等待者。
  for (auto p = poolstat_ops.begin(); p != poolstat_ops.end(); ++p) {
    _poolstat_submit(p->second);
    logger->inc(l_osdc_poolstat_resend);
  }

  // 文件系统统计重发保留原池筛选条件。
  for (auto p = statfs_ops.begin(); p != statfs_ops.end(); ++p) {
    _fs_stats_submit(p->second);
    logger->inc(l_osdc_statfs_resend);
  }

  // 池管理操作从原请求重建消息，沿用原有完成对象。
  for (auto p = pool_ops.begin(); p != pool_ops.end(); ++p) {
    _pool_op_submit(p->second);
    logger->inc(l_osdc_poolop_resend);
  }

  // 普通请求的缺池查询仍按原事务号匹配。
  for (auto p = check_latest_map_ops.begin();
       p != check_latest_map_ops.end();
       ++p) {
    monc->get_version("osdmap", CB_Op_Map_Latest(this, p->second->tid));
  }

  // 长驻项按注册编号重新询问最新版本。
  for (auto p = check_latest_map_lingers.begin();
       p != check_latest_map_lingers.end();
       ++p) {
    monc->get_version("osdmap", CB_Linger_Map_Latest(this, p->second->linger_id));
  }

  // 命令目标的版本查询使用独立回调和命令索引。
  for (auto p = check_latest_map_commands.begin();
       p != check_latest_map_commands.end();
       ++p) {
    monc->get_version("osdmap", CB_Command_Map_Latest(this, p->second->tid));
  }
}

// read | write ---------------------------

// 拆分读汇总后异步处理父请求，避免在子请求完成栈内重入提交。
void Objecter::op_post_split_op_complete(Op* op, bs::error_code ec, int rc) {
  ceph_assert(op->session == splitop_session);

  // 投递前额外持有父请求，关停可能先清空专用会话。
  op->get();  // Keep alive during async operation

  boost::asio::post(service, [this, op, ec, rc]() {
    // 共享锁挡住关停清理，先检查投递引用是否已是最后一份。
    shunique_lock sul(rwlock, ceph::acquire_shared);

    bool freed = op->get_nref() == 1;
    op->put();

    // 最后一次 put 可能已销毁对象，依靠短路求值避免再解引用。
    if (freed || op->session != splitop_session) {
      ceph_assert(!initialized); // Should only happen during shutdown.
      return;
    }

    // 锁住父请求所属会话，保护摘链或完成时对父事务表的修改。
    unique_lock sl(op->session->lock);

    // 除重试信号外，汇总结果直接进入普通完成路径。
    if (rc != -EAGAIN) {
      sul.unlock();
      op->trace.event("post op complete");
      // This removes from session and unlocks sl.
      complete_op_reply(op, ec, op->session, sl, rc);
    } else {
      // 先摘除父请求再放锁，重新提交会自行选择并锁定会话。
      _session_op_remove(op->session, op);
      sl.unlock();
      // 清掉旧子事务集合，下一次取消不能再沿旧编号查找。
      op->split_op_tids.reset();
      ceph_tid_t tid = 0;
      // 直接重提父请求，沿用已有预算和截止时间。
      _op_submit(op, sul, &tid);
    }
  });
}

// 提交复合请求并按需写回当前事务号，内部换号重提不会改写调用方保存的旧号。
void Objecter::op_submit(Op *op, ceph_tid_t *ptid, int *ctx_budget)
{
  // 先共享读取映射，创建会话时由下层换成独占锁。
  shunique_lock rl(rwlock, ceph::acquire_shared);
  ceph_tid_t tid = 0;
  // 调用方不取编号时仍为拆分路径提供可写位置。
  if (!ptid)
    ptid = &tid;
  op->trace.event("op submit");

  // 限流和拆分都发生在普通请求绑定会话之前。
  _op_submit_with_budget(op, rl, ptid, ctx_budget);
}

// Register the op timeout noted by _op_submit_with_budget().  Must be called
// with the op's session lock held and op->tid assigned: op_cancel() finds the
// op by tid through the session, and the session lock keeps the reply handler
// from retiring the op while we are still touching it.
//
// The pending event names its target op by tid, and the resubmission paths in
// handle_osd_op_reply() (tiering redirect, -EAGAIN redrive) deliberately clear
// op->tid so that the op is re-sent with a fresh one.  Left alone, the event
// would fire on a tid that op_cancel() can no longer find, and the op would
// silently lose its deadline.  So re-point it at the current tid.  The deadline
// itself is absolute, so this is a re-target, not a restart: the timeout stays
// per op rather than per attempt.  Ops that are resubmitted keeping their tid
// (retry_writes_after_first_reply, the split-read redrive) fall out here
// without touching the timer.
// 将同一绝对截止时间绑定到当前事务号，避免每次重试延长时限。
void Objecter::_maybe_arm_op_timeout(Op *op)
{
  // 未设期限或当前编号已经布置过定时器时无需重复排队。
  if (!op->timeout_deadline || op->tid == op->timeout_tid)
    return;

  // 换号后撤销旧事件，旧闭包只能查找上一次的编号。
  if (op->ontimeout != 0)
    timer.cancel_event(op->ontimeout);	// stale: armed for a previous tid

  const auto tid = op->tid;
  ceph_assert(tid != 0);
  op->timeout_tid = tid;
  // 定时器只捕获编号，触发时即使请求已完成也无需访问旧指针。
  op->ontimeout = timer.add_event(*op->timeout_deadline,
				  [this, tid]() {
				    op_cancel(tid, -ETIMEDOUT); });
}

// 按逻辑请求占用在途名额，发送尝试次数另由消息记录。
void Objecter::_take_inflight_slot(Op *op)
{
  inflight_ops++;
  logger->inc(l_osdc_op_active);
  // 标记已记账，使重提和发送前失败能分别跳过重复增加和无效扣减。
  op->inflight_accounted = true;

  // add to gather set(s)
  // 仅带最终通知的请求增加待完成计数。
  if (op->has_completion()) {
    num_in_flight++;
  } else {
    ldout(cct, 20) << " note: not requesting reply" << dendl;
  }
}

// 父请求挂在独立会话中，让取消路径能从父编号找到拆分操作。
void Objecter::add_op_to_splitop_session(Op *op) {
  // 持有专用会话写锁直到编号、超时和计数均已建立。
  unique_lock sl(splitop_session->lock);
  // 父事务尚未编号时在专用会话锁内领取编号。
  if (op->tid == 0) {
    op->tid = ++last_tid;
  }
  // 建立索引后再启动可能按编号取消的定时器。
  _session_op_assign(splitop_session, op);
  // 父请求的截止时间通过该编号触发对子请求的批量取消。
  _maybe_arm_op_timeout(op);
  // 父项单独占用在途名额，汇总完成时由普通收尾归还。
  _take_inflight_slot(op);
  sl.unlock();
}

// 首次提交统一取得预算并确定期限，内部重提可跳过这一层。
void Objecter::_op_submit_with_budget(Op *op,
				      shunique_lock<ceph::shared_mutex>& sul,
				      ceph_tid_t *ptid,
				      int *ctx_budget)
{
  ceph_assert(initialized);

  // 子操作和输出槽按相同下标配对，回包时会同步推进。
  ceph_assert(op->ops.size() == op->out_bl.size());
  ceph_assert(op->ops.size() == op->out_rval.size());
  ceph_assert(op->ops.size() == op->out_handler.size());

  // throttle.  before we look at any state, because
  // _take_op_budget() may drop our lock while it blocks.
  // 普通请求独立取额度，共享上下文仅在预算为负一时首次领取。
  if (!op->ctx_budgeted || (ctx_budget && (*ctx_budget == -1))) {
    int op_budget = _take_op_budget(op, sul);
    // take and pass out the budget for the first OP
    // in the context session
    // 记录实际领取的字节数，后续分页复用并由上下文统一归还。
    if (ctx_budget && (*ctx_budget == -1)) {
      *ctx_budget = op_budget;
    }
  }

  // Note the deadline here, but leave the timer event to be registered by
  // _maybe_arm_op_timeout() once op->tid has been assigned under the session
  // lock.  Assigning a tid out here would let a thread that drew a later tid
  // reach _send_op() first, and tid order has to match the order ops are sent
  // (_kick_requests() resends in tid order).  As before, the clock starts
  // after _take_op_budget(): that wait is not interruptible, so there is
  // nothing there for a deadline to bound.
  // 正时长才启用超时，限流等待发生在计算截止时间之前。
  if (osd_timeout > timespan(0)) {
    op->timeout_deadline = ceph::coarse_mono_clock::now() + osd_timeout;
  }


  // The OSD rejects replica-read flags on any op that it orders with writes,
  // and librados sends some of those (set-chunk, tier-flush, tier-evict) as
  // read ops.
  // 只要复合请求含修改或缓存操作，就撤销整个请求的副本读选择。
  if (std::ranges::any_of(op->ops, [](const OSDOp& o) {
        return ceph_osd_op_mode_modify(o.op.op) ||
               ceph_osd_op_mode_cache(o.op.op);
      })) {
    op->target.flags &=
      ~(CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS);
  }

  // 尝试建立拆分读，成功时子请求由拆分逻辑接管。
  bool was_split = SplitOp::create(op, *this, sul, cct);

  // 拆分成功时父请求已经由专用会话跟踪，无需再次提交父操作。
  if (was_split) {
    // 对外保留父编号，调用方无需逐个跟踪子事务。
    *ptid = op->tid;
  } else {
    // 未拆分的请求从这里进入常规寻址。
    _op_submit(op, sul, ptid);
  }
}

// 将首次在途记账和各次提交的分类统计分开。
void Objecter::_send_op_account(Op *op)
{
  // 重定向等内部重提仍持有原来的在途名额。
  if (!op->inflight_accounted) {
    _take_inflight_slot(op);
  }

  if (op->target.used_replica) {
    logger->inc(l_osdc_replica_read_sent);
  }

  logger->inc(l_osdc_op);
  logger->inc(l_osdc_oplen_avg, op->ops.size());

  if ((op->target.flags & (CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_WRITE)) ==
      (CEPH_OSD_FLAG_READ|CEPH_OSD_FLAG_WRITE))
    logger->inc(l_osdc_op_rmw);
  else if (op->target.flags & CEPH_OSD_FLAG_WRITE)
    logger->inc(l_osdc_op_w);
  else if (op->target.flags & CEPH_OSD_FLAG_READ)
    logger->inc(l_osdc_op_r);

  if (op->target.flags & CEPH_OSD_FLAG_PGOP)
    logger->inc(l_osdc_op_pg);

  for (auto p = op->ops.begin(); p != op->ops.end(); ++p) {
    int code = l_osdc_osdop_other;
    switch (p->op.op) {
    case CEPH_OSD_OP_STAT: code = l_osdc_osdop_stat; break;
    case CEPH_OSD_OP_CREATE: code = l_osdc_osdop_create; break;
    case CEPH_OSD_OP_READ: code = l_osdc_osdop_read; break;
    case CEPH_OSD_OP_WRITE: code = l_osdc_osdop_write; break;
    case CEPH_OSD_OP_WRITEFULL: code = l_osdc_osdop_writefull; break;
    case CEPH_OSD_OP_WRITESAME: code = l_osdc_osdop_writesame; break;
    case CEPH_OSD_OP_APPEND: code = l_osdc_osdop_append; break;
    case CEPH_OSD_OP_ZERO: code = l_osdc_osdop_zero; break;
    case CEPH_OSD_OP_TRUNCATE: code = l_osdc_osdop_truncate; break;
    case CEPH_OSD_OP_DELETE: code = l_osdc_osdop_delete; break;
    case CEPH_OSD_OP_MAPEXT: code = l_osdc_osdop_mapext; break;
    case CEPH_OSD_OP_SPARSE_READ: code = l_osdc_osdop_sparse_read; break;
    case CEPH_OSD_OP_GETXATTR: code = l_osdc_osdop_getxattr; break;
    case CEPH_OSD_OP_SETXATTR: code = l_osdc_osdop_setxattr; break;
    case CEPH_OSD_OP_CMPXATTR: code = l_osdc_osdop_cmpxattr; break;
    case CEPH_OSD_OP_RMXATTR: code = l_osdc_osdop_rmxattr; break;
    case CEPH_OSD_OP_RESETXATTRS: code = l_osdc_osdop_resetxattrs; break;

    // OMAP read operations
    case CEPH_OSD_OP_OMAPGETVALS:
    case CEPH_OSD_OP_OMAPGETKEYS:
    case CEPH_OSD_OP_OMAPGETHEADER:
    case CEPH_OSD_OP_OMAPGETVALSBYKEYS:
    case CEPH_OSD_OP_OMAP_CMP: code = l_osdc_osdop_omap_rd; break;

    // OMAP write operations
    case CEPH_OSD_OP_OMAPSETVALS:
    case CEPH_OSD_OP_OMAPSETHEADER: code = l_osdc_osdop_omap_wr; break;

    // OMAP del operations
    case CEPH_OSD_OP_OMAPCLEAR:
    case CEPH_OSD_OP_OMAPRMKEYS: code = l_osdc_osdop_omap_del; break;

    case CEPH_OSD_OP_CALL: code = l_osdc_osdop_call; break;
    case CEPH_OSD_OP_WATCH: code = l_osdc_osdop_watch; break;
    case CEPH_OSD_OP_NOTIFY: code = l_osdc_osdop_notify; break;
    }
    if (code)
      logger->inc(code);
  }
}

// 将异步取消信号转换成对特定事务的本地取消。
struct op_cancellation {
  // 保存安装取消槽时的编号，避免回调引用已释放的请求。
  ceph_tid_t tid;
  // 通过所属 Objecter 查会话索引。
  Objecter* objecter;

  // 在关联取消槽内构造查找所需的二元组。
  op_cancellation(ceph_tid_t tid, Objecter* objecter)
    : tid(tid), objecter(objecter) {}

  // 仅接受整体或终止取消，部分取消不拆解复合操作。
  void operator ()(asio::cancellation_type_t type) {
    if (type == asio::cancellation_type::total ||
	type == asio::cancellation_type::terminal) {
      // Since nobody can cancel until we return (I hope) we shouldn't
      // need a mutex or anything.
      // 通知本地等待者中止，无法据此断定远端写入未执行。
      objecter->op_cancel(tid, asio::error::operation_aborted);
    }
  }
};

// 为尚未挂入会话的请求选择去向，并在允许发送时启动一次尝试。
void Objecter::_op_submit(Op *op, shunique_lock<ceph::shared_mutex>& sul, ceph_tid_t *ptid)
{
  // rwlock is locked

  ldout(cct, 10) << __func__ << " op " << op << dendl;

  if (op->target.flags & CEPH_OSD_FLAG_FORCE_OSD) {
    logger->inc(l_osdc_split_op_reads);
  }

  // pick target
  // 旧会话必须先摘链，否则两个回复入口都能找到同一请求。
  ceph_assert(op->session == NULL);
  OSDSession *s = NULL;

  bool check_for_latest_map = false;
  int r = 0;
  // SplitOp has calculated a direct read's target, so skip _calc_target
  // unless a map has landed since, as one can while an earlier sub-read
  // relocks.
  // 同一版映射下的纠删码直读可复用预选分片，其余情况重新定位。
  if ((op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ) == 0 ||
      op->target.epoch != osdmap->get_epoch()) {
    r = _calc_target(&op->target, op->snapid);
    switch(r) {
    // 本地看不到池可能只是映射落后，待登记后再向监视器核实。
    case RECALC_OP_TARGET_POOL_DNE:
      check_for_latest_map = true;
      break;
    // 池显式拒绝访问时直接报告输入输出错误，不再等新图。
    case RECALC_OP_TARGET_POOL_EIO:
      // 只有存在接收方时才分派错误，资源回收与是否有回调无关。
      if (op->has_completion()) {
        op->complete(make_error_code(osdc_errc::pool_eio), -EIO,
                     service.get_executor());
      }
      // 此时尚未挂入会话，按实际取得的预算和名额清理。
      _finish_unsent_op(op);
      return;
    }
  }

  // Try to get a session, including a retry if we need to take write lock
  // 查找已有会话，目标为负一时可取得暂存会话。
  r = _get_session(op->target.osd, &s, sul);
  // 新建会话或登记查图需要独占权限，换锁期间映射可能前进。
  if (r == -EAGAIN ||
      (check_for_latest_map && sul.owns_lock_shared()) ||
      cct->_conf->objecter_debug_inject_relock_delay) {
    // 保存放锁前的版本，不能假定刚才选出的目标仍有效。
    epoch_t orig_epoch = osdmap->get_epoch();
    sul.unlock();
    if (cct->_conf->objecter_debug_inject_relock_delay) {
      relock_delay();
    }
    sul.lock();
    // 换锁期间图版本若已前进，重算后只判断是否缺池，不再进入上面的池错误分支。
    if (orig_epoch != osdmap->get_epoch()) {
      // map changed; recalculate mapping
      ldout(cct, 10) << __func__ << " relock raced with osdmap, recalc target"
		     << dendl;
      check_for_latest_map = _calc_target(&op->target, op->snapid)
	== RECALC_OP_TARGET_POOL_DNE;
      // 丢弃旧图下取得的临时引用，强制下方按新目标查找。
      if (s) {
	put_session(s);
	s = NULL;
	r = -EAGAIN;
      }
    }
  }
  // 此时已有独占权限，可以在会话表中创建缺失项。
  if (r == -EAGAIN) {
    ceph_assert(s == NULL);
    r = _get_session(op->target.osd, &s, sul);
  }
  ceph_assert(r == 0);
  ceph_assert(s);  // may be homeless

  // 即使暂停或无目标也进入在途统计，后续仍可被取消。
  _send_op_account(op);

  // send?

  ceph_assert(op->target.flags & (CEPH_OSD_FLAG_READ|CEPH_OSD_FLAG_WRITE));

  bool need_send = false;
  // 暂停时只请求后续映射，等待暂停条件解除。
  if (op->target.paused) {
    ldout(cct, 10) << " tid " << op->tid << " op " << op << " is paused"
		   << dendl;
    // 订阅后续版本以观察读写暂停、满载或版本屏障解除。
    _maybe_request_map();
  // 有实际目标且未暂停才允许进入发送检查。
  } else if (!s->is_homeless()) {
    need_send = true;
  } else {
    // 无可用目标时依靠映射更新重新分配会话。
    _maybe_request_map();
  }

  // 会话写锁覆盖登记和首次发送，回复或取消只能看到完整的登记状态。
  unique_lock sl(s->lock);
  // 保留映射重发沿用的编号，初次提交和主动清零的重试才分配新号。
  if (op->tid == 0)
    op->tid = ++last_tid;

  ldout(cct, 10) << "_op_submit oid " << op->target.base_oid
		 << " '" << op->target.base_oloc << "' '"
		 << op->target.target_oloc << "' " << op->ops << " tid "
		 << op->tid << " osd." << (!s->is_homeless() ? s->osd : -1)
		 << dendl;

  // 先使回复和取消能按编号找到请求，再启用超时。
  _session_op_assign(s, op);

  // 此时事务号已可查，换号的请求按原绝对期限重新布置超时。
  _maybe_arm_op_timeout(op);

  // 从完成对象的变体中提取支持关联取消槽的异步处理器。
  auto compptr = std::get_if<Op::OpComp>(&op->onfinish);
  if (compptr) {
    // arrange for per-op cancellation
    auto slot = boost::asio::get_associated_cancellation_slot(*compptr);
    // 连接了取消源才安装针对本次编号的处理器。
    if (slot.is_connected()) {
      slot.template emplace<op_cancellation>(op->tid, this);
    }
  }

  // 通过映射层检查后再检查会话内的发送限制。
  if (need_send) {
    // 发送层还会检查对象退避区间和核间切换等待。
    _send_op(op);
  }

  // Last chance to touch Op here, after giving up session lock it can
  // be freed at any time by response handler.
  // 查图前保存返回值，避免后续依赖请求对象的存活。
  ceph_tid_t tid = op->tid;
  if (check_for_latest_map) {
    // 为缺池请求发起去重的最新版本查询。
    _send_op_map_check(op);
  }
  // 内部重提可以不接收编号，外部调用则在放锁前写回。
  if (ptid)
    *ptid = tid;
  op = NULL;

  // 解锁后回复线程可能立即释放请求，此后只能使用独立保存的会话引用。
  sl.unlock();
  // 归还查找真实会话时取得的引用，暂存会话在这里不减引用。
  put_session(s);

  ldout(cct, 5) << num_in_flight << " in flight" << dendl;
}

// 在指定会话内取消事务，拆分父请求将取消转交给子请求。
int Objecter::op_cancel(OSDSession *s, ceph_tid_t tid, int r,
			bs::error_code ec)
{
  ceph_assert(initialized);

  // 独占会话表后重新查编号，避免使用查找阶段留下的旧指针。
  unique_lock sl(s->lock);

  auto p = s->ops.find(tid);
  // 本会话已无该项时返回缺项，让外层决定是否重新扫描。
  if (p == s->ops.end()) {
    ldout(cct, 10) << __func__ << " tid " << tid << " dne in session "
		   << s->osd << dendl;
    return -ENOENT;
  }

#if 0
  if (s->con) {
    ldout(cct, 20) << " revoking rx ceph::buffer for " << tid
		   << " on " << s->con << dendl;
    s->con->revoke_rx_buffer(tid);
  }
#endif

  Op *op = p->second;
  // 拆分请求由子请求完成汇总驱动，不能在这里直接销毁父项。
  if (op->split_op_tids) {
    // 复制子编号后释放父会话锁，递归查找会重新获取会话锁。
    auto tids = *op->split_op_tids; // intentional copy.
    sl.unlock();

    // An op with split ops is not actually active, but has child ops which
    // need to be canceled.  This op should end up being canceled by the
    // generated completions.
    // 逐个尝试取消，即使某个子请求已结束也继续处理余项。
    for (auto sub_tid : tids) {
      ldout(cct, 10) << __func__ << " SplitOp:: cancel tid " << tid
               << " sub_tid " << sub_tid
               << " in session " << s->osd << dendl;
      int ret = _op_cancel(sub_tid, r);
      if (ret != 0) {
        ldout(cct, 20) << __func__ << " unexpected error canceling sub_tid "
                      << sub_tid << ": " << ret << dendl;
      }
    }
    return 0;
  }
  ldout(cct, 10) << __func__ << " tid " << tid << " in session " << s->osd
		 << dendl;
  // 普通取消先通知本地等待者，再回收仍在表内的请求。
  if (op->has_completion()) {
    num_in_flight--;
    op->complete(ec, r, service.get_executor());
  }
  // 清除版本查询，避免迟到的缺池确认再次结束事务。
  _op_cancel_map_check(op);
  // 摘链前保留已发未答记录，切换连接时仍可能需要等它。
  _op_retire_canceled(op);
  // 把取消原因带入收尾，以识别正在执行的超时事件。
  _finish_op(op, r);
  // (rwlock is locked by our callers)
  // 取消可能解除切换阻塞，在会话锁内检查可放行项。
  _release_drained_holds(s);
  sl.unlock();

  return 0;
}

// 关停子系统时在全局写锁下依次扫描各类会话。
void Objecter::subsystem_cancel(uint64_t subsystem, bs::error_code ec)
{
  unique_lock wl(rwlock);

  ldout(cct, 5) << __func__ << ": cancelling subsystem " << subsystem
		<< " ec=" << ec.message() << dendl;

  // 查找函数以空值表示没有候选项，取消路径只保留事务号。
  auto next_subsystem_op = [subsystem](const decltype(OSDSession::ops)& ops) {
    auto i = std::find_if(
      ops.begin(), ops.end(),
      // 谓词返回可选值，即使比较为假也会构造含零的可选值，按是否含值判断时仍为真。
      [subsystem](const auto& el) -> std::optional<ceph_tid_t> {
	return el.second->subsystem == subsystem;
      });
    if (i != ops.cend()) {
      return std::make_optional(i->second->tid);
    }
    return std::optional<ceph_tid_t>{std::nullopt};
  };

  // Since we only do this at shutdown, better to have it be slow than
  // make it fast and introduce another cost per op.

start:

  // 逐个扫描真实节点，按编号取消会改变正在遍历的事务表。
  for (auto siter = osd_sessions.begin();
       siter != osd_sessions.end(); ++siter) {
    auto s = siter->second;
    shared_lock sl(s->lock);
    while (auto tid = next_subsystem_op(s->ops)) {
      // 取消内部会独占会话锁，必须先放开查找用的共享锁。
      sl.unlock();
      auto ret = op_cancel(s, *tid, ceph::from_error_code(ec), ec);
      // 编号已不在原会话时从头重新定位。
      if (ret == -ENOENT) {
	/* oh no! raced, maybe tid moved to another session, restarting */
	goto start;
      }
      // 下一轮查找前重新取得当前真实会话的共享锁。
      sl.lock();
    }
  }

  {
    // Handle case where the op is in homeless session
    // 暂存项没有实际节点，单独扫描暂存会话。
    shared_lock sl(homeless_session->lock);
    while (auto tid = next_subsystem_op(homeless_session->ops)) {
      sl.unlock();
      // 放开查找锁后按暂存会话和编号执行取消。
      auto ret = op_cancel(homeless_session, *tid, ceph::from_error_code(ec), ec);
      // 暂存索引未命中时重新从真实会话查起。
      if (ret == -ENOENT) {
        /* oh no! raced, maybe tid moved to another session, restarting */
        goto start;
      }
    }
    sl.unlock();
  }
  {
    // Handle case where the op is in splitop session
    // 拆分父请求还需从专用会话中查找。
    shared_lock sl(splitop_session->lock);
    while (auto tid = next_subsystem_op(splitop_session->ops)) {
      sl.unlock();
      // 父请求取消会继续按子编号查找实际操作。
      auto ret = op_cancel(splitop_session, *tid, ceph::from_error_code(ec), ec);
      // 父事务已不在专用会话时也回到全表查找入口。
      if (ret == -ENOENT) {
        /* oh no! raced, maybe tid moved to another session, restarting */
        goto start;
      }
    }
    sl.unlock();
  }
}

// 对外按事务号取消，独占全局表以稳定会话集合。
int Objecter::op_cancel(ceph_tid_t tid, int r)
{
  int ret = 0;

  unique_lock wl(rwlock);
  ret = _op_cancel(tid, r);

  return ret;
}

// 批量取消共享一次全局写锁，逐项返回码不向调用方汇总。
int Objecter::op_cancel(const vector<ceph_tid_t>& tids, int r)
{
  unique_lock wl(rwlock);
  ldout(cct,10) << __func__ << " " << tids << dendl;
  // 某项未找到不会中止其余事务的取消。
  for (auto tid : tids) {
    _op_cancel(tid, r);
  }
  return 0;
}

// 在已持全局锁的情况下跨会话定位事务，允许重复取消。
int Objecter::_op_cancel(ceph_tid_t tid, int r)
{
  int ret = 0;

  ldout(cct, 5) << __func__ << ": cancelling tid " << tid << " r=" << r
		<< dendl;

start:

  // 先检查真实会话，找到后释放共享锁再进入独占取消路径。
  for (auto siter = osd_sessions.begin();
       siter != osd_sessions.end(); ++siter) {
    OSDSession *s = siter->second;
    shared_lock sl(s->lock);
    if (s->ops.find(tid) != s->ops.end()) {
      sl.unlock();
      ret = op_cancel(s, tid, r, osdcode(r));
      // 换锁后未找到原项则重扫，避免把位置变化当成最终结论。
      if (ret == -ENOENT) {
	/* oh no! raced, maybe tid moved to another session, restarting */
	goto start;
      }
      return ret;
    }
  }

  ldout(cct, 5) << __func__ << ": tid " << tid
		<< " not found in live sessions" << dendl;

  {
    // Handle case where the op is in homeless session
    // 无节点可投递的事务仍可能在暂存区等待映射。
    shared_lock sl(homeless_session->lock);
    if (homeless_session->ops.find(tid) != homeless_session->ops.end()) {
      sl.unlock();
      ret = op_cancel(homeless_session, tid, r, osdcode(r));
      // 查找和取消之间可能失去原表项，重新检查全部会话。
      if (ret == -ENOENT) {
        /* oh no! raced, maybe tid moved to another session, restarting */
        goto start;
      } else {
        return ret;
      }
    } else {
      sl.unlock();
    }
  }
  {
    // 普通和暂存会话均未命中时再检查拆分父编号。
    shared_lock sl(splitop_session->lock);
    if (splitop_session->ops.find(tid) != splitop_session->ops.end()) {
      sl.unlock();
      ret = op_cancel(splitop_session, tid, r, osdcode(r));
      // 原父编号未命中时也不能直接复用此前的查找结果。
      if (ret == -ENOENT) {
        /* oh no! raced, maybe tid moved to another session, restarting */
        goto start;
      } else {
        return ret;
      }
    } else {
      sl.unlock();
    }
  }

  ldout(cct, 5) << __func__ << ": tid " << tid
		<< " not found in homeless session" << dendl;

  // 全程未找到时通常保留初始零值，不能据此断言远端操作已撤销。
  return ret;
}


// 按实际目标池筛选真实会话中的写请求，返回取消时的映射版本。
epoch_t Objecter::op_cancel_writes(int r, int64_t pool)
{
  unique_lock wl(rwlock);

  std::vector<ceph_tid_t> to_cancel;
  bool found = false;

  // 每个会话先在共享锁内收集编号，再逐个独占取消。
  for (auto siter = osd_sessions.begin();
       siter != osd_sessions.end(); ++siter) {
    OSDSession *s = siter->second;
    shared_lock sl(s->lock);
    for (auto op_i = s->ops.begin();
	 op_i != s->ops.end(); ++op_i) {
      // 负一匹配所有池，其他值与分层或迁移后的实际池比较。
      if (op_i->second->target.flags & CEPH_OSD_FLAG_WRITE
	  && (pool == -1 || op_i->second->target.target_oloc.pool == pool)) {
	to_cancel.push_back(op_i->first);
      }
    }
    sl.unlock();

    // 放开查找锁后再调用会重新取锁的取消函数。
    for (auto titer = to_cancel.begin(); titer != to_cancel.end(); ++titer) {
      int cancel_result = op_cancel(s, *titer, r, osdcode(r));
      // We hold rwlock across search and cancellation, so cancels
      // should always succeed
      ceph_assert(cancel_result == 0);
    }
    // 跨会话累计是否曾命中，每轮清空临时编号列表。
    if (!found && to_cancel.size())
      found = true;
    to_cancel.clear();
  }

  // 在全局锁内记录版本，避免解锁后返回更新的映射版本。
  const epoch_t epoch = osdmap->get_epoch();

  wl.unlock();

  // 没有选中写请求时返回转换到版本类型的负一哨兵。
  if (found) {
    return epoch;
  } else {
    return -1;
  }
}

// 区分只关心主节点的请求和依赖整个实际服务集合的请求。
bool Objecter::is_pg_changed(
  int oldprimary,
  const vector<int>& oldacting,
  int newprimary,
  const vector<int>& newacting,
  bool any_change)
{
  // 沿用兼容判定检查主节点变化。
  if (OSDMap::primary_changed_broken( // https://tracker.ceph.com/issues/43213
	oldprimary,
	oldacting,
	newprimary,
	newacting))
    return true;
  // 需要跟踪全部成员时，副本顺序变化也会触发重算。
  if (any_change && oldacting != newacting)
    return true;
  return false;      // same primary (tho replicas may have changed)
}

// 综合读写暂停位、容量策略和最低图版本决定能否发送。
bool Objecter::target_should_be_paused(op_target_t *t)
{
  const pg_pool_t *pi = osdmap->get_pg_pool(t->base_oloc.pool);
  bool pauserd = osdmap->test_flag(CEPH_OSDMAP_PAUSERD);
  bool pausewr = osdmap->test_flag(CEPH_OSDMAP_PAUSEWR);
  // Not only writes: an RWORDERED read must wait behind the writes that a
  // full pool pauses.
  // 写或要求读写有序的请求才考虑满载，允许尝试或强制执行的标志可豁免。
  bool pausefull = t->respects_full() &&
    (_osdmap_full_flag() || _osdmap_pool_full(*pi));

  // 复合读写命中任意一项暂停条件就必须等待。
  return (t->flags & CEPH_OSD_FLAG_READ && pauserd) ||
    (t->flags & CEPH_OSD_FLAG_WRITE && pausewr) ||
    pausefull ||
    (osdmap->get_epoch() < epoch_barrier);
}

// 在映射共享锁内读取客户端实际遵守的全局满标志。
/**
 * Locking public accessor for _osdmap_full_flag
 */
bool Objecter::osdmap_full_flag() const
{
  shared_lock rl(rwlock);

  return _osdmap_full_flag();
}

// 同一份图上先判全局限制，再判指定池。
bool Objecter::osdmap_pool_full(const int64_t pool_id) const
{
  shared_lock rl(rwlock);

  // 全局已满时即使指定池没有独立满标志也返回真。
  if (_osdmap_full_flag()) {
    return true;
  }

  return _osdmap_pool_full(pool_id);
}

// 已持锁的调用方可按池号查询独立容量限制。
bool Objecter::_osdmap_pool_full(const int64_t pool_id) const
{
  const pg_pool_t *pool = osdmap->get_pg_pool(pool_id);
  // 查不到池走缺池确认流程，这里不把它归为已满。
  if (pool == NULL) {
    ldout(cct, 4) << __func__ << ": DNE pool " << pool_id << dendl;
    return false;
  }

  return _osdmap_pool_full(*pool);
}

// 找到首个受限池即可决定是否继续订阅映射。
bool Objecter::_osdmap_has_pool_full() const
{
  for (auto it = osdmap->get_pools().begin();
       it != osdmap->get_pools().end(); ++it) {
    if (_osdmap_pool_full(it->second))
      return true;
  }
  return false;
}

// 客户端忽略容量限制时屏蔽图上的全局满位。
/**
 * Wrapper around osdmap->test_flag for special handling of the FULL flag.
 */
bool Objecter::_osdmap_full_flag() const
{
  // Ignore the FULL flag if the caller does not have honor_osdmap_full
  return osdmap->test_flag(CEPH_OSDMAP_FULL) && honor_pool_full;
}

// 按池号累计本批映射中曾出现的满状态。
void Objecter::update_pool_full_map(map<int64_t, bool>& pool_full_map)
{
  for (map<int64_t, pg_pool_t>::const_iterator it
	 = osdmap->get_pools().begin();
       it != osdmap->get_pools().end(); ++it) {
    // 首次见到的池直接记录当前状态，已见过的池则保留历史。
    if (pool_full_map.find(it->first) == pool_full_map.end()) {
      pool_full_map[it->first] = _osdmap_pool_full(it->second);
    } else {
      // 保留早先的真值，后续解除限制时仍需唤醒等待写入。
      pool_full_map[it->first] = _osdmap_pool_full(it->second) ||
	pool_full_map[it->first];
    }
  }
}

// 在池配置稳定期间计算包含命名空间的原始键哈希。
int64_t Objecter::get_object_hash_position(int64_t pool, const string& key,
					   const string& ns)
{
  shared_lock rl(rwlock);
  const pg_pool_t *p = osdmap->get_pg_pool(pool);
  // 池不存在时无法选定哈希规则，用负错误码与有效位置区分。
  if (!p)
    return -ENOENT;
  return p->hash_key(key, ns);
}

// 将原始哈希按当前池的分组规模折算为实际位置。
int64_t Objecter::get_object_pg_hash_position(int64_t pool, const string& key,
					      const string& ns)
{
  shared_lock rl(rwlock);
  const pg_pool_t *p = osdmap->get_pg_pool(pool);
  // 缺少池配置时不能把零号分组当作默认结果。
  if (!p)
    return -ENOENT;
  return p->raw_hash_to_pg(p->hash_key(key, ns));
}

// 重发前从写快照上下文剔除新图已删除的快照。
void Objecter::_prune_snapc(
  const mempool::osdmap::map<int64_t,
  snap_interval_set_t>& new_removed_snaps,
  Op *op)
{
  bool match = false;
  // 删除区间按基础池索引，其他池同号快照不受影响。
  auto i = new_removed_snaps.find(op->target.base_pgid.pool());
  if (i != new_removed_snaps.end()) {
    // 先探测是否有交集，命中一个即可停止探测。
    for (auto s : op->snapc.snaps) {
      if (i->second.contains(s)) {
	match = true;
	break;
      }
    }
    // 仅命中时分配新列表，按原顺序保留仍有效的快照。
    if (match) {
      vector<snapid_t> new_snaps;
      for (auto s : op->snapc.snaps) {
	// 复制时跳过所有落在删除区间中的编号，保留其他快照的相对顺序。
	if (!i->second.contains(s)) {
	  new_snaps.push_back(s);
	}
      }
      // 一次替换快照列表，保留原上下文的序列号。
      op->snapc.snaps.swap(new_snaps);
      ldout(cct,10) << __func__ << " op " << op->tid << " snapc " << op->snapc
		    << " (was " << new_snaps << ")" << dendl;
    }
  }
}

// 从基础定位信息重建当前目标，并向调用方区分重发、等待核实和终止。
int Objecter::_calc_target(op_target_t *t, snapid_t snap, bool any_change)
{
  // rwlock is locked
  // 读写标志可同时成立，分别影响覆盖层选择和副本读资格。
  bool is_read = t->flags & CEPH_OSD_FLAG_READ;
  bool is_write = t->flags & CEPH_OSD_FLAG_WRITE;
  // 记录本次计算使用的图版本，即使最终无需换目标也会更新。
  t->epoch = osdmap->get_epoch();
  ldout(cct,20) << __func__ << " epoch " << t->epoch
		<< " base " << t->base_oid << " " << t->base_oloc
		<< " precalc_pgid " << (int)t->precalc_pgid
		<< " pgid " << t->base_pgid
		<< (is_read ? " is_read" : "")
		<< (is_write ? " is_write" : "")
		<< dendl;

  // 先查调用方指定的基础池，后续分层和迁移都依赖它。
  const pg_pool_t *pi = osdmap->get_pg_pool(t->base_oloc.pool);
  if (!pi) {
    // 负一表示暂时没有可投递的节点，缺池结论还要由上层核实。
    t->osd = -1;
    return RECALC_OP_TARGET_POOL_DNE;
  }

  // 显式错误标志与暂时缺池不同，提交方可直接结束请求。
  if (pi->has_flag(pg_pool_t::FLAG_EIO)) {
    return RECALC_OP_TARGET_POOL_EIO;
  }

  ldout(cct,30) << __func__ << "  base pi " << pi
		<< " pg_num " << pi->get_pg_num() << dendl;

  bool force_resend = false;
  // 只在池指定的强制重发版本处理这次要求。
  if (osdmap->get_epoch() == pi->last_force_op_resend) {
    // 保存已响应的版本，避免同一版本反复触发。
    if (t->last_force_resend < pi->last_force_op_resend) {
      t->last_force_resend = pi->last_force_op_resend;
      force_resend = true;
    // 零值另走兼容分支，仍要求重发。
    } else if (t->last_force_resend == 0) {
      force_resend = true;
    }
  }

  // apply tiering
  // 每次从原始对象和定位器出发，避免叠加上一次的分层结果。
  t->target_oid = t->base_oid;
  t->target_oloc = t->base_oloc;
  // 忽略覆盖层的请求沿用基础定位器，其余请求才检查读写层。
  if ((t->flags & CEPH_OSD_FLAG_IGNORE_OVERLAY) == 0) {
    // 读请求允许转向配置的读取层。
    if (is_read && pi->has_read_tier())
      t->target_oloc.pool = pi->read_tier;
    // 写层选择在后，复合读写同时命中时以它为准。
    if (is_write && pi->has_write_tier())
      t->target_oloc.pool = pi->write_tier;
    // 后续哈希和分组规模必须取自实际选中的池。
    pi = osdmap->get_pg_pool(t->target_oloc.pool);
    // 覆盖层缺失也无法路由，交由查图路径确认。
    if (!pi) {
      t->osd = -1;
      return RECALC_OP_TARGET_POOL_DNE;
    }
  }

  // Strip balanced and localized read flags if the target pool does not support non-primary reads.
  // This ensures that even when flags are added via global configuration (e.g. rados_replica_read_policy),
  // ops targeting a tiered or deduped pool will not attempt replica/balanced reads.
  // 池禁止非主读取时同时撤销随机和就近选择。
  if (!pi->allows_nonprimary_reads()) {
    t->flags &= ~(CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS);
  }

  pg_t pgid;
  // 当前分组数及掩码用于把原始种子稳定折算到有效范围。
  unsigned pg_num = pi->get_pg_num();
  unsigned pg_num_mask = pi->get_pg_num_mask();
  ps_t actual_ps;
  pg_t actual_pgid;
  // 直接指定分组的操作没有对象名，也不能再经覆盖层改池。
  if (t->precalc_pgid) {
    ceph_assert(t->flags & CEPH_OSD_FLAG_IGNORE_OVERLAY);
    ceph_assert(t->base_oid.name.empty()); // make sure this is a pg op (not redirected by pool migration)
    ceph_assert(t->base_oloc.pool == (int64_t)t->base_pgid.pool());
    pgid = t->base_pgid;
    // 即使给定原始分组，仍要按当前规模求出实际分组。
    actual_ps = ceph_stable_mod(pgid.ps(), pg_num, pg_num_mask);
    actual_pgid = pg_t(actual_ps, pgid.pool());
  } else {
    // 普通对象先按目标定位器求原始分组，保留完整哈希供后续比较。
    int ret = osdmap->object_locator_to_pg(t->target_oid, t->target_oloc,
                                           pgid);
    // 定位器指向不存在的池时撤销可发送目标。
    if (ret == -ENOENT) {
      t->osd = -1;
      return RECALC_OP_TARGET_POOL_DNE;
    }
    // 实际分组用于查放置表，原始分组仍用于对象排序和跨版本计算。
    actual_ps = ceph_stable_mod(pgid.ps(), pg_num, pg_num_mask);
    actual_pgid = pg_t(actual_ps, pgid.pool());
    // 此开关控制从迁移目标反查根池，后面的源池判断位于开关之外。
    if (honor_pool_migration) {
      // The migration target carries the user-facing pool name, so a client
      // addressing a pool by name lands here on the target. Route the op back to
      // the chain root as the single authority for the pool. Only targets (tips)
      // are reverse-redirected here; ops addressed to a source stub fall through
      // to the forward-cascade below.
      // 允许追溯迁移时，从目标池回到迁移链根部判断对象归属。
      int64_t root_pool =
        osdmap->get_pool_migration_root_from_target(t->target_oloc.pool);
      if (root_pool >= 0) {
        const pg_pool_t *spi = osdmap->get_pg_pool(root_pool);
        // 根池信息不完整时清除曾见池标记，避免按已删除直接结束。
        if (!spi) {
          // Don't park the op via NEED_RESEND: returning before the t->pgid /
          // acting refresh means a later map resolving to the same mapping
          // sees no change and strands it behind newer ops. Instead let
          // _check_op_pool_dne confirm absence against the mon's latest map
          // (op stays in its session, in order) rather than failing -ENOENT now.
          t->osd = -1;
          t->pool_ever_existed = false;
          return RECALC_OP_TARGET_POOL_DNE;
        }
        // 改用根池后同步替换分组参数并重新计算对象哈希。
        t->target_oloc.pool = root_pool;
        pi = spi;
        pg_num = pi->get_pg_num();
        pg_num_mask = pi->get_pg_num_mask();
        int ret = osdmap->object_locator_to_pg(t->target_oid, t->target_oloc,
                                               pgid);
        // 根池定位失败同样需要等待可用映射。
        if (ret == -ENOENT) {
          t->osd = -1;
          return RECALC_OP_TARGET_POOL_DNE;
        }
        actual_ps = ceph_stable_mod(pgid.ps(), pg_num, pg_num_mask);
        actual_pgid = pg_t(actual_ps, pgid.pool());
      }
    }
    // 源池尚有迁移指向时，按分组进度继续决定对象去向。
    if (pi->is_migration_src()) {
      // pool is migrating or has finished migration
      const pg_pool_t *tpi = osdmap->get_pg_pool(*pi->migration_target);
      // 目标池缺失可能源于图信息不全，重新核实版本后再判定。
      if (!tpi) {
        // As for the missing root pool above.
        t->osd = -1;
        t->pool_ever_existed = false;
        return RECALC_OP_TARGET_POOL_DNE;
      }
      // 迁移目标已标为错误时向提交方传播池错误。
      if (tpi->has_flag(pg_pool_t::FLAG_EIO)) {
        return RECALC_OP_TARGET_POOL_EIO;
      }
      bool migrated = false;
      // 目标已退出迁移状态时，强制重发轮次仍保留源侧选择。
      if (!tpi->is_migration_target()) {
        // pool migration has finished
        migrated = !force_resend;
      } else {
        // 反向指针指向另一源池时，先切换到该源池检查迁移进度。
        if (*tpi->migration_src != t->target_oloc.pool) {
          // cascaded pool migration, redirect to latest source pool
          // first, then work out the state of this migration
          const pg_pool_t *spi = osdmap->get_pg_pool(*tpi->migration_src);
          // 缺少中间源池时不能沿用原池存在的证据。
          if (!spi) {
            // As for the missing root pool above.
            t->osd = -1;
            t->pool_ever_existed = false;
            return RECALC_OP_TARGET_POOL_DNE;
          }
          // 中间源池的错误也会阻止继续寻址。
          if (spi->has_flag(pg_pool_t::FLAG_EIO)) {
            return RECALC_OP_TARGET_POOL_EIO;
          }
          // 新源池的哈希和分组数决定下面查询进度所用的键。
          t->target_oloc.pool = *tpi->migration_src;
          pi = spi;
          pg_num = pi->get_pg_num();
          pg_num_mask = pi->get_pg_num_mask();
          // Recalculate pgid for the target pool
          int ret = osdmap->object_locator_to_pg(t->target_oid, t->target_oloc,
                                                 pgid);
          // 无法生成新源池分组时停止沿链查找。
          if (ret == -ENOENT) {
            t->osd = -1;
            return RECALC_OP_TARGET_POOL_DNE;
          }
          actual_ps = ceph_stable_mod(pgid.ps(), pg_num, pg_num_mask);
          actual_pgid = pg_t(actual_ps, pgid.pool());
        }
        // 整组迁完时通常转向目标池，强制重发是例外。
        if (pi->has_pg_migrated(actual_pgid)) {
          // PG has finished migration; route forced resends to the source PG
          // so it can answer idempotently from pg_log/dups or redirect
          migrated = !force_resend;
        // 迁移中的分组要进一步按对象边界区分两侧。
        } else if (pi->is_pg_migrating(actual_pgid)) {
          // PG is migrating - check watermark
          const auto& iter = pool_migration_watermarks.find(actual_pgid);
          // 未获水位时保持源侧，等于水位的对象也不算已迁移。
          if (iter != pool_migration_watermarks.end()) {
            migrated = (t->get_hobj(pgid) < iter->second);
          }
        } // else: PG has not started migration
      }
      // 已迁移对象按目标池参数重新散列，不能直接复用源分组号。
      if (migrated) {
        t->target_oloc.pool = *pi->migration_target;
        pi = tpi;
        pg_num = pi->get_pg_num();
        pg_num_mask = pi->get_pg_num_mask();
        // Recalculate pgid for the target pool
        int ret = osdmap->object_locator_to_pg(t->target_oid, t->target_oloc,
                                               pgid);
        // 目标池重新散列失败时返回缺池状态。
        if (ret == -ENOENT) {
          t->osd = -1;
          return RECALC_OP_TARGET_POOL_DNE;
        }
        actual_ps = ceph_stable_mod(pgid.ps(), pg_num, pg_num_mask);
        actual_pgid = pg_t(actual_ps, pgid.pool());
      }
    }
  }
  // The OSD drops ops sent before the last_force_op_resend of the pool they
  // arrive in, and pool migration can route them away from the base pool.
  // 实际池与基础池不同时还要检查实际池的强制重发版本。
  if (t->target_oloc.pool != t->base_oloc.pool &&
      osdmap->get_epoch() == pi->last_force_op_resend) {
    // 共用请求已记录的强制重发版本，避免同一轮重复推进。
    if (t->last_force_resend < pi->last_force_op_resend) {
      t->last_force_resend = pi->last_force_op_resend;
      force_resend = true;
    } else if (t->last_force_resend == 0) {
      force_resend = true;
    }
  }
  ldout(cct,20) << __func__ << " target " << t->target_oid << " "
		<< t->target_oloc << " -> pgid " << pgid << dendl;
  ldout(cct,30) << __func__ << "  target pi " << pi
		<< " pg_num " << pi->get_pg_num() << dendl;
  // 走完池解析才记为曾存在，后续缺池判断会使用这一事实。
  t->pool_ever_existed = true;

  // 保存本轮区间参数，供下方与上一次路由快照比较。
  int size = pi->size;
  int min_size = pi->min_size;
  unsigned pg_num_pending = pi->get_pg_num_pending();
  int up_primary, acting_primary;
  vector<int> up, acting;
  // 映射缓存必须同时匹配实际分组和图版本。
  if (!lookup_pg_mapping(actual_pgid, osdmap->get_epoch(), &up, &up_primary,
                         &acting, &acting_primary)) {
    // 未命中时分别求出期望集合和实际服务集合及各自主节点。
    osdmap->pg_to_up_acting_osds(actual_pgid, &up, &up_primary,
                                 &acting, &acting_primary);
    pg_mapping_t pg_mapping(osdmap->get_epoch(),
                            up, up_primary, acting, acting_primary);
    // 将本版计算结果留给访问同一分组的其他请求。
    update_pg_mapping(actual_pgid, std::move(pg_mapping));
  }
  bool sort_bitwise = osdmap->test_flag(CEPH_OSDMAP_SORTBITWISE);
  bool recovery_deletes = osdmap->test_flag(CEPH_OSDMAP_RECOVERY_DELETES);
  // 用旧规模还原变化前的分组，才能识别拆分和合并涉及哪一组。
  unsigned prev_seed = ceph_stable_mod(pgid.ps(), t->pg_num, t->pg_num_mask);
  pg_t prev_pgid(prev_seed, pgid.pool());
  // A non-primary OSD drops ops from an earlier interval, so a forced-OSD
  // target must notice every new interval, not only a primary change.
  // 关注完整区间或指定节点的请求还需比较副本、分组规模及对等参数。
  if ((any_change || (t->flags & CEPH_OSD_FLAG_FORCE_OSD)) &&
      PastIntervals::is_new_interval(
	t->acting_primary,
	acting_primary,
	t->acting,
	acting,
	t->up_primary,
	up_primary,
	t->up,
	up,
	t->size,
	size,
	t->min_size,
	min_size,
	t->pg_num,
	pg_num,
	t->pg_num_pending,
	pg_num_pending,
	t->sort_bitwise,
	sort_bitwise,
	t->recovery_deletes,
	recovery_deletes,
	t->peering_crush_bucket_count,
	pi->peering_crush_bucket_count,
	t->peering_crush_bucket_target,
	pi->peering_crush_bucket_target,
	t->peering_crush_bucket_barrier,
	pi->peering_crush_bucket_barrier,
	t->peering_crush_mandatory_member,
	pi->peering_crush_mandatory_member,
	t->allows_ecoptimizations,
	pi->allows_ecoptimizations(),
	t->migrating_pgs,
	pi->migrating_pgs,
	prev_pgid)) {
    // 进入新区间时即使主节点未变也要重新投递。
    force_resend = true;
  }

  bool unpaused = false;
  bool should_be_paused = target_should_be_paused(t);
  // 仅从暂停变为可发送需要主动唤醒，进入暂停只更新状态。
  if (t->paused && !should_be_paused) {
    unpaused = true;
  }
  // 无论进入还是离开暂停，都要让后续发送检查看到新状态。
  if (t->paused != should_be_paused) {
    ldout(cct, 10) << __func__ << " paused " << t->paused
		   << " -> " << should_be_paused << dendl;
    t->paused = should_be_paused;
  }

  // 原始分组变化或相关服务成员变化都会使旧路由失效。
  bool legacy_change =
    t->pgid != pgid ||
      is_pg_changed(
	t->acting_primary, t->acting, acting_primary, acting,
	t->used_replica || any_change);
  bool split_or_merge = false;
  // 已有旧规模才检查拆分、合并源和合并目标。
  if (t->pg_num) {
    split_or_merge =
      prev_pgid.is_split(t->pg_num, pg_num, nullptr) ||
      prev_pgid.is_merge_source(t->pg_num, pg_num, nullptr) ||
      prev_pgid.is_merge_target(t->pg_num, pg_num);
  }

  // 需要刷新路由时一起更新分组、成员和规模，作为下一轮比较基准。
  if (legacy_change || split_or_merge || force_resend) {
    t->pgid = pgid;
    t->acting = std::move(acting);
    t->acting_primary = acting_primary;
    t->up_primary = up_primary;
    t->up = std::move(up);
    t->size = size;
    t->min_size = min_size;
    t->pg_num = pg_num;
    t->pg_num_mask = pg_num_mask;
    t->pg_num_pending = pg_num_pending;
    // 实际分组还需附带纠删码分片号才能写入请求。
    spg_t spgid(actual_pgid);
    // 映射变化后不能再信任拆分读预选的节点。
    if (t->flags & CEPH_OSD_FLAG_FORCE_OSD) {
      // A forced OSD gets one attempt.  Once the op's PG changes, fail it
      // with -EAGAIN if the caller asked for that (FAIL_ON_EAGAIN), otherwise
      // redrive it to the primary as if the OSD had returned -EAGAIN.
      // 要求上抛重试的子读借用缺池返回值，由上层识别并返回重试错误。
      if (t->flags & CEPH_OSD_FLAG_FAIL_ON_EAGAIN) {
        ldout(cct, 10) << __func__ << " forced osd." << t->osd
                       << " pg changed, acting " << t->acting
                       << ", FAIL_ON_EAGAIN set, returning POOL_DNE to trigger -EAGAIN"
                       << dendl;
        t->osd = -1;
        return RECALC_OP_TARGET_POOL_DNE;
      } else {
        ldout(cct, 10) << __func__ << " forced osd." << t->osd
                       << " pg changed, acting " << t->acting
                       << ", clearing direct read flags and redriving to primary"
                       << dendl;
        // Clear all direct read flags (EC_DIRECT_READ, BALANCE_READS, LOCALIZE_READS)
        // 允许回退时取消直读和强制节点，改由主节点接收。
        t->flags &= ~CEPH_OSD_FLAGS_DIRECT_READ;
        t->flags &= ~CEPH_OSD_FLAG_FORCE_OSD;
      }
    }
    // 纠删码池需要找出实际主节点对应的分片号。
    if (pi->is_erasure()) {
      // Optimized EC pools need to be careful when calculating the shard
      // because an OSD may have multiple shards and the primary shard
      // might not be the first one in the acting set. The lookup
      // therefore has to be done in primaryfirst order.
      std::vector<int> pg_temp = t->acting;
      // 临时映射可能把主节点排到前面，查找时使用相应顺序。
      if (osdmap->has_pgtemp(actual_pgid)) {
	pg_temp = osdmap->pgtemp_primaryfirst(*pi, t->acting);
      }
      if ((t->flags & CEPH_OSD_FLAG_FORCE_OSD) == 0) {
        // 遍历实际成员，找到主节点对应位置即可结束。
        for (uint8_t i = 0; i < t->acting.size(); ++i) {
          if (pg_temp[i] == acting_primary) {
            // 将找到的位置还原为原分片号，避免把列表下标直接当分片。
            spgid.reset_shard(osdmap->pgtemp_undo_primaryfirst(*pi, actual_pgid, shard_id_t(i)));
            break;
          }
        }
      }
    }
    // 缓存实际分片和区间属性，供发包与下一版映射比较。
    t->actual_pgid = spgid;
    t->sort_bitwise = sort_bitwise;
    t->recovery_deletes = recovery_deletes;
    t->peering_crush_bucket_count = pi->peering_crush_bucket_count;
    t->peering_crush_bucket_target = pi->peering_crush_bucket_target;
    t->peering_crush_bucket_barrier = pi->peering_crush_bucket_barrier;
    t->peering_crush_mandatory_member = pi->peering_crush_mandatory_member;
    t->allows_ecoptimizations = pi->allows_ecoptimizations();
    t->migrating_pgs = pi->migrating_pgs;
    ldout(cct, 10) << __func__ << " "
		   << " raw pgid " << pgid << " -> actual " << t->actual_pgid
		   << " acting " << t->acting
		   << " primary " << acting_primary << dendl;
    // 重新选择节点前清掉旧尝试的副本标记。
    t->used_replica = false;
    // 只有未指定节点、允许副本选择且有多个成员的复制池只读请求进入这里。
    if (!(t->flags & CEPH_OSD_FLAG_FORCE_OSD) && (t->flags & (CEPH_OSD_FLAG_BALANCE_READS |
                     CEPH_OSD_FLAG_LOCALIZE_READS)) &&
        !is_write && pi->is_replicated() && t->acting.size() > 1) {
      int osd;
      ceph_assert(is_read && t->acting[0] == acting_primary);
      // 随机均衡也可能抽到下标零，此时仍由主节点服务。
      if (t->flags & CEPH_OSD_FLAG_BALANCE_READS) {
	int p = rand() % t->acting.size();
	// 抽到非零下标才标记实际使用了副本。
	if (p)
	  t->used_replica = true;
	osd = t->acting[p];
	ldout(cct, 10) << " chose random osd." << osd << " of " << t->acting
		       << dendl;
      } else {
	// look for a local replica.  prefer the primary if the
	// distance is the same.
	int best = -1;
	int best_locality = 0;
	// 逐个比较客户端位置与各成员在放置层次中的共同祖先距离。
	for (unsigned i = 0; i < t->acting.size(); ++i) {
	  int locality = osdmap->crush->get_common_ancestor_distance(
		 cct, t->acting[i], crush_location);
	  ldout(cct, 20) << __func__ << " localize: rank " << i
			 << " osd." << t->acting[i]
			 << " locality " << locality << dendl;
	  // 首项兜底，已知距离优于未知距离，同距离保留先出现的成员。
	  if (i == 0 ||
	      (locality >= 0 && best_locality >= 0 &&
	       locality < best_locality) ||
	      (best_locality < 0 && locality >= 0)) {
	    best = i;
	    best_locality = locality;
	    // 只有非首成员成为更优选择时才标记走副本。
	    if (i)
	      t->used_replica = true;
	  }
	}
	ceph_assert(best >= 0);
	osd = t->acting[best];
      }
      t->osd = osd;
    // 无副本选择且未强制指定时使用实际主节点，可能暂时为负一。
    } else if (!(t->flags & CEPH_OSD_FLAG_FORCE_OSD)) {
      t->osd = acting_primary;
    }
  }
  // 路由失效、恢复发送和强制重发均须通知扫描方。
  if (legacy_change || unpaused || force_resend) {
    return RECALC_OP_TARGET_NEED_RESEND;
  }
  // 仅有拆分或合并时还要核对最低版本或主节点特性。
  if (split_or_merge &&
      (osdmap->require_osd_release >= ceph_release_t::luminous ||
       HAVE_FEATURE(osdmap->get_xinfo(acting_primary).features,
		    RESEND_ON_SPLIT))) {
    return RECALC_OP_TARGET_NEED_RESEND;
  }
  // 图版本前进本身不足以要求重发。
  return RECALC_OP_TARGET_NO_ACTION;
}

// 按计算出的节点取会话，此接口返回会话查找状态。
int Objecter::_map_session(op_target_t *target, snapid_t snap, OSDSession **s,
			   shunique_lock<ceph::shared_mutex>& sul)
{
  // 此处使用重算写回的节点号，不向上返回重算枚举值。
  _calc_target(target, snap);
  return _get_session(target->osd, s, sul);
}

// 在目标会话锁下建立事务号索引与请求反向指针。
void Objecter::_session_op_assign(OSDSession *to, Op *op)
{
  // to->lock is locked
  // 绑定前须已分配非零编号且没有旧会话。
  ceph_assert(op->session == NULL);
  ceph_assert(op->tid);

  // 除暂存会话外，绑定会增加会话引用，事务表本身只保存请求指针。
  get_session(to);
  op->session = to;
  to->ops[op->tid] = op;

  // 暂存请求计数会促使巡检继续索取新图。
  if (to->is_homeless()) {
    num_homeless_ops++;
  }

  ldout(cct, 15) << __func__ << " " << to->osd << " " << op->tid << dendl;
}

// 按请求摘除会话索引，重提时仍可复用请求本身。
void Objecter::_session_op_remove(OSDSession *from, Op *op)
{
  ceph_assert(op->session == from);
  // from->lock is locked

  // a route (or a hold) is of a session's PG
  // 反向指针清空前先归还旧路由上的在途状态。
  _op_retire(op);

  // 迁出暂存区或在其中结束时都要扣减暂存数。
  if (from->is_homeless()) {
    num_homeless_ops--;
  }

  // 要求原表确有该编号，防止重复解除绑定。
  size_t result = from->ops.erase(op->tid);
  ceph_assert(result != 0);
  // 放弃绑定引用后清空指针，下一次提交才能重新分配。
  put_session(from);
  op->session = NULL;

  ldout(cct, 15) << __func__ << " " << from->osd << " " << op->tid << dendl;
}

// 遍历事务表时原地摘除并返回下一个有效位置。
void Objecter::_session_op_remove(OSDSession *from, std::map<ceph_tid_t,Op*>::iterator& it)
{
  ceph_assert(it->second->session == from);
  // from->lock is locked

  // as above: no longer accounted for in from's routes (e.g. resubmitted,
  // after a pool migration redirect, possibly to another session)
  // 在擦除迭代器前撤销当前项的路由跟踪。
  _op_retire(it->second);

  // 遍历摘链同样要维护暂存总数，否则巡检会持续请求映射。
  if (from->is_homeless()) {
    num_homeless_ops--;
  }

  ldout(cct, 15) << __func__ << " " << from->osd << " " << it->second->tid << dendl;

  // 先解除反向绑定，擦除后不能再通过旧迭代器访问请求。
  it->second->session = NULL;
  it = from->ops.erase(it);
  put_session(from);
}

// 以长驻编号绑定注册，后续注册尝试可拥有不同事务号。
void Objecter::_session_linger_op_assign(OSDSession *to, LingerOp *op)
{
  // to lock is locked unique
  ceph_assert(op->session == NULL);

  // 暂时没有节点的长驻项也会驱动查图。
  if (to->is_homeless()) {
    num_homeless_ops++;
  }

  // 长驻项对非暂存会话的引用保留到迁移或注销。
  get_session(to);
  op->session = to;
  to->linger_ops[op->linger_id] = op;

  ldout(cct, 15) << __func__ << " " << to->osd << " " << op->linger_id
		 << dendl;
}

// 从旧会话摘除长驻注册，同时丢弃仅对旧连接有效的核记录。
void Objecter::_session_linger_op_remove(OSDSession *from, LingerOp *op)
{
  ceph_assert(from == op->session);
  // from->lock is locked unique

  // 离开暂存会话时与登记时的计数配对。
  if (from->is_homeless()) {
    num_homeless_ops--;
  }

  from->linger_ops.erase(op->linger_id);
  // (a core of that session's OSD)
  // 新会话必须按下一次实际注册的连接重新记录归属。
  op->registered_core.reset();
  put_session(from);
  op->session = NULL;

  ldout(cct, 15) << __func__ << " " << from->osd << " " << op->linger_id
		 << dendl;
}

// 命令结束或改投前先从原会话的命令表解绑。
void Objecter::_session_command_op_remove(OSDSession *from, CommandOp *op)
{
  ceph_assert(from == op->session);
  // from->lock is locked

  // 结束或迁出暂存命令时抵销绑定阶段的计数。
  if (from->is_homeless()) {
    num_homeless_ops--;
  }

  // 事务表删除后归还命令持有的会话引用。
  from->command_ops.erase(op->tid);
  put_session(from);
  op->session = NULL;

  ldout(cct, 15) << __func__ << " " << from->osd << " " << op->tid << dendl;
}

// 将已编号命令登记到独立命令表，供命令回复匹配。
void Objecter::_session_command_op_assign(OSDSession *to, CommandOp *op)
{
  // to->lock is locked
  ceph_assert(op->session == NULL);
  ceph_assert(op->tid);

  // 暂无目标的命令计入等待重映射的总数。
  if (to->is_homeless()) {
    num_homeless_ops++;
  }

  // 命令绑定真实会话时另持一份引用，暂存会话由实例保活。
  get_session(to);
  op->session = to;
  to->command_ops[op->tid] = op;

  ldout(cct, 15) << __func__ << " " << to->osd << " " << op->tid << dendl;
}

// 按完整区间变化重算长驻目标，必要时连同注册一起迁移。
int Objecter::_recalc_linger_op_target(LingerOp *linger_op,
				       shunique_lock<ceph::shared_mutex>& sul)
{
  // rwlock is locked unique

  // 传入真值让仅副本变化也有机会触发重新注册。
  int r = _calc_target(&linger_op->target, linger_op->snap, true);
  // 只有目标要求重发时才重新取会话，其余结果原样上交。
  if (r == RECALC_OP_TARGET_NEED_RESEND) {
    ldout(cct, 10) << "recalc_linger_op_target tid " << linger_op->linger_id
		   << " pgid " << linger_op->target.pgid
		   << " acting " << linger_op->target.acting << dendl;

    OSDSession *s = NULL;
    // 外层已持全局写锁，缺少目标会话时可直接创建。
    r = _get_session(linger_op->target.osd, &s, sul);
    ceph_assert(r == 0);

    // 目标会话未变也可能需要重发，此处仅决定是否搬移索引。
    if (linger_op->session != s) {
      // NB locking two sessions (s and linger_op->session) at the
      // same time here is only safe because we are the only one that
      // takes two, and we are holding rwlock for write.  We use
      // std::shared_mutex in OSDSession because lockdep doesn't know
      // that.
      // 全局写锁排除了并行迁移，新增目标锁保护新会话的注册表。
      unique_lock sl(s->lock);
      // 先解除旧注册归属，再用同一长驻编号建立新绑定。
      _session_linger_op_remove(linger_op->session, linger_op);
      _session_linger_op_assign(s, linger_op);
    }

    // 查找真实会话时取得的引用在这里归还，即使注册没有迁移。
    put_session(s);
    return RECALC_OP_TARGET_NEED_RESEND;
  }
  return r;
}

// 静默回收由长驻状态机接管的临时操作。
void Objecter::_cancel_linger_op(Op *op)
{
  ldout(cct, 15) << "cancel_op " << op->tid << dendl;

  ceph_assert(!op->should_resend);
  // 丢弃旧完成对象并抵销待通知计数，避免旧尝试推进新注册。
  if (op->has_completion()) {
    op->onfinish = nullptr;
    num_in_flight--;
  }

  // 共用普通收尾路径撤销计时器并摘链，带上下文预算的请求跳过额度归还。
  _finish_op(op, 0);
}

// 终结已记账的请求，调用方应已取走回调并清除查图记录。
void Objecter::_finish_op(Op *op, int r)
{
  ldout(cct, 15) << __func__ << " " << op->tid << dendl;

  // op->session->lock is locked unique or op->session is null

  // 共享上下文自行归还预算，普通请求仅归还一次已领取的额度。
  if (!op->ctx_budgeted && op->budget >= 0) {
    put_op_budget_bytes(op->budget);
    op->budget = -1;
  }

  // 超时回调自身正在执行时无需再撤销该事件。
  if (op->ontimeout && r != -ETIMEDOUT)
    timer.cancel_event(op->ontimeout);

  // 仍有会话绑定才摘除，部分失败路径已经提前解绑。
  if (op->session) {
    _session_op_remove(op->session, op);
  }

  logger->dec(l_osdc_op_active);

  // 查图索引不能继续保留已结束的事务。
  ceph_assert(check_latest_map_ops.find(op->tid) == check_latest_map_ops.end());

  ceph_assert(inflight_ops > 0);
  // 在最后一次释放引用前归还逻辑请求名额。
  inflight_ops--;

  op->put();
}

// 回收尚未绑定会话便被拒绝的请求，兼顾重提失败的情况。
void Objecter::_finish_unsent_op(Op *op)
{
  // rwlock is locked
  ldout(cct, 15) << __func__ << " " << op << dendl;
  ceph_assert(op->session == nullptr);

  // 即使尚未发送，限流阶段也可能已占用字节和操作数额度。
  if (!op->ctx_budgeted && op->budget >= 0) {
    put_op_budget_bytes(op->budget);
    op->budget = -1;
  }

  // 重提可能遗留上一次的定时事件，需要撤销。
  if (op->ontimeout) {
    timer.cancel_event(op->ontimeout);
    op->ontimeout = 0;
  }

  // 只有已取得在途名额的请求才能抵扣计数。
  if (op->inflight_accounted) {
    logger->dec(l_osdc_op_active);
    inflight_ops--;
  }

  op->put();
}

// 用当前路由和快照上下文为这一次尝试重新组装消息。
Objecter::MOSDOp *Objecter::_prepare_osd_op(Op *op)
{
  // rwlock is locked

  int flags = op->target.flags;
  // 声明客户端能识别重定向和池错误回复。
  flags |= CEPH_OSD_FLAG_KNOWN_REDIR;
  flags |= CEPH_OSD_FLAG_SUPPORTSPOOLEIO;

  // Nothing checks this any longer, but needed for compatibility with
  // pre-luminous osds
  // 这里请求落盘确认，回复路径假定只有一种确认，不再按确认位筛选回包。
  flags |= CEPH_OSD_FLAG_ONDISK;

  // 忽略容量限制的客户端同时向服务端传递强制标志。
  if (!honor_pool_full)
    flags |= CEPH_OSD_FLAG_FULL_FORCE;

  // 清除等待状态并刷新本次发送时间，供巡检判断滞留。
  op->target.paused = false;
  op->stamp = ceph::coarse_mono_clock::now();

  hobject_t hobj = op->target.get_hobj();
  // 消息同时携带对象标识、实际分片和发送时的映射版本。
  auto m = new MOSDOp(client_inc, op->tid,
		      hobj, op->target.actual_pgid,
		      osdmap->get_epoch(),
		      flags, op->features);

  // 读快照号与写快照序列及列表分别传递。
  m->set_snapid(op->snapid);
  m->set_snap_seq(op->snapc.seq);
  m->set_snaps(op->snapc.snaps);

  // 复制子操作，原请求保留内容供后续重发。
  m->ops = op->ops;
  m->set_mtime(op->mtime);
  // 尝试号从零开始，先写入消息再递增计数，回包应匹配计数减一。
  m->set_retry_attempt(op->attempts++);

  if (!op->trace.valid() && cct->_conf->osdc_blkin_trace_all) {
    op->trace.init("op", &trace_endpoint);
  }

  // 显式优先级为零时采用客户端配置。
  if (op->priority)
    m->set_priority(op->priority);
  else
    m->set_priority(cct->_conf->osd_client_op_priority);

  // 指定请求身份时随消息传递，不能只依赖本次事务号。
  if (op->reqid != osd_reqid_t()) {
    m->set_reqid(op->reqid);
  }

  if (op->otel_trace && op->otel_trace->IsValid()) {
     m->otel_trace = jspan_context(*op->otel_trace);
  }

  logger->inc(l_osdc_op_send);
  ssize_t sum = 0;
  for (unsigned i = 0; i < m->ops.size(); i++) {
    sum += m->ops[i].indata.length();
  }
  logger->inc(l_osdc_op_send_bytes, sum);

  return m;
}

// 每次尝试都重新检查退避和核路由，只有真正组包才推进尝试号。
void Objecter::_send_op(Op *op)
{
  // rwlock is locked
  // op->session->lock is locked

  // a previous send (or hold) of op (if any) is void
  // 同会话重发可能未经过摘链，先撤销上一轮路由占用。
  _op_retire(op);

  // backoff?
  // 退避范围以实际分片为第一层索引。
  auto p = op->session->backoffs.find(op->target.actual_pgid);
  if (p != op->session->backoffs.end()) {
    hobject_t hoid = op->target.get_hobj();
    // 先找起点不小于对象的位置，前一段也可能覆盖对象。
    auto q = p->second.lower_bound(hoid);
    // 若存在前驱，先检查它是否跨过当前对象位置。
    if (q != p->second.begin()) {
      --q;
      // 前一段已结束时回到原候选，区间右端不包含在内。
      if (hoid >= q->second.end) {
	++q;
      }
    }
    // 没有候选区间时直接继续选择连接。
    if (q != p->second.end()) {
      ldout(cct, 20) << __func__ << " ? " << q->first << " [" << q->second.begin
		     << "," << q->second.end << ")" << dendl;
      int r = cmp(hoid, q->second.begin);
      // 等于起点单独命中，因此起止相同也能阻挡指定对象。
      if (r == 0 || (r > 0 && hoid < q->second.end)) {
	ldout(cct, 10) << __func__ << " backoff " << op->target.actual_pgid
		       << " id " << q->second.id << " on " << hoid
		       << ", queuing " << op << " tid " << op->tid << dendl;
	// 请求仍留在会话表中，解除退避时再检查发送。
	return;
      }
    }
  }

  // the connection to send it on; or held, to let its PG switch to
  // another connection
  // 核切换可能暂存请求，空连接时等待放行路径接手。
  ConnectionRef con = _op_route_or_hold(op);
  // 已进入切换等待的请求保留事务表项，等排空或超时继续。
  if (!con) {
    return;
  }

  ceph_assert(op->tid > 0);
  // 此处才建立新的发送尝试并写入重试序号。
  MOSDOp *m = _prepare_osd_op(op);

  // 分片与消息不符时修正并清空旧编码，确保重新序列化。
  if (op->target.actual_pgid != m->get_spg()) {
    ldout(cct, 10) << __func__ << " " << op->tid << " pgid change from "
		   << m->get_spg() << " to " << op->target.actual_pgid
		   << ", updating and reencoding" << dendl;
    m->set_spg(op->target.actual_pgid);
    m->clear_payload();  // reencode
  }

  ldout(cct, 15) << "_send_op " << op->tid << " to "
		 << op->target.actual_pgid << " on osd." << op->session->osd
		 << dendl;

#if 0
  // preallocated rx ceph::buffer?
  if (op->con) {
    ldout(cct, 20) << " revoking rx ceph::buffer for " << op->tid << " on "
		   << op->con << dendl;
    op->con->revoke_rx_buffer(op->tid);
  }
  if (op->outbl &&
      op->ontimeout == 0 &&  // only post rx_buffer if no timeout; see #9582
      op->outbl->length()) {
    op->outbl->invalidate_crc();  // messenger writes through c_str()
    ldout(cct, 20) << " posting rx ceph::buffer for " << op->tid << " on " << con
		   << dendl;
    op->con = con;
    op->con->post_rx_buffer(op->tid, *op->outbl);
  }
#endif

  // 记下实际发送所用的会话代次。
  op->incarnation = op->session->incarnation;

  if (op->trace.valid()) {
    m->trace.init("op msg", nullptr, &op->trace);
  }
  // 消息交给连接后请求仍在表内，等待回复、取消或重新定位。
  con->send_message(m);
}

// 以字节估算复合操作的限流额度。
int Objecter::calc_op_budget(const bc::small_vector_base<OSDOp>& ops)
{
  int op_budget = 0;
  for (auto i = ops.begin(); i != ops.end(); ++i) {
    // 写操作按已有输入计费，读操作按可预估的输出规模计费。
    if (i->op.op & CEPH_OSD_OP_MODE_WR) {
      op_budget += i->indata.length();
    } else if (ceph_osd_op_mode_read(i->op.op)) {
      // 区间读取按声明长度估算，属性读取另按名称和值估算。
      if (ceph_osd_op_uses_extent(i->op.op)) {
        // 只累加正的区间长度，未知长度不在这里估算。
        if ((int64_t)i->op.extent.length > 0)
          op_budget += (int64_t)i->op.extent.length;
      } else if (ceph_osd_op_type_attr(i->op.op)) {
        // 属性读取将名称和属性值长度一起计入预算。
        op_budget += i->op.xattr.name_len + i->op.xattr.value_len;
      }
    }
  }
  return op_budget;
}

// 分别申请字节和请求数额度，阻塞前让出全局锁。
void Objecter::_throttle_op(Op *op,
			    shunique_lock<ceph::shared_mutex>& sul,
			    int op_budget)
{
  ceph_assert(sul && sul.mutex() == &rwlock);
  // 保存进入时的锁模式，等待后恢复调用方的持锁约束。
  bool locked_for_write = sul.owns_lock();

  // 未提供预计算额度时按子操作重新估算。
  if (!op_budget)
    op_budget = calc_op_budget(op->ops);
  // 立即申请失败才释放全局锁，允许其他请求完成并归还额度。
  if (!op_throttle_bytes.get_or_fail(op_budget)) { //couldn't take right now
    sul.unlock();
    op_throttle_bytes.get(op_budget);
    // 先前独占进入的调用方仍需写权限，否则恢复共享读取。
    if (locked_for_write)
      sul.lock();
    else
      sul.lock_shared();
  }
  // 此时已取得字节额度，还需为整个复合请求取得一个操作名额。
  if (!op_throttle_ops.get_or_fail(1)) { //couldn't take right now
    sul.unlock();
    op_throttle_ops.get(1);
    // 操作名额的等待也可能发生在已放锁重取过一次之后。
    if (locked_for_write)
      sul.lock();
    else
      sul.lock_shared();
  }
}

// 固定返回非负标记以跳过普通预算申请，这里没有实际扣取字节或操作名额。
int Objecter::take_linger_budget(LingerOp *info)
{
  return 1;
}

// 按子操作下标交付数据和返回码，并保留处理器抛出的错误。
bs::error_code Objecter::process_op_reply_handlers(Op *op, const vector<OSDOp>& out_ops) {
  // 请求端四组输出槽必须与原请求的子操作数对齐。
  ceph_assert(op->ops.size() == op->out_bl.size());
  ceph_assert(op->ops.size() == op->out_rval.size());
  ceph_assert(op->ops.size() == op->out_ec.size());
  ceph_assert(op->ops.size() == op->out_handler.size());
  auto pb = op->out_bl.begin();
  auto pr = op->out_rval.begin();
  auto pe = op->out_ec.begin();
  auto ph = op->out_handler.begin();
  ceph_assert(op->out_bl.size() == op->out_rval.size());
  ceph_assert(op->out_bl.size() == op->out_handler.size());
  auto p = out_ops.begin();
  // Propagates handler error to Op::completion. In the event of
  // multiple handler errors, the most recent wins.
  bs::error_code handler_error;
  // Holds OSD error code, so handlers downstream of a failing op are
  // made aware of it.
  bs::error_code first_osd_error;
  // 只处理回复项和请求槽共同覆盖的前缀，任意一端耗尽即停止。
  for (unsigned i = 0;
       p != out_ops.end() && pb != op->out_bl.end();
       ++i, ++p, ++pb, ++pr, ++pe, ++ph) {
    ldout(cct, 10) << " op " << i << " rval " << p->rval
		   << " len " << p->outdata.length() << dendl;
    // Track when we get an OSD error and supply it to subsequent
    // handlers so they won't attempt to operate on data that isn't
    // there.
    // 记住首个服务端错误，后续处理器也能看到此前的失败。
    if (!first_osd_error && (p->rval < 0)) {
      first_osd_error = bs::error_code(-p->rval, osd_category());
    }
    // 仅向调用方提供的缓冲区交付当前子操作的数据。
    if (*pb)
      **pb = p->outdata;
    // set rval before running handlers so that handlers
    // can change it if e.g. decoding fails
    // 整数结果转换为本机错误码，结构化错误使用存储服务错误类别。
    if (*pr)
      **pr = ceph_to_hostos_errno(p->rval);
    // 每个错误槽反映自身子操作的结果，和处理器收到的累计错误不同。
    if (*pe)
      **pe = p->rval < 0 ? bs::error_code(-p->rval, osd_category()) :
	bs::error_code();
    // 仅安装了解码处理器的槽需要执行额外回调。
    if (*ph) {
      try {
	bs::error_code e;
	// 此前已有失败时优先交付首错，不能被后续成功覆盖。
	if (first_osd_error) {
	  e = first_osd_error;
	} else if (p->rval < 0) {
	  e = bs::error_code(-p->rval, osd_category());
	}
	// 一次性消费处理器，同时传递累计错误、当前返回值和数据。
	std::move((*ph))(e, p->rval, p->outdata);
      // 系统异常保留具体错误类别，后续子操作仍可继续处理。
      } catch (const bs::system_error& e) {
	ldout(cct, 10) << "ERROR: tid " << op->tid << ": handler function threw "
		       << e.what() << dendl;
	handler_error = e.code();
	if (*pe) {
	  **pe = e.code();
	}
	// 仅在整数槽原本成功时写入处理异常，保留已有非零结果。
	if (*pr && **pr == 0) {
	  **pr = ceph::from_error_code(e.code());
	}
      // 其他标准异常统一映射为处理失败和输入输出错误。
      } catch (const std::exception& e) {
	ldout(cct, 0) << "ERROR: tid " << op->tid << ": handler function threw "
		      << e.what() << dendl;
	handler_error = osdc_errc::handler_failed;
	if (*pe) {
	  **pe = osdc_errc::handler_failed;
	}
	// 未分类异常也只改写原先为零的整数结果。
	if (*pr && **pr == 0) {
	  **pr = -EIO;
	}
      }
    }
  }

  // 多个处理器抛错时返回最后一次异常，服务端总结果另行取得。
  return handler_error;
}


// 先处理事务回复，再检查该回复是否放行了等待切核的请求。
void Objecter::handle_osd_op_reply(cref_t<MOSDOpReply> m)
{
  // 从未使用核提示时省去保存会话和二次取锁。
  if (!core_hints_used) {
    _handle_osd_op_reply(std::move(m));
    return;
  }
  // the reply may drain a PG's ops, ending its hold: the held ops are
  // sent once the reply is handled, and the locks are released. (Also
  // keeps the session alive meanwhile.)
  // 消息即将移交，先保留连接私有引用以跨越请求摘链。
  auto priv = m->get_connection()->get_priv();
  // 内层可能提前返回或移走请求，外层仍要检查原会话的等待状态。
  _handle_osd_op_reply(std::move(m));
  if (auto s = static_cast<OSDSession*>(priv.get()); s) {
    // 此时内部处理函数已经释放原有锁，可重新按顺序取锁。
    release_drained_holds(s);
  }
}

// 依次校验连接、事务和尝试号，再决定重提或交付结果。
void Objecter::_handle_osd_op_reply(cref_t<MOSDOpReply> m)
{
  ldout(cct, 10) << "in handle_osd_op_reply" << dendl;

  // get pio
  ceph_tid_t tid = m->get_tid();

  shunique_lock sul(rwlock, std::defer_lock);
  // 迁移重定向会推进共享水位并搬移多会话请求，入口即取独占锁。
  if (m->is_redirect_reply() && m->get_redirect().is_pool_migration()) {
    // Pool migration redirect - Exclusive lock required
    sul.lock();
  } else {
    // Normal path - Shared lock
    // 普通回复只需稳定全局映射，事务表另由会话锁保护。
    sul.lock_shared();
  }
  // 关停期间不再接管回包。
  if (!initialized) {
    return;
  }

  ConnectionRef con = m->get_connection();
  auto priv = con->get_priv();
  auto s = static_cast<OSDSession*>(priv.get());
  // 旧连接关闭后可能已解除会话关联，直接丢弃。
  if (!s) {
    ldout(cct, 7) << __func__ << " no session on con " << con << dendl;
    return;
  }

  // 会话锁串行化回包、重发和取消对同一事务的修改。
  unique_lock sl(s->lock);
  // 私有引用只能保活会话，仍要核实来源是当前主连接或该会话仍持有的核连接。
  if (!s->owns_con(con)) {
    ldout(cct, 7) << __func__ << " no session on con " << con << dendl;
    sl.unlock();
    return;
  }

  // 事务号只在接收连接对应的会话表中查找。
  map<ceph_tid_t, Op *>::iterator iter = s->ops.find(tid);
  // 未命中事务表时没有可写的用户输出，不能再走正常完成。
  if (iter == s->ops.end()) {
    ldout(cct, 7) << "handle_osd_op_reply " << tid
		  << (m->is_ondisk() ? " ondisk" : (m->is_onnvram() ?
						    " onnvram" : " ack"))
		  << " ... stray" << dendl;
    // the answer to a canceled op?
    // 请求可能已取消或迁出，仅尝试消除取消遗留的路由等待。
    _op_answered_late(s, tid);
    sl.unlock();
    return;
  }

  ldout(cct, 7) << "handle_osd_op_reply " << tid
		<< (m->is_ondisk() ? " ondisk" :
		    (m->is_onnvram() ? " onnvram" : " ack"))
		<< " uv " << m->get_user_version()
		<< " in " << m->get_pg()
		<< " attempt " << m->get_retry_attempt()
		<< dendl;
  Op *op = iter->second;
  op->trace.event("osd op reply");

  if (retry_writes_after_first_reply && op->attempts == 1 &&
      (op->target.flags & CEPH_OSD_FLAG_WRITE)) {
    ldout(cct, 7) << "retrying write after first reply: " << tid << dendl;
    if (op->has_completion()) {
      num_in_flight--;
    }
    _session_op_remove(s, op);
    sl.unlock();

    _op_submit(op, sul, NULL);
    return;
  }

  // 对端提供非负尝试号时才能排除同编号的旧回复。
  if (m->get_retry_attempt() >= 0) {
    // 发包后计数已加一，旧轮次不得覆盖新尝试的输出。
    if (m->get_retry_attempt() != (op->attempts - 1)) {
      ldout(cct, 7) << " ignoring reply from attempt "
		    << m->get_retry_attempt()
		    << " from " << m->get_source_inst()
		    << "; last attempt " << (op->attempts - 1) << " sent to "
		    << op->session->con->get_peer_addr() << dendl;
      sl.unlock();
      return;
    }
  } else {
    // 旧对端没有回传尝试号，连接和事务匹配后仍会接收这条回复。
    // we don't know the request attempt because the server is old, so
    // just accept this one.  we may do ACK callbacks we shouldn't
    // have, but that is better than doing callbacks out of order.
  }

  // 轮次不符的回复已退出，尝试号为负时跳过了比较，仍会检查核提示。
  if (core_cfg.enabled) {
    if (const auto& hint = m->get_core_hint(); hint) {
      // 提示绑定当前实际分片，后续发送时才根据排空状态选择连接。
      _session_apply_core_hint(s, op->target.actual_pgid, *hint);
    }
  }

  int rc = m->get_result();

  // 强制分片读遇迁移重定向时改走重试策略，不能沿旧分片直接改池。
  if (m->is_redirect_reply() && m->get_redirect().is_pool_migration() &&
      (op->target.flags & CEPH_OSD_FLAG_FORCE_OSD)) {
    // A direct read is planned for the shards of the pool that it was sent
    // to, and resent unrouted it would go to the same shard: it takes the
    // -EAGAIN path, as a direct read does when its PG changes. The cached
    // watermark is left alone: the read is routed again, and if the source
    // primary redirects it, that moves the watermark on the path below.
    ldout(cct, 5) << " got pool migration redirect for direct read" << dendl;
    rc = -EAGAIN;
  } else if (m->is_redirect_reply()) {
    ldout(cct, 5) << " got redirect reply; redirecting" << dendl;
    const request_redirect_t& r = m->get_redirect();

    // 迁移水位可能一次覆盖多个在途对象，需要跨会话收集。
    if (r.is_pool_migration()) {
      //Pool migration is redirecting request to the
      //target pool because the object has been migrated

      // Calculate previous and new watermark
      hobject_t previous_watermark;
      hobject_t new_watermark;
      std::list<Op*> retry;
      {
        // 先读取旧边界，收集完受影响请求后再推进缓存。
        const auto& it = pool_migration_watermarks.find(m->get_pg());
        if (it != pool_migration_watermarks.end()) {
          previous_watermark = it->second;
        }
      }
      // 从重定向信息解出新的对象排序边界。
      r.update_migration_watermark(new_watermark);
      // Resend every op for this PG, on any session, whose object is between
      // the cached watermark and the new one, this op included. A late reply
      // to a removed op is ignored as stray or by the retry attempt check.
      //
      // Exclusive rwlock is required to:
      // 1. Ensure safe update of pool_migration_watermark
      // 2. Prevent new I/Os racing with this completion and using
      //    the old watermark after the session lock is released
      // 3. Permit linger ops to be moved between sessions
      bool found = false;
      ldout(cct, 15) << __func__ << " redirect for " << op->target.target_oid << " previous=" << previous_watermark << " new=" << new_watermark << dendl;
      // 调用方逐个锁住来源会话，收集过程会直接擦除命中项。
      auto collect = [&](OSDSession *from) {
        // from->lock is locked
        for (auto it = from->ops.begin(); it != from->ops.end(); ) {
          // 先限定实际分组，再以完整对象标识判断是否跨过水位。
          if (it->second->target.actual_pgid.pgid == m->get_pg()) {
            auto hobj = it->second->target.get_hobj(it->second->target.pgid);
            // 仅收集旧边界至新边界之间的对象，包含左端而排除右端。
            if (previous_watermark.get_head() <= hobj && hobj < new_watermark.get_head()) {
              ldout(cct, 20) << __func__ << " found for retrying " << it->second->tid << " " << it->second->target.get_hobj()
                             << " on osd." << from->osd << dendl;
              // 批量摘链时仅对带完成对象的请求调整待通知计数。
              if (it->second->has_completion())
                num_in_flight--;
              retry.push_back(it->second);
              // 标记触发本次重定向的请求是否已被批量收走。
              if (it->second == op) {
                found = true;
              }
              // 摘链同时推进迭代器，旧会话随后不再持有这次尝试的索引。
              _session_op_remove(from, it);
            } else {
              ldout(cct, 20) << __func__ << " not retrying " << it->second->tid << " " << it->second->target.get_hobj() << dendl;
              ++it;
            }
          } else {
            ++it;
          }
        }
      };
      collect(s);
      // 水位未覆盖触发请求也必须单独重试，否则它将一直等待。
      if (!found) {
        // Its object is already below the cached watermark, but it was sent
        // to the source PG, on an older map say: retry it on its own.
        ldout(cct, 15) << __func__ << " redirect for " << op->tid
                       << " outside [" << previous_watermark << ","
                       << new_watermark << "), retrying it alone" << dendl;
        if (op->has_completion())
          num_in_flight--;
        retry.push_back(op);
        _session_op_remove(s, op);
      }
      // 放开当前会话再扫描其余会话，全局写锁仍阻止并发重映射。
      sl.unlock();

      // In-range ops on other sessions (reads on replicas, writes on an old
      // primary's session) would otherwise reach the target after newer ops.
      // rwlock keeps new ops out; one session lock is held at a time.
      // 副本读可能落在不同节点，跳过已收集的当前会话。
      for (auto& p : osd_sessions) {
        OSDSession *other = p.second;
        if (other == s) {
          continue;
        }
        // 每次只锁一个来源会话，收集完即释放再检查下一个。
        unique_lock osl(other->lock);
        collect(other);
      }
      {
        // 暂无目标的请求也可能落在本轮迁移区间。
        unique_lock hsl(homeless_session->lock);
        collect(homeless_session);
      }
      // Resend in submission order, whichever session each op came from.
      // 跨会话收集打乱了顺序，重提前按原事务号排序。
      retry.sort([](const Op *a, const Op *b) { return a->tid < b->tid; });

      // Redirects from different sessions can arrive out of order, so only
      // ever move the cached watermark forward.
      {
        hobject_t& cached = pool_migration_watermarks[m->get_pg()];
        // 水位只向前推进，乱序到达的旧提示不能使其回退。
        if (cached < new_watermark) {
          cached = new_watermark;
        }
      }

      // 使用已更新的水位依次重算去向，沿用原事务号。
      for (auto& it : retry) {
        _op_submit(it, sul, NULL);
      }
      retry.clear();

      // Check if linger ops need moving to a different session.
      // If they are moved then the routing for future requests
      // is updated, they will also need to be resent to
      // reconnect
      auto lp = s->linger_ops.begin();
      // 另查本会话长驻注册，重算可能把当前项移到另一会话。
      while (lp != s->linger_ops.end()) {
        auto linger_op = lp->second;
        ++lp;
        // _recalc_linger_op_target may touch linger_ops, prevent
        // iterator invalidation
        rc = _recalc_linger_op_target(linger_op, sul);
        // 只有明确要求重发时才重新发起注册。
        if (rc == RECALC_OP_TARGET_NEED_RESEND) {
          ldout(cct, 20) << __func__ << " resending linger " << linger_op << dendl;
          // 长驻目标受水位影响时重新建立注册操作。
          _send_linger(linger_op, sul);
        }
      }
    } else {
      if (op->has_completion())
        num_in_flight--;
      // 普通重定向只摘除当前事务，放开旧会话锁后重新提交。
      _session_op_remove(s, op);
      sl.unlock();

      // FIXME: two redirects could race and reorder

      // 清零编号使下一轮领取新号，旧号回复不能完成新事务。
      op->tid = 0;
      r.combine_with_locator(op->target.target_oloc,
			     op->target.target_oid.name);
      // 重提时标注已重定向并跳过缓存和覆盖层选择。
      op->target.flags |= (CEPH_OSD_FLAG_REDIRECTED |
			   CEPH_OSD_FLAG_IGNORE_CACHE |
			   CEPH_OSD_FLAG_IGNORE_OVERLAY);
      // 从内部提交入口重新寻址，保留首次申请的预算与期限。
      _op_submit(op, sul, NULL);
    }
    return;
  }

  if (op->target.flags & (CEPH_OSD_FLAG_BALANCE_READS |
			  CEPH_OSD_FLAG_LOCALIZE_READS)) {
    if (rc == -EAGAIN) {
      logger->inc(l_osdc_replica_read_bounced);
    } else {
      logger->inc(l_osdc_replica_read_completed);
    }
  }

  // 未设置 FAIL_ON_EAGAIN 才在这里重提，否则把错误交给本次请求的完成路径。
  if (rc == -EAGAIN && (op->target.flags & CEPH_OSD_FLAG_FAIL_ON_EAGAIN) == 0) {
    ldout(cct, 7) << " got -EAGAIN, resubmitting" << dendl;
    // 此轮保留最终回调供重提使用，先调整待通知计数。
    if (op->has_completion())
      num_in_flight--;
    // 解除旧绑定并放锁，防止重提再次锁住同一会话。
    _session_op_remove(s, op);
    sl.unlock();

    // 换号并撤销直读选择，旧回复只能沿旧编号查找。
    op->tid = 0;
    op->target.flags &= ~CEPH_OSD_FLAGS_DIRECT_READ;

    // If IGNORE_EAGAIN is not set and FORCE_OSD is set, the implication is
    // that it is safe to redrive the IO to the primary, without any balanced
    // read flag.
    op->target.flags &= ~CEPH_OSD_FLAG_FORCE_OSD;
    // 清掉请求保存的旧分组，让同一版图上的重算也能重新选择主节点。
    op->target.pgid = pg_t();
    // 原请求再次进入会话分配，当前回复不交给业务回调。
    _op_submit(op, sul, NULL);
    return;
  }

  // 结果已确定，放开全局锁后仍由会话锁保护输出交付。
  sul.unlock();

  // 按需回填对象用户版本、回复图版本和消息数据偏移。
  if (op->objver)
    *op->objver = m->get_user_version();
  // 输出的是对端回复携带的映射版本，可能与本地当前版本不同。
  if (op->reply_epoch)
    *op->reply_epoch = m->get_map_epoch();
  // 数据偏移取自消息头，独立于各子操作的读取长度。
  if (op->data_offset)
    *op->data_offset = m->get_header().data_off;

  // got data?
  // 整体数据缓冲区与各子操作的输出槽分别交付。
  if (op->outbl) {
#if 0
    if (op->con)
      op->con->revoke_rx_buffer(op->tid);
#endif
    auto& bl = m->get_data();
    // 长度相等且回复至多一段时尝试复用调用方已有存储。
    if (op->outbl->length() == bl.length() &&
	bl.get_num_buffers() <= 1) {
      // this is here to keep previous users to *relied* on getting data
      // read into existing buffers happy.  Notably,
      // libradosstriper::RadosStriperImpl::aio_read().
      ldout(cct,10) << __func__ << " copying resulting " << bl.length()
		    << " into existing ceph::buffer of length " << op->outbl->length()
		    << dendl;
      cb::list t;
      t = std::move(*op->outbl);
      // 直接覆盖底层字节前先使缓存校验值失效。
      t.invalidate_crc();  // we're overwriting the raw buffers via c_str()
      bl.begin().copy(bl.length(), t.c_str());
      op->outbl->substr_of(t, 0, bl.length());
    } else {
      // 其余情况直接接收回复缓冲链。
      *op->outbl = m->get_data();
    }
    // 清除交付指针，防止后续路径再次写入。
    op->outbl = 0;
  }

  // per-op result demuxing
  auto& out_ops = m->get_ops();

  // 数量不符只记录差异，处理器按双方实际共有的项数遍历。
  if (out_ops.size() != op->ops.size())
    ldout(cct, 0) << "WARNING: tid " << op->tid << " reply ops " << out_ops
		  << " != request ops " << op->ops
		  << " from " << m->get_source_inst() << dendl;

  // 先运行子操作处理器，再把解码错误与总结果合并。
  bs::error_code handler_error = process_op_reply_handlers(op, out_ops);

  logger->inc(l_osdc_op_reply);
  logger->tinc(l_osdc_op_latency, ceph::coarse_mono_time::clock::now() - op->stamp);
  logger->set(l_osdc_op_inflight, num_in_flight);

  // This function unlocks sl.
  // 移交仍持有的会话锁，由最终完成路径决定解锁时机。
  complete_op_reply(op, handler_error, s, sl, rc);
}

// 在会话锁内摘除事务，有对象名时再按本会话的锁槽串行分派完成通知。
void Objecter::complete_op_reply(Op *op, bs::error_code handler_error, OSDSession *s, unique_lock<std::shared_mutex> &sl, int rc) {

  // NOTE: we assume that since we only request ONDISK ever we will
  // only ever get back one (type of) ack ever.
  decltype(op->onfinish) onfinish;
  // 取走唯一完成对象，释放请求后仍可安全分派。
  if (op->has_completion()) {
    num_in_flight--;
    onfinish = std::move(op->onfinish);
    op->onfinish = nullptr;
  }
  /* get it before we call _finish_op() */
  // 请求销毁前根据基础对象名选好延迟加锁的锁槽。
  auto completion_lock = s->get_lock(op->target.base_oid);

  ldout(cct, 15) << "handle_osd_op_reply completed tid " << op->tid << dendl;
  // 零值让收尾路径按非超时处理，最终结果还要结合返回码和处理器错误。
  _finish_op(op, 0);

  ldout(cct, 5) << num_in_flight << " in flight" << dendl;

  // serialize completions
  // 持会话锁取得对象锁，保证同槽完成分派不能在交接处越序。
  if (completion_lock.mutex()) {
    completion_lock.lock();
  }
  // 释放会话锁后执行完成分派，其他事务可以继续访问会话。
  sl.unlock();

  // do callbacks
  // Context 直接接收整数，普通函数对象直接接收错误码，Asio 处理器经关联执行器接收错误码。
  if (Op::has_completion(onfinish)) {
    // 仅当原返回码为零且处理器报错时，才把整数结果改为输入输出错误。
    if (rc == 0 && handler_error) {
      Op::complete(std::move(onfinish), handler_error, -EIO, service.get_executor());
    // 非零结果即使是正的字节数也原样交给整数接口，错误码接口收到处理器错误。
    } else if (handler_error) {
      Op::complete(std::move(onfinish), handler_error, rc, service.get_executor());
    } else {
      // 没有本地处理异常时按服务端返回码生成错误对象。
      Op::complete(std::move(onfinish), osdcode(rc), rc, service.get_executor());
    }
  }
  // 分派结束即可释放锁槽，异步执行器中的工作可能尚未运行。
  if (completion_lock.mutex()) {
    completion_lock.unlock();
  }
}

// 按会话维护服务端退避区间，并在解除后重试对应对象。
void Objecter::handle_osd_backoff(cref_t<MOSDBackoff> m)
{
  ldout(cct, 10) << __func__ << " " << *m << dendl;
  // 全局共享锁稳定会话集合，停机后直接忽略消息。
  shunique_lock sul(rwlock, ceph::acquire_shared);
  if (!initialized) {
    return;
  }

  ConnectionRef con = m->get_connection();
  auto priv = con->get_priv();
  auto s = static_cast<OSDSession*>(priv.get());
  // 旧连接已解绑时无法归属退避记录。
  if (!s) {
    ldout(cct, 7) << __func__ << " no session on con " << con << dendl;
    return;
  }

  // 暂持会话引用直到处理和解锁完成。
  get_session(s);

  // 在同一会话锁内核验来源并修改范围表，与发送检查互斥。
  unique_lock sl(s->lock);
  // 在会话锁下复核连接，过期消息需同时归还临时引用。
  if (!s->owns_con(con)) {
    ldout(cct, 7) << __func__ << " no session on con " << con << dendl;
    sl.unlock();
    put_session(s);
    return;
  }
  // 此实现只支持主连接退避，专用核连接收到退避会中止。
  if (con != s->con) {
    // On a core connection (objecter_use_osd_core_hints). The OSD keeps a
    // backoff in the session of the connection it came on, numbering it
    // per session. Here, the backoffs of all of an OSD's connections share
    // the OSDSession's maps (backoffs_by_id is keyed by id alone), and a
    // core connection's reset would not forget its backoffs. Not
    // supported: no OSD that hints cores sends backoffs (Crimson does not
    // implement them).
    lderr(cct) << __func__ << " osd." << s->osd
               << " sent a backoff on a core connection: " << *m << dendl;
    ceph_abort_msg("OSD backoffs on core connections are not implemented");
  }

  switch (m->op) {
  case CEPH_OSD_BACKOFF_OP_BLOCK:
    {
      // register
      // 按分片和起点建立范围索引，另按编号保留解除时的反查指针。
      OSDBackoff& b = s->backoffs[m->pgid][m->begin];
      s->backoffs_by_id.insert(make_pair(m->id, &b));
      b.pgid = m->pgid;
      b.id = m->id;
      b.begin = m->begin;
      b.end = m->end;

      // ack with original backoff's epoch so that the osd can discard this if
      // there was a pg split.
      // 先安装本地阻挡，再用原映射版本、编号和范围确认。
      auto r = new MOSDBackoff(m->pgid, m->map_epoch,
			       CEPH_OSD_BACKOFF_OP_ACK_BLOCK,
			       m->id, m->begin, m->end);
      // this priority must match the MOSDOps from _prepare_osd_op
      r->set_priority(cct->_conf->osd_client_op_priority);
      // 确认消息沿发来退避的连接返回。
      con->send_message(r);
    }
    break;

  case CEPH_OSD_BACKOFF_OP_UNBLOCK:
    {
      // 解除消息按编号查原记录，未知编号不会触发重发扫描。
      auto p = s->backoffs_by_id.find(m->id);
      if (p != s->backoffs_by_id.end()) {
	OSDBackoff *b = p->second;
	// 两端都不一致才记录范围差异，后面仍按已保存的起点删除。
	if (b->begin != m->begin &&
	    b->end != m->end) {
	  lderr(cct) << __func__ << " got " << m->pgid << " id " << m->id
		     << " unblock on ["
		     << m->begin << "," << m->end << ") but backoff is ["
		     << b->begin << "," << b->end << ")" << dendl;
	  // hrmpf, unblock it anyway.
	}
	ldout(cct, 10) << __func__ << " unblock backoff " << b->pgid
		       << " id " << b->id
		       << " [" << b->begin << "," << b->end
		       << ")" << dendl;
	// 用原分片和起点擦除范围，再清理空分片及编号索引。
	auto spgp = s->backoffs.find(b->pgid);
	ceph_assert(spgp != s->backoffs.end());
	spgp->second.erase(b->begin);
	// 最后一条区间移除后删掉空的分片索引。
	if (spgp->second.empty()) {
	  s->backoffs.erase(spgp);
	}
	s->backoffs_by_id.erase(p);

	// check for any ops to resend
	// 逐项筛选解除消息指向的分片和对象范围。
	for (auto& q : s->ops) {
	  // 同一会话可服务多个分片，只检查消息指向的那一个。
	  if (q.second->target.actual_pgid == m->pgid) {
	    int r = q.second->target.contained_by(m->begin, m->end);
	    ldout(cct, 20) << __func__ <<  " contained_by " << r << " on "
			   << q.second->target.get_hobj() << dendl;
	    if (r) {
	      // 重新经过发送入口，其他退避区间仍可能阻挡本次尝试。
	      _send_op(q.second);
	    }
	  }
	}
      } else {
	lderr(cct) << __func__ << " " << m->pgid << " id " << m->id
		   << " unblock on ["
		   << m->begin << "," << m->end << ") but backoff dne" << dendl;
      }
    }
    break;

  default:
    ldout(cct, 10) << __func__ << " unrecognized op " << (int)m->op << dendl;
  }

  sul.unlock();
  sl.unlock();

  // 两把锁均已释放，再归还临时会话引用。
  put_session(s);
}

// 从原始哈希位置重设列举游标，同时缓存当前实际分组。
uint32_t Objecter::list_nobjects_seek(NListContext *list_context,
				      uint32_t pos)
{
  shared_lock rl(rwlock);
  list_context->pos = hobject_t(object_t(), string(), CEPH_NOSNAP,
				pos, list_context->pool_id, string());
  ldout(cct, 10) << __func__ << " " << list_context
		 << " pos " << pos << " -> " << list_context->pos << dendl;
  // 按本版图折算分组号，返回值仍保留调用方给出的原位置。
  pg_t actual = osdmap->raw_pg_to_pg(pg_t(pos, list_context->pool_id));
  list_context->current_pg = actual.ps();
  list_context->at_end_of_pool = false;
  return pos;
}

// 用完整对象游标恢复按位排序列举，返回本版实际分组号。
uint32_t Objecter::list_nobjects_seek(NListContext *list_context,
				      const hobject_t& cursor)
{
  shared_lock rl(rwlock);
  ldout(cct, 10) << "list_nobjects_seek " << list_context << dendl;
  list_context->pos = cursor;
  // 重定位后清除之前遍历到池尾的状态。
  list_context->at_end_of_pool = false;
  pg_t actual = osdmap->raw_pg_to_pg(pg_t(cursor.get_hash(), list_context->pool_id));
  list_context->current_pg = actual.ps();
  list_context->sort_bitwise = true;
  return list_context->current_pg;
}

// 返回下一个尚未交付的对象位置，不能跳过已预取的条目。
void Objecter::list_nobjects_get_cursor(NListContext *list_context,
                                        hobject_t *cursor)
{
  shared_lock rl(rwlock);
  // 缓冲为空时直接使用服务端续读位置。
  if (list_context->list.empty()) {
    *cursor = list_context->pos;
  } else {
    const librados::ListObjectImpl& entry = list_context->list.front();
    // 非空时从队首重建游标，显式定位键优先于对象名。
    const string *key = (entry.locator.empty() ? &entry.oid : &entry.locator);
    uint32_t h = osdmap->get_pg_pool(list_context->pool_id)->hash_key(*key, entry.nspace);
    *cursor = hobject_t(entry.oid, entry.locator, list_context->pool_snap_seq, h, list_context->pool_id, entry.nspace);
  }
}

// 根据列举阶段选择池和分组，使用上下文预算连续分页。
void Objecter::list_nobjects(NListContext *list_context, Context *onfinish)
{
  ldout(cct, 10) << __func__ << " pool_id " << list_context->pool_id
		 << " pool_snap_seq " << list_context->pool_snap_seq
		 << " max_entries " << list_context->max_entries
		 << " list_context " << list_context
		 << " onfinish " << onfinish
		 << " current_pg " << list_context->current_pg
		 << " pos " << list_context->pos << dendl;

  // 共享锁覆盖阶段选池和分组计算，真正提交前释放。
  shared_lock rl(rwlock);
  const pg_pool_t *pool = osdmap->get_pg_pool(list_context->pool_id);
  // 池消失时放开映射锁并归还分页预算，再报告缺项。
  if (!pool) { // pool is gone
    rl.unlock();
    put_nlist_context_budget(list_context);
    onfinish->complete(-ENOENT);
    return;
  }

  // 迁移期间分三轮读取，避免对象在两池间移动时漏列。
  if (pool->is_migrating()) {
    switch (list_context->current_stage) {
      case NListContext::TGT_READ: //case 0  when you set up for a pool migration read, then start with loading the state of the tgt pool
        {
          // A client that opened an old source pool by name holds a stub
          // that may not be the current migration source pool.
          // 从源池入口追到目标，直接访问目标时沿用当前池号。
          int64_t tip_id = pool->is_migration_src()
                           ? *pool->migration_target
                           : list_context->pool_id;
          const pg_pool_t *tip = osdmap->get_pg_pool(tip_id);
          list_context->tgt_pool_id = tip_id;
          // 由目标的反向指针确定源池，没有指针时沿用目标号。
          if (tip && tip->migration_src) {
            list_context->src_pool_id = *tip->migration_src;
          } else {
            list_context->src_pool_id = tip_id;
          }
        }
        pool = osdmap->get_pg_pool(list_context->tgt_pool_id); //set the pool to the tgt pool
        list_context->pool_id = list_context->tgt_pool_id;
        break;

      // 第二阶段使用源池自己的分组配置。
      case NListContext::SRC_READ://Next load the state of src pool
        pool = osdmap->get_pg_pool(list_context->src_pool_id); //Change the pool to the src pool
        list_context->pool_id = list_context->src_pool_id;
        break;

      // 最后一轮重读目标，收集前两轮之间迁走的对象。
      case NListContext::TGT_SECOND_READ: //finaly load the tgt pool again to catch any objects that have moved during the read
        pool = osdmap->get_pg_pool(list_context->tgt_pool_id); //set the pool to the tgt pool
        list_context->pool_id = list_context->tgt_pool_id;
        break;
    }
    // 链上所需池缺失时终止本轮并释放共享额度。
    if (!pool) { // a pool in the migration chain is gone
      rl.unlock();
      put_nlist_context_budget(list_context);
      onfinish->complete(-ENOENT);
      return;
    }
  }

  ldout(cct, 10) << "Starting to read pool: " << list_context->pool_id << " at pos: " << list_context->pos << dendl;

  int pg_num = pool->get_pg_num();
  bool sort_bitwise = osdmap->test_flag(CEPH_OSDMAP_SORTBITWISE);

  // 首次定位记录排序方式和分组规模，作为续页比较基准。
  if (list_context->pos.is_min()) {
    list_context->starting_pg_num = 0;
    list_context->sort_bitwise = sort_bitwise;
    list_context->starting_pg_num = pg_num;
  }
  // 排序方式改变后旧对象游标不能直接续用，从当前分组重建。
  if (list_context->sort_bitwise != sort_bitwise) {
    list_context->pos = hobject_t(
      object_t(), string(), CEPH_NOSNAP,
      list_context->current_pg, list_context->pool_id, string());
    list_context->sort_bitwise = sort_bitwise;
    ldout(cct, 10) << " hobject sort order changed, restarting this pg at "
		   << list_context->pos << dendl;
  }
  // 分组数改变且未按位排序时重新开始，避免沿旧布局继续。
  if (list_context->starting_pg_num != pg_num) {
    if (!sort_bitwise) {
      // start reading from the beginning; the pgs have changed
      ldout(cct, 10) << " pg_num changed; restarting with " << pg_num << dendl;
      list_context->pos = collection_list_handle_t();
    }
    list_context->starting_pg_num = pg_num;
  }
  // If the pool isn't in a migration then exit as normal
  // 迁移中的单轮结束不能提前交付，必须等三轮合并。
  if (!pool->is_migrating() || list_context->end_of_triple_read == true) {
    if (list_context->pos.is_max()) {
      ldout(cct, 20) << __func__ << " end of pool, list "
         << list_context->list << dendl;
      // 即使已到池尾，也要等缓冲结果耗尽才标记遍历结束。
      if (list_context->list.empty()) {
        list_context->at_end_of_pool = true;
      }
      // release the listing context's budget once all
      // OPs (in the session) are finished
      // 最后一轮不再发起读取，先归还预算再通知完成。
      put_nlist_context_budget(list_context);
      onfinish->complete(0);
      return;
    }
  }

  ObjectOperation op;
  // 请求携带数量上限、过滤条件、续读位置和当前图版本。
  op.pg_nls(list_context->max_entries, list_context->filter,
	    list_context->pos, osdmap->get_epoch());
  list_context->bl.clear();
  // 回复对象持有本次列举上下文与最终回调的关联。
  auto onack = new C_NList(list_context, onfinish, this);
  object_locator_t oloc(list_context->pool_id, list_context->nspace);

  // note current_pg in case we don't have (or lose) SORTBITWISE
  // 用本轮实际池折算游标哈希，放锁后再进入分组读提交。
  list_context->current_pg = pool->raw_hash_to_pg(list_context->pos.get_hash());
  rl.unlock();

  // 将回复缓冲、图版本输出和共享预算交给异步读取。
  pg_read(list_context->current_pg, oloc, op,
	  &list_context->bl, 0, onack, &onack->epoch,
	  &list_context->ctx_budget);
}

// 消费一页分组列举结果，决定续页、换池或交付。
void Objecter::_nlist_reply(NListContext *list_context, int r,
			    Context *final_finish, epoch_t reply_epoch)
{
  ldout(cct, 10) << __func__ << " " << list_context << dendl;

  bool migrating;
  {
    // 重新读取当前迁移状态，不能假定上一页发出后映射没有改变。
    shared_lock rl(rwlock);
    const pg_pool_t *pool = osdmap->get_pg_pool(list_context->pool_id);
    // 等待期间池可能已删除，此时归还额度并结束整个列举。
    if (!pool) { // pool is gone
      rl.unlock();
      put_nlist_context_budget(list_context);
      final_finish->complete(-ENOENT);
      return;
    }
    migrating = pool->is_migrating();
  }

  auto iter = list_context->bl.cbegin();
  pg_nls_response_t response;
  // 解码服务端条目和续读位置，兼容尾部附带的旧格式信息。
  decode(response, iter);
  if (!iter.end()) {
    // we do this as legacy.
    cb::list legacy_extra_info;
    decode(legacy_extra_info, iter);
  }

  // if the osd returns 1 (newer code), or handle MAX, it means we
  // hit the end of the pg.
  // 非按位排序时最大游标或返回值一表示当前分组已读完。
  if ((response.handle.is_max() || r == 1) &&
      !list_context->sort_bitwise) {
    // legacy OSD and !sortbitwise, figure out the next PG on our own
    ++list_context->current_pg;
    // 最后一组结束才置全局最大游标，否则从下一组起点续读。
    if (list_context->current_pg == list_context->starting_pg_num) {
      // end of pool
      list_context->pos = hobject_t::get_max();
    } else {
      // next pg
      list_context->pos = hobject_t(object_t(), string(), CEPH_NOSNAP,
				    list_context->current_pg,
				    list_context->pool_id, string());
    }
  } else {
    // 按位排序或当前组未读完时沿用返回游标。
    list_context->pos = response.handle;
  }

  int response_size = response.entries.size();
  ldout(cct, 20) << " response.entries.size " << response_size
		 << ", response.entries " << response.entries
		 << ", handle " << response.handle
		 << ", tentative new pos " << list_context->pos << dendl;
  // 非空结果追加到本阶段列表，空页仍要按游标判断进度。
  if (response_size) {
    std::move(response.entries.begin(), response.entries.end(),
	      std::back_inserter(list_context->list));
    response.entries.clear();
  }

  // Early exit only for non-migrating pools. During migration the full
  // triple-read (TGT → SRC → TGT) must complete before any results are
  // returned, otherwise the src and intermediate reads will re-emit every
  // object that was already paged out, causing massive duplication.
  // 非迁移列举达到条数上限即可提前返回并归还预算。
  if (list_context->current_stage == NListContext::TGT_READ &&
      !migrating) {
    if (list_context->list.size() >= list_context->max_entries) {
      ldout(cct, 20) << " hit max, returning results so far, "
         << list_context->list << dendl;
      // release the listing context's budget once all
      // OPs (in the session) are finished
      put_nlist_context_budget(list_context);
      final_finish->complete(0);
      return;
    }
  }

  //handling a pool currently in a pool-migration
  // 迁移过程中即使单页已满也继续，避免源和目标分别交付重复条目。
  if (migrating) {
    switch (list_context->current_stage) {
      case NListContext::TGT_READ:
        ldout(cct,10) << "Checking the tgt reading stage" << dendl;
        // Only swap state when end of pool and not all usr objects
        // 第一次目标池读到末尾才暂存结果并切换到源池游标。
        if (list_context->pos.is_max()) {
          std::move(list_context->list.begin(), list_context->list.end(),
              std::back_inserter(list_context->tgt_list));
          list_context->list.clear();
          list_context->current_stage = NListContext::SRC_READ;
          list_context->pos = list_context->src_pos;
        }
        break;
      case NListContext::SRC_READ:
        ldout(cct,10) << "Checking the src reading stage" << dendl;
        // 读完整个源池后保存第二批结果，从头再读目标池。
        if (list_context->pos.is_max()) { // Only change to the next state when the pool is finished reading
          std::move(list_context->list.begin(), list_context->list.end(),
              std::back_inserter(list_context->src_list));
          list_context->list.clear();
          list_context->current_stage = NListContext::TGT_SECOND_READ;
          list_context->src_pos = list_context->pos;
          list_context->pos = collection_list_handle_t();
        }
        break;
      case NListContext::TGT_SECOND_READ:
        ldout(cct,10) << "Checking the intermediate reading stage" << dendl;
        // 最后一轮读完才合并，不能把重复对象分散到不同返回批次。
        if (list_context->pos.is_max()) {
          std::move(list_context->list.begin(), list_context->list.end(),
              std::back_inserter(list_context->intermediate_list));
          list_context->list.clear();

          // 合并后释放三份中间列表并标记可按池尾条件结束。
          combine_result_lists(list_context);

          list_context->tgt_list.clear();
          list_context->src_list.clear();
          list_context->intermediate_list.clear();

          list_context->end_of_triple_read = true;
        }
        break;
    }
  }
  // continue!
  // 继续读取或由入口识别已到终点，沿用同一个最终回调。
  list_nobjects(list_context, final_finish);
}

// Helper function for Nlist_reply when running with a migrating pool
// Combines the 3 lists of objects collected from the 3 stages of reads
// The lists parameter will always follow the order tgt_list, src_list, intermediate_list
// 汇集三轮迁移结果，按反转后的哈希排序并消除相邻重复项。
void Objecter::combine_result_lists(NListContext *list_context) {
  //create a pair of objects and there hash values
  // 把排序键和原始条目放在一起，排序后仍可恢复完整对象信息。
  using HashObjectPair = std::pair<uint64_t, librados::ListObjectImpl>;
  std::vector<HashObjectPair> sortingPair;

  //add all the objects from the tgt pool read
  // 首轮目标结果按目标池规则计算哈希并翻转位序。
  for (const auto& obj : list_context->tgt_list) {
    uint32_t hash = get_object_hash_position(list_context->tgt_pool_id, obj.get_oid(), obj.get_nspace());
    hash = hobject_t::_reverse_bits(hash);
    sortingPair.emplace_back(hash,obj);
  }
  //add all the objects from the src pool read
  // 源侧结果使用源池的哈希规则。
  for (const auto& obj : list_context->src_list) {
    uint32_t hash = get_object_hash_position(list_context->src_pool_id, obj.get_oid(), obj.get_nspace());
    hash = hobject_t::_reverse_bits(hash);
    sortingPair.emplace_back(hash,obj);
  }
  //add all the objects from the second tgt pool read
  // 补读结果仍使用目标池计算排序键。
  for (const auto& obj : list_context->intermediate_list) {
    uint32_t hash = get_object_hash_position(list_context->tgt_pool_id, obj.get_oid(), obj.get_nspace());
    hash = hobject_t::_reverse_bits(hash);
    sortingPair.emplace_back(hash,obj);
  }

  // Sort the combined list of objects
  // 哈希相同时继续比较命名空间、定位键和对象名。
  std::sort(sortingPair.begin(),sortingPair.end(),
    [](const HashObjectPair& a, const HashObjectPair& b) {
      // Sort on everything that identifies an object, so that copies of the
      // same object end up next to each other for std::unique below.
      return std::tie(a.first, a.second.nspace, a.second.locator, a.second.oid) <
             std::tie(b.first, b.second.nspace, b.second.locator, b.second.oid);
    });

  //deduplicate the objects in the mega list
  // 相邻对象的名称、命名空间和定位键均相同才合并。
  auto unique = std::unique(sortingPair.begin(), sortingPair.end(),
  [](const HashObjectPair& a, const HashObjectPair& b) {
    // Objects with the same name but a different locator key are different
    // objects.
    return a.second.oid == b.second.oid &&
           a.second.nspace == b.second.nspace &&
           a.second.locator == b.second.locator;
  });
  sortingPair.erase(unique, sortingPair.end());

  //extract the ListObjectImpl from the pair vector
  // 将去重后的有序结果写回调用方消费的列表。
  for (const auto& object : sortingPair) {
    list_context->list.push_back(std::move(object.second));
  }
}

// 列举结束时一次归还跨页共享的字节额度和操作名额。
void Objecter::put_nlist_context_budget(NListContext *list_context)
{
  // 零字节预算也可能占用一个操作名额，只有负值表示尚未取得。
  if (list_context->ctx_budget >= 0) {
    ldout(cct, 10) << " release listing context's budget " <<
      list_context->ctx_budget << dendl;
    put_op_budget_bytes(list_context->ctx_budget);
    // 恢复未领取哨兵，防止重复归还并允许下一次列举重新申请。
    list_context->ctx_budget = -1;
  }
}

// snapshots

// 创建命名快照前在同一份映射上检查池和名称。
void Objecter::create_pool_snap(int64_t pool, std::string_view snap_name,
				decltype(PoolOp::onfinish)&& onfinish)
{
  unique_lock wl(rwlock);
  ldout(cct, 10) << "create_pool_snap; pool: " << pool << "; snap: "
		 << snap_name << dendl;

  const pg_pool_t *p = osdmap->get_pg_pool(pool);
  // 本地缺池时直接异步报告失败，不建立监视器事务。
  if (!p) {
    asio::defer(service.get_executor(),
		asio::append(std::move(onfinish),
			     make_error_code(osdc_errc::pool_dne), cb::list{}));
    return;
  }
  // 已有同名快照时返回名称冲突，避免重复提交。
  if (p->snap_exists(snap_name)) {
    asio::defer(service.get_executor(),
		asio::append(std::move(onfinish), osdc_errc::snapshot_exists,
			     cb::list{}));
    return;
  }

  // 分配独立事务号并保存快照名和一次性完成对象。
  auto op = new PoolOp;
  op->tid = ++last_tid;
  op->pool = pool;
  op->name = snap_name;
  op->onfinish = std::move(onfinish);
  op->pool_op = POOL_OP_CREATE_SNAP;
  // 先登记到池操作表，随后允许回复或超时按编号查找。
  pool_ops[op->tid] = op;

  pool_op_submit(op);
}

// 把池操作的二进制响应转换为自管理快照编号。
struct CB_SelfmanagedSnap {
  // 持有最终接收错误和编号的异步处理器。
  asio::any_completion_handler<void(bs::error_code, snapid_t)> fin;
  // 构造时接管处理器，直至监视器事务结束。
  CB_SelfmanagedSnap(decltype(fin)&& fin)
    : fin(std::move(fin)) {}
  // 仅成功回复携带可解码的编号，失败时保留初始零值。
  void operator()(bs::error_code ec, const cb::list& bl) {
    snapid_t snapid = 0;
    if (!ec) {
      try {
	auto p = bl.cbegin();
	decode(snapid, p);
      // 解码异常转换成错误码，仍走同一个完成出口。
      } catch (const cb::error& e) {
        ec = e.code();
      }
    }
    // 将编号与错误一起分派给原处理器。
    asio::dispatch(asio::append(std::move(fin), ec, snapid));
  }
};

// 为指定池申请由调用方管理的快照编号。
void Objecter::allocate_selfmanaged_snap(
  int64_t pool,
  asio::any_completion_handler<void(bs::error_code, snapid_t)> onfinish)
{
  // 独占分配编号并登记请求，和监视器回复或取消互斥。
  unique_lock wl(rwlock);
  ldout(cct, 10) << "allocate_selfmanaged_snap; pool: " << pool << dendl;
  auto op = new PoolOp;
  op->tid = ++last_tid;
  op->pool = pool;
  // 跟踪执行器上尚未完成的工作，使其在等待解码期间保持运行。
  auto e = boost::asio::prefer(
    service.get_executor(),
    boost::asio::execution::outstanding_work.tracked);
  op->onfinish = asio::bind_executor(e, CB_SelfmanagedSnap(std::move(onfinish)));
  // 操作类型区分按编号管理的快照和命名快照。
  op->pool_op = POOL_OP_CREATE_UNMANAGED_SNAP;
  pool_ops[op->tid] = op;

  // 通过统一入口设置超时并向监视器发送。
  pool_op_submit(op);
}

// 删除命名快照前区分池缺失与快照名缺失。
void Objecter::delete_pool_snap(
  int64_t pool, std::string_view snap_name,
  decltype(PoolOp::onfinish)&& onfinish)
{
  unique_lock wl(rwlock);
  ldout(cct, 10) << "delete_pool_snap; pool: " << pool << "; snap: "
		 << snap_name << dendl;

  const pg_pool_t *p = osdmap->get_pg_pool(pool);
  // 缺池时移交错误回调并结束，不能继续查快照表。
  if (!p) {
    asio::defer(service.get_executor(),
		asio::append(std::move(onfinish),
			     make_error_code(osdc_errc::pool_dne),
			     cb::list{}));
    return;
  }

  // 池存在但查无此名时返回快照专用错误。
  if (!p->snap_exists(snap_name)) {
    asio::defer(service.get_executor(),
		asio::append(std::move(onfinish),
			     make_error_code(osdc_errc::snapshot_dne),
			     cb::list{}));
    return;
  }

  // 记录名称、池号和回调，供重连时重建同一事务。
  auto op = new PoolOp;
  op->tid = ++last_tid;
  op->pool = pool;
  op->name = snap_name;
  op->onfinish = std::move(onfinish);
  op->pool_op = POOL_OP_DELETE_SNAP;
  pool_ops[op->tid] = op;

  // 入表后启动删除事务的计时和发送。
  pool_op_submit(op);
}

// 自管理快照删除按编号提交，跳过命名快照表查询。
void Objecter::delete_selfmanaged_snap(int64_t pool, snapid_t snap,
				       decltype(PoolOp::onfinish)&& onfinish)
{
  unique_lock wl(rwlock);
  ldout(cct, 10) << "delete_selfmanaged_snap; pool: " << pool << "; snap: "
		 << snap << dendl;
  auto op = new PoolOp;
  op->tid = ++last_tid;
  op->pool = pool;
  op->onfinish = std::move(onfinish);
  op->pool_op = POOL_OP_DELETE_UNMANAGED_SNAP;
  // 将待删快照编号与监视器事务号分开保存。
  op->snapid = snap;
  pool_ops[op->tid] = op;

  // 通过公共池操作入口发送已登记的删除请求。
  pool_op_submit(op);
}

// 按名称创建池，并将选定的放置规则交给监视器。
void Objecter::create_pool(std::string_view name,
			   decltype(PoolOp::onfinish)&& onfinish,
			   int crush_rule)
{
  unique_lock wl(rwlock);
  ldout(cct, 10) << "create_pool name=" << name << dendl;

  // 本地已能解析到池号时直接报告重名。
  if (osdmap->lookup_pg_pool_name(name) >= 0) {
    asio::defer(service.get_executor(),
		asio::append(std::move(onfinish),
			     make_error_code(osdc_errc::pool_exists),
			     cb::list{}));
    return;
  }

  auto op = new PoolOp;
  op->tid = ++last_tid;
  // 新池尚无已分配的池号，请求以名称标识。
  op->pool = 0;
  op->name = name;
  op->onfinish = std::move(onfinish);
  op->pool_op = POOL_OP_CREATE;
  pool_ops[op->tid] = op;
  // 保存放置规则，重连重发时仍能恢复该参数。
  op->crush_rule = crush_rule;

  pool_op_submit(op);
}

// 按编号删除池，先在全局写锁下检查池是否存在。
void Objecter::delete_pool(int64_t pool,
			   decltype(PoolOp::onfinish)&& onfinish)
{
  unique_lock wl(rwlock);
  ldout(cct, 10) << "delete_pool " << pool << dendl;

  // 缺池时异步报错，存在才进入共同删除路径。
  if (!osdmap->have_pg_pool(pool))
    asio::defer(service.get_executor(),
		asio::append(std::move(onfinish),
			     make_error_code(osdc_errc::pool_dne),
			     cb::list{}));
  else
    _do_delete_pool(pool, std::move(onfinish));
}

// 在同一锁域内将池名解析为编号再提交删除。
void Objecter::delete_pool(std::string_view pool_name,
			   decltype(PoolOp::onfinish)&& onfinish)
{
  unique_lock wl(rwlock);
  ldout(cct, 10) << "delete_pool " << pool_name << dendl;

  int64_t pool = osdmap->lookup_pg_pool_name(pool_name);
  // 负查找结果不能作为有效池号传给删除接口。
  if (pool < 0)
    // This only returns one error: -ENOENT.
    asio::defer(service.get_executor(),
		asio::append(std::move(onfinish),
			     make_error_code(osdc_errc::pool_dne),
			     cb::list{}));
  else
    _do_delete_pool(pool, std::move(onfinish));
}

// 将两种删除入口归一成按池号跟踪的监视器事务。
void Objecter::_do_delete_pool(int64_t pool,
			       decltype(PoolOp::onfinish)&& onfinish)

{
  auto op = new PoolOp;
  op->tid = ++last_tid;
  op->pool = pool;
  op->name = "delete";
  op->onfinish = std::move(onfinish);
  op->pool_op = POOL_OP_DELETE;
  // 先发布事务索引，再允许发送和计时。
  pool_ops[op->tid] = op;
  pool_op_submit(op);
}

// 首次提交设置监视器期限，重连直接调用下层发送函数。
void Objecter::pool_op_submit(PoolOp *op)
{
  // rwlock is locked
  // 正时长才安排取消事件，超时按事务号竞争最终完成权。
  if (mon_timeout > timespan(0)) {
    op->ontimeout = timer.add_event(mon_timeout,
				    [this, op]() {
				      pool_op_cancel(op->tid, -ETIMEDOUT); });
  }
  // 初发与重连共用消息构造，重连不会在此重新安排期限。
  _pool_op_submit(op);
}

// 用已有事务内容和最近看到的映射版本重新构造池操作消息。
void Objecter::_pool_op_submit(PoolOp *op)
{
  // rwlock is locked unique

  ldout(cct, 10) << "pool_op_submit " << op->tid << dendl;
  auto m = new MPoolOp(monc->get_fsid(), op->tid, op->pool,
		       op->name, op->pool_op,
		       last_seen_osdmap_version);
  // 只在字段有值时附加快照编号和放置规则。
  if (op->snapid) m->snapid = op->snapid;
  if (op->crush_rule) m->crush_rule = op->crush_rule;
  // 交给监视器客户端后记录本次提交时刻，结果仍需等回复。
  monc->send_mon_message(m);
  op->last_submit = ceph::coarse_mono_clock::now();

  logger->inc(l_osdc_poolop_send);
}

// 池操作收到回复后还要检查相应映射是否已在本地可见。
/**
 * Handle a reply to a PoolOp message. Check that we sent the message
 * and give the caller responsibility for the returned cb::list.
 * Then either call the finisher or stash the PoolOp, depending on if we
 * have a new enough map.
 * Lastly, clean up the message and PoolOp.
 */
void Objecter::handle_pool_op_reply(MPoolOpReply *m)
{
  int rc = m->replyCode;
  // 负返回码映射到监视器错误类别，数据另行交付。
  auto ec = rc < 0 ? bs::error_code(-rc, mon_category()) : bs::error_code();
  FUNCTRACE(cct);
  // 先共享查表，登记等待者或删除事务时再取得写锁。
  shunique_lock sul(rwlock, acquire_shared);
  // 停机时释放分派器移交的消息引用并退出。
  if (!initialized) {
    sul.unlock();
    m->put();
    return;
  }

  ldout(cct, 10) << "handle_pool_op_reply " << *m << dendl;
  ceph_tid_t tid = m->get_tid();
  // 只消费仍在池操作表中的事务，取消后的回复不会再通知。
  auto iter = pool_ops.find(tid);
  if (iter != pool_ops.end()) {
    PoolOp *op = iter->second;
    ldout(cct, 10) << "have request " << tid << " at " << op << " Op: "
		   << ceph_pool_op_name(op->pool_op) << dendl;
    // 取走响应数据，使其生命周期可跨越后续等待映射的阶段。
    cb::list bl{std::move(m->response_data)};
    // 最近见过的版本只增不减，与本地已应用的版本分开记录。
    if (m->version > last_seen_osdmap_version)
      last_seen_osdmap_version = m->version;
    // 本地图落后时要修改等待表，放开共享锁后改取写锁。
    if (osdmap->get_epoch() < m->epoch) {
      sul.unlock();
      sul.lock();
      // recheck op existence since we have let go of rwlock
      // (for promotion) above.
      // 换锁窗口内事务可能已被取消，必须按编号重新查找。
      iter = pool_ops.find(tid);
      if (iter == pool_ops.end())
	goto done; // op is gone.
      // 再次比较版本，避免把已经满足的等待挂到表中。
      if (osdmap->get_epoch() < m->epoch) {
	ldout(cct, 20) << "waiting for client to reach epoch " << m->epoch
		       << " before calling back" << dendl;
	auto e = boost::asio::prefer(
	  service.get_executor(),
	  boost::asio::execution::outstanding_work.tracked);
	// 将完成对象、响应数据和原错误一同转交给版本等待路径。
	_wait_for_new_map(asio::bind_executor(
			    e,
			    [o = std::move(op->onfinish),
			     bl = std::move(bl),
			     e = service.get_executor()](
			      bs::error_code ec) mutable {
			      // 收图满足要求后再向原执行器投递池操作结果。
			      asio::defer(e, asio::append(std::move(o), ec, bl));
			    }),
			  m->epoch,
			  ec);
      } else {
	// map epoch changed, probably because a MOSDMap message
	// sneaked in. Do caller-specified callback now or else
	// we lose it forever.
	// 换锁期间已追上目标版本，直接分派回复。
	ceph_assert(op->onfinish);
	asio::defer(service.get_executor(), asio::append(std::move(op->onfinish), ec, std::move(bl)));
      }
    } else {
      // 首次检查就已满足版本要求，无需登记等待。
      ceph_assert(op->onfinish);
      asio::defer(service.get_executor(), asio::append(std::move(op->onfinish), ec, std::move(bl)));
    }
    // 回调已移交，后续仅回收池操作记录。
    op->onfinish = nullptr;
    // 删除事务需要独占锁，换锁后再次确认记录仍存在。
    if (!sul.owns_lock()) {
      sul.unlock();
      sul.lock();
    }
    iter = pool_ops.find(tid);
    // 只有事务仍在表中才回收，避免与取消路径重复删除。
    if (iter != pool_ops.end()) {
      // 即使回调仍在等待映射，监视器事务本身也已结束。
      _finish_pool_op(op, 0);
    }
  } else {
    ldout(cct, 10) << "unknown request " << tid << dendl;
  }

done:
  // Not strictly necessary, since we'll release it on return.
  sul.unlock();

  ldout(cct, 10) << "done" << dendl;
  // 命中、迟到和换锁后失效的消息都从这里释放。
  m->put();
}

// 按事务号取消池操作，和回复路径共用全局写锁。
int Objecter::pool_op_cancel(ceph_tid_t tid, int r)
{
  ceph_assert(initialized);

  unique_lock wl(rwlock);

  auto it = pool_ops.find(tid);
  // 已摘除的事务无法再由超时路径完成。
  if (it == pool_ops.end()) {
    ldout(cct, 10) << __func__ << " tid " << tid << " dne" << dendl;
    return -ENOENT;
  }

  ldout(cct, 10) << __func__ << " tid " << tid << dendl;

  PoolOp *op = it->second;
  // 仅向尚未移交的回调发送取消错误和空数据。
  if (op->onfinish)
    asio::defer(service.get_executor(), asio::append(std::move(op->onfinish),
						     osdcode(r), cb::list{}));

  // 传入取消原因，让收尾区分超时自身和外部取消。
  _finish_pool_op(op, r);
  return 0;
}

// 从池操作表移除事务，撤销未触发的超时并释放对象。
void Objecter::_finish_pool_op(PoolOp *op, int r)
{
  // rwlock is locked unique
  pool_ops.erase(op->tid);
  logger->set(l_osdc_poolop_active, pool_ops.size());

  // 超时回调正在执行时不重复撤销自己的事件。
  if (op->ontimeout && r != -ETIMEDOUT) {
    timer.cancel_event(op->ontimeout);
  }

  delete op;
}

// pool stats

// 保存待查池名集合和完成对象，向监视器请求池统计。
void Objecter::get_pool_stats_(
  const std::vector<std::string>& pools,
  decltype(PoolStatOp::onfinish)&& onfinish)
{
  ldout(cct, 10) << "get_pool_stats " << pools << dendl;

  auto op = new PoolStatOp;
  op->tid = ++last_tid;
  op->pools = pools;
  op->onfinish = std::move(onfinish);
  // 配置正超时时长时排队取消，否则零句柄表示无事件。
  if (mon_timeout > timespan(0)) {
    op->ontimeout = timer.add_event(mon_timeout,
				    [this, op]() {
				      pool_stat_op_cancel(op->tid,
							  -ETIMEDOUT); });
  } else {
    op->ontimeout = 0;
  }

  // 在全局写锁内发布统计事务，再发送可被回复匹配的编号。
  unique_lock wl(rwlock);

  poolstat_ops[op->tid] = op;

  logger->set(l_osdc_poolstat_active, poolstat_ops.size());

  _poolstat_submit(op);
}

// 初发与重发都附带最近看到的分组统计版本。
void Objecter::_poolstat_submit(PoolStatOp *op)
{
  ldout(cct, 10) << "_poolstat_submit " << op->tid << dendl;
  monc->send_mon_message(new MGetPoolStats(monc->get_fsid(), op->tid,
					   op->pools,
					   last_seen_pgmap_version));
  op->last_submit = ceph::coarse_mono_clock::now();

  logger->inc(l_osdc_poolstat_send);
}

// 按事务号接收池统计并将结果所有权移交给异步处理器。
void Objecter::handle_get_pool_stats_reply(MGetPoolStatsReply *m)
{
  ldout(cct, 10) << "handle_get_pool_stats_reply " << *m << dendl;
  ceph_tid_t tid = m->get_tid();

  // 独占锁覆盖回复匹配和统计事务删除，超时不能同时取走回调。
  unique_lock wl(rwlock);
  // 停机后只归还消息引用，不再访问统计表。
  if (!initialized) {
    m->put();
    return;
  }

  auto iter = poolstat_ops.find(tid);
  // 只为仍在等待的事务更新统计版本和交付结果。
  if (iter != poolstat_ops.end()) {
    PoolStatOp *op = poolstat_ops[tid];
    ldout(cct, 10) << "have request " << tid << " at " << op << dendl;
    // 迟到的较旧版本不能使后续请求携带的版本倒退。
    if (m->version > last_seen_pgmap_version) {
      last_seen_pgmap_version = m->version;
    }
    // 移交统计集合和逐池标志后即可删除请求。
    asio::defer(service.get_executor(),
		asio::append(std::move(op->onfinish), bs::error_code{},
			     std::move(m->pool_stats), m->per_pool));
    _finish_pool_stat_op(op, 0);
  } else {
    ldout(cct, 10) << "unknown request " << tid << dendl;
  }
  ldout(cct, 10) << "done" << dendl;
  m->put();
}

// 在全局写锁内取消池统计，与成功回复竞争同一个表项。
int Objecter::pool_stat_op_cancel(ceph_tid_t tid, int r)
{
  ceph_assert(initialized);

  unique_lock wl(rwlock);

  auto it = poolstat_ops.find(tid);
  // 事务已结束时返回缺项，不再次通知。
  if (it == poolstat_ops.end()) {
    ldout(cct, 10) << __func__ << " tid " << tid << " dne" << dendl;
    return -ENOENT;
  }

  ldout(cct, 10) << __func__ << " tid " << tid << dendl;

  auto op = it->second;
  // 错误路径发送空统计集合，并清除逐池结果标志。
  if (op->onfinish)
    asio::defer(service.get_executor(),
		asio::append(std::move(op->onfinish), osdcode(r),
			     bc::flat_map<std::string, pool_stat_t>{}, false));
  _finish_pool_stat_op(op, r);
  return 0;
}

// 结束池统计事务，清除索引后再释放定时资源。
void Objecter::_finish_pool_stat_op(PoolStatOp *op, int r)
{
  // rwlock is locked unique

  poolstat_ops.erase(op->tid);
  logger->set(l_osdc_poolstat_active, poolstat_ops.size());

  // 正常完成或外部取消才需显式撤销计时。
  if (op->ontimeout && r != -ETIMEDOUT)
    timer.cancel_event(op->ontimeout);

  delete op;
}

// 保存可选数据池范围并创建文件系统容量查询。
void Objecter::get_fs_stats_(std::optional<int64_t> poolid,
			     decltype(StatfsOp::onfinish)&& onfinish)
{
  ldout(cct, 10) << "get_fs_stats" << dendl;
  // 全局写锁覆盖定时器登记、事务入表和发送。
  unique_lock l(rwlock);

  auto op = new StatfsOp;
  op->tid = ++last_tid;
  op->data_pool = poolid;
  op->onfinish = std::move(onfinish);
  // 超时启用时由事务号查找待取消的容量请求。
  if (mon_timeout > timespan(0)) {
    op->ontimeout = timer.add_event(mon_timeout,
				    [this, op]() {
				      statfs_op_cancel(op->tid,
						       -ETIMEDOUT); });
  } else {
    op->ontimeout = 0;
  }
  // 单独使用容量事务表，重连时可按原范围重新提交。
  statfs_ops[op->tid] = op;

  logger->set(l_osdc_statfs_active, statfs_ops.size());

  _fs_stats_submit(op);
}

// 通过监视器发送带可选数据池和已见统计版本的容量查询。
void Objecter::_fs_stats_submit(StatfsOp *op)
{
  // rwlock is locked unique

  ldout(cct, 10) << "fs_stats_submit" << op->tid << dendl;
  monc->send_mon_message(new MStatfs(monc->get_fsid(), op->tid,
				     op->data_pool,
				     last_seen_pgmap_version));
  op->last_submit = ceph::coarse_mono_clock::now();

  logger->inc(l_osdc_statfs_send);
}

// 接收容量统计并结束对应的监视器事务。
void Objecter::handle_fs_stats_reply(MStatfsReply *m)
{
  // 版本更新和事务回收在同一写锁内完成。
  unique_lock wl(rwlock);
  // 停机后的消息只需释放分派引用。
  if (!initialized) {
    m->put();
    return;
  }

  ldout(cct, 10) << "handle_fs_stats_reply " << *m << dendl;
  ceph_tid_t tid = m->get_tid();

  // 仅匹配活动编号的回复才能更新版本并通知等待者。
  if (statfs_ops.count(tid)) {
    StatfsOp *op = statfs_ops[tid];
    ldout(cct, 10) << "have request " << tid << " at " << op << dendl;
    // 容量回复与池统计共用最近观察到的分组统计版本。
    if (m->h.version > last_seen_pgmap_version)
      last_seen_pgmap_version = m->h.version;
    // 把容量结果复制到异步完成参数后回收事务。
    asio::defer(service.get_executor(), asio::append(std::move(op->onfinish),
						     bs::error_code{}, m->h.st));
    _finish_statfs_op(op, 0);
  } else {
    ldout(cct, 10) << "unknown request " << tid << dendl;
  }
  m->put();
  ldout(cct, 10) << "done" << dendl;
}

// 按编号取消容量查询，找不到表示已不在等待表中。
int Objecter::statfs_op_cancel(ceph_tid_t tid, int r)
{
  ceph_assert(initialized);

  unique_lock wl(rwlock);

  auto it = statfs_ops.find(tid);
  if (it == statfs_ops.end()) {
    ldout(cct, 10) << __func__ << " tid " << tid << " dne" << dendl;
    return -ENOENT;
  }

  ldout(cct, 10) << __func__ << " tid " << tid << dendl;

  auto op = it->second;
  // 用空容量结构随错误完成，避免把失败误当作有效统计。
  if (op->onfinish)
    asio::defer(service.get_executor(),
		asio::append(std::move(op->onfinish),
			     osdcode(r), ceph_statfs{}));
  _finish_statfs_op(op, r);
  return 0;
}

// 归还容量事务占用的表项和计时资源。
void Objecter::_finish_statfs_op(StatfsOp *op, int r)
{
  // rwlock is locked unique

  statfs_ops.erase(op->tid);
  logger->set(l_osdc_statfs_active, statfs_ops.size());

  // 由超时事件自身触发时跳过再次撤销。
  if (op->ontimeout && r != -ETIMEDOUT)
    timer.cancel_event(op->ontimeout);

  delete op;
}

// scatter/gather

// 聚合分散读取的结果，按最终缓冲区字节数完成调用。
void Objecter::_sg_read_finish(vector<ObjectExtent>& extents,
			       vector<cb::list>& resultbl,
			       cb::list *bl, Context *onfinish)
{
  // all done
  ldout(cct, 15) << "_sg_read_finish" << dendl;

  // 多个对象片段需要按原缓冲区布局恢复顺序。
  if (extents.size() > 1) {
    Striper::StripedReadResult r;
    auto bit = resultbl.begin();
    // 每轮将一个结果与其区间描述配对，记录在目标缓冲区中的位置。
    for (auto eit = extents.begin();
	 eit != extents.end();
	 ++eit, ++bit) {
      r.add_partial_result(cct, *bit, eit->buffer_extents);
    }
    bl->clear();
    // 清空原输出后按条带布局组装，单片段则直接移交缓冲区。
    r.assemble_result(cct, *bl, false);
  } else {
    ldout(cct, 15) << "  only one frag" << dendl;
    *bl = std::move(resultbl[0]);
  }

  // done
  // 返回组装后的实际字节数，不能简单使用请求长度。
  uint64_t bytes_read = bl->length();
  ldout(cct, 7) << "_sg_read_finish " << bytes_read << " bytes" << dendl;

  // 仅在调用方提供完成对象时交付实际字节数。
  if (onfinish) {
    onfinish->complete(bytes_read);// > 0 ? bytes_read:m->get_result());
  }
}


// 连接就绪后分别恢复监视器事务或确认存储节点的专用连接。
void Objecter::ms_handle_connect(Connection *con)
{
  ldout(cct, 10) << "ms_handle_connect " << con << dendl;
  if (!initialized)
    return;

  // 监视器重连需要恢复所有仍在等待的控制事务。
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_MON)
    resend_mon_ops();
  // 用过核提示才检查新连接是否属于待接纳的专用连接。
  else if (con->get_peer_type() == CEPH_ENTITY_TYPE_OSD && core_hints_used)
    handle_core_con_connect(con);
}

// 将已连接的专用通道交给对应会话的路由表确认。
void Objecter::handle_core_con_connect(Connection *con)
{
  auto priv = con->get_priv();
  auto s = static_cast<OSDSession*>(priv.get());
  // 未绑定会话的连接无法参与本次路由更新。
  if (!s) {
    return;
  }
  // 取得全局共享锁后复查停机状态，再独占会话路由表。
  shared_lock rl(rwlock);
  if (!initialized) {
    return;
  }
  // 在会话锁内复核核连接身份，与断开和重建串行。
  unique_lock sl(s->lock);
  const auto admitted =
    // 按连接身份接纳并更新主机暂避记录。
    s->core_routes.admit_core_con(ConnectionRef(con), core_host_blocks);
  // 未匹配待接纳连接时不改变后续发送路径。
  if (!admitted) {
    // the main connection, or not ours any more
    return;
  }
  ldout(cct, 10) << fmt::format(
    "{} osd.{} core {} {}: connected",
    __func__, s->osd, admitted->core, fmt::ptr(con)) << dendl;
  if (admitted->unblocked) {
    ldout(cct, 5) << fmt::format(
      "{} osd.{} core {}: connecting to the cores of {} no longer blocked",
      __func__, s->osd, admitted->core, con->get_peer_addrs()) << dendl;
  }
}

// 按实际注册所用的核收集长驻项，按长驻编号去重。
void Objecter::_lingers_registered_on(OSDSession *s, uint32_t core,
                                      map<uint64_t, LingerOp *>& lresend,
                                      bool watches_only)
{
  // s->lock is locked
  for (auto& [linger_id, info] : s->linger_ops) {
    // 仅迁移监听时跳过通知，故障恢复则可一并收集。
    if (info->registered_core == core && !lresend.contains(linger_id) &&
        (info->is_watch || !watches_only)) {
      ldout(cct, 10) << fmt::format(
        "{} osd.{} core {}: linger {}",
        __func__, s->osd, core, linger_id) << dendl;
      // 增加临时引用，让重注册能在释放会话锁后进行。
      info->get();
      lresend[linger_id] = info;
      logger->inc(l_osdc_core_linger_resend);
    }
  }
}

// 巡检换取全局写锁后，重新定位需离开旧核的监听。
void Objecter::_reregister_off_cores(
  const std::vector<std::pair<int, uint32_t>>& rewatch,
  std::unique_lock<ceph::shared_mutex>& wl)
{
  // rwlock is locked unique
  // 关停或没有候选项时无需扫描。
  if (!initialized || rewatch.empty()) {
    return;
  }
  map<uint64_t, LingerOp *> lresend;
  // 按节点号重新查表，忽略换锁期间已消失的会话。
  for (const auto& [osd, core] : rewatch) {
    auto si = osd_sessions.find(osd);
    if (si == osd_sessions.end()) {
      continue;
    }
    // 在会话锁内重新核对注册归属，过滤已迁移的项。
    unique_lock sl(si->second->lock);
    // (the connection is alive: a notify registered again would notify
    // twice. The connection is kept until those complete)
    // 这些连接因空闲待回收，只迁移监听，避免重复发出通知。
    _lingers_registered_on(si->second, core, lresend, true);
  }
  // on their PGs' current routes: the core connection is then unused
  // 释放各会话锁后统一重注册，避免提交时重复取锁。
  _linger_ops_resend(lresend, wl);
}

// 关闭空闲专用连接前分别检查仍依赖它的通知和监听。
void Objecter::_close_unused_core_cons(
  OSDSession *s,
  const std::vector<std::pair<osdc::core_route::core_id_t, ConnectionRef>>& unused,
  std::vector<std::pair<int, uint32_t>>& rewatch)
{
  // rwlock is locked
  // s->lock is locked
  // the cores watches, and notifies, are registered on
  std::set<uint32_t> watched_on;
  std::set<uint32_t> notified_on;
  // 按注册类型收集核编号，普通请求空闲并不代表连接可关。
  for (const auto& [linger_id, info] : s->linger_ops) {
    if (info->registered_core) {
      (info->is_watch ? watched_on : notified_on).insert(
        *info->registered_core);
    }
  }
  for (const auto& [core, con] : unused) {
    // 尚有通知依赖原连接时保留它，等待通知结束。
    if (notified_on.contains(core)) {
      // registering a notify again would notify twice: kept until it
      // completes
      continue;
    }
    // 仍有监听时先排队重注册，本轮不立即关闭。
    if (watched_on.contains(core)) {
      // closing it would drop its watches on the OSD: register them
      // elsewhere first
      rewatch.emplace_back(s->osd, core);
      continue;
    }
    // 无长驻依赖时才尝试从路由表移除空闲连接。
    auto dropped = s->core_routes.drop_core_con(
      con, osdc::core_route::drop_why_t::unused,
      ceph::coarse_mono_clock::now(), core_host_blocks);
    // 连接已不在路由表中则跳过重复清理。
    if (!dropped) {
      continue;
    }
    // unused: no op to resend, no hold to release, no canceled op awaited
    // 空闲回收不应引发请求改投、放行或取消记录丢弃。
    ceph_assert(dropped->rerouted.empty() && dropped->released_holds.empty() &&
                dropped->forgotten.empty());
    ldout(cct, 10) << fmt::format(
      "{} osd.{} core {} {}",
      __func__, s->osd, core, fmt::ptr(dropped->con.get())) << dendl;
    // 解除会话反向引用后关闭底层连接。
    dropped->con->set_priv(nullptr);
    dropped->con->mark_down();
    logger->dec(l_osdc_core_cons);
    logger->inc(l_osdc_core_con_close);
  }
}

// 以全局写锁处理巡检判定失效的连接及受影响的注册。
void Objecter::_give_up_core_cons(
  const std::vector<std::tuple<int, ConnectionRef,
                               osdc::core_route::drop_why_t>>& cons,
  std::unique_lock<ceph::shared_mutex>& wl)
{
  // rwlock is locked unique
  // 换锁后再次检查停机状态，避免重新激活已清理的会话。
  if (!initialized || cons.empty()) {
    return;
  }
  map<uint64_t, LingerOp *> lresend;
  // 逐条按节点号重新取得会话，已关闭的节点无需再处理。
  for (const auto& [osd, con, why] : cons) {
    auto si = osd_sessions.find(osd);
    if (si == osd_sessions.end()) {
      continue;
    }
    auto s = si->second;
    // 单会话锁内按原连接身份处理，避免把新连接当成旧故障。
    unique_lock sl(s->lock);
    // (ignored if reset, replaced or connected meanwhile)
    _drop_core_con(s, con, why, lresend);
  }
  // 会话锁全部释放后再重建受影响的长驻项。
  _linger_ops_resend(lresend, wl);
}

// 连接重置时区分单核故障和需要整体重开的会话。
bool Objecter::ms_handle_reset(Connection *con)
{
  if (!initialized)
    return false;
  // 这里只接管存储节点重置，其他对端交由别的分派器处理。
  if (con->get_peer_type() == CEPH_ENTITY_TYPE_OSD) {
    // 独占稳定映射和会话表，重置时可重建连接并重新分配请求。
    unique_lock wl(rwlock);

    // 对已解除关联的连接无需再查请求表。
    auto priv = con->get_priv();
    auto session = static_cast<OSDSession*>(priv.get());
    if (session) {
      ldout(cct, 1) << "ms_handle_reset " << con << " session " << session
		    << " osd." << session->osd << dendl;
      // the session maybe had been closed if new osdmap just handled
      // says the osd down
      // 重取全局锁后若已停机或节点不在线，不向旧地址重连。
      if (!(initialized && osdmap->is_up(session->osd))) {
	ldout(cct, 1) << "ms_handle_reset aborted,initialized=" << initialized << dendl;
	wl.unlock();
	return false;
      }
      map<uint64_t, LingerOp *> lresend;
      // 锁住会话，先尝试仅移除发生重置的专用连接。
      unique_lock sl(session->lock);
      if (_drop_core_con(session, ConnectionRef(con),
                         osdc::core_route::drop_why_t::reset, lresend)) {
        // one of the session's core connections: the rest of the session
        // is not affected
        // 单核恢复成功时只重建受影响的注册，保留其他连接。
        sl.unlock();
        _linger_ops_resend(lresend, wl);
        return true;
      }
      // 主连接路径重开会话并恢复普通请求和命令。
      _reopen_session(session);
      // 重新打开后按原事务号顺序恢复普通操作，废弃旧连接的退避。
      _kick_requests(session, lresend);
      // 放开会话锁后重发长驻注册，随后再请求新映射。
      sl.unlock();
      _linger_ops_resend(lresend, wl);
      wl.unlock();
      // 退出独占锁域后再通过公开订阅入口检查新图。
      maybe_request_map();
    }
    return true;
  }
  return false;
}

// 远端重置沿用本地重置的连接恢复流程。
void Objecter::ms_handle_remote_reset(Connection *con)
{
  /*
   * treat these the same.
   */
  ms_handle_reset(con);
}

bool Objecter::ms_handle_refused(Connection *con)
{
  // just log for now
  if (osdmap && (con->get_peer_type() == CEPH_ENTITY_TYPE_OSD)) {
    int osd = osdmap->identify_osd(con->get_peer_addr());
    if (osd >= 0) {
      ldout(cct, 1) << "ms_handle_refused on osd." << osd << dendl;
    }
  }
  return false;
}

void Objecter::op_target_t::dump(Formatter *f) const
{
  f->dump_stream("pg") << pgid;
  f->dump_int("osd", osd);
  f->dump_stream("object_id") << base_oid;
  f->dump_stream("object_locator") << base_oloc;
  f->dump_stream("target_object_id") << target_oid;
  f->dump_stream("target_object_locator") << target_oloc;
  f->dump_int("paused", (int)paused);
  f->dump_int("used_replica", (int)used_replica);
  f->dump_int("precalc_pgid", (int)precalc_pgid);
}

void Objecter::_dump_active(OSDSession *s)
{
  for (auto p = s->ops.begin(); p != s->ops.end(); ++p) {
    Op *op = p->second;
    ldout(cct, 20) << op->tid << "\t" << op->target.pgid
		   << "\tosd." << (op->session ? op->session->osd : -1)
		   << "\t" << op->target.base_oid
		   << "\t" << op->ops << dendl;
  }
}

void Objecter::_dump_active()
{
  ldout(cct, 20) << "dump_active .. " << num_homeless_ops << " homeless"
		 << dendl;
  for (auto siter = osd_sessions.begin();
       siter != osd_sessions.end(); ++siter) {
    auto s = siter->second;
    shared_lock sl(s->lock);
    _dump_active(s);
    sl.unlock();
  }
  _dump_active(homeless_session);
  _dump_active(splitop_session);
}

void Objecter::dump_active()
{
  shared_lock rl(rwlock);
  _dump_active();
  rl.unlock();
}

void Objecter::dump_requests(Formatter *fmt)
{
  // Read-lock on Objecter held here
  fmt->open_object_section("requests");
  dump_ops(fmt);
  dump_linger_ops(fmt);
  dump_pool_ops(fmt);
  dump_pool_stat_ops(fmt);
  dump_statfs_ops(fmt);
  dump_command_ops(fmt);
  fmt->close_section(); // requests object
}

void Objecter::_dump_ops(const OSDSession *s, Formatter *fmt)
{
  for (auto p = s->ops.begin(); p != s->ops.end(); ++p) {
    Op *op = p->second;
    auto age = std::chrono::duration<double>(ceph::coarse_mono_clock::now() - op->stamp);
    fmt->open_object_section("op");
    fmt->dump_unsigned("tid", op->tid);
    op->target.dump(fmt);
    fmt->dump_stream("last_sent") << op->stamp;
    fmt->dump_float("age", age.count());
    fmt->dump_int("attempts", op->attempts);
    if (op->core_route.core && s->core_routes.is_in_flight(op->core_route)) {
      fmt->dump_unsigned("osd_core", *op->core_route.core);
    }
    if (s->core_routes.is_held(op->core_route)) {
      fmt->dump_bool("held_for_core_switch", true);
    }
    fmt->dump_stream("snapid") << op->snapid;
    fmt->dump_stream("snap_context") << op->snapc;
    fmt->dump_stream("mtime") << op->mtime;

    fmt->open_array_section("osd_ops");
    for (auto it = op->ops.begin(); it != op->ops.end(); ++it) {
      fmt->dump_stream("osd_op") << *it;
    }
    fmt->close_section(); // osd_ops array

    fmt->close_section(); // op object
  }
}

void Objecter::dump_ops(Formatter *fmt)
{
  // Read-lock on Objecter held
  fmt->open_array_section("ops");
  for (auto siter = osd_sessions.begin();
       siter != osd_sessions.end(); ++siter) {
    OSDSession *s = siter->second;
    shared_lock sl(s->lock);
    _dump_ops(s, fmt);
    sl.unlock();
  }
  _dump_ops(homeless_session, fmt);
  _dump_ops(splitop_session, fmt);
  fmt->close_section(); // ops array
}

void Objecter::_dump_linger_ops(const OSDSession *s, Formatter *fmt)
{
  for (auto p = s->linger_ops.begin(); p != s->linger_ops.end(); ++p) {
    auto op = p->second;
    fmt->open_object_section("linger_op");
    fmt->dump_unsigned("linger_id", op->linger_id);
    op->target.dump(fmt);
    fmt->dump_stream("snapid") << op->snap;
    fmt->dump_stream("registered") << op->registered;
    fmt->close_section(); // linger_op object
  }
}

void Objecter::dump_linger_ops(Formatter *fmt)
{
  // We have a read-lock on the objecter
  fmt->open_array_section("linger_ops");
  for (auto siter = osd_sessions.begin();
       siter != osd_sessions.end(); ++siter) {
    auto s = siter->second;
    shared_lock sl(s->lock);
    _dump_linger_ops(s, fmt);
    sl.unlock();
  }
  _dump_linger_ops(homeless_session, fmt);
  // No linger ops in splitop_session
  fmt->close_section(); // linger_ops array
}

void Objecter::_dump_command_ops(const OSDSession *s, Formatter *fmt)
{
  for (auto p = s->command_ops.begin(); p != s->command_ops.end(); ++p) {
    auto op = p->second;
    fmt->open_object_section("command_op");
    fmt->dump_unsigned("command_id", op->tid);
    fmt->dump_int("osd", op->session ? op->session->osd : -1);
    fmt->open_array_section("command");
    for (auto q = op->cmd.begin(); q != op->cmd.end(); ++q)
      fmt->dump_string("word", *q);
    fmt->close_section();
    if (op->target_osd >= 0)
      fmt->dump_int("target_osd", op->target_osd);
    else
      fmt->dump_stream("target_pg") << op->target_pg;
    fmt->close_section(); // command_op object
  }
}

void Objecter::dump_command_ops(Formatter *fmt)
{
  // We have a read-lock on the Objecter here
  fmt->open_array_section("command_ops");
  for (auto siter = osd_sessions.begin();
       siter != osd_sessions.end(); ++siter) {
    auto s = siter->second;
    shared_lock sl(s->lock);
    _dump_command_ops(s, fmt);
    sl.unlock();
  }
  _dump_command_ops(homeless_session, fmt);
  // No command_ops for splitops session.
  fmt->close_section(); // command_ops array
}

void Objecter::dump_pool_ops(Formatter *fmt) const
{
  fmt->open_array_section("pool_ops");
  for (auto p = pool_ops.begin(); p != pool_ops.end(); ++p) {
    auto op = p->second;
    fmt->open_object_section("pool_op");
    fmt->dump_unsigned("tid", op->tid);
    fmt->dump_int("pool", op->pool);
    fmt->dump_string("name", op->name);
    fmt->dump_int("operation_type", op->pool_op);
    fmt->dump_unsigned("crush_rule", op->crush_rule);
    fmt->dump_stream("snapid") << op->snapid;
    fmt->dump_stream("last_sent") << op->last_submit;
    fmt->close_section(); // pool_op object
  }
  fmt->close_section(); // pool_ops array
}

void Objecter::dump_pool_stat_ops(Formatter *fmt) const
{
  fmt->open_array_section("pool_stat_ops");
  for (auto p = poolstat_ops.begin();
       p != poolstat_ops.end();
       ++p) {
    PoolStatOp *op = p->second;
    fmt->open_object_section("pool_stat_op");
    fmt->dump_unsigned("tid", op->tid);
    fmt->dump_stream("last_sent") << op->last_submit;

    fmt->open_array_section("pools");
    for (const auto& it : op->pools) {
      fmt->dump_string("pool", it);
    }
    fmt->close_section(); // pools array

    fmt->close_section(); // pool_stat_op object
  }
  fmt->close_section(); // pool_stat_ops array
}

void Objecter::dump_statfs_ops(Formatter *fmt) const
{
  fmt->open_array_section("statfs_ops");
  for (auto p = statfs_ops.begin(); p != statfs_ops.end(); ++p) {
    auto op = p->second;
    fmt->open_object_section("statfs_op");
    fmt->dump_unsigned("tid", op->tid);
    fmt->dump_stream("last_sent") << op->last_submit;
    fmt->close_section(); // statfs_op object
  }
  fmt->close_section(); // statfs_ops array
}

Objecter::RequestStateHook::RequestStateHook(Objecter *objecter) :
  m_objecter(objecter)
{
}

int Objecter::RequestStateHook::call(std::string_view command,
				     const cmdmap_t& cmdmap,
				     const bufferlist&,
				     Formatter *f,
				     std::ostream& ss,
				     cb::list& out)
{
  shared_lock rl(m_objecter->rwlock);
  m_objecter->dump_requests(f);
  return 0;
}

void Objecter::dump_session_strands(Formatter *f) {
  shared_lock rl(rwlock);
  f->open_array_section("osd_sessions");
  for (const auto& [osd, s] : osd_sessions) {
    f->open_object_section("session");
    f->dump_int("osd", osd);
    std::lock_guard l(s->strand_track_lock);
    f->open_array_section("queued_messages");
    for (const auto& msg : s->queued_messages) {
      CachedStackStringStream css;
      *css << *msg;
      f->dump_string("message", css->strv());
    }
    f->close_section(); // queued_messages
    f->close_section(); // session
  }
  f->close_section(); // osd_sessions
}

void Objecter::blocklist_self(bool set)
{
  ldout(cct, 10) << "blocklist_self " << (set ? "add" : "rm") << dendl;

  vector<string> cmd;
  cmd.push_back("{\"prefix\":\"osd blocklist\", ");
  if (set)
    cmd.push_back("\"blocklistop\":\"add\",");
  else
    cmd.push_back("\"blocklistop\":\"rm\",");
  stringstream ss;
  // this is somewhat imprecise in that we are blocklisting our first addr only
  ss << messenger->get_myaddrs().front().get_legacy_str();
  cmd.push_back("\"addr\":\"" + ss.str() + "\"");

  auto m = new MMonCommand(monc->get_fsid());
  m->cmd = cmd;

  // NOTE: no fallback to legacy blacklist command implemented here
  // since this is only used for test code.

  monc->send_mon_message(m);
}

// commands

// 命令回复必须来自当前主连接，并在命令表中匹配事务号。
void Objecter::handle_command_reply(cref_t<MCommandReply> m)
{
  // 持全局写锁稳定会话归属，关停后忽略回复。
  unique_lock wl(rwlock);
  if (!initialized) {
    return;
  }

  ConnectionRef con = m->get_connection();
  auto priv = con->get_priv();
  auto s = static_cast<OSDSession*>(priv.get());
  // 旧连接和专用核连接都不能完成主连接上的命令。
  if (!s || s->con != con) {
    ldout(cct, 7) << __func__ << " no session on con " << con << dendl;
    return;
  }

  // 共享读取命令索引，已取消或结束的编号直接跳过。
  shared_lock sl(s->lock);
  auto p = s->command_ops.find(m->get_tid());
  if (p == s->command_ops.end()) {
    ldout(cct, 10) << "handle_command_reply tid " << m->get_tid()
		   << " not found" << dendl;
    sl.unlock();
    return;
  }

  CommandOp *c = p->second;
  // 再核对命令当前绑定，防止改投前的回复被接受。
  if (!c->session ||
      m->get_connection() != c->session->con) {
    ldout(cct, 10) << "handle_command_reply tid " << m->get_tid()
		   << " got reply from wrong connection "
		   << m->get_connection() << " " << m->get_source_inst()
		   << dendl;
    sl.unlock();
    return;
  }

  // 可重试错误触发查图，并沿当前会话立即再发原命令。
  if (m->r == -EAGAIN) {
    ldout(cct,10) << __func__ << " tid " << m->get_tid()
		  << " got EAGAIN, requesting map and resending" << dendl;
    // NOTE: This might resend twice... once now, and once again when
    // we get an updated osdmap and the PG is found to have moved.
    // 主动索取更新的映射，但本次重试不等到收图才发送。
    _maybe_request_map();
    _send_command(c);
    sl.unlock();
    return;
  }

  // 最终回复需要摘链，先释放读锁再独占会话表。
  sl.unlock();

  // 独占会话命令表后才允许完成路径删除事务。
  unique_lock sul(s->lock);
  // 将节点错误码、文本和二进制结果一起交给完成路径。
  _finish_command(c, m->r < 0 ? bs::error_code(-m->r, osd_category()) :
		  bs::error_code(), std::string(m->rs),
		  bufferlist(m->get_data()));
  sul.unlock();
}

// 长驻项绑定所属实例和稳定编号，每个注册独立保护监听状态。
Objecter::LingerOp::LingerOp(Objecter *o, uint64_t linger_id)
  : objecter(o),
    linger_id(linger_id),
    watch_lock(ceph::make_shared_mutex(
		 fmt::format("LingerOp::watch_lock #{}", linger_id)))
{}

// 为命令分配事务号，先建立暂存归属再寻找实际目标。
void Objecter::submit_command(CommandOp *c, ceph_tid_t *ptid)
{
  // 全局独占锁覆盖目标选择与会话迁移。
  shunique_lock sul(rwlock, ceph::acquire_unique);

  ceph_tid_t tid = ++last_tid;
  ldout(cct, 10) << "_submit_command " << tid << " " << c->cmd << dendl;
  c->tid = tid;

  {
    // 先挂入暂存会话，使无有效目标时仍有命令索引可查。
    unique_lock hs_wl(homeless_session->lock);
    _session_command_op_assign(homeless_session, c);
  }

  // 先保存寻址结果和可能的错误，再将命令迁入对应会话。
  _calc_command_target(c, sul);
  // 根据已计算的节点把命令从暂存区迁到真实会话。
  _assign_command_session(c, sul);
  // 正时限下安排命令取消，触发时使用它当时的会话。
  if (osd_timeout > timespan(0)) {
    c->ontimeout = timer.add_event(osd_timeout,
				   [this, c, tid]() {
				     command_op_cancel(
				       c->session, tid,
				       osdc_errc::timed_out); });
  }

  // 有真实会话才投递，否则请求更新映射。
  if (!c->session->is_homeless()) {
    _send_command(c);
  } else {
    _maybe_request_map();
  }
  // 已记录目标异常时另查监视器版本，避免仅凭旧图宣告失败。
  if (c->map_check_error)
    _send_command_map_check(c);
  // 需要返回编号时写出本次命令的事务号。
  if (ptid)
    *ptid = tid;

  logger->inc(l_osdc_command_active);
}

// 区分按节点和按分组寻址的命令，以会话是否变化决定是否改投。
int Objecter::_calc_command_target(CommandOp *c,
				   shunique_lock<ceph::shared_mutex>& sul)
{
  ceph_assert(sul.owns_lock() && sul.mutex() == &rwlock);

  // 每轮重新计算错误，旧图得出的失败不能沿用。
  c->map_check_error = 0;

  // ignore overlays, just like we do with pg ops
  // 按分组寻址时直接使用指定池，跳过缓存覆盖层。
  c->target.flags |= CEPH_OSD_FLAG_IGNORE_OVERLAY;

  // 非负节点号表示调用方显式指定了目标。
  if (c->target_osd >= 0) {
    // 节点不存在时保存缺项错误，等待版本确认。
    if (!osdmap->exists(c->target_osd)) {
      c->map_check_error = -ENOENT;
      c->map_check_error_str = "osd dne";
      c->target.osd = -1;
      return RECALC_OP_TARGET_OSD_DNE;
    }
    // 节点存在但离线时保存不同错误，并撤销可投递目标。
    if (osdmap->is_down(c->target_osd)) {
      c->map_check_error = -ENXIO;
      c->map_check_error_str = "osd down";
      c->target.osd = -1;
      return RECALC_OP_TARGET_OSD_DOWN;
    }
    c->target.osd = c->target_osd;
  } else {
    // 没有显式节点时按分组重算完整区间。
    int ret = _calc_target(&(c->target), CEPH_NOSNAP, true);
    // 缺池原因留待版本确认后反馈给命令调用方。
    if (ret == RECALC_OP_TARGET_POOL_DNE) {
      c->map_check_error = -ENOENT;
      c->map_check_error_str = "pool dne";
      c->target.osd = -1;
      return ret;
    // 离线分支单独保存节点不可用错误。
    } else if (ret == RECALC_OP_TARGET_OSD_DOWN) {
      c->map_check_error = -ENXIO;
      c->map_check_error_str = "osd down";
      c->target.osd = -1;
      return ret;
    }
  }

  OSDSession *s;
  // 取得候选会话只用于比较，实际绑定由分配函数负责。
  int r = _get_session(c->target.osd, &s, sul);
  ceph_assert(r != -EAGAIN); /* shouldn't happen as we're holding the write lock */

  // 会话不同时释放查找引用并通知外层重发。
  if (c->session != s) {
    put_session(s);
    return RECALC_OP_TARGET_NEED_RESEND;
  }

  // 会话未变时也必须归还临时引用。
  put_session(s);

  ldout(cct, 20) << "_recalc_command_target " << c->tid << " no change, "
		 << c->session << dendl;

  return RECALC_OP_TARGET_NO_ACTION;
}

// 在全局写锁下切换命令所属会话，分别保护两端索引。
void Objecter::_assign_command_session(CommandOp *c,
				       shunique_lock<ceph::shared_mutex>& sul)
{
  ceph_assert(sul.owns_lock() && sul.mutex() == &rwlock);

  OSDSession *s;
  // 根据已经计算出的节点取得真实或暂存会话。
  int r = _get_session(c->target.osd, &s, sul);
  ceph_assert(r != -EAGAIN); /* shouldn't happen as we're holding the write lock */

  // 目标未变无需重复摘挂，仍需释放查找引用。
  if (c->session != s) {
    if (c->session) {
      OSDSession *cs = c->session;
      // 先在原会话锁下摘链，再释放原锁。
      unique_lock csl(cs->lock);
      _session_command_op_remove(c->session, c);
      csl.unlock();
    }
    // 新会话独占登记后，后续回包才能按事务号匹配。
    unique_lock sl(s->lock);
    _session_command_op_assign(s, c);
  }

  put_session(s);
}

// 将命令内容和输入数据通过当前会话主连接发送。
void Objecter::_send_command(CommandOp *c)
{
  ldout(cct, 10) << "_send_command " << c->tid << dendl;
  ceph_assert(c->session);
  ceph_assert(c->session->con);
  auto m = new MCommand(monc->monmap.fsid);
  m->cmd = c->cmd;
  m->set_data(c->inbl);
  // 重发仍使用原编号，以便同一命令表项接收结果。
  m->set_tid(c->tid);
  c->session->con->send_message(m);
  logger->inc(l_osdc_command_send);
}

// 取消指定会话中的命令并撤销其版本检查。
int Objecter::command_op_cancel(OSDSession *s, ceph_tid_t tid,
				bs::error_code ec)
{
  ceph_assert(initialized);

  // 全局写锁阻止寻址更新同时搬移命令。
  unique_lock wl(rwlock);

  auto it = s->command_ops.find(tid);
  // 该编号已离开给定会话时返回缺项。
  if (it == s->command_ops.end()) {
    ldout(cct, 10) << __func__ << " tid " << tid << " dne" << dendl;
    return -ENOENT;
  }

  ldout(cct, 10) << __func__ << " tid " << tid << dendl;

  CommandOp *op = it->second;
  // 先清除查图引用，再独占当前会话完成命令。
  _command_cancel_map_check(op);
  unique_lock sl(op->session->lock);
  // 取消结果不携带远端文本或数据，仍复用正常完成清理。
  _finish_command(op, ec, {}, {});
  sl.unlock();
  return 0;
}

// 命令成功、错误及取消共用结果移交和摘链出口。
void Objecter::_finish_command(CommandOp *c, bs::error_code ec,
			       string&& rs, cb::list&& bl)
{
  // rwlock is locked unique
  // session lock is locked

  ldout(cct, 10) << "_finish_command " << c->tid << " = " << ec << " "
		 << rs << dendl;

  // 移交回调及响应内容，后续释放命令不会使输出失效。
  if (c->onfinish)
    asio::defer(service.get_executor(),
		asio::append(std::move(c->onfinish), ec, std::move(rs),
			     std::move(bl)));

  // 非超时完成才撤销尚未执行的取消事件。
  if (c->ontimeout && ec != bs::errc::timed_out)
    timer.cancel_event(c->ontimeout);

  // 删除命令索引后释放命令自身引用。
  _session_command_op_remove(c->session, c);

  c->put();

  logger->dec(l_osdc_command_active);
}

// 会话销毁前普通、长驻和命令三类索引都必须已清空。
Objecter::OSDSession::~OSDSession()
{
  // Caller is responsible for re-assigning or
  // destroying any ops that were assigned to us
  ceph_assert(ops.empty());
  ceph_assert(linger_ops.empty());
  ceph_assert(command_ops.empty());
}

// 接入消息层、监视器客户端和执行器，并建立两类本地专用会话。
Objecter::Objecter(CephContext *cct,
		   Messenger *m, MonClient *mc,
		   asio::io_context& service,
		   std::string_view admin_socket_name) :
  Dispatcher(cct), messenger(m), monc(mc), service(service),
  m_admin_socket_name(admin_socket_name),
  // 负一暂存无目标请求，负二单独保存等待子操作汇总的父请求。
  homeless_session(new OSDSession(cct, -1, service.get_executor())),
  splitop_session(new OSDSession(cct, -2, service.get_executor())) // -2 to differentiate from homeless
{
  // 监视器与存储节点请求的初始超时均按秒读取。
  mon_timeout = cct->_conf.get_val<std::chrono::seconds>("rados_mon_op_timeout");
  osd_timeout = cct->_conf.get_val<std::chrono::seconds>("rados_osd_op_timeout");
  // 此开关决定接收消息是否先进入单会话串行队列。
  dispatch_to_session_strand = cct->_conf.get_val<bool>("objecter_dispatch_to_session_strand");
  min_split_replica_read_size
    = cct->_conf.get_val<uint64_t>("osd_min_split_replica_read_size");
  // 拆分读阈值按字节校验，允许零值或不小于实现下限。
  ceph_assert(min_split_replica_read_size >= SplitOp::REPLICA_MIN_SPLIT_SIZE ||
              min_split_replica_read_size == 0);

  // 初始读取策略决定后续请求附加就近还是均衡选择标志。
  auto read_policy = cct->_conf.get_val<std::string>("rados_replica_read_policy");
  if (read_policy == "localize") {
    ldout(cct, 20) << __func__ << ": read policy: localize" << dendl;
    extra_read_flags = CEPH_OSD_FLAG_LOCALIZE_READS;
  } else if (read_policy == "balance") {
    ldout(cct, 20) << __func__ << ": read policy: balance" << dendl;
    extra_read_flags = CEPH_OSD_FLAG_BALANCE_READS;
  }
}

// 析构时核对停机清理结果，不能再有待收图或待重发的请求。
Objecter::~Objecter()
{
  // 两个专用会话应只剩实例持有的初始引用。
  ceph_assert(homeless_session->get_nref() == 1);
  ceph_assert(splitop_session->get_nref() == 1);
  ceph_assert(num_homeless_ops == 0);
  // 暂存计数已归零才释放两个常驻会话。
  homeless_session->put();
  splitop_session->put();

  // 真实会话、监视器事务、版本等待和查图引用均须已清空。
  ceph_assert(osd_sessions.empty());
  ceph_assert(poolstat_ops.empty());
  ceph_assert(statfs_ops.empty());
  ceph_assert(pool_ops.empty());
  ceph_assert(waiting_for_map.empty());
  ceph_assert(linger_ops.empty());
  ceph_assert(check_latest_map_lingers.empty());
  ceph_assert(check_latest_map_ops.empty());
  ceph_assert(check_latest_map_commands.empty());

  ceph_assert(!m_request_state_hook);
  ceph_assert(!logger);
}

// 单调提高发送所需的最低映射版本。
/**
 * Wait until this OSD map epoch is received before
 * sending any more operations to OSDs.  Use this
 * when it is known that the client can't trust
 * anything from before this epoch (e.g. due to
 * client blocklist at this epoch).
 */
void Objecter::set_epoch_barrier(epoch_t epoch)
{
  // 取写锁与提交时的暂停判断互斥，防止屏障值回退。
  unique_lock wl(rwlock);

  ldout(cct, 7) << __func__ << ": barrier " << epoch << " (was "
		<< epoch_barrier << ") current epoch " << osdmap->get_epoch()
		<< dendl;
  // 较旧要求不能降低已有屏障，提高后立即索取新图。
  if (epoch > epoch_barrier) {
    epoch_barrier = epoch;
    _maybe_request_map();
  }
}



// 返回按对象顺序遍历的最小起点。
hobject_t Objecter::enumerate_objects_begin()
{
  return hobject_t();
}

// 用最大对象哨兵表示不设更早的结束边界。
hobject_t Objecter::enumerate_objects_end()
{
  return hobject_t::get_max();
}

// 跨多次分组读取保存同一次范围枚举的状态。
template<typename T>
struct EnumerationContext {
  // 由发起实例归还跨页共用的限流预算。
  Objecter* objecter;
  // 结束位置本身不属于返回范围。
  const hobject_t end;
  // 每次续读沿用同一份服务端过滤条件。
  const cb::list filter;
  // 剩余可返回条目数，每接收一页就扣除已采用的数量。
  uint32_t max;
  // 池和命名空间在各次分组读取之间保持一致。
  const object_locator_t oloc;
  // 累积已接受且尚未交付的条目。
  std::vector<T> ls;
private:
  // 持有唯一最终回调，接收错误、结果列表和续读游标。
  fu2::unique_function<void(bs::error_code,
			    std::vector<T>,
			    hobject_t) &&> on_finish;
public:
  // 分组读回填的映射版本，零表示尚未取得回复。
  epoch_t epoch = 0;
  // 负一表示尚未领取额度，非负值记录需要归还的字节数。
  int budget = -1;

  // 将范围和回调移入上下文，后续页面只转移上下文所有权。
  EnumerationContext(Objecter* objecter,
		     hobject_t end, cb::list filter,
		     uint32_t max, object_locator_t oloc,
		     decltype(on_finish) on_finish)
    : objecter(objecter), end(std::move(end)), filter(std::move(filter)),
      max(max), oloc(std::move(oloc)), on_finish(std::move(on_finish)) {}

  // 最终交付前统一归还额度，失败路径也使用同一出口。
  void operator()(bs::error_code ec,
		  std::vector<T> v,
		  hobject_t h) && {
    // 仅实际取得预算的上下文才归还操作数和字节额度。
    if (budget >= 0) {
      objecter->put_op_budget_bytes(budget);
      budget = -1;
    }

    // 一次性移交结果与下一位置，此后不能继续使用该回调。
    std::move(on_finish)(ec, std::move(v), std::move(h));
  }
};

// 单页回复对象将输出缓冲和枚举状态保留到异步读取结束。
template<typename T>
struct CB_EnumerateReply {
  // 本次分组读写入的编码结果。
  cb::list bl;

  // 回复交回原实例决定是否继续跨组读取。
  Objecter* objecter;
  // 独占持有枚举上下文，下一页将接管同一份状态。
  std::unique_ptr<EnumerationContext<T>> ctx;

  // 提交前取得上下文所有权，避免栈上临时对象提前失效。
  CB_EnumerateReply(Objecter* objecter,
		    std::unique_ptr<EnumerationContext<T>>&& ctx) :
    objecter(objecter), ctx(std::move(ctx)) {}

  // 回包时将缓冲和状态一起转交给解码路径。
  void operator()(bs::error_code ec) {
    objecter->_enumerate_reply(std::move(bl), ec, std::move(ctx));
  }
};

// 验证枚举范围和排序能力，再启动第一页分组读。
template<typename T>
void Objecter::enumerate_objects(
  int64_t pool_id,
  std::string_view ns,
  hobject_t start,
  hobject_t end,
  const uint32_t max,
  const cb::list& filter_bl,
  fu2::unique_function<void(bs::error_code,
			    std::vector<T>,
			    hobject_t) &&> on_finish) {
  // 有限终点小于起点时直接报告前置条件错误。
  if (!end.is_max() && start > end) {
    lderr(cct) << __func__ << ": start " << start << " > end " << end << dendl;
    std::move(on_finish)(osdc_errc::precondition_violated, {}, {});
    return;
  }

  // 零条上限无法推进分页，提交前拒绝。
  if (max < 1) {
    lderr(cct) << __func__ << ": result size may not be zero" << dendl;
    std::move(on_finish)(osdc_errc::precondition_violated, {}, {});
    return;
  }

  // 起点已经是最大哨兵时直接交付空结果。
  if (start.is_max()) {
    std::move(on_finish)({}, {}, {});
    return;
  }

  // 在共享锁下确认已有映射且当前集群支持所需顺序。
  shared_lock rl(rwlock);
  ceph_assert(osdmap->get_epoch());
  // 不支持按位排序时先放锁再向调用方报告不支持。
  if (!osdmap->test_flag(CEPH_OSDMAP_SORTBITWISE)) {
    rl.unlock();
    lderr(cct) << __func__ << ": SORTBITWISE cluster flag not set" << dendl;
    std::move(on_finish)(osdc_errc::not_supported, {}, {});
    return;
  }
  const pg_pool_t* p = osdmap->get_pg_pool(pool_id);
  // 起始池不存在时不建立分页上下文。
  if (!p) {
    lderr(cct) << __func__ << ": pool " << pool_id << " DNE in osd epoch "
	       << osdmap->get_epoch() << dendl;
    rl.unlock();
    std::move(on_finish)(osdc_errc::pool_dne, {}, {});
    return;
  } else {
    rl.unlock();
  }

  // 释放映射锁后将结束边界、条数上限和回调交给首轮读取。
  _issue_enumerate(start,
		   std::make_unique<EnumerationContext<T>>(
		     this, std::move(end), filter_bl,
		     max, object_locator_t{pool_id, ns},
		     std::move(on_finish)));
}

// 为传统客户端的对象条目类型实例化枚举入口。
template
void Objecter::enumerate_objects<librados::ListObjectImpl>(
  int64_t pool_id,
  std::string_view ns,
  hobject_t start,
  hobject_t end,
  const uint32_t max,
  const cb::list& filter_bl,
  fu2::unique_function<void(bs::error_code,
			    std::vector<librados::ListObjectImpl>,
			    hobject_t) &&> on_finish);

// 新客户端的条目类型复用相同的范围和分页约束。
template
void Objecter::enumerate_objects<neorados::Entry>(
  int64_t pool_id,
  std::string_view ns,
  hobject_t start,
  hobject_t end,
  const uint32_t max,
  const cb::list& filter_bl,
  fu2::unique_function<void(bs::error_code,
			    std::vector<neorados::Entry>,
			    hobject_t) &&> on_finish);



// 用本轮起始哈希定位分组，异步请求剩余条数。
template<typename T>
void Objecter::_issue_enumerate(hobject_t start,
				std::unique_ptr<EnumerationContext<T>> ctx) {
  ObjectOperation op;
  auto c = ctx.get();
  // 把过滤条件、起点和当前映射版本编码进列举操作。
  op.pg_nls(c->max, c->filter, start, osdmap->get_epoch());
  // 回复对象接管上下文，直到分组读取完成。
  auto on_ack = std::make_unique<CB_EnumerateReply<T>>(this, std::move(ctx));
  // I hate having to do this. Try to find a cleaner way
  // later.
  // 在移交回复对象前保存输出地址，所指成员随回调存活。
  auto epoch = &c->epoch;
  auto budget = &c->budget;
  auto pbl = &on_ack->bl;

  // Issue.  See you later in _enumerate_reply
  // 跟踪执行器工作，使分页等待期间仍有执行机会。
  auto e = boost::asio::prefer(
    service.get_executor(),
    boost::asio::execution::outstanding_work.tracked);
  // 以原始哈希提交分组读，沿用上下文预算并回填回复版本。
  pg_read(start.get_hash(),
	  c->oloc, op, pbl, 0,
	  asio::bind_executor(e,
			     [c = std::move(on_ack)]
			     (bs::error_code ec) mutable {
			       (*c)(ec);
			     }), epoch, budget);
}

// 传统条目使用对应类型的单页回复对象。
template
void Objecter::_issue_enumerate<librados::ListObjectImpl>(
  hobject_t start,
  std::unique_ptr<EnumerationContext<librados::ListObjectImpl>> ctx);
// 新客户端按自身条目类型延续同一分页状态。
template
void Objecter::_issue_enumerate<neorados::Entry>(
  hobject_t start, std::unique_ptr<EnumerationContext<neorados::Entry>> ctx);

// 解码单页，限制返回范围和条数，必要时继续获取下一页。
template<typename T>
void Objecter::_enumerate_reply(
  cb::list&& bl,
  bs::error_code ec,
  std::unique_ptr<EnumerationContext<T>>&& ctx)
{
  // 读取失败时通过上下文归还额度并交付错误，不返回部分列表。
  if (ec) {
    std::move(*ctx)(ec, {}, {});
    return;
  }

  // Decode the results
  auto iter = bl.cbegin();
  pg_nls_response_template<T> response;

  try {
    // 按调用方选择的条目类型解码结果和续读游标。
    response.decode(iter);
    // 存在尾部数据时按旧版扩展字段解码，避免误作下一页条目。
    if (!iter.end()) {
      // extra_info isn't used anywhere. We do this solely to preserve
      // backward compatibility
      cb::list legacy_extra_info;
      decode(legacy_extra_info, iter);
    }
  // 解析异常转换为最终错误，停止后续读取。
  } catch (const bs::system_error& e) {
    std::move(*ctx)(e.code(), {}, {});
    return;
  }

  // 重新检查异步等待期间目标池是否仍存在。
  shared_lock rl(rwlock);
  auto pool = osdmap->get_pg_pool(ctx->oloc.get_pool());
  rl.unlock();
  // 池已移除时无法按原规则计算下一位置。
  if (!pool) {
    // pool is gone, drop any results which are now meaningless.
    std::move(*ctx)(osdc_errc::pool_dne, {}, {});
    return;
  }

  hobject_t next;
  // 下一游标最多推进到调用方指定的排他终点。
  if ((response.handle <= ctx->end)) {
    next = response.handle;
  } else {
    next = ctx->end;

    // drop anything after 'end'
    // 服务端游标越界时从有序结果尾部逐个裁去超范围对象。
    while (!response.entries.empty()) {
      // 按定位键优先、对象名兜底的规则计算对象哈希。
      uint32_t hash = response.entries.back().locator.empty() ?
	pool->hash_key(response.entries.back().oid,
		       response.entries.back().nspace) :
	pool->hash_key(response.entries.back().locator,
		       response.entries.back().nspace);
      hobject_t last(response.entries.back().oid,
		     response.entries.back().locator,
		     CEPH_NOSNAP,
		     hash,
		     ctx->oloc.get_pool(),
		     response.entries.back().nspace);
      // 仅严格小于终点的条目可以保留，等于终点也需删除。
      if (last < ctx->end)
	break;
      response.entries.pop_back();
    }
  }

  // 整页能容纳时扣减剩余额度并追加所有条目。
  if (response.entries.size() <= ctx->max) {
    ctx->max -= response.entries.size();
    std::move(response.entries.begin(), response.entries.end(),
	      std::back_inserter(ctx->ls));
  } else {
    auto i = response.entries.begin();
    // 超出条数上限时仅移走允许的前缀，迭代器停在首个未返回对象。
    while (ctx->max > 0) {
      ctx->ls.push_back(std::move(*i));
      --(ctx->max);
      ++i;
    }
    // 用首个未返回对象重建游标，避免下一次跳过本页余项。
    uint32_t hash =
      i->locator.empty() ?
      pool->hash_key(i->oid, i->nspace) :
      pool->hash_key(i->locator, i->nspace);

    next = hobject_t{i->oid, i->locator,
		     CEPH_NOSNAP,
		     hash,
		     ctx->oloc.get_pool(),
		     i->nspace};
  }

  // 到达终点或条数用尽时一次交付累积结果和续读位置。
  if (next == ctx->end || ctx->max == 0) {
    std::move(*ctx)(ec, std::move(ctx->ls), std::move(next));
  } else {
    // 仍有余量时把上下文移交下一页，复用同一预算。
    _issue_enumerate(next, std::move(ctx));
  }
}

// 传统对象条目使用对应的回复解码入口。
template
void Objecter::_enumerate_reply<librados::ListObjectImpl>(
  cb::list&& bl,
  bs::error_code ec,
  std::unique_ptr<EnumerationContext<librados::ListObjectImpl>>&& ctx);

// 新客户端条目沿用相同的范围裁剪和续读入口。
template
void Objecter::_enumerate_reply<neorados::Entry>(
  cb::list&& bl,
  bs::error_code ec,
  std::unique_ptr<EnumerationContext<neorados::Entry>>&& ctx);

namespace {
  using namespace librados;

  template <typename T>
  void do_decode(std::vector<T>& items, std::vector<cb::list>& bls)
  {
    for (auto bl : bls) {
      auto p = bl.cbegin();
      T t;
      decode(t, p);
      items.push_back(t);
    }
  }

  struct C_ObjectOperation_scrub_ls : public Context {
    cb::list bl;
    uint32_t* interval;
    std::vector<inconsistent_obj_t> *objects = nullptr;
    std::vector<inconsistent_snapset_t> *snapsets = nullptr;
    int* rval;

    C_ObjectOperation_scrub_ls(uint32_t* interval,
			       std::vector<inconsistent_obj_t>* objects,
			       int* rval)
      : interval(interval), objects(objects), rval(rval) {}
    C_ObjectOperation_scrub_ls(uint32_t* interval,
			       std::vector<inconsistent_snapset_t>* snapsets,
			       int* rval)
      : interval(interval), snapsets(snapsets), rval(rval) {}
    void finish(int r) override {
      if (r < 0 && r != -EAGAIN) {
        if (rval)
          *rval = r;
	return;
      }

      if (rval)
        *rval = 0;

      try {
	decode();
      } catch (cb::error&) {
	if (rval)
	  *rval = -EIO;
      }
    }
  private:
    void decode() {
      scrub_ls_result_t result;
      auto p = bl.cbegin();
      result.decode(p);
      *interval = result.interval;
      if (objects) {
	do_decode(*objects, result.vals);
      } else {
	do_decode(*snapsets, result.vals);
      }
    }
  };

  template <typename T>
  void do_scrub_ls(::ObjectOperation* op,
		   const scrub_ls_arg_t& arg,
		   std::vector<T> *items,
		   uint32_t* interval,
		   int* rval)
  {
    OSDOp& osd_op = op->add_op(CEPH_OSD_OP_SCRUBLS);
    ceph_assert(interval);
    arg.encode(osd_op.indata);
    unsigned p = op->ops.size() - 1;
    auto h = new C_ObjectOperation_scrub_ls{interval, items, rval};
    op->set_handler(h);
    op->out_bl[p] = &h->bl;
    op->out_rval[p] = rval;
  }
}

void ::ObjectOperation::scrub_ls(const librados::object_id_t& start_after,
				 uint64_t max_to_get,
				 std::vector<librados::inconsistent_obj_t>* objects,
				 uint32_t* interval,
				 int* rval)
{
  scrub_ls_arg_t arg = {*interval, 0, start_after, max_to_get};
  do_scrub_ls(this, arg, objects, interval, rval);
}

void ::ObjectOperation::scrub_ls(const librados::object_id_t& start_after,
				 uint64_t max_to_get,
				 std::vector<librados::inconsistent_snapset_t> *snapsets,
				 uint32_t *interval,
				 int *rval)
{
  scrub_ls_arg_t arg = {*interval, 1, start_after, max_to_get};
  do_scrub_ls(this, arg, snapsets, interval, rval);
}
