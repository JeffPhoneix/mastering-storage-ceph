// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <stdlib.h>
#include <limits.h>
#include <sstream>
#include <regex>
#include <time.h>
#include <iterator>

#include "crush/CrushWrapper.h"

#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#include "include/stringify.h"

#include "mon/Monitor.h"
#include "mon/MonMap.h"
#include "mon/HealthMonitor.h"
#include "mon/OSDMonitor.h"
#include "mon/ConfigMonitor.h"
#include "mon/PoolCreateParams.h"
#include "osd/OSDMap.h"


#include "messages/MMonCommand.h"
#include "messages/MMonHealthChecks.h"

#include "common/config_values.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "common/prime.h"

#include "crush/CrushWrapper.h"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, this)
using namespace TOPNSPC::common;

using namespace std::literals;
using std::cerr;
using std::cout;
using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::setfill;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;
using std::unique_ptr;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;
using ceph::JSONFormatter;
using ceph::mono_clock;
using ceph::mono_time;
using ceph::parse_timespan;
using ceph::timespan_str;
static ostream& _prefix(std::ostream *_dout, const Monitor &mon,
                        const HealthMonitor *hmon) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name() << ").health ";
}

// 将成员报告表和主节点检查表绑定到同一监视器及服务，供写入时检查角色与可写性。
HealthMonitor::HealthMonitor(Monitor &m, Paxos &p, const string& service_name)
  : PaxosService(m, p, service_name)
  , quorum_checks(m, *this)
  , leader_checks(m, *this)
{
}

// 初始化钩子不采集健康信息，采集由周期检查驱动。
void HealthMonitor::init()
{
  dout(10) << __func__ << dendl;
}

// 初建时没有预置告警，后续按实际采样填充。
void HealthMonitor::create_initial()
{
  dout(10) << __func__ << dendl;
}

// 从本地已提交状态恢复三类输入，公共汇总已由基类读取。
void HealthMonitor::update_from_paxos(bool *need_bootstrap)
{
  // 每次按服务提交号校准本机版本，不通过引导标志请求重启。
  version = get_last_committed();
  dout(10) << __func__ << dendl;

  bufferlist qbl;
  // 按成员编号恢复各监视器上次提交的报告。
  mon.store->get(service_name, "quorum", qbl);
  if (qbl.length()) {
    auto p = qbl.cbegin();
    // 解码会同时清空该表的待写副本。
    quorum_checks.decode(p);
  } else {
    // 缺少成员数据时清掉旧表，避免沿用上轮告警。
    quorum_checks.clear();
  }

  bufferlist lbl;
  // 主节点独有检查单独存储，便于与各成员的报告重新合并。
  mon.store->get(service_name, "leader", lbl);
  if (lbl.length()) {
    auto p = lbl.cbegin();
    // 用存储中的整表替换当前主节点检查结果。
    leader_checks.decode(p);
  } else {
    // 空记录表示本次没有可恢复的主节点检查。
    leader_checks.clear();
  }

  {
    bufferlist bl;
    // 静默策略独立于告警内容，回读后才影响对外状态。
    mon.store->get(service_name, "mutes", bl);
    if (bl.length()) {
      auto p = bl.cbegin();
      // 恢复告警码对应的到期时间、粘性标记和比较基准。
      decode(mutes, p);
    } else {
      // 没有静默记录时撤销本机原先的屏蔽。
      mutes.clear();
    }
  }

  dout(20) << "dump:";
  JSONFormatter jf(true);
  jf.open_object_section("health");
  jf.open_object_section("quorum_health");
  for (auto& [rank, checks] : quorum_checks.get_map()) {
    string s = string("mon.") + stringify(rank);
    jf.dump_object(s.c_str(), checks);
  }
  jf.close_section();
  jf.dump_object("leader_health", leader_checks.get_map());
  jf.close_section();
  jf.flush(*_dout);
  *_dout << dendl;
}

// 以已提交静默表作为下一轮命令与到期检查的起点。
void HealthMonitor::create_pending()
{
  dout(10) << " " << version << dendl;
  // 单独复制可避免未提交的静默提前影响查询。
  pending_mutes = mutes;
}

// 从各成员及主节点的检查结果重新生成本服务的告警汇总。
void health_monitor_detail::rebuild_health_checks(
  health_check_map_t& pending_health,
  const std::map<int, health_check_map_t>& quorum_checks,
  const health_check_map_t& leader_checks,
  const MonMap& monmap)
{
  // Rebuild the aggregate from the current per-member and leader checks.
  // 先清空目标，使已恢复的故障和旧计数不会混入这次合并。
  pending_health.clear();
  // combine per-mon details carefully...
  // 每个告警码单独收集报告者名称，供摘要替换占位符。
  map<string,set<string>> names; // code -> <mon names>
  // 按成员逐份合并，名称由当前 MonMap 中的编号解析。
  for (auto& [rank, check_map] : quorum_checks) {
    for (auto q : check_map.checks) {
      // 同一成员对同一告警码只贡献一个名称。
      names[q.first].insert(monmap.get_name(rank));
    }
    // 相同告警码追加明细并累加计数，沿用首份摘要。
    pending_health.merge(check_map);
  }
  // 汇总完所有成员后才能按报告者数量决定摘要的单复数。
  for (auto &p : pending_health.checks) {
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%hasorhave%"),
      names[p.first].size() > 1 ? "have" : "has");
    // 把报告该告警的成员集合填入摘要。
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%names%"), stringify(names[p.first]));
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%plurals%"),
      names[p.first].size() > 1 ? "s" : "");
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%isorare%"),
      names[p.first].size() > 1 ? "are" : "is");
  }
  // 主节点检查单独生成，不参与成员名称占位符替换。
  pending_health.merge(leader_checks);
}

// 在临时副本上验证已发布汇总能否从已提交输入重建。
bool health_monitor_detail::health_checks_are_current(
  const health_check_map_t& current_health,
  const std::map<int, health_check_map_t>& quorum_checks,
  const health_check_map_t& leader_checks,
  const MonMap& monmap)
{
  // 避免检查过程直接改写对外可见的汇总。
  auto rebuilt_health = current_health;
  // 使用与提案编码相同的合并规则和当前成员名称。
  rebuild_health_checks(
    rebuilt_health, quorum_checks, leader_checks, monmap);
  // 返回假时即使采样未变，主节点也需要重新提议汇总。
  return rebuilt_health == current_health;
}

// 将健康服务的源数据写入共享事务，再为基类生成待发布汇总。
void HealthMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  // 编码阶段先推进本机计数，提交状态仍以之后的回读为准。
  ++version;
  dout(10) << " " << version << dendl;
  // 将目标服务版本与本轮输入写进同一事务。
  put_last_committed(t, version);

  bufferlist qbl;
  // 保存此刻各成员待写报告的完整快照。
  encode(quorum_checks.get_pending_map(), qbl);
  t->put(service_name, "quorum", qbl);
  bufferlist lbl;
  // 主节点检查在下方再次复核前就已序列化。
  encode(leader_checks.get_pending_map(), lbl);
  t->put(service_name, "leader", lbl);
  {
    bufferlist bl;
    // 静默规则与检查输入同批保存，查询仍读取已提交副本。
    encode(pending_mutes, bl);
    t->put(service_name, "mutes", bl);
  }

  // 取得基类待写汇总，返回后由基类编码到公共健康键。
  auto& pending_health = get_health_checks_pending_writeable();

  /* populate leader_health health checks */
  // 再按当前成员和拓扑复核，此步不会改写上面已编码的缓冲区。
  check_leader_health();
  // 汇总取复核后的两张待写表，后续周期会核对它与已提交输入是否一致。
  health_monitor_detail::rebuild_health_checks(
    pending_health, quorum_checks.get_pending_map(),
    leader_checks.get_pending_map(), *mon.monmap);
}

// 给健康服务保留最近几版的裁剪余量。
version_t HealthMonitor::get_trim_to() const
{
  // we don't actually need *any* old states, but keep a few.
  // 超过五版才做减法，否则返回零避免下溢。
  if (version > 5) {
    return version - 5;
  }
  return 0;
}

// 将健康命令和成员报告分流，返回假才进入主节点写路径。
bool HealthMonitor::preprocess_query(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    // 命令先做格式和会话检查，失败就在读阶段回复。
    return preprocess_command(op);
  case MSG_MON_HEALTH_CHECKS:
    // 成员报告需要更新共识状态，不能在本地查询阶段消费。
    return false;
  default:
    // 未知消息标记为无需回复，阻止框架继续转发。
    mon.no_reply(op);
    derr << "Unhandled message type " << m->get_type() << dendl;
    return true;
  }
}

// 在可写主节点区分成员快照与静默策略更新。
bool HealthMonitor::prepare_update(MonOpRequestRef op)
{
  Message *m = op->get_req();
  dout(7) << "prepare_update " << *m
	  << " from " << m->get_orig_source_inst() << dendl;
  switch (m->get_type()) {
  case MSG_MON_HEALTH_CHECKS:
    // 成员上报替换对应编号的待写检查。
    return prepare_health_checks(op);
  case MSG_MON_COMMAND:
    // 命令路径自行决定立即答错还是注册提交回调。
    return prepare_command(op);
  default:
    // 未识别消息不触发提案。
    return false;
  }
}

// 在转发或等待可写之前拦截格式错误和缺少会话的命令。
bool HealthMonitor::preprocess_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  bufferlist rdata;

  cmdmap_t cmdmap;
  // 命令载荷无法解析时以当前已提交版本答复参数错误。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  MonSession *session = op->get_session();
  // 没有会话就拒绝操作，避免无身份请求进入写路径。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata,
		       get_last_committed());
    return true;
  }
  // more sanity checks
  // 尝试按字符串提取格式和前缀，类型错误在此就地返回。
  try {
    string format;
    cmd_getval(cmdmap, "format", format);
    string prefix;
    cmd_getval(cmdmap, "prefix", prefix);
  } catch (const bad_cmd_get& e) {
    mon.reply_command(op, -EINVAL, e.what(), rdata, get_last_committed());
    return true;
  }
  // 基本检查通过仍需主节点修改静默表。
  return false;
}

// 根据命令更新待提交的静默规则并为成功请求安排延迟应答。
bool HealthMonitor::prepare_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();

  std::stringstream ss;
  bufferlist rdata;

  cmdmap_t cmdmap;
  // 从原消息重建参数表，解析失败已回复但此处仍返回真。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  MonSession *session = op->get_session();
  // 再次检查会话是否存在，拒绝时不触碰待写规则。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata, get_last_committed());
    return true;
  }

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);

  int r = 0;

  // 静默以告警码为键，重复设置会覆盖原有策略。
  if (prefix == "health mute") {
    string code;
    bool sticky = false;
    // 缺失或空告警码都不能作为静默目标。
    if (!cmd_getval(cmdmap, "code", code) ||
	code == "") {
      r = -EINVAL;
      ss << "must specify an alert code to mute";
      goto out;
    }
    // 未指定粘性时按告警当前状态建立自动解除条件。
    cmd_getval(cmdmap, "sticky", sticky);
    string ttl_str;
    utime_t ttl;
    std::chrono::seconds secs;
    // 省略时限则保留零时间戳，显式给出的时长须可解析。
    if (cmd_getval(cmdmap, "ttl", ttl_str)) {
      try {
        // 统一换算为秒，显式零秒视为无效时长。
        secs = parse_timespan(ttl_str);
        if (secs == 0s) {
          throw std::invalid_argument("timespan = 0");
        }
      // 格式错误和零时长都在暂存之前返回参数错误。
      } catch (const std::invalid_argument& e) {
        ss << "invalid duration: " << ttl_str << " (" << e.what() << ")";
        r = -EINVAL;
        goto out;
      }
      
      // 用当前墙上时间加持续秒数，保存可跨节点比较的绝对到期时间。
      ttl = ceph_clock_now();
      ttl += std::chrono::duration<double>(secs).count();
    }
    health_check_map_t all;
    // 汇集所有服务已提交的告警，为非粘性规则取比较基准。
    gather_all_health_checks(&all);
    string summary;
    int64_t count = 0;
    // 粘性规则允许预先屏蔽尚未出现的告警。
    if (!sticky) {
      auto p = all.checks.find(code);
      // 普通静默必须能找到当前告警，否则返回不存在。
      if (p == all.checks.end()) {
	r = -ENOENT;
	ss << "health alert " << code << " is not currently raised";
	goto out;
      }
      // 同时记录计数和摘要，后续按计数是否为零选择比较方式。
      count = p->second.count;
      summary = p->second.summary;
    }
    // 校验完成才写入待提交表，不直接改变查询使用的静默项。
    auto& m = pending_mutes[code];
    m.code = code;
    m.ttl = ttl;
    m.sticky = sticky;
    m.summary = summary;
    m.count = count;
  // 解除静默可以指定单个告警，也可以清空全部规则。
  } else if (prefix == "health unmute") {
    string code;
    // 指定告警码时只删该项，即使原先不存在也走成功路径。
    if (cmd_getval(cmdmap, "code", code)) {
      pending_mutes.erase(code);
    } else {
      // 未指定告警码才清空整张待写表。
      pending_mutes.clear();
    }
  } else {
    ss << "Command '" << prefix << "' not implemented!";
    // 不支持的命令直接返回未实现。
    r = -ENOSYS;
  }

out:
  dout(4) << __func__ << " done, r=" << r << dendl;
  /* Compose response */
  string rs;
  getline(ss, rs);

  // 成功请求交给框架提案，不能在这里提前确认静默生效。
  if (r >= 0) {
    // success.. delay reply
    // 本轮各服务应用后回调应答，重试信号重新派发原命令，取消则停止。
    wait_for_commit(op, new Monitor::C_Command(mon, op, r, rs,
					      get_last_committed() + 1));
    return true;
  } else {
    // reply immediately
    // 校验失败立即带当前提交版本答复，返回假阻止提案。
    mon.reply_command(op, r, rs, rdata, get_last_committed());
    return false;
  }
}

// 主节点按消息来源接收成员的完整健康快照。
bool HealthMonitor::prepare_health_checks(MonOpRequestRef op)
{
  auto m = op->get_req<MMonHealthChecks>();
  // no need to check if it's changed, the peon has done so
  // 以发送方编号为索引，报告正文只提供检查结果。
  auto rank = m->get_source().num();
  // 取可写副本要求当前角色为主节点且服务可写。
  auto& pending = quorum_checks.get_pending_map_writeable();
  // 整份移入可让空报告清除旧告警，返回真请求框架提案。
  pending[rank] = std::move(m->health_checks);
  return true;
}

// 周期采样由所有活跃成员执行，只有主节点负责提议汇总和静默变化。
void HealthMonitor::tick()
{
  // 服务未激活时不采样也不尝试修改待写表。
  if (!is_active()) {
    return;
  }
  dout(10) << __func__ << dendl;
  bool changed = false;
  // 先检查本机，非主成员有变化会在调用内发给主节点。
  if (check_member_health()) {
    changed = true;
  }
  // 从节点已完成上报职责，无权修改全局检查或提交提案。
  if (!mon.is_leader()) {
    return;
  }
  // 主节点清理离开法定集合的报告并重新计算全局检查。
  if (check_leader_health()) {
    changed = true;
  }
  // A previous election can leave the aggregate out of sync with its sources.
  // 用已提交输入独立校验汇总，避免换届遗留的不一致长期保留。
  if (!health_monitor_detail::health_checks_are_current(
        get_health_checks(), quorum_checks.get_map(),
        leader_checks.get_map(), *mon.monmap)) {
    changed = true;
  }
  // 即使检查内容不变，也可能有静默到期或基准需要下调。
  if (check_mutes()) {
    changed = true;
  }
  // 任何一项变化都由本轮一次提案带出。
  if (changed) {
    propose_pending();
  }
}

// 在主节点逐条判断待写静默是否到期、失效或需要收紧。
bool HealthMonitor::check_mutes()
{
  bool changed = false;
  // 整轮共用同一墙上时刻，和命令记录的绝对到期时间比较。
  auto now = ceph_clock_now();
  health_check_map_t all;
  // 以各服务已提交的告警作为参照，包含当前被静默的项。
  gather_all_health_checks(&all);
  auto p = pending_mutes.begin();
  // 删除时接续返回的迭代器，只有保留的条目才在末尾递增。
  while (p != pending_mutes.end()) {
    // 非零期限已到就优先解除，粘性规则也受时限约束。
    if (p->second.ttl != utime_t() &&
	p->second.ttl <= now) {
      mon.clog->info() << "Health alert mute " << p->first
			<< " cleared (passed TTL " << p->second.ttl << ")";
      p = pending_mutes.erase(p);
      changed = true;
      continue;
    }
    // 粘性规则跳过告警消失、数量和摘要变化检查。
    if (!p->second.sticky) {
      auto q = all.checks.find(p->first);
      // 告警已消失就移除普通静默，使下次复发可见。
      if (q == all.checks.end()) {
	mon.clog->info() << "Health alert mute " << p->first
			  << " cleared (health alert cleared)";
	p = pending_mutes.erase(p);
	changed = true;
	continue;
      }
      // 非零基准按计数判定，零基准改为比较摘要。
      if (p->second.count) {
	// count-based mute
	// 数量超过静默基准表示影响扩大，立即标记解除。
	if (q->second.count > p->second.count) {
	  mon.clog->info() << "Health alert mute " << p->first
			    << " cleared (count increased from " << p->second.count
			    << " to " << q->second.count << ")";
	  p = pending_mutes.erase(p);
	  changed = true;
	  continue;
	}
	// 数量减少时保留静默并收紧基准，之后回升就会触发解除。
	if (q->second.count < p->second.count) {
	  // rachet down the mute
	  dout(10) << __func__ << " mute " << p->first << " count "
		   << p->second.count << " -> " << q->second.count
		   << dendl;
	  // 新基准也需提交，否则下一轮仍会使用旧计数。
	  p->second.count = q->second.count;
	  changed = true;
	}
      } else {
	// summary-based mute
	// 无计数基准的告警一旦摘要变化就不再沿用旧静默。
	if (p->second.summary != q->second.summary) {
	  mon.clog->info() << "Health alert mute " << p->first
			    << " cleared (summary changed)";
	  p = pending_mutes.erase(p);
	  changed = true;
	  continue;
	}
      }
    }
    ++p;
  }
  // 删除或下调基准都需要由调用者发起提案。
  return changed;
}

// 把所有 Paxos 服务的已提交检查追加到调用者提供的汇总表。
void HealthMonitor::gather_all_health_checks(health_check_map_t *all)
{
  for (auto& svc : mon.paxos_service) {
    // 相同告警码合并明细和计数，此时暂不排除静默项。
    all->merge(svc->get_health_checks());
  }
}

// 根据未静默告警确定整体级别，明细仍可保留已静默的检查。
health_status_t HealthMonitor::get_health_status(
  bool want_detail,
  Formatter *f,
  std::string *plain,
  const char *sep1,
  const char *sep2)
{
  health_check_map_t all;
  // 先汇集各服务状态，使静默策略能统一作用于相同告警码。
  gather_all_health_checks(&all);
  // 没有未静默告警时保持健康状态。
  health_status_t r = HEALTH_OK;
  for (auto& p : all.checks) {
    // 只看已提交的静默表，等待提案的变更还不影响此处。
    if (!mutes.count(p.first)) {
      // 严重程度枚举值越小越严重，保留所有可见项中的最小值。
      if (r > p.second.severity) {
	r = p.second.severity;
      }
    }
  }
  if (f) {
    f->open_object_section("health");
    f->dump_stream("status") << r;
    f->open_object_section("checks");
    for (auto& p : all.checks) {
      f->open_object_section(p.first.c_str());
      p.second.dump(f, want_detail);
      f->dump_bool("muted", mutes.count(p.first));
      f->close_section();
    }
    f->close_section();
    f->open_array_section("mutes");
    for (auto& p : mutes) {
      f->dump_object("mute", p.second);
    }
    f->close_section();
    f->close_section();
  } else {
    auto now = ceph_clock_now();
    // one-liner: HEALTH_FOO[ thing1[; thing2 ...]]
    string summary;
    for (auto& p : all.checks) {
      if (!mutes.count(p.first)) {
	if (!summary.empty()) {
	  summary += sep2;
	}
	summary += p.second.summary;
      }
    }
    *plain = stringify(r);
    if (summary.size()) {
      *plain += sep1;
      *plain += summary;
    }
    if (!mutes.empty()) {
      if (summary.size()) {
	*plain += sep2;
      } else {
	*plain += sep1;
      }
      *plain += "(muted:";
      for (auto& p : mutes) {
	*plain += " ";
	*plain += p.first;
	if (p.second.ttl) {
	  if (p.second.ttl > now) {
	    auto left = p.second.ttl;
	    left -= now;
	    *plain += "("s + utimespan_str(left) + ")";
	  } else {
	    *plain += "(0s)";
	  }
	}
      }
      *plain += ")";
    }
    *plain += "\n";
    // detail
    if (want_detail) {
      for (auto& p : all.checks) {
	auto q = mutes.find(p.first);
	if (q != mutes.end()) {
	  *plain += "(MUTED";
	  if (q->second.ttl != utime_t()) {
	    if (q->second.ttl > now) {
	      auto left = q->second.ttl;
	      left -= now;
	      *plain += " ttl ";
	      *plain += utimespan_str(left);
	    } else {
	      *plain += "0s";
	    }
	  }
	  if (q->second.sticky) {
	    *plain += ", STICKY";
	  }
	  *plain += ") ";
	}
	*plain += "["s + short_health_string(p.second.severity) + "] " +
	  p.first + ": " + p.second.summary + "\n";
	for (auto& d : p.second.detail) {
	  *plain += "    ";
	  *plain += d;
	  *plain += "\n";
	}
      }
    }
  }
  return r;
}

// 根据本机资源、会话和配置构造完整报告，仅在与已提交结果不同时更新。
bool HealthMonitor::check_member_health()
{
  dout(20) << __func__ << dendl;
  bool changed = false;
  // 读取不安全会话明细的截断上限，避免逐一列出过多连接。
  const auto max = g_conf().get_val<uint64_t>("mon_health_max_detail");

  // snapshot of usage
  DataStats stats;
  // 采样监视器数据目录所在文件系统，空间阈值按可用百分比判断。
  get_fs_stats(stats.fs_stats, g_conf()->mon_data.c_str());
  map<string,uint64_t> extra;
  // 另取数据库估算字节数及分项，用于判断数据库自身是否过大。
  uint64_t store_size = mon.store->get_estimated_size(extra);
  // 此处要求估算总量为正，零值会触发断言。
  ceph_assert(store_size > 0);
  stats.store_stats.bytes_total = store_size;
  stats.store_stats.bytes_sst = extra["sst"];
  stats.store_stats.bytes_log = extra["log"];
  stats.store_stats.bytes_misc = extra["misc"];
  // 用墙上时间标记本次采样。
  stats.last_update = ceph_clock_now();
  dout(10) << __func__ << " avail " << stats.fs_stats.avail_percent << "%"
	   << " total " << byte_u_t(stats.fs_stats.byte_total)
	   << ", used " << byte_u_t(stats.fs_stats.byte_used)
	   << ", avail " << byte_u_t(stats.fs_stats.byte_avail) << dendl;

  if (mon.logger) {
    mon.logger->set(l_mon_data_disk_total_bytes, stats.fs_stats.byte_total);
    mon.logger->set(l_mon_data_disk_avail_bytes, stats.fs_stats.byte_avail);
    mon.logger->set(l_mon_data_disk_avail_percent, stats.fs_stats.avail_percent);
    mon.logger->set(l_mon_db_total_bytes, stats.store_stats.bytes_total);
  }

  // MON_DISK_{LOW,CRIT,BIG}
  // 每轮重新构造告警集合，条件消失的旧告警自然不再出现。
  health_check_map_t next;
  // 可用比例等于临界值也报错，优先级高于低空间警告。
  if (stats.fs_stats.avail_percent <= g_conf()->mon_data_avail_crit) {
    stringstream ss, ss2;
    ss << "mon%plurals% %names% %isorare% very low on available space";
    // 每个命中成员贡献一次计数，名称留给汇总阶段替换。
    auto& d = next.add("MON_DISK_CRIT", HEALTH_ERR, ss.str(), 1);
    ss2 << "mon." << mon.name << " has " << stats.fs_stats.avail_percent
	<< "% avail";
    d.detail.push_back(ss2.str());
  // 未到临界值但达到警告线时仅生成低空间警告。
  } else if (stats.fs_stats.avail_percent <= g_conf()->mon_data_avail_warn) {
    stringstream ss, ss2;
    ss << "mon%plurals% %names% %isorare% low on available space";
    auto& d = next.add("MON_DISK_LOW", HEALTH_WARN, ss.str(), 1);
    ss2 << "mon." << mon.name << " has " << stats.fs_stats.avail_percent
	<< "% avail";
    d.detail.push_back(ss2.str());
  }
  // 数据库大小按字节独立比较，可能与文件系统空间告警同时出现。
  if (stats.store_stats.bytes_total >= g_conf()->mon_data_size_warn) {
    stringstream ss, ss2;
    ss << "mon%plurals% %names% %isorare% using a lot of disk space";
    auto& d = next.add("MON_DISK_BIG", HEALTH_WARN, ss.str(), 1);
    ss2 << "mon." << mon.name << " is "
	<< byte_u_t(stats.store_stats.bytes_total)
	<< " >= mon_data_size_warn ("
	<< byte_u_t(g_conf()->mon_data_size_warn) << ")";
    d.detail.push_back(ss2.str());
  }

  // OSD_NO_DOWN_OUT_INTERVAL
  {
    // Warn if 'mon_osd_down_out_interval' is set to zero.
    // Having this option set to zero on the leader acts much like the
    // 'noout' flag.  It's hard to figure out what's going wrong with clusters
    // without the 'noout' flag set but acting like that just the same, so
    // we report a HEALTH_WARN in case this option is set to zero.
    // This is an ugly hack to get the warning out, but until we find a way
    // to spread global options throughout the mon cluster and have all mons
    // using a base set of the same options, we need to work around this sort
    // of things.
    // There's also the obvious drawback that if this is set on a single
    // monitor on a 3-monitor cluster, this warning will only be shown every
    // third monitor connection.
    // 本机启用警告且自动移出间隔为零秒时报告该配置。
    if (g_conf()->mon_warn_on_osd_down_out_interval_zero &&
        g_conf()->mon_osd_down_out_interval == 0) {
      ostringstream ss, ds;
      ss << "mon%plurals% %names% %hasorhave% mon_osd_down_out_interval set to 0";
      auto& d = next.add("OSD_NO_DOWN_OUT_INTERVAL", HEALTH_WARN, ss.str(), 1);
      ds << "mon." << mon.name << " has mon_osd_down_out_interval set to 0";
      d.detail.push_back(ds.str());
    }
  }

  // AUTH_INSECURE_GLOBAL_ID_RECLAIM
  // 同时允许旧式回收并启用告警时才有必要扫描实际会话。
  if (g_conf().get_val<bool>("mon_warn_on_insecure_global_id_reclaim") &&
      g_conf().get_val<bool>("auth_allow_insecure_global_id_reclaim")) {
    // Warn if there are any clients that are insecurely renewing their global_id
    // 在会话表锁内读取列表与身份，避免连接移除时迭代器或会话失效，离开分支自动解锁。
    std::lock_guard l(mon.session_map_lock);
    list<std::string> detail;
    // 逐个检查会话的全局编号回收状态，达到明细上限即停止。
    for (auto p = mon.session_map.sessions.begin();
	 p != mon.session_map.sessions.end();
	 ++p) {
      // 只记录实际采用不安全方式回收编号的连接。
      if ((*p)->global_id_status == global_id_status_t::RECLAIM_INSECURE) {
	ostringstream ds;
	ds << (*p)->entity_name << " at " << (*p)->addrs
	   << " is using insecure global_id reclaim";
	detail.push_back(ds.str());
	// 先追加本条再检查上限，达到上限还会加入省略标记。
	if (detail.size() >= max) {
	  detail.push_back("...");
	  break;
	}
      }
    }
    // 没有命中会话时不产生实际使用告警。
    if (!detail.empty()) {
      ostringstream ss;
      ss << "client%plurals% %isorare% using insecure global_id reclaim";
      // 计数取截断后的明细长度，可能包含省略标记。
      auto& d = next.add("AUTH_INSECURE_GLOBAL_ID_RECLAIM", HEALTH_WARN, ss.str(),
			 detail.size());
      d.detail.swap(detail);
    }
  }
  // AUTH_INSECURE_GLOBAL_ID_RECLAIM_ALLOWED
  // 允许不安全回收本身可独立告警，无需已有客户端采用该方式。
  if (g_conf().get_val<bool>("mon_warn_on_insecure_global_id_reclaim_allowed") &&
      g_conf().get_val<bool>("auth_allow_insecure_global_id_reclaim")) {
    ostringstream ss, ds;
    ss << "mon%plurals% %isorare% allowing insecure global_id reclaim";
    auto& d = next.add("AUTH_INSECURE_GLOBAL_ID_RECLAIM_ALLOWED", HEALTH_WARN, ss.str(), 1);
    ds << "mon." << mon.name << " has auth_allow_insecure_global_id_reclaim set to true";
    d.detail.push_back(ds.str());
  }

  // POOL_DEFAULT_CONFIG_OVERRIDE
  {
    // 借用配置服务的当前规则，查找被覆盖的全局建池默认值。
    const ConfigMap& config_map = mon.configmon()->get_config_map();
    auto global_value = [&](const string& name) -> std::optional<string> {
      // 同名选项可带不同掩码，逐条查找无掩码的全局基准。
      auto [first, last] = config_map.global.options.equal_range(name);
      for (auto i = first; i != last; ++i) {
        // 只有未限定适用范围的值才作为全局比较基准。
        if (i->second.mask.empty()) {
          return i->second.raw_value;
        }
      }
      // 缺少基准时无法认定某项覆盖了全局值。
      return std::nullopt;
    };
    list<string> detail;
    // 先检查本监视器匹配到的数据库特定配置段。
    for (const auto& [name, section] :
           mon.configmon()->pool_default_db_overrides()) {
      // 只要存在全局基准就记录该覆盖来源，此处不比较值是否相等。
      if (global_value(name)) {
        detail.push_back(name + " is set in section " + section +
                         " of the configuration database");
      }
    }
    // 对本地文件、环境和命令行等来源另外核对实际生效值。
    for (const auto& name :
           local_pool_default_overrides(g_conf().get_config_values())) {
      auto global = global_value(name);
      string local;
      // 读出本机最终值，只有与已设置的全局值不同才记录。
      g_conf().get_val(name, &local);
      if (global && *global != local) {
        detail.push_back("mon." + mon.name + " has " + name + " = " + local +
                         " in its local configuration; the global value is " +
                         *global);
      }
    }
    // 两类覆盖合并为一个告警，计数取明细条数。
    if (!detail.empty()) {
      ostringstream ss;
      ss << "mon%plurals% %names% %hasorhave% pool creation defaults that "
         << "override their global values";
      auto& d = next.add("POOL_DEFAULT_CONFIG_OVERRIDE", HEALTH_WARN, ss.str(),
                         detail.size());
      d.detail.swap(detail);
    }
  }

  {
    // 与按本机编号保存的已提交报告比较，未提交的发送不算确认。
    auto& current_quorum_checks = quorum_checks.get_map();
    auto p = current_quorum_checks.find(mon.rank);
    // 没有历史报告且本次为空时可以省去首次空上报。
    if (p == current_quorum_checks.end()) {
      if (next.empty()) {
        return false;
      }
    } else {
      // 已有报告且内容相同就无需更新，原有告警全部恢复则仍需上报空表。
      if (p->second == next) {
        return false;
      }
    }
  }

  // 主节点可直接填写自身的待写槽位。
  if (mon.is_leader()) {
    // prepare to propose
    auto& pending_quorum_checks = quorum_checks.get_pending_map_writeable();
    // 替换本机快照并通知周期检查需要提案。
    pending_quorum_checks[mon.rank] = next;
    changed = true;
  } else {
    // tell the leader
    // 从节点把完整快照交给当前主节点，本地仍返回假，后续按已提交结果再比较。
    mon.send_mon_message(new MMonHealthChecks(next), mon.get_leader());
  }

  return changed;
}

// 主节点剔除失去成员资格的报告，并按当前集群视图重建全局告警。
bool HealthMonitor::check_leader_health()
{
  dout(20) << __func__ << dendl;
  bool changed = false;

  // prune quorum_health
  {
    // 当前法定集合决定哪些成员的报告仍能参与汇总。
    auto& qset = mon.get_quorum();
    auto& pending_quorum_checks = quorum_checks.get_pending_map_writeable();
    auto p = pending_quorum_checks.begin();
    // 遍历待写表以便连同本轮收到的报告一起核对。
    while (p != pending_quorum_checks.end()) {
      // 不在集合中的编号必须移除，即使全局检查未变也要提案。
      if (qset.count(p->first) == 0) {
	p = pending_quorum_checks.erase(p);
	changed = true;
      } else {
	++p;
      }
    }
  }

  auto& pending = leader_checks.get_pending_map_writeable();
  // 从空表重建，使恢复正常或已关闭的告警能被撤销。
  pending.clear(); /* start over */

 // DAEMON_OLD_VERSION
  // 开启版本告警后才执行带延迟的混合版本检查。
  if (g_conf().get_val<bool>("mon_warn_on_older_version")) {
    check_for_older_version(&pending);
  }
  std::set<std::string> mons_down;
  // MON_DOWN
  // 先收集超过宽限期且不在法定集合的监视器名称。
  check_for_mon_down(&pending, mons_down);
  // MON_NETSPLIT
  // 用同一批离线成员过滤网络分区候选，避免重复归因。
  check_netsplit(&pending, mons_down);
  // MON_CLOCK_SKEW
  // 根据已有测时样本更新时钟偏差告警。
  check_for_clock_skew(&pending);
  // MON_MSGR2_NOT_ENABLED
  // 告警开关打开后还需核对协议绑定和特性门槛。
  if (g_conf().get_val<bool>("mon_warn_on_msgr2_not_enabled")) {
    check_if_msgr2_enabled(&pending);
  }
  // STRETCH MODE
  // 把拉伸模式成员的位置与当前 CRUSH 图交叉检查。
  check_mon_crush_loc_stretch_mode(&pending);

  //CHECK_ERASURE_CODE_PROFILE
  // 从当前 OSDMap 检查纠删码参数和弃用项。
  check_erasure_code_profiles(&pending);

  // MON_COLOCATED
  // 按开关决定是否检查多个监视器共用地址的情况。
  if (g_conf().get_val<bool>("mon_warn_on_colocated_monitors")) {
    check_for_colocated_monitors(&pending);
  }

  // 与已提交主节点检查比较，同时保留前面成员清理产生的变化标志。
  if (pending != leader_checks.get_map()) {
    changed = true;
  }
  return changed;
}

// 按公开的第二版协议地址识别可能共址的监视器。
void HealthMonitor::check_for_colocated_monitors(health_check_map_t *checks)
{
  std::unordered_map<std::string, std::vector<std::string>> unique_addrs;
  // 从 MonMap 枚举成员，按去掉端口后的地址分组。
  for (auto& [mon_id, mon_info] : mon.monmap->mon_info) {
    std::string ip = mon_info.public_addrs.msgr2_addr().ip_only_to_str();
    unique_addrs[ip].push_back(mon_id);
  }

  bool has_colocated_mon = false;
  ostringstream ss, ds;
  // 每组单独计数，同一地址出现多次才纳入告警。
  for (const auto& [ip, mon_ids]: unique_addrs) {
    unsigned size = mon_ids.size();
    if (size > 1) {
      has_colocated_mon = true;
      fmt::print(ss, "{} monitors ({}) share the same ip = {}\n",
                 size, fmt::join(mon_ids, ","), ip);
      // 将该地址下每个成员都加入详情。
      for (const auto& name: mon_ids) {
        ds << "mon." << name << " is on the same node as another monitor\n";
      }
    }
  }
  
  // 多组共址共用一个告警，计数固定为一。
  if (has_colocated_mon) {
    auto& d = checks->add("MON_COLOCATED", HEALTH_WARN, ss.str(), 1);
    d.detail.push_back(ds.str());
  }
}

// 在单调时钟的等待窗口结束后检查守护进程版本分布。
void HealthMonitor::check_for_older_version(health_check_map_t *checks)
{
  // 静态起点跨调用保留，不写入健康服务事务。
  static ceph::coarse_mono_time old_version_first_time =
    ceph::coarse_mono_clock::zero();

  auto now = ceph::coarse_mono_clock::now();
  // 首次检查先记时，此时尚未查询版本分布。
  if (ceph::coarse_mono_clock::is_zero(old_version_first_time)) {
    old_version_first_time = now;
  }
  const auto warn_delay = g_conf().get_val<std::chrono::seconds>("mon_warn_older_version_delay");
  // 严格超过配置的秒数后才收集版本，等于阈值时继续等待。
  if (now - old_version_first_time > warn_delay) {
    std::map<string, std::list<string> > all_versions;
    // 按版本字符串收集对应守护进程列表。
    mon.get_all_versions(all_versions);
    // 至少两组版本才有旧版本需要报告。
    if (all_versions.size() > 1) {
      dout(20) << __func__ << " all_versions=" << all_versions << dendl;
      // The last entry has the largest version
      dout(20) << __func__ << " highest version daemon count "
	       << all_versions.rbegin()->second.size() << dendl;
      // Erase last element (the highest version running)
      // 移除按字符串键排序的末组，其余组用于统计旧版本。
      all_versions.erase(all_versions.rbegin()->first);
      ceph_assert(all_versions.size() > 0);
      ostringstream ss;
      unsigned daemon_count = 0;
      // 汇总其余各组的进程数，用于区分单个与多个进程。
      for (auto& g : all_versions) {
	daemon_count += g.second.size();
      }
      int ver_count = all_versions.size();
      ceph_assert(!(daemon_count == 1 && ver_count != 1));
      ss << "There " << (daemon_count == 1 ? "is a daemon" : "are daemons")
	 << " running " << (ver_count > 1 ? "multiple old versions" : "an older version")  << " of ceph";
      health_status_t status;
      // 有多种旧版本时升级为错误，只有一种时为警告。
      if (ver_count > 1)
	status = HEALTH_ERR;
      else
	status = HEALTH_WARN;
      // 告警计数取旧版本组数，每组列出对应进程。
      auto& d = checks->add("DAEMON_OLD_VERSION", status, ss.str(), all_versions.size());
      for (auto& g : all_versions) {
	ostringstream ds;
	for (auto& i : g.second) { // Daemon list
	  ds << i << " ";
	}
	ds << (g.second.size() == 1 ? "is" : "are")
	   << " running an older version of ceph: " << g.first;
	d.detail.push_back(ds.str());
      }
    } else {
      // 版本组不足两组时清零起点，下次重新等待。
      old_version_first_time = ceph::coarse_mono_clock::zero();
    }
  }
}

// 根据 MonMap 与法定集合的差异及三类宽限期判定离线成员。
void HealthMonitor::check_for_mon_down(health_check_map_t *checks, std::set<std::string> &mon_downs)
{
  int max = mon.monmap->size();
  int actual = mon.get_quorum().size();
  // 建图、本机启动和单个成员加入各有独立的秒级宽限期。
  const auto mon_down_mkfs_grace = g_conf().get_val<std::chrono::seconds>("mon_down_mkfs_grace");
  const auto mon_down_uptime_grace = g_conf().get_val<std::chrono::seconds>("mon_down_uptime_grace");
  const auto mon_down_added_grace = g_conf().get_val<std::chrono::seconds>("mon_down_added_grace");

  // 建图时间和加入时间用墙上时钟比较，本机运行时长用单调时钟。
  const auto rcnow = ceph::real_clock::now();
  const auto created = mon.monmap->created.to_real_time();
  const auto mcnow = ceph::coarse_mono_clock::now();
  const auto starttime = mon.get_starttime();

  // 只有成员不足且建图与启动宽限均已过去才逐个核对。
  if (actual < max && ((rcnow - created) > mon_down_mkfs_grace) && ((mcnow - starttime) > mon_down_uptime_grace)) {
    auto q = mon.get_quorum();
    std::list<std::string> details;
    // 按 MonMap 编号检查哪些成员未进入当前法定集合。
    for (int i=0; i<max; i++) {
      if (q.count(i) == 0) {
        ostringstream ss;
        // 将缺席编号还原为名称，取得该成员的加入时间。
        std::string mon_name = mon.monmap->get_name(i);
        auto const& info = mon.monmap->get(mon_name);
        // 新增成员的宽限期也要严格超过，才计入明细与网络分区排除表。
        if ((rcnow - info.time_added) > mon_down_added_grace) {
          mon_downs.insert(mon_name);
	  ss << "mon." << mon_name << " (rank " << i
	     << ") addr " << mon.monmap->get_addrs(i)
	     << " is down (out of quorum)";
	  details.push_back(ss.str());
        }
      }
    }
    // 若所有缺席者仍在宽限期内就不发告警。
    if (details.size()) {
      ostringstream ss;
      ss << (max-actual) << "/" << max << " mons down, quorum " << mon.get_quorum_names();
      // 告警计数取全部缺席数，可能多于通过加入宽限检查的明细数。
      auto& d = checks->add("MON_DOWN", HEALTH_WARN, ss.str(), max - actual);
      d.detail = std::move(details);
    }
  }
}

// 依据已有时钟测量结果汇总偏差异常的监视器。
void HealthMonitor::check_for_clock_skew(health_check_map_t *checks)
{
  // 尚无偏差样本时不会产生时钟告警。
  if (!mon.timecheck_skews.empty()) {
    list<string> warns;
    list<string> details;
    // 按同一成员编号配对偏差和网络延迟，延迟单位为秒。
    for (auto& i : mon.timecheck_skews) {
      double skew = i.second;
      double latency = mon.timecheck_latencies[i.first];
      string name = mon.monmap->get_name(i.first);
      ostringstream tcss;
      // 由监视器判定样本状态，只为非正常结果保留名称与说明。
      health_status_t tcstatus = mon.timecheck_status(tcss, skew, latency);
      if (tcstatus != HEALTH_OK) {
	warns.push_back(name);
	ostringstream tmp_ss;
	tmp_ss << "mon." << name << " " << tcss.str()
	       << " (latency " << latency << "s)";
	details.push_back(tmp_ss.str());
      }
    }
    // 至少一个样本异常才发布统一的时钟偏差警告。
    if (!warns.empty()) {
      ostringstream ss;
      ss << "clock skew detected on";
      while (!warns.empty()) {
	ss << " mon." << warns.front();
	warns.pop_front();
	if (!warns.empty())
	  ss << ",";
      }
      // 计数对应异常样本的明细条数。
      auto& d = checks->add("MON_CLOCK_SKEW", HEALTH_WARN, ss.str(), details.size());
      d.detail.swap(details);
    }
  }
}

// 检查已具备协议条件的集群是否仍有成员未公布第二版协议地址。
void HealthMonitor::check_if_msgr2_enabled(health_check_map_t *checks)
{
  // 本地允许绑定且 MonMap 要求相应特性时才检查。
  if (g_conf().get_val<bool>("ms_bind_msgr2") &&
      mon.monmap->get_required_features().contains_all(
	ceph::features::mon::FEATURE_NAUTILUS)) {
    list<string> details;
    // 逐个查看成员公布的地址集合，缺少第二版地址才记录。
    for (auto& i : mon.monmap->mon_info) {
      if (!i.second.public_addrs.has_msgr2()) {
	ostringstream ds;
	ds << "mon." << i.first << " is not bound to a msgr2 port, only "
	   << i.second.public_addrs;
	details.push_back(ds.str());
      }
    }
    // 按缺少地址的成员数生成一项集群告警。
    if (!details.empty()) {
      ostringstream ss;
      ss << details.size() << " monitors have not enabled msgr2";
      auto &d = checks->add("MON_MSGR2_NOT_ENABLED", HEALTH_WARN, ss.str(),
			    details.size());
      d.detail.swap(details);
    }
  }
}

// 在拉伸模式下核对普通监视器声明的位置是否仍在 CRUSH 图中。
void HealthMonitor::check_mon_crush_loc_stretch_mode(health_check_map_t *checks)
{
  // Check if the CRUSH location exists for all MONs
  // 非拉伸模式无需执行此项位置检查。
  if (!mon.monmap->stretch_mode_enabled){
    return;
  }
  list<string> details;
  for (auto& i : mon.monmap->mon_info) {
    // Skip the tiebreaker monitor
    // 仲裁监视器不参与这项位置约束。
    if (i.second.name == mon.monmap->tiebreaker_mon) {
      continue;
    }
    // 逐个验证已有位置名称，空位置表不会进入循环。
    for (auto& pair : i.second.crush_loc){
      // 以 OSDMap 的 CRUSH 名称表判断位置是否存在。
      if (!mon.osdmon()->osdmap.crush->name_exists(pair.second)) {
        ostringstream ds;
        ds << "CRUSH location " << pair.second << " does not exist";
        details.push_back(ds.str());
      }
    }
  }
  // WARN in ceph -s if the CRUSH location does not exist
  // 计数按缺失位置条目累加，同一成员可能贡献多条。
  if (!details.empty()) {
    ostringstream ss;
    ss << details.size() << " monitor(s) have nonexistent CRUSH location";
    auto &d = checks->add("NONEXISTENT_MON_CRUSH_LOC_STRETCH_MODE", HEALTH_WARN, ss.str(),
                details.size());
    d.detail.swap(details);
  }
}

// 将连通性跟踪器给出的断连对按拓扑归并，并按记录的首次发现时间延迟告警。
void HealthMonitor::check_netsplit(health_check_map_t *checks, std::set<std::string> &mons_down)
{
  /**
  * Check for netsplits between monitors and report them in a topology-aware manner
  *
  * This function detects network partitions between monitors and reports them as:
  * - Location-level netsplits: When ALL monitors in one location cannot communicate
  *   with ALL monitors in another location, this is reported as a location-level 
  *   netsplit (e.g., "Netsplit detected between dc1 and dc2")
  * - Individual-level netsplits: When only specific monitors are disconnected
  *   and not following location boundaries, these are reported individually
  *   (e.g., "Netsplit detected between mon.a and mon.d")
  *
  * The function identifies the highest relevant topology level (zone, datacenter, etc.)
  * when reporting location-level netsplits, to give operators the most useful information
  * for troubleshooting network issues.
  *
  * Grace Period: Detected netsplits are not immediately reported. Instead, they are
  * tracked in pending maps and only reported as health warnings after persisting for
  * at least mon_netsplit_grace_period seconds. This prevents transient network issues
  * from generating false alarms.
  *
  * Time Complexity: O(m^2)
  * Space Complexity: O(m^2)
  * where m is the number of monitors in the monmap.
  */
  dout(20) << __func__ << dendl;
  // 少于三个成员直接跳过，此路径不清空已有计时表。
  if (mon.monmap->size() < 3) {
    dout(10) << "Insufficient monitors for netsplit detection" << dendl;
    return;
  }
  
  // 仅连通性选举策略使用下方的同伴跟踪结果。
  if (mon.monmap->strategy != MonMap::CONNECTIVITY) {
    dout(10) << "Monitor strategy is not CONNECTIVITY, skipping netsplit check" << dendl;
    return;
  }

  std::set<unsigned> mons_down_ranks;
  // 把已判定离线的成员名称换成跟踪器使用的编号。
  for (const auto& mon_name : mons_down) {
    mons_down_ranks.insert(mon.monmap->get_rank(mon_name));
  }
  // Get netsplit pairs early to avoid unnecessary work if no netsplits exist.
  // O(m^2)
  // 向选举器索取排除离线成员后的断连候选对。
  std::set<std::pair<unsigned, unsigned>> nsp_pairs = mon.elector.get_netsplit_peer_tracker(mons_down_ranks);
  // 候选集合整体为空时同时清除两种粒度的等待和告警计时。
  if (nsp_pairs.empty()) {
    pending_mon_netsplits.clear();
    pending_location_netsplits.clear();
    current_mon_netsplits.clear();
    current_location_netsplits.clear();
    dout(30) << "No netsplit pairs found, clearing"
      << " pending_mon_netsplits, pending_location_netsplits"
      << " current_mon_netsplits, current_location_netsplits" << dendl;
    return;
  }
  // Pre-populate mon_loc_map & location_to_mons for each monitor, discarding monitors that are down,
  // and sort the crush location highest to lowest by type id in the cluster topology.
  // Sort takes O(1) since the number of locations in the cluster topology is fixed.
  // OSDMap::_build_crush_types defines the hierarchy
  // (root > region > datacenter > room > ...) which allows us to sort in
  // descending order and report netsplits at the highest (most significant)
  // level of the topology where monitors differ.
  // Time Complexity: O(m)
  // Space Complexity: O(m)
  // 位置到成员的反向索引用来计算两地之间应有的连接对数。
  std::map<std::string, std::set<std::string>> location_to_mons;
  // 按成员保存排序后的位置列表，供每条断连边查找两端位置。
  std::unordered_map<std::string, std::vector<std::pair<std::string, std::string>>> mon_loc_map;
  // 逐个成员复制位置项，排序不会改变 MonMap 原始记录。
  for (auto &mon_info : mon.monmap->mon_info) {
      // Create a vector of pairs
      std::vector<std::pair<std::string, std::string>> sorted_crush_loc_vec;
      for (const auto& item : mon_info.second.crush_loc) {
        sorted_crush_loc_vec.push_back(item);
      }
      // Sort the vector by type id
      // 依照当前 OSDMap 中的类型编号从高到低排列层级。
      std::sort(sorted_crush_loc_vec.begin(), sorted_crush_loc_vec.end(),
          [this](const std::pair<std::string, std::string> &a,
                const std::pair<std::string, std::string> &b) {
            // 分别解析两个类型，缺失编号时不能直接解引用。
            auto a_type_id = mon.osdmon()->osdmap.crush->get_validated_type_id(a.first);
            auto b_type_id = mon.osdmon()->osdmap.crush->get_validated_type_id(b.first);
            // Handle missing type IDs gracefully
            // If 'a' is invalid, it should come AFTER valid entries
            // 左侧类型未知时不把它排在前面，两侧都未知时同样如此。
            if (!a_type_id.has_value()) {
              dout(0) << "ERROR: Monitor CRUSH location type '" << a.first 
                      << "' not found in CRUSH map" << dendl;
              return false;
            }
            // If 'b' is invalid, it should come AFTER valid entries
            // 左侧有效而右侧未知时优先保留有效层级。
            if (!b_type_id.has_value()) {
              dout(0) << "ERROR: Monitor CRUSH location type '" << b.first 
                      << "' not found in CRUSH map" << dendl;
              return true;
            }
            // Both have valid type IDs, sort by ID (higher IDs first)
            return *a_type_id > *b_type_id;
          });
      // Store in mon_loc_map
      const std::string& mon_name = mon_info.second.name;
      // 即使无位置也保留成员索引，以区分位置为空和成员不存在。
      mon_loc_map[mon_name] = sorted_crush_loc_vec;
      // Group monitors by location of their highest CRUSH bucket-type
      // Discard monitors that are down or have no location
      // 只有具备位置且未被判离线的成员才参与跨位置连接数计算。
      if (!sorted_crush_loc_vec.empty()) {
        if (!mons_down.count(mon_name)) {
          // 每个成员只取排序首项的位置名分组，不逐层寻找共同祖先。
          auto& highest_loc = sorted_crush_loc_vec.front();
          location_to_mons[highest_loc.second].insert(mon_name);
        } else {
          dout(30) << "mon: " << mon_name << " is down" << dendl;
        }
      } else {
        dout(30) << "mon: " << mon_name << " has no location" << dendl;
      }
  }

  // retrieve the netsplit pairs and check for the highest common CRUSH 
  // bucket-type between the two monitors in the pair.
  auto mon_loc_map_end = mon_loc_map.end();
  // 位置对累计断连数，成员对集合保留尚未被整组覆盖的断连。
  std::map<std::pair<std::string, std::string>, int> location_disconnects;
  std::set<std::pair<std::string, std::string>> mon_disconnects;
  // 逐对把跟踪器编号映射回当前成员名称。
  for (auto &rank_pair : nsp_pairs) {
    std::string first_mon = mon.monmap->get_name(rank_pair.first);
    std::string second_mon = mon.monmap->get_name(rank_pair.second);
    // 首端已无法解析时丢弃整条边。
    if (first_mon.empty()) {
      dout(10) << "Failed to get mon name for rank " << rank_pair.first
               << ", it might no longer exist in the monmap" << dendl;
      continue;
    }
    // 另一端同样必须能在当前图中定位。
    if (second_mon.empty()) {
      dout(10) << "Failed to get mon name for rank " << rank_pair.second
               << ", it might no longer exist in the monmap" << dendl;
      continue;
    }
    // Skip if either monitor is down ... although this should not happen
    // if the connection scores that nsp_pairs is built from is correct.
    // 再核对两端离线状态，任一已离线都不计为分区。
    if (mons_down.count(first_mon)) {
      dout(10) << "mon: " << first_mon
        << " is down; something is wrong with connection scores" << dendl;
      continue;
    }
    if (mons_down.count(second_mon)) {
      dout(10) << "mon: " << second_mon
        << " is down; something is wrong with connection scores" << dendl;
      continue;
    }
    // Skip if either monitor is not found in mon_loc_map
    // 按名称查找两端排序后的拓扑记录。
    auto first_mon_loc_it = mon_loc_map.find(first_mon);
    auto second_mon_loc_it = mon_loc_map.find(second_mon);
    // 任一端缺少成员索引就跳过，不能把它当成位置为空。
    if (first_mon_loc_it == mon_loc_map_end) {
      dout(10) << "Failed to locate mon: " << first_mon
               << " might no longer exist in the monmap" << dendl;
      continue;
    }
    if (second_mon_loc_it == mon_loc_map_end) {
      dout(10) << "Failed to locate mon: " << second_mon
               << " might no longer exist in the monmap" << dendl;
      continue;
    }
    // If either monitor has no location, add to the individual-level netsplit report
    // 端点存在但缺少位置时只能按成员报告，先按名称排序去重。
    if (first_mon_loc_it->second.empty() || second_mon_loc_it->second.empty()) {
      if (first_mon > second_mon) std::swap(first_mon, second_mon);
      mon_disconnects.insert({first_mon, second_mon});
      continue;
    }
    // Get the highest CRUSH bucket-type location for each monitor
    // 取两端各自最高层级的位置名进行比较。
    std::string first_mon_highest_loc = first_mon_loc_it->second.front().second;
    std::string second_mon_highest_loc = second_mon_loc_it->second.front().second;
    // If the monitors are in the same location, add to the individual-level netsplit report
    // 同位置内的断连只记成员对，不参与跨位置统计。
    if (first_mon_highest_loc == second_mon_highest_loc) {
      if (first_mon > second_mon) std::swap(first_mon, second_mon);
      mon_disconnects.insert({first_mon, second_mon});
      continue;
    }
    // Else add to the location-level netsplit report
    // 位置对和成员对分别按名称规范顺序，反向观察可命中同一键。
    if (first_mon_highest_loc > second_mon_highest_loc) std::swap(first_mon_highest_loc, second_mon_highest_loc);
    if (first_mon > second_mon) std::swap(first_mon, second_mon);
    // Count the disconnects between the two monitors and locations
    // 跨位置断连同时保留成员对，待确认整组隔离后才移除。
    location_disconnects[{first_mon_highest_loc, second_mon_highest_loc}]++;
    mon_disconnects.insert({first_mon, second_mon});
  }

  // 本轮检测集合只保存归并结果，跨轮计时另由成员字段维护。
  std::set<std::pair<std::string, std::string>> detected_location_netsplits;
  std::set<std::pair<std::string, std::string>> detected_mon_netsplits;
  // Check for location-level netsplits and remove individual-level netsplits
  // 逐个位置对检查是否所有跨组成员对都已断连。
  for (auto& kv : location_disconnects) {
    auto& loc_pair = kv.first; // {dc1,dc2}
    int disconnect_count = kv.second; // Number of disconnects between dc1 and dc2

    // The expected number of disconnects between two locations
    // is the product of the number of monitors in each location
    // 两组在线候选成员数的乘积给出完全断连所需的边数。
    int expected_disconnects = location_to_mons[loc_pair.first].size() *
                                location_to_mons[loc_pair.second].size();

    // Report location-level netsplits
    // 仅在实测数恰好等于预期数时用位置对代替成员对。
    if (disconnect_count == expected_disconnects) {
      detected_location_netsplits.insert(loc_pair);
      // Remove individual monitor disconnects between these locations
      // 遍历两组成员的全部组合，删除已被位置告警覆盖的边。
      for (const auto& mon1 : location_to_mons[loc_pair.first]) {
        for (const auto& mon2 : location_to_mons[loc_pair.second]) {
          // Normalize the order to erase the correct pair (can't use std::swap)
          // 删除时沿用插入时的名称顺序，避免反向键残留。
          mon_disconnects.erase({std::min(mon1, mon2), std::max(mon1, mon2)});
        }
      }
    }

  }
  // Report individual-level netsplits
  // 余下的局部断连转入成员级检测集合。
  for (auto& mon_pair : mon_disconnects) {
    detected_mon_netsplits.insert(mon_pair);
  }
  
  // update/add/erase to pending_mon_netsplits and pending_location_netsplits
  // 两种粒度共用本轮单调时刻，宽限期按秒读取。
  auto now = ceph::coarse_mono_clock::now();
  auto mon_netsplit_grace_period = g_conf().get_val<std::chrono::seconds>("mon_netsplit_grace_period");
  auto pending_location_netsplits_end = pending_location_netsplits.end();
  auto pending_mon_netsplits_end = pending_mon_netsplits.end();
  list<string> details;

  // Process location-level netsplits
  // 只访问本轮仍检测到的位置对，其他对不会在此逐项清理。
  for (const auto& nsp : detected_location_netsplits) {
    auto loc_it = pending_location_netsplits.find(nsp);
    // 已有等待记录时从首次发现时刻计算经过时间。
    if (loc_it != pending_location_netsplits_end) {
      auto elapsed = now - loc_it->second;
      // 达到宽限期即生成明细，未达到时保留原起点。
      if (elapsed >= mon_netsplit_grace_period) {
        // Add MON_NETSPLIT detail, erase the netsplit
        // from pending_location_netsplits and move to current_location_netsplits
        dout(20) << "Netsplit detected between " << loc_it->first.first
            << " and " << loc_it->first.second
            << ", elapsed time: " << elapsed
            << " > mon_netsplit_grace_period: " << mon_netsplit_grace_period << dendl;
        ostringstream ds;
        ds << "Netsplit detected between " << loc_it->first.first
           << " and " << loc_it->first.second;
        details.push_back(ds.str());
        // 从等待表移到活动表，活动计时从本轮确认告警开始。
        pending_location_netsplits.erase(loc_it);
        current_location_netsplits[nsp] = now;
      }
    // 已经确认的分区每轮重建明细，无需再次等待。
    } else if (current_location_netsplits.count(nsp)) {
      // Can't find in pending_location_netsplits, but found in current_location_netsplits
      // This means the netsplit is still ongoing, so we continue reporting it
      dout(20) << "Ongoing netsplit between " << nsp.first
          << " and " << nsp.second << " duration: "
          << (now - current_location_netsplits[nsp]) << dendl;
      ostringstream ds;
      ds << "Netsplit detected between " << nsp.first
        << " and " << nsp.second;
      details.push_back(ds.str());
    } else {
      // First time seeing the location-level netsplit
      dout(20) << "First time seeing netsplit between " << nsp.first
          << " and " << nsp.second << dendl;
      // Add to pending_location_netsplits
      // 首次发现仅登记时间，即使宽限为零也要等再次检查。
      pending_location_netsplits[nsp] = now;
    }
  }

  // Process monitor-level netsplits
  // 对未被位置归并的成员对独立跟踪，计时键与位置对分开。
  for (const auto& mon_pair : detected_mon_netsplits) {
    auto mon_it = pending_mon_netsplits.find(mon_pair);
    // 已经在等待的成员对沿用原始起点。
    if (mon_it != pending_mon_netsplits_end) {
      auto elapsed = now - mon_it->second;
      // 经过时间达到配置秒数才加入本轮成员级明细。
      if (elapsed >= mon_netsplit_grace_period) {
        // Add MON_NETSPLIT detail, erase the netsplit
        // from pending_mon_netsplits and move to current_mon_netsplits
        dout(20) << "Netsplit detected between mon." << mon_it->first.first
            << " and mon." << mon_it->first.second
            << ", elapsed time: " << elapsed
            << " >  mon_netsplit_grace_period: " << mon_netsplit_grace_period << dendl;
        ostringstream ds;
        ds << "Netsplit detected between mon." << mon_it->first.first
          << " and mon." << mon_it->first.second;
        details.push_back(ds.str());
        // 登记确认时刻并结束等待，后续按活动分区处理。
        pending_mon_netsplits.erase(mon_it);
        current_mon_netsplits[mon_pair] = now;
      }
    // 仍命中活动表时直接报告该成员对。
    } else if (current_mon_netsplits.count(mon_pair)) {
      // Can't find in pending_mon_netsplits, but found in current_mon_netsplits
      // This means the netsplit is still ongoing, so we continue reporting it
      dout(20) << "Ongoing netsplit between mon." << mon_pair.first
               << " and mon." << mon_pair.second
               << " duration: " << (now - current_mon_netsplits[mon_pair]) << dendl;
      ostringstream ds;
      ds << "Netsplit detected between mon." << mon_pair.first
         << " and mon." << mon_pair.second;
      details.push_back(ds.str());
    } else {
      // First time seeing the monitor-level netsplit
      dout(20) << "First time seeing netsplit between mon." << mon_pair.first
               << " and mon." << mon_pair.second << dendl;
      // 第一次见到该成员对时只启动等待计时。
      pending_mon_netsplits[mon_pair] = now;
    }
  }

  // Report health check if any details
  // 本轮有通过宽限检查或持续活动的分区才发布告警。
  if (!details.empty()) {
    ostringstream ss;
    ss << details.size() << " network partition" << (details.size() > 1 ? "s" : "") << " detected";
    // 计数取归并后的明细数量，整组隔离只占一条。
    auto& d = checks->add("MON_NETSPLIT", HEALTH_WARN, ss.str(), details.size());
    d.detail.swap(details);
  }

  if (mon.cct->_conf->subsys.should_gather(ceph_subsys_mon, 30)) {
    dout(30) << "mon_disconnects: {";
    bool first = true;
    for (const auto& mon_pair : mon_disconnects) {
      if (!first) *_dout << ", ";
      first = false;
      *_dout << "(" << mon_pair.first << ", " << mon_pair.second << ")";
    }
    *_dout << "}" << dendl;

    dout(30) << "location_disconnects: {";
    bool first = true;
    for (const auto& loc_pair : location_disconnects) {
      if (!first) *_dout << ", ";
      first = false;
      *_dout << "(" << loc_pair.first.first << ", " << loc_pair.first.second << "): "
             << loc_pair.second;
    }
    *_dout << "}" << dendl;

    dout(30) << "mon_loc_map: { ";
    bool outer_first = true;
    for (const auto& mon_pair : mon_loc_map) {
      if (!outer_first) *_dout << ", ";
      outer_first = false;
      *_dout << mon_pair.first << ": {";
      bool inner_first = true;
      for (const auto& loc_pair : mon_pair.second) {
        if (!inner_first) *_dout << ", ";
        inner_first = false;
        *_dout << loc_pair.first << ": " << loc_pair.second;
      }
      *_dout << "}";
    }
    *_dout << " }" << dendl;


    dout(30) << "location_to_mons: {";
    bool outer_first = true;
    for (const auto& loc_pair : location_to_mons) {
      if (!outer_first) *_dout << ", ";
      outer_first = false;
      *_dout << loc_pair.first << ": {";
      bool inner_first = true;
      for (const auto& monitor : loc_pair.second) {
        if (!inner_first) *_dout << ", ";
        inner_first = false;
        *_dout << monitor;
      }
      *_dout << "}";
    }
    *_dout << " }" << dendl;

    dout(30) << "detected_location_netsplits: {";
    bool first = true;
    for (const auto& netsplit : detected_location_netsplits) {
      if (!first) *_dout << ", ";
      *_dout << "(" << netsplit.first << ", " << netsplit.second << ")";
      first = false;
    }
    *_dout << "}" << dendl;

    dout(30) << "detected_mon_netsplits: {";
    bool first = true;
    for (const auto& netsplit : detected_mon_netsplits) {
      if (!first) *_dout << ", ";
      *_dout << "(" << netsplit.first << ", " << netsplit.second << ")";
      first = false;
    }
    *_dout << "}" << dendl;
  
    dout(30) << "pending_location_netsplits: {";
    bool first = true;
    for (const auto& netsplit : pending_location_netsplits) {
      if (!first) *_dout << ", ";
      *_dout << "(" << netsplit.first.first << ", " << netsplit.first.second
             << "): " << netsplit.second;
      first = false;
    }
    *_dout << "}" << dendl;

    dout(30) << "pending_mon_netsplits: {";
    bool first = true;
    for (const auto& netsplit : pending_mon_netsplits) {
      if (!first) *_dout << ", ";
      *_dout << "(" << netsplit.first.first << ", " << netsplit.first.second
             << "): " << netsplit.second;
      first = false;
    }
    *_dout << "}" << dendl;
  }
}

// 检查 OSDMap 中纠删码配置的参数风险和弃用情况，不修改配置。
void HealthMonitor::check_erasure_code_profiles(health_check_map_t *checks)
{
  list<string> blaum_roth_details;
  list<string> deprecated_details;
  
  //This is a loop that will go through all the erasure code profiles 
  // 逐个扫描已登记的配置，分别累计参数问题和兼容性问题。
  for (auto& erasure_code_profile : mon.osdmon()->osdmap.get_erasure_code_profiles()) {
    dout(20) << "check_erasure_code_profiles " << "checking " << erasure_code_profile << dendl;

    //This will look at the erasure code profiles technique is blaum_roth 
    //and will check that the w key exists
    // 先确认存在算法字段，避免直接读取缺失的键。
    auto technique = erasure_code_profile.second.find("technique");
    if (technique != erasure_code_profile.second.end()) {
      // 仅对明确设置字宽的该算法执行后续两项检查。
      if (erasure_code_profile.second.at("technique") == "blaum_roth" && 
      erasure_code_profile.second.count("w") == 1) {
        //Read the w value from the profile and convert it to an int 
        // 按十进制解析字宽，此处没有捕获转换异常。
        int w = std::stoi(erasure_code_profile.second.at("w"));
        // 字宽必须严格位于二和二百五十六之间，边界值也记录问题。
        if ((w <= 2) || (w >= 256)) {
          ostringstream ds;
          ds << "The value of w must be greater than 2 and less than 256";
          blaum_roth_details.push_back(ds.str());
        }
        // 即使范围检查失败仍单独检查字宽加一，同一配置可能有两条明细。
        if (!is_prime(w + 1)) {
          ostringstream ds;
          ds << "w+1="<< w+1 << " for the EC profile " << erasure_code_profile.first 
            << " is not prime and could lead to data corruption";
          blaum_roth_details.push_back(ds.str());
        }
      }
    }

    // Check for plugins and techniques that are deprecated in Umbrella
    // 插件弃用检查独立于前面的字宽判断，缺少插件名就跳过。
    auto plugin = erasure_code_profile.second.find("plugin");
    if (plugin != erasure_code_profile.second.end()) {
      const string& plugin_name = erasure_code_profile.second.at("plugin");

      // Check if plugin is clay, shec (including legacy variants) or legacy jerasure
      // 命中列出的弃用插件或旧实现变体时按配置名记录一次。
      if (plugin_name == "clay" ||
          plugin_name == "shec" ||
          plugin_name == "shec_generic" ||
          plugin_name == "shec_sse3" ||
          plugin_name == "shec_sse4" ||
          plugin_name == "shec_neon" ||
          plugin_name == "jerasure_generic" ||
          plugin_name == "jerasure_sse3" ||
          plugin_name == "jerasure_sse4" ||
          plugin_name == "jerasure_neon") {
        ostringstream ds;
        ds << "EC profile '" << erasure_code_profile.first
           << "' uses deprecated plugin '" << plugin_name << "'";
        deprecated_details.push_back(ds.str());
      }
      // Check if plugin is jerasure with non-reed_sol_van technique
      // 对通用插件名还需进一步按算法区分兼容性。
      else if (plugin_name == "jerasure") {
        auto technique_it = erasure_code_profile.second.find("technique");
        // 未显式指定算法时不按本分支推断弃用。
        if (technique_it != erasure_code_profile.second.end()) {
          const string& technique_name = erasure_code_profile.second.at("technique");
          // 仅指定的保留算法免除此项弃用告警。
          if (technique_name != "reed_sol_van") {
            ostringstream ds;
            ds << "EC profile '" << erasure_code_profile.first
               << "' uses deprecated jerasure technique '" << technique_name << "'";
            deprecated_details.push_back(ds.str());
          }
        }
      }
    }
  }

  // 字宽越界或加一非素数都可触发该告警，计数取问题条数。
  if (!blaum_roth_details.empty()) {
    ostringstream ss;
    ss << "1 or more EC profiles have a w value such that w+1 is not prime."
      << " This can result in data corruption";
    auto &d = checks->add("BLAUM_ROTH_W_IS_NOT_PRIME", HEALTH_WARN, ss.str(), blaum_roth_details.size());
    d.detail.swap(blaum_roth_details);
  }

  // 弃用项单独形成告警，可以与字宽风险同时存在。
  if (!deprecated_details.empty()) {
    ostringstream ss;
    ss << "1 or more EC profiles are using a plugin and/or technique that are "
       << "deprecated in the Umbrella release. This will be unsupported in the V release. "
       << "Migrate objects to a new pool that uses a supported plugin and technique. ";
    auto &d = checks->add("DEPRECATED_EC_PLUGIN", HEALTH_WARN, ss.str(), deprecated_details.size());
    d.detail.swap(deprecated_details);
  }
}
