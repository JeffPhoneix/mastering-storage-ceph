// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <boost/tokenizer.hpp>

#include "messages/MMgrBeacon.h"
#include "messages/MMgrMap.h"
#include "messages/MMgrDigest.h"
#include "messages/MMonCommand.h"

#include "include/stringify.h"
#include "include/util.h" // for dump_services()
#include "mgr/MgrContext.h"
#include "mgr/mgr_commands.h"
#include "OSDMonitor.h"
#include "ConfigMonitor.h"
#include "HealthMonitor.h"
#include "Monitor.h"
#include "Paxos.h"

#include "common/debug.h"
#include "common/errno.h"
#include "common/TextTable.h"
#include "include/stringify.h"

#include "MgrMonitor.h"

#define MGR_METADATA_PREFIX "mgr_metadata"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, map)
using namespace TOPNSPC::common;

using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::ErasureCodeInterfaceRef;
using ceph::ErasureCodeProfile;
using ceph::Formatter;
using ceph::JSONFormatter;
using ceph::make_message;
using ceph::mono_clock;
using ceph::mono_time;

static ostream& _prefix(std::ostream *_dout, Monitor &mon,
			const MgrMap& mgrmap) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name()
		<< ").mgr e" << mgrmap.get_epoch() << " ";
}

// the system treats always_on_modules as if they provide built-in functionality
// by ensuring that they are always enabled.
// 按发行版列出默认常驻模块，供首次建图和领导者激活时核对。
static const std::map<uint32_t, std::set<std::string>>& always_on_modules() {
  // 基础集合还受编译时是否包含块设备和文件系统支持影响。
  static const std::set<std::string> octopus_modules = {
    "crash",
    "status",
    "progress",
    "balancer",
    "devicehealth",
    "orchestrator",
#ifdef WITH_RBD
    "rbd_support",
#endif
#ifdef WITH_CEPHFS
    "volumes",
#endif
    "pg_autoscaler",
    "telemetry",
  };
  // 各版本共享同一组模块名，映射消费者按自身发行版选取。
  static const std::map<uint32_t, std::set<std::string>> always_on_modules_map = {
    { CEPH_RELEASE_OCTOPUS, octopus_modules },
    { CEPH_RELEASE_PACIFIC, octopus_modules },
    { CEPH_RELEASE_QUINCY, octopus_modules },
    { CEPH_RELEASE_REEF, octopus_modules },
    { CEPH_RELEASE_SQUID, octopus_modules },
    { CEPH_RELEASE_TENTACLE, octopus_modules },
    { CEPH_RELEASE_UMBRELLA, octopus_modules },
    { CEPH_RELEASE_VAMPIRE, octopus_modules },
  };
  return always_on_modules_map;
};

// Prefix for mon store of active mgr's command descriptions
// 命令表单独存放在此前缀的空键下，映射版本记录不内嵌命令表。
const static std::string command_descs_prefix = "mgr_command_descs";

// 把实例级配置名归一到模块级定义，供配置监视器校验值。
const Option *MgrMonitor::find_module_option(const string& name)
{
  // we have two forms of names: "mgr/$module/$option" and
  // localized "mgr/$module/$instance/$option".  normalize to the
  // former by stripping out $instance.
  string real_name;
  // 非管理模块的配置键不在这张动态选项表中。
  if (name.substr(0, 4) != "mgr/") {
    return nullptr;
  }
  // 跳过前缀及首个模块名字符，寻找模块与选项之间的分隔符。
  auto second_slash = name.find('/', 5);
  // 缺少分隔符就无法构成模块选项键。
  if (second_slash == std::string::npos) {
    return nullptr;
  }
  // 再有一层分隔符时，将中间一段当作实例名。
  auto third_slash = name.find('/', second_slash + 1);
  if (third_slash != std::string::npos) {
    // drop the $instance part between the second and third slash
    // 保留模块前缀和后续选项路径，仅剔除实例这一层。
    real_name = name.substr(0, second_slash) + name.substr(third_slash);
  } else {
    // 普通模块选项可直接使用原键。
    real_name = name;
  }
  // 只在本次映射重建的定义中检索，未命中不创建选项。
  auto p = mgr_module_options.find(real_name);
  if (p != mgr_module_options.end()) {
    // 返回表内对象的地址，下一次刷新会使该指针失效。
    return &p->second;
  }
  return nullptr;
}

// 依据已发布的映射版本和配置的保留跨度计算裁剪边界。
version_t MgrMonitor::get_trim_to() const
{
  int64_t max = g_conf().get_val<int64_t>("mon_max_mgrmap_epochs");
  // 版本数超过配置值才做减法，较早阶段返回零。
  if (map.epoch > max) {
    return map.epoch - max;
  }
  return 0;
}

// 创建首版候选映射，尚未收到主实例心跳时使用内置命令。
void MgrMonitor::create_initial()
{
  // Take a local copy of initial_modules for tokenizer to iterate over.
  // 保留配置字符串到分词结束，避免分词器引用临时对象。
  auto initial_modules = g_conf().get_val<std::string>("mgr_initial_modules");
  boost::tokenizer<> tok(initial_modules);
  // 将配置中逐个解析出的模块名加入集合，重复项自动合并。
  for (auto& m : tok) {
    pending_map.modules.insert(m);
  }
  // 常驻模块按发行版另存，便于与显式启用列表分别判断。
  pending_map.always_on_modules = always_on_modules();
  // 预填命令描述，首版提交便可写出可用的命令表。
  pending_command_descs = mgr_commands;
  dout(10) << __func__ << " initial enabled modules: " << pending_map.modules
	   << dendl;
  dout(10) << __func__ << "always on modules: " <<
	     pending_map.get_always_on_modules() << dendl;
  dout(10) << __func__ << "total " << pending_command_descs.size() <<
	      " commands" << dendl;
}

// 向存储同步过程登记恢复管理服务所需的三个键空间。
void MgrMonitor::get_store_prefixes(std::set<string>& s) const
{
  // 除映射和版本标记外，还需复制独立保存的命令表及进程元数据。
  s.insert(service_name);
  s.insert(command_descs_prefix);
  s.insert(MGR_METADATA_PREFIX);
}

// 加载最新提交的管理映射，并重建依赖映射内容的本地引用。
void MgrMonitor::update_from_paxos(bool *need_bootstrap)
{
  // 使用服务框架从存储刷新过的提交指针，忽略尚在提案中的版本。
  version_t version = get_last_committed();
  // 只有版本变化才重读映射，后面的选项重建仍会执行。
  if (version != map.epoch) {
    dout(4) << "loading version " << version << dendl;

    bufferlist bl;
    // 每个版本都是完整快照，可直接跳到最新版本。
    int err = get_version(version, bl);
    // 提交指针必须能定位到对应记录，读取失败触发断言。
    ceph_assert(err == 0);

    // 解码会覆盖旧图，先保存判断主实例切换和就绪变化所需的两项。
    bool old_available = map.get_available();
    uint64_t old_gid = map.get_active_gid();

    auto p = bl.cbegin();
    // 原地替换对外可见的映射，后续订阅检查读取这一版。
    map.decode(p);

    dout(4) << "active server: " << map.active_addrs
	    << "(" << map.active_gid << ")" << dendl;

    // 从独立键恢复是否曾选出主实例，供巡检判断初次建群告警。
    ever_had_active_mgr = get_value("ever_had_active_mgr");


    // 可用时清除不可用计时基准。
    if (map.available) {
      first_seen_inactive = utime_t();
    } else {
      // 每次载入不可用的新版本都会重设本机观察起点。
      first_seen_inactive = ceph_clock_now();
    }

    // 先按新版本通知映射订阅者，命令表随后按需加载。
    check_subs();

    // 初版、缓存为空或可用主实例刚上线或更换时重读命令表。
    if (version == 1
        || command_descs.empty()
        || (map.get_available()
            && (!old_available || old_gid != map.get_active_gid()))) {
      dout(4) << "mkfs or daemon transitioned to available, loading commands"
	      << dendl;
      bufferlist loaded_commands;
      // 从固定键取最近写入的命令描述，无需按映射版本查找。
      int r = mon.store->get(command_descs_prefix, "", loaded_commands);
      // 读取失败仅记录错误，已有命令缓存继续保留。
      if (r < 0) {
        derr << "Failed to load mgr commands: " << cpp_strerror(r) << dendl;
      } else {
        auto p = loaded_commands.cbegin();
        // 读取成功才用持久化描述替换本地命令集合。
        decode(command_descs, p);
      }
    }
  }

  // populate module options
  // 即便映射版本未变也重新构建选项，旧表中的指针随清空失效。
  mgr_module_options.clear();
  // 在清空引用方后释放为关联选项拼接的字符串。
  misc_option_strings.clear();
  // 遍历主实例上报的模块定义，包含未显式启用的模块。
  for (auto& i : map.available_modules) {
    // 每个模块选项用带模块名的完整路径隔离同名配置。
    for (auto& j : i.module_options) {
      string name = string("mgr/") + i.name + "/" + j.second.name;
      // 将上报的类型和级别转成配置系统识别的选项定义。
      auto p = mgr_module_options.emplace(
	name,
	Option(std::string{name}, static_cast<Option::type_t>(j.second.type),
	       static_cast<Option::level_t>(j.second.level)));
      Option& opt = p.first->second;
      // 保留模块提供的标志，再补上管理模块来源标志。
      opt.set_flags(static_cast<Option::flag_t>(j.second.flags));
      opt.set_flag(Option::FLAG_MGR);
      // 从映射中的选项定义取出说明文字和标签。
      opt.set_description(j.second.desc.c_str());
      opt.set_long_description(j.second.long_desc.c_str());
      // 将每个标签关联到新建的配置项。
      for (auto& k : j.second.tags) {
	opt.add_tag(k.c_str());
      }
      // 逐个解析关联项，区分模块内部名称与原生配置键。
      for (auto& k : j.second.see_also) {
	// 同模块内存在的短名称需要补齐模块路径。
	if (i.module_options.count(k)) {
	  // it's another module option
	  // 将拼接结果保存在链表中，后续追加不会移动已有字符串。
	  misc_option_strings.push_back(string("mgr/") + i.name + "/" + k);
	  // 将稳定的字符地址交给选项，生命周期随下次重建结束。
	  opt.add_see_also(misc_option_strings.back().c_str());
	} else {
	  // it's a native option
	  // 原生选项沿用上报的名称，不加模块前缀。
	  opt.add_see_also(k.c_str());
	}
      }
      Option::value_t v, v2;
      std::string err;
      // 非空默认值需按声明类型解析成功才写入。
      if (j.second.default_value.size() &&
	  !opt.parse_value(j.second.default_value, &v, &err)) {
	opt.set_default(v);
      }
      // 上下界必须同时存在且均解析成功，避免只应用一侧限制。
      if (j.second.min.size() &&
	  j.second.max.size() &&
	  !opt.parse_value(j.second.min, &v, &err) &&
	  !opt.parse_value(j.second.max, &v2, &err)) {
	opt.set_min_max(v, v2);
      }
      std::vector<const char *> enum_allowed;
      // 将允许值逐项转为配置接口接收的字符指针。
      for (auto& k : j.second.enum_allowed) {
	enum_allowed.push_back(k.c_str());
      }
      // 由选项保存枚举约束，供后续配置值校验。
      opt.set_enum_allowed(enum_allowed);
    }
  }
  // force ConfigMonitor to refresh, since it uses const Option *
  // pointers into our mgr_module_options (which we just rebuilt).
  // 立即重载配置，让配置监视器重新取得新表中的选项地址。
  mon.configmon()->load_config();

  // 初始化期间由监视器稍后主动投递，避免过早调用内嵌客户端。
  if (!mon.is_init()) {
    // feed our pet MgrClient, unless we are in Monitor::[pre]init()
    // 正常刷新时同步本地客户端使用的主实例地址。
    prime_mgr_client();
  }
}

// 将当前映射包装为普通映射消息，在本机直接分派。
void MgrMonitor::prime_mgr_client()
{
  dout(10) << __func__ << dendl;
  // 客户端收到后根据会话和主实例地址决定是否重连。
  mon.mgr_client.ms_dispatch2(make_message<MMgrMap>(map));
}

// 从已提交映射复制候选状态，为本轮变更分配下一版本。
void MgrMonitor::create_pending()
{
  pending_map = map;
  // 仅推进候选版本，订阅仍以已提交映射为准。
  pending_map.epoch++;
}

// 依据建群和不可用两段宽限期计算缺少主实例的健康级别。
health_status_t MgrMonitor::should_warn_about_mgr_down()
{
  utime_t now = ceph_clock_now();
  // we warn if we have osds AND we've exceeded the grace period
  // which means a new mon cluster and be HEALTH_OK indefinitely as long as
  // no OSDs are ever created.
  // 至少存在一个 OSD 且建群已超过配置秒数才产生告警。
  if (mon.osdmon()->osdmap.get_num_osds() > 0 &&
       now > mon.monmap->created + g_conf().get_val<int64_t>("mon_mgr_mkfs_grace")) {
    health_status_t level = HEALTH_WARN;
    // 不可用计时起点非零且持续超过宽限秒数时升级为错误。
    if (first_seen_inactive != utime_t() &&
	now - first_seen_inactive > g_conf().get_val<int64_t>("mon_mgr_inactive_grace")) {
      level = HEALTH_ERR;
    }
    return level;
  }
  // 无 OSD 或仍在建群宽限期内时不报告缺主。
  return HEALTH_OK;
}

// 在各服务刷新后比较健康检查，让摘要订阅者提前获知变化。
void MgrMonitor::post_paxos_update()
{
  // are we handling digest subscribers?
  // 仅在已有摘要定时事件时参与健康变化检测。
  if (digest_event) {
    bool send = false;
    // 首轮尚无比较基线，按服务个数分配并要求发送。
    if (prev_health_checks.empty()) {
      prev_health_checks.resize(mon.paxos_service.size());
      send = true;
    }
    // 缓存以下标对应各服务，比较前要求两侧长度一致。
    ceph_assert(prev_health_checks.size() == mon.paxos_service.size());
    // 即使某项已触发发送，也要刷新其余服务的基线。
    for (auto i = 0u; i < prev_health_checks.size(); i++) {
      // 读取各服务已生效的健康检查，排除未提交的候选状态。
      const auto& curr = mon.paxos_service[i]->get_health_checks();
      // 任一服务发生变化便需要发送一轮摘要。
      if (!send && curr != prev_health_checks[i]) {
        send = true;
      }
      // 将本轮值留给下次比较，避免重复推送相同变化。
      prev_health_checks[i] = curr;
    }
    // 没有变化时保留原定时发送计划。
    if (send) {
      // 服务可用时直接发送并重排周期事件。
      if (is_active()) {
        send_digests();
      } else {
        // 服务尚未激活时撤销旧定时器，避免与恢复回调重复调度。
        cancel_timer();
        // 将补发交给服务激活等待队列，回调再由发送函数检查状态。
        wait_for_active_ctx(new C_MonContext{&mon, [this](int) {
          send_digests();
        }});
      }
    }
  }
}

// 把映射、元数据和命令描述加入同一提案事务，暂不通知订阅者。
void MgrMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  dout(10) << __func__ << " " << pending_map << dendl;
  bufferlist bl;
  // 按仲裁组共同支持的连接特性编码完整候选映射。
  pending_map.encode(bl, mon.get_quorum_con_features());
  // 同一事务保存版本内容和最新版本指针，刷新时按后者读取。
  put_version(t, pending_map.epoch, bl);
  put_last_committed(t, pending_map.epoch);

  // 逐个按进程名称写入心跳中收集的元数据。
  for (auto& p : pending_metadata) {
    dout(10) << __func__ << " set metadata for " << p.first << dendl;
    t->put(MGR_METADATA_PREFIX, p.first, p.second);
  }
  // 再删除已淘汰进程的键，同名重登须提前撤销删除标记。
  for (auto& name : pending_metadata_rm) {
    dout(10) << __func__ << " rm metadata for " << name << dendl;
    t->erase(MGR_METADATA_PREFIX, name);
  }
  // 操作已移交事务，清空两批暂存项不代表提交已经完成。
  pending_metadata.clear();
  pending_metadata_rm.clear();

  // 健康检查交由基类随本服务事务编码。
  auto& next = get_health_checks_pending_writeable();
  // 只有主编号为零才进入缺主判断，已选主但尚未就绪不走此分支。
  if (pending_map.active_gid == 0) {
    // 根据 OSD 数和两段宽限期决定是否添加告警。
    auto level = should_warn_about_mgr_down();
    if (level != HEALTH_OK) {
      // 将缺主检查与本次映射变更一起提交。
      next.add("MGR_DOWN", level, "no active mgr", 0);
    } else {
      dout(10) << __func__ << " no health warning (never active and new cluster)"
	       << dendl;
    }
  } else {
    // 选出主实例即持久化历史标记，无需等待其报告可用。
    put_value(t, "ever_had_active_mgr", 1);
  }

  // 空描述列表不覆盖原有命令键。
  if (pending_command_descs.size()) {
    dout(4) << __func__ << " encoding " << pending_command_descs.size()
            << " command_descs" << dendl;
    // 每条命令都标记为由管理进程执行，供监视器分派。
    for (auto& p : pending_command_descs) {
      p.set_flag(MonCommand::FLAG_MGR);
    }
    bufferlist bl;
    // 将整张命令表编码后写入独立前缀下的固定键。
    encode(pending_command_descs, bl);
    t->put(command_descs_prefix, "", bl);
    // 此批描述已进入事务，下次提案无需重复写入。
    pending_command_descs.clear();
  }
}

// 验证心跳的会话权限和集群身份，任何一项失败都不更新存活时间。
bool MgrMonitor::check_caps(MonOpRequestRef op, const uuid_d& fsid)
{
  // check permissions
  MonSession *session = op->get_session();
  // 无会话时没有可供核验的授权信息。
  if (!session)
    return false;
  // 心跳能改变主备归属，要求拥有 mgr 服务的执行权限。
  if (!session->is_capable("mgr", MON_CAP_X)) {
    dout(1) << __func__ << " insufficient caps " << session->caps << dendl;
    return false;
  }
  // 即使权限满足也要排除发往其他集群的心跳。
  if (fsid != mon.monmap->fsid) {
    dout(1) << __func__ << " op fsid " << fsid
	    << " != " << mon.monmap->fsid << dendl;
    return false;
  }
  return true;
}

// 在转发领导者前过滤心跳并尝试就地答复只读命令。
bool MgrMonitor::preprocess_query(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
    case MSG_MGR_BEACON:
      // 心跳通过身份检查后仍需由领导者维护本地超时表。
      return preprocess_beacon(op);
    case MSG_MON_COMMAND:
      try {
	// 只读命令在当前副本处理，写命令返回假继续分派。
	return preprocess_command(op);
      } catch (const bad_cmd_get& e) {
      bufferlist bl;
      // 取参类型不匹配时带当前提交版本答复参数错误，结束预处理。
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }

    default:
      // 未识别的消息不回包，也不转给写路径。
      mon.no_reply(op);
      derr << "Unhandled message type " << m->get_type() << dendl;
      return true;
  }
}

// 在可写领导者上按消息类型准备变更，返回值决定是否需要提案。
bool MgrMonitor::prepare_update(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
    case MSG_MGR_BEACON:
      // 心跳可能只刷新存活时间，由具体处理函数判断是否改变映射。
      return prepare_beacon(op);

    case MSG_MON_COMMAND:
      try {
	// 将写命令应用到候选图，成功应答由提交回调负责。
	return prepare_command(op);
      } catch (const bad_cmd_get& e) {
	bufferlist bl;
	// 参数异常立即答错并返回假，阻止本次命令触发提案。
	mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
	return false; /* nothing to propose! */
      }

    default:
      // 未支持的消息无需应答，也没有可提交的变更。
      mon.no_reply(op);
      derr << "Unhandled message type " << m->get_type() << dendl;
      return false; /* nothing to propose! */
  }
}



// 在心跳引发的提案结束后决定是否重新分派原请求。
class C_Updated : public Context {
  // 借用服务实例以便在新一轮分派时重新检查主备状态。
  MgrMonitor *mm;
  // 持有原请求引用，直到等待结束或重新交给分派器。
  MonOpRequestRef op;
public:
  // 将等待中的心跳与负责处理它的服务绑定。
  C_Updated(MgrMonitor *a, MonOpRequestRef c) :
    mm(a), op(c) {}
  // 成功时无需回包，取消时结束请求，其他失败重新进入分派。
  void finish(int r) override {
    if (r >= 0) {
      // Success
    } else if (r == -ECANCELED) {
      // 取消后不再尝试改变映射。
      mm->mon.no_reply(op);
    } else {
      // 重新经过可读性、领导者和可写性检查，避免沿用旧候选图。
      mm->dispatch(op);        // try again
    }
  }
};

// 过滤无效心跳，合法心跳即使内容未变也要到达领导者。
bool MgrMonitor::preprocess_beacon(MonOpRequestRef op)
{
  auto m = op->get_req<MMgrBeacon>();
  // 普通心跳不等待确认，后续仍可向误认主身份的进程发送纠正映射。
  mon.no_reply(op); // we never reply to beacons
  dout(4) << "beacon from " << m->get_gid() << dendl;

  // 权限或集群校验失败时在预处理阶段消费消息。
  if (!check_caps(op, m->get_fsid())) {
    // drop it on the floor
    return true;
  }

  // always send this to the leader's prepare_beacon()
  // 让服务框架按需转发给领导者，更新其本地心跳时间。
  return false;
}

// 在领导者上按进程编号合并心跳，区分同名重启、主实例和备机。
bool MgrMonitor::prepare_beacon(MonOpRequestRef op)
{
  auto m = op->get_req<MMgrBeacon>();
  dout(4) << "beacon from " << m->get_gid() << dendl;

  // Track whether we modified pending_map
  // 单纯续报存活无需提案，只有修改候选状态时才置位。
  bool updated = false;
  // 记录本次是否暂停了 Paxos 提案触发，以便退出时配对恢复。
  bool plugged = false;

  // See if we are seeing same name, new GID for the active daemon
  // 名称相同但全局编号变化表示主实例已换进程，先隔离旧实例。
  if (m->get_name() == pending_map.active_name
      && m->get_gid() != pending_map.active_gid)
  {
    dout(4) << "Active daemon restart (mgr." << m->get_name() << ")" << dendl;
    mon.clog->info() << "Active manager daemon " << m->get_name()
                      << " restarted";
    // 隔离要修改 OSD 映射，必须在更改主身份前确认该服务可写。
    if (!mon.osdmon()->is_writeable()) {
      dout(1) << __func__ << ":  waiting for osdmon writeable to"
                 " blocklist old instance." << dendl;
      // 将原心跳交给可写等待队列，唤醒时重新分派并复查当前身份。
      mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
      // 本轮尚未移除旧主，不从这条心跳启动提案。
      return false;
    }
    // 记录旧主地址的隔离变更并腾出主位，后面继续判断新进程角色。
    plugged |= drop_active();
    updated = true;
  }

  // See if we are seeing same name, new GID for any standbys
  // 逐个检查备机，避免同名重启在候选图中留下两个编号。
  for (const auto &i : pending_map.standbys) {
    const MgrMap::StandbyInfo &s = i.second;
    // 只有同名异号才淘汰旧备机，正常续报保留记录。
    if (s.name == m->get_name() && s.gid != m->get_gid()) {
      dout(4) << "Standby daemon restart (mgr." << m->get_name() << ")" << dendl;
      mon.clog->debug() << "Standby manager daemon " << m->get_name()
                         << " restarted";
      // 一并清理旧编号的计时和元数据，删除后立即结束遍历。
      drop_standby(i.first);
      updated = true;
      break;
    }
  }

  // 按本机单调时钟续期，后续即使不提案也保留这次存活证据。
  last_beacon[m->get_gid()] = ceph::coarse_mono_clock::now();

  // 按候选图中的编号认主，避免同轮已发生的切换被旧图覆盖。
  if (pending_map.active_gid == m->get_gid()) {
    // 只有当前主实例能替换对外发布的服务端点。
    if (pending_map.services != m->get_services()) {
      dout(4) << "updated services from mgr." << m->get_name()
              << ": " << m->get_services() << dendl;
      // 用整组服务覆盖旧值，已撤销的端点也随之消失。
      pending_map.services = m->get_services();
      updated = true;
    }

    // A beacon from the currently active daemon
    // 服务地址可能在选主后的心跳中才出现。
    if (pending_map.active_addrs != m->get_server_addrs()) {
      dout(4) << "learned address " << m->get_server_addrs()
	      << " (was " << pending_map.active_addrs << ")" << dendl;
      // 地址变化随新映射发布，客户端据此判断是否重连。
      pending_map.active_addrs = m->get_server_addrs();
      updated = true;
    }

    // 比较可用标志的两个方向，只有变化时才接收随附命令表。
    if (pending_map.get_available() != m->get_available()) {
      dout(4) << "available " << m->get_gid() << dendl;
      mon.clog->info() << "Manager daemon " << pending_map.active_name
                        << " is now available";

      // This beacon should include command descriptions
      // 主实例首次报告可用时附带内置和模块命令，等待与映射一起编码。
      pending_command_descs = m->get_command_descs();
      // 缺少描述不会拒绝可用性变化，编码时保留原存储键。
      if (pending_command_descs.empty()) {
        // This should not happen, but it also isn't fatal: we just
        // won't successfully update our list of commands.
        dout(4) << "First available beacon from " << pending_map.active_name
                << "(" << m->get_gid() << ") does not include command descs"
                << dendl;
      } else {
        dout(4) << "First available beacon from " << pending_map.active_name
                << "(" << m->get_gid() << ") includes "
                << pending_command_descs.size() << " command descs" << dendl;
      }

      // 以心跳的可用标志为准，发送端初始化超时也可置位，不能据此推断所有模块就绪。
      pending_map.available = m->get_available();
      updated = true;
    }
    // 模块能力变化也要发新版映射，以便刷新选项定义。
    if (pending_map.available_modules != m->get_available_modules()) {
      dout(4) << "available_modules " << m->get_available_modules()
	      << " (was " << pending_map.available_modules << ")" << dendl;
      // 整组替换主实例公布的可用模块，保留独立的启用配置。
      pending_map.available_modules = m->get_available_modules();
      updated = true;
    }
    // 记录主实例正在使用的客户端地址，供故障切换时一并隔离。
    const auto& clients = m->get_clients();
    // 仅地址集合有变化时才为此更新候选图。
    if (pending_map.clients != clients) {
      dout(4) << "active's RADOS clients " << clients
	      << " (was " << pending_map.clients << ")" << dendl;
      pending_map.clients = clients;
      updated = true;
    }
  // 编号不符却自报可用的进程不能直接登记为新主或备机。
  } else if (m->get_available()) {
    dout(4) << "mgr thinks it is active but it is not, dropping!" << dendl;
    // 构造最大版本号的空映射，让仍以为自己是主的进程发现已失去身份。
    auto m = make_message<MMgrMap>(MgrMap::create_null_mgrmap());
    // 只向该发送者回送纠正映射，不将空映射写入共识状态。
    mon.send_reply(op, m.detach());
    // 跳过角色登记和提案等待注册，仍需经过解除暂停的出口。
    goto out;
  // 没有主实例时可从本次尚未就绪的心跳中选择接管者。
  } else if (pending_map.active_gid == 0) {
    // There is no currently active daemon, select this one.
    // 已在备机表中的进程先退出备机角色，保留其名称对应的元数据。
    if (pending_map.standbys.count(m->get_gid())) {
      drop_standby(m->get_gid(), false);
    }
    // 人工设置停用标志后不再从心跳自动选主。
    if (!(pending_map.flags & MgrMap::FLAG_DOWN)) {
      dout(4) << "selecting new active " << m->get_gid()
	      << " " << m->get_name()
	      << " (was " << pending_map.active_gid << " "
	      << pending_map.active_name << ")" << dendl;
      // 先登记主身份和切换时刻，实际就绪由后续心跳报告。
      pending_map.active_gid = m->get_gid();
      pending_map.active_name = m->get_name();
      pending_map.active_change = ceph_clock_now();
      // 新主的特性和模块清单来自自身上报。
      pending_map.active_mgr_features = m->get_mgr_features();
      pending_map.available_modules = m->get_available_modules();
      // 按名称暂存新实例元数据，并撤回同名旧进程排队的删除。
      encode(m->get_metadata(), pending_metadata[m->get_name()]);
      pending_metadata_rm.erase(m->get_name());

      mon.clog->info() << "Activating manager daemon "
                       << pending_map.active_name;
      updated = true;
    }
  } else {
    // 主位已占用时按编号区分备机续报和首次登记。
    if (pending_map.standbys.count(m->get_gid()) > 0) {
      dout(10) << "from existing standby " << m->get_gid() << dendl;
      // 已知备机仅在模块清单改变时更新候选记录。
      if (pending_map.standbys[m->get_gid()].available_modules !=
	  m->get_available_modules()) {
	dout(10) << "existing standby " << m->get_gid() << " available_modules "
		 << m->get_available_modules() << " (was "
		 << pending_map.standbys[m->get_gid()].available_modules << ")"
		 << dendl;
	// 记录新的模块能力，后续启用模块时也会检查备机支持情况。
	pending_map.standbys[m->get_gid()].available_modules =
	  m->get_available_modules();
	updated = true;
      }
    } else {
      dout(10) << "new standby " << m->get_gid() << dendl;
      mon.clog->debug() << "Standby manager daemon " << m->get_name()
                         << " started";
      // 首次登记保存备机的名称、模块和特性，供将来提升使用。
      pending_map.standbys[m->get_gid()] = {m->get_gid(), m->get_name(),
					    m->get_available_modules(),
					    m->get_mgr_features()};
      // 新备机接管同名元数据键，取消此前重启路径留下的删除。
      encode(m->get_metadata(), pending_metadata[m->get_name()]);
      pending_metadata_rm.erase(m->get_name());
      updated = true;
    }
  }

  // 只为会触发映射提案的心跳保留完成回调。
  if (updated) {
    dout(4) << "updating map" << dendl;
    // 提案结束时由回调决定是否重试，普通续报无需进入等待队列。
    wait_for_finished_proposal(op, new C_Updated(this, op));
  } else {
    dout(10) << "no change" << dendl;
  }

out:

  // 只解除本路径设置的暂停，外层已有的暂停由外层负责。
  if (plugged) {
    paxos.unplug();
  }

  // 让服务框架依据映射是否变化决定是否安排提案。
  return updated;
}

// 加载新映射后仅扫描按管理映射版本等待的订阅。
void MgrMonitor::check_subs()
{
  const std::string type = "mgrmap";
  // 类型键不存在时直接返回，避免按键访问创建空队列。
  if (mon.session_map.subs.count(type) == 0)
    return;
  // 逐一核对会话各自的起始版本。
  for (auto sub : *(mon.session_map.subs[type])) {
    check_sub(sub);
  }
}

// 首次注册和映射刷新共用此入口，周期摘要另走定时调度。
void MgrMonitor::check_sub(Subscription *sub)
{
  // 管理映射采用最低期望版本作为发送条件。
  if (sub->type == "mgrmap") {
    // 游标落后或恰好命中当前版本时都只发送最新完整映射。
    if (sub->next <= map.get_epoch()) {
      dout(20) << "Sending map to subscriber " << sub->session->con
	       << " " << sub->session->con->get_peer_addr() << dendl;
      // 将已提交映射交给订阅连接，排入发送后即可更新订阅状态。
      sub->session->con->send_message2(make_message<MMgrMap>(map));
      // 一次性订阅会从会话和类型链表摘除并释放，此处直接调用删除接口。
      if (sub->onetime) {
        mon.session_map.remove_sub(sub);
      } else {
        // 持续订阅跨过本次已发送版本，重复检查不会重发同一版。
        sub->next = map.get_epoch() + 1;
      }
    }
  } else {
    // 该入口其余调用只接受管理摘要订阅。
    ceph_assert(sub->type == "mgrdigest");
    // 起始值为零时视作新注册，撤销原计划以立即推送。
    if (sub->next == 0) {
      // new registration; cancel previous timer
      cancel_timer();
    }
    // 没有定时事件才启动发送，所有摘要订阅者共享一轮调度。
    if (digest_event == nullptr) {
      send_digests();
    }
  }
}

// 摘要按周期或健康变化发送，每轮重新检查订阅和服务状态。
/**
 * Handle digest subscriptions separately (outside of check_sub) because
 * they are going to be periodic rather than version-driven.
 */
void MgrMonitor::send_digests()
{
  // 先撤销上次安排，避免提前推送和原定时事件各自续排。
  cancel_timer();

  const std::string type = "mgrdigest";
  // 只有摘要类型键缺失才清除基线并停止续排，队列为空仍可能保留该键。
  if (mon.session_map.subs.count(type) == 0) {
    prev_health_checks.clear();
    return;
  }

  // 服务未激活时跳过本轮内容生成，仍保留下一次唤醒。
  if (!is_active()) {
    // if paxos is currently not active, don't send a digest but reenable timer
    goto timer;
  }
  dout(10) << __func__ << dendl;

  // 每个会话单独构造消息并交给自己的连接。
  for (auto sub : *(mon.session_map.subs[type])) {
    dout(10) << __func__ << " sending digest to subscriber " << sub->session->con
	     << " " << sub->session->con->get_peer_addr() << dendl;
    auto mdigest = make_message<MMgrDigest>();

    JSONFormatter f;
    // 从健康服务取当前集群健康详情，写入摘要的独立字段。
    mon.healthmon()->get_health_status(true, &f, nullptr, nullptr, nullptr);
    f.flush(mdigest->health_json);
    // 复用格式化器前清空上一个对象的状态。
    f.reset();

    // 另取本监视器状态，与集群健康信息分开传输。
    mon.get_mon_status(&f);
    f.flush(mdigest->mon_status_json);
    f.reset();

    // 将摘要交给会话连接，周期发送不推进映射版本游标。
    sub->session->con->send_message2(mdigest);
  }

timer:
  // 按配置的秒数登记下一轮事件，保留句柄供提前发送或关闭时撤销。
  digest_event = mon.timer.add_event_after(
    g_conf().get_val<int64_t>("mon_mgr_digest_period"),
    new C_MonContext{&mon, [this](int) {
      // 到期后重新检查类型键和服务状态，监视器关闭时回调包装器会跳过执行。
      send_digests();
  }});
}

// 取消当前摘要事件并让后续注册能够重新启动发送。
void MgrMonitor::cancel_timer()
{
  // 只有保留事件句柄时才向监视器定时器请求取消。
  if (digest_event) {
    mon.timer.cancel_event(digest_event);
    // 清除本地句柄，后续重复取消不会再引用旧事件。
    digest_event = nullptr;
  }
}

// 激活后由领导者将常驻模块表与当前二进制支持的版本表对齐。
void MgrMonitor::on_active()
{
  // 跟随者只加载提交结果，不自行修订模块列表。
  if (!mon.is_leader()) {
    return;
  }
  mon.clog->debug() << "mgrmap e" << map.epoch << ": " << map;
  // 更新前要求仲裁组支持相应的管理映射格式。
  ceph_assert(HAVE_FEATURE(mon.get_quorum_con_features(), SERVER_NAUTILUS));
  // 已经一致时无需为激活单独提交新版本。
  if (pending_map.always_on_modules == always_on_modules()) {
    return;
  }
  dout(4) << "always on modules changed, pending "
          << pending_map.always_on_modules << " != wanted "
          << always_on_modules() << dendl;
  // 替换整个发行版对照表，使升级后的规则经共识传播。
  pending_map.always_on_modules = always_on_modules();
  // 直接提交候选状态，不等待后续心跳。
  propose_pending();
}

// 定期检查主备超时，并将本轮发现的映射变更集中提案。
void MgrMonitor::tick()
{
  // 仅激活的领导者维护超时判断，跟随者没有完整心跳记录。
  if (!is_active() || !mon.is_leader())
    return;

  // 整轮使用同一个单调时刻，避免遍历顺序影响过期判断。
  const auto now = ceph::coarse_mono_clock::now();

  // 宽限期以秒为单位，决定心跳最迟可缺席多久。
  const auto mgr_beacon_grace =
      g_conf().get_val<std::chrono::seconds>("mon_mgr_beacon_grace");

  // Note that this is the mgr daemon's tick period, not ours (the
  // beacon is sent with this period).
  // 使用管理进程发送心跳的周期为下次续报预留时间。
  const auto mgr_tick_period =
      g_conf().get_val<std::chrono::seconds>("mgr_tick_period");

  // 上次巡检有效且停顿已侵占下一个心跳周期时，先补偿本机延迟。
  if (last_tick != ceph::coarse_mono_clock::zero()
      && (now - last_tick > (mgr_beacon_grace - mgr_tick_period))) {
    // This case handles either local slowness (calls being delayed
    // for whatever reason) or cluster election slowness (a long gap
    // between calls while an election happened)
    dout(4) << __func__ << ": resetting beacon timeouts due to mon delay "
            "(slow election?) of " << now - last_tick << " seconds" << dendl;
    // 统一重置已知进程的计时起点，避免慢选举造成整批误淘汰。
    for (auto &i : last_beacon) {
      i.second = now;
    }
  }

  // 保存本轮时刻，下一轮据此识别巡检停顿。
  last_tick = now;

  // Populate any missing beacons (i.e. no beacon since MgrMonitor
  // instantiation) with the current time, so that they will
  // eventually look laggy if they fail to give us a beacon.
  // 有主身份但本机尚未收到其心跳时，从本轮开始给予完整宽限期。
  if (pending_map.active_gid != 0
      && last_beacon.count(pending_map.active_gid) == 0) {
    last_beacon[pending_map.active_gid] = now;
  }
  // 同样为每个缺少本地记录的备机建立计时基准。
  for (auto s : pending_map.standbys) {
    if (last_beacon.count(s.first) == 0) {
      last_beacon[s.first] = now;
    }
  }

  // Cull standbys first so that any remaining standbys
  // will be eligible to take over from the active if we cull him.
  std::list<uint64_t> dead_standbys;
  // 所有主备进程共用同一条过期时间线。
  const auto cutoff = now - mgr_beacon_grace;
  // 先收集超时编号，遍历完成后再修改备机表。
  for (const auto &i : pending_map.standbys) {
    auto last_beacon_time = last_beacon.at(i.first);
    // 严格早于截止时刻才算超时，等于边界时保留。
    if (last_beacon_time < cutoff) {
      dead_standbys.push_back(i.first);
    }
  }

  // 汇总是否需要提交，以及本轮是否负责恢复 Paxos 提案触发。
  bool propose = false;
  bool plugged = false;

  // 先淘汰超时备机，确保随后补选不会选中它们。
  for (auto i : dead_standbys) {
    dout(4) << "Dropping laggy standby " << i << dendl;
    // 清除备机身份、元数据和本地心跳记录。
    drop_standby(i);
    propose = true;
  }

  // 旧主超时还须等 OSD 服务可写才能隔离，暂不可写时留待下轮。
  if (pending_map.active_gid != 0
      && last_beacon.at(pending_map.active_gid) < cutoff
      && mon.osdmon()->is_writeable()) {
    // 清空主身份前保存旧名称以记录替换结果。
    const std::string old_active_name = pending_map.active_name;
    // 将隔离旧主的 OSD 变更和本轮主备变更协调提交。
    plugged |= drop_active();
    propose = true;
    dout(4) << "Dropping active" << pending_map.active_gid << dendl;
    // 从已排除超时进程的备机表中尝试接管，失败仍提交旧主移除。
    if (promote_standby()) {
      dout(4) << "Promoted standby " << pending_map.active_gid << dendl;
      mon.clog->info() << "Manager daemon " << old_active_name
                        << " is unresponsive, replacing it with standby"
                        << " daemon " << pending_map.active_name;
    } else {
      dout(4) << "Active is laggy but have no standbys to replace it" << dendl;
      mon.clog->info() << "Manager daemon " << old_active_name
                        << " is unresponsive.  No standby daemons available.";
    }
  // 主位原本就空缺时也可补选，无需先执行隔离。
  } else if (pending_map.active_gid == 0) {
    // 只有实际提升成功才为补选要求提案。
    if (promote_standby()) {
      dout(4) << "Promoted standby " << pending_map.active_gid << dendl;
      mon.clog->info() << "Activating manager daemon "
                      << pending_map.active_name;
      propose = true;
    }
  }

  // 从未选出主实例且已过告警宽限期时，即使无新心跳也触发健康重算。
  if (!pending_map.available &&
      !ever_had_active_mgr &&
      should_warn_about_mgr_down() != HEALTH_OK) {
    dout(10) << " exceeded mon_mgr_mkfs_grace "
             << g_conf().get_val<int64_t>("mon_mgr_mkfs_grace")
             << " seconds" << dendl;
    propose = true;
  }

  // obsolete modules?
  // 最低监视器版本达到要求后才清理旧的显式模块名。
  if (mon.monmap->min_mon_release >= ceph_release_t::octopus &&
      pending_map.module_enabled("orchestrator_cli")) {
    dout(10) << " disabling obsolete/renamed 'orchestrator_cli'" << dendl;
    // we don't need to enable 'orchestrator' because it's now always-on
    // 新名称已由常驻模块表覆盖，移除旧名称即可。
    pending_map.modules.erase("orchestrator_cli");
    propose = true;
  }

  // 将本轮淘汰、补选和配置调整合并到一次管理映射提案中。
  if (propose) {
    propose_pending();
  }
  // 若本轮为隔离暂停了触发，先让管理变更进入事务再解除暂停。
  if (plugged) {
    paxos.unplug();
    // 有隔离变更时必须也已安排管理映射提案。
    ceph_assert(propose);
    // 周期入口没有外层消息分派代为触发，这里显式推动积累的事务。
    paxos.trigger_propose();
  }
}

// 选举后重新建立本机的心跳观察窗口。
void MgrMonitor::on_restart()
{
  // Clear out the leader-specific state.
  // 清空旧角色下的时间记录，下一轮按仍在图中的实例补齐。
  last_beacon.clear();
  // 重新设置巡检基准，避免沿用上届领导者的时间差。
  last_tick = ceph::coarse_mono_clock::now();
}


// 主位空缺时尝试把现有备机提升为等待就绪的新主。
bool MgrMonitor::promote_standby()
{
  // 调用方必须先移除旧主，不能直接覆盖其隔离信息。
  ceph_assert(pending_map.active_gid == 0);
  // 人工停用期间即使有备机也拒绝提升。
  if (pending_map.flags & MgrMap::FLAG_DOWN) {
    return false;
  }
  // 备机表非空才有可供接管的实例。
  if (pending_map.standbys.size()) {
    // Promote a replacement (arbitrary choice of standby)
    // 取容器首项，未按心跳新旧或负载排序。
    auto replacement_gid = pending_map.standbys.begin()->first;
    // 将备机身份移到主位，并沿用它上报的模块和特性。
    pending_map.active_gid = replacement_gid;
    pending_map.active_name = pending_map.standbys.at(replacement_gid).name;
    pending_map.available_modules =
      pending_map.standbys.at(replacement_gid).available_modules;
    pending_map.active_mgr_features =
      pending_map.standbys.at(replacement_gid).mgr_features;
    // 先发布未就绪且无服务地址的状态，等待新主心跳补齐。
    pending_map.available = false;
    pending_map.active_addrs = entity_addrvec_t();
    // 记录此次角色变化的墙钟时刻。
    pending_map.active_change = ceph_clock_now();

    mon.clog->info() << "Activating manager daemon "
                     << pending_map.active_name;

    // 仅移除备机身份及其心跳记录，保留同一进程的元数据。
    drop_standby(replacement_gid, false);

    return true;
  } else {
    // 无备机时保持主位空缺，由后续心跳或巡检再尝试。
    return false;
  }
}

// 移除候选图中的旧主，并请求 OSD 服务一同提交地址隔离。
bool MgrMonitor::drop_active()
{
  // 必须能写 OSD 增量，调用方负责等待或推迟本次切换。
  ceph_assert(mon.osdmon()->is_writeable());

  bool plugged = false;
  // Paxos 尚未暂停时才取得恢复责任，避免提前触发单边提案。
  if (!paxos.is_plugged()) {
    paxos.plug();
    plugged = true;
  }

  // 旧编号不再参与下一轮超时检查。
  if (last_beacon.count(pending_map.active_gid) > 0) {
    last_beacon.erase(pending_map.active_gid);
  }

  // 零编号表示无主，不能走旧主隔离路径。
  ceph_assert(pending_map.active_gid > 0);
  auto until = ceph_clock_now();
  // 在当前墙钟上加配置秒数，得到所有相关地址共用的隔离截止时间。
  until += g_conf().get_val<double>("mon_mgr_blocklist_interval");
  dout(5) << "blocklisting previous mgr." << pending_map.active_name << "."
          << pending_map.active_gid << " ("
          << pending_map.active_addrs << ")" << dendl;
  // 把旧主服务地址加入待写 OSD 增量，返回值是该增量的版本号。
  auto blocklist_epoch = mon.osdmon()->blocklist(pending_map.active_addrs, until);

  /* blocklist RADOS clients in use by the mgr */
  // 逐个隔离主实例上报的 RADOS 客户端地址，覆盖独立的数据连接。
  for (const auto& a : pending_map.clients) {
    mon.osdmon()->blocklist(a.second, until);
  }
  // 请求 OSD 服务把增量加入共享事务，此时仍暂停实际提案触发。
  request_proposal(mon.osdmon());

  // 按旧主名称排队删除元数据，并撤销同轮尚未写入的内容。
  pending_metadata_rm.insert(pending_map.active_name);
  pending_metadata.erase(pending_map.active_name);
  // 清空身份并记录失去主实例的时间，允许随后补选。
  pending_map.active_name = "";
  pending_map.active_gid = 0;
  pending_map.active_change = ceph_clock_now();
  // 撤销旧主的能力、就绪状态和地址，防止客户端继续使用旧端点。
  pending_map.active_mgr_features = 0;
  pending_map.available = false;
  pending_map.active_addrs = entity_addrvec_t();
  // 一并清除对外服务和下次隔离所依据的客户端地址。
  pending_map.services.clear();
  pending_map.clients.clear();
  // 保存隔离所在的 OSD 映射版本，不能用管理映射版本代替。
  pending_map.last_failure_osd_epoch = blocklist_epoch;

  /* If we are dropping the active, we need to notify clients immediately.
   * Additionally, avoid logical races with ::prepare_beacon which cannot
   * accurately determine if a mgr is a standby or an old active.
   */
  // 要求写路径跳过常规批处理延迟，尽快公布主身份变化。
  force_immediate_propose();

  // So that when new active mgr subscribes to mgrdigest, it will
  // get an immediate response instead of waiting for next timer
  // 撤销旧摘要计划，让新主订阅时能立即取得状态。
  cancel_timer();
  // 返回本次是否设置了暂停，由调用方配对解除。
  return plugged;
}

// 从候选图和本机超时表删除指定备机，按用途决定是否遗忘元数据。
void MgrMonitor::drop_standby(uint64_t gid, bool drop_meta)
{
  // 淘汰时同名元数据也要删除，提升为主时则保留。
  if (drop_meta) {
    // 趁备机记录仍在，按名称排队删除并撤销同轮写入。
    pending_metadata_rm.insert(pending_map.standbys[gid].name);
    pending_metadata.erase(pending_map.standbys[gid].name);
  }
  // 删除角色后不再通过编号访问该备机的名称。
  pending_map.standbys.erase(gid);
  // 若本机已记录心跳，同步清除旧编号的计时依据。
  if (last_beacon.count(gid) > 0) {
    last_beacon.erase(gid);
  }
}

// 先校验命令和会话，在本地处理只需读取已提交状态的请求。
bool MgrMonitor::preprocess_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  bufferlist rdata;

  cmdmap_t cmdmap;
  // 无法解析命令时直接返回参数错误，避免转发无效请求。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  MonSession *session = op->get_session();
  // 缺少会话时立即拒绝访问，不进入具体命令分支。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata,
		       get_last_committed());
    return true;
  }

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  string prefix;
  // 取出命令前缀，区分本地可答复的查询和需要领导者处理的操作。
  cmd_getval(cmdmap, "prefix", prefix);
  int r = 0;

  if (prefix == "mgr stat") {
    if (!f) {
      f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
    }
    f->open_object_section("stat");
    f->dump_unsigned("epoch", map.get_epoch());
    f->dump_bool("available", map.get_available());
    f->dump_string("active_name", map.get_active_name());
    f->dump_unsigned("num_standby", map.get_num_standby());
    f->open_array_section("standbys");
    for (const auto& [gid, s] : map.standbys) {
      f->open_object_section("standby_mgr");
      f->dump_unsigned("gid", s.gid);
      f->dump_string("name", s.name);
      f->close_section();
    }
    f->close_section();
    f->close_section();
    f->flush(rdata);
  } else if (prefix == "mgr dump") {
    if (!f) {
      f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
    }
    int64_t epoch = cmd_getval_or<int64_t>(cmdmap, "epoch", map.get_epoch());
    if (epoch == (int64_t)map.get_epoch()) {
      f->dump_object("mgrmap", map);
    } else {
      bufferlist bl;
      int err = get_version(epoch, bl);
      if (err == -ENOENT) {
	r = -ENOENT;
	ss << "there is no map for epoch " << epoch;
	goto reply;
      }
      MgrMap m;
      auto p = bl.cbegin();
      m.decode(p);
      f->dump_object("mgrmap", m);
    }
    f->flush(rdata);
  } else if (prefix == "mgr module ls") {
    if (f) {
      f->open_object_section("modules");
      {
        f->open_array_section("always_on_modules");
        for (auto& p : map.get_always_on_modules()) {
          f->dump_string("module", p);
        }
        f->close_section();

        f->open_array_section("force_disabled_modules");
        for (auto& p : map.force_disabled_modules) {
          f->dump_string("module", p);
        }
        f->close_section();

        f->open_array_section("enabled_modules");
        for (auto& p : map.modules) {
          if (map.get_always_on_modules().count(p) > 0)
            continue;
          // We only show the name for enabled modules.  The any errors
          // etc will show up as a health checks.
          f->dump_string("module", p);
        }
        f->close_section();
        f->open_array_section("disabled_modules");
        for (auto& p : map.available_modules) {
          if (map.modules.count(p.name) == 0 &&
            map.get_always_on_modules().count(p.name) == 0) {
            // For disabled modules, we show the full info if the detail
            // parameter is enabled, to give a hint about whether enabling it will work
            p.dump(f.get());
          }
        }
        f->close_section();
      }
      f->close_section();
      f->flush(rdata);
    } else {
      TextTable tbl;
      tbl.define_column("MODULE", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("      ", TextTable::LEFT, TextTable::LEFT);

      for (auto& p : map.get_always_on_modules()) {
        tbl << p;
	if (map.force_disabled_modules.find(p) == map.force_disabled_modules.end()) {
	  tbl << "on (always on)";
	} else  {
	  tbl << "off (always on but force-disabled)";
	}
        tbl << TextTable::endrow;
      }
      for (auto& p : map.modules) {
        if (map.get_always_on_modules().count(p) > 0)
          continue;
        tbl << p;
        tbl << "on";
        tbl << TextTable::endrow;
      }
      for (auto& p : map.available_modules) {
        if (map.modules.count(p.name) == 0 &&
            map.get_always_on_modules().count(p.name) == 0) {
          tbl << p.name;
          tbl << "-";
          tbl << TextTable::endrow;
        }
      }
      rdata.append(stringify(tbl));
    }
  } else if (prefix == "mgr services") {
    if (!f) {
      f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
    }
    f->open_object_section("services");
    for (const auto &i : map.services) {
      f->dump_string(i.first.c_str(), i.second);
    }
    f->close_section();
    f->flush(rdata);
  } else if (prefix == "mgr metadata") {
    if (!f) {
      f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
    }
    string name;
    cmd_getval(cmdmap, "who", name);
    if (name.size() > 0 && !map.have_name(name)) {
      ss << "mgr." << name << " does not exist";
      r = -ENOENT;
      goto reply;
    }
    if (name.size()) {
      f->open_object_section("mgr_metadata");
      f->dump_string("name", name);
      r = dump_metadata(name, f.get(), &ss);
      if (r < 0)
        goto reply;
      f->close_section();
    } else {
      r = 0;
      f->open_array_section("mgr_metadata");
      for (auto& i : map.get_all_names()) {
	f->open_object_section("mgr");
	f->dump_string("name", i);
	r = dump_metadata(i, f.get(), NULL);
	if (r == -EINVAL || r == -ENOENT) {
	  // Drop error, continue to get other daemons' metadata
	  dout(4) << "No metadata for mgr." << i << dendl;
	  r = 0;
	} else if (r < 0) {
	  // Unexpected error
	  goto reply;
	}
	f->close_section();
      }
      f->close_section();
    }
    f->flush(rdata);
  } else if (prefix == "mgr versions") {
    if (!f) {
      f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
    }
    count_metadata("ceph_version", f.get());
    f->flush(rdata);
    r = 0;
  } else if (prefix == "mgr count-metadata") {
    if (!f) {
      f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
    }
    string field;
    cmd_getval(cmdmap, "property", field);
    count_metadata(field, f.get());
    f->flush(rdata);
    r = 0;
  } else {
    // 本地查询分支未认领的命令交给服务框架继续走写路径。
    return false;
  }

reply:
  string rs;
  getline(ss, rs);
  // 查询结果和错误都附带本服务当前提交版本。
  mon.reply_command(op, r, rs, rdata, get_last_committed());
  return true;
}

// 在领导者上变更主备和模块状态，将成功答复推迟到提交之后。
bool MgrMonitor::prepare_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();

  std::stringstream ss;
  bufferlist rdata;

  cmdmap_t cmdmap;
  // 写阶段重新解析原请求，此处解析失败直接答错并返回真。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  MonSession *session = op->get_session();
  // 再确认会话仍存在，缺失时直接答复拒绝访问。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata, get_last_committed());
    return true;
  }

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  // 缺少前缀时使用空串，最终走未实现命令分支。
  const auto prefix = cmd_getval_or<string>(cmdmap, "prefix", string{});
  int r = 0;
  // 记录本次命令是否为旧主隔离暂停了提案触发。
  bool plugged = false;

  // 设置管理映射标志时先校验变量名和值是否齐全。
  if (prefix == "mgr set") {
    std::string var;
    // 变量缺失或为空均按参数错误走统一回复出口。
    if (!cmd_getval(cmdmap, "var", var) || var.empty()) {
      ss << "Invalid variable";
      r = -EINVAL;
      goto out;
    }
    string val;
    // 缺少值时不改变候选图。
    if (!cmd_getval(cmdmap, "val", val)) {
      r = -EINVAL;
      goto out;
    }

    // 这里只接受控制主实例启停的 down 变量。
    if (var == "down") {
      bool enable_down = false;
      // 将命令值解析为布尔量，保留解析器给出的错误说明。
      int ret = parse_bool(val, &enable_down, ss);
      // 解析失败沿用原错误码，不执行主备切换。
      if (ret != 0) {
        r = ret;
        goto out;
      }
      // 请求停用时既要阻止后续选主，也要隔离现有主实例。
      if (enable_down) {
        bool has_active = !!pending_map.active_gid;
        // 只有存在旧主才依赖 OSD 服务可写。
        if (has_active && !mon.osdmon()->is_writeable()) {
          // 暂不设置停用标志，待可写回调重派整个命令。
          mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
          return false;
        }
        // 先设置停用位，使后续心跳和巡检都不能自动选主。
        pending_map.flags |= MgrMap::FLAG_DOWN;
        // 已有主实例时还要撤销其身份并隔离旧地址。
        if (has_active) {
          plugged |= drop_active();
        }
      } else {
        // 恢复服务时先解除限制，否则提升函数会拒绝接管。
        pending_map.flags &= ~(MgrMap::FLAG_DOWN);
        // 主位空缺才尝试提升，无备机时等待后续心跳。
        if (pending_map.active_gid == 0) {
          promote_standby();
        }
      }
    } else {
      // 未知变量以参数错误结束，不调度提案。
      ss << "Unknown variable '" << var << "'";
      r = -EINVAL;
      goto out;
    }
  // 手动移除目标进程，可省略目标或按名称、全局编号指定。
  } else if (prefix == "mgr fail") {
    string who;
    // 未指定目标时以已提交映射中的主名称为默认值。
    if (!cmd_getval(cmdmap, "who", who)) {
      // 当前无主时给出提示，保留成功返回码进入提交等待。
      if (!map.active_gid) {
	ss << "Currently no active mgr";
	goto out;
      }
      who = map.active_name;
    }

    std::string err;
    // 先按十进制解析编号，只有解析失败才按名称搜索。
    uint64_t gid = strict_strtol(who.c_str(), 10, &err);
    // 单独记录是否确实移除了进程，避免目标缺失时误触发补选。
    bool changed = false;
    if (!err.empty()) {
      // Does not parse as a gid, treat it as a name
      // 按名称比较候选主实例，考虑同轮已准备的角色变化。
      if (pending_map.active_name == who) {
        // 主实例需要地址隔离，OSD 服务不可写时先挂起原命令。
        if (!mon.osdmon()->is_writeable()) {
          // 可写后重新分派，目标身份届时可能已经变化。
          mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
          return false;
        }
        // 撤销匹配的主身份，并记录是否需要解除提案暂停。
        plugged |= drop_active();
        changed = true;
      } else {
        // 用零表示尚未找到同名备机。
        gid = 0;
        // 遍历候选备机表，取首个同名实例的编号后停止。
        for (const auto &i : pending_map.standbys) {
          if (i.second.name == who) {
            gid = i.first;
            break;
          }
        }
        // 找到备机时直接删除，无需隔离主实例地址。
        if (gid != 0) {
          drop_standby(gid);
          changed = true;
        } else {
          // 名称已不存在仅返回提示，重复执行仍走成功路径。
          ss << "Daemon not found '" << who << "', already failed?";
        }
      }
    } else {
      // 数字目标直接与候选主编号比较，不再尝试同名匹配。
      if (pending_map.active_gid == gid) {
        // 按编号移除主实例同样需要可写的 OSD 服务。
        if (!mon.osdmon()->is_writeable()) {
          // 将原命令留给可写回调，本轮不发起管理映射提案。
          mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
          return false;
        }
        // 隔离该编号对应的旧主并清空主位。
        plugged |= drop_active();
        changed = true;
      // 命中备机编号时仅淘汰该备机和它的元数据。
      } else if (pending_map.standbys.count(gid) > 0) {
        drop_standby(gid);
        changed = true;
      } else {
        // 未找到编号时保留成功码，允许重复请求。
        ss << "Daemon not found '" << gid << "', already failed?";
      }
    }

    // 实际删除后若主位空缺，尝试由剩余备机接管。
    if (changed && pending_map.active_gid == 0) {
      promote_standby();
    }
  // 启用模块前分别检查常驻状态、各进程支持情况和当前运行能力。
  } else if (prefix == "mgr module enable") {
    string module;
    // 取得模块名，空名称不能作为映射中的启用项。
    cmd_getval(cmdmap, "module", module);
    if (module.empty()) {
      r = -EINVAL;
      goto out;
    }

    // 常驻且未被强制停用的模块已经生效，无需加入显式集合。
    if (pending_map.get_always_on_modules().count(module) > 0 &&
        !pending_map.force_disabled_modules.contains(module)) {
      ss << "module '" << module << "' is already enabled (always-on)";
      goto out;
    }

    bool force = false;
    // 兼容旧式布尔参数，缺省仍要求通过能力检查。
    cmd_getval_compat_cephbool(cmdmap, "force", force);
    // 主实例或任一备机缺少该模块时，未指定强制启用就返回找不到模块。
    if (!pending_map.all_support_module(module) &&
	!force) {
      ss << "all mgr daemons do not support module '" << module << "', pass "
	 << "--force to force enablement";
      r = -ENOENT;
      goto out;
    }

    std::string can_run_error;
    // 未强制启用时还要检查主实例的运行条件，并带回模块报告的原因。
    if (!force && !pending_map.can_run_module(module, &can_run_error)) {
      ss << "module '" << module << "' reports that it cannot run on the active "
            "manager daemon: " << can_run_error << " (pass --force to force "
            "enablement)";
      r = -ENOENT;
      goto out;
    }

    // 显式集合已含此项时按重复启用成功处理。
    if (pending_map.module_enabled(module)) {
      ss << "module '" << module << "' is already enabled";
      r = 0;
      goto out;
    // 对被强制停用的模块只撤销例外，恢复常驻规则后直接结束。
    } else if (pending_map.force_disabled_modules.contains(module)) {
      pending_map.force_disabled_modules.erase(module);
      r = 0;
      goto out;
    }

    // 普通模块通过检查后才写入显式启用集合。
    pending_map.modules.insert(module);
  // 常规停用只允许删除显式启用的普通模块。
  } else if (prefix == "mgr module disable") {
    string module;
    // 先取目标名称，空名称按无效参数答复。
    cmd_getval(cmdmap, "module", module);
    if (module.empty()) {
      r = -EINVAL;
      goto out;
    }
    // 常驻模块必须通过带确认的强制停用命令修改。
    if (pending_map.get_always_on_modules().count(module) > 0) {
      ss << "module '" << module << "' cannot be disabled (always-on), use " <<
	 "'ceph mgr module force disable' command to disable an always-on module";
      r = -EPERM;
      goto out;
    }
    // 显式集合中已无此项时直接按成功处理。
    if (!pending_map.module_enabled(module)) {
      ss << "module '" << module << "' is already disabled";
      r = 0;
      goto out;
    }
    // 此处再次查询同一显式集合，前面的未启用分支已经提前退出。
    if (!pending_map.modules.count(module)) {
      ss << "module '" << module << "' is not enabled";
    }
    dout(8) << __func__ << " disabling module " << module << " from new " << dendl;
    // 从候选集合移除，提交后由管理进程依据新映射调整模块。
    pending_map.modules.erase(module);
  // 强制停用在常驻规则之外单独登记例外。
  } else if (prefix == "mgr module force disable") {
    string mod;
    cmd_getval(cmdmap, "module", mod);

    bool confirmation_flag = false;
    // 读取明确确认标志，缺省不允许新增停用例外。
    cmd_getval(cmdmap, "yes_i_really_mean_it", confirmation_flag);

    // 未提供模块名时直接报参数错误。
    if (mod.empty()) {
      ss << "Module name wasn't passed!";
      r = -EINVAL;
      goto out;
    }

    // 目标必须属于当前发行版的常驻集合。
    if (!pending_map.get_always_on_modules().contains(mod)) {
      ss << "Always-on module named \"" << mod << "\" does not exist";
      r = -EINVAL;
      goto out;
    // 即使列为常驻，同时出现在显式启用集合中也会被拒绝。
    } else if (pending_map.modules.contains(mod)) {
      ss << "Module '" << mod << "' is not an always-on module, only always-on " <<
	 "modules can be disabled through this command.";
      r = -EINVAL;
      goto out;
    }

    // 已登记的停用例外直接成功，无须再次确认。
    if (pending_map.force_disabled_modules.contains(mod)) {
      ss << "Module \"" << mod << "\" is already disabled";
      r = 0;
      goto out;
    }

    // 缺少明确确认时返回权限错误，避免意外撤销其他工具依赖的命令。
    if (!confirmation_flag) {
      ss << "This command will disable operations and remove commands that "
	 << "other Ceph utilities expect to be available. Do not continue "
	 << "unless your cluster is already experiencing an event due to "
	 << "which it is advised to disable this module as part of "
	 << "troubleshooting. If you are sure that you wish to continue, "
	 << "run again with --yes-i-really-mean-it";
      r = -EPERM;
      goto out;
    }

    dout(8) << __func__ << " force-disabling module '" << mod << "'" << dendl;
    // 写入强制停用集合并移除显式启用项，常驻规则表本身保持不变。
    pending_map.force_disabled_modules.insert(mod);
    pending_map.modules.erase(mod);
  } else {
    ss << "Command '" << prefix << "' not implemented!";
    // 没有匹配的命令返回未实现错误。
    r = -ENOSYS;
  }

out:
  dout(4) << __func__ << " done, r=" << r << dendl;
  /* Compose response */
  string rs;
  getline(ss, rs);

  // 成功码统一进入提交等待，包含目标已不存在等未改变内容的情况。
  if (r >= 0) {
    // success.. delay reply
    // 回调携带下一提交版本，各服务刷新后答复，遇到重试信号则重新分派。
    wait_for_commit(op, new Monitor::C_Command(mon, op, r, rs,
					      get_last_committed() + 1));
  } else {
    // reply immediately
    // 失败无需等待提交，使用当前已提交版本直接答复。
    mon.reply_command(op, r, rs, rdata, get_last_committed());
  }

  // 仅恢复本命令设置的暂停，随后由服务分派器调度管理提案。
  if (plugged) {
    paxos.unplug();
  }

  // 统一出口以非负结果请求提案，负值保持已答错状态。
  return r >= 0;
}

// 初始启动时检查是否已有摘要订阅需要调度。
void MgrMonitor::init()
{
  // 已有事件时不重复登记，缺少摘要类型键时发送函数会自行退出。
  if (digest_event == nullptr) {
    send_digests();  // To get it to schedule its own event
  }
}

// 服务关闭时停止后续摘要定时回调。
void MgrMonitor::on_shutdown()
{
  // 撤销事件并清空句柄，避免定时器继续引用当前实例。
  cancel_timer();
}

// 从独立元数据键恢复指定名称对应的已提交属性。
int MgrMonitor::load_metadata(const string& name, std::map<string, string>& m,
			      ostream *err) const
{
  bufferlist bl;
  // 以名称而非进程编号查找，读取错误直接传回调用方。
  int r = mon.store->get(MGR_METADATA_PREFIX, name, bl);
  if (r < 0)
    return r;
  try {
    auto p = bl.cbegin();
    // 将存储值解为属性名到字符串值的映射。
    decode(m, p);
  }
  // 编码损坏时统一返回输入输出错误，区别于键不存在。
  catch (ceph::buffer::error& e) {
    // 仅在调用方提供错误流时追加损坏说明。
    if (err)
      *err << "mgr." << name << " metadata is corrupt";
    return -EIO;
  }
  return 0;
}

void MgrMonitor::count_metadata(const string& field, std::map<string,int> *out)
{
  std::set<string> ls = map.get_all_names();
  for (auto& name : ls) {
    std::map<string,string> meta;
    load_metadata(name, meta, nullptr);
    auto p = meta.find(field);
    if (p == meta.end()) {
      (*out)["unknown"]++;
    } else {
      (*out)[p->second]++;
    }
  }
}

void MgrMonitor::count_metadata(const string& field, Formatter *f)
{
  std::map<string,int> by_val;
  count_metadata(field, &by_val);
  f->open_object_section(field.c_str());
  for (auto& p : by_val) {
    f->dump_int(p.first.c_str(), p.second);
  }
  f->close_section();
}

void MgrMonitor::get_versions(std::map<string, list<string> > &versions)
{
  std::set<string> ls = map.get_all_names();
  for (auto& name : ls) {
    std::map<string,string> meta;
    load_metadata(name, meta, nullptr);
    auto p = meta.find("ceph_version_short");
    if (p == meta.end()) continue;
    versions[p->second].push_back(string("mgr.") + name);
  }
}

int MgrMonitor::dump_metadata(const string& name, Formatter *f, ostream *err)
{
  std::map<string,string> m;
  if (int r = load_metadata(name, m, err))
    return r;
  for (auto& p : m) {
    f->dump_string(p.first.c_str(), p.second);
  }
  return 0;
}

void MgrMonitor::print_nodes(Formatter *f) const
{
  ceph_assert(f);

  std::map<string, list<string> > mgrs; // hostname => mgr
  auto ls = map.get_all_names();
  for (auto& name : ls) {
    std::map<string,string> meta;
    if (load_metadata(name, meta, nullptr)) {
      continue;
    }
    auto hostname = meta.find("hostname");
    if (hostname == meta.end()) {
      // not likely though
      continue;
    }
    mgrs[hostname->second].push_back(name);
  }

  dump_services(f, mgrs, "mgr");
}

// 为监视器命令分派提供当前可用的管理命令集合。
const std::vector<MonCommand> &MgrMonitor::get_command_descs() const
{
  // 动态表为空时退回内置描述，兼容尚未载入命令表的阶段。
  if (command_descs.empty()) {
    // must have just upgraded; fallback to static commands
    return mgr_commands;
  } else {
    // 已获得动态描述时优先使用从存储恢复的集合。
    return command_descs;
  }
}
