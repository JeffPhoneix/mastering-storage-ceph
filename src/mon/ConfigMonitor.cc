// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "mon/ConfigMonitor.h"
#include "mon/Monitor.h"
#include "mon/MonMap.h"
#include "mon/KVMonitor.h"
#include "mon/MgrMonitor.h"
#include "mon/MonmapMonitor.h"
#include "mon/OSDMonitor.h"
#include "mon/Paxos.h"
#include "mon/PoolCreateParams.h"
#include "messages/MConfig.h"
#include "messages/MGetConfig.h"
#include "messages/MMonCommand.h"
#include "common/debug.h"
#include "common/JSONFormatter.h"
#include "common/TextTable.h"
#include "common/cmdparse.h"
#include "common/config_values.h"
#include "include/str_map.h"
#include "include/stringify.h"
#include "crush/CrushWrapper.h"

#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/trim.hpp>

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
using ceph::timespan_str;
static ostream& _prefix(std::ostream *_dout, const Monitor &mon,
                        const ConfigMonitor *hmon) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name() << ").config ";
}

// 当前键和历史键分开扫描，重载配置时只取前者。
const string KEY_PREFIX("config/");
// 每版历史以版本号和斜杠结尾，下面再分旧值和新值。
const string HISTORY_PREFIX("config-history/");

// 将配置服务名绑定到监视器共享的 Paxos 实例。
ConfigMonitor::ConfigMonitor(Monitor &m, Paxos &p, const string& service_name)
  : PaxosService(m, p, service_name) {
}

// 初始注册阶段只记录调用，配置由后续加载路径建立。
void ConfigMonitor::init()
{
  dout(10) << __func__ << dendl;
}

// 为首次提案建立空基线。
void ConfigMonitor::create_initial()
{
  dout(10) << __func__ << dendl;
  // 从零开始，使下一次编码登记版本一。
  version = 0;
  // 与常规提案共用暂存区清理步骤。
  create_pending();
}

// 按已提交版本刷新本机配置及订阅，不修改引导请求标志。
void ConfigMonitor::update_from_paxos(bool *need_bootstrap)
{
  // 其他服务也会推进共享共识，配置版本相同就无需重扫。
  if (version == get_last_committed()) {
    return;
  }
  // 先更新本机版本，使随后检查订阅时看到新进度。
  version = get_last_committed();
  dout(10) << __func__ << " " << version << dendl;
  // 从已提交的键值重建规则并应用到本监视器。
  load_config();
  // 用重建后的规则逐会话计算是否需要发送。
  check_all_subs();
}

// 开始新一轮暂存时丢弃旧提案的修改、修复和历史说明。
void ConfigMonitor::create_pending()
{
  dout(10) << " " << version << dendl;
  pending.clear();
  pending_cleanup.clear();
  pending_description.clear();
}

// 配置服务在事务中只登记版本，实际键值由配套的 KV 提案写入。
void ConfigMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  dout(10) << " " << (version+1) << dendl;
  // 用当前加载版本推导目标版本，等回读时再改变本机版本。
  put_last_committed(t, version+1);
  // NOTE: caller should have done encode_pending_to_kvmon() and
  // kvmon->propose_pending() to commit the actual config changes.
}

// 将一批配置修改拆成当前键操作和可供逆向恢复的历史记录。
void ConfigMonitor::encode_pending_to_kvmon()
{
  // we need to pass our data through KVMonitor so that it is properly
  // versioned and shared with subscribers.
  // 逐键合并此前加载配置时发现的修复。
  for (auto& [key, value] : pending_cleanup) {
    // 本轮命令已经设置或删除的键不能再被旧修复覆盖。
    if (pending.count(key) == 0) {
      derr << __func__ << " repair: adjusting config key '" << key << "'"
	   << dendl;
      pending[key] = value;
    }
  }
  // 修复已转入待写集合或被显式操作取代。
  pending_cleanup.clear();

  // TODO: record changed sections (osd, mds.foo, rack:bar, ...)

  // 用与配置版本标记相同的下一版本号组织历史。
  string history = HISTORY_PREFIX + stringify(version+1) + "/";
  {
    bufferlist metabl;
    // 按回读顺序编码当前时间和操作说明。
    ::encode(ceph_clock_now(), metabl);
    ::encode(pending_description, metabl);
    // 前缀本身保存元数据，下面带符号的子键才保存差异。
    mon.kvmon()->enqueue_set(history, metabl);
  }
  // 为每个相对键找到数据库现值，决定需要保存哪一侧历史。
  for (auto& p : pending) {
    string key = KEY_PREFIX + p.first;
    auto q = current.find(p.first);
    if (q != current.end()) {
      // 字节完全相同就跳过该键，避免制造虚假差异。
      if (p.second && *p.second == q->second) {
	continue;
      }
      // 替换和删除都要保留旧值，回滚时可据此恢复。
      mon.kvmon()->enqueue_set(history + "-" + p.first, q->second);
    // 原键不存在且请求删除时，两侧都没有内容可记。
    } else if (!p.second) {
      continue;
    }
    // 可选值存在即为写入，空字符串也属于有效新值。
    if (p.second) {
      dout(20) << __func__ << " set " << key << dendl;
      // 同时排入现值和加号历史，供当前读取和历史查询分别使用。
      mon.kvmon()->enqueue_set(key, *p.second);
      mon.kvmon()->enqueue_set(history + "+" + p.first, *p.second);
   } else {
      dout(20) << __func__ << " rm " << key << dendl;
      // 删除只移除当前键，先前排入的减号记录仍保留。
      mon.kvmon()->enqueue_rm(key);
    }
  }
}

// 给服务日志留出五版余量，配置历史另由 KV 键保存。
version_t ConfigMonitor::get_trim_to() const
{
  // we don't actually need *any* old states, but keep a few.
  // 版本尚小时返回零，避免无符号减法下溢。
  if (version > 5) {
    return version - 5;
  }
  return 0;
}

// 在可读节点尝试完成命令，返回假才继续由框架选择主节点。
bool ConfigMonitor::preprocess_query(MonOpRequestRef op)
{
  switch (op->get_req()->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 只读命令可在此回复，写命令还要经过可写性检查。
      return preprocess_command(op);
    // 字段类型错误直接按当前提交版本回复，阻止继续派发。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }
  }
  return false;
}

// 解析命令并从已加载配置回答查询，不读取本轮待写值。
bool ConfigMonitor::preprocess_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  int err = 0;

  cmdmap_t cmdmap;
  // 无法解析命令时立即返回参数错误，避免转发无效请求。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, get_last_committed());
    return true;
  }
  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  string prefix;
  // 按命令前缀区分本地可完成的查询与后续写操作。
  cmd_getval(cmdmap, "prefix", prefix);

  bufferlist odata;
  if (prefix == "config help") {
    stringstream ss;
    string name;
    cmd_getval(cmdmap, "key", name);
    name = ConfFile::normalize_key_name(name);
    const Option *opt = g_conf().find_option(name);
    if (!opt) {
      opt = mon.mgrmon()->find_module_option(name);
    }
    if (opt) {
      if (f) {
	f->dump_object("option", *opt);
      } else {
	opt->print(&ss);
      }
    } else {
      ss << "configuration option '" << name << "' not recognized";
      err = -ENOENT;
      goto reply;
    }
    if (f) {
      f->flush(odata);
    } else {
      odata.append(ss.str());
    }
  } else if (prefix == "config ls") {
    ostringstream ss;
    if (f) {
      f->open_array_section("options");
    }
    for (auto& i : ceph_options) {
      if (f) {
	f->dump_string("option", i.name);
      } else {
	ss << i.name << "\n";
      }
    }
    for (auto& i : mon.mgrmon()->get_mgr_module_options()) {
      if (f) {
	f->dump_string("option", i.first);
      } else {
	ss << i.first << "\n";
      }
    }
    if (f) {
      f->close_section();
      f->flush(odata);
    } else {
      odata.append(ss.str());
    }
  } else if (prefix == "config dump") {
    list<pair<string,Section*>> sections = {
      make_pair("global", &config_map.global)
    };
    for (string type : { "mon", "mgr", "osd", "mds", "client" }) {
      auto i = config_map.by_type.find(type);
      if (i != config_map.by_type.end()) {
	sections.push_back(make_pair(i->first, &i->second));
      }
      auto j = config_map.by_id.lower_bound(type);
      while (j != config_map.by_id.end() &&
	     j->first.find(type) == 0) {
	sections.push_back(make_pair(j->first, &j->second));
	++j;
      }
    }
    TextTable tbl;
    if (!f) {
      tbl.define_column("WHO", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("MASK", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("LEVEL", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("OPTION", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("VALUE", TextTable::LEFT, TextTable::LEFT);
      tbl.define_column("RO", TextTable::LEFT, TextTable::LEFT);
    } else {
      f->open_array_section("config");
    }
    for (auto& [sec_name, section] : sections) {
      for (auto& [opt_name, masked_opt] : section->options) {
	if (!f) {
	  tbl << sec_name;
	  tbl << masked_opt.mask.to_str();
	  tbl << Option::level_to_str(masked_opt.opt->level);
          tbl << opt_name;
	  tbl << masked_opt.raw_value;
	  tbl << (masked_opt.opt->can_update_at_runtime() ? "" : "*");
	  tbl << TextTable::endrow;
	} else {
	  f->open_object_section("option");
	  f->dump_string("section", sec_name);
	  masked_opt.dump(f.get());
	  f->close_section();
	}
      }
    }
    if (!f) {
      odata.append(stringify(tbl));
    } else {
      f->close_section();
      f->flush(odata);
    }
  // 查询先解析目标实体，再按它的实际位置计算生效选项。
  } else if (prefix == "config get") {
    string who, name;
    cmd_getval(cmdmap, "who", who);
    boost::algorithm::trim(who);

    EntityName entity;
    // 裸类型可补点再解析，两种形式都失败才拒绝。
    if (!entity.from_str(who) &&
	!entity.from_str(who + ".")) {
      ss << "unrecognized entity '" << who << "'";
      err = -EINVAL;
      goto reply;
    }

    map<string,string> crush_location;
    string device_class;
    // 对 OSD 补齐位置和设备类别，使带掩码的配置参与匹配。
    if (entity.is_osd()) {
      mon.osdmon()->osdmap.crush->get_full_location(who, &crush_location);
      int id = atoi(entity.get_id().c_str());
      // 设备编号用于查类别，查不到时保留空类别。
      const char *c = mon.osdmon()->osdmap.crush->get_item_class(id);
      if (c) {
	device_class = c;
      }
      dout(10) << __func__ << " crush_location " << crush_location
	       << " class " << device_class << dendl;
    }

    std::unordered_map<std::string,ConfigMap::ValueSource> src;
    // 同时收集命中值及其来源，便于解释哪个配置段胜出。
    auto config = config_map.generate_entity_map(
      entity,
      crush_location,
      mon.osdmon()->osdmap.crush.get(),
      device_class,
      &src);

    // 指定单键时还需区分未知选项、特殊选项和未显式配置的选项。
    if (cmd_getval(cmdmap, "key", name)) {
      // 统一键名后先查内置定义，再查管理器模块定义。
      name = ConfFile::normalize_key_name(name);
      const Option *opt = g_conf().find_option(name);
      if (!opt) {
	opt = mon.mgrmon()->find_module_option(name);
      }
      // 两处都没有定义时按未知键返回。
      if (!opt) {
        ss << "unrecognized key '" << name << "'";
	err = -ENOENT;
	goto reply;
      }
      // 禁止由监视器设置的选项通常也无法从配置库取值。
      if (opt->has_flag(Option::FLAG_NO_MON_UPDATE)) {
	// handle special options
	// 集群标识可直接从 MonMap 读取。
	if (name == "fsid") {
	  odata.append(stringify(mon.monmap->get_fsid()));
	  odata.append("\n");
	  goto reply;
	}
	err = -EINVAL;
	ss << name << " is special and cannot be stored by the mon";
	goto reply;
      }
      // get a single value
      auto p = config.find(name);
      // 命中实体配置就直接采用，避免被编译时默认值覆盖。
      if (p != config.end()) {
	odata.append(p->second);
	odata.append("\n");
	goto reply;
      }
      // 非客户端优先取专用守护进程默认值，否则取普通默认值。
      if (!entity.is_client() &&
	  opt->daemon_value != Option::value_t{}) {
	odata.append(Option::to_str(opt->daemon_value));
      } else {
	odata.append(Option::to_str(opt->value));
      }
      odata.append("\n");
    } else {
      // dump all (non-default) values for this entity
      TextTable tbl;
      if (!f) {
	tbl.define_column("WHO", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("MASK", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("LEVEL", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("OPTION", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("VALUE", TextTable::LEFT, TextTable::LEFT);
	tbl.define_column("RO", TextTable::LEFT, TextTable::LEFT);
      } else {
	f->open_object_section("config");
      }
      auto p = config.begin();
      auto q = src.begin();
      for (; p != config.end(); ++p, ++q) {
	if (name.size() && p->first != name) {
	  continue;
	}
	if (!f) {
	  tbl << q->second.section;
	  tbl << q->second.option->mask.to_str();
	  tbl << Option::level_to_str(q->second.option->opt->level);
	  tbl << p->first;
	  tbl << p->second;
	  tbl << (q->second.option->opt->can_update_at_runtime() ? "" : "*");
	  tbl << TextTable::endrow;
	} else {
	  f->open_object_section(p->first.c_str());
	  f->dump_string("value", p->second);
	  f->dump_string("section", q->second.section);
	  f->dump_object("mask", q->second.option->mask);
	  f->dump_bool("can_update_at_runtime",
		       q->second.option->opt->can_update_at_runtime());
	  f->close_section();
	}
      }
      if (!f) {
	odata.append(stringify(tbl));
      } else {
	f->close_section();
	f->flush(odata);
      }
    }
  } else if (prefix == "config log") {
    int64_t num = 10;
    cmd_getval(cmdmap, "num", num);
    ostringstream ds;
    if (f) {
      f->open_array_section("changesets");
    }
    for (version_t v = version; v > version - std::min(version, (version_t)num); --v) {
      ConfigChangeSet ch;
      load_changeset(v, &ch);
      if (f) {
	f->dump_object("changeset", ch);
      } else {
	ch.print(ds);
      }
    }
    if (f) {
      f->close_section();
      f->flush(odata);
    } else {
      odata.append(ds.str());
    }
  } else if (prefix == "config generate-minimal-conf") {
    ostringstream conf;
    conf << "# minimal ceph.conf for " << mon.monmap->get_fsid() << "\n";

    // the basics
    conf << "[global]\n";
    conf << "\tfsid = " << mon.monmap->get_fsid() << "\n";
    conf << "\tmon_host = ";
    for (auto i = mon.monmap->mon_info.begin();
	 i != mon.monmap->mon_info.end();
	 ++i) {
      if (i != mon.monmap->mon_info.begin()) {
	conf << " ";
      }
      if (i->second.public_addrs.size() == 1 &&
	  i->second.public_addrs.front().is_legacy() &&
	  i->second.public_addrs.front().get_port() == CEPH_MON_PORT_LEGACY) {
	// if this is a legacy addr on the legacy default port, then
	// use the legacy-compatible formatting so that old clients
	// can use this config.  new code will see the :6789 and correctly
	// interpret this as a v1 address.
	conf << i->second.public_addrs.get_legacy_str();
      } else {
	conf << i->second.public_addrs;
      }
    }
    conf << "\n";
    conf << config_map.global.get_minimal_conf();
    for (auto m : { &config_map.by_type, &config_map.by_id }) {
      for (auto& i : *m) {
	auto s = i.second.get_minimal_conf();
	if (s.size()) {
	  conf << "\n[" << i.first << "]\n" << s;
	}
      }
    }
    odata.append(conf.str());
    err = 0;
  // 建池默认值需要同时读取配置和 OSDMap 中的默认纠删码配置。
  } else if (prefix == "osd pool default get") {
    stringstream out;
    dump_pool_defaults(f.get(), out);
    if (f) {
      f->flush(odata);
    } else {
      odata.append(out.str());
    }
  } else {
    // 未在读阶段识别的前缀留给主节点判断。
    return false;
  }

  reply:
  // 用已提交版本应答，返回真表示本次派发到此结束。
  mon.reply_command(op, err, ss.str(), odata, get_last_committed());
  return true;
}

// 单次获取按消息携带的身份和主机计算配置，不建立订阅。
void ConfigMonitor::handle_get_config(MonOpRequestRef op)
{
  auto m = op->get_req<MGetConfig>();
  dout(10) << __func__ << " " << m->name << " host " << m->host << dendl;

  const OSDMap& osdmap = mon.osdmon()->osdmap;
  map<string,string> crush_location;
  // 从当前 OSDMap 的 CRUSH 树查主机所在层级。
  osdmap.crush->get_full_location(m->host, &crush_location);
  // 用请求中的设备类别筛选规则，无需依赖会话缓存。
  auto out = config_map.generate_entity_map(
    m->name,
    crush_location,
    osdmap.crush.get(),
    m->device_class);
  dout(20) << " config is " << out << dendl;
  // 将完整结果交回原连接，不等待客户端应用。
  m->get_connection()->send_message(new MConfig{std::move(out)});
}

// 框架确认本机是可写主节点后，按消息类型准备配置提案。
bool ConfigMonitor::prepare_update(MonOpRequestRef op)
{
  Message *m = op->get_req();
  dout(7) << "prepare_update " << *m
	  << " from " << m->get_orig_source_inst() << dendl;
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 命令处理结果决定框架是否继续提案。
      return prepare_command(op);
    // 取参异常已直接答错，此处仍返回真，不能据此判断写入成功。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }
  }
  // 其他消息不会在这里生成配置修改。
  return false;
}

// 校验配置写请求并选择直接答复、等待重试或合并提案。
bool ConfigMonitor::prepare_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  int err = -EINVAL;

  // make sure kv is writeable.
  // 配置内容依赖 KV 服务，必须在修改暂存区前确认它可写。
  if (!mon.kvmon()->is_writeable()) {
    dout(10) << __func__ << " waiting for kv mon to be writeable" << dendl;
    // 可写回调成功或收到重试信号时重新派发原请求，取消则停止，本轮不提案。
    mon.kvmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
    return false;
  }

  cmdmap_t cmdmap;
  // 写阶段重新解析原消息，解析失败已应答但这里仍返回真。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, get_last_committed());
    return true;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);
  bufferlist odata;

  // 设置和删除必须生成相同的相对键，才能命中同一条规则。
  if (prefix == "config set" ||
      prefix == "config rm") {
    string who;
    string name, value;
    bool force = false;
    cmd_getval(cmdmap, "who", who);
    cmd_getval(cmdmap, "name", name);
    cmd_getval(cmdmap, "value", value);
    cmd_getval(cmdmap, "force", force);
    // 先规范选项名，避免同一选项因拼写形式不同而分成多个键。
    name = ConfFile::normalize_key_name(name);
    
    // 只有非强制设置才检查选项定义、值类型及存储限制。
    if (prefix == "config set" && !force) {
      const Option *opt = g_conf().find_option(name);
      // 内置表未命中时继续查管理器模块注册的选项。
      if (!opt) {
	opt = mon.mgrmon()->find_module_option(name);
      }
      // 未知选项无法按类型校验，立即答错。
      if (!opt) {
	ss << "unrecognized config option '" << name << "'";
	err = -EINVAL;
	goto reply;
      }

      Option::value_t real_value;
      string errstr;
      // 解析时把规范化文本写回原变量，随后用它比较和入库。
      err = opt->parse_value(value, &real_value, &errstr, &value);
      // 保留解析器给出的错误码和原因，不暂存无效值。
      if (err < 0) {
	ss << "error parsing value: " << errstr;
	goto reply;
      }

      // 即使类型正确，禁止经监视器更新的选项也不能常规写入。
      if (opt->has_flag(Option::FLAG_NO_MON_UPDATE)) {
	err = -EINVAL;
	ss << name << " is special and cannot be stored by the mon";
	goto reply;
      }
    }

    string section;
    OptionMask mask;
    // 强制写入和删除同样要能解析目标段及掩码。
    if (!ConfigMap::parse_mask(who, &section, &mask)) {
      ss << "unrecognized config target '" << who << "'";
      err = -EINVAL;
      goto reply;
    }

    string key;
    // 未指定段时显式补全全局前缀。
    if (section.size()) {
      key += section + "/";
    } else {
      key += "global/";
    }
    // 仅当存在掩码时才在段名和选项名之间加入限制条件。
    string mask_str = mask.to_str();
    if (mask_str.size()) {
      key += mask_str + "/";
    }
    key += name;

    // 设置保留完整值，删除则留下无值的待写条目。
    if (prefix == "config set") {
      bufferlist bl;
      bl.append(value);
      pending[key] = bl;
    } else {
      // 保留键才能在后续编码时区分删除与未操作。
      pending[key].reset();
    }
    goto update;
  // 回退通过提交一批反向修改实现，配置版本仍向前推进。
  } else if (prefix == "config reset") {
    int64_t revert_to = -1;
    cmd_getval(cmdmap, "num", revert_to);
    // 缺少目标版本或指定未来版本都不能构造回退区间。
    if (revert_to < 0 ||
        revert_to > (int64_t)version) {
      err = -EINVAL;
      ss << "must specify a valid historical version to revert to; "
         << "see 'ceph config log' for a list of avialable configuration "
         << "historical versions";
      goto reply;
    }
    // 已处于目标版本时直接成功，不再生成历史。
    if (revert_to == (int64_t)version) {
      err = 0;
      goto reply;
    }
    // 从最新一版倒推到目标之后，同键较早的旧值最终胜出。
    for (int64_t v = version; v > revert_to; --v) {
      ConfigChangeSet ch;
      // 逐版取回前后值，只撤销该版实际记录过的键。
      load_changeset(v, &ch);
      for (auto& i : ch.diff) {
	// 有旧值时恢复它，包括当时被删除的键。
	if (i.second.first) {
	  bufferlist bl;
	  bl.append(*i.second.first);
	  pending[i.first] = bl;
	// 只有新值说明该版新增了键，撤销时应删除。
	} else if (i.second.second) {
	  pending[i.first].reset();
	}
      }
    }
    // 把目标版本留在新历史的说明中。
    pending_description = string("reset to ") + stringify(revert_to);
    goto update;
  // 导入配置文件时只吸收可集中管理且不冲突的条目。
  } else if (prefix == "config assimilate-conf") {
    ConfFile cf;
    bufferlist bl = m->get_data();
    // 先解析整份消息载荷，语法错误时不进入逐项写入阶段。
    err = cf.parse_bufferlist(&bl, &ss);
    if (err < 0) {
      goto reply;
    }
    bool updated = false;
    ostringstream newconf;
    // 按段处理，单独记录残留配置是否已经输出过段头。
    for (auto& [section, s] : cf) {
      dout(20) << __func__ << " [" << section << "]" << dendl;
      bool did_section = false;
      // 每个非空键分别判定能否从本地文件移入数据库。
      for (auto& [key, val] : s) {
	Option::value_t real_value;
	string value;
	string errstr;
	if (key.empty()) {
	  continue;
	}
	// a known and worthy option?
	// 查找内置或管理器模块定义，以取得类型和存储限制。
	const Option *o = g_conf().find_option(key);
	if (!o) {
	  o = mon.mgrmon()->find_module_option(key);
	}
	// 未知、禁止集中更新或仅用于创建集群的项保留在原文件片段中。
	if (!o ||
	    (o->flags & Option::FLAG_NO_MON_UPDATE) ||
	    (o->flags & Option::FLAG_CLUSTER_CREATE)) {
	  goto skip;
	}
	// normalize
	// 用规范化值与现有配置比较，无法解析时保留原文。
	err = o->parse_value(val, &real_value, &errstr, &value);
	if (err < 0) {
	  dout(20) << __func__ << " failed to parse " << key << " = '"
		   << val << "'" << dendl;
	  goto skip;
	}
	// does it conflict with an existing value?
	{
	  // 在指定段查已有规则，避免导入覆盖正在使用的值。
	  const Section *s = config_map.find_section(section);
	  if (s) {
	    auto k = s->options.find(key);
	    if (k != s->options.end()) {
	      // 不同值保留给调用者处理，相同值无需重写也无需退回。
	      if (value != k->second.raw_value) {
		dout(20) << __func__ << " have " << key
			 << " = " << k->second.raw_value
			 << " (not " << value << ")" << dendl;
		goto skip;
	      }
	      dout(20) << __func__ << " already have " << key
		       << " = " << k->second.raw_value << dendl;
	      continue;
	    }
	  }
	}
	dout(20) << __func__ << "  add " << key << " = " << value
		 << " (" << val << ")" << dendl;
	{
	  bufferlist bl;
	  bl.append(value);
	  // 仅把可新增的项目放入待写集合，并记录需要进入提交路径。
	  pending[section + "/" + key] = bl;
	  updated = true;
	}
	continue;

       skip:
	dout(20) << __func__ << " skip " << key << " = " << value
		 << " (" << val << ")" << dendl;
	// 同一段的残留项共用一个段头，值仍采用输入文本。
	if (!did_section) {
	  newconf << "\n[" << section << "]\n";
	  did_section = true;
	}
	newconf << "\t" << key << " = " << val << "\n";
      }
    }
    // 无论是否需要提交，都向调用者返回未吸收部分。
    odata.append(newconf.str());
    // 至少新增一项才进入统一去重和提案流程。
    if (updated) {
      goto update;
    }
  } else if (prefix == "osd pool default set") {
    // 先转换旧参数名，转换失败就返回原因。
    err = rename_old_pool_params(cmdmap, &ss);
    if (err) {
      goto reply;
    }
    // k and m are kept in the OSDMap's default profile
    // 修改数据块数或校验块数时还要等待 OSD 服务可写。
    if ((cmdmap.contains("k") || cmdmap.contains("m")) &&
        !mon.osdmon()->is_writeable()) {
      // 保存原请求以便重新检查两个服务，本轮不提交。
      mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
      return false;
    }
    // a rule that the pending OSDMap update removes is found gone once the
    // update has committed
    // 显式指定规则时先排查正在删除的同名规则。
    if (string rule;
        cmd_getval(cmdmap, "crush_rule", rule) && rule != "none") {
      const int id = mon.osdmon()->osdmap.crush->get_rule_id(rule);
      // 已提交图中仍可见的规则可能已排入删除提案。
      if (id >= 0 && mon.osdmon()->crush_rule_removal_pending(rule, id)) {
        // 等该提案结束后重新解析规则，避免引用即将消失的编号。
        mon.osdmon()->wait_for_finished_proposal(
          op, new C_RetryMessage(this, op));
        return false;
      }
    }
    std::optional<map<string,string>> default_profile;
    // 校验全部参数并分别准备配置键和可选的默认纠删码配置。
    err = prepare_pool_default_set(cmdmap, ss, &default_profile);
    if (err) {
      goto reply;
    }
    // 返回新纠删码配置时，先判断是否还需推进配置服务版本。
    if (default_profile) {
      if (!has_pending_changes()) {
        // 清除等值项，只让 OSD 服务提交默认配置。
        pending.clear();
        mon.osdmon()->propose_default_profile(*default_profile);
        // 回包挂在 OSD 提案完成队列，目标版本也取自该服务。
        mon.osdmon()->wait_for_finished_proposal(
          op, new Monitor::C_Command(
            mon, op, 0, ss.str(), mon.osdmon()->get_last_committed() + 1));
        return false;
      }
      // commit with the options
      // 暂缓共享提案发出，使默认纠删码配置能和后续选项一同提交。
      paxos.plug();
      mon.osdmon()->propose_default_profile(*default_profile);
      // 解除暂缓只改变提案开关，后续仍须安排配置服务提交。
      paxos.unplug();
    }
    // 为本批建池选项记录统一的历史说明。
    pending_description = "osd pool default set";
    goto update;
  } else {
    // 不支持的写前缀走参数错误应答。
    ss << "unknown command " << prefix;
    err = -EINVAL;
  }

reply:
  // 无需等待提交的路径直接回复，返回假阻止框架发起提案。
  mon.reply_command(op, err, ss.str(), odata, get_last_committed());
  return false;

update:
  // see if there is an actual change
  // 逐项对照加载时保留的原始字节，删去不会改变数据库的操作。
  auto p = pending.begin();
  while (p != pending.end()) {
    auto q = current.find(p->first);
    // 等值设置和删除不存在的键都可原地移除，迭代器接续到下一项。
    if (p->second && q != current.end() && *p->second == q->second) {
      // set to same value
      p = pending.erase(p);
    } else if (!p->second && q == current.end()) {
      // erasing non-existent value
      p = pending.erase(p);
    } else {
      ++p;
    }
  }
  // 全部抵消时以当前版本成功应答，不生成下一版历史。
  if (pending.empty()) {
    err = 0;
    goto reply;
  }
  // immediately propose *with* KV mon
  // 先将现值和历史排进 KV 服务，再让它编码到共享事务。
  encode_pending_to_kvmon();
  // 暂缓 Paxos 发出提案，避免 KV 内容先于配置版本单独提交。
  paxos.plug();
  mon.kvmon()->propose_pending();
  paxos.unplug();
  // 让派发框架在本函数返回真后立即提议配置版本。
  force_immediate_propose();
  // 提交并应用后由命令回调答复，遇到重试信号会重新派发，取消则停止。
  wait_for_commit(
    op,
    new Monitor::C_Command(
      mon, op, 0, ss.str(), odata,
      get_last_committed() + 1));
  return true;
}

// 由活跃主节点在周期检查中尝试提交遗留的键修复。
void ConfigMonitor::tick()
{
  // 未激活或非主节点不能在此代替主节点发起变更。
  if (!is_active() || !mon.is_leader()) {
    return;
  }
  dout(10) << __func__ << dendl;
  bool changed = false;
  // 无修复项时避免空提案。
  if (!pending_cleanup.empty()) {
    changed = true;
  }
  // KV 尚不可写时本轮不消费修复集合。
  if (changed && mon.kvmon()->is_writeable()) {
    // 暂缓发出提案，将修复历史与键值排入同一批。
    paxos.plug();
    encode_pending_to_kvmon();
    mon.kvmon()->propose_pending();
    paxos.unplug();
    // 周期路径没有命令派发收尾，需要主动提议配置版本。
    propose_pending();
  }
}

// 激活钩子不重复执行配置重载。
void ConfigMonitor::on_active()
{
}

// 从 KV 当前键恢复原始值和匹配规则，再更新本监视器的生效值。
void ConfigMonitor::load_config()
{
  // 兼容旧名称时区分内存解释和数据库迁移的时机。
  std::map<std::string,std::string> renamed_pacific = {
    { "mon_osd_blacklist_default_expire", "mon_osd_blocklist_default_expire" },
    { "mon_mds_blacklist_interval", "mon_mds_blocklist_interval" },
    { "mon_mgr_blacklist_interval", "mon_mgr_blocklist_interval" },
    { "rbd_blacklist_on_break_lock", "rbd_blocklist_on_break_lock" },
    { "rbd_blacklist_expire_seconds", "rbd_blocklist_expire_seconds" },
    { "mds_session_blacklist_on_timeout", "mds_session_blocklist_on_timeout" },
    { "mds_session_blacklist_on_evict", "mds_session_blocklist_on_evict" },
  };

  // 管理器模块重建选项表后也会调用这里，旧索引中的选项指针需要一起替换。
  // 先丢弃旧索引和原值，确保已删除的键不会残留。
  config_map.clear();
  current.clear();

  unsigned num = 0;
  // 在 KV 服务的命名空间中定位配置前缀。
  KeyValueDB::Iterator it = mon.store->get_iterator(KV_PREFIX);
  // 只遍历连续的当前配置键，离开前缀就结束。
  for (it->lower_bound(KEY_PREFIX);
       it->valid() &&
	 it->key().compare(0, KEY_PREFIX.size(), KEY_PREFIX) == 0;
       it->next(), ++num) {
    // 去掉存储前缀后，剩余部分与命令构造的相对键一致。
    string key = it->key().substr(KEY_PREFIX.size());
    string value = it->value().to_str();

    // 在改名或校验前保存原始字节，供去重及历史恢复使用。
    current[key] = it->value();

    string name;
    string who;
    // 将相对键拆成选项名和包含掩码的作用目标。
    config_map.parse_key(key, &name, &who);

    // has this option been renamed?
    {
      auto p = renamed_pacific.find(name);
      // 遇到旧名称时先检查整个监视器集群的最低发行版。
      if (p != renamed_pacific.end()) {
	if (mon.monmap->min_mon_release >= ceph_release_t::pacific) {
	  // schedule a cleanup
	  // 达到迁移门槛才安排删旧写新，读取过程中不直接改库。
	  pending_cleanup[key].reset();
	  pending_cleanup[who + "/" + p->second] = it->value();
	}
	// continue loading under the new name
	// 即使尚不能迁移存储，本机也按新选项名匹配。
	name = p->second;
      }
    }

    // 按目标解析并加入规则，查找定义时允许管理器模块补充内置表。
    int r = config_map.add_option(
      g_ceph_context, name, who, value,
      [&](const std::string& name) {
	const Option *opt = g_conf().find_option(name);
	if (!opt) {
	  opt = mon.mgrmon()->find_module_option(name);
	}
	return opt;
      });
    // 无效掩码或禁止集中更新的选项会被标记删除，未知名称可按字符串保留。
    if (r == -EINVAL) {
      dout(10) << __func__ << " will clean up key " << key << dendl;
      pending_cleanup[key].reset();
    }
  }
  dout(10) << __func__ << " got " << num << " keys" << dendl;

  // refresh our own config
  {
    const OSDMap& osdmap = mon.osdmon()->osdmap;
    map<string,string> crush_location;
    // 用本机主机名查位置，使本地配置也遵循位置掩码。
    osdmap.crush->get_full_location(g_conf()->host, &crush_location);
    // 本监视器没有设备类别，按自身实体名生成配置。
    auto out = config_map.generate_entity_map(
      g_conf()->name,
      crush_location,
      osdmap.crush.get(),
      string{}); // no device class
    // 更新本机的监视器配置层，订阅刷新另由调用者触发。
    g_conf().set_mon_vals(g_ceph_context, out, nullptr);
  }
}

// 将指定版本的历史还原成元数据和按键配对的前后值。
void ConfigMonitor::load_changeset(version_t v, ConfigChangeSet *ch)
{
  ch->version = v;
  // 版本号后保留斜杠，避免版本一误匹配版本十。
  string prefix = HISTORY_PREFIX + stringify(v) + "/";
  KeyValueDB::Iterator it = mon.store->get_iterator(KV_PREFIX);
  // 从版本前缀起点扫描，离开该版本后停止。
  it->lower_bound(prefix);
  while (it->valid() && it->key().find(prefix) == 0) {
    // 没有操作符后缀的键保存时间戳与说明。
    if (it->key() == prefix) {
      bufferlist bl = it->value();
      auto p = bl.cbegin();
      try {
	// 按写入顺序解码，出错后仍继续扫描差异键。
	decode(ch->stamp, p);
	decode(ch->name, p);
      }
      catch (ceph::buffer::error& e) {
	derr << __func__ << " failure decoding changeset " << v << dendl;
      }
    } else {
      // 取前缀后的首字符作为操作符，余下文本是相对键。
      char op = it->key()[prefix.length()];
      string key = it->key().substr(prefix.length() + 1);
      // 减号填入旧值，加号填入新值，未记录的一侧保持缺省。
      if (op == '-') {
	ch->diff[key].first = it->value().to_str();
      } else if (op == '+') {
	ch->diff[key].second = it->value().to_str();
      }
    }
    it->next();
  }
}

// 重算单个会话的有效配置，返回值表示是否需要发送。
bool ConfigMonitor::refresh_config(MonSession *s)
{
  const OSDMap& osdmap = mon.osdmon()->osdmap;
  map<string,string> crush_location;
  // 会话提供主机名时才查找对应的 CRUSH 位置。
  if (s->remote_host.size()) {
    osdmap.crush->get_full_location(s->remote_host, &crush_location);
    dout(10) << __func__ << " crush_location for remote_host " << s->remote_host
	     << " is " << crush_location << dendl;
  }

  string device_class;
  // OSD 还按实体名查位置，并按数字编号查设备类别。
  if (s->name.is_osd()) {
    // 查到设备时替换先前的主机位置，查不到时保留原结果。
    osdmap.crush->get_full_location(s->entity_name.to_str(), &crush_location);
    const char *c = osdmap.crush->get_item_class(s->name.num());
    // 缺少设备类别时保持空串，仍可匹配其他规则。
    if (c) {
      device_class = c;
      dout(10) << __func__ << " device_class " << device_class << dendl;
    }
  }

  dout(20) << __func__ << " " << s->entity_name << " crush " << crush_location
	   << " device_class " << device_class << dendl;
  // 从全局、类型到逐级实体名收集规则，再按位置和设备类别筛选。
  auto out = config_map.generate_entity_map(
    s->entity_name,
    crush_location,
    osdmap.crush.get(),
    device_class);

  // 必须已有缓存才可按相等跳过，首次空配置也要下发。
  if (out == s->last_config && s->any_config) {
    dout(20) << __func__ << " no change, " << out << dendl;
    return false;
  }
  // removing this to hide sensitive data going into logs
  // leaving this for debugging purposes
 //  dout(20) << __func__ << " " << out << dendl;
  // 保存完整结果供发送和下次比较，此处未收到对端确认。
  s->last_config = std::move(out);
  s->any_config = true;
  return true;
}

// 仅把首次生成或内容变化的会话交给发送路径。
bool ConfigMonitor::maybe_send_config(MonSession *s)
{
  // 先刷新缓存，避免发送上次命中的配置。
  bool changed = refresh_config(s);
  dout(10) << __func__ << " to " << s->name << " "
	   << (changed ? "(changed)" : "(unchanged)")
	   << dendl;
  // 即使配置版本已推进，未受影响的会话也无需重发。
  if (changed) {
    send_config(s);
  }
  return changed;
}

// 通过订阅会话的连接发送完整配置消息。
void ConfigMonitor::send_config(MonSession *s)
{
  dout(10) << __func__ << " to " << s->name << dendl;
  // 从缓存构造消息，保留缓存用于下一轮去重。
  auto m = new MConfig(s->last_config);
  // 将消息移交连接，客户端应用配置另有处理路径。
  s->con->send_message(m);
}

// 订阅登记和认证完成均可从会话入口补做配置检查。
void ConfigMonitor::check_sub(MonSession *s)
{
  // 认证前暂缓按身份筛选，等待认证路径再次调用。
  if (!s->authenticated) {
    dout(20) << __func__ << " not authenticated " << s->entity_name << dendl;
    return;
  }
  // 会话可能只订阅了其他映射，命中配置项才检查进度。
  auto p = s->sub_map.find("config");
  if (p != s->sub_map.end()) {
    check_sub(p->second);
  }
}

// 按单条订阅的起始版本判断是否到达检查时机。
void ConfigMonitor::check_sub(Subscription *sub)
{
  dout(10) << __func__
	   << " next " << sub->next
	   << " have " << version << dendl;
  // 已加载版本达到请求下限即可检查，不逐版重放历史。
  if (sub->next <= version) {
    // 内容去重的返回值不决定这次订阅是否已消费。
    maybe_send_config(sub->session);
    if (sub->onetime) {
      // 在会话表锁内移除一次性订阅，避免与登记操作交错修改索引。
      mon.with_session_map([sub](MonSessionMap& session_map) {
	  session_map.remove_sub(sub);
	});
    } else {
      // 持续订阅直接越过本次已检查的版本，即使没有发包。
      sub->next = version + 1;
    }
  }
}

// 配置重载后直接检查全部配置会话，不走单条订阅的游标逻辑。
void ConfigMonitor::check_all_subs()
{
  dout(10) << __func__ << dendl;
  auto subs = mon.session_map.subs.find("config");
  // 无配置订阅时无需生成任何实体配置。
  if (subs == mon.session_map.subs.end()) {
    return;
  }
  int updated = 0, total = 0;
  auto p = subs->second->begin();
  // 逐个取出订阅并先前移迭代器，每个会话单独计算结果。
  while (!p.end()) {
    auto sub = *p;
    ++p;
    ++total;
    // 仅将实际调用发送路径的会话计入更新数。
    if (maybe_send_config(sub->session)) {
      ++updated;
    }
  }
  dout(10) << __func__ << " updated " << updated << " / " << total << dendl;
}

namespace {

// The parameters that ceph osd pool default get shows, in order.
const vector<string> POOL_DEFAULT_PARAMS = {
  "pool_type", "num_zones", "crush_rule", "zone_failure_domain",
  "osd_failure_domain", "root", "class", "replica", "min_size", "k", "m",
  "pg_num", "pgp_num", "pg_autoscale_mode", "bulk", "crimson"};

} // anonymous namespace

// 按本监视器的配置优先级追溯建池选项的生效来源。
string ConfigMonitor::pool_default_source(const string& option)
{
  // 在同一份配置快照上从最高层向监视器层查找。
  const ConfigValues values = g_conf().get_config_values();
  for (int level = CONF_FINAL; level > CONF_MON; --level) {
    // 命中首个更高优先级的值即可确定本地覆盖来源。
    if (values.get_value(option, level).second) {
      switch (level) {
      case CONF_FILE:
        return "file";
      case CONF_ENV:
        return "env";
      case CONF_CMDLINE:
        return "cmdline";
      default:
        return "override";
      }
    }
  }
  // 更高层和监视器层均无值时使用默认来源。
  if (!values.get_value(option, CONF_MON).second) {
    return "default";
  }
  const OSDMap& osdmap = mon.osdmon()->osdmap;
  map<string,string> crush_location;
  // 用本机位置重新匹配配置段，取得监视器层的具体来源。
  osdmap.crush->get_full_location(g_conf()->host, &crush_location);
  std::unordered_map<string,ConfigMap::ValueSource> src;
  config_map.generate_entity_map(g_conf()->name, crush_location,
                                 osdmap.crush.get(), string{}, &src);
  auto p = src.find(option);
  // 无法定位到具体规则时仅标记为监视器来源。
  if (p == src.end()) {
    return "mon";
  }
  string source = p->second.section;
  // 带掩码的全局项也有适用范围，必须保留掩码以区别普通全局值。
  if (p->second.option && !p->second.option->mask.empty()) {
    source += "/" + p->second.option->mask.to_str();
  }
  return source;
}

// 为健康检查筛出本机实际命中的数据库覆盖项。
map<string, string> ConfigMonitor::pool_default_db_overrides()
{
  map<string, string> overrides;
  // 逐个追溯建池选项，避免把其他监视器的匹配结果算到本机。
  for (const auto& name : pool_default_option_names()) {
    const string source = pool_default_source(name);
    // the local sources are reported on their own
    // 排除默认值、普通全局值和另行检查的本地来源。
    if (source != "default" && source != "global" && source != "file" &&
        source != "env" && source != "cmdline" && source != "override") {
      overrides[name] = source;
    }
  }
  return overrides;
}

void ConfigMonitor::dump_pool_defaults(Formatter *f, ostream& out)
{
  const OSDMap& osdmap = mon.osdmon()->osdmap;
  PoolCreateParams d = load_pool_defaults(g_conf());
  const bool have_default_profile = osdmap.has_erasure_code_profile("default");
  if (have_default_profile) {
    d.profile = osdmap.get_erasure_code_profile("default");
  }
  auto value_of = [&](const string& param) -> string {
    if (param == "crush_rule") {
      const auto id = d.default_rule;
      if (id < 0) {
        return "none";
      }
      const char *name = osdmap.crush->get_rule_name(id);
      return name ? string(name) : stringify(id);
    }
    return pool_default_value(d, param);
  };
  auto option_of = [&](const string& param) -> string {
    if (param == "k" || param == "m") {
      // kept in the OSDMap, not an option; the option makes default if missing
      return have_default_profile ? "-" : "osd_pool_default_erasure_code_profile";
    }
    return pool_default_options().at(param);
  };

  TextTable tbl;
  if (f) {
    f->open_object_section("pool_defaults");
  } else {
    tbl.define_column("PARAMETER", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("VALUE", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("OPTION", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("SOURCE", TextTable::LEFT, TextTable::LEFT);
  }
  for (const auto& param : POOL_DEFAULT_PARAMS) {
    const string option = option_of(param);
    const string value = value_of(param);
    const string source = option == "-" ? "osdmap" : pool_default_source(option);
    if (f) {
      f->open_object_section(param);
      f->dump_string("value", value);
      f->dump_string("option", option);
      f->dump_string("source", source);
      f->close_section();
    } else {
      tbl << param << value << option << source << TextTable::endrow;
    }
  }
  if (f) {
    f->close_section();
  } else {
    out << tbl;
  }
}

// 在暂存前按建池约束校验组合参数，并分离 OSDMap 所需的修改。
int ConfigMonitor::prepare_pool_default_set(
  const cmdmap_t& cmdmap, ostream& ss,
  std::optional<map<string,string>>* default_profile)
{
  // 集群尚不支持分区参数时拒绝整条命令并提示升级条件。
  if (!mon.osdmon()->num_zones_supported()) {
    ss << "ceph osd pool default set is refused until "
       << OSDMonitor::num_zones_upgrade_hint();
    return -EPERM;
  }
  const OSDMap& osdmap = mon.osdmon()->osdmap;

  // 1. the defaults, 2. the default profile, 3. the command line
  // 先读本地生效默认值，再按可用的默认纠删码配置补充参数。
  PoolCreateParams p = load_pool_defaults(g_conf());
  int err = use_profile(
    p, "",
    osdmap.has_erasure_code_profile("default")
      ? &osdmap.get_erasure_code_profile("default") : nullptr,
    &ss);
  // 配置解析失败时不能继续用不完整的参数校验。
  if (err) {
    return err;
  }
  // 最后应用显式参数，并按设置默认值的命令约束检查组合。
  apply_command_line(p, cmdmap);
  err = check_command_line(p, PoolCommand::DEFAULT_SET, &ss);
  if (err) {
    return err;
  }
  int64_t rule_id = -1;
  // 只有显式指定实际规则名时才查询编号，清除规则保留负一。
  if (p.is_given("crush_rule") && p.crush_rule != "none") {
    rule_id = osdmap.crush->get_rule_id(p.crush_rule);
    // 已提交图中不存在该名称时拒绝保存无效引用。
    if (rule_id < 0) {
      ss << "rule '" << p.crush_rule << "' does not exist";
      return -ENOENT;
    }
    // replicated pools fall back on the default rule
    // 默认规则还要能供副本池使用，类型不符就返回参数错误。
    if (!osdmap.crush->rule_valid_for_pool_type(rule_id,
                                                pg_pool_t::TYPE_REPLICATED)) {
      ss << "rule '" << p.crush_rule << "' is not a replicated rule";
      return -EINVAL;
    }
  }

  // 4. the checks that the next ceph osd pool create would make
  // 用待提交的 CRUSH 视图模拟后续建池所面对的拓扑。
  CrushWrapper crush = mon.osdmon()->_get_pending_crush();
  // 将组合参数交给建池校验，失败时原样传回错误。
  err = check_pool_defaults(p, mon.osdmon()->pool_create_cluster(crush), &ss);
  if (err) {
    return err;
  }
  // 显式要求单副本时额外核对集群开关与命令确认标记。
  if (p.is_given("replica") && p.replica == 1) {
    err = check_size_one(
      g_conf().get_val<bool>("mon_allow_pool_size_one"),
      cmd_getval_or<bool>(cmdmap, "yes_i_really_mean_it", false), &ss);
    if (err) {
      return err;
    }
  }

  // the options to write
  // 仅当提供规则参数时才把解析结果写回，包含清除规则的负一。
  if (p.is_given("crush_rule")) {
    p.default_rule = rule_id;
  }
  // 分开生成全局配置选项和由 OSD 服务保存的默认配置。
  map<string,string> values = pool_default_values(p);
  *default_profile = default_profile_after_set(p);

  // 先排除会遮蔽全局设置的来源，避免写入后本机仍取旧值。
  err = check_pool_default_overrides(values, ss);
  if (err) {
    return err;
  }
  // 逐项取得选项定义，要求参数映射指向已注册的配置名。
  for (auto& [name, value] : values) {
    const Option *opt = g_conf().find_option(name);
    ceph_assert(opt);
    Option::value_t real_value;
    string errstr;
    // 校验并规范化所有值，任一失败都在写入暂存区前返回。
    if (opt->parse_value(value, &real_value, &errstr, &value) < 0) {
      ss << "error parsing value for " << name << ": " << errstr;
      return -EINVAL;
    }
  }
  // 整批通过后再按全局段构造待写键。
  for (const auto& [name, value] : values) {
    bufferlist bl;
    bl.append(value);
    pending["global/" + name] = bl;
  }
  return 0;
}

// 检查目标选项是否会被数据库的特定规则或本机设置覆盖。
int ConfigMonitor::check_pool_default_overrides(
  const map<string,string>& values, ostream& ss)
{
  // 分别收集数据库与本机高优先级配置，供错误提示定位来源。
  const auto db_overrides = db_pool_default_overrides(config_map);
  const auto local_overrides =
    local_pool_default_overrides(g_conf().get_config_values());
  // 只拒绝本次拟写的键，其他选项的覆盖不影响此命令。
  for (const auto& [name, value] : values) {
    // 优先指出数据库中会覆盖全局值的配置段。
    if (auto p = db_overrides.find(name); p != db_overrides.end()) {
      ss << name << " is set in section " << p->second
         << " of the configuration database, which overrides the global "
            "value for monitors";
      return -EINVAL;
    }
    // 本机配置优先级更高时提示在对应监视器上移除。
    if (local_overrides.contains(name)) {
      ss << name << " is set in the local configuration of mon."
         << mon.name << " (file, environment or command line), which "
            "overrides the configuration database; remove it there";
      return -EINVAL;
    }
  }
  return 0;
}

// 只读判断本批操作是否至少改变一个当前键。
bool ConfigMonitor::has_pending_changes() const
{
  for (const auto& [key, value] : pending) {
    auto q = current.find(key);
    // 新增、替换不同值或删除已有键任一成立即可提前返回。
    if (value ? q == current.end() || *value != q->second : q != current.end()) {
      return true;
    }
  }
  return false;
}

// 供其他服务直接提议全局配置修改，由调用者协调跨服务提案。
void ConfigMonitor::propose_global_options(const map<string,string>& values,
                                           const string& description)
{
  // 调用方须事先等待两个服务可写，这里不再排队重试。
  ceph_assert(is_writeable());
  ceph_assert(mon.kvmon()->is_writeable());
  // 逐个拼出全局相对键，已存在且文本相同的值无需重写。
  for (const auto& [name, value] : values) {
    const string key = "global/" + name;
    auto q = current.find(key);
    if (q != current.end() && q->second.to_str() == value) {
      continue;
    }
    bufferlist bl;
    bl.append(value);
    // 将变化的文本按配置库使用的字节形式暂存。
    pending[key] = bl;
  }
  // 没有待写项时两个服务均无需为此推进版本。
  if (pending.empty()) {
    return;
  }
  // 记录跨服务操作的说明，再把配置内容和历史交给 KV 服务。
  pending_description = description;
  encode_pending_to_kvmon();
  // 先提议实际键值，再提议配置版本，本函数不等待完成。
  mon.kvmon()->propose_pending();
  propose_pending();
}
