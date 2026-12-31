// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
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

#include "MgrMap.h"
#include "common/ceph_json.h"
#include "common/Formatter.h"

#include <sstream>

// 把模块配置项定义写入信标或映射，实际配置值由配置服务另行管理。
void MgrMap::ModuleOption::encode(ceph::buffer::list& bl) const {
  // 选项有独立的版本和长度，嵌套在模块记录中也能确定边界。
  ENCODE_START(1, 1, bl);
  // 先写短名和类型，监视器用它们注册选项并解析后续文本。
  encode(name, bl);
  encode(type, bl);
  // 保留选项层级和标志位，供监视器重建配置属性。
  encode(level, bl);
  encode(flags, bl);
  // 默认值和上下界按原文本传递，避免在这里提前按某种类型转换。
  encode(default_value, bl);
  encode(min, bl);
  encode(max, bl);
  // 枚举候选值独立于数值范围，接收方按集合恢复。
  encode(enum_allowed, bl);
  // 长短描述、标签和关联项随定义一起交给配置服务。
  encode(desc, bl);
  encode(long_desc, bl);
  encode(tags, bl);
  encode(see_also, bl);
  // 回填本条定义的载荷长度，便于读端定位下一条。
  ENCODE_FINISH(bl);
}

// 按写入顺序恢复一项定义，把类型相关的取值检查留给监视器。
void MgrMap::ModuleOption::decode(ceph::buffer::list::const_iterator& p) {
  // 先检查兼容版本和记录边界，无法读取时向外传播解码异常。
  DECODE_START(1, p);
  // 恢复模块内名称和配置项的类型、层级及标志位。
  decode(name, p);
  decode(type, p);
  decode(level, p);
  decode(flags, p);
  // 保留空文本，监视器据此跳过未提供的默认值或范围。
  decode(default_value, p);
  decode(min, p);
  decode(max, p);
  // 取回允许值以及配置项的说明和关联关系。
  decode(enum_allowed, p);
  decode(desc, p);
  decode(long_desc, p);
  decode(tags, p);
  decode(see_also, p);
  // 检查是否越界并跳过兼容版本追加的未知尾部。
  DECODE_FINISH(p);
}

void MgrMap::ModuleOption::dump(ceph::Formatter *f) const
{
  f->dump_string("name", name);
  f->dump_string("type", Option::type_to_str(
    static_cast<Option::type_t>(type)));
  f->dump_string("level", Option::level_to_str(
    static_cast<Option::level_t>(level)));
  f->dump_unsigned("flags", flags);
  f->dump_string("default_value", default_value);
  f->dump_string("min", min);
  f->dump_string("max", max);
  f->open_array_section("enum_allowed");
  for (auto& i : enum_allowed) {
    f->dump_string("value", i);
  }
  f->close_section();
  f->dump_string("desc", desc);
  f->dump_string("long_desc", long_desc);
  f->open_array_section("tags");
  for (auto& i : tags) {
    f->dump_string("tag", i);
  }
  f->close_section();
  f->open_array_section("see_also");
  for (auto& i : see_also) {
    f->dump_string("option", i);
  }
  f->close_section();
}

std::list<MgrMap::ModuleOption> MgrMap::ModuleOption::generate_test_instances()
{
  std::list<ModuleOption> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().name = "name";
  ls.back().type = Option::TYPE_STR;
  ls.back().level = Option::LEVEL_ADVANCED;
  ls.back().flags = Option::FLAG_RUNTIME;
  ls.back().default_value = "default_value";
  ls.back().min = "min";
  ls.back().max = "max";
  ls.back().enum_allowed.insert("enum_allowed");
  ls.back().desc = "desc";
  ls.back().long_desc = "long_desc";
  ls.back().tags.insert("tag");
  ls.back().see_also.insert("see_also");
  return ls;
}

// We do not include the module's `failed` field in the beacon,
// because it is exposed via health checks.
// 模块记录同时携带自检结论和配置定义，运行期间的失败另由健康检查报告。
void MgrMap::ModuleInfo::encode(ceph::buffer::list &bl) const {
  // 第二版在第一版字段后追加选项表，旧读端可跳过尾部。
  ENCODE_START(2, 1, bl);
  // 将名称、自检结果和原因绑定在同一条记录中。
  encode(name, bl);
  encode(can_run, bl);
  encode(error_string, bl);
  // 按选项名写出定义表，每个值沿用独立的选项编码。
  encode(module_options, bl);
  ENCODE_FINISH(bl);
}

// 按模块记录自身的版本判断是否能读取配置定义。
void MgrMap::ModuleInfo::decode(ceph::buffer::list::const_iterator &bl) {
  DECODE_START(2, bl);
  // 第一版已能区分模块缺失和存在但自检未通过。
  decode(name, bl);
  decode(can_run, bl);
  decode(error_string, bl);
  // 第一版没有选项表，不能把下一条模块记录当作选项读取。
  if (struct_v >= 2) {
    decode(module_options, bl);
  }
  // 将迭代器移至当前模块记录的末尾。
  DECODE_FINISH(bl);
}

void MgrMap::ModuleInfo::dump(ceph::Formatter *f) const 
{
  f->open_object_section("module");
  f->dump_string("name", name);
  f->dump_bool("can_run", can_run);
  f->dump_string("error_string", error_string);
  f->open_object_section("module_options");
  for (auto& i : module_options) {
	f->dump_object(i.first.c_str(), i.second);
  }
  f->close_section();
  f->close_section();
}

std::list<MgrMap::ModuleInfo> MgrMap::ModuleInfo::generate_test_instances()
{
  std::list<ModuleInfo> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().name = "name";
  ls.back().can_run = true;
  ls.back().error_string = "error_string";
  ls.back().module_options["module_option"] = ModuleOption();
  return ls;
}

// 为按守护进程名查询元数据的调用方汇总主备名称。
std::set<std::string> MgrMap::get_all_names() const {
  std::set<std::string> ls;
  // 无主时略过空名称，避免把它当成一个管理器。
  if (active_name.size()) {
    ls.insert(active_name);
  }
  // 候补以实例号索引，改取记录中的名称并由集合去重。
  for (auto& p : standbys) {
    ls.insert(p.second.name);
  }
  return ls;
}

// 按运行此代码的 Ceph 发行版选择常驻策略，与映射版本号无关。
std::set<std::string> MgrMap::get_always_on_modules() const {
  // 将本地发行版转为策略表使用的整数键。
  unsigned rnum = to_integer<uint32_t>(ceph_release());
  // 优先精确查找，避免其他发行版的策略覆盖本版定义。
  auto it = always_on_modules.find(rnum);
  // 仅在缺少本版条目时考虑回退。
  if (it == always_on_modules.end()) {
    // ok, try the most recent release
    // 空表没有可回退的策略，也不能对尾迭代器递减。
    if (always_on_modules.empty()) {
      return {}; // ugh
    }
    // 查找失败的迭代器位于末尾，退一步只会得到全表最大的版本号。
    --it;
    // 只有本地版本比表中所有版本都新时才沿用最后一份策略。
    if (it->first < rnum) {
      return it->second;
    }
    // 即使表中还存在较旧条目，只要最大键高于本版就返回空集。
    return {};      // wth
  }
  // 精确匹配时直接返回该版集合，强制停用由模块启动路径另查。
  return it->second;
}

// 为候补快照保留旧版名称清单，同时写入详细模块信息和实例特性。
void MgrMap::StandbyInfo::encode(ceph::buffer::list& bl) const
{
  // 候补记录单独维护格式版本，不能用外层映射版本判断字段是否存在。
  ENCODE_START(4, 1, bl);
  // 先保留实例号和进程名，便于晋升时同时接管两种身份信息。
  encode(gid, bl);
  encode(name, bl);
  std::set<std::string> old_available_modules;
  // 从详细记录提取去重名称，供只认识名称集合的读端使用。
  for (const auto &i : available_modules) {
    old_available_modules.insert(i.name);
  }
  // 旧字段必须在完整清单之前，旧读端按固定位置读取。
  encode(old_available_modules, bl);  // version 2
  // 新读端可保留自检结果及选项，晋升时无需从名称猜测能力。
  encode(available_modules, bl);  // version 3
  // 最后追加候补自身的特性位，早期读端可按记录长度跳过。
  encode(mgr_features, bl); // v4
  ENCODE_FINISH(bl);
}

// 从候补记录恢复可供晋升的身份和能力，兼容仅有名字的清单。
void MgrMap::StandbyInfo::decode(ceph::buffer::list::const_iterator& p)
{
  DECODE_START(4, p);
  // 第一版只有实例号和进程名。
  decode(gid, p);
  decode(name, p);
  // 第二版起先消耗名称集合，即使后面还会读到详细清单。
  if (struct_v >= 2) {
    std::set<std::string> old_available_modules;
    decode(old_available_modules, p);
    // 仅第二版需要用名称补建记录，避免与第三版的完整条目重复。
    if (struct_v < 3) {
      // 逐个名称构造默认记录，旧数据没有独立的自检结论。
      for (const auto &name : old_available_modules) {
        MgrMap::ModuleInfo info;
        info.name = name;
        // 把补建的条目追加到候补清单，保留默认的可运行标志。
        available_modules.push_back(std::move(info));
      }
    }
  }
  // 第三版起以完整记录为准，恢复名称之外的能力信息。
  if (struct_v >= 3) {
    decode(available_modules, p);
  }
  // 第四版才携带候补特性，旧格式不会改写该字段。
  if (struct_v >= 4) {
	decode(mgr_features, p);
  }
  // 越过本条候补记录的兼容扩展，继续读取外层映射。
  DECODE_FINISH(p);
}

void MgrMap::StandbyInfo::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("gid", gid);
  f->dump_string("name", name);
  encode_json("available_modules", available_modules, f);
  f->dump_unsigned("mgr_features", mgr_features);
}

std::list<MgrMap::StandbyInfo> MgrMap::StandbyInfo::generate_test_instances()
{
  std::list<StandbyInfo> ls;
  ls.push_back(StandbyInfo(1, "a", {}, 0));
  ls.push_back(StandbyInfo(2, "b", {}, 0));
  ls.push_back(StandbyInfo(3, "c", {}, 0));
  return ls;
}

// 检查单台候补的模块清单，为监视器逐台核对提供名称匹配。
bool MgrMap::StandbyInfo::have_module(const std::string &module_name) const
{
  // 找到首个同名模块即停止，不因该模块自检失败而跳过。
  auto it = std::find_if(available_modules.begin(),
      available_modules.end(),
      [module_name](const ModuleInfo &m) -> bool {
        return m.name == module_name;
      });

  // 到达末尾表示整份清单都未报告该名称。
  return it != available_modules.end();
}

// 依赖字段初值构造无主快照，正常版本由监视器推进。
MgrMap::MgrMap() noexcept = default;
// 由成员析构释放快照持有的地址、清单和策略表。
MgrMap::~MgrMap() noexcept = default;

// 监视器向仍自报可用的非主实例单独回复空映射，使旧主识别角色丢失。
MgrMap MgrMap::create_null_mgrmap() {
  // 保留默认的零主实例号和未就绪状态，接收端不会把自己识别为主。
  MgrMap null_map;
  /* Use the largest epoch so it's always bigger than whatever the mgr has. */
  // 最大版本仅用于这次定向回复，不推进监视器的已提交版本。
  null_map.epoch = std::numeric_limits<decltype(epoch)>::max();
  return null_map;
}

// 非强制启用模块前，先核实主备清单都报告了该名称。
bool MgrMap::all_support_module(const std::string& module) {
  // 主清单缺项时立即拒绝，后续按名称查询自检结果要求条目存在。
  if (!have_module(module)) {
    return false;
  }
  // 逐台检查候补，防止切换到未安装该模块的实例。
  for (auto& p : standbys) {
    // 任一候补缺项就足以否定全体支持。
    if (!p.second.have_module(module)) {
	return false;
    }
  }
  // 没有候补时主清单命中即可通过，能否运行还要另查。
  return true;
}

// 按名称检查主清单中的模块是否存在。
bool MgrMap::have_module(const std::string &module_name) const
{
  // 逐条查找主实例报告的模块，不合并候补清单。
  for (const auto &i : available_modules) {
    // 记录存在即命中，即使其可运行标志为假。
    if (i.name == module_name) {
      return true;
    }
  }

  // 遍历完仍未命中，主清单没有该模块。
  return false;
}

// 查找主清单中的完整记录，供调用方读取自检结果和选项。
const MgrMap::ModuleInfo *MgrMap::get_module_info(const std::string &module_name) const {
  for (const auto &i : available_modules) {
    // 命中时借用向量中的元素，替换清单后不能继续持有该指针。
    if (i.name == module_name) {
      return &i;
    }
  }
  // 未命中用空指针表示，不构造带默认自检结果的记录。
  return nullptr;
}

// 对已确认存在的模块读取主实例自检结论，供启用命令决定是否拒绝。
bool MgrMap::can_run_module(const std::string &module_name, std::string *error) const
{
  // 只采用主实例的结果，候补的同名记录不能代替它。
  for (const auto &i : available_modules) {
    // 命中后无论自检是否成功都写回原因，调用方必须提供有效指针。
    if (i.name == module_name) {
      *error = i.error_string;
      // 返回假表示模块存在但当前主实例无法运行它。
      return i.can_run;
    }
  }

  // 未找到名称说明调用方未满足存在性前提，异常中保留请求的模块名。
  std::ostringstream oss;
  oss << "Module '" << module_name << "' does not exist";
  // 以逻辑异常区分缺项与正常的自检失败。
  throw std::logic_error(oss.str());
}

// 将整张映射追加到缓冲区，提案采用仲裁组特性，订阅消息采用连接特性。
void MgrMap::encode(ceph::buffer::list& bl, uint64_t features) const
{
  // 缺少 Nautilus 服务端特性时走旧布局，接收方只需能读单个旧式地址。
  if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
    // 第五版仍保留第一版可读的前缀，映射版本号作为载荷另写。
    ENCODE_START(5, 1, bl);
    encode(epoch, bl);
    // 从地址向量取旧协议地址，不能把多地址布局直接发给旧读端。
    encode(active_addrs.legacy_addr(), bl, features);
    // 分别传递主实例身份和就绪状态，已选主时服务仍可能在启动。
    encode(active_gid, bl);
    encode(available, bl);
    encode(active_name, bl);
    // 候补表与显式启用集合按旧读端期望的顺序写入。
    encode(standbys, bl);
    encode(modules, bl);

    // Pre-version 4 std::string std::list of available modules
    // (replaced by direct encode of ModuleInfo below)
    std::set<std::string> old_available_modules;
    // 从主清单提取名称，供无法解析完整模块信息的读端查询。
    for (const auto &i : available_modules) {
	old_available_modules.insert(i.name);
    }
    // 旧格式保留名称集合占位，即使随后还会写出完整清单。
    encode(old_available_modules, bl);

    // 第五版记录最后写入服务地址和详细模块清单。
    encode(services, bl);
    encode(available_modules, bl);
    ENCODE_FINISH(bl);
    // 旧布局到此结束，不能再追加第二份新格式映射。
    return;
  }
  // 新布局写第十四版，要求读端至少理解第六版的地址和模块布局。
  ENCODE_START(14, 6, bl);
  // 先写订阅所用的映射版本，再按连接特性编码主实例地址向量。
  encode(epoch, bl);
  encode(active_addrs, bl, features);
  // 主实例号用于判定角色，就绪位用于决定是否可以连接。
  encode(active_gid, bl);
  encode(available, bl);
  encode(active_name, bl);
  // 记录候补和显式启用策略，新布局省去主清单的旧版名称集合。
  encode(standbys, bl);
  encode(modules, bl);
  // 模块服务 URI 和主实例的详细模块能力分别传递。
  encode(services, bl);
  encode(available_modules, bl);
  // 记录主角色变更时间，供接收方判断当前状态持续了多久。
  encode(active_change, bl);
  // 保留各发行版的常驻策略，由读取方选择适用版本。
  encode(always_on_modules, bl);
  // 主实例的能力位与本次序列化使用的连接特性分开编码。
  encode(active_mgr_features, bl);
  // 带上封禁旧主对应的 OSDMap 版本，供新主初始化时等待。
  encode(last_failure_osd_epoch, bl);
  // 把多重映射拆为两个按下标配对的数组，保留同名客户端的多个地址组。
  std::vector<std::string> clients_names;
  std::vector<entity_addrvec_t> clients_addrs;
  // 在同一次遍历中追加名称和地址，防止两列顺序错位。
  for (const auto& i : clients) {
    clients_names.push_back(i.first);
    clients_addrs.push_back(i.second);
  }
  // The address vector needs to be encoded first to produce a
  // backwards compatible messsage for older monitors.
  // 第十一版只认识地址列，必须先按协商特性写出它。
  encode(clients_addrs, bl, features);
  // 第十二版追加同序名称列，读端按位置恢复客户端归属。
  encode(clients_names, bl, features);
  // 依次追加映射控制位和强制停用集合，供选主与模块启动分别使用。
  encode(flags, bl);
  encode(force_disabled_modules, bl);
  // 回填快照的载荷长度，编码完成本身不代表提案已提交或消息已送达。
  ENCODE_FINISH(bl);
  return;
}

// 按记录中的结构版本原地恢复整张映射，订阅进度使用载荷中的 epoch。
void MgrMap::decode(ceph::buffer::list::const_iterator& p)
{
  // 先校验兼容版本和数据边界，不能用映射的发布次数推断格式。
  DECODE_START(14, p);
  // 恢复发布版本，地址向量的解码器也能接收旧布局的单地址。
  decode(epoch, p);
  decode(active_addrs, p);
  // 先恢复主实例身份和就绪位，再按候补记录各自的版本解码候补表。
  decode(active_gid, p);
  decode(available, p);
  decode(active_name, p);
  decode(standbys, p);
  // 第二版开始才有显式启用集合以及主实例报告的模块信息。
  if (struct_v >= 2) {
    decode(modules, p);

    // 第二至第五版均占有名称集合字段，必须读过它才能对齐后续字段。
    if (struct_v < 6) {
	// Reconstitute ModuleInfos from names
	std::set<std::string> module_name_list;
	decode(module_name_list, p);
	// Only need to unpack this field if we won't have the full
	// MgrMap::ModuleInfo structures added in v4
	// 只有第二、三版缺少完整清单，需要从旧名称逐条补建。
	if (struct_v < 4) {
	  for (const auto &i : module_name_list) {
	    // 旧名称未携带自检结果，补建条目沿用默认可运行标志。
	    MgrMap::ModuleInfo info;
	    info.name = i;
	    // 向当前清单追加补建条目，这条兼容路径没有预先清空向量。
	    available_modules.push_back(std::move(info));
	  }
	}
    }
  }
  // 第三版起可恢复运行模块对外通告的服务 URI。
  if (struct_v >= 3) {
    decode(services, p);
  }
  // 第四版起使用详细清单，保留各模块的自检结论和配置定义。
  if (struct_v >= 4) {
    decode(available_modules, p);
  }
  // 第七版起记录主角色变更时间。
  if (struct_v >= 7) {
    decode(active_change, p);
  } else {
    // 旧格式没有时间戳，显式清零以免沿用上一张映射的时间。
    active_change = {};
  }
  // 第八版起恢复按发行版索引的常驻策略。
  if (struct_v >= 8) {
    decode(always_on_modules, p);
  }
  // 第九版起可读取主实例声明的管理器特性。
  if (struct_v >= 9) {
    decode(active_mgr_features, p);
  }
  // 第十版起带有封禁旧主的 OSDMap 版本，供新主等待。
  if (struct_v >= 10) {
    decode(last_failure_osd_epoch, p);
  }
  // 第十一版起传递主实例使用的客户端地址，用于故障切换时封禁。
  if (struct_v >= 11) {
    std::vector<entity_addrvec_t> clients_addrs;
    // 先读完地址列，再替换快照中的客户端集合。
    decode(clients_addrs, p);
    // 重建前丢弃旧条目，后续校验失败也不会自动恢复它们。
    clients.clear();
    // 第十二版起有配对的名称列，允许不同地址组使用相同名称。
    if (struct_v >= 12) {
	std::vector<std::string> clients_names;
	decode(clients_names, p);
	// 两列长度不同就无法逐项配对，不能截断后继续接受这张映射。
	if (clients_names.size() != clients_addrs.size()) {
	  // 向调用方抛出格式异常，此时对象已有部分字段被改写。
	  throw ceph::buffer::malformed_input(
	    "clients_names.size() != clients_addrs.size()");
	}
	// 从两列首元素开始同步推进，长度已校验相等。
	auto cn = clients_names.begin();
	auto ca = clients_addrs.begin();
	for(; cn != clients_names.end(); ++cn, ++ca) {
	  // 逐对插入多重映射，保留同名客户端的所有地址组。
	  clients.emplace(*cn, *ca);
	}
    } else {
	// 第十一版没有名称列，仍逐组保留可供封禁的地址。
	for (const auto& i : clients_addrs) {
	  // 用空名称表示归属未知，不能因为名称相同而覆盖前一组地址。
	  clients.emplace("", i);
	}
    }
  }
  // 第十三版起可恢复禁止选主等映射级控制位。
  if (struct_v >= 13) {
    decode(flags, p);
  }

  // 第十四版起单独恢复强制停用名单，常驻策略表本身保持原样。
  if (struct_v >= 14) {
    decode(force_disabled_modules, p);
  }

  // 检查读入位置并跳过兼容的新字段，使迭代器停在本张映射之后。
  DECODE_FINISH(p);
}

void MgrMap::dump(ceph::Formatter *f) const
{
  f->dump_int("epoch", epoch);
  f->dump_int("flags", flags);
  f->dump_int("active_gid", get_active_gid());
  f->dump_string("active_name", get_active_name());
  f->dump_object("active_addrs", active_addrs);
  f->dump_stream("active_addr") << active_addrs.get_legacy_str();
  f->dump_stream("active_change") << active_change;
  f->dump_unsigned("active_mgr_features", active_mgr_features);
  f->dump_bool("available", available);
  f->open_array_section("standbys");
  for (const auto &i : standbys) {
    f->open_object_section("standby");
    f->dump_int("gid", i.second.gid);
    f->dump_string("name", i.second.name);
    f->dump_unsigned("mgr_features", i.second.mgr_features);
    f->open_array_section("available_modules");
    for (const auto& j : i.second.available_modules) {
      j.dump(f);
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
  f->open_array_section("modules");
  for (auto& i : modules) {
    f->dump_string("module", i);
  }
  f->close_section();
  f->open_array_section("available_modules");
  for (const auto& j : available_modules) {
    j.dump(f);
  }
  f->close_section();

  f->open_object_section("services");
  for (const auto &i : services) {
    f->dump_string(i.first.c_str(), i.second);
  }
  f->close_section();

  f->open_object_section("always_on_modules");
  for (auto& v : always_on_modules) {
    f->open_array_section(ceph_release_name(v.first));
    for (auto& m : v.second) {
      f->dump_string("module", m);
    }
    f->close_section();
  }
  f->close_section(); // always_on_modules

  f->open_object_section("force_disabled_modules");
  for (auto& m : force_disabled_modules) {
      f->dump_string("module", m);
    }
  f->close_section();

  f->dump_int("last_failure_osd_epoch", last_failure_osd_epoch);
  f->open_array_section("active_clients");
  for (const auto& i : clients) {
    f->open_object_section("client");
    f->dump_string("name", i.first);
    i.second.dump(f);
    f->close_section();
  }
  f->close_section(); // active_clients
}

std::list<MgrMap> MgrMap::generate_test_instances()
{
  std::list<MgrMap> l;
  l.emplace_back();
  return l;
}

void MgrMap::print_summary(ceph::Formatter *f, std::ostream *ss) const
{
  // One or the other, not both
  ceph_assert((ss != nullptr) != (f != nullptr));
  if (f) {
    f->dump_bool("available", available);
    f->dump_string("active_name", get_active_name());
    f->dump_stream("active_since") << active_change;
    f->dump_int("num_standbys", standbys.size());
    f->open_array_section("standbys");
    for (const auto &i : standbys) {
     f->dump_string("name", i.second.name);
    }
    f->close_section();
    f->open_array_section("modules");
    for (auto& i : modules) {
	f->dump_string("module", i);
    }
    f->close_section();
    f->open_object_section("services");
    for (const auto &i : services) {
	f->dump_string(i.first.c_str(), i.second);
    }
    f->close_section();
  } else {
    utime_t now = ceph_clock_now();
    if (get_active_gid() != 0) {
	*ss << get_active_name();
      if (!available) {
        // If the daemon hasn't gone active yet, indicate that.
        *ss << "(active, starting";
      } else {
        *ss << "(active";
      }
	if (active_change) {
	  *ss << ", since " << utimespan_str(now - active_change);
	}
	*ss << ")";
    } else {
	*ss << "no daemons active";
	if (active_change) {
	  *ss << " (since " << utimespan_str(now - active_change) << ")";
	}
    }
    if (standbys.size()) {
	*ss << ", standbys: ";
	bool first = true;
	for (const auto &i : standbys) {
	  if (!first) {
	    *ss << ", ";
	  }
	  *ss << i.second.name;
	  first = false;
	}
    }
  }
}

std::ostream& operator<<(std::ostream& out, const MgrMap& m) {
  std::ostringstream ss;
  m.print_summary(nullptr, &ss);
  return out << ss.str();
}

std::ostream& operator<<(std::ostream& out, const std::vector<MgrMap::ModuleInfo>& mi) {
  for (const auto &i : mi) {
    out << i.name << " ";
  }
  return out;
}
