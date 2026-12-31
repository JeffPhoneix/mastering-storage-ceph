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

#include <filesystem>
#include "common/ceph_argparse.h"
#include "common/common_init.h"
#include "common/config.h"
#include "common/config_obs.h"
#include "include/str_list.h"
#include "include/stringify.h"
#include "osd/osd_types.h"
#include "common/errno.h"
#include "common/Formatter.h"
#include "common/hostname.h"
#include "common/dout.h"

#include <fmt/core.h>

#include <iomanip> // for std::quoted
#include <sstream>

/* Don't use standard Ceph logging in this file.
 * We can't use logging until it's initialized, and a lot of the necessary
 * initialization happens here.
 */
#undef dout
#undef pdout
#undef derr
#undef generic_dout

// set set_mon_vals()
#define dout_subsys ceph_subsys_monc

namespace fs = std::filesystem;

using std::cerr;
using std::cout;
using std::map;
using std::less;
using std::list;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::string;
using std::string_view;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;

// 启动时按候选顺序查找配置，平台专用位置追加在通用路径之后。
const char *CEPH_CONF_FILE_DEFAULT = "$data_dir/config,/etc/ceph/$cluster.conf,$home/.ceph/$cluster.conf,$cluster.conf"
#if defined(__FreeBSD__)
    ",/usr/local/etc/ceph/$cluster.conf"
#elif defined(_WIN32)
    ",$programdata/ceph/$cluster.conf"
#endif
    ;

#define _STR(x) #x
#define STRINGIFY(x) _STR(x)

// Populate list of legacy_values according to the OPTION() definitions
// Note that this is just setting up our map of name->member ptr.  The
// default values etc will get loaded in along with new-style data,
// as all loads write to both the values map, and the legacy
// members if present.
// 用与字段声明相同的选项清单建立映射，后续按名称定位具体成员。
const std::map<std::string_view, md_config_t::member_ptr_t> md_config_t::legacy_values = {
#define OPTION(name, type) \
  {STRINGIFY(name), &ConfigValues::name},
#define SAFE_OPTION(name, type) OPTION(name, type)
#include "options/legacy_config_opts.h"
#undef OPTION
#undef SAFE_OPTION
};

// 把来源编号转换为文本标签，优先级仍由枚举值决定。
const char *ceph_conf_level_name(int level)
{
  switch (level) {
  case CONF_DEFAULT: return "default";   // built-in default
  case CONF_MON: return "mon";           // monitor config database
  case CONF_ENV: return "env";           // process environment (CEPH_ARGS)
  case CONF_FILE: return "file";         // ceph.conf file
  case CONF_CMDLINE: return "cmdline";   // process command line args
  case CONF_OVERRIDE: return "override"; // injectargs or 'config set' at runtime
  case CONF_FINAL: return "final";
  // 未知来源也返回静态占位串，调用方无需释放。
  default: return "???";
  }
}

// 从候选列表中选出首个能只读打开的文件，供密钥环等调用者再加载。
int ceph_resolve_file_search(const std::string& filename_list,
			     std::string& result)
{
  list<string> ls;
  // 分号和逗号都可分隔候选项，查找保留输入顺序。
  get_str_list(filename_list, ";,", ls);

  // 空列表没有系统调用错误可用，默认报告未找到。
  int ret = -ENOENT;
  list<string>::iterator iter;
  // 一次只探测一个路径，成功后不再访问靠后的候选。
  for (iter = ls.begin(); iter != ls.end(); ++iter) {
    // 只读打开用于探测，并限制描述符跨程序执行继承。
    int fd = ::open(iter->c_str(), O_RDONLY|O_CLOEXEC);
    // 打开失败不终止搜索，先保存本次错误再试下一项。
    if (fd < 0) {
      ret = -errno;
      continue;
    }
    // 探测描述符在此关闭，后续按文件名加载仍可能失败。
    close(fd);
    // 仅在探测成功时改写输出，调用方拿不到已打开的描述符。
    result = *iter;
    return 0;
  }

  // 全部失败时返回最后一次打开错误，先前错误已被覆盖。
  return ret;
}

// 把类型化选项转为外部字符串，同时区分缺失和合法空串。
static int conf_stringify(const Option::value_t& v, string *out)
{
  // 空变体表示没有配置值，失败时保留输出原内容。
  if (v == Option::value_t{}) {
    return -ENOENT;
  }
  // 命中后按选项类型统一转换，编码和查询沿用同一文本表示。
  *out = Option::to_str(v);
  return 0;
}

// 建立配置定义索引，校验默认值并为旧接口初始化字段。
md_config_t::md_config_t(ConfigValues& values,
			 const ConfigTracker& tracker,
			 bool is_daemon)
  : is_daemon(is_daemon)
{
  // Load the compile-time list of Option into
  // a map so that we can resolve keys quickly.
  // 遍历全局定义，索引借用这些长期存活的选项对象。
  for (const auto &i : ceph_options) {
    // 重名会使同一个键对应两种定义，构造阶段直接终止。
    if (schema.count(i.name)) {
      // We may be instantiated pre-logging so send 
      std::cerr << "Duplicate config key in schema: '" << i.name << "'"
                << std::endl;
      ceph_abort();
    }
    // 保存名称视图和定义引用，避免每个上下文复制整套选项。
    schema.emplace(i.name, i);
  }

  // Define the debug_* options as well.
  // 按日志子系统总数提前留出动态定义的存储空间。
  subsys_options.reserve(values.subsys.get_num());
  // 每个子系统占一个下标，后续刷新会用相同下标写回阈值。
  for (unsigned i = 0; i < values.subsys.get_num(); ++i) {
    // 用子系统名称生成可按普通字符串选项解析的调试键。
    subsys_options.emplace_back(
      fmt::format("debug_{}", values.subsys.get_name(i)), Option::TYPE_STR, Option::LEVEL_ADVANCED);
    Option& opt = subsys_options.back();
    // 将实际输出级别和内存收集级别组合成默认字符串。
    opt.set_default(fmt::format("{}/{}", values.subsys.get_log_level(i), values.subsys.get_gather_level(i)));
    opt.set_description(fmt::format("Debug level for {}", values.subsys.get_name(i)).c_str());
    // 允许线程启动后直接调整这些日志选项。
    opt.set_flag(Option::FLAG_RUNTIME);
    opt.set_long_description("The value takes the form 'N' or 'N/M' where N and M are values between 0 and 99.  N is the debug level to log (all values below this are included), and M is the level to gather and buffer in memory.  In the event of a crash, the most recent items <= M are dumped to the log file.");
    // 将动态选项关联到具体子系统，刷新时据此选择日志分支。
    opt.set_subsys(i);
    // 在写入分层表前校验级别，并处理只提供一个数字的写法。
    opt.set_validator([](std::string *value, std::string *error_message) {
	int m, n;
	// 转换次数决定是否给出了独立收集级别，未要求耗尽整个字符串。
	int r = sscanf(value->c_str(), "%d/%d", &m, &n);
	if (r >= 1) {
	  // 输出级别超出闭区间时拒绝写入。
	  if (m < 0 || m > 99) {
	    *error_message = "value must be in range [0, 99]";
	    return -ERANGE;
	  }
	  // 只有读到第二个整数时才单独检查收集级别。
	  if (r == 2) {
	    // 两个阈值各自受限，这里没有要求它们按大小排序。
	    if (n < 0 || n > 99) {
	      *error_message = "value must be in range [0, 99]";
	      return -ERANGE;
	    }
	  } else {
	    // normalize to M/N
	    // 只读出一个整数时将两级设为相同值，并改写为双数字形式。
	    n = m;
	    *value = fmt::format("{}/{}", m, n);
	  }
	} else {
	  // 连首个整数都无法解析时报告格式错误。
	  *error_message = "value must take the form N or N/M, where N and M are integers";
	  return -EINVAL;
	}
	return 0;
      });
  }
  // 等动态定义全部构造完再向索引登记引用，避免扩容后地址失效。
  for (auto& opt : subsys_options) {
    schema.emplace(opt.name, opt);
  }

  // 全部定义到齐后才能判断跨选项引用是否缺失。
  validate_schema();

  // Validate default values from the schema
  // 逐项检查字符串默认值，验证器可能会规范化原始文本。
  for (const auto &i : schema) {
    const Option &opt = i.second;
    // 这里仅对字符串运行预校验，其他类型不进入这段逻辑。
    if (opt.type == Option::TYPE_STR) {
      bool has_daemon_default = (opt.daemon_value != Option::value_t{});
      Option::value_t default_val;
      // 守护进程也只有在提供专用值时才偏离普通默认值。
      if (is_daemon && has_daemon_default) {
	default_val = opt.daemon_value;
      } else {
	default_val = opt.value;
      }
      // We call pre_validate as a sanity check, but also to get any
      // side effect (value modification) from the validator.
      // 在副本上执行可改写文本的校验，保留定义原值供比较。
      auto* def_str = std::get_if<std::string>(&default_val);
      std::string val = *def_str;
      std::string err;
      // 内置默认值无效属于定义错误，不能跳过并继续构造。
      if (opt.pre_validate(&val, &err) != 0) {
        std::cerr << "Default value " << opt.name << "=" << *def_str << " is "
                     "invalid: " << err << std::endl;

        // This is the compiled-in default that is failing its own option's
        // validation, so this is super-invalid and should never make it
        // past a pull request: crash out.
        ceph_abort();
      }
      // 只有规范化改变了内容，才需要另存一个显式默认层。
      if (val != *def_str) {
	// if the validator normalizes the string into a different form than
	// what was compiled in, use that.
	// 把转换结果送入统一写入路径，后续高优先级来源仍可覆盖。
	set_val_default(values, tracker, opt.name, val);
      }
    }
  }

  // Copy out values (defaults) into any legacy (C struct member) fields
  // 所有默认层就绪后统一展开旧成员引用的其他选项。
  update_legacy_vals(values);
}

// 定义容器与编码缓存随成员析构释放，构造时传入的值表仍由外部持有。
md_config_t::~md_config_t()
{
}

/**
 * Sanity check schema.  Assert out on failures, to ensure any bad changes
 * cannot possibly pass any testing and make it into a release.
 */
// 在读用户配置前检查定义之间的引用及旧字段覆盖范围。
void md_config_t::validate_schema()
{
  // 每个定义可声明多个关联键，逐一检查目标是否存在。
  for (const auto &i : schema) {
    const auto &opt = i.second;
    for (const auto &see_also_key : opt.see_also) {
      // 关联名无法解析说明定义不完整，直接中止构造。
      if (schema.count(see_also_key) == 0) {
        std::cerr << "Non-existent see-also key '" << see_also_key
                  << "' on option '" << opt.name << "'" << std::endl;
        ceph_abort();
      }
    }
  }

  // 反向遍历旧成员映射，确保稍后的按名取值都有对应定义。
  for (const auto &i : legacy_values) {
    // 缺失任一旧字段就不能安全执行整表同步。
    if (schema.count(i.first) == 0) {
      std::cerr << "Schema is missing legacy field '" << i.first << "'"
                << std::endl;
      ceph_abort();
    }
  }
}

// 精确查找已登记的名称，调用方负责需要的键名规范化。
const Option *md_config_t::find_option(const std::string_view name) const
{
  auto p = schema.find(name);
  // 命中时借出原始定义，调用方不拥有该指针。
  if (p != schema.end()) {
    return &p->second;
  }
  // 未声明的键没有可供解析的类型信息。
  return nullptr;
}

// 将程序提供的默认值作为最低来源写入，保留其他来源。
void md_config_t::set_val_default(ConfigValues& values,
				  const ConfigTracker& tracker,
				  const string_view name, const std::string& val)
{
  // 内部调用必须给出实际存在的定义名。
  const Option *o = find_option(name);
  ceph_assert(o);
  string err;
  // 与外部配置共用类型解析和运行期限制，仅写入层级不同。
  int r = _set_val(values, tracker, val, *o, CONF_DEFAULT, &err);
  // 三种非负写入结果都可接受，校验失败则触发断言。
  ceph_assert(r >= 0);
}

// 用监视器的完整配置表更新本地来源，同时保留未采纳项供上报。
int md_config_t::set_mon_vals(CephContext *cct,
    ConfigValues& values,
    const ConfigTracker& tracker,
    const map<string,string,less<>>& kv,
    config_callback config_cb)
{
  // 被忽略的值只描述本轮下发内容，不沿用上轮清单。
  ignored_mon_values.clear();

  if (!config_cb) {
    ldout(cct, 4) << __func__ << " no callback set" << dendl;
  }

  // 逐键尝试应用，一个键被拒绝不阻止后续键更新。
  for (auto& i : kv) {
    // 代理持锁进入此路径，可选的逐项回调先于定义查询执行。
    if (config_cb) {
      // 返回真表示回调已接管该项，本轮不再写入普通配置表。
      if (config_cb(i.first, i.second)) {
	ldout(cct, 4) << __func__ << " callback consumed " << i.first << dendl;
	continue;
      }
      ldout(cct, 4) << __func__ << " callback ignored " << i.first << dendl;
    }
    // 未被接管的键必须在本进程定义表中存在才能解析。
    const Option *o = find_option(i.first);
    // 未识别的键直接跳过，也不列入已知但被忽略的选项。
    if (!o) {
      ldout(cct,10) << __func__ << " " << i.first << " = " << i.second
		    << " (unrecognized option)" << dendl;
      continue;
    }
    // 禁止监视器修改的键保存原始文本，不替换本地值。
    if (o->has_flag(Option::FLAG_NO_MON_UPDATE)) {
      ignored_mon_values.emplace(i);
      continue;
    }
    std::string err;
    // 写入监视器层，即使被文件或命令行遮盖也可保存供以后回退。
    int r = _set_val(values, tracker, i.second, *o, CONF_MON, &err);
    // 校验或运行期检查失败时保留原来的层值，并记下拒绝的输入。
    if (r < 0) {
      ldout(cct, 4) << __func__ << " failed to set " << i.first << " = "
		    << i.second << ": " << err << dendl;
      ignored_mon_values.emplace(i);
    // 重复写和低层被遮盖都不要求刷新当前消费者。
    } else if (r == ConfigValues::SET_NO_CHANGE ||
	       r == ConfigValues::SET_NO_EFFECT) {
      ldout(cct,20) << __func__ << " " << i.first << " = " << i.second
		    << " (no change)" << dendl;
    // 最高来源有变化时，统一写入路径已完成单项刷新。
    } else if (r == ConfigValues::SET_HAVE_EFFECT) {
      ldout(cct,10) << __func__ << " " << i.first << " = " << i.second << dendl;
    } else {
      // 非负结果只允许分层表定义的三种状态。
      ceph_abort();
    }
  }
  // 再扫描已有来源，撤销新表中不再下发的监视器键。
  values.for_each([&] (auto name, auto configs) {
    // 每轮检查一个键的来源表副本，实际删除发生在原值表。
    auto config = configs.find(CONF_MON);
    // 没有监视器来源的键不受本轮撤销影响。
    if (config == configs.end()) {
      return;
    }
    // 只检查新表是否含键，因此本轮被拒绝的同名输入也会保留旧层。
    if (kv.find(name) != kv.end()) {
      return;
    }
    ldout(cct,10) << __func__ << " " << name
		  << " cleared (was " << Option::to_str(config->second) << ")"
		  << dendl;
    // 仅移除监视器来源，文件和本地覆盖层仍在。
    values.rm_val(name, CONF_MON);
    // if this is a debug option, it needs to propagate to teh subsys;
    // this isn't covered by update_legacy_vals() below.  similarly,
    // we want to trigger a config notification for these items.
    // 用已有键重新定位定义，按删除后的优先级刷新。
    const Option *o = find_option(name);
    // 此处即使有更高层遮盖也会刷新，普通键仍可能产生通知。
    _refresh(values, *o);
  });
  // 被忽略项也属于上报内容，整批结束后让旧编码失效。
  values_bl.clear();
  // 重新展开依赖其他配置的旧字段，纳入本轮新增和撤销的结果。
  update_legacy_vals(values);
  // 单项被忽略不会变成整批错误，调用者仍可继续交付变更。
  return 0;
}

// 启动阶段按候选路径读配置，只采用首个解析成功的文件。
int md_config_t::parse_config_files(ConfigValues& values,
				    const ConfigTracker& tracker,
				    const char *conf_files_str,
				    std::ostream *warnings,
				    int flags)
{
  // 进入运行期后不再允许通过整份文件重新装载配置。
  if (safe_to_start_threads)
    return -ENOSYS;

  // 未显式指定路径且集群名为空时，先给默认路径展开提供集群名。
  if (values.cluster.empty() && !conf_files_str) {
    values.cluster = get_cluster_name(nullptr);
  }
  // open new conf
  // 按展开后的候选顺序逐个尝试，每轮使用独立的文件缓冲。
  for (auto& fn : get_conffile_paths(values, conf_files_str, warnings, flags)) {
    bufferlist bl;
    std::string error;
    // 文件读取失败会继续搜索，当前错误暂存供全部失败时查询。
    if (bl.read_file(fn.c_str(), &error)) {
      parse_error = error;
      continue;
    }
    ostringstream oss;
    // 在局部缓冲仍存活时按实际字节长度解析，不依赖末尾空字符。
    int ret = parse_buffer(values, tracker, bl.c_str(), bl.length(), &oss);
    // 解析成功就清除之前的候选错误，记录路径并停止搜索。
    if (ret == 0) {
      parse_error.clear();
      conf_path = fn;
      break;
    }
    // 保留语法解析产生的说明，供上层报告具体失败原因。
    parse_error = oss.str();
    // 只有未找到才允许继续搜索，文件语法错误直接返回。
    if (ret != -ENOENT) {
      return ret;
    }
  }
  // it must have been all ENOENTs, that's the only way we got here
  // 以保存的路径判断是否选定文件，首次查找无结果时返回未找到。
  if (conf_path.empty()) {
    return -ENOENT;
  }
  // 显式路径可能直到选定后才知道集群名，已有名称不被替换。
  if (values.cluster.empty()) {
    values.cluster = get_cluster_name(conf_path.c_str());
  }
  // 集群名确定后再统一展开引用它的旧配置字段。
  update_legacy_vals(values);
  return 0;
}

// 将文件语法解析和逐项类型校验分开，二者的失败范围不同。
int
md_config_t::parse_buffer(ConfigValues& values,
			  const ConfigTracker& tracker,
			  const char* buf, size_t len,
			  std::ostream* warnings)
{
  // 文件结构无法解析时直接拒绝整份输入，不进入逐项写入。
  if (!cf.parse_buffer(string_view{buf, len}, warnings)) {
    return -EINVAL;
  }
  // 先固定本实体适用的节顺序，所有选项按相同优先级查找。
  const auto my_sections = get_my_sections(values);
  // 从已知定义出发查文件，未声明的文件键不会写入分层表。
  for (const auto &i : schema) {
    const auto &opt = i.second;
    std::string val;
    // 找不到适用值时保留其他来源，不创建空字符串覆盖值。
    if (_get_val_from_conf_file(my_sections, opt.name, val)) {
      continue;
    }
    std::string error_message;
    // 单键写入失败只产生可选警告，继续尝试下一定义。
    if (_set_val(values, tracker, val, opt, CONF_FILE, &error_message) < 0) {
      // 调用方未提供警告流时仍然跳过该无效值。
      if (warnings != nullptr) {
        *warnings << "parse error setting " << std::quoted(opt.name)
                  << " to " << std::quoted(val);
        if (!error_message.empty()) {
          *warnings << " (" << error_message << ")";
        }
        *warnings << '\n';
      }
    }
  }
  // 检查旧式守护进程节名，提示不改变本次解析结果。
  cf.check_old_style_section_names({"mds", "mon", "osd"}, cerr);
  return 0;
}

// 按调用参数、环境变量、内置列表的顺序选择并展开候选路径。
std::list<std::string>
md_config_t::get_conffile_paths(const ConfigValues& values,
				const char *conf_files_str,
				std::ostream *warnings,
				int flags) const
{
  // 只有空指针才向环境回退，显式空字符串也算已提供列表。
  if (!conf_files_str) {
    const char *c = getenv("CEPH_CONF");
    // 环境变量存在时直接使用，禁用默认路径的标志不排除它。
    if (c) {
      conf_files_str = c;
    } else {
      // 两种显式来源都缺失且禁用默认搜索时返回空列表。
      if (flags & CINIT_FLAG_NO_DEFAULT_CONFIG_FILE)
	return {};
      // 使用仍含变量的默认候选串，下一阶段再按进程身份展开。
      conf_files_str = CEPH_CONF_FILE_DEFAULT;
    }
  }

  std::list<std::string> paths;
  // 先拆分候选，再分别替换路径中的配置变量。
  get_str_list(conf_files_str, ";,", paths);
  // 删除无效候选时用返回的后继继续，保留时才手动前移。
  for (auto i = paths.begin(); i != paths.end(); ) {
    string& path = *i;
    // 未指定数据目录选项时无法解析这类候选，直接从列表移除。
    if (path.find("$data_dir") != path.npos &&
	data_dir_option.empty()) {
      // useless $data_dir item, skip
      i = paths.erase(i);
    } else {
      // 用当前已有的实体和集群信息展开，不能依赖尚未读取的文件。
      early_expand_meta(values, path, warnings);
      ++i;
    }
  }
  return paths;
}

// 从最终路径的文件名推导集群名，缺省名称为 ceph。
std::string md_config_t::get_cluster_name(const char* conffile)
{
  if (conffile) {
    // If cluster name is not set yet, use the prefix of the
    // basename of configuration file as cluster name.
    // 只剥掉最后的 .conf 扩展名，目录部分不参与集群命名。
    if (fs::path path{conffile}; path.extension() == ".conf") {
      return path.stem().string();
    } else {
      // If the configuration file does not follow $cluster.conf
      // convention, we do the last try and assign the cluster to
      // 'ceph'.
      // 其他后缀的显式路径仍使用默认集群名。
      return "ceph";
    }
  } else {
    // set the cluster name to 'ceph' when configuration file is not specified.
    // 尚无文件路径时为默认候选中的集群变量提供起始值。
    return "ceph";
  }
}

// 启动时把专用环境变量和参数串合并进同一份配置。
void md_config_t::parse_env(unsigned entity_type,
			    ConfigValues& values,
			    const ConfigTracker& tracker,
			    const char *args_var)
{
  // 线程启动标志置位后静默跳过，调用方没有错误码可检查。
  if (safe_to_start_threads)
    return;
  // 空指针恢复默认参数变量名，专用环境键不受此参数影响。
  if (!args_var) {
    args_var = "CEPH_ARGS";
  }
  // 单独给出的密钥环路径先写到环境层。
  if (auto s = getenv("CEPH_KEYRING"); s) {
    string err;
    // 这里不传播单项错误，后续环境项仍会解析。
    _set_val(values, tracker, s, *find_option("keyring"), CONF_ENV, &err);
  }
  // 一个库目录可同时为三类动态加载路径提供环境值。
  if (auto dir = getenv("CEPH_LIB"); dir) {
    // 依次设置纠删码、插件和对象类目录，各自保留独立的来源记录。
    for (auto name : { "erasure_code_dir", "plugin_dir", "osd_class_dir" }) {
    std::string err;
      const Option *o = find_option(name);
      // 这三个键由程序指定，缺少定义属于内部错误。
      ceph_assert(o);
      // 在环境层更新当前目录，不覆盖更高层的路径。
      _set_val(values, tracker, dir, *o, CONF_ENV, &err);
    }
  }

  // 仅当进程提供临时目录时才修改对应配置。
  if (auto s = getenv("TMPDIR"); s) {
    string err;
    _set_val(values, tracker, s, *find_option("tmp_dir"), CONF_ENV, &err);
  }

  // Apply pod memory limits:
  //
  // There are two types of resource requests: `limits` and `requests`.
  //
  // - Requests: Used by the K8s scheduler to determine on which nodes to
  //   schedule the pods. This helps spread the pods to different nodes. This
  //   value should be conservative in order to make sure all the pods are
  //   schedulable. This corresponds to POD_MEMORY_REQUEST (set by the Rook
  //   CRD) and is the target memory utilization we try to maintain for daemons
  //   that respect it.
  //
  //   If POD_MEMORY_REQUEST is present, we use it as the target.
  //
  // - Limits: At runtime, the container runtime (and Linux) will use the
  //   limits to see if the pod is using too many resources. In that case, the
  //   pod will be killed/restarted automatically if the pod goes over the limit.
  //   This should be higher than what is specified for requests (potentially
  //   much higher). This corresponds to the cgroup memory limit that will
  //   trigger the Linux OOM killer.
  //
  //   If POD_MEMORY_LIMIT is present, we use it as the /default/ value for
  //   the target, which means it will only apply if the *_memory_target option
  //   isn't set via some other path (e.g., POD_MEMORY_REQUEST, or the cluster
  //   config, or whatever.)
  //
  // Here are the documented best practices:
  //   https://kubernetes.io/docs/tasks/configure-pod-container/assign-cpu-resource/#motivation-for-cpu-requests-and-limits
  //
  // When the operator creates the CephCluster CR, it will need to generate the
  // desired requests and limits. As long as we are conservative in our choice
  // for requests and generous with the limits we should be in a good place to
  // get started.
  //
  // The support in Rook is already there for applying the limits as seen in
  // these links.
  //
  // Rook docs on the resource requests and limits:
  //   https://rook.io/docs/rook/v1.0/ceph-cluster-crd.html#cluster-wide-resources-configuration-settings
  // Example CR settings:
  //   https://github.com/rook/rook/blob/6d2ef936698593036185aabcb00d1d74f9c7bfc1/cluster/examples/kubernetes/ceph/cluster.yaml#L90
  //
  // 两个内存量均按字节计算，零表示本段没有可用目标。
  uint64_t pod_limit = 0, pod_request = 0;
  if (auto pod_lim = getenv("POD_MEMORY_LIMIT"); pod_lim) {
    string err;
    // 直接读取十进制整数前缀，这里不解析容量单位后缀。
    uint64_t v = atoll(pod_lim);
    // 转换得到零时不据此修改目标。
    if (v) {
      switch (entity_type) {
      // 只有 OSD 使用这里的容器限制推导内存目标。
      case CEPH_ENTITY_TYPE_OSD:
        {
	  // 读取当前生效的比例，允许已有配置改变预留空间。
	  double cgroup_ratio = get_val<double>(
	    values, "osd_memory_target_cgroup_limit_ratio");
	  // 非正比例关闭从限制推算默认目标的分支。
	  if (cgroup_ratio > 0.0) {
	    // 乘积转回整数后保留整字节，后续还用它约束请求值。
	    pod_limit = v * cgroup_ratio;
	    // set osd_memory_target *default* based on cgroup limit, so that
	    // it can be overridden by any explicit settings elsewhere.
	    // 推算结果只占默认层，监视器或文件配置仍可优先。
	    set_val_default(values, tracker,
			    "osd_memory_target", stringify(pod_limit));
	  }
	}
      }
    }
  }
  // 另行读取请求量，即使没有可用限制也可独立生效。
  if (auto pod_req = getenv("POD_MEMORY_REQUEST"); pod_req) {
    if (uint64_t v = atoll(pod_req); v) {
      pod_request = v;
    }
  }
  // 两个目标都非零时才对请求量设上限。
  if (pod_request && pod_limit) {
    // If both LIMIT and REQUEST are set, ensure that we use the
    // min of request and limit*ratio.  This is important
    // because k8s set set LIMIT == REQUEST if only LIMIT is
    // specified, and we want to apply the ratio in that case,
    // even though REQUEST is present.
    // 取请求量和按比例计算的目标中较小者，避免超过预留后的额度。
    pod_request = std::min<uint64_t>(pod_request, pod_limit);
  }
  // 没有非零请求时保留先前选定的默认目标。
  if (pod_request) {
    string err;
    switch (entity_type) {
    case CEPH_ENTITY_TYPE_OSD:
      // OSD 请求量写入环境层，优先级高于刚推算的默认层。
      _set_val(values, tracker, stringify(pod_request),
	       *find_option("osd_memory_target"),
	       CONF_ENV, &err);
      break;
    }
  }

  // 专用变量处理完再解析通用参数串，同层后写可替换前值。
  if (getenv(args_var)) {
    vector<const char *> env_args;
    // 将环境文本拆成参数指针序列，交给启动参数解析器消费。
    env_to_vec(env_args, args_var);
    // 普通选项沿用环境层，此处不向上传递解析错误。
    parse_argv(values, tracker, env_args, CONF_ENV);
  }
}

void md_config_t::show_config(const ConfigValues& values,
			      std::ostream& out) const
{
  _show_config(values, &out, nullptr);
}

void md_config_t::show_config(const ConfigValues& values,
			      Formatter *f) const
{
  _show_config(values, nullptr, f);
}

void md_config_t::config_options(Formatter *f) const
{
  f->open_array_section("options");
  for (const auto& i: schema) {
    f->dump_object("option", i.second);
  }
  f->close_section();
}

void md_config_t::_show_config(const ConfigValues& values,
			       std::ostream *out, Formatter *f) const
{
  if (out) {
    *out << "name = " << values.name << std::endl;
    *out << "cluster = " << values.cluster << std::endl;
  }
  if (f) {
    f->dump_string("name", stringify(values.name));
    f->dump_string("cluster", values.cluster);
  }
  for (const auto& i: schema) {
    const Option &opt = i.second;
    string val;
    conf_stringify(_get_val(values, opt), &val);
    if (out) {
      *out << opt.name << " = " << val << std::endl;
    }
    if (f) {
      f->dump_string(opt.name.c_str(), val);
    }
  }
}

// 消费启动阶段认识的参数，其他参数留给后续组件继续解析。
int md_config_t::parse_argv(ConfigValues& values,
			    const ConfigTracker& tracker,
			    std::vector<const char*>& args, int level)
{
  // 运行期拒绝重新解析启动参数，此时尚未改动参数列表。
  if (safe_to_start_threads) {
    return -ENOSYS;
  }

  // In this function, don't change any parts of the configuration directly.
  // Instead, use set_val to set them. This will allow us to send the proper
  // observer notifications later.
  std::string val;
  // 已匹配的参数由解析助手删除，迭代位置由各分支负责推进。
  for (std::vector<const char*>::iterator i = args.begin(); i != args.end(); ) {
    // 遇到双横线就停止，分隔符本身和后面的参数都保留。
    if (strcmp(*i, "--") == 0) {
      /* Normally we would use ceph_argparse_double_dash. However, in this
       * function we *don't* want to remove the double dash, because later
       * argument parses will still need to see it. */
      break;
    }
    else if (ceph_argparse_flag(args, i, "--show_conf", (char*)NULL)) {
      cerr << cf << std::endl;
      _exit(0);
    }
    else if (ceph_argparse_flag(args, i, "--show_config", (char*)NULL)) {
      do_show_config = true;
    }
    else if (ceph_argparse_witharg(args, i, &val, "--show_config_value", (char*)NULL)) {
      do_show_config_value = val;
    }
    // 禁用监视器加载的开关直接存在值对象中，不参加来源排序。
    else if (ceph_argparse_flag(args, i, "--no-mon-config", (char*)NULL)) {
      values.no_mon_config = true;
    }
    // 允许后出现的正向开关取消先前的禁用标记。
    else if (ceph_argparse_flag(args, i, "--mon-config", (char*)NULL)) {
      values.no_mon_config = false;
    }
    // 前台运行通过覆盖接口关闭后台化，失败按内部错误处理。
    else if (ceph_argparse_flag(args, i, "--foreground", "-f", (char*)NULL)) {
      set_val_or_die(values, tracker, "daemonize", "false");
    }
    else if (ceph_argparse_flag(args, i, "-d", (char*)NULL)) {
      set_val_or_die(values, tracker, "fuse_debug", "true");
      set_val_or_die(values, tracker, "daemonize", "false");
      set_val_or_die(values, tracker, "log_file", "");
      set_val_or_die(values, tracker, "log_to_stderr", "true");
      set_val_or_die(values, tracker, "err_to_stderr", "true");
      set_val_or_die(values, tracker, "log_to_syslog", "false");
    }
    // Some stuff that we wanted to give universal single-character options for
    // Careful: you can burn through the alphabet pretty quickly by adding
    // to this list.
    // 从这里开始的专用别名走覆盖接口，不使用传入的普通来源层。
    else if (ceph_argparse_witharg(args, i, &val, "--monmap", "-M", (char*)NULL)) {
      // 将监视器映射文件位置交给后续引导流程。
      set_val_or_die(values, tracker, "monmap", val.c_str());
    }
    else if (ceph_argparse_witharg(args, i, &val, "--mon_host", "-m", (char*)NULL)) {
      // 将显式监视器地址作为发现集群的入口。
      set_val_or_die(values, tracker, "mon_host", val.c_str());
    }
    else if (ceph_argparse_witharg(args, i, &val, "--bind", (char*)NULL)) {
      // 绑定参数对应配置中的公共地址字段。
      set_val_or_die(values, tracker, "public_addr", val.c_str());
    }
    // 密钥文件参数要在本轮读出内容，不能仅记录文件名。
    else if (ceph_argparse_witharg(args, i, &val, "--keyfile", "-K", (char*)NULL)) {
      bufferlist bl;
      string err;
      int r;
      // 单个短横线表示从标准输入读取，最多取一千零二十四字节。
      if (val == "-") {
	r = bl.read_fd(STDIN_FILENO, 1024);
      } else {
	// 普通路径由缓冲链读入文件并负责文件描述符的收尾。
	r = bl.read_file(val.c_str(), &err);
      }
      // 非负结果允许继续，实际有效字节数取自缓冲链。
      if (r >= 0) {
	// 按长度复制到独立字符串，局部缓冲链随后即可释放。
	string k(bl.c_str(), bl.length());
	// 将内容按以空字符结尾的文本交给密钥选项。
	set_val_or_die(values, tracker, "key", k.c_str());
      } else {
        // 读取失败仅报告错误，本分支不写入新密钥也不结束参数扫描。
        std::cerr << "cannot read keyfile: " << cpp_strerror(r) << std::endl;
      }
    }
    // 密钥环参数只保存候选路径，实际文件由密钥环加载方打开。
    else if (ceph_argparse_witharg(args, i, &val, "--keyring", "-k", (char*)NULL)) {
      set_val_or_die(values, tracker, "keyring", val.c_str());
    }
    // 客户端挂载点别名直接写入对应的覆盖值。
    else if (ceph_argparse_witharg(args, i, &val, "--client_mountpoint", "-r", (char*)NULL)) {
      set_val_or_die(values, tracker, "client_mountpoint", val.c_str());
    }
    // 服务实例标识也按专用参数处理。
    else if (ceph_argparse_witharg(args, i, &val, "--service_unique_id", (char*)NULL)) {
      set_val_or_die(values, tracker, "service_unique_id", val.c_str());
    }
    else {
      // 其余参数按定义匹配，普通写入沿用调用方传入的来源编号。
      int r = parse_option(values, tracker, args, i, NULL, level);
      // 首次解析错误即退出，之前已消费的参数和写入不会回滚。
      if (r < 0) {
        return r;
      }
    }
  }
  // meta expands could have modified anything.  Copy it all out again.
  // 正常结束后重算所有旧字段，反映参数之间的引用关系。
  update_legacy_vals(values);
  return 0;
}

void md_config_t::do_argv_commands(const ConfigValues& values) const
{

  if (do_show_config) {
    _show_config(values, &cout, NULL);
    _exit(0);
  }

  if (do_show_config_value.size()) {
    string val;
    int r = conf_stringify(_get_val(values, do_show_config_value, 0, &cerr),
			   &val);
    if (r < 0) {
      if (r == -ENOENT)
	std::cerr << "failed to get config option '"
		  << do_show_config_value << "': option not found" << std::endl;
      else
	std::cerr << "failed to get config option '"
		  << do_show_config_value << "': " << cpp_strerror(r)
		  << std::endl;
      _exit(1);
    }
    std::cout << val << std::endl;
    _exit(0);
  }
}

// 尝试从当前位置消费一个配置选项，并区分未知参数和已知参数错误。
int md_config_t::parse_option(ConfigValues& values,
			      const ConfigTracker& tracker,
			      std::vector<const char*>& args,
			      std::vector<const char*>::iterator& i,
			      ostream *oss,
			      int level)
{
  int ret = 0;
  size_t o = 0;
  std::string val;

  std::string option_name;
  std::string error_message;
  o = 0;
  // 用遍历过的定义数量判断是否整张表都没有匹配。
  for (const auto& opt_iter: schema) {
    const Option &opt = opt_iter.second;
    ostringstream err;
    // 将规范键名拼成命令行长选项，匹配助手会统一横线和下划线。
    std::string as_option("--");
    as_option += opt.name;
    option_name = opt.name;
    // 优先识别显式默认值形式，它也适用于布尔项。
    if (ceph_argparse_witharg(
	  args, i, &val, err,
	  fmt::format("--default-{}", opt.name).c_str(), (char*)NULL)) {
      // 匹配助手在缺少参数时也报告命中，须另查错误流。
      if (!err.str().empty()) {
        error_message = err.str();
	ret = -EINVAL;
	break;
      }
      // 无论参数来自哪里，带默认前缀的值只写最低层。
      ret = _set_val(values, tracker,  val, opt, CONF_DEFAULT, &error_message);
      break;
    // 布尔项允许省略值，因此使用专门的开关解析规则。
    } else if (opt.type == Option::TYPE_BOOL) {
      int res;
      // 匹配成功只表示参数已消费，实际真值或解析错误由输出整数给出。
      if (ceph_argparse_binary_flag(args, i, &res, oss, as_option.c_str(),
				    (char*)NULL)) {
	// 显式关闭仍通过统一写入路径执行运行期检查。
	if (res == 0)
	  ret = _set_val(values, tracker, "false", opt, level, &error_message);
	// 裸开关或显式开启均转换为选项可解析的真值文本。
	else if (res == 1)
	  ret = _set_val(values, tracker, "true", opt, level, &error_message);
	else
	  // 无效布尔文本的负错误码留给外层报告。
	  ret = res;
	break;
      } else {
	// 正向形式未命中时再尝试带否定前缀的开关。
	std::string no("--no-");
	no += opt.name;
	if (ceph_argparse_flag(args, i, no.c_str(), (char*)NULL)) {
	  // 否定开关固定写入假值，不再消费额外的值参数。
	  ret = _set_val(values, tracker, "false", opt, level, &error_message);
	  break;
	}
      }
    // 非布尔选项接受等号连接或紧随其后的值。
    } else if (ceph_argparse_witharg(args, i, &val, err,
                                     as_option.c_str(), (char*)NULL)) {
      // 缺少值时停止本次匹配，防止把空串误写为合法配置。
      if (!err.str().empty()) {
        error_message = err.str();
	ret = -EINVAL;
	break;
      }
      // 取得参数文本后再按定义做类型转换和范围检查。
      ret = _set_val(values, tracker,  val, opt, level, &error_message);
      break;
    }
    // 只有本轮未命中才增加计数，命中分支均已跳出循环。
    ++o;
  }

  // 即使返回码非负也可能附带说明，输出说明不改变写入结果。
  if (ret < 0 || !error_message.empty()) {
    ceph_assert(!option_name.empty());
    // 注入调用可收集错误文本，未提供流时改写标准错误。
    if (oss) {
      *oss << "Parse error setting " << option_name << " to '"
           << val << "' using injectargs";
      if (!error_message.empty()) {
        *oss << " (" << error_message << ")";
      }
      *oss << ".\n";
    } else {
      cerr << "parse error setting '" << option_name << "' to '"
	   << val << "'";
      if (!error_message.empty()) {
        cerr << " (" << error_message << ")";
      }
      cerr << "\n" << std::endl;
    }
  }

  // 全表未命中时保留原参数，仅移动迭代器防止重复扫描。
  if (o == schema.size()) {
    // ignore
    ++i;
  }
  // 将所有成功的分层写入状态折叠为零，保留负错误码。
  return ret >= 0 ? 0 : ret;
}

// 注入时逐个尝试全部参数，允许某个参数失败后继续写其他键。
int md_config_t::parse_injectargs(ConfigValues& values,
				  const ConfigTracker& tracker,
				  std::vector<const char*>& args,
				  std::ostream *oss)
{
  int ret = 0;
  // 每次解析负责消费当前参数或跳过未知项。
  for (std::vector<const char*>::iterator i = args.begin(); i != args.end(); ) {
    // 普通注入值使用覆盖层，显式默认前缀仍由解析器单独识别。
    int r = parse_option(values, tracker, args, i, oss, CONF_OVERRIDE);
    // 只用后续失败覆盖先前错误，成功不会抹掉已有失败。
    if (r < 0)
      ret = r;
  }
  return ret;
}

// 记录线程启动边界，后续配置更新必须满足运行期限制。
void md_config_t::set_safe_to_start_threads()
{
  safe_to_start_threads = true;
}

void md_config_t::_clear_safe_to_start_threads()
{
  safe_to_start_threads = false;
}

// 在可写副本上拆分注入文本，并报告未被配置解析器消费的部分。
int md_config_t::injectargs(ConfigValues& values,
			    const ConfigTracker& tracker,
			    const std::string& s, std::ostream *oss)
{
  int ret;
  // 预留末尾空字符，参数指针仅在本次同步调用期间借用栈上内容。
  char b[s.length()+1];
  strcpy(b, s.c_str());
  std::vector<const char*> nargs;
  char *p = b;
  // 从当前位置开始记录一个参数，分隔符只认普通空格。
  while (*p) {
    nargs.push_back(p);
    // 扫描到空格或字符串结尾，不解释引号和转义。
    while (*p && *p != ' ') p++;
    // 已到结尾时最后一项自带终止符，无需再前移。
    if (!*p)
      break;
    // 原地截断当前项，再越过连续空格寻找下一项。
    *p++ = 0;
    while (*p && *p == ' ') p++;
  }
  // 成功匹配的参数会从指针列表中移除，已写入的值独立于输入缓冲。
  ret = parse_injectargs(values, tracker, nargs, oss);
  // 有剩余项时直接写入输出流，这条路径要求流指针有效。
  if (!nargs.empty()) {
    *oss << " failed to parse arguments: ";
    std::string prefix;
    // 逐项列出没有匹配到配置定义的原始参数。
    for (std::vector<const char*>::const_iterator i = nargs.begin();
	 i != nargs.end(); ++i) {
      *oss << prefix << *i;
      prefix = ",";
    }
    *oss << "\n";
    // 未识别参数统一返回无效输入，覆盖之前保存的单项错误码。
    ret = -EINVAL;
  }
  // 即使部分失败也要让旧字段反映成功写入的配置。
  update_legacy_vals(values);
  return ret;
}

// 将需要强制成功的内部写入转换为带错误说明的断言。
void md_config_t::set_val_or_die(ConfigValues& values,
				 const ConfigTracker& tracker,
				 const std::string_view key,
				 const std::string &val)
{
  std::stringstream err;
  // 复用覆盖入口，先收集失败原因供断言前输出。
  int ret = set_val(values, tracker, key, val, &err);
  if (ret != 0) {
    std::cerr << "set_val_or_die(" << key << "): " << err.str();
  }
  // 普通写入已将所有成功状态归零，非零意味着无法继续。
  ceph_assert(ret == 0);
}

// 校验外部键值对，按规范名更新覆盖层并返回统一状态码。
int md_config_t::set_val(ConfigValues& values,
			 const ConfigTracker& tracker,
			 const std::string_view key, const char *val,
			 std::stringstream *err_ss)
{
  // 空键在规范化前即被拒绝，可选的错误流接收原因。
  if (key.empty()) {
    if (err_ss) *err_ss << "No key specified";
    return -EINVAL;
  }
  // 空指针不能构造字符串，合法空字符串则仍交给具体选项判断。
  if (!val) {
    return -EINVAL;
  }

  std::string v(val);

  // 按文件相同的规则去除首尾空白并将内部空白规范为下划线。
  string k(ConfFile::normalize_key_name(key));

  const auto &opt_iter = schema.find(k);
  // 只允许写入已定义项，以取得稳定键名和相应的解析规则。
  if (opt_iter != schema.end()) {
    const Option &opt = opt_iter->second;
    std::string error_message;
    // 显式设置固定写覆盖层，写入结果仍区分重复、遮盖和生效。
    int r = _set_val(values, tracker, v, opt, CONF_OVERRIDE, &error_message);
    // 对外只报告是否成功，不能由零返回值推断发生了通知。
    if (r >= 0) {
      if (err_ss) *err_ss << "Set " << opt.name << " to " << v;
      r = 0;
    } else {
      // 若调用方请求详情，保留统一写入路径提供的具体失败原因。
      if (err_ss) *err_ss << error_message;
    }
    return r;
  }

  // 未登记的键没有对应定义，返回未找到且不新增来源。
  if (err_ss) *err_ss << "Configuration option not found: '" << key << "'";
  return -ENOENT;
}

// 撤销显式设置时只动覆盖层，其他来源仍可继续生效。
int md_config_t::rm_val(ConfigValues& values, const std::string_view key)
{
  return _rm_val(values, key, CONF_OVERRIDE);
}

// 为管理器构建默认键值表，首轮编码完成后复用缓存。
void md_config_t::get_defaults_bl(const ConfigValues& values,
					 bufferlist *bl)
{
  // 空缓冲表示尚未编码，后续写入当前值不会自动重建这份默认表。
  if (defaults_bl.length() == 0) {
    uint32_t n = 0;
    bufferlist bl;
    // 按定义遍历全部选项，包括没有显式来源记录的键。
    for (const auto &i : schema) {
      ++n;
      // 每个条目先写键名，再写对应的默认值字符串。
      encode(i.second.name, bl);
      // 只查显式默认层，不能把高优先级的当前值写成默认值。
      auto [value, found] = values.get_value(i.second.name, CONF_DEFAULT);
      // 找到程序设定的默认值时使用该层的类型化内容。
      if (found) {
	encode(Option::to_str(value), bl);
      } else {
	string val;
	// 否则从定义中选择当前进程角色的内置默认值。
	conf_stringify(_get_val_default(i.second), &val);
	encode(val, bl);
      }
    }
    // 在条目数据前编码三十二位键数，供接收端按映射解码。
    encode(n, defaults_bl);
    // 将局部缓冲链的节点转给缓存，原链随之清空。
    defaults_bl.claim_append(bl);
  }
  // 输出参数取得缓存内容，缓存仍保留供下一次请求复用。
  *bl = defaults_bl;
}

// 为管理器编码各来源及被忽略的监视器值，按调用方版本决定是否输出。
void md_config_t::get_config_bl(
  const ConfigValues& values,
  uint64_t have_version,
  bufferlist *bl,
  uint64_t *got_version)
{
  // 分层记录失效时惰性重建，多次写入可以共用一次编码。
  if (values_bl.length() == 0) {
    uint32_t n = 0;
    bufferlist bl;
    // 每个外层键编码一张来源表，删除最后一层后表长也可能为零。
    values.for_each([&](auto& name, auto& configs) {
      // 常规上报表排除集群标识和主机名，不把它们计入键数。
      if (name == "fsid" ||
	  name == "host") {
	return;
      }
      // 仅为实际写入的键累计计数，最后作为外层映射长度。
      ++n;
      encode(name, bl);
      // 来源数用三十二位无符号数编码，随后是对应数量的层和值。
      encode((uint32_t)configs.size(), bl);
      // 按来源编号顺序写出全部层，被高层遮盖的记录也在其中。
      for (auto& j : configs) {
	// 先写来源编号，接收方据此恢复优先级。
	encode(j.first, bl);
	// 值按其存储形式转成文本，这里没有调用变量展开。
	encode(Option::to_str(j.second), bl);
      }
    });
    // make sure overridden items appear, and include the default value
    // 被拒绝的已知键若没有本地条目，还要在主表补充默认值。
    for (auto& i : ignored_mon_values) {
      // 外层键已编码就跳过，即使它对应的来源表为空也不重复写。
      if (values.contains(i.first)) {
	continue;
      }
      // 补充条目也沿用主表对集群标识和主机名的排除规则。
      if (i.first == "fsid" ||
	  i.first == "host") {
	continue;
      }
      const Option *opt = find_option(i.first);
      // 缺少选项定义时无法取得默认值，不增加键数。
      if (!opt) {
	continue;
      }
      ++n;
      encode(i.first, bl);
      // 补充条目只有默认层，拒绝的原文留给后面的独立映射。
      encode((uint32_t)1, bl);
      encode((int32_t)CONF_DEFAULT, bl);
      string val;
      // 按当前进程角色选出内置默认值，保持与普通默认查询一致。
      conf_stringify(_get_val_default(*opt), &val);
      encode(val, bl);
    }
    // 写入主表键数后再拼接已经组装好的条目链。
    encode(n, values_bl);
    // 转移缓冲节点，避免把全部条目重新逐字节复制一遍。
    values_bl.claim_append(bl);
    // 接收端解完主表后紧接着解码被忽略的监视器原值表。
    encode(ignored_mon_values, values_bl);
    // 两张表都编码完毕才递增本地缓存版本。
    ++values_bl_version;
  }
  // 版本相等时两个输出参数均保持原状，调用者应为新报告准备空缓冲。
  if (have_version != values_bl_version) {
    // 版本变化时交付完整快照，下一轮比较使用与之配对的版本号。
    *bl = values_bl;
    *got_version = values_bl_version;
  }
}

// 查询选项定义中的默认文本，不叠加分层表中的显式默认值。
std::optional<std::string> md_config_t::get_val_default(std::string_view key)
{
  std::string val;
  const Option *opt = find_option(key);
  // 定义存在且能转为字符串才构造结果，合法空串仍表示命中。
  if (opt && (conf_stringify(_get_val_default(*opt), &val) == 0)) {
    return std::make_optional(std::move(val));
  }
  // 未知键和缺少有效默认值共用空可选项。
  return std::nullopt;
}

// 将外部键名规范化后按 C 缓冲区约定读取配置。
int md_config_t::get_val(const ConfigValues& values,
			 const std::string_view key, char **buf, int len) const
{
  string k(ConfFile::normalize_key_name(key));
  // 由同一辅助函数处理调用方提供空间和请求分配两种模式。
  return _get_val_cstr(values, k, buf, len);
}

// 将展开后的值转成字符串，缺失时返回错误而不覆盖输出。
int md_config_t::get_val(
  const ConfigValues& values,
  const std::string_view key,
  std::string *val) const
{
  return conf_stringify(get_val_generic(values, key), val);
}

// 为模板取值和字符串取值提供同一个类型化查询入口。
Option::value_t md_config_t::get_val_generic(
  const ConfigValues& values,
  const std::string_view key) const
{
  return _get_val(values, key);
}

// 从外部名称定位定义，空键或未知键均以空变体传递。
Option::value_t md_config_t::_get_val(
  const ConfigValues& values,
  const std::string_view key,
  expand_stack_t *stack,
  std::ostream *err) const
{
  // 空名称无法指向有效定义，不进入递归展开。
  if (key.empty()) {
    return {};
  }

  // In key names, leading and trailing whitespace are not significant.
  // 查询与显式设置使用相同的空白规范化规则。
  string k(ConfFile::normalize_key_name(key));

  const Option *o = find_option(k);
  // 找不到定义时没有类型或内置默认值可供回退。
  if (!o) {
    // not a valid config option
    return {};
  }

  // 沿用当前递归栈和可选错误流，使间接引用也能识别循环。
  return _get_val(values, *o, stack, err);
}

// 对已定位的选项先选出有效来源，再展开其中的变量。
Option::value_t md_config_t::_get_val(
  const ConfigValues& values,
  const Option& o,
  expand_stack_t *stack,
  std::ostream *err) const
{
  expand_stack_t a_stack;
  // 顶层查询创建局部展开栈，递归调用则继续使用外层传入的栈。
  if (!stack) {
    stack = &a_stack;
  }
  // 原值只在本次展开期间借用，最终结果按值返回。
  return _expand_meta(values,
		      _get_val_nometa(values, o),
		      &o, stack, err);
}

// 只选择配置来源，保留原始变量供比较或后续展开。
Option::value_t md_config_t::_get_val_nometa(const ConfigValues& values,
					     const Option& o) const
{
  // 负层号取最高优先级，显式默认层也属于可命中的来源。
  if (auto [value, found] = values.get_value(o.name, -1); found) {
    return value;
  } else {
    // 没有剩余来源时才退回选项定义自带的默认值。
    return _get_val_default(o);
  }
}

// 按构造时确定的进程角色返回定义内部的默认值引用。
const Option::value_t& md_config_t::_get_val_default(const Option& o) const
{
  // 用空变体判断是否声明专用值，零或假也可以是有效默认值。
  bool has_daemon_default = (o.daemon_value != Option::value_t{});
  // 普通客户端即使看到专用默认值也仍使用通用值。
  if (is_daemon && has_daemon_default) {
    return o.daemon_value;
  } else {
    return o.value;
  }
}

// 启动路径尚未关联具体选项，使用独立递归栈就地替换变量。
void md_config_t::early_expand_meta(
  const ConfigValues& values,
  std::string &val,
  std::ostream *err) const
{
  expand_stack_t stack;
  // 传空选项指针使最外层路径不作为配置定义入栈。
  Option::value_t v = _expand_meta(values,
				   Option::value_t(val),
				   nullptr, &stack, err);
  // 展开期间使用输入副本，完成后才覆盖调用者的原字符串。
  conf_stringify(v, &val);
}

// 进程号确定后重新刷新先前展开过进程号的配置项。
bool md_config_t::finalize_reexpand_meta(ConfigValues& values,
					 const ConfigTracker& tracker)
{
  std::vector<std::string> reexpands;
  // 换出旧列表，使本轮展开追加的新名称不会改变正在遍历的容器。
  reexpands.swap(may_reexpand_meta);
  // 逐条重算上轮记录，列表中的重复名称也会再次刷新。
  for (auto& name : reexpands) {
    // always refresh the options if they are in the may_reexpand_meta
    // map, because the options may have already been expanded with old
    // meta.
    const auto &opt_iter = schema.find(name);
    // 名称来自已登记的选项，找不到定义说明内部记录不一致。
    ceph_assert(opt_iter != schema.end());
    const Option &opt = opt_iter->second;
    // 刷新旧字段时可能再次展开进程号，并重新登记到成员列表。
    _refresh(values, opt);
  }

  // 返回值检查新列表，旧列表有内容并不保证此次返回真。
  return !may_reexpand_meta.empty();
}

// 扫描字符串并递归替换选项引用，同时用当前路径识别循环。
Option::value_t md_config_t::_expand_meta(
  const ConfigValues& values,
  const Option::value_t& in,
  const Option *o,
  expand_stack_t *stack,
  std::ostream *err) const
{
  //cout << __func__ << " in '" << in << "' stack " << stack << std::endl;
  // 未提供展开栈时直接保留输入，不执行任何变量替换。
  if (!stack) {
    return in;
  }
  const auto str = std::get_if<std::string>(&in);
  // 数值、地址等非字符串值保持原类型返回。
  if (!str) {
    // strings only!
    return in;
  }

  // 先定位首个变量标记，普通字符串无需构建输出副本再拼接。
  auto pos = str->find('$');
  if (pos == std::string::npos) {
    // no substitutions!
    return in;
  }

  // 只有具名选项才进入引用链，临时路径本身没有定义可供比较。
  if (o) {
    // 同时借用定义和原始值，遇到循环时可还原引用路径。
    stack->push_back(make_pair(o, &in));
  }
  string out;
  // 记录尚未复制的原文起点，每轮扫描后推进到变量末尾。
  decltype(pos) last_pos = 0;
  // 每轮处理一个美元符号，后续搜索始终针对原输入。
  while (pos != std::string::npos) {
    ceph_assert((*str)[pos] == '$');
    // 先保留两个变量之间的字面内容。
    if (pos > last_pos) {
      out += str->substr(last_pos, pos - last_pos);
    }

    // try to parse the variable name into var, either \$\{(.+)\} or
    // \$[a-z\_]+
    // 变量名只接受小写英文字母和下划线，数字会终止扫描。
    const char *valid_chars = "abcdefghijklmnopqrstuvwxyz_";
    string var;
    size_t endpos = 0;
    // 花括号形式要求名称后紧跟右括号才能提取变量。
    if ((*str)[pos+1] == '{') {
      // ...${foo_bar}...
      // 从左括号之后查找首个不属于名称的字符。
      endpos = str->find_first_not_of(valid_chars, pos + 2);
      if (endpos != std::string::npos &&
	  (*str)[endpos] == '}') {
	var = str->substr(pos + 2, endpos - pos - 2);
	// 成功匹配时一并消费右括号，后续字面文本从下一字符开始。
	endpos++;
      }
    } else {
      // ...$foo...
      // 无括号形式在首个非法字符前停止，该字符留给后续文本。
      endpos = str->find_first_not_of(valid_chars, pos + 1);
      if (endpos != std::string::npos)
	var = str->substr(pos + 1, endpos - pos - 1);
      else
	// 名称一直延伸到输入末尾时直接取剩余子串。
	var = str->substr(pos + 1);
    }
    // 下次搜索从本轮扫描结束处继续，避免重扫刚处理的标记。
    last_pos = endpos;

    // 未提取到名称时只追加美元符号，其余内容由扫描位置决定。
    if (!var.size()) {
      out += '$';
    } else {
      //cout << " found var " << var << std::endl;
      // special metavariable?
      // 内置变量优先于同名选项，实体类型只取完整名称的类型部分。
      if (var == "type") {
	out += values.name.get_type_name();
      // 集群变量使用当前已确定的名称，启动路径也依赖这个值。
      } else if (var == "cluster") {
	out += values.cluster;
      // 完整实体名包含类型和标识，区别于后面的纯标识变量。
      } else if (var == "name") {
	out += values.name.to_cstr();
      } else if (var == "host") {
	// 未配置主机名时才查询系统短主机名。
	if (values.host == "") {
	  out += ceph_get_short_hostname();
	} else {
	  // 显式主机名直接取旧字段，避免再次按同名选项递归展开。
	  out += values.host;
	}
      // 两种标识变量均取实体编号文本，不强制转换成整数。
      } else if (var == "num") {
	out += values.name.get_id().c_str();
      } else if (var == "id") {
	out += values.name.get_id();
      // 进程号可能在后台化后改变，因此要记录所属选项以便重算。
      } else if (var == "pid") {
        char *_pid = getenv("PID");
        // 环境中提供的进程号文本优先，即使它是空串。
        if (_pid) {
          out += _pid;
        } else {
          // 环境未指定时才读取当前进程的实际编号。
          out += stringify(getpid());
        }
        // 仅具名选项能在稍后重新定位，临时字符串没有登记目标。
        if (o) {
          may_reexpand_meta.push_back(o->name);
        }
      // 用当前配置对象地址的数值表示区分同一进程中的不同实例。
      } else if (var == "cctid") {
	out += stringify((unsigned long long)this);
      // 主目录分支直接替换已累积的输出，环境缺失时置为空串。
      } else if (var == "home") {
	const char *home = getenv("HOME");
	out = home ? std::string(home) : std::string();
      // 程序数据目录同样覆盖此前的输出，后续路径仍会继续拼接。
      } else if (var == "programdata") {
        const char *home = getenv("ProgramData");
        out = home ? std::string(home) : std::string();
      }else {
	// 通用数据目录变量先改写为当前守护进程的具体选项名。
	if (var == "data_dir") {
	  var = data_dir_option;
	}
	// 其他名称按已登记的配置键处理，可继续引用别的选项。
	const Option *o = find_option(var);
	// 未知键保留原占位文本，包括原有的花括号。
	if (!o) {
	  out += str->substr(pos, endpos - pos);
	} else {
	  // 用定义对象地址查找当前递归路径，避免循环引用无限深入。
	  auto match = std::find_if(
	    stack->begin(), stack->end(),
	    [o](pair<const Option *,const Option::value_t*>& item) {
	      return item.first == o;
	    });
	  // 再次遇到路径中的同一定义时终止本层展开。
	  if (match != stack->end()) {
	    // substitution loop; break the cycle
	    // 仅在提供错误流时输出命中的原值和引用路径。
	    if (err) {
	      *err << "variable expansion loop at " << var << "="
		   << Option::to_str(*match->second) << "\n"
		   << "expansion stack:\n";
	      // 逆序列出从当前层回到外层的选项名及输入值。
	      for (auto i = stack->rbegin(); i != stack->rend(); ++i) {
		*err << i->first->name << "="
		     << Option::to_str(*i->second) << "\n";
	      }
	    }
	    // 循环分支直接返回占位串，绕过函数末尾的正常出栈。
	    return Option::value_t(fmt::format("${}", o->name));
	  } else {
	    // recursively evaluate!
	    string n;
	    // 递归读取被引用项的有效值，转成文本后并入当前输出。
	    conf_stringify(_get_val(values, *o, stack, err), &n);
	    out += n;
	  }
	}
      }
    }
    // 从原文中寻找下一个标记，不重新扫描已经拼入的替换结果。
    pos = str->find('$', last_pos);
  }
  // 若变量没有延伸到末尾，则补上最后一段字面文本。
  if (last_pos != std::string::npos) {
    out += str->substr(last_pos);
  }
  // 正常完成时只为此前入栈的具名选项弹出一层。
  if (o) {
    stack->pop_back();
  }

  return Option::value_t(out);
}

// 将有效配置复制为以空字符结尾的 C 字符串，长度按字节计。
int md_config_t::_get_val_cstr(
  const ConfigValues& values,
  const std::string& key, char **buf, int len) const
{
  // 空键在这个接口中属于无效参数，区别于未登记的非空键。
  if (key.empty())
    return -EINVAL;

  string val;
  // 先取值并展开，只有能转换为字符串时才触碰输出缓冲。
  if (conf_stringify(_get_val(values, key), &val) == 0) {
    // 所需空间包含末尾的空字符，恰好等于文本长度仍会截断。
    int l = val.length() + 1;
    // 负一请求动态分配，成功后由调用者用 free 释放。
    if (len == -1) {
      *buf = (char*)malloc(l);
      // 分配失败时输出指针已为空，不能继续复制。
      if (!*buf)
        return -ENOMEM;
      // 使用刚计算的完整长度，把终止符一起复制给调用者。
      strncpy(*buf, val.c_str(), l);
      return 0;
    }
    // 固定空间模式先执行有界写入，返回长度错误时缓冲可能已有截断内容。
    snprintf(*buf, len, "%s", val.c_str());
    // 容量不足返回名称过长，调用方可扩大空间后重新查询。
    return (l > len) ? -ENAMETOOLONG : 0;
  }

  // couldn't find a configuration option with key 'k'
  // 无有效选项值时不分配也不改写调用者的缓冲区。
  return -ENOENT;
}

// 生成可识别的配置键列表，为布尔项同时列出否定写法。
void md_config_t::get_all_keys(std::vector<std::string> *keys) const {
  const std::string negative_flag_prefix("no_");

  // 清空调用方旧列表，先按每个定义一个键预留空间。
  keys->clear();
  keys->reserve(schema.size());
  // 每个已登记定义都贡献其规范名称。
  for (const auto &i: schema) {
    const Option &opt = i.second;
    keys->push_back(opt.name);
    // 只有布尔开关额外接受否定形式，列表元素数可能超过定义数。
    if (opt.type == Option::TYPE_BOOL) {
      keys->push_back(negative_flag_prefix + opt.name);
    }
  }
}

/* The order of the sections here is important.  The first section in the
 * vector is the "highest priority" section; if we find it there, we'll stop
 * looking. The lowest priority section is the one we look in only if all
 * others had nothing.  This should always be the global section.
 */
// 以实体专用节为首选，再回退到类型节和全局节。
std::vector <std::string>
md_config_t::get_my_sections(const ConfigValues& values) const
{
  return {values.name.to_str(),
	  values.name.get_type_name().data(),
	  "global"};
}

// Return a list of all sections
// 将文件中已有的节名追加给调用者，不按当前实体筛选。
int md_config_t::get_all_sections(std::vector <std::string> &sections) const
{
  // 遍历解析器保存的节，只提取名称而不合并节内选项。
  for (auto [section_name, section] : cf) {
    sections.push_back(section_name);
    std::ignore = section;
  }
  return 0;
}

// 从指定文件节读取原文，调用者可选择是否使用当前上下文展开。
int md_config_t::get_val_from_conf_file(
  const ConfigValues& values,
  const std::vector <std::string> &sections,
  const std::string_view key,
  std::string &out,
  bool emeta) const
{
  // 先查文件以保留节优先级，不让环境值代替缺失的文件键。
  int r = _get_val_from_conf_file(sections, key, out);
  // 文件中查找失败时直接返回，不对输出内容做二次处理。
  if (r < 0) {
    return r;
  }
  // 关闭展开时原样交回文本，开启时为这次查询另建递归栈。
  if (emeta) {
    expand_stack_t stack;
    // 外层文件文本没有所属定义，嵌套引用仍按当前配置解析。
    auto v = _expand_meta(values, Option::value_t(out), nullptr, &stack, nullptr);
    // 用展开后的字符串替换刚读到的文件原值。
    conf_stringify(v, &out);
  }
  return 0;
}

// 按传入的节顺序查找同一键，只允许缺失时向后回退。
int md_config_t::_get_val_from_conf_file(
  const std::vector <std::string> &sections,
  const std::string_view key,
  std::string &out) const
{
  // 每轮在一个节内查询，优先级由调用者给出的顺序决定。
  for (auto &s : sections) {
    int ret = cf.read(s, key, out);
    // 首个命中即停止，较低优先级节不能覆盖它。
    if (ret == 0) {
      return 0;
    // 除未找到之外的错误直接传回，避免误用低优先级值。
    } else if (ret != -ENOENT) {
      return ret;
    }
  }
  // 空节列表和所有节均未命中返回同一错误。
  return -ENOENT;
}

// 所有来源共用类型校验和运行期限制，再按写入影响更新缓存及消费者。
int md_config_t::_set_val(
  ConfigValues& values,
  const ConfigTracker& observers,
  const std::string &raw_val,
  const Option &opt,
  int level,
  std::string *error_message)
{
  Option::value_t new_value;
  // 调用方必须提供可写的错误字符串，拒绝更新时要填入原因。
  ceph_assert(error_message);
  // 先按定义把文本解析到局部变体，校验通过前不改分层记录。
  int r = opt.parse_value(raw_val, &new_value, error_message);
  // 类型或约束检查失败时原值、编码缓存和待通知集合均保持原状。
  if (r < 0) {
    return r;
  }

  // unsafe runtime change?
  // 只有选项不允许运行期更新、线程边界已过且无人订阅时才额外限制写入。
  if (!opt.can_update_at_runtime() &&
      safe_to_start_threads &&
      !observers.is_tracking(opt.name)) {
    // accept value if it is not actually a change
    // 比较未展开的当前有效值，即使目标来源会被遮盖也先做这项检查。
    if (new_value != _get_val_nometa(values, opt)) {
      *error_message = string("Configuration option '") + opt.name +
	"' may not be modified at runtime";
      // 拒绝不同值时尚未写表，相同值仍可继续登记到另一来源。
      return -EPERM;
    }
  }

  // Apply the value to its entry in the `values` map
  // 传入定义持有的稳定键名，值对象移交给对应的来源层。
  auto result = values.set_value(opt.name, std::move(new_value), level);
  switch (result) {
  // 同层同值没有改变分层记录，旧编码仍然可用。
  case ConfigValues::SET_NO_CHANGE:
    break;
  // 被高层遮盖的记录仍属于上报内容，只需让编码缓存失效。
  case ConfigValues::SET_NO_EFFECT:
    values_bl.clear();
    break;
  // 最高层发生变化时既要重建上报内容，也要刷新本地消费者。
  case ConfigValues::SET_HAVE_EFFECT:
    values_bl.clear();
    // 普通选项在此登记待通知键，实际观察者调用由代理安排。
    _refresh(values, opt);
    break;
  }
  // 将具体影响返回给上层，便于区分重复写入和低层更新。
  return result;
}

// 将当前有效值同步给旧字段，并区分日志阈值与普通观察者两条路径。
void md_config_t::_refresh(ConfigValues& values, const Option& opt)
{
  // Apply the value to its legacy field, if it has one
  // 仅旧选项清单中的键有对应成员，新选项可直接按名取值。
  auto legacy_ptr_iter = legacy_values.find(std::string(opt.name));
  if (legacy_ptr_iter != legacy_values.end()) {
    // 在登记通知之前就更新兼容字段，直接读取旧字段无需等待回调。
    update_legacy_val(values, opt, legacy_ptr_iter->second);
  }
  // Was this a debug_* option update?
  // 非负下标表示动态日志选项，使用专门的子系统更新路径。
  if (opt.subsys >= 0) {
    string actual_val;
    // 从当前最高层重新取值，撤销覆盖时也能使用回退后的阈值。
    conf_stringify(_get_val(values, opt), &actual_val);
    // 立即更新日志输出和内存收集级别，不进入普通变更集合。
    values.set_logging(opt.subsys, actual_val.c_str());
  } else {
    // normal option, advertise the change.
    // 集合按名称去重，同一批内反复刷新只需通知一次。
    values.changed.insert(opt.name);
  }
}

// 按指定来源删除记录，必要时将回退后的值同步给消费者。
int md_config_t::_rm_val(ConfigValues& values,
			 const std::string_view key,
			 int level)
{
  // 删除接口直接匹配定义名，未声明的键返回无效参数。
  if (schema.count(key) == 0) {
    return -EINVAL;
  }
  // 只移除目标层，保留其余来源以便重新选择。
  auto ret = values.rm_val(std::string{key}, level);
  // 已知键缺少该层时沿用未找到错误，不清理现有缓存。
  if (ret < 0) {
    return ret;
  }
  // 仅删除最高层需要重选有效值，低层删除不触发本地刷新。
  if (ret == ConfigValues::SET_HAVE_EFFECT) {
    _refresh(values, *find_option(key));
  }
  // 任何成功删除都会改变上报的来源表，旧编码不能继续使用。
  values_bl.clear();
  return 0;
}

namespace {
// 适配旧整数字段，使其能接收同类型整数或带单位的容量值。
template<typename Size>
struct get_size_visitor
{
  // 转换器不保存状态，目标类型由成员指针决定。
  get_size_visitor() {}

  // 未匹配专用重载时返回转换为目标整数类型的负一。
  template<typename T>
  Size operator()(const T&) const {
    return -1;
  }
  // 容量包装值取出字节数后再转换为目标字段的整数类型。
  Size operator()(const Option::size_t& sz) const {
    return static_cast<Size>(sz.value);
  }
  // 已经是目标整数类型时保持原值。
  Size operator()(const Size& v) const {
    return v;
  }
};

/**
 * Handles assigning from a variant-of-types to a variant-of-pointers-to-types
 */
// 访问成员指针变体，把当前有效值写回指定配置对象。
class assign_visitor
{
  // 借用本次刷新的值对象，成员指针只描述其中的写入位置。
  ConfigValues *conf;
  // 持有展开结果副本，访问成员指针时再提取相应类型。
  Option::value_t val;
  public:

  // 将写入目标与本次取出的值绑定，供同步访问使用。
  assign_visitor(ConfigValues *conf_, Option::value_t val_)
    : conf(conf_), val(val_)
  {}

  // 一般字段要求选项变体和旧成员的实际类型完全一致。
  template <typename T>
  void operator()(T ConfigValues::* ptr) const
  {
    // 在具体值对象上应用成员指针，得到本次要写入的字段地址。
    T *member = const_cast<T *>(&(conf->*(ptr)));

    // 按成员类型提取值，类型不匹配时不会自动转换。
    *member = std::get<T>(val);
  }
  // 无符号旧字段还可能对应容量选项，需按值类型分派。
  void operator()(uint64_t ConfigValues::* ptr) const
  {
    using T = uint64_t;
    auto member = const_cast<T*>(&(conf->*(ptr)));
    // 将容量的字节数或原有无符号整数写入目标成员。
    *member = std::visit(get_size_visitor<T>{}, val);
  }
  // 有符号旧字段沿用相同的容量解包规则。
  void operator()(int64_t ConfigValues::* ptr) const
  {
    using T = int64_t;
    auto member = const_cast<T*>(&(conf->*(ptr)));
    // 目标类型取自成员声明，转换器按该类型返回整数。
    *member = std::visit(get_size_visitor<T>{}, val);
  }
};
} // anonymous namespace

// 重新计算所有旧字段，使间接引用其他选项的字段也能跟随变化。
void md_config_t::update_legacy_vals(ConfigValues& values)
{
  // 遍历旧成员映射，纯新式选项无需复制到兼容字段。
  for (const auto &i : legacy_values) {
    const auto &name = i.first;
    // 构造时已检查映射完整性，此处要求每个成员都有定义。
    const auto &option = schema.at(name);
    auto ptr = i.second;
    // 分别用本轮选中的定义和成员指针完成一次赋值。
    update_legacy_val(values, option, ptr);
  }
}

// 先求出展开后的当前值，再由旧成员类型决定写入方式。
void md_config_t::update_legacy_val(ConfigValues& values,
				    const Option &opt,
                                    md_config_t::member_ptr_t member_ptr)
{
  // 取值时重新选择来源并展开变量，不能直接使用最近写入的原文。
  Option::value_t v = _get_val(values, opt);
  // 同步访问成员指针变体，返回时相应旧字段已完成赋值。
  std::visit(assign_visitor(&values, v), member_ptr);
}

static void dump(Formatter *f, int level, Option::value_t in)
{
  if (const auto v = std::get_if<bool>(&in)) {
    f->dump_bool(ceph_conf_level_name(level), *v);
  } else if (const auto v = std::get_if<int64_t>(&in)) {
    f->dump_int(ceph_conf_level_name(level), *v);
  } else if (const auto v = std::get_if<uint64_t>(&in)) {
    f->dump_unsigned(ceph_conf_level_name(level), *v);
  } else if (const auto v = std::get_if<double>(&in)) {
    f->dump_float(ceph_conf_level_name(level), *v);
  } else {
    f->dump_stream(ceph_conf_level_name(level)) << Option::to_str(in);
  }
}

void md_config_t::diff(
  const ConfigValues& values,
  Formatter *f,
  string name) const
{
  values.for_each([this, f, &values] (auto& name, auto& configs) {
    if (configs.empty()) {
      return;
    }
    f->open_object_section(std::string{name}.c_str());
    const Option *o = find_option(name);
    if (configs.size() &&
	configs.begin()->first != CONF_DEFAULT) {
      // show compiled-in default only if an override default wasn't provided
      dump(f, CONF_DEFAULT, _get_val_default(*o));
    }
    for (auto& j : configs) {
      dump(f, j.first, j.second);
    }
    dump(f, CONF_FINAL, _get_val(values, *o));
    f->close_section();
  });
}

void md_config_t::complain_about_parse_error(CephContext *cct)
{
  ::complain_about_parse_error(cct, parse_error);
}
