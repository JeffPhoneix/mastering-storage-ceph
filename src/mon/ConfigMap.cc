// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ConfigMap.h"
#include "crush/CrushWrapper.h"
#include "common/entity_name.h"
#include "common/Formatter.h"

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#include "common/dout.h"

#include <iomanip>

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
using ceph::mono_clock;
using ceph::mono_time;
using ceph::timespan_str;

// 对已经通过掩码筛选的候选值计算比较分数，数值越小越优先。
int MaskedOption::get_precision(const CrushWrapper *crush)
{
  // 0 = most precise
  if (mask.location_type.size()) {
    // 按当前 CRUSH 图解析位置类型，查不到名称时返回负值。
    int r = crush->get_type_id(mask.location_type);
    // 有效的位置编号直接决定分数，附加设备类不会进一步降低分数。
    if (r >= 0) {
      return r;
    }
    // bad type name, ignore it
  }
  // 位置类型缺失或无法解析时，以类型名数量为基准，不能把它当作最大类型编号。
  int num_types = crush->get_num_type_names();
  if (mask.device_class.size()) {
    // 有设备类限制比两种限制都不起作用时优先一级。
    return num_types;
  }
  // 没有可用的位置编号和设备类时采用兜底分数。
  return num_types + 1;
}

void OptionMask::dump(Formatter *f) const
{
  if (location_type.size()) {
    f->dump_string("location_type", location_type);
    f->dump_string("location_value", location_value);
  }
  if (device_class.size()) {
    f->dump_string("device_class", device_class);
  }
}

void MaskedOption::dump(Formatter *f) const
{
  f->dump_string("name", localized_name);
  f->dump_string("value", raw_value);
  f->dump_string("level", Option::level_to_str(opt->level));
  f->dump_bool("can_update_at_runtime", opt->can_update_at_runtime());
  f->dump_string("mask", mask.to_str());
  mask.dump(f);
}

ostream& operator<<(ostream& out, const MaskedOption& o)
{
  out << o.localized_name;
  if (o.mask.location_type.size()) {
    out << "@" << o.mask.location_type << '=' << o.mask.location_value;
  }
  if (o.mask.device_class.size()) {
    out << "@class=" << o.mask.device_class;
  }
  return out;
}

// ----------

void Section::dump(Formatter *f) const
{
  for (auto& i : options) {
    f->dump_object(i.first.c_str(), i.second);
  }
}

std::string Section::get_minimal_conf() const
{
  std::string r;
  for (auto& i : options) {
    if (i.second.opt->has_flag(Option::FLAG_NO_MON_UPDATE) ||
	i.second.opt->has_flag(Option::FLAG_MINIMAL_CONF)) {
      if (i.second.mask.empty()) {
	r += "\t"s + i.first + " = " + i.second.raw_value + "\n";
      } else {
	r += "\t# masked option excluded: " + i.first + " = " +
	  i.second.raw_value + "\n";
      }
    }
  }
  return r;
}


// ------------

void ConfigMap::dump(Formatter *f) const
{
  f->dump_object("global", global);
  f->open_object_section("by_type");
  for (auto& i : by_type) {
    f->dump_object(i.first.c_str(), i.second);
  }
  f->close_section();
  f->open_object_section("by_id");
  for (auto& i : by_id) {
    f->dump_object(i.first.c_str(), i.second);
  }
  f->close_section();
}

// 按实体逐段选出配置文本，订阅路径随后用整张结果表与会话上次的配置比较。
std::map<std::string,std::string,std::less<>>
ConfigMap::generate_entity_map(
  const EntityName& name,
  const map<std::string,std::string>& crush_location,
  const CrushWrapper *crush,
  const std::string& device_class,
  std::unordered_map<std::string, ValueSource> *src)
{
  // global, then by type, then by name prefix component(s), then name.
  // name prefix components are .-separated,
  // e.g. client.a.b.c -> [global, client, client.a, client.a.b, client.a.b.c]
  // 保留段名和段地址，后续选中条目时可同时记录来源。
  vector<pair<string,Section*>> sections = { make_pair("global", &global) };
  auto p = by_type.find(name.get_type_name());
  // 类型段不存在也继续查实例段，实例可以单独配置。
  if (p != by_type.end()) {
    sections.emplace_back(name.get_type_name(), &p->second);
  }
  vector<std::string> name_bits;
  // 按点拆开完整名称，避免将 client.a 误当成 client.ab 的上级。
  boost::split(name_bits, name.to_str(), [](char c){ return c == '.'; });
  std::string tname;
  // 每轮在前一次的名字上增加一个分量，直到查过完整实体名。
  for (unsigned p = 0; p < name_bits.size(); ++p) {
    // 从第二个分量开始恢复原名中的分隔点。
    if (p) {
      tname += '.';
    }
    tname += name_bits[p];
    auto q = by_id.find(tname);
    // 只追加实际存在的段，缺少中间段不影响更长的前缀。
    if (q != by_id.end()) {
      sections.push_back(make_pair(tname, &q->second));
    }
  }
  // 只收集命中的键，未配置的选项不在这里填入默认值。
  std::map<std::string,std::string,std::less<>> out;
  // 上次写入的候选保留到下一段，换段本身不会清空它。
  MaskedOption *prev = nullptr;
  // 按收集顺序扫描各段，每段内同名候选在 multimap 中相邻。
  for (auto s : sections) {
    for (auto& i : s.second->options) {
      auto& o = i.second;
      // match against crush location, class
      // 要求设备类时，调用方传来的空类名也算不匹配，跳过时保留上次选值。
      if (o.mask.device_class.size() &&
	  o.mask.device_class != device_class) {
	continue;
      }
      // 同时指定设备类和位置时，还必须命中指定层级的节点。
      if (o.mask.location_type.size()) {
	auto p = crush_location.find(o.mask.location_type);
	// 缺少该层级和节点名不符都会淘汰当前候选。
	if (p == crush_location.end() ||
	    p->second != o.mask.location_value) {
	  continue;
	}
      }
      // 用上项定义的规范名对比当前存储名，带实例路径的模块选项可能在此断开比较。
      if (prev && prev->opt->name != i.first) {
	prev = nullptr;
      }
      // 仅当前项精度更低时跳过，因而跨段相邻的同名匹配项也可能保留前段的值。
      if (prev &&
	  prev->get_precision(crush) < o.get_precision(crush)) {
	continue;
      }
      // 同分时后遇到的值覆盖先前的值，输出键保留加载时的完整名字。
      out[i.first] = o.raw_value;
      // 只有实际写入结果时才更新来源，使段名和候选指针对应同一次选值。
      if (src) {
        (*src).insert_or_assign(i.first, ConfigMap::ValueSource(s.first, &o));
      }
      // 后续只与最近一次写入的条目比较，不为每个输出键单独保存分数。
      prev = &o;
    }
  }
  return out;
}

// 解析配置目标中的段名、位置和设备类，未出现的字段保留调用方的初值。
bool ConfigMap::parse_mask(
  const std::string& who,
  std::string *section,
  OptionMask *mask)
{
  vector<std::string> split;
  // 斜杠划分目标分量，例如 osd/host:foo/class:ssd。
  boost::split(split, who, [](char c){ return c == '/'; });
  // 依次覆盖同类字段，位置只保留最后一对类型和值。
  for (unsigned j = 0; j < split.size(); ++j) {
    auto& i = split[j];
    // 只去掉整个分量两端的空白，冒号两侧不再单独修剪。
    boost::algorithm::trim(i);
    // 全局段是保留名，无须通过实体类型检查。
    if (i == "global") {
      *section = "global";
      continue;
    }
    size_t delim = i.find(':');
    // 首个冒号之后的全部内容作为条件值，含冒号的分量不再解析为段名。
    if (delim != std::string::npos) {
      string k = i.substr(0, delim);
      // class 单独保存，允许它和位置限制同时存在。
      if (k == "class") {
	mask->device_class = i.substr(delim + 1);
      } else {
	// 其他前缀一律按位置类型记录，此处不查 CRUSH 图验证名称。
	mask->location_type = k;
	mask->location_value = i.substr(delim + 1);
      }
      continue;
    }
    string type, id;
    // 只按第一个点分离实体类型，剩余部分可以含多级实例名。
    auto dotpos = i.find('.');
    if (dotpos != std::string::npos) {
      type = i.substr(0, dotpos);
      id = i.substr(dotpos + 1);
    } else {
      // 没有点时，整个分量都必须是可识别的实体类型。
      type = i;
    }
    // 未识别的类型使整次解析失败，调用方应丢弃已拆出的部分结果。
    if (EntityName::str_to_ceph_entity_type(type) == CEPH_ENTITY_TYPE_ANY) {
      return false;
    }
    // 保存完整段名，后续据此区分类型段与实例段。
    *section = i;
  }
  return true;
}

// 从存储键中分离选项名与目标串，目标串随后交给 parse_mask。
void ConfigMap::parse_key(
  const std::string& key,
  std::string *name,
  std::string *who)
{
  auto last_slash = key.rfind('/');
  // 裸键只写选项名，加载方传入空的 who 即可落到全局段。
  if (last_slash == std::string::npos) {
    *name = key;
  // 管理器模块的选项名本身含斜杠，从首个 /mgr/ 起保留模块和实例路径。
  } else if (auto mgrpos = key.find("/mgr/"); mgrpos != std::string::npos) {
    *name = key.substr(mgrpos + 1);
    *who = key.substr(0, mgrpos);
  } else {
    // 普通键仅末段是选项名，前面的段名和所有掩码一起交给调用方。
    *name = key.substr(last_slash + 1);
    *who = key.substr(0, last_slash);
  }
}

// 将一条存储记录装入内存索引，拒收的键由监视器加载路径另行安排清理。
int ConfigMap::add_option(
  CephContext *cct,
  const std::string& name,
  const std::string& who,
  const std::string& orig_value,
  std::function<const Option *(const std::string&)> get_opt)
{
  // 由调用方决定定义的查找范围，监视器还可向管理器查询模块选项。
  const Option *opt = get_opt(name);
  // 未知选项仍保留文本，避免因本地缺少定义而直接丢弃配置。
  if (!opt) {
    ldout(cct, 10) << __func__ << " unrecognized option '" << name << "'" << dendl;
    // 把临时定义交给配置表持有，直到清空各段后再统一释放。
    stray_options.push_back(
      std::unique_ptr<Option>(
	new Option(std::string{name}, Option::TYPE_STR, Option::LEVEL_UNKNOWN)));
    // 下面的候选值与已知选项一样，只借用定义指针。
    opt = stray_options.back().get();
  }

  string err;
  // 预校验器可以改写文本，使用副本保留调用方传来的原值。
  string value = orig_value;
  int r = opt->pre_validate(&value, &err);
  // 预校验失败只记日志，仍用调用后的文本继续装载。
  if (r < 0) {
    ldout(cct, 10) << __func__ << " pre-validate failed on '" << name << "' = '"
		   << value << "' for " << name << dendl;
  }

  int ret = 0;
  // 先在局部组装候选值，目标和更新权限检查通过后才插入配置段。
  MaskedOption mopt(opt);
  mopt.raw_value = value;
  // 保留输入名称，不能用去掉实例路径的模块定义名替代。
  mopt.localized_name = name;
  string section_name;
  // 空目标直接使用全局段，非空目标解析失败时拒收整条记录。
  if (who.size() &&
      !ConfigMap::parse_mask(who, &section_name, &mopt.mask)) {
    lderr(cct) << __func__ << " invalid mask for option " << name << " mask " << who
	       << dendl;
    ret = -EINVAL;
  // 禁止监视器更新的选项即使已有存储记录，也不能进入待下发的配置。
  } else if (opt->has_flag(Option::FLAG_NO_MON_UPDATE)) {
    ldout(cct, 10) << __func__ << " NO_MON_UPDATE option '"
		   << name << "' = '" << value << "' for " << name
		   << dendl;
    ret = -EINVAL;
  } else {
    // 仅指定掩码而未指定段名时，限制作用于全局段。
    Section *section = &global;;
    if (section_name.size() && section_name != "global") {
      // 含点的段名按完整实例前缀建段，其余按实体类型建段。
      if (section_name.find('.') != std::string::npos) {
	section = &by_id[section_name];
      } else {
	section = &by_type[section_name];
      }
    }
    // 追加而不覆盖同名条目，留到知道实体位置和设备类时再选值。
    section->options.insert(make_pair(name, std::move(mopt)));
  }
  return ret;
}


// --------------

void ConfigChangeSet::dump(Formatter *f) const
{
  f->dump_int("version", version);
  f->dump_stream("timestamp") << stamp;
  f->dump_string("name", name);
  f->open_array_section("changes");
  for (auto& i : diff) {
    f->open_object_section("change");
    f->dump_string("name", i.first);
    if (i.second.first) {
      f->dump_string("previous_value", *i.second.first);
    }
    if (i.second.second) {
      f->dump_string("new_value", *i.second.second);
    }
    f->close_section();
  }
  f->close_section();
}

void ConfigChangeSet::print(ostream& out) const
{
  out << "--- " << version << " --- " << stamp;
  if (name.size()) {
    out << " --- " << name;
  }
  out << " ---\n";
  for (auto& i : diff) {
    if (i.second.first) {
      out << "- " << i.first << " = " << *i.second.first << "\n";
    }
    if (i.second.second) {
      out << "+ " << i.first << " = " << *i.second.second << "\n";
    }
  }
}
