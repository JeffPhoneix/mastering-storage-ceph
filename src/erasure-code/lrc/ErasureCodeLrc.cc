// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */
#include <cerrno>
#include <algorithm>

#include "include/str_map.h"
#include "common/debug.h"
#include "crush/CrushWrapper.h"
#include "osd/osd_types.h"
#include "include/stringify.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "json_spirit/json_spirit_writer.h"

#include "ErasureCodeLrc.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

using namespace std;
using namespace ceph;

static ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodeLrc: ";
}

// 监视器通过多区域接口创建规则，LRC 只接受不跨多个区域的请求。
int ErasureCodeLrc::create_rule(const string &name,
                                int num_zones,
                                const string &root,
                                const string &zone_failure_domain,
                                const string &osd_failure_domain,
                                const std::optional<string> &device_class,
                                CrushWrapper &crush,
                                ostream *ss) const
{
  // 多区域放置无法由这里的选择步骤表达，在修改 CRUSH 图之前拒绝。
  if (num_zones > 1) {
    // 此拒绝路径允许调用者省略错误输出流。
    if (ss)
      *ss << "LRC erasure code does not support stretch (num_zones > 1)";
    return -EINVAL;
  }
  // 其余请求沿用实例解析出的根、故障域和设备类，不转发同名入参。
  return create_rule(name, crush, ss);
}

// 在调用者提供的 CRUSH 图中写入纠删码规则，成功时返回规则编号。
int ErasureCodeLrc::create_rule(const string &name,
				   CrushWrapper &crush,
				   ostream *ss) const
{
  // 先查重名，避免新规则覆盖已有名称。
  if (crush.rule_exists(name)) {
    *ss << "rule " << name << " exists";
    return -EEXIST;
  }
  // 配置的根必须已经存在，后续选择步骤都从这里出发。
  if (!crush.name_exists(rule_root)) {
    *ss << "root item " << rule_root << " does not exist";
    return -ENOENT;
  }
  // 把根名称解析为 TAKE 指令使用的节点编号。
  int root = crush.get_item_id(rule_root);
  // 只有指定设备类才需要切换到对应的影子桶。
  if (rule_device_class.size()) {
    // 设备类本身不存在与根下没有该类设备是两种不同错误。
    if (!crush.class_exists(rule_device_class)) {
      *ss << "device class " << rule_device_class << " does not exist";
      return -ENOENT;
    }
    // 用设备类编号查找根节点下对应的子树。
    int c = crush.get_class_id(rule_device_class);
    // 先检查根再检查类，避免用下标访问时创建不存在的映射。
    if (crush.class_bucket.count(root) == 0 ||
	crush.class_bucket[root].count(c) == 0) {
      *ss << "root item " << rule_root << " has no devices with class "
	  << rule_device_class;
      return -EINVAL;
    }
    // 将选择起点限制到指定设备类，后面的选择步骤无需再过滤。
    root = crush.class_bucket[root][c];
  }

  int rno = 0;
  // 从低编号开始寻找空位，原范围已满时使用上界作为新编号。
  for (rno = 0; rno < crush.get_max_rules(); rno++) {
    if (!crush.rule_exists(rno))
       break;
  }

  // 除配置步骤外，还要为两条重试设置、取根和输出各留一格。
  int steps = 4 + rule_steps.size();
  int ret;
  // 先在图中分配规则，后续按递增下标填充步骤。
  ret = crush.add_rule(rno, steps, pg_pool_t::TYPE_ERASURE);
  // 要求实际分配的编号与选定空位一致，否则触发断言。
  ceph_assert(ret == rno);
  int step = 0;

  // 设置叶设备选择的尝试次数，写步骤失败按内部错误断言。
  ret = crush.set_rule_step(rno, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, 5, 0);
  ceph_assert(ret == 0);
  // 另设普通选择的尝试次数，作用于后面的选择步骤。
  ret = crush.set_rule_step(rno, step++, CRUSH_RULE_SET_CHOOSE_TRIES, 100, 0);
  ceph_assert(ret == 0);
  // 从已解析的根或设备类影子桶开始放置。
  ret = crush.set_rule_step(rno, step++, CRUSH_RULE_TAKE, root, 0);
  ceph_assert(ret == 0);
  // [ [ "choose", "rack", 2 ],
  //   [ "chooseleaf", "host", 5 ] ]
  // 按配置次序逐级选择，前一步选出的桶成为下一步的输入。
  for (vector<Step>::const_iterator i = rule_steps.begin();
       i != rule_steps.end();
       ++i) {
    // 仅精确匹配 chooseleaf 才继续下探叶设备，其他名称均走独立选桶分支。
    int op = i->op == "chooseleaf" ?
      CRUSH_RULE_CHOOSELEAF_INDEP : CRUSH_RULE_CHOOSE_INDEP;
    // 桶类型编号取决于当前 CRUSH 图，不能在解析配置时预先固定。
    int type = crush.get_type_id(i->type);
    // 此时规则已分配，未知类型会直接返回错误，本函数不回滚已写步骤。
    if (type < 0) {
      *ss << "unknown crush type " << i->type;
      return -EINVAL;
    }
    // 写入本级选择数量和类型，独立选择保留各分片的结果位置。
    ret = crush.set_rule_step(rno, step++, op, i->n, type);
    ceph_assert(ret == 0);
  }
  // 将最后一级的选择结果输出为规则的放置结果。
  ret = crush.set_rule_step(rno, step++, CRUSH_RULE_EMIT, 0, 0);
  ceph_assert(ret == 0);
  // 全部步骤写完才绑定规则名，返回的编号可以为零。
  crush.set_rule_name(rno, name);
  return rno;
}

// 从配置中取出层列表，区分缺少描述、语法错误和顶层类型错误。
int ErasureCodeLrc::layers_description(const ErasureCodeProfile &profile,
				       json_spirit::mArray *description,
				       ostream *ss) const
{
  // 没有简写生成或手动提供的层描述时无法建立编码依赖。
  if (profile.count("layers") == 0) {
    *ss << "could not find 'layers' in " << profile << std::endl;
    return ERROR_LRC_DESCRIPTION;
  }
  // 已确认键存在，读取原始文本供解析和错误定位。
  string str = profile.find("layers")->second;
  try {
    json_spirit::mValue json;
    // 使用抛出位置异常的解析入口，保留非法文本的行列信息。
    json_spirit::read_or_throw(str, json);

    // 层间顺序关系由数组表达，其他顶层类型不能作为层列表。
    if (json.type() != json_spirit::array_type) {
      *ss << "layers='" << str
	  << "' must be a JSON array but is of type "
	  << json.type() << " instead" << std::endl;
      return ERROR_LRC_ARRAY;
    }
    // 这里只交出外层数组，各层字段留待逐层解析。
    *description = json.get_array();
  } catch (json_spirit::Error_position &e) {
    *ss << "failed to parse layers='" << str << "'"
	<< " at line " << e.line_ << ", column " << e.column_
	<< " : " << e.reason_ << std::endl;
    // 语法异常转换为返回码，调用者无需捕获 JSON 解析异常。
    return ERROR_LRC_PARSE_JSON;
  }
  return 0;
}

// 按描述顺序追加层记录，将布局串与该层独立的插件配置关联。
int ErasureCodeLrc::layers_parse(const string &description_string,
				 json_spirit::mArray description,
				 ostream *ss)
{
  int position = 0;
  // 逐层跟踪从零开始的位置，供错误信息指明具体条目。
  for (vector<json_spirit::mValue>::iterator i = description.begin();
       i != description.end();
       ++i, position++) {
    // 每个层条目都要用子数组包住布局和可选参数。
    if (i->type() != json_spirit::array_type) {
      stringstream json_string;
      json_spirit::write(*i, json_string);
      *ss << "each element of the array "
	  << description_string << " must be a JSON array but "
	  << json_string.str() << " at position " << position
	  << " is of type " << i->type() << " instead" << std::endl;
      return ERROR_LRC_ARRAY;
    }
    // 提取本层字段，内部下标从零重新计算。
    json_spirit::mArray layer_json = i->get_array();
    ErasureCodeProfile profile;
    int index = 0;
    // 按字段下标解释内容，空数组不会触发创建层记录的分支。
    for (vector<json_spirit::mValue>::iterator j = layer_json.begin();
	 j != layer_json.end();
	 ++j, ++index) {
      // 第一项用字符串逐列描述该层参与的分片。
      if (index == 0) {
	// 布局类型不符时尚未为当前条目追加层。
	if (j->type() != json_spirit::str_type) {
	  stringstream element;
	  json_spirit::write(*j, element);
	  *ss << "the first element of the entry "
	      << element.str() << " (first is zero) "
	      << position << " in " << description_string
	      << " is of type " << (*j).type() << " instead of string" << std::endl;
	  return ERROR_LRC_STR;
	}
	// 见到布局才创建层，后续可选参数写入刚追加的记录。
	layers.push_back(Layer(j->get_str()));
	Layer &layer = layers.back();
	layer.chunks_map = j->get_str();
      // 第二项若存在，必须能转成子插件的键值配置。
      } else if(index == 1) {
	Layer &layer = layers.back();
	// 拒绝字符串和对象以外的参数形式，避免按错误的类型取值。
	if (j->type() != json_spirit::str_type &&
	    j->type() != json_spirit::obj_type) {
	  stringstream element;
	  json_spirit::write(*j, element);
	  *ss << "the second element of the entry "
	      << element.str() << " (first is zero) "
	      << position << " in " << description_string
	      << " is of type " << (*j).type() << " instead of string or object"
	      << std::endl;
	  return ERROR_LRC_CONFIG_OPTIONS;
	}
	// 字符串形式交给通用配置解析器，生成的简写布局也走此路径。
	if (j->type() == json_spirit::str_type) {
	  // 解析结果直接写入本层配置，供建层阶段补充默认值。
	  int err = get_json_str_map(j->get_str(), *ss, &layer.profile);
	  // 保留通用解析器的错误码，不再读取后续层。
	  if (err)
	    return err;
	// 对象形式直接枚举键值，不再解析一遍文本。
	} else if (j->type() == json_spirit::obj_type) {
	  json_spirit::mObject o = j->get_obj();

	  // 每个属性都按字符串值读取，这里没有将数值隐式转成字符串。
	  for (map<string, json_spirit::mValue>::iterator i = o.begin();
	       i != o.end();
	       ++i) {
	    layer.profile[i->first] = i->second.get_str();
	  }
	}
      } else {
	  // ignore trailing elements
      }
    }
  }
  return 0;
}

// 把各层布局编成编号表，并为每层创建独立的编解码接口。
int ErasureCodeLrc::layers_init(ostream *ss)
{
  // 外层工厂运行时注册表查找锁已释放，可再次按子插件名称查找。
  ErasureCodePluginRegistry &registry = ErasureCodePluginRegistry::instance();
  // 按描述顺序建层，前面已创建的接口由各自的层持有。
  for (unsigned int i = 0; i < layers.size(); i++) {
    Layer &layer = layers[i];
    int position = 0;
    // 每个字符都占用一个全局位置，包括本层忽略的占位符。
    for(std::string::iterator it = layer.chunks_map.begin();
	it != layer.chunks_map.end();
	++it) {
      // 大写 D 表示本层输入，可能是上层生成的校验片。
      if (*it == 'D')
	layer.data.push_back(position);
      // 小写 c 标记本层生成的校验位置。
      if (*it == 'c')
	layer.coding.push_back(position);
      // 两套接口各保留一份成员集合，方便按全局编号求交集和差集。
      if (*it == 'c' || *it == 'D') {
        layer.chunks_as_set.insert(position);
        layer.chunks_as_shard_set.insert(shard_id_t(position));
      }
      // 未参与运算的位置同样推进列号，保证跨层对齐。
      position++;
    }
    // 子插件要求数据在前、校验在后，拼接后即可按层内下标回查全局位置。
    layer.chunks = layer.data;
    layer.chunks.insert(layer.chunks.end(),
			layer.coding.begin(), layer.coding.end());
    // 未显式提供数据片数时，按本层输入位置计数。
    if (layer.profile.find("k") == layer.profile.end())
      layer.profile["k"] = stringify(layer.data.size());
    // 校验片数也只在缺省时推导，显式值不会在这里被改写。
    if (layer.profile.find("m") == layer.profile.end())
      layer.profile["m"] = stringify(layer.coding.size());
    // 未指定子插件时使用 ISA 实现。
    if (layer.profile.find("plugin") == layer.profile.end())
      layer.profile["plugin"] = "isa";
    // 算法缺省时填入范德蒙德矩阵形式的里德所罗门编码。
    if (layer.profile.find("technique") == layer.profile.end())
      layer.profile["technique"] = "reed_sol_van";
    // 以本层参数和外层加载目录创建接口，成功后由该层持有引用。
    int err = registry.factory(layer.profile["plugin"],
			       directory,
			       layer.profile,
			       &layer.erasure_code,
			       ss);
    // 某层加载失败就停止，外层工厂销毁实例时会一并释放先前各层。
    if (err)
      return err;
  }
  return 0;
}

// 校验各层是否共用同一全局位置空间，不在此推断跨层依赖是否可解。
int ErasureCodeLrc::layers_sanity_checks(const string &description_string,
					 ostream *ss) const
{
  int position = 0;

  // 至少要有一层，片长和最小粒度查询都会访问首层。
  if (layers.size() < 1) {
    *ss << "layers parameter has " << layers.size()
	<< " which is less than the minimum of one. "
	<< description_string << std::endl;
    return ERROR_LRC_LAYERS_COUNT;
  }
  // 每层都要为不参与运算的位置保留占位符。
  for (vector<Layer>::const_iterator layer = layers.begin();
       layer != layers.end();
       ++layer) {
    // 长度不等时无法逐列对齐，当前错误信息中的位置变量未随循环递增。
    if (chunk_count != layer->chunks_map.length()) {
      *ss << "the first element of the array at position "
	  << position << " (starting from zero) "
	  << " is the string '" << layer->chunks_map
	  << " found in the layers parameter "
	  << description_string << ". It is expected to be "
	  << chunk_count << " characters long but is "
	  << layer->chunks_map.length() << " characters long instead "
	  << std::endl;
      return ERROR_LRC_MAPPING_SIZE;
    }
  }
  return 0;
}

// 先建立全局分片顺序，再解析独立于子插件的放置参数。
int ErasureCodeLrc::parse(ErasureCodeProfile &profile,
			  ostream *ss)
{
  // 基类把映射中的数据位置排在前面，其余位置随后追加。
  int r = ErasureCode::parse(profile, ss);
  // 全局映射解析报错时不再读取规则。
  if (r)
    return r;

  // 规则配置的错误直接交回初始化入口。
  return parse_rule(profile, ss);
}

// 字符串缺省值与下方整数哨兵对应，显式负一也按缺省处理。
const string ErasureCodeLrc::DEFAULT_KML("-1");

// 将数据片数、全局校验片数和局部组宽度展开成逐位置的布局。
int ErasureCodeLrc::parse_kml(ErasureCodeProfile &profile,
			      ostream *ss)
{
  // 此时只可能读到已有映射，基类按追加方式保存，初始化稍后还会再解析一次。
  int err = ErasureCode::parse(profile, ss);
  const int DEFAULT_INT = -1;
  int k, m, l;
  // 连续转换三项并累积错误，缺省的参数用负一标识。
  err |= to_int("k", profile, &k, DEFAULT_KML, ss);
  err |= to_int("m", profile, &m, DEFAULT_KML, ss);
  err |= to_int("l", profile, &l, DEFAULT_KML, ss);

  // 三项都缺省时沿用显式布局，同时保留此前的转换错误。
  if (k == DEFAULT_INT && m == DEFAULT_INT && l == DEFAULT_INT)
    return err;

  // 只给出部分参数无法确定分组方式，直接返回组合错误。
  if ((k != DEFAULT_INT || m != DEFAULT_INT || l != DEFAULT_INT) &&
      (k == DEFAULT_INT || m == DEFAULT_INT || l == DEFAULT_INT)) {
    *ss << "All of k, m, l must be set or none of them in "
	<< profile << std::endl;
    return ERROR_LRC_ALL_OR_NOTHING;
  }

  // 简写同时决定全局位置、各层角色和放置步骤。
  const char *generated[] = { "mapping",
			      "layers",
			      "crush-steps" };

  // 逐项检查是否混入显式配置，即使键值为空也视为冲突。
  for (int i = 0; i < 3; i++) {
    if (profile.count(generated[i])) {
      *ss << "The " << generated[i] << " parameter cannot be set "
	  << "when k, m, l are set in " << profile << std::endl;
      return ERROR_LRC_GENERATED;
    }
  }

  // 每组含 l 个全局层分片，先排除零除数，再检查能否均分。
  if (l == 0 || (k + m) % l) {
    *ss << "k + m must be a multiple of l in "
	<< profile << std::endl;
    return ERROR_LRC_K_M_MODULO;
  }

  // 组数按数据片与全局校验片之和计算，尚未计入额外的局部校验片。
  int local_group_count = (k + m) / l;

  // 每组必须分到相同数量的原始数据片。
  if (k % local_group_count) {
    *ss << "k must be a multiple of (k + m) / l in "
	<< profile << std::endl;
    return ERROR_LRC_K_MODULO;
  }

  // 全局校验片也要在各组间均分。
  if (m % local_group_count) {
    *ss << "m must be a multiple of (k + m) / l in "
	<< profile << std::endl;
    return ERROR_LRC_M_MODULO;
  }

  string mapping;
  // 全局映射每组先标数据，再为全局校验和一片局部校验留位。
  for (int i = 0; i < local_group_count; i++) {
    mapping += string(k / local_group_count, 'D') +
      string(m / local_group_count, '_') + "_";
  }
  // 此映射决定原始数据分片到全局位置的顺序。
  profile["mapping"] = mapping;

  string layers = "[ ";

  // global layer
  layers += " [ \"";
  // 全局层跨组编码，每组的末位留给局部层填写。
  for (int i = 0; i < local_group_count; i++) {
    layers += string(k / local_group_count, 'D') +
      string(m / local_group_count, 'c') + "_";
  }
  layers += "\", \"\" ],";

  // local layers
  // 每个局部组各生成一层，组外位置不参与本层计算。
  for (int i = 0; i < local_group_count; i++) {
    layers += " [ \"";
    // 按全局组序拼接各段，确保同一列始终对应同一片。
    for (int j = 0; j < local_group_count; j++) {
      // 本组将全局校验片也当作输入，用前 l 片生成末位局部校验。
      if (i == j)
	layers += string(l, 'D') + "c";
      else
	// 其他组连同局部校验位置一起跳过，保持各层等宽。
	layers += string(l + 1, '_');
    }
    layers += "\", \"\" ],";
  }
  // 生成的描述与手写层配置共用后续解析流程。
  profile["layers"] = layers + "]";

  ErasureCodeProfile::const_iterator parameter;
  string rule_locality;
  // 查找承载一个局部组的上层故障域，未指定时不分组放置。
  parameter = profile.find("crush-locality");
  if (parameter != profile.end())
    rule_locality = parameter->second;
  // 组内叶设备默认按主机隔离，允许配置另一个故障域类型。
  string rule_failure_domain = "host";
  parameter = profile.find("crush-failure-domain");
  if (parameter != profile.end())
    rule_failure_domain = parameter->second;

  // 指定局部性后，用两级选择替换构造时的单级默认步骤。
  if (rule_locality != "") {
    rule_steps.clear();
    // 先按组数选择上层桶，每个桶承载一个局部组。
    rule_steps.push_back(Step("choose", rule_locality,
				 local_group_count));
    // 每组还需放置一片局部校验，因此叶设备数比 l 多一。
    rule_steps.push_back(Step("chooseleaf", rule_failure_domain,
				 l + 1));
  // 只有叶级故障域时按整个结果集选择，两项均空则保留原步骤。
  } else if (rule_failure_domain != "") {
    rule_steps.clear();
    rule_steps.push_back(Step("chooseleaf", rule_failure_domain, 0));
  }

  // 返回开头累计的解析状态，生成布局不会清除先前的转换错误。
  return err;
}

// 读取 LRC 自己的放置参数，只有显式步骤才替换现有选择顺序。
int ErasureCodeLrc::parse_rule(ErasureCodeProfile &profile,
				  ostream *ss)
{
  int err = 0;
  // 未给出根名时从默认根开始选择。
  err |= to_string("crush-root", profile,
		   &rule_root,
		   "default", ss);
  // 设备类缺省为空，建规则时将直接使用原根。
  err |= to_string("crush-device-class", profile,
		   &rule_device_class,
		   "", ss);
  // 基本参数出错时保留已有步骤并终止解析。
  if (err) {
    return err;
  }
  // 未提供自定义数组时继续使用构造或简写阶段设置的步骤。
  if (profile.count("crush-steps") != 0) {
    // 显式配置整体替换旧步骤，解析出错也不会恢复原列表。
    rule_steps.clear();
    string str = profile.find("crush-steps")->second;
    json_spirit::mArray description;
    try {
      json_spirit::mValue json;
      // 先解析完整文本，语法错误由异常分支报告行列。
      json_spirit::read_or_throw(str, json);

      // 顶层必须按执行顺序列出选择步骤。
      if (json.type() != json_spirit::array_type) {
	*ss << "crush-steps='" << str
	    << "' must be a JSON array but is of type "
	    << json.type() << " instead" << std::endl;
	return ERROR_LRC_ARRAY;
      }
      // 只有类型正确才能提取步骤数组。
      description = json.get_array();
    } catch (json_spirit::Error_position &e) {
      *ss << "failed to parse crush-steps='" << str << "'"
	  << " at line " << e.line_ << ", column " << e.column_
	  << " : " << e.reason_ << std::endl;
      // 将带位置的解析异常转换为插件配置错误。
      return ERROR_LRC_PARSE_JSON;
    }

    int position = 0;
    // 按出现顺序逐步追加，位置从零开始用于定位错误项。
    for (vector<json_spirit::mValue>::iterator i = description.begin();
	 i != description.end();
	 ++i, position++) {
      // 每步必须单独成数组，不能把操作名直接放在顶层。
      if (i->type() != json_spirit::array_type) {
	stringstream json_string;
	json_spirit::write(*i, json_string);
	*ss << "element of the array "
	    << str << " must be a JSON array but "
	    << json_string.str() << " at position " << position
	    << " is of type " << i->type() << " instead" << std::endl;
	return ERROR_LRC_ARRAY;
      }
      // 将本步的操作、类型和数量交给位置解析器。
      int r = parse_rule_step(str, i->get_array(), ss);
      // 某一步失败即停止，防止继续追加后续步骤。
      if (r)
	return r;
    }
  }
  return 0;
}

// 按位置解释单步数组，只检查实际出现的前三个字段。
int ErasureCodeLrc::parse_rule_step(const string &description_string,
				       json_spirit::mArray description,
				       ostream *ss)
{
  stringstream json_string;
  // 保留本步的文本，出错时可以在完整配置中定位。
  json_spirit::write(description, json_string);
  string op;
  string type;
  // 省略数量时沿用零，交给 CRUSH 按结果数解释。
  int n = 0;
  int position = 0;
  // 遍历已有字段，多出的尾部字段不会写入步骤。
  for (vector<json_spirit::mValue>::iterator i = description.begin();
       i != description.end();
       ++i, position++) {
    // 前两项分别是操作名和桶类型名，必须能按字符串读取。
    if ((position == 0 || position == 1) &&
	i->type() != json_spirit::str_type) {
      *ss << "element " << position << " of the array "
	  << json_string.str() << " found in " << description_string
	  << " must be a JSON string but is of type "
	  << i->type() << " instead" << std::endl;
      // 按出错位置区分操作字段和类型字段。
      return position == 0 ? ERROR_LRC_RULE_OP : ERROR_LRC_RULE_TYPE;
    }
    // 第三项若存在必须是整数，此处不限定正负。
    if (position == 2 && i->type() != json_spirit::int_type) {
      *ss << "element " << position << " of the array "
	  << json_string.str() << " found in " << description_string
	  << " must be a JSON int but is of type "
	  << i->type() << " instead" << std::endl;
      return ERROR_LRC_RULE_N;
    }

    // 原样保存操作名，建规则时才区分是否为 chooseleaf。
    if (position == 0)
      op = i->get_str();
    // 目标类型名留待有具体 CRUSH 图时再查编号。
    if (position == 1)
      type = i->get_str();
    // 选择数量直接作为步骤参数保留。
    if (position == 2)
      n = i->get_int();
  }
  // 没有额外的数组长度检查，缺少的名称仍为空字符串。
  rule_steps.push_back(Step(op, type, n));
  return 0;
}

// 把简写和显式配置汇入同一套建层流程，任一步失败都交由工厂清理实例。
int ErasureCodeLrc::init(ErasureCodeProfile &profile,
			 ostream *ss)
{
  int r;

  // 先展开简写，后续解析才能看到生成的映射和层描述。
  r = parse_kml(profile, ss);
  // 参数冲突或分组约束不成立时停止，不能用不完整的布局建层。
  if (r)
    return r;

  // 使用展开后的配置建立全局编号映射和放置规则。
  r = parse(profile, ss);
  // 规则解析失败时尚未创建任何子插件。
  if (r)
    return r;

  json_spirit::mArray description;
  // 先检查层描述存在且为数组，再访问原始文本。
  r = layers_description(profile, &description, ss);
  // 直接保留缺键、语法错误和顶层类型错误的区别。
  if (r)
    return r;

  // 保留原串，便于后续按配置内容定位具体层。
  string description_string = profile.find("layers")->second;

  dout(10) << "init(" << description_string << ")" << dendl;

  // 把各层的布局串和插件参数分开保存。
  r = layers_parse(description_string, description, ss);
  // 已追加的部分层不会在解析失败后继续初始化。
  if (r)
    return r;

  // 根据层内角色生成索引并加载各自的子插件。
  r = layers_init(ss);
  // 子插件创建失败时向工厂传回原错误码。
  if (r)
    return r;

  // 还需全局映射来区分原始数据和被局部层当作输入的校验片。
  if (profile.count("mapping") == 0) {
    *ss << "the 'mapping' profile is missing from " << profile;
    return ERROR_LRC_MAPPING;
  }
  string mapping = profile.find("mapping")->second;
  // 全局 D 的数量决定原始条带如何分片。
  data_chunk_count = count(begin(mapping), end(mapping), 'D');
  // 所有占位符都计入全局片数，局部校验位置也占一个编号。
  chunk_count = mapping.length();

  // 有了全局宽度后才能校验各层能否按相同位置对齐。
  r = layers_sanity_checks(description_string, ss);
  // 空层列表或任一宽度不符都会阻止工厂交出实例。
  if (r)
    return r;

  //
  // When initialized with kml, the profile parameters
  // that were generated should not be stored because
  // they would otherwise be exposed to the caller.
  //
  // 以非缺省的 l 识别简写，保留已建好的内部索引并移除临时配置项。
  if (profile.find("l") != profile.end() &&
      profile.find("l")->second != DEFAULT_KML) {
    profile.erase("mapping");
    profile.erase("layers");
  }
  // 基类成功时保存对外配置，此处未转发其返回码，注册表还会比对配置。
  ErasureCode::init(profile, ss);
  return 0;
}

// 旧接口按有序整数集合筛出请求中不能直接读取的位置。
set<int> ErasureCodeLrc::get_erasures(const set<int> &want,
				      const set<int> &available) const
{
  set<int> result;
  // 差集只保留目标中的缺口，与目标无关的故障不计入结果。
  set_difference(want.begin(), want.end(),
		 available.begin(), available.end(),
		 inserter(result, result.end()));
  return result;
}

// 分片集合接口同样只返回请求范围内的缺片。
shard_id_set ErasureCodeLrc::get_erasures(const shard_id_set &want,
				      const shard_id_set &available) const
{
  // 从目标集合扣除当前可用位置，无需遍历其他分片。
  return shard_id_set::difference(want, available);
}

// 单片大小由首层按条带字节宽度计算，简写布局的首层是全局层。
unsigned int ErasureCodeLrc::get_chunk_size(unsigned int stripe_width) const
{
  // 后续局部层复用这些分片，不再按各组的数据片数重新切分。
  return layers.front().erasure_code->get_chunk_size(stripe_width);
}

// 对外报告首层插件支持的最小校验片更新粒度。
size_t ErasureCodeLrc::get_minimum_granularity()
{
  // 此处直接采用首层字节粒度，没有跨层合并对齐要求。
  return layers.front().erasure_code->get_minimum_granularity();
}

void p(const shard_id_set &s) { cerr << s; } // for gdb

// 旧整数接口先推演只读目标相关层的方案，无法满足时再考虑全部层。
[[deprecated]]
int ErasureCodeLrc::_minimum_to_decode(const set<int> &want_to_read,
				       const set<int> &available_chunks,
				       set<int> *minimum)
{
  dout(20) << __func__ << " want_to_read " << want_to_read
	   << " available_chunks " << available_chunks << dendl;
  {
    // 保留最初的缺片全集，用来从最终读取计划中剔除不能直接取得的位置。
    set<int> erasures_total;
    // 另记推演过程中尚未恢复的缺片，供跨层更新。
    set<int> erasures_not_recovered;
    // 目标缺片决定能否提前接受当前方案。
    set<int> erasures_want;
    // 逐个检查条带内的位置，只有不可用片才进入缺片集合。
    for (unsigned int i = 0; i < get_chunk_count(); ++i) {
      if (available_chunks.count(i) == 0) {
	erasures_total.insert(i);
	erasures_not_recovered.insert(i);
	// 从全部缺口中标出本次确实需要返回的部分。
	if (want_to_read.count(i) != 0)
	  erasures_want.insert(i);
      }
    }

    //
    // Case 1:
    //
    // When no chunk is missing there is no need to read more than what
    // is wanted.
    //
    // 即使其他片不可用，只要请求全部命中就可以直接读。
    if (erasures_want.empty()) {
      *minimum = want_to_read;
      dout(20) << __func__ << " minimum == want_to_read == "
	       << want_to_read << dendl;
      return 0;
    }

    //
    // Case 2:
    //
    // Try to recover erasures with as few chunks as possible.
    //
    // 逆序先检查局部组，已推演恢复的位置可降低全局层的缺片数。
    for (vector<Layer>::reverse_iterator i = layers.rbegin();
	 i != layers.rend();
	 ++i) {
      //
      // If this layer has no chunk that we want, skip it.
      //
      set<int> layer_want;
      // 取本层与请求的交集，避免为无关局部组增加读取。
      set_intersection(want_to_read.begin(), want_to_read.end(),
		       i->chunks_as_set.begin(), i->chunks_as_set.end(),
		       inserter(layer_want, layer_want.end()));
      // 第一轮不尝试借助与目标无交集的层。
      if (layer_want.empty())
	continue;
      //
      // Are some of the chunks we want missing ?
      //
      set<int> layer_erasures;
      // 只保留尚未由其他层解决的目标缺口。
      set_intersection(layer_want.begin(), layer_want.end(),
		       erasures_want.begin(), erasures_want.end(),
		       inserter(layer_erasures, layer_erasures.end()));
      set<int> layer_minimum;
      // 本层目标已可用或已计划恢复，无须加入额外的辅助片。
      if (layer_erasures.empty()) {
	//
	// The chunks we want are available, this is the minimum we need
	// to read.
	//
	layer_minimum = layer_want;
      } else {
	set<int> erasures;
	// 校验能力要和本层所有未恢复的片比较，不能只数目标缺片。
	set_intersection(i->chunks_as_set.begin(), i->chunks_as_set.end(),
			 erasures_not_recovered.begin(), erasures_not_recovered.end(),
			 inserter(erasures, erasures.end()));

	// 缺口过多就保留原状态，让其他层继续推演。
	if (erasures.size() > i->erasure_code->get_coding_chunk_count()) {
	  //
	  // There are too many erasures for this layer to recover: skip
	  // it and hope that an upper layer will be do better.
	  //
	  continue;
	} else {
	  //
	  // Get all available chunks in that layer to recover the
	  // missing one(s).
	  //
	  // 选取本层当前可用的全部片，其中可能含先前推演出的中间结果。
	  set_difference(i->chunks_as_set.begin(), i->chunks_as_set.end(),
			 erasures_not_recovered.begin(), erasures_not_recovered.end(),
			 inserter(layer_minimum, layer_minimum.end()));
	  //
	  // Chunks recovered by this layer are removed from the list of
	  // erasures so that upper levels do not attempt to recover
	  // them.
	  //
	  // 按本层可补齐的全部位置同步缩小未恢复集合和目标缺口。
	  for (set<int>::const_iterator j = erasures.begin();
	       j != erasures.end();
	       ++j) {
	    erasures_not_recovered.erase(*j);
	    erasures_want.erase(*j);
	  }
	}
      }
      // 合并各层的输入需求，共用片只需读取一次。
      minimum->insert(layer_minimum.begin(), layer_minimum.end());
    }
    // 仅当全部请求都能满足时才采用这一轮的方案。
    if (erasures_want.empty()) {
      // 补回原本就可直读的目标，防止跳过某层时漏读。
      minimum->insert(want_to_read.begin(), want_to_read.end());
      // 中间结果没有可读来源，必须从实际读取集合中删除所有原始缺片。
      for (set<int>::const_iterator i = erasures_total.begin();
	   i != erasures_total.end();
	   ++i) {
	if (minimum->count(*i))
	  minimum->erase(*i);
      }
      dout(20) << __func__ << " minimum = " << *minimum << dendl;
      return 0;
    }
  }

  {
    //
    // Case 3:
    //
    // The previous strategy failed to recover from all erasures.
    //
    // Try to recover as many chunks as possible, even from layers
    // that do not contain chunks that we want, in the hope that it
    // will help the upper layers.
    //
    // 放弃第一轮的推演状态，从原始可用集合重新计算缺口。
    set<int> erasures_total;
    for (unsigned int i = 0; i < get_chunk_count(); ++i) {
      if (available_chunks.count(i) == 0)
	erasures_total.insert(i);
    }

    // 这次遍历所有层，即使不含目标也可能为全局层补出一个输入。
    for (vector<Layer>::reverse_iterator i = layers.rbegin();
	 i != layers.rend();
	 ++i) {
      set<int> layer_erasures;
      // 每层都以此前各层消除缺口后的状态为准。
      set_intersection(i->chunks_as_set.begin(), i->chunks_as_set.end(),
		       erasures_total.begin(), erasures_total.end(),
		       inserter(layer_erasures, layer_erasures.end()));
      //
      // If this layer has no erasure, skip it
      //
      // 已齐全的层无法再减少缺片数。
      if (layer_erasures.empty())
	continue;

      // 只在缺片数落入本层可恢复范围时消除该层缺口。
      if (layer_erasures.size() > 0 &&
	  layer_erasures.size() <= i->erasure_code->get_coding_chunk_count()) {
	//
	// chunks recovered by this layer are removed from the list of
	// erasures so that upper levels know they can rely on their
	// availability
	//
	// 逐片更新剩余缺口，本轮不再追踪最少读取来源。
	for (set<int>::const_iterator j = layer_erasures.begin();
	     j != layer_erasures.end();
	     ++j) {
	  erasures_total.erase(*j);
	}
      }
    }
    // 兜底条件要求整个条带可恢复，比只满足目标更严格。
    if (erasures_total.empty()) {
      //
      // Do not try to be smart about what chunks are necessary to
      // recover, use all available chunks.
      //
      // 全量读取覆盖第一轮可能留下的部分计划。
      *minimum = available_chunks;
      dout(20) << __func__ << " minimum == available_chunks == "
	       << available_chunks << dendl;
      return 0;
    }
  }

  derr << __func__ << " not enough chunks in " << available_chunks
       << " to read " << want_to_read << dendl;
  // 两轮均未找到可接受的方案，调用者不能使用残留的读取集合。
  return -EIO;
}

// 为分片读取选择来源，这里只推演修复依赖，不执行设备读取或解码。
int ErasureCodeLrc::_minimum_to_decode(const shard_id_set &want_to_read,
				       const shard_id_set &available_chunks,
				       shard_id_set *minimum)
{
  dout(20) << __func__ << " want_to_read " << want_to_read
	   << " available_chunks " << available_chunks << dendl;
  {
    // 初始缺片集合在整个首轮保持不变，最终用来过滤无法下发的读请求。
    shard_id_set erasures_total;
    // 记录还不能用作后续层输入的位置，随推演逐层缩小。
    shard_id_set erasures_not_recovered;
    // 单独跟踪未满足的请求，以免无关故障阻止直接读取。
    shard_id_set erasures_want;
    // 扫描全局分片编号，按可用性区分初始缺口和可读来源。
    for (shard_id_t i; i < get_chunk_count(); ++i) {
      if (available_chunks.count(i) == 0) {
	erasures_total.insert(i);
	erasures_not_recovered.insert(i);
	// 只有也被请求的缺片才会阻止直接读取。
	if (want_to_read.count(i) != 0)
	  erasures_want.insert(i);
      }
    }

    //
    // Case 1:
    //
    // When no chunk is missing there is no need to read more than what
    // is wanted.
    //
    // 目标全在可用集合时直接返回原请求，不为其他缺片安排修复。
    if (erasures_want.empty()) {
      *minimum = want_to_read;
      dout(20) << __func__ << " minimum == want_to_read == "
	       << want_to_read << dendl;
      return 0;
    }

    //
    // Case 2:
    //
    // Try to recover erasures with as few chunks as possible.
    //
    // 按布局逆序寻找可解的层，简写布局优先使用局部校验。
    for (vector<Layer>::reverse_iterator i = layers.rbegin();
	 i != layers.rend();
	 ++i) {
      //
      // If this layer has no chunk that we want, skip it.
      //
      shard_id_set layer_want;
      // 先找本层负责的请求位置，包括原本就能直读的部分。
      layer_want = shard_id_set::intersection(want_to_read, i->chunks_as_shard_set);
      // 首轮忽略不含目标的层，减少额外读取。
      if (layer_want.empty())
	continue;
      //
      // Are some of the chunks we want missing ?
      //
      // 扣除先前层已计划恢复的目标，只检查本层尚未满足的部分。
      shard_id_set layer_erasures = shard_id_set::intersection(layer_want, erasures_want);

      shard_id_set layer_minimum;
      // 没有目标缺口时无需为该层增加辅助输入。
      if (layer_erasures.empty()) {
	//
	// The chunks we want are available, this is the minimum we need
	// to read.
	//
	layer_minimum = layer_want;
      } else {
        // 计算本层实际缺口时也要计入未被请求的缺片。
        shard_id_set erasures = shard_id_set::intersection(i->chunks_as_shard_set, erasures_not_recovered);

	// 超过子插件的校验片数就跳过本层，不改变已选的来源。
	if (erasures.size() > i->erasure_code->get_coding_chunk_count()) {
	  //
	  // There are too many erasures for this layer to recover: skip
	  // it and hope that an upper layer will be do better.
	  //
	  continue;
	} else {
	  //
	  // Get all available chunks in that layer to recover the
	  // missing one(s).
	  //
	  // 把本层可用片都作为候选输入，其中也包含推演可得的中间片。
	  layer_minimum = shard_id_set::difference(i->chunks_as_shard_set, erasures_not_recovered);
	  //
	  // Chunks recovered by this layer are removed from the list of
	  // erasures so that upper levels do not attempt to recover
	  // them.
	  //
	  // 一旦本层可解，就把该层所有缺片视作后续层可用的输入。
	  for (shard_id_set::const_iterator j = erasures.begin();
	       j != erasures.end();
	       ++j) {
	    erasures_not_recovered.erase(*j);
	    // 同步消去已覆盖的目标，避免后续层为同一目标再选辅助片。
	    erasures_want.erase(*j);
	  }
	}
      }
      // 各层来源取并集，重复引用的全局分片只读一次。
      minimum->insert(layer_minimum);
    }
    // 全部目标可达才将候选输入整理为实际读取计划。
    if (erasures_want.empty()) {
      // 补齐原本可直接读取的请求位置。
      minimum->insert(want_to_read);
      // 逐个剔除初始缺片，这些位置只能在读回后计算出来。
      for (shard_id_set::const_iterator i = erasures_total.begin();
	   i != erasures_total.end();
	   ++i) {
	if (minimum->count(*i))
	  minimum->erase(*i);
      }
      dout(20) << __func__ << " minimum = " << *minimum << dendl;
      return 0;
    }
  }

  {
    //
    // Case 3:
    //
    // The previous strategy failed to recover from all erasures.
    //
    // Try to recover as many chunks as possible, even from layers
    // that do not contain chunks that we want, in the hope that it
    // will help the upper layers.
    //
    // 首轮未覆盖全部请求，按最初的可用片重建缺口集合。
    shard_id_set erasures_total;
    for (shard_id_t i; i < get_chunk_count(); ++i) {
      if (available_chunks.count(i) == 0)
	erasures_total.insert(i);
    }

    // 放宽层选择条件，让不含目标的局部组也能为全局层提供中间片。
    for (vector<Layer>::reverse_iterator i = layers.rbegin();
	 i != layers.rend();
	 ++i) {
      // 求本层与当前剩余缺口的交集，复用先前层推演的成果。
      shard_id_set layer_erasures = shard_id_set::intersection(i->chunks_as_shard_set, erasures_total);

      // If this layer has no erasure, skip it
      //
      // 没有缺口的层无需消耗校验能力。
      if (layer_erasures.empty())
	continue;

      // 缺片数不超过本层校验片数才视为整层可恢复。
      if (layer_erasures.size() > 0 &&
	  layer_erasures.size() <= i->erasure_code->get_coding_chunk_count()) {
	//
	// chunks recovered by this layer are removed from the list of
	// erasures so that upper levels know they can rely on their
	// availability
	//
	// 消除本层覆盖的缺口，供逆序遍历中的下一层使用。
	for (shard_id_set::const_iterator j = layer_erasures.begin();
	     j != layer_erasures.end();
	     ++j) {
	  erasures_total.erase(*j);
	}
      }
    }
    // 兜底推演必须消除所有缺口，不能仅凭目标可恢复就通过。
    if (erasures_total.empty()) {
      //
      // Do not try to be smart about what chunks are necessary to
      // recover, use all available chunks.
      //
      // 使用全部可用来源覆盖首轮计划，因此结果不保证片数最少。
      *minimum = available_chunks;
      dout(20) << __func__ << " minimum == available_chunks == "
	       << available_chunks << dendl;
      return 0;
    }
  }

  derr << __func__ << " not enough chunks in " << available_chunks
       << " to read " << want_to_read << dendl;
  // 仍有缺口时通知上层当前来源不足，失败时不应消费部分计划。
  return -EIO;
}

// 旧接口在同一张表内周转缓冲区，使前一层的校验结果可供后一层读取。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCodeLrc::encode_chunks(const set<int> &want_to_encode,
				  map<int, bufferlist> *encoded)
{
  // 从末层向前找能独自覆盖全部请求位置的层。
  unsigned int top = layers.size();
  for (vector<Layer>::reverse_iterator i = layers.rbegin();
       i != layers.rend();
       ++i) {
    // 每检查一层就把起点前移，遍历完仍未命中时自然回到首层。
    --top;
    // 这里只比较请求集合，调用者还需为该层备好输入。
    if (includes(i->chunks_as_set.begin(), i->chunks_as_set.end(),
		 want_to_encode.begin(), want_to_encode.end()))
      break;
  }

  // 从选中的起点顺序执行到末层，保留后续局部校验所需的依赖顺序。
  for (unsigned int i = top; i < layers.size(); ++i) {
    const Layer &layer = layers[i];
    set<int> layer_want_to_encode;
    map<int, bufferlist> layer_encoded;
    int j = 0;
    // 遍历按数据在前、校验在后排列的全局位置，逐个分配层内编号。
    for (const auto& c : layer.chunks) {
      // 交换缓冲链表的归属，避免按层复制整片内容。
      std::swap(layer_encoded[j], (*encoded)[c]);
      // 只把本层覆盖的请求位置翻译成子插件的目标编号。
      if (want_to_encode.find(c) != want_to_encode.end())
	layer_want_to_encode.insert(j);
      j++;
    }
    // 子插件在层内缓冲表上生成校验片。
    int err = layer.erasure_code->encode_chunks(layer_want_to_encode,
						&layer_encoded);
    j = 0;
    // 无论子插件是否成功，都先按原顺序把缓冲链表换回全局表。
    for (const auto& c : layer.chunks) {
      std::swap(layer_encoded[j++], (*encoded)[c]);
    }
    // 出错即停止后续层，换回缓冲区并不会撤销已经写入的字节。
    if (err) {
      derr << __func__ << " layer " << layer.chunks_map
	   << " failed with " << err << " trying to encode "
	   << layer_want_to_encode << dendl;
      return err;
    }
  }
  return 0;
}
END_IGNORE_DEPRECATED

// 分片接口按输入和输出位置共同确定编码起点，各层共享调用者的底层存储。
int ErasureCodeLrc::encode_chunks(const shard_id_map<bufferptr> &in,
                                  shard_id_map<bufferptr> &out)
{
  unsigned int chunk_size = 0;
  shard_id_set all_shards;
  // 借用可按编号索引的视图，后面只在确认键存在后取输入缓冲区。
  auto& nonconst_in = const_cast<shard_id_map<bufferptr>&>(in);

  // 收集本次切片的输入位置，以首个非零长度作为字节数基准。
  for (const auto& [shard, ptr] : in) {
    all_shards.insert(shard);
    if (chunk_size == 0) chunk_size = ptr.length();
    // 同一次运算中的其余输入必须与基准等长。
    else ceph_assert(chunk_size == ptr.length());
  }

  unsigned int top = layers.size();
  shard_id_set out_shards;
  // 另记输出位置并并入参与集合，避免起始层遗漏待写的校验片。
  for (const auto& [shard, ptr] : out) {
    out_shards.insert(shard);
    all_shards.insert(shard);
    // 输出也参与长度核对，输入为空时可以由输出确定片长。
    if (chunk_size == 0) chunk_size = ptr.length();
    else ceph_assert(chunk_size == ptr.length());
  }

  // 逆序查找同时覆盖输入和输出的最后一层。
  for (vector<Layer>::reverse_iterator i = layers.rbegin(); i != layers.rend(); ++i) {
    --top;
    // 找不到单层覆盖时，循环结束后从编号零开始编码。
    if (i->chunks_as_shard_set.includes(all_shards)) {
      break;
    }
  }

  // 正序执行余下各层，让局部层能引用已经写好的全局校验缓冲区。
  for (unsigned int i = top; i < layers.size(); ++i) {
    const Layer &layer = layers[i];
    // 两张临时表使用层内编号，容量按全局片数预留。
    shard_id_map<bufferptr> layer_in(get_chunk_count());
    shard_id_map<bufferptr> layer_out(get_chunk_count());
    shard_id_t j;
    // 即使某位置缺少缓冲区也递增层内编号，避免后续位置错位。
    for (const auto& c : layer.chunks) {
      // 仅转交调用者实际提供的输入，缺省位置由子插件解释。
      if (nonconst_in.contains(shard_id_t(c)))
        layer_in[j] = nonconst_in[shard_id_t(c)];
      // 输出按原表归类，即使该位置在局部层充当数据片也仍放在输出表。
      if (out.contains(shard_id_t(c)))
        layer_out[j] = out[shard_id_t(c)];
      ++j;
    }
    // 默认 ISA 按层内编号合并两张表，直接读写它们引用的字节。
    int err = layer.erasure_code->encode_chunks(layer_in, layer_out);
    
    // 子插件失败时原样返回错误，先前各层的写入仍留在输出缓冲区。
    if (err) {
      derr << __func__ << " layer " << layer.chunks_map
 	    << " failed with " << err << " trying to encode "
 	    << dendl;
      return err;
    }
  }
  return 0;
}

// 旧接口以原始输入确定缺片，随后从不断更新的解码表中复用恢复结果。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCodeLrc::decode_chunks(const set<int> &want_to_read,
				  const map<int, bufferlist> &chunks,
				  map<int, bufferlist> *decoded)
{
  set<int> available_chunks;
  set<int> erasures;
  // 扫描整个条带，未出现在输入表中的位置都参与缺片统计。
  for (unsigned int i = 0; i < get_chunk_count(); ++i) {
    // 原始可用集合保留到结束，便于出错时还原本次输入。
    if (chunks.count(i) != 0)
      available_chunks.insert(i);
    else
      erasures.insert(i);
  }

  // 目标缺片交集仅在某层成功解码后才更新。
  set<int> want_to_read_erasures;

  // 逆序使简写布局先尝试各局部组，再用全局校验补足剩余缺口。
  for (vector<Layer>::reverse_iterator layer = layers.rbegin();
       layer != layers.rend();
       ++layer) {
    set<int> layer_erasures;
    // 用本层覆盖范围筛选仍未恢复的位置，包括本次没有请求的片。
    set_intersection(layer->chunks_as_set.begin(), layer->chunks_as_set.end(),
		     erasures.begin(), erasures.end(),
		     inserter(layer_erasures, layer_erasures.end()));

    // 缺片数超过本层校验片数时保留缺口，交由后续层尝试。
    if (layer_erasures.size() >
	layer->erasure_code->get_coding_chunk_count()) {
      // skip because there are too many erasures for this layer to recover
    // 本层已经齐全，无需调用子插件。
    } else if(layer_erasures.size() == 0) {
      // skip because all chunks are already available
    } else {
      set<int> layer_want_to_read;
      map<int, bufferlist> layer_chunks;
      map<int, bufferlist> layer_decoded;
      int j = 0;
      // 按层内编号同时组织可读片、目标编号和完整的解码缓冲表。
      for (vector<int>::const_iterator c = layer->chunks.begin();
	   c != layer->chunks.end();
	   ++c) {
	//
	// Pick chunks from *decoded* instead of *chunks* to re-use
	// chunks recovered by previous layers. In other words
	// *chunks* does not change but *decoded* gradually improves
	// as more layers recover from erasures.
	//
	// 已恢复的位置与原始可用片一样可以作为本层输入。
	if (erasures.count(*c) == 0)
	  layer_chunks[j] = (*decoded)[*c];
	// 将全局读取目标限制到本层并转换为连续编号。
	if (want_to_read.count(*c) != 0)
	  layer_want_to_read.insert(j);
	// 缺失位置也要传入调用者为恢复预留的缓冲区。
	layer_decoded[j] = (*decoded)[*c];
	++j;
      }
      // 让子插件根据本层已知内容重建缺片。
      int err = layer->erasure_code->decode_chunks(layer_want_to_read,
						   layer_chunks,
						   &layer_decoded);
      // 实际计算失败时直接返回，不能把这一层标记为已恢复。
      if (err) {
	derr << __func__ << " layer " << layer->chunks_map
	     << " failed with " << err << " trying to decode "
	     << layer_want_to_read << " with " << available_chunks << dendl;
	return err;
      }
      j = 0;
      // 将子插件返回的整层缓冲表按全局位置写回。
      for (vector<int>::const_iterator c = layer->chunks.begin();
	   c != layer->chunks.end();
	   ++c) {
	(*decoded)[*c] = layer_decoded[j];
	++j;
	// 本层成功后，后续层可以依赖其覆盖的所有位置。
	erasures.erase(*c);
      }
      // 丢弃上轮交集，重新计算尚未满足的请求。
      want_to_read_erasures.clear();
      set_intersection(erasures.begin(), erasures.end(),
		       want_to_read.begin(), want_to_read.end(),
		       inserter(want_to_read_erasures, want_to_read_erasures.end()));
      // 请求已满足即可结束，允许仍有无关位置缺失。
      if (want_to_read_erasures.size() == 0)
	break;
    }
  }

  // 若所有层都被跳过，交集仍为初始空集，此处不会报错。
  if (want_to_read_erasures.size() > 0) {
    derr << __func__ << " want to read " << want_to_read
	 << " with available_chunks = " << available_chunks
	 << " end up being unable to read " << want_to_read_erasures << dendl;
    return -EIO;
  } else {
    return 0;
  }
}
END_IGNORE_DEPRECATED

// 分片接口用输出表标识待恢复位置，按层将恢复出的字节留在原缓冲区。
int ErasureCodeLrc::decode_chunks(const shard_id_set &want_to_read,
                                  shard_id_map<bufferptr> &in,
                                  shard_id_map<bufferptr> &out)
{
  shard_id_set available_chunks;
  shard_id_set erasures;
  unsigned int chunk_size = 0;

  // 记录原始输入位置并核对同一切片内各片的字节数。
  for (const auto& [shard, ptr] : in) {
    if (chunk_size == 0) chunk_size = ptr.length();
    else ceph_assert(chunk_size == ptr.length());
    available_chunks.insert(shard);
  }

  // 对输出沿用相同长度约束，尚无基准时用输出长度建立基准。
  for (const auto& [shard, ptr] : out) {
    if (chunk_size == 0) {
      chunk_size = ptr.length();
    } else {
      ceph_assert(chunk_size == ptr.length());
    }
    // 只有列入输出表的位置才计入这条路径的缺片集合。
    erasures.insert(shard);
  }

  // 初始交集为空，只有执行过成功的层解码才会重算。
  shard_id_set want_to_read_erasures;

  // 从末层开始，让局部修复的结果有机会成为全局层的输入。
  for (vector<Layer>::reverse_iterator layer = layers.rbegin();
       layer != layers.rend();
       ++layer) {
    // 每轮只计算本层仍需填充的输出位置。
    shard_id_set layer_erasures = shard_id_set::intersection(layer->chunks_as_shard_set, erasures);

    // 超出子插件校验能力时不改缺片集合，继续检查其他层。
    if (layer_erasures.size() >
	layer->erasure_code->get_coding_chunk_count()) {
      // skip because there are too many erasures for this layer to recover
    // 没有待填位置的层也不会触发目标交集检查。
    } else if(layer_erasures.size() == 0) {
      // skip because all chunks are already available
    } else {
      // 此路径传给子插件的目标集合保持为空，具体待写位置由层内输出表给出。
      shard_id_set layer_want_to_read;
      shard_id_map<bufferptr> layer_in(get_chunk_count());
      shard_id_map<bufferptr> layer_out(get_chunk_count());
      shard_id_t j;
      // 逐个把全局位置换成数据在前、校验在后的层内编号。
      for (vector<int>::const_iterator c = layer->chunks.begin();
	   c != layer->chunks.end();
	   ++c)
      {
        shard_id_t cs(*c);
        // 已不在缺片集合中的位置可用作输入。
        if (!erasures.contains(cs)) {
          // 优先读取调用者提供的原始片。
          if (in.contains(cs)) {
            layer_in[j] = in[cs];
          } else {
            // 这里依赖先前层已把该位置恢复到输出表中。
            layer_in[j] = out[cs];
          }
        } else {
          // 仍缺失的片沿用全局输出缓冲区，子插件可直接写回。
          layer_out[j] = out[cs];
        }
        ++j;
      }
      // 同步完成本层计算后才能更新跨层共享的缺片集合。
      int err = layer->erasure_code->decode_chunks(layer_want_to_read, layer_in, layer_out);
      // 子插件失败即终止，已经恢复的其他层不会回滚。
      if (err) {
	derr << __func__ << " layer " << layer->chunks_map
	     << " failed with " << err << " trying to decode "
	     << layer_want_to_read << " with " << available_chunks << dendl;
	return err;
      }

      // 成功后从缺片集合中去掉本层覆盖的位置，后续层可复用其内容。
      for (vector<int>::const_iterator c = layer->chunks.begin();
	   c != layer->chunks.end();
	   ++c)
      {
	erasures.erase(shard_id_t(*c));
      }
      // 仅以请求目标中仍缺失的部分决定是否继续。
      want_to_read_erasures = shard_id_set::intersection(erasures, want_to_read);
      // 无关校验片尚未恢复也可以提前退出。
      if (want_to_read_erasures.size() == 0)
	break;
    }
  }

  // 仅最后一次重算仍有目标缺片才返回读错误，所有层均跳过时交集仍为空。
  if (want_to_read_erasures.size() > 0) {
    derr << __func__ << " want to read " << want_to_read
	 << " with available_chunks = " << available_chunks
	 << " end up being unable to read " << want_to_read_erasures << dendl;
    return -EIO;
  } else {
    return 0;
  }
}
