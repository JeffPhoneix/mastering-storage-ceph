// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CrushWrapper.h"
#include "CrushTreeDumper.h"

#include "osd/osd_types.h"
#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "common/errno.h"
#include "common/TextTable.h"
#include "include/stringify.h"

#define dout_subsys ceph_subsys_crush

using std::cout;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::decode_nohead;
using ceph::encode;
using ceph::Formatter;

// 析构时分别释放底层拓扑和包装层持有的选择参数。
CrushWrapper::~CrushWrapper()
{
  // 尚未创建底层图时只需清理包装层资源。
  if (crush)
    crush_destroy(crush);
  choose_args_clear();
}

// 重建底层图并恢复新图使用的默认调参。
void CrushWrapper::create()
{
  // 先销毁旧桶和规则，旧图中的指针随之失效。
  if (crush)
    crush_destroy(crush);
  crush = crush_create();
  // 选择参数按旧桶槽位索引，不能沿用到新图。
  choose_args_clear();
  // 分配失败走断言，调用方拿不到可重试的错误码。
  ceph_assert(crush);
  // 只让反查缓存失效，包装层的正向名称表和类别表仍保留。
  have_rmaps = false;

  // 新图使用当前默认值，解码旧图时会先换成历史默认值再读扩展字段。
  set_tunables_default();
}

// 监视器创建权重集前，用此检查排除不支持替换权重的桶。
bool CrushWrapper::has_non_straw2_buckets() const
{
  for (int i=0; i<crush->max_buckets; ++i) {
    crush_bucket *b = crush->buckets[i];
    // 桶数组允许留洞，空槽不参与算法判断。
    if (!b)
      continue;
    // 发现非 straw2 桶就拒绝创建权重集，即使目标池的规则不经过它。
    if (b->alg != CRUSH_BUCKET_STRAW2)
      return true;
  }
  return false;
}

// 扫描全图是否有指令要求 CRUSH_V2，未被池引用的规则也算。
bool CrushWrapper::has_v2_rules() const
{
  for (unsigned i=0; i<crush->max_rules; i++) {
    // 空槽由单条规则检查跳过，首次命中即可结束。
    if (is_v2_rule(i)) {
      return true;
    }
  }
  return false;
}

// OSDMap 汇总兼容能力时逐池检查所引用的规则，V2 表示指令能力，与地图版本无关。
bool CrushWrapper::is_v2_rule(unsigned ruleid) const
{
  // check rule for use of indep or new SET_* rule steps
  // 越界编号和已删除的规则槽都不要求额外能力。
  if (ruleid >= crush->max_rules)
    return false;
  crush_rule *r = crush->rules[ruleid];
  if (!r)
    return false;
  // 独立选择或显式设置选择、选叶尝试次数都会触发此能力位。
  for (unsigned j=0; j<r->len; j++) {
    if (r->steps[j].op == CRUSH_RULE_CHOOSE_INDEP ||
	r->steps[j].op == CRUSH_RULE_CHOOSELEAF_INDEP ||
	r->steps[j].op == CRUSH_RULE_SET_CHOOSE_TRIES ||
	r->steps[j].op == CRUSH_RULE_SET_CHOOSELEAF_TRIES) {
      return true;
    }
  }
  return false;
}

// 检查全图是否有规则用 SET_CHOOSELEAF_VARY_R 控制选叶重试时的输入。
bool CrushWrapper::has_v3_rules() const
{
  for (unsigned i=0; i<crush->max_rules; i++) {
    if (is_v3_rule(i)) {
      return true;
    }
  }
  return false;
}

// 单条规则只检查自身指令，图级调参由其他接口检查。
bool CrushWrapper::is_v3_rule(unsigned ruleid) const
{
  // check rule for use of SET_CHOOSELEAF_VARY_R step
  // 先排除越界和空槽，再读取变长步骤表。
  if (ruleid >= crush->max_rules)
    return false;
  crush_rule *r = crush->rules[ruleid];
  if (!r)
    return false;
  for (unsigned j=0; j<r->len; j++) {
    // 即使参数值为零，出现该指令也要求识别它。
    if (r->steps[j].op == CRUSH_RULE_SET_CHOOSELEAF_VARY_R) {
      return true;
    }
  }
  return false;
}

// 图中只要有一个 straw2 桶就需要相应算法支持。
bool CrushWrapper::has_v4_buckets() const
{
  for (int i=0; i<crush->max_buckets; ++i) {
    crush_bucket *b = crush->buckets[i];
    // 跳过未分配的桶槽。
    if (!b)
      continue;
    // 混合算法的图可以同时命中本检查和非 straw2 桶检查。
    if (b->alg == CRUSH_BUCKET_STRAW2)
      return true;
  }
  return false;
}

// 汇总是否有规则需要第五版的稳定选叶指令。
bool CrushWrapper::has_v5_rules() const
{
  for (unsigned i=0; i<crush->max_rules; i++) {
    if (is_v5_rule(i)) {
      return true;
    }
  }
  return false;
}

// 按指定规则判断稳定选叶能力需求。
bool CrushWrapper::is_v5_rule(unsigned ruleid) const
{
  // check rule for use of SET_CHOOSELEAF_STABLE step
  // 无效编号和空槽都没有可检查的指令。
  if (ruleid >= crush->max_rules)
    return false;
  crush_rule *r = crush->rules[ruleid];
  if (!r)
    return false;
  for (unsigned j=0; j<r->len; j++) {
    // 这里只看指令是否出现，不解释其开关值。
    if (r->steps[j].op == CRUSH_RULE_SET_CHOOSELEAF_STABLE) {
      return true;
    }
  }
  return false;
}

// 检查整张图是否包含需要多步重试的规则。
bool CrushWrapper::has_msr_rules() const
{
  for (unsigned i=0; i<crush->max_rules; i++) {
    if (is_msr_rule(i)) {
      return true;
    }
  }
  return false;
}

// 多步重试由规则头的类型标识。
bool CrushWrapper::is_msr_rule(unsigned ruleid) const
{
  // 越界或空槽不能提供规则类型。
  if (ruleid >= crush->max_rules)
    return false;

  crush_rule *r = crush->rules[ruleid];
  if (!r)
    return false;

  // 固定位置和顺序填充两种输出方式都需要多步重试支持。
  return r->type == CRUSH_RULE_TYPE_MSR_INDEP ||
    r->type == CRUSH_RULE_TYPE_MSR_FIRSTN;
}

// 表中存在选择参数条目就算已配置，即使其中某些桶没有覆盖值。
bool CrushWrapper::has_choose_args() const
{
  return !choose_args.empty();
}

// 判断旧格式能否用桶内权重代替独立的选择参数表。
bool CrushWrapper::has_incompat_choose_args() const
{
  // 没有覆盖值时直接编码原桶即可。
  if (choose_args.empty())
    return false;
  // 旧桶只有一份权重，无法同时表达多套选择参数。
  if (choose_args.size() > 1)
    return true;
  // 即使仅有一套，池专属参数也不能当成全局默认值写出。
  if (choose_args.begin()->first != DEFAULT_CHOOSE_ARGS)
    return true;
  crush_choose_arg_map arg_map = choose_args.begin()->second;
  // 逐桶检查是否能把替换值折入原有权重数组。
  for (__u32 i = 0; i < arg_map.size; i++) {
    crush_choose_arg *arg = &arg_map.args[i];
    // 两个字段都为空时该桶仍使用原始数据。
    if (arg->weight_set_positions == 0 &&
	arg->ids_size == 0)
	continue;
    // 非空覆盖必须对所有副本位置共用一组权重。
    if (arg->weight_set_positions != 1)
      return true;
    // 仅替换权重无法表达散列所用的替代编号。
    if (arg->ids_size != 0)
      return true;
  }
  return false;
}

// 将类别影子名称拆回原节点编号和设备类别编号。
int CrushWrapper::split_id_class(int i, int *idout, int *classout) const
{
  // 未登记的编号没有可供拆分的名称。
  if (!item_exists(i))
    return -EINVAL;
  string name = get_item_name(i);
  size_t pos = name.find("~");
  // 普通名称保留自身编号，以负一表示未限定类别。
  if (pos == string::npos) {
    *idout = i;
    *classout = -1;
    return 0;
  }
  string name_no_class = name.substr(0, pos);
  // 影子名前缀和后缀必须分别能在节点表和类别表中反查。
  if (!name_exists(name_no_class))
    return -ENOENT;
  string class_name = name.substr(pos + 1);
  if (!class_exists(class_name))
    return -ENOENT;
  // 两次查找均有效后才写出结果。
  *idout = get_item_id(name_no_class);
  *classout = get_class_id(class_name);
  return 0;
}

// 改名前区分名称冲突、非法目标和可能已完成的重复请求。
int CrushWrapper::can_rename_item(const string& srcname,
                                  const string& dstname,
                                  ostream *ss) const
{
  if (name_exists(srcname)) {
    // 源仍存在时，已占用的目标名构成冲突。
    if (name_exists(dstname)) {
      *ss << "dstname = '" << dstname << "' already exists";
      return -EEXIST;
    }
    // 只允许能作为普通节点名的字符，保留影子名分隔符。
    if (is_valid_crush_name(dstname)) {
      return 0;
    } else {
      *ss << "dstname = '" << dstname << "' does not match [-_.0-9a-zA-Z]+";
      return -EINVAL;
    }
  } else {
    // 仅目标存在时返回已执行，两个名字都缺失才报告找不到源。
    if (name_exists(dstname)) {
      *ss << "srcname = '" << srcname << "' does not exist "
          << "and dstname = '" << dstname << "' already exists";
      return -EALREADY;
    } else {
      *ss << "srcname = '" << srcname << "' does not exist";
      return -ENOENT;
    }
  }
}

// 保留拓扑引用的数字编号，仅按校验后的名称更新节点。
int CrushWrapper::rename_item(const string& srcname,
                              const string& dstname,
                              ostream *ss)
{
  // 校验失败时保留原名称并透传具体原因。
  int ret = can_rename_item(srcname, dstname, ss);
  if (ret < 0)
    return ret;
  int oldid = get_item_id(srcname);
  return set_item_name(oldid, dstname);
}

// 桶改名还需排除同一名称空间中的叶设备。
int CrushWrapper::can_rename_bucket(const string& srcname,
                                    const string& dstname,
                                    ostream *ss) const
{
  // 先沿用普通节点的冲突与重复请求判定。
  int ret = can_rename_item(srcname, dstname, ss);
  if (ret)
    return ret;
  int srcid = get_item_id(srcname);
  // 非负编号属于设备，不能通过桶接口改名。
  if (srcid >= 0) {
    *ss << "srcname = '" << srcname << "' is not a bucket "
        << "because its id = " << srcid << " is >= 0";
    return -ENOTDIR;
  }
  return 0;
}

// 校验桶身份后沿用原编号登记新名。
int CrushWrapper::rename_bucket(const string& srcname,
                                const string& dstname,
                                ostream *ss)
{
  int ret = can_rename_bucket(srcname, dstname, ss);
  // 失败时不再尝试按源名称反查。
  if (ret < 0)
    return ret;
  int oldid = get_item_id(srcname);
  return set_item_name(oldid, dstname);
}

// 规则改名保留池引用的规则号。
int CrushWrapper::rename_rule(const string& srcname,
                              const string& dstname,
                              ostream *ss)
{
  // 源不存在优先报错，调用方可省略错误说明流。
  if (!rule_exists(srcname)) {
    if (ss) {
      *ss << "source rule name '" << srcname << "' does not exist";
    }
    return -ENOENT;
  }
  // 拒绝覆盖另一个已登记的规则名。
  if (rule_exists(dstname)) {
    if (ss) {
      *ss << "destination rule name '" << dstname << "' already exists";
    }
    return -EEXIST;
  }
  int rule_id = get_rule_id(srcname);
  auto it = rule_name_map.find(rule_id);
  // 反查得到的规则号必须有对应的正向名称记录。
  ceph_assert(it != rule_name_map.end());
  it->second = dstname;
  // 反查表已建立时同步撤掉旧键，避免两个名称指向同一规则。
  if (have_rmaps) {
    rule_name_rmap.erase(srcname);
    rule_name_rmap[dstname] = rule_id;
  }
  return 0;
}

// 汇集所有规则显式取用的起点，同一起点只保留一次。
void CrushWrapper::find_takes(set<int> *roots) const
{
  for (unsigned i=0; i<crush->max_rules; i++) {
    crush_rule *r = crush->rules[i];
    // 规则号可以不连续，空槽没有起点。
    if (!r)
      continue;
    for (unsigned j=0; j<r->len; j++) {
      // 每个取用步骤都能开启一段独立的选择路径。
      if (r->steps[j].op == CRUSH_RULE_TAKE)
	roots->insert(r->steps[j].arg1);
    }
  }
}

// 将单条规则的全部起点追加到调用方集合。
void CrushWrapper::find_takes_by_rule(int rule, set<int> *roots) const
{
  // 无效编号和空槽都保留调用方原有结果。
  if (rule < 0 || rule >= (int)crush->max_rules)
    return;
  crush_rule *r = crush->rules[rule];
  if (!r)
    return;
  for (unsigned i = 0; i < r->len; i++) {
    // 记录指令中的原始编号，保留设备类别影子桶。
    if (r->steps[i].op == CRUSH_RULE_TAKE)
      roots->insert(r->steps[i].arg1);
  }
}

// Read the choose and chooseleaf steps that follow a take: first the zones,
// if zone is set, then the OSD failure domain, picked by a chooseleaf step, a
// choose step of OSDs, or a choose step of buckets followed by a choose step
// of one OSD in each
// 从一段选择指令提取区域层级、故障域和数量参数。
static bool read_choose_steps(const vector<crush_rule_step>& steps, bool zone,
                              CrushWrapper::rule_placement_t *placement)
{
  // 普通选择的目标类型非零时，输出仍是桶。
  const auto of_buckets = [](const crush_rule_step& s) {
    return (s.op == CRUSH_RULE_CHOOSE_FIRSTN ||
            s.op == CRUSH_RULE_CHOOSE_INDEP) && s.arg2 != 0;
  };
  size_t i = 0;
  // 要求分区时先消耗一条选桶指令。
  if (zone) {
    if (steps.empty() || !of_buckets(steps[0])) {
      return false;
    }
    placement->zone_type = steps[0].arg2;
    // 数量保留规则中的原值，尚未按池大小展开。
    placement->num_zones = steps[0].arg1;
    i = 1;
  }
  // 剩余一步可直接选设备或通过故障域选叶。
  const bool leaf = steps.size() == i + 1 && !of_buckets(steps[i]);
  // 剩余两步时只接受每个选中桶再取一个设备。
  const bool one_osd_each = steps.size() == i + 2 &&
    of_buckets(steps[i]) && steps[i + 1].arg2 == 0 &&
    steps[i + 1].arg1 == 1;
  // 其他嵌套方式无法用每区一个故障域类型表示。
  if (!leaf && !one_osd_each) {
    return false;
  }
  // 两步形式取第一步的故障域数量，末步参数 1 表示每域一个设备。
  placement->osd_type = steps[i].arg2;
  placement->per_zone = steps[i].arg1;
  return true;
}

// 解析监视器可识别的放置结构，供核对池和区域配置。
int CrushWrapper::get_rule_placement(int rule, bool zones,
                                     rule_placement_t *placement,
                                     ostream *ss) const
{
  // 区分规则缺失和已有规则形状不匹配。
  if (rule < 0 || !rule_exists(rule)) {
    *ss << "rule " << rule << " does not exist";
    return -ENOENT;
  }
  // 结构错误统一返回参数无效，并附上可定位的规则名或编号。
  const auto fail = [&](std::string_view why) {
    const char *name = get_rule_name(rule);
    *ss << "rule '" << (name ? name : stringify(rule)) << "' " << why;
    return -EINVAL;
  };
  const std::string_view shape = zones ?
    "does not take the root and choose zones, or take each zone, then "
    "choose OSDs" :
    "does not take the root and choose OSDs";

  // each take step, with the choose and chooseleaf steps after it
  vector<pair<int, vector<crush_rule_step>>> takes;
  // 初始状态允许取用起点，每段必须以输出步骤闭合。
  bool emitted = true;
  const crush_rule *r = crush->rules[rule];
  for (unsigned i = 0; i < r->len; ++i) {
    const crush_rule_step& s = r->steps[i];
    switch (s.op) {
    // 空操作和重试调参不改变选择层级。
    case CRUSH_RULE_NOOP:
    case CRUSH_RULE_SET_CHOOSE_TRIES:
    case CRUSH_RULE_SET_CHOOSELEAF_TRIES:
    case CRUSH_RULE_SET_CHOOSE_LOCAL_TRIES:
    case CRUSH_RULE_SET_CHOOSE_LOCAL_FALLBACK_TRIES:
    case CRUSH_RULE_SET_CHOOSELEAF_VARY_R:
    case CRUSH_RULE_SET_CHOOSELEAF_STABLE:
      break;
    case CRUSH_RULE_TAKE:
      // 上一段未输出时拒绝覆盖其起点。
      if (!emitted) {
        return fail(shape);
      }
      // 为本段单独收集后续的选择步骤。
      takes.emplace_back(s.arg1, vector<crush_rule_step>{});
      emitted = false;
      break;
    case CRUSH_RULE_CHOOSE_FIRSTN:
    case CRUSH_RULE_CHOOSE_INDEP:
    case CRUSH_RULE_CHOOSELEAF_FIRSTN:
    case CRUSH_RULE_CHOOSELEAF_INDEP:
      // 选择操作必须归属于尚未输出的一段。
      if (emitted) {
        return fail(shape);
      }
      takes.back().second.push_back(s);
      break;
    case CRUSH_RULE_EMIT:
      // 没有打开的段时不能重复输出。
      if (emitted) {
        return fail(shape);
      }
      emitted = true;
      break;
    default:
      // 未识别的操作不能安全地忽略。
      return fail(shape);
    }
  }
  // 空规则或最后一段缺少输出都不能给出放置描述。
  if (takes.empty() || !emitted) {
    return fail(shape);
  }

  // the bucket that a take names, without its device class
  const auto bucket_of = [this](int take, int *id, string *device_class) {
    int class_id = -1;
    // 起点必须是可还原出普通桶的负编号。
    if (take >= 0 || split_id_class(take, id, &class_id) < 0) {
      return false;
    }
    // 未限定设备类别时用空串参与后续一致性比较。
    *device_class = class_id < 0 ? "" : get_class_name(class_id);
    return true;
  };
  rule_placement_t p;
  // 先从第一段确定基准桶和类别。
  if (!bucket_of(takes.front().first, &p.root, &p.device_class)) {
    return fail("does not take a bucket");
  }
  if (takes.size() == 1) {
    // 单起点规则按调用者要求决定是否先选区域。
    if (!read_choose_steps(takes.front().second, zones, &p)) {
      return fail(shape);
    }
  } else {
    // each take is a zone
    constexpr std::string_view zones_shape =
      "takes buckets that are not alike zones under one root";
    // 多起点只允许解释成逐区取用。
    if (!zones) {
      return fail(shape);
    }
    // 第一段给出区域类型，段数给出区域数量。
    p.zone_type = get_bucket_type(p.root);
    p.num_zones = takes.size();
    // 解析区内选择后，把首区的直接父桶作为共同根。
    if (!read_choose_steps(takes.front().second, false, &p) ||
        get_immediate_parent_id(p.root, &p.root) < 0) {
      return fail(zones_shape);
    }
    set<int> zone_ids;
    for (const auto& [take, steps] : takes) {
      rule_placement_t chosen;
      int id, parent;
      string device_class;
      // 每区必须同类、同层、同父且互不重复，区内故障域和数量也要一致。
      if (!read_choose_steps(steps, false, &chosen) ||
          chosen.osd_type != p.osd_type || chosen.per_zone != p.per_zone ||
          !bucket_of(take, &id, &device_class) ||
          device_class != p.device_class || !zone_ids.insert(id).second ||
          get_bucket_type(id) != p.zone_type ||
          get_immediate_parent_id(id, &parent) < 0 || parent != p.root) {
        return fail(zones_shape);
      }
    }
  }
  // 最后验证规则引用的层级类型仍有名称。
  if (!get_type_name(p.osd_type) ||
      (p.zone_type >= 0 && !get_type_name(p.zone_type))) {
    return fail("chooses a type that does not exist");
  }
  // 完整校验通过才发布结果，失败不改调用方的描述。
  *placement = p;
  return 0;
}

// 从父子关系查找无父桶的根，范围可包含未被规则使用的子树。
void CrushWrapper::find_roots(set<int> *roots) const
{
  for (int i = 0; i < crush->max_buckets; i++) {
    if (!crush->buckets[i])
      continue;
    crush_bucket *b = crush->buckets[i];
    // 找遍所有桶仍没有入边，才将此桶记为根。
    if (!_search_item_exists(b->id))
      roots->insert(b->id);
  }
}

// 递归判断从给定起点能否到达目标节点。
bool CrushWrapper::subtree_contains(int root, int item) const
{
  // 自身也算命中，此判断先于节点存在性检查。
  if (root == item)
    return true;

  // 不同的叶设备无法继续向下查找。
  if (root >= 0)
    return false;  // root is a leaf

  const crush_bucket *b = get_bucket(root);
  // 无法解析的桶按该路径不通处理。
  if (IS_ERR(b))
    return false;

  // 任一孩子的子树命中即可结束搜索。
  for (unsigned j=0; j<b->size; j++) {
    if (subtree_contains(b->items[j], item))
      return true;
  }
  return false;
}

// 最后一条父边消失后，按删除模式决定是否回收节点元数据。
bool CrushWrapper::_maybe_remove_last_instance(CephContext *cct, int item, bool unlink_only)
{
  // last instance?
  // 其他桶仍挂着该节点时必须保留共享对象。
  if (_search_item_exists(item)) {
    return false;
  }
  // 规则或类别索引仍引用的桶即使无父也不能销毁。
  if (item < 0 && _bucket_is_in_use(item)) {
    return false;
  }

  // 仅解除链接时保留桶及其孩子，允许稍后挂回。
  if (item < 0 && !unlink_only) {
    crush_bucket *t = get_bucket(item);
    ldout(cct, 5) << "_maybe_remove_last_instance removing bucket " << item << dendl;
    // 释放底层桶后撤销对应的类别映射和选择参数。
    crush_remove_bucket(crush, t);
    if (class_bucket.count(item) != 0)
      class_bucket.erase(item);
    class_remove_item(item);
    update_choose_args(cct);
  }
  // 叶设备失去最后一条边也会清名，桶仅在真正删除时清名。
  if ((item >= 0 || !unlink_only) && name_map.count(item)) {
    ldout(cct, 5) << "_maybe_remove_last_instance removing name for item " << item << dendl;
    name_map.erase(item);
    // 旧反查缓存仍可能按原名找到该编号。
    have_rmaps = false;
    // 仅在删除已命名设备时清除类别，单纯解除链接保留归属。
    if (item >= 0 && !unlink_only) {
      class_remove_item(item);
    }
  }
  // 用剩余拓扑重建影子树，此处未向上传递重建返回码。
  rebuild_roots_with_classes(cct);
  return true;
}

// 后序删除整棵桶树，保留可被普通树共享的叶设备。
int CrushWrapper::remove_root(CephContext *cct, int item)
{
  crush_bucket *b = get_bucket(item);
  // 同一子桶可能已沿另一条路径删除，找不到时视为完成。
  if (IS_ERR(b)) {
    // should be idempotent
    // e.g.: we use 'crush link' to link same host into
    // different roots, which as a result can cause different
    // shadow trees reference same hosts too. This means
    // we may need to destory the same buckets(hosts, racks, etc.)
    // multiple times during rebuilding all shadow trees.
    return 0;
  }

  // 先递归清除所有负编号孩子，再释放存放孩子数组的父桶。
  for (unsigned n = 0; n < b->size; n++) {
    if (b->items[n] >= 0)
      continue;
    int r = remove_root(cct, b->items[n]);
    // 子树失败直接返回，已删除的兄弟桶不会恢复。
    if (r < 0)
      return r;
  }

  crush_remove_bucket(crush, b);
  // 清除桶名并使按名称查编号的缓存失效。
  if (name_map.count(item) != 0) {
    name_map.erase(item);
    have_rmaps = false;
  }
  // 同步清除原桶到影子桶的映射以及自身类别。
  if (class_bucket.count(item) != 0)
    class_bucket.erase(item);
  class_remove_item(item);
  // 释放已空槽位残留的选择参数。
  update_choose_args(cct);
  return 0;
}

// 拓扑变化后按桶槽位修整每套选择参数。
void CrushWrapper::update_choose_args(CephContext *cct)
{
  for (auto& i : choose_args) {
    crush_choose_arg_map &arg_map = i.second;
    // 参数表必须与桶数组等长，负桶编号转换后才能直接索引。
    assert(arg_map.size == (unsigned)crush->max_buckets);
    // 以首个位置数非零的权重集为准，全表都未设置时按一个位置处理。
    unsigned positions = get_choose_args_positions(arg_map);
    for (int j = 0; j < crush->max_buckets; ++j) {
      crush_bucket *b = crush->buckets[j];
      assert(j < (int)arg_map.size);
      auto& carg = arg_map.args[j];
      // strip out choose_args for any buckets that no longer exist
      // 已删除或算法不支持权重覆盖的桶不能保留替代数据。
      if (!b || b->alg != CRUSH_BUCKET_STRAW2) {
	if (carg.ids) {
	  if (cct)
	    ldout(cct,10) << __func__ << " removing " << i.first << " bucket "
			  << (-1-j) << " ids" << dendl;
	  // 释放散列替代编号并同步清空长度。
	  free(carg.ids);
	  carg.ids = 0;
	  carg.ids_size = 0;
	}
	if (carg.weight_set) {
	  if (cct)
	    ldout(cct,10) << __func__ << " removing " << i.first << " bucket "
			  << (-1-j) << " weight_sets" << dendl;
	  // 权重按位置分别分配，先释放内层数组。
	  for (unsigned p = 0; p < carg.weight_set_positions; ++p) {
	    free(carg.weight_set[p].weights);
	  }
	  // 外层数组释放后将位置数归零，防止再次遍历。
	  free(carg.weight_set);
	  carg.weight_set = 0;
	  carg.weight_set_positions = 0;
	}
	continue;
      }
      // 没有权重覆盖的桶无需补建权重集。
      if (carg.weight_set_positions == 0) {
	continue;	// skip it
      }
      // 位置数与整套配置冲突时跳过该桶，避免按错误维度访问。
      if (carg.weight_set_positions != positions) {
	if (cct)
	  lderr(cct) << __func__ << " " << i.first << " bucket "
		     << (-1-j) << " positions " << carg.weight_set_positions
		     << " -> " << positions << dendl;
	continue;	// wth... skip!
      }
      // mis-sized weight_sets?  this shouldn't ever happen.
      // 每个位置的权重数组必须与该桶的孩子一一对应。
      for (unsigned p = 0; p < positions; ++p) {
	if (carg.weight_set[p].size != b->size) {
	  if (cct)
	    lderr(cct) << __func__ << " fixing " << i.first << " bucket "
		       << (-1-j) << " position " << p
		       << " size " << carg.weight_set[p].size << " -> "
		       << b->size << dendl;
	  // 保留旧指针以便在新数组分配后迁移数据。
	  auto old_ws = carg.weight_set[p];
	  carg.weight_set[p].size = b->size;
	  // 扩容时新增尾项权重为零，缩容时仅保留共同前缀。
	  carg.weight_set[p].weights = (__u32*)calloc(b->size, sizeof(__u32));
	  auto max = std::min<unsigned>(old_ws.size, b->size);
	  for (unsigned k = 0; k < max; ++k) {
	    carg.weight_set[p].weights[k] = old_ws.weights[k];
	  }
	  // 迁移后旧权重数组已无用途。
	  free(old_ws.weights);
	}
      }
    }
  }
}

// 从全图解除目标的父边，真正删除桶之前先检查能否回收。
int CrushWrapper::remove_item(CephContext *cct, int item, bool unlink_only)
{
  ldout(cct, 5) << "remove_item " << item
		<< (unlink_only ? " unlink_only":"") << dendl;

  // 默认报告未找到，删边或完成末次清理都能改为成功。
  int ret = -ENOENT;

  // 仅解除链接允许搬走非空桶。
  if (item < 0 && !unlink_only) {
    crush_bucket *t = get_bucket(item);
    // 目标桶不存在时停止，尚未改动父边。
    if (IS_ERR(t)) {
      ldout(cct, 1) << "remove_item bucket " << item << " does not exist"
		    << dendl;
      return -ENOENT;
    }

    // 删除非空桶会遗失其子树，要求先移走孩子。
    if (t->size) {
      ldout(cct, 1) << "remove_item bucket " << item << " has " << t->size
		    << " items, not empty" << dendl;
      return -ENOTEMPTY;
    }
    // 仍被规则或影子索引引用时报告忙。
    if (_bucket_is_in_use(item)) {
      return -EBUSY;
    }
  }

  // 一个节点可挂在多个父桶下，找到一处后仍要继续扫描。
  for (int i = 0; i < crush->max_buckets; i++) {
    if (!crush->buckets[i])
      continue;
    crush_bucket *b = crush->buckets[i];

    for (unsigned i=0; i<b->size; ++i) {
      int id = b->items[i];
      if (id == item) {
	ldout(cct, 5) << "remove_item removing item " << item
		      << " from bucket " << b->id << dendl;
	// 先沿仍存在的边将权重及覆盖值归零，再压缩孩子数组。
	adjust_item_weight_in_bucket(cct, item, 0, b->id, true);
	bucket_remove_item(b, item);
	ret = 0;
      }
    }
  }

  // 无父边的独立根也能通过末次清理完成删除。
  if (_maybe_remove_last_instance(cct, item, unlink_only))
    ret = 0;
  
  return ret;
}

// 只检查是否出现在某桶的直接孩子数组中。
bool CrushWrapper::_search_item_exists(int item) const
{
  for (int i = 0; i < crush->max_buckets; i++) {
    if (!crush->buckets[i])
      continue;
    crush_bucket *b = crush->buckets[i];
    // 任一父边就足以阻止按孤立节点回收。
    for (unsigned j=0; j<b->size; ++j) {
      if (b->items[j] == item)
	return true;
    }
  }
  return false;
}

// 检查父子关系之外仍会用到桶编号的引用。
bool CrushWrapper::_bucket_is_in_use(int item)
{
  // 先查每个原桶按类别保存的影子桶编号。
  for (auto &i : class_bucket)
    for (auto &j : i.second)
      if (j.second == item)
	return true;
  // 再逐条规则检查显式取用的起点。
  for (unsigned i = 0; i < crush->max_rules; ++i) {
    crush_rule *r = crush->rules[i];
    if (!r)
      continue;
    for (unsigned j = 0; j < r->len; ++j) {
      if (r->steps[j].op == CRUSH_RULE_TAKE) {
	int step_item = r->steps[j].arg1;
	int original_item;
	int c;
	// 取用影子桶也会间接依赖其原桶。
	int res = split_id_class(step_item, &original_item, &c);
	// 拆分失败会立即返回未占用，不再检查后续规则。
	if (res < 0)
	  return false;
	// 直接取用和通过类别间接取用都阻止删除。
	if (step_item == item || original_item == item)
	  return true;
      }
    }
  }
  return false;
}

// 在指定祖先下递归解除父边，不遍历祖先之外的路径。
int CrushWrapper::_remove_item_under(
  CephContext *cct, int item, int ancestor, bool unlink_only)
{
  ldout(cct, 5) << "_remove_item_under " << item << " under " << ancestor
		<< (unlink_only ? " unlink_only":"") << dendl;

  // 只有已存在的桶能作为搜索起点。
  if (ancestor >= 0) {
    return -EINVAL;
  }

  if (!bucket_exists(ancestor))
    return -EINVAL;

  // 未命中任何路径时报告不存在。
  int ret = -ENOENT;

  crush_bucket *b = get_bucket(ancestor);
  for (unsigned i=0; i<b->size; ++i) {
    int id = b->items[i];
    if (id == item) {
      ldout(cct, 5) << "_remove_item_under removing item " << item
		    << " from bucket " << b->id << dendl;
      // 趁父边仍在先向上扣除权重，再从当前桶移除。
      adjust_item_weight_in_bucket(cct, item, 0, b->id, true);
      bucket_remove_item(b, item);
      ret = 0;
    } else if (id < 0) {
      // 子桶沿用相同的解除模式，只有成功才改变本层结果。
      int r = remove_item_under(cct, item, id, unlink_only);
      if (r == 0)
	ret = 0;
    }
  }
  return ret;
}

// 限定删除范围后仍要按全图引用决定是否释放对象。
int CrushWrapper::remove_item_under(
  CephContext *cct, int item, int ancestor, bool unlink_only)
{
  ldout(cct, 5) << "remove_item_under " << item << " under " << ancestor
		<< (unlink_only ? " unlink_only":"") << dendl;

  // 真正删除前先拒绝仍被使用的目标。
  if (!unlink_only && _bucket_is_in_use(item)) {
    return -EBUSY;
  }

  // 先解除指定范围内的链接，搜索失败则直接返回。
  int ret = _remove_item_under(cct, item, ancestor, unlink_only);
  if (ret < 0)
    return ret;

  // 桶存在性和非空检查发生在删边之后，报错不会恢复已删的边。
  if (item < 0 && !unlink_only) {
    crush_bucket *t = get_bucket(item);
    if (IS_ERR(t)) {
      ldout(cct, 1) << "remove_item_under bucket " << item
                    << " does not exist" << dendl;
      return -ENOENT;
    }

    if (t->size) {
      ldout(cct, 1) << "remove_item_under bucket " << item << " has " << t->size
		    << " items, not empty" << dendl;
      return -ENOTEMPTY;
    }
  }

  // 其他路径仍在使用时只保留本次删边结果。
  if (_maybe_remove_last_instance(cct, item, unlink_only))
    ret = 0;

  return ret;
}

// 以最先匹配的层级编号表示共同祖先距离。
int CrushWrapper::get_common_ancestor_distance(CephContext *cct, int id,
			       const std::multimap<string,string>& loc) const
{
  ldout(cct, 5) << __func__ << " " << id << " " << loc << dendl;
  // 未登记节点无法取得可比较的位置。
  if (!item_exists(id))
    return -ENOENT;
  map<string,string> id_loc = get_full_location(id);
  ldout(cct, 20) << " id is at " << id_loc << dendl;

  // 按类型编号由低到高查找，跳过本节点路径中缺少的层级。
  for (map<int,string>::const_iterator p = type_map.begin();
       p != type_map.end();
       ++p) {
    map<string,string>::iterator ip = id_loc.find(p->second);
    if (ip == id_loc.end())
      continue;
    // 同一层可给出多个候选位置，键变化时结束该层比较。
    for (std::multimap<string,string>::const_iterator q = loc.find(p->second);
	 q != loc.end();
	 ++q) {
      if (q->first != p->second)
	break;
      // 名称相同即返回类型编号，而非实际经过的边数。
      if (q->second == ip->second)
	return p->first;
    }
  }
  // 已知节点也可能与给定位置没有共同祖先。
  return -ERANGE;
}

// 把位置参数拆成每种层级只保留一个名称的映射。
int CrushWrapper::parse_loc_map(const std::vector<string>& args,
				std::map<string,string> *ploc)
{
  // 清空旧结果，途中报错会留下已经解析的前缀。
  ploc->clear();
  for (unsigned i = 0; i < args.size(); ++i) {
    const char *s = args[i].c_str();
    // 以首个等号分隔，缺少分隔符直接报参数错误。
    const char *pos = strchr(s, '=');
    if (!pos)
      return -EINVAL;
    string key(s, 0, pos-s);
    string value(pos+1);
    // 非空值覆盖同层旧值，空值使解析失败。
    if (value.length())
      (*ploc)[key] = value;
    else
      return -EINVAL;
  }
  return 0;
}

// 解析允许同一层级有多个候选名称的位置。
int CrushWrapper::parse_loc_multimap(const std::vector<string>& args,
					    std::multimap<string,string> *ploc)
{
  // 从空结果开始逐项累积，失败时不回滚前面的项。
  ploc->clear();
  for (unsigned i = 0; i < args.size(); ++i) {
    const char *s = args[i].c_str();
    const char *pos = strchr(s, '=');
    // 缺少等号时无法区分层级名和位置名。
    if (!pos)
      return -EINVAL;
    string key(s, 0, pos-s);
    string value(pos+1);
    // 保留同键的所有非空值，供共同祖先搜索逐一比较。
    if (value.length())
      ploc->insert(make_pair(key, value));
    else
      return -EINVAL;
  }
  return 0;
}

// 只核实位置中最低一个已指定层级是否直接挂载目标。
bool CrushWrapper::check_item_loc(CephContext *cct, int item, const map<string,string>& loc,
				  int *weight)
{
  ldout(cct, 5) << "check_item_loc item " << item << " loc " << loc << dendl;

  for (map<int,string>::const_iterator p = type_map.begin(); p != type_map.end(); ++p) {
    // ignore device
    // 零层是设备本身，不能充当父桶。
    if (p->first == 0)
      continue;

    // ignore types that aren't specified in loc
    // 未指定的类型不约束直接父桶，继续向高层寻找。
    map<string,string>::const_iterator q = loc.find(p->second);
    if (q == loc.end()) {
      ldout(cct, 2) << "warning: did not specify location for '" << p->second << "' level (levels are "
		    << type_map << ")" << dendl;
      continue;
    }

    // 首个指定位置必须存在且解析为负编号桶。
    if (!name_exists(q->second)) {
      ldout(cct, 5) << "check_item_loc bucket " << q->second << " dne" << dendl;
      return false;
    }

    int id = get_item_id(q->second);
    if (id >= 0) {
      ldout(cct, 5) << "check_item_loc requested " << q->second << " for type " << p->second
		    << " is a device, not bucket" << dendl;
      return false;
    }

    // 已命名的负编号应当能找到对应桶。
    ceph_assert(bucket_exists(id));
    crush_bucket *b = get_bucket(id);

    // see if item exists in this bucket
    // 逐槽比较孩子编号，命中时可同时取回这条边的定点权重。
    for (unsigned j=0; j<b->size; j++) {
      if (b->items[j] == item) {
	ldout(cct, 2) << "check_item_loc " << item << " exists in bucket " << b->id << dendl;
	if (weight)
	  *weight = crush_get_bucket_item_weight(b, j);
	return true;
      }
    }
    // 本层未命中即失败，不再以更高层的包含关系替代。
    return false;
  }
  
  ldout(cct, 2) << __func__ << " item " << item << " loc " << loc << dendl;
  // 没有指定任何可作父桶的层级也不算匹配。
  return false;
}

// 将逐级向上的位置路径转换为按类型名查询的映射。
map<string, string> CrushWrapper::get_full_location(int id) const
{
  vector<pair<string, string> > full_location_ordered;
  map<string,string> full_location;

  // 忽略路径查询返回码，未知节点因而得到空映射。
  get_full_location_ordered(id, full_location_ordered);

  std::copy(full_location_ordered.begin(),
      full_location_ordered.end(),
      std::inserter(full_location, full_location.begin()));

  return full_location;
}

// 按名称定位节点后再查询其父路径。
int CrushWrapper::get_full_location(const string& name,
				    map<string,string> *ploc)
{
  // 先确保名称反查缓存可用，名称缺失时保留原输出。
  build_rmaps();
  auto p = name_rmap.find(name);
  if (p == name_rmap.end()) {
    return -ENOENT;
  }
  *ploc = get_full_location(p->second);
  return 0;
}

// 从直接父桶开始向上追加一条位置路径。
int CrushWrapper::get_full_location_ordered(int id, vector<pair<string, string> >& path) const
{
  // 起点必须有名称记录。
  if (!item_exists(id))
    return -ENOENT;
  int cur = id;
  int ret;
  while (true) {
    // 每轮只追随一个直接父桶，找不到父桶时正常结束。
    pair<string, string> parent_coord = get_immediate_parent(cur, &ret);
    if (ret != 0)
      break;
    // 保存父桶坐标后用名称反查下一轮的起点。
    path.push_back(parent_coord);
    cur = get_item_id(parent_coord.second);
  }
  return 0;
}

string CrushWrapper::get_full_location_ordered_string(int id) const
{
  vector<pair<string, string> > full_location_ordered;
  string full_location;
  get_full_location_ordered(id, full_location_ordered);
  reverse(begin(full_location_ordered), end(full_location_ordered));
  for(auto i = full_location_ordered.begin(); i != full_location_ordered.end(); i++) {
    full_location = full_location + i->first + "=" + i->second;
    if (i != full_location_ordered.end() - 1) {
      full_location = full_location + ",";
    }
  }
  return full_location;
}

// 按递增层级序号记录沿父链取得的类型名。
map<int, string> CrushWrapper::get_parent_hierarchy(int id) const
{
  map<int,string> parent_hierarchy;
  pair<string, string> parent_coord = get_immediate_parent(id);
  int parent_id;

  // get the integer type for id and create a counter from there
  int type_counter = get_bucket_type(id);

  // if we get a negative type then we can assume that we have an OSD
  // change behavior in get_item_type FIXME
  // 设备没有桶类型，从零层开始向上计数。
  if (type_counter < 0)
    type_counter = 0;

  // read the type map and get the name of the type with the largest ID
  int high_type = 0;
  // 以已登记的最大类型号限制父链查询次数。
  if (!type_map.empty())
    high_type = type_map.rbegin()->first;

  parent_id = get_item_id(parent_coord.second);

  while (type_counter < high_type) {
    type_counter++;
    // 键逐次加一，遇到跳层时不一定等于实际父桶类型号。
    parent_hierarchy[ type_counter ] = parent_coord.first;

    if (type_counter < high_type){
      // get the coordinate information for the next parent
      // 尚未到达上限才继续向上取父节点。
      parent_coord = get_immediate_parent(parent_id);
      parent_id = get_item_id(parent_coord.second);
    }
  }

  return parent_hierarchy;
}

// 按桶内顺序追加直接孩子并返回本次追加数量。
int CrushWrapper::get_children(int id, list<int> *children) const
{
  // leaf?
  // 叶设备没有孩子，非法桶则返回不存在。
  if (id >= 0) {
    return 0;
  }

  auto *b = get_bucket(id);
  if (IS_ERR(b)) {
    return -ENOENT;
  }

  // 保留每个槽位的原编号，不展开子桶。
  for (unsigned n=0; n<b->size; n++) {
    children->push_back(b->items[n]);
  }
  return b->size;
}

// 递归收集所有后代，返回遍历计数。
int CrushWrapper::get_all_children(int id, set<int> *children) const
{
  // leaf?
  // 叶设备终止递归且不再贡献后代。
  if (id >= 0) {
    return 0;
  }

  auto *b = get_bucket(id);
  // 无效子桶使本次遍历失败，已插入的后代仍在集合中。
  if (IS_ERR(b)) {
    return -ENOENT;
  }

  int c = 0;
  for (unsigned n = 0; n < b->size; n++) {
    // 集合按编号去重，计数则按遍历到的边累加。
    children->insert(b->items[n]);
    c++;
    auto r = get_all_children(b->items[n], children);
    // 子树出错时直接上传错误，不将负值累加到计数。
    if (r < 0)
      return r;
    c += r;
  }
  return c;
}

// 按目标类型截取子树，可排除设备类别影子桶。
void CrushWrapper::get_children_of_type(int id,
                                        int type,
					vector<int> *children,
					bool exclude_shadow) const
{
  if (id >= 0) {
    // 只有请求设备层时才收录叶节点。
    if (type == 0) {
      // want leaf?
      children->push_back(id);
    }
    return;
  }
  auto b = get_bucket(id);
  // 无效桶只终止当前路径。
  if (IS_ERR(b)) {
    return;
  }
  // 已低于目标层级时继续向下也不会命中。
  if (b->type < type) {
    // give up
    return;
  } else if (b->type == type) {
    // 到达指定层即停止下降，按开关决定是否收录影子桶。
    if (!is_shadow_item(b->id) || !exclude_shadow) {
      children->push_back(b->id);
    }
    return;
  }
  for (unsigned n = 0; n < b->size; n++) {
    // 将相同的影子过滤条件传给每条子路径。
    get_children_of_type(b->items[n], type, children, exclude_shadow);
  }
}

// 校验候选的故障域和子树归属，清理 upmap 时传入的是尚未过滤下线设备的覆盖结果。
int CrushWrapper::verify_upmap(CephContext *cct,
                               int rule_id,
                               int pool_size,
                               const vector<int>& up)
{
  auto rule = get_rule(rule_id);
  // 没有规则就无法验证故障域，向调用方报告缺失。
  if (IS_ERR(rule) || !rule) {
    lderr(cct) << __func__ << " rule " << rule_id << " does not exist"
               << dendl;
    return -ENOENT;
  }
  int root_bucket = 0;
  // 游标跨输出段推进，记录下一段待检查的设备位置。
  int cursor = 0;
  // 按类型保存本段的选择数量，同类型重复插入保留首次值。
  std::map<int, int> type_stack;
  for (unsigned step = 0; step < rule->len; ++step) {
    auto curstep = &rule->steps[step];
    ldout(cct, 10) << __func__ << " step " << step << dendl;
    switch (curstep->op) {
    case CRUSH_RULE_TAKE:
      {
        // 保存本段起点，等输出时再核对所属子树。
        root_bucket = curstep->arg1;
      }
      break;
    case CRUSH_RULE_CHOOSELEAF_FIRSTN:
    case CRUSH_RULE_CHOOSELEAF_INDEP:
      {
        int numrep = curstep->arg1;
        int type = curstep->arg2;
        // 零表示池大小，负数表示在池大小上扣减。
        if (numrep <= 0)
          numrep += pool_size;
        type_stack.emplace(type, numrep);
        // 直接选设备时没有额外父域需要分组。
        if (type == 0) // osd
          break;
        map<int, set<int>> osds_by_parent; // parent_of_desired_type -> osds
        // 这里按整个候选向量分组，不受输出段游标限制。
        for (auto osd : up) {
          auto parent = get_parent_of_type(osd, type, rule_id);
          // 仅负编号代表找到的父桶，未找到的设备不进入分组。
          if (parent < 0) {
            osds_by_parent[parent].insert(osd);
          } else {
            ldout(cct, 1) << __func__ << " unable to get parent of osd." << osd
                          << ", skipping for now"
                          << dendl;
          }
        }
        for (auto i : osds_by_parent) {
          // 同一故障域下有多个不同设备就违反选叶约束。
          if (i.second.size() > 1) {
            lderr(cct) << __func__ << " multiple osds " << i.second
                       << " come from same failure domain " << i.first
                       << dendl;
            return -EINVAL;
          }
        }
      }
      break;

    case CRUSH_RULE_CHOOSE_FIRSTN:
    case CRUSH_RULE_CHOOSE_INDEP:
      {
        int numrep = curstep->arg1;
        int type = curstep->arg2;
        // 普通选择也按池大小展开非正数量。
        if (numrep <= 0)
          numrep += pool_size;
        type_stack.emplace(type, numrep);
        // 设备层只参与输出数量计算。
        if (type == 0) // osd
          break;
        set<int> parents_of_type;
        // 对每个候选设备反查规则范围内的指定层级祖先。
        for (auto osd : up) {
          auto parent = get_parent_of_type(osd, type, rule_id);
          if (parent < 0) {
            parents_of_type.insert(parent);
          } else {
            ldout(cct, 1) << __func__ << " unable to get parent of osd." << osd
                          << ", skipping for now"
                          << dendl;
          }
        }
        // 普通选择只限制不同父桶数的上界，不要求每桶只有一个设备。
        if ((int)parents_of_type.size() > numrep) {
          lderr(cct) << __func__ << " number of buckets "
                     << parents_of_type.size() << " exceeds desired " << numrep
                     << dendl;
          return -EINVAL;
        }
      }
      break;

    case CRUSH_RULE_EMIT:
      {
        // 仅桶起点检查归属并推进游标，直接 TAKE 设备的段不消耗候选位置。
        if (root_bucket < 0) {
          int num_osds = 1;
          // 各层选择数量相乘得到本段最多应检查的位置数。
          for (auto &item : type_stack) {
            num_osds *= item.second;
          }
          // validate the osd's in subtree
          // 遇到候选向量末尾就停止，本处不要求填满规则数量。
          for (int c = 0; cursor < (int)up.size() && c < num_osds; ++cursor, ++c) {
            int osd = up[cursor];
            // 落在本段起点之外的替换会使整份候选失效。
            if (!subtree_contains(root_bucket, osd)) {
              lderr(cct) << __func__ << " osd " << osd << " not in bucket " << root_bucket << dendl;
              return -EINVAL;
            }
          }
        }
        // 清除本段层级和起点，下一段继续使用已推进的游标。
        type_stack.clear();
        root_bucket = 0;
      }
      break;
    // CHOOSE_MSR 不计入层级，纯 MSR 选择段到 EMIT 时最多检查一个位置的归属。
    default:
      // ignore
      break;
    }
  }
  return 0;
}

// 深度优先追加设备编号，同一设备可沿不同路径多次出现。
int CrushWrapper::_get_leaves(int id, list<int> *leaves) const
{
  ceph_assert(leaves);

  // Already leaf?
  // 起点本身是设备时直接收录。
  if (id >= 0) {
    leaves->push_back(id);
    return 0;
  }

  auto b = get_bucket(id);
  // 桶不存在时终止本次收集。
  if (IS_ERR(b)) {
    return -ENOENT;
  }

  for (unsigned n = 0; n < b->size; n++) {
    // 叶节点直接追加，子桶递归展开并向上传递失败。
    if (b->items[n] >= 0) {
      leaves->push_back(b->items[n]);
    } else {
      // is a bucket, do recursive call
      int r = _get_leaves(b->items[n], leaves);
      if (r < 0) {
        return r;
      }
    }
  }

  return 0; // all is well
}

// 按名称查询子树的去重设备集合。
int CrushWrapper::get_leaves(const string &name, set<int> *leaves) const
{
  ceph_assert(leaves);
  // 先清空输出，名称不存在时不会留下旧结果。
  leaves->clear();

  if (!name_exists(name)) {
    return -ENOENT;
  }

  int id = get_item_id(name);
  // 设备名直接对应单元素集合。
  if (id >= 0) {
    // already leaf
    leaves->insert(id);
    return 0;
  }

  list<int> unordered;
  // 先在局部列表收集，递归失败时不发布部分结果。
  int r = _get_leaves(id, &unordered);
  if (r < 0) {
    return r;
  }

  // 完整遍历后再按设备编号去重。
  for (auto &p : unordered) {
    leaves->insert(p);
  }

  return 0;
}

// 从设备或待挂接的桶向上补齐缺失层级，再沿父边传播权重。
int CrushWrapper::insert_item(
  CephContext *cct, int item, float weight, string name,
  const map<string,string>& loc,  // typename -> bucketname
  bool init_weight_sets)
{
  ldout(cct, 5) << "insert_item item " << item << " weight " << weight
		<< " name " << name << " loc " << loc << dendl;

  // 名称和位置先过字符检查，避免创建无法按名定位的节点。
  if (!is_valid_crush_name(name))
    return -EINVAL;

  if (!is_valid_crush_loc(cct, loc))
    return -EINVAL;

  // 在写入名称和建桶前检查浮点权重范围。
  int r = validate_weightf(weight);
  if (r < 0) {
    return r;
  }

  if (name_exists(name)) {
    // 同名只允许指回当前编号，防止抢占其他节点名称。
    if (get_item_id(name) != item) {
      ldout(cct, 10) << "device name '" << name << "' already exists as id "
		     << get_item_id(name) << dendl;
      return -EEXIST;
    }
  } else {
    // 新名称先登记，后续插入失败时此处没有自动回滚。
    set_item_name(item, name);
  }

  // 当前待挂接节点从目标开始，逐层替换为刚创建的父桶。
  int cur = item;

  // 1. create locations if locations don't exist
  // 2. add child in the location with 0 weight.
  // Check more detail of insert_item method declared in
  // CrushWrapper.h
  // 按类型编号从低到高搭建路径，跳过设备层。
  for (auto p = type_map.begin(); p != type_map.end(); ++p) {
    // ignore device type
    if (p->first == 0)
      continue;

    // skip types that are unspecified
    map<string,string>::const_iterator q = loc.find(p->second);
    // 位置未指定的层级允许直接跨过。
    if (q == loc.end()) {
      ldout(cct, 2) << "warning: did not specify location for '"
		    << p->second << "' level (levels are "
		    << type_map << ")" << dendl;
      continue;
    }

    // 位置指定的父桶尚不存在时，先建桶并以当前子树为唯一孩子。
    if (!name_exists(q->second)) {
      ldout(cct, 5) << "insert_item creating bucket " << q->second << dendl;
      int zero_weight = 0, new_bucket_id;
      // 暂以零权重连接，整条路径接通后再统一调权。
      int r = add_bucket(0, 0,
			 CRUSH_HASH_DEFAULT, p->first, 1, &cur, &zero_weight, &new_bucket_id);
      // 创建失败立即上传底层错误，之前建好的层级仍存在。
      if (r < 0) {
        ldout(cct, 1) << "add_bucket failure error: " << cpp_strerror(r)
		      << dendl;
        return r;
      }
      // 给新桶登记位置名，下一轮挂接这个新桶。
      set_item_name(new_bucket_id, q->second);
      
      cur = new_bucket_id;
      continue;
    }

    // add to an existing bucket
    int id = get_item_id(q->second);
    // 已有名称必须对应桶，不能把设备当父节点。
    if (!bucket_exists(id)) {
      ldout(cct, 1) << "insert_item doesn't have bucket " << id << dendl;
      return -EINVAL;
    }

    // check that we aren't creating a cycle.
    // 已存在可达路径时拒绝重复挂接。
    if (subtree_contains(id, cur)) {
      ldout(cct, 1) << "insert_item item " << cur << " already exists beneath "
		    << id << dendl;
      return -EINVAL;
    }

    // we have done sanity check above
    crush_bucket *b = get_bucket(id);

    // 同名桶的实际层级必须与位置键相符。
    if (p->first != b->type) {
      ldout(cct, 1) << "insert_item existing bucket has type "
	<< "'" << type_map[b->type] << "' != "
	<< "'" << type_map[p->first] << "'" << dendl;
      return -EINVAL;
    }

    // are we forming a loop?
    // 若新父桶已在当前子树内，反向挂接会形成环。
    if (subtree_contains(cur, b->id)) {
      ldout(cct, 1) << "insert_item " << cur << " already contains " << b->id
		    << "; cannot form loop" << dendl;
      return -ELOOP;
    }

    ldout(cct, 5) << "insert_item adding " << cur << " weight " << weight
		  << " to bucket " << id << dendl;
    // 接上首个已有父桶就结束建链，余下高层不再逐一校验。
    [[maybe_unused]] int r = bucket_add_item(b, cur, 0);
    ceph_assert(!r);
    break;
  }

  // adjust the item's weight in location
  // 只给启用初始化的叶设备同步设置权重集，正返回值表示找到父边。
  if (adjust_item_weightf_in_loc(cct, item, weight, loc,
				 item >= 0 && init_weight_sets) > 0) {
    // 设备上界是最大设备编号加一，允许中间有空号。
    if (item >= crush->max_devices) {
      crush->max_devices = item + 1;
      ldout(cct, 5) << "insert_item max_devices now " << crush->max_devices
		    << dendl;
    }
    // 挂接和调权完成后刷新按类别筛选的树，重建失败直接返回。
    r = rebuild_roots_with_classes(cct);
    if (r < 0) {
      ldout(cct, 0) << __func__ << " unable to rebuild roots with classes: "
                    << cpp_strerror(r) << dendl;
      return r;
    }
    return 0;
  }

  ldout(cct, 1) << "error: didn't find anywhere to add item " << item
		<< " in " << loc << dendl;
  // 没有可调权的父边时不能报告插入成功。
  return -EINVAL;
}


// 移动桶时先从原父桶摘下，再按新位置接入。
int CrushWrapper::move_bucket(
  CephContext *cct, int id, const map<string,string>& loc)
{
  // sorry this only works for buckets
  // 仅接受已登记的负编号桶。
  if (id >= 0)
    return -EINVAL;

  if (!item_exists(id))
    return -ENOENT;

  // get the name of the bucket we are trying to move for later
  // 摘除前保留原名称，供重新插入时使用。
  string id_name = get_item_name(id);

  // detach the bucket
  // 摘除成功返回定点总重，若返回负错误码，下面仍会将它当作权重传入。
  int bucket_weight = detach_bucket(cct, id);

  // insert the bucket back into the hierarchy
  // 将定点权重除以 65536 转回浮点值，新位置插入失败不会自动挂回。
  return insert_item(cct, id, bucket_weight / (float)0x10000, id_name, loc,
		     false);
}

// 解除一个直接父链接并返回桶本身的总权重。
int CrushWrapper::detach_bucket(CephContext *cct, int item)
{
  // 必须已有底层图且传入的是桶编号。
  if (!crush)
    return (-EINVAL);

  if (item >= 0)
    return (-EINVAL);

  // check that the bucket that we want to detach exists
  // 后续直接读取桶，调用者需确保该桶已经分配。
  ceph_assert(bucket_exists(item));

  // get the bucket's weight
  crush_bucket *b = get_bucket(item);
  // 在调整父边之前保存桶自身的定点权重。
  unsigned bucket_weight = b->weight;

  // get where the bucket is located
  // 按普通父链定位一条边，不扫描所有类别影子。
  pair<string, string> bucket_location = get_immediate_parent(item);

  // get the id of the parent bucket
  int parent_id = get_item_id(bucket_location.second);

  // get the parent bucket
  crush_bucket *parent_bucket = get_bucket(parent_id);

  if (!IS_ERR(parent_bucket)) {
    // zero out the bucket weight
    // 先扣减祖先总重及相应权重集，再删除父桶槽位。
    adjust_item_weight_in_bucket(cct, item, 0, parent_bucket->id, true);

    // remove the bucket from the parent
    bucket_remove_item(parent_bucket, item);
  // 没有父桶可继续，其他查桶错误原样返回。
  } else if (PTR_ERR(parent_bucket) != -ENOENT) {
    return PTR_ERR(parent_bucket);
  }

  // check that we're happy
  int test_weight = 0;
  map<string,string> test_location;
  test_location[ bucket_location.first ] = (bucket_location.second);

  // 重新按原位置查边，断言已无法取得原边权重。
  bool successful_detach = !(check_item_loc(cct, item, test_location,
					    &test_weight));
  ceph_assert(successful_detach);
  ceph_assert(test_weight == 0);

  return bucket_weight;
}

// 沿一条普通父链判断指定桶是否为祖先。
bool CrushWrapper::is_parent_of(int child, int p) const
{
  int parent = 0;
  // 每轮向上移动一级，无父可查即结束。
  while (!get_immediate_parent_id(child, &parent)) {
    if (parent == p) {
      return true;
    }
    child = parent;
  }
  return false;
}

// 保留两处桶编号，交换其内容和名称。
int CrushWrapper::swap_bucket(CephContext *cct, int src, int dst)
{
  // 两端都必须是已命名的桶。
  if (src >= 0 || dst >= 0)
    return -EINVAL;
  if (!item_exists(src) || !item_exists(dst))
    return -EINVAL;
  crush_bucket *a = get_bucket(src);
  crush_bucket *b = get_bucket(dst);
  // 排除祖孙交换，避免把桶挂入自己的子树。
  if (is_parent_of(a->id, b->id) || is_parent_of(b->id, a->id)) {
    return -EINVAL;
  }
  unsigned aw = a->weight;
  unsigned bw = b->weight;

  // swap weights
  // 先按交换后的总权重更新两侧祖先。
  adjust_item_weight(cct, a->id, bw);
  adjust_item_weight(cct, b->id, aw);

  // swap items
  map<int,unsigned> tmp;
  unsigned as = a->size;
  unsigned bs = b->size;
  // 每次删除首项后下一项会前移，按原始数量搬空源桶。
  for (unsigned i = 0; i < as; ++i) {
    int item = a->items[0];
    int itemw = crush_get_bucket_item_weight(a, 0);
    // 暂存源孩子及其边权重，稍后按编号顺序装入目标。
    tmp[item] = itemw;
    bucket_remove_item(a, item);
  }
  ceph_assert(a->size == 0);
  ceph_assert(b->size == bs);
  // 逐个取出目标孩子，保留各自权重接入已清空的源桶。
  for (unsigned i = 0; i < bs; ++i) {
    int item = b->items[0];
    int itemw = crush_get_bucket_item_weight(b, 0);
    bucket_remove_item(b, item);
    bucket_add_item(a, item, itemw);
  }
  ceph_assert(a->size == bs);
  ceph_assert(b->size == 0);
  // 用暂存内容填回目标，再核对双方孩子数量。
  for (auto t : tmp) {
    bucket_add_item(b, t.first, t.second);
  }
  ceph_assert(a->size == bs);
  ceph_assert(b->size == as);

  // swap names
  // 名称跟随内容交换，最后以新的父子关系重建影子树。
  swap_names(src, dst);
  return rebuild_roots_with_classes(cct);
}

// 为已有桶增加另一条父路径，原链接保持不变。
int CrushWrapper::link_bucket(
  CephContext *cct, int id, const map<string,string>& loc)
{
  // sorry this only works for buckets
  // 设备编号和未登记的桶不能作为链接源。
  if (id >= 0)
    return -EINVAL;

  if (!item_exists(id))
    return -ENOENT;

  // get the name of the bucket we are trying to move for later
  string id_name = get_item_name(id);

  crush_bucket *b = get_bucket(id);
  // 直接使用桶总重，转成插入接口要求的浮点单位。
  unsigned bucket_weight = b->weight;

  return insert_item(cct, id, bucket_weight / (float)0x10000, id_name, loc);
}

// 仅位置不匹配时才新建或搬移，重复请求返回零。
int CrushWrapper::create_or_move_item(
  CephContext *cct, int item, float weight, string name,
  const map<string,string>& loc,  // typename -> bucketname
  bool init_weight_sets)
{
  int ret = 0;
  int old_iweight;

  // 即使位置未变也先检查名称格式。
  if (!is_valid_crush_name(name))
    return -EINVAL;

  // 已在指定父桶时不应用传入的新权重。
  if (check_item_loc(cct, item, loc, &old_iweight)) {
    ldout(cct, 5) << "create_or_move_item " << item << " already at " << loc
		  << dendl;
  } else {
    // 已有父边时沿用原权重，只有新节点使用传入值。
    if (_search_item_exists(item)) {
      weight = get_item_weightf(item);
      ldout(cct, 10) << "create_or_move_item " << item
		     << " exists with weight " << weight << dendl;
      // 解除旧链接后重新插入，不在此处回滚搬移。
      remove_item(cct, item, true);
    }
    ldout(cct, 5) << "create_or_move_item adding " << item
		  << " weight " << weight
		  << " at " << loc << dendl;
    // 仅对需要初始化的设备写入各套权重。
    ret = insert_item(cct, item, weight, name, loc,
		      item >= 0 && init_weight_sets);
    // 将插入成功转换为有变更，负错误码保持原值。
    if (ret == 0)
      ret = 1;  // changed
  }
  return ret;
}

// 同步位置、权重和名称，返回零表示三者均无需改动。
int CrushWrapper::update_item(
  CephContext *cct, int item, float weight, string name,
  const map<string,string>& loc)  // typename -> bucketname
{
  ldout(cct, 5) << "update_item item " << item << " weight " << weight
		<< " name " << name << " loc " << loc << dendl;
  int ret = 0;

  // 在改动现有节点前校验名称、位置及权重。
  if (!is_valid_crush_name(name))
    return -EINVAL;

  if (!is_valid_crush_loc(cct, loc))
    return -EINVAL;

  ret = validate_weightf(weight);
  if (ret < 0) {
    return ret;
  }

  // compare quantized (fixed-point integer) weights!  
  // 权重以 1/65536 为单位，乘 65536 后截去小数再与原边权比较。
  int iweight = (int)(weight * (float)0x10000);
  int old_iweight;
  // 直接父边已存在时可就地更新。
  if (check_item_loc(cct, item, loc, &old_iweight)) {
    ldout(cct, 5) << "update_item " << item << " already at " << loc << dendl;
    if (old_iweight != iweight) {
      ldout(cct, 5) << "update_item " << item << " adjusting weight "
		    << ((float)old_iweight/(float)0x10000) << " -> " << weight
		    << dendl;
      // 先改指定位置的边权，再重建依赖该权重的影子树。
      adjust_item_weight_in_loc(cct, item, iweight, loc);
      ret = rebuild_roots_with_classes(cct);
      // 重建失败时提前结束，后续改名不会执行。
      if (ret < 0) {
	ldout(cct, 0) << __func__ << " unable to rebuild roots with classes: "
		      << cpp_strerror(ret) << dendl;
	return ret;
      }
      ret = 1;
    }
    // 权重未变也可能需要单独更新名称。
    if (get_item_name(item) != name) {
      ldout(cct, 5) << "update_item setting " << item << " name to " << name
		    << dendl;
      set_item_name(item, name);
      ret = 1;
    }
  } else {
    // 位置不符时先解除已登记节点的旧链接。
    if (item_exists(item)) {
      remove_item(cct, item, true);
    }
    ldout(cct, 5) << "update_item adding " << item << " weight " << weight
		  << " at " << loc << dendl;
    // 按请求权重重新插入，成功记作一次变更。
    ret = insert_item(cct, item, weight, name, loc);
    if (ret == 0)
      ret = 1;  // changed
  }
  return ret;
}

// 按桶槽顺序返回首次找到的桶总重或孩子边权重。
int CrushWrapper::get_item_weight(int id) const
{
  for (int bidx = 0; bidx < crush->max_buckets; bidx++) {
    crush_bucket *b = crush->buckets[bidx];
    if (b == NULL)
      continue;
    // 当前桶本身命中时直接使用其汇总值。
    if (b->id == id)
      return b->weight;
    // 否则按孩子位置读取算法对应的定点权重。
    for (unsigned i = 0; i < b->size; i++)
      if (b->items[i] == id)
	return crush_get_bucket_item_weight(b, i);
  }
  return -ENOENT;
}

// 仅在给定位置列出的桶中查找直接边权。
int CrushWrapper::get_item_weight_in_loc(int id, const map<string,string> &loc)
{
  for (map<string,string>::const_iterator l = loc.begin(); l != loc.end(); ++l) {

    int bid = get_item_id(l->second);
    // 跳过不存在的候选父桶。
    if (!bucket_exists(bid))
      continue;
    crush_bucket *b = get_bucket(bid);
    for (unsigned int i = 0; i < b->size; i++) {
      // 多处挂载时返回位置映射遍历中的首个命中值。
      if (b->items[i] == id) {
	return crush_get_bucket_item_weight(b, i);
      }
    }
  }
  return -ENOENT;
}

// 扫描所有父桶调整同一节点的边权，返回命中的桶数。
int CrushWrapper::adjust_item_weight(CephContext *cct, int id, int weight,
				     bool update_weight_sets)
{
  ldout(cct, 5) << __func__ << " " << id << " weight " << weight
		<< " update_weight_sets=" << (int)update_weight_sets
		<< dendl;
  int changed = 0;
  for (int bidx = 0; bidx < crush->max_buckets; bidx++) {
    if (!crush->buckets[bidx]) {
      continue;
    }
    // 槽位从零开始，对应桶编号从负一递减。
    int r = adjust_item_weight_in_bucket(cct, id, weight, -1-bidx,
					 update_weight_sets);
    // 只统计找到该孩子的父桶，单桶未命中不终止扫描。
    if (r > 0) {
      ++changed;
    }
  }
  // 所有父桶都未命中时才报告不存在。
  if (!changed) {
    return -ENOENT;
  }
  return changed;
}

// 调整指定父边，分别向祖先传播普通总重和各位置的替换总重。
int CrushWrapper::adjust_item_weight_in_bucket(
  CephContext *cct, int id, int weight,
  int bucket_id,
  bool update_weight_sets)
{
  ldout(cct, 5) << __func__ << " " << id << " weight " << weight
		<< " in bucket " << bucket_id
		<< " update_weight_sets=" << (int)update_weight_sets
		<< dendl;
  int changed = 0;
  // 无效父桶没有可以更新的边。
  if (!bucket_exists(bucket_id)) {
    return -ENOENT;
  }
  crush_bucket *b = get_bucket(bucket_id);
  for (unsigned int i = 0; i < b->size; i++) {
    if (b->items[i] == id) {
      // 按开关决定是否同步覆盖该孩子的权重集。
      int diff = bucket_adjust_item_weight(cct, b, id, weight,
					   update_weight_sets);
      ldout(cct, 5) << __func__ << " " << id << " diff " << diff
		    << " in bucket " << bucket_id << dendl;
      // 父桶普通总重向上更新时关闭同步，以免抹掉各位置的独立权重。
      adjust_item_weight(cct, bucket_id, b->weight, false);
      changed++;
    }
  }
  // update weight-sets so they continue to sum
  // 即使本桶没有命中目标，也会检查各套选择参数的聚合值。
  for (auto& p : choose_args) {
    auto &cmap = p.second;
    // 跳过没有参数数组或本桶未配置权重集的条目。
    if (!cmap.args) {
      continue;
    }
    crush_choose_arg *arg = &cmap.args[-1 - bucket_id];
    if (!arg->weight_set) {
      continue;
    }
    ceph_assert(arg->weight_set_positions > 0);
    // 每个副本位置单独累加全桶孩子的权重。
    vector<int> w(arg->weight_set_positions);
    for (unsigned i = 0; i < b->size; ++i) {
      for (unsigned j = 0; j < arg->weight_set_positions; ++j) {
	crush_weight_set *weight_set = &arg->weight_set[j];
	// 内层下标选择副本位置，外层下标选择孩子。
	w[j] += weight_set->weights[i];
      }
    }
    ldout(cct,5) << __func__ << "  adjusting bucket " << bucket_id
		 << " cmap " << p.first << " weights to " << w << dendl;
    ostringstream ss;
    // 将各位置合计作为本桶在上层的替换权重，返回码不计入命中数。
    choose_args_adjust_item_weight(cct, cmap, bucket_id, w, &ss);
  }
  // 返回值只反映普通边是否命中。
  if (!changed) {
    return -ENOENT;
  }
  return changed;
}

// 在位置列出的候选父桶中逐一改权。
int CrushWrapper::adjust_item_weight_in_loc(
  CephContext *cct, int id, int weight,
  const map<string,string>& loc,
  bool update_weight_sets)
{
  ldout(cct, 5) << "adjust_item_weight_in_loc " << id << " weight " << weight
		<< " in " << loc
		<< " update_weight_sets=" << (int)update_weight_sets
		<< dendl;
  int changed = 0;
  for (auto l = loc.begin(); l != loc.end(); ++l) {
    int bid = get_item_id(l->second);
    // 不存在的层级跳过，其他位置仍可命中。
    if (!bucket_exists(bid))
      continue;
    int r = adjust_item_weight_in_bucket(cct, id, weight, bid,
					 update_weight_sets);
    // 按命中桶数计数，完全未命中才返回错误。
    if (r > 0) {
      ++changed;
    }
  }
  if (!changed) {
    return -ENOENT;
  }
  return changed;
}

// 广度遍历子树，把每条叶设备边设为相同权重。
int CrushWrapper::adjust_subtree_weight(CephContext *cct, int id, int weight,
					bool update_weight_sets)
{
  ldout(cct, 5) << __func__ << " " << id << " weight " << weight << dendl;
  crush_bucket *b = get_bucket(id);
  // 起点无效直接传回查桶错误。
  if (IS_ERR(b))
    return PTR_ERR(b);
  int changed = 0;
  list<crush_bucket*> q;
  q.push_back(b);
  // 队列只存待展开的桶，逐个取出后检查孩子。
  while (!q.empty()) {
    b = q.front();
    q.pop_front();
    for (unsigned i=0; i<b->size; ++i) {
      int n = b->items[i];
      if (n >= 0) {
	// 叶边按开关同步权重集，计数按访问到的叶边累加。
	adjust_item_weight_in_bucket(cct, n, weight, b->id, update_weight_sets);
	++changed;
      } else {
	crush_bucket *sub = get_bucket(n);
	// 无效子桶跳过，有效子桶留到后续轮次展开。
	if (IS_ERR(sub))
	  continue;
	q.push_back(sub);
      }
    }
  }
  // 全部叶边处理完再刷新类别树，失败优先返回重建错误。
  int ret = rebuild_roots_with_classes(cct);
  if (ret < 0) {
    ldout(cct, 0) << __func__ << " unable to rebuild roots with classes: "
		  << cpp_strerror(ret) << dendl;
    return ret;
  }
  return changed;
}

// 判断节点是否挂在某个桶下，独立根仅有名称也不会命中。
bool CrushWrapper::check_item_present(int id) const
{
  bool found = false;

  for (int bidx = 0; bidx < crush->max_buckets; bidx++) {
    crush_bucket *b = crush->buckets[bidx];
    if (b == 0)
      continue;
    // 只检查直接孩子编号，遍历范围包括影子桶。
    for (unsigned i = 0; i < b->size; i++)
      if (b->items[i] == id)
	found = true;
  }
  return found;
}


// 返回按槽位找到的第一个普通父桶的类型名和节点名。
pair<string,string> CrushWrapper::get_immediate_parent(int id, int *_ret) const
{

  for (int bidx = 0; bidx < crush->max_buckets; bidx++) {
    crush_bucket *b = crush->buckets[bidx];
    if (b == 0)
      continue;
   // 排除影子桶，避免位置路径带上类别后缀。
   if (is_shadow_item(b->id))
      continue;
    for (unsigned i = 0; i < b->size; i++)
      if (b->items[i] == id) {
        // 命中后要求父桶名和类型名都已登记。
        string parent_id = name_map.at(b->id);
        string parent_bucket_type = type_map.at(b->type);
        if (_ret)
          *_ret = 0;
        return make_pair(parent_bucket_type, parent_id);
      }
  }

  // 未找到时返回空坐标，可选状态码区分缺失。
  if (_ret)
    *_ret = -ENOENT;

  return pair<string, string>();
}

// 直接查询普通父桶编号，成功才写输出。
int CrushWrapper::get_immediate_parent_id(int id, int *parent) const
{
  for (int bidx = 0; bidx < crush->max_buckets; bidx++) {
    crush_bucket *b = crush->buckets[bidx];
    if (b == 0)
      continue;
    // 过滤影子父边，使结果与按名称查询的路径一致。
    if (is_shadow_item(b->id))
      continue;
    for (unsigned i = 0; i < b->size; i++) {
      if (b->items[i] == id) {
	// 多父节点仅返回槽位顺序中的首个匹配。
	*parent = b->id;
	return 0;
      }
    }
  }
  return -ENOENT;
}

// 根据是否指定规则选择向上追父链或从规则起点向下搜。
int CrushWrapper::get_parent_of_type(int item, int type, int rule) const
{
  // 负规则号表示不限制规则，沿普通父链逐层上溯。
  if (rule < 0) {
    // no rule specified
    do {
      int r = get_immediate_parent_id(item, &item);
      // 找不到父桶用零表示，避免与有效的负桶编号混淆。
      if (r < 0) {
        return 0;
      }
    } while (get_bucket_type(item) != type);
    return item;
  }
  set<int> roots;
  // 指定规则时只从其显式取用的子树开始。
  find_takes_by_rule(rule, &roots);
  for (auto root : roots) {
    vector<int> candidates;
    // 允许类别影子桶参与匹配，保留规则限定的设备范围。
    get_children_of_type(root, type, &candidates, false);
    for (auto candidate : candidates) {
      // 同层候选中返回首个包含目标的子树根。
      if (subtree_contains(candidate, item)) {
	// note that here we assure that no two different buckets
	// from a single crush rule will share a same device,
	// which should generally be true.
        return candidate;
      }
    }
  }
  return 0; // not found
}

// 从图中所有无父桶的根收集目标层级子树。
void CrushWrapper::get_subtree_of_type(int type, vector<int> *subtrees) const
{
  set<int> roots;
  find_roots(&roots);
  for (auto r: roots) {
    const crush_bucket *b = get_bucket(r);
    // 跳过无法解析的根，继续搜索其他树。
    if (IS_ERR(b))
      continue;
    get_children_of_type(b->id, type, subtrees);
  }
}

// 根据规则是否取用对应影子桶判断设备类别是否仍被引用。
bool CrushWrapper::class_is_in_use(int class_id, ostream *ss)
{
  list<unsigned> rules;
  for (unsigned i = 0; i < crush->max_rules; ++i) {
    crush_rule *r = crush->rules[i];
    if (!r)
      continue;
    for (unsigned j = 0; j < r->len; ++j) {
      // 只检查能直接引用桶编号的起点指令。
      if (r->steps[j].op == CRUSH_RULE_TAKE) {
        int root = r->steps[j].arg1;
        for (auto &p : class_bucket) {
          auto& q = p.second;
          // 将类别对应的影子编号与起点比较，记录引用规则供报错使用。
          if (q.count(class_id) && q[class_id] == root) {
            rules.push_back(i);
          }
        }
      }
    }
  }
  // 没有规则引用即返回未使用，不依赖该类别下设备数量。
  if (rules.empty()) {
    return false;
  }
  if (ss) {
    ostringstream os;
    for (auto &p: rules) {
      os << "'" << get_rule_name(p) <<"',";
    }
    string out(os.str());
    out.resize(out.size() - 1); // drop last ','
    *ss << "still referenced by crush_rule(s): " << out;
  }
  return true;
}

// 保留类别编号，联动修改影子桶名称和类别双向索引。
int CrushWrapper::rename_class(const string& srcname, const string& dstname)
{
  auto i = class_rname.find(srcname);
  // 源类别缺失或新名已占用时不修改任何影子名称。
  if (i == class_rname.end())
    return -ENOENT;
  auto j = class_rname.find(dstname);
  if (j != class_rname.end())
    return -EEXIST;

  int class_id = i->second;
  ceph_assert(class_name.count(class_id));
  // rename any shadow buckets of old class name
  for (auto &it: class_map) {
    // 只改该类别的负编号影子桶，设备自身名称保持不变。
    if (it.first < 0 && it.second == class_id) {
        string old_name = get_item_name(it.first);
        size_t pos = old_name.find("~");
        ceph_assert(pos != string::npos);
        string name_no_class = old_name.substr(0, pos);
        string old_class_name = old_name.substr(pos + 1);
        // 旧后缀必须与类别记录一致，替换时保留原桶名前缀。
        ceph_assert(old_class_name == srcname);
        string new_name = name_no_class + "~" + dstname;
        // we do not use set_item_name
        // because the name is intentionally invalid
        name_map[it.first] = new_name;
        // 名称改变后需要重新构建节点反查表。
        have_rmaps = false;
    }
  }

  // rename class
  // 删除旧名称关联后以同一编号登记新名。
  class_rname.erase(srcname);
  class_name.erase(class_id);
  class_rname[dstname] = class_id;
  class_name[class_id] = dstname;
  return 0;
}

// 为每个普通根按已登记类别重新生成影子子树。
int CrushWrapper::populate_classes(
  const std::map<int32_t, map<int32_t, int32_t>>& old_class_bucket)
{
  // build set of previous used shadow ids
  set<int32_t> used_ids;
  // 预留旧影子编号，避免新建的其他类别抢占规则仍引用的编号。
  for (auto& p : old_class_bucket) {
    for (auto& q : p.second) {
      used_ids.insert(q.second);
    }
  }
  // accumulate weight values for each carg and bucket as we go. because it is
  // depth first, we will have the nested bucket weights we need when we
  // finish constructing the containing buckets.
  // 缓存各套参数中子桶按副本位置汇总的权重，供父桶复制。
  map<int,map<int,vector<int>>> cmap_item_weight; // cargs -> bno -> [bucket weight for each position]
  set<int> roots;
  // 仅从普通树出发，不能再对影子树派生影子。
  find_nonshadow_roots(&roots);
  for (auto &r : roots) {
    assert(r < 0);
    for (auto &c : class_name) {
      int clone;
      // 各次克隆共享预留编号集和权重缓存。
      int res = device_class_clone(r, c.first, old_class_bucket, used_ids,
				   &clone, &cmap_item_weight);
      // 任一子树失败即停止，已生成的其他影子不会在此撤销。
      if (res < 0)
	return res;
    }
  }
  return 0;
}

// 清除旧影子根及其下属桶，为按新拓扑重建做准备。
int CrushWrapper::trim_roots_with_class(CephContext *cct)
{
  set<int> roots;
  find_shadow_roots(&roots);
  for (auto &r : roots) {
    // 跳过设备，避免删除普通树共享的叶节点。
    if (r >= 0)
      continue;
    // 递归移除影子桶，失败时将首个错误交给上层。
    int res = remove_root(cct, r);
    if (res)
      return res;
  }
  // there is no need to reweight because we only remove from the
  // root and down
  return 0;
}

// 分配非负类别编号，优先沿用递增序列。
int32_t CrushWrapper::_alloc_class_id() const {
  // 首个类别从零开始。
  if (class_name.empty()) {
    return 0;
  }
  int32_t class_id = class_name.rbegin()->first + 1;
  // 最大编号的后继仍非负时直接使用。
  if (class_id >= 0) {
    return class_id;
  }
  // wrapped, pick a random start and do exhaustive search
  uint32_t upperlimit = std::numeric_limits<int32_t>::max();
  upperlimit++;
  // 否则随机选择搜索起点，在非负范围内寻找空洞。
  class_id = rand() % upperlimit;
  const auto start = class_id;
  do {
    if (!class_name.count(class_id)) {
      return class_id;
    } else {
      class_id++;
      // 越过非负范围后从零继续查找。
      if (class_id < 0) {
        class_id = 0;
      }
    }
  } while (class_id != start);
  // 绕回起点仍未找到空位时终止进程。
  ceph_abort_msg("no available class id");
}

// 批量为指定子树的叶设备登记类别，影子树需另行刷新。
int CrushWrapper::set_subtree_class(
  const string& subtree,
  const string& new_class)
{
  // 起点名称不存在时不创建类别。
  if (!name_exists(subtree)) {
    return -ENOENT;
  }

  // 先取得或分配类别编号，随后按桶展开子树。
  int new_class_id = get_or_create_class_id(new_class);
  int id = get_item_id(subtree);
  list<int> q = { id };
  while (!q.empty()) {
    int id = q.front();
    q.pop_front();
    crush_bucket *b = get_bucket(id);
    // 遇到非法桶直接返回，之前写入的设备类别仍保留。
    if (IS_ERR(b)) {
      return PTR_ERR(b);
    }
    for (unsigned i = 0; i < b->size; ++i) {
      int item = b->items[i];
      // 叶设备直接覆盖归属，子桶入队继续向下遍历。
      if (item >= 0) {
	class_map[item] = new_class_id;
      } else {
	q.push_back(item);
      }
    }
  }
  return 0;
}

// 转换按类别分树的旧拓扑，尽量让既有规则继续引用原编号。
int CrushWrapper::reclassify(
  CephContext *cct,
  ostream& out,
  const map<string,string>& classify_root,
  const map<string,pair<string,string>>& classify_bucket
  )
{
  map<int,string> reclassified_bucket; // orig_id -> class

  // classify_root
  // 先按整棵根子树处理，再处理按名称匹配的桶。
  for (auto& i : classify_root) {
    string root = i.first;
    // 待转换根必须已存在。
    if (!name_exists(root)) {
      out << "root " << root << " does not exist" << std::endl;
      return -EINVAL;
    }
    int root_id = get_item_id(root);
    string new_class = i.second;
    // 取得目标类别编号，后续将为新普通桶登记该类别的影子。
    int new_class_id = get_or_create_class_id(new_class);
    out << "classify_root " << root << " (" << root_id
	<< ") as " << new_class << std::endl;

    // validate rules
    // 在重编号前检查所有规则的取用步骤。
    for (unsigned j = 0; j < crush->max_rules; j++) {
      if (crush->rules[j]) {
	auto rule = crush->rules[j];
	for (unsigned k = 0; k < rule->len; ++k) {
	  if (rule->steps[k].op == CRUSH_RULE_TAKE) {
	    int step_item = get_rule_arg1(j, k);
	    int original_item;
	    int c;
	    // 还原起点所指的原桶，无法拆分时停止转换。
	    int res = split_id_class(step_item, &original_item, &c);
	    if (res < 0)
	      return res;
	    if (c >= 0) {
	      // 若该根已有按类别取用的规则，拒绝再次转换。
	      if (original_item == root_id) {
		out << "  rule " << j << " includes take on root "
		    << root << " class " << c << std::endl;
		return -EINVAL;
	      }
	    }
	  }
	}
      }
    }

    // rebuild new buckets for root
    //cout << "before class_bucket: " << class_bucket << std::endl;
    // 保存旧编号到新普通桶编号的映射，稍后统一修正父边。
    map<int,int> renumber;
    list<int> q;
    q.push_back(root_id);
    while (!q.empty()) {
      int id = q.front();
      q.pop_front();
      // 每次取出一个待迁移桶，查找失败则返回底层错误。
      crush_bucket *bucket = get_bucket(id);
      if (IS_ERR(bucket)) {
	out << "cannot find bucket " << id
	    << ": " << cpp_strerror(PTR_ERR(bucket)) << std::endl;
	return PTR_ERR(bucket);
      }

      // move bucket
      // 分配新编号承载普通桶，旧编号留给目标类别。
      int new_id = get_new_bucket_id();
      out << "  renumbering bucket " << id << " -> " << new_id << std::endl;
      renumber[id] = new_id;
      crush->buckets[-1-new_id] = bucket;
      bucket->id = new_id;
      // 在旧槽创建同算法、同类型的空桶占位。
      crush->buckets[-1-id] = crush_make_bucket(crush,
						bucket->alg,
						bucket->hash,
						bucket->type,
						0, NULL, NULL);
      crush->buckets[-1-id]->id = id;
      // 选择参数随普通桶迁移，清空旧槽防止两处共用内部指针。
      for (auto& i : choose_args) {
	i.second.args[-1-new_id] = i.second.args[-1-id];
	memset(&i.second.args[-1-id], 0, sizeof(i.second.args[0]));
      }
      // 将旧编号登记为新普通桶的类别影子。
      class_bucket.erase(id);
      class_bucket[new_id][new_class_id] = id;
      // 原名移到新编号，旧编号改用带类别的影子名。
      name_map[new_id] = string(get_item_name(id));
      name_map[id] = string(get_item_name(id)) + "~" + new_class;

      for (unsigned j = 0; j < bucket->size; ++j) {
	// 继续迁移子桶，这一步保持叶设备现有类别。
	if (bucket->items[j] < 0) {
	  q.push_front(bucket->items[j]);
	} else {
	  // we don't reclassify the device here; if the users wants that,
	  // they can pass --set-subtree-class separately.
	}
      }
    }
    //cout << "mid class_bucket: " << class_bucket << std::endl;

    // 全图扫描父边，修正从迁移范围之外指向旧编号的引用。
    for (int i = 0; i < crush->max_buckets; ++i) {
      crush_bucket *b = crush->buckets[i];
      if (!b) {
	continue;
      }
      for (unsigned j = 0; j < b->size; ++j) {
	if (renumber.count(b->items[j])) {
	  b->items[j] = renumber[b->items[j]];
	}
      }
    }

    // 按新编号重建影子，失败时不会撤回前面的迁移。
    int r = rebuild_roots_with_classes(cct);
    if (r < 0) {
      out << "failed to rebuild_roots_with_classes: " << cpp_strerror(r)
	  << std::endl;
      return r;
    }
    //cout << "final class_bucket: " << class_bucket << std::endl;
  }

  // classify_bucket
  // 暂存源桶到普通目标桶的搬移计划。
  map<int,int> send_to;  // source bucket -> dest bucket
  // 收集准备复用的影子编号和名称，等孩子迁完后登记。
  map<int,map<int,int>> new_class_bucket;
  map<int,string> new_bucket_names;
  // 保存新普通桶的默认挂接位置，并按名称去重。
  map<int,map<string,string>> new_buckets;
  map<string,int> new_bucket_by_name;
  for (auto& i : classify_bucket) {
    const string& match = i.first;  // prefix% or %suffix
    const string& new_class = i.second.first;
    const string& default_parent = i.second.second;
    // 新建桶没有其他父边时依赖这个默认父桶。
    if (!name_exists(default_parent)) {
      out << "default parent " << default_parent << " does not exist"
	  << std::endl;
      return -EINVAL;
    }
    int default_parent_id = get_item_id(default_parent);
    crush_bucket *default_parent_bucket = get_bucket(default_parent_id);
    assert(default_parent_bucket);
    // 取默认父桶的类型名作为位置映射的键。
    string default_parent_type_name = get_type_name(default_parent_bucket->type);

    out << "classify_bucket " << match << " as " << new_class
	<< " default bucket " << default_parent
	<< " (" << default_parent_type_name << ")" << std::endl;

    int new_class_id = get_or_create_class_id(new_class);
    for (int j = 0; j < crush->max_buckets; ++j) {
      crush_bucket *b = crush->buckets[j];
      // 跳过空槽和影子，只转换普通桶。
      if (!b || is_shadow_item(b->id)) {
	continue;
      }
      string name = get_item_name(b->id);
      // 名称太短时无法同时容纳固定部分和基名。
      if (name.length() < match.length()) {
	continue;
      }
      string basename;
      // 前置通配符匹配固定后缀，截取前半部分作为普通桶名。
      if (match[0] == '%') {
	if (match.substr(1) != name.substr(name.size() - match.size() + 1)) {
	  continue;
	}
	basename = name.substr(0, name.size() - match.size() + 1);
      // 后置通配符匹配固定前缀，截取剩余部分作为普通桶名。
      } else if (match[match.size() - 1] == '%') {
	if (match.substr(0, match.size() - 1) !=
	    name.substr(0, match.size() - 1)) {
	  continue;
	}
	basename = name.substr(match.size() - 1);
      // 精确命中时直接归并到默认父桶。
      } else if (match == name) {
	basename = default_parent;
      } else {
	continue;
      }
      cout << "match " << match << " to " << name << " basename " << basename
	   << std::endl;
      // look up or create basename bucket
      int base_id;
      // 优先复用图中已有的普通桶。
      if (name_exists(basename)) {
	base_id = get_item_id(basename);
	cout << "  have base " << base_id << std::endl;
      // 本轮计划中同名的普通桶也只创建一次。
      } else if (new_bucket_by_name.count(basename)) {
	base_id = new_bucket_by_name[basename];
	cout << "  already creating base " << base_id << std::endl;
      } else {
	// 缺少目标时按源桶属性新建空桶并预留编号。
	base_id = get_new_bucket_id();
	crush->buckets[-1-base_id] = crush_make_bucket(crush,
						       b->alg,
						       b->hash,
						       b->type,
						       0, NULL, NULL);
	crush->buckets[-1-base_id]->id = base_id;
	name_map[base_id] = basename;
	new_bucket_by_name[basename] = base_id;
	cout << "  created base " << base_id << std::endl;

	// 记录默认位置，等所有搬移完成再判断是否需要挂接。
	new_buckets[base_id][default_parent_type_name] = default_parent;
      }
      // 源桶编号保留作影子，孩子将汇入对应的普通桶。
      send_to[b->id] = base_id;
      new_class_bucket[base_id][new_class_id] = b->id;
      new_bucket_names[b->id] = basename + "~" + get_class_name(new_class_id);

      // make sure devices are classified
      for (unsigned i = 0; i < b->size; ++i) {
	int item = b->items[i];
	// 仅给当前桶直接包含的设备登记类别。
	if (item >= 0) {
	  class_map[item] = new_class_id;
	}
      }
    }
  }

  // no name_exists() works below,
  // 新桶名称直接写入正向表，后续反查需要重建缓存。
  have_rmaps = false;

  // copy items around
  //cout << "send_to " << send_to << std::endl;
  set<int> roots;
  find_roots(&roots);
  // 按记录的源和目标桶逐一迁移孩子。
  for (auto& i : send_to) {
    crush_bucket *from = get_bucket(i.first);
    crush_bucket *to = get_bucket(i.second);
    cout << "moving items from " << from->id << " (" << get_item_name(from->id)
	 << ") to " << to->id << " (" << get_item_name(to->id) << ")"
	 << std::endl;
    for (unsigned j = 0; j < from->size; ++j) {
      int item = from->items[j];
      int r;
      map<string,string> to_loc;
      // 用目标桶类型和名称组成接入位置。
      to_loc[get_type_name(to->type)] = get_item_name(to->id);
      if (item >= 0) {
	// 目标子树已有该设备时不重复插入。
	if (subtree_contains(to->id, item)) {
	  continue;
	}
	map<string,string> from_loc;
	from_loc[get_type_name(from->type)] = get_item_name(from->id);
	// 从源父边读取权重，避免取到同一设备在其他路径上的值。
	auto w = get_item_weightf_in_loc(item, from_loc);
	r = insert_item(cct, item,
			w,
			get_item_name(item),
			to_loc);
      } else {
	// 子桶也必须有对应的普通桶，否则无法还原普通层级。
	if (!send_to.count(item)) {
	  lderr(cct) << "item " << item << " in bucket " << from->id
	       << " is not also a reclassified bucket" << dendl;
	  return -EINVAL;
	}
	int newitem = send_to[item];
	// 已经接入的子树无需再次链接。
	if (subtree_contains(to->id, newitem)) {
	  continue;
	}
	// 只把对应普通桶挂到新父桶下。
	r = link_bucket(cct, newitem, to_loc);
      }
      // 设备插入或子桶链接失败都会终止余下迁移。
      if (r != 0) {
	cout << __func__ << " err from insert_item: " << cpp_strerror(r)
	     << std::endl;
	return r;
      }
    }
  }

  // make sure new buckets have parents
  for (auto& i : new_buckets) {
    int parent;
    // 新桶已通过搬移获得父边时无需再挂到默认位置。
    if (get_immediate_parent_id(i.first, &parent) < 0) {
      cout << "new bucket " << i.first << " missing parent, adding at "
	   << i.second << std::endl;
      // 对仍无父边的新桶补上默认链接，失败直接返回。
      int r = link_bucket(cct, i.first, i.second);
      if (r != 0) {
	cout << __func__ << " err from insert_item: " << cpp_strerror(r)
	     << std::endl;
	return r;
      }
    }
  }

  // set class mappings
  //cout << "pre class_bucket: " << class_bucket << std::endl;
  // 先登记需要保留的影子编号，供最后一次重建复用。
  for (auto& i : new_class_bucket) {
    for (auto& j : i.second) {
      class_bucket[i.first][j.first] = j.second;
    }

  }
  //cout << "post class_bucket: " << class_bucket << std::endl;
  // 替换旧桶名称，使影子能按普通桶名和类别定位。
  for (auto& i : new_bucket_names) {
    name_map[i.first] = i.second;
  }

  // 最终按合并后的普通树派生各类别树。
  int r = rebuild_roots_with_classes(cct);
  if (r < 0) {
    out << "failed to rebuild_roots_with_classes: " << cpp_strerror(r)
	<< std::endl;
    return r;
  }
  //cout << "final class_bucket: " << class_bucket << std::endl;

  return 0;
}

// 为迁移中的新桶寻找空槽，必要时扩展桶表。
int CrushWrapper::get_new_bucket_id()
{
  for (int index = 0; index < crush->max_buckets; index++) {
    // 空槽下标转换成从负一开始的桶编号。
    if (crush->buckets[index] == nullptr) {
      return -index - 1;
    }
  }
  // 没有空洞时仅在末尾增加一个槽。
  ++crush->max_buckets;
  crush->buckets = (struct crush_bucket**)realloc(
    crush->buckets,
    sizeof(crush->buckets[0]) * crush->max_buckets);
  // 所有选择参数数组同步扩展，原长度应等于扩展前桶数。
  for (auto& i : choose_args) {
    assert(i.second.size == (__u32)crush->max_buckets - 1);
    ++i.second.size;
    i.second.args = (struct crush_choose_arg*)realloc(
      i.second.args,
      sizeof(i.second.args[0]) * i.second.size);
  }
  return -crush->max_buckets;
}

// 自底向上重算普通树和选择参数权重，再派生影子树。
void CrushWrapper::reweight(CephContext *cct)
{
  set<int> roots;
  // 影子树会重建，因此只枚举普通根。
  find_nonshadow_roots(&roots);
  for (auto id : roots) {
    if (id >= 0)
      continue;
    crush_bucket *b = get_bucket(id);
    ldout(cct, 5) << "reweight root bucket " << id << dendl;
    // 先由底层按桶算法递归刷新普通总权重。
    int r = crush_reweight_bucket(crush, b);
    ceph_assert(r == 0);

    // 每套选择参数分别聚合，根没有上级可接收返回的总重。
    for (auto& i : choose_args) {
      //cout << "carg " << i.first << std::endl;
      vector<uint32_t> w;  // discard top-level weights
      reweight_bucket(b, i.second, &w);
    }
  }
  // 这里用断言要求重建成功，没有向调用者返回错误的通道。
  int r = rebuild_roots_with_classes(cct);
  ceph_assert(r == 0);
}

// 递归汇总子树的替换权重并回填父边。
void CrushWrapper::reweight_bucket(
  crush_bucket *b,
  crush_choose_arg_map& arg_map,
  vector<uint32_t> *weightv)
{
  // 由负桶编号定位参数，位置数量决定输出向量长度。
  int idx = -1 - b->id;
  unsigned npos = arg_map.args[idx].weight_set_positions;
  //cout << __func__ << " " << b->id << " npos " << npos << std::endl;
  weightv->resize(npos);
  for (unsigned i = 0; i < b->size; ++i) {
    int item = b->items[i];
    // 叶边虽按位置循环，实际每次读取的都是首组权重。
    if (item >= 0) {
      for (unsigned pos = 0; pos < npos; ++pos) {
	(*weightv)[pos] += arg_map.args[idx].weight_set->weights[i];
      }
    } else {
      vector<uint32_t> subw(npos);
      crush_bucket *sub = get_bucket(item);
      assert(sub);
      // 子桶先算完自己的各位置总重，再由当前层累加。
      reweight_bucket(sub, arg_map, &subw);
      for (unsigned pos = 0; pos < npos; ++pos) {
	(*weightv)[pos] += subw[pos];
	// strash the real bucket weight as the weights for this reference
	// 此处也只写首组的同一槽，后一个位置会覆盖前一个。
	arg_map.args[idx].weight_set->weights[i] = subw[pos];
      }
    }
  }
  //cout << __func__ << " finish " << b->id << " " << *weightv << std::endl;
}
// 校验规则名及指定编号，允许调用者请求自动选槽。
int CrushWrapper::_find_free_rule_id(const string& name, int rno, ostream *err) const
{
  // 名称已占用时即使另有空编号也不能添加。
  if (rule_exists(name)) {
    if (err)
      *err << "rule " << name << " exists";
    return -EEXIST;
  }
  // 非负编号要求精确使用该槽，冲突时返回已存在。
  if (rno >= 0) {
    if (rule_exists(rno)) {
      if (err)
        *err << "rule with ruleno " << rno << " exists";
      return -EEXIST;
    }
  } else {
    // 自动分配先复用空洞，全满时返回现有表的末尾之后。
    for (rno = 0; rno < get_max_rules(); rno++) {
      if (!rule_exists(rno))
        break;
    }
  }
  return rno;
}

// 按设备类别把普通起点替换为对应影子编号。
int CrushWrapper::_resolve_root_to_class(
  int &root, const string &root_name,
  const string &device_class,
  ostream *err)
{
  // 空类别保留原起点。
  if (device_class.empty())
    return 0;
  // 类别本身必须已登记。
  if (!class_exists(device_class)) {
    if (err)
      *err << "device class " << device_class << " does not exist";
    return -EINVAL;
  }
  int c = get_class_id(device_class);
  // 类别存在也不代表该根有对应的影子映射。
  if (class_bucket.count(root) == 0 ||
      class_bucket[root].count(c) == 0) {
    if (err)
      *err << "root " << root_name << " has no devices with class "
           << device_class;
    return -EINVAL;
  }
  // 查找成功后才改写调用者将写入规则的起点。
  root = class_bucket[root][c];
  return 0;
}

// 独立选择分别设置域内选叶和外层选择的尝试次数。
static constexpr int kIndepChooseleafTries = 5;
static constexpr int kIndepChooseTries     = 100;

// 构造单起点规则，支持按指定故障域选叶或直接选设备。
int CrushWrapper::add_simple_rule_at(
  string name, string root_name,
  string failure_domain_name,
  int num_failure_domains,
  string device_class,
  string mode, int rule_type,
  int rno,
  ostream *err)
{
  // 先解决名称和编号冲突，失败不分配规则。
  rno = _find_free_rule_id(name, rno, err);
  if (rno < 0) return rno;

  // 未知起点无法写入取用指令。
  if (!name_exists(root_name)) {
    if (err)
      *err << "root item " << root_name << " does not exist";
    return -ENOENT;
  }
  int root = get_item_id(root_name);
  int type = 0;
  // 缺省使用设备层，显式故障域必须能解析为类型号。
  if (failure_domain_name.length()) {
    type = get_type_id(failure_domain_name);
    if (type < 0) {
      if (err)
	*err << "unknown type " << failure_domain_name;
      return -EINVAL;
    }
  }
  // 有类别限制时从影子树开始放置。
  int r = _resolve_root_to_class(root, root_name, device_class, err);
  if (r < 0)
    return r;
  // 模式决定使用顺序填充还是按位置独立选择。
  if (mode != "firstn" && mode != "indep") {
    if (err)
      *err << "unknown mode " << mode;
    return -EINVAL;
  }

  // 基础三步为取用、选择、输出，独立模式多两步重试设置。
  int steps = 3;
  if (mode == "indep")
    steps = 5;
  crush_rule *rule = crush_make_rule(steps, rule_type);
  ceph_assert(rule);
  int step = 0;
  // 在开始选取之前写入两层尝试次数。
  if (mode == "indep") {
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, kIndepChooseleafTries, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, kIndepChooseTries, 0);
  }
  // 从已解析的普通根或类别根开始。
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, root, 0);
  // 非正数量统一写成零，执行时按输出上限选择，不保留负数表示的扣减量。
  if (type)
    crush_rule_set_step(
      rule, step++,
      mode == "firstn" ? CRUSH_RULE_CHOOSELEAF_FIRSTN :
      CRUSH_RULE_CHOOSELEAF_INDEP,
      num_failure_domains <= 0 ? CRUSH_CHOOSE_N : num_failure_domains,
      type);
  else
    // 设备层直接选择，无需再次下钻。
    crush_rule_set_step(
      rule, step++,
      mode == "firstn" ? CRUSH_RULE_CHOOSE_FIRSTN :
      CRUSH_RULE_CHOOSE_INDEP,
      num_failure_domains <= 0 ? CRUSH_CHOOSE_N : num_failure_domains,
      0);
  // 输出本段选出的设备。
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);

  // 底层接收成功后才由图持有这条规则。
  int ret = crush_add_rule(crush, rule, rno);
  if(ret < 0) {
    *err << "failed to add rule " << rno << " because " << cpp_strerror(ret);
    // 加入失败时释放尚未交给图的规则并返回错误。
    free(rule);
    return ret;
  }
  // 成功后绑定名称，使旧反查缓存失效。
  set_rule_name(rno, name);
  have_rmaps = false;
  return rno;
}

// 使用自动分配的规则号创建单起点规则。
int CrushWrapper::add_simple_rule(
  string name, string root_name,
  string failure_domain_name,
  int num_failure_domains,
  string device_class,
  string mode, int rule_type,
  ostream *err)
{
  return add_simple_rule_at(
    name, root_name, failure_domain_name, num_failure_domains,
    device_class,
    mode,
    rule_type, -1, err);
}

// 构造先选区域、再在各区域内选设备的跨区规则。
int CrushWrapper::add_simple_stretch_rule_at(
  string name, string root_name,
  string zone_failure_domain_name,
  string osd_failure_domain_name,
  int num_failure_domains, int num_replica_per_zone,
  string device_class,
  string mode, int rule_type,
  bool force,
  int rno,
  ostream *err)
{
  // 名称或编号冲突时不继续检查拓扑。
  rno = _find_free_rule_id(name, rno, err);
  if (rno < 0) return rno;

  // 取用的根必须先在图中登记。
  if (!name_exists(root_name)) {
    if (err)
      *err << "root item " << root_name << " does not exist";
    return -ENOENT;
  }
  int root = get_item_id(root_name);
  // 区域层必须显式指定且能解析为已知类型。
  if (zone_failure_domain_name.empty()) {
    if (err)
      *err << "zone failure domain name must not be empty";
    return -EINVAL;
  }
  int zone_type = get_type_id(zone_failure_domain_name);
  if (zone_type < 0) {
    if (err)
      *err << "unknown type " << zone_failure_domain_name;
    return -EINVAL;
  }
  // 区内故障域也必须有名称，即使要直接选择设备。
  if (osd_failure_domain_name.empty()) {
    if (err)
      *err << "osd failure domain name must not be empty";
    return -EINVAL;
  }
  int osd_type = get_type_id(osd_failure_domain_name);
  if (osd_type < 0) {
    if (err)
      *err << "unknown type " << osd_failure_domain_name;
    return -EINVAL;
  }
  // 先限定类别，后续区域容量检查才会使用同一棵树。
  int r = _resolve_root_to_class(root, root_name, device_class, err);
  if (r < 0)
    return r;

  // 区域数和每区副本数都要求为正，强制模式也不能跳过。
  if (num_failure_domains <= 0) {
    if (err)
      *err << "num_failure_domains = " << num_failure_domains << " is less than or equal to 0";
    return -EINVAL;
  }

  if (num_replica_per_zone <= 0) {
    if (err)
      *err << "num_replica_per_zone = " << num_replica_per_zone << " is less than or equal to 0";
    return -EINVAL;
  }

  std::vector<int> children;
  // 允许遍历类别影子层，统计实际可见的区域。
  get_children_of_type(root, zone_type, &children, false);
  // 非强制模式要求区域数完全相等，额外区域也会触发拒绝。
  if (int(children.size()) != num_failure_domains && !force) {
    if (err)
      *err << "number of zones " << children.size() << " for type "
           << zone_failure_domain_name << " is not equal to num_failure_domains " << num_failure_domains;
    return -EINVAL;
  }

  // 强制模式跳过逐区容量预检。
  if (!force) {
    for (auto child : children) {
      std::vector<int> osd_failure_domains;
      // 在每个区域内单独列出候选故障域。
      get_children_of_type(child, osd_type, &osd_failure_domains, false);
      // 即使每域都能选到设备，域数也必须足够。
      if (int(osd_failure_domains.size()) < num_replica_per_zone) {
        if (err)
          *err << "zone " << get_item_name(child) << " has only " << osd_failure_domains.size()
               << " items of type " << osd_failure_domain_name
               << "; replica " << num_replica_per_zone << " per zone requires at least "
               << num_replica_per_zone << " " << osd_failure_domain_name << "s";
        return -EINVAL;
      }
      int valid_osd_failure_domains = 0;
      for (auto osd_failure_domain : osd_failure_domains) {
        std::vector<int> osds;
        // 再向下检查叶设备，空域不能贡献副本。
        get_children_of_type(osd_failure_domain, 0, &osds, false);
        if (!osds.empty()) {
          ++valid_osd_failure_domains;
        }
      }
      // 非空域数不足时拒绝建规则，此处未按设备在线状态筛选。
      if (valid_osd_failure_domains < num_replica_per_zone) {
        if (err)
          *err << "zone " << get_item_name(child) << " does not have " << num_replica_per_zone
               << " " << osd_failure_domain_name << "s with at least one OSD";
        return -EINVAL;
      }
    }
  }

  // 强制模式仍须使用支持的区内选择方式。
  if (mode != "firstn" && mode != "indep") {
    if (err)
      *err << "unknown mode " << mode;
    return -EINVAL;
  }

  // 两层选择共需四步，独立模式另留两个调参位置。
  int steps = 4;
  if (mode == "indep") {
    steps = 6;
  }
  crush_rule *rule = crush_make_rule(steps, rule_type);
  ceph_assert(rule);
  int step = 0;
  // 独立模式在取用根之前写入选叶与选择重试限制。
  if (mode == "indep") {
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSELEAF_TRIES, kIndepChooseleafTries, 0);
    crush_rule_set_step(rule, step++, CRUSH_RULE_SET_CHOOSE_TRIES, kIndepChooseTries, 0);
  }
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, root, 0);
  // 区域层固定顺序选择，模式只改变区内的选择指令。
  crush_rule_set_step(
    rule, step++,
    CRUSH_RULE_CHOOSE_FIRSTN,
    num_failure_domains,
    zone_type);
  // as add_simple_rule_at(): chooseleaf of type 0 can return OSDs that are out
  // 指定桶类型时每个故障域选一片叶。
  if (osd_type)
    crush_rule_set_step(
        rule, step++,
        mode == "firstn" ? CRUSH_RULE_CHOOSELEAF_FIRSTN : CRUSH_RULE_CHOOSELEAF_INDEP,
        num_replica_per_zone,
        osd_type);
  else
    // 设备层直接按每区副本数取设备。
    crush_rule_set_step(
        rule, step++,
        mode == "firstn" ? CRUSH_RULE_CHOOSE_FIRSTN : CRUSH_RULE_CHOOSE_INDEP,
        num_replica_per_zone,
        0);
  // 合并各区结果后输出。
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);

  int ret = crush_add_rule(crush, rule, rno);
  // 注册失败时可选地写出原因，并释放未接管的规则。
  if(ret < 0) {
    if (err)
      *err << "failed to add rule " << rno << " because " << cpp_strerror(ret);
    free(rule);
    return ret;
  }
  // 图已接管规则，登记规则名后返回编号。
  set_rule_name(rno, name);
  have_rmaps = false;
  return rno;
}

// 保留跨区参数及强制标志，由底层自动选择空闲规则号。
int CrushWrapper::add_simple_stretch_rule(
  string name, string root_name,
  string zone_failure_domain_name,
  string osd_failure_domain_name,
  int num_failure_domains, int num_replica_per_zone,
  string device_class,
  string mode, int rule_type,
  bool force,
  ostream *err)
{
  return add_simple_stretch_rule_at(
    name, root_name,
    zone_failure_domain_name,
    osd_failure_domain_name,
    num_failure_domains, num_replica_per_zone,
    device_class, mode,
    rule_type, force,
    -1, err);
}

// 为每个故障域可放多个设备的场景生成多步重试规则。
int CrushWrapper::add_multi_osd_per_failure_domain_rule_at(
  string name, string root_name, string failure_domain_name,
  int num_failure_domains,
  int osds_per_failure_domain,
  string device_class,
  crush_rule_type rule_type,
  int rno,
  ostream *err)
{
  // 规则名必须唯一。
  if (rule_exists(name)) {
    if (err)
      *err << "rule " << name << " exists";
    return -EEXIST;
  }
  // 指定编号时拒绝覆盖，未指定则从最低空槽开始分配。
  if (rno >= 0) {
    if (rule_exists(rno)) {
      if (err)
        *err << "rule with ruleno " << rno << " exists";
      return -EEXIST;
    }
  } else {
    for (rno = 0; rno < get_max_rules(); rno++) {
      if (!rule_exists(rno))
        break;
    }
  }
  // 根缺失时无法确定第一步的取用范围。
  if (!name_exists(root_name)) {
    if (err)
      *err << "root item " << root_name << " does not exist";
    return -ENOENT;
  }
  int root = get_item_id(root_name);
  int type = 0;
  // 必须提供可解析的故障域名。
  if (failure_domain_name.length()) {
    type = get_type_id(failure_domain_name);
    if (type < 0) {
      if (err)
	*err << "unknown type " << failure_domain_name;
      return -EINVAL;
    // 设备已是叶节点，不能再从其下选择多个设备。
    } else if (type == 0) {
      if (err) {
        *err << "cannot automatically create msr rule with leaf failure domain: "
             << failure_domain_name;
      }
      return -EINVAL;
    }
  } else {
    // 缺少故障域时不能推断第一层选择目标。
    if (err) {
      *err << "cannot automatically create msr rule without "
           << "failure domain specified";
    }
    return -EINVAL;
  }
  // 若指定类别，两层选择都限制在影子树中。
  int r = _resolve_root_to_class(root, root_name, device_class, err);
  if (r < 0)
    return r;
  // 规则头必须声明支持多步重试的输出模式。
  if (rule_type != CRUSH_RULE_TYPE_MSR_INDEP &&
      rule_type != CRUSH_RULE_TYPE_MSR_FIRSTN) {
    if (err)
      *err << "unknown rule_type " << rule_type;
    return -EINVAL;
  }

  int steps = 4;
  crush_rule *rule = crush_make_rule(steps, rule_type);
  ceph_assert(rule);
  int step = 0;
  // 四步规则先限定根，再分两层选择，最后输出。
  crush_rule_set_step(rule, step++, CRUSH_RULE_TAKE, root, 0);
  // 第一层原样写入故障域数，MSR 执行时把零解释为输出上限。
  crush_rule_set_step(rule, step++,
		      CRUSH_RULE_CHOOSE_MSR,
		      num_failure_domains,
		      type);
  // 第二层在各域内取指定数量的零层设备。
  crush_rule_set_step(rule, step++,
		      CRUSH_RULE_CHOOSE_MSR,
		      osds_per_failure_domain,
		      0);
  crush_rule_set_step(rule, step++, CRUSH_RULE_EMIT, 0, 0);

  int ret = crush_add_rule(crush, rule, rno);
  // 注册失败时释放刚分配的规则，错误码交还调用方。
  if(ret < 0) {
    *err << "failed to add rule " << rno << " because " << cpp_strerror(ret);
    free(rule);
    return ret;
  }
  // 规则成功入表后再更新名称索引。
  set_rule_name(rno, name);
  have_rmaps = false;
  return rno;
}


// 固定采用独立位置的多步重试模式并自动分配编号。
int CrushWrapper::add_indep_multi_osd_per_failure_domain_rule(
  string name, string root_name,
  string failure_domain_name,
  int num_failure_domains,
  int osds_per_failure_domain,
  string device_class,
  ostream *err)
{
  return add_multi_osd_per_failure_domain_rule_at(
    name, root_name,
    failure_domain_name,
    num_failure_domains,
    osds_per_failure_domain,
    device_class,
    CRUSH_RULE_TYPE_MSR_INDEP,
    -1,
    err);
}

// 广度展开桶起点，收集各设备原始边权并返回权重和。
float CrushWrapper::_get_take_weight_osd_map(int root,
					     map<int,float> *pmap) const
{
  float sum = 0.0;
  list<int> q;
  q.push_back(root);
  //breadth first iterate the OSD tree
  while (!q.empty()) {
    int bno = q.front();
    q.pop_front();
    // 起点和入队的子节点都必须是有效的负编号桶。
    crush_bucket *b = crush->buckets[-1-bno];
    ceph_assert(b);
    for (unsigned j=0; j<b->size; ++j) {
      int item_id = b->items[j];
      // 设备按编号写入映射，重复路径会覆盖条目但总和仍逐边累加。
      if (item_id >= 0) { //it's an OSD
	float w = crush_get_bucket_item_weight(b, j);
	(*pmap)[item_id] = w;
	sum += w;
      } else { //not an OSD, expand the child later
	// 子桶留待后续展开，避免将桶总重和叶权重复计入。
	q.push_back(item_id);
      }
    }
  }
  return sum;
}

// 将本次权重折算为份额，累加到调用方已有的设备映射。
void CrushWrapper::_normalize_weight_map(float sum,
					 const map<int,float>& m,
					 map<int,float> *pmap) const
{
  for (auto& p : m) {
    // When the total weight is zero all the weights in m are zero as well, so
    // don't divide by it - that would yield inf / nan weights.
    // 总重非正时份额按零处理，避免除零。
    float w = (sum > 0) ? p.second / sum : 0.0f;
    map<int,float>::iterator q = pmap->find(p.first);
    // 首次出现的设备新建条目，已有设备叠加贡献。
    if (q == pmap->end()) {
      (*pmap)[p.first] = w;
    } else {
      q->second += w;
    }
  }
}

// 以一个取用桶下的全部叶边为归一化范围。
int CrushWrapper::get_take_weight_osd_map(int root, map<int,float> *pmap) const
{
  map<int,float> m;
  // 先收集原始权重，取得分母后再合入输出。
  float sum = _get_take_weight_osd_map(root, &m);
  _normalize_weight_map(sum, m, pmap);
  return 0;
}

// 估算规则覆盖设备的权重份额，不执行具体放置。
int CrushWrapper::get_rule_weight_osd_map(unsigned ruleno,
					  map<int,float> *pmap) const
{
  // 越界编号和已删除的空槽都无法提供规则。
  if (ruleno >= crush->max_rules)
    return -ENOENT;
  if (crush->rules[ruleno] == NULL)
    return -ENOENT;
  crush_rule *rule = crush->rules[ruleno];

  // build a weight map for each TAKE in the rule, and then merge them

  // We do handles varying object counts across multiple takes.
  // However, the ultimate object placement is subject to the
  // pool size constraint, which might restrict the number of
  // objects selected by the Crush rule (Also, note that doing this
  // right is also a function of the pool, since the crush rule
  // might choose 2 + choose 2 but pool size may only be 3.)
  float sum = 0;
  map<int,float> m;
  for (unsigned i=0; i<rule->len; ++i) {
    // 只展开取用起点，后续选择数量和池大小不参与此估算。
    if (rule->steps[i].op == CRUSH_RULE_TAKE) {
      int n = rule->steps[i].arg1;
      // 直接取用设备时给它单位权重，并把累计分母重设为一。
      if (n >= 0) {
	m[n] = 1.0;
	sum = 1.0;
      } else {
	// 桶起点则把整棵子树的叶边权重加到分母。
	sum += _get_take_weight_osd_map(n, &m);
      }
    }
  }
  // 所有起点共用最后得到的分母。
  _normalize_weight_map(sum, m, pmap);

  return 0;
}

// 释放规则并保留编号空洞，随后清理可能失去引用的类别。
int CrushWrapper::remove_rule(int ruleno)
{
  // 调用者需提供非负编号，这里只检查上界和空槽。
  if (ruleno >= (int)crush->max_rules)
    return -ENOENT;
  if (crush->rules[ruleno] == NULL)
    return -ENOENT;
  // 销毁规则后清空槽位，其他池引用的规则号不变。
  crush_destroy_rule(crush->rules[ruleno]);
  crush->rules[ruleno] = NULL;
  // 移除名称并使反查表失效，影子重建失败也不会恢复规则。
  rule_name_map.erase(ruleno);
  have_rmaps = false;
  return rebuild_roots_with_classes(nullptr);
}

// 可选地同步所有位置的覆盖权重，再调用底层调整普通边。
int CrushWrapper::bucket_adjust_item_weight(
  CephContext *cct, crush_bucket *bucket, int item, int weight,
  bool adjust_weight_sets)
{
  if (adjust_weight_sets) {
    unsigned position;
    // 替换权重按桶内位置索引，必须先定位设备所在槽。
    for (position = 0; position < bucket->size; position++)
      if (bucket->items[position] == item)
	break;
    // 调用前应已确认该节点是直接孩子。
    ceph_assert(position != bucket->size);
    for (auto &w : choose_args) {
      crush_choose_arg_map &arg_map = w.second;
      crush_choose_arg *arg = &arg_map.args[-1-bucket->id];
      // 每套参数的每个副本位置都写入同一个新值。
      for (__u32 j = 0; j < arg->weight_set_positions; j++) {
	crush_weight_set *weight_set = &arg->weight_set[j];
	weight_set->weights[position] = weight;
      }
    }
  }
  // 普通权重差值由桶算法计算并返回。
  return crush_bucket_adjust_item_weight(crush, bucket, item, weight);
}

// 创建底层桶并为已有选择参数表补齐相应槽位。
int CrushWrapper::add_bucket(
  int bucketno, int alg, int hash, int type, int size,
  int *items, int *weights, int *idout)
{
  // 零算法号请求默认算法，无法选出时拒绝建桶。
  if (alg == 0) {
    alg = get_default_bucket_alg();
    if (alg == 0)
      return -EINVAL;
  }
  // 按算法、散列和孩子数组构造桶，分配失败走断言。
  crush_bucket *b = crush_make_bucket(crush, alg, hash, type, size, items,
				      weights);
  ceph_assert(b);
  ceph_assert(idout);
  // 登记桶后用返回的负编号确定参数位置，此处没有提前检查返回码。
  int r = crush_add_bucket(crush, bucketno, b, idout);
  int pos = -1 - *idout;
  for (auto& p : choose_args) {
    crush_choose_arg_map& cmap = p.second;
    unsigned new_size = crush->max_buckets;
    if (cmap.args) {
      // 底层桶表扩容时同步扩展参数数组。
      if ((int)cmap.size < crush->max_buckets) {
	cmap.args = static_cast<crush_choose_arg*>(realloc(
	  cmap.args,
	  sizeof(crush_choose_arg) * new_size));
        ceph_assert(cmap.args);
	// 清零新增槽，防止将未初始化的指针当作覆盖值。
	memset(&cmap.args[cmap.size], 0,
	       sizeof(crush_choose_arg) * (new_size - cmap.size));
	cmap.size = new_size;
      }
    } else {
      // 首次分配时按整张桶表容量建立空参数数组。
      cmap.args = static_cast<crush_choose_arg*>(calloc(sizeof(crush_choose_arg),
							new_size));
      ceph_assert(cmap.args);
      cmap.size = new_size;
    }
    // 非空桶还要为每个副本位置准备初始权重。
    if (size > 0) {
      int positions = get_choose_args_positions(cmap);
      crush_choose_arg& carg = cmap.args[pos];
      // 外层分配使用孩子数，后续遍历上界取自副本位置数。
      carg.weight_set = static_cast<crush_weight_set*>(calloc(sizeof(crush_weight_set),
						  size));
      carg.weight_set_positions = positions;
      for (int ppos = 0; ppos < positions; ++ppos) {
	// 每个位置各自持有按桶内顺序复制的孩子权重。
	carg.weight_set[ppos].weights = (__u32*)calloc(sizeof(__u32), size);
	carg.weight_set[ppos].size = size;
	for (int bpos = 0; bpos < size; ++bpos) {
	  carg.weight_set[ppos].weights[bpos] = weights[bpos];
	}
      }
    }
    // 参数表长度必须与底层桶槽数一致。
    assert(crush->max_buckets == (int)cmap.size);
  }
  return r;
}

// 追加孩子时让各套权重和替代编号保持同样的顺序。
int CrushWrapper::bucket_add_item(crush_bucket *bucket, int item, int weight)
{
  __u32 new_size = bucket->size + 1;
  int r = crush_bucket_add_item(crush, bucket, item, weight);
  // 底层添加失败则不扩展选择参数。
  if (r < 0) {
    return r;
  }
  for (auto &w : choose_args) {
    crush_choose_arg_map &arg_map = w.second;
    crush_choose_arg *arg = &arg_map.args[-1-bucket->id];
    // 对每个已有副本位置扩展一个权重槽。
    for (__u32 j = 0; j < arg->weight_set_positions; j++) {
      crush_weight_set *weight_set = &arg->weight_set[j];
      weight_set->weights = (__u32*)realloc(weight_set->weights,
					    new_size * sizeof(__u32));
      // 旧长度应恰好少一，新增尾项使用普通边的初始权重。
      ceph_assert(weight_set->size + 1 == new_size);
      weight_set->weights[weight_set->size] = weight;
      weight_set->size = new_size;
    }
    // 仅已有替代编号表时才追加，新孩子暂用自身编号。
    if (arg->ids_size) {
      arg->ids = (__s32 *)realloc(arg->ids, new_size * sizeof(__s32));
      ceph_assert(arg->ids_size + 1 == new_size);
      arg->ids[arg->ids_size] = item;
      arg->ids_size = new_size;
    }
  }
  return 0;
}

// 删除孩子时同步压缩所有按孩子位置索引的数组。
int CrushWrapper::bucket_remove_item(crush_bucket *bucket, int item)
{
  __u32 new_size = bucket->size - 1;
  unsigned position;
  // 在底层移动孩子之前记下原槽位。
  for (position = 0; position < bucket->size; position++)
    if (bucket->items[position] == item)
      break;
  // 调用者必须保证目标在桶内。
  ceph_assert(position != bucket->size);
  int r = crush_bucket_remove_item(crush, bucket, item);
  // 底层删除失败时保留原有选择参数。
  if (r < 0) {
    return r;
  }
  for (auto &w : choose_args) {
    crush_choose_arg_map &arg_map = w.second;
    crush_choose_arg *arg = &arg_map.args[-1-bucket->id];
    for (__u32 j = 0; j < arg->weight_set_positions; j++) {
      crush_weight_set *weight_set = &arg->weight_set[j];
      ceph_assert(weight_set->size - 1 == new_size);
      // 从删除位置向前补齐，保持其他孩子的权重对应关系。
      for (__u32 k = position; k < new_size; k++)
	weight_set->weights[k] = weight_set->weights[k+1];
      // 仍有孩子时缩容，删空时释放数组并清空指针。
      if (new_size) {
	weight_set->weights = (__u32*)realloc(weight_set->weights,
					      new_size * sizeof(__u32));
      } else {
        free(weight_set->weights);
	weight_set->weights = NULL;
      }
      weight_set->size = new_size;
    }
    // 替代散列编号也要删除同一槽并左移后续项。
    if (arg->ids_size) {
      ceph_assert(arg->ids_size - 1 == new_size);
      for (__u32 k = position; k < new_size; k++)
	arg->ids[k] = arg->ids[k+1];
      // 最后一个编号删掉后释放存储并把长度归零。
      if (new_size) {
	arg->ids = (__s32 *)realloc(arg->ids, new_size * sizeof(__s32));
      } else {
        free(arg->ids);
	arg->ids = NULL;
      }
      arg->ids_size = new_size;
    }
  }
  return 0;
}

// 直接替换桶算法标识，调用者需确认现有桶数据可供新算法使用。
int CrushWrapper::bucket_set_alg(int bid, int alg)
{
  crush_bucket *b = get_bucket(bid);
  // 这里仅检查空指针，没有按错误指针判定查找失败。
  if (!b) {
    return -ENOENT;
  }
  b->alg = alg;
  return 0;
}

// 给已登记设备设置类别，区分未变、已变和冲突。
int CrushWrapper::update_device_class(int id,
                                      const string& class_name,
                                      const string& name,
                                      ostream *ss)
{
  ceph_assert(item_exists(id));
  auto old_class_name = get_item_class(id);
  // 已归入其他类别时要求先解除原归属。
  if (old_class_name && old_class_name != class_name) {
    *ss << "osd." << id << " has already bound to class '" << old_class_name
        << "', can not reset class to '" << class_name  << "'; "
        << "use 'ceph osd crush rm-device-class <id>' to "
        << "remove old class first";
    return -EBUSY;
  }

  // 获取或创建类别发生在检查负编号之前。
  int class_id = get_or_create_class_id(class_name);
  if (id < 0) {
    *ss << name << " id " << id << " is negative";
    return -EINVAL;
  }

  // 重复设置相同类别无需重建，返回零。
  if (class_map.count(id) != 0 && class_map[id] == class_id) {
    *ss << name << " already set to class " << class_name << ". ";
    return 0;
  }

  // 先写归属，若重建失败，在同一对象上重试相同类别会命中上面的早退分支。
  set_item_class(id, class_id);

  int r = rebuild_roots_with_classes(nullptr);
  // 返回一只表示内存中的重建成功，监视器还需编码增量并等待提交。
  if (r < 0)
    return r;
  return 1;
}

// 解除设备的类别归属并刷新影子树。
int CrushWrapper::remove_device_class(CephContext *cct, int id, ostream *ss)
{
  ceph_assert(ss);
  const char *name = get_item_name(id);
  // 找不到设备名时返回不存在。
  if (!name) {
    *ss << "osd." << id << " does not have a name";
    return -ENOENT;
  }

  const char *class_name = get_item_class(id);
  // 已无类别的设备按重复解除成功处理。
  if (!class_name) {
    *ss << "osd." << id << " has not been bound to a specific class yet";
    return 0;
  }
  // 删除归属后才重建，报错不会还原原来的类别记录。
  class_remove_item(id);

  int r = rebuild_roots_with_classes(cct);
  if (r < 0) {
    *ss << "unable to rebuild roots with class '" << class_name << "' "
        << "of osd." << id << ": " << cpp_strerror(r);
    return r;
  }
  return 0;
}

// 递归复制指定类别可见的桶层级，并为新槽重排替换权重。
int CrushWrapper::device_class_clone(
  int original_id, int device_class,
  const std::map<int32_t, map<int32_t, int32_t>>& old_class_bucket,
  const std::set<int32_t>& used_ids,
  int *clone,
  map<int,map<int,vector<int>>> *cmap_item_weight)
{
  const char *item_name = get_item_name(original_id);
  // 原桶名和类别名缺一都无法构造影子名称。
  if (item_name == NULL)
    return -ECHILD;
  const char *class_name = get_class_name(device_class);
  if (class_name == NULL)
    return -EBADF;
  string copy_name = item_name + string("~") + class_name;
  // 多条父路径遇到同一影子时复用已建桶。
  if (name_exists(copy_name)) {
    *clone = get_item_id(copy_name);
    return 0;
  }

  crush_bucket *original = get_bucket(original_id);
  ceph_assert(!IS_ERR(original));
  // 先复制算法、散列和类型，孩子需经过类别筛选再填入。
  crush_bucket *copy = crush_make_bucket(crush,
					 original->alg,
					 original->hash,
					 original->type,
					 0, NULL, NULL);
  ceph_assert(copy);

  // 保存新槽到原槽的映射，过滤叶子后两个下标可能不同。
  vector<unsigned> item_orig_pos;  // new item pos -> orig item pos
  for (unsigned i = 0; i < original->size; i++) {
    int item = original->items[i];
    // 叶设备沿用原父边的普通权重。
    int weight = crush_get_bucket_item_weight(original, i);
    if (item >= 0) {
      // 仅保留显式归入目标类别的设备。
      if (class_map.count(item) != 0 && class_map[item] == device_class) {
	int res = crush_bucket_add_item(crush, copy, item, weight);
	if (res)
	  return res;
      } else {
	continue;
      }
    } else {
      int child_copy_id;
      // 子桶递归生成同一类别的影子，失败终止当前层。
      int res = device_class_clone(item, device_class, old_class_bucket,
				   used_ids, &child_copy_id,
				   cmap_item_weight);
      if (res < 0)
	return res;
      crush_bucket *child_copy = get_bucket(child_copy_id);
      ceph_assert(!IS_ERR(child_copy));
      // 父影子使用筛选后子桶的总重，不能直接复制原子树权重。
      res = crush_bucket_add_item(crush, copy, child_copy_id,
				  child_copy->weight);
      if (res)
	return res;
    }
    // 只有实际加入影子的孩子才记录原始位置。
    item_orig_pos.push_back(i);
  }
  ceph_assert(item_orig_pos.size() == copy->size);

  int bno = 0;
  // 旧图已有对应影子时优先保留规则引用的桶编号。
  if (old_class_bucket.count(original_id) &&
      old_class_bucket.at(original_id).count(device_class)) {
    bno = old_class_bucket.at(original_id).at(device_class);
  } else {
    // pick a new shadow bucket id that is not used by the current map
    // *or* any previous shadow buckets.
    bno = -1;
    // 新影子同时避开已占用的槽和其他旧影子的预留编号。
    while (((-1-bno) < crush->max_buckets && crush->buckets[-1-bno]) ||
	   used_ids.count(bno)) {
      --bno;
    }
  }
  // 向底层登记后才获得可供父桶引用的影子编号。
  int res = crush_add_bucket(crush, bno, copy, clone);
  if (res)
    return res;
  ceph_assert(!bno || bno == *clone);

  // 编号已入图，再写入类别归属，失败时不在此撤销建桶。
  res = set_item_class(*clone, device_class);
  if (res < 0)
    return res;

  // we do not use set_item_name because the name is intentionally invalid
  // 影子名包含保留分隔符，直接维护名称表及已启用的反查表。
  name_map[*clone] = copy_name;
  if (have_rmaps)
    name_rmap[copy_name] = *clone;
  // 建立从普通桶和类别到影子编号的索引。
  class_bucket[original_id][device_class] = *clone;

  // set up choose_args for the new bucket.
  // 每套选择参数都要为新影子生成独立的权重数组。
  for (auto& w : choose_args) {
    crush_choose_arg_map& cmap = w.second;
    // 加桶可能增大槽位上界，先扩容再获取数组内引用。
    if (crush->max_buckets > (int)cmap.size) {
      unsigned new_size = crush->max_buckets;
      cmap.args = static_cast<crush_choose_arg*>(realloc(cmap.args,
					     new_size * sizeof(cmap.args[0])));
      ceph_assert(cmap.args);
      // 将新增槽清零，使没有覆盖的桶保持空参数。
      memset(cmap.args + cmap.size, 0,
	     (new_size - cmap.size) * sizeof(cmap.args[0]));
      cmap.size = new_size;
    }
    auto& o = cmap.args[-1-original_id];
    auto& n = cmap.args[-1-bno];
    // 此处不复制替代编号，仅继承权重集的位置数量。
    n.ids_size = 0; // FIXME: implement me someday
    n.weight_set_positions = o.weight_set_positions;
    n.weight_set = static_cast<crush_weight_set*>(calloc(
      n.weight_set_positions, sizeof(crush_weight_set)));
    // 每个位置按过滤后的孩子数量分配。
    for (size_t s = 0; s < n.weight_set_positions; ++s) {
      n.weight_set[s].size = copy->size;
      n.weight_set[s].weights = (__u32*)calloc(copy->size, sizeof(__u32));
    }
    // 各套参数独立缓存按影子桶编号索引的分位置总重。
    auto& item_weight = (*cmap_item_weight)[w.first];
    vector<int> bucket_weights(n.weight_set_positions);
    for (size_t s = 0; s < n.weight_set_positions; ++s) {
      for (size_t i = 0; i < copy->size; ++i) {
	int item = copy->items[i];
	if (item >= 0) {
	  // 设备用保留的原槽号取回该位置的替换权重。
	  n.weight_set[s].weights[i] = o.weight_set[s].weights[item_orig_pos[i]];
	} else if (auto p = item_weight.find(item);
		   p != item_weight.end() && !p->second.empty()) {
	  // a child with fewer positions uses its last one, as CRUSH does
	  // 子桶位置数不足时复用最后一组已汇总的权重。
	  n.weight_set[s].weights[i] =
	    p->second[std::min<size_t>(s, p->second.size() - 1)];
	} else {
	  // 没有可用的子桶汇总值时该边贡献零。
	  n.weight_set[s].weights[i] = 0;
	}
	// 按位置累加本层，供上层影子桶继续汇总。
	bucket_weights[s] += n.weight_set[s].weights[i];
      }
    }
    // 发布到当前参数表的缓存，供父层递归返回后读取。
    item_weight[bno] = bucket_weights;
  }
  return 0;
}

// 查找显式从目标类别影子开始放置的规则。
int CrushWrapper::get_rules_by_class(const string &class_name, set<int> *rules)
{
  ceph_assert(rules);
  // 清空旧结果后验证类别是否已登记。
  rules->clear();
  if (!class_exists(class_name)) {
    return -ENOENT;
  }
  int class_id = get_class_id(class_name);
  for (unsigned i = 0; i < crush->max_rules; ++i) {
    crush_rule *r = crush->rules[i];
    if (!r)
      continue;
    for (unsigned j = 0; j < r->len; ++j) {
      // 只需从每段取用的名字中解析类别。
      if (r->steps[j].op == CRUSH_RULE_TAKE) {
        int step_item = r->steps[j].arg1;
        int original_item;
        int c;
        int res = split_id_class(step_item, &original_item, &c);
        // 起点无法拆分时返回错误，已有匹配项不会撤销。
        if (res < 0) {
          return res;
        }
        // 一条规则命中一次即可，无需再检查其他起点。
        if (c != -1 && c == class_id) {
          rules->insert(i);
          break;
        }
      }
    }
  }
  return 0;
}

// return rules that might reference the given osd
// 查找取用子树覆盖指定设备的规则，并不保证实际选中它。
int CrushWrapper::get_rules_by_osd(int osd, set<int> *rules)
{
  ceph_assert(rules);
  rules->clear();
  // 负编号代表桶，不能作为设备查询。
  if (osd < 0) {
    return -EINVAL;
  }
  for (unsigned i = 0; i < crush->max_rules; ++i) {
    crush_rule *r = crush->rules[i];
    if (!r)
      continue;
    for (unsigned j = 0; j < r->len; ++j) {
      if (r->steps[j].op == CRUSH_RULE_TAKE) {
        int step_item = r->steps[j].arg1;
        list<int> unordered;
        // 展开每个起点下的可达叶设备，错误直接向上传递。
        int rc = _get_leaves(step_item, &unordered);
        if (rc < 0) {
          return rc; // propagate fatal errors!
        }
        bool match = false;
        for (auto &o: unordered) {
          ceph_assert(o >= 0);
          // 首次找到目标设备便结束本段查找。
          if (o == osd) {
            match = true;
            break;
          }
        }
        // 记录规则号后跳到下一条规则。
        if (match) {
          rules->insert(i);
          break;
        }
      }
    }
  }
  return 0;
}

// 只有设备和规则都不再依赖的类别才可清理。
bool CrushWrapper::_class_is_dead(int class_id)
{
  for (auto &p: class_map) {
    // 影子桶的类别标记本身不计作设备引用。
    if (p.first >= 0 && p.second == class_id) {
      return false;
    }
  }
  for (unsigned i = 0; i < crush->max_rules; ++i) {
    crush_rule *r = crush->rules[i];
    if (!r)
      continue;
    for (unsigned j = 0; j < r->len; ++j) {
      // 没有设备也要检查各条规则取用的影子根。
      if (r->steps[j].op == CRUSH_RULE_TAKE) {
        int root = r->steps[j].arg1;
        for (auto &p : class_bucket) {
          auto& q = p.second;
          // 空类别若仍被规则引用就必须保留。
          if (q.count(class_id) && q[class_id] == root) {
            return false;
          }
        }
      }
    }
  }
  // no more referenced by any devices or crush rules
  return true;
}

// 按名称表逐一回收无设备也无规则引用的类别。
void CrushWrapper::cleanup_dead_classes()
{
  auto p = class_name.begin();
  while (p != class_name.end()) {
    if (_class_is_dead(p->first)) {
      string n = p->second;
      // 删除名称会使当前迭代器失效，先移到下一项。
      ++p;
      remove_class_name(n);
    } else {
      ++p;
    }
  }
}

// 用当前普通拓扑重建类别树，并尽量保持旧影子编号。
int CrushWrapper::rebuild_roots_with_classes(CephContext *cct)
{
  // 拆除前保存编号对应关系，供重建阶段复用。
  std::map<int32_t, map<int32_t, int32_t> > old_class_bucket = class_bucket;
  // 清理类别时仍需借助旧索引判断规则引用。
  cleanup_dead_classes();
  // 拆除失败立即返回，不继续构造新树。
  int r = trim_roots_with_class(cct);
  if (r < 0)
    return r;
  // 清空旧索引后从普通根重新填充，返回克隆结果。
  class_bucket.clear();
  return populate_classes(old_class_bucket);
}

// 按对端能力序列化放置图，外层映射版本由调用方维护。
void CrushWrapper::encode(bufferlist& bl, uint64_t features) const
{
  using ceph::encode;
  ceph_assert(crush);

  // 魔数供解码端在读取变长表前辨认图格式。
  __u32 magic = CRUSH_MAGIC;
  encode(magic, bl);

  // 传输桶和规则的槽位上界及设备编号上界，保留编号空洞。
  encode(crush->max_buckets, bl);
  encode(crush->max_rules, bl);
  encode(crush->max_devices, bl);

  bool encode_compat_choose_args = false;
  crush_choose_arg_map arg_map;
  memset(&arg_map, '\0', sizeof(arg_map));
  // 对端不支持独立选择参数时尝试把默认覆盖折入桶权重。
  if (has_choose_args() &&
      !HAVE_FEATURE(features, CRUSH_CHOOSE_ARGS)) {
    // 多套参数、位置差异或替代编号无法这样表达，必须事先排除。
    ceph_assert(!has_incompat_choose_args());
    encode_compat_choose_args = true;
    arg_map = choose_args.begin()->second;
  }

  // buckets
  // 按完整槽位顺序写出，算法零单独表示空桶。
  for (int i=0; i<crush->max_buckets; i++) {
    __u32 alg = 0;
    if (crush->buckets[i]) alg = crush->buckets[i]->alg;
    encode(alg, bl);
    if (!alg)
      continue;

    // 非空桶先写公共头，随后按原顺序写孩子编号。
    encode(crush->buckets[i]->id, bl);
    encode(crush->buckets[i]->type, bl);
    encode(crush->buckets[i]->alg, bl);
    encode(crush->buckets[i]->hash, bl);
    encode(crush->buckets[i]->weight, bl);
    encode(crush->buckets[i]->size, bl);
    for (unsigned j=0; j<crush->buckets[i]->size; j++)
      encode(crush->buckets[i]->items[j], bl);

    // 各算法使用的选择数据不同，解码端须采用对应布局。
    switch (crush->buckets[i]->alg) {
    case CRUSH_BUCKET_UNIFORM:
      // 等权桶只需一个共享的孩子权重。
      encode((reinterpret_cast<crush_bucket_uniform*>(crush->buckets[i]))->item_weight, bl);
      break;

    case CRUSH_BUCKET_LIST:
      // 列表桶按孩子依次保存边权及其累计值。
      for (unsigned j=0; j<crush->buckets[i]->size; j++) {
	encode((reinterpret_cast<crush_bucket_list*>(crush->buckets[i]))->item_weights[j], bl);
	encode((reinterpret_cast<crush_bucket_list*>(crush->buckets[i]))->sum_weights[j], bl);
      }
      break;

    case CRUSH_BUCKET_TREE:
      // 树桶的内部节点数独立于孩子数，决定后续权重数组长度。
      encode((reinterpret_cast<crush_bucket_tree*>(crush->buckets[i]))->num_nodes, bl);
      for (unsigned j=0; j<(reinterpret_cast<crush_bucket_tree*>(crush->buckets[i]))->num_nodes; j++)
	encode((reinterpret_cast<crush_bucket_tree*>(crush->buckets[i]))->node_weights[j], bl);
      break;

    case CRUSH_BUCKET_STRAW:
      // 原版草签算法还要保存每个孩子的签长。
      for (unsigned j=0; j<crush->buckets[i]->size; j++) {
	encode((reinterpret_cast<crush_bucket_straw*>(crush->buckets[i]))->item_weights[j], bl);
	encode((reinterpret_cast<crush_bucket_straw*>(crush->buckets[i]))->straws[j], bl);
      }
      break;

    case CRUSH_BUCKET_STRAW2:
      {
	__u32 *weights;
	// 兼容写出且本桶有覆盖时，选用唯一一组默认权重。
	if (encode_compat_choose_args &&
	    arg_map.args[i].weight_set_positions > 0) {
	  weights = arg_map.args[i].weight_set[0].weights;
	} else {
	  // 其余情况保留普通权重，独立覆盖由后面的扩展字段表达。
	  weights = (reinterpret_cast<crush_bucket_straw2*>(crush->buckets[i]))->item_weights;
	}
	// 只切换写出来源，不改内存中的桶。
	for (unsigned j=0; j<crush->buckets[i]->size; j++) {
	  encode(weights[j], bl);
	}
      }
      break;

    default:
      // 遇到未知布局无法确定下一个桶的边界，直接终止。
      ceph_abort();
      break;
    }
  }

  // rules
  for (unsigned i=0; i<crush->max_rules; i++) {
    // 每个规则槽先写存在标志，空槽不带步骤数据。
    __u32 yes = crush->rules[i] ? 1:0;
    encode(yes, bl);
    if (!yes)
      continue;

    // 步骤数决定解码时变长规则的分配大小。
    encode(crush->rules[i]->len, bl);

    /*
     * legacy crush_rule_mask was
     *
     * struct crush_rule_mask {
     * 	__u8 ruleset;
     * 	__u8 type;
     * 	__u8 min_size;
     * 	__u8 max_size;
     * };
     *
     * encode ruleset=ruleid, and min/max of 1/100
     */
    // 保持旧规则头布局，规则集编号与数组槽号相同。
    encode((__u8)i, bl);   // ruleset == ruleid
    encode(crush->rules[i]->type, bl);
    // 支持新格式时写固定范围，旧对端仍收到原有的上下限。
    if (HAVE_FEATURE(features, SERVER_QUINCY)) {
      encode((__u8)1, bl);   // min_size = 1
      encode((__u8)100, bl); // max_size = 100
    } else {
      encode(crush->rules[i]->deprecated_min_size, bl);
      encode(crush->rules[i]->deprecated_max_size, bl);
    }

    // 按执行顺序写出全部指令及参数。
    for (unsigned j=0; j<crush->rules[i]->len; j++)
      encode(crush->rules[i]->steps[j], bl);
  }

  // name info
  // 持久化三张正向名称表，反查索引由接收端构建。
  encode(type_map, bl);
  encode(name_map, bl);
  encode(rule_name_map, bl);

  // tunables
  // 先写局部和全局重试限制，再写选叶行为与算法配置。
  encode(crush->choose_local_tries, bl);
  encode(crush->choose_local_fallback_tries, bl);
  encode(crush->choose_total_tries, bl);
  encode(crush->chooseleaf_descend_once, bl);
  encode(crush->chooseleaf_vary_r, bl);
  encode(crush->straw_calc_version, bl);
  encode(crush->allowed_bucket_algs, bl);
  // 只有支持第五版调参的对端才接收稳定选叶开关。
  if (features & CEPH_FEATURE_CRUSH_TUNABLES5) {
    encode(crush->chooseleaf_stable, bl);
  }

  // 类别和独立选择参数放在支持该扩展的编码尾部。
  if (HAVE_FEATURE(features, SERVER_LUMINOUS)) {
    // device classes
    // 分别保存节点归属、类别名称和原桶到影子桶的对应关系。
    encode(class_map, bl);
    encode(class_name, bl);
    encode(class_bucket, bl);

    // choose args
    // 外层数量是参数套数，每套以池编号或默认索引标识。
    __u32 size = (__u32)choose_args.size();
    encode(size, bl);
    for (auto c : choose_args) {
      encode(c.first, bl);
      crush_choose_arg_map arg_map = c.second;
      size = 0;
      // 第一遍只统计有权重或替代编号的桶，省略空槽。
      for (__u32 i = 0; i < arg_map.size; i++) {
	crush_choose_arg *arg = &arg_map.args[i];
	if (arg->weight_set_positions == 0 &&
	    arg->ids_size == 0)
	  continue;
	size++;
      }
      encode(size, bl);
      // 第二遍按同一条件写出稀疏条目。
      for (__u32 i = 0; i < arg_map.size; i++) {
	crush_choose_arg *arg = &arg_map.args[i];
	if (arg->weight_set_positions == 0 &&
	    arg->ids_size == 0)
	  continue;
	// 先写桶数组下标，再写副本位置数。
	encode(i, bl);
	encode(arg->weight_set_positions, bl);
	for (__u32 j = 0; j < arg->weight_set_positions; j++) {
	  crush_weight_set *weight_set = &arg->weight_set[j];
	  // 每个位置带独立的孩子数量及对应定点权重。
	  encode(weight_set->size, bl);
	  for (__u32 k = 0; k < weight_set->size; k++)
	    encode(weight_set->weights[k], bl);
	}
	// 替代编号单独带长度，允许仅覆盖权重。
	encode(arg->ids_size, bl);
	for (__u32 j = 0; j < arg->ids_size; j++)
	  encode(arg->ids[j], bl);
      }
    }
  }
  // 支持多步重试时追加下钻次数与碰撞重试限制。
  if (HAVE_FEATURE(features, CRUSH_MSR)) {
    encode(crush->msr_descents, bl);
    encode(crush->msr_collision_tries, bl);
  }
}

// 在名称非空的前提下兼容两种历史整数键宽度。
static void decode_32_or_64_string_map(map<int32_t,string>& m, bufferlist::const_iterator& blp)
{
  // 先清空目标表，再按传入条目数恢复名称。
  m.clear();
  __u32 n;
  decode(n, blp);
  while (n--) {
    __s32 key;
    decode(key, blp);

    __u32 strlen;
    decode(strlen, blp);
    // 初读长度为零时将其解释为宽键的高位，再读实际长度。
    if (strlen == 0) {
      // der, key was actually 64-bits!
      decode(strlen, blp);
    }
    // 长度已消费，直接读取名称字节。
    decode_nohead(strlen, m[key], blp);
  }
}

// 从外层提供的图数据恢复拓扑、规则和可选扩展。
void CrushWrapper::decode(bufferlist::const_iterator& blp)
{
  using ceph::decode;
  // 先替换底层图，后续解析失败不会回到旧图。
  create();

  __u32 magic;
  decode(magic, blp);
  // 魔数不符直接抛出格式异常，此时还未进入下方清理区。
  if (magic != CRUSH_MAGIC)
    throw ceph::buffer::malformed_input("bad magic number");

  // 按编码顺序读出三项上界，供后续分配和索引使用。
  decode(crush->max_buckets, blp);
  decode(crush->max_rules, blp);
  decode(crush->max_devices, blp);

  // legacy tunables, unless we decode something newer
  // 旧图可能在名称表后结束，缺失调参沿用历史默认值。
  set_tunables_legacy();

  try {
    // buckets
    // 指针表先清零，使空槽与尚未读到的槽都没有桶对象。
    crush->buckets = (crush_bucket**)calloc(1, crush->max_buckets * sizeof(crush_bucket*));
    for (int i=0; i<crush->max_buckets; i++) {
      // 逐槽解码时直接登记到图内，便于异常路径释放。
      decode_crush_bucket(&crush->buckets[i], blp);
    }

    // rules
    crush->rules = (crush_rule**)calloc(1, crush->max_rules * sizeof(crush_rule*));
    for (unsigned i = 0; i < crush->max_rules; ++i) {
      __u32 yes;
      decode(yes, blp);
      // 空规则仍占编号位置，不消费后续长度和步骤。
      if (!yes) {
	crush->rules[i] = NULL;
	continue;
      }

      __u32 len;
      decode(len, blp);
      // 根据步骤数一次分配规则头和变长指令区。
      crush->rules[i] = reinterpret_cast<crush_rule*>(calloc(1, crush_rule_size(len)));
      crush->rules[i]->len = len;

      __u8 ruleset; // ignore + discard
      decode(ruleset, blp);
      // 旧规则集编号必须等于当前槽号，否则拒绝该编码。
      if (ruleset != i) {
	throw ::ceph::buffer::malformed_input("crush ruleset_id != rule_id; encoding is too old");
      }
      // 保留历史大小限制，供重新编码给旧对端时使用。
      decode(crush->rules[i]->type, blp);
      decode(crush->rules[i]->deprecated_min_size, blp);
      decode(crush->rules[i]->deprecated_max_size, blp);
      
      // 按原顺序恢复规则指令。
      for (unsigned j=0; j<crush->rules[i]->len; j++)
	decode(crush->rules[i]->steps[j], blp);
    }

    // name info
    // NOTE: we had a bug where we were incoding int instead of int32, which means the
    // 'key' field for these maps may be either 32 or 64 bits, depending.  tolerate
    // both by assuming the string is always non-empty.
    // 三类名称表都可能来自使用宽整数键的旧编码。
    decode_32_or_64_string_map(type_map, blp);
    decode_32_or_64_string_map(name_map, blp);
    decode_32_or_64_string_map(rule_name_map, blp);

    // tunables
    // 以剩余字节判断是否含下一组扩展，组内截断仍会导致读取异常。
    if (!blp.end()) {
      decode(crush->choose_local_tries, blp);
      decode(crush->choose_local_fallback_tries, blp);
      decode(crush->choose_total_tries, blp);
    }
    // 独立恢复选叶是否只下钻一次的设置。
    if (!blp.end()) {
      decode(crush->chooseleaf_descend_once, blp);
    }
    // 后续版本追加了选叶重试参数的变化方式。
    if (!blp.end()) {
      decode(crush->chooseleaf_vary_r, blp);
    }
    // 草签计算版本影响桶权重对应的签长。
    if (!blp.end()) {
      decode(crush->straw_calc_version, blp);
    }
    // 恢复允许使用的桶算法集合。
    if (!blp.end()) {
      decode(crush->allowed_bucket_algs, blp);
    }
    // 有此字段时才覆盖旧图的稳定选叶默认值。
    if (!blp.end()) {
      decode(crush->chooseleaf_stable, blp);
    }
    // 类别扩展先恢复设备归属和名称。
    if (!blp.end()) {
      decode(class_map, blp);
      decode(class_name, blp);
      // 用正向名称表补建按名查询的类别索引。
      for (auto &c : class_name)
	class_rname[c.second] = c.first;
      // 还原原桶和类别到影子桶编号的映射。
      decode(class_bucket, blp);
    }
    // 选择参数按套解码，旧图可以完全省略这一段。
    if (!blp.end()) {
      __u32 choose_args_size;
      decode(choose_args_size, blp);
      for (__u32 i = 0; i < choose_args_size; i++) {
        typename decltype(choose_args)::key_type choose_args_index;
	// 读出池专属或默认索引，整套读完后再登记。
	decode(choose_args_index, blp);
	crush_choose_arg_map arg_map;
	// 内存按全表分配，未传输的桶保持零初始化。
	arg_map.size = crush->max_buckets;
	arg_map.args = static_cast<crush_choose_arg*>(calloc(
	  arg_map.size, sizeof(crush_choose_arg)));
	__u32 size;
	decode(size, blp);
	// 线上数量仅包含非空桶条目。
	for (__u32 j = 0; j < size; j++) {
	  __u32 bucket_index;
	  decode(bucket_index, blp);
	  // 稀疏条目的下标必须落在已分配的桶表内。
	  ceph_assert(bucket_index < arg_map.size);
	  crush_choose_arg *arg = &arg_map.args[bucket_index];
	  decode(arg->weight_set_positions, blp);
	  // 位置数非零才分配外层权重集。
	  if (arg->weight_set_positions) {
	    arg->weight_set = static_cast<crush_weight_set*>(calloc(
	      arg->weight_set_positions, sizeof(crush_weight_set)));
	    for (__u32 k = 0; k < arg->weight_set_positions; k++) {
	      crush_weight_set *weight_set = &arg->weight_set[k];
	      // 每个位置独立读取长度，再按孩子顺序恢复权重。
	      decode(weight_set->size, blp);
	      weight_set->weights = (__u32*)calloc(
		weight_set->size, sizeof(__u32));
	      for (__u32 l = 0; l < weight_set->size; l++)
		decode(weight_set->weights[l], blp);
	    }
	  }
	  decode(arg->ids_size, blp);
	  // 非空替代编号数组必须与对应桶的孩子数一致。
	  if (arg->ids_size) {
	    ceph_assert(arg->ids_size == crush->buckets[bucket_index]->size);
	    arg->ids = (__s32 *)calloc(arg->ids_size, sizeof(__s32));
	    for (__u32 k = 0; k < arg->ids_size; k++)
	      decode(arg->ids[k], blp);
	  }
	}
	// 读完整套参数后将其内部数组交由包装层持有。
	choose_args[choose_args_index] = arg_map;
      }
    }
    // 最后尝试读取多步重试配置。
    if (!blp.end()) {
      decode(crush->msr_descents, blp);
      decode(crush->msr_collision_tries, blp);
    } else {
      // 缺少该扩展时显式设置多步重试默认值。
      set_default_msr_tunables();
    }
    // 清除空槽和非 straw2 桶的覆盖，仅修整位置数与整套参数一致的权重数组。
    update_choose_args(nullptr); // in case we decode a legacy "corrupted" map
    // 完成底层工作区尺寸计算、设备上界修正和名称反查表构建。
    finalize();
  }
  // 只销毁底层图并重抛，成员指针仍指向已释放的图，不能直接在原对象上重试。
  catch (...) {
    crush_destroy(crush);
    throw;
  }
}

// 先按槽标记确定桶结构大小，再读取公共头和算法专属数据。
void CrushWrapper::decode_crush_bucket(crush_bucket** bptr, bufferlist::const_iterator &blp)
{
  using ceph::decode;
  __u32 alg;
  decode(alg, blp);
  // 零标记只占一个槽，不跟随任何桶字段。
  if (!alg) {
    *bptr = NULL;
    return;
  }

  int size = 0;
  // 各算法的附加数组指针不同，必须按相应结构分配。
  switch (alg) {
  case CRUSH_BUCKET_UNIFORM:
    size = sizeof(crush_bucket_uniform);
    break;
  case CRUSH_BUCKET_LIST:
    size = sizeof(crush_bucket_list);
    break;
  case CRUSH_BUCKET_TREE:
    size = sizeof(crush_bucket_tree);
    break;
  case CRUSH_BUCKET_STRAW:
    size = sizeof(crush_bucket_straw);
    break;
  case CRUSH_BUCKET_STRAW2:
    size = sizeof(crush_bucket_straw2);
    break;
  // 未识别的算法无法确定布局，以格式错误中止解码。
  default:
    {
      char str[128];
      snprintf(str, sizeof(str), "unsupported bucket algorithm: %d", alg);
      throw ceph::buffer::malformed_input(str);
    }
  }
  crush_bucket *bucket = reinterpret_cast<crush_bucket*>(calloc(1, size));
  // 在继续读取前把桶登记到调用方槽位，异常清理可由图遍历到它。
  *bptr = bucket;
    
  // 公共头再次携带算法号，后续按头内算法解释附加字段。
  decode(bucket->id, blp);
  decode(bucket->type, blp);
  decode(bucket->alg, blp);
  decode(bucket->hash, blp);
  decode(bucket->weight, blp);
  decode(bucket->size, blp);

  // 孩子数组按桶大小分配，有符号编号同时表示桶和设备。
  bucket->items = (__s32*)calloc(1, bucket->size * sizeof(__s32));
  for (unsigned j = 0; j < bucket->size; ++j) {
    decode(bucket->items[j], blp);
  }

  switch (bucket->alg) {
  case CRUSH_BUCKET_UNIFORM:
    // 等权桶的全部孩子共用一个权重。
    decode((reinterpret_cast<crush_bucket_uniform*>(bucket))->item_weight, blp);
    break;

  case CRUSH_BUCKET_LIST: {
    crush_bucket_list* cbl = reinterpret_cast<crush_bucket_list*>(bucket);
    // 列表桶逐项配对恢复边权和前缀和。
    cbl->item_weights = (__u32*)calloc(1, bucket->size * sizeof(__u32));
    cbl->sum_weights = (__u32*)calloc(1, bucket->size * sizeof(__u32));

    for (unsigned j = 0; j < bucket->size; ++j) {
      decode(cbl->item_weights[j], blp);
      decode(cbl->sum_weights[j], blp);
    }
    break;
  }

  case CRUSH_BUCKET_TREE: {
    crush_bucket_tree* cbt = reinterpret_cast<crush_bucket_tree*>(bucket);
    // 内部树权重数组使用独立的节点数。
    decode(cbt->num_nodes, blp);
    cbt->node_weights = (__u32*)calloc(1, cbt->num_nodes * sizeof(__u32));
    for (unsigned j=0; j<cbt->num_nodes; j++) {
      decode(cbt->node_weights[j], blp);
    }
    break;
  }

  case CRUSH_BUCKET_STRAW: {
    crush_bucket_straw* cbs = reinterpret_cast<crush_bucket_straw*>(bucket);
    // 原版草签桶需要为每个孩子分别恢复边权和签长。
    cbs->straws = (__u32*)calloc(1, bucket->size * sizeof(__u32));
    cbs->item_weights = (__u32*)calloc(1, bucket->size * sizeof(__u32));
    for (unsigned j = 0; j < bucket->size; ++j) {
      decode(cbs->item_weights[j], blp);
      decode(cbs->straws[j], blp);
    }
    break;
  }

  case CRUSH_BUCKET_STRAW2: {
    crush_bucket_straw2* cbs = reinterpret_cast<crush_bucket_straw2*>(bucket);
    // 第二版草签桶只保存逐项权重。
    cbs->item_weights = (__u32*)calloc(1, bucket->size * sizeof(__u32));
    for (unsigned j = 0; j < bucket->size; ++j) {
      decode(cbs->item_weights[j], blp);
    }
    break;
  }

  // 这里假定公共头中的算法同样受支持，否则走终止分支。
  default:
    // We should have handled this case in the first switch statement
    ceph_abort();
    break;
  }
}

  
void CrushWrapper::dump(Formatter *f) const
{
  f->open_array_section("devices");
  for (int i=0; i<get_max_devices(); i++) {
    f->open_object_section("device");
    f->dump_int("id", i);
    const char *n = get_item_name(i);
    if (n) {
      f->dump_string("name", n);
    } else {
      char name[20];
      sprintf(name, "device%d", i);
      f->dump_string("name", name);
    }
    const char *device_class = get_item_class(i);
    if (device_class != NULL)
      f->dump_string("class", device_class);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("types");
  int n = get_num_type_names();
  for (int i=0; n; i++) {
    const char *name = get_type_name(i);
    if (!name) {
      if (i == 0) {
	f->open_object_section("type");
	f->dump_int("type_id", 0);
	f->dump_string("name", "device");
	f->close_section();
      }
      continue;
    }
    n--;
    f->open_object_section("type");
    f->dump_int("type_id", i);
    f->dump_string("name", name);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("buckets");
  for (int bucket = -1; bucket > -1-get_max_buckets(); --bucket) {
    if (!bucket_exists(bucket))
      continue;
    f->open_object_section("bucket");
    f->dump_int("id", bucket);
    if (get_item_name(bucket))
      f->dump_string("name", get_item_name(bucket));
    f->dump_int("type_id", get_bucket_type(bucket));
    if (get_type_name(get_bucket_type(bucket)))
      f->dump_string("type_name", get_type_name(get_bucket_type(bucket)));
    f->dump_int("weight", get_bucket_weight(bucket));
    f->dump_string("alg", crush_bucket_alg_name(get_bucket_alg(bucket)));
    f->dump_string("hash", crush_hash_name(get_bucket_hash(bucket)));
    f->open_array_section("items");
    for (int j=0; j<get_bucket_size(bucket); j++) {
      f->open_object_section("item");
      f->dump_int("id", get_bucket_item(bucket, j));
      f->dump_int("weight", get_bucket_item_weight(bucket, j));
      f->dump_int("pos", j);
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();

  f->open_array_section("rules");
  dump_rules(f);
  f->close_section();

  f->open_object_section("tunables");
  dump_tunables(f);
  f->close_section();

  dump_choose_args(f);
}

namespace {
  // depth first walker
  class TreeDumper {
    typedef CrushTreeDumper::Item Item;
    const CrushWrapper *crush;
    const CrushTreeDumper::name_map_t& weight_set_names;
  public:
    explicit TreeDumper(const CrushWrapper *crush,
			const CrushTreeDumper::name_map_t& wsnames)
      : crush(crush), weight_set_names(wsnames) {}

    void dump(Formatter *f) {
      set<int> roots;
      crush->find_roots(&roots);
      for (set<int>::iterator root = roots.begin(); root != roots.end(); ++root) {
	dump_item(Item(*root, 0, 0, crush->get_bucket_weightf(*root)), f);
      }
    }

  private:
    void dump_item(const Item& qi, Formatter* f) {
      if (qi.is_bucket()) {
	f->open_object_section("bucket");
	CrushTreeDumper::dump_item_fields(crush, weight_set_names, qi, f);
	dump_bucket_children(qi, f);
	f->close_section();
      } else {
	f->open_object_section("device");
	CrushTreeDumper::dump_item_fields(crush, weight_set_names, qi, f);
	f->close_section();
      }
    }

    void dump_bucket_children(const Item& parent, Formatter* f) {
      f->open_array_section("items");
      const int max_pos = crush->get_bucket_size(parent.id);
      for (int pos = 0; pos < max_pos; pos++) {
	int id = crush->get_bucket_item(parent.id, pos);
	float weight = crush->get_bucket_item_weightf(parent.id, pos);
	dump_item(Item(id, parent.id, parent.depth + 1, weight), f);
      }
      f->close_section();
    }
  };
}

void CrushWrapper::dump_tree(
  Formatter *f,
  const CrushTreeDumper::name_map_t& weight_set_names) const
{
  ceph_assert(f);
  TreeDumper(this, weight_set_names).dump(f);
}

void CrushWrapper::dump_tunables(Formatter *f) const
{
  f->dump_int("choose_local_tries", get_choose_local_tries());
  f->dump_int("choose_local_fallback_tries", get_choose_local_fallback_tries());
  f->dump_int("choose_total_tries", get_choose_total_tries());
  f->dump_int("chooseleaf_descend_once", get_chooseleaf_descend_once());
  f->dump_int("chooseleaf_vary_r", get_chooseleaf_vary_r());
  f->dump_int("chooseleaf_stable", get_chooseleaf_stable());
  f->dump_int("msr_descents", get_msr_descents());
  f->dump_int("msr_collision_tries", get_msr_collision_tries());
  f->dump_int("straw_calc_version", get_straw_calc_version());
  f->dump_int("allowed_bucket_algs", get_allowed_bucket_algs());

  // be helpful about it
  if (has_jewel_tunables())
    f->dump_string("profile", "jewel");
  else if (has_hammer_tunables())
    f->dump_string("profile", "hammer");
  else if (has_firefly_tunables())
    f->dump_string("profile", "firefly");
  else if (has_bobtail_tunables())
    f->dump_string("profile", "bobtail");
  else if (has_argonaut_tunables())
    f->dump_string("profile", "argonaut");
  else
    f->dump_string("profile", "unknown");
  f->dump_int("optimal_tunables", (int)has_optimal_tunables());
  f->dump_int("legacy_tunables", (int)has_legacy_tunables());

  // be helpful about minimum version required
  f->dump_string("minimum_required_version", get_min_required_version());

  f->dump_int("require_feature_tunables", (int)has_nondefault_tunables());
  f->dump_int("require_feature_tunables2", (int)has_nondefault_tunables2());
  f->dump_int("has_v2_rules", (int)has_v2_rules());
  f->dump_int("require_feature_tunables3", (int)has_nondefault_tunables3());
  f->dump_int("has_v3_rules", (int)has_v3_rules());
  f->dump_int("has_v4_buckets", (int)has_v4_buckets());
  f->dump_int("require_feature_tunables5", (int)has_nondefault_tunables5());
  f->dump_int("has_v5_rules", (int)has_v5_rules());
  f->dump_int("has_msr_rules", (int)has_msr_rules());
}

void CrushWrapper::dump_choose_args(Formatter *f) const
{
  f->open_object_section("choose_args");
  for (auto c : choose_args) {
    crush_choose_arg_map arg_map = c.second;
    f->open_array_section(stringify(c.first).c_str());
    for (__u32 i = 0; i < arg_map.size; i++) {
      crush_choose_arg *arg = &arg_map.args[i];
      if (arg->weight_set_positions == 0 &&
	  arg->ids_size == 0)
	continue;
      f->open_object_section("choose_args");
      int bucket_index = i;
      f->dump_int("bucket_id", -1-bucket_index);
      if (arg->weight_set_positions > 0) {
	f->open_array_section("weight_set");
	for (__u32 j = 0; j < arg->weight_set_positions; j++) {
	  f->open_array_section("weights");
	  __u32 *weights = arg->weight_set[j].weights;
	  __u32 size = arg->weight_set[j].size;
	  for (__u32 k = 0; k < size; k++) {
	    f->dump_float("weight", (float)weights[k]/(float)0x10000);
	  }
	  f->close_section();
	}
	f->close_section();
      }
      if (arg->ids_size > 0) {
	f->open_array_section("ids");
	for (__u32 j = 0; j < arg->ids_size; j++)
	  f->dump_int("id", arg->ids[j]);
	f->close_section();
      }
      f->close_section();
    }
    f->close_section();
  }
  f->close_section();
}

void CrushWrapper::dump_rules(Formatter *f) const
{
  for (int i=0; i<get_max_rules(); i++) {
    if (!rule_exists(i))
      continue;
    dump_rule(i, f);
  }
}

void CrushWrapper::dump_rule(int rule_id, Formatter *f) const
{
  f->open_object_section("rule");
  f->dump_int("rule_id", rule_id);
  if (get_rule_name(rule_id))
    f->dump_string("rule_name", get_rule_name(rule_id));
  f->dump_int("type", get_rule_type(rule_id));
  f->open_array_section("steps");
  for (int j=0; j<get_rule_len(rule_id); j++) {
    f->open_object_section("step");
    switch (get_rule_op(rule_id, j)) {
    case CRUSH_RULE_NOOP:
      f->dump_string("op", "noop");
      break;
    case CRUSH_RULE_TAKE:
      f->dump_string("op", "take");
      {
        int item = get_rule_arg1(rule_id, j);
        f->dump_int("item", item);

        const char *name = get_item_name(item);
        f->dump_string("item_name", name ? name : "");
      }
      break;
    case CRUSH_RULE_EMIT:
      f->dump_string("op", "emit");
      break;
    case CRUSH_RULE_CHOOSE_FIRSTN:
      f->dump_string("op", "choose_firstn");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      f->dump_string("type", get_type_name(get_rule_arg2(rule_id, j)));
      break;
    case CRUSH_RULE_CHOOSE_INDEP:
      f->dump_string("op", "choose_indep");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      f->dump_string("type", get_type_name(get_rule_arg2(rule_id, j)));
      break;
    case CRUSH_RULE_CHOOSELEAF_FIRSTN:
      f->dump_string("op", "chooseleaf_firstn");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      f->dump_string("type", get_type_name(get_rule_arg2(rule_id, j)));
      break;
    case CRUSH_RULE_CHOOSELEAF_INDEP:
      f->dump_string("op", "chooseleaf_indep");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      f->dump_string("type", get_type_name(get_rule_arg2(rule_id, j)));
      break;
    case CRUSH_RULE_CHOOSE_MSR:
      f->dump_string("op", "choosemsr");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      f->dump_string("type", get_type_name(get_rule_arg2(rule_id, j)));
      break;
    case CRUSH_RULE_SET_CHOOSE_TRIES:
      f->dump_string("op", "set_choose_tries");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      break;
    case CRUSH_RULE_SET_CHOOSELEAF_TRIES:
      f->dump_string("op", "set_chooseleaf_tries");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      break;
    case CRUSH_RULE_SET_MSR_DESCENTS:
      f->dump_string("op", "set_msr_descents");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      break;
    case CRUSH_RULE_SET_MSR_COLLISION_TRIES:
      f->dump_string("op", "set_msr_collision_tries");
      f->dump_int("num", get_rule_arg1(rule_id, j));
      break;
    default:
      f->dump_int("opcode", get_rule_op(rule_id, j));
      f->dump_int("arg1", get_rule_arg1(rule_id, j));
      f->dump_int("arg2", get_rule_arg2(rule_id, j));
    }
    f->close_section();
  }
  f->close_section();
  f->close_section();
}

void CrushWrapper::list_rules(Formatter *f) const
{
  for (int rule = 0; rule < get_max_rules(); rule++) {
    if (!rule_exists(rule))
      continue;
    f->dump_string("name", get_rule_name(rule));
  }
}

void CrushWrapper::list_rules(ostream *ss) const
{
  for (int rule = 0; rule < get_max_rules(); rule++) {
    if (!rule_exists(rule))
      continue;
    *ss << get_rule_name(rule) << "\n";
  }
}

class CrushTreePlainDumper : public CrushTreeDumper::Dumper<TextTable> {
public:
  typedef CrushTreeDumper::Dumper<TextTable> Parent;

  explicit CrushTreePlainDumper(const CrushWrapper *crush,
				const CrushTreeDumper::name_map_t& wsnames)
    : Parent(crush, wsnames) {}
  explicit CrushTreePlainDumper(const CrushWrapper *crush,
                                const CrushTreeDumper::name_map_t& wsnames,
                                bool show_shadow)
    : Parent(crush, wsnames, show_shadow) {}


  void dump(TextTable *tbl) {
    tbl->define_column("ID", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("CLASS", TextTable::LEFT, TextTable::RIGHT);
    tbl->define_column("WEIGHT", TextTable::LEFT, TextTable::RIGHT);
    for (auto& p : crush->choose_args) {
      if (p.first == CrushWrapper::DEFAULT_CHOOSE_ARGS) {
	tbl->define_column("(compat)", TextTable::LEFT, TextTable::RIGHT);
      } else {
	string name;
	auto q = weight_set_names.find(p.first);
	name = q != weight_set_names.end() ? q->second :
	  stringify(p.first);
	tbl->define_column(name.c_str(), TextTable::LEFT, TextTable::RIGHT);
      }
    }
    tbl->define_column("TYPE NAME", TextTable::LEFT, TextTable::LEFT);
    Parent::dump(tbl);
  }

protected:
  void dump_item(const CrushTreeDumper::Item &qi, TextTable *tbl) override {
    const char *c = crush->get_item_class(qi.id);
    if (!c)
      c = "";
    *tbl << qi.id
	 << c
	 << weightf_t(qi.weight);
    for (auto& p : crush->choose_args) {
      if (qi.parent < 0) {
	const crush_choose_arg_map cmap = crush->choose_args_get(p.first);
	int bidx = -1 - qi.parent;
	const crush_bucket *b = crush->get_bucket(qi.parent);
	if (b &&
	    bidx < (int)cmap.size &&
	    cmap.args[bidx].weight_set &&
	    cmap.args[bidx].weight_set_positions >= 1) {
	  int pos;
	  for (pos = 0;
	       pos < (int)cmap.args[bidx].weight_set[0].size &&
		 b->items[pos] != qi.id;
	       ++pos) ;
	  *tbl << weightf_t((float)cmap.args[bidx].weight_set[0].weights[pos] /
			    (float)0x10000);
	  continue;
	}
      }
      *tbl << "";
    }
    ostringstream ss;
    for (int k=0; k < qi.depth; k++) {
      ss << "    ";
    }
    if (qi.is_bucket()) {
      ss << crush->get_type_name(crush->get_bucket_type(qi.id)) << " "
	 << crush->get_item_name(qi.id);
    } else {
      ss << "osd." << qi.id;
    }
    *tbl << ss.str();
    *tbl << TextTable::endrow;
  }
};


class CrushTreeFormattingDumper : public CrushTreeDumper::FormattingDumper {
public:
  typedef CrushTreeDumper::FormattingDumper Parent;

  explicit CrushTreeFormattingDumper(
    const CrushWrapper *crush,
    const CrushTreeDumper::name_map_t& wsnames)
    : Parent(crush, wsnames) {}

  explicit CrushTreeFormattingDumper(
    const CrushWrapper *crush,
    const CrushTreeDumper::name_map_t& wsnames,
    bool show_shadow)
    : Parent(crush, wsnames, show_shadow) {}

  void dump(Formatter *f) {
    f->open_array_section("nodes");
    Parent::dump(f);
    f->close_section();

    // There is no stray bucket whose id is a negative number, so just get
    // the max_id and iterate from 0 to max_id to dump stray osds.
    f->open_array_section("stray");
    int32_t max_id = -1;
    if (!crush->name_map.empty()) {
      max_id = crush->name_map.rbegin()->first;
    }
    for (int32_t i = 0; i <= max_id; i++) {
      if (crush->item_exists(i) && !is_touched(i) && should_dump(i)) {
        dump_item(CrushTreeDumper::Item(i, 0, 0, 0), f);
      }
    }
    f->close_section();
  }
};


void CrushWrapper::dump_tree(
  ostream *out,
  Formatter *f,
  const CrushTreeDumper::name_map_t& weight_set_names,
  bool show_shadow) const
{
  if (out) {
    TextTable tbl;
    CrushTreePlainDumper(this, weight_set_names, show_shadow).dump(&tbl);
    *out << tbl;
  }
  if (f) {
    CrushTreeFormattingDumper(this, weight_set_names, show_shadow).dump(f);
  }
}

list<CrushWrapper> CrushWrapper::generate_test_instances()
{
  list<CrushWrapper> o;
  o.emplace_back();
  // fixme
  return o;
}

/**
 * Determine the default CRUSH rule ID to be used with
 * newly created replicated pools.
 *
 * @returns a rule ID (>=0) or -1 if no suitable rule found
 */
int CrushWrapper::get_osd_pool_default_crush_replicated_rule(
  CephContext *cct)
{
  // 新建副本池时先读取配置指定的默认规则号。
  int crush_rule = cct->_conf.get_val<int64_t>("osd_pool_default_crush_rule");
  // 负配置值表示自动寻找第一条副本规则。
  if (crush_rule < 0) {
    crush_rule = find_first_rule(pg_pool_t::TYPE_REPLICATED);
  // 显式指定的规则不存在时返回负一，不再尝试自动选择。
  } else if (!rule_exists(crush_rule)) {
    crush_rule = -1; // match find_first_rule() retval
  }
  return crush_rule;
}

// 普通节点名称只接受非空的有限字符集。
bool CrushWrapper::is_valid_crush_name(const string& s)
{
  if (s.empty())
    return false;
  // 逐字节检查字母、数字及三种标点，排除影子名称使用的波浪号。
  for (string::const_iterator p = s.begin(); p != s.end(); ++p) {
    if (!(*p == '-') &&
	!(*p == '_') &&
	!(*p == '.') &&
	!(*p >= '0' && *p <= '9') &&
	!(*p >= 'A' && *p <= 'Z') &&
	!(*p >= 'a' && *p <= 'z'))
      return false;
  }
  return true;
}

// 校验位置中每个层级名和桶名的字符是否合法。
bool CrushWrapper::is_valid_crush_loc(CephContext *cct,
                                      const map<string,string>& loc)
{
  for (map<string,string>::const_iterator l = loc.begin(); l != loc.end(); ++l) {
    // 这里只检查名称格式，类型是否存在要在查图时确认。
    if (!is_valid_crush_name(l->first) ||
        !is_valid_crush_name(l->second)) {
      ldout(cct, 1) << "loc["
                    << l->first << "] = '"
                    << l->second << "' not a valid crush name ([A-Za-z0-9_-.]+)"
                    << dendl;
      return false;
    }
  }
  return true;
}

// 沿规则层级重建原设备分组，为过满设备寻找符合父域限制的替换。
int CrushWrapper::_choose_type_stack(
  CephContext *cct,
  const vector<pair<int,int>>& stack,
  const set<int>& overfull,
  const vector<int>& underfull,
  const vector<int>& more_underfull,
  const vector<int>& orig,
  vector<int>::const_iterator& i,
  set<int>& used,
  vector<int> *pw,
  int root_bucket,
  int rule) const
{
  // 从当前取用段的工作集开始，每层输出作为下一层输入。
  vector<int> w = *pw;
  vector<int> o;

  ldout(cct, 10) << __func__ << " stack " << stack
		 << " orig " << orig
		 << " at " << *i
		 << " pw " << *pw
		 << dendl;
  // 后续按桶起点和非空的选择层级计算分组。
  ceph_assert(root_bucket < 0);
  vector<int> cumulative_fanout(stack.size());
  int f = 1;
  // 从最底层反推每个选项覆盖的叶位置数，不乘本层自身的分支数。
  for (int j = (int)stack.size() - 1; j >= 0; --j) {
    cumulative_fanout[j] = f;
    f *= stack[j].second;
  }
  ldout(cct, 10) << __func__ << " cumulative_fanout " << cumulative_fanout
		 << dendl;

  // identify underfull targets for each intermediate level.
  // this serves two purposes:
  //   1. we can tell when we are selecting a bucket that does not have any underfull
  //      devices beneath it.  that means that if the current input includes an overfull
  //      device, we won't be able to find an underfull device with this parent to
  //      swap for it.
  //   2. when we decide we should reject a bucket due to the above, this list gives us
  //      a list of peers to consider that *do* have underfull devices available..  (we
  //      are careful to pick one that has the same parent.)
  // 每层记录含优先候选设备的桶，叶层直接使用设备列表。
  vector<set<int>> underfull_buckets; // level -> set of buckets with >0 underfull item(s)
  underfull_buckets.resize(stack.size() - 1);
  for (auto osd : underfull) {
    int item = osd;
    // 从设备沿规则限定的类型链向上反查各级故障域。
    for (int j = (int)stack.size() - 2; j >= 0; --j) {
      int type = stack[j].first;
      item = get_parent_of_type(item, type, rule);
      ldout(cct, 10) << __func__ << " underfull " << osd << " type " << type
		     << " is " << item << dendl;
      // 多起点规则中只登记位于当前根下的候选桶。
      if (!subtree_contains(root_bucket, item)) {
        ldout(cct, 20) << __func__ << " not in root subtree " << root_bucket << dendl;
        continue;
      }
      underfull_buckets[j].insert(item);
    }
  }
  ldout(cct, 20) << __func__ << " underfull_buckets " << underfull_buckets << dendl;

  // 从顶层向叶层展开，分别取当前选择数量和每项覆盖的叶数。
  for (unsigned j = 0; j < stack.size(); ++j) {
    int type = stack[j].first;
    int fanout = stack[j].second;
    int cum_fanout = cumulative_fanout[j];
    ldout(cct, 10) << " level " << j << ": type " << type << " fanout " << fanout
		   << " cumulative " << cum_fanout
		   << " w " << w << dendl;
    vector<int> o;
    // 中间层用临时游标查看分组，只有叶层才能消费原结果。
    auto tmpi = i;
    // 原向量已耗尽时停止展开。
    if (i == orig.end()) {
      ldout(cct, 10) << __func__ << " end of orig, break 0" << dendl;
      break;
    }
    // 对上一层选中的每个父节点尝试填充本层各位置。
    for (auto from : w) {
      ldout(cct, 10) << " from " << from << dendl;
      // identify leaves under each choice.  we use this to check whether any of these
      // leaves are overfull.  (if so, we need to make sure there are underfull candidates
      // to swap for them.)
      vector<set<int>> leaves;
      // 为各选择位置记录原叶集合，供判定哪些桶包含过满设备。
      leaves.resize(fanout);
      for (int pos = 0; pos < fanout; ++pos) {
	if (type > 0) {
	  // non-leaf
	  // 每组都须有首个设备可供反查，此时临时游标还不能到达末尾。
	  int item = get_parent_of_type(*tmpi, type, rule);
	  o.push_back(item);
	  int n = cum_fanout;
	  // 遇到末尾只停止收集本组，外层仍按计划的分组数循环。
	  while (n-- && tmpi != orig.end()) {
	    leaves[pos].insert(*tmpi++);
	  }
	  ldout(cct, 10) << __func__ << "   from " << *tmpi << " got " << item
			 << " of type " << type << " over leaves " << leaves[pos] << dendl;
	} else {
	  // leaf
	  bool replaced = false;
	  // 仅过满设备触发替换，其余位置直接保留。
	  if (overfull.count(*i)) {
	    // 第一轮按优先列表顺序尝试设备。
	    for (auto item : underfull) {
	      ldout(cct, 10) << __func__ << " pos " << pos
			     << " was " << *i << " considering " << item
			     << dendl;
	      // 已被其他位置选为替代的设备不能重复使用。
	      if (used.count(item)) {
		ldout(cct, 20) << __func__ << "   in used " << used << dendl;
		continue;
	      }
	      // 候选必须位于当前选定的父子树中。
	      if (!subtree_contains(from, item)) {
		ldout(cct, 20) << __func__ << "   not in subtree " << from << dendl;
		continue;
	      }
	      // 原向量中的设备也不能再作为新目标，避免同一设备占两片。
	      if (std::find(orig.begin(), orig.end(), item) != orig.end()) {
		ldout(cct, 20) << __func__ << "   in orig " << orig << dendl;
		continue;
	      }
	      // 记录新设备并在整条规则范围内占用该编号。
	      o.push_back(item);
	      used.insert(item);
	      ldout(cct, 10) << __func__ << " pos " << pos << " replace "
			     << *i << " -> " << item << dendl;
	      replaced = true;
              ceph_assert(i != orig.end());
	      // 成功替换恰好消费一个原位置。
	      ++i;
	      break;
	    }
	      // 优先列表没有可用目标时再查补充列表。
	      if (!replaced) {
	      for (auto item : more_underfull) {
	        ldout(cct, 10) << __func__ << " more underfull pos " << pos
			       << " was " << *i << " considering " << item
			       << dendl;
	        // 补充候选也必须未被本次替换占用。
	        if (used.count(item)) {
		  ldout(cct, 20) << __func__ << "   in used " << used << dendl;
		  continue;
	        }
	        // 不能因为进入第二轮就跨越当前父域。
	        if (!subtree_contains(from, item)) {
		  ldout(cct, 20) << __func__ << "   not in subtree " << from << dendl;
		  continue;
	        }
	        // 即使原设备准备迁出，也不将其用作其他位置的目标。
	        if (std::find(orig.begin(), orig.end(), item) != orig.end()) {
		  ldout(cct, 20) << __func__ << "   in orig " << orig << dendl;
		  continue;
	        }
	        // 接受首个合格的补充设备并标记已使用。
	        o.push_back(item);
	        used.insert(item);
	        ldout(cct, 10) << __func__ << " pos " << pos << " replace "
			       << *i << " -> " << item << dendl;
	        replaced = true;
                assert(i != orig.end());
	        // 替换后推进原游标，保持输出位置对应关系。
	        ++i;
	        break;
	      }
	    }
	  }
	  // 无需替换或两轮都失败时沿用原设备。
	  if (!replaced) {
	    ldout(cct, 10) << __func__ << " pos " << pos << " keep " << *i
			   << dendl;
            ceph_assert(i != orig.end());
	    o.push_back(*i);
	    ++i;
	  }
	  // 原向量可能短于理论分支数，耗尽时停止本轮。
	  if (i == orig.end()) {
	    ldout(cct, 10) << __func__ << " end of orig, break 1" << dendl;
	    break;
	  }
	}
      }
      // 只有中间层需要尝试替换整桶。
      if (j + 1 < stack.size()) {
	// check if any buckets have overfull leaves but no underfull candidates
	for (int pos = 0; pos < fanout; ++pos) {
	  // 当前桶下没有优先候选时，才检查是否必须换桶。
	  if (underfull_buckets[j].count(o[pos]) == 0) {
	    // are any leaves overfull?
	    bool any_overfull = false;
	    // 组内任一原设备过满就需要另找可容纳替换的桶。
	    for (auto osd : leaves[pos]) {
	      if (overfull.count(osd)) {
		any_overfull = true;
               break;
	      }
	    }
	    if (any_overfull) {
	      ldout(cct, 10) << " bucket " << o[pos] << " has no underfull targets and "
			     << ">0 leaves " << leaves[pos] << " is overfull; alts "
			     << underfull_buckets[j]
			     << dendl;
	      // 枚举本层含优先候选的桶，排除当前输出已有的桶。
	      for (auto alt : underfull_buckets[j]) {
		if (std::find(o.begin(), o.end(), alt) == o.end()) {
		  // see if alt has the same parent
		  // 顶层已受根限制，更深层还要求新旧桶的上一级父域相同。
		  if (j == 0 ||
		      get_parent_of_type(o[pos], stack[j-1].first, rule) ==
		      get_parent_of_type(alt, stack[j-1].first, rule)) {
		    if (j)
		      ldout(cct, 10) << "  replacing " << o[pos]
				     << " (which has no underfull leaves) with " << alt
				     << " (same parent "
				     << get_parent_of_type(alt, stack[j-1].first, rule) << " type "
				     << type << ")" << dendl;
		    else
		      ldout(cct, 10) << "  replacing " << o[pos]
				     << " (which has no underfull leaves) with " << alt
				     << " (first level)" << dendl;
		    // 只替换当前层的桶，具体设备留待叶层决定。
		    o[pos] = alt;
		    break;
		  } else {
		    ldout(cct, 30) << "  alt " << alt << " for " << o[pos]
				   << " has different parent, skipping" << dendl;
		  }
		}
	      }
	    }
	  }
	}
      }
      // 叶层用尽原位置后不再遍历其他父节点。
      if (i == orig.end()) {
	ldout(cct, 10) << __func__ << " end of orig, break 2" << dendl;
	break;
      }
    }
    ldout(cct, 10) << __func__ << "  w <- " << o << " was " << w << dendl;
    // 用本层输出替换工作集，下一轮向下展开。
    w.swap(o);
  }
  // 返回构造出的工作集，调用者还需判断是否真正改变了映射。
  *pw = w;
  return 0;
}

// 沿规则为已有放置结果构造均衡候选，不直接更新映射表。
int CrushWrapper::try_remap_rule(
  CephContext *cct,
  int ruleno,
  int maxout,
  const set<int>& overfull,
  const vector<int>& underfull,
  const vector<int>& more_underfull,
  const vector<int>& orig,
  vector<int> *out) const
{
  const crush_map *map = crush;
  // 调用方须先取得有效规则号，此处按规则指令逐段解析。
  const crush_rule *rule = get_rule(ruleno);
  ceph_assert(rule);

  ldout(cct, 10) << __func__ << " ruleno " << ruleno
		<< " numrep " << maxout << " overfull " << overfull
		<< " underfull " << underfull
		<< " more_underfull " << more_underfull
		<< " orig " << orig
		<< dendl;
  vector<int> w; // working set
  // 清空旧结果，后续每个输出步骤追加一段候选。
  out->clear();

  // 原设备游标和已用替代设备集合跨段共享。
  auto i = orig.begin();
  set<int> used;

  // 依次记录类型及每个父节点要选择的数量。
  vector<pair<int,int>> type_stack;  // (type, fan-out)
  int root_bucket = 0;
  for (unsigned step = 0; step < rule->len; ++step) {
    const crush_rule_step *curstep = &rule->steps[step];
    ldout(cct, 10) << __func__ << " step " << step << " w " << w << dendl;
    switch (curstep->op) {
    case CRUSH_RULE_TAKE:
      // 设备检查编号上界，桶还必须确有对应槽位。
      if ((curstep->arg1 >= 0 && curstep->arg1 < map->max_devices) ||
	  (-1-curstep->arg1 >= 0 && -1-curstep->arg1 < map->max_buckets &&
	   map->buckets[-1-curstep->arg1])) {
	// 合法起点重置工作集，无效起点仅记录日志。
	w.clear();
	w.push_back(curstep->arg1);
	root_bucket = curstep->arg1;
	ldout(cct, 10) << __func__ << " take " << w << dendl;
      } else {
	ldout(cct, 1) << " bad take value " << curstep->arg1 << dendl;
      }
      break;

    case CRUSH_RULE_CHOOSELEAF_FIRSTN:
    case CRUSH_RULE_CHOOSELEAF_INDEP:
      {
	int numrep = curstep->arg1;
	int type = curstep->arg2;
	// 选择数为零时用最大输出数，负数按该上限扣减。
	if (numrep <= 0)
	  numrep += maxout;
	type_stack.push_back(make_pair(type, numrep));
        // 选叶隐含从每个故障域再选一个设备，显式补上这一级。
        if (type > 0)
	  type_stack.push_back(make_pair(0, 1));
	// 已到设备层，立即按累积层级寻找替代并推进原游标。
	int r = _choose_type_stack(cct, type_stack, overfull, underfull, more_underfull, orig,
				   i, used, &w, root_bucket, ruleno);
	// 出错时提前返回，之前已输出的段仍在结果中。
	if (r < 0)
	  return r;
	// 已执行的层级不能在输出步骤再次展开。
	type_stack.clear();
      }
      break;

    case CRUSH_RULE_CHOOSE_FIRSTN:
    case CRUSH_RULE_CHOOSE_INDEP:
      {
	int numrep = curstep->arg1;
	int type = curstep->arg2;
	// 普通选择也按输出上限展开相对数量。
	if (numrep <= 0)
	  numrep += maxout;
	// 暂存本层，等后续选叶或输出步骤一起处理。
	type_stack.push_back(make_pair(type, numrep));
      }
      break;

    case CRUSH_RULE_EMIT:
      ldout(cct, 10) << " emit " << w << dendl;
      // 只有仍有未执行的选择层级时才在输出前展开。
      if (!type_stack.empty()) {
	int r = _choose_type_stack(cct, type_stack, overfull, underfull, more_underfull, orig,
				   i, used, &w, root_bucket, ruleno);
	// 层级处理失败时不追加当前工作集。
	if (r < 0)
	  return r;
	type_stack.clear();
      }
      // 依序拼接本段结果，再清空工作集等待下一起点。
      for (auto item : w) {
	out->push_back(item);
      }
      w.clear();
      break;

    // CHOOSE_MSR 不会入栈，只有这类选择指令的段会在 EMIT 时直接输出起点。
    default:
      // ignore
      break;
    }
  }

  // 零表示遍历完成，调用方还会排除与原向量相同的方案。
  return 0;
}


// 在一个桶内按副本位置写入指定孩子的替换权重。
int CrushWrapper::_choose_args_adjust_item_weight_in_bucket(
  CephContext *cct,
  crush_choose_arg_map cmap,
  int bucketid,
  int id,
  const vector<int>& weight,
  ostream *ss)
{
  int changed = 0;
  // 参数表按负桶编号换算出的槽位索引，与普通桶共享位置。
  int bidx = -1 - bucketid;
  crush_bucket *b = crush->buckets[bidx];
  // 参数表未覆盖该桶时仅返回零，可选地说明原因。
  if (bidx >= (int)cmap.size) {
    if (ss)
      *ss << "no weight-set for bucket " << b->id;
    ldout(cct, 10) << __func__ << "  no crush_choose_arg for bucket " << b->id
		   << dendl;
    return 0;
  }
  crush_choose_arg *carg = &cmap.args[bidx];
  // 缺少权重集时先用普通边权建立基线，再查找目标孩子。
  if (carg->weight_set == NULL) {
    // create a weight-set for this bucket and populate it with the
    // bucket weights
    // 从同套参数推断位置数，找不到非空权重集时按一个位置初始化。
    unsigned positions = get_choose_args_positions(cmap);
    carg->weight_set_positions = positions;
    carg->weight_set = static_cast<crush_weight_set*>(
      calloc(sizeof(crush_weight_set), positions));
    for (unsigned p = 0; p < positions; ++p) {
      // 每组权重长度与当前桶孩子数量一致。
      carg->weight_set[p].size = b->size;
      carg->weight_set[p].weights = (__u32*)calloc(b->size, sizeof(__u32));
      for (unsigned i = 0; i < b->size; ++i) {
	carg->weight_set[p].weights[i] = crush_get_bucket_item_weight(b, i);
      }
    }
    // 初始化本身也算变更，即使该桶没有目标孩子。
    changed++;
  }
  // 输入向量必须覆盖全部位置，长度不合时返回零且保留已分配的数组。
  if (carg->weight_set_positions != weight.size()) {
    if (ss)
      *ss << "weight_set_positions != " << weight.size() << " for bucket " << b->id;
    ldout(cct, 10) << __func__ << "  weight_set_positions != " << weight.size()
		   << " for bucket " << b->id << dendl;
    return 0;
  }
  // 在直接孩子中查找目标，其他孩子保留原有覆盖值。
  for (unsigned i = 0; i < b->size; i++) {
    if (b->items[i] == id) {
      // 向量下标是副本位置，权重数组下标是桶内孩子位置。
      for (unsigned j = 0; j < weight.size(); ++j) {
	carg->weight_set[j].weights[i] = weight[j];
      }
      ldout(cct, 5) << __func__ << "  set " << id << " to " << weight
		    << " in bucket " << b->id << dendl;
      changed++;
    }
  }
  // 初始化或命中孩子后都需要重新汇总本桶各位置的总重。
  if (changed) {
    vector<int> bucket_weight(weight.size(), 0);
    for (unsigned i = 0; i < b->size; i++) {
      for (unsigned j = 0; j < weight.size(); ++j) {
	// 每个位置独立求和，防止不同副本的替换权重混在一起。
	bucket_weight[j] += carg->weight_set[j].weights[i];
      }
    }
    // 以本桶为目标递归更新父边，上层计数不并入本次返回值。
    choose_args_adjust_item_weight(cct, cmap, b->id, bucket_weight, nullptr);
  }
  return changed;
}

// 对同一套选择参数扫描全图，更新所有可能引用目标的桶。
int CrushWrapper::choose_args_adjust_item_weight(
  CephContext *cct,
  crush_choose_arg_map cmap,
  int id,
  const vector<int>& weight,
  ostream *ss)
{
  ldout(cct, 5) << __func__ << " " << id << " weight " << weight << dendl;
  int changed = 0;
  // 参数结构按值传入，内部数组仍与调用者共享。
  for (int bidx = 0; bidx < crush->max_buckets; bidx++) {
    crush_bucket *b = crush->buckets[bidx];
    // 空桶槽不参与权重集初始化和传播。
    if (b == nullptr) {
      continue;
    }
    // 累加各桶的初始化与命中次数，包含多父路径的更新。
    changed += _choose_args_adjust_item_weight_in_bucket(
      cct, cmap, b->id, id, weight, ss);
  }
  // 全图没有计入任何变更时才返回未找到。
  if (!changed) {
    if (ss)
      *ss << "item " << id << " not found in crush map";
    return -ENOENT;
  }
  return changed;
}
