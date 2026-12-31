// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CrushCompiler.h"

#if defined(_AIX)
#define EBADE ECORRUPT
#endif

#ifndef EBADE
#define EBADE EFTYPE
#endif
#include <string>
#include "common/errno.h"
#include <boost/algorithm/string.hpp>

using std::cout;
using std::istream;
using std::map;
using std::ostream;
using std::set;
using std::string;
using std::vector;

// -------------

// 将类型编号还原为桶声明和选择步骤共用的层级名。
static void print_type_name(ostream& out, int t, CrushWrapper &crush)
{
  // 优先保留映射中的自定义名称，只有缺名时才构造替代文本。
  const char *name = crush.get_type_name(t);
  if (name)
    out << name;
  // 零层代表设备，其余未命名层级用编号区分。
  else if (t == 0)
    out << "device";
  else
    out << "type" << t;
}

// 为桶定义及其引用生成一致的成员名。
static void print_item_name(ostream& out, int t, CrushWrapper &crush)
{
  const char *name = crush.get_item_name(t);
  if (name)
    out << name;
  // 缺名时非负编号直接标识设备，负桶号按数组下标命名。
  else if (t >= 0)
    out << "device" << t;
  else
    out << "bucket" << (-1-t);
}

// 把影子桶编号写在原桶声明内，供重新编译时复用。
static void print_bucket_class_ids(ostream& out, int t, CrushWrapper &crush)
{
  // 先查是否有设备类映射，避免下标访问为普通桶创建空表。
  if (crush.class_bucket.count(t) == 0)
    return;
  auto &class_to_id = crush.class_bucket[t];
  // 每个设备类单独占一条编号声明，类编号和影子桶编号不能互换。
  for (auto &i : class_to_id) {
    int c = i.first;
    int cid = i.second;
    // 文本按类名引用，已登记的类编号必须能反查到名字。
    const char* class_name = crush.get_class_name(c);
    ceph_assert(class_name);
    out << "\tid " << cid << " class " << class_name << "\t\t# do not change unnecessarily\n";
  }
}

// 设备没有归类时省略整个可选子句。
static void print_item_class(ostream& out, int t, CrushWrapper &crush)
{
  const char *c = crush.get_item_class(t);
  if (c)
    out << " class " << c;
}

// 将规则起点附带的类编号还原成类名，缺名时仅留下文本注记。
static void print_class(ostream& out, int t, CrushWrapper &crush)
{
  const char *c = crush.get_class_name(t);
  if (c)
    out << " class " << c;
  else
    out << " # unexpected class " << t;
}

// 规则有名称时沿用原名，缺名时可按规则号构造名称。
static void print_rule_name(ostream& out, int t, CrushWrapper &crush)
{
  const char *name = crush.get_rule_name(t);
  if (name)
    out << name;
  else
    out << "rule" << t;
}

// 将低十六位表示小数的权重换回文本单位，保留五位小数。
static void print_fixedpoint(ostream& out, int i)
{
  char s[20];
  snprintf(s, sizeof(s), "%.5f", (float)i / (float)0x10000);
  out << s;
}

// 输出单个桶的可编辑定义，依赖顺序由外层递归负责。
int CrushCompiler::decompile_bucket_impl(int i, ostream &out)
{
  const char *name = crush.get_item_name(i);
  // 跳过名称不合法的桶，包括名称带波浪号的设备类影子桶。
  if (name && !crush.is_valid_crush_name(name))
    return 0;
  // 桶头依次使用层级名与成员名，和后续引用共用同一套命名规则。
  int type = crush.get_bucket_type(i);
  print_type_name(out, type, crush);
  out << " ";
  print_item_name(out, i, crush);
  out << " {\n";
  // 先保留原桶编号，再列出从它派生的各类影子桶编号。
  out << "\tid " << i << "\t\t# do not change unnecessarily\n";
  print_bucket_class_ids(out, i, crush);

  out << "\t# weight ";
  // 总权重只作注记，重新编译时会从成员权重累加。
  print_fixedpoint(out, crush.get_bucket_weight(i));
  out << "\n";

  // 成员数量限定后面的槽位遍历范围。
  int n = crush.get_bucket_size(i);

  // 记录实际选择算法，决定是否还要逐项输出位置。
  int alg = crush.get_bucket_alg(i);
  out << "\talg " << crush_bucket_alg_name(alg);

  // notate based on alg type
  bool dopos = false;
  switch (alg) {
  // 等权桶的选择依赖桶大小，显式列出各成员槽位。
  case CRUSH_BUCKET_UNIFORM:
    out << "\t# do not change bucket size (" << n << ") unnecessarily";
    dopos = true;
    break;
  // 列表算法沿用输出次序，追加成员可保留旧成员的相对顺序。
  case CRUSH_BUCKET_LIST:
    out << "\t# add new items at the end; do not change order unnecessarily";
    break;
  // 树算法需要保留既有成员在树中的位置。
  case CRUSH_BUCKET_TREE:
    out << "\t# do not change pos for existing items unnecessarily";
    dopos = true;
    break;
  }
  out << "\n";

  // 哈希编号用于重新编译，名称只出现在行尾注记中。
  int hash = crush.get_bucket_hash(i);
  out << "\thash " << hash << "\t# " << crush_hash_name(hash) << "\n";

  // 按桶内原始顺序读取成员及其在当前父桶下的权重。
  for (int j=0; j<n; j++) {
    int item = crush.get_bucket_item(i, j);
    int w = crush.get_bucket_item_weight(i, j);
    out << "\titem ";
    print_item_name(out, item, crush);
    out << " weight ";
    print_fixedpoint(out, w);
    // 仅为要求保留位置的算法附加从零开始的槽号。
    if (dopos) 
      out << " pos " << j;
    
    out << "\n";
  }
  out << "}\n";
  return 0;
}

/* Basically, we just descend recursively into all of the buckets,
 * executing a depth-first traversal of the graph. Since the buckets form a
 * directed acyclic graph, this should work just fine. The graph isn't
 * necessarily a tree, so we have to keep track of what buckets we already
 * outputted. We don't want to output anything twice. We also keep track of
 * what buckets are in progress so that we can detect cycles. These can
 * arise through user error.
 */
// 先递归处理子桶，保证读回文本时父桶能找到已声明的成员。
int CrushCompiler::decompile_bucket(int cur,
				    std::map<int, dcb_state_t>& dcb_states,
				    ostream &out)
{
  // 设备和空桶槽都无需展开，单独排除编号为零的设备。
  if ((cur == 0) || (!crush.bucket_exists(cur)))
    return 0;

  // 同一次反编译的所有根共享状态，跨根引用也能识别已处理的桶。
  std::map<int, dcb_state_t>::iterator c = dcb_states.find(cur);
  if (c == dcb_states.end()) {
    // Mark this bucket as "in progress."
    // 下降前登记当前路径，才能在子节点回指时发现环。
    std::map<int, dcb_state_t>::value_type val(cur, DCB_STATE_IN_PROGRESS);
    std::pair <std::map<int, dcb_state_t>::iterator, bool> rval
      (dcb_states.insert(val));
    // 首次访问必须插入成功，保留迭代器供递归结束时更新。
    ceph_assert(rval.second);
    c = rval.first;
  }
  // 共享子桶已处理完毕，后续父桶只需引用其名称。
  else if (c->second == DCB_STATE_DONE) {
    // We already did this bucket.
    return 0;
  }
  // 入口重入未完成的桶属于内部状态错误，与下方发现的非法子边分开报告。
  else if (c->second == DCB_STATE_IN_PROGRESS) {
    err << "decompile_crush_bucket: logic error: tried to decompile "
	"a bucket that is already being decompiled" << std::endl;
    return -EBADE;
  }
  else {
    // 枚举之外的状态无法决定是否继续输出，终止本次遍历。
    err << "decompile_crush_bucket: logic error: illegal bucket state! "
	 << c->second << std::endl;
    return -EBADE;
  }

  int bsize = crush.get_bucket_size(cur);
  // 逐槽检查下级引用，所有依赖成功后才能写当前定义。
  for (int i = 0; i < bsize; ++i) {
    int item = crush.get_bucket_item(cur, i);
    std::map<int, dcb_state_t>::iterator d = dcb_states.find(item);
    // 未见过的成员交给递归入口区分设备和桶。
    if (d == dcb_states.end()) {
      int ret = decompile_bucket(item, dcb_states, out);
      // 子图失败时立即上返，避免继续输出依赖它的父桶。
      if (ret)
	return ret;
    }
    // 子边指向当前路径上的祖先，输入图含环并返回参数错误。
    else if (d->second == DCB_STATE_IN_PROGRESS) {
      err << "decompile_crush_bucket: error: while trying to output bucket "
	   << cur << ", we found out that it contains one of the buckets that "
	   << "contain it. This is not allowed. The buckets must form a "
	   <<  "directed acyclic graph." << std::endl;
      return -EINVAL;
    }
    // 除正在访问的祖先外，已登记的子桶只允许处于完成状态。
    else if (d->second != DCB_STATE_DONE) {
      err << "decompile_crush_bucket: logic error: illegal bucket state "
	   << d->second << std::endl;
      return -EBADE;
    }
  }
  // 当前桶即使因名称被跳过也会标记完成，后续引用不再展开。
  decompile_bucket_impl(cur, out);
  c->second = DCB_STATE_DONE;
  return 0;
}

// 将一个选择位置的权重行按成员槽位还原为小数。
int CrushCompiler::decompile_weight_set_weights(crush_weight_set weight_set,
                                                ostream &out)
{
  out << "      [ ";
  // 每个值对应同一桶中的一个成员，不能按权重大小重排。
  for (__u32 i = 0; i < weight_set.size; i++) {
    print_fixedpoint(out, weight_set.weights[i]);
    out << " ";
  }
  out << "]\n";
  return 0;
}

// 外层数组按选择位置排列，每个位置包含一整行成员权重。
int CrushCompiler::decompile_weight_set(crush_weight_set *weight_set,
                                        __u32 size,
                                        ostream &out)
{
  out << "    weight_set [\n";
  // 逐行输出，任一行出错就停止当前权重集。
  for (__u32 i = 0; i < size; i++) {
    int r = decompile_weight_set_weights(weight_set[i], out);
    if (r < 0)
      return r;
  }
  out << "    ]\n";
  return 0;
}

// 按成员顺序保留有符号的替代哈希编号。
int CrushCompiler::decompile_ids(__s32 *ids,
                                 __u32 size,
                                 ostream &out)
{
  out << "    ids [ ";
  for (__u32 i = 0; i < size; i++)
    out << ids[i] << " ";
  out << "]\n";
  return 0;
}

// 一个桶可以单独覆盖权重或哈希编号，也可以同时覆盖两者。
int CrushCompiler::decompile_choose_arg(crush_choose_arg *arg,
                                        int bucket_id,
                                        ostream &out)
{
  int r;
  out << "  {\n";
  out << "    bucket_id " << bucket_id << "\n";
  // 位置数为零时不写权重集，让选择算法沿用桶内权重。
  if (arg->weight_set_positions > 0) {
    r = decompile_weight_set(arg->weight_set, arg->weight_set_positions, out);
    if (r < 0)
      return r;
  }
  // 编号数组独立于权重集，缺省时使用桶中真实的成员编号。
  if (arg->ids_size > 0) {
    r = decompile_ids(arg->ids, arg->ids_size, out);
    if (r < 0)
      return r;
  }
  out << "  }\n";
  return 0;
}

// 将按槽位存储的选择参数还原成按桶号标识的稀疏文本。
int CrushCompiler::decompile_choose_arg_map(crush_choose_arg_map arg_map,
                                            ostream &out)
{
  for (__u32 i = 0; i < arg_map.size; i++) {
    // 两种数组都为空的槽位没有覆盖内容。
    if ((arg_map.args[i].ids_size == 0) &&
        (arg_map.args[i].weight_set_positions == 0))
      continue;
    // 槽位零对应桶号负一，后续桶号依次递减。
    int r = decompile_choose_arg(&arg_map.args[i], -1-i, out);
    if (r < 0)
      return r;
  }
  return 0;
}

// 保留整组参数的索引，使读回时仍能按相同索引选择覆盖值。
int CrushCompiler::decompile_choose_args(const std::pair<const long unsigned int, crush_choose_arg_map> &i,
                                         ostream &out)
{
  out << "choose_args " << i.first << " {\n";
  // 组内任一桶失败就向上传递错误，不再写结束标记。
  int r = decompile_choose_arg_map(i.second, out);
  if (r < 0)
    return r;
  out << "}\n";
  return 0;
}

// 按声明依赖依次写出参数、设备、层级、桶、规则和选择参数。
int CrushCompiler::decompile(ostream &out)
{
  out << "# begin crush map\n";

  // only dump tunables if they differ from the defaults
  // 对照编译起始的旧版默认值，保留有差异的桶内重试次数。
  if (crush.get_choose_local_tries() != 2)
    out << "tunable choose_local_tries " << crush.get_choose_local_tries() << "\n";
  // 局部回退与常规重试各有独立的缺省次数。
  if (crush.get_choose_local_fallback_tries() != 5)
    out << "tunable choose_local_fallback_tries " << crush.get_choose_local_fallback_tries() << "\n";
  // 总重试上限单独保存，不能从局部次数推算。
  if (crush.get_choose_total_tries() != 19)
    out << "tunable choose_total_tries " << crush.get_choose_total_tries() << "\n";
  // 记录选叶失败后是否只尝试一次下探。
  if (crush.get_chooseleaf_descend_once() != 0)
    out << "tunable chooseleaf_descend_once " << crush.get_chooseleaf_descend_once() << "\n";
  // 保留上层重试序号影响选叶过程的设置。
  if (crush.get_chooseleaf_vary_r() != 0)
    out << "tunable chooseleaf_vary_r " << crush.get_chooseleaf_vary_r() << "\n";
  // 保留稳定选叶开关，避免读回时退回旧行为。
  if (crush.get_chooseleaf_stable() != 0)
    out << "tunable chooseleaf_stable " << crush.get_chooseleaf_stable() << "\n";
  // 这里的版本只控制 straw 权重计算，与映射更新次数无关。
  if (crush.get_straw_calc_version() != 0)
    out << "tunable straw_calc_version " << crush.get_straw_calc_version() << "\n";
  // 将允许使用的桶算法集合按位掩码写回。
  if (crush.get_allowed_bucket_algs() != CRUSH_LEGACY_ALLOWED_BUCKET_ALGS)
    out << "tunable allowed_bucket_algs " << crush.get_allowed_bucket_algs()
	<< "\n";
  // 任一多步重试参数偏离默认值时成对写出两项。
  if (crush.has_nondefault_tunables_msr()) {
    out << "tunable msr_descents " << crush.get_msr_descents()
	<< "\n";
    out << "tunable msr_collision_tries "
	<< crush.get_msr_collision_tries()
	<< "\n";
  }

  out << "\n# devices\n";
  // 设备编号可能有空洞，只为已命名的设备写声明。
  for (int i=0; i<crush.get_max_devices(); i++) {
    const char *name = crush.get_item_name(i);
    if (name) {
      out << "device " << i << " " << name;
      // 设备类在桶和规则之前写出，以便后续构造分类子树。
      print_item_class(out, i, crush);
      out << "\n";
    }
  }
  
  out << "\n# types\n";
  // 按已登记的名称数控制结束条件，类型编号无需连续。
  int n = crush.get_num_type_names();
  for (int i=0; n; i++) {
    const char *name = crush.get_type_name(i);
    if (!name) {
      // 扫描到缺名的零层时补写设备类型，不消耗已登记名称计数。
      if (i == 0) out << "type 0 osd\n";
      continue;
    }
    n--;
    out << "type " << i << " " << name << "\n";
  }

  out << "\n# buckets\n";
  // 整张图共用一次遍历记录，避免按编号扫描时重复写出子桶。
  std::map<int, dcb_state_t> dcb_states;
  for (int bucket = -1; bucket > -1-crush.get_max_buckets(); --bucket) {
    int ret = decompile_bucket(bucket, dcb_states, out);
    // 遇环立即停止，流中已经写出的定义不会撤销。
    if (ret)
      return ret;
  }

  out << "\n# rules\n";
  for (int i=0; i<crush.get_max_rules(); i++) {
    // 规则编号可以不连续，空槽没有可输出的步骤。
    if (!crush.rule_exists(i))
      continue;
    out << "rule ";
    // 匿名规则保留空名称，仍会在块内写入原编号。
    if (crush.get_rule_name(i))
      print_rule_name(out, i, crush);
    out << " {\n";
    out << "\tid " << i << "\n";

    // 区分复制、纠删码和两种多步重试规则，决定读回时的规则类型。
    switch (crush.get_rule_type(i)) {
    case CRUSH_RULE_TYPE_REPLICATED:
      out << "\ttype replicated\n";
      break;
    case CRUSH_RULE_TYPE_ERASURE:
      out << "\ttype erasure\n";
      break;
    case CRUSH_RULE_TYPE_MSR_FIRSTN:
      out << "\ttype msr_firstn\n";
      break;
    case CRUSH_RULE_TYPE_MSR_INDEP:
      out << "\ttype msr_indep\n";
      break;
    // 未识别的类型仅输出数值，不能据此保证解析器可读回。
    default:
      out << "\ttype " << crush.get_rule_type(i) << "\n";
    }

    // 步骤顺序决定后续选择的输入和参数生效范围，必须依次还原。
    for (int j=0; j<crush.get_rule_len(i); j++) {
      switch (crush.get_rule_op(i, j)) {
      // 空操作在输出中仍占一个步骤。
      case CRUSH_RULE_NOOP:
	out << "\tstep noop\n";
	break;
      // 起点可能是内部影子桶，文本需要还原成原桶和设备类。
      case CRUSH_RULE_TAKE:
	out << "\tstep take ";
	{
          int step_item = crush.get_rule_arg1(i, j);
          int original_item;
          int c;
          // 从名称中拆出原节点与类，缺失对应定义时停止反编译。
          int res = crush.split_id_class(step_item, &original_item, &c);
          if (res < 0)
            return res;
	  // 类编号为负表示普通起点，沿用原步骤中的编号。
	  if (c >= 0)
            step_item = original_item;
          print_item_name(out, step_item, crush);
	  // 仅影子起点需要在节点名后补回设备类限定。
	  if (c >= 0)
	    print_class(out, c, crush);
	}
	out << "\n";
	break;
      // 保留当前选择结果写入输出集的边界。
      case CRUSH_RULE_EMIT:
	out << "\tstep emit\n";
	break;
      // 以下规则内的重试参数按所在步骤写出，不能移到全图参数区。
      case CRUSH_RULE_SET_CHOOSE_TRIES:
	out << "\tstep set_choose_tries " << crush.get_rule_arg1(i, j)
	    << "\n";
	break;
      // 记录桶内局部重试次数。
      case CRUSH_RULE_SET_CHOOSE_LOCAL_TRIES:
	out << "\tstep set_choose_local_tries " << crush.get_rule_arg1(i, j)
	    << "\n";
	break;
      // 保留切换到局部回退策略的重试参数。
      case CRUSH_RULE_SET_CHOOSE_LOCAL_FALLBACK_TRIES:
	out << "\tstep set_choose_local_fallback_tries " << crush.get_rule_arg1(i, j)
	    << "\n";
	break;
      // 单独保存从所选故障域继续选叶的尝试次数。
      case CRUSH_RULE_SET_CHOOSELEAF_TRIES:
	out << "\tstep set_chooseleaf_tries " << crush.get_rule_arg1(i, j)
	    << "\n";
	break;
      // 还原递归选择时重试序号的变化方式。
      case CRUSH_RULE_SET_CHOOSELEAF_VARY_R:
	out << "\tstep set_chooseleaf_vary_r " << crush.get_rule_arg1(i, j)
	    << "\n";
	break;
      // 保留此规则指定的稳定选叶行为。
      case CRUSH_RULE_SET_CHOOSELEAF_STABLE:
	out << "\tstep set_chooseleaf_stable " << crush.get_rule_arg1(i, j)
	    << "\n";
	break;
      // 区分多步重试的整体下探上限和单次冲突重试上限。
      case CRUSH_RULE_SET_MSR_DESCENTS:
	out << "\tstep set_msr_descents " << crush.get_rule_arg1(i, j)
	    << "\n";
	break;
      case CRUSH_RULE_SET_MSR_COLLISION_TRIES:
	out << "\tstep set_msr_collision_tries "
	    << crush.get_rule_arg1(i, j)
	    << "\n";
	break;
      // 首个参数保留选择数量，第二个参数还原目标层级名称。
      case CRUSH_RULE_CHOOSE_FIRSTN:
	out << "\tstep choose firstn "
	    << crush.get_rule_arg1(i, j) 
	    << " type ";
	print_type_name(out, crush.get_rule_arg2(i, j), crush);
	out << "\n";
	break;
      // 独立选择按输出位置分别尝试，必须保留模式关键字。
      case CRUSH_RULE_CHOOSE_INDEP:
	out << "\tstep choose indep "
	    << crush.get_rule_arg1(i, j) 
	    << " type ";
	print_type_name(out, crush.get_rule_arg2(i, j), crush);
	out << "\n";
	break;
      // 选叶步骤还要从所选层级继续下降至设备。
      case CRUSH_RULE_CHOOSELEAF_FIRSTN:
	out << "\tstep chooseleaf firstn "
	    << crush.get_rule_arg1(i, j) 
	    << " type ";
	print_type_name(out, crush.get_rule_arg2(i, j), crush);
	out << "\n";
	break;
      // 独立选叶保留分片位置与选择结果的对应关系。
      case CRUSH_RULE_CHOOSELEAF_INDEP:
	out << "\tstep chooseleaf indep "
	    << crush.get_rule_arg1(i, j) 
	    << " type ";
	print_type_name(out, crush.get_rule_arg2(i, j), crush);
	out << "\n";
	break;
      // 多步选择的模式由规则类型指定，步骤只写数量和层级。
      case CRUSH_RULE_CHOOSE_MSR:
	out << "\tstep choosemsr "
	    << crush.get_rule_arg1(i, j)
	    << " type ";
	print_type_name(out, crush.get_rule_arg2(i, j), crush);
	out << "\n";
	break;
      }
    }
    out << "}\n";
  }
  // 有覆盖值时才输出选择参数区，所引用的桶此时已声明。
  if (crush.choose_args.size() > 0) {
    out << "\n# choose_args\n";
    for (auto i : crush.choose_args) {
      int ret = decompile_choose_args(i, out);
      // 参数组失败时不写整张映射的结束标记。
      if (ret)
        return ret;
    }
  }
  out << "\n# end crush map" << std::endl;
  return 0;
}


// ================================================================

// 从语法节点的匹配区间复制文本，去掉分隔符旁的空白。
string CrushCompiler::string_node(node_t &node)
{
  return boost::trim_copy(string(node.value.begin(), node.value.end()));
}

// 编号和计数固定按十进制转换，此处未另查转换结束位置。
int CrushCompiler::int_node(node_t &node) 
{
  string str = string_node(node);
  return strtol(str.c_str(), 0, 10);
}

// 先读取浮点数，由具体权重字段决定定点换算和范围检查。
float CrushCompiler::float_node(node_t &node)
{
  string s = string_node(node);
  return strtof(s.c_str(), 0);
}

// 登记设备，使后续桶成员能通过名称解析到设备编号。
int CrushCompiler::parse_device(iter_t const& i)
{
  int id = int_node(i->children[1]);

  string name = string_node(i->children[2]);
  // 重名检查前就调用了映射的命名接口，失败路径没有事务回滚。
  crush.set_item_name(id, name.c_str());
  // 设备与桶使用同一张名称表，已有名称不能再次声明。
  if (item_id.count(name)) {
    err << "item " << name << " defined twice" << std::endl;
    return -1;
  }    
  // 同时记录名称查找和编号占用情况。
  item_id[name] = id;
  id_item[id] = name;

  if (verbose) err << "device " << id << " '" << name << "'";

  // 出现可选的类子句时，跳过关键字读取类名并关联到设备。
  if (i->children.size() > 3) {
    string c = string_node(i->children[4]);
    crush.set_item_class(id, c);
    if (verbose) err << " class" << " '" << c << "'" << std::endl;
  } else {
    if (verbose) err << std::endl;
  }
  return 0;
}

// 将文本中的全图调节参数逐项覆盖到旧版初始值上。
int CrushCompiler::parse_tunable(iter_t const& i)
{
  string name = string_node(i->children[1]);
  int val = int_node(i->children[2]);

  // 桶内重新选择与局部回退使用两组次数。
  if (name == "choose_local_tries")
    crush.set_choose_local_tries(val);
  else if (name == "choose_local_fallback_tries")
    crush.set_choose_local_fallback_tries(val);
  // 总重试预算独立于单个桶的重试次数。
  else if (name == "choose_total_tries")
    crush.set_choose_total_tries(val);
  // 控制选叶失败后是否退出本次递归下探。
  else if (name == "chooseleaf_descend_once")
    crush.set_chooseleaf_descend_once(val);
  // 调节父层重试序号传给选叶过程的方式。
  else if (name == "chooseleaf_vary_r")
    crush.set_chooseleaf_vary_r(val);
  // 设置选叶时是否采用稳定模式。
  else if (name == "chooseleaf_stable")
    crush.set_chooseleaf_stable(val);
  // 选择旧式 straw 桶的权重计算版本。
  else if (name == "straw_calc_version")
    crush.set_straw_calc_version(val);
  // 用位掩码登记允许使用的桶算法。
  else if (name == "allowed_bucket_algs")
    crush.set_allowed_bucket_algs(val);
  // 多步重试分别限制整体下探和碰撞后的重选次数。
  else if (name == "msr_descents")
    crush.set_msr_descents(val);
  else if (name == "msr_collision_tries")
    crush.set_msr_collision_tries(val);
  // 未识别的参数会使编译失败，避免静默沿用默认值。
  else {
    err << "tunable " << name << " not recognized" << std::endl;
    return -1;
  }

  /*

    current crop of tunables are all now "safe".  re-enable this when we
    add new ones that are ... new.

  if (!unsafe_tunables) {
    err << "tunables are NOT FULLY IMPLEMENTED; enable with --enable-unsafe-tunables to enable this feature" << std::endl;
    return -1;
  }
  */

  if (verbose) err << "tunable " << name << " " << val << std::endl;
  return 0;
}

// 登记层级名称，同时满足编译时按名引用和反编译时按号查找。
int CrushCompiler::parse_bucket_type(iter_t const& i)
{
  int id = int_node(i->children[1]);
  string name = string_node(i->children[2]);
  if (verbose) err << "type " << id << " '" << name << "'" << std::endl;
  // 后续桶声明和规则步骤直接查询这张名称表。
  type_id[name] = id;
  crush.set_type_name(id, name.c_str());
  return 0;
}

// 分两遍读取桶体，先确定算法与预留位置，再放入成员并累计权重。
int CrushCompiler::parse_bucket(iter_t const& i)
{
  string tname = string_node(i->children[0]);
  // 桶头必须引用已登记的层级，不能把未知名称隐式当作设备层。
  if (!type_id.count(tname)) {
    err << "bucket type '" << tname << "' is not defined" << std::endl;
    return -1;
  }
  int type = type_id[tname];

  string name = string_node(i->children[1]);
  // 新桶名称不能遮蔽已登记的设备或子桶。
  if (item_id.count(name)) {
    err << "bucket or device '" << name << "' is already defined" << std::endl;
    return -1;
  }

  // 零表示稍后自动分配桶号，算法和哈希由桶体声明补充。
  int id = 0;  // none, yet!
  int alg = -1;
  int hash = 0;
  // 预留所有显式位置，使前面的无位置成员也能避开后文指定的槽。
  set<int> used_items;
  int size = 0;
  // 暂存类编号到影子桶号的对应关系，等原桶编号确定后再归档。
  map<int32_t, int32_t> class_id;
  
  // 跳过类型、名称和两侧花括号，第一遍只提取元数据和成员数。
  for (unsigned p=3; p<i->children.size()-1; p++) {
    iter_t sub = i->children.begin() + p;
    string tag = string_node(sub->children[0]);
    //err << "tag " << tag << std::endl;
    if (tag == "id") {
      int maybe_id = int_node(sub->children[1]);
      if (verbose) err << "bucket " << name << " id " << maybe_id;
      // 带类名的编号属于影子桶，不能用来覆盖原桶编号。
      if (sub->children.size() > 2) {
        string class_name = string_node(sub->children[3]);
        // note that we do not verify class existence here,
        // as this bucket might come from an empty shadow tree
        // which currently has no OSDs but is still referenced by a rule!
        // 即使当前没有对应设备也保留类名，规则仍可能引用空子树。
        int cid = crush.get_or_create_class_id(class_name);
        // 同一原桶下每个设备类只能对应一个影子桶号。
        if (class_id.count(cid) != 0) {
          err << "duplicate device class " << class_name << " for bucket " << name << std::endl;
          return -ERANGE;
        }
        class_id[cid] = maybe_id;
        if (verbose) err << " class" << " '" << class_name << "'" << std::endl;
      } else {
        // 无类名的编号才作为当前桶的标识。
        id = maybe_id;
        if (verbose) err << std::endl;
      }
    // 将文本算法名转换为建桶接口要求的枚举值。
    } else if (tag == "alg") {
      string a = string_node(sub->children[1]);
      if (a == "uniform")
	alg = CRUSH_BUCKET_UNIFORM;
      else if (a == "list")
	alg = CRUSH_BUCKET_LIST;
      else if (a == "tree")
	alg = CRUSH_BUCKET_TREE;
      else if (a == "straw")
	alg = CRUSH_BUCKET_STRAW;
      else if (a == "straw2")
	alg = CRUSH_BUCKET_STRAW2;
      // 遇到未知算法直接失败，不能擅自更换成员选择方式。
      else {
	err << "unknown bucket alg '" << a << "'" << std::endl << std::endl;
	return -EINVAL;
      }
    }
    // 哈希既可写已知名称，也可直接给出数值编号。
    else if (tag == "hash") {
      string a = string_node(sub->children[1]);
      if (a == "rjenkins1")
	hash = CRUSH_HASH_RJENKINS1;
      else
	hash = atoi(a.c_str());
    }
    else if (tag == "item") {
      // first, just determine which item pos's are already used
      // 每个成员贡献一个槽位，权重留到第二遍解析。
      size++;
      // 每轮消费一个标签及其值，只预登记位置属性。
      for (unsigned q = 2; q < sub->children.size(); q++) {
	string tag = string_node(sub->children[q++]);
	if (tag == "pos") {
	  int pos = int_node(sub->children[q]);
	  // 两个成员显式占用同一位置会造成覆盖，建桶前即拒绝。
	  if (used_items.count(pos)) {
	    err << "item '" << string_node(sub->children[1]) << "' in bucket '" << name << "' has explicit pos " << pos << ", which is occupied" << std::endl;
	    return -1;
	  }
	  used_items.insert(pos);
	}
      }
    }
    // 语法树出现约定外的桶属性时直接中止。
    else ceph_abort();
  }

  // now do the items.
  // 这里取成员数与最大显式位置的较大者，后面仍要求位置严格小于长度。
  if (!used_items.empty())
    size = std::max(size, *used_items.rbegin());
  // 编号和权重使用平行数组，同一下标共同描述一个成员。
  vector<int> items(size);
  vector<int> weights(size);

  // 自动分配游标只向前移动，总权重按定点整数累加。
  int curpos = 0;
  unsigned bucketweight = 0;
  // 单独记录是否已有基准，首个成员的权重也可能为零。
  bool have_uniform_weight = false;
  unsigned uniform_weight = 0;
  // 第二遍只解析成员，算法和所有显式位置此时都已知。
  for (unsigned p=3; p<i->children.size()-1; p++) {
    iter_t sub = i->children.begin() + p;
    string tag = string_node(sub->children[0]);
    if (tag == "item") {

      string iname = string_node(sub->children[1]);
      // 名称必须已解析到设备或桶，预留编号本身不足以解析引用。
      if (!item_id.count(iname)) {
	err << "item '" << iname << "' in bucket '" << name << "' is not defined" << std::endl;
	return -1;
      }
      int itemid = item_id[iname];

      // 未写权重时设备默认取一，已登记的子桶则继承其总权重。
      unsigned weight = 0x10000;
      if (item_weight.count(itemid))
	weight = item_weight[itemid];

      // 负位置表示稍后寻找空槽，显式属性可覆盖位置和默认权重。
      int pos = -1;
      for (unsigned q = 2; q < sub->children.size(); q++) {
	string tag = string_node(sub->children[q++]);
	if (tag == "weight") {
	  // 文本权重乘以二的十六次方后存为定点整数。
	  weight = float_node(sub->children[q]) * (float)0x10000;
	  // 非负编号对应设备，显式权重按单设备上限检查。
	  if (weight > CRUSH_MAX_DEVICE_WEIGHT && itemid >= 0) {
	    err << "device weight limited to " << CRUSH_MAX_DEVICE_WEIGHT / 0x10000 << std::endl;
	    return -ERANGE;
	  }
	  // 负编号对应子桶，使用桶的权重上限防止过大值进入累计。
	  else if (weight > CRUSH_MAX_BUCKET_WEIGHT && itemid < 0) {
	    err << "bucket weight limited to " << CRUSH_MAX_BUCKET_WEIGHT / 0x10000
	        << " to prevent overflow" << std::endl;
	    return -ERANGE;
	  }
	}
	// 此时只取出预留的位置，待该成员的所有属性读完再检查。
	else if (tag == "pos") 
	  pos = int_node(sub->children[q]);
	else
	  ceph_abort();

      }
      // 等权算法只能表示一个公共权重，用首项的定点值作比较基准。
      if (alg == CRUSH_BUCKET_UNIFORM) {
	if (!have_uniform_weight) {
	  have_uniform_weight = true;
	  uniform_weight = weight;
	} else {
	  // 任一后续成员权重不同都不能构造等权桶。
	  if (uniform_weight != weight) {
	    err << "item '" << iname << "' in uniform bucket '" << name << "' has weight " << weight
		<< " but previous item(s) have weight " << (float)uniform_weight/(float)0x10000
		<< "; uniform bucket items must all have identical weights." << std::endl;
	    return -1;
	  }
	}
      }

      // 槽号从零开始，恰好等于数组长度也越界。
      if (pos >= size) {
	err << "item '" << iname << "' in bucket '" << name << "' has pos " << pos << " >= size " << size << std::endl;
	return -1;
      }
      // 自动分配时跳过所有显式槽，递增游标避免重复使用自动槽。
      if (pos < 0) {
	while (used_items.count(curpos)) curpos++;
	pos = curpos++;
      }
      //err << " item " << iname << " (" << itemid << ") pos " << pos << " weight " << weight << std::endl;
      // 在相同位置写入真实成员编号和它在本桶中的权重。
      items[pos] = itemid;
      weights[pos] = weight;

      // 先验证无符号加法能否表示结果，再更新供父桶继承的总量。
      if (crush_addition_is_unsafe(bucketweight, weight)) {
        err << "oh no! our bucket weights are overflowing all over the place, better lower the item weights" << std::endl;
        return -ERANGE;
      }

      bucketweight += weight;
    }
  }

  // 未指定原桶编号时从负一递减，跳过预扫描和已建桶占用的编号。
  if (id == 0) {
    for (id=-1; id_item.count(id); id--) ;
    //err << "assigned id " << id << std::endl;
  }

  // 以最终原桶号归档各类影子编号，供首次解析规则前建树。
  for (auto &i : class_id)
    class_bucket[id][i.first] = i.second;

  if (verbose) err << "bucket " << name << " (" << id << ") " << size << " items and weight "
		   << (float)bucketweight / (float)0x10000 << std::endl;
  // 先登记双向名称和总权重，后续建桶失败不会撤销这些本地记录。
  id_item[id] = name;
  item_id[name] = id;
  item_weight[id] = bucketweight;
  
  ceph_assert(id != 0);
  int idout;
  // 将按槽排好的编号和定点权重交给映射按指定算法建桶。
  int r = crush.add_bucket(id, alg, hash, type, size,
                           items.data(), weights.data(), &idout);
  // 重复编号单独报告，其他建桶错误保留底层返回码。
  if (r < 0) {
    if (r == -EEXIST)
      err << "Duplicate bucket id " << id << std::endl;
    else
      err << "add_bucket failed " << cpp_strerror(r) << std::endl;
    return r;
  }
  // 建桶后再登记名称，命名失败时桶已加入映射。
  r = crush.set_item_name(id, name.c_str());
  return r;
}

// 先分配规则及步骤空间，再逐项把名称和模式翻译为规则指令。
int CrushCompiler::parse_rule(iter_t const& i)
{
  int start;  // rule name is optional!
 
  string rname = string_node(i->children[1]);
  // 名称可省略，左花括号所在位置决定后续编号字段的偏移。
  if (rname != "{") {
    // 具名规则先按名称查重，编号冲突另行检查。
    if (rule_id.count(rname)) {
      err << "rule name '" << rname << "' already defined\n" << std::endl;
      return -1;
    }
    start = 4;
  } else {
    // 匿名规则少一个节点，读取编号的起点相应前移。
    rname = string();
    start = 3;
  }

  // 保留文本指定的规则号，使按号引用该规则的池仍能找到它。
  int ruleno = int_node(i->children[start]);

  string tname = string_node(i->children[start+2]);
  int type;
  // 规则类型区分复制、纠删码和两种多步重试输出模式。
  if (tname == "replicated")
    type = CRUSH_RULE_TYPE_REPLICATED;
  else if (tname == "erasure")
    type = CRUSH_RULE_TYPE_ERASURE;
  else if (tname == "msr_firstn")
    type = CRUSH_RULE_TYPE_MSR_FIRSTN;
  else if (tname == "msr_indep")
    type = CRUSH_RULE_TYPE_MSR_INDEP;
  else 
    // 类型必须来自语法约定的集合，无法识别时不会选择默认类型。
    ceph_abort();

  // ignore min_size+max_size and find first step
  int step_start = 0;
  int steps = 0;
  // 从类型字段之后寻找首个步骤，旧版大小限制不计入步骤数。
  for (unsigned p = start + 3; p < i->children.size()-1; ++p) {
    string tag = string_node(i->children[p]);
    if (tag == "min_size" || tag == "max_size") {
      std::cerr << "WARNING: " << tag << " is no longer supported, ignoring" << std::endl;
      // 额外越过旧字段对应的数值，避免把它误作步骤。
      ++p;
      continue;
    }
    // has to be a step--grammer doesn't recognized anything else
    // 除旧字段外只允许步骤，剩余节点数扣除右花括号即为分配长度。
    assert(i->children[p].value.id().to_long() == crush_grammar::_step);
    step_start = p;
    steps = i->children.size() - p - 1;
    break;
  }
  //err << "num steps " << steps << " start " << step_start << std::endl;

  // 即使规则匿名也不能覆盖相同编号的已有规则。
  if (crush.rule_exists(ruleno)) {
    err << "rule " << ruleno << " already exists" << std::endl;
    return -1;
  }
  // 在填写步骤前按确定的类型和长度创建规则。
  int r = crush.add_rule(ruleno, steps, type);
  // 只有底层返回请求的规则编号才继续写入。
  if (r != ruleno) {
    err << "unable to add rule id " << ruleno << " for rule '" << rname
	<< "'" << std::endl;
    return -1;
  }
  // 具名规则同时写入目标映射和编译器的重名检查表。
  if (rname.length()) {
    crush.set_rule_name(ruleno, rname.c_str());
    rule_id[rname] = ruleno;
  }

  int step = 0;
  // 按原顺序消费步骤，每条成功匹配的指令使用一个连续槽位。
  for (iter_t p = i->children.begin() + step_start; step < steps; p++) {
    // 跳过通用的步骤关键字，按具体操作的语法编号分派。
    iter_t s = p->children.begin() + 1;
    int stepid = s->value.id().to_long();
    switch (stepid) {
    case crush_grammar::_step_take: 
      {
	string item = string_node(s->children[1]);
	// 起点必须已有名称绑定，不能只凭预留的桶编号引用。
	if (!item_id.count(item)) {
	  err << "in rule '" << rname << "' item '" << item << "' not defined" << std::endl;
	  return -1;
	}
        int id = item_id[item];
        // 缺省类编号为负，普通起点直接使用名称对应的编号。
        int c = -1;
        string class_name;
        // 指定设备类后需将原桶转换成该类专用的影子桶。
        if (s->children.size() > 2) {
          class_name = string_node(s->children[3]);
          c = crush.get_class_id(class_name);
          // 未登记的类名直接返回查找错误，不在规则中临时创建类。
          if (c < 0)
            return c;
          // 先确认原桶有关联的分类子树，避免下标访问凭空创建映射。
          if (crush.class_bucket.count(id) == 0) {
            err << "in rule '" << rname << "' step take " << item
                << " has no class information" << std::endl;
            return -EINVAL;
          }
          // 原桶有其他设备类也不足以满足本次指定的类。
          if (crush.class_bucket[id].count(c) == 0) {
            err << "in rule '" << rname << "' step take " << item
                << " no matching bucket for class " << class_name << std::endl;
            return -EINVAL;
          }
          // 用影子桶号替换起点，后续选择从过滤后的子树开始。
          id = crush.class_bucket[id][c];
        }
        if (verbose) {
          err << "rule " << rname << " take " << item;
          if (c < 0)
            err << std::endl;
          else
            err << " remapped to " << crush.get_item_name(id) << std::endl;
        }

	// 写入最终起点并推进步骤下标，此时尚未执行任何放置计算。
	crush.set_rule_step_take(ruleno, step++, id);
      }
      break;

    case crush_grammar::_step_set_choose_tries:
      {
	int val = int_node(s->children[1]);
	// 将重试次数编码为规则步骤，保持它与后续选择操作的先后关系。
	crush.set_rule_step_set_choose_tries(ruleno, step++, val);
      }
      break;

    case crush_grammar::_step_set_choose_local_tries:
      {
	int val = int_node(s->children[1]);
	// 为本规则设置桶内重选次数，保留全图参数原值。
	crush.set_rule_step_set_choose_local_tries(ruleno, step++, val);
      }
      break;

    case crush_grammar::_step_set_choose_local_fallback_tries:
      {
	int val = int_node(s->children[1]);
	// 单独编码局部回退的重试预算。
	crush.set_rule_step_set_choose_local_fallback_tries(ruleno, step++, val);
      }
      break;

    case crush_grammar::_step_set_chooseleaf_tries:
      {
	int val = int_node(s->children[1]);
	// 保存进入故障域后选择叶设备的尝试次数。
	crush.set_rule_step_set_chooseleaf_tries(ruleno, step++, val);
      }
      break;

    case crush_grammar::_step_set_chooseleaf_vary_r:
      {
	int val = int_node(s->children[1]);
	// 把影响递归重试序号的参数保存在当前步骤。
	crush.set_rule_step_set_chooseleaf_vary_r(ruleno, step++, val);
      }
      break;

    case crush_grammar::_step_set_chooseleaf_stable:
      {
	int val = int_node(s->children[1]);
	// 将稳定选叶参数限定在规则指令中。
	crush.set_rule_step_set_chooseleaf_stable(ruleno, step++, val);
      }
      break;
    case crush_grammar::_step_set_msr_descents:
      {
	int val = int_node(s->children[1]);
	// 编码多步重试允许的下探次数。
	crush.set_rule_step_set_msr_descents(ruleno, step++, val);
      }
      break;
    case crush_grammar::_step_set_msr_collision_tries:
      {
	int val = int_node(s->children[1]);
	// 碰撞重试次数独立于整轮下探次数。
	crush.set_rule_step_set_msr_collision_tries(ruleno, step++, val);
      }
      break;

    case crush_grammar::_step_choose:
    case crush_grammar::_step_chooseleaf:
      {
	// 普通选择和选叶共享数量、模式及层级字段布局。
	string type = string_node(s->children[4]);
	// 未声明层级无法生成目标类型编号，停止填写规则。
	if (!type_id.count(type)) {
	  err << "in rule '" << rname << "' type '" << type << "' not defined" << std::endl;
	  return -1;
	}
	string choose = string_node(s->children[0]);
	string mode = string_node(s->children[1]);
	// 普通选择只要求到达目标层级，数量原样交给运行时解释。
	if (choose == "choose") {
	  // 顺序填充与按输出位置独立选择对应不同操作码。
	  if (mode == "firstn")
	    crush.set_rule_step_choose_firstn(ruleno, step++, int_node(s->children[2]), type_id[type]);
	  else if (mode == "indep")
	    crush.set_rule_step_choose_indep(ruleno, step++, int_node(s->children[2]), type_id[type]);
	  else ceph_abort();
	// 选叶还要在目标故障域内继续选出设备。
	} else if (choose == "chooseleaf") {
	  if (mode == "firstn") 
	    crush.set_rule_step_choose_leaf_firstn(ruleno, step++, int_node(s->children[2]), type_id[type]);
	  // 独立模式按位置重试，不能换用顺序填充的操作码。
	  else if (mode == "indep")
	    crush.set_rule_step_choose_leaf_indep(ruleno, step++, int_node(s->children[2]), type_id[type]);
	  else ceph_abort();
	} else ceph_abort();
      }
      break;

    case crush_grammar::_step_choose_msr:
      {
	// 多步选择省略模式字段，层级名在更靠前的节点中。
	string type = string_node(s->children[3]);
	// 仍须用已登记的层级名解析多步选择的目标类型。
	if (!type_id.count(type)) {
	  err << "in rule '" << rname << "' type '" << type << "' not defined" << std::endl;
	  return -1;
	}
	// 将本层选择数量和类型写入同一步骤，模式由规则类型给出。
	crush.set_rule_step_choose_msr(ruleno, step++, int_node(s->children[1]), type_id[type]);
      }
      break;

    case crush_grammar::_step_emit:
      // 记录将当前结果送入输出集的指令，编译时不生成设备列表。
      crush.set_rule_step_emit(ruleno, step++);
      break;

    default:
      // 无法翻译的步骤导致整条规则编译失败，已写入的部分仍在映射中。
      err << "bad crush step " << stepid << std::endl;
      return -1;
    }
  }
  // 验证每个预分配槽都恰好消费了一条指令。
  ceph_assert(step == steps);
  return 0;
}

// 解析一个选择位置的整行权重，列下标必须与桶内槽位一致。
int CrushCompiler::parse_weight_set_weights(iter_t const& i, int bucket_id, crush_weight_set *weight_set)
{
  // -2 for the enclosing [ ]
  __u32 size = i->children.size() - 2;
  // 用实际桶大小校验列数，防止选择时按成员槽读取到缺失的权重。
  __u32 bucket_size = crush.get_bucket_size(bucket_id);
  if (size != bucket_size) {
    err << bucket_id << " needs exactly " << bucket_size
        << " weights but got " << size << std::endl;
    return -1;
  }
  weight_set->size = size;
  // 权重数组挂在当前行上，后续出错由外层统一释放。
  weight_set->weights = (__u32 *)calloc(weight_set->size, sizeof(__u32));
  __u32 pos = 0;
  // 跳过左括号并通过列数排除右括号，逐项换算为含十六个二进制小数位的定点权重。
  for (iter_t p = i->children.begin() + 1; p != i->children.end(); p++, pos++)
    if (pos < size)
      weight_set->weights[pos] = float_node(*p) * (float)0x10000;
  return 0;
}

// 按选择位置建立二维权重表，外层行数与桶内成员数含义不同。
int CrushCompiler::parse_weight_set(iter_t const& i, int bucket_id, crush_choose_arg *arg)
{
  // -3 stands for the leading "weight_set" keyword and the enclosing [ ]
  arg->weight_set_positions = i->children.size() - 3;
  // 行描述符清零后，未填充的行也能交给统一清理路径。
  arg->weight_set = (crush_weight_set *)calloc(arg->weight_set_positions, sizeof(crush_weight_set));
  __u32 pos = 0;
  // 只对权重行节点推进位置计数，忽略关键字与括号。
  for (iter_t p = i->children.begin(); p != i->children.end(); p++) {
    int r = 0;
    switch((int)p->value.id().to_long()) {
    case crush_grammar::_weight_set_weights:
      // 写入前检查行数，避免语法节点数与已分配空间不符。
      if (pos < arg->weight_set_positions) {
        // 将桶号传给每一行，确保所有位置都以相同的成员数为准。
        r = parse_weight_set_weights(p, bucket_id, &arg->weight_set[pos]);
        pos++;
      } else {
        err << "invalid weight_set syntax" << std::endl;
        r = -1;
      }
    }
    // 任一行不合法就上返，让参数组释放已经分配的各行。
    if (r < 0)
      return r;
  }
  return 0;
}

// 解析供 straw2 计算哈希的替代编号，选中后仍返回原桶成员。
int CrushCompiler::parse_choose_arg_ids(iter_t const& i, int bucket_id, crush_choose_arg *arg)
{
  // -3 for the leading "ids" keyword and the enclosing [ ]
  __u32 size = i->children.size() - 3;
  __u32 bucket_size = crush.get_bucket_size(bucket_id);
  // 每个成员槽都要有对应编号，不能只提供发生变化的几项。
  if (size != bucket_size) {
    err << bucket_id << " needs exactly " << bucket_size
        << " ids but got " << size << std::endl;
    return -1;
  }
  arg->ids_size = size;
  // 编号按有符号整数保存，允许表示负的桶编号。
  arg->ids = (__s32 *)calloc(arg->ids_size, sizeof(__s32));
  __u32 pos = 0;
  // 跳过关键字和左括号，保持与权重列相同的顺序。
  for (iter_t p = i->children.begin() + 2; pos < size; p++, pos++)
    arg->ids[pos] = int_node(*p);
  return 0;
}

// 把一个桶的可选权重集和编号数组挂到参数组的相应槽位。
int CrushCompiler::parse_choose_arg(iter_t const& i, crush_choose_arg *args)
{
  int bucket_id = int_node(i->children[2]);
  // 用 -1 - bucket_id 将负桶号换成数组下标，先排除越界值。
  if (-1-bucket_id < 0 || -1-bucket_id >= crush.get_max_buckets()) {
    err << bucket_id << " is out of range" << std::endl;
    return -1;
  }
  // 桶数组可能有空洞，合法下标仍需对应已创建的桶。
  if (!crush.bucket_exists(bucket_id)) {
    err << bucket_id << " does not exist" << std::endl;
    return -1;
  }
  // 定位目标槽后，两种可选属性都写到同一个参数对象中。
  crush_choose_arg *arg = &args[-1-bucket_id];
  for (iter_t p = i->children.begin(); p != i->children.end(); p++) {
    int r = 0;
    switch((int)p->value.id().to_long()) {
    case crush_grammar::_weight_set:
      // 权重集按选择位置分行，每行覆盖全部成员。
      r = parse_weight_set(p, bucket_id, arg);
      break;
    case crush_grammar::_choose_arg_ids:
      // 替代编号只按桶内成员排列，各选择位置共用一份。
      r = parse_choose_arg_ids(p, bucket_id, arg);
      break;
    }
    // 子属性错误上返到整组清理路径，不发布这个桶的部分结果。
    if (r < 0)
      return r;
  }
  return 0;
}

// 按索引构造完整选择参数组，在全部桶通过校验后移交所有权。
int CrushCompiler::parse_choose_args(iter_t const& i)
{
  int choose_arg_index = int_node(i->children[1]);
  // 同一索引不能重复定义，避免覆盖已经持有数组的旧参数组。
  if (crush.choose_args.find(choose_arg_index) != crush.choose_args.end()) {
    err << choose_arg_index << " duplicated" << std::endl;
    return -1;
  }
  // 按桶槽容量分配，保留编号不连续时中间的空槽。
  const auto max_buckets = crush.get_max_buckets();
  // 先排除错误返回值，避免把负数当成无符号数组长度。
  if (max_buckets < 0) {
    err << "get_max_buckets() returned error" << std::endl;
    return -1;
  }
  crush_choose_arg_map arg_map;
  arg_map.size = max_buckets;
  // 整组清零使未配置的桶沿用默认值，也便于中途失败时逐槽释放。
  arg_map.args = (crush_choose_arg *)calloc(arg_map.size, sizeof(crush_choose_arg));
  // 跳过组名与索引，仅将桶参数节点交给单桶解析器。
  for (iter_t p = i->children.begin() + 2; p != i->children.end(); p++) {
    int r = 0;
    switch((int)p->value.id().to_long()) {
    case crush_grammar::_choose_arg:
      r = parse_choose_arg(p, arg_map.args);
      break;
    }
    // 任一桶失败时释放本组的权重行、编号数组和外层槽位数组。
    if (r < 0) {
      crush.destroy_choose_args(arg_map);
      return r;
    }
  }
  // 结构体复制后由映射管理内部指针，本地不再释放数组。
  crush.choose_args[choose_arg_index] = arg_map;
  return 0;
}

// 在自动编号前扫描所有桶，连同显式影子桶号一起占位。
void CrushCompiler::find_used_bucket_ids(iter_t const& i)
{
  for (iter_t p = i->children.begin(); p != i->children.end(); p++) {
    if ((int)p->value.id().to_long() == crush_grammar::_bucket) {
      // 从桶体开头逐条读取连续的编号声明。
      for (iter_t firstline = p->children.begin() + 3;
	   firstline != p->children.end();
	   ++firstline) {
	string tag = string_node(firstline->children[0]);
	// 遇到首个非编号属性即结束当前桶的预扫描。
	if (tag != "id") {
	  break;
	}
	int id = int_node(firstline->children[1]);
	//err << "saw bucket id " << id << std::endl;
	// 空名称只表示编号已占用，不能据此解析名称引用。
	id_item[id] = string();
      }
    }
  }
}

// 将语法树中的顶层声明依次写入映射，首次遇到规则时构造分类子树。
int CrushCompiler::parse_crush(iter_t const& i) 
{ 
  // 先占用整份输入中显式指定的桶号，避免前面未指定编号的桶占用它们。
  find_used_bucket_ids(i);
  // 记录是否越过桶定义阶段，分类子树只在首次遇到规则时构造。
  bool saw_rule = false;
  for (iter_t p = i->children.begin(); p != i->children.end(); p++) {
    int r = 0;
    switch (p->value.id().to_long()) {
    case crush_grammar::_tunable:
      // 按声明覆盖旧版默认参数，影响后续构图所用的配置。
      r = parse_tunable(p);
      break;
    case crush_grammar::_device: 
      // 先登记设备和设备类，供桶成员按名引用。
      r = parse_device(p);
      break;
    case crush_grammar::_bucket_type: 
      // 建立层级名称表，桶与规则共用类型编号。
      r = parse_bucket_type(p);
      break;
    case crush_grammar::_bucket:
      // 规则阶段已按现有拓扑构造影子桶，不能再追加普通桶。
      if (saw_rule) {
	err << "buckets must be defined before rules" << std::endl;
	return -1;
      }
      // 此时成员引用必须能从已登记的符号中解析。
      r = parse_bucket(p);
      break;
    case crush_grammar::_crushrule:
      // 没有规则时不会经过这个构造分类子树的入口。
      if (!saw_rule) {
	saw_rule = true;
	// 按预留编号构造分类子树，此处未检查返回码，带类的起点还会查表。
	crush.populate_classes(class_bucket);
      }
      // 规则解析现在可以将带类名的起点转换成影子桶号。
      r = parse_rule(p);
      break;
    case crush_grammar::_choose_args:
      // 按当前已建桶的容量和成员数校验选择参数。
      r = parse_choose_args(p);
      break;
    default:
      // 未知顶层节点违反语法约定，无法继续分派。
      ceph_abort();
    }
    // 首个被检查到的负返回码终止编译，之前写入的声明不会回滚。
    if (r < 0) {
      return r;
    }
  }

  //err << "max_devices " << crush.get_max_devices() << std::endl;
  // 计算运行时工作区大小、设备编号上界并建立反向名称索引。
  crush.finalize();

  return 0;
} 

// squash runs of whitespace to one space, excepting newlines
// 延迟写出空白，既压缩词间分隔又去掉行首行尾空白。
string CrushCompiler::consolidate_whitespace(string in)
{
  string out;

  bool white = false;
  for (unsigned p=0; p<in.length(); p++) {
    // 换行单独保留，连续的其他空白只记录一次待写状态。
    if (isspace(in[p]) && in[p] != '\n') {
      if (white)
	continue;
      white = true;
    } else {
      // 直到遇到下一个字符才补分隔，行首还没有内容时无需补空格。
      if (white) {
	if (out.length()) out += " ";
	white = false;
      }
      out += in[p];
    }
  }
  if (verbose > 3)
    err << " \"" << in << "\" -> \"" << out << "\"" << std::endl;
  return out;
}

void CrushCompiler::dump(iter_t const& i, int ind) 
{
  err << "dump"; 
  for (int j=0; j<ind; j++)
    cout << "\t"; 
  long id = i->value.id().to_long();
  err << id << "\t"; 
  err << "'" << string(i->value.begin(), i->value.end())  
      << "' " << i->children.size() << " children" << std::endl; 
  for (unsigned int j = 0; j < i->children.size(); j++)  
    dump(i->children.begin() + j, ind+1); 
}

/**
*  This function fix the problem like below
*   rack using_foo { item foo }  
*   host foo { ... }
*
*  if an item being used by a bucket is defined after that bucket. 
*  CRUSH compiler will create a map by which we can 
*  not identify that item when selecting in that bucket.
**/
// 根据直接成员引用调整桶声明的位置，让后置子桶有机会先登记。
int CrushCompiler::adjust_bucket_item_place(iter_t const &i)
{
  // 为每个桶收集直接引用的名称，后面只与已声明的桶名比对。
  map<string,set<string> > bucket_items;
  // 保存名称对应的原始节点位置，交换时改动语法树本身。
  map<string,iter_t> bucket_itrer;
  // 单独保留输入顺序，后面的两层循环仍按此顺序比较。
  vector<string> buckets;
  for (iter_t p = i->children.begin(); p != i->children.end(); ++p) {
    // 只有桶声明参与交换，设备和规则在顶层的位置保持不变。
    if ((int)p->value.id().to_long() == crush_grammar::_bucket) {
      string name = string_node(p->children[1]);
      buckets.push_back(name);
      bucket_itrer[name] = p;
      //skip non-bucket-item children in the bucket's parse tree
      // 跳过桶头并只收集成员节点，算法与编号不形成依赖。
      for (unsigned q=3; q < p->children.size()-1; ++q) {
        iter_t sub = p->children.begin() + q;
        if ((int)sub->value.id().to_long() 
          == crush_grammar::_bucket_item) {
          string iname = string_node(sub->children[1]);
          // 同名引用在依赖集合中只需保留一次。
          bucket_items[name].insert(iname);
        }         
      }       
    }     
  }
  
  //adjust the bucket
  // 按原始顺序逐对检查前面的桶是否引用后面的桶。
  for (unsigned i=0; i < buckets.size(); ++i) { 
    for (unsigned j=i+1; j < buckets.size(); ++j) {
      if (bucket_items[buckets[i]].count(buckets[j])) {
        // 两个桶直接互含时无法靠交换解决，此处未遍历任意长度的环。
        if (bucket_items[buckets[j]].count(buckets[i])) {
          err << "bucket  '" <<  buckets[i] << "' and bucket '"
          << buckets[j] << "' are included each other" << std::endl;
          return -1; 
        } else {  
	   // 只交换两个位置的节点，名称列表和位置表不会随交换更新。
	   std::iter_swap(bucket_itrer[buckets[i]], bucket_itrer[buckets[j]]);
        } 
      } 
    }
  }
	
  return 0;
}

// 先将整份输入解析成语法树，再调整桶顺序并写入调用方的映射。
int CrushCompiler::compile(istream& in, const char *infn)
{
  // 没有文件名的输入流也要有可供定位语法错误的来源标记。
  if (!infn)
    infn = "<input>";

  // always start with legacy tunables, so that the compiled result of
  // a given crush file is fixed for all time.
  // 先恢复旧版默认参数，文本省略的项目不会随当前默认配置变化。
  crush.set_tunables_legacy();

  // 合并后的字符串为语法树提供字符存储，需保留到节点解析结束。
  string big;
  string str;
  int line = 1;
  // 记录合并文本中各行的起点，供语法失败时反查原行号。
  map<int,int> line_pos;  // pos -> line
  // 另存去注释前的原行，报错时保留输入上下文。
  map<int,string> line_val;
  // 逐行处理，输入行号从一开始。
  while (getline(in, str)) {
    // remove newline
    int l = str.length();
    if (l && str[l - 1] == '\n')
      str.erase(l-1, 1);

    line_val[line] = str;

    // strip comment
    // 从首个井号开始删去行尾注释，原行仍可用于定位错误。
    int n = str.find("#");
    if (n >= 0)
      str.erase(n, str.length()-n);
    
    if (verbose>1) err << line << ": " << str << std::endl;

    // work around spirit crankiness by removing extraneous
    // whitespace.  there is probably a more elegant solution, but
    // this only broke with the latest spirit (with the switchover to
    // "classic"), i don't want to spend too much time figuring it
    // out.
    // 先压缩行内空白，再为相邻非空行补分隔，防止词语粘连。
    string stripped = consolidate_whitespace(str);
    if (stripped.length() && big.length() && big[big.length()-1] != ' ') big += " ";

    // 起点记在补入的分隔符之后，空行可以与后续行共享偏移。
    line_pos[big.length()] = line;
    line++;
    big += stripped;
  }
  
  if (verbose > 2) err << "whole file is: \"" << big << "\"" << std::endl;
  
  crush_grammar crushg;
  const char *start = big.c_str();
  //tree_parse_info<const char *> info = ast_parse(start, crushg, space_p);
  // 以合并文本为输入构造语法树，空白由跳过规则消费。
  auto info = ast_parse(start, crushg, boost::spirit::space_p);

  // parse error?
  // 只有完整匹配才能进入建图阶段，合法前缀不足以接受整个输入。
  if (!info.full) {
    // 停止指针与起点的字节差对应压缩后的输入位置。
    int cpos = info.stop - start;
    //out << "cpos " << cpos << std::endl;
    //out << " linemap " << line_pos << std::endl;
    ceph_assert(!line_pos.empty());
    // 找到首个大于停止位置的行起点，再回退到包含该位置的行。
    map<int,int>::iterator p = line_pos.upper_bound(cpos);
    if (p != line_pos.begin())
      --p;
    int line = p->second;
    // 行内偏移来自压缩文本，套回原行时可能与原始列号有偏差。
    int pos = cpos - p->first;
    err << infn << ":" << line //<< ":" << (pos+1)
	<< " error: parse error at '" << line_val[line].substr(pos) << "'" << std::endl;
    return -1;
  }
  
  // 在登记名称前尝试调整前向引用，直接互含会阻止后续建图。
  int r = adjust_bucket_item_place(info.trees.begin());
  if (r < 0) {
    return r;
  }
  //out << "parsing succeeded\n";
  //dump(info.trees.begin());
  // 返回语义解析结果，成功时目标映射已完成派生信息计算。
  return parse_crush(info.trees.begin());
}
