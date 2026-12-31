// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CRUSH_WRAPPER_H
#define CEPH_CRUSH_WRAPPER_H

#include <stdlib.h>
#include <map>
#include <set>
#include <string>
#include <vector>

#include <iosfwd>

#include "include/types.h"

extern "C" {
#include "crush.h"
#include "hash.h"
#include "mapper.h"
#include "builder.h"
}

#include "include/ceph_assert.h"
#include "include/err.h"
#include "include/encoding.h"
#include "include/mempool.h"
#include "include/rados.h" // for CEPH_PG_TYPE_*

namespace ceph {
  class Formatter;
}

namespace CrushTreeDumper {
typedef mempool::osdmap::map<int64_t,std::string> name_map_t;
}

// 规则步骤按操作码、第一参数、第二参数的固定顺序写入，参数含义由操作码决定。
inline void encode(const crush_rule_step &s, ceph::buffer::list &bl)
{
  using ceph::encode;
  encode(s.op, bl);
  encode(s.arg1, bl);
  encode(s.arg2, bl);
}
// 从当前位置依次取回三个字段，迭代器随后指向下一段编码。
inline void decode(crush_rule_step &s, ceph::buffer::list::const_iterator &p)
{
  using ceph::decode;
  decode(s.op, p);
  decode(s.arg1, p);
  decode(s.arg2, p);
}

// 持有一张 CRUSH 图及其名称、设备类和权重集，供 OSDMap 按池规则求原始放置。
class CrushWrapper {
public:
  // magic value used by OSDMap for a "default" fallback choose_args, used if
  // the choose_arg_map passed to do_rule does not exist.  if this also
  // doesn't exist, fall back to canonical weights.
  // 池号没有专用参数时才查此键，连默认项也缺失时沿用桶内权重。
  enum {
    DEFAULT_CHOOSE_ARGS = -1
  };

  // 类型号描述拓扑层级，设备层为 0，桶可按 host、rack 等类型分组。
  std::map<int32_t, std::string> type_map; // item(bucket/device) type id ==> item type name
  // 非负编号表示设备，负编号表示桶，登记名称不代表已挂到树上。
  std::map<int32_t, std::string> name_map; // item id ==> item name
  // 规则名按规则槽号独立索引，同号的设备与规则互不影响。
  std::map<int32_t, std::string> rule_name_map;

  // 设备和按类生成的影子桶都可以带有类别编号。
  std::map<int32_t, int32_t> class_map; /* item id -> class id */
  // 从类别编号恢复名称，供解析影子层级时使用。
  std::map<int32_t, std::string> class_name; /* class id -> class name */
  // 类别反查表随类别增删直接维护，不参与下面三张表的懒加载。
  std::map<std::string, int32_t> class_rname; /* class name -> class id */
  // 同一个原桶按设备类分别指向影子桶，限定类别的 TAKE 从对应影子桶出发。
  std::map<int32_t, std::map<int32_t, int32_t> > class_bucket; /* bucket[id][class] == id */
  // 外层键为池号或默认键，每份参数按桶槽号保存可选的替代编号和位置权重。
  std::map<int64_t, crush_choose_arg_map> choose_args;

private:
  // 底层图由本对象销毁，重建后旧图中的桶和规则指针随之失效。
  struct crush_map *crush = nullptr;

  /* reverse maps */
  // 标记反查表是否已构建，清除标记会让下次按名查询重新扫描正向表。
  mutable bool have_rmaps = false;
  // const 查询也可能写入这三张缓存，首次构建与改名之间没有内部锁。
  mutable std::map<std::string, int> type_rmap, name_rmap, rule_name_rmap;
  // 一次补齐类型、节点和规则三种按名查询所需的索引。
  void build_rmaps() const {
    // 已建表时直接使用缓存，因此改动正向表的路径需同步更新或使其失效。
    if (have_rmaps) return;
    build_rmap(type_map, type_rmap);
    build_rmap(name_map, name_rmap);
    build_rmap(rule_name_map, rule_name_rmap);
    // 三张表都填好后才标记可复用。
    have_rmaps = true;
  }
  // 先移除上一次的旧名称，再按编号顺序逐项反转映射。
  void build_rmap(const std::map<int, std::string> &f, std::map<std::string, int> &r) const {
    r.clear();
    for (auto p = f.begin(); p != f.end(); ++p)
      // 同名时后遍历到的编号会覆盖前值。
      r[p->second] = p->first;
  }

public:
  // 声明从另一份封装构造图的复制入口。
  CrushWrapper(const CrushWrapper& other);
  // 复制赋值的源对象只读，返回的引用也不能用于修改图。
  const CrushWrapper& operator=(const CrushWrapper& other);

  // 新对象立即建立空图并设置默认选择参数。
  CrushWrapper() {
    create();
  }
  // 依次释放底层图和独立分配的选择参数数组。
  ~CrushWrapper();

  // 调用者借用可写图指针，不能自行释放或跨重建保留。
  crush_map *get_crush_map() { return crush; }

  /* building */
  // 重建底层图、清空选择参数并使反查缓存失效。
  void create();

  /// true if any buckets that aren't straw2
  // 只检查实际存在的桶，空槽不影响能否全部使用 straw2。
  bool has_non_straw2_buckets() const;

  // tunables
  // 恢复 Argonaut 的局部重试策略，旧图解码还会另设 straw 长度算法版本。
  void set_tunables_argonaut() {
    // FIRSTN 碰撞后先允许在当前桶内重选两次。
    crush->choose_local_tries = 2;
    // 继续在桶内搜索的判断还会把桶的子项数加到这个阈值上。
    crush->choose_local_fallback_tries = 5;
    // 历史字段只计重试，普通映射器加上首次选择后得到 20 次尝试。
    crush->choose_total_tries = 19;
    // 未被规则覆盖时，递归选叶可使用外层的尝试预算。
    crush->chooseleaf_descend_once = 0;
    // 不向叶层传递外层的重试参数 r。
    crush->chooseleaf_vary_r = 0;
    // 递归选择沿用当前输出位置作为副本起点。
    crush->chooseleaf_stable = 0;
    // 新建桶的默认算法仅从旧算法集合中挑选。
    crush->allowed_bucket_algs = CRUSH_LEGACY_ALLOWED_BUCKET_ALGS;
    // 切换配置时一并清掉此前自定义的多步重试上限。
    set_default_msr_tunables();
  }
  // Bobtail 将 FIRSTN 的失败重选移到重新下探的路径。
  void set_tunables_bobtail() {
    // 同时关闭桶内碰撞重选和穷举回退。
    crush->choose_local_tries = 0;
    crush->choose_local_fallback_tries = 0;
    // 普通映射器计入第一次下探后使用 51 次尝试。
    crush->choose_total_tries = 50;
    // 未指定选叶次数时只向叶层试一次，失败交回上层重选。
    crush->chooseleaf_descend_once = 1;
    // 叶层仍不继承 r，递归起点仍随输出位置变化。
    crush->chooseleaf_vary_r = 0;
    crush->chooseleaf_stable = 0;
    // 此配置尚未允许默认选择 straw2。
    crush->allowed_bucket_algs = CRUSH_LEGACY_ALLOWED_BUCKET_ALGS;
    // 恢复 MSR 的两项默认预算，避免沿用切换前的定制值。
    set_default_msr_tunables();
  }
  // Firefly 保留 Bobtail 的重试次数，改变再次下探时的叶层输入。
  void set_tunables_firefly() {
    // 跳过两种桶内重试，沿用全局重试预算和单次选叶。
    crush->choose_local_tries = 0;
    crush->choose_local_fallback_tries = 0;
    crush->choose_total_tries = 50;
    crush->chooseleaf_descend_once = 1;
    // 映射器按 r 右移 n−1 位计算子层输入，取 1 时完整传入 r。
    crush->chooseleaf_vary_r = 1;
    // 此时尚未启用从副本 0 开始的稳定选叶。
    crush->chooseleaf_stable = 0;
    // 默认算法范围仍为 uniform、list 和 straw，MSR 预算也恢复为默认值。
    crush->allowed_bucket_algs = CRUSH_LEGACY_ALLOWED_BUCKET_ALGS;
    set_default_msr_tunables();
  }
  // Hammer 在 Firefly 选择行为上扩展可用桶算法。
  void set_tunables_hammer() {
    // 沿用 50 次重试和单次选叶，叶层接收完整的 r，起点仍随位置变化。
    crush->choose_local_tries = 0;
    crush->choose_local_fallback_tries = 0;
    crush->choose_total_tries = 50;
    crush->chooseleaf_descend_once = 1;
    crush->chooseleaf_vary_r = 1;
    crush->chooseleaf_stable = 0;
    // 允许新桶优先采用 straw2，不会转换图中已有的桶。
    crush->allowed_bucket_algs =
      (1 << CRUSH_BUCKET_UNIFORM) |
      (1 << CRUSH_BUCKET_LIST) |
      (1 << CRUSH_BUCKET_STRAW) |
      (1 << CRUSH_BUCKET_STRAW2);
    // 算法集合的变化不改变两项 MSR 缺省预算。
    set_default_msr_tunables();
  }
  // Jewel 沿用 Hammer 的算法集合并启用稳定选叶。
  void set_tunables_jewel() {
    // 局部重试保持关闭，重新下探仍把外层 r 传到叶层。
    crush->choose_local_tries = 0;
    crush->choose_local_fallback_tries = 0;
    crush->choose_total_tries = 50;
    crush->chooseleaf_descend_once = 1;
    crush->chooseleaf_vary_r = 1;
    // FIRSTN 递归选叶从副本 0 起算，减少前面位置变化对后续选择的影响。
    crush->chooseleaf_stable = 1;
    // 新建桶仍优先选 straw2，允许集合中没有 tree。
    crush->allowed_bucket_algs =
      (1 << CRUSH_BUCKET_UNIFORM) |
      (1 << CRUSH_BUCKET_LIST) |
      (1 << CRUSH_BUCKET_STRAW) |
      (1 << CRUSH_BUCKET_STRAW2);
    // 即使此前只改过 MSR 的一项上限，切换后两项都会复位。
    set_default_msr_tunables();
  }

  // Monitor 的 legacy 和 argonaut 配置都走这里，旧图缺字段时也以此为基线。
  void set_tunables_legacy() {
    set_tunables_argonaut();
    // 单独恢复旧版 straw 长度计算，直接调用 Argonaut 配置不会写这一项。
    crush->straw_calc_version = 0;
  }
  // optimal 组合 Jewel 参数和修订后的 straw 长度计算。
  void set_tunables_optimal() {
    set_tunables_jewel();
    crush->straw_calc_version = 1;
  }
  // 创建新图时使用此组合，解码旧图时会再切到兼容基线。
  void set_tunables_default() {
    set_tunables_jewel();
    crush->straw_calc_version = 1;
  }

  // 查询 FIRSTN 在当前桶发生碰撞时的局部重试阈值。
  int get_choose_local_tries() const {
    return crush->choose_local_tries;
  }
  // 写入图级阈值，规则中的局部重试步骤可覆盖它。
  void set_choose_local_tries(int n) {
    crush->choose_local_tries = n;
  }

  // 读取桶内回退搜索的额外次数，零表示关闭。
  int get_choose_local_fallback_tries() const {
    return crush->choose_local_fallback_tries;
  }
  // 设置回退阈值，映射器另按当前桶大小计算搜索范围。
  void set_choose_local_fallback_tries(int n) {
    crush->choose_local_fallback_tries = n;
  }

  // 返回不含首次尝试的历史计数。
  int get_choose_total_tries() const {
    return crush->choose_total_tries;
  }
  // 修改图级重试数，规则显式指定的尝试次数另行解释。
  void set_choose_total_tries(int n) {
    crush->choose_total_tries = n;
  }

  // 查询默认是否限制 FIRSTN 递归选叶只试一次。
  int get_chooseleaf_descend_once() const {
    return crush->chooseleaf_descend_once;
  }
  // 任意非零输入都归一为启用，零恢复多次尝试。
  void set_chooseleaf_descend_once(int n) {
    crush->chooseleaf_descend_once = !!n;
  }

  // 读取向叶层传递 r 的移位参数，零表示不传。
  int get_chooseleaf_vary_r() const {
    return crush->chooseleaf_vary_r;
  }
  // 保留数值以区分不同移位量，不能按布尔开关归一。
  void set_chooseleaf_vary_r(int n) {
    crush->chooseleaf_vary_r = n;
  }

  // 查询递归选择是否采用稳定的副本起点。
  int get_chooseleaf_stable() const {
    return crush->chooseleaf_stable;
  }
  // 写入图级稳定选叶参数，规则可在执行时另设。
  void set_chooseleaf_stable(int n) {
    crush->chooseleaf_stable = n;
  }

  // 读取构造 straw 桶时计算签长的版本号。
  int get_straw_calc_version() const {
    return crush->straw_calc_version;
  }
  // 只更新计算版本，已有桶的签长不会在这里重算。
  void set_straw_calc_version(int n) {
    crush->straw_calc_version = n;
  }

  // 查询 MSR 为补齐未选位置可重复下探的轮数上限。
  unsigned get_msr_descents() const {
    return crush->msr_descents;
  }
  // 设置多步规则的整轮下探预算。
  void set_msr_descents(unsigned n) {
    crush->msr_descents = n;
  }

  // 查询 MSR 在同一选择步骤遇到碰撞时的尝试上限。
  unsigned get_msr_collision_tries() const {
    return crush->msr_collision_tries;
  }
  // 修改单步碰撞预算，整轮下探次数由另一字段控制。
  void set_msr_collision_tries(unsigned n) {
    crush->msr_collision_tries = n;
  }
  // 两个独立上限都恢复为 100，旧编码未带这两项时也采用此值。
  void set_default_msr_tunables() {
    set_msr_descents(100);
    set_msr_collision_tries(100);
  }

  // 返回允许使用的算法位集，每个算法号对应一位。
  unsigned get_allowed_bucket_algs() const {
    return crush->allowed_bucket_algs;
  }
  // 整体替换允许集合，传入的是掩码而非单个算法号。
  void set_allowed_bucket_algs(unsigned n) {
    crush->allowed_bucket_algs = n;
  }

  // 比较 Argonaut 的重试、选叶和算法组合，还要求 MSR 为默认值，未比较 straw_calc_version。
  bool has_argonaut_tunables() const {
    return
      crush->choose_local_tries == 2 &&
      crush->choose_local_fallback_tries == 5 &&
      crush->choose_total_tries == 19 &&
      crush->chooseleaf_descend_once == 0 &&
      crush->chooseleaf_vary_r == 0 &&
      crush->chooseleaf_stable == 0 &&
      crush->allowed_bucket_algs == CRUSH_LEGACY_ALLOWED_BUCKET_ALGS &&
      !has_nondefault_tunables_msr();
  }
  // Bobtail 组合要求关闭局部重试、总重试数为 50 且只下探一次。
  bool has_bobtail_tunables() const {
    return
      crush->choose_local_tries == 0 &&
      crush->choose_local_fallback_tries == 0 &&
      crush->choose_total_tries == 50 &&
      crush->chooseleaf_descend_once == 1 &&
      crush->chooseleaf_vary_r == 0 &&
      crush->chooseleaf_stable == 0 &&
      crush->allowed_bucket_algs == CRUSH_LEGACY_ALLOWED_BUCKET_ALGS &&
      !has_nondefault_tunables_msr();
  }
  // 在旧算法集合下用 vary_r 为 1 区分 Firefly 与 Bobtail。
  bool has_firefly_tunables() const {
    return
      crush->choose_local_tries == 0 &&
      crush->choose_local_fallback_tries == 0 &&
      crush->choose_total_tries == 50 &&
      crush->chooseleaf_descend_once == 1 &&
      crush->chooseleaf_vary_r == 1 &&
      crush->chooseleaf_stable == 0 &&
      crush->allowed_bucket_algs == CRUSH_LEGACY_ALLOWED_BUCKET_ALGS &&
      !has_nondefault_tunables_msr();
  }
  // Hammer 要求允许 straw2 且未启用稳定选叶。
  bool has_hammer_tunables() const {
    return
      crush->choose_local_tries == 0 &&
      crush->choose_local_fallback_tries == 0 &&
      crush->choose_total_tries == 50 &&
      crush->chooseleaf_descend_once == 1 &&
      crush->chooseleaf_vary_r == 1 &&
      crush->chooseleaf_stable == 0 &&
      crush->allowed_bucket_algs == ((1 << CRUSH_BUCKET_UNIFORM) |
				      (1 << CRUSH_BUCKET_LIST) |
				      (1 << CRUSH_BUCKET_STRAW) |
				      (1 << CRUSH_BUCKET_STRAW2)) &&
      !has_nondefault_tunables_msr();
  }
  // Jewel 还要求稳定选叶为 1，任一 MSR 上限偏离默认值都不匹配。
  bool has_jewel_tunables() const {
    return
      crush->choose_local_tries == 0 &&
      crush->choose_local_fallback_tries == 0 &&
      crush->choose_total_tries == 50 &&
      crush->chooseleaf_descend_once == 1 &&
      crush->chooseleaf_vary_r == 1 &&
      crush->chooseleaf_stable == 1 &&
      crush->allowed_bucket_algs == ((1 << CRUSH_BUCKET_UNIFORM) |
				      (1 << CRUSH_BUCKET_LIST) |
				      (1 << CRUSH_BUCKET_STRAW) |
				      (1 << CRUSH_BUCKET_STRAW2)) &&
      !has_nondefault_tunables_msr();
  }

  // 最优配置的识别只复用 Jewel 判定，不单查签长计算版本。
  bool has_optimal_tunables() const {
    return has_jewel_tunables();
  }
  // 旧配置按 Argonaut 参数识别，与设置函数写入的字段范围不同。
  bool has_legacy_tunables() const {
    return has_argonaut_tunables();
  }

  // 第一组兼容性检查以最早的 2、5、19 为参照，不以新建图默认值为参照。
  bool has_nondefault_tunables() const {
    return
      (crush->choose_local_tries != 2 ||
       crush->choose_local_fallback_tries != 5 ||
       crush->choose_total_tries != 19);
  }
  // 第二组能力对应递归选叶只试一次。
  bool has_nondefault_tunables2() const {
    return
      crush->chooseleaf_descend_once != 0;
  }
  // 第三组能力对应向递归选择传递 r。
  bool has_nondefault_tunables3() const {
    return
      crush->chooseleaf_vary_r != 0;
  }
  // 第五组能力对应稳定选叶。
  bool has_nondefault_tunables5() const {
    return
        crush->chooseleaf_stable != 0;
  }
  // 任一多步重试上限被定制都需要识别 MSR 参数。
  bool has_nondefault_tunables_msr() const {
    return
      crush->msr_descents != 100 ||
      crush->msr_collision_tries != 100;
  }

  // 扫描所有规则，查找独立选择或指定选择次数的步骤。
  bool has_v2_rules() const;
  // 检查有无规则单独设置选叶的 r 传递方式。
  bool has_v3_rules() const;
  // 查看是否实际存在 straw2 桶，仅允许该算法还不算。
  bool has_v4_buckets() const;
  // 检查有无规则显式设置稳定选叶。
  bool has_v5_rules() const;
  // 只要有一个选择参数索引就返回真。
  bool has_choose_args() const;          // any choose_args
  // 旧格式只能折入默认索引下的单位置权重，无法表示替代编号。
  bool has_incompat_choose_args() const; // choose_args that can't be made compat
  // 检查是否存在任一种 MSR 规则。
  bool has_msr_rules() const;

  // 单条规则含 INDEP 选择或设置总尝试、选叶尝试次数时命中。
  bool is_v2_rule(unsigned ruleid) const;
  // 按 SET_CHOOSELEAF_VARY_R 操作码识别，和图级参数分别判断。
  bool is_v3_rule(unsigned ruleid) const;
  // 即使显式关闭稳定选叶，步骤本身也要求识别该操作码。
  bool is_v5_rule(unsigned ruleid) const;
  // 按规则类型判断 MSR_FIRSTN 或 MSR_INDEP，空槽和越界均不匹配。
  bool is_msr_rule(unsigned ruleid) const;

  // 从高到低按下列条件估算所需发行版，结果不表示 OSDMap 的 epoch 或 crush_version。
  std::string get_min_required_version() const {
    // 使用多步规则或修改其默认预算，任一项都要求 Squid。
    if (has_msr_rules() || has_nondefault_tunables_msr())
      return "squid";
    // 单条规则设置稳定选叶和全图启用稳定选叶都要求 Jewel。
    else if (has_v5_rules() || has_nondefault_tunables5())
      return "jewel";
    // 只有实际采用 straw2 的桶才触发此分支。
    else if (has_v4_buckets())
      return "hammer";
    // 此处只看图级 vary_r，没有调用单条规则的 v3 检测。
    else if (has_nondefault_tunables3())
      return "firefly";
    // 早期两组选择参数任一偏离旧值就返回 Bobtail，否则回落到 Argonaut。
    else if (has_nondefault_tunables2() || has_nondefault_tunables())
      return "bobtail";
    else
      return "argonaut";
  }

  // default bucket types
  // 按固定优先级找到掩码允许的第一个算法，供未指定算法的新桶使用。
  unsigned get_default_bucket_alg() const {
    // in order of preference
    if (crush->allowed_bucket_algs & (1 << CRUSH_BUCKET_STRAW2))
      return CRUSH_BUCKET_STRAW2;
    // 未允许 straw2 时，依次尝试 straw、tree、list 和 uniform。
    if (crush->allowed_bucket_algs & (1 << CRUSH_BUCKET_STRAW))
      return CRUSH_BUCKET_STRAW;
    if (crush->allowed_bucket_algs & (1 << CRUSH_BUCKET_TREE))
      return CRUSH_BUCKET_TREE;
    if (crush->allowed_bucket_algs & (1 << CRUSH_BUCKET_LIST))
      return CRUSH_BUCKET_LIST;
    if (crush->allowed_bucket_algs & (1 << CRUSH_BUCKET_UNIFORM))
      return CRUSH_BUCKET_UNIFORM;
    // 未命中已知算法时返回 0，add_bucket 会拒绝这次默认选择。
    return 0;
  }

  // bucket types
  // 统计已命名的层级，编号有空洞时不能据此推断最大类型号。
  int get_num_type_names() const {
    return type_map.size();
  }
  // 有序表末项给出最高类型号，空表与仅有设备层时均可返回 0。
  int get_max_type_id() const {
    if (type_map.empty())
      return 0;
    return type_map.rbegin()->first;
  }
  // 首次按层级名查找会构建反查表，未登记时返回 −1。
  int get_type_id(const std::string& name) const {
    build_rmaps();
    auto found = type_rmap.find(name);
    if (found != type_rmap.end()) {
      return found->second;
    } else {
      return -1;
    }
  }
  // 用可选值区分查找失败和名称确实对应编号 −1 的情况。
  std::optional<int> get_validated_type_id(const std::string& name) const {
    int retval = get_type_id(name);
    // 仅当反查表也没有该键时，才能把 −1 当作缺失。
    if (retval == -1 && !type_rmap.count(name)) {
      return {};
    } else {
      return retval;
    }
  }
  // 返回表内字符串的借用指针，类型未知时返回空指针。
  const char *get_type_name(int t) const {
    auto p = type_map.find(t);
    if (p != type_map.end())
      return p->second.c_str();
    return 0;
  }
  // 为层级登记名称，反查表已经建立时同时写入新键。
  void set_type_name(int i, const std::string& name) {
    type_map[i] = name;
    // 这里只加入新名称，直接覆盖已有类型名不会删除旧反查键。
    if (have_rmaps)
      type_rmap[name] = i;
  }

  // item/bucket names
  // 按名称检查登记情况，避免把查找失败误认成 osd.0。
  bool name_exists(const std::string& name) const {
    build_rmaps();
    return name_rmap.count(name);
  }
  // 只检查编号是否有名称，实际挂载情况由 check_item_present 判断。
  bool item_exists(int i) const {
    return name_map.count(i);
  }
  // 从名称取设备或桶编号，调用者需要自行消除零值歧义。
  int get_item_id(const std::string& name) const {
    build_rmaps();
    if (name_rmap.count(name))
      return name_rmap[name];
    // 未命中也返回 0，与合法的首个设备编号相同。
    return 0;  /* hrm */
  }
  // 借用节点名称，删除或修改对应表项后不能继续依赖该指针。
  const char *get_item_name(int t) const {
    std::map<int,std::string>::const_iterator p = name_map.find(t);
    if (p != name_map.end())
      return p->second.c_str();
    return 0;
  }
  // 普通节点名必须符合字符限制，保留影子桶使用的分隔符。
  int set_item_name(int i, const std::string& name) {
    // 校验失败立即返回，两个方向的映射都保持原样。
    if (!is_valid_crush_name(name))
      return -EINVAL;
    name_map[i] = name;
    // 已有缓存时补入新键，此处没有移除原名称对应的键。
    if (have_rmaps)
      name_rmap[name] = i;
    return 0;
  }
  // 对调两个已命名节点的名字，拓扑仍按原编号引用它们。
  void swap_names(int a, int b) {
    // 先保存两端旧名，避免第一次写入覆盖另一端需要的值。
    std::string an = name_map[a];
    std::string bn = name_map[b];
    name_map[a] = bn;
    name_map[b] = an;
    // 同时交换反查目标，防止按名称仍定位到原节点。
    if (have_rmaps) {
      name_rmap[an] = b;
      name_rmap[bn] = a;
    }
  }
  // 将“桶名~类别名”解析成原桶和类别编号，普通节点的类别输出为 −1。
  int split_id_class(int i, int *idout, int *classout) const;
  /// the bucket that device class shadow bucket @p i stands for, else @p i
  // 只取原节点编号，忽略解析错误，失败时保留传入的编号。
  int get_non_shadow_id(int i) const {
    int class_id;
    split_id_class(i, &i, &class_id);
    return i;
  }

  // 直接检查类别名称索引，无需建立拓扑名称缓存。
  bool class_exists(const std::string& name) const {
    return class_rname.count(name);
  }
  // 从类别表借用名称，未登记的编号返回空指针。
  const char *get_class_name(int i) const {
    auto p = class_name.find(i);
    if (p != class_name.end())
      return p->second.c_str();
    return 0;
  }
  // 按名称解析类别编号，未知名称返回 −EINVAL。
  int get_class_id(const std::string& name) const {
    auto p = class_rname.find(name);
    if (p != class_rname.end())
      return p->second;
    else
      return -EINVAL;
  }
  // 删除类别的双向名称记录，不遍历设备解除绑定。
  int remove_class_name(const std::string& name) {
    auto p = class_rname.find(name);
    // 反查缺失时无法确定待删编号。
    if (p == class_rname.end())
      return -ENOENT;
    int class_id = p->second;
    auto q = class_name.find(class_id);
    // 正向表也须存在该编号，缺失时保留反查项并报错。
    if (q == class_name.end())
      return -ENOENT;
    // 两侧检查都通过后再依次删除。
    class_rname.erase(name);
    class_name.erase(class_id);
    return 0;
  }

  // 首个类别取 0，通常取最大编号加一，回绕分支会搜索空号。
  int32_t _alloc_class_id() const;

  // 按名称复用类别，避免同类设备分散到不同编号下。
  int get_or_create_class_id(const std::string& name) {
    int c = get_class_id(name);
    // 名称未知时分配编号并同时建立正反向记录。
    if (c < 0) {
      int i = _alloc_class_id();
      class_name[i] = name;
      class_rname[name] = i;
      return i;
    } else {
      // 已登记时保留原编号，现有影子桶引用无需变化。
      return c;
    }
  }

  // 先找节点的类别绑定，再由类别编号取名，任一环缺失均可返回空指针。
  const char *get_item_class(int t) const {
    std::map<int,int>::const_iterator p = class_map.find(t);
    if (p == class_map.end())
      return 0;
    return get_class_name(p->second);
  }
  // 直接查类别编号，未绑定用 −ENOENT 表示，类别 0 仍然有效。
  int get_item_class_id(int t) const {
    auto p = class_map.find(t);
    if (p == class_map.end())
      return -ENOENT;
    return p->second;
  }
  // 按名称设置绑定时先验证名称，允许自动登记新类别。
  int set_item_class(int i, const std::string& name) {
    if (!is_valid_crush_name(name))
      return -EINVAL;
    // 此处仅写绑定表，按类生成的桶由重建路径另行更新。
    class_map[i] = get_or_create_class_id(name);
    return 0;
  }
  // 编号重载直接记录并返回类别号，不检查类别表或名称。
  int set_item_class(int i, int c) {
    class_map[i] = c;
    return c;
  }
  // 用指定类别的设备编号覆盖输出集合，排除同类的影子桶。
  void get_devices_by_class(const std::string &name,
			    std::set<int> *devices) const {
    // 调用者必须提供集合，即使类别未知也先清掉上次结果。
    ceph_assert(devices);
    devices->clear();
    // 未登记的类别以空集表示。
    if (!class_exists(name)) {
      return;
    }
    // 只解析一次类别号，再扫描所有节点的绑定。
    auto cid = get_class_id(name);
    for (auto& p : class_map) {
      // 非负编号才是设备，类别号相同的负编号属于桶。
      if (p.first >= 0 && p.second == cid) {
        devices->insert(p.first);
      }
    }
  }
  // 只解除指定节点的类别绑定，重复解除时直接返回。
  void class_remove_item(int i) {
    auto it = class_map.find(i);
    if (it == class_map.end()) {
      return;
    }
    class_map.erase(it);
  }
  // 检查源名称、目标冲突和字符限制，失败原因写入调用方提供的流。
  int can_rename_item(const std::string& srcname,
		      const std::string& dstname,
		      std::ostream *ss) const;
  // 校验后复用原编号登记目标名称，保留节点的父子关系。
  int rename_item(const std::string& srcname,
		  const std::string& dstname,
		  std::ostream *ss);
  // 在通用改名检查之外要求源编号为负，设备会得到 −ENOTDIR。
  int can_rename_bucket(const std::string& srcname,
			const std::string& dstname,
			std::ostream *ss) const;
  // 通过桶专用检查后按原桶号写入新名称。
  int rename_bucket(const std::string& srcname,
		    const std::string& dstname,
		    std::ostream *ss);

  // rule names
  // 规则改名保留规则号，目标重名时拒绝，成功时一并替换反查键。
  int rename_rule(const std::string& srcname,
                  const std::string& dstname,
                  std::ostream *ss);
  // 按名称判断规则是否登记，按编号检查槽位另有重载。
  bool rule_exists(std::string name) const {
    build_rmaps();
    return rule_name_rmap.count(name);
  }
  // 解析池配置引用的规则名，失败返回 −ENOENT。
  int get_rule_id(std::string name) const {
    build_rmaps();
    if (rule_name_rmap.count(name))
      return rule_name_rmap[name];
    return -ENOENT;
  }
  // 从规则号借用名称，未命名时返回空指针。
  const char *get_rule_name(int t) const {
    auto p = rule_name_map.find(t);
    if (p != rule_name_map.end())
      return p->second.c_str();
    return 0;
  }
  // 登记规则号与名称，已建反查表时同步加入新名称。
  void set_rule_name(int i, const std::string& name) {
    rule_name_map[i] = name;
    if (have_rmaps)
      rule_name_rmap[name] = i;
  }
  // 池类型决定允许的规则输出方式，调用前应确认规则槽存在。
  bool rule_valid_for_pool_type(int rule_id, int ptype) const {
    auto rule_type = get_rule_type(rule_id);
    switch (ptype) {
    // 复制池接受普通复制规则和按成功顺序收集结果的 MSR 规则。
    case CEPH_PG_TYPE_REPLICATED:
      return rule_type == CRUSH_RULE_TYPE_REPLICATED ||
	rule_type == CRUSH_RULE_TYPE_MSR_FIRSTN;
    // 纠删码池需要保留分片位置，接受纠删码规则和 MSR_INDEP。
    case CEPH_PG_TYPE_ERASURE:
      return rule_type == CRUSH_RULE_TYPE_ERASURE ||
	rule_type == CRUSH_RULE_TYPE_MSR_INDEP;
    // 其他池类型违反调用前提，直接终止而非返回不匹配。
    default:
      ceph_abort_msg("impossible");
    }
  }

  // 按名称是否含普通节点禁用的字符识别影子项，无名称时返回假。
  bool is_shadow_item(int id) const {
    const char *name = get_item_name(id);
    return name && !is_valid_crush_name(name);
  }


  /**
   * find tree nodes referenced by rules by a 'take' command
   *
   * Note that these may not be parentless roots.
   */
  // 汇集全部规则的 TAKE 起点，可能包含有父桶的中间节点。
  void find_takes(std::set<int> *roots) const;
  // 只收集指定规则的起点，编号无效或槽位为空时不追加结果。
  void find_takes_by_rule(int rule, std::set<int> *roots) const;

  /**
   * The placement that a rule gives a pool, for a rule of the shape that
   * pools are created with: take the root, choose num_zones buckets of
   * zone_type, choose per_zone buckets of osd_type in each and an OSD under
   * each, emit. A rule over one zone has no choose of zones. A rule that
   * takes each zone in turn, as rules for global stretch mode may, has the
   * zones' parent as its root. Counts are as in the rule's steps: 0 or less
   * is relative to the pool size.
   */
  // 用于还原建池规则描述的拓扑约束，不保存某个 PG 的实际选择结果。
  struct rule_placement_t {
    // 单次 TAKE 对应起始根，多区逐一 TAKE 时可归并为共同父桶。
    int root = 0;
    // 影子起点拆出的设备类别，空串表示未限定。
    std::string device_class;  // empty: none
    // 跨区选择所用层级，−1 表示按单区解释。
    int zone_type = -1;        // -1: one zone
    // 区的选择数量，单区默认取一个。
    int num_zones = 1;
    // 区内分隔 OSD 的故障域类型，0 表示直接选设备。
    int osd_type = 0;
    // 每区的选择数，非正值按池大小加该值解释。
    int per_zone = 0;
  };

  /**
   * The placement of rule, read as a rule over zones if zones is set, else
   * as a rule in one zone. The steps alone cannot tell them apart: a choose
   * step of buckets followed by a choose step of one OSD in each can pick
   * either the zones or the OSD failure domain. Returns a negative errno,
   * with the reason in *ss, for a rule of another shape.
   */
  // zones 指定如何解释有歧义的选择步骤，不符合建池结构时返回负错误码并说明原因。
  int get_rule_placement(int rule, bool zones, rule_placement_t *placement,
                         std::ostream *ss) const;

  /**
   * find tree roots
   *
   * These are parentless nodes in the map.
   */
  // 从全部桶中找没有被其他桶引用的根，包含按类别生成的根。
  void find_roots(std::set<int> *roots) const;


  /**
   * find tree roots that contain shadow (device class) items only
   */
  // 将设备类影子树的根追加到调用者集合。
  void find_shadow_roots(std::set<int> *roots) const {
    std::set<int> all;
    // 先按父子关系找根，再检查各根的名称，避免纳入内部影子桶。
    find_roots(&all);
    for (auto& p: all) {
      // 只保留带影子命名特征的根。
      if (is_shadow_item(p)) {
        roots->insert(p);
      }
    }
  }

  /**
   * find tree roots that are not shadow (device class) items
   *
   * These are parentless nodes in the map that are not shadow
   * items for device classes.
   */
  // 收集重算普通树权重时使用的根，避免重复处理派生树。
  void find_nonshadow_roots(std::set<int> *roots) const {
    std::set<int> all;
    // 从同一份完整根集合筛选，已有输出不会被清空。
    find_roots(&all);
    for (auto& p: all) {
      // 排除按设备类派生的根，后续可根据普通树重新生成。
      if (!is_shadow_item(p)) {
        roots->insert(p);
      }
    }
  }

  /**
   * see if an item is contained within a subtree
   *
   * @param root haystack
   * @param item needle
   * @return true if the item is located beneath the given node
   */
  // 自身也算包含，遇到不匹配的叶子或无效桶就停止该支搜索。
  bool subtree_contains(int root, int item) const;

private:
  /**
   * search for an item in any bucket
   *
   * @param i item
   * @return true if present
   */
  // 扫描各桶的直接子项，判断节点是否仍有父级引用。
  bool _search_item_exists(int i) const;
  // 沿直接父桶逐级向上检查祖先关系，用于阻止上下级桶互换。
  bool is_parent_of(int child, int p) const;
public:

  /**
   * see if item is located where we think it is
   *
   * This verifies that the given item is located at a particular
   * location in the hierarchy.  However, that check is imprecise; we
   * are actually verifying that the most specific location key/value
   * is correct.  For example, if loc specifies that rack=foo and
   * host=bar, it will verify that host=bar is correct; any placement
   * above that level in the hierarchy is ignored.  This matches the
   * semantics for insert_item().
   *
   * @param cct cct
   * @param item item id
   * @param loc location to check (map of type to bucket names)
   * @param weight optional pointer to weight of item at that location
   * @return true if item is at specified location
   */
  // 只核验位置中最具体的一层，匹配后才向可选输出写入定点权重。
  bool check_item_loc(CephContext *cct, int item,
		      const std::map<std::string,std::string>& loc,
		      int *iweight);
  // 浮点重载沿用同一位置判断，权重仅在匹配成功时有意义。
  bool check_item_loc(CephContext *cct, int item,
		      const std::map<std::string,std::string>& loc,
		      float *weight) {
    int iweight;
    // 整数重载在失败路径不保证写入 iweight。
    bool ret = check_item_loc(cct, item, loc, &iweight);
    // 这里仅判断输出指针，未检查 ret，失败时可能读取未初始化的值。
    if (weight)
      *weight = (float)iweight / (float)0x10000;
    return ret;
  }


  /**
   * returns the (type, name) of the parent bucket of id
   *
   * FIXME: ambiguous for items that occur multiple times in the map
   */
  // 取直接父桶的层级名和桶名，多处挂载时只返回其中一条路径。
  std::pair<std::string,std::string> get_immediate_parent(int id, int *ret = NULL) const;

  // 按槽顺序找第一个非影子父桶，未找到返回 −ENOENT。
  int get_immediate_parent_id(int id, int *parent) const;

  /**
   * return ancestor of the given type, or 0 if none
   * can pass in a specific crush **rule** to return ancestor from that rule only 
   * (parent is always a bucket and thus <0)
   */
  // 指定规则时从其 TAKE 范围内找包含该节点的目标层级，否则逐级找普通父桶。
  int get_parent_of_type(int id, int type, int rule = -1) const;

  /**
   * get the fully qualified location of a device by successively finding
   * parents beginning at ID and ending at highest type number specified in
   * the CRUSH map which assumes that if device foo is under device bar, the
   * type_id of foo < bar where type_id is the integer specified in the CRUSH map
   *
   * returns the location in the form of (type=foo) where type is a type of bucket
   * specified in the CRUSH map and foo is a name specified in the CRUSH map
   */
  // 将逐级得到的父桶整理为类型名到桶名的表，结果按键排序。
  std::map<std::string, std::string> get_full_location(int id) const;

  /**
   * return location map for a item, by name
   */
  // 按名查询前先确认名称存在，避免误用设备 0 的位置。
  int get_full_location(
    const std::string& name,
    std::map<std::string,std::string> *ploc);

  /*
   * identical to get_full_location(int id) although it returns the type/name
   * pairs in the order they occur in the hierarchy.
   *
   * returns -ENOENT if id is not found.
   */
  // 从最近的父桶向根追加路径，节点未登记时返回 −ENOENT。
  int get_full_location_ordered(
    int id,
    std::vector<std::pair<std::string, std::string> >& path) const;

  /*
   * identical to get_full_location_ordered(int id, vector<pair<string, string> >& path),
   * although it returns a concatenated string with the type/name pairs in descending
   * hierarchical order with format key1=val1,key2=val2.
   *
   * returns the location in descending hierarchy as a string.
   */
  // 反转由近到远的路径，生成从根向下的层级名称串。
  std::string get_full_location_ordered_string(int id) const;

  /**
   * returns (type_id, type) of all parent buckets between id and
   * default, can be used to check for anomalous CRUSH maps
   */
  // 从当前层级起逐次递增编号并记录父层级名，缺层时计数值未必是实际父桶类型号。
  std::map<int, std::string> get_parent_hierarchy(int id) const;

  /**
   * enumerate immediate children of given node
   *
   * @param id parent bucket or device id
   * @return number of items, or error
   */
  // 只枚举直接子项，设备没有子项。
  int get_children(int id, std::list<int> *children) const;
 /**
   * enumerate all children of given node
   *
   * @param id parent bucket or device id
   * @return number of items, or error
   */
  // 递归收集桶和设备，返回的遍历计数可能大于去重后的集合大小。
  int get_all_children(int id, std::set<int> *children) const;
  // 从自身开始向下匹配层级，命中即停，默认不把影子桶加入结果。
  void get_children_of_type(int id,
                            int type,
			    std::vector<int> *children,
			    bool exclude_shadow = true) const;
  /**
   * enumerate all subtrees by type
   */
  // 从各根向下枚举目标层级，复用默认的影子桶过滤条件。
  void get_subtree_of_type(int type, std::vector<int> *subtrees) const;


  /**
   * verify upmapping results.
   * return 0 on success or a negative errno on error.
   */
  // 按规则步骤与池大小检查候选 up 的故障域分布，不在此处应用或保存 upmap。
  int verify_upmap(CephContext *cct,
                   int rule_id,
                   int pool_size,
                   const std::vector<int>& up);

  /**
    * enumerate leaves(devices) of given node
    *
    * @param name parent bucket name
    * @return 0 on success or a negative errno on error.
    */
  // 按名称收集去重的叶设备，名称直接指向设备时只返回该设备。
  int get_leaves(const std::string &name, std::set<int> *leaves) const;

private:
  // 递归遍历时用列表暂存叶子，由外层接口整理结果。
  int _get_leaves(int id, std::list<int> *leaves) const; // worker

public:
  /**
   * insert an item into the map at a specific position
   *
   * Add an item at a specific location of the hierarchy.
   * Specifically, we look for the most specific location constraint
   * for which a bucket already exists, and then create intervening
   * buckets beneath that in order to place the item.
   *
   * Note that any location specifiers *above* the most specific match
   * are ignored.  For example, if we specify that osd.12 goes in
   * host=foo, rack=bar, and row=baz, and rack=bar is the most
   * specific match, we will create host=foo beneath that point and
   * put osd.12 inside it.  However, we will not verify that rack=bar
   * is beneath row=baz or move it.
   *
   * In short, we will build out a hierarchy, and move leaves around,
   * but not adjust the hierarchy's internal structure.  Yet.
   *
   * If the item is already present in the map, we will return EEXIST.
   * If the location key/value pairs are nonsensical
   * (rack=nameofdevice), or location specifies that do not attach us
   * to any existing part of the hierarchy, we will return EINVAL.
   *
   * @param cct cct
   * @param id item id
   * @param weight item weight
   * @param name item name
   * @param loc location (map of type to bucket names)
   * @param init_weight_sets initialize weight-set weights to weight (vs 0)
   * @return 0 for success, negative on error
   */
  // 在最具体的已有位置下补齐缺失层级，新权重集条目按开关取给定权重或零。
  int insert_item(CephContext *cct, int id, float weight, std::string name,
		  const std::map<std::string,std::string>& loc,
		  bool init_weight_sets=true);

  /**
   * move a bucket in the hierarchy to the given location
   *
   * This has the same location and ancestor creation behavior as
   * insert_item(), but will relocate the specified existing bucket.
   *
   * @param cct cct
   * @param id bucket id
   * @param loc location (map of type to bucket names)
   * @return 0 for success, negative on error
   */
  // 将已有桶从原父级脱开后按新位置插入，沿用插入时的层级补全规则。
  int move_bucket(CephContext *cct, int id, const std::map<std::string,std::string>& loc);

  /**
   * swap bucket contents of two buckets without touching bucket ids
   *
   * @param cct cct
   * @param src bucket a
   * @param dst bucket b
   * @return 0 for success, negative on error
   */
  // 保留两个桶号并互换内容、权重和名称，祖先与后代不能互换。
  int swap_bucket(CephContext *cct, int src, int dst);

  /**
   * add a link to an existing bucket in the hierarchy to the new location
   *
   * This has the same location and ancestor creation behavior as
   * insert_item(), but will add a new link to the specified existing
   * bucket.
   *
   * @param cct cct
   * @param id bucket id
   * @param loc location (map of type to bucket names)
   * @return 0 for success, negative on error
   */
  // 给已有桶增加一条挂载路径，保留原父级的引用。
  int link_bucket(CephContext *cct, int id,
		  const std::map<std::string,std::string>& loc);

  /**
   * add or update an item's position in the map
   *
   * This is analogous to insert_item, except we will move an item if
   * it is already present.
   *
   * @param cct cct
   * @param id item id
   * @param weight item weight
   * @param name item name
   * @param loc location (map of type to bucket names)
   * @return 0 for no change, 1 for successful change, negative on error
   */
  // 按目标位置、名称和权重更新节点，返回 1 表示发生修改，0 表示无变化。
  int update_item(CephContext *cct, int id, float weight, std::string name,
		  const std::map<std::string, std::string>& loc);

  /**
   * create or move an item, but do not adjust its weight if it already exists
   *
   * @param cct cct
   * @param item item id
   * @param weight initial item weight (if we need to create it)
   * @param name item name
   * @param loc location (map of type to bucket names)
   * @param init_weight_sets initialize weight-set values to weight (vs 0)
   * @return 0 for no change, 1 for successful change, negative on error
   */
  // 仅新建时采用传入的初始权重，已有节点移动时保留原权重。
  int create_or_move_item(CephContext *cct, int item, float weight,
			  std::string name,
			  const std::map<std::string,std::string>& loc,
			  bool init_weight_sets=true);

  /**
   * remove all instances of an item from the map
   *
   * @param cct cct
   * @param id item id to remove
   * @param unlink_only unlink but do not remove bucket (useful if multiple links or not empty)
   * @return 0 on success, negative on error
   */
  // 移除所有挂载，unlink_only 允许保留脱离父级的桶及其子树。
  int remove_item(CephContext *cct, int id, bool unlink_only);

  /**
   * recursively remove buckets starting at item and stop removing
   * when a bucket is in use.
   *
   * @param item id to remove
   * @return 0 on success, negative on error
   */
  // 从指定根递归删除桶，遇到仍在使用的桶时停止删除该支。
  int remove_root(CephContext *cct, int item);

  /**
   * remove all instances of an item nested beneath a certain point from the map
   *
   * @param cct cct
   * @param id item id to remove
   * @param ancestor ancestor item id under which to search for id
   * @param unlink_only unlink but do not remove bucket (useful if bucket has multiple links or is not empty)
   * @return 0 on success, negative on error
   */
private:
  // 最后一个父引用消失后再检查规则和影子桶引用，决定能否回收节点。
  bool _maybe_remove_last_instance(CephContext *cct, int id, bool unlink_only);
  // 递归搜索指定祖先下的挂载，不遍历其他根下的独立路径。
  int _remove_item_under(CephContext *cct, int id, int ancestor, bool unlink_only);
  // 检查桶是否为影子映射目标、规则起点或该起点对应的原桶。
  bool _bucket_is_in_use(int id);
public:
  // 限定摘除范围后再检查全图剩余引用，其他位置仍在使用时保留节点。
  int remove_item_under(CephContext *cct, int id, int ancestor, bool unlink_only);

  /**
   * calculate the locality/distance from a given id to a crush location map
   *
   * Specifically, we look for the lowest-valued type for which the
   * location of id matches that described in loc.
   *
   * @param cct cct
   * @param id the existing id in the map
   * @param loc a set of key=value pairs describing a location in the hierarchy
   */
  // 距离取首个匹配的最低类型号，不能把它解释为实际经过的边数。
  int get_common_ancestor_distance(CephContext *cct, int id,
				   const std::multimap<std::string,std::string>& loc) const;

  /**
   * parse a set of key/value pairs out of a string vector
   *
   * These are used to describe a location in the CRUSH hierarchy.
   *
   * @param args list of strings (each key= or key=value)
   * @param ploc pointer to a resulting location map or multimap
   */
  // 按首个等号拆分位置，缺等号或值为空时报错，同层重复时以后值为准。
  static int parse_loc_map(const std::vector<std::string>& args,
			   std::map<std::string,std::string> *ploc);
  // 保留同层的多种候选位置，解析失败前已插入的项不会自动回滚。
  static int parse_loc_multimap(const std::vector<std::string>& args,
				std::multimap<std::string,std::string> *ploc);


  /**
   * get an item's weight
   *
   * Will return the weight for the first instance it finds.
   *
   * @param id item id to check
   * @return weight of item
   */
  // 按桶槽顺序返回首次匹配的定点权重，未找到返回 −ENOENT。
  int get_item_weight(int id) const;
  // 每 65536 个定点单位对应权重 1，负错误码也会被同样缩放。
  float get_item_weightf(int id) const {
    return (float)get_item_weight(id) / (float)0x10000;
  }
  // 只在给定位置列出的桶内查找直接子项，取首次匹配的挂载权重。
  int get_item_weight_in_loc(int id,
			     const std::map<std::string, std::string> &loc);
  // 将指定挂载的权重还原为浮点数，需要原始错误码时使用整数接口。
  float get_item_weightf_in_loc(int id,
				const std::map<std::string, std::string> &loc) {
    return (float)get_item_weight_in_loc(id, loc) / (float)0x10000;
  }

  // 检查放大后的非负权重能否存入后续接口使用的有符号 int。
  int validate_weightf(float weight) {
    // 先用较宽整数接收带 16 位小数的定点值。
    uint64_t iweight = weight * 0x10000;
    // 超过目标上限就报告溢出，避免后续窄化写入桶。
    if (iweight > static_cast<uint64_t>(std::numeric_limits<int>::max())) {
      return -EOVERFLOW;
    }
    return 0;
  }
  // 扫描各桶修改同一节点的挂载权重，返回命中桶数，无命中返回 −ENOENT。
  int adjust_item_weight(CephContext *cct, int id, int weight,
			 bool update_weight_sets=true);
  // 将浮点权重转换为定点值，可选择是否同步覆盖各位置的权重集。
  int adjust_item_weightf(CephContext *cct, int id, float weight,
			  bool update_weight_sets=true) {
    // 在修改任何挂载之前检查范围，失败直接传回错误码。
    int r = validate_weightf(weight);
    if (r < 0) {
      return r;
    }
    // 转为整数时舍去小于一个定点单位的尾数，再交由全图更新路径处理。
    return adjust_item_weight(cct, id, (int)(weight * (float)0x10000),
			      update_weight_sets);
  }
  // 修改指定桶内的子项，并将桶总权重及各位置权重之和向父级传递。
  int adjust_item_weight_in_bucket(CephContext *cct, int id, int weight,
				   int bucket_id,
				   bool update_weight_sets);
  // 限定只改位置表中命中的挂载，其他父桶中的同名节点不参与直接修改。
  int adjust_item_weight_in_loc(CephContext *cct, int id, int weight,
				const std::map<std::string,std::string>& loc,
				bool update_weight_sets=true);
  // 位置限定的浮点入口与全图入口使用相同的定点范围。
  int adjust_item_weightf_in_loc(CephContext *cct, int id, float weight,
				 const std::map<std::string,std::string>& loc,
				 bool update_weight_sets=true) {
    // 超限时不进入逐桶更新，返回原始校验错误。
    int r = validate_weightf(weight);
    if (r < 0) {
      return r;
    }
    // 保留位置限制和权重集同步开关，将缩放后的整数传入。
    return adjust_item_weight_in_loc(cct, id, (int)(weight * (float)0x10000),
				     loc, update_weight_sets);
  }
  // 从非影子根重算桶权重及选择参数，再重建按设备类派生的树。
  void reweight(CephContext *cct);
  // 递归汇总子桶权重到输出向量，并回写父桶中对子桶的引用权重。
  void reweight_bucket(crush_bucket *b,
		       crush_choose_arg_map& arg_map,
		       std::vector<uint32_t> *weightv);

  // 给子树中的每个叶子设置相同权重，随后重建影子树，重建错误向上传递。
  int adjust_subtree_weight(CephContext *cct, int id, int weight,
			    bool update_weight_sets=true);
  // 以浮点形式指定每个叶子的权重，不按整棵子树平分。
  int adjust_subtree_weightf(CephContext *cct, int id, float weight,
			     bool update_weight_sets=true) {
    // 先核对单项定点上限，失败时尚未遍历子树。
    int r = validate_weightf(weight);
    if (r < 0) {
      return r;
    }
    // 将同一整数权重和同步选项传给子树遍历。
    return adjust_subtree_weight(cct, id, (int)(weight * (float)0x10000),
				 update_weight_sets);
  }

  /// check if item id is present in the map hierarchy
  // 检查节点是否出现在某个桶的子项中，仅有名称或自身为根都不足以命中。
  bool check_item_present(int id) const;


  /*** devices ***/
  // 返回设备编号的排他上界，可能包含编号空洞，无图时为 0。
  int get_max_devices() const {
    if (!crush) return 0;
    return crush->max_devices;
  }


  /*** rules ***/
private:
  // 无图时返回错误指针，越界或空槽则返回空指针，调用者须区分。
  crush_rule *get_rule(unsigned ruleno) const {
    if (!crush) return (crush_rule *)(-ENOENT);
    // 先检查槽数组边界，合法范围内也可能有删除规则留下的空槽。
    if (ruleno >= crush->max_rules)
      return 0;
    return crush->rules[ruleno];
  }
  // 从已有规则借用步骤地址，调用前须排除缺失规则。
  crush_rule_step *get_rule_step(unsigned ruleno, unsigned step) const {
    crush_rule *n = get_rule(ruleno);
    // IS_ERR 不识别空指针，因此不能用这项检查代替 rule_exists。
    if (IS_ERR(n)) return (crush_rule_step *)(-EINVAL);
    // 步骤越过规则预分配长度时返回 −EINVAL 错误指针。
    if (step >= n->len) return (crush_rule_step *)(-EINVAL);
    return &n->steps[step];
  }

public:
  /* accessors */
  // 规则数组上界用于遍历，实际存在的规则数可能更少。
  int get_max_rules() const {
    if (!crush) return 0;
    return crush->max_rules;
  }
  // 同时验证图、编号范围和槽内容，供后续规则读取使用。
  bool rule_exists(unsigned ruleno) const {
    if (!crush) return false;
    // 短路判断避免在编号越界时读取数组。
    if (ruleno < crush->max_rules &&
	crush->rules[ruleno] != NULL)
      return true;
    return false;
  }
  // 对已存在的规则检查是否直接 TAKE 指定节点。
  bool rule_has_take(unsigned ruleno, int take) const {
    if (!crush) return false;
    // 除无图早退外，此处依赖调用方保证槽非空。
    crush_rule *rule = get_rule(ruleno);
    // 遍历所有步骤，只有 TAKE 的第一参数才表示起始节点。
    for (unsigned i = 0; i < rule->len; ++i) {
      if (rule->steps[i].op == CRUSH_RULE_TAKE &&
	  rule->steps[i].arg1 == take) {
        // 同一规则可以多次 TAKE，找到一次即可结束。
	return true;
      }
    }
    return false;
  }
  // 返回有效规则的步骤数，无图时提取错误指针中的负错误码。
  int get_rule_len(unsigned ruleno) const {
    crush_rule *r = get_rule(ruleno);
    if (IS_ERR(r)) return PTR_ERR(r);
    return r->len;
  }
  // 获取规则输出类型，错误指针在此统一映射为 −1。
  int get_rule_type(unsigned ruleno) const {
    crush_rule *r = get_rule(ruleno);
    if (IS_ERR(r)) return -1;
    return r->type;
  }
  // 先取操作码再解释参数，非法步骤返回负错误码。
  int get_rule_op(unsigned ruleno, unsigned step) const {
    crush_rule_step *s = get_rule_step(ruleno, step);
    if (IS_ERR(s)) return PTR_ERR(s);
    return s->op;
  }
  // 第一参数可表示负桶号或相对数量，不能单凭负值判断取参失败。
  int get_rule_arg1(unsigned ruleno, unsigned step) const {
    crush_rule_step *s = get_rule_step(ruleno, step);
    if (IS_ERR(s)) return PTR_ERR(s);
    return s->arg1;
  }
  // 选择步骤的第二参数表示目标类型，步骤无效时传回取址错误。
  int get_rule_arg2(unsigned ruleno, unsigned step) const {
    crush_rule_step *s = get_rule_step(ruleno, step);
    if (IS_ERR(s)) return PTR_ERR(s);
    return s->arg2;
  }

private:
  // 从一个 TAKE 起点收集设备权重，并返回用于归一化的总量。
  float _get_take_weight_osd_map(int root, std::map<int,float> *pmap) const;
  // 将相对权重累加到已有结果，总量为零时各项贡献为零。
  void _normalize_weight_map(float sum, const std::map<int,float>& m,
			     std::map<int,float> *pmap) const;
  // 拒绝重名或指定槽冲突，未指定编号时从低到高寻找空位。
  int _find_free_rule_id(const std::string& name, int rno, std::ostream *err) const;

public:
  /**
   * calculate a map of osds to weights for a given rule
   *
   * Generate a map of which OSDs get how much relative weight for a
   * given rule.
   *
   * @param ruleno [in] rule id
   * @param pmap [out] map of osd to weight
   * @return 0 for success, or negative error code
   */
  // 汇集各 TAKE 覆盖的设备后归一化，不能据此断定某个 PG 的分片归属。
  int get_rule_weight_osd_map(unsigned ruleno, std::map<int,float> *pmap) const;

  /**
   * calculate a map of osds to weights for a given starting root
   *
   * Generate a map of which OSDs get how much relative weight for a
   * given starting root
   *
   * @param root node
   * @param pmap [out] map of osd to weight
   * @return 0 for success, or negative error code
   */
  // 仅对单个起点下的设备求相对权重，累加到调用者提供的表中。
  int get_take_weight_osd_map(int root, std::map<int,float> *pmap) const;

  /* modifiers */

  // 分配固定长度的规则并登记，成功返回实际槽号，步骤由调用者随后填写。
  int add_rule(int ruleno, int len, int type) {
    // 没有底层图时无法接管新规则。
    if (!crush) return -ENOENT;
    // 一次分配规则头和步骤空间，分配失败由断言处理。
    crush_rule *n = crush_make_rule(len, type);
    ceph_assert(n);
    // 负编号请求自动选槽，显式编号的占用检查应由上层完成。
    ruleno = crush_add_rule(crush, n, ruleno);
    // 登记失败时图没有接管新规则，释放后保留原负错误码。
    if (ruleno < 0) {
      free(n);
    }
    return ruleno;
  }
  // 在预分配的步骤位置写入操作码和两个参数。
  int set_rule_step(unsigned ruleno, unsigned step, int op, int arg1, int arg2) {
    if (!crush) return -ENOENT;
    // 有图但规则槽不存在时返回 −1，与无图时的 −ENOENT 不同。
    crush_rule *n = get_rule(ruleno);
    if (!n) return -1;
    // 底层以断言检查步骤下标，越界不会作为普通错误码返回。
    crush_rule_set_step(n, step, op, arg1, arg2);
    return 0;
  }
  // TAKE 用第一参数指定工作集的起点，可直接指定设备或类别影子桶。
  int set_rule_step_take(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_TAKE, val, 0);
  }
  // 正值直接覆盖后续选择的尝试总数，不再像图级重试数那样加一。
  int set_rule_step_set_choose_tries(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_SET_CHOOSE_TRIES, val, 0);
  }
  // 在本条规则后续步骤中调整碰撞重选次数，零可显式关闭。
  int set_rule_step_set_choose_local_tries(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_SET_CHOOSE_LOCAL_TRIES, val, 0);
  }
  // 覆盖局部回退搜索阈值，普通映射器忽略负参数。
  int set_rule_step_set_choose_local_fallback_tries(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_SET_CHOOSE_LOCAL_FALLBACK_TRIES, val, 0);
  }
  // 用正值单独规定递归选叶次数，优先于图级单次下探开关。
  int set_rule_step_set_chooseleaf_tries(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_SET_CHOOSELEAF_TRIES, val, 0);
  }
  // 指定后续选叶如何继承外层 r，零表示关闭传递。
  int set_rule_step_set_chooseleaf_vary_r(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_SET_CHOOSELEAF_VARY_R, val, 0);
  }
  // 为当前规则后续选择显式设置稳定选叶方式。
  int set_rule_step_set_chooseleaf_stable(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_SET_CHOOSELEAF_STABLE, val, 0);
  }

  // 在 MSR 规则开头指定整轮下探上限，覆盖图级配置。
  int set_rule_step_set_msr_descents(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_SET_MSR_DESCENTS, val, 0);
  }
  // 为 MSR 规则单独设置步骤内碰撞尝试上限。
  int set_rule_step_set_msr_collision_tries(unsigned ruleno, unsigned step, int val) {
    return set_rule_step(ruleno, step, CRUSH_RULE_SET_MSR_COLLISION_TRIES, val, 0);
  }

  // FIRSTN 顺序收集目标层级的成功选择，非正数量相对于最大输出数计算。
  int set_rule_step_choose_firstn(unsigned ruleno, unsigned step, int val, int type) {
    return set_rule_step(ruleno, step, CRUSH_RULE_CHOOSE_FIRSTN, val, type);
  }
  // INDEP 独立维护每个输出位置，未选中的位置可保留空缺标记。
  int set_rule_step_choose_indep(unsigned ruleno, unsigned step, int val, int type) {
    return set_rule_step(ruleno, step, CRUSH_RULE_CHOOSE_INDEP, val, type);
  }
  // 先按 FIRSTN 选出互异故障域，再从各域下探到叶设备。
  int set_rule_step_choose_leaf_firstn(unsigned ruleno, unsigned step, int val, int type) {
    return set_rule_step(ruleno, step, CRUSH_RULE_CHOOSELEAF_FIRSTN, val, type);
  }
  // 按位置独立选择故障域和叶子，避免前一分片缺失导致后续分片前移。
  int set_rule_step_choose_leaf_indep(unsigned ruleno, unsigned step, int val, int type) {
    return set_rule_step(ruleno, step, CRUSH_RULE_CHOOSELEAF_INDEP, val, type);
  }
  // 声明多步选择的一层及其分支数，供映射器跨层重试。
  int set_rule_step_choose_msr(unsigned ruleno, unsigned step, int val, int type) {
    return set_rule_step(ruleno, step, CRUSH_RULE_CHOOSE_MSR, val, type);
  }
  // 将当前工作集送入结果，允许下一段从新的 TAKE 起步。
  int set_rule_step_emit(unsigned ruleno, unsigned step) {
    return set_rule_step(ruleno, step, CRUSH_RULE_EMIT, 0, 0);
  }

  // 自动选槽创建普通规则，可限定设备类、故障域数量及选择方式。
  int add_simple_rule(
    std::string name, std::string root_name, std::string failure_domain_type,
    int num_failure_domains,
    std::string device_class, std::string mode, int rule_type,
    std::ostream *err = 0);
  // 省略故障域数量时按池需要的输出数选择。
  int add_simple_rule(
    std::string name, std::string root_name, std::string failure_domain_type,
    std::string device_class, std::string mode, int rule_type,
    std::ostream *err = 0) {
    // 这里的 −1 是建规则接口的缺省值，构造时会转成 CRUSH_CHOOSE_N。
    return add_simple_rule(
      name, root_name, failure_domain_type, -1,
      device_class, mode, rule_type, err);
  }


  // 构造先选区再选区内故障域的规则，分别指定区数和每区副本数。
  int add_simple_stretch_rule(
    std::string name, std::string root_name, std::string zone_failure_domain_type,
    std::string osd_failure_domain_type,
    int num_failure_domains, int num_replica_per_zone,
    std::string device_class, std::string mode, int rule_type, bool force,
    std::ostream *err = 0);

  // 构造按独立位置输出的多步规则，允许每个故障域放置多个 OSD。
  int add_indep_multi_osd_per_failure_domain_rule(
    std::string name, std::string root_name, std::string failure_domain_type,
    int num_failure_domains,
    int osds_per_failure_domain,
    std::string device_class,
    std::ostream *err = 0);

  /**
   * @param rno rule[set] id to use, -1 to pick the lowest available
   */
  // 在指定槽创建简单规则，非正故障域数量按池大小处理。
  int add_simple_rule_at(
    std::string name, std::string root_name,
    std::string failure_domain_type,
    int num_failure_domains,
    std::string device_class, std::string mode,
    int rule_type, int rno, std::ostream *err = 0);
  // 此重载保留显式规则号，同时使用缺省故障域数量。
  int add_simple_rule_at(
    std::string name, std::string root_name,
    std::string failure_domain_type,
    std::string device_class, std::string mode,
    int rule_type, int rno, std::ostream *err = 0) {
    return add_simple_rule_at(
      name, root_name, failure_domain_type, -1,
      device_class, mode, rule_type, rno, err);
  }

  // 为跨区规则指定规则号，区层与区内 OSD 故障域层分别解析。
  int add_simple_stretch_rule_at(
    std::string name, std::string root_name,
    std::string zone_failure_domain_type,
    std::string osd_failure_domain_type,
    int num_failure_domains, int num_replica_per_zone,
    std::string device_class, std::string mode,
    int rule_type, bool force, int rno, std::ostream *err = 0);

  // 以指定规则类型和编号登记多步选择，分开编码域数与每域设备数。
  int add_multi_osd_per_failure_domain_rule_at(
    std::string name, std::string root_name, std::string failure_domain_type,
    int num_failure_domains,
    int osds_per_failure_domain,
    std::string device_class,
    crush_rule_type rule_type,
    int rno,
    std::ostream *err = 0);

  // 销毁规则并清空槽和名称后重建影子树，重建失败时规则已经删除。
  int remove_rule(int ruleno);


  /** buckets **/
  // 只读访问借用图内的桶，失败返回编码了负错误码的指针。
  const crush_bucket *get_bucket(int id) const {
    // 缺少底层图属于参数错误，与桶不存在分开报告。
    if (!crush)
      return (crush_bucket *)(-EINVAL);
    // 桶 −1 对应槽 0，设备编号转换为无符号下标后会落到有效范围之外。
    unsigned int pos = (unsigned int)(-1 - id);
    unsigned int max_buckets = crush->max_buckets;
    // 先排除越界编号，再访问可能带空洞的桶数组。
    if (pos >= max_buckets)
      return (crush_bucket *)(-ENOENT);
    crush_bucket *ret = crush->buckets[pos];
    // 已删除的桶可能仍有槽位，空槽和越界统一返回 −ENOENT。
    if (ret == NULL)
      return (crush_bucket *)(-ENOENT);
    return ret;
  }
private:
  // 内部修改路径借用可写桶，和只读入口使用相同的错误指针约定。
  crush_bucket *get_bucket(int id) {
    if (!crush)
      return (crush_bucket *)(-EINVAL);
    // 由负桶号还原槽号，以便与选择参数数组使用相同下标。
    unsigned int pos = (unsigned int)(-1 - id);
    unsigned int max_buckets = crush->max_buckets;
    // 槽越界时不访问桶数组。
    if (pos >= max_buckets)
      return (crush_bucket *)(-ENOENT);
    crush_bucket *ret = crush->buckets[pos];
    // 空槽没有可修改对象，不能把它当作空桶。
    if (ret == NULL)
      return (crush_bucket *)(-ENOENT);
    return ret;
  }
  /**
   * detach a bucket from its parent and adjust the parent weight
   *
   * returns the weight of the detached bucket
   **/
  // 摘除父级中的桶引用并调整父级权重，返回值供重新挂载时恢复权重。
  int detach_bucket(CephContext *cct, int item);

  // 优先复用空槽，必要时扩展桶数组以及各份选择参数的槽数组。
  int get_new_bucket_id();

  // 指定类别时把规则根替换为该类对应的影子桶，空类别保留原根。
  int _resolve_root_to_class(int &root, const std::string &root_name,
                             const std::string &device_class,
                             std::ostream *err);

public:
  // 返回桶槽容量而非已用桶数，无图时返回 −EINVAL。
  int get_max_buckets() const {
    if (!crush) return -EINVAL;
    return crush->max_buckets;
  }
  // 查询首个空槽对应的负编号，不在这里分配或占用该槽。
  int get_next_bucket_id() const {
    if (!crush) return -EINVAL;
    return crush_get_next_bucket_id(crush);
  }
  // 将无图、越界和空槽三种错误指针统一转为不存在。
  bool bucket_exists(int id) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b))
      return false;
    return true;
  }
  // 读取桶的定点总权重，查桶失败时保留负错误码。
  int get_bucket_weight(int id) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return PTR_ERR(b);
    return b->weight;
  }
  // 浮点接口把查桶失败折为零，不能由零权重反推桶存在。
  float get_bucket_weightf(int id) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return 0;
    return b->weight / (float)0x10000;
  }
  // 取得桶所在的拓扑层级，失败时返回查桶错误。
  int get_bucket_type(int id) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return PTR_ERR(b);
    return b->type;
  }
  // 读取此桶实际采用的选择算法，和新建桶的默认偏好分开。
  int get_bucket_alg(int id) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return PTR_ERR(b);
    return b->alg;
  }
  // 获取桶选择时使用的哈希算法编号，缺桶返回负错误码。
  int get_bucket_hash(int id) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return PTR_ERR(b);
    return b->hash;
  }
  // 返回直接子项数，供调用者限定后续位置下标。
  int get_bucket_size(int id) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return PTR_ERR(b);
    return b->size;
  }
  // 按桶内位置读取子项编号，成功值也可能是负的子桶号。
  int get_bucket_item(int id, int pos) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return PTR_ERR(b);
    // 无符号比较也排除负位置，但此分支对有效指针取 PTR_ERR，不能依赖其返回固定错误码。
    if ((__u32)pos >= b->size)
      return PTR_ERR(b);
    return b->items[pos];
  }
  // 由底层按桶算法定位定点权重，桶存在但位置越界时底层返回 0。
  int get_bucket_item_weight(int id, int pos) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return PTR_ERR(b);
    return crush_get_bucket_item_weight(b, pos);
  }
  // 把子项权重换算为浮点数，桶缺失和位置越界都可能得到零。
  float get_bucket_item_weightf(int id, int pos) const {
    const crush_bucket *b = get_bucket(id);
    if (IS_ERR(b)) return 0;
    return (float)crush_get_bucket_item_weight(b, pos) / (float)0x10000;
  }

  /* modifiers */
  // 创建桶并通过 idout 返回实际编号，算法为零时从允许集合选择，同时扩充选择参数。
  int add_bucket(int bucketno, int alg, int hash, int type, int size,
		 int *items, int *weights, int *idout);
  // 追加子项后同步扩展已有位置权重和替代编号数组。
  int bucket_add_item(crush_bucket *bucket, int item, int weight);
  // 删除已存在的子项后将对应权重和替代编号一同前移，保持下标一致。
  int bucket_remove_item(struct crush_bucket *bucket, int item);
  // 按开关决定是否将所有位置的该项权重改成同一值，再修改桶本身。
  int bucket_adjust_item_weight(
    CephContext *cct, struct crush_bucket *bucket, int item, int weight,
    bool adjust_weight_sets);

  // 在建图或解码完成后确定设备范围、映射工作区大小和名称索引。
  void finalize() {
    ceph_assert(crush);
    // 遍历桶内设备并统计每桶排列数组需要的字节数，供 do_rule 分配工作区。
    crush_finalize(crush);
    // 尚未挂入桶的已命名设备也要计入上界，名称表末项是最大编号。
    if (!name_map.empty() &&
	name_map.rbegin()->first >= crush->max_devices) {
      // 上界不包含自身，因此最大设备号还需加一。
      crush->max_devices = name_map.rbegin()->first + 1;
    }
    // 在图交给查询路径前补建尚未就绪的反查表。
    build_rmaps();
  }
  // 直接更改已有桶的算法标记，此接口不会转换算法专用的存储布局。
  int bucket_set_alg(int id, int alg);

  // 已绑定不同类别时返回 −EBUSY，同类不变返回 0，新绑定并重建成功返回 1。
  int update_device_class(int id, const std::string& class_name,
			  const std::string& name, std::ostream *ss);
  // 解除设备绑定后重建影子根，未绑定时直接成功，重建错误向上传递。
  int remove_device_class(CephContext *cct, int id, std::ostream *ss);
  // 按类递归复制拓扑，只收录匹配的设备，并利用旧映射复用影子桶编号。
  int device_class_clone(
    int original, int device_class,
    const std::map<int32_t, std::map<int32_t, int32_t>>& old_class_bucket,
    const std::set<int32_t>& used_ids,
    int *clone,
    std::map<int, std::map<int,std::vector<int>>> *cmap_item_weight);
  // 检查是否有规则 TAKE 该类的影子桶，可向输出流列出引用者。
  bool class_is_in_use(int class_id, std::ostream *ss = nullptr);
  // 更换类别名称时同步修改影子桶的名称后缀，设备仍通过原编号关联。
  int rename_class(const std::string& srcname, const std::string& dstname);
  // 根据普通树和现有类别生成影子树，旧桶号映射供克隆时参考。
  int populate_classes(
    const std::map<int32_t, std::map<int32_t, int32_t>>& old_class_bucket);
  // 汇集在 TAKE 中明确限定该设备类别的规则，类别不存在时返回 −ENOENT。
  int get_rules_by_class(const std::string &class_name, std::set<int> *rules);
  // 按 TAKE 下可达的叶子筛选可能选到此设备的规则，不执行具体 PG 的放置。
  int get_rules_by_osd(int osd, std::set<int> *rules);
  // 既没有设备绑定也没有规则引用时才允许回收类别。
  bool _class_is_dead(int class_id);
  // 清理不再使用的类别名称，同时删除对应的反向索引。
  void cleanup_dead_classes();
  // 保留旧编号对应关系，清理失效类别并裁剪旧影子树后重新生成。
  int rebuild_roots_with_classes(CephContext *cct);
  /* remove unused roots generated for class devices */
  // 在重新按类填充拓扑前移除旧的影子根。
  int trim_roots_with_class(CephContext *cct);

  // 按给定的根和桶分类关系重组既有层级，使规则能按设备类别引用子树。
  int reclassify(
    CephContext *cct,
    std::ostream& out,
    const std::map<std::string,std::string>& classify_root,
    const std::map<std::string,std::pair<std::string,std::string>>& classify_bucket
    );

  // 遍历命名子树，为其叶设备统一登记类别编号。
  int set_subtree_class(const std::string& name, const std::string& class_name);

  void start_choose_profile() {
    free(crush->choose_tries);
    /*
     * the original choose_total_tries value was off by one (it
     * counted "retries" and not "tries").  add one to alloc.
     */
    crush->choose_tries = (__u32 *)calloc(sizeof(*crush->choose_tries),
					  (crush->choose_total_tries + 1));
    memset(crush->choose_tries, 0,
	   sizeof(*crush->choose_tries) * (crush->choose_total_tries + 1));
  }
  void stop_choose_profile() {
    free(crush->choose_tries);
    crush->choose_tries = 0;
  }

  int get_choose_profile(__u32 **vec) {
    if (crush->choose_tries) {
      *vec = crush->choose_tries;
      return crush->choose_total_tries;
    }
    return 0;
  }


  // 直接写入设备编号上界，后续 finalize 会依据桶和名称表重新计算。
  void set_max_devices(int m) {
    crush->max_devices = m;
  }

  /**
   * Return the lowest numbered rule of type `type`
   *
   * @returns a rule ID, or -1 if no matching rules found.
   */
  // 按规则类型精确匹配最小编号，不扩展为同一池可用的其他规则类型。
  int find_first_rule(int type) const {
    // 由低到高遍历槽位，跳过已删除规则形成的空洞。
    for (size_t i = 0; i < crush->max_rules; ++i) {
      if (crush->rules[i]
          && crush->rules[i]->type == type) {
	return i;
      }
    }
    // 无匹配规则时用 −1 通知默认规则选择路径。
    return -1;
  }

  // 仅判断指定索引是否存在，不把默认参数算作池专用参数。
  bool have_choose_args(int64_t choose_args_index) const {
    return choose_args.count(choose_args_index);
  }

  // 映射时先查池专用参数，再查默认参数，返回结构中的数组仍归当前对象所有。
  crush_choose_arg_map choose_args_get_with_fallback(
    int64_t choose_args_index) const {
    auto i = choose_args.find(choose_args_index);
    // 仅整个索引缺失才回退，不按桶逐项合并两套参数。
    if (i == choose_args.end()) {
      i = choose_args.find(DEFAULT_CHOOSE_ARGS);
    }
    // 两级都缺失时传空数组，让映射器使用桶自身的编号和权重。
    if (i == choose_args.end()) {
      crush_choose_arg_map arg_map;
      arg_map.args = NULL;
      arg_map.size = 0;
      return arg_map;
    } else {
      // 按值复制的是数组指针和长度，不能独立释放返回值中的数组。
      return i->second;
    }
  }
  // 精确查询供管理路径区分缺失与默认回退，未命中返回空结构。
  crush_choose_arg_map choose_args_get(int64_t choose_args_index) const {
    auto i = choose_args.find(choose_args_index);
    if (i == choose_args.end()) {
      crush_choose_arg_map arg_map;
      arg_map.args = NULL;
      arg_map.size = 0;
      return arg_map;
    } else {
      // 命中时借用对应数组，删除该索引后借用指针失效。
      return i->second;
    }
  }

  // 按分配层级释放一整份参数，调用方还需移除持有这些指针的表项。
  void destroy_choose_args(crush_choose_arg_map arg_map) {
    // 槽数与桶数组对齐，空槽也有清零的参数结构。
    for (__u32 i = 0; i < arg_map.size; i++) {
      crush_choose_arg *arg = &arg_map.args[i];
      // 每个输出位置各自持有一份按子项排列的权重数组。
      for (__u32 j = 0; j < arg->weight_set_positions; j++) {
	crush_weight_set *weight_set = &arg->weight_set[j];
	free(weight_set->weights);
      }
      // 释放所有内层数组后才能释放位置表本身。
      if (arg->weight_set)
	free(arg->weight_set);
      // 替代编号是独立的可选数组，不随权重表释放。
      if (arg->ids)
	free(arg->ids);
    }
    // 最后回收包含全部桶参数的外层数组。
    free(arg_map.args);
  }

  // 为指定池或默认键建立位置权重，初值复制自当前 straw2 桶。
  bool create_choose_args(int64_t id, int positions) {
    // 已有配置不能被重复创建覆盖，以免丢失单独调过的权重。
    if (choose_args.count(id))
      return false;
    // 至少需要一个输出位置，零值触发断言。
    ceph_assert(positions);
    auto &cmap = choose_args[id];
    // 按最大桶槽数分配并清零，保留空洞以便按 −1−桶号直接索引。
    cmap.args = static_cast<crush_choose_arg*>(calloc(sizeof(crush_choose_arg),
					  crush->max_buckets));
    cmap.size = crush->max_buckets;
    // 逐槽检查实际算法，决定是否需要为该桶分配位置表。
    for (int bidx=0; bidx < crush->max_buckets; ++bidx) {
      crush_bucket *b = crush->buckets[bidx];
      auto &carg = cmap.args[bidx];
      // 默认不替换参与哈希的编号，沿用原桶的子项编号。
      carg.ids = NULL;
      carg.ids_size = 0;
      // 仅存在的 straw2 桶有这里所需的逐项权重布局。
      if (b && b->alg == CRUSH_BUCKET_STRAW2) {
	crush_bucket_straw2 *sb = reinterpret_cast<crush_bucket_straw2*>(b);
        // 外层按输出位置分配，映射位置超出表长时映射器使用最后一组。
	carg.weight_set_positions = positions;
	carg.weight_set = static_cast<crush_weight_set*>(calloc(sizeof(crush_weight_set),
						    carg.weight_set_positions));
	// initialize with canonical weights
        // 各位置起初权重相同，但使用独立存储以便分别调整。
	for (int pos = 0; pos < positions; ++pos) {
          // 每个位置都按当前桶的直接子项数分配 32 位权重。
	  carg.weight_set[pos].size = b->size;
	  carg.weight_set[pos].weights = (__u32*)calloc(4, b->size);
          // 按原子项顺序复制，确保同一下标仍对应同一设备或子桶。
	  for (unsigned i = 0; i < b->size; ++i) {
	    carg.weight_set[pos].weights[i] = sb->item_weights[i];
	  }
	}
      } else {
        // 空槽及其他算法都保留无权重覆盖的表示。
	carg.weight_set = NULL;
	carg.weight_set_positions = 0;
      }
    }
    return true;
  }

  // 删除一份参数，索引不存在时不做任何修改。
  void rm_choose_args(int64_t id) {
    auto p = choose_args.find(id);
    if (p != choose_args.end()) {
      // 先借表项中的指针释放内存，再擦除索引，避免遗留悬空记录。
      destroy_choose_args(p->second);
      choose_args.erase(p);
    }
  }

  // 重建和析构共用此入口，逐份回收裸指针后再清空容器。
  void choose_args_clear() {
    for (auto w : choose_args)
      destroy_choose_args(w.second);
    choose_args.clear();
  }

  // remove choose_args for buckets that no longer exist, create them for new buckets
  // 按现有桶槽清理失效参数，解码旧图时也在此核对权重数组与桶大小。
  void update_choose_args(CephContext *cct);

  // adjust choose_args_map weight, preserving the hierarchical summation
  // property.  used by callers optimizing layouts by tweaking weights.
  // 在指定桶内按位置更新子项，并把各位置的新总和递归传给上层桶。
  int _choose_args_adjust_item_weight_in_bucket(
    CephContext *cct,
    crush_choose_arg_map cmap,
    int bucketid,
    int id,
    const std::vector<int>& weight,
    std::ostream *ss);
  // 遍历各桶累加修改数，没有任何修改时返回 −ENOENT。
  int choose_args_adjust_item_weight(
    CephContext *cct,
    crush_choose_arg_map cmap,
    int id, const std::vector<int>& weight,
    std::ostream *ss);
  // 将一组按输出位置排列的浮点权重转换成底层接受的定点向量。
  int choose_args_adjust_item_weightf(
    CephContext *cct,
    crush_choose_arg_map cmap,
    int id, const std::vector<double>& weightf,
    std::ostream *ss) {
    // 保持位置数和顺序，底层按位置表长度核对传入向量。
    std::vector<int> weight(weightf.size());
    for (unsigned i = 0; i < weightf.size(); ++i) {
      // 每项放大 65536 后截为整数，此路径没有调用标量权重的溢出检查。
      weight[i] = (int)(weightf[i] * (double)0x10000);
    }
    // 传入同一份参数数组，修改会反映在原图持有的权重集中。
    return choose_args_adjust_item_weight(cct, cmap, id, weight, ss);
  }

  // 新桶需要沿用同一索引下其他桶的位置数。
  int get_choose_args_positions(crush_choose_arg_map cmap) {
    // infer positions from other buckets
    // 跳过没有权重集的槽，以第一份非空位置表为准。
    for (unsigned j = 0; j < cmap.size; ++j) {
      if (cmap.args[j].weight_set_positions) {
	return cmap.args[j].weight_set_positions;
      }
    }
    // 整份参数都没有样本时按一个位置初始化。
    return 1;
  }

  // OSDMap 用池规则和放置种子同步计算原始候选，upmap 和临时映射由调用方另行处理。
  template<typename WeightVector>
  void do_rule(int rule, int x, std::vector<int>& out, int maxout,
	       const WeightVector& weight,
	       uint64_t choose_args_index) const {
    // 按池大小预留最大输出槽数，独立选择可能把未填满的槽标为 CRUSH_ITEM_NONE。
    std::vector<int> rawout(maxout);
    // 按当前图和输出上限计算字节数，每次调用独占工作区，避免共享桶排列状态。
    std::vector<char> work(crush_work_size(crush, maxout));
    // 将连续内存划分为各桶的工作区，初始化后映射器才能读写排列缓存。
    crush_init_workspace(crush, std::data(work));
    // OSDMap 传池号选择覆盖权重，缺少池配置时再试默认键。
    crush_choose_arg_map arg_map = choose_args_get_with_fallback(
      choose_args_index);
    // 规则槽须已存在，映射器按规则类型分派普通选择或 MSR，x 对应池计算的 pps。
    // 设备权重按 OSD 编号索引，越界或为零会被排除，达到 65536 则通过权重检查。
    int numrep = crush_do_rule(crush, rule, x, std::data(rawout), maxout,
			       std::data(weight), std::size(weight),
			       std::data(work), arg_map.args);
    // 防止负返回值转成无符号长度，此封装以空结果表示该情形。
    if (numrep < 0)
      numrep = 0;
    // 以实际返回槽数覆盖旧结果，零个槽时也会清空原向量。
    out.resize(numrep);
    // 保留原始顺序和空缺，纠删码分片位置不能在这里压紧。
    for (int i=0; i<numrep; i++)
      out[i] = rawout[i];
  }

  // 按层级和分支数寻找替换候选，迭代器记录已消费的原位置，used 跟踪已用节点。
  int _choose_type_stack(
    CephContext *cct,
    const std::vector<std::pair<int,int>>& stack,
    const std::set<int>& overfull,
    const std::vector<int>& underfull,
    const std::vector<int>& more_underfull,
    const std::vector<int>& orig,
    std::vector<int>::const_iterator& i,
    std::set<int>& used,
    std::vector<int> *pw,
    int root_bucket,
    int rule) const;

  // 按规则约束尝试将过满设备换成较空设备，输出候选列表，是否应用由调用者决定。
  int try_remap_rule(
    CephContext *cct,
    int rule,
    int maxout,
    const std::set<int>& overfull,
    const std::vector<int>& underfull,
    const std::vector<int>& more_underfull,
    const std::vector<int>& orig,
    std::vector<int> *out) const;

  // 按接收端特性编码图，旧格式缺少选择参数支持时只能折入兼容的默认权重。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 解码先恢复旧版缺省值，再按编码内容覆盖，成功时校正选择参数并完成建图。
  void decode(ceph::buffer::list::const_iterator &blp);
  // OSDMap 在应用含新图的增量时另行维护 crush_version，解码桶不会递增版本。
  // 先读算法号决定桶的具体布局，空槽和各算法的专用字段分别解码。
  void decode_crush_bucket(crush_bucket** bptr,
			   ceph::buffer::list::const_iterator &blp);
  void dump(ceph::Formatter *f) const;
  void dump_rules(ceph::Formatter *f) const;
  void dump_rule(int rule, ceph::Formatter *f) const;
  void dump_tunables(ceph::Formatter *f) const;
  void dump_choose_args(ceph::Formatter *f) const;
  void list_rules(ceph::Formatter *f) const;
  void list_rules(std::ostream *ss) const;
  void dump_tree(std::ostream *out,
                 ceph::Formatter *f,
		 const CrushTreeDumper::name_map_t& ws,
                 bool show_shadow = false) const;
  void dump_tree(std::ostream *out, ceph::Formatter *f) {
    dump_tree(out, f, CrushTreeDumper::name_map_t());
  }
  void dump_tree(ceph::Formatter *f,
		 const CrushTreeDumper::name_map_t& ws) const;
  static std::list<CrushWrapper> generate_test_instances();

  // 配置为负时选编号最小的普通复制规则，显式指定的规则不存在时返回 −1。
  int get_osd_pool_default_crush_replicated_rule(CephContext *cct);

  // 普通名称非空且只含 ASCII 字母、数字、短横线、下划线或点，波浪号留给影子桶。
  static bool is_valid_crush_name(const std::string& s);
  // 逐对检查位置的层级名和桶名是否合法，不在这里证明对应层级真实存在。
  static bool is_valid_crush_loc(CephContext *cct,
				 const std::map<std::string,std::string>& loc);
};
WRITE_CLASS_ENCODER_FEATURES(CrushWrapper)

#endif
