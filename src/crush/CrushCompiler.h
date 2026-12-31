// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CRUSH_COMPILER_H
#define CEPH_CRUSH_COMPILER_H

#include "crush/CrushWrapper.h"
#include "crush/grammar.h"

#include <map>
#include <iostream>

// 在文本与调用方提供的 CRUSH 映射之间转换，编译期间保留符号表。
class CrushCompiler {
  // 编译直接修改这份映射，反编译从中读取桶、规则与选择参数。
  CrushWrapper& crush;
  // 借用调用方的错误流，和反编译文本的目标流分离。
  std::ostream& err;
  // 控制解析跟踪的详细程度，零值关闭可选跟踪。
  int verbose;
  // 保留不安全参数开关，当前解析路径未启用对应限制。
  bool unsafe_tunables;

  // decompile
  // 用遍历状态区分共享子桶与递归路径上的环。
  enum dcb_state_t {
    // 当前桶尚未输出，沿子边再次遇到它意味着存在环。
    DCB_STATE_IN_PROGRESS = 0,
    // 已完成此桶的遍历，其他父桶可直接引用。
    DCB_STATE_DONE
  };

  // 输出一个选择位置上按桶内槽位排列的权重。
  int decompile_weight_set_weights(crush_weight_set weight_set,
				   std::ostream &out);
  // 按选择位置依次输出各行权重，行数由 size 指定。
  int decompile_weight_set(crush_weight_set *weight_set,
			   __u32 size,
			   std::ostream &out);
  // 为一个负桶号输出存在的权重集和替代编号。
  int decompile_choose_arg(crush_choose_arg *arg,
			   int bucket_id,
			   std::ostream &out);
  // 保留桶内顺序输出参与哈希的编号列表。
  int decompile_ids(int *ids,
		    __u32 size,
		    std::ostream &out);
  // 遍历一组选择参数，只输出有覆盖值的桶。
  int decompile_choose_arg_map(crush_choose_arg_map arg_map,
			       std::ostream &out);
  // 将参数组索引和对应的桶数组写入同一个文本块。
  int decompile_choose_args(const std::pair<const long unsigned int, crush_choose_arg_map> &i,
			    std::ostream &out);
  // 在子桶已处理后写当前桶的定义及设备类编号。
  int decompile_bucket_impl(int i, std::ostream &out);
  // 跨根共享访问状态，先写依赖并向上传播环检测错误。
  int decompile_bucket(int cur,
		       std::map<int, dcb_state_t>& dcb_states,
		       std::ostream &out);

  // compile
  // 语法解析器使用合并后输入串中的字符指针。
  typedef char const*         iterator_t;
  // 将字符范围和语法规则编号绑定到匹配树。
  typedef boost::spirit::tree_match<iterator_t> parse_tree_match_t;
  // 用树迭代器在同级声明间移动并访问子节点。
  typedef parse_tree_match_t::tree_iterator iter_t;
  // 从单个匹配节点提取名称或数值。
  typedef parse_tree_match_t::node_t node_t;

  // 设备与桶共享名称空间，供成员引用和规则起点查找。
  std::map<std::string, int> item_id;
  // 按编号登记名称，空名称也能为尚未解析的桶预留编号。
  std::map<int, std::string> id_item;
  // 缓存子桶总权重，父桶省略权重时继承该定点值。
  std::map<int, unsigned> item_weight;
  // 从层级名解析桶定义和选择步骤使用的类型编号。
  std::map<std::string, int> type_id;
  // 记录已命名的规则以检查重名，匿名规则只按编号检查。
  std::map<std::string, int> rule_id;
  // 保存文本指定的影子桶编号，供构造设备类子树时复用。
  std::map<int32_t, std::map<int32_t, int32_t> > class_bucket; // bucket id -> class id -> shadow bucket id

  // 取出节点匹配的文本并去掉首尾空白。
  std::string string_node(node_t &node);
  // 按十进制读取编号、数量或参数值。
  int int_node(node_t &node); 
  // 读取十进制权重，定点换算由写入方完成。
  float float_node(node_t &node);

  // 将已识别的全图参数覆盖到初始配置上。
  int parse_tunable(iter_t const& i);
  // 登记设备名称及可选的设备类。
  int parse_device(iter_t const& i);
  // 同步建立层级名到编号及编号到名称的对应关系。
  int parse_bucket_type(iter_t const& i);
  // 解析成员位置与权重后把桶加入目标映射。
  int parse_bucket(iter_t const& i);
  // 将规则中的具名引用解析成编号并按顺序写入步骤。
  int parse_rule(iter_t const& i);
  // 每行权重数量必须与目标桶的成员数一致。
  int parse_weight_set_weights(iter_t const& i, int bucket_id, crush_weight_set *weight_set);
  // 为各选择位置分别分配并填充权重行。
  int parse_weight_set(iter_t const& i, int bucket_id, crush_choose_arg *arg);
  // 按桶内成员数校验并保存替代哈希编号。
  int parse_choose_arg_ids(iter_t const& i, int bucket_id, crush_choose_arg *args);
  // 将单个桶的覆盖值写入对应数组槽位。
  int parse_choose_arg(iter_t const& i, crush_choose_arg *args);
  // 一组参数全部解析成功才交给映射持有。
  int parse_choose_args(iter_t const& i);
  // 预留显式编号，避免自动分配占用后文指定的编号。
  void find_used_bucket_ids(iter_t const& i);
  // 按语法树顺序登记各项，成功后补齐映射的派生信息。
  int parse_crush(iter_t const& i);  
  void dump(iter_t const& i, int ind=1);
  // 合并行内多余空白，为拼接多行文本准备词间分隔。
  std::string consolidate_whitespace(std::string in);
  // 尝试将后置的子桶声明交换到引用它的父桶之前。
  int adjust_bucket_item_place(iter_t const &i);

public:
  // 映射和错误流均由调用者持有，需覆盖本次转换的生命周期。
  CrushCompiler(CrushWrapper& c, std::ostream& eo, int verbosity=0)
    : crush(c), err(eo), verbose(verbosity),
      unsafe_tunables(false) {}
  // 析构仅释放编译器自身状态，目标映射仍归调用方。
  ~CrushCompiler() {}

  // 只记录调用者的选择，当前没有据此拒绝参数的执行分支。
  void enable_unsafe_tunables() {
    unsafe_tunables = true;
  }

  // 向流逐段写入文本，遇到错误时已输出的前缀仍在。
  int decompile(std::ostream& out);
  // 文件名仅用于定位错误，失败时不回滚已写入映射的声明。
  int compile(std::istream& in, const char *infn=0);
};

#endif
