// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <list>
#include <map>
#include <string>
#include <iostream>
#include <boost/algorithm/string.hpp>

#include "common/ceph_json.h"
#include "common/strtol.h"
#include "rgw_common.h"
#include "rgw_es_query.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 从链表头取走栈顶运算符，返回值用于检测括号归约时的栈下溢。
bool pop_front(list<string>& l, string *s)
{
  // 空栈时没有可配对的标记，保持输出不变。
  if (l.empty()) {
    return false;
  }
  // 先复制再删除，保留弹出项供优先级比较。
  *s = l.front();
  l.pop_front();
  return true;
}

// 数值越大结合越紧，比较先于与运算，与又先于或。
map<string, int> operator_map = {
  { "or",  1 },
  { "and", 2 },
  { "<",   3 },
  { "<=",  3 },
  { "==",  3 },
  { "!=",  3 },
  { ">=",  3 },
  { ">",   3 },
};

// 按完整词元查表，字段和值在这里也只按其文本区分。
bool is_operator(const string& s)
{
  return (operator_map.find(s) != operator_map.end());
}

// 取出运算符的优先级供归约循环比较。
int operand_value(const string& op)
{
  auto i = operator_map.find(op);
  // 左括号等未登记标记取零，阻止归约越过分组边界。
  if (i == operator_map.end()) {
    return 0;
  }

  return i->second;
}

// 差值非负表示栈顶应先于新运算符输出。
int check_precedence(const string& op1, const string& op2)
{
  return operand_value(op1) - operand_value(op2);
}

// 从左向右扫描并向结果头部插入，使父运算符位于两个子式之前。
static bool infix_to_prefix(list<string>& source, list<string> *out)
{
  // 栈头存放最先要归约的运算符，左括号分隔各层。
  list<string> operator_stack;
  // 每次头插都反转输出顺序，比较式最终排列为运算符、值、字段。
  list<string> operand_stack;

  // 人工包一层括号，让最后一轮也走右括号的清栈路径。
  operator_stack.push_front("(");
  source.push_back(")");

  // 逐词更新两个栈，末尾补入的右括号也参与扫描。
  for (string& entity : source) {
    // 新分组暂时隔开外层尚未输出的运算符。
    if (entity == "(") {
      operator_stack.push_front(entity);
    // 右括号触发本组归约，配对括号本身不进入结果。
    } else if (entity == ")") {
      string popped_operator;
      // 已无栈顶说明右括号耗尽了外层标记。
      if (!pop_front(operator_stack, &popped_operator)) {
        return false;
      }

      // 依次输出本层运算符，遇到左括号即停止。
      while (popped_operator != "(") {
        operand_stack.push_front(popped_operator);
        // 仍未找到左括号就耗尽栈，拒绝不配对的表达式。
        if (!pop_front(operator_stack, &popped_operator)) {
          return false;
        }
      }

    // 新运算符入栈前先处理优先级不低于它的旧项。
    } else if (is_operator(entity)) {
      string popped_operator;
      // 连人工左括号都不存在时无法继续比较。
      if (!pop_front(operator_stack, &popped_operator)) {
        return false;
      }

      // 先比较当前栈顶与新项，同级时先归约左侧。
      int precedence = check_precedence(popped_operator, entity);

      // 每弹出一个可归约项就重新检查下一层。
      while (precedence >= 0) {
        operand_stack.push_front(popped_operator);
        // 缺少阻断归约的分组边界时终止转换。
        if (!pop_front(operator_stack, &popped_operator)) {
          return false;
        }
        // 新栈顶仍需与同一个输入运算符比较。
        precedence = check_precedence(popped_operator, entity);
      }

      // 放回第一个较低优先级的标记，再让新项成为栈顶。
      operator_stack.push_front(popped_operator);
      operator_stack.push_front(entity);
    } else {
      // 普通词元直接头插，稍后由比较节点按逆序读取。
      operand_stack.push_front(entity);
    }

  }

  // 扫完仍有残留说明补入的右括号未能闭合全部分组。
  if (!operator_stack.empty()) {
    return false;
  }

  // 仅在所有分组闭合后交出转换结果。
  out->swap(operand_stack);
  return true;
}

// 查询树统一通过初始化接口构建，通过虚函数输出各自的查询子句。
class ESQueryNode {
protected:
  // 借用所属编译器的字段规则，子节点共享同一套配置。
  ESQueryCompiler *compiler;
public:
  // 创建节点时绑定本次编译上下文。
  ESQueryNode(ESQueryCompiler *_compiler) : compiler(_compiler) {}
  // 支持经基类指针释放不同类型的子树。
  virtual ~ESQueryNode() {}

  // 初始化成功后交出实际节点，自定义字段可能返回外包的嵌套节点。
  virtual bool init(ESQueryStack *s, ESQueryNode **pnode, string *perr) = 0;

  // 将当前子树写入调用者已打开的 JSON 对象。
  virtual void dump(Formatter *f) const = 0;
};

// 布尔节点借助同一个工厂递归构造子表达式。
static bool alloc_node(ESQueryCompiler *compiler, ESQueryStack *s, ESQueryNode **pnode, string *perr);

// 二元逻辑节点也用于把内部限制与用户查询合并。
class ESQueryNode_Bool : public ESQueryNode {
  // 保存小写连接词以选择必须满足或择一满足的子句。
  string op;
  // 按栈序先构造的子树，对用户表达式是右侧条件。
  ESQueryNode *first{nullptr};
  // 后构造的子树，追加内部限制时此处保留此前的整棵树。
  ESQueryNode *second{nullptr};
public:
  // 解析用户输入时先创建空节点，再从栈中补齐两个孩子。
  explicit ESQueryNode_Bool(ESQueryCompiler *compiler) : ESQueryNode(compiler) {}
  // 内部合并直接接管两棵已完成的子树，无需再次分词。
  ESQueryNode_Bool(ESQueryCompiler *compiler, const string& _op, ESQueryNode *_first, ESQueryNode *_second) :ESQueryNode(compiler), op(_op), first(_first), second(_second) {}
  // 取得连接词后递归消费两个完整子式。
  bool init(ESQueryStack *s, ESQueryNode **pnode, string *perr) override {
    bool valid = s->pop(&op);
    // 连接词缺失时无法构造布尔查询。
    if (!valid) {
      *perr = "incorrect expression";
      return false;
    }
    // 第一棵子树失败即停止，保留下层给出的具体原因。
    valid = alloc_node(compiler, s, &first, perr) &&
      alloc_node(compiler, s, &second, perr);
    // 任一子树缺失都不把当前节点交给父节点。
    if (!valid) {
      return false;
    }
    // 两个子式均有效后才公开当前节点。
    *pnode = this;
    return true;
  }
  // 工厂初始化失败时也可释放已经构造的那一侧。
  virtual ~ESQueryNode_Bool() {
    delete first;
    delete second;
  }

  // 用同一个布尔数组容纳两个子查询。
  void dump(Formatter *f) const override {
    f->open_object_section("bool");
    // 与条件写入 must，或条件写入 should。
    const char *section = (op == "and" ? "must" : "should");
    f->open_array_section(section);
    // 递归编码两个孩子，保留各自的分组边界。
    encode_json("entry", *first, f);
    encode_json("entry", *second, f);
    f->close_section();
    f->close_section();
  }

};

// 叶值在编译时解析，序列化时按对应的 JSON 类型写出。
class ESQueryNodeLeafVal {
public:
  // 具体值由派生类保存，构造时尚未读取文本。
  ESQueryNodeLeafVal() = default;
  // 比较节点通过基类指针销毁已分配的值。
  virtual ~ESQueryNodeLeafVal() {}

  // 解析失败时把可供请求回包使用的原因交给上层。
  virtual bool init(const string& str_val, string *perr) = 0;
  // 输出键可为索引字段名，也可为范围边界名。
  virtual void encode_json(const string& field, Formatter *f) const  = 0;
};

// 文本字段和未声明类型的自定义字段共用此实现。
class ESQueryNodeLeafVal_Str : public ESQueryNodeLeafVal {
  // 保存分词得到的值，不做数字推断。
  string val;
public:
  // 等待字段类型确定后再填入文本。
  ESQueryNodeLeafVal_Str() {}
  // 接受原始词元，无需额外的类型转换。
  bool init(const string& str_val, string *perr) override {
    val = str_val;
    return true;
  }
  // 将值编码成 JSON 字符串。
  void encode_json(const string& field, Formatter *f) const override {
    ::encode_json(field.c_str(), val.c_str(), f);
  }
};

// 整数字段在执行检索前完成十进制校验。
class ESQueryNodeLeafVal_Int : public ESQueryNodeLeafVal {
  // 保存有符号的比较值，零本身也是合法输入。
  int64_t val{0};
public:
  // 初始零值不能替代后续解析结果。
  ESQueryNodeLeafVal_Int() {}
  // 将严格转换的错误说明传回查询编译器。
  bool init(const string& str_val, string *perr) override {
    string err;
    // 固定十进制，避免按前导零推断进制。
    val = strict_strtoll(str_val.c_str(), 10, &err);
    // 根据错误串区分转换失败与合法的零。
    if (!err.empty()) {
      *perr = string("failed to parse integer: ") + err;
      return false;
    }
    return true;
  }
  // 输出数值以支持索引的数值范围比较。
  void encode_json(const string& field, Formatter *f) const override {
    ::encode_json(field.c_str(), val, f);
  }
};

// 日期字段先解析成时间点，避免直接沿用输入的日期写法。
class ESQueryNodeLeafVal_Date : public ESQueryNodeLeafVal {
  // 保存解析后的实时时钟时间点。
  ceph::real_time val;
public:
  // 创建日期容器，使用前须经时间解析。
  ESQueryNodeLeafVal_Date() {}
  // 使用 RGW 的时间解析规则校验查询值。
  bool init(const string& str_val, string *perr) override {
    // 负返回值表示日期无效，错误中保留原始输入。
    if (parse_time(str_val.c_str(), &val) < 0) {
      *perr = string("failed to parse date: ") + str_val;
      return false;
    }
    return true;
  }
  // 输出前将时间点统一转成 ISO 8601 字符串。
  void encode_json(const string& field, Formatter *f) const override {
    string s;
    // 先完成日期格式转换，再按目标字段名编码。
    rgw_to_iso8601(val, &s);
    ::encode_json(field.c_str(), s, f);
  }
};

// 比较节点统一处理字段规则、值转换和自定义元数据包装。
class ESQueryNode_Op : public ESQueryNode {
protected:
  // 预置的运算符用于区分直接构造和从栈读取的条件。
  string op;
  // 字段依次经过别名解析，必要时替换为嵌套值路径。
  string field;
  // 保存待按字段类型解析的比较文本。
  string str_val;
  // 独占转换后的叶值，初始化中途失败也由析构函数释放。
  ESQueryNodeLeafVal *val{nullptr};
  // 查表前类型未知，决定叶值解析器和嵌套路径。
  ESEntityTypeMap::EntityType entity_type{ESEntityTypeMap::ES_ENTITY_NONE};
  // 默认执行用户字段限制，仅注入条件显式放开。
  bool allow_restricted{false};

  // 依据字段声明选择解析器，禁止按值的外观猜测类型。
  bool val_from_str(string *perr) {
    switch (entity_type) {
      // 日期需要先通过时间格式检查。
      case ESEntityTypeMap::ES_ENTITY_DATE:
        val = new ESQueryNodeLeafVal_Date;
        break;
      // 整数转换失败时不能降级为文本比较。
      case ESEntityTypeMap::ES_ENTITY_INT:
        val = new ESQueryNodeLeafVal_Int;
        break;
      // 字符串和未声明类型共用文本编码。
      default:
        val = new ESQueryNodeLeafVal_Str;
    }
    // 将转换错误原样交给构树路径。
    return val->init(str_val, perr);
  }
  // 先确定实际索引位置和类型，再校验比较值。
  bool do_init(ESQueryNode **pnode, string *perr) {
    // 先展开别名，使限制检查针对最终的通用字段名。
    field = compiler->unalias_field(field);
    ESQueryNode *effective_node;
    // 未知或受限的通用字段在分配叶值前失败。
    if (!handle_nested(&effective_node, perr)) {
      return false;
    }
    // 值无效时不会交出此前选定的节点。
    if (!val_from_str(perr)) {
      return false;
    }
    // 父节点只接收完成类型校验的比较或其嵌套包装。
    *pnode = effective_node;
    return true;
  }

public:
  // 新比较节点默认按用户查询的字段规则初始化。
  ESQueryNode_Op(ESQueryCompiler *compiler) : ESQueryNode(compiler) {}
  // 释放本节点拥有的类型化值。
  ~ESQueryNode_Op() {
    delete val;
  }
  // 按头插结果的顺序读取一次完整比较。
  virtual bool init(ESQueryStack *s, ESQueryNode **pnode, string *perr) override {
    // 先值后字段，任一缺失就停止消费。
    bool valid = s->pop(&op) &&
      s->pop(&str_val) &&
      s->pop(&field);
    // 词元不足时不再继续查表。
    if (!valid) {
      *perr = "invalid expression";
      return false;
    }
    // 与直接构造的内部条件共用字段和值校验。
    return do_init(pnode, perr);
  }
  // 选择普通索引路径或构造带名称约束的嵌套查询。
  bool handle_nested(ESQueryNode **pnode, string *perr);

  // 只放宽受限集合检查，仍要求通用字段存在于类型表。
  void set_allow_restricted(bool allow) {
    allow_restricted = allow;
  }

  // 具体比较符决定使用精确、排除或范围查询。
  virtual void dump(Formatter *f) const override = 0;
};

// 等值比较既可来自用户输入，也可由请求处理器追加。
class ESQueryNode_Op_Equal : public ESQueryNode_Op {
public:
  // 未预置字段时由初始化步骤读取栈。
  explicit ESQueryNode_Op_Equal(ESQueryCompiler *compiler) : ESQueryNode_Op(compiler) {}
  // 直接保存调用方给出的等值对，允许初始化时不提供栈。
  ESQueryNode_Op_Equal(ESQueryCompiler *compiler, const string& f, const string& v) : ESQueryNode_Op(compiler) {
    op = "==";
    field = f;
    str_val = v;
  }

  // 根据是否预置比较符选择输入来源。
  bool init(ESQueryStack *s, ESQueryNode **pnode, string *perr) override {
    // 空运算符表示还需从用户表达式取出三个词元。
    if (op.empty()) {
      return ESQueryNode_Op::init(s, pnode, perr);
    }
    // 已有等值对只需应用字段规则和类型转换。
    return do_init(pnode, perr);
  }

  // 在 term 子句中写入字段与类型化值。
  virtual void dump(Formatter *f) const override {
    f->open_object_section("term");
    // 由叶值决定输出文本还是数字。
    val->encode_json(field, f);
    f->close_section();
  }
};

// 用布尔排除子句表达不等比较。
class ESQueryNode_Op_NotEqual : public ESQueryNode_Op {
public:
  // 普通解析路径在初始化时读取字段和值。
  explicit ESQueryNode_Op_NotEqual(ESQueryCompiler *compiler) : ESQueryNode_Op(compiler) {}
  // 也可用现成字段和值构造排除条件。
  ESQueryNode_Op_NotEqual(ESQueryCompiler *compiler, const string& f, const string& v) : ESQueryNode_Op(compiler) {
    op = "!=";
    field = f;
    str_val = v;
  }

  // 预置条件和栈上条件共用比较节点的校验。
  bool init(ESQueryStack *s, ESQueryNode **pnode, string *perr) override {
    // 尚未指定运算符才消费表达式栈。
    if (op.empty()) {
      return ESQueryNode_Op::init(s, pnode, perr);
    }
    // 直接构造的条件保留已有字段和值。
    return do_init(pnode, perr);
  }

  // 在 must_not 内嵌入一个精确匹配条件。
  virtual void dump(Formatter *f) const override {
    f->open_object_section("bool");
    f->open_object_section("must_not");
    f->open_object_section("term");
    // 被排除的值沿用等值比较的类型编码。
    val->encode_json(field, f);
    f->close_section();
    f->close_section();
    f->close_section();
  }
};

// 范围比较以边界名称区分上下限和是否包含端点。
class ESQueryNode_Op_Range : public ESQueryNode_Op {
  // 保存映射后的 lt、lte、gt 或 gte。
  string range_str;
public:
  // 工厂先选好边界，字段和值仍从栈中读取。
  ESQueryNode_Op_Range(ESQueryCompiler *compiler, const string& rs) : ESQueryNode_Op(compiler), range_str(rs) {}

  // 先按字段分组，再把边界名作为值的键。
  virtual void dump(Formatter *f) const override {
    f->open_object_section("range");
    f->open_object_section(field.c_str());
    // 写入经过类型校验的边界值。
    val->encode_json(range_str, f);
    f->close_section();
    f->close_section();
  }
};

// 以统一接口暴露不同元数据类型对应的值路径。
class ESQueryNode_Op_Nested_Parent : public ESQueryNode_Op {
public:
  // 包装节点与内部比较共用同一编译器。
  ESQueryNode_Op_Nested_Parent(ESQueryCompiler *compiler) : ESQueryNode_Op(compiler) {}

  // 返回内层比较应使用的完整索引字段名。
  virtual string get_custom_leaf_field_name() = 0;
};

// 按值类型选择嵌套集合，要求名称和值匹配同一个元数据条目。
template <class T>
class ESQueryNode_Op_Nested : public ESQueryNode_Op_Nested_Parent {
  // 保存去掉请求头前缀后的元数据名称。
  string name;
  // 接管原比较节点，由它输出对值的约束。
  ESQueryNode *next;
public:
  // 保留元数据名称，以便原节点改写字段路径后仍能限定名称。
  ESQueryNode_Op_Nested(ESQueryCompiler *compiler, const string& _name, ESQueryNode *_next) : ESQueryNode_Op_Nested_Parent(compiler),
                                                                                              name(_name), next(_next) {}
  // 释放包装时一并销毁内层比较及其叶值。
  ~ESQueryNode_Op_Nested() {
    delete next;
  }

  // 在同一个 nested 查询中组合名称匹配和值比较。
  virtual void dump(Formatter *f) const override {
    f->open_object_section("nested");
    // 构造与索引类型对应的集合路径。
    string s = string("meta.custom-") + type_str();
    // 指定嵌套查询的搜索范围。
    encode_json("path", s.c_str(), f);
    f->open_object_section("query");
    f->open_object_section("bool");
    // 两个条件都必须在当前嵌套条目内成立。
    f->open_array_section("must");
    f->open_object_section("entry");
    f->open_object_section("match");
    // 名称条件作用于该类型集合的 name 字段。
    string n = s + ".name";
    encode_json(n.c_str(), name.c_str(), f);
    f->close_section();
    f->close_section();
    // 第二个条件使用改写后的 value 路径。
    encode_json("entry", *next, f);
    f->close_section();
    f->close_section();
    f->close_section();
    f->close_section();
  }

  // 各模板特化提供与索引约定一致的类型后缀。
  string type_str() const;
  // 让值字段与上面的名称字段共享同一条路径前缀。
  string get_custom_leaf_field_name() override {
    return string("meta.custom-") + type_str() + ".value";
  }
};

// 文本元数据存放在字符串集合中。
template<>
string ESQueryNode_Op_Nested<string>::type_str() const {
  return "string";
}

// 整数元数据使用整数集合的路径后缀。
template<>
string ESQueryNode_Op_Nested<int64_t>::type_str() const {
  return "int";
}

// 时间点对应日期集合。
template<>
string ESQueryNode_Op_Nested<ceph::real_time>::type_str() const {
  return "date";
}

// 以请求配置的前缀区分普通索引字段与自定义元数据。
bool ESQueryNode_Op::handle_nested(ESQueryNode **pnode, string *perr)
{
  // 保留一份名称供包装节点使用，原字段后续可能被改写。
  string field_name = field;
  const string& custom_prefix = compiler->get_custom_prefix();
  // 无自定义前缀的字段必须通过通用类型表检查。
  if (!boost::algorithm::starts_with(field_name, custom_prefix)) {
    // 通用比较直接作为父节点的孩子。
    *pnode = this;
    auto m = compiler->get_generic_type_map();
    // 只有提供通用表才能判断字段是否受支持。
    if (m) {
      // 即使允许访问受限字段也必须先命中类型表。
      bool found = m->find(field_name, &entity_type) &&
        (allow_restricted || !compiler->is_restricted(field_name));
      // 未登记和禁止用户指定两种情况共用字段错误。
      if (!found) {
        *perr = string("unexpected generic field '") + field_name + "'";
      }
      return found;
    }
    // 缺少整张表时单独说明无法解析通用字段。
    *perr = "query parser does not support generic types";
    return false;
  }

  // 去掉前缀后才与桶元数据配置中的键一致。
  field_name = field_name.substr(custom_prefix.size());
  auto m = compiler->get_custom_type_map();
  // 未提供映射或查找未命中时保留未知类型，随后按字符串处理。
  if (m) {
    m->find(field_name, &entity_type);
    /* ignoring returned bool, for now just treat it as string */
  }

  ESQueryNode_Op_Nested_Parent *new_node;
  // 按元数据类型把当前比较挂入相应的嵌套集合。
  switch (entity_type) {
    // 整数集合配合数值叶节点。
    case ESEntityTypeMap::ES_ENTITY_INT:
      new_node = new ESQueryNode_Op_Nested<int64_t>(compiler, field_name, this);
      break;
    // 日期集合配合规范化时间字符串。
    case ESEntityTypeMap::ES_ENTITY_DATE:
      new_node = new ESQueryNode_Op_Nested<ceph::real_time>(compiler, field_name, this);
      break;
    // 未知自定义字段与显式文本字段共用字符串集合。
    default:
      new_node = new ESQueryNode_Op_Nested<string>(compiler, field_name, this);
  }
    
  // 原比较只负责值，名称由外层包装负责。
  field = new_node->get_custom_leaf_field_name();
  // 将包装后的根交回初始化流程。
  *pnode = new_node;

  return true;
}

// 只有这两个连接词需要递归构造两个子式。
static bool is_bool_op(const string& str)
{
  return (str == "or" || str == "and");
}

// 预读运算符选择节点，实际消费留给相应的初始化函数。
static bool alloc_node(ESQueryCompiler *compiler, ESQueryStack *s, ESQueryNode **pnode, string *perr)
{
  string op;
  // 预读不移动游标，确保初始化仍能取到运算符。
  bool valid = s->peek(&op);
  // 空查询或缺少子表达式都会在此失败。
  if (!valid) {
    *perr = "incorrect expression";
    return false;
  }

  ESQueryNode *node;

  // 逻辑连接词创建可继续递归的节点。
  if (is_bool_op(op)) {
    node = new ESQueryNode_Bool(compiler);
  // 精确匹配和排除匹配各有独立的输出结构。
  } else if (op == "==") {
    node = new ESQueryNode_Op_Equal(compiler);
  // 不等比较需要在精确匹配外增加否定。
  } else if (op == "!=") {
    node = new ESQueryNode_Op_NotEqual(compiler);
  } else {
    // 将其余合法比较符映射成保留端点语义的范围键。
    static map<string, string> range_op_map = {
      { "<", "lt"},
      { "<=", "lte"},
      { ">=", "gte"},
      { ">", "gt"},
    };

    auto iter = range_op_map.find(op);
    // 未识别的栈顶不能充当子表达式的根。
    if (iter == range_op_map.end()) {
      *perr = string("invalid operator: ") + op;
      return false;
    }

    // 保存映射结果，稍后按字段类型解析边界。
    node = new ESQueryNode_Op_Range(compiler, iter->second);
  }

  // 初始化可能交出包装节点，失败时这里只删除最初分配的节点。
  if (!node->init(s, pnode, perr)) {
    delete node;
    return false;
  }
  return true;
}


// 排除括号、比较符及列出的分隔符后才接受其余 ASCII 字节。
bool is_key_char(char c)
{
  switch (c) {
    case '(':
    case ')':
    case '<':
    case '>':
    case '!':
    case '@':
    case ',':
    case ';':
    case ':':
    case '\\':
    case '"':
    case '/':
    case '[':
    case ']':
    case '?':
    case '=':
    case '{':
    case '}':
    case ' ':
    case '\t':
      return false;
  };
  // 字段名限制为 ASCII，值的扫描规则另行定义。
  return (isascii(c) > 0);
}

// 连续读取可能构成比较符的字符，完整组合仍须查运算符表。
static bool is_op_char(char c)
{
  switch (c) {
    case '!':
    case '<':
    case '=':
    case '>':
      return true;
  };
  return false;
}

// 值从首个非空白字节读到空白、右括号或输入末尾。
static bool is_val_char(char c)
{
  // 空白结束当前值，不支持用引号跨越空白。
  if (isspace(c)) {
    return false;
  }
  // 留下右括号给分组解析步骤消费。
  return (c != ')');
}

// 在检查字节前先确认未到末尾，原地推进调用者的偏移。
void ESInfixQueryParser::skip_whitespace(const char *str, int size, int& pos) {
  while (pos < size && isspace(str[pos])) {
    ++pos;
  }
}

// 使用当前位置的字符规则提取最长连续词元。
bool ESInfixQueryParser::get_next_token(bool (*filter)(char)) {
  // 跳过词元之间的空白后再记录起点。
  skip_whitespace(str, size, pos);
  int token_start = pos;
  // 不消费首个不满足规则的字符，交给下一步识别。
  while (pos < size && filter(str[pos])) {
    ++pos;
  }
  // 空匹配不能充当字段、比较符或值。
  if (pos == token_start) {
    return false;
  }
  // 按字节区间复制词元，保持中缀顺序。
  string token = string(str + token_start, pos - token_start);
  args.push_back(token);
  return true;
}

// 按固定顺序尝试读取一组比较所需的三个部分。
bool ESInfixQueryParser::parse_condition() {
  /*
   * condition: <key> <operator> <val>
   *
   * whereas key: needs to conform to http header field restrictions
   *         operator: one of the following: < <= == != >= >
   *         val: ascii, terminated by either space or ')' (or end of string)
   */

  /* parse key */
  // 任一部分缺失即短路，此处尚未验证比较符组合。
  bool valid = get_next_token(is_key_char) &&
    get_next_token(is_op_char) &&
    get_next_token(is_val_char);

  // 已读出的部分不回滚，外层将放弃整次解析。
  if (!valid) {
    return false;
  }

  return true;
}

// 可选连接词只按小写前缀匹配，不额外检查词尾边界。
bool ESInfixQueryParser::parse_and_or() {
  skip_whitespace(str, size, pos);
  // 剩余字节足够才比较并消费三个字符。
  if (pos + 3 <= size && strncmp(str + pos, "and", 3) == 0) {
    pos += 3;
    args.push_back("and");
    return true;
  }

  // 未匹配与运算时尝试较短的或运算。
  if (pos + 2 <= size && strncmp(str + pos, "or", 2) == 0) {
    pos += 2;
    args.push_back("or");
    return true;
  }

  // 未识别连接词时保留非空白部分供下一轮处理。
  return false;
}

// 试读一个括号，失败时只可能跳过了前导空白。
bool ESInfixQueryParser::parse_specific_char(const char *pchar) {
  skip_whitespace(str, size, pos);
  // 到达输入末尾时没有可选标记。
  if (pos >= size) {
    return false;
  }
  // 不匹配时保留当前字符。
  if (str[pos] != *pchar) {
    return false;
  }

  // 将匹配的括号作为单独词元参与优先级转换。
  args.push_back(pchar);
  ++pos;
  return true;
}

// 在比较前识别可选的左括号。
bool ESInfixQueryParser::parse_open_bracket() {
  return parse_specific_char("(");
}

// 在值后识别可选的右括号。
bool ESInfixQueryParser::parse_close_bracket() {
  return parse_specific_char(")");
}

// 顺序收集中缀词元，括号和连接词的完整性还需后续校验。
bool ESInfixQueryParser::parse(list<string> *result) {
  /*
   * expression: [(]<condition>[[and/or]<condition>][)][and/or]...
   */

  // 每轮必须读到一个条件，前后各尝试一次括号匹配。
  while (pos < size) {
    parse_open_bracket();
    // 缺少完整比较时立即失败，不交出部分序列。
    if (!parse_condition()) {
      return false;
    }
    // 值后的右括号和逻辑连接词均允许缺省。
    parse_close_bracket();
    parse_and_or();
  }

  // 仅扫描完全部输入才交换结果链表。
  result->swap(args);

  return true;
}

// 将中缀词元转换为可递归读取的次序并构造唯一根节点。
bool ESQueryCompiler::convert(list<string>& infix, string *perr) {
  list<string> prefix;
  // 括号归约失败时不开始建树。
  if (!infix_to_prefix(infix, &prefix)) {
    *perr = "invalid query";
    return false;
  }
  // 接管转换结果并把游标定位到根运算符。
  stack.assign(prefix);
  // 递归构造失败时保留下层更具体的错误。
  if (!alloc_node(this, &stack, &query_root, perr)) {
    return false;
  }
  // 一棵树读完仍有词元时拒绝查询，例如两条比较之间缺少连接词。
  if (!stack.done()) {
    *perr = "invalid query";
    return false;
  }
  return true;
}

// 回收已经挂接的整棵树，包括后续附加条件失败前的部分。
ESQueryCompiler::~ESQueryCompiler() {
  delete query_root;
}

// 先编译用户表达式，再把请求上下文给出的限制逐层与之合并。
bool ESQueryCompiler::compile(string *perr) {
  list<string> infix;
  // 分词失败时调用方会收到查询语法错误。
  if (!parser.parse(&infix)) {
    *perr = "failed to parse query";
    return false;
  }

  // 用户表达式必须能独立成树，附加条件不会补齐残缺输入。
  if (!convert(infix, perr)) {
    return false;
  }

  // 逐项追加请求处理器给出的权限或桶名等值限制。
  for (auto& c : eq_conds) {
    // 直接使用调用方提供的字段和值，不再读取用户词元。
    ESQueryNode_Op_Equal *eq_node = new ESQueryNode_Op_Equal(this, c.first, c.second);
    // 允许内部条件使用 permissions 等用户不能指定的通用字段。
    eq_node->set_allow_restricted(true); /* can access restricted fields */
    ESQueryNode *effective_node;
    // 预置条件无需栈，字段类型和值仍须通过校验。
    if (!eq_node->init(nullptr, &effective_node, perr)) {
      // 删除未挂接的比较节点，已有根由编译器析构回收。
      delete eq_node;
      return false;
    }
    // 用与运算包住整个旧根，使用户表达式内的或运算也受该限制。
    query_root = new ESQueryNode_Bool(this, "and", effective_node, query_root);
  }

  return true;
}

// 调用方在编译成功后将整棵树写入搜索请求的 query 字段。
void ESQueryCompiler::dump(Formatter *f) const {
  encode_json("query", *query_root, f);
}

