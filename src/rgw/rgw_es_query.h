// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_string.h"

// 以链表保存转换后的表达式，递归建树时各节点共用一个读位置。
class ESQueryStack {
  // 接管整批词元，读取期间保留已消费的元素。
  std::list<std::string> l;
  // 指向下一个待解析的运算符或操作数。
  std::list<std::string>::iterator iter;

public:
  // 用已有词元序列直接建立可读游标。
  explicit ESQueryStack(std::list<std::string>& src) {
    assign(src);
  }

  // 编译器先构造空栈，转换完成后须先调用 assign 才能读取。
  ESQueryStack() {}

  // 交换链表使源容器接收旧内容，并从新序列头部重新读。
  void assign(std::list<std::string>& src) {
    l.swap(src);
    iter = l.begin();
  }

  // 预读供节点工厂选择类型，保留当前词元给节点自身消费。
  bool peek(std::string *dest) {
    // 到达末尾时不改写输出字符串。
    if (done()) {
      return false;
    }
    *dest = *iter;
    return true;
  }

  // 成功复制一个词元后才推进共享游标。
  bool pop(std::string *dest) {
    bool valid = peek(dest);
    // 缺少操作数时保持末尾位置，交由当前节点报告错误。
    if (!valid) {
      return false;
    }
    ++iter;
    return true;
  }

  // 根节点建成后还要用此检查排除多余的表达式。
  bool done() {
    return (iter == l.end());
  }
};

// 按字段、比较符和值的顺序切分请求中的中缀表达式。
class ESInfixQueryParser {
  // 持有查询副本，使扫描指针无需依赖请求参数的存储期。
  std::string query;
  // 记录输入字节总数，限制定长关键字比较的范围。
  int size;
  // 指向查询副本的连续字符区。
  const char *str;
  // 下一次扫描的字节偏移，各解析步骤共用且不回退。
  int pos{0};
  // 暂存按输入顺序读出的词元，解析成功后再交出。
  std::list<std::string> args;

  // 原地越过分隔空白，最多移动到输入末尾。
  void skip_whitespace(const char *str, int size, int& pos);
  // 用当前语法位置的字符规则截取一个非空词元。
  bool get_next_token(bool (*filter)(char));

  // 连续取得三个词元才组成一次比较。
  bool parse_condition();
  // 尝试读取连接下一条件的小写逻辑运算符。
  bool parse_and_or();
  // 跳过空白后仅消费匹配的单字符标记。
  bool parse_specific_char(const char *pchar);
  // 在条件前尝试收下一层左括号。
  bool parse_open_bracket();
  // 在值结束处尝试收下一层右括号。
  bool parse_close_bracket();

public:
  // 先保存字符串再取得长度和指针，后续只移动偏移量。
  explicit ESInfixQueryParser(const std::string& _query) : query(_query), size(query.size()), str(query.c_str()) {}
  // 成功交出中缀序列，括号配对和整树完整性留给转换阶段。
  bool parse(std::list<std::string> *result);
};

// 编译器通过基类指针持有实现文件中定义的查询树。
class ESQueryNode;

// 将索引字段映射到解析比较值所需的类型。
struct ESEntityTypeMap {
  // 桶的自定义元数据配置按这些数值转换为查询类型。
  enum EntityType {
    // 未命中类型表时写回此值，自定义字段可退回字符串。
    ES_ENTITY_NONE = 0,
    // 保留文本原值。
    ES_ENTITY_STR  = 1,
    // 按十进制有符号整数比较。
    ES_ENTITY_INT  = 2,
    // 解析为时间点后再按日期格式输出。
    ES_ENTITY_DATE = 3,
  };

  // 通用表以索引路径为键，自定义表以去掉前缀的名称为键。
  std::map<std::string, EntityType> m;

  // 复制调用方组装的映射，后续查找使用这份副本。
  explicit ESEntityTypeMap(std::map<std::string, EntityType>& _m) : m(_m) {}

  // 同时返回是否命中及类型，调用者决定能否接受未知字段。
  bool find(const std::string& entity, EntityType *ptype) {
    auto i = m.find(entity);
    // 命中时写回配置的类型。
    if (i != m.end()) {
      *ptype = i->second;
      return true;
    }

    // 未命中也覆盖输出，避免沿用旧类型。
    *ptype = ES_ENTITY_NONE;
    return false;
  }
};

// 将用户条件与调用方附加的等值限制合成一棵可序列化的树。
class ESQueryCompiler {
  // 分词器持有原始表达式及本次扫描进度。
  ESInfixQueryParser parser;
  // 节点工厂从此处依次取出逆序排列的词元。
  ESQueryStack stack;
  // 独占最终根节点，析构时递归释放挂接的子树。
  ESQueryNode *query_root{nullptr};

  // 识别自定义元数据字段的请求头前缀。
  std::string custom_prefix;

  // 转换运算顺序并要求一棵树恰好消耗全部词元。
  bool convert(std::list<std::string>& infix, std::string *perr);

  // 每对字段和值都将作为必须满足的条件包在用户表达式外层。
  std::list<std::pair<std::string, std::string> > eq_conds;

  // 借用通用字段表，缺表时无法接受普通索引字段。
  ESEntityTypeMap *generic_type_map{nullptr};
  // 借用桶的元数据类型表，允许未配置类型的自定义字段。
  ESEntityTypeMap *custom_type_map{nullptr};

  // 借用忽略大小写的别名表，将请求字段对应到索引路径。
  std::map<std::string, std::string, ltstr_nocase> *field_aliases = nullptr;
  // 借用禁止用户直接指定的通用字段集合。
  std::set<std::string> *restricted_fields = nullptr;

public:
    // 保存查询及前缀，允许调用方省略附加条件。
    ESQueryCompiler(const std::string& query,
		    std::list<std::pair<std::string, std::string> > *prepend_eq_conds,
		    const std::string& _custom_prefix)
      : parser(query), custom_prefix(_custom_prefix) {
    // 提供条件时移入列表，调用方不能再依赖原列表内容。
    if (prepend_eq_conds) {
      eq_conds = std::move(*prepend_eq_conds);
    }
  }
  // 回收已挂到根上的节点，映射表仍由调用方管理。
  ~ESQueryCompiler();

  // 消费本次查询，失败时通过输出字符串说明原因。
  bool compile(std::string *perr);
  // 仅在编译成功后调用，向外层格式器写入查询对象。
  void dump(Formatter *f) const;
  
  // 注册编译期间有效的通用索引字段表。
  void set_generic_type_map(ESEntityTypeMap *entity_map) {
    generic_type_map = entity_map;
  }

  // 比较节点据此核对通用字段是否已知。
  ESEntityTypeMap *get_generic_type_map() {
    return generic_type_map;
  }
  // 返回区分通用字段与自定义字段的前缀。
  const std::string& get_custom_prefix() { return custom_prefix; }

  // 关联当前桶配置的字段类型。
  void set_custom_type_map(ESEntityTypeMap *entity_map) {
    custom_type_map = entity_map;
  }

  // 返回可为空的自定义类型表。
  ESEntityTypeMap *get_custom_type_map() {
    return custom_type_map;
  }

  // 注册请求字段到索引字段的转换规则。
  void set_field_aliases(std::map<std::string, std::string, ltstr_nocase> *fa) {
    field_aliases = fa;
  }

  // 在字段限制检查之前统一解析别名。
  std::string unalias_field(const std::string& field) {
    // 未配置映射时直接使用输入名。
    if (!field_aliases) {
      return field;
    }
    auto i = field_aliases->find(field);
    // 别名未命中仍可按原始索引路径查表。
    if (i == field_aliases->end()) {
      return field;
    }

    // 命中后以后端字段名参与类型和限制检查。
    return i->second;
  }

  // 指定只允许内部条件使用的字段集合。
  void set_restricted_fields(std::set<std::string> *rf) {
    restricted_fields = rf;
  }

  // 仅在集合已配置且精确命中时判为受限。
  bool is_restricted(const std::string& f) {
    return (restricted_fields && restricted_fields->find(f) != restricted_fields->end());
  }
};
