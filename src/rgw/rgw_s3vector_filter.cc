// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_s3vector_filter.h"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "lancedb.h"
#include <charconv>
#include <fmt/format.h>

#define dout_subsys ceph_subsys_rgw

namespace rgw::s3vector {

  // 按完整键名查找索引列，返回指针的有效期取决于列定义数组。
  const filterable_metadata_key_t* find_filterable_key(
      const std::string& field_name,
      const std::vector<filterable_metadata_key_t>& filterable_keys) {
    // 逐项比较，首个同名定义决定字段类型和必填约束。
    for (const auto& fk : filterable_keys) {
      if (fk.name == field_name) return &fk;
    }
    // 没有专用列时，允许的字段还可从元数据对象中取值。
    return nullptr;
  }

  // 判断索引配置是否明确禁止在此键上过滤。
  bool is_nonfilterable_key(
      const std::string& field_name,
      const std::vector<std::string>& nonfilterable_keys) {
    // 精确命中任一禁用键即停止，不因使用后置过滤而放宽。
    for (const auto& nfk : nonfilterable_keys) {
      if (nfk == field_name) return true;
    }
    return false;
  }

  // 专用列的声明类型决定比较常量的构造方式。
  LanceDBExpr* build_literal_expr(JSONObj* value_obj, FilterableMetadataType type,
      const std::string& field_name, DoutPrefixProvider* dpp,
      std::vector<validation_error_t>& errors) {
    // the value of an operator must be a scalar
    // 对象和数组不能直接作为单个标量参与列比较。
    if (value_obj->is_object() || value_obj->is_array()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: unsupported value type for field '" << field_name << "'" << dendl;
      errors.push_back({"filter", fmt::format("unsupported value type for field '{}'", field_name)});
      return nullptr;
    }
    // 取出标量文本，以下转换按列类型执行，不以引号推断类型。
    const auto& dv = value_obj->get_data_val();
    switch (type) {
      case FilterableMetadataType::STRING:
        // 字符串列直接使用标量文本构造右操作数。
        return lancedb_expr_literal_string(dv.str.c_str());
      case FilterableMetadataType::NUMBER: {
        double val;
        // 在文本范围内转为双精度数，供数值列比较。
        const auto [ptr, ec] = std::from_chars(dv.str.data(), dv.str.data() + dv.str.size(), val);
        // 这里只判断转换错误码，没有检查解析指针是否到达末尾。
        if (ec != std::errc()) {
          ldpp_dout(dpp, 1) << "ERROR: s3vector filter: invalid number value '" << dv.str << "'" << dendl;
          errors.push_back({"filter", fmt::format("invalid number value '{}' for field '{}'", dv.str, field_name)});
          return nullptr;
        }
        // 转换成功后按浮点数比较，避免按字符排序。
        return lancedb_expr_literal_f64(val);
      }
      case FilterableMetadataType::BOOLEAN:
        // 布尔列只识别小写真值和假值文本，此处未检查是否带引号。
        if (dv.str == "true") return lancedb_expr_literal_bool(true);
        if (dv.str == "false") return lancedb_expr_literal_bool(false);
        ldpp_dout(dpp, 1) << "ERROR: s3vector filter: invalid boolean value '" << dv.str << "'" << dendl;
        // 其他拼写无法构造布尔常量，向调用者报告对应字段。
        errors.push_back({"filter", fmt::format("invalid boolean value '{}' for field '{}'", dv.str, field_name)});
        return nullptr;
      default:
        ldpp_dout(dpp, 1) << "ERROR: s3vector filter: filtering not supported on list-type columns" << dendl;
        // 列表类型的列没有对应的标量比较实现。
        errors.push_back({"filter", fmt::format("filtering not supported on list-type metadata key '{}'", field_name)});
        return nullptr;
    }
  }

  // 普通元数据没有固定列类型，取值函数由条件中的标量类型决定。
  enum class JsonValueType { STRING, NUMBER, BOOLEAN };

  // 从 JSON 自身表示推断比较类型，无法比较时返回空值。
  std::optional<JsonValueType> infer_value_type(JSONObj* value_obj) {
    // 容器不能决定单个标量提取函数。
    if (value_obj->is_object() || value_obj->is_array()) return std::nullopt;
    const auto& dv = value_obj->get_data_val();
    // 先判引号，字符串形式的数字或布尔字样仍按文本比较。
    if (dv.quoted) return JsonValueType::STRING;
    // 仅未加引号的布尔字面量选择布尔提取函数。
    if (dv.str == "true" || dv.str == "false") return JsonValueType::BOOLEAN;
    // 空值没有可用的比较类型。
    if (dv.str == "null") return std::nullopt;
    // 其余标量交给后续数值转换检查。
    return JsonValueType::NUMBER;
  }

  // 在元数据列上按单层键路径构造与常量同类型的取值表达式。
  LanceDBExpr* build_json_field_expr(const std::string& field_name, JsonValueType vtype) {
    const char* path = field_name.c_str();
    // 从统一的元数据列读取，字段名只充当路径中的一个分量。
    auto* col = lancedb_expr_column(metadata_field);
    // 分别选用文本、浮点或布尔提取函数，使左右操作数类型一致。
    switch (vtype) {
      case JsonValueType::STRING: return lancedb_expr_json_get_str(col, &path, 1);
      case JsonValueType::NUMBER: return lancedb_expr_json_get_float(col, &path, 1);
      case JsonValueType::BOOLEAN: return lancedb_expr_json_get_bool(col, &path, 1);
    }
    return nullptr;
  }

  // 按元数据条件的 JSON 字面量生成比较右侧。
  LanceDBExpr* build_json_literal_expr(JSONObj* value_obj,
      const std::string& field_name, DoutPrefixProvider* dpp,
      std::vector<validation_error_t>& errors) {
    const auto& dv = value_obj->get_data_val();
    // 引号优先于内容，避免把字符串误转为布尔或数字。
    if (dv.quoted) return lancedb_expr_literal_string(dv.str.c_str());
    // 未加引号的两个布尔值直接映射成真假常量。
    if (dv.str == "true") return lancedb_expr_literal_bool(true);
    if (dv.str == "false") return lancedb_expr_literal_bool(false);
    double val;
    // 剩余标量尝试转换为浮点数。
    auto [ptr, ec] = std::from_chars(dv.str.data(), dv.str.data() + dv.str.size(), val);
    // 以错误码判断转换成功，失败时记录字段名并返回空指针。
    if (ec == std::errc()) return lancedb_expr_literal_f64(val);
    ldpp_dout(dpp, 1) << "ERROR: s3vector filter: invalid literal value '" << dv.str << "'" << dendl;
    errors.push_back({"filter", fmt::format("invalid value '{}' for field '{}'", dv.str, field_name)});
    return nullptr;
  }

  // 保留一个映射失败的哨兵，避免把未知操作传入表达式接口。
  static const auto invalid_binary_op = static_cast<LanceDBBinaryOp>(-1);

  // 只有这两个名字可以在过滤对象层组合子条件。
  bool is_logical_operator(const std::string& name) {
    return name == "$and" || name == "$or";
  }

  // 将协议中的六种相等或大小比较映射为后端二元运算。
  LanceDBBinaryOp s3vector_to_lance_op(const std::string& op) {
    if (op == "$eq") return LANCEDB_BINARY_OP_EQ;
    if (op == "$ne") return LANCEDB_BINARY_OP_NOT_EQ;
    if (op == "$gt") return LANCEDB_BINARY_OP_GT;
    if (op == "$gte") return LANCEDB_BINARY_OP_GT_EQ;
    if (op == "$lt") return LANCEDB_BINARY_OP_LT;
    if (op == "$lte") return LANCEDB_BINARY_OP_LT_EQ;
    // 其他名字交由调用者作为未知操作符报告。
    return invalid_binary_op;
  }

  // 根据字段所在位置选择必填常量、列空值检查或元数据键存在检查。
  LanceDBExpr* build_exists_expr(
      const std::string& field_name,
      JSONObj* value_obj,
      const filterable_metadata_key_t* fk,
      DoutPrefixProvider* dpp,
      std::vector<validation_error_t>& errors) {
    bool exists;
    const auto& dv = value_obj->get_data_val();
    // 存在性要求真正的布尔值，连带引号的真假文本也拒绝。
    if (dv.quoted || value_obj->is_object() || value_obj->is_array()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: $exists operator requires a boolean value for field '" << field_name << "'" << dendl;
      errors.push_back({"filter", fmt::format("$exists operator requires a boolean value for field '{}'", field_name)});
      return nullptr;
    }
    // 真表示要求存在，假表示要求缺失。
    if (dv.str == "true") exists = true;
    else if (dv.str == "false") exists = false;
    else {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: $exists operator requires a boolean value for field '" << field_name << "'" << dendl;
      // 剩余的数字和空值也无法表达存在性。
      errors.push_back({"filter", fmt::format("$exists operator requires a boolean value for field '{}'", field_name)});
      return nullptr;
    }
    // 索引中有专用列时直接利用列约束。
    if (fk) {
      // 必填列总是存在，因此要求缺失会得到恒假条件。
      if (fk->must_exist) {
        // if column must exist, we can create a const boolean expression
        return lancedb_expr_literal_bool(exists);
      }
      // 为可选列引用实际列名，再按要求选择是否判空。
      const auto quoted = quote_column_name(fk->name);
      auto* col = lancedb_expr_column(quoted.c_str());
      // build an expression that checks if the column is null or not
      return exists ? lancedb_expr_is_not_null(col) : lancedb_expr_is_null(col);
    }
    // 没有专用列时只检查元数据中是否包含这个顶层键。
    const char* path = field_name.c_str();
    auto* col = lancedb_expr_column(metadata_field);
    // 键存在与其内容为假或零是不同条件。
    auto* contains = lancedb_expr_json_contains(col, &path, 1);
    // build an expression that checks if the metadata JSON has this key
    // 要求缺失时对整个包含判断取反。
    return exists ? contains : lancedb_expr_not(contains);
  }

  // 为包含和排除两种操作构造候选值列表，取反标记由操作符决定。
  LanceDBExpr* build_list_expr(
      const std::string& field_name,
      bool negated,
      JSONObj* value_obj,
      const filterable_metadata_key_t* fk,
      DoutPrefixProvider* dpp,
      std::vector<validation_error_t>& errors) {
    // 单个标量不能替代候选数组。
    if (!value_obj->is_array()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: $" << (negated ? "nin" : "in") << " requires an array of values for field '" << field_name << "'" << dendl;
      errors.push_back({"filter", fmt::format("${} requires an array of values for field '{}'", negated ? "nin" : "in", field_name)});
      return nullptr;
    }
    // 提交给后端前，已构造的常量都由当前函数负责清理。
    std::vector<LanceDBExpr*> list_exprs;
    JsonValueType vtype{}; // will be initialized by the first element if field is not a column
    // 逐个解析候选值，任一项无效都放弃整个列表。
    for (auto it = value_obj->find_first(); !it.end(); ++it) {
      auto* elem = *it;
      // 仅普通元数据需要从数组元素推断统一的取值类型。
      if (!fk) {
        // 依据引号和标量内容判定当前候选的类型。
        auto elem_type = infer_value_type(elem);
        // 遇到空值或容器时无法继续选取比较类型。
        if (!elem_type) {
          ldpp_dout(dpp, 1) << "ERROR: s3vector filter: unsupported value type for field '" << field_name << "'" << dendl;
          errors.push_back({"filter", fmt::format("unsupported value type for field '{}'", field_name)});
          // 当前项尚未构造，只需释放此前累积的候选。
          for (auto* e : list_exprs) lancedb_expr_free(e);
          return nullptr;
        }
        // 首项确定整组候选使用的元数据提取函数。
        if (list_exprs.empty()) {
          vtype = *elem_type;
        } else if (*elem_type != vtype) {
          // 后续候选类型不同就无法共用同一个左操作数。
          ldpp_dout(dpp, 1) << "ERROR: s3vector filter: mixed types in list for field '" << field_name << "'" << dendl;
          errors.push_back({"filter", fmt::format("mixed types in list for field '{}'", field_name)});
          // 拒绝混合列表时回收已转换的同类型前缀。
          for (auto* e : list_exprs) lancedb_expr_free(e);
          return nullptr;
        }
      }
      // 有专用列就按列定义转换，否则保留候选原有的 JSON 类型。
      auto* elem_expr = fk ? build_literal_expr(elem, fk->type, field_name, dpp, errors) : build_json_literal_expr(elem, field_name, dpp, errors);
      // 转换函数已记录具体错误，这里仅清理前面成功的常量。
      if (!elem_expr) {
        for (auto* e : list_exprs) lancedb_expr_free(e);
        return nullptr;
      }
      // 暂存当前表达式，等所有候选校验完成后一次提交。
      list_exprs.push_back(elem_expr);
    }
    // 空数组没有候选值，两种列表操作都拒绝。
    if (list_exprs.empty()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: empty list for field '" << field_name << "'" << dendl;
      errors.push_back({"filter", fmt::format("empty list for field '{}'", field_name)});
      return nullptr;
    }

    LanceDBExpr* field_expr;
    // 普通键按首项类型取值，专用列则直接按列名引用。
    if (!fk) {
      field_expr = build_json_field_expr(field_name, vtype);
    } else {
      // 给列名加引用标记，避免按表达式语法解释字段名。
      const auto quoted = quote_column_name(fk->name);
      field_expr = lancedb_expr_column(quoted.c_str());
    }

    char* error_message = nullptr;
    // 将字段、候选数组及排除标记一起交给列表运算。
    auto* result = lancedb_expr_in_list(field_expr, list_exprs.data(), list_exprs.size(), negated, &error_message);
    // 构造失败时向客户端报告字段错误，后端详情留在日志。
    if (!result) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: failed to build list expression: " << (error_message ? error_message : "unknown") << dendl;
      errors.push_back({"filter", fmt::format("failed to build list expression for field '{}'", field_name)});
      // 后端分配的错误文本由配套接口释放。
      lancedb_free_string(error_message);
    }
    return result;
  }

  // 为单个字段构造左右类型匹配的二元比较。
  LanceDBExpr* build_binary_expr(
      const std::string& field_name,
      const std::string& op,
      JSONObj* value_obj,
      const filterable_metadata_key_t* fk,
      DoutPrefixProvider* dpp,
      std::vector<validation_error_t>& errors) {
    // 先识别操作符，失败时尚未分配左右子树。
    auto binary_op = s3vector_to_lance_op(op);
    // 未知操作不能回退成相等判断。
    if (binary_op == invalid_binary_op) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: unknown operator '" << op << "'" << dendl;
      errors.push_back({"filter", fmt::format("unknown filter operator '{}'", op)});
      return nullptr;
    }

    LanceDBExpr* field_expr;
    LanceDBExpr* literal_expr;
    // 显式列提供固定类型，引用列名后按该类型转换右值。
    if (fk) {
      const auto quoted = quote_column_name(fk->name);
      field_expr = lancedb_expr_column(quoted.c_str());
      literal_expr = build_literal_expr(value_obj, fk->type, field_name, dpp, errors);
    } else {
      // 无列定义时从条件值推断左右两侧的共同类型。
      auto vtype = infer_value_type(value_obj);
      // 无法推断类型就立即返回，避免构造无效取值表达式。
      if (!vtype) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector filter: unsupported value type for field '" << field_name << "'" << dendl;
        errors.push_back({"filter", fmt::format("unsupported value type for field '{}'", field_name)});
        return nullptr;
      }
      // 从元数据中提取同类型值，并构造对应字面量。
      field_expr = build_json_field_expr(field_name, *vtype);
      literal_expr = build_json_literal_expr(value_obj, field_name, dpp, errors);
    }
    // 右值转换失败时左侧已经创建，需要单独释放。
    if (!literal_expr) {
      lancedb_expr_free(field_expr);
      return nullptr;
    }
    // 把左右子树合成单个比较节点交给上层组合。
    return lancedb_expr_binary(field_expr, binary_op, literal_expr);
  }

  // 按右操作数所需的结构分派字段条件。
  LanceDBExpr* build_op_expr(
      const std::string& field_name,
      const std::string& op,
      JSONObj* value_obj,
      const filterable_metadata_key_t* fk,
      DoutPrefixProvider* dpp,
      std::vector<validation_error_t>& errors) {
    // 存在性只关心是否有值，不比较字段内容。
    if (op == "$exists") return build_exists_expr(field_name, value_obj, fk, dpp, errors);
    // 两种成员关系共用数组校验，排除操作才设置取反标记。
    if (op == "$in" || op == "$nin") return build_list_expr(field_name, (op == "$nin"), value_obj, fk, dpp, errors);
    // 其他名字必须通过二元比较映射。
    return build_binary_expr(field_name, op, value_obj, fk, dpp, errors);
  }

  // 构造中途失败时分别释放两棵尚未交出的树并清空指针。
  void free_filter_exprs(FilterExprs& fe) {
    lancedb_expr_free(fe.column_expr);
    lancedb_expr_free(fe.json_expr);
    fe.column_expr = nullptr;
    fe.json_expr = nullptr;
  }

  // 按逻辑与分阶段合并，合并后调用方不再独立释放来源指针。
  void combine_filter_exprs_and(FilterExprs& combined, FilterExprs& other) {
    // 已有列条件就合取，否则直接接管首次出现的列子树。
    if (other.column_expr) {
      combined.column_expr = combined.column_expr
          ? lancedb_expr_and(combined.column_expr, other.column_expr)
          : other.column_expr;
    }
    // 元数据条件单独累积，避免把后置判断送入列查询。
    if (other.json_expr) {
      combined.json_expr = combined.json_expr
          ? lancedb_expr_and(combined.json_expr, other.json_expr)
          : other.json_expr;
    }
  }

  // 把单个元数据键的全部约束归入同一个过滤阶段。
  std::optional<FilterExprs> build_field_expr(
      const std::string& field_name,
      JSONObj* value_obj,
      const std::vector<filterable_metadata_key_t>& filterable_keys,
      const std::vector<std::string>& nonfilterable_keys,
      DoutPrefixProvider* dpp,
      std::vector<validation_error_t>& errors) {
    // a name that is not a valid metadata key name could never be matched, since
    // no such key could have been stored. note that a '.' is rejected here as
    // well, so nested documents cannot be addressed either
    // 复用写入时的键名校验，拒绝无法存储的键和嵌套路径。
    if (const auto result = validate_metadata_key_name(field_name); !result) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: field name '" << field_name << "' " << result.error() << dendl;
      errors.push_back({"filter", fmt::format("field name '{}' {}", field_name, result.error())});
      return std::nullopt;
    }

    // 先检查禁用列表，防止通过普通元数据路径绕过索引限制。
    if (is_nonfilterable_key(field_name, nonfilterable_keys)) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: cannot filter on non-filterable metadata key '" << field_name << "'" << dendl;
      errors.push_back({"filter", fmt::format("cannot filter on non-filterable metadata key '{}'", field_name)});
      return std::nullopt;
    }

    // 当前提供的列定义决定条件去向，空定义会使所有允许的键走后置过滤。
    const auto* fk = find_filterable_key(field_name, filterable_keys);
    const bool is_column = (fk != nullptr);

    LanceDBExpr* combined = nullptr;
    // 对象值表示一组显式操作，逐项构造同一字段的约束。
    if (value_obj->is_object()) {
      for (auto it = value_obj->find_first(); !it.end(); ++it) {
        auto* op_obj = *it;
        // 用子项名称选择操作，子项内容提供右值。
        auto* cmp_expr = build_op_expr(field_name, op_obj->get_name(), op_obj, fk, dpp, errors);
        // 任一比较失败都要丢弃本字段先前已经合并的条件。
        if (!cmp_expr) {
          lancedb_expr_free(combined);
          return std::nullopt;
        }
        // implicit AND between multiple operators on the same field. e.g. {"age": {"$gt": 18, "$lt": 65}} is treated as
        // {"$and": [{"age": {"$gt": 18}}, {"age": {"$lt": 65}}]}
        // 首个比较直接作为树根，后续条件必须同时满足。
        combined = combined ? lancedb_expr_and(combined, cmp_expr) : cmp_expr;
      }
    } else if (value_obj->is_array()) {
      // 数组值需要显式指定成员关系，不能省略操作符。
      // implicit eqality with an array is not permitted
      ldpp_dout(dpp, 1) << "ERROR: s3vector filter: cannot use implicit equality with an array value for field '" << field_name << "'" << dendl;
      errors.push_back({"filter", fmt::format("cannot use implicit equality with an array value for field '{}'", field_name)});
      return std::nullopt;
    } else {
      // implicit equality if value is not an object. e.g. {"color": "red"} is treated as {"color": {"$eq": "red"}}
      // 普通标量补成相等比较，沿用相同的类型和错误检查。
      combined = build_op_expr(field_name, "$eq", value_obj, fk, dpp, errors);
    }
    // 空操作对象也会走到这里，此时没有子表达式且未必有错误明细。
    if (!combined) return std::nullopt;

    FilterExprs result;
    // 本字段只填一侧，另一侧保留空指针供上层独立合并。
    if (is_column) {
      result.column_expr = combined;
    } else {
      result.json_expr = combined;
    }
    return result;
  }

  // 递归构造过滤对象，同层字段和逻辑组之间默认取交集。
  std::optional<FilterExprs> build_filter_expr(
      JSONObj& obj,
      const std::vector<filterable_metadata_key_t>& filterable_keys,
      const std::vector<std::string>& nonfilterable_keys,
      DoutPrefixProvider* dpp,
      std::vector<validation_error_t>& errors) {
    // 每层单独持有已完成的列条件和元数据条件。
    FilterExprs combined;
    // 遍历当前层各项，逐项区分逻辑组和字段约束。
    for (auto it = obj.find_first(); !it.end(); ++it) {
      auto* child = *it;
      const auto& name = child->get_name();

      // 只有逻辑名与数组同时出现才递归，否则进入普通字段路径。
      if (is_logical_operator(name) && child->is_array()) {
        // top level logical operators
        // 显式逻辑组至少需要一个子条件。
        if (child->find_first().end()) {
          ldpp_dout(dpp, 1) << "ERROR: s3vector filter: " << name << " requires a non-empty array of conditions" << dendl;
          errors.push_back({"filter", fmt::format("{} requires a non-empty array of conditions", name)});
          // 组内还没有子树，只需清理本层此前的条件。
          free_filter_exprs(combined);
          return std::nullopt;
        }
        // 组内结果先独立累积，整组成功后才并入同层条件。
        FilterExprs logical;
        // 首个子对象提供初始树，后续对象才使用组运算符。
        bool first = true;
        // 记录整个组是否出现过列条件。
        bool has_column = false;
        // 同时跟踪后置条件，以识别无法分阶段求值的或运算。
        bool has_json = false;
        // 逐个读取数组中的过滤对象，嵌套组沿用同一份索引约束。
        for (auto arr_it = child->find_first(); !arr_it.end(); ++arr_it) {
          // 数组元素缺少对象结构时不能递归解释为字段集合。
          if (!(**arr_it).is_object()) {
            ldpp_dout(dpp, 1) << "ERROR: s3vector filter: " << name << " array elements must be filter objects" << dendl;
            errors.push_back({"filter", fmt::format("{} array elements must be filter objects", name)});
            // 元素格式错误时同时回收组内结果和本层先前的结果。
            free_filter_exprs(logical);
            free_filter_exprs(combined);
            return std::nullopt;
          }
          // 递归返回的两棵子树尚未并入当前组。
          auto sub = build_filter_expr(**arr_it, filterable_keys, nonfilterable_keys, dpp, errors);
          // 子层失败已清理自己的累积结果，当前层仍需回收两处状态。
          if (!sub) {
            free_filter_exprs(logical);
            free_filter_exprs(combined);
            return std::nullopt;
          }
          // 合并前先计入本次子树，单个子对象也可能同时含两类条件。
          has_column = has_column || sub->column_expr;
          has_json = has_json || sub->json_expr;

          // 跨阶段的或运算若拆开执行就会变成交集，因此拒绝混用。
          if (name == "$or" && has_column && has_json) {
            ldpp_dout(dpp, 1) << "ERROR: s3vector filter: $or cannot mix filterable column and JSON metadata conditions. use postFiltering=true to treat all conditions as JSON metadata conditions" << dendl;
            errors.push_back({"filter", "$or cannot mix filterable column and JSON metadata conditions. use postFiltering=true to treat all conditions as JSON metadata conditions"});
            // 新子树尚未移交，连同组内和外层累积树分别释放。
            free_filter_exprs(*sub);
            free_filter_exprs(logical);
            free_filter_exprs(combined);
            return std::nullopt;
          }

          // 首项直接移交给组结果，不需要构造额外的二元节点。
          if (first) {
            logical = *sub;
            first = false;
          } else if (name == "$and") {
            // 交集可以拆分到查询和后置两个阶段分别求值。
            combine_filter_exprs_and(logical, *sub);
          } else {
            // all children are either column expressions of JSON expressions (validated above)
            // 列分支的并集全部留在查询阶段。
            if (sub->column_expr) {
              logical.column_expr = lancedb_expr_or(logical.column_expr, sub->column_expr);
            }
            // 元数据分支的并集全部留在取回候选行之后。
            if (sub->json_expr) {
              logical.json_expr = lancedb_expr_or(logical.json_expr, sub->json_expr);
            }
          }
        }
        // 逻辑组内部即使取并集，与同层其他字段之间仍取交集。
        combine_filter_exprs_and(combined, logical);
      } else {
        // top level field expression
        // 普通字段按列定义和禁用列表构造单侧条件。
        auto field = build_field_expr(name, child, filterable_keys, nonfilterable_keys, dpp, errors);
        // 字段内部已处理自身失败，本层只需释放先前成功的子树。
        if (!field) {
          free_filter_exprs(combined);
          return std::nullopt;
        }
        // 同层各字段隐式合取，分别加入所属阶段。
        combine_filter_exprs_and(combined, *field);
      }
    }
    // 空对象返回两侧均为空的有效结果，与构造失败的空可选值不同。
    return combined;
  }

}
