// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <optional>
#include <string>
#include <vector>
#include "rgw_s3vector.h"

struct LanceDBExpr;
class DoutPrefixProvider;

namespace rgw::s3vector {

// 同一过滤对象可分成两棵以逻辑与衔接的表达式树。
struct FilterExprs {
  // 交给向量查询的列条件，空指针表示该阶段没有限制。
  LanceDBExpr* column_expr = nullptr;
  // 取回候选行后在元数据上应用的条件，非空时查询必须选出元数据列。
  LanceDBExpr* json_expr = nullptr;
};

// 按索引列定义和禁用键递归构造过滤器，失败返回空可选值，具体校验错误追加到调用方列表。
std::optional<FilterExprs> build_filter_expr(
    JSONObj& filter_obj,
    const std::vector<filterable_metadata_key_t>& filterable_keys,
    const std::vector<std::string>& nonfilterable_keys,
    DoutPrefixProvider* dpp,
    std::vector<validation_error_t>& errors);

}
