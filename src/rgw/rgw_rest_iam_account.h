// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest.h"
#include "rgw_op_type.h"

// 查询当前认证身份所属账户的用户、组和限额摘要。
class RGWGetAccountSummary : public RGWRESTOp {
  // 将一对名称和有符号数值写入摘要映射。
  void add_entry(const std::string& key, int64_t value);
  public:
  // 先要求身份关联账户，再检查账户根资源上的摘要权限。
  int verify_permission(optional_yield y) override;
  // 通过驱动按需计数，并把结果写到请求格式化器。
  void execute(optional_yield y) override;
  // 为请求追踪提供摘要操作名。
  const char* name() const override { return "get_account_summary"; }
  // 以独立操作类型标识本次 IAM 查询。
  RGWOpType get_type() override { return RGW_OP_GET_ACCOUNT_SUMMARY; }
};
