// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_rest_restore.h"
#include "rgw_restore.h"

// 单对象查询读取恢复属性，不发起云端下载。
class RGWOp_Restore_Status : public RGWRESTOp {

public:
  // 查询键在执行时从请求构造。
  RGWOp_Restore_Status() {}

  // 要求调用者具备桶管理读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_READ);
  }

  // 将属性查询结果交给管理接口输出。
  void execute(optional_yield y) override;

  // 为操作分发提供单对象查询名称。
  const char* name() const override { return "get_restore_status"; }
};

// 从管理请求构造桶和对象键，委托恢复服务读取状态。
void RGWOp_Restore_Status::execute(optional_yield y)
{
  std::string bucket_name, tenant, object;
  // 桶名与租户一起确定查询范围。
  RESTArgs::get_string(s, "bucket", bucket_name, &bucket_name);
  RESTArgs::get_string(s, "tenant", tenant, &tenant);
  // 此接口只接收对象名，不单独解析版本号。
  RESTArgs::get_string(s, "object", object, &object);
  rgw::restore::RestoreEntry entry;

  // 条目仅用作查询条件，无需填充后台任务状态。
  entry.bucket = rgw_bucket {tenant, bucket_name};
  entry.obj_key = rgw_obj_key {object};

  // 查询服务通过刷新器输出详情，返回码交回 REST 框架。
  op_ret = driver->get_rgwrestore()->status(this, entry, s->err.message,
                                            flusher, y);
}

// 桶级查询可选择只返回某一种恢复状态。
class RGWOp_Restore_List : public RGWRESTOp {

public:
  // 过滤条件在执行阶段解析。
  RGWOp_Restore_List() {}

  // 列表和单对象查询要求相同的桶管理读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("buckets", RGW_CAP_READ);
  }

  // 委托恢复服务按桶分页取对象属性。
  void execute(optional_yield y) override;

  // 将桶列表与单对象查询区分为不同操作。
  const char* name() const override { return "get_restore_list"; }
};

// 保留过滤参数是否出现的信息，供列表判断是否执行字符串匹配。
void RGWOp_Restore_List::execute(optional_yield y)
{
  std::string bucket_name, tenant, restore_status_filter;
  // 默认未指定过滤条件，允许输出所有带状态的对象。
  std::optional<std::string> restore_status_filter_optional;
  bool exists = false;
  // 从请求中读取租户范围内的桶名。
  RESTArgs::get_string(s, "bucket", bucket_name, &bucket_name);
  RESTArgs::get_string(s, "tenant", tenant, &tenant);
  // 另取存在标记，避免把显式空字符串当作未传。
  RESTArgs::get_string(s, "restore-status-filter", "", &restore_status_filter, &exists);
  rgw::restore::RestoreEntry entry;

  // 列表只使用条目的桶字段。
  entry.bucket = rgw_bucket {tenant, bucket_name};

  // 即使参数为空，只要出现就启用过滤。
  if (exists) {
    restore_status_filter_optional = restore_status_filter;
  }

  // 后端负责遍历和刷新响应，本层保留其返回码。
  op_ret = driver->get_rgwrestore()->list(this, entry, restore_status_filter_optional,
                                          s->err.message, flusher, y);
}

// 管理端 GET 依靠子资源是否存在分流。
RGWOp* RGWHandler_Restore::op_get()
{
  // 只检查参数存在性，空对象名也会进入单对象分支。
  if (s->info.args.sub_resource_exists("object"))
    return new RGWOp_Restore_Status;

  // 未指定对象时才枚举桶内恢复状态。
  return new RGWOp_Restore_List;
}
