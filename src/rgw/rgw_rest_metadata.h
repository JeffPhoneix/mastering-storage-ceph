// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw/rgw_rest.h"
#include "rgw/rgw_auth_s3.h"

// 列出元数据分区或分区内的键，支持游标续读。
class RGWOp_Metadata_List : public RGWRESTOp {
public:
  // 列举条件在执行阶段从请求解析。
  RGWOp_Metadata_List() {}
  // 列举句柄由执行路径交还驱动，操作本身不保存句柄。
  ~RGWOp_Metadata_List() override {}

  // 枚举键名也要求元数据读取能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("metadata", RGW_CAP_READ);
  }
  // 根据是否指定条数上限选择数组或带分页信息的响应。
  void execute(optional_yield y) override;
  // 在操作记录中区分列举与单键查询。
  const char* name() const override { return "list_metadata"; }
};

// 将单条管理元数据读取到请求的格式化缓冲。
class RGWOp_Metadata_Get : public RGWRESTOp {
public:
  // 构造时尚未从路径和参数拼接元数据键。
  RGWOp_Metadata_Get() {}
  // 查询结果由请求的格式化器持有。
  ~RGWOp_Metadata_Get() override {}

  // 单键查询使用元数据读取能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("metadata", RGW_CAP_READ);
  }
  // 按分区选择处理器并读取条目。
  void execute(optional_yield y) override;
  // 自身信息查询也沿用此操作名。
  const char* name() const override { return "get_metadata"; }
};

// 用请求所有者标识补充查询键，沿用单键读取授权。
class RGWOp_Metadata_Get_Myself : public RGWOp_Metadata_Get {
public:
  // 请求所有者在执行阶段从请求状态取得。
  RGWOp_Metadata_Get_Myself() {}
  // 派生操作不额外持有用户对象。
  ~RGWOp_Metadata_Get_Myself() override {}

  // 填入所有者标识后复用普通查询。
  void execute(optional_yield y) override;
};

// 接收管理元数据更新，并区分已应用和跳过两种结果。
class RGWOp_Metadata_Put : public RGWRESTOp {
  // 按固定长度或分块传输把请求体收集到调用方缓冲链。
  int get_data(bufferlist& bl);
  // 保存响应头要返回的更新判定，未设置时省略该头。
  std::string update_status;
  // 接收版本跟踪器的读取版本，不能视作新写入版本。
  obj_version ondisk_version;
public:
  // 更新模式在读取请求参数时确定。
  RGWOp_Metadata_Put() {}
  // 响应状态与版本随操作实例释放。
  ~RGWOp_Metadata_Put() override {}

  // 写入管理元数据需要独立的写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("metadata", RGW_CAP_WRITE);
  }
  // 读完正文并完成签名校验后才向管理器提交。
  void execute(optional_yield y) override;
  // 用响应头保留无内容响应中的应用状态与版本。
  void send_response() override;
  // 将此请求标识为设置元数据。
  const char* name() const override { return "set_metadata"; }
  // 向框架报告管理接口专用的写入类型。
  RGWOpType get_type() override { return RGW_OP_ADMIN_SET_METADATA; }
};

// 按完整元数据键移除一个管理条目。
class RGWOp_Metadata_Delete : public RGWRESTOp {
public:
  // 删除目标在执行时由请求路径确定。
  RGWOp_Metadata_Delete() {}
  // 操作不持有后端条目句柄。
  ~RGWOp_Metadata_Delete() override {}

  // 条目删除与更新共用元数据写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("metadata", RGW_CAP_WRITE);
  }
  // 将后端移除结果交回请求框架。
  void execute(optional_yield y) override;
  // 区分移除条目与写入条目的操作记录。
  const char* name() const override { return "remove_metadata"; }
};

// 复用 S3 身份认证，按请求方法选择管理操作。
class RGWHandler_Metadata : public RGWHandler_Auth_S3 {
protected:
  // 根据自身查询标志和键参数选择读取范围。
  RGWOp *op_get() override;
  // 为本次更新单独保存版本及响应状态。
  RGWOp *op_put() override;
  // 将删除请求路由到元数据管理器。
  RGWOp *op_delete() override;

  // 无需读取普通对象 ACL，具体操作仍检查管理能力。
  int read_permissions(RGWOp*, optional_yield y) override {
    return 0;
  }
public:
  // 继承需要认证策略注册表的构造方式。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 通过基类接口释放元数据处理器。
  ~RGWHandler_Metadata() override = default;
};

// 将管理路径下的元数据资源交给专用请求处理器。
class RGWRESTMgr_Metadata : public RGWRESTMgr {
public:
  // 资源管理器本身不保留分页位置。
  RGWRESTMgr_Metadata() = default;
  // 请求状态由各次创建的处理器使用。
  ~RGWRESTMgr_Metadata() override = default;

  // 为匹配的资源创建使用当前认证策略的处理器。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state* const s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix) override {
    // 具体的元数据分区留到操作执行时解析。
    return new RGWHandler_Metadata(auth_registry);
  }
};
