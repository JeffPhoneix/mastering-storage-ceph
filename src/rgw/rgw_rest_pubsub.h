// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "rgw_rest_s3.h"

// s3 compliant notification handler factory
// 桶通知操作既可由此处理器创建，也可由通用 S3 桶路由直接构造。
class RGWHandler_REST_PSNotifs_S3 : public RGWHandler_REST_S3 {
protected:
  // 此处理器不额外初始化资源权限，具体操作仍执行权限检查。
  int init_permissions(RGWOp* op, optional_yield y) override {return 0;}
  // 跳过处理器层的权限读取，操作按桶动作鉴权。
  int read_permissions(RGWOp* op, optional_yield y) override {return 0;}
  // 配置通知不计入对象上传配额检查。
  bool supports_quota() override {return false;}
  // 创建读取单条或全部桶通知的操作。
  RGWOp* op_get() override;
  // 创建解析通知配置文档的写操作。
  RGWOp* op_put() override;
  // 创建按通知标识或整桶删除的操作。
  RGWOp* op_delete() override;
public:
  // 沿用 S3 处理器的请求构造参数。
  using RGWHandler_REST_S3::RGWHandler_REST_S3;
  // 支持经处理器基类释放实例。
  virtual ~RGWHandler_REST_PSNotifs_S3() = default;
  // following are used to generate the operations when invoked by another REST handler
  // 供通用桶 GET 路由复用查询操作。
  static RGWOp* create_get_op();
  // 供通用桶 PUT 路由复用配置操作。
  static RGWOp* create_put_op();
  // 供通用桶 DELETE 路由复用删除操作。
  static RGWOp* create_delete_op();
};

// AWS compliant topics handler factory
// 按表单动作分派主题管理请求，身份由 S3 认证策略解析。
class RGWHandler_REST_PSTopic_AWS : public RGWHandler_REST {
  // 借用网关提供的认证策略注册表。
  const rgw::auth::StrategyRegistry& auth_registry;
  // 暂存路由已读取的请求体，写操作转发时仍需原文。
  bufferlist bl_post_body;
protected:
  // 查动作表后把请求体移交给选中的操作工厂。
  RGWOp* op_post() override;
public:
  // 接管请求体并保留策略引用，避免再次读取输入流。
  RGWHandler_REST_PSTopic_AWS(const rgw::auth::StrategyRegistry& _auth_registry,
                              bufferlist bl_post_body)
    :  auth_registry(_auth_registry), bl_post_body(std::move(bl_post_body)) {}
  // 未移交的请求体随处理器释放。
  virtual ~RGWHandler_REST_PSTopic_AWS() = default;
  // 认证后无需再解析桶或对象路径。
  int postauth_init(optional_yield) override { return 0; }
  // 复用 S3 身份认证并拒绝匿名主题请求。
  int authorize(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 供已构造请求状态的路由判断是否接管动作。
  static bool action_exists(const req_state* s);
  // 仅凭请求参数即可判断动作是否有对应工厂。
  static bool action_exists(const req_info& info);
};

