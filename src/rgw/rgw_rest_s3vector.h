// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "rgw_rest.h"
#include "rgw_rest_s3.h"

// 接收主路由选出的 JSON POST，以路径中的操作名分派向量请求。
class RGWHandler_REST_s3Vector : public RGWHandler_REST {
  // 借用网关认证策略，实际身份由 S3 认证流程写入请求。
  const rgw::auth::StrategyRegistry& auth_registry;
  // 认证前预读正文供摘要计算，分派时移入唯一命中的操作。
  bufferlist bl_post_body;
  // 未识别操作名时返回空指针，由请求框架提前回包。
  RGWOp *op_post() override;

public:
  // 绑定服务级策略表，不在构造时读取客户端正文。
  explicit RGWHandler_REST_s3Vector(const rgw::auth::StrategyRegistry& auth_registry)
    : auth_registry(auth_registry) {}
  // 剩余缓冲区随处理器销毁，已移走的正文由操作持有。
  ~RGWHandler_REST_s3Vector() override = default;

  // 设置响应格式并在大小限制内读取正文和准备签名摘要。
  int init(rgw::sal::Driver* driver, req_state *s, rgw::io::BasicClient *cio) override;
  // 通过共享策略校验请求者身份。
  int authorize(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 从认证身份取得默认桶租户并校验名称。
  int postauth_init(optional_yield y) override;
  // 此钩子不加载普通桶权限，向量操作各自准备资源授权上下文。
  int read_permissions(RGWOp* op, optional_yield y) override { return 0; }
};
