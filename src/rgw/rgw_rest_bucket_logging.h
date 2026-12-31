// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "rgw_rest_s3.h"

// s3 compliant bucket logging handler factory
// S3 桶处理器按请求方法直接调用静态工厂，具体权限由各操作检查。
class RGWHandler_REST_BucketLogging_S3 : public RGWHandler_REST_S3 {
protected:
  // 该处理器自身不初始化额外的权限状态。
  int init_permissions(RGWOp* op, optional_yield y) override {return 0;}
  // 此处不再加载权限数据，静态工厂也不会执行这个钩子。
  int read_permissions(RGWOp* op, optional_yield y) override {return 0;}
  // 日志配置处理器不启用配额检查。
  bool supports_quota() override {return false;}
public:
  // 通过处理器基类销毁时沿用默认清理。
  virtual ~RGWHandler_REST_BucketLogging_S3() = default;
  // 创建读取源桶日志配置的操作。
  static RGWOp* create_get_op();
  // 创建从请求体启用、修改或关闭日志的操作。
  static RGWOp* create_put_op();
  // 创建按已存配置轮转日志对象的操作。
  static RGWOp* create_post_op();
};

