// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Robin H. Johnson <robin.johnson@dreamhost.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "rgw_rest_s3.h"

// 网站入口沿用 S3 身份处理，将目录和错误页请求转成对象读取。
class RGWHandler_REST_S3Website : public RGWHandler_REST_S3 {
  // 保存改写前的键名，供错误重定向规则匹配原始路径。
  std::string original_object_name; // object name before retarget()
  // 解码并探测去掉末尾斜杠的对象，加载失败视为未找到。
  bool web_dir() const;
protected:
  // 保留原操作，按网站配置更换目标对象或返回重定向。
  int retarget(RGWOp *op, RGWOp **new_op, optional_yield y) override;
  // TODO: this should be virtual I think, and ensure that it's always
  // overridden, but that conflates that op_get/op_head are defined in this
  // class and call this; and don't need to be overridden later.
  // 派生类按是否需要正文创建读取操作，基类没有默认目标。
  virtual RGWOp *get_obj_op(bool get_data) { return NULL; }
  // GET 需要读取网站对象正文。
  RGWOp *op_get() override;
  // HEAD 复用对象操作但不请求正文。
  RGWOp *op_head() override;
  // Only allowed to use GET+HEAD
  // 网站端点不提供上传操作。
  RGWOp *op_put() override { return NULL; }
  // 删除方法没有可分派的操作。
  RGWOp *op_delete() override { return NULL; }
  // 网站路径不进入普通对象 POST 流程。
  RGWOp *op_post() override { return NULL; }
  // 禁止通过网站入口复制对象。
  RGWOp *op_copy() override { return NULL; }
  // 此入口也不创建预检操作。
  RGWOp *op_options() override { return NULL; }

  // 错误页重新校验读取权限并沿用原状态，实际入口通过普通 GET 创建操作并手动清空条件。
  int serve_errordoc(const DoutPrefixProvider *dpp, int http_ret, const std::string &errordoc_key, optional_yield y);
public:
  // 沿用普通 S3 处理器的认证策略构造方式。
  using RGWHandler_REST_S3::RGWHandler_REST_S3;
  // 原始键名随请求处理器释放。
  ~RGWHandler_REST_S3Website() override = default;

  // 初始化时先保存原始键名，再交给 S3 基类。
  int init(rgw::sal::Driver* driver, req_state *s, rgw::io::BasicClient* cio) override;
  // 根据错误状态和原始键检查重定向，再尝试配置的错误文档。
  int error_handler(int err_no, std::string *error_content, optional_yield y) override;
};

// 未解析出桶名时选用服务级网站处理器。
class RGWHandler_REST_Service_S3Website : public RGWHandler_REST_S3Website {
protected:
  // 服务路径也创建网站对象读取操作，正文开关由请求方法传入。
  RGWOp *get_obj_op(bool get_data) override;
public:
  // 继承网站入口的认证初始化方式。
  using RGWHandler_REST_S3Website::RGWHandler_REST_S3Website;
  ~RGWHandler_REST_Service_S3Website() override = default;
};

// 路径已指定对象时使用此处理器。
class RGWHandler_REST_Obj_S3Website : public RGWHandler_REST_S3Website {
protected:
  // 按 GET 或 HEAD 的正文需求创建网站读取操作。
  RGWOp *get_obj_op(bool get_data) override;
public:
  // 从网站基类接收请求所用的认证策略。
  using RGWHandler_REST_S3Website::RGWHandler_REST_S3Website;
  ~RGWHandler_REST_Obj_S3Website() override = default;
};

/* The cross-inheritance from Obj to Bucket is deliberate!
 * S3Websites do NOT support any bucket operations
 */
// 只有桶名的路径仍按网站对象处理，不分派桶列表。
class RGWHandler_REST_Bucket_S3Website : public RGWHandler_REST_S3Website {
protected:
  // 为后续首页键改写创建对象读取操作。
  RGWOp *get_obj_op(bool get_data) override;
public:
  // 复用网站处理器的构造参数。
  using RGWHandler_REST_S3Website::RGWHandler_REST_S3Website;
  ~RGWHandler_REST_Bucket_S3Website() override = default;
};

// 网站路由先按 HTML 初始化，再依据桶名和对象是否为空选处理器。
class RGWRESTMgr_S3Website : public RGWRESTMgr {
  // 允许 S3 主路由对网站请求继续查找资源。
  friend class RGWRESTMgr_S3; // for protected get_resource_mgr()
public:
  // 请求头解析失败时返回空指针，否则分派至服务、桶或对象层。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
                               req_state* s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix) override;
};

// TODO: do we actually need this?
// 网站读取扩展普通对象响应，支持对象属性指定的重定向。
class  RGWGetObj_ObjStore_S3Website : public RGWGetObj_ObjStore_S3
{
  // 错误页处理器可直接清除读取操作的范围与条件字段。
  friend class RGWHandler_REST_S3Website;
private:
   // 仅显式设置此标志时才走下方忽略条件的参数分支。
   bool is_errordoc_request;
public:
  // 普通网站对象默认沿用原请求的条件参数。
  RGWGetObj_ObjStore_S3Website() : is_errordoc_request(false) {}
  // 显式构造时由调用者决定是否屏蔽原对象的读取条件。
  explicit RGWGetObj_ObjStore_S3Website(bool is_errordoc_request) : is_errordoc_request(false) { this->is_errordoc_request = is_errordoc_request; }
  ~RGWGetObj_ObjStore_S3Website() override {}
  // 出错时转给普通对象错误入口，它会以空缓冲区回调数据响应方法。
  int send_response_data_error(optional_yield y) override;
  // 对象带网站跳转属性时发送重定向，否则按偏移和长度输出数据。
  int send_response_data(bufferlist& bl, off_t ofs, off_t len) override;
  // We override RGWGetObj_ObjStore::get_params here, to allow ignoring all
  // conditional params for error pages.
  // 根据操作标志决定是否解析原始请求中的条件头。
  int get_params(optional_yield y) override {
      // 错误页模式跳过普通参数解析，防止原对象的条件约束替代页面。
      if (is_errordoc_request) {
        // 清除范围限制，避免只返回错误文档的一段。
        range_str = NULL;
        // 不继承对原对象修改时间的两个条件。
        if_mod = NULL;
        if_unmod = NULL;
        // 同时清除实体标签的匹配与排除条件。
        if_match = NULL;
        if_nomatch = NULL;
        // 条件清理完毕即返回，避免基类重新读取这些头。
        return 0;
      } else {
        // 普通网站对象仍按 S3 规则解析范围与条件。
        return RGWGetObj_ObjStore_S3::get_params(y);
      }
  }
  // 记录实际 HTTP 方法，区分网站对象和普通 S3 对象访问。
  std::string canonical_name() const override { return fmt::format("WEBSITE.{}.OBJECT", s->info.method); }
};
