// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <memory>
#include <stdexcept>
#include "include/common_fwd.h"
#include "common/async/yield_context.h"

class DoutPrefixProvider;
class RGWHTTPArgs;
struct rgw_pubsub_s3_event;

// endpoint base class all endpoint  - types should derive from it
// 统一持久队列投递和请求内直接推送所用的端点接口。
class RGWPubSubEndpoint {
public:
  // 协议实现自行保存地址、连接标识和确认选项。
  RGWPubSubEndpoint() = default;
  // endpoint should not be copied
  // 禁止复制端点，连接状态由具体实现管理。
  RGWPubSubEndpoint(const RGWPubSubEndpoint&) = delete;
  const RGWPubSubEndpoint& operator=(const RGWPubSubEndpoint&) = delete;

  // 工厂把新端点的独占所有权交给调用者。
  typedef std::unique_ptr<RGWPubSubEndpoint> Ptr;

  // factory method for the actual notification endpoint
  // derived class specific arguments are passed in http args format
  // may throw a configuration_error if creation fails
  // 按地址协议选择实现，使用 HTTP 发送时须提供有效上下文。
  static Ptr create(const std::string& endpoint, const std::string& topic, const RGWHTTPArgs& args, CephContext* cct=nullptr);
 
  // this method is used in order to send notification and wait for completion 
  // in async manner via a coroutine when invoked in the frontend environment
  // 调用返回时已取得所选确认模式的结果，是否重试由上层决定。
  virtual int send(const DoutPrefixProvider* dpp,
                   const rgw_pubsub_s3_event& event,
                   optional_yield y) = 0;

  // present as string
  virtual std::string to_str() const = 0;
  
  // 允许独占指针经基类安全释放具体端点。
  virtual ~RGWPubSubEndpoint() = default;
  
  // exception object for configuration error
  // 让调用方区分端点配置异常与发送返回的负错误码。
  struct configuration_error : public std::logic_error {
    configuration_error(const std::string& what_arg) : 
      std::logic_error("pubsub endpoint configuration error: " + what_arg) {}
  };

  // init all supported endpoints
  // 在接受通知前启动已编入的协议管理器，任一失败返回假。
  static bool init_all(CephContext* cct);
  // shutdown all supported endpoints
  // 通知服务退出时统一关闭各协议共享的管理器。
  static void shutdown_all();

};

