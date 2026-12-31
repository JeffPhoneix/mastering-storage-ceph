// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>

#include <boost/asio/io_context.hpp>

#include "rgw_frontend.h"
// 每次受保护的流操作默认等待 65000 毫秒。
#define REQUEST_TIMEOUT 65000

// 将 Beast 监听器接入网关统一的启动、暂停和停止接口。
class RGWAsioFrontend : public RGWFrontend {
  // 具体连接和调度状态只在实现文件中定义。
  class Impl;
  // 前端独占实现对象，销毁前需让共享事件循环结束对它的访问。
  std::unique_ptr<Impl> impl;
public:
  // 借用进程环境、配置、调度上下文和公共事件循环。
  RGWAsioFrontend(RGWProcessEnv& env, RGWFrontendConfig* conf,
		  rgw::dmclock::SchedulerCtx& sched_ctx,
		  boost::asio::io_context& io_context);
  // 在实现类型完整的源文件中释放它。
  ~RGWAsioFrontend() override;

  // 解析监听参数并启动接收协程，失败返回负错误码。
  int init() override;
  // 兼容统一启动流程，接收循环已由初始化阶段提交。
  int run() override;
  // 停止监听并按配置决定是否先等待在途请求。
  void stop() override;
  // 确认已发起停止，公共线程池由 AppMain 等待。
  void join() override;

  // 配置替换前暂停接收并尝试独占请求处理区。
  void pause_for_new_config() override;
  // 解除暂停并在保留的监听器上重启接收。
  void unpause_with_new_config() override;
};
