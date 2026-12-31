/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/compat.h"
#include "common/ceph_context.h"

// 把 Windows 服务管理器的静态入口转接到一个具体服务实例。
class ServiceBase {

public:
  // 借用上下文并准备启动中的初始状态。
  ServiceBase(CephContext *cct_);
  // 可经基类指针析构，服务停止工作由控制回调触发。
  virtual ~ServiceBase() {};

  // 调用者需在阻塞分派期间保持实例有效，返回值反映分派器调用结果。
  static int initialize(ServiceBase *service);
protected:
  // 服务主入口负责注册控制回调并调用派生类启动逻辑。
  static void run();
  // 按系统请求选择手动停止或关机路径。
  static void control_handler(DWORD request);

  // 启动失败清理时可忽略关机钩子错误，默认失败则恢复原状态。
  void shutdown(bool ignore_errors = false);
  // 普通停止失败后重新报告先前状态。
  void stop();

  // 更新本地状态并尝试上报，未指定退出码时报告无错误。
  void set_status(DWORD current_state, DWORD exit_code = NO_ERROR);

  /* Subclasses should implement the following service hooks. */
  // 返回零才上报运行中，非零会触发关机清理。
  virtual int run_hook() = 0;
  /* Invoked when the service is requested to stop. */
  // 返回零表示停止完成，失败时基类只恢复状态值。
  virtual int stop_hook() = 0;
  /* Invoked when the system is shutting down. */
  // 处理系统关机，也用于启动中途失败后的清理。
  virtual int shutdown_hook() = 0;

  // 上下文供服务主入口和控制回调记录错误，实例不接管其所有权。
  CephContext *cct;

private:
  /* A handle used when reporting the current status. */
  // 注册控制处理函数后取得，供后续状态上报使用。
  SERVICE_STATUS_HANDLE hstatus;
  /* The current service status. */
  // 保存最近请求上报的状态，停止前从这里取回退值。
  SERVICE_STATUS status;

  /* singleton service instance */
  // 静态回调共享的借用指针，初始化时赋值，分派结束后未清空。
  static ServiceBase *s_service;
};
