/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2019 SUSE LLC
 * Copyright (C) 2022 Cloudbase Solutions
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once
#include <comutil.h>

#define _WIN32_DCOM
#include <wbemcli.h>

#include <string>
#include <vector>

#include "common/ceph_mutex.h"

// Convenience helper for initializing and cleaning up the
// Windows COM library using "COINIT_MULTITHREADED" concurrency mode.
// Any WMI objects (including connections, event subscriptions, etc)
// must be released before the COM library gets closed.
// 监视线程用此对象配对 COM 初始化与退出，订阅须先销毁。
class COMBootstrapper
{
private:
  // 记录本实例是否需要执行一次反初始化。
  bool initialized = false;

  // 锁仅串行化同一实例的初始化调用，不覆盖其他实例或清理。
  ceph::mutex init_lock = ceph::make_mutex("COMBootstrapper::InitLocker");

public:
  // 在调用线程准备 COM，失败时返回对应 HRESULT。
  HRESULT initialize();
  // 在初始化线程上释放已取得的 COM 使用权。
  void cleanup();

  // 监视线程离开作用域时补做清理。
  ~COMBootstrapper()
  {
    cleanup();
  }
};

// 持有指定 WMI 命名空间的定位器和服务代理。
class WmiConnection
{
private:
  // 保存连接时传给定位器的宽字符命名空间。
  std::wstring ns;
public:
  // 定位器用于建立服务连接，关闭时释放。
  IWbemLocator* wbem_loc;
  // 订阅通过此代理发出通知查询。
  IWbemServices* wbem_svc;

  // 构造只保存目标，初始化前两个接口均为空。
  WmiConnection(std::wstring ns)
    : ns(ns)
    , wbem_loc(nullptr)
    , wbem_svc(nullptr)
  {
  }
  // 析构时也回收只完成部分初始化的接口。
  ~WmiConnection()
  {
    close();
  }

  // 创建定位器、连接服务并设置代理调用身份。
  HRESULT initialize();
  // 释放非空服务代理和定位器并清空指针。
  void close();
};

HRESULT get_property_str(
  IWbemClassObject* cls_obj,
  const std::wstring& property,
  std::wstring& value);
HRESULT get_property_int(
  IWbemClassObject* cls_obj,
  const std::wstring& property,
  uint32_t& value);

// 用一条通知查询和独立连接为监视线程提供事件流。
class WmiSubscription
{
private:
  // 保存稍后提交的 WQL 语句。
  std::wstring query;

  // 订阅持有连接，成员析构负责关闭该连接。
  WmiConnection conn;
  // 查询成功后持有事件枚举器，关闭订阅时释放。
  IEnumWbemClassObject *event_enum;

public:
  // 先记录命名空间和查询，尚未开始接收事件。
  WmiSubscription(std::wstring ns, std::wstring query)
    : query(query)
    , conn(WmiConnection(ns))
    , event_enum(nullptr)
  {
  }
  // 先释放事件枚举器，再由成员析构关闭连接。
  ~WmiSubscription()
  {
    close();
  }

  // 建连并提交查询，失败结果交给监视循环决定重建。
  HRESULT initialize();
  // 只释放事件枚举器，不主动关闭连接成员。
  void close();

  // IEnumWbemClassObject::Next wrapper
  // 按毫秒等待至多指定数量的对象，调用者检查实际数量并释放对象。
  HRESULT next(
    long timeout,
    ULONG count,
    IWbemClassObject **objects,
    ULONG *returned);
};

// 按秒设置适配器查询间隔，返回尚待初始化的订阅。
WmiSubscription subscribe_wnbd_adapter_events(uint32_t interval);
