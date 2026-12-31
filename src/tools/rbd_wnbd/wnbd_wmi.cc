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

#include "wnbd_wmi.h"

#include "common/debug.h"
#include "common/win32/wstring.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd-wnbd: "

// Initializes the COM library for use by the calling thread using
// COINIT_MULTITHREADED.
// 为监视线程初始化 COM，并在首次设置时配置进程级调用安全参数。
static HRESULT co_initialize_basic()
{
  dout(10) << "initializing COM library" << dendl;

  // 监视线程使用多线程单元模式访问 WMI。
  HRESULT hres = CoInitializeEx(0, COINIT_MULTITHREADED);
  // 线程初始化失败就不能继续建立 WMI 连接。
  if (FAILED(hres)) {
    derr << "CoInitializeEx failed. HRESULT: " << hres << dendl;
    return hres;
  }

  // CoInitializeSecurity must be called once per process.
  // 此标志跨实例共享，实例自己的锁没有覆盖其他实例。
  static bool com_security_flags_set = false;

  // 只有之前未成功设置进程安全参数时才发起调用。
  if (!com_security_flags_set) {
    // 采用默认认证级别并允许服务模拟调用方身份。
    hres = CoInitializeSecurity(
      NULL, -1, NULL, NULL,
      RPC_C_AUTHN_LEVEL_DEFAULT,
      RPC_C_IMP_LEVEL_IMPERSONATE,
      NULL,
      EOAC_NONE,
      NULL);
    // 安全设置失败时回退本线程刚完成的初始化。
    if (FAILED(hres)) {
      derr << "CoInitializeSecurity failed. HRESULT: " << hres << dendl;
      // 在上交错误前配平成功的线程初始化。
      CoUninitialize();
      return hres;
    }

    // 仅成功后标记，失败不会阻止下一次尝试。
    com_security_flags_set = true;
  }

  return 0;
}

// co_uninitialize must be called once for every successful
// co_initialize_basic call. Any WMI objects (including connections,
// event subscriptions, etc) must be released beforehand.
// 在监视线程释放 WMI 对象后配平 COM 使用次数。
static void co_uninitialize()
{
  dout(10) << "closing COM library" << dendl;
  CoUninitialize();
}

// 为当前实例记录本线程是否需要在退出时清理。
HRESULT COMBootstrapper::initialize()
{
  // 同一实例的初始化互斥，此锁不参与 cleanup。
  std::unique_lock l{init_lock};

  // 调用线程级初始化并按需完成进程级设置。
  HRESULT hres = co_initialize_basic();
  // 成功后才允许析构路径执行反初始化。
  if (!FAILED(hres)) {
    initialized = true;
  }
  return hres;
}

// 监视线程退出时按初始化记录释放 COM。
void COMBootstrapper::cleanup()
{
  // 跳过初始化失败或已经清理的实例。
  if (initialized) {
    // 在同一线程配平初始化，随后清除标记避免重复释放。
    co_uninitialize();
    initialized = false;
  }
}

// 释放连接已取得的接口，兼容中途建连失败。
void WmiConnection::close()
{
  dout(20) << "closing wmi conn: " << this
      << ", svc: " << wbem_svc
      << ", loc: " << wbem_loc << dendl;
  // 若已取得服务代理，先释放它并清空成员。
  if (wbem_svc != NULL) {
    wbem_svc->Release();
    wbem_svc = NULL;
  }
  // 即使服务连接失败也可能已经创建定位器。
  if (wbem_loc != NULL) {
    wbem_loc->Release();
    wbem_loc = NULL;
  }
}

// 建立供事件订阅使用的 WMI 服务代理。
HRESULT WmiConnection::initialize()
{
  // 在进程内创建定位器，作为访问命名空间的入口。
  HRESULT hres = CoCreateInstance(
    CLSID_WbemLocator, 0, CLSCTX_INPROC_SERVER,
    IID_IWbemLocator, (LPVOID*)&wbem_loc);
  // 定位器不可用时直接交回系统错误。
  if (FAILED(hres)) {
    derr << "CoCreateInstance failed. HRESULT: " << hres << dendl;
    return hres;
  }

  // 用当前身份连接指定命名空间，启用连接等待上限。
  hres = wbem_loc->ConnectServer(
    _bstr_t(ns.c_str()).GetBSTR(), NULL, NULL, NULL,
    WBEM_FLAG_CONNECT_USE_MAX_WAIT, NULL, NULL,
    &wbem_svc);
  // 建连失败保留已取得的定位器供关闭时释放。
  if (FAILED(hres)) {
    derr << "Could not connect to WMI service. HRESULT: " << hres << dendl;
    return hres;
  }

  // 即使调用未报错，也要拒绝没有服务代理的结果。
  if (!wbem_svc) {
    hres = MAKE_HRESULT(SEVERITY_ERROR, FACILITY_WIN32,
                        ERROR_INVALID_HANDLE);
    derr << "WMI connection failed, no WMI service object received." << dendl;
    return hres;
  }

  // 为后续服务调用设置 Windows 认证和模拟级别。
  hres = CoSetProxyBlanket(
    wbem_svc, RPC_C_AUTHN_WINNT, RPC_C_AUTHZ_NONE, NULL,
    RPC_C_AUTHN_LEVEL_CALL, RPC_C_IMP_LEVEL_IMPERSONATE, NULL, EOAC_NONE);
  // 代理设置失败也返回失败状态，订阅方不会继续查询。
  if (FAILED(hres)) {
    derr << "CoSetProxyBlanket failed. HRESULT:" << hres << dendl;
  }

  return hres;
}

HRESULT get_property_str(
  IWbemClassObject* cls_obj,
  const std::wstring& property,
  std::wstring& value)
{
  VARIANT vt_prop;
  VariantInit(&vt_prop);
  HRESULT hres = cls_obj->Get(property.c_str(), 0, &vt_prop, 0, 0);
  if (!FAILED(hres)) {
    VARIANT vt_bstr_prop;
    VariantInit(&vt_bstr_prop);
    hres = VariantChangeType(&vt_bstr_prop, &vt_prop, 0, VT_BSTR);
    if (!FAILED(hres)) {
      value = vt_bstr_prop.bstrVal;
    }
    VariantClear(&vt_bstr_prop);
  }
  VariantClear(&vt_prop);

  if (FAILED(hres)) {
    derr << "Could not get WMI property: " << to_string(property)
         << ". HRESULT: " << hres << dendl;
  }
  return hres;
}

HRESULT get_property_int(
  IWbemClassObject* cls_obj,
  const std::wstring& property,
  uint32_t& value)
{
  VARIANT vt_prop;
  VariantInit(&vt_prop);
  HRESULT hres = cls_obj->Get(property.c_str(), 0, &vt_prop, 0, 0);
  if (!FAILED(hres)) {
    VARIANT vt_uint_prop;
    VariantInit(&vt_uint_prop);
    hres = VariantChangeType(&vt_uint_prop, &vt_prop, 0, VT_UINT);
    if (!FAILED(hres)) {
      value = vt_uint_prop.intVal;
    }
    VariantClear(&vt_uint_prop);
  }
  VariantClear(&vt_prop);

  if (FAILED(hres)) {
    derr << "Could not get WMI property: " << to_string(property)
         << ". HRESULT: " << hres << dendl;
  }
  return hres;
}

// 先建立连接，再向 WMI 请求可逐次拉取事件的枚举器。
HRESULT WmiSubscription::initialize()
{
  // 初始化订阅持有的命名空间连接。
  HRESULT hres = conn.initialize();
  // 连接失败时没有可提交查询的代理。
  if (FAILED(hres)) {
    derr << "Could not create WMI connection" << dendl;
    return hres;
  }

  // 提交只向前枚举的通知查询，实际等待发生在 next。
  hres = conn.wbem_svc->ExecNotificationQuery(
    _bstr_t(L"WQL").GetBSTR(),
    _bstr_t(query.c_str()).GetBSTR(),
    WBEM_FLAG_FORWARD_ONLY | WBEM_FLAG_RETURN_IMMEDIATELY,
    NULL,
    &event_enum);

  // 查询失败返回监视循环，由其延时后重建订阅。
  if (FAILED(hres)) {
    derr << "Notification query failed, unable to subscribe to "
         << "WMI events. HRESULT: " << hres << dendl;
  } else {
    dout(20) << "wmi subscription initialized: " << this
      << ", event enum: " << event_enum
      << ", conn: " << &conn << ", conn svc: " << conn.wbem_svc << dendl;
  }

  return hres;
}

// 关闭当前事件流，连接对象有独立的释放路径。
void WmiSubscription::close()
{
  dout(20) << "closing wmi subscription: " << this
    << ", event enum: " << event_enum << dendl;
  // 仅在取得枚举器后释放引用，并清空指针防止重复释放。
  if (event_enum != NULL) {
    event_enum->Release();
    event_enum = NULL;
  }
}

// 将调用方的等待时限和对象数量传给事件枚举器。
HRESULT WmiSubscription::next(
  long timeout,
  ULONG count,
  IWbemClassObject **objects,
  ULONG *returned)
{
 // 未建立订阅时返回无效句柄错误，让外层进入重建分支。
 if (!event_enum) {
    HRESULT hres = MAKE_HRESULT(
      SEVERITY_ERROR, FACILITY_WIN32,
      ERROR_INVALID_HANDLE);
    derr << "WMI subscription uninitialized." << dendl;
    return hres;
  }

  // 等待时间按毫秒传入，实际取得的对象数通过 returned 回传。
  HRESULT hres = event_enum->Next(timeout, count, objects, returned);
  // 失败状态与超时未取得对象分开，由调用者结合数量判断。
  if (FAILED(hres)) {
    derr << "Unable to retrieve WMI events. HRESULT: "
         << hres << dendl;
  }
  return hres;
}

// 构造只关注 WNBD 虚拟 SCSI 适配器的事件订阅。
WmiSubscription subscribe_wnbd_adapter_events(
  uint32_t interval)
{
  std::wostringstream query_stream;
  // 按秒指定轮询间隔，以控制器类型和描述筛选实例操作事件。
  query_stream
    << L"SELECT * FROM __InstanceOperationEvent "
    << L"WITHIN " << interval
    << L"WHERE TargetInstance ISA 'Win32_ScsiController' "
    << L"AND TargetInstance.Description="
    << L"'WNBD SCSI Virtual Adapter'";

  // 返回查询配置，监视线程稍后显式初始化连接和枚举器。
  return WmiSubscription(L"root\\cimv2", query_stream.str());
}
