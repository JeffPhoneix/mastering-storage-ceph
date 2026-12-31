/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#define dout_context cct
#define dout_subsys ceph_subsys_

#include "common/debug.h"
#include "common/errno.h"
#include "common/win32/registry.h"

// 先打开指定子键，再根据缺失原因和调用方意图决定是否创建。
RegistryKey::RegistryKey(CephContext *cct_, HKEY hRootKey, LPCTSTR strKey,
                         bool create_value): cct(cct_)
{
  // 即使只加载配置也申请完整访问权，权限不足可能导致打开失败。
  DWORD status = RegOpenKeyEx(hRootKey, strKey, 0, KEY_ALL_ACCESS, &hKey);

  // 保存映射时允许补建缺失子键，加载和枚举时只打开已有子键。
  if (status == ERROR_FILE_NOT_FOUND && create_value)
  {
    ldout(cct_, 10) << "Creating registry key: " << strKey << dendl;
    // 创建非易失子键，供服务重启后重新读取映射配置。
    status = RegCreateKeyEx(
        hRootKey, strKey, 0, NULL, REG_OPTION_NON_VOLATILE,
        KEY_ALL_ACCESS, NULL, &hKey, NULL);
  }

  // 以最后一次打开或创建操作的返回码判断构造结果。
  if (ERROR_SUCCESS != status) {
    // 加载方用此标志把缺键映射为负的 ENOENT，其他失败归为负的 EINVAL。
    if (ERROR_FILE_NOT_FOUND == status) {
      missingKey = true;
    } else {
      lderr(cct_) << "Error: " << win32_strerror(status)
                  << ". Could not open registry key: "
                  << strKey << dendl;
    }
  }
}

// 在对象离开作用域时关闭子键，根键仍归调用者管理。
RegistryKey::~RegistryKey() {
  // 未取得句柄时跳过释放。
  if (!hKey)
    return;

  // 关闭失败只记录系统错误，析构没有返回错误的通道。
  DWORD status = RegCloseKey(hKey);
  if (ERROR_SUCCESS != status) {
    derr << "Error: " << win32_strerror(status)
         << ". Could not close registry key." << dendl;
  } else {
    // 只有关闭成功才清空保存的句柄。
    hKey = NULL;
  }
}

// 删除映射配置时显式选择注册表的 64 位视图。
int RegistryKey::remove(CephContext *cct_, HKEY hRootKey, LPCTSTR strKey)
{
  DWORD status = RegDeleteKeyEx(hRootKey, strKey, KEY_WOW64_64KEY, 0);

  // 重复删除时目标已经消失，仍满足移除配置的要求。
  if (status == ERROR_FILE_NOT_FOUND)
  {
    ldout(cct_, 20) << "Registry key : " << strKey
                    << " does not exist." << dendl;
    return 0;
  }

  // 其他删除错误保留在日志中，对外统一返回负的 EINVAL。
  if (ERROR_SUCCESS != status) {
    lderr(cct_) << "Error: " << win32_strerror(status)
                << ". Could not delete registry key: "
                << strKey << dendl;
    return -EINVAL;
  }

  return 0;
}

// 映射配置逐项写完后显式刷新，以便系统崩溃后恢复。
int RegistryKey::flush() {
  DWORD status = RegFlushKey(hKey);
  // 刷新失败会让保存方报错，已经写入的各项不会在这里回滚。
  if (ERROR_SUCCESS != status) {
    derr << "Error: " << win32_strerror(status)
         << ". Could not flush registry key." << dendl;
    return -EINVAL;
  }

  return 0;
}

// 将单个数值按 REG_DWORD 的固定宽度写入子键。
int RegistryKey::set(LPCTSTR lpValue, DWORD data)
{
  DWORD status = RegSetValueEx(hKey, lpValue, 0, REG_DWORD,
                               (LPBYTE)&data, sizeof(DWORD));
  // 任一数值写入失败都会让保存方的短路表达式跳过后续写入和刷新。
  if (ERROR_SUCCESS != status) {
    derr << "Error: " << win32_strerror(status)
         << ". Could not set registry value: " << (char*)lpValue << dendl;
    return -EINVAL;
  }

  return 0;
}

// 将映射路径、命令行等窄字符串写入指定值名。
int RegistryKey::set(LPCTSTR lpValue, std::string data)
{
  // 传入的字节数不包含 c_str 末尾的空字符，读取端需要自行保证终止。
  DWORD status = RegSetValueEx(hKey, lpValue, 0, REG_SZ,
                               (LPBYTE)data.c_str(), data.length());
  // 写入失败时向保存方返回负的 EINVAL，之前的值可能已经更新。
  if (ERROR_SUCCESS != status) {
    derr << "Error: " << win32_strerror(status)
         << ". Could not set registry value: "
         << (char*)lpValue << dendl;
    return -EINVAL;
  }
  return 0;
}

// 持久映射标志沿用整数查询的错误约定。
int RegistryKey::get(LPCTSTR lpValue, bool& value)
{
  DWORD value_dw = 0;
  // 先读入局部整数，避免查询失败时把原配置误改为假。
  int r = get(lpValue, value_dw);
  // 查询成功后才把任意非零整数折算为真。
  if (!r) {
    value = !!value_dw;
  }
  return r;
}

// 用固定大小的局部缓冲区读取数值，成功后才交给调用者。
int RegistryKey::get(LPCTSTR lpValue, DWORD& value)
{
  DWORD data;
  // 输入容量按字节计，查询还会写回实际类型和长度。
  DWORD size = sizeof(data);
  DWORD type = REG_DWORD;
  // 类型参数接收查询结果，此处没有进一步核验类型和实际宽度。
  DWORD status = RegQueryValueEx(hKey, lpValue, NULL,
                                 &type, (LPBYTE)&data, &size);
  // 包括缓冲区不足在内的查询错误均直接返回，不扩容重读数值。
  if (ERROR_SUCCESS != status) {
    derr << "Error: " << win32_strerror(status)
         << ". Could not get registry value: "
         << (char*)lpValue << dendl;
    return -EINVAL;
  }
  value = data;

  return 0;
}

// 字符串查询先探测所需字节数，容量不足时再读一次。
int RegistryKey::get(LPCTSTR lpValue, std::string& value)
{
  std::string data{""};
  DWORD size = 0;
  DWORD type = REG_SZ;
  // 以零容量发起查询，空值可能直接成功。
  DWORD status = RegQueryValueEx(hKey, lpValue, NULL, &type,
                                 (LPBYTE)data.c_str(), &size);
  // 只有明确报告空间不足才按返回的字节数扩大字符串。
  if (ERROR_MORE_DATA == status) {
    data.resize(size);
    // 两次查询之间值可能变化，再次变大时不会循环重试。
    status = RegQueryValueEx(hKey, lpValue, NULL, &type,
                             (LPBYTE)data.c_str(), &size);
  }

  // 最终查询失败保留调用方旧值，映射配置加载方未逐项检查返回码。
  if (ERROR_SUCCESS != status) {
    derr << "Error: " << win32_strerror(status)
         << ". Could not get registry value: "
         << (char*)lpValue << dendl;
    return -EINVAL;
  }
  // 按空字符截止复制，若值内嵌空字符则只保留前缀。
  value.assign(data.c_str());

  return 0;
}
