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


// 封装一个注册表子键，映射配置按设备路径分别保存。
class RegistryKey {
public:
  // 借用上下文和根键，只有允许创建且子键缺失时才尝试新建。
  RegistryKey(CephContext *cct_, HKEY hRootKey, LPCTSTR strKey, bool create_value);
  // 析构释放已打开的子键，要求持久化时需另调 flush。
  ~RegistryKey();

  // 按根键和相对路径删除子键，目标已不存在也算成功。
  static int remove(CephContext *cct_, HKEY hRootKey, LPCTSTR strKey);

  // 请求将注册表更改写入存储，失败返回负的 EINVAL。
  int flush();

  // 以四字节整数保存进程号或持久映射标志。
  int set(LPCTSTR lpValue, DWORD data);
  // 按字符串字节长度写入命名值，不额外计入终止符。
  int set(LPCTSTR lpValue, std::string data);

  // 读取整数标志并将非零值归为真，失败保留原值。
  int get(LPCTSTR lpValue, bool& value);
  // 用一个 DWORD 的空间读取命名值，查询成功才写回。
  int get(LPCTSTR lpValue, DWORD& value);
  // 按查询得到的容量读取字符串，失败不覆盖调用者的配置。
  int get(LPCTSTR lpValue, std::string& value);

  // 调用者先检查子键句柄是否可用，再访问各项配置。
  HKEY hKey = NULL;
  // 仅标识子键未找到，供加载方区分缺失与其他打开失败。
  bool missingKey = false;

private:
  // 借用的日志上下文需覆盖子键关闭阶段。
  CephContext *cct;
};
