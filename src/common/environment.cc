// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/environment.h"

#include <stdlib.h>
#include <strings.h>

// 缓冲区的 CEPH_BUFFER_TRACK 开关也使用这套环境变量判定。
bool get_env_bool(const char *key)
{
  // 借用进程环境中的字符串，仅在本次判断中读取。
  const char *val = getenv(key);
  // 未定义的开关默认关闭。
  if (!val)
    return false;
  // 三种英文关闭标记均忽略大小写，要求整个字符串匹配。
  if (strcasecmp(val, "off") == 0)
    return false;
  if (strcasecmp(val, "no") == 0)
    return false;
  if (strcasecmp(val, "false") == 0)
    return false;
  // 数字形式只认单字符零，不把多个零当成整数解析。
  if (strcasecmp(val, "0") == 0)
    return false;
  // 其余已设置的值包括空串都会开启开关。
  return true;
}

// 按整数前缀解释环境值，接口不另行报告转换错误。
int get_env_int(const char *key)
{
  const char *val = getenv(key);
  // 未设置时直接返回零，与显式设置为零无法区分。
  if (!val)
    return 0;
  // 转换允许前导空白和符号，也不检查数字后的剩余字符。
  int v = atoi(val);
  return v;
}
