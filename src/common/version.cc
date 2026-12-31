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

#include "common/version.h"

#include <stdlib.h>
#include <sstream>

#include "ceph_ver.h"
#include "common/ceph_strings.h"

// 外层先展开构建宏，内层再将展开后的修订标识转为字符串字面量。
#define _STR(x) #x
#define STRINGIFY(x) _STR(x)

// 系统信息采集把此返回值单独保存为短版本字段。
const char *ceph_version_to_str()
{
  char* debug_version_for_testing = getenv("ceph_debug_version_for_testing");
  if (debug_version_for_testing) {
    return debug_version_for_testing;
  } else {
    // 没有环境覆盖时直接借用构建时嵌入的版本字符串。
    return CEPH_GIT_NICE_VER;
  }
}

// 发行代号由编译时发行编号查得，与短版本字段独立。
const char *ceph_release_to_str(void)
{
  return ceph_release_name(CEPH_RELEASE);
}

// 将构建时的 Git 修订标识展开为静态字符串，运行时无需访问仓库。
const char *git_version_to_str(void)
{
  return STRINGIFY(CEPH_GIT_VER);
}

// 读取编译期厂商后缀，空串表示构建方没有附加版本。
static const char *get_ceph_vendor_release(void)
{
  return CEPH_VENDOR_RELEASE;
}

// 拼出完整构建信息，OSD 创建存储时也会把它写入元数据。
std::string const pretty_version_to_str(void)
{
  std::ostringstream oss;
  // 直接使用构建版本，短版本的环境覆盖不会改变这里记录的内容。
  oss << "ceph version " << CEPH_GIT_NICE_VER
      << " (" << STRINGIFY(CEPH_GIT_VER) << ") "
      << ceph_release_name(CEPH_RELEASE)
      << " (" << CEPH_RELEASE_TYPE << " - "
      << CEPH_BUILD_TYPE << ")"
#ifdef WITH_CRIMSON
      << " (crimson)"
#endif
      ;
  // 构建类型及可选的 Crimson 标记之后才追加厂商信息。
  const char *vendor_release = get_ceph_vendor_release();
  // 仅在后缀非空时写入引导词，避免末尾留下孤立的 release。
  if (vendor_release[0] != '\0') {
    oss << " release " << vendor_release;
  }
  // 返回拥有自身存储的字符串，局部输出流可随函数退出销毁。
  return oss.str();
}

// 发布阶段由构建宏单独提供，无需从完整说明中拆取。
const char *ceph_release_type(void)
{
  return CEPH_RELEASE_TYPE;
}
