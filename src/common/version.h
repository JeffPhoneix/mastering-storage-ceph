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

#ifndef CEPH_COMMON_VERSION_H
#define CEPH_COMMON_VERSION_H

#include <string>

// Return a string describing the Ceph version
// 返回借用的短版本字符串，需跨环境变化保留时应复制内容。
const char *ceph_version_to_str();

// Return a string with the Ceph release
// 按编译时发行编号返回发行代号，调用方无需释放。
const char *ceph_release_to_str(void);

// Return a string describing the git version
// 返回构建所用 Git 修订标识的字符串形式。
const char *git_version_to_str(void);

// Return a formatted string describing the ceph and git versions
// 返回独立的完整构建说明，可直接存入守护进程元数据。
std::string const pretty_version_to_str(void);

// Release type ("dev", "rc", or "stable")
// 返回构建时确定的发布阶段，区别于发行代号。
const char *ceph_release_type(void);

// 未指定厂商版本时，完整说明会省略整段厂商后缀。
/* Optional vendor release suffix. Default is empty, can be overridden at build
 * time by users to specify their specific version of ceph
 */
#ifndef CEPH_VENDOR_RELEASE
#define CEPH_VENDOR_RELEASE ""
#endif

#endif
