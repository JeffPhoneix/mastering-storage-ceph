// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COMMON_HOSTNAME_H
#define CEPH_COMMON_HOSTNAME_H

#include <string>

// 按值返回节点名，环境变量 NODE_NAME 存在时优先于系统主机名。
extern std::string ceph_get_hostname();
// 按首个点号截取短名，供只记录主机标签的调用方使用。
extern std::string ceph_get_short_hostname();
#endif
