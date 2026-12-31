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

#ifndef CEPH_COMMON_ENVIRONMENT_H
#define CEPH_COMMON_ENVIRONMENT_H

// 未设置或匹配关闭标记时返回假，已设置的空串为真。
extern bool get_env_bool(const char *key);
// 按十进制读取整数前缀，缺失和无法转换都可得到零。
extern int get_env_int(const char *key);

#endif
