// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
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
/* XXX: This definitions are placed here so that it's easy to import them into
 * CephFS python bindings. Otherwise, entire src/include/types.h would needed to
 * be imported, which is unneccessary and also complicated.
 */
#pragma once
#include <stdint.h>
// errorcode32_t 在读入时把协议错误号转换为本机编号，写出时执行反向转换。
// 下列平台通过函数映射编号，其余平台的两个宏都原样保留输入值。
#if defined(__sun) || defined(_AIX) || defined(__APPLE__) || \
    defined(__FreeBSD__) || defined(_WIN32)
#ifdef __cplusplus
extern "C" {
#endif
// 解码端将收到的三十二位错误号交给本机错误处理路径。
int32_t ceph_to_hostos_errno(int32_t e);
// 编码端先转换本机错误号，避免把平台特有编号直接写到线上。
int32_t hostos_to_ceph_errno(int32_t e);
#ifdef __cplusplus
}
#endif
#else
#define  ceph_to_hostos_errno(e) (e)
#define  hostos_to_ceph_errno(e) (e)
#endif

