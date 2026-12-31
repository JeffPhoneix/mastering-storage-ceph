// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_sal.h"

// 独立构建把这些工厂符号与 POSIX 驱动一起链接，SAL 另经 newPOSIXDriver 创建实际后端。
extern "C" {

// RADOS 调用路径会立即取出底层实现，不能把这个空返回当成可用的存储驱动。
rgw::sal::Driver* newRadosStore(void* io_context, CephContext* cct)
{
  return NULL;
}

// 此处不创建 DAOS 实例，常规驱动初始化分支检查空指针后直接返回。
rgw::sal::Driver* newDaosStore(CephContext *cct)
{
  return NULL;
}

// 此入口既不包装也不接管 next，返回空指针不会自动透传到底层驱动。
rgw::sal::Driver* newD4NFilter(rgw::sal::Driver* next, boost::asio::io_context& io_context, bool admin)
{
  return NULL;
}

}
