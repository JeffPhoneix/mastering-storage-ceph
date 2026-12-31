// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025-2026 International Business Machines Corp. (IBM)
 *      
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#ifndef CEPH_RGW_FDB_H
#define CEPH_RGW_FDB_H

// 汇集数据库和单键操作，提交策略取决于所选接口。
#include "interface.h"
// 扫描层管理范围查询的批次和结果缓冲区。
#include "scan.h"
// 内容层把分段键编码为上述接口接受的键和前缀区间。
#include "content.h"

#endif
