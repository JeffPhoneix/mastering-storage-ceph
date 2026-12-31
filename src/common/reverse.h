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

#ifndef __CEPH_OS_REVERSE_H
#define __CEPH_OS_REVERSE_H

#include "include/int_types.h"

#ifdef __cplusplus
extern "C" {
#endif

// 从零编号，将位 i 移到位 31−i，用于对象哈希的按位排序键。
extern uint32_t reverse_bits(uint32_t v);
// 颠倒八个十六进制数位的顺序，各数位内部的比特保持原序。
extern uint32_t reverse_nibbles(uint32_t retval);

#ifdef __cplusplus
}
#endif

#endif    
