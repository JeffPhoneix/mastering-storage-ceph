// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2024 IBM Corporation
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 */

#ifndef CEPH_ARCH_S390X_H
#define CEPH_ARCH_S390X_H

#ifdef __cplusplus
extern "C" {
#endif

// 选择器用此标志区分 s390x 向量实现和通用 SCTP 校验实现。
extern int ceph_arch_s390x_crc32;

// 按内核报告的 VX 位刷新标志，返回零并不保证向量设施可用。
extern int ceph_arch_s390x_probe(void);

#ifdef __cplusplus
}
#endif

#endif
