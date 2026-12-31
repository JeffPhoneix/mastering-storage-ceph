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

#include <sys/auxv.h>
 
#include "arch/s390x.h"
#include "arch/probe.h"

/* flags we export */
// 在内核确认向量设施可用前，禁止选择 s390x 专用校验函数。
int ceph_arch_s390x_crc32 = 0;

/* Supported starting from the IBM z13 */
// 依据当前进程可见的向量设施判断能否使用 s390x CRC32C 实现。
int ceph_arch_s390x_probe(void)
{
  // 先撤销旧结果，确保本次查询未命中时不会沿用先前的能力。
  ceph_arch_s390x_crc32 = 0;

  // 只检查辅助向量中的 VX 位，其他硬件能力不影响选择。
  if (getauxval(AT_HWCAP) & HWCAP_S390_VX) {
    // 选择器据此返回 ceph_crc32c_s390x。
    ceph_arch_s390x_crc32 = 1;
  }

  // 查不到能力时标志保持零，调用者仍可使用通用校验。
  return 0;
}
