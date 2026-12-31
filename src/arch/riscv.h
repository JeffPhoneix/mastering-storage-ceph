/*
 * Copyright 2025 sanechips Corporation
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 */

#ifndef CEPH_ARCH_RISCV_H
#define CEPH_ARCH_RISCV_H

#ifdef __cplusplus
extern "C" {
#endif

// 三个标志均保留掩码值，向量扩展可用时此项非零但未必等于 1。
extern int ceph_arch_riscv_rvv;
// 编入 Zbc 实现后，此位允许选择标量 CRC32C 加速。
extern int ceph_arch_riscv_zbc;
// 编入 Zvbc 实现后，此位允许优先选择向量 CRC32C 加速。
extern int ceph_arch_riscv_zvbc;

// 查询失败时不改写已有标志，也没有单独的错误返回值。
extern void ceph_arch_riscv_probe(void);

#ifdef __cplusplus
}
#endif

#endif

