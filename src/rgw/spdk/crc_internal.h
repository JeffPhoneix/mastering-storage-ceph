/*   SPDX-License-Identifier: BSD-3-Clause
 *   Copyright (C) 2023 Intel Corporation.
 *   All rights reserved.
 */

// 此处禁用了 SPDK 配置头，RGW 在 CEPH_HAVE_ISAL 成立时通过编译选项定义 SPDK_CONFIG_ISAL。
// 下方互斥分支优先选择 ISA-L，否则依次检查编译目标是否支持 AArch64 CRC32 或 x86_64 SSE4.2。
// 各分支只声明对应的编译期能力并引入配套头文件，运行时不会在这里探测处理器。
// crc64.c 只检查 SPDK_CONFIG_ISAL，单独具备 ARM CRC32 或 SSE4.2 时仍走软件查表路径。
#ifndef SPDK_CRC_INTERNAL_H
#define SPDK_CRC_INTERNAL_H

#if 0
#include "spdk/config.h"
#endif

#ifdef SPDK_CONFIG_ISAL
#define SPDK_HAVE_ISAL
#include <isa-l/include/crc.h>
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#define SPDK_HAVE_ARM_CRC
#include <arm_acle.h>
#elif defined(__x86_64__) && defined(__SSE4_2__)
#define SPDK_HAVE_SSE4_2
#include <x86intrin.h>
#endif

#endif /* SPDK_CRC_INTERNAL_H */
