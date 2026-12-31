/*   SPDX-License-Identifier: BSD-3-Clause
 *   Copyright (C) 2023 Intel Corporation.
 *   All rights reserved.
 */

/**
 * \file
 * CRC-64 utility functions
 */

// 此处用系统头提供定宽整数和字节计数类型，C 链接约定让 RGW 的 C++ 摘要类能调用同名 C 函数。
// spdk_crc64_nvme 同步读取 buf 的前 len 个字节，首段传零，后续段按数据顺序传入上一段返回值。
// 返回的 64 位数值由 Crc64Nvme::Update 保存，直到 Final 才按大端序写出八字节摘要。
// 校验值为零也可能是正常结果，例如从零开始计算空数据，是否匹配请求头由上层另行判断。
#ifndef SPDK_CRC64_H
#define SPDK_CRC64_H

#if 0
#include "spdk/stdinc.h"
#include "spdk/config.h"
#else
#include <stdint.h>
#include <sys/types.h>
#endif

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Calculate a CRC-64 checksum (Rocksoft), for NVMe Protection Information
 *
 * \param buf Data buffer to checksum.
 * \param len Length of buf in bytes.
 * \param crc Previous CRC-64 value.
 * \return Updated CRC-64 value.
 */
uint64_t spdk_crc64_nvme(const void *buf, size_t len, uint64_t crc);

#ifdef __cplusplus
}
#endif

#endif /* SPDK_CRC64_H */
