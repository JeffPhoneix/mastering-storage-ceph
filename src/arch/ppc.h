/* Copyright (C) 2017 International Business Machines Corp.
 * All rights reserved.
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version
 * 2 of the License, or (at your option) any later version.
 */
#ifndef CEPH_ARCH_PPC_H
#define CEPH_ARCH_PPC_H

#include "acconfig.h"

#ifdef __cplusplus
extern "C" {
#endif

// 非零表示可选用 PowerPC 向量校验，依据是向量加密能力位。
extern int ceph_arch_ppc_crc32;

// 重新填写校验标志，未启用 HAVE_PPC64LE 时也返回零。
extern int ceph_arch_ppc_probe(void);

#ifdef __cplusplus
}
#endif

#endif
