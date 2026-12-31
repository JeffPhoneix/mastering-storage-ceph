/* Copyright (C) 2017 International Business Machines Corp.
 * All rights reserved.
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version
 * 2 of the License, or (at your option) any later version.
 */
#include "arch/ppc.h"
#include "arch/probe.h"

/* flags we export */
// 在确认向量加密指令可用前，校验选择器保留通用路径。
int ceph_arch_ppc_crc32 = 0;

#include <stdio.h>

#ifdef HAVE_PPC64LE
#include <sys/auxv.h>
#include <asm/cputable.h>
#endif /* HAVE_PPC64LE */

// 系统头缺少符号时补齐第二组能力中的向量加密位，仍需运行时查询。
#ifndef PPC_FEATURE2_VEC_CRYPTO
#define PPC_FEATURE2_VEC_CRYPTO		0x02000000
#endif

// 这里的 26 是辅助向量条目编号，实际能力掩码由上方常量给出。
#ifndef AT_HWCAP2
#define AT_HWCAP2	26
#endif

// 仅在小端 64 位 PowerPC 构建中探测向量 CRC 所需的指令。
int ceph_arch_ppc_probe(void)
{
  // 每次调用先清除旧结果，未编入查询分支时也保持禁用。
  ceph_arch_ppc_crc32 = 0;

#ifdef HAVE_PPC64LE
  // 内核在第二组能力中报告向量加密支持时才允许选择 ceph_crc32c_ppc。
  if (getauxval(AT_HWCAP2) & PPC_FEATURE2_VEC_CRYPTO) ceph_arch_ppc_crc32 = 1;
#endif /* HAVE_PPC64LE */

  // 查询返回零与缺少该位走同一回退路径，均不向上层报错。
  return 0;
}

