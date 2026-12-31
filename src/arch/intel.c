/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013,2014 Inktank Storage, Inc.
 * Copyright (C) 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */
#include <stdio.h>
#include "arch/probe.h"

/* flags we export */
// 只有操作系统和处理器都满足整组要求，才允许尝试最高优先级的 CRC 路径。
int ceph_arch_intel_avx512_vpclmul = 0;
// 普通无进位乘法单独记录，供校验和压缩各自组合判断。
int ceph_arch_intel_pclmul = 0;
// 常规 x86 快速校验还需要此指令集提供的 CRC32 指令。
int ceph_arch_intel_sse42 = 0;
// 压缩与加密插件都把 SSE4.1 作为启用 ISA-L 的条件之一。
int ceph_arch_intel_sse41 = 0;
// 补充指令集有独立的能力位，不能与下方的 SSE3 共用。
int ceph_arch_intel_ssse3 = 0;
// 保存基本 SSE3 探测结果，初值零也覆盖未执行探测的情况。
int ceph_arch_intel_sse3 = 0;
// SSE2 的来源是叶 1 的 EDX，其余这些基础能力取自 ECX。
int ceph_arch_intel_sse2 = 0;
// 供加密插件判断是否能使用处理器的 AES 指令。
int ceph_arch_intel_aesni = 0;

#ifdef __x86_64__
#include <cpuid.h>
#include <x86intrin.h>

/* http://en.wikipedia.org/wiki/CPUID#EAX.3D1:_Processor_Info_and_Feature_Bits */

#define CPUID_PCLMUL	(1 << 1)
#define CPUID_SSE42	(1 << 20)
#define CPUID_SSE41	(1 << 19)
#define CPUID_SSSE3	(1 << 9)
#define CPUID_SSE3	(1)
#define CPUID_SSE2	(1 << 26)
#define CPUID_AESNI 	(1 << 25)
// 只有系统启用了扩展状态管理，才可执行后面的 XGETBV。
#define CPUID_OSXSAVE	(1 << 27)

/* SSE:[1] AVX:[2] Opmask:[5] ZMM_HI256:[6] ZMM16-31:[7]*/
// 要求系统同时启用向量寄存器和掩码寄存器所需的全部状态位。
#define XCR0_AVX512		(0x000000E6ULL)

/* Match ISA-L requirements since we call into it. May be stricter than necessary. */
/* AVX512F:[16] DQ:[17] CD:[28] BW:[30] VL:[31] */
#define CPUID7_0_AVX512_EBX	(0xD0030000UL)
/* AVX512VBMI2:[6] GFNI:[8] VAES:[9] VPCLMULQDQ:[10] VNNI:[11] BITALG:[12] VPOPCNTDQ:[14] */
#define CPUID7_0_AVX512_ECX	(0x00005F40UL)

// 仅为读取扩展控制寄存器的函数启用 xsave 编译目标。
__attribute__((__target__("xsave")))
unsigned long long ceph_xgetbv(unsigned int xcr_index) {
	// 探测器传入索引零，取得操作系统实际启用的处理器状态集合。
	return _xgetbv(xcr_index);
}

// 先记录独立指令位，再检查需要操作系统配合的 AVX-512 组合。
int ceph_arch_intel_probe(void)
{
	/* i know how to check this on x86_64... */
	unsigned int eax, ebx, ecx = 0, edx = 0;
	// 叶 1 同时给出基础能力和读取扩展状态所需的前提。
	if (!__get_cpuid(1, &eax, &ebx, &ecx, &edx)) {
	  // 此时尚未写入任何能力，总入口会忽略错误码并结束探测。
	  return 1;
	}
	// 即使后续向量探测失败，常规校验仍可使用这一乘法能力。
	if ((ecx & CPUID_PCLMUL) != 0) {
		ceph_arch_intel_pclmul = 1;
	}
	// 校验选择器会将此结果与 PCLMUL 和快速实现的编入情况合并判断。
	if ((ecx & CPUID_SSE42) != 0) {
		ceph_arch_intel_sse42 = 1;
	}
	// 插件使用独立的 SSE4.1 位，无需通过 SSE4.2 推断。
	if ((ecx & CPUID_SSE41) != 0) {
		ceph_arch_intel_sse41 = 1;
	}
	// ECX 第 9 位只确认补充指令集 SSSE3。
	if ((ecx & CPUID_SSSE3) != 0) {
	        ceph_arch_intel_ssse3 = 1;
	}
	// ECX 最低位才对应基本 SSE3。
	if ((ecx & CPUID_SSE3) != 0) {
	        ceph_arch_intel_sse3 = 1;
	}
	// 切换到 EDX 检查 SSE2，避免误读 ECX 同位置的其他能力。
	if ((edx & CPUID_SSE2) != 0) {
	        ceph_arch_intel_sse2 = 1;
	}
	// 加密工厂还要检查 SSE4.1 才会创建 ISA-L 加速对象。
	if ((ecx & CPUID_AESNI) != 0) {
	        ceph_arch_intel_aesni = 1;
	}

	/*
	 * AVX512 feature: check these conditions IN ORDER
	 *     a. OSXSAVE/XGETBV is available
	 *     b. AVX512 state is enabled in XCR0
	 *     c. CPUID leaf 7 exists
	 *     d. required AVX512 features present
	 */
	// 另存叶 7 子叶 0 的结果，叶 1 的 ECX 仍用于第一项检查。
	unsigned int eax_7_0 = 0, ebx_7_0 = 0, ecx_7_0 = 0, edx_7_0 = 0;
	// 短路顺序避免在缺少 OSXSAVE 时执行 XGETBV，任一状态位缺失也会停止。
	// 叶 7 查询成功后，EBX 与 ECX 两组掩码都须完整匹配，仅有 VPCLMULQDQ 不够。
	if ((ecx & CPUID_OSXSAVE) &&
	    ((ceph_xgetbv(0) & XCR0_AVX512) == XCR0_AVX512) &&
	    (__get_cpuid_count(7, 0, &eax_7_0, &ebx_7_0, &ecx_7_0, &edx_7_0)) &&
	    ((ebx_7_0 & CPUID7_0_AVX512_EBX) == CPUID7_0_AVX512_EBX) &&
	    ((ecx_7_0 & CPUID7_0_AVX512_ECX) == CPUID7_0_AVX512_ECX)) {
		// 此处只确认运行条件，校验选择器还会检查对应实现是否编入。
		ceph_arch_intel_avx512_vpclmul = 1;
	}
	// 高级路径不可用也算完成，前面已确认的基础能力仍然有效。
	return 0;
}

#else // __x86_64__

// i386 也会进入此占位实现，全部能力保持零值。
int ceph_arch_intel_probe(void)
{
	/* no features */
	return 0;
}

#endif // __x86_64__
