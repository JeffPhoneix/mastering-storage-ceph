#ifndef CEPH_ARCH_INTEL_H
#define CEPH_ARCH_INTEL_H

#ifdef __cplusplus
extern "C" {
#endif

// 非零表示系统已启用所需寄存器状态且处理器满足 ISA-L 的整组要求。
extern int ceph_arch_intel_avx512_vpclmul; /* true if we have AVX512+VPCLMUL features */
// 常规快速校验将它与 SSE4.2 配对，zlib 工厂则与 SSE4.1 配对。
extern int ceph_arch_intel_pclmul; /* true if we have PCLMUL features */
// 缺少此位时不能选用依赖 CRC32 指令的常规 PCLMUL 校验实现。
extern int ceph_arch_intel_sse42;  /* true if we have sse 4.2 features */
// ISA-L 加密工厂要求此位和 AES-NI 同时成立。
extern int ceph_arch_intel_sse41;  /* true if we have sse 4.1 features */
// 仅表示补充指令集 SSSE3，读取基础 SSE3 能力应使用下一项。
extern int ceph_arch_intel_ssse3;  /* true if we have ssse 3 features */
// 对应叶 1 的 ECX 位 0，不能据此推断支持 SSSE3。
extern int ceph_arch_intel_sse3;   /* true if we have sse 3 features */
// 对应叶 1 的 EDX 位 26，未执行查询时也为零。
extern int ceph_arch_intel_sse2;   /* true if we have sse 2 features */
// 只说明硬件支持 AES 指令，插件实例由加密工厂另行创建。
extern int ceph_arch_intel_aesni;  /* true if we have aesni features */

// x86_64 无法读取叶 1 时返回 1，其余情况返回零，包括未探测的 i386。
extern int ceph_arch_intel_probe(void);

#ifdef __cplusplus
}
#endif

#endif
