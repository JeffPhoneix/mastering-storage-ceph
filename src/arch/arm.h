#ifndef CEPH_ARCH_ARM_H
#define CEPH_ARCH_ARM_H

#ifdef __cplusplus
extern "C" {
#endif

// AArch64 的 zlib 工厂在允许 ISA-L 时同时检查此标志与 PMULL。
extern int ceph_arch_neon;  /* true if we have ARM NEON or ASIMD abilities */
// 选择器还要求构建时启用 HAVE_ARMV8_CRC 才会采用此能力。
extern int ceph_arch_aarch64_crc32;  /* true if we have AArch64 CRC32/CRC32C abilities */
// 供压缩和 CRC 分块计算共用，单独置位不足以选中硬件 CRC。
extern int ceph_arch_aarch64_pmull;  /* true if we have AArch64 PMULL abilities */

// 返回值恒为零，调用方从上述标志区分可用的指令组合。
extern int ceph_arch_arm_probe(void);

#ifdef __cplusplus
}
#endif

#endif
