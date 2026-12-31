#include "acconfig.h"
#include "arch/probe.h"

/* flags we export */
// 统一表示两种 ARM 位宽的向量能力，默认不启用向量路径。
int ceph_arch_neon = 0;
// 只有确认 CRC 指令可用后，选择器才可转入 ARM 硬件校验。
int ceph_arch_aarch64_crc32 = 0;
// 独立记录多项式乘法能力，缺少它时仍可使用基本 CRC 指令。
int ceph_arch_aarch64_pmull = 0;

#include <stdio.h>

#if __linux__

#include <elf.h>
#include <link.h> // ElfW macro
#include <sys/auxv.h>

#if __arm__ || __aarch64__
#include <asm/hwcap.h>
#endif // __arm__

#endif // __linux__

// 从 Linux 进程辅助向量提取 ARM 指令能力，其他系统保留初值。
int ceph_arch_arm_probe(void)
{
#if __linux__
	// 一次读取供各位测试共用，返回零时所有对应能力均按缺失处理。
	unsigned long hwcap = getauxval(AT_HWCAP);
#if __arm__
	// 32 位分支只填充 NEON，不推断两个 AArch64 专用标志。
	ceph_arch_neon = (hwcap & HWCAP_NEON) == HWCAP_NEON;
#elif __aarch64__
	// 64 位内核以 ASIMD 表示供上层按 NEON 判断的向量能力。
	ceph_arch_neon = (hwcap & HWCAP_ASIMD) == HWCAP_ASIMD;
	// 单独检查 CRC32 位，避免仅凭向量支持就执行 CRC32C 指令。
	ceph_arch_aarch64_crc32 = (hwcap & HWCAP_CRC32) == HWCAP_CRC32;
	// 编入相应加速代码时，校验函数用此位决定能否合并分块 CRC。
	ceph_arch_aarch64_pmull = (hwcap & HWCAP_PMULL) == HWCAP_PMULL;
#endif
#endif // __linux__
	// 不向上层传递辅助向量查询错误，能力缺失由各标志表达。
	return 0;
}

