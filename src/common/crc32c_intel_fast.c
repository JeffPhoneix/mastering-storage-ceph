#include "acconfig.h"
#include "include/int_types.h"

// 汇编入口依次接收缓冲地址、字节数和初值，包装层负责转换公共接口的参数顺序。
extern unsigned int crc32_iscsi_01(unsigned char const *buffer, uint64_t len, uint64_t crc) asm("crc32_iscsi_01");
// 支持 AVX512 向量无进位乘法的路径用此入口处理实际数据。
extern unsigned int crc32_iscsi_by16_10(unsigned char const *buffer, uint64_t len, uint64_t crc) asm("crc32_iscsi_by16_10");
// 两种加速路径都把空指针交给专用零串入口，避免汇编按普通地址加载。
extern unsigned int crc32_iscsi_zero_00(unsigned char const *buffer, uint64_t len, uint64_t crc) asm("crc32_iscsi_zero_00");

// 编入向量版本时由 by16_10 处理非空输入，配套的 exists 返回一供启动时筛选。
// 未编入时两个符号仍然存在，exists 返回零以阻止分派器使用固定返回零的占位函数。
#ifdef HAVE_NASM_X64_AVX512_VPCLMUL

uint32_t ceph_crc32c_intel_fast_avx512_vpclmul(uint32_t crc, unsigned char const *buffer, unsigned len)
{
	if (!buffer)
	{
		return crc32_iscsi_zero_00(buffer, len, crc);
	}
	return crc32_iscsi_by16_10(buffer, len, crc);
}

int ceph_crc32c_intel_fast_avx512_vpclmul_exists(void)
{
	return 1;
}

#else

uint32_t ceph_crc32c_intel_fast_avx512_vpclmul(uint32_t crc, unsigned char const *buffer, unsigned len)
{
	return 0;
}

int ceph_crc32c_intel_fast_avx512_vpclmul_exists(void)
{
	return 0;
}

#endif

// 普通 x64 汇编独立受 HAVE_NASM_X64 控制，非空输入交给 iscsi_01，零串仍用 zero_00。
// fast_exists 只反映本次构建是否提供实现，处理器指令能力由 ceph_choose_crc32 另行核对。
#ifdef HAVE_NASM_X64

uint32_t ceph_crc32c_intel_fast_pclmul(uint32_t crc, unsigned char const *buffer, unsigned len)
{
	if (!buffer)
	{
	  return crc32_iscsi_zero_00(buffer, len, crc);
	}

	return crc32_iscsi_01(buffer, len, crc);
}

int ceph_crc32c_intel_fast_exists(void)
{
	return 1;
}

#else

int ceph_crc32c_intel_fast_exists(void)
{
	return 0;
}

uint32_t ceph_crc32c_intel_fast_pclmul(uint32_t crc, unsigned char const *buffer, unsigned len)
{
	return 0;
}

#endif
