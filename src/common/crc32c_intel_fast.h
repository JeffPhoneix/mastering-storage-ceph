// 两个 exists 接口分别报告普通与 AVX512 汇编是否编入，调用前还需匹配处理器能力。
// 两个快速入口都按字节数续算 CRC，非 x86_64 环境的内联占位函数只返回零。
#ifndef CEPH_COMMON_CRC32C_INTEL_FAST_H
#define CEPH_COMMON_CRC32C_INTEL_FAST_H

#ifdef __cplusplus
extern "C" {
#endif

/* is the fast version compiled in */
extern int ceph_crc32c_intel_fast_exists(void);
extern int ceph_crc32c_intel_fast_avx512_vpclmul_exists(void);

#ifdef __x86_64__

extern uint32_t ceph_crc32c_intel_fast_avx512_vpclmul(uint32_t crc, unsigned char const *buffer, unsigned len);
extern uint32_t ceph_crc32c_intel_fast_pclmul(uint32_t crc, unsigned char const *buffer, unsigned len);

#else

static inline uint32_t ceph_crc32c_intel_fast_avx512_vpclmul(uint32_t crc, unsigned char const *buffer, unsigned len)
{
	return 0;
}

static inline uint32_t ceph_crc32c_intel_fast_pclmul(uint32_t crc, unsigned char const *buffer, unsigned len)
{
	return 0;
}

#endif

#ifdef __cplusplus
}
#endif

#endif
