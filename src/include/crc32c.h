#ifndef CEPH_CRC32C_H
#define CEPH_CRC32C_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// 各实现均接收上一段的校验值、借用的数据地址和字节数，返回下一段可用的初值。
typedef uint32_t (*ceph_crc32c_func_t)(uint32_t crc, unsigned char const *data, unsigned length);

// 进程初始化时选定实现，缓冲链逐段校验时复用同一个函数指针。
/*
 * this is a static global with the chosen crc32c implementation for
 * the given architecture.
 */
extern ceph_crc32c_func_t ceph_crc32c_func;

// 先探测处理器能力，再选择已编入的加速实现，无匹配时回退到通用实现。
extern ceph_crc32c_func_t ceph_choose_crc32(void);

// 按长度推进全零数据的校验状态，整块查表，余下不足 16 字节交回通用入口。
/**
 * calculate crc32c for data that is entirely 0 (ZERO)
 *
 * Note: works the same as ceph_crc32c_func for data == nullptr, 
 * but faster than the optimized assembly on certain architectures.
 * This is faster than intel optimized assembly, but not as fast as 
 * ppc64le optimized assembly.  
 *
 * @param crc initial value
 * @param length length of buffer
 */
uint32_t ceph_crc32c_zeros(uint32_t crc, unsigned length);

// 缓冲链命中不同初值的缓存时，用两个初值的异或结果和等长零串计算修正量，无须重读数据。
/**
 * calculate crc32c
 *
 * Note: if the data pointer is NULL, we calculate a crc value as if
 * it were zero-filled.
 *
 * @param crc initial value
 * @param data pointer to data buffer
 * @param length length of buffer
 */
static inline uint32_t ceph_crc32c(uint32_t crc, unsigned char const *data, unsigned length)
{
  // 未定义 HAVE_POWER8 时仅将超过 16 字节的空指针请求分流，短余数不会递归进入查表路径。
#ifndef HAVE_POWER8
  if (!data && length > 16)
    return ceph_crc32c_zeros(crc, length);
#endif /* HAVE_POWER8 */

  // 实际数据和未分流的零串都由已选实现计算，空指针不会让长度自动归零。
  return ceph_crc32c_func(crc, data, length);
}

#ifdef __cplusplus
}
#endif

#endif
