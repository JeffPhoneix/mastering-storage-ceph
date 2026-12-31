#ifndef CEPH_ERR_H
#define CEPH_ERR_H

/*
 * adapted from linux 2.6.24 include/linux/err.h
 */
// 负一到负 4095 转成无符号指针宽度整数后占据最高的一段取值。
#define MAX_ERRNO 4095
// 传入已转换的无符号地址值，边界负 4095 也按错误处理。
#define IS_ERR_VALUE(x) ((x) >= (uintptr_t)-MAX_ERRNO)

#include <errno.h>
#include <stdint.h>
#include <stdbool.h>

/* this generates a warning in c++; caller can do the cast manually
static inline void *ERR_PTR(long error)
{
  return (void *) error;
}
*/

// 确认是错误指针后恢复带符号的负错误号，调用方可直接向上传递。
static inline intptr_t PTR_ERR(const void *ptr)
{
  return (intptr_t) ptr;
}

// CRUSH 查询可能分别返回错误指针和空指针，零不在错误区间内，解引用前还需判空。
static inline bool IS_ERR(const void *ptr)
{
  return IS_ERR_VALUE((uintptr_t)ptr);
}

#endif
