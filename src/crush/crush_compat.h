#ifndef CEPH_CRUSH_COMPAT_H
#define CEPH_CRUSH_COMPAT_H

// 用户态沿用内核接口的定宽整数名，保持权重和哈希的位宽。
#include "include/int_types.h"

#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* asm-generic/bug.h */

// 用断言检查内部不变量，条件为真时触发断言。
#define BUG_ON(x) assert(!(x))

/* linux/kernel.h */

// 八位无符号上界取低八位全一，有符号边界留出符号位。
#define U8_MAX		((__u8)~0U)
#define S8_MAX		((__s8)(U8_MAX>>1))
#define S8_MIN		((__s8)(-S8_MAX - 1))
// 十六位边界按目标宽度截取，最小值比最大值的相反数小一。
#define U16_MAX		((__u16)~0U)
#define S16_MAX		((__s16)(U16_MAX>>1))
#define S16_MIN		((__s16)(-S16_MAX - 1))
// 三十二位无符号上界覆盖整个定点权重字段。
#define U32_MAX		((__u32)~0U)
#define S32_MAX		((__s32)(U32_MAX>>1))
#define S32_MIN		((__s32)(-S32_MAX - 1))
// 六十四位上界从宽整数字面量生成，避免先在三十二位截断。
#define U64_MAX		((__u64)~0ULL)
#define S64_MAX		((__s64)(U64_MAX>>1))
// straw2 对零权重候选使用该最小值作为抽签得分。
#define S64_MIN		((__s64)(-S64_MAX - 1))

/* linux/math64.h */

// 用户态直接执行有符号整数除法，调用方须先排除零权重。
#define div64_s64(dividend, divisor) ((dividend) / (divisor))

/* linux/slab.h */

// 只把字节数交给用户态分配器，内核分配标志不参与求值。
#define kmalloc(size, flags) malloc(size)
// 空指针可直接跳过，便于统一销毁稀疏规则表。
#define kfree(x) do { if (x) free(x); } while (0)

#endif /* CEPH_CRUSH_COMPAT_H */
