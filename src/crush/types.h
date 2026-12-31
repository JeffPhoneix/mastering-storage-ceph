#ifndef CEPH_CRUSH_TYPES_H
#define CEPH_CRUSH_TYPES_H

// 内核分支把释放操作映射到 kfree，用户态从标准库取得释放接口。
#ifdef KERNEL
# define free(x) kfree(x)
#else
# include <stdlib.h>
#endif


// 共享拓扑编号、权重和散列计算使用明确位宽的整数类型。
#include <linux/types.h>  /* just for int types */

// 环境未提供 BUG_ON 时用 Ceph 断言检查不应成立的条件。
#ifndef BUG_ON
# define BUG_ON(x) ceph_assert(!(x))
#endif

#endif
