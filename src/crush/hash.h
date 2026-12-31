#ifndef CEPH_CRUSH_HASH_H
#define CEPH_CRUSH_HASH_H

#ifdef __KERNEL__
# include <linux/types.h>
#else
# include "crush_compat.h"
#endif

// 零号对应图文本中的 rjenkins1。
#define CRUSH_HASH_RJENKINS1   0

// 未另行指定时使用同一固定算法。
#define CRUSH_HASH_DEFAULT CRUSH_HASH_RJENKINS1

// 返回算法名称，未知编号返回占位名。
extern const char *crush_hash_name(int type);

// 各入口按三十二位无符号字混合，未知算法统一返回零。
extern __u32 crush_hash32(int type, __u32 a);
// 映射器用双字输入组合放置种子和设备编号。
extern __u32 crush_hash32_2(int type, __u32 a, __u32 b);
// 抽签可按顺序传入放置种子、候选编号和重试轮次。
extern __u32 crush_hash32_3(int type, __u32 a, __u32 b, __u32 c);
// 列表和树还会把桶号作为第四个输入。
extern __u32 crush_hash32_4(int type, __u32 a, __u32 b, __u32 c, __u32 d);
// 五字接口有独立的混合顺序，不能用较短入口简单拼接替代。
extern __u32 crush_hash32_5(int type, __u32 a, __u32 b, __u32 c, __u32 d,
			    __u32 e);

#endif
