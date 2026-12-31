#ifndef FS_CEPH_FRAG_H
#define FS_CEPH_FRAG_H

#include "int_types.h"

/*
 * "Frags" are a way to describe a subset of a 32-bit number space,
 * using a mask and a value to match against that mask.  Any given frag
 * (subset of the number space) can be partitioned into 2^n sub-frags.
 *
 * Frags are encoded into a 32-bit word:
 *   8 upper bits = "bits"
 *  24 lower bits = "value"
 * (We could go to 5+27 bits, but who cares.)
 *
 * We use the _most_ significant bits of the 24 bit value.  This makes
 * values logically sort.
 *
 * Unfortunately, because the "bits" field is still in the high bits, we
 * can't sort encoded frags numerically.  However, it does allow you
 * to feed encoded frags as values into frag_contains_value.
 */
// 调用者须将前缀长度限制在零到二十四位，零位表示整个目录。
static inline __u32 ceph_frag_make(__u32 b, __u32 v)
{
	// 高字节保存长度，低二十四位只留下从最高位起的有效前缀。
	return (b << 24) |
		(v & (0xffffffu << (24-b)) & 0xffffffu);
}
// 提取前缀位数，用于判断分片深度。
static inline __u32 ceph_frag_bits(__u32 f)
{
	return f >> 24;
}
// 去掉长度字段，得到该范围的起始值。
static inline __u32 ceph_frag_value(__u32 f)
{
	return f & 0xffffffu;
}
// 构造只覆盖有效前缀的掩码，根片掩码为零。
static inline __u32 ceph_frag_mask(__u32 f)
{
	return (0xffffffu << (24-ceph_frag_bits(f))) & 0xffffffu;
}
// 剩余低位数决定同深度分片的步长。
static inline __u32 ceph_frag_mask_shift(__u32 f)
{
	return 24 - ceph_frag_bits(f);
}

// 目录名散列只需在分片指定的前缀上相等。
static inline int ceph_frag_contains_value(__u32 f, __u32 v)
{
	return (v & ceph_frag_mask(f)) == ceph_frag_value(f);
}
// 判断整个子范围是否落入当前片，允许两片完全相同。
static inline int ceph_frag_contains_frag(__u32 f, __u32 sub)
{
	/* is sub as specific as us, and contained by us? */
	// 先排除更宽的范围，避免仅因起点相同就把父片认作子片。
	return ceph_frag_bits(sub) >= ceph_frag_bits(f) &&
	       (ceph_frag_value(sub) & ceph_frag_mask(f)) == ceph_frag_value(f);
}

// 非根片去掉最后一个前缀位，得到上一级二分范围。
static inline __u32 ceph_frag_parent(__u32 f)
{
	return ceph_frag_make(ceph_frag_bits(f) - 1,
			 ceph_frag_value(f) & (ceph_frag_mask(f) << 1));
}
// 根片不分左右，非根片末位为零才在左侧。
static inline int ceph_frag_is_left_child(__u32 f)
{
	return ceph_frag_bits(f) > 0 &&
		(ceph_frag_value(f) & (0x1000000 >> ceph_frag_bits(f))) == 0;
}
// 这里把未右移的掩码结果与一比较，深度不足二十四时即使末位已置位也返回假。
static inline int ceph_frag_is_right_child(__u32 f)
{
	return ceph_frag_bits(f) > 0 &&
		(ceph_frag_value(f) & (0x1000000 >> ceph_frag_bits(f))) == 1;
}
// 翻转非根片最后一个有效位，保持深度和父前缀不变。
static inline __u32 ceph_frag_sibling(__u32 f)
{
	return ceph_frag_make(ceph_frag_bits(f),
		      ceph_frag_value(f) ^ (0x1000000 >> ceph_frag_bits(f)));
}
// 向前缀追加零位，左半范围沿用原起点。
static inline __u32 ceph_frag_left_child(__u32 f)
{
	return ceph_frag_make(ceph_frag_bits(f)+1, ceph_frag_value(f));
}
// 向前缀追加一位并置位，起点移至原范围中点。
static inline __u32 ceph_frag_right_child(__u32 f)
{
	return ceph_frag_make(ceph_frag_bits(f)+1,
	      ceph_frag_value(f) | (0x1000000 >> (1+ceph_frag_bits(f))));
}
// 一次追加多位时，序号须能装入新增位数且总深度不超过二十四。
static inline __u32 ceph_frag_make_child(__u32 f, int by, int i)
{
	// 新深度决定子片序号下方还需留空多少位。
	int newbits = ceph_frag_bits(f) + by;
	// 将序号紧接在父前缀后，生成对应子范围。
	return ceph_frag_make(newbits,
			 ceph_frag_value(f) | (i << (24 - newbits)));
}
// 前缀全零的片覆盖整个空间的左端点。
static inline int ceph_frag_is_leftmost(__u32 f)
{
	return ceph_frag_value(f) == 0;
}
// 前缀全一的片覆盖右端点，根片同时满足两端判断。
static inline int ceph_frag_is_rightmost(__u32 f)
{
	return ceph_frag_value(f) == ceph_frag_mask(f);
}
// 同深度向右移动一个片宽，遍历方须先检查最右片以免回绕。
static inline __u32 ceph_frag_next(__u32 f)
{
	return ceph_frag_make(ceph_frag_bits(f),
			 ceph_frag_value(f) + (0x1000000 >> ceph_frag_bits(f)));
}

/*
 * comparator to sort frags logically, as when traversing the
 * number space in ascending order...
 */
// 先比较范围起点，起点相同时短前缀在前，直接比较编码会优先比较深度。
int ceph_frag_compare(__u32 a, __u32 b);

#endif
