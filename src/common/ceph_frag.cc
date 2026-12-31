/*
 * Ceph 'frag' type
 */
#include "include/ceph_frag.h"

// 目录位置比较先按分片值排序，同值时再比较前缀位数。
int ceph_frag_compare(__u32 a, __u32 b)
{
	// 从编码中剥离位数，避免直接比较打包整数改变分片次序。
	unsigned va = ceph_frag_value(a);
	unsigned vb = ceph_frag_value(b);
	// 左侧分片起点较小时应排在前面。
	if (va < vb)
		return -1;
	// 右侧起点较小时无需再看分片深度。
	if (va > vb)
		return 1;
	// 相同起点可能同时对应父分片与子分片。
	va = ceph_frag_bits(a);
	vb = ceph_frag_bits(b);
	// 较短的前缀先于同起点的细分片。
	if (va < vb)
		return -1;
	// 左侧前缀更长时排在后面。
	if (va > vb)
		return 1;
	// 两部分都相同，调用方才继续比较目录位置的低位。
	return 0;
}
