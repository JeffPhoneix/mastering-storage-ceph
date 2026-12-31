#ifdef __KERNEL__
# include <linux/crush/hash.h>
#else
# include "hash.h"
#endif

/*
 * Robert Jenkins' function for mixing 32-bit values
 * http://burtleburtle.net/bob/hash/evahash.html
 * a, b = random bits, c = input and output
 */
// 混合会原地改写三个无符号字，后续轮次依赖前轮的回绕结果。
#define crush_hashmix(a, b, c) do {			\
		a = a-b;  a = a-c;  a = a^(c>>13);	\
		b = b-c;  b = b-a;  b = b^(a<<8);	\
		c = c-a;  c = c-b;  c = c^(b>>13);	\
		a = a-b;  a = a-c;  a = a^(c>>12);	\
		b = b-c;  b = b-a;  b = b^(a<<16);	\
		c = c-a;  c = c-b;  c = c^(b>>5);	\
		a = a-b;  a = a-c;  a = a^(c>>3);	\
		b = b-c;  b = b-a;  b = b^(a<<10);	\
		c = c-a;  c = c-b;  c = c^(b>>15);	\
	} while (0)

// 固定种子使相同输入在不同映射调用中可复现。
#define crush_hash_seed 1315423911

// 单输入路径保留一份原值给第二轮。
static __u32 crush_hash32_rjenkins1(__u32 a)
{
	// 先把输入并入种子，再复制出可被首轮改写的工作值。
	__u32 hash = crush_hash_seed ^ a;
	__u32 b = a;
	__u32 x = 231232;
	__u32 y = 1232;
	// 首轮消耗副本，第二轮继续混入原输入。
	crush_hashmix(b, x, hash);
	crush_hashmix(y, a, hash);
	return hash;
}

// 双输入路径按固定顺序混合两个三十二位字。
static __u32 crush_hash32_rjenkins1_2(__u32 a, __u32 b)
{
	// 初始异或同时纳入两项，后续轮次区分参数顺序。
	__u32 hash = crush_hash_seed ^ a ^ b;
	__u32 x = 231232;
	__u32 y = 1232;
	// 第一轮改写两项，后两轮分别与辅助值继续混合。
	crush_hashmix(a, b, hash);
	crush_hashmix(x, a, hash);
	crush_hashmix(b, y, hash);
	return hash;
}

// 三输入路径用于将放置输入、候选编号和轮次一起抽样。
static __u32 crush_hash32_rjenkins1_3(__u32 a, __u32 b, __u32 c)
{
	// 将三个输入并入相同的初始状态。
	__u32 hash = crush_hash_seed ^ a ^ b ^ c;
	__u32 x = 231232;
	__u32 y = 1232;
	// 先混入前两个字，再用第三个字和辅助值更新状态。
	crush_hashmix(a, b, hash);
	crush_hashmix(c, x, hash);
	// 复用已改写的工作值，交换轮次会改变放置结果。
	crush_hashmix(y, a, hash);
	crush_hashmix(b, x, hash);
	crush_hashmix(y, c, hash);
	return hash;
}

// 四输入路径可把桶号纳入列表或树的抽样。
static __u32 crush_hash32_rjenkins1_4(__u32 a, __u32 b, __u32 c, __u32 d)
{
	// 四个输入都参与初始化。
	__u32 hash = crush_hash_seed ^ a ^ b ^ c ^ d;
	__u32 x = 231232;
	__u32 y = 1232;
	// 先按两对输入更新同一个累计值。
	crush_hashmix(a, b, hash);
	crush_hashmix(c, d, hash);
	// 再交替混入两对工作值和辅助值。
	crush_hashmix(a, x, hash);
	crush_hashmix(y, b, hash);
	crush_hashmix(c, x, hash);
	crush_hashmix(y, d, hash);
	return hash;
}

// 五输入路径以专用轮次处理额外的第五个字。
static __u32 crush_hash32_rjenkins1_5(__u32 a, __u32 b, __u32 c, __u32 d,
				      __u32 e)
{
	// 第五项从初始异或起就参与计算。
	__u32 hash = crush_hash_seed ^ a ^ b ^ c ^ d ^ e;
	__u32 x = 231232;
	__u32 y = 1232;
	// 前四项成对混合，第五项与辅助值配对。
	crush_hashmix(a, b, hash);
	crush_hashmix(c, d, hash);
	crush_hashmix(e, x, hash);
	// 按原参数顺序再次使用各轮改写后的工作值。
	crush_hashmix(y, a, hash);
	crush_hashmix(b, x, hash);
	crush_hashmix(y, c, hash);
	crush_hashmix(d, x, hash);
	crush_hashmix(y, e, hash);
	return hash;
}


// 按算法号选择单字哈希，未知类型返回零。
__u32 crush_hash32(int type, __u32 a)
{
	switch (type) {
	case CRUSH_HASH_RJENKINS1:
		return crush_hash32_rjenkins1(a);
	default:
		return 0;
	}
}

// 双字哈希可用于根据输入和设备编号判定是否排除设备。
__u32 crush_hash32_2(int type, __u32 a, __u32 b)
{
	switch (type) {
	case CRUSH_HASH_RJENKINS1:
		return crush_hash32_rjenkins1_2(a, b);
	default:
		// 未支持的类型不会自动退回默认算法。
		return 0;
	}
}

// 三字哈希供桶内排列和抽签使用。
__u32 crush_hash32_3(int type, __u32 a, __u32 b, __u32 c)
{
	switch (type) {
	case CRUSH_HASH_RJENKINS1:
		return crush_hash32_rjenkins1_3(a, b, c);
	default:
		// 未知算法产生零值，调用者不能据此区分合法零结果。
		return 0;
	}
}

// 四字哈希将不同桶中的同一候选区分开来。
__u32 crush_hash32_4(int type, __u32 a, __u32 b, __u32 c, __u32 d)
{
	switch (type) {
	case CRUSH_HASH_RJENKINS1:
		return crush_hash32_rjenkins1_4(a, b, c, d);
	default:
		// 算法号不匹配时不进入混合过程。
		return 0;
	}
}

// 五字接口保持所有输入的次序和位宽。
__u32 crush_hash32_5(int type, __u32 a, __u32 b, __u32 c, __u32 d, __u32 e)
{
	switch (type) {
	case CRUSH_HASH_RJENKINS1:
		return crush_hash32_rjenkins1_5(a, b, c, d, e);
	default:
		// 未知类型沿用其他入口的零返回约定。
		return 0;
	}
}

// 将哈希编号还原为图文本名称，未知值使用占位名。
const char *crush_hash_name(int type)
{
	switch (type) {
	case CRUSH_HASH_RJENKINS1:
		return "rjenkins1";
	default:
		return "unknown";
	}
}
