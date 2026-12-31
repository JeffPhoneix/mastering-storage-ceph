
#include "include/ceph_hash.h"
#include "include/int_types.h"

/*
 * Robert Jenkin's hash function.
 * http://burtleburtle.net/bob/hash/evahash.html
 * This is in the public domain.
 */
// 三路状态通过无符号减法、移位与异或相互混合，下一组字节沿用本轮结果。
#define mix(a, b, c)						\
	do {							\
		a = a - b;  a = a - c;  a = a ^ (c >> 13);	\
		b = b - c;  b = b - a;  b = b ^ (a << 8);	\
		c = c - a;  c = c - b;  c = c ^ (b >> 13);	\
		a = a - b;  a = a - c;  a = a ^ (c >> 12);	\
		b = b - c;  b = b - a;  b = b ^ (a << 16);	\
		c = c - a;  c = c - b;  c = c ^ (b >> 5);	\
		a = a - b;  a = a - c;  a = a ^ (c >> 3);	\
		b = b - c;  b = b - a;  b = b ^ (a << 10);	\
		c = c - a;  c = c - b;  c = c ^ (b >> 15);	\
	} while (0)

// 按指定字节数计算 Jenkins 哈希，键内的零字节也参与计算。
unsigned ceph_str_hash_rjenkins(const char *str, unsigned length)
{
	// 按无符号字节取值，避免高位为一的字节在提升时扩展符号。
	const unsigned char *k = (const unsigned char *)str;
	__u32 a, b, c;  /* the internal state */
	__u32 len;      /* how many key bytes still need mixing */

	/* Set up the internal state */
	// 另存剩余长度，收尾时还要混入完整键长。
	len = length;
	// 前两路使用固定起点，第三路从零开始以保持相同键的映射稳定。
	a = 0x9e3779b9;      /* the golden ratio; an arbitrary value */
	b = a;
	c = 0;               /* variable initialization of internal state */

	/* handle most of the key */
	// 每轮消耗十二字节，按小端顺序拼成三个字，无需输入地址按字对齐。
	while (len >= 12) {
		a = a + (k[0] + ((__u32)k[1] << 8) + ((__u32)k[2] << 16) +
			 ((__u32)k[3] << 24));
		b = b + (k[4] + ((__u32)k[5] << 8) + ((__u32)k[6] << 16) +
			 ((__u32)k[7] << 24));
		c = c + (k[8] + ((__u32)k[9] << 8) + ((__u32)k[10] << 16) +
			 ((__u32)k[11] << 24));
		// 先混合三路再移动指针，确保本组影响后续每一组。
		mix(a, b, c);
		k = k + 12;
		len = len - 12;
	}

	/* handle the last 11 bytes */
	// 总长度参与最后一轮，使末尾增加零字节也能改变输入状态。
	c = c + length;
	// 从实际尾长对应的分支逐级向下累加，只访问仍在键内的字节。
	switch (len) {            /* all the case statements fall through */
	case 11:
		c = c + ((__u32)k[10] << 24);
	case 10:
		c = c + ((__u32)k[9] << 16);
	case 9:
		c = c + ((__u32)k[8] << 8);
		/* the first byte of c is reserved for the length */
	// 第五至第八字节填入第二个字，首四字节留给第一路。
	case 8:
		b = b + ((__u32)k[7] << 24);
	case 7:
		b = b + ((__u32)k[6] << 16);
	case 6:
		b = b + ((__u32)k[5] << 8);
	case 5:
		b = b + k[4];
	case 4:
		a = a + ((__u32)k[3] << 24);
	case 3:
		a = a + ((__u32)k[2] << 16);
	case 2:
		a = a + ((__u32)k[1] << 8);
	case 1:
		a = a + k[0];
		/* case 0: nothing left to add */
	}
	// 即使没有尾字节，也要扩散刚加入的总长度。
	mix(a, b, c);

	// 第三路作为最终的三十二位哈希值。
	return c;
}

/*
 * linux dcache hash
 */
// 按 Linux 目录项哈希规则从零开始逐字节累积。
unsigned ceph_str_hash_linux(const char *str, unsigned length)
{
	unsigned hash = 0;

	// 按长度消费字节，空键直接保留零值。
	while (length--) {
		unsigned char c = *str++;
		// 同一字节的左右移位结果都加入前缀哈希，再以无符号乘法更新。
		hash = (hash + (c << 4) + (c >> 4)) * 11;
	}
	return hash;
}


// 按调用方指定的算法计算键哈希，存储池用返回值构造原始放置组标识。
unsigned ceph_str_hash(int type, const char *s, unsigned len)
{
	switch (type) {
	case CEPH_STR_HASH_LINUX:
		return ceph_str_hash_linux(s, len);
	case CEPH_STR_HASH_RJENKINS:
		return ceph_str_hash_rjenkins(s, len);
	default:
		// 未知类型转为无符号全一值，调用方无法仅凭这个结果判定类型是否合法。
		return -1;
	}
}

// 返回算法编号对应的静态名称，未知编号统一显示为 unknown。
const char *ceph_str_hash_name(int type)
{
	switch (type) {
	case CEPH_STR_HASH_LINUX:
		return "linux";
	case CEPH_STR_HASH_RJENKINS:
		return "rjenkins";
	default:
		return "unknown";
	}
}

// 检查编号是否有对应实现，目录项哈希调用方可在分派前据此断言。
bool ceph_str_hash_valid(int type)
{
        switch (type) {
        case CEPH_STR_HASH_LINUX:
        case CEPH_STR_HASH_RJENKINS:
                return true;
        default:
                return false;
        }
}
