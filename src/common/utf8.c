// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#include "common/utf8.h"

#include <string.h>

/*
 * http://www.unicode.org/versions/Unicode6.0.0/ch03.pdf - page 94
 *
 * Table 3-7. Well-Formed UTF-8 Byte Sequences
 *
 * +--------------------+------------+-------------+------------+-------------+
 * | Code Points        | First Byte | Second Byte | Third Byte | Fourth Byte |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+0000..U+007F     | 00..7F     |             |            |             |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+0080..U+07FF     | C2..DF     | 80..BF      |            |             |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+0800..U+0FFF     | E0         | A0..BF      | 80..BF     |             |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+1000..U+CFFF     | E1..EC     | 80..BF      | 80..BF     |             |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+D000..U+D7FF     | ED         | 80..9F      | 80..BF     |             |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+E000..U+FFFF     | EE..EF     | 80..BF      | 80..BF     |             |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+10000..U+3FFFF   | F0         | 90..BF      | 80..BF     | 80..BF      |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+40000..U+FFFFF   | F1..F3     | 80..BF      | 80..BF     | 80..BF      |
 * +--------------------+------------+-------------+------------+-------------+
 * | U+100000..U+10FFFF | F4         | 80..8F      | 80..BF     | 80..BF      |
 * +--------------------+------------+-------------+------------+-------------+
 */

// 从首字节最高位开始数连续的 1，用来核对多字节序列长度。
static int high_bits_set(int c)
{
	int ret = 0;
	while (1) {
		// 遇到第一个零位就结束，后面的载荷位不计入长度。
		if ((c & 0x80) != 0x080)
			break;
		// 左移后继续检查原先的下一位。
		c <<= 1;
		++ret;
	}
	return ret;
}

/* Encode a 31-bit UTF8 code point to 'buf'.
 * Assumes buf is of size MAX_UTF8_SZ
 * Returns -1 on failure; number of bytes in the encoded value otherwise.
 */
// 按旧接口将最多三十一位的数值拆成字节，返回实际写入长度。
int encode_utf8(unsigned long u, unsigned char *buf)
{
	/* Unroll loop for common code points  */
	// ASCII 只写一个字节，零值也算一个有效输出字节。
	if (u <= 0x0000007F) {
		buf[0] = u;
		return 1;
	// 两字节形式把高五位放在首字节，低六位放在续字节。
	} else if (u <= 0x000007FF) {
		buf[0] = 0xC0 | (u >> 6);
		buf[1] = 0x80 | (u & 0x3F);
		return 2;
	// 三字节分支只看数值上界，不在此处排除代理区。
	} else if (u <= 0x0000FFFF) {
		buf[0] = 0xE0 | (u >> 12);
		buf[1] = 0x80 | ((u >> 6) & 0x3F);
		buf[2] = 0x80 | (u & 0x3F);
		return 3;
	// 四字节分支可超过 Unicode 上限，写出成功不能替代校验。
	} else if (u <= 0x001FFFFF) {
		buf[0] = 0xF0 | (u >> 18);
		buf[1] = 0x80 | ((u >> 12) & 0x3F);
		buf[2] = 0x80 | ((u >> 6) & 0x3F);
		buf[3] = 0x80 | (u & 0x3F);
		return 4;
	} else {
		/* Rare/illegal code points */
		// 旧式五字节形式从末尾开始，每轮取最低六位。
		if (u <= 0x03FFFFFF) {
			for (int i = 4; i >= 1; --i) {
				buf[i] = 0x80 | (u & 0x3F);
				u >>= 6;
			}
			// 剩余高位与五字节前缀合并。
			buf[0] = 0xF8 | u;
			return 5;
		// 六字节形式用五个续字节容纳低三十位。
		} else if (u <= 0x7FFFFFFF) {
			for (int i = 5; i >= 1; --i) {
				buf[i] = 0x80 | (u & 0x3F);
				u >>= 6;
			}
			// 剩余一位写入首字节的最低位。
			buf[0] = 0xFC | u;
			return 6;
		}
		// 超过三十一位时没有对应的输出形式。
		return -1;
	}
}

/*
 * Decode a UTF8 character from an array of bytes. Return character code.
 * Upon error, return INVALID_UTF8_CHAR.
 */
// 按调用方给出的单字符长度拼回数值，校验条件与整串入口不同。
unsigned long decode_utf8(unsigned char *buf, int nbytes)
{
	unsigned long code;
	int i, j;

	// 无可读字节时不能访问首字节。
	if (nbytes <= 0)
		return INVALID_UTF8_CHAR;

	// 单字节只接受最高位为零的值。
	if (nbytes == 1) {
		if (buf[0] >= 0x80)
			return INVALID_UTF8_CHAR;
		return buf[0];
	}

	// 多字节首部声明的长度必须与实参一致。
	i = high_bits_set(buf[0]);
	if (i != nbytes)
		return INVALID_UTF8_CHAR;
	// 去掉前导标志位，只保留首字节载荷。
	code = buf[0] & (0xff >> i);
	// 按原次序检查每个续字节并拼入六位。
	for (j = 1; j < nbytes; ++j) {
		// 续字节高两位必须为二进制的 10。
		if ((buf[j] & 0xc0) != 0x80)
			    return INVALID_UTF8_CHAR;
		// 累计值左移后低六位刚好容纳本轮载荷。
		code = (code << 6) | (buf[j] & 0x3f);
	}

	// Check for invalid code points
	// 本入口单独拒绝这两个非字符码位。
	if (code == 0xFFFE)
	    return INVALID_UTF8_CHAR;
	if (code == 0xFFFF)
	    return INVALID_UTF8_CHAR;
	// 代理区数值不能作为独立字符返回。
	if (code >= 0xD800 && code <= 0xDFFF)
	    return INVALID_UTF8_CHAR;

	// 此处未检查最短编码或 Unicode 上限，验证整段输入需另用 check_utf8。
	return code;
}

// 从头验证指定字节范围，遇错返回当前序列的起始位置。
int check_utf8(const char *buf, int len)
{
	/*
	 * "char" is "signed" on x86 but "unsigned" on aarch64 by default.
	 * Below code depends on signed/unsigned comparisons, define an
	 * unsigned buffer explicitly to fix the gap.
	 */
	const unsigned char *bufu = (const unsigned char *)buf;
	// 位置从一开始，保留零表示整段有效。
	int err_pos = 1;

	// 每轮验证一个完整序列，调用方须传非负剩余字节数。
	while (len) {
		int nbytes;
		unsigned char byte1 = bufu[0];

		/* 00..7F */
		// ASCII 直接消费一个字节，内嵌零不会结束扫描。
		if (byte1 <= 0x7F) {
			nbytes = 1;
		/* C2..DF, 80..BF */
		// 至少剩两字节才读续字节，首字节从 C2 起以排除过长编码。
		} else if (len >= 2 && byte1 >= 0xC2 && byte1 <= 0xDF &&
				(signed char)bufu[1] <= (signed char)0xBF) {
			nbytes = 2;
		// 只有剩余长度足够时才尝试三字节组合。
		} else if (len >= 3) {
			unsigned char byte2 = bufu[1];

			/* Is byte2, byte3 between 0x80 ~ 0xBF */
			// 按有符号字节比较，负数中的最低六十四个值对应 80 至 BF。
			int byte2_ok = (signed char)byte2 <= (signed char)0xBF;
			int byte3_ok = (signed char)bufu[2] <= (signed char)0xBF;

			// E0 的下界排除过长编码，ED 的上界避开代理区。
			if (byte2_ok && byte3_ok &&
					/* E0, A0..BF, 80..BF */
					((byte1 == 0xE0 && byte2 >= 0xA0) ||
					 /* E1..EC, 80..BF, 80..BF */
					 (byte1 >= 0xE1 && byte1 <= 0xEC) ||
					 /* ED, 80..9F, 80..BF */
					 (byte1 == 0xED && byte2 <= 0x9F) ||
					 /* EE..EF, 80..BF, 80..BF */
					 (byte1 >= 0xEE && byte1 <= 0xEF))) {
				nbytes = 3;
			// 三字节路径未命中且仍有第四字节时再尝试四字节编码。
			} else if (len >= 4) {
				/* Is byte4 between 0x80 ~ 0xBF */
				int byte4_ok = (signed char)bufu[3] <= (signed char)0xBF;

				// F0 的下界保证至少为 U+10000，F4 的上界限定到 U+10FFFF。
				if (byte2_ok && byte3_ok && byte4_ok &&
						/* F0, 90..BF, 80..BF, 80..BF */
						((byte1 == 0xF0 && byte2 >= 0x90) ||
						 /* F1..F3, 80..BF, 80..BF, 80..BF */
						 (byte1 >= 0xF1 && byte1 <= 0xF3) ||
						 /* F4, 80..8F, 80..BF, 80..BF */
						 (byte1 == 0xF4 && byte2 <= 0x8F))) {
					nbytes = 4;
				} else {
					// 四字节也不匹配时报告序列开头，即使错误在续字节。
					return err_pos;
				}
			} else {
				// 只剩三个字节且无法组成合法序列，不能再读取第四字节。
				return err_pos;
			}
		} else {
			// 剩余不足三字节且较短形式均未匹配，按截断或非法首部处理。
			return err_pos;
		}

		// 剩余长度、报错位置和读指针按相同字节数同步推进。
		len -= nbytes;
		err_pos += nbytes;
		bufu += nbytes;
	}

	// 所有序列都完整通过才返回零，空输入也满足条件。
	return 0;
}

// 零结尾入口只校验首个零之前的字节。
int check_utf8_cstr(const char *buf)
{
	return check_utf8(buf, strlen(buf));
}

// 识别低位非零控制字节和 DEL，与多字节编码合法性分开判断。
int is_control_character(int c)
{
	return (((c != 0) && (c < 0x20)) || (c == 0x7f));
}

// 在显式长度内定位第一个控制字节，供扩展属性决定是否转码。
int check_for_control_characters(const char *buf, int len)
{
	int i;
	// 即使遇到零字节也继续检查范围内的后续字节。
	for (i = 0; i < len; ++i) {
		// 先转为无符号字节，避免高位字节被当作负数命中低值条件。
		if (is_control_character((int)(unsigned char)buf[i])) {
			// 返回下标加一，使首字节命中也能区别于未发现。
 			return i + 1;
		}
	}
	return 0;
}

// 用字符串长度限定控制字符检查，终止符之后不再扫描。
int check_for_control_characters_cstr(const char *buf)
{
	return check_for_control_characters(buf, strlen(buf));
}
