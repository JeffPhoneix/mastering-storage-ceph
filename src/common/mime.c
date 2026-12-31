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

#include <errno.h>
#include <stdio.h>

// 把以零结尾的属性值转换成可放入邮件头的可打印字节序列。
int mime_encode_as_qp(const char *input, char *output, int outlen)
{
	// 从一开始为结尾零计费，空输入不会触发实际写入。
	int ret = 1;
	char *o = output;
	// 按无符号字节读取，避免高位字节提升为负整数。
	const unsigned char *i = (const unsigned char*)input;
	// 即使输出空间耗尽也要扫描到结尾，才能返回完整容量。
	while (1) {
		int c = *i;
		if (c == '\0') {
			break;
		}
		// 高位字节、等号和控制字符都要展开成等号加两位十六进制数。
		else if ((c & 0x80) || (c == '=') || (is_control_character(c))) {
			// 剩余恰好三字节时格式化还要留出终止符，最后一位会被截断。
			if (outlen >= 3) {
				snprintf(o, outlen, "=%02X", c);
				// 后续写入从本段终止符处继续，整串只需一个结尾零。
				outlen -= 3;
				o += 3;
			}
			else
				// 容不下转义段就停止写入，避免后续短字符越过缺口。
				outlen = 0;
			// 无论是否写出，转义段都贡献三个字节。
			ret += 3;
		}
		else {
			// 普通字节原样输出，剩余一字节时只能写入终止符。
			if (outlen >= 1) {
				snprintf(o, outlen, "%c", c);
				outlen -= 1;
				o += 1;
			}
			// 试算容量时也计入这个普通字节。
			ret += 1;
		}
		++i;
	}
	return ret;
}

// 将单个十六进制字符转换为四位数值，大小写等价。
static inline signed int hexchar_to_int(unsigned int c)
{
	switch(c) {
	case '0':
		return 0;
	case '1':
		return 1;
	case '2':
		return 2;
	case '3':
		return 3;
	case '4':
		return 4;
	case '5':
		return 5;
	case '6':
		return 6;
	case '7':
		return 7;
	case '8':
		return 8;
	case '9':
		return 9;
	case 'A':
	case 'a':
		return 10;
	case 'B':
	case 'b':
		return 11;
	case 'C':
	case 'c':
		return 12;
	case 'D':
	case 'd':
		return 13;
	case 'E':
	case 'e':
		return 14;
	case 'F':
	case 'f':
		return 15;
	// 提前遇到字符串结尾也表示转义位缺失。
	case '\0':
	default:
	    return -EDOM;
	}
}

// 逐段还原字节，容量不足时继续校验余下输入。
int mime_decode_from_qp(const char *input, char *output, int outlen)
{
	// 预留一个结尾零的长度，空输入直接返回一。
	int ret = 1;
	char *o = output;
	const unsigned char *i = (const unsigned char*)input;
	while (1) {
		unsigned int c = *i;
		if (c == '\0') {
			break;
		}
		// 未转义的高位字节违反输入约束，直接报告域错误。
		else if (c & 0x80) {
			/* The high bit is never set in quoted-printable encoding! */
			return -EDOM;
		}
		// 等号后必须紧跟两位十六进制数。
		else if (c == '=') {
			int high = hexchar_to_int(*++i);
			// 高位非法时立即退出，避免越过结尾再读低位。
			if (high < 0)
				return -EINVAL;
			int low = hexchar_to_int(*++i);
			// 低位缺失或非法也统一返回参数错误。
			if (low < 0)
				return -EINVAL;
			// 两个半字节合成一个输出字节，结果可能是零。
			c = (high << 4) + low;
		}
		// 跳过普通字符或刚读取的最后一位，指向下一段。
		++i;

		// 输出空间按解码后的字节递减，格式化还需要一个结尾零。
		if (outlen >= 1) {
			snprintf(o, outlen, "%c", c);
			outlen -= 1;
			o += 1;
		}
		// 截断不影响所需长度，非法输入则已在上面提前返回。
		ret += 1;
	}
	return ret;
}
