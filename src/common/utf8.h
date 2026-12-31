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

#ifndef CEPH_COMMON_UTF8_H
#define CEPH_COMMON_UTF8_H

// 旧编码接口最长可写六字节，整串校验只接受一至四字节序列。
#define MAX_UTF8_SZ 6
// 单字符解码用此哨兵报告失败，与整串校验的位置返回值不同。
#define INVALID_UTF8_CHAR 0xfffffffful

#ifdef __cplusplus
extern "C" {
#endif

/* Checks if a buffer is valid UTF-8.
 * Returns 0 if it is, and one plus the offset of the first invalid byte
 * if it is not.
 */
// 长度须为非负字节数，失败返回异常序列起点的字节偏移加一。
int check_utf8(const char *buf, int len);

/* Checks if a null-terminated string is valid UTF-8.
 * Returns 0 if it is, and one plus the offset of the first invalid byte
 * if it is not.
 */
// 只验证首个零字节前的内容，含内嵌零的范围应显式传长。
int check_utf8_cstr(const char *buf);

/* Returns true if 'ch' is a control character.
 * We do count newline as a control character, but not NULL.
 */
// 按字节判断，包含换行和 DEL，排除零字节。
int is_control_character(int ch);

/* Checks if a buffer contains control characters.
 */
// 返回首个控制字节的偏移加一，零表示未发现。
int check_for_control_characters(const char *buf, int len);

/* Checks if a null-terminated string contains control characters.
 */
// 扫描范围由字符串终止符限定，不检查其后的字节。
int check_for_control_characters_cstr(const char *buf);

/* Encode a 31-bit UTF8 code point to 'buf'.
 * Assumes buf is of size MAX_UTF8_SZ
 * Returns -1 on failure; number of bytes in the encoded value otherwise.
 */
// 调用方提供六字节空间，成功返回写入长度，不追加终止符。
int encode_utf8(unsigned long u, unsigned char *buf);

/*
 * Decode a UTF8 character from an array of bytes. Return character code.
 * Upon error, return INVALID_UTF8_CHAR.
 */
// 输入长度应恰好覆盖一个字符，成功还原数值不代表满足整串校验规则。
unsigned long decode_utf8(unsigned char *buf, int nbytes);

#ifdef __cplusplus
}
#endif

#endif
