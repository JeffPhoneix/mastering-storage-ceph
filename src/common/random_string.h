// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 * Copyright (C) 2015 Yehuda Sadeh <yehuda@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <string>
#include "include/common_fwd.h"

/* size should be the required string size + 1 */
// 以下缓冲区接口的容量至少为一，Base64 版本写入编码前缀，成功返回零，编码失败返回负值。
int gen_rand_base64(CephContext *cct, char *dest, size_t size);
// 允许大小写字母、数字、短横线和下划线，末字节写零。
void gen_rand_alphanumeric(CephContext *cct, char *dest, size_t size);
// 限定为小写字母和数字，容量包含终止符。
void gen_rand_alphanumeric_lower(CephContext *cct, char *dest, size_t size);
// 限定为大写字母和数字，容量包含终止符。
void gen_rand_alphanumeric_upper(CephContext *cct, char *dest, size_t size);
// 排除下划线，但仍可出现短横线和句点。
void gen_rand_alphanumeric_no_underscore(CephContext *cct, char *dest, size_t size);
// 只使用大小写字母与数字，不包含任何标点。
void gen_rand_alphanumeric_plain(CephContext *cct, char *dest, size_t size);
// 输出数字文本并保留可能出现的前导零。
void gen_rand_numeric(CephContext *cct, char *dest, size_t size);

// returns a std::string with 'size' random characters
// 字符串重载按可见长度生成，默认字符表允许短横线与下划线。
std::string gen_rand_alphanumeric(CephContext *cct, size_t size);
// 返回指定长度的小写字母数字串。
std::string gen_rand_alphanumeric_lower(CephContext *cct, size_t size);
// 返回指定长度的大写字母数字串。
std::string gen_rand_alphanumeric_upper(CephContext *cct, size_t size);
// 返回可含句点和短横线但不含下划线的字符串。
std::string gen_rand_alphanumeric_no_underscore(CephContext *cct, size_t size);
// 返回不含标点的大小写字母数字串。
std::string gen_rand_alphanumeric_plain(CephContext *cct, size_t size);
// 返回固定宽度的十进制数字文本，不做数值转换。
std::string gen_rand_numeric(CephContext *cct, size_t size);
