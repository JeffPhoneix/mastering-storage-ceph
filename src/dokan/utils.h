/*
 * ceph-dokan - Win32 CephFS client based on Dokan
 *
 * Copyright (C) 2021 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#pragma once

#include "include/compat.h"

// 将 Unix 整秒写入调用方提供的 Windows 文件时间结构。
void to_filetime(time_t t, LPFILETIME pft);
// 将 Windows 文件时间换成 Unix 整秒，舍去不足一秒的部分。
void to_unix_time(FILETIME ft, time_t *t);
