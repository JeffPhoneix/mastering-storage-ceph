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

#include "utils.h"

// 将 CephFS 属性中的秒数转换成 Windows 查询和枚举使用的时间。
void to_filetime(time_t t, LPFILETIME pft)
{
  // Note that LONGLONG is a 64-bit value
  // 每秒含一千万个百纳秒单位，再补上从 1601 年到 1970 年的纪元差。
  LONGLONG ll = (t * 10000000LL) + 116444736000000000LL;
  // 将同一个计数拆成低、高两个 32 位字段，保留跨字进位。
  pft->dwLowDateTime = (DWORD)ll;
  pft->dwHighDateTime = ll >> 32;
}

// 设置时间属性时把 Windows 的百纳秒计数还原为 Unix 秒数。
void to_unix_time(FILETIME ft, time_t *t)
{
  // 先拼回无符号 64 位计数，避免分开换算两个半字造成精度损失。
  ULARGE_INTEGER ui;
  ui.LowPart  = ft.dwLowDateTime;
  ui.HighPart = ft.dwHighDateTime;

  // 整除丢弃亚秒部分，再扣除两个纪元相差的秒数。
  *t = (LONGLONG)(ui.QuadPart / 10000000ULL - 11644473600ULL);
}
