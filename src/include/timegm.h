//  (C) Copyright Howard Hinnant
//  (C) Copyright 2010-2011 Vicente J. Botet Escriba
//  Use, modification and distribution are subject to the Boost Software License,
//  Version 1.0. (See accompanying file LICENSE_1_0.txt or copy at
//  http://www.boost.org/LICENSE_1_0.txt).

//===-------------------------- locale ------------------------------------===//
//
//                     The LLVM Compiler Infrastructure
//
// This file is dual licensed under the MIT and the University of Illinois Open
// Source Licenses. See LICENSE.TXT for details.
//
//===----------------------------------------------------------------------===//

// This code was adapted by Vicente from Howard Hinnant's experimental work
// on chrono i/o to Boost and some functions from libc++/locale to emulate the missing time_get::get()

#ifndef BOOST_CHRONO_IO_TIME_POINT_IO_H
#define BOOST_CHRONO_IO_TIME_POINT_IO_H

#include <time.h>

// 按公历规则返回零或一，结果直接用作月份表的行下标。
static int32_t is_leap(int32_t year) {
  // 能被四百整除的世纪年仍有二月二十九日。
  if(year % 400 == 0)
    return 1;
  // 其余世纪年按平年计算，须在四年规则之前排除。
  if(year % 100 == 0)
    return 0;
  // 普通年份每四年多一天。
  if(year % 4 == 0)
    return 1;
  // 其余年份使用平年累计天数。
  return 0;
}

// 按完整年份累计到目标年元旦，供两个年初相减。
static int32_t days_from_0(int32_t year) {
  // 当年尚未过完，只计前一年及更早的整年。
  year--;
  // 每年先计三百六十五天，再按四年、百年和四百年规则补闰日。
  return 365 * year + (year / 400) - (year/100) + (year / 4);
}

// 把年初换算成相对一九七〇年元旦的有符号天数。
int32_t static days_from_1970(int32_t year) {
  // 固定纪元的累计天数只需计算一次。
  static const int days_from_0_to_1970 = days_from_0(1970);
  return days_from_0(year) - days_from_0_to_1970;
}

// 输入从一开始的月份和日号，返回从零开始的年内日序。
static int32_t days_from_1jan(int32_t year,int32_t month,int32_t day) {
  // 两行分别保存平年和闰年各月一日之前的天数。
  static const int32_t days[2][12] =
  {
    { 0,31,59,90,120,151,181,212,243,273,304,334},
    { 0,31,60,91,121,152,182,213,244,274,305,335}
  };

  // 月份先换为数组下标，日号减一使元旦偏移为零。
  return days[is_leap(year)][month-1] + day - 1;
}

// 按 UTC 日历计算纪元秒，时区偏移由 parse_date 另行扣除。
static  time_t internal_timegm(tm const *t) {
  // 还原完整年份，月份暂时沿用 tm 从零开始的约定。
  int year = t->tm_year + 1900;
  int month = t->tm_mon;
  // 超过十二月时先把完整的十二个月进到年份。
  if(month > 11)
  {
    year += month/12;
    // 留下当年月份，保证后续查表不越过十二月。
    month %= 12;
  }
  // 负月份需要向前借年，不能直接拿负余数查表。
  else if(month < 0)
  {
    // 向上取整算出最少借年数，例如负一月偏移回到上一年十二月。
    int years_diff = (-month + 11)/12;
    year -= years_diff;
    // 补回借出的月份，使下标落在零到十一。
    month+=12 * years_diff;
  }
  // 转换为年内日序函数所需的一到十二月。
  month++;
  int day = t->tm_mday;
  // 按调整后的年份选择闰年表，日号直接参与偏移计算。
  int day_of_year = days_from_1jan(year,month,day);
  // 年初距纪元的天数加上年内偏移才是目标日期的整天数。
  int days_since_epoch = days_from_1970(year) + day_of_year ;

  // 每天固定按八万六千四百秒计算，不引入本地夏令时规则。
  time_t seconds_in_day = 3600 * 24;
  // 在整天对应的秒数上累加时、分、秒，亚秒部分由调用方保留。
  time_t result = seconds_in_day * days_since_epoch + 3600 * t->tm_hour + 60 * t->tm_min + t->tm_sec;

  return result;
}

#endif
