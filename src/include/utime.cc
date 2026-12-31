// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "utime.h"
#include "common/Formatter.h"
#include "common/strtol.h"
#include "include/timegm.h"

#include <iomanip> // for std::setw()

#include <errno.h>

void utime_t::dump(ceph::Formatter *f) const
{
  f->dump_int("seconds", tv.tv_sec);
  f->dump_int("nanoseconds", tv.tv_nsec);
}

std::list<utime_t> utime_t::generate_test_instances()
{
  std::list<utime_t> o;
  o.push_back(utime_t());
  o.push_back(utime_t());
  o.back().tv.tv_sec = static_cast<__u32>((1L << 32) - 1);
  o.push_back(utime_t());
  o.back().tv.tv_nsec = static_cast<__u32>((1L << 32) - 1);
  return o;
}

// 按秒数选择时长或 UTC 日期，绝对时间保留六位微秒。
std::ostream& utime_t::gmtime(std::ostream& out, bool legacy_form) const {
  out.setf(std::ios::right);
  // 暂存原填充字符，供日期和小数部分补零后恢复。
  char oldfill = out.fill();
  out.fill('0');
  // 阈值固定按十个三百六十五天计算，纪元附近的时间也会走时长分支。
  if (sec() < ((time_t)(60*60*24*365*10))) {
    // raw seconds.  this looks like a relative time.
    out << (long)sec() << "." << std::setw(6) << usec();
  } else {
    // this looks like an absolute time.
    //  conform to http://en.wikipedia.org/wiki/ISO_8601
    struct tm bdt;
    time_t tt = sec();
    // 将整秒展开到局部 UTC 日历，亚秒部分单独输出。
    gmtime_r(&tt, &bdt);
    out << std::setw(4) << (bdt.tm_year+1900)  // 2007 -> '07'
	<< '-' << std::setw(2) << (bdt.tm_mon+1)
	<< '-' << std::setw(2) << bdt.tm_mday;
    // 旧格式使用空格，默认使用字母 T，两种绝对时间都附加 UTC 标记。
    if (legacy_form) {
      out << ' ';
    } else {
      out << 'T';
    }
    out << std::setw(2) << bdt.tm_hour
	<< ':' << std::setw(2) << bdt.tm_min
	<< ':' << std::setw(2) << bdt.tm_sec;
    out << "." << std::setw(6) << usec();
    out << "Z";
  }
  // 恢复填充字符并清除右对齐位，未保存完整的原始格式标志。
  out.fill(oldfill);
  out.unsetf(std::ios::right);
  return out;
}

// 以纳秒精度输出 UTC 日期，时长分支保持原有微秒格式。
std::ostream& utime_t::gmtime_nsec(std::ostream& out) const {
  out.setf(std::ios::right);
  char oldfill = out.fill();
  out.fill('0');
  // 短时长提前选用六位小数，函数名不保证所有值都有九位小数。
  if (sec() < ((time_t)(60*60*24*365*10))) {
    // raw seconds.  this looks like a relative time.
    out << (long)sec() << "." << std::setw(6) << usec();
  } else {
    // this looks like an absolute time.
    //  conform to http://en.wikipedia.org/wiki/ISO_8601
    struct tm bdt;
    time_t tt = sec();
    // 按 UTC 拆分年月日和时分秒，无需应用本地时区。
    gmtime_r(&tt, &bdt);
    out << std::setw(4) << (bdt.tm_year+1900)  // 2007 -> '07'
	<< '-' << std::setw(2) << (bdt.tm_mon+1)
	<< '-' << std::setw(2) << bdt.tm_mday
	<< 'T'
	<< std::setw(2) << bdt.tm_hour
	<< ':' << std::setw(2) << bdt.tm_min
	<< ':' << std::setw(2) << bdt.tm_sec;
    // 直接输出纳秒字段，避免经微秒换算丢失末三位。
    out << "." << std::setw(9) << nsec();
    out << "Z";
  }
  // 恢复原填充字符，结束本次右对齐输出。
  out.fill(oldfill);
  out.unsetf(std::ios::right);
  return out;
}

// 绝对时间按 UTC 转为传统文本，短时长沿用秒和微秒。
std::ostream& utime_t::asctime(std::ostream& out) const {
  out.setf(std::ios::right);
  char oldfill = out.fill();
  out.fill('0');
  // 沿用同一时长阈值，短值无需展开日历。
  if (sec() < ((time_t)(60*60*24*365*10))) {
    // raw seconds.  this looks like a relative time.
    out << (long)sec() << "." << std::setw(6) << usec();
  } else {
    // this looks like an absolute time.
    struct tm bdt;
    time_t tt = sec();
    // 先按 UTC 展开，避免本地时区改变显示的日期。
    gmtime_r(&tt, &bdt);

    char buf[128];
    // 将日历写入局部数组，绝对时间在此只保留整秒。
    asctime_r(&bdt, buf);
    int len = strlen(buf);
    // 仅去掉库函数附带的末尾换行，让调用方控制换行位置。
    if (buf[len - 1] == '\n')
      buf[len - 1] = '\0';
    out << buf;
  }
  // 退出前恢复填充字符并清除右对齐位。
  out.fill(oldfill);
  out.unsetf(std::ios::right);
  return out;
}

// 按本地日历输出绝对时间，默认附上该时刻的时区偏移。
std::ostream& utime_t::localtime(std::ostream& out, bool legacy_form) const {
  out.setf(std::ios::right);
  char oldfill = out.fill();
  out.fill('0');
  // 小于固定阈值时只输出时长，不附加本地时区。
  if (sec() < ((time_t)(60*60*24*365*10))) {
    // raw seconds.  this looks like a relative time.
    out << (long)sec() << "." << std::setw(6) << usec();
  } else {
    // this looks like an absolute time.
    //  conform to http://en.wikipedia.org/wiki/ISO_8601
    struct tm bdt;
    time_t tt = sec();
    // 按目标时间对应的本地时区规则展开日历，供日期和偏移共同使用。
    localtime_r(&tt, &bdt);
    out << std::setw(4) << (bdt.tm_year+1900)  // 2007 -> '07'
    << '-' << std::setw(2) << (bdt.tm_mon+1)
    << '-' << std::setw(2) << bdt.tm_mday;
    // 旧格式用空格分隔，默认格式用字母 T。
    if (legacy_form) {
      out << ' ';
    } else {
      out << 'T';
    }
    out << std::setw(2) << bdt.tm_hour
    << ':' << std::setw(2) << bdt.tm_min
    << ':' << std::setw(2) << bdt.tm_sec;
    out << "." << std::setw(6) << usec();
    // 只有默认格式追加时区，微秒部分在两种格式中都保留。
    if (!legacy_form) {
      char buf[32] = { 0 };
      // 从同一份本地日历提取数字偏移，避免改用当前时刻的偏移。
      strftime(buf, sizeof(buf), "%z", &bdt);
      out << buf;
    }
  }
  // 还原原填充字符并清除右对齐位，供后续流插入继续使用。
  out.fill(oldfill);
  out.unsetf(std::ios::right);
  return out;
}

// 先尝试日历日期，再尝试以点分隔的整数秒和微秒，成功后写回纪元秒。
int utime_t::parse_date(const std::string& date, uint64_t *epoch, uint64_t *nsec,
                        std::string *out_date,
			std::string *out_time) {
  struct tm tm;
  // 清零未解析的日历字段，使仅给日期的输入从当天零点开始。
  memset(&tm, 0, sizeof(tm));

  // 请求纳秒输出时先置零，即使后续失败也可能已修改该输出。
  if (nsec)
    *nsec = 0;

  // 解析年月日并保留首个未消费字符，供后续判断是否带时间。
  const char *p = strptime(date.c_str(), "%Y-%m-%d", &tm);
  if (p) {
    // 仅空格或字母 T 引出时分秒，其他后缀在此不会触发时间解析。
    if (*p == ' ' || *p == 'T') {
      p++;
      // strptime doesn't understand fractional/decimal seconds, and
      // it also only takes format chars or literals, so we have to
      // get creative.
      // 复制有限长度的时间文本作为格式底稿，保留小数等需要逐字匹配的部分。
      char fmt[32] = {0};
      strncpy(fmt, p, sizeof(fmt) - 1);
      // 按两位时分秒的固定位置写入转换指令，分与秒之间沿用原字符。
      fmt[0] = '%';
      fmt[1] = 'H';
      fmt[2] = ':';
      fmt[3] = '%';
      fmt[4] = 'M';
      fmt[6] = '%';
      fmt[7] = 'S';
      const char *subsec = 0;
      // 从八字符时间之后检查小数点或时区符号。
      char *q = fmt + 8;
      // 遇到小数点时分别记录原串中的数字起点和格式串中的扫描位置。
      if (*q == '.') {
	++q;
	subsec = p + 9;
	q = fmt + 9;
	// 逐位越过小数数字，让格式串保留这些字面量并定位后面的偏移。
	while (*q && isdigit(*q)) {
	  ++q;
	}
      }
      // look for tz...
      // 正负号引出数字时区，将格式尾部替换为时区转换指令。
      if (*q == '-' || *q == '+') {
	*q = '%';
	*(q+1) = 'z';
	*(q+2) = 0;
      }
      // 用拼好的格式解析时间，此处只检查匹配是否成功，不要求消耗完整输入。
      p = strptime(p, fmt, &tm);
      // 日期已匹配但时间不匹配时直接报参数错误，不再尝试数字形式。
      if (!p) {
	return -EINVAL;
      }
      // 仅调用方需要纳秒且原串含小数点时才转换小数部分。
      if (nsec && subsec) {
	unsigned i;
	char buf[10]; /* 9 digit + null termination */
	// 最多取前九位十进制数字，超出纳秒精度的位直接舍弃。
	for (i = 0; (i < sizeof(buf) - 1) && isdigit(*subsec); ++i, ++subsec) {
	  buf[i] = *subsec;
	}
	// 不足九位时在右侧补零，例如日期时间后的点五代表五亿纳秒。
	for (; i < sizeof(buf) - 1; ++i) {
	  buf[i] = '0';
	}
	// 添加终止符，使整数转换只读这九位数字。
	buf[i] = '\0';
	std::string err;
	// 强制按十进制读取，避免前导零改变进制。
	*nsec = (uint64_t)strict_strtol(buf, 10, &err);
	// 转换报告错误时立即返回，纪元秒尚未写回。
	if (!err.empty()) {
	  return -EINVAL;
	}
      }
    }
  } else {
    // 日期前缀不匹配才走数字路径，点后按整数微秒读，不按十进制秒的小数读。
    int sec, usec;
    int r = sscanf(date.c_str(), "%d.%d", &sec, &usec);
    // 两个整数都必须读到，单独给出秒数会返回参数错误。
    if (r != 2) {
      return -EINVAL;
    }

    time_t tt = sec;
    // 将秒数先展开成 UTC 日历，以复用下方的纪元换算。
    gmtime_r(&tt, &tm);

    // 调用方不需要纳秒时省去换算，但上方仍要求读到微秒。
    if (nsec) {
      // 每微秒换成一千纳秒，此处不限制微秒字段的位数。
      *nsec = (uint64_t)usec * 1000;
    }
  }

  // 非 Windows 路径取出日历偏移并清零，Windows 路径使用平台的 _timezone 值。
  #ifndef _WIN32
  // apply the tm_gmtoff manually below, since none of mktime,
  // gmtime, and localtime seem to do it.  zero it out here just in
  // case some other libc *does* apply it.  :(
  auto gmtoff = tm.tm_gmtoff;
  tm.tm_gmtoff = 0;
  #else
  auto gmtoff = _timezone;
  #endif /* _WIN32 */

  // 先把日历字段视作 UTC 计算整秒，再单独扣除偏移。
  time_t t = internal_timegm(&tm);
  // 此处虽检查指针，下方仍无条件解引用，调用方必须传入有效的秒数地址。
  if (epoch)
    *epoch = (uint64_t)t;

  // 只调整纪元秒，保留原日历字段供可选文本输出。
  *epoch -= gmtoff;

  // 按请求返回偏移调整前的日历日期。
  if (out_date) {
    char buf[32];
    strftime(buf, sizeof(buf), "%Y-%m-%d", &tm);
    *out_date = buf;
  }
  // 时间文本只含时分秒，不附小数和时区。
  if (out_time) {
    char buf[32];
    strftime(buf, sizeof(buf), "%H:%M:%S", &tm);
    *out_time = buf;
  }

  // 所需输出都已写回，返回零表示本次解析成功。
  return 0;
}
