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
#include "common/safe_io.h"
#include "common/SubProcess.h"

#include <sstream>

#include <errno.h>

// RBD 回收站用此入口解析到期时刻，是否早于当前时间由调用方判断。
int utime_t::invoke_date(const std::string& date_str, utime_t *result) {
  // 这里仅预留输出空间，读取操作不会自动补字符串终止符。
  char buf[256];

  // 关闭子进程标准输入，只用管道接收标准输出，错误输出沿用父进程。
  SubProcess bin_date("/bin/date", SubProcess::CLOSE, SubProcess::PIPE,
						      SubProcess::KEEP);
  // 日期文本作为单独参数传入，要求依次输出纪元秒和秒内纳秒。
  bin_date.add_cmd_args("-d", date_str.c_str(), "+%s %N", NULL);

  // 启动失败直接透传负错误码，此时没有待回收的已启动子进程。
  int r = bin_date.spawn();
  if (r < 0) return r;

  // 先读管道直到填满或遇到文件尾，读取被信号打断时由 safe_read 重试。
  ssize_t n = safe_read(bin_date.get_stdout(), buf, sizeof(buf));

  // 即使读取失败也要等待子进程退出，再统一判断两阶段结果。
  r = bin_date.join();
  // 非正常返回、读失败或没有输出均折算为参数错误，保留原结果。
  if (r || n <= 0) return -EINVAL;

  uint64_t epoch, nsec;
  // 构造流时未按 n 限长，不能由读取成功推断缓冲区已有终止符。
  std::istringstream iss(buf);

  // 按请求的字段顺序提取数值，这里未另查流的失败状态。
  iss >> epoch;
  iss >> nsec;

  // 移入回收站时用绝对时刻减去当前时间求延迟，清理回收站时直接取纪元秒作为截止时间。
  *result = utime_t(epoch, nsec);

  return 0;
}
