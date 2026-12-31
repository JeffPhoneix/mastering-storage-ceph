// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat Ltd
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


// CommandHandler 为文件系统和管理器等命令共用布尔参数解析规则。
// parse_bool 要求非空输出指针，数字转换还要求输入在视图末尾有空字符。
// 成功才改写结果，失败时向调用方的输出流追加提示并返回负的 EINVAL。
#ifndef COMMAND_HANDLER_H_
#define COMMAND_HANDLER_H_

#include <iosfwd>
#include <string_view>

class CommandHandler
{
public:
  /**
   * Parse true|yes|1 style boolean string from `bool_str`
   * `result` must be non-null.
   * `ss` will be populated with error message on error.
   *
   * @return 0 on success, else -EINVAL
   */
  int parse_bool(std::string_view str, bool* result, std::ostream& ss);
};

#endif
