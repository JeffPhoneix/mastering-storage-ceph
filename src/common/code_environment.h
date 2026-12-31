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

#ifndef CEPH_COMMON_CODE_ENVIRONMENT_H
#define CEPH_COMMON_CODE_ENVIRONMENT_H

// 描述代码在进程中的使用方式，独立于客户端或存储守护进程等实体类型。
enum code_environment_t {
  // 普通工具是全局初值，也用于未显式指定环境的上下文。
  CODE_ENVIRONMENT_UTILITY = 0,
  // 守护进程采用对应的配置默认值，启动流程还会检查是否需要派生子进程。
  CODE_ENVIRONMENT_DAEMON = 1,
  // 库模式默认关闭标准错误日志和退出时的日志刷新。
  CODE_ENVIRONMENT_LIBRARY = 2,
  // 静默工具沿用库的上述日志默认值，仍有独立的枚举值。
  CODE_ENVIRONMENT_UTILITY_NODOUT = 3,
};

#ifdef __cplusplus
#include <iosfwd>
#include <string>

// 两种语言访问同一份进程级环境，创建多个上下文不会得到多份全局变量。
extern "C" code_environment_t g_code_env;
// 只为前三种环境返回静态字符串，静默工具和未知值返回空指针。
extern "C" const char *code_environment_to_str(enum code_environment_t e);
// 流输出直接使用转换结果，未为缺失的名称提供替代文本。
std::ostream &operator<<(std::ostream &oss, const enum code_environment_t e);
// 调用方提供以字节计的缓冲区容量，返回零时才能使用结果。
extern "C" int get_process_name(char *buf, int len);
// 将平台取名失败统一转换成可直接使用的占位字符串。
std::string get_process_name_cpp();

#else

// 此处声明与 C++ 入口共用的全局环境和取名接口。
extern code_environment_t g_code_env;
const char *code_environment_to_str(const enum code_environment_t e);
extern int get_process_name(char *buf, int len);

#endif

#endif
