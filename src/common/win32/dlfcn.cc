// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <sstream>
#include <windows.h>

#include "common/errno.h"
#include "include/dlfcn_compat.h"


// 加载时忽略 POSIX 标志，PluginRegistry 首次得到空句柄后会改用插件根目录重试。
void* dlopen(const char *filename, int flags) {
  return LoadLibrary(filename);
}

// 释放一次模块引用，将系统的非零成功值转换为调用方约定的零。
int dlclose(void* handle) {
  //FreeLibrary returns 0 on error, as opposed to dlclose.
  return !FreeLibrary((HMODULE)handle);
}

// 从指定模块查找导出地址，插件注册表用空指针判断版本或初始化入口缺失。
void* dlsym(void* handle, const char* symbol) {
  return (void*)GetProcAddress((HMODULE)handle, symbol);
}

// 读取当前线程最近的系统错误，调用者需在下一次加载尝试前保存文本。
dl_errmsg_t dlerror() {
  return win32_lasterror_str();
}

