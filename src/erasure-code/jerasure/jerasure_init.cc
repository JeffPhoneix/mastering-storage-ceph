// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#include "common/debug.h"
#include "jerasure_init.h"

extern "C" {
#include "galois.h"
}

#define dout_context g_ceph_context

// 插件注册前按给定的字宽列表预先初始化库的有限域运算。
extern "C" int jerasure_init(int count, int *words)
{
  // 按数组顺序遍历 count 个字宽，每项以位为单位。
  for(int i = 0; i < count; i++) {
    // 初始化对应字宽的默认域，后续矩阵生成可复用库内缓存。
    int r = galois_init_default_field(words[i]);
    // 首个非零结果即中止，先前初始化的域不会在这里撤销。
    if (r) {
      derr << "failed to galois_init_default_field(" << words[i] << ")" << dendl;
      // 将库返回值取反交给插件入口，入口还会再取反一次。
      return -r;
    }
  }
  // 只有所有请求的字宽都成功初始化才返回零。
  return 0;
}

// 卸载时仅对内置库逐个查找已缓存的域，先释放内部资源再释放非空域对象。
void jerasure_finish()
{
  // jerasure based codings generate matrices using Galois field operations via
  // the Jerasure library. The underlying acceleration functions for different
  // word sizes are cached in global static variables and initialized lazily.
  // These cached functions must be explicitly freed after erasure coding
  // operations complete to prevent memory leaks.
  // Note:
  // - Operations for word sizes > 32 bits are not yet implemented
  // - Jerasure only supports word sizes that are power of 2.
  // - With WITH_SYSTEM_JERASURE the fields live in the shared libJerasure,
  //   which every jerasure based plugin loaded into the process (jerasure,
  //   shec and their legacy flavors) uses. Each of those plugins runs this
  //   destructor, and a freed field stays in galois.c's table, so the next
  //   plugin would free it again and corrupt the heap at exit. Leave them to
  //   the library in that case.
// 系统库由多个插件共享，跳过手动清理以免后卸载的插件重复释放。
#ifndef WITH_SYSTEM_JERASURE
  static const int words[] = {4, 8, 16, 32};
  for (auto w : words) {
    gf_t* gf = galois_get_field_ptr(w);
    if (gf) {
      gf_free(gf, 0);
      free(gf);
    }
  }
#endif
}
