// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2010 Dreamhost
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_LIKELY_DOT_H
#define CEPH_LIKELY_DOT_H

/*
 * Likely / Unlikely macros
 */
// 已有定义优先，否则提示编译器表达式的预期值为一，实际结果仍由表达式决定。
#ifndef likely
#define likely(x)       __builtin_expect((x),1)
#endif
// 将零标作常见结果，条件为真时仍正常执行分支。
#ifndef unlikely
#define unlikely(x)     __builtin_expect((x),0)
#endif
// 由调用者提供预期值，提示本身不执行运行时校验。
#ifndef expect
#define expect(x, hint) __builtin_expect((x),(hint))
#endif

#endif
