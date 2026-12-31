// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat <contact@redhat.com>
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COMMON_DETAIL_CONSTRUCT_SUSPENDED_H
#define CEPH_COMMON_DETAIL_CONSTRUCT_SUSPENDED_H

namespace ceph {
  // 这个空标签让 timer 选中只设置挂起状态、暂不启动工作线程的构造重载。
  struct construct_suspended_t { };
  // 用此常量构造的定时器仍可排入事件，首次调用 resume() 才启动线程处理到期事件。
  inline constexpr construct_suspended_t construct_suspended { };
}

#endif // CEPH_COMMON_DETAIL_CONSTRUCT_SUSPENDED_H
