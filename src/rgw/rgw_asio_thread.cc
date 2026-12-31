// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "rgw_asio_thread.h"

#include "common/BackTrace.h"
#include "common/dout.h"
#include "include/ceph_assert.h"

// 普通线程初始未标记，网关线程池启动回调会单独设置各工作线程的副本。
thread_local bool is_asio_thread = false;

void maybe_warn_about_blocking(const DoutPrefixProvider* dpp)
{
  // This is a logging function, by contract null pointers to logging
  // functions are a no-op.
  if (!dpp) {
    return;
  }

  // work on asio threads should be asynchronous, so warn when they block
  if (!is_asio_thread) {
    return;
  }

  // for validation, tests can assert that no requests block
  const auto& conf = dpp->get_cct()->_conf;
  ceph_assert_always(!conf->rgw_asio_assert_yielding);

  // otherwise just log the warning and optional backtrace
  ldpp_dout(dpp, 20) << "WARNING: blocking librados call" << dendl;
#ifdef _BACKTRACE_LOGGING
  ldpp_dout(dpp, 20) << "BACKTRACE: " << ClibBackTrace(0) << dendl;
#endif
}
