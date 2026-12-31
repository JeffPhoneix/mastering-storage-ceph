// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_DEBUG_H
#define CEPH_DEBUG_H

#include "common/dout.h"

/* Global version of the stuff in common/dout.h
 */

// 沿用调用处的上下文、子系统和前缀，由 ldout 决定是否收集该级别的消息。
#define dout(v) ldout((dout_context), (v))

// 此入口把级别和附加参数原样交给 lpdout，展开处需提供该宏。
#define pdout(v, p) lpdout((dout_context), (v), (p))

// 只查询指定子系统是否收集该级别，调用方可据此跳过昂贵的消息构造。
#define dlog_p(sub, v) ldlog_p1((dout_context), (sub), (v))

// 使用默认子系统并直接写流，跳过调用处定义的日志前缀。
#define generic_dout(v) lgeneric_dout((dout_context), (v))

// 错误消息固定用默认子系统的 -1 级，仍带调用处的前缀。
#define derr lderr((dout_context))

// 通用错误入口同样用 -1 级，直接把正文送入日志流。
#define generic_derr lgeneric_derr((dout_context))

#endif
