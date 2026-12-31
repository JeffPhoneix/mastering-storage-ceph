// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2018 SUSE LLC.
 * Author: Daniel Oliveira <doliveira@suse.com>
 * 
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef KRB_SESSION_HANDLER_HPP
#define KRB_SESSION_HANDLER_HPP

#include "auth/AuthSessionHandler.h"
#include "auth/Auth.h"

#include "KrbProtocol.hpp"
#include <errno.h>
#include <sstream>

#include "common/config.h"
#include "include/ceph_features.h"
#include "msg/Message.h"
 
#define dout_subsys ceph_subsys_auth

// GSS 会话沿用空实现，消息签名和验签均直接返回零，不使用握手上下文。
struct KrbSessionHandler : DummyAuthSessionHandler {
};

#endif    //-- KRB_SESSION_HANDLER_HPP


