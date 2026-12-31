// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_MSGR_ENCODER_H
#define CEPH_MSGR_ENCODER_H

#include "msgr.h"

#include "encoding.h"

// 按打包头的实际大小复制，特性参数不会在此切换为二代帧头。
WRITE_RAW_ENCODER(ceph_msg_header)
// 协商消息认证后连同签名槽一起读写尾部。
WRITE_RAW_ENCODER(ceph_msg_footer)
// 旧尾部没有签名槽，误用新长度会越过消息边界。
WRITE_RAW_ENCODER(ceph_msg_footer_old)

#endif
