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
#ifndef CEPH_RADOS_ENCODER_H
#define CEPH_RADOS_ENCODER_H

#include "rados.h"

#include "encoding.h"

// 集群标识按固定字节数组传递，前面不附字符串长度。
WRITE_RAW_ENCODER(ceph_fsid)
// 原样复制旧回复头，变长操作列表由外层另行处理。
WRITE_RAW_ENCODER(ceph_osd_reply_head)
// 只复制操作码、参数联合体和长度，操作数据另行拼接。
WRITE_RAW_ENCODER(ceph_osd_op)

#endif
