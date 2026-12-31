// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COMMON_EVENT_TYPE_H
#define CEPH_COMMON_EVENT_TYPE_H

// EventSocket 初始未绑定描述符，传此类型初始化会返回 -EINVAL。
#define EVENT_SOCKET_TYPE_NONE 0
// 管道通知向调用方提供的写端写入一个字符，读端按字节取走通知。
#define EVENT_SOCKET_TYPE_PIPE 1
// 仅启用 eventfd 时接受此类型，每次通知写入一个值为 1 的 64 位计数。
#define EVENT_SOCKET_TYPE_EVENTFD 2

#endif
