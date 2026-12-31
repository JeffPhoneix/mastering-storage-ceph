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

#ifndef CEPH_COMMON_EVENT_SOCKET_H
#define CEPH_COMMON_EVENT_SOCKET_H

#include <unistd.h>
#if defined(__FreeBSD__) || defined(__APPLE__)
#include <errno.h>
#endif
#include "include/event_type.h"

// librbd 先把完成项放入队列，再通过这里的描述符通知轮询方。
class EventSocket {
  // 借用调用方提供的写端，类本身不复制也不关闭它。
  int socket;
  // 通知类型决定写入的是管道字节还是事件计数。
  int type;

 public:
  // 初始状态没有通知目标。
  EventSocket(): socket(-1), type(EVENT_SOCKET_TYPE_NONE) {}
  // 仅检查未设置的哨兵值，无法判断外部是否已经关闭描述符。
  bool is_valid() const { return socket != -1; }
  // 调用方负责传入可写的描述符，这里只校验类型。
  int init(int fd, int t) {
    switch (t) {
      // 管道始终可选，编译时支持事件计数器才接受另一种类型。
      case EVENT_SOCKET_TYPE_PIPE:
#ifdef HAVE_EVENTFD
      case EVENT_SOCKET_TYPE_EVENTFD:
#endif
      {
        // 通过类型检查后才同时保存描述符和写入方式。
        socket = fd;
        type = t;
        return 0;
      }
    }
    // 不支持的类型不会改动原先的通知目标。
    return -EINVAL;
  }
  // 只发送唤醒提示，完成对象由轮询接口从独立队列取走。
  int notify() {
    int ret;
    // 管道写一个字节，事件计数器按接口要求写入值为一的八字节整数。
    switch (type) {
      case EVENT_SOCKET_TYPE_PIPE:
      {
        char buf[1];
        buf[0] = 'i';
        // 一次写入对应一次提示，字节中不携带请求标识。
        ret = write(socket, buf, 1);
        // 负返回值转换为负错误码，这里不重试中断或管道已满的写入。
        if (ret < 0)
          ret = -errno;
        else
          ret = 0;
        break;
      }
#ifdef HAVE_EVENTFD
      case EVENT_SOCKET_TYPE_EVENTFD:
      {
        uint64_t value = 1;
        ret = write(socket, &value, sizeof (value));
        if (ret < 0)
          ret = -errno;
        else
          ret = 0;
        break;
      }
#endif
      // 尚未选定通知方式时直接返回负一，不发起系统调用。
      default:
      {
        ret = -1;
        break;
      }
    }
    // 调用方即使忽略通知失败，先前入队的完成项也不会被撤回。
    return ret;
  }
};

#endif
