// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OS_FS_H
#define CEPH_OS_FS_H

#include <errno.h>
#include <time.h>

#include <string>

#include "include/types.h"
#include "common/Cond.h"

// 按底层文件系统选择文件操作实现，具体文件由每次调用传入的描述符指定。
class FS {
public:
  // 工厂返回基类指针，调用者可通过它销毁派生实例。
  virtual ~FS() { }

  // 按文件系统类型魔数新建实例，没有专用实现时返回通用实例。
  static FS *create(uint64_t f_type);
  // 借用能成功查询文件系统信息的描述符，返回的实例由调用者释放。
  static FS *create_by_fd(int fd);

  // 名称标识选中的实现，多个文件系统可能共用 generic。
  virtual const char *get_name() {
    return "generic";
  }

  // 以字节给出分配提示，返回零也可能表示当前实现忽略了提示。
  virtual int set_alloc_hint(int fd, uint64_t hint);

  // 成功时把包含头部的二进制句柄写入 h，挂载信息需由调用者另行保留。
  virtual int get_handle(int fd, std::string *h);
  // 在对应挂载上按 flags 重新打开文件，非负返回值是调用者负责关闭的新描述符。
  virtual int open_handle(int mount_fd, const std::string& h, int flags);

  // 目标文件及字节偏移在前，源区间在后，通用实现被调用时会中止进程。
  virtual int copy_file_range(int to_fd, uint64_t to_offset,
			      int from_fd,
			      uint64_t from_offset, uint64_t from_len);
  // 从字节偏移 offset 起清零 length 字节，回退到普通写入时可能扩展文件。
  virtual int zero(int fd, uint64_t offset, uint64_t length);

  // -- aio --
};

#endif
