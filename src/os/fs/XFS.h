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

#ifndef CEPH_OS_XFS_H
#define CEPH_OS_XFS_H

#include "FS.h"

// 系统头未提供类型魔数时，补齐 FS 工厂识别 XFS 所需的值。
# ifndef XFS_SUPER_MAGIC
#define XFS_SUPER_MAGIC 0x58465342
# endif

// XFS 只特化实现名称和分配提示，文件清零等操作沿用基类。
class XFS : public FS {
  // 通过 FS 接口可确认工厂选中了 XFS 实现。
  const char *get_name() override {
    return "xfs";
  }
  // 提示普通文件后续分配的区段大小，已有区段时保留原设置并返回零。
  int set_alloc_hint(int fd, uint64_t hint) override;
};

#endif
