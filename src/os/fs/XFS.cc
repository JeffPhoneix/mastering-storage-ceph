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

#include "XFS.h"

#include <xfs/xfs.h>

// 在普通文件分配首个区段前，尝试设置以字节计的区段大小提示。
int XFS::set_alloc_hint(int fd, uint64_t val)
{
  // 保存读出的整组扩展属性，以便回写时保留其他标志。
  struct fsxattr fsx;
  struct stat sb;
  int ret;

  // 先从同一描述符确认文件类型，查询失败时直接传回负 errno。
  if (fstat(fd, &sb) < 0) {
    ret = -errno;
    return ret;
  }
  // 目录等非普通文件不适用这里的区段提示，拒绝继续修改属性。
  if (!S_ISREG(sb.st_mode)) {
    return -EINVAL;
  }

  // 同时读取提示标志、区段大小和已分配区段数，读取失败就无法判断是否可改。
  if (ioctl(fd, XFS_IOC_FSGETXATTR, &fsx) < 0) {
    ret = -errno;
    return ret;
  }

  // already set?
  // 只有提示已启用且字节数相同，才可确认现有设置满足请求。
  if ((fsx.fsx_xflags & XFS_XFLAG_EXTSIZE) && fsx.fsx_extsize == val)
    return 0;

  // xfs won't change extent size if any extents are allocated
  // 即使请求值不同，已有区段也跳过修改，返回零仅表示无需再尝试设置。
  if (fsx.fsx_nextents != 0)
    return 0;

  // 在已有标志上启用提示，并把目标字节数一并交给内核。
  fsx.fsx_xflags |= XFS_XFLAG_EXTSIZE;
  fsx.fsx_extsize = val;

  // 读取和设置分属两次调用，期间若发生分配，最终以设置调用的结果为准。
  if (ioctl(fd, XFS_IOC_FSSETXATTR, &fsx) < 0) {
    ret = -errno;
    return ret;
  }

  // 属性设置成功，实际区段分配留给后续文件操作。
  return 0;
}
