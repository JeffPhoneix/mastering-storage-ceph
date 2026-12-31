// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Sebastien Ponce <sebastien.ponce@cern.ch>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <stdlib.h>

#include "RadosXattrIter.h"

// 为同步读取和异步回调准备一个尚未发布任何属性的迭代器。
librados::RadosXattrsIter::RadosXattrsIter()
  // 首次取项或提前销毁时没有上一次分配的值需要释放。
  : val(NULL)
{
  // 填表后由读取方将游标重置到首项，空表的首项仍等于末尾。
  i = attrset.end();
}

// rados_aio_getxattrs 的完成回调在失败时保留句柄供回调数据析构，成功时交给用户关闭。
librados::RadosXattrsIter::~RadosXattrsIter()
{
  // 用户可能中途停止遍历，单独释放尚未由下一次取项回收的值副本。
  free(val);
  val = NULL;
}
