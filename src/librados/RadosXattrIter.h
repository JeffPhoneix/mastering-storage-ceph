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

#ifndef CEPH_LIBRADOS_XATTRITER_H
#define CEPH_LIBRADOS_XATTRITER_H

#include <string>
#include <map>

#include "include/buffer.h"  // for bufferlist

namespace librados {

  // C 接口用此句柄持有整批扩展属性，逐项读取只访问本地结果。
  /**
   * iterator object used in implementation of the external
   * attributes part of the C interface of librados
   */
  struct RadosXattrsIter {
    // 初始没有可读项，复合读即使已交出句柄也要等操作完成后再遍历。
    RadosXattrsIter();
    // 调用 rados_getxattrs_end 时回收最后一次取值留下的缓冲区。
    ~RadosXattrsIter();
    // 键保存属性名并为调用者提供名称指针，值按二进制字节串保存。
    std::map<std::string, bufferlist> attrset;
    // 指向下一项，复制值时若分配失败则不推进，可重试同一属性。
    std::map<std::string, bufferlist>::iterator i;
    // 非空值按实际字节数分配，下一次取项或关闭句柄后原指针失效。
    // 零长度属性也返回空值指针，遍历结束要看返回的名称是否为空指针。
    char *val;
  };
};

#endif
