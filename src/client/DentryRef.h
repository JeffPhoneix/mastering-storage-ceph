// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_CLIENT_DENTRYREF_H
#define CEPH_CLIENT_DENTRYREF_H

#include <boost/intrusive_ptr.hpp>
class Dentry;
// 拷贝引用时调用，调用线程须持有客户端锁。
void intrusive_ptr_add_ref(Dentry *in);
// 析构或重置时交还引用，同样要求持有客户端锁。
void intrusive_ptr_release(Dentry *in);
// 让请求在目录项脱离名称索引后仍能持有该对象。
typedef boost::intrusive_ptr<Dentry> DentryRef;
#endif
