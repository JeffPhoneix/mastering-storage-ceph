
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#include "Inode.h"

#include "Fh.h"

// 保存这次打开的身份、标志和代数，预读状态由各句柄独立维护。
Fh::Fh(InodeRef in, int flags, int cmode, uint64_t _gen, const UserPerm &perms) :
    inode(in), flags(flags), gen(_gen), actor_perms(perms), mode(cmode),
    readahead()
{
  // 注册到 inode，之后发生的异步回写错误也要通知本句柄。
  inode->add_fh(this);
}

// 销毁句柄时先退出错误通知集合，再由成员析构释放 inode 引用。
Fh::~Fh()
{
  // 删除非拥有指针，防止后来的回写回调访问已销毁的句柄。
  inode->rm_fh(this);
}

