// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLIENT_INODEREF_H
#define CEPH_CLIENT_INODEREF_H

#include <boost/intrusive_ptr.hpp>
class Inode;
// 复制强引用时通过 iget 增加 inode 的对象计数。
void intrusive_ptr_add_ref(Inode *in);
// Client::put_inode 在 delay_i_lock 下累计待释放次数，稍后由持有客户端锁的线程批量扣减。
void intrusive_ptr_release(Inode *in);
// 目录项、文件句柄和异步回调借此共同维持 inode 的生命周期。
typedef boost::intrusive_ptr<Inode> InodeRef;
#endif
