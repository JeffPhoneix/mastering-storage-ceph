// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_CLIENT_USERPERM_H
#define CEPH_CLIENT_USERPERM_H

// 保存一次文件系统操作的调用者身份，供本地鉴权和构造 MDS 请求使用。
struct UserPerm
{
private:
  // 用户号为全位一时，在读取时取进程有效用户号。
  uid_t m_uid;
  // 主组与附加组分开保存，未指定时使用进程有效组号。
  gid_t m_gid;
  // 附加组的元素个数，零表示没有可读取的组项。
  int gid_count;
  // 指向连续的组号数组，是否负责释放由单独的标志决定。
  gid_t *gids;
  // 仅在接管或自行分配数组后承担 delete[] 责任。
  bool alloced_gids;
  // 用另一份身份替换现有内容，让请求重发时仍能访问独立的组列表。
  void deep_copy_from(const UserPerm& b) {
    // 只回收自己拥有的旧数组，复制来源须在释放之后仍然有效。
    if (alloced_gids) {
      // 释放旧存储后不能再通过原指针读取组号。
      delete[] gids;
      // 尚未取得新数组时不承担释放责任。
      alloced_gids = false;
    }
    // 保留原始身份值，包括稍后才解析的默认用户和主组。
    m_uid = b.m_uid;
    m_gid = b.m_gid;
    // 先确定有效元素数，无附加组时不会重写 gids 指针。
    gid_count = b.gid_count;
    // 只有正数个组才需要分配和访问源数组。
    if (gid_count > 0) {
      // 为副本分配等长存储，解除对原调用者数组寿命的依赖。
      gids = new gid_t[gid_count];
      // 此后由当前对象在替换或析构时释放副本。
      alloced_gids = true;
      // 按原顺序逐项复制所有附加组，不另行插入主组。
      for (int i = 0; i < gid_count; ++i) {
	gids[i] = b.gids[i];
      }
    }
  }
public:
  // 默认身份在访问时解析进程凭据，初始没有附加组。
  UserPerm() : m_uid(-1), m_gid(-1), gid_count(0),
	       gids(NULL), alloced_gids(false) {}
  // 直接构造时借用 gidlist，提供者须保证前 ngids 项在使用期间有效。
  UserPerm(uid_t uid, gid_t gid, int ngids=0, gid_t *gidlist=NULL) :
	    m_uid(uid), m_gid(gid), gid_count(ngids),
	    gids(gidlist), alloced_gids(false) {}
  // 先建立不拥有数组的空对象，再复制来源的全部身份信息。
  UserPerm(const UserPerm& o) : UserPerm() {
    // 即使来源借用外部数组，非空副本也有独立存储。
    deep_copy_from(o);
  }
  // 移动时沿用原数组及其归属，借用的数组仍由外部管理。
  UserPerm(UserPerm && o) {
    // 身份与有效组数随数组一起交给新对象。
    m_uid = o.m_uid;
    m_gid = o.m_gid;
    gid_count = o.gid_count;
    // 指针和释放标志必须配套转移。
    gids = o.gids;
    alloced_gids = o.alloced_gids;
    // 将源指针置空并清零长度，即使源仍带所有权标志也只会删除空指针。
    o.gids = NULL;
    o.gid_count = 0;
  }
  // 身份对象销毁时仅回收自己管理的附加组。
  ~UserPerm() {
    // 借用构造或浅拷贝得到的数组由提供者释放。
    if (alloced_gids)
      delete[] gids;
  }
  // 请求保存调用者凭据时走深拷贝，源数组不能依赖即将释放的旧存储。
  UserPerm& operator=(const UserPerm& o) {
    // 替换原身份后，非空组列表可供后续多次构造消息。
    deep_copy_from(o);
    return *this;
  }

  // 显式用户号优先，默认值在每次调用时解析为有效用户号。
  uid_t uid() const { return m_uid != (uid_t)-1 ? m_uid : ::geteuid(); }
  // 主组同样按需解析，参与请求头填充和组成员判断。
  gid_t gid() const { return m_gid != (gid_t)-1 ? m_gid : ::getegid(); }
  // 检查目标组是否属于调用者，覆盖主组和全部附加组。
  bool gid_in_groups(gid_t id) const {
    // 主组命中即可通过，即使附加组列表为空。
    if (id == gid()) return true;
    // 只访问计数范围内的组号，遇到首个匹配项就结束。
    for (int i = 0; i < gid_count; ++i) {
      if (id == gids[i]) return true;
    }
    // 主组和附加组均未命中，不能凭组成员身份通过检查。
    return false;
  }
  // 返回附加组个数并借出数组地址，计数为零时不得解引用。
  int get_gids(const gid_t **_gids) const { *_gids = gids; return gid_count; }
  // 接管可由 delete[] 释放的数组，调用前须确保没有待释放的旧数组。
  void init_gids(gid_t* _gids, int count) {
    // 直接保存传入的存储及其元素数，避免再次复制 FUSE 取得的组列表。
    gids = _gids;
    gid_count = count;
    // 将释放责任交给当前对象。
    alloced_gids = true;
  }
  // 仅借用来源数组，目标不应持有待释放的存储，来源数组须覆盖借用期。
  void shallow_copy(const UserPerm& o) {
    // 复制身份值和长度，不为组号分配新空间。
    m_uid = o.m_uid;
    m_gid = o.m_gid;
    gid_count = o.gid_count;
    // 与来源共享同一地址，当前对象不负责删除。
    gids = o.gids;
    alloced_gids = false;
  }
  void print(std::ostream& os) const {
    os
      << "UserPerm(uid=" << m_uid
      << " gid=" << m_gid
      << ")";
  }
};

#endif
