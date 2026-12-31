// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_AUTHMETHODLIST_H
#define CEPH_AUTHMETHODLIST_H

#include "include/common_fwd.h"
#include "include/int_types.h"

#include <list>
#include <set>
#include <string>

// 监视器用此列表核对首包方法，旧版 MAuth 还需从对端集合中选出共同方法。
class AuthMethodList {
  // 按配置顺序保留方法编号，可包含重复项及未知项。
  std::list<__u32> auth_supported;
public:
  // 解析配置名称，空列表回退到 CephX。
  AuthMethodList(CephContext *cct, std::string str);

  // 按编号判断方法是否出现在本地列表中。
  bool is_supported_auth(int auth_type);
  // 从对端集合中按编号由大到小选择首个共同方法。
  int pick(const std::set<__u32>& supported);

  // 借用内部列表，调用方需留意后续删除会改变其内容。
  const std::list<__u32>& get_supported_set() const {
    return auth_supported;
  }

  // 移除指定编号的所有出现位置。
  void remove_supported_auth(int auth_type);
};


#endif
