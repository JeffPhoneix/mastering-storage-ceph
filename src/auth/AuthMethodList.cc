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

#include "AuthMethodList.h"
#include "common/debug.h"
#include "include/ceph_fs.h" // for CEPH_AUTH_*
#include "include/str_list.h"

#include <algorithm> // for std::find()

const static int dout_subsys = ceph_subsys_auth;


// 将监视器的认证策略转成方法编号，保留无法识别的占位项。
AuthMethodList::AuthMethodList(CephContext *cct, std::string str)
{
  std::list<std::string> sup_list;
  // 按配置分隔规则拆出各个方法名。
  get_str_list(str, sup_list);
  // 空输入在遍历后走默认方法分支。
  if (sup_list.empty()) {
    lderr(cct) << "WARNING: empty auth protocol list" << dendl;
  }
  // 按输入次序记录每个名称，选择优先级由 pick 另行决定。
  for (auto iter = sup_list.begin(); iter != sup_list.end(); ++iter) {
    ldout(cct, 5) << "adding auth protocol: " << *iter << dendl;
    // 三个已知名称分别映射到线上协议编号。
    if (iter->compare("cephx") == 0) {
      auth_supported.push_back(CEPH_AUTH_CEPHX);
    } else if (iter->compare("none") == 0) {
      auth_supported.push_back(CEPH_AUTH_NONE);
    } else if (iter->compare("gss") == 0) {
      auth_supported.push_back(CEPH_AUTH_GSS);
    // 未知名称也占一项，因此只有未知名称时不会触发空表回退。
    } else {
      auth_supported.push_back(CEPH_AUTH_UNKNOWN);
      lderr(cct) << "WARNING: unknown auth protocol defined: " << *iter << dendl;
    }
  }
  // 没有任何条目时才补入默认的 CephX。
  if (auth_supported.empty()) {
    lderr(cct) << "WARNING: no auth protocol defined, use 'cephx' by default" << dendl;
    auth_supported.push_back(CEPH_AUTH_CEPHX);
  }
}

// 查询本地是否允许给定编号，不检查对应处理器是否已编入。
bool AuthMethodList::is_supported_auth(int auth_type)
{
  return std::find(auth_supported.begin(), auth_supported.end(), auth_type) != auth_supported.end();
}

// 为旧版 MAuth 首包选择双方都声明的方法。
int AuthMethodList::pick(const std::set<__u32>& supported)
{
  // 对端传入有序集合，反向遍历优先尝试数值较大的编号。
  for (auto p = supported.rbegin(); p != supported.rend(); ++p)
    // 首次命中即结束，本地配置的先后顺序不影响结果。
    if (is_supported_auth(*p))
      return *p;
  // 没有共同方法时交回未知编号，供上层判定不支持。
  return CEPH_AUTH_UNKNOWN;
}

// 删除所有匹配项，同时保持其余方法的顺序。
void AuthMethodList::remove_supported_auth(int auth_type)
{
  // 每轮由分支自行推进迭代器，避免跳过相邻重复项。
  for (auto p = auth_supported.begin(); p != auth_supported.end(); ) {
    // 匹配时先让迭代器指向下一项，再删除旧位置。
    if (*p == (__u32)auth_type)
      auth_supported.erase(p++);
    // 不匹配时保留当前节点并前进。
    else 
      ++p;
  }
}
