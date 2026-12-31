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


#include <errno.h>

#include "AuthClientHandler.h"
#include "cephx/CephxClientHandler.h"
#ifdef HAVE_GSSAPI
#include "krb/KrbClientHandler.hpp"
#endif
#include "none/AuthNoneClientHandler.h"


// 按选定方法创建由 MonConnection 接管的客户端处理器，GSS 依赖编译支持。
AuthClientHandler*
AuthClientHandler::create(CephContext* cct, int proto,
			  RotatingKeyRing* rkeys)
{
  switch (proto) {
  // CephX 使用外部密钥环接收后续轮换材料。
  case CEPH_AUTH_CEPHX:
    return new CephxClientHandler(cct, rkeys);
  // 无认证方法只需进程上下文即可生成身份载荷。
  case CEPH_AUTH_NONE:
    return new AuthNoneClientHandler{cct};
#ifdef HAVE_GSSAPI
  case CEPH_AUTH_GSS: 
    return new KrbClientHandler(cct);
#endif
  // 未识别或未编入的方法让上层初始化返回不支持。
  default:
    return NULL;
  }
}
