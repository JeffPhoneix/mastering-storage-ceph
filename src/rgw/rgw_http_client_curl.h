// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 SUSE Linux GmBH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <map>
#include <boost/optional.hpp>
#include "rgw_frontend.h"

namespace rgw {
namespace curl {
// 以框架名分组，允许同名的多个前端配置指针。
using fe_map_t = std::multimap <std::string, RGWFrontendConfig *>;

// 接受可缺省的配置引用，初始化全局库和可复用句柄池。
void setup_curl(boost::optional<const fe_map_t&> m);
// 调用者应先停止使用句柄的请求管理器，再释放池和库资源。
void cleanup_curl();
}
}
