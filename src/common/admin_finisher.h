// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 */

#pragma once

#include <functional>
#include <string_view>

#include "include/buffer_fwd.h"

// 管理命令完成时一并传递状态、借用的错误文本和可修改的输出缓冲链，跨回调保留内容需自行接管或复制。
typedef std::function<void(int,std::string_view,ceph::buffer::list&)> asok_finisher;
