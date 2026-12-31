// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
#include <vector>
#include "common/options.h"

// 调用方按值取得全部配置项定义，按名称建索引时仍需检查重名。
std::vector<Option> build_options();
