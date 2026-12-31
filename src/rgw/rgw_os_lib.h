// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <functional>
// 库请求沿用网关的 req_state，具体路径由文件接口的请求子类填入。
#include "rgw_common.h"
// RGWHandler_Lib 的声明和调用它的 RGWLibRequest::init 都在这个头文件中。
#include "rgw_lib.h"

