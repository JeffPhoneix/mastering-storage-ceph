// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_common.h"
#include "rgw_op.h"

/* authorize request using OPA */
// 启用外部授权时传入已选操作和请求状态，负值终止请求，零值仍需本地权限检查。
int rgw_opa_authorize(RGWOp*& op,
                      req_state* s);
