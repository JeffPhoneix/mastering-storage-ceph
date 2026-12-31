// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once
#include "include/common_fwd.h"

namespace TOPNSPC::common {
  // 仅持有代理指针或引用的接口可在这里取得类型声明。
  class ConfigProxy;
}
// 让旧调用点沿用无命名空间前缀的代理名。
using TOPNSPC::common::ConfigProxy;
