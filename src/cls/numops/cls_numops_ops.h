/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 CERN
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */
#pragma once

#include "include/rados/cls_traits.hpp"

namespace rados::cls::numops {
// 用同一个类标识约束客户端调用和服务端方法注册。
struct ClassId {
  // 请求中的类名必须与 OSD 加载的对象类名称一致。
  static constexpr auto name = "numops";
};
namespace method {
// 加减共用 add，读写标志覆盖读取旧值和写回新值两个步骤。
constexpr auto add = ClsMethod<RdWrTag, ClassId>("add");
// 乘除共用 mul，同样要求读写权限，不能加入只读操作。
constexpr auto mul = ClsMethod<RdWrTag, ClassId>("mul");
}
}