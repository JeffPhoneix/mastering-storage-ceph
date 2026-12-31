/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) The Ceph Foundation and contributors
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once
#include "include/rados/cls_traits.hpp"

namespace cls::cas {
// 用同一类型关联客户端调用和服务端方法注册。
struct ClassId {
  // 该名称也供经典 OSD 直接构造类调用时使用。
  static constexpr auto name = "cas";
};
namespace method {
  // 创建和复用都要查询目标状态，并可能更新分块及引用属性。
  constexpr auto chunk_create_or_get_ref = ClsMethod<RdWrTag, ClassId>("chunk_create_or_get_ref");
  // 获取引用会改写属性，按读写方法注册。
  constexpr auto chunk_get_ref = ClsMethod<RdWrTag, ClassId>("chunk_get_ref");
  // 释放引用可能删除目标，调用需要写权限。
  constexpr auto chunk_put_ref = ClsMethod<RdWrTag, ClassId>("chunk_put_ref");
  // 查询以来源对象为目标，只读清单并通过返回码传递结果。
  constexpr auto references_chunk = ClsMethod<RdTag, ClassId>("references_chunk");
}
}