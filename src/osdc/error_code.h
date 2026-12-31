// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat <contact@redhat.com>
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <boost/system/error_code.hpp>

// 所有客户端错误码和显式构造的同类条件共用这个长期有效的类别引用。
const boost::system::error_category& osdc_category() noexcept;

// Objecter 用这些值区分客户端发现的失败，零留给成功，枚举值不能直接当作 errno。
enum class osdc_errc {
  // 普通对象请求查不到池时，先等映射版本达到判定下界，再以此码结束请求。
  pool_dne = 1,
  // 创建池前已能按名称查到池，无需提交创建请求。
  pool_exists,
  // Come the revolution, we'll just kill your program. Maybe.
  // 枚举对象时起点越过有限终点，或请求的结果数上限为零。
  precondition_violated,
  // 枚举对象要求集群启用按位排序，当前映射缺少该标志。
  not_supported,
  // 创建池快照前已在该池查到同名快照。
  snapshot_exists,
  // 删除快照时能找到池，但池中没有指定名称的快照。
  snapshot_dne,
  // 命令的超时定时器触发时用此码取消仍在等待的命令。
  timed_out,
  // 寻址时读到池的 EIO 标志，即使尚未发包也能报告此错误。
  pool_eio,
  // 回复处理函数抛出其他标准异常时使用此码，Boost.System 异常保留自带的错误码。
  handler_failed
};

namespace boost::system {
// 向接收 error_code 的回调传入 osdc_errc 时，Boost 可通过下方的 make_error_code 构造错误码。
template<>
struct is_error_code_enum<::osdc_errc> {
  // 启用从枚举到具体错误码的隐式转换。
  static const bool value = true;
};

// 在比较表达式中让枚举代表具体错误码，避免同时隐式解释成错误条件。
template<>
struct is_error_condition_enum<::osdc_errc> {
  // 需要保留 osdc 类别的条件时须显式调用 make_error_condition。
  static const bool value = false;
};
}

//  implicit conversion:
// 将 Objecter 的失败原因交给使用 Boost.System 的完成回调。
inline boost::system::error_code make_error_code(osdc_errc e) noexcept {
  // 同时携带枚举值和类别，避免与同值的 OSD 端错误混淆。
  return { static_cast<int>(e), osdc_category() };
}

// explicit conversion:
// 构造只描述该枚举值的条件，便于区分默认条件相同的池错误和快照错误。
inline boost::system::error_condition make_error_condition(osdc_errc e) noexcept {
  // 直接保留原类别和数值，跳过 default_error_condition 的归并。
  return { static_cast<int>(e), osdc_category() };
}
