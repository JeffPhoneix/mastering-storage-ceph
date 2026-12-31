// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc. <contact@redhat.com>
 *
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or modify it
 * under the terms of the GNU Lesser General Public License version
 * 2.1, as published by the Free Software Foundation.  See file
 * COPYING.
 */

#include "common/error_code.h"

#include <boost/asio/error.hpp>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-virtual-dtor"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wnon-virtual-dtor"

using boost::system::error_category;
using boost::system::error_condition;
using boost::system::generic_category;
using boost::system::system_category;

namespace ceph {

// A category for error conditions particular to Ceph

// 将 Ceph 条件、可读说明和旧接口所需的负错误码集中在同一类别。
class ceph_error_category : public converting_category {
public:
  // 类别本身不保存单次请求状态，可由所有错误对象共用。
  ceph_error_category(){}
  // 为错误输出提供稳定的类别名。
  const char* name() const noexcept override;
  using converting_category::message;
  // 需要拥有文本时构造字符串副本。
  std::string message(int ev) const override;
  // 无异常接口直接返回常量文本，无需调用者分配缓冲。
  const char* message(int ev, char*, std::size_t) const noexcept override;
  using converting_category::equivalent;
  // 按系统错误和目标条件的组合判定能否匹配。
  bool equivalent(const boost::system::error_code& c,
		  int ev) const noexcept override;
  // 将本类别的枚举编号投影为旧接口返回值。
  int from_code(int ev) const noexcept override;
};

// 用独立类别名区分同号的系统错误。
const char* ceph_error_category::name() const noexcept {
  return "ceph";
}

// 按枚举选择静态字符串，忽略传入的缓冲地址和长度。
const char* ceph_error_category::message(int ev, char*,
					 std::size_t) const noexcept {
  // 零表示成功，在枚举范围之外单独解释。
  if (ev == 0)
    return "No error";

  // 枚举仍能区分两种缺失原因，即使它们最终都返回 ENOENT。
  switch (static_cast<errc>(ev)) {

  case errc::not_in_map:
    return "Map does not contain requested entry.";
  case errc::does_not_exist:
    return "Item does not exist";
  case errc::failure:
    return "An internal fault or inconsistency occurred";
  case errc::exists:
    return "Already exists";
  case errc::limit_exceeded:
    return "Attempt to use too much";
  case errc::auth:
    return "Authentication error";
  case errc::conflict:
    return "Conflict detected or precondition failed";
  }

  // 保留未知编号的兜底说明，避免用它索引字符串表。
  return "Unknown error.";
}

// 复用常量文本映射，让两个消息接口给出相同说明。
std::string ceph_error_category::message(int ev) const {
  return message(ev, nullptr, 0);
}

// 这里检查跨类别匹配关系，不能由返回码映射反推。
bool ceph_error_category::equivalent(const boost::system::error_code& c,
				     int ev) const noexcept {
  // 仅对系统类别启用以下匹配，其他类别即使数值相同也不走此分支。
  if (c.category() == system_category()) {
    // 系统的缺失错误同时满足映射表缺项和对象不存在两种条件。
    if (c.value() == boost::system::errc::no_such_file_or_directory) {
      if (ev == static_cast<int>(errc::not_in_map) ||
	  ev == static_cast<int>(errc::does_not_exist)) {
	// Blargh. A bunch of stuff returns ENOENT now, so just to be safe.
	return true;
      }
    }
    // 系统 I/O 错误可匹配内部故障。
    if (c.value() == boost::system::errc::io_error) {
      if (ev == static_cast<int>(errc::failure)) {
	return true;
      }
    }
    // 创建时遇到重名可按已存在条件处理。
    if (c.value() == boost::system::errc::file_exists) {
      if (ev == static_cast<int>(errc::exists)) {
	return true;
      }
    }
    // 空间耗尽和无效参数都可匹配超限条件。
    if (c.value() == boost::system::errc::no_space_on_device ||
	c.value() == boost::system::errc::invalid_argument) {
      if (ev == static_cast<int>(errc::limit_exceeded)) {
	return true;
      }
    }
    // 冲突条件在这里匹配 EPERM，转回整数时却给出 EINVAL。
    if (c.value() == boost::system::errc::operation_not_permitted) {
      if (ev == static_cast<int>(ceph::errc::conflict)) {
	return true;
      }
    }
  }
  // 没有命中上述组合时，本重载不认定二者等价。
  return false;
}

// 把业务错误压缩到 errno 范围，转换后可能丢失细分原因。
int ceph_error_category::from_code(int ev) const noexcept {
  // 成功值不参与枚举转换。
  if (ev == 0)
    return 0;

  switch (static_cast<errc>(ev)) {
  // 两类缺失在旧接口上共享同一个返回值。
  case errc::not_in_map:
  case errc::does_not_exist:
    // What we use now.
    return -ENOENT;
  case errc::failure:
    return -EIO;
  case errc::exists:
    return -EEXIST;
  // 超限与内部故障都映射到 EIO，无法通过整数区分。
  case errc::limit_exceeded:
    return -EIO;
  // 认证问题对外表现为访问被拒。
  case errc::auth:
    return -EACCES;
  // 旧接口把冲突或前提不满足表示为参数错误。
  case errc::conflict:
    return -EINVAL;
  }
  // 本类别无法识别的枚举编号返回域错误。
  return -EDOM;
}

// 静态实例的生命周期覆盖所有引用该类别的错误对象。
const error_category& ceph_category() noexcept {
  static const ceph_error_category c;
  return c;
}


// This is part of the glue for hooking new code to old. Since
// Context* and other things give us integer codes from errno, wrap
// them in an error_code.
// 把已有的 errno 转成系统类别，调用方需先排除正数表示成功长度的情况。
[[nodiscard]] boost::system::error_code to_error_code(int ret) noexcept
{
  // 零直接构造成功状态。
  if (ret == 0)
    return {};
  // 正负两种错误表示都转为正编号。
  return { std::abs(ret), boost::system::system_category() };
}

// This is more complicated. For the case of categories defined
// elsewhere, we have to convert everything here.
// 供完成回调把 Boost 错误交还给使用整数结果的调用者。
[[nodiscard]] int from_error_code(boost::system::error_code e) noexcept
{
  // 先认定成功状态，避免交给只识别非零编号的类别。
  if (!e)
    return 0;

  // 从实际类别查找转换接口，让缓冲区等模块自行解释编号。
  auto c = dynamic_cast<const converting_category*>(&e.category());
  // For categories we define
  // 自定义映射优先于通用类别的取负规则。
  if (c)
    return c->from_code(e.value());

  // For categories matching values of errno
  // 这些类别直接对原值取负，名称解析错误也沿用这条规则。
  if (e.category() == boost::system::system_category() ||
      e.category() == boost::system::generic_category() ||
      // ASIO uses the system category for these and matches system
      // error values.
      e.category() == boost::asio::error::get_netdb_category() ||
      e.category() == boost::asio::error::get_addrinfo_category())
    return -e.value();

  // Asio 杂项编号有独立含义，需逐项映射。
  if (e.category() == boost::asio::error::get_misc_category()) {
    // These values are specific to asio
    switch (e.value()) {
    // 重复打开和提前到达流末尾都用 I/O 错误报告。
    case boost::asio::error::already_open:
      return -EIO;
    case boost::asio::error::eof:
      return -EIO;
    // 未找到目标保留缺失语义。
    case boost::asio::error::not_found:
      return -ENOENT;
    // 描述符集合无法容纳该项时按参数错误返回。
    case boost::asio::error::fd_set_failure:
      return -EINVAL;
    }
  }
  // Add any other categories we use here.

  // So many things defautl to EIO this is probably the safest
  // 未知类别和未列出的杂项错误统一收束为 I/O 失败。
  return -EIO;
}
}
#pragma GCC diagnostic pop
#pragma clang diagnostic pop
