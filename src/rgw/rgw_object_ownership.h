// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include "include/encoding.h"
#include "rgw_sal_fwd.h"

class XMLObj;
namespace ceph { class Formatter; }

namespace rgw::s3 {

// 桶的所有权配置以单字节枚举存入属性，枚举顺序影响已有编码。
/// S3 Object Ownership configuration
enum class ObjectOwnership : uint8_t {
  // 强制由桶所有者持有，预设 ACL 仅允许省略或授予桶所有者完全控制。
  BucketOwnerEnforced,
  // 指定 bucket-owner-full-control 时优先将所有权交给桶所有者。
  BucketOwnerPreferred,
  // 沿用写入者模式，兼容未设置所有权属性的桶。
  ObjectWriter,
};

// 返回协议规定的精确拼写，未知枚举返回 invalid。
/// Format ObjectOwnership configuration as a string
std::string to_string(ObjectOwnership ownership);

// 成功时更新输出枚举，失败时保留原值并填写错误消息。
/// Parse ObjectOwnership configuration from a string
bool parse(std::string_view input, ObjectOwnership& ownership,
           std::string& error_message);


// 桶属性保存所有权策略，实际对象所有者由创建访问控制策略时确定。
/// Ownership controls for a bucket, encoded in RGW_ATTR_OWNERSHIP_CONTROLS.
struct OwnershipControls {
  // 新配置尚未解析时沿用兼容模式。
  ObjectOwnership object_ownership = ObjectOwnership::ObjectWriter;

  // 从首个规则读取必填所有权元素，失败时提供具体原因。
  bool decode_xml(XMLObj* xml, std::string& error_message);
  // 输出规则及其所有权节点，外层容器由调用者提供。
  void dump_xml(ceph::Formatter* f) const;
};

// 将策略枚举以版本一结构写入桶属性。
void encode(const OwnershipControls&, bufferlist&, uint64_t f=0);
// 从属性恢复枚举，缓冲区错误由调用者处理。
void decode(OwnershipControls&, bufferlist::const_iterator&);

// 查询桶属性，缺失或二进制解码异常时回退到写入者模式。
/// Return the ObjectOwnership from RGW_ATTR_OWNERSHIP_CONTROLS,
/// or default to ObjectWriter.
ObjectOwnership get_object_ownership(const sal::Attrs& attrs);

} // namespace rgw::s3
