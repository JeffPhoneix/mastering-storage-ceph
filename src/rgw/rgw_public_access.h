// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <iosfwd>
#include "include/encoding.h"

class XMLObj;
namespace ceph { class Formatter; }

// 桶和账户共用四个独立限制，默认关闭某项只表示这一层未施加该限制。
struct PublicAccessBlockConfiguration {
  // 写入 ACL 时拒绝会授予公共访问的设置。
  bool BlockPublicAcls = false;
  // 权限求值时忽略公共 ACL 授权，已保存的 ACL 仍然存在。
  bool IgnorePublicAcls = false;
  // 写入策略时拒绝被判定为公开的策略。
  bool BlockPublicPolicy = false;
  // 桶策略公开时限制非桶所有者身份的访问。
  bool RestrictPublicBuckets = false;

  // 将四项限制序列化为公共访问控制属性的值。
  void encode(ceph::bufferlist& bl) const {
    // 第一版按固定顺序存储布尔值，字段名只用于协议表示。
    ENCODE_START(1,1, bl);
    // 先写 ACL 的写入限制和求值限制。
    encode(BlockPublicAcls, bl);
    encode(IgnorePublicAcls, bl);
    // 再写策略提交限制和公开桶的访问限制。
    encode(BlockPublicPolicy, bl);
    encode(RestrictPublicBuckets, bl);
    // 封闭本段长度，便于外层继续编码。
    ENCODE_FINISH(bl);
  }

  // 从桶或账户属性恢复配置，解码异常由读取方处理。
  void decode(ceph::bufferlist::const_iterator& bl) {
    // 检查版本和记录边界后才读取布尔值。
    DECODE_START(1,bl);
    // 按写入顺序恢复两项 ACL 开关，避免混淆写入和授权阶段。
    decode(BlockPublicAcls, bl);
    decode(IgnorePublicAcls, bl);
    // 后两项分别约束新策略和已有公开策略下的访问。
    decode(BlockPublicPolicy, bl);
    decode(RestrictPublicBuckets, bl);
    // 校验读取边界并越过兼容记录中未识别的尾部。
    DECODE_FINISH(bl);
  }

  // 解析 S3 配置元素，未知或重复子元素会引发解码异常。
  void decode_xml(XMLObj *obj);
  // 为读取配置的响应输出包含四项开关的 XML 元素。
  void dump_xml(ceph::Formatter *f) const;
};
// 提供通用二进制编解码入口，供属性读写使用。
WRITE_CLASS_ENCODER(PublicAccessBlockConfiguration)
std::ostream& operator<< (std::ostream& os, const PublicAccessBlockConfiguration& access_conf);

// 桶属于账户时合并两级限制，任一层开启的开关都会保留。
/// Return the union of two configurations by memberwise logical-or.
auto config_union(const PublicAccessBlockConfiguration& lhs,
                  const PublicAccessBlockConfiguration& rhs)
  -> PublicAccessBlockConfiguration;
