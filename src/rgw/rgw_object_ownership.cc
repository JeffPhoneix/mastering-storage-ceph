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

#include "rgw_object_ownership.h"
#include "rgw_common.h"
#include "rgw_xml.h"

namespace rgw::s3 {

// 将内部模式映射为客户端可识别的所有权配置值。
std::string to_string(ObjectOwnership ownership)
{
  switch (ownership) {
    // 强制桶所有权与条件优先模式有不同的协议名称。
    case ObjectOwnership::BucketOwnerEnforced:
      return "BucketOwnerEnforced";
    case ObjectOwnership::BucketOwnerPreferred:
      return "BucketOwnerPreferred";
    // 写入者模式也输出显式值，不能用缺少节点代替。
    case ObjectOwnership::ObjectWriter:
      return "ObjectWriter";
    // 未知枚举输出无效标记，避免冒充受支持的模式。
    default:
      return "invalid";
  }
}

// 按区分大小写的协议拼写解析，仅匹配成功才修改输出。
bool parse(std::string_view input, ObjectOwnership& ownership,
           std::string& error_message)
{
  // 强制模式要求创建预设访问控制策略时使用桶所有者。
  if (input == "BucketOwnerEnforced") {
    ownership = ObjectOwnership::BucketOwnerEnforced;
    return true;
  }
  // 优先模式保留由预设 ACL 决定是否转交所有权的选择。
  if (input == "BucketOwnerPreferred") {
    ownership = ObjectOwnership::BucketOwnerPreferred;
    return true;
  }
  // 显式请求写入者模式与缺省桶属性采用相同枚举。
  if (input == "ObjectWriter") {
    ownership = ObjectOwnership::ObjectWriter;
    return true;
  }
  // 不识别输入时列出可用值，由请求层决定错误响应。
  error_message = "ObjectOwnership must be one of "
      "BucketOwnerEnforced | BucketOwnerPreferred | ObjectWriter";
  return false;
}

// 逐层查找所有权配置并区分结构缺失与取值非法。
bool OwnershipControls::decode_xml(XMLObj* xml, std::string& error_message)
{
  // 仅检查首个规则，不合并后续规则。
  XMLObj* r = xml->find_first("Rule");
  // 缺失规则时无法继续定位所有权字段。
  if (!r) {
    error_message = "Missing required element Rule";
    return false;
  }
  // 限定在该规则内部查找，忽略其他层级的同名节点。
  XMLObj* o = r->find_first("ObjectOwnership");
  // 缺失所有权字段时拒绝请求，不能直接使用成员默认值。
  if (!o) {
    error_message = "Missing required element ObjectOwnership";
    return false;
  }
  // 将元素原文交给共用解析器并透传失败原因。
  return parse(o->get_data(), object_ownership, error_message);
}

// 为所有权查询响应构造一层规则节点。
void OwnershipControls::dump_xml(Formatter *f) const
{
  // 作用域结束时由对象自动闭合规则节点。
  auto rule = Formatter::ObjectSection{*f, "Rule"};
  // 把枚举转成协议文本后再写入子节点。
  encode_xml("ObjectOwnership", to_string(object_ownership), f);
}

// 桶属性按版本化结构存放枚举，不保存请求的 XML 文本。
void encode(const OwnershipControls& c, bufferlist& bl, uint64_t f)
{
  ENCODE_START(1, 1, bl);
  encode(c.object_ownership, bl);
  ENCODE_FINISH(bl);
}

// 从属性读出枚举值，此处不重新走字符串白名单校验。
void decode(OwnershipControls& c, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(c.object_ownership, bl);
  DECODE_FINISH(bl);
}

// 从已取得的桶属性中选择后续 ACL 构造要使用的所有权模式。
ObjectOwnership get_object_ownership(const sal::Attrs& attrs)
{
  // 按桶级属性名查找，读取过程不改写桶配置。
  auto i = attrs.find(RGW_ATTR_OWNERSHIP_CONTROLS);
  // 旧桶缺少此属性时保持原有写入者语义。
  if (i == attrs.end()) {
    // default to ObjectWriter for backward compat
    return ObjectOwnership::ObjectWriter;
  }

  try {
    OwnershipControls ownership;
    // 从属性缓冲区开头读取版本头和策略值。
    auto p = i->second.cbegin();
    // 解码成功时直接使用记录的枚举值。
    decode(ownership, p);
    return ownership.object_ownership;
  // 捕获缓冲区解码错误后沿用兼容模式，不在读路径修复属性。
  } catch (const buffer::error&) {
    return ObjectOwnership::ObjectWriter;
  }
}

} // namespace rgw::s3
