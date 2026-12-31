// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <stdint.h>
#include <boost/algorithm/string.hpp>
#include <sstream>

#include "common/ceph_json.h"
#include "common/Formatter.h"
#include "rgw/rgw_b64.h"

namespace rgw {

  using std::string;

  // 封装目录认证等外部身份凭据，与 STS 加密会话载荷分开使用。
  class RGWToken {
  public:
    // JSON 外层对象与二进制记录共用的类型名。
    static constexpr auto type_name = "RGW_TOKEN";

    // 区分令牌声明的身份来源。
    enum token_type : uint32_t {
      // 默认或无法识别的来源，字段检查不会放行。
      TOKEN_NONE,
	// 表示活动目录身份。
	TOKEN_AD,
	// 标记 Keystone 来源，命令行编码入口仅选目录类型。
	TOKEN_KEYSTONE,
	// 标记 LDAP 目录身份。
	TOKEN_LDAP,
    };

    // 不区分大小写地将来源文本转换为内部枚举。
    static enum token_type to_type(const string& s) {
      // 活动目录使用缩写形式。
      if (boost::iequals(s, "ad"))
	return TOKEN_AD;
      // 识别 LDAP 来源标签。
      if (boost::iequals(s, "ldap"))
	return TOKEN_LDAP;
      // 解析器也接受 Keystone 标签。
      if (boost::iequals(s, "keystone"))
	return TOKEN_KEYSTONE;
      // 未识别的字符串统一映射为无效类型。
      return TOKEN_NONE;
    }

    // 将内部来源还原为稳定的小写编码文本。
    static const char* from_type(enum token_type type) {
      switch (type) {
      // 活动目录编码为短标签。
      case TOKEN_AD:
	return "ad";
      // 目录服务使用 LDAP 标签。
      case TOKEN_LDAP:
	return "ldap";
      // 保留 Keystone 来源的文本表示。
      case TOKEN_KEYSTONE:
	return "keystone";
      // 未设置或未知枚举都输出无来源标记。
      default:
	return "none";
      };
    }

    // 解析得到的来源类型，参与字段完整性检查。
    token_type type;
    // 目录认证时交给后端的用户标识。
    string id;
    // 和标识一起传给目录后端的敏感凭据。
    string key;

    // 返回载荷版本，独立于二进制编码框架的版本头。
    virtual uint32_t version() const { return 1; };

    // 仅判断来源及两个字段齐备，实际认证还需目录后端确认。
    bool valid() const{
      return ((type != TOKEN_NONE) &&
	      (! id.empty()) &&
	      (! key.empty()));
    }

    // 空令牌以无效来源开始，供解码路径后续赋值。
    RGWToken()
      : type(TOKEN_NONE) {};

    // 复制调用者给出的来源、标识与凭据，不自动验证。
    RGWToken(enum token_type _type, const std::string& _id,
	     const std::string& _key)
      : type(_type), id(_id), key(_key) {};

    // 从已经去除传输编码的 JSON 文本构造令牌。
    explicit RGWToken(const string& json) {
      JSONParser p;
      // 先解析外层对象，再按固定名称读取令牌字段。
      p.parse(json);
      JSONDecoder::decode_json(RGWToken::type_name, *this, &p);
    }

    // 目录认证入口将 Base64 解码出的 JSON 赋给已有令牌。
    RGWToken& operator=(const std::string& json) {
      JSONParser p;
      p.parse(json);
      // 通过同名对象的字段解码器恢复凭据。
      JSONDecoder::decode_json(RGWToken::type_name, *this, &p);
      return *this;
    }

    // 二进制格式使用来源文本，避免依赖枚举数值。
    void encode(bufferlist& bl) const {
      // 先取得载荷版本及规范化来源名。
      uint32_t ver = version();
      string typestr{from_type(type)};
      ENCODE_START(1, 1, bl);
      // 类型名和载荷版本位于实际身份字段之前。
      encode(type_name, bl);
      encode(ver, bl);
      encode(typestr, bl);
      encode(id, bl);
      encode(key, bl);
      ENCODE_FINISH(bl);
    }

    // 按写入顺序恢复二进制凭据。
    void decode(bufferlist::const_iterator& bl) {
      string name;
      string typestr;
      uint32_t version;
      DECODE_START(1, bl);
      // 读出名称和版本，此处不进一步比较两者的值。
      decode(name, bl);
      decode(version, bl);
      decode(typestr, bl);
      // 来源文本不能识别时保留无效类型供后续检查。
      type = to_type(typestr);
      decode(id, bl);
      decode(key, bl);
      DECODE_FINISH(bl);
    }

    // 输出令牌内部字段，其中包含未经遮盖的凭据。
    void dump(Formatter* f) const {
      ::encode_json("version", uint32_t(version()), f);
      ::encode_json("type", from_type(type), f);
      ::encode_json("id", id, f);
      ::encode_json("key", key, f);
    }

    // 在 JSON 外层使用固定名称包装令牌字段。
    void encode_json(Formatter* f) {
      RGWToken& token = *this;
      f->open_object_section(type_name);
      // 调用通用对象编码入口写出版本、来源及凭据。
      ::encode_json(type_name, token, f);
      f->close_section();
    }

    // 从已定位的 JSON 对象中恢复认证所需字段。
    void decode_json(JSONObj* obj) {
      uint32_t version;
      string type_name;
      string typestr;
      // 版本字段读入局部变量，来源由文本映射决定。
      JSONDecoder::decode_json("version", version, obj);
      JSONDecoder::decode_json("type", typestr, obj);
      type = to_type(typestr);
      // 用户标识和凭据是否非空由调用方另行检查。
      JSONDecoder::decode_json("id", id, obj);
      JSONDecoder::decode_json("key", key, obj);
    }

    // 将完整令牌序列化成可传送的 Base64 文本。
    std::string encode_json_base64(Formatter* f) {
      // 先生成包含外层名称的 JSON 结构。
      encode_json(f);
      std::ostringstream os;
      // 刷出格式化器内容后再编码，Base64 本身不提供保密性。
      f->flush(os);
      return to_base64(std::move(os.str()));
    }

    friend inline std::ostream& operator<<(std::ostream& os, const RGWToken& token);

    // 允许经基类接口释放派生令牌。
    virtual ~RGWToken() {};
  };
  // 将令牌接入通用二进制编解码接口。
  WRITE_CLASS_ENCODER(RGWToken)

  inline std::ostream& operator<<(std::ostream& os, const RGWToken& token)
  {
    os << "<<RGWToken"
       << " type=" << RGWToken::from_type(token.type)
       << " id=" << token.id
       << " key=" << token.key
       << ">>";
    return os;
  }

} /* namespace rgw */
