// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2018 SUSE LLC.
 * Author: Daniel Oliveira <doliveira@suse.com>
 * 
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef KRB_PROTOCOL_HPP
#define KRB_PROTOCOL_HPP

#include "auth/Auth.h"

#include <errno.h>
#include <gssapi.h>
#include <gssapi/gssapi_generic.h>
#include <gssapi/gssapi_krb5.h>
#include <gssapi/gssapi_ext.h>

#include <map>
#include <sstream> 
#include <string>

/* 
  Kerberos Version 5 GSS-API Mechanism
  OID {1.2.840.113554.1.2.2}
  RFC https://tools.ietf.org/html/rfc1964
*/
// 此二进制标识用于解释 Kerberos 机制状态，发起端申请凭据时另选 SPNEGO。
static const gss_OID_desc GSS_API_KRB5_OID_PTR = 
    { 9, (void *)"\052\206\110\206\367\022\001\002\002" };

/* 
  Kerberos Version 5 GSS-API Mechanism
  Simple and Protected GSS-API Negotiation Mechanism 
  OID {1.3.6.1.5.5.2}
  RFC https://tools.ietf.org/html/rfc4178
*/
// 发起端将此标识同时用于凭据机制集合与上下文初始化。
static const gss_OID_desc GSS_API_SPNEGO_OID_PTR =
    {6, (void *)"\x2b\x06\x01\x05\x05\x02"};

// 这里定义的是固定名称，双方实际导入的服务名取自 gss_target_name。
static const std::string KRB_SERVICE_NAME("kerberos/gssapi");
// 以下两个文本标识与上方二进制标识对应，不直接写入令牌头。
static const std::string GSS_API_SPNEGO_OID("{1.3.6.1.5.5.2}");
static const std::string GSS_API_KRB5_OID("{1.2.840.113554.1.2.2}");

// 请求与响应共用这些类型值，当前交换只写双向认证和令牌两种类型。
enum class GSSAuthenticationRequest {
  // 预留的加密错误值，处理器实际通过负错误码上报失败。
  GSS_CRYPTO_ERR    = 1,
  // 服务端取得接收凭据后发送的首次响应类型。
  GSS_MUTUAL        = 0x100,
  // 客户端请求和服务端后续令牌响应共用此值。
  GSS_TOKEN         = 0x200,
  // 请求类型位掩码，当前解码路径未据此筛选类型。
  GSS_REQUEST_MASK  = 0x0F00
};

// 这组交换编号未用于下面的请求头和响应头编解码。
enum class GSSKeyExchange {
  USERAUTH_GSSAPI_RESPONSE = 70,
  USERAUTH_GSSAPI_TOKEN,
  USERAUTH_GSSAPI_EXCHANGE_COMPLETE,
  USERAUTH_GSSAPI_ERROR, 
  USERAUTH_GSSAPI_ERRTOK, 
  USERAUTH_GSSAPI_MIC, 
};
// 当前令牌封装未写入此对象标识类型值。
static constexpr auto CEPH_GSS_OIDTYPE(0x07);

struct AuthAuthorizer;


// 服务连接使用独立的身份载荷，与 MON 协商时的 GSS 令牌格式分开。
class KrbAuthorizer : public AuthAuthorizer {

  public:
    // 基类保存 GSS 协议号，供连接选择对应的授权处理器。
    KrbAuthorizer() : AuthAuthorizer(CEPH_AUTH_GSS) { }
    // 编码结果由基类缓冲区管理，无需释放 GSS 句柄。
    ~KrbAuthorizer() = default; 
    // 按接收端的读取顺序向已有缓冲区追加身份字段。
    bool build_authorizer(const EntityName& entity_name, 
                          const uint64_t guid) {
      uint8_t value = (1);

      using ceph::encode;
      // 首字节的值 1 对应 AUTH_MODE_AUTHORIZER，供上层分派载荷。
      encode(value, bl, 0);
      // 随后写入本地实体名和 MON 分配的全局编号。
      encode(entity_name, bl, 0); 
      encode(guid, bl, 0);
      // 字段已经写入，客户端构造授权对象时没有使用这个返回值。
      return false;
    }

    // 直接接受回复，不消费输入也不填充连接秘密。
    bool verify_reply(bufferlist::const_iterator& buff_list,
		      std::string *connection_secret) override {
      return true; 
    }
    // 直接报告挑战处理成功，原授权载荷保持不变。
    bool add_challenge(CephContext* ceph_ctx, 
                       const bufferlist& buff_list) override {
      return true; 
    }
};

// 请求头只承载类型，令牌由调用方另行追加。
class KrbRequest {

  public:
    // 服务端读完类型后，从迭代器当前位置尝试读取令牌封装。
    void decode(bufferlist::const_iterator& buff_list) {
      using ceph::decode;
      decode(m_request_type, buff_list);
    }

    // 客户端在写入令牌前先写请求类型。
    void encode(bufferlist& buff_list) const {
      using ceph::encode;
      encode(m_request_type, buff_list);
    }

    // 线上请求类型占十六位，当前客户端写入 GSS_TOKEN。
    uint16_t m_request_type; 
};
WRITE_CLASS_ENCODER(KrbRequest);

// 响应头独立于可选的输出令牌，启动回复可以只有此头。
class KrbResponse {

  public: 
    // 客户端每轮先读类型，再按本地凭据状态决定是否继续解码。
    void decode(bufferlist::const_iterator& buff_list) {
      using ceph::decode;
      decode(m_response_type, buff_list); 
    }    

    // 服务端用同一编码格式发送启动头和后续令牌头。
    void encode(bufferlist& buff_list) const {
      using ceph::encode;
      encode(m_response_type, buff_list); 
    }

    // 十六位响应类型不承载处理器返回给 MON 的状态码。
    uint16_t m_response_type;
};
WRITE_CLASS_ENCODER(KrbResponse);

// 双方共用的令牌封装保留 GSS 原始字节，不解析机制内部字段。
class KrbTokenBlob {

  public:
    // 从类型头之后依次取出前缀和带长度的二进制令牌。
    void decode(bufferlist::const_iterator& buff_list) {
      uint8_t value = (0); 
     
      using ceph::decode; 
      // 读取消耗一个字节，当前实现不校验该值。
      decode(value, buff_list);
      // 按缓冲区编码的长度取出令牌内容。
      decode(m_token_blob, buff_list);
    }
        
    // 将固定前缀与令牌写到同一载荷中。
    void encode(bufferlist& buff_list) const {
      uint8_t value = (1); 
      
      using ceph::encode;
      // 此处的值 1 是令牌前缀，位置在请求或响应类型之后。
      encode(value, buff_list, 0);
      // 由缓冲区编码器写入字节长度和内容。
      encode(m_token_blob, buff_list, 0);
    }

    // 仅保存令牌本体，传给 GSS 时不包含外层头和前缀。
    bufferlist m_token_blob;
};
WRITE_CLASS_ENCODER(KrbTokenBlob);


std::string gss_auth_show_status(const OM_uint32 gss_major_status, 
                                 const OM_uint32 gss_minor_status); 

#endif    //-- KRB_PROTOCOL_HPP

