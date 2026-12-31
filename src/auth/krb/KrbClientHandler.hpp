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

#ifndef KRB_CLIENT_HANDLER_HPP
#define KRB_CLIENT_HANDLER_HPP

#include "auth/AuthClientHandler.h"
#include "auth/RotatingKeyRing.h"
#include "include/common_fwd.h"

#include "KrbProtocol.hpp"

#include <gssapi.h>
#include <gssapi/gssapi_generic.h>
#include <gssapi/gssapi_krb5.h>
#include <gssapi/gssapi_ext.h>


class Keyring;


// 为发起端保存跨轮 GSS 状态，并为后续服务连接构造授权数据。
class KrbClientHandler : public AuthClientHandler {

  public:
    // 基类保存 Ceph 上下文，首次响应前先将 GSS 句柄置空。
    KrbClientHandler(CephContext* ceph_ctx = nullptr) 
      : AuthClientHandler(ceph_ctx) {
      reset();
    }
    // 释放处理器仍持有的名称、凭据、上下文和输出缓冲区。
    ~KrbClientHandler() override;

    // 按成员复制会复制句柄值，此处没有为副本建立独立的 GSS 上下文。
    KrbClientHandler* clone() const override {
      return new KrbClientHandler(*this);
    }

    // 让外层认证消息携带与处理器对应的协议号。
    int get_protocol() const override { return CEPH_AUTH_GSS; }
    // 重置只覆盖成员，不调用 GSS 释放函数。
    void reset() override {
      m_gss_client_name = GSS_C_NO_NAME; 
      m_gss_service_name = GSS_C_NO_NAME; 
      // 空凭据使下一次响应走首次获取凭据的分支。
      m_gss_credentials = GSS_C_NO_CREDENTIAL;
      // 空上下文表示下次发起新协商，长度为零表示没有待发令牌。
      m_gss_sec_ctx = GSS_C_NO_CONTEXT;
      m_gss_buffer_out = {0, 0};
    }

    // 令牌在处理响应时生成，组包前无需另做准备。
    void prepare_build_request() override { };
    // 向请求载荷追加类型头和当前可用的输出令牌。
    int build_request(bufferlist& buff_list) const override;
    // 返回负的 EAGAIN 要求继续交换，零表示本端 GSS 已完成。
    int handle_response(int ret, 
                        bufferlist::const_iterator& buff_list,
			CryptoKey *session_key,
			std::string *connection_secret) override;

    // 此处理器不生成轮换密钥请求。
    bool build_rotating_request(bufferlist& buff_list) const override { 
      return false; 
    }

    // 调用方接管新建的授权对象，目标服务类型不参与身份编码。
    AuthAuthorizer* build_authorizer(uint32_t service_id) const override;
    // 无需由上层触发 Ceph 服务票据续取。
    bool need_tickets() override { return false; }
    // 保存 MON 返回的全局编号，供随后构造授权数据时使用。
    void set_global_id(uint64_t guid) override { global_id = guid; }


  private:
    // 仅对客户端实体显式导入发起方名称，其余类型保留空名称。
    gss_name_t m_gss_client_name; 
    // 目标服务名来自 gss_target_name，供初始化安全上下文使用。
    gss_name_t m_gss_service_name; 
    // 发起方凭据是否为空也决定响应头后是否读取令牌。
    gss_cred_id_t m_gss_credentials; 
    // 各轮初始化调用通过同一句柄延续协商进度。
    gss_ctx_id_t m_gss_sec_ctx; 
    // 保存 GSS 输出地址和字节数，供下一次组包借用。
    gss_buffer_desc m_gss_buffer_out; 

  protected:
    // 此实现没有需要在本地检查有效期的 Ceph 票据。
    void validate_tickets() override { } 
};

#endif    //-- KRB_CLIENT_HANDLER_HPP

