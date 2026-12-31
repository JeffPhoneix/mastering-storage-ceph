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

#ifndef KRB_SERVICE_HANDLER_HPP
#define KRB_SERVICE_HANDLER_HPP

#include "auth/AuthServiceHandler.h"
#include "auth/Auth.h"
#include "auth/cephx/CephxKeyServer.h"

#include <gssapi.h>
#include <gssapi/gssapi_generic.h>
#include <gssapi/gssapi_krb5.h>
#include <gssapi/gssapi_ext.h>


// MON 为认证会话保存接收端状态，后续请求沿用同一个处理器。
class KrbServiceHandler : public AuthServiceHandler {

  public:
    // 以空输出和未建立的 GSS 句柄起步，借用 MON 提供的密钥服务。
    explicit KrbServiceHandler(CephContext* ceph_ctx, KeyServer* kserver) : 
      AuthServiceHandler(ceph_ctx), 
      m_gss_buffer_out({0, nullptr}), 
      m_gss_credentials(GSS_C_NO_CREDENTIAL), 
      m_gss_sec_ctx(GSS_C_NO_CONTEXT), 
      m_gss_service_name(GSS_C_NO_NAME), 
      m_key_server(kserver) { }
    // 会话处理器销毁时释放接收端仍持有的 GSS 资源。
    ~KrbServiceHandler();
    // 接收一轮令牌并按需追加响应，继续和完成两种状态都可能返回零。
    int handle_request(bufferlist::const_iterator& indata,
		       size_t connection_secret_required_length,
		       bufferlist *buff_list,
                       AuthCapsInfo *caps,
		       CryptoKey *session_key,
		       std::string *connection_secret) override;

  private:
    // 基类已保存实体名和全局编号，此处准备接收凭据与首个响应头。
    int do_start_session(bool is_new_global_id,
			 ceph::buffer::list *buff_list,
			 AuthCapsInfo *caps) override;

    // 保存本轮待回送的令牌地址与字节数，下一轮或析构时释放。
    gss_buffer_desc m_gss_buffer_out;
    // 按接收方用途申请的凭据，各轮接受令牌时复用。
    gss_cred_id_t m_gss_credentials; 
    // 初值为空，GSS 在多次接受令牌之间保留协商进度。
    gss_ctx_id_t m_gss_sec_ctx; 
    // 从配置导入的本地服务名称，用于选择接收凭据。
    gss_name_t m_gss_service_name; 
    // 借用的权限查询入口，仅在 GSS 完成后按实体查 MON 权限。
    KeyServer* m_key_server;

};

#endif    //-- KRB_SERVICE_HANDLER_HPP

