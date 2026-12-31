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

#include "KrbClientHandler.hpp"

#include <errno.h>
#include <string>
#include "KrbProtocol.hpp"

#include "auth/KeyRing.h"
#include "include/random.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "common/dout.h"

#define dout_subsys ceph_subsys_auth
#undef dout_prefix
#define dout_prefix *_dout << "krb5/gssapi client request: "

struct AuthAuthorizer;

// 为服务连接新建授权对象，service_id 仅用于记录目标类型。
AuthAuthorizer* 
KrbClientHandler::build_authorizer(uint32_t service_id) const 
{
  ldout(cct, 20) 
      << "KrbClientHandler::build_authorizer(): Service: " 
      << ceph_entity_type_name(service_id) << dendl; 

  // 每次单独分配，调用方可将其交给连接的认证元数据管理。
  KrbAuthorizer* krb_auth = new KrbAuthorizer();
  // 取得对象后才填充其发送缓冲区。
  if (krb_auth) {
    // 用本地实体名和已保存的全局编号组包，调用方不检查组包方法的布尔返回值。
    krb_auth->build_authorizer(cct->_conf->name, global_id);
  }
  // 返回的是已组包的对象指针，调用方据此取得授权载荷。
  return krb_auth;
}


// 处理器退出时清理各轮协商留在成员中的 GSS 资源。
KrbClientHandler::~KrbClientHandler() 
{
  OM_uint32 gss_minor_status(0); 

  // 发起方名称与目标服务名称分别由导入操作取得。
  gss_release_name(&gss_minor_status, &m_gss_client_name);
  gss_release_name(&gss_minor_status, &m_gss_service_name);
  // 归还供各轮初始化共用的发起凭据。
  gss_release_cred(&gss_minor_status, &m_gss_credentials); 
  // 删除安全上下文，不请求生成发给对端的删除令牌。
  gss_delete_sec_context(&gss_minor_status, &m_gss_sec_ctx, GSS_C_NO_BUFFER); 
  // 最后一轮输出即使没有下一次响应也在此释放。
  gss_release_buffer(&gss_minor_status, 
                     static_cast<gss_buffer_t>(&m_gss_buffer_out)); 
}


// 将上一次初始化上下文产生的令牌封装为下一轮 MON 认证请求。
int KrbClientHandler::build_request(bufferlist& buff_list) const
{
  ldout(cct, 20) 
      << "KrbClientHandler::build_request() " << dendl; 

  KrbTokenBlob krb_token; 
  KrbRequest krb_request; 

  // 请求头固定标识令牌交换，实际内容取决于输出长度。
  krb_request.m_request_type = 
      static_cast<int>(GSSAuthenticationRequest::GSS_TOKEN);

  using ceph::encode;
  // 先追加类型头，使服务端可以顺序读取头和令牌。
  encode(krb_request, buff_list);

  // 长度为零时仅发出请求头，不额外编码空令牌。
  if (m_gss_buffer_out.length != 0) {
    // 按字节借用 GSS 输出内存，临时缓冲区不接管其释放责任。
    krb_token.m_token_blob.append(buffer::create_static(
                                    m_gss_buffer_out.length, 
                                    reinterpret_cast<char*>
                                      (m_gss_buffer_out.value)));

    // 追加带前缀和长度的令牌，供服务端按 KrbTokenBlob 解码。
    encode(krb_token, buff_list);
    ldout(cct, 20) 
        << "KrbClientHandler::build_request() : Token Blob: " << "\n"; 
    krb_token.m_token_blob.hexdump(*_dout);
    *_dout << dendl;
  }
  // 零仅表示组包结束，发送请求由外层连接负责。
  return 0;
}


// 消费一轮 MON 响应并推进发起端上下文，本实现不写回会话密钥或连接秘密。
int KrbClientHandler::handle_response(
  int ret,
  bufferlist::const_iterator& buff_list,
  CryptoKey *session_key,
  std::string *connection_secret)
{
  auto result(ret);
  gss_buffer_desc gss_buffer_in = {0, nullptr};
  gss_OID_set_desc gss_mechs_wanted = {0, nullptr};
  OM_uint32 gss_major_status(0); 
  OM_uint32 gss_minor_status(0); 
  // 请求双向认证和完整性支持，后续分支只判断主状态码。
  OM_uint32 gss_wanted_flags(GSS_C_MUTUAL_FLAG | 
                             GSS_C_INTEG_FLAG);
  OM_uint32 gss_result_flags(0);

  ldout(cct, 20) 
      << "KrbClientHandler::handle_response() " << dendl; 

  // 外层已报告失败时原样返回，不消费响应载荷或推进上下文。
  if (result < 0) {
    return result;
  }

  // 凭据申请只列出 SPNEGO，初始化上下文也使用同一机制标识。
  gss_mechs_wanted.elements = const_cast<gss_OID>(&GSS_API_SPNEGO_OID_PTR);
  gss_mechs_wanted.count = 1; 

  KrbResponse krb_response; 

  using ceph::decode;
  // 先消费响应类型，实际分支取决于本地凭据是否已取得。
  decode(krb_response, buff_list);
  // 首次响应只读头，先准备发起方凭据和目标服务名。
  if (m_gss_credentials == GSS_C_NO_CREDENTIAL) {
    // 将 Ceph 实体的完整字符串按用户名称类型交给 GSS。
    gss_OID krb_client_type = GSS_C_NT_USER_NAME;
    std::string krb_client_name(cct->_conf->name.to_str());

    // 输入描述符借用局部名称字符串，长度按字节计且不含终止符。
    gss_buffer_in.length = krb_client_name.length();
    gss_buffer_in.value  = (const_cast<char*>(krb_client_name.c_str()));

    // 只有客户端实体显式指定用户名，其他实体以空名称申请凭据。
    if (cct->_conf->name.get_type() == CEPH_ENTITY_TYPE_CLIENT) {
      // 将字符串导入为可供凭据申请使用的名称句柄。
      gss_major_status = gss_import_name(&gss_minor_status, 
                                         &gss_buffer_in, 
                                         krb_client_type, 
                                         &m_gss_client_name); 
      // 导入失败只记录状态，仍继续尝试申请凭据。
      if (gss_major_status != GSS_S_COMPLETE) {
        auto status_str(gss_auth_show_status(gss_major_status, 
                                             gss_minor_status));
        ldout(cct, 0) 
            << "ERROR: KrbClientHandler::handle_response() "
               "[gss_import_name(gss_client_name)] failed! " 
            << gss_major_status << " " 
            << gss_minor_status << " " 
            << status_str 
            << dendl;
      }
    }

    // 按发起方用途取得可在多轮协商中复用的凭据。
    gss_major_status = gss_acquire_cred(&gss_minor_status, 
                                        m_gss_client_name, 
                                        0, 
                                        &gss_mechs_wanted, 
                                        GSS_C_INITIATE, 
                                        &m_gss_credentials, 
                                        nullptr, 
                                        nullptr);
    // 凭据申请未完成时不再尝试导入目标服务名。
    if (gss_major_status != GSS_S_COMPLETE) {
      auto status_str(gss_auth_show_status(gss_major_status, 
                                           gss_minor_status));
      ldout(cct, 20) 
          << "ERROR: KrbClientHandler::handle_response() "
             "[gss_acquire_cred()] failed! " 
          << gss_major_status << " " 
          << gss_minor_status << " " 
          << status_str 
          << dendl;
      // 将凭据错误统一上报为拒绝访问。
      return (-EACCES);
    }

    gss_buffer_desc krb_input_name_buff = {0, nullptr};
    // 以基于主机的服务名解释与接收端约定的配置值。
    gss_OID krb_input_type = GSS_C_NT_HOSTBASED_SERVICE;
    std::string gss_target_name(cct->_conf.get_val<std::string>
                                            ("gss_target_name"));
    // 名称描述符只引用配置字符串的有效字节。
    krb_input_name_buff.length = gss_target_name.length(); 
    krb_input_name_buff.value  = (const_cast<char*>(gss_target_name.c_str()));

    // 导入协商目标，后续各轮通过成员句柄指定同一服务。
    gss_major_status = gss_import_name(&gss_minor_status, 
                                       &krb_input_name_buff, 
                                       krb_input_type, 
                                       &m_gss_service_name); 
    // 此处只记录目标导入错误，仍会调用上下文初始化接口。
    if (gss_major_status != GSS_S_COMPLETE) {
      auto status_str(gss_auth_show_status(gss_major_status, 
                                           gss_minor_status));
      ldout(cct, 0) 
          << "ERROR: KrbClientHandler::handle_response() "
             "[gss_import_name(gss_service_name)] failed! " 
          << gss_major_status << " " 
          << gss_minor_status << " " 
          << status_str 
          << dendl;
    }
  // 已有凭据时跳过名称准备，改从响应头后取对端令牌。
  } else {
    KrbTokenBlob krb_token; 

    using ceph::decode;
    // 按请求双方共用的封装读取令牌，解码异常在此处不转为返回码。
    decode(krb_token, buff_list);
    ldout(cct, 20) 
        << "KrbClientHandler::handle_response() : Token Blob: " << "\n"; 
    krb_token.m_token_blob.hexdump(*_dout);
    *_dout << dendl;

    // 输入描述符指向令牌的连续字节，本身不持有缓冲区引用。
    gss_buffer_in.length = krb_token.m_token_blob.length();
    gss_buffer_in.value  = krb_token.m_token_blob.c_str();
  }

  // 两条分支共用输入描述符，调用前局部名称或令牌对象已离开作用域。
  const gss_OID gss_mech_type = gss_mechs_wanted.elements; 
  // 前一轮有输出时先归还缓冲区，再让 GSS 写入新令牌。
  if (m_gss_buffer_out.length != 0) {
    gss_release_buffer(&gss_minor_status, 
                       static_cast<gss_buffer_t>(&m_gss_buffer_out)); 
  }

  // 用保存的凭据和目标推进同一上下文，输出留给 build_request 读取。
  gss_major_status = gss_init_sec_context(&gss_minor_status, 
                                          m_gss_credentials, 
                                          &m_gss_sec_ctx, 
                                          m_gss_service_name, 
                                          gss_mech_type, 
                                          gss_wanted_flags, 
                                          0, 
                                          nullptr, 
                                          &gss_buffer_in, 
                                          nullptr, 
                                          &m_gss_buffer_out, 
                                          &gss_result_flags, 
                                          nullptr);
  // 按本端 GSS 主状态决定外层是否需要再发一轮请求。
  switch (gss_major_status) {
    case GSS_S_CONTINUE_NEEDED: 
      ldout(cct, 20) 
          << "KrbClientHandler::handle_response() : "
             "[gss_init_sec_context(GSS_S_CONTINUE_NEEDED)] " << dendl; 
      // MonConnection 在处理 MAuthReply 或续轮响应时据此组装下一轮请求。
      result = (-EAGAIN);
      break;

    case GSS_S_COMPLETE: 
      ldout(cct, 20) 
          << "KrbClientHandler::handle_response() : "
             "[gss_init_sec_context(GSS_S_COMPLETE)] " << dendl; 
      // 本端协商完成，返回零时不会触发上述续发分支。
      result = 0;
      break;

    // 其余主状态统一走失败出口，不要求外层继续交换。
    default: 
      auto status_str(gss_auth_show_status(gss_major_status, 
                                           gss_minor_status));
      ldout(cct, 0) 
          << "ERROR: KrbClientHandler::handle_response() "
             "[gss_init_sec_context()] failed! " 
          << gss_major_status << " " 
          << gss_minor_status << " " 
          << status_str 
          << dendl;
      // 将机制层错误映射为 Ceph 认证拒绝。
      result = (-EACCES);
      break;
  }

  return result;
}

