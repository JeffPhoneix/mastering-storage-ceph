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

#include "KrbServiceHandler.hpp"
#include "KrbProtocol.hpp"
#include <errno.h>
#include <sstream>

#include "common/config.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_auth
#undef dout_prefix
#define dout_prefix *_dout << "krb5/gssapi service: " << entity_name <<  " : "


// 在已有会话上接受客户端令牌，本实现不按请求长度生成连接秘密或会话密钥。
int KrbServiceHandler::handle_request(
  bufferlist::const_iterator& indata,
  size_t connection_secret_required_length,
  bufferlist *buff_list,
  AuthCapsInfo *caps,
  CryptoKey *session_key,
  std::string *connection_secret)
{
  auto result(0);
  // 输入描述符只借用本次请求解出的令牌。
  gss_buffer_desc gss_buffer_in = {0, nullptr};
  // 本轮由 GSS 返回的发起方名称在函数末尾释放。
  gss_name_t gss_client_name = GSS_C_NO_NAME;
  // 接收实际机制和协商标志，后续仅依据主状态码分支。
  gss_OID gss_object_id = {0};
  OM_uint32 gss_major_status(0); 
  OM_uint32 gss_minor_status(0);
  OM_uint32 gss_result_flags(0); 
  std::string status_str(" ");

  ldout(cct, 20) 
      << "KrbServiceHandler::handle_request() " << dendl; 

  KrbRequest krb_request; 
  KrbTokenBlob krb_token; 

  using ceph::decode;
  // 先消费请求头，当前实现不根据类型选择解码方式。
  decode(krb_request, indata); 
  // 头后必须能解出令牌，缺少该字段时解码异常向调用方传播。
  decode(krb_token, indata);

  // 按实际字节数传递二进制令牌，局部对象覆盖整个接受调用。
  gss_buffer_in.length = krb_token.m_token_blob.length();
  gss_buffer_in.value  = krb_token.m_token_blob.c_str();

  ldout(cct, 20) 
      << "KrbClientHandler::handle_request() : Token Blob: " 
      << "\n"; 
  krb_token.m_token_blob.hexdump(*_dout); 
  *_dout << dendl;

  // 若上轮产生过输出，先归还旧缓冲区再复用描述符。
  if (m_gss_buffer_out.length != 0) {
    gss_release_buffer(&gss_minor_status, 
                       static_cast<gss_buffer_t>(&m_gss_buffer_out)); 
  }

  // 以会话的接收凭据推进上下文，不传通道绑定，也不取委托凭据。
  gss_major_status = gss_accept_sec_context(&gss_minor_status, 
                                            &m_gss_sec_ctx, 
                                            m_gss_credentials, 
                                            &gss_buffer_in, 
                                            GSS_C_NO_CHANNEL_BINDINGS, 
                                            &gss_client_name, 
                                            &gss_object_id, 
                                            &m_gss_buffer_out, 
                                            &gss_result_flags, 
                                            nullptr, 
                                            nullptr);
  switch (gss_major_status) {
    // GSS 还需对端输入时保留上下文，跳过本轮权限查询。
    case GSS_S_CONTINUE_NEEDED: 
      {
        ldout(cct, 20) 
            << "KrbServiceHandler::handle_response() : "
               "[KrbServiceHandler(GSS_S_CONTINUE_NEEDED)] " << dendl;
        // 返回零，是否附带下一轮令牌由下方输出长度决定。
        result = 0;
        break;
      }

    // 只有接收端上下文完成后才进入 MON 权限查询。
    case GSS_S_COMPLETE: 
      {
        result = 0;
        ldout(cct, 20) 
            << "KrbServiceHandler::handle_response() : "
               "[KrbServiceHandler(GSS_S_COMPLETE)] " << dendl; 
        // 密钥服务在内部加锁，以会话记录的 Ceph 实体名查询 MON 权限。
        if (!m_key_server->get_service_caps(entity_name, 
                                            CEPH_ENTITY_TYPE_MON, 
                                            *caps)) {
          // 查找失败时即使 GSS 已完成也返回拒绝访问。
          result = (-EACCES);
          ldout(cct, 0)
              << "KrbServiceHandler::handle_response() : "
                 "ERROR: Could not get MONITOR CAPS : " << entity_name << dendl;
        } else {
          // 实体存在时仍可能没有 MON 权限数据，这里只检查缓冲区指针。
          if (!caps->caps.c_str()) {
            // 缺少权限数据与查找失败使用同一错误码。
            result = (-EACCES);
            ldout(cct, 0)
                << "KrbServiceHandler::handle_response() : "
                   "ERROR: MONITOR CAPS invalid : " << entity_name << dendl;
          }
        }
        break;
      }
            
    // 其他 GSS 状态跳过权限查询，记录原因后进入公共收尾。
    default: 
      {
        status_str = gss_auth_show_status(gss_major_status, 
                                          gss_minor_status);
        ldout(cct, 0) 
            << "ERROR: KrbServiceHandler::handle_response() "
               "[gss_accept_sec_context()] failed! " 
            << gss_major_status << " " 
            << gss_minor_status << " " 
            << status_str 
            << dendl;
        // 将接收上下文失败转换成外层认证错误。
        result = (-EACCES);
        break;
      }
  }

  // 只要 GSS 有输出就组装回复，即使前面已设置错误码。
  if (m_gss_buffer_out.length != 0) {
    KrbResponse krb_response;
    KrbTokenBlob krb_token;
    // 后续回复用令牌类型与启动阶段的双向认证头区分。
    krb_response.m_response_type = 
        static_cast<int>(GSSAuthenticationRequest::GSS_TOKEN);

    using ceph::encode;
    // 先写响应头，客户端会在读取令牌前消费它。
    encode(krb_response, *buff_list);

    // 临时令牌按字节引用 GSS 输出，释放责任仍在处理器。
    krb_token.m_token_blob.append(buffer::create_static(
                                    m_gss_buffer_out.length, 
                                    reinterpret_cast<char*>
                                      (m_gss_buffer_out.value)));
    // 将封装后的令牌追加到调用方的回复缓冲区。
    encode(krb_token, *buff_list);
    ldout(cct, 20) 
        << "KrbServiceHandler::handle_request() : Token Blob: " << "\n"; 
    krb_token.m_token_blob.hexdump(*_dout);
    *_dout << dendl;
  }
  // 各状态共用此出口，释放本轮名称，成员中的上下文由处理器管理。
  gss_release_name(&gss_minor_status, &gss_client_name);
  // 继续和完成均可返回零，不能据此断定已填充权限。
  return result;
}

// 启动接收端协商，新旧全局编号走同一流程，此阶段不填充权限。
int KrbServiceHandler::do_start_session(
  bool is_new_global_id,
  bufferlist *buff_list,
  AuthCapsInfo *caps)
{
  gss_buffer_desc gss_buffer_in = {0, nullptr};
  // 服务名按主机服务格式导入，与发起端的目标类型一致。
  gss_OID gss_object_id = GSS_C_NT_HOSTBASED_SERVICE;
  // 申请接收凭据时不显式限定机制集合。
  gss_OID_set gss_mechs_wanted = GSS_C_NO_OID_SET;
  OM_uint32 gss_major_status(0); 
  OM_uint32 gss_minor_status(0);
  // 从本地配置读取接收服务名，区别于基类保存的客户端实体名。
  std::string gss_service_name(cct->_conf.get_val<std::string>
                                            ("gss_target_name"));

  // 以不含终止符的字节长度借用配置字符串。
  gss_buffer_in.length = gss_service_name.length();
  gss_buffer_in.value  = (const_cast<char*>(gss_service_name.c_str()));

  // 将服务名转换为 GSS 可识别的凭据选择条件。
  gss_major_status = gss_import_name(&gss_minor_status, 
                                     &gss_buffer_in, 
                                     gss_object_id, 
                                     &m_gss_service_name);
  // 名称导入失败只记录状态，仍继续申请接收凭据。
  if (gss_major_status != GSS_S_COMPLETE) {
    auto status_str(gss_auth_show_status(gss_major_status, 
                                         gss_minor_status));
    ldout(cct, 0) 
        << "ERROR: KrbServiceHandler::start_session() "
           "[gss_import_name(gss_client_name)] failed! " 
        << gss_major_status << " " 
        << gss_minor_status << " " 
        << status_str 
        << dendl;
  }

  // 以接收方用途取得后续接受令牌所需的凭据。
  gss_major_status = gss_acquire_cred(&gss_minor_status, 
                                      m_gss_service_name, 
                                      0, 
                                      gss_mechs_wanted, 
                                      GSS_C_ACCEPT, 
                                      &m_gss_credentials, 
                                      nullptr, 
                                      nullptr);
  // 未取得凭据时不编码启动响应。
  if (gss_major_status != GSS_S_COMPLETE) {
    auto status_str(gss_auth_show_status(gss_major_status, 
                                         gss_minor_status));
    ldout(cct, 0) 
        << "ERROR: KrbServiceHandler::start_session() "
           "[gss_acquire_cred()] failed! " 
        << gss_major_status << " " 
        << gss_minor_status << " " 
        << status_str 
        << dendl;
    // 将启动失败交给外层认证流程收尾。
    return (-EACCES);
  } else {
    KrbResponse krb_response;
    // 首个响应仅声明双向认证，尚未接收客户端令牌。
    krb_response.m_response_type = 
        static_cast<int>(GSSAuthenticationRequest::GSS_MUTUAL);

    using ceph::encode;
    // 将类型头写入调用方的初始回复。
    encode(krb_response, *buff_list);
    // 这里返回正的协议号，MON 的正值判断会在此时触发，令牌交换尚未完成。
    return (CEPH_AUTH_GSS);
  }
}

// 会话处理器退出时清理跨轮保留的接收端资源。
KrbServiceHandler::~KrbServiceHandler()
{
  OM_uint32 gss_minor_status(0); 

  // 归还启动阶段导入的服务名和取得的凭据。
  gss_release_name(&gss_minor_status, &m_gss_service_name);
  gss_release_cred(&gss_minor_status, &m_gss_credentials); 
  // 删除协商上下文，不生成额外的对端通知令牌。
  gss_delete_sec_context(&gss_minor_status, &m_gss_sec_ctx, GSS_C_NO_BUFFER); 
  // 归还未被下一轮请求释放的最后一份输出。
  gss_release_buffer(&gss_minor_status, static_cast<gss_buffer_t>(&m_gss_buffer_out)); 
}

