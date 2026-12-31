// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#include "CephxServiceHandler.h"
#include "CephxProtocol.h"
#include "CephxKeyServer.h"
#include <errno.h>
#include <sstream>
#include <shared_mutex>

#include "include/random.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/config.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_auth
#undef dout_prefix
#define dout_prefix *_dout << "cephx server " << entity_name << ": "

using std::dec;
using std::hex;
using std::vector;
using namespace std::literals;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

// 保存监视器提供的密钥查询入口，实体名与编号稍后由基类设置。
CephxServiceHandler::CephxServiceHandler(CephContext *cct_, KeyServer *ks)
  : AuthServiceHandler(cct_)
  , key_server(ks)
{
}

// 查询当前允许用于认证的密钥算法。
bool CephxServiceHandler::cipher_is_allowed(int cipher)
{
  // 共享锁仅覆盖本次查询，Monitor 实现会再取自身的策略锁。
  std::shared_lock rl(lock);
  return key_server->is_cipher_allowed(cipher);
}

// 发起认证首轮，此时还不能把连接标为已认证。
int CephxServiceHandler::do_start_session(
  bool is_new_global_id,
  bufferlist *result_bl,
  AuthCapsInfo *caps)
{
  // 基类已记录全局编号，这里区分新分配与请求沿用两种待确认状态。
  global_id_status = is_new_global_id ? global_id_status_t::NEW_PENDING :
					global_id_status_t::RECLAIM_PENDING;

  // 保留零作为尚未发出挑战的标记。
  uint64_t min = 1; // always non-zero
  uint64_t max = std::numeric_limits<uint64_t>::max();
  // 在非零范围内生成本轮服务端随机数。
  server_challenge = ceph::util::generate_random_number<uint64_t>(min, max);
  ldout(cct, 10) << "start_session server_challenge "
		 << hex << server_challenge << dec << dendl;

  CephXServerChallenge ch;
  // 保存值用于稍后复算，发送副本供客户端计算应答。
  ch.server_challenge = server_challenge;
  // 首包只编码挑战，返回零等待客户端继续。
  encode(ch, *result_bl);
  return 0;
}

// 根据编号状态和请求版本判断是否需要旧票，并决定新票的封装方式。
int CephxServiceHandler::verify_old_ticket(
  const CephXAuthenticate& req,
  CephXServiceTicketInfo& old_ticket_info,
  bool& should_enc_ticket)
{
  ldout(cct, 20) << " checking old_ticket: secret_id="
		 << req.old_ticket.secret_id
		 << " len=" << req.old_ticket.blob.length()
		 << ", old_ticket_may_be_omitted="
		 << req.old_ticket_may_be_omitted << dendl;
  // 只有已启动的会话才有可供核对的编号状态。
  ceph_assert(global_id_status != global_id_status_t::NONE);
  // 首次确认新分配的编号时没有旧会话需要接续。
  if (global_id_status == global_id_status_t::NEW_PENDING) {
    // old ticket is not needed
    // 此时附带旧票与新编号状态冲突，按参数错误拒绝。
    if (req.old_ticket.blob.length()) {
      ldout(cct, 0) << " superfluous ticket presented" << dendl;
      return -EINVAL;
    }
    // 根据客户端版本记录它在后续重连时是否可能省略旧票。
    if (req.old_ticket_may_be_omitted) {
      ldout(cct, 10) << " new global_id " << global_id
		     << " (unexposed legacy client)" << dendl;
      // 旧版本首次取票尚不能表明重连时会出示旧票。
      global_id_status = global_id_status_t::NEW_NOT_EXPOSED;
    } else {
      ldout(cct, 10) << " new global_id " << global_id << dendl;
      // 新版客户端按约定在重连和续期时都要提交旧票。
      global_id_status = global_id_status_t::NEW_OK;
    }
    return 0;
  }

  // 回收编号或再次续领时，应提供之前签发的 AUTH 票。
  if (!req.old_ticket.blob.length()) {
    // old ticket is needed but not presented
    // 仅在配置允许且请求属于旧版格式时接受缺票的回收。
    if (cct->_conf->auth_allow_insecure_global_id_reclaim &&
	req.old_ticket_may_be_omitted) {
      ldout(cct, 10) << " allowing reclaim of global_id " << global_id
		     << " with no ticket presented (legacy client, auth_allow_insecure_global_id_reclaim=true)"
		     << dendl;
      // 单独记录兼容回收状态，此时没有可用于包裹新票的旧密钥。
      global_id_status = global_id_status_t::RECLAIM_INSECURE;
      return 0;
    }
    ldout(cct, 0) << " attempt to reclaim global_id " << global_id
		  << " without presenting ticket" << dendl;
    // 不满足兼容条件时，缺票的编号回收被拒绝。
    return -EACCES;
  }

  // 用 AUTH 服务密钥解开旧票，取出原全局编号和旧会话密钥。
  if (!cephx_decode_ticket(cct, key_server, CEPH_ENTITY_TYPE_AUTH,
			   req.old_ticket, old_ticket_info)) {
    // 旧票解不开时仍须同时满足配置与版本两个兼容条件。
    if (cct->_conf->auth_allow_insecure_global_id_reclaim &&
	req.old_ticket_may_be_omitted) {
      ldout(cct, 10) << " allowing reclaim of global_id " << global_id
		     << " using bad ticket (legacy client, auth_allow_insecure_global_id_reclaim=true)"
		     << dendl;
      global_id_status = global_id_status_t::RECLAIM_INSECURE;
      return 0;
    }
    ldout(cct, 0) << " attempt to reclaim global_id " << global_id
		  << " using bad ticket" << dendl;
    // 无法确认原会话就返回访问错误。
    return -EACCES;
  }
  ldout(cct, 20) << " decoded old_ticket: global_id="
		 << old_ticket_info.ticket.global_id << dendl;
  // 可解码的旧票还必须对应正在申请沿用的编号。
  if (global_id != old_ticket_info.ticket.global_id) {
    // 编号不一致时只有旧版兼容路径可以继续。
    if (cct->_conf->auth_allow_insecure_global_id_reclaim &&
	req.old_ticket_may_be_omitted) {
      ldout(cct, 10) << " allowing reclaim of global_id " << global_id
		     << " using mismatching ticket (legacy client, auth_allow_insecure_global_id_reclaim=true)"
		     << dendl;
      global_id_status = global_id_status_t::RECLAIM_INSECURE;
      return 0;
    }
    ldout(cct, 0) << " attempt to reclaim global_id " << global_id
		  << " using mismatching ticket" << dendl;
    // 常规回收流程拒绝编号不匹配的旧票。
    return -EACCES;
  }
  ldout(cct, 10) << " allowing reclaim of global_id " << global_id
		 << " (valid ticket presented, will encrypt new ticket)"
		 << dendl;
  // 记录已核对的回收结果，后续签票仍可能失败。
  global_id_status = global_id_status_t::RECLAIM_OK;
  // 要求客户端持有旧会话密钥才能取出新 AUTH 票。
  should_enc_ticket = true;
  return 0;
}

// 分派监视器收到的认证、补票和轮换密钥请求。
int CephxServiceHandler::handle_request(
  bufferlist::const_iterator& indata,
  size_t connection_secret_required_len,
  bufferlist *result_bl,
  AuthCapsInfo *caps,
  CryptoKey *psession_key,
  std::string *pconnection_secret)
{
  int ret = 0;

  struct CephXRequestHeader cephx_header;
  try {
    // 先取操作码，头部不完整时直接返回 EPERM。
    decode(cephx_header, indata);
  } catch (ceph::buffer::error& e) {
    ldout(cct, 0) << __func__ << " failed to decode CephXRequestHeader: "
		  << e.what() << dendl;
    return -EPERM;
  }

  switch (cephx_header.request_type) {
  // AUTH 申请需要验证实体长期密钥和全局编号的使用条件。
  case CEPHX_GET_AUTH_SESSION_KEY:
    {
      ldout(cct, 10) << "handle_request get_auth_session_key for "
		     << entity_name << dendl;

      CephXAuthenticate req;
      try {
	// 读取客户端挑战应答、旧票及可选的其他服务需求。
	decode(req, indata);
      } catch (ceph::buffer::error& e) {
	ldout(cct, 0) << __func__ << " failed to decode CephXAuthenticate: "
		      << e.what() << dendl;
	// 负载损坏时退出当前分支，不再查询实体。
	ret = -EPERM;
	break;
      }

      EntityAuth eauth;
      // 一次取出当前密钥和待切换密钥，找不到实体则拒绝认证。
      if (!key_server->get_auth(entity_name, eauth)) {
        ldout(cct, 0) << "couldn't find entity name: " << entity_name << dendl;
	ret = -EACCES;
	break;
      }

      // 当前算法不可用且没有合规的候选密钥时，无法验证应答。
      if (!cipher_is_allowed(eauth.key.get_type()) &&
	  (eauth.pending_key.empty() ||
	   !cipher_is_allowed(eauth.pending_key.get_type()))) {
	ldout(cct, 20) << __func__
                       << " authentication failed due to unallowed cipher type: "
                       << CryptoManager::get_key_type_name(eauth.key.get_type())
                       << (eauth.pending_key.empty() ? "" : " (and pending key)") << dendl;
        ldout(cct, 30);
          std::shared_lock rl(lock);
          auto ciphers = key_server->get_ciphers_allowed();
          dout_prefix << __func__
                      << ": ciphers are:";
          for (auto& cipher : ciphers) {
            dout_prefix << " " << CryptoManager::get_key_type_name(cipher);
          }
        dout_prefix << dendl;
        ret = -EACCES;
        break;
      }

      // 零值说明尚未建立本轮挑战，不能接受客户端应答。
      if (!server_challenge) {
	ret = -EACCES;
	break;
      }      

      uint64_t expected_key;
      // 默认用当前长期密钥封装发给客户端的会话信息。
      CryptoKey *used_key = &eauth.key;
      std::string error;
      // 按客户端提交的随机数和本端保存的挑战复算应答。
      cephx_calc_client_server_challenge(cct, eauth.key, server_challenge,
					 req.client_challenge, &expected_key, error);
      // 当前算法不允许、计算失败或结果不符时，才尝试允许使用的候选密钥。
      if ((!cipher_is_allowed(eauth.key.get_type()) || !error.empty() ||
	   req.key != expected_key) &&
	  !eauth.pending_key.empty() &&
	  cipher_is_allowed(eauth.pending_key.get_type())) {
	ldout(cct, 10) << "normal key failed for " << entity_name
		       << ", trying pending_key" << dendl;
	// try pending_key instead
	// 清掉第一次计算的错误，让第二次结果独立决定能否继续。
	error.clear();
	// 保持双方随机数不变，仅替换参与计算的实体密钥。
	cephx_calc_client_server_challenge(cct, eauth.pending_key,
					   server_challenge,
					   req.client_challenge, &expected_key,
					   error);
	// 复算成功先记下候选密钥，仍需通过下面的应答比较。
	if (error.empty()) {
	  used_key = &eauth.pending_key;
	}
      }
      // 最后一次计算失败时不能使用输出值。
      if (!error.empty()) {
	ldout(cct, 0) << " cephx_calc_client_server_challenge error: " << error << dendl;
	ret = -EACCES;
	break;
      }

      ldout(cct, 20) << " checking key: req.key=" << hex << req.key
	       << " expected_key=" << expected_key << dec << dendl;
      // 客户端应答必须与选定密钥的计算结果一致。
      if (req.key != expected_key) {
        ldout(cct, 0) << " unexpected key: req.key=" << hex << req.key
		<< " expected_key=" << expected_key << dec << dendl;
        ret = -EACCES;
	break;
      }
      // 只有候选密钥确实通过比对才记录使用事实。
      if (used_key == &eauth.pending_key) {
	// 此时只登记候选密钥的使用，后续旧票校验失败也不会撤销登记。
	key_server->note_used_pending_key(entity_name, eauth.pending_key);
      }

      CryptoKey session_key;
      CephXSessionAuthInfo info;
      // 默认不额外包裹票据，旧票验证可改写此决定。
      bool should_enc_ticket = false;

      CephXServiceTicketInfo old_ticket_info;
      // 密钥应答通过后再核对本会话能否沿用全局编号。
      ret = verify_old_ticket(req, old_ticket_info, should_enc_ticket);
      // 保留旧票校验的具体错误码，停止签发。
      if (ret) {
	ldout(cct, 0) << " could not verify old ticket" << dendl;
	break;
      }

      double ttl;
      // 同时取得 AUTH 签票密钥、版本和受轮换窗口限制的有效秒数。
      if (!key_server->get_service_secret(CEPH_ENTITY_TYPE_AUTH,
					  info.service_secret, info.secret_id,
					  ttl)) {
        ldout(cct, 0) << " could not get service secret for auth subsystem" << dendl;
        // AuthMonitor 让 C_RetryMessage 持有原请求，服务激活后重新分派，取消时放弃重试。
        // Monitor 的握手路径直接返回此错误。
        ret = -EIO;
        break;
      }

      // 将 AUTH 票绑定到本次认证的实体及全局编号。
      info.service_id = CEPH_ENTITY_TYPE_AUTH;
      info.ticket.name = entity_name;
      info.ticket.global_id = global_id;
      // 票内写绝对起止时间，客户端另收相对有效时长。
      info.ticket.init_timestamps(ceph_clock_now(), ttl);
      info.validity.set_from_double(ttl);

      // 按应答所用的实体密钥类型生成会话密钥，此处未单独检查生成结果。
      key_server->generate_secret(session_key, used_key->get_type());

      // 服务端票据和客户端会话信息使用同一份新密钥。
      info.session_key = session_key;
      // 连接层提供输出位置时同步交付，仍须以最终返回码判断成功。
      if (psession_key) {
	*psession_key = session_key;
      }

      vector<CephXSessionAuthInfo> info_vec;
      // 首批只放 AUTH 票，附带服务票随后单独封装。
      info_vec.push_back(info);

      // 先追加协议响应头，后续错误仍由外层返回码传达。
      build_cephx_response_header(cephx_header.request_type, 0, *result_bl);
      // 用验过的实体密钥保护新会话信息，按回收结果决定是否再用旧密钥包票。
      if (!cephx_build_service_ticket_reply(
	    cct, *used_key, info_vec, should_enc_ticket,
	    old_ticket_info.session_key, *result_bl)) {
	// 封装失败返回 EIO，缓冲区可能已有部分响应。
	ret = -EIO;
	break;
      }

      // 另查当前 MON 权限写入连接，不能用其他服务的权限代替。
      if (!key_server->get_service_caps(entity_name, CEPH_ENTITY_TYPE_MON,
					*caps)) {
        ldout(cct, 0) << " could not get mon caps for " << entity_name << dendl;
        ret = -EACCES;
	break;
      } else {
        char *caps_str = caps->caps.c_str();
        // 这里还要求权限缓冲区存在且首字节非零。
        if (!caps_str || !caps_str[0]) {
          ldout(cct,0) << "mon caps null for " << entity_name << dendl;
          ret = -EACCES;
	  break;
        }

	// 非零服务掩码启用扩展响应，依次追加连接秘密和附带票据。
	if (req.other_keys) {
	  // nautilus+ client
	  // generate a connection_secret
	  bufferlist cbl;
	  // 外层需要连接秘密时才产生对应密文。
	  if (pconnection_secret) {
	    // 长度由连接层按字节指定，零长度时无需取随机数。
	    pconnection_secret->resize(connection_secret_required_len);
	    if (connection_secret_required_len) {
	      // 为当前连接填充独立的随机字节。
	      cct->random()->get_bytes(pconnection_secret->data(),
				       connection_secret_required_len);
	    }
	    std::string err;
	    // 用刚签发的 AUTH 会话密钥保护连接秘密，失败则拒绝本轮。
	    if (encode_encrypt(cct, *pconnection_secret, session_key, CEPHX_KEY_USAGE_AUTH_CONNECTION_SECRET, cbl,
			       err)) {
	      lderr(cct) << __func__ << " failed to encrypt connection secret, "
			 << err << dendl;
	      ret = -EACCES;
	      break;
	    }
	  }
	  // 即便没有密文也编码空块，保留下一段的起始位置。
	  encode(cbl, *result_bl);
	  // provide requested service tickets at the same time
	  vector<CephXSessionAuthInfo> info_vec;
	  // 逐位遍历请求中的服务类型，每个置位的类型至多签发一次。
	  for (uint32_t service_id = 1; service_id <= req.other_keys;
	       service_id <<= 1) {
	    // skip CEPH_ENTITY_TYPE_AUTH: auth ticket is already encoded
	    // (possibly encrypted with the old session key)
	    // AUTH 已在首批返回，附带列表只收其他目标服务。
	    if ((req.other_keys & service_id) &&
		service_id != CEPH_ENTITY_TYPE_AUTH) {
	      ldout(cct, 10) << " adding key for service "
			     << ceph_entity_type_name(service_id) << dendl;
	      CephXSessionAuthInfo svc_info;
	      // 沿用父票身份并传入客户端密钥类型，供服务会话选择算法。
	      key_server->build_session_auth_info(
		service_id,
		info.ticket,
                used_key->get_type(),
		svc_info);
	      // 合并签发路径直接追加输出项，没有按构造返回码筛选。
	      info_vec.push_back(svc_info);
	    }
	  }
	  bufferlist extra;
	  // 有附带票时才构造内层票据列表。
	  if (!info_vec.empty()) {
	    CryptoKey no_key;
	    // 用新 AUTH 会话密钥封装附带票，此处不把封装结果计入 AUTH 请求的返回码。
	    cephx_build_service_ticket_reply(
	      cct, session_key, info_vec, false, no_key, extra);
	  }
	  // 空列表也写长度字段，让客户端能完整读出两段扩展。
	  encode(extra, *result_bl);
	}

	// caller should try to finish authentication
	// 正值提示监视器对尚未认证的会话执行权限解析，续票时不重复完成认证。
	ret = 1;
      }
    }
    break;

  // 已取得 AUTH 票的客户端可在独立请求中补领服务票。
  case CEPHX_GET_PRINCIPAL_SESSION_KEY:
    {
      ldout(cct, 10) << "handle_request get_principal_session_key" << dendl;

      bufferlist tmp_bl;
      CephXServiceTicketInfo auth_ticket_info;
      // note: no challenge here.
      // 从同一输入流先验证凭据，此处不要求额外挑战或连接秘密。
      if (!cephx_verify_authorizer(
	    cct, *key_server, indata, 0, auth_ticket_info, nullptr,
	    nullptr,
	    &tmp_bl)) {
        // 凭据验证失败时不读取后面的服务掩码。
        ret = -EACCES;
	break;
      }

      CephXServiceTicketRequest ticket_req;
      try {
	// 接着从凭据结束处读出所需服务位。
	decode(ticket_req, indata);
      } catch (ceph::buffer::error& e) {
	ldout(cct, 0) << __func__
		      << " failed to decode CephXServiceTicketRequest: "
		      << e.what() << dendl;
	// 服务列表格式错误与前面的凭据拒绝分别返回。
	ret = -EPERM;
	break;
      }
      ldout(cct, 10) << " ticket_req.keys = " << ticket_req.keys << dendl;

      ret = 0;
      vector<CephXSessionAuthInfo> info_vec;
      // 分开累计成功数与最后一次错误，以便允许部分签发。
      int found_services = 0;
      int service_err = 0;
      // 逐个检查所请求的服务类型，单项失败不阻止尝试下一项。
      for (uint32_t service_id = 1; service_id <= ticket_req.keys;
	   service_id <<= 1) {
        // skip CEPH_ENTITY_TYPE_AUTH: auth ticket must be obtained with
        // CEPHX_GET_AUTH_SESSION_KEY
        // 这个操作不能用于续领 AUTH 票。
        if ((ticket_req.keys & service_id) &&
            service_id != CEPH_ENTITY_TYPE_AUTH) {
	  ldout(cct, 10) << " adding key for service "
			 << ceph_entity_type_name(service_id) << dendl;
          CephXSessionAuthInfo info;
          // 以验出的父票身份和会话算法为依据构造目标服务票。
          int r = key_server->build_session_auth_info(
	    service_id,
	    auth_ticket_info.ticket,  // parent ticket (client's auth ticket)
            auth_ticket_info.session_key.get_type(), /* keep the same encryption type as in the session key */
	    info);
	  // tolerate missing MGR rotating key for the purposes of upgrades.
          // 任一服务构造失败都跳过该项，保留错误供全部失败时返回。
          if (r < 0) {
	    ldout(cct, 10) << "   missing key for service "
			   << ceph_entity_type_name(service_id) << dendl;
	    service_err = r;
	    continue;
	  }
          // 仅把构造成功的项计入响应。
          info_vec.push_back(info);
	  ++found_services;
        }
      }
      // 有错误且一张也未签出时才把最后的错误提升为整批结果。
      if (!found_services && service_err) {
	ldout(cct, 10) << __func__ << " did not find any service keys" << dendl;
	ret = service_err;
      }
      CryptoKey no_key;
      // 把整批状态与原操作码一起写入响应。
      build_cephx_response_header(cephx_header.request_type, ret, *result_bl);
      // 使用父票会话密钥封装已收集的项，这里的返回码仍沿用前面的批次结果。
      cephx_build_service_ticket_reply(cct, auth_ticket_info.session_key,
				       info_vec, false, no_key, *result_bl);
    }
    break;

  // 守护进程请求与自身实体类型相符的轮换密钥集合。
  case CEPHX_GET_ROTATING_KEY:
    {
      ldout(cct, 10) << "handle_request getting rotating secret for "
		     << entity_name << dendl;
      // 先标明轮换响应类型，再追加密钥包。
      build_cephx_response_header(cephx_header.request_type, 0, *result_bl);
      // 查不到实体、缺少轮换集合或封装失败均返回 EACCES。
      if (!key_server->get_rotating_encrypted(entity_name, *result_bl)) {
        ret = -EACCES;
        break;
      }
    }
    break;

  // 未识别的请求操作码按参数错误交还调用者。
  default:
    ldout(cct, 10) << "handle_request unknown op " << cephx_header.request_type << dendl;
    return -EINVAL;
  }
  return ret;
}

// 构造客户端选择响应解析分支所需的公共头。
void CephxServiceHandler::build_cephx_response_header(int request_type, int status, bufferlist& bl)
{
  struct CephXResponseHeader header;
  // 回显请求类型，并把协议内状态写在负载之前。
  header.request_type = request_type;
  header.status = status;
  encode(header, bl);
}
