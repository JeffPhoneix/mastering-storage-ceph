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


#include <errno.h>

#include "CephxClientHandler.h"
#include "CephxProtocol.h"

#include "auth/KeyRing.h"
#include "include/random.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "common/dout.h"

#define dout_subsys ceph_subsys_auth
#undef dout_prefix
#define dout_prefix *_dout << "cephx_client(" << this << "): "

using std::string;

using ceph::bufferlist;

// 为本客户端建立独立票据表，密钥来源由外层提供。
CephxClientHandler::CephxClientHandler(CephContext *cct_, RotatingKeyRing *rsecrets)
    : AuthClientHandler(cct_),
      tickets(cct_),
      rotating_secrets(rsecrets),
      // 认证和解开轮换密钥包都要查本地实体的长期密钥。
      keyring(rsecrets->get_keyring())
{
  ldout(cct, 20) << "con" << dendl;
  // 首份响应没有普通响应头，先进入等待挑战阶段。
  reset();
}

// 票据表随对象析构，外部密钥环继续由原持有者管理。
CephxClientHandler::~CephxClientHandler()
{
  ldout(cct, 20) << "des" << dendl;
}

// 重新协商时只清理挑战状态，旧票和旧会话密钥留给编号回收流程。
void CephxClientHandler::reset()
{
  ldout(cct,10) << __func__ << dendl;
  starting = true;
  server_challenge = 0;
}

// 根据准备阶段算出的需求向输出缓冲区追加一轮请求。
int CephxClientHandler::build_request(bufferlist& bl) const
{
  ldout(cct, 10) << "build_request" << dendl;

  // 其他服务票依赖 AUTH 会话密钥，缺少或需要续领 AUTH 时先走此分支。
  if (need & CEPH_ENTITY_TYPE_AUTH) {
    /* authenticate */
    CephXRequestHeader header;
    // 先写操作码，后续若失败，缓冲区中可能只有请求头。
    header.request_type = CEPHX_GET_AUTH_SESSION_KEY;
    encode(header, bl);

    CryptoKey secret;
    // 按本进程配置的实体名取长期密钥，与监视器端的实体记录配对。
    const bool got = keyring->get_secret(cct->_conf->name, secret);
    // 查无此实体时返回 ENOENT，无法生成挑战应答。
    if (!got) {
      ldout(cct, 20) << "no secret found for entity: " << cct->_conf->name << dendl;
      return -ENOENT;
    }

    // is the key OK?
    // 已找到记录但密钥不可用时单独报告参数错误。
    if (!secret) {
      ldout(cct, 20) << "secret for entity " << cct->_conf->name << " is invalid" << dendl;
      return -EINVAL;
    }

    CephXAuthenticate req;
    // 每次申请都生成客户端随机数，与保存的服务端挑战一起使用。
    req.client_challenge = ceph::util::generate_random_number<uint64_t>();
    std::string error;
    // 两端用同一长期密钥独立计算应答值，线上只携带结果和客户端随机数。
    cephx_calc_client_server_challenge(cct, secret, server_challenge,
				       req.client_challenge, &req.key, error);
    // 计算失败时停止追加，已写入的请求头仍留在调用方缓冲区。
    if (!error.empty()) {
      ldout(cct, 20) << "cephx_calc_client_server_challenge error: " << error << dendl;
      return -EIO;
    }

    // 失效标记不清除票据内容，重连或续期仍可出示旧 AUTH 票。
    req.old_ticket = ticket_handler->ticket;

    // for nautilus+ servers: request other keys at the same time
    // 把全部需求位交给支持合并签发的监视器，服务端会跳过已签的 AUTH 位。
    req.other_keys = need;

    if (req.old_ticket.blob.length()) {
      ldout(cct, 20) << "old ticket len=" << req.old_ticket.blob.length() << dendl;
    }

    // 将挑战应答、旧票和服务需求按协议顺序接在请求头后。
    encode(req, bl);

    ldout(cct, 10) << "get auth session key: client_challenge "
		   << std::hex << req.client_challenge << std::dec << dendl;
    return 0;
  }

  // 已有 AUTH 票时，仅在还有实际需求的情况下单独取服务票。
  if (_need_tickets()) {
    /* get service tickets */
    ldout(cct, 10) << "get service keys: want=" << want << " need=" << need << " have=" << have << dendl;

    CephXRequestHeader header;
    // 该操作要求先出示 AUTH 凭据，再列出所需服务。
    header.request_type = CEPHX_GET_PRINCIPAL_SESSION_KEY;
    encode(header, bl);

    // 用准备阶段定位的 AUTH 项证明当前全局编号对应的会话。
    CephXAuthorizer *authorizer = ticket_handler->build_authorizer(global_id);
    // 凭据构造失败时无法继续追加服务列表。
    if (!authorizer)
      return -EINVAL;
    // 将编码缓冲区移入请求后即可销毁临时凭据。
    bl.claim_append(authorizer->bl);
    delete authorizer;

    CephXServiceTicketRequest req;
    // 只列出缺失或进入续期窗口的服务位。
    req.keys = need;
    encode(req, bl);
  }

  // 无需取票也返回零，此时没有追加请求。
  return 0;
}

// 判断当前需求是否值得再发一轮请求。
bool CephxClientHandler::_need_tickets() const
{
  // 除了单独缺少 MGR 的情况，任何非零需求都要发起取票。
  if (need != CEPH_ENTITY_TYPE_MGR) {
    return need != 0;
  }
  // only the MGR ticket is due.  if the mons never issued us one, or
  // issued one without an expiry, don't loop re-requesting it.  if we
  // hold one that expires, renew it: left alone it outlives its rotating
  // secret and the mgr rejects it on the next new connection.
  // 单独需要 MGR 时只查现有项，避免为从未获票的服务创建记录。
  auto p = tickets.tickets_map.find(CEPH_ENTITY_TYPE_MGR);
  // 仅有明确到期时间的 MGR 票才触发单独续领。
  return p != tickets.tickets_map.end() && !p->second.expires.is_zero();
}

// 按当前握手阶段解析监视器响应，并向调用者反馈是否还需往返。
int CephxClientHandler::handle_response(
  int ret,
  bufferlist::const_iterator& indata,
  CryptoKey *session_key,
  std::string *connection_secret)
{
  ldout(cct, 10) << this << " handle_response ret = " << ret << dendl;
  
  // 外层已报告失败时直接传播错误，不再消费协议负载。
  if (ret < 0)
    return ret; // hrm!

  // 重置后的首包仅含监视器挑战。
  if (starting) {
    CephXServerChallenge ch;
    try {
      // 完整解码后才切换阶段，格式错误返回 EPERM。
      decode(ch, indata);
    } catch (ceph::buffer::error& e) {
      ldout(cct, 1) << __func__ << " failed to decode CephXServerChallenge: "
		    << e.what() << dendl;
      return -EPERM;
    }
    // 保存挑战供下一轮组包使用。
    server_challenge = ch.server_challenge;
    ldout(cct, 10) << " got initial server challenge "
		   << std::hex << server_challenge << std::dec << dendl;
    // 后续响应开始带有操作码和状态字段。
    starting = false;

    // 强制重新申请 AUTH 票，同时保留用于解开新票的旧密钥。
    tickets.invalidate_ticket(CEPH_ENTITY_TYPE_AUTH);
    // 通知 MonConnection 准备并构造挑战应答。
    return -EAGAIN;
  }

  struct CephXResponseHeader header;
  try {
    // 响应头损坏时无法选择后续解码格式。
    decode(header, indata);
  } catch (ceph::buffer::error& e) {
    ldout(cct, 1) << __func__ << " failed to decode CephXResponseHeader: "
		  << e.what() << dendl;
    return -EPERM;
  }

  // 这里按内层操作码分派，前面检查的返回码来自外层。
  switch (header.request_type) {
  case CEPHX_GET_AUTH_SESSION_KEY:
    {
      ldout(cct, 10) << " get_auth_session_key" << dendl;
      CryptoKey secret;
      // 重新读取实体长期密钥，以解开签给自己的 AUTH 会话密钥。
      const bool got = keyring->get_secret(cct->_conf->name, secret);
      // 请求发出后若已查不到密钥，无法接收新票。
      if (!got) {
	ldout(cct, 0) << "key not found for " << cct->_conf->name << dendl;
	return -ENOENT;
      }
	
      // 先更新 AUTH 项，后面的连接秘密和附带服务票都依赖新密钥。
      if (!tickets.verify_service_ticket_reply(secret, indata)) {
	ldout(cct, 0) << "could not verify service_ticket reply" << dendl;
	return -EACCES;
      }
      ldout(cct, 10) << " want=" << want << " need=" << need << " have=" << have << dendl;
      // 旧版响应可以在 AUTH 票后结束，有剩余数据才读扩展区。
      if (!indata.end()) {
	bufferlist cbl, extra_tickets;
	using ceph::decode;
	try {
	  // 两段都带独立长度，先读连接秘密密文，再读附带票据。
	  decode(cbl, indata);
	  decode(extra_tickets, indata);
	} catch (ceph::buffer::error& e) {
	  ldout(cct, 1) << __func__ << " failed to decode tickets: "
			<< e.what() << dendl;
	  // 扩展区不完整时返回错误，前面已接收的 AUTH 项不会回滚。
	  return -EPERM;
	}
	ldout(cct, 10) << " got connection bl " << cbl.length()
		       << " and extra tickets " << extra_tickets.length()
		       << dendl;
	// for msgr1, both session_key and connection_secret are NULL
	// so we skip extra_tickets and incur an additional round-trip
	// to get service tickets via CEPHX_GET_PRINCIPAL_SESSION_KEY
	// as if talking to a pre-nautilus mon
	// this wasn't intended but turns out to be needed because in
	// msgr1 case MonClient doesn't explicitly wait for the monmap
	// (which is shared together with CEPHX_GET_AUTH_SESSION_KEY
	// reply)
	// instead, it waits for CEPHX_GET_PRINCIPAL_SESSION_KEY reply
	// which comes after the monmap and hence the monmap is always
	// handled by the time authentication is considered finished
	// if we start to always process extra_tickets here, MonClient
	// would have no reason to send CEPHX_GET_PRINCIPAL_SESSION_KEY
	// and RadosClient::connect() or similar could return with no
	// actual monmap but just an initial bootstrap stub, leading
	// to mon commands going out with zero fsid and other issues
	// 两个输出都存在才处理扩展内容，MAuthReply 路径跳过附带票后按需单独取票。
	if (session_key && connection_secret) {
	  // 从刚更新的 AUTH 项提取本次监视器会话密钥。
	  CephXTicketHandler& ticket_handler =
	    tickets.get_handler(CEPH_ENTITY_TYPE_AUTH);
	  if (session_key) {
	    *session_key = ticket_handler.session_key;
	  }
	  // 有密文才尝试恢复连接秘密。
	  if (cbl.length() && connection_secret) {
	    auto p = cbl.cbegin();
	    string err;
	    // 解密失败只记录错误，仍会尝试接收附带的服务票。
	    if (decode_decrypt(cct, *connection_secret, *session_key, CEPHX_KEY_USAGE_AUTH_CONNECTION_SECRET, p,
			       err)) {
	      lderr(cct) << __func__ << " failed to decrypt connection_secret"
			 << dendl;
	    } else {
	      ldout(cct, 10) << " got connection_secret "
			     << connection_secret->size() << " bytes" << dendl;
	    }
	  }
	  // 监视器可以只返回连接秘密而不附带其他票。
	  if (extra_tickets.length())  {
	    auto p = extra_tickets.cbegin();
	    // 用 AUTH 会话密钥接收这批票，失败后仍按实际缓存重新判断缺口。
	    if (!tickets.verify_service_ticket_reply(
		  *session_key, p)) {
	      lderr(cct) << "could not verify extra service_tickets" << dendl;
	    } else {
	      ldout(cct, 10) << " got extra service_tickets" << dendl;
	    }
	  }
	}
      }
      // 合并签发可能已经满足全部需求，先重算再决定是否继续。
      validate_tickets();
      // 需要再取票时返回 -EAGAIN，经典 MAuthReply 路径会再发请求，handle_auth_done 则直接返回该错误。
      if (_need_tickets())
	ret = -EAGAIN;
      else
	ret = 0;
      }
    break;

  // 单独补票的响应直接携带服务票列表。
  case CEPHX_GET_PRINCIPAL_SESSION_KEY:
    {
      // 取出申请时所用 AUTH 会话的密钥。
      CephXTicketHandler& ticket_handler = tickets.get_handler(CEPH_ENTITY_TYPE_AUTH);
      ldout(cct, 10) << " get_principal_session_key session_key " << ticket_handler.session_key << dendl;
  
      // 这条路径的票据校验失败会直接向上返回 EACCES。
      if (!tickets.verify_service_ticket_reply(ticket_handler.session_key, indata)) {
        ldout(cct, 0) << "could not verify service_ticket reply" << dendl;
        return -EACCES;
      }
      // 按实际签回的服务更新掩码，允许响应只含部分票据。
      validate_tickets();
      // 部分签发后若外层返回零，这里仍返回零，余下需求留给后续票据检查。
      if (!_need_tickets()) {
	ret = 0;
      }
    }
    break;

  // 守护进程通过此响应更新用于验票的轮换密钥。
  case CEPHX_GET_ROTATING_KEY:
    {
      ldout(cct, 10) << " get_rotating_key" << dendl;
      // 只有提供接收密钥环时才处理这批密钥。
      if (rotating_secrets) {
	RotatingSecrets secrets;
	CryptoKey secret_key;
	// 轮换密钥包由本实体的长期密钥保护。
	const bool got = keyring->get_secret(cct->_conf->name, secret_key);
        // 缺少本地密钥时保留原轮换集合并报告 ENOENT。
        if (!got) {
          ldout(cct, 0) << "key not found for " << cct->_conf->name << dendl;
          return -ENOENT;
        }
	std::string error;
	// 先解到临时集合，解码或解密失败时不替换现有密钥。
	if (decode_decrypt(cct, secrets, secret_key, CEPHX_KEY_USAGE_ROTATING_SECRET, indata, error)) {
	  ldout(cct, 0) << "could not set rotating key: decode_decrypt failed. error:"
	    << error << dendl;
	  return -EINVAL;
	} else {
	  // 密钥环在与验票查询共用的锁内接管整组版本。
	  rotating_secrets->set_secrets(std::move(secrets));
	}
      }
    }
    break;

  // 未知响应类型走终止路径，不能当成一次成功取票。
  default:
   ldout(cct, 0) << " unknown request_type " << header.request_type << dendl;
   ceph_abort();
  }
  return ret;
}


// 按目标服务类型构造新连接使用的凭据。
AuthAuthorizer *CephxClientHandler::build_authorizer(uint32_t service_id) const
{
  ldout(cct, 10) << "build_authorizer for service " << ceph_entity_type_name(service_id) << dendl;
  // 经典 MonClient 将返回的凭据交给连接的 auth_meta，跨挑战往返保留同一份随机数。
  return tickets.build_authorizer(service_id);
}


// 在已识别实体的会话上请求本服务的轮换密钥。
bool CephxClientHandler::build_rotating_request(bufferlist& bl) const
{
  ldout(cct, 10) << "build_rotating_request" << dendl;
  CephXRequestHeader header;
  // 服务类别由服务端从实体名推导，请求只需操作码。
  header.request_type = CEPHX_GET_ROTATING_KEY;
  encode(header, bl);
  return true;
}

// 在允许修改票据表的阶段完成组包准备。
void CephxClientHandler::prepare_build_request()
{
  ldout(cct, 10) << "validate_tickets: want=" << want << " need=" << need
		 << " have=" << have << dendl;
  // 重查时间窗口，避免沿用上次响应时的需求。
  validate_tickets();
  ldout(cct, 10) << "want=" << want << " need=" << need << " have=" << have
		 << dendl;

  // 首次申请也创建空 AUTH 项，后续可直接读取其中的旧票。
  ticket_handler = &(tickets.get_handler(CEPH_ENTITY_TYPE_AUTH));
}

// 过期检查会改写可用标记，经典 MonConnection 由持有者提供 auth_lock，探测连接有自己的锁。
void CephxClientHandler::validate_tickets()
{
  // lock should be held for write
  // set_want_keys 已把 AUTH 纳入目标，进入续期窗口的票可同时出现在 have 和 need 中。
  tickets.validate_tickets(want, have, need);
}

// 为周期性检查提供按当前时间计算的取票决定。
bool CephxClientHandler::need_tickets()
{
  // 即使没有新响应，时间推进也可能使票据进入续期窗口。
  validate_tickets();

  ldout(cct, 20) << "need_tickets: want=" << want
		 << " have=" << have
		 << " need=" << need
		 << dendl;

  // 再应用只缺 MGR 时的兼容规则。
  return _need_tickets();
}

// 保留各服务的旧票，下次检查按目标掩码和 MGR 兼容规则决定是否重取。
void CephxClientHandler::invalidate_all_tickets()
{
  tickets.invalidate_all_tickets();
}
