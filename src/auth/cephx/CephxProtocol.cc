// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "CephxProtocol.h"
#include "common/Clock.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "common/debug.h"
#include "include/buffer.h"

#define dout_subsys ceph_subsys_auth
#undef dout_prefix
#define dout_prefix *_dout << "cephx: "

using std::dec;
using std::hex;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

// 客户端与监视器独立计算同一挑战应答，调用方通过错误串判断结果是否可用。
void cephx_calc_client_server_challenge(CephContext *cct, CryptoKey& secret, uint64_t server_challenge, 
		  uint64_t client_challenge, uint64_t *key, std::string &error)
{
  // 固定按服务端、客户端的次序组合双方随机数。
  CephXChallengeBlob b;
  b.server_challenge = server_challenge;
  b.client_challenge = client_challenge;

  bufferlist enc;
  // 两端根据实体长期密钥类型选择一致的计算方式。
  switch (secret.get_type()) {
    case CEPH_CRYPTO_AES:
      // 旧 AES 路径保留原有密文编码，失败时不写应答输出。
      if (encode_encrypt(cct, b, secret, enc, error))
        return;
      break;
    default:
      /*
       * AES256KRB5 has a builtin confounder that randomizes the result,
       * so just encode_encrypt() cannot be used. We should use
       * a cryptographic hash anyway, keeping the old behavior
       * for AES for backward compatibility.
       */
      // 其他类型使用带密钥的摘要，使双方对相同输入能得到相同结果。
      if (encode_hash(cct, b, secret, enc, error))
        return;
  };

  uint64_t k = 0;
  // 按小端解释每个完整的八字节片段。
  const ceph_le64 *p = (const ceph_le64 *)enc.c_str();
  // 逐段异或得到协议约定的六十四位结果，不足一段的尾部不参与。
  for (int pos = 0; pos + sizeof(k) <= enc.length(); pos+=sizeof(k), p++)
    k ^= *p;
  *key = k;
}

void CephXSessionAuthInfo::print(std::ostream& os) const
{
  os << "session_auth_info("
     << ceph_entity_type_name(service_id)
     << " id=" << secret_id
     << " session_key=" << session_key
     << " service_secret=" << service_secret
     << " ticket.name=" << ticket.name
     << " ticket.global_id=" << ticket.global_id
     << ")";
}

/*
 * Authentication
 */

// 构造交给客户端转送、由目标服务解开的票据。
bool cephx_build_service_ticket_blob(CephContext *cct, const CephXSessionAuthInfo& info,
				     CephXTicketBlob& blob)
{
  CephXServiceTicketInfo ticket_info;
  // 把会话密钥和含实体身份、权限的票据一起封入服务端部分。
  ticket_info.session_key = info.session_key;
  ticket_info.ticket = info.ticket;
  ticket_info.ticket.caps = info.ticket.caps;

  ldout(cct, 10) << "build_service_ticket service " << info << dendl;
  // 密钥编号留在密文外，接收方可先据此选取解密密钥。
  blob.secret_id = info.secret_id;
  std::string error;
  // 缺少服务密钥时不能生成有效票据。
  if (info.service_secret.empty())
    error = "invalid key";  // Bad key?
  else
    // 直接写入票据密文，长度随外层票据结构编码。
    encode_encrypt_enc_bl(cct, ticket_info, info.service_secret, CEPHX_KEY_USAGE_TICKET_INFO, blob.blob, error);
  // 将缺钥和加密错误统一反馈给批量组包方。
  if (!error.empty()) {
    ldout(cct, -1) << "cephx_build_service_ticket_blob failed with error "
	  << error << dendl;
    return false;
  }
  return true;
}

/*
 * AUTH SERVER: authenticate
 *
 * Authenticate principal, respond with AuthServiceTicketInfo
 *
 * {session key, validity}^principal_secret
 * {principal_ticket, session key}^service_secret  ... "enc_ticket"
 */
// 将一批票据分别封装为客户端可读的会话信息和服务端可读的票据。
bool cephx_build_service_ticket_reply(CephContext *cct,
                     CryptoKey& principal_secret,
                     vector<CephXSessionAuthInfo> ticket_info_vec,
                     bool should_encrypt_ticket,
                     CryptoKey& ticket_enc_key,
                     bufferlist& reply)
{
  __u8 service_ticket_reply_v = 1;
  using ceph::encode;
  // 先标记整批格式，再写入客户端应读取的票据数。
  encode(service_ticket_reply_v, reply);

  uint32_t num = ticket_info_vec.size();
  encode(num, reply);
  ldout(cct, 10) << "build_service_ticket_reply encoding " << num
	   << " tickets with secret " << principal_secret << dendl;

  // 按输入顺序追加各服务的两部分数据，失败时已写入的前缀仍在。
  for (auto ticket_iter = ticket_info_vec.begin(); 
       ticket_iter != ticket_info_vec.end();
       ++ticket_iter) {
    CephXSessionAuthInfo& info = *ticket_iter;
    // 服务编号供客户端定位缓存项，随后是单票格式版本。
    encode(info.service_id, reply);

    __u8 service_ticket_v = 1;
    encode(service_ticket_v, reply);

    // 客户端只需会话密钥和相对有效期即可安排续领。
    CephXServiceTicket msg_a;
    msg_a.session_key = info.session_key;
    msg_a.validity = info.validity;
    std::string error;
    // AUTH 票用实体长期密钥保护此段，普通服务票则用 AUTH 会话密钥。
    if (encode_encrypt(cct, msg_a, principal_secret, CEPHX_KEY_USAGE_TICKET_SESSION_KEY, reply, error)) {
      ldout(cct, -1) << "error encoding encrypted: " << error << dendl;
      return false;
    }

    bufferlist service_ticket_bl;
    CephXTicketBlob blob;
    // 另用目标服务的密钥封装身份、权限和同一会话密钥。
    if (!cephx_build_service_ticket_blob(cct, info, blob)) {
      return false;
    }
    // 将版本编号和票据密文一起编码，作为可选外层加密的输入。
    encode(blob, service_ticket_bl);

    ldout(cct, 30) << "service_ticket_blob is ";
    service_ticket_bl.hexdump(*_dout);
    *_dout << dendl;

    // 显式标出客户端是否还需要旧会话密钥。
    encode((__u8)should_encrypt_ticket, reply);
    // 沿用已验证的旧编号时，签票方可要求再包一层。
    if (should_encrypt_ticket) {
      // 用旧会话密钥保护整块新票，封装失败中止本批。
      if (encode_encrypt(cct, service_ticket_bl, ticket_enc_key, CEPHX_KEY_USAGE_TICKET_BLOB, reply, error)) {
	ldout(cct, -1) << "error encoding encrypted ticket: " << error << dendl;
        return false;
      }
    } else {
      // 无额外包裹时直接写块，内部票据仍由服务密钥保护。
      encode(service_ticket_bl, reply);
    }
  }
  return true;
}

/*
 * PRINCIPAL: verify our attempt to authenticate succeeded.  fill out
 * this ServiceTicket with the result.
 */
// 接收单张票，取回客户端会话信息并保存供转送的服务票据。
bool CephXTicketHandler::verify_service_ticket_reply(
  CryptoKey& secret,
  bufferlist::const_iterator& indata,
  const utime_t& now)
{
  using ceph::decode;
  try {
    __u8 service_ticket_v;
    // 消费单票格式版本，接下来先读客户端部分。
    decode(service_ticket_v, indata);

    CephXServiceTicket msg_a;
    std::string error;
    // 新密钥先保存在临时对象中，旧会话密钥可能还要用来解开新票。
    if (decode_decrypt(cct, msg_a, secret, CEPHX_KEY_USAGE_TICKET_SESSION_KEY, indata, error)) {
      ldout(cct, 0) << __func__ << " failed decode_decrypt, error is: " << error
		    << dendl;
      return false;
    }
  
    __u8 ticket_enc;
    // 读取服务票据是否另有一层旧密钥保护的标记。
    decode(ticket_enc, indata);

    bufferlist service_ticket_bl;
    // 标记非零时必须先去掉续票使用的外层密文。
    if (ticket_enc) {
      ldout(cct, 10) << __func__ << " got encrypted ticket" << dendl;
      std::string error;
      // 此处依赖缓存中的旧会话密钥，不能提前换成刚解出的新密钥。
      if (decode_decrypt(cct, service_ticket_bl, session_key, CEPHX_KEY_USAGE_TICKET_BLOB, indata, error)) {
	ldout(cct, 10) << __func__ << " decode_decrypt failed "
		       << "with " << error << dendl;
	return false;
      }
    } else {
      // 普通票据直接取出带长度的服务票据块。
      decode(service_ticket_bl, indata);
    }
    auto iter = service_ticket_bl.cbegin();
    // 只解析外层密钥编号和密文，票内身份由目标服务读取。
    decode(ticket, iter);
    ldout(cct, 10) << __func__ << " ticket.secret_id=" <<  ticket.secret_id
		   << dendl;

    ldout(cct, 10) << __func__ << " service "
		   << ceph_entity_type_name(service_id)
		   << " secret_id " << ticket.secret_id
		   << " session_key " << msg_a.session_key
		   << " validity=" << msg_a.validity << dendl;
    // 取出完整票据后才将会话密钥切换到新值。
    session_key = msg_a.session_key;
    // 有效时长为零时不改写已有到期和续期时间。
    if (!msg_a.validity.is_zero()) {
      // 用整批共享的本地接收时刻加相对时长得到绝对到期时间。
      expires = now;
      expires += msg_a.validity;
      // 从到期时刻减去有效期整秒部分的四分之一，得到提前续领的时点。
      renew_after = expires;
      renew_after -= ((double)msg_a.validity.sec() / 4);
      ldout(cct, 10) << __func__ << " ticket expires=" << expires
		     << " renew_after=" << renew_after << dendl;
    }

    // 标记已收到密钥，实际可用性还要结合到期时间判断。
    have_key_flag = true;
    return true;
  // 单票字段解码异常转换成失败，通知管理器停止接收本批。
  } catch (ceph::buffer::error& e) {
    ldout(cct, 1) << __func__ << " decode error: " << e.what() << dendl;
    return false;
  }
}

// 检查缓存密钥当前能否使用，并记住失效结果。
bool CephXTicketHandler::have_key()
{
  // 已被显式作废的项不能仅凭到期时间恢复可用。
  if (have_key_flag) {
    // 到达截止时刻即失效，下次收票才会重新置位。
    have_key_flag = ceph_clock_now() < expires;
  }

  return have_key_flag;
}

// 判断是否应申请新票，尚可使用的票也可能已经需要续领。
bool CephXTicketHandler::need_key() const
{
  // 已持有密钥时只有设置了到期时间才检查续期窗口。
  if (have_key_flag) {
    return (!expires.is_zero()) && (ceph_clock_now() >= renew_after);
  }

  // 未持有或已作废时直接要求取票。
  return true;
}

// 查询指定服务当前是否持有可用密钥。
bool CephXTicketManager::have_key(uint32_t service_id)
{
  auto iter = tickets_map.find(service_id);
  // 未建立缓存项视为没有密钥，不因查询而插入空项。
  if (iter == tickets_map.end())
    return false;
  // 交给单票检查到期时间，必要时清除可用标记。
  return iter->second.have_key();
}

// 查询指定服务是否缺票或已到续领时间。
bool CephXTicketManager::need_key(uint32_t service_id) const
{
  auto iter = tickets_map.find(service_id);
  // 从未接收过该服务的票时应发起首次申请。
  if (iter == tickets_map.end())
    return true;
  // 已建项的续期判断取决于本地保存的时间窗口。
  return iter->second.need_key();
}

// 独立维护服务的可用位和需求位，两位可以同时为真。
void CephXTicketManager::set_have_need_key(uint32_t service_id, uint32_t& have, uint32_t& need)
{
  auto iter = tickets_map.find(service_id);
  // 缺少缓存项时清除旧的可用位并登记取票需求。
  if (iter == tickets_map.end()) {
    have &= ~service_id;
    need |= service_id;
    ldout(cct, 10) << "set_have_need_key no handler for service "
		   << ceph_entity_type_name(service_id) << dendl;
    return;
  }

  //ldout(cct, 10) << "set_have_need_key service " << ceph_entity_type_name(service_id)
  //<< " (" << service_id << ")"
  //<< " need=" << iter->second.need_key() << " have=" << iter->second.have_key() << dendl;
  // 先按续期窗口设置或清除本服务的需求位。
  if (iter->second.need_key())
    need |= service_id;
  else
    need &= ~service_id;

  // 再检查到期时间并更新可用位，不回改本轮已算出的需求位。
  if (iter->second.have_key())
    have |= service_id;
  else
    have &= ~service_id;
}

// 作废指定服务的可用标记，保留旧票和会话密钥。
void CephXTicketManager::invalidate_ticket(uint32_t service_id)
{
  auto iter = tickets_map.find(service_id);
  // 不为尚未申请的服务创建记录。
  if (iter != tickets_map.end())
    iter->second.invalidate_ticket();
}

// 只清除各项的可用标记，取票需求由客户端下次检查目标服务时重算。
void CephXTicketManager::invalidate_all_tickets()
{
  ldout(cct, 10) << __func__ << dendl;
  // 逐项作废而不删除表项，已保存的处理器地址仍然有效。
  for ([[maybe_unused]] auto &[service_id, ticket] : tickets_map) {
    ticket.invalidate_ticket();
  }
}


/*
 * PRINCIPAL: verify our attempt to authenticate succeeded.  fill out
 * this ServiceTicket with the result.
 */
// 根据批次头逐张更新服务缓存，单项失败不会撤销之前已接收的票。
bool CephXTicketManager::verify_service_ticket_reply(CryptoKey& secret,
						     bufferlist::const_iterator& indata)
{
  __u8 service_ticket_reply_v;
  uint32_t num = 0;
  try {
    // 先读取批次版本和后续服务项数。
    decode(service_ticket_reply_v, indata);
    decode(num, indata);
  // 此处捕获异常只记日志，若计数仍为零就不会进入逐票校验。
  } catch (ceph::buffer::error& e) {
    ldout(cct, 10) << __func__ << " failed to decode ticket v or count: "
		   << e.what() << dendl;
  }
  ldout(cct, 10) << "verify_service_ticket_reply got " << num << " keys" << dendl;

  // tickets issued together share one issue time, so those with the same
  // validity come due, and are renewed, together
  // 以同一次读钟结果计算整批票据的续领时点。
  const utime_t now = ceph_clock_now();
  // 每项先读服务类型，再由对应处理器消费该项的其余字段。
  for (int i=0; i<(int)num; i++) {
    uint32_t type = 0;
    try {
      decode(type, indata);
    // 类型解码异常也只记日志，后续仍会尝试处理当前项。
    } catch (ceph::buffer::error& e) {
      ldout(cct, 10) << __func__ << " failed to decode ticket type: " << e.what()
		     << dendl;
    }
    ldout(cct, 10) << "got key for service_id " << ceph_entity_type_name(type) << dendl;
    // 复用同一服务的旧状态，首次接收时才新建项。
    CephXTicketHandler& handler = get_handler(type);
    // 任一单票校验失败就停止继续读取。
    if (!handler.verify_service_ticket_reply(secret, indata, now)) {
      return false;
    }
    // 将已接收项的服务编号用于后续凭据编码。
    handler.service_id = type;
  }

  return true;
}

/*
 * PRINCIPAL: build authorizer to access the service.
 *
 * ticket, {timestamp}^session_key
 */
// 用缓存票据为一次连接生成凭据，并保留验证回包所需的状态。
CephXAuthorizer *CephXTicketHandler::build_authorizer(uint64_t global_id) const
{
  // 新凭据在成功时交给调用方，失败时由本函数回收。
  CephXAuthorizer *a = new CephXAuthorizer(cct);
  // 复制本次会话密钥，后续续票不会改变这次握手所用的密钥。
  a->session_key = session_key;
  // 每份凭据独立生成随机数，稍后用来核对服务回包。
  cct->random()->get_bytes((char*)&a->nonce, sizeof(a->nonce));

  __u8 authorizer_v = 1; // see AUTH_MODE_* in Auth.h
  // 在票据前写入协议标记、全局编号和目标服务类型。
  encode(authorizer_v, a->bl);
  encode(global_id, a->bl);
  encode(service_id, a->bl);

  // 原样附上服务可解的票据。
  encode(ticket, a->bl);
  // 保留到票据为止的前缀，收到挑战后只需重写认证消息。
  a->base_bl = a->bl;

  CephXAuthorize msg;
  // 首次发送携带本次随机数，尚无服务端挑战应答。
  msg.nonce = a->nonce;

  std::string error;
  // 用票内对应的会话密钥保护认证消息。
  if (encode_encrypt(cct, msg, session_key, CEPHX_KEY_USAGE_AUTHORIZE, a->bl, error)) {
    ldout(cct, 0) << "failed to encrypt authorizer: " << error << dendl;
    // 加密失败时释放未完成的凭据并返回空指针。
    delete a;
    return 0;
  }
  return a;
}

/*
 * PRINCIPAL: build authorizer to access the service.
 *
 * ticket, {timestamp}^session_key
 */
// 根据目标服务选取缓存项，使用管理器当前的全局编号。
CephXAuthorizer *CephXTicketManager::build_authorizer(uint32_t service_id) const
{
  auto iter = tickets_map.find(service_id);
  // 缺少对应服务项时不能构造凭据。
  if (iter == tickets_map.end()) {
    ldout(cct, 0) << "no TicketHandler for service "
		  << ceph_entity_type_name(service_id) << dendl;
    return NULL;
  }

  const CephXTicketHandler& handler = iter->second;
  // 这里只按服务查表，不复查 have_key_flag 或期限，续领由客户端另行安排。
  return handler.build_authorizer(global_id);
}

// 按调用方声明的目标服务集合刷新可用位和需求位。
void CephXTicketManager::validate_tickets(uint32_t mask, uint32_t& have, uint32_t& need)
{
  uint32_t i;
  // 需求从空集合重算，可用集合仅更新本次检查的位。
  need = 0;
  // 从低位到高位枚举服务类型，每轮只处理一个置位的目标。
  for (i = 1; i<=mask; i<<=1) {
    if (mask & i) {
      // 由单个服务的缓存状态分别更新两组掩码。
      set_have_need_key(i, have, need);
    }
  }
  ldout(cct, 10) << "validate_tickets want " << mask << " have " << have
		 << " need " << need << dendl;
}

// 解开旧票供监视器核对编号，编号匹配由调用者判断。
bool cephx_decode_ticket(CephContext *cct, KeyStore *keys,
			 uint32_t service_id,
			 const CephXTicketBlob& ticket_blob,
			 CephXServiceTicketInfo& ticket_info)
{
  uint64_t secret_id = ticket_blob.secret_id;
  CryptoKey service_secret;

  // 没有票据密文时无需查找密钥。
  if (!ticket_blob.blob.length()) {
    return false;
  }

  // 无符号编号取最大值时按约定使用实体通用密钥。
  if (secret_id == (uint64_t)-1) {
    // 旧票解码路径以本地配置的实体名取通用密钥。
    if (!keys->get_secret(cct->_conf->name, service_secret)) {
      ldout(cct, 0) << "ceph_decode_ticket could not get general service secret for service_id="
	      << ceph_entity_type_name(service_id) << " secret_id=" << secret_id << dendl;
      return false;
    }
  } else {
    // 常规票必须找到签发时对应的服务和密钥版本。
    if (!keys->get_service_secret(service_id, secret_id, service_secret)) {
      ldout(cct, 0) << "ceph_decode_ticket could not get service secret for service_id=" 
	      << ceph_entity_type_name(service_id) << " secret_id=" << secret_id << dendl;
      return false;
    }
  }

  std::string error;
  // 解出旧票中的身份和会话密钥，供编号回收与新票封装使用。
  decode_decrypt_enc_bl(cct, ticket_info, service_secret, CEPHX_KEY_USAGE_TICKET_INFO, ticket_blob.blob, error);
  // 解密或格式标记校验失败时不能使用输出。
  if (!error.empty()) {
    ldout(cct, 0) << "ceph_decode_ticket could not decrypt ticket info. error:" 
	<< error << dendl;
    return false;
  }

  return true;
}

/*
 * SERVICE: verify authorizer and generate reply authorizer
 *
 * {timestamp + 1}^session_key
 */
// 验证服务连接凭据，按握手阶段生成挑战或最终应答。
bool cephx_verify_authorizer(CephContext *cct, const KeyStore& keys,
			     bufferlist::const_iterator& indata,
			     size_t connection_secret_required_len,
			     CephXServiceTicketInfo& ticket_info,
			     std::unique_ptr<AuthAuthorizerChallenge> *challenge,
			     std::string *connection_secret,
			     bufferlist *reply_bl)
{
  __u8 authorizer_v;
  uint32_t service_id;
  uint64_t global_id;
  CryptoKey service_secret;
  // ticket blob
  CephXTicketBlob ticket;

  try {
    // 先读外层声明的编号、服务类型及票据，随后才读取加密认证消息。
    decode(authorizer_v, indata);
    decode(global_id, indata);
    decode(service_id, indata);
    decode(ticket, indata);
  // 凭据头或票据被截断时无法选择服务密钥。
  } catch (ceph::buffer::end_of_buffer &e) {
    // Unable to decode!
    return false;
  }

  ldout(cct, 10) << __func__ << ": decoded service "
	   << ceph_entity_type_name(service_id)
	   << " secret_id=" << ticket.secret_id << dendl;

  // 特殊编号表示签票方指定了通用密钥。
  if (ticket.secret_id == (uint64_t)-1) {
    EntityName name;
    // 此路径用目标服务类型构造查钥名称。
    name.set_type(service_id);
    ldout(cct, 20) << __func__ << ": looking up secret for " << ceph_entity_type_name(service_id) << dendl;
    // 缺少通用密钥时无法继续验票。
    if (!keys.get_secret(name, service_secret)) {
      ldout(cct, 0) << "verify_authorizer could not get general service secret for service "
	      << ceph_entity_type_name(service_id) << " secret_id=" << ticket.secret_id << dendl;
      return false;
    }
  } else {
    ldout(cct, 20) << __func__ << ": looking up service secret for " << ceph_entity_type_name(service_id) << dendl;
    // KeyServer 按服务查表，守护进程的 RotatingKeyRing 只接受自身服务类型，再按版本取钥。
    if (!keys.get_service_secret(service_id, ticket.secret_id, service_secret)) {
      ldout(cct, 0) << "verify_authorizer could not get service secret for service "
	      << ceph_entity_type_name(service_id) << " secret_id=" << ticket.secret_id << dendl;
      if (cct->_conf->auth_debug && ticket.secret_id == 0)
	ceph_abort_msg("got secret_id=0");
      return false;
    }
  }
  ldout(cct, 30) << __func__ << ": got secret " << service_secret << dendl;

  std::string error;
  // 查得的密钥内容也必须有效。
  if (service_secret.empty())
    error = "invalid key";  // Bad key?
  else
    // 先恢复服务端票据内容，取得后续消息所需的会话密钥。
    decode_decrypt_enc_bl(cct, ticket_info, service_secret, CEPHX_KEY_USAGE_TICKET_INFO, ticket.blob, error);
  // 票据无法解开时不继续读取客户端认证消息。
  if (!error.empty()) {
    ldout(cct, 0) << __func__ << ": could not decrypt ticket info: " << error << dendl;
    return false;
  }

  // 凭据外层声明的全局编号必须与票内签发值一致。
  if (ticket_info.ticket.global_id != global_id) {
    ldout(cct, 0) << __func__ << ": global_id mismatch: declared id=" << global_id
	    << " ticket_id=" << ticket_info.ticket.global_id << dendl;
    return false;
  }

  // AuthTicket::encode writes a constant uid; a different one means tampering.
  // 核对票据编码约定的固定用户编号。
  if (ticket_info.ticket.auid != CEPH_AUTH_UID_DEFAULT) {
    ldout(cct, 0) << "verify_authorizer bad auid in ticket for "
                  << ticket_info.ticket.name << ", rejecting" << dendl;
    return false;
  }

  // the monitor never sets allow_all in a service ticket.
  // 服务票应携带具体权限，拒绝直接声明全权的票据。
  if (ticket_info.ticket.caps.allow_all) {
    ldout(cct, 0) << "verify_authorizer allow_all set in ticket for "
                  << ticket_info.ticket.name << ", rejecting" << dendl;
    return false;
  }

  // Ticket and session-key creation are stamped in adjacent statements at
  // issuance. Allow five minutes either way for a clock step or scheduling
  // delay, without depending on the verifier's clock or its configured TTL.
  // 取票内起止时间和会话密钥创建时间做内部一致性检查。
  const utime_t created = ticket_info.ticket.created;
  const utime_t expires = ticket_info.ticket.expires;
  const utime_t session_created = ticket_info.session_key.get_created();
  // 两个创建时刻允许相差三百秒。
  const utime_t slop(300, 0);
  // 同时检查纳秒分量、时间先后与创建偏差，此处没有用本机当前时间判断过期。
  if (static_cast<uint32_t>(created.nsec()) > 1000000000u ||
      static_cast<uint32_t>(expires.nsec()) > 1000000000u ||
      static_cast<uint32_t>(session_created.nsec()) > 1000000000u ||
      expires < created ||
      (created < session_created ? session_created - created > slop
                                 : created - session_created > slop)) {
    ldout(cct, 0) << "verify_authorizer bad ticket timestamps for "
                  << ticket_info.ticket.name << ", rejecting" << dendl;
    return false;
  }

  // Non-empty caps.caps must contain exactly one encoded string.
  // 空权限块无需解码，非空时检查其编码边界。
  if (ticket_info.ticket.caps.caps.length()) {
    auto p = ticket_info.ticket.caps.caps.cbegin();
    std::string str;
    try {
      // 这里只验证能读出字符串，具体授权规则留给服务解析。
      decode(str, p);
    } catch (const ceph::buffer::error&) {
      ldout(cct, 0) << "verify_authorizer undecodable caps in ticket for "
                    << ticket_info.ticket.name << ", rejecting" << dendl;
      return false;
    }
    // 字符串后若仍有字节，说明权限块不符合单字符串约定。
    if (!p.end()) {
      ldout(cct, 0)
          << "verify_authorizer trailing bytes after caps in ticket for "
          << ticket_info.ticket.name << ", rejecting" << dendl;
      return false;
    }
  }

  ldout(cct, 10) << __func__ << ": global_id=" << global_id << dendl;
  ldout(cct, 30) << __func__ << ": session key=" << ticket_info.session_key << dendl;

  // CephXAuthorize
  CephXAuthorize auth_msg;
  // 缺少会话密钥时不能校验票据之后的认证消息。
  if (ticket_info.session_key.empty()) {
    error = "session key is invalid";
  // 按授权请求用途解密客户端随机数和可选的挑战应答。
  } else if (!decode_decrypt(cct, auth_msg, ticket_info.session_key, CEPHX_KEY_USAGE_AUTHORIZE, indata, error)) {
    error = "";
  }
  // 消息解密失败则停止，不发出下一轮挑战。
  if (!error.empty()) {
    ldout(cct, 0) << __func__ << ": could not decrypt authorize request: " << error << dendl;
    return false;
  }

  // 传入挑战状态槽才启用额外往返，空指针表示调用方跳过该阶段。
  if (challenge) {
    // 取回本连接上一轮保存的挑战，首次调用时槽内可为空。
    auto *c = static_cast<CephXAuthorizeChallenge*>(challenge->get());
    // 请求未带应答或本地没有挑战时，生成一份新挑战。
    if (!auth_msg.have_challenge || !c) {
      c = new CephXAuthorizeChallenge;
      // 在封装回包前就把挑战交给调用方持有，后续封装失败也不会在这里撤销。
      challenge->reset(c);
      // 将本次服务端随机数留在连接状态内。
      cct->random()->get_bytes((char*)&c->server_challenge, sizeof(c->server_challenge));
      ldout(cct,10) << __func__ << ": adding server_challenge " << c->server_challenge
		    << dendl;

      // 用会话密钥封装挑战，交给调用方作为中间回包发送。
      encode_encrypt_enc_bl(cct, *c, ticket_info.session_key, CEPHX_KEY_USAGE_AUTHORIZE_CHALLENGE, *reply_bl, error);
      // 封装出错时没有可用的挑战回包。
      if (!error.empty()) {
	ldout(cct, 0) << __func__ << ": encode_encrypt error: " << error << dendl;
	return false;
      }
      // 正常发出挑战也返回假，调用方结合挑战状态决定是否继续握手。
      return false;
    }
    ldout(cct, 10) << __func__ << ": got server_challenge+1 "
		   << auth_msg.server_challenge_plus_one
		   << " expecting " << c->server_challenge + 1 << dendl;
    // 应答必须等于本连接保存的服务端随机数加一。
    if (c->server_challenge + 1 != auth_msg.server_challenge_plus_one) {
      return false;
    }
  }

  /*
   * Reply authorizer:
   *  {timestamp + 1}^session_key
   */
  CephXAuthorizeReply reply;
  // reply.trans_id = auth_msg.trans_id;
  // 最终回包把客户端随机数加一，供发起方核对请求与响应。
  reply.nonce_plus_one = auth_msg.nonce + 1;
  // 调用方提供输出位置时才准备连接秘密。
  if (connection_secret) {
    // generate a connection secret
    // 按协商的字节数调整输出长度。
    connection_secret->resize(connection_secret_required_len);
    // 长度非零时，Crimson 用随机设备播种的引擎填充，经典路径从 CephContext 取随机字节。
    if (connection_secret_required_len) {
#ifdef WITH_CRIMSON
      std::random_device rd;
      std::generate_n(connection_secret->data(),
		      connection_secret_required_len,
		      std::default_random_engine{rd()});
#else
      cct->random()->get_bytes(connection_secret->data(),
			       connection_secret_required_len);
#endif
    }
    // 本地交付与发给对端的连接秘密使用相同内容。
    reply.connection_secret = *connection_secret;
  }
  // 用票内会话密钥加密最终回包，失败时不能宣布验证完成。
  if (encode_encrypt(cct, reply, ticket_info.session_key, CEPHX_KEY_USAGE_AUTHORIZE_REPLY, *reply_bl, error)) {
    ldout(cct, 10) << "verify_authorizer: encode_encrypt error: " << error << dendl;
    return false;
  }

  ldout(cct, 10) << "verify_authorizer ok nonce " << hex << auth_msg.nonce << dec
	   << " reply_bl.length()=" << reply_bl->length() <<  dendl;
  // 返回真表示协议校验和回包生成完成，服务权限还需上层处理。
  return true;
}

// 客户端用本次握手留下的密钥和随机数验证服务端最终回包。
bool CephXAuthorizer::verify_reply(bufferlist::const_iterator& indata,
				   std::string *connection_secret)
{
  CephXAuthorizeReply reply;

  std::string error;
  // 只接受按授权回复用途解开的消息。
  if (decode_decrypt(cct, reply, session_key, CEPHX_KEY_USAGE_AUTHORIZE_REPLY, indata, error)) {
      ldout(cct, 0) << "verify_reply couldn't decrypt with error: " << error << dendl;
      return false;
  }

  // 期望值来自发起请求时保存的随机数。
  uint64_t expect = nonce + 1;
  // 回包与当前请求不匹配时不交付连接秘密。
  if (expect != reply.nonce_plus_one) {
    ldout(cct, 0) << "verify_authorizer_reply bad nonce got " << reply.nonce_plus_one << " expected " << expect
	    << " sent " << nonce << dendl;
    return false;
  }

  // 仅在调用方需要且回包确实携带时才覆盖输出。
  if (connection_secret &&
      reply.connection_secret.size()) {
    *connection_secret = reply.connection_secret;
  }
  return true;
}

// 收到服务挑战后重建同一连接的认证消息。
bool CephXAuthorizer::add_challenge(CephContext *cct,
				    const bufferlist& challenge)
{
  // 恢复原始票据前缀，避免把新应答接在旧认证消息之后。
  bl = base_bl;

  CephXAuthorize msg;
  // 保留客户端最初的随机数，最终回包仍须与它对应。
  msg.nonce = nonce;

  auto p = challenge.begin();
  // 有挑战内容才添加应答字段，空输入仍会重新封装消息。
  if (!p.end()) {
    std::string error;
    CephXAuthorizeChallenge ch{};
    // 用本次会话密钥解出服务端保存的挑战值。
    decode_decrypt_enc_bl(cct, ch, session_key, CEPHX_KEY_USAGE_AUTHORIZE_CHALLENGE, challenge, error);
    // 无法解开挑战时缓冲区仅恢复了前缀，尚无完整凭据。
    if (!error.empty()) {
      ldout(cct, 0) << "failed to decrypt challenge (" << challenge.length() << " bytes): "
		    << error << dendl;
      return false;
    }
    // 置位表示携带挑战应答，并按协议返回服务端随机数加一。
    msg.have_challenge = true;
    msg.server_challenge_plus_one = ch.server_challenge + 1;
  }

  std::string error;
  // 重新加密认证消息，成功后缓冲区才包含可发送的完整凭据。
  if (encode_encrypt(cct, msg, session_key, CEPHX_KEY_USAGE_AUTHORIZE, bl, error)) {
    ldout(cct, 0) << __func__ << " failed to encrypt authorizer: " << error << dendl;
    return false;
  }
  return true;
}
