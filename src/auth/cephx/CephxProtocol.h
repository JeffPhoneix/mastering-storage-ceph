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

#ifndef CEPH_CEPHXPROTOCOL_H
#define CEPH_CEPHXPROTOCOL_H

/*
  Ceph X protocol

  See doc/dev/cephx.rst

*/

/* authenticate requests */
// 用实体长期密钥应答监视器挑战，申请 AUTH 会话。
#define CEPHX_GET_AUTH_SESSION_KEY      0x0100
// 已有 AUTH 凭据时按服务位补领票据。
#define CEPHX_GET_PRINCIPAL_SESSION_KEY 0x0200
// 守护进程领取所属服务的轮换密钥。
#define CEPHX_GET_ROTATING_KEY          0x0400

// 请求类型占用的位域，具体分派使用上面的完整操作码。
#define CEPHX_REQUEST_TYPE_MASK            0x0F00
// 编解码辅助函数以非零值报告加解密或解析失败。
#define CEPHX_CRYPT_ERR			1


/* Principal <-> AuthMonitor */
/* The session's connection secret: encrypted with AUTH ticket session key */
// 区分监视器连接秘密与其他用 AUTH 会话密钥保护的内容。
#define CEPHX_KEY_USAGE_AUTH_CONNECTION_SECRET  0x03
/* The ticket's CephXServiceTicket containing the session key: uses principal's key for the AUTH ticket otherwise the AUTH ticket session key for the service tickets */
// 标识客户端可解的会话密钥和有效时长。
#define CEPHX_KEY_USAGE_TICKET_SESSION_KEY         0x04
/* The ticket's CephXTicketBlob: uses old AUTH session key (if presented) */
// 标识用旧会话密钥额外包裹的新票据块。
#define CEPHX_KEY_USAGE_TICKET_BLOB                0x05

/* Principal <-> Service */
/* Client Authorization Request: using the ticket session key */
// 区分客户端提交的授权消息。
#define CEPHX_KEY_USAGE_AUTHORIZE             0x10
/* Service's Challenge: using the ticket session key */
// 标识服务端要求追加应答的挑战。
#define CEPHX_KEY_USAGE_AUTHORIZE_CHALLENGE   0x11
/* Service's final reply: using the ticket session key */
// 标识包含客户端随机数应答的最终回复。
#define CEPHX_KEY_USAGE_AUTHORIZE_REPLY       0x12

/* Service Daemon <-> AuthMonitor */
/* Rotating Secret Fetch by Services: service daemon's principal key */
// 标识发给守护进程的多代服务密钥包。
#define CEPHX_KEY_USAGE_ROTATING_SECRET       0x20
/* CephXServiceTicketInfo: rotating service key */
// 标识由服务密钥保护的票内身份和会话信息。
#define CEPHX_KEY_USAGE_TICKET_INFO           0x30

#include "auth/Auth.h"
#include <errno.h>
#include <sstream>

#include "include/common_fwd.h"
/*
 * Authentication
 */

// initial server -> client challenge
// 监视器认证的首包只承载挑战，尚无普通响应头。
struct CephXServerChallenge {
  // 监视器发起本轮认证时生成的非零随机数。
  uint64_t server_challenge;

  // 在挑战值前写入首包格式版本。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(server_challenge, bl);
  }
  // 客户端按首包布局取出下一轮应答所需的挑战。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(server_challenge, bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("server_challenge", server_challenge);
  }
  static std::list<CephXServerChallenge> generate_test_instances() {
    std::list<CephXServerChallenge> ls;
    ls.emplace_back();
    ls.back().server_challenge = 1;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXServerChallenge)


// request/reply headers, for subsequent exchanges.

// 后续请求用公共头选择监视器的处理分支。
struct CephXRequestHeader {
  // 十六位操作码决定紧随其后的请求体类型。
  __u16 request_type;

  // 只写操作码，具体请求体由客户端另行追加。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    encode(request_type, bl);
  }
  // 读完操作码后保留迭代器位置供分支读取负载。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    decode(request_type, bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("request_type", request_type);
  }
  static std::list<CephXRequestHeader> generate_test_instances() {
    std::list<CephXRequestHeader> ls;
    ls.emplace_back();
    ls.back().request_type = 1;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXRequestHeader)

// 后续响应回显操作码并携带协议内状态。
struct CephXResponseHeader {
  // 客户端据此选择 AUTH、服务票或轮换密钥解析分支。
  uint16_t request_type;
  // 客户端解码此字段，但 handle_response 依据外层返回值判断请求是否失败。
  int32_t status;

  // 将请求类型放在状态之前，后面可继续追加票据。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    encode(request_type, bl);
    encode(status, bl);
  }
  // 读取两个固定字段后，迭代器指向对应响应体。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    decode(request_type, bl);
    decode(status, bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("request_type", request_type);
    f->dump_int("status", status);
  }
  static std::list<CephXResponseHeader> generate_test_instances() {
    std::list<CephXResponseHeader> ls;
    ls.emplace_back();
    ls.back().request_type = 1;
    ls.back().status = 0;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXResponseHeader)

// 客户端缓存和转送的服务票据外层结构。
struct CephXTicketBlob {
  // 指明服务密钥版本，编号各位均为一时使用通用密钥。
  uint64_t secret_id;
  // 由服务密钥保护的票据内容，空块可表示此次没有旧票。
  ceph::buffer::list blob;

  // 默认编号为零，实际签票时由签发方填入密钥编号。
  CephXTicketBlob() : secret_id(0) {}

  // 先编码格式和密钥版本，再附上带长度的密文。
  void encode(ceph::buffer::list& bl) const {
     using ceph::encode;
     __u8 struct_v = 1;
     encode(struct_v, bl);
     encode(secret_id, bl);
     encode(blob, bl);
  }

  // 解析选钥所需的外层字段，密文留给目标服务解开。
  void decode(ceph::buffer::list::const_iterator& bl) {
     using ceph::decode;
     __u8 struct_v;
     decode(struct_v, bl);
     decode(secret_id, bl);
     decode(blob, bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("secret_id", secret_id);
    f->dump_unsigned("blob_len", blob.length());
  }

  static std::list<CephXTicketBlob> generate_test_instances() {
    std::list<CephXTicketBlob> ls;
    ls.emplace_back();
    ls.back().secret_id = 123;
    ls.back().blob.append(std::string_view("this is a blob"));
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXTicketBlob)

// client -> server response to challenge
// 客户端用此消息应答监视器挑战并申请 AUTH 票。
struct CephXAuthenticate {
  // 本轮客户端产生的随机数，供监视器复算。
  uint64_t client_challenge;
  // 双方随机数与实体长期密钥算出的应答值。
  uint64_t key;
  // 重连或续期时提交的原 AUTH 票，首次申请可为空。
  CephXTicketBlob old_ticket;
  // 希望同时领取的服务位集合，零表示不请求扩展部分。
  uint32_t other_keys = 0;  // replaces CephXServiceTicketRequest

  // 解码方从协议版本推导此兼容标记，请求中不另占字段。
  bool old_ticket_may_be_omitted;

  // 发送第三版请求，承诺在重连和续领时提供旧票。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 3;
    encode(struct_v, bl);
    // 先发送复算所需的客户端随机数和应答值，再附旧票与服务位。
    encode(client_challenge, bl);
    encode(key, bl);
    encode(old_ticket, bl);
    encode(other_keys, bl);
  }
  // 按版本恢复取票需求，并推导旧客户端的重连行为。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    // 前三项在支持合并取票前就已存在。
    decode(client_challenge, bl);
    decode(key, bl);
    decode(old_ticket, bl);
    // 第二版起才带额外服务掩码，首版新对象保持默认零值。
    if (struct_v >= 2) {
      decode(other_keys, bl);
    }

    // v2 and v3 encodings are the same, but:
    // - some clients that send v1 or v2 don't populate old_ticket
    //   on reconnects (but do on renewals)
    // - any client that sends v3 or later is expected to populate
    //   old_ticket both on reconnects and renewals
    // 旧格式只表明可能省略旧票，是否允许还取决于服务端策略。
    old_ticket_may_be_omitted = struct_v < 3;
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("client_challenge", client_challenge);
    f->dump_unsigned("key", key);
    f->open_object_section("old_ticket");
    old_ticket.dump(f);
    f->close_section();
    f->dump_unsigned("other_keys", other_keys);
  }
  static std::list<CephXAuthenticate> generate_test_instances() {
    std::list<CephXAuthenticate> ls;
    ls.emplace_back();
    ls.back().client_challenge = 0;
    ls.back().key = 0;
    ls.emplace_back();
    ls.back().client_challenge = 1;
    ls.back().key = 2;
    ls.back().old_ticket.secret_id = 3;
    ls.back().old_ticket.blob.append(std::string_view("this is a blob"));
    ls.back().other_keys = 4;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXAuthenticate)

// 两端计算认证应答时使用的共同输入布局。
struct CephXChallengeBlob {
  // 服务端挑战在前，客户端随机数在后，双方必须保持相同次序。
  uint64_t server_challenge, client_challenge;
  
  // 连续编码两个随机数，作为加密或摘要计算的输入。
  void encode(ceph::buffer::list& bl) const {
     using ceph::encode;
    encode(server_challenge, bl);
    encode(client_challenge, bl);
  }
  // 按相同顺序还原两端的挑战值。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    decode(server_challenge, bl);
    decode(client_challenge, bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("server_challenge", server_challenge);
    f->dump_unsigned("client_challenge", client_challenge);
  }
  static std::list<CephXChallengeBlob> generate_test_instances() {
    std::list<CephXChallengeBlob> ls;
    ls.emplace_back();
    ls.back().server_challenge = 123;
    ls.back().client_challenge = 456;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXChallengeBlob)

// 用共享实体密钥计算挑战应答，错误串非空时不可使用输出值。
void cephx_calc_client_server_challenge(CephContext *cct, 
					CryptoKey& secret, uint64_t server_challenge, uint64_t client_challenge,
					uint64_t *key, std::string &error);


/*
 * getting service tickets
 */
// 签发端为构造客户端部分与服务端票据汇集的材料。
struct CephXSessionAuthInfo {
  // 目标服务类型，对应取票掩码中的一个位。
  uint32_t service_id;
  // 客户端转交给服务端的签票密钥版本。
  uint64_t secret_id;
  // 记录实体、全局编号、绝对期限及服务权限。
  AuthTicket ticket; /* TODO encapsulate in CephXServiceTicketInfo member */
  // 同一会话密钥分别封装给客户端和目标服务。
  CryptoKey session_key; /* ditto */
  // 只在签发侧用来封装服务票据，不随票据明文交付。
  CryptoKey service_secret;
  // 发给客户端的相对有效时长，以秒和纳秒表示。
  utime_t validity;

  void print(std::ostream& os) const;
};


// 将服务端部分封成带密钥编号的票据，失败返回假。
extern bool cephx_build_service_ticket_blob(CephContext *cct, const CephXSessionAuthInfo& ticket_info, CephXTicketBlob& blob);

// 声明按掩码构造请求的接口，客户端实际直接编码下方请求结构。
extern void cephx_build_service_ticket_request(CephContext *cct, 
					       uint32_t keys,
					       ceph::buffer::list& request);

// 逐项生成两部分响应，只有启用额外包裹时才使用旧票密钥参数。
extern bool cephx_build_service_ticket_reply(CephContext *cct,
					     CryptoKey& principal_secret,
					     std::vector<CephXSessionAuthInfo> ticket_info,
                                             bool should_encrypt_ticket,
                                             CryptoKey& ticket_enc_key,
					     ceph::buffer::list& reply);

// 客户端单独补票时追加在 AUTH 凭据之后的请求体。
struct CephXServiceTicketRequest {
  // 每个置位的服务类型代表一项需求，服务端跳过 AUTH 位。
  uint32_t keys;

  // 在掩码前附带请求体版本。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(keys, bl);
  }
  // 从已消费凭据的迭代器位置读取版本和服务集合。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(keys, bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("keys", keys);
  }

  static std::list<CephXServiceTicketRequest> generate_test_instances() {
    std::list<CephXServiceTicketRequest> ls;
    ls.emplace_back();
    ls.back().keys = 123;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXServiceTicketRequest)


/*
 * Authorize
 */

// 服务端完成凭据验证后发给客户端的加密回复。
struct CephXAuthorizeReply {
  // 客户端最初提交的随机数加一，供客户端核对。
  uint64_t nonce_plus_one;
  // 连接层按需协商的秘密字节，空值时省略该字段。
  std::string connection_secret;
  // 根据是否携带连接秘密选择兼容的回复格式。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    // 非空时升到第二版，首版只带随机数应答。
    if (connection_secret.size()) {
      struct_v = 2;
    }
    encode(struct_v, bl);
    encode(nonce_plus_one, bl);
    // 只有扩展格式才在固定字段后追加秘密字节。
    if (struct_v >= 2) {
      struct_v = 2;
      encode(connection_secret, bl);
    }
  }
  // 先读两版共有的随机数应答，再按版本读取可选内容。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(nonce_plus_one, bl);
    // 首版没有连接秘密字段，无需继续消费输入。
    if (struct_v >= 2) {
      decode(connection_secret, bl);
    }
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("nonce_plus_one", nonce_plus_one);
    f->dump_string("connection_secret", connection_secret);
  }
  static std::list<CephXAuthorizeReply> generate_test_instances() {
    std::list<CephXAuthorizeReply> ls;
    ls.emplace_back();
    ls.back().nonce_plus_one = 0;
    ls.emplace_back();
    ls.back().nonce_plus_one = 123;
    ls.back().connection_secret = "secret";
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXAuthorizeReply)


// 服务连接持有凭据直到核对回复，单独补票时只需把 AUTH 凭据编码移入请求。
struct CephXAuthorizer : public AuthAuthorizer {
private:
  // 借用当前进程上下文，供最终回包解密使用。
  CephContext *cct;
public:
  // 本次请求的随机数，追加挑战时保持原值。
  uint64_t nonce;
  // 截止到票据的编码前缀，重建认证消息时从这里开始。
  ceph::buffer::list base_bl;

  // 标明凭据使用 CephX，发送前由票据处理器填入随机数。
  explicit CephXAuthorizer(CephContext *cct_)
    : AuthAuthorizer(CEPH_AUTH_CEPHX), cct(cct_), nonce(0) {}

  // 此处仅声明构造接口，实际组包由单票处理器完成。
  bool build_authorizer();
  // 校验服务端应答，成功后按需输出连接秘密。
  bool verify_reply(ceph::buffer::list::const_iterator& reply,
		    std::string *connection_secret) override;
  // 用本次会话密钥接收挑战并重建待发凭据。
  bool add_challenge(CephContext *cct, const ceph::buffer::list& challenge) override;
};



/*
 * TicketHandler
 */
// 每个服务独立维护票据、会话密钥和本地续期状态。
struct CephXTicketHandler {
  // 组装凭据时写入的目标服务类型。
  uint32_t service_id;
  // 用于连接认证，续领 AUTH 票时还可解开新票的外层。
  CryptoKey session_key;
  // 保留服务可解的密文，以便客户端原样转交。
  CephXTicketBlob ticket;        // opaque to us
  // 本地绝对续领时点和截止时点，前者通常早于后者。
  utime_t renew_after, expires;
  // 记录是否已收票且尚未标为失效，查询可用性时再检查时间。
  bool have_key_flag;

  // 首次建项只绑定服务和上下文，尚无可用密钥。
  CephXTicketHandler(CephContext *cct_, uint32_t service_id_)
    : service_id(service_id_), have_key_flag(false), cct(cct_) { }

  // to build our ServiceTicket
  // 以整批共享的接收时刻计算期限，按需使用现有密钥解开新票。
  bool verify_service_ticket_reply(CryptoKey& principal_secret,
				 ceph::buffer::list::const_iterator& indata,
				 const utime_t& now);
  // to access the service
  // 为指定全局编号生成独立凭据，成功后归调用方所有。
  CephXAuthorizer *build_authorizer(uint64_t global_id) const;

  // 核对当前时刻并清除过期项的可用标记。
  bool have_key();
  // 判断是否已需取票，进入续期窗口时旧票仍可能有效。
  bool need_key() const;

  // 只清可用标记，保留重连要提交的旧票及解包密钥。
  void invalidate_ticket() {
    have_key_flag = false;
  }
private:
  // 供单票解密与生成连接随机数使用的上下文。
  CephContext *cct;
};

// 汇总同一客户端在各服务上的票据状态。
struct CephXTicketManager {
  // 以单个服务类型编号作为键，每个类型对应一个处理器。
  typedef std::map<uint32_t, CephXTicketHandler> tickets_map_t;
  // 按需建项，作废时保留原项供续领使用。
  tickets_map_t tickets_map;
  // 写入服务连接凭据的编号，由客户端与监视器协商后同步。
  uint64_t global_id;

  // 初始编号为零，后续由认证处理器更新。
  explicit CephXTicketManager(CephContext *cct_) : global_id(0), cct(cct_) {}

  // 从同一响应中依次接收多个服务的票据。
  bool verify_service_ticket_reply(CryptoKey& principal_secret,
				 ceph::buffer::list::const_iterator& indata);

  // 取得稳定的表内引用，缺项时构造尚未持票的处理器。
  CephXTicketHandler& get_handler(uint32_t type) {
    tickets_map_t::iterator i = tickets_map.find(type);
    // 已有项必须复用，以保留解开续票所需的旧密钥。
    if (i != tickets_map.end())
      return i->second;
    // 首次接触该服务时用管理器上下文初始化空项。
    CephXTicketHandler newTicketHandler(cct, type);
    // 将新项存入表中，返回值指向表内对象。
    std::pair < tickets_map_t::iterator, bool > res =
	tickets_map.insert(std::make_pair(type, newTicketHandler));
    // 前面已确认缺项，预期本次插入确实创建了记录。
    ceph_assert(res.second);
    return res.first->second;
  }
  // 使用当前全局编号和指定服务的已有缓存构造凭据。
  CephXAuthorizer *build_authorizer(uint32_t service_id) const;
  // 检查目标服务是否仍持有可用票。
  bool have_key(uint32_t service_id);
  // 无对应项或需要续期时报告取票需求。
  bool need_key(uint32_t service_id) const;
  // 只改写一个服务对应的可用位和需求位。
  void set_have_need_key(uint32_t service_id, uint32_t& have, uint32_t& need);
  // 按目标集合重算需求，并更新集合中各项的可用性。
  void validate_tickets(uint32_t mask, uint32_t& have, uint32_t& need);
  // 撤销单个服务的可用标记，缺项时无需建项。
  void invalidate_ticket(uint32_t service_id);
  // 批量作废缓存项而不销毁票据表。
  void invalidate_all_tickets();

private:
  // 创建各服务处理器时传递的进程上下文。
  CephContext *cct;
};


/* A */
// 每张票据中供客户端解开的部分。
struct CephXServiceTicket {
  // 客户端凭此密钥向目标服务证明持有会话。
  CryptoKey session_key;
  // 相对有效时长，客户端据此计算本地到期时间。
  utime_t validity;

  // 按版本、会话密钥、有效时长的顺序生成客户端明文。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(session_key, bl);
    encode(validity, bl);
  }
  // 解密后恢复新密钥及其时长，旧密钥的替换由单票处理器决定。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(session_key, bl);
    decode(validity, bl);
  }
  void dump(ceph::Formatter *f) const {
    session_key.dump(f);
    validity.dump(f);
  }
  static std::list<CephXServiceTicket> generate_test_instances() {
    std::list<CephXServiceTicket> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().session_key.set_secret(
      CEPH_CRYPTO_AES, bufferptr("1234567890123456", 16), utime_t(123, 456));
    ls.back().validity = utime_t(123, 456);
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXServiceTicket)

/* B */
// 由服务密钥保护的票据内部结构，客户端仅转送其密文。
struct CephXServiceTicketInfo {
  // 由签发方绑定的身份、期限和授权信息。
  AuthTicket ticket;
  // 与客户端所得密钥配对，用来解开随票发来的认证消息。
  CryptoKey session_key;

  // 将票据与会话密钥一起编码，交给服务密钥封装。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(ticket, bl);
    encode(session_key, bl);
  }
  // 服务端解密后依次还原授权信息和会话密钥。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(ticket, bl);
    decode(session_key, bl);
  }
  void dump(ceph::Formatter *f) const {
    ticket.dump(f);
    session_key.dump(f);
  }
  static std::list<CephXServiceTicketInfo> generate_test_instances() {
    std::list<CephXServiceTicketInfo> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().ticket.global_id = 1234;
    ls.back().ticket.init_timestamps(utime_t(123, 456), utime_t(123, 456));
    ls.back().session_key.set_secret(
      CEPH_CRYPTO_AES, bufferptr("1234567890123456", 16), utime_t(123, 456));
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXServiceTicketInfo)

// 服务连接握手的追加挑战，与监视器首包挑战分开保存。
struct CephXAuthorizeChallenge : public AuthAuthorizerChallenge {
  // 由服务端为当前连接生成，客户端须返回该值加一。
  uint64_t server_challenge = 0;
  // 在加密前把挑战格式版本和随机数编码到同一块。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(server_challenge, bl);
  }
  // 客户端解密后提取应答所需的服务端随机数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(server_challenge, bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("server_challenge", server_challenge);
  }
  static std::list<CephXAuthorizeChallenge> generate_test_instances() {
    std::list<CephXAuthorizeChallenge> ls;
    ls.emplace_back();
    ls.back().server_challenge = 1234;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXAuthorizeChallenge)

// 服务票据后用会话密钥保护的客户端认证消息。
struct CephXAuthorize {
  // 客户端随机数，用来核对服务端最终回复。
  uint64_t nonce = 0;
  // 指明消息是否已经回答服务端挑战。
  bool have_challenge = false;
  // 仅当应答标记为真时才作为挑战回复使用。
  uint64_t server_challenge_plus_one = 0;
  // 第二版同时编码客户端随机数、应答标记和挑战回复。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 2;
    encode(struct_v, bl);
    encode(nonce, bl);
    encode(have_challenge, bl);
    encode(server_challenge_plus_one, bl);
  }
  // 兼容只发送客户端随机数的早期消息。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(nonce, bl);
    // 第二版起才能读出挑战应答，旧版新对象保持未应答状态。
    if (struct_v >= 2) {
      decode(have_challenge, bl);
      decode(server_challenge_plus_one, bl);
    }
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("nonce", nonce);
    f->dump_unsigned("have_challenge", have_challenge);
    f->dump_unsigned("server_challenge_plus_one", server_challenge_plus_one);
  }
  static std::list<CephXAuthorize> generate_test_instances() {
    std::list<CephXAuthorize> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().nonce = 1234;
    ls.back().have_challenge = true;
    ls.back().server_challenge_plus_one = 1234;
    return ls;
  }
};
WRITE_CLASS_ENCODER(CephXAuthorize)

/*
 * Decode an extract ticket
 */
// 解开指定服务的票据，调用方另行判断是否符合编号回收条件。
bool cephx_decode_ticket(CephContext *cct, KeyStore *keys,
			 uint32_t service_id,
			 const CephXTicketBlob& ticket_blob,
			 CephXServiceTicketInfo& ticket_info);

/*
 * Verify authorizer and generate reply authorizer
 */
// 校验凭据并生成回包，挑战槽为空指针时省略追加挑战。
extern bool cephx_verify_authorizer(
  CephContext *cct,
  const KeyStore& keys,
  ceph::buffer::list::const_iterator& indata,
  size_t connection_secret_required_len,
  CephXServiceTicketInfo& ticket_info,
  std::unique_ptr<AuthAuthorizerChallenge> *challenge,
  std::string *connection_secret,
  ceph::buffer::list *reply_bl);






/*
 * encode+encrypt macros
 */
// 加密明文中的固定格式标记，解密后先核对再读业务对象。
static constexpr uint64_t AUTH_ENC_MAGIC = 0xff009cad8826aa55ull;

// 从独立密文块恢复对象，调用方负责处理底层解码异常。
template <typename T>
void decode_decrypt_enc_bl(CephContext *cct, T& t, const CryptoKey& key,
			   const ceph::buffer::list& bl_enc,
			   std::string &error)
{
  uint64_t magic;
  ceph::buffer::list bl;

  // 普通解密失败时设置错误串并停止解析。
  if (key.decrypt(cct, bl_enc, bl, &error) < 0) {
    error = "decryption failed";
    return;
  }

  auto iter2 = bl.cbegin();
  __u8 struct_v;
  using ceph::decode;
  // 先跳过格式版本，再检查公共标记。
  decode(struct_v, iter2);
  decode(magic, iter2);
  // 标记不符时不把后续字节解释为目标对象。
  if (magic != AUTH_ENC_MAGIC) {
    std::ostringstream oss;
    oss << "bad magic in decode_decrypt, " << magic << " != " << AUTH_ENC_MAGIC;
    error = oss.str();
    return;
  }

  // 头部通过后才调用目标类型的解码器。
  decode(t, iter2);
}

// 按消息用途解开已分离的密文块。
template <typename T>
void decode_decrypt_enc_bl(CephContext *cct, T& t, const CryptoKey& key,
			   uint32_t usage, const ceph::buffer::list& bl_enc,
			   std::string &error)
{
  uint64_t magic;
  ceph::buffer::list bl;

  // 使用与发送端一致的用途编号，失败时不继续解码。
  if (key.decrypt_ext(cct, usage, bl_enc, bl, &error) < 0) {
    error = "decryption failed";
    return;
  }

  auto iter2 = bl.cbegin();
  __u8 struct_v;
  using ceph::decode;
  // 从解密后的明文读取版本和公共标记。
  decode(struct_v, iter2);
  decode(magic, iter2);
  // 标记不匹配时留下错误描述并提前返回。
  if (magic != AUTH_ENC_MAGIC) {
    std::ostringstream oss;
    oss << "bad magic in decode_decrypt, " << magic << " != " << AUTH_ENC_MAGIC;
    error = oss.str();
    return;
  }

  // 从公共头之后恢复本次协议消息。
  decode(t, iter2);
}

// 生成不带外层长度的普通密文块。
template <typename T>
void encode_encrypt_enc_bl(CephContext *cct, const T& t, const CryptoKey& key,
			   ceph::buffer::list& out, std::string &error)
{
  ceph::buffer::list bl;
  __u8 struct_v = 1;
  using ceph::encode;
  // 版本、固定标记和对象共同构成待加密明文。
  encode(struct_v, bl);
  uint64_t magic = AUTH_ENC_MAGIC;
  encode(magic, bl);
  encode(t, bl);

  // 密文直接写入输出，调用方通过错误串判断结果。
  key.encrypt(cct, bl, out, &error);
}

// 为指定消息用途生成独立密文，长度由外层结构管理。
template <typename T>
void encode_encrypt_enc_bl(CephContext *cct, const T& t, const CryptoKey& key,
			   uint32_t usage, ceph::buffer::list& out,
                           std::string &error)
{
  ceph::buffer::list bl;
  __u8 struct_v = 1;
  using ceph::encode;
  // 明文头与普通路径相同，用途另传给密钥实现。
  encode(struct_v, bl);
  uint64_t magic = AUTH_ENC_MAGIC;
  encode(magic, bl);
  encode(t, bl);

  // 按调用方指定的协议用途加密完整明文。
  key.encrypt_ext(cct, usage, bl, out, &error);
}

// 从连续消息流中消费一个带长度的普通密文块。
template <typename T>
int decode_decrypt(CephContext *cct, T& t, const CryptoKey& key,
		    ceph::buffer::list::const_iterator& iter, std::string &error)
{
  ceph::buffer::list bl_enc;
  using ceph::decode;
  try {
    // 先取出独立块，迭代器停在下一字段。
    decode(bl_enc, iter);
    // 仅对取出的块执行解密和对象解析。
    decode_decrypt_enc_bl(cct, t, key, bl_enc, error);
  }
  // 将外层长度或内部对象解码异常统一转换为错误串。
  catch (ceph::buffer::error &e) {
    error = "error decoding block for decryption";
  }
  // 错误串非空时返回协议辅助函数的非零错误码。
  if (!error.empty())
    return CEPHX_CRYPT_ERR;
  return 0;
}

// 从输入流读取一个密文块并按指定用途还原对象。
template <typename T>
int decode_decrypt(CephContext *cct, T& t, const CryptoKey& key,
		    uint32_t usage, ceph::buffer::list::const_iterator& iter,
                    std::string &error)
{
  ceph::buffer::list bl_enc;
  using ceph::decode;
  try {
    // 外层长度限定本次解密范围，后续协议字段留在迭代器中。
    decode(bl_enc, iter);
    // 把用途编号传给块解密函数，保持与封装时一致。
    decode_decrypt_enc_bl(cct, t, key, usage, bl_enc, error);
  }
  // 捕获块提取与对象恢复期间的缓冲区异常。
  catch (ceph::buffer::error &e) {
    error = "error decoding block for decryption";
  }
  // 将解密错误和解码错误统一反馈给上层分支。
  if (!error.empty())
    return CEPHX_CRYPT_ERR;
  return 0;
}

// 将普通密文作为一个带长度字段追加到输出流。
template <typename T>
int encode_encrypt(CephContext *cct, const T& t, const CryptoKey& key,
		    ceph::buffer::list& out, std::string &error)
{
  using ceph::encode;
  ceph::buffer::list bl_enc;
  // 先在临时缓冲区生成密文。
  encode_encrypt_enc_bl(cct, t, key, bl_enc, error);
  // 加密报告错误时不向输出追加该块。
  if (!error.empty()){
    return CEPHX_CRYPT_ERR;
  }
  // 成功后编码块长度与内容，供接收端逐块读取。
  encode(bl_enc, out);
  return 0;
}

// 将指定用途的密文封成可与其他字段串接的块。
template <typename T>
int encode_encrypt(CephContext *cct, const T& t, const CryptoKey& key,
		    uint32_t usage, ceph::buffer::list& out, std::string &error)
{
  using ceph::encode;
  ceph::buffer::list bl_enc;
  // 分离临时密文与已写入的响应前缀。
  encode_encrypt_enc_bl(cct, t, key, usage, bl_enc, error);
  // 本块失败时保留调用者先前写入的内容。
  if (!error.empty()){
    return CEPHX_CRYPT_ERR;
  }
  // 对完整密文再编码一层长度，便于接收端定位下一段。
  encode(bl_enc, out);
  return 0;
}

// 为双方挑战计算提供可重复的带密钥摘要。
template <typename T>
int encode_hash(CephContext *cct, const T& t, const CryptoKey& key,
                ceph::buffer::list& out, std::string &error)
{
  using ceph::encode;
  ceph::buffer::list bl_enc;
  /* simple encoding, we don't need to add any magic because this will not be decoded */
  // 直接序列化双方随机数，作为摘要输入。
  ::encode(t, bl_enc);
  // 由实体密钥计算摘要，供上层折叠成协议应答值。
  sha256_digest_t hash = key.hmac_sha256(cct, bl_enc);
  // 原样附加固定长度摘要字节，不再套用密文块格式。
  out.append((const char *)&hash, sizeof(hash));
  return 0;
}

#endif
