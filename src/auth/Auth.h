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

#ifndef CEPH_AUTHTYPES_H
#define CEPH_AUTHTYPES_H

#include "Crypto.h"
#include "common/CanHasPrint.h"
#include "common/entity_name.h"
#include "include/buffer.h"
#include "include/ceph_fs.h" // for CEPH_AUTH_UNKNOWN
#include "include/common_fwd.h"

#include <cstdint>
#include <iosfwd>
#include <list>
#include <map>
#include <string>

namespace ceph { class Formatter; }

// The _MAX values are a bit wonky here because we are overloading the first
// byte of the auth payload to identify both the type of authentication to be
// used *and* the encoding version for the authenticator.  So, we define a
// range.
// 认证载荷首字节同时表示握手路径和该路径内的编码版本。
enum {
  // 尚未从首包确定握手路径。
  AUTH_MODE_NONE = 0,
  // 此区间表示向服务出示授权凭据，两个端点均包含在内。
  AUTH_MODE_AUTHORIZER = 1,
  AUTH_MODE_AUTHORIZER_MAX = 9,
  // 此区间表示向监视器发起认证，续包沿用首包的选择。
  AUTH_MODE_MON = 10,
  AUTH_MODE_MON_MAX = 19,
};


// 一条实体记录对应密钥库中按实体名索引的认证资料。
struct EntityAuth {
  // 用于证明实体身份的现用长期密钥。
  CryptoKey key;
  // 以服务名索引编码后的权限，签发服务票据时按目标提取。
  std::map<std::string, ceph::buffer::list> caps;
  // CephX 可尝试用尚未提交的新密钥核对挑战，命中后另行记录使用情况。
  CryptoKey pending_key; ///< new but uncommitted key

  void print(std::ostream& out) const {
    out << "auth(key=" << key;
    if (!pending_key.empty()) {
      out << " pending_key=" << pending_key;
    }
    out << ")";
  }
  // 追加当前格式的记录，实体名由外层映射保存。
  void encode(ceph::buffer::list& bl) const;
  // 从当前位置读取一条记录，兼容没有待切换密钥的旧版本。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<EntityAuth> generate_test_instances();
};
WRITE_CLASS_ENCODER(EntityAuth)

// 单个服务收到的授权信息，由服务决定如何转为会话权限。
struct AuthCapsInfo {
  // 为真时允许全部操作，不能从权限载荷是否为空推断此值。
  bool allow_all;
  // 保存具体服务理解的权限编码。
  ceph::buffer::list caps;

  // 默认不授予全权，需由认证实现显式设置。
  AuthCapsInfo() : allow_all(false) {}

  // 将全权标志与权限缓冲区一起写入票据。
  void encode(ceph::buffer::list& bl) const;
  // 恢复两项权限数据，不在通用层解析权限语法。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<AuthCapsInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(AuthCapsInfo)

/*
 * The ticket (if properly validated) authorizes the principal use
 * services as described by 'caps' during the specified validity
 * period.
 */
// 验证通过后，服务用票据关联主体、实例和授权范围。
struct AuthTicket {
  // 票据所代表的实体，含类型和名称。
  EntityName name;
  // 区分同名实体的不同客户端实例。
  uint64_t global_id; /* global instance id */
  // 仅为兼容旧格式保留读入值。
  uint64_t auid; /* decoded value; encode writes CEPH_AUTH_UID_DEFAULT */
  // 签发和到期的绝对时间，由同一起点计算。
  utime_t created, expires;
  // 限于该票据对应服务的权限。
  AuthCapsInfo caps;
  // 随票据传递的标志位，默认全部清零。
  __u32 flags;

  // 新票据尚未绑定全局实例编号。
  AuthTicket() : global_id(0), auid(CEPH_AUTH_UID_DEFAULT), flags(0) {}

  // 以签发时刻为基准，将以秒计的寿命换算为到期时刻。
  void init_timestamps(utime_t now, double ttl) {
    created = now;
    expires = now;
    // 在副本上增加寿命，保留原始签发时间。
    expires += ttl;
  }

  // 写出票据字段，旧用户标识固定为默认值。
  void encode(ceph::buffer::list& bl) const;
  // 依版本还原主体和权限，不在此处验证票据。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<AuthTicket> generate_test_instances();
};
WRITE_CLASS_ENCODER(AuthTicket)


/*
 * abstract authorizer class
 */
// 客户端按目标服务构造凭据，并在同一对象上处理挑战和最终应答。
struct AuthAuthorizer {
  // 指明接收端应选择的认证协议。
  __u32 protocol;
  // 当前可发送的凭据字节，挑战应答可能更新它。
  ceph::buffer::list bl;
  // 与服务票据配套的会话密钥，供客户端校验回复。
  CryptoKey session_key;

  // 创建凭据时即绑定协议，避免发送时再次推断。
  explicit AuthAuthorizer(__u32 p) : protocol(p) {}
  // 连接通过基类指针释放协议私有状态。
  virtual ~AuthAuthorizer() {}
  // 验证服务端回复，按协议需要向调用方交回连接密钥。
  virtual bool verify_reply(ceph::buffer::list::const_iterator& reply,
			    std::string *connection_secret) = 0;
  // 根据服务端挑战重建凭据，返回值表明是否成功生成下一轮载荷。
  virtual bool add_challenge(CephContext *cct,
			     const ceph::buffer::list& challenge) = 0;
};

// 服务端跨轮保存的协议专用挑战，生命周期随连接元数据结束。
struct AuthAuthorizerChallenge {
  virtual ~AuthAuthorizerChallenge() {}
};

// 汇集一次连接握手的选择及产物，供消息协议在回调间保留。
struct AuthConnectionMeta {
  // 认证方法编号与载荷首字节所选路径相互独立。
  uint32_t auth_method = CEPH_AUTH_UNKNOWN;  //< CEPH_AUTH_*

  /// client: initial empty, but populated if server said bad method
  // 服务端拒绝上次方法后返回的候选范围。
  std::vector<uint32_t> allowed_methods;

  // 首包选定凭据验证或监视器认证，续包沿用该路径。
  int auth_mode = AUTH_MODE_NONE;  ///< AUTH_MODE_*

  // 双方协商出的传输模式，初值尚未选定。
  int con_mode = 0;  ///< negotiated mode

  // 判断数据流是否采用 CRC 模式。
  bool is_mode_crc() const {
    return con_mode == CEPH_CON_MODE_CRC;
  }
  // 判断是否需要为连接建立加密数据流。
  bool is_mode_secure() const {
    return con_mode == CEPH_CON_MODE_SECURE;
  }

  // 票据级密钥可用于握手签名，与下方每连接的材料分开保存。
  CryptoKey session_key;           ///< per-ticket key

  // 返回本次握手需生成的连接密钥字节数。
  size_t get_connection_secret_length() const {
    switch (con_mode) {
    // CRC 模式无需额外连接密钥。
    case CEPH_CON_MODE_CRC:
      return 0;
    // 安全模式要求返回共 64 字节的连接材料。
    case CEPH_CON_MODE_SECURE:
      return 16 * 4;
    }
    // 未选定模式时也返回零，调用方须另行判断协商是否成功。
    return 0;
  }
  // 保存当前连接独有的二进制材料，长度由传输模式决定。
  std::string connection_secret;   ///< per-connection key

  // 发起端独占可继续响应挑战的凭据对象。
  std::unique_ptr<AuthAuthorizer> authorizer;
  // 接收端保留首轮发出的挑战，用于核对续包。
  std::unique_ptr<AuthAuthorizerChallenge> authorizer_challenge;

  ///< set if msgr1 peer doesn't support CEPHX_V2
  // 旧版对端不支持挑战时，验证入口可据此传入空指针。
  bool skip_authorizer_challenge = false;
};

/*
 * Key management
 */ 
// 完整的轮换窗口同时容纳上一把、当前和下一把密钥。
#define KEY_ROTATE_NUM 3   /* prev, current, next */

// 将服务密钥与其轮换期限作为一项分发。
struct ExpiringCryptoKey {
  // 按票据所带编号查找的服务密钥。
  CryptoKey key;
  // 决定该项何时到期的绝对时间。
  utime_t expiration;

  void print(std::ostream& out) const {
    out << key << " expires " << expiration;
  }
  // 按版本、密钥、到期时间的次序写入轮换项。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    __u8 struct_v = 1;
    encode(struct_v, bl);
    encode(key, bl);
    encode(expiration, bl);
  }
  // 依次恢复密钥及期限，编号由外层映射提供。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    __u8 struct_v;
    decode(struct_v, bl);
    decode(key, bl);
    decode(expiration, bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<ExpiringCryptoKey> generate_test_instances();
};
WRITE_CLASS_ENCODER(ExpiringCryptoKey)

// 按分配编号递增维护单个服务的密钥窗口。
struct RotatingSecrets {
  // 映射键是服务密钥编号，首项对应最早保留的版本。
  std::map<uint64_t, ExpiringCryptoKey> secrets;
  // 保存分配进度，即使清空窗口也不回退。
  version_t max_ver;

  // 初始编号为零，首次添加分配一号。
  RotatingSecrets() : max_ver(0) {}

  // 保存窗口内容和编号进度。
  void encode(ceph::buffer::list& bl) const;
  // 恢复已分发的窗口，不重新编号。
  void decode(ceph::buffer::list::const_iterator& bl);
  
  // 加入新密钥并返回供票据引用的编号。
  uint64_t add(ExpiringCryptoKey& key) {
    // 先递增再插入，避免复用已淘汰的编号。
    secrets[++max_ver] = key;
    // 超过窗口容量时按编号从最旧的一端淘汰。
    while (secrets.size() > KEY_ROTATE_NUM)
      secrets.erase(secrets.begin());
    return max_ver;
  }
  
  // 只检查窗口是否填满，忽略到期时间。
  bool need_new_secrets() const {
    return secrets.size() < KEY_ROTATE_NUM;
  }
  // 先判断数量，短路求值避免窗口未满时访问第二项。
  bool need_new_secrets(const utime_t& now) const {
    // 当前项恰好到达给定时间也需轮换，调用方可传入提前量调整后的时间。
    return secrets.size() < KEY_ROTATE_NUM || current().expiration <= now;
  }

  // 窗口非空时取最早保留的一项，完整窗口中它对应上一把密钥。
  ExpiringCryptoKey& previous() {
    return secrets.begin()->second;
  }
  // 调用方须保证至少两项，第二项才是完整窗口的当前密钥。
  ExpiringCryptoKey& current() {
    auto p = secrets.begin();
    ++p;
    return p->second;
  }
  // 只读检查到期时间时也按编号取第二项。
  const ExpiringCryptoKey& current() const {
    auto p = secrets.begin();
    ++p;
    return p->second;
  }
  // 返回非空窗口中最新分配的一项，供安排下次轮换。
  ExpiringCryptoKey& next() {
    return secrets.rbegin()->second;
  }
  // 判断是否已有任何可索引的密钥。
  bool empty() {
    return secrets.empty();
  }
  // 清掉映射但保留最大编号，后续添加不会从头编号。
  void wipe() {
    secrets.clear();
  }
  // 允许调用方从最旧版本开始只读遍历。
  auto begin() const {
    return secrets.begin();
  }
  // 返回轮换窗口的遍历终点。
  auto end() const {
    return secrets.end();
  }

  void dump();
  void dump(ceph::Formatter *f) const;
  static std::list<RotatingSecrets> generate_test_instances();
};
WRITE_CLASS_ENCODER(RotatingSecrets)



// 将按实体取长期密钥和按票据编号取服务密钥分成两个查询入口。
class KeyStore {
public:
  // 支持经统一接口释放不同的密钥存储实现。
  virtual ~KeyStore() = default;
  // 按实体名查询长期密钥，成功后才能使用输出参数。
  virtual bool get_secret(const EntityName& name, CryptoKey& secret) const = 0;
  // 服务类型和密钥编号共同定位轮换窗口内的密钥。
  virtual bool get_service_secret(uint32_t service_id, uint64_t secret_id,
				  CryptoKey& secret) const = 0;
};

// MonClient 用实体类型判断是否需要主动获取轮换密钥。
inline bool auth_principal_needs_rotating_keys(EntityName& name)
{
  uint32_t ty(name.get_type());
  // 只有 OSD、MDS 和 MGR 走这条更新路径。
  return ((ty == CEPH_ENTITY_TYPE_OSD)
      || (ty == CEPH_ENTITY_TYPE_MDS)
      || (ty == CEPH_ENTITY_TYPE_MGR));
}

#endif
