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

#ifndef CEPH_KEYSSERVER_H
#define CEPH_KEYSSERVER_H

#include <cstdint>
#include <list>
#include <map>
#include <string>

#include <boost/intrusive_ptr.hpp>

#include "auth/KeyRing.h"
#include "common/ceph_context.h" // for intrusive_ptr_release(CephContext*)
#include "CephxProtocol.h"
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"
#include "include/encoding.h"
#include "include/types.h" // for version_t

namespace ceph { class Formatter; }

// 保存可复制的认证数据库状态，读写同步由外层密钥服务负责。
struct KeyServerData {
  // 记录认证数据库已应用的版本，初始为零。
  version_t version{0};

  /* for each entity */
  // 按完整实体名索引长期密钥、候选密钥和各服务权限。
  std::map<EntityName, EntityAuth> secrets;
  // 主表未命中时借用的本地密钥环，不随数据库编码。
  KeyRing *extra_secrets = nullptr;

  /* for each service type */
  // 整组服务轮换数据的更新版本，与单把密钥编号分开维护。
  version_t rotating_ver{0};
  // 按服务类型保存可供签票和验票的多代密钥。
  std::map<uint32_t, RotatingSecrets> rotating_secrets;
  // 默认构造不绑定补充密钥环。
  KeyServerData() {}

  // 生产查询未命中主表时需要调用方提供有效的备用密钥环。
  explicit KeyServerData(KeyRing *extra)
    : version(0),
      extra_secrets(extra),
      rotating_ver(0) {}

  // 编码两个版本及其对应的实体表和轮换表。
  void encode(ceph::buffer::list& bl) const;
  // 恢复完整数据库内容，保留本地绑定的备用密钥环。
  void decode(ceph::buffer::list::const_iterator& bl);

  // 只提取轮换部分，供监视器生成更新增量。
  void encode_rotating(ceph::buffer::list& bl) const;
  // 从增量负载恢复轮换版本及所有服务的密钥集合。
  void decode_rotating(ceph::buffer::list& rotating_bl);
  void dump(ceph::Formatter *f) const;
  static std::list<KeyServerData> generate_test_instances() {
    std::list<KeyServerData> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().version = 1;
    return ls;
  }
  // 仅判断主表中是否有该实体，不查询备用密钥环。
  bool contains(const EntityName& name) const {
    return (secrets.find(name) != secrets.end());
  }

  // 重置两类版本和记录，保留外部密钥环绑定。
  void clear_secrets() {
    version = 0;
    secrets.clear();
    rotating_ver = 0;
    rotating_secrets.clear();
  }

  // 同名记录整体替换，权限和密钥随同一次更新生效。
  void add_auth(const EntityName& name, const EntityAuth& auth) {
    secrets[name] = auth;
  }

  // 从主表删除指定实体，重复删除无需报错。
  void remove_secret(const EntityName& name) {
    auto iter = secrets.find(name);
    // 未找到时保持原表不变。
    if (iter == secrets.end())
      return;
    secrets.erase(iter);
  }

  // 为新票选取服务密钥，同时返回版本与允许的有效秒数。
  bool get_service_secret(CephContext *cct, uint32_t service_id,
			  CryptoKey& secret, uint64_t& secret_id,
			  double& ttl) const;
  // 按旧票指定的服务和版本查找验票密钥。
  bool get_service_secret(CephContext *cct, uint32_t service_id,
			  uint64_t secret_id, CryptoKey& secret) const;
  // 查找完整实体记录，包括认证期间可尝试的候选密钥。
  bool get_auth(CephContext *cct, const EntityName& name, EntityAuth& auth) const;
  // 只提取实体的当前长期密钥。
  bool get_secret(CephContext *cct, const EntityName& name, CryptoKey& secret) const;
  // 按服务名查询权限，实体存在时仍可能没有该服务的权限条目。
  bool get_caps(CephContext *cct, const EntityName& name,
		const std::string& type, AuthCapsInfo& caps) const;

  // 只读引用直接指向主表，遍历期间应由外层协调写入。
  auto const& get_secrets() const { return secrets; }
  // 提供可修改的首项迭代器，范围不含备用密钥环。
  std::map<EntityName, EntityAuth>::iterator secrets_begin()
  { return secrets.begin(); }
  // 为只读遍历提供主表起点。
  std::map<EntityName, EntityAuth>::const_iterator secrets_begin() const 
  { return secrets.begin(); }
  // 供可写遍历判断是否已越过最后一个实体。
  std::map<EntityName, EntityAuth>::iterator secrets_end()
  { return secrets.end(); }
  // 供只读查询判断未命中或遍历结束。
  std::map<EntityName, EntityAuth>::const_iterator secrets_end() const
  { return secrets.end(); }
  // 定位供更新使用的实体条目。
  std::map<EntityName, EntityAuth>::iterator find_name(const EntityName& name)
  { return secrets.find(name); }
  // 在只读数据库中按完整实体名定位记录。
  std::map<EntityName, EntityAuth>::const_iterator find_name(const EntityName& name) const
  { return secrets.find(name); }


  // -- incremental updates --
  // 操作码决定增量携带实体记录还是轮换集合。
  typedef enum {
    // 空操作不改变表内容。
    AUTH_INC_NOP,
    // 新建或整体替换实体认证记录。
    AUTH_INC_ADD,
    // 删除指定名称的主表记录。
    AUTH_INC_DEL,
    // 用整组轮换数据替换旧版本。
    AUTH_INC_SET_ROTATING,
  } IncrementalOp;

  // 描述一次由监视器回放的认证数据变更。
  struct Incremental {
    // 编解码和应用阶段共用同一操作标识。
    IncrementalOp op;
    // 轮换更新直接携带已编码的版本和密钥表。
    ceph::buffer::list rotating_bl;  // if SET_ROTATING.  otherwise,
    // 非轮换操作用实体名定位目标。
    EntityName name;
    // 添加时携带新记录，删除时应用阶段只取名称。
    EntityAuth auth;

    // 按操作类型选择增量的线上布局。
    void encode(ceph::buffer::list& bl) const;
    // 恢复操作码并读取该类型对应的负载。
    void decode(ceph::buffer::list::const_iterator& bl);
    void dump(ceph::Formatter *f) const;
    static std::list<Incremental> generate_test_instances() {
      std::list<Incremental> ls;
      ls.emplace_back();
      ls.back().op = AUTH_INC_DEL;
      ls.emplace_back();
      ls.back().op = AUTH_INC_ADD;
      ls.emplace_back();
      ls.back().op = AUTH_INC_SET_ROTATING;
      return ls;
    }
  };
  
  // 将已解码的单条增量应用到内存，数据库版本由外层另行推进。
  void apply_incremental(Incremental& inc) {
    switch (inc.op) {
    case AUTH_INC_ADD:
      // 添加操作同时覆盖该实体原有的权限集合。
      add_auth(inc.name, inc.auth);
      break;
      
    case AUTH_INC_DEL:
      // 删除操作无需使用增量中附带的认证内容。
      remove_secret(inc.name);
      break;

    case AUTH_INC_SET_ROTATING:
      // 一次恢复所有服务类型的轮换状态。
      decode_rotating(inc.rotating_bl);
      break;

    // 空操作允许回放继续而不改动数据。
    case AUTH_INC_NOP:
      break;

    // 未知操作无法确定如何更新数据库，直接终止。
    default:
      ceph_abort();
    }
  }

};
WRITE_CLASS_ENCODER(KeyServerData)
WRITE_CLASS_ENCODER(KeyServerData::Incremental)


// 为监视器提供带锁的实体查询、签票与轮换增量生成接口。
class KeyServer : public KeyStore {
  // 持有上下文引用，供密钥生成和配置读取使用。
  boost::intrusive_ptr<CephContext> kscct;
  // 当前已应用的实体数据和服务轮换集合。
  KeyServerData data;
  // 按实体暂存已通过挑战比对的候选密钥，等待监视器取走。
  std::map<EntityName, CryptoKey> used_pending_keys;
  // 串行化受保护的数据库访问及候选密钥的登记和取走。
  mutable ceph::mutex lock;

  // 在待提交副本中为单个服务补充密钥，返回新增数量。
  int _rotate_secret(uint32_t service_id, KeyServerData &pending_data);
  void _dump_rotating_secrets();
  // 持锁填充目标服务票据，调用方先选好服务密钥和有效期。
  int _build_session_auth_info(uint32_t service_id, 
			       const AuthTicket& parent_ticket,
                               std::optional<int> key_type,
			       CephXSessionAuthInfo& info,
			       double ttl);
  // 复用调用方已持有的锁，按服务类型查权限。
  bool _get_service_caps(const EntityName& name, uint32_t service_id,
	AuthCapsInfo& caps) const;
public:
  // 默认实例仅初始化互斥锁，未绑定运行上下文。
  KeyServer() : lock{ceph::make_mutex("KeyServer::lock")} {}
  // 建立运行时密钥服务并借用备用密钥环。
  KeyServer(CephContext *cct_, KeyRing *extra_secrets);
  // 服务对象不可赋值，需要数据库副本时使用 clone_to。
  KeyServer& operator=(const KeyServer&) = delete;
  // 按指定算法生成带创建时间的密钥，未指定时使用默认类型。
  bool generate_secret(CryptoKey& secret, std::optional<int> type = std::nullopt);

  // 直接返回轮换表引用，调用方需保证读取期间表保持稳定。
  auto const& get_rotating_secrets() const {
    return data.rotating_secrets;
  }

  // 为 KeyStore 调用方复制实体当前密钥。
  bool get_secret(const EntityName& name, CryptoKey& secret) const override;
  // 提供包含候选密钥和权限在内的实体快照。
  bool get_auth(const EntityName& name, EntityAuth& auth) const;
  // 用字符串服务名查找实体的权限数据。
  bool get_caps(const EntityName& name, const std::string& type, AuthCapsInfo& caps) const;
  // 声明按实体获取活动轮换密钥的接口，签票路径使用下方按服务取钥的重载。
  bool get_active_rotating_secret(const EntityName& name, CryptoKey& secret) const;

  // 记录候选密钥已用于应答，暂不替换当前密钥。
  void note_used_pending_key(const EntityName& name, const CryptoKey& key);
  // 取走本批使用记录并清空内部集合。
  std::map<EntityName,CryptoKey> get_used_pending_keys();

  // 启动入口返回状态，实际补充密钥由轮换更新流程触发。
  int start_server();
  // 声明轮换超时入口，监视器定期检查走 prepare_rotating_update。
  void rotate_timeout(double timeout);

  void dump();
  
  // 自动选择目标服务的轮换密钥和票据期限。
  int build_session_auth_info(uint32_t service_id,
			      const AuthTicket& parent_ticket,
                              std::optional<int> key_type,
			      CephXSessionAuthInfo& info);
  // 允许调用方指定服务密钥及版本，供监视器之间签票使用。
  int build_session_auth_info(uint32_t service_id,
			      const AuthTicket& parent_ticket,
			      const CryptoKey& service_secret,
			      uint64_t secret_id,
                              std::optional<int> key_type,
			      CephXSessionAuthInfo& info);

  /* get current secret for specific service type */
  // 签票时一并返回选中的密钥编号与可用秒数。
  bool get_service_secret(uint32_t service_id, CryptoKey& secret,
			  uint64_t& secret_id, double& ttl) const;
  // 验票时严格按票中携带的编号取钥。
  bool get_service_secret(uint32_t service_id, uint64_t secret_id,
			  CryptoKey& secret) const override;

  // 由外层保证编码期间数据库稳定。
  void encode(ceph::buffer::list& bl) const;
  // 持锁载入认证数据库快照。
  void decode(ceph::buffer::list::const_iterator& bl);

  void dump(ceph::Formatter *f) const;
  static std::list<KeyServer> generate_test_instances();
  // 查询主表记录是否存在，不含备用来源。
  bool contains(const EntityName& name) const;
  int encode_secrets(ceph::Formatter *f, std::stringstream *ds) const;
  void encode_formatted(std::string label, ceph::Formatter *f, ceph::buffer::list &bl);
  void encode_plaintext(ceph::buffer::list &bl);
  int list_secrets(std::stringstream& ds) const {
    return encode_secrets(NULL, &ds);
  }
  // 读取监视器回放认证数据时使用的版本。
  version_t get_ver() const {
    // 与版本推进互斥，只保证本次读取的一致性。
    std::scoped_lock l{lock};
    return data.version;
  }

  // 清空数据库中的实体及轮换记录。
  void clear_secrets() {
    // 持锁完成两个版本和两张表的重置，避免查询看到中间状态。
    std::scoped_lock l{lock};
    data.clear_secrets();
  }

  // 在密钥服务内应用一条已提交的认证增量。
  void apply_data_incremental(KeyServerData::Incremental& inc) {
    // 每次只锁住单条变更，版本推进另有调用。
    std::scoped_lock l{lock};
    data.apply_incremental(inc);
  }
  // 由回放方在相应更新完成后设置数据库版本。
  void set_ver(version_t ver) {
    // 防止版本读者与本次写入交错。
    std::scoped_lock l{lock};
    data.version = ver;
  }

  // 直接写入完整实体认证记录。
  void add_auth(const EntityName& name, const EntityAuth& auth) {
    // 替换记录期间阻止查询读到部分更新的字段。
    std::scoped_lock l{lock};
    data.add_auth(name, auth);
  }

  // 移除主表中的实体，备用密钥环保持原样。
  void remove_secret(const EntityName& name) {
    // 删除与按名称查找共用互斥锁。
    std::scoped_lock l{lock};
    data.remove_secret(name);
  }

  // 无内部加锁地检查主表是否非空，调用方需协调并发修改。
  bool has_secrets() {
    auto b = data.secrets_begin();
    return (b != data.secrets_end());
  }
  // 返回主表的实体数量。
  int get_num_secrets() {
    // 在锁内读取大小，结果只代表本次查询时刻。
    std::scoped_lock l{lock};
    return data.secrets.size();
  }

  // 将当前数据库复制到调用方提供的对象。
  void clone_to(KeyServerData& dst) const {
    // 锁覆盖版本和两张表的复制，备用密钥环仍按指针复制。
    std::scoped_lock l{lock};
    dst = data;
  }
  // 将主表中的实体记录加入调用方的密钥环。
  void export_keyring(KeyRing& keyring) {
    // 遍历期间阻止增量删除或替换正在复制的条目。
    std::scoped_lock l{lock};
    // 每轮复制一个实体及其完整认证信息。
    for (auto p = data.secrets.begin(); p != data.secrets.end(); ++p) {
      keyring.add(p->first, p->second);
    }
  }

  // wipe 为真时仅从旧表继承 AUTH 序列，再按正常轮换规则补齐各服务。
  bool prepare_rotating_update(ceph::buffer::list& rotating_bl, bool wipe);

  // 用守护进程的实体密钥封装其所属服务的轮换集合。
  bool get_rotating_encrypted(const EntityName& name, ceph::buffer::list& enc_bl) const;

  // 供需要跨多次直接访问保持表稳定的调用方持锁。
  ceph::mutex& get_lock() const { return lock; }
  // 按服务类型编号查权限，内部负责取锁。
  bool get_service_caps(const EntityName& name, uint32_t service_id,
			AuthCapsInfo& caps) const;

  // 暴露主表只读引用，引用本身不延长锁的持有期。
  auto const& get_secrets() const { return data.get_secrets(); }
  // 返回可写遍历起点，调用方负责保护迭代过程。
  std::map<EntityName, EntityAuth>::iterator secrets_begin()
  { return data.secrets_begin(); }
  // 返回同一主表的尾后位置。
  std::map<EntityName, EntityAuth>::iterator secrets_end()
  { return data.secrets_end(); }

  // 指定新轮换密钥的默认算法，监视器可按策略覆盖。
  virtual int get_service_cipher() const {
    return CEPH_CRYPTO_AES256KRB5;
  }
  // 判断实体密钥是否符合认证策略，基类只接受一种算法。
  virtual bool is_cipher_allowed(int cipher) const {
    return cipher == CEPH_CRYPTO_AES256KRB5;
  }
  // 提供与默认准入判断对应的算法列表。
  virtual std::vector<int> get_ciphers_allowed() const {
    return {CEPH_CRYPTO_AES256KRB5};
  }
};
WRITE_CLASS_ENCODER(KeyServer)


#endif
