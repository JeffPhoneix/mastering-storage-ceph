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

#include "CephxKeyServer.h"
#include "common/ceph_json.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/config.h"
#include "common/dout.h"
#include "common/Formatter.h"

#include <sstream>

#define dout_subsys ceph_subsys_auth
#undef dout_prefix
#define dout_prefix *_dout << "cephx keyserverdata: "

using std::ostringstream;
using std::string;
using std::stringstream;

using ceph::bufferptr;
using ceph::bufferlist;
using ceph::Formatter;

// 把认证数据库写成完整快照，外部密钥环不参与序列化。
void KeyServerData::encode(ceph::buffer::list& bl) const {
  __u8 struct_v = 1;
  using ceph::encode;
  // 先写格式版本，再分别记录数据库和轮换集合的版本。
  encode(struct_v, bl);
  encode(version, bl);
  encode(rotating_ver, bl);
  // 两张表按实体、服务的固定顺序存放。
  encode(secrets, bl);
  encode(rotating_secrets, bl);
}

// 按快照顺序恢复数据库，调用方原有的备用密钥环仍有效。
void KeyServerData::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  __u8 struct_v;
  // 读出格式标记和两个独立推进的版本。
  decode(struct_v, bl);
  decode(version, bl);
  decode(rotating_ver, bl);
  // 恢复实体记录后再恢复各服务的多代密钥。
  decode(secrets, bl);
  decode(rotating_secrets, bl);
}

// 为轮换增量编码独立负载，无需重发实体长期密钥。
void KeyServerData::encode_rotating(ceph::buffer::list& bl) const {
  using ceph::encode;
  __u8 struct_v = 1;
  encode(struct_v, bl);
  // 版本后紧跟整张服务轮换表。
  encode(rotating_ver, bl);
  encode(rotating_secrets, bl);
}

// 应用轮换更新时只替换轮换部分。
void KeyServerData::decode_rotating(ceph::buffer::list& rotating_bl) {
  using ceph::decode;
  // 增量自带完整缓冲区，从头读取其格式标记。
  auto iter = rotating_bl.cbegin();
  __u8 struct_v;
  decode(struct_v, iter);
  // 同步恢复轮换版本和按服务索引的密钥集合。
  decode(rotating_ver, iter);
  decode(rotating_secrets, iter);
}

void KeyServerData::dump(ceph::Formatter *f) const {
  f->dump_unsigned("version", version);
  f->dump_unsigned("rotating_version", rotating_ver);
  f->open_array_section("secrets");
  for (auto const& [name, auth] : secrets) {
    f->open_object_section("secret");
    f->dump_object("entity", name);
    f->dump_object("auth", auth);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("rotating_secrets");
  for (auto const& [entity_type, secrets] : rotating_secrets) {
    f->open_object_section("rotating_secret");
    auto name = EntityName(entity_type);
    f->dump_object("entity", name);
    f->dump_object("secrets", secrets);
    f->close_section();
  }
  f->close_section();
}

// 为签发新票选取轮换密钥，并计算本次允许签发的有效时长。
bool KeyServerData::get_service_secret(CephContext *cct, uint32_t service_id,
				       CryptoKey& secret, uint64_t& secret_id,
				       double& ttl) const
{
  ldout(cct,30) << __func__ << ": " << service_id << dendl;
  // 按目标服务查找独立的轮换序列。
  auto iter = rotating_secrets.find(service_id);
  // 尚未建立该服务的密钥集合时无法签票。
  if (iter == rotating_secrets.end()) { 
    ldout(cct, 10) << "get_service_secret service " << ceph_entity_type_name(service_id) << " not found " << dendl;
    return false;
  }

  const RotatingSecrets& secrets = iter->second;

  // second to oldest, unless it's expired
  // 正常三代序列按版本递增，最旧一代保留给旧票验证。
  auto riter = secrets.secrets.begin();
  // 有多代时移到第二项，只有一项时先用首项。
  if (secrets.secrets.size() > 1)
    ++riter;

  utime_t now = ceph_clock_now();
  // 当前项已早于此刻时顺延一代，这依赖轮换流程已备好后继。
  if (riter->second.expiration < now)
    ++riter;   // "current" key has expired, use "next" key instead

  // 密钥与版本取自同一项，版本将随密文交给验票方。
  secret_id = riter->first;
  secret = riter->second.key;

  // 两项配置均以秒计，AUTH 使用监视器票据期限。
  double const auth_mon_ticket_ttl = cct->_conf.get_val<double>("auth_mon_ticket_ttl");
  double const auth_service_ticket_ttl= cct->_conf.get_val<double>("auth_service_ticket_ttl");

  // ttl may have just been increased by the user
  // cap it by expiration of "next" key to prevent handing out a ticket
  // with a bogus, possibly way into the future, validity
  // 按服务选择配置值，再用最新一代的剩余时间限制它。
  ttl = service_id == CEPH_ENTITY_TYPE_AUTH ? auth_mon_ticket_ttl : auth_service_ticket_ttl;
  // 上限取序列末项，可能晚于本次选中密钥的到期时间。
  ttl = std::min(ttl, static_cast<double>(
		     secrets.secrets.rbegin()->second.expiration - now));

  ldout(cct, 30) << __func__ << " service "
		 << ceph_entity_type_name(service_id) << " secret_id "
		 << secret_id << " " << riter->second << " ttl " << ttl
		 << dendl;
  return true;
}

// 为已有票据查找签发时的密钥，不能改用当前签票版本。
bool KeyServerData::get_service_secret(CephContext *cct, uint32_t service_id,
				uint64_t secret_id, CryptoKey& secret) const
{
  auto iter = rotating_secrets.find(service_id);
  // 先确认该服务拥有轮换表。
  if (iter == rotating_secrets.end()) {
    ldout(cct, 10) << __func__ << " no rotating_secrets for service " << service_id
		   << " " << ceph_entity_type_name(service_id) << dendl;
    return false;
  }

  const RotatingSecrets& secrets = iter->second;
  // 只在目标服务的版本空间内匹配票面编号。
  auto riter = secrets.secrets.find(secret_id);

  // 对应版本已移出集合时返回失败。
  if (riter == secrets.secrets.end()) {
    ldout(cct, 10) << "get_service_secret service " << ceph_entity_type_name(service_id)
	     << " secret " << secret_id << " not found" << dendl;
    ldout(cct, 30) << " I have:" << dendl;
    for (auto iter = secrets.secrets.begin();
	 iter != secrets.secrets.end();
	 ++iter)
      ldout(cct, 30) << " id " << iter->first << " " << iter->second << dendl;
    return false;
  }

  // 返回指定版本的密钥副本，此路径不重新计算票据期限。
  secret = riter->second.key;

  return true;
}
// 按实体名查询包含当前密钥、候选密钥和权限的完整记录。
bool KeyServerData::get_auth(CephContext *cct, const EntityName& name, EntityAuth& auth) const {
  ldout(cct, 20) << __func__ << ": " << name << dendl;
  auto iter = secrets.find(name);
  // 主表命中时直接复制整条记录。
  if (iter != secrets.end()) {
    auth = iter->second;
    ldout(cct, 30) << __func__ << ": found " << auth << dendl;
    return true;
  }
  ldout(cct, 30) << __func__ << ": searching extra secrets" << dendl;
  // 只有主表缺少该实体才向构造时绑定的密钥环查询。
  return extra_secrets->get_auth(name, auth);
}

// 提取实体当前长期密钥，供只需要单把密钥的调用方使用。
bool KeyServerData::get_secret(CephContext *cct, const EntityName& name, CryptoKey& secret) const {
  ldout(cct, 20) << __func__ << ": " << name << dendl;
  auto iter = secrets.find(name);
  // 主表存在记录时使用当前密钥字段。
  if (iter != secrets.end()) {
    secret = iter->second.key;
    ldout(cct, 30) << __func__ << ": found " << secret << dendl;
    return true;
  }

  ldout(cct, 30) << __func__ << ": searching extra secrets" << dendl;
  // 备用密钥环只补充主表中没有的实体。
  return extra_secrets->get_secret(name, secret);
}

// 查询实体在指定服务上的权限编码。
bool KeyServerData::get_caps(CephContext *cct, const EntityName& name,
			     const string& type, AuthCapsInfo& caps_info) const
{
  // 先关闭全权标记，具体操作范围交给服务解释。
  caps_info.allow_all = false;

  ldout(cct, 10) << "get_caps: name=" << name.to_str() << dendl;
  auto iter = secrets.find(name);
  // 主表已识别实体时不再合并备用来源的权限。
  if (iter != secrets.end()) {
    ldout(cct, 10) << "get_caps: num of caps=" << iter->second.caps.size() << dendl;
    // 按服务名查找，避免把另一类服务的规则写入票据。
    auto capsiter = iter->second.caps.find(type);
    // 未命中该服务时保留原缓冲区，返回真也不能据此认定已有对应权限。
    if (capsiter != iter->second.caps.end()) {
      caps_info.caps = capsiter->second;
    }
    return true;
  }

  // 主表无此实体才转交备用密钥环。
  return extra_secrets->get_caps(name, type, caps_info);
}

// 把单次认证变更编码为监视器可回放的增量。
void KeyServerData::Incremental::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  __u8 struct_v = 1;
  encode(struct_v, bl);
  // 用固定宽度的操作码区分后续负载。
  __u32 _op = (__u32)op;
  encode(_op, bl);
  // 轮换操作只携带轮换版本和服务表组成的块。
  if (op == AUTH_INC_SET_ROTATING) {
    encode(rotating_bl, bl);
  } else {
    // 其他操作统一编码名称和认证记录，即便删除时只需名称。
    encode(name, bl);
    encode(auth, bl);
  }
}

// 从监视器日志还原一条认证增量。
void KeyServerData::Incremental::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  __u8 struct_v;
  decode(struct_v, bl);
  __u32 _op;
  // 先取操作码，后续字段布局取决于它。
  decode(_op, bl);
  op = (IncrementalOp)_op;
  // 回放只接受已定义的操作范围。
  ceph_assert(op >= AUTH_INC_NOP && op <= AUTH_INC_SET_ROTATING);
  // 轮换块留到应用阶段再展开到数据库。
  if (op == AUTH_INC_SET_ROTATING) {
    decode(rotating_bl, bl);
  } else {
    // 非轮换操作按写入顺序恢复实体及其记录。
    decode(name, bl);
    decode(auth, bl);
  }
}

void KeyServerData::Incremental::dump(ceph::Formatter *f) const {
  f->dump_unsigned("op", op);
  f->dump_object("name", name);
  f->dump_object("auth", auth);
}

#undef dout_prefix
#define dout_prefix *_dout << "cephx keyserver: "
#define cct kscct.get()

// 持有运行上下文并将备用密钥环交给数据库查询路径。
KeyServer::KeyServer(CephContext *cct_, KeyRing *extra_secrets)
  : kscct(cct_),
    data(extra_secrets),
    lock{ceph::make_mutex("KeyServer::lock")}
{
}


// 启动入口只在锁内查看现有轮换状态，密钥由监视器另行补齐。
int KeyServer::start_server()
{
  std::scoped_lock l{lock};
  _dump_rotating_secrets();
  return 0;
}

void KeyServer::dump()
{
  _dump_rotating_secrets();
}

void KeyServer::_dump_rotating_secrets()
{
  ldout(cct, 30) << "_dump_rotating_secrets" << dendl;
  for (auto iter = data.rotating_secrets.begin();
       iter != data.rotating_secrets.end();
       ++iter) {
    RotatingSecrets& key = iter->second;
    for (auto mapiter = key.secrets.begin();
	 mapiter != key.secrets.end();
	 ++mapiter)
      ldout(cct, 30) << "service " << ceph_entity_type_name(iter->first)
	             << " id " << mapiter->first
	             << " key " << mapiter->second << dendl;
  }
}

// 为待提议的单个服务补齐前代、当前代和下一代密钥。
int KeyServer::_rotate_secret(uint32_t service_id, KeyServerData &pending_data)
{
  // 只修改候选表，首次遇到该服务时从空序列开始。
  RotatingSecrets& r = pending_data.rotating_secrets[service_id];
  int added = 0;
  // 本轮补齐使用同一时间基准。
  utime_t now = ceph_clock_now();

  double const auth_mon_ticket_ttl = cct->_conf.get_val<double>("auth_mon_ticket_ttl");
  double const auth_service_ticket_ttl= cct->_conf.get_val<double>("auth_service_ticket_ttl");
  // 外层持有 KeyServer 的锁，Monitor 再取 cipher_mutex 读取本次轮换的算法。
  auto const auth_service_cipher_key_type = get_service_cipher();
  auto auth_service_cipher = CryptoManager::get_key_type_name(auth_service_cipher_key_type);
  //const int auth_service_cipher_key_type = CryptoManager::get_key_type(auth_service_cipher);

  ldout(cct, 10) << __func__
          << ": auth_mon_ticket_ttl=" << auth_mon_ticket_ttl
          << ", auth_service_ticket_ttl=" << auth_service_ticket_ttl
          << ", auth_service_cipher=" << auth_service_cipher
          << ", service_id=" << service_id
          << dendl;;

  // AUTH 用监视器票据期限，其他类型用服务票据期限，单位均为秒。
  double ttl = service_id == CEPH_ENTITY_TYPE_AUTH ? auth_mon_ticket_ttl : auth_service_ticket_ttl;

  // 不足三代或当前代已到期时继续追加，每轮重新检查窗口。
  while (r.need_new_secrets(now)) {
    ExpiringCryptoKey ek;

    int key_type = auth_service_cipher_key_type;
    // 算法编号无效或未指定加密时回退到默认类型。
    if (key_type < 0 || key_type == CEPH_CRYPTO_NONE) {
      key_type = CEPH_CRYPTO_AES256KRB5;
    }

    // 为新版本生成独立密钥，此处未按生成返回值分支。
    generate_secret(ek.key, key_type);
    // 空序列以当前时间为首代期限的起点。
    if (r.empty()) {
      ek.expiration = now;
    } else {
      // 已有版本时先算出从现在起一个票据周期的时刻。
      utime_t next_ttl = now;
      next_ttl += ttl;
      // 以该时刻和最新版本到期时间中较晚者为基准。
      ek.expiration = std::max(next_ttl, r.next().expiration);
    }
    // 再延长一个周期，使新版本晚于前代到期。
    ek.expiration += ttl;
    // 分配递增编号，超出三代时由 add 淘汰最旧项。
    uint64_t secret_id = r.add(ek);
    ldout(cct, 10) << "_rotate_secret adding " << ceph_entity_type_name(service_id) << dendl;
    ldout(cct, 30) << "_rotate_secret adding " << ceph_entity_type_name(service_id)
	           << " id " << secret_id << " " << ek
	           << dendl;
    // 累加新增数量，让外层判断是否需要提交轮换更新。
    added++;
  }
  return added;
}

// 复制实体当前密钥供锁外使用。
bool KeyServer::get_secret(const EntityName& name, CryptoKey& secret) const
{
  // 查询与实体替换共用锁，返回时自动释放。
  std::scoped_lock l{lock};
  return data.get_secret(cct, name, secret);
}

// 获取挑战验证所需的完整实体记录。
bool KeyServer::get_auth(const EntityName& name, EntityAuth& auth) const
{
  // 持锁复制同一条记录中的当前密钥和候选密钥。
  std::scoped_lock l{lock};
  return data.get_auth(cct, name, auth);
}

// 按服务名称查询实体的权限。
bool KeyServer::get_caps(const EntityName& name, const string& type,
	      AuthCapsInfo& caps_info) const
{
  // 锁覆盖查找及权限缓冲区复制，防止同时删除实体。
  std::scoped_lock l{lock};

  return data.get_caps(cct, name, type, caps_info);
}

// 获取新票要使用的服务密钥、编号和时长。
bool KeyServer::get_service_secret(uint32_t service_id, CryptoKey& secret,
				   uint64_t& secret_id, double& ttl) const
{
  // 持锁选取同一轮换窗口内的密钥和有效期上限。
  std::scoped_lock l{lock};

  return data.get_service_secret(cct, service_id, secret, secret_id, ttl);
}

// 按已有票据中的服务类型和版本查询密钥。
bool KeyServer::get_service_secret(uint32_t service_id,
		uint64_t secret_id, CryptoKey& secret) const
{
  // 锁住查找和复制过程，防止轮换回放替换底层容器。
  std::scoped_lock l{lock};

  return data.get_service_secret(cct, service_id, secret_id, secret);
}

// 登记候选密钥已通过认证应答比对，供监视器后续处理。
void KeyServer::note_used_pending_key(const EntityName& name, const CryptoKey& key)
{
  // 与批量取走记录互斥，新登记只会落入其中一批。
  std::scoped_lock l(lock);
  // 同一实体重复登记时保留最后记录的密钥。
  used_pending_keys[name] = key;
}

// 向 AuthMonitor 移交自上次取走以来的候选密钥使用记录。
std::map<EntityName,CryptoKey> KeyServer::get_used_pending_keys()
{
  std::map<EntityName,CryptoKey> ret;
  // 锁内交换整张表，后续登记进入下一批，领导者仍要核对候选密钥才提议切换。
  std::scoped_lock l(lock);
  ret.swap(used_pending_keys);
  return ret;
}

void KeyServer::dump(Formatter *f) const
{
  f->dump_object("data", data);
}

std::list<KeyServer> KeyServer::generate_test_instances()
{
  std::list<KeyServer> ls;
  ls.emplace_back(nullptr, nullptr);
  return ls;
}

// 按算法生成随机密钥材料并记录创建时刻。
bool KeyServer::generate_secret(CryptoKey& secret, std::optional<int> key_type)
{
  // 未指定算法时采用默认密钥类型。
  int type = key_type.value_or(CEPH_CRYPTO_AES256KRB5);
  bufferptr bp;
  // 由密码管理器定位对应实现，找不到时返回失败。
  auto crypto = cct->get_crypto_manager()->get_handler(type);
  if (!crypto)
    return false;

  ldout(cct, 20) << __func__ << ": generating key type " << type << dendl;

  // 随机材料生成失败时不写入目标密钥。
  if (crypto->create(cct->random(), bp) < 0)
    return false;

  // 将类型、密钥字节和创建时间一起保存到输出对象。
  secret.set_secret(type, bp, ceph_clock_now());

  return true;
}

// 直接编码当前数据库，调用方负责协调并发写入。
void KeyServer::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  encode(data, bl);
}

// 从完整快照恢复密钥服务状态。
void KeyServer::decode(ceph::buffer::list::const_iterator& bl) {
  // 锁覆盖两张表的恢复，阻止并发查询读到混合版本。
  std::scoped_lock l{lock};
  using ceph::decode;
  decode(data, bl);
}

// 判断实体是否在受管理的主表中。
bool KeyServer::contains(const EntityName& name) const
{
  // 与增删实体的路径互斥，结果只反映此次查询。
  std::scoped_lock l{lock};

  return data.contains(name);
}

int KeyServer::encode_secrets(Formatter *f, stringstream *ds) const
{
  std::scoped_lock l{lock};
  auto mapiter = data.secrets_begin();

  if (mapiter == data.secrets_end())
    return -ENOENT;

  if (f)
    f->open_array_section("auth_dump");

  while (mapiter != data.secrets_end()) {
    const EntityName& name = mapiter->first;
    if (ds) {
      *ds << name.to_str() << std::endl;
      *ds << "\tkey: " << mapiter->second.key << std::endl;
    }
    if (f) {
      f->open_object_section("auth_entities");
      f->dump_string("entity", name.to_str());
      f->dump_stream("key") << mapiter->second.key;
      f->open_object_section("caps");
    }

    auto capsiter = mapiter->second.caps.begin();
    for (; capsiter != mapiter->second.caps.end(); ++capsiter) {
      // FIXME: need a const_iterator for bufferlist, but it doesn't exist yet.
      bufferlist *bl = const_cast<bufferlist*>(&capsiter->second);
      auto dataiter = bl->cbegin();
      string caps;
      using ceph::decode;
      decode(caps, dataiter);
      if (ds)
        *ds << "\tcaps: [" << capsiter->first << "] " << caps << std::endl;
      if (f)
        f->dump_string(capsiter->first.c_str(), caps);
    }
    if (f) {
      f->close_section(); // caps
      f->close_section(); // auth_entities
    }

    ++mapiter;
  }

  if (f)
    f->close_section(); // auth_dump
  return 0;
}

void KeyServer::encode_formatted(string label, Formatter *f, bufferlist &bl)
{
  ceph_assert(f != NULL);
  f->open_object_section(label.c_str());
  encode_secrets(f, NULL);
  f->close_section();
  f->flush(bl);
}

void KeyServer::encode_plaintext(bufferlist &bl)
{
  stringstream os;
  encode_secrets(NULL, &os);
  bl.append(os.str());
}

// 为 AuthMonitor 构造轮换增量，实际切换由提交后的回放完成。
bool KeyServer::prepare_rotating_update(bufferlist& rotating_bl, bool wipe)
{
  // 从读取当前版本到编码候选表一直持锁，避免与增量应用交错。
  std::scoped_lock l{lock};
  ldout(cct, 20) << __func__ << " before: data.rotating_ver=" << data.rotating_ver
		 << dendl;

  // 候选对象只用于轮换数据，不需要备用实体密钥环。
  KeyServerData pending_data(nullptr);
  // 在副本中预定下一版本，没有新增密钥时不发布。
  pending_data.rotating_ver = data.rotating_ver + 1;
  // 重建其他服务的密钥时仍需支持用旧 AUTH 票续领。
  if (wipe) {
    /* Always keep CEPH_ENTITY_TYPE_AUTH: existing auth service keys are needed
     * to renew tickets by daemons/clients and the only information in an old
     * ticket used is the global_id. Forging tickets is not a significant
     * concern. A stolen auth service key is not worthwhile since you would
     * be incaapable of generating useful service tickets with the associated
     * service key (e.g. "osd").
     */
    // 把现有 AUTH 序列带入待更新集合。
    RotatingSecrets& r = data.rotating_secrets[CEPH_ENTITY_TYPE_AUTH];
    pending_data.rotating_secrets[CEPH_ENTITY_TYPE_AUTH] = r;
  } else {
    // 常规轮换从全部现存版本开始，保留仍在窗口中的旧密钥。
    pending_data.rotating_secrets = data.rotating_secrets;
  }

  int added = 0;
  // 分别补齐五类服务的序列，汇总本轮新增数量。
  added += _rotate_secret(CEPH_ENTITY_TYPE_AUTH, pending_data);
  added += _rotate_secret(CEPH_ENTITY_TYPE_MON, pending_data);
  added += _rotate_secret(CEPH_ENTITY_TYPE_OSD, pending_data);
  added += _rotate_secret(CEPH_ENTITY_TYPE_MDS, pending_data);
  added += _rotate_secret(CEPH_ENTITY_TYPE_MGR, pending_data);
  // 所有服务均无需轮换时不生成增量。
  if (!added) {
    return false;
  }

  ldout(cct, 20) << __func__ << " after: pending_data.rotating_ver="
		 << pending_data.rotating_ver
		 << dendl;
  // 只输出轮换版本与候选集合，交由上层加入提议。
  pending_data.encode_rotating(rotating_bl);
  return true;
}

// 给指定守护进程封装它所属服务的多代密钥。
bool KeyServer::get_rotating_encrypted(const EntityName& name,
	bufferlist& enc_bl) const
{
  // 锁覆盖实体查找、轮换表读取和封装，期间主表密钥引用保持有效。
  std::scoped_lock l{lock};

  // 这里要求主表中存在实体，未命中时不查询备用密钥环。
  auto mapiter = data.find_name(name);
  if (mapiter == data.secrets_end())
    return false;

  // 使用该实体当前的长期密钥保护下发内容。
  const CryptoKey& specific_key = mapiter->second.key;

  // 从实体类型决定可领取的服务集合，缺少对应集合则失败。
  auto rotate_iter = data.rotating_secrets.find(name.get_type());
  if (rotate_iter == data.rotating_secrets.end())
    return false;

  // 连同历史版本一起下发，接收端可按旧票编号查找。
  RotatingSecrets secrets = rotate_iter->second;

  std::string error;
  // 使用轮换密钥包专用用途编码，封装失败向请求处理器返回假。
  if (encode_encrypt(cct, secrets, specific_key, CEPHX_KEY_USAGE_ROTATING_SECRET, enc_bl, error))
    return false;

  return true;
}

// 在调用方已持锁时按服务类型读取权限。
bool KeyServer::_get_service_caps(const EntityName& name, uint32_t service_id,
				  AuthCapsInfo& caps_info) const
{
  // 将服务编号映射为实体权限表使用的名字。
  string s = ceph_entity_type_name(service_id);

  // 透传实体查询结果，是否有具体权限由调用方继续判断。
  return data.get_caps(cct, name, s, caps_info);
}

// 向未持有数据库锁的认证处理器提供服务权限。
bool KeyServer::get_service_caps(const EntityName& name, uint32_t service_id,
				 AuthCapsInfo& caps_info) const
{
  // 锁内调用不重复取锁的查询函数，返回后释放。
  std::scoped_lock l{lock};
  return _get_service_caps(name, service_id, caps_info);
}


// 根据父票身份及目标服务参数生成一次会话的签票材料。
int KeyServer::_build_session_auth_info(uint32_t service_id,
					const AuthTicket& parent_ticket,
                                        std::optional<int> key_type,
					CephXSessionAuthInfo& info,
					double ttl)
{
  // 标出目标服务并继承父票中的实体名与全局编号。
  info.service_id = service_id;
  info.ticket = parent_ticket;
  // 从当前时刻重新计算子票期限，同时保留发给客户端的相对时长。
  info.ticket.init_timestamps(ceph_clock_now(), ttl);
  info.validity.set_from_double(ttl);

  /* The session key cipher must be supported by both the requesting client and
   * the target service. During rolling upgrades, services are typically
   * upgraded before external clients, but internal cluster daemons (such as
   * the mgr) acting as RADOS clients may be upgraded before target services
   * (such as osd). Therefore, we select the minimum (lowest common
   * denominator) of the client's key type and the target service's rotating
   * secret key type. This is also (even more) important to consider rolling
   * upgrades of service daemons where two OSD or two MDS need to talk to each
   * other.
   */
  // 取两端算法编号中较小者，未给客户端类型时直接沿用服务密钥类型。
  int ktype = std::min<int>(key_type.value_or(info.service_secret.get_type()),
                            info.service_secret.get_type());

  // 新会话单独生成密钥，服务轮换密钥只用于封装票据。
  generate_secret(info.session_key, ktype);

  /* N.B.: the Monitor special cases cap retrieval via a call to
   * CephxServiceHandler::handle_request which fills in the
   * Connection::peer_caps_info. This lets the Monitor always use the latest
   * up-to-date mon caps for the entity but it's an unfortunate divergence in
   * behavior.
   */
  // 以签票时查到的目标服务权限填票，服务端验票时读取这份副本。
  string s = ceph_entity_type_name(service_id);
  // 实体查询失败返回 EINVAL，查到实体仍可能没有该服务的权限项。
  if (!data.get_caps(cct, info.ticket.name, s, info.ticket.caps)) {
    return -EINVAL;
  }
  return 0;
}

// 为普通服务选取当前签票密钥后构造会话信息。
int KeyServer::build_session_auth_info(uint32_t service_id,
				       const AuthTicket& parent_ticket,
                                       std::optional<int> key_type,
				       CephXSessionAuthInfo& info)
{
  double ttl;
  // 取不到轮换密钥时以 EACCES 告知上层该服务无法签票。
  if (!get_service_secret(service_id, info.service_secret, info.secret_id,
			  ttl)) {
    return -EACCES;
  }

  // 取钥函数已释放锁，此处重新加锁查询权限，两次读取可跨越一次更新。
  std::scoped_lock l{lock};
  // 把选钥时计算的有效秒数沿用到票据时间戳。
  return _build_session_auth_info(service_id, parent_ticket,
                                  key_type, info, ttl);
}

// 为已指定服务密钥的调用方构造会话信息。
int KeyServer::build_session_auth_info(uint32_t service_id,
				       const AuthTicket& parent_ticket,
				       const CryptoKey& service_secret,
				       uint64_t secret_id,
                                       std::optional<int> key_type,
				       CephXSessionAuthInfo& info)
{
  // 保留调用方指定的密钥及编号，监视器之间以无符号最大值标识通用密钥。
  info.service_secret = service_secret;
  info.secret_id = secret_id;

  // 持锁读取权限并填票，此路径无需再查轮换表。
  std::scoped_lock l{lock};
  // 显式密钥路径直接使用配置的服务票据有效秒数。
  double const auth_service_ticket_ttl= cct->_conf.get_val<double>("auth_service_ticket_ttl");
  return _build_session_auth_info(service_id, parent_ticket, key_type, info, auth_service_ticket_ttl);
}

