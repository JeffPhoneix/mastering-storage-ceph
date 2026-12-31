// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*- 
// vim: ts=8 sw=2 smarttab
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

#include "Auth.h"
#include "common/ceph_json.h"
#include "common/Formatter.h"

// 把长期密钥、分服务权限和待切换密钥写入同一实体记录。
void EntityAuth::encode(ceph::buffer::list& bl) const {
  // 第三版在旧布局尾部追加待切换密钥。
  __u8 struct_v = 3;
  using ceph::encode;
  encode(struct_v, bl);
  // 保留第二版引入的八字节用户标识槽位，统一写默认值。
  encode((uint64_t)CEPH_AUTH_UID_DEFAULT, bl);
  // 先写现用密钥，再按服务名保存各自的权限载荷。
  encode(key, bl);
  encode(caps, bl);
  // 即使没有待切换密钥，第三版也写入空密钥编码。
  encode(pending_key, bl);
}

// 按记录版本推进迭代器，旧版本没有的字段不会被覆盖。
void EntityAuth::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  __u8 struct_v;
  // 先取版本，确定密钥前后的兼容字段。
  decode(struct_v, bl);
  // 第一版紧跟密钥，只有后续版本需要跨过旧用户标识。
  if (struct_v >= 2) {
    uint64_t old_auid;
    // 读入局部变量即可，实体记录不再保留此值。
    decode(old_auid, bl);
  }
  // 所有版本都按相同次序恢复密钥和权限表。
  decode(key, bl);
  decode(caps, bl);
  // 复用对象读取旧记录时，这里不会主动清空原有的 pending_key。
  if (struct_v >= 3) {
    decode(pending_key, bl);
  }
}

void EntityAuth::dump(ceph::Formatter *f) const {
  f->dump_object("key", key);
  f->dump_object("pending_key", pending_key);
  f->open_array_section("caps");
  for (auto const& [entity, cap] : caps) {
    f->open_object_section("cap");
    f->dump_string("service_name", entity);
    f->dump_string("access_spec", cap.to_str());
    f->close_section();
  }
  f->close_section();
}

std::list<EntityAuth> EntityAuth::generate_test_instances() {
  std::list<EntityAuth> ls;
  ls.emplace_back();
  return ls;
}

std::ostream& operator<<(std::ostream& out, const EntityAuth& a)
{
  out << "auth(key=" << a.key;
  if (!a.pending_key.empty()) {
    out << " pending_key=" << a.pending_key;
  }
  out << ")";
  return out;
}

// 把全权标志和服务专用权限分开编码。
void AuthCapsInfo::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  __u8 struct_v = 1;
  encode(struct_v, bl);
  // 将布尔值固定为一个字节，避免依赖本机类型布局。
  __u8 a = (__u8)allow_all;
  encode(a, bl);
  // 原样传递权限缓冲区，留给目标服务解析。
  encode(caps, bl);
}

// 还原票据内的授权信息，解码本身不执行权限检查。
void AuthCapsInfo::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  __u8 struct_v;
  // 消耗版本字节，当前实现按同一布局继续读取。
  decode(struct_v, bl);
  __u8 a;
  // 线上标志只占一个字节，非零值转为真。
  decode(a, bl);
  allow_all = (bool)a;
  // 保留服务权限载荷供会话建立时使用。
  decode(caps, bl);
}

void AuthCapsInfo::dump(ceph::Formatter *f) const {
  f->dump_bool("allow_all", allow_all);
  encode_json("caps", caps, f);
  f->dump_unsigned("caps_len", caps.length());
}

std::list<AuthCapsInfo> AuthCapsInfo::generate_test_instances() {
  std::list<AuthCapsInfo> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().allow_all = true;
  ls.emplace_back();
  ls.back().caps.append("foo");
  ls.back().caps.append("bar");
  return ls;
}

// 写出票据主体，外层协议另行封装会话密钥。
void AuthTicket::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  // 第二版在实例编号之后留有旧用户标识。
  __u8 struct_v = 2;
  encode(struct_v, bl);
  // 实体名标识主体，全局编号区分同名实例。
  encode(name, bl);
  encode(global_id, bl);
  // 即使读入过旧票据的 auid，重新编码也只写默认值。
  encode((uint64_t)CEPH_AUTH_UID_DEFAULT, bl);
  // 起止时间均为绝对时间，接收方无需重新计算寿命。
  encode(created, bl);
  encode(expires, bl);
  // 将目标服务的权限与票据标志随身份一起传递。
  encode(caps, bl);
  encode(flags, bl);
}

// 读取票据字段，调用方仍需验证票据才能采用其中的权限。
void AuthTicket::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  __u8 struct_v;
  decode(struct_v, bl);
  // 先恢复主体与实例，确保后续字段从正确位置开始读取。
  decode(name, bl);
  decode(global_id, bl);
  // 第一版没有 auid，直接从当前位置读取签发时间。
  if (struct_v >= 2) {
    decode(auid, bl);
  }
  // 还原有效期边界，此处不与本地时钟比较。
  decode(created, bl);
  decode(expires, bl);
  // 读取权限和标志后迭代器停在票据主体之后。
  decode(caps, bl);
  decode(flags, bl);
}

void AuthTicket::dump(ceph::Formatter *f) const {
  f->dump_object("name", name);
  f->dump_unsigned("global_id", global_id);
  f->dump_stream("created") << created;
  f->dump_stream("expires") << expires;
  f->dump_object("caps", caps);
  f->dump_unsigned("flags", flags);
}

std::list<AuthTicket> AuthTicket::generate_test_instances() {
  std::list<AuthTicket> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().name.set_id("client.123");
  ls.back().global_id = 123;
  ls.back().init_timestamps(utime_t(123, 456), 7);
  ls.back().caps.caps.append("foo");
  ls.back().caps.caps.append("bar");
  ls.back().flags = 0x12345678;
  return ls;
}

void ExpiringCryptoKey::dump(ceph::Formatter *f) const {
  f->dump_object("key", key);
  f->dump_stream("expiration") << expiration;
}

std::list<ExpiringCryptoKey> ExpiringCryptoKey::generate_test_instances() {
  std::list<ExpiringCryptoKey> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().key.set_secret(
    CEPH_CRYPTO_AES, bufferptr("1234567890123456", 16), utime_t(123, 456));
  return ls;
}

std::ostream& operator<<(std::ostream& out, const ExpiringCryptoKey& c)
{
  return out << c.key << " expires " << c.expiration;
}

// 保存整组轮换密钥和分配编号的进度。
void RotatingSecrets::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  __u8 struct_v = 1;
  encode(struct_v, bl);
  // 映射保留每个密钥的编号和到期时间。
  encode(secrets, bl);
  // 单独保存已分配的最大编号，清空映射后也能接续编号。
  encode(max_ver, bl);
}

// 恢复轮换窗口，保持已有票据引用的密钥编号不变。
void RotatingSecrets::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  __u8 struct_v;
  // 读取格式版本后再按编号重建映射。
  decode(struct_v, bl);
  decode(secrets, bl);
  // 后续新增密钥从保存的最大编号继续递增。
  decode(max_ver, bl);
}
  
void RotatingSecrets::dump(ceph::Formatter *f) const {
  f->dump_int("max_ver", max_ver);
  f->open_array_section("keys");
  for (const auto& [id, key] : secrets) {
    f->open_object_section("secret");
    f->dump_int("id", id);
    f->dump_object("expiring_key", key);
    f->close_section();
  }
  f->close_section();
}

std::list<RotatingSecrets> RotatingSecrets::generate_test_instances() {
  std::list<RotatingSecrets> ls;
  ls.emplace_back();
  ls.emplace_back();
  ExpiringCryptoKey eck{};
  ls.back().add(eck);
  return ls;
}
