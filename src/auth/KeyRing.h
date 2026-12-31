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

#ifndef CEPH_KEYRING_H
#define CEPH_KEYRING_H

#include "auth/Auth.h"
#include "include/common_fwd.h"

#include <string_view>

// 按实体名保存长期凭据和权限，供认证处理器通过 KeyStore 取钥。
class KeyRing : public KeyStore {
  // 同一实体只有一条记录，当前密钥、待启用密钥和各服务的权限共用此索引。
  std::map<EntityName, EntityAuth> keys;

  // 应用一个已规范化的配置项，调用方在同一实体段内复用 caps 累积各服务权限。
  int set_modifier(std::string_view type, std::string_view val, EntityName& name, std::map<std::string, ceph::buffer::list>& caps);
public:
  // 此处仅声明明文解码接口，文件加载实际调用下方的 decode。
  void decode_plaintext(ceph::buffer::list::const_iterator& bl);
  /* Create a KeyRing from a Ceph context.
   * We will use the configuration stored inside the context. */
  // 按 key、keyfile、keyring 的顺序选首个非空配置，失败时向调用方提供的流写入原因并返回负错误码。
  int from_ceph_context(CephContext* cct, std::ostream* os);

  // 返回内部表的可写引用，调用方遍历或修改期间需自行协调其他访问。
  std::map<EntityName, EntityAuth>& get_keys() { return keys; }  // yuck

  // 从指定文件向当前表加载实体，解析失败时已写入的字段可能保留。
  int load(CephContext *cct, const std::string &filename);
  // 向指定流写出含密钥的分段文本，供明文编码复用。
  void print(std::ostream& out);

  // accessors
  // 只判断实体是否建档，即使仅设置了权限也会命中。
  bool exists(const EntityName& name) const {
    auto p = keys.find(name);
    return p != keys.end();
  }
  // 命中时复制完整记录，调用方可独立修改副本。
  bool get_auth(const EntityName& name, EntityAuth &a) const {
    std::map<EntityName, EntityAuth>::const_iterator k = keys.find(name);
    // 查无实体时保留调用方原有的输出值。
    if (k == keys.end())
      return false;
    a = k->second;
    return true;
  }
  // 返回值表示实体是否存在，调用方若要求非空密钥还需另行检查。
  bool get_secret(const EntityName& name, CryptoKey& secret) const override {
    std::map<EntityName, EntityAuth>::const_iterator k = keys.find(name);
    // 未命中时不创建记录，也不改写输出密钥。
    if (k == keys.end())
      return false;
    // 认证使用当前密钥，待启用密钥不会自动补位。
    secret = k->second.key;
    return true;
  }
  // 本表没有按服务和版本建立的轮换索引，此类查询交给 RotatingKeyRing。
  bool get_service_secret(uint32_t service_id, uint64_t secret_id,
			  CryptoKey& secret) const override {
    return false;
  }
  // 返回值仅指示实体是否存在，不能据此判定该实体拥有指定服务的权限。
  bool get_caps(const EntityName& name,
		const std::string& type, AuthCapsInfo& caps) const {
    std::map<EntityName, EntityAuth>::const_iterator k = keys.find(name);
    // 实体不存在才报告查询失败。
    if (k == keys.end())
      return false;
    // 按服务名查找编码后的权限串，缺项时输出保持原值。
    std::map<std::string,ceph::buffer::list>::const_iterator i = k->second.caps.find(type);
    if (i != k->second.caps.end()) {
      // 只更新权限载荷，保留 AuthCapsInfo 中其余标志。
      caps.caps = i->second;
    }
    return true;
  }
  // 统计实体数，同一实体的两把密钥只占一条记录。
  size_t size() const {
    return keys.size();
  }

  // modifiers
  // 整条写入，已有同名记录的权限和密钥也随之替换。
  void add(const EntityName& name, const EntityAuth &a) {
    keys[name] = a;
  }
  // 仅用当前密钥重建记录，不继承旧权限或待启用密钥。
  void add(const EntityName& name, const CryptoKey &k) {
    EntityAuth a;
    a.key = k;
    keys[name] = a;
  }
  // 用一对密钥重建记录，权限表从空开始。
  void add(const EntityName& name, const CryptoKey &k, const CryptoKey &pk) {
    EntityAuth a;
    a.key = k;
    // 第二把密钥单独保存，尚未成为 get_secret 的返回值。
    a.pending_key = pk;
    keys[name] = a;
  }
  // 连同权限删除整个实体，名称不存在时表不变。
  void remove(const EntityName& name) {
    keys.erase(name);
  }
  // 替换该实体的整张权限表，保留已有密钥，实体缺失时建档。
  void set_caps(const EntityName& name, std::map<std::string, ceph::buffer::list>& caps) {
    keys[name].caps = caps;
  }
  // 按需建档并只写当前密钥，使同段其他字段可先于它解析。
  void set_key(EntityName& ename, CryptoKey& key) {
    keys[ename].key = key;
  }
  // 按需建档并只写待启用密钥，保留当前认证所用的值。
  void set_pending_key(EntityName& ename, CryptoKey& key) {
    keys[ename].pending_key = key;
  }
  // 合入来源表，重名时以来源记录为准，来源表保持不变。
  void import(CephContext *cct, KeyRing& other);

  // decode as plaintext
  // 将迭代器余下的全部内容当作一个密钥环，格式错误通过异常上报。
  void decode(ceph::buffer::list::const_iterator& bl);

  // 在输出缓冲区末尾追加可供 decode 解析的配置文本。
  void encode_plaintext(ceph::buffer::list& bl);
  // 以 label 命名实体数组，调用方提供格式化器和接收结果的缓冲区。
  void encode_formatted(std::string label, ceph::Formatter *f, ceph::buffer::list& bl);
};

// don't use WRITE_CLASS_ENCODER macro because we don't have an encode
// macro.  don't juse encode_plaintext in that case because it is not
// wrappable; it assumes it gets the entire ceph::buffer::list.
// 通用解码入口沿用成员函数的消费范围，调用方需先隔离后续数据。
static inline void decode(KeyRing& kr, ceph::buffer::list::const_iterator& p) {
  kr.decode(p);
}

#endif
