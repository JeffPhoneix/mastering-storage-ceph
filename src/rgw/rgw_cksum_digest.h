// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <variant>
#include "common/ceph_crypto.h"
#include "rgw_blake3_digest.h"
#include "rgw_crc_digest.h"
#include "rgw_xxh_digest.h"

#include "rgw_cksum.h"

namespace rgw { namespace cksum {

  // 统一上传数据流和分段摘要合并所需的增量计算接口。
  class Digest {
  public:
    // 重新开始累计，丢弃此前输入对状态的影响。
    virtual void Restart() = 0;
    // 追加连续内存中的指定字节数，输入允许包含零字节。
    virtual void Update (const unsigned char *input, size_t length) = 0;
    // 按缓冲链的逻辑顺序追加所有有效数据。
    virtual void Update(const ceph::buffer::list& bl) = 0;
    // 由调用方提供足以容纳当前算法输出的内存。
    virtual void Final (unsigned char *digest) = 0;
    // 通过统一接口析构时也要释放具体算法的状态。
    virtual ~Digest() {}
  };

  // 以值成员包装不同算法，使它们都能接收 Ceph 缓冲链。
  template<class T>
  class TDigest : public Digest
  {
    // 一次计算的中间状态由该实例持有。
    T d;
  public:
    // 默认构造底层算法，为第一批输入准备状态。
    TDigest() {}
    // 移动包装器时用源实例的底层对象构造新成员。
    TDigest(TDigest&& rhs) noexcept
      : d(std::move(rhs.d))
    {}
    // 复用包装器时由具体算法恢复自己的初始状态。
    void Restart() override { d.Restart(); }
    // 连续数据可直接按字节长度交给算法，无需构造缓冲链。
    void Update(const unsigned char* data, size_t len) override {
      d.Update(data, len);
    }
    // 分段读取避免为摘要计算合并整条缓冲链。
    void Update(const ceph::buffer::list& bl) {
      // 每轮延续上一段的状态，空链不会更新算法。
      for (auto& p : bl.buffers()) {
	// 只读当前片段的有效字节，保留片段间的先后次序。
	d.Update((const unsigned char *)p.c_str(), p.length());
      }
    }
    // 由具体算法决定输出宽度和字节排列。
    void Final(unsigned char* digest) override {
      d.Final(digest);
    }
  };

  // BLAKE3 使用 RGW 的实现，输出占用三十二字节。
  typedef TDigest<rgw::digest::Blake3> Blake3;
  // 普通 CRC32 与下方的 CRC32C 同宽但算法不同。
  typedef TDigest<rgw::digest::Crc32> Crc32;
  // CRC32C 单独包装，避免按输出长度误选普通 CRC32。
  typedef TDigest<rgw::digest::Crc32c> Crc32c;
  // XXHASH3 对应 XXH3 的六十四位结果。
  typedef TDigest<rgw::digest::XXHash3> XXHash3;
  // SHA 系列使用 Ceph 提供的摘要实现，分别输出二十、三十二和六十四字节。
  typedef TDigest<ceph::crypto::SHA1> SHA1;
  typedef TDigest<ceph::crypto::SHA256> SHA256;
  typedef TDigest<ceph::crypto::SHA512> SHA512;
  // NVMe 校验使用八字节 CRC，合并时也需按此宽度取值。
  typedef TDigest<rgw::digest::Crc64Nvme> Crc64Nvme;
  // 这里的 MD5 作为校验算法参与分派，独立于上传操作的 ETag 计算。
  typedef TDigest<ceph::crypto::MD5> MD5;
  // XXHASH64 与 XXHASH3 都输出八字节，各自保留独立算法状态。
  typedef TDigest<rgw::digest::XXHash64> XXHash64;
  // XXHASH128 使用十六字节的结果空间。
  typedef TDigest<rgw::digest::XXHash128> XXHash128;

  // 变体直接持有唯一活动的算法实例，默认空分支表示没有算法。
  typedef std::variant<std::monostate,
		       Blake3,
		       Crc32,
		       Crc32c,
		       XXHash3,
		       SHA1,
		       SHA256,
		       SHA512,
		       Crc64Nvme,
		       MD5,
		       XXHash64,
		       XXHash128> DigestVariant;

  // 访问当前活动分支，把不同包装器统一为借用的 Digest 指针。
  struct get_digest_ptr
  {
    // 访问器自身不保存状态，每次访问由变体提供对象。
    get_digest_ptr() {};
    // 空分支没有可更新的摘要状态。
    Digest* operator()(const std::monostate& b) const { return nullptr; }
    // 各具体重载都取变体中现有对象的地址，后续更新会作用于同一实例。
    Digest* operator()(Blake3& digest) const { return &digest; }
    Digest* operator()(Crc32& digest) const { return &digest; }
    Digest* operator()(Crc32c& digest) const { return &digest; }
    Digest* operator()(XXHash3& digest) const { return &digest; }
    Digest* operator()(SHA1& digest) const { return &digest; }
    Digest* operator()(SHA256& digest) const { return &digest; }
    Digest* operator()(SHA512& digest) const { return &digest; }
    Digest* operator()(Crc64Nvme& digest) const { return &digest; }
    Digest* operator()(MD5& digest) const { return &digest; }
    Digest* operator()(XXHash64& digest) const { return &digest; }
    Digest* operator()(XXHash128& digest) const { return &digest; }
  };

  // 变体被销毁或替换活动对象后，调用者不能继续使用原指针。
  static inline Digest* get_digest(DigestVariant& ev)
  {
    // 由活动类型选择重载，无需假设变体下标与算法枚举一致。
    return std::visit(get_digest_ptr{}, ev);
  }

  // 根据解析后的算法创建新状态，供单次上传或分段合并独占。
  static inline DigestVariant digest_factory(const Type cksum_type)
  {
    switch (cksum_type) {
    // RGW 扩展算法同样通过统一接口参与流式计算。
    case Type::blake3:
      return Blake3();
      break;
    // SHA256 在此用于内容校验，请求签名另由认证流程处理。
    case Type::sha256:
      return SHA256();
      break;
    // 两种四字节 CRC 分别绑定各自的更新规则。
    case Type::crc32:
      return Crc32();
      break;
    case Type::crc32c:
      return Crc32c();
      break;
    // 八字节 CRC 必须与分段合并时的 NVMe 算法一致。
    case Type::crc64nvme:
      return Crc64Nvme();
      break;
    // 选择 XXH3 的六十四位实现，区别于后面的 XXHASH64。
    case Type::xxhash3:
      return XXHash3();
      break;
    // SHA512 的输出占满 Cksum 的固定摘要数组。
    case Type::sha512:
      return SHA512();
      break;
    // SHA1 计算二十字节，输出时只取该长度。
    case Type::sha1:
      return SHA1();
      break;
    // 显式选择 MD5 才使用此分支。
    case Type::md5:
      return MD5();
      break;
    // 传统的六十四位 xxHash 使用独立实现。
    case Type::xxhash64:
      return XXHash64();
      break;
    // 一百二十八位变体保留完整的十六字节输出。
    case Type::xxhash128:
      return XXHash128();
      break;
    // 未指定算法和枚举上界都没有可执行的摘要实现。
    case Type::none:
    case Type::COUNT:
      break;
    };
    // 空变体经 get_digest 访问时返回空指针。
    return std::monostate();
  } /* digest_factory */

  // 把累计状态写入带算法类型的结果，调用方需保证类型与实例一致。
  static inline Cksum finalize_digest(Digest* digest, Type type)
  {
    // 构造时先设置类型和默认版本位，摘要字节尚未填入。
    Cksum cksum(type);
    // 空指针会跳过输出，返回对象不代表已计算出全零摘要。
    if (digest) {
      auto data = cksum.digest.data();
      // 直接填入结果数组，省去中间文本编码。
      digest->Final(data);
    }
    return cksum;
  }

}} /* namespace */
