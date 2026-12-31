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

#ifndef CEPH_ROTATINGKEYRING_H
#define CEPH_ROTATINGKEYRING_H

#include "common/ceph_mutex.h"
#include "auth/Auth.h"
#include "include/common_fwd.h"

/*
 * mediate access to a service's keyring and rotating secrets
 */

// 长期凭据由外部密钥环持有，这里只保存指针。
class KeyRing;

// 为一种服务提供统一取钥入口，区分按实体查长期密钥和按票据版本查轮换密钥。
class RotatingKeyRing : public KeyStore {
  // 借用进程上下文，析构时仍用它记录日志。
  CephContext *cct;
  // MonClient 传入本模块的实体类型，限制轮换密钥可供哪个服务查询。
  uint32_t service_id;
  // 按版本号保存带到期时间的服务密钥，正常窗口包含上一把、当前和下一把。
  RotatingSecrets secrets;
  // 借用 MonClient 管理的实体密钥环，不随轮换应答替换。
  KeyRing *keyring;
  // 串行化整组替换、刷新判断和取钥，直接访问底层表或调用 wipe 不会自动取此锁。
  mutable ceph::mutex lock;

public:
  // 绑定服务类型和已有实体密钥环，初始轮换表为空。
  RotatingKeyRing(CephContext *cct_, uint32_t s, KeyRing *kr);
  // 只释放自身成员，外部上下文和实体密钥环仍归调用方管理。
  ~RotatingKeyRing() override;

  // 只判断三把轮换密钥是否齐备，不检查到期时间。
  bool need_new_secrets() const;
  // 另以调用方给出的绝对时间为界，当前密钥在该时刻或之前到期也需刷新。
  bool need_new_secrets(utime_t now) const;
  // 接收已解出的整组密钥，替换后不保留旧表独有的版本。
  void set_secrets(RotatingSecrets&& s);
  void dump_rotating() const;
  // 调用方需协调并发访问，清空范围仅限轮换表中的密钥条目。
  void wipe();
  // 按实体名转查长期凭据，不使用轮换版本号。
  bool get_secret(const EntityName& name, CryptoKey& secret) const override;
  // 只在服务类型和密钥版本都命中时写入输出，失败时不回退到其他版本。
  bool get_service_secret(uint32_t service_id, uint64_t secret_id,
			  CryptoKey& secret) const override;
  // 返回借用指针，直接使用它时调用方自行保证生命周期和访问同步。
  KeyRing *get_keyring();
};

#endif
