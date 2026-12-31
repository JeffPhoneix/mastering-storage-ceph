// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#pragma once

#include "MDCache.h"
#include "MDSContext.h"

// 等待条件满足后，用原请求重新进入 MDCache 分派，重新检查当前状态。
class C_MDS_RetryRequest : public MDSInternalContext {
  // 保存负责分派的缓存实例，回调运行期间由所属 MDS 维持其生命周期。
  MDCache *cache;
  // 等待队列通过强引用保留请求，即使请求已清理，回调仍可检查其状态。
  MDRequestRef mdr;
 public:
  // 绑定缓存所属的 MDS，传入的请求必须有效，完成时会先递增重试次数。
  C_MDS_RetryRequest(MDCache *c, const MDRequestRef& r) :
    MDSInternalContext(c->mds), cache(c), mdr(r) {}
  // 完成参数不直接作为应答码，重新分派时 MDCache 会跳过已标为 dead 的请求。
  void finish(int r) override;
};

// 路径遍历真正需要等待时才构造回调，避免同步命中也释放已有锁。
class CF_MDS_RetryRequestFactory : public MDSContextFactory {
public:
  // 最后一个参数决定创建回调前是否撤销本轮持锁和本地权威固定。
  CF_MDS_RetryRequestFactory(MDCache *cache, const MDRequestRef& mdr, bool dl) :
    mdcache(cache), mdr(mdr), drop_locks(dl) {}
  // 每次创建独立回调交给等待方，重试仍使用同一请求。
  MDSContext *build() override;
private:
  // 用同一个缓存实例访问 Locker 并安排后续分派。
  MDCache *mdcache;
  // 从工厂创建到回调接手期间保持请求存活。
  MDRequestRef mdr;
  // 为真时先放锁再释放本地权威固定，为假时工厂保留两者。
  bool drop_locks;
};
