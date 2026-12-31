// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#pragma once

#include "MDSContext.h"
#include "MDSRank.h"
#include "msg/Message.h"

// 等待条件满足后重新分发原消息，适用于尚未建立请求对象的入口。
class C_MDS_RetryMessage : public MDSInternalContext {
public:
  // 复制消息引用，使原分发栈返回后消息仍可供重试。
  C_MDS_RetryMessage(MDSRank *mds, const cref_t<Message> &m)
    : MDSInternalContext(mds), m(m) {}
  // 唤醒结果不作为客户端应答码，重新进入处理函数判断当前状态。
  void finish(int r) override {
    // 例如根缓存打开后，原客户端消息会重新检查会话是否仍然有效。
    get_mds()->retry_dispatch(m);
  }
protected:
  // 持有只读消息引用直到回调销毁。
  cref_t<Message> m;
};

// 供缓存查找按需创建等待者，同一工厂可为原消息生成独立回调。
class CF_MDS_RetryMessageFactory : public MDSContextFactory {
public:
  // 工厂先保留消息，只有确实需要等待时才分配回调。
  CF_MDS_RetryMessageFactory(MDSRank *mds, const cref_t<Message> &m)
    : mds(mds), m(m) {}

  // 每次构造独立的一次性对象，等待者无需保留工厂本身。
  MDSContext *build() {
    return new C_MDS_RetryMessage(mds, m);
  }
private:
  // 借用负责重新分发消息的秩。
  MDSRank *mds;
  // 每个新等待者都会取得自己的消息引用。
  cref_t<Message> m;
};
