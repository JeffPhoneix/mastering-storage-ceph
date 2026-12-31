// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Portions Copyright (C) 2013 CohortFS, LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef SIMPLE_POLICY_MESSENGER_H
#define SIMPLE_POLICY_MESSENGER_H

#include "Messenger.h"
#include "Policy.h"

// 为异步消息端点实现按对端类型选择策略的接口。
class SimplePolicyMessenger : public Messenger
{
private:
  /// lock protecting policy
  // 策略读取和整项替换共用此锁，锁不覆盖连接后续使用限流器的过程。
  ceph::mutex policy_lock =
    ceph::make_mutex("SimplePolicyMessenger::policy_lock");
  // entity_name_t::type -> Policy
  // 每个消息端点独立维护默认策略和类型覆盖项。
  ceph::net::PolicySet<Throttle> policy_set;

public:

  // 基类初始化本端身份，策略表从默认构造的策略开始。
  SimplePolicyMessenger(CephContext *cct, entity_name_t name)
    : Messenger(cct, name)
    {
    }

    /**
   * Get the Policy associated with a type of peer.
   * @param t The peer type to get the default policy for.
   *
   * @return A const Policy reference.
   */
  // 按值返回生效策略，连接不会长期持有表中条目的引用。
  Policy get_policy(int t) override {
    // 查找和复制都在锁内完成，避免与整项替换交错。
    std::lock_guard l{policy_lock};
    return policy_set.get(t);
  }

  // 读取未指定对端类型时使用的默认策略副本。
  Policy get_default_policy() override {
    // 与默认策略更新互斥，复制完成后才释放锁。
    std::lock_guard l{policy_lock};
    return policy_set.get_default();
  }

  /**
   * Set a policy which is applied to all peers who do not have a type-specific
   * Policy.
   * This is an init-time function and cannot be called after calling
   * start() or bind().
   *
   * @param p The Policy to apply.
   */
  // 初始化阶段为未单独配置的对端指定统一规则。
  void set_default_policy(Policy p) override {
    // 锁住默认项，避免读者取得仅更新部分字段的策略。
    std::lock_guard l{policy_lock};
    policy_set.set_default(p);
  }
  /**
   * Set a policy which is applied to all peers of the given type.
   * This is an init-time function and cannot be called after calling
   * start() or bind().
   *
   * @param type The peer type this policy applies to.
   * @param p The policy to apply.
   */
  // 初始化阶段按实体类型安装完整覆盖项。
  void set_policy(int type, Policy p) override {
    // 插入或替换期间禁止其他线程同时查表。
    std::lock_guard l{policy_lock};
    policy_set.set(type, p);
  }

  /**
   * Set a Throttler which is applied to all Messages from the given
   * type of peer.
   * This is an init-time function and cannot be called after calling
   * start() or bind().
   *
   * @param type The peer type this Throttler will apply to.
   * @param t The Throttler to apply. The messenger does not take
   * ownership of this pointer, but you must not destroy it before
   * you destroy messenger.
   */
  // 借用调用者的限流器，已复制出去的策略不会随指针替换而更新。
  void set_policy_throttlers(int type,
			     Throttle* byte_throttle,
			     Throttle* msg_throttle) override {
    // 从查找到两次指针赋值都持锁，读者只能复制到更新前或更新后的组合。
    std::lock_guard l{policy_lock};
    // 若类型没有专用条目，这次修改会影响所有沿用默认策略的类型。
    policy_set.set_throttlers(type, byte_throttle, msg_throttle);
  }

}; /* SimplePolicyMessenger */

#endif /* SIMPLE_POLICY_MESSENGER_H */
