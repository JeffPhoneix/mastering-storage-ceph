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

#ifndef CEPH_OSD_OBJECTVERSIONER_H
#define CEPH_OSD_OBJECTVERSIONER_H

// 这里只声明单个对象的版本接口，主 PG 在 prepare_transaction 中另行取得日志版本。
class ObjectVersioner {
 public:
  // 各方法围绕同一个物理对象标识查询或调整版本。
  pobject_t oid;

  // 调用方提供接收版本号的列表，接口未约定排列顺序。
  void get_versions(list<version_t>& ls);
  // 查询最新版本，判断是否已提交还需看提交位置。
  version_t head();      // newest
  // 返回最近已提交的版本号。
  version_t committed(); // last committed
  // 查询仍可列出的最老版本边界。
  version_t tail();      // oldest

  /* 
   * prepare a new version, starting wit "raw" transaction t.
   */
  // 以调用方传入的原始存储事务准备版本 v，接口未说明何时执行该事务。
  void prepare(ObjectStore::Transaction& t, version_t v);
  // 指定回退目标版本，声明未给出目标不存在时的行为。
  void rollback_to(version_t v);
  // 指定提交到的版本，不能据此推断副本完成通知的时机。
  void commit_to(version_t v);
};

#endif
