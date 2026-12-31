// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_JOURNAL_JOURNAL_METADATA_LISTENER_H
#define CEPH_JOURNAL_JOURNAL_METADATA_LISTENER_H

namespace journal {

class JournalMetadata;

// 接收日志头缓存更新，监听者由注册方持有并在销毁前移除。
struct JournalMetadataListener {
  // 派生监听者自行释放资源，元数据对象只登记指针。
  virtual ~JournalMetadataListener() {};
  // 在元数据锁外读取新缓存，回调内同步增删监听者会等待本轮通知结束。
  virtual void handle_update(JournalMetadata *) = 0;
};

} // namespace journal

#endif // CEPH_JOURNAL_JOURNAL_METADATA_LISTENER_H

