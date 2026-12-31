
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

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

// 元数据写入策略随 put 传给具体处理器，和单条日志的操作状态分开传递。
enum RGWMDLogSyncType {
  // 单条元数据同步拉取远端正文后以此策略请求写入本地。
  APPLY_ALWAYS,
  // REST 的 update-by-version 请求按版本判断更新。
  APPLY_UPDATES,
  // REST 的 update-by-timestamp 请求按时间戳判断更新。
  APPLY_NEWER,
  // 保留排他写入选项，REST 的策略字符串解析没有对应分支。
  APPLY_EXCLUSIVE
};

// 元数据日志记录操作所处阶段，同步协程只对完成记录拉取远端现状。
enum RGWMDLogStatus {
  // 未识别的状态也走跳过分支，不能当作成功写入。
  MDLOG_STATUS_UNKNOWN,
  // 标识写操作，单凭此记录还不能重放。
  MDLOG_STATUS_WRITE,
  // 标识属性变更，尚无完成结论。
  MDLOG_STATUS_SETATTRS,
  // 删除意图本身不会触发本地删除，仍需看完成记录及远端查询结果。
  MDLOG_STATUS_REMOVE,
  // 同步端按键重新读取元数据，远端已不存在时才转为本地删除。
  MDLOG_STATUS_COMPLETE,
  // 中止记录和其他非完成记录一样交给游标跟踪器收尾，跳过数据变更。
  MDLOG_STATUS_ABORT,
};

