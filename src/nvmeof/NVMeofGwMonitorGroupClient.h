// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */


// NVMeofGwMonitorGroupClient 从组服务通道创建独占存根 stub_，与下发 ANA 状态的 Gateway 服务分开。
// set_group_id 同步提交映射中的组号，空响应只用 RPC 状态判断是否结束首次设置。
#ifndef  __NVMEOFGWMONITORGROUPCLIENT_H__
#define  __NVMEOFGWMONITORGROUPCLIENT_H__
#include <iostream>
#include <memory>
#include <string>

#include <grpcpp/grpcpp.h>

#include "monitor.grpc.pb.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Status;

class NVMeofGwMonitorGroupClient {
 public:
  NVMeofGwMonitorGroupClient(std::shared_ptr<Channel> channel)
      : stub_(MonitorGroup::NewStub(channel)) {}

  bool set_group_id(const uint32_t& id);

 private:
  std::unique_ptr<MonitorGroup::Stub> stub_;
};
#endif
