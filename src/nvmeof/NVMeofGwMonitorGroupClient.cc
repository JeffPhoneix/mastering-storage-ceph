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

#include "NVMeofGwMonitorGroupClient.h"

// 首次在映射中找到本网关时，同步通知组服务分配结果。
bool NVMeofGwMonitorGroupClient::set_group_id(const uint32_t& id) {
  group_id_req request;
  // 直接传递监视器给出的组号，这里无需做 ANA 数组下标转换。
  request.set_id(id);
  // 协议没有单独的业务结果字段，每次尝试独立接收空响应。
  google::protobuf::Empty reply;
  ClientContext context;

  // 等待组服务答复后，调用方才能决定是否继续下发 ANA。
  Status status = stub_->group_id(&context, request, &reply);

  // RPC 失败时返回假，由持有映射的分发线程安排重试。
  return status.ok();
}
