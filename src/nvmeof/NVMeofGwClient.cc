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

#include "NVMeofGwClient.h"

// 定时线程同步读取网关当前配置，供本轮信标生成完整快照。
bool NVMeofGwClient::get_subsystems(subsystems_info& reply) {
  // 空请求不指定单个 NQN，返回列表直接写入调用方提供的 reply。
  get_subsystems_req request;
  // 本次调用使用独立上下文，未在这里设置截止时间。
  ClientContext context;

  // 等待网关返回期间，发信标的线程仍持有 beacon_lock。
  Status status = stub_->get_subsystems(&context, request, &reply);

  // 这里只看 RPC 是否成功，成功返回空列表也算查询成功。
  return status.ok();
}

// 把同一张映射引起的各子系统 ANA 变化合并为一次同步请求。
bool NVMeofGwClient::set_ana_state(const ana_info& info) {
  // 单独接收网关的业务结果，区分传输成功和状态设置成功。
  req_status reply;
  ClientContext context;

  // 分发线程在此等待答复，调用期间请求内容由上层保留。
  Status status = stub_->set_ana_state(&context, info, &reply);

  // 任一层失败都会让上层用同一批变化重新调用。
  return status.ok() && reply.status();
}
