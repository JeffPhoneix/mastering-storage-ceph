// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Greg Farnum/Red Hat <gfarnum@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MMONMGRREPORT_H
#define CEPH_MMONMGRREPORT_H

#include "messages/PaxosServiceMessage.h"
#include "include/types.h"
#include "include/health.h"
#include "mon/health_check.h"
#include "mon/mon_types.h" // for ProgressEvent
#include "mon/PGMap.h"

// 管理器向监视器报告集群统计，MgrStatMonitor 筛选来源后准备待提交状态。
class MMonMgrReport final : public PaxosServiceMessage {
private:
  // 第三版新增发送管理器的全局编号。
  static constexpr int HEAD_VERSION = 3;
  // 首版只需理解健康检查与服务映射这段公共前缀。
  static constexpr int COMPAT_VERSION = 1;

public:
  // PGMapDigest is in data payload
  // 本轮健康检查会复制到待提交的健康状态。
  health_check_map_t health_checks;
  // 非空时才换入待提交的服务映射，空缓冲不会覆盖已有内容。
  ceph::buffer::list service_map_bl;  // encoded ServiceMap
  // 按事件标识汇集进度，接收方整体换入待提交事件表。
  std::map<std::string,ProgressEvent> progress_events;
  // 非零编号必须与当前活跃管理器匹配，旧版缺省零值跳过此项检查。
  uint64_t gid = 0;

  // 构造报告后发送方还需单独填充数据段中的 PG 统计摘要。
  MMonMgrReport()
    : PaxosServiceMessage{MSG_MON_MGR_REPORT, 0, HEAD_VERSION, COMPAT_VERSION}
  {}
private:
  // 报告若被预处理阶段丢弃，随消息释放的内容不会进入待提交状态。
  ~MMonMgrReport() final {}

public:
  // 标识管理器发往监视器的统计报告。
  std::string_view get_type_name() const override { return "monmgrreport"; }

  // 按来源编号显示检查项与进度事件数量。
  void print(std::ostream& out) const override {
    out << get_type_name() << "(gid " << gid
	<< ", " << health_checks.checks.size() << " checks, "
	<< progress_events.size() << " progress events)";
  }

  // 先编码报告正文，再按实际目标的能力适配数据段中的摘要。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 服务头后写入所有版本共有的检查表和服务映射。
    paxos_encode();
    encode(health_checks, payload);
    encode(service_map_bl, payload);
    // 按引入顺序追加进度事件和管理器编号。
    encode(progress_events, payload);
    encode(gid, payload);

    // 缺少 Nautilus 或 Mimic 任一特性时，都要重新生成兼容摘要。
    if (!HAVE_FEATURE(features, SERVER_NAUTILUS) ||
	!HAVE_FEATURE(features, SERVER_MIMIC)) {
      // PGMapDigest had a backwards-incompatible change between
      // luminous and mimic, and conditionally encodes based on
      // provided features, so reencode the one in our data payload.
      // The mgr isn't able to do this at the time the encoded
      // PGMapDigest is constructed because we don't know which mon we
      // will target.  Note that this only triggers if the user
      // upgrades ceph-mgr before ceph-mon (tsk tsk).
      PGMapDigest digest;
      auto p = data.cbegin();
      // 从数据段读回原摘要，正文中的服务映射不参与转换。
      decode(digest, p);
      ceph::buffer::list bl;
      // 使用连接协商的特性编码到独立缓冲，再替换消息数据段。
      encode(digest, bl, features);
      set_data(bl);
    }
  }
  // 这里只还原报告正文，PG 摘要由 prepare_report 从数据段解出。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先读取服务头和首版已有的两项报告内容。
    paxos_decode(p);
    decode(health_checks, p);
    decode(service_map_bl, p);
    // 从第二版起恢复事件表，旧版保持空表。
    if (header.version >= 2) {
      decode(progress_events, p);
    }
    // 从第三版起才有可用于过滤非活跃管理器的编号。
    if (header.version >= 3) {
      decode(gid, p);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
