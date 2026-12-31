// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 OVH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#ifndef CEPH_MOSDFORCERECOVERY_H
#define CEPH_MOSDFORCERECOVERY_H

#include "msg/Message.h"

/*
 * instruct an OSD to boost/unboost recovery/backfill priority of some or all pg(s)
 */

// boost priority of recovery
// 选择恢复优先级，接收端仅在未选回填时检查此位。
static const int OFR_RECOVERY = 1;

// boost priority of backfill
// 回填位优先匹配，同时设置两种任务位也只生成回填事件。
static const int OFR_BACKFILL = 2;

// cancel priority boost, requeue if necessary
// 配合任务位撤销提优，单独设置此位不会选中任何任务。
static const int OFR_CANCEL = 4;

// OSD 验证监视器或管理器来源后，按本地当前映射为每个目标投递提优或撤销事件。
class MOSDForceRecovery final : public Message {
public:
  // 第 2 版以带分片号的 PG 列表定位纠删码分片。
  static constexpr int HEAD_VERSION = 2;
  // 新列表不能直接按第 1 版解读，旧连接须同时降级两个版本号。
  static constexpr int COMPAT_VERSION = 2;

  // 载荷携带发送方集群标识，经典 OSD 的快速处理函数按对端身份准入。
  uuid_d fsid;
  // 经典 OSD 逐项遍历此列表，空列表不会自动展开为所有本地 PG。
  std::vector<spg_t> forced_pgs;
  // 组合任务选择和撤销位，零值不会产生优先级事件。
  uint8_t options = 0;

  // 先按当前版本建立接收对象，再由解码函数识别旧列表。
  MOSDForceRecovery() : Message{MSG_OSD_FORCE_RECOVERY, HEAD_VERSION, COMPAT_VERSION} {}
  // 此构造只记录集群和选项，未指定具体目标。
  MOSDForceRecovery(const uuid_d& f, char opts) :
    Message{MSG_OSD_FORCE_RECOVERY, HEAD_VERSION, COMPAT_VERSION},
    fsid(f), options(opts) {}
  // 复制调用方已按目标 OSD 分组的分片列表，供异步发送。
  MOSDForceRecovery(const uuid_d& f, std::vector<spg_t>& pgs, char opts) :
    Message{MSG_OSD_FORCE_RECOVERY, HEAD_VERSION, COMPAT_VERSION},
    fsid(f), forced_pgs(pgs), options(opts) {}
private:
  // 快速处理函数完成事件投递后释放所持消息引用。
  ~MOSDForceRecovery() final {}

public:
  std::string_view get_type_name() const { return "force_recovery"; }
  void print(std::ostream& out) const {
    out << "force_recovery(";
    if (forced_pgs.empty())
      out << "osd";
    else
      out << forced_pgs;
    if (options & OFR_RECOVERY)
      out << " recovery";
    if (options & OFR_BACKFILL)
       out << " backfill";
    if (options & OFR_CANCEL)
       out << " cancel";
     out << ")";
  }

  // 依据对端是否支持 Mimic 选择目标列表的线格式。
  void encode_payload(uint64_t features) {
    using ceph::encode;
    // 旧端只认识普通 PG 编号，必须把头版本和兼容版本都改成首版。
    if (!HAVE_FEATURE(features, SERVER_MIMIC)) {
      header.version = 1;
      header.compat_version = 1;
      // 另建旧格式列表，保留消息中原有的目标分片信息。
      std::vector<pg_t> pgs;
      // 按原顺序逐项提取 PG 编号，丢失的纠删码分片号无法由该格式恢复。
      for (auto pgid : forced_pgs) {
	pgs.push_back(pgid.pgid);
      }
      // 旧载荷在集群标识和选项之间写入不带分片号的列表。
      encode(fsid, payload);
      encode(pgs, payload);
      encode(options, payload);
      // 旧格式已写完，避免继续追加新版列表。
      return;
    }
    // 支持分片的连接采用第 2 版及其兼容下限。
    header.version = HEAD_VERSION;
    header.compat_version = COMPAT_VERSION;
    // 保留各目标的完整分片号，列表后写统一的任务选项。
    encode(fsid, payload);
    encode(forced_pgs, payload);
    encode(options, payload);
  }
  // 依据消息头判别列表元素类型，两版的任务位含义相同。
  void decode_payload() {
    using ceph::decode;
    auto p = payload.cbegin();
    // 首版先按普通 PG 列表读取，避免把后续选项误作分片号。
    if (header.version == 1) {
      std::vector<pg_t> pgs;
      // 按旧布局取出集群、列表和共用选项。
      decode(fsid, p);
      decode(pgs, p);
      decode(options, p);
      // 逐项构造无指定分片的目标，只能可靠表示复制池的 PG。
      for (auto pg : pgs) {
	// note: this only works with replicated pools.  if a pre-mimic mon
	// tries to force a mimic+ osd on an ec pool it will not work.
	forced_pgs.push_back(spg_t(pg));
      }
      // 转换完旧目标后结束，游标已到本版末尾。
      return;
    }
    // 新版可直接恢复含分片号的目标和对应操作位。
    decode(fsid, p);
    decode(forced_pgs, p);
    decode(options, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif /* CEPH_MOSDFORCERECOVERY_H_ */
