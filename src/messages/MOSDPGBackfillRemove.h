// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Sage Weil <sage@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MOSDPGBACKFILLREMOVE_H
#define CEPH_MOSDPGBACKFILLREMOVE_H

#include "MOSDFastDispatchOp.h"

/*
 * instruct non-primary to remove some objects during backfill
 */

// 主分片按回填目标归并多余对象，目标把本批删除放进同一事务。
class MOSDPGBackfillRemove final : public MOSDFastDispatchOp {
public:
  // 首版协议把完整分片标识放在删除列表之前。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 同一批中的对象都从这个目标分片删除。
  spg_t pgid;            ///< target spg_t
  // 基类默认也以此为最低纪元，PG 还会检查发送方是否曾在此后下线。
  epoch_t map_epoch = 0;
  // 每项保留扫描得到的对象及版本，经典 OSD 的删除路径只取对象名，不做版本相等检查。
  std::list<std::pair<hobject_t,eversion_t>> ls;    ///< objects to remove

  // 提供这批删除所依据的映射版本。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 让快速分发把整批送到同一个 PG 分片。
  spg_t get_spg() const override {
    return pgid;
  }

  // 解码前先建立空列表，随后从载荷恢复所有条目。
  MOSDPGBackfillRemove()
    : MOSDFastDispatchOp{MSG_OSD_PG_BACKFILL_REMOVE, HEAD_VERSION,
			 COMPAT_VERSION}
  {}

  // 首次遇到某个目标时固定其分片和纪元，后续对象追加到同一消息。
  MOSDPGBackfillRemove(spg_t pgid, epoch_t map_epoch)
    : MOSDFastDispatchOp{MSG_OSD_PG_BACKFILL_REMOVE, HEAD_VERSION,
			 COMPAT_VERSION},
      pgid(pgid),
      map_epoch(map_epoch) {}

private:
  // 发送队列和请求处理方通过消息引用管理其寿命。
  ~MOSDPGBackfillRemove() final {}

public:
  std::string_view get_type_name() const override { return "backfill_remove"; }
  void print(std::ostream& out) const override {
    out << "backfill_remove(" << pgid << " e" << map_epoch
	<< " " << ls << ")";
  }

  // 将删除范围和明细一起发送，接收端无需为每项重复解析目标。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(pgid, payload);
    encode(map_epoch, payload);
    // 按列表顺序保留对象与扫描版本的配对。
    encode(ls, payload);
  }
  // 先还原目标和纪元，再把整批对象交给 do_backfill_remove。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(pgid, p);
    decode(map_epoch, p);
    // 这里只恢复列表，实际删除和快照映射清理由后端事务执行。
    decode(ls, p);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
