// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <vector>

namespace crimson::osd {
  // 复制主端在发送前为每个远端目标建一条记录，回包按事务标识找到所属列表。
  struct peer_shard_t {
    // 用回复的来源匹配目标 PG 副本，不能拿本机 Seastar 核号来比较。
    pg_shard_t shard;
    // 初始版本为零，匹配回包后才写入对端报告的已落盘完整进度并通知 PG。
    eversion_t last_complete_ondisk;
  };
  // 列表保留已回复的条目，不负责去重，本地提交和远端回包共同递减 pending 来判定完成。
  using acked_peers_t = std::vector<peer_shard_t>;
}
