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

#ifndef CEPH_PAXOS_FSMAP_H
#define CEPH_PAXOS_FSMAP_H

#include <chrono>
#include <map>

#include "mds/FSMap.h"
#include "mds/MDSMap.h"

#include "include/ceph_assert.h"

// 为 MDSMonitor 分开保存已提交的文件系统映射、主节点的候选版本和近期快照。
class PaxosFSMap {
public:
  // 允许通过基类指针销毁派生对象，映射和历史随成员一同释放。
  virtual ~PaxosFSMap() {}

  // 仅主节点可查看本轮尚未提交的改动，调用前须已创建候选图。
  const FSMap &get_pending_fsmap() const { ceph_assert(is_leader()); return pending_fsmap; }
  // 各节点都可读取本地已加载的提交版本，订阅发送前再按会话权限过滤副本。
  const FSMap &get_fsmap() const { return fsmap; }

  // 由 MDSMonitor 查询所在 Monitor 的当前选举角色。
  virtual bool is_leader() const = 0;

protected:
  // 主节点通过同一可写引用累积本轮变更，直到 encode_pending 编码提案。
  FSMap &get_pending_fsmap_writeable() { ceph_assert(is_leader()); return pending_fsmap; }

  // 在新一轮提案开始时建立候选图，重复调用会覆盖本轮改动。
  FSMap &create_pending() {
    // 只有主节点负责生成下一版，其他节点从已提交记录更新。
    ceph_assert(is_leader());
    // 复制当前图，使候选图上的修改对读取已提交版本的订阅者不可见。
    pending_fsmap = fsmap;
    // 编码时会核对候选 epoch 恰好比最后提交的版本大一。
    pending_fsmap.inc_epoch();
    // MDSMonitor 可在此副本上按可读的 OSDMap 校验存储池。
    return pending_fsmap;
  }

  // 定期裁剪内存历史，给 mds last-seen 保留判断 MDS 消失时间所需的前一版。
  void prune_fsmap_history() {
    // 本轮所有快照共用同一时刻，避免遍历期间时间窗口移动。
    auto now = real_clock::now();
    // 从最小 epoch 开始，只删除连续满足条件的旧版本。
    for (auto it = history.begin(); it != history.end(); ) {
      // 按主节点编码时写入的创建时间计算年龄，本地回填不会刷新它。
      auto since = now - it->second.get_btime();
      /* Be sure to not make the map empty */
      auto itnext = std::next(it);
      // 即使最新缓存版本也已超时，仍保留它作为向前回填的起点。
      if (itnext == history.end()) {
        break;
      }
      /* Keep the map just before the prune time threshold:
       * [ e-1             (lifetime > history_prune_time) | e (lifetime 1s) ]
       * If an mds was removed in (e), then we want to be able to say it was
       * last seen 1 second ago.
       */
      // 若当前图仍含该 MDS 而下一张已不含，查询会用下一张的创建时间估算消失时间。
      auto since2 = now - itnext->second.get_btime();
      // 两版都严格超出窗口才可删除前一版，恰好等于阈值时仍保留。
      if (since > history_prune_time && since2 > history_prune_time) {
        // 删除后从原后继继续比较，避免跳过新的最旧版本。
        it = history.erase(it);
      } else {
        // 到达保留边界后，当前版本及其后的缓存都留下。
        break;
      }
    }
  }

  // 新提交的映射和 tick 从存储回填的旧映射共用入缓存条件。
  void put_fsmap_history(const FSMap& _fsmap) {
    auto now = real_clock::now();
    auto since = now - _fsmap.get_btime();
    // 新入缓存要求年龄严格小于阈值，恰在边界的快照不会补入。
    if (since < history_prune_time) {
      // 按 epoch 保存独立副本，重复读到同一版本时保留已有快照。
      history.emplace(std::piecewise_construct, std::forward_as_tuple(_fsmap.get_epoch()), std::forward_as_tuple(_fsmap));
    }
  }

  // MDSMonitor 在每次 tick 裁剪前按秒更新保留窗口。
  void set_fsmap_history_threshold(std::chrono::seconds t) {
    history_prune_time = t;
  }
  // 返回当前保留时长，缓存还可能包含窗口之前的边界版本。
  std::chrono::seconds get_fsmap_history_threshold() const {
    return history_prune_time;
  }

  // 借出只读历史，供 tick 从最旧版向前回填或 last-seen 从最新版倒查。
  const auto& get_fsmap_history() const {
    return history;
  }

  // 从 Paxos 已提交记录加载当前图，返回后由 MDSMonitor 检查订阅。
  void decode(ceph::buffer::list &bl) {
    // 解码异常向调用方传播，跳过历史更新和候选图重置。
    fsmap.decode(bl);
    // 当前图即使超出历史窗口也已加载，时间限制仅决定是否另存快照。
    put_fsmap_history(fsmap);
    // 旧候选图基于上一版构造，清空后须从新的提交版本重新创建。
    pending_fsmap = FSMap(); /* nuke it to catch invalid access */
  }

private:
  /* Keep these PRIVATE to prevent unprotected manipulation. */
  // 按 epoch 升序保存本地 FSMap 快照，缓存中的版本号可能不连续。
  std::map<epoch_t, FSMap> history;
  // 初始窗口为零秒，首次配置前年龄非负的映射无法进入历史。
  std::chrono::seconds history_prune_time = std::chrono::seconds(0);
  // 当前图独立于历史缓存，即使缓存为空也可供订阅读取。
  FSMap fsmap; /* the current epoch */
  // 主节点在两次提交之间编辑的副本，加载提交版本时重置。
  FSMap pending_fsmap; /* the next epoch */
};


#endif
