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

#ifndef CEPH_SNAPSERVER_H
#define CEPH_SNAPSERVER_H

#include <list>
#include <map>
#include <set>

#include "MDSTableServer.h"
#include "include/encoding.h"
#include "include/object.h" // for struct snapid_t

class MDSRank;
class MRemoveSnaps;
class MonClient;
struct SnapInfo;

// 快照表服务端维护全文件系统的快照记录，事务日志和请求方跟踪由表服务基类负责。
class SnapServer : public MDSTableServer {
public:
  // 在线实例借用所在 MDS 和发送清理请求的 Monitor 客户端。
  SnapServer(MDSRank *m, MonClient *monc);
  // 离线加载快照表时无需运行中的 MDS。
  SnapServer();
  // 销毁表内状态，外部传入的服务对象仍由调用方管理。
  ~SnapServer() noexcept;

  // 只接收 Monitor 回报中本表仍在等待的池和编号组合。
  void handle_remove_snaps(const cref_t<MRemoveSnaps> &m);

  // 重建空表并为后续分配确定起点，在线时还要考虑各数据池的历史序号。
  void reset_state() override;

  // 旧表加载后补齐版本和格式分界，返回值告诉 MDSRank 是否需要保存。
  bool upgrade_format() {
    // upgraded from old filesystem
    // 升级依赖已激活的表及有效的序号起点。
    ceph_assert(is_active());
    ceph_assert(last_snap > 0);
    // 两项修正任一发生都要写回。
    bool upgraded = false;
    // 零版本会与客户端尚未取得缓存的状态混淆。
    if (get_version() == 0) {
      // version 0 confuses snapclient code
      // 重置表内容并同步预计版本，基类重置会推进表版本。
      reset();
      upgraded = true;
    }
    // 旧编码缺少分界时，已有编号仍按旧格式看待。
    if (snaprealm_v2_since == CEPH_NOSNAP) {
      // new snapshots will have new format snaprealms
      // 把下一个可分配编号设为新版快照域的起点。
      snaprealm_v2_since = last_snap + 1;
      upgraded = true;
    }
    // 无需升级时让调用方跳过保存。
    return upgraded;
  }

  // 收到新 OSDMap 时强制检查，周期检查可以跳过未变化的表。
  void check_osd_map(bool force);

  // 仅当已提交记录中没有旧格式快照时，才允许推进多活快照兼容设置。
  bool can_allow_multimds_snaps() const;

  // 公开编码入口只写快照专属状态，基类另行封装请求方信息。
  void encode(bufferlist& bl) const {
    encode_server_state(bl);
  }
  // 按快照状态的编码版本读取，并将迭代器推进到该段之后。
  void decode(bufferlist::const_iterator& bl) {
    decode_server_state(bl);
  }

  void dump(Formatter *f) const;
  static std::list<SnapServer> generate_test_instances();

  // 离线重建时按扫描结果校正表，返回是否改动，保存由调用方负责。
  bool force_update(snapid_t last, snapid_t v2_since,
		    std::map<snapid_t, SnapInfo>& _snaps);

protected:
  // 保存已提交记录、未决事务和跨重启仍需跟踪的清理进度。
  void encode_server_state(bufferlist& bl) const override;
  // 加载快照状态，并为旧版本未记录的字段补兼容值。
  void decode_server_state(bufferlist::const_iterator& bl) override;

  // server bits
  // 以基类刚推进的表版本登记准备结果，将请求方需要的序号写入输出缓冲区。
  void _prepare(const bufferlist &bl, uint64_t reqid, mds_rank_t bymds, bufferlist &out) override;
  // 恢复时按事务号重建同意应答，空输出指针只核对事务是否存在。
  void _get_reply_buffer(version_t tid, bufferlist *pbl) const override;
  // 将指定事务的准备结果并入已提交状态，重放时请求指针可为空。
  void _commit(version_t tid, cref_t<MMDSTableRequest> req) override;
  // 撤销未决变更，保留准备阶段已消耗的序号。
  void _rollback(version_t tid) override;
  // 日志回调或重放时按池撤下已经确认的待清理编号。
  void _server_update(bufferlist& bl) override;
  // 向活跃的表客户端广播当前视图，返回真让基类等待通知确认。
  bool _notify_prep(version_t tid) override;
  // 根据请求方缓存版本返回全量视图或版本一致标记。
  void handle_query(const cref_t<MMDSTableRequest> &m) override;

  // 借用在线实例的 Monitor 通道，离线实例没有发送能力。
  MonClient *mon_client = nullptr;
  // 创建和删除共用的分配序号，零表示尚未重置或加载。
  snapid_t last_snap = 0;
  // 分别跟踪已提交创建的最大快照号和删除的最大变更序号，重置时共用起点。
  snapid_t last_created, last_destroyed;
  // 从此编号起使用新版快照域，旧表缺失此值时以 CEPH_NOSNAP 标记。
  snapid_t snaprealm_v2_since;
  // 按快照号排序的已提交记录，首项用于判断最老快照的格式。
  std::map<snapid_t, SnapInfo> snaps;
  // 每个数据池各自等待确认的编号集合，同时容纳被删快照号和删除序号。
  std::map<int, std::set<snapid_t> > need_to_purge;

  // 按准备事务号暂存新建或更新后的完整记录。
  std::map<version_t, SnapInfo> pending_update;
  // 事务号对应被删除的快照号及本次删除分配的快照域序号。
  std::map<version_t, std::pair<snapid_t,snapid_t> > pending_destroy; // (removed_snap, seq)
  // 只请求快照域序号的事务也要跟踪到提交或回滚。
  std::set<version_t> pending_noop;

  // 记录上次检查时的快照表版本，与 OSDMap 的纪元无关。
  version_t last_checked_osdmap = 0;
};
// 让通用编解码入口转发到快照表的公开方法。
WRITE_CLASS_ENCODER(SnapServer)

#endif
