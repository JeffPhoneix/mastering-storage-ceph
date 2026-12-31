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

#ifndef CEPH_MDS_EPEERUPDATE_H
#define CEPH_MDS_EPEERUPDATE_H

#include <string_view>

#include "../LogEvent.h"
#include "EMetaBlob.h"

/*
 * rollback records, for remote/peer updates, which may need to be manually
 * rolled back during journal replay.  (or while active if leader fails, but in
 * that case these records aren't needed.)
 */
// 参与方撤销链接计数变更时，需要同时修复 inode 和父目录统计。
struct link_rollback {
  // 关联需要撤销的跨节点请求。
  metareqid_t reqid;
  // 定位被增减链接数的目标 inode。
  inodeno_t ino;
  // 原操作若增加计数，撤销时就减一，反之加一。
  bool was_inc;
  // 恢复目标 inode 变更前的状态修改时间。
  utime_t old_ctime;
  // 父分片修改时间仍匹配本次操作时才用旧值覆盖。
  utime_t old_dir_mtime;
  // 递归统计时间也需核对，避免抹去后续变更。
  utime_t old_dir_rctime;
  // 可选快照域资料，包含原先是否存在快照域的标记。
  bufferlist snapbl;

  // 由准备路径补齐目标和原操作方向。
  link_rollback() : ino(0), was_inc(false) {}

  // 将计数方向、旧时间和快照资料打包给参与方日志。
  void encode(bufferlist& bl) const;
  // 根据版本读回旧状态，兼容缺少快照资料的记录。
  void decode(bufferlist::const_iterator& bl);
  void dump(Formatter *f) const;
  static std::list<link_rollback> generate_test_instances();
};
WRITE_CLASS_ENCODER(link_rollback)

/*
 * this is only used on an empty dir with a dirfrag on a remote node.
 * we are auth for nothing.  all we need to do is relink the directory
 * in the hierarchy properly during replay to avoid breaking the
 * subtree map.
 */
// 远端持有空目录分片时，撤销删除需要把目录从临时位置接回原层次。
struct rmdir_rollback {
  // 让回滚事件沿用原删除请求的标识。
  metareqid_t reqid;
  // 原父分片，若布局已变可再按父 inode 和名称定位。
  dirfrag_t src_dir;
  // 原目录名用于找回要重新链接的目录项。
  std::string src_dname;
  // 记录删除时接收目录的 stray 分片。
  dirfrag_t dest_dir;
  // 在临时分片内定位需要撤销的链接。
  std::string dest_dname;
  // 若删除改变了快照域，保存恢复所需的旧状态。
  bufferlist snapbl;

  // 同时保存原路径和临时路径，避免只凭 inode 推断父子关系。
  void encode(bufferlist& bl) const;
  // 读回两端目录项及该版本包含的快照域信息。
  void decode(bufferlist::const_iterator& bl);
  void dump(Formatter *f) const;
  static std::list<rmdir_rollback> generate_test_instances();
};
WRITE_CLASS_ENCODER(rmdir_rollback)

// 重命名可能覆盖目标，撤销时需同时修复源、目标和临时目录项。
struct rename_rollback {
  // 一个位置的撤销记录同时描述链接形式和父分片统计时间。
  struct drec {
    // 以分片标识定位原父目录。
    dirfrag_t dirfrag;
    // 撤销时仅在当前时间仍匹配操作时间时回填旧修改时间。
    utime_t dirfrag_old_mtime;
    // 记录父分片递归统计的旧变更时间。
    utime_t dirfrag_old_rctime;
    // 主链接和远程链接分别使用对应编号，两者皆空可表示原目标不存在。
    inodeno_t ino, remote_ino;
    // 分片内的名称与父分片共同定位目录项。
    std::string dname;
    // 远程链接只有编号和类型，恢复时无需装入目标 inode。
    char remote_d_type;
    // 回滚代码在 inode 时间匹配本次操作时使用这个旧值。
    utime_t old_ctime;

    // 初始类型为占位值，记录远程链接时从原链接取实际类型。
    drec() : remote_d_type((char)S_IFREG) {}

    // 把一个位置的链接和时间信息编码进外层撤销记录。
    void encode(bufferlist& bl) const;
    // 依次恢复位置、链接形式和可回填的时间。
    void decode(bufferlist::const_iterator& bl);
    void dump(Formatter *f) const;
    static std::list<drec> generate_test_instances();
  };
  WRITE_CLASS_MEMBER_ENCODER(drec)

  // 将三个位置的修复关联到同一请求。
  metareqid_t reqid;
  // 两端都保存操作前状态，以便恢复被覆盖的目标。
  drec orig_src, orig_dest;
  // 若目标被移入临时目录，还需还原该处原本为空的目录项。
  drec stray; // we know this is null, but we want dname, old mtime/rctime
  // 回滚用此时间比较当前值，防止覆盖之后的时间更新。
  utime_t ctime;
  // 源 inode 的可选快照域撤销数据。
  bufferlist srci_snapbl;
  // 被覆盖目标的快照域独立保存，不能与源共用。
  bufferlist desti_snapbl;

  // 按源、目标、临时位置的顺序保存记录，再附上快照资料。
  void encode(bufferlist& bl) const;
  // 按版本恢复各位置和两端各自的快照域资料。
  void decode(bufferlist::const_iterator& bl);
  void dump(Formatter *f) const;
  static std::list<rename_rollback> generate_test_instances();
};
WRITE_CLASS_ENCODER(rename_rollback::drec)
WRITE_CLASS_ENCODER(rename_rollback)


// 参与方在准备时应用变更并保留撤销依据，等待主协调方裁决。
class EPeerUpdate : public LogEvent {
public:
  // 重放准备记录时先应用元数据，再将请求挂到原段的未决集合。
  const static int OP_PREPARE = 1;
  // 提交只结束未决状态，准备阶段的变更无需再应用一次。
  const static int OP_COMMIT = 2;
  // 撤销时先应用补偿后的元数据，再结束未决状态。
  const static int OP_ROLLBACK = 3;

  // 链接数变更使用带增减方向的撤销记录。
  const static int LINK = 1;
  // 重命名按多个目录项位置恢复。
  const static int RENAME = 2;
  // 删除空目录需要还原临时目录与原父目录间的链接。
  const static int RMDIR = 3;

  /*
   * we journal a rollback metablob that contains the unmodified metadata
   * too, because we may be updating previously dirty metadata, which
   * will allow old log segments to be trimmed.  if we end of rolling back,
   * those updates could be lost.. so we re-journal the unmodified metadata,
   * and replay will apply _either_ commit or rollback.
   */
  // 准备阶段承载正向变更，撤销阶段同一字段承载补偿结果。
  EMetaBlob commit;
  // 保存原操作专用的撤销字节流，重放准备记录时交给 MDPeerUpdate。
  bufferlist rollback;
  // 操作说明供识别日志，阶段分派依据是数值操作码。
  std::string type;
  // 同一请求的准备和裁决以此键关联。
  metareqid_t reqid;
  // 恢复协商时需要知道由哪个 MDS 主持原请求。
  mds_rank_t leader;
  // 决定应用变更、确认提交还是应用补偿。
  __u8 op;  // prepare, commit, abort
  // 标识原操作种类，决定如何解释撤销载荷。
  __u8 origop; // link | rename

  // 工厂先构造空事件，零阶段码本身不是有效裁决。
  EPeerUpdate() : LogEvent(EVENT_PEERUPDATE), leader(0), op(0), origop(0) { }
  // 把主协调方、请求、阶段与原操作绑定，载荷由具体操作随后填入。
  EPeerUpdate(MDLog *mdlog, std::string_view s, metareqid_t ri, int leadermds, int o, int oo) :
    LogEvent(EVENT_PEERUPDATE),
    type(s),
    reqid(ri),
    leader(leadermds),
    op(o), origop(oo) { }

  void print(std::ostream& out) const override {
    if (type.length())
      out << type << " ";
    out << " " << (int)op;
    if (origop == LINK) out << " link";
    if (origop == RENAME) out << " rename";
    out << " " << reqid;
    out << " for mds." << leader;
    out << commit;
  }

  // 提交路径从当前阶段的元数据块取得涉及的 inode。
  EMetaBlob *get_metablob() override { return &commit; }

  // 将请求身份、阶段、元数据与撤销资料一同持久化。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 读回原操作码，保留撤销字节流供后续恢复决策使用。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<EPeerUpdate> generate_test_instances();

  // 按阶段维护未决参与方记录，未知阶段会报告损坏并中止。
  void replay(MDSRank *mds) override;
};
WRITE_CLASS_ENCODER_FEATURES(EPeerUpdate)

#endif
