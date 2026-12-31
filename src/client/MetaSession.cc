// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"
#include "messages/MClientCapRelease.h"

#include "MetaSession.h"
#include "Inode.h"

#include "common/Formatter.h"

const char *MetaSession::get_state_name() const
{
  switch (state) {
  case STATE_NEW: return "new";
  case STATE_OPENING: return "opening";
  case STATE_OPEN: return "open";
  case STATE_CLOSING: return "closing";
  case STATE_CLOSED: return "closed";
  case STATE_STALE: return "stale";
  default: return "unknown";
  }
}

void MetaSession::dump(Formatter *f, bool cap_dump) const
{
  f->dump_int("mds", mds_num);
  f->dump_object("addrs", addrs);
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("cap_gen", cap_gen);
  f->dump_stream("cap_ttl") << cap_ttl;
  f->dump_stream("last_cap_renew_request") << last_cap_renew_request;
  f->dump_unsigned("cap_renew_seq", cap_renew_seq);
  f->dump_int("num_caps", caps.size());
  if (cap_dump) {
    f->open_array_section("caps");
    for (const auto& cap : caps) {
      f->dump_object("cap", *cap);
    }
    f->close_section();
  }
  f->dump_string("state", get_state_name());
}

// 将一项能力归还并入本会话待发消息，实际发送由 Client 另行触发。
void MetaSession::enqueue_cap_release(inodeno_t ino, uint64_t cap_id, ceph_seq_t iseq,
    ceph_seq_t mseq, epoch_t osd_barrier)
{
  // 上一批已移交连接或被清空时才需要新的消息。
  if (!release) {
    // 首项创建批次，后续 inode 复用同一份消息头。
    release = ceph::make_message<MClientCapRelease>();
  }

  // 整批共享一个 OSDMap 版本下限，不能被后加入的较小版本覆盖。
  if (osd_barrier > release->osd_epoch_barrier) {
    // 取各项要求的最大 epoch，保留最严格的屏障。
    release->osd_epoch_barrier = osd_barrier;
  }

  // 每次归还都携带独立的 inode 和授权版本信息。
  ceph_mds_cap_item i;
  // 用 inode 号及 cap 标识定位本次要归还的授权。
  i.ino = ino;
  i.cap_id = cap_id;
  // 记录签发序号以区分同一授权的不同签发轮次。
  i.issue_seq = iseq;
  // 迁移序号标明归还对应的授权迁移阶段。
  i.migrate_seq = mseq;
  // 将记录按值追加到待发批次，此时尚未交给 MDS 连接。
  release->caps.push_back(i);
}
