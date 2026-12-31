// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_REPLAY_ENTRY_H
#define CEPH_JOURNAL_REPLAY_ENTRY_H

#include "include/int_types.h"
#include "include/buffer.h"

namespace journal {

// 将回放载荷与本次消费凭据一起传递给业务层。
class ReplayEntry {
public:
  // 默认构造为接收出队结果的占位值，提交序号初始为零。
  ReplayEntry() : m_commit_tid(0) {
  }
  // 从解码条目复制载荷缓冲，并保存播放器分配的提交序号。
  ReplayEntry(const bufferlist &data, uint64_t commit_tid)
    : m_data(data), m_commit_tid(commit_tid) {
  }

  // 返回只读载荷，供上层按业务事件格式解码。
  inline const bufferlist &get_data() const {
    return m_data;
  }
  // 应用完成后以此序号向原日志实例确认进度。
  inline uint64_t get_commit_tid() const {
    return m_commit_tid;
  }

private:
  // 仅保留业务字节，标签号可由出队接口另行返回。
  bufferlist m_data;
  // 本地待提交表的索引，不是持久化的标签内条目序号。
  uint64_t m_commit_tid;
};

} // namespace journal

#endif // CEPH_JOURNAL_REPLAY_ENTRY_H
