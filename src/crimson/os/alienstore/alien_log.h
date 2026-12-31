// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// CnLog 将传统日志批次交给创建它的反应器，和存储事务的提交日志无关。
// 构造时借用 alien 实例并记录目标分片，_flush 移交条目后不等待输出完成。
#ifndef ALIEN_LOG_H
#define ALIEN_LOG_H

#include "log/Log.h"

namespace ceph {
namespace logging {
class SubsystemMap;
}
}

namespace seastar::alien {
  class instance;
}
namespace ceph::logging
{
class CnLog : public ceph::logging::Log
{
  seastar::alien::instance& inst;
  unsigned shard;
  void _flush(EntryVector& q, bool crash) override;
public:
  CnLog(const SubsystemMap *s, seastar::alien::instance& inst, unsigned shard);
  ~CnLog() override;
};
}

#endif
