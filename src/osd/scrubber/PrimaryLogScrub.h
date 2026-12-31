// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

// the './' includes are marked this way to affect clang-format
#include "./pg_scrubber.h"

#include "debug.h"

#include "common/errno.h"
#include "common/scrub_types.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
#include "messages/MOSDScrubReserve.h"
#include "osd/OSD.h"

#include "scrub_machine.h"

class PrimaryLogPG;

/**
 * The derivative of PgScrubber that is used by PrimaryLogPG.
 */
// 将主 PG 的对象上下文、复制写和统计校正接入通用巡检状态机。
class PrimaryLogScrub : public PgScrubber {
 public:
  // 派生类和基类借用同一个 PG，生命周期由 PG 管理。
  explicit PrimaryLogScrub(PrimaryLogPG* pg);

  // 全部分块处理后对账，按对象错误及修复模式决定是否改写统计。
  void _scrub_finish() final;

  // 返回值表示能否查询错误库，空页也可以是成功结果。
  bool get_store_errors(const scrub_ls_arg_t& arg,
			scrub_ls_result_t& res_inout) const final;

  // PG 更新对象统计时，用扫描边界判断本轮是否还需补记增量。
  void stats_of_handled_objects(const object_stat_sum_t& delta_stats,
				const hobject_t& soid) final;

  // the interface used by the scrubber-backend:

  // 接收后端逐对象算出的统计，暂不改动 PG 对外发布的值。
  void add_to_stats(const object_stat_sum_t& stat) final;

  // 按对象发起摘要修改，等待计数由跳过分支和复制成功回调共同扣减。
  void submit_digest_fixes(const digests_fixes_t& fixes) final;

 private:
  // we know our PG is actually a PrimaryLogPG. Let's alias the pointer to that
  // object:
  // 保留具体 PG 类型，以便直接调用对象操作和复制接口。
  PrimaryLogPG* const m_pl_pg;

  // handle our part in stats collection
  // 本轮跨分块累加扫描值与已扫对象的后续变化，不能整份覆盖 PG 统计。
  object_stat_collection_t m_scrub_cstat;
  // 清除本轮累计值，避免中止后重扫时重复计数。
  void _scrub_clear_state() final;  // which just clears the stats
};
