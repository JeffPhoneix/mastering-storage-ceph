#pragma once

#include "messages/MOSDOp.h"
#include "osd/osd_types.h"
#include <optional>
#include "crimson/common/type_helpers.h"
#include "crimson/osd/attr_cache_update.h"

// The fields in this struct are parameters that may be needed in multiple
// level of processing. I inclosed all those parameters in this struct to
// avoid passing each of them as a method parameter.
// 将一次对象操作在执行、构造日志和后端提交之间共享的状态集中保存。
struct osd_op_params_t {
  // 客户端请求标识随日志传递，供重发查重。
  osd_reqid_t req_id;
  // 本次操作携带的修改时间，区别于本地提交完成时刻。
  utime_t mtime;
  // 分配给本次操作的 PG 日志版本。
  eversion_t at_version;
  // 日志可裁剪到的版本，PG 在提交前按最新裁剪决定刷新。
  eversion_t pg_trim_to;
  // 随复制消息传递的 PG 已提交进度。
  eversion_t pg_committed_to;
  // 构造提交参数时 PG 已完整的版本，用于跟踪完成进度。
  eversion_t last_complete;
  // 默认不推进用户修改版本，实际修改用户数据时才置位。
  bool user_modify = false;
  // 记录仍干净的对象区域，供日志描述增量恢复范围。
  ObjectCleanRegions clean_regions;
  // 合并写入和截断影响的字节区间，重叠部分只记录一次。
  interval_set<uint64_t> modified_ranges;
  // When populated on the pure-data-write fast path, ReplicatedBackend
  // applies these directly to obc->attr_cache instead of decoding txn.
  // 可选的元数据属性更新，缺省时不能依赖纯数据写的缓存捷径。
  std::optional<crimson::osd::pending_meta_attrs_t> pending_meta_attrs;
  //TODO: Move delta_stats to osd_op_params_t
  // 先建立空参数，再由执行和提交阶段逐步填入版本等信息。
  osd_op_params_t() = default;
};
