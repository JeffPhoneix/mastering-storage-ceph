// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

/**
 * \file
 * \brief Defines the interface for the snap-mapper used by the scrubber.
 */
#include <set>

#include "common/scrub_types.h"
#include "include/expected.hpp"

namespace Scrub {
/*
 * snaps-related aux structures:
 * the scrub-backend scans the snaps associated with each scrubbed object, and
 * fixes corrupted snap-sets.
 * The actual access to the PG's snap_mapper, and the actual I/O transactions,
 * are performed by the main PgScrubber object.
 * the following aux structures are used to facilitate the required exchanges:
 * - pre-fix snap-sets are accessed by the scrub-backend, and:
 * - a list of fix-orders (either insert or replace operations) are returned
 */

// 巡检后端通过只读接口核对克隆引用，修复事务交给 PG 的巡检器组织。
struct SnapMapReaderI {
  // 查询失败时同时保留巡检所需的分类和可用的底层错误码。
  struct result_t {
    // 区分对象行读取失败、对象行缺失和反向索引不一致，三者触发不同处置。
    enum class code_t { success, backend_error, not_found, inconsistent };
    // 默认状态为成功，实际失败由 expected 的错误分支携带。
    code_t code{code_t::success};
    // 有底层错误时保留负错误码，单纯的映射内容冲突可保持零值。
    int backend_error{0};  ///< errno returned by the backend
  };

  // 只取对象行声明的快照集合，成功并不保证能按快照找到该克隆。
  /**
   *  get SnapMapper's snap-set for a given object
   *  \returns a set of snaps, or an error code
   *  \attn: only OBJ_ DB entries are consulted
   */
  virtual tl::expected<std::set<snapid_t>, result_t> get_snaps(
    const hobject_t& hoid) const = 0;

  // 逐一核查对象行能推导出的反向键，未列出的额外反向键不在查询范围内。
  /**
   *  get SnapMapper's snap-set for a given object.
   *  The snaps gleaned from the OBJ_ entry are verified against the
   *  mapping ('SNA_') entries.
   *  A mismatch between both sets of entries will result in an error.
   *  \returns a set of snaps, or an error code.
   */
  virtual tl::expected<std::set<snapid_t>, result_t>
  get_snaps_check_consistency(const hobject_t& hoid) const = 0;

  // 允许通过只读接口销毁具体映射器。
  virtual ~SnapMapReaderI() = default;
};

// 修复类型决定写回前是否先删旧映射以及能否容忍删除失败。
enum class snap_mapper_op_t {
  // 对象行缺失时直接为克隆补建双向索引。
  add,
  // 映射内部自洽却与对象元数据不符，经典巡检路径要求先成功删除旧记录。
  update,
  // 反向核查失败时尝试重建，经典巡检路径允许旧记录删除失败。
  overwrite,  //< the mapper's data is internally inconsistent. Similar
	      //<  to an 'update' operation, but the logs are different.
};

// 每项修复请求携带一个克隆的目标集合，供巡检器批量写入事务。
struct snap_mapper_fix_t {
  // 记录核查时判定的修复方式，写回时无需重新分类。
  snap_mapper_op_t op;
  // 指定待修复的克隆版本，同名头对象有不同的对象标识。
  hobject_t hoid;
  // 以巡检从对象元数据得到的快照集合重建映射。
  std::set<snapid_t> snaps;
  // 仅在能读出错误集合时留作日志依据，删除旧键仍由映射器自行查询。
  std::set<snapid_t> wrong_snaps;  // only collected & returned for logging sake
};

}  // namespace Scrub

#ifdef WITH_CRIMSON
// In the crimson build, provide aliases in the crimson::osd::scrub namespace
// so that pg_scrubber.cc can refer to Scrub::snap_mapper_op_t and
// Scrub::SnapMapReaderI without namespace conflicts.
namespace crimson::osd::scrub {
using snap_mapper_op_t = ::Scrub::snap_mapper_op_t;
using SnapMapReaderI   = ::Scrub::SnapMapReaderI;
}  // namespace crimson::osd::scrub
#endif
