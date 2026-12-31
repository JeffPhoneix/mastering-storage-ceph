// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <optional>
#include <utility>
#include <vector>

#include "common/dout.h"
#include "include/buffer.h"
#include "os/Transaction.h"
#include "osd/ECOmapJournal.h"
#include "osd/osd_types.h"

/*
 * The PG log visitors that apply the rollback info of a log entry once
 * the entry can no longer be rolled back (rollforward and trim).
 *
 * They are shared by the classic and the crimson OSD. Backend is the
 * type that holds the PG's state; it must provide:
 *
 *  - get_parent(), returning a pointer to an object with get_pool(),
 *    whoami_shard(), get_info(), pgb_is_primary() and get_dpp()
 *  - trim_rollback_object(hoid, gen, t): remove the object stashed at gen
 *  - ec_get_sinfo()
 *  - omap_get_generation(hoid), remove_ec_omap_journal_entry(hoid, entry)
 *    and omap_trim_delete_from_journal(hoid, version): the ECOmapJournal
 *    of the PG
 *  - object_exists(ghobject): whether the object is in the store
 */
namespace pg_log_trim {

// 丢弃分歧写时只回收回滚资料，即使保留现有对象供恢复，也不能重放该分支的 OMAP 更新。
template <typename Backend>
struct TrimmerPostRemove : public ObjectModDesc::Visitor {
  // 借用日志项中的对象标识，清理时再配上代号和本地分片号。
  const hobject_t &soid;
  // 后端提供分片布局及回滚对象的删除操作。
  Backend *pg;
  // 借用当前事务收集对象变更，提交由上层负责。
  ceph::os::Transaction *t;
  // 保留原日志项引用，派生访问器按其版本识别待移除的日志记录。
  const pg_log_entry_t &entry;
  // 访问期间共用同一日志项和事务，均由调用方保持有效。
  TrimmerPostRemove(
    Backend *pg,
    ceph::os::Transaction *t,
    const pg_log_entry_t &entry)
    : soid(entry.soid), pg(pg), t(t), entry(entry) {}
  // 回收整对象删除操作留下的旧版本。
  void rmobject(version_t old_version) override {
    // 用旧版本作代号，将本分片暂存对象的删除加入事务。
    pg->trim_rollback_object(
      soid,
      old_version,
      t);

    // 只有开启 EC 优化且支持 OMAP 的池才需要清理对应的删除记录。
    if (pg->get_parent()->get_pool().allows_ecoptimizations()
        && pg->get_parent()->get_pool().supports_omap()) {
      // 两种后端都在此同步移除内存中的删除标记，旧代对象的删除仍在事务中。
      pg->omap_trim_delete_from_journal(soid, old_version);
    }
  }
  // try_rmobject defaults to rmobject
  // 按区段所属分片判断本地是否需要删除这一代回滚对象。
  void rollback_extents(
    const version_t gen,
    const std::vector<std::pair<uint64_t, uint64_t>> &extents,
    const uint64_t object_size,
    const std::vector<shard_id_set> &shards) override {
    auto dpp = pg->get_parent()->get_dpp();
    // 区段集合使用相对分片号，先转换本地实际分片号。
    const shard_id_t rel_shard = pg->get_parent()->get_pool().get_relative_shard(
      pg->get_parent()->whoami_shard().shard);
    // 若提供分片列表，其下标必须与字节区段一一对应。
    ceph_assert(shards.empty() || shards.size() == extents.size());
    // 同一代的多个区段共用回滚对象，只需找到一个涉及本分片的区段。
    for (unsigned int i = 0; i < extents.size(); i++) {
      // 整体或单段未限定分片时也要清理，否则只在显式列出本分片时删除。
      if (shards.empty() ||
	  shards[i].empty() ||
          shards[i].contains(rel_shard)) {
        ldpp_dout(dpp, 30) << __func__ << " trim " << shards << " "
			   << pg->get_parent()->whoami_shard().shard << dendl;
        // 按代号删除整个暂存对象，无需根据原始对象大小逐段截断。
        pg->trim_rollback_object(
          soid,
          gen,
          t);
	// 避免后续命中同一代时重复向事务追加删除。
	break;
      } else {
	ldpp_dout(dpp, 20) << __func__ << " skipping trim " << shards << " "
			   << pg->get_parent()->whoami_shard().shard << dendl;
      }
    }
  }
};

// 正常前滚或裁剪在回收旧代之外，还需把延迟的 OMAP 操作写入目标对象。
template <typename Backend>
struct Trimmer : TrimmerPostRemove<Backend> {
  // 沿用基类借用的对象、后端、事务和日志项，确保清理与更新指向同一次操作。
  using TrimmerPostRemove<Backend>::soid;
  using TrimmerPostRemove<Backend>::pg;
  using TrimmerPostRemove<Backend>::t;
  using TrimmerPostRemove<Backend>::entry;
  // 让两类回调共用基类保存的上下文。
  Trimmer(
    Backend *pg,
    ceph::os::Transaction *t,
    const pg_log_entry_t &entry)
    : TrimmerPostRemove<Backend>(pg, t, entry) {}
  // 根据删除状态定位承接更新的对象代，并按日志顺序追加 OMAP 操作。
  void ec_omap(bool clear_omap, std::optional<ceph::buffer::list> omap_header,
    std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &omap_updates) override
  {
    // 只有同时支持 EC 优化和 OMAP 的池才能出现这种修改描述。
    ceph_assert(pg->get_parent()->get_pool().allows_ecoptimizations());
    ceph_assert(pg->get_parent()->get_pool().supports_omap());

    // 用本地分片号和所属 PG 构造实际写入的对象与集合。
    auto shard = pg->get_parent()->whoami_shard().shard;
    spg_t spg = pg->get_parent()->get_info().pgid;
    // 分片布局决定谁存储 OMAP，和当前 PG 的主副角色分开判断。
    auto sinfo = pg->ec_get_sinfo();
    // 取最早尚未清理的删除版本作为目标代，无删除记录时用 NO_GEN 指向当前对象。
    const auto [gen, lost_delete] = pg->omap_get_generation(soid);

    // 只有布局中承载 OMAP 的分片才把操作加入存储事务。
    if (!sinfo.is_nonprimary_shard(shard)) {
      // If lost_delete is true, check if the object exists before performing updates
      bool should_update = true;
      // 丢失删除可能没有留下对应对象，必须额外确认这一代在本地存在。
      if (lost_delete) {
        // 经典 OSD 仅在 stat 成功时写入，Crimson 不支持丢失删除，进入此检查会中止。
        if (!pg->object_exists(ghobject_t(soid, gen, shard))) {
          // Object doesn't exist on this shard, skip the update
          should_update = false;
        }
      }

      // 以下操作只追加到调用方事务，此时还不能据此确认落盘。
      if (should_update) {
        // 显式提供头部才安排写头，空内容和未提供是两种情况。
        if (omap_header) {
          t->omap_setheader(
            coll_t(spg),
            ghobject_t(soid, gen, shard),
            *(omap_header));
        }

        // 按描述在逐键更新之前执行清空，后续插入仍能生效。
        if (clear_omap) {
          t->omap_clear(
            coll_t(spg),
            ghobject_t(soid, gen, shard));
        }

        // 同一键可能反复增删，必须按原始操作顺序解释载荷。
        for (auto &&up: omap_updates) {
          switch (up.first) {
            case OmapUpdateType::Remove:
              // 删除载荷列出的离散键。
              t->omap_rmkeys(
                coll_t(spg),
                ghobject_t(soid, gen, shard),
                up.second);
              break;
            case OmapUpdateType::Insert:
              // 写入载荷中的键值对，覆盖相同键的旧值。
              t->omap_setkeys(
                coll_t(spg),
                ghobject_t(soid, gen, shard),
                up.second);
              break;
            case OmapUpdateType::RemoveRange:
              // 将载荷中的起止键交给存储层做区间删除。
              t->omap_rmkeyrange(
                coll_t(spg),
                ghobject_t(soid, gen, shard),
                up.second);
              break;
          }
        }
      }
    }

    // Only remove journal entry if generation is NO_GEN (object not deleted)
    // If gen != NO_GEN, the object has been deleted and journal was already cleared
    // 仅 PG 主端为未转入旧代的对象清理日志，已删除对象的日志此前已清空。
    if (gen == ghobject_t::NO_GEN && pg->get_parent()->pgb_is_primary()) {
      // 用原日志版本和本次修改内容还原要移除的记录。
      const ECOmapJournalEntry to_remove(
        entry.version, clear_omap,
        omap_header, omap_updates
        );
      // 经典 EC 后端立即尝试移除，Crimson 在提交前仍需从内存日志读取这次更新。
      // Crimson 的提交回调持有 PG 强引用并复制对象标识和记录，无需延长访问器的生命周期。
      pg->remove_ec_omap_journal_entry(soid, to_remove);
    }
  }
};

// 前滚保留日志项本身，只处理已不再需要的回滚资料和延迟更新。
/// Apply the rollback info of an entry that can no longer be rolled back
template <typename Backend>
void rollforward(
  Backend *pg,
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  // 没有可回滚描述的条目无需访问。
  if (!entry.can_rollback())
    return;
  // 栈上的访问器在同步遍历修改描述期间借用事务。
  Trimmer<Backend> trimmer(pg, t, entry);
  // 按描述分派整对象、区段和 OMAP 回调。
  entry.mod_desc.visit(&trimmer);
}

// 日志项退出保留范围时，执行和前滚相同的资源清理。
/// Same as rollforward(): used when an entry leaves the log
template <typename Backend>
void trim(
  Backend *pg,
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  // 无回滚材料时直接结束，不追加存储操作。
  if (!entry.can_rollback())
    return;
  // 普通裁剪仍需处理尚未应用的 OMAP 更新。
  Trimmer<Backend> trimmer(pg, t, entry);
  // 在本次调用内消费描述，访问器无需跨事务保存。
  entry.mod_desc.visit(&trimmer);
}

// 分歧项只需清理备份时走此入口，调用方可能已移除对象，也可能保留其已有版本。
/// Trim an entry whose object was removed: do not apply its omap updates
template <typename Backend>
void trim_after_remove(
  Backend *pg,
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  // 不可回滚条目没有需要此访问器回收的材料。
  if (!entry.can_rollback())
    return;
  // 选用只清理旧代的访问器，不覆盖 OMAP 回调。
  TrimmerPostRemove<Backend> trimmer(pg, t, entry);
  // 仍然遍历修改描述，避免遗留整对象或区段备份。
  entry.mod_desc.visit(&trimmer);
}

} // namespace pg_log_trim
