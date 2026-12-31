// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "osd/scheduler/OpSchedulerItem.h"
#include "osd/OSD.h"
#include "osd/osd_tracer.h"


namespace ceph::osd::scheduler {

// 普通消息从槽首取出后，工作线程已取得目标 PG 锁。
void PGOpItem::run(
  OSD *osd,
  OSDShard *sdata,
  PGRef& pg,
  ThreadPool::TPHandle &handle)
{
  // OSD 跳过正在删除的 PG，其余请求交给 PG 检查映射和执行条件。
  osd->dequeue_op(pg, op, handle);
  // 即使请求被 PG 保存到映射等待队列，本次持锁处理也到此结束。
  pg->unlock();
}

// 对等事件由 OSD 统一处理有 PG 和无 PG 两条路径。
void PGPeeringItem::run(
  OSD *osd,
  OSDShard *sdata,
  PGRef& pg,
  ThreadPool::TPHandle &handle)
{
  // 无 PG 的查询在分片锁下处理，有 PG 时由推进映射和处理事件的下游负责解锁。
  osd->dequeue_peering_evt(sdata, pg.get(), evt, handle);
}

// 在同一 PG 的其他工作之间推进一次快照清理。
void PGSnapTrim::run(
  OSD *osd,
  OSDShard *sdata,
  PGRef& pg,
  ThreadPool::TPHandle &handle)
{
  // PG 若在排队后已重置或正在删除，会跳过这次清理。
  pg->snap_trimmer(epoch_queued);
  // 无论是否触发清理状态机，都归还工作线程取得的锁。
  pg->unlock();
}

// 开始一次常规巡检，后续步骤由巡检器另行推进。
void PGScrub::run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle)
{
  // PG 仅在活动状态下转发启动请求，保留原排队版本。
  pg->scrub(epoch_queued, handle);
  // 转发结束即可解锁，无需等待整个巡检完成。
  pg->unlock();
}

// 从工作队列恢复此前让出执行机会的巡检。
void PGScrubResched::run(OSD* osd,
			 OSDShard* sdata,
			 PGRef& pg,
			 ThreadPool::TPHandle& handle)
{
  // 将原版本交还巡检器，非活动 PG 会拒绝转发。
  pg->scrub_send_scrub_resched(epoch_queued, handle);
  // 结束这次续调的临界区。
  pg->unlock();
}

// 在 PG 锁下报告活动推送数的变化。
void PGScrubPushesUpdate::run(OSD* osd,
			      OSDShard* sdata,
			      PGRef& pg,
			      ThreadPool::TPHandle& handle)
{
  // 由巡检器检查推送进度，通知本身不保证推送已经清空。
  pg->scrub_send_pushes_update(epoch_queued, handle);
  // 允许后续推送和巡检任务继续取得 PG 锁。
  pg->unlock();
}

// 让等待本地更新应用的巡检重新检查进度。
void PGScrubAppliedUpdate::run(OSD* osd,
			       OSDShard* sdata,
			       PGRef& pg,
			       ThreadPool::TPHandle& handle)
{
  // 通过 PG 转发应用通知，保留事件产生时的版本。
  pg->scrub_send_applied_update(epoch_queued, handle);
  // 结束应用进度通知对 PG 的占用。
  pg->unlock();
}

// 在目标 PG 的工作序列中递交解除阻塞事件。
void PGScrubUnblocked::run(OSD* osd,
			   OSDShard* sdata,
			   PGRef& pg,
			   ThreadPool::TPHandle& handle)
{
  // 将解阻信号交给巡检器，后续状态转换由它决定。
  pg->scrub_send_unblocking(epoch_queued, handle);
  // 即使 PG 已不活动而跳过通知，也必须解锁。
  pg->unlock();
}

// 将摘要更新进度送回所属 PG。
void PGScrubDigestUpdate::run(OSD* osd,
			      OSDShard* sdata,
			      PGRef& pg,
			      ThreadPool::TPHandle& handle)
{
  // 由巡检器根据原版本处理摘要更新通知。
  pg->scrub_send_digest_update(epoch_queued, handle);
  // 本次通知结束，释放 PG 锁供后续更新使用。
  pg->unlock();
}

// 在 PG 锁下递交副本巡检结果就绪通知。
void PGScrubGotReplMaps::run(OSD* osd,
			     OSDShard* sdata,
			     PGRef& pg,
			     ThreadPool::TPHandle& handle)
{
  // 告知巡检器可以检查收集到的副本结果。
  pg->scrub_send_replmaps_ready(epoch_queued, handle);
  // 结束本次结果通知的持锁阶段。
  pg->unlock();
}

// 在副本上启动指定轮次的巡检。
void PGRepScrub::run(OSD* osd, OSDShard* sdata, PGRef& pg, ThreadPool::TPHandle& handle)
{
  // 同时传入排队版本和激活令牌，区分同一 PG 上先后启动的工作。
  pg->replica_scrub(epoch_queued, activation_index, handle);
  // 释放副本 PG 锁，后续续调会重新取得它。
  pg->unlock();
}

// 继续已启动的副本巡检，沿用原激活轮次。
void PGRepScrubResched::run(OSD* osd,
			    OSDShard* sdata,
			    PGRef& pg,
			    ThreadPool::TPHandle& handle)
{
  // 转发续调事件时保留令牌，供巡检器排除过期任务。
  pg->replica_scrub_resched(epoch_queued, activation_index, handle);
  // 本轮副本续调返回后交还 PG 锁。
  pg->unlock();
}

// 在副本 PG 上报告推送状态变化。
void PGScrubReplicaPushes::run([[maybe_unused]] OSD* osd,
			      OSDShard* sdata,
			      PGRef& pg,
			      ThreadPool::TPHandle& handle)
{
  // 转发副本专用通知，让巡检器检查是否仍需等待。
  pg->scrub_send_replica_pushes(epoch_queued, handle);
  // 通知返回后允许其他副本工作进入。
  pg->unlock();
}

// 将巡检结束信号送回状态机。
void PGScrubScrubFinished::run([[maybe_unused]] OSD* osd,
			       OSDShard* sdata,
			       PGRef& pg,
			       ThreadPool::TPHandle& handle)
{
  // 通过活动 PG 转发结束事件，排队本身不会触发收尾。
  pg->scrub_send_scrub_is_finished(epoch_queued, handle);
  // 结束事件处理后释放工作线程持有的锁。
  pg->unlock();
}

// 通过一次独立调度请求下一个巡检区间。
void PGScrubGetNextChunk::run([[maybe_unused]] OSD* osd,
			       OSDShard* sdata,
			       PGRef& pg,
			       ThreadPool::TPHandle& handle)
{
  // 让当前活动的 PG 转发选择下一段的事件。
  pg->scrub_send_get_next_chunk(epoch_queued, handle);
  // 不跨两次区间调度持有 PG 锁。
  pg->unlock();
}

// 把所选区间仍忙的结果交给巡检器。
void PGScrubChunkIsBusy::run([[maybe_unused]] OSD* osd,
			      OSDShard* sdata,
			      PGRef& pg,
			      ThreadPool::TPHandle& handle)
{
  // 以排队版本转发忙事件，由状态机决定何时再试。
  pg->scrub_send_chunk_busy(epoch_queued, handle);
  // 等待区间可用期间无需占用本次取得的锁。
  pg->unlock();
}

// 通知巡检器所选区间已可用。
void PGScrubChunkIsFree::run([[maybe_unused]] OSD* osd,
			      OSDShard* sdata,
			      PGRef& pg,
			      ThreadPool::TPHandle& handle)
{
  // 向活动 PG 投递可用事件，与区间忙走不同的状态转换。
  pg->scrub_send_chunk_free(epoch_queued, handle);
  // 转发返回后释放 PG 锁。
  pg->unlock();
}

// 使用入队前预留的推送名额尝试启动一批恢复工作。
void PGRecovery::run(
  OSD *osd,
  OSDShard *sdata,
  PGRef& pg,
  ThreadPool::TPHandle &handle)
{
  osd->logger->tinc(
    l_osd_recovery_queue_lat,
    ceph_clock_now() - time_queued);
  // 需要延时时由定时回调携带预留数重排，否则即使 PG 已重置也会在下游归还名额。
  osd->do_recovery(pg.get(), epoch_queued, reserved_pushes, priority, handle);
  // 释放本次调度取得的锁，已经启动的恢复可继续异步进行。
  pg->unlock();
}

// 在取得 PG 锁的工作线程中完成恢复回调。
void PGRecoveryContext::run(
  OSD *osd,
  OSDShard *sdata,
  PGRef& pg,
  ThreadPool::TPHandle &handle)
{
  osd->logger->tinc(
    l_osd_recovery_context_queue_lat,
    ceph_clock_now() - time_queued);
  // 先解除独占指针的所有权，因 complete 会在调用 finish 后自行删除回调。
  c.release()->complete(handle);
  // 回调在锁内运行，返回后才允许其他工作修改同一 PG。
  pg->unlock();
}

// 将一次分批删除交给对等状态机执行。
void PGDelete::run(
  OSD *osd,
  OSDShard *sdata,
  PGRef& pg,
  ThreadPool::TPHandle &handle)
{
  // 下游用排队版本构造 DeleteSome 并接管解锁，本层无需再访问 PG。
  osd->dequeue_delete(sdata, pg.get(), epoch_queued, handle);
}

// 网络恢复消息与普通消息共用 OSD 分派路径。
void PGRecoveryMsg::run(
  OSD *osd,
  OSDShard *sdata,
  PGRef& pg,
  ThreadPool::TPHandle &handle)
{
  auto latency = ceph_clock_now() - time_queued;
  switch (op->get_req()->get_type()) {
  case MSG_OSD_PG_PUSH:
    osd->logger->tinc(l_osd_recovery_push_queue_lat, latency);
    break;
  case MSG_OSD_PG_PUSH_REPLY:
    osd->logger->tinc(l_osd_recovery_push_reply_queue_lat, latency);
    break;
  case MSG_OSD_PG_PULL:
    osd->logger->tinc(l_osd_recovery_pull_queue_lat, latency);
    break;
  case MSG_OSD_PG_BACKFILL:
    osd->logger->tinc(l_osd_recovery_backfill_queue_lat, latency);
    break;
  case MSG_OSD_PG_BACKFILL_REMOVE:
    osd->logger->tinc(l_osd_recovery_backfill_remove_queue_lat, latency);
    break;
  case MSG_OSD_PG_SCAN:
    osd->logger->tinc(l_osd_recovery_scan_queue_lat, latency);
    break;
  }
  // 由 OSD 检查 PG 是否正在删除，仍可处理时才进入请求分派。
  osd->dequeue_op(pg, op, handle);
  // 下游提前返回或将请求留待后续处理时也要释放本次取得的 PG 锁。
  pg->unlock();
}

}
