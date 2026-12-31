// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/common_fwd.h"
#include "common/perf_counters.h"
#include "common/perf_counters_key.h"

// OSD 业务路径按这些编号更新同一组指标，槽位由编号减去下界再减一得到。
enum osd_counter_idx_t {
  // 下界本身不占槽，后续每个有效编号都须在构造器中指定类型。
  l_osd_first = 10000,
  // 主端创建复制操作时增加、移除时减少，表示当前在途量。
  l_osd_op_wip,
  // 进入 log_op_stats 的客户端操作数，提前返回的请求未必计入。
  l_osd_op,
  // 按操作上下文累计写入字节。
  l_osd_op_inb,
  // 按操作上下文累计读出字节。
  l_osd_op_outb,
  // 从消息接收到记账点，包含调度和等待。
  l_osd_op_lat,
  // 从最近一次 dequeue_op 到记账点。
  l_osd_op_process_lat,
  // 从出队到 execute_ctx 返回，不等待后续异步提交。
  l_osd_op_prepare_lat,
  // 可读且未同时标记可写的请求数。
  l_osd_op_r,
  // 只读分支累计返回的数据字节。
  l_osd_op_r_outb,
  // 读请求自接收起的平均耗时。
  l_osd_op_r_lat,
  // 按总延迟和读出字节联合分桶。
  l_osd_op_r_lat_outb_hist,
  // 读请求自出队起的平均处理时间。
  l_osd_op_r_process_lat,
  // 读路径执行上下文返回时采集准备耗时。
  l_osd_op_r_prepare_lat,
  // 读写混合与读分支之外，可写或可执行缓存操作的请求数。
  l_osd_op_w,
  // 写分支累计的输入字节。
  l_osd_op_w_inb,
  // 写请求总耗时可包含等待复制提交的时间。
  l_osd_op_w_lat,
  // 按写请求总延迟和输入字节联合分桶。
  l_osd_op_w_lat_inb_hist,
  // 写请求从出队到写统计更新的耗时。
  l_osd_op_w_process_lat,
  // 写准备阶段在执行上下文返回时结束。
  l_osd_op_w_prepare_lat,
  // 同时具有读写能力的请求只在这个分类计一次。
  l_osd_op_rw,
  // 混合操作的写入字节独立累计。
  l_osd_op_rw_inb,
  // 混合操作的读出字节独立累计。
  l_osd_op_rw_outb,
  // 同一混合操作的读写部分共享一次总延迟。
  l_osd_op_rw_lat,
  // 以写入量为大小轴观察混合操作的总延迟。
  l_osd_op_rw_lat_inb_hist,
  // 以读出量为大小轴记录同一批混合操作。
  l_osd_op_rw_lat_outb_hist,
  // 混合操作从出队起计处理时间。
  l_osd_op_rw_process_lat,
  // 混合操作在准备阶段结束时单独取样。
  l_osd_op_rw_prepare_lat,

  // 目标暂不可读而进入等待的次数。
  l_osd_op_delayed_unreadable,
  // 操作需要等待对象解除降级的次数。
  l_osd_op_delayed_degraded,

  // 收包到进入 enqueue_op，可能已经包含会话等图时间。
  l_osd_op_before_queue_op_lat,
  // 收包到持有 PG 锁进入 dequeue_op，重新调度可对同一消息再次采样。
  l_osd_op_before_dequeue_op_lat,

  // 非主分片收到的读请求数。
  l_osd_replica_read,
  // 副本缺少对象头或克隆时，以 EAGAIN 要求改走主端。
  l_osd_replica_read_redirect_missing,
  // 未稳定的写使副本无法安全读时记录重定向。
  l_osd_replica_read_redirect_conflict,
  // 副本通过可读性判断的次数，此时仍可能在查找对象上下文时失败。
  l_osd_replica_read_served,

  // 从端子操作总数，与客户端操作分开统计。
  l_osd_sop,
  // 子操作消息数据段的字节数，拉取请求不贡献数据。
  l_osd_sop_inb,
  // 从接收子操作消息开始计算延迟。
  l_osd_sop_lat,
  // 复制写子操作次数。
  l_osd_sop_w,
  // 复制写携带的数据段字节。
  l_osd_sop_w_inb,
  // 复制写在从端记账时的接收后耗时。
  l_osd_sop_w_lat,
  // 接收侧拉取子操作的计数槽。
  l_osd_sop_pull,
  // 拉取子操作只记录耗时和次数。
  l_osd_sop_pull_lat,
  // 接收侧推送子操作的计数槽。
  l_osd_sop_push,
  // 收到的推送载荷字节。
  l_osd_sop_push_inb,
  // 推送子操作从接收到统计时的耗时。
  l_osd_sop_push_lat,

  // 为发起拉取的一侧保留请求计数。
  l_osd_pull,
  // 构造恢复推送时累计推送次数。
  l_osd_push,
  // 累计推送的数据段长度，单位为字节。
  l_osd_push_outb,

  // 每轮按实际启动的恢复操作数量累加。
  l_osd_rop,
  // 恢复量按后端传入的增量累计，复制路径还加上 OMAP 条目数。
  l_osd_rbytes,

  // 恢复数据推送消息等待执行的时间。
  l_osd_recovery_push_queue_lat,
  // 推送应答独立计时，便于区分数据和确认消息的排队。
  l_osd_recovery_push_reply_queue_lat,
  // 请求对端提供恢复数据的消息排队时间。
  l_osd_recovery_pull_queue_lat,
  // 回填进度等控制消息的排队时间。
  l_osd_recovery_backfill_queue_lat,
  // 回填删除消息与普通回填消息分开采样。
  l_osd_recovery_backfill_remove_queue_lat,
  // 回填扫描消息等待调度的时间。
  l_osd_recovery_scan_queue_lat,

  // 本地 PG 恢复任务从排队到开始执行的耗时。
  l_osd_recovery_queue_lat,
  // 恢复回调排队到移交 complete 前的耗时。
  l_osd_recovery_context_queue_lat,

  // 心跳更新时将平均负载放大一百倍，取不到时写零。
  l_osd_loadavg,
  // 从缓冲区库采样直接复用 CRC 的累计次数。
  l_osd_cached_crc,
  // 需要调整已有校验值后复用的累计次数。
  l_osd_cached_crc_adjusted,
  // 未能复用缓存校验值的累计次数。
  l_osd_missed_crc,

  // 本地 PG 集合大小随映射更新。
  l_osd_pg,
  // 本机承担主角色的 PG 数。
  l_osd_pg_primary,
  // 本机承担非主成员角色的 PG 数。
  l_osd_pg_replica,
  // 本地保留但不再承担正常角色的 PG 数。
  l_osd_pg_stray,
  // 进入删除状态时增加，离开时减少。
  l_osd_pg_removing,
  // 当前心跳目标集合的大小。
  l_osd_hb_to,
  // 按收到的映射消息计数，一条可含多个版本。
  l_osd_map,
  // 累计消息首尾 epoch 之间的闭区间长度。
  l_osd_mape,
  // 首版本未超过本地最新版本时，从首版本计到本地最新版本。
  l_osd_mape_dup,
  // 累计消息中完整映射的条目数。
  l_osd_full_map_received,
  // 累计消息中增量映射的条目数。
  l_osd_inc_map_received,

  // 此槽按累计事件注册，不能用来读取会话或 PG 当前等待映射的请求数。
  l_osd_waiting_for_map,

  // 按版本查找已解码 OSDMap 并命中。
  l_osd_map_cache_hit,
  // 已解码映射缓存无法满足查找的次数。
  l_osd_map_cache_miss,
  // 未命中且请求版本早于缓存下界的次数。
  l_osd_map_cache_miss_low,
  // 只对低于下界的未命中累计版本差并求平均。
  l_osd_map_cache_miss_low_avg,
  // 完整或增量映射的编码缓冲命中次数。
  l_osd_map_bl_cache_hit,
  // 编码缓冲缺失时累计，与已解码映射缓存分开。
  l_osd_map_bl_cache_miss,

  // 最近采样的总容量，单位为字节。
  l_osd_stat_bytes,
  // 最近采样的已用空间字节数。
  l_osd_stat_bytes_used,
  // 最近采样的可用空间字节数。
  l_osd_stat_bytes_avail,

  // 按 RADOS 对象复制操作计数。
  l_osd_copyfrom,

  // 从基础层提升对象到缓存层的次数。
  l_osd_tier_promote,
  // 阻塞式回写的计数槽。
  l_osd_tier_flush,
  // 阻塞式回写失败次数。
  l_osd_tier_flush_fail,
  // 尝试式回写与阻塞式回写分开计数。
  l_osd_tier_try_flush,
  // 尝试式回写未能完成的次数。
  l_osd_tier_try_flush_fail,
  // 缓存层驱逐对象的次数，含代理发起的驱逐。
  l_osd_tier_evict,
  // 以白化标记遮蔽下层对象的次数。
  l_osd_tier_whiteout,
  // 置脏事件累计值，不能据此读取当前脏对象数。
  l_osd_tier_dirty,
  // 清除脏标记的次数。
  l_osd_tier_clean,
  // 分层代理因等待而推迟工作的次数。
  l_osd_tier_delay,
  // 将读转交下层处理的次数。
  l_osd_tier_proxy_read,
  // 将写转交下层处理的次数。
  l_osd_tier_proxy_write,

  // 分层代理开始一轮工作的次数。
  l_osd_agent_wake,
  // 代理扫描时跳过不适合处理的对象次数。
  l_osd_agent_skip,
  // 代理发起的对象回写次数。
  l_osd_agent_flush,
  // 代理驱逐是缓存层驱逐的一个来源。
  l_osd_agent_evict,

  // 已有对象上下文可复用的次数。
  l_osd_object_ctx_cache_hit,
  // 查询对象上下文的总次数，可作命中率分母。
  l_osd_object_ctx_cache_total,

  // 缓存层发现对象已存在，与内存中的上下文命中分开计数。
  l_osd_op_cache_hit,
  // 从发起回写到回调记账的时间。
  l_osd_tier_flush_lat,
  // 提升对象时跨异步操作记录的耗时。
  l_osd_tier_promote_lat,
  // 代理读取从发起到回调的耗时。
  l_osd_tier_r_lat,

  // 更新 PG 信息时累计，包含可走快速路径的更新。
  l_osd_pg_info,
  // 以快速属性保存 PG 信息的次数。
  l_osd_pg_fastinfo,
  // 需要写入大块 PG 元数据的次数。
  l_osd_pg_biginfo,

  // scrubber related. Here, as the rest of the scrub counters
  // are labeled, and histograms do not fully support labels.
  // 仅成功预留按从端数量和完成时长联合取样，各类池共用。
  l_osd_scrub_reservation_dur_hist,

  // 因超时或进入阻止名单而清理的监听计入同一项。
  l_osd_watch_timeouts,

  // scrub I/O (no EC vs. replicated differentiation)
  // 两种池共用 OMAP 索引，读取头部的调用单独计数。
  l_osd_scrub_omapgetheader_cnt,  ///< omap get header calls count
  // 按读得的头部缓冲区长度累计字节。
  l_osd_scrub_omapgetheader_bytes,  ///< bytes read by omap get header
  // 单独累计遍历 OMAP 内容的读取次数。
  l_osd_scrub_omapget_cnt,      ///< omap get calls count
  // 累计巡检遍历内容时记录的 OMAP 字节。
  l_osd_scrub_omapget_bytes,    ///< total bytes read by omap get

  // ----   scrub I/O - replicated pools
  // 复制池巡检获取对象属性的调用次数。
  l_osd_scrub_rppool_getattr_cnt, ///< get_attr calls count
  // 复制池查询对象状态的调用次数。
  l_osd_scrub_rppool_stats_cnt, ///< stats calls count
  // 复制池读取对象数据的次数。
  l_osd_scrub_rppool_read_cnt, ///< read calls count
  // 按复制后端实际读出的字节累计。
  l_osd_scrub_rppool_read_bytes, ///< total bytes read

  // ----   scrub I/O - EC
  // 纠删码池读取属性的次数与复制池分开。
  l_osd_scrub_ec_getattr_cnt, ///< get_attr calls count
  // 纠删码池查询分片状态的次数。
  l_osd_scrub_ec_stats_cnt, ///< stats calls count
  // 巡检读取纠删码分片的调用次数。
  l_osd_scrub_ec_read_cnt, ///< read calls count
  // 累计纠删码后端读取的分片字节。
  l_osd_scrub_ec_read_bytes, ///< total bytes read

  // ----   scrub - replicated pools
  // 复制池创建巡检会话时即计入尝试。
  l_osd_scrub_rppool_started, ///< scrubs that got started
  // 进入活动巡检状态时计数，允许跳过预留的会话也可到达。
  l_osd_scrub_rppool_active_started, ///< scrubs that got past replicas reservation
  // 收到巡检完成事件后记录成功。
  l_osd_scrub_rppool_successful, ///< successful scrubs count
  // 按成功会话的持续时间取样。
  l_osd_scrub_rppool_successful_elapsed, ///< time to complete a successful scrub
  // 退出活动状态时仍有起始时间，说明没有走成功收尾。
  l_osd_scrub_rppool_failed, ///< failed scrubs count
  // 从会话开始算到中途退出。
  l_osd_scrub_rppool_failed_elapsed, ///< time from start to failure
  // 写入对象落在当前巡检的左闭右开区间内。
  l_osd_scrub_rppool_write_intersects, ///< client write op intersects chunk range
  // 写入未能抢占巡检而被阻挡，属于相交写入的子集。
  l_osd_scrub_rppool_write_blocked, ///< write op did not preempt the scrub

  // ----   scrub reservation process - replicated pools

  // 复制池完成整轮从端预留才计一次成功。
  /// successful replicas reservation count
  l_osd_scrub_rppool_reserv_success,
  // 成功样本覆盖从开始申请到预留完成的时间。
  /// time to complete a successful replicas reservation
  l_osd_scrub_rppool_reserv_successful_elapsed,
  // 销毁预留对象时仍在计时，按中止收尾。
  /// failed attempt to reserve replicas due to an abort
  l_osd_scrub_rppool_reserv_aborted,
  // 从端拒绝申请单列，避免与本地中止混淆。
  /// reservation failed due to a 'rejected' response
  l_osd_scrub_rppool_reserv_rejected,
  // 高优先级巡检免预留时不计成败。
  /// reservation skipped for high-priority scrubs
  l_osd_scrub_rppool_reserv_skipped,
  // 已开启计时的失败预留共用耗时项。
  /// time for a replicas reservation process to fail
  l_osd_scrub_rppool_reserv_failed_elapsed,
  // 最近一次申请涉及的非本地成员数，按次覆盖。
  /// number of replicas
  l_osd_scrub_rppool_reserv_secondaries_num,


  // ----   scrub - EC
  // 纠删码池巡检会话的尝试次数。
  l_osd_scrub_ec_started, ///< scrubs that got started
  // 纠删码巡检开始活动阶段的次数。
  l_osd_scrub_ec_active_started, /// scrubs that got past secondaries reservation
  // 纠删码巡检收到完成事件的次数。
  l_osd_scrub_ec_successful, ///< successful scrubs count
  // 纠删码巡检成功会话的耗时样本。
  l_osd_scrub_ec_successful_elapsed, ///< time to complete a successful scrub
  // 活动中的纠删码巡检提前退出次数。
  l_osd_scrub_ec_failed, ///< failed scrubs count
  // 纠删码巡检中止时累计已经历的时间。
  l_osd_scrub_ec_failed_elapsed, ///< time from start to failure
  // 目标落入纠删码巡检选定范围的写次数。
  l_osd_scrub_ec_write_intersects, ///< client write op intersects chunk range
  // 纠删码巡检未让出范围而阻塞写的次数。
  l_osd_scrub_ec_write_blocked, ///< write op did not preempt the scrub

  // ----   scrub reservation process - EC

  // 纠删码池完成所有所需分片预留的次数。
  /// successful replicas reservation count
  l_osd_scrub_ec_reserv_success,
  // 分片预留完成时记录整轮耗时。
  /// time to complete a successful replicas reservation
  l_osd_scrub_ec_reserv_successful_elapsed,
  // 预留尚未决出结果就退出时计中止。
  /// failed attempt to reserve replicas due to an abort
  l_osd_scrub_ec_reserv_aborted,
  // 对端明确拒绝分片预留的次数。
  /// reservation failed due to a 'rejected' response
  l_osd_scrub_ec_reserv_rejected,
  // 免申请的纠删码巡检单列，不进入成功直方图。
  /// reservation skipped for high-priority scrubs
  l_osd_scrub_ec_reserv_skipped,
  // 分片预留失败时从申请起点计算时长。
  /// time for a replicas reservation process to fail
  l_osd_scrub_ec_reserv_failed_elapsed,
  // 当前记录的目标分片数剔除本机分片。
  /// number of replicas
  l_osd_scrub_ec_reserv_secondaries_num,

  // ----   write fan-out - stretch (EC and replicated)
  // 按发往远端区域的子写计数，一次客户端写可能扇出多次。
  l_osd_stretch_cross_zone_write_ops,
  // 跨区子写发送的数据字节。
  l_osd_stretch_cross_zone_write_bytes,
  // 匹配到远端子写应答时记录往返时间。
  l_osd_stretch_cross_zone_write_lat,
  // 将子写往返耗时与发送字节配对。
  l_osd_stretch_cross_zone_write_lat_hist,

  // ----   recovery pushed - stretch (EC and replicated)
  // 恢复时向远端区域推送的次数。
  l_osd_stretch_cross_zone_recovery_push_ops,
  // 单独累计跨区恢复推送的数据量，单位为字节。
  l_osd_stretch_cross_zone_recovery_push_bytes,
  // 恢复推送发出到收到对应应答的耗时。
  l_osd_stretch_cross_zone_recovery_push_lat,
  // 按推送载荷大小观察跨区恢复往返延迟。
  l_osd_stretch_cross_zone_recovery_push_lat_hist,

  // ----   remote-zone reads - stretch (EC and replicated recovery pulls)
  // 跨区纠删码子读与复制池恢复拉取共用次数项。
  l_osd_stretch_cross_zone_read_ops,
  // 纠删码子读要求获取的字节数，不含复制池拉取请求。
  l_osd_stretch_cross_zone_read_sent_bytes,
  // 从远端分片或副本实际收到的字节数。
  l_osd_stretch_cross_zone_read_recv_bytes,
  // 跨区子读和恢复拉取的往返耗时。
  l_osd_stretch_cross_zone_read_lat,
  // 读直方图以收到的字节数为大小轴。
  l_osd_stretch_cross_zone_read_lat_hist,

  // 上界不对应可更新的指标。
  l_osd_last,
};

// 构造业务指标组并交给调用方注册到性能计数器集合。
PerfCounters *build_osd_logger(CephContext *cct);

// PeeringState perf counters
// PeeringState 退出各层状态时累计驻留时间，父子状态的计时区间可能重叠。
enum {
  // 恢复状态指标使用独立编号区间，下界排除在外。
  rs_first = 20000,
  // 状态机初始分流前的驻留时间。
  rs_initial_latency,
  // Started 外层状态覆盖其内部各阶段。
  rs_started_latency,
  // 映射变化后重置配对状态的驻留时间。
  rs_reset_latency,
  // Start 分派角色所处阶段单独计时。
  rs_start_latency,
  // 主角色状态覆盖配对和后续活动阶段。
  rs_primary_latency,
  // 主端为确定权威历史进行配对的时长。
  rs_peering_latency,
  // 处于回填状态的时间，与申请回填资源的等待分开。
  rs_backfilling_latency,
  // 等待远端批准回填预留的时长。
  rs_waitremotebackfillreserved_latency,
  // 等待本地回填配额的时长。
  rs_waitlocalbackfillreserved_latency,
  // 退出未执行回填的状态时采样。
  rs_notbackfilling_latency,
  // 从端处于未恢复状态的时长。
  rs_repnotrecovering_latency,
  // 从端等待恢复资源预留的时长。
  rs_repwaitrecoveryreserved_latency,
  // 从端等待回填资源预留的时长。
  rs_repwaitbackfillreserved_latency,
  // 从端进入恢复状态后累计的驻留时间。
  rs_reprecovering_latency,
  // 从开始激活到离开激活阶段的耗时。
  rs_activating_latency,
  // 主端等待本地恢复资源的时间。
  rs_waitlocalrecoveryreserved_latency,
  // 主端等待对端恢复预留的时间。
  rs_waitremoterecoveryreserved_latency,
  // 恢复状态的单次驻留时间，可短于完整重建窗口。
  rs_recovering_latency,
  // 已恢复状态与最终清洁状态单独计时。
  rs_recovered_latency,
  // 记录 PG 保持清洁状态的时长。
  rs_clean_latency,
  // 主端活动状态可包含恢复和回填子阶段。
  rs_active_latency,
  // 从端处于活动状态的时间。
  rs_replicaactive_latency,
  // 本地 PG 处于游离状态的时长。
  rs_stray_latency,
  // 配对时收集成员 PG 信息的耗时。
  rs_getinfo_latency,
  // 获取权威日志阶段的驻留时间。
  rs_getlog_latency,
  // 等待映射反映 acting 集合调整的时间。
  rs_waitactingchange_latency,
  // 缺少足够历史以完成配对时的驻留时间。
  rs_incomplete_latency,
  // 配对进入 Down 状态后的等待时间。
  rs_down_latency,
  // 获取其他成员缺失对象信息的时长。
  rs_getmissing_latency,
  // 等待映射中的 up_thru 满足要求的时间。
  rs_waitupthru_latency,
  // 主端停留在未执行恢复状态的时间。
  rs_notrecovering_latency,
  // 处理同伴日志时检测到统计失效的次数。
  rs_process_log_stats_invalidated,
  // 拆分对父 PG 统计的影响单独记账。
  rs_pg_split_parent_stats_invalidated,
  // 拆分对新子 PG 统计的影响单独记账。
  rs_pg_split_child_stats_invalidated,
  // 更新 PG 统计时发现失效的次数。
  rs_update_stats_invalidated,
  // 追加日志时发现统计失效的次数。
  rs_append_log_stats_invalidated,
  // 合并日志时发现统计失效的次数。
  rs_merge_log_stats_invalidated,
  // 主端从失去冗余或放置健康到恢复清洁的窗口，含没有搬运数据的等待。
  rs_pg_vulnerability_duration,
  // 跨 PG 保留最短非零暴露时长，初值零表示尚无样本。
  rs_pg_vulnerability_duration_min,
  // 按一次重建累计恢复与回填的活动时间，暂停期间不计。
  rs_pg_rebuild_duration,
  // 各 PG 通过原子更新保留最短非零重建时间。
  rs_pg_rebuild_duration_min,
  // 预留统计失效总数槽，分项递增不会自动汇总至此。
  rs_stats_invalidated,
  // 等待本地池迁移资源的时间。
  rs_waitlocalpoolmigrationreserved_latency,
  // 等待远端池迁移预留的时间。
  rs_waitremotepoolmigrationreserved_latency,
  // 未进行迁移的状态也在退出时计时。
  rs_notmigrating_latency,
  // 从端等待迁移预留的驻留时间。
  rs_repwaitmigrationreserved_latency,
  // 按迁移源角色记录状态时长。
  rs_migratingsource_latency,
  // 按迁移目标角色记录状态时长。
  rs_migratingtarget_latency,
  // 恢复状态组的排他上界。
  rs_last,
};

// 返回由各 PG 共用的状态统计组，调用方负责注册。
PerfCounters *build_recoverystate_perf(CephContext *cct);

// Scrubber perf counters. There are four sets (shallow vs. deep,
// EC vs. replicated) of these counters:
// 每组标签复用相同的相对索引，事件只写入所选池类型和巡检深度对应的实例。
enum {
  // 标签组内首个有效索引紧随下界。
  scrbcnt_first = 20500,

  // -- interruptions of various types
  // 巡检检测到本地或对端被抢占的次数。
  /// # preemptions
  scrbcnt_preempted,
  // 选取对象区间前计数，包含之后发现繁忙的尝试。
  /// # chunks selection performed
  scrbcnt_chunks_selected,
  // 无法立即使用候选区间的次数。
  /// # busy chunks
  scrbcnt_chunks_busy,
  // 进入等待对象解锁状态的次数。
  /// # waiting on object events
  scrbcnt_blocked,

  // 每个标签实例到此结束，不给上界分配计数槽。
  scrbcnt_last,
};

// 用调用者提供的标签构造一组巡检事件指标，由 OsdScrub 保存并注册。
PerfCounters *build_scrub_labeled_perf(CephContext *cct, std::string label);
