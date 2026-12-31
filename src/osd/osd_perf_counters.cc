// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd_perf_counters.h"
#include "include/common_fwd.h"


// 为业务路径定义各编号的类型、单位和采样维度，创建后由 OSD 注册到进程的计数器集合。
PerfCounters *build_osd_logger(CephContext *cct) {
  // 构造器只接受两端哨兵之间的编号，同一槽位不能定义两次。
  PerfCountersBuilder osd_plb(cct, "osd", l_osd_first, l_osd_last);

  // Latency axis configuration for op histograms, values are in nanoseconds
  // 调用方传入纳秒，轴名虽写微秒，量化步长 100000 纳秒才对应 100 微秒。
  PerfHistogramCommon::axis_config_d op_hist_x_axis_config{
    "Latency (usec)",
    PerfHistogramCommon::SCALE_LOG2, ///< Latency in logarithmic scale
    0,                               ///< Start at 0
    100000,                          ///< Quantization unit is 100usec
    32,                              ///< Enough to cover much longer than slow requests
  };

  // Op size axis configuration for op histograms, values are in bytes
  // 大小轴按字节以 512 为基本步长对数分桶，读写方向由每次 hinc 的第二个数值决定。
  PerfHistogramCommon::axis_config_d op_hist_y_axis_config{
    "Request size (bytes)",
    PerfHistogramCommon::SCALE_LOG2, ///< Request size in logarithmic scale
    0,                               ///< Start at 0
    512,                             ///< Quantization unit is 512 bytes
    32,                              ///< Enough to cover requests larger than GB
  };


  // All the basic OSD operation stats are to be considered useful
  // 未显式指定优先级的后续指标继承此值，它不影响请求调度顺序。
  osd_plb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);

  // 复制操作创建和移除分别增减，使用可回落的当前值。
  osd_plb.add_u64(
    l_osd_op_wip, "op_wip",
    "Replication operations currently being processed (primary)");
  // 写提交回调和读结果处理都可调用 log_op_stats，在这里共用一个操作总数。
  osd_plb.add_u64_counter(
    l_osd_op, "op",
    "Client operations",
    "ops", PerfCountersBuilder::PRIO_CRITICAL);
  // 将操作上下文中的写入量汇入总输入，按字节标注。
  osd_plb.add_u64_counter(
    l_osd_op_inb,   "op_in_bytes",
    "Client operations total write size",
    "wr", PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));
  // 操作返回的数据按相反方向计入输出。
  osd_plb.add_u64_counter(
    l_osd_op_outb,  "op_out_bytes",
    "Client operations total read size",
    "rd", PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));
  // 总延迟以消息接收时间为起点，结束于操作记账时。
  osd_plb.add_time_avg(
    l_osd_op_lat,   "op_latency",
    "Latency of client operations (including queue time)",
    "l", 9);
  // 处理时间改用最近一次出队时间，先前等图和重新调度的时间由总延迟体现。
  osd_plb.add_time_avg(
    l_osd_op_process_lat, "op_process_latency",
    "Latency of client operations (excluding queue time)");
  // 准备时间在 execute_ctx 返回后就能采集，异步写提交此时可能仍未完成。
  osd_plb.add_time_avg(
    l_osd_op_prepare_lat, "op_prepare_latency",
    "Latency of client operations (excluding queue time and wait for finished)");

  // 对象不可读导致的等待按发生次数累计，解除等待时不回减。
  osd_plb.add_u64_counter(
    l_osd_op_delayed_unreadable, "op_delayed_unreadable",
    "Count of ops delayed due to target object being unreadable");
  // 需要等降级对象恢复的路径使用另一项，便于区分等待原因。
  osd_plb.add_u64_counter(
    l_osd_op_delayed_degraded, "op_delayed_degraded",
    "Count of ops delayed due to target object being degraded");

  // 分类时先排除同时可写的请求，再将剩余可读操作归入读组。
  osd_plb.add_u64_counter(
    l_osd_op_r, "op_r", "Client read operations");
  // 读分支按输出量统计，口径与下方直方图大小轴对应。
  osd_plb.add_u64_counter(
    l_osd_op_r_outb, "op_r_out_bytes", "Client data read", NULL, PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  // 读请求总延迟包含进入 PG 前的等待。
  osd_plb.add_time_avg(
    l_osd_op_r_lat, "op_r_latency",
    "Latency of read operation (including queue time)");
  // 将同一读样本的纳秒延迟与读出字节落到一个二维桶。
  osd_plb.add_u64_counter_histogram(
    l_osd_op_r_lat_outb_hist, "op_r_latency_out_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of operation latency (including queue time) + data read");
  // 从出队开始计时，便于和读总延迟对照。
  osd_plb.add_time_avg(
    l_osd_op_r_process_lat, "op_r_process_latency",
    "Latency of read operation (excluding queue time)");
  // 读操作的准备时间在上下文执行返回处单独更新。
  osd_plb.add_time_avg(
    l_osd_op_r_prepare_lat, "op_r_prepare_latency",
    "Latency of read operations (excluding queue time and wait for finished)");
  // 未落入读写混合或读分支的缓存操作也可计入写组。
  osd_plb.add_u64_counter(
    l_osd_op_w, "op_w", "Client write operations");
  // 写入量取操作上下文记录的字节数。
  osd_plb.add_u64_counter(
    l_osd_op_w_inb, "op_w_in_bytes", "Client data written");
  // 写提交时记账的请求会把等待提交时间算入总延迟。
  osd_plb.add_time_avg(
    l_osd_op_w_lat,  "op_w_latency",
    "Latency of write operation (including queue time)");
  // 写直方图配对总延迟和输入字节，不用应答大小。
  osd_plb.add_u64_counter_histogram(
    l_osd_op_w_lat_inb_hist, "op_w_latency_in_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of operation latency (including queue time) + data written");
  // 写处理时间剔除最近一次出队以前的等待。
  osd_plb.add_time_avg(
    l_osd_op_w_process_lat, "op_w_process_latency",
    "Latency of write operation (excluding queue time)");
  // 准备样本先于异步收尾即可记录，样本数不必与提交计数相同。
  osd_plb.add_time_avg(
    l_osd_op_w_prepare_lat, "op_w_prepare_latency",
    "Latency of write operations (excluding queue time and wait for finished)");
  // 读写标志同时成立时优先归入混合组，避免在两个单向组重复计数。
  osd_plb.add_u64_counter(
    l_osd_op_rw, "op_rw",
    "Client read-modify-write operations");
  // 单独保留混合操作写入的字节数。
  osd_plb.add_u64_counter(
    l_osd_op_rw_inb, "op_rw_in_bytes",
    "Client read-modify-write operations write in", NULL, PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  // 同一操作读出的字节另计，不能用输入量推断。
  osd_plb.add_u64_counter(
    l_osd_op_rw_outb,"op_rw_out_bytes",
    "Client read-modify-write operations read out ", NULL, PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  // 混合操作整体取一次总延迟样本。
  osd_plb.add_time_avg(
    l_osd_op_rw_lat, "op_rw_latency",
    "Latency of read-modify-write operation (including queue time)");
  // 按写入量对这次混合操作的延迟分桶。
  osd_plb.add_u64_counter_histogram(
    l_osd_op_rw_lat_inb_hist, "op_rw_latency_in_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of rw operation latency (including queue time) + data written");
  // 复用相同延迟按读出量再分桶，两张图不能相加求请求数。
  osd_plb.add_u64_counter_histogram(
    l_osd_op_rw_lat_outb_hist, "op_rw_latency_out_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of rw operation latency (including queue time) + data read");
  // 混合操作从最近一次出队开始计处理时间。
  osd_plb.add_time_avg(
    l_osd_op_rw_process_lat, "op_rw_process_latency",
    "Latency of read-modify-write operation (excluding queue time)");
  // 准备阶段按相同的读写标志分组。
  osd_plb.add_time_avg(
    l_osd_op_rw_prepare_lat, "op_rw_prepare_latency",
    "Latency of read-modify-write operations (excluding queue time and wait for finished)");
  // enqueue_op 从收包起算，包含会话因队首映射版本不足而推迟分发的时间。
  osd_plb.add_time_avg(l_osd_op_before_queue_op_lat, "op_before_queue_op_lat",
    "Latency of IO before calling queue(before really queue into ShardedOpWq)"); // client io before queue op_wq latency

  // Now we move on to some more obscure stats, revert to assuming things
  // are low priority unless otherwise specified.
  // 此后未覆盖优先级的统计使用调试级，直到巡检指标前再次切换。
  osd_plb.set_prio_default(PerfCountersBuilder::PRIO_DEBUGONLY);

  // 工作线程取得 PG 锁后仍从收包起算，PG 等图后从队首重入会再次记录并重设出队时间。
  osd_plb.add_time_avg(l_osd_op_before_dequeue_op_lat, "op_before_dequeue_op_lat",
    "Latency of IO before calling dequeue_op(already dequeued and get PG lock)"); // client io before dequeue_op latency


  // 在非主端接到读操作时先计数，后续仍可能重定向。
  osd_plb.add_u64_counter(
    l_osd_replica_read, "replica_read", "Count of replica reads received");
  // 副本缺失对象头或克隆时回送 EAGAIN，提示客户端改向主端重试。
  osd_plb.add_u64_counter(
    l_osd_replica_read_redirect_missing,
    "replica_read_redirect_missing",
    "Count of replica reads redirected to primary due to missing object");
  // 存在未稳定写时同样回送 EAGAIN，单独保留冲突原因。
  osd_plb.add_u64_counter(
    l_osd_replica_read_redirect_conflict,
    "replica_read_redirect_conflict",
    "Count of replica reads redirected to primary due to unstable write");
  // 通过 can_serve_read 后即计入本地服务，尚未确认最终读结果。
  osd_plb.add_u64_counter(
    l_osd_replica_read_served,
    "replica_read_served",
    "Count of replica reads served");

  // log_subop_stats 同时更新子操作总项与调用者指定的分类项。
  osd_plb.add_u64_counter(
    l_osd_sop, "subop", "Suboperations");
  // 拉取请求不带推送数据，跳过按消息数据段长度的累计。
  osd_plb.add_u64_counter(
    l_osd_sop_inb, "subop_in_bytes", "Suboperations total size", NULL, 0, unit_t(UNIT_BYTES));
  // 子操作耗时从消息接收时算起。
  osd_plb.add_time_avg(l_osd_sop_lat, "subop_latency", "Suboperations latency");

  // 复制写按从端处理的子操作计数。
  osd_plb.add_u64_counter(l_osd_sop_w, "subop_w", "Replicated writes");
  // 复制写数据段同时计入总输入量和写分项。
  osd_plb.add_u64_counter(
    l_osd_sop_w_inb, "subop_w_in_bytes", "Replicated written data size", NULL, 0, unit_t(UNIT_BYTES));
  // 写分项与子操作总项共用这次延迟。
  osd_plb.add_time_avg(
    l_osd_sop_w_lat, "subop_w_latency", "Replicated writes latency");
  // 为接收拉取请求定义次数项，和主动请求拉取的方向分开。
  osd_plb.add_u64_counter(
    l_osd_sop_pull, "subop_pull", "Suboperations pull requests");
  // 拉取分支不设输入字节项，只保留时长样本。
  osd_plb.add_time_avg(
    l_osd_sop_pull_lat, "subop_pull_latency", "Suboperations pull latency");
  // 接收推送使用独立的子操作编号。
  osd_plb.add_u64_counter(
    l_osd_sop_push, "subop_push", "Suboperations push messages");
  // 推送携带恢复数据，预留输入字节项。
  osd_plb.add_u64_counter(
    l_osd_sop_push_inb, "subop_push_in_bytes", "Suboperations pushed size", NULL, 0, unit_t(UNIT_BYTES));
  // 推送处理延迟与调度队列等待分别定义。
  osd_plb.add_time_avg(
    l_osd_sop_push_lat, "subop_push_latency", "Suboperations push latency");

  // 发送侧拉取次数独立于接收侧子操作组。
  osd_plb.add_u64_counter(l_osd_pull, "pull", "Pull requests sent");
  // 复制后端构造推送时记录发送侧次数。
  osd_plb.add_u64_counter(l_osd_push, "push", "Push messages sent");
  // 输出量按推送数据段长度累计，不含 OMAP 条目个数。
  osd_plb.add_u64_counter(l_osd_push_outb, "push_out_bytes", "Pushed size", NULL, 0, unit_t(UNIT_BYTES));

  // PrimaryLogPG 以本轮启动数量为增量，不等待恢复完成。
  osd_plb.add_u64_counter(
    l_osd_rop, "recovery_ops",
    "Started recovery operations",
    "rop", PerfCountersBuilder::PRIO_INTERESTING);

  // 复制后端传入数据长度加 OMAP 条目数，不能直接当作网络字节总量。
  osd_plb.add_u64_counter(
   l_osd_rbytes, "recovery_bytes",
   "recovery bytes",
   "rbt", PerfCountersBuilder::PRIO_INTERESTING);

  // PGRecoveryMsg 执行时按消息类型分流，推送数据在进入 dequeue_op 前先计排队时间。
  osd_plb.add_time_avg(
    l_osd_recovery_push_queue_lat,
    "l_osd_recovery_push_queue_latency",
    "MOSDPGPush queue latency");
  // 推送确认走独立队列耗时项，可与正向推送对照。
  osd_plb.add_time_avg(
    l_osd_recovery_push_reply_queue_lat,
    "l_osd_recovery_push_reply_queue_latency",
    "MOSDPGPushReply queue latency");
  // 拉取请求记录调度等待，尚未包含对端回传数据的时间。
  osd_plb.add_time_avg(
    l_osd_recovery_pull_queue_lat,
    "l_osd_recovery_pull_queue_latency",
    "MOSDPGPull queue latency");
  // 回填控制消息的等待与本地恢复任务分开。
  osd_plb.add_time_avg(
    l_osd_recovery_backfill_queue_lat,
    "l_osd_recovery_backfill_queue_latency",
    "MOSDPGBackfill queue latency");
  // 要求删除回填对象的消息单列。
  osd_plb.add_time_avg(
    l_osd_recovery_backfill_remove_queue_lat,
    "l_osd_recovery_backfill_remove_queue_latency",
    "MOSDPGBackfillDelete queue latency");
  // 扫描消息只量到开始处理，不包含扫描执行时间。
  osd_plb.add_time_avg(
    l_osd_recovery_scan_queue_lat,
    "l_osd_recovery_scan_queue_latency",
    "MOSDPGScan queue latency");

  // PGRecovery 在调用 do_recovery 前用当前时间减去排队时间。
  osd_plb.add_time_avg(
    l_osd_recovery_queue_lat,
    "l_osd_recovery_queue_latency",
    "PGRecovery queue latency");
  // PGRecoveryContext 在移交回调并调用 complete 前结束计时。
  osd_plb.add_time_avg(
    l_osd_recovery_context_queue_lat,
    "l_osd_recovery_context_queue_latency",
    "PGRecoveryContext queue latency");

  // 心跳路径按平均负载的一百倍写入整数，采样失败写零。
  osd_plb.add_u64(l_osd_loadavg, "loadavg", "CPU load");
  // CRC 三项从缓冲区库读取累计快照，使用 set 覆盖而非重复累加。
  osd_plb.add_u64(
    l_osd_cached_crc, "cached_crc", "Total number getting crc from crc_cache");
  // 校验值需调整后复用的情况单独采样。
  osd_plb.add_u64(
    l_osd_cached_crc_adjusted, "cached_crc_adjusted",
    "Total number getting crc from crc_cache with adjusting");
  // 未命中数与两种复用方式一起刷新。
  osd_plb.add_u64(l_osd_missed_crc, "missed_crc", 
    "Total number of crc cache misses");

  // consume_map 按本地 PG 集合重新设置总量。
  osd_plb.add_u64(l_osd_pg, "numpg", "Placement groups",
		  "pgs", PerfCountersBuilder::PRIO_USEFUL);
  // consume_map 统计角色时未逐个持有 PG 锁，主从数量可能与并发角色切换交错。
  osd_plb.add_u64(
    l_osd_pg_primary, "numpg_primary",
    "Placement groups for which this osd is primary");
  // 非主成员单列，也可对应纠删码分片。
  osd_plb.add_u64(
    l_osd_pg_replica, "numpg_replica",
    "Placement groups for which this osd is replica");
  // 游离 PG 尚可能留在本地，不能等同于正在删除。
  osd_plb.add_u64(
    l_osd_pg_stray, "numpg_stray",
    "Placement groups ready to be deleted from this osd");
  // 删除状态的进入和退出分别增减此值。
  osd_plb.add_u64(
    l_osd_pg_removing, "numpg_removing",
    "Placement groups queued for local deletion", "pgsr",
    PerfCountersBuilder::PRIO_USEFUL);
  // 按心跳目标集合大小覆盖，避免把多轮发送当成不同节点。
  osd_plb.add_u64(
    l_osd_hb_to, "heartbeat_to_peers", "Heartbeat (ping) peers we send to");
  // 每条映射消息只计一次，下面另按载荷中的各类映射计数。
  osd_plb.add_u64_counter(l_osd_map, "map_messages", "OSD map messages");
  // 完整映射按消息中 maps 的条目数累加。
  osd_plb.add_u64_counter(
    l_osd_full_map_received, "full_map_received",
    "number of full OSD map received via MOSDMap");
  // 增量映射按 incremental_maps 的条目数累加。
  osd_plb.add_u64_counter(
    l_osd_inc_map_received, "inc_map_received",
    "number of incremental OSD map received via MOSDMap");
  // 版本跨度包含首尾，采用末版本减首版本再加一。
  osd_plb.add_u64_counter(l_osd_mape, "map_message_epochs", "OSD map epochs");
  // 首版本不晚于本地最新版本时，累计从首版本到本地最新版本的跨度。
  osd_plb.add_u64_counter(
    l_osd_mape_dup, "map_message_epoch_dups", "OSD map duplicates");
  // 此处只注册累计项，PG 激活映射后按来源检查队首版本并重新调度，不靠此值唤醒请求。
  osd_plb.add_u64_counter(
    l_osd_waiting_for_map, "messages_delayed_for_map",
    "Operations waiting for OSD map");

  // try_get_map 持有映射缓存锁查找已解码映射，命中可直接返回。
  osd_plb.add_u64_counter(
    l_osd_map_cache_hit, "osd_map_cache_hit", "osdmap cache hit");
  // 缓存未命中即计数，后续从存储加载仍可能成功。
  osd_plb.add_u64_counter(
    l_osd_map_cache_miss, "osd_map_cache_miss", "osdmap cache miss");
  // 在同一锁内取得缓存下界，仅把早于下界的请求计入低端未命中。
  osd_plb.add_u64_counter(
    l_osd_map_cache_miss_low, "osd_map_cache_miss_low",
    "osdmap cache miss below cache lower bound");
  // 仅这些样本按下界减请求 epoch 求平均，单位为版本数。
  osd_plb.add_u64_avg(
    l_osd_map_cache_miss_low_avg, "osd_map_cache_miss_low_avg",
    "osdmap cache miss, avg distance below cache lower bound");
  // 编码缓冲另有缓存，完整和增量映射共用命中项。
  osd_plb.add_u64_counter(
    l_osd_map_bl_cache_hit, "osd_map_bl_cache_hit",
    "OSDMap buffer cache hits");
  // 编码缓存的未命中不代表已解码的映射也缺失。
  osd_plb.add_u64_counter(
    l_osd_map_bl_cache_miss, "osd_map_bl_cache_miss",
    "OSDMap buffer cache misses");

  // 容量三项按最新空间统计覆盖，以字节为单位。
  osd_plb.add_u64(
    l_osd_stat_bytes, "stat_bytes", "OSD size", "size",
    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  // 已用量随空间释放可以下降。
  osd_plb.add_u64(
    l_osd_stat_bytes_used, "stat_bytes_used", "Used space", "used",
    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  // 可用量取独立采样值，不由此处对总量和已用量做差。
  osd_plb.add_u64(l_osd_stat_bytes_avail, "stat_bytes_avail", "Available space", NULL, 0, unit_t(UNIT_BYTES));

  // 对象复制按业务操作计次，与副本写子操作分开。
  osd_plb.add_u64_counter(
    l_osd_copyfrom, "copyfrom", "Rados \"copy-from\" operations");

  // 提升把对象引入缓存层，区别于只转交下层的代理请求。
  osd_plb.add_u64_counter(l_osd_tier_promote, "tier_promote", "Tier promotions");
  // 阻塞式回写在提交后记账，此时仍返回 -EINPROGRESS 等待异步收尾。
  osd_plb.add_u64_counter(l_osd_tier_flush, "tier_flush", "Tier flushes");
  // 阻塞式回写失败单列，便于与尝试式回写区分。
  osd_plb.add_u64_counter(
    l_osd_tier_flush_fail, "tier_flush_fail", "Failed tier flushes");
  // 非阻塞尝试使用独立次数，按回写对象的 blocking 标志选择。
  osd_plb.add_u64_counter(
    l_osd_tier_try_flush, "tier_try_flush", "Tier flush attempts");
  // 尝试回写未能继续时累加失败项。
  osd_plb.add_u64_counter(
    l_osd_tier_try_flush_fail, "tier_try_flush_fail",
    "Failed tier flush attempts");
  // 客户端与分层代理触发的驱逐可汇入同一总项。
  osd_plb.add_u64_counter(
    l_osd_tier_evict, "tier_evict", "Tier evictions");
  // 以白化标记表示对象在缓存层已删除。
  osd_plb.add_u64_counter(
    l_osd_tier_whiteout, "tier_whiteout", "Tier whiteouts");
  // 每次置脏都可增加，不随清理回减。
  osd_plb.add_u64_counter(
    l_osd_tier_dirty, "tier_dirty", "Dirty tier flag set");
  // 清脏事件独立累计，不直接表示当前干净对象数量。
  osd_plb.add_u64_counter(
    l_osd_tier_clean, "tier_clean", "Dirty tier flag cleaned");
  // 代理本轮没有工作时先计延迟事件，再由定时器重选工作模式。
  osd_plb.add_u64_counter(
    l_osd_tier_delay, "tier_delay", "Tier delays (agent waiting)");
  // 缓存层将读转给下层时记录一次代理读。
  osd_plb.add_u64_counter(
    l_osd_tier_proxy_read, "tier_proxy_read", "Tier proxy reads");
  // 代理写按转发方向与代理读分开。
  osd_plb.add_u64_counter(
    l_osd_tier_proxy_write, "tier_proxy_write", "Tier proxy writes");

  // 代理每轮唤醒后可能检查多个对象。
  osd_plb.add_u64_counter(
    l_osd_agent_wake, "agent_wake", "Tiering agent wake up");
  // 按被跳过的对象计数，一轮扫描可以多次增加。
  osd_plb.add_u64_counter(
    l_osd_agent_skip, "agent_skip", "Objects skipped by agent");
  // 只统计代理触发的回写，区别于整个缓存层的回写次数。
  osd_plb.add_u64_counter(
    l_osd_agent_flush, "agent_flush", "Tiering agent flushes");
  // 代理驱逐可同时增加驱逐总数和该分项。
  osd_plb.add_u64_counter(
    l_osd_agent_evict, "agent_evict", "Tiering agent evictions");

  // 按对象标识查到现成上下文才增加命中数。
  osd_plb.add_u64_counter(
    l_osd_object_ctx_cache_hit, "object_ctx_cache_hit", "Object context cache hits");
  // 无论是否还需从存储读取属性，查找后都先计入总数。
  osd_plb.add_u64_counter(
    l_osd_object_ctx_cache_total, "object_ctx_cache_total", "Object context cache lookups");

  // 缓存层确认对象存在即为命中，与对象上下文能否复用分开。
  osd_plb.add_u64_counter(l_osd_op_cache_hit, "op_cache_hit");
  // 回写在异步收尾时按发起时间计算延迟。
  osd_plb.add_time_avg(
    l_osd_tier_flush_lat, "osd_tier_flush_lat", "Object flush latency");
  // 提升回调记录从发起到回调执行的耗时。
  osd_plb.add_time_avg(
    l_osd_tier_promote_lat, "osd_tier_promote_lat", "Object promote latency");
  // 代理读取按转交后的回调时刻采样。
  osd_plb.add_time_avg(
    l_osd_tier_r_lat, "osd_tier_r_lat", "Object proxy read latency");

  // 更新 PG 信息先记总数，随后还可命中快速或大属性分项。
  osd_plb.add_u64_counter(
    l_osd_pg_info, "osd_pg_info", "PG updated its info (using any method)");
  // 使用精简属性保存变更时额外计数。
  osd_plb.add_u64_counter(
    l_osd_pg_fastinfo, "osd_pg_fastinfo",
    "PG updated its info using fastinfo attr");
  // 需要保存大块元数据时才记入大属性分项。
  osd_plb.add_u64_counter(
    l_osd_pg_biginfo, "osd_pg_biginfo", "PG updated its biginfo attr");

  // back to "interesting" counters
  // 后续巡检和跨区指标默认使用此优先级，显式传入的非零值优先。
  osd_plb.set_prio_default(PerfCountersBuilder::PRIO_INTERESTING);

  /// scrub's replicas reservation time/#replicas histogram
  // 横轴取 acting 集合剔除本机后的成员数，按一个成员为步长线性分桶。
  PerfHistogramCommon::axis_config_d rsrv_hist_x_axis_config{
      "number of replicas",
      PerfHistogramCommon::SCALE_LINEAR,
      0,   ///< Start at 0
      1,   ///< Quantization unit is 1
      8,   ///< 9 OSDs in the active set
  };
  // 纵轴使用成功预留耗时，按 250 微秒的基本步长对数分桶。
  PerfHistogramCommon::axis_config_d rsrv_hist_y_axis_config{
      "duration",
      PerfHistogramCommon::SCALE_LOG2,	///< Request size in logarithmic scale
      0,				///< Start at 0
      250'000,				///< 250us granularity
      10,				///< should be enough
  };
  // 预留成功才同时记录成员数和耗时，失败或跳过都不进入此图。
  osd_plb.add_u64_counter_histogram(
      l_osd_scrub_reservation_dur_hist, "scrub_resrv_repnum_vs_duration",
      rsrv_hist_x_axis_config, rsrv_hist_y_axis_config, "Histogram of scrub replicas reservation duration");
  // 从待提交的对象信息移除监听时就计数，成功回调才完成断开通知。
  osd_plb.add_u64_counter(
  l_osd_watch_timeouts, "watch_timeouts",
  "Number of watches that timed out or were blocklisted",
  nullptr, PerfCountersBuilder::PRIO_USEFUL);

  // scrub I/O (no EC vs. replicated differentiation)
  // 两类池使用同一套 OMAP 编号，头部读取按调用次数计。
  osd_plb.add_u64_counter(l_osd_scrub_omapgetheader_cnt, "scrub_omapgetheader_cnt", "scrub omap get header calls count");
  // 读取头部返回的缓冲区长度单独累计。
  osd_plb.add_u64_counter(l_osd_scrub_omapgetheader_bytes, "scrub_omapgetheader_bytes", "scrub omap get header bytes read");
  // 读取内容与读取头部是两种不同的访问。
  osd_plb.add_u64_counter(l_osd_scrub_omapget_cnt, "scrub_omapget_cnt", "scrub omap get calls count");
  // 内容大小取遍历位置记录的 OMAP 字节。
  osd_plb.add_u64_counter(l_osd_scrub_omapget_bytes, "scrub_omapget_bytes", "scrub omap get bytes read");
  // scrub I/O performed for replicated pools
  // 复制池在对象状态查询成功后才尝试取属性。
  osd_plb.add_u64_counter(l_osd_scrub_rppool_getattr_cnt, "scrub_replicated_getattr_cnt", "scrub replicated pool getattr calls count");
  // 查询状态前即计数，失败时可没有对应的属性读取。
  osd_plb.add_u64_counter(l_osd_scrub_rppool_stats_cnt, "scrub_replicated_stats_cnt", "scrub replicated pool stats calls count");
  // 分段读取可让一次对象巡检产生多次读调用。
  osd_plb.add_u64_counter(l_osd_scrub_rppool_read_cnt, "scrub_replicated_read_cnt", "scrub replicated pool read calls count");
  // 按实际读取量累计，末段可以短于请求长度。
  osd_plb.add_u64_counter(l_osd_scrub_rppool_read_bytes, "scrub_replicated_read_bytes", "scrub replicated pool read bytes read");
  // scrub I/O performed for EC pools
  // 纠删码池使用自己的属性访问编号。
  osd_plb.add_u64_counter(l_osd_scrub_ec_getattr_cnt, "scrub_ec_getattr_cnt", "scrub EC getattr calls count");
  // 状态查询针对本地分片，按调用计数。
  osd_plb.add_u64_counter(l_osd_scrub_ec_stats_cnt, "scrub_ec_stats_cnt", "scrub EC stats calls count");
  // 分片读取前先计调用，读取报错仍保留此次尝试。
  osd_plb.add_u64_counter(l_osd_scrub_ec_read_cnt, "scrub_ec_read_cnt", "scrub EC read calls count");
  // 读出错会提前返回，只有非负返回值才累加字节。
  osd_plb.add_u64_counter(l_osd_scrub_ec_read_bytes, "scrub_ec_read_bytes", "scrub EC read bytes read");

  // scrub - replicated pools
  // 复制池进入 Session 即记尝试，此时预留可能尚未成功。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_started,
      "num_scrubs_started_replicated",
      "replicated scrubs attempted count");
  // 进入 ActiveScrubbing 后才增加活动次数，免预留的会话也可进入。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_active_started,
      "num_scrubs_past_reservation_replicated",
      "replicated scrubs count");
  // 收到 ScrubFinished 时计成功，随后清除起点以免退出时再计失败。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_successful,
      "successful_scrubs_replicated",
      "successful replicated scrubs count");
  // 成功耗时取会话计时值，与失败样本分开。
  osd_plb.add_time_avg(
      l_osd_scrub_rppool_successful_elapsed,
      "successful_scrubs_replicated_elapsed",
      "time to complete a successful replicated scrub");
  // 退出活动状态仍保留起点表明中途终止，预留阶段被拒另计。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_failed, "failed_scrubs_replicated",
      "failed replicated scrubs count");
  // 中途终止以退出时刻减会话起点，保留已经花费的时间。
  osd_plb.add_time_avg(
      l_osd_scrub_rppool_failed_elapsed,
      "failed_scrubs_replicated_elapsed",
      "time to scrub failure replicated");
  // 写对象落入当前巡检范围时，先计相交再判断是否可抢占。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_write_intersects,
      "scrub_replicated_io_intersects",
      "client write op intersects chunk range");
  // 巡检已被抢占或允许让出范围时，写请求不会增加阻塞数。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_write_blocked,
      "scrub_replicated_io_blocked",
      "write op did not preempt the scrub");

  // the replica reservation process - replicated pool
  // 一轮从端预留完成只计一次，与逐个收到的同意消息数分开。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_reserv_success,
      "scrub_replicated_scrub_reservations_completed",
      "successfully completed reservation processes");
  // 以首轮申请前的起点量到预留成功。
  osd_plb.add_time_avg(
      l_osd_scrub_rppool_reserv_successful_elapsed,
      "scrub_replicated_successful_reservations_elapsed",
      "time to scrub reservation completion");
  // 销毁预留对象时若仍有起点，按中止记账并清除起点。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_reserv_aborted,
      "scrub_replicated_reservation_process_aborted",
      "scrub replicated pool reservation was aborted");
  // 从端拒绝时立即记失败并清除起点，析构不会再记中止。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_reserv_rejected,
      "scrub_replicated_reservation_process_failure",
      "scrub replicated pool reservation failed due to replica denial");
  // 高优先级会话跳过申请，不产生预留成功或失败耗时。
  osd_plb.add_u64_counter(
      l_osd_scrub_rppool_reserv_skipped,
      "scrub_replicated_reservation_process_skipped",
      "scrub replicated pool reservation skipped for high priority scrub");
  // 中止与拒绝共用失败耗时，原因由上方分项区分。
  osd_plb.add_time_avg(
      l_osd_scrub_rppool_reserv_failed_elapsed,
      "scrub_replicated_failed_reservations_elapsed",
      "scrub replicated pool time for scrub reservation to fail");
  // 每轮构造目标列表后直接覆盖成员数，尚未取得预留确认。
  osd_plb.add_u64(
      l_osd_scrub_rppool_reserv_secondaries_num,
      "scrub_replicated_replicas_in_reservation",
      "scrub replicated pool number of replicas to reserve");

  // scrub - EC
  // 纠删码池的巡检会话从创建起计入独立尝试数。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_started, "num_scrubs_started_ec",
      "EC scrubs attempted count");
  // 分片预留阶段结束并进入实际巡检时增加。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_active_started, "num_scrubs_past_reservation_ec",
      "EC scrubs count");
  // 纠删码会话完成事件使用专属成功项。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_successful, "successful_scrubs_ec",
      "successful EC scrubs count");
  // 成功时在结束巡检前保存本次耗时。
  osd_plb.add_time_avg(
      l_osd_scrub_ec_successful_elapsed, "successful_scrubs_ec_elapsed",
      "time to complete a successful EC scrub");
  // 离开活动状态仍未清除计时起点时增加失败数。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_failed, "failed_scrubs_ec", "failed scrubs count EC");
  // 保留中止前的会话时长，避免混入成功平均值。
  osd_plb.add_time_avg(
      l_osd_scrub_ec_failed_elapsed, "failed_scrubs_ec_elapsed",
      "time to scrub failure ec");
  // 纠删码巡检也以写对象是否落在选定区间判断相交。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_write_intersects,
      "scrub_ec_io_intersects",
      "client write op intersects chunk range");
  // 只在写入不能抢占巡检时累计阻塞。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_write_blocked,
      "scrub_ec_io_blocked",
      "write op did not preempt the scrub");

  // the secondaries reservation process - EC
  // 纠删码分片的整轮预留与复制池分别统计。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_reserv_success, "scrub_ec_reservations_completed",
      "successfully completed reservation processes EC");
  // 预留成功时除更新本池耗时，还向公共直方图贡献样本。
  osd_plb.add_time_avg(
      l_osd_scrub_ec_reserv_successful_elapsed,
      "scrub_ec_successful_reservations_elapsed",
      "time to EC scrub reservation completion");
  // 尚无结果就释放预留对象时计入中止。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_reserv_aborted, "scrub_ec_reservation_process_aborted",
      "scrub reservation was aborted EC");
  // 收到有效的拒绝应答时记录对端拒绝。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_reserv_rejected, "scrub_ec_reservation_process_failure",
      "scrub reservation failed due to replica denial EC");
  // 免预留会话只更新跳过次数。
  osd_plb.add_u64_counter(
      l_osd_scrub_ec_reserv_skipped, "scrub_ec_reservation_process_skipped",
      "scrub reservation skipped for high priority scrub EC");
  // 纠删码预留失败只更新失败时长和相应原因。
  osd_plb.add_time_avg(
      l_osd_scrub_ec_reserv_failed_elapsed,
      "scrub_ec_failed_reservations_elapsed",
      "time for scrub reservation to fail EC");
  // 目标数在检查是否需要预留前写入，不能据此推断已获批数量。
  osd_plb.add_u64(
      l_osd_scrub_ec_reserv_secondaries_num, "scrub_ec_replicas_in_reservation",
      "number of replicas to reserve EC");

  // ----   write fan-out - stretch clusters
  // 写扇出时只累计发往远端区域的子写，复制和纠删码后端共用。
  osd_plb.add_u64_counter(l_osd_stretch_cross_zone_write_ops,
      "cross_zone_write_ops",
      "Sub-writes sent to a remote zone during write fan-out (EC and replicated)");
  // 按跨区发送的子写数据量计字节，可能包含同一客户端写的多个副本。
  osd_plb.add_u64_counter(l_osd_stretch_cross_zone_write_bytes,
      "cross_zone_write_bytes",
      "Bytes sent to a remote zone during write fan-out (EC and replicated)",
      nullptr, 0, unit_t(UNIT_BYTES));
  // 应答路径匹配发送记录后才可计算往返耗时。
  osd_plb.add_time_avg(l_osd_stretch_cross_zone_write_lat,
      "cross_zone_write_latency",
      "Round-trip latency of sub-writes to a remote zone");
  // 把应答时得到的纳秒耗时与发送时记录的大小配对。
  osd_plb.add_u64_counter_histogram(l_osd_stretch_cross_zone_write_lat_hist,
      "cross_zone_write_latency_bytes_histogram",
      op_hist_x_axis_config, op_hist_y_axis_config,
      "Histogram of remote-zone sub-write latency + bytes sent");

  // ---- recovery pushed - stretch clusters
  // 跨区恢复推送单列，避免与正常写扇出混合。
  osd_plb.add_u64_counter(l_osd_stretch_cross_zone_recovery_push_ops,
    "cross_zone_recovery_push_ops",
    "Recovery pushes sent to a remote zone (EC and replicated)");
  // 按发往远端区域的恢复载荷累加字节。
  osd_plb.add_u64_counter(l_osd_stretch_cross_zone_recovery_push_bytes,
    "cross_zone_recovery_push_bytes",
    "Bytes pushed to a remote zone during recovery",
    nullptr, 0, unit_t(UNIT_BYTES));
  // 收到恢复推送应答后才能统计往返样本。
  osd_plb.add_time_avg(l_osd_stretch_cross_zone_recovery_push_lat,
    "cross_zone_recovery_push_latency",
    "Round-trip latency of recovery pushes to a remote zone");
  // 与正常子写共用分桶尺度，大小取恢复推送的发送量。
  osd_plb.add_u64_counter_histogram(l_osd_stretch_cross_zone_recovery_push_lat_hist,
    "cross_zone_recovery_push_latency_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of remote-zone recovery push latency + bytes sent");

  // --- remote-zone reads - stretch clusters
  // 跨区读次数同时覆盖纠删码子读与复制池恢复拉取。
  osd_plb.add_u64_counter(l_osd_stretch_cross_zone_read_ops,
    "cross_zone_subread_ops",
    "EC sub-reads and replicated pulls sent to a remote zone");
  // 此项取纠删码子读请求的数据长度，不能当成请求报文本身的大小。
  osd_plb.add_u64_counter(l_osd_stretch_cross_zone_read_sent_bytes,
      "cross_zone_subread_sent_bytes",
      "Bytes requested by EC sub-reads from remote-zone shards",
      nullptr, 0, unit_t(UNIT_BYTES));
  // 收到数据时两条路径都按实际返回量累计。
  osd_plb.add_u64_counter(l_osd_stretch_cross_zone_read_recv_bytes,
      "cross_zone_subread_recv_bytes",
      "Bytes received from remote-zone shards and replicas",
      nullptr, 0, unit_t(UNIT_BYTES));
  // 从发出远端读取请求到匹配响应时取样。
  osd_plb.add_time_avg(l_osd_stretch_cross_zone_read_lat,
      "cross_zone_subread_latency",
      "Round-trip latency of sub-reads and pulls to a remote zone");
  // 按收到的字节分桶，因此与写和推送直方图的方向相反。
  osd_plb.add_u64_counter_histogram(l_osd_stretch_cross_zone_read_lat_hist,
      "cross_zone_subread_latency_bytes_histogram",
      op_hist_x_axis_config, op_hist_y_axis_config,
      "Histogram of remote-zone sub-read and pull latency + bytes received");

  // 逐槽验证类型已设置后移交对象，调用者再将其加入计数器集合。
  return osd_plb.create_perf_counters();
}


// 为各 PG 的配对状态驻留时间、统计失效和重建窗口建立共享指标组。
PerfCounters *build_recoverystate_perf(CephContext *cct) {
  // 这组索引单独分配，状态机通过 get_peering_perf 更新。
  PerfCountersBuilder rs_perf(cct, "recoverystate_perf", rs_first, rs_last);

  // 各状态在退出时用当前时间减进入时间，尚未退出的本次驻留不会计入平均值。
  rs_perf.add_time_avg(rs_initial_latency, "initial_latency", "Initial recovery state latency");
  // Started 是外层状态，包含内部状态用时，不能把各层均值相加。
  rs_perf.add_time_avg(rs_started_latency, "started_latency", "Started recovery state latency");
  // 重置阶段独立记录映射变化后的状态重建时间。
  rs_perf.add_time_avg(rs_reset_latency, "reset_latency", "Reset recovery state latency");
  // 起始角色分流与外层 Started 各自采样。
  rs_perf.add_time_avg(rs_start_latency, "start_latency", "Start recovery state latency");
  // 主角色持续时间可跨越多轮内部状态切换。
  rs_perf.add_time_avg(rs_primary_latency, "primary_latency", "Primary recovery state latency");
  // 配对阶段包含获取信息、日志及缺失集合等子状态。
  rs_perf.add_time_avg(rs_peering_latency, "peering_latency", "Peering recovery state latency");
  // 实际回填的驻留时间与下方资源等待区分。
  rs_perf.add_time_avg(rs_backfilling_latency, "backfilling_latency", "Backfilling recovery state latency");
  // 对端批准回填前的等待单列。
  rs_perf.add_time_avg(rs_waitremotebackfillreserved_latency, "waitremotebackfillreserved_latency", "Wait remote backfill reserved recovery state latency");
  // 申请本地回填配额也可能产生等待。
  rs_perf.add_time_avg(rs_waitlocalbackfillreserved_latency, "waitlocalbackfillreserved_latency", "Wait local backfill reserved recovery state latency");
  // 没有执行回填的阶段单独取样。
  rs_perf.add_time_avg(rs_notbackfilling_latency, "notbackfilling_latency", "Notbackfilling recovery state latency");
  // 从端退出 RepNotRecovering 时记账，与主端的恢复等待分开。
  rs_perf.add_time_avg(rs_repnotrecovering_latency, "repnotrecovering_latency", "Repnotrecovering recovery state latency");
  // 从端为恢复申请预留的等待时间。
  rs_perf.add_time_avg(rs_repwaitrecoveryreserved_latency, "repwaitrecoveryreserved_latency", "Rep wait recovery reserved recovery state latency");
  // 从端为回填申请预留的等待时间。
  rs_perf.add_time_avg(rs_repwaitbackfillreserved_latency, "repwaitbackfillreserved_latency", "Rep wait backfill reserved recovery state latency");
  // 从端实际进入恢复后改用此项。
  rs_perf.add_time_avg(rs_reprecovering_latency, "reprecovering_latency", "RepRecovering recovery state latency");
  // 激活过程独立于激活后的活动期。
  rs_perf.add_time_avg(rs_activating_latency, "activating_latency", "Activating recovery state latency");
  // 主端先申请本机恢复资源，等待时间单列。
  rs_perf.add_time_avg(rs_waitlocalrecoveryreserved_latency, "waitlocalrecoveryreserved_latency", "Wait local recovery reserved recovery state latency");
  // 等待其他成员响应的时间归入远端预留。
  rs_perf.add_time_avg(rs_waitremoterecoveryreserved_latency, "waitremoterecoveryreserved_latency", "Wait remote recovery reserved recovery state latency");
  // 一次 Recovering 状态退出只贡献一次驻留样本。
  rs_perf.add_time_avg(rs_recovering_latency, "recovering_latency", "Recovering recovery state latency");
  // 恢复完成后的状态仍可能等待进入清洁阶段。
  rs_perf.add_time_avg(rs_recovered_latency, "recovered_latency", "Recovered recovery state latency");
  // 清洁状态的时间反映保持该状态多久。
  rs_perf.add_time_avg(rs_clean_latency, "clean_latency", "Clean recovery state latency");
  // 活动期覆盖内部恢复阶段，不能用其时长推算实际搬运时间。
  rs_perf.add_time_avg(rs_active_latency, "active_latency", "Active recovery state latency");
  // 从端活动期单独采集，避免与主端混合。
  rs_perf.add_time_avg(rs_replicaactive_latency, "replicaactive_latency", "Replicaactive recovery state latency");
  // 游离状态持续时间按退出时刻结算。
  rs_perf.add_time_avg(rs_stray_latency, "stray_latency", "Stray recovery state latency");
  // 收集成员信息时可能等待多个响应，按整个状态取样。
  rs_perf.add_time_avg(rs_getinfo_latency, "getinfo_latency", "Getinfo recovery state latency");
  // 取得权威日志阶段与收集成员信息分开。
  rs_perf.add_time_avg(rs_getlog_latency, "getlog_latency", "Getlog recovery state latency");
  // 等待 acting 集合变化依赖后续映射推进。
  rs_perf.add_time_avg(rs_waitactingchange_latency, "waitactingchange_latency", "Waitactingchange recovery state latency");
  // 历史不完整时记录配对停留在 Incomplete 的时长。
  rs_perf.add_time_avg(rs_incomplete_latency, "incomplete_latency", "Incomplete recovery state latency");
  // 进入 Down 后的驻留与历史不足分别计时。
  rs_perf.add_time_avg(rs_down_latency, "down_latency", "Down recovery state latency");
  // 获取成员缺失集合的时间不包含后续实际修复。
  rs_perf.add_time_avg(rs_getmissing_latency, "getmissing_latency", "Getmissing recovery state latency");
  // 等待 up_thru 推进期间单独采样。
  rs_perf.add_time_avg(rs_waitupthru_latency, "waitupthru_latency", "Waitupthru recovery state latency");
  // 主端未进行恢复的子状态与恢复执行期分开。
  rs_perf.add_time_avg(rs_notrecovering_latency, "notrecovering_latency", "Notrecovering recovery state latency");
  // 失效助手只在传入的失效标志成立时增加指定来源的次数。
  rs_perf.add_u64_counter(rs_process_log_stats_invalidated, "process_log_stats_invalidated", "Number of times pg stats received invalidations during log processing");
  // 拆分后分别检查父子 PG，父 PG 的结果更新此项。
  rs_perf.add_u64_counter(rs_pg_split_parent_stats_invalidated, "pg_split_parent_stats_invalidated", "Number of times parent pg stats received invalidations during pg splitting");
  // 子 PG 统计失效单独累计，不能用父项代替。
  rs_perf.add_u64_counter(rs_pg_split_child_stats_invalidated, "pg_split_child_stats_invalidated", "Number of times child pg stats received invalidations during pg splitting");
  // 常规统计更新发现失效时按更新路径归类。
  rs_perf.add_u64_counter(rs_update_stats_invalidated, "update_stats_invalidated", "Number of times pg stats received invalidations during stats updates");
  // 新日志追加引起的统计失效区别于历史合并。
  rs_perf.add_u64_counter(rs_append_log_stats_invalidated, "append_log_stats_invalidated", "Number of times pg stats received invalidations when appending new log entries");
  // 合并日志时传入的失效标志决定是否记数。
  rs_perf.add_u64_counter(rs_merge_log_stats_invalidated, "merge_log_stats_invalidated", "Number of times pg stats received invalidations during merging of log entries");
  // 主端以历史中的退化起点计到恢复清洁，按已报告标记去重，毫秒值为零的窗口不采样。
  rs_perf.add_time_avg(rs_pg_vulnerability_duration, "pg_vulnerability_duration",
    "Average PG vulnerability duration on this OSD (primary role only): "
    "wall-clock time from when a PG loses redundancy/placement "
    "health (degraded, undersized, or with missing/misplaced objects) "
    "until it next reaches active+clean. Timed from the peered "
    "pg_history_t.last_degraded / vuln_window_reported timestamps, so one "
    "episode is recorded exactly once regardless of primary handovers or "
    "interval restarts, and it survives OSD restarts. This is exposure time, not "
    "data-movement time -- empty/dataless windows are counted, and "
    "misplacement-only episodes (e.g. benign CRUSH rebalancing) are "
    "counted indistinguishably from genuine failures. Recorded via "
    "tinc_with_max(), so the LONGRUNAVG's max_inc field is the longest "
    "single window seen; see pg_vulnerability_duration_min for the "
    "shortest.",
    NULL, PerfCountersBuilder::PRIO_USEFUL);
  // 各 PG 以纳秒原子更新最小非零值，最大值保存在平均项的 max_inc 中。
  rs_perf.add_time(rs_pg_vulnerability_duration_min, "pg_vulnerability_duration_min",
    "Shortest single PG vulnerability-window duration recorded on this OSD "
    "(primary role only), in seconds; 0 until the first window is recorded. "
    "Updated atomically so concurrently-recording PGs on the shared OSD-wide "
    "counter cannot lose a lower value (the companion max is "
    "pg_vulnerability_duration's max_inc).",
    NULL, PerfCountersBuilder::PRIO_USEFUL);
  // 关闭重建窗口时先结算尚未暂停的阶段，再把累计活动时间作为一个样本，纯等待不计。
  rs_perf.add_time_avg(rs_pg_rebuild_duration, "pg_rebuild_duration",
    "Average PG active-rebuild duration on this OSD (primary role only): "
    "wall-clock time actually spent in Recovering or Backfilling, a "
    "subset of the PG's overall vulnerability window "
    "(pg_vulnerability_duration). A purely silent window (e.g. an empty "
    "PG) records nothing here even though pg_vulnerability_duration "
    "does -- their difference, summed over a window, is the silent "
    "exposure time (degraded with no observed recovery progress). "
    "Recorded via tinc_with_max(), so the LONGRUNAVG's max_inc field is "
    "the longest single rebuild span seen; see pg_rebuild_duration_min "
    "for the shortest.",
    NULL, PerfCountersBuilder::PRIO_USEFUL);
  // 累计活动时间达到一毫秒才参与最短值比较，零保留为无样本的初值。
  rs_perf.add_time(rs_pg_rebuild_duration_min, "pg_rebuild_duration_min",
    "Shortest single PG active-rebuild span recorded on this OSD (primary "
    "role only), in seconds; 0 until the first span is recorded. Updated "
    "with an atomic compare-exchange so concurrently-recording PGs on the "
    "shared OSD-wide counter cannot lose a lower value (the companion max "
    "is pg_rebuild_duration's max_inc).",
    NULL, PerfCountersBuilder::PRIO_USEFUL);
  // 此处只定义总项，按来源更新的独立槽位不会自动累加到它。
  rs_perf.add_u64_counter(rs_stats_invalidated, "stats_invalidated", "Number of times pg stats received invalidations");
  // 池迁移的本地资源等待与回填、恢复各自独立。
  rs_perf.add_time_avg(rs_waitlocalpoolmigrationreserved_latency, "waitlocalpoolmigrationreserved_latency", "Wait local pool migration reserved recovery state latency");
  // 远端同意迁移前的等待另计。
  rs_perf.add_time_avg(rs_waitremotepoolmigrationreserved_latency, "waitremotepoolmigrationreserved_latency", "Wait remote pool migration reserved recovery state latency");
  // 迁移空闲阶段在退出时也贡献驻留样本。
  rs_perf.add_time_avg(rs_notmigrating_latency, "notmigrating_latency", "Notmigrating recovery state latency");
  // 从端等迁移资源与主端等远端确认使用不同编号。
  rs_perf.add_time_avg(rs_repwaitmigrationreserved_latency, "repwaitmigrationreserved_latency", "Rep wait migration reserved recovery state latency");
  // 迁移源与目标分别采样，便于区分两端状态。
  rs_perf.add_time_avg(rs_migratingsource_latency, "migratingsource_latency", "Migrating source recovery state latency");
  // 迁移目标端在离开对应状态时结算。
  rs_perf.add_time_avg(rs_migratingtarget_latency, "migratingtarget_latency", "Migrating target recovery state latency");

  // 完成整组类型检查后交给创建方注册，各状态只持有访问入口。
  return rs_perf.create_perf_counters();
}


// 按池类型与巡检深度组合创建一个实例，相同编号在不同标签下各自累计。
PerfCounters *build_scrub_labeled_perf(CephContext *cct, std::string label)
{
  // the labels matrix is:
  //   <shallow/deep>  X  <replicated/EC>  // maybe later we'll add <periodic/operator>
  // OsdScrub 为每个组合传入对应标签，并按同一顺序保存返回的实例。
  PerfCountersBuilder scrub_perf(cct, label, scrbcnt_first, scrbcnt_last);

  // 这一实例内四项事件共用默认优先级。
  scrub_perf.set_prio_default(PerfCountersBuilder::PRIO_INTERESTING);

  // 状态机发现本地或副本已被抢占时记录，不能按相交写次数推算。
  scrub_perf.add_u64_counter(scrbcnt_preempted, "preemptions", "preemptions on scrubs");
  // 选择区间前即计一次，后续发现区间繁忙也保留该次尝试。
  scrub_perf.add_u64_counter(scrbcnt_chunks_selected, "chunk_selected", "chunk selection during scrubs");
  // 选区未得到可处理的对象数量时，排入繁忙事件并累计此项。
  scrub_perf.add_u64_counter(scrbcnt_chunks_busy, "chunk_busy", "chunk busy during scrubs");
  // 状态机进入等待对象的阶段才计数，与选区时发现繁忙分开。
  scrub_perf.add_u64_counter(scrbcnt_blocked, "locked_object", "waiting on locked object events");


  // 返回单个标签组，由 OsdScrub 加入集合并在销毁时移除。
  return scrub_perf.create_perf_counters();
}
