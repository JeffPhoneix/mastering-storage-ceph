// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "AbstractWriteLog.h"
#include "include/buffer.h"
#include "include/Context.h"
#include "include/ceph_assert.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "common/deleter.h"
#include "common/environment.h"
#include "common/errno.h"
#include "common/hostname.h"
#include "common/WorkQueue.h"
#include "common/Timer.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "librbd/ImageCtx.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/cache/pwl/ImageCacheState.h"
#include "librbd/cache/pwl/LogEntry.h"
#include "librbd/plugin/Api.h"

#include <map>
#include <shared_mutex> // for std::shared_lock
#include <vector>

#undef dout_subsys
#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::AbstractWriteLog: " << this \
                           << " " <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {

using namespace std;
using namespace librbd::cache::pwl;

// 读路径以镜像字节偏移和长度描述一个连续片段。
typedef AbstractWriteLog<ImageCtx>::Extent Extent;
// 同一请求可包含多个片段，输出按输入次序拼接。
typedef AbstractWriteLog<ImageCtx>::Extents Extents;

// 为一幅镜像建立独立的前台范围保护、后台回写保护和工作队列。
template <typename I>
AbstractWriteLog<I>::AbstractWriteLog(
    I &image_ctx, librbd::cache::pwl::ImageCacheState<I>* cache_state,
    Builder<This> *builder, cache::ImageWritebackInterface& image_writeback,
    plugin::Api<I>& plugin_api)
  // 工厂由派生后端持有，公共流程通过它创建匹配的条目和请求。
  : m_builder(builder),
    // 前台写冲突与后台回写冲突分别排队，二者释放单元的时机不同。
    m_write_log_guard(image_ctx.cct),
    m_flush_guard(image_ctx.cct),
    // 回写完成与新回写提交共用此锁修改范围表。
    m_flush_guard_lock(ceph::make_mutex(pwl::unique_lock_name(
      "librbd::cache::pwl::AbstractWriteLog::m_flush_guard_lock", this))),
    // 重试分配期间可以放开主锁，仍需排除第二个队首消费者。
    m_deferred_dispatch_lock(ceph::make_mutex(pwl::unique_lock_name(
      "librbd::cache::pwl::AbstractWriteLog::m_deferred_dispatch_lock", this))),
    // 前台范围表和屏障队列必须在同一把锁内衔接。
    m_blockguard_lock(ceph::make_mutex(pwl::unique_lock_name(
      "librbd::cache::pwl::AbstractWriteLog::m_blockguard_lock", this))),
    // 这里只配置实例线程池，池文件初始化成功后才启动。
    m_thread_pool(
        image_ctx.cct, "librbd::cache::pwl::AbstractWriteLog::thread_pool",
        "tp_pwl", 4, ""),
    // 接管镜像缓存描述，保留镜像及下层接口的借用关系。
    m_cache_state(cache_state),
    m_image_ctx(image_ctx),
    m_log_pool_size(DEFAULT_POOL_SIZE),
    m_image_writeback(image_writeback),
    m_plugin_api(plugin_api),
    // 回收需要排除并发回收者，并在移除映射前阻止新增读引用。
    m_log_retire_lock(ceph::make_mutex(pwl::unique_lock_name(
      "librbd::cache::pwl::AbstractWriteLog::m_log_retire_lock", this))),
    m_entry_reader_lock("librbd::cache::pwl::AbstractWriteLog::m_entry_reader_lock"),
       m_log_append_lock(ceph::make_mutex(pwl::unique_lock_name(
      "librbd::cache::pwl::AbstractWriteLog::m_log_append_lock", this))),
    m_lock(ceph::make_mutex(pwl::unique_lock_name(
      "librbd::cache::pwl::AbstractWriteLog::m_lock", this))),
    // 读映射和后台队列均随本日志实例存活。
    m_blocks_to_log_entries(image_ctx.cct),
    m_work_queue("librbd::cache::pwl::AbstractWriteLog::work_queue",
                 ceph::make_timespan(
                   image_ctx.config.template get_val<uint64_t>(
		     "rbd_op_thread_timeout")),
                 &m_thread_pool)
{
  CephContext *cct = m_image_ctx.cct;
  // 取得配套的镜像定时器及其锁，后续挂接和取消使用同一把锁。
  m_plugin_api.get_image_timer_instance(cct, &m_timer, &m_timer_lock);
}

// 析构检查关闭路径是否已排空请求，承担缓存描述的最终释放。
template <typename I>
AbstractWriteLog<I>::~AbstractWriteLog() {
  ldout(m_image_ctx.cct, 15) << "enter" << dendl;
  {
    // 在主锁内停止工作线程并核对队列，依赖此前已经结束需要该锁的工作。
    std::lock_guard locker(m_lock);
    m_thread_pool.stop();
    // 延迟请求、本地刷新和追加队列均不应再持有待处理操作。
    ceph_assert(m_deferred_ios.size() == 0);
    ceph_assert(m_ops_to_flush.size() == 0);
    ceph_assert(m_ops_to_append.size() == 0);
    // 已移出脏队列的在途回写也必须收尾。
    ceph_assert(m_flush_ops_in_flight == 0);

    // 只释放内存描述，文件删除属于正常关闭流程。
    delete m_cache_state;
    m_cache_state = nullptr;
  }
  ldout(m_image_ctx.cct, 15) << "exit" << dendl;
}

template <typename I>
void AbstractWriteLog<I>::perf_start(std::string name) {
  PerfCountersBuilder plb(m_image_ctx.cct, name, l_librbd_pwl_first,
                          l_librbd_pwl_last);

  // Latency axis configuration for op histograms, values are in nanoseconds
  PerfHistogramCommon::axis_config_d op_hist_x_axis_config{
    "Latency (nsec)",
    PerfHistogramCommon::SCALE_LOG2, ///< Latency in logarithmic scale
    0,                               ///< Start at 0
    5000,                            ///< Quantization unit is 5usec
    16,                              ///< Ranges into the mS
  };

  // Syncpoint logentry number x-axis configuration for op histograms
  PerfHistogramCommon::axis_config_d sp_logentry_number_config{
    "logentry number",
    PerfHistogramCommon::SCALE_LINEAR, // log entry number in linear scale
    0,                                 // Start at 0
    1,                                 // Quantization unit is 1
    260,                               // Up to 260 > (MAX_WRITES_PER_SYNC_POINT)
  };

  // Syncpoint bytes number y-axis configuration for op histogram
  PerfHistogramCommon::axis_config_d sp_bytes_number_config{
    "Number of SyncPoint",
    PerfHistogramCommon::SCALE_LOG2,   // Request size in logarithmic scale
    0,                                 // Start at 0
    512,                               // Quantization unit is 512
    17,                                // Writes up to 8M >= MAX_BYTES_PER_SYNC_POINT
  };

  // Op size axis configuration for op histogram y axis, values are in bytes
  PerfHistogramCommon::axis_config_d op_hist_y_axis_config{
    "Request size (bytes)",
    PerfHistogramCommon::SCALE_LOG2, ///< Request size in logarithmic scale
    0,                               ///< Start at 0
    512,                             ///< Quantization unit is 512 bytes
    16,                              ///< Writes up to >32k
  };

  // Num items configuration for op histogram y axis, values are in items
  PerfHistogramCommon::axis_config_d op_hist_y_axis_count_config{
    "Number of items",
    PerfHistogramCommon::SCALE_LINEAR, ///< Request size in linear scale
    0,                                 ///< Start at 0
    1,                                 ///< Quantization unit is 1
    32,                                ///< Writes up to >32k
  };

  plb.add_u64_counter(l_librbd_pwl_rd_req, "rd", "Reads");
  plb.add_u64_counter(l_librbd_pwl_rd_bytes, "rd_bytes", "Data size in reads");
  plb.add_time_avg(l_librbd_pwl_rd_latency, "rd_latency", "Latency of reads");

  plb.add_u64_counter(l_librbd_pwl_rd_hit_req, "hit_rd", "Reads completely hitting PWL");
  plb.add_u64_counter(l_librbd_pwl_rd_hit_bytes, "rd_hit_bytes", "Bytes read from PWL");
  plb.add_time_avg(l_librbd_pwl_rd_hit_latency, "hit_rd_latency", "Latency of read hits");

  plb.add_u64_counter(l_librbd_pwl_rd_part_hit_req, "part_hit_rd", "reads partially hitting PWL");

  plb.add_u64_counter_histogram(
    l_librbd_pwl_syncpoint_hist, "syncpoint_logentry_bytes_histogram",
    sp_logentry_number_config, sp_bytes_number_config,
    "Histogram of syncpoint's logentry numbers vs bytes number");

  plb.add_u64_counter(l_librbd_pwl_wr_req, "wr", "Writes");
  plb.add_u64_counter(l_librbd_pwl_wr_bytes, "wr_bytes", "Data size in writes");
  plb.add_u64_counter(l_librbd_pwl_wr_req_def, "wr_def", "Writes deferred for resources");
  plb.add_u64_counter(l_librbd_pwl_wr_req_overlap, "wr_overlap", "Writes overlapping with prior in-progress writes");
  plb.add_u64_counter(l_librbd_pwl_wr_req_queued, "wr_q_barrier", "Writes queued for prior barriers (aio_flush)");

  plb.add_u64_counter(l_librbd_pwl_log_ops, "log_ops", "Log appends");
  plb.add_u64_avg(l_librbd_pwl_log_op_bytes, "log_op_bytes", "Average log append bytes");

  plb.add_time_avg(
    l_librbd_pwl_req_arr_to_all_t, "req_arr_to_all_t",
    "Average arrival to allocation time (time deferred for overlap)");
  plb.add_time_avg(
    l_librbd_pwl_req_arr_to_dis_t, "req_arr_to_dis_t",
    "Average arrival to dispatch time (includes time deferred for overlaps and allocation)");
  plb.add_time_avg(
    l_librbd_pwl_req_all_to_dis_t, "req_all_to_dis_t",
    "Average allocation to dispatch time (time deferred for log resources)");
  plb.add_time_avg(
    l_librbd_pwl_wr_latency, "wr_latency",
    "Latency of writes (persistent completion)");
  plb.add_u64_counter_histogram(
    l_librbd_pwl_wr_latency_hist, "wr_latency_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of write request latency (nanoseconds) vs. bytes written");
  plb.add_time_avg(
    l_librbd_pwl_wr_caller_latency, "caller_wr_latency",
    "Latency of write completion to caller");
  plb.add_time_avg(
    l_librbd_pwl_nowait_req_arr_to_all_t, "req_arr_to_all_nw_t",
    "Average arrival to allocation time (time deferred for overlap)");
  plb.add_time_avg(
    l_librbd_pwl_nowait_req_arr_to_dis_t, "req_arr_to_dis_nw_t",
    "Average arrival to dispatch time (includes time deferred for overlaps and allocation)");
  plb.add_time_avg(
    l_librbd_pwl_nowait_req_all_to_dis_t, "req_all_to_dis_nw_t",
    "Average allocation to dispatch time (time deferred for log resources)");
  plb.add_time_avg(
    l_librbd_pwl_nowait_wr_latency, "wr_latency_nw",
    "Latency of writes (persistent completion) not deferred for free space");
  plb.add_u64_counter_histogram(
    l_librbd_pwl_nowait_wr_latency_hist, "wr_latency_nw_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of write request latency (nanoseconds) vs. bytes written for writes not deferred for free space");
  plb.add_time_avg(
    l_librbd_pwl_nowait_wr_caller_latency, "caller_wr_latency_nw",
    "Latency of write completion to callerfor writes not deferred for free space");
  plb.add_time_avg(l_librbd_pwl_log_op_dis_to_buf_t, "op_dis_to_buf_t", "Average dispatch to buffer persist time");
  plb.add_time_avg(l_librbd_pwl_log_op_dis_to_app_t, "op_dis_to_app_t", "Average dispatch to log append time");
  plb.add_time_avg(l_librbd_pwl_log_op_dis_to_cmp_t, "op_dis_to_cmp_t", "Average dispatch to persist completion time");
  plb.add_u64_counter_histogram(
    l_librbd_pwl_log_op_dis_to_cmp_t_hist, "op_dis_to_cmp_t_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of op dispatch to persist complete time (nanoseconds) vs. bytes written");

  plb.add_time_avg(
    l_librbd_pwl_log_op_buf_to_app_t, "op_buf_to_app_t",
    "Average buffer persist to log append time (write data persist + wait for append time)");
  plb.add_time_avg(
    l_librbd_pwl_log_op_buf_to_bufc_t, "op_buf_to_bufc_t",
    "Average buffer persist time (write data persist time)");
  plb.add_u64_counter_histogram(
    l_librbd_pwl_log_op_buf_to_bufc_t_hist, "op_buf_to_bufc_t_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of write buffer persist time (nanoseconds) vs. bytes written");
  plb.add_time_avg(
    l_librbd_pwl_log_op_app_to_cmp_t, "op_app_to_cmp_t",
    "Average log append to persist complete time (log entry append + wait for complete time)");
  plb.add_time_avg(
    l_librbd_pwl_log_op_app_to_appc_t, "op_app_to_appc_t",
    "Average log append to persist complete time (log entry append time)");
  plb.add_u64_counter_histogram(
    l_librbd_pwl_log_op_app_to_appc_t_hist, "op_app_to_appc_t_bytes_histogram",
    op_hist_x_axis_config, op_hist_y_axis_config,
    "Histogram of log append persist time (nanoseconds) (vs. op bytes)");

  plb.add_u64_counter(l_librbd_pwl_discard, "discard", "Discards");
  plb.add_u64_counter(l_librbd_pwl_discard_bytes, "discard_bytes", "Bytes discarded");
  plb.add_time_avg(l_librbd_pwl_discard_latency, "discard_lat", "Discard latency");

  plb.add_u64_counter(l_librbd_pwl_aio_flush, "aio_flush", "AIO flush (flush to PWL)");
  plb.add_u64_counter(l_librbd_pwl_aio_flush_def, "aio_flush_def", "AIO flushes deferred for resources");
  plb.add_time_avg(l_librbd_pwl_aio_flush_latency, "aio_flush_lat", "AIO flush latency");

  plb.add_u64_counter(l_librbd_pwl_ws,"ws", "Write Sames");
  plb.add_u64_counter(l_librbd_pwl_ws_bytes, "ws_bytes", "Write Same bytes to image");
  plb.add_time_avg(l_librbd_pwl_ws_latency, "ws_lat", "Write Same latency");

  plb.add_u64_counter(l_librbd_pwl_cmp, "cmp", "Compare and Write requests");
  plb.add_u64_counter(l_librbd_pwl_cmp_bytes, "cmp_bytes", "Compare and Write bytes compared/written");
  plb.add_time_avg(l_librbd_pwl_cmp_latency, "cmp_lat", "Compare and Write latency");
  plb.add_u64_counter(l_librbd_pwl_cmp_fails, "cmp_fails", "Compare and Write compare fails");

  plb.add_u64_counter(l_librbd_pwl_internal_flush, "internal_flush", "Flush PWL (write back to OSD)");
  plb.add_time_avg(l_librbd_pwl_writeback_latency, "writeback_lat", "write back to OSD latency");
  plb.add_u64_counter(l_librbd_pwl_invalidate_cache, "invalidate", "Invalidate PWL");
  plb.add_u64_counter(l_librbd_pwl_invalidate_discard_cache, "discard", "Discard and invalidate PWL");

  m_perfcounter = plb.create_perf_counters();
  m_image_ctx.cct->get_perfcounters_collection()->add(m_perfcounter);
}

template <typename I>
void AbstractWriteLog<I>::perf_stop() {
  ceph_assert(m_perfcounter);
  m_image_ctx.cct->get_perfcounters_collection()->remove(m_perfcounter);
  delete m_perfcounter;
}

template <typename I>
void AbstractWriteLog<I>::log_perf() {
  bufferlist bl;
  Formatter *f = Formatter::create("json-pretty");
  bl.append("Perf dump follows\n--- Begin perf dump ---\n");
  bl.append("{\n");
  stringstream ss;
  utime_t now = ceph_clock_now();
  ss << "\"test_time\": \"" << now << "\",";
  ss << "\"image\": \"" << m_image_ctx.name << "\",";
  bl.append(ss);
  bl.append("\"stats\": ");
  m_image_ctx.cct->get_perfcounters_collection()->dump_formatted(
      f, false, select_labeled_t::unlabeled);
  f->flush(bl);
  bl.append(",\n\"histograms\": ");
  m_image_ctx.cct->get_perfcounters_collection()->dump_formatted_histograms(f, 0);
  f->flush(bl);
  delete f;
  bl.append("}\n--- End perf dump ---\n");
  bl.append('\0');
  ldout(m_image_ctx.cct, 1) << bl.c_str() << dendl;
}

// 在主锁下采样容量和读命中情况，异步发布到镜像状态键。
template <typename I>
void AbstractWriteLog<I>::periodic_stats() {
  // 与分配、回写及回收在同一把锁下读取账目。
  std::unique_lock locker(m_lock);
  ldout(m_image_ctx.cct, 5) << "STATS: m_log_entries=" << m_log_entries.size()
                            << ", m_dirty_log_entries=" << m_dirty_log_entries.size()
                            << ", m_bytes_allocated=" << m_bytes_allocated
                            << ", m_bytes_cached=" << m_bytes_cached
                            << ", m_bytes_dirty=" << m_bytes_dirty
                            << ", bytes available=" << m_bytes_allocated_cap - m_bytes_allocated
                            << ", m_first_valid_entry=" << m_first_valid_entry
                            << ", m_first_free_entry=" << m_first_free_entry
                            << ", m_current_sync_gen=" << m_current_sync_gen
                            << ", m_flushed_sync_gen=" << m_flushed_sync_gen
                            << dendl;

  // 先复制运行数据，再由序列化路径释放主锁并提交更新。
  update_image_cache_state();
  write_image_cache_state(locker);
}

// 以一次性事件周期更新镜像状态，关闭时可取消最近挂接的事件。
template <typename I>
void AbstractWriteLog<I>::arm_periodic_stats() {
  // 定时器锁使回调重挂与关闭取消互斥。
  ceph_assert(ceph_mutex_is_locked(*m_timer_lock));
  m_timer_ctx = new LambdaContext([this](int r) {
      /* m_timer_lock is held */
      // 本轮只等待状态提交，元数据完成回调可晚于下一次挂接。
      periodic_stats();
      // 在定时器锁仍由回调持有时登记下一轮事件。
      arm_periodic_stats();
    });
  // 延迟按秒计，保存的上下文同时用作取消句柄。
  m_timer->add_event_after(LOG_STATS_INTERVAL_SECONDS, m_timer_ctx);
}

// 从一个已解码的控制块条目恢复运行时类型，跨条目的关联留给第二遍。
template <typename I>
void AbstractWriteLog<I>::update_entries(std::shared_ptr<GenericLogEntry> *log_entry,
    WriteLogCacheEntry *cache_entry, std::map<uint64_t, bool> &missing_sync_points,
    std::map<uint64_t, std::shared_ptr<SyncPointLogEntry>> &sync_point_entries,
    uint64_t entry_index) {
    // 普通写、重复写和丢弃都需要归属同步代。
    bool writer = cache_entry->is_writer();
    // 同步点是代的边界，按持久化代号建立共享对象。
    if (cache_entry->is_sync_point()) {
      ldout(m_image_ctx.cct, 20) << "Entry " << entry_index
                                 << " is a sync point. cache_entry=[" << *cache_entry << "]" << dendl;
      // 将同一对象交给顺序日志和按代号查询的索引。
      auto sync_point_entry = std::make_shared<SyncPointLogEntry>(cache_entry->sync_gen_number);
      *log_entry = sync_point_entry;
      // 后遇到的同步点可以补齐此前只见到写条目的代。
      sync_point_entries[cache_entry->sync_gen_number] = sync_point_entry;
      missing_sync_points.erase(cache_entry->sync_gen_number);
      // 扫描顺序中的最新同步代用于后续续号。
      m_current_sync_gen = cache_entry->sync_gen_number;
    // 普通写按镜像偏移和长度创建，暂时不绑定同步点。
    } else if (cache_entry->is_write()) {
      ldout(m_image_ctx.cct, 20) << "Entry " << entry_index
                                 << " is a write. cache_entry=[" << *cache_entry << "]" << dendl;
      // 工厂只恢复条目对象，磁盘字段由扫描调用方随后填入。
      auto write_entry =
        m_builder->create_write_log_entry(nullptr, cache_entry->image_offset_bytes, cache_entry->write_bytes);
      *log_entry = write_entry;
    // 重复写需要同时保留覆盖范围与模式长度。
    } else if (cache_entry->is_writesame()) {
      ldout(m_image_ctx.cct, 20) << "Entry " << entry_index
                                 << " is a write same. cache_entry=[" << *cache_entry << "]" << dendl;
      // 模式字节数来自磁盘记录，不能用逻辑覆盖长度替代。
      auto ws_entry =
        m_builder->create_writesame_log_entry(nullptr, cache_entry->image_offset_bytes,
                                              cache_entry->write_bytes, cache_entry->ws_datalen);
      *log_entry = ws_entry;
    // 丢弃只描述应读为零的区间，无写数据缓冲。
    } else if (cache_entry->is_discard()) {
      ldout(m_image_ctx.cct, 20) << "Entry " << entry_index
                                 << " is a discard. cache_entry=[" << *cache_entry << "]" << dendl;
      // 恢复时读取实例的丢弃粒度，本类只在接收新区间丢弃时显式赋值。
      auto discard_entry =
        std::make_shared<DiscardLogEntry>(nullptr, cache_entry->image_offset_bytes, cache_entry->write_bytes,
                                          m_discard_granularity_bytes);
      *log_entry = discard_entry;
    // 未知类型仅记录错误，这里没有为输出指针构造替代条目。
    } else {
      lderr(m_image_ctx.cct) << "Unexpected entry type in entry " << entry_index
                             << ", cache_entry=[" << *cache_entry << "]" << dendl;
    }

    // 每个写类条目都要核实所属代是否已有同步点。
    if (writer) {
      ldout(m_image_ctx.cct, 20) << "Entry " << entry_index
                                 << " writes. cache_entry=[" << *cache_entry << "]" << dendl;
      // 下标查询会为未见代留下空指针，缺失表按代号去重。
      if (!sync_point_entries[cache_entry->sync_gen_number]) {
        missing_sync_points[cache_entry->sync_gen_number] = true;
      }
    }
}

// 补齐缺失同步点，再按追加顺序重建映射、回写进度和代间依赖。
template <typename I>
void AbstractWriteLog<I>::update_sync_points(std::map<uint64_t, bool> &missing_sync_points,
    std::map<uint64_t, std::shared_ptr<SyncPointLogEntry>> &sync_point_entries,
    DeferredContexts &later) {
  /* Create missing sync points. These must not be appended until the
   * entry reload is complete and the write map is up to
   * date. Currently this is handled by the deferred contexts object
   * passed to new_sync_point(). These contexts won't be completed
   * until this function returns.  */
  // 按代号递增补建，避免先封闭较新的代。
  for (auto &kv : missing_sync_points) {
    ldout(m_image_ctx.cct, 5) << "Adding sync point " << kv.first << dendl;
    // 只剩写条目时，将起点放到首个缺失代的前一代。
    if (0 == m_current_sync_gen) {
      /* The unlikely case where the log contains writing entries, but no sync
       * points (e.g. because they were all retired) */
      m_current_sync_gen = kv.first-1;
    }
    // 此路径只接受从当前代向后连续补齐的缺口。
    ceph_assert(kv.first == m_current_sync_gen+1);
    // 可能触发追加的回调留给外层解锁后执行。
    init_flush_new_sync_point(later);
    ceph_assert(kv.first == m_current_sync_gen);
    // 记下新建的同步点，供下一遍按代号寻找归属。
    sync_point_entries[kv.first] = m_current_sync_point->log_entry;
  }

  /*
   * Iterate over the log entries again (this time via the global
   * entries list), connecting write entries to their sync points and
   * updating the sync point stats.
   *
   * Add writes to the write log map.
   */
  // 遍历时只在遇到同步点记录后推进前驱指针。
  std::shared_ptr<SyncPointLogEntry> previous_sync_point_entry = nullptr;
  // 从最老条目开始重放，使较新的覆盖在读映射中生效。
  for (auto &log_entry : m_log_entries)  {
    // 丢弃没有数据载荷，但脏字节非零，仍走写类路径。
    if ((log_entry->write_bytes() > 0) || (log_entry->bytes_dirty() > 0)) {
      /* This entry is one of the types that write */
      // 按写类接口恢复所属同步点和范围映射。
      auto gen_write_entry = static_pointer_cast<GenericWriteLogEntry>(log_entry);
      if (gen_write_entry) {
        // 用条目持久化的代号关联，不能一律挂到当前开放代。
        auto sync_point_entry = sync_point_entries[gen_write_entry->ram_entry.sync_gen_number];
        // 补建后仍无同步点将无法判断回写顺序，视为不变量破坏。
        if (!sync_point_entry) {
          lderr(m_image_ctx.cct) << "Sync point missing for entry=[" << *gen_write_entry << "]" << dendl;
          ceph_assert(false);
        } else {
          // 已从本地池读出的写计为追加完成，是否回写还需另判。
          gen_write_entry->sync_point_entry = sync_point_entry;
          sync_point_entry->writes++;
          // 同步点累计的是受影响的逻辑字节数。
          sync_point_entry->bytes += gen_write_entry->ram_entry.write_bytes;
          sync_point_entry->writes_completed++;
          // 无论是否已回写，未回收条目都可参与读命中。
          m_blocks_to_log_entries.add_log_entry(gen_write_entry);
          /* This entry is only dirty if its sync gen number is > the flushed
           * sync gen number from the root object. */
          // 只有严格晚于池根已回写边界的条目才重新排队。
          if (gen_write_entry->ram_entry.sync_gen_number > m_flushed_sync_gen) {
            // 保留日志顺序并恢复尚待回写的字节账目。
            m_dirty_log_entries.push_back(log_entry);
            m_bytes_dirty += gen_write_entry->bytes_dirty();
          } else {
            // 边界以内的条目直接标为已回写，同时补齐所属代计数。
            gen_write_entry->set_flushed(true);
            sync_point_entry->writes_flushed++;
          }

          /* calc m_bytes_allocated & m_bytes_cached */
          // 由后端按载荷统计缓存用量，SSD 的环形占用另由首尾位置计算。
          inc_allocated_cached_bytes(log_entry);
        }
      }
    } else {
      /* This entry is sync point entry */
      // 无写入范围的同步点记录用来恢复相邻代之间的链接。
      auto sync_point_entry = static_pointer_cast<SyncPointLogEntry>(log_entry);
      if (sync_point_entry) {
        // 已有前驱时，后继能否推进取决于前驱是否越过回写边界。
        if (previous_sync_point_entry) {
          // 前驱完成后沿此链接继续检查下一代。
          previous_sync_point_entry->next_sync_point_entry = sync_point_entry;
          // 前驱晚于已回写代时，即使后继先完成也要等待。
          if (previous_sync_point_entry->ram_entry.sync_gen_number > m_flushed_sync_gen) {
            sync_point_entry->prior_sync_point_flushed = false;
            ceph_assert(!previous_sync_point_entry->prior_sync_point_flushed ||
                        (0 == previous_sync_point_entry->writes) ||
                        (previous_sync_point_entry->writes >= previous_sync_point_entry->writes_flushed));
          } else {
            // 边界内的前驱必须连同更早各代及自身所有写一起完成。
            sync_point_entry->prior_sync_point_flushed = true;
            ceph_assert(previous_sync_point_entry->prior_sync_point_flushed);
            ceph_assert(previous_sync_point_entry->writes == previous_sync_point_entry->writes_flushed);
          }
        } else {
          /* There are no previous sync points, so we'll consider them flushed */
          // 首个可见同步点之前没有待连接的条目，允许从这里推进。
          sync_point_entry->prior_sync_point_flushed = true;
        }
        // 保存本次同步点供下一条同步点记录关联。
        previous_sync_point_entry = sync_point_entry;
        ldout(m_image_ctx.cct, 10) << "Loaded to sync point=[" << *sync_point_entry << dendl;
      }
    }
  }
  // 若扫描没有给出代号，仍需避开已回写的历史代。
  if (0 == m_current_sync_gen) {
    /* If a re-opened log was completely flushed, we'll have found no sync point entries here,
     * and not advanced m_current_sync_gen. Here we ensure it starts past the last flushed sync
     * point recorded in the log. */
    // 下一次建点会再加一，避免重用池根已记载的代号。
    m_current_sync_gen = m_flushed_sync_gen;
  }
}

// 核对镜像缓存描述与本机文件，再由具体后端建池或恢复。
template <typename I>
void AbstractWriteLog<I>::pwl_init(Context *on_finish, DeferredContexts &later) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;
  ceph_assert(m_cache_state);
  // 初始化期间独占日志状态，禁止同一实例重复启动。
  std::lock_guard locker(m_lock);
  ceph_assert(!m_initialized);
  ldout(cct,5) << "image name: " << m_image_ctx.name << " id: " << m_image_ctx.id << dendl;

  // 仅在没有现存池时使用本机配置，重开保留原路径与容量。
  if (!m_cache_state->present) {
    // 写入短主机名和配置的字节容量，供以后判断能否重开。
    m_cache_state->host = ceph_get_short_hostname();
    m_cache_state->size = m_image_ctx.config.template get_val<uint64_t>(
        "rbd_persistent_cache_size");

    // 文件名由配置目录、元数据池名和镜像标识共同确定。
    string path = m_image_ctx.config.template get_val<string>(
        "rbd_persistent_cache_path");
    std::string pool_name = m_image_ctx.md_ctx.get_pool_name();
    m_cache_state->path = path + "/rbd-pwl." + pool_name + "." + m_image_ctx.id + ".pool";
  }

  ldout(cct,5) << "pwl_size: " << m_cache_state->size << dendl;
  ldout(cct,5) << "pwl_path: " << m_cache_state->path << dendl;

  // 本地使用的池大小先取最小容量下限，再向下对齐。
  m_log_pool_name = m_cache_state->path;
  m_log_pool_size = max(m_cache_state->size, MIN_POOL_SIZE);
  m_log_pool_size = p2align(m_log_pool_size, POOL_SIZE_ALIGN);
  ldout(cct, 5) << "pool " << m_log_pool_name << " size " << m_log_pool_size
                << " (adjusted from " << m_cache_state->size << ")" << dendl;

  // 镜像未声明有池而路径已存在时，视为遗留文件。
  if ((!m_cache_state->present) &&
      (access(m_log_pool_name.c_str(), F_OK) == 0)) {
    ldout(cct, 5) << "There's an existing pool file " << m_log_pool_name
                  << ", While there's no cache in the image metadata." << dendl;
    // 建新池前先移除冲突文件，失败时不继续打开。
    if (remove(m_log_pool_name.c_str()) != 0) {
      lderr(cct) << "failed to remove the pool file " << m_log_pool_name
                 << dendl;
      // 将文件系统错误转为负值交给初始化回调。
      on_finish->complete(-errno);
      return;
    } else {
      ldout(cct, 5) << "Removed the existing pool file." << dendl;
    }
  // 记录要求恢复但文件不可访问时不能用空池替换。
  } else if ((m_cache_state->present) &&
             (access(m_log_pool_name.c_str(), F_OK) != 0)) {
    lderr(cct) << "can't find the existed pool file: " << m_log_pool_name
               << ". error: " << cpp_strerror(-errno) << dendl;
    // 保留访问失败的具体原因，结束本次打开。
    on_finish->complete(-errno);
    return;
  }

  // 后端新建池根或加载旧条目，恢复触发的回调暂存于 later。
  bool succeeded = initialize_pool(on_finish, later);
  // 后端已负责通知失败，外层不得再次完成。
  if (!succeeded) {
    return ;
  }

  ldout(cct, 1) << "pool " << m_log_pool_name
                << " first_valid=" << m_first_valid_entry
                << ", first_free=" << m_first_free_entry
                << ", flushed_sync_gen=" << m_flushed_sync_gen
                << ", m_current_sync_gen=" << m_current_sync_gen << dendl;
  // 环形日志预留空位，因此首尾相等表示没有有效条目。
  if (m_first_free_entry == m_first_valid_entry) {
    ldout(cct,1) << "write log is empty" << dendl;
    m_cache_state->empty = true;
  }

  /* Start the sync point following the last one seen in the
   * log. Flush the last sync point created during the loading of the
   * existing log entries. */
  // 为新写开启下一代，并封闭恢复时可能补建的最后一代。
  init_flush_new_sync_point(later);
  ldout(cct,20) << "new sync point = [" << m_current_sync_point << "]" << dendl;

  // 先发布就绪状态，再允许线程池消费已排队的任务。
  m_initialized = true;
  // Start the thread
  m_thread_pool.start();

  // 池阶段成功转交镜像队列，外层仍需写入初始缓存状态。
  m_image_ctx.op_work_queue->queue(on_finish, 0);
}

// 后台状态写入绑定独立的结果处理器，调用返回时主锁已释放。
template <typename I>
void AbstractWriteLog<I>::write_image_cache_state(std::unique_lock<ceph::mutex>& locker) {
  using klass = AbstractWriteLog<I>;
  // 此回调只处理状态发布结果，不参与用户写的完成链。
  Context *ctx = util::create_context_callback<
                 klass, &klass::handle_write_image_cache_state>(this);
  // 状态对象先在锁内序列化，再解锁提交镜像元数据操作。
  m_cache_state->write_image_cache_state(locker, ctx);
}

// 从日志账目和读计数器更新缓存描述中的运行快照。
template <typename I>
void AbstractWriteLog<I>::update_image_cache_state() {
  ldout(m_image_ctx.cct, 10) << dendl;

  // 容量账目与队列状态必须在主锁保护下采样。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  m_cache_state->allocated_bytes = m_bytes_allocated;
  m_cache_state->cached_bytes = m_bytes_cached;
  m_cache_state->dirty_bytes = m_bytes_dirty;
  // 剩余量以可分配上限为基准，包含已预留空间的影响。
  m_cache_state->free_bytes = m_bytes_allocated_cap - m_bytes_allocated;
  m_cache_state->hits_full = m_perfcounter->get(l_librbd_pwl_rd_hit_req);
  m_cache_state->hits_partial = m_perfcounter->get(l_librbd_pwl_rd_part_hit_req);
  // 按请求计数时，部分命中已单列，不再归入完全未命中。
  m_cache_state->misses = m_perfcounter->get(l_librbd_pwl_rd_req) -
      m_cache_state->hits_full - m_cache_state->hits_partial;
  m_cache_state->hit_bytes = m_perfcounter->get(l_librbd_pwl_rd_hit_bytes);
  // 按字节计数时，部分命中请求中的缺口也计入未命中量。
  m_cache_state->miss_bytes = m_perfcounter->get(l_librbd_pwl_rd_bytes) -
      m_cache_state->hit_bytes;
}

// 处理运行期状态发布结果，不改变已经完成的镜像请求。
template <typename I>
void AbstractWriteLog<I>::handle_write_image_cache_state(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 写状态失败只记错，本次回调不重试。
  if (r < 0) {
    lderr(cct) << "failed to update image cache state: " << cpp_strerror(r)
               << dendl;
    return;
  }
}

// 日志池初始化和首次状态发布都成功后，才向初始化请求报告成功。
template <typename I>
void AbstractWriteLog<I>::init(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;
  // 用镜像标识、池名和镜像名区分不同实例的计数器。
  auto pname = std::string("librbd-pwl-") + m_image_ctx.id +
      std::string("-") + m_image_ctx.md_ctx.get_pool_name() +
      std::string("-") + m_image_ctx.name;
  // 在恢复条目及创建同步点之前准备计数器。
  perf_start(pname);

  ceph_assert(!m_initialized);

  // 先装好池完成回调，兼容本地文件检查同步报错。
  Context *ctx = new LambdaContext(
    [this, on_finish](int r) {
      // 池初始化成功后才允许写入新的镜像缓存描述。
      if (r >= 0) {
        Context *ctx = new LambdaContext(
          [this, on_finish](int r) {
            // 首次状态发布成功才安装周期任务，避免失败后继续引用实例。
            if (r >= 0) {
              /* Arm periodic stats logging for the first time */
              // 与关闭路径通过定时器锁串行化事件登记和取消。
              std::lock_guard timer_locker(*m_timer_lock);
              arm_periodic_stats();
            }
            // 将初次元数据更新的真实结果交回初始化请求。
            on_finish->complete(r);
          });
        // 在同一主锁作用域内采样并生成首次状态快照。
        std::unique_lock locker(m_lock);
        update_image_cache_state();
        // 提交时释放主锁，等待专用回调决定是否启动定时器。
        m_cache_state->write_image_cache_state(locker, ctx);
      } else {
        // 池打开失败直接透传错误，不发布新状态。
        on_finish->complete(r);
      }
    });

  // 延迟回调在此对象析构时执行，此时池初始化已释放主锁。
  DeferredContexts later;
  // 从本地文件及后端池开始第一阶段。
  pwl_init(ctx, later);
}

// 从内部刷新开始，按回调顺序停止回写、等待在途工作并清理日志池。
template <typename I>
void AbstractWriteLog<I>::shut_down(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  ldout(cct,5) << "image name: " << m_image_ctx.name << " id: " << m_image_ctx.id << dendl;

  // 最后一步接收状态写入结果或前序保留的错误。
  Context *ctx = new LambdaContext(
    [this, on_finish](int r) {
      {
        // 持定时器锁取消当前事件，防止与周期回调重挂交错。
        std::lock_guard timer_locker(*m_timer_lock);
        m_timer->cancel_event(m_timer_ctx);
        m_timer_ctx = nullptr;
      }
      // 停止周期采样后再注销计数器。
      if (m_perfcounter) {
        perf_stop();
      }
      ldout(m_image_ctx.cct, 6) << "shutdown complete" << dendl;
      // 将关闭结果排入镜像工作队列，让上层接手日志对象的销毁。
      m_image_ctx.op_work_queue->queue(on_finish, r);
    });
  // 在跟踪的工作排空后清理同步点、文件和镜像状态。
  ctx = new LambdaContext(
    [this, ctx](int r) {
      ldout(m_image_ctx.cct, 6) << "image cache cleaned" << dendl;
      // 已有错误优先于后续状态写入的结果。
      Context *next_ctx = override_ctx(r, ctx);
      // 在清空日志之前发布一次运行快照。
      periodic_stats();

      // 主锁保护最终同步点检查和停止后台唤醒的状态切换。
      std::unique_lock locker(m_lock);

      ceph_assert(m_current_sync_point);
      // 无前驱的空同步点不会再由下一次换代激活汇总器。
      if (!m_current_sync_point->earlier_sync_point) {
        // This is the only sync point, hence no need to wait for the persistence
        // of prior sync points.
        // 启动前序操作的汇总，让其完成依赖得以释放。
        m_current_sync_point->prior_persisted_gather_activate();
        // we don't create a new sync point, if there are no writes in current sync point's
        // log entry.
        // 内部刷新后开放代应当没有新写。
        ceph_assert(m_current_sync_point->log_entry->writes == 0);
        // In that case, we shold not wait for the log entry's persistence of current
        // sync point, which is otherwise waited until we flush its prior sync point.
        // 激活剩余持久化汇总，结束空同步点的等待关系。
        m_current_sync_point->persist_gather_activate();
      }

      // 核对资源等待、追加、回写与工作队列均已排空。
      check_image_cache_state_clean();
      // 禁止新增后台任务，再清除内存日志和更新描述。
      m_wake_up_enabled = false;
      m_log_entries.clear();
      m_cache_state->clean = true;
      m_cache_state->empty = true;
      // 后端关闭设备并尝试删除干净的池文件。
      remove_pool_file();
      // 采样关闭后的账目，提交状态后才进入最后的定时器清理。
      update_image_cache_state();
      m_cache_state->write_image_cache_state(locker, next_ctx);
    });
  // 等待回写之外仍被跟踪的读、追加及后台操作。
  ctx = new LambdaContext(
    [this, ctx](int r) {
      // 保留前一阶段错误，同时继续排空资源。
      Context *next_ctx = override_ctx(r, ctx);
      ldout(m_image_ctx.cct, 6) << "waiting for in flight operations" << dendl;
      // Wait for in progress IOs to complete
      // 将等待完成后的清理移交日志队列，避免在最后一个操作内联执行。
      next_ctx = util::create_async_context_callback(&m_work_queue, next_ctx);
      // 已登记操作全部结束后才可拆除池资源。
      m_async_op_tracker.wait_for_ops(next_ctx);
    });
  // 内部刷新返回后再禁止后台选取新的回写条目。
  ctx = new LambdaContext(
    [this, ctx](int r) {
      // 即使内部刷新失败也继续关闭，并保留其返回码。
      Context *next_ctx = override_ctx(r, ctx);
      {
        /* Sync with process_writeback_dirty_entries() */
        // 独占读者锁，等待持共享锁的回写选批结束后再置关闭标记。
        RWLock::WLocker entry_reader_wlocker(m_entry_reader_lock);
        m_shutting_down = true;
        /* Flush all writes to OSDs (unless disabled) and wait for all
           in-progress flush writes to complete */
        ldout(m_image_ctx.cct, 6) << "flushing" << dendl;
        // 记录停止选批时的账目，随后释放读者锁。
        periodic_stats();
      }
      // 此时只等已发出的回写收尾，避免持读者锁等待。
      flush_dirty_entries(next_ctx);
    });
  // 将内部刷新结果从镜像队列切回日志队列继续关闭。
  ctx = new LambdaContext(
    [this, ctx](int r) {
      ldout(m_image_ctx.cct, 6) << "Done internal_flush in shutdown" << dendl;
      // 排队时保留错误码，供后续阶段决定最终结果。
      m_work_queue.queue(ctx, r);
    });
  /* Complete all in-flight writes before shutting down */
  ldout(m_image_ctx.cct, 6) << "internal_flush in shutdown" << dendl;
  // 先走非失效的全卷刷新，让屏障前的写有机会回到下层。
  internal_flush(false, ctx);
}

// 把每个读区间拆为日志命中和缺口，交给同一个读请求按原顺序汇总。
template <typename I>
void AbstractWriteLog<I>::read(Extents&& image_extents,
                                     ceph::bufferlist* bl,
                                     int fadvise_flags, Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  utime_t now = ceph_clock_now();

  // 包装最终通知，使全命中和部分命中共用一次在途计数收尾。
  on_finish = new LambdaContext(
  [this, on_finish](int r) {
    // 先撤销本次读的跟踪，再向上层报告汇总结果。
    m_async_op_tracker.finish_op();
    on_finish->complete(r);
  });
  // 后端读上下文持有输出缓冲地址、分段顺序和最终通知。
  C_ReadRequest *read_ctx = m_builder->create_read_request(
      cct, now, m_perfcounter, bl, on_finish);
  ldout(cct, 20) << "name: " << m_image_ctx.name << " id: " << m_image_ctx.id
                 << "image_extents=" << image_extents
                 << ", bl=" << bl
                 << ", on_finish=" << on_finish << dendl;

  // 已打开的日志才能参与读映射查询。
  ceph_assert(m_initialized);
  // 结果从空缓冲开始组装，避免拼入调用方原有内容。
  bl->clear();
  m_perfcounter->inc(l_librbd_pwl_rd_req, 1);

  // 两个向量按下标配对，分别记录待从日志读取的条目及目标缓冲。
  std::vector<std::shared_ptr<GenericWriteLogEntry>> log_entries_to_read;
  std::vector<bufferlist*> bls_to_read;

  // 在任何可能同步完成的路径之前登记一次读操作。
  m_async_op_tracker.start_op();
  // 本地命中处理结束后只按缺口决定下一步，这里没有检查参数 r。
  Context *ctx = new LambdaContext(
    [this, read_ctx, fadvise_flags](int r) {
      // 缺口为空就直接触发读请求的拼接逻辑。
      if (read_ctx->miss_extents.empty()) {
      /* All of this read comes from PWL */
        read_ctx->complete(0);
      } else {
      /* Pass the read misses on to the layer below PWL */
        // 只把缺口和访问提示传给下层，返回数据连续写入 miss_bl。
        m_image_writeback.aio_read(
            std::move(read_ctx->miss_extents), &read_ctx->miss_bl,
            fadvise_flags, read_ctx);
      }
    });

  /*
   * The strategy here is to look up all the WriteLogMapEntries that overlap
   * this read, and iterate through those to separate this read into hits and
   * misses. A new Extents object is produced here with Extents for each miss
   * region. The miss Extents is then passed on to the read cache below PWL. We
   * also produce an ImageExtentBufs for all the extents (hit or miss) in this
   * read. When the read from the lower cache layer completes, we iterate
   * through the ImageExtentBufs and insert buffers for each cache hit at the
   * appropriate spot in the bufferlist returned from below for the miss
   * read. The buffers we insert here refer directly to regions of various
   * write log entry data buffers.
   *
   * Locking: These buffer objects hold a reference on the write log entries
   * they refer to. Log entries can't be retired until there are no references.
   * The GenericWriteLogEntry references are released by the buffer destructor.
   */
  // 每个输入区间独立推进游标，汇总列表则跨区间保持输入顺序。
  for (auto &extent : image_extents) {
    // 游标以当前区间起点为零，累计已覆盖的字节数。
    uint64_t extent_offset = 0;
    // 持共享锁完成查询及引用建立，阻止回收线程在两者之间移除条目。
    RWLock::RLocker entry_reader_locker(m_entry_reader_lock);
    // 把偏移与长度转换成映射使用的范围，查找所有相交片段。
    WriteLogMapEntries map_entries = m_blocks_to_log_entries.find_map_entries(
        block_extent(extent));
    // 按映射顺序先填片段前的缺口，再处理实际交集。
    for (auto &map_entry : map_entries) {
      // 将映射范围还原成镜像字节起点和长度。
      Extent entry_image_extent(pwl::image_extent(map_entry.block_extent));
      /* If this map entry starts after the current image extent offset ... */
      // 下一片段起点超过当前游标时，中间字节只能从下层取得。
      if (entry_image_extent.first > extent.first + extent_offset) {
        /* ... add range before map_entry to miss extents */
        // 缺口从未消费的首字节延伸到命中片段之前。
        uint64_t miss_extent_start = extent.first + extent_offset;
        uint64_t miss_extent_length = entry_image_extent.first -
          miss_extent_start;
        Extent miss_extent(miss_extent_start, miss_extent_length);
        // 缺口列表决定下层读的区间顺序。
        read_ctx->miss_extents.push_back(miss_extent);
        /* Add miss range to read extents */
        // 同时插入空缓冲占位，汇总时据此从缺口结果取出对应字节。
        auto miss_extent_buf = std::make_shared<ImageExtentBuf>(miss_extent);
        read_ctx->read_extents.push_back(miss_extent_buf);
        // 游标先跳过缺口，后续计算只覆盖尚未处理的部分。
        extent_offset += miss_extent_length;
      }
      // 补齐缺口后游标应落在当前映射内。
      ceph_assert(entry_image_extent.first <= extent.first + extent_offset);
      uint64_t entry_offset = 0;
      /* If this map entry starts before the current image extent offset ... */
      // 请求从片段中部开始时，跳过片段前方未请求的字节。
      if (entry_image_extent.first < extent.first + extent_offset) {
        /* ... compute offset into log entry for this read extent */
        entry_offset = (extent.first + extent_offset) - entry_image_extent.first;
      }
      /* This read hit ends at the end of the extent or the end of the log
         entry, whichever is less. */
      // 命中长度取映射余量和当前请求余量的较小值。
      uint64_t entry_hit_length = min(entry_image_extent.second - entry_offset,
                                      extent.second - extent_offset);
      // 描述沿用映射起点，实际缓冲截取位置还要计入片段内偏移。
      Extent hit_extent(entry_image_extent.first, entry_hit_length);
      // 无载荷却影响脏范围的是丢弃条目，不能回读下层旧内容。
      if (0 == map_entry.log_entry->write_bytes() &&
          0 < map_entry.log_entry->bytes_dirty()) {
        /* discard log entry */
        ldout(cct, 20) << "discard log entry" << dendl;
        auto discard_entry = map_entry.log_entry;
        ldout(cct, 20) << "read hit on discard entry: log_entry="
                       << *discard_entry
                       << dendl;
        /* Discards read as zero, so we'll construct a bufferlist of zeros */
        bufferlist zero_bl;
        // 只为本次相交的字节补零，避免展开整个丢弃范围。
        zero_bl.append_zero(entry_hit_length);
        /* Add hit extent to read extents */
        // 将零缓冲作为命中片段参与原序汇总。
        auto hit_extent_buf = std::make_shared<ImageExtentBuf>(
            hit_extent, zero_bl);
        read_ctx->read_extents.push_back(hit_extent_buf);
      } else {
        ldout(cct, 20) << "write or writesame log entry" << dendl;
        /* write and writesame log entry */
        /* Offset of the map entry into the log entry's buffer */
        // 后来的覆盖可能切开原写条目，先求剩余映射相对原写起点的偏移。
        uint64_t map_entry_buffer_offset = entry_image_extent.first -
          map_entry.log_entry->ram_entry.image_offset_bytes;
        /* Offset into the log entry buffer of this read hit */
        // 再加读起点在这一映射内的偏移，得到原缓冲内的截取位置。
        uint64_t read_buffer_offset = map_entry_buffer_offset + entry_offset;
        /* Create buffer object referring to the PWL pool for this read hit */
        // 后端保留内存命中引用，缺少内存副本时登记待从 SSD 读取的条目。
        collect_read_extents(
            read_buffer_offset, map_entry, log_entries_to_read, bls_to_read,
            entry_hit_length, hit_extent, read_ctx);
      }
      /* Exclude PWL hit range from buffer and extent */
      // 已命中字节不再进入下一段缺口。
      extent_offset += entry_hit_length;
      ldout(cct, 20) << map_entry << dendl;
    }
    /* If the last map entry didn't consume the entire image extent ... */
    // 最后一个映射之后仍有余量时补尾段，无映射时整段都走这里。
    if (extent.second > extent_offset) {
      /* ... add the rest of this extent to miss extents */
      // 尾段长度等于请求长度减去已处理的所有命中与缺口。
      uint64_t miss_extent_start = extent.first + extent_offset;
      uint64_t miss_extent_length = extent.second - extent_offset;
      Extent miss_extent(miss_extent_start, miss_extent_length);
      // 下层区间和汇总占位必须同步追加，保证缺口缓冲的消费顺序。
      read_ctx->miss_extents.push_back(miss_extent);
      /* Add miss range to read extents */
      // 为尾部保留结果位置，后续输入区间仍接在它之后。
      auto miss_extent_buf = std::make_shared<ImageExtentBuf>(miss_extent);
      read_ctx->read_extents.push_back(miss_extent_buf);
      extent_offset += miss_extent_length;
    }
  }

  ldout(cct, 20) << "miss_extents=" << read_ctx->miss_extents
                 << ", miss_bl=" << read_ctx->miss_bl << dendl;

  // 释放逐段读锁后补读本地数据，SSD 无待读条目时可同步触发 ctx。
  complete_read(log_entries_to_read, bls_to_read, ctx);
}

// 将整笔镜像写交给后端请求，取得范围后再为各段分配日志空间。
template <typename I>
void AbstractWriteLog<I>::write(Extents &&image_extents,
                                      bufferlist&& bl,
                                      int fadvise_flags,
                                      Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;

  ldout(cct, 20) << "aio_write" << dendl;

  utime_t now = ceph_clock_now();
  m_perfcounter->inc(l_librbd_pwl_wr_req, 1);

  // 只有池已就绪才能构造依赖同步点的写请求。
  ceph_assert(m_initialized);

  // 一次移交全部区间、数据和回调，具体写操作随后按区间拆分。
  C_WriteRequestT *write_req =
    m_builder->create_write_request(*this, now, std::move(image_extents),
                                    std::move(bl), fadvise_flags, m_lock,
                                    m_perfcounter, on_finish);
  // 逻辑写入量取各段长度之和，不含段间空隙。
  m_perfcounter->inc(l_librbd_pwl_wr_bytes,
                      write_req->image_extents_summary.total_bytes);

  /* The lambda below will be called when the block guard for all
   * blocks affected by this write is obtained */
  // 冲突时保留此回调，等前一请求释放范围后再执行。
  GuardedRequestFunctionContext *guarded_ctx =
    new GuardedRequestFunctionContext([this,
      write_req](GuardedRequestFunctionContext &guard_ctx) {
      // 请求记住持有的单元及等待经历，后续入队时据此释放。
      write_req->blockguard_acquired(guard_ctx);
      // 即便分配失败仍保留范围，防止重叠写抢先进入日志。
      alloc_and_dispatch_io_req(write_req);
    });

  // 普通写只保护请求覆盖的范围，不建立全卷屏障。
  detain_guarded_request(write_req, guarded_ctx, false);
}

// 记录一个镜像区间的丢弃，后续读命中它时直接补零。
template <typename I>
void AbstractWriteLog<I>::discard(uint64_t offset, uint64_t length,
                                        uint32_t discard_granularity_bytes,
                                        Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;

  ldout(cct, 20) << dendl;

  utime_t now = ceph_clock_now();
  m_perfcounter->inc(l_librbd_pwl_discard, 1);
  // 将字节偏移和长度封装为单段，由通用范围保护路径处理。
  Extents discard_extents = {{offset, length}};
  // 实例也保存本次字节粒度，当前请求另有自己的粒度副本。
  m_discard_granularity_bytes = discard_granularity_bytes;

  ceph_assert(m_initialized);

  // 构造只描述逻辑范围的丢弃请求，后续仍需分配日志条目。
  auto *discard_req =
    new C_DiscardRequestT(*this, now, std::move(discard_extents), discard_granularity_bytes,
                          m_lock, m_perfcounter, on_finish);

  /* The lambda below will be called when the block guard for all
   * blocks affected by this write is obtained */
  GuardedRequestFunctionContext *guarded_ctx =
    new GuardedRequestFunctionContext([this, discard_req](GuardedRequestFunctionContext &guard_ctx) {
      // 记录已取得的范围，使后续覆盖此区域的写等待丢弃入队。
      discard_req->blockguard_acquired(guard_ctx);
      // 获得日志资源后才生成丢弃操作。
      alloc_and_dispatch_io_req(discard_req);
    });

  // 区间丢弃与其他前台写共用范围表。
  detain_guarded_request(discard_req, guarded_ctx, false);
}

/**
 * Aio_flush completes when all previously completed writes are
 * flushed to persistent cache. We make a best-effort attempt to also
 * defer until all in-progress writes complete, but we may not know
 * about all of the writes the application considers in-progress yet,
 * due to uncertainty in the IO submission workq (multiple WQ threads
 * may allow out-of-order submission).
 *
 * This flush operation will not wait for writes deferred for overlap
 * in the block guard.
 */
// 按刷新来源区分等待本地同步点和排空整个写回路径。
template <typename I>
void AbstractWriteLog<I>::flush(io::FlushSource flush_source, Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "on_finish=" << on_finish << " flush_source=" << flush_source << dendl;

  // 关闭、内部刷新和阻塞写入都需要继续排空下层。
  if (io::FLUSH_SOURCE_SHUTDOWN == flush_source || io::FLUSH_SOURCE_INTERNAL == flush_source ||
      io::FLUSH_SOURCE_WRITE_BLOCK == flush_source) {
    // 走非失效流程，完成后允许保留已回写的缓存条目。
    internal_flush(false, on_finish);
    return;
  }
  m_perfcounter->inc(l_librbd_pwl_aio_flush, 1);

  /* May be called even if initialization fails */
  // 普通刷新遇到尚未初始化的实例时没有可等待的同步点。
  if (!m_initialized) {
    ldout(cct, 05) << "never initialized" << dendl;
    /* Deadlock if completed here */
    // 异步报告成功，避免内联回调重入调用者仍持有的锁。
    m_image_ctx.op_work_queue->queue(on_finish, 0);
    return;
  }

  {
    // 共享持有镜像锁，一起判断快照视图和只读状态。
    std::shared_lock image_locker(m_image_ctx.image_lock);
    // 非当前可写镜像不允许走普通写日志刷新。
    if (m_image_ctx.snap_id != CEPH_NOSNAP || m_image_ctx.read_only) {
      on_finish->complete(-EROFS);
      return;
    }
  }

  // 创建全卷范围的请求，后续按是否有新写选择完成方式。
  auto flush_req = make_flush_req(on_finish);

  GuardedRequestFunctionContext *guarded_ctx =
    new GuardedRequestFunctionContext([this, flush_req](GuardedRequestFunctionContext &guard_ctx) {
      ldout(m_image_ctx.cct, 20) << "flush_req=" << flush_req << " cell=" << guard_ctx.cell << dendl;
      // 此处已取得屏障单元，释放责任留在本回调。
      ceph_assert(guard_ctx.cell);
      flush_req->detained = guard_ctx.state.detained;
      /* We don't call flush_req->set_cell(), because the block guard will be released here */
      {
        // 先声明延迟容器，再取主锁，确保析构执行回调时锁已释放。
        DeferredContexts post_unlock; /* Do these when the lock below is released */
        std::lock_guard locker(m_lock);

        // 首次普通刷新可切换后续写的应答策略，SSD 此后可在追加排队时应答。
        if (!m_persist_on_flush && m_persist_on_write_until_flush) {
          m_persist_on_flush = true;
          ldout(m_image_ctx.cct, 5) << "now persisting on flush" << dendl;
        }

        /*
         * Create a new sync point if there have been writes since the last
         * one.
         *
         * We do not flush the caches below the PWL here.
         */
        // 有写则封闭当前代，无写则等待前驱或在解锁后结束。
        flush_new_sync_point_if_needed(flush_req, post_unlock);
      }

      // 确立同步边界后即可放行后续写，无需等到刷新请求应答。
      release_guarded_request(guard_ctx.cell);
    });

  // 以屏障身份进入范围表，后到请求先在屏障队列中等待。
  detain_guarded_request(flush_req, guarded_ctx, true);
}

// 用单份模式缓冲描述重复写，冲突保护仍覆盖完整目标区间。
template <typename I>
void AbstractWriteLog<I>::writesame(uint64_t offset, uint64_t length,
                                          bufferlist&& bl, int fadvise_flags,
                                          Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;

  ldout(cct, 20) << "aio_writesame" << dendl;

  utime_t now = ceph_clock_now();
  // 这里的长度是展开后的镜像字节数。
  Extents ws_extents = {{offset, length}};
  m_perfcounter->inc(l_librbd_pwl_ws, 1);
  ceph_assert(m_initialized);

  /* A write same request is also a write request. The key difference is the
   * write same data buffer is shorter than the extent of the request. The full
   * extent will be used in the block guard, and appear in
   * m_blocks_to_log_entries_map. The data buffer allocated for the WS is only
   * as long as the length of the bl here, which is the pattern that's repeated
   * in the image for the entire length of this WS. Read hits and flushing of
   * write sames are different than normal writes. */
  // 工厂同时接收逻辑范围和原始模式，后端据此分别计算脏量与占用。
  C_WriteSameRequestT *ws_req =
    m_builder->create_writesame_request(*this, now, std::move(ws_extents), std::move(bl),
                                        fadvise_flags, m_lock, m_perfcounter, on_finish);
  // 请求字节统计采用完整覆盖长度。
  m_perfcounter->inc(l_librbd_pwl_ws_bytes, ws_req->image_extents_summary.total_bytes);

  /* The lambda below will be called when the block guard for all
   * blocks affected by this write is obtained */
  GuardedRequestFunctionContext *guarded_ctx =
    new GuardedRequestFunctionContext([this, ws_req](GuardedRequestFunctionContext &guard_ctx) {
      // 保存整段范围的保护单元，不能只保护模式长度。
      ws_req->blockguard_acquired(guard_ctx);
      // 获得空间后由重复写请求创建携带模式长度的操作。
      alloc_and_dispatch_io_req(ws_req);
    });

  // 与普通写按镜像范围判定冲突。
  detain_guarded_request(ws_req, guarded_ctx, false);
}

// 在同一个受保护区间内先读后比较，完全相等才派发写。
template <typename I>
void AbstractWriteLog<I>::compare_and_write(Extents &&image_extents,
                                                  bufferlist&& cmp_bl,
                                                  bufferlist&& bl,
                                                  uint64_t *mismatch_offset,
                                                  int fadvise_flags,
                                                  Context *on_finish) {
  ldout(m_image_ctx.cct, 20) << dendl;

  utime_t now = ceph_clock_now();
  m_perfcounter->inc(l_librbd_pwl_cmp, 1);
  ceph_assert(m_initialized);

  /* A compare and write request is also a write request. We only allocate
   * resources and dispatch this write request if the compare phase
   * succeeds. */
  // 请求分别保存预期值、新值和首个差异位置的输出地址。
  C_WriteRequestT *cw_req =
    m_builder->create_comp_and_write_request(
        *this, now, std::move(image_extents), std::move(cmp_bl), std::move(bl),
        mismatch_offset, fadvise_flags, m_lock, m_perfcounter, on_finish);
  m_perfcounter->inc(l_librbd_pwl_cmp_bytes, cw_req->image_extents_summary.total_bytes);

  /* The lambda below will be called when the block guard for all
   * blocks affected by this write is obtained */
  GuardedRequestFunctionContext *guarded_ctx =
    new GuardedRequestFunctionContext([this, cw_req](GuardedRequestFunctionContext &guard_ctx) {
      // 在读取当前内容之前取得范围，并持有到失败退出或写入队。
      cw_req->blockguard_acquired(guard_ctx);

      // 读回调直接校验长度并比较内容，没有按读返回码单独分支。
      auto read_complete_ctx = new LambdaContext(
        [this, cw_req](int r) {
          ldout(m_image_ctx.cct, 20) << "name: " << m_image_ctx.name << " id: " << m_image_ctx.id
                                     << "cw_req=" << cw_req << dendl;

          /* Compare read_bl to cmp_bl to determine if this will produce a write */
          // 预期缓冲可以更长，但实际读回量必须等于所有请求段的总长度。
          ceph_assert(cw_req->read_bl.length() <= cw_req->cmp_bl.length());
          ceph_assert(cw_req->read_bl.length() == cw_req->image_extents_summary.total_bytes);
          bufferlist sub_cmp_bl;
          // 只比较与实际读长相同的前缀。
          sub_cmp_bl.substr_of(cw_req->cmp_bl, 0, cw_req->read_bl.length());
          // 全部相同才能沿普通写路径申请日志资源。
          if (sub_cmp_bl.contents_equal(cw_req->read_bl)) {
            /* Compare phase succeeds. Begin write */
            ldout(m_image_ctx.cct, 5) << " cw_req=" << cw_req << " compare matched" << dendl;
            // 记录比较成功并清零差异位置，保留原请求继续写入。
            cw_req->compare_succeeded = true;
            *cw_req->mismatch_offset = 0;
            /* Continue with this request as a write. Blockguard release and
             * user request completion handled as if this were a plain
             * write. */
            // 沿用已有范围单元，避免比较与写入之间插入重叠写。
            alloc_and_dispatch_io_req(cw_req);
          } else {
            /* Compare phase fails. Comp-and write ends now. */
            ldout(m_image_ctx.cct, 15) << " cw_req=" << cw_req << " compare failed" << dendl;
            /* Bufferlist doesn't tell us where they differed, so we'll have to determine that here */
            uint64_t bl_index = 0;
            // 比较接口只给出是否相等，失败后逐字节定位第一个差异。
            for (bl_index = 0; bl_index < sub_cmp_bl.length(); bl_index++) {
              // 首处不同即可结束，索引相对于拼接后的读缓冲。
              if (sub_cmp_bl[bl_index] != cw_req->read_bl[bl_index]) {
                ldout(m_image_ctx.cct, 15) << " cw_req=" << cw_req << " mismatch at " << bl_index << dendl;
                break;
              }
            }
            // 标记比较失败，使收尾路径跳过正常写入的工作。
            cw_req->compare_succeeded = false;
            *cw_req->mismatch_offset = bl_index;
            // 先向用户报告数据不匹配，随后内部完成不会再次通知用户。
            cw_req->complete_user_request(-EILSEQ);
            // 此次不再追加日志，立即放行同范围的等待者。
            cw_req->release_cell();
            // 用成功码结束内部请求，用户结果已由一次性通知固定为错误。
            cw_req->complete(0);
          }
        });

      /* Read phase of comp-and-write must read through PWL */
      // 复制区间供读阶段移动，原请求保留区间供比较成功后写入。
      Extents image_extents_copy = cw_req->image_extents;
      // 必须读取包含未回写日志覆盖的视图，直接读下层可能比较到旧数据。
      read(std::move(image_extents_copy), &cw_req->read_bl, cw_req->fadvise_flags, read_complete_ctx);
    });

  // 作为局部写请求排队，只有取得范围后才开始读。
  detain_guarded_request(cw_req, guarded_ctx, false);
}

// 无来源参数的刷新要求排空脏数据并刷新下层。
template <typename I>
void AbstractWriteLog<I>::flush(Context *on_finish) {
  internal_flush(false, on_finish);
}

// 失效同样先排空脏写，随后要求回收全部日志条目。
template <typename I>
void AbstractWriteLog<I>::invalidate(Context *on_finish) {
  internal_flush(true, on_finish);
}

// 向请求和日志操作提供所属镜像的运行上下文。
template <typename I>
CephContext *AbstractWriteLog<I>::get_context() {
  return m_image_ctx.cct;
}

// 在前台范围锁内尝试占用区间，冲突者由范围表保管。
template <typename I>
BlockGuardCell* AbstractWriteLog<I>::detain_guarded_request_helper(GuardedRequest &req)
{
  CephContext *cct = m_image_ctx.cct;
  BlockGuardCell *cell;

  // 释放后重新申请与新请求进入必须使用同一把外层锁。
  ceph_assert(ceph_mutex_is_locked_by_me(m_blockguard_lock));
  ldout(cct, 20) << dendl;

  // 返回零才获得可用单元，正值表示已排入冲突等待队列。
  int r = m_write_log_guard.detain(req.block_extent, &req, &cell);
  ceph_assert(r>=0);
  // 被挂起时不运行回调，等待持有者释放后再试。
  if (r > 0) {
    ldout(cct, 20) << "detaining guarded request due to in-flight requests: "
                   << "req=" << req << dendl;
    return nullptr;
  }

  ldout(cct, 20) << "in-flight request cell: " << cell << dendl;
  // 将立即取得的单元交给外层，避免在范围锁内执行请求。
  return cell;
}

// 屏障排队与普通范围冲突分开处理，屏障一到就挡住后续请求。
template <typename I>
BlockGuardCell* AbstractWriteLog<I>::detain_guarded_request_barrier_helper(
  GuardedRequest &req)
{
  BlockGuardCell *cell = nullptr;

  // 锁同时保护屏障标记、当前单元和等待队列。
  ceph_assert(ceph_mutex_is_locked_by_me(m_blockguard_lock));
  ldout(m_image_ctx.cct, 20) << dendl;

  // 已有屏障时即使请求互不重叠，也不能越过它进入范围表。
  if (m_barrier_in_progress) {
    // 记录屏障等待经历，按到达顺序保存请求及其回调。
    req.guard_ctx->state.queued = true;
    m_awaiting_barrier.push_back(req);
  } else {
    bool barrier = req.guard_ctx->state.barrier;
    // 先宣告屏障生效，防止等待范围期间被后到写穿过。
    if (barrier) {
      m_barrier_in_progress = true;
      req.guard_ctx->state.current_barrier = true;
    }
    // 只有未被前一屏障挡住的请求才参与范围冲突判断。
    cell = detain_guarded_request_helper(req);
    // 当前屏障可能尚未取得单元，后续重试成功时再补记。
    if (barrier) {
      /* Only non-null if the barrier acquires the guard now */
      m_barrier_cell = cell;
    }
  }

  return cell;
}

// 统一处理首次范围申请，立即获准的请求在锁外继续。
template <typename I>
void AbstractWriteLog<I>::detain_guarded_request(
  C_BlockIORequestT *request,
  GuardedRequestFunctionContext *guarded_ctx,
  bool is_barrier)
{
  BlockExtent extent;
  // 有请求时按区间摘要取覆盖范围，可能包括多段之间的空隙。
  if (request) {
    extent = request->image_extents_summary.block_extent();
  } else {
    // 内部刷新不传请求对象，使用全卷范围与所有在途写相交。
    extent = block_extent(whole_volume_extent());
  }
  // 将范围、回调及屏障身份一起交给等待路径保存。
  auto req = GuardedRequest(extent, guarded_ctx, is_barrier);
  BlockGuardCell *cell = nullptr;

  ldout(m_image_ctx.cct, 20) << dendl;
  {
    // 在同一临界区完成屏障检查与范围占用。
    std::lock_guard locker(m_blockguard_lock);
    cell = detain_guarded_request_barrier_helper(req);
  }
  // 空单元表示已排队，只有立即获准者才在当前线程继续。
  if (cell) {
    req.guard_ctx->cell = cell;
    // 锁外触发后续分配或刷新，允许回调再次操作范围表。
    req.guard_ctx->complete(0);
  }
}

// 释放前台范围并依序重试冲突者，必要时继续处理屏障后的队列。
template <typename I>
void AbstractWriteLog<I>::release_guarded_request(BlockGuardCell *released_cell)
{
  CephContext *cct = m_image_ctx.cct;
  WriteLogGuard::BlockOperations block_reqs;
  ldout(cct, 20) << "released_cell=" << released_cell << dendl;

  {
    // 释放和重新占用之间不允许新提交的请求插队。
    std::lock_guard locker(m_blockguard_lock);
    // 取回挂在该单元上的等待者，它们还可能与其他单元冲突。
    m_write_log_guard.release(released_cell, &block_reqs);

    // 每个等待者都重新检查整个范围，不能直接认定已经获准。
    for (auto &req : block_reqs) {
      // 保留发生过范围冲突的标记，与屏障排队标记分开。
      req.guard_ctx->state.detained = true;
      // 再次冲突时由范围表继续持有该请求。
      BlockGuardCell *detained_cell = detain_guarded_request_helper(req);
      // 仅给本轮成功占用范围的请求安排执行。
      if (detained_cell) {
        // 若本次获准的是此前受阻的屏障，补记其单元地址，该地址可能刚被释放并复用。
        if (req.guard_ctx->state.current_barrier) {
          /* The current barrier is acquiring the block guard, so now we know its cell */
          m_barrier_cell = detained_cell;
          /* detained_cell could be == released_cell here */
          ldout(cct, 20) << "current barrier cell=" << detained_cell << " req=" << req << dendl;
        }
        req.guard_ctx->cell = detained_cell;
        // 通过工作队列恢复等待者，避免在范围锁内直接执行请求。
        m_work_queue.queue(req.guard_ctx);
      }
    }

    // 这里只比较单元地址和屏障标记，地址复用时还需留意刚获准的屏障。
    if (m_barrier_in_progress && (released_cell == m_barrier_cell)) {
      ldout(cct, 20) << "current barrier released cell=" << released_cell << dendl;
      /* The released cell is the current barrier request */
      // 先清理旧屏障身份，下一次申请才可能建立新屏障。
      m_barrier_in_progress = false;
      m_barrier_cell = nullptr;
      /* Move waiting requests into the blockguard. Stop if there's another barrier */
      // 按队首重新提交，遇到下一道屏障后保留其后的请求。
      while (!m_barrier_in_progress && !m_awaiting_barrier.empty()) {
        auto &req = m_awaiting_barrier.front();
        ldout(cct, 20) << "submitting queued request to blockguard: " << req << dendl;
        // 重新经过屏障判断，让排队的刷新也能成为当前屏障。
        BlockGuardCell *detained_cell = detain_guarded_request_barrier_helper(req);
        // 已取得范围者移交后台队列，冲突者留在范围表中。
        if (detained_cell) {
          req.guard_ctx->cell = detained_cell;
          m_work_queue.queue(req.guard_ctx);
        }
        // 两种结果都已移交请求，可从屏障队列去掉这一项。
        m_awaiting_barrier.pop_front();
      }
    }
  }

  ldout(cct, 20) << "exit" << dendl;
}

// 从追加队首截取一批操作，避免多个新追加者同时取批。
template <typename I>
void AbstractWriteLog<I>::append_scheduled(GenericLogOperations &ops, bool &ops_remain,
                                         bool &appending)
{
  // 每轮最多取一个同步点写数上限对应的操作量。
  const unsigned long int OPS_APPENDED = MAX_WRITES_PER_SYNC_POINT;
  {
    // 在主锁内同时检查追加者身份和队列，避免重复领取。
    std::lock_guard locker(m_lock);
    // 本调用尚未成为追加者而全局已有追加者时让出。
    if (!appending && m_appending) {
      /* Another thread is appending */
      ldout(m_image_ctx.cct, 15) << "Another thread is appending" << dendl;
      return;
    }
    // 队列非空才占用追加资格，空队列不产生批次。
    if (m_ops_to_append.size()) {
      // 分别标记本调用和日志实例已进入追加阶段。
      appending = true;
      m_appending = true;
      auto last_in_batch = m_ops_to_append.begin();
      unsigned int ops_to_append = m_ops_to_append.size();
      // 超出单批上限时将剩余操作留在原队列。
      if (ops_to_append > OPS_APPENDED) {
        ops_to_append = OPS_APPENDED;
      }
      // 定位半开区间的末端，按队首顺序转移链表节点。
      std::advance(last_in_batch, ops_to_append);
      ops.splice(ops.end(), m_ops_to_append, m_ops_to_append.begin(), last_in_batch);
      // 表示调用方可再次检查，不保证本次截取后仍有剩余。
      ops_remain = true; /* Always check again before leaving */
      ldout(m_image_ctx.cct, 20) << "appending " << ops.size() << ", remain "
                                 << m_ops_to_append.size() << dendl;
    }
  }
}

// 将同一请求拆出的多段操作按原序移交后端追加队列。
template <typename I>
void AbstractWriteLog<I>::schedule_append(GenericLogOperationsVector &ops, C_BlockIORequestT *req)
{
  // 复制共享指针到可拼接的链表，底层条目仍由各方共享。
  GenericLogOperations to_append(ops.begin(), ops.end());

  // 后端负责把操作入队，并在适当时机释放请求范围。
  schedule_append_ops(to_append, req);
}

// 将单条日志操作封装为与批量追加相同的输入形式。
template <typename I>
void AbstractWriteLog<I>::schedule_append(GenericLogOperationSharedPtr op, C_BlockIORequestT *req)
{
  GenericLogOperations to_append { op };

  // 同步点操作可以不传请求，完成通知由同步点等待链负责。
  schedule_append_ops(to_append, req);
}

/*
 * Complete a set of write ops with the result of append_op_entries.
 */
// SSD 更新池根后调用这里，将本地追加完成的操作移交回写路径。
template <typename I>
void AbstractWriteLog<I>::complete_op_log_entries(GenericLogOperations &&ops,
                                                    const int result)
{
  GenericLogEntries dirty_entries;
  ldout(m_image_ctx.cct, 20) << __func__ << ": completing" << dendl;
  // 按批次顺序逐个发布，先更新条目再触发操作完成通知。
  for (auto &op : ops) {
    utime_t now = ceph_clock_now();
    auto log_entry = op->get_log_entry();
    // 此标记表示本地追加完成，下层回写有独立状态。
    log_entry->completed = true;
    // 只有改变镜像内容的操作需要排入脏队列。
    if (op->is_writing_op()) {
      // 更新所属同步点的写完成进度，保留条目供回写。
      op->mark_log_entry_completed();
      dirty_entries.push_back(log_entry);
    }
    // 有数据的写条目可让后端释放内存副本，后续命中仍能读本地池。
    if (log_entry->is_write_entry()) {
      release_ram(log_entry);
    }
    {
      // 在主锁内把本轮新增的脏条目接到队尾，避免与后台取批交错。
      std::lock_guard locker(m_lock);
      m_dirty_log_entries.splice(m_dirty_log_entries.end(), dirty_entries);
    }
    // 解锁后传递追加结果，操作回调可能再进入日志请求路径。
    op->complete(result);
    m_perfcounter->tinc(l_librbd_pwl_log_op_dis_to_app_t,
                        op->log_append_start_time - op->dispatch_time);
    m_perfcounter->tinc(l_librbd_pwl_log_op_dis_to_cmp_t, now - op->dispatch_time);
    m_perfcounter->hinc(l_librbd_pwl_log_op_dis_to_cmp_t_hist,
                        utime_t(now - op->dispatch_time).to_nsec(),
                        log_entry->ram_entry.write_bytes);
    utime_t app_lat = op->log_append_comp_time - op->log_append_start_time;
    m_perfcounter->tinc(l_librbd_pwl_log_op_app_to_appc_t, app_lat);
    m_perfcounter->hinc(l_librbd_pwl_log_op_app_to_appc_t_hist, app_lat.to_nsec(),
                      log_entry->ram_entry.write_bytes);
    m_perfcounter->tinc(l_librbd_pwl_log_op_app_to_cmp_t, now - op->log_append_start_time);
  }
  // New entries may be flushable
  {
    // 批内状态均已更新，再持主锁请求后台检查可回写条目。
    std::lock_guard locker(m_lock);
    wake_up();
  }
}

/**
 * Dispatch as many deferred writes as possible
 */
// 按队首顺序重试资源分配，连续成功时把前一笔派发交给工作队列。
template <typename I>
void AbstractWriteLog<I>::dispatch_deferred_writes(void)
{
  // 区分仍留在队首的候选与已摘下但尚未派发的请求。
  C_BlockIORequestT *front_req = nullptr;     /* req still on front of deferred list */
  C_BlockIORequestT *allocated_req = nullptr; /* req that was allocated, and is now off the list */
  bool allocated = false; /* front_req allocate succeeded */
  bool cleared_dispatching_flag = false;

  /* If we can't become the dispatcher, we'll exit */
  {
    // 主锁内检查等待队列并选出唯一消费者。
    std::lock_guard locker(m_lock);
    // 已有人消费或没有等待者时无需启动第二轮重试。
    if (m_dispatching_deferred_ops ||
        !m_deferred_ios.size()) {
      return;
    }
    // 在释放主锁前登记消费者，避免新入队线程也开始分配。
    m_dispatching_deferred_ops = true;
  }

  /* There are ops to dispatch, and this should be the only thread dispatching them */
  {
    // 跨多次释放主锁的分配过程保持消费互斥，入队者仍可使用主锁。
    std::lock_guard deferred_dispatch(m_deferred_dispatch_lock);
    // 每轮先结算上一次分配，再查看新的队首。
    do {
      {
        // 取队首和摘除成功项都要与并发入队串行化。
        std::lock_guard locker(m_lock);
        ceph_assert(m_dispatching_deferred_ops);
        // 上轮成功时才从队列移走候选，失败者必须留在原位。
        if (allocated) {
          /* On the 2..n-1 th time we get lock, front_req->alloc_resources() will
           * have succeeded, and we'll need to pop it off the deferred ops list
           * here. */
          ceph_assert(front_req);
          ceph_assert(!allocated_req);
          // 把已取得资源的请求转交待派发变量，清空本轮候选状态。
          m_deferred_ios.pop_front();
          allocated_req = front_req;
          front_req = nullptr;
          allocated = false;
        }
        ceph_assert(!allocated);
        // 候选仍在且未分配说明队首受阻，不跳过它尝试后面的请求。
        if (!allocated && front_req) {
          /* front_req->alloc_resources() failed on the last iteration.
           * We'll stop dispatching. */
          // 请求后台尝试回收或回写，保留队首供下次重试。
          wake_up();
          front_req = nullptr;
          ceph_assert(!cleared_dispatching_flag);
          // 放弃本轮消费者身份，允许后续触发者接手。
          m_dispatching_deferred_ops = false;
          cleared_dispatching_flag = true;
        } else {
          ceph_assert(!front_req);
          // 若还有候选，只取指针，分配结果确定前不出队。
          if (m_deferred_ios.size()) {
            /* New allocation candidate */
            front_req = m_deferred_ios.front();
          } else {
            ceph_assert(!cleared_dispatching_flag);
            // 队列已空，在主锁内交还消费者资格。
            m_dispatching_deferred_ops = false;
            cleared_dispatching_flag = true;
          }
        }
      }
      /* Try allocating for front_req before we decide what to do with allocated_req
       * (if any) */
      // 主锁外调用分配接口，后端检查容量时会自行获取主锁。
      if (front_req) {
        ceph_assert(!cleared_dispatching_flag);
        // 结果留到下一轮持锁时决定是否出队。
        allocated = front_req->alloc_resources();
      }
      // 下一笔也成功时异步派发前一笔，为下轮摘取腾出位置。
      if (allocated_req && front_req && allocated) {
        /* Push dispatch of the first allocated req to a wq */
        // 捕获已出队请求，后续循环不再负责它的派发。
        m_work_queue.queue(new LambdaContext(
          [allocated_req](int r) {
            allocated_req->dispatch();
          }), 0);
        // 队列已接管该请求，退出循环时不能重复派发。
        allocated_req = nullptr;
      }
      ceph_assert(!(allocated_req && front_req && allocated));

      /* Continue while we're still considering the front of the deferred ops list */
    // 队列耗尽或首次分配受阻都会清空候选并停止循环。
    } while (front_req);
    ceph_assert(!allocated);
  }
  ceph_assert(cleared_dispatching_flag);

  /* If any deferred requests were allocated, the last one will still be in allocated_req */
  // 最后一笔成功请求留到消费锁释放后直接派发。
  if (allocated_req) {
    allocated_req->dispatch();
  }
}

/**
 * Attempts to allocate log resources for a write. Write is dispatched if
 * resources are available, or queued if they aren't.
 */
// 为已获范围的请求申请日志资源，暂时不足时保留请求等待重试。
template <typename I>
void AbstractWriteLog<I>::alloc_and_dispatch_io_req(C_BlockIORequestT *req)
{
  bool dispatch_here = false;

  {
    /* If there are already deferred writes, queue behind them for resources */
    {
      // 在主锁内查看是否已有等待者，普通新请求应排在它们之后。
      std::lock_guard locker(m_lock);
      dispatch_here = m_deferred_ios.empty();
      // Only flush req's total_bytes is the max uint64
      // 先用全卷长度哨兵识别刷新，再判断是否为内部补建的刷新。
      if (req->image_extents_summary.total_bytes ==
          std::numeric_limits<uint64_t>::max() &&
          static_cast<C_FlushRequestT *>(req)->internal == true) {
        // 内部同步点可直接尝试分配，避免被依赖其推进的写挡住。
        dispatch_here = true;
      }
    }
    // 没有排队约束时才尝试让后端预留空间。
    if (dispatch_here) {
      dispatch_here = req->alloc_resources();
    }
    // 获得全部资源后直接派发，后续完成由请求自身负责。
    if (dispatch_here) {
      ldout(m_image_ctx.cct, 20) << "dispatching" << dendl;
      req->dispatch();
    } else {
      // 记录资源等待经历，区别于此前的范围等待。
      req->deferred();
      {
        // 主锁内将未获资源的请求接到队尾，保留原有范围单元。
        std::lock_guard locker(m_lock);
        m_deferred_ios.push_back(req);
      }
      ldout(m_image_ctx.cct, 20) << "deferred IOs: " << m_deferred_ios.size() << dendl;
      // 入队后立即重试，覆盖检查与排队之间已有空间释放的情况。
      dispatch_deferred_writes();
    }
  }
}

// 在主锁内复核空间上限，成功后分别计入分配量、载荷量和脏范围。
template <typename I>
bool AbstractWriteLog<I>::check_allocation(
    C_BlockIORequestT *req, uint64_t bytes_cached, uint64_t bytes_dirtied,
    uint64_t bytes_allocated) {
  bool alloc_succeeds = true;
  bool no_space = false;
  {
    // 第一次检查只筛掉当下已知放不下的请求，不预留空间。
    std::lock_guard locker(m_lock);
    /* Don't attempt buffer allocate if we've exceeded the "full" threshold */
    // 比较的是含对齐和控制块开销的新增分配量，恰好等于上限仍允许。
    if (m_bytes_allocated + bytes_allocated > m_bytes_allocated_cap) {
      ldout(m_image_ctx.cct, 20) << "Waiting for allocation cap (cap="
                                 << m_bytes_allocated_cap
                                 << ", allocated=" << m_bytes_allocated
                                 << ") in write [" << *req << "]" << dendl;
      alloc_succeeds = false;
      // 标记需要回收旧条目，供后面的后台调度判断。
      no_space = true; /* Entries must be retired */
    }
  }

  // 通过初筛后仍需重新取锁，期间其他请求可能已经占用空间。
  if (alloc_succeeds) {
    std::unique_lock locker(m_lock);
    // 复查和记账不可拆开，否则两个请求可能同时使用同一份额度。
    if (m_bytes_allocated_cap >= m_bytes_allocated + bytes_allocated) {
      // 重复写的实际分配、模式长度和覆盖字节数可能各不相同。
      m_bytes_allocated += bytes_allocated;
      m_bytes_cached += bytes_cached;
      m_bytes_dirty += bytes_dirtied;
      // 仅在首次新增脏字节使缓存由干净转脏时发布状态变化。
      if (m_cache_state->clean && bytes_dirtied > 0) {
        m_cache_state->clean = false;
        // 先把本次预留计入快照，再由写状态调用释放主锁。
        update_image_cache_state();
        write_image_cache_state(locker);
      }
    } else {
      // 复查失败不做记账，也没有设置初筛的空间不足标记。
      alloc_succeeds = false;
    }
  }

  // 只有初筛确认空间不足时才记录失败并促使后端加快回收。
  if (!alloc_succeeds && no_space) {
    /* Expedite flushing and/or retiring */
    std::lock_guard locker(m_lock);
    // 后台选取回收批次时会检查自上次回收以来是否发生过失败。
    m_alloc_failed_since_retire = true;
    m_last_alloc_fail = ceph_clock_now();
  }

  // 返回假让调用方保留请求，当前没有给用户报告空间错误。
  return alloc_succeeds;
}

// 创建无数据载荷的全卷刷新请求，完成归属由传入回调决定。
template <typename I>
C_FlushRequest<AbstractWriteLog<I>>* AbstractWriteLog<I>::make_flush_req(Context *on_finish) {
  utime_t flush_begins = ceph_clock_now();
  bufferlist bl;
  // 从零开始的最大长度既覆盖全卷，也供分配路径识别刷新。
  auto *flush_req =
    new C_FlushRequestT(*this, flush_begins, Extents({whole_volume_extent()}),
                        std::move(bl), 0, m_lock, m_perfcounter, on_finish);

  return flush_req;
}

// 合并并发唤醒，把回收、重试和回写交给同一后台任务。
template <typename I>
void AbstractWriteLog<I>::wake_up() {
  CephContext *cct = m_image_ctx.cct;
  // 检查及设置唤醒标记必须与后端结束一轮工作时的清理互斥。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 关闭已禁止调度时不能再创建引用本日志的任务。
  if (!m_wake_up_enabled) {
    // wake_up is disabled during shutdown after flushing completes
    ldout(m_image_ctx.cct, 6) << "deferred processing disabled" << dendl;
    return;
  }

  // 已有任务且已记下再次检查的需求，无需重复登记。
  if (m_wake_up_requested && m_wake_up_scheduled) {
    return;
  }

  ldout(cct, 20) << dendl;

  /* Wake-up can be requested while it's already scheduled */
  // 即使任务正在执行也保留重查标记，供后端循环末尾读取。
  m_wake_up_requested = true;

  /* Wake-up cannot be scheduled if it's already scheduled */
  // 已经排队或运行时，只更新请求标记而不再创建任务。
  if (m_wake_up_scheduled) {
    return;
  }
  // 先登记任务存在，再排队，避免另一线程重复调度。
  m_wake_up_scheduled = true;
  m_async_process_work++;
  // 在移交队列之前计入关闭等待范围。
  m_async_op_tracker.start_op();
  m_work_queue.queue(new LambdaContext(
    [this](int r) {
      // 后端决定本轮回收和回写的次序，并处理执行期间的新唤醒。
      process_work();
      // 后台流程返回后结束本次跟踪，另行排队的操作独立计数。
      m_async_op_tracker.finish_op();
      m_async_process_work--;
    }), 0);
}

// 判断脏队首能否加入当前回写批次，兼顾代际顺序和并发压力。
template <typename I>
bool AbstractWriteLog<I>::can_flush_entry(std::shared_ptr<GenericLogEntry> log_entry) {
  CephContext *cct = m_image_ctx.cct;

  ldout(cct, 20) << "" << dendl;
  // 选取和更新在途计数共用主锁，防止两个批次依据同一旧额度放行。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 失效阶段直接放行候选，跳过正常代号与额度判断。
  if (m_invalidating) {
    return true;
  }

  /* For OWB we can flush entries with the same sync gen number (write between
   * aio_flush() calls) concurrently. Here we'll consider an entry flushable if
   * its sync gen number is <= the lowest sync gen number carried by all the
   * entries currently flushing.
   *
   * If the entry considered here bears a sync gen number lower than a
   * previously flushed entry, the application had to have submitted the write
   * bearing the higher gen number before the write with the lower gen number
   * completed. So, flushing these concurrently is OK.
   *
   * If the entry considered here bears a sync gen number higher than a
   * currently flushing entry, the write with the lower gen number may have
   * completed to the application before the write with the higher sync gen
   * number was submitted, and the application may rely on that completion
   * order for volume consistency. In this case the entry will not be
   * considered flushable until all the entries bearing lower sync gen numbers
   * finish flushing.
   */

  // 仍有回写时不放行更高代，同代或更低代还须通过条目自身检查。
  if (m_flush_ops_in_flight &&
      (log_entry->ram_entry.sync_gen_number > m_lowest_flushing_sync_gen)) {
    return false;
  }

  // 写条目须追加完成，此外还需有独立序号或已完成的所属同步点。
  return (log_entry->can_writeback() &&
         // 两个限制比较的是加入候选前的在途值，等于上限仍可通过。
         (m_flush_ops_in_flight <= IN_FLIGHT_FLUSH_WRITE_LIMIT) &&
         (m_flush_bytes_in_flight <= IN_FLIGHT_FLUSH_BYTES_LIMIT));
}

// 单独为下层回写申请范围，防止重叠数据同时写往镜像。
template <typename I>
void AbstractWriteLog<I>::detain_flush_guard_request(std::shared_ptr<GenericLogEntry> log_entry,
						     GuardedRequestFunctionContext *guarded_ctx) {
  ldout(m_image_ctx.cct, 20) << dendl;

  BlockExtent extent;
  // 同步点按全卷保护，写类条目按自身镜像范围保护。
  if (log_entry->is_sync_point()) {
    extent = block_extent(whole_volume_extent());
  } else {
    // 使用条目记录的逻辑覆盖范围，重复写也覆盖整段。
    extent = log_entry->ram_entry.block_extent();
  }

  // 使用独立回写范围表，无需进入前台屏障等待队列。
  auto req = GuardedRequest(extent, guarded_ctx, false);
  BlockGuardCell *cell = nullptr;

  {
    // 与完成回调释放和重试等待者共用回写范围锁。
    std::lock_guard locker(m_flush_guard_lock);
    m_flush_guard.detain(req.block_extent, &req, &cell);
  }
  // 只有立即取得单元的回调才排队，冲突者由释放路径恢复。
  if (cell) {
    req.guard_ctx->cell = cell;
    // 转交镜像工作队列，避免调用方仍持有日志锁时内联回写。
    m_image_ctx.op_work_queue->queue(req.guard_ctx, 0);
  }
}

// 为每条回写串联两个回调，先释放范围并刷新下层，再结算脏量。
template <typename I>
Context* AbstractWriteLog<I>::construct_flush_entry(std::shared_ptr<GenericLogEntry> log_entry,
                                                      bool invalidating) {
  ldout(m_image_ctx.cct, 20) << "" << dendl;

  /* Flush write completion action */
  // 起点保留到最终回调，涵盖成功写入后的下层刷新等待。
  utime_t writeback_start_time = ceph_clock_now();
  Context *ctx = new LambdaContext(
    [this, log_entry, writeback_start_time, invalidating](int r) {
      utime_t writeback_comp_time = ceph_clock_now();
      m_perfcounter->tinc(l_librbd_pwl_writeback_latency,
                          writeback_comp_time - writeback_start_time);
      {
        // 主锁内一并更新脏队列、同步代和在途额度。
        std::lock_guard locker(m_lock);
        // 写入或随后刷新失败都保留脏字节，不推进同步代。
        if (r < 0) {
          lderr(m_image_ctx.cct) << "failed to flush log entry"
                                 << cpp_strerror(r) << dendl;
          // 失败条目放回队首等待重试，排空流程仍需等待它成功。
          m_dirty_log_entries.push_front(log_entry);
        } else {
          // 成功才扣除该条目影响的逻辑字节数，并检查不会下溢。
          ceph_assert(m_bytes_dirty >= log_entry->bytes_dirty());
          log_entry->set_flushed(true);
          m_bytes_dirty -= log_entry->bytes_dirty();
          // 将回写完成计入所属同步点，尝试推进连续完成的代号。
          sync_point_writer_flushed(log_entry->get_sync_point_entry());
          ldout(m_image_ctx.cct, 20) << "flushed: " << log_entry
                                     << " invalidating=" << invalidating
                                     << dendl;
        }
        // 无论本次成功还是重排，都归还本次占用的操作数和字节额度。
        m_flush_ops_in_flight -= 1;
        // 归还量按选批时登记的镜像覆盖字节计算。
        m_flush_bytes_in_flight -= log_entry->ram_entry.write_bytes;
        // 让后台重新检查重试项、后续代及排空等待者。
        wake_up();
      }
    });
  /* Flush through lower cache before completing */
  // 交给后端的是外层回调，它先处理本次下层写的结果。
  ctx = new LambdaContext(
    [this, ctx, log_entry](int r) {
      {

        WriteLogGuard::BlockOperations block_reqs;
	BlockGuardCell *detained_cell = nullptr;

	// 回写范围锁覆盖释放和全部等待者重试，避免新回写插入。
	std::lock_guard locker{m_flush_guard_lock};
	// 写阶段结束即可释放范围，此时尚未取得下层刷新结果。
	m_flush_guard.release(log_entry->m_cell, &block_reqs);

	// 逐个重新申请完整范围，仍有冲突者继续等待其他单元释放。
	for (auto &req : block_reqs) {
	  m_flush_guard.detain(req.block_extent, &req, &detained_cell);
	  // 成功取得新单元的等待者才可转交镜像队列。
	  if (detained_cell) {
	    req.guard_ctx->cell = detained_cell;
	    // 仅排队恢复，避免在回写范围锁内直接调用后端。
	    m_image_ctx.op_work_queue->queue(req.guard_ctx, 0);
	  }
        }
      }

      // 下层写已失败时跳过额外刷新，直接将原错误交给重排逻辑。
      if (r < 0) {
        lderr(m_image_ctx.cct) << "failed to flush log entry"
                               << cpp_strerror(r) << dendl;
        ctx->complete(r);
      } else {
        // 写阶段成功仍需等待下层刷新，最终回调按其结果决定是否扣减脏量。
        m_image_writeback.aio_flush(io::FLUSH_SOURCE_WRITEBACK, ctx);
      }
    });
  return ctx;
}

// 从脏队首选取一批可回写条目，队列和在途操作都排空后唤醒等待者。
template <typename I>
void AbstractWriteLog<I>::process_writeback_dirty_entries() {
  CephContext *cct = m_image_ctx.cct;
  bool all_clean = false;
  int flushed = 0;
  bool has_write_entry = false;
  bool need_update_state = false;

  ldout(cct, 20) << "Look for dirty entries" << dendl;
  {
    // 延迟容器比两把锁更早构造，使其回调在解锁后运行。
    DeferredContexts post_unlock;
    GenericLogEntries entries_to_flush;

    // 先持读者共享锁阻止回收和关闭切换，再持主锁修改队列与计数。
    std::shared_lock entry_reader_locker(m_entry_reader_lock);
    std::lock_guard locker(m_lock);
    // 每轮选批数量有上限，单条还需通过代号和在途额度检查。
    while (flushed < IN_FLIGHT_FLUSH_WRITE_LIMIT) {
      // 关闭标记生效后停止提取新条目，只观察既有回写是否结束。
      if (m_shutting_down) {
        ldout(cct, 5) << "Flush during shutdown suppressed" << dendl;
        /* Do flush complete only when all flush ops are finished */
        all_clean = !m_flush_ops_in_flight;
        break;
      }
      // 队列为空也可能仍有已取出而未完成的操作。
      if (m_dirty_log_entries.empty()) {
        ldout(cct, 20) << "Nothing new to flush" << dendl;
        /* Do flush complete only when all flush ops are finished */
        all_clean = !m_flush_ops_in_flight;
        // 队列和在途数同时为空才把脏状态切换为干净。
        if (!m_cache_state->clean && all_clean) {
          m_cache_state->clean = true;
          // 锁内刷新快照，记录本轮解锁后需要提交状态更新。
          update_image_cache_state();
          need_update_state = true;
        }
        break;
      }

      // 始终检查最老待写条目，不能越过受阻的队首。
      auto candidate = m_dirty_log_entries.front();
      bool flushable = can_flush_entry(candidate);
      // 允许回写后才把候选移入本轮批次。
      if (flushable) {
        entries_to_flush.push_back(candidate);
        flushed++;
        // 批中只要出现数据写，SSD 后端就需要准备读取载荷。
        if (!has_write_entry)
          has_write_entry = candidate->is_write_entry();
        // 选中的条目由在途计数跟踪，不再留在待选队列。
        m_dirty_log_entries.pop_front();

	// To track candidate, we should add m_flush_ops_in_flight in here
	{
	  // 首笔确定本轮代号下界，更低代加入时再下调。
	  if (!m_flush_ops_in_flight ||
	      (candidate->ram_entry.sync_gen_number < m_lowest_flushing_sync_gen)) {
	    m_lowest_flushing_sync_gen = candidate->ram_entry.sync_gen_number;
	  }
	  // 提交前即占用额度，防止等待后端读取时被误判为排空。
	  m_flush_ops_in_flight += 1;
	  /* For write same this is the bytes affected by the flush op, not the bytes transferred */
	  // 重复写按覆盖范围计入压力，不能只计一次模式长度。
	  m_flush_bytes_in_flight += candidate->ram_entry.write_bytes;
	}
      } else {
        ldout(cct, 20) << "Next dirty entry isn't flushable yet" << dendl;
        // 队首暂不满足条件，等完成回调再次唤醒。
        break;
      }
    }

    // 后端按是否需要载荷构造回写，并可将工作推迟到两把锁释放后。
    construct_flush_entries(entries_to_flush, post_unlock, has_write_entry);
  }
  // 仅在本轮发生干净状态切换时提交元数据更新。
  if (need_update_state) {
    // 重新获取主锁序列化当前状态，提交时由状态对象解锁。
    std::unique_lock locker(m_lock);
    write_image_cache_state(locker);
  }

  // 达到本轮排空条件时取出等待者，让它们自行复查状态。
  if (all_clean) {
    /* All flushing complete, drain outside lock */
    Contexts flush_contexts;
    {
      // 在主锁内交换列表，之后登记的等待者留给下一轮。
      std::lock_guard locker(m_lock);
      flush_contexts.swap(m_flush_complete_contexts);
    }
    // 锁外完成整批回调，允许回调重新取得主锁。
    finish_contexts(m_image_ctx.cct, flush_contexts, 0);
  }
}

/* If the specified SyncPointLogEntry is considered flushed, the log is updated
 * to reflect this. */
// 沿同步点链推进连续回写边界，避免后完成的旧代使进度倒退。
template <typename I>
void AbstractWriteLog<I>::handle_flushed_sync_point(std::shared_ptr<SyncPointLogEntry> log_entry)
{
  // 写回计数、前驱标志和后继链接都在主锁内核对。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  ceph_assert(log_entry);

  // 本代写尽数回写、同步点已追加、前驱已回写且存在后继时才推进。
  if ((log_entry->writes_flushed == log_entry->writes) &&
      log_entry->completed && log_entry->prior_sync_point_flushed &&
      log_entry->next_sync_point_entry) {
    ldout(m_image_ctx.cct, 20) << "All writes flushed up to sync point="
                               << *log_entry << dendl;
    // 先向后继传递前驱完成状态，允许它继续检查自身条件。
    log_entry->next_sync_point_entry->prior_sync_point_flushed = true;
    /* Don't move the flushed sync gen num backwards. */
    // 只向前推进内存中的已回写代号，池根更新由后端另行完成。
    if (m_flushed_sync_gen < log_entry->ram_entry.sync_gen_number) {
      m_flushed_sync_gen = log_entry->ram_entry.sync_gen_number;
    }
    // 下一代检查将跨线程执行，关闭必须等它结束。
    m_async_op_tracker.start_op();
    m_work_queue.queue(new LambdaContext(
      // 将后继引用移入队列回调，断开当前条目到后继的强引用。
      [this, next = std::move(log_entry->next_sync_point_entry)](int r) {
        {
          // 回调重新取得主锁，使用执行时的计数检查下一代。
          std::lock_guard locker(m_lock);
          handle_flushed_sync_point(std::move(next));
        }
        // 本轮检查结束后撤销跟踪，若继续推进已有新的在途登记。
        m_async_op_tracker.finish_op();
      }));
  }
}

// 一条写成功回写后更新所属代，并检查能否推进整体进度。
template <typename I>
void AbstractWriteLog<I>::sync_point_writer_flushed(std::shared_ptr<SyncPointLogEntry> log_entry)
{
  // 与其他写完成回调串行累加，避免遗漏最后一条完成事件。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  ceph_assert(log_entry);
  // 此计数只在回写成功时增长，重试期间保持原值。
  log_entry->writes_flushed++;

  /* If this entry might be completely flushed, look closer */
  // 本代所有写都回写且同步点自身已完成，才值得检查前驱。
  if ((log_entry->writes_flushed == log_entry->writes) && log_entry->completed) {
    ldout(m_image_ctx.cct, 15) << "All writes flushed for sync point="
                               << *log_entry << dendl;
    // 交给链式判断决定能否更新连续回写边界。
    handle_flushed_sync_point(log_entry);
  }
}

/* Make a new sync point and flush the previous during initialization, when there may or may
 * not be a previous sync point */
// 恢复中按需补建同步点，首个同步点没有需要封闭的前驱。
template <typename I>
void AbstractWriteLog<I>::init_flush_new_sync_point(DeferredContexts &later) {
  // 仅在主锁保护的池初始化阶段使用，运行期换代另有入口。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  ceph_assert(!m_initialized); /* Don't use this after init */

  // 首次创建只分配新代，不产生空的前驱刷新。
  if (!m_current_sync_point) {
    /* First sync point since start */
    new_sync_point(later);
  } else {
    // 已补过同步点时为上一代安排内部刷新，回调延至恢复结束。
    flush_new_sync_point(nullptr, later);
  }
}

/**
 * Begin a new sync point
 */
// 在主锁内切换开放代，并连接前后代的追加依赖。
template <typename I>
void AbstractWriteLog<I>::new_sync_point(DeferredContexts &later) {
  CephContext *cct = m_image_ctx.cct;
  // 保存旧代的共享引用，替换当前指针后仍需建立前驱关系。
  std::shared_ptr<SyncPoint> old_sync_point = m_current_sync_point;
  std::shared_ptr<SyncPoint> new_sync_point;
  ldout(cct, 20) << dendl;

  // 请求选择所属同步代也使用主锁，不能看到只更新了一半的边界。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  /* The first time this is called, if this is a newly created log,
   * this makes the first sync gen number we'll use 1. On the first
   * call for a re-opened log m_current_sync_gen will be the highest
   * gen number from all the sync point entries found in the re-opened
   * log, and this advances to the next sync gen number. */
  // 新池从第一代开始，旧池则从恢复出的最大代号继续。
  ++m_current_sync_gen;

  // 每一代拥有独立的日志条目和完成汇总器。
  new_sync_point = std::make_shared<SyncPoint>(m_current_sync_gen, cct);
  // 此后的写从当前指针取得新代，旧代不再接收新的写操作。
  m_current_sync_point = new_sync_point;

  /* If this log has been re-opened, old_sync_point will initially be
   * nullptr, but m_current_sync_gen may not be zero. */
  // 重开时即使代号非零，也可能没有运行中的前驱对象。
  if (old_sync_point) {
    // 记录前驱最终序号，并在它尚未开始追加时挂接等待关系。
    new_sync_point->setup_earlier_sync_point(old_sync_point, m_last_op_sequence_num);
    m_perfcounter->hinc(l_librbd_pwl_syncpoint_hist,
                        old_sync_point->log_entry->writes,
                        old_sync_point->log_entry->bytes);
    /* This sync point will acquire no more sub-ops. Activation needs
     * to acquire m_lock, so defer to later*/
    // 旧代已不再增加子操作，延后激活以免完成回调重入主锁。
    later.add(new LambdaContext(
      [old_sync_point](int r) {
        // 前序操作已全部完成时，激活即可同步触发下一阶段。
        old_sync_point->prior_persisted_gather_activate();
      }));
  }

  // 将新代前序操作的汇总结果接到该代持久化等待链。
  new_sync_point->prior_persisted_gather_set_finisher();

  if (old_sync_point) {
    ldout(cct,6) << "new sync point = [" << *m_current_sync_point
                 << "], prior = [" << *old_sync_point << "]" << dendl;
  } else {
    ldout(cct,6) << "first sync point = [" << *m_current_sync_point
                 << "]" << dendl;
  }
}

// 封闭当前代并安排追加旧同步点，刷新请求等待的是旧代的持久化通知。
template <typename I>
void AbstractWriteLog<I>::flush_new_sync_point(C_FlushRequestT *flush_req,
                                                 DeferredContexts &later) {
  // 在主锁内完成换代和等待者登记，再由外层解锁后启动汇总。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 自动换代没有外部刷新请求，需自建请求并纳入关闭等待范围。
  if (!flush_req) {
    m_async_null_flush_finish++;
    // 在安排任何可能完成的回调前登记内部刷新。
    m_async_op_tracker.start_op();
    Context *flush_ctx = new LambdaContext([this](int r) {
      // 内部请求无外部结果接收者，完成时归还跟踪计数。
      m_async_null_flush_finish--;
      m_async_op_tracker.finish_op();
    });
    // 将计数收尾回调绑定到全卷刷新请求。
    flush_req = make_flush_req(flush_ctx);
    // 标为内部请求，使其在分配资源时可越过普通等待队列。
    flush_req->internal = true;
  }

  /* Add a new sync point. */
  // 先切换开放代，使之后到达的写不再加入本次刷新。
  new_sync_point(later);
  // 待追加的对象是新同步点指向的前驱。
  std::shared_ptr<SyncPoint> to_append = m_current_sync_point->earlier_sync_point;
  ceph_assert(to_append);

  /* This flush request will append/persist the (now) previous sync point */
  // 请求派发时将用该指针构造同步点日志操作。
  flush_req->to_append = to_append;

  /* When the m_sync_point_persist Gather completes this sync point can be
   * appended.  The only sub for this Gather is the finisher Context for
   * m_prior_log_entries_persisted, which records the result of the Gather in
   * the sync point, and completes. TODO: Do we still need both of these
   * Gathers?*/
  // 汇总器就绪只表示可以尝试追加，回调不以参数 r 决定是否派发。
  Context * ctx = new LambdaContext([this, flush_req](int r) {
    ldout(m_image_ctx.cct, 20) << "Flush req=" << flush_req
                               << " sync point =" << flush_req->to_append
                               << ". Ready to persist." << dendl;
    // 同步点仍需取得日志空间，资源不足时可能延迟派发。
    alloc_and_dispatch_io_req(flush_req);
  });
  // 先装好就绪回调，再允许汇总器触发。
  to_append->persist_gather_set_finisher(ctx);

  /* The m_sync_point_persist Gather has all the subs it will ever have, and
   * now has its finisher. If the sub is already complete, activation will
   * complete the Gather. The finisher will acquire m_lock, so we'll activate
   * this when we release m_lock.*/
  // 解锁后才激活，避免同步完成路径重新申请主锁。
  later.add(new LambdaContext([to_append](int r) {
    to_append->persist_gather_activate();
  }));

  /* The flush request completes when the sync point persists */
  // 登记最终等待者，操作追加完成时由同步点操作统一通知。
  to_append->add_in_on_persisted_ctxs(flush_req);
}

// 判断本次刷新需要创建新边界、等待前驱还是直接完成。
template <typename I>
void AbstractWriteLog<I>::flush_new_sync_point_if_needed(C_FlushRequestT *flush_req,
                                                           DeferredContexts &later) {
  // 与写请求更新代内写计数及同步点完成回调共用主锁。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  /* If there have been writes since the last sync point ... */
  // 只有当前代接收过写才需要再追加一个同步点。
  if (m_current_sync_point->log_entry->writes) {
    // 交给换代流程关联旧代和本次刷新回调。
    flush_new_sync_point(flush_req, later);
  } else {
    /* There have been no writes to the current sync point. */
    // 当前代为空但前驱仍在时，复用同一次持久化结果。
    if (m_current_sync_point->earlier_sync_point) {
      /* If previous sync point hasn't completed, complete this flush
       * with the earlier sync point. No alloc or dispatch needed. */
      // 将请求挂到旧同步点等待列表，不再占用新的日志空间。
      m_current_sync_point->earlier_sync_point->on_sync_point_persisted.push_back(flush_req);
    } else {
      /* The previous sync point has already completed and been
       * appended. The current sync point has no writes, so this flush
       * has nothing to wait for. This flush completes now. */
      // 无写且前驱已经完成，留到主锁释放后直接通知。
      later.add(flush_req);
    }
  }
}

/*
 * PWL internal flush - will actually flush the PWL.
 *
 * User flushes should arrive at aio_flush(), and only flush prior
 * writes to the log.
 *
 * Librbd internal flushes will arrive at flush(invalidate=false,
 * discard=false), and traverse the block guard to ensure in-flight writes are
 * flushed.
 */
// 检查脏队列和已发出的回写，未排空时登记复查回调。
template <typename I>
void AbstractWriteLog<I>::flush_dirty_entries(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  bool all_clean;
  bool flushing;
  bool stop_flushing;

  {
    // 主锁内同时采集队列、在途数和关闭状态，避免混用不同阶段的值。
    std::unique_lock locker(m_lock);
    flushing = (0 != m_flush_ops_in_flight);
    // 队列为空仅代表没有待选条目，仍须检查已经取走的操作。
    all_clean = m_dirty_log_entries.empty();
    stop_flushing = (m_shutting_down);
    // 只有待选和在途均为空才能把缓存描述改为干净。
    if (!m_cache_state->clean && all_clean && !flushing) {
      m_cache_state->clean = true;
      // 更新空间快照并异步发布，当前排空流程不等待此次元数据结果。
      update_image_cache_state();
      write_image_cache_state(locker);
    }
  }

  // 没有在途操作时，若队列已空或关闭已禁止新回写，就可结束等待。
  if (!flushing && (all_clean || stop_flushing)) {
    /* Complete without holding m_lock */
    if (all_clean) {
      ldout(cct, 20) << "no dirty entries" << dendl;
    } else {
      ldout(cct, 5) << "flush during shutdown suppressed" << dendl;
    }
    // 主锁外通知，允许调用方立即进入回收或关闭阶段。
    on_finish->complete(0);
  } else {
    if (all_clean) {
      ldout(cct, 5) << "flush ops still in progress" << dendl;
    } else {
      ldout(cct, 20) << "dirty entries remain" << dendl;
    }
    // 重新取得主锁登记等待者，与后台交换等待列表互斥。
    std::lock_guard locker(m_lock);
    /* on_finish can't be completed yet */
    // 后台排空通知只触发复查，不能直接视为最终完成。
    m_flush_complete_contexts.push_back(new LambdaContext(
      [this, on_finish](int r) {
        // 用新的队列状态重新判定，覆盖通知与回调之间的状态变化。
        flush_dirty_entries(on_finish);
      }));
    // 登记后主动唤醒，避免两次加锁之间已发生排空而错过通知。
    wake_up();
  }
}

// 在全卷屏障内先封闭本地写，再排空回写并选择失效或下层刷新。
template <typename I>
void AbstractWriteLog<I>::internal_flush(bool invalidate, Context *on_finish) {
  ldout(m_image_ctx.cct, 20) << "invalidate=" << invalidate << dendl;

  if (m_perfcounter) {
    if (invalidate) {
      m_perfcounter->inc(l_librbd_pwl_invalidate_cache, 1);
    } else {
      m_perfcounter->inc(l_librbd_pwl_internal_flush, 1);
    }
  }

  /* May be called even if initialization fails */
  // 初始化未完成时不访问同步点，异步返回以免调用栈重入。
  if (!m_initialized) {
    ldout(m_image_ctx.cct, 05) << "never initialized" << dendl;
    /* Deadlock if completed here */
    // 将空操作的成功结果交给镜像队列。
    m_image_ctx.op_work_queue->queue(on_finish, 0);
    return;
  }

  /* Flush/invalidate must pass through block guard to ensure all layers of
   * cache are consistently flush/invalidated. This ensures no in-flight write leaves
   * some layers with valid regions, which may later produce inconsistent read
   * results. */
  // 取得全卷范围后才安装后续回调，范围一直保留到最终收尾。
  GuardedRequestFunctionContext *guarded_ctx =
    new GuardedRequestFunctionContext(
      [this, on_finish, invalidate](GuardedRequestFunctionContext &guard_ctx) {
        // 容器在主锁释放后析构，届时才触发准备好的同步点回调。
        DeferredContexts on_exit;
        ldout(m_image_ctx.cct, 20) << "cell=" << guard_ctx.cell << dendl;
        ceph_assert(guard_ctx.cell);

        // 最终回调捕获屏障单元，负责复位状态、通知上层和放行后续写。
        Context *ctx = new LambdaContext(
          [this, cell=guard_ctx.cell, invalidate, on_finish](int r) {
            // 在主锁内结束失效阶段并检查队列，防止后台同时修改账目。
            std::lock_guard locker(m_lock);
            m_invalidating = false;
            ldout(m_image_ctx.cct, 6) << "Done flush/invalidating (invalidate="
                                      << invalidate << ")" << dendl;
            if (m_log_entries.size()) {
              ldout(m_image_ctx.cct, 1) << "m_log_entries.size()="
                                        << m_log_entries.size()
                                        << ", front()=" << *m_log_entries.front()
                                        << dendl;
            }
            // 失效要求所有日志条目都已回收，普通刷新可以留下干净条目。
            if (invalidate) {
              ceph_assert(m_log_entries.size() == 0);
            }
            // 两条路径都要求不存在待选的脏条目。
            ceph_assert(m_dirty_log_entries.size() == 0);
            // 先将结果排给镜像队列，再释放全卷单元，排队不等于回调已执行。
            m_image_ctx.op_work_queue->queue(on_finish, r);
            // 释放屏障后，等待的写才能重新申请各自范围。
            release_guarded_request(cell);
            });
        // 排空脏数据后再决定是否需要保留日志内容。
        ctx = new LambdaContext(
          [this, ctx, invalidate](int r) {
            Context *next_ctx = ctx;
	    ldout(m_image_ctx.cct, 6) << "flush_dirty_entries finished" << dendl;
            // 若排空返回失败，仍继续收尾并让原错误优先于下一步结果。
            if (r < 0) {
              /* Override on_finish status with this error */
              // 包装最终回调，忽略后续阶段传来的替代状态。
              next_ctx = new LambdaContext([r, ctx](int _r) {
                ctx->complete(r);
              });
            }
            // 失效路径在脏数据排空后才开始移除条目。
            if (invalidate) {
              {
                // 持主锁核实没有待回写条目且没有其他失效正在运行。
                std::lock_guard locker(m_lock);
                ceph_assert(m_dirty_log_entries.size() == 0);
                ceph_assert(!m_invalidating);
                ldout(m_image_ctx.cct, 6) << "Invalidating" << dendl;
                // 发布失效标记，使后台回收使用对应策略。
                m_invalidating = true;
              }
              /* Discards all PWL entries */
              // 释放主锁后按事务上限反复回收，直到后端报告本轮无进展。
              while (retire_entries(MAX_ALLOC_PER_TRANSACTION)) { }
              // 转入最终回调，由该处断言确认日志确已清空。
              next_ctx->complete(0);
            } else {
              {
                // 普通刷新也要在主锁内确认脏队列为空且未进入失效阶段。
                std::lock_guard locker(m_lock);
                ceph_assert(m_dirty_log_entries.size() == 0);
                ceph_assert(!m_invalidating);
              }
              // 主锁外向下层发出写回来源的刷新，等待其结果再解除屏障。
              m_image_writeback.aio_flush(io::FLUSH_SOURCE_WRITEBACK, next_ctx);
            }
          });
        // 同步点回调进入脏队列排空阶段，此处未向后转发参数 r。
        ctx = new LambdaContext(
          [this, ctx](int r) {
            // 等待已排队和已发出的脏写都完成，再执行上面的分支。
            flush_dirty_entries(ctx);
          });
        // 主锁保护当前代的判断和等待回调登记。
        std::lock_guard locker(m_lock);
        /* Even if we're throwing everything away, but we want the last entry to
         * be a sync point so we can cleanly resume.
         *
         * Also, the blockguard only guarantees that this op
         * can't overlap with prior ops. It doesn't guarantee those are all
         * completed and eligible for flush & retire, which we require here.
         */
        // 创建内部流程使用的刷新请求，完成后接续脏写排空。
        auto flush_req = make_flush_req(ctx);
        // 即使要失效也先建立明确的日志边界，空代可直接复用前驱。
        flush_new_sync_point_if_needed(flush_req, on_exit);
      });
  // 空请求选择全卷范围，屏障标记使后到写在外层队列等待。
  detain_guarded_request(nullptr, guarded_ctx, true);
}

// 将写请求拆出的条目作为一批发布给读映射。
template <typename I>
void AbstractWriteLog<I>::add_into_log_map(GenericWriteLogEntries &log_entries,
                                           C_BlockIORequestT *req) {
  // 映射更新决定读可见范围，本地追加与下层回写各自另有完成通知。
  m_blocks_to_log_entries.add_log_entries(log_entries);
}

// 回收扫描在主锁内按条目自身规则判断是否可移除。
template <typename I>
bool AbstractWriteLog<I>::can_retire_entry(std::shared_ptr<GenericLogEntry> log_entry) {
  CephContext *cct = m_image_ctx.cct;

  ldout(cct, 20) << dendl;
  // 调用方先稳定日志队列和候选对象，再检查具体类型的条件。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  ceph_assert(log_entry);
  // 数据写要求追加完成、已回写且无读者，同步点和丢弃按各自实现判定。
  return log_entry->can_retire();
}

// 关闭时验证所有待办和在途账目，不能仅凭缓存描述中的干净标记销毁池。
template <typename I>
void AbstractWriteLog<I>::check_image_cache_state_clean() {
  // 尚在等资源或追加的操作都可能继续产生新脏条目。
  ceph_assert(m_deferred_ios.empty());
  ceph_assert(m_ops_to_append.empty());
  // 排空队列后还要核实异步刷新和追加任务已经结束。
  ceph_assert(m_async_flush_ops == 0);
  ceph_assert(m_async_append_ops == 0);
  // 待回写和待本地刷新的条目都不能遗留。
  ceph_assert(m_dirty_log_entries.empty());
  ceph_assert(m_ops_to_flush.empty());
  // 操作数与字节账目分别归零才能排除仍在回写的数据。
  ceph_assert(m_flush_ops_in_flight == 0);
  ceph_assert(m_flush_bytes_in_flight == 0);
  ceph_assert(m_bytes_dirty == 0);
  // 日志专用工作队列也不能残留尚未执行的回调。
  ceph_assert(m_work_queue.empty());
}

} // namespace pwl
} // namespace cache
} // namespace librbd

template class librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx>;
