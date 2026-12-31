// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include "common/ceph_time.h"

namespace rgw::sal {
  class Driver;
}
class DoutPrefixProvider;
struct LanceDBSession;

namespace rgw::s3vector {
  // 桶命名空间同时提供缓存键和访问后端所需的租户信息。
  struct bucket_namespace_t;

  // 用当前驱动启动进程内管理器，已有实例时返回假。
  bool init(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver);
  // 等待后台线程退出后销毁管理器，尚未初始化时可直接调用。
  void shutdown();
  // 重载时销毁旧实例，待扫描集合与会话缓存随之丢弃。
  void pause();
  // 用传入的驱动重新启动后台处理，旧实例的内存状态不会恢复。
  void resume(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver);
  // update whenever vectors are added to an index (row_count = number of rows mutated)
  // 写入后只登记待检查的表，返回真不代表已建好索引。
  bool notify_index_update(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name, uint64_t row_count);
  // update whenever vectors are deleted from an index (row_count = number of keys deleted)
  // 删除键与写入共用待检查集合，比例取自后端统计，未累计传入的键数。
  bool notify_index_delete(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name, uint64_t row_count);
  // update whenever a index is removed
  // 返回真只表示清理消息入队，已经派发的任务仍可继续。
  bool notify_index_remove(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name);
  // get LanceDB session for a bucket, returns nullptr if session doesn't exist or manager is not initialized
  // 命中时返回共享引用，调用方可在缓存移除后继续持有会话。
  std::shared_ptr<const LanceDBSession> get_session(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name);
  // notify manager for session creation
  // 异步请求创建桶级会话，当前连接无需等待缓存填充。
  bool notify_session_create(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name);
  // notify manager for session deletion
  // 请求移除缓存中的引用，队列已满或管理器不可用时返回假。
  bool notify_session_delete(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name);

  // ==========================================================================
  // Background rebuild status/observability (consumed by the admin REST API).
  //
  // This layer is per-RGW-instance: it reports what THIS daemon is doing. The
  // returned structs are tagged with the daemon's identity (instance_id /
  // host_id) so the scope is unambiguous. See the design doc for the rationale
  // and the deferred cluster-wide aggregation plan.
  // ==========================================================================

  // Snapshot of an in-progress rebuild on this instance.
  struct active_build_info_t {
    std::string tenant;
    std::string bucket;
    std::string index;
    ceph::coarse_real_time start_time;
    int lock_refreshes = 0;
  };

  // Global (process-wide) rebuild status + aggregate counters for this instance.
  struct background_status_t {
    // instance identity — makes the per-instance scope explicit in every report.
    std::string instance_id;
    std::string host_id;
    int active_rebuilds = 0;
    int max_concurrent_rebuilds = 0;
    int num_workers = 0;
    int tables_tracked = 0;
    // NOTE: aggregate "since boot" counters (rebuilds started/completed/failed,
    // lock refresh/lost/fail, limit reached, peak active) are no longer reported
    // here — they are published via Ceph PerfCounters ("rgw_s3vector_background")
    // and scraped by the prometheus stack.
    // active builds
    std::vector<active_build_info_t> active_builds_list;
  };

  // Returns the current status snapshot, or a default-constructed value (empty
  // instance_id) if the manager is not initialized.
  background_status_t get_background_status();

  // A single recorded event from the in-memory ring buffer.
  struct rebuild_event_info_t {
    std::string type;
    ceph::coarse_real_time timestamp;
    std::string tenant;
    std::string bucket;
    std::string index;
    int active_rebuilds = 0;
    int max_concurrent = 0;
    int duration_ms = 0;
    std::string result;
    // How many consecutive occurrences of this event were coalesced into one
    // ring entry. Always >= 1; > 1 means repeated (e.g. LOCK_REFRESH).
    uint32_t repeat_count = 1;
  };

  // Result wrapper for get_rebuild_events: the event list plus pagination metadata.
  struct rebuild_events_result_t {
    std::vector<rebuild_event_info_t> events;
    // Total number of events that matched the filters before the hard cap was applied.
    size_t total_matched = 0;
    // True when total_matched > events.size() (response was capped).
    bool truncated = false;
  };

  // Returns recorded events, optionally filtered by timestamp (epoch seconds,
  // only events with timestamp >= since_epoch), by tenant, and by bucket name.
  // The result is capped at a hard limit; check result.truncated and
  // result.total_matched to detect and communicate truncation to the caller.
  rebuild_events_result_t get_rebuild_events(
    uint64_t since_epoch = 0,
    const std::string& tenant_filter = "",
    const std::string& bucket_filter = "");
}

