// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <atomic>
#include <compare>
#include <deque>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <boost/functional/hash.hpp>
#include <boost/lockfree/queue.hpp>
#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/context/protected_fixedsize_stack.hpp>
#include "common/ceph_time.h"
#include "common/dout.h"
#include "common/random_string.h"
#include <chrono>
#include <charconv>
#include <fmt/format.h>
#include <future>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include "rgw_sal.h"
#include "rgw_common.h"
#include "rgw_acl.h"
#include "common/ceph_json.h"
#include "common/ceph_crypto.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "rgw_s3vector.h"
#include "rgw_s3vector_background.h"
#include "lancedb.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::s3vector {

// lock object key prefix/suffix within the vector bucket
// The distributed-lock object is stored under a reserved top-level "directory"
// so it can never collide with (or be enumerated as) LanceDB data. LanceDB only
// treats "<name>.lance/" trees as tables, and stores its data at the dataset
// root (or under "<account>/"); a dot-prefixed reserved dir sits outside both.
// 在实际存储桶内用保留前缀隔离锁对象，避免混入向量表目录。
static constexpr const char* lock_key_prefix = ".s3v-lock/";
// 同一索引的抢锁、续期和释放共用此后缀。
static constexpr const char* lock_key_suffix = ".lock";

// Perf counters for the background rebuild subsystem. These replace the previous
// bespoke "counters since boot" in the admin reply: exposing them through Ceph's
// PerfCounters interface lets the existing collector/prometheus stack scrape them
// and present rates/history. `rebuilds_active` is a gauge (current in-flight
// rebuilds); its peak is derivable via a prometheus max_over_time().
enum {
  l_rgw_s3v_bg_first = 20000,
  l_rgw_s3v_bg_rebuilds_started,
  l_rgw_s3v_bg_rebuilds_completed,
  l_rgw_s3v_bg_rebuilds_failed,
  l_rgw_s3v_bg_rebuilds_active,
  l_rgw_s3v_bg_limit_reached,
  l_rgw_s3v_bg_lock_refresh,
  l_rgw_s3v_bg_lock_lost,
  l_rgw_s3v_bg_lock_refresh_fail,
  l_rgw_s3v_bg_lock_bucket_load_fail,
  l_rgw_s3v_bg_last,
};


// ============================================================================
// Background rebuild observability (per-instance)
// ============================================================================

// A significant background action, recorded to the in-memory ring buffer.
// These correspond 1:1 to the log points the integration tests used to scrape.
struct rebuild_event_t {
  enum class Type {
    SPAWN, FINISH, LIMIT_REACHED,
    LOCK_REFRESH, LOCK_LOST, LOCK_REFRESH_FAIL,
    // A rebuild could not even attempt the lock because the lock-storage bucket
    // failed to load for a reason other than "it was deleted" (-ENOENT). The
    // index will NOT be rebuilt until the underlying problem is resolved.
    LOCK_BUCKET_LOAD_FAIL
  };
  // Outcome of a FINISH event; NONE for every other event type.
  enum class Result { NONE, SUCCESS, FAILURE, SKIPPED };
  Type type;
  ceph::coarse_real_time timestamp;
  std::string tenant;
  std::string bucket;
  std::string index;
  int active_rebuilds = 0;
  int max_concurrent = 0;
  int duration_ms = 0;
  Result result = Result::NONE;  // meaningful only for FINISH
  // Coalescing counter: when the same event (type+bucket+index) fires
  // repeatedly, record_event increments this instead of appending a new entry.
  // Only LOCK_REFRESH / LOCK_REFRESH_FAIL are typically coalesced.
  uint32_t repeat_count = 1;
};

static const char* event_type_to_str(rebuild_event_t::Type t) {
  switch (t) {
    case rebuild_event_t::Type::SPAWN:             return "spawn";
    case rebuild_event_t::Type::FINISH:            return "finish";
    case rebuild_event_t::Type::LIMIT_REACHED:     return "limit_reached";
    case rebuild_event_t::Type::LOCK_REFRESH:      return "lock_refresh";
    case rebuild_event_t::Type::LOCK_LOST:         return "lock_lost";
    case rebuild_event_t::Type::LOCK_REFRESH_FAIL: return "lock_refresh_fail";
    case rebuild_event_t::Type::LOCK_BUCKET_LOAD_FAIL: return "lock_bucket_load_fail";
  }
  return "unknown";
}

// External string values are part of the admin status/report API — keep them
// exactly as consumers (tests, tooling) expect: "success"/"failure"/"skipped".
static const char* event_result_to_str(rebuild_event_t::Result r) {
  switch (r) {
    case rebuild_event_t::Result::NONE:    return "";
    case rebuild_event_t::Result::SUCCESS: return "success";
    case rebuild_event_t::Result::FAILURE: return "failure";
    case rebuild_event_t::Result::SKIPPED: return "skipped";
  }
  return "";
}

// 每个网关进程管理自己的会话缓存和重建调度，跨进程互斥依赖桶内锁对象。
class Manager : public DoutPrefixProvider {
public:
    //message_t -> pass in empty index name for session messages (can extend to per table sessions in the future if needed)
    // a vector bucket is identified by its namespace (the ID of the account that owns it, or
    // the tenant of its owner), since two namespaces may use the same vector bucket name.
    // the namespace key is bucket_namespace_t::name(); the SAL tenant for the backing
    // bucket/session is bucket_namespace_t::tenant.
    // 同一命名空间和桶下的索引共享会话，键中无需索引名。
    using session_name_t = std::pair<std::string, std::string>; // pair of namespace (name()) and vector bucket name
    // A vector index is identified cluster-wide by (namespace, bucket, index): two
    // namespaces can own same-named buckets/indexes, so the namespace MUST be part of
    // the key — otherwise their mutation counters, local build dedup, distributed lock,
    // and event log all collide. Carries the full bucket_namespace_t so the rebuild
    // path has both the key (ns.name()) and the SAL tenant (ns.tenant).
    // 用完整表标识贯穿前台变更登记、后台去重和续期。
    struct table_name_t {
      // 保留账户或租户标识以及普通存储桶所需的租户名。
      bucket_namespace_t ns;
      // 保存向量桶名，按存储模式定位同名的实际存储桶。
      std::string bucket;
      // 索引名同时用于打开表和生成桶内锁键。
      std::string index;
      // key identity is (ns.name(), bucket, index); bucket_namespace_t has no
      // comparison operators of its own, so compare/hash on name() explicitly.
      // 待检查集合只合并命名空间、桶和索引都相同的变更。
      bool operator==(const table_name_t& o) const {
        return ns.name() == o.ns.name() && bucket == o.bucket && index == o.index;
      }
      // 活动锁表按与相等判断一致的三元组排序。
      bool operator<(const table_name_t& o) const {
        if (ns.name() != o.ns.name()) return ns.name() < o.ns.name();
        if (bucket != o.bucket) return bucket < o.bucket;
        return index < o.index;
      }
    };
    // 控制消息复制请求中的标识，让后台消费时无需保留请求上下文。
    struct message_t {
      // 消费端区分索引移除和桶级会话操作。
      enum class Op {
        // 当前写入通知直接登记待检查集合，不经这个操作码。
        UPDATE,
        // 仅清除表的待检查和冷却记录。
        REMOVE,
        // 请求为后续连接填充会话缓存。
        SESSION_CREATE,
        // 请求撤下缓存引用，已有借用者仍持有会话。
        SESSION_DELETE
      };
      // 一次构造两种查找键，会话消息传入空索引名。
      message_t(const bucket_namespace_t& _ns, const std::string& bucket_name, const std::string& index_name, Op _type) :
          ns(_ns), session_name(_ns.name(), bucket_name), table_name{_ns, bucket_name, index_name}, type(_type) {}
      // 创建会话时仍需根据存储模式选择租户。
      const bucket_namespace_t ns;
      // 创建和删除会话使用相同的桶级键。
      const session_name_t session_name;
      // 移除索引时用完整表键清理跟踪状态。
      const table_name_t table_name;
      // 入队后由消费者据此选择分支。
      const Op type;
    };
    // boost::hash<table_name_t> extension point (ADL), so the existing
    // boost::hash<table_name_t> hashers on the maps below keep working unchanged.
    // 哈希字段与相等判断保持一致，避免同名跨账户索引共用记录。
    friend std::size_t hash_value(const table_name_t& t) {
      std::size_t seed = 0;
      boost::hash_combine(seed, t.ns.name());
      boost::hash_combine(seed, t.bucket);
      boost::hash_combine(seed, t.index);
      return seed;
    }

private:
  // use mmap/mprotect to allocate 128k coroutine stacks
  // 实际为每个协程申请 1 MiB 的受保护栈，容纳同步调用的深层栈帧。
  auto make_stack_allocator() {
    // LanceDB's Rust/tokio runtime needs deep stacks for table open, index
    // stats, and index build operations
//note: without increasing the stack-size it may cause a crash.
    return boost::context::protected_fixedsize_stack{1024*1024};
  }
  // 固定容量队列传递裸指针，入队成功后由消费端或析构路径回收。
  using MessageQueue =  boost::lockfree::queue<message_t*, boost::lockfree::fixed_sized<true>>;
  // 工作守卫绑定到各自的执行上下文。
  using Executor = boost::asio::io_context::executor_type;
  // 停机时置位，通知生产者和两个轮询循环各自检查退出条件。
  std::atomic<bool> shutdown{false};
  // 借用进程上下文读取配置，后台任务不依赖发起请求的生命周期。
  CephContext* const cct;
  // 工作池共同执行控制消息消费和可能阻塞的建索引调用。
  boost::asio::io_context io_context;
  // 暂无任务时仍保持工作线程可接收后续派发。
  boost::asio::executor_work_guard<Executor> work_guard;
  // 停机时逐个等待这些工作线程退出。
  std::vector<std::thread> workers;
  // The main loop (process_tables) — which refreshes the distributed locks — runs
  // on its OWN io_context serviced by a single dedicated thread, separate from the
  // `io_context` build-worker pool above. This guarantees lock refresh a thread
  // regardless of how many builds are in flight: the synchronous LanceDB FFI build
  // blocks its worker thread for the whole build, so without a dedicated main-loop
  // thread N concurrent builds could consume all N workers and stall refresh,
  // letting another instance reclaim the (now-stale) lock and start a duplicate
  // rebuild of the same index.
  // 单独调度扫描和续期，避免同步建索引占满工作池后无法续锁。
  boost::asio::io_context main_loop_io_context;
  // 主循环独立保活，停机时与工作池分别撤销守卫。
  boost::asio::executor_work_guard<Executor> main_loop_work_guard;
  // 专用线程驱动扫描计时器和多个锁对象的异步操作。
  std::thread main_loop_thread;
  // 驱动由外部持有，切换驱动前须停止使用旧驱动的后台任务。
  rgw::sal::Driver* const driver;
  // 将外部库的释放接口绑定到会话共享所有权。
  struct LanceDBSessionDeleter {
    // 最后一个引用消失时才释放非空会话。
    void operator()(LanceDBSession* session) const {
      if(session) {
        lancedb_session_free(session);
      }
    }
  };
  // 缓存与正在建立连接的调用方可分别持有同一会话。
  using SessionPtr = std::shared_ptr<LanceDBSession>;
  // 查找时共享读锁，发布和移除时独占写锁，创建会话的耗时操作放在锁外。
  ceph::shared_mutex sessions_mutex = ceph::make_shared_mutex("s3vector::Manager::sessions_mutex");
  // 按命名空间和桶名保存可供后续连接复用的会话。
  std::unordered_map<session_name_t, SessionPtr, boost::hash<session_name_t>> sessions;

  // Set of tables that have had at least one mutation (insert or delete) since
  // the last scan. The scan loop copies the set under the lock and then
  // iterates the copy without holding it. Structural changes (insert/erase)
  // are always made under pending_mutex; the set is never accessed without it.
  // 将变更登记与扫描取走整批表名互斥，避免复制后清空时丢掉新通知。
  std::mutex pending_mutex;
  // 同一张表的多次写入或删除在一次扫描前只占一个条目。
  std::unordered_set<table_name_t, boost::hash<table_name_t>> pending_mutations;
  // Per-table epoch (coarse_real_clock::to_time_t) of the last successful
  // rebuild, used for the cooldown check. Map structure is modified only under
  // pending_mutex; values are written atomically by the rebuild coroutine
  // (under the distributed lock) without acquiring pending_mutex.
  // 按表保存上次评估的纪元秒，跳过也可能更新，原子值不保护容器结构。
  std::unordered_map<table_name_t, std::atomic<int64_t>,
                     boost::hash<table_name_t>> last_rebuild_epoch;
  // guards both `active_locks` together (updated as a pair when a build
  // starts/ends). A short-held plain mutex — never held across I/O.
  // 保护活动锁的登记、续期认领和结果回写，存储操作在临界区外执行。
  std::mutex active_builds_mutex;
  // 从派发前到完成回调占用名额，包括等待工作线程和检查阈值的时间。
  std::atomic<int> active_rebuild_count{0};//how many rebuilds are currently active, in order to control the number of concurrent tasks.

  // 每次成功抢锁登记一份本地状态，供扫描线程在构建期间续期。
  struct active_lock_t {
    // 用本次持有者标识排除上一轮迟到的续期结果。
    std::string token;
    // 下一次条件覆盖必须匹配最近一次成功写入的版本。
    std::string etag;
    // 初始取登记时间，续期成功后用于计算下轮间隔。
    ceph::coarse_real_clock::time_point last_refresh;
    // 条件写冲突后停止续期，已执行的同步构建不会因此中断。
    bool lock_lost = false;
    // 记录拿到锁的时间，晚于任务派发时间。
    ceph::coarse_real_time start_time;  // when the build acquired the lock
    // 仅统计这一轮持锁期间成功写回的续期次数。
    int refresh_count = 0;              // successful lock refreshes so far
    // storage mode of the vector bucket, captured at acquire time so the refresh
    // path knows which bucket (vector vs regular S3) holds the lock object.
    // 固定抢锁时的存储位置，防止续期时访问错误的桶。
    StorageMode mode = StorageMode::S3_BUCKET;
    // true while a refresh_one_lock() coroutine is refreshing THIS lock. The scan
    // skips in-flight locks, so a single lock is never refreshed concurrently with
    // itself (that would break the if_match=etag chain); refreshes of DIFFERENT
    // locks still run in parallel. Always cleared on write-back (see
    // refresh_one_lock). A default member initializer keeps active_lock_t an
    // aggregate, so the 6-field brace-init at the build-start site still compiles.
    // 从扫描选中到回写期间阻止同一把锁并发使用旧版本续期。
    bool refresh_in_flight = false;
  };
  // 表键对应本进程当前登记的持锁状态，任务收尾时移除。
  std::map<table_name_t, active_lock_t> active_locks; // protected by active_builds_mutex
  // 只排队控制操作，行变更直接写入待检查集合。
  MessageQueue messages;
  // 两个循环每轮结束后各自等待一秒，实际周期间隔还包括本轮工作时间。
  static constexpr auto idle_sleep = std::chrono::milliseconds(1000); // 1s

  // ---- background rebuild observability (per-instance) ----
  // cached daemon identity so every status report is unambiguously scoped.
  std::string instance_id_;
  std::string host_id_;
  // in-memory ring buffer of significant rebuild actions + aggregate counters.
  std::deque<rebuild_event_t> event_log_;
  // guards the event ring buffer; touched by both the rebuild coroutines (writers)
  // and the admin status/report path (reader).
  mutable std::mutex event_log_mutex_;
  // aggregate counters are published via Ceph PerfCounters (owned by the perf
  // collection on cct); created in the constructor, removed in the destructor.
  PerfCounters* perf_counters_ = nullptr;

  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override { return dout_subsys; }
  std::ostream& gen_prefix(std::ostream& out) const override { return out << "s3vectors manager: "; }

  // 在调用协程所属的执行器上按毫秒等待，期间让出线程供其他协程运行。
  void async_sleep(boost::asio::yield_context yield, const std::chrono::milliseconds& duration) {
    using Clock = ceph::coarse_mono_clock;
    // Default (any_io_executor) timer so it can bind to any caller's executor.
    using Timer = boost::asio::basic_waitable_timer<Clock,
        boost::asio::wait_traits<Clock>>;
    // Bind the timer to the CALLING coroutine's own executor (via yield), so the
    // sleep is serviced by whatever context that coroutine runs on:
    //   - process_tables   -> dedicated main-loop thread (lock refresh never has to
    //                         wait for a free build-worker thread)
    //   - process_messages -> build-worker pool
    // Binding to a fixed io_context would re-couple the sleep to that pool's threads.
    // 绑定当前执行器，使扫描定时器无需工作池线程唤醒。
    Timer timer(yield.get_executor());
    timer.expires_after(duration);
    boost::system::error_code ec;
    // 等待失败通过错误码返回，记录后仍交由外层循环检查停机标志。
    timer.async_wait(yield[ec]);
    if (ec) {
      ldpp_dout(this, 1) << "ERROR: async_sleep failed with error: " << ec.message() << dendl;
    }
  }

  // Record a significant rebuild action: bump the matching perf counter and
  // append to the in-memory ring buffer (evicting the oldest when full).
  // Additive to the existing ldpp_dout() log lines — never replaces them.
  void record_event(rebuild_event_t::Type type,
                    const std::string& tenant = "",
                    const std::string& bucket = "",
                    const std::string& index = "",
                    int active_rebuilds = 0,
                    int max_concurrent = 0,
                    int duration_ms = 0,
                    rebuild_event_t::Result result = rebuild_event_t::Result::NONE) {
    // Bump the matching perf counter. The `rebuilds_active` gauge is maintained at
    // the active_rebuild_count inc/dec sites (not here), so its value is exact
    // (record_event(FINISH) runs before the decrement).
    switch (type) {
      case rebuild_event_t::Type::SPAWN:
        perf_counters_->inc(l_rgw_s3v_bg_rebuilds_started);
        break;
      case rebuild_event_t::Type::FINISH:
        if (result == rebuild_event_t::Result::SUCCESS) {
          perf_counters_->inc(l_rgw_s3v_bg_rebuilds_completed);
        } else if (result == rebuild_event_t::Result::FAILURE) {
          perf_counters_->inc(l_rgw_s3v_bg_rebuilds_failed);
        }
        break;
      case rebuild_event_t::Type::LIMIT_REACHED:
        perf_counters_->inc(l_rgw_s3v_bg_limit_reached);
        break;
      case rebuild_event_t::Type::LOCK_REFRESH:
        perf_counters_->inc(l_rgw_s3v_bg_lock_refresh);
        break;
      case rebuild_event_t::Type::LOCK_LOST:
        perf_counters_->inc(l_rgw_s3v_bg_lock_lost);
        break;
      case rebuild_event_t::Type::LOCK_REFRESH_FAIL:
        perf_counters_->inc(l_rgw_s3v_bg_lock_refresh_fail);
        break;
      case rebuild_event_t::Type::LOCK_BUCKET_LOAD_FAIL:
        perf_counters_->inc(l_rgw_s3v_bg_lock_bucket_load_fail);
        break;
    }

    rebuild_event_t ev;
    ev.type = type;
    ev.timestamp = ceph::coarse_real_clock::now();
    ev.tenant = tenant;
    ev.bucket = bucket;
    ev.index = index;
    ev.active_rebuilds = active_rebuilds;
    ev.max_concurrent = max_concurrent;
    ev.duration_ms = duration_ms;
    ev.result = result;

    const size_t max_events = std::max<uint64_t>(
        1, cct->_conf.get_val<uint64_t>("rgw_s3vector_event_log_size"));
    std::lock_guard lg(event_log_mutex_);
    // Coalesce repeated events of the same type on the same (tenant, bucket,
    // index): instead of appending a new ring entry (which would evict older
    // SPAWN/FINISH events), bump the repeat_count of the most recent matching
    // entry and update its timestamp. This keeps LOCK_REFRESH noise from
    // flooding the ring. The tenant is part of the key: two tenants may hold a
    // bucket/index with the same name, and merging their events would
    // misattribute them.
    if (!event_log_.empty()) {
      auto& last = event_log_.back();
      if (last.type == type && last.tenant == tenant &&
          last.bucket == bucket && last.index == index) {
        ++last.repeat_count;
        last.timestamp = ev.timestamp;
        return;
      }
    }
    event_log_.push_back(std::move(ev));
    while (event_log_.size() > max_events) {
      event_log_.pop_front();
    }
  }

  // ============================================================================
  // Index stats helper
  // ============================================================================

  // Success holds the stats; failure holds the LanceDBError that occurred.
  // 区分有效的零行统计与无法获取统计的后端错误。
  using index_stats_result = tl::expected<LanceDBIndexStats, LanceDBError>;

  // 按向量列索引读取覆盖情况，首次建索引前才用全表行数补足。
  index_stats_result get_vector_index_stats(const LanceDBTable* table) {
    LanceDBIndexStats stats = {};
    char* error_message = nullptr;

    // query the vector index directly by its known name (data_idx).
    // LanceDB names indices as {column_name}_idx — our vector column is
    // always "data", so the vector index is always "data_idx".
    // this avoids picking up the scalar "key_idx" which reports misleading
    // unindexed counts (scalar BTree indices always show indexed=0).
    // 指定向量索引名，排除键列标量索引的行数干扰。
    const auto err = lancedb_table_index_stats(
        table, vector_index_name, &stats, &error_message);
    // 后端已给出统计时直接沿用其已索引和未索引行数。
    if (err == LANCEDB_SUCCESS) {
      return stats;
    }

    // Distinguish "no vector index yet" (benign, expected before the first
    // rebuild) from a genuine backend failure. Only the former should be
    // reported as "all rows unindexed"; a real error (IO, timeout, corruption,
    // ...) must NOT be masked behind fabricated stats, or a transient failure
    // would spuriously trigger a full index rebuild.
    // 只有明确找不到索引才允许按首次构建估算。
    const bool index_absent = (err == LANCEDB_INDEX_NOT_FOUND);
    ldpp_dout(this, index_absent ? 10 : 1)
        << (index_absent ? "INFO: no vector index yet for '"
                         : "ERROR: lancedb_table_index_stats failed for '")
        << vector_index_name << "': "
        << (error_message ? error_message : "unknown") << dendl;

    // 在返回错误或回退查行数前释放外部库提供的错误文本。
    if (error_message) {
      lancedb_free_string(error_message);
    }

    // 其余错误保留失败状态，避免误把整表判为未索引。
    if (!index_absent) {
      // genuine failure — let the caller handle it (returns -EIO)
      return tl::make_unexpected(err);
    }

    // vector index doesn't exist yet — all rows are unindexed
    stats.num_indexed_rows = 0;
    // 尚无向量索引时把当前表行数全部计入未覆盖部分。
    stats.num_unindexed_rows = lancedb_table_count_rows(table);
    stats.num_indices = 0;
    return stats;
  }

  // Ground-truth count of rows marked deleted but not yet compacted away
  // (ghost rows), read directly from the LanceDB dataset deletion files via
  // lancedb_table_stats(). This replaces the old persisted/accumulated
  // global_delete_count: the stat is authoritative, shared across RGW
  // instances, and self-resets to 0 on compaction, so no cross-instance
  // bookkeeping (or its reset logic) is needed.
  //
  // Returns -1 when the backend cannot report the count (e.g. a remote table
  // with no local dataset). Callers MUST treat a negative result as "unknown"
  // and skip the delete-ratio decision rather than assuming zero.
  // 查询尚未被压实清除的删除行数，负值表示本轮无法据此判断。
  int64_t get_deleted_row_count(const LanceDBTable* table) {
    LanceDBTableStats stats = {};
    char* error_message = nullptr;
    // 直接读取数据集统计，让不同网关看到后端维护的删除量。
    const auto err = lancedb_table_stats(table, &stats, &error_message);
    // 查询失败释放错误文本并返回负值，不影响独立的插入比例判断。
    if (err != LANCEDB_SUCCESS) {
      ldpp_dout(this, 1) << "ERROR: lancedb_table_stats failed: "
          << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return -1;
    }
    return stats.num_deleted_rows;
  }

  // ============================================================================
  // Distributed lock via S3 conditional write (SAL)
  // ============================================================================

  // 桶已由命名空间和存储模式选定，桶内仅用索引名区分锁。
  static std::string make_lock_key(const std::string& index_name) {
    return std::string(lock_key_prefix) + index_name + lock_key_suffix;
  }

  // 每次尝试新建锁都生成独立令牌，释放时据此识别本轮持有者。
  std::string generate_lock_token() {
    //returns a random 32-character alphanumeric string as the lock token, to enable owenrship verification during release and prevent deleting another instance's lock.
    char buf[33];
    // 生成器把传入长度的最后一位留给终止符，这里实际生成 31 个随机字符。
    gen_rand_alphanumeric(cct, buf, sizeof(buf) - 1);
    buf[32] = '\0';
    // 按固定长度构造会把生成器写入的终止符也保留在字符串中。
    return std::string(buf, 32);
  }

  // 锁正文跨网关传递持有者和最近写入时间，版本条件另取对象属性。
  struct lock_body_t {
    // 续期沿用抢锁令牌，重新抢锁才换持有者标识。
    std::string token;
    // 用纪元秒与本机时钟比较，非正值不满足新鲜锁判断。
    int64_t timestamp = 0;

    // 初次创建与续期写入相同的两个字段。
    void dump(ceph::Formatter *f) const {
      encode_json("token", token, f);
      encode_json("timestamp", timestamp, f);
    }

    // 回收路径读取时间判断是否过期，释放路径读取令牌判断归属。
    void decode_json(JSONObj *obj) {
      JSONDecoder::decode_json("token", token, obj);
      JSONDecoder::decode_json("timestamp", timestamp, obj);
    }

    // 将两个字段封装为一个对象，生成写入内容和计算版本摘要所用的同一串字节。
    std::string to_json_str() const {
      JSONFormatter f;
      f.open_object_section("");
      // 在根对象内写入本轮持有者与时间。
      dump(&f);
      f.close_section();
      std::ostringstream oss;
      // 刷出完整正文后才能按实际字节计算长度。
      f.flush(oss);
      return oss.str();
    }

    // 先检查正文能否解析为 JSON，再提取锁字段。
    bool from_json_str(const std::string& str) {
      JSONParser parser;
      // 语法解析失败时调用方不会据此删除锁。
      if (!parser.parse(str.c_str(), str.size())) {
        return false;
      }
      // 语法解析通过后才交给字段解码器。
      decode_json(&parser);
      return true;
    }
  };

  // 用同一令牌和本次写入时间构造新正文。
  lock_body_t make_lock_body(const std::string& token) {
    lock_body_t body;
    body.token = token;
    // 跨实例比较使用系统时钟的整秒值，时钟偏差会影响过期判断。
    body.timestamp = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    return body;
  }

  // Load the bucket that holds the distributed-lock object, storage-mode aware.
  //
  //  - VECTOR_BUCKET (default): the LanceDB data lives inside the vector bucket
  //    itself, which is created with a Normal bucket index (see
  //    RGWS3VectorCreateVectorBucket::create_bucket_entity, which requires
  //    zone_placement->index_type == Normal for native storage). It therefore
  //    supports SAL object ops, and the lock object lives in it. It is addressed
  //    via load_vector_bucket(), keyed by ns.name() (account-or-tenant).
  //  - S3_BUCKET: a same-name regular S3 bucket holds the data and the lock,
  //    scoped to the owning tenant (ns.tenant); addressed via load_bucket().
  //
  // -ENOENT is returned (and left to the caller to interpret as benign) when the
  // bucket is simply gone, e.g. the vector bucket was deleted — there is nothing
  // to lock or rebuild. Any OTHER negative return is a genuine failure that the
  // caller must surface loudly (see try_acquire_lock / process_table).
  // 按数据实际所在的桶解析锁位置，让抢锁、续期和释放访问相同对象。
  int load_bucket_for_lock(const bucket_namespace_t& ns, StorageMode mode,
                           const std::string& vector_bucket_name,
                           std::unique_ptr<rgw::sal::Bucket>& bucket,
                           optional_yield y) {
    rgw_bucket bucket_id;
    bucket_id.name = vector_bucket_name;
    int ret;
    // 原生模式通过账户或租户标识查向量桶。
    if (uses_vector_bucket_storage(mode)) {
      bucket_id.tenant = ns.name();  // native vector bucket is keyed by ns.name()
      // 走向量桶加载接口，避免误用同名普通桶。
      ret = driver->load_vector_bucket(this, bucket_id, &bucket, y);
    } else {
      // 普通桶模式使用所属租户，即使向量桶以账户标识区分。
      bucket_id.tenant = ns.tenant;  // regular backing S3 bucket is per-tenant
      // 从普通桶取得后续对象操作所需的句柄。
      ret = driver->load_bucket(this, bucket_id, &bucket, y);
    }
    // 保留原错误码，让抢锁方区分桶消失和存储访问失败。
    if (ret < 0) {
      // -ENOENT (bucket gone) is benign and logged quietly; anything else is a
      // real error the caller will escalate.
      ldpp_dout(this, ret == -ENOENT ? 10 : 0)
          << (ret == -ENOENT ? "INFO" : "ERROR")
          << ": failed to load bucket for lock: " << vector_bucket_name
          << " (mode=" << to_string(mode) << ", ret=" << ret << ")" << dendl;
      return ret;
    }
    return 0;
  }

  // ---- low-level lock object operations ----

  // PUT lock object with if-none-match="*" (conditional create).
  // exactly one concurrent caller succeeds, others get -ERR_PRECONDITION_FAILED.
  // 仅在锁键尚不存在时提交新正文，成功后才交出续期所需的版本。
  int put_lock_object(const bucket_namespace_t& ns, StorageMode mode,
                      const std::string& vector_bucket_name,
                      const std::string& lock_key,
                      const std::string& token,
                      optional_yield y,
                      std::string* etag_out = nullptr) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 重新加载实际存储桶，预检查通过后桶仍可能消失。
    int ret = load_bucket_for_lock(ns, mode, vector_bucket_name, bucket, y);
    if (ret < 0) return ret;

    // 在目标桶中定位该索引独有的锁对象。
    auto obj = bucket->get_object({lock_key});
    // 后台写入自行分配区域内唯一请求标识，不复用前台请求。
    std::string req_id = driver->zone_unique_id(driver->get_new_req_id());
    ACLOwner owner;
    // 用桶所有者作为锁对象的所有者。
    owner.id = bucket->get_owner();
    // 创建原子写入器，条件竞争留到提交时裁决。
    auto writer = driver->get_atomic_writer(this, y, obj.get(),
        owner, nullptr, 0, req_id);

    // 准备失败直接返回，后续各写入阶段同样在出错时停止。
    ret = writer->prepare(y);
    if (ret < 0) return ret;

    // 把本轮令牌和纪元秒编码为锁正文。
    lock_body_t lock_body = make_lock_body(token);
    std::string body = lock_body.to_json_str();
    bufferlist bl;
    bl.append(body);
    // 在移交缓冲区前计算正文摘要，供下一次条件写比对。
    const auto etag = TOPNSPC::crypto::digest<TOPNSPC::crypto::MD5>(bl).to_str();
    // 从偏移零写入整段正文，此时尚未取得锁。
    ret = writer->process(std::move(bl), 0);
    if (ret < 0) return ret;

    // 在正文末尾送入空缓冲区结束数据流。
    ret = writer->process({}, body.size());
    if (ret < 0) return ret;

    std::map<std::string, bufferlist> attrs;
    bufferlist etag_bl;
    etag_bl.append(etag.c_str(), etag.size());
    // 将摘要保存为对象属性，读锁时可取回作删除条件。
    attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

    // 构造后台存储请求上下文，沿用当前协程的让出能力。
    const req_context rctx{this, y, nullptr};
    bool canceled = false;

    // 提交时要求目标不存在，阻止并发抢锁者覆盖已创建的对象。
    ret = writer->complete(body.size(), etag,
                           nullptr, ceph::real_clock::now(), attrs,
                           rgw::cksum::no_cksum, ceph::real_time(),
                           /*if_match=*/nullptr,
                           /*if_nomatch=*/"*",
                           nullptr, nullptr, &canceled,
                           rctx, 0);

    // 即使返回码未报错，取消提交也按未抢到锁处理。
    if (canceled) {
      return -ERR_PRECONDITION_FAILED;
    }
    // 仅成功提交且调用方需要版本时回填摘要。
    if (ret == 0 && etag_out) {
      *etag_out = etag;
    }
    return ret;
  }

  // 续期调用同时返回提交状态和候选版本，错误时不能推进本地版本。
  struct refresh_result {
    // 零表示写入成功，条件冲突会终止该轮续期。
    int ret;
    // 只有成功时才可作为下一轮匹配条件。
    std::string new_etag;
  };

  // Refresh (conditional overwrite) the lock object with a fresh timestamp.
  // Uses if_match=current_etag to ensure only the lock holder can refresh.
  // Returns the new ETag on success for subsequent refresh calls.
  // 按上次确认的版本覆盖时间戳，防止旧持有者覆盖已被接管的锁。
  refresh_result refresh_lock_object(const bucket_namespace_t& ns, StorageMode mode,
                                     const std::string& vector_bucket_name,
                                     const std::string& lock_key,
                                     const std::string& token,
                                     const std::string& current_etag,
                                     optional_yield y) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 沿用抢锁时的桶模式，加载失败时不返回可用版本。
    int ret = load_bucket_for_lock(ns, mode, vector_bucket_name, bucket, y);
    if (ret < 0) return {ret, {}};

    // 为本次续期重新定位对象并分配独立的写请求标识。
    auto obj = bucket->get_object({lock_key});
    std::string req_id = driver->zone_unique_id(driver->get_new_req_id());
    ACLOwner owner;
    // 保持锁对象归属为桶所有者。
    owner.id = bucket->get_owner();
    // 用原子写入器把新正文和版本属性一起提交。
    auto writer = driver->get_atomic_writer(this, y, obj.get(),
        owner, nullptr, 0, req_id);

    // 准备或传输失败时返回错误和空版本。
    ret = writer->prepare(y);
    if (ret < 0) return {ret, {}};

    // 更新写入时间，同时保留本轮持有者令牌。
    lock_body_t lock_body = make_lock_body(token);
    std::string body = lock_body.to_json_str();
    bufferlist bl;
    bl.append(body);
    // 用本次正文计算候选版本，能否生效取决于后续提交。
    const auto etag = TOPNSPC::crypto::digest<TOPNSPC::crypto::MD5>(bl).to_str();
    // 从对象起点重写完整锁正文。
    ret = writer->process(std::move(bl), 0);
    if (ret < 0) return {ret, {}};

    // 以正文的字节长度为结束偏移，通知写入器收尾。
    ret = writer->process({}, body.size());
    if (ret < 0) return {ret, {}};

    std::map<std::string, bufferlist> attrs;
    bufferlist etag_bl;
    etag_bl.append(etag.c_str(), etag.size());
    // 将新摘要与新正文一同发布，供后续读取和续期使用。
    attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

    // 使用续期协程的上下文执行条件提交。
    const req_context rctx{this, y, nullptr};
    bool canceled = false;

    // 要求存储端仍匹配旧版本，检查至写入之间发生的替换会使条件失效。
    ret = writer->complete(body.size(), etag,
                           nullptr, ceph::real_clock::now(), attrs,
                           rgw::cksum::no_cksum, ceph::real_time(),
                           /*if_match=*/current_etag.c_str(),
                           /*if_nomatch=*/nullptr,
                           nullptr, nullptr, &canceled,
                           rctx, 0);

    // 取消与条件不匹配走同一失锁分支。
    if (canceled) {
      return {-ERR_PRECONDITION_FAILED, {}};
    }
    // 即便带回了摘要，调用方仍需先检查提交返回码。
    return {ret, etag};
  }

  // DELETE lock object with conditional if_match (ETag).
  // if etag is non-empty, only deletes if the object's current ETag matches —
  // prevents deleting a lock that was reclaimed by another instance.
  // if etag is empty, performs unconditional delete.
  // 回收过期锁和主动释放共用删除路径，保护强度取决于读取到的版本。
  int delete_lock_object(const bucket_namespace_t& ns, StorageMode mode,
                         const std::string& vector_bucket_name,
                         const std::string& lock_key,
                         const std::string& etag,
                         optional_yield y) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 删除前按原存储模式加载桶，失败直接交回调用方。
    int ret = load_bucket_for_lock(ns, mode, vector_bucket_name, bucket, y);
    if (ret < 0) return ret;

    // 为同一锁键创建独立删除操作。
    auto obj = bucket->get_object({lock_key});
    auto del_op = obj->get_delete_op();
    // 有版本时只允许删除先前读到的那一版。
    if (!etag.empty()) {
      del_op->params.if_match = etag.c_str();
    } else {
      // 缺少版本会继续无条件删除，读后被替换的新锁也可能被删。
      ldpp_dout(this, 0) << "CRITICAL: lock object " << lock_key
          << " has no ETag — conditional delete protection is disabled."
          << " This should not happen; the lock was likely created without"
          << " RGW_ATTR_ETAG. Proceeding with unconditional delete." << dendl;
    }
    // 将条件冲突、对象消失和其他错误交给各自的调用路径区分。
    return del_op->delete_obj(this, y, 0);
  }

  // GET lock object body and ETag.
  // returns {error_code, body, etag}. the ETag is used for conditional delete.
  // 一次读锁同时提供归属判断所需的正文与删除所需的版本。
  struct lock_read_result {
    // 未完成读取时默认失败，正文读取成功后才置零。
    int ret = -1;
    // 保存原始正文，由抢锁或释放方按各自目的解析。
    std::string body;
    // 取属性失败时为空，此时后续删除没有版本保护。
    std::string etag;
  };

  // 先读取正文再尝试取得版本，属性读取失败不会使整个读锁失败。
  lock_read_result get_lock_object(const bucket_namespace_t& ns, StorageMode mode,
                                   const std::string& vector_bucket_name,
                                   const std::string& lock_key,
                                   optional_yield y) {
    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 先解析桶，失败时正文和版本都不可用。
    int ret = load_bucket_for_lock(ns, mode, vector_bucket_name, bucket, y);
    if (ret < 0) return {ret, {}, {}};

    // 按锁键创建读操作以获取对象状态和内容。
    auto obj = bucket->get_object({lock_key});
    auto read_op = obj->get_read_op();
    // 准备成功后才使用对象大小确定读取范围。
    ret = read_op->prepare(y, this);
    if (ret < 0) return {ret, {}, {}};

    bufferlist bl;
    const auto size = obj->get_size();
    // 空对象跳过正文读取，避免无符号长度减一后越界。
    if (size > 0) {
      // 结束位置包含在读取范围内，因此取最后一个字节的偏移。
      ret = read_op->read(0, size - 1, bl, y, this);
      if (ret < 0) return {ret, {}, {}};
    }

    bufferlist etag_bl;
    // 另外读取版本属性，供调用方在检查正文后限制删除。
    ret = read_op->get_attr(this, RGW_ATTR_ETAG, etag_bl, y);
    // 属性读取错误退化为空版本，不向上返回该错误。
    std::string etag = (ret >= 0) ? etag_bl.to_str() : std::string{};

    return {0, bl.to_str(), std::move(etag)};
  }

  // ---- high-level lock protocol ----

  // Distributed lock acquisition protocol using S3 conditional operations.
  //
  // Step 1 — GET: read the existing lock object (body + ETag).
  //   - if no lock exists (ENOENT): proceed to step 3 (no lock to clear).
  //   - if lock exists and is fresh (age < TTL): return empty (build in progress).
  //   - if lock exists and is stale (age >= TTL): proceed to step 2.
  //
  // Step 2 — conditional DELETE (if_match=ETag from step 1):
  //   delete the stale lock only if its ETag still matches what we read.
  //   race condition: multiple instances may detect the same stale lock.
  //   - DELETE succeeds: we removed the stale lock. proceed to step 3.
  //   - ENOENT: another reclaimer already deleted it, but no new lock exists
  //     yet. proceed to step 3 to compete for the new lock.
  //   - PRECONDITION_FAILED: the lock was already reclaimed by another instance
  //     (D) which created a fresh lock with a different ETag. D holds the lock.
  //     return empty — no point attempting the PUT.
  //
  // Step 3 — conditional PUT (if_nomatch="*"):
  //   create the lock object with a fresh random token. RADOS exclusive-create
  //   guarantees exactly one concurrent caller succeeds.
  //   - if PUT succeeds: lock acquired, return the token.
  //   - if PUT fails (PRECONDITION_FAILED): another instance won, return empty.
  //
  // note: the main loop periodically refreshes the lock timestamp during builds,
  // so the TTL does not need to exceed the build duration. if the builder crashes,
  // refreshes stop and the lock becomes reclaimable after TTL expires.
  // 用令牌判断是否持锁，再用返回码区分跳过与需要报告的故障。
  struct lock_acquire_result {
    // 仅条件创建成功时带回本轮令牌。
    std::string token;
    // 首次续期使用新建锁时写入的版本。
    std::string etag;
    // When token is empty: 0 means the lock is genuinely held by another instance
    // (benign, try again later); <0 means a real error occurred while trying to
    // acquire it (e.g. the lock-storage bucket could not be loaded) and the caller
    // must surface it loudly.
    // 空令牌配零也可能来自正文解析失败，不能断定存在其他持有者。
    int ret = 0;
  };

  // 先探测桶并检查旧锁，再通过条件创建争取本次建索引资格。
  lock_acquire_result try_acquire_lock(const bucket_namespace_t& ns, StorageMode mode,
                                       const std::string& bucket_name,
                                       const std::string& index_name,
                                       optional_yield y) {
    // 同一索引在不同实例上必须生成相同的桶内键。
    const std::string lock_key = make_lock_key(index_name);

    // step 0: confirm the lock-storage bucket is loadable up front. This separates
    // a genuine bucket-load failure from "the lock object does not exist yet"
    // (both surface as -ENOENT deeper in the stack), so the former is reported to
    // the caller instead of being mistaken for lock contention.
    {
      std::unique_ptr<rgw::sal::Bucket> probe;
      // 单独探测桶，让桶不存在的错误在读取锁对象前返回。
      if (int bret = load_bucket_for_lock(ns, mode, bucket_name, probe, y); bret < 0) {
        return {.ret = bret};
      }
    }

    // step 1: read existing lock
    // 取旧锁时间和版本，判断是否需要先回收。
    auto lock_info = get_lock_object(ns, mode, bucket_name, lock_key, y);
    // 只有读取成功才检查旧正文，其他读错误也会继续尝试条件创建。
    if (lock_info.ret == 0) {
      lock_body_t existing_lock;
      // 正文无法解析时保留原对象，以空令牌和零返回码跳过本轮。
      if (!existing_lock.from_json_str(lock_info.body)) {
        ldpp_dout(this, 1) << "ERROR: failed to parse lock body for " << bucket_name << "." << index_name << dendl;
        return {};
      }
      auto now = std::chrono::duration_cast<std::chrono::seconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
      // 租期和锁龄都按整秒比较。
      int64_t lock_ttl = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_lock_ttl_seconds");
      int64_t age = now - existing_lock.timestamp;

      // 时间戳为正且锁龄严格小于租期才跳过，恰好到期可回收。
      if (existing_lock.timestamp > 0 && age < lock_ttl) {
        ldpp_dout(this, 5) << "INFO: lock held for " << bucket_name << "." << index_name
            << " by " << existing_lock.token
            << " (age=" << age << "s)" << dendl;
        return {};
      }

      // step 2: stale lock — conditional delete using ETag from step 1
      ldpp_dout(this, 5) << "INFO: deleting stale lock for " << bucket_name
          << "." << index_name << " (age=" << age << "s, ttl=" << lock_ttl << "s)" << dendl;
      // 尝试按读取的版本删除旧锁，删除成功本身不授予持有权。
      int del_ret = delete_lock_object(ns, mode, bucket_name, lock_key, lock_info.etag, y);
      // 只有条件冲突在此退出，其他删除错误仍会进入条件创建。
      if (del_ret == -ERR_PRECONDITION_FAILED) {
        ldpp_dout(this, 5) << "INFO: stale lock for " << bucket_name << "." << index_name
            << " was already reclaimed by another instance" << dendl;
        return {};
      }
    }

    // step 3: conditional create — only one caller wins
    // create-if-absent (atomic create)
    // 为新一轮持有期生成令牌，不沿用过期对象的身份。
    std::string token = generate_lock_token();
    std::string etag;
    // 不论之前是否读到旧锁，都必须赢得此次条件创建。
    int ret = put_lock_object(ns, mode, bucket_name, lock_key, token, y, &etag);
    // 成功后把令牌和首次续期所需的版本一起交给构建协程。
    if (ret == 0) {
      ldpp_dout(this, 5) << "INFO: acquired lock for " << bucket_name
          << "." << index_name << " token=" << token << dendl;
      return {std::move(token), std::move(etag)};
    }

    // 条件冲突按正常竞争返回空结果，不触发存储错误重试。
    if (ret == -ERR_PRECONDITION_FAILED) {
      // another instance won the create race — benign contention.
      ldpp_dout(this, 5) << "INFO: lock acquired by another instance for "
          << bucket_name << "." << index_name << dendl;
      return {};
    }
    // genuine failure to create the lock object.
    ldpp_dout(this, 0) << "ERROR: failed to acquire lock for " << bucket_name
        << "." << index_name << " ret=" << ret << dendl;
    // 其他创建错误保留原码，由上层决定是否恢复待检查标记。
    return {.ret = ret};
  }

  // Release the lock only if we still own it.
  //
  // Step 1 — GET: read the lock body and ETag.
  // Step 2 — token check: if the token doesn't match ours, another instance
  //   reclaimed the lock (e.g., our build exceeded the TTL). skip the delete.
  // Step 3 — conditional DELETE (if_match=ETag from step 1): delete only if the
  //   lock hasn't been replaced since we read it. this closes the TOCTOU window
  //   between the GET and DELETE — if another instance reclaimed the lock between
  //   our GET and DELETE, the ETag changed and the DELETE fails safely.
  //
  // note: in the normal case (build completes within TTL), no other instance
  // touches the lock, so the token check and conditional DELETE are redundant
  // safety. they matter only when the build exceeds TTL.
  // 收尾时重新确认令牌，避免用抢锁时已经过期的版本直接删除。
  void release_lock(const bucket_namespace_t& ns, StorageMode mode,
                    const std::string& bucket_name,
                    const std::string& index_name,
                    const std::string& token,
                    optional_yield y) {
    // 按原索引名还原锁对象位置。
    const std::string lock_key = make_lock_key(index_name);

    // step 1: read lock
    // 续期可能已改写版本，因此释放前要重新读取。
    auto lock_info = get_lock_object(ns, mode, bucket_name, lock_key, y);
    // 读取失败时无法确认所有者，直接结束释放尝试。
    if (lock_info.ret < 0) return;

    // step 2: verify ownership
    lock_body_t existing_lock;
    // 正文解析失败时保留锁对象，不冒险删除。
    if (!existing_lock.from_json_str(lock_info.body)) {
      ldpp_dout(this, 1) << "ERROR: failed to parse lock body for " << bucket_name << "." << index_name << dendl;
      return;
    }
    // 令牌不同表明当前对象不属于本轮构建，即使索引名相同也须保留。
    if (existing_lock.token != token) {
      ldpp_dout(this, 5) << "WARNING: lock for " << bucket_name << "." << index_name
          << " owned by another instance (ours=" << token
          << ", current=" << existing_lock.token << "), not releasing" << dendl;
      return;
    }

    // step 3: conditional delete using ETag from step 1
    // in the case some other instance reclaimed the lock between our GET and DELETE, 
    // the ETag changed and this delete fails safely without deleting the new holder's lock.
    // 使用本次读取的版本约束删除，缩小验证归属后被替换的风险。
    int ret = delete_lock_object(ns, mode, bucket_name, lock_key, lock_info.etag, y);
    // 版本冲突时放弃删除，不再针对更新的对象重试。
    if (ret == -ERR_PRECONDITION_FAILED) {
      ldpp_dout(this, 5) << "INFO: lock for " << bucket_name << "." << index_name
          << " was reclaimed between read and delete, not releasing" << dendl;
    // 对象已消失无需补救，其他错误只记日志，不改变建索引结果。
    } else if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(this, 1) << "ERROR: failed to release lock for " << bucket_name
          << "." << index_name << " ret=" << ret << dendl;
    }
  }

  // ============================================================================
  // Vector index build
  // ============================================================================

  // 将配置中的索引算法映射到外部库枚举，未匹配的名称交由库自动选择。
  static LanceDBIndexType string_to_index_type(const std::string& s) {
    if (s == "ivf_pq") return LANCEDB_INDEX_IVF_PQ;
    if (s == "ivf_hnsw_pq") return LANCEDB_INDEX_IVF_HNSW_PQ;
    if (s == "ivf_hnsw_sq") return LANCEDB_INDEX_IVF_HNSW_SQ;
    if (s == "ivf_flat") return LANCEDB_INDEX_IVF_FLAT;
    return LANCEDB_INDEX_AUTO;
  }

  // 同步重建表的向量列索引，并将失败分成需等待新变更和可重试两类。
  int run_vector_index_build(LanceDBTable* table, LanceDBDistanceType distance_type) {
    LanceDBVectorIndexConfig vec_config = {};
    // 分区和子向量数交由库推算，迭代与采样沿用默认参数。
    vec_config.num_partitions = -1;    // auto
    vec_config.num_sub_vectors = -1;   // auto
    vec_config.max_iterations = -1;    // default
    vec_config.sample_rate = 0.0f;     // default
    // 采用这张表的距离度量，避免替换后改变向量比较方式。
    vec_config.distance_type = distance_type;
    // 允许替换已有索引，使首次建立与后续重建共用同一路径。
    vec_config.replace = 1;            // replace existing index

    // 每次构建读取当前算法配置。
    const auto index_type_str = cct->_conf.get_val<std::string>("rgw_s3vector_index_type");
    const LanceDBIndexType index_type = string_to_index_type(index_type_str);

    // 只索引向量数据列，不触碰键列索引。
    const char* columns[] = {data_field};
    char* error_message = nullptr;

    // 此调用占用工作线程直至库返回，续期由另一执行上下文驱动。
    const LanceDBError result = lancedb_table_create_vector_index(
        table, columns, 1, index_type, &vec_config, &error_message);

    // 构建失败后先区分是否值得按原参数再次尝试。
    if (result != LANCEDB_SUCCESS) {
      // 这里把库级 Lance 错误、无效输入和不支持的操作都归为永久失败。
      const bool permanent = (result == LANCEDB_LANCE ||
                              result == LANCEDB_INVALID_INPUT ||
                              result == LANCEDB_NOT_SUPPORTED);
      ldpp_dout(this, 0) << "ERROR: lancedb_table_create_vector_index failed"
          << " (error_code=" << result
          << ", " << (permanent ? "permanent" : "transient") << "): "
          << (error_message ? error_message : "unknown") << dendl;
      // 释放库分配的错误文本后再将失败映射为网关错误码。
      lancedb_free_string(error_message);
      // 上层只对这里返回的输入输出错误恢复待检查标记。
      return permanent ? -ENOTSUP : -EIO;
    }
    return 0;
  }

  // ============================================================================
  // Core table processing: stats check → lock → build → cleanup
  // ============================================================================

  // 零表示同步建索引调用成功。
  static constexpr int RESULT_SUCCESS = 0;
  // 普通跳过会推进冷却时间，本轮不主动加回集合。
  static constexpr int RESULT_SKIPPED = 1;
  // 本机已有持锁任务时保留变更，且不延长冷却期。
  static constexpr int RESULT_ALREADY_BUILDING = 2;
  // 两种阈值都关闭时也视为已完成一次评估。
  static constexpr int RESULT_REBUILD_DISABLED = 3;

  // Re-signal that a mutation is pending for table_name so the next scan tick
  // picks it up again. Called when a rebuild was attempted but did not complete
  // (lock not acquired, or transient build failure).
  // 把仍需检查的表并回共享集合，与同时到达的新变更合并。
  void restore_pending(const table_name_t& table_name) {
    // 与前台登记和主循环复制清空共用一把锁。
    std::lock_guard lg(pending_mutex);
    pending_mutations.insert(table_name);
  }

  // 在工作池评估一张表，先按统计筛选，再持分布式锁同步构建。
  int process_table(const table_name_t& table_name,
                    boost::asio::yield_context yield) {
    const auto& bucket_name = table_name.bucket;
    const auto& index_name = table_name.index;

    // step 1: check if this RGW is already building this table (cheapest check).
    {
      // 任务排队期间其他协程可能已取得锁，执行时再次检查本机登记。
      std::lock_guard lg(active_builds_mutex);
      // 同表已有持锁者时不重复打开表，也不丢掉这次变更。
      if (active_locks.count(table_name)) {
        ldpp_dout(this, 5) << "INFO: this RGW is already building "
            << bucket_name << "." << index_name << ", skipping" << dendl;
        // 在活动锁仍受保护时短暂取得待检查集合锁，把表留给下一轮。
        restore_pending(table_name);
        return RESULT_ALREADY_BUILDING;
      }
    }

    // step 2: read ratio-based config
    // 插入和删除各有独立阈值，非正值只关闭对应判断。
    const double insert_ratio_threshold = cct->_conf.get_val<double>("rgw_s3vector_index_insert_rebuild_ratio");
    const double delete_ratio_threshold = cct->_conf.get_val<double>("rgw_s3vector_index_delete_rebuild_ratio");
    // 两项都停用时无需连接数据库，也不恢复本批标记。
    if (insert_ratio_threshold <= 0.0 && delete_ratio_threshold <= 0.0) {
      ldpp_dout(this, 20) << "INFO: automatic index rebuild disabled for "
          << bucket_name << "." << index_name << dendl;
      return RESULT_REBUILD_DISABLED;
    }

    // step 3: open table (namespace-scoped; connect uses ns.name() for the
    // vector-bucket storage key and ns.tenant for the backing SAL bucket)
    // The background process has no per-request backend config, so derive it
    // from the configured backend and (for the rgw backend) the bucket's
    // immutable storage mode, mirroring the session-create path.
    BackendConfig backend_config;
    // 根据当前配置选择后台访问向量表的方式。
    const std::string backend_str = cct->_conf.get_val<std::string>("rgw_s3vector_backend");
    // 后端名称无效直接返回参数错误，此处不重新排队。
    if (int ret = get_backend_type(backend_str, backend_config.backend_type); ret < 0) {
      ldpp_dout(this, 1) << "ERROR: unrecognized backend type: " << backend_str << dendl;
      return -EINVAL;
    }
    // 只有网关后端需要区分原生向量桶与普通存储桶。
    if (is_rgw_backend(backend_config.backend_type)) {
      StorageMode mode;
      // 同步读取桶的存储模式，查不到桶时辅助函数会回退到配置默认值。
      if (int r = get_bucket_storage_mode(this, driver, table_name.ns, bucket_name, mode, null_yield); r < 0) {
        ldpp_dout(this, 1) << "ERROR: failed to read vector bucket storage mode for "
            << bucket_name << ": " << r << dendl;
        return r;
      }
      // 连接数据表和定位锁对象共用此次解析的模式。
      backend_config.storage_mode = mode;
    }

    int connect_result = 0;
    // 后台用自己的上下文建立连接，不保留写入请求的连接。
    LanceDBConnection* conn = s3vector::connect(this, driver, table_name.ns, bucket_name, backend_config, connect_result);
    // 连接失败统一返回输入输出错误，尚未进入构建失败的重试分支。
    if (!conn) {
      ldpp_dout(this, 5) << "WARNING: cannot connect to database for "
          << bucket_name << ", skipping" << dendl;
      return -EIO;
    }
    LanceDBTable* table = nullptr;
    char* open_error_message = nullptr;
    // 按索引名打开表，库报错或没有返回句柄都归为表不存在。
    if (const LanceDBError oerr = lancedb_connection_open_table(conn, index_name.c_str(), &table, &open_error_message);
        oerr != LANCEDB_SUCCESS || !table) {
      ldpp_dout(this, 5) << "WARNING: cannot open table "
          << bucket_name << "." << index_name << ", may have been deleted, error: "
          << (open_error_message ? open_error_message : "unknown") << dendl;
      // 打开失败时尚未建立清理守卫，需手动释放错误文本和连接。
      lancedb_free_string(open_error_message);
      lancedb_connection_free(conn);
      return -ENOENT;
    }

    // 把成功打开的表与所属连接绑定到本轮评估的作用域。
    struct table_guard_t {
      // 表句柄供统计查询和同步构建共用。
      LanceDBTable* table;
      // 保留连接直至表句柄释放。
      LanceDBConnection* conn;
      // 后续任一返回路径都先关闭表再释放连接。
      ~table_guard_t() {
        lancedb_table_free(table);
        lancedb_connection_free(conn);
      }
    } table_guard{table, conn};

    // step 4: get index stats(lanceDB index stats are global ground truth, no lock needed, it does not reflect deleted rows)
    // 抢锁前查询向量索引覆盖量，过滤无需竞争的表。
    auto stats_result = get_vector_index_stats(table);
    // 统计失败时不推测行数，也不自动恢复待检查标记。
    if (!stats_result) {
      ldpp_dout(this, 1) << "ERROR: failed to get index stats for "
          << bucket_name << "." << index_name << dendl;
      return -EIO;
    }
    const auto& vector_index_status = *stats_result;

    ldpp_dout(this, 1) << "INFO: index stats for " << bucket_name << "." << index_name
        << ": indexed=" << vector_index_status.num_indexed_rows
        << " unindexed=" << vector_index_status.num_unindexed_rows
        << " num_indices=" << vector_index_status.num_indices << dendl;

    // step 4b: minimum row count check
    // 最小规模按行数判断，已覆盖和未覆盖的行都计入。
    const uint64_t min_rows = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_min_rows");
    const uint64_t total_rows_int = vector_index_status.num_indexed_rows + vector_index_status.num_unindexed_rows;
    // 总行数等于下限时仍可继续检查比例。
    if (total_rows_int < min_rows) {
      ldpp_dout(this, 5) << "INFO: " << bucket_name << "." << index_name
          << " has " << total_rows_int << " rows, below minimum " << min_rows
          << " for index build" << dendl;
      return RESULT_SKIPPED;
    }

    // step 5: insert ratio pre-check (stats are global ground truth, no lock needed)
    const double total_rows = static_cast<double>(total_rows_int);
    bool insert_rebuild = false;
    // 仅在有行且启用插入阈值时计算比例，避免空表除零。
    if (total_rows > 0 && insert_ratio_threshold > 0.0) {
      // 未索引行占总行数的比例取自表统计，与本次写入批量无关。
      const double insert_ratio = static_cast<double>(vector_index_status.num_unindexed_rows) / total_rows;
      // 达到阈值即触发，无需同时满足删除条件。
      insert_rebuild = (insert_ratio >= insert_ratio_threshold);
      ldpp_dout(this, 5) << "INFO: insert ratio for " << bucket_name << "." << index_name
          << ": " << insert_ratio << " (threshold=" << insert_ratio_threshold << ")" << dendl;
    }

    // Evaluate the delete ratio from ground-truth ghost rows. Unlike the old
    // persisted global_delete_count, num_deleted_rows needs no distributed lock:
    // it is authoritative, shared across instances, and self-resets on
    // compaction. Returns false (do not rebuild) when the count is unavailable
    // (-1), zero, or below threshold.
    // 两次判断都沿用先前的已索引行数，每次重新查询删除行数。
    const auto evaluate_delete_rebuild = [&](const char* when) -> bool {
      // 还没有已覆盖行或已关闭删除阈值时跳过删除判断。
      if (vector_index_status.num_indexed_rows == 0 || delete_ratio_threshold <= 0.0) {
        return false;
      }
      // 读取仍在数据集中的删除标记，压实可能已清掉部分标记。
      const int64_t deleted_rows = get_deleted_row_count(table);
      // 零表示没有待清理行，负值表示不可知，两者均不触发删除重建。
      if (deleted_rows <= 0) {
        if (deleted_rows < 0) {
          ldpp_dout(this, 5) << "INFO: deleted-row count unavailable for "
              << bucket_name << "." << index_name
              << ", skipping delete-ratio check (" << when << ")" << dendl;
        }
        return false;
      }
      // 删除占比的分母是已索引行与删除行之和，不含未索引行。
      const double delete_ratio = static_cast<double>(deleted_rows)
          / (static_cast<double>(vector_index_status.num_indexed_rows) + deleted_rows);
      ldpp_dout(this, 5) << "INFO: delete ratio for " << bucket_name << "." << index_name
          << ": " << delete_ratio << " (threshold=" << delete_ratio_threshold
          << ", deleted_rows=" << deleted_rows << ", " << when << ")" << dendl;
      // 等于删除阈值也满足条件。
      return delete_ratio >= delete_ratio_threshold;
    };

    // step 5b: delete ratio pre-check — ground-truth ghost count from LanceDB,
    // no local counter needed (num_deleted_rows is authoritative across instances).
    // 无锁预判减少不必要的锁对象操作。
    bool delete_rebuild = evaluate_delete_rebuild("pre-check");

    // 两项均未触发时结束本次评估，后续变更可再次登记。
    if (!insert_rebuild && !delete_rebuild) {
      ldpp_dout(this, 1) << "INFO: " << bucket_name << "." << index_name
          << " below rebuild thresholds, skipping" << dendl;
      return RESULT_SKIPPED;
    }

    // step 6: acquire distributed lock to serialize the rebuild (and its LanceDB
    // metadata commit) against other instances — concurrent commits cause
    // CommitConflict. The rebuild decision itself is now lock-free (above).
    // 把工作协程传给存储操作，等待锁对象读写期间可让出线程。
    optional_yield y(yield);
    // The lock object lives in the bucket that backs this vector bucket's storage.
    // For the local backend there is no such bucket; value_or keeps the previous
    // behavior (the load fails -ENOENT and the rebuild is skipped quietly).
    // 未指定存储模式时仍按普通桶定位锁。
    const StorageMode mode = backend_config.storage_mode.value_or(StorageMode::S3_BUCKET);
    // 先取得跨网关持有权，成功之前不会调用建索引接口。
    auto lock_result = try_acquire_lock(table_name.ns, mode, bucket_name, index_name, y);
    // 空令牌需要结合返回码区分存储错误和普通跳过。
    if (lock_result.token.empty()) {
      // 除目标不存在外，探测桶或创建锁返回的负值都会触发重试。
      if (lock_result.ret < 0 && lock_result.ret != -ENOENT) {
        // MAJOR error: the lock-storage bucket could not be accessed, so no rebuild
        // can run for this index. Surface it loudly (ERROR log + event-log entry +
        // perf counter) instead of silently skipping, so operators can see that the
        // index is not being rebuilt. The daemon keeps serving every other table.
        ldpp_dout(this, 0) << "ERROR: s3vectors background rebuild cannot access lock "
            "storage for " << bucket_name << "." << index_name << " (ret="
            << lock_result.ret << "); index will NOT be rebuilt until resolved" << dendl;
        record_event(rebuild_event_t::Type::LOCK_BUCKET_LOAD_FAIL,
                     table_name.ns.name(), bucket_name, index_name);
        // Re-queue so we retry once the lock bucket recovers.
        // 恢复本次已被扫描取走的标记，无需等到下一次写入。
        restore_pending(table_name);
        return lock_result.ret;
      }
      // Benign: lock held by another RGW instance (it will rebuild the index),
      // or the bucket is gone (nothing to rebuild). Do NOT restore into
      // pending_mutations — the table re-enters naturally on the next
      // notify_index_mutation, preventing a tight spawn→open→skip loop.
      ldpp_dout(this, 5) << "INFO: lock held by another process (or bucket gone) for "
          << bucket_name << "." << index_name << ", skipping" << dendl;
      // 竞争未赢、桶消失或正文无法解析时不主动重新排队。
      return RESULT_SKIPPED;
    }
    const std::string& lock_token = lock_result.token;

    {
      // 在同一临界区公布持有者和初始版本，供续期扫描读取。
      std::lock_guard lg(active_builds_mutex);
      const auto now = ceph::coarse_real_clock::now();
      // 首次续期从登记时刻起算，此时尚未失锁也没有续期在途。
      active_locks[table_name] = {lock_token, lock_result.etag,
                                   now, false, now, 0, mode};
    }

    // 用局部守卫覆盖锁内复查早退、正常完成和异常展开。
    struct lock_guard_t {
      // 通过管理器访问本机登记和存储层释放接口。
      Manager* mgr;
      // 用完整表键撤销本机续期登记。
      const table_name_t& table_name;
      // 释放时必须回到抢锁所用的存储桶类型。
      StorageMode mode;
      // 桶名与命名空间一起定位存储桶。
      const std::string& bucket_name;
      // 从索引名恢复要释放的锁键。
      const std::string& index_name;
      // 保留本轮令牌，收尾时与存储端重新比对。
      const std::string& token;
      // 释放操作仍可通过当前协程等待存储响应。
      optional_yield y;
      // 先停止新续期，再到存储端验证归属并尝试删除。
      ~lock_guard_t() {
        {
          // 与续期扫描和回写互斥，移除后迟到结果会被丢弃。
          std::lock_guard lg(mgr->active_builds_mutex);
          mgr->active_locks.erase(table_name);
        }
        // 退出本地临界区后执行读删操作，其他表可同时登记或收尾。
        mgr->release_lock(table_name.ns, mode, bucket_name, index_name, token, y);
      }
    } lock_guard{this, table_name, mode, bucket_name, index_name, lock_token, y};

    // step 7: re-check the delete ratio under the lock. num_deleted_rows is
    // ground truth, so if another instance compacted this index between our
    // lock-free pre-check and acquiring the lock, the ghost count is now lower
    // and we can skip a now-redundant delete-only rebuild. (An insert-triggered
    // rebuild proceeds regardless — it re-indexes live rows and clears ghosts.)
    // 仅靠删除触发时锁内再查，比例下降或统计不可用都会经守卫释放锁。
    if (delete_rebuild && !insert_rebuild && !evaluate_delete_rebuild("under-lock")) {
      ldpp_dout(this, 1) << "INFO: " << bucket_name << "." << index_name
          << " delete ratio dropped under lock (another instance compacted), "
             "skipping" << dendl;
      return RESULT_SKIPPED;
    }

    // step 9: get distance metric for index config
    // 取表元数据中的距离度量，读取失败会得到未知值。
    DistanceMetric metric = s3vector::get_distance_metric(table, this);
    // 余弦度量单独映射，未知值与欧氏距离都使用库的 L2 类型。
    LanceDBDistanceType distance_type = to_lancedb_distance(metric);

    // step 10: run the vector index build
    ldpp_dout(this, 1) << "INFO: starting vector index build for "
        << bucket_name << "." << index_name
        << " (unindexed=" << vector_index_status.num_unindexed_rows
        << ", insert_rebuild=" << insert_rebuild
        << ", delete_rebuild=" << delete_rebuild << ")" << dendl;

    // 同步构建期间主循环仍可按登记的令牌与版本续期。
    int build_ret = run_vector_index_build(table, distance_type);

    // step 11: check if the lock was lost during the build (detected by main-loop refresh)
    bool lock_lost = false;
    {
      // 与续期协程的失锁标记回写同步，读取当前登记状态。
      std::lock_guard lg(active_builds_mutex);
      auto it = active_locks.find(table_name);
      // 只有仍登记的表才能提供本地失锁记录。
      if (it != active_locks.end()) {
        lock_lost = it->second.lock_lost;
      }
    }

    // 检测到失锁仅告警，既不撤销已完成的构建也不改写返回码。
    if (lock_lost) {
      ldpp_dout(this, 1) << "WARNING: lock was lost during build for "
          << bucket_name << "." << index_name << dendl;
    }

    // 以构建调用的结果决定是否重新排队。
    if (build_ret == 0) {
      // 成功后补读统计仅供日志使用，失败不改变构建结果。
      auto post_stats = get_vector_index_stats(table);
      if (post_stats) {
        ldpp_dout(this, 1) << "INFO: vector index build complete for "
            << bucket_name << "." << index_name
            << " (indexed=" << post_stats->num_indexed_rows
            << ", unindexed=" << post_stats->num_unindexed_rows << ")" << dendl;
      } else {
        ldpp_dout(this, 1) << "INFO: vector index build complete for "
            << bucket_name << "." << index_name << dendl;
      }
    // 判为不可支持的错误不立即重试，等待后续变更重新触发。
    } else if (build_ret == -ENOTSUP) {
      ldpp_dout(this, 1) << "WARNING: vector index build not possible for "
          << bucket_name << "." << index_name
          << " (permanent error, not retrying)" << dendl;
    } else {
      ldpp_dout(this, 1) << "ERROR: vector index build FAILED for "
          << bucket_name << "." << index_name
          << " (transient error, will retry)" << dendl;
      // 其余构建错误恢复待检查标记，下一轮可重新竞争锁。
      restore_pending(table_name);
    }

    // 返回前先析构锁守卫，再按创建的逆序释放表和连接。
    return build_ret;
  }

  // ============================================================================
  // Lock refresh: keep distributed locks alive during long builds
  // ============================================================================

  // Scan the active locks and refresh any whose interval (TTL/3) has elapsed.
  //
  // The scan holds active_builds_mutex only for a short, I/O-free critical section
  // to snapshot the due locks and claim each one (refresh_in_flight=true). The
  // actual lock-refresh I/O is then performed by one refresh_one_lock() coroutine
  // PER lock, spawned on the main-loop io_context (never the blocking build-worker
  // pool). So:
  //   - the mutex is never held across I/O -> build start/finish on OTHER tables
  //     is not blocked by refresh I/O;
  //   - refreshes of different locks run concurrently -> a whole pass costs ~1 RTT
  //     instead of N*RTT, so the TTL/3 deadline holds even at a high
  //     max_concurrent_rebuilds (many simultaneous active locks).
  // 主循环分批认领到期锁，把每把锁的存储操作交给独立协程。
  void refresh_active_locks(boost::asio::yield_context /*yield*/) {
    // 已收到停止请求时不再发起新的续期批次。
    if (shutdown) return;

    const uint64_t lock_ttl = cct->_conf.get_val<uint64_t>("rgw_s3vector_index_lock_ttl_seconds");
    // 续期间隔按租期秒数整除三，实际检查还受扫描周期限制。
    const auto refresh_interval = std::chrono::seconds(lock_ttl / 3);
    const auto now = ceph::coarse_real_clock::now();

    // snapshot the locks due for refresh under a short, I/O-free lock.
    // 快照复制表键、桶模式、持有者与版本，离开互斥区后无需引用映射元素。
    struct due_lock_t { table_name_t name; StorageMode mode; std::string token; std::string etag; };
    std::vector<due_lock_t> lockers_in_work;
    {
      // 把检查和认领放在同一临界区，防止与构建收尾或续期回写交错。
      std::lock_guard lg(active_builds_mutex);
      // 遍历本进程已拿到分布式锁的表，尚在预检查的任务没有条目。
      for (auto& [name, lock] : active_locks) {
        // 失锁后停止刷新，在途标记则阻止重复使用同一个旧版本。
        if (lock.lock_lost || lock.refresh_in_flight) continue;
        // 尚未跨过续期间隔的锁留待后续扫描。
        if (now - lock.last_refresh < refresh_interval) continue;
        // 先标记在途，再复制该轮锁信息供临界区外的协程使用。
        lock.refresh_in_flight = true;  // claim: the next scan skips this lock until
                                        // refresh_one_lock writes back and clears it.

        //the vector contain only the locks that are due for refresh, i.e. locks that have not been refreshed in the last TTL/3 seconds and are not already being refreshed.
        //so we can spawn one coroutine per lock to refresh them concurrently.
        // 复制版本与令牌，让迟到的回调能够识别锁是否已换代。
        lockers_in_work.push_back({name, lock.mode, lock.token, lock.etag});
      }
    }

    // spawn one independent refresh coroutine per due lock. per-lock serialization
    // is guaranteed by refresh_in_flight (above); cross-lock parallelism comes from
    // these running concurrently on the main-loop io_context.
    // 释放活动表互斥锁后逐项派发，不等待前一把锁的存储操作完成。
    for (const auto& d : lockers_in_work) {
      // 把各续期协程安排在专用主循环上，避免依赖建索引线程空闲。
      boost::asio::spawn(make_strand(main_loop_io_context), std::allocator_arg, make_stack_allocator(),
          [this, d](boost::asio::yield_context y) {
            // 按值捕获的快照在扫描函数返回后仍可使用。
            refresh_one_lock(d.name, d.mode, d.token, d.etag, y);
          },
          [this, name = d.name, token = d.token](std::exception_ptr eptr) {
            // 正常返回已在续期函数中收尾，异常才需要补清在途标记。
            if (!eptr) return;
            // on exception the normal write-back did not run: release our in-flight
            // claim (only if still our generation) so the lock is retried next scan.
            {
              // 异常路径也要与本地移除和新一轮登记互斥。
              std::lock_guard lg(active_builds_mutex);
              auto it = active_locks.find(name);
              // 只有同一代锁仍存在时才允许下一轮重新认领。
              if (it != active_locks.end() && it->second.token == token) {
                it->second.refresh_in_flight = false;
              }
            }
            try {
              // 先恢复可重试状态，再展开异常取得错误信息。
              std::rethrow_exception(eptr);
            } catch (const std::exception& e) {
              ldpp_dout(this, 0) << "ERROR: lock refresh coroutine exception for "
                  << name.bucket << "." << name.index << ": " << e.what() << dendl;
            }
          });
    }
  }

  // Refresh a single distributed lock. Runs OUTSIDE active_builds_mutex: the RADOS
  // round-trip (refresh_lock_object) is done unlocked, and the mutex is re-acquired
  // only briefly to write the result back. On write-back the entry is re-validated
  // — it may have been erased by a finished build, or released and re-acquired by a
  // new build under a different token — before the result is applied.
  // 用快照中的版本续期，等待结束后重新核实本地登记仍属于原持有者。
  void refresh_one_lock(const table_name_t& name,
                        StorageMode mode,
                        const std::string& token,
                        const std::string& etag,
                        boost::asio::yield_context yield) {
    // 按表的索引名定位需要更新的锁正文。
    const std::string lock_key = make_lock_key(name.index);
    //the actual refresh I/O is done outside the lock, so it doesn't block other builds or refreshes.
    // 不占用活动表互斥锁等待条件覆盖，期间构建可能已经结束。
    const auto result = refresh_lock_object(name.ns, mode, name.bucket, lock_key, token, etag,
                                            optional_yield(yield));
    const auto now = ceph::coarse_real_clock::now();

    // 存储操作返回后重新加锁，不能继续假定派发时的条目有效。
    std::lock_guard lg(active_builds_mutex);//this lock is only held for a short time to update the lock state, so it doesn't block other builds or refreshes.
    auto it = active_locks.find(name);
    // 构建已撤销登记时不重建条目。
    if (it == active_locks.end()) {
      // the build finished and erased the lock while we were refreshing it.
      return;
    }
    auto& lock = it->second;
    // 同名表已被新令牌接管时，旧回调不能清除新任务的在途标记。
    if (lock.token != token) {
      // stale generation: the lock was released and re-acquired by a new build.
      // Leave the new generation's state (incl. its own refresh_in_flight) alone.
      return;
    }
    // 确认仍为本轮持有者后解除认领，使普通失败可以重试。
    lock.refresh_in_flight = false;  // release our claim on this generation
    // 已标失锁的条目不再接受版本更新。
    if (lock.lock_lost) return;      // already marked lost by an earlier pass

    // 仅确认写入成功才推进版本和下次续期的时间基准。
    if (result.ret == 0) {
      // a new etag means the lock was successfully refreshed. 
      // 下次条件写必须匹配本次成功提交的正文摘要。
      lock.etag = result.new_etag;
      // the lock timestamp is updated to the current time, the lock is still for another TTL seconds.
      // 以写入返回时刻重新计时，并累计本轮成功次数。
      lock.last_refresh = now;
      ++lock.refresh_count;
      ldpp_dout(this, 10) << "INFO: refreshed lock for "
          << name.bucket << "." << name.index << dendl;
      record_event(rebuild_event_t::Type::LOCK_REFRESH, name.ns.name(), name.bucket, name.index);
    // 条件失效说明旧版本已不能用于续期，后续扫描跳过此锁。
    } else if (result.ret == -ERR_PRECONDITION_FAILED) {
      // lock_lost: another instance reclaimed the lock (stolen) while we were refreshing it. mark it lost so the build can skip metadata updates.
      // 通知构建协程在返回时报告失锁，同步建索引调用仍会继续。
      lock.lock_lost = true;
      ldpp_dout(this, 1) << "WARNING: lock lost (stolen) for "
          << name.bucket << "." << name.index
          << " during active build" << dendl;
      record_event(rebuild_event_t::Type::LOCK_LOST, name.ns.name(), name.bucket, name.index);
    } else {
      // 其他错误保留旧版本和上次成功时间，下轮扫描可再次尝试。
      ldpp_dout(this, 1) << "WARNING: failed to refresh lock for "
          << name.bucket << "." << name.index
          << " (ret=" << result.ret << "), will retry" << dendl;
      record_event(rebuild_event_t::Type::LOCK_REFRESH_FAIL, name.ns.name(), name.bucket, name.index);
    }
  }

  // ============================================================================
  // Control-message / session loop
  // ============================================================================
  //
  // Runs on the build-worker io_context (the multi-threaded pool), NOT on the
  // dedicated main-loop thread. SESSION_CREATE/SESSION_DELETE perform synchronous
  // blocking LanceDB FFI (create / free a session); keeping them off the main loop
  // means that blocking can never stall the main loop's periodic lock refresh. A
  // single coroutine drains the whole queue, so all control messages (REMOVE /
  // SESSION_CREATE / SESSION_DELETE) stay strictly ordered without an extra strand.
  // 工作池中的单个消费协程负责处理索引移除和会话生命周期消息。
  void process_messages(boost::asio::yield_context yield) {
    ldpp_dout(this, 5) << "INFO: start processing control messages" << dendl;
    // 每批开始前检查停机标志，批内按队列顺序继续消费。
    while (!shutdown) {
      // consume control messages (REMOVE / SESSION_CREATE / SESSION_DELETE)
      // 一次取出当前可用的控制消息，回调返回只结束这一条的处理。
      messages.consume_all([this](auto message) {
        // 接管生产者移交的裸指针，所有早退路径都会回收消息。
        std::unique_ptr<message_t> message_guard(message);
        // 分别取表键和桶级键，避免会话操作依赖索引名。
        const auto table_name = std::move(message->table_name);
        const auto session_name = std::move(message->session_name);
        switch(message->type) {
          // 索引已由前台删除，后台只清除跟踪记录，不取消已派发的任务。
          case message_t::Op::REMOVE:
            {
              ldpp_dout(this, 20) << "INFO: received remove message for table: " << table_name.bucket << "." << table_name.index << dendl;
              // 与前台登记和扫描取批互斥，同时删除待检查标记与冷却记录。
              std::lock_guard lg(pending_mutex);
              pending_mutations.erase(table_name);
              last_rebuild_epoch.erase(table_name);
              return;
            }
          // 前台缓存未命中时请求创建会话，重复消息可在这里合并。
          case message_t::Op::SESSION_CREATE:
            {
              ldpp_dout(this, 20) << "INFO: received session create message for bucket: " << session_name.second <<
                " of namespace: " << session_name.first << dendl;
              {
                // 共享锁只覆盖缓存查询，避免创建过程中长期阻塞前台查找。
                std::shared_lock l(sessions_mutex);
                // 前一条消息可能已填充同一桶的缓存，命中即结束本条处理。
                if (sessions.find(session_name) != sessions.end()) {
                  ldpp_dout(this, 20) << "INFO: session already exists for bucket: " << session_name.second <<
                    " of namespace: " << session_name.first << dendl;
                  return;
                }
              }

              // Session messages are processed serially. Keep bucket I/O and
              // session construction outside the lock used by session readers.
              // 在锁外读取消费时的后端配置。
              const std::string backend_str = cct->_conf.get_val<std::string>("rgw_s3vector_backend");
              BackendType backend_type;
              // 无法识别后端时丢弃本条消息，后续缓存未命中可再次请求。
              if (int ret = get_backend_type(backend_str, backend_type); ret < 0) {
                ldpp_dout(this, 1) << "ERROR: unrecognized backend type: " << backend_str << dendl;
                return;
              }
              LanceDBSession* session = nullptr;

              // To pass custom LanceDBSessionOptions for cache sizes etc.
              // 空选项让会话使用库的默认配置。
              const LanceDBSessionOptions* options = nullptr;

              // NOTE: this is a synchronous blocking FFI call; it runs here on the
              // worker pool precisely so it cannot block the main loop's refresh.
              // 网关后端需要把存储驱动和桶寻址方式绑定到会话。
              if (is_rgw_backend(backend_type)) {
                StorageMode mode;
                // 从消息副本取得命名空间，存储模式解析失败时不发布会话。
                if (int r = get_bucket_storage_mode(this, driver, message->ns,
                                                    session_name.second, mode, null_yield); r < 0) {
                  ldpp_dout(this, 1) << "ERROR: failed to read vector bucket storage mode: " << r << dendl;
                  return;
                }
                // 原生向量桶按账户或租户寻址，普通桶按租户寻址。
                const bool use_vector_bucket = uses_vector_bucket_storage(mode);
                // 使用管理器及其驱动创建可跨请求复用的网关会话。
                session = create_rgw_session(this, driver,
                    use_vector_bucket ? message->ns.name() : message->ns.tenant,
                    use_vector_bucket, options);
              } else {
                // 非网关后端直接用外部库的默认会话。
                session = lancedb_session_new(options);
              }
              // 创建失败保留缓存缺失状态，当前不自动重复入队。
              if (!session) {
                ldpp_dout(this, 1) << "ERROR: failed to create session for bucket: " << session_name.second <<
                  " of namespace: " << session_name.first << dendl;
                return;
              }
              ldpp_dout(this, 20) << "INFO: created session for bucket: " << session_name.second <<
                " of namespace: " << session_name.first << dendl;

              // 在发布前接管外部句柄，未插入缓存时也可自动释放。
              SessionPtr session_ptr(session, LanceDBSessionDeleter());
              // 独占锁覆盖插入，与前台共享读取和移除操作互斥。
              std::unique_lock l(sessions_mutex);
              // 按桶级键插入，不替换已存在的同名会话。
              sessions.emplace(session_name, std::move(session_ptr));
              return;
            }
          // 删除消息撤下缓存引用，不要求正在使用会话的连接同步结束。
          case message_t::Op::SESSION_DELETE:
            {
              ldpp_dout(this, 20) << "INFO: received session delete message for bucket: " << session_name.second <<
                " of namespace: " << session_name.first << dendl;
              // 独占锁阻止新的查找与移除同一条目交错。
              std::unique_lock l(sessions_mutex);
              // 未命中说明没有缓存引用需要撤销，重复删除直接结束。
              if (sessions.erase(session_name) > 0) {
                ldpp_dout(this, 20) << "INFO: deleted session for bucket: " << session_name.second <<
                  " of namespace: " << session_name.first << dendl;
              } else {
                ldpp_dout(this, 20) << "INFO: session doesn't exist for bucket: " << session_name.second <<
                  " of namespace: " << session_name.first << dendl;
              }
              return;
            }
          // 未识别的操作不改动状态，由消息守卫回收。
          default:
            return;
        }
      });

      // 本批结束后让出工作线程，下一轮再检查停机和新消息。
      async_sleep(yield, idle_sleep);
    }
    ldpp_dout(this, 5) << "INFO: stopped processing control messages" << dendl;
  }

  // ============================================================================
  // Main processing loop
  // ============================================================================

  // 专用主循环按并发名额和冷却期派发评估，每轮还要为已有构建续锁。
  void process_tables(boost::asio::yield_context yield) {
    ldpp_dout(this, 5) << "INFO: start processing tables" << dendl;
    // 停机标志在每轮入口检查，已派发任务由工作池收尾。
    while (!shutdown) {
      // 每轮重读并发上限，调整后无需重建管理器。
      const int max_concurrent = cct->_conf.get_val<int64_t>("rgw_s3vector_max_concurrent_rebuilds");
      // 冷却期以秒计，按表与上次评估的纪元秒比较。
      const auto cooldown = std::chrono::seconds(
          cct->_conf.get_val<uint64_t>("rgw_s3vector_index_rebuild_cooldown"));

      // 1. pause switch: rgw_s3vector_max_concurrent_rebuilds == 0 stops the
      // worker from starting new rebuilds. Control messages keep being consumed by
      // the separate process_messages loop (so table/session bookkeeping stays
      // current), and here we skip the table scan below - so pending mutation
      // counters are NOT consumed (no rebuild signal is lost) and no LIMIT_REACHED
      // event is emitted on every scan while paused. We still fall through to
      // refresh_active_locks() so that any build already in flight when the pause
      // took effect keeps its distributed lock alive until it finishes. Raising the
      // value resumes rebuilds normally.
      // 非正上限只暂停新表扫描，保留积压变更并继续为已有任务续期。
      const bool paused = (max_concurrent <= 0);
      if (paused) {
        ldpp_dout(this, 20) << "INFO: background rebuilds paused "
            "(rgw_s3vector_max_concurrent_rebuilds=0), skipping table scan" << dendl;
      }

      // 2. scan pending_mutations for tables needing a rebuild.
      // Copy the set under lock (brief), then iterate the copy lock-free.
      // New mutations arriving during iteration are fine — they stay in the
      // set and will be picked up on the next tick.
      // 暂停时不取走共享集合，恢复后仍能看到这些表。
      if (!paused) {
        std::unordered_set<table_name_t, boost::hash<table_name_t>> work;
        {
          // 在同一临界区复制并清空，解锁后到达的新变更留给下轮。
          std::lock_guard lg(pending_mutex);
          work = pending_mutations;
          pending_mutations.clear();
        }
        // 本批共用一个当前时间，避免遍历中各表使用不同的冷却基准。
        const auto now_epoch = ceph::coarse_real_clock::to_time_t(
            ceph::coarse_real_clock::now());
        // 每个去重后的表键本轮最多派发一次，遍历顺序不保证先来先处理。
        for (auto wit = work.begin(); wit != work.end(); ++wit) {
          const auto& name = *wit;
          // 计数已包含排队中的协程，达到上限就停止派发本批余项。
          if (active_rebuild_count.load(std::memory_order_relaxed) >= max_concurrent) {
            ldpp_dout(this, 1) << "INFO: rebuild concurrency limit reached"
                << " (active_rebuilds=" << active_rebuild_count.load(std::memory_order_relaxed)
                << ", max_concurrent=" << max_concurrent
                << "), deferring remaining tables" << dendl;
            record_event(rebuild_event_t::Type::LIMIT_REACHED, "", "", "",
                         active_rebuild_count.load(std::memory_order_relaxed),
                         max_concurrent);
            // re-queue only the unprocessed entries (from current position onward)
            // 重新取得集合锁，将本批剩余项与扫描期间的新变更合并。
            std::lock_guard lg(pending_mutex);
            // 从当前尚未派发的表开始归还，之前派发的表由各自任务负责。
            for (auto rem = wit; rem != work.end(); ++rem) {
              pending_mutations.insert(*rem);
            }
            break;
          }

          // cooldown check: read the per-table last-rebuild epoch atomically
          {
            // 此处查表未持有待检查集合锁，原子时间值本身不能保护并发插入或擦除。
            auto it = last_rebuild_epoch.find(name);
            // 缺少冷却记录时继续检查本机持锁状态。
            if (it != last_rebuild_epoch.end()) {
              const int64_t last = it->second.load(std::memory_order_relaxed);
              // 间隔不足时只推迟本表，恰好达到冷却期即可继续。
              if (now_epoch - last < cooldown.count()) {
                ldpp_dout(this, 20) << "INFO: table " << name.bucket << "." << name.index
                    << " under cooldown, re-queuing" << dendl;
                // 放回待检查集合，避免冷却期间的变更需要再次写入才能触发。
                restore_pending(name);
                continue;
              }
            }
          }

          // fast-path dedup: skip if this instance already holds the distributed
          // lock for this table. The authoritative dedup is the distributed lock
          // itself; restore_pending() handles the race window between here and
          // lock acquisition.
          {
            // 与工作协程登记和移除活动锁互斥，先过滤已在本机持锁的表。
            std::lock_guard lg(active_builds_mutex);
            // 已持锁时保留新变更，不重复占用工作池名额。
            if (active_locks.count(name)) {
              restore_pending(name);
              continue;
            }
          }

          // 派发前先增加在途数，防止同一轮扫描超额投递。
          perf_counters_->set(l_rgw_s3v_bg_rebuilds_active,
                              active_rebuild_count.fetch_add(1, std::memory_order_relaxed) + 1);

          ldpp_dout(this, 1) << "INFO: spawning rebuild coroutine for "
              << name.bucket << "." << name.index
              << " (active_rebuilds=" << active_rebuild_count.load(std::memory_order_relaxed)
              << "/" << max_concurrent << ")" << dendl;

          record_event(rebuild_event_t::Type::SPAWN, name.ns.name(), name.bucket, name.index,
                       active_rebuild_count.load(std::memory_order_relaxed),
                       max_concurrent);

          // 把表键复制到工作池协程，扫描批次销毁后仍能独立处理。
          boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
              [this, table_name = name, max_concurrent](boost::asio::yield_context yield) {
            // 从协程实际开始执行时计时，不含在工作池排队的时间。
            const auto build_start = ceph::coarse_real_clock::now();
            // 返回码同时决定冷却时间是否推进和本轮结果分类。
            const int rc = process_table(table_name, yield);
            // Update the last-evaluation epoch for every outcome that does NOT
            // put the table back into pending_mutations:
            //   rc == 0  (RESULT_SUCCESS):         successful rebuild
            //   rc == 1  (RESULT_SKIPPED):         below threshold / lock gone
            //   rc == 3  (RESULT_REBUILD_DISABLED): thresholds disabled
            // Excluded (restore_pending was already called, table will retry):
            //   rc == 2  (RESULT_ALREADY_BUILDING): this instance building it
            //   rc <  0  (error):                   transient failure
            // Without this, a RESULT_SKIPPED evaluation (below threshold) does
            // not advance the epoch → cooldown never fires → table is
            // re-selected on every scan tick that has a pending mutation.
            // 成功、普通跳过和阈值停用都更新冷却时间，本机重复和负值不更新。
            if (rc >= 0 && rc != RESULT_ALREADY_BUILDING) {
              // No mutex needed: the map entry was created under pending_mutex
              // by notify_index_mutation, and at most one coroutine reaches
              // this point per table at a time (distributed lock).
              // 此处查找同样未锁住容器，消息消费者可能删除记录，前台也可能插入。
              auto it = last_rebuild_epoch.find(table_name);
              // 仅更新仍存在的时间项，不为已移除的表补建记录。
              if (it != last_rebuild_epoch.end()) {
                // 以评估结束的纪元秒作为新基准，原子写只覆盖该值。
                it->second.store(
                    ceph::coarse_real_clock::to_time_t(ceph::coarse_real_clock::now()),
                    std::memory_order_relaxed);
              }
            // 负值在这里仅记录，是否恢复待检查标记取决于前面的具体失败分支。
            } else if (rc < 0) {
              ldpp_dout(this, 1) << "ERROR: failed to process table: " << table_name.bucket
                  << "." << table_name.index << " with error code: " << rc << dendl;
            }
            ldpp_dout(this, 1) << "INFO: rebuild coroutine finished for "
                << table_name.bucket << "." << table_name.index
                << " (active_rebuilds=" << active_rebuild_count.load(std::memory_order_relaxed)
                << ", rc=" << rc << ")" << dendl;
            const int duration_ms = static_cast<int>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    ceph::coarse_real_clock::now() - build_start).count());
            const auto result = (rc == 0) ? rebuild_event_t::Result::SUCCESS
                              : (rc < 0)  ? rebuild_event_t::Result::FAILURE
                                          : rebuild_event_t::Result::SKIPPED;
            record_event(rebuild_event_t::Type::FINISH, table_name.ns.name(),
                         table_name.bucket, table_name.index,
                         active_rebuild_count.load(std::memory_order_relaxed),
                         max_concurrent, duration_ms, result);
          // 协程返回或抛出异常后由完成回调负责归还并发名额。
          }, [this, table_name = name] (std::exception_ptr eptr) {
            // 异常退出绕过普通返回码处理，需要单独恢复表标记。
            if (eptr) {
              try {
                std::rethrow_exception(eptr);
              } catch (const std::exception& e) {
                ldpp_dout(this, 0) << "ERROR: rebuild coroutine exception for "
                    << table_name.bucket << "." << table_name.index
                    << ": " << e.what() << dendl;
              }
              // 捕获标准异常后把表放回集合，后续扫描可重新派发。
              restore_pending(table_name);
            }
            // 正常返回和已捕获异常都在这里减去本任务占用的名额。
            perf_counters_->set(l_rgw_s3v_bg_rebuilds_active,
                                active_rebuild_count.fetch_sub(1, std::memory_order_relaxed) - 1);
          });
        }
      }// end of scan pending_mutations

      // 3. refresh distributed lock timestamps for active builds
      // 即使停止派发或已达并发上限，当前持锁任务仍需要续期。
      refresh_active_locks(yield);

      // 让出专用线程处理已派发的续期，约一秒后开始下轮扫描。
      async_sleep(yield, idle_sleep);
    }
    ldpp_dout(this, 5) << "INFO: manager stopped. done processing all table and session operations" << dendl;
  }
 
public:

  // 线程停止后销毁管理器，回收尚未被消费的控制消息。
  ~Manager() {
    if (perf_counters_) {
      cct->get_perfcounters_collection()->remove(perf_counters_);
      delete perf_counters_;
      perf_counters_ = nullptr;
    }
    // 只释放队列中剩余的消息，不再执行会话创建等操作。
    messages.consume_all([](auto message) {
      std::unique_ptr<message_t> message_guard(message);
    });
  }

  // 通知轮询协程退出，先回收派发线程再逐个等待构建线程。
  void stop() {
    ldpp_dout(this, 5) << "INFO: manager received stop signal. shutting down..." << dendl;
    // 生产者和循环入口都检查此标志，已经开始的同步调用仍会运行。
    shutdown = true;
    // 撤销两个执行上下文的保活，让没有剩余工作的运行循环自行返回。
    work_guard.reset();
    main_loop_work_guard.reset();

    // Stop the dedicated main-loop thread first: once it exits it spawns no new
    // builds and stops refreshing locks. In-flight builds keep running on the
    // worker pool and are drained below.
    // 先等待专用线程退出，之后工作池不再收到新的扫描派发。
    if (main_loop_thread.joinable()) {
      // 用异步任务执行阻塞的线程回收，当前线程可定时检查进度。
      auto future = std::async(std::launch::async, [this]() { main_loop_thread.join(); });
      // 等待两个轮询间隔后仍未退出才考虑强制停止调度。
      if (future.wait_for(idle_sleep*2) == std::future_status::timeout) {
        // 主循环若已停止，只需等待线程回收结束。
        if (!main_loop_io_context.stopped()) {
          ldpp_dout(this, 5) << "INFO: force shutdown of main loop" << dendl;
          // 停止主循环的事件分派，后续不再续期。
          main_loop_io_context.stop();
        }
        // 超时只触发停止请求，仍要等线程真正退出才继续。
        future.wait();
      }
    }

    // 主循环退出后逐一回收工作池线程。
    for (auto& worker : workers) {
      // 只等待仍可回收的线程。
      if (worker.joinable()) {
        // try graceful shutdown first
        // 异步等待当前线程，结束等待后才继续遍历下一个线程。
        auto future = std::async(std::launch::async, [&worker]() {worker.join();});
        // 每个线程先获得两个轮询间隔的退出等待时间。
        if (future.wait_for(idle_sleep*2) == std::future_status::timeout) {
          // force stop if graceful shutdown takes too long
          // 所有工作线程共用执行上下文，一次停止请求影响整个池。
          if (!io_context.stopped()) {
            ldpp_dout(this, 5) << "INFO: force shutdown of manager" << dendl;
            // 停止派发无法中断正在执行的同步建索引调用。
            io_context.stop();
          }
          // 最终等待没有超时上限，管理器在工作线程退出前保持存活。
          future.wait();
        }
      }
    }
    ldpp_dout(this, 5) << "INFO: manager shutdown ended" << dendl;
  }

  // 分别启动专用扫描线程和承载消息消费与建索引的工作池。
  void init() {
    // cache the daemon identity once so every status report is unambiguously
    // scoped to this instance. host_id is "<instance_id>-<zone>-<zonegroup>";
    // instance_id is the monitor-assigned global_id (leading, dash-free field).
    host_id_ = driver->get_host_id();
    const auto dash = host_id_.find('-');
    instance_id_ = (dash == std::string::npos) ? host_id_ : host_id_.substr(0, dash);

    // Launch the main loop FIRST, before the build-worker pool, on its own
    // dedicated thread (main_loop_io_context, run by a single thread). This is the
    // one coroutine that scans for rebuilds and — critically — refreshes the
    // distributed locks; giving it a private thread means lock refresh can never be
    // starved by the synchronous LanceDB builds that occupy the worker pool below.
    // 先给专用上下文投递扫描协程，再启动驱动它的线程。
    boost::asio::spawn(make_strand(main_loop_io_context), std::allocator_arg, make_stack_allocator(),
        [this](boost::asio::yield_context yield) {
          // 由这个长驻协程周期性派发构建并检查续期。
          process_tables(yield);
        }, [] (std::exception_ptr eptr) {
          // 主循环异常向执行线程传播，此处不自动重启。
          if (eptr) std::rethrow_exception(eptr);
        });
    // 专用线程只驱动主循环上下文，不执行同步构建任务。
    main_loop_thread = std::thread([this]() {
      ceph_pthread_setname("s3v-mainloop");
      try {
        ldpp_dout(this, 10) << "INFO: main loop thread started" << dendl;
        // 处理扫描定时器和异步续期，直至工作耗尽或上下文停止。
        main_loop_io_context.run();
        ldpp_dout(this, 10) << "INFO: main loop thread ended" << dendl;
      } catch (const std::exception& err) {
        ldpp_dout(this, 1) << "ERROR: main loop thread failed with error: " << err.what() << dendl;
        // 线程记录异常后继续抛出，没有恢复扫描的路径。
        throw err;
      }
    });

    // Control-message / session loop: runs on the build-worker pool (below), so its
    // blocking session FFI (SESSION_CREATE/DELETE) never stalls the main loop's lock
    // refresh. A single coroutine keeps all control messages ordered.
    // 控制队列只有一个消费协程，与各表的构建任务共享线程池。
    boost::asio::spawn(make_strand(io_context), std::allocator_arg, make_stack_allocator(),
        [this](boost::asio::yield_context yield) {
          // 先投递消费循环，待下面的工作线程启动后执行。
          process_messages(yield);
        }, [] (std::exception_ptr eptr) {
          // 消费异常交给工作线程处理，不在此处重投消息。
          if (eptr) std::rethrow_exception(eptr);
        });

    // Build-worker pool: runs the per-table build coroutines (process_table) — which
    // block their thread for the whole synchronous LanceDB FFI build — plus the
    // single process_messages coroutine spawned above. The main loop has its own
    // dedicated thread, so these workers no longer need to leave one free for lock
    // refresh; the floor is therefore 1. For full build parallelism, size the pool
    // to rgw_s3vector_max_concurrent_rebuilds — a smaller pool just serializes some
    // builds (and may briefly defer session processing behind a build), it is not a
    // correctness issue.
    // 工作线程数控制实际可同时执行的阻塞调用数，与派发上限分开配置。
    const int configured_workers =
        static_cast<int>(cct->_conf.get_val<int64_t>("rgw_s3vector_background_workers"));
    // 至少保留一个工作线程，即使暂停重建也要能处理会话消息。
    const int num_workers = std::max(1, configured_workers);
    if (configured_workers < 1) {
      ldpp_dout(this, 0) << "WARNING: rgw_s3vector_background_workers="
          << configured_workers << " is below the required minimum of 1; "
          << "using " << num_workers << dendl;
    }
    // 按修正后的数量创建工作线程，专用扫描线程不计入其中。
    for (int i = 0; i < num_workers; ++i) {
      workers.emplace_back(std::thread([this, i]() {
        const auto name = fmt::format("s3v-worker-{}", i);
        ceph_pthread_setname(name.c_str());
        try {
          ldpp_dout(this, 10) << "INFO: worker " << i << " started" << dendl;
          // 各线程从同一上下文接收任务，全部被构建占用时消息消费会延后。
          io_context.run();
          ldpp_dout(this, 10) << "INFO: worker " << i << " ended" << dendl;
        } catch (const std::exception& err) {
          ldpp_dout(this, 1) << "ERROR: worker " << i << " failed with error: " << err.what() << dendl;
          // 工作线程异常继续向外抛出，这里不创建替代线程。
          throw err;
        }
      }));
    }
    ldpp_dout(this, 10) << "INFO: started manager with 1 dedicated main-loop thread + "
        << num_workers << " build-worker threads" << dendl;
  }

  // 将索引移除作为控制消息异步交给消费协程。
  bool notify_index(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name,
      const std::string& index_name, message_t::Op op) {
    // 已观察到停机时拒绝接收，不再分配消息。
    if (shutdown) {
      ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about index: manager is shutting down" << dendl;
      return false;
    }
    // 入队前由局部所有者保管消息，复制表标识以脱离请求生命周期。
    auto message_guard = std::make_unique<message_t>(ns, bucket_name, index_name, op);
    // 仅成功入队才移交所有权，队满时局部对象自动释放消息。
    if (messages.push(message_guard.get())) {
      std::ignore = message_guard.release(); // ownership transferred to the queue
      ldpp_dout(dpp, 20) << "INFO: notified s3vectors manager about index" << dendl;
      return true;
    }
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about index: queue is full" << dendl;
    return false;
  }

  // 写入和删除都只登记表键，行数和删除标志不参与累计或阈值判断。
  bool notify_index_mutation(const DoutPrefixProvider* dpp,
                             const bucket_namespace_t& ns,
                             const std::string& bucket_name,
                             const std::string& index_name,
                             uint64_t row_count,
                             bool is_delete) {
    // 停机期间拒绝登记，前台已完成的数据操作不会回滚。
    if (shutdown) {
      ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about index mutation: manager is shutting down" << dendl;
      return false;
    }
    // 用完整命名空间隔离不同账户下的同名表。
    const table_name_t table_name{ns, bucket_name, index_name};

    {
      // 把待检查标记和首次冷却记录一起写入，与扫描取批和移除消息互斥。
      std::lock_guard lg(pending_mutex);
      // 集合自动合并两次扫描之间针对同一表的多次通知。
      pending_mutations.insert(table_name);
      // create the cooldown entry on first mutation so the coroutine can write
      // the epoch atomically without structural map changes
      // 仅首次登记以零初始化，重复通知不覆盖已有的冷却时间。
      last_rebuild_epoch.emplace(table_name, int64_t{0});
    }
    ldpp_dout(dpp, 20) << "INFO: pending mutation recorded for "
        << ns.name() << "/" << bucket_name << "." << index_name << dendl;
    return true;
  }

  // 会话创建与删除共用控制队列，返回成功只表示消息已交给队列。
  bool notify_session(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, message_t::Op op) {
    // 观察到停机后拒绝新的缓存维护请求。
    if (shutdown) {
      ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about session: manager is shutting down" << dendl;
      return false;
    }
    // 会话以桶为粒度，消息无需绑定具体索引。
    auto message_guard = std::make_unique<message_t>(ns, bucket_name, "", op);
    // 推送成功后消费端接管消息，队满则由当前作用域释放。
    if (messages.push(message_guard.get())) {
      std::ignore = message_guard.release(); // ownership transferred to the queue
      ldpp_dout(dpp, 20) << "INFO: notified s3vectors manager about session" << dendl;
      return true;
    }
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about session: queue is full" << dendl;
    return false;
  }

  // 返回会话的共享引用，让连接在缓存撤销后仍可持有原句柄。
  std::shared_ptr<const LanceDBSession> get_session(const bucket_namespace_t& ns, const std::string& bucket_name) {
    // 在共享锁内完成查找和引用复制，避免与缓存擦除交错。
    std::shared_lock l(sessions_mutex);
    // 同名桶必须再按账户或租户标识区分。
    auto it = sessions.find(session_name_t(ns.name(), bucket_name));
    // 缓存未命中时由连接路径发出创建通知并使用短期连接。
    if (it == sessions.end()) {
      return nullptr;
    }
    // 释放读锁前复制共享指针，后续使用不再占用缓存锁。
    return it->second;
  }

  // Snapshot of this instance's rebuild status + aggregate counters.
  background_status_t get_background_status() {
    background_status_t st;
    st.instance_id = instance_id_;
    st.host_id = host_id_;
    st.active_rebuilds = active_rebuild_count.load(std::memory_order_relaxed);
    st.max_concurrent_rebuilds =
        cct->_conf.get_val<int64_t>("rgw_s3vector_max_concurrent_rebuilds");
    st.num_workers = static_cast<int>(workers.size());
    {
      std::lock_guard lg(pending_mutex);
      st.tables_tracked = static_cast<int>(pending_mutations.size());
    }
    // aggregate counters are exposed via PerfCounters (see the perf collection),
    // not in this admin reply.
    {
      std::lock_guard lg(active_builds_mutex);
      for (const auto& [name, lock] : active_locks) {
        active_build_info_t info;
        info.tenant = name.ns.name();
        info.bucket = name.bucket;
        info.index = name.index;
        info.start_time = lock.start_time;
        info.lock_refreshes = lock.refresh_count;
        st.active_builds_list.push_back(std::move(info));
      }
    }
    return st;
  }

  // Return recorded events, optionally filtered by timestamp and bucket.
  // Hard-caps the result at rgw_s3vector_event_log_size entries (same value as
  // the ring buffer); sets result.truncated + result.total_matched when the
  // filtered set exceeds that cap so the caller can surface it to operators.
  rebuild_events_result_t get_rebuild_events(uint64_t since_epoch,
                                             const std::string& tenant_filter,
                                             const std::string& bucket_filter) {
    const size_t hard_cap = std::max<uint64_t>(
        1, cct->_conf.get_val<uint64_t>("rgw_s3vector_event_log_size"));
    rebuild_events_result_t result;
    std::lock_guard lg(event_log_mutex_);
    result.events.reserve(std::min(event_log_.size(), hard_cap));
    for (const auto& e : event_log_) {
      if (since_epoch > 0) {
        const auto ev_epoch = static_cast<uint64_t>(
            ceph::coarse_real_clock::to_time_t(e.timestamp));
        if (ev_epoch < since_epoch) continue;
      }
      if (!tenant_filter.empty() && e.tenant != tenant_filter) continue;
      if (!bucket_filter.empty() && e.bucket != bucket_filter) continue;
      ++result.total_matched;
      if (result.events.size() < hard_cap) {
        rebuild_event_info_t info;
        info.type = event_type_to_str(e.type);
        info.timestamp = e.timestamp;
        info.tenant = e.tenant;
        info.bucket = e.bucket;
        info.index = e.index;
        info.active_rebuilds = e.active_rebuilds;
        info.max_concurrent = e.max_concurrent;
        info.duration_ms = e.duration_ms;
        info.result = event_result_to_str(e.result);
        info.repeat_count = e.repeat_count;
        result.events.push_back(std::move(info));
      }
    }
    result.truncated = (result.total_matched > result.events.size());
    return result;
  }

  // 借用进程上下文和驱动，为两个独立的执行上下文建立保活守卫。
  Manager(CephContext* _cct, rgw::sal::Driver* _driver) :
    cct(_cct),
    work_guard(boost::asio::make_work_guard(io_context)),
    main_loop_work_guard(boost::asio::make_work_guard(main_loop_io_context)),
    driver(_driver),
    // 控制队列容量为 8192 条，行变更登记不占用这些槽位。
    messages(8192)
  {
    PerfCountersBuilder pcb(cct, "rgw_s3vector_background",
                            l_rgw_s3v_bg_first, l_rgw_s3v_bg_last);
    pcb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
    pcb.add_u64_counter(l_rgw_s3v_bg_rebuilds_started, "rebuilds_started",
                        "Background index rebuilds started");
    pcb.add_u64_counter(l_rgw_s3v_bg_rebuilds_completed, "rebuilds_completed",
                        "Background index rebuilds completed successfully");
    pcb.add_u64_counter(l_rgw_s3v_bg_rebuilds_failed, "rebuilds_failed",
                        "Background index rebuilds that failed");
    pcb.add_u64(l_rgw_s3v_bg_rebuilds_active, "rebuilds_active",
                "Background index rebuilds currently in flight");
    pcb.add_u64_counter(l_rgw_s3v_bg_limit_reached, "limit_reached",
                        "Scans that hit the max concurrent rebuild limit");
    pcb.add_u64_counter(l_rgw_s3v_bg_lock_refresh, "lock_refresh",
                        "Distributed lock refreshes during active builds");
    pcb.add_u64_counter(l_rgw_s3v_bg_lock_lost, "lock_lost",
                        "Distributed locks lost (stolen) during active builds");
    pcb.add_u64_counter(l_rgw_s3v_bg_lock_refresh_fail, "lock_refresh_fail",
                        "Distributed lock refresh failures (transient)");
    pcb.add_u64_counter(l_rgw_s3v_bg_lock_bucket_load_fail, "lock_bucket_load_fail",
                        "Lock-storage bucket load failures that blocked a rebuild (major)");
    perf_counters_ = pcb.create_perf_counters();
    cct->get_perfcounters_collection()->add(perf_counters_);
  }
};

// 进程级唯一所有者负责在驱动切换或网关关闭时销毁后台状态。
std::unique_ptr<Manager> s_manager;

// 由网关启动路径创建管理器并启动两个执行上下文。
bool init(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver) {
  // 已有实例时拒绝重复启动，保留原驱动与线程。
  if (s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to init s3vectors manager: already exists" << dendl;
    return false;
  }
  // 从调用方取得长期使用的进程上下文，不保存调用方的日志前缀对象。
  s_manager = std::make_unique<Manager>(dpp->get_cct(), driver);
  // 构造完成后再启动捕获管理器指针的协程和线程。
  s_manager->init();
  return true;
}

// 在驱动失效前停止后台工作并释放进程级实例。
void shutdown() {
  // 未启动或已经关闭时无需再次清理。
  if (!s_manager) return;
  // 先等使用管理器成员的线程退出。
  s_manager->stop();
  // 销毁缓存、待检查集合以及未消费的控制消息。
  s_manager.reset();
}

// 重载暂停会销毁整个管理器，与仅暂停表扫描的配置不同。
void pause() {
  shutdown();
}

// 使用重载后的驱动新建实例，不回放旧实例尚未处理的通知。
void resume(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver) {
  init(dpp, driver);
}

// 前台写入成功后尝试标记表，通知结果不决定写入响应。
bool notify_index_update(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name, uint64_t row_count) {
  // 管理器缺席时直接返回假，没有备用的持久化通知队列。
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about table update: manager is not initialized" << dendl;
    return false;
  }
  // 传入写入标志，具体是否重建仍由后续扫描读取表统计决定。
  return s_manager->notify_index_mutation(dpp, ns, bucket_name, index_name, row_count, false);
}

// 删除向量成功后登记表，删除键数不等于尚未压实的删除行数。
bool notify_index_delete(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name, uint64_t row_count) {
  // 未初始化时跳过此次登记，原删除操作的结果保持不变。
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about table delete: manager is not initialized" << dendl;
    return false;
  }
  // 删除标志为真也走同一去重集合，不直接执行索引删除。
  return s_manager->notify_index_mutation(dpp, ns, bucket_name, index_name, row_count, true);
}

// 前台移除整张表后请求异步清理本地跟踪记录。
bool notify_index_remove(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name, const std::string& index_name) {
  // 没有管理器时无法投递移除消息。
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about table remove: manager is not initialized" << dendl;
    return false;
  }
  // 传递移除操作码，消费端只清除本表的待检查与冷却记录。
  return s_manager->notify_index(dpp, ns, bucket_name, index_name, Manager::message_t::Op::REMOVE);
}

// 供建立连接的调用方按桶借用已缓存的会话。
std::shared_ptr<const LanceDBSession> get_session(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name) {
  // 无实例与缓存未命中都返回空引用，连接方仍可走短期连接路径。
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get LanceDB session for bucket: manager is not initialized" << dendl;
    return nullptr;
  }
  // 由管理器在读锁保护下取得引用。
  return s_manager->get_session(ns, bucket_name);
}

// 缓存未命中时提交预创建请求，当前请求不等待会话就绪。
bool notify_session_create(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name) {
  // 管理器不可用时无法为后续连接预热缓存。
  if (!s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to notify s3vectors manager about session creation: manager is not initialized" << dendl;
    return false; 
  }
  // 控制队列只接收创建意图，实际后端和桶模式在消费时解析。
  return s_manager->notify_session(dpp, ns, bucket_name, Manager::message_t::Op::SESSION_CREATE);
}

// 桶失效后通知后台撤销可复用会话，已有引用可继续持有。
bool notify_session_delete(const DoutPrefixProvider* dpp, const bucket_namespace_t& ns, const std::string& bucket_name) {
  // 无后台管理器时没有可供移除的本地缓存。
  if (!s_manager) {
    // radosgw-admin can delete vector buckets without starting the manager.
    // There is no cached session to invalidate in that process.
    ldpp_dout(dpp, 20) << "skipping s3vectors session deletion notification: "
                        "manager is not initialized" << dendl;
    return false;
  }
  // 由消费协程按命名空间和桶名移除缓存项。
  return s_manager->notify_session(dpp, ns, bucket_name, Manager::message_t::Op::SESSION_DELETE);
}

background_status_t get_background_status() {
  if (!s_manager) {
    return {};
  }
  return s_manager->get_background_status();
}

rebuild_events_result_t get_rebuild_events(uint64_t since_epoch,
                                           const std::string& tenant_filter,
                                           const std::string& bucket_filter) {
  if (!s_manager) {
    return {};
  }
  return s_manager->get_rebuild_events(since_epoch, tenant_filter, bucket_filter);
}



} // namespace rgw::s3vector
