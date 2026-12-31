// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <algorithm>
#include <fmt/format.h>
#include <fmt/ostream.h>

#include "include/encoding.h"

#include "common/ceph_json.h"
#include "common/likely.h"

#include "rgw_coroutine.h"
#include "rgw_cr_rados.h"
#include "rgw_http_client.h"
#include "rgw_sal_rados.h"

#include "rgw_datalog.h"
#include "rgw_sync.h"
#include "rgw_sync_module.h"
#include "rgw_sync_trace.h"
#include "rgw_sync_policy.h"

#include "rgw_bucket_sync.h"
#include "sync_fairness.h"

// represents an obligation to sync an entry up a given time
// 一项同步请求指向源桶分片，同一分片和代次已有任务时，由在途协程接手较新的时间要求。
struct rgw_data_sync_obligation {
  // 从日志键解析出源桶实例和分片，随后按同步策略查找目标桶。
  rgw_bucket_shard bs;
  // 指定桶索引日志的代次，缺省与第零代不同，重试时缺省项要展开到各代分片。
  std::optional<uint64_t> gen;
  // 常规增量项带数据日志记录号，通知和重试留空，不参与数据日志游标推进。
  // 带位置的任务即使复制失败也会通知跟踪器结束该项，失败重放另依赖重试记录。
  std::string marker;
  // 已同步到此时间可跳过重复工作，零时间通知单独启动时仍要拉取，失败时不写重试项。
  ceph::real_time timestamp;
  // 重试任务置位，成功时只清除时间不晚于本次任务的记录，保留并发写入的新失败。
  bool retry = false;
};

inline std::ostream& operator<<(std::ostream& out, const rgw_data_sync_obligation& o) {
  out << "key=" << o.bs;
  if (o.gen) {
    out << '[' << *o.gen << ']';
  }
  if (!o.marker.empty()) {
    out << " marker=" << o.marker;
  }
  if (o.timestamp != ceph::real_time{}) {
    out << " timestamp=" << o.timestamp;
  }
  if (o.retry) {
    out << " retry";
  }
  return out;
}

class JSONObj;
struct rgw_sync_bucket_pipe;

// 从源区域的数据日志接口取得分片规模，供本地分配同步任务。
struct rgw_datalog_info {
  // 远端字段名为 num_objects，表示日志分片数，和桶内对象数无关。
  uint32_t num_shards;

  // 尚未读取远端配置时不枚举分片。
  rgw_datalog_info() : num_shards(0) {}

  // 将远端日志对象数量映射到本地分片数字段。
  void decode_json(JSONObj *obj);
};

// 每个源区域在本地日志池中单独保存一份同步总状态。
struct rgw_data_sync_info {
  // 总状态决定是否需要初始化和建表，各分片另行决定全量或增量。
  enum SyncState {
    // 在初始化租约下记录本轮实例和各分片的增量起点。
    StateInit = 0,
    // 分片起点已写入，接下来列举桶实例并建立全量同步索引。
    StateBuildingFullSyncMaps = 1,
    // 索引就绪，可以调度分片，此时仍可能有分片尚未开始全量扫描。
    StateSync = 2,
  };

  // 按固定宽度保存阶段编号，重启后据此选择恢复入口。
  uint16_t state;
  // 读取总状态后按此数量分配分片版本跟踪器并读取游标。
  uint32_t num_shards;

  // 初始化时生成随机标识交给同步模块，同一轮恢复时沿用已保存的值。
  uint64_t instance_id{0};

  // 以第二版布局写总状态，第一版读者仍可读取开头两个字段。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(state, bl);
    encode(num_shards, bl);
    // 将新增的实例标识放在旧字段之后，保留原有顺序。
    encode(instance_id, bl);
    ENCODE_FINISH(bl);
  }

  // 从版本封装中恢复总状态，分片位置由调用方另读。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(2, bl);
     decode(state, bl);
     decode(num_shards, bl);
     // 第一版没有实例标识，跳过时保留成员原值，新对象默认为零。
     if (struct_v >= 2) {
       decode(instance_id, bl);
     }
     // 按封装长度结束本条记录，越过本版本不认识的尾部字段。
     DECODE_FINISH(bl);
  }

  // 将内部阶段编号转换成同步状态接口使用的字符串。
  void dump(Formatter *f) const {
    std::string s;
    switch ((SyncState)state) {
      case StateInit:
	s = "init";
	break;
      case StateBuildingFullSyncMaps:
	s = "building-full-sync-maps";
	break;
      case StateSync:
	s = "sync";
	break;
      // 未识别的编号输出为未知状态，避免误报为正在同步。
      default:
	s = "unknown";
	break;
    }
    encode_json("status", s, f);
    encode_json("num_shards", num_shards, f);
    encode_json("instance_id", instance_id, f);
  }
  // 解析总状态的文本表示，只有两个明确的后续阶段可以跳过初始化。
  void decode_json(JSONObj *obj) {
    std::string s;
    JSONDecoder::decode_json("status", s, obj);
    // 建表阶段仍需生成全量索引。
    if (s == "building-full-sync-maps") {
      state = StateBuildingFullSyncMaps;
    // 常规同步阶段由各分片决定从哪里继续。
    } else if (s == "sync") {
      state = StateSync;
    // 显式的初始状态和无法识别的字符串都回到初始化入口。
    } else {
      state = StateInit;
    }
    // 分片规模和本轮实例标识独立于阶段字符串解析。
    JSONDecoder::decode_json("num_shards", num_shards, obj);
    JSONDecoder::decode_json("instance_id", instance_id, obj);
  }
  static std::list<rgw_data_sync_info> generate_test_instances();

  // 新建状态等待源区域提供分片数，尚未建立全量索引。
  rgw_data_sync_info() : state((int)StateInit), num_shards(0) {}
};
WRITE_CLASS_ENCODER(rgw_data_sync_info)

// 每个数据日志分片独立保存检查点，接管租约后需重读此记录及其对象版本。
struct rgw_data_sync_marker {
  // 两个阶段使用不同的键空间，必须先判定阶段再解释游标。
  enum SyncState {
    // 按本地全量索引的有序键列举待同步的桶。
    FullSync = 0,
    // 从源区域的数据日志继续读取桶分片变更。
    IncrementalSync = 1,
  };
  // 与游标一同持久化，避免重启后用全量索引键去查增量日志。
  uint16_t state;
  // 全量时记索引键，增量时记数据日志记录号，均供下一次列举续读。
  // 内存可先翻到下一页，跟踪器写回时只能选最早在途项之前已结束的位置。
  std::string marker;
  // 建表前预存远端日志尾，完成全量后移入当前游标并清空，覆盖扫描期间的变更。
  std::string next_step_marker;
  // 建表时统计该分片的索引条目数，用作全量进度的总量。
  uint64_t total_entries;
  // 全量扫描从这里接着计数，增量跟踪器传入零，不能用它定位日志。
  uint64_t pos;
  // 全量扫描沿用初始化时的远端最后更新时间，增量推进时改用数据日志记录时间。
  real_time timestamp;

  // 新分片先走全量路径，索引总量和已扫描条数均从零开始。
  rgw_data_sync_marker() : state(FullSync), total_entries(0), pos(0) {}

  // 在同一条记录中保存阶段、两种位置、计数和时间。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(state, bl);
    encode(marker, bl);
    // 即使全量尚未结束也要保存增量起点，恢复时无需重新取日志尾。
    encode(next_step_marker, bl);
    encode(total_entries, bl);
    encode(pos, bl);
    encode(timestamp, bl);
    ENCODE_FINISH(bl);
  }

  // 按第一版字段顺序恢复分片进度，不能只恢复当前游标。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
    decode(state, bl);
    decode(marker, bl);
    decode(next_step_marker, bl);
    // 成对读取总量和当前位置，供全量恢复时接续计数。
    decode(total_entries, bl);
    decode(pos, bl);
    decode(timestamp, bl);
     DECODE_FINISH(bl);
  }

  // 将分片阶段和检查点转换为可交换的状态数据。
  void dump(Formatter *f) const {
    const char *s{nullptr};
    switch ((SyncState)state) {
      case FullSync:
        s = "full-sync";
        break;
      case IncrementalSync:
        s = "incremental-sync";
        break;
      // 未知阶段单独标记，不能据此推断该分片已进入增量。
      default:
        s = "unknown";
        break;
    }
    encode_json("status", s, f);
    encode_json("marker", marker, f);
    encode_json("next_step_marker", next_step_marker, f);
    encode_json("total_entries", total_entries, f);
    encode_json("pos", pos, f);
    // 通过 utime_t 输出时间点，与下方读取所用的时间表示配对。
    encode_json("timestamp", utime_t(timestamp), f);
  }
  // 恢复分片状态时只对已知字符串赋值，未知值保留原阶段。
  void decode_json(JSONObj *obj) {
    std::string s;
    JSONDecoder::decode_json("status", s, obj);
    // 全量位置用于继续列举本地索引。
    if (s == "full-sync") {
      state = FullSync;
    // 增量位置用于继续列举远端日志。
    } else if (s == "incremental-sync") {
      state = IncrementalSync;
    }
    // 两个游标都要读回，避免丢失尚未启用的增量起点。
    JSONDecoder::decode_json("marker", marker, obj);
    JSONDecoder::decode_json("next_step_marker", next_step_marker, obj);
    JSONDecoder::decode_json("total_entries", total_entries, obj);
    JSONDecoder::decode_json("pos", pos, obj);
    // 先按接口时间格式解码，再转回跟踪器使用的实时时钟。
    utime_t t;
    JSONDecoder::decode_json("timestamp", t, obj);
    timestamp = t.to_real_time();
  }
  static std::list<rgw_data_sync_marker> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_data_sync_marker)

// 汇集一个源区域的总状态和分片进度，二者可以来自不同时间的读操作。
struct rgw_data_sync_status {
  // 总状态提供后续要读取的分片数量。
  rgw_data_sync_info sync_info;
  // 以数据日志分片号为键，不能按桶索引分片号查找。
  std::map<uint32_t, rgw_data_sync_marker> sync_markers;

  // 默认构造只建立空集合，不发起状态读取。
  rgw_data_sync_status() {}

  // 二进制封装只写总状态，分片可各自更新而无需重写整张表。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(sync_info, bl);
    /* sync markers are encoded separately */
    ENCODE_FINISH(bl);
  }

  // 这里只覆盖总状态，复用对象时原有分片集合不会被清空。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
    decode(sync_info, bl);
    /* sync markers are decoded separately */
     DECODE_FINISH(bl);
  }

  // 对外输出同时包含总状态和已收集的分片游标。
  void dump(Formatter *f) const {
    encode_json("info", sync_info, f);
    encode_json("markers", sync_markers, f);
  }
  // 从同一份接口响应恢复两部分，区别于分对象读取的二进制路径。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("info", sync_info, obj);
    JSONDecoder::decode_json("markers", sync_markers, obj);
  }
  static std::list<rgw_data_sync_status> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_data_sync_status)

// 数据日志查询返回的简要条目，用于定位发生变化的桶分片。
struct rgw_datalog_entry {
  // 桶分片的序列化键，与数据日志自身的记录号分开。
  std::string key;
  // 源端给出的变更时间，解码时从 utime_t 转换。
  ceph::real_time timestamp;

  // 从条目中取键和时间，不在这里拉取对象数据。
  void decode_json(JSONObj *obj);
};

// 保存一次远端分片列举的结果。
struct rgw_datalog_shard_data {
  // 服务端返回的续读位置，查询本身不会写本地检查点。
  std::string marker;
  // 为真表示本页之后仍有记录可取。
  bool truncated;
  // 按响应顺序保存本页的桶分片变更。
  std::vector<rgw_datalog_entry> entries;

  // 同时解析分页信息和条目，供调用方判断是否续取。
  void decode_json(JSONObj *obj);
};

class RGWAsyncRadosProcessor;
class RGWDataSyncControlCR;
class RGWSyncErrorLogger;
class RGWRESTConn;
class RGWServices;

// 同步协程共享的服务集合，仅读本地状态的路径可省去网络和模块依赖。
struct RGWDataSyncEnv {
  // 借用调用方的日志上下文，传给底层读写请求。
  const DoutPrefixProvider *dpp{nullptr};
  // 提供同步窗口、租约周期等运行配置。
  CephContext *cct{nullptr};
  // 借用本地存储驱动，读写同步状态和目标桶。
  rgw::sal::RadosStore* driver{nullptr};
  // 通过区域服务查找远端连接和本地日志池。
  RGWServices *svc{nullptr};
  // 将阻塞的锁操作和用户加载请求交给异步处理器。
  RGWAsyncRadosProcessor *async_rados{nullptr};
  // 将远端请求的完成事件送回对应的协程管理器。
  RGWHTTPManager *http_manager{nullptr};
  // 记录同步失败详情，真正供重试扫描的键另存于分片重试对象。
  RGWSyncErrorLogger *error_logger{nullptr};
  // 为分片、桶和条目建立父子跟踪节点。
  RGWSyncTraceManager *sync_tracer{nullptr};
  // 持有模块实例的共享引用，供各级协程选择具体复制行为。
  RGWSyncModuleInstanceRef sync_module{nullptr};
  // 可选计数器由外层提供，租约协程仅在非空时累计锁耗时。
  PerfCounters* counters{nullptr};
  // 仅在 run_sync 持有竞选管理器期间借用，竞选结果不能代替分片租约。
  rgw::sync_fairness::BidManager* bid_manager{nullptr};

  // 允许先构造环境，再按实际运行路径补齐所需服务。
  RGWDataSyncEnv() {}

  // 绑定本轮服务，竞选管理器要等确定源端分片数后另行设置。
  void init(const DoutPrefixProvider *_dpp, CephContext *_cct, rgw::sal::RadosStore* _driver, RGWServices *_svc,
            RGWAsyncRadosProcessor *_async_rados, RGWHTTPManager *_http_manager,
            RGWSyncErrorLogger *_error_logger, RGWSyncTraceManager *_sync_tracer,
            RGWSyncModuleInstanceRef& _sync_module,
            PerfCounters* _counters) {
     // 保存调用方提供的上下文和驱动指针，不接管其销毁。
     dpp = _dpp;
    cct = _cct;
    driver = _driver;
    svc = _svc;
    // 两类异步请求分别通过存储处理器和网络管理器提交。
    async_rados = _async_rados;
    http_manager = _http_manager;
    error_logger = _error_logger;
    sync_tracer = _sync_tracer;
    // 复制模块引用，使环境和创建者共同持有实例。
    sync_module = _sync_module;
    counters = _counters;
  }

  // 声明按分片定位状态对象的接口，实际同步路径使用状态管理器的静态命名函数。
  std::string shard_obj_name(int shard_id);
  // 声明总状态对象名接口，实际命名还需要源区域标识。
  std::string status_oid();

  std::ostream* ostr{nullptr}; // For pretty printing progress
};

// pretty ostream output for `radosgw-admin bucket sync run`
#if FMT_VERSION >= 90000
template<typename ...T>
void pretty_print(const RGWDataSyncEnv* env, fmt::format_string<T...> fmt, T&& ...t) {
#else
template<typename S, typename ...T>
void pretty_print(const RGWDataSyncEnv* env, const S& fmt, T&& ...t) {
#endif
  if (unlikely(!!env->ostr)) {
    fmt::print(*env->ostr, fmt, std::forward<T>(t)...);
    env->ostr->flush();
  }
}

/// \brief Adjust concurrency based on latency
///
/// Keep a running average of operation latency and scale concurrency
/// down when latency rises.
// 根据连续租约协程采集的加锁、续租和解锁耗时调整后续任务窗口。
class LatencyConcurrencyControl : public LatencyMonitor {
  static constexpr auto dout_subsys = ceph_subsys_rgw;

  // 按平均延迟区分正常、减半和仅保留一个并发任务三档。
  enum class State { Normal, Throttled, Overloaded };
  // 记录上次档位以抑制重复告警，窗口大小每次由调用方传入。
  State state = State::Normal;

public:
  // 调整窗口前必须绑定可读取租约配置的上下文。
  CephContext* cct;

  // 允许随空同步上下文构造，后续由 RGWDataSyncCtx::init 补齐指针。
  LatencyConcurrencyControl(CephContext* cct)
    : cct(cct)  {}

  /// \brief Lower concurrency when latency rises
  ///
  /// Since we have multiple spawn windows (data sync overall and
  /// bucket), accept a number of concurrent operations to spawn and,
  /// if latency is high, cut it in half. If latency is really high,
  /// cut it to 1.
  ///
  /// State transitions are logged once so users can see when
  /// concurrency is reduced and when it recovers.
  // 返回本次可用的并发数，已在执行的子协程由调用方等待收尾。
  int64_t adj_concurrency(int64_t concurrency) {
    using namespace std::literals;
    // 租约秒数除以十二并舍去余数，不足十二秒时阈值为零，下一分支始终成立。
    auto threshold = (cct->_conf->rgw_sync_lease_period * 1s) / 12;

    // 先检查更高阈值，等于两倍阈值时也直接进入最低并发档。
    if (avg_latency() >= 2 * threshold) [[unlikely]] {
      // 仅跨入过载档时记录告警，持续过载仍会限制窗口。
      if (state != State::Overloaded) [[unlikely]] {
        ldout(cct, -1)
            << "WARNING: sync lock latency is critically high, reducing concurrency."
            << " avg_latency_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(avg_latency()).count()
            << " threshold_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(threshold).count()
            << " concurrency=1" << dendl;
        state = State::Overloaded;
      }
      // 即使仍有多个任务在途，后续窗口也只允许一个。
      return 1;
    // 平均值达到第一档且低于第二档时，从传入窗口重新计算。
    } else if (avg_latency() >= threshold) [[unlikely]] {
      // 从正常或过载转入减半档时才更新告警状态。
      if (state != State::Throttled) [[unlikely]] {
        ldout(cct, -1)
            << "WARNING: sync lock latency elevated, halving concurrency."
            << " avg_latency_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(avg_latency()).count()
            << " threshold_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(threshold).count()
            << " concurrency=" << std::max(int64_t{1}, concurrency / 2) << dendl;
        state = State::Throttled;
      }
      // 奇数窗口向下取整，至少保留一个任务以继续推进同步。
      return std::max(int64_t{1}, concurrency / 2);
    } else [[likely]] {
      // 平均值回落到第一档以下时，仅在恢复当次记录档位变化。
      if (state != State::Normal) [[unlikely]] {
        ldout(cct, 1)
            << "sync lock latency recovered, restoring full concurrency."
            << " avg_latency_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(avg_latency()).count()
            << " threshold_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(threshold).count()
            << " concurrency=" << concurrency << dendl;
        state = State::Normal;
      }
      // 恢复调用方为数据分片或桶分别配置的并发数。
      return concurrency;
    }
  }
};

// 将共享服务与某个源区域绑定，同一上下文内的同步任务共享租约延迟样本。
struct RGWDataSyncCtx {
  // 借用上层环境，环境须覆盖所有使用它的子协程。
  RGWDataSyncEnv *env{nullptr};
  // 缓存环境中的配置上下文，供协程构造和窗口调整使用。
  CephContext *cct{nullptr};

  // 指向源区域的连接，仅从本地读取桶分片状态时可为空。
  RGWRESTConn *conn{nullptr};
  // 按值保留源区域标识，用于隔离不同来源的检查点。
  rgw_zone_id source_zone;

  // 每个上下文单独维护延迟均值，默认构造时尚不能读取配置。
  LatencyConcurrencyControl lcc{nullptr};

  // 允许管理器先创建成员，再在取得源端连接后初始化。
  RGWDataSyncCtx() = default;

  // 环境必须有效，构造时即用其配置绑定并发控制器。
  RGWDataSyncCtx(RGWDataSyncEnv* env,
		 RGWRESTConn* conn,
		 const rgw_zone_id& source_zone)
    : env(env), cct(env->cct), conn(conn), source_zone(source_zone), lcc(cct) {}

  // 为已构造的上下文补齐源端信息，不重置已有的延迟样本。
  void init(RGWDataSyncEnv *_env,
            RGWRESTConn *_conn,
            const rgw_zone_id& _source_zone) {
    // 从同一环境取得配置与服务，避免协程使用不同的上下文。
    cct = _env->cct;
    env = _env;
    conn = _conn;
    source_zone = _source_zone;
    // 并发控制器也要使用新绑定的配置指针。
    lcc.cct = cct;
  }
};

class RGWRados;

// 管理单个源区域的数据日志读取和同步协程，常驻同步与并发状态查询分开调度。
class RGWRemoteDataLog : public RGWCoroutinesManager {
  // 借用外层管理器，为该源区域的操作提供日志前缀。
  const DoutPrefixProvider *dpp;
  // 本地驱动提供状态存储和协程注册表。
  rgw::sal::RadosStore* driver;
  // 创建独立查询管理器时复用驱动的上下文。
  CephContext *cct;
  // 查询与常驻同步各用独立管理器，登记到同一个注册表。
  RGWCoroutinesManagerRegistry *cr_registry;
  // 外部存储处理器在初始化时交给共享环境。
  RGWAsyncRadosProcessor *async_rados;
  // 网络请求使用本管理器的完成队列，初始化时启动。
  RGWHTTPManager http_manager;

  // 持有协程借用的服务集合，查询时复制并替换网络管理器。
  RGWDataSyncEnv sync_env;
  // 保存当前来源及连接，供控制协程派生分片任务。
  RGWDataSyncCtx sc;

  // 唤醒路径持读锁调用控制协程，运行路径持写锁发布和撤销指针，执行主循环时不占锁。
  ceph::shared_mutex lock = ceph::make_shared_mutex("RGWRemoteDataLog::lock");
  // 调度器会释放一次引用，运行路径额外持有一次，退出时在写锁内释放并置空。
  RGWDataSyncControlCR *data_sync_cr;

  // 持有数据同步跟踪节点，作为本轮子任务的父节点。
  RGWSyncTraceNodeRef tn;

  // 标记网络管理器已启动且跟踪节点已建立，重复初始化仍会先更新环境。
  bool initialized;

public:
  // 将网络完成队列接到协程管理器，初始没有可唤醒的控制协程。
  RGWRemoteDataLog(const DoutPrefixProvider *dpp,
                   rgw::sal::RadosStore* _store,
                   RGWAsyncRadosProcessor *async_rados);
  // 绑定源端连接和同步服务，首次启动网络管理器失败时返回负错误码。
  int init(const rgw_zone_id& _source_zone, RGWRESTConn *_conn, RGWSyncErrorLogger *_error_logger,
           RGWSyncTraceManager *_sync_tracer, RGWSyncModuleInstanceRef& module,
           PerfCounters* _counters);
  // 请求协程管理器停止，控制指针由运行路径退出时撤销。
  void finish();

  // 通过源端数据日志接口查询分片数，透传请求错误。
  int read_log_info(const DoutPrefixProvider *dpp, rgw_datalog_info *log_info);
  // 先查分片总数，再按分片收集远端日志位置和更新时间。
  int read_source_log_shards_info(const DoutPrefixProvider *dpp, std::map<int, RGWDataChangesLogInfo> *shards_info);
  // 按传入的各分片起点分别请求至多一条记录，用于探测后续变更。
  int read_source_log_shards_next(const DoutPrefixProvider *dpp, std::map<int, std::string> shard_markers, std::map<int, rgw_datalog_shard_data> *result);
  // 用独立调度器先读总状态再读各分片，任一步失败都不能视为完整快照。
  int read_sync_status(const DoutPrefixProvider *dpp, rgw_data_sync_status *sync_status);
  // 在指定分片范围内查找重试对象中仍有待处理记录的分片。
  int read_recovering_shards(const DoutPrefixProvider *dpp, const int num_shards, std::set<int>& recovering_shards);
  // 分两条协程栈查询游标之后的变更和重试记录，分别传入条数限制。
  int read_shard_status(const DoutPrefixProvider *dpp, int shard_id, std::set<std::string>& lagging_buckets,std::set<std::string>& recovering_buckets, rgw_data_sync_marker* sync_marker, const int max_entries);
  // 为指定数量的分片生成新一轮同步状态，初始化协程返回后停止临时网络管理器。
  int init_sync_status(const DoutPrefixProvider *dpp, int num_shards);
  // 先启动分片竞选，再运行控制协程，退出后撤销唤醒入口并返回运行结果。
  int run_sync(const DoutPrefixProvider *dpp, int num_shards, rgw::sal::ConfigStore* cfgstore);

  // 没有活动控制协程时直接返回，通知只用于加速发现变更。
  void wakeup(int shard_id, bc::flat_set<rgw_data_notify_entry>& entries);
};

// 每个源区域的后台线程持有一个管理器，负责连接初始化、运行和停止。
class RGWDataSyncStatusManager : public DoutPrefixProvider {
  // 借用本地驱动查找源区域定义及同步模块。
  rgw::sal::RadosStore* driver;

  // 保存源区域标识，各区域的状态对象独立命名。
  rgw_zone_id source_zone;
  // 连接由区域服务提供，管理器只借用。
  RGWRESTConn *conn;
  // 初始化时分配错误记录器，失败清理和析构都通过 finalize 释放。
  RGWSyncErrorLogger *error_logger;
  // 可由调用者指定实例，未指定时在初始化阶段取驱动的模块。
  RGWSyncModuleInstanceRef sync_module;
  // 借用后台线程持有的源区域计数器。
  PerfCounters* counters;

  // 内嵌日志管理器负责运行协程及接收分片通知。
  RGWRemoteDataLog source_log;

  // 预留源区域总状态对象名，当前读写路径直接调用静态命名函数。
  std::string source_status_oid;
  // 预留分片对象名前缀，实际名称由源区域和分片号组合。
  std::string source_shard_status_oid_prefix;

  // 初始化成功后按分片号登记本地日志池中的状态对象。
  std::map<int, rgw_raw_obj> shard_objs;

  // 读取远端日志信息后确定，供初始化和运行共用。
  int num_shards;

public:
  // 未指定模块时推迟模块选择，源区域连接也留到初始化时查找。
  RGWDataSyncStatusManager(rgw::sal::RadosStore* _driver, RGWAsyncRadosProcessor *async_rados,
                           const rgw_zone_id& _source_zone, PerfCounters* counters)
    : driver(_driver), source_zone(_source_zone), conn(NULL), error_logger(NULL),
      sync_module(nullptr), counters(counters),
      source_log(this, driver, async_rados), num_shards(0) {}
  // 显式传入的模块引用随管理器保存，非空时优先使用。
  RGWDataSyncStatusManager(rgw::sal::RadosStore* _driver, RGWAsyncRadosProcessor *async_rados,
                           const rgw_zone_id& _source_zone, PerfCounters* counters,
                           const RGWSyncModuleInstanceRef& _sync_module)
    : driver(_driver), source_zone(_source_zone), conn(NULL), error_logger(NULL),
      sync_module(_sync_module), counters(counters),
      source_log(this, driver, async_rados), num_shards(0) {}
  // 析构只在此处显式清理错误记录器，运行中的协程应由外层先停止。
  ~RGWDataSyncStatusManager() {
    finalize();
  }
  // 先确认源区域支持导出并取得连接，再启动日志管理器并查询分片数。
  int init(const DoutPrefixProvider *dpp);
  // 删除错误记录器后置空，允许初始化失败后析构再次清理。
  void finalize();

  // 用源区域和数据日志分片号生成本地检查点对象名。
  static std::string shard_obj_name(const rgw_zone_id& source_zone, int shard_id);
  // 按源区域生成总状态对象名，与各分片检查点分开。
  static std::string sync_status_oid(const rgw_zone_id& source_zone);

  // 将调用方的结果对象交给日志管理器填充，原样返回读取结果。
  int read_sync_status(const DoutPrefixProvider *dpp, rgw_data_sync_status *sync_status) {
    return source_log.read_sync_status(dpp, sync_status);
  }

  // 按调用方指定的分片数扫描重试记录，结果按分片号去重。
  int read_recovering_shards(const DoutPrefixProvider *dpp, const int num_shards, std::set<int>& recovering_shards) {
    return source_log.read_recovering_shards(dpp, num_shards, recovering_shards);
  }

  // 同时查询落后和待恢复的桶分片，两类结果分开返回。
  int read_shard_status(const DoutPrefixProvider *dpp, int shard_id, std::set<std::string>& lagging_buckets, std::set<std::string>& recovering_buckets, rgw_data_sync_marker *sync_marker, const int max_entries) {
    return source_log.read_shard_status(dpp, shard_id, lagging_buckets, recovering_buckets,sync_marker, max_entries);
  }
  // 使用初始化时取得的源端分片数重新建立同步状态。
  int init_sync_status(const DoutPrefixProvider *dpp) { return source_log.init_sync_status(dpp, num_shards); }

  // 重新查询源端日志规模，不修改管理器已缓存的分片数。
  int read_log_info(const DoutPrefixProvider *dpp, rgw_datalog_info *log_info) {
    return source_log.read_log_info(dpp, log_info);
  }
  // 将各分片的远端日志尾写入调用方提供的映射。
  int read_source_log_shards_info(const DoutPrefixProvider *dpp, std::map<int, RGWDataChangesLogInfo> *shards_info) {
    return source_log.read_source_log_shards_info(dpp, shards_info);
  }
  // 从调用方提供的位置探测下一条日志，不推进本地同步状态。
  int read_source_log_shards_next(const DoutPrefixProvider *dpp, std::map<int, std::string> shard_markers, std::map<int, rgw_datalog_shard_data> *result) {
    return source_log.read_source_log_shards_next(dpp, shard_markers, result);
  }

  // 后台线程在初始化成功后进入此处，等待控制协程退出。
  int run(const DoutPrefixProvider *dpp, rgw::sal::ConfigStore* cfgstore) { return source_log.run_sync(dpp, num_shards, cfgstore); }

  // 按数据日志分片转交通知，实际同步仍由分片协程执行。
  void wakeup(int shard_id, bc::flat_set<rgw_data_notify_entry>& entries) { return source_log.wakeup(shard_id, entries); }

  // 请求停止常驻调度循环，不能以此判断所有变更已复制。
  void stop() {
    // 由内嵌管理器通知协程调度器停止。
    source_log.finish();
  }

  // implements DoutPrefixProvider
  CephContext *get_cct() const override;
  unsigned get_subsys() const override;
  std::ostream& gen_prefix(std::ostream& out) const override;
};

class RGWBucketPipeSyncStatusManager;
class RGWBucketSyncCR;

// 兼容旧版按桶分片保存的全量进度，现行全量扫描由桶级状态接续。
struct rgw_bucket_shard_full_sync_marker {
  // 旧记录用对象键定位上次列举的位置。
  rgw_obj_key position;
  // 与键配套的累计条目数，解码旧布局时仍占一个字段。
  uint64_t count;

  // 新建旧格式记录时从零条开始计数。
  rgw_bucket_shard_full_sync_marker() : count(0) {}

  // 将旧全量记录编码到带桶同步前缀的 full_marker 属性中。
  void encode_attr(std::map<std::string, bufferlist>& attrs);

  // 按旧格式先写对象键，再写条目数。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(position, bl);
    encode(count, bl);
    ENCODE_FINISH(bl);
  }

  // 消费完整的旧记录，使外层能接着读取增量游标。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
    decode(position, bl);
    decode(count, bl);
     DECODE_FINISH(bl);
  }

  // 输出旧版全量位置和计数。
  void dump(Formatter *f) const;
  // 从旧版接口表示还原对象键和计数。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_bucket_shard_full_sync_marker)

// 记录某一代桶索引日志分片的增量进度，写属性成功后才向上层报告稳定时间。
struct rgw_bucket_shard_inc_sync_marker {
  // 需要全量同步时先记源分片日志尾，后续按已处理的日志位置续读。
  std::string position;
  // 初始化取本地当前时间，推进游标时改用跟踪器提交的时间。
  ceph::real_time timestamp;

  // 单独编码增量属性，推进位置无需重写分片阶段。
  void encode_attr(std::map<std::string, bufferlist>& attrs);

  // 第二版在原有位置之后追加时间，保留旧版位置字段的布局。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(position, bl);
    encode(timestamp, bl);
    ENCODE_FINISH(bl);
  }

  // 读取新旧两种游标，第一版只能提供日志位置。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(position, bl);
    // 旧记录缺少时间时不覆盖成员，也不以当前时间推算进度。
    if (struct_v >= 2) {
      decode(timestamp, bl);
    }
    DECODE_FINISH(bl);
  }

  // 输出日志位置及其关联的时间点。
  void dump(Formatter *f) const;
  // 从接口响应中恢复分片增量位置和时间。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_bucket_shard_inc_sync_marker)

// 分片状态通过扩展属性独立更新，完整二进制记录还要兼容旧布局。
struct rgw_bucket_shard_sync_info {
  // 保留旧状态编号，现行全量阶段另由桶级状态控制。
  enum SyncState {
    // 尚未取得有效分片状态时使用初始值。
    StateInit = 0,
    // 保留旧版分片全量状态，供解析已有记录。
    StateFullSync = 1,
    // 分片增量起点已建立，此时桶级全量扫描可能仍在进行。
    StateIncrementalSync = 2,
    // 分片读到停止信号后通知桶级协程重新判断源端状态。
    StateStopped = 3,
  };

  // 按固定宽度保存分片阶段，可与进度分开更新。
  uint16_t state;
  // 当前桶日志代次内的续读位置，代次由分片状态对象名区分。
  rgw_bucket_shard_inc_sync_marker inc_marker;

  // 各属性先尝试带前缀的名称，读取失败再尝试旧名称。
  void decode_from_attrs(CephContext *cct, std::map<std::string, bufferlist>& attrs);
  // 初始化分片时同时准备阶段和增量位置两个属性。
  void encode_all_attrs(std::map<std::string, bufferlist>& attrs);
  // 只编码阶段属性，保留已写入的增量位置。
  void encode_state_attr(std::map<std::string, bufferlist>& attrs);

  // 第二版完整记录紧接阶段写入增量游标，省去旧全量字段。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(state, bl);
    encode(inc_marker, bl);
    ENCODE_FINISH(bl);
  }

  // 先读取阶段，再根据外层版本定位增量记录。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(2, bl);
     decode(state, bl);
     // 第一版在两个现存字段之间还存有分片全量进度。
     if (struct_v <= 1) {
       rgw_bucket_shard_full_sync_marker full_marker;
       // 读入临时对象后丢弃，避免把旧对象键误解成增量位置。
       decode(full_marker, bl);
     }
     // 两版在此处都已对齐到增量记录开头。
     decode(inc_marker, bl);
     DECODE_FINISH(bl);
  }

  // 输出分片状态名称和增量游标。
  void dump(Formatter *f) const;
  // 未知状态名按初始阶段处理，另行解析增量游标。
  void decode_json(JSONObj *obj);

  // 未从持久化记录恢复前，不假定分片已建立增量位置。
  rgw_bucket_shard_sync_info() : state((int)StateInit) {}

};
WRITE_CLASS_ENCODER(rgw_bucket_shard_sync_info)

// 当前全量扫描以整个源桶为范围，进度随桶状态一起写回。
struct rgw_bucket_full_sync_status {
  // 续列时同时使用对象名和版本实例，区分同名版本。
  rgw_obj_key position;
  // 跟踪器提交位置时一并保存的累计条目数，恢复后从此值继续计数。
  uint64_t count = 0;

  // 把对象位置和对应计数封装成一份全量检查点。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(position, bl);
    encode(count, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复同一次进度更新中的位置和条目数。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(position, bl);
    decode(count, bl);
    DECODE_FINISH(bl);
  }

  // 输出桶级全量扫描的对象键与累计条数。
  void dump(Formatter *f) const;
  // 解析接口中的全量进度，阶段由外层桶状态决定。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_bucket_full_sync_status)

// 源桶到目标桶的同步阶段，决定下一步是查询源端、列举对象还是读取桶日志。
enum class BucketSyncState : uint8_t {
  // 先查源端日志信息，决定能否沿用已有分片状态。
  Init = 0,
  // 按对象和版本列举源桶，成功刷出进度后再切到增量。
  Full,
  // 按当前代次和分片游标消费桶索引日志。
  Incremental,
  // 源端暂停同步，后续请求要重新查询源端是否恢复。
  Stopped,
};
inline std::ostream& operator<<(std::ostream& out, const BucketSyncState& s) {
  switch (s) {
  case BucketSyncState::Init: out << "init"; break;
  case BucketSyncState::Full: out << "full"; break;
  case BucketSyncState::Incremental: out << "incremental"; break;
  case BucketSyncState::Stopped: out << "stopped"; break;
  }
  return out;
}

// 接口使用 full-sync 和 incremental-sync 等完整名称。
void encode_json(const char *name, BucketSyncState state, Formatter *f);
// 未识别的接口状态回到初始阶段，重新判断源端状态。
void decode_json_obj(BucketSyncState& state, JSONObj *obj);

// 桶级状态把全量进度与增量换代条件保存在同一个受版本检查的对象中。
struct rgw_bucket_sync_status {
  // 新建或重置后从初始化开始，不能直接假定已有可用游标。
  BucketSyncState state = BucketSyncState::Init;
  // 全量扫描过程中据此恢复对象列举，进入增量后不再用它定位日志。
  rgw_bucket_full_sync_status full;
  // 旧代请求直接结束，未来代请求返回可重试错误，当前代才按分片继续。
  uint64_t incremental_gen = 0;
  // 下标是当前代的源分片号，所有位都置真后才换代并按新分片数重建位图。
  std::vector<bool> shards_done_with_gen;

  // 第二版将代次和完成位图追加到原有桶阶段与全量进度之后。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(state, bl);
    encode(full, bl);
    // 两者一同写入，更新遇到版本冲突时要重读桶状态再合并本分片的完成位。
    encode(incremental_gen, bl);
    encode(shards_done_with_gen, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复桶级检查点，分片各自的日志位置仍需按代次另读。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(state, bl);
    decode(full, bl);
    // 第一版没有换代字段，新对象读取后仍为第零代和空位图。
    if (struct_v > 1) {
      decode(incremental_gen, bl);
      decode(shards_done_with_gen, bl);
    }
    DECODE_FINISH(bl);
  }

  // 接口只输出阶段、全量位置和增量代次，省略本地换代用的完成位图。
  void dump(Formatter *f) const;
  // 从接口数据恢复可见字段，不会重建各分片的完成位。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_bucket_sync_status)

// 第二版桶日志状态响应将代次与分片进度配对，供源端裁剪日志时读取。
struct bilog_status_v2 {
  // 裁剪端从桶级状态取得这些位置所属的日志代次。
  rgw_bucket_sync_status sync_status;
  // 按源分片号排列该代的增量状态，供逐分片比较进度。
  std::vector<rgw_bucket_shard_sync_info> inc_status;

  // 同时输出桶级和分片级状态，避免分片位置脱离代次。
  void dump(Formatter *f) const;
  // 解析新版响应，旧节点仅返回分片数组时由裁剪端另行回退解析。
  void decode_json(JSONObj *obj);
};

// 描述源端保留的一代桶日志布局，重分片前后的分片数可能不同。
struct store_gen_shards {
  // 代次从源桶日志布局取得，第零代也是有效代次。
  uint64_t gen = 0;
  // 本代可枚举的分片数量，用于展开整桶的重试任务。
  uint32_t num_shards = 0;

  // 在同一代次条目内输出编号和对应的分片数。
  void dump(Formatter *f) const {
    encode_json("gen", gen, f);
    encode_json("num_shards", num_shards, f);
  }

  // 从代次列表逐项读取，不能套用最新一代的分片数。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("gen", gen, obj);
    JSONDecoder::decode_json("num_shards", num_shards, obj);
  }
};

// 源端桶索引日志摘要，用于初始化分片起点、检查停同步信号和展开多代任务。
struct rgw_bucket_index_marker_info {
  // 源端桶统计接口返回的桶版本串，与日志代次分开传输。
  std::string bucket_ver;
  // 源端同时返回主版本串，续读位置另取 max_marker。
  std::string master_ver;
  // 各分片的日志尾合并在一个字符串中，使用前须拆回分片映射。
  std::string max_marker;
  // 源端报告暂停时桶级协程转入停止状态，未设置时默认为否。
  bool syncstopped{false};
  // 源端仍保留的首个桶日志代次。
  uint64_t oldest_gen = 0;
  // 源端最后一个日志代次，新建分片检查点时使用。
  uint64_t latest_gen = 0;
  // 按源端日志布局列出各代规模，整桶任务可逐代展开。
  std::vector<store_gen_shards> generations;

  // 解码源端摘要，此处保留合并位置串，调用者负责校验其分片格式。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("bucket_ver", bucket_ver, obj);
    JSONDecoder::decode_json("master_ver", master_ver, obj);
    // 读取远端日志尾，不能用它直接替换已有的本地增量进度。
    JSONDecoder::decode_json("max_marker", max_marker, obj);
    JSONDecoder::decode_json("syncstopped", syncstopped, obj);
    // 代次范围和逐代布局分别读取，分片数取自对应布局。
    JSONDecoder::decode_json("oldest_gen", oldest_gen, obj);
    JSONDecoder::decode_json("latest_gen", latest_gen, obj);
    JSONDecoder::decode_json("generations", generations, obj);
  }
};


class BucketIndexShardsManager;

// 用源桶实例键请求日志摘要，再拆分各分片位置，任一步失败都返回负错误码。
int rgw_read_remote_bilog_info(const DoutPrefixProvider *dpp,
                               RGWRESTConn* conn,
                               const rgw_bucket& bucket,
                               rgw_bucket_index_marker_info& info,
                               BucketIndexShardsManager& markers,
                               optional_yield y);

// 以目标桶为入口解析同步策略，为匹配的每条来源路径准备执行环境。
class RGWBucketPipeSyncStatusManager : public DoutPrefixProvider {
  // 借用本地驱动，后续成员构造时就需要访问其上下文。
  rgw::sal::RadosStore* driver;

  // 各来源共享服务和模块，连接与延迟统计留在各自的上下文。
  RGWDataSyncEnv sync_env;

  // 独立调度桶同步协程，并在驱动提供的注册表中登记。
  RGWCoroutinesManager cr_mgr{driver->ctx(),
                              driver->getRados()->get_cr_registry()};

  // 将远端请求完成事件送回上述桶同步调度器。
  RGWHTTPManager http_manager{driver->ctx(), cr_mgr.get_completion_mgr()};

  // 可选的源区域筛选条件，读取指定来源的分片状态时必须提供。
  std::optional<rgw_zone_id> source_zone;
  // 可选的源桶约束，未指定时按目标桶的策略查找来源。
  std::optional<rgw_bucket> source_bucket;

  // 管理器独占错误记录器，环境只保存借用指针。
  std::unique_ptr<RGWSyncErrorLogger> error_logger =
    std::make_unique<RGWSyncErrorLogger>(driver, RGW_SYNC_ERROR_LOG_SHARD_PREFIX,
					 ERROR_LOGGER_SHARDS);
  // 初始化时创建默认同步模块实例并共享给同步环境。
  RGWSyncModuleInstanceRef sync_module;

  // 用目标桶解析入站同步路径，源桶和目标桶可以不同。
  rgw_bucket dest_bucket;

  // 每个匹配的来源独立保存运行一次桶同步所需的上下文和策略。
  struct source {
    // 关联该源区域的连接和共享环境。
    RGWDataSyncCtx sc;
    // 保存解析策略时得到的源桶信息，供后续构造同步任务。
    RGWBucketInfo info;
    // 保留该条路径实际解析出的目标桶。
    rgw_bucket dest;
    // 持有这条路径的策略处理器，供对象同步选择规则。
    RGWBucketSyncFlowManager::pipe_handler handler;
    // 保留源区域名称以区分多个来源的运行进度。
    std::string zone_name;

    // 将策略解析结果复制到来源记录，避免依赖临时路径集合的生命周期。
    source(RGWDataSyncEnv* env, const rgw_zone_id& zone, RGWRESTConn* conn,
	   const RGWBucketInfo& info, const rgw_bucket& dest,
	   const RGWBucketSyncFlowManager::pipe_handler& handler,
	   const std::string& zone_name)
      : sc(env, conn, zone), info(info), dest(dest), handler(handler),
	zone_name(zone_name) {}
  };
  // 每个来源在运行时分配一条协程栈，共用本管理器调度。
  std::vector<source> sources;

  // 启动网络管理器并解析入站路径，没有匹配路径或来源连接时返回无效参数。
  int do_init(const DoutPrefixProvider *dpp, std::ostream* ostr);
  // 私有构造只保存筛选条件，工厂还需完成服务绑定和来源发现。
  RGWBucketPipeSyncStatusManager(rgw::sal::RadosStore* driver,
				 std::optional<rgw_zone_id> source_zone,
				 std::optional<rgw_bucket> source_bucket,
				 const rgw_bucket& dest_bucket)
    : driver(driver), source_zone(source_zone), source_bucket(source_bucket),
      dest_bucket(dest_bucket) {}

  // 读取指定来源的日志代次范围和分片数，空输出指针表示跳过该项。
  int remote_info(const DoutPrefixProvider *dpp, source& s,
		  uint64_t* oldest_gen, uint64_t* latest_gen,
		  uint64_t* num_shards);
public:
  // 仅在初始化成功后移交管理器的独占所有权，失败时返回原错误码。
  static tl::expected<std::unique_ptr<RGWBucketPipeSyncStatusManager>, int>
  construct(const DoutPrefixProvider* dpp, rgw::sal::RadosStore* driver,
	    std::optional<rgw_zone_id> source_zone,
	    std::optional<rgw_bucket> source_bucket,
	    const rgw_bucket& dest_bucket, std::ostream *ostream);
  // 成员按析构顺序释放，网络管理器先于其依赖的协程管理器销毁。
  ~RGWBucketPipeSyncStatusManager() = default;


  // 以源区域和目标桶定位桶级状态，跨桶复制时还要拼入源桶键。
  static std::string full_status_oid(const rgw_zone_id& source_zone,
				     const rgw_bucket& source_bucket,
				     const rgw_bucket& dest_bucket);
  // 分片状态名包含源分片键，非零代次追加后缀，第零代沿用旧名称。
  static std::string inc_status_oid(const rgw_zone_id& source_zone,
				    const rgw_bucket_sync_pair_info& bs,
				    uint64_t gen);
  // specific source obj sync status, can be used by sync modules
  // 按源区域、桶、对象名和版本实例定位对象状态，跨桶时另加目标桶键。
  static std::string obj_status_oid(const rgw_bucket_sync_pipe& sync_pipe,
				    const rgw_zone_id& source_zone,
				    const rgw_obj& obj);

  // implements DoutPrefixProvider
  CephContext *get_cct() const override;
  unsigned get_subsys() const override;
  std::ostream& gen_prefix(std::ostream& out) const override;

  // 逐来源写入初始桶状态，单次写失败时尝试输出错误并继续，最终仍返回零。
  int init_sync_status(const DoutPrefixProvider *dpp);
  // 按指定源区域的最新代次读取各分片，未指定或找不到该区域时返回 -ENOENT。
  tl::expected<std::map<int, rgw_bucket_shard_sync_info>, int> read_sync_status(
    const DoutPrefixProvider *dpp);
  // 为各来源分别调度桶同步，等待协程管理器返回并传递其结果。
  int run(const DoutPrefixProvider *dpp);
};

// 调用方须提供源区域和两端桶，读取本地日志池后仅在解码成功时填充结果。
/// read the full sync status with respect to a source bucket
int rgw_read_bucket_full_sync_status(const DoutPrefixProvider *dpp,
                                     rgw::sal::RadosStore *driver,
                                     const rgw_sync_bucket_pipe& pipe,
                                     rgw_bucket_sync_status *status,
                                     optional_yield y);

// 调用方预先按分片数调整输出向量，缺少路径端点返回无效参数，分片对象不存在可跳过。
/// read the incremental sync status of all bucket shards from the given source zone
int rgw_read_bucket_inc_sync_status(const DoutPrefixProvider *dpp,
                                    rgw::sal::RadosStore *driver,
                                    const rgw_sync_bucket_pipe& pipe,
                                    uint64_t gen,
                                    std::vector<rgw_bucket_shard_sync_info> *status);

// 默认模块提供常规对象复制能力，区域初始化时还会查询其导出能力。
class RGWDefaultSyncModule : public RGWSyncModule {
public:
  // 模块本身不持有本轮状态，运行实例由工厂创建。
  RGWDefaultSyncModule() {}
  // 允许使用该模块的区域接受写入。
  bool supports_writes() override { return true; }
  // 允许其他区域将该区域选作数据同步源。
  bool supports_data_export() override { return true; }
  // 创建默认运行实例并替换调用方持有的共享引用。
  int create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) override;
};

// 归档模块接收对象时可为缺失版本实例的对象生成目标版本。
class RGWArchiveSyncModule : public RGWDefaultSyncModule {
public:
  // 构造时沿用默认模块，创建实例时再选择归档行为。
  RGWArchiveSyncModule() {}
  // 归档区域仍声明支持写入。
  bool supports_writes() override { return true; }
  // 禁止作为数据导出源，远端同步管理器检查该能力时会拒绝初始化。
  bool supports_data_export() override { return false; }
  // 创建归档专用实例，后续对象拉取使用归档版本处理逻辑。
  int create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) override;
};

// 用户模式复制先加载策略指定的用户，再结合目标桶权限判断能否复制对象及标签。
class RGWUserPermHandler {
  // 初始化动作从处理器取得用户标识和共享结果。
  friend struct Init;
  // 桶权限上下文复用已加载的用户身份和策略。
  friend class Bucket;

  // 用户加载和权限判断期间借用调用方的日志上下文。
  const DoutPrefixProvider *dpp;
  // 通过存储抽象按用户标识取得待加载的用户。
  rgw::sal::Driver *driver;
  // 用于解析权限属性并构造桶权限状态。
  CephContext *cct;
  // 保存同步规则选定的用户，异步动作会另存一份。
  rgw_user uid;

  // 初始化动作写入用户权限资料，桶权限上下文在初始化成功后共享读取。
  struct _info {
    // 权限状态按引用访问此环境，须与身份一同保留。
    rgw::IAM::Environment env;
    // 独占由用户认证信息转换出的身份，权限状态仅借用其指针。
    std::unique_ptr<rgw::auth::Identity> identity;
    // 用户访问控制列表允许缺失，解码损坏则初始化失败。
    RGWAccessControlPolicy user_acl;
    // 转换身份时收集用户策略，后续与桶策略一起评估。
    std::vector<rgw::IAM::Policy> user_policies;
  };

  // 共享结果的生命周期覆盖异步请求和使用身份指针的桶权限检查。
  std::shared_ptr<_info> info;

  // 先声明异步动作类型，供处理器持有其共享引用。
  struct Init;

  // 同步调用直接执行此动作，异步调用将同一动作交给请求持有。
  std::shared_ptr<Init> init_action;

  // 将用户加载和身份转换封装成可交给存储处理器执行的动作。
  struct Init : public RGWGenericAsyncCR::Action {
    // 请求执行期间仍需调用方维持日志上下文有效。
    const DoutPrefixProvider *dpp;
    // 借用驱动加载用户，动作自身不负责销毁驱动。
    rgw::sal::Driver *driver;
    // 解析用户访问控制属性时传入该上下文。
    CephContext *cct;

    // 按值复制用户标识，执行时无需再向处理器取值。
    rgw_user uid;
    // 即使请求延后执行，结果对象也由动作的共享引用保活。
    std::shared_ptr<RGWUserPermHandler::_info> info;

    // 保存用户加载和属性解码的中间返回码，最终结果以 operate 返回值为准。
    int ret{0};

    // 构造时取齐依赖，执行动作时无需回访处理器对象。
    Init(RGWUserPermHandler *handler) : dpp(handler->dpp),
                                        driver(handler->driver),
                                        cct(handler->cct),
                                        uid(handler->uid),
                                        info(handler->info) {}
    // 用户加载或身份转换失败直接返回，仅读取用户访问控制列表时容许属性缺失。
    int operate() override;
  };

public:
  // 从显式服务和用户标识构造处理器，实际读取推迟到初始化时。
  RGWUserPermHandler(const DoutPrefixProvider *_dpp,
                     rgw::sal::Driver *_driver,
                     CephContext *_cct,
                     const rgw_user& _uid) : dpp(_dpp),
                                             driver(_driver),
                                             cct(_cct),
                                             uid(_uid) {
    // 先分配共享结果，供随后构造的动作捕获。
    info = std::make_shared<_info>();
    // 此时只准备动作，尚未向异步处理器提交请求。
    init_action = std::make_shared<Init>(this);
  }

  // 数据同步路径直接从环境提取服务，沿用相同的用户加载流程。
  RGWUserPermHandler(RGWDataSyncEnv *_sync_env,
                     const rgw_user& _uid) : RGWUserPermHandler(_sync_env->dpp,
                                                                _sync_env->driver,
                                                                _sync_env->cct,
                                                                _uid) {}

  // 返回待调度的初始化协程，调用方须等它成功后再创建桶权限状态。
  RGWCoroutine *init_cr(RGWDataSyncEnv *sync_env) {
    // 协程运行时才排队，请求持有动作引用并通过完成通知交回执行结果。
    return new RGWGenericAsyncCR(sync_env->cct,
                                 sync_env->async_rados,
                                 init_action);
  }

  // 同步路径在当前调用中完成用户加载并直接返回结果。
  int init() {
    // 复用异步路径的动作，保持两种调用方式的错误处理一致。
    return init_action->operate();
  }

  // 按目标桶组合共享用户身份、桶访问控制列表和可选的桶策略。
  class Bucket {
    // 初始化时沿用用户处理器提供的日志上下文。
    const DoutPrefixProvider *dpp;
    // 解析桶策略和构造权限状态时使用同一配置上下文。
    CephContext *cct;
    // 保留用户资料，保证权限状态引用的环境和身份持续有效。
    std::shared_ptr<_info> info;
    // 必须从目标桶属性中成功解码，所有者还用于区分跨账户请求。
    RGWAccessControlPolicy bucket_acl;
    // 加载桶权限资料成功后才构造，检查权限前必须完成初始化。
    std::optional<perm_state> ps;
    // 桶可以没有策略，已有策略解析异常时初始化返回拒绝访问。
    boost::optional<rgw::IAM::Policy> bucket_policy;
  public:
    // 默认对象尚未绑定目标桶，不能直接调用权限检查。
    Bucket() {}

    // 复用已加载的用户资料，读取目标桶权限并用身份的权限掩码构造检查状态。
    int init(RGWUserPermHandler *handler,
             const RGWBucketInfo& bucket_info,
             const std::map<std::string, bufferlist>& bucket_attrs);

    // 对目标对象和指定操作鉴权，跨账户访问要求身份和资源两侧都允许。
    bool verify_bucket_permission(const rgw_obj_key& obj_key, const uint64_t op) const;
    // 返回策略效果，复制标签时调用方只在显式拒绝时排除标签。
    rgw::IAM::Effect evaluate_iam_policies(const rgw_obj_key& obj_key, const uint64_t op) const;
  };

  // 从属性表解码访问控制列表，缺失返回 -ENOENT，内容损坏返回 -EIO。
  static int policy_from_attrs(CephContext *cct,
                               const std::map<std::string, bufferlist>& attrs,
                               RGWAccessControlPolicy *acl);

  // 在用户初始化成功后，将指定桶的权限上下文填入调用方对象。
  int init_bucket(const RGWBucketInfo& bucket_info,
                  const std::map<std::string, bufferlist>& bucket_attrs,
                  Bucket *bs) {
    // 保留桶属性缺失或策略解析失败的返回码，供调用方决定是否中止复制。
    return bs->init(this, bucket_info, bucket_attrs);
  }
};
