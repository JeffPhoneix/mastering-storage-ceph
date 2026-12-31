// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>

#include "include/stringify.h"

#include "rgw_coroutine.h"
#include "rgw_http_client.h"
#include "rgw_metadata.h"
#include "rgw_meta_sync_status.h"
#include "rgw_sal.h"
#include "rgw_sal_rados.h"
#include "rgw_sync_trace.h"
#include "rgw_mdlog.h"
#include "sync_fairness.h"

// 错误日志独立轮转到三十二个对象，与业务日志分片数无关。
#define ERROR_LOGGER_SHARDS 32
// 追加和读取错误记录时共用的对象名前缀。
#define RGW_SYNC_ERROR_LOG_SHARD_PREFIX "sync.error-log"

// 主区日志概况给出可续读的历史范围和分片规模。
struct rgw_mdlog_info {
  // 协议字段为对象数，实际按日志分片解释。
  uint32_t num_shards;
  // 主区仍保留日志的最早周期标识。
  std::string period; //< period id of the master's oldest metadata log
  // 与本地进度比较时使用该周期的域纪元。
  epoch_t realm_epoch; //< realm epoch of oldest metadata log

  // 未解码前没有已知分片或历史纪元。
  rgw_mdlog_info() : num_shards(0), realm_epoch(0) {}

  // 从主区日志概况响应恢复三个字段。
  void decode_json(JSONObj *obj);
};


// 远端日志与本地时间日志共用的重放记录。
struct rgw_mdlog_entry {
  // 分片内的日志位置，增量重放按它跟踪完成顺序。
  std::string id;
  // 元数据类别决定由哪个处理器应用变更。
  std::string section;
  // 类别内的名称，与类别拼接成完整键。
  std::string name;
  // 保留来源记录时间，供游标更新使用。
  ceph::real_time timestamp;
  // 操作是否完成取决于负载中的状态。
  RGWMetadataLogData log_data;

  // 解码主区返回的记录头和操作负载。
  void decode_json(JSONObj *obj);

  // 从本地时间日志恢复记录，失败时调用方应跳过此项。
  bool convert_from(cls::log::entry& le) {
    // 先复制位置、键和时间，负载解码失败也不会回滚这些字段。
    id = le.id;
    section = le.section;
    name = le.name;
    timestamp = le.timestamp;
    try {
      // 从二进制负载开头读取元数据操作信息。
      auto iter = le.data.cbegin();
      decode(log_data, iter);
    // 格式错误只报告转换失败，不让异常中断整页遍历。
    } catch (buffer::error& err) {
      return false;
    }
    return true;
  }
};

// 主区一个日志分片的单页响应。
struct rgw_mdlog_shard_data {
  // 协议返回的分页位置，克隆路径另取末条编号。
  std::string marker;
  // 对端声明是否截断，克隆路径自行按页大小判断。
  bool truncated;
  // 保留主区返回的条目顺序。
  std::vector<rgw_mdlog_entry> entries;

  // 将分页控制信息和记录列表一并解码。
  void decode_json(JSONObj *obj);
};

class RGWAsyncRadosProcessor;
class RGWMetaSyncStatusManager;
class RGWMetaSyncCR;
class RGWRESTConn;
class RGWSyncTraceManager;

// 将同步错误分散到独立时间日志对象，供后续查阅。
class RGWSyncErrorLogger {
  // 借用存储服务构造日志记录及追加任务。
  rgw::sal::RadosStore* store;

  // 以轮转结果为下标缓存目标对象名。
  std::vector<std::string> oids;
  // 必须为正数，作为计数器取模的除数。
  int num_shards;

  // 各调用者共享的原子轮转序号，首条记录先递增再选片。
  std::atomic<int64_t> counter = { 0 };
public:
  // 根据前缀和分片数预建对象名。
  RGWSyncErrorLogger(rgw::sal::RadosStore* _store, const std::string &oid_prefix, int _num_shards);
  // 返回尚待调度的错误追加协程，错误码由调用方传入正值。
  RGWCoroutine *log_error_cr(const DoutPrefixProvider *dpp, const std::string& source_zone, const std::string& section, const std::string& name, uint32_t error_code, const std::string& message);

  // 生成可由其他读取方复用的分片对象名。
  static std::string get_shard_oid(const std::string& oid_prefix, int shard_id);
};

// 错误详情编码在时间日志负载中，业务类别和名称另存于记录头。
struct rgw_sync_error_info {
  // 标明失败的同步来源区。
  std::string source_zone;
  // 保存取正后的错误码。
  uint32_t error_code;
  // 附带失败操作和错误描述。
  std::string message;

  // 未解码时错误码默认为零。
  rgw_sync_error_info() : error_code(0) {}
  // 复制错误现场，避免异步追加依赖调用方字符串。
  rgw_sync_error_info(const std::string& _source_zone, uint32_t _error_code, const std::string& _message) : source_zone(_source_zone), error_code(_error_code), message(_message) {}

  // 按首版格式写入错误详情。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    // 来源、错误码和说明按固定顺序序列化。
    encode(source_zone, bl);
    encode(error_code, bl);
    encode(message, bl);
    ENCODE_FINISH(bl);
  }

  // 按编码顺序从日志负载恢复错误信息。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先读来源区，再还原错误码与可读说明。
    decode(source_zone, bl);
    decode(error_code, bl);
    decode(message, bl);
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_sync_error_info)

// 默认退避上限以秒计。
#define DEFAULT_BACKOFF_MAX 30

// 在线程与协程重试路径中复用相同的指数退避规则。
class RGWSyncBackoff {
  // 上一次计算的等待秒数，零表示下一次从一秒开始。
  int cur_wait;
  // 单次退避的秒数上限。
  int max_secs;

  // 每次等待前计算下一档并截断到上限。
  void update_wait_time();
public:
  // 新实例尚无失败历史，可指定最大等待秒数。
  explicit RGWSyncBackoff(int _max_secs = DEFAULT_BACKOFF_MAX) : cur_wait(0), max_secs(_max_secs) {}

  // 推进退避档位并阻塞调用线程。
  void backoff_sleep();
  // 清空累积等待，供恢复进展后的下一轮使用。
  void reset() {
    cur_wait = 0;
  }

  // 将等待登记到指定协程，不阻塞整个线程。
  void backoff(RGWCoroutine *op);
};

// 为可重建的工作协程统一处理重试和成功收尾。
class RGWBackoffControlCR : public RGWCoroutine
{
  // 持有当前工作协程的额外引用，退避期间为空。
  RGWCoroutine *cr;
  // 保护当前任务的发布与撤下，派生类并发取用时也需持锁。
  ceph::mutex lock;

  // 跨多次工作尝试保留退避档位。
  RGWSyncBackoff backoff;
  // 由工作协程写回，指示下次等待前是否重置档位。
  bool reset_backoff;

  // 开启时，忙和稍后重试之外的主体错误会直接上报。
  bool exit_on_error;

protected:
  // 交给工作协程回报进展，指针寿命受控制器限制。
  bool *backoff_ptr() {
    return &reset_backoff;
  }

  // 派生类通过同一把锁协调通知路径和工作任务替换。
  ceph::mutex& cr_lock() {
    return lock;
  }

  // 返回借用指针，解锁后仍要使用时需先取得引用。
  RGWCoroutine *get_cr() {
    return cr;
  }

public:
  // 设置失败策略，初始没有已发布的工作任务。
  RGWBackoffControlCR(CephContext *_cct, bool _exit_on_error)
    : RGWCoroutine(_cct),
      cr(nullptr),
      lock(ceph::make_mutex("RGWBackoffControlCR::lock:" + stringify(this))),
      reset_backoff(false), exit_on_error(_exit_on_error) {
  }

  // 中途销毁时归还仍由控制器持有的工作协程引用。
  ~RGWBackoffControlCR() override {
    // 正常回收已清空指针时无需再释放。
    if (cr) {
      cr->put();
    }
  }

  // 每次尝试都由派生类构造新的主体协程。
  virtual RGWCoroutine *alloc_cr() = 0;
  // 主体成功后可选地运行一次收尾，空指针按成功处理。
  virtual RGWCoroutine *alloc_finisher_cr() { return NULL; }

  // 按错误策略重试主体，收尾错误直接交给调用方。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 由上层组装并借给各阶段协程的同步服务集合。
struct RGWMetaSyncEnv {
  // 异步操作沿用调用方提供的日志前缀。
  const DoutPrefixProvider *dpp;
  // 提供租期、并发窗口和轮询间隔等配置。
  CephContext *cct{nullptr};
  // 访问本地日志池及元数据管理器。
  rgw::sal::RadosStore* store{nullptr};
  // 查询主区日志和元数据，本地只读路径允许为空。
  RGWRESTConn *conn{nullptr};
  // 接收本地阻塞式读写请求的工作队列。
  RGWAsyncRadosProcessor *async_rados{nullptr};
  // 管理远端异步请求并对接协程完成队列。
  RGWHTTPManager *http_manager{nullptr};
  // 远端读取重试耗尽时用于追加错误记录。
  RGWSyncErrorLogger *error_logger{nullptr};
  // 各层同步协程共用的跟踪服务。
  RGWSyncTraceManager *sync_tracer{nullptr};
  // 运行时借用竞标管理器，判断是否应尝试持有分片租约。
  rgw::sync_fairness::BidManager* bid_manager{nullptr};

  // 默认构造后仍需绑定服务再交给协程。
  RGWMetaSyncEnv() {}

  // 仅保存外部服务地址，竞标管理器另在启动后设置。
  void init(const DoutPrefixProvider *_dpp, CephContext *_cct, rgw::sal::RadosStore* _store, RGWRESTConn *_conn,
            RGWAsyncRadosProcessor *_async_rados, RGWHTTPManager *_http_manager,
            RGWSyncErrorLogger *_error_logger, RGWSyncTraceManager *_sync_tracer);

  // 按分片号定位进度与租约共用的状态对象。
  std::string shard_obj_name(int shard_id);
  // 返回记录全局阶段和周期的对象名。
  std::string status_oid();
};

// read mdlog.sync-status from the local zone. unlike RGWMetaSyncStatusManager::read_sync_status(),
// this does not skip the read when the zone is already treated as meta master.
// 周期更新即使已视本区为主区，也可直接读取本地同步进度。
int rgw_read_local_meta_sync_status(const DoutPrefixProvider *dpp,
                                    rgw::sal::RadosStore* store,
                                    rgw_meta_sync_status *sync_status);

// 管理主区日志访问、状态恢复和长期运行的元数据同步协程。
class RGWRemoteMetaLog : public RGWCoroutinesManager {
  // 借用状态管理器提供的日志前缀。
  const DoutPrefixProvider *dpp;
  // 后端提供区域配置和本地日志服务。
  rgw::sal::RadosStore* store;
  // 初始化时从区域服务取得主区连接。
  RGWRESTConn *conn;
  // 复用存储服务的异步工作队列。
  RGWAsyncRadosProcessor *async_rados;

  // 请求完成与本协程管理器使用同一完成队列。
  RGWHTTPManager http_manager;
  // 保存构造时传入的外层管理器地址。
  RGWMetaSyncStatusManager *status_manager;
  // 初始化后由本实例负责释放错误日志器。
  RGWSyncErrorLogger *error_logger{nullptr};
  // 实际环境从存储后端取得跟踪器，此成员默认留空。
  RGWSyncTraceManager *sync_tracer{nullptr};

  // 指向已创建的周期任务，供外部通知转发。
  RGWMetaSyncCR *meta_sync_cr{nullptr};

  // 主线程在概况查询、初始化和建表阶段共用的退避状态。
  RGWSyncBackoff backoff;

  // 作为成员保存，使子协程运行期间服务地址有效。
  RGWMetaSyncEnv sync_env;

  // 将已启动的管理器和存储服务接入共享环境。
  void init_sync_env(RGWMetaSyncEnv *env);
  // 写回全局信息，返回写操作的完成状态。
  int store_sync_info(const DoutPrefixProvider *dpp, const rgw_meta_sync_info& sync_info);

  // 停止路径置位，由外层重试循环检查。
  std::atomic<bool> going_down = { false };

  RGWSyncTraceNodeRef tn;

public:
  // 共享后端协程注册表，并将请求管理器接到本实例完成队列。
  RGWRemoteMetaLog(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* _store,
                   RGWAsyncRadosProcessor *async_rados,
                   RGWMetaSyncStatusManager *_sm)
    : RGWCoroutinesManager(_store->ctx(), _store->getRados()->get_cr_registry()),
      dpp(dpp), store(_store), conn(NULL), async_rados(async_rados),
      http_manager(store->ctx(), completion_mgr),
      status_manager(_sm) {}

  // 释放本实例分配的错误日志器。
  ~RGWRemoteMetaLog() override;

  // 绑定主区连接并启动异步请求处理。
  int init();
  // 设置退出标志并停止协程调度。
  void finish();

  // 读取主区日志分片数及可用的最早周期。
  int read_log_info(const DoutPrefixProvider *dpp, rgw_mdlog_info *log_info);
  // 查询指定周期全部分片的日志头，主区自身跳过。
  int read_master_log_shards_info(const DoutPrefixProvider *dpp, const std::string& master_period, std::map<int, RGWMetadataLogInfo> *shards_info);
  // 从每个给定位置之后最多各取一条，游标按值传入。
  int read_master_log_shards_next(const DoutPrefixProvider *dpp, const std::string& period, std::map<int, std::string> shard_markers, std::map<int, rgw_mdlog_shard_data> *result);
  // 通过独立调度器读取本地进度，主区直接返回成功。
  int read_sync_status(const DoutPrefixProvider *dpp, rgw_meta_sync_status *sync_status);
  // 按主区分片数初始化全局状态和各片增量起点。
  int init_sync_status(const DoutPrefixProvider *dpp);
  // 恢复阶段并驱动持续同步，配置存储用于补全周期历史。
  int run_sync(const DoutPrefixProvider *dpp, optional_yield y, rgw::sal::ConfigStore* cfgstore);

  // 提示指定分片提前检查日志，未启动时忽略。
  void wakeup(int shard_id);

  // 返回内部环境引用，借用期不能超出管理器寿命。
  RGWMetaSyncEnv& get_sync_env() {
    return sync_env;
  }
};

// 为后台线程提供元数据同步的初始化、运行和停止入口。
class RGWMetaSyncStatusManager : public DoutPrefixProvider {
  // 借用网关后端取得区域及日志池配置。
  rgw::sal::RadosStore* store;
  // 初始化时打开本区日志池的操作上下文。
  librados::IoCtx ioctx;

  // 内嵌协程管理器承接远端查询和同步调度。
  RGWRemoteMetaLog master_log;

  // 初始化时按本地分片号缓存进度对象地址。
  std::map<int, rgw_raw_obj> shard_objs;

  // 用时间和分片号联合排序，允许多个分片具有相同时间。
  struct utime_shard {
    // 时间索引的第一排序字段。
    real_time ts;
    // 同一时间下区分不同分片。
    int shard_id;

    // 负一表示尚未填入实际分片号。
    utime_shard() : shard_id(-1) {}

    // 时间相等时以编号打破并列，避免映射键互相覆盖。
    bool operator<(const utime_shard& rhs) const {
      if (ts == rhs.ts) {
	return shard_id < rhs.shard_id;
      }
      return ts < rhs.ts;
    }
  };

  // 初始化时间索引时独占此锁，本文件未见并发读路径。
  ceph::shared_mutex ts_to_shard_lock = ceph::make_shared_mutex("ts_to_shard_lock");
  // 以时间和分片号的组合定位分片。
  std::map<utime_shard, int> ts_to_shard;
  // 按分片顺序初始化为空串，实际克隆游标另由分片协程维护。
  std::vector<std::string> clone_markers;

public:
  // 将自身作为日志前缀提供者和外层管理器传给远端日志实例。
  RGWMetaSyncStatusManager(rgw::sal::RadosStore* _store, RGWAsyncRadosProcessor *async_rados)
    : store(_store), master_log(this, store, async_rados, this)
  {}

  // 内嵌远端管理器随本对象销毁。
  virtual ~RGWMetaSyncStatusManager() override;

  // 从区启动时检查主区连接、打开日志池并恢复分片布局。
  int init(const DoutPrefixProvider *dpp);

  // 将本地状态查询交给远端日志管理器的独立读取路径。
  int read_sync_status(const DoutPrefixProvider *dpp, rgw_meta_sync_status *sync_status) {
    return master_log.read_sync_status(dpp, sync_status);
  }
  // 显式建立同步状态并采集各片日志尾部。
  int init_sync_status(const DoutPrefixProvider *dpp) { return master_log.init_sync_status(dpp); }
  // 转发主区日志概况查询。
  int read_log_info(const DoutPrefixProvider *dpp, rgw_mdlog_info *log_info) {
    return master_log.read_log_info(dpp, log_info);
  }
  // 将指定周期各片的日志头写入调用方映射。
  int read_master_log_shards_info(const DoutPrefixProvider *dpp, const std::string& master_period, std::map<int, RGWMetadataLogInfo> *shards_info) {
    return master_log.read_master_log_shards_info(dpp, master_period, shards_info);
  }
  // 以调用方提供的分片位置查询各自的下一条记录。
  int read_master_log_shards_next(const DoutPrefixProvider *dpp, const std::string& period, std::map<int, std::string> shard_markers, std::map<int, rgw_mdlog_shard_data> *result) {
    return master_log.read_master_log_shards_next(dpp, period, shard_markers, result);
  }

  // 由后台线程调用，通常持续到停止或出现不可继续的错误。
  int run(const DoutPrefixProvider *dpp, optional_yield y, rgw::sal::ConfigStore* cfgstore) { return master_log.run_sync(dpp, y, cfgstore); }


  // implements DoutPrefixProvider
  CephContext *get_cct() const override { return store->ctx(); }
  unsigned get_subsys() const override;
  std::ostream& gen_prefix(std::ostream& out) const override;

  // 将变更通知路由到指定分片。
  void wakeup(int shard_id) { return master_log.wakeup(shard_id); }
  // 通知远端日志管理器结束同步循环。
  void stop() {
    master_log.finish();
  }
};

// 约定如何向同一执行器提交多个有顺序要求的写入。
class RGWOrderCallCR : public RGWCoroutine
{
public:
  // 绑定执行写入所需的协程上下文。
  RGWOrderCallCR(CephContext *cct) : RGWCoroutine(cct) {}

  // 接收待调度协程，由具体实现决定如何合并。
  virtual void call_cr(RGWCoroutine *_cr) = 0;
};

// 已开始的写入串行完成，尚未开始的只保留最后一次提交。
class RGWLastCallerWinsCR : public RGWOrderCallCR
{
  // 单个待发槽位，正在执行的请求已经移交调用栈。
  RGWCoroutine *cr{nullptr};

public:
  // 创建时没有待执行的写入。
  explicit RGWLastCallerWinsCR(CephContext *cct) : RGWOrderCallCR(cct) {}
  // 未执行的请求仍归本对象所有，销毁时需归还引用。
  ~RGWLastCallerWinsCR() {
    // 槽位为空时当前请求已交给调用栈或根本未提交。
    if (cr) {
      cr->put();
    }
  }

  // 一次调用一个待发请求，失败时停止继续派发。
  int operate(const DoutPrefixProvider *dpp) override;

  // 接管新请求，允许替代仍在等待的旧快照。
  void call_cr(RGWCoroutine *_cr) override {
    // 被覆盖的请求不再执行，先归还它的引用。
    if (cr) {
      cr->put();
    }
    // 当前执行中的请求不受这次赋值影响。
    cr = _cr;
  }
};

// 按有序位置跟踪连续完成范围，重试标记另按业务键维护。
template <class T, class K>
class RGWSyncShardMarkerTrack {
  // 保存一个位置对应的进度附加信息。
  struct marker_entry {
    // 全量遍历序号，元数据增量路径传零。
    uint64_t pos;
    // 与该位置对应的日志时间，全量路径可传零时间。
    real_time timestamp;

    // 默认位置不携带全量序号。
    marker_entry() : pos(0) {}
    // 将序号和时间与登记时的位置绑定。
    marker_entry(uint64_t _p, const real_time& _ts) : pos(_p), timestamp(_ts) {}
  };
  // 最小在途位置限制本轮可提交的最大进度。
  typename std::map<T, marker_entry> pending;

  // 已完成但尚未交给写入控制器的位置，允许乱序到达。
  std::map<T, marker_entry> finish_markers;

  // 累计多少次完成后尝试批量更新。
  int window_size;
  // 自上次选出可提交范围以来的完成次数。
  int updates_since_flush;

  // 持有当前顺序执行器的引用，供后续写入合并。
  RGWOrderCallCR *order_cr{nullptr};

protected:
  // 同一业务键在处理期间再次出现时，可要求任务再检查一次。
  typename std::set<K> need_retry_set;

  // 派生类将已选出的最高安全位置编码成写协程。
  virtual RGWCoroutine *store_marker(const T& new_marker, uint64_t index_pos, const real_time& timestamp) = 0;
  // 为本分片创建串行调度写入的执行器。
  virtual RGWOrderCallCR *allocate_order_control_cr() = 0;
  // 允许派生类在位置移出在途表后清理业务键索引。
  virtual void handle_finish(const T& marker) { }

public:
  // 初始没有待刷新的完成项，窗口按完成次数计算。
  RGWSyncShardMarkerTrack(int _window_size) : window_size(_window_size), updates_since_flush(0) {}
  // 释放跟踪器自身保留的控制器引用。
  virtual ~RGWSyncShardMarkerTrack() {
    // 控制器尚未创建或已摘除时无需归还。
    if (order_cr) {
      order_cr->put();
    }
  }

  // 派发前登记位置，返回假表示此位置仍在处理。
  bool start(const T& pos, uint64_t index_pos, const real_time& timestamp) {
    // 只检查在途表，已完成的位置可能再次登记。
    if (pending.find(pos) != pending.end()) {
      return false;
    }
    // 保存本次位置的序号和时间供完成时取回。
    pending[pos] = marker_entry(index_pos, timestamp);
    return true;
  }

  // 将无需派发的进度候选直接加入完成表，不增加完成计数。
  void try_update_high_marker(const T& pos, uint64_t index_pos, const real_time& timestamp) {
    finish_markers[pos] = marker_entry(index_pos, timestamp);
  }

  // 登记单项完成，必要时返回需由调用方调度的写入控制器。
  RGWCoroutine *finish(const T& pos) {
    // 没有在途项时忽略多余的完成通知。
    if (pending.empty()) {
      /* can happen, due to a bug that ended up with multiple objects with the same name and version
       * -- which can happen when versioning is enabled an the version is 'null'.
       */
      return NULL;
    }

    // 先取得最早在途位置，删除后就无法再作此判断。
    typename std::map<T, marker_entry>::iterator iter = pending.begin();

    // 只有释放最早位置才可能扩大连续完成范围。
    bool is_first = (pos == iter->first);

    // 按通知中的位置找回原有序号和时间。
    typename std::map<T, marker_entry>::iterator pos_iter = pending.find(pos);
    // 未登记或已回收的通知不能再次计入完成数。
    if (pos_iter == pending.end()) {
      /* see pending.empty() comment */
      return NULL;
    }

    // 先复制进度信息，再从在途表移除该项。
    finish_markers[pos] = pos_iter->second;

    pending.erase(pos);

    // 让派生类同步清理按业务键保存的状态。
    handle_finish(pos);

    // 每个有效完成只计一次，乱序完成也计入窗口。
    updates_since_flush++;

    // 最早项完成且已满窗口或不再有在途项时尝试刷新。
    if (is_first && (updates_since_flush >= window_size || pending.empty())) {
      return flush();
    }
    // 暂无新协程需要调度，完成信息仍留在表内。
    return NULL;
  }

  // 选择严格早于最小在途位置的最高完成项。
  RGWCoroutine *flush() {
    // 没有候选位置就不创建写入。
    if (finish_markers.empty()) {
      return NULL;
    }

    typename std::map<T, marker_entry>::iterator i;

    // 无在途项时整张完成表都可提交。
    if (pending.empty()) {
      i = finish_markers.end();
    } else {
      // 找到第一个不能越过的候选位置，保留它及其后所有项。
      i = finish_markers.lower_bound(pending.begin()->first);
    }
    // 所有完成项都被更早的在途项挡住时保留原计数。
    if (i == finish_markers.begin()) {
      return NULL;
    }
    // 只有选出可提交前缀后才重置窗口。
    updates_since_flush = 0;

    // 保存半开区间终点，再回退到可提交的最后一项。
    auto last = i;
    --i;
    // 游标、序号和时间必须来自同一条完成记录。
    const T& high_marker = i->first;
    marker_entry& high_entry = i->second;
    // 构造写入并交给顺序控制器，可能合入已有任务。
    RGWCoroutine *cr = order(store_marker(high_marker, high_entry.pos, high_entry.timestamp));
    // 移除的是已交付调度的前缀，此时写入仍可能失败。
    finish_markers.erase(finish_markers.begin(), last);
    // 合并到既有执行器时返回空指针。
    return cr;
  }

  /*
   * a key needs retry if it was processing when another marker that points
   * to the same bucket shards arrives. Instead of processing it, we mark
   * it as need_retry so that when we finish processing the original, we
   * retry the processing on the same bucket shard, in case there are more
   * entries to process. This closes a race that can happen.
   */
  // 按业务键查询是否又有变更需要重读。
  bool need_retry(const K& key) {
    return (need_retry_set.find(key) != need_retry_set.end());
  }

  // 重复通知合并为同一个待重试标志。
  void set_need_retry(const K& key) {
    need_retry_set.insert(key);
  }

  // 消费重试请求后按键清除，便于识别后来的通知。
  void reset_need_retry(const K& key) {
    need_retry_set.erase(key);
  }

  // 复用尚在工作的执行器，避免同一分片的游标写并行覆盖。
  RGWCoroutine *order(RGWCoroutine *cr) {
    /* either returns a new RGWLastWriteWinsCR, or update existing one, in which case it returns
     * nothing and the existing one will call the cr
     */
    // 已结束的执行器不能再接收新请求，先释放保留引用。
    if (order_cr && order_cr->is_done()) {
      order_cr->put();
      order_cr = nullptr;
    }
    // 没有可复用的执行器时才创建并返回新任务。
    if (!order_cr) {
      order_cr = allocate_order_control_cr();
      // 除交给调用栈的引用外，跟踪器自己再保留一份。
      order_cr->get();
      // 首次提交后由调用方启动执行器。
      order_cr->call_cr(cr);
      return order_cr;
    }
    // 已有执行器负责消费新请求，调用方无需再次启动它。
    order_cr->call_cr(cr);
    return nullptr; /* don't call it a second time */
  }
};

class RGWMetaSyncShardMarkerTrack;

// 从主区读取单键现值并应用到本地，成功后报告进度。
class RGWMetaSyncSingleEntryCR : public RGWCoroutine {
  // 借用分片任务所用的存储、连接和错误日志服务。
  RGWMetaSyncEnv *sync_env;

  // 类别与名称组成的完整业务键。
  std::string raw_key;
  // 全量时为索引键，增量时为该条日志的编号。
  std::string entry_marker;
  // 只对已完成操作执行实际同步。
  RGWMDLogStatus op_status;

  // 首个冒号在完整键中的位置。
  ssize_t pos;
  // 用于选择元数据类别的前缀。
  std::string section;
  // 分隔符之后的原始名称。
  std::string key;

  // 跨子调用保留读取或应用结果，避免被错误日志写入覆盖。
  int sync_status;

  // 保存主区正文，供本地写入重试复用。
  bufferlist md_bl;

  // 由分片协程持有，单条任务仅报告自身位置完成。
  RGWMetaSyncShardMarkerTrack *marker_tracker;

  // 读取和本地应用分别从零计算尝试次数。
  int tries;

  bool error_injection;

  RGWSyncTraceNodeRef tn;

public:
  // 复制键、位置和状态，跟踪器由外层任务保持有效。
  RGWMetaSyncSingleEntryCR(RGWMetaSyncEnv *_sync_env,
                           const std::string& _raw_key, const std::string& _entry_marker,
                           const RGWMDLogStatus& _op_status,
                           RGWMetaSyncShardMarkerTrack *_marker_tracker, const RGWSyncTraceNodeRef& _tn_parent);

  // 应用失败不报告位置完成，错误交给分片控制路径重试。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 为按分片派发的查询统一限制并发和汇总错误。
class RGWShardCollectCR : public RGWCoroutine {
  // 已派发但尚未收回结果的子任务数。
  int current_running = 0;
 protected:
  // 达到此上限后先等待子栈结束。
  int max_concurrent;
  // 记录经过过滤后的最后一个负值。
  int status = 0;

  // called with the result of each child. error codes can be ignored by
  // returning 0. if handle_result() returns a negative value, it's
  // treated as an error and stored in 'status'. the last such error is
  // reported to the caller with set_cr_error()
  // 派生类可将允许忽略的错误归零。
  virtual int handle_result(int r) = 0;
 public:
  // 以调用方指定的并发上限启动收集器。
  RGWShardCollectCR(CephContext *_cct, int _max_concurrent)
    : RGWCoroutine(_cct), max_concurrent(_max_concurrent)
  {}

  // 成功派发一个任务返回真，分片耗尽返回假。
  virtual bool spawn_next() = 0;
  // 全部派发并收齐结果后才报告最终状态。
  int operate(const DoutPrefixProvider *dpp) override;
};

// factory functions for meta sync coroutines needed in mdlog trimming

// 裁剪路径在主区分片为空时用此查询取得最后更新时间。
RGWCoroutine* create_read_remote_mdlog_shard_info_cr(RGWMetaSyncEnv *env,
                                                     const std::string& period,
                                                     int shard_id,
                                                     RGWMetadataLogInfo* info);

// 裁剪路径从空位置取首条记录，必要时再次列举确认仍为空。
RGWCoroutine* create_list_remote_mdlog_shard_cr(RGWMetaSyncEnv *env,
                                                const std::string& period,
                                                int shard_id,
                                                const std::string& marker,
                                                uint32_t max_entries,
                                                rgw_mdlog_shard_data *result);

