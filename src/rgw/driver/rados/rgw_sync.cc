// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_sync.h"
#include "rgw_rest_conn.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"

#include "services/svc_zone.h"
#include "services/svc_mdlog.h"
#include "services/svc_cls.h"

#include <boost/asio/yield.hpp>

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "meta sync: ")

using namespace std;

// 全局状态对象记录同步阶段和当前周期。
static string mdlog_sync_status_oid = "mdlog.sync-status";
// 各分片独立保存重放位置，也分别在这些对象上申请租约。
static string mdlog_sync_status_shard_prefix = "mdlog.sync-status.shard";
// 全量枚举得到的键按日志分片写入临时索引。
static string mdlog_sync_full_sync_index_prefix = "meta.full-sync.index";

// 各网关通过同一对象协调分片竞争。
static const string meta_sync_bids_oid = "meta-sync-bids";

// 为持续续租协程提供多态析构入口。
RGWContinuousLeaseCR::~RGWContinuousLeaseCR() {}

// 按正分片数预建错误日志对象名，写入时直接按下标选择。
RGWSyncErrorLogger::RGWSyncErrorLogger(rgw::sal::RadosStore* _store, const string &oid_prefix, int _num_shards) : store(_store), num_shards(_num_shards) {
  // 从零开始编号，使取模结果可直接索引对象名。
  for (int i = 0; i < num_shards; i++) {
    oids.push_back(get_shard_oid(oid_prefix, i));
  }
}
// 将前缀与十进制分片号拼成日志对象名。
string RGWSyncErrorLogger::get_shard_oid(const string& oid_prefix, int shard_id) {
  return fmt::format("{}.{}", oid_prefix, shard_id);
}

// 构造一条同步错误的追加协程，由调用方调度并等待。
RGWCoroutine *RGWSyncErrorLogger::log_error_cr(const DoutPrefixProvider *dpp, const string& source_zone, const string& section, const string& name, uint32_t error_code, const string& message) {
  cls::log::entry entry;

  // 来源区、错误码和消息放入记录负载。
  rgw_sync_error_info info(source_zone, error_code, message);
  bufferlist bl;
  // 将错误详情编码为时间日志可携带的字节串。
  encode(info, bl);
  // 用本地记录时间定位错误，类别和名称留在日志头中。
  store->svc()->cls->timelog.prepare_entry(entry, real_clock::now(), section, name, bl);

  // 共享计数器先原子递增再取模，错误分片与原业务分片无关。
  uint32_t shard_id = ++counter % num_shards;


  // 追加协程复制记录，调度后才提交写入并检查完成返回值。
  return new RGWRadosTimelogAddCR(dpp, store, oids[shard_id], entry);
}

// 每次等待前按秒计算下一档退避时间。
void RGWSyncBackoff::update_wait_time()
{
  // 初始或重置后的零值从一秒起步。
  if (cur_wait == 0) {
    cur_wait = 1;
  } else {
    // 连续失败时将上次等待秒数翻倍。
    cur_wait = (cur_wait << 1);
  }
  // 达到上限后固定在配置的秒数。
  if (cur_wait >= max_secs) {
    cur_wait = max_secs;
  }
}

// 在线程级重试路径阻塞当前线程。
void RGWSyncBackoff::backoff_sleep()
{
  update_wait_time();
  // 使用刚更新的秒数休眠。
  sleep(cur_wait);
}

// 协程重试只登记定时等待，让调度器继续执行其他栈。
void RGWSyncBackoff::backoff(RGWCoroutine *op)
{
  update_wait_time();
  // 时间参数的秒部分取退避值，纳秒部分为零。
  op->wait(utime_t(cur_wait, 0));
}

// 每轮重新分配工作协程，成功后再运行可选收尾。
int RGWBackoffControlCR::operate(const DoutPrefixProvider *dpp) {
  reenter(this) {
    // retry the operation until it succeeds
    // 失败后重新进入循环时，上轮工作协程已从控制器摘除。
    while (true) {
      yield {
        // 与派生类读取当前任务的路径共用互斥锁，避免对方看到未登记完整的指针。
        std::lock_guard l{lock};
        // 派生控制器根据当前分片状态创建新一轮任务。
        cr = alloc_cr();
        // 除调用栈的引用外，控制器另持一份供唤醒使用。
        cr->get();
        // 把任务交给当前栈，离开作用域即解锁，等待期间允许唤醒。
        call(cr);
      }
      {
        // 在同一把锁下释放额外引用并清空指针，防止派生类并发取得旧任务。
        std::lock_guard l{lock};
        // coverity[var_deref_model:SUPPRESS]
        cr->put();
        cr = NULL;
      }
      // 工作成功才跳出重试循环。
      if (retcode >= 0) {
        break;
      }
      // 忙和稍后重试两种结果即使启用出错退出也会退避。
      if (retcode != -EBUSY && retcode != -EAGAIN) {
        ldout(cct, 0) << "ERROR: RGWBackoffControlCR called coroutine returned " << retcode << dendl;
        // 其他错误由派生类选择上报或继续重试。
        if (exit_on_error) {
          return set_cr_error(retcode);
        }
      }
      // 工作协程可在取得进展后请求从最短等待重新开始。
      if (reset_backoff) {
        backoff.reset();
      }
      // 先挂起控制器，恢复后再分配任务。
      yield backoff.backoff(this);
    }

    // run an optional finisher
    // 未提供收尾协程时，空调用将返回码置零。
    yield call(alloc_finisher_cr());
    // 收尾失败直接返回，不重复已经成功的主体。
    if (retcode < 0) {
      ldout(cct, 0) << "ERROR: call to finisher_cr() failed: retcode=" << retcode << dendl;
      return set_cr_error(retcode);
    }
    return set_cr_done();
  }
  return 0;
}

// 从主区响应恢复分片规模和最早可用日志周期。
void rgw_mdlog_info::decode_json(JSONObj *obj) {
  // 协议中的对象数对应日志分片数。
  JSONDecoder::decode_json("num_objects", num_shards, obj);
  // 周期标识与域纪元一起定位历史起点。
  JSONDecoder::decode_json("period", period, obj);
  JSONDecoder::decode_json("realm_epoch", realm_epoch, obj);
}

// 将主区返回的单条记录还原为可写入本地日志的字段。
void rgw_mdlog_entry::decode_json(JSONObj *obj) {
  // 保留远端记录编号，供后续分页和重放定位。
  JSONDecoder::decode_json("id", id, obj);
  // 类别与名称共同标识待同步的元数据。
  JSONDecoder::decode_json("section", section, obj);
  JSONDecoder::decode_json("name", name, obj);
  utime_t ut;
  // 先按协议时间格式解析，再转为本地实时时钟类型。
  JSONDecoder::decode_json("timestamp", ut, obj);
  timestamp = ut.to_real_time();
  // 负载中的操作状态决定重放时是否读取元数据。
  JSONDecoder::decode_json("data", log_data, obj);
}

// 解包单个远端分片的一页结果。
void rgw_mdlog_shard_data::decode_json(JSONObj *obj) {
  // 分页位置与是否还有下页分别返回。
  JSONDecoder::decode_json("marker", marker, obj);
  JSONDecoder::decode_json("truncated", truncated, obj);
  // 逐项调用日志记录解码器。
  JSONDecoder::decode_json("entries", entries, obj);
};

// 以有限并发派发分片任务，收齐结果后再报告错误。
int RGWShardCollectCR::operate(const DoutPrefixProvider *dpp) {
  reenter(this) {
    // 派生类每成功派发一次才增加在途数。
    while (spawn_next()) {
      current_running++;

      // 到达上限时先等待一个子栈结束再继续派发。
      if (current_running >= max_concurrent) {
        int child_ret;
        yield wait_for_child();
        // 仅在取到完成结果后归还名额。
        if (collect_next(&child_ret)) {
          current_running--;
          // 让具体查询先过滤可接受的缺失错误。
          child_ret = handle_result(child_ret);
          // 保留最近一次未被过滤的失败，仍继续派发其他分片。
          if (child_ret < 0) {
            status = child_ret;
          }
        }
      }
    }
    // 没有新分片后仍需等完已持有输出地址的子栈。
    while (current_running > 0) {
      int child_ret;
      yield wait_for_child();
      // 每收回一个结果就减少一个待回收名额。
      if (collect_next(&child_ret)) {
        current_running--;
        // 尾批沿用同一错误过滤规则。
        child_ret = handle_result(child_ret);
        // 后续成功不能清除先前的失败。
        if (child_ret < 0) {
          status = child_ret;
        }
      }
    }
    // 只有所有子任务回收完毕才向上层返回汇总状态。
    if (status < 0) {
      return set_cr_error(status);
    }
    return set_cr_done();
  }
  return 0;
}

// 按连续分片号并发查询指定周期的日志头。
class RGWReadRemoteMDLogInfoCR : public RGWShardCollectCR {
  // 借用主区连接和异步请求管理器。
  RGWMetaSyncEnv *sync_env;

  // 周期字符串由外层调用持有到查询结束。
  const std::string& period;
  // 主区公布的分片总数限定派发范围。
  int num_shards;
  // 每个子任务写入调用方映射中的独立槽位。
  map<int, RGWMetadataLogInfo> *mdlog_info;

  // 下一次派发的分片号。
  int shard_id;
#define READ_MDLOG_MAX_CONCURRENT 10

  // 将尚无日志对象的分片视为空分片。
  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    // 其他错误保留原码交给汇总器。
    if (r < 0) {
      ldout(cct, 4) << "failed to fetch mdlog status: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
public:
  // 从零号分片开始，最多同时查询十个分片。
  RGWReadRemoteMDLogInfoCR(RGWMetaSyncEnv *_sync_env,
                     const std::string& period, int _num_shards,
                     map<int, RGWMetadataLogInfo> *_mdlog_info) : RGWShardCollectCR(_sync_env->cct, READ_MDLOG_MAX_CONCURRENT),
                                                                 sync_env(_sync_env),
                                                                 period(period), num_shards(_num_shards),
                                                                 mdlog_info(_mdlog_info), shard_id(0) {}
  // 每次为一个分片分配读取协程。
  bool spawn_next() override;
};

// 只查询调用方指定的分片，各自从给定位置续读。
class RGWListRemoteMDLogCR : public RGWShardCollectCR {
  // 子请求共享同步环境。
  RGWMetaSyncEnv *sync_env;

  // 所有分片使用同一日志周期。
  const std::string& period;
  // 接管分片到起始游标的映射。
  map<int, string> shards;
  // 限额对每个分片分别生效。
  int max_entries_per_shard;
  // 分片号直接索引调用方的分页结果。
  map<int, rgw_mdlog_shard_data> *result;

  // 跨挂起点保留下一个未派发的分片。
  map<int, string>::iterator iter;
#define READ_MDLOG_MAX_CONCURRENT 10

  // 缺失分片不妨碍其他分片返回下一条记录。
  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    // 其他负值仍由父协程汇总。
    if (r < 0) {
      ldout(cct, 4) << "failed to list remote mdlog shard: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
public:
  // 固定本次查询的周期和每片条数。
  RGWListRemoteMDLogCR(RGWMetaSyncEnv *_sync_env,
                     const std::string& period, map<int, string>& _shards,
                     int _max_entries_per_shard,
                     map<int, rgw_mdlog_shard_data> *_result) : RGWShardCollectCR(_sync_env->cct, READ_MDLOG_MAX_CONCURRENT),
                                                                 sync_env(_sync_env), period(period),
                                                                 max_entries_per_shard(_max_entries_per_shard),
                                                                 result(_result) {
    // 交换后迭代器只依赖协程自身持有的映射。
    shards.swap(_shards);
    iter = shards.begin();
  }
  // 按映射顺序逐个派发续读请求。
  bool spawn_next() override;
};

// 回收初始化时单独创建的错误日志器。
RGWRemoteMetaLog::~RGWRemoteMetaLog()
{
  delete error_logger;
}

// 通知外层循环退出并停止协程调度。
void RGWRemoteMetaLog::finish()
{
  // 先公布停止标志，避免外层再次启动同步。
  going_down = true;
  stop();
}

// 同步请求主区的元数据日志概况。
int RGWRemoteMetaLog::read_log_info(const DoutPrefixProvider *dpp, rgw_mdlog_info *log_info)
{
  // 通过类型参数选中元数据日志。
  rgw_http_param_pair pairs[] = { { "type", "metadata" },
                                  { NULL, NULL } };

  // 直接将响应解码到调用方提供的概况对象。
  int ret = conn->get_json_resource(dpp, "/admin/log", pairs, null_yield, *log_info);
  // 查询失败时不能据此推断分片数。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to fetch mdlog info" << dendl;
    return ret;
  }

  ldpp_dout(dpp, 20) << "remote mdlog, num_shards=" << log_info->num_shards << dendl;

  return 0;
}

// 先取得分片总数，再读取指定周期各分片的头信息。
int RGWRemoteMetaLog::read_master_log_shards_info(const DoutPrefixProvider *dpp, const string &master_period, map<int, RGWMetadataLogInfo> *shards_info)
{
  // 本区已是主区时跳过远端查询，输出保持原状。
  if (store->svc()->zone->is_meta_master()) {
    return 0;
  }

  rgw_mdlog_info log_info;
  // 以远端公布的规模确定本次查询范围。
  int ret = read_log_info(dpp, &log_info);
  // 概况不可用时不发起分片请求。
  if (ret < 0) {
    return ret;
  }

  // 运行到分片查询全部收回，期间输出映射保持有效。
  return run(dpp, new RGWReadRemoteMDLogInfoCR(&sync_env, master_period, log_info.num_shards, shards_info));
}

// 从各指定游标之后最多各取一条记录。
int RGWRemoteMetaLog::read_master_log_shards_next(const DoutPrefixProvider *dpp, const string& period, map<int, string> shard_markers, map<int, rgw_mdlog_shard_data> *result)
{
  // 主区无需向自身探测下一条记录。
  if (store->svc()->zone->is_meta_master()) {
    return 0;
  }

  // 每片限一条，传入的游标副本由查询协程接管。
  return run(dpp, new RGWListRemoteMDLogCR(&sync_env, period, shard_markers, 1, result));
}

// 准备远端请求调度和后续协程共用的环境。
int RGWRemoteMetaLog::init()
{
  // 连接由区域服务持有。
  conn = store->svc()->zone->get_master_conn();

  // 先启动异步请求管理器，再向子协程提供它。
  int ret = http_manager.start();
  // 启动失败时尚未分配错误日志器。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }

  // 为并发错误追加建立独立的轮转分片集合。
  error_logger = new RGWSyncErrorLogger(store, RGW_SYNC_ERROR_LOG_SHARD_PREFIX, ERROR_LOGGER_SHARDS);

  // 将已就绪的服务绑定到本实例的同步环境。
  init_sync_env(&sync_env);

  tn = sync_env.sync_tracer->add_node(sync_env.sync_tracer->root_node, "meta");

  return 0;
}

// 成员随管理器析构，远端日志实例自行释放所持资源。
RGWMetaSyncStatusManager::~RGWMetaSyncStatusManager(){}

std::ostream&  RGWMetaSyncStatusManager::gen_prefix(std::ostream& out) const
{
  return out << "meta sync: ";
}

unsigned RGWMetaSyncStatusManager::get_subsys() const
{
  return dout_subsys;
}

// 单次克隆请求最多读取一百条远端记录。
#define CLONE_MAX_ENTRIES 100

// 为从区打开日志池并恢复已有分片布局。
int RGWMetaSyncStatusManager::init(const DoutPrefixProvider *dpp)
{
  // 主区不启动从主区拉取的流程。
  if (store->svc()->zone->is_meta_master()) {
    return 0;
  }

  // 从区没有主区连接时无法发起同步。
  if (!store->svc()->zone->get_master_conn()) {
    ldpp_dout(dpp, -1) << "no REST connection to master zone" << dendl;
    return -EIO;
  }

  // 打开本区日志池，允许在池缺失时创建。
  int r = rgw_init_ioctx(dpp, store->getRados()->get_rados_handle(), store->svc()->zone->get_zone_params().log_pool, ioctx, true);
  // 池初始化失败就不再启动远端管理器。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to open log pool (" << store->svc()->zone->get_zone_params().log_pool << " ret=" << r << dendl;
    return r;
  }

  // 准备读取状态所需的协程环境。
  r = master_log.init();
  // 保留初始化阶段的原始错误。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to init remote log, r=" << r << dendl;
    return r;
  }

  // 复用远端管理器生成分片状态对象名。
  RGWMetaSyncEnv& sync_env = master_log.get_sync_env();

  rgw_meta_sync_status sync_status;
  // 读取已保存的阶段和各片进度，首次运行可没有状态对象。
  r = read_sync_status(dpp, &sync_status);
  // 除缺失外的错误不能当作首次同步。
  if (r < 0 && r != -ENOENT) {
    ldpp_dout(dpp, -1) << "ERROR: failed to read sync status, r=" << r << dendl;
    return r;
  }

  // 此处按本地记录的规模建立索引。
  int num_shards = sync_status.sync_info.num_shards;

  // 为每个分片缓存日志池和状态对象名。
  for (int i = 0; i < num_shards; i++) {
    shard_objs[i] = rgw_raw_obj(store->svc()->zone->get_zone_params().log_pool, sync_env.shard_obj_name(i));
  }

  // 独占时间索引锁初始化映射，作用域结束自动释放。
  std::unique_lock wl{ts_to_shard_lock};
  // 每片从空克隆位置和默认时间开始。
  for (int i = 0; i < num_shards; i++) {
    clone_markers.push_back(string());
    utime_shard ut;
    // 相同时间下仍通过分片号区分各条记录。
    ut.shard_id = i;
    ts_to_shard[ut] = i;
  }

  return 0;
}

// 绑定各服务的借用指针，分片竞标管理器由运行阶段另行设置。
void RGWMetaSyncEnv::init(const DoutPrefixProvider *_dpp, CephContext *_cct, rgw::sal::RadosStore* _store, RGWRESTConn *_conn,
                          RGWAsyncRadosProcessor *_async_rados, RGWHTTPManager *_http_manager,
                          RGWSyncErrorLogger *_error_logger, RGWSyncTraceManager *_sync_tracer) {
  // 日志上下文与存储服务贯穿本轮同步。
  dpp = _dpp;
  cct = _cct;
  store = _store;
  // 远端请求与本地阻塞操作分别交给对应管理器。
  conn = _conn;
  async_rados = _async_rados;
  http_manager = _http_manager;
  // 错误记录和跟踪节点复用外层设施。
  error_logger = _error_logger;
  sync_tracer = _sync_tracer;
}

// 返回各分片共享的全局同步状态对象名。
string RGWMetaSyncEnv::status_oid()
{
  return mdlog_sync_status_oid;
}

// 分片状态对象名只按分片号区分，跨周期复用。
string RGWMetaSyncEnv::shard_obj_name(int shard_id)
{
  return fmt::format("{}.{}", mdlog_sync_status_shard_prefix, shard_id);
}

// 将本地日志的同步分页读取移到异步工作线程。
class RGWAsyncReadMDLogEntries : public RGWAsyncRadosRequest {
  // 保留创建请求时传入的日志上下文。
  const DoutPrefixProvider *dpp;
  // 存储后端由同步环境持有。
  rgw::sal::RadosStore* store;
  // 指向本轮周期对应的本地日志。
  RGWMetadataLog *mdlog;
  // 一次请求只读取一个分片。
  int shard_id;
  // 限制本页的条目数。
  int max_entries;

protected:
  // 在工作线程中完成一次列举并归还句柄。
  int _send_request(const DoutPrefixProvider *dpp) override {
    real_time from_time;
    real_time end_time;

    void *handle;

    // 使用默认时间范围，从传入游标之后开始列举。
    mdlog->init_list_entries(shard_id, from_time, end_time, marker, &handle);

    // 将下一位置和截断标志与本页记录保存在请求内。
    int ret = mdlog->list_entries(dpp, handle, max_entries, entries, &marker, &truncated, null_yield);

    // 即使列举失败也释放本次读取句柄。
    mdlog->complete_list_entries(handle);

    return ret;
  }
public:
  // 初始值为续读位置，列举后接收返回位置。
  string marker;
  // 暂存本页原始记录，完成后移给调用方。
  vector<cls::log::entry> entries;
  // 表示本页之后是否还有记录。
  bool truncated;

  // 接管游标副本并绑定唤醒调用栈的完成通知。
  RGWAsyncReadMDLogEntries(const DoutPrefixProvider *dpp, RGWCoroutine *caller, RGWAioCompletionNotifier *cn, rgw::sal::RadosStore* _store,
                           RGWMetadataLog* mdlog, int _shard_id,
                           std::string _marker, int _max_entries)
    : RGWAsyncRadosRequest(caller, cn), dpp(dpp), store(_store), mdlog(mdlog),
      shard_id(_shard_id), max_entries(_max_entries), marker(std::move(_marker)) {}
};

// 在协程栈与本地日志工作线程之间转交分页结果。
class RGWReadMDLogEntriesCR : public RGWSimpleCoroutine {
  // 从环境取得请求队列。
  RGWMetaSyncEnv *sync_env;
  // 借用已确定周期的日志实例。
  RGWMetadataLog *const mdlog;
  // 读取目标分片。
  int shard_id;
  // 入队前保存本轮起点。
  string marker;
  // 调用方提供的游标同时接收下一页起点。
  string *pmarker;
  // 每次列举的条数上限。
  int max_entries;
  // 调用方持有的记录容器。
  vector<cls::log::entry> *entries;
  // 输出本页是否被截断。
  bool *truncated;

  // 请求引用保留到协程析构。
  RGWAsyncReadMDLogEntries *req{nullptr};

public:
  // 保存输出地址，调用方需保持这些对象有效直到返回。
  RGWReadMDLogEntriesCR(RGWMetaSyncEnv *_sync_env, RGWMetadataLog* mdlog,
                        int _shard_id, string*_marker, int _max_entries,
                        vector<cls::log::entry> *_entries, bool *_truncated)
    : RGWSimpleCoroutine(_sync_env->cct), sync_env(_sync_env), mdlog(mdlog),
      shard_id(_shard_id), pmarker(_marker), max_entries(_max_entries),
      entries(_entries), truncated(_truncated) {}

  // 析构时释放所持请求引用，未触发的完成通知也会被撤下。
  ~RGWReadMDLogEntriesCR() override {
    if (req) {
      req->finish();
    }
  }

  // 为本次列举安装完成通知并入队。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 先复制起点，工作线程不直接修改调用方游标。
    marker = *pmarker;
    // 通知器将异步完成事件送回当前协程栈。
    req = new RGWAsyncReadMDLogEntries(dpp, this, stack->create_completion_notifier(),
                                       sync_env->store, mdlog, shard_id, marker,
                                       max_entries);
    // 正常时排队等待工作线程，处理器正在关闭时会立即以取消状态通知。
    sync_env->async_rados->queue(req);
    return 0;
  }

  // 收回分页数据，调用方仍须检查最终状态。
  int request_complete() override {
    // 移交游标和记录，避免复制整页负载。
    *pmarker = std::move(req->marker);
    *entries = std::move(req->entries);
    *truncated = req->truncated;
    // 返回工作线程的实际读取结果。
    return req->get_ret_status();
  }
};


// 查询主区单个日志分片的最大位置和更新时间。
class RGWReadRemoteMDLogShardInfoCR : public RGWCoroutine {
  // 借用区域服务及请求管理器。
  RGWMetaSyncEnv *env;
  // 跨挂起点保留本次远端读取操作。
  RGWRESTReadResource *http_op;

  // 指定要查询的历史周期。
  const std::string& period;
  // 主区日志的分片编号。
  int shard_id;
  // 响应直接写入外部提供的分片信息。
  RGWMetadataLogInfo *shard_info;

  // 已进入的尝试序号从零起算。
  int tries{0};
  // 保存接收响应的结果供下一次恢复判断。
  int op_ret{0};

public:
  // 固定查询范围并借用输出对象。
  RGWReadRemoteMDLogShardInfoCR(RGWMetaSyncEnv *env, const std::string& period,
                                int _shard_id, RGWMetadataLogInfo *_shard_info)
    : RGWCoroutine(env->store->ctx()), env(env), http_op(NULL),
      period(period), shard_id(_shard_id), shard_info(_shard_info) {}

  // 对已发送请求的内部错误进行有限次重试。
  int operate(const DoutPrefixProvider *dpp) override {
    auto store = env->store;
    // 从区域服务取得主区连接。
    RGWRESTConn *conn = store->svc()->zone->get_master_conn();
    reenter(this) {
      static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
      // 包括首次请求在内最多尝试二十次。
      for (tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
        ldpp_dout(dpp, 20) << "read remote metadata log shard info. shard_is=" << shard_id << " retries=" << tries << dendl;

        yield {
          char buf[16];
          snprintf(buf, sizeof(buf), "%d", shard_id);
          // 同时指定周期、分片和信息标志，只取日志头。
          rgw_http_param_pair pairs[] = { { "type" , "metadata" },
                                          { "id", buf },
                                          { "period", period.c_str() },
                                          { "info" , NULL },
                                          { NULL, NULL } };

          string p = "/admin/log/";

          // 每次尝试都新建读取操作。
          http_op = new RGWRESTReadResource(conn, p, pairs, NULL,
                                            env->http_manager);

          // 发送前注册本轮完成事件。
          init_new_io(http_op);

          // 提交异步读取，等待与解码在恢复后进行。
          int ret = http_op->aio_read(dpp);
          // 发送失败尚无响应可等，释放操作并直接退出。
          if (ret < 0) {
            ldpp_dout(env->dpp, 0) << "ERROR: failed to read from " << p << dendl;
            log_error() << "failed to send http operation: " << http_op->to_str() << " ret=" << ret << std::endl;
            http_op->put();
            return set_cr_error(ret);
          }

          // 让出协程栈直到收到完成通知。
          return io_block(0);
        }
        yield {
          // 取回响应并解码后释放本轮操作引用。
          op_ret = http_op->wait(dpp, shard_info, null_yield);
          http_op->put();
        }

        // 仅接收阶段的特定内部错误可重新发起请求。
        if (op_ret < 0) {
          // 最后一次失败必须返回，不能再重试。
          if (op_ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
            ldpp_dout(dpp, 20) << "failed to read remote metadata log shard info. retry. shard_id=" << shard_id << dendl;
            continue;
          } else {
            return set_cr_error(op_ret);
          }
        }
        // 分片信息已写入输出地址才报告成功。
        return set_cr_done();
      }
    }
    return 0;
  }
};

// 为日志裁剪等调用方创建单片信息查询，调度权交给调用方。
RGWCoroutine* create_read_remote_mdlog_shard_info_cr(RGWMetaSyncEnv *env,
                                                     const std::string& period,
                                                     int shard_id,
                                                     RGWMetadataLogInfo* info)
{
  return new RGWReadRemoteMDLogShardInfoCR(env, period, shard_id, info);
}

// 按周期和游标向主区读取一页日志。
class RGWListRemoteMDLogShardCR : public RGWSimpleCoroutine {
  // 将内部错误的尝试上限交给简单协程基类。
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;

  // 提供远端连接和完成事件管理器。
  RGWMetaSyncEnv *sync_env;
  // 每次尝试单独持有一个读取操作。
  RGWRESTReadResource *http_op;

  // 周期引用须覆盖请求及重试过程。
  const std::string& period;
  // 只列举这一分片的日志。
  int shard_id;
  // 持有起始游标副本，重试仍从同一处读取。
  string marker;
  // 请求中每页的条数上限。
  uint32_t max_entries;
  // 接收解码后的条目与分页信息。
  rgw_mdlog_shard_data *result;

public:
  // 设置基类的重试预算并固定本页范围。
  RGWListRemoteMDLogShardCR(RGWMetaSyncEnv *env, const std::string& period,
                            int _shard_id, const string& _marker, uint32_t _max_entries,
                            rgw_mdlog_shard_data *_result)
    : RGWSimpleCoroutine(env->store->ctx(), NUM_ENPOINT_IOERROR_RETRIES), sync_env(env), http_op(NULL),
      period(period), shard_id(_shard_id), marker(_marker), max_entries(_max_entries), result(_result) {}

  // 构造本页查询参数并提交到共享请求管理器。
  int send_request(const DoutPrefixProvider *dpp) override {
    RGWRESTConn *conn = sync_env->conn;

    char buf[32];
    // 将分片和条数转为查询参数所需的十进制文本。
    snprintf(buf, sizeof(buf), "%d", shard_id);

    char max_entries_buf[32];
    snprintf(max_entries_buf, sizeof(max_entries_buf), "%d", (int)max_entries);

    // 首次列举没有续读位置，使用空参数名。
    const char *marker_key = (marker.empty() ? "" : "marker");

    // 周期与分片共同限定日志来源。
    rgw_http_param_pair pairs[] = { { "type", "metadata" },
      { "id", buf },
      { "period", period.c_str() },
      { "max-entries", max_entries_buf },
      { marker_key, marker.c_str() },
      { NULL, NULL } };

    string p = "/admin/log/";

    // 请求对象保留到接收响应或发送失败。
    http_op = new RGWRESTReadResource(conn, p, pairs, NULL, sync_env->http_manager);
    // 先关联协程的完成事件再发送。
    init_new_io(http_op);

    int ret = http_op->aio_read(dpp);
    // 提交失败时立即释放引用并向基类返回错误。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to read from " << p << dendl;
      log_error() << "failed to send http operation: " << http_op->to_str() << " ret=" << ret << std::endl;
      http_op->put();
      return ret;
    }

    return 0;
  }

  // 接收本页并把缺失分片按无记录处理。
  int request_complete() override {
    // 取得结果后即可释放本次请求。
    int ret = http_op->wait(sync_env->dpp, result, null_yield);
    http_op->put();
    // 其他失败交回基类判断是否还可重试。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(sync_env->dpp, 5) << "ERROR: failed to list remote mdlog shard, ret=" << ret << dendl;
      return ret;
    }
    return 0;
  }
};

// 为裁剪调用方提供按位置和条数查询日志的协程。
RGWCoroutine* create_list_remote_mdlog_shard_cr(RGWMetaSyncEnv *env,
                                                const std::string& period,
                                                int shard_id,
                                                const std::string& marker,
                                                uint32_t max_entries,
                                                rgw_mdlog_shard_data *result)
{
  return new RGWListRemoteMDLogShardCR(env, period, shard_id, marker,
                                       max_entries, result);
}

// 每次派发下一个连续编号的日志头查询。
bool RGWReadRemoteMDLogInfoCR::spawn_next() {
  // 编号到达总数后转入回收阶段。
  if (shard_id >= num_shards) {
    return false;
  }
  // 子栈独立运行，结果槽位在派发前就已建立。
  spawn(new RGWReadRemoteMDLogShardInfoCR(sync_env, period, shard_id, &(*mdlog_info)[shard_id]), false);
  // 只在派发后递增，防止重复查询。
  shard_id++;
  return true;
}

// 每个指定分片只派发一次分页读取。
bool RGWListRemoteMDLogCR::spawn_next() {
  // 输入映射耗尽时停止创建子栈。
  if (iter == shards.end()) {
    return false;
  }

  // 将同一分片的输入游标与输出槽位配对。
  spawn(new RGWListRemoteMDLogShardCR(sync_env, period, iter->first, iter->second, max_entries_per_shard, &(*result)[iter->first]), false);
  // 前移迭代器，已发请求可并行完成。
  ++iter;
  return true;
}

// 在全局状态对象上持租约，建立全量扫描和增量重放的衔接位置。
class RGWInitSyncStatusCoroutine : public RGWCoroutine {
  // 借用本区存储和主区查询服务。
  RGWMetaSyncEnv *sync_env;

  // 保存初始状态副本，阶段变化在本协程内完成。
  rgw_meta_sync_info status;
  // 按分片号预留远端日志头，供并发查询分别写入。
  vector<RGWMetadataLogInfo> shards_info;
  // 持有持续续租任务，便于检查锁和请求退出。
  boost::intrusive_ptr<RGWContinuousLeaseCR> lease_cr;
  // 单独记住续租栈，回收查询时需排除它。
  boost::intrusive_ptr<RGWCoroutinesStack> lease_stack;
public:
  // 按初始状态中的分片数一次分配输出空间。
  RGWInitSyncStatusCoroutine(RGWMetaSyncEnv *_sync_env,
                             const rgw_meta_sync_info &status)
    : RGWCoroutine(_sync_env->store->ctx()), sync_env(_sync_env),
      status(status), shards_info(status.num_shards),
      lease_cr(nullptr), lease_stack(nullptr) {}

  // 初始化中途退出时通知仍存在的租约任务中止。
  ~RGWInitSyncStatusCoroutine() override {
    // 尚未创建租约时无需清理。
    if (lease_cr) {
      lease_cr->abort();
    }
  }

  // 依次保存初始阶段、各片增量起点和建表阶段。
  int operate(const DoutPrefixProvider *dpp) override {
    int ret;
    reenter(this) {
      yield {
        set_status("acquiring sync lock");
	// 租期以秒计，续租由独立子栈执行。
	uint32_t lock_duration = cct->_conf->rgw_sync_lease_period;
        string lock_name = "sync_lock";
	rgw::sal::RadosStore* store = sync_env->store;
        // 锁定全局进度对象，防止其他网关同时初始化或建表。
        lease_cr.reset(new RGWContinuousLeaseCR(sync_env->async_rados, store,
                                                rgw_raw_obj(store->svc()->zone->get_zone_params().log_pool, sync_env->status_oid()),
                                                lock_name, lock_duration, this, nullptr));
        // 异步启动续租并保存栈引用，父协程继续检查锁状态。
        lease_stack.reset(spawn(lease_cr.get(), false));
      }
      // 每次被唤醒都重新确认是否已取得租约。
      while (!lease_cr->is_locked()) {
        // 未持锁而子任务已结束时，返回真实的加锁结果。
        if (lease_cr->is_done()) {
          ldpp_dout(dpp, 5) << "failed to take lease" << dendl;
          set_status("lease lock failed, early abort");
          return set_cr_error(lease_cr->get_ret_status());
        }
        // 等租约任务唤醒，避免空转。
        set_sleeping(true);
        yield;
      }
      yield {
        set_status("writing sync status");
	rgw::sal::RadosStore* store = sync_env->store;
        // 先写全局初始信息，此时各分片的增量起点尚未建立。
        call(new RGWSimpleRadosWriteCR<rgw_meta_sync_info>(dpp, store,
                                                           rgw_raw_obj(store->svc()->zone->get_zone_params().log_pool, sync_env->status_oid()),
                                                           status));
      }

      // 初始写失败时不能继续采集远端位置。
      if (retcode < 0) {
        set_status("failed to write sync status");
        ldpp_dout(dpp, 0) << "ERROR: failed to write sync status, retcode=" << retcode << dendl;
        // 请求续租任务退出后上报失败。
        yield lease_cr->go_down();
        return set_cr_error(retcode);
      }
      /* fetch current position in logs */
      set_status("fetching remote log position");
      yield {
        // 每个分片独立读取当前日志尾部，取样时刻可能不同。
        for (int i = 0; i < (int)status.num_shards; i++) {
          // 使用初始状态指定的周期，结果写入对应数组元素。
          spawn(new RGWReadRemoteMDLogShardInfoCR(sync_env, status.period, i,
                                                  &shards_info[i]), false);
	}
      }

      // 等待读取栈结束但保留续租栈，此处没有逐片检查查询结果。
      drain_all_but_stack(lease_stack.get()); /* the lease cr still needs to run */

      yield {
        set_status("updating sync status");
        // 按分片分别组装全量阶段的初始游标。
        for (int i = 0; i < (int)status.num_shards; i++) {
	  rgw_meta_sync_marker marker;
          RGWMetadataLogInfo& info = shards_info[i];
	  // 将远端日志尾部留给增量阶段，全量阶段另用索引键遍历。
	  marker.next_step_marker = info.marker;
	  // 保留取样时该分片的最后更新时间。
	  marker.timestamp = info.last_update;
	  rgw::sal::RadosStore* store = sync_env->store;
          // 分片状态分别写入各自对象，与全局状态分次更新。
          spawn(new RGWSimpleRadosWriteCR<rgw_meta_sync_marker>(dpp,
                                                                store,
                                                                rgw_raw_obj(store->svc()->zone->get_zone_params().log_pool, sync_env->shard_obj_name(i)),
                                                                marker), true);
        }
      }
      yield {
        set_status("changing sync state: build full sync maps");
	// 准备将下次入口切换到构建全量索引。
	status.state = rgw_meta_sync_info::StateBuildingFullSyncMaps;
	rgw::sal::RadosStore* store = sync_env->store;
        // 单独写回阶段，本段未显式判断该次调用的返回码。
        call(new RGWSimpleRadosWriteCR<rgw_meta_sync_info>(dpp, store,
                                                           rgw_raw_obj(store->svc()->zone->get_zone_params().log_pool, sync_env->status_oid()),
                                                           status));
      }
      set_status("drop lock lease");
      // 请求停止续租并唤醒任务，实际解锁仍由租约协程执行。
      yield lease_cr->go_down();
      // 返回真表示还要继续收集，循环体只检查这些轮次的错误。
      while (collect(&ret, NULL)) {
	if (ret < 0) {
	  return set_cr_error(ret);
	}
        yield;
      }
      // 等剩余子栈结束后完成初始化。
      drain_all();
      return set_cr_done();
    }
    return 0;
  }
};

// 限流读取本区各分片已保存的同步位置。
class RGWReadSyncStatusMarkersCR : public RGWShardCollectCR {
  // 每批最多有十六个未回收的读取任务。
  static constexpr int MAX_CONCURRENT_SHARDS = 16;

  // 借用日志池和对象命名服务。
  RGWMetaSyncEnv *env;
  // 范围来自已读取的全局同步信息。
  const int num_shards;
  // 从零开始分配读取任务。
  int shard_id{0};
  // 调用方持有输出映射，键为分片编号。
  map<uint32_t, rgw_meta_sync_marker>& markers;

  // 分片对象缺失可保留默认游标。
  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    // 其他错误原样交给汇总器。
    if (r < 0) {
      ldout(cct, 4) << "failed to read metadata sync markers: "
          << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 将读取上限和结果映射绑定到本轮任务。
  RGWReadSyncStatusMarkersCR(RGWMetaSyncEnv *env, int num_shards,
                             map<uint32_t, rgw_meta_sync_marker>& markers)
    : RGWShardCollectCR(env->cct, MAX_CONCURRENT_SHARDS),
      env(env), num_shards(num_shards), markers(markers)
  {}
  // 一次只创建一个分片读取子栈。
  bool spawn_next() override;
};

// 为当前分片在输出映射中预留位置并发起读取。
bool RGWReadSyncStatusMarkersCR::spawn_next()
{
  // 所有分片已派发后由基类等待尾批完成。
  if (shard_id >= num_shards) {
    return false;
  }
  using CR = RGWSimpleRadosReadCR<rgw_meta_sync_marker>;
  // 使用本区日志池中的分片状态对象。
  rgw_raw_obj obj{env->store->svc()->zone->get_zone_params().log_pool,
                  env->shard_obj_name(shard_id)};
  // 按分片号传入独立输出地址，允许乱序返回。
  spawn(new CR(env->dpp, env->store, obj, &markers[shard_id]), false);
  // 递增后指向下一个尚未派发的分片。
  shard_id++;
  return true;
}

// 先恢复全局阶段，再按记录的规模恢复各分片位置。
class RGWReadSyncStatusCoroutine : public RGWCoroutine {
  // 提供本地日志池和协程上下文。
  RGWMetaSyncEnv *sync_env;
  // 两次读取共同填充调用方提供的状态。
  rgw_meta_sync_status *sync_status;

public:
  // 输出地址在整个读取过程中必须有效。
  RGWReadSyncStatusCoroutine(RGWMetaSyncEnv *_sync_env,
                             rgw_meta_sync_status *_status)
    : RGWCoroutine(_sync_env->cct), sync_env(_sync_env), sync_status(_status)
  {}
  // 全局信息读取失败时不派发分片请求。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 从本地状态对象恢复可供同步循环使用的进度。
int RGWReadSyncStatusCoroutine::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // read sync info
    using ReadInfoCR = RGWSimpleRadosReadCR<rgw_meta_sync_info>;
    yield {
      // 全局对象缺失需告知上层，以便选择初始化路径。
      bool empty_on_enoent = false; // fail on ENOENT
      // 根据本区配置定位全局对象。
      rgw_raw_obj obj{sync_env->store->svc()->zone->get_zone_params().log_pool,
                      sync_env->status_oid()};
      // 先读取阶段、周期和分片总数。
      call(new ReadInfoCR(dpp, sync_env->store, obj,
                          &sync_status->sync_info, empty_on_enoent));
    }
    // 读取失败时没有可靠的分片范围。
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "failed to read sync status info with "
          << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }
    // read shard markers
    using ReadMarkersCR = RGWReadSyncStatusMarkersCR;
    // 等待受并发限制的整组分片读取。
    yield call(new ReadMarkersCR(sync_env, sync_status->sync_info.num_shards,
                                 sync_status->sync_markers));
    // 任一未被忽略的分片错误都会使本轮恢复失败。
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "failed to read sync status markers with "
          << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }
    return set_cr_done();
  }
  return 0;
}

// 绕过主区身份判断，直接检查本地曾保存的同步状态。
int rgw_read_local_meta_sync_status(const DoutPrefixProvider *dpp,
                                    rgw::sal::RadosStore* store,
                                    rgw_meta_sync_status *sync_status)
{
  // 单独创建调度器，使读取不依赖正在运行的同步线程。
  RGWCoroutinesManager crs(store->ctx(), store->getRados()->get_cr_registry());
  // 请求管理器与该调度器共用完成队列。
  RGWHTTPManager http_manager(store->ctx(), crs.get_completion_mgr());
  int ret = http_manager.start();
  // 启动失败就不提交状态读取。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }
  RGWMetaSyncEnv env;
  // 本地读取无需主区连接和同步错误日志器。
  env.init(dpp, store->ctx(), store, nullptr /* conn */,
           store->svc()->async_processor, &http_manager,
           nullptr, store->getRados()->get_sync_tracer());
  // 运行到两级状态读取返回，栈上的环境在此期间有效。
  ret = crs.run(dpp, new RGWReadSyncStatusCoroutine(&env, sync_status));
  // 无论读取成败都先停止请求管理器。
  http_manager.stop();
  return ret;
}

// 持全局租约枚举主区元数据键，按分片生成全量同步索引。
class RGWFetchAllMetaCR : public RGWCoroutine {
  // 共享远端连接和本地索引写入服务。
  RGWMetaSyncEnv *sync_env;

  // 决定需要创建多少个索引消费者。
  int num_shards;


  // 保存最近一次分页读取或分片定位的结果。
  int ret_status;

  // 主区实际提供的元数据类别。
  list<string> sections;
  // 跨分页请求保留当前类别。
  list<string>::iterator sections_iter;

  // 单一类别的一页键列表及续读信息。
  struct meta_list_result {
    // 本页只列名称，内容在分片同步时另取。
    list<string> keys;
    // 下一次列举随请求传回的位置。
    string marker;
    // 主区返回的条数，与索引累计数分开。
    uint64_t count{0};
    // 为真时继续读取当前类别。
    bool truncated{false};

    // 解码本页的键和分页控制字段。
    void decode_json(JSONObj *obj) {
      JSONDecoder::decode_json("keys", keys, obj);
      JSONDecoder::decode_json("marker", marker, obj);
      JSONDecoder::decode_json("count", count, obj);
      JSONDecoder::decode_json("truncated", truncated, obj);
    }
  } result;
  // 指向本页尚待分配到索引的键。
  list<string>::iterator iter;

  // 独占索引管理器，每片由独立子栈消费。
  std::unique_ptr<RGWShardedOmapCRManager> entries_index;

  // 在构建索引期间维持全局同步租约。
  boost::intrusive_ptr<RGWContinuousLeaseCR> lease_cr;
  // 用栈地址将续租与普通写入任务区分。
  boost::intrusive_ptr<RGWCoroutinesStack> lease_stack;
  // 一旦发现租约丢失就保留到最终错误判断。
  bool lost_lock;
  // 标记索引消费者收尾时报告的失败。
  bool failed;

  // 当前分页实际使用的是结果对象内的游标。
  string marker;

  // 直接更新外层持有的各片全量条目数。
  map<uint32_t, rgw_meta_sync_marker>& markers;

  RGWSyncTraceNodeRef tn;

public:
  // 绑定分片布局和状态映射，初始尚未取得租约。
  RGWFetchAllMetaCR(RGWMetaSyncEnv *_sync_env, int _num_shards,
                    map<uint32_t, rgw_meta_sync_marker>& _markers,
                    RGWSyncTraceNodeRef& _tn_parent) : RGWCoroutine(_sync_env->cct), sync_env(_sync_env),
						      num_shards(_num_shards),
						      ret_status(0), lease_cr(nullptr), lease_stack(nullptr),
                                                      lost_lock(false), failed(false), markers(_markers) {
    tn = sync_env->sync_tracer->add_node(_tn_parent, "fetch_all_meta");
  }

  // 索引管理器与租约引用由成员析构回收。
  ~RGWFetchAllMetaCR() override {
  }

  // 从未安排的类别中挑出指定名称，已有类别最多追加一次。
  void append_section_from_set(set<string>& all_sections, const string& name) {
    set<string>::iterator iter = all_sections.find(name);
    // 主区不提供该类别时直接跳过。
    if (iter != all_sections.end()) {
      sections.emplace_back(std::move(*iter));
      // 从候选集合移除，避免尾部再次追加。
      all_sections.erase(iter);
    }
  }
  /*
   * meta sync should go in the following order: user, bucket.instance, bucket
   * then whatever other sections exist (if any)
   */
  // 重排远端枚举顺序，分片写入仍可并行。
  void rearrange_sections() {
    set<string> all_sections;
    // 先用有序集合去重，再重建类别列表。
    std::move(sections.begin(), sections.end(),
              std::inserter(all_sections, all_sections.end()));
    sections.clear();

    // 优先枚举用户、桶实例和桶，随后处理角色与主题。
    append_section_from_set(all_sections, "user");
    append_section_from_set(all_sections, "bucket.instance");
    append_section_from_set(all_sections, "bucket");
    append_section_from_set(all_sections, "roles");
    append_section_from_set(all_sections, "topic");

    // 剩余类别按集合顺序接在指定类别之后。
    std::move(all_sections.begin(), all_sections.end(),
              std::back_inserter(sections));
  }

  // 在主区逐类分页列键，并把分片统计写回本区。
  int operate(const DoutPrefixProvider *dpp) override {
    RGWRESTConn *conn = sync_env->conn;

    reenter(this) {
      yield {
        set_status(string("acquiring lock (") + sync_env->status_oid() + ")");
	// 沿用初始化阶段的租期配置和锁名。
	uint32_t lock_duration = cct->_conf->rgw_sync_lease_period;
        string lock_name = "sync_lock";
        // 在全局状态对象上竞争建表资格。
        lease_cr.reset(new RGWContinuousLeaseCR(sync_env->async_rados,
                                                sync_env->store,
                                                rgw_raw_obj(sync_env->store->svc()->zone->get_zone_params().log_pool, sync_env->status_oid()),
                                                lock_name, lock_duration, this, nullptr));
        // 独立运行续租任务，后续等待索引时仍需它工作。
        lease_stack.reset(spawn(lease_cr.get(), false));
      }
      // 尚未持锁时不能创建分片索引写入任务。
      while (!lease_cr->is_locked()) {
        // 加锁任务已结束则退出，让外层决定是否重试。
        if (lease_cr->is_done()) {
          ldpp_dout(dpp, 5) << "failed to take lease" << dendl;
          set_status("lease lock failed, early abort");
          return set_cr_error(lease_cr->get_ret_status());
        }
        // 暂停到租约任务报告进展后再检查。
        set_sleeping(true);
        yield;
      }
      // 为每个分片启动一个向日志池写入索引的消费者。
      entries_index.reset(new RGWShardedOmapCRManager(sync_env->async_rados, sync_env->store, this, num_shards,
                                                      sync_env->store->svc()->zone->get_zone_params().log_pool,
                                                      mdlog_sync_full_sync_index_prefix));
      yield {
	// 先向主区查询可枚举的元数据类别。
	call(new RGWReadRESTResourceCR<list<string> >(cct, conn, sync_env->http_manager,
				       "/admin/metadata", NULL, &sections));
      }
      // 类别查询失败时也要结束已启动的索引消费者。
      if (get_ret_status() < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to fetch metadata sections" << dendl;
        // 通知各片不再追加键，再停止续租并等待子栈。
        yield entries_index->finish();
        yield lease_cr->go_down();
        drain_all();
	return set_cr_error(get_ret_status());
      }
      // 按优先次序安排主区实际返回的类别。
      rearrange_sections();
      sections_iter = sections.begin();
      // 每个类别至少发起一次列举。
      for (; sections_iter != sections.end(); ++sections_iter) {
        do {
          yield {
#define META_FULL_SYNC_CHUNK_SIZE "1000"
            // 类别放在资源路径中，每页最多请求一千个键。
            string entrypoint = string("/admin/metadata/") + *sections_iter;
            // 复用响应中的游标，换类别处未显式清空它。
            rgw_http_param_pair pairs[] = { { "max-entries", META_FULL_SYNC_CHUNK_SIZE },
              { "marker", result.marker.c_str() },
              { NULL, NULL } };
            // 只清除上一页键集合，避免重复追加。
            result.keys.clear();
            // 等待下一页键和截断标志返回。
            call(new RGWReadRESTResourceCR<meta_list_result >(cct, conn, sync_env->http_manager,
                                                              entrypoint, pairs, &result));
          }
          // 先保存读取结果，以便后续收尾时仍能报告。
          ret_status = get_ret_status();
          // 类别消失可忽略，同时清除协程和本地保存的错误码。
          if (ret_status == -ENOENT) {
            set_retcode(0); /* reset coroutine status so that we don't return it */
            ret_status = 0;
          }
          // 其余读取错误要终止本次建表。
          if (ret_status < 0) {
            tn->log(0, SSTR("ERROR: failed to fetch metadata section: " << *sections_iter));
            // 先结束索引输入，再请求解锁并等待所有子栈。
            yield entries_index->finish();
            yield lease_cr->go_down();
            drain_all();
            return set_cr_error(ret_status);
          }
          iter = result.keys.begin();
          // 遍历本页键，将每个完整名称交给对应分片。
          for (; iter != result.keys.end(); ++iter) {
            // 丢失租约时记下失败并跳出当前页的键循环。
            if (!lease_cr->is_locked()) {
              lost_lock = true;
              tn->log(1, "lease is lost, abort");
              break;
            }
            // 主动让出执行机会，让已入队的键得到消费。
            yield; // allow entries_index consumer to make progress

            tn->log(20, SSTR("list metadata: section=" << *sections_iter << " key=" << *iter));
            // 全量索引保存类别和名称拼接的完整键。
            string s = *sections_iter + ":" + *iter;
            int shard_id;
	    rgw::sal::RadosStore* store = sync_env->store;
            // 使用元数据管理器的分片规则，与日志路由保持一致。
            int ret = store->ctl()->meta.mgr->get_shard_id(*sections_iter, *iter, &shard_id);
            // 无法定位时保存错误并停止处理本页剩余键。
            if (ret < 0) {
              tn->log(0, SSTR("ERROR: could not determine shard id for " << *sections_iter << ":" << *iter));
              ret_status = ret;
              break;
            }
            // 追加失败只跳出内层循环，最终还会检查管理器收尾结果。
            if (!entries_index->append(s, shard_id)) {
              break;
            }
          }
        // 是否继续列举本类由响应的截断标志决定。
        } while (result.truncated);
      }
      yield {
        // 通知全部分片结束追加，汇总此时可见的消费者错误。
        if (!entries_index->finish()) {
          failed = true;
        }
      }
      // 仅在索引收尾未报错时派发分片统计写入。
      if (!failed) {
        // 逐片更新总量，保留初始化时采集的增量起点。
        for (map<uint32_t, rgw_meta_sync_marker>::iterator iter = markers.begin(); iter != markers.end(); ++iter) {
          int shard_id = (int)iter->first;
          rgw_meta_sync_marker& marker = iter->second;
          // 取该分片索引累计条数，供全量进度比较。
          marker.total_entries = entries_index->get_total_entries(shard_id);
          // 将更新后的完整游标写回该分片状态对象。
          spawn(new RGWSimpleRadosWriteCR<rgw_meta_sync_marker>(dpp, sync_env->store,
                                                                rgw_raw_obj(sync_env->store->svc()->zone->get_zone_params().log_pool, sync_env->shard_obj_name(shard_id)),
                                                                marker), true);
        }
      }

      // 等待索引和状态任务结束，暂不回收持续续租的栈。
      drain_all_but_stack(lease_stack.get()); /* the lease cr still needs to run */

      // 结束临界区，请求租约协程解锁。
      yield lease_cr->go_down();

      int ret;
      // 只在收集器要求继续时进入循环检查返回值。
      while (collect(&ret, NULL)) {
	if (ret < 0) {
	  return set_cr_error(ret);
	}
        yield;
      }
      // 等剩余栈结束后按固定优先级报告错误。
      drain_all();
      // 索引收尾失败统一报输入输出错误。
      if (failed) {
        yield return set_cr_error(-EIO);
      }
      // 丢锁按忙返回，允许外层重新竞争。
      if (lost_lock) {
        yield return set_cr_error(-EBUSY);
      }

      // 最后检查仍保留的分页或分片定位错误。
      if (ret_status < 0) {
        yield return set_cr_error(ret_status);
      }

      yield return set_cr_done();
    }
    return 0;
  }
};

// 生成与建表消费者一致的分片索引对象名。
static string full_sync_index_shard_oid(int shard_id)
{
  return fmt::format("{}.{}", mdlog_sync_full_sync_index_prefix, shard_id);
}

// 按完整键从主区读取当前内容，日志本身只提供变更线索。
class RGWReadRemoteMetadataCR : public RGWCoroutine {
  // 借用主区连接和请求调度器。
  RGWMetaSyncEnv *sync_env;

  // 挂起期间保留当前请求，接收后释放。
  RGWRESTReadResource *http_op;

  // 类别决定远端资源路径。
  string section;
  // 原始名称分别用于查询参数和编码后的路径。
  string key;

  // 调用方提供接收元数据正文的缓冲区。
  bufferlist *pbl;

  RGWSyncTraceNodeRef tn;

  // 跨挂起点保留本次读取的尝试序号。
  int tries{0};
  // 接收结果决定重发还是交给单条同步协程。
  int op_ret{0};

public:
  // 复制类别和名称，借用输出缓冲区。
  RGWReadRemoteMetadataCR(RGWMetaSyncEnv *_sync_env,
                                                      const string& _section, const string& _key, bufferlist *_pbl,
                                                      const RGWSyncTraceNodeRef& _tn_parent) : RGWCoroutine(_sync_env->cct), sync_env(_sync_env),
                                                      http_op(NULL),
                                                      section(_section),
                                                      key(_key),
                                                      pbl(_pbl) {
    tn = sync_env->sync_tracer->add_node(_tn_parent, "read_remote_meta",
                                         section + ":" + key);
  }

  // 向主区请求此键现值，保留缺失错误供上层判断删除。
  int operate(const DoutPrefixProvider *dpp) override {
    RGWRESTConn *conn = sync_env->conn;
    reenter(this) {
      static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
      // 同一键的读取最多尝试二十次。
      for (tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
        ldpp_dout(dpp, 20) << "read remote metadata.  retries=" << tries << dendl;

        yield {
          string key_encode;
          // 路径中的特殊字符需编码，参数仍传原始键。
          url_encode(key, key_encode);
          rgw_http_param_pair pairs[] = { { "key" , key.c_str()},
                                          { NULL, NULL } };

          // 将类别和已编码的名称组合为资源路径。
          string p = string("/admin/metadata/") + section + "/" + key_encode;

          // 每次重试重新构造远端读取对象。
          http_op = new RGWRESTReadResource(conn, p, pairs, NULL, sync_env->http_manager);

          // 将请求完成事件绑定到当前协程。
          init_new_io(http_op);

          // 发起读取后等待异步完成。
          int ret = http_op->aio_read(dpp);
          // 发送失败直接释放请求并返回，不进入接收重试。
          if (ret < 0) {
            ldpp_dout(dpp, 0) << "ERROR: failed to fetch mdlog data" << dendl;
            log_error() << "failed to send http operation: " << http_op->to_str() << " ret=" << ret << std::endl;
            http_op->put();
            return set_cr_error(ret);
          }

          // 阻塞当前栈，其他分片仍可推进。
          return io_block(0);
        }
        yield {
          // 取出正文后释放请求引用，正文留给父协程。
          op_ret = http_op->wait(dpp, pbl, null_yield);
          http_op->put();
        }

        // 读取失败时只对特定内部错误重新发起请求。
        if (op_ret < 0) {
          // 尚有尝试次数才继续，否则保留最终错误。
          if (op_ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
            ldpp_dout(dpp, 20) << "failed to read remote metadata. retry. section=" << section << " key=" << key << dendl;
            continue;
          } else {
            return set_cr_error(op_ret);
          }
        }
        // 正文已经可供本地写入使用。
        return set_cr_done();
      }
    }
    return 0;
  }
};

// 在异步工作线程把远端正文应用到本地元数据管理器。
class RGWAsyncMetaStoreEntry : public RGWAsyncRadosRequest {
  // 借用本区存储入口。
  rgw::sal::RadosStore* store;
  // 完整键包含类别前缀。
  string raw_key;
  // 请求保留正文缓冲区的引用副本。
  bufferlist bl;
  // 保存创建时传入的日志上下文。
  const DoutPrefixProvider *dpp;
protected:
  // 在工作线程执行同步写入并归一化成功状态。
  int _send_request(const DoutPrefixProvider *dpp) override {
    // 指定始终应用模式并标记来自远端区，具体写入交给类别处理器。
    int ret = store->ctl()->meta.mgr->put(raw_key, bl, null_yield, dpp, RGWMDLogSyncType::APPLY_ALWAYS, true);
    // 负值交回单条同步协程判断是否重试。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: can't store key: " << raw_key << " ret=" << ret << dendl;
      return ret;
    }
    return 0;
  }
public:
  // 将请求与调用协程及完成通知绑定。
  RGWAsyncMetaStoreEntry(RGWCoroutine *caller, RGWAioCompletionNotifier *cn, rgw::sal::RadosStore* _store,
                       const string& _raw_key,
                       bufferlist& _bl,
                       const DoutPrefixProvider *dpp) : RGWAsyncRadosRequest(caller, cn), store(_store),
                                          raw_key(_raw_key), bl(_bl), dpp(dpp) {}
};


// 将本地元数据写入移交工作队列并等待结果。
class RGWMetaStoreEntryCR : public RGWSimpleCoroutine {
  // 提供异步队列和本区存储。
  RGWMetaSyncEnv *sync_env;
  // 持有本轮写入的完整元数据键。
  string raw_key;
  // 保存远端返回的内容直到请求创建。
  bufferlist bl;

  // 保留请求以读取异步结果并在析构时释放。
  RGWAsyncMetaStoreEntry *req;

public:
  // 在提交前保存键和缓冲区，初始没有在途请求。
  RGWMetaStoreEntryCR(RGWMetaSyncEnv *_sync_env,
                       const string& _raw_key,
                       bufferlist& _bl) : RGWSimpleCoroutine(_sync_env->cct), sync_env(_sync_env),
                                          raw_key(_raw_key), bl(_bl), req(NULL) {
  }

  // 若已创建请求则撤下尚未触发的通知并释放自身引用。
  ~RGWMetaStoreEntryCR() override {
    if (req) {
      req->finish();
    }
  }

  // 发送阶段只负责排队，不能据此推进游标。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 创建与当前栈关联的写入完成通知。
    req = new RGWAsyncMetaStoreEntry(this, stack->create_completion_notifier(),
			           sync_env->store, raw_key, bl, dpp);
    // 由工作线程执行写入，队列关闭时也会收到取消通知。
    sync_env->async_rados->queue(req);
    return 0;
  }

  // 恢复后向父协程返回元数据管理器的处理结果。
  int request_complete() override {
    return req->get_ret_status();
  }
};

// 对主区已不存在的键执行本地删除。
class RGWAsyncMetaRemoveEntry : public RGWAsyncRadosRequest {
  // 删除通过本区的元数据管理器路由。
  rgw::sal::RadosStore* store;
  // 请求独立保存带类别的完整键。
  string raw_key;
  // 保留构造时的日志上下文。
  const DoutPrefixProvider *dpp;
protected:
  // 在工作线程删除对应条目。
  int _send_request(const DoutPrefixProvider *dpp) override {
    // 由元数据类别处理器执行实际删除。
    int ret = store->ctl()->meta.mgr->remove(raw_key, null_yield, dpp);
    // 包括本地缺失在内的负值先原样返回。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: can't remove key: " << raw_key << " ret=" << ret << dendl;
      return ret;
    }
    return 0;
  }
public:
  // 复制键并绑定异步完成通知。
  RGWAsyncMetaRemoveEntry(RGWCoroutine *caller, RGWAioCompletionNotifier *cn, rgw::sal::RadosStore* _store,
                       const string& _raw_key, const DoutPrefixProvider *dpp) : RGWAsyncRadosRequest(caller, cn), store(_store),
                                          raw_key(_raw_key), dpp(dpp) {}
};


// 将远端缺失转换为本地幂等删除。
class RGWMetaRemoveEntryCR : public RGWSimpleCoroutine {
  // 共享本地异步处理队列。
  RGWMetaSyncEnv *sync_env;
  // 复制待删除的完整键。
  string raw_key;

  // 持有删除请求直到收尾。
  RGWAsyncMetaRemoveEntry *req;

public:
  // 构造时尚未提交删除操作。
  RGWMetaRemoveEntryCR(RGWMetaSyncEnv *_sync_env,
                       const string& _raw_key) : RGWSimpleCoroutine(_sync_env->cct), sync_env(_sync_env),
                                          raw_key(_raw_key), req(NULL) {
  }

  // 已排队时释放请求引用，并撤销仍未触发的通知。
  ~RGWMetaRemoveEntryCR() override {
    if (req) {
      req->finish();
    }
  }

  // 创建删除请求，完成事件唤醒本协程栈。
  int send_request(const DoutPrefixProvider *dpp) override {
    req = new RGWAsyncMetaRemoveEntry(this, stack->create_completion_notifier(),
			           sync_env->store, raw_key, dpp);
    // 提交后由基类等待通知，队列关闭时请求会以取消状态完成。
    sync_env->async_rados->queue(req);
    return 0;
  }

  // 删除完成时将目标已不存在也视为成功。
  int request_complete() override {
    // 先检查实际删除结果。
    int r = req->get_ret_status();
    // 重放删除若遇到本地缺失，目标状态已经满足。
    if (r == -ENOENT) {
      r = 0;
    }
    return r;
  }
};

// 正常情况下每累计十次完成即可尝试推进连续游标。
#define META_SYNC_UPDATE_MARKER_WINDOW 10


// 串行执行游标写入，等待期间只保留最新的待发请求。
int RGWLastCallerWinsCR::operate(const DoutPrefixProvider *dpp) {
  RGWCoroutine *call_cr;
  reenter(this) {
    // 每轮重新读取待发槽，前一次调用期间可能已有新请求。
    while (cr) {
      // 先取走当前请求并腾空槽位，避免新写入覆盖执行中的指针。
      call_cr = cr;
      cr = nullptr;
      // 交给调用栈执行，恢复后才检查此次写入结果。
      yield call(call_cr);
      /* cr might have been modified at this point */
      // 当前写入失败立即退出，不继续调用槽内积压的请求。
      if (retcode < 0) {
        ldpp_dout(dpp, 0) << "ERROR: RGWLastCallerWinsCR() failed: retcode=" << retcode << dendl;
        return set_cr_error(retcode);
      }
    }
    return set_cr_done();
  }
  return 0;
}

// 将通用的连续完成位置转换为元数据分片状态写入。
class RGWMetaSyncShardMarkerTrack : public RGWSyncShardMarkerTrack<string, string> {
  // 借用日志池所属的存储服务。
  RGWMetaSyncEnv *sync_env;

  // 此跟踪器只更新一个分片对象。
  string marker_oid;
  // 保存独立的待写快照，与分片协程的内存进度分开。
  rgw_meta_sync_marker sync_marker;

  RGWSyncTraceNodeRef tn;

public:
  // 以当前分片状态为基础，按完成窗口合并更新。
  RGWMetaSyncShardMarkerTrack(RGWMetaSyncEnv *_sync_env,
                         const string& _marker_oid,
                         const rgw_meta_sync_marker& _marker,
                         RGWSyncTraceNodeRef& _tn) : RGWSyncShardMarkerTrack(META_SYNC_UPDATE_MARKER_WINDOW),
                                                                sync_env(_sync_env),
                                                                marker_oid(_marker_oid),
                                                                sync_marker(_marker),
                                                                tn(_tn){}

  // 构造安全位置对应的写请求，交给顺序控制器安排。
  RGWCoroutine *store_marker(const string& new_marker, uint64_t index_pos, const real_time& timestamp) override {
    // 全量阶段写索引键，增量阶段写日志编号。
    sync_marker.marker = new_marker;
    // 只有全量遍历传入正序号，增量传零时保留原计数。
    if (index_pos > 0) {
      sync_marker.pos = index_pos;
    }

    // 全量阶段传零时间，不覆盖预先采集的日志时间。
    if (!real_clock::is_zero(timestamp)) {
      sync_marker.timestamp = timestamp;
    }

    ldpp_dout(sync_env->dpp, 20) << __func__ << "(): updating marker marker_oid=" << marker_oid << " marker=" << new_marker << " realm_epoch=" << sync_marker.realm_epoch << dendl;
    tn->log(20, SSTR("new marker=" << new_marker));
    rgw::sal::RadosStore* store = sync_env->store;
    // 构造写协程时即编码状态，后续更新不会修改该次写入内容。
    return new RGWSimpleRadosWriteCR<rgw_meta_sync_marker>(sync_env->dpp, store,
                                                           rgw_raw_obj(store->svc()->zone->get_zone_params().log_pool, marker_oid),
                                                           sync_marker);
  }

  // 同一分片的连续快照可用较新的待发写入替代旧的。
  RGWOrderCallCR *allocate_order_control_cr() override {
    return new RGWLastCallerWinsCR(sync_env->cct);
  }
};

// 保存业务键与进度位置，两者只在全量扫描时相同。
RGWMetaSyncSingleEntryCR::RGWMetaSyncSingleEntryCR(RGWMetaSyncEnv *_sync_env,
		           const string& _raw_key, const string& _entry_marker,
                           const RGWMDLogStatus& _op_status,
                           RGWMetaSyncShardMarkerTrack *_marker_tracker, const RGWSyncTraceNodeRef& _tn_parent) : RGWCoroutine(_sync_env->cct),
                                                      sync_env(_sync_env),
						      raw_key(_raw_key), entry_marker(_entry_marker),
                                                      op_status(_op_status),
                                                      pos(0), sync_status(0),
                                                      marker_tracker(_marker_tracker), tries(0) {
  error_injection = (sync_env->cct->_conf->rgw_sync_meta_inject_err_probability > 0);
  tn = sync_env->sync_tracer->add_node(_tn_parent, "entry", raw_key);
}

// 根据操作状态和主区现值决定跳过、写入或删除。
int RGWMetaSyncSingleEntryCR::operate(const DoutPrefixProvider *dpp) {
  reenter(this) {
#define NUM_TRANSIENT_ERROR_RETRIES 10

    if (error_injection &&
        rand() % 10000 < cct->_conf->rgw_sync_meta_inject_err_probability * 10000.0) {
      return set_cr_error(-EIO);
    }

    // 只有完成记录才触发读取，其他状态仍须结束在途跟踪。
    if (op_status != MDLOG_STATUS_COMPLETE) {
      tn->log(20, "skipping pending operation");
      // 释放该位置对后续连续进度的阻挡，必要时等待游标写入。
      yield call(marker_tracker->finish(entry_marker));
      // 即使没有修改元数据，游标写失败也要上报。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    tn->set_flag(RGW_SNS_FLAG_ACTIVE);
    // 读取主区现值有独立的十次尝试预算。
    for (tries = 0; tries < NUM_TRANSIENT_ERROR_RETRIES; tries++) {
      yield {
        // 仅按首个冒号切分类别，名称中可继续包含冒号。
        pos = raw_key.find(':');
        section = raw_key.substr(0, pos);
        key = raw_key.substr(pos + 1);
        tn->log(10, SSTR("fetching remote metadata entry" << (tries == 0 ? "" : " (retry)")));
        // 日志指向的键可能又有变化，向主区读取当前正文。
        call(new RGWReadRemoteMetadataCR(sync_env, section, key, &md_bl, tn));
      }

      // 保存读取结果，后续子调用会覆盖协程返回码。
      sync_status = retcode;

      // 主区已无此键时结束读取，转入本地删除。
      if (sync_status == -ENOENT) {
        break;
      }

      // 其他读取错误在预算内重新获取现值。
      if (sync_status < 0) {
        // 最后一次失败才写入同步错误日志。
        if (tries < NUM_TRANSIENT_ERROR_RETRIES - 1) {
          ldpp_dout(dpp, 20) << *this << ": failed to fetch remote metadata entry: " << section << ":" << key << ", will retry" << dendl;
          continue;
        }

        tn->log(10, SSTR("failed to read remote metadata entry: section=" << section << " key=" << key << " status=" << sync_status));
        log_error() << "failed to read remote metadata entry: section=" << section << " key=" << key << " status=" << sync_status << std::endl;
        // 用来源区和业务键记录正错误码，等待追加协程返回。
        yield call(sync_env->error_logger->log_error_cr(dpp, sync_env->conn->get_remote_id(), section, key, -sync_status,
                                                        string("failed to read remote metadata entry: ") + cpp_strerror(-sync_status)));
        // 即使错误日志追加失败，也向分片返回原始读取错误。
        return set_cr_error(sync_status);
      }

      break;
    }

    // 清除上一阶段的返回值，保留读取结果用于决定本地操作。
    retcode = 0;
    // 本地应用另有十次尝试，重试时复用已读取的正文。
    for (tries = 0; tries < NUM_TRANSIENT_ERROR_RETRIES; tries++) {
      // 主区仍有该键时走写入路径。
      if (sync_status != -ENOENT) {
        if (section == "bucket.instance" &&
            cct->_conf->rgw_inject_delay_sec > 0 &&
            std::string_view(cct->_conf->rgw_inject_delay_pattern) ==
                "delay_meta_sync_bucket_instance_store") {
          yield {
            utime_t dur;
            dur.set_from_double(cct->_conf->rgw_inject_delay_sec);
            tn->log(0, SSTR("injecting a delay of " << dur << "s for bucket.instance metadata store"));
            wait(dur);
          }
        }
        if (section == "bucket" &&
            cct->_conf->rgw_inject_delay_sec > 0 &&
            std::string_view(cct->_conf->rgw_inject_delay_pattern) ==
                "delay_meta_sync_bucket_entrypoint_store") {
          yield {
            utime_t dur;
            dur.set_from_double(cct->_conf->rgw_inject_delay_sec);
            tn->log(0, SSTR("injecting a delay of " << dur << "s for bucket entrypoint metadata store"));
            wait(dur);
          }
        }
        tn->log(10, SSTR("storing local metadata entry: " << section << ":" << key));
        // 等本地元数据管理器处理远端正文。
        yield call(new RGWMetaStoreEntryCR(sync_env, raw_key, md_bl));
      } else {
        tn->log(10, SSTR("removing local metadata entry:" << section << ":" << key));
        // 主区缺失时按完整键删除本地副本。
        yield call(new RGWMetaRemoveEntryCR(sync_env, raw_key));
        // 本地已删除同样满足要求，重复重放无需再试。
        if (retcode == -ENOENT) {
          retcode = 0;
          break;
        }
      }
      // 只有本地操作失败且仍有预算时才继续。
      if ((retcode < 0) && (tries < NUM_TRANSIENT_ERROR_RETRIES - 1)) {
        ldpp_dout(dpp, 20) << *this << ": failed to store metadata entry: " << section << ":" << key << ", got retcode=" << retcode << ", will retry" << dendl;
        continue;
      }
      break;
    }

    // 先保存最终应用结果，失败位置必须留在在途集合中。
    sync_status = retcode;

    // 业务操作成功且有跟踪器时才报告该位置完成。
    if (sync_status == 0 && marker_tracker) {
      /* update marker */
      // 如需写入连续进度则等待写结果，空调用按成功处理。
      yield call(marker_tracker->finish(entry_marker));
      // 写游标失败也会作为本条任务的失败返回。
      sync_status = retcode;
    }
    // 交给分片回收逻辑冻结推进并安排重试。
    if (sync_status < 0) {
      tn->log(10, SSTR("failed, status=" << sync_status));
      return set_cr_error(sync_status);
    }
    tn->log(10, "success");
    return set_cr_done();
  }
  return 0;
}

// 将主区一片日志分批追加到本地同周期日志，供后续重放。
class RGWCloneMetaLogCoroutine : public RGWCoroutine {
  // 提供主区连接及本地异步上下文。
  RGWMetaSyncEnv *sync_env;
  // 借用当前周期的本地日志实例。
  RGWMetadataLog *mdlog;

  // 远端查询使用与本地日志相同的周期。
  const std::string& period;
  // 源和目标使用相同分片号。
  int shard_id;
  // 实际远端起点会由本地日志头覆盖。
  string marker;
  // 本页填满请求上限时再探测一页。
  bool truncated = false;
  // 可选输出，报告克隆端看到的位置，不代表元数据已应用。
  string *new_marker;

  // 每页最多请求一百条日志。
  int max_entries = CLONE_MAX_ENTRIES;

  // 持有尚未释放的远端读取操作。
  RGWRESTReadResource *http_op = nullptr;
  // 本地日志头回调捕获本协程，提前析构时需取消。
  boost::intrusive_ptr<RGWMetadataLogInfoCompletion> completion;

  // 缓存本地分片最大编号和最后时间。
  RGWMetadataLogInfo shard_info;
  // 每轮重新初始化的远端分页结果。
  rgw_mdlog_shard_data data;

  // 记录当前页的请求尝试序号。
  int tries{0};
  // 保存接收错误供外层循环决定是否重发。
  int op_ret{0};

public:
  // 复制起始位置，允许输入与输出指向同一字符串。
  RGWCloneMetaLogCoroutine(RGWMetaSyncEnv *_sync_env, RGWMetadataLog* mdlog,
                           const std::string& period, int _id,
                           const string& _marker, string *_new_marker)
    : RGWCoroutine(_sync_env->cct), sync_env(_sync_env), mdlog(mdlog),
      period(period), shard_id(_id), marker(_marker), new_marker(_new_marker) {
    // 提供输出时先写入原位置，远端响应到达后再更新。
    if (new_marker) {
      *new_marker = marker;
    }
  }
  // 中途退出时释放远端操作并阻止日志头回调再访问本协程。
  ~RGWCloneMetaLogCoroutine() override {
    // 已在接收路径释放的请求不会再次释放。
    if (http_op) {
      http_op->put();
    }
    // 取消与完成共用回调锁，取消只撤下回调。
    if (completion) {
      completion->cancel();
    }
  }

  // 驱动本地查尾、远端分页和本地追加。
  int operate(const DoutPrefixProvider *dpp) override;

  // 清空本页响应容器。
  int state_init();
  // 提交本地分片日志头查询。
  int state_read_shard_status();
  // 从完成回调的结果确定远端续读位置。
  int state_read_shard_status_complete();
  // 按周期和分片请求下一页。
  int state_send_rest_request(const DoutPrefixProvider *dpp);
  // 解码响应并决定是否还需提交写入。
  int state_receive_rest_response();
  // 将远端条目编码回本地时间日志格式。
  int state_store_mdlog_entries();
  // 最后一批写入通知到达后结束克隆。
  int state_store_mdlog_entries_complete();
};

// 在一个周期内持分片租约执行全量扫描或增量重放。
class RGWMetaSyncShardCR : public RGWCoroutine {
  // 共享竞标管理器和读写服务。
  RGWMetaSyncEnv *sync_env;
  // 日志池同时存放索引和状态对象。
  const rgw_pool& pool;
  // 周期引用由上层同步任务保持有效。
  const std::string& period; //< currently syncing period id
  // 用域纪元判断已有游标是否仍属于这一周期。
  const epoch_t realm_epoch; //< realm_epoch of period
  // 先写入克隆记录，再从同一日志读取重放。
  RGWMetadataLog* mdlog; //< log of syncing period
  // 竞标、租约与状态对象共用此分片号。
  uint32_t shard_id;
  // 引用控制器的内存状态，重建工作协程时仍能使用。
  rgw_meta_sync_marker& sync_marker;
  // 暂存阶段切换，避免挂起恢复时提前改走增量分支。
  boost::optional<rgw_meta_sync_marker> temp_marker; //< for pending updates
  // 全量时为当前索引键，增量派发时暂存上一条位置。
  string marker;
  // 本地分页已读到的位置，可能领先于实际应用进度。
  string max_marker;
  // 历史周期的包含式上界，空值表示没有指定终点。
  const std::string& period_marker; //< max marker stored in next period

  // 与异步读取协程共享本页键及后续页标志。
  RGWRadosGetOmapKeysCR::ResultPtr omapkeys;
  // 保存本页按键排序的全量索引。
  std::set<std::string> entries;
  // 跨子任务等待保留全量扫描位置。
  std::set<std::string>::iterator iter;

  // 当前分片的全量索引对象名。
  string oid;

  // 分片拥有跟踪器，单条任务只借用它。
  RGWMetaSyncShardMarkerTrack *marker_tracker = nullptr;

  // 本地日志一次列举得到的原始记录。
  vector<cls::log::entry> log_entries;
  // 挂起后从本页当前记录恢复派发。
  decltype(log_entries)::iterator log_iter;
  // 本地列举是否仍有下一页。
  bool truncated = false;

  // 克隆协程报告的日志位置，不能当作应用确认。
  string mdlog_marker;
  // 类别和名称拼接出的元数据键。
  string raw_key;
  // 解码后从负载取出操作完成状态。
  rgw_mdlog_entry mdlog_entry;

  // 本实现的增量路径未使用此互斥量保护游标。
  ceph::mutex inc_lock = ceph::make_mutex("RGWMetaSyncShardCR::inc_lock");
  // 增量轮询实际使用协程定时等待。
  ceph::condition_variable inc_cond;

  // 单独保存增量阶段的恢复点。
  boost::asio::coroutine incremental_cr;
  // 全量阶段挂起时保留扫描和收尾位置。
  boost::asio::coroutine full_cr;

  // 持有当前分片状态对象上的持续租约任务。
  boost::intrusive_ptr<RGWContinuousLeaseCR> lease_cr;
  // 保留续租子栈的引用。
  boost::intrusive_ptr<RGWCoroutinesStack> lease_stack;

  // 续租状态失效后停止派发。
  bool lost_lock = false;
  // 竞标失利与租约失效分别记录，影响全量收尾策略。
  bool lost_bid = false;

  // 回写控制器的退避重置请求。
  bool *reset_backoff;

  // hold a reference to the cr stack while it's in the map
  // 用引用计数保持子栈在结果匹配期间有效。
  using StackRef = boost::intrusive_ptr<RGWCoroutinesStack>;
  // 将完成的子栈映射回本次派发位置。
  map<StackRef, string> stack_to_pos;
  // 按位置排序，增量项记录前驱，全量项记录自身。
  map<string, string> pos_to_prev;

  // 任一单条任务失败后冻结本轮内存游标调整。
  bool can_adjust_marker = false;
  // 到达历史周期上界时停止继续派发。
  bool done_with_period = false;

  // 全量扫描从已保存的序号继续累计。
  uint64_t total_entries = 0;
  // 克隆前的位置用于判断本次轮询有无新日志。
  string old_mdlog_marker;

  RGWSyncTraceNodeRef tn;
public:
  // 绑定控制器持有的进度与本轮固定的周期边界。
  RGWMetaSyncShardCR(RGWMetaSyncEnv *_sync_env, const rgw_pool& _pool,
                     const std::string& period, epoch_t realm_epoch,
                     RGWMetadataLog* mdlog, uint32_t _shard_id,
                     rgw_meta_sync_marker& _marker,
                     const std::string& period_marker, bool *_reset_backoff,
                     RGWSyncTraceNodeRef& _tn)
    : RGWCoroutine(_sync_env->cct), sync_env(_sync_env), pool(_pool),
      period(period), realm_epoch(realm_epoch), mdlog(mdlog),
      shard_id(_shard_id), sync_marker(_marker),
            period_marker(period_marker),
      reset_backoff(_reset_backoff), tn(_tn) {
    // 新一轮先保留已有退避档位，取得进展后再请求重置。
    *reset_backoff = false;
  }

  // 释放本轮跟踪器，并在异常退出时中止仍存在的续租任务。
  ~RGWMetaSyncShardCR() override {
    delete marker_tracker;
    // 正常全量收尾可能已清空租约引用。
    if (lease_cr) {
      lease_cr->abort();
    }
  }

  // 切换阶段时替换独占的跟踪器，旧任务不能再使用原指针。
  void set_marker_tracker(RGWMetaSyncShardMarkerTrack *mt) {
    delete marker_tracker;
    marker_tracker = mt;
  }

  // 每次恢复都按共享状态选择要进入的子状态机。
  int operate(const DoutPrefixProvider *dpp) override {
    int r;
    while (true) {
      // 状态决定游标应解释为索引键还是日志编号。
      switch (sync_marker.state) {
      case rgw_meta_sync_marker::FullSync:
        // 恢复全量扫描或其收尾路径。
        r  = full_sync();
        // 负值交给外层分片控制器，零也可能只是挂起。
        if (r < 0) {
          ldpp_dout(dpp, 10) << "sync: full_sync: shard_id=" << shard_id << " r=" << r << dendl;
          return set_cr_error(r);
        }
        return 0;
      case rgw_meta_sync_marker::IncrementalSync:
        // 恢复克隆和重放循环。
        r  = incremental_sync();
        // 将增量阶段的失败转换为协程错误。
        if (r < 0) {
          ldpp_dout(dpp, 10) << "sync: incremental_sync: shard_id=" << shard_id << " r=" << r << dendl;
          return set_cr_error(r);
        }
        return 0;
      } // switch
    } // while (true)

    /* unreachable */
    return 0;
  } // RGWMetaSyncShardCR::operate()

  // 回收已完成的子栈，并按剩余在途位置调整内存进度。
  void collect_children()
  {
    int child_ret;
    RGWCoroutinesStack *child;
    // 一次取走一个已完成子栈，未结束的留待下轮。
    while (collect_next(&child_ret, &child)) {
      // 通过栈地址找回原派发位置。
      auto iter = stack_to_pos.find(child);
      // 续租等未登记的子栈不参与单条进度计算。
      if (iter == stack_to_pos.end()) {
        /* some other stack that we don't care about */
        continue;
      }

      string& pos = iter->second;

      // 任一单条任务失败都使本轮停止调整进度。
      if (child_ret < 0) {
        ldpp_dout(sync_env->dpp, 0) << *this << ": child operation stack=" << child << " entry=" << pos << " returned " << child_ret << dendl;
        // on any error code from RGWMetaSyncSingleEntryCR, we do not advance
        // the sync status marker past this entry, and set
        // can_adjust_marker=false to exit out of RGWMetaSyncShardCR.
        // RGWMetaSyncShardControlCR will rerun RGWMetaSyncShardCR from the
        // previous marker and retry
        can_adjust_marker = false;
      }

      // 每个登记过的子栈都应有对应的位置记录。
      map<string, string>::iterator prev_iter = pos_to_prev.find(pos);
      ceph_assert(prev_iter != pos_to_prev.end());

      // 若只剩本项，回收后就没有其他在途位置。
      if (pos_to_prev.size() == 1) {
        // 没有观察到失败时才将内存位置设为本项。
        if (can_adjust_marker) {
          sync_marker.marker = pos;
        }
        pos_to_prev.erase(prev_iter);
      } else {
        ceph_assert(pos_to_prev.size() > 1);
        // 先移除本次完成项，再查找最早未回收项。
        pos_to_prev.erase(prev_iter);
        prev_iter = pos_to_prev.begin();
        // 增量取最早在途项的前驱，全量映射值则为该键自身。
        if (can_adjust_marker) {
          sync_marker.marker = prev_iter->second;
        }
      }

      ldpp_dout(sync_env->dpp, 4) << *this << ": adjusting marker pos=" << sync_marker.marker << dendl;
      // 最后释放映射持有的栈引用。
      stack_to_pos.erase(iter);
    }
  }

  // 从分片索引逐页派发全量同步，完成后切换为日志位置。
  int full_sync() {
#define OMAP_GET_MAX_ENTRIES 100
    // 每次最多读取一百个索引键。
    int max_entries = OMAP_GET_MAX_ENTRIES;
    reenter(&full_cr) {
      set_status("full_sync");
      tn->log(10, "start full sync");
      // 选择建表阶段为该分片写入的索引对象。
      oid = full_sync_index_shard_oid(shard_id);
      // 新一轮允许调整内存进度，直到回收时观察到失败。
      can_adjust_marker = true;
      /* grab lock */

      // 竞标未胜出时先退让，胜出后仍需获取对象租约。
      if (!sync_env->bid_manager->is_highest_bidder(shard_id)) {
        tn->log(10, "not the highest bidder");
        return -EBUSY;
      }

      yield {
	// 租期按秒配置，正常续租间隔取其一半并按整秒截取。
	uint32_t lock_duration = cct->_conf->rgw_sync_lease_period;
        string lock_name = "sync_lock";
	rgw::sal::RadosStore* store = sync_env->store;
        // 锁定分片状态对象，其他分片仍可由不同网关处理。
        lease_cr.reset(new RGWContinuousLeaseCR(sync_env->async_rados, store,
                                                rgw_raw_obj(pool, sync_env->shard_obj_name(shard_id)),
                                                lock_name, lock_duration, this, nullptr));
        // 让续租任务与全量读取并行推进。
        lease_stack.reset(spawn(lease_cr.get(), false));
        lost_lock = false;
      }
      // 每次唤醒重新检查租约是否已取得。
      while (!lease_cr->is_locked()) {
        // 续租任务提前结束时先回收子栈，再返回加锁结果。
        if (lease_cr->is_done()) {
          drain_all();
          tn->log(5, "failed to take lease");
          return lease_cr->get_ret_status();
        }
        // 等待租约任务通知加锁结果。
        set_sleeping(true);
        yield;
      }
      tn->log(10, "took lease");

      /* lock succeeded, a retry now should avoid previous backoff status */
      // 已取得租约，后续若失败可从最短退避重新竞争。
      *reset_backoff = true;

      /* prepare marker tracker */
      // 跟踪器复制当前状态，为各批完成位置生成写入快照。
      set_marker_tracker(new RGWMetaSyncShardMarkerTrack(sync_env,
                                                         sync_env->shard_obj_name(shard_id),
                                                         sync_marker, tn));

      // 沿用本轮内存键作为索引列举起点。
      marker = sync_marker.marker;

      // 条目序号接着上次保存的全量位置累计。
      total_entries = sync_marker.pos;

      /* sync! */
      // 每页开始前重新确认是否还能负责该分片。
      do {
        // 续租失败或距上次尝试已超过租期时停止读页，收尾时跳过主动刷新。
        if (!lease_cr->is_locked()) {
          tn->log(1, "lease is lost, abort");
          lost_lock = true;
          break;
          }

        // 仍持锁但竞标落后时让出分片，保留刷新机会。
        if (!sync_env->bid_manager->is_highest_bidder(shard_id)) {
          tn->log(1, "lost bid");
          lost_bid = true;
          break;
        }

        // 单独分配本页结果，供异步读取填充。
        omapkeys = std::make_shared<RGWRadosGetOmapKeysCR::Result>();
        // 按上次键向后读取本片索引。
        yield call(new RGWRadosGetOmapKeysCR(sync_env->store, rgw_raw_obj(pool, oid),
                                             marker, max_entries, omapkeys));
        // 列举失败时先停止续租并等完子任务。
        if (retcode < 0) {
          ldpp_dout(sync_env->dpp, 0) << "ERROR: " << __func__ << "(): RGWRadosGetOmapKeysCR() returned ret=" << retcode << dendl;
          tn->log(0, SSTR("ERROR: failed to list omap keys, status=" << retcode));
          yield lease_cr->go_down();
          drain_all();
          return retcode;
        }
        // 移走有序键集，后续仍需读取原结果中的翻页标志。
        entries = std::move(omapkeys->entries);
        tn->log(20, SSTR("retrieved " << entries.size() << " entries to sync"));
        if (entries.size() > 0) {
          tn->set_flag(RGW_SNS_FLAG_ACTIVE); /* actually have entries to sync */
        }
        iter = entries.begin();
        // 按索引键顺序派发，实际完成顺序可不同。
        for (; iter != entries.end(); ++iter) {
          // 当前键也作为下次分页的起点。
          marker = *iter;
          tn->log(20, SSTR("full sync: " << marker));
          // 派发前累计序号，保存到对应的跟踪项。
          total_entries++;
          // 已在途的相同位置不能再次启动，零时间保留原日志时间。
          if (!marker_tracker->start(marker, total_entries, real_time())) {
            tn->log(0, SSTR("ERROR: cannot start syncing " << marker << ". Duplicate entry?"));
          } else {
            // fetch remote and write locally
            yield {
              // 全量键同时充当业务键和进度位置，直接按已完成操作读取。
              RGWCoroutinesStack *stack = spawn(new RGWMetaSyncSingleEntryCR(sync_env, marker, marker, MDLOG_STATUS_COMPLETE, marker_tracker, tn), false);
              // stack_to_pos holds a reference to the stack
              // 登记子栈引用和对应键，以便乱序回收。
              stack_to_pos[stack] = marker;
              // 全量路径将该键本身填入位置映射。
              pos_to_prev[marker] = marker;
            }
            // limit spawn window
            // 子栈总数超过配置窗口时暂停派发，计数包含续租栈。
            while (num_spawned() > static_cast<size_t>(cct->_conf->rgw_meta_sync_spawn_window)) {
              yield wait_for_child();
              // 唤醒后回收已完成项并检查是否有失败。
              collect_children();
            }
          }
        }
        // 每页结束再收取一次结果，失败会阻止继续翻页。
        collect_children();
      // 仅在仍有下一页且进度可调整时继续。
      } while (omapkeys->more && can_adjust_marker);

      tn->unset_flag(RGW_SNS_FLAG_ACTIVE); /* actually have entries to sync */

      // 正常情况下保留一个续租栈，先等其余任务完成。
      while (num_spawned() > 1) {
        yield wait_for_child();
        collect_children();
      }

      // 竞标失利时尝试写出已连续完成的部分。
      if (lost_bid) {
        yield call(marker_tracker->flush());
      // 已知丢锁则跳过阶段切换和索引删除。
      } else if (!lost_lock) {
        /* update marker to reflect we're done with full sync */
        // 只有未观察到单条失败才构造增量状态。
        if (can_adjust_marker) {
          // apply updates to a temporary marker, or operate() will send us
          // to incremental_sync() after we yield
          // 先在副本中准备切换，挂起期间主状态仍指向全量逻辑。
          temp_marker = sync_marker;
	  temp_marker->state = rgw_meta_sync_marker::IncrementalSync;
	  // 将建表前采集的日志位置移为增量起点。
	  temp_marker->marker = std::move(temp_marker->next_step_marker);
	  temp_marker->next_step_marker.clear();
	  // 标明此位置所属的域纪元。
	  temp_marker->realm_epoch = realm_epoch;
	  ldpp_dout(sync_env->dpp, 4) << *this << ": saving marker pos=" << temp_marker->marker << " realm_epoch=" << realm_epoch << dendl;

	  using WriteMarkerCR = RGWSimpleRadosWriteCR<rgw_meta_sync_marker>;
	  // 等待分片状态写回，再进入索引清理。
	  yield call(new WriteMarkerCR(sync_env->dpp, sync_env->store,
				       rgw_raw_obj(pool, sync_env->shard_obj_name(shard_id)),
				       *temp_marker));
        }

        // 返回码为负时停止续租并退出，不执行下面的删除。
        if (retcode < 0) {
          ldpp_dout(sync_env->dpp, 0) << "ERROR: failed to set sync marker: retcode=" << retcode << dendl;
          yield lease_cr->go_down();
          drain_all();
          return retcode;
        }
        // clean up full sync index
        yield {
          // 删除分支未再次检查能否推进，单条失败并不必然保留索引。
          auto oid = full_sync_index_shard_oid(shard_id);
          // 移除本片全量索引，此处未单独检查删除结果。
          call(new RGWRadosRemoveCR(sync_env->store, {pool, oid}));
        }
      }

      /* 
       * if we reached here, it means that lost_lock is true, otherwise the state
       * change in the previous block will prevent us from reaching here
       */

      // 请求停止续租，随后等待子栈退出。
      yield lease_cr->go_down();

      // 放下任务引用，切到增量时可重新申请租约。
      lease_cr.reset();

      // 完成剩余子栈回收后再决定返回值。
      drain_all();

      // 单条任务失败时优先要求控制器重试。
      if (!can_adjust_marker) {
        return -EAGAIN;
      }

      // 丢锁或竞标落后均以忙返回。
      if (lost_lock || lost_bid) {
        return -EBUSY;
      }

      tn->log(10, "full sync complete");

      // apply the sync marker update
      // 成功路径要求前面已经生成临时增量状态。
      ceph_assert(temp_marker);
      // 最后才替换控制器内存状态，下次调度将进入增量路径。
      sync_marker = std::move(*temp_marker);
      // 清空已移走的副本，之后不再挂起全量状态机。
      temp_marker = boost::none;
      // must not yield after this point!
    }
    return 0;
  }
    

  // 先将主区日志克隆到本地，再逐条读取并应用当前元数据。
  int incremental_sync() {
    reenter(&incremental_cr) {
      set_status("incremental_sync");
      tn->log(10, "start incremental sync");
      // 本轮开始时允许更新内存位置，子任务失败会关闭该开关。
      can_adjust_marker = true;
      /* grab lock */

      // 未取得最高竞标时不尝试持有分片租约。
      if (!sync_env->bid_manager->is_highest_bidder(shard_id)) {
        tn->log(10, "not the highest bidder");
        return -EBUSY;
      }

      // 没有可用的续租任务时才创建新的任务。
      if (!lease_cr) { /* could have had  a lease_cr lock from previous state */
        yield {
          // 租期以秒计，锁名与全量阶段一致。
          uint32_t lock_duration = cct->_conf->rgw_sync_lease_period;
          string lock_name = "sync_lock";
	  rgw::sal::RadosStore* store = sync_env->store;
          // 通过分片状态对象上的租约协调实际读写资格。
          lease_cr.reset( new RGWContinuousLeaseCR(sync_env->async_rados, store,
                                                   rgw_raw_obj(pool, sync_env->shard_obj_name(shard_id)),
                                                   lock_name, lock_duration, this, nullptr));
          // 启动独立续租栈，主栈等待加锁结果。
          lease_stack.reset(spawn(lease_cr.get(), false));
          lost_lock = false;
        }
        // 每次恢复先确认续租任务是否已持锁。
        while (!lease_cr->is_locked()) {
          // 未持锁即结束时回收子栈并返回租约错误。
          if (lease_cr->is_done()) {
            drain_all();
            tn->log(5, "failed to take lease");
            return lease_cr->get_ret_status();
          }
          // 等待租约协程报告结果后复查。
          set_sleeping(true);
          yield;
        }
      }
      tn->log(10, "took lease");
      // if the period has advanced, we can't use the existing marker
      // 旧周期的编号不能作为新周期的续读位置。
      if (sync_marker.realm_epoch < realm_epoch) {
        ldpp_dout(sync_env->dpp, 4) << "clearing marker=" << sync_marker.marker
            << " from old realm_epoch=" << sync_marker.realm_epoch
            << " (now " << realm_epoch << ')' << dendl;
        // 更新所属纪元并从新周期开头重新读取。
        sync_marker.realm_epoch = realm_epoch;
        sync_marker.marker.clear();
      }
      // 克隆位置先取本地同步进度，后续由克隆协程更新。
      mdlog_marker = sync_marker.marker;
      // 为当前周期重新建立连续完成跟踪器。
      set_marker_tracker(new RGWMetaSyncShardMarkerTrack(sync_env,
                                                         sync_env->shard_obj_name(shard_id),
                                                         sync_marker, tn));

      /*
       * mdlog_marker: the remote sync marker position
       * sync_marker: the local sync marker position
       * max_marker: the max mdlog position that we fetched
       * marker: the current position we try to sync
       * period_marker: the last marker before the next period begins (optional)
       */
      // 本地列举位置和派发位置均从已知进度开始。
      marker = max_marker = sync_marker.marker;
      /* inc sync */
      // 每轮先检查所有权和周期边界，再决定是否克隆更多日志。
      do {
        // 续租失效后停止派发，交给统一收尾路径。
        if (!lease_cr->is_locked()) {
          lost_lock = true;
          tn->log(1, "lease is lost, abort");
          break;
        }

        // 竞标落后即使仍持锁也要准备让出分片。
        if (!sync_env->bid_manager->is_highest_bidder(shard_id)) {
          tn->log(1, "lost bid");
          lost_bid = true;
          break;
        }

#define INCREMENTAL_MAX_ENTRIES 100
        ldpp_dout(sync_env->dpp, 20) << __func__ << ":" << __LINE__ << ": shard_id=" << shard_id << " mdlog_marker=" << mdlog_marker << " sync_marker.marker=" << sync_marker.marker << " period_marker=" << period_marker << " truncated=" << truncated << dendl;
        // 有明确上界时先比较克隆位置，达到边界即退出本轮循环。
        if (!period_marker.empty() && period_marker <= mdlog_marker) {
          tn->log(10, SSTR("finished syncing current period: mdlog_marker=" << mdlog_marker << " sync_marker=" << sync_marker.marker << " period_marker=" << period_marker));
          done_with_period = true;
          break;
        }
	// 本地已读到克隆位置或上一页未截断时，再向主区请求日志。
	if (mdlog_marker <= max_marker || !truncated) {
	  /* we're at the tip, try to bring more entries */
          ldpp_dout(sync_env->dpp, 20) << __func__ << ":" << __LINE__ << ": shard_id=" << shard_id << " syncing mdlog for shard_id=" << shard_id << dendl;
          // 记下克隆前的位置，供无进展时决定是否等待。
          old_mdlog_marker = mdlog_marker;
          // 输入输出共用克隆游标，实际远端起点从本地日志头取得。
          yield call(new RGWCloneMetaLogCoroutine(sync_env, mdlog,
                                                  period, shard_id,
                                                  mdlog_marker, &mdlog_marker));
	}
        // 克隆失败时不使用可能已被改写的输出位置。
        if (retcode < 0) {
          tn->log(10, SSTR(*this << ": failed to fetch more log entries, retcode=" << retcode));
          // 先停止续租并等完子栈，再保留已累积的退避档位。
          yield lease_cr->go_down();
          drain_all();
          *reset_backoff = false; // back off and try again later
          return retcode;
        }
        // 预置为仍可续读，实际列举会回填本页截断标志。
        truncated = true;
        // 克隆阶段未报错，允许后续重试重置退避。
        *reset_backoff = true; /* if we got to this point, all systems function */
	// 仅当克隆位置领先于本地列举位置时才读日志。
	if (mdlog_marker > max_marker) {
          tn->set_flag(RGW_SNS_FLAG_ACTIVE); /* actually have entries to sync */
          tn->log(20, SSTR("mdlog_marker=" << mdlog_marker << " sync_marker=" << sync_marker.marker));
          // 保存本页起点，作为第一条记录的前驱。
          marker = max_marker;
          // 每次从本地取至多一百条，同时更新列举位置与截断标志。
          yield call(new RGWReadMDLogEntriesCR(sync_env, mdlog, shard_id,
                                               &max_marker, INCREMENTAL_MAX_ENTRIES,
                                               &log_entries, &truncated));
          // 本地读取失败时不能使用这批记录。
          if (retcode < 0) {
            tn->log(10, SSTR("failed to list mdlog entries, retcode=" << retcode));
            // 请求解锁并回收全部子栈，后续重试继续退避。
            yield lease_cr->go_down();
            drain_all();
            *reset_backoff = false; // back off and try again later
            return retcode;
          }
          // 按日志顺序派发，到达周期上界后不再处理下一条。
          for (log_iter = log_entries.begin(); log_iter != log_entries.end() && !done_with_period; ++log_iter) {
            // 历史周期的末条也要应用，先标记本页处理后退出。
            if (!period_marker.empty() && period_marker <= log_iter->id) {
              done_with_period = true;
              // 严格越过边界的记录不属于本周期的重放范围。
              if (period_marker < log_iter->id) {
                tn->log(10, SSTR("found key=" << log_iter->id
                    << " past period_marker=" << period_marker));
                break;
              }
              ldpp_dout(sync_env->dpp, 10) << "found key at period_marker=" << period_marker << dendl;
              // sync this entry, then return control to RGWMetaSyncCR
            }
            // 负载无法解码时直接跳过，不登记在途位置。
            if (!mdlog_entry.convert_from(*log_iter)) {
              tn->log(0, SSTR("ERROR: failed to convert mdlog entry, shard_id=" << shard_id << " log_entry: " << log_iter->id << ":" << log_iter->section << ":" << log_iter->name << ":" << log_iter->timestamp << " ... skipping entry"));
              continue;
            }
            tn->log(20, SSTR("log_entry: " << log_iter->id << ":" << log_iter->section << ":" << log_iter->name << ":" << log_iter->timestamp));
            // 以日志编号去重，序号传零，仅更新日志时间和编号。
            if (!marker_tracker->start(log_iter->id, 0, log_iter->timestamp)) {
              ldpp_dout(sync_env->dpp, 0) << "ERROR: cannot start syncing " << log_iter->id << ". Duplicate entry?" << dendl;
            } else {
              // 完整业务键用于查现值，同一键可对应多个日志编号。
              raw_key = log_iter->section + ":" + log_iter->name;
              yield {
                // 将日志操作状态交给单条任务决定是否真正读写。
                RGWCoroutinesStack *stack = spawn(new RGWMetaSyncSingleEntryCR(sync_env, raw_key, log_iter->id, mdlog_entry.log_data.status, marker_tracker, tn), false);
                ceph_assert(stack);
                // stack_to_pos holds a reference to the stack
                // 按栈记录本条编号以便匹配乱序完成结果。
                stack_to_pos[stack] = log_iter->id;
                // 保存前驱，较晚记录先完成时仍能找到最早在途项之前的位置。
                pos_to_prev[log_iter->id] = marker;
              }
              // limit spawn window
              // 超过并发窗口时等子栈完成，再继续派发本页。
              while (num_spawned() > static_cast<size_t>(cct->_conf->rgw_meta_sync_spawn_window)) {
                yield wait_for_child();
                // 收回完成项并冻结已发现失败的分片进度。
                collect_children();
              }
            }
            // 当前编号成为下一条记录的前驱。
            marker = log_iter->id;
          }
        }
        // 即使本轮没有派发新任务，也收取先前的完成结果。
        collect_children();
	ldpp_dout(sync_env->dpp, 20) << __func__ << ":" << __LINE__ << ": shard_id=" << shard_id << " mdlog_marker=" << mdlog_marker << " max_marker=" << max_marker << " sync_marker.marker=" << sync_marker.marker << " period_marker=" << period_marker << dendl;
        // 命中周期边界后先收尾，再交回上层切换周期。
        if (done_with_period) {
          // return control to RGWMetaSyncCR and advance to the next period
          tn->log(10, SSTR(*this << ": done with period"));
          break;
        }
	// 克隆位置未变且没有单条失败时才进入空闲等待。
	if (mdlog_marker == old_mdlog_marker && can_adjust_marker) {
          tn->log(20, SSTR("mdlog_marker=" << mdlog_marker << " old_mdlog_marker=" << old_mdlog_marker));
          tn->unset_flag(RGW_SNS_FLAG_ACTIVE);
	  // 以配置的秒数轮询，外部唤醒可提前结束等待。
	  yield wait(utime_t(cct->_conf->rgw_meta_sync_poll_interval, 0));
	}
      // 一旦回收到失败项就不再发起下一轮。
      } while (can_adjust_marker);

      tn->unset_flag(RGW_SNS_FLAG_ACTIVE);

      // 正常只保持续租栈，等待其他已派发任务返回。
      while (num_spawned() > 1) {
        yield wait_for_child();
        collect_children();
      }

      // 通知续租任务退出后再回收最后的栈。
      yield lease_cr->go_down();

      drain_all();

      // 增量阶段优先将丢锁或竞标失利报告为忙。
      if (lost_lock || lost_bid) {
        return -EBUSY;
      }

      // 单条处理失败时要求重建分片协程重试。
      if (!can_adjust_marker) {
        return -EAGAIN;
      }

      // 该分片本周期的工作结束，控制器随后执行收尾读取。
      return set_cr_done();
    }
    /* TODO */
    return 0;
  }
};

// 跨重试持有分片进度，每次尝试创建独立的工作协程。
class RGWMetaSyncShardControlCR : public RGWBackoffControlCR
{
  // 共享本次同步运行的服务环境。
  RGWMetaSyncEnv *sync_env;

  // 状态对象与索引所在的本地日志池。
  const rgw_pool& pool;
  // 周期字符串来自上层全局状态。
  const std::string& period;
  // 固定本轮要处理的域纪元。
  epoch_t realm_epoch;
  // 借用与本周期对应的本地日志。
  RGWMetadataLog* mdlog;
  // 控制器在重试期间始终负责同一分片。
  uint32_t shard_id;
  // 从上层复制进度，工作协程通过引用更新此副本。
  rgw_meta_sync_marker sync_marker;
  // 接管下一周期记录的本片终点，供所有重试复用。
  const std::string period_marker;

  RGWSyncTraceNodeRef tn;

  // 主体的所有负值都进入退避重试，收尾失败另行返回。
  static constexpr bool exit_on_error = false; // retry on all errors
public:
  // 绑定本周期的固定参数并接管分片边界字符串。
  RGWMetaSyncShardControlCR(RGWMetaSyncEnv *_sync_env, const rgw_pool& _pool,
                            const std::string& period, epoch_t realm_epoch,
                            RGWMetadataLog* mdlog, uint32_t _shard_id,
                            const rgw_meta_sync_marker& _marker,
                            std::string&& period_marker,
                            RGWSyncTraceNodeRef& _tn_parent)
    : RGWBackoffControlCR(_sync_env->cct, exit_on_error), sync_env(_sync_env),
      pool(_pool), period(period), realm_epoch(realm_epoch), mdlog(mdlog),
      shard_id(_shard_id), sync_marker(_marker),
      period_marker(std::move(period_marker)) {
    tn = sync_env->sync_tracer->add_node(_tn_parent, "shard",
                                         std::to_string(shard_id));
  }

  // 每次重试复用控制器内存游标，此处不重新读盘。
  RGWCoroutine *alloc_cr() override {
    return new RGWMetaSyncShardCR(sync_env, pool, period, realm_epoch, mdlog,
                                  shard_id, sync_marker, period_marker, backoff_ptr(), tn);
  }

  // 主体成功后才创建收尾协程，从状态对象读回本片进度。
  RGWCoroutine *alloc_finisher_cr() override {
    rgw::sal::RadosStore* store = sync_env->store;
    // 结果写入控制器自身的副本，读取失败交给基类上报。
    return new RGWSimpleRadosReadCR<rgw_meta_sync_marker>(sync_env->dpp, store,
                                                          rgw_raw_obj(pool, sync_env->shard_obj_name(shard_id)),
                                                          &sync_marker);
  }
};

// 在独立子栈中周期性向其他网关通告竞标信息。
class RGWMetaSyncShardNotifyCR : public RGWCoroutine {
  // 通过共享环境访问本轮竞标管理器。
  RGWMetaSyncEnv *sync_env;
  RGWSyncTraceNodeRef tn;

public:
  // 通告任务与分片任务共用同一竞标管理器。
  RGWMetaSyncShardNotifyCR(RGWMetaSyncEnv *_sync_env, RGWSyncTraceNodeRef& _tn)
    : RGWCoroutine(_sync_env->cct),
      sync_env(_sync_env), tn(_tn) {}

  // 持续发送竞标通知，单次失败不结束该栈。
  int operate(const DoutPrefixProvider* dpp) override
  {
    reenter(this) {
      // 周期切换期间仍复用这个循环。
      for (;;) {
        set_status("sync lock notification");
        // 等待本轮通告结果，通告本身不授予分片租约。
        yield call(sync_env->bid_manager->notify_cr());
        // 失败只记录，下一轮仍会重发。
        if (retcode < 0) {
          tn->log(5, SSTR("ERROR: failed to notify bidding information retcode=" << retcode));
        }

        set_status("sleeping");
        // 两轮之间按租期秒数等待。
        yield wait(utime_t(cct->_conf->rgw_sync_lease_period, 0));
      }

    }
    return 0;
  }
};

// 按周期组织分片任务，并为外部通知提供唤醒入口。
class RGWMetaSyncCR : public RGWCoroutine {
  // 共享已启动的竞标管理器和存储服务。
  RGWMetaSyncEnv *sync_env;
  // 全局同步状态与分片状态均写入本地日志池。
  const rgw_pool& pool;
  // 当前正在重放的历史位置。
  RGWPeriodHistory::Cursor cursor; //< sync position in period history
  // 下一周期提供当前各片的停止位置。
  RGWPeriodHistory::Cursor next; //< next period in history
  // 保存全局信息和派发各分片时使用的初始状态副本。
  rgw_meta_sync_status sync_status;
  RGWSyncTraceNodeRef tn;

  // 保护分片引用表的建立、查找和清空，不跨等待持锁。
  std::mutex mutex; //< protect access to shard_crs

  // TODO: it should be enough to hold a reference on the stack only, as calling
  // RGWCoroutinesStack::wakeup() doesn't refer to the RGWCoroutine if it has
  // already completed
  // 保留控制器以便收到通知时唤醒。
  using ControlCRRef = boost::intrusive_ptr<RGWMetaSyncShardControlCR>;
  // 另持栈引用，确保表项存续时栈仍有效。
  using StackRef = boost::intrusive_ptr<RGWCoroutinesStack>;
  // 同一个表项同时管理控制器和执行栈的寿命。
  using RefPair = std::pair<ControlCRRef, StackRef>;
  // 跨周期保留通告栈，等待分片时排除它。
  boost::intrusive_ptr<RGWCoroutinesStack> notify_stack;
  // 以分片号路由外部唤醒请求。
  map<int, RefPair> shard_crs;
  // 保存回收分片子栈时取得的返回值。
  int ret{0};

public:
  // 拷贝周期游标和同步状态，后续推进在本任务内完成。
  RGWMetaSyncCR(RGWMetaSyncEnv *_sync_env, const RGWPeriodHistory::Cursor &cursor,
                const rgw_meta_sync_status& _sync_status, RGWSyncTraceNodeRef& _tn)
    : RGWCoroutine(_sync_env->cct), sync_env(_sync_env),
      pool(sync_env->store->svc()->zone->get_zone_params().log_pool),
      cursor(cursor), sync_status(_sync_status), tn(_tn) {}

  // 表项和通告栈引用随成员析构释放。
  ~RGWMetaSyncCR() {
  }

  // 每次完成一个历史周期的分片任务后推进全局周期。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      yield {
        ldpp_dout(dpp, 10) << "broadcast sync lock notify" << dendl;
        // 只启动一次通告栈，后续周期沿用它。
        notify_stack.reset(spawn(new RGWMetaSyncShardNotifyCR(sync_env, tn), false));
      }

      // loop through one period at a time
      tn->log(1, "start");
      // 每轮确定下一周期边界后再创建各片控制器。
      for (;;) {
        // 已到当前周期时没有下一周期提供停止位置。
        if (cursor == sync_env->store->svc()->mdlog->get_period_history()->get_current()) {
          // 清除上一轮的历史边界，分片将持续轮询。
          next = RGWPeriodHistory::Cursor{};
          if (cursor) {
            ldpp_dout(dpp, 10) << "RGWMetaSyncCR on current period="
                << cursor.get_period().get_id() << dendl;
          } else {
            ldpp_dout(dpp, 10) << "RGWMetaSyncCR with no period" << dendl;
          }
        } else {
          // 复制游标后前进一步，保留当前周期供分片读取。
          next = cursor;
          next.next();
          ldpp_dout(dpp, 10) << "RGWMetaSyncCR on period="
              << cursor.get_period().get_id() << ", next="
              << next.get_period().get_id() << dendl;
        }

        yield {
          // get the mdlog for the current period (may be empty)
          // 取出本轮的周期标识和域纪元。
          auto& period_id = sync_status.sync_info.period;
          auto realm_epoch = sync_status.sync_info.realm_epoch;
          // 取得该周期的本地日志供克隆写入与重放读取。
          auto mdlog = sync_env->store->svc()->mdlog->get_log(period_id);

          tn->log(1, SSTR("realm epoch=" << realm_epoch << " period id=" << period_id));

          // prevent wakeup() from accessing shard_crs while we're spawning them
          // 批量登记期间排除并发唤醒，离开本次派发作用域即解锁。
          std::lock_guard<std::mutex> lock(mutex);

          // sync this period on each shard
          // 每个已恢复的分片游标对应一个候选任务。
          for (const auto& m : sync_status.sync_markers) {
            uint32_t shard_id = m.first;
            auto& marker = m.second;

            std::string period_marker;
            // 只有历史周期才按下一周期保存的状态限制重放。
            if (next) {
              // 下一周期创建时记录了前一周期各片的位置。
              const auto& next_sync_status = next.get_period().get_sync_status();
              // 超出记录范围的分片没有可用上界，直接跳过。
              if (shard_id >= next_sync_status.size()) {
                ldpp_dout(dpp, 10) << "RGWMetaSyncCR: skipping shard " << shard_id
                    << " for period " << next.get_period().get_id()
                    << " with no sync status entry" << dendl;
                continue;
              }
              // read the maximum marker from the next period's sync status
              // 取得本片历史周期的最后一个编号，该条记录也要重放。
              period_marker = next_sync_status[shard_id];
              // 明确为空表示无需派发该历史分片。
              if (period_marker.empty()) {
                // no metadata changes have occurred on this shard, skip it
                ldpp_dout(dpp, 10) << "RGWMetaSyncCR: skipping shard " << shard_id
                    << " with empty period marker" << dendl;
                continue;
              }
            }

            using ShardCR = RGWMetaSyncShardControlCR;
            // 控制器复制本片进度并接管本轮终点。
            auto cr = new ShardCR(sync_env, pool, period_id, realm_epoch,
                                  mdlog, shard_id, marker,
                                  std::move(period_marker), tn);     
            // 各片独立运行，避免等待某片时阻塞其他片派发。
            auto stack = spawn(cr, false);
            // 在锁内同时保留控制器和栈，供后续唤醒查找。
            shard_crs[shard_id] = RefPair{cr, stack};
          }
        }
        // wait for each shard to complete
        // 正常情况下只剩通告栈就结束等待，遇到错误提前转入回收。
        while (ret == 0 && num_spawned() > 1) {
          yield wait_for_child();
          // 收集已结束的分片栈并取出错误码。
          collect(&ret, nullptr);
        }
        // 等待其余分片结束，留下跨周期的通告栈。
        drain_all_but_stack(notify_stack.get());
        {
          // drop shard cr refs under lock
          // 与唤醒查找互斥，清掉本轮所有分片引用。
          std::lock_guard<std::mutex> lock(mutex);
          shard_crs.clear();
        }
        // 收集到错误时不切换到下一周期。
        if (ret < 0) {
          return set_cr_error(ret);
        }
        // advance to the next period
        // 正常退出分片等待要求存在下一周期，当前周期应持续轮询。
        ceph_assert(next);
        // 将历史游标移至刚才提供终点的周期。
        cursor = next;

        // write the updated sync info
        // 一起更新周期标识和域纪元，供下轮选取日志。
        sync_status.sync_info.period = cursor.get_period().get_id();
        sync_status.sync_info.realm_epoch = cursor.get_epoch();
        // 等待全局信息写入，此处未显式检查写回结果就进入下轮。
        yield call(new RGWSimpleRadosWriteCR<rgw_meta_sync_info>(dpp, sync_env->store,
                                                                 rgw_raw_obj(pool, sync_env->status_oid()),
                                                                 sync_status.sync_info));
      }
      // 通告栈取消语句位于无限循环之后，错误分支直接返回。
      notify_stack.get()->cancel();

      drain_all();
    }
    return 0;
  }

  // 将外部变更通知转给当前周期对应的分片控制器。
  void wakeup(int shard_id) {
    // 查找与唤醒都在锁内，避免同时清表释放引用。
    std::lock_guard<std::mutex> lock(mutex);
    auto iter = shard_crs.find(shard_id);
    // 未派发或已经回收的分片没有可唤醒任务。
    if (iter == shard_crs.end()) {
      return;
    }
    // 唤醒控制器所在栈，让等待中的任务有机会提前轮询。
    iter->second.first->wakeup();
  }
};

// 组装本实例长期使用的同步环境。
void RGWRemoteMetaLog::init_sync_env(RGWMetaSyncEnv *env) {
  // 复用外层日志上下文与存储入口。
  env->dpp = dpp;
  env->cct = store->ctx();
  env->store = store;
  // 绑定主区连接、本地异步队列和本实例的请求管理器。
  env->conn = conn;
  env->async_rados = async_rados;
  env->http_manager = &http_manager;
  // 错误日志器归本实例所有，跟踪器取自存储后端。
  env->error_logger = error_logger;
  env->sync_tracer = store->getRados()->get_sync_tracer();
}

// 为同步循环之外的调用者单独读取本地状态。
int RGWRemoteMetaLog::read_sync_status(const DoutPrefixProvider *dpp, rgw_meta_sync_status *sync_status)
{
  // 本区为主区时直接成功，调用方输出没有被填充。
  if (store->svc()->zone->is_meta_master()) {
    return 0;
  }
  // cannot run concurrently with run_sync(), so run in a separate manager
  // 独立调度器避免与正在执行同步的管理器并发运行。
  RGWCoroutinesManager crs(store->ctx(), store->getRados()->get_cr_registry());
  // 为本次查询分配配套的完成事件通道。
  RGWHTTPManager http_manager(store->ctx(), crs.get_completion_mgr());
  int ret = http_manager.start();
  // 请求管理器启动失败就不提交读取。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }
  // 复制环境后只替换本次查询的请求管理器。
  RGWMetaSyncEnv sync_env_local = sync_env;
  sync_env_local.http_manager = &http_manager;
  tn->log(20, "read sync status");
  // 运行到全局信息和分片游标读取结束。
  ret = crs.run(dpp, new RGWReadSyncStatusCoroutine(&sync_env_local, sync_status));
  // 返回读取结果前停止临时管理器。
  http_manager.stop();
  return ret;
}

// 按主区分片规模和本区当前周期显式初始化同步状态。
int RGWRemoteMetaLog::init_sync_status(const DoutPrefixProvider *dpp)
{
  // 主区无需初始化拉取进度。
  if (store->svc()->zone->is_meta_master()) {
    return 0;
  }

  rgw_mdlog_info mdlog_info;
  // 查询主区以确定分片数。
  int r = read_log_info(dpp, &mdlog_info);
  // 查询失败则不改写本地状态。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: fail to fetch master log info (r=" << r << ")" << dendl;
    return r;
  }

  rgw_meta_sync_info sync_info;
  // 使用主区公布的分片数分配初始进度。
  sync_info.num_shards = mdlog_info.num_shards;
  // 从本地历史取得当前周期，区别于远端最早保留周期。
  auto cursor = store->svc()->mdlog->get_period_history()->get_current();
  // 有有效周期时同时记录标识和纪元。
  if (cursor) {
    sync_info.period = cursor.get_period().get_id();
    sync_info.realm_epoch = cursor.get_epoch();
  }

  // 交给持全局租约的协程采集各分片增量起点。
  return run(dpp, new RGWInitSyncStatusCoroutine(&sync_env, sync_info));
}

// 将全局阶段信息写回本地日志池并返回写入结果。
int RGWRemoteMetaLog::store_sync_info(const DoutPrefixProvider *dpp, const rgw_meta_sync_info& sync_info)
{
  tn->log(20, "store sync info");
  // 运行完整对象写入，分片进度仍由各自的状态对象保存。
  return run(dpp, new RGWSimpleRadosWriteCR<rgw_meta_sync_info>(dpp, store,
                                                           rgw_raw_obj(store->svc()->zone->get_zone_params().log_pool, sync_env.status_oid()),
                                                           sync_info));
}

// return a cursor to the period at our sync position
// 根据已保存的周期和纪元恢复历史游标。
static RGWPeriodHistory::Cursor get_period_at(const DoutPrefixProvider *dpp,
                                              rgw::sal::RadosStore* store,
                                              const rgw_meta_sync_info& info,
					      optional_yield y, rgw::sal::ConfigStore* cfgstore)
{
  // 空周期返回无错误的空游标，调用方另查错误码。
  if (info.period.empty()) {
    // return an empty cursor with error=0
    return RGWPeriodHistory::Cursor{};
  }

  // look for an existing period in our history
  // 先按纪元在本地历史中定位。
  auto cursor = store->svc()->mdlog->get_period_history()->lookup(info.realm_epoch);
  // 命中后仍要核对标识，不能只凭纪元复用历史。
  if (cursor) {
    // verify that the period ids match
    auto& existing = cursor.get_period().get_id();
    // 相同纪元对应不同周期时返回冲突错误。
    if (existing != info.period) {
      ldpp_dout(dpp, -1) << "ERROR: sync status period=" << info.period
          << " does not match period=" << existing
          << " in history at realm epoch=" << info.realm_epoch << dendl;
      return RGWPeriodHistory::Cursor{-EEXIST};
    }
    return cursor;
  }

  // read the period from rados or pull it from the master
  RGWPeriod period;
  // 历史未命中时按标识从存储或主区补取周期。
  int r = store->svc()->mdlog->pull_period(dpp, info.period, period, y, cfgstore);
  // 将读取失败封装在游标中返回。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed to read period id "
        << info.period << ": " << cpp_strerror(r) << dendl;
    return RGWPeriodHistory::Cursor{r};
  }
  // attach the period to our history
  // 将补取的周期移入历史，建立后续遍历所需的关联。
  cursor = store->svc()->mdlog->get_period_history()->attach(dpp, std::move(period), y, cfgstore);
  // 接入失败时保留游标携带的错误供调用方检查。
  if (!cursor) {
    r = cursor.get_error();
    ldpp_dout(dpp, -1) << "ERROR: failed to read period history back to "
        << info.period << ": " << cpp_strerror(r) << dendl;
  }
  return cursor;
}

// 从区后台同步入口，先恢复阶段，再组织全量建表和分片重放。
int RGWRemoteMetaLog::run_sync(const DoutPrefixProvider *dpp, optional_yield y, rgw::sal::ConfigStore* cfgstore)
{
  // 主区不从自身复制元数据。
  if (store->svc()->zone->is_meta_master()) {
    return 0;
  }

  int r = 0;

  // get shard count and oldest log period from master
  rgw_mdlog_info mdlog_info;
  // 启动时循环等待主区提供日志概况。
  for (;;) {
    // 每次重新请求之前检查停止标志。
    if (going_down) {
      ldpp_dout(dpp, 1) << __func__ << "(): going down" << dendl;
      return 0;
    }
    // 获取分片数和最早可用的日志周期。
    r = read_log_info(dpp, &mdlog_info);
    // 主区不可达或尚无日志时允许持续重试。
    if (r == -EIO || r == -ENOENT) {
      // keep retrying if master isn't alive or hasn't initialized the log
      ldpp_dout(dpp, 10) << __func__ << "(): waiting for master.." << dendl;
      // 在线程中按秒退避，醒来后重新检查停止标志。
      backoff.backoff_sleep();
      continue;
    }
    // 离开可重试分支后清空此前的等待档位。
    backoff.reset();
    // 其余概况查询错误直接返回。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "ERROR: fail to fetch master log info (r=" << r << ")" << dendl;
      return r;
    }
    break;
  }

  rgw_meta_sync_status sync_status;
  // 初始化协程修改的是副本，每轮重新读取实际写回的状态。
  do {
    // 停止时不再发起新的初始化尝试。
    if (going_down) {
      ldpp_dout(dpp, 1) << __func__ << "(): going down" << dendl;
      return 0;
    }
    // 读取本区全局状态及已保存的分片位置。
    r = run(dpp, new RGWReadSyncStatusCoroutine(&sync_env, &sync_status));
    // 首次运行可缺少全局对象，其他错误不能忽略。
    if (r < 0 && r != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: failed to fetch sync status r=" << r << dendl;
      return r;
    }

    // 只有主区给出最早可用周期时才能比较历史范围。
    if (!mdlog_info.period.empty()) {
      // restart sync if the remote has a period, but:
      // a) our status does not, or
      // b) our sync period comes before the remote's oldest log period
      // 本地没有周期或落后于已保留的历史时，增量续读不再可靠。
      if (sync_status.sync_info.period.empty() ||
          sync_status.sync_info.realm_epoch < mdlog_info.realm_epoch) {
        // 回到初始化阶段，重新采集位置并构建全量索引。
        sync_status.sync_info.state = rgw_meta_sync_info::StateInit;
        string reason;
        if (sync_status.sync_info.period.empty()) {
          reason = "period is empty";
        } else {
          reason = SSTR("sync_info realm epoch is behind: " << sync_status.sync_info.realm_epoch << " < " << mdlog_info.realm_epoch);
        }
        tn->log(1, "initialize sync (reason: " + reason + ")");
        ldpp_dout(dpp, 1) << "epoch=" << sync_status.sync_info.realm_epoch
           << " in sync status comes before remote's oldest mdlog epoch="
           << mdlog_info.realm_epoch << ", restarting sync" << dendl;
      }
    }

    // 新建状态和历史断档都进入同一初始化流程。
    if (sync_status.sync_info.state == rgw_meta_sync_info::StateInit) {
      ldpp_dout(dpp, 20) << __func__ << "(): init" << dendl;
      // 重建时采用主区当前公布的分片数。
      sync_status.sync_info.num_shards = mdlog_info.num_shards;
      // 选择本区历史中的当前周期作为全量之后的增量起点。
      auto cursor = store->svc()->mdlog->get_period_history()->get_current();
      // 有当前周期时配对保存其标识与纪元。
      if (cursor) {
        // run full sync, then start incremental from the current period/epoch
        sync_status.sync_info.period = cursor.get_period().get_id();
        sync_status.sync_info.realm_epoch = cursor.get_epoch();
      }
      // 在全局租约下写入初始化信息和各片起点。
      r = run(dpp, new RGWInitSyncStatusCoroutine(&sync_env, sync_status.sync_info));
      // 初始化忙时先退避，下轮重读其他实例可能已写入的状态。
      if (r == -EBUSY) {
        backoff.backoff_sleep();
        continue;
      }
      // 非忙结果结束这一轮连续退避。
      backoff.reset();
      // 其他初始化错误交给调用方。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to init sync status r=" << r << dendl;
        return r;
      }
    }
  // 外层状态仍为初始值时继续读回，直到观察到阶段切换。
  } while (sync_status.sync_info.state == rgw_meta_sync_info::StateInit);

  // 后续任务按已保存的分片布局运行。
  auto num_shards = sync_status.sync_info.num_shards;
  // 两端分片数不一致时拒绝按错误布局派发。
  if (num_shards != mdlog_info.num_shards) {
    ldpp_dout(dpp, -1) << "ERROR: can't sync, mismatch between num shards, master num_shards=" << mdlog_info.num_shards << " local num_shards=" << num_shards << dendl;
    return -EINVAL;
  }

  // construct and start the bid manager for sync fairness
  // 使用控制池中的共享对象协调网关间的分片竞标。
  const auto& control_pool = store->svc()->zone->get_zone_params().control_pool;
  auto control_obj = rgw_raw_obj{control_pool, meta_sync_bids_oid};

  // 为所有元数据日志分片建立竞标管理器。
  auto bid_manager = rgw::sync_fairness::create_rados_bid_manager(
      store, control_obj, num_shards);
  // 先启动管理器再将借用指针交给协程。
  r = bid_manager->start();
  // 启动失败时不进入分片竞争。
  if (r < 0) {
    return r;
  }
  // 所有权留在本次运行的局部变量，环境只在运行期间借用。
  sync_env.bid_manager = bid_manager.get();

  RGWPeriodHistory::Cursor cursor;
  do {
    // 每轮重新读状态，建表退避期间其他网关可能已经推进阶段。
    r = run(dpp, new RGWReadSyncStatusCoroutine(&sync_env, &sync_status));
    // 除缺失外的读取错误均阻止继续派发。
    if (r < 0 && r != -ENOENT) {
      tn->log(0, SSTR("ERROR: failed to fetch sync status r=" << r));
      return r;
    }

    // 全局阶段只决定是否建表，具体分片仍各自选择全量或增量。
    switch ((rgw_meta_sync_info::SyncState)sync_status.sync_info.state) {
      // 需要建表时先枚举主区全部元数据键。
      case rgw_meta_sync_info::StateBuildingFullSyncMaps:
        tn->log(20, "building full sync maps");
        // 将各片索引总数写入同一份分片进度映射。
        r = run(dpp, new RGWFetchAllMetaCR(&sync_env, num_shards, sync_status.sync_markers, tn));
        // 忙或输入输出错误时退避，下一轮先重读阶段。
        if (r == -EBUSY || r == -EIO) {
          backoff.backoff_sleep();
          continue;
        }
        // 其他结果结束建表退避。
        backoff.reset();
        // 建表未成功时不能写入同步阶段。
        if (r < 0) {
          tn->log(0, SSTR("ERROR: failed to fetch all metadata keys (r=" << r << ")"));
          return r;
        }

        // 建表成功后将全局阶段改为可派发分片。
        sync_status.sync_info.state = rgw_meta_sync_info::StateSync;
        // 写回阶段后直接进入下方同步分支。
        r = store_sync_info(dpp, sync_status.sync_info);
        // 写回失败时不启动周期同步。
        if (r < 0) {
          tn->log(0, SSTR("ERROR: failed to update sync status (r=" << r << ")"));
          return r;
        }
        // 已经建好索引的实例从这里恢复。
        /* fall through */
      case rgw_meta_sync_info::StateSync:
        tn->log(20, "sync");
        // find our position in the period history (if any)
        // 用全局进度定位历史周期，必要时补取缺失周期。
        cursor = get_period_at(dpp, store, sync_status.sync_info, y, cfgstore);
        // 空游标也可能无错误，需单独检查其错误码。
        r = cursor.get_error();
        // 历史冲突或补取失败时停止本次同步。
        if (r < 0) {
          return r;
        }
          // 保存周期协程入口，供通知路径按分片唤醒。
          meta_sync_cr = new RGWMetaSyncCR(&sync_env, cursor, sync_status, tn);
          // 运行周期调度器，当前周期的分片通常持续轮询。
          r = run(dpp, meta_sync_cr);
	        // 周期任务返回负值时结束本次运行。
	        if (r < 0) {
	          tn->log(0, "ERROR: failed to fetch all metadata keys");
	          return r;
        }
        break;
      // 未识别的阶段不能决定恢复路径，按输入输出错误返回。
      default:
        tn->log(0, "ERROR: bad sync state!");
        return -EIO;
    }
  // 一轮结束后检查是否还应继续运行。
  } while (!going_down);

  return 0;
}

// 将外部变更提示转发到周期协程。
void RGWRemoteMetaLog::wakeup(int shard_id)
{
  // 尚无周期协程时直接忽略通知。
  if (!meta_sync_cr) {
    return;
  }
  // 按分片号查找控制器，通知本身不改变游标。
  meta_sync_cr->wakeup(shard_id);
}

// 逐页查本地日志尾、向主区续读并异步追加。
int RGWCloneMetaLogCoroutine::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 满页后重新查询本地日志头，以它确定下一轮起点。
    do {
      yield {
        ldpp_dout(dpp, 20) << __func__ << ": shard_id=" << shard_id << ": init request" << dendl;
        // 初始化本页响应，避免沿用上页记录。
        return state_init();
      }
      yield {
        ldpp_dout(dpp, 20) << __func__ << ": shard_id=" << shard_id << ": reading shard status" << dendl;
        // 提交本地日志头读取并等待回调。
        return state_read_shard_status();
      }
      yield {
        ldpp_dout(dpp, 20) << __func__ << ": shard_id=" << shard_id << ": reading shard status complete" << dendl;
        // 从回调保存的分片信息恢复起点。
        return state_read_shard_status_complete();
      }

      static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
      // 同一页的远端读取最多尝试二十次。
      for (tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
        yield {
          ldpp_dout(dpp, 20) << __func__ << ": shard_id=" << shard_id << ": sending rest request" << dendl;
          // 发起与本地周期及分片匹配的日志请求。
          return state_send_rest_request(dpp);
        }
        yield {
          ldpp_dout(dpp, 20) << __func__ << ": shard_id=" << shard_id << ": receiving rest response" << dendl;
          // 接收本页，空页可直接结束克隆。
          return state_receive_rest_response();
        }

        // 仅在内部错误且仍有尝试次数时重发本页。
        if (op_ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
          ldout(cct, 20) << __func__ << ": request IO error. retries=" << tries << dendl;
          continue;
        // 耗尽重试次数后把接收错误交给分片协程。
        } else if (op_ret < 0) {
          return set_cr_error(op_ret);
        }
        break;
      }

      yield {
        ldpp_dout(dpp, 20) << __func__ << ": shard_id=" << shard_id << ": storing mdlog entries" << dendl;
        // 将非空页追加至本地日志，挂起到写入通知到达。
        return state_store_mdlog_entries();
      }
    // 本页达到条数上限才再探测下一页。
    } while (truncated);
    yield {
      ldpp_dout(dpp, 20) << __func__ << ": shard_id=" << shard_id << ": storing mdlog entries complete" << dendl;
      // 最后一批收到通知后结束本次克隆。
      return state_store_mdlog_entries_complete();
    }
  }

  return 0;
}

// 重置分页结果，不清除已缓存的本地日志头。
int RGWCloneMetaLogCoroutine::state_init()
{
  data = rgw_mdlog_shard_data();

  return 0;
}

// 异步查询本地已克隆到的位置。
int RGWCloneMetaLogCoroutine::state_read_shard_status()
{
  // 新完成对象自带初始引用，接管时不额外递增。
  const bool add_ref = false; // default constructs with refs=1

  // 回调捕获当前协程，析构时通过取消解除关联。
  completion.reset(new RGWMetadataLogInfoCompletion(
    [this](int ret, const cls::log::header& header) {
      // 回调错误不直接传给协程，失败时保留已有分片信息。
      if (ret < 0) {
        // 本地日志尚不存在时不输出读取错误。
        if (ret != -ENOENT) {
          ldpp_dout(sync_env->dpp, 1) << "ERROR: failed to read mdlog info with "
                                      << cpp_strerror(ret) << dendl;
        }
      } else {
        // 读头成功后保存最大编号及时间。
        shard_info.marker = header.max_marker;
        shard_info.last_update = header.max_time;
      }
      // wake up parent stack
      // 无论读取成功与否，都通知当前栈恢复执行。
      io_complete();
    }), add_ref);

  // 查询会为回调另持一份引用，正常完成时由回调释放。
  int ret = mdlog->get_info_async(sync_env->dpp, shard_id, completion.get());
  // 提交失败直接结束协程，与回调阶段失败的处理不同。
  if (ret < 0) {
    ldpp_dout(sync_env->dpp, 0) << "ERROR: mdlog->get_info_async() returned ret=" << ret << dendl;
    return set_cr_error(ret);
  }

  // 提交成功后等回调发出完成事件。
  return io_block(0);
}

// 从已完成的本地查头操作取得远端查询起点。
int RGWCloneMetaLogCoroutine::state_read_shard_status_complete()
{
  // 释放协程保存的完成对象引用。
  completion.reset();

  ldpp_dout(sync_env->dpp, 20) << "shard_id=" << shard_id << " marker=" << shard_info.marker << " last_update=" << shard_info.last_update << dendl;

  // 用本地日志尾覆盖构造时传入的位置，避免直接按应用进度拉取。
  marker = shard_info.marker;

  return 0;
}

// 以本地克隆进度为起点向主区申请一页日志。
int RGWCloneMetaLogCoroutine::state_send_rest_request(const DoutPrefixProvider *dpp)
{
  RGWRESTConn *conn = sync_env->conn;

  char buf[32];
  // 将分片号和单页限额转换为查询参数。
  snprintf(buf, sizeof(buf), "%d", shard_id);

  char max_entries_buf[32];
  snprintf(max_entries_buf, sizeof(max_entries_buf), "%d", max_entries);

  // 空起点使用空参数名，从可用日志开头查询。
  const char *marker_key = (marker.empty() ? "" : "marker");

  // 同一周期和分片内才可比较这些日志编号。
  rgw_http_param_pair pairs[] = { { "type", "metadata" },
                                  { "id", buf },
                                  { "period", period.c_str() },
                                  { "max-entries", max_entries_buf },
                                  { marker_key, marker.c_str() },
                                  { NULL, NULL } };

  // 在共享请求管理器上创建本次读取。
  http_op = new RGWRESTReadResource(conn, "/admin/log", pairs, NULL, sync_env->http_manager);

  // 先绑定完成事件，随后提交异步读取。
  init_new_io(http_op);

  int ret = http_op->aio_read(dpp);
  // 提交失败无需等待回调，立即归还请求引用。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to fetch mdlog data" << dendl;
    log_error() << "failed to send http operation: " << http_op->to_str() << " ret=" << ret << std::endl;
    http_op->put();
    // 清空指针以免析构再次释放。
    http_op = NULL;
    return set_cr_error(ret);
  }

  // 当前栈等待远端请求完成。
  return io_block(0);
}

// 接收主区日志并计算克隆输出位置与翻页条件。
int RGWCloneMetaLogCoroutine::state_receive_rest_response()
{
  // 保存响应结果以便外层判断能否重试。
  op_ret = http_op->wait(sync_env->dpp, &data, null_yield);
  // 除内部错误外的负值在此直接终止，包含远端缺失。
  if (op_ret < 0 && op_ret != -ERR_INTERNAL_ERROR) {
    error_stream << "http operation failed: " << http_op->to_str() << " status=" << http_op->get_http_status() << std::endl;
    ldpp_dout(sync_env->dpp, 5) << "failed to wait for op, ret=" << op_ret << dendl;
    // 错误路径释放请求并清空成员指针。
    http_op->put();
    http_op = NULL;
    return set_cr_error(op_ret);
  }
  // 正常响应和可重试错误也都结束本次请求的引用。
  http_op->put();
  http_op = NULL;

  // 暂不结束协程，交由外层检查剩余尝试次数。
  if (op_ret == -ERR_INTERNAL_ERROR) {
    return 0;
  }

  ldpp_dout(sync_env->dpp, 20) << "remote mdlog, shard_id=" << shard_id << " num of shard entries: " << data.entries.size() << dendl;

  // 用实际条数是否填满一页判断续读，不采用响应里的截断标志。
  truncated = ((int)data.entries.size() == max_entries);

  // 空页无需追加，直接返回本地日志头位置。
  if (data.entries.empty()) {
    // 调用方未提供输出指针时只需结束协程。
    if (new_marker) {
      *new_marker = marker;
    }
    return set_cr_done();
  }

  // 非空页先报告末条编号，此时本地追加还没有提交。
  if (new_marker) {
    *new_marker = data.entries.back().id;
  }

  return 0;
}


// 保留源记录标识和时间，将一页元数据日志转换为本地追加请求。
int RGWCloneMetaLogCoroutine::state_store_mdlog_entries()
{
  vector<cls::log::entry> dest_entries;

  vector<rgw_mdlog_entry>::iterator iter;
  // 按响应顺序转换每条日志。
  for (iter = data.entries.begin(); iter != data.entries.end(); ++iter) {
    rgw_mdlog_entry& entry = *iter;
    ldpp_dout(sync_env->dpp, 20) << "entry: name=" << entry.name << dendl;

    cls::log::entry dest_entry;
    // 保留主区编号、类别、名称与原始时间，供本地重放定位。
    dest_entry.id = entry.id;
    dest_entry.section = entry.section;
    dest_entry.name = entry.name;
    dest_entry.timestamp = entry.timestamp;
  
    // 将操作状态等负载重新编码为本地日志格式。
    encode(entry.log_data, dest_entry.data);

    // 组成本次批量追加的记录向量。
    dest_entries.push_back(dest_entry);

    // 遍历结束时内部位置指向本页最后一条。
    marker = entry.id;
  }

  // 由当前栈创建通知器，供异步写完成时唤醒。
  RGWAioCompletionNotifier *cn = stack->create_completion_notifier();

  // 向同一分片提交批量追加，返回值只反映提交阶段。
  int ret = mdlog->store_entries_in_shard(sync_env->dpp, dest_entries, shard_id, cn->completion());
  // 提交失败时没有后续回调接手，立即释放通知器并上报。
  if (ret < 0) {
    cn->put();
    ldpp_dout(sync_env->dpp, 10) << "failed to store md log entries shard_id=" << shard_id << " ret=" << ret << dendl;
    return set_cr_error(ret);
  }
  // 等待完成通知，后续路径未读取本次异步写的最终返回码。
  return io_block(0);
}

// 末批通知到达后结束克隆，元数据应用仍由分片协程另行执行。
int RGWCloneMetaLogCoroutine::state_store_mdlog_entries_complete()
{
  return set_cr_done();
}

// 从跨区状态响应恢复全局阶段与周期信息。
void rgw_meta_sync_info::decode_json(JSONObj *obj)
{
  string s;
  // 全局阶段在协议中使用字符串。
  JSONDecoder::decode_json("status", s, obj);
  // 仅识别下列三种阶段，未知文本不会在此改写原值。
  if (s == "init") {
    state = StateInit;
  // 建表阶段仍需生成全量索引。
  } else if (s == "building-full-sync-maps") {
    state = StateBuildingFullSyncMaps;
  // 同步阶段由各分片状态决定如何继续。
  } else if (s == "sync") {
    state = StateSync;
  }
  // 分片数限定进度范围，周期与纪元定位历史。
  JSONDecoder::decode_json("num_shards", num_shards, obj);
  JSONDecoder::decode_json("period", period, obj);
  JSONDecoder::decode_json("realm_epoch", realm_epoch, obj);
}

// 将全局同步信息编码为对端可读取的状态响应。
void rgw_meta_sync_info::dump(Formatter *f) const
{
  string s;
  // 按约定的字符串表示全局阶段。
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
  // 无法识别的内部状态以未知文本输出。
  default:
    s = "unknown";
    break;
  }
  // 与分片游标分开传递全局阶段及周期范围。
  encode_json("status", s, f);
  encode_json("num_shards", num_shards, f);
  encode_json("period", period, f);
  encode_json("realm_epoch", realm_epoch, f);
}


// 恢复单片状态，区分全量扫描位置和下一阶段起点。
void rgw_meta_sync_marker::decode_json(JSONObj *obj)
{
  int s;
  // 分片阶段以数值传输，区别于全局阶段字符串。
  JSONDecoder::decode_json("state", s, obj);
  state = s;
  // 当前游标和全量结束后的增量起点分别保存。
  JSONDecoder::decode_json("marker", marker, obj);
  JSONDecoder::decode_json("next_step_marker", next_step_marker, obj);
  // 全量总数与已扫描序号用于表示分片进度。
  JSONDecoder::decode_json("total_entries", total_entries, obj);
  JSONDecoder::decode_json("pos", pos, obj);
  utime_t ut;
  // 将协议时间还原为日志记录使用的实时时间。
  JSONDecoder::decode_json("timestamp", ut, obj);
  timestamp = ut.to_real_time();
  // 纪元用于判断当前游标能否在目标周期复用。
  JSONDecoder::decode_json("realm_epoch", realm_epoch, obj);
}

// 按对端解析格式输出分片阶段、位置和时间。
void rgw_meta_sync_marker::dump(Formatter *f) const
{
  // 分片状态保留整数表示。
  encode_json("state", (int)state, f);
  encode_json("marker", marker, f);
  // 同时携带预留的增量起点和全量进度。
  encode_json("next_step_marker", next_step_marker, f);
  encode_json("total_entries", total_entries, f);
  encode_json("pos", pos, f);
  // 时间转为协议类型，并附带位置所属的域纪元。
  encode_json("timestamp", utime_t(timestamp), f);
  encode_json("realm_epoch", realm_epoch, f);
}

// 将远端全局信息与按分片编号组织的进度合并到同一状态对象。
void rgw_meta_sync_status::decode_json(JSONObj *obj)
{
  // 先解析全局周期，再解析各分片位置。
  JSONDecoder::decode_json("info", sync_info, obj);
  JSONDecoder::decode_json("markers", sync_markers, obj);
}

// 供对端读取并比较各区同步进度，日志裁剪也使用这两组字段。
void rgw_meta_sync_status::dump(Formatter *f) const {
  encode_json("info", sync_info, f);
  encode_json("markers", sync_markers, f);
}

void rgw_sync_error_info::dump(Formatter *f) const {
  encode_json("source_zone", source_zone, f);
  encode_json("error_code", error_code, f);
  encode_json("message", message, f);
}
