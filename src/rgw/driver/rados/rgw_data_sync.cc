// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_data_sync.h"

#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "common/ceph_json.h"
#include "common/RefCountedObj.h"
#include "common/WorkQueue.h"
#include "common/Throttle.h"
#include "common/errno.h"
#include "common/perf_counters_key.h"
#include "common/split.h"

#include "rgw_common.h"
#include "rgw_zone.h"
#include "rgw_sync.h"
#include "rgw_rest_conn.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"
#include "rgw_cr_tools.h"
#include "rgw_http_client.h"
#include "rgw_bucket.h"
#include "rgw_bucket_sync.h"
#include "rgw_bucket_sync_cache.h"
#include "rgw_datalog.h"
#include "rgw_metadata.h"
#include "rgw_sync_counters.h"
#include "rgw_sync_error_repo.h"
#include "rgw_sync_module.h"
#include "rgw_sal.h"

#include "cls/lock/cls_lock_client.h"
#include "cls/rgw/cls_rgw_client.h"

#include "services/svc_zone.h"
#include "services/svc_sync_modules.h"

#include "include/common_fwd.h"
#include "include/random.h"
#include "include/timegm.h"

#include <boost/asio/yield.hpp>
#include <charconv>
#include <shared_mutex> // for std::shared_lock
#include <string_view>

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "data sync: ")

using namespace std;

// 总状态按源区隔离，记录同步实例、分片数和所处阶段。
static const string datalog_sync_status_oid_prefix = "datalog.sync-status";
// 每个数据日志分片独立保存进度，重试集合另加后缀。
static const string datalog_sync_status_shard_prefix = "datalog.sync-status.shard";
// 全量索引按源区和日志分片存放桶实例入口。
static const string datalog_sync_full_sync_index_prefix = "data.full-sync.index";
// 整桶扫描和逐分片增量回放使用不同的状态对象。
static const string bucket_full_status_oid_prefix = "bucket.full-sync-status";
static const string bucket_status_oid_prefix = "bucket.sync-status";
// 对象级状态沿用分片前缀，后面还会附加对象名和实例。
static const string object_status_oid_prefix = "bucket.sync-status";

// 各同步工作者通过同一竞标对象协调分片分工。
static const string data_sync_bids_oid = "data-sync-bids";

// 源端接口沿用对象数的字段名，接收端用它确定日志分片数。
void rgw_datalog_info::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("num_objects", num_shards, obj);
}

void rgw_datalog_entry::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("key", key, obj);
  utime_t ut;
  JSONDecoder::decode_json("timestamp", ut, obj);
  timestamp = ut.to_real_time();
}

void rgw_datalog_shard_data::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("marker", marker, obj);
  JSONDecoder::decode_json("truncated", truncated, obj);
  JSONDecoder::decode_json("entries", entries, obj);
};

// print a bucket shard with [gen]
// 为桶分片附加索引代号，使同一分片跨代时可区分。
std::string to_string(const rgw_bucket_shard& bs, std::optional<uint64_t> gen)
{
  constexpr auto digits10 = std::numeric_limits<uint64_t>::digits10;
  constexpr auto reserve = 2 + digits10; // [value]
  // 生成桶实例和分片键时预留方括号与代号的空间。
  auto str = bs.get_key('/', ':', ':', reserve);
  str.append(1, '[');
  // 日志显示时缺省代号也写成零，重试键的二进制编码仍区分两者。
  str.append(std::to_string(gen.value_or(0)));
  str.append(1, ']');
  return str;
}

// 并发恢复一组本地数据日志游标，子任务由收集器统一回收。
class RGWReadDataSyncStatusMarkersCR : public RGWShardCollectCR {
  // 每批最多让十六个分片读请求同时在途。
  static constexpr int MAX_CONCURRENT_SHARDS = 16;

  // 从同步上下文取得源区，从环境取得本地日志池。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *env;
  // 总状态决定读取范围，分片号始终指向下一次派发位置。
  const int num_shards;
  int shard_id{0};;

  // 调用方持有游标和版本槽，同一分片的两项结果必须配对。
  map<uint32_t, rgw_data_sync_marker>& markers;
  std::vector<RGWObjVersionTracker>& objvs;

  // 收集器遇错仍继续派发，收齐后返回最后一个未忽略的负值。
  int handle_result(int r) override {
    // 允许分片对象尚未建立，不能据此判定整个源区未初始化。
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to read data sync status: "
          << cpp_strerror(r) << dendl;
    }
    // 其余读错交给上层，防止拿部分结果启动回放。
    return r;
  }
 public:
  // 借用父协程准备的结果容器，限制并发而保留全部分片槽。
  RGWReadDataSyncStatusMarkersCR(RGWDataSyncCtx *sc, int num_shards,
                                 map<uint32_t, rgw_data_sync_marker>& markers,
                                 std::vector<RGWObjVersionTracker>& objvs)
    : RGWShardCollectCR(sc->cct, MAX_CONCURRENT_SHARDS),
      sc(sc), env(sc->env), num_shards(num_shards), markers(markers), objvs(objvs)
  {}
  // 每次只派发一个分片，返回假表示已无新任务。
  bool spawn_next() override;
};

// 按连续分片号安排读取，派发完成后仍须等收集器回收子任务。
bool RGWReadDataSyncStatusMarkersCR::spawn_next()
{
  // 到达分片数后不能再访问版本数组。
  if (shard_id >= num_shards) {
    return false;
  }
  using CR = RGWSimpleRadosReadCR<rgw_data_sync_marker>;
  // 按源区和分片定位本地对象，读完成时若对象缺失就填入默认游标。
  spawn(new CR(env->dpp, env->driver,
               rgw_raw_obj(env->svc->zone->get_zone_params().log_pool, RGWDataSyncStatusManager::shard_obj_name(sc->source_zone, shard_id)),
               // 游标和读版本共用分片下标，后续建表回写时按此版本检查冲突。
               &markers[shard_id], true, &objvs[shard_id]),
        false);
  // 派发后立即换槽，不能让并发读取覆盖同一结果。
  shard_id++;
  return true;
}

class RGWReadDataSyncRecoveringShardsCR : public RGWShardCollectCR {
  static constexpr int MAX_CONCURRENT_SHARDS = 16;

  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *env;

  uint64_t max_entries;
  int num_shards;
  int shard_id{0};

  string marker;
  std::vector<RGWRadosGetOmapKeysCR::ResultPtr>& omapkeys;

  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to list recovering data sync: "
          << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  RGWReadDataSyncRecoveringShardsCR(RGWDataSyncCtx *sc, uint64_t _max_entries, int _num_shards,
                                    std::vector<RGWRadosGetOmapKeysCR::ResultPtr>& omapkeys)
    : RGWShardCollectCR(sc->cct, MAX_CONCURRENT_SHARDS), sc(sc), env(sc->env),
      max_entries(_max_entries), num_shards(_num_shards), omapkeys(omapkeys)
  {}
  bool spawn_next() override;
};

bool RGWReadDataSyncRecoveringShardsCR::spawn_next()
{
  if (shard_id >= num_shards)
    return false;
 
  string error_oid = RGWDataSyncStatusManager::shard_obj_name(sc->source_zone, shard_id) + ".retry";
  auto& shard_keys = omapkeys[shard_id];
  shard_keys = std::make_shared<RGWRadosGetOmapKeysCR::Result>();
  spawn(new RGWRadosGetOmapKeysCR(env->driver, rgw_raw_obj(env->svc->zone->get_zone_params().log_pool, error_oid),
                                  marker, max_entries, shard_keys), false);

  ++shard_id;
  return true;
}

// 先恢复源区总状态，再依其分片数读取各自的同步进度。
class RGWReadDataSyncStatusCoroutine : public RGWCoroutine {
  // 源区决定对象名，环境提供日志池与存储驱动。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  // 将阶段和分片游标写入调用方持有的同一份状态。
  rgw_data_sync_status *sync_status;
  // 总对象版本与分片版本分开跟踪，不能互作写入条件。
  RGWObjVersionTracker* objv_tracker;
  std::vector<RGWObjVersionTracker>& objvs;

public:
  // 版本容器随调用方跨越两轮异步读取。
  RGWReadDataSyncStatusCoroutine(RGWDataSyncCtx *_sc,
                                 rgw_data_sync_status *_status,
                                 RGWObjVersionTracker* objv_tracker,
                                 std::vector<RGWObjVersionTracker>& objvs)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(sc->env), sync_status(_status),
      objv_tracker(objv_tracker), objvs(objvs)
  {}
  // 只有两级读取均通过才向调用方报告完成。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 读取总对象失败时保留原错误，让控制器区分首次启动和读故障。
int RGWReadDataSyncStatusCoroutine::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // read sync info
    using ReadInfoCR = RGWSimpleRadosReadCR<rgw_data_sync_info>;
    yield {
      // 总状态缺失必须上报，否则默认分片数会掩盖初始化需求。
      bool empty_on_enoent = false; // fail on ENOENT
      // 读取总状态并为之后的阶段切换保留版本。
      call(new ReadInfoCR(dpp, sync_env->driver,
                          rgw_raw_obj(sync_env->svc->zone->get_zone_params().log_pool, RGWDataSyncStatusManager::sync_status_oid(sc->source_zone)),
                          &sync_status->sync_info, empty_on_enoent, objv_tracker));
    }
    // 总状态不可信时停止，不派发分片请求。
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "failed to read sync status info with "
          << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }
    // read shard markers
    // 派发前一次分配全部版本槽，避免扩容使子协程持有的地址失效。
    objvs.resize(sync_status->sync_info.num_shards);
    using ReadMarkersCR = RGWReadDataSyncStatusMarkersCR;
    // 等待分片收集器完成后再允许调用方使用游标。
    yield call(new ReadMarkersCR(sc, sync_status->sync_info.num_shards,
                                 sync_status->sync_markers, objvs));
    // 分片读取失败时不能把已有的部分游标当作完整结果。
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "failed to read sync status markers with "
          << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }
    return set_cr_done();
  }
  return 0;
}

// 初始化全量扫描前，向源区查询单个数据日志分片的尾部位置。
class RGWReadRemoteDataLogShardInfoCR : public RGWCoroutine {
  // 上下文选定远端连接，环境提供异步请求管理器。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  // 每轮请求持有一个引用，发送失败或收取响应后释放。
  RGWRESTReadResource *http_op;

  // 请求的分片号对应父协程分配的结果槽。
  int shard_id;
  RGWDataChangesLogInfo *shard_info;

  // 尝试次数和完成码跨越异步等待保存。
  int tries{0};
  int op_ret{0};

public:
  // 绑定本次查询的分片及其尾标输出位置。
  RGWReadRemoteDataLogShardInfoCR(RGWDataSyncCtx *_sc,
                                  int _shard_id, RGWDataChangesLogInfo *_shard_info) : RGWCoroutine(_sc->cct),
                                                      sc(_sc),
                                                      sync_env(_sc->env),
                                                      http_op(NULL),
                                                      shard_id(_shard_id),
                                                      shard_info(_shard_info) {
  }

  // 每轮重新创建请求，只有指定的远端内部错误进入下一轮。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
      // 上限包含首次请求在内共二十次。
      for (tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
        ldpp_dout(dpp, 20) << "read remote datalog shard info. shard_id=" << shard_id << " retries=" << tries << dendl;

        yield {
          char buf[16];
          snprintf(buf, sizeof(buf), "%d", shard_id);
          // 用分片号和信息查询标志取得尾标，无需下载日志条目。
          rgw_http_param_pair pairs[] = { { "type" , "data" },
                                          { "id", buf },
                                          { "info" , NULL },
                                          { NULL, NULL } };

          string p = "/admin/log/";

          // 将这次读取交给源区连接对应的异步管理器。
          http_op = new RGWRESTReadResource(sc->conn, p, pairs, NULL, sync_env->http_manager);

          // 在发送前关联完成通知，避免错过快速返回。
          init_new_io(http_op);

          // 提交失败时没有可等待的响应，直接释放请求并上报。
          int ret = http_op->aio_read(dpp);
          if (ret < 0) {
            ldpp_dout(dpp, 0) << "ERROR: failed to read from " << p << dendl;
            log_error() << "failed to send http operation: " << http_op->to_str() << " ret=" << ret << std::endl;
            http_op->put();
            return set_cr_error(ret);
          }

          // 暂停当前协程，待请求完成通知唤醒。
          return io_block(0);
        }
        yield {
          // 将响应解码到分片槽，随后释放本轮请求引用。
          op_ret = http_op->wait(dpp, shard_info, null_yield);
          http_op->put();
        }

        if (op_ret < 0) {
          // 仅在还有尝试次数时重发内部错误，其他错误原样返回。
          if (op_ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
            ldpp_dout(dpp, 20) << "failed to fetch remote datalog shard info. retry. shard_id=" << shard_id << dendl;
            continue;
          } else {
            return set_cr_error(op_ret);
          }
        }
        return set_cr_done();
      }
    }
    return 0;
  }
};

// 一页源端数据日志同时携带续读位置和远端更新时间。
struct read_remote_data_log_response {
  // 下一次列举使用服务端返回的位置，截断标志决定是否立即续读。
  string marker;
  bool truncated;
  // 每条记录指向待检查的桶分片，更新时间另用于判断追平进度。
  vector<rgw_data_change_log_entry> entries;
  real_time last_update;

  read_remote_data_log_response() : truncated(false) {}

  // 从同一响应解析分页信息和记录，供成功路径整体移交。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("marker", marker, obj);
    JSONDecoder::decode_json("truncated", truncated, obj);
    JSONDecoder::decode_json("last_update", last_update, obj);
    JSONDecoder::decode_json("entries", entries, obj);
  };
};

// 从指定数据日志位置取一页变更，供增量协程调度桶同步。
class RGWReadRemoteDataLogShardCR : public RGWCoroutine {
  // 从上下文借用源区连接和同步环境。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  // 每次重试重新分配请求，等待结束后归还引用。
  RGWRESTReadResource *http_op = nullptr;

  // 输入位置由父协程维持，输出位置可以指向同一字符串。
  int shard_id;
  const std::string& marker;
  string *pnext_marker;
  // 父协程提供本页记录、续页标志和源端更新时间的存储。
  vector<rgw_data_change_log_entry> *entries;
  bool *truncated;
  real_time *last_update;

  // 暂存解码结果，失败时不发布半页数据。
  read_remote_data_log_response response;
  std::optional<TOPNSPC::common::PerfGuard> timer;

  // 记录当前尝试和异步完成结果，恢复执行后决定是否重发。
  int tries{0};
  int op_ret{0};

public:
  // 将分片、起点和各输出槽绑定到一次分页读取。
  RGWReadRemoteDataLogShardCR(RGWDataSyncCtx *_sc, int _shard_id,
                              const std::string& marker, string *pnext_marker,
                              vector<rgw_data_change_log_entry> *_entries,
                              bool *_truncated, real_time *_last_update)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      shard_id(_shard_id), marker(marker), pnext_marker(pnext_marker),
      entries(_entries), truncated(_truncated), last_update(_last_update) {
  }

  // 在成功解码前保持原有读取位置，以便重试同一页。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
      // 每页最多尝试二十次，翻页后由新协程重新计数。
      for (tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
        ldpp_dout(dpp, 20) << "read remote datalog shard. shard_id=" << shard_id << " retries=" << tries << dendl;

        yield {
          char buf[16];
          snprintf(buf, sizeof(buf), "%d", shard_id);
          // 请求额外信息以取得日志条目及源端进度。
          rgw_http_param_pair pairs[] = { { "type" , "data" },
                                          { "id", buf },
                                          { "marker", marker.c_str() },
                                          { "extra-info", "true" },
                                          { NULL, NULL } };

          string p = "/admin/log/";

          // 为当前起点新建请求并先登记完成通知。
          http_op = new RGWRESTReadResource(sc->conn, p, pairs, NULL, sync_env->http_manager);

          init_new_io(http_op);

          if (sync_env->counters) {
            timer.emplace(sync_env->counters, sync_counters::l_poll);
          }
          // 发送失败直接结束，不能进入等待响应的重试分支。
          int ret = http_op->aio_read(dpp);
          if (ret < 0) {
            ldpp_dout(dpp, 0) << "ERROR: failed to read from " << p << dendl;
            log_error() << "failed to send http operation: " << http_op->to_str() << " ret=" << ret << std::endl;
            if (sync_env->counters) {
              sync_env->counters->inc(sync_counters::l_poll_err);
            }
            // 未成功提交也要释放构造时取得的引用。
            http_op->put();
            return set_cr_error(ret);
          }

          // 等待异步完成，此时尚未改变调用方游标。
          return io_block(0);
        }
        yield {
          timer.reset();
          // 取回并解码响应后释放请求，重试时不再复用它。
          op_ret = http_op->wait(dpp, &response, null_yield);
          http_op->put();
        }

        if (op_ret < 0) {
          // 剩余次数只用于远端内部错误，缺失分片由上层解释。
          if (op_ret == -ERR_INTERNAL_ERROR && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
            ldpp_dout(dpp, 20) << "failed to read remote datalog shard. retry. shard_id=" << shard_id << dendl;
            continue;
          } else {
            if (sync_env->counters && op_ret != -ENOENT) {
              sync_env->counters->inc(sync_counters::l_poll_err);
            }
            return set_cr_error(op_ret);
          }
        }

        // 交换容器把整页记录交给父协程，避免逐条复制。
        entries->clear();
        entries->swap(response.entries);
        // 这里更新的是读取位置，持久进度仍取决于条目完成顺序。
        *pnext_marker = response.marker;
        *truncated = response.truncated;
        *last_update = response.last_update;
        return set_cr_done();
      }
    }
    return 0;
  }
};

class RGWReadRemoteDataLogInfoCR : public RGWShardCollectCR {
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  int num_shards;
  map<int, RGWDataChangesLogInfo> *datalog_info;

  int shard_id;
#define READ_DATALOG_MAX_CONCURRENT 10

  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to fetch remote datalog info: "
          << cpp_strerror(r) << dendl;
    }
    return r;
  }
public:
  RGWReadRemoteDataLogInfoCR(RGWDataSyncCtx *_sc,
                     int _num_shards,
                     map<int, RGWDataChangesLogInfo> *_datalog_info) : RGWShardCollectCR(_sc->cct, READ_DATALOG_MAX_CONCURRENT),
                                                                 sc(_sc), sync_env(_sc->env), num_shards(_num_shards),
                                                                 datalog_info(_datalog_info), shard_id(0) {}
  bool spawn_next() override;
};

bool RGWReadRemoteDataLogInfoCR::spawn_next() {
  if (shard_id >= num_shards) {
    return false;
  }
  spawn(new RGWReadRemoteDataLogShardInfoCR(sc, shard_id, &(*datalog_info)[shard_id]), false);
  shard_id++;
  return true;
}

class RGWListRemoteDataLogShardCR : public RGWSimpleCoroutine {
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;

  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  RGWRESTReadResource *http_op;

  int shard_id;
  string marker;
  uint32_t max_entries;
  rgw_datalog_shard_data *result;

public:
  RGWListRemoteDataLogShardCR(RGWDataSyncCtx *sc, int _shard_id,
                              const string& _marker, uint32_t _max_entries,
                              rgw_datalog_shard_data *_result)
    : RGWSimpleCoroutine(sc->cct, NUM_ENPOINT_IOERROR_RETRIES), sc(sc), sync_env(sc->env), http_op(NULL),
      shard_id(_shard_id), marker(_marker), max_entries(_max_entries), result(_result) {}

  int send_request(const DoutPrefixProvider *dpp) override {
    RGWRESTConn *conn = sc->conn;

    char buf[32];
    snprintf(buf, sizeof(buf), "%d", shard_id);

    char max_entries_buf[32];
    snprintf(max_entries_buf, sizeof(max_entries_buf), "%d", (int)max_entries);

    const char *marker_key = (marker.empty() ? "" : "marker");

    rgw_http_param_pair pairs[] = { { "type", "data" },
      { "id", buf },
      { "max-entries", max_entries_buf },
      { marker_key, marker.c_str() },
      { NULL, NULL } };

    string p = "/admin/log/";

    http_op = new RGWRESTReadResource(conn, p, pairs, NULL, sync_env->http_manager);
    init_new_io(http_op);

    int ret = http_op->aio_read(dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to read from " << p << dendl;
      log_error() << "failed to send http operation: " << http_op->to_str() << " ret=" << ret << std::endl;
      http_op->put();
      return ret;
    }

    return 0;
  }

  int request_complete() override {
    int ret = http_op->wait(sync_env->dpp, result, null_yield);
    http_op->put();
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(sync_env->dpp, 5) << "ERROR: failed to list remote datalog shard, ret=" << ret << dendl;
      return ret;
    }
    return 0;
  }
};

class RGWListRemoteDataLogCR : public RGWShardCollectCR {
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  map<int, string> shards;
  int max_entries_per_shard;
  map<int, rgw_datalog_shard_data> *result;

  map<int, string>::iterator iter;
#define READ_DATALOG_MAX_CONCURRENT 10

  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to list remote datalog: "
          << cpp_strerror(r) << dendl;
    }
    return r;
  }
public:
  RGWListRemoteDataLogCR(RGWDataSyncCtx *_sc,
                     map<int, string>& _shards,
                     int _max_entries_per_shard,
                     map<int, rgw_datalog_shard_data> *_result) : RGWShardCollectCR(_sc->cct, READ_DATALOG_MAX_CONCURRENT),
                                                                 sc(_sc), sync_env(_sc->env), max_entries_per_shard(_max_entries_per_shard),
                                                                 result(_result) {
    shards.swap(_shards);
    iter = shards.begin();
  }
  bool spawn_next() override;
};

bool RGWListRemoteDataLogCR::spawn_next() {
  if (iter == shards.end()) {
    return false;
  }

  spawn(new RGWListRemoteDataLogShardCR(sc, iter->first, iter->second, max_entries_per_shard, &(*result)[iter->first]), false);
  ++iter;
  return true;
}

// 持有源区总租约时保存全量扫描与增量回放之间的交接位置。
class RGWInitDataSyncStatusCoroutine : public RGWCoroutine {
  // 初始化与主控制器在同一总状态对象上竞争这把租约。
  static constexpr auto lock_name{ "sync_lock"sv };
  // 同步上下文指定源区，环境提供本地写入和远端读取能力。
  RGWDataSyncCtx* const sc;
  RGWDataSyncEnv* const sync_env{ sc->env };
  // 按调用方给定的分片数填充共享状态。
  const uint32_t num_shards;
  rgw_data_sync_status* const status;
  RGWSyncTraceNodeRef tn;
  // 保留续租协程引用，实际停租由外层负责。
  boost::intrusive_ptr<RGWContinuousLeaseCR> lease_cr;
  // 总状态和每个分片各有独立的版本检查。
  RGWObjVersionTracker& objv_tracker;
  std::vector<RGWObjVersionTracker>& objvs;

  // 总对象与各分片对象都写入本地日志池。
  const rgw_pool& pool{ sync_env->svc->zone->get_zone_params().log_pool };
  const string sync_status_oid{
    RGWDataSyncStatusManager::sync_status_oid(sc->source_zone) };

  // 按日志分片暂存源端尾标，另用返回码槽接收收集到的错误。
  map<int, RGWDataChangesLogInfo> shards_info;
  int ret = 0;


public:
  // 接收外层已经取得的租约和本轮初始化使用的实例号。
  RGWInitDataSyncStatusCoroutine(
    RGWDataSyncCtx* _sc, uint32_t num_shards, uint64_t instance_id,
    const RGWSyncTraceNodeRef& tn_parent, rgw_data_sync_status* status,
    boost::intrusive_ptr<RGWContinuousLeaseCR> lease_cr,
    RGWObjVersionTracker& objv_tracker,
    std::vector<RGWObjVersionTracker>& objvs)
    : RGWCoroutine(_sc->cct), sc(_sc), num_shards(num_shards), status(status),
      tn(sync_env->sync_tracer->add_node(tn_parent, "init_data_sync_status")),
      lease_cr(std::move(lease_cr)), objv_tracker(objv_tracker), objvs(objvs) {
    // 后续同步模块用这个编号识别本轮同步实例。
    status->sync_info.instance_id = instance_id;
  }

  // 为调用协程创建持续续租任务，锁的范围是单个源区的总状态。
  static auto continuous_lease_cr(RGWDataSyncCtx* const sc,
				  RGWCoroutine* const caller) {
    // 租期按配置的秒数传入，调用协程等待租约状态变化。
    auto lock_duration = sc->cct->_conf->rgw_sync_lease_period;
    return new RGWContinuousLeaseCR(
      sc->env->async_rados, sc->env->driver,
      { sc->env->svc->zone->get_zone_params().log_pool,
	RGWDataSyncStatusManager::sync_status_oid(sc->source_zone) },
      string(lock_name), lock_duration, caller, &sc->lcc, sc->env->counters);
  }

  // 先发布初始化状态，再采集分片起点并尝试切换到建表阶段。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 进入时已失去租约就取消，不能继续更新总状态。
      if (!lease_cr->is_locked()) {
	drain_all();
	return set_cr_error(-ECANCELED);
      }

      using WriteInfoCR = RGWSimpleRadosWriteCR<rgw_data_sync_info>;
      // 带总对象版本写下本轮实例及分片数。
      yield call(new WriteInfoCR(dpp, sync_env->driver,
                                 rgw_raw_obj{pool, sync_status_oid},
                                 status->sync_info, &objv_tracker));
      // 首次写入失败时尚未取远端尾标。
      if (retcode < 0) {
        tn->log(0, SSTR("ERROR: failed to write sync status info with " << retcode));
        return set_cr_error(retcode);
      }

      // In the original code we reacquired the lock. Since
      // RGWSimpleRadosWriteCR doesn't appear to touch the attributes
      // and cls_version works across it, this should be unnecessary.
      // Putting a note here just in case. If we see ECANCELED where
      // we expect EBUSY, we can revisit this.

      /* fetch current position in logs */
      yield {
        // 先确认源区连接仍可用，缺失时以输入输出错误结束。
        RGWRESTConn *conn = sync_env->svc->zone->get_zone_conn(sc->source_zone);
        if (!conn) {
          tn->log(0, SSTR("ERROR: connection to zone " << sc->source_zone << " does not exist!"));
          return set_cr_error(-EIO);
        }
        // 为每个分片并发取尾标，确保建表期间新增的日志能从这里补读。
        for (uint32_t i = 0; i < num_shards; i++) {
          spawn(new RGWReadRemoteDataLogShardInfoCR(sc, i, &shards_info[i]), true);
        }
      }
      // 收集返回值表示是否还需继续，末项失败时可能返回假而不进入循环体。
      while (collect(&ret, NULL)) {
        // 循环体看到读错时先收回其他任务，再返回该错误。
        if (ret < 0) {
          tn->log(0, SSTR("ERROR: failed to read remote data log shards"));
          drain_all();
          return set_cr_error(ret);
        }
        yield;
      }
      yield {
        // 固定版本数组容量后再把元素地址交给并发写任务。
        objvs.resize(num_shards);
        for (uint32_t i = 0; i < num_shards; i++) {
          // 把同一分片的尾标与更新时间配对。
          RGWDataChangesLogInfo& info = shards_info[i];
          auto& marker = status->sync_markers[i];
          // 全量期间保留未来的增量起点，当前游标仍用于遍历全量索引。
          marker.next_step_marker = info.marker;
          marker.timestamp = info.last_update;
          const auto& oid = RGWDataSyncStatusManager::shard_obj_name(sc->source_zone, i);
          auto& objv = objvs[i];
          // 初始化分片对象时生成新的写版本。
          objv.generate_new_write_ver(cct);
          using WriteMarkerCR = RGWSimpleRadosWriteCR<rgw_data_sync_marker>;
          // 各分片独立写入，父协程等待这一批任务完成。
          spawn(new WriteMarkerCR(dpp, sync_env->driver,
                                  rgw_raw_obj{pool, oid}, marker, &objv), true);
        }
      }
      // 只有收集器要求继续时才检查写错，末次返回的错误未在循环外复查。
      while (collect(&ret, NULL)) {
        if (ret < 0) {
          tn->log(0, SSTR("ERROR: failed to write data sync status markers"));
          drain_all();
          return set_cr_error(ret);
        }
        yield;
      }

      // 收集循环结束后开始发布建表阶段，后续据此枚举源桶。
      status->sync_info.state = rgw_data_sync_info::StateBuildingFullSyncMaps;
      // 用总对象版本约束阶段切换，避免覆盖其他写者的更新。
      yield call(new WriteInfoCR(dpp, sync_env->driver,
                                 rgw_raw_obj{pool, sync_status_oid},
                                 status->sync_info, &objv_tracker));
      // 发布失败保留错误，下一轮需重读实际存储的阶段。
      if (retcode < 0) {
        tn->log(0, SSTR("ERROR: failed to write sync status info with " << retcode));
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 让远端日志请求与同步协程共用完成队列。
RGWRemoteDataLog::RGWRemoteDataLog(const DoutPrefixProvider *dpp,
                                   rgw::sal::RadosStore* driver,
                                   RGWAsyncRadosProcessor *async_rados)
  : RGWCoroutinesManager(driver->ctx(), driver->getRados()->get_cr_registry()),
      dpp(dpp), driver(driver),
      cct(driver->ctx()), cr_registry(driver->getRados()->get_cr_registry()),
      async_rados(async_rados),
      http_manager(driver->ctx(), completion_mgr),
      data_sync_cr(NULL),
      initialized(false)
{
}

// 通过源区数据日志接口取得启动所需的分片数。
int RGWRemoteDataLog::read_log_info(const DoutPrefixProvider *dpp, rgw_datalog_info *log_info)
{
  rgw_http_param_pair pairs[] = { { "type", "data" },
                                  { NULL, NULL } };

  // 在创建分片任务前同步解析源端日志布局。
  int ret = sc.conn->get_json_resource(dpp, "/admin/log", pairs, null_yield, *log_info);
  // 请求失败时不能用默认值推断源区布局。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to fetch datalog info" << dendl;
    return ret;
  }

  ldpp_dout(dpp, 20) << "remote datalog, num_shards=" << log_info->num_shards << dendl;

  return 0;
}

int RGWRemoteDataLog::read_source_log_shards_info(const DoutPrefixProvider *dpp, map<int, RGWDataChangesLogInfo> *shards_info)
{
  rgw_datalog_info log_info;
  int ret = read_log_info(dpp, &log_info);
  if (ret < 0) {
    return ret;
  }

  return run(dpp, new RGWReadRemoteDataLogInfoCR(&sc, log_info.num_shards, shards_info));
}

int RGWRemoteDataLog::read_source_log_shards_next(const DoutPrefixProvider *dpp, map<int, string> shard_markers, map<int, rgw_datalog_shard_data> *result)
{
  return run(dpp, new RGWListRemoteDataLogCR(&sc, shard_markers, 1, result));
}

// 将源区连接、同步模块和异步服务组装到同一运行环境。
int RGWRemoteDataLog::init(const rgw_zone_id& _source_zone, RGWRESTConn *_conn, RGWSyncErrorLogger *_error_logger,
                           RGWSyncTraceManager *_sync_tracer, RGWSyncModuleInstanceRef& _sync_module,
                           PerfCounters* counters)
{
  // 先刷新服务和源区绑定，即使管理器已启动也会执行。
  sync_env.init(dpp, cct, driver, driver->svc(), async_rados, &http_manager, _error_logger,
                _sync_tracer, _sync_module, counters);
  sc.init(&sync_env, _conn, _source_zone);

  // 避免重复启动同一个请求管理器。
  if (initialized) {
    return 0;
  }

  // 启动失败时保持未初始化，允许外层再次尝试。
  int ret = http_manager.start();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }

  tn = sync_env.sync_tracer->add_node(sync_env.sync_tracer->root_node, "data");

  // 完成管理器启动和跟踪节点创建后才标记可用。
  initialized = true;

  return 0;
}

// 通知协程管理器停止运行，结束长期同步循环。
void RGWRemoteDataLog::finish()
{
  stop();
}

// 用独立的协程管理器读取状态，避免与运行中的同步共享完成队列。
int RGWRemoteDataLog::read_sync_status(const DoutPrefixProvider *dpp, rgw_data_sync_status *sync_status)
{
  // cannot run concurrently with run_sync(), so run in a separate manager
  // 这次读取的版本只在本次调用内有效。
  RGWObjVersionTracker objv;
  std::vector<RGWObjVersionTracker> shard_objvs;
  RGWCoroutinesManager crs(cct, cr_registry);
  RGWHTTPManager http_manager(cct, crs.get_completion_mgr());
  // 本地请求管理器启动失败就不再派发状态读取。
  int ret = http_manager.start();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }
  // 仅替换副本的请求管理器，保持后台同步环境不变。
  RGWDataSyncEnv sync_env_local = sync_env;
  sync_env_local.http_manager = &http_manager;

  RGWDataSyncCtx sc_local = sc;
  sc_local.env = &sync_env_local;

  // 同步等待读取结束，确保栈上的上下文和版本容器仍然有效。
  ret = crs.run(dpp, new RGWReadDataSyncStatusCoroutine(&sc_local, sync_status,
                                                        &objv, shard_objvs));
  // 无论读取成功与否都停止本次创建的管理器。
  http_manager.stop();
  return ret;
}

int RGWRemoteDataLog::read_recovering_shards(const DoutPrefixProvider *dpp, const int num_shards, set<int>& recovering_shards)
{
  // cannot run concurrently with run_sync(), so run in a separate manager
  RGWCoroutinesManager crs(cct, cr_registry);
  RGWHTTPManager http_manager(cct, crs.get_completion_mgr());
  int ret = http_manager.start();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }
  RGWDataSyncEnv sync_env_local = sync_env;
  sync_env_local.http_manager = &http_manager;

  RGWDataSyncCtx sc_local = sc;
  sc_local.env = &sync_env_local;

  std::vector<RGWRadosGetOmapKeysCR::ResultPtr> omapkeys;
  omapkeys.resize(num_shards);
  uint64_t max_entries{1};

  ret = crs.run(dpp, new RGWReadDataSyncRecoveringShardsCR(&sc_local, max_entries, num_shards, omapkeys));
  http_manager.stop();

  if (ret == 0) {
    for (int i = 0; i < num_shards; i++) {
      if (omapkeys[i]->entries.size() != 0) {
        recovering_shards.insert(i);
      }
    }
  }

  return ret;
}

namespace RGWRDL {
// 显式初始化入口自行获取总租约，并负责停止续租。
class DataSyncInitCR : public RGWCoroutine {
  // 保存源区、分片规模和一次初始化共用的实例编号。
  RGWDataSyncCtx* const sc;
  const uint32_t num_shards;
  uint64_t instance_id;
  const RGWSyncTraceNodeRef& tn;
  // 父调用持有结果和分片版本，子协程只在运行期间借用。
  rgw_data_sync_status* const sync_status;
  std::vector<RGWObjVersionTracker>& objvs;

  // 续租任务与总对象版本分别约束占用时间和写入版本。
  boost::intrusive_ptr<RGWContinuousLeaseCR> lease_cr;

  RGWObjVersionTracker objv_tracker;

public:

  // 绑定本轮初始化参数，实际争锁推迟到协程运行时。
  DataSyncInitCR(RGWDataSyncCtx* sc, uint32_t num_shards, uint64_t instance_id,
		 const RGWSyncTraceNodeRef& tn,
		 rgw_data_sync_status* sync_status,
		 std::vector<RGWObjVersionTracker>& objvs)
    : RGWCoroutine(sc->cct), sc(sc), num_shards(num_shards),
      instance_id(instance_id), tn(tn),
      sync_status(sync_status), objvs(objvs) {}

  // 异常销毁时中止仍被持有的续租任务。
  ~DataSyncInitCR() override {
    if (lease_cr) {
      lease_cr->abort();
    }
  }

  // 先等租约明确成功或终止，再决定能否初始化。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 以当前协程为唤醒目标，独立派发续租任务。
      lease_cr.reset(
	RGWInitDataSyncStatusCoroutine::continuous_lease_cr(sc, this));

      yield spawn(lease_cr.get(), false);
      // 每次被唤醒都复查持锁状态。
      while (!lease_cr->is_locked()) {
	// 续租任务已经结束时回收子任务并返回争锁结果。
	if (lease_cr->is_done()) {
	  tn->log(5, "ERROR: failed to take data sync status lease");
	  set_status("lease lock failed, early abort");
	  drain_all();
	  return set_cr_error(lease_cr->get_ret_status());
	}
	tn->log(5, "waiting on data sync status lease");
	// 尚未获得租约时休眠，让续租任务推进。
	yield set_sleeping(true);
      }
      tn->log(5, "acquired data sync status lease");
      // 为总状态生成新写版本并将租约传给初始化协程。
      objv_tracker.generate_new_write_ver(sc->cct);
      yield call(new RGWInitDataSyncStatusCoroutine(sc, num_shards, instance_id,
						    tn, sync_status, lease_cr,
						    objv_tracker, objvs));
      // 请求停租后放下引用，等子任务全部退出。
      lease_cr->go_down();
      lease_cr.reset();
      drain_all();
      // 这里设置错误后没有提前返回，紧接着的完成调用会把返回码置零。
      if (retcode < 0) {
	set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};
}

// 为显式初始化准备独立的执行环境和空进度。
int RGWRemoteDataLog::init_sync_status(const DoutPrefixProvider *dpp, int num_shards)
{
  rgw_data_sync_status sync_status;
  std::vector<RGWObjVersionTracker> objvs;
  // 将调用方指定的分片数写入待发布的总状态。
  sync_status.sync_info.num_shards = num_shards;

  RGWCoroutinesManager crs(cct, cr_registry);
  RGWHTTPManager http_manager(cct, crs.get_completion_mgr());
  // 请求管理器未启动时直接返回，尚未取得总租约。
  int ret = http_manager.start();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }
  // 复制环境以隔离完成队列，并为这轮初始化生成随机实例号。
  RGWDataSyncEnv sync_env_local = sync_env;
  sync_env_local.http_manager = &http_manager;
  auto instance_id = ceph::util::generate_random_number<uint64_t>();
  RGWDataSyncCtx sc_local = sc;
  sc_local.env = &sync_env_local;
  // 等初始化及租约清理结束再停止本地请求管理器。
  ret = crs.run(dpp, new RGWRDL::DataSyncInitCR(&sc_local, num_shards,
						instance_id, tn, &sync_status, objvs));
  http_manager.stop();
  return ret;
}

// 读取全量任务时按建表使用的源区前缀和分片号定位索引。
static string full_data_sync_index_shard_oid(const rgw_zone_id& source_zone, int shard_id)
{
  return fmt::format("{}.{}.{}", datalog_sync_full_sync_index_prefix,
		     source_zone.id, shard_id);
}

// 元数据列表页保存续读位置、截断标志、实例键和条数。
struct read_metadata_list {
  string marker;
  bool truncated;
  list<string> keys;
  int count;

  read_metadata_list() : truncated(false), count(0) {}

  // 每页覆盖分页结果，下一次请求沿用返回的游标。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("marker", marker, obj);
    JSONDecoder::decode_json("truncated", truncated, obj);
    JSONDecoder::decode_json("keys", keys, obj);
    JSONDecoder::decode_json("count", count, obj);
  }
};

// 桶实例响应包含元数据键、版本、修改时间和用于分片路由的桶信息。
struct bucket_instance_meta_info {
  string key;
  obj_version ver;
  utime_t mtime;
  RGWBucketInstanceMetadataObject data;

  bucket_instance_meta_info() {}

  // 从实例详情中取得列表键本身未携带的桶元数据。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("key", key, obj);
    JSONDecoder::decode_json("ver", ver, obj);
    JSONDecoder::decode_json("mtime", mtime, obj);
    JSONDecoder::decode_json("data", data, obj);
  }
};

// 查询源桶当前索引日志布局和位置，为整桶扫描建立增量边界。
class RGWReadRemoteBucketIndexLogInfoCR : public RGWCoroutine {
  // 通过源区连接访问指定实例，避免同名重建桶混用进度。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  const string instance_key;

  // 结果由发起桶初始化的协程持有。
  rgw_bucket_index_marker_info *info;

public:
  // 在构造时复制实例键，使异步请求不依赖临时桶参数。
  RGWReadRemoteBucketIndexLogInfoCR(RGWDataSyncCtx *_sc,
				    const rgw_bucket& bucket,
				    rgw_bucket_index_marker_info *_info)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      instance_key(bucket.get_key()), info(_info) {}

  // 按桶实例请求索引日志信息并向上返回读取错误。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      yield {
        rgw_http_param_pair pairs[] = { { "type" , "bucket-index" },
	                                { "bucket-instance", instance_key.c_str() },
					{ "info" , NULL },
	                                { NULL, NULL } };

        string p = "/admin/log/";
        // 等待远端结果解码，失败时不能推导各分片的起点。
        call(new RGWReadRESTResourceCR<rgw_bucket_index_marker_info>(sync_env->cct, sc->conn, sync_env->http_manager, p, pairs, info));
      }
      if (retcode < 0) {
        return set_cr_error(retcode);
      }

      return set_cr_done();
    }
    return 0;
  }
};


// 将源端桶实例清单转换为本地分片化的全量任务索引。
class RGWListBucketIndexesCR : public RGWCoroutine {
  // 上下文提供远端连接，驱动负责本地索引和进度写入。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env = sc->env;

  rgw::sal::RadosStore* driver = sync_env->driver;

  // 建表成功后用各分片版本更新对应的任务总数。
  rgw_data_sync_status *sync_status;
  std::vector<RGWObjVersionTracker>& objvs;

  // 单次收集结果与跨轮保留的写错分开，防止后续成功掩盖失败。
  int req_ret = 0;
  int ret = 0;

  // 当前页迭代位置需跨越逐桶查询和追加操作。
  list<string>::iterator iter;

  // 管理器持有各分片追加任务，索引前缀按源区隔离。
  unique_ptr<RGWShardedOmapCRManager> entries_index;
  string oid_prefix =
    datalog_sync_full_sync_index_prefix + "." + sc->source_zone.id;

  // 用列表中的键逐个查询详情，以桶信息确定日志分片。
  string path = "/admin/metadata/bucket.instance";
  bucket_instance_meta_info meta_info;
  string key;

  // 分别记录索引收尾失败和远端列表是否还有下一页。
  bool failed = false;
  bool truncated = false;
  read_metadata_list result;

public:
  // 借用当前阶段的同步进度和版本，供建表结束后回写。
  RGWListBucketIndexesCR(RGWDataSyncCtx* sc,
                         rgw_data_sync_status* sync_status, std::vector<RGWObjVersionTracker>& objvs)
    : RGWCoroutine(sc->cct), sc(sc), sync_status(sync_status), objvs(objvs) {}
  ~RGWListBucketIndexesCR() override { }

  // 先启动分片写入者，再逐页拉取源端实例。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 按本地数据日志分片数在日志池组织索引。
      entries_index = std::make_unique<RGWShardedOmapCRManager>(
	sync_env->async_rados, driver, this,
	cct->_conf->rgw_data_log_num_shards,
	sync_env->svc->zone->get_zone_params().log_pool,
	oid_prefix);
      // 让出执行权，使追加协程先进入可接收任务的状态。
      yield; // yield so OmapAppendCRs can start

      do {
        yield {
          string entrypoint = "/admin/metadata/bucket.instance"s;

          // 每页至多请求一千个实例，后续请求从上一页尾标继续。
          rgw_http_param_pair pairs[] = {{"max-entries", "1000"},
                                         {"marker", result.marker.c_str()},
                                         {NULL, NULL}};

          // 读取源区实例清单，列表失败直接中止建表。
          call(new RGWReadRESTResourceCR<read_metadata_list>(
		 sync_env->cct, sc->conn, sync_env->http_manager,
		 entrypoint, pairs, &result));
	}
	if (retcode < 0) {
	  ldpp_dout(dpp, 0)
	    << "ERROR: failed to fetch metadata for section bucket.instance"
	    << dendl;
          return set_cr_error(retcode);
        }

        // 逐个消费本页实例键，处理完才能用下一页覆盖结果。
        for (iter = result.keys.begin(); iter != result.keys.end(); ++iter) {
          ldpp_dout(dpp, 20) << "list metadata: section=bucket.instance key="
			     << *iter << dendl;
          key = *iter;

          yield {
            rgw_http_param_pair pairs[] = {{"key", key.c_str()},
                                           {NULL, NULL}};

            // 按键读取完整实例，无法确定桶归属时停止建表。
            call(new RGWReadRESTResourceCR<bucket_instance_meta_info>(
		   sync_env->cct, sc->conn, sync_env->http_manager, path, pairs,
		   &meta_info));
          }
	  if (retcode < 0) {
	    ldpp_dout(dpp, 0) << "ERROR: failed to fetch metadata for key: "
			      << key << dendl;
	    return set_cr_error(retcode);
	  }
	  // Now that bucket full sync is bucket-wide instead of
	  // per-shard, we only need to register a single shard of
	  // each bucket to guarantee that sync will see everything
	  // that happened before data full sync starts. This also
	  // means we don't have to care about the bucket's current
	  // shard count.
	  // 整桶全量只需一个入口，用零号桶分片映射到数据日志分片。
	  yield entries_index->append(
	    fmt::format("{}:{}", key, 0),
	    sync_env->svc->datalog_rados->get_log_shard_id(
	      meta_info.data.get_bucket_info().bucket, 0));
	}
	// 是否续页以源端截断位为准，不能按本页条数猜测。
	truncated = result.truncated;
      } while (truncated);

      yield {
        // 结束追加并检查索引管理器的收尾结果。
        if (!entries_index->finish()) {
          failed = true;
        }
      }
      // 只有建表收尾成功才向各分片进度写入任务总数。
      if (!failed) {
        for (auto iter = sync_status->sync_markers.begin();
	     iter != sync_status->sync_markers.end();
	     ++iter) {
          int shard_id = (int)iter->first;
          rgw_data_sync_marker& marker = iter->second;
          // 统计的是该日志分片分到的索引入口数。
          marker.total_entries = entries_index->get_total_entries(shard_id);
          // 并发写回各自的游标对象，携带读取时对应的版本。
          spawn(new RGWSimpleRadosWriteCR<rgw_data_sync_marker>(
		  dpp, sync_env->driver,
		  rgw_raw_obj(sync_env->svc->zone->get_zone_params().log_pool,
			      RGWDataSyncStatusManager::shard_obj_name(
				sc->source_zone, shard_id)),
		  marker, &objvs[shard_id]),
		true);
	}
      } else {
        // 此分支记录建表失败，本身没有给最终返回码赋值。
        yield call(sync_env->error_logger->log_error_cr(
		     dpp, sc->conn->get_remote_id(), "data.init", "",
		     EIO, string("failed to build bucket instances map")));
      }
      // 循环只记录仍需继续收集时观察到的错误，退出后没有另查最后一次结果。
      while (collect(&ret, NULL)) {
	if (ret < 0) {
          yield call(sync_env->error_logger->log_error_cr(
		       dpp, sc->conn->get_remote_id(), "data.init", "",
		       -ret, string("failed to driver sync status: ") +
		       cpp_strerror(-ret)));
	  // 保留最近一次负值，避免记录错误的协程改变返回结果。
	  req_ret = ret;
	}
	yield;
      }
      // 等所有子任务退出，再按保存的失败码决定返回值。
      drain_all();
      if (req_ret < 0) {
        yield return set_cr_error(req_ret);
      }
       yield return set_cr_done();
    }
    return 0;
  }
};

#define DATA_SYNC_UPDATE_MARKER_WINDOW 1

// 将按序完成的数据日志位置转换为带版本的本地分片写入。
class RGWDataSyncShardMarkerTrack : public RGWSyncShardMarkerTrack<string, string> {
  // 从源区上下文取得本地写入服务。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  // 保存目标对象名和游标副本，避免预读位置影响待写进度。
  string marker_oid;
  rgw_data_sync_marker sync_marker;
  RGWSyncTraceNodeRef tn;
  // 借用分片版本，使相邻写入沿用同一版本链。
  RGWObjVersionTracker& objv;
  sync_deltas::SyncDeltaCountersManager sync_delta_counters_manager;

  // timestamp of remote's most recent log entry. initialized only for data sync
  // 记录已见的最大源端更新时间，用于计算同步时间差。
  ceph::real_time last_updated;

public:
  // 刷新窗口为一，最早在途项完成时即可尝试提交连续进度。
  RGWDataSyncShardMarkerTrack(RGWDataSyncCtx *_sc,
                         const string& _marker_oid,
                         const rgw_data_sync_marker& _marker,
                         RGWSyncTraceNodeRef& _tn, 
                         RGWObjVersionTracker& objv,
                         const uint32_t shard_id) : RGWSyncShardMarkerTrack(DATA_SYNC_UPDATE_MARKER_WINDOW),
                                                                sc(_sc), sync_env(_sc->env),
                                                                marker_oid(_marker_oid),
                                                                sync_marker(_marker),
                                                                tn(_tn), objv(objv),
                                                                sync_delta_counters_manager(init_keys(shard_id), _sc->env->cct) {}

  std::string init_keys(const uint32_t shard_id) {
    std::string sz_id = sc->source_zone.id;
    std::string lz_id = sc->env->svc->zone->get_zone_params().get_id();
    return ceph::perf_counters::key_create(rgw_sync_delta_counters_key,
        {{"local_zone_id", lz_id},
        {"source_zone_id", sz_id},
        {"shard_id", std::to_string(shard_id)}});
  }

  // 分别登记条目时间和本页远端时间，返回假表示位置已在途。
  bool start(const std::string& pos, int index_pos, const real_time& timestamp, const real_time& last_update = {}) {
    // 后到的旧页不能降低已知远端时间。
    if (last_updated < last_update) {
      last_updated = last_update;
    }
    // 由基类按位置去重并保存对应的序号与时间。
    return RGWSyncShardMarkerTrack::start(pos, index_pos, timestamp);
  }

  // 只为基类选出的可提交位置构造写请求。
  RGWCoroutine* store_marker(const string& new_marker, uint64_t index_pos, const real_time& timestamp) override {
    // 键、计数和时间必须来自同一个完成项。
    sync_marker.marker = new_marker;
    sync_marker.pos = index_pos;
    sync_marker.timestamp = timestamp;

    // Since store_marker() is called by full and incremental sync but
    // last_update is only modified during incremental sync we only want to
    // report deltas for incremental sync
    real_time zero_time;
    if (last_updated != zero_time) {
      auto delta = last_updated - timestamp;
      sync_delta_counters_manager.tset(sync_deltas::l_rgw_datalog_sync_delta, delta);
    }

    tn->log(20, SSTR("updating marker marker_oid=" << marker_oid << " marker=" << new_marker));

    // 返回写协程交给顺序控制器调度，此时尚未确认写入。
    return new RGWSimpleRadosWriteCR<rgw_data_sync_marker>(sync_env->dpp, sync_env->driver,
                                                           rgw_raw_obj(sync_env->svc->zone->get_zone_params().log_pool, marker_oid),
                                                           sync_marker, &objv);
  }

  // 控制器串行等待当前写入，期间新到的请求替换尚未发出的旧请求。
  RGWOrderCallCR *allocate_order_control_cr() override {
    return new RGWLastCallerWinsCR(sync_env->cct);
  }
};

// ostream wrappers to print buckets without copying strings
struct bucket_str {
  const rgw_bucket& b;
  explicit bucket_str(const rgw_bucket& b) : b(b) {}
};
std::ostream& operator<<(std::ostream& out, const bucket_str& rhs) {
  auto& b = rhs.b;
  if (!b.tenant.empty()) {
    out << b.tenant << '/';
  }
  out << b.name;
  if (!b.bucket_id.empty()) {
    out << ':' << b.bucket_id;
  }
  return out;
}

struct bucket_str_noinstance {
  const rgw_bucket& b;
  explicit bucket_str_noinstance(const rgw_bucket& b) : b(b) {}
};
std::ostream& operator<<(std::ostream& out, const bucket_str_noinstance& rhs) {
  auto& b = rhs.b;
  if (!b.tenant.empty()) {
    out << b.tenant << '/';
  }
  out << b.name;
  return out;
}

struct bucket_shard_str {
  const rgw_bucket_shard& bs;
  explicit bucket_shard_str(const rgw_bucket_shard& bs) : bs(bs) {}
};
std::ostream& operator<<(std::ostream& out, const bucket_shard_str& rhs) {
  auto& bs = rhs.bs;
  out << bucket_str{bs.bucket};
  if (bs.shard_id >= 0) {
    out << ':' << bs.shard_id;
  }
  return out;
}
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<bucket_shard_str> : fmt::ostream_formatter {};
#endif

// 将桶实例信息和同次读取的扩展属性一起传给策略解析过程。
struct all_bucket_info {
  RGWBucketInfo bucket_info;
  map<string, bufferlist> attrs;
};

// 管道端点可以先只有区域和桶标识，随后再补齐元数据。
struct rgw_sync_pipe_info_entity
{
private:
  // 桶标识可单独有效，只有信息和属性都填入才置位。
  RGWBucketInfo bucket_info;
  map<string, bufferlist> bucket_attrs;
  bool _has_bucket_info{false};

public:
  // 区域参与端点排序，同名桶跨区时仍是不同端点。
  rgw_zone_id zone;

  rgw_sync_pipe_info_entity() {}
  // 按策略端点初始化，仅复用与端点桶匹配的元数据。
  rgw_sync_pipe_info_entity(const rgw_sync_bucket_entity& e,
                            std::optional<all_bucket_info>& binfo) {
    // 策略未限定区域时保留默认区域值。
    if (e.zone) {
      zone = *e.zone;
    }
    // 缺少具体桶时不把候选桶信息强加给端点。
    if (!e.bucket) {
      return;
    }
    // 候选信息缺失或实例不同，只记录策略指定的桶。
    if (!binfo ||
        binfo->bucket_info.bucket != *e.bucket) {
      bucket_info.bucket = *e.bucket;
    } else {
      // 匹配时连同属性一起保存，免去再次查询。
      set_bucket_info(*binfo);
    }
  }

  // 用本轮批量查询结果补全尚未解析的端点。
  void update_empty_bucket_info(const std::map<rgw_bucket, all_bucket_info>& buckets_info) {
    // 已解析的端点保留原有快照。
    if (_has_bucket_info) {
      return;
    }
    // 未指定桶名就没有可用于查表的具体桶。
    if (bucket_info.bucket.name.empty()) {
      return;
    }

    // 未命中时保持缺失标志，由调用方决定是否跳过。
    auto iter = buckets_info.find(bucket_info.bucket);
    if (iter == buckets_info.end()) {
      return;
    }

    set_bucket_info(iter->second);
  }

  // 区分只有桶名和已取得完整元数据两种情况。
  bool has_bucket_info() const {
    return _has_bucket_info;
  }

  // 复制信息和属性后再标明端点可供同步使用。
  void set_bucket_info(const all_bucket_info& all_info) {
    bucket_info = all_info.bucket_info;
    bucket_attrs = all_info.attrs;
    _has_bucket_info = true;
  }

  // 调用方需要完整布局时应先确认元数据已补齐。
  const RGWBucketInfo& get_bucket_info() const {
    return bucket_info;
  }

  // 即使详情未就绪，仍可取出桶标识发起查询。
  const rgw_bucket& get_bucket() const {
    return bucket_info.bucket;
  }

  // 先按区域降序，再按桶升序确定集合中端点的唯一性。
  bool operator<(const rgw_sync_pipe_info_entity& e) const {
    if (zone < e.zone) {
      return false;
    }
    if (zone > e.zone) {
      return true;
    }
    return (bucket_info.bucket < e.bucket_info.bucket);
  }
};

std::ostream& operator<<(std::ostream& out, const rgw_sync_pipe_info_entity& e) {
  auto& bucket = e.get_bucket_info().bucket;

  out << e.zone << ":" << bucket.get_key();
  return out;
}

// 将匹配出的策略处理器与两端实际桶信息绑定。
struct rgw_sync_pipe_handler_info {
  // 处理器保留对象级规则，源和目标分别保存元数据。
  RGWBucketSyncFlowManager::pipe_handler handler;
  rgw_sync_pipe_info_entity source;
  rgw_sync_pipe_info_entity target;

  rgw_sync_pipe_handler_info() {}
  // 两端各自核对候选桶信息，允许只有一端已经解析。
  rgw_sync_pipe_handler_info(const RGWBucketSyncFlowManager::pipe_handler& _handler,
                     std::optional<all_bucket_info> source_bucket_info,
                     std::optional<all_bucket_info> target_bucket_info) : handler(_handler),
                                                                          source(handler.source, source_bucket_info),
                                                                          target(handler.dest, target_bucket_info) {
  }

  // 先比较源端再比较目标端，同一端点对在集合中只保留一项。
  bool operator<(const rgw_sync_pipe_handler_info& p) const {
    if (source < p.source) {
      return true;
    }
    if (p.source < source) {
      return false;
    }
    return (target < p.target);
  }

  // 从同一份查询结果补齐源桶和目标桶。
  void update_empty_bucket_info(const std::map<rgw_bucket, all_bucket_info>& buckets_info) {
    source.update_empty_bucket_info(buckets_info);
    target.update_empty_bucket_info(buckets_info);
  }
};

std::ostream& operator<<(std::ostream& out, const rgw_sync_pipe_handler_info& p) {
  out << p.source << ">" << p.target;
  return out;
}

// 合并策略发现的管道，按端点对去重。
struct rgw_sync_pipe_info_set {
  // 有序集合提供稳定的遍历顺序，供协程跨等待继续。
  std::set<rgw_sync_pipe_handler_info> handlers;

  using iterator = std::set<rgw_sync_pipe_handler_info>::iterator;

  // 重新解析前丢弃上一次的端点集合。
  void clear() {
    handlers.clear();
  }

  // 插入时将当前已知的两端信息附在处理器上。
  void insert(const RGWBucketSyncFlowManager::pipe_handler& handler,
              std::optional<all_bucket_info>& source_bucket_info,
              std::optional<all_bucket_info>& target_bucket_info) {
    rgw_sync_pipe_handler_info p(handler, source_bucket_info, target_bucket_info);
    handlers.insert(p);
  }

  // 从首个端点对开始派发。
  iterator begin() {
    return handlers.begin();
  }

  // 用集合尾界判断是否还有待处理管道。
  iterator end() {
    return handlers.end();
  }

  // 返回去重后的管道数，供进度数组分配槽位。
  size_t size() const {
    return handlers.size();
  }

  // 没有匹配管道时无需启动桶同步。
  bool empty() const {
    return handlers.empty();
  }

  // 补全端点可能影响排序，需在副本上修改后重建集合。
  void update_empty_bucket_info(const std::map<rgw_bucket, all_bucket_info>& buckets_info) {
    // 没有新元数据时原集合保持有效。
    if (buckets_info.empty()) {
      return;
    }

    std::set<rgw_sync_pipe_handler_info> p;

    // 逐条复制管道再插入新集合，避免原地修改有序键。
    for (auto pipe : handlers) {
      pipe.update_empty_bucket_info(buckets_info);
      p.insert(pipe);
    }

    // 全部更新完毕再替换旧集合。
    handlers = std::move(p);
  }
};

// 把一个源桶分片的变更分发到策略允许的目标管道。
class RGWRunBucketSourcesSyncCR : public RGWCoroutine {
  // 沿用源区上下文与外层租约，供下层判断是否还能继续。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr;

  // 保存解析出的管道和跨等待的遍历位置。
  rgw_sync_pipe_info_set pipes;
  rgw_sync_pipe_info_set::iterator siter;

  // 用当前源桶分片限定策略查询的方向。
  rgw_bucket_sync_pair_info sync_pair;

  RGWSyncTraceNodeRef tn;
  // 每条管道单独报告进度，汇总后写入调用方的时间槽。
  ceph::real_time* progress;
  std::vector<ceph::real_time> shard_progress;
  std::vector<ceph::real_time>::iterator cur_shard_progress;

  // 保存连接及上次区域标识，初始尚未选定连接。
  RGWRESTConn *conn{nullptr};
  rgw_zone_id last_zone;

  // 可选代号限定本次回放的索引世代。
  std::optional<uint64_t> gen;
  rgw_bucket_index_marker_info marker_info;
  BucketIndexShardsManager marker_mgr;

  // 同一日志分片缓存内，相同桶与代号的任务共享恢复时间。
  rgw::bucket_sync::GenHandle gen_state;

public:
  // 接收外层租约和缓存引用，进度输出由调用者持有。
  RGWRunBucketSourcesSyncCR(RGWDataSyncCtx *_sc,
                            boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
                            const rgw_bucket_shard& source_bs,
                            const RGWSyncTraceNodeRef& _tn_parent,
			    std::optional<uint64_t> gen,
                            ceph::real_time* progress,
			    rgw::bucket_sync::GenHandle gen_state);

  // 等候管道任务并汇总完成情况。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 合并同一桶分片同一代的同步需求，由先到的协程负责追赶。
class RGWDataSyncSingleEntryCR : public RGWCoroutine {
  // 同步环境提供重试记录和错误日志的写入服务。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  // 分片句柄共享在途需求，桶级句柄共享代状态。
  rgw::bucket_sync::ShardHandle state; // cached bucket-shard state
  rgw::bucket_sync::GenHandle gen_state; // cached bucket state
  // 区分新到的需求与本协程最终需要结算的需求。
  rgw_data_sync_obligation obligation; // input obligation
  std::optional<rgw_data_sync_obligation> complete; // obligation to complete
  // 用计数快照检测等待期间是否换成了更新的需求。
  uint32_t obligation_counter = 0;
  // 全量子分片可以没有游标跟踪器，重试对象则按日志分片定位。
  RGWDataSyncShardMarkerTrack *marker_tracker;
  rgw_raw_obj error_repo;
  // 持有外层续租任务的只读引用，不在条目结束时停租。
  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr;
  RGWSyncTraceNodeRef tn;

  // 本轮管道进度与业务返回码跨后续记错和游标写入保存。
  ceph::real_time progress;
  int sync_status = 0;
public:
  // 接管缓存句柄和输入需求，借用父协程的游标跟踪器。
  RGWDataSyncSingleEntryCR(RGWDataSyncCtx *_sc, rgw::bucket_sync::ShardHandle state,
			   rgw::bucket_sync::GenHandle gen_state,
                           rgw_data_sync_obligation _obligation,
                           RGWDataSyncShardMarkerTrack *_marker_tracker,
                           const rgw_raw_obj& error_repo,
                           boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
                           const RGWSyncTraceNodeRef& _tn_parent)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      state(std::move(state)), gen_state(std::move(gen_state)), obligation(std::move(_obligation)),
      marker_tracker(_marker_tracker), error_repo(error_repo),
      lease_cr(std::move(lease_cr)) {
    set_description() << "data sync single entry (source_zone=" << sc->source_zone << ") " << obligation;
    tn = sync_env->sync_tracer->add_node(_tn_parent, "entry", to_string(obligation.bs, obligation.gen));
  }

  // 在第一次让出执行权前确定谁负责实际同步、谁只结算被合并项。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 已有执行者时不再启动第二组管道。
      if (state->obligation) {
        // this is already syncing in another DataSyncSingleEntryCR
        // 只有时间戳更晚的需求才能替换当前目标。
        if (state->obligation->timestamp < obligation.timestamp) {
          // cancel existing obligation and overwrite it
          tn->log(10, SSTR("canceling existing obligation " << *state->obligation));
          // 本协程结算旧项，把新目标和计数变化留给原执行者。
          complete = std::move(*state->obligation);
          *state->obligation = std::move(obligation);
          state->counter++;
        } else {
          // cancel new obligation
          tn->log(10, SSTR("canceling new obligation " << obligation));
          // 较旧或同时间的需求直接并入已有工作。
          complete = std::move(obligation);
        }
      } else {
        // start syncing a new obligation
        // 首个到达者登记目标并使本地计数落后一轮。
        state->obligation = obligation;
        obligation_counter = state->counter;
        state->counter++;

        // loop until the latest obligation is satisfied, because other callers
        // may update the obligation while we're syncing
        // 计数变化才发起检查，零时间只免去进度比较，避免同一通知反复触发。
        while ((state->obligation->timestamp == ceph::real_time() ||
                state->progress_timestamp < state->obligation->timestamp) &&
               obligation_counter != state->counter) {
          // 调用前拍下计数，返回后可发现等待期间发生的替换。
          obligation_counter = state->counter;
          progress = ceph::real_time{};

          ldout(cct, 4) << "starting sync on " << bucket_shard_str{state->key.first}
              << ' ' << *state->obligation << " progress timestamp " << state->progress_timestamp
              << " progress " << progress << dendl;
          // 将缓存中的当前代交给管道协程，等待其汇报进度。
          yield call(new RGWRunBucketSourcesSyncCR(sc, lease_cr,
                                                   state->key.first, tn,
                                                   state->obligation->gen,
						   &progress, gen_state));
          // 失败即退出追赶循环，交给下面的重试路径。
          if (retcode < 0) {
            break;
          }
          // 成功后只提高缓存进度，旧响应不能使时间倒退。
          state->progress_timestamp = std::max(progress, state->progress_timestamp);
        }
        // any new obligations will process themselves
        // 取出最后一次登记的需求并释放执行者位置。
        complete = std::move(*state->obligation);
        state->obligation.reset();

        tn->log(10, SSTR("sync finished on " << bucket_shard_str{state->key.first}
                         << " progress=" << progress << ' ' << complete << " r=" << retcode));
      }
      // 单独保存同步结果，后续异步调用会改写协程返回码。
      sync_status = retcode;

      // 对缺失桶停止报错，兼容旧日志中缺少租户的桶键。
      if (sync_status == -ENOENT) {
        // this was added when 'tenant/' was added to datalog entries, because
        // preexisting tenant buckets could never sync and would stay in the
        // error_repo forever
        tn->log(0, SSTR("WARNING: skipping data log entry for missing bucket " << complete->bs));
        sync_status = 0;
      }

      // 同步失败后分别处理可观察的错误日志和可重放的重试项。
      if (sync_status < 0) {
        // write actual sync failures for 'radosgw-admin sync error list'
        // 忙和稍后重试跳过错误日志，仍可进入重试集合。
        if (sync_status != -EBUSY && sync_status != -EAGAIN) {
          // 记录源区、桶分片和代号，日志写错不会替代原同步错误。
          yield call(sync_env->error_logger->log_error_cr(dpp, sc->conn->get_remote_id(), "data",
                                                          to_string(complete->bs, complete->gen),
                                                          -sync_status, string("failed to sync bucket instance: ") + cpp_strerror(-sync_status)));
          // 错误日志写入失败仍继续尝试登记重试项。
          if (retcode < 0) {
            tn->log(0, SSTR("ERROR: failed to log sync failure: retcode=" << retcode));
          }
        }
        // 只有带有效时间的需求才写入按时间比较的重试集合。
        if (complete->timestamp != ceph::real_time{}) {
          tn->log(10, SSTR("writing " << *complete << " to error repo for retry"));
          // 用二进制桶分片和代号作键，仅较新的时间能覆盖现有值。
          yield call(rgw::error_repo::write_cr(sync_env->driver->getRados()->get_rados_handle(), error_repo,
                                              rgw::error_repo::encode_key(complete->bs, complete->gen),
                                              complete->timestamp));
          // 重试项写错只在此记录，后面仍可能结算日志游标。
          if (retcode < 0) {
            tn->log(0, SSTR("ERROR: failed to log sync failure in error repo: retcode=" << retcode));
          }
        }
      // 被合并的重试项也能走到这里，清除旧键不必等原执行者完成。
      } else if (complete->retry) {
        // 条件删除只覆盖不晚于本次需求的记录，保留并发写入的新失败。
        yield call(rgw::error_repo::remove_cr(sync_env->driver->getRados()->get_rados_handle(), error_repo,
                                              rgw::error_repo::encode_key(complete->bs, complete->gen),
                                              complete->timestamp));
        // 条件删除调用失败后仍继续结算，旧记录可能被再次扫描。
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: failed to remove omap key from error repo ("
             << error_repo << " retcode=" << retcode));
        }
      }
      /* FIXME: what do do in case of error */
      // 只有持有跟踪器且带日志位置的需求才参与分片游标推进。
      if (marker_tracker && !complete->marker.empty()) {
        /* update marker */
        // 即使同步失败也会通知位置完成，后续补偿依赖独立的重试记录。
        yield call(marker_tracker->finish(complete->marker));
        // 游标写入失败直接上报，不能确认本次进度。
        if (retcode < 0) {
          return set_cr_error(retcode);
        }
      }
      // 若缺桶后既未删重试键也未结算游标，这里会重新取回原来的缺桶错误。
      if (sync_status == 0) {
        sync_status = retcode;
      }
      // 已保存的同步错误仍返回给父任务。
      if (sync_status < 0) {
        return set_cr_error(sync_status);
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 将桶分片路由到所属数据日志分片的重试对象。
rgw_raw_obj datalog_oid_for_error_repo(RGWDataSyncCtx *sc, rgw::sal::RadosStore* driver,
                                      rgw_pool& pool, rgw_bucket_shard& bs) {
  // 用数据日志自身的选片规则定位，避免把桶分片号当作日志分片号。
  int datalog_shard = driver->svc()->datalog_rados->choose_oid(bs);
  string oid = RGWDataSyncStatusManager::shard_obj_name(sc->source_zone, datalog_shard);
  return rgw_raw_obj(pool, oid + ".retry");
  }

// 将未指定代号的整桶重试项展开为各代各分片的任务。
class RGWDataIncrementalSyncFullObligationCR: public RGWCoroutine {
  // 从源区上下文取得桶布局查询和本地写入服务。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  // 保存原桶入口及重试键，清理时仍需原来的比较时间。
  rgw_bucket_shard source_bs;
  rgw_raw_obj error_repo;
  std::string error_marker;
  ceph::real_time timestamp;
  RGWSyncTraceNodeRef tn;
  // 远端各代布局决定要生成多少个分片键。
  rgw_bucket_index_marker_info remote_info;
  rgw_pool pool;
  // 遍历位置和正在构造的桶分片跨并发窗口等待保存。
  uint32_t sid;
  rgw_bucket_shard bs;
  std::vector<store_gen_shards>::const_iterator each;

public:
  // 复制原重试项，避免分页推进后丢失待删除的键。
  RGWDataIncrementalSyncFullObligationCR(RGWDataSyncCtx *_sc, rgw_bucket_shard& _source_bs,
                                         const rgw_raw_obj& error_repo, const std::string& _error_marker,
                                         ceph::real_time& _timestamp, RGWSyncTraceNodeRef& _tn)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env), source_bs(_source_bs),
      error_repo(error_repo), error_marker(_error_marker), timestamp(_timestamp),
      tn(sync_env->sync_tracer->add_node(_tn, "error_repo", SSTR(bucket_shard_str(source_bs))))
  {}

  // 先确认源桶布局，再决定清理或拆分重试任务。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 重新读取索引日志信息，不能假定失败期间布局未变。
      yield call(new RGWReadRemoteBucketIndexLogInfoCR(sc, source_bs.bucket, &remote_info));
      // 源桶已不存在时尝试移除原记录，删除结果未单独检查。
      if (retcode == -ENOENT) {
        // don't retry if bucket instance does not exist
        tn->log(10, SSTR("bucket instance or log layout does not exist on source for bucket " << source_bs.bucket));
        yield call(rgw::error_repo::remove_cr(sync_env->driver->getRados()->get_rados_handle(), error_repo,
                                            error_marker, timestamp));
        return set_cr_done();
      // 其他读取失败保留整桶重试项供后续扫描。
      } else if (retcode < 0) {
        return set_cr_error(retcode);
      }

      each = remote_info.generations.cbegin();
      // 每一代按自己的分片数展开，不能沿用当前布局。
      for (; each != remote_info.generations.cend(); each++) {
        for (sid = 0; sid < each->num_shards; sid++) {
          bs.bucket = source_bs.bucket;
          bs.shard_id = sid;
	  pool = sync_env->svc->zone->get_zone_params().log_pool;
          // 此处按原入口选重试对象，下面写入的键才使用展开后的分片号。
          error_repo = datalog_oid_for_error_repo(sc, sync_env->driver, pool, source_bs);
          tn->log(10, SSTR("writing shard_id " << sid << " of gen " << each->gen << " to error repo for retry"));
          // 按调整后的并发窗口写入各代任务，沿用原始失败时间。
          yield_spawn_window(rgw::error_repo::write_cr(sync_env->driver->getRados()->get_rados_handle(), error_repo,
                            rgw::error_repo::encode_key(bs, each->gen),
			    timestamp), sc->lcc.adj_concurrency(cct->_conf->rgw_data_sync_spawn_window),
                            [&](uint64_t stack_id, int ret) {
                              // 窗口回收时记下负值，回调本身仍返回零。
                              if (ret < 0) {
                                retcode = ret;
                              }
                              return 0;
                            });
        }
      }
      // 这里只检查剩余写任务，回调返回负值会在排空后直接退出，保留整桶键。
      drain_all_cb([&](uint64_t stack_id, int ret) {
                   if (ret < 0) {
                     tn->log(10, SSTR("writing to error repo returned error: " << ret));
                   }
                   return ret;
                 });

      // once everything succeeds, remove the full sync obligation from the error repo
      // 窗口回调先前记下的错误不阻止删键，删除结果也未单独检查。
      yield call(rgw::error_repo::remove_cr(sync_env->driver->getRados()->get_rados_handle(), error_repo,
                                            error_marker, timestamp));
      return set_cr_done();
    }
    return 0;
  }
};

// 把全量、通知、日志或重试触发的工作转换为单条同步需求。
RGWCoroutine* data_sync_single_entry(RGWDataSyncCtx *sc, const rgw_bucket_shard& src,
                                std::optional<uint64_t> gen,
                                const std::string marker,
                                ceph::real_time timestamp,
                                boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
                                boost::intrusive_ptr<rgw::bucket_sync::ShardCache> bucket_shard_cache,
                                boost::intrusive_ptr<rgw::bucket_sync::GenCache> bucket_gen_cache,
                                RGWDataSyncShardMarkerTrack* marker_tracker,
                                rgw_raw_obj error_repo,
                                RGWSyncTraceNodeRef& tn,
                                bool retry) {
  // 分片缓存按桶分片和代号合并工作，桶缓存则跨分片共享。
  auto state = bucket_shard_cache->get(src, gen);
  // 桶级句柄只在同一个数据日志分片的缓存内跨桶分片共享。
  auto gen_state = bucket_gen_cache->get(src.bucket.get_key(), gen);
  // 保存日志位置、目标时间和重试来源，以便完成时选择收尾方式。
  auto obligation = rgw_data_sync_obligation{src, gen, marker, timestamp, retry};
  // 将两个句柄移交子协程，保持缓存项在异步执行期间存活。
  return new RGWDataSyncSingleEntryCR(sc, std::move(state), std::move(gen_state), std::move(obligation),
                                      &*marker_tracker, error_repo,
                                      lease_cr.get(), tn);
}

// 用源桶分片所属的数据日志分片时间作为全量任务的时间基准。
static ceph::real_time timestamp_for_bucket_shard(rgw::sal::RadosStore* driver,
                                                const rgw_data_sync_status& sync_status,
                                                const rgw_bucket_shard& bs) {
  // 重新选片，因为同一桶的不同分片可能属于不同日志分片。
  int datalog_shard = driver->svc()->datalog_rados->choose_oid(bs);
  auto status = sync_status.sync_markers.find(datalog_shard);
  // 没有匹配进度时返回零时间，让下层主动检查。
  if (status == sync_status.sync_markers.end()) {
    return ceph::real_clock::zero();
  }
  return status->second.timestamp;
}

// 把一个全量索引入口展开为源桶所有可见代的分片同步。
class RGWDataFullSyncSingleEntryCR : public RGWCoroutine {
  // 环境与日志池用于读取远端布局和写入本地补偿项。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  rgw_pool pool;
  // 桶分片随遍历变化，原始索引键保持不变供最终结算。
  rgw_bucket_shard source_bs;
  const std::string key;
  // 保存各日志分片的进度快照，以便逐分片选择重试对象和时间。
  rgw_data_sync_status sync_status;
  rgw_raw_obj error_repo;
  ceph::real_time timestamp;
  // 子任务共享父租约和两级缓存，整桶入口仅由本层结算。
  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr;
  boost::intrusive_ptr<rgw::bucket_sync::ShardCache> bucket_shard_cache;
  boost::intrusive_ptr<rgw::bucket_sync::GenCache> bucket_gen_cache;
  RGWDataSyncShardMarkerTrack* marker_tracker;
  RGWSyncTraceNodeRef tn;
  // 布局及代、分片遍历位置必须跨子任务等待保留。
  rgw_bucket_index_marker_info remote_info;
  uint32_t sid;
  std::vector<store_gen_shards>::iterator each;
  uint64_t i{0};
  // 首个子协程单独等待，后续分片才进入并发窗口。
  RGWCoroutine* shard_cr = nullptr;
  bool first_shard = true;
  bool error_inject;

public:
  // 复制入口和状态快照，持有共享缓存并借用父级跟踪器。
  RGWDataFullSyncSingleEntryCR(RGWDataSyncCtx *_sc, const rgw_pool& _pool, const rgw_bucket_shard& _source_bs,
                      const std::string& _key, const rgw_data_sync_status& _sync_status, const rgw_raw_obj& _error_repo,
                      ceph::real_time _timestamp, boost::intrusive_ptr<const RGWContinuousLeaseCR> _lease_cr,
                      boost::intrusive_ptr<rgw::bucket_sync::ShardCache> _bucket_shard_cache,
                      boost::intrusive_ptr<rgw::bucket_sync::GenCache> _bucket_gen_cache,
                      RGWDataSyncShardMarkerTrack* _marker_tracker,
                      RGWSyncTraceNodeRef& _tn)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env), pool(_pool), source_bs(_source_bs), key(_key),
      sync_status(_sync_status), error_repo(_error_repo), timestamp(_timestamp), lease_cr(std::move(_lease_cr)),
      bucket_shard_cache(_bucket_shard_cache), bucket_gen_cache(_bucket_gen_cache), marker_tracker(_marker_tracker), tn(_tn) {
        error_inject = (sync_env->cct->_conf->rgw_sync_data_full_inject_err_probability > 0);
      }


  // 取得布局后先同步最老一代的首个分片，再展开其余工作。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      if (error_inject &&
          rand() % 10000 < cct->_conf->rgw_sync_data_full_inject_err_probability * 10000.0) {
        tn->log(0, SSTR("injecting read bilog info error on key=" << key));
        retcode = -ENOENT;
      } else {
        tn->log(0, SSTR("read bilog info key=" << key));
        // 从源桶查询实际存在的代和各代分片数。
        yield call(new RGWReadRemoteBucketIndexLogInfoCR(sc, source_bs.bucket, &remote_info));
      }

      // 布局读取失败时尚不能细分任务，记录无代号的整桶重试键。
      if (retcode < 0) {
        tn->log(10, SSTR("full sync: failed to read remote bucket info. Writing "
                        << source_bs.shard_id << " to error repo for retry"));
        yield call(rgw::error_repo::write_cr(sync_env->driver->getRados()->get_rados_handle(), error_repo,
                                            rgw::error_repo::encode_key(source_bs, std::nullopt),
                                            timestamp));
        // 重试写错只记日志，仍尝试完成这个全量入口。
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: failed to log " << source_bs.shard_id << " in error repo: retcode=" << retcode));
        }
        // 后续返回使用此调用后的结果，没有单独保存最初的布局错误。
        yield call(marker_tracker->finish(key));
        return set_cr_error(retcode);
      }

      //wait to sync the first shard of the oldest generation and then sync all other shards.
      //if any of the operations fail at any time, write them into error repo for later retry.

      // 逐代按各自的分片数展开，首个分片只在整个遍历中单独等待一次。
      each = remote_info.generations.begin();
      for (; each != remote_info.generations.end(); each++) {
        for (sid = 0; sid < each->num_shards; sid++) {
          source_bs.shard_id = sid;
          // use the error repo and sync status timestamp from the datalog shard corresponding to source_bs
          // 按实际桶分片重新确定重试对象和对应日志时间。
          error_repo = datalog_oid_for_error_repo(sc, sync_env->driver, pool, source_bs);
          timestamp = timestamp_for_bucket_shard(sync_env->driver, sync_status, source_bs);
          // 只有带着负值进入本轮才直接写重试项，首片或窗口报错会提前退出。
          if (retcode < 0) {
            tn->log(10, SSTR("Write " << source_bs.shard_id << " to error repo for retry"));
            yield_spawn_window(rgw::error_repo::write_cr(sync_env->driver->getRados()->get_rados_handle(), error_repo,
                rgw::error_repo::encode_key(source_bs, each->gen),
		timestamp), sc->lcc.adj_concurrency(cct->_conf->rgw_data_sync_spawn_window), std::nullopt);
          } else {
          // 子分片不单独推进整桶索引，跟踪器参数留空。
          shard_cr = data_sync_single_entry(sc, source_bs, each->gen, key, timestamp,
					    lease_cr, bucket_shard_cache, bucket_gen_cache, nullptr, error_repo, tn, false);
          tn->log(10, SSTR("full sync: syncing shard_id " << sid << " of gen " << each->gen));
          // 先等待首个分片完成，避免其余分片同时进入整桶初始化。
          if (first_shard) {
            first_shard = false;
            yield call(shard_cr);
            // 首次同步失败直接回收并退出，未走末尾的整桶结算。
            if (retcode < 0) {
              drain_all();
              return set_cr_error(retcode);
            }
          } else {
            // 窗口回调返回负值会排空并退出，跳过后面的整桶游标结算。
            yield_spawn_window(shard_cr, sc->lcc.adj_concurrency(cct->_conf->rgw_data_sync_spawn_window),
                              [&](uint64_t stack_id, int ret) {
                                if (ret < 0) {
                                  retcode = ret;
                                }
                                return retcode;
                                });
            }
          }
        }
        // 最后一批分片也要检查，回调报错同样会在整桶结算前退出。
        drain_all_cb([&](uint64_t stack_id, int ret) {
                if (ret < 0) {
                  retcode = ret;
                }
                return retcode;
              });
      }

      // 每个全量索引键只在父层完成一次，随后检查游标调用结果。
      yield call(marker_tracker->finish(key));
      if (retcode < 0) {
          return set_cr_error(retcode);
        }

      return set_cr_done();
    }
    return 0;
  }
};

// 全量遍历和增量回放共用数据日志分片的租约、版本与缓存。
class RGWDataBaseSyncShardCR : public RGWCoroutine {
protected:
  // 同步上下文、日志池和日志分片号决定本轮读写范围。
  RGWDataSyncCtx *const sc;
  const rgw_pool& pool;
  const uint32_t shard_id;
  // 父协程持有运行游标，子类可直接更新读取位置。
  rgw_data_sync_marker& sync_marker;
  RGWSyncTraceNodeRef tn;
  // 分开保存进度对象和补偿对象，二者写入互不替代。
  const string& status_oid;
  const rgw_raw_obj& error_repo;
  // 借用总状态和分片版本，持有续租任务以便逐轮复查。
  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr;
  const rgw_data_sync_status& sync_status;
  RGWObjVersionTracker& objv;
  // 两级缓存分别合并同分片任务和同代桶状态。
  boost::intrusive_ptr<rgw::bucket_sync::ShardCache> bucket_shard_cache;
  boost::intrusive_ptr<rgw::bucket_sync::GenCache> bucket_gen_cache;

  // 跟踪器在具体阶段开始时构造，分页结果由异步读写双方共享。
  std::optional<RGWDataSyncShardMarkerTrack> marker_tracker;
  RGWRadosGetOmapValsCR::ResultPtr omapvals;
  // 解析当前索引键时复用桶分片槽。
  rgw_bucket_shard source_bs;

  // 统一解析日志与全量索引中的桶键，并兼容省略分片号的旧键。
  int parse_bucket_key(const std::string& key, rgw_bucket_shard& bs) const {
    int ret = rgw_bucket_parse_bucket_key(sc->env->cct, key,
                                       &bs.bucket, &bs.shard_id);
    //for the case of num_shards 0, shard_id gets a value of -1
    //because of the way bucket instance gets parsed in the absence of shard_id delimiter.
    //interpret it as a non-negative value.
    // 只在解析成功时将负分片号归一为零，保留原始解析错误。
    if (ret == 0) {
      if (bs.shard_id < 0) {
        bs.shard_id = 0;
      }
    }
    return ret;
  }

  // 绑定父级分片状态，转持租约并共享跨任务缓存。
  RGWDataBaseSyncShardCR(
    RGWDataSyncCtx *const _sc, const rgw_pool& pool, const uint32_t shard_id,
    rgw_data_sync_marker& sync_marker, RGWSyncTraceNodeRef tn,
    const string& status_oid, const rgw_raw_obj& error_repo,
    boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
    const rgw_data_sync_status& sync_status,
    RGWObjVersionTracker& objv,
    const boost::intrusive_ptr<rgw::bucket_sync::ShardCache>& bucket_shard_cache,
    const boost::intrusive_ptr<rgw::bucket_sync::GenCache>& bucket_gen_cache)
    : RGWCoroutine(_sc->cct), sc(_sc), pool(pool), shard_id(shard_id),
      sync_marker(sync_marker), tn(tn), status_oid(status_oid),
      error_repo(error_repo), lease_cr(std::move(lease_cr)),
      sync_status(sync_status), objv(objv),
      bucket_shard_cache(bucket_shard_cache), bucket_gen_cache(bucket_gen_cache) {}
};

// 遍历本地全量索引，完成后将分片切到预存的增量位置。
class RGWDataFullSyncShardCR : public RGWDataBaseSyncShardCR {
  // 每次最多从索引读取一百个键值对。
  static constexpr auto OMAP_GET_MAX_ENTRIES = 100;

  // 索引对象名和已遍历数量用于从上次全量位置续扫。
  string oid;
  uint64_t total_entries = 0;
  // 本阶段沿用起始时间，页内容和迭代器跨派发等待保存。
  ceph::real_time entry_timestamp;
  std::map<std::string, bufferlist> entries;
  std::map<std::string, bufferlist>::iterator iter;
  string error_marker;
  // 分开记录失租和失去竞标资格，两者可执行的收尾不同。
  bool lost_lock = false;
  bool lost_bid = false;

public:

  // 沿用外层已取得的分片租约和版本，不额外争锁。
  RGWDataFullSyncShardCR(
    RGWDataSyncCtx *const sc, const rgw_pool& pool, const uint32_t shard_id,
    rgw_data_sync_marker& sync_marker, RGWSyncTraceNodeRef tn,
    const string& status_oid, const rgw_raw_obj& error_repo,
    boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
    const rgw_data_sync_status& sync_status, RGWObjVersionTracker& objv,
    const boost::intrusive_ptr<rgw::bucket_sync::ShardCache>& bucket_shard_cache,
    const boost::intrusive_ptr<rgw::bucket_sync::GenCache>& bucket_gen_cache)
    : RGWDataBaseSyncShardCR(sc, pool, shard_id, sync_marker, tn,
			     status_oid, error_repo, std::move(lease_cr),
			     sync_status, objv, bucket_shard_cache, bucket_gen_cache) {}

  // 恢复本地全量索引扫描，每页开始前检查分片归属。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      tn->log(10, "start full sync");
      // 以源区和日志分片定位建表阶段生成的索引。
      oid = full_data_sync_index_shard_oid(sc->source_zone, shard_id);
      // 用持久进度初始化跟踪器，恢复计数和全量开始时间。
      marker_tracker.emplace(sc, status_oid, sync_marker, tn, objv, shard_id);
      total_entries = sync_marker.pos;
      entry_timestamp = sync_marker.timestamp; // time when full sync started
      do {
        // 失租后停止取页，不能再主动写阶段切换。
        if (!lease_cr->is_locked()) {
          tn->log(1, "lease is lost, abort");
          lost_lock = true;
          break;
          }

        // 竞标落后时让出分片，仍可在持租期间刷新已完成前缀。
        if (!sc->env->bid_manager->is_highest_bidder(shard_id)) {
          tn->log(1, "lost bid");
          lost_bid = true;
          break;
        }

        // 从上次读取键之后取一页，并让结果跨等待存活。
        omapvals = std::make_shared<RGWRadosGetOmapValsCR::Result>();
        yield call(new RGWRadosGetOmapValsCR(sc->env->driver,
					     rgw_raw_obj(pool, oid),
                                             sync_marker.marker,
					     OMAP_GET_MAX_ENTRIES, omapvals));
        // 读错先收回在途任务，保留索引供下轮续扫。
        if (retcode < 0) {
          drain_all();
          return set_cr_error(retcode);
        }
        // 接管本页内容，保留原结果中的续页标志。
        entries = std::move(omapvals->entries);
        if (entries.size() > 0) {
          tn->set_flag(RGW_SNS_FLAG_ACTIVE); /* actually have entries to sync */
        }
        tn->log(20, SSTR("retrieved " << entries.size() << " entries to sync"));
        iter = entries.begin();
        // 逐键解析源桶分片，再决定能否派发整桶任务。
        for (; iter != entries.end(); ++iter) {
          retcode = parse_bucket_key(iter->first, source_bs);
          if (retcode < 0) {
            tn->log(1, SSTR("failed to parse bucket shard: " << iter->first));
            // 坏键只登记可跳过位置，仍不能越过更早的在途任务。
            marker_tracker->try_update_high_marker(iter->first, 0,
						   entry_timestamp);
            continue;
          }
          tn->log(20, SSTR("full sync: " << iter->first));
          // 为可解析入口累计序号，重复在途位置不再次派发。
          total_entries++;
          if (!marker_tracker->start(iter->first, total_entries,
				     entry_timestamp)) {
            tn->log(0, SSTR("ERROR: cannot start syncing " << iter->first
			    << ". Duplicate entry?"));
          } else {
            tn->log(10, SSTR("timestamp for " << iter->first << " is :" << entry_timestamp));
            // 用动态并发窗口限制同时展开的桶数。
            yield_spawn_window(new RGWDataFullSyncSingleEntryCR(
				 sc, pool, source_bs, iter->first, sync_status,
				 error_repo, entry_timestamp, lease_cr,
				 bucket_shard_cache, bucket_gen_cache, &*marker_tracker, tn),
			       sc->lcc.adj_concurrency(cct->_conf->rgw_data_sync_spawn_window),
             std::nullopt);
          }
          // 此处推进分页读取位置，持久进度由完成跟踪器另行写入。
          sync_marker.marker = iter->first;
        }

      // 仅在存储端报告还有数据时继续取页。
      } while (omapvals->more);
      omapvals.reset();

      // 排空只等待任务结束，此处没有回调把各桶任务的失败汇总为阶段错误。
      drain_all();

      tn->unset_flag(RGW_SNS_FLAG_ACTIVE);

      // 竞标落后时尝试刷新完成前缀，即使刷新失败也在下方返回忙。
      if (lost_bid) {
        yield call(marker_tracker->flush());
      // 这里只看取页前记录的标志，排空后不再复查租约或竞标结果。
      } else if (!lost_lock) {
        /* update marker to reflect we're done with full sync */
        sync_marker.state = rgw_data_sync_marker::IncrementalSync;
        // 用建表前保存的日志尾标替换全量索引键，随后清空过渡字段。
        sync_marker.marker = sync_marker.next_step_marker;
        sync_marker.next_step_marker.clear();
        // 带分片版本写入新阶段和起点，成功后才允许清理索引。
        yield call(new RGWSimpleRadosWriteCR<rgw_data_sync_marker>(
              sc->env->dpp, sc->env->driver,
              rgw_raw_obj(pool, status_oid), sync_marker, &objv));
        // 切换写入失败时保留全量索引。
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: failed to set sync marker: retcode=" << retcode));
          return set_cr_error(retcode);
        }

        // clean up full sync index, ignoring errors
        // 删除已消费的索引对象，删除结果不改变下方完成返回。
        yield call(new RGWRadosRemoveCR(sc->env->driver, {pool, oid}));

        // transition to incremental sync
        return set_cr_done();
      }

      // 失租或失去竞标资格均以忙返回，让控制器重新安排分片。
      if (lost_lock || lost_bid) {
        return set_cr_error(-EBUSY);
      }

    }  return 0;
  }
};

// 在同一分片循环内依次消费即时通知、失败记录和远端数据日志。
class RGWDataIncSyncShardCR : public RGWDataBaseSyncShardCR {
  // 重试集合每页最多十项，扫完一轮后间隔六十秒再从头检查。
  static constexpr int max_error_entries = 10;
  static constexpr uint32_t retry_backoff_secs = 60;

  // 与通知写入方共用互斥锁，保护尚未取走的分片集合。
  ceph::mutex& inc_lock;
  bc::flat_set<rgw_data_notify_entry>& modified_shards;

  // 本轮私有集合允许解锁后遍历，期间新通知进入共享集合。
  bc::flat_set<rgw_data_notify_entry> current_modified;
  decltype(current_modified)::iterator modified_iter;

  // 下次重扫时间与重试分页键独立于数据日志位置。
  ceph::coarse_real_time error_retry_time;
  string error_marker;
  // 本页重试键值和迭代位置跨协程让出保存。
  std::map<std::string, bufferlist> error_entries;
  decltype(error_entries)::iterator iter;
  // 重试值给出需求时间，键中可能缺少索引代号。
  ceph::real_time entry_timestamp;
  std::optional<uint64_t> gen;

  // 远端续读位置和本页记录在派发完成前分开保存。
  string next_marker;
  vector<rgw_data_change_log_entry> log_entries;
  // 源端更新时间供跟踪器使用，截断标志决定是否等待。
  real_time last_update;
  decltype(log_entries)::iterator log_iter;
  bool truncated = false;
  // 窗口回调错误与失租、竞标落后分别记录。
  int cbret = 0;
  bool lost_lock = false;
  bool lost_bid = false;

  // 以轮询间隔为上限，必要时缩短等待以赶上下次重试。
  utime_t get_idle_interval() const {
    // 配置以秒给出，转换为可与剩余退避时间比较的时长。
    ceph::timespan interval = std::chrono::seconds(cct->_conf->rgw_data_sync_poll_interval);
    // 零值表示尚未安排下一轮退避。
    if (!ceph::coarse_real_clock::is_zero(error_retry_time)) {
      auto now = ceph::coarse_real_clock::now();
      // 仅用未来的重试时间缩短等待，已到期时保留轮询间隔。
      if (error_retry_time > now) {
        auto d = error_retry_time - now;
        if (interval > d) {
          interval = d;
        }
      }
    }
    // convert timespan -> time_point -> utime_t
    // 等待接口接收相对时长，以零时刻为基准转换。
    return utime_t(ceph::coarse_real_clock::zero() + interval);
  }


public:

  // 从分片执行者借用通知锁和集合，复用全量阶段的缓存与租约。
  RGWDataIncSyncShardCR(
    RGWDataSyncCtx *const sc, const rgw_pool& pool, const uint32_t shard_id,
    rgw_data_sync_marker& sync_marker, RGWSyncTraceNodeRef tn,
    const string& status_oid, const rgw_raw_obj& error_repo,
    boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
    const rgw_data_sync_status& sync_status, RGWObjVersionTracker& objv,
    const boost::intrusive_ptr<rgw::bucket_sync::ShardCache>& bucket_shard_cache,
    const boost::intrusive_ptr<rgw::bucket_sync::GenCache>& bucket_gen_cache,
    ceph::mutex& inc_lock,
    bc::flat_set<rgw_data_notify_entry>& modified_shards)
    : RGWDataBaseSyncShardCR(sc, pool, shard_id, sync_marker, tn,
			     status_oid, error_repo, std::move(lease_cr),
			     sync_status, objv, bucket_shard_cache, bucket_gen_cache),
      inc_lock(inc_lock), modified_shards(modified_shards) {}

  // 每轮先检查归属，再把三种来源汇入同一桶分片调度逻辑。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      tn->log(10, "start incremental sync");
      // 跟踪器从持久游标起步，与后续分页读取位置分离。
      marker_tracker.emplace(sc, status_oid, sync_marker, tn, objv, shard_id);
      do {
        // 失租时退出外层循环，收回子任务后返回取消。
        if (!lease_cr->is_locked()) {
          lost_lock = true;
          tn->log(1, "lease is lost, abort");
          break;
        }

        // 竞标落后时停止接收新工作，保留刷新已完成进度的机会。
        if (!sc->env->bid_manager->is_highest_bidder(shard_id)) {
          tn->log(1, "lost bid");
          lost_bid = true;
          break;
        }
	{
	  // 先清空私有批次，再持锁交换，避免把旧通知送回共享集合。
	  current_modified.clear();
	  std::unique_lock il(inc_lock);
	  current_modified.swap(modified_shards);
	  // 在遍历和派发前释放锁，让通知线程继续追加。
	  il.unlock();
	}

        if (current_modified.size() > 0) {
          tn->set_flag(RGW_SNS_FLAG_ACTIVE); /* actually have entries to sync */
        }
        /* process out of band updates */
        // 逐个检查本批去重后的桶分片，不依赖远端日志页是否有数据。
        for (modified_iter = current_modified.begin();
	     modified_iter != current_modified.end();
	     ++modified_iter) {
	  // 失租只跳出当前通知遍历，外层循环另有归属检查。
	  if (!lease_cr->is_locked()) {
          tn->log(1, "lease is lost, abort");
          lost_lock = true;
          break;
	  }
          // 通知键不可解析时跳过该项，日志轮询仍会继续。
          retcode = parse_bucket_key(modified_iter->key, source_bs);
          if (retcode < 0) {
            tn->log(1, SSTR("failed to parse bucket shard: "
			    << modified_iter->key));
	    continue;
          }
          tn->log(20, SSTR("received async update notification: "
			   << modified_iter->key));
          // 通知本身不推进游标，若执行期间被新日志替换，则由执行者结算新位置。
          spawn(data_sync_single_entry(sc, source_bs, modified_iter->gen, {},
				       ceph::real_time{}, lease_cr,
				       bucket_shard_cache, bucket_gen_cache, &*marker_tracker,
				       error_repo, tn, false), false);
	}

        // 首轮或退避到期后读取重试集合的一页。
        if (error_retry_time <= ceph::coarse_real_clock::now()) {
          /* process bucket shards that previously failed */
          omapvals = std::make_shared<RGWRadosGetOmapValsCR::Result>();
          // 使用独立的重试键续读，避免改变源端日志游标。
          yield call(new RGWRadosGetOmapValsCR(sc->env->driver, error_repo,
                                               error_marker, max_error_entries,
					       omapvals));
          // 此处直接接管结果集合，没有单独按读取返回码退出。
          error_entries = std::move(omapvals->entries);
          tn->log(20, SSTR("read error repo, got " << error_entries.size()
			   << " entries"));
          iter = error_entries.begin();
          // 每个重试项都要复查租约并恢复其原始时间。
          for (; iter != error_entries.end(); ++iter) {
	    if (!lease_cr->is_locked()) {
          tn->log(1, "lease is lost, abort");
          lost_lock = true;
          break;
	    }
            // 在解码前记下原键，坏记录也能按原键清理。
            error_marker = iter->first;
            entry_timestamp = rgw::error_repo::decode_value(iter->second);
            // 优先解码含可选代号的二进制键。
            retcode = rgw::error_repo::decode_key(iter->first, source_bs, gen);
            // 旧文本键只解析桶分片，这里没有显式清空上一项留下的代号。
            if (retcode == -EINVAL) {
              // backward compatibility for string keys that don't encode a gen
              retcode = parse_bucket_key(error_marker, source_bs);
            }
            // 两种途径仍无法解析时按原时间条件异步删除并跳过。
            if (retcode < 0) {
              tn->log(1, SSTR("failed to parse bucket shard: " << error_marker));
              spawn(rgw::error_repo::remove_cr(sc->env->driver->getRados()->get_rados_handle(),
					       error_repo, error_marker,
					       entry_timestamp),
		    false);
              continue;
            }
            tn->log(10, SSTR("gen is " << gen));
            // 没有代号的记录需要重新查询整桶布局并拆分任务。
            if (!gen) {
              // write all full sync obligations for the bucket to error repo
              spawn(new RGWDataIncrementalSyncFullObligationCR(sc, source_bs,
                     error_repo, error_marker, entry_timestamp, tn), false);
            } else {
              tn->log(20, SSTR("handle error entry key="
			       << to_string(source_bs, gen)
			       << " timestamp=" << entry_timestamp));
              // 已知代号可直接补做，标记重试来源使成功路径删除旧记录。
              spawn(data_sync_single_entry(sc, source_bs, gen, "",
					   entry_timestamp, lease_cr,
					   bucket_shard_cache, bucket_gen_cache, &*marker_tracker,
					   error_repo, tn, true), false);
            }
          }
          // 扫到集合末尾后清空分页键，下一轮从头发现新增或残留项。
          if (!omapvals->more) {
            // 用粗粒度实时时钟安排六十秒退避。
            error_retry_time = ceph::coarse_real_clock::now() +
	      make_timespan(retry_backoff_secs);
            error_marker.clear();
          }
        }
        omapvals.reset();

        tn->log(20, SSTR("shard_id=" << shard_id << " sync_marker="
			 << sync_marker.marker));
        // 按当前数据日志游标读取一页，返回的续读位置暂存到另一字段。
        yield call(new RGWReadRemoteDataLogShardCR(sc, shard_id,
						   sync_marker.marker,
                                                   &next_marker, &log_entries,
						   &truncated, &last_update));
        // 缺失分片时继续执行，读协程未替换输出，仍可能遍历上一页的记录。
        if (retcode < 0 && retcode != -ENOENT) {
          tn->log(0, SSTR("ERROR: failed to read remote data log info: ret="
			  << retcode));
          drain_all();
          return set_cr_error(retcode);
        }

        if (log_entries.size() > 0) {
          tn->set_flag(RGW_SNS_FLAG_ACTIVE); /* actually have entries to sync */
        }

        // 逐条登记日志位置，避免异步完成乱序导致游标跨越未完成项。
        for (log_iter = log_entries.begin();
	     log_iter != log_entries.end();
	     ++log_iter) {
	  // 派发期间也要检查租约，失租时停止遍历本页。
	  if (!lease_cr->is_locked()) {
          tn->log(1, "lease is lost, abort");
          lost_lock = true;
          break;
	  }

          tn->log(20, SSTR("shard_id=" << shard_id << " log_entry: " << log_iter->log_id << ":" << log_iter->log_timestamp << ":" << log_iter->entry.key));
          // 从日志负载提取桶实例和分片，不能把日志编号当作桶键。
          retcode = parse_bucket_key(log_iter->entry.key, source_bs);
          if (retcode < 0) {
            tn->log(1, SSTR("failed to parse bucket shard: "
			    << log_iter->entry.key));
            // 无法解析的条目只标记可跳过的位置和时间。
            marker_tracker->try_update_high_marker(log_iter->log_id, 0,
						   log_iter->log_timestamp);
            continue;
          }
          // 按日志编号登记在途项，同一位置不会并发派发两次。
          if (!marker_tracker->start(log_iter->log_id, 0,
				     log_iter->log_timestamp, last_update)) {
            tn->log(0, SSTR("ERROR: cannot start syncing " << log_iter->log_id
			    << ". Duplicate entry?"));
          } else {
            tn->log(1, SSTR("incremental sync on " << log_iter->entry.key  << "shard: " << shard_id << "on gen " << log_iter->entry.gen));
            // 把代号、日志位置和时间交给桶任务，并按动态窗口限制并发。
            yield_spawn_window(data_sync_single_entry(sc, source_bs, log_iter->entry.gen, log_iter->log_id,
                                                      log_iter->log_timestamp, lease_cr,bucket_shard_cache, bucket_gen_cache,
                                                 &*marker_tracker, error_repo, tn, false),
                               sc->lcc.adj_concurrency(cct->_conf->rgw_data_sync_spawn_window),
                               [&](uint64_t stack_id, int ret) {
                                 if (ret < 0) {
                                   tn->log(10, SSTR("data_sync_single_entry returned error: " << ret));
                                   // 回调保存失败码但返回零，留给窗口外统一收尾。
                                   cbret = ret;
                                 }
                                 return 0;
                                });
          }
        }
        // 观察到窗口失败后先排空任务，停止本轮分页。
        if (cbret < 0 ) {
          retcode = cbret;
          drain_all();
          return set_cr_error(retcode);
        }

        tn->log(20, SSTR("shard_id=" << shard_id <<
			 " sync_marker="<< sync_marker.marker
			 << " next_marker=" << next_marker
			 << " truncated=" << truncated));
        // 优先采用服务端续读位置，空位置且有记录才回退到末条编号。
        if (!next_marker.empty()) {
          sync_marker.marker = next_marker;
        } else if (!log_entries.empty()) {
          sync_marker.marker = log_entries.back().log_id;
        }
        // 还有下一页时直接续读，追到页尾才允许等待通知或超时。
        if (!truncated) {
          // we reached the end, wait a while before checking for more
          tn->unset_flag(RGW_SNS_FLAG_ACTIVE);
	  yield wait(get_idle_interval());
	}
      } while (true);

      // 退出前回收子协程，避免释放其借用的跟踪器。
      drain_all();

      // 竞标落后仍尝试刷新完成前缀，随后固定返回忙交给退避控制器。
      if (lost_bid) {
        yield call(marker_tracker->flush());
        return set_cr_error(-EBUSY);
      // 失租返回取消，不再主动发起进度刷新。
      } else if (lost_lock) {
        return set_cr_error(-ECANCELED);
      }

    }
    return 0;
  }
};

// 为单个数据日志分片争取租约，在同一次持有期间衔接全量和增量。
class RGWDataSyncShardCR : public RGWCoroutine {
  // 源区、日志池和分片号共同确定状态对象范围。
  RGWDataSyncCtx *const sc;
  const rgw_pool pool;
  const uint32_t shard_id;
  // 分片游标引用可在重读后更新，整体快照供跨分片取时间。
  rgw_data_sync_marker& sync_marker;
  rgw_data_sync_status sync_status;
  const RGWSyncTraceNodeRef tn;
  // 对象版本约束本分片写入，退避标志回传给外层控制器。
  RGWObjVersionTracker& objv;
  bool *reset_backoff;

  // 通知线程和增量循环通过这把进程内锁交换待处理集合。
  ceph::mutex inc_lock = ceph::make_mutex("RGWDataSyncShardCR::inc_lock");
  ceph::condition_variable inc_cond;

  RGWDataSyncEnv *const sync_env{ sc->env };

  // 重试对象沿用分片对象名，另加后缀隔离补偿记录。
  const string status_oid{ RGWDataSyncStatusManager::shard_obj_name(
      sc->source_zone, shard_id) };
  const rgw_raw_obj error_repo{ pool, status_oid + ".retry" };

  // target number of entries to cache before recycling idle ones
  // 每个分片执行者各自创建两级缓存，目标容量各为二百五十六项。
  static constexpr size_t target_cache_size = 256;
  boost::intrusive_ptr<rgw::bucket_sync::ShardCache> bucket_shard_cache{
      rgw::bucket_sync::ShardCache::create(target_cache_size)};
  boost::intrusive_ptr<rgw::bucket_sync::GenCache> bucket_gen_cache{
      rgw::bucket_sync::GenCache::create(target_cache_size)};

  // 保留续租协程和独立执行栈，主任务等待期间仍可续租。
  boost::intrusive_ptr<RGWContinuousLeaseCR> lease_cr;
  boost::intrusive_ptr<RGWCoroutinesStack> lease_stack;

  // 集合合并重复通知，增量循环在锁内整批取走。
  bc::flat_set<rgw_data_notify_entry> modified_shards;

public:
  // 接收控制器长期持有的游标和版本，复制本轮总状态。
  RGWDataSyncShardCR(RGWDataSyncCtx* const _sc, const rgw_pool& pool,
                     const uint32_t shard_id, rgw_data_sync_marker& marker,
                     const rgw_data_sync_status& sync_status,
                     RGWSyncTraceNodeRef& tn, RGWObjVersionTracker& objv, bool *reset_backoff)
    : RGWCoroutine(_sc->cct), sc(_sc), pool(pool), shard_id(shard_id),
      sync_marker(marker), sync_status(sync_status), tn(tn),
      objv(objv), reset_backoff(reset_backoff) {
    set_description() << "data sync shard source_zone=" << sc->source_zone
		      << " shard_id=" << shard_id;
  }

  // 销毁时中止尚未退出的租约任务。
  ~RGWDataSyncShardCR() override {
    if (lease_cr) {
      lease_cr->abort();
    }
  }

  // 通知入口与增量批次交换互斥，防止集合并发修改。
  void append_modified_shards(bc::flat_set<rgw_data_notify_entry>& entries) {
    std::lock_guard l{inc_lock};
    modified_shards.insert(entries.begin(), entries.end());
  }

  // 竞标决定是否尝试，实际取得分片租约后才开始读取进度。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {

      // 本机不是最高出价者时返回忙，不发起争锁。
      if (!sc->env->bid_manager->is_highest_bidder(shard_id)) {
        tn->log(10, "not the highest bidder");
        return set_cr_error(-EBUSY);
      }

      // 启动独立续租任务，被唤醒后反复检查持锁状态。
      yield init_lease_cr();
      while (!lease_cr->is_locked()) {
        // 争锁任务先结束时收回子任务并保留其错误。
        if (lease_cr->is_done()) {
          tn->log(5, "failed to take lease");
          set_status("lease lock failed, early abort");
          drain_all();
          return set_cr_error(lease_cr->get_ret_status());
        }
        // 尚在争锁时休眠，等待租约协程唤醒。
        set_sleeping(true);
        yield;
      }
      // 成功获得租约后告知控制器重置失败退避。
      *reset_backoff = true;
      tn->log(10, "took lease");
      /* Reread data sync status to fetch latest marker and objv */
      // 清除旧版本，重读前任持有者在争锁期间可能写下的进度。
      objv.clear();
      yield call(new RGWSimpleRadosReadCR<rgw_data_sync_marker>(sync_env->dpp, sync_env->driver,
                                                             rgw_raw_obj(pool, status_oid),
                                                             &sync_marker, true, &objv));
      // 读取失败先要求停租并等待退出，不能用旧游标继续。
      if (retcode < 0) {
        lease_cr->go_down();
        drain_all();
        return set_cr_error(retcode);
      }

      // 每次阶段返回后重查共享游标，允许全量直接转入增量。
      while (true) {
	if (sync_marker.state == rgw_data_sync_marker::FullSync) {
	  // 全量阶段交给索引遍历协程，沿用本次租约和缓存。
	  yield call(new RGWDataFullSyncShardCR(sc, pool, shard_id,
						sync_marker, tn,
						status_oid, error_repo,
						lease_cr, sync_status,
						objv, bucket_shard_cache, bucket_gen_cache));
	  // 全量失败包括竞标让出，都先停租再向控制器返回。
	  if (retcode < 0) {
	    if (retcode != -EBUSY) {
	      tn->log(10, SSTR("full sync failed (retcode=" << retcode << ")"));
	    }
	    lease_cr->go_down();
	    drain_all();
	    return set_cr_error(retcode);
	  }
	} else if (sync_marker.state == rgw_data_sync_marker::IncrementalSync) {
	  // 增量阶段额外接收通知锁和集合，消费持租期间累积的更新。
	  yield call(new RGWDataIncSyncShardCR(sc, pool, shard_id,
					       sync_marker, tn,
					       status_oid, error_repo,
					       lease_cr, sync_status,
					       objv, bucket_shard_cache, bucket_gen_cache,
					       inc_lock, modified_shards));
	  // 增量异常退出同样等待续租任务收尾。
	  if (retcode < 0) {
	    if (retcode != -EBUSY) {
	      tn->log(10, SSTR("incremental sync failed (retcode=" << retcode
			       << ")"));
	    }
	    lease_cr->go_down();
	    drain_all();
	    return set_cr_error(retcode);
	  }
	} else {
	  // 未识别阶段不能猜测起点，停租后返回输入输出错误。
	  lease_cr->go_down();
	  drain_all();
	  return set_cr_error(-EIO);
	}
      }
    }
    return 0;
  }

  // 在本分片状态对象上建立持续租约。
  void init_lease_cr() {
    set_status("acquiring sync lock");
    // 配置值按秒作为锁的有效期。
    uint32_t lock_duration = cct->_conf->rgw_sync_lease_period;
    string lock_name = "sync_lock";
    // 更换租约前中止仍被引用的旧任务。
    if (lease_cr) {
      lease_cr->abort();
    }
    auto driver = sync_env->driver;
    // 以当前协程为唤醒目标，续租任务用同一凭据每隔半个租期尝试续锁。
    lease_cr.reset(new RGWContinuousLeaseCR(sync_env->async_rados, driver,
                                            rgw_raw_obj(pool, status_oid),
                                            lock_name, lock_duration, this,
					    &sc->lcc, sync_env->counters));
    // 独立派发续租并保存执行栈引用。
    lease_stack.reset(spawn(lease_cr.get(), false));
  }
};

// 在多次争锁尝试之间保留分片进度，失败后按退避策略重建执行者。
class RGWDataSyncShardControlCR : public RGWBackoffControlCR {
  // 访问同一源区和日志池以重读分片状态。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  rgw_pool pool;

  // 控制器拥有游标与总状态副本，版本槽来自上层数组。
  uint32_t shard_id;
  rgw_data_sync_marker sync_marker;
  rgw_data_sync_status sync_status;

  RGWSyncTraceNodeRef tn;
  RGWObjVersionTracker& objv;
public:
  // 关闭遇错立即退出，让基类对失败执行退避重试。
  RGWDataSyncShardControlCR(RGWDataSyncCtx *_sc, const rgw_pool& _pool,
                           uint32_t _shard_id, rgw_data_sync_marker& _marker,
                           const rgw_data_sync_status& sync_status,
                           RGWObjVersionTracker& objv,
                           RGWSyncTraceNodeRef& _tn_parent)
          : RGWBackoffControlCR(_sc->cct, false),
          sc(_sc), sync_env(_sc->env),
          pool(_pool),
          shard_id(_shard_id),
          sync_marker(_marker), sync_status(sync_status), objv(objv) {
    tn = sync_env->sync_tracer->add_node(_tn_parent, "shard", std::to_string(shard_id));
  }

  // 每次重试创建新的分片执行者，传入可重置退避的标志。
  RGWCoroutine *alloc_cr() override {
    return new RGWDataSyncShardCR(sc, pool, shard_id, sync_marker, sync_status, tn, objv, backoff_ptr());
  }

  // 主任务成功退出后才由基类调用收尾读取，刷新本地游标和版本。
  RGWCoroutine *alloc_finisher_cr() override {
    return new RGWSimpleRadosReadCR<rgw_data_sync_marker>(sync_env->dpp, sync_env->driver,
                                                          rgw_raw_obj(sync_env->svc->zone->get_zone_params().log_pool, RGWDataSyncStatusManager::shard_obj_name(sc->source_zone, shard_id)),
                                                          &sync_marker, true, &objv);
  }

  // 转发通知时锁住当前执行者指针，避免与退避控制器更换任务交错。
  void append_modified_shards(bc::flat_set<rgw_data_notify_entry>& keys) {
    std::lock_guard l{cr_lock()};

    RGWDataSyncShardCR *cr = static_cast<RGWDataSyncShardCR *>(get_cr());
    // 两轮尝试之间可能没有执行者，此时依赖后续日志轮询。
    if (!cr) {
      return;
    }

    // 保持控制器锁再进入分片通知锁，确保目标在追加期间存活。
    cr->append_modified_shards(keys);
  }
};

// 周期性发出分片竞标通知，让各工作者更新分工判断。
class RGWDataSyncShardNotifyCR : public RGWCoroutine {
  // 从共享环境取得竞标管理器。
  RGWDataSyncEnv *sync_env;
  RGWSyncTraceNodeRef tn;

public:
  // 通知协程与源区控制器共用运行环境。
  RGWDataSyncShardNotifyCR(RGWDataSyncEnv *_sync_env, RGWSyncTraceNodeRef& _tn)
    : RGWCoroutine(_sync_env->cct),
      sync_env(_sync_env), tn(_tn) {}

  // 持续通知直至上层取消该执行栈。
  int operate(const DoutPrefixProvider* dpp) override
  {
    reenter(this) {
      for (;;) {
        set_status("sync lock notification");
        // 等本轮通知结束，失败只记录并继续下一轮。
        yield call(sync_env->bid_manager->notify_cr());
        if (retcode < 0) {
          tn->log(5, SSTR("ERROR: failed to notify bidding information retcode=" << retcode));
        }

        set_status("sleeping");
        // 每轮间隔一个配置租期，单位为秒。
        yield wait(utime_t(cct->_conf->rgw_sync_lease_period, 0));
      }

    }
    return 0;
  }
};

// 统筹一个源区的状态恢复、建表和长期分片同步。
class RGWDataSyncCR : public RGWCoroutine {
  // 源区连接和远端分片数来自启动入口。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  uint32_t num_shards;

  // 总状态包含分片游标，版本数组按同一分片号寻址。
  rgw_data_sync_status sync_status;
  std::vector<RGWObjVersionTracker> objvs;

  // 保护分片控制器表，防止通知查找与启动注册并发修改映射。
  ceph::mutex shard_crs_lock =
    ceph::make_mutex("RGWDataSyncCR::shard_crs_lock");
  map<int, RGWDataSyncShardControlCR *> shard_crs;

  // 向源区退避控制器报告阶段推进。
  bool *reset_backoff;

  RGWSyncTraceNodeRef tn;

  // 实际对象操作由当前同步模块提供。
  RGWDataSyncModule *data_sync_module{nullptr};

  // 分别保留初始化续租栈和长期通知栈，停租时不等待通知结束。
  boost::intrusive_ptr<RGWContinuousLeaseCR> init_lease;
  boost::intrusive_ptr<RGWCoroutinesStack> lease_stack;
  boost::intrusive_ptr<RGWCoroutinesStack> notify_stack;

  // 总对象版本只用于源区阶段切换。
  RGWObjVersionTracker obj_version;
public:
  // 绑定远端分片规模和上层的退避控制标志。
  RGWDataSyncCR(RGWDataSyncCtx *_sc, uint32_t _num_shards, RGWSyncTraceNodeRef& _tn, bool *_reset_backoff) : RGWCoroutine(_sc->cct),
                                                      sc(_sc), sync_env(_sc->env),
                                                      num_shards(_num_shards),
                                                      reset_backoff(_reset_backoff), tn(_tn) {

  }

  // 释放注册表持有的控制器引用，并中止遗留初始化租约。
  ~RGWDataSyncCR() override {
    for (auto iter : shard_crs) {
      iter.second->put();
    }
    if (init_lease) {
      init_lease->abort();
    }
  }

  // 先恢复持久阶段，只有准备工作未完成时才竞争总租约。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {

      yield {
        ldpp_dout(dpp, 10) << "broadcast sync lock notify" << dendl;
        // 单独启动周期通知，使状态恢复期间也能参与分片分工。
        notify_stack.reset(spawn(new RGWDataSyncShardNotifyCR(sync_env, tn), false));
      }

      /* read sync status */
      // 一次恢复总状态、分片进度和各自版本。
      yield call(new RGWReadDataSyncStatusCoroutine(sc, &sync_status,
                                                    &obj_version, objvs));

      // 从当前模块实例取得本轮使用的数据处理器。
      data_sync_module = sync_env->sync_module->get_data_handler();

      // 初读允许总对象缺失，其他错误交给外层重试。
      if (retcode < 0 && retcode != -ENOENT) {
        tn->log(0, SSTR("ERROR: failed to fetch sync status, retcode=" << retcode));
        return set_cr_error(retcode);
      }

      // 已处于同步阶段时各分片自行争锁，无需再串行建表。
      if ((rgw_data_sync_info::SyncState)sync_status.sync_info.state !=
	  rgw_data_sync_info::StateSync) {
	// 为初始化阶段单独启动总对象续租任务。
	init_lease.reset(
	  RGWInitDataSyncStatusCoroutine::continuous_lease_cr(sc, this));
	yield lease_stack.reset(spawn(init_lease.get(), false));

	// 休眠返回后复查是否取得租约或争锁任务已终止。
	while (!init_lease->is_locked()) {
	  if (init_lease->is_done()) {
	    tn->log(5, "ERROR: failed to take data sync status lease");
	    set_status("lease lock failed, early abort");
	    // 只排空有限任务，周期通知栈不会自行完成。
	    drain_all_but_stack(notify_stack.get());
	    return set_cr_error(init_lease->get_ret_status());
	  }
	  tn->log(5, "waiting on data sync status lease");
	  yield set_sleeping(true);
	}
	tn->log(5, "acquired data sync status lease");

	// Reread sync status now that we've acquired the lock!
	// 清除争锁前的版本并重读，避免重复执行其他持有者已完成的阶段。
	obj_version.clear();
	// 争锁可创建正文为空的对象，读取器会把空正文解成默认初始状态。
	yield call(new RGWReadDataSyncStatusCoroutine(sc, &sync_status, &obj_version, objvs));
	// 持锁重读与初读不同，此处任何负值都会退出。
	if (retcode < 0) {
	  tn->log(0, SSTR("ERROR: failed to fetch sync status, retcode=" << retcode));
	  return set_cr_error(retcode);
	}
      }

      /* state: init status */
      // 仅初始阶段才生成新实例并采集各分片交接位置。
      if ((rgw_data_sync_info::SyncState)sync_status.sync_info.state == rgw_data_sync_info::StateInit) {
        tn->log(20, SSTR("init"));
        sync_status.sync_info.num_shards = num_shards;
        uint64_t instance_id;
        instance_id = ceph::util::generate_random_number<uint64_t>();
        // 初始化协程共享当前租约，完成后可能直接进入建表阶段。
        yield call(new RGWInitDataSyncStatusCoroutine(sc, num_shards, instance_id, tn,
                                                      &sync_status, init_lease, obj_version, objvs));
        // 初始化失败时先停止续租，排空除通知外的子任务。
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: failed to init sync, retcode=" << retcode));
	  init_lease->go_down();
	  drain_all_but_stack(notify_stack.get());
          return set_cr_error(retcode);
        }
        // sets state = StateBuildingFullSyncMaps

        // 已推进初始化，下一次失败从较短退避开始。
        *reset_backoff = true;
      }

      // 恢复或新建都使用持久实例号初始化模块。
      data_sync_module->init(sc, sync_status.sync_info.instance_id);

      // 建表阶段可以由上轮中断后重入，无需重新取日志起点。
      if  ((rgw_data_sync_info::SyncState)sync_status.sync_info.state == rgw_data_sync_info::StateBuildingFullSyncMaps) {
        tn->log(10, SSTR("building full sync maps"));
        /* call sync module init here */
        sync_status.sync_info.num_shards = num_shards;
        // 先等待模块自身的初始化，失败时不启动索引构建。
        yield call(data_sync_module->init_sync(dpp, sc));
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: sync module init_sync() failed, retcode=" << retcode));
          return set_cr_error(retcode);
        }

        // 模块调用可能耗时，建表前复查租约，失租即取消。
        if (!init_lease->is_locked()) {
          init_lease->go_down();
          drain_all_but_stack(notify_stack.get());
          return set_cr_error(-ECANCELED);
        }
        /* state: building full sync maps */
        // 等待本地全量索引生成，失败时不发布同步阶段。
        yield call(new RGWListBucketIndexesCR(sc, &sync_status, objvs));
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: failed to build full sync maps, retcode=" << retcode));
          return set_cr_error(retcode);
        }
        // 先改变内存状态，随后仍须验证租约并写回总对象。
        sync_status.sync_info.state = rgw_data_sync_info::StateSync;

        // 长时间建表后再次确认写入资格。
        if (!init_lease->is_locked()) {
          init_lease->go_down();
          drain_all_but_stack(notify_stack.get());
          return set_cr_error(-ECANCELED);
        }
        /* update new state */
        // 用总对象版本写入同步阶段，失败时不能启动分片执行者。
        yield call(set_sync_info_cr());
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: failed to write sync status, retcode=" << retcode));
          return set_cr_error(retcode);
        }

        // 阶段发布成功后通知外层重置退避。
        *reset_backoff = true;
      }

      // 启动模块的同步服务，失败则结束本轮。
      yield call(data_sync_module->start_sync(dpp, sc));
      if (retcode < 0) {
        tn->log(0, SSTR("ERROR: failed to start sync, retcode=" << retcode));
        return set_cr_error(retcode);
      }

      // 只有同步阶段才把处理权交给各分片控制器。
      if ((rgw_data_sync_info::SyncState)sync_status.sync_info.state == rgw_data_sync_info::StateSync) {
        if (init_lease) {
          // 停止总租约并回收其执行栈，保留竞标通知。
          init_lease->go_down();
          drain_all_but_stack(notify_stack.get());
          init_lease.reset();
          lease_stack.reset();
        }
        yield {
          tn->log(10, SSTR("spawning " << num_shards << " shards sync"));
          // 按恢复出的分片逐个绑定对应游标和版本槽。
          for (map<uint32_t, rgw_data_sync_marker>::iterator iter = sync_status.sync_markers.begin();
               iter != sync_status.sync_markers.end(); ++iter) {
            RGWDataSyncShardControlCR *cr = new RGWDataSyncShardControlCR(sc, sync_env->svc->zone->get_zone_params().log_pool,
                                                                          iter->first, iter->second, sync_status, objvs[iter->first], tn);
            // 注册表另持一个引用，通知线程可在锁内查找。
            cr->get();
            shard_crs_lock.lock();
            shard_crs[iter->first] = cr;
            // 先释放注册表锁再派发，避免持锁跨越协程执行。
            shard_crs_lock.unlock();
            spawn(cr, true);
          }
        }
      }

      // 分片运行结束后主动取消长期通知，再排空其余任务。
      notify_stack->cancel();
      drain_all();

      return set_cr_done();
    }
    return 0;
  }

  // 构造总状态条件写，分片游标由各自对象独立维护。
  RGWCoroutine *set_sync_info_cr() {
    return new RGWSimpleRadosWriteCR<rgw_data_sync_info>(sync_env->dpp, sync_env->driver,
                                                         rgw_raw_obj(sync_env->svc->zone->get_zone_params().log_pool, RGWDataSyncStatusManager::sync_status_oid(sc->source_zone)),
                                                         sync_status.sync_info, &obj_version);
  }

  // 外部通知在分片表锁内完成查找和转发，注册路径不能同时改表。
  void wakeup(int shard_id, bc::flat_set<rgw_data_notify_entry>& entries) {
    std::lock_guard l{shard_crs_lock};
    map<int, RGWDataSyncShardControlCR *>::iterator iter = shard_crs.find(shard_id);
    // 尚未注册的分片没有可唤醒的任务。
    if (iter == shard_crs.end()) {
      return;
    }
    // 先追加变更再唤醒，避免执行者醒来时看不到这一批。
    iter->second->append_modified_shards(entries);
    iter->second->wakeup();
  }
};

// 默认模块用拉取协程复制对象，普通删除和创建删除标记共用移除协程。
class RGWDefaultDataSyncModule : public RGWDataSyncModule {
public:
  RGWDefaultDataSyncModule() {}

  // 拉取对象时携带版本纪元和跨区轨迹。
  RGWCoroutine *sync_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc,
                            rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key,
                            std::optional<uint64_t> versioned_epoch,
                            const rgw_zone_set_entry& source_trace_entry,
                            rgw_zone_set *zones_trace) override;
  // 删除使用源修改时间和版本信息约束目标操作。
  RGWCoroutine *remove_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) override;
  // 创建删除标记时需要额外传递源条目所有者。
  RGWCoroutine *create_delete_marker(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime,
                                     rgw_bucket_entry_owner& owner, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) override;
};

// 默认实例内嵌数据处理器，调用者借用其地址。
class RGWDefaultSyncModuleInstance : public RGWSyncModuleInstance {
  RGWDefaultDataSyncModule data_handler;
public:
  RGWDefaultSyncModuleInstance() {}
  // 处理器的生命周期随模块实例结束。
  RGWDataSyncModule *get_data_handler() override {
    return &data_handler;
  }
  // 默认同步目标允许用户写入。
  bool supports_user_writes() override {
    return true;
  }
};

// 用新的默认实例替换调用方持有的模块引用。
int RGWDefaultSyncModule::create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance)
{
  instance->reset(new RGWDefaultSyncModuleInstance());
  return 0;
}

// 为用户模式复制加载身份、用户策略和可选访问控制列表。
int RGWUserPermHandler::Init::operate() {
  // 按规则指定的用户读取本地账户，加载失败直接中止授权。
  auto user = driver->get_user(uid);
  ret = user->load_user(dpp, null_yield);
  if (ret < 0) {
    return ret;
  }

  // 转换旧认证信息并收集身份策略，转换失败保留具体错误。
  auto result = rgw::auth::transform_old_authinfo(
      dpp, null_yield, driver, user.get(), &info->user_policies);
  if (!result) {
    return result.error();
  }
  // 接管身份对象，使后续桶权限上下文能借用它。
  info->identity = std::move(result).value();

  // 用户可没有访问控制列表，属性损坏则必须上报。
  ret = RGWUserPermHandler::policy_from_attrs(cct, user->get_attrs(), &info->user_acl);
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }

  return 0;
}

// 将用户身份与目标桶的权限属性组合成一次授权上下文。
int RGWUserPermHandler::Bucket::init(RGWUserPermHandler *handler,
                                     const RGWBucketInfo& bucket_info,
                                     const map<string, bufferlist>& bucket_attrs)
{
  // 沿用处理器的身份和策略环境，避免重新加载用户。
  dpp = handler->dpp;
  cct = handler->cct;
  info = handler->info;

  // 目标桶必须能解出访问控制列表，缺失也会返回错误。
  int r = RGWUserPermHandler::policy_from_attrs(cct, bucket_attrs, &bucket_acl);
  if (r < 0) {
    return r;
  }

  // load bucket policy
  try {
    // 在目标租户范围解析桶策略，异常按拒绝访问处理。
    bucket_policy = get_iam_policy_from_attr(cct, bucket_attrs, bucket_info.bucket.tenant);
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 0) << "ERROR: reading IAM Policy: " << e.what() << dendl;
    return -EACCES;
  }

  // 用对象写入者模式和身份权限掩码构造桶权限状态。
  ps.emplace(cct,
             info->env,
             info->identity.get(),
             bucket_info,
             rgw::s3::ObjectOwnership::ObjectWriter,
             info->identity->get_perm_mask(),
             false, /* defer to bucket acls */
             nullptr, /* referer */
             false); /* request_payer */

  return 0;
}

// 针对实际目标对象判断复制操作是否获准。
bool RGWUserPermHandler::Bucket::verify_bucket_permission(const rgw_obj_key& obj_key, const uint64_t op) const
{
  // 管理员无需进一步检查桶策略。
  if (ps->identity->is_admin()) {
    ldpp_dout(dpp, 4) << "admin user, no need to check permissions" << dendl;
    return true;
  }

  // 用目标桶和对象键构造策略匹配的资源标识。
  const rgw_obj obj(ps->bucket_info.bucket, obj_key);
  const auto arn = rgw::ARN(obj);

  // 账户身份需要区分根身份与跨账户访问。
  if (ps->identity->get_account()) {
    const bool account_root = (ps->identity->get_identity_type() == TYPE_ROOT);
    // 身份不拥有桶时，身份侧和资源侧必须各自授权。
    if (!ps->identity->is_owner_of(bucket_acl.get_owner().id)) {
      ldpp_dout(dpp, 4) << "cross-account request for bucket owner "
          << bucket_acl.get_owner().id << " != " << ps->identity->get_aclowner().id << dendl;
      constexpr bool cross_account = true;
      // cross-account requests evaluate the identity-based policies separately
      // from the resource-based policies and require Allow from both
      // 先检查用户策略，再独立检查目标桶策略和访问控制列表。
      return ::verify_bucket_permission(dpp, &(*ps), arn, account_root, {}, {}, {},
                                      info->user_policies, {}, op, cross_account)
          && ::verify_bucket_permission(dpp, &(*ps), arn, false, info->user_acl,
                                      bucket_acl, bucket_policy, {}, {}, op, cross_account);
    } else {
      constexpr bool cross_account = false;
      // don't consult acls for same-account access. require an Allow from
      // either identity- or resource-based policy
      // 同账户时合并桶策略和用户策略作一次权限判断。
      return ::verify_bucket_permission(dpp, &(*ps), arn, account_root, {}, {},
                                      bucket_policy, info->user_policies,
                                      {}, op, cross_account);
    }
  }
  // 非账户身份按普通用户路径同时传入两级访问控制列表。
  constexpr bool account_root = false;
  constexpr bool cross_account = false;
  return ::verify_bucket_permission(dpp, &(*ps), arn, account_root,
                                  info->user_acl, bucket_acl,
                                  bucket_policy, info->user_policies,
                                  {}, op, cross_account);
}

// 单独返回策略效果，让标签复制区分显式拒绝和未表态。
rgw::IAM::Effect RGWUserPermHandler::Bucket::evaluate_iam_policies(const rgw_obj_key& obj_key, const uint64_t op) const
{
  // 管理员直接得到允许效果。
  if (ps->identity->is_admin()) {
    ldpp_dout(dpp, 4) << "admin user, no need to check permissions" << dendl;
    return rgw::IAM::Effect::Allow;
  }

  // 对同一目标资源合并评估桶策略和用户策略。
  const rgw_obj obj(ps->bucket_info.bucket, obj_key);
  const auto arn = rgw::ARN(obj);
  const bool account_root = (ps->identity->get_identity_type() == TYPE_ROOT);

  constexpr bool cross_account = false;
  // 保留策略的三态结果，供调用处决定是否保留标签。
  return ::evaluate_iam_policies(dpp,
                                 ps->env,
                                 *ps->identity,
                                 account_root,
                                 op, arn, arn,
                                 bucket_policy,
                                 info->user_policies,
                                 {}, cross_account);
}

// 解码访问控制属性，区分缺失与内容损坏。
int RGWUserPermHandler::policy_from_attrs(CephContext *cct,
                                          const map<string, bufferlist>& attrs,
                                          RGWAccessControlPolicy *acl) {
  auto aiter = attrs.find(RGW_ATTR_ACL);
  // 缺失交由用户或桶初始化路径分别决定是否容忍。
  if (aiter == attrs.end()) {
    return -ENOENT;
  }
  auto iter = aiter->second.begin();
  try {
    // 二进制格式无效时返回输入输出错误，不能视作空权限。
    acl->decode(iter);
  } catch (buffer::error& err) {
    ldout(cct, 0) << "ERROR: " << __func__ << "(): could not decode policy, caught buffer::error" << dendl;
    return -EIO;
  }

  return 0;
}

// 在实际拉取对象时按返回的标签复核策略，决定目标所有者和放置规则。
class RGWFetchObjFilter_Sync : public RGWFetchObjFilter_Default {
  // 保留管道副本及预查询选出的目标参数供第二次匹配。
  rgw_bucket_sync_pipe sync_pipe;

  std::optional<rgw_sync_pipe_dest_params> verify_dest_params;

  // 可选字段保留对象修改时间、实体标签和大小的表示。
  std::optional<ceph::real_time> mtime;
  std::optional<string> etag;
  std::optional<uint64_t> obj_size;

  std::unique_ptr<rgw::auth::Identity> identity;

  // 与外层拉取协程共享重试信号，区别规则变化与一般失败。
  std::shared_ptr<bool> need_retry;

public:
  // 接管预查参数，每轮过滤前清除上次的重试信号。
  RGWFetchObjFilter_Sync(rgw_bucket_sync_pipe& _sync_pipe,
                         std::optional<rgw_sync_pipe_dest_params>&& _verify_dest_params,
                         std::shared_ptr<bool>& _need_retry) : sync_pipe(_sync_pipe),
                                         verify_dest_params(std::move(_verify_dest_params)),
                                         need_retry(_need_retry) {
    *need_retry = false;
  }

  // 过滤通过后可向写入方返回所有者覆盖值和放置规则地址。
  int filter(CephContext *cct,
             const rgw_obj_key& source_key,
             const RGWBucketInfo& dest_bucket_info,
             std::optional<rgw_placement_rule> dest_placement_rule,
             const map<string, bufferlist>& obj_attrs,
             std::optional<rgw_user> *poverride_owner,
             const rgw_placement_rule **prule) override;
};

// 用实际传输的对象属性复查目标参数，阻止沿用已经失效的选择。
int RGWFetchObjFilter_Sync::filter(CephContext *cct,
                                   const rgw_obj_key& source_key,
                                   const RGWBucketInfo& dest_bucket_info,
                                   std::optional<rgw_placement_rule> dest_placement_rule,
                                   const map<string, bufferlist>& obj_attrs,
                                   std::optional<rgw_user> *poverride_owner,
                                   const rgw_placement_rule **prule)
{
  // 无匹配规则按前置条件失败返回，上层可将其视作跳过。
  int abort_err = -ERR_PRECONDITION_FAILED;

  rgw_sync_pipe_params params;

  RGWObjTags obj_tags;

  // 仅在存在标签属性时解码，缺失时用空标签集合匹配。
  auto iter = obj_attrs.find(RGW_ATTR_TAGS);
  if (iter != obj_attrs.end()) {
    try {
      auto it = iter->second.cbegin();
      obj_tags.decode(it);
    // 标签解码异常仅记日志，随后仍用现有标签集合匹配规则。
    } catch (buffer::error &err) {
      ldout(cct, 0) << "ERROR: " << __func__ << ": caught buffer::error couldn't decode TagSet " << dendl;
    }
  }

  // 以源对象键和实际标签选择完整管道参数。
  if (!sync_pipe.info.handler.find_obj_params(source_key,
                                              obj_tags.get_tags(),
                                              &params)) {
    return abort_err;
  }

  // 只有提供了预查结果才比较两次选出的目标配置。
  if (verify_dest_params &&
      !(*verify_dest_params == params.dest)) {
    /* raced! original dest params were different, will need to retry */
    ldout(cct, 0) << "WARNING: " << __func__ << ": pipe dest params are different than original params, must have raced with object rewrite, retrying" << dendl;
    // 先设置共享信号再返回取消，使外层重新查询和授权。
    *need_retry = true;
    return -ECANCELED;
  }

  std::optional<std::map<string, bufferlist> > new_attrs;

  // 规则要求转换访问控制时才考虑覆盖所有者。
  if (params.dest.acl_translation) {
    rgw_user& acl_translation_owner = params.dest.acl_translation->owner;
    // 空所有者保留默认处理。
    if (!acl_translation_owner.empty()) {
      // 用户模式只能把所有者转换为目标桶所有者。
      if (params.mode == rgw_sync_pipe_params::MODE_USER &&
          rgw_owner{acl_translation_owner} != dest_bucket_info.owner) {
        ldout(cct, 0) << "ERROR: " << __func__ << ": acl translation was requested, but user (" << acl_translation_owner
          << ") is not dest bucket owner (" << dest_bucket_info.owner << ")" << dendl;
        return -EPERM;
      }
      // 通过输出参数把通过校验的所有者交给写入方。
      *poverride_owner = acl_translation_owner;
    }
  }

  // 调用方没有指定放置规则时才应用策略中的存储类别。
  if (!dest_placement_rule &&
      params.dest.storage_class) {
    // 保留指定类别并从目标桶继承其余放置参数。
    dest_rule.storage_class = *params.dest.storage_class;
    dest_rule.inherit_from(dest_bucket_info.placement_rule);
    dest_placement_rule = dest_rule;
    // 返回过滤器成员地址，避免引用局部可选值。
    *prule = &dest_rule;
  }

  // 把补齐后的目标规则和所有者传给默认过滤流程。
  return RGWFetchObjFilter_Default::filter(cct,
                                           source_key,
                                           dest_bucket_info,
                                           dest_placement_rule,
                                           obj_attrs,
                                           poverride_owner,
                                           prule);
}

// 按策略选择复制身份，授权后异步拉取对象，规则变化时重新尝试。
class RGWObjFetchCR : public RGWCoroutine {
  // 源区上下文和环境提供远端访问及异步处理服务。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  // 管道和源键由条目协程持有，目标键可另行覆盖。
  rgw_bucket_sync_pipe& sync_pipe;
  rgw_obj_key& key;
  std::optional<rgw_obj_key> dest_key;
  // 版本纪元与是否跟随逻辑头分别控制版本写入和查询。
  std::optional<uint64_t> versioned_epoch;
  bool stat_follow_olh;
  // 源端轨迹项和经过区域集合随请求向下传递。
  const rgw_zone_set_entry& source_trace_entry;
  rgw_zone_set *zones_trace;

  // 标签相关规则可能要求先读取源对象属性。
  bool need_more_info{false};
  bool check_change{false};

  // 跨远端属性查询保存标签及规则选择的用户和运行模式。
  map<string, bufferlist> src_attrs;

  std::optional<rgw_user> param_user;
  rgw_sync_pipe_params::Mode param_mode;

  // 用户权限上下文须覆盖目标桶权限检查的整个生命周期。
  std::optional<RGWUserPermHandler> user_perms;
  RGWUserPermHandler::Bucket dest_bucket_perms;

  // 暂存预查得到的目标参数，稍后移交拉取过滤器。
  std::optional<rgw_sync_pipe_dest_params> dest_params;

  // 尝试计数跨等待保存，过滤器通过共享标志请求重试。
  int try_num{0};
  std::shared_ptr<bool> need_retry;
  // 标签默认随对象复制，显式拒绝时才关闭。
  bool replicate_tags{true};
public:
  // 绑定本次源键、可选目标键、版本信息和跨区轨迹。
  RGWObjFetchCR(RGWDataSyncCtx *_sc,
                rgw_bucket_sync_pipe& _sync_pipe,
                rgw_obj_key& _key,
                std::optional<rgw_obj_key> _dest_key,
                std::optional<uint64_t> _versioned_epoch,
                bool _stat_follow_olh,
                const rgw_zone_set_entry& source_trace_entry,
                rgw_zone_set *_zones_trace) : RGWCoroutine(_sc->cct),
                                              sc(_sc), sync_env(_sc->env),
                                              sync_pipe(_sync_pipe),
                                              key(_key),
                                              dest_key(_dest_key),
                                              versioned_epoch(_versioned_epoch),
                                              stat_follow_olh(_stat_follow_olh),
                                              source_trace_entry(source_trace_entry),
                                              zones_trace(_zones_trace) {
  }


  // 重试覆盖规则匹配、权限检查和拉取整个过程。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {

#define MAX_RACE_RETRIES_OBJ_FETCH 10
      // 最多执行十轮，避免规则反复变化时持续重试同一对象。
      for (try_num = 0; try_num < MAX_RACE_RETRIES_OBJ_FETCH; ++try_num) {

        {
          std::optional<rgw_user> param_acl_translation;
          std::optional<string> param_storage_class;

          // 先尝试只按对象键确定身份和模式，避免无条件查询源属性。
          if (!sync_pipe.info.handler.find_basic_info_without_tags(key,
                                                                   &param_user,
                                                                   &param_acl_translation,
                                                                   &param_storage_class,
                                                                   &param_mode,
                                                                   &need_more_info)) {
            // 规则不匹配且无需更多信息时直接以条件失败结束。
            if (!need_more_info) {
              return set_cr_error(-ERR_PRECONDITION_FAILED);
            }
          }
        }

        // 仅当规则依赖额外信息时才先向源区查询对象。
        if (need_more_info) {
          ldout(cct, 20) << "Could not determine exact policy rule for obj=" << key << ", will read source object attributes" << dendl;
          /*
           * we need to fetch info about source object, so that we can determine
           * the correct policy configuration. This can happen if there are multiple
           * policy rules, and some depend on the object tagging */
          // 只接收属性用于标签匹配，此次查询不复制对象内容。
          yield call(new RGWStatRemoteObjCR(sync_env->async_rados,
                                            sync_env->driver,
                                            sc->source_zone,
                                            sync_pipe.info.source_bs.bucket,
                                            key,
                                            nullptr,
                                            nullptr,
                                            nullptr,
                                            &src_attrs,
                                            nullptr));
          // 查询失败时无法可靠选择目标规则，原样上报。
          if (retcode < 0) {
            return set_cr_error(retcode);
          }

          RGWObjTags obj_tags;

          // 有标签才解码，解码异常只记日志并继续匹配。
          auto iter = src_attrs.find(RGW_ATTR_TAGS);
          if (iter != src_attrs.end()) {
            try {
              auto it = iter->second.cbegin();
              obj_tags.decode(it);
            } catch (buffer::error &err) {
              ldout(cct, 0) << "ERROR: " << __func__ << ": caught buffer::error couldn't decode TagSet " << dendl;
            }
          }

          rgw_sync_pipe_params params;
          // 结合标签再次选择规则，仍无匹配时停止拉取。
          if (!sync_pipe.info.handler.find_obj_params(key,
                                                      obj_tags.get_tags(),
                                                      &params)) {
            return set_cr_error(-ERR_PRECONDITION_FAILED);
          }

          // 保存规则身份和目标参数，稍后用实际对象属性复核。
          param_user = params.user;
          param_mode = params.mode;

          dest_params = params.dest;
        }

        // 用户模式需要以指定身份验证目标桶写入权限。
        if (param_mode == rgw_sync_pipe_params::MODE_USER) {
          // 缺少用户时拒绝执行，不能退回系统身份。
          if (!param_user) {
            ldout(cct, 0) << "ERROR: " << __func__ << ": user level sync but user param not set" << dendl;
            return set_cr_error(-EPERM);
          }
          // 为选定用户构造权限处理器并等待身份加载。
          user_perms.emplace(sync_env, *param_user);

          yield call(user_perms->init_cr(sync_env));
          // 用户初始化失败时保留异步调用错误。
          if (retcode < 0) {
            ldout(cct, 0) << "ERROR: " << __func__ << ": failed to init user perms manager for uid=" << *param_user << dendl;
            return set_cr_error(retcode);
          }

          /* verify that user is allowed to write at the target bucket */
          // 用管道缓存的目标桶信息和属性初始化权限状态。
          int r = user_perms->init_bucket(sync_pipe.dest_bucket_info,
                                          sync_pipe.dest_bucket_attrs,
                                          &dest_bucket_perms);
          // 桶权限初始化用局部变量接收结果，失败后停止本次拉取。
          if (r < 0) {
            ldout(cct, 0) << "ERROR: " << __func__ << ": failed to init bucket perms manager for uid=" << *param_user << " bucket=" << sync_pipe.source_bucket_info.bucket.get_key() << dendl;
            // 此处返回的是上次异步调用的结果，局部初始化错误没有直接传出。
            return set_cr_error(retcode);
          }

          // 若有改写后的目标键，就以该键检查复制对象权限。
          if (!dest_bucket_perms.verify_bucket_permission(dest_key.value_or(key), rgw::IAM::s3ReplicateObject)) {
            ldout(cct, 0) << "ERROR: " << __func__ << ": permission check failed: user not allowed to write into bucket (bucket=" << sync_pipe.info.dest_bucket.get_key() << ")" << dendl;
            return set_cr_error(-EPERM);
          }

          // only if there is an explicit deny, we should not replicate tags
          // otherwise, s3:ReplicateObject checked above already includes the permission to replicate tags
          // 标签权限只有显式拒绝才会关闭标签复制。
          replicate_tags = dest_bucket_perms.evaluate_iam_policies(dest_key.value_or(key), rgw::IAM::s3ReplicateTags) != rgw::IAM::Effect::Deny;
          ldout(cct, 20) << "replicate_tags=" << replicate_tags << dendl;
        }

        yield {
          // 首次分配共享信号，之后每轮由新过滤器重置。
          if (!need_retry) {
            need_retry = make_shared<bool>();
          }
          // 将预查目标参数移入过滤器，实际读取时再次判定。
          auto filter = make_shared<RGWFetchObjFilter_Sync>(sync_pipe,
                                                            std::move(dest_params),
                                                            need_retry);

          // 异步拉取启用仅在较新时复制，并传入版本、轨迹及标签选择。
          call(new RGWFetchRemoteObjCR(sync_env->async_rados, sync_env->driver, sc->source_zone,
                                       param_user,
                                       sync_pipe.source_bucket_info.bucket,
                                       std::nullopt, sync_pipe.dest_bucket_info,
                                       key, dest_key, versioned_epoch,
                                       true,
                                       std::static_pointer_cast<RGWFetchObjFilter>(filter),
                                       stat_follow_olh,
                                       source_trace_entry, zones_trace,
                                       sync_env->counters, dpp, replicate_tags));
        }
        // 失败时仅过滤器标明的策略竞态允许重新匹配。
        if (retcode < 0) {
          if (*need_retry) {
            continue;
          }
          // 其他失败交给上层按对象操作类型处理。
          return set_cr_error(retcode);
        }

        return set_cr_done();
      }

      ldout(cct, 0) << "ERROR: " << __func__ << ": Too many retries trying to fetch object, possibly a bug: bucket=" << sync_pipe.source_bucket_info.bucket.get_key() << " key=" << key << dendl;

      // 多轮复查仍无法稳定选择目标时返回输入输出错误。
      return set_cr_error(-EIO);
    }
    return 0;
  }
};

// 默认复制保留源键读取语义，必要时另指定目标键。
RGWCoroutine *RGWDefaultDataSyncModule::sync_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc,
                                                    rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key,
                                                    std::optional<uint64_t> versioned_epoch,
                                                    const rgw_zone_set_entry& source_trace_entry,
                                                    rgw_zone_set *zones_trace)
{
  bool stat_follow_olh = false;
  // full sync names a versioned null version "null" so the source reads that
  // version, but bi expects an empty instance for it
  std::optional<rgw_obj_key> dest_key;
  // 显式空版本在目标侧使用空实例串，不能改动读取用的源键。
  if (key.have_null_instance()) {
    dest_key = key;
    dest_key->instance.clear();
  }
  // 默认查询不跟随逻辑头，把版本纪元原样交给拉取协程。
  return new RGWObjFetchCR(sc, sync_pipe, key, dest_key, versioned_epoch, stat_follow_olh,
                           source_trace_entry, zones_trace);
}

// 普通删除把源修改时间和版本条件传入删除协程。
RGWCoroutine *RGWDefaultDataSyncModule::remove_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key,
                                                      real_time& mtime, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace)
{
  auto sync_env = sc->env;
  // 不传删除标记所有者，并关闭创建删除标记选项。
  return new RGWRemoveObjCR(sync_env->dpp, sync_env->async_rados, sync_env->driver, sc->source_zone,
                            sync_pipe, key, versioned, versioned_epoch,
                            NULL, NULL, false, &mtime, zones_trace);
}

// 复制删除标记时连同原所有者和显示名一起传递。
RGWCoroutine *RGWDefaultDataSyncModule::create_delete_marker(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime,
                                                             rgw_bucket_entry_owner& owner, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace)
{
  auto sync_env = sc->env;
  // 同一删除协程通过创建标志区分写标记和移除对象。
  return new RGWRemoveObjCR(sync_env->dpp, sync_env->async_rados, sync_env->driver, sc->source_zone,
                            sync_pipe, key, versioned, versioned_epoch,
                            &owner.id, &owner.display_name, true, &mtime, zones_trace);
}

// 归档模块改写版本生成和删除语义，保留历史对象。
class RGWArchiveDataSyncModule : public RGWDefaultDataSyncModule {
public:
  RGWArchiveDataSyncModule() {}

  // 拉取时可为无版本源对象生成独立的目标版本。
  RGWCoroutine *sync_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc,
                            rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key,
                            std::optional<uint64_t> versioned_epoch,
                            const rgw_zone_set_entry& source_trace_entry,
                            rgw_zone_set *zones_trace) override;
  // 普通删除不向归档端派发移除任务。
  RGWCoroutine *remove_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) override;
  // 删除标记仍作为版本事件传递。
  RGWCoroutine *create_delete_marker(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime,
                                     rgw_bucket_entry_owner& owner, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) override;
};

// 归档实例同时提供专用数据处理器和桶元数据处理器。
class RGWArchiveSyncModuleInstance : public RGWDefaultSyncModuleInstance {
  RGWArchiveDataSyncModule data_handler;
public:
  RGWArchiveSyncModuleInstance() {}
  // 返回实例内嵌的归档处理器，覆盖默认实现。
  RGWDataSyncModule *get_data_handler() override {
    return &data_handler;
  }
  // 桶入口元数据交给归档专用处理器。
  auto alloc_bucket_meta_handler(librados::Rados& rados,
                                 RGWSI_Bucket* svc_bucket,
                                 RGWBucketCtl* ctl_bucket)
      -> std::unique_ptr<RGWMetadataHandler> override {
    return create_archive_bucket_metadata_handler(rados, svc_bucket, ctl_bucket);
  }
  // 桶实例元数据还需绑定区域、索引和数据日志服务。
  auto alloc_bucket_instance_meta_handler(rgw::sal::Driver* driver,
                                          RGWSI_Zone* svc_zone,
                                          RGWSI_Bucket* svc_bucket,
                                          RGWSI_BucketIndex* svc_bi,
                                          RGWDataChangesLog *svc_datalog)
      -> std::unique_ptr<RGWMetadataHandler> override {
    return create_archive_bucket_instance_metadata_handler(
        driver, svc_zone, svc_bucket, svc_bi, svc_datalog);
  }
};

// 创建归档实例，使后续对象和元数据操作走归档路径。
int RGWArchiveSyncModule::create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance)
{
  instance->reset(new RGWArchiveSyncModuleInstance());
  return 0;
}

// 为归档目标保留独立版本，源对象键仍用于读取。
RGWCoroutine *RGWArchiveDataSyncModule::sync_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc,
                                                    rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key,
                                                    std::optional<uint64_t> versioned_epoch,
                                                    const rgw_zone_set_entry& source_trace_entry,
                                                    rgw_zone_set *zones_trace)
{
  auto sync_env = sc->env;
  ldout(sc->cct, 5) << "SYNC_ARCHIVE: sync_object: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " versioned_epoch=" << versioned_epoch.value_or(0) << dendl;

  std::optional<rgw_obj_key> dest_key;
  bool stat_follow_olh = false;


  // 未给纪元或值为零时显式设置零纪元并跟随逻辑头查询。
  if (versioned_epoch.value_or(0) == 0) { /* force version if not set */
    stat_follow_olh = true;
    versioned_epoch = 0;
    dest_key = key;
    // 源键没有实例时先生成目标版本名。
    if (key.instance.empty()) {
      sync_env->driver->getRados()->gen_rand_obj_instance_name(&(*dest_key));
    }
  }

  // 此检查独立于纪元分支，空实例会重新生成最终使用的目标版本名。
  if (key.instance.empty()) {
    dest_key = key;
    sync_env->driver->getRados()->gen_rand_obj_instance_name(&(*dest_key));
  }

  // 将最终目标键和逻辑头查询方式交给通用拉取协程。
  return new RGWObjFetchCR(sc, sync_pipe, key, dest_key, versioned_epoch,
                           stat_follow_olh, source_trace_entry, zones_trace);
}

// 源端普通删除在归档端返回空任务，已有归档版本保留。
RGWCoroutine *RGWArchiveDataSyncModule::remove_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key,
                                                     real_time& mtime, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace)
{
  ldout(sc->cct, 0) << "SYNC_ARCHIVE: remove_object: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " versioned_epoch=" << versioned_epoch << dendl;
  return NULL;
}

// 归档端仍复制删除标记，记录源所有者及发生时间。
RGWCoroutine *RGWArchiveDataSyncModule::create_delete_marker(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime,
                                                            rgw_bucket_entry_owner& owner, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace)
{
  ldout(sc->cct, 0) << "SYNC_ARCHIVE: create_delete_marker: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " mtime=" << mtime
	                            << " versioned=" << versioned << " versioned_epoch=" << versioned_epoch << dendl;
  auto sync_env = sc->env;
  // 启用创建标记选项，保留版本纪元和跨区轨迹。
  return new RGWRemoveObjCR(sync_env->dpp, sync_env->async_rados, sync_env->driver, sc->source_zone,
                            sync_pipe, key, versioned, versioned_epoch,
                            &owner.id, &owner.display_name, true, &mtime, zones_trace);
}

// 源区级退避控制器负责重建失败的主同步协程并接收外部通知。
class RGWDataSyncControlCR : public RGWBackoffControlCR
{
  // 多次重试共用源区环境和启动时取得的分片数。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  uint32_t num_shards;

  RGWSyncTraceNodeRef tn;

  // 普通错误也进入基类退避循环。
  static constexpr bool exit_on_error = false; // retry on all errors
public:
  // 将源区参数保存到比单次同步更长寿的控制器中。
  RGWDataSyncControlCR(RGWDataSyncCtx *_sc, uint32_t _num_shards,
                       RGWSyncTraceNodeRef& _tn_parent) : RGWBackoffControlCR(_sc->cct, exit_on_error),
                                                          sc(_sc), sync_env(_sc->env), num_shards(_num_shards) {
    tn = sync_env->sync_tracer->add_node(_tn_parent, "sync");
  }

  // 每轮重建主协程，让它从持久状态恢复。
  RGWCoroutine *alloc_cr() override {
    return new RGWDataSyncCR(sc, num_shards, tn, backoff_ptr());
  }

  // 把通知转发给当前一轮主协程，允许控制器同时进入退避。
  void wakeup(int shard_id, bc::flat_set<rgw_data_notify_entry>& entries) {
    ceph::mutex& m = cr_lock();

    // 在基类更换执行者使用的锁下查找当前指针。
    m.lock();
    RGWDataSyncCR *cr = static_cast<RGWDataSyncCR *>(get_cr());
    // 两次尝试之间没有接收者，释放锁后直接返回。
    if (!cr) {
      m.unlock();
      return;
    }

    // 在解锁前增加引用，使下层转发期间对象不会被销毁。
    cr->get();
    m.unlock();

    if (cr) {
      // 不持外层控制锁进入分片注册表，转发结束再释放引用。
      cr->wakeup(shard_id, entries);
    }

    cr->put();
  }
};

// 读取运行中的控制器并转发单个日志分片的通知。
void RGWRemoteDataLog::wakeup(int shard_id, bc::flat_set<rgw_data_notify_entry>& entries) {
  // 共享锁覆盖整次调用，与启动发布和退出清空互斥。
  std::shared_lock rl{lock};
  // 尚未启动或已经退出时无需转发。
  if (!data_sync_cr) {
    return;
  }
  data_sync_cr->wakeup(shard_id, entries);
}

// 为指定源区启动竞标和同步，直到协程管理器返回。
int RGWRemoteDataLog::run_sync(const DoutPrefixProvider *dpp, int num_shards, rgw::sal::ConfigStore* cfgstore)
{
  // construct and start bid manager for data sync fairness
  // 竞标对象放在控制池，按源区隔离各组工作者。
  const auto& control_pool = sc.env->driver->svc()->zone->get_zone_params().control_pool;
  auto control_obj = rgw_raw_obj{
    control_pool,
    fmt::format("{}.{}", data_sync_bids_oid, sc.source_zone.id)
  };

  // 按数据日志分片数创建竞标管理器。
  auto bid_manager = rgw::sync_fairness::create_rados_bid_manager(
      driver, control_obj, num_shards);
  // 启动失败时尚未向通知入口发布控制器。
  int r = bid_manager->start();
  if (r < 0) {
    return r;
  }
  // 环境只借用管理器，局部所有者覆盖整个同步运行期。
  sc.env->bid_manager = bid_manager.get();

  // 在独占锁内发布控制器并另留引用，供并发通知使用。
  lock.lock();
  data_sync_cr = new RGWDataSyncControlCR(&sc, num_shards, tn);
  data_sync_cr->get(); // run() will drop a ref, so take another
  lock.unlock();

  // 长期运行期间不持发布锁，允许其他线程转发通知。
  r = run(dpp, data_sync_cr);

  // 等待共享锁读者退出后再释放引用并清空入口。
  lock.lock();
  data_sync_cr->put();
  data_sync_cr = NULL;
  lock.unlock();

  // 清理完成后才向调用者返回运行错误。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to run sync" << dendl;
    return r;
  }
  return 0;
}

CephContext *RGWDataSyncStatusManager::get_cct() const
{
  return driver->ctx();
}

// 核验源区导出能力并建立数据日志同步所需的连接和状态对象。
int RGWDataSyncStatusManager::init(const DoutPrefixProvider *dpp)
{
  RGWZone *zone_def;

  // 找不到源区定义时无法选择连接或核验层类型。
  if (!(zone_def = driver->svc()->zone->find_zone(source_zone))) {
    ldpp_dout(this, 0) << "ERROR: failed to find zone config info for zone=" << source_zone << dendl;
    return -EIO;
  }

  // 不支持数据导出的源区以不支持操作返回。
  if (!driver->svc()->sync_modules->get_manager()->supports_data_export(zone_def->tier_type)) {
    return -ENOTSUP;
  }

  const RGWZoneParams& zone_params = driver->svc()->zone->get_zone_params();

  // 未显式指定模块时采用驱动当前的同步模块。
  if (sync_module == nullptr) {
    sync_module = driver->get_sync_module();
  }

  // 源区存在但无可用连接时拒绝初始化。
  conn = driver->svc()->zone->get_zone_conn(source_zone);
  if (!conn) {
    ldpp_dout(this, 0) << "connection object to zone " << source_zone << " does not exist" << dendl;
    return -EINVAL;
  }

  // 为本管理器分配错误记录器，交给日志环境借用。
  error_logger = new RGWSyncErrorLogger(driver, RGW_SYNC_ERROR_LOG_SHARD_PREFIX, ERROR_LOGGER_SHARDS);

  // 绑定连接、模块和错误记录器，失败时释放本次分配。
  int r = source_log.init(source_zone, conn, error_logger, driver->getRados()->get_sync_tracer(),
                          sync_module, counters);
  if (r < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to init remote log, r=" << r << dendl;
    finalize();
    return r;
  }

  rgw_datalog_info datalog_info;
  // 读取远端分片数，失败同样清理记录器。
  r = source_log.read_log_info(dpp, &datalog_info);
  if (r < 0) {
    ldpp_dout(this, 5) << "ERROR: master.read_log_info() returned r=" << r << dendl;
    finalize();
    return r;
  }

  num_shards = datalog_info.num_shards;

  // 按源端分片范围预先定位本地日志池中的进度对象。
  for (int i = 0; i < num_shards; i++) {
    shard_objs[i] = rgw_raw_obj(zone_params.log_pool, shard_obj_name(source_zone, i));
  }

  return 0;
}

// 释放管理器拥有的错误记录器并清空指针。
void RGWDataSyncStatusManager::finalize()
{
  delete error_logger;
  error_logger = nullptr;
}

unsigned RGWDataSyncStatusManager::get_subsys() const
{
  return dout_subsys;
}

std::ostream& RGWDataSyncStatusManager::gen_prefix(std::ostream& out) const
{
  auto zone = std::string_view{source_zone.id};
  return out << "data sync zone:" << zone.substr(0, 8) << ' ';
}

// 总状态对象按源区命名，承载跨分片的初始化阶段。
string RGWDataSyncStatusManager::sync_status_oid(const rgw_zone_id& source_zone)
{
  return fmt::format("{}.{}", datalog_sync_status_oid_prefix, source_zone.id);
}

// 分片进度对象在源区名后追加日志分片号。
string RGWDataSyncStatusManager::shard_obj_name(const rgw_zone_id& source_zone,
						int shard_id)
{
  return fmt::format("{}.{}.{}", datalog_sync_status_shard_prefix,
		     source_zone.id, shard_id);
}

// 初始化管道中一个源桶分片在指定索引代的增量状态。
class RGWInitBucketShardSyncStatusCoroutine : public RGWCoroutine {
  // 同步环境提供本地日志池和模块的全量策略。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  // 管道端点、源分片和代号共同决定状态对象名。
  const rgw_bucket_sync_pair_info& sync_pair;
  const string sync_status_oid;

  // 调用方持有结果和版本，分片起点从共享尾标表提取。
  rgw_bucket_shard_sync_info& status;
  RGWObjVersionTracker& objv_tracker;
  const BucketIndexShardsManager& marker_mgr;
  // 独占创建用于避免覆盖已经存在的分片进度。
  bool exclusive;
public:
  // 构造时固定目标对象名，保留写入所需的版本与创建方式。
  RGWInitBucketShardSyncStatusCoroutine(RGWDataSyncCtx *_sc,
                                        const rgw_bucket_sync_pair_info& _sync_pair,
                                        rgw_bucket_shard_sync_info& _status,
                                        uint64_t gen,
                                        const BucketIndexShardsManager& _marker_mgr,
                                        RGWObjVersionTracker& objv_tracker,
                                        bool exclusive)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      sync_pair(_sync_pair),
      sync_status_oid(RGWBucketPipeSyncStatusManager::inc_status_oid(sc->source_zone, _sync_pair, gen)),
      status(_status), objv_tracker(objv_tracker), marker_mgr(_marker_mgr), exclusive(exclusive)
  {}

  // 在整桶扫描开始前为增量日志保存衔接位置。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      yield {
        rgw_raw_obj obj(sync_env->svc->zone->get_zone_params().log_pool, sync_status_oid);

        // whether or not to do full sync, incremental sync will follow anyway
        // 需要全量扫描时才把此分片的增量起点设为已知尾标。
        if (sync_env->sync_module->should_full_sync()) {
          // 查不到分片尾标时从空位置开始。
          const auto max_marker = marker_mgr.get(sync_pair.source_bs.shard_id, "");
          status.inc_marker.position = max_marker;
        }
        // 记录本地初始化时间，分片状态直接使用增量模式。
        status.inc_marker.timestamp = ceph::real_clock::now();
        status.state = rgw_bucket_shard_sync_info::StateIncrementalSync;

        map<string, bufferlist> attrs;
        // 一次编码状态与起点，再带版本和独占选项写入属性。
        status.encode_all_attrs(attrs);
        call(new RGWSimpleRadosWriteAttrsCR(dpp, sync_env->driver,
                                            obj, attrs, &objv_tracker, exclusive));
      }

      // 将创建冲突等写错交由调用方区分。
      if (retcode < 0) {
        ldout(cct, 20) << "ERROR: init marker position failed. error: " << retcode << dendl;
        return set_cr_error(retcode);
      }
      ldout(cct, 20) << "init marker position: " << status.inc_marker.position << 
        ". written to shard status object: " << sync_status_oid << dendl;
      return set_cr_done();
    }
    return 0;
  }
};

#define BUCKET_SYNC_ATTR_PREFIX RGW_ATTR_PREFIX "bucket-sync."

// 通用属性读取以布尔值指示能否采用当前名称下的内容。
template <class T>
static bool decode_attr(CephContext *cct, map<string, bufferlist>& attrs, const string& attr_name, T *val)
{
  map<string, bufferlist>::iterator iter = attrs.find(attr_name);
  // 缺失时重置输出并返回假，允许调用者尝试旧名称。
  if (iter == attrs.end()) {
    *val = T();
    return false;
  }

  auto biter = iter->second.cbegin();
  try {
    decode(*val, biter);
  // 解码损坏同样返回假，不把异常传播到协程外。
  } catch (buffer::error& err) {
    ldout(cct, 0) << "ERROR: failed to decode attribute: " << attr_name << dendl;
    return false;
  }
  return true;
}

// 状态和游标分别兼容旧对象上没有同步前缀的属性。
void rgw_bucket_shard_sync_info::decode_from_attrs(CephContext *cct, map<string, bufferlist>& attrs)
{
  // 优先读取新名称，缺失或解码失败才尝试旧状态。
  if (!decode_attr(cct, attrs, BUCKET_SYNC_ATTR_PREFIX "state", &state)) {
    decode_attr(cct, attrs, "state", &state);
  }
  // 游标独立回退，允许两个属性处于不同命名版本。
  if (!decode_attr(cct, attrs, BUCKET_SYNC_ATTR_PREFIX "inc_marker", &inc_marker)) {
    decode_attr(cct, attrs, "inc_marker", &inc_marker);
  }
}

// 初始化时将分片阶段和增量位置写入同一属性集合。
void rgw_bucket_shard_sync_info::encode_all_attrs(map<string, bufferlist>& attrs)
{
  encode_state_attr(attrs);
  inc_marker.encode_attr(attrs);
}

// 单独编码阶段时不覆盖已有游标。
void rgw_bucket_shard_sync_info::encode_state_attr(map<string, bufferlist>& attrs)
{
  using ceph::encode;
  encode(state, attrs[BUCKET_SYNC_ATTR_PREFIX "state"]);
}

// 全量位置使用独立属性名，与增量日志编号分开。
void rgw_bucket_shard_full_sync_marker::encode_attr(map<string, bufferlist>& attrs)
{
  using ceph::encode;
  encode(*this, attrs[BUCKET_SYNC_ATTR_PREFIX "full_marker"]);
}

// 增量刷新仅需编码日志位置及对应时间。
void rgw_bucket_shard_inc_sync_marker::encode_attr(map<string, bufferlist>& attrs)
{
  using ceph::encode;
  encode(*this, attrs[BUCKET_SYNC_ATTR_PREFIX "inc_marker"]);
}

// 从管道、分片和代号对应的对象恢复增量状态。
class RGWReadBucketPipeSyncStatusCoroutine : public RGWCoroutine {
  // 从环境选择本地日志池，构造时固定读取对象名。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  string oid;
  // 输出状态由调用者保存，版本指针可为空以支持只读检查。
  rgw_bucket_shard_sync_info *status;
  RGWObjVersionTracker* objv_tracker;
  // 原始属性保留到异步读取完成后再解码。
  map<string, bufferlist> attrs;
public:
  // 根据指定代号选择分片对象，兼容路径传入零代。
  RGWReadBucketPipeSyncStatusCoroutine(RGWDataSyncCtx *_sc,
                                   const rgw_bucket_sync_pair_info& sync_pair,
                                   rgw_bucket_shard_sync_info *_status,
                                   RGWObjVersionTracker* objv_tracker,
                                   uint64_t gen)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      oid(RGWBucketPipeSyncStatusManager::inc_status_oid(sc->source_zone, sync_pair, gen)),
      status(_status), objv_tracker(objv_tracker)
  {}
  // 读取完成时向上区分默认状态和实际读取错误。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 先取得属性及版本，再用兼容解码恢复分片进度。
int RGWReadBucketPipeSyncStatusCoroutine::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 允许对象缺失，版本槽由后续条件写复用。
    yield call(new RGWSimpleRadosReadAttrsCR(dpp, sync_env->driver,
                                             rgw_raw_obj(sync_env->svc->zone->get_zone_params().log_pool, oid),
                                             &attrs, true, objv_tracker));
    // 若仍收到不存在错误则显式恢复默认状态。
    if (retcode == -ENOENT) {
      *status = rgw_bucket_shard_sync_info();
      return set_cr_done();
    }
    // 其余读取错误必须保留，不能误判为新分片。
    if (retcode < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to call fetch bucket shard info oid=" << oid << " ret=" << retcode << dendl;
      return set_cr_error(retcode);
    }
    // 读取成功后才解释新旧属性。
    status->decode_from_attrs(sync_env->cct, attrs);
    return set_cr_done();
  }
  return 0;
}

// wrap ReadSyncStatus and set a flag if it's not in incremental
// 检查旧版零代分片是否已完成全量阶段。
class CheckBucketShardStatusIsIncremental : public RGWReadBucketPipeSyncStatusCoroutine {
  // 每个子任务独立读状态，共享结果只能由真改为假。
  bool* result;
  rgw_bucket_shard_sync_info status;
 public:
  // 兼容检查不写回版本，固定查不带代后缀的零代对象。
  CheckBucketShardStatusIsIncremental(RGWDataSyncCtx* sc,
                                      const rgw_bucket_sync_pair_info& sync_pair,
                                      bool* result)
    : RGWReadBucketPipeSyncStatusCoroutine(sc, sync_pair, &status, nullptr, 0 /*no gen in compat mode*/),
      result(result)
  {}

  // 沿用父类异步读取，只有完成后才解释状态。
  int operate(const DoutPrefixProvider *dpp) override {
    int r = RGWReadBucketPipeSyncStatusCoroutine::operate(dpp);
    // 任一分片未进入增量就否决整桶沿用旧进度。
    if (state == RGWCoroutine_Done &&
        status.state != rgw_bucket_shard_sync_info::StateIncrementalSync) {
      *result = false;
    }
    return r;
  }
};

// 汇总旧分片状态，判断能否跳过整桶全量扫描。
class CheckAllBucketShardStatusIsIncremental : public RGWShardCollectCR {
  // start with 1 shard, and only spawn more if we detect an existing shard.
  // this makes the backward compatibility check far less expensive in the
  // general case where no shards exist
  // 初始只派一个分片，另设扩大并发时的上限。
  static constexpr int initial_concurrent_shards = 1;
  static constexpr int max_concurrent_shards = 16;

  // 复制端点对并逐次替换源分片号。
  RGWDataSyncCtx* sc;
  rgw_bucket_sync_pair_info sync_pair;
  // 分片总数限定扫描范围，共享结果用于提前终止。
  const int num_shards;
  bool* result;
  int shard = 0;
 public:
  // 将初始并发限制交给收集器，结果由上层预置为真。
  CheckAllBucketShardStatusIsIncremental(RGWDataSyncCtx* sc,
                                         const rgw_bucket_sync_pair_info& sync_pair,
                                         int num_shards, bool* result)
    : RGWShardCollectCR(sc->cct, initial_concurrent_shards),
      sc(sc), sync_pair(sync_pair), num_shards(num_shards), result(result)
  {}

  // 每次派发前复查是否仍需继续兼容检查。
  bool spawn_next() override {
    // stop spawning if we saw any errors or non-incremental shards
    // 已遍历完、有错误或已找到反例时均停止新增任务。
    if (shard >= num_shards || status < 0 || !*result) {
      return false;
    }
    // 后增使分片计数在第一个子任务返回前已变为一。
    sync_pair.source_bs.shard_id = shard++;
    spawn(new CheckBucketShardStatusIsIncremental(sc, sync_pair, result), false);
    return true;
  }

 private:
  // 保留读取错误，只有计数仍为零时才执行扩大并发的分支。
  int handle_result(int r) override {
    if (r < 0) {
      ldout(cct, 4) << "failed to read bucket shard status: "
          << cpp_strerror(r) << dendl;
    } else if (shard == 0) {
      // enable concurrency once the first shard succeeds
      max_concurrent = max_concurrent_shards;
    }
    return r;
  }
};

// wrap InitBucketShardSyncStatus with local storage for 'status' and 'objv'
// and a loop to retry on racing writes
// 为单个分片准备独立状态和写版本，供批量初始化调用。
class InitBucketShardStatusCR : public RGWCoroutine {
  // 每个任务复制自己的端点对，避免父迭代器修改分片号。
  RGWDataSyncCtx* sc;
  rgw_bucket_sync_pair_info pair;
  // 状态和版本槽仅供本分片写入使用。
  rgw_bucket_shard_sync_info status;
  RGWObjVersionTracker objv;
  // 同一批任务共享代号和只读尾标表。
  const uint64_t gen;
  const BucketIndexShardsManager& marker_mgr;

 public:
  // 固定当前分片信息，尾标表由父层维持到全部写入结束。
  InitBucketShardStatusCR(RGWDataSyncCtx* sc,
                         const rgw_bucket_sync_pair_info& pair,
                         uint64_t gen,
                         const BucketIndexShardsManager& marker_mgr)
    : RGWCoroutine(sc->cct), sc(sc), pair(pair), gen(gen), marker_mgr(marker_mgr)
  {}
  // 用新写版本初始化分片，允许重写已存在的对象。
  int operate(const DoutPrefixProvider *dpp) {
    reenter(this) {
      // non exclusive create with empty status
      objv.generate_new_write_ver(cct);
      // 此处关闭独占创建，初始化错误交由收集器处理。
      yield call(new RGWInitBucketShardSyncStatusCoroutine(sc, pair, status, gen, marker_mgr, objv, false));
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 并发建立新一代各分片的增量起点。
class InitBucketShardStatusCollectCR : public RGWShardCollectCR {
  // 最多同时初始化十六个分片。
  static constexpr int max_concurrent_shards = 16;
  // 管道副本逐次修改，所有任务按同一代的尾标表取值。
  RGWDataSyncCtx* sc;
  rgw_bucket_sync_pair_info sync_pair;
  const uint64_t gen;
  const BucketIndexShardsManager& marker_mgr;

  // 分片数取自解析后的尾标表，计数指向下一待派发项。
  const int num_shards;
  int shard = 0;

  // 将写错交给收集器保存，后续派发据此停止。
  int handle_result(int r) override {
    if (r < 0) {
      ldout(cct, 4) << "failed to init bucket shard status: "
          << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 调用者持有尾标表直到本批初始化返回。
  InitBucketShardStatusCollectCR(RGWDataSyncCtx* sc,
                                 const rgw_bucket_sync_pair_info& sync_pair,
                                 uint64_t gen,
                                 const BucketIndexShardsManager& marker_mgr,
                                 int num_shards)
    : RGWShardCollectCR(sc->cct, max_concurrent_shards),
      sc(sc), sync_pair(sync_pair), gen(gen), marker_mgr(marker_mgr), num_shards(num_shards)
  {}

  // 每次复制一个具体分片的管道参数给子任务。
  bool spawn_next() override {
    // 首次观察到失败就停止派发，已发出的任务仍由基类回收。
    if (shard >= num_shards || status < 0) { // stop spawning on any errors
      return false;
    }
    // 先确定源分片号，再创建持有其副本的写任务。
    sync_pair.source_bs.shard_id = shard++;
    spawn(new InitBucketShardStatusCR(sc, sync_pair, gen, marker_mgr), false);
    return true;
  }
};

// 移除已交接世代中一个分片的本地进度对象。
class RemoveBucketShardStatusCR : public RGWCoroutine {
  // 源区与本地日志池限定删除范围。
  RGWDataSyncCtx* const sc;
  RGWDataSyncEnv* const sync_env;

  // 保存管道副本、具体对象和删除调用所需的版本槽。
  rgw_bucket_sync_pair_info sync_pair;
  rgw_raw_obj obj;
  RGWObjVersionTracker objv;

public:
  // 构造时将旧代号编码到对象名，避免清理到新代。
  RemoveBucketShardStatusCR(RGWDataSyncCtx* sc,
                             const rgw_bucket_sync_pair_info& sync_pair, uint64_t gen)
    : RGWCoroutine(sc->cct), sc(sc), sync_env(sc->env),
      sync_pair(sync_pair),
      obj(sync_env->svc->zone->get_zone_params().log_pool, 
          RGWBucketPipeSyncStatusManager::inc_status_oid(sc->source_zone, sync_pair, gen))
  {}

  // 删除操作允许重复执行，已不存在也视为清理完成。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      yield call(new RGWRadosRemoveCR(sync_env->driver, obj, &objv));
      // 其他错误上报给清理收集器。
 			if (retcode < 0 && retcode != -ENOENT) {
        ldout(cct, 20) << "ERROR: failed to remove bucket shard status for: " << sync_pair << 
          ". with error: " << retcode << dendl;
        return set_cr_error(retcode);
      }
      ldout(cct, 20) << "removed bucket shard status object: " << obj.oid << dendl;
      return set_cr_done();
    }
    return 0;
  }
};

// 按旧代的分片数并发清理过期状态。
class RemoveBucketShardStatusCollectCR : public RGWShardCollectCR {
  // 清理窗口最多容纳十六个分片任务。
  static constexpr int max_concurrent_shards = 16;
  // 共享存储环境，逐次替换管道副本中的分片号。
  RGWDataSyncCtx* const sc;
  RGWDataSyncEnv* const sync_env;
  rgw_bucket_sync_pair_info sync_pair;
  // 固定待清理的代号与该代分片总数。
  const uint64_t gen;

  const int num_shards;
  int shard = 0;

  // 收集删除错误，但不阻止其他分片继续清理。
  int handle_result(int r) override {
    if (r < 0) {
      ldout(cct, 4) << "failed to remove bucket shard status object: "
          << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 按调用方提供的旧布局确定清理边界。
  RemoveBucketShardStatusCollectCR(RGWDataSyncCtx* sc,
                                 const rgw_bucket_sync_pair_info& sync_pair,
                                 uint64_t gen,
                                 int num_shards)
    : RGWShardCollectCR(sc->cct, max_concurrent_shards),
      sc(sc), sync_env(sc->env), sync_pair(sync_pair), gen(gen), num_shards(num_shards)
  {}

  // 即使先前删除失败，也一直派发到分片范围末尾。
  bool spawn_next() override {
    if (shard >= num_shards) {
      return false;
    }
    // 每次只把当前分片和旧代号交给删除任务。
    sync_pair.source_bs.shard_id = shard++;
    spawn(new RemoveBucketShardStatusCR(sc, sync_pair, gen),  false);
    return true;
  }
};

// 初始化整桶状态，先尝试继承旧进度，否则建立新的分片起点。
class InitBucketFullSyncStatusCR : public RGWCoroutine {
  // 通过同步环境访问模块策略和本地存储。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  // 管道标识决定分片对象，整桶对象另由调用方提供。
  const rgw_bucket_sync_pair_info& sync_pair;
  const rgw_raw_obj& status_obj;
  // 修改共享状态后用对应对象版本发布。
  rgw_bucket_sync_status& status;
  RGWObjVersionTracker& objv;
  // 仅在允许兼容检查时使用源桶布局判断旧格式。
  const RGWBucketInfo& source_info;
  const bool check_compat;

  // 从远端日志信息拆出每个分片的最大位置。
  const rgw_bucket_index_marker_info& info;
  BucketIndexShardsManager marker_mgr;

  // 兼容检查从全通过开始，缺少可用零代布局时不能沿用。
  bool all_incremental = true;
  bool no_zero = false;

public:
  // 借用调用方的布局、状态和版本，贯穿所有分片检查。
  InitBucketFullSyncStatusCR(RGWDataSyncCtx* sc,
                             const rgw_bucket_sync_pair_info& sync_pair,
                             const rgw_raw_obj& status_obj,
                             rgw_bucket_sync_status& status,
                             RGWObjVersionTracker& objv,
			     const RGWBucketInfo& source_info,
                             bool check_compat,
                             const rgw_bucket_index_marker_info& info)
    : RGWCoroutine(sc->cct), sc(sc), sync_env(sc->env),
      sync_pair(sync_pair), status_obj(status_obj),
      status(status), objv(objv), source_info(source_info),
      check_compat(check_compat), info(info)
  {}

  // 分片状态准备完成后才写整桶阶段。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 解析包含各分片位置的聚合尾标，解析失败立即退出。
      retcode = marker_mgr.from_string(info.max_marker, -1);
      if (retcode < 0) {
        lderr(cct) << "failed to parse bilog shard markers: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }

      // 初始先不假定旧版同步已完成。
      status.state = BucketSyncState::Init;

      // 只有源端仍保留零代日志才考虑复用旧分片状态。
      if (info.oldest_gen == 0) {
	if (check_compat) {
	  // use shard count from our log gen=0
	  // try to convert existing per-shard incremental status for backward compatibility
	  // 本地没有日志布局或首代已非零时不能推算旧分片数。
	  if (source_info.layout.logs.empty() ||
	      source_info.layout.logs.front().gen > 0) {
	    ldpp_dout(dpp, 20) << "no generation zero when checking compatibility" << dendl;
	    no_zero = true;
	  // 兼容检查只支持索引内日志布局。
	  } else if (auto& log = source_info.layout.logs.front();
                     log.layout.type != rgw::BucketLogType::InIndex) {
      // The InIndex backward-compatibility check only applies to InIndex logs.
	    ldpp_dout(dpp, 20) << "log gen=0 backend is " << log.layout.type
			    << "; skipping InIndex backward-compatibility check"
			    << dendl;
	    no_zero = true;
	  }
	  // 从零代布局取分片数，逐一核实是否都已转增量。
	  if (!no_zero) {
	    yield {
	      const int num_shards0 = rgw::num_shards(
		source_info.layout.logs.front().layout.in_index.layout);
	      call(new CheckAllBucketShardStatusIsIncremental(sc, sync_pair,
							      num_shards0,
							      &all_incremental));
	    }
	    // 检查出错直接返回，不能按旧状态缺失处理。
	    if (retcode < 0) {
	      return set_cr_error(retcode);
	    }
	    // 全部分片均为增量才跳过重新建立起点。
	    if (all_incremental) {
	      // we can use existing status and resume incremental sync
	      status.state = BucketSyncState::Incremental;
	    }
	  } else {
	    all_incremental = false;
	  }
	}
      }

      // 旧状态不能沿用时按最新一代重新初始化。
      if (status.state != BucketSyncState::Incremental) {
	// initialize all shard sync status. this will populate the log marker
        // positions where incremental sync will resume after full sync
	yield {
	  // 以解析出的尾标数量决定并发初始化范围。
	  const int num_shards = marker_mgr.get().size();
	  call(new InitBucketShardStatusCollectCR(sc, sync_pair, info.latest_gen, marker_mgr, num_shards));
	}
	// 分片准备失败时不写整桶阶段。
	if (retcode < 0) {
          ldout(cct, 20) << "failed to init bucket shard status: "
			 << cpp_strerror(retcode) << dendl;
	  return set_cr_error(retcode);
        }

        // 模块决定先列举整桶对象还是直接回放日志。
        if (sync_env->sync_module->should_full_sync()) {
          status.state = BucketSyncState::Full;
        } else {
          status.state = BucketSyncState::Incremental;
        }
      }

      // 按最新布局分配逐片完成标志，并保存将要回放的代号。
      status.shards_done_with_gen.resize(marker_mgr.get().size());
      status.incremental_gen = info.latest_gen;

      ldout(cct, 20) << "writing bucket sync status during init. state=" << status.state << ". marker=" << status.full.position << dendl;

      // write bucket sync status
      using CR = RGWSimpleRadosWriteCR<rgw_bucket_sync_status>;
      // 用整桶版本写入阶段与代信息，失败则让上层重新判断。
      yield call(new CR(dpp, sync_env->driver,
			status_obj, status, &objv, false));
      if (retcode < 0) {
        ldout(cct, 20) << "failed to write bucket shard status: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

#define OMAP_READ_MAX_ENTRIES 10
class RGWReadRecoveringBucketShardsCoroutine : public RGWCoroutine {
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  rgw::sal::RadosStore* driver;
  
  const int shard_id;
  int max_entries;

  set<string>& recovering_buckets;
  string marker;
  string error_oid;

  RGWRadosGetOmapKeysCR::ResultPtr omapkeys;
  set<string> error_entries;
  int max_omap_entries;
  int count;

public:
  RGWReadRecoveringBucketShardsCoroutine(RGWDataSyncCtx *_sc, const int _shard_id,
                                      set<string>& _recovering_buckets, const int _max_entries) 
  : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
  driver(sync_env->driver), shard_id(_shard_id), max_entries(_max_entries),
  recovering_buckets(_recovering_buckets), max_omap_entries(OMAP_READ_MAX_ENTRIES)
  {
    error_oid = RGWDataSyncStatusManager::shard_obj_name(sc->source_zone, shard_id) + ".retry";
  }

  int operate(const DoutPrefixProvider *dpp) override;
};

int RGWReadRecoveringBucketShardsCoroutine::operate(const DoutPrefixProvider *dpp)
{
  reenter(this){
    //read recovering bucket shards
    count = 0;
    do {
      omapkeys = std::make_shared<RGWRadosGetOmapKeysCR::Result>();
      yield call(new RGWRadosGetOmapKeysCR(driver, rgw_raw_obj(sync_env->svc->zone->get_zone_params().log_pool, error_oid),
            marker, max_omap_entries, omapkeys));

      if (retcode == -ENOENT) {
        break;
      }

      if (retcode < 0) {
        ldpp_dout(dpp, 0) << "failed to read recovering bucket shards with " 
          << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }

      error_entries = std::move(omapkeys->entries);
      if (error_entries.empty()) {
        break;
      }

      count += error_entries.size();
      marker = *error_entries.rbegin();
      for (const std::string& key : error_entries) {
        rgw_bucket_shard bs;
        std::optional<uint64_t> gen;
        if (int r = rgw::error_repo::decode_key(key, bs, gen); r < 0) {
          // insert the key as-is
          recovering_buckets.insert(std::move(key));
        } else if (gen) {
          recovering_buckets.insert(fmt::format("{}[{}]", bucket_shard_str{bs}, *gen));
        } else {
          recovering_buckets.insert(fmt::format("{}[full]", bucket_shard_str{bs}));
        }
      }
    } while (omapkeys->more && count < max_entries);
  
    return set_cr_done();
  }

  return 0;
}

class RGWReadPendingBucketShardsCoroutine : public RGWCoroutine {
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  rgw::sal::RadosStore* driver;

  const int shard_id;
  int max_entries;

  set<string>& pending_buckets;
  string marker;
  string status_oid;

  rgw_data_sync_marker* sync_marker;
  int count;

  std::string next_marker;
  vector<rgw_data_change_log_entry> log_entries;
  bool truncated;
  real_time last_update;

public:
  RGWReadPendingBucketShardsCoroutine(RGWDataSyncCtx *_sc, const int _shard_id,
                                      set<string>& _pending_buckets,
                                      rgw_data_sync_marker* _sync_marker, const int _max_entries) 
  : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
  driver(sync_env->driver), shard_id(_shard_id), max_entries(_max_entries),
  pending_buckets(_pending_buckets), sync_marker(_sync_marker)
  {
    status_oid = RGWDataSyncStatusManager::shard_obj_name(sc->source_zone, shard_id);
  }

  int operate(const DoutPrefixProvider *dpp) override;
};

int RGWReadPendingBucketShardsCoroutine::operate(const DoutPrefixProvider *dpp)
{
  reenter(this){
    //read sync status marker
    using CR = RGWSimpleRadosReadCR<rgw_data_sync_marker>;
    yield call(new CR(dpp, sync_env->driver,
                      rgw_raw_obj(sync_env->svc->zone->get_zone_params().log_pool, status_oid),
                      sync_marker));
    if (retcode < 0) {
      ldpp_dout(dpp, 0) << "failed to read sync status marker with " 
        << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }

    //read pending bucket shards
    marker = sync_marker->marker;
    count = 0;
    do{
      yield call(new RGWReadRemoteDataLogShardCR(sc, shard_id, marker,
                                                 &next_marker, &log_entries, &truncated, &last_update));

      if (retcode == -ENOENT) {
        break;
      }

      if (retcode < 0) {
        ldpp_dout(dpp, 0) << "failed to read remote data log info with " 
          << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }

      if (log_entries.empty()) {
        break;
      }

      count += log_entries.size();
      for (const auto& entry : log_entries) {
        pending_buckets.insert(entry.entry.key);
      }
    }while(truncated && count < max_entries);

    return set_cr_done();
  }

  return 0;
}

int RGWRemoteDataLog::read_shard_status(const DoutPrefixProvider *dpp, int shard_id, set<string>& pending_buckets, set<string>& recovering_buckets, rgw_data_sync_marker *sync_marker, const int max_entries)
{
  // cannot run concurrently with run_sync(), so run in a separate manager
  RGWCoroutinesManager crs(driver->ctx(), driver->getRados()->get_cr_registry());
  RGWHTTPManager http_manager(driver->ctx(), crs.get_completion_mgr());
  int ret = http_manager.start();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }
  RGWDataSyncEnv sync_env_local = sync_env;
  sync_env_local.http_manager = &http_manager;
  RGWDataSyncCtx sc_local = sc;
  sc_local.env = &sync_env_local;
  list<RGWCoroutinesStack *> stacks;
  RGWCoroutinesStack* recovering_stack = new RGWCoroutinesStack(driver->ctx(), &crs);
  recovering_stack->call(new RGWReadRecoveringBucketShardsCoroutine(&sc_local, shard_id, recovering_buckets, max_entries));
  stacks.push_back(recovering_stack);
  RGWCoroutinesStack* pending_stack = new RGWCoroutinesStack(driver->ctx(), &crs);
  pending_stack->call(new RGWReadPendingBucketShardsCoroutine(&sc_local, shard_id, pending_buckets, sync_marker, max_entries));
  stacks.push_back(pending_stack);
  ret = crs.run(dpp, stacks);
  http_manager.stop();
  return ret;
}

CephContext *RGWBucketPipeSyncStatusManager::get_cct() const
{
  return driver->ctx();
}

// 从源端列表恢复所有者标识和显示名，创建删除标记时沿用。
void rgw_bucket_entry_owner::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("ID", id, obj);
  JSONDecoder::decode_json("DisplayName", display_name, obj);
}

// 整桶版本列表的一页，包含查询边界和各版本条目。
struct bucket_list_result {
  // 桶名和前缀描述本页的列举范围。
  string name;
  string prefix;
  // 对象名和版本标识共同定位同名对象中的续读点。
  string key_marker;
  string version_id_marker;
  // 页容量与是否截断分别表示上限和是否还有后续数据。
  int max_keys;
  bool is_truncated;
  list<bucket_list_entry> entries;

  bucket_list_result() : max_keys(0), is_truncated(false) {}

  // 复用响应前清除上一页条目及截断位。
  void reset_entries() {
    entries.clear();
    is_truncated = false;
  }

  // 解码源端版本列表，保留分页信息和条目顺序。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("Name", name, obj);
    JSONDecoder::decode_json("Prefix", prefix, obj);
    JSONDecoder::decode_json("KeyMarker", key_marker, obj);
    JSONDecoder::decode_json("VersionIdMarker", version_id_marker, obj);
    JSONDecoder::decode_json("MaxKeys", max_keys, obj);
    JSONDecoder::decode_json("IsTruncated", is_truncated, obj);
    JSONDecoder::decode_json("Entries", entries, obj);
  }
};

// 以对象名和版本号为起点向源区列举整桶版本。
class RGWListRemoteBucketCR: public RGWCoroutine {
  // 连接来自源区上下文，桶标识由外层管道持有。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  const rgw_bucket_shard& bs;
  // 复制起点并借用结果槽，避免异步读取时起点变化。
  rgw_obj_key marker_position;

  bucket_list_result *result;

public:
  // 发起下一页前先清理旧条目。
  RGWListRemoteBucketCR(RGWDataSyncCtx *_sc, const rgw_bucket_shard& bs,
                        rgw_obj_key& _marker_position, bucket_list_result *_result)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env), bs(bs),
      marker_position(_marker_position), result(_result) {
        result->reset_entries();
      }

  // 按版本列举使历史版本和删除标记都能进入全量流程。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      yield {
        // 同时发送对象名和版本游标，防止跨页漏掉同名版本。
        rgw_http_param_pair pairs[] = { { "versions" , NULL },
					{ "format" , "json" },
					{ "objs-container" , "true" },
					{ "key-marker" , marker_position.name.c_str() },
					{ "version-id-marker" , marker_position.instance.c_str() },
	                                { NULL, NULL } };
        // 请求路径只使用桶标识，没有把源分片号作为列举边界。
        string p = string("/") + bs.bucket.get_key(':', 0);
        call(new RGWReadRESTResourceCR<bucket_list_result>(sync_env->cct, sc->conn, sync_env->http_manager, p, pairs, result));
      }
      // 列举失败直接上报，不能作为末页处理。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 源端声明的下一代布局，决定换代后需要等待的分片数。
struct next_bilog_result {
  uint64_t generation = 0;
  int num_shards = 0;

  // 从同一个后继描述解析代号和分片规模。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("generation", generation, obj);
    JSONDecoder::decode_json("num_shards", num_shards, obj);
  }
};

// 桶索引日志页将本代截断状态与可选后继代分开表示。
struct bilog_list_result {
  list<rgw_bi_log_entry> entries;
  bool truncated{false};
  std::optional<next_bilog_result> next_log;

  // 读取本页条目和后继信息，空页也可能携带换代依据。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("entries", entries, obj);
    JSONDecoder::decode_json("truncated", truncated, obj);
    JSONDecoder::decode_json("next_log", next_log, obj);
  }
};

// 读取指定源桶实例、分片和代号上的一页索引日志。
class RGWListBucketIndexLogCR: public RGWCoroutine {
  // 同步上下文提供源区连接，环境负责异步请求。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  // 实例分片键和起始日志编号在发出请求前固定。
  const string instance_key;
  string marker;

  // 调用方持有分页结果，计时对象跨越异步请求。
  bilog_list_result *result;
  std::optional<PerfGuard> timer;
  // 将数值代号转成请求参数，实际格式版本由下面的参数表指定。
  uint64_t generation;
  std::string gen_str = std::to_string(generation);
  uint32_t format_ver{1};

public:
  // 复制当前分片和游标，避免后续翻页改变已提交的参数。
  RGWListBucketIndexLogCR(RGWDataSyncCtx *_sc, const rgw_bucket_shard& bs, string& _marker,
                          uint64_t _generation, bilog_list_result *_result)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      instance_key(bs.get_key()), marker(_marker), result(_result), generation(_generation) {}

  // 用第二版接口读取支持跨代交接的桶索引日志。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      if (sync_env->counters) {
        timer.emplace(sync_env->counters, sync_counters::l_poll);
      }
      yield {
        // 同时限定桶实例、起点和代号，避免把相同编号用到另一代。
        rgw_http_param_pair pairs[] = { { "bucket-instance", instance_key.c_str() },
					{ "format" , "json" },
					{ "marker" , marker.c_str() },
					{ "type", "bucket-index" },
					{ "generation", gen_str.c_str() },
					{ "format-ver", "2"},
	                                { NULL, NULL } };

        // 等源端返回条目、截断位和可选后继代。
        call(new RGWReadRESTResourceCR<bilog_list_result>(sync_env->cct, sc->conn, sync_env->http_manager,
                                                      "/admin/log", pairs, result));
      }
      timer.reset();
      // 保留读取错误，分片回放层决定是否容忍缺失。
      if (retcode < 0) {
        if (sync_env->counters) {
          sync_env->counters->inc(sync_counters::l_poll_err);
        }
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

#define BUCKET_SYNC_UPDATE_MARKER_WINDOW 10

// 按对象键跟踪全量完成前缀，把位置和累计数量一起保存。
class RGWBucketFullSyncMarkerTrack : public RGWSyncShardMarkerTrack<rgw_obj_key, rgw_obj_key> {
  // 本地环境提供整桶状态写入服务。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  // 状态对象和可变进度由整桶同步协程持有。
  const rgw_raw_obj& status_obj;
  rgw_bucket_sync_status& sync_status;
  RGWSyncTraceNodeRef tn;
  // 整桶游标写入和阶段切换共用同一版本槽。
  RGWObjVersionTracker& objv_tracker;

public:
  // 采用十项刷新窗口，队列清空时也可提前刷新。
  RGWBucketFullSyncMarkerTrack(RGWDataSyncCtx *_sc,
                               const rgw_raw_obj& status_obj,
                               rgw_bucket_sync_status& sync_status,
                               RGWSyncTraceNodeRef tn,
                               RGWObjVersionTracker& objv_tracker)
    : RGWSyncShardMarkerTrack(BUCKET_SYNC_UPDATE_MARKER_WINDOW),
      sc(_sc), sync_env(_sc->env), status_obj(status_obj),
      sync_status(sync_status), tn(std::move(tn)), objv_tracker(objv_tracker)
  {}

  // 基类选出未完成项之前的最大安全位置后构造整桶写入。
  RGWCoroutine *store_marker(const rgw_obj_key& new_marker, uint64_t index_pos, const real_time& timestamp) override {
    // 键和累计条数取自同一完成项，恢复时才可一起续用。
    sync_status.full.position = new_marker;
    sync_status.full.count = index_pos;
    tn->log(20, SSTR("updating marker oid=" << status_obj.oid << " marker=" << new_marker));
    // 返回带版本的写协程，实际执行由顺序控制器安排。
    return new RGWSimpleRadosWriteCR<rgw_bucket_sync_status>(
        sync_env->dpp, sync_env->driver,
        status_obj, sync_status, &objv_tracker);
  }

  // 同时积压多个进度更新时保留最后一次待写请求。
  RGWOrderCallCR *allocate_order_control_cr() override {
    return new RGWLastCallerWinsCR(sync_env->cct);
  }
};

// write the incremental sync status and update 'stable_timestamp' on success
// 将分片增量游标写入属性，确认成功后才报告稳定时间。
class RGWWriteBucketShardIncSyncStatus : public RGWCoroutine {
  // 复制目标对象和游标，确保排队期间写入内容不变。
  RGWDataSyncEnv *sync_env;
  rgw_raw_obj obj;
  rgw_bucket_shard_inc_sync_marker sync_marker;
  // 可选时间槽归上层持有，版本槽随属性写入更新。
  ceph::real_time* stable_timestamp;
  RGWObjVersionTracker& objv_tracker;
  // 属性缓冲保留到异步写返回。
  std::map<std::string, bufferlist> attrs;
 public:
  // 捕获本次刷新快照，避免使用后续预读的时间。
  RGWWriteBucketShardIncSyncStatus(RGWDataSyncEnv *sync_env,
                                   const rgw_raw_obj& obj,
                                   const rgw_bucket_shard_inc_sync_marker& sync_marker,
                                   ceph::real_time* stable_timestamp,
                                   RGWObjVersionTracker& objv_tracker)
    : RGWCoroutine(sync_env->cct), sync_env(sync_env), obj(obj),
      sync_marker(sync_marker), stable_timestamp(stable_timestamp),
      objv_tracker(objv_tracker)
  {}
  // 先编码增量属性，再等待带版本的写请求。
  int operate(const DoutPrefixProvider *dpp) {
    reenter(this) {
      sync_marker.encode_attr(attrs);

      yield call(new RGWSimpleRadosWriteAttrsCR(sync_env->dpp, sync_env->driver,
                                                obj, attrs, &objv_tracker));
      // 写错立即返回，不能把内存时间当作已保存进度。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      // 仅向请求进度反馈的调用者发布这次写成的时间。
      if (stable_timestamp) {
        *stable_timestamp = sync_marker.timestamp;
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 同时跟踪日志完成顺序和对象操作冲突，约束增量并发。
class RGWBucketIncSyncShardMarkerTrack : public RGWSyncShardMarkerTrack<string, rgw_obj_key> {
  // 通过同步环境在本地日志池定位增量状态。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  // 写入对象与待刷新的游标副本按分片和代号隔离。
  rgw_raw_obj obj;
  rgw_bucket_shard_inc_sync_marker sync_marker;

  // 正向索引用完整对象键阻止相同版本并发执行。
  map<rgw_obj_key, string> key_to_marker;

  // 反向索引保存完成时需要释放的键和逻辑头占用标志。
  struct operation {
    rgw_obj_key key;
    bool is_olh;
  };
  // 按日志位置查回操作，逻辑头另按对象名跨版本互斥。
  map<string, operation> marker_to_op;
  std::set<std::string> pending_olh; // object names with pending olh operations

  RGWSyncTraceNodeRef tn;
  // 版本槽约束写入，可选时间槽只接收已确认进度。
  RGWObjVersionTracker& objv_tracker;
  ceph::real_time* stable_timestamp;

  // 条目完成时解除该日志位置登记的所有并发限制。
  void handle_finish(const string& marker) override {
    auto iter = marker_to_op.find(marker);
    // 没有对应操作就无需释放对象占用。
    if (iter == marker_to_op.end()) {
      return;
    }
    auto& op = iter->second;
    // 移除完整键并清除重复到达时留下的重试请求。
    key_to_marker.erase(op.key);
    reset_need_retry(op.key);
    // 仅逻辑头操作释放按对象名设置的占用。
    if (op.is_olh) {
      pending_olh.erase(op.key.name);
    }
    // 最后删除反向记录，之后不能再使用其操作引用。
    marker_to_op.erase(iter);
  }

public:
  // 按本代状态对象初始化跟踪器，沿用十项刷新窗口。
  RGWBucketIncSyncShardMarkerTrack(RGWDataSyncCtx *_sc,
                         const string& _marker_oid,
                         const rgw_bucket_shard_inc_sync_marker& _marker,
                         RGWSyncTraceNodeRef tn,
                         RGWObjVersionTracker& objv_tracker,
                         ceph::real_time* stable_timestamp)
    : RGWSyncShardMarkerTrack(BUCKET_SYNC_UPDATE_MARKER_WINDOW),
      sc(_sc), sync_env(_sc->env),
      obj(sync_env->svc->zone->get_zone_params().log_pool, _marker_oid),
      sync_marker(_marker), tn(std::move(tn)), objv_tracker(objv_tracker),
      stable_timestamp(stable_timestamp)
  {}

  // 返回当前代的状态对象，供调用者定位同一分片。
  const rgw_raw_obj& get_obj() const { return obj; }

  // 将可提交的日志位置和时间封装为一次属性写。
  RGWCoroutine* store_marker(const string& new_marker, uint64_t index_pos, const real_time& timestamp) override {
    sync_marker.position = new_marker;
    sync_marker.timestamp = timestamp;

    tn->log(20, SSTR("updating marker marker_oid=" << obj.oid << " marker=" << new_marker << " timestamp=" << timestamp));
    // 时间输出交由写协程在成功后更新。
    return new RGWWriteBucketShardIncSyncStatus(sync_env, obj, sync_marker,
                                                stable_timestamp, objv_tracker);
  }

  /*
   * create index from key -> <op, marker>, and from marker -> key
   * this is useful so that we can insure that we only have one
   * entry for any key that is used. This is needed when doing
   * incremental sync of data, and we don't want to run multiple
   * concurrent sync operations for the same bucket shard 
   * Also, we should make sure that we don't run concurrent operations on the same key with
   * different ops.
   */
  // 在派发前登记键与日志位置的双向关联。
  bool index_key_to_marker(const rgw_obj_key& key, const string& marker, bool is_olh) {
    auto result = key_to_marker.emplace(key, marker);
    // 同一键尚未释放时通知原任务重查，不再并发派发。
    if (!result.second) { // exists
      set_need_retry(key);
      return false;
    }
    // 成功占用后保存反向记录，便于完成回调释放。
    marker_to_op[marker] = operation{key, is_olh};
    // 改动逻辑头时还要占用不含版本号的对象名。
    if (is_olh) {
      // prevent other olh ops from starting on this object name
      pending_olh.insert(key.name);
    }
    return true;
  }

  // 判断新操作是否需要先等待已有对象任务完成。
  bool can_do_op(const rgw_obj_key& key, bool is_olh) {
    // serialize olh ops on the same object name
    // 同名逻辑头操作即使涉及不同版本也要串行。
    if (is_olh && pending_olh.count(key.name)) {
      tn->log(20, SSTR("sync of " << key << " waiting for pending olh op"));
      return false;
    }
    // 其他情况仍须排除完全相同的在途对象键。
    return (key_to_marker.find(key) == key_to_marker.end());
  }

  // 合并尚未执行的进度写，避免旧位置晚于新位置写回。
  RGWOrderCallCR *allocate_order_control_cr() override {
    return new RGWLastCallerWinsCR(sync_env->cct);
  }
};

// 区分可跳过的缺失或权限错误与应阻止推进的失败。
static bool ignore_sync_error(int err) {
  switch (err) {
    case -ENOENT:
    case -EPERM:
      return true;
    default:
      break;
  }
  return false;
}

// 全量和增量共用对象执行逻辑，模板参数区分各自的游标类型。
template <class T, class K>
class RGWBucketSyncSingleEntryCR : public RGWCoroutine {
  // 上下文提供源区身份，环境提供模块和错误记录器。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;

  // 条目执行期间借用管道及其中的源分片，父协程须等对象任务退出。
  rgw_bucket_sync_pipe& sync_pipe;
  rgw_bucket_shard& bs;

  // 复制对象键，允许删除时单独恢复显式空版本。
  rgw_obj_key key;
  // 是否版本化、空版本标志和逻辑头纪元各自传递不同语义。
  bool versioned;
  bool null_verid;
  std::optional<uint64_t> versioned_epoch;
  // 源所有者和修改时间供删除及删除标记操作使用。
  rgw_bucket_entry_owner owner;
  real_time timestamp;
  // 操作类型决定分派方式，完成状态决定能否执行。
  RGWModifyOp op;
  RGWPendingState op_state;

  // 保存原始位置，结束时据此通知所属跟踪器。
  T entry_marker;
  RGWSyncShardMarkerTrack<T, K> *marker_tracker;

  // 单独保留业务失败码，避免错误日志调用改写结果。
  int sync_status;

  stringstream error_ss;

  // 当前模块决定目标端实际执行的复制和删除动作。
  RGWDataSyncModule *data_sync_module;

  // 源位置与已访问区域集合一起向下传递，用于阻止循环复制。
  rgw_zone_set_entry source_trace_entry;
  rgw_zone_set zones_trace;

  RGWSyncTraceNodeRef tn;
  std::string zone_name;

  bool maybe_inject_error(int& retcode) const {
    const auto probability = cct->_conf->rgw_sync_data_inject_err_probability;

    if (probability <= 0 || rand() % 10000 >= probability * 10000.0) {
      return false;
    }

    // default to EIO if no specific error is listed
    const std::string_view error_list = cct->_conf->rgw_sync_data_inject_err_list;
    if (error_list.empty()) {
      retcode = -EIO;
      return true;
    }

    for (const std::string_view entry : ceph::split(error_list, ",")) {
      const auto separator = entry.find('=');
      if (separator == entry.npos ||
          entry.substr(0, separator) != key.name) {
        continue;
      }

      const auto value = entry.substr(separator + 1);
      int error_code = 0;
      const auto [end, parse_error] =
          std::from_chars(value.begin(), value.end(), error_code);
      if (parse_error == std::errc{} &&
          end == value.end() && error_code > 0) {
        retcode = -error_code;
        return true;
      }
    }
    return false;
  }

public:
  // 复制条目和版本信息，保留对父管道和进度跟踪器的借用。
  RGWBucketSyncSingleEntryCR(RGWDataSyncCtx *_sc,
                             rgw_bucket_sync_pipe& _sync_pipe,
                             const rgw_obj_key& _key, bool _versioned,
                             bool _null_verid,
                             std::optional<uint64_t> _versioned_epoch,
                             real_time& _timestamp,
                             const rgw_bucket_entry_owner& _owner,
                             RGWModifyOp _op, RGWPendingState _op_state,
		             const T& _entry_marker, RGWSyncShardMarkerTrack<T, K> *_marker_tracker, rgw_zone_set& _zones_trace,
                             RGWSyncTraceNodeRef& _tn_parent) : RGWCoroutine(_sc->cct),
						      sc(_sc), sync_env(_sc->env),
                                                      sync_pipe(_sync_pipe), bs(_sync_pipe.info.source_bs),
                                                      key(_key), versioned(_versioned),
                                                      null_verid(_null_verid),versioned_epoch(_versioned_epoch),
                                                      owner(_owner),
                                                      timestamp(_timestamp), op(_op),
                                                      op_state(_op_state),
                                                      entry_marker(_entry_marker),
                                                      marker_tracker(_marker_tracker),
                                                      sync_status(0){
    stringstream ss;
    ss << bucket_shard_str{bs} << "/" << key << "[" << versioned_epoch.value_or(0) << "]";
    set_description() << "bucket sync single entry (source_zone=" << sc->source_zone << ") b=" << ss.str() << " log_entry=" << entry_marker << " op=" << (int)op << " op_state=" << (int)op_state;
    set_status("init");

    tn = sync_env->sync_tracer->add_node(_tn_parent, "entry", SSTR(key));

    tn->log(20, SSTR("bucket sync single entry (source_zone=" << sc->source_zone << ") b=" << ss.str() << " log_entry=" << entry_marker << " op=" << (int)op << " op_state=" << (int)op_state));
    // 每条操作都经模块分派，使归档和默认目标具有不同删除行为。
    data_sync_module = sync_env->sync_module->get_data_handler();

    // 用源区及源桶实例键组成来源位置。
    source_trace_entry.zone = sc->source_zone.id;
    source_trace_entry.location_key = _sync_pipe.info.source_bs.bucket.get_key();

    // 复制传入轨迹再追加本地目标桶，避免改动其他条目的轨迹。
    zones_trace = _zones_trace;
    zones_trace.insert(sync_env->svc->zone->get_zone().id, _sync_pipe.info.dest_bucket.get_key());

    if (sc->env->ostr) {
      RGWZone* z;
      if ((z = sc->env->driver->svc()->zone->find_zone(sc->source_zone))) {
	zone_name = z->name;
      }
    }
  }

  // 仅对已完成的源操作执行复制，结束时按结果决定是否放行游标。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      /* skip entries that are not complete */
      // 未完成的索引操作跳到统一结算，不触发目标写入。
      if (op_state != CLS_RGW_STATE_COMPLETE) {
        goto done;
      }
      tn->set_flag(RGW_SNS_FLAG_ACTIVE);
      do {
        yield {
          // 每轮开始清除旧重试信号，以检测本轮执行期间的新变化。
          marker_tracker->reset_need_retry(key);
          // 空对象名不能用于发起复制，直接进入收尾。
          if (key.name.empty()) {
            /* shouldn't happen */
            set_status("skipping empty entry");
            tn->log(0, "entry with empty obj name, skipping");
            goto done;
          }
          if (maybe_inject_error(retcode)) {
            tn->log(0, SSTR(": injecting data sync error on key=" << key.name
                            << " err=" << retcode));
          } else if (op == CLS_RGW_OP_ADD ||
                     op == CLS_RGW_OP_LINK_OLH) {
            set_status("syncing obj");
            tn->log(5, SSTR("bucket sync: sync obj: " << sc->source_zone << "/" << bs.bucket << "/" << key << "[" << versioned_epoch.value_or(0) << "]"));
	    if (versioned_epoch) {
	      pretty_print(sc->env, "Syncing object s3://{}/{} version {} in sync from zone {}\n", 
			   bs.bucket.name, key, *versioned_epoch, zone_name);
	    } else {
	      pretty_print(sc->env, "Syncing object s3://{}/{} in sync from zone {}\n",
			   bs.bucket.name, key, zone_name);
	    }
            // 新增和链接逻辑头均通过模块拉取，携带纪元和访问轨迹。
            call(data_sync_module->sync_object(dpp, sc, sync_pipe, key, versioned_epoch,
                                               source_trace_entry, &zones_trace));
          // 普通删除与解除版本链接共用移除入口。
          } else if (op == CLS_RGW_OP_DEL || op == CLS_RGW_OP_UNLINK_INSTANCE) {
            set_status("removing obj");
	    if (versioned_epoch) {
	      pretty_print(sc->env, "Deleting object s3://{}/{} version {} in sync from zone {}\n",
			   bs.bucket.name, key, *versioned_epoch, zone_name);
	    } else {
	      pretty_print(sc->env, "Deleting object s3://{}/{} in sync from zone {}\n",
			   bs.bucket.name, key, zone_name);
	    }
            // 解除实例链接必须按版本化删除处理。
            if (op == CLS_RGW_OP_UNLINK_INSTANCE) {
              versioned = true;
            }
            // 源日志标明空版本时恢复显式实例名，避免按无实例键删除。
            if (null_verid) {
              key.instance = "null";
            }
            tn->log(10, SSTR("removing obj: " << sc->source_zone << "/" << bs.bucket << "/" << key << "[" << versioned_epoch.value_or(0) << "]"));
            // 默认模块按源时间和版本删除，归档模块返回空任务，call 将其按成功结算。
            call(data_sync_module->remove_object(dpp, sc, sync_pipe, key, timestamp, versioned, versioned_epoch.value_or(0), &zones_trace));
            // our copy of the object is more recent, continue as if it succeeded
          // 逻辑头指向删除标记时保留标记所有者，单独调用创建入口。
          } else if (op == CLS_RGW_OP_LINK_OLH_DM) {
            set_status("creating delete marker");
            tn->log(10, SSTR("creating delete marker: obj: " << sc->source_zone << "/" << bs.bucket << "/" << key << "[" << versioned_epoch.value_or(0) << "]"));
            call(data_sync_module->create_delete_marker(dpp, sc, sync_pipe, key, timestamp, owner, versioned, versioned_epoch.value_or(0), &zones_trace));
          }
          tn->set_resource_name(SSTR(bucket_str_noinstance(bs.bucket) << "/" << key));
        }
        // 条件不满足或权限拒绝按跳过结算，避免持续阻塞同一日志位置。
        if (retcode == -ERR_PRECONDITION_FAILED || retcode == -EPERM || retcode == -EACCES) {
	  pretty_print(sc->env, "Skipping object s3://{}/{} in sync from zone {}\n",
		       bs.bucket.name, key, zone_name);
          set_status("Skipping object sync: precondition failed (object contains newer change or policy doesn't allow sync)");
          tn->log(0, "Skipping object sync: precondition failed (object contains newer change or policy doesn't allow sync)");
          retcode = 0;
        }
      // 在途期间若同键再次请求同步，则重新执行后再结算。
      } while (marker_tracker->need_retry(key));
      {
        tn->unset_flag(RGW_SNS_FLAG_ACTIVE);
        if (retcode >= 0) {
          tn->log(10, "success");
        } else {
          tn->log(10, SSTR("failed, retcode=" << retcode << " (" << cpp_strerror(-retcode) << ")"));
        }
      }

      // 缺失对象允许通过，其他负值进一步区分是否阻塞进度。
      if (retcode < 0 && retcode != -ENOENT) {
        set_status() << "failed to sync obj; retcode=" << retcode;
        tn->log(0, SSTR("ERROR: failed to sync object: "
            << bucket_shard_str{bs} << "/" << key.name
            << " retcode=" << retcode
            << " (" << cpp_strerror(-retcode) << ")"));
        // 只有不可忽略的错误才保留为本次对象同步失败。
        if (!ignore_sync_error(retcode)) {
          // 忙和稍后重试仍保留失败，但不写对象错误日志。
          if (retcode != -EBUSY && retcode != -EAGAIN) {
            error_ss << bucket_shard_str{bs} << "/" << key.name;
          }
          // 在异步记错前保存真正的对象错误。
          sync_status = retcode;
        }
      }
      // 仅对构造了对象路径的失败写入错误日志。
      if (!error_ss.str().empty()) {
        yield call(sync_env->error_logger->log_error_cr(dpp, sc->conn->get_remote_id(), "data", error_ss.str(), -retcode, string("failed to sync object") + cpp_strerror(-sync_status)));
      }
done:
      tn->log(20, SSTR("before marker tracker finish sync_status=" << sync_status << " retcode=" << retcode));
      // 成功或可跳过时才完成当前位置，实际失败保留进度缺口。
      if (sync_status == 0) {
        /* update marker */
        set_status() << "calling marker_tracker->finish(" << entry_marker << ")";
        // 完成登记可能返回空任务，此时调用接口按成功处理，并不表示发生了写入。
        yield call(marker_tracker->finish(entry_marker));
        sync_status = retcode;
      }
      tn->log(20, SSTR("sync_status=" << sync_status << " retcode=" << retcode));
      // 业务失败或游标写失败都需要通知父层停止推进。
      if (sync_status < 0) {
        return set_cr_error(sync_status);
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 按管道前缀列举整桶所有版本，等待对象任务成功后发布增量阶段。
class RGWBucketFullSyncCR : public RGWCoroutine {
  // 上下文和环境提供远端列举与本地状态写入。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  // 借用管道和整桶进度，源分片仅用于确定源桶。
  rgw_bucket_sync_pipe& sync_pipe;
  rgw_bucket_sync_status& sync_status;
  rgw_bucket_shard& bs;
  // 持有只读租约引用，外层仍负责停租。
  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr;
  // 本页版本和迭代位置在异步派发期间保持有效。
  bucket_list_result list_result;
  list<bucket_list_entry>::iterator entries_iter;
  // 列举游标可先于持久进度移动，当前条目指向页内元素。
  rgw_obj_key list_marker;
  bucket_list_entry *entry{nullptr};

  // 从持久计数续算匹配条目，独立保存子任务错误。
  int total_entries{0};

  int sync_result{0};

  // 整桶游标与阶段写入共享目标对象和版本槽。
  const rgw_raw_obj& status_obj;
  RGWObjVersionTracker& objv;

  // 全量列表没有逐项日志轨迹，构造时设置初始位置。
  rgw_zone_set zones_trace;

  RGWSyncTraceNodeRef tn;
  // 跟踪器只提交没有在途缺口的完成前缀。
  RGWBucketFullSyncMarkerTrack marker_tracker;

  // 缓存当前匹配前缀，减少连续对象的规则查找。
  struct _prefix_handler {
    // 保留规则引用，使跨页使用的前缀迭代器有稳定来源。
    RGWBucketSyncFlowManager::pipe_rules_ref rules;
    RGWBucketSyncFlowManager::pipe_rules::prefix_map_t::const_iterator iter;
    // 尚未选中前缀时需要从当前列举位置重新查找。
    std::optional<string> cur_prefix;

    // 使用本管道的前缀规则限制全量范围。
    void set_rules(RGWBucketSyncFlowManager::pipe_rules_ref& _rules) {
      rules = _rules;
    }

    // 检查续读点是否仍在当前范围，必要时调整到候选前缀。
    bool revalidate_marker(rgw_obj_key *marker) {
      // 当前前缀仍匹配时保留对象名和版本位置。
      if (cur_prefix &&
          boost::starts_with(marker->name, *cur_prefix)) {
        return true;
      }
      // 没有规则就没有可继续列举的范围。
      if (!rules) {
        return false;
      }
      // 找不到候选前缀时终止整桶遍历。
      iter = rules->prefix_search(marker->name);
      if (iter == rules->prefix_end()) {
        return false;
      }
      // 改用前缀起点时清空旧对象版本，避免把不同键的游标拼在一起。
      cur_prefix = iter->first;
      marker->name = *cur_prefix;
      marker->instance.clear();
      return true;
    }

    // 对实际返回的对象再次核实前缀，不能只依赖起始位置。
    bool check_key_handled(const rgw_obj_key& key) {
      // 未配置规则时没有可处理的键。
      if (!rules) {
        return false;
      }
      // 连续命中缓存前缀时无需再查规则表。
      if (cur_prefix &&
          boost::starts_with(key.name, *cur_prefix)) {
        return true;
      }
      // 越出当前范围后查找新候选，找不到则跳过本键。
      iter = rules->prefix_search(key.name);
      if (iter == rules->prefix_end()) {
        return false;
      }
      cur_prefix = iter->first;
      // 候选可能只是排序靠后的前缀，仍须核实确实匹配。
      return boost::starts_with(key.name, iter->first);
    }
  } prefix_handler;

public:
  // 绑定整桶状态及租约，构造与阶段写入共用版本的跟踪器。
  RGWBucketFullSyncCR(RGWDataSyncCtx *_sc,
                      rgw_bucket_sync_pipe& _sync_pipe,
                      const rgw_raw_obj& status_obj,
                      boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
                      rgw_bucket_sync_status& sync_status,
                      RGWSyncTraceNodeRef tn_parent,
                      RGWObjVersionTracker& objv_tracker)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      sync_pipe(_sync_pipe), sync_status(sync_status),
      bs(_sync_pipe.info.source_bs),
      lease_cr(std::move(lease_cr)), status_obj(status_obj), objv(objv_tracker),
      tn(sync_env->sync_tracer->add_node(tn_parent, "full_sync",
                                         SSTR(bucket_shard_str{bs}))),
      marker_tracker(sc, status_obj, sync_status, tn, objv_tracker)
  {
    // 初始轨迹用源区和目标桶键组合，条目任务还会加入本地位置。
    zones_trace.insert(sc->source_zone.id, sync_pipe.info.dest_bucket.get_key());
    // 从当前管道提取前缀规则供列举和逐键检查。
    prefix_handler.set_rules(sync_pipe.get_rules());
  }

  // 从已保存的对象版本继续扫描并汇总异步结果。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 读取位置随遍历移动，持久位置按完成顺序另行推进。
int RGWBucketFullSyncCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 同时恢复对象版本和累计数，避免续扫时从零计数。
    list_marker = sync_status.full.position;

    total_entries = sync_status.full.count;
    do {
      // 页首失租时停止列举，先排空再尝试刷新完成前缀。
      if (lease_cr && !lease_cr->is_locked()) {
        tn->log(1, "no lease or lease is lost, abort");
        drain_all();
	yield call(marker_tracker.flush());
        // 刷新失败优先返回写错，刷新成功仍以取消退出。
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: bucket full sync marker_tracker.flush() returned retcode=" << retcode));
          return set_cr_error(retcode);
	}
        return set_cr_error(-ECANCELED);
      }
      set_status("listing remote bucket");
      tn->log(20, "listing bucket for full sync");

      // 已无可用前缀时结束列举，仍需等待已派发的对象。
      if (!prefix_handler.revalidate_marker(&list_marker)) {
        set_status() << "finished iterating over all available prefixes: last marker=" << list_marker;
        tn->log(20, SSTR("finished iterating over all available prefixes: last marker=" << list_marker));
        break;
      }

      // 按校正后的键和版本读取源桶下一页。
      yield call(new RGWListRemoteBucketCR(sc, bs, list_marker, &list_result));
      // 除缺失外的列举错误都先回收在途任务并安排刷新。
      if (retcode < 0 && retcode != -ENOENT) {
        tn->log(5, SSTR("failed bucket listing retcode=" << retcode));
        set_status("failed bucket listing, going down");
        drain_all();
        yield spawn(marker_tracker.flush(), true);
        return set_cr_error(retcode);
      }

      tn->log(20, SSTR("listed bucket for full sync list_result.entries.size=" <<
        list_result.entries.size() << " is_truncated=" << list_result.is_truncated)
      );
      if (list_result.entries.size() > 0) {
        tn->set_flag(RGW_SNS_FLAG_ACTIVE); /* actually have entries to sync */
      }

      entries_iter = list_result.entries.begin();
      // 同页中的不同版本各自参与筛选与进度登记。
      for (; entries_iter != list_result.entries.end(); ++entries_iter) {
        // 页内也可能失租，排空并刷新后禁止切换阶段。
        if (lease_cr && !lease_cr->is_locked()) {
          drain_all();
          yield call(marker_tracker.flush());
          tn->log(1, "no lease or lease is lost, abort");
          if (retcode < 0) {
            tn->log(0, SSTR("ERROR: bucket full sync marker_tracker.flush() returned retcode=" << retcode));
            return set_cr_error(retcode);
          }
          return set_cr_error(-ECANCELED);
        }
        // for testing purpose to slow down the execution pace of the this loop
        if (cct->_conf->rgw_inject_delay_sec > 0) {
          if (std::string_view(cct->_conf->rgw_inject_delay_pattern) ==
              "delay_bucket_full_sync_loop") {
            yield {
              utime_t dur;
              dur.set_from_double(cct->_conf->rgw_inject_delay_sec);
              tn->log(0, SSTR("injecting a delay of " << dur << "s"));
              wait(dur);
            }
          }
        }
        tn->log(20, SSTR("[full sync] syncing object: "
            << bucket_shard_str{bs} << "/" << entries_iter->key));
        entry = &(*entries_iter);
        // 在过滤前移动列举位置，使不匹配对象也不会被反复列出。
        list_marker = entries_iter->key;
        // 前缀不匹配时不计入本管道的同步条数。
        if (!prefix_handler.check_key_handled(entries_iter->key)) {
          set_status() << "skipping entry due to policy rules: " << entries_iter->key;
          tn->log(20, SSTR("skipping entry due to policy rules: " << entries_iter->key));
          continue;
        }
        // 先累计匹配条目，再用完整对象键检查是否已在途。
        total_entries++;
        if (!marker_tracker.start(entry->key, total_entries, real_time())) {
          tn->log(0, SSTR("ERROR: cannot start syncing " << entry->key << ". Duplicate entry?"));
        } else {
          using SyncCR = RGWBucketSyncSingleEntryCR<rgw_obj_key, rgw_obj_key>;
          // 将列表项视为已完成操作，按版本、所有者和修改类型派发。
          yield spawn(new SyncCR(sc, sync_pipe, entry->key,
                                 false, /* versioned, only matters for object removal */
                                 false,
                                 entry->versioned_epoch, entry->mtime,
                                 entry->owner, entry->get_modify_op(), CLS_RGW_STATE_COMPLETE,
                                 entry->key, &marker_tracker, zones_trace, tn),
                      false);
        }
        // 按动态窗口回收对象任务，保留负值但继续收集。
        drain_with_cb(sc->lcc.adj_concurrency(cct->_conf->rgw_bucket_sync_spawn_window),
                      [&](uint64_t stack_id, int ret) {
                if (ret < 0) {
                  tn->log(10, "a sync operation returned error");
                  sync_result = ret;
                }
                return 0;
              });
      }
    // 只有本页截断且未观察到错误才继续取页。
    } while (list_result.is_truncated && sync_result == 0);
    set_status("done iterating over all objects");
    tn->log(20, SSTR("done iterating over all objects sync_result=" << sync_result <<
      " list_result.is_truncated=" << list_result.is_truncated));

    /* wait for all operations to complete */
    // 等待最后一批对象，避免漏掉窗口未满时的失败。
    drain_all_cb([&](uint64_t stack_id, int ret) {
      if (ret < 0) {
        tn->log(10, "a sync operation returned error");
        sync_result = ret;
      }
      return 0;
    });
    tn->unset_flag(RGW_SNS_FLAG_ACTIVE);
    // 排空期间也可能失租，此时只刷新进度并返回取消。
    if (lease_cr && !lease_cr->is_locked()) {
      tn->log(1, "no lease or lease is lost, abort");
      yield call(marker_tracker.flush());
      if (retcode < 0) {
        tn->log(0, SSTR("ERROR: bucket full sync marker_tracker.flush() returned retcode=" << retcode));
        return set_cr_error(retcode);
      }
      return set_cr_error(-ECANCELED);
    }
    // 即使不足刷新窗口也要保存最后的可提交位置。
    yield call(marker_tracker.flush());
    if (retcode < 0) {
      tn->log(0, SSTR("ERROR: bucket full sync marker_tracker.flush() returned retcode=" << retcode));
      return set_cr_error(retcode);
    }
    /* update sync state to incremental */
    // 对象任务均未上报失败才发布增量阶段，策略跳过的对象也算完成。
    if (sync_result == 0) {
      sync_status.state = BucketSyncState::Incremental;
      tn->log(5, SSTR("set bucket state=" << sync_status.state));
      // 用同一版本槽写回整桶状态，防止覆盖并发变更。
      yield call(new RGWSimpleRadosWriteCR<rgw_bucket_sync_status>(
	      dpp, sync_env->driver, status_obj, sync_status, &objv));
      tn->log(5, SSTR("bucket status objv=" << objv));
    } else {
      tn->log(10, SSTR("backing out with sync_status=" << sync_result));
    }
    // 对象成功而状态写错时返回写入错误。
    if (retcode < 0 && sync_result == 0) { /* actually tried to set incremental state and failed */
      tn->log(0, SSTR("ERROR: failed to set sync state on bucket "
          << bucket_shard_str{bs} << " retcode=" << retcode));
      return set_cr_error(retcode);
    }
    // 对象失败则保留全量阶段并返回子任务错误。
    if (sync_result < 0) {
      return set_cr_error(sync_result);
    }
    return set_cr_done();
  }
  return 0;
}

// 本处只将链接逻辑头和解除实例链接归入纪元冲突检查。
static bool has_olh_epoch(RGWModifyOp op) {
  return op == CLS_RGW_OP_LINK_OLH || op == CLS_RGW_OP_UNLINK_INSTANCE;
}

// 以整桶对象版本协调多个分片并发报告本代完成。
class RGWBucketShardIsDoneCR : public RGWCoroutine {
  // 同步环境提供读写整桶状态的本地驱动。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  // 每轮读入最新完成位图，目标对象由父任务持有。
  rgw_bucket_sync_status bucket_status;
  const rgw_raw_obj& bucket_status_obj;
  // 本分片号用于置位，版本槽用于发现其他分片抢先写入。
  const int shard_id;
  RGWObjVersionTracker objv_tracker;
  // 区分本次报告所属的旧代和源端声明的后继布局。
  const next_bilog_result& next_log;
  const uint64_t generation;

public:
  // 固定完成报告的分片和代号，重读时仍以原报告为准。
  RGWBucketShardIsDoneCR(RGWDataSyncCtx *_sc, const rgw_raw_obj& _bucket_status_obj,
                         int _shard_id, const next_bilog_result& _next_log, const uint64_t _gen)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      bucket_status_obj(_bucket_status_obj),
      shard_id(_shard_id), next_log(_next_log), generation(_gen) {}

  // 用读取、合并和条件写循环避免分片间丢失完成标志。
  int operate(const DoutPrefixProvider* dpp) override
  {
    reenter(this) {
      do {
        // read bucket sync status
        // 丢弃冲突前的版本，重新获取整桶状态和当前版本。
        objv_tracker.clear();
        using ReadCR = RGWSimpleRadosReadCR<rgw_bucket_sync_status>;
        yield call(new ReadCR(dpp, sync_env->driver,
                              bucket_status_obj, &bucket_status, false, &objv_tracker));
        // 读取失败时没有可靠的完成位图，不能继续写入。
        if (retcode < 0) {
          ldpp_dout(dpp, 20) << "failed to read bucket shard status: "
              << cpp_strerror(retcode) << dendl;
          return set_cr_error(retcode);
        }

        // 已退出增量阶段时忽略迟到报告。
        if (bucket_status.state != BucketSyncState::Incremental) {
          // exit with success to avoid stale shard being
          // retried in error repo if we lost a race
          ldpp_dout(dpp, 20) << "RGWBucketShardIsDoneCR found sync state = " << bucket_status.state << dendl;
          return set_cr_done();
        }

        // 已经换代时不能把旧分片的完成位置入新代。
        if (bucket_status.incremental_gen != generation) {
          // exit with success to avoid stale shard being
          // retried in error repo if we lost a race
          ldpp_dout(dpp, 20) << "RGWBucketShardIsDoneCR expected gen: " << generation
              << ", got: " << bucket_status.incremental_gen << dendl;
          return set_cr_done();
        }

        yield {
          // update bucket_status after a shard is done with current gen
          auto& done = bucket_status.shards_done_with_gen;
          // 只修改本分片对应的完成位，保留其他分片的结果。
          done[shard_id] = true;

          // increment gen if all shards are already done with current gen
          // 全部旧分片完成后才允许使用后继代。
          if (std::all_of(done.begin(), done.end(),
            [] (const bool done){return done; } )) {
            bucket_status.incremental_gen = next_log.generation;
            // 先清空旧完成位，再按新代分片数重建，即使分片数没变也不能沿用。
            done.clear();
            done.resize(next_log.num_shards, false);
          }
          ldpp_dout(dpp, 20) << "bucket status incremental gen is " << bucket_status.incremental_gen << dendl;
          using WriteCR = RGWSimpleRadosWriteCR<rgw_bucket_sync_status>;
          // 位图与代号在同一次带版本写入中生效。
          call(new WriteCR(dpp, sync_env->driver,
                            bucket_status_obj, bucket_status, &objv_tracker, false));
        }
        // 版本冲突以外的错误直接上报，成功即完成交接。
        if (retcode < 0 && retcode != -ECANCELED) {
          ldpp_dout(dpp, 20) << "failed to write bucket sync status: " << cpp_strerror(retcode) << dendl;
          return set_cr_error(retcode);
        } else if (retcode >= 0) {
          return set_cr_done();
        }
      // 冲突时重新读取并合并，不能反复提交旧快照。
      } while (retcode == -ECANCELED);
    }
    return 0;
  }
};

// 对单代桶索引日志先在页内挑选操作，再按冲突关系派发对象任务。
class RGWBucketShardIncrementalSyncCR : public RGWCoroutine {
  // 源区连接用于列举，管道及规则限制允许复制的目标和键。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  rgw_bucket_sync_pipe& sync_pipe;
  RGWBucketSyncFlowManager::pipe_rules_ref rules;
  // 源分片定位日志，整桶状态对象用于换代汇报。
  rgw_bucket_shard& bs;
  const rgw_raw_obj& bucket_status_obj;
  // 可选外层租约在每页和每个条目开始时复查。
  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr;
  // 保留完整响应中的后继布局，将条目移出供两轮遍历。
  bilog_list_result extended_result;
  list<rgw_bi_log_entry> list_result;
  // 后继分片数、代号及本页截断位来自源端响应。
  int next_num_shards;
  uint64_t next_gen;
  bool truncated;

  // 停止记录可缩短第二轮遍历的结束边界。
  list<rgw_bi_log_entry>::iterator entries_iter, entries_end;
  // 按对象名与实例选取候选时间和操作，作用范围仅为一页。
  map<pair<string, string>, pair<real_time, RGWModifyOp> > squash_map;
  // 共享分片状态保存读取位置，本次请求固定索引代。
  rgw_bucket_shard_sync_info& sync_info;
  uint64_t generation;
  // 解析后的键与当前条目跨冲突等待保存。
  rgw_obj_key key;
  rgw_bi_log_entry *entry{nullptr};
  bool updated_status{false};
  // 本地区域和目标桶键共同标识需要排除的回环。
  rgw_zone_id zone_id;
  string target_location_key;

  // 去掉显式分片前缀后的日志编号用于续读和完成登记。
  string cur_id;

  // 异步对象错误与源端停止指令走不同收尾路径。
  int sync_status{0};
  bool syncstopped{false};

  RGWSyncTraceNodeRef tn;
  // 跟踪器控制键冲突和进度写入，临时返回码用于收集子任务。
  RGWBucketIncSyncShardMarkerTrack marker_tracker;
  int ret = 0;

public:
  // 绑定分片状态对象和整桶对象，分别承担游标刷新和换代。
  RGWBucketShardIncrementalSyncCR(RGWDataSyncCtx *_sc,
                                  rgw_bucket_sync_pipe& _sync_pipe,
                                  const std::string& shard_status_oid,
                                  const rgw_raw_obj& _bucket_status_obj,
                                  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
                                  rgw_bucket_shard_sync_info& sync_info,
                                  uint64_t generation,
                                  RGWSyncTraceNodeRef& _tn_parent,
                                  RGWObjVersionTracker& objv_tracker,
                                  ceph::real_time* stable_timestamp)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      sync_pipe(_sync_pipe), bs(_sync_pipe.info.source_bs),
      bucket_status_obj(_bucket_status_obj), lease_cr(std::move(lease_cr)),
      sync_info(sync_info), generation(generation), zone_id(sync_env->svc->zone->get_zone().id),
      tn(sync_env->sync_tracer->add_node(_tn_parent, "inc_sync",
                                         SSTR(bucket_shard_str{bs}))),
      // 将稳定时间输出交给跟踪器，预读时不会提前更新它。
      marker_tracker(sc, shard_status_oid, sync_info.inc_marker, tn,
                     objv_tracker, stable_timestamp)
  {
    set_description() << "bucket shard incremental sync bucket="
        << bucket_shard_str{bs};
    set_status("init");
    // 固定本次管道的前缀规则和目标轨迹键。
    rules = sync_pipe.get_rules();
    target_location_key = sync_pipe.info.dest_bucket.get_key();
  }

  // 校验实际对象名是否落入管道的前缀集合。
  bool check_key_handled(const rgw_obj_key& key) {
    // 没有规则时不接受对象。
    if (!rules) {
      return false;
    }
    // 查不到候选前缀或候选不匹配时均跳过。
    auto iter = rules->prefix_search(key.name);
    if (iter == rules->prefix_end()) {
      return false;
    }
    return boost::starts_with(key.name, iter->first);
  }

  // 处理本代日志，必要时向整桶状态报告分片完成。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 分页回放索引日志，每页独立合并并保持日志位置可追踪。
int RGWBucketShardIncrementalSyncCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    do {
      // 页首失租先排空和刷新，写错优先于取消错误。
      if (lease_cr && !lease_cr->is_locked()) {
        tn->log(1, "no lease or lease is lost, abort");
        drain_all();
        yield call(marker_tracker.flush());
        if (retcode < 0) {
          tn->log(0, SSTR("ERROR: incremental sync marker_tracker.flush() returned retcode=" << retcode));
          return set_cr_error(retcode);
        }
        return set_cr_error(-ECANCELED);
      }
      tn->log(20, SSTR("listing bilog for incremental sync; position=" << sync_info.inc_marker.position));
      set_status() << "listing bilog; position=" << sync_info.inc_marker.position;
      // 从当前分片的内存位置请求指定代，避免跨代混用编号。
      yield call(new RGWListBucketIndexLogCR(sc, bs, sync_info.inc_marker.position, generation, &extended_result));
      // 除缺失外的读取错误都停止回放，回收任务并安排进度刷新。
      if (retcode < 0 && retcode != -ENOENT) {
        /* wait for all operations to complete */
        drain_all();
        yield spawn(marker_tracker.flush(), true);
        return set_cr_error(retcode);
      }
      // 移出条目时保留响应中的后继代信息供页尾交接。
      list_result = std::move(extended_result.entries);
      truncated = extended_result.truncated;
      // 有后继描述时同时读取新代号和分片数。
      if (extended_result.next_log) {
        next_gen = extended_result.next_log->generation;
        next_num_shards = extended_result.next_log->num_shards;
      }

      // 清除上一页的合并结果，第一轮只选候选操作。
      squash_map.clear();
      entries_iter = list_result.begin();
      entries_end = list_result.end();
      for (; entries_iter != entries_end; ++entries_iter) {
        auto e = *entries_iter;
        // 停止指令自身留给第二轮结算，后续日志不再纳入本次扫描。
        if (e.op == RGWModifyOp::CLS_RGW_OP_SYNCSTOP) {
          ldpp_dout(dpp, 20) << "syncstop at: " << e.timestamp << ". marker: " << e.id << dendl;
          syncstopped = true;
          entries_end = std::next(entries_iter); // stop after this entry
          break;
        }
        // 重新同步指令不参加对象操作合并。
        if (e.op == RGWModifyOp::CLS_RGW_OP_RESYNC) {
          ldpp_dout(dpp, 20) << "syncstart at: " << e.timestamp << ". marker: " << e.id << dendl;
          continue;
        }
        // 取消和未完成的记录不能淘汰有效操作。
        if (e.op == CLS_RGW_OP_CANCEL) {
          continue;
        }
        if (e.state != CLS_RGW_STATE_COMPLETE) {
          continue;
        }
        // 已经过当前区和目标桶的操作不参与候选选择。
        if (e.zones_trace.exists(zone_id.id, target_location_key)) {
          continue;
        }
        // 同名不同版本分别合并，不能只按对象名覆盖。
        auto& squash_entry = squash_map[make_pair(e.object, e.instance)];
        // don't squash over olh entries - we need to apply their olh_epoch
        // 已选中带逻辑头纪元的操作时，普通操作不能替换它。
        if (has_olh_epoch(squash_entry.second) && !has_olh_epoch(e.op)) {
          continue;
        }
        // 其余候选按时间取新值，同时间允许后项更新操作类型。
        if (squash_entry.first <= e.timestamp) {
          squash_entry = make_pair<>(e.timestamp, e.op);
        }
      }

      // 第二轮按原日志顺序推进，每个被省略的位置也要记账。
      entries_iter = list_result.begin();
      for (; entries_iter != entries_end; ++entries_iter) {
        // 在等待或派发后可能失租，排空并刷新完成前缀后退出。
        if (lease_cr && !lease_cr->is_locked()) {
          tn->log(1, "no lease or lease is lost, abort");
          drain_all();
	  yield call(marker_tracker.flush());
          if (retcode < 0) {
            tn->log(0, SSTR("ERROR: incremental sync marker_tracker.flush() returned retcode=" << retcode));
            return set_cr_error(retcode);
          }
          return set_cr_error(-ECANCELED);
        }
        entry = &(*entries_iter);
        {
          // 兼容带分片号前缀的编号，仅保留分隔符之后的日志位置。
          ssize_t p = entry->id.find('#'); /* entries might have explicit shard info in them, e.g., 6#00000000004.94.3 */
          if (p < 0) {
            cur_id = entry->id;
          } else {
            cur_id = entry->id.substr(p + 1);
          }
        }
        // 此处更新下一页的读取起点，尚未确认当前对象写入。
        sync_info.inc_marker.position = cur_id;

        // 控制记录没有对象副作用，只登记可推进的日志位置。
        if (entry->op == RGWModifyOp::CLS_RGW_OP_SYNCSTOP || entry->op == RGWModifyOp::CLS_RGW_OP_RESYNC) {
          ldpp_dout(dpp, 20) << "detected syncstop or resync on " << entries_iter->timestamp << ", skipping entry" << dendl;
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }

        // 无法从索引键还原对象时跳过该位置。
        if (!key.set(rgw_obj_index_key{entry->object, entry->instance})) {
          set_status() << "parse_raw_oid() on " << entry->object << " returned false, skipping entry";
          tn->log(20, SSTR("parse_raw_oid() on " << entry->object << " returned false, skipping entry"));
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }

        tn->log(20, SSTR("parsed entry: id=" << cur_id << " iter->object=" << entry->object << " iter->instance=" << entry->instance << " name=" << key.name << " instance=" << key.instance << " ns=" << key.ns));

        // 内部命名空间对象不走普通用户对象复制。
        if (!key.ns.empty()) {
          set_status() << "skipping entry in namespace: " << entry->object;
          tn->log(20, SSTR("skipping entry in namespace: " << entry->object));
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }

        // 前缀不匹配也要登记跳过位置，避免阻塞后续游标。
        if (!check_key_handled(key)) {
          set_status() << "skipping entry due to policy rules: " << entry->object;
          tn->log(20, SSTR("skipping entry due to policy rules: " << entry->object));
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }

        set_status() << "got entry.id=" << cur_id << " key=" << key << " op=" << (int)entry->op;
        // 已取消的源操作不应在目标执行。
        if (entry->op == CLS_RGW_OP_CANCEL) {
          set_status() << "canceled operation, skipping";
          tn->log(20, SSTR("skipping object: "
              << bucket_shard_str{bs} << "/" << key << ": canceled operation"));
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }
        // 未完成记录只放行位置，不派发对象请求。
        if (entry->state != CLS_RGW_STATE_COMPLETE) {
          set_status() << "non-complete operation, skipping";
          tn->log(20, SSTR("skipping object: "
              << bucket_shard_str{bs} << "/" << key << ": non-complete operation"));
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }
        // 轨迹同时包含本区和目标桶说明该变更已经经过此处。
        if (entry->zones_trace.exists(zone_id.id, target_location_key)) {
          set_status() << "redundant operation, skipping";
          tn->log(20, SSTR("skipping object: "
              <<bucket_shard_str{bs} <<"/"<<key<<": redundant operation"));
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }
        // 时间或类型与页内候选不同的记录由选中操作覆盖。
        if (make_pair<>(entry->timestamp, entry->op) != squash_map[make_pair(entry->object, entry->instance)]) {
          set_status() << "squashed operation, skipping";
          tn->log(20, SSTR("skipping object: "
              << bucket_shard_str{bs} << "/" << key << ": squashed operation"));
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }
        tn->set_flag(RGW_SNS_FLAG_ACTIVE);
        tn->log(20, SSTR("syncing object: "
            << bucket_shard_str{bs} << "/" << key));
        updated_status = false;
        // 同一版本或同名逻辑头有冲突时等待子任务释放占用。
        while (!marker_tracker.can_do_op(key, has_olh_epoch(entry->op))) {
          if (!updated_status) {
            set_status() << "can't do op, conflicting inflight operation";
            updated_status = true;
          }
          tn->log(5, SSTR("can't do op on key=" << key << " need to wait for conflicting operation to complete"));
          // 任一子任务都能唤醒等待，收集后仍要复查目标键。
          yield wait_for_child();
          bool again = true;
          // 收集当前所有可取的完成结果并保留负值。
          while (again) {
            again = collect(&ret, nullptr);
            if (ret < 0) {
              tn->log(0, SSTR("ERROR: a child operation returned error (ret=" << ret << ")"));
              sync_status = ret;
              /* we have reported this error */
            }
          }
          // 观察到错误后不再继续等待冲突消失。
          if (sync_status != 0)
            break;
        }
        // 退出本页派发，由统一收尾等待剩余对象任务。
        if (sync_status != 0) {
          /* get error, stop */
          break;
        }
        // 登记冲突时由已有任务重查，本位置只更新可跳过上界。
        if (!marker_tracker.index_key_to_marker(key, cur_id, has_olh_epoch(entry->op))) {
          set_status() << "can't do op, sync already in progress for object";
          tn->log(20, SSTR("skipping sync of entry: " << cur_id << ":" << key << " sync already in progress for object"));
          marker_tracker.try_update_high_marker(cur_id, 0, entry->timestamp);
          continue;
        }
        // yield {
          set_status() << "start object sync";
          // 按日志编号再做一次在途检查，防止重复提交同一位置。
          if (!marker_tracker.start(cur_id, 0, entry->timestamp)) {
            tn->log(0, SSTR("ERROR: cannot start syncing " << cur_id << ". Duplicate entry?"));
          } else {
            std::optional<uint64_t> versioned_epoch;
            // 从源日志恢复删除标记所有者。
            rgw_bucket_entry_owner owner(entry->owner, entry->owner_display_name);
            // 仅在版本池字段为负时把纪元作为可选版本参数传递。
            if (entry->ver.pool < 0) {
              versioned_epoch = entry->ver.epoch;
            }
            tn->log(20, SSTR("entry->timestamp=" << entry->timestamp));
            using SyncCR = RGWBucketSyncSingleEntryCR<string, rgw_obj_key>;
            // 将版本标志、时间、操作、日志位置和原有轨迹交给对象任务。
            spawn(new SyncCR(sc, sync_pipe, key,
                             entry->is_versioned(), entry->is_null_verid(), versioned_epoch,
                             entry->timestamp, owner, entry->op, entry->state,
                             cur_id, &marker_tracker, entry->zones_trace, tn),
                  false);
          }
        // }
	  // 依据当前并发窗口回收任务，错误保存在分片结果中。
	  drain_with_cb(sc->lcc.adj_concurrency(cct->_conf->rgw_bucket_sync_spawn_window),
                      [&](uint64_t stack_id, int ret) {
                if (ret < 0) {
                  tn->log(10, "a sync operation returned error");
                  sync_status = ret;
                }
                return 0;
              });
      }

    // 非空页在无错且未停止时继续读取，循环条件并不依赖截断位。
    } while (!list_result.empty() && sync_status == 0 && !syncstopped);

    // 页循环结束仍须收齐最后一批对象任务的结果。
    drain_all_cb([&](uint64_t stack_id, int ret) {
      if (ret < 0) {
        tn->log(10, "a sync operation returned error");
        sync_status = ret;
      }
      return 0;
    });
    tn->unset_flag(RGW_SNS_FLAG_ACTIVE);

    // 停止指令优先返回成功，跳过常规刷新、对象错误检查和换代。
    if (syncstopped) {
      // transition to StateStopped in RGWSyncBucketShardCR. if sync is
      // still disabled, we'll delete the sync status object. otherwise we'll
      // restart full sync to catch any changes that happened while sync was
      // disabled
      // 把停止状态交给桶控制器复查源端是否已重新启用。
      sync_info.state = rgw_bucket_shard_sync_info::StateStopped;
      return set_cr_done();
    }

    // 正常退出先刷新可提交前缀，写错直接返回。
    yield call(marker_tracker.flush());
    if (retcode < 0) {
      tn->log(0, SSTR("ERROR: incremental sync marker_tracker.flush() returned retcode=" << retcode));
      return set_cr_error(retcode);
    }
    // 即使前缀刷新成功，仍需上报未完成对象的错误。
    if (sync_status < 0) {
      tn->log(10, SSTR("backing out with sync_status=" << sync_status));
      return set_cr_error(sync_status);
    }

    // 本代已无截断且明确存在后继时才报告本分片完成。
    if (!truncated && extended_result.next_log) {
      // 汇报成功即可清理本分片，整桶已换代时汇报协程也会直接返回成功。
      yield call(new RGWBucketShardIsDoneCR(sc, bucket_status_obj, bs.shard_id, *extended_result.next_log, generation));
      // 汇报失败保留旧分片对象，便于后续重读。
      if (retcode < 0) {
        ldout(cct, 20) << "failed to update bucket sync status: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      yield {
        // delete the shard status object
        rgw_rados_ref status_obj;
        // 用跟踪器持有的对象标识取得旧代分片的存储引用。
        retcode = rgw_get_rados_ref(dpp,
				    sync_env->driver->getRados()->get_rados_handle(),
				    marker_tracker.get_obj(),
				    &status_obj);
        // 无法定位旧对象时直接返回，整桶汇报此前已经完成。
        if (retcode < 0) {
          return set_cr_error(retcode);
        }
        // 将旧代对象引用移交删除协程，同一 yield 块内的判断还拿不到删除结果。
        call(new RGWRadosRemoveOidCR(sync_env->driver, std::move(status_obj)));
        if (retcode < 0) {
          ldpp_dout(dpp, 20) << "failed to remove shard status object: " << cpp_strerror(retcode) << dendl;
          return set_cr_error(retcode);
        }
      }
    }

    return set_cr_done();
  }
  return 0;
}

// 从已知源端或目标端查找可执行的复制管道，并补齐两端桶信息。
class RGWGetBucketPeersCR : public RGWCoroutine {
  // 同步环境提供策略服务、桶元数据和异步执行器。
  RGWDataSyncEnv *sync_env;

  // 三个可选条件分别限制本地目标桶、源区和源桶。
  std::optional<rgw_bucket> target_bucket;
  std::optional<rgw_zone_id> source_zone;
  std::optional<rgw_bucket> source_bucket;

  // 输出集合由调用者持有，按桶暂存缺失信息以合并重复查询。
  rgw_sync_pipe_info_set *pipes;
  map<rgw_bucket, all_bucket_info> buckets_info;
  // 元数据迭代器和两端候选信息需要跨异步查询保留。
  map<rgw_bucket, all_bucket_info>::iterator siiter;
  std::optional<all_bucket_info> target_bucket_info;
  std::optional<all_bucket_info> source_bucket_info;

  // 遍历已发现管道时收集缺失端点。
  rgw_sync_pipe_info_set::iterator siter;

  // 源策略与目标策略分别持有，合并前不能相互覆盖。
  std::shared_ptr<rgw_bucket_get_sync_policy_result> source_policy;
  std::shared_ptr<rgw_bucket_get_sync_policy_result> target_policy;

  RGWSyncTraceNodeRef tn;

  // 区域映射的迭代区间限定本次筛选范围。
  using pipe_const_iter = map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set>::const_iterator;

  // 将可选区域转换为半开区间，统一后续枚举逻辑。
  static pair<pipe_const_iter, pipe_const_iter> get_pipe_iters(const map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set>& m, std::optional<rgw_zone_id> zone) {
    // 未指定区域时遍历所有区域。
    if (!zone) {
      return { m.begin(), m.end() };
    }

    // 指定区域不存在时返回空区间，命中时只保留这一项。
    auto b = m.find(*zone);
    if (b == m.end()) {
      return { b, b };
    }
    return { b, std::next(b) };
  }

  // 从目标策略的入站管道中选出符合源条件的具体端点。
  void filter_sources(std::optional<rgw_zone_id> source_zone,
                      std::optional<rgw_bucket> source_bucket,
                      const map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set>& all_sources,
                      rgw_sync_pipe_info_set *result) {
    ldpp_dout(sync_env->dpp, 20) << __func__ << ": source_zone=" << source_zone.value_or(rgw_zone_id("*")).id
                                << " source_bucket=" << source_bucket.value_or(rgw_bucket())
                                << " all_sources.size()=" << all_sources.size() << dendl;
    // 先缩小区域范围，再遍历区域中的每条规则。
    auto iters = get_pipe_iters(all_sources, source_zone);
    for (auto i = iters.first; i != iters.second; ++i) {
      for (auto& handler : i->second) {
        // 略过尚未具体化的管道，避免解引用缺失的源桶。
        if (!handler.specific()) {
          ldpp_dout(sync_env->dpp, 20) << __func__ << ": pipe_handler=" << handler << ": skipping" << dendl;
          continue;
        }
        // 指定源桶时还须匹配桶标识。
        if (source_bucket &&
            !source_bucket->match(*handler.source.bucket)) {
          continue;
        }
        ldpp_dout(sync_env->dpp, 20) << __func__ << ": pipe_handler=" << handler << ": adding" << dendl;
        // 将已取得的桶信息附到结果中，由集合按端点去重。
        result->insert(handler, source_bucket_info, target_bucket_info);
      }
    }
  }

  // 从源策略的出站管道筛选本地目标。
  void filter_targets(std::optional<rgw_zone_id> target_zone,
                      std::optional<rgw_bucket> target_bucket,
                      const map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set>& all_targets,
                      rgw_sync_pipe_info_set *result) {
    ldpp_dout(sync_env->dpp, 20) << __func__ << ": target_zone=" << source_zone.value_or(rgw_zone_id("*")).id
                                << " target_bucket=" << source_bucket.value_or(rgw_bucket())
                                << " all_targets.size()=" << all_targets.size() << dendl;
    // 遍历目标区域内的所有候选处理器。
    auto iters = get_pipe_iters(all_targets, target_zone);
    for (auto i = iters.first; i != iters.second; ++i) {
      for (auto& handler : i->second) {
        // 两边都给出目标桶且不匹配时才排除。
        if (target_bucket &&
            handler.dest.bucket &&
            !target_bucket->match(*handler.dest.bucket)) {
          ldpp_dout(sync_env->dpp, 20) << __func__ << ": pipe_handler=" << handler << ": skipping" << dendl;
          continue;
        }
        ldpp_dout(sync_env->dpp, 20) << __func__ << ": pipe_handler=" << handler << ": adding" << dendl;
        // 保留匹配处理器，后续对象复制仍需使用其规则。
        result->insert(handler, source_bucket_info, target_bucket_info);
      }
    }
  }

  // 由目标策略反查来源，并登记待补的两端信息。
  void update_from_target_bucket_policy();
  // 由源策略补入本地目标及缺失端点。
  void update_from_source_bucket_policy();

  // 异步查询哪些目标桶曾声明与给定源桶有关联。
  struct GetHintTargets : public RGWGenericAsyncCR::Action {
    // 保存查询环境、源桶副本和去重后的目标提示。
    RGWDataSyncEnv *sync_env;
    rgw_bucket source_bucket;
    std::set<rgw_bucket> targets;
    
    // 复制源桶标识，避免异步执行依赖调用方临时参数。
    GetHintTargets(RGWDataSyncEnv *_sync_env,
                   const rgw_bucket& _source_bucket) : sync_env(_sync_env),
                                                       source_bucket(_source_bucket) {}
    // 只请求目标方向提示，真正能否复制还要核对目标策略。
    int operate() override {
      int r = sync_env->svc->bucket_sync->get_bucket_sync_hints(sync_env->dpp, 
                                                                source_bucket,
                                                                nullptr,
                                                                &targets,
                                                                null_yield);
      // 提示查询失败时向外层传递错误，不能当作没有目标。
      if (r < 0) {
        ldpp_dout(sync_env->dpp, 0) << "ERROR: " << __func__ << "(): failed to fetch bucket sync hints for bucket=" << source_bucket << dendl;
        return r;
      }

      return 0;
    }
  };

  // 持有动作对象和迭代器，使逐项查询期间提示集合仍有效。
  std::shared_ptr<GetHintTargets> get_hint_targets_action;
  std::set<rgw_bucket>::iterator hiter;

public:
  // 固定查询条件，借用调用方的管道输出集合。
  RGWGetBucketPeersCR(RGWDataSyncEnv *_sync_env,
                      std::optional<rgw_bucket> _target_bucket,
                      std::optional<rgw_zone_id> _source_zone,
                      std::optional<rgw_bucket> _source_bucket,
                      rgw_sync_pipe_info_set *_pipes,
                      const RGWSyncTraceNodeRef& _tn_parent)
    : RGWCoroutine(_sync_env->cct),
      sync_env(_sync_env),
      target_bucket(_target_bucket),
      source_zone(_source_zone),
      source_bucket(_source_bucket),
      pipes(_pipes),
      tn(sync_env->sync_tracer->add_node(_tn_parent, "get_bucket_peers",
                                         SSTR( "target=" << target_bucket.value_or(rgw_bucket())
                                               << ":source=" << target_bucket.value_or(rgw_bucket())
                                               << ":source_zone=" << source_zone.value_or(rgw_zone_id("*")).id))) {
      }

  // 汇合显式端点和提示发现的策略，再统一补全桶信息。
  int operate(const DoutPrefixProvider *dpp) override;
};

std::ostream& operator<<(std::ostream& out, std::optional<rgw_bucket_shard>& bs) {
  if (!bs) {
    out << "*";
  } else {
    out << *bs;
  }
  return out;
}

// 创建管道同步任务，默认允许争取整桶租约。
static RGWCoroutine* sync_bucket_shard_cr(RGWDataSyncCtx* sc,
                                          boost::intrusive_ptr<const RGWContinuousLeaseCR> lease,
                                          const rgw_bucket_sync_pair_info& sync_pair,
                                          std::optional<uint64_t> gen,
                                          const RGWSyncTraceNodeRef& tn,
                                          ceph::real_time* progress,
					  ceph::coarse_mono_time& last_future_generation_recovery,
                                          bool no_lease = false);

// 为源分片绑定数据日志租约、目标进度槽和共享代状态。
RGWRunBucketSourcesSyncCR::RGWRunBucketSourcesSyncCR(RGWDataSyncCtx *_sc,
                                                     boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
                                                     const rgw_bucket_shard& source_bs,
                                                     const RGWSyncTraceNodeRef& _tn_parent,
						     std::optional<uint64_t> gen,
                                                     ceph::real_time* progress,
						     rgw::bucket_sync::GenHandle gen_state)
  : RGWCoroutine(_sc->env->cct), sc(_sc), sync_env(_sc->env),
    lease_cr(std::move(lease_cr)),
    tn(sync_env->sync_tracer->add_node(
	 _tn_parent, "bucket_sync_sources",
	 SSTR( "source=" << source_bs << ":source_zone=" << sc->source_zone))),
    progress(progress),
    gen(gen),
    gen_state(std::move(gen_state))
{
  // 先固定源端，目标端在遍历管道时逐个填入。
  sync_pair.source_bs = source_bs;
}

// 从源端发现所有匹配目标，按最慢管道的进度反馈追赶结果。
int RGWRunBucketSourcesSyncCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 不限定目标桶，让策略同时发现不同桶名的复制关系。
    yield call(new RGWGetBucketPeersCR(sync_env, std::nullopt, sc->source_zone,
                                       sync_pair.source_bs.bucket, &pipes, tn));
    // 缺失允许进入空集合处理，其他查询错误直接上报。
    if (retcode < 0 && retcode != -ENOENT) {
      tn->log(0, SSTR("ERROR: failed to read sync status for bucket. error: " << retcode));
      return set_cr_error(retcode);
    }

    ldpp_dout(dpp, 20) << __func__ << "(): requested source_bs=" << sync_pair.source_bs << dendl;

    // 没有可执行管道就完成，也避免对空数组求最小值。
    if (pipes.empty()) {
      ldpp_dout(dpp, 20) << __func__ << "(): no relevant sync pipes found" << dendl;
      return set_cr_done();
    }

    // 一次分配全部进度槽，保证子任务持有的地址不会因扩容失效。
    shard_progress.resize(pipes.size());
    cur_shard_progress = shard_progress.begin();

    // 管道与进度迭代器同步推进，每条管道独占一个输出槽。
    for (siter = pipes.begin(); siter != pipes.end(); ++siter, ++cur_shard_progress) {
      ldpp_dout(dpp, 20) << __func__ << "(): sync pipe=" << *siter << dendl;

      // 为当前目标设置桶标识和具体规则处理器。
      sync_pair.dest_bucket = siter->target.get_bucket();
      sync_pair.handler = siter->handler;

      ldpp_dout(dpp, 20) << __func__ << "(): sync_pair=" << sync_pair << dendl;

      // 按动态窗口派发，共享本桶同代的未来代恢复时间。
      yield_spawn_window(sync_bucket_shard_cr(sc, lease_cr, sync_pair,
                                              gen, tn, &*cur_shard_progress,
                                              gen_state->last_future_generation_recovery, false),
                         sc->lcc.adj_concurrency(cct->_conf->rgw_bucket_sync_spawn_window),
                         [&](uint64_t stack_id, int ret) {
                           if (ret < 0) {
                             tn->log(10, SSTR("ERROR: a sync operation returned error: " << ret));
                           }
                           // 负值让窗口收回在途任务并退出，失败时不发布汇总时间。
                           return ret;
                         });
    }
    // 收齐最后一批任务，确保没有管道还在修改进度。
    drain_all_cb([&](uint64_t stack_id, int ret) {
                   if (ret < 0) {
                     tn->log(10, SSTR("a sync operation returned error: " << ret));
                   }
                   return ret;
                 });
    // 只有所有目标都追到的位置才可作为源分片的进度。
    if (progress) {
      *progress = *std::min_element(shard_progress.begin(), shard_progress.end());
    }
    return set_cr_done();
  }

  return 0;
}

// 优先读取本地桶实例，元数据尚未到达时按需补同步。
class RGWSyncGetBucketInfoCR : public RGWCoroutine {
  // 保存环境和桶标识，信息与属性输出可由调用者选择。
  RGWDataSyncEnv *sync_env;
  rgw_bucket bucket;
  RGWBucketInfo *pbucket_info;
  map<string, bufferlist> *pattrs;
  // 临时元数据同步环境必须覆盖补同步协程的整个执行期。
  RGWMetaSyncEnv meta_sync_env;

  RGWSyncTraceNodeRef tn;

public:
  // 复制待查桶，保留输出指针供首次读取和补读复用。
  RGWSyncGetBucketInfoCR(RGWDataSyncEnv *_sync_env,
                         const rgw_bucket& _bucket,
                         RGWBucketInfo *_pbucket_info,
                         map<string, bufferlist> *_pattrs,
                         const RGWSyncTraceNodeRef& _tn_parent)
    : RGWCoroutine(_sync_env->cct),
      sync_env(_sync_env),
      bucket(_bucket),
      pbucket_info(_pbucket_info),
      pattrs(_pattrs),
      tn(sync_env->sync_tracer->add_node(_tn_parent, "get_bucket_info",
                                         SSTR(bucket))) {
  }

  // 查询结果以最后一次本地读取为准。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 在数据变更早于桶元数据到达时补齐依赖。
int RGWSyncGetBucketInfoCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 先从本地实例对象读取桶布局和属性。
    yield call(new RGWGetBucketInstanceInfoCR(sync_env->async_rados, sync_env->driver, bucket, pbucket_info, pattrs, dpp));
    // 只有本地缺失才触发元数据同步，其他读错直接返回。
    if (retcode == -ENOENT) {
      /* bucket instance info has not been synced in yet, fetch it now */
      yield {
        tn->log(10, SSTR("no local info for bucket:" << ": fetching metadata"));
        // 用桶实例元数据段名和完整实例键确定单条同步目标。
        string raw_key = string("bucket.instance:") + bucket.get_key();

        // 元数据读取走主区连接，可能与当前数据源区不同。
        meta_sync_env.init(dpp, cct, sync_env->driver, sync_env->svc->zone->get_master_conn(), sync_env->async_rados,
                           sync_env->http_manager, sync_env->error_logger, sync_env->sync_tracer);

        // 以完成状态补同步单项，不携带元数据日志游标或跟踪器。
        call(new RGWMetaSyncSingleEntryCR(&meta_sync_env, raw_key,
                                          string() /* no marker */,
                                          MDLOG_STATUS_COMPLETE,
                                          NULL /* no marker tracker */,
                                          tn));
      }
      // 补同步失败就不再尝试使用本地信息。
      if (retcode < 0) {
        tn->log(0, SSTR("ERROR: failed to fetch bucket instance info for " << bucket_str{bucket}));
        return set_cr_error(retcode);
      }

      // 写入后再次从本地读取，填充本次请求的输出。
      yield call(new RGWGetBucketInstanceInfoCR(sync_env->async_rados, sync_env->driver, bucket, pbucket_info, pattrs, dpp));
    }
    // 初读或补读最终失败都向调用者返回。
    if (retcode < 0) {
      tn->log(0, SSTR("ERROR: failed to retrieve bucket info for bucket=" << bucket_str{bucket}));
      return set_cr_error(retcode);
    }

    return set_cr_done();
  }

  return 0;
}

// 从目标桶的入站策略补充候选源。
void RGWGetBucketPeersCR::update_from_target_bucket_policy()
{
  // 缺少策略处理器或输出容器时无需筛选。
  if (!target_policy ||
      !target_policy->policy_handler ||
      !pipes) {
    return;
  }

  auto handler = target_policy->policy_handler.get();

  // 用调用方指定的源区和源桶限制入站管道。
  filter_sources(source_zone,
                 source_bucket,
                 handler->get_sources(),
                 pipes);

  // 逐端检查元数据是否齐全，按桶键去重待查项。
  for (siter = pipes->begin(); siter != pipes->end(); ++siter) {
    if (!siter->source.has_bucket_info()) {
      buckets_info.emplace(siter->source.get_bucket(), all_bucket_info());
    }
    // 目标端也可能只有标识，需要独立补查。
    if (!siter->target.has_bucket_info()) {
      buckets_info.emplace(siter->target.get_bucket(), all_bucket_info());
    }
  }
}

// 从源端策略补充到本地区域的出站关系。
void RGWGetBucketPeersCR::update_from_source_bucket_policy()
{
  // 没有源策略结果或输出集合时保留现有管道。
  if (!source_policy ||
      !source_policy->policy_handler ||
      !pipes) {
    return;
  }

  auto handler = source_policy->policy_handler.get();

  // 只接受指向当前区域且符合目标桶条件的关系。
  filter_targets(sync_env->svc->zone->get_zone().id,
                 target_bucket,
                 handler->get_targets(),
                 pipes);

  // 合并后再检查两端，已取得元数据的桶无需重复读取。
  for (siter = pipes->begin(); siter != pipes->end(); ++siter) {
    if (!siter->source.has_bucket_info()) {
      buckets_info.emplace(siter->source.get_bucket(), all_bucket_info());
    }
    // 目标桶未解析时同样加入按桶去重的查询表。
    if (!siter->target.has_bucket_info()) {
      buckets_info.emplace(siter->target.get_bucket(), all_bucket_info());
    }
  }
}


// 包装策略读取，在桶实例缺失时尝试补同步元数据。
class RGWSyncGetBucketSyncPolicyHandlerCR : public RGWCoroutine {
  // 保存桶和可选区域组成的查询参数。
  RGWDataSyncEnv *sync_env;
  rgw_bucket bucket;
  rgw_bucket_get_sync_policy_params get_policy_params;

  // 调用者和异步读取任务共享策略结果。
  std::shared_ptr<rgw_bucket_get_sync_policy_result> policy;

  RGWSyncTraceNodeRef tn;

  // 循环计数跨越策略读取与桶信息补查。
  int i;

public:
  // 在构造时固定策略所属区域和桶。
  RGWSyncGetBucketSyncPolicyHandlerCR(RGWDataSyncEnv *_sync_env,
                         std::optional<rgw_zone_id> zone,
                         const rgw_bucket& _bucket,
                         std::shared_ptr<rgw_bucket_get_sync_policy_result>& _policy,
                         const RGWSyncTraceNodeRef& _tn_parent)
    : RGWCoroutine(_sync_env->cct),
      sync_env(_sync_env),
      bucket(_bucket),
      policy(_policy),
      tn(sync_env->sync_tracer->add_node(_tn_parent, "get_sync_policy_handler",
                                         SSTR(bucket))) {
    get_policy_params.zone = zone;
    get_policy_params.bucket = bucket;
  }

  // 对同一端点至多执行两次策略查询。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      for (i = 0; i < 2; ++i) {
        // 将查询交给异步存储处理器，结果写入共享对象。
        yield call(new RGWBucketGetSyncPolicyHandlerCR(sync_env->async_rados,
                                                       sync_env->driver,
                                                       get_policy_params,
                                                       policy,
                                                       dpp));
        // 仅缺失错误允许补查，其余失败立即返回。
        if (retcode < 0 &&
            retcode != -ENOENT) {
          return set_cr_error(retcode);
        }

        // 已取得策略时不再读取桶元数据。
        if (retcode == 0) {
          return set_cr_done();
        }

        /* bucket instance was not found,
         * try to get bucket instance info, can trigger
         * metadata sync of bucket instance
         */
        // 传空输出只为触发缺失实例的同步，下一轮再读取策略。
        yield call(new RGWSyncGetBucketInfoCR(sync_env, 
                                              bucket, 
                                              nullptr,
                                              nullptr,
                                              tn));
        // 补查失败保留原错误，停止本轮策略发现。
        if (retcode < 0) {
          return set_cr_error(retcode);
        }
      }
    }

    return 0;
  }
};


// 结合目标入站、源出站及目标提示发现可用管道。
int RGWGetBucketPeersCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 清空调用方旧结果，避免沿用已撤销的复制关系。
    if (pipes) {
      pipes->clear();
    }
    // 有明确目标桶时先按本地区域读取其策略。
    if (target_bucket) {
      target_policy = make_shared<rgw_bucket_get_sync_policy_result>();
      yield call(new RGWSyncGetBucketSyncPolicyHandlerCR(sync_env,
                                                         nullopt,
                                                         *target_bucket,
                                                         target_policy,
                                                         tn));
      // 允许目标策略缺失，其他错误不能当作没有入站关系。
      if (retcode < 0 &&
          retcode != -ENOENT) {
        return set_cr_error(retcode);
      }

      // 将已解析的入站关系并入结果。
      update_from_target_bucket_policy();
    }

    // 只有源区和源桶均明确时才读取源端策略。
    if (source_bucket && source_zone) {
      source_policy = make_shared<rgw_bucket_get_sync_policy_result>();
      yield call(new RGWSyncGetBucketSyncPolicyHandlerCR(sync_env,
                                                         source_zone,
                                                         *source_bucket,
                                                         source_policy,
                                                         tn));
      // 源策略缺失时仍可从目标提示继续发现关系。
      if (retcode < 0 &&
          retcode != -ENOENT) {
        return set_cr_error(retcode);
      }

      // 若处理器已带桶信息和属性，就复用完整快照。
      if (source_policy->policy_handler) {
        auto& opt_bucket_info = source_policy->policy_handler->get_bucket_info();
        auto& opt_attrs = source_policy->policy_handler->get_bucket_attrs();
        // 缺少任一部分时不把候选源标为完整。
        if (opt_bucket_info && opt_attrs) {
          source_bucket_info.emplace();
          source_bucket_info->bucket_info = *opt_bucket_info;
          source_bucket_info->attrs = *opt_attrs;
        }
      }

      // 未指定目标时才需要通过提示枚举候选桶。
      if (!target_bucket) {
        get_hint_targets_action = make_shared<GetHintTargets>(sync_env, *source_bucket);

        // 将提示查询交给异步处理器并等待结果。
        yield call(new RGWGenericAsyncCR(cct, sync_env->async_rados,
                                         get_hint_targets_action));
        // 查询失败时无法判断是否遗漏目标，直接上报。
        if (retcode < 0) {
          return set_cr_error(retcode);
        }

        /* hints might have incomplete bucket ids,
         * in which case we need to figure out the current
         * bucket_id
         */
        // 每个提示还需查询本地策略，不能直接当作授权。
        for (hiter = get_hint_targets_action->targets.begin();
             hiter != get_hint_targets_action->targets.end();
             ++hiter) {
          ldpp_dout(dpp, 20) << "Got sync hint for bucket=" << *source_bucket << ": " << hiter->get_key() << dendl;

          // 为每个候选重新分配结果，避免复用上一个桶的规则。
          target_policy = make_shared<rgw_bucket_get_sync_policy_result>();
          yield call(new RGWSyncGetBucketSyncPolicyHandlerCR(sync_env,
                                                             nullopt,
                                                             *hiter,
                                                             target_policy,
                                                             tn));
          // 候选消失可以跳过，其他错误停止枚举。
          if (retcode < 0 &&
              retcode != -ENOENT) {
            return set_cr_error(retcode);
          }
          // 用目标策略重新核实来源，合并有效管道。
          update_from_target_bucket_policy();
        }
      }
    }

    // 最后加入源端主动声明的本地目标。
    update_from_source_bucket_policy();

    // 按桶遍历去重后的缺失信息，已有名称的槽不再补读。
    for (siiter = buckets_info.begin(); siiter != buckets_info.end(); ++siiter) {
      if (siiter->second.bucket_info.bucket.name.empty()) {
        // 补查信息和属性，此循环没有按单次返回码提前退出。
        yield call(new RGWSyncGetBucketInfoCR(sync_env, siiter->first,
                                              &siiter->second.bucket_info,
                                              &siiter->second.attrs,
                                              tn));
      }
    }

    if (pipes) {
      // 重建管道集合，把查到的桶信息填入缺失端点。
      pipes->update_empty_bucket_info(buckets_info);
    }

    return set_cr_done();
  }

  return 0;
}

// 负责一条管道在一个索引代内的分片回放和停止信号交接。
class RGWSyncBucketShardCR : public RGWCoroutine {
  // 源区环境提供状态读写服务，只读续租引用由外层传入。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *sync_env;
  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr;
  // 保存端点副本，实际对象操作借用已填好属性的管道。
  rgw_bucket_sync_pair_info sync_pair;
  rgw_bucket_sync_pipe& sync_pipe;
  // 停止标志回传整桶控制器，进度指针接收稳定时间。
  bool& bucket_stopped;
  uint64_t generation;
  ceph::real_time* progress;

  // 分片对象承载游标，整桶对象承载各分片的换代完成位。
  const std::string shard_status_oid;
  const rgw_raw_obj bucket_status_obj;
  // 分片状态与版本在同一次读取中恢复。
  rgw_bucket_shard_sync_info sync_status;
  RGWObjVersionTracker objv_tracker;

  RGWSyncTraceNodeRef tn;

public:
  // 用管道和代号构造分片对象名，整桶对象跨代共用。
  RGWSyncBucketShardCR(RGWDataSyncCtx *_sc,
                       boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
                       const rgw_bucket_sync_pair_info& _sync_pair,
                       rgw_bucket_sync_pipe& sync_pipe,
                       bool& bucket_stopped,
                       uint64_t generation,
                       const RGWSyncTraceNodeRef& tn,
                       ceph::real_time* progress)
    : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
      lease_cr(std::move(lease_cr)), sync_pair(_sync_pair),
      sync_pipe(sync_pipe), bucket_stopped(bucket_stopped), generation(generation), progress(progress),
      shard_status_oid(RGWBucketPipeSyncStatusManager::inc_status_oid(sc->source_zone, sync_pair, generation)),
      bucket_status_obj(sc->env->svc->zone->get_zone_params().log_pool,
                 RGWBucketPipeSyncStatusManager::full_status_oid(sc->source_zone,
                                                                 sync_pair.source_bs.bucket,
                                                                 sync_pair.dest_bucket)),
      tn(tn) {
  }

  // 回放前读取持久位置，结束后向外传递源端停止指令。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 在整桶已选择增量路径后恢复本分片进度。
int RGWSyncBucketShardCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 清除旧版本，按指定代读取分片属性和当前版本。
    objv_tracker.clear();
    yield call(new RGWReadBucketPipeSyncStatusCoroutine(sc, sync_pair, &sync_status, &objv_tracker, generation));
    // 缺失可从默认进度开始，其余错误不能继续。
    if (retcode < 0 && retcode != -ENOENT) {
      tn->log(0, SSTR("ERROR: failed to read sync status for bucket. error: " << retcode));
      return set_cr_error(retcode);
    }

    tn->log(20, SSTR("sync status for source bucket shard: " << sync_status.state));
    // 整桶阶段已决定执行增量，分片无需独立启动全量。
    sync_status.state = rgw_bucket_shard_sync_info::StateIncrementalSync;
    // 先反馈上次保存的时间，后续由成功的游标写入更新。
    if (progress) {
      *progress = sync_status.inc_marker.timestamp;
    }

    // 把分片版本和整桶对象交给日志回放，分别用于刷新与换代。
    yield call(new RGWBucketShardIncrementalSyncCR(sc, sync_pipe,
                                                   shard_status_oid, bucket_status_obj, lease_cr,
                                                   sync_status, generation, tn,
                                                   objv_tracker, progress));
    // 回放失败原样返回，不把失败解释为源端停止。
    if (retcode < 0) {
      tn->log(5, SSTR("incremental sync on bucket failed, retcode=" << retcode));
      return set_cr_error(retcode);
    }

    // 分片遇到停止记录时通知外层重新查询整桶状态。
    if (sync_status.state == rgw_bucket_shard_sync_info::StateStopped) {
      tn->log(20, SSTR("syncstopped indication for source bucket shard"));
      bucket_stopped = true;
    }

    return set_cr_done();
  }

  return 0;
}

// 统筹单条管道的整桶初始化、全量列举及指定代分片回放。
class RGWSyncBucketCR : public RGWCoroutine {
  // 数据同步环境提供桶元数据、日志池和异步服务。
  RGWDataSyncCtx *sc;
  RGWDataSyncEnv *env;
  // 数据分片租约由上层持有，整桶租约由当前任务争取和释放。
  boost::intrusive_ptr<const RGWContinuousLeaseCR> data_lease_cr;
  boost::intrusive_ptr<RGWContinuousLeaseCR> bucket_lease_cr;
  // 端点对提供策略，运行管道另存两端元数据和属性。
  rgw_bucket_sync_pair_info sync_pair;
  rgw_bucket_sync_pipe sync_pipe;
  // 未指定代号时使用整桶当前代，进度按需回传。
  std::optional<uint64_t> gen;
  ceph::real_time* progress;

  // 整桶租约使用独立锁名，租期取配置秒数。
  const std::string lock_name = "bucket sync";
  const uint32_t lock_duration;
  // 整桶对象持久保存阶段、全量进度和当前代完成位。
  const rgw_raw_obj status_obj;
  rgw_bucket_sync_status bucket_status;
  // 分片停止信号触发源端复查，版本槽保护整桶写入。
  bool bucket_stopped = false;
  RGWObjVersionTracker objv;
  // 兼容检查仅在初读缺失时开启，显式运行可跳过租约。
  bool init_check_compat = false;
  bool no_lease{false};
  // 远端布局与重试对象用于处理停启和跨代补偿。
  rgw_bucket_index_marker_info info;
  rgw_raw_obj error_repo;
  // 遍历当前代分片时使用副本，保留原请求的分片号。
  rgw_bucket_shard source_bs;
  rgw_pool pool;
  uint64_t current_gen = 0;
  // In general operation, a reference to a pinned entry in `bucket_gen_cache`
  // 同代任务共享单调时钟时间点，限制批量补偿频率。
  ceph::coarse_mono_time& last_future_generation_recovery;

  RGWSyncTraceNodeRef tn;

  // 两次未来代触发的批量补偿之间须超过一小时。
  static constexpr std::chrono::seconds throttle_future_recovery = std::chrono::hours(1);

public:
  // 绑定外层租约及恢复时间引用，按源区与两端桶确定整桶对象。
  RGWSyncBucketCR(RGWDataSyncCtx *_sc,
                  boost::intrusive_ptr<const RGWContinuousLeaseCR> lease_cr,
                  const rgw_bucket_sync_pair_info &_sync_pair,
                  std::optional<uint64_t> gen,
                  const RGWSyncTraceNodeRef& _tn_parent,
                  ceph::real_time* progress,
                  ceph::coarse_mono_time& last_future_generation_recovery,
                  bool no_lease = false)
    : RGWCoroutine(_sc->cct), sc(_sc), env(_sc->env),
      data_lease_cr(std::move(lease_cr)), sync_pair(_sync_pair),
      gen(gen), progress(progress),
      lock_duration(cct->_conf->rgw_sync_lease_period),
      status_obj(env->svc->zone->get_zone_params().log_pool,
                 RGWBucketPipeSyncStatusManager::full_status_oid(sc->source_zone,
                                                                 sync_pair.source_bs.bucket,
                                                                 sync_pair.dest_bucket)),
      no_lease(no_lease), last_future_generation_recovery(last_future_generation_recovery),
      tn(env->sync_tracer->add_node(_tn_parent, "bucket",
                                    SSTR(bucket_str{_sync_pair.dest_bucket} << "<-" << bucket_shard_str{_sync_pair.source_bs} ))) {
  }

  // 驱动阶段转换，增量阶段再判断请求代是否可以执行。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 统一创建桶控制器，保留显式运行与后台任务不同的租约选择。
static RGWCoroutine* sync_bucket_shard_cr(RGWDataSyncCtx* sc,
                                          boost::intrusive_ptr<const RGWContinuousLeaseCR> lease,
                                          const rgw_bucket_sync_pair_info& sync_pair,
                                          std::optional<uint64_t> gen,
                                          const RGWSyncTraceNodeRef& tn,
                                          ceph::real_time* progress,
                                          ceph::coarse_mono_time& last_future_generation_recovery,
                                          bool no_lease)
{
  // 移交租约引用并传递进度输出和共享限频时间。
  return new RGWSyncBucketCR(sc, std::move(lease), sync_pair,
                             gen, tn, progress, last_future_generation_recovery, no_lease);
}

#define RELEASE_LOCK(cr) \
	if (cr) {cr->go_down(); drain_all(); cr.reset();}

// 先补齐管道两端元数据，再依据整桶持久阶段决定执行范围。
int RGWSyncBucketCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // read source/destination bucket info
    // 源桶信息用于布局兼容检查，读取失败不能继续。
    yield call(new RGWSyncGetBucketInfoCR(env, sync_pair.source_bs.bucket, &sync_pipe.source_bucket_info,
                                          &sync_pipe.source_bucket_attrs, tn));
    if (retcode < 0) {
      tn->log(0, SSTR("ERROR: failed to retrieve bucket info for bucket=" << bucket_str{sync_pair.source_bs.bucket}));
      return set_cr_error(retcode);
    }

    // 目标桶信息和属性用于复制授权及放置选择。
    yield call(new RGWSyncGetBucketInfoCR(env, sync_pair.dest_bucket, &sync_pipe.dest_bucket_info,
                                          &sync_pipe.dest_bucket_attrs, tn));
    if (retcode < 0) {
      tn->log(0, SSTR("ERROR: failed to retrieve bucket info for bucket=" << bucket_str{sync_pair.source_bs.bucket}));
      return set_cr_error(retcode);
    }

    // 两端信息就绪后把策略端点绑定到运行管道。
    sync_pipe.info = sync_pair;

    // read bucket sync status
    using ReadCR = RGWSimpleRadosReadCR<rgw_bucket_sync_status>;
    using WriteCR = RGWSimpleRadosWriteCR<rgw_bucket_sync_status>;

    // 重置版本并严格读取整桶对象，以区分缺失和已有初始状态。
    objv.clear();
    yield call(new ReadCR(dpp, env->driver,
                          status_obj, &bucket_status, false, &objv));
    // 对象缺失才考虑继承旧分片进度，显式重置的初始对象不走此分支。
    if (retcode == -ENOENT) {
      // if the full sync status object didn't exist yet, run the backward
      // compatability logic in InitBucketFullSyncStatusCR below. if it did
      // exist, a `bucket sync init` probably requested its re-initialization,
      // and shouldn't try to resume incremental sync
      init_check_compat = true;

      // use exclusive create to set state=Init
      // 生成写版本并独占创建，避免两个分片同时覆盖初始状态。
      objv.generate_new_write_ver(cct);
      yield call(new WriteCR(dpp, env->driver, status_obj, bucket_status, &objv, true));
      tn->log(20, "bucket status object does not exist, create a new one");
      // 其他分片已抢先创建时清除本地版本，重读胜出者的状态。
      if (retcode == -EEXIST) {
        // raced with another create, read its status
        tn->log(20, "raced with another create, read its status");
        objv.clear();
        yield call(new ReadCR(dpp, env->driver,
                              status_obj, &bucket_status, false, &objv));
      }
    }
    // 初读、创建或冲突后重读仍失败时停止。
    if (retcode < 0) {
      tn->log(20, SSTR("ERROR: failed to read bucket status object. error: " << retcode));
      return set_cr_error(retcode);
    }

    // 每次循环都依据整桶阶段和分片传回的停止信号重新分派。
    do {
      tn->log(20, SSTR("sync status for source bucket: " << bucket_status.state << 
            ". lease is: " << (bucket_lease_cr ? "taken" : "not taken") << ". stop indications is: " << bucket_stopped));

      // 非增量阶段或收到停止记录时需要复查远端桶状态。
      if (bucket_status.state != BucketSyncState::Incremental ||
          bucket_stopped) {

        // 允许争锁且尚未持有租约时才启动整桶续租。
        if (!no_lease && !bucket_lease_cr) {
          bucket_lease_cr.reset(new RGWContinuousLeaseCR(env->async_rados, env->driver, status_obj,
                lock_name, lock_duration, this, &sc->lcc, env->counters));
          // 独立运行续租任务，等待期间由租约协程唤醒当前任务。
          yield spawn(bucket_lease_cr.get(), false);
          while (!bucket_lease_cr->is_locked()) {
            // 任务在获得租约前终止时回收并返回争锁结果。
            if (bucket_lease_cr->is_done()) {
              tn->log(5, "failed to take lease");
              set_status("lease lock failed, early abort");
              drain_all();
              return set_cr_error(bucket_lease_cr->get_ret_status());
            }
            tn->log(5, "waiting on bucket lease");
            // 尚未取得租约就休眠，醒来后重新判断。
            yield set_sleeping(true);
          }
        }

        // if state is Init or Stopped, we query the remote RGW for ther state
        // 按源端最新索引信息判断停止是否仍有效。
        yield call(new RGWReadRemoteBucketIndexLogInfoCR(sc, sync_pair.source_bs.bucket, &info));
        // 查询失败先停租并排空，再向上返回。
        if (retcode < 0) {
          RELEASE_LOCK(bucket_lease_cr);
          return set_cr_error(retcode);
        }
        // 源端仍停用时清理增量状态并发布整桶停止。
        if (info.syncstopped) {
          // remote indicates stopped state
          tn->log(20, "remote bilog indicates that sync was stopped");

          // if state was incremental, remove all per-shard status objects
          // 先前处于增量阶段才按当前代位图大小清理分片对象。
          if (bucket_status.state == BucketSyncState::Incremental) {
            yield {
              const auto num_shards = bucket_status.shards_done_with_gen.size();
              const auto gen = bucket_status.incremental_gen;
              // 等待批量删除返回，下面会重读整桶状态而未单独检查删除结果。
              call(new RemoveBucketShardStatusCollectCR(sc, sync_pair, gen, num_shards));
            }
          }

          // check if local state is "stopped"
          // 清除旧版本，重新读取可能已由其他任务更新的整桶对象。
          objv.clear();
          yield call(new ReadCR(dpp, env->driver,
                status_obj, &bucket_status, false, &objv));
          // 无法恢复当前状态时释放整桶租约再返回。
          if (retcode < 0) {
            tn->log(20, SSTR("ERROR: failed to read status before writing 'stopped'. error: " << retcode));
            RELEASE_LOCK(bucket_lease_cr);
            return set_cr_error(retcode);
          }
          // 若重读发现其他任务已写入停止状态，就省去重复写入。
          if (bucket_status.state != BucketSyncState::Stopped) {
            // make sure that state is changed to stopped locally
            bucket_status.state = BucketSyncState::Stopped;
            // 以最新读取版本发布停止状态，写入失败也须释放租约。
            yield call(new WriteCR(dpp, env->driver, status_obj, bucket_status,
				   &objv, false));
            if (retcode < 0) {
              tn->log(20, SSTR("ERROR: failed to write 'stopped' status. error: " << retcode));
              RELEASE_LOCK(bucket_lease_cr);
              return set_cr_error(retcode);
            }
          }
          // 停止路径到此完成，不再派发对象任务。
          RELEASE_LOCK(bucket_lease_cr);
          return set_cr_done();
        }
        // 日志中出现停止但源端已恢复时，从初始化重新覆盖停用期间的变化。
        if (bucket_stopped) {
          tn->log(20, SSTR("ERROR: switched from 'stop' to 'start' sync. while state is: " << bucket_status.state));
          bucket_stopped = false;
          bucket_status.state = BucketSyncState::Init;
        }
      }

      // 非增量阶段需要整桶协调，避免各分片重复初始化。
      if (bucket_status.state != BucketSyncState::Incremental) {
        // if the state wasn't Incremental, take a bucket-wide lease to prevent
        // different shards from duplicating the init and full sync.
        // when no_lease is true (e.g. 'bucket sync run'), skip lease acquisition
        // so the command is never blocked by a background sync process holding the lock.
        // 只有需要且尚未建立租约时才创建续租任务。
        if (!no_lease && !bucket_lease_cr) {
          bucket_lease_cr.reset(new RGWContinuousLeaseCR(env->async_rados, env->driver, status_obj,
							 lock_name, lock_duration, this, &sc->lcc, env->counters));
          yield spawn(bucket_lease_cr.get(), false);
          // 每次唤醒复查锁状态，争锁失败则回收任务并返回。
          while (!bucket_lease_cr->is_locked()) {
            if (bucket_lease_cr->is_done()) {
              tn->log(5, "failed to take lease");
              set_status("lease lock failed, early abort");
              drain_all();
              return set_cr_error(bucket_lease_cr->get_ret_status());
            }
            tn->log(5, "waiting on bucket lease");
            yield set_sleeping(true);
          }
        }

        // reread the status after acquiring the lock
        // 在整桶协调路径中重新读取状态和版本，不沿用首次查询的版本。
        objv.clear();
        yield call(new ReadCR(dpp, env->driver, status_obj,
                              &bucket_status, false, &objv));
        // 读取失败先结束续租，避免阻碍下一次尝试。
        if (retcode < 0) {
          RELEASE_LOCK(bucket_lease_cr);
          tn->log(20, SSTR("ERROR: reading the status after acquiring the lock failed. error: " << retcode));
          return set_cr_error(retcode);
        }
        tn->log(20, SSTR("status after acquiring the lock is: " << bucket_status.state));

	// 结合源布局、兼容标志和日志尾标初始化整桶及各分片状态。
	yield call(new InitBucketFullSyncStatusCR(sc, sync_pair, status_obj,
						  bucket_status, objv,
						  sync_pipe.source_bucket_info,
						  init_check_compat, info));

        // 初始化未完成时释放租约并保留错误。
        if (retcode < 0) {
          tn->log(20, SSTR("ERROR: init full sync failed. error: " << retcode));
          RELEASE_LOCK(bucket_lease_cr);
          return set_cr_error(retcode);
        }
      }

      // 成功初始化后只允许全量或增量两种执行阶段。
      assert(bucket_status.state == BucketSyncState::Incremental || 
          bucket_status.state == BucketSyncState::Full);

      // 后台全量使用整桶租约，显式免租运行时传入空引用。
      if (bucket_status.state == BucketSyncState::Full) {
        yield call(new RGWBucketFullSyncCR(sc, sync_pipe, status_obj,
                                           bucket_lease_cr, bucket_status,
                                           tn, objv));
        // 全量失败先停租，不继续派发增量回放。
        if (retcode < 0) {
          tn->log(20, SSTR("ERROR: full sync failed. error: " << retcode));
          RELEASE_LOCK(bucket_lease_cr);
          return set_cr_error(retcode);
        }
      }

      // 全量成功切换后可在本轮直接进入增量分支。
      if (bucket_status.state == BucketSyncState::Incremental) {
        // lease not required for incremental sync
        // 先释放整桶租约，后续分片回放使用外层数据日志租约。
        RELEASE_LOCK(bucket_lease_cr);

        // 本路径要求调用方已将无分片桶的编号归一为非负值。
        assert(sync_pair.source_bs.shard_id >= 0);
        // if a specific gen was requested, compare that to the sync status
        // 请求带代号时必须与持久代号比较，缺省则沿用当前代。
        if (gen) {
          current_gen = bucket_status.incremental_gen;
	  source_bs = sync_pair.source_bs;
          // 未来代不能抢跑，当前代可能还有分片缺少触发日志。
          if (*gen > current_gen) {
	    /* In case the data log entry is missing for previous gen, it may
	     * not be marked complete and the sync can get stuck. To avoid it,
	     * may be we can add an entry for every shard in the previous generation.
	     */
	    pool = sc->env->svc->zone->get_zone_params().log_pool;
            // 用共享单调时间限制整代重试写入，避免每个未来代请求都触发一轮。
            if ((ceph::coarse_mono_clock::now() - last_future_generation_recovery) > throttle_future_recovery) {
	      // 派发前先更新时间，使其他共享此时间的任务看到本轮已启动。
	      last_future_generation_recovery = ceph::coarse_mono_clock::now();
	      // use the error repo and sync status timestamp from the datalog shard corresponding to source_bs
              // 按当前代位图长度遍历全部分片，包括已标记完成的分片。
              for (source_bs.shard_id = 0;
                   source_bs.shard_id < std::ssize(bucket_status.shards_done_with_gen);
                   ++source_bs.shard_id) {
		// 每个桶分片重新计算其所在的数据日志重试对象。
		error_repo = datalog_oid_for_error_repo(sc, sc->env->driver,
							pool, source_bs);
		tn->log(10, SSTR("writing shard_id " << source_bs.shard_id << " of gen " << current_gen << " to error repo for retry"));
		// 以当前代和纪元后一纳秒写入补偿键，不覆盖时间更晚的真实失败。
		yield_spawn_window(
		    rgw::error_repo::write_cr(
			sc->env->driver->getRados()->get_rados_handle(),
			error_repo,
			rgw::error_repo::encode_key(source_bs, current_gen),
			ceph::real_clock::zero() + std::chrono::nanoseconds(1)) /*the smallest timestamp that isn't zero.*/,
		    sc->lcc.adj_concurrency(
			cct->_conf->rgw_data_sync_spawn_window),
		    [&](uint64_t stack_id, int ret) {
		      if (ret < 0) {
			retcode = ret;
		      }
		      return 0;
		    });
	      }
	      // 收回剩余写入，回调报告失败时排空宏会在回收后返回该错误。
	      drain_all_cb([&](uint64_t stack_id, int ret) {
		if (ret < 0) {
		  tn->log(10,
                        SSTR("writing to error repo returned error: " << ret));
		}
		return ret;
	      });
	    }
	    // 限频跳过或排空成功都返回稍后重试，覆盖窗口回调先前记录的错误。
	    retcode = -EAGAIN;
	    tn->log(10, SSTR("ERROR: requested sync of future generation "
			     << *gen << " > " << current_gen
			     << ", returning " << retcode << " for later retry"));
	    return set_cr_error(retcode);
          // 请求落后于当前代说明这代已被越过，按成功结算。
          } else if (*gen < current_gen) {
            tn->log(10, SSTR("WARNING: requested sync of past generation "
                             << *gen << " < " << current_gen
                             << ", returning success"));
            return set_cr_done();
          }
        }

        // 超出当前代分片范围时无需为不存在的分片反复重试。
        if (static_cast<std::size_t>(sync_pair.source_bs.shard_id) >= bucket_status.shards_done_with_gen.size()) {
          tn->log(1, SSTR("bucket shard " << sync_pair.source_bs << " index out of bounds"));
          return set_cr_done(); // return success so we don't retry
        }
        // 已报告本代完成的分片不再回放。
        if (bucket_status.shards_done_with_gen[sync_pair.source_bs.shard_id]) {
          tn->log(10, SSTR("bucket shard " << sync_pair.source_bs << " of gen " <<
                          gen << " already synced."));
          return set_cr_done();
        }

        // 对有效分片按整桶记录的当前代回放，接收停止信号和稳定时间。
        yield call(new RGWSyncBucketShardCR(sc, data_lease_cr, sync_pair,
                                            sync_pipe, bucket_stopped,
                                            bucket_status.incremental_gen, tn, progress));
        // 分片错误交还数据日志任务，由外层决定补偿。
        if (retcode < 0) {
          tn->log(20, SSTR("ERROR: incremental sync failed. error: " << retcode));
          return set_cr_error(retcode);
        }
      }
      // loop back to previous states unless incremental sync returns normally
    // 尚未进入增量或再次遇到停止时重新检查整桶状态。
    } while (bucket_status.state != BucketSyncState::Incremental || bucket_stopped);

    return set_cr_done();
  }

  return 0;
}

// 为显式桶同步建立默认模块环境并解析所有匹配的源管道。
int RGWBucketPipeSyncStatusManager::do_init(const DoutPrefixProvider *dpp,
					    std::ostream* ostr)
{
  // 先启动异步请求管理器，失败时尚未创建管道。
  int ret = http_manager.start();
  if (ret < 0) {
    ldpp_dout(this, 0) << "failed in http_manager.start() ret=" << ret << dendl;
    return ret;
  }

  // 显式桶同步在这里选择默认数据处理器。
  sync_module.reset(new RGWDefaultSyncModuleInstance());
  auto async_rados = driver->svc()->async_processor;

  // 复用驱动的异步服务，将请求管理器与错误记录器接入环境。
  sync_env.init(this, driver->ctx(), driver,
                driver->svc(), async_rados, &http_manager,
                error_logger.get(), driver->getRados()->get_sync_tracer(),
                sync_module, nullptr);

  sync_env.ostr = ostr;

  rgw_sync_pipe_info_set pipes;

  // 从指定目标和可选源条件发现具体管道。
  ret = cr_mgr.run(dpp, new RGWGetBucketPeersCR(&sync_env,
                                           dest_bucket,
                                           source_zone,
                                           source_bucket,
                                           &pipes,
                                           sync_env.sync_tracer->root_node));
  // 策略查询失败时不能继续组装来源列表。
  if (ret < 0) {
    ldpp_dout(this, 0) << "failed to get bucket source peers info: (ret=" << ret << "): " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  // 没有可用管道时按无效参数返回。
  if (pipes.empty()) {
    ldpp_dout(this, 0) << "No peers. This is not a valid multisite configuration." << dendl;
    return -EINVAL;
  }

  // 每个端点对都需要自己的源区连接和策略处理器。
  for (auto& pipe : pipes) {
    auto& szone = pipe.source.zone;

    // 缺失源区连接时无法访问该管道的日志。
    auto conn = driver->svc()->zone->get_zone_conn(szone);
    if (!conn) {
      ldpp_dout(this, 0) << "connection object to zone " << szone << " does not exist" << dendl;
      return -EINVAL;
    }

    RGWZone* z;
    // 源区定义也必须可用，才能完成来源初始化。
    if (!(z = driver->svc()->zone->find_zone(szone))) {
      ldpp_dout(this, 0) << "zone " << szone << " does not exist" << dendl;
      return -EINVAL;
    }
    // 保存解析后的源桶信息、目标桶和规则供后续运行。
    sources.emplace_back(&sync_env, szone, conn,
			 pipe.source.get_bucket_info(),
			 pipe.target.get_bucket(),
			 pipe.handler, z->name);
  }

  return 0;
}

int RGWBucketPipeSyncStatusManager::remote_info(const DoutPrefixProvider *dpp,
						source& s,
						uint64_t* oldest_gen,
						uint64_t* latest_gen,
						uint64_t* num_shards)
{
  rgw_bucket_index_marker_info remote_info;
  BucketIndexShardsManager remote_markers;
  auto r = rgw_read_remote_bilog_info(dpp, s.sc.conn, s.info.bucket,
				      remote_info, remote_markers,
				      null_yield);

  if (r < 0) {
    ldpp_dout(dpp, 0) << __PRETTY_FUNCTION__ << ":" << __LINE__
		      << " rgw_read_remote_bilog_info: r="
		      << r << dendl;
    return r;
  }
  if (oldest_gen)
    *oldest_gen = remote_info.oldest_gen;

  if (latest_gen)
    *latest_gen = remote_info.latest_gen;

  if (num_shards)
    *num_shards = remote_markers.get().size();

  return 0;
}

// 只向调用者移交已完成初始化的桶管道管理器。
tl::expected<std::unique_ptr<RGWBucketPipeSyncStatusManager>, int>
RGWBucketPipeSyncStatusManager::construct(
  const DoutPrefixProvider* dpp,
  rgw::sal::RadosStore* driver,
  std::optional<rgw_zone_id> source_zone,
  std::optional<rgw_bucket> source_bucket,
  const rgw_bucket& dest_bucket,
  std::ostream* ostr)
{
  // 局部独占指针负责初始化失败时释放管理器。
  std::unique_ptr<RGWBucketPipeSyncStatusManager> self{
    new RGWBucketPipeSyncStatusManager(driver, source_zone, source_bucket,
				       dest_bucket)};
  // 解析来源失败时返回具体错误，成功才移交所有权。
  auto r = self->do_init(dpp, ostr);
  if (r < 0) {
    return tl::unexpected(r);
  }
  return self;
}

// 显式重置各来源的整桶状态，使下次执行重新初始化。
int RGWBucketPipeSyncStatusManager::init_sync_status(
  const DoutPrefixProvider *dpp)
{
  // Just running one at a time saves us from buildup/teardown and in
  // practice we only do one zone at a time.
  // 逐来源创建独立执行栈，避免混用不同桶对的状态对象。
  for (auto& source : sources) {
    list<RGWCoroutinesStack*> stacks;
    RGWCoroutinesStack *stack = new RGWCoroutinesStack(driver->ctx(), &cr_mgr);
    pretty_print(source.sc.env, "Initializing sync state of bucket {} with zone {}.\n",
		 source.info.bucket.name, source.zone_name);
    // 用默认整桶状态覆盖原有阶段，具体分片起点由后续初始化建立。
    stack->call(new RGWSimpleRadosWriteCR<rgw_bucket_sync_status>(
		  dpp, source.sc.env->driver,
		  {sync_env.svc->zone->get_zone_params().log_pool,
                   full_status_oid(source.sc.source_zone,
				   source.info.bucket,
				   source.dest)},
		  rgw_bucket_sync_status{}));
    stacks.push_back(stack);
    // 逐个运行写任务，失败只输出提示并继续下一个来源。
    auto r = cr_mgr.run(dpp, stacks);
    if (r < 0) {
      pretty_print(source.sc.env,
		   "Initialization of sync state for bucket {} with zone {} "
		   "failed with error {}\n",
		   source.info.bucket.name, source.zone_name, cpp_strerror(r));
    }
  }
  // 此入口未汇总各来源的写错，循环结束固定返回成功。
  return 0;
}

tl::expected<std::map<int, rgw_bucket_shard_sync_info>, int>
RGWBucketPipeSyncStatusManager::read_sync_status(
  const DoutPrefixProvider *dpp)
{
  std::map<int, rgw_bucket_shard_sync_info> sync_status;
  list<RGWCoroutinesStack *> stacks;

  auto sz = sources.begin();

  if (source_zone) {
    sz = std::find_if(sources.begin(), sources.end(),
		      [this](const source& s) {
			return s.sc.source_zone == *source_zone;
		      }
      );
    if (sz == sources.end()) {
      ldpp_dout(this, 0) << "ERROR: failed to find source zone: "
			 << *source_zone << dendl;
      return tl::unexpected(-ENOENT);
    }
  } else {
    ldpp_dout(this, 5) << "No source zone specified, using source zone: "
		       << sz->sc.source_zone << dendl;
    return tl::unexpected(-ENOENT);
  }
  uint64_t num_shards, latest_gen;
  auto ret = remote_info(dpp, *sz, nullptr, &latest_gen, &num_shards);
  if (ret < 0) {
    ldpp_dout(this, 5) << "Unable to get remote info: "
		       << ret << dendl;
    return tl::unexpected(ret);
  }
  auto stack = new RGWCoroutinesStack(driver->ctx(), &cr_mgr);
  std::vector<rgw_bucket_sync_pair_info> pairs(num_shards);
  for (auto shard = 0u; shard < num_shards; ++shard) {
    auto& pair = pairs[shard];
    pair.source_bs.bucket = sz->info.bucket;
    pair.dest_bucket = sz->dest;
    pair.source_bs.shard_id = shard;
    stack->call(new RGWReadBucketPipeSyncStatusCoroutine(
		  &sz->sc, pair, &sync_status[shard],
		  nullptr, latest_gen));
  }

  stacks.push_back(stack);

  ret = cr_mgr.run(dpp, stacks);
  if (ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to read sync status for "
		       << bucket_str{dest_bucket} << dendl;
    return tl::unexpected(ret);
  }

  return sync_status;
}

namespace rgw::bucket_sync_run {
// Retry-loop over calls to sync_bucket_shard_cr
// 显式运行一个桶分片，反复读取最新进度以适应后台并发写入。
class ShardCR : public RGWCoroutine {
  // 十次是未重置计数时的循环上限，进度变化时可以继续尝试。
  static constexpr auto allowed_retries = 10u;

  // 借用本代任务持有的上下文和分片参数。
  RGWDataSyncCtx& sc;
  const rgw_bucket_sync_pair_info& pair;
  // 本轮代号固定，尝试次数随返回结果调整。
  const uint64_t gen;
  unsigned retries = 0;

  // 对比相邻尝试的稳定时间，判断失败期间是否仍有推进。
  ceph::real_time prev_progress;
  ceph::real_time progress;

  // 同一代所有显式分片任务共享批量补偿的限频时间。
  ceph::coarse_mono_time& last_future_generation_recovery;

public:
  // 保留父层分片参数引用，父层收齐所有任务后才能释放数组。
  ShardCR(RGWDataSyncCtx &sc, const rgw_bucket_sync_pair_info &pair,
          const uint64_t gen,
          ceph::coarse_mono_time &last_future_generation_recovery)
      : RGWCoroutine(sc.cct), sc(sc), pair(pair), gen(gen),
        last_future_generation_recovery( last_future_generation_recovery) {}

  // 遇到竞争或仍有进展时延长重试，最终把分片结果交给收集器。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // all errors are retryable so long as we're making progress.
      // 预置非零结果以进入首轮，成功后立即结束循环。
      for (retries = 0u, retcode = -EDOM;
	   (retries < allowed_retries) && (retcode != 0);
	   ++retries) {
	ldpp_dout(dpp, 5) << "ShardCR: syncing bucket shard on: "
			  << "zone=" << sc.source_zone
			  << ", bucket=" << pair.source_bs.bucket.name
			  << ", shard=" << pair.source_bs.shard_id
			  << ", gen=" << gen
			  << dendl;
	// 显式运行不传数据分片租约，也跳过整桶争锁，状态写入仍使用对象版本。
	yield call(sync_bucket_shard_cr(&sc, nullptr, pair, gen,
					sc.env->sync_tracer->root_node,
					&progress,
                                        last_future_generation_recovery,
					true /* no_lease: bucket sync run skips
					        lock acquisition so it is never
					        blocked by a background sync process*/));

	// 仅在失败时根据冲突和稳定进度调整重试计数。
	if (retcode < 0) {
	  ldpp_dout(dpp, 5) << "WARNING: Got retcode=" << retcode << " for "
			    << pair.source_bs << " on retry "
			    << retries + 1 << " of " << allowed_retries
			    << " allowed" << dendl;
	  // 取消可能来自后台更新，下一次重新读取状态而非沿用旧版本。
	  if (retcode == -ECANCELED) {
	    // -ECANCELED means a background sync process updated
	    // the sync status. re-read the status and resume from the new marker.
	    retries = 0;
	  // 即使本次失败，稳定时间变化也说明有进展。
	  } else if (progress != prev_progress) {
      // Reset the retry counter if we made any progress
	    retries = 0;
	  }
	  // 保存本轮时间，供下一次失败比较。
	  prev_progress = progress;
	}
      }

      // 尝试结束仍失败就排空任务并返回最后错误。
      if (retcode < 0) {
	ldpp_dout(dpp, -1) << "ERROR: Exhausted retries for "
			   << pair.source_bs << " retcode="
			   << retcode << dendl;
	drain_all();
	return set_cr_error(retcode);
      }

      // 成功路径也等待所有子任务退出。
      drain_all();
      return set_cr_done();
    }
    return 0;
  }
};

// Loop over calls to ShardCR with limited concurrency
// 为显式同步的一代准备稳定的分片参数数组并限制派发并发。
class GenCR : public RGWShardCollectCR {
  // 同一代最多并发六十四个分片任务。
  static constexpr auto MAX_CONCURRENT_SHARDS = 64;

  // 同一来源和代号由全部分片共享。
  RGWDataSyncCtx& sc;
  const uint64_t gen;

  // 数组在派发前填满，迭代器指向下一组端点参数。
  std::vector<rgw_bucket_sync_pair_info> pairs;
  decltype(pairs)::const_iterator iter;

  // We do a manual sync when we're told to do a manual sync. No need
  // for a cache.
  // 显式运行无需长期缓存，只在本批任务中共享恢复时间。
  ceph::coarse_mono_time last_future_generation_recovery = ceph::coarse_mono_clock::zero();

public:
  // 根据本轮指定的分片规模构建每个源分片到目标桶的管道。
  GenCR(RGWDataSyncCtx& sc, const rgw_bucket& source, const rgw_bucket& dest,
	const uint64_t gen, const uint64_t shards,
	const RGWBucketSyncFlowManager::pipe_handler& handler)
    : RGWShardCollectCR(sc.cct, MAX_CONCURRENT_SHARDS),
      sc(sc), gen(gen) {
    // 一次分配所有端点对，保证子任务借用的元素地址稳定。
    pairs.resize(shards);
    for (auto shard = 0u; shard < shards; ++shard) {
      auto& pair = pairs[shard];
      // 各项复用同一处理器和桶对，仅源分片号不同。
      pair.handler = handler;
      pair.source_bs.bucket = source;
      pair.dest_bucket = dest;
      pair.source_bs.shard_id = shard;
    }
    // 构造完毕后从第一项开始派发。
    iter = pairs.cbegin();
    assert(pairs.size() == shards);
  }

  // 收集器每次请求一个任务，直到数组耗尽。
  virtual bool spawn_next() override {
    if (iter == pairs.cend()) {
      return false;
    }
    // 将本代共享的补偿时间引用传给当前分片。
    spawn(new ShardCR(sc, *iter, gen, last_future_generation_recovery), false);
    ++iter;
    return true;
  }

  // 保留子任务负值，由收集器在回收后向来源层报告。
  int handle_result(int r) override {
    if (r < 0) {
      ldpp_dout(sc.env->dpp, 4) << "ERROR: Error syncing shard: "
				<< cpp_strerror(r) << dendl;
    }
    return r;
  }
};

// Read sync status, loop over calls to GenCR
// 显式同步一个来源，按整桶持久阶段和代号决定下一轮范围。
class SourceCR : public RGWCoroutine {
  // 借用来源配置中的上下文、源桶信息、目标桶和策略处理器。
  RGWDataSyncCtx& sc;
  const RGWBucketInfo& info;
  const rgw_bucket& dest;
  const RGWBucketSyncFlowManager::pipe_handler& handler;
  // 整桶对象跨代不变，供每轮结束后重新读取。
  const rgw_raw_obj status_obj{
    sc.env->svc->zone->get_zone_params().log_pool,
    RGWBucketPipeSyncStatusManager::full_status_oid(sc.source_zone, info.bucket,
						    dest)};

  // 保存轮前阶段、代号和分片数，以便与轮后状态比较。
  BucketSyncState state = BucketSyncState::Incremental;
  uint64_t gen = 0;
  uint64_t num_shards = 0;
  // 读取结果决定是否继续派发下一代。
  rgw_bucket_sync_status status;
  std::string zone_name;

public:

  // 绑定单个来源，来源列表由管理器保持到所有栈执行结束。
  SourceCR(RGWDataSyncCtx& sc, const RGWBucketInfo& info,
	   const rgw_bucket& dest,
	   const RGWBucketSyncFlowManager::pipe_handler& handler,
	   const std::string& zone_name)
    : RGWCoroutine(sc.cct), sc(sc), info(info), dest(dest), handler(handler),
      zone_name(zone_name) {}

  // 先检查停止状态，再逐轮完成全量入口和各代分片。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // Get the source's status. In incremental sync, this gives us
      // the generation and shard count that is next needed to be run.
      // 以本地整桶状态作为显式运行起点，读取失败排空后退出。
      yield call(new RGWSimpleRadosReadCR<rgw_bucket_sync_status>(
		   dpp, sc.env->driver, status_obj, &status));
      if (retcode < 0) {
	ldpp_dout(dpp, -1) << "ERROR: Unable to fetch status for zone="
			   << sc.source_zone << " retcode="
			   << retcode << dendl;
	drain_all();
	return set_cr_error(retcode);
      }

      // 已停止的来源直接结束，本入口不会主动重启它。
      if (status.state == BucketSyncState::Stopped) {
	// Nothing to do.
	pretty_print(sc.env, "Sync of bucket {} from source zone {} is in state Stopped. "
		     "Nothing to do.\n", dest.name, zone_name);
	ldpp_dout(dpp, 5) << "SourceCR: Bucket is in state Stopped, returning."
			  << dendl;
	drain_all();
	return set_cr_done();
      }

      do {
	// 拍下本轮状态，分片数由本代完成位图长度给出。
	state = status.state;
	gen = status.incremental_gen;
	num_shards = status.shards_done_with_gen.size();

	ldpp_dout(dpp, 5) << "SourceCR: "
			  << "state=" << state
			  << ", gen=" << gen
			  << ", num_shards=" << num_shards
			  << dendl;

	// Special case to handle full sync. Since full sync no longer
	// uses shards and has no generations, we sync shard zero,
	// though use the current generation so a following
	// incremental sync can carry on.
	// 整桶全量只派零号分片作为入口，避免每个分片重复列举整桶。
	if (state != BucketSyncState::Incremental) {
	  pretty_print(sc.env, "Beginning full sync of bucket {} from source zone {}.\n",
		       dest.name, zone_name);
	  ldpp_dout(dpp, 5)  << "SourceCR: Calling GenCR with "
			     << "gen=" << gen
			     << ", num_shards=" << 1
			     << dendl;
	  yield call(new GenCR(sc, info.bucket, dest, gen, 1, handler));
	} else {
	  pretty_print(sc.env, "Beginning incremental sync of bucket {}, generation {} from source zone {}.\n",
		       dest.name, gen, zone_name);
	  ldpp_dout(dpp, 5) << "SourceCR: Calling GenCR with "
			    << "gen=" << gen
			    << ", num_shards=" << num_shards
			    << dendl;
	  // 增量阶段按当前代的分片数并发回放。
	  yield call(new GenCR(sc, info.bucket, dest, gen, num_shards,
			       handler));
	}
	// 任一批次返回错误都终止当前来源，保留已写入的进度。
	if (retcode < 0) {
	  ldpp_dout(dpp, -1) << "ERROR: Giving up syncing from "
			     << sc.source_zone << " retcode="
			     << retcode << dendl;
	  drain_all();
	  return set_cr_error(retcode);
	}

	pretty_print(sc.env, "Completed.\n");

	// 一轮完成后重新读取整桶状态，确认是否已经换代。
	yield call(new RGWSimpleRadosReadCR<rgw_bucket_sync_status>(
		     dpp, sc.env->driver, status_obj, &status));
	// 读错时不能沿用上一轮布局判断完成。
	if (retcode < 0) {
	  ldpp_dout(dpp, -1) << "ERROR: Unable to fetch status for zone="
			     << sc.source_zone << " retcode="
			     << retcode << dendl;
	  drain_all();
	  return set_cr_error(retcode);
	}
	// Repeat until we have done an incremental run and the
	// generation remains unchanged.
	ldpp_dout(dpp, 5) << "SourceCR: "
			  << "state=" << state
			  << ", gen=" << gen
			  << ", num_shards=" << num_shards
			  << ", status.state=" << status.state
			  << ", status.incremental_gen=" << status.incremental_gen
			  << ", status.shards_done_with_gen.size()=" << status.shards_done_with_gen.size()
			  << dendl;
      // 上一轮为全量或代号发生变化时继续，直到增量轮前后代号一致。
      } while (state != BucketSyncState::Incremental ||
	       gen != status.incremental_gen);
      drain_all();
      return set_cr_done();
    }
    return 0;
  }
};
} // namespace rgw::bucket_sync_run

// 对每个匹配来源各建一个执行栈，由同一管理器运行。
int RGWBucketPipeSyncStatusManager::run(const DoutPrefixProvider *dpp)
{
  list<RGWCoroutinesStack *> stacks;
  // 按来源绑定各自的连接、桶对和处理器。
  for (auto& source : sources) {
    auto stack = new RGWCoroutinesStack(driver->ctx(), &cr_mgr);
    stack->call(new rgw::bucket_sync_run::SourceCR(
		  source.sc, source.info, source.dest, source.handler,
		  source.zone_name));
    stacks.push_back(stack);
  }
  // 等待各执行栈结束并向调用者返回管理器结果。
  auto ret = cr_mgr.run(dpp, stacks);
  if (ret < 0) {
    ldpp_dout(this, 0) << "ERROR: Sync unsuccessful on bucket "
		       << bucket_str{dest_bucket} << dendl;
  }
  return ret;
}

unsigned RGWBucketPipeSyncStatusManager::get_subsys() const
{
  return dout_subsys;
}

std::ostream& RGWBucketPipeSyncStatusManager::gen_prefix(std::ostream& out) const
{
  auto zone = std::string_view{source_zone.value_or(rgw_zone_id("*")).id};
  return out << "bucket sync zone:" << zone.substr(0, 8)
    << " bucket:" << dest_bucket << ' ';
}

// 整桶进度按源区和桶对隔离，不随源桶重新分片而改名。
string RGWBucketPipeSyncStatusManager::full_status_oid(const rgw_zone_id& source_zone,
                                                       const rgw_bucket& source_bucket,
                                                       const rgw_bucket& dest_bucket)
{
  // 两端桶相同时只写一次桶键，沿用原有命名。
  if (source_bucket == dest_bucket) {
    return bucket_full_status_oid_prefix + "." + source_zone.id + ":"
        + dest_bucket.get_key();
  } else {
    // 不同源桶汇入同一目标时追加源桶键以区分各自进度。
    return bucket_full_status_oid_prefix + "." + source_zone.id + ":"
        + dest_bucket.get_key() + ":" + source_bucket.get_key();
  }
}

// 第零代沿用无后缀的旧名，其余代号追加到分片对象名。
inline std::string generation_token(uint64_t gen) {
  return (gen == 0) ? "" : (":" + std::to_string(gen));
}

// 为一个管道的源桶分片和索引代确定增量进度对象。
string RGWBucketPipeSyncStatusManager::inc_status_oid(const rgw_zone_id& source_zone,
                                                      const rgw_bucket_sync_pair_info& sync_pair,
                                                      uint64_t gen)
{
  // 两端同桶时源分片键已能标明桶与分片。
  if (sync_pair.source_bs.bucket == sync_pair.dest_bucket) {
    return bucket_status_oid_prefix + "." + source_zone.id + ":" + sync_pair.source_bs.get_key() + 
      generation_token(gen);
  } else {
    // 跨桶复制还需加入目标桶键，避免多个目标共用游标。
    return bucket_status_oid_prefix + "." + source_zone.id + ":" + sync_pair.dest_bucket.get_key() + ":" + sync_pair.source_bs.get_key() +
      generation_token(gen);
  }
}

// 按复制管道和对象版本构造对象级状态标识。
string RGWBucketPipeSyncStatusManager::obj_status_oid(const rgw_bucket_sync_pipe& sync_pipe,
                                                      const rgw_zone_id& source_zone,
                                                      const rgw_obj& obj)
{
  string prefix = object_status_oid_prefix + "." + source_zone.id + ":" + obj.bucket.get_key();
  // 源桶与目标桶不同时把目标实例也纳入前缀。
  if (sync_pipe.source_bucket_info.bucket !=
      sync_pipe.dest_bucket_info.bucket) {
    prefix += string("/") + sync_pipe.dest_bucket_info.bucket.get_key();
  }
  // 以对象名和实例号区分同一对象的不同版本。
  return prefix + ":" + obj.key.name + ":" + obj.key.instance;
}

int rgw_read_remote_bilog_info(const DoutPrefixProvider *dpp,
                               RGWRESTConn* conn,
                               const rgw_bucket& bucket,
                               rgw_bucket_index_marker_info& info,
                               BucketIndexShardsManager& markers,
                               optional_yield y)
{
  const auto instance_key = bucket.get_key();
  const rgw_http_param_pair params[] = {
    { "type" , "bucket-index" },
    { "bucket-instance", instance_key.c_str() },
    { "info" , nullptr },
    { nullptr, nullptr }
  };
  int r = conn->get_json_resource(dpp, "/admin/log/", params, y, info);
  if (r < 0) {
    ldpp_dout(dpp, -1) << "failed to fetch remote log markers: " << cpp_strerror(r) << dendl;
    return r;
  }
  // parse shard markers
  r = markers.from_string(info.max_marker, -1);
  if (r < 0) {
    ldpp_dout(dpp, -1) << "failed to decode remote log markers" << dendl;
    return r;
  }
  return 0;
}

// 并发收集指定代的分片进度，供跨区状态接口返回裁剪依据。
class RGWCollectBucketSyncStatusCR : public RGWShardCollectCR {
  // 单批最多并发读取十六个分片状态。
  static constexpr int max_concurrent_shards = 16;
  // 驱动与同步上下文由发起查询的调用方维持。
  rgw::sal::RadosStore* const driver;
  RGWDataSyncCtx *const sc;
  RGWDataSyncEnv *const env;
  // 固定所查代号，管道副本的分片号随输出槽同步递增。
  const uint64_t gen;

  rgw_bucket_sync_pair_info sync_pair;
  // 调用方预分配向量，首尾迭代器限定查询规模。
  using Vector = std::vector<rgw_bucket_shard_sync_info>;
  Vector::iterator i, end;

  // 缺失分片容许保留默认状态，其他错误使整次收集失败。
  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to read bucket shard sync status: "
          << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 按传入向量的现有长度决定分片数，运行期间不能扩容。
  RGWCollectBucketSyncStatusCR(rgw::sal::RadosStore* driver, RGWDataSyncCtx *sc,
                               const rgw_bucket_sync_pair_info& sync_pair,
                               uint64_t gen,
                               Vector *status)
    : RGWShardCollectCR(sc->cct, max_concurrent_shards),
      driver(driver), sc(sc), env(sc->env), gen(gen), sync_pair(sync_pair),
      i(status->begin()), end(status->end())
  {}

  // 每个输出槽对应一个源分片，从调用方指定的起点开始。
  bool spawn_next() override {
    // 到达输出尾界即停止派发，剩余读取由基类回收。
    if (i == end) {
      return false;
    }
    // 仅获取状态而不跟踪写版本，结果直接写入当前槽。
    spawn(new RGWReadBucketPipeSyncStatusCoroutine(sc, sync_pair, &*i, nullptr, gen), false);
    // 输出位置和源分片编号必须同时推进。
    ++i;
    ++sync_pair.source_bs.shard_id;
    return true;
  }
};

// 读取已确定两端桶的管道总状态，为后续按代查询提供布局。
int rgw_read_bucket_full_sync_status(const DoutPrefixProvider *dpp,
                                     rgw::sal::RadosStore *driver,
                                     const rgw_sync_bucket_pipe& pipe,
                                     rgw_bucket_sync_status *status,
                                     optional_yield y)
{
  // 调用方须已解析源区和两端桶，这里直接解引用构造对象名。
  auto get_oid = RGWBucketPipeSyncStatusManager::full_status_oid;
  const rgw_raw_obj obj{driver->svc()->zone->get_zone_params().log_pool,
                        get_oid(*pipe.source.zone, *pipe.source.bucket, *pipe.dest.bucket)};

  // 通过本地系统对象服务读取整桶状态正文。
  auto svc = driver->svc()->sysobj;
  auto sysobj = svc->get_obj(obj);
  bufferlist bl;
  int ret = sysobj.rop().read(dpp, &bl, y);
  // 原样保留缺失等错误，调用方需要区分未初始化状态。
  if (ret < 0)
    return ret;

  try {
    auto iter = bl.cbegin();
    using ceph::decode;
    // 先解码到临时值，完整成功后才替换调用方输出。
    rgw_bucket_sync_status result;
    decode(result, iter);
    *status = result;
    return 0;
  // 二进制状态损坏时返回输入输出错误，不能发布部分布局。
  } catch (const buffer::error& err) {
    lderr(svc->ctx()) << "error decoding " << obj << ": " << err.what() << dendl;
    return -EIO;
  }
}

// 从本地日志池批量读取一条管道在指定代的增量进度。
int rgw_read_bucket_inc_sync_status(const DoutPrefixProvider *dpp,
                                    rgw::sal::RadosStore *driver,
                                    const rgw_sync_bucket_pipe& pipe,
                                    uint64_t gen,
                                    std::vector<rgw_bucket_shard_sync_info> *status)
{
  // 两端区域和桶都要明确，不能用通配管道查询具体对象。
  if (!pipe.source.zone ||
      !pipe.source.bucket ||
      !pipe.dest.zone ||
      !pipe.dest.bucket) {
    return -EINVAL;
  }

  // 从零号分片开始，后续范围由输出向量长度限定。
  rgw_bucket_sync_pair_info sync_pair;
  sync_pair.source_bs.bucket = *pipe.source.bucket;
  sync_pair.source_bs.shard_id = 0;
  sync_pair.dest_bucket = *pipe.dest.bucket;

  // 仅读本地状态，无需配置同步模块、远端请求或错误记录器。
  RGWDataSyncEnv env;
  RGWSyncModuleInstanceRef module; // null sync module
  env.init(dpp, driver->ctx(), driver, driver->svc(), driver->svc()->async_processor,
           nullptr, nullptr, nullptr, module, nullptr);

  RGWDataSyncCtx sc;
  // 连接可为空，源区仍参与状态对象命名。
  sc.init(&env, nullptr, *pipe.source.zone);

  // 使用局部管理器等待读取完成，确保栈上环境在回收前有效。
  RGWCoroutinesManager crs(driver->ctx(), driver->getRados()->get_cr_registry());
  return crs.run(dpp, new RGWCollectBucketSyncStatusCR(driver, &sc,
                                                  sync_pair,
                                                  gen,
                                                  status));
}

list<rgw_data_sync_info> rgw_data_sync_info::generate_test_instances()
{
  list<rgw_data_sync_info> o;
  rgw_data_sync_info info;
  info.state = rgw_data_sync_info::StateBuildingFullSyncMaps;
  info.num_shards = 8;
  o.push_back(std::move(info));
  o.emplace_back();
  return o;
}

list<rgw_data_sync_marker> rgw_data_sync_marker::generate_test_instances()
{
  list<rgw_data_sync_marker> o;
  rgw_data_sync_marker marker;
  marker.state = rgw_data_sync_marker::IncrementalSync;
  marker.marker = "01234";
  marker.pos = 5;
  o.push_back(std::move(marker));
  o.emplace_back();
  return o;
}

list<rgw_data_sync_status> rgw_data_sync_status::generate_test_instances()
{
  list<rgw_data_sync_status> o;
  o.emplace_back();
  return o;
}

void rgw_bucket_shard_full_sync_marker::dump(Formatter *f) const
{
  encode_json("position", position, f);
  encode_json("count", count, f);
}

// 还原跨区传递的增量位置与对应时间，供对端比较进度。
void rgw_bucket_shard_inc_sync_marker::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("position", position, obj);
  JSONDecoder::decode_json("timestamp", timestamp, obj);
}

// 将同一分片的日志位置和时间一起发给查询方。
void rgw_bucket_shard_inc_sync_marker::dump(Formatter *f) const
{
  encode_json("position", position, f);
  encode_json("timestamp", timestamp, f);
}

// 从跨区响应还原分片阶段，随后读取该分片的增量位置。
void rgw_bucket_shard_sync_info::decode_json(JSONObj *obj)
{
  std::string s;
  JSONDecoder::decode_json("status", s, obj);
  if (s == "full-sync") {
    state = StateFullSync;
  } else if (s == "incremental-sync") {
    state = StateIncrementalSync;
  } else if (s == "stopped") {
    state = StateStopped;
  } else {
    // 无法识别的状态回落到初始阶段，不能据此认定已追平。
    state = StateInit;
  }
  // 无论阶段如何都解析增量游标，保留对端返回的位置。
  JSONDecoder::decode_json("inc_marker", inc_marker, obj);
}

void rgw_bucket_shard_full_sync_marker::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("position", position, obj);
  JSONDecoder::decode_json("count", count, obj);
}

// 将分片阶段编码为协议字符串，并附带增量游标。
void rgw_bucket_shard_sync_info::dump(Formatter *f) const
{
  const char *s{nullptr};
  switch ((SyncState)state) {
    case StateInit:
    s = "init";
    break;
  case StateFullSync:
    s = "full-sync";
    break;
  case StateIncrementalSync:
    s = "incremental-sync";
    break;
  case StateStopped:
    s = "stopped";
    break;
  default:
    // 未识别的枚举值使用未知状态，避免误报为增量。
    s = "unknown";
    break;
  }
  encode_json("status", s, f);
  encode_json("inc_marker", inc_marker, f);
}

// 恢复整桶全量扫描的位置与累计对象数。
void rgw_bucket_full_sync_status::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("position", position, obj);
  JSONDecoder::decode_json("count", count, obj);
}

// 将全量进度按对象位置和计数一起序列化。
void rgw_bucket_full_sync_status::dump(Formatter *f) const
{
  encode_json("position", position, f);
  encode_json("count", count, f);
}

// 为跨区状态响应编码整桶阶段，和逐分片阶段分别传输。
void encode_json(const char *name, BucketSyncState state, Formatter *f)
{
  switch (state) {
  case BucketSyncState::Init:
    encode_json(name, "init", f);
    break;
  case BucketSyncState::Full:
    encode_json(name, "full-sync", f);
    break;
  case BucketSyncState::Incremental:
    encode_json(name, "incremental-sync", f);
    break;
  case BucketSyncState::Stopped:
    encode_json(name, "stopped", f);
    break;
  default:
    encode_json(name, "unknown", f);
    break;
  }
}

// 解码对端整桶阶段，未识别的字符串按初始化处理。
void decode_json_obj(BucketSyncState& state, JSONObj *obj)
{
  std::string s;
  decode_json_obj(s, obj);
  if (s == "full-sync") {
    state = BucketSyncState::Full;
  } else if (s == "incremental-sync") {
    state = BucketSyncState::Incremental;
  } else if (s == "stopped") {
    state = BucketSyncState::Stopped;
  } else {
    state = BucketSyncState::Init;
  }
}

// 从对端状态恢复阶段、全量进度和增量代号。
void rgw_bucket_sync_status::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("state", state, obj);
  JSONDecoder::decode_json("full", full, obj);
  // 裁剪侧用此代号判断随附的分片游标属于哪一代。
  JSONDecoder::decode_json("incremental_gen", incremental_gen, obj);
}

// 对外发送整桶进度和代号，分片完成位图不在此处编码。
void rgw_bucket_sync_status::dump(Formatter *f) const
{
  encode_json("state", state, f);
  encode_json("full", full, f);
  encode_json("incremental_gen", incremental_gen, f);
}


// 第二版响应同时携带整桶代信息和对应的分片进度。
void bilog_status_v2::dump(Formatter *f) const
{
  encode_json("sync_status", sync_status, f);
  encode_json("inc_status", inc_status, f);
}

// 对端裁剪流程从同一响应中提取代号与分片数组。
void bilog_status_v2::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("sync_status", sync_status, obj);
  // 分片数组的下标对应源分片号，比较位置前需先对齐代号。
  JSONDecoder::decode_json("inc_status", inc_status, obj);
}
