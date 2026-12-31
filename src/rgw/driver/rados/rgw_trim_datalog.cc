// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <vector>
#include <string>

#include "common/errno.h"

#include "rgw_trim_datalog.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"
#include "rgw_datalog.h"
#include "rgw_data_sync.h"
#include "rgw_zone.h"
#include "rgw_bucket.h"

#include "services/svc_zone.h"

#include <boost/asio/yield.hpp>

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "data trim: ")

namespace {

// 把单个数据日志分片的异步裁剪接入协程完成通知。
class DatalogTrimImplCR : public RGWSimpleCoroutine {
  // 保存发起方的日志上下文供异步完成阶段使用。
  const DoutPrefixProvider *dpp;
  // 借用驱动访问本区域的数据变更日志后端。
  rgw::sal::RadosStore* store;
  // 在请求完成前持有连接协程栈与异步结果的通知器。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
  // 分片号同时对应上层进度数组中的一个位置。
  int shard;
  // 复制本轮为该分片算出的裁剪上界，跨异步等待保留。
  std::string marker;
  // 借用轮询者或单轮调用方的对应分片槽位。
  std::string* last_trim_marker;

 public:
  // 将裁剪目标与可回写的历史位置绑定，二者生命周期不同。
  DatalogTrimImplCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, int shard,
		    const std::string& marker, std::string* last_trim_marker)
  : RGWSimpleCoroutine(store->ctx()), dpp(dpp), store(store), shard(shard),
    marker(marker), last_trim_marker(last_trim_marker) {
    set_description() << "Datalog trim shard=" << shard
		      << " marker=" << marker;
  }

  // 创建唤醒当前栈的通知器后提交请求。
  int send_request(const DoutPrefixProvider *dpp) override {
    set_status() << "sending request";
    cn = stack->create_completion_notifier();
    // Call cannot fail, all errors will be reported through the completion
    // 后端按游标中的代号处理各代日志，完成结果经通知器返回。
    store->svc()->datalog_rados->trim_entries(dpp, shard, marker,
					      cn->completion());
    // 返回零只表示已经发起，实际结果由完成阶段读取。
    return 0;
  }
  // 根据异步返回码决定是否更新下轮用于跳过重复工作的缓存。
  int request_complete() override {
    // 取回后端裁剪的最终状态。
    int r = cn->completion()->get_return_value();
    ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << "(): trim of shard=" << shard
		  << " marker=" << marker << " returned r=" << r << dendl;

    set_status() << "request complete; ret=" << r;
    // 普通成功也直接返回，只有无剩余数据的返回码会进入缓存更新。
    if (r != -ENODATA) {
      return r;
    }
    // nothing left to trim, update last_trim_marker
    // 只向前记住真实游标，最大哨兵若被缓存会挡住后续有限位置。
    if (*last_trim_marker < marker &&
	marker != store->svc()->datalog_rados->max_marker()) {
      *last_trim_marker = marker;
    }
    // 无剩余数据按本次分片处理成功收尾。
    return 0;
  }
};

/// return the marker that it's safe to trim up to
// 选择能与数据日志位置比较的游标，避免混入全量枚举进度。
const std::string& get_stable_marker(const rgw_data_sync_marker& m)
{
  // 全量阶段使用切入增量时的起点，切换后直接读当前增量位置。
  return m.state == m.FullSync ? m.next_step_marker : m.marker;
}

/// populate the container starting with 'dest' with the minimum stable marker
/// of each shard for all of the peers in [first, last)
// 以同一分片的最慢消费位置限制本地可裁剪范围。
template <typename IterIn, typename IterOut>
void take_min_markers(IterIn first, IterIn last, IterOut dest)
{
  // 没有对端时保留调用方预填的最大游标。
  if (first == last) {
    return;
  }
  // 每处理一个对端都从目标数组首槽重新开始。
  for (auto p = first; p != last; ++p) {
    auto m = dest;
    // 依赖回包按相同顺序列出分片，此处按遍历位置而非分片键对齐。
    for (auto &shard : p->sync_markers) {
      // 先把各阶段的进度换成可比较的数据日志位置。
      const auto& stable = get_stable_marker(shard.second);
      // 只收紧分片上界，较快的对端不能越过较慢者的进度。
      if (*m > stable) {
        *m = stable;
      }
      // 每条状态对应下一个槽位，此处没有单独校验回包长度。
      ++m;
    }
  }
}

} // anonymous namespace

// 一轮先并发查询消费方，再按分片向本地日志提交裁剪。
class DataLogTrimCR : public RGWCoroutine {
  using TrimCR = DatalogTrimImplCR;
  // 借用本轮调用者的日志上下文。
  const DoutPrefixProvider *dpp;
  // 从驱动取得区域连接表及本地数据日志服务。
  rgw::sal::RadosStore* store;
  // 所有状态查询共享调用方的网络管理器。
  RGWHTTPManager *http;
  // 本地分片数决定目标数组长度与遍历上限。
  const int num_shards;
  // 向对端查询时将本区域标为数据来源。
  const std::string& zone_id; //< my zone id
  // 每个通知目标独占一份回包，允许乱序完成。
  std::vector<rgw_data_sync_status> peer_status; //< sync status for each peer
  // 所有分片都从后端最大标记开始求最小值。
  std::vector<std::string> min_shard_markers; //< min marker per shard
  // 引用外层保存的进度，单轮结束后仍可用于下一次比较。
  std::vector<std::string>& last_trim; //< last trimmed marker per shard
  // 跨等待保留状态查询阶段收集到的返回码。
  int ret{0};

 public:
  // 按通知目标数预分配响应槽，避免并发请求写入时发生扩容。
  DataLogTrimCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http,
                   int num_shards, std::vector<std::string>& last_trim)
    : RGWCoroutine(store->ctx()), dpp(dpp), store(store), http(http),
      num_shards(num_shards),
      zone_id(store->svc()->zone->get_zone().id),
      peer_status(store->svc()->zone->get_zone_data_notify_to_map().size()),
      min_shard_markers(num_shards,
			std::string(store->svc()->datalog_rados->max_marker())),
      last_trim(last_trim)
  {}

  // 调度本轮状态读取及分片裁剪。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 只有查询阶段通过后才进入裁剪阶段。
int DataLogTrimCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    ldpp_dout(dpp, 10) << "fetching sync status for zone " << zone_id << dendl;
    set_status("fetching sync status");
    yield {
      // query data sync status from each sync peer
      // 请求对端报告从本区域拉取数据的状态。
      rgw_http_param_pair params[] = {
        { "type", "data" },
        { "status", nullptr },
        { "source-zone", zone_id.c_str() },
        { nullptr, nullptr }
      };

      auto p = peer_status.begin();
      // 遍历本区域的数据变更通知目标，每个连接发起一次状态查询。
      for (auto& c : store->svc()->zone->get_zone_data_notify_to_map()) {
        ldpp_dout(dpp, 20) << "query sync status from " << c.first << dendl;
        using StatusCR = RGWReadRESTResourceCR<rgw_data_sync_status>;
        // 在独立栈提交查询，暂不阻塞父栈以便继续发出其他请求。
        spawn(new StatusCR(cct, c.second, http, "/admin/log/", params, &*p),
              false);
        // 下个请求写入不同的响应对象。
        ++p;
      }
    }

    // must get a successful reply from all peers to consider trimming
    ret = 0;
    // 逐个等待子栈完成，遇到非零结果停止正常收集。
    while (ret == 0 && num_spawned() > 0) {
      yield wait_for_child();
      // 回收已完成的查询并取得其返回码。
      collect_next(&ret);
    }
    // 即使已有失败，也先收完其余引用响应数组的子栈。
    drain_all();

    // 任一查询报错就放弃整轮，不能用不完整的进度计算上界。
    if (ret < 0) {
      ldpp_dout(dpp, 4) << "failed to fetch sync status from all peers" << dendl;
      return set_cr_error(ret);
    }

    ldpp_dout(dpp, 10) << "trimming log shards" << dendl;
    set_status("trimming log shards");
    yield {
      // determine the minimum marker for each shard
      // 从本轮所有回包归并出每个分片的稳定位置。
      take_min_markers(peer_status.begin(), peer_status.end(),
                       min_shard_markers.begin());

      // 每个分片独立判断是否需要重新发起裁剪。
      for (int i = 0; i < num_shards; i++) {
        const auto& m = min_shard_markers[i];
        // 目标未超过已缓存的位置时跳过该分片。
        if (m <= last_trim[i]) {
          continue;
        }
        ldpp_dout(dpp, 10) << "trimming log shard " << i
            << " at marker=" << m
            << " last_trim=" << last_trim[i] << dendl;
        // 将子栈加入父栈的等待集合，直接传入各自可回写的槽位。
        spawn(new TrimCR(dpp, store, i, m, &last_trim[i]),
              true);
      }
    }
    // 此处没有逐个汇总裁剪错误，单轮完成不能证明所有进度已更新。
    return set_cr_done();
  }
  return 0;
}

// 直接运行一次对端查询与裁剪，进度存储由调用方提供。
RGWCoroutine* create_admin_data_log_trim_cr(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store,
                                            RGWHTTPManager *http,
                                            int num_shards,
                                            std::vector<std::string>& markers)
{
  return new DataLogTrimCR(dpp, store, http, num_shards, markers);
}

// 用日志池上的限时锁协调多个网关的周期性数据日志裁剪。
class DataLogTrimPollCR : public RGWCoroutine {
  // 保留后台任务的日志上下文。
  const DoutPrefixProvider *dpp;
  // 通过驱动定位日志池和加锁对象。
  rgw::sal::RadosStore* store;
  // 各轮共享网络管理器以查询对端同步状态。
  RGWHTTPManager *http;
  // 轮询期间沿用启动时指定的分片数。
  const int num_shards;
  // 同一间隔控制睡眠时长和以整秒传入的租期。
  const utime_t interval; //< polling interval
  // 固定使用第零代第零分片的对象协调全部分片。
  const std::string lock_oid; //< use first data log shard for lock
  // 每个轮询实例生成一个随机持锁标识，跨轮复用。
  const std::string lock_cookie;
  // 仅在本轮询实例内记忆各分片进度，重建后从空串开始。
  std::vector<std::string> last_trim; //< last trimmed marker per shard

 public:
  // 初始化共享锁的位置、持有者标识和跨轮缓存。
  DataLogTrimPollCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http,
                    int num_shards, utime_t interval)
    : RGWCoroutine(store->ctx()), dpp(dpp), store(store), http(http),
      num_shards(num_shards), interval(interval),
      lock_oid(store->svc()->datalog_rados->get_oid(0, 0)),
      lock_cookie(RGWSimpleRadosLockCR::gen_random_cookie(cct)),
      last_trim(num_shards)
  {}

  // 持续等待、竞争租约并启动单轮裁剪。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 每次尝试都先等待一个周期，失败后也按相同节奏重试。
int DataLogTrimPollCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    for (;;) {
      set_status("sleeping");
      // 向完成管理器登记定时等待，协程栈在后面的让出点阻塞。
      wait(interval);

      // request a 'data_trim' lock that covers the entire wait interval to
      // prevent other gateways from attempting to trim for the duration
      set_status("acquiring trim lock");

      // 在日志池争取覆盖一个间隔的租约，长任务在这里没有续租步骤。
      yield call(new RGWSimpleRadosLockCR(store->svc()->async_processor, store,
                                          rgw_raw_obj(store->svc()->zone->get_zone_params().log_pool, lock_oid),
                                          "data_trim", lock_cookie,
                                          // interval is a small number and unlikely to overflow
                                          // coverity[store_truncates_time_t:SUPPRESS]
                                          interval.sec()));
      // 包括其他网关占锁在内的取锁失败均跳过本轮。
      if (retcode < 0) {
        // if the lock is already held, go back to sleep and try again later
        ldpp_dout(dpp, 4) << "failed to lock " << lock_oid << ", trying again in "
            << interval.sec() << "s" << dendl;
        continue;
      }

      set_status("trimming");
      // 单轮返回后继续轮询，无论成败都让锁自然到期。
      yield call(new DataLogTrimCR(dpp, store, http, num_shards, last_trim));

      // note that the lock is not released. this is intentional, as it avoids
      // duplicating this work in other gateways
    }
  }
  return 0;
}

// 后台线程把返回的轮询协程加入独立的协程栈。
RGWCoroutine* create_data_log_trim_cr(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store,
                                      RGWHTTPManager *http,
                                      int num_shards, utime_t interval)
{
  return new DataLogTrimPollCR(dpp, store, http, num_shards, interval);
}
