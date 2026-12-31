// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/errno.h"

#include "rgw_trim_mdlog.h"
#include "rgw_sync.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"
#include "rgw_zone.h"
#include "services/svc_zone.h"
#include "services/svc_mdlog.h"
#include "services/svc_cls.h"

#include <boost/asio/yield.hpp>

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "meta trim: ")

/// purge all log shards for the given mdlog
// 按周期删除整组日志对象，基类负责限制并发并收齐子协程结果。
class PurgeLogShardsCR : public RGWShardCollectCR {
  // 借用存储驱动发起分片对象删除。
  rgw::sal::RadosStore* const store;
  // 日志服务持有该周期的日志实例，用它生成带周期信息的对象名。
  const RGWMetadataLog* mdlog;
  // 分片编号从零开始，枚举到此数量为止。
  const int num_shards;
  // 固定日志池，每次派发前只替换对象名。
  rgw_raw_obj obj;
  // 记录下一个待派发的编号，已派发的删除可能仍在执行。
  int i{0};

  // 同一周期最多同时执行十六个删除任务。
  static constexpr int max_concurrent = 16;

  // 将单个删除的结果交给基类汇总，允许重试部分完成的周期。
  int handle_result(int r) override {
    // 分片从未创建或已被删掉都满足对象不存在的目标。
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    // 其他负值由基类记下，收齐其余任务后再向上报告。
    if (r < 0) {
      ldout(cct, 4) << "failed to remove mdlog shard: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 绑定一个周期和本地日志池，给基类设置并发上限。
  PurgeLogShardsCR(rgw::sal::RadosStore* store, const RGWMetadataLog* mdlog,
                   const rgw_pool& pool, int num_shards)
    : RGWShardCollectCR(store->ctx(), max_concurrent),
      store(store), mdlog(mdlog), num_shards(num_shards), obj(pool, "")
  {}

  // 每次至多派发一个删除，返回值只表示是否新增了任务。
  bool spawn_next() override {
    // 编号耗尽后让基类转入等待剩余删除完成的阶段。
    if (i == num_shards) {
      return false;
    }
    // 按当前编号生成对象名，立即把派发位置移到下一片。
    mdlog->get_shard_oid(i++, obj.oid);
    // 删除协程按值保存对象地址，下一次派发可复用本地对象。
    spawn(new RGWRadosRemoveCR(store, obj), false);
    return true;
  }
};

// 周期历史游标把域纪元与对应的周期标识及其后继关联起来。
using Cursor = RGWPeriodHistory::Cursor;

/// purge mdlogs from the oldest up to (but not including) the given realm_epoch
// 从本地最老日志周期逐个回收，保留目标纪元及之后的日志。
class PurgePeriodLogsCR : public RGWCoroutine {
  // 两个服务均由存储驱动提供，跨协程挂起点借用。
  struct Svc {
    // 站点服务提供分片对象所在的本地日志池。
    RGWSI_Zone *zone;
    // 日志服务负责解析周期历史并更新最老保留位置。
    RGWSI_MDLog *mdlog;
  } svc;
  // 保存构造时的日志上下文，执行函数另有同名形参。
  const DoutPrefixProvider *dpp;
  // 将本地驱动传给分片删除任务。
  rgw::sal::RadosStore* const store;
  // 构造时缓存元数据管理器，本协程的历史读写实际通过日志服务完成。
  RGWMetadataManager *const metadata;
  // 历史对象重读和写回共用版本跟踪器，不对各分片删除做版本检查。
  RGWObjVersionTracker objv;
  // 当前待删周期，只有历史写回成功才向后移动。
  Cursor cursor;
  // 由主站汇总结果或对端查询结果给出的排他上界。
  epoch_t realm_epoch;
  // 指向上层环境中的进度缓存，记录已完成回收的纪元。
  epoch_t *last_trim_epoch; //< update last trim on success

 public:
  // 接收本轮保留边界和可回写的进度地址，历史起点要在运行时读取。
  PurgePeriodLogsCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, epoch_t realm_epoch, epoch_t *last_trim)
    : RGWCoroutine(store->ctx()), dpp(dpp), store(store), metadata(store->ctl()->meta.mgr),
      realm_epoch(realm_epoch), last_trim_epoch(last_trim) {
    // 取本地站点和日志服务，删除目标始终位于本地。
    svc.zone = store->svc()->zone;
    svc.mdlog = store->svc()->mdlog;
  }

  // 完成时向父协程报告本轮历史推进结果。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 每轮重新定位最老周期，允许从上次只删除了部分分片的位置恢复。
int PurgePeriodLogsCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // read our current oldest log period
    // 同时取得最老周期游标和历史对象版本，等待读取及周期查找结束。
    yield call(svc.mdlog->read_oldest_log_period_cr(dpp, &cursor, &objv));
    // 起点读取或周期查找失败时没有可靠的删除范围。
    if (retcode < 0) {
      return set_cr_error(retcode);
    }
    // 成功返回的游标必须能解析出实际周期。
    ceph_assert(cursor);
    ldpp_dout(dpp, 20) << "oldest log realm_epoch=" << cursor.get_epoch()
        << " period=" << cursor.get_period().get_id() << dendl;

    // trim -up to- the given realm_epoch
    // 严格小于保留边界才整期删除，等于边界时退出。
    while (cursor.get_epoch() < realm_epoch) {
      ldpp_dout(dpp, 4) << "purging log shards for realm_epoch=" << cursor.get_epoch()
          << " period=" << cursor.get_period().get_id() << dendl;
      yield {
        // 按游标中的周期标识选择日志，不能用当前活跃周期替代。
        const auto mdlog = svc.mdlog->get_log(cursor.get_period().get_id());
        // 旧周期的分片仍在本地站点的日志池中删除。
        const auto& pool = svc.zone->get_zone_params().log_pool;
        // 整期删除使用本地配置的分片数，与从站当前周期查询到的数量分开。
        auto num_shards = cct->_conf->rgw_md_log_max_shards;
        // 等待该周期所有分片删除收尾后才能改动历史。
        call(new PurgeLogShardsCR(store, mdlog, pool, num_shards));
      }
      // 即使部分删除已成功，只要汇总失败就保留原历史起点供重试。
      if (retcode < 0) {
        ldpp_dout(dpp, 1) << "failed to remove log shards: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      ldpp_dout(dpp, 10) << "removed log shards for realm_epoch=" << cursor.get_epoch()
          << " period=" << cursor.get_period().get_id() << dendl;

      // update our mdlog history
      // 子协程重读历史并带版本写入后继周期，使其成为新的最老保留周期。
      yield call(svc.mdlog->trim_log_period_cr(dpp, cursor, &objv));
      // 此处仅将历史操作的对象缺失视为可结束，不再推进本地缓存。
      if (retcode == -ENOENT) {
        // must have raced to update mdlog history. return success and allow the
        // winner to continue purging
        ldpp_dout(dpp, 10) << "already removed log shards for realm_epoch=" << cursor.get_epoch()
            << " period=" << cursor.get_period().get_id() << dendl;
        return set_cr_done();
      // 历史已领先时下层可返回取消错误，也会沿此路径上报。
      } else if (retcode < 0) {
        ldpp_dout(dpp, 1) << "failed to remove log shards for realm_epoch="
            << cursor.get_epoch() << " period=" << cursor.get_period().get_id()
            << " with: " << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }

      // 仅在历史写回成功后更新缓存，重复处理不能让已完成纪元倒退。
      if (*last_trim_epoch < cursor.get_epoch()) {
        *last_trim_epoch = cursor.get_epoch();
      }

      // 删除范围止于保留周期之前，历史链上应能找到后继。
      ceph_assert(cursor.has_next()); // get_current() should always come after
      // 转向下一个周期，下一轮仍要比较保留上界。
      cursor.next();
    }
    // 到达边界或起点已足够新时正常结束。
    return set_cr_done();
  }
  return 0;
}

namespace {

// 按站点标识独占持有连接，供各轮状态查询复用。
using connection_map = std::map<std::string, std::unique_ptr<RGWRESTConn>>;

/// construct a RGWRESTConn for each zone in the realm
// 从当前周期的站点组配置构造跨站查询所需的连接表。
template <typename Zonegroups>
connection_map make_peer_connections(rgw::sal::RadosStore* store,
                                     const Zonegroups& zonegroups)
{
  connection_map connections;
  // 遍历所有站点组，保留各组对应的接口名称。
  for (auto& g : zonegroups) {
    // 每个站点使用自己的端点列表，稍后由主站移除自身。
    for (auto& z : g.second.zones) {
      std::unique_ptr<RGWRESTConn> conn{
        new RGWRESTConn(store->ctx(), store, z.first.id, z.second.endpoints, g.second.api_name)};
      // 以站点标识为键把连接所有权转入结果表。
      connections.emplace(z.first.id, std::move(conn));
    }
  }
  return connections;
}

/// return the marker that it's safe to trim up to
// 将全量扫描和增量重放两种进度转换为可比较的日志位置。
const std::string& get_stable_marker(const rgw_meta_sync_marker& m)
{
  // 全量阶段的普通游标用于扫描，切换增量时将从预存的日志位置接续。
  return m.state == m.FullSync ? m.next_step_marker : m.marker;
}

/// comparison operator for take_min_status()
// 同一分片在同一纪元内按日志位置比较，忽略全量扫描本身的顺序。
bool operator<(const rgw_meta_sync_marker& lhs, const rgw_meta_sync_marker& rhs)
{
  // sort by stable marker
  // 对两侧分别选取稳定位置，再按字符串顺序取较早者。
  return get_stable_marker(lhs) < get_stable_marker(rhs);
}

/// populate the status with the minimum stable marker of each shard for any
/// peer whose realm_epoch matches the minimum realm_epoch in the input
// 先取最早纪元，再按分片合并该纪元内各站点的最慢进度，输入可被移走。
template <typename Iter>
int take_min_status(CephContext *cct, Iter first, Iter last,
                    rgw_meta_sync_status *status)
{
  // 没有站点状态就无法推算保留边界。
  if (first == last) {
    return -EINVAL;
  }
  // 以本地配置为准检查每份回复能否参加逐片比较。
  const size_t num_shards = cct->_conf->rgw_md_log_max_shards;

  // 从最大纪元开始，使更早的实际状态能够整体替换结果。
  status->sync_info.realm_epoch = std::numeric_limits<epoch_t>::max();
  // 遍历全部回复，较新纪元的游标不参与较早纪元的比较。
  for (auto p = first; p != last; ++p) {
    // validate peer's shard count
    // 即使该站点进度更快，分片数量不匹配也会使整轮汇总失败。
    if (p->sync_markers.size() != num_shards) {
      ldout(cct, 1) << "take_min_status got peer status with "
          << p->sync_markers.size() << " shards, expected "
          << num_shards << dendl;
      return -EINVAL;
    }
    // 发现更早纪元时，之前合并的分片位置已不属于同一组日志。
    if (p->sync_info.realm_epoch < status->sync_info.realm_epoch) {
      // earlier epoch, take its entire status
      // 整体移入该站点状态，作为新纪元的比较起点。
      *status = std::move(*p);
    // 只有纪元相同才允许逐片比较日志位置。
    } else if (p->sync_info.realm_epoch == status->sync_info.realm_epoch) {
      // same epoch, take any earlier markers
      // 两张有序表按迭代顺序对齐，此处只核对数量，依赖双方分片键一致。
      auto m = status->sync_markers.begin();
      // 每个分片可由不同的慢站点决定裁剪上界。
      for (auto& shard : p->sync_markers) {
        // 比较稳定位置，保留较早位置对应的完整同步状态。
        if (shard.second < m->second) {
          m->second = std::move(shard.second);
        }
        // 两个迭代器同步前进，保持下一个分片的对应关系。
        ++m;
      }
    }
  }
  return 0;
}

// 保存单轮协程借用的环境，后台模式下跨轮复用进度。
struct TrimEnv {
  // 分片派发时沿用调用方的日志上下文。
  const DoutPrefixProvider *dpp;
  // 本地存储驱动提供站点、历史和对象操作。
  rgw::sal::RadosStore* const store;
  // 借用调用方启动的 HTTP 管理器调度跨站请求。
  RGWHTTPManager *const http;
  // 当前周期要遍历的分片数，从站可用主站回复修正。
  int num_shards;
  // 借用本地站点标识，主站据此排除自身。
  const rgw_zone_id& zone;
  // 构造时定位当前周期，后续按此游标判断能否裁剪期内条目。
  Cursor current; //< cursor to current period
  // 零表示尚无已回收纪元记录，持久起点仍以日志历史为准。
  epoch_t last_trim_epoch{0}; //< epoch of last mdlog that was purged

  // 初始化本地身份和周期游标，让两种角色共用同一套周期判断。
  TrimEnv(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http, int num_shards)
    : dpp(dpp), store(store), http(http), num_shards(num_shards),
      zone(store->svc()->zone->zone_id()),
      current(store->svc()->mdlog->get_period_history()->get_current())
  {}
};

// 主站收集各站点状态，按日志标记限制当前周期的裁剪范围。
struct MasterTrimEnv : public TrimEnv {
  // 环境持有远端连接，查询子协程仅借用其中的指针。
  connection_map connections; //< peer connections
  // 每个连接对应一个独立回复位置，按连接表迭代顺序分配。
  std::vector<rgw_meta_sync_status> peer_status; //< sync status for each peer
  /// last trim marker for each shard, only applies to current period's mdlog
  // 以分片号索引上次记录的裁剪位置，空串为初值。
  std::vector<std::string> last_trim_markers;

  // 在派发请求前固定连接集合及两个向量的大小。
  MasterTrimEnv(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http, int num_shards)
    : TrimEnv(dpp, store, http, num_shards),
      last_trim_markers(num_shards)
  {
    // 只从环境绑定的周期读取站点拓扑。
    auto& period = current.get_period();
    // 先构造整个域的连接，再去掉无需远程查询的本地站点。
    connections = make_peer_connections(store, period.get_map().zonegroups);
    connections.erase(zone.id);
    // 按剩余连接数预留回复槽位，异步写入期间无需扩容。
    peer_status.resize(connections.size());
  }
};

// 从站以主站保留的时间范围为依据，单独缓存每片进度。
struct PeerTrimEnv : public TrimEnv {
  /// last trim timestamp for each shard, only applies to current period's mdlog
  // 每片保存上次接受的绝对时间上界，默认从零时间开始。
  std::vector<ceph::real_time> last_trim_timestamps;

  // 先按传入分片数分配时间缓存，等主站回复后再校准。
  PeerTrimEnv(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http, int num_shards)
    : TrimEnv(dpp, store, http, num_shards),
      last_trim_timestamps(num_shards)
  {}

  // 在派发分片任务前同步调整枚举范围和缓存长度。
  void set_num_shards(int num_shards) {
    this->num_shards = num_shards;
    // 调整大小保留重叠下标的旧进度，新分片使用默认时间。
    last_trim_timestamps.resize(num_shards);
  }
};

} // anonymous namespace


/// spawn a trim cr for each shard that needs it, while limiting the number
/// of concurrent shards
// 从主站汇总结果中挑出进度前移的分片，按标记并发裁剪。
class MetaMasterTrimShardCollectCR : public RGWShardCollectCR {
 private:
  // 同时在途的主站分片裁剪任务最多十六个。
  static constexpr int MAX_CONCURRENT_SHARDS = 16;

  // 借用主站环境，完成时可回写对应分片的进度。
  MasterTrimEnv& env;
  // 指向日志服务管理的当前周期日志。
  RGWMetadataLog *mdlog;
  // 跨多次派发保存下一个待检查的分片号。
  int shard_id{0};
  // 复用生成对象名的空间，子协程另存目标名称。
  std::string oid;
  // 借用父协程合并后的状态，直到全部分片任务收齐。
  const rgw_meta_sync_status& sync_status;

  // 把单片裁剪结果归并到本轮收集状态。
  int handle_result(int r) override {
    // 目标分片不存在时没有可删条目，允许继续收集。
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    // 其他错误保留给基类汇总，不撤销已完成分片的进度。
    if (r < 0) {
      ldout(cct, 4) << "failed to trim mdlog shard: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 将期内裁剪绑定到同一份最慢进度和当前周期日志。
  MetaMasterTrimShardCollectCR(MasterTrimEnv& env, RGWMetadataLog *mdlog,
                               const rgw_meta_sync_status& sync_status)
    : RGWShardCollectCR(env.store->ctx(), MAX_CONCURRENT_SHARDS),
      env(env), mdlog(mdlog), sync_status(sync_status)
  {}

  // 允许一次跳过多片，每次最多提交一个实际裁剪任务。
  bool spawn_next() override;
};

// 扫描尚未检查的分片，直到找到可前移的裁剪位置。
bool MetaMasterTrimShardCollectCR::spawn_next()
{
  // 派发位置跨调用保留，跳过的分片本轮不会再次检查。
  while (shard_id < env.num_shards) {
    // 按分片号查合并后的状态，不能把相邻分片的进度当作本片边界。
    auto m = sync_status.sync_markers.find(shard_id);
    // 缺少对应键时跳过该片，避免凭空指定上界。
    if (m == sync_status.sync_markers.end()) {
      shard_id++;
      continue;
    }
    // 按同步阶段选出可用于日志裁剪的标记。
    auto& stable = get_stable_marker(m->second);
    // 取得本片缓存的引用，让子协程在确认后直接更新。
    auto& last_trim = env.last_trim_markers[shard_id];

    // 空标记、重复位置或回退位置都不产生新的裁剪请求。
    if (stable <= last_trim) {
      // already trimmed
      ldpp_dout(env.dpp, 20) << "skipping log shard " << shard_id
          << " at marker=" << stable
          << " last_trim=" << last_trim
          << " realm_epoch=" << sync_status.sync_info.realm_epoch << dendl;
      shard_id++;
      continue;
    }

    // 使用当前周期和本片编号定位本地日志对象。
    mdlog->get_shard_oid(shard_id, oid);

    ldpp_dout(env.dpp, 10) << "trimming log shard " << shard_id
        << " at marker=" << stable
        << " last_trim=" << last_trim
        << " realm_epoch=" << sync_status.sync_info.realm_epoch << dendl;
    // 异步按标记裁剪，完成回调收到无剩余数据且目标非最大哨兵时才前移缓存。
    spawn(new RGWSyncLogTrimCR(env.dpp, env.store, oid, stable, &last_trim), false);
    // 派发后即可检查下一片，完成结果由基类另行回收。
    shard_id++;
    return true;
  }
  // 没有更多可派发的分片，基类仍需等待在途任务。
  return false;
}

/// spawn rest requests to read each peer's sync status
// 并发查询远端元数据同步状态，每个请求写入独立槽位。
class MetaMasterStatusCollectCR : public RGWShardCollectCR {
  // 此处并发上限按远端站点请求数计算。
  static constexpr int MAX_CONCURRENT_SHARDS = 16;

  // 借用环境中的连接、HTTP 管理器和回复数组。
  MasterTrimEnv& env;
  // 指向下一条待查询的远端连接。
  connection_map::iterator c;
  // 与连接迭代器同步前移，指向下一份回复的存放位置。
  std::vector<rgw_meta_sync_status>::iterator s;

  // 归并单个站点查询的返回码，回复内容另由汇总步骤校验。
  int handle_result(int r) override {
    // 查询返回不存在时按成功收集，此处不会补齐分片状态。
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    // 其余负值交给基类记录，其他站点请求仍继续完成。
    if (r < 0) {
      ldout(cct, 4) << "failed to fetch metadata sync status: "
          << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 从两张容器的首项开始建立连接与回复槽位的对应关系。
  explicit MetaMasterStatusCollectCR(MasterTrimEnv& env)
    : RGWShardCollectCR(env.store->ctx(), MAX_CONCURRENT_SHARDS),
      env(env), c(env.connections.begin()), s(env.peer_status.begin())
  {}

  // 每次派发一个站点查询，完成顺序无需与派发顺序一致。
  bool spawn_next() override {
    // 连接耗尽后不再分配回复槽位。
    if (c == env.connections.end()) {
      return false;
    }
    // 请求元数据同步状态，区别于从站读取的日志概况。
    static rgw_http_param_pair params[] = {
      { "type", "metadata" },
      { "status", nullptr },
      { nullptr, nullptr }
    };

    ldout(cct, 20) << "query sync status from " << c->first << dendl;
    // 借用连接表中的对象，环境在请求结束前保持存活。
    auto conn = c->second.get();
    using StatusCR = RGWReadRESTResourceCR<rgw_meta_sync_status>;
    // 将当前槽位的地址交给异步读取协程接收解码结果。
    spawn(new StatusCR(cct, conn, env.http, "/admin/log/", params, &*s),
          false);
    // 派发即推进两个迭代器，后发请求不会覆盖在途请求的槽位。
    ++c;
    ++s;
    return true;
  }
};

// 主站每轮重新汇总远端进度，再决定整期删除和期内裁剪。
class MetaMasterTrimCR : public RGWCoroutine {
  // 轮询环境保留上次裁剪记录，单轮协程只借用它。
  MasterTrimEnv& env;
  // 保存合并结果，供并发分片任务在父协程挂起期间读取。
  rgw_meta_sync_status min_status; //< minimum sync status of all peers
  // 此成员初值为零，子协程通过另一个成员 retcode 返回状态。
  int ret{0};

 public:
  // 为本轮建立独立的汇总结果，复用主站连接。
  explicit MetaMasterTrimCR(MasterTrimEnv& env)
    : RGWCoroutine(env.store->ctx()), env(env)
  {}

  // 向轮询层报告汇总错误，删除和裁剪子任务的错误不向外转发。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 根据最慢站点所在纪元限定本地日志回收范围。
int MetaMasterTrimCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // TODO: detect this and fail before we spawn the trim thread?
    // 无其他站点时直接结束，不推断任何可删除范围。
    if (env.connections.empty()) {
      ldpp_dout(dpp, 4) << "no peers, exiting" << dendl;
      return set_cr_done();
    }

    ldpp_dout(dpp, 10) << "fetching sync status for zone " << env.zone << dendl;
    // query mdlog sync status from peers
    // 等待所有站点查询收尾，回复留在可跨轮复用的数组中。
    yield call(new MetaMasterStatusCollectCR(env));

    // must get a successful reply from all peers to consider trimming
    // 这里检查的是尚未赋值的 ret，没有读取查询协程返回的 retcode。
    if (ret < 0) {
      ldpp_dout(dpp, 4) << "failed to fetch sync status from all peers" << dendl;
      return set_cr_error(ret);
    }

    // determine the minimum epoch and markers
    // 汇总会移走部分回复内容，并检查每份状态的分片数量。
    ret = take_min_status(env.store->ctx(), env.peer_status.begin(),
                          env.peer_status.end(), &min_status);
    // 汇总失败时停止本轮，后台轮询层可提前释放租约。
    if (ret < 0) {
      ldpp_dout(dpp, 4) << "failed to calculate min sync status from peers" << dendl;
      return set_cr_error(ret);
    }
    yield {
      auto store = env.store;
      // 最慢站点所在纪元决定必须保留的第一个周期。
      auto epoch = min_status.sync_info.realm_epoch;
      ldpp_dout(dpp, 4) << "realm epoch min=" << epoch
          << " current=" << env.current.get_epoch()<< dendl;
      // 上次回收纪元与保留边界之间还有空档时才重新检查历史。
      if (epoch > env.last_trim_epoch + 1) {
        // delete any prior mdlog periods
        // 独立派发整期删除并阻塞父栈，仍可在本次让出前派发期内裁剪。
        spawn(new PurgePeriodLogsCR(dpp, store, epoch, &env.last_trim_epoch), true);
      } else {
        ldpp_dout(dpp, 10) << "mdlogs already purged up to realm_epoch "
            << env.last_trim_epoch << dendl;
      }

      // if realm_epoch == current, trim mdlog based on markers
      // 最慢站点仍在旧周期时，不能用它的标记裁剪当前周期。
      if (epoch == env.current.get_epoch()) {
        // 按当前周期标识取得与合并标记匹配的日志。
        auto mdlog = store->svc()->mdlog->get_log(env.current.get_period().get_id());
        // 与旧周期删除可并行，父栈等待已派发的子栈完成。
        spawn(new MetaMasterTrimShardCollectCR(env, mdlog, min_status), true);
      }
    }
    // ignore any errors during purge/trim because we want to hold the lock open
    // 不把子栈错误转为本轮失败，后台租约因此可保留到过期。
    return set_cr_done();
  }
  return 0;
}


/// read the first entry of the master's mdlog shard and trim to that position
// 从站先确定主站仍保留的最早记录，再按时间裁剪本地对应分片。
class MetaPeerTrimShardCR : public RGWCoroutine {
  // 借用收集协程配置的主站连接和异步请求环境。
  RGWMetaSyncEnv& env;
  // 由本地日志服务提供，用于定位实际要裁剪的对象。
  RGWMetadataLog *mdlog;
  // 借用当前周期标识，首查和复查必须针对同一周期。
  const std::string& period_id;
  // 远端查询和本地裁剪使用相同的分片编号。
  const int shard_id;
  // 主站列表为空时暂存分片头中的最后更新时间。
  RGWMetadataLogInfo info;
  // 跨查询保存本轮允许裁剪到的绝对时间。
  ceph::real_time stable; //< safe timestamp to trim, according to master
  // 指向从站环境中本片的缓存，成功或无数据时才回写。
  ceph::real_time *last_trim; //< last trimmed timestamp, updated on trim
  // 暂存主站返回的首条记录，必要时由第二次查询刷新。
  rgw_mdlog_shard_data result; //< result from master's mdlog listing

 public:
  // 绑定同一周期的远端查询参数和本地进度槽位。
  MetaPeerTrimShardCR(RGWMetaSyncEnv& env, RGWMetadataLog *mdlog,
                      const std::string& period_id, int shard_id,
                      ceph::real_time *last_trim)
    : RGWCoroutine(env.store->ctx()), env(env), mdlog(mdlog),
      period_id(period_id), shard_id(shard_id), last_trim(last_trim)
  {}

  // 完成一次边界探测，只有时间前移时才发起本地裁剪。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 分开处理主站有记录、空片和查询间发生写入三种情况。
int MetaPeerTrimShardCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // query master's first mdlog entry for this shard
    // 从空标记开始只取一条，定位主站尚保留的首条日志。
    yield call(create_list_remote_mdlog_shard_cr(&env, period_id, shard_id,
                                                 "", 1, &result));
    // 查询错误不能当作空片，原样交回收集协程。
    if (retcode < 0) {
      ldpp_dout(dpp, 5) << "failed to read first entry from master's mdlog shard "
          << shard_id << " for period " << period_id
          << ": " << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }
    // 首次为空仍可能并发写入，不能据此清空本地日志。
    if (result.entries.empty()) {
      // if there are no mdlog entries, we don't have a timestamp to compare. we
      // can't just trim everything, because there could be racing updates since
      // this empty reply. query the mdlog shard info to read its max timestamp,
      // then retry the listing to make sure it's still empty before trimming to
      // that
      ldpp_dout(dpp, 10) << "empty master mdlog shard " << shard_id
          << ", reading last timestamp from shard info" << dendl;
      // read the mdlog shard info for the last timestamp
      // 读取主站分片头，取得可能用作上界的最后更新时间。
      yield call(create_read_remote_mdlog_shard_info_cr(&env, period_id, shard_id, &info));
      // 缺少可信的分片头时不尝试本地删除。
      if (retcode < 0) {
        ldpp_dout(dpp, 5) << "failed to read info from master's mdlog shard "
            << shard_id << " for period " << period_id
            << ": " << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      // 零时间无法给出有效裁剪位置，本片直接结束。
      if (ceph::real_clock::is_zero(info.last_update)) {
        return set_cr_done(); // nothing to trim
      }
      ldpp_dout(dpp, 10) << "got mdlog shard info with last update="
          << info.last_update << dendl;
      // re-read the master's first mdlog entry to make sure it hasn't changed
      // 读取分片头后再次从头列举，检查刚才的空片判断是否仍成立。
      yield call(create_list_remote_mdlog_shard_cr(&env, period_id, shard_id,
                                                   "", 1, &result));
      // 复查失败时放弃候选时间，保留原有本地进度。
      if (retcode < 0) {
        ldpp_dout(dpp, 5) << "failed to read first entry from master's mdlog shard "
            << shard_id << " for period " << period_id
            << ": " << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      // if the mdlog is still empty, trim to max marker
      // 只有复查仍为空才采用分片头记录的时间。
      if (result.entries.empty()) {
        stable = info.last_update;
      } else {
        // 两次查询间出现记录时，改以实际首条记录为界。
        stable = result.entries.front().timestamp;

        // can only trim -up to- master's first timestamp, so subtract a second.
        // (this is why we use timestamps instead of markers for the peers)
        // 退后一秒作为裁剪上界，保留主站首条记录所在的时间范围。
        stable -= std::chrono::seconds(1);
      }
    } else {
      // 首次查询已有记录时无需读取分片头，同样从首条时间减一秒。
      stable = result.entries.front().timestamp;
      stable -= std::chrono::seconds(1);
    }

    // 上界未超过上次进度时不重复提交本地裁剪。
    if (stable <= *last_trim) {
      ldpp_dout(dpp, 10) << "skipping log shard " << shard_id
          << " at timestamp=" << stable
          << " last_trim=" << *last_trim << dendl;
      return set_cr_done();
    }

    ldpp_dout(dpp, 10) << "trimming log shard " << shard_id
        << " at timestamp=" << stable
        << " last_trim=" << *last_trim << dendl;
    yield {
      std::string oid;
      // 远端仅提供边界，此处生成的是本地分片对象名。
      mdlog->get_shard_oid(shard_id, oid);
      // 起始时间置零并留空两端标记，让请求按时间裁剪到选定上界。
      call(new RGWRadosTimelogTrimCR(dpp, env.store, oid, real_time{}, stable, "", ""));
    }
    // 无数据同样允许记下上界，其他负值返回且不改缓存。
    if (retcode < 0 && retcode != -ENODATA) {
      ldpp_dout(dpp, 1) << "failed to trim mdlog shard " << shard_id
          << ": " << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }
    // 等待本地请求返回后再更新该片下一轮的比较基准。
    *last_trim = stable;
    return set_cr_done();
  }
  return 0;
}

// 为从站当前周期的分片共享主站查询环境，分别收集裁剪结果。
class MetaPeerTrimShardCollectCR : public RGWShardCollectCR {
  // 限制同时探测和裁剪的分片任务数为十六。
  static constexpr int MAX_CONCURRENT_SHARDS = 16;

  // 借用从站环境中的分片数和各片时间缓存。
  PeerTrimEnv& env;
  // 所有任务从同一本地周期日志生成各自的对象名。
  RGWMetadataLog *mdlog;
  // 主站查询使用本地当前周期的标识。
  const std::string& period_id;
  // 由收集协程持有，供所有子任务跨挂起点借用。
  RGWMetaSyncEnv meta_env; //< for RGWListRemoteMDLogShardCR
  // 从零开始记录下一片的派发位置。
  int shard_id{0};

  // 统一收集远端探测或本地裁剪返回的分片结果。
  int handle_result(int r) override {
    // 任一阶段上报对象不存在都在这里忽略，不补写时间缓存。
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    // 其余失败由基类记入汇总结果，已成功的分片不回滚。
    if (r < 0) {
      ldout(cct, 4) << "failed to trim mdlog shard: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 固定当前周期，初始化子任务共用的远端访问环境。
  MetaPeerTrimShardCollectCR(PeerTrimEnv& env, RGWMetadataLog *mdlog)
    : RGWShardCollectCR(env.store->ctx(), MAX_CONCURRENT_SHARDS),
      env(env), mdlog(mdlog), period_id(env.current.get_period().get_id())
  {
    // 使用元数据主站连接和现有 HTTP 管理器，查询日志无需参与同步竞价。
    meta_env.init(env.dpp, cct, env.store, env.store->svc()->zone->get_master_conn(),
                  env.store->svc()->async_processor, env.http, nullptr,
                  env.store->getRados()->get_sync_tracer());
  }

  // 每次为下一片创建一个探测及裁剪任务。
  bool spawn_next() override;
};

// 按主站报告的分片范围派发，进度地址与任务编号一一对应。
bool MetaPeerTrimShardCollectCR::spawn_next()
{
  // 所有分片都已派发时交回基类等待剩余结果。
  if (shard_id >= env.num_shards) {
    return false;
  }
  // 取得固定槽位，所有子任务结束前不能调整时间数组大小。
  auto& last_trim = env.last_trim_timestamps[shard_id];
  // 子协程借用公共环境和本片进度地址，基类负责等待完成。
  spawn(new MetaPeerTrimShardCR(meta_env, mdlog, period_id, shard_id, &last_trim),
        false);
  // 提交后立即推进编号，下一片可与本片并发探测。
  shard_id++;
  return true;
}

// 从站每轮以主站最老保留周期为依据回收本地日志。
class MetaPeerTrimCR : public RGWCoroutine {
  // 跨轮保留本地已清理的纪元和各片时间。
  PeerTrimEnv& env;
  // 保存主站返回的最老日志纪元与分片数量。
  rgw_mdlog_info mdlog_info; //< master's mdlog info

 public:
  // 绑定从站环境，主站日志概况由本轮单独读取。
  explicit MetaPeerTrimCR(PeerTrimEnv& env) : RGWCoroutine(env.store->ctx()), env(env) {}

  // 主站概况查询失败会上报，后续回收错误留待下轮处理。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 先核对主站历史，再依次执行整期删除和当前周期裁剪。
int MetaPeerTrimCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    ldpp_dout(dpp, 10) << "fetching master mdlog info" << dendl;
    yield {
      // query mdlog_info from master for oldest_log_period
      // 只指定元数据类型以查询日志概况，不请求各片同步状态。
      rgw_http_param_pair params[] = {
        { "type", "metadata" },
        { nullptr, nullptr }
      };

      using LogInfoCR = RGWReadRESTResourceCR<rgw_mdlog_info>;
      // 从主站管理接口读取最老保留周期，等待解码到本轮成员中。
      call(new LogInfoCR(cct, env.store->svc()->zone->get_master_conn(), env.http,
                         "/admin/log/", params, &mdlog_info));
    }
    // 查询失败时没有可信边界，返回错误让轮询层尝试解锁。
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "failed to read mdlog info from master" << dendl;
      return set_cr_error(retcode);
    }
    // use master's shard count instead
    // 在任何分片任务取得缓存引用前按主站数量调整数组。
    env.set_num_shards(mdlog_info.num_shards);

    // 只有保留边界之前还可能有未删周期时才启动整期回收。
    if (mdlog_info.realm_epoch > env.last_trim_epoch + 1) {
      // delete any prior mdlog periods
      // 等待历史回收结束，再判断当前周期，后续不检查本次删除返回码。
      yield call(new PurgePeriodLogsCR(dpp, env.store, mdlog_info.realm_epoch,
                                       &env.last_trim_epoch));
    } else {
      ldpp_dout(dpp, 10) << "mdlogs already purged through realm_epoch "
          << env.last_trim_epoch << dendl;
    }

    // if realm_epoch == current, trim mdlog based on master's markers
    // 主站最老保留周期与本地当前周期一致时才按片比较时间。
    if (mdlog_info.realm_epoch == env.current.get_epoch()) {
      yield {
        // 从本地服务取得当前日志，供子协程生成裁剪目标。
        auto mdlog = env.store->svc()->mdlog->get_log(env.current.get_period().get_id());
        // 等待所有分片探测和本地请求完成，保留各自已更新的进度。
        call(new MetaPeerTrimShardCollectCR(env, mdlog));
        // ignore any errors during purge/trim because we want to hold the lock open
      }
    }
    // 即使回收子任务报错也按本轮完成返回，后台不会因此提前解锁。
    return set_cr_done();
  }
  return 0;
}

// 用本地日志历史对象上的限时锁协调多个网关的后台裁剪。
class MetaTrimPollCR : public RGWCoroutine {
  // 借用存储驱动和异步处理器提交加锁与解锁请求。
  rgw::sal::RadosStore* const store;
  // 轮询等待使用完整时间间隔，锁时长只取其中的整秒数。
  const utime_t interval; //< polling interval
  // 同一站点的轮询者在日志池的历史对象上竞争。
  const rgw_raw_obj obj;
  // 裁剪租约使用固定锁名，与同步分片锁相互独立。
  const std::string name{"meta_trim"}; //< lock name
  // 每个轮询实例生成一个随机标识，加锁和主动解锁使用同一值。
  const std::string cookie;

 protected:
  /// allocate the coroutine to run within the lease
  // 由站点角色决定取得租约后运行哪一种单轮协程。
  virtual RGWCoroutine* alloc_cr() = 0;

 public:
  // 构造时固定租约目标和持有者标识，后续各轮复用。
  MetaTrimPollCR(rgw::sal::RadosStore* store, utime_t interval)
    : RGWCoroutine(store->ctx()), store(store), interval(interval),
      obj(store->svc()->zone->get_zone_params().log_pool, RGWMetadataLogHistory::oid),
      cookie(RGWSimpleRadosLockCR::gen_random_cookie(cct))
  {}

  // 循环安排等待和取锁，只有成功取得租约才运行单轮任务。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 按轮询间隔竞争裁剪机会，成功轮次依靠租约自然过期。
int MetaTrimPollCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 每轮重新竞争，前一轮成功不赋予下一轮所有权。
    for (;;) {
      set_status("sleeping");
      // 在协程栈登记定时等待，此处没有单独的让出语句。
      wait(interval);

      // prevent others from trimming for our entire wait interval
      set_status("acquiring trim lock");

      // 提交限时锁请求并等待结果，此处没有为长时间裁剪启动续租。
      yield call(new RGWSimpleRadosLockCR(store->svc()->async_processor, store,
                                          obj, name, cookie, 
                                          // interval is a small number and unlikely to overflow
                                          // coverity[store_truncates_time_t:SUPPRESS]
                                          interval.sec()));
      // 取锁失败跳过本轮，未取得锁时无需发起解锁。
      if (retcode < 0) {
        ldout(cct, 4) << "failed to lock: " << cpp_strerror(retcode) << dendl;
        continue;
      }

      set_status("trimming");
      // 按角色新建单轮协程，等它返回后决定是否提前释放锁。
      yield call(alloc_cr());

      // 只有单轮协程向外报告的负值才会触发主动解锁。
      if (retcode < 0) {
        // on errors, unlock so other gateways can try
        set_status("unlocking");
        // 按原对象、锁名及持有者标识解锁，返回后无论结果如何都进入下一轮。
        yield call(new RGWSimpleRadosUnlockCR(store->svc()->async_processor, store,
                                              obj, name, cookie));
      }
    }
  }
  return 0;
}

// 主站轮询器让多轮查询共用站点连接和裁剪进度。
class MetaMasterTrimPollCR : public MetaTrimPollCR  {
  // 环境比单轮协程存活更久，分片完成时可直接更新缓存。
  MasterTrimEnv env; //< trim state to share between calls
  // 每次取得锁后重新计算最慢进度。
  RGWCoroutine* alloc_cr() override {
    return new MetaMasterTrimCR(env);
  }
 public:
  // 用同一存储驱动初始化租约目标和主站连接环境。
  MetaMasterTrimPollCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http,
                       int num_shards, utime_t interval)
    : MetaTrimPollCR(store, interval),
      env(dpp, store, http, num_shards)
  {}
};

// 从站轮询器在多轮主站查询之间保留本地时间进度。
class MetaPeerTrimPollCR : public MetaTrimPollCR {
  // 轮询实例拥有缓存，单轮结束不会清空已完成的分片时间。
  PeerTrimEnv env; //< trim state to share between calls
  // 每次取得锁后都重新读取主站日志概况。
  RGWCoroutine* alloc_cr() override {
    return new MetaPeerTrimCR(env);
  }
 public:
  // 以传入数量初始化分片缓存，实际派发前由主站信息校正。
  MetaPeerTrimPollCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http,
                     int num_shards, utime_t interval)
    : MetaTrimPollCR(store, interval),
      env(dpp, store, http, num_shards)
  {}
};

namespace {
// 创建裁剪任务前检查当前周期的端点配置，返回所有站点的检查结果。
bool sanity_check_endpoints(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store) {
  // 初始允许裁剪，发现缺少端点的站点后不再恢复为真。
  bool retval = true;
  // 按本地周期历史的当前位置取得待检查的拓扑。
  auto current = store->svc()->mdlog->get_period_history()->get_current();
  const auto& period = current.get_period();
  // 检查所有站点组，避免只验证本地组而遗漏远端。
  for (const auto& [_, zonegroup] : period.get_map().zonegroups) {
    // 组级端点缺失只发出警告，不改变最终返回值。
    if (zonegroup.endpoints.empty()) {
      ldpp_dout(dpp, -1)
	<< __PRETTY_FUNCTION__ << ":" << __LINE__
	<< " WARNING: Cluster is misconfigured! "
	<< " Zonegroup " << zonegroup.get_name()
	<< " (" << zonegroup.get_id() << ") in Realm id ( "
  << period.get_realm() << ") "
	<< " has no endpoints!" << dendl;
    }
    // 逐站检查实际用于远端连接的端点列表，包括本地站点。
    for (const auto& [_, zone] : zonegroup.zones) {
      // 任一站点没有端点都会阻止创建裁剪任务。
      if (zone.endpoints.empty()) {
	ldpp_dout(dpp, -1)
	  << __PRETTY_FUNCTION__ << ":" << __LINE__
	  << " ERROR: Cluster is misconfigured! "
	  << " Zone " << zone.name << " (" << zone.id << ") in Zonegroup "
	  << zonegroup.get_name() << " ( " << zonegroup.get_id()
	  << ") in Realm id ( " << period.get_realm() << ") "
	  << " has no endpoints! Trimming is impossible." << dendl;
	// 记下失败后继续扫描，以便一次报告其他缺失项。
	retval = false;
      }
    }
  }
  return retval;
}
}

// 后台线程通过该工厂取得按角色运行的长期轮询协程。
RGWCoroutine* create_meta_log_trim_cr(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http,
                                      int num_shards, utime_t interval)
{
  // 端点检查失败返回空指针，后台线程据此停止启动裁剪任务。
  if (!sanity_check_endpoints(dpp, store)) {
    ldpp_dout(dpp, -1)
      << __PRETTY_FUNCTION__ << ":" << __LINE__
      << " ERROR: Cluster is misconfigured! Refusing to trim." << dendl;
      return nullptr;
  }
  // 元数据主站负责汇总其他站点的同步进度。
  if (store->svc()->zone->is_meta_master()) {
    return new MetaMasterTrimPollCR(dpp, store, http, num_shards, interval);
  }
  // 其余站点按主站的保留范围裁剪本地日志。
  return new MetaPeerTrimPollCR(dpp, store, http, num_shards, interval);
}


// 管理命令没有常驻轮询器，由单次任务自身持有主站环境。
struct MetaMasterAdminTrimCR : private MasterTrimEnv, public MetaMasterTrimCR {
  // 先构造环境基类，再将其引用交给主站单轮协程。
  MetaMasterAdminTrimCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http, int num_shards)
    : MasterTrimEnv(dpp, store, http, num_shards),
      MetaMasterTrimCR(*static_cast<MasterTrimEnv*>(this))
  {}
};

// 从站管理任务同样自行持有查询环境和时间缓存。
struct MetaPeerAdminTrimCR : private PeerTrimEnv, public MetaPeerTrimCR {
  // 让环境先于单轮协程构造，并在协程基类析构后才释放。
  MetaPeerAdminTrimCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store, RGWHTTPManager *http, int num_shards)
    : PeerTrimEnv(dpp, store, http, num_shards),
      MetaPeerTrimCR(*static_cast<PeerTrimEnv*>(this))
  {}
};

// 管理命令直接调度一次裁剪，不经过后台定时等待和取锁。
RGWCoroutine* create_admin_meta_log_trim_cr(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* store,
                                            RGWHTTPManager *http,
                                            int num_shards)
{
  // 复用后台端点检查，失败时由命令调用方处理空指针。
  if (!sanity_check_endpoints(dpp, store)) {
    ldpp_dout(dpp, -1)
      << __PRETTY_FUNCTION__ << ":" << __LINE__
      << " ERROR: Cluster is misconfigured! Refusing to trim." << dendl;
      return nullptr;
  }
  // 主站单次任务仍需汇总其他站点的同步位置。
  if (store->svc()->zone->is_meta_master()) {
    return new MetaMasterAdminTrimCR(dpp, store, http, num_shards);
  }
  // 从站单次任务根据主站概况和各片首条记录计算边界。
  return new MetaPeerAdminTrimCR(dpp, store, http, num_shards);
}
