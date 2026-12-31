// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd.h"

#include <sys/utsname.h>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <random>
#include <ranges>

#include <boost/iterator/counting_iterator.hpp>
#include <boost/range/join.hpp>
#include <fmt/format.h>
#include <fmt/os.h>
#include <fmt/ostream.h>
#include <fmt/ranges.h>
#include <seastar/util/defer.hh>
#include <seastar/core/timer.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include "common/pick_address.h"
#include "crimson/common/failsafe_full_ratio.h"
#include "include/util.h"
#include "include/utime_fmt.h"
#include "include/uuid_fmt.h"

#include "messages/MCommand.h"
#include "messages/MMonGetPurgedSnaps.h"
#include "messages/MMonGetPurgedSnapsReply.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDFull.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDPeeringOp.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDPGRemove.h"
#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDScrub2.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "messages/MOSDPGPCT.h"
#include "messages/MPGStats.h"

#include "os/Transaction.h"
#include "osd/ClassHandler.h"
#include "osd/OSDCap.h"
#include "osd/PGPeeringEvent.h"
#include "osd/PeeringState.h"

#include "crimson/admin/osd_admin.h"
#include "crimson/admin/pg_commands.h"
#include "crimson/common/buffer_io.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/mon/MonClient.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Messenger.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"
#include "crimson/osd/heartbeat.h"
#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/osd_meta.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/watch.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/pg_meta.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_operations/ecrep_request.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/osd_operations/pgpct_request.h"
#include "crimson/osd/osd_operations/pg_advance_map.h"
#include "crimson/osd/osd_operations/recovery_subrequest.h"
#include "crimson/osd/osd_operations/replicated_request.h"
#include "crimson/osd/osd_operations/replicated_request_reply.h"
#include "crimson/osd/osd_operations/scrub_events.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/crush/CrushLocation.h"

SET_SUBSYS(osd);

namespace {
  static constexpr int TICK_INTERVAL = 1;
  static constexpr int TRIM_QLENGTHS_UPDATE_PERIOD = 5;
}

using std::make_unique;
using std::map;
using std::pair;
using std::string;
using std::unique_ptr;
using std::vector;

using crimson::common::local_conf;
using crimson::os::FuturizedStore;
namespace purged_snaps = ceph::osd::purged_snaps;

using namespace std::string_literals;

namespace crimson::osd {

// 在主核组装进程级服务，具体 PG 的执行位置由分片管理器决定。
OSD::OSD(int id, uint32_t nonce,
	 seastar::abort_source& abort_source,
         crimson::os::FuturizedStore& store,
         crimson::net::MessengerRef cluster_msgr,
         crimson::net::MessengerRef public_msgr,
         crimson::net::MessengerRef hb_front_msgr,
         crimson::net::MessengerRef hb_back_msgr)
  : whoami{id},
    nonce{nonce},
    // 借用主循环的退出源，收到销毁决定时通过它请求退出。
    abort_source{abort_source},
    // do this in background
    // 周期回调发起信标发送，不在定时器里等待监视器回应。
    beacon_timer{[this] { (void)send_beacon(); }},
    cluster_msgr{cluster_msgr},
    public_msgr{public_msgr},
    hb_front_msgr{hb_front_msgr},
    hb_back_msgr{hb_back_msgr},
    // 监视器和管理器客户端共用公网通信入口。
    monc{new crimson::mon::Client{*public_msgr, *this}},
    mgrc{new crimson::mgr::Client{
      *public_msgr,
      *this,
      // one lambda to perf-query them all
      // 将管理器下发的动态查询分发到持有 PG 的各核。
      [this](const ConfigPayload &config_payload) {
	return set_perf_queries(config_payload);
      },
      // one lambda to help _send_report() report them all
      [this] {
	return get_perf_reports();
      },
      // one lambda to log-warn if pg stats report is stuck
      [this](uint32_t skips) {
	clog->warn() << fmt::format(
	  "pg stats report stuck for ~{}s, store may be overloaded",
	  skips * 5);
      }
    }},
    store{store},
    // 管理器引用单例、各核服务和映射表，实际启动留给启动协程。
    pg_shard_manager{osd_singleton_state,
                     shard_services,
                     pg_to_shard_mappings},
    // do this in background -- continuation rearms timer when complete
    tick_timer{[this] {
      // 先刷新心跳对端，成功回调中才安排本轮其余工作。
      std::ignore = update_heartbeat_peers(
      ).then([this] {
	// 异步采集容量，本轮定时器重置无需等采样完成。
	update_stats();
	check_debug_levels();
        // 分别检查缺失的清理记录和需要重扫的快照映射。
        maybe_get_purged_snaps();
        maybe_scrub_purged_snaps();
        mgrc->update_daemon_health(get_health_metrics());
	// 按经过的轮数降低全 PG 汇总频率。
	if (++trim_queue_length_countdown >= TRIM_QLENGTHS_UPDATE_PERIOD) {
	  trim_queue_length_countdown = 0;
	  // 异步跨核求和，后续使用者在完成前仍读到上次总数。
	  std::ignore = pg_shard_manager.calc_snap_trim_queue_total(
	  ).then([this](uint64_t total) {
	    LOG_PREFIX(OSD::tick);
	    snap_trim_queue_total = total;
	    DEBUG("snap_trim_queue_total: {}", total);
	  });
	}
	// 从本轮回调结束处按秒重新计时，避免重叠刷新心跳列表。
	tick_timer.arm(
	  std::chrono::seconds(TICK_INTERVAL));
      });
    }},
    asok{seastar::make_lw_shared<crimson::admin::AdminSocket>()},
    log_client(cluster_msgr.get(), LogClient::NO_FLAGS),
    clog(log_client.create_channel())
{
  LOG_PREFIX(OSD::OSD);
  DEBUG("");
  // 进程级状态只在主核构造，收包核则可能不同。
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);

  // Register as config observer to handle config changes
  // 配置代理借用本对象，析构时须解除登记。
  crimson::common::local_conf().add_observer(this);

  // 两条业务网络和两条心跳网络都要接入双向认证。
  for (auto msgr : {std::ref(cluster_msgr), std::ref(public_msgr),
                    std::ref(hb_front_msgr), std::ref(hb_back_msgr)}) {
    msgr.get()->set_auth_server(monc.get());
    msgr.get()->set_auth_client(monc.get());
  }

  // 仅在配置要求预加载时尝试打开全部对象类。
  if (local_conf()->osd_open_classes_on_start) {
    const int r = ClassHandler::get_instance().open_all_classes();
    // 部分类加载失败只告警，继续完成服务初始化。
    if (r) {
      WARN("warning: got an error loading one or more classes: {}",
	   cpp_strerror(r));
    }
  }
  INFO("nonce is {}", nonce);
  // 将集群日志交给监视器客户端发送。
  monc->set_log_client(&log_client);
  clog->set_log_to_monitors(true);
}

// 在成员失效前撤销配置变更回调。
OSD::~OSD()
{
  // Balances the add_observer() in the constructor: the config proxy keeps a
  // raw pointer to the observer, so leaving it registered lets a later config
  // change dereference a destroyed OSD.
  crimson::common::local_conf().remove_observer(this);
}

namespace {
// Initial features in new superblock.
// Features here are also automatically upgraded
// 构造新超级块的磁盘兼容性声明，区别于连接协商的协议特性。
CompatSet get_osd_initial_compat_set()
{
  // 兼容和只读兼容集合初始为空，以下要求全部列为不兼容特性。
  CompatSet::FeatureSet ceph_osd_feature_compat;
  CompatSet::FeatureSet ceph_osd_feature_ro_compat;
  CompatSet::FeatureSet ceph_osd_feature_incompat;
  // 读取方必须理解基础布局、PG 信息及对象定位等早期格式。
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_BASE);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_PGINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_OLOC);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEC);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_CATEGORIES);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_HOBJECTPOOL);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_BIGINFO);
  // 声明持久化 PG 信息、日志和快照索引所需的格式。
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEVELDBINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEVELDBLOG);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_SNAPMAPPER);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_HINTS);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_PGMETA);
  // 补齐缺失对象记录、快速信息和恢复删除语义。
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_MISSING);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_FASTINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_RECOVERY_DELETES);
  // 按可兼容、只读兼容、不兼容的顺序封装三组标记。
  return CompatSet(ceph_osd_feature_compat,
                   ceph_osd_feature_ro_compat,
                   ceph_osd_feature_incompat);
}
}

// 正常启动只打开既有集合，供后续恢复超级块和地图。
seastar::future<> OSD::open_meta_coll()
{
  LOG_PREFIX(OSD::open_meta_coll);
  // 注册元数据句柄需要访问主核单例。
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  DEBUG("opening metadata collection");   
  // 从分片存储异步取得专用集合，等打开完成再登记。
  return store.get_sharded_store().open_collection(
    coll_t::meta()
  ).then([this, FNAME](auto ch) {
    DEBUG("registering metadata collection");    
    // 同时保存后端索引对应的访问入口，供后续元数据操作使用。
    pg_shard_manager.init_meta_coll(ch, store.get_backend_store(META_STORE_INDEX));
    return seastar::now();
  });
}

// 将管理器下发的查询配置同步到每个 PG 所在的核。
seastar::future<> OSD::set_perf_queries(const ConfigPayload &config_payload) {
  LOG_PREFIX(OSD::set_perf_queries);
  // 从通用载荷取得 OSD 查询及每项的报告限制。
  const OSDConfigPayload &osd_config_payload =
    std::get<OSDConfigPayload>(config_payload);
  const std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> &queries =
    osd_config_payload.config;
  DEBUG("setting {} queries", queries.size());

  std::list<OSDPerfMetricQuery> supported_queries;
  // 逐项筛出具有分组键的查询，空描述不会安装到 PG。
  for (auto &it : queries) {
    auto &query = it.first;
    if (!query.key_descriptor.empty()) {
      supported_queries.push_back(query);
    }
  }
  if (supported_queries.size() < queries.size()) {
    DEBUG("{} unsupported queries", queries.size() - supported_queries.size());
  }

  // 按值携带配置跨核调用，返回的等待句柄覆盖所有分片。
  return shard_services.invoke_on_all(
    [supported_queries, queries](auto &local_service) {
    auto &pgs = local_service.local_state.pg_map.get_pgs();
    // 本核保存可执行查询和原始限制表，二者的条目数可能不同。
    local_service.local_state.m_perf_queries = supported_queries;
    local_service.local_state.m_perf_limits = queries;
    // 同步更新当前已存在的 PG，空列表也能撤销旧查询。
    for (auto &[id, pg] : pgs) {
      pg->set_dynamic_perf_stats_queries(supported_queries);
    }
  });
}

seastar::future<MetricPayload> OSD::get_perf_reports() {
  LOG_PREFIX(OSD::get_perf_reports);
  OSDMetricPayload payload;
  std::map<OSDPerfMetricQuery, OSDPerfMetricReport> &reports = payload.report;

  auto dps = co_await shard_services.map_reduce0(
    [FNAME](auto &local_service) {
      auto &pgs = local_service.local_state.pg_map.get_pgs();
      auto &m_perf_queries = local_service.local_state.m_perf_queries;
      DynamicPerfStats dps;
      for (auto &[id, pg] : pgs) {
	// m_perf_queries can be modified only in set_perf_queries by mgr client
	// request, and it is protected by by mgr client's lock, which is held
	// when set_perf_queries/get_perf_reports are called, so we may not hold
	// m_perf_queries_lock here.
	DynamicPerfStats pg_dps(m_perf_queries);
	pg->get_dynamic_perf_stats(&pg_dps);
	dps.merge(pg_dps);
	DEBUG("reporting for pg {}", pg->get_pgid());
      }
      return dps;
    },
    DynamicPerfStats(shard_services.local().local_state.m_perf_queries),
    [](auto left, auto right) {
      left.merge(right);
      return left;
    });

  dps.add_to_reports(shard_services.local().local_state.m_perf_limits, &reports);
  DEBUG("reports for {} queries", reports.size());

  co_return payload;
}

// 初始化时允许集合缺失，先取得句柄再由超级块事务建集合。
seastar::future<OSDMeta> OSD::open_or_create_meta_coll(FuturizedStore &store)
{
  LOG_PREFIX(OSD::open_or_create_meta_coll); 
  DEBUG("");
  // 先查已有集合，重复初始化仍需读取旧身份。
  return store.get_sharded_store().open_collection(coll_t::meta()).then([&store, FNAME](auto ch) {
    // 仅在没有句柄时请求准备新集合。
    if (!ch) {
      DEBUG("creating new metadata collection");
      return store.get_sharded_store().create_new_collection(
	coll_t::meta()
      ).then([&store](auto ch) {
	// 将新句柄与元数据后端配对，尚未提交建集合事务。
	return OSDMeta(ch, store.get_backend_store(META_STORE_INDEX));
      });
    } else {
      DEBUG("meta collection already exists");
      // 已有集合直接交给同一套超级块校验流程。
      return seastar::make_ready_future<OSDMeta>(ch, store.get_backend_store(META_STORE_INDEX));
    }
  });
}

namespace {

/// Fail a --mkfs step with a plain error exit rather than an abort.
///
/// mkfs is a one-shot tool invocation, and its failures are overwhelmingly
/// environmental: no space for the backing device files, wrong permissions
/// on osd_data, a path that is not there. Aborting turns every one of those
/// into a SIGABRT plus a core dump, which buries the single line that says
/// what actually went wrong. Throwing instead lets main() report the error
/// and exit non-zero.
// 将存储错误连同失败步骤传回初始化协程，便于统一收尾。
auto mkfs_step_failed(std::string what)
{
  return crimson::stateful_ec::handle(
    [what = std::move(what)](const std::error_code &ec) {
      LOG_PREFIX(OSD::mkfs);
      auto osd_data = local_conf().get_val<std::string>("osd_data");
      ERROR("{} in {}: {}", what, osd_data, ec.message());
      // 保留原错误码并附上数据目录，调用方可以正常退出。
      return seastar::make_exception_future<>(
        std::system_error(ec, fmt::format("{} in {}", what, osd_data)));
    });
}

}

// 初始化存储和 OSD 身份，记录首个失败并按已完成阶段清理。
seastar::future<> OSD::mkfs(
  FuturizedStore &store,
  unsigned whoami,
  uuid_d osd_uuid,
  uuid_d cluster_fsid,
  std::string osdspec_affinity)
{
  LOG_PREFIX(OSD::mkfs);
  DEBUG("starting store mkfs");
  // 启动分片成功后，后续失败也必须停止这些分片。
  co_await store.start();

  // Every exit past start() must go through stop(): destroying a started
  // seastar::sharded<> asserts, which would turn the error exit back into
  // an abort.
  // 只有完整挂载且尚未开始卸载才允许补做卸载。
  bool mounted = false;
  std::exception_ptr failure;
  try {
    DEBUG("calling store mkfs");
    // 用设备身份创建存储，失败时跳过挂载。
    co_await store.mkfs(osd_uuid).handle_error(
      mkfs_step_failed("error creating empty object store")
    );

    DEBUG("mounting store mkfs");
    // 挂载成功后才能打开元数据集合。
    co_await store.mount().handle_error(
      mkfs_step_failed("error mounting object store")
    );
    // set only once the whole mount succeeded, and cleared before umount():
    // SeaStore::umount() closes every device unconditionally, and closing a
    // seastar::file that was never opened (or was already closed) dereferences
    // a null impl. stop() alone is safe after a partial mount or umount; the
    // destructors close whatever is still open.
    mounted = true;

    {
      // 将集合引用限制在写超级块阶段，卸载前释放。
      auto meta_coll = co_await open_or_create_meta_coll(store);

      OSDSuperblock superblock;
      // 分开记录集群身份、存储实际返回的设备身份和逻辑编号。
      superblock.cluster_fsid = cluster_fsid;
      superblock.osd_fsid = store.get_fsid();
      superblock.whoami = whoami;
      // 新建时声明读取磁盘布局必须支持的特性。
      superblock.compat_features = get_osd_initial_compat_set();
      // 等待已有身份验证或首次建集合事务完成。
      co_await _write_superblock(
        store, std::move(meta_coll), std::move(superblock));
    }

    // 在超级块之外依次写入供启动识别的集群、格式和编号信息。
    co_await store.write_meta("ceph_fsid", cluster_fsid.to_string());

    co_await store.write_meta("magic", CEPH_OSD_ONDISK_MAGIC);

    co_await store.write_meta("whoami", std::to_string(whoami));

    // 按配置选择直接提供的密钥或密钥文件。
    co_await _write_key_meta(store);

    // 保存该 OSD 关联的规格标识。
    co_await store.write_meta("osdspec_affinity", osdspec_affinity);

    // 先前元数据写入返回后才写就绪标记，卸载仍可能失败。
    co_await store.write_meta("ready", "ready");

    INFO("created object store {} for osd.{} fsid {}\n",
         local_conf().get_val<std::string>("osd_data"),
         whoami, cluster_fsid);
    // 先撤销补偿卸载资格，避免卸载自身失败时重复关闭设备。
    mounted = false;
    co_await store.umount();
  } catch (...) {
    // 跨越异步清理保存最先抛出的异常。
    failure = std::current_exception();
  }

  // 只为完整挂载后中途失败的路径补卸载，次生错误只记录。
  if (failure && mounted) {
    co_await store.umount().handle_exception([FNAME](auto ep) {
      ERROR("umount after a failed mkfs also failed: {}", ep);
    });
  }
  // 无论前面是否挂载成功都等待存储分片停止。
  co_await store.stop().handle_exception([FNAME, failure](auto ep) {
    // 若此前没有错误，停止失败本身就是本次初始化的失败。
    if (!failure) {
      return seastar::make_exception_future<>(ep);
    }
    // keep the original error: it is the one the operator needs to see
    ERROR("stop after a failed mkfs also failed: {}", ep);
    return seastar::make_ready_future<>();
  });
  // 清理结束后把最初的失败交回上层。
  if (failure) {
    std::rethrow_exception(failure);
  }
}

// 先核验已有超级块，只有读取明确返回不存在才创建。
seastar::future<> OSD::_write_superblock(
  FuturizedStore &store,
  OSDMeta meta_coll,
  OSDSuperblock superblock)
{
  LOG_PREFIX(OSD::_write_superblock);
  DEBUG("try loading existing superblock");
  co_await meta_coll.load_superblock(
      ).safe_then([&superblock, FNAME](OSDSuperblock&& sb) {
	// 集群身份不同则拒绝复用，防止把旧盘归入其他集群。
	if (sb.cluster_fsid != superblock.cluster_fsid) {
	  ERROR("provided cluster fsid {} != superblock's {}",
		sb.cluster_fsid, superblock.cluster_fsid);
	  throw std::invalid_argument("mismatched fsid");
	}
	// 同集群仍需匹配逻辑编号，两项都匹配时保留原超级块。
	if (sb.whoami != superblock.whoami) {
	  ERROR("provided osd id {} != superblock's {}",
		sb.whoami, superblock.whoami);
	  throw std::invalid_argument("mismatched osd id");
	}
      }).handle_error(
	// 缺少超级块才进入首次写入分支。
	crimson::ct_error::enoent::handle([&store, &meta_coll, &superblock,
					   FNAME] {
	  // meta collection does not yet, create superblock
	  INFO("writing superblock cluster_fsid {} osd_fsid {}",
	       superblock.cluster_fsid,
	       superblock.osd_fsid);
	  ceph::os::Transaction t;
	  // 先建集合再写其首个对象，二者共用一次事务提交。
	  meta_coll.create(t);
	  meta_coll.store_superblock(t, superblock);
	  DEBUG("do_transaction: create meta collection and store superblock");
	  // 将事务所有权移交存储，外层等待该操作完成。
	  return store.get_sharded_store().do_transaction(
	    meta_coll.collection(),
	    std::move(t));
	}),
	// 其他读取错误不能解释成空盘。
	crimson::ct_error::assert_all("_write_superblock error")
      );
}

// this `to_string` sits in the `crimson::osd` namespace, so we don't brake
// the language rule on not overloading in `std::`.
// 按实际字节数复制临时缓冲区，无需依赖末尾有空字符。
static std::string to_string(const seastar::temporary_buffer<char>& temp_buf)
{
  return {temp_buf.get(), temp_buf.size()};
}

// 初始化时最多选取一种密钥来源，两者都空则跳过写入。
seastar::future<> OSD::_write_key_meta(FuturizedStore &store)
{
  LOG_PREFIX(OSD::_write_key_meta);
  // 显式配置优先于文件，即使两者同时存在也只用前者。
  if (auto key = local_conf().get_val<std::string>("key"); !std::empty(key)) {
    co_await store.write_meta("osd_key", key);
  } else if (auto keyfile = local_conf().get_val<std::string>("keyfile");
             !std::empty(keyfile)) {
    try {
      // 等待读完文件后再复制内容交给元数据写入。
      const auto temp_buf = co_await read_file(keyfile);
      // it's on a truly cold path, so don't worry about memcpy.
      co_await store.write_meta("osd_key", to_string(temp_buf));
    } catch (...) {
      ERROR("_write_key_meta: failed to handle keyfile {}: {}",
	    keyfile, std::current_exception());
      // 文件分支的读取或写入异常会直接终止进程。
      ceph_abort();
    };
  }
}

namespace {
  // 根据公网或集群网选择地址，限制为 Crimson 支持的第二版协议。
  entity_addrvec_t pick_addresses(int what) {
    LOG_PREFIX(osd.cc:pick_addresses);
    entity_addrvec_t addrs;
    crimson::common::CephContext cct;
    // we're interested solely in v2; crimson doesn't do v1
    const auto flags = what | CEPH_PICK_ADDRESS_MSGR2;
    // 选址失败直接中止当前启动链。
    if (int r = ::pick_addresses(&cct, flags, &addrs, -1); r < 0) {
      throw std::runtime_error("failed to pick address");
    }
    for (auto addr : addrs.v) {
      INFO("picked address {}", addr);
    }
    return addrs;
  }
  // 补全通配地址并返回变化标记，让调用方决定是否更新通信端点。
  std::pair<entity_addrvec_t, bool>
  replace_unknown_addrs(entity_addrvec_t maybe_unknowns,
                        const entity_addrvec_t& knowns) {
    bool changed = false;
    auto maybe_replace = [&](entity_addr_t addr) {
      // 已有具体地址时保留原值。
      if (!addr.is_blank_ip()) {
        return addr;
      }
      // 只从同一地址族借用首个匹配的地址。
      for (auto& b : knowns.v) {
        if (addr.get_family() == b.get_family()) {
          auto a = b;
          // 保留原监听端的实例号、协议和端口，仅借用网络地址。
          a.set_nonce(addr.get_nonce());
          a.set_type(addr.get_type());
          a.set_port(addr.get_port());
          changed = true;
          return a;
        }
      }
      // 找不到同族地址时拒绝发布无法补全的端点。
      throw std::runtime_error("failed to replace unknown address");
    };
    entity_addrvec_t replaced;
    // 按原顺序转换全部地址，任一替换都会置位变化标记。
    std::transform(maybe_unknowns.v.begin(),
                   maybe_unknowns.v.end(),
                   std::back_inserter(replaced.v),
                   maybe_replace);
    return {replaced, changed};
  }
}

seastar::future<> OSD::report_osd_stats()
{
  LOG_PREFIX(OSD::report_osd_stats);
  co_await shard_services.invoke_on_all(
    [this](auto &local_service) {
      auto stats = local_service.report_stats();
      shard_stats[seastar::this_shard_id()] = stats;
    });
  std::ostringstream oss;
  double agg_ru = 0;
  int cnt = 0;
  for (const auto &stats : shard_stats) {
    agg_ru += stats.reactor_utilization;
    ++cnt;
    oss << int(stats.reactor_utilization);
    oss << ",";
  }
  INFO("reactor_utilizations: {}({})",
       int(agg_ru/cnt), oss.str());
}

// 从主核恢复本地状态并启动通信，能否接单还取决于后续地图。
seastar::future<> OSD::start()
{
  LOG_PREFIX(OSD::start);
  INFO("smp shard count {}", seastar::this_smp_shard_count());
  if (auto cpu_cores =
        local_conf().get_val<std::string>("crimson_cpu_set");
      cpu_cores.empty()) {
    clog->info() << "for optimal performance please set crimson_cpu_set";
  }

  // 单例和启动顺序由主核统一管理。
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  DEBUG("starting store");
  // 先取得实际存储分片数，它与执行核数分别传入映射服务。
  uint32_t store_shards_num = co_await store.start();
  // 建立各核可查询的 PG 到执行核和存储索引的映射。
  co_await pg_to_shard_mappings.start(0, seastar::this_smp_shard_count(), store_shards_num);
  // 只启动一份管理全局地图及监视器通信的状态。
  co_await osd_singleton_state.start_single(
        whoami, std::ref(*cluster_msgr), std::ref(*public_msgr),
        std::ref(*monc), std::ref(*mgrc));
  // 先建立各核运行状态，再把引用交给分片服务。
  co_await osd_states.start();
  // 每核服务引用同一组映射和存储入口，各自管理本地 PG。
  co_await shard_services.start(
        std::ref(osd_singleton_state),
        std::ref(pg_to_shard_mappings),
        store_shards_num,
        whoami,
        osd_singleton_state.local().perf,
        osd_singleton_state.local().recoverystate_perf,
        std::ref(store),
        std::ref(osd_states));
  // 心跳管理器使用主核服务和独立的前后端通信通道。
  heartbeat = std::make_unique<Heartbeat>(
    whoami, get_shard_services(),
    *monc, *hb_front_msgr, *hb_back_msgr);
  DEBUG("mounting store");
  // 挂载失败按致命错误处理，不能继续读取 PG。
  co_await store.mount().handle_error(
      crimson::stateful_ec::assert_failure(
        "{} error mounting object store in {}",
        FNAME, local_conf().get_val<std::string>("osd_data"))
    );
  auto stats_seconds = local_conf().get_val<int64_t>("crimson_osd_stat_interval");
  if (stats_seconds > 0) {
    shard_stats.resize(seastar::this_smp_shard_count());
    stats_timer.set_callback([this] {
      gate.dispatch_in_background("stats_osd", *this, [this] {
        return report_osd_stats();
      });
      gate.dispatch_in_background("stats_store", *this, [this] {
        return store.report_stats();
      });
    });
    stats_timer.arm_periodic(std::chrono::seconds(stats_seconds));
  }

  DEBUG("open metadata collection");
  // 将已挂载存储的元数据集合登记到单例。
  co_await open_meta_coll();

  DEBUG("loading superblock");
  // 正常启动要求超级块已存在，读取错误在此触发断言。
  superblock = co_await pg_shard_manager.get_meta_coll().load_superblock(
    ).handle_error(
      crimson::ct_error::assert_all("open_meta_coll error")
    );
  // 旧记录未提供集群裁剪下界时，以本地最早版本补齐。
  if (!superblock.cluster_osdmap_trim_lower_bound) {
    superblock.cluster_osdmap_trim_lower_bound = superblock.get_oldest_map();
  }
  // 发布恢复出的超级块，供分片管理器读取版本范围。
  co_await pg_shard_manager.set_superblock(superblock);
  // 先按持久化进度装载地图，再恢复依赖该地图的 PG。
  auto local_map = co_await pg_shard_manager.get_local_map(superblock.current_epoch);
  // 为主核保留可跨核共享的引用，再移交本地地图。
  osdmap = make_local_shared_foreign(OSDMapService::local_cached_map_t(local_map));
  co_await pg_shard_manager.update_map(std::move(local_map));
  // 各核安装地图后再发布等待下限，零版本由门自行忽略。
  co_await shard_services.invoke_on_all([this](auto &local_service) {
    local_service.local_state.osdmap_gate.got_map(osdmap->get_epoch());
  });

  // 记住本次绑定基准，旧的上线记录不能直接激活本进程。
  bind_epoch = osdmap->get_epoch();
  DEBUG("loading PGs");
  // 等待从存储发现并装载 PG 后再开放消息入口。
  co_await pg_shard_manager.load_pgs(store);

  // 汇总与对端协商时要求具备的协议特性。
  uint64_t osd_required =
    CEPH_FEATURE_UID |
    CEPH_FEATURE_PGID64 |
    CEPH_FEATURE_OSDENC;
  using crimson::net::SocketPolicy;

  // 公网默认作为无状态服务端，对监视器和管理器使用可丢失会话。
  public_msgr->set_default_policy(SocketPolicy::stateless_server(0));
  public_msgr->set_policy(entity_name_t::TYPE_MON,
                          SocketPolicy::lossy_client(osd_required));
  public_msgr->set_policy(entity_name_t::TYPE_MGR,
                          SocketPolicy::lossy_client(osd_required));
  public_msgr->set_policy(entity_name_t::TYPE_OSD,
                          SocketPolicy::stateless_server(0));

  // 集群网为 OSD 对端单独启用可靠对等连接策略。
  cluster_msgr->set_default_policy(SocketPolicy::stateless_server(0));
  cluster_msgr->set_policy(entity_name_t::TYPE_MON,
                           SocketPolicy::lossy_client(0));
  cluster_msgr->set_policy(entity_name_t::TYPE_OSD,
                           SocketPolicy::lossless_peer(osd_required));
  cluster_msgr->set_policy(entity_name_t::TYPE_CLIENT,
                           SocketPolicy::stateless_server(0));

  // 按顺序提供分发器，未认领的消息可交给后面的客户端。
  crimson::net::dispatchers_t dispatchers{this, monc.get(), mgrc.get()};
  // 两个网络分别绑定成功后启动，全部就绪才启动控制面客户端。
  co_await seastar::when_all_succeed(
    cluster_msgr->bind(pick_addresses(CEPH_PICK_ADDRESS_CLUSTER))
    .safe_then([this, dispatchers]() mutable {
      return cluster_msgr->start(dispatchers);
    // 集群地址绑定失败走断言路径。
    }, crimson::net::Messenger::bind_ertr::assert_all_func(
      [FNAME] (const std::error_code& e) {
        ERROR("cluster messenger bind(): {}", e);
      })),
    // 公网按自己的网络配置选址，绑定成功才启动分发。
    public_msgr->bind(pick_addresses(CEPH_PICK_ADDRESS_PUBLIC))
    .safe_then([this, dispatchers]() mutable {
      return public_msgr->start(dispatchers);
    }, crimson::net::Messenger::bind_ertr::assert_all_func(
      [FNAME] (const std::error_code& e) {
        ERROR("public messenger bind(): {}", e);
      }))
  ).then_unpack([this, FNAME] {
    DEBUG("starting mon and mgr clients");
    // 在首次会话建立前安装重连回调，以便按状态补发消息。
    monc->set_session_opened_handler([this] { on_mon_session_opened(); });
    // 同时启动两个客户端并等待两者完成。
    return seastar::when_all_succeed(monc->start(),
                                     mgrc->start());
  }).then_unpack([this, FNAME] {    
    DEBUG("adding to crush");
    // 监视器通道可用后才提交位置更新。
    return _add_me_to_crush();
  });
  // 取得设备类别供各核选择调度参数。
  co_await _add_device_class();
  // 跳过类别更新或后端没有提供类别时按非旋转设备初始化。
  if (!is_rotational.has_value()) {
    WARN("no device class set, defaulting is_rotational to false");
    is_rotational = false;
  }
  // 在各核本地创建调度器，避免跨核直接操作其队列。
  co_await shard_services.invoke_on_all([this](auto &local_service) {
    local_service.local_state.initialize_scheduler(local_service.get_cct(), *is_rotational);
  });
  // 从已知创建进度订阅 PG 创建通知，同时订阅管理器和 OSD 地图。
  monc->sub_want("osd_pg_creates", last_pg_create_epoch, 0);
  monc->sub_want("mgrmap", 0, 0);
  monc->sub_want("osdmap", 0, 0);
  // 将前面登记的订阅集中发送给监视器。
  co_await monc->renew_subs();

  // 若集群地址仍为空白，借用公网同族地址并保留集群端口。
  if (auto [addrs, changed] =
      replace_unknown_addrs(cluster_msgr->get_myaddrs(),
                            public_msgr->get_myaddrs()); changed) {
    DEBUG("replacing unkwnown addrs of cluster messenger");
    cluster_msgr->set_myaddrs(addrs);
  }
  // 用补全后的地址启动各核集群通道。
  co_await start_cluster_lanes(osd_required);
  // 前后心跳分别绑定公网和集群网，供上线消息携带。
  co_await heartbeat->start(pick_addresses(CEPH_PICK_ADDRESS_PUBLIC),
                            pick_addresses(CEPH_PICK_ADDRESS_CLUSTER));
  // create the admin-socket server, and the objects that register
  // to handle incoming commands
  co_await start_asok_admin();
  // 让后续日志带上监视器确认的集群身份。
  co_await log_client.set_fsid(monc->get_fsid());
  DEBUG("starting boot");
  // 开始上线协商，真正激活还要等地图确认。
  co_await start_boot();
}

// 将主通信端的地址快照和所需特性分发到每个反应器。
seastar::future<> OSD::start_cluster_lanes(uint64_t osd_required)
{
  LOG_PREFIX(OSD::start_cluster_lanes);
  INFO("starting a cluster messenger on each reactor");
  co_await shard_services.invoke_on_all(
    [this, osd_required, addrs=cluster_msgr->get_myaddrs()]
    (auto &local_service) {
    // 各核建立本地通信通道，沿用进程实例号和认证服务。
    return local_service.start_cluster_lane(
      nonce, addrs, osd_required, *this, monc.get(), monc.get());
  });
}

// 进入上线前阶段，先向监视器查询可用地图范围。
seastar::future<> OSD::start_boot()
{
  LOG_PREFIX(OSD::start_boot);
  // 预启动期间客户端操作仍须等待激活。
  pg_shard_manager.set_preboot();
  std::tuple<version_t, version_t> versions;
  try {
    versions = co_await monc->get_version("osdmap");
  // 停机打断版本查询时直接结束，避免重新发起上线。
  } catch (const crimson::common::system_shutdown_exception&) {
    INFO("the mon client stopped, not booting");
    co_return;
  }
  // 监视器先返回最新版本，调用检查函数时改为下界在前。
  const auto [newest, oldest] = versions;
  co_await _preboot(oldest, newest);
}

// 依据本地地图状态和可补齐的版本窗口决定上线或继续订阅。
seastar::future<> OSD::_preboot(version_t oldest, version_t newest)
{
  LOG_PREFIX(OSD::_preboot);
  INFO("osd.{}", whoami);
  // 零版本尚无集群视图，必须先取初始地图。
  if (osdmap->get_epoch() == 0) {
    INFO("waiting for initial osdmap");
  // 旧图上的销毁标记可能已经撤销，先核对与最新版本的距离。
  } else if (osdmap->is_destroyed(whoami)) {
    INFO("osdmap says I am destroyed");
    // provide a small margin so we don't livelock seeing if we
    // un-destroyed ourselves.
    // 已追到最新仍被标记销毁，抛错终止上线。
    if (osdmap->get_epoch() > newest - 1) {
      throw std::runtime_error("i am destroyed");
    }
  // 禁止上线时继续等地图解除限制。
  } else if (osdmap->is_noup(whoami)) {
    WARN("osdmap NOUP flag is set, waiting for it to clear");
  // 缺少按位排序标志时不能进入上线阶段。
  } else if (!osdmap->test_flag(CEPH_OSDMAP_SORTBITWISE)) {
    ERROR("osdmap SORTBITWISE OSDMap flag is NOT set; please set it");
  // 集群要求的最低版本过旧时同样只继续追图。
  } else if (osdmap->require_osd_release < ceph_release_t::octopus) {
    ERROR("osdmap require_osd_release < octopus; please upgrade to octopus");
  } else if (false) {
    // TODO: update mon if current fullness state is different from osdmap
  // 本地能衔接保留范围且落后版本数严格小于消息上限才可上线。
  } else if (version_t n = local_conf()->osd_map_message_max;
             osdmap->get_epoch() >= oldest - 1 &&
             osdmap->get_epoch() + n > newest) {
    return _send_boot();
  }
  // get all the latest maps
  // 下一版仍可获取时按连续版本补订。
  if (osdmap->get_epoch() + 1 >= oldest) {
    return get_shard_services().osdmap_subscribe(osdmap->get_epoch() + 1, false);
  } else {
    // 已越过保留窗口，强制从最老版本前一位请求重新衔接。
    return get_shard_services().osdmap_subscribe(oldest - 1, true);
  }
}

// 新监视器会话按当前阶段补发可能随旧连接丢失的消息。
void OSD::on_mon_session_opened()
{
  LOG_PREFIX(OSD::on_mon_session_opened);
  // MonClient runs on the primary core, as the OSD state does
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // As the classic OSD::ms_handle_connect(): the boot may have been lost
  // with the previous session. See: https://tracker.ceph.com/issues/84451
  // 正在等上线确认时重发上线消息，后台任务纳入停机等待。
  if (pg_shard_manager.is_booting()) {
    INFO("new mon session while booting, sending the boot again");
    gate.dispatch_in_background("resend_boot", *this, [this] {
      return _send_boot();
    });
  // 已激活时改为重发运行报告，其他阶段不主动补发。
  } else if (pg_shard_manager.is_active()) {
    // As the classic OSD::ms_handle_connect(): the reports sent only once
    // may have been lost with the previous session.
    // See: https://tracker.ceph.com/issues/84622
    gate.dispatch_in_background("resend_mon_reports", *this, [this] {
      return send_mon_reports_again();
    });
  }
}

// 按顺序补报分片服务状态、心跳故障和最新信标。
seastar::future<> OSD::send_mon_reports_again()
{
  // not queued with an orderer: the failures and the beacon wait for it
  // 等待前一组报告发出后再通知故障。
  co_await get_shard_services().send_reports_again();
  co_await heartbeat->send_failures_again();
  co_await send_beacon();
}

// 组装当前实例的网络和存储信息，向监视器申请上线。
seastar::future<> OSD::_send_boot()
{
  LOG_PREFIX(OSD::_send_boot);
  // 先切换状态，使并发重连能识别需要重发的阶段。
  pg_shard_manager.set_booting();

  // 收集各网络当前地址，补全成功后重新读取对应端点。
  entity_addrvec_t public_addrs = public_msgr->get_myaddrs();
  entity_addrvec_t cluster_addrs = cluster_msgr->get_myaddrs();
  entity_addrvec_t hb_back_addrs = heartbeat->get_back_addrs();
  entity_addrvec_t hb_front_addrs = heartbeat->get_front_addrs();
  // 集群网从公网补地址，后端心跳再从集群网补地址。
  if (cluster_msgr->set_addr_unknowns(public_addrs)) {
    cluster_addrs = cluster_msgr->get_myaddrs();
  }
  if (heartbeat->get_back_msgr().set_addr_unknowns(cluster_addrs)) {
    hb_back_addrs = heartbeat->get_back_addrs();
  }
  // 前端心跳使用公网地址作为补全依据。
  if (heartbeat->get_front_msgr().set_addr_unknowns(public_addrs)) {
    hb_front_addrs = heartbeat->get_front_addrs();
  }
  INFO("hb_back_msgr: {}", hb_back_addrs);
  INFO("hb_front_msgr: {}", hb_front_addrs);
  INFO("cluster_msgr: {}", cluster_addrs);

  // 同时携带当前地图进度和本进程首次上线版本。
  auto m = crimson::make_message<MOSDBoot>(superblock,
                                  osdmap->get_epoch(),
                                  boot_epoch,
                                  hb_back_addrs,
                                  hb_front_addrs,
                                  cluster_addrs,
                                  CEPH_FEATURES_ALL);
  // 填充主机信息并显式声明实现类型，供监视器检查准入条件。
  collect_sys_info(&m->metadata, NULL);

  // See OSDMonitor::preprocess_boot, prevents boot without allow_crimson
  // OSDMap flag
  m->metadata["osd_type"] = "crimson";

  // 存储类型读取成功才添加此字段。
  auto [ret, type] = co_await store.read_meta("type");
  if (ret == 0) {
    m->metadata["osd_objectstore"] = type;
  }
  // 数据和缓存后端分别查询，空名称不放入上线消息。
  auto data_backend = co_await store.get_data_backend_type_name();
  if (!data_backend.empty()) {
    m->metadata["seastore_data_backend"] = data_backend;
  }
  auto cache_backend = co_await store.get_cache_backend_type_name();
  if (!cache_backend.empty()) {
    m->metadata["seastore_cache_backend"] = cache_backend;
  }
  // 上述等待期间可能已被其他上线回包激活或进入停机，发送前复查。
  if (!pg_shard_manager.is_booting()) {
    // a boot sent before this one was answered, or we are stopping
    INFO("no longer booting, not sending the boot");
    co_return;
  }
  // 交给监视器客户端发送，激活由后续地图驱动。
  co_await monc->send_message(std::move(m));
}

// 根据后端报告的设备类型更新放置属性和调度器选择。
seastar::future<> OSD::_add_device_class()
{
  LOG_PREFIX(OSD::_add_device_class);
  // 禁用启动更新时保留未判定状态，由启动流程提供默认值。
  if (!local_conf().get_val<bool>("osd_class_update_on_start")) {
    co_return;
  }

  std::string device_class = co_await store.get_default_device_class();
  // 空类别无法提交有效更新，直接返回。
  if (device_class.empty()) {
    WARN("Device class is empty; skipping crush update.");
    co_return;
  }

  INFO("device_class is {} ", device_class);
  std::string lowered = device_class;
  // 忽略大小写识别两种固态设备名，其余非空类型按旋转设备处理。
  std::transform(lowered.begin(), lowered.end(), lowered.begin(), ::tolower);
  is_rotational = !(lowered == "ssd" || lowered == "random_block_ssd");

  std::string cmd = fmt::format(
    R"({{"prefix": "osd crush set-device-class", "class": "{}", "ids": ["{}"]}})",
    device_class, stringify(whoami)
  );

  // 等待监视器执行类别更新，非零返回码使启动失败。
  auto [code, message, out] = co_await monc->run_command(std::move(cmd), {});
  if (code) {
    // to be caught by crimson/osd/main.cc
    WARN("fail to set device_class : {} ({})", message, code);
    throw std::runtime_error("fail to set device_class");
  } else {
    INFO("device_class was set: {}", message);
  }
}

// 启动时按配置把本 OSD 放入指定的 CRUSH 位置。
seastar::future<> OSD::_add_me_to_crush()
{
  LOG_PREFIX(OSD::_add_me_to_crush);
  // 禁用自动更新时不改变既有位置。
  if (!local_conf().get_val<bool>("osd_crush_update_on_start")) {
    co_return;
  }
  double weight = 0;
  // 非负配置直接用作权重，零也是有效显式值。
  if (auto w = local_conf().get_val<double>("osd_crush_initial_weight");
      w >= 0) {
    weight = w;
  } else {
    // 未指定时把总字节数除以二的四十次方，换算成二进制太字节。
    auto st = co_await store.stat();
    auto total = st.total;
    // 对计算值设正下限，命令另按四位小数格式化。
    weight = std::max(.00001,
                      double(total) / double(1ull << 40)); // TB
  }
  crimson::crush::CrushLocation loc;
  // 等待解析启动位置后再构造创建或移动命令。
  co_await loc.init_on_startup();
  INFO("crush location is {}", loc);
  string cmd = fmt::format(R"({{
          "prefix": "osd crush create-or-move",
          "id": {},
          "weight": {:.4f},
          "args": [{}]
        }})", whoami, weight, loc);
  // 监视器拒绝位置更新时向启动协程抛错。
  [[maybe_unused]] auto [code, message, out] = co_await monc->run_command(std::move(cmd), {});
  if (code) {
    WARN("fail to add to crush: {} ({})", message, code);
    throw std::runtime_error("fail to add to crush");
  }
  INFO("added to crush: {}", message);
}

seastar::future<> OSD::handle_command(
  crimson::net::ConnectionRef conn,
  Ref<MCommand> m)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return asok->handle_command(conn, std::move(m));
}

/*
  The OSD's Admin Socket object created here has two servers (i.e. - blocks of commands
  to handle) registered to it:
  - OSD's specific commands are handled by the OSD object;
  - there are some common commands registered to be directly handled by the AdminSocket object
    itself.
*/
seastar::future<> OSD::start_asok_admin()
{
  auto asok_path = local_conf().get_val<std::string>("admin_socket");
  using namespace crimson::admin;
  return asok->start(asok_path).then([this] {
    asok->register_admin_commands();
    asok->register_command(make_asok_hook<OsdStatusHook>(std::as_const(*this)));
    asok->register_command(make_asok_hook<SendBeaconHook>(*this));
    asok->register_command(make_asok_hook<ScrubPurgedSnapsHook>(*this));
    asok->register_command(make_asok_hook<ResetPurgedSnapsLastHook>(*this));
    asok->register_command(make_asok_hook<RunOSDBenchHook>(*this));
    asok->register_command(make_asok_hook<FlushPgStatsHook>(*this));
    asok->register_command(make_asok_hook<GetLatestOSDMapHook>(*this));
    asok->register_command(
      make_asok_hook<DumpPGStateHistory>(std::as_const(pg_shard_manager)));
    asok->register_command(make_asok_hook<DumpMetricsHook>());
    asok->register_command(make_asok_hook<DumpPerfCountersHook>());
    asok->register_command(make_asok_hook<DumpScrubsHook>(get_shard_services()));
    asok->register_command(make_asok_hook<DumpScrubReservationsHook>(get_shard_services()));
    asok->register_command(make_asok_hook<AssertAlwaysHook>());
    asok->register_command(make_asok_hook<InjectDataErrorHook>(get_shard_services()));
    asok->register_command(make_asok_hook<InjectMDataErrorHook>(get_shard_services()));
    asok->register_command(make_asok_hook<SetOmapValHook>(get_shard_services()));
    asok->register_command(make_asok_hook<RmOmapKeyHook>(get_shard_services()));
    asok->register_command(make_asok_hook<SetOmapHeaderHook>(get_shard_services()));
    asok->register_command(make_asok_hook<TruncObjHook>(get_shard_services()));
    asok->register_command(make_asok_hook<WriteObjHook>(get_shard_services()));
    asok->register_command(make_asok_hook<RemoveObjHook>(get_shard_services()));
    // PG commands
    asok->register_command(make_asok_hook<pg::PGOldFormCommand>(*this));
    asok->register_command(make_asok_hook<pg::QueryCommand>(*this));
    asok->register_command(make_asok_hook<pg::LogCommand>(*this));
    asok->register_command(make_asok_hook<pg::ListUnfoundCommand>(*this));
    asok->register_command(make_asok_hook<pg::MarkUnfoundLostCommand>(*this));
    asok->register_command(make_asok_hook<pg::ScrubCommand<true>>(*this,
                                                                  std::string_view{"deep_scrub"}));
    asok->register_command(make_asok_hook<pg::ScrubCommand<true>>(*this,
                                                                  std::string_view{"deep-scrub"}));
    asok->register_command(make_asok_hook<pg::ScrubCommand<false>>(*this,
                                                                   std::string_view{"scrub"}));
    asok->register_command(make_asok_hook<pg::ScheduleScrubCommand<false>>(*this,
                                                                           std::string_view{"schedule-scrub"}));
    asok->register_command(make_asok_hook<pg::ScheduleScrubCommand<true>>(*this,
                                                                          std::string_view{"schedule-deep-scrub"}));
    asok->register_command(make_asok_hook<pg::ScrubMetricsCommand>(*this));
    asok->register_command(make_asok_hook<pg::ScrubDebugCommand>(*this));
    // ops commands
    asok->register_command(
      make_asok_hook<DumpInFlightOpsHook>(
	std::as_const(pg_shard_manager)));
    asok->register_command(
      make_asok_hook<DumpHistoricOpsHook>(
	std::as_const(get_shard_services().get_registry())));
    asok->register_command(
      make_asok_hook<DumpSlowestHistoricOpsHook>(
	std::as_const(get_shard_services().get_registry())));
    asok->register_command(
      make_asok_hook<DumpRecoveryReservationsHook>(get_shard_services()));
    asok->register_command(
      make_asok_hook<DumpReactorBackendHook>());
    asok->register_command(
      make_asok_hook<StoreShardNumsHook>(get_shard_services()));
  });
}

// 先协调下线，再按在途工作对 PG 和存储的依赖顺序退出。
seastar::future<> OSD::stop()
{
  LOG_PREFIX(OSD::stop);
  INFO();
  // 停止周期信标和维护轮询，已经发起的工作仍需单独等待。
  beacon_timer.cancel();
  tick_timer.cancel();
  // see also OSD::shutdown()
  // 保持收包能力直到下线得到确认或等待超时。
  co_await prepare_to_stop();
  // 通知各核进入停机阶段，以停机异常唤醒仍在等待激活的操作。
  co_await pg_shard_manager.set_stopping();

  try {
    DEBUG("prepared to stop");
    // 先停止两个主入口和各核集群通道接收新工作。
    public_msgr->stop();
    cluster_msgr->stop();
    co_await shard_services.invoke_on_all([](auto &local_service) {
      local_service.stop_cluster_lane();
    });
    // 发起各核任务门关闭，保留完成信号以便稍后等待。
    auto gate_close_fut = gate.close_all();
    // Stop the mon client before waiting for the work below
    // See: https://tracker.ceph.com/issues/84451
    // 先停止监视器客户端，让依赖其响应的工作能结束等待。
    co_await monc->stop();
    co_await asok->stop();
    // 停止心跳后再排空已登记的操作。
    co_await heartbeat->stop();
    co_await pg_shard_manager.stop_registries();
    // The purged snaps scrub scans the PGs and reads from the store: it
    // must be done before the PGs are stopped and the store is unmounted.
    // It is not a registered operation (those were stopped above). And
    // 'gate', through which the scrub is dispatched, is only waited for
    // after the PGs are stopped. Hence a gate of its own.
    // 单独等清理扫描退出，它仍会访问 PG 和存储。
    co_await purged_snaps_scrub_gate.close();
    // No store write may still be in flight when the store is unmounted.
    // Stop the PGs, then wait for the work dispatched through the OSD gate
    // (e.g. the commit of the osdmap transaction in _handle_osd_map(), still
    // running when the map marking us down acked the stop) before umount.
    // As the classic OSD::shutdown(), which waits for the PGs' commits.
    // 先停各 PG，再等包括地图事务在内的后台工作退出。
    co_await pg_shard_manager.stop_pgs();
    co_await std::move(gate_close_fut);
    // 确认上述使用者结束后才能卸载并停止存储。
    co_await store.umount();
    co_await store.stop();
    co_await mgrc->stop();
    // 在分片服务销毁前等各核通信通道完整关闭。
    co_await shard_services.invoke_on_all([](auto &local_service) {
      return local_service.shutdown_cluster_lane();
    });
    // 先释放服务，再依次释放其引用的状态、单例和映射表。
    co_await shard_services.stop();
    co_await osd_states.stop();
    co_await osd_singleton_state.stop();
    co_await pg_to_shard_mappings.stop();
    // 最后并行等待两个主通信端完成关闭。
    co_await when_all_succeed(
      public_msgr->shutdown(),
      cluster_msgr->shutdown()).discard_result();
  // 此区间的异常只记录，抛出点之后的清理步骤不会自动重试。
  } catch (...) {
    ERROR("error while stopping osd: {}", std::current_exception());
  };
}

void OSD::dump_status(Formatter* f) const
{
  f->dump_stream("cluster_fsid") << superblock.cluster_fsid;
  f->dump_stream("osd_fsid") << superblock.osd_fsid;
  f->dump_unsigned("whoami", superblock.whoami);
  f->dump_string("state", pg_shard_manager.get_osd_state_string());
  f->dump_stream("maps") << superblock.get_maps();
  f->dump_stream("oldest_map") << superblock.get_oldest_map();
  f->dump_stream("newest_map") << superblock.get_newest_map();
  f->dump_unsigned("cluster_osdmap_trim_lower_bound",
                   superblock.cluster_osdmap_trim_lower_bound);
  f->dump_unsigned("num_pgs", pg_shard_manager.get_num_pgs());
}

void OSD::print(std::ostream& out) const
{
  out << "{osd." << superblock.whoami << " "
      << superblock.osd_fsid << " maps " << superblock.get_maps()
      << " tlb:" << superblock.cluster_osdmap_trim_lower_bound
      << " pgs:" << pg_shard_manager.get_num_pgs()
      << "}";
}

// 通信层只等分发器认领消息，实际操作的完成由各核任务门跟踪。
std::optional<seastar::future<>>
OSD::ms_dispatch(crimson::net::ConnectionRef conn, MessageRef m)
{
  // 停机阶段直接消费并丢弃新消息，不再创建操作。
  if (pg_shard_manager.is_stopping()) {
    return seastar::now();
  }
  // 先在收包核选择路径并取得可能已经启动的异步工作。
  auto maybe_ret = do_ms_dispatch(conn, std::move(m));
  // 空结果让下一个分发器尝试处理该消息。
  if (!maybe_ret.has_value()) {
    return std::nullopt;
  }

  // 移交完成句柄，停机关闭任务门时才能等到这条处理链结束。
  gate.dispatch_in_background(
      __func__, *this, [ret=std::move(maybe_ret.value())]() mutable {
    return std::move(ret);
  });
  // 此处就绪只表示已接收，客户端写入仍可能在等地图或副本。
  return seastar::now();
}

// 将主核独占的控制消息与可从收包核启动的 PG 操作分流。
std::optional<seastar::future<>>
OSD::do_ms_dispatch(
   crimson::net::ConnectionRef conn,
   MessageRef m)
{
  // 只有非主核收到以下控制消息时才需要转交。
  if (seastar::this_shard_id() != PRIMARY_CORE) {
    switch (m->get_type()) {
    case CEPH_MSG_OSD_MAP:
    case MSG_COMMAND:
    case MSG_OSD_MARK_ME_DOWN:
    case MSG_MON_GET_PURGED_SNAPS_REPLY:
      // FIXME: order is not guaranteed in this path
      // 先取得可跨核持有的连接引用，再连同消息一起移交。
      return conn.get_foreign(
      ).then([this, m=std::move(m)](auto f_conn) {
        // 在主核重新进入分发函数，此分支本身不提供跨核保序。
        return seastar::smp::submit_to(PRIMARY_CORE,
            [f_conn=std::move(f_conn), m=std::move(m), this]() mutable {
          // 在目标核包装连接引用，保留原连接的归属。
          auto conn = make_local_shared_foreign(std::move(f_conn));
          auto ret = do_ms_dispatch(conn, std::move(m));
          // 所列控制消息必须有主核处理器，不能退回其他分发器。
          assert(ret.has_value());
          return std::move(ret.value());
        });
      });
    }
  }

  switch (m->get_type()) {
  // 地图更新进入主核的串行提交路径。
  case CEPH_MSG_OSD_MAP:
    return handle_osd_map(boost::static_pointer_cast<MOSDMap>(m));
  case MSG_MON_GET_PURGED_SNAPS_REPLY:
    // 仅接受监视器提供的清理记录，其他来源直接丢弃。
    if (!conn->peer_is_mon()) {
      // only the monitor may tell us which snaps were purged
      LOG_PREFIX(OSD::do_ms_dispatch);
      WARN("ignoring a purged snaps reply from non-monitor {}",
           conn->get_peer_name());
      return seastar::now();
    }
    // 交给补取流程在锁内核对请求范围。
    return handle_get_purged_snaps_reply(
      boost::static_pointer_cast<MMonGetPurgedSnapsReply>(m));
  // 客户端操作保留连接上下文，随后按目标 PG 查找执行核。
  case CEPH_MSG_OSD_OP:
    return handle_osd_op(conn, boost::static_pointer_cast<MOSDOp>(m));
  // 探测包只用于发现连接重置，无需创建 PG 操作。
  case CEPH_MSG_PING:
    // clients ping connections with laggy ops, only to detect their reset
    return seastar::now();
  // 批量建组消息拆成逐个 PG 的对等事件。
  case MSG_OSD_PG_CREATE2:
    return handle_pg_create(
      conn, boost::static_pointer_cast<MOSDPGCreate2>(m));
    return seastar::now();
  case MSG_COMMAND:
    return handle_command(conn, boost::static_pointer_cast<MCommand>(m));
  // 下线回包与地图标记共用一次确认。
  case MSG_OSD_MARK_ME_DOWN:
    return handle_mark_me_down(conn, boost::static_pointer_cast<MOSDMarkMeDown>(m));
  // 拉取、推送、删除和回填消息共用已有 PG 的恢复入口。
  case MSG_OSD_PG_PULL:
    [[fallthrough]];
  case MSG_OSD_PG_PUSH:
    [[fallthrough]];
  case MSG_OSD_PG_PUSH_REPLY:
    [[fallthrough]];
  case MSG_OSD_PG_RECOVERY_DELETE:
    [[fallthrough]];
  case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    [[fallthrough]];
  case MSG_OSD_PG_SCAN:
    [[fallthrough]];
  case MSG_OSD_PG_BACKFILL:
    [[fallthrough]];
  case MSG_OSD_PG_BACKFILL_REMOVE:
    return handle_recovery_subreq(conn, boost::static_pointer_cast<MOSDFastDispatchOp>(m));
  // 租约、查询、预留和日志都转换为对等状态机事件。
  case MSG_OSD_PG_LEASE:
    [[fallthrough]];
  case MSG_OSD_PG_LEASE_ACK:
    [[fallthrough]];
  case MSG_OSD_PG_NOTIFY2:
    [[fallthrough]];
  case MSG_OSD_PG_INFO2:
    [[fallthrough]];
  case MSG_OSD_PG_QUERY2:
    [[fallthrough]];
  case MSG_OSD_BACKFILL_RESERVE:
    [[fallthrough]];
  case MSG_OSD_RECOVERY_RESERVE:
    [[fallthrough]];
  case MSG_OSD_POOLMIGRATION_RESERVE:
    [[fallthrough]];
  case MSG_OSD_PG_LOG:
    return handle_peering_op(conn, boost::static_pointer_cast<MOSDPeeringOp>(m));
  // 删除列表单独拆分，每个目标收到删除起始事件。
  case MSG_OSD_PG_REMOVE:
    return handle_pg_remove(conn, boost::static_pointer_cast<MOSDPGRemove>(m));
  // 副本执行请求和主端接收确认对应不同的操作类型。
  case MSG_OSD_REPOP:
    return handle_rep_op(conn, boost::static_pointer_cast<MOSDRepOp>(m));
  case MSG_OSD_REPOPREPLY:
    return handle_rep_op_reply(conn, boost::static_pointer_cast<MOSDRepOpReply>(m));
  // 主动发起的核查和副本间的核查消息走不同入口。
  case MSG_OSD_SCRUB2:
    return handle_scrub_command(
      conn, boost::static_pointer_cast<MOSDScrub2>(m));
  case MSG_OSD_REP_SCRUB:
  case MSG_OSD_REP_SCRUBMAP:
  case MSG_OSD_SCRUB_RESERVE:
    return handle_scrub_message(
      conn,
      boost::static_pointer_cast<MOSDFastDispatchOp>(m));
  // 日志缺失更新与确认分别交给目标 PG。
  case MSG_OSD_PG_UPDATE_LOG_MISSING:
    return handle_update_log_missing(conn, boost::static_pointer_cast<
      MOSDPGUpdateLogMissing>(m));
  case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
    return handle_update_log_missing_reply(conn, boost::static_pointer_cast<
      MOSDPGUpdateLogMissingReply>(m));
  // 把提交进度消息送到现有 PG 的执行核。
  case MSG_OSD_PG_PCT:
    return handle_pg_pct(conn, boost::static_pointer_cast<
      MOSDPGPCT>(m));
  // 纠删码读写及其回复保留具体消息类型，共用模板入口。
  case MSG_OSD_EC_WRITE:
    return handle_some_ec_messages(conn, boost::static_pointer_cast<MOSDECSubOpWrite>(m));
  case MSG_OSD_EC_WRITE_REPLY:
    return handle_some_ec_messages(conn, boost::static_pointer_cast<MOSDECSubOpWriteReply>(m));
  case MSG_OSD_EC_READ:
    return handle_some_ec_messages(conn, boost::static_pointer_cast<MOSDECSubOpRead>(m));
  case MSG_OSD_EC_READ_REPLY:
    return handle_some_ec_messages(conn, boost::static_pointer_cast<MOSDECSubOpReadReply>(m));
#if 0
  case MSG_OSD_PG_PUSH:
    [[fallthrough]];
  case MSG_OSD_PG_PUSH_REPLY:
    return handle_ec_messages(conn, m);
#endif
  // 未识别的消息留给后续分发器。
  default:
    return std::nullopt;
  }
}

// 在连接所属核发起观察者断连，让各 PG 更新自己的观察状态。
void OSD::ms_handle_reset(crimson::net::ConnectionRef conn, bool is_replace)
{
  // Runs on the connection's home core. Disconnect every watch reachable over
  // this connection so notifies buffer (and are replayed on reconnect) and the
  // watch timeout can eventually reap it -- mirrors classic
  // WatchConState::reset() driven from OSD::ms_handle_reset(). Fire-and-forget:
  // the reset() fans out one cross-core hop per watch; keep `conn` alive until
  // it finishes.
  LOG_PREFIX(OSD::ms_handle_reset);
  WARN("{}", *conn);
  // 从未建立私有区就没有登记项，避免重置时反而创建状态。
  if (!conn->has_user_private()) {
    INFO("{} has no user private - nothing to reset", *conn);
    return;
  }
  auto& priv = get_osd_priv(&*conn);
  // 只有普通请求的连接可能有流水线却没有观察者表。
  if (!priv.watch_conn_state) {
    INFO("{} has no watch connection state - nothing to reset", *conn);
    return;
  }
  // 无论跨核重置成功或失败，都持有连接直到回调结束。
  std::ignore = priv.watch_conn_state->reset(&*conn).finally([conn] {});
}

// 远端重置入口只记录通知，不执行上面的观察者遍历。
void OSD::ms_handle_remote_reset(crimson::net::ConnectionRef conn)
{
  LOG_PREFIX(OSD::ms_handle_remote_reset);
  WARN("{}", *conn);
}

// 解析认证回调提供的权限文本，此处没有把结果保存到连接。
void OSD::handle_authentication(const EntityName& name,
				const AuthCapsInfo& caps_info)
{
  LOG_PREFIX(OSD::handle_authentication);
  // TODO: store the parsed cap and associate it with the connection
  // 全权限标记无需再解析具体规则。
  if (caps_info.allow_all) {
    DEBUG("{} has all caps", name);
    return;
  }
  // 只有非空载荷才含待解码的权限字符串。
  if (caps_info.caps.length() > 0) {
    auto p = caps_info.caps.cbegin();
    string str;
    try {
      decode(str, p);
    // 编码损坏时告警返回，跳过后续语法解析。
    } catch (ceph::buffer::error& e) {
      WARN("{} failed to decode caps string", name);
      return;
    }
    OSDCap caps;
    // 语法解析失败也只报告，局部权限对象随函数退出销毁。
    if (caps.parse(str)) {
      DEBUG("{} has caps {}", name, str);
    } else {
      WARN("{} failed to parse caps {}", name, str);
    }
  }
}

// 声明会触发信标重排和核查调度刷新的配置键。
std::vector<std::string> OSD::get_tracked_keys() const noexcept
{
  return {
    "osd_beacon_report_interval"s,
    "osd_scrub_min_interval"s,
    "osd_scrub_max_interval"s,
    "osd_scrub_interval_randomize_ratio"s,
    "osd_deep_scrub_interval"s,
    "osd_deep_scrub_interval_cv"s,
    "osd_scrub_begin_hour"s,
    "osd_scrub_end_hour"s,
    "osd_scrub_begin_week_day"s,
    "osd_scrub_end_week_day"s,
    "osd_scrub_auto_repair"s
  };
}

// 将配置通知分别应用到主核定时器和各核核查调度器。
void OSD::handle_conf_change(
  const crimson::common::ConfigProxy& conf,
  const std::set <std::string> &changed)
{
  LOG_PREFIX(OSD::handle_conf_change);
  // 信标周期变化时按新秒数重新启动周期计时。
  if (changed.contains("osd_beacon_report_interval")) {
    beacon_timer.rearm_periodic(
      std::chrono::seconds(conf->osd_beacon_report_interval));
  }

  // Check if any scrub-related config changed
  static const std::set<std::string> scrub_configs = {
    "osd_scrub_min_interval",
    "osd_scrub_max_interval",
    "osd_scrub_interval_randomize_ratio",
    "osd_deep_scrub_interval",
    "osd_deep_scrub_interval_cv",
    "osd_scrub_begin_hour",
    "osd_scrub_end_hour",
    "osd_scrub_begin_week_day",
    "osd_scrub_end_week_day",
    "osd_scrub_auto_repair"
  };

  // 遍历核查配置键，任意一项命中即可触发一次全核刷新。
  for (const auto& config : scrub_configs) {
    if (changed.contains(config)) {
      INFO("Scrub config changed: {}, updating scrub schedules", config);
      // 初始化前没有本地调度器，不能提前访问分片服务。
      if (shard_services.local_is_initialized()) {
        // 各核自行重算计划，配置回调不等待跨核调用完成。
        (void)shard_services.invoke_on_all([](auto &local_service) {
          local_service.get_scrub_scheduler().on_config_change();
        });
      }
      // 同一批次即使改动多项也不重复通知。
      break;
    }
  }
}

void OSD::check_debug_levels()
{
  auto threshold = local_conf().get_val<int64_t>(
    "high_debug_level_threshold");
  if (threshold <= 0) {
    return;
  }
  auto timeout = local_conf().get_val<std::chrono::seconds>(
    "high_debug_level_reset_timeout");
  auto actions = debug_level_guard.check(
    local_conf()->subsys, threshold, timeout);
  for (auto& a : actions) {
    auto val = std::to_string(a.to_log) + "/" + std::to_string(a.to_gather);
    LOG_PREFIX(OSD::check_debug_levels);
    ERROR("Auto-reverted {} from {} to {} after {}s",
	  a.name, a.from_level, val, timeout.count());
    gate.dispatch_in_background(
      "debug_level_revert", *this, [name=a.name, val, FNAME] {
	return local_conf().set_val(name, val).handle_exception(
	  [name, val, FNAME](auto ep) {
	    ERROR("failed to revert {} to {}: {}", name, val, ep);
	  });
      });
  }
}

// 在后台采集一份存储容量快照，同时用于统计和满载判断。
void OSD::update_stats()
{
  // 将完整回调链登记到任务门，卸载存储前需要等它退出。
  gate.dispatch_in_background("statfs", *this, [this] {
    return store.stat().then([this](store_statfs_t&& st) {
      // 将本次上线版本和心跳对端与容量采样一并交给分片服务。
      return get_shard_services().update_osd_stat(
        get_shard_services().get_up_epoch(),
        heartbeat->get_peers(),
        st
      ).then([this, st] {
        // 更新统计完成后沿用同一份采样判断是否需要上报。
        return check_full_status(st);
      });
    });
  });

}

std::string_view OSD::full_state_name(full_state_t state)
{
  switch (state) {
  case full_state_t::none:
    return "none";
  case full_state_t::nearfull:
    return "nearfull";
  case full_state_t::backfillfull:
    return "backfillfull";
  case full_state_t::full:
    return "full";
  case full_state_t::failsafe:
    return "failsafe";
  }
  return "???";
}

// 将整体使用率和最紧张分片的状态归为一个容量等级。
OSD::full_state_t OSD::calc_full_state(double ratio, bool any_shard_full) const
{
  // as classic's OSDService::recalc_full_state(): the OSDMap ratios take
  // precedence, so the failsafe ratio is never below the full ratio.
  // (The OSDMap holds them as float; they widen to double exactly.)
  // 从接近满载开始逐级取较大值，防止高等级阈值低于前一级。
  double nearfull_ratio = osdmap->get_nearfull_ratio();
  double backfillfull_ratio =
    std::max<double>(osdmap->get_backfillfull_ratio(), nearfull_ratio);
  double full_ratio =
    std::max<double>(osdmap->get_full_ratio(), backfillfull_ratio);
  // 本地保护阈值至少要达到地图给出的满载线。
  double failsafe_ratio =
    std::max(crimson::common::get_failsafe_full_ratio(), full_ratio);
  // 校正后仍有非正阈值时，三个集群等级都回退到保护线。
  if (full_ratio <= 0 || backfillfull_ratio <= 0 || nearfull_ratio <= 0) {
    full_ratio = backfillfull_ratio = nearfull_ratio = failsafe_ratio;
  }

  // A store shard past its local full limit rejects writes (see
  // OpsExecuter::do_execute_op()), even when the OSD as a whole has space
  // left. Report failsafe, so that the monitor marks the pools full and the
  // clients stop sending writes that are bound to be rejected.
  // 任一存储分片已拒写即可触发保护，其余比较都要求严格超过阈值。
  if (any_shard_full || ratio > failsafe_ratio) {
    return full_state_t::failsafe;
  // 从重到轻取第一个超过的等级，恰好等于阈值时继续向下判断。
  } else if (ratio > full_ratio) {
    return full_state_t::full;
  } else if (ratio > backfillfull_ratio) {
    return full_state_t::backfillfull;
  } else if (ratio > nearfull_ratio) {
    return full_state_t::nearfull;
  }
  // 未越过任何门槛时也要保留清除旧标志的可能。
  return full_state_t::none;
}

// 每次有效采样都与地图对账，即使本地等级没有变化。
seastar::future<> OSD::check_full_status(store_statfs_t st)
{
  LOG_PREFIX(OSD::check_full_status);
  // 总量为零无法计算比例，空地图也没有可用阈值。
  if (st.total == 0 || !osdmap || osdmap->get_epoch() == 0) {
    co_return;
  }
  // 单独查询各存储分片，整体仍有余量时局部也可能拒写。
  const bool any_shard_full = co_await store.is_any_shard_storage_full();
  // 用原始已用字节除以总字节，比较使用比例而非百分数。
  const double ratio = double(st.get_used_raw()) / double(st.total);
  const auto new_state = calc_full_state(ratio, any_shard_full);
  // 只在等级变化时更新本地状态并记录保护线的进入或退出。
  if (new_state != full_state) {
    INFO("full state {} -> {}, {:.2f}% used{}",
         full_state_name(full_state), full_state_name(new_state),
         ratio * 100, any_shard_full ? ", a store shard is full" : "");
    const auto percent = static_cast<int>(std::round(ratio * 100));
    if (new_state == full_state_t::failsafe) {
      clog->error() << fmt::format(
        "full status failsafe engaged, now {}% full{}",
        percent,
        any_shard_full ?
          ", a store shard is past its full limit and rejects writes" : "");
    } else if (full_state == full_state_t::failsafe) {
      clog->error() << fmt::format(
        "full status failsafe disengaged, now {}% full", percent);
    }
    full_state = new_state;
  }
  // 每轮检查是否还需发送，弥补之前消息丢失或地图尚未更新。
  co_await send_full_update();
}

// 只向监视器报告与当前地图不一致的最高容量等级。
seastar::future<> OSD::send_full_update()
{
  LOG_PREFIX(OSD::send_full_update);
  // only the monitor's record of an up OSD can be changed
  // 尚未激活或已从地图移除时跳过上报。
  if (!pg_shard_manager.is_active() || !osdmap->exists(whoami)) {
    co_return;
  }
  // 零表示请求清除容量标志，保护和满载共用协议中的满载位。
  unsigned want = 0;
  if (full_state >= full_state_t::full) {
    want = CEPH_OSD_FULL;
  } else if (full_state >= full_state_t::backfillfull) {
    want = CEPH_OSD_BACKFILLFULL;
  } else if (full_state >= full_state_t::nearfull) {
    want = CEPH_OSD_NEARFULL;
  }
  // as classic's OSDService::need_fullness_update(): compare the most
  // severe of the flags the osdmap holds for this OSD
  const unsigned osd_state = osdmap->get_state(whoami);
  unsigned cur = 0;
  // 若地图同时保留多个标志，按严重程度只比较最高一项。
  if (osd_state & CEPH_OSD_FULL) {
    cur = CEPH_OSD_FULL;
  } else if (osd_state & CEPH_OSD_BACKFILLFULL) {
    cur = CEPH_OSD_BACKFILLFULL;
  } else if (osd_state & CEPH_OSD_NEARFULL) {
    cur = CEPH_OSD_NEARFULL;
  }
  // 已经一致时无需重复发送。
  if (want == cur) {
    co_return;
  }
  // repeated on every tick until the osdmap shows the new state. The
  // monitor ignores the copies that arrive after it has updated the map.
  std::set<std::string> states;
  OSDMap::calc_state_set(want, states);
  INFO("want state {}, osdmap e{}", states, osdmap->get_epoch());
  // 附带判断时的地图版本，发送完成后仍要等新地图反映结果。
  co_await monc->send_message(
    crimson::make_message<MOSDFull>(osdmap->get_epoch(), want));
}

// 汇总管理器需要的统计，同时更新下一次信标引用的清洁进度。
seastar::future<MessageURef> OSD::get_stats()
{
  // MPGStats::had_map_for is not used since PGMonitor was removed
  // 报告绑定集群身份和构造时的地图版本。
  auto m = crimson::make_message<MPGStats>(monc->get_fsid(), osdmap->get_epoch());
  // 先取本机统计，再跨核收集各 PG 的状态。
  m->osd_stat = co_await get_shard_services().get_osd_stat();

  auto stats = co_await pg_shard_manager.get_pg_stats();
  // 用当前版本作为取最小值的初值，清除上轮参与计算的 PG。
  min_last_epoch_clean = osdmap->get_epoch();
  min_last_epoch_clean_pgs.clear();

  std::map<int64_t, store_statfs_t> pool_stat;
  // 每个 PG 都参与下界计算，列表记录全部参与者。
  for (auto [pgid, stat] : stats) {
    min_last_epoch_clean = std::min(min_last_epoch_clean,
                                    stat.get_effective_last_epoch_clean());
    min_last_epoch_clean_pgs.push_back(pgid);

    // 同池多个 PG 只触发一次池级容量查询。
    if (int64_t pool_id = pgid.pool(); !pool_stat.contains(pool_id)) {
      pool_stat[pool_id] = co_await store.pool_statfs(pool_id);
    }
  }
  // 将两组结果移交给消息，避免再复制整张表。
  m->pg_stat = std::move(stats);
  m->pool_stat = std::move(pool_stat);
  co_return std::move(m);
}

// 触发后台上报并返回采样序号，调用者不能据此判断远端已接收。
seastar::future<uint64_t> OSD::send_pg_stats()
{
  const auto osd_stat = co_await get_shard_services().get_osd_stat();
  // mgr client sends the report message in background
  mgrc->report();
  co_return osd_stat.seq;
}

// 以查询时监视器给出的版本为下限，等待本机地图门推进。
seastar::future<epoch_t> OSD::wait_for_latest_osdmap()
{
  LOG_PREFIX(OSD::wait_for_latest_osdmap);
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 查询之后仍可能产生新地图，等待目标固定为本次返回的最新值。
  const auto [newest, oldest] = co_await monc->get_version("osdmap");
  DEBUG("newest osdmap: {}, mine: {}", newest, osdmap->get_epoch());
  // the OSD-level gate is updated only after all PGs have advanced
  // 无操作跟踪上下文，缺图时借本核服务发起订阅。
  co_return co_await
    get_shard_services().local_state.osdmap_gate.wait_for_map_untracked(
      newest, &get_shard_services());
}

// 主核串行处理地图批次，避免两个协程重复提交并交错推进同一 PG。
seastar::future<> OSD::handle_osd_map(Ref<MOSDMap> m)
{
  /* Ensure that only one MOSDMap is processed at a time.  Allowing concurrent
  * processing may eventually be worthwhile, but such an implementation would
  * need to ensure (among other things)
  * 1. any particular map is only processed once
  * 2. PGAdvanceMap operations are processed in order for each PG
  * As map handling is not presently a bottleneck, we stick to this
  * simpler invariant for now.
  * See https://tracker.ceph.com/issues/59165
  */
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 独占锁还与快照补取及核查协调，跨异步提交持有，离开作用域时释放。
  const auto lock = co_await seastar::get_unique_lock(handle_osd_map_lock);
  // 等到提交后的地图消费结束，下一批才能据此计算缺口。
  co_await _handle_osd_map(m);
}

// 在独占锁内选出可衔接的版本区间并提交元数据事务。
seastar::future<> OSD::_handle_osd_map(Ref<MOSDMap> m)
{
  LOG_PREFIX(OSD::_handle_osd_map);
  INFO("{}", *m);
  // 集群身份不符时不得改变本机进度。
  if (m->fsid != superblock.cluster_fsid) {
    WARN("fsid mismatched");
    co_return;
  }
  // 初始化未结束时尚不能应用外来地图。
  if (pg_shard_manager.is_initializing()) {
    WARN("i am still initializing");
    co_return;
  }

  // 取消息实际携带的闭区间，区别于发送端宣告的保留范围。
  const auto first = m->get_first();
  const auto last = m->get_last();
  INFO(" epochs [{}..{}], i have {}, src has [{}..{}]",
       first, last, superblock.get_newest_map(),
       m->cluster_osdmap_trim_lower_bound, m->newest_map);

  // 只允许提高集群裁剪下界，旧消息不能让它倒退。
  if (superblock.cluster_osdmap_trim_lower_bound <
      m->cluster_osdmap_trim_lower_bound) {
    superblock.cluster_osdmap_trim_lower_bound =
      m->cluster_osdmap_trim_lower_bound;
    DEBUG("superblock cluster_osdmap_trim_lower_bound new epoch is: {}",
	  superblock.cluster_osdmap_trim_lower_bound);
    // 新下界不得早于本地仍保留的最老版本。
    ceph_assert(
      superblock.cluster_osdmap_trim_lower_bound >= superblock.get_oldest_map());
  }
  // make sure there is something new, here, before we bother flushing
  // the queues and such
  // 整批已知则结束，此前可能已经刷新了内存中的裁剪下界。
  if (last <= superblock.get_newest_map()) {
    co_return;
  }
  // missing some?
  // 从本地最新版本之后开始，跳过消息与本地重叠的前缀。
  epoch_t start = superblock.get_newest_map() + 1;
  // 消息首版晚于所需下一版时，先判断缺口还能否补回。
  if (first > start) {
    INFO("message skips epochs {}..{}",
	 start, first - 1);
    // 缺口起点尚未裁掉，重新订阅并暂不提交这批地图。
    if (m->cluster_osdmap_trim_lower_bound <= start) {
      co_return co_await get_shard_services().osdmap_subscribe(start, false);
    }
    // always try to get the full range of maps--as many as we can.  this
    //  1- is good to have
    //  2- is at present the only way to ensure that we get a *full* map as
    //     the first map!
    // 仍能取得比消息更早的保留版本时，强制请求以完整地图重新衔接。
    if (m->cluster_osdmap_trim_lower_bound < first) {
      co_return co_await get_shard_services().osdmap_subscribe(
        m->cluster_osdmap_trim_lower_bound - 1, true);
    }
    // 更早的范围已不可取，改由本批首版重新起步。
    start = first;
  }

  ceph::os::Transaction t;
  purged_snaps::by_epoch_t new_purged;
  // 将新地图写入事务，同时提取按版本组织的快照清理记录。
  co_await pg_shard_manager.store_maps(t, start, m, new_purged);

  // even if this map isn't from a mon, we may have satisfied our subscription
  // 即使从对端取得也推进订阅进度，这一步早于存储事务完成。
  monc->sub_got("osdmap", last);

  // 本地已有历史版本时才把可裁剪项加入本次事务。
  if (!superblock.is_maps_empty()) {
    pg_shard_manager.trim_maps(t, superblock);
  }

  // 只有清理记录恰好连续才可随地图更新进度，缺口留待监视器补齐。
  if (superblock.purged_snaps_last == start - 1) {
    co_await record_purged_snaps(t, new_purged);
    // 即使这批没有新区间，也已检查到末版。
    superblock.purged_snaps_last = last;
  } else {
    // some epochs are missing: their purged snaps (and those of these
    // maps) are fetched from the monitor - see maybe_get_purged_snaps()
    DEBUG("superblock purged_snaps_last is {}, not recording new purged_snaps",
          superblock.purged_snaps_last);
  }

  // 在超级块登记消息覆盖范围，并把当前版本推进到末版。
  superblock.insert_osdmap_epochs(first, last);
  superblock.current_epoch = last;

  // note in the superblock that we were clean thru the prior epoch
  // 已有本进程上线记录且不早于原挂载记录时更新清洁进度。
  if (boot_epoch && boot_epoch >= superblock.mounted) {
    superblock.mounted = boot_epoch;
    superblock.clean_thru = last;
  }
  // 把超级块和地图编码放进同一事务，先同步内存副本。
  pg_shard_manager.get_meta_coll().store_superblock(t, superblock);
  co_await pg_shard_manager.set_superblock(superblock);

  DEBUG("submitting transaction");
  // 等待元数据事务返回，失败会跳过后续广播，本函数没有回滚内存赋值。
  co_await store.get_sharded_store().do_transaction(
    pg_shard_manager.get_meta_coll().collection(), std::move(t));

  // TODO: write to superblock and commit the transaction
  // 从实际新增的首版开始消费，逐版更新状态后再推进 PG。
  co_await committed_osd_maps(start, last, m);
}

// 调用者持有地图写锁，合并磁盘区间后仍须在锁内提交事务。
seastar::future<> OSD::record_purged_snaps(
  ceph::os::Transaction& t,
  const purged_snaps::by_epoch_t& new_purged)
{
  LOG_PREFIX(OSD::record_purged_snaps);
  // 去掉版本分组并按池归并新区间，减少后续范围读取。
  const auto added =
    purged_snaps::normalize(purged_snaps::flatten(new_purged));
  // 空批次无需触碰区间对象，版本进度由调用者维护。
  if (added.empty()) {
    co_return;
  }

  // the rows on disk that the new intervals may merge with
  auto meta_coll = pg_shard_manager.get_meta_coll();
  std::vector<purged_snaps::interval_t> existing;
  // 每个新区间只读取同池相邻或重叠的旧行。
  for (const auto& iv : added) {
    std::ranges::copy(
      co_await meta_coll.load_purged_snaps_touching(iv),
      std::back_inserter(existing));
  }
  // a row may touch two consecutive new intervals
  // 同一旧行可能连接两个新区间，排序后去重再计算改动。
  std::ranges::sort(existing);
  const auto [dups_begin, dups_end] = std::ranges::unique(existing);
  existing.erase(dups_begin, dups_end);

  // 算出需移除的旧键和需写入的新行。
  const auto upd = purged_snaps::merge_rows(existing, added);
  DEBUG("epochs [{}, {}]: {} new purged intervals, touching {} rows: "
        "removing {} rows, setting {}",
        new_purged.begin()->first, new_purged.rbegin()->first,
        added.size(), existing.size(), upd.rm_keys.size(),
        upd.set_rows.size());
  // 只向外层事务追加操作，保证区间与超级块进度一起提交。
  meta_coll.update_purged_snaps(t, upd);
}

// 周期检查清理记录缺口，允许监视器会话丢失后再次请求。
void OSD::maybe_get_purged_snaps()
{
  // the request (or its reply) may be lost with the monitor session
  static constexpr std::chrono::seconds retry_interval{30};
  const epoch_t start = superblock.purged_snaps_last;
  // 已追上当前地图时无需发消息。
  if (start >= superblock.current_epoch) {
    // nothing is missing (the common case)
    return;
  }
  // 同一起点的请求发出不足三十秒时继续等，起点变化无需等旧超时。
  if (purged_snaps_request && purged_snaps_request->start == start &&
      seastar::lowres_clock::now() <
        purged_snaps_request->sent + retry_interval) {
    // waiting for the monitor's reply
    return;
  }
  // 把补取安排为后台工作，不阻塞上线和下一轮维护。
  gate.dispatch_in_background("get_purged_snaps", *this, [this] {
    return get_purged_snaps();
  });
}

// 固定本次请求的左开右闭范围，重发时沿用原上界。
seastar::future<> OSD::get_purged_snaps()
{
  LOG_PREFIX(OSD::get_purged_snaps);
  // The monitor returns the epochs (start, last]. Only ask for the epochs
  // we have maps for. No purged snaps are recorded from the maps that
  // arrive while epochs are missing (see _handle_osd_map()): those maps
  // are covered by the request that follows this one.
  // 后台任务真正执行时重读进度，可能已有其他回包补齐缺口。
  const epoch_t start = superblock.purged_snaps_last;
  if (start >= superblock.current_epoch) {
    co_return;
  }
  const auto now = seastar::lowres_clock::now();
  // 起点相同视为重发，原回包与重发回包均可满足这次等待。
  const bool resend =
    purged_snaps_request && purged_snaps_request->start == start;
  if (resend) {
    // the same range: a reply to either request then covers it
    // 只刷新计时，期间新增的地图留到下一次请求。
    purged_snaps_request->sent = now;
  } else {
    // 在异步发送前登记范围，供回包核对和超时重试。
    purged_snaps_request = purged_snaps_request_t{
      start, superblock.current_epoch, now};
  }
  const epoch_t last = purged_snaps_request->last;
  INFO("requesting the purged snaps of epochs ({}, {}]{}",
       start, last, resend ? " (again)" : "");
  // 这里只等待发送，实际持久化由独立回包路径完成。
  co_await monc->send_message(
    crimson::make_message<MMonGetPurgedSnaps>(start, last));
}

// 接受与当前缺口匹配的回包，按实际覆盖范围分批提交。
seastar::future<> OSD::handle_get_purged_snaps_reply(
  Ref<MMonGetPurgedSnapsReply> m)
{
  LOG_PREFIX(OSD::handle_get_purged_snaps_reply);
  bool all_recorded = false;
  {
    // 与地图事务共用独占锁，等锁后重新核对停机状态和请求起点。
    const auto lock = co_await seastar::get_unique_lock(handle_osd_map_lock);
    INFO("epochs ({}, {}], purged_snaps_last {}",
         m->start, m->last, superblock.purged_snaps_last);
    // 没有在途请求或进度已经变化时丢弃迟到及重复回包。
    if (pg_shard_manager.is_stopping() || !purged_snaps_request ||
        m->start != purged_snaps_request->start ||
        m->start != superblock.purged_snaps_last) {
      DEBUG("stopping, or not matching the pending request: ignored");
      co_return;
    }
    // The reply covers the epochs (start, last] - but its 'last' may be
    // beyond the requested range: the monitor may report the first epoch
    // it did not return, or (if it found nothing) the requested 'last'.
    // Capping at the current epoch would not do: maps may have advanced
    // since the request was sent.
    // 用发送时的上界截断覆盖范围，防止越过尚未请求的版本。
    const epoch_t covered = std::min(m->last, purged_snaps_request->last);
    // the rows of the epochs beyond 'covered' are fetched again later
    // 排除越界的行，下一轮再从监视器取得。
    m->purged_snaps.erase(
      m->purged_snaps.upper_bound(covered), m->purged_snaps.end());

    ceph::os::Transaction t;
    // 锁内读取并合并旧行，避免并发地图事务覆盖合并结果。
    co_await record_purged_snaps(t, m->purged_snaps);
    // 先更新内存进度，再将同一进度写入区间所在的事务。
    superblock.purged_snaps_last = covered;
    auto meta_coll = pg_shard_manager.get_meta_coll();
    meta_coll.store_superblock(t, superblock);
    // 分片副本更新早于事务完成，不能据此认定持久化成功。
    co_await pg_shard_manager.set_superblock(superblock);
    co_await store.get_sharded_store().do_transaction(
      meta_coll.collection(), std::move(t));
    // only now: if anything above fails, the request is re-sent (see
    // maybe_get_purged_snaps())
    // 事务成功后才清除在途标记，异常退出时这里不会撤销先前的内存更新。
    purged_snaps_request.reset();
    // 在锁内对照当前地图判断是否还有下一批。
    all_recorded = superblock.purged_snaps_last >= superblock.current_epoch;
  }
  if (all_recorded) {
    INFO("the purged snaps of all epochs (up to {}) are recorded",
         superblock.purged_snaps_last);
  } else {
    // the monitor limits the size of each reply, and maps may have
    // arrived since the request was sent
    // 释放写锁后再请求剩余版本，避免在发送期间阻塞地图推进。
    co_await get_purged_snaps();
  }
}

// 按上次完整扫描时间和本机随机偏移判断是否启动下一轮核查。
void OSD::maybe_scrub_purged_snaps()
{
  LOG_PREFIX(OSD::maybe_scrub_purged_snaps);
  // 上一轮扫描尚未退出时跳过本轮。
  if (purged_snaps_scrub_running) {
    return;
  }
  // as Classic: once per (randomized) scrub interval
  const auto& conf = local_conf();
  const utime_t last = superblock.last_purged_snaps_scrub;
  // a seed that is stable for each scrub interval, but varies by OSD,
  // to avoid any herds
  // 以编号和上次完成秒数为种子，同一周期反复检查得到相同偏移。
  std::mt19937 rng(whoami + last.sec());
  const double r = (rng() % 1024) / 1024.0;
  utime_t next = last;
  // 在最小间隔上叠加按配置比例缩放的随机延迟。
  next += conf->osd_scrub_min_interval *
          (1.0 + conf->osd_scrub_interval_randomize_ratio * r);
  // 必须严格超过到期时刻才调度。
  if (next >= ceph_clock_now()) {
    return;
  }
  // 周期扫描等清理进度追上地图，避免漏查尚未补齐的区间。
  if (superblock.purged_snaps_last < superblock.current_epoch) {
    // Wait for the purged snaps of all epochs to be recorded (see
    // maybe_get_purged_snaps()): a scrub now may miss strays.
    DEBUG("due at {}, but the purged snaps of epochs ({}, {}] are not "
          "recorded yet", next, superblock.purged_snaps_last,
          superblock.current_epoch);
    return;
  }
  DEBUG("last_purged_snaps_scrub {}, was due at {}", last, next);
  // 后台发起全核扫描，实际进入时还会重新检查并发与停机。
  gate.dispatch_in_background("purged_snaps_scrub", *this, [this] {
    return scrub_purged_snaps();
  });
}

// 读取一致的清理索引，跨核查找残留映射并重排清理任务。
seastar::future<> OSD::scrub_purged_snaps()
{
  LOG_PREFIX(OSD::scrub_purged_snaps);
  // 持有独立任务门直到协程退出，停机必须先等它再销毁 PG。
  const auto holder = purged_snaps_scrub_gate.try_hold();
  // 门已关闭时不再访问存储。
  if (!holder) {
    DEBUG("stopping");
    co_return;
  }
  // 与定时检查分开防重，直接调用也不能与在途扫描并发。
  if (purged_snaps_scrub_running) {
    INFO("already running");
    co_return;
  }
  // 在第一次异步等待前占用扫描标记。
  purged_snaps_scrub_running = true;
  // 正常返回和异常退出都要解除占用。
  const auto done = seastar::defer([this] {
    purged_snaps_scrub_running = false;
  });

  // If the purged snaps of some epochs are not recorded yet (see
  // maybe_get_purged_snaps()), strays may be missed: such a scrub does
  // not count as the last one.
  // The superblock (in memory) is updated before the purged_snaps rows
  // are committed, and both are done under handle_osd_map_lock. Under the
  // lock, 'all_recorded' therefore matches the rows that are loaded.
  bool all_recorded = false;
  purged_snaps::index_t purged;
  auto meta_coll = pg_shard_manager.get_meta_coll();
  {
    // 读锁跨越进度检查和区间读取，避免看到写方提交前的内存进度。
    const auto lock = co_await seastar::get_shared_lock(handle_osd_map_lock);
    all_recorded = superblock.purged_snaps_last >= superblock.current_epoch;
    // 记录不全仍可查已有区间，但不能据此刷新完整扫描时间。
    if (!all_recorded) {
      INFO("the purged snaps of epochs ({}, {}] are not recorded yet: "
           "strays may be missed",
           superblock.purged_snaps_last, superblock.current_epoch);
    }
    clog->debug() << "purged_snaps scrub starts";
    // 在锁内构造独立索引，离开作用域后允许地图写入继续。
    purged = purged_snaps::index_t{co_await meta_coll.load_purged_snaps()};
  }
  INFO("{} purged intervals", purged.size());
  // 用索引扫描各核 PG，返回的是重新排队数量，清理本身尚可在途。
  if (const auto requeued = co_await pg_shard_manager.scrub_purged_snaps(purged);
      requeued > 0) {
    clog->debug() << fmt::format("purged_snaps scrub found {} strays", requeued);
  } else {
    clog->debug() << "purged_snaps scrub ok";
  }

  // 本轮索引不全或已经停机时跳过完成时间写入。
  if (!all_recorded || pg_shard_manager.is_stopping()) {
    co_return;
  }
  // 重新独占当前超级块，避免写回扫描开始时的旧副本。
  const auto lock = co_await seastar::get_unique_lock(handle_osd_map_lock);
  // reported to the monitor by the next beacon
  // 记录完整扫描结束时间，下一次信标将携带它。
  superblock.last_purged_snaps_scrub = ceph_clock_now();
  ceph::os::Transaction t;
  // 将新时间同步到内存副本并等待元数据事务完成。
  meta_coll.store_superblock(t, superblock);
  co_await pg_shard_manager.set_superblock(superblock);
  co_await store.get_sharded_store().do_transaction(
    meta_coll.collection(), std::move(t));
}

// 只重置连续记录进度，保留区间对象供后续补取时合并。
seastar::future<> OSD::reset_purged_snaps_last()
{
  LOG_PREFIX(OSD::reset_purged_snaps_last);
  // 与地图写入和补取回包互斥，避免三者相互覆盖进度。
  const auto lock = co_await seastar::get_unique_lock(handle_osd_map_lock);
  INFO("purged_snaps_last was {}", superblock.purged_snaps_last);
  // 置零使周期检查从首个版本重新请求。
  superblock.purged_snaps_last = 0;
  ceph::os::Transaction t;
  auto meta_coll = pg_shard_manager.get_meta_coll();
  // 将重置后的超级块同步给各核并在解锁前提交。
  meta_coll.store_superblock(t, superblock);
  co_await pg_shard_manager.set_superblock(superblock);
  co_await store.get_sharded_store().do_transaction(
    meta_coll.collection(), std::move(t));
}

// 消费已提交的版本区间，根据最终地图决定激活、重新上线或退出。
seastar::future<> OSD::committed_osd_maps(
  epoch_t first,
  epoch_t last,
  Ref<MOSDMap> m)
{
  LOG_PREFIX(OSD::committed_osd_maps);
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  INFO("osd.{} ({}, {})", whoami, first, last);
  // advance through the new maps
  // 保留旧图引用，逐版识别对端从在线到下线的变化。
  auto old_map = osdmap;
  // 按升序遍历实际新增的闭区间，不能只检查最后一版的网络变化。
  for (epoch_t cur = first; cur <= last; cur++) {
    OSDMapService::local_cached_map_t&& o = co_await pg_shard_manager.get_local_map(cur);
    // 主核切换到新视图，旧视图仍用于查找可能已移除的地址。
    osdmap = make_local_shared_foreign(OSDMapService::local_cached_map_t(o));
    std::set<int> old_osds;
    old_map->get_all_osds(old_osds);
    // 并行检查旧图中的所有 OSD，等本版断连结束再进入下一版。
    co_await seastar::coroutine::parallel_for_each(old_osds,
        [this, FNAME, old_map](auto &osd_id) -> seastar::future<> {
      // 排除自身、原先就不在线以及本版没有下线的节点。
      if (osd_id == whoami ||
          !old_map->is_up(osd_id) ||
          !osdmap->is_down(osd_id)) {
        co_return;
      }
      DEBUG("osd.{}: mark osd.{} down", whoami, osd_id);
      // osd_id came from old_map->get_all_osds(); if it was purged in the new
      // osdmap, osdmap->get_cluster_addrs(osd_id) would ceph_assert(exists()).
      // old_map is guaranteed to contain osd_id and holds its last-known addr.
      // 从旧图取得最后已知地址，新图可能已经删除该节点。
      const auto addr = old_map->get_cluster_addrs(osd_id).front();
      // its lanes connected to us from their own ports
      // 主通信端清理该地址的全部端口，再由各核断开本地通道上的对应连接。
      co_await cluster_msgr->mark_down_all_ports(addr);
      co_await shard_services.invoke_on_all([addr](auto &local_service) {
        return local_service.mark_down_cluster_lane(addr);
      });
    });

    // 等各核安装本版地图后再更新上线版本。
    co_await pg_shard_manager.update_map(std::move(o));
    // 仅在尚未登记且公网地址匹配本实例时记录本次上线。
    if (get_shard_services().get_up_epoch() == 0 &&
        osdmap->is_up(whoami) &&
        osdmap->get_addrs(whoami) == public_msgr->get_myaddrs()) {
      co_await pg_shard_manager.set_up_epoch(osdmap->get_epoch());
      // 进程首次上线版本只写一次，重新上线仍保留最初记录。
      if (!boot_epoch) {
        boot_epoch = osdmap->get_epoch();
      }
    }
    // 下一轮以刚消费的地图作为比较基准。
    old_map = osdmap;
  }

  // Drop merge-ready bookkeeping for PGs removed by the map we just
  // consumed, mirroring classic OSD::consume_map().
  // 清除已删除 PG 的合并就绪记录，防止重连后补发过时报告。
  co_await get_shard_services().prune_sent_ready_to_merge();
  // Forget the created PGs of pools that are no longer creating, as classic
  // OSD::consume_map() does: a new mon session sends the rest again.
  // 已结束创建的池也无需在下次会话重报其 PG。
  co_await get_shard_services().prune_pg_created();

  // 用整批最后一版判断本机当前是否在线。
  if (osdmap->is_up(whoami)) {
    const auto up_from = osdmap->get_up_from(whoami);
    INFO("osd.{}: map e {} marked me up: up_from {}, bind_epoch {}, state {}",
         whoami, osdmap->get_epoch(), up_from, bind_epoch,
         pg_shard_manager.get_osd_state_string());
    // 上线版本须晚于绑定基准，地址匹配且仍在等上线确认才能激活。
    if (bind_epoch < up_from &&
        osdmap->get_addrs(whoami) == public_msgr->get_myaddrs() &&
        pg_shard_manager.is_booting()) {
      INFO("osd.{}: activating...", whoami);
      // 唤醒等待激活的操作，它们仍需通过各核的地图门。
      co_await pg_shard_manager.set_active();
      // 激活后按配置秒数周期发信标，维护定时器由每轮自行重置。
      beacon_timer.arm_periodic(
        std::chrono::seconds(local_conf()->osd_beacon_report_interval));
      // timer continuation rearms when complete
      tick_timer.arm(std::chrono::seconds(TICK_INTERVAL));
    }
    // 按新放置关系刷新心跳，并记录最低版本要求。
    co_await update_heartbeat_peers();
    co_await check_osdmap_features();
    // yay!
    INFO("osd.{}: committed_osd_maps: broadcasting osdmaps up"
         " to {} epoch to pgs", whoami, osdmap->get_epoch());
    // 等各核推进 PG 后再由分片管理器通知 OSD 级地图等待者。
    co_await pg_shard_manager.broadcast_map_to_pgs(osdmap->get_epoch());
  } else {
    // 预停机期间看到本机不再在线，也可满足下线等待。
    if (pg_shard_manager.is_prestop()) {
      got_stop_ack("committed_osd_maps");
    }
  }

  // 尚未进入停止阶段就继续订阅下一版，保持地图更新。
  if (!pg_shard_manager.is_stopping()) {
    /*
     * TODO: Missing start_waiting_for_healthy() counterpart.
     * Only subscribe to the next map until implemented.
     * See https://tracker.ceph.com/issues/66832
    */
    co_await get_shard_services().osdmap_subscribe(osdmap->get_epoch() + 1, false);
  }
  // 分开处理运行中身份改变与预启动阶段追图。
  if (pg_shard_manager.is_active()) {
    INFO("osd.{}: now active", whoami);
    // 本机条目消失或被显式要求停止时请求进程退出。
    if (!osdmap->exists(whoami) || osdmap->is_stop(whoami)) {
      co_await shutdown();
    // 仍有身份但在线状态或地址不符时重新协商上线。
    } else if (should_restart()) {
      co_await restart();
    }
  } else if (pg_shard_manager.is_preboot()) {
    INFO("osd.{}: now preboot", whoami);
    // 监视器发来的地图可直接提供预启动所需的保留范围。
    if (m->get_source().is_mon()) {
      co_await _preboot(m->cluster_osdmap_trim_lower_bound, m->newest_map);
    } else {
      INFO("osd.{}: start_boot", whoami);
      // 其他来源的版本范围不作为上线依据，重新向监视器查询。
      co_await start_boot();
    }
  }
  INFO("osd.{}: now {}", whoami, pg_shard_manager.get_osd_state_string());
}

// 把客户端消息交给 PG 分片管理器，收包核未必持有目标 PG。
seastar::future<> OSD::handle_osd_op(
  crimson::net::ConnectionRef conn,
  Ref<MOSDOp> m)
{
  // 先过连接的激活和最低地图版本检查，再查执行核，客户端请求不能创建 PG。
  return pg_shard_manager.start_pg_operation<ClientRequest>(
    // 传入收包核服务，目标核接手后会用当地服务调用请求的处理入口。
    get_shard_services(),
    // 保留连接以便跨核回送结果，复制写须等本地事务和所需副本确认后才应答。
    conn,
    // 只交回操作完成句柄，区间变化后仍为主则重排，失去主角色则取消。
    std::move(m)).second;
}

// 把批量创建通知逐项转换为允许建组的远端对等事件。
seastar::future<> OSD::handle_pg_create(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGCreate2> m)
{
  LOG_PREFIX(OSD::handle_pg_create);
  // 按 PG 标识关联创建时间和历史区间信息。
  for (auto& [pgid, when] : m->pgs) {
    const auto &[created, created_stamp] = when;
    auto q = m->pg_extra.find(pgid);
    // 每个待创建项都必须有配套历史，缺项属于消息不变量违例。
    ceph_assert(q != m->pg_extra.end());
    auto& [history, pi] = q->second;
    DEBUG(
      "e{} @{} "
      "history {} pi {}",
      pgid, created, created_stamp,
      history, pi);
    // 若过去区间上界超出消息版本，仅跳过这一项。
    if (!pi.empty() &&
	m->epoch < pi.get_bounds().second) {
      ERROR(
        "got pg_create on {} epoch {}  "
        "unmatched past_intervals {} (history {})",
        pgid, m->epoch,
        pi, history);
      continue;
    }
    // 逐个等待事件完成，用空事件携带建组所需的历史和区间。
    co_await pg_shard_manager.start_pg_operation<RemotePeeringEvent>(
      conn,
      pg_shard_t(),
      pgid,
      m->epoch,
      m->epoch,
      NullEvt(),
      true,
      // 最后一个标志表明建组信息来自监视器。
      new PGCreateInfo(pgid, m->epoch, history, pi, true)).second;
  }
}

// 在已有 PG 上处理日志与缺失集合更新。
seastar::future<> OSD::handle_update_log_missing(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGUpdateLogMissing> m)
{
  // 直接按现有映射路由，映射已移除时不会重新建组。
  return pg_shard_manager.start_pg_operation_active<LogMissingRequest>(
    std::move(conn),
    std::move(m));
}

// 将缺失更新的确认送回负责原操作的 PG。
seastar::future<> OSD::handle_update_log_missing_reply(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGUpdateLogMissingReply> m)
{
  return pg_shard_manager.start_pg_operation_active<LogMissingRequestReply>(
    std::move(conn),
    std::move(m));
}

// 将提交进度通知按当前映射交给已有 PG。
seastar::future<> OSD::handle_pg_pct(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGPCT> m)
{
  return pg_shard_manager.start_pg_operation_active<PGPCTRequest>(
    std::move(conn),
    std::move(m));
}

// 在副本 PG 所在核启动复制操作，使用现有映射。
seastar::future<> OSD::handle_rep_op(
  crimson::net::ConnectionRef conn,
  Ref<MOSDRepOp> m)
{
  return pg_shard_manager.start_pg_operation_active<RepRequest>(
    std::move(conn),
    std::move(m));
}

// 把副本回包交给主端处理，单个回包未必满足全部确认条件。
seastar::future<> OSD::handle_rep_op_reply(
  crimson::net::ConnectionRef conn,
  Ref<MOSDRepOpReply> m)
{
  return pg_shard_manager.start_pg_operation_active<ReplicatedRequestReply>(
    std::move(conn),
    std::move(m));
}

// 将核查请求拆成可并行等待的逐 PG 操作。
seastar::future<> OSD::handle_scrub_command(
  crimson::net::ConnectionRef conn,
  Ref<MOSDScrub2> m)
{
  LOG_PREFIX(OSD::handle_scrub_command);
  // 集群身份不匹配时整批拒绝。
  if (m->fsid != superblock.cluster_fsid) {
    WARN("fsid mismatched");
    co_return;
  }
  // 保留消息和连接引用，直到各目标的核查请求处理结束。
  co_await seastar::parallel_for_each(std::move(m->scrub_pgs),
    [m, conn, this](spg_t pgid) {
    // 将深度核查、修复选择及消息版本一并传给目标 PG。
    return pg_shard_manager.start_pg_operation<
      crimson::osd::ScrubRequested
      >(m->deep, m->repair, conn, m->epoch, pgid).second;
  });
}

// 将副本核查、结果和预留消息路由到既有 PG。
seastar::future<> OSD::handle_scrub_message(
  crimson::net::ConnectionRef conn,
  Ref<MOSDFastDispatchOp> m)
{
  // 传递最低所需版本和具体 PG 分片，避免只按池号定位。
  return pg_shard_manager.start_pg_operation_active<
    crimson::osd::ScrubMessage
    >(m, conn, m->get_min_epoch(), m->get_spg());
}

// 在主核接收显式下线确认，与地图确认共享同一完成信号。
seastar::future<> OSD::handle_mark_me_down(
  crimson::net::ConnectionRef conn,
  Ref<MOSDMarkMeDown> m)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 只有预停机窗口内的消息可以解除等待。
  if (pg_shard_manager.is_prestop()) {
    got_stop_ack("handle_mark_me_down");
  }
  co_return;
}

// 恢复与回填子请求沿现有映射进入 PG，不能借迟到消息重建 PG。
seastar::future<> OSD::handle_recovery_subreq(
  crimson::net::ConnectionRef conn,
  Ref<MOSDFastDispatchOp> m)
{
  return pg_shard_manager.start_pg_operation_active<RecoverySubRequest>(
    conn, std::move(m));
}

vector<DaemonHealthMetric> OSD::get_health_metrics()
{
  LOG_PREFIX(OSD::get_health_metrics);
  vector<DaemonHealthMetric> metrics;

  const utime_t now = ceph_clock_now();
  utime_t oldest_secs = now;
  utime_t too_old = now;
  too_old -= local_conf()->osd_op_complaint_time;
  int slow = 0;
  ClientRequest::ICRef oldest_op;
  map<uint64_t, int> slow_op_pools;
  bool log_aggregated_slow_op = local_conf()->osd_aggregated_slow_ops_logging;
  auto count_slow_ops = [&](const ClientRequest& op) {
    if (op.get_started() < too_old) {
      std::stringstream ss;
      ss << "slow request ";
      op.print(ss);
      ss << " initiated "
         << op.get_started();
      WARN("{}", ss.str());
      if (log_aggregated_slow_op) {
        uint64_t pool_id = op.get_pgid().pgid.m_pool;
        if (pool_id > 0 && pool_id <= (uint64_t) osdmap->get_pool_max()) {
          slow_op_pools[pool_id]++;
        }
      } else {
        clog->warn() << ss.str();
      }
      ++slow;
      if (!oldest_op || op.get_started() < oldest_op->get_started()) {
        oldest_op = &op;
      }
    }
  };

  auto& op_registry = get_shard_services().get_registry();
  op_registry.visit_ops_in_flight(count_slow_ops);
  if (slow) {
    std::stringstream ss;
    ss << __func__ << " reporting " << slow << " slow ops, oldest is ";
    ceph_assert(oldest_op);
    oldest_op->print(ss);
    ERROR("{}", ss.str());
    if (log_aggregated_slow_op && !slow_op_pools.empty()) {
      std::stringstream ss;
      auto slow_pool_it = std::max_element(slow_op_pools.begin(), slow_op_pools.end(),
                             [](std::pair<uint64_t, int> p1, std::pair<uint64_t, int> p2) {
                               return p1.second < p2.second;
                             });
      if (osdmap->get_pools().find(slow_pool_it->first) != osdmap->get_pools().end()) {
        string pool_name = osdmap->get_pool_name(slow_pool_it->first);
        ss << "slow requests (most affected pool [ '"
           << pool_name
           << "' : "
           << slow_pool_it->second
           << " ])";
      }
      WARN("{}", ss.str());
      clog->warn() << ss.str();
    }
    oldest_secs = now - oldest_op->get_started();
    metrics.emplace_back(daemon_metric::SLOW_OPS, slow, oldest_secs);
  }

  {
    auto threshold = local_conf().get_val<int64_t>("high_debug_level_threshold");
    auto [count, max_level] = DebugLevelGuard::count_elevated(
      local_conf()->subsys, threshold);
    metrics.emplace_back(daemon_metric::HIGH_DEBUG_LEVEL, count, max_level);
  }

  return metrics;
}

// 检查运行中的实例是否仍与地图登记的在线端点一致。
bool OSD::should_restart() const
{
  LOG_PREFIX(OSD::should_restart);
  // 被标记下线时需要重新申请上线。
  if (!osdmap->is_up(whoami)) {
    INFO("map e {} marked osd.{} down",
	 osdmap->get_epoch(), whoami);
    return true;
  // 公网地址不同意味着客户端看到的端点与本机不符。
  } else if (osdmap->get_addrs(whoami) != public_msgr->get_myaddrs()) {
    ERROR("map e {} had wrong client addr ({} != my {})",
	  osdmap->get_epoch(),
	  osdmap->get_addrs(whoami),
	  public_msgr->get_myaddrs());
    return true;
  // 集群网地址也必须一致，否则对端仍会连接旧地址。
  } else if (osdmap->get_cluster_addrs(whoami) != cluster_msgr->get_myaddrs()) {
    ERROR("map e {} had wrong cluster addr ({} != my {})",
	  osdmap->get_epoch(),
	  osdmap->get_cluster_addrs(whoami),
	  cluster_msgr->get_myaddrs());
    return true;
  } else {
    // 在线且两个网络的地址都一致时维持当前实例状态。
    return false;
  }
}

// 将纠删码子读写和回复转换为同一种 PG 操作。
template <class MessageRefT>
seastar::future<>
OSD::handle_some_ec_messages(crimson::net::ConnectionRef conn, MessageRefT&& m)
{
  // 先解码消息载荷，使操作可取得路由所需的信息。
  m->decode_payload();
  //m->set_features(conn->get_features());
  // 此处丢弃操作编号和完成句柄，分发返回不等待纠删码操作结束。
  (void) pg_shard_manager.start_pg_operation<ECRepRequest>(
    std::move(conn),
    std::forward<MessageRefT>(m));
  co_return;
}


// 重新进入上线协商，保留进程首次上线版本。
seastar::future<> OSD::restart()
{
  // 取消当前周期任务，避免沿用旧上线状态继续上报。
  beacon_timer.cancel();
  tick_timer.cancel();
  stats_timer.cancel();
  // 清空各核本次上线版本，等待新地图重新赋值。
  co_await pg_shard_manager.set_up_epoch(0);
  // 以当前地图为新基准，拒绝凭原有上线记录直接激活。
  bind_epoch = osdmap->get_epoch();
  // TODO: promote to shutdown if being marked down for multiple times
  // rebind messengers
  // 重新查询监视器版本范围，此处没有执行通信端重新绑定。
  co_await start_boot();
}

// 通知外层主循环退出，完整资源清理由停止流程执行。
seastar::future<> OSD::shutdown()
{
  LOG_PREFIX(OSD::shutdown);
  INFO("shutting down per osdmap");
  abort_source.request_abort();
  co_return;
}

// 向监视器报告当前地图和最近一次统计覆盖的清洁进度。
seastar::future<> OSD::send_beacon()
{
  LOG_PREFIX(OSD::send_beacon);
  // 离开激活状态后，即使定时回调已触发也跳过发送。
  if (!pg_shard_manager.is_active()) {
    co_return;
  }
  // 携带清洁下界、上次完整清理核查时间和信标周期。
  auto beacon = crimson::make_message<MOSDBeacon>(osdmap->get_epoch(),
                                    min_last_epoch_clean,
                                    superblock.last_purged_snaps_scrub,
                                    local_conf()->osd_beacon_report_interval);
  // 附上参与下界计算的全部 PG，供监视器判断覆盖范围。
  beacon->pgs = min_last_epoch_clean_pgs;
  DEBUG("{}", *beacon);
  // 等待发送链返回，不在这里等待地图变化。
  co_await monc->send_message(std::move(beacon));
}

seastar::future<double> OSD::run_bench(int64_t count, int64_t bsize, int64_t osize, int64_t onum) {
    LOG_PREFIX(OSD::run_bench);
    DEBUG();
    std::vector<seastar::future<>> futures;
    std::vector<seastar::future<>> cleanup_futures;
    
    auto collection_future = store.get_sharded_store().open_collection(
      coll_t::meta());
    auto collection_ref = co_await std::move(collection_future);
    ceph::os::Transaction cleanup_t;

    if (osize && onum) {
      std::string data(osize, 'a');
      ceph::buffer::list bl;
      bl.append(data);

      for (int i = 0; i < onum; ++i) {
        ceph::os::Transaction t;
        std::string oid_str = fmt::format("disk_bw_test_{}", i);
        ghobject_t oid(hobject_t(sobject_t(object_t(oid_str), 0)),
                        ghobject_t::NO_GEN,
                        shard_id_t::NO_SHARD);
        t.write(coll_t::meta(), oid, 0, data.size(), bl);
        futures.push_back(store.get_sharded_store().do_transaction(
          collection_ref, std::move(t)));
        cleanup_t.remove(coll_t::meta(), oid);
        cleanup_futures.push_back(store.get_sharded_store().do_transaction(
          collection_ref, std::move(cleanup_t)));
      }
    }

    co_await seastar::when_all_succeed(futures.begin(), futures.end());
    std::mt19937 gen(std::random_device{}());
    std::vector<seastar::future<>> futures_bench;
    auto start = std::chrono::steady_clock::now();

    for (int i = 0; i < count / bsize; ++i) {
      ceph::os::Transaction t;
      ceph::buffer::ptr bp(bsize);
      std::generate_n(bp.c_str(), bp.length(), [&gen]() {
          return static_cast<char>(gen() & 0xff);
      });
      ceph::buffer::list bl(bsize);
      bl.push_back(std::move(bp));
      bl.rebuild_page_aligned();

      std::string oid_str;
      uint64_t offset = 0;
      if (onum && osize) {
        oid_str = fmt::format("disk_bw_test_{}", (int)(gen() % onum));
        offset = gen() % (osize / bsize) * bsize;
      } else {
        oid_str = fmt::format("disk_bw_test_{}", i * bsize);
      }
      ghobject_t oid(hobject_t(sobject_t(object_t(oid_str), 0)));

      t.write(coll_t::meta(), oid, offset, bsize, bl);

      futures_bench.push_back(store.get_sharded_store().do_transaction(
        collection_ref, std::move(t)));

      if (!onum || !osize) {
        cleanup_t.remove(coll_t::meta(), oid);
        cleanup_futures.push_back(store.get_sharded_store().do_transaction(
          collection_ref, std::move(cleanup_t)));
      }
    }
    co_await seastar::when_all_succeed(futures_bench.begin(), futures_bench.end());
    auto end = std::chrono::steady_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();
    co_await seastar::when_all_succeed(cleanup_futures.begin(), cleanup_futures.end());
    co_return elapsed;
}

// 按本机 PG 的目标集合和实际服务集合刷新心跳对端。
seastar::future<> OSD::update_heartbeat_peers()
{
  // 未激活时不重新选择对端。
  if (!pg_shard_manager.is_active()) {
    co_return;
  }

  // 遍历已登记的 PG，用当前地图重新计算放置关系。
  pg_shard_manager.for_each_pgid([this](auto &pgid) {
    vector<int> up, acting;
    osdmap->pg_to_up_acting_osds(pgid.pgid,
                                 &up, nullptr,
                                 &acting, nullptr);
    // 同时覆盖预期放置和实际服务成员，迁移期间二者可能不同。
    for (int osd : boost::join(up, acting)) {
      // 跳过空槽和自身，避免建立无效心跳。
      if (osd == CRUSH_ITEM_NONE || osd == whoami) {
        continue;
      } else {
        // 以当前版本登记对端，供心跳模块判断信息新旧。
        heartbeat->add_peer(osd, osdmap->get_epoch());
      }
    }
  });
  // 汇总完全部 PG 后统一调整对端列表。
  heartbeat->update_peers(whoami);
}

// 从线上消息提取对等事件并移交给具体 PG 的状态机。
seastar::future<> OSD::handle_peering_op(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPeeringOp> m)
{
  LOG_PREFIX(OSD::handle_peering_op);
  const int from = m->get_source().num();
  DEBUG("{} from {}", m->get_spg(), from);
  // 先注入连接协商特性，再构造对应的事件。
  m->set_features(conn->get_features());
  // 临时独占事件对象，将其中内容移入异步操作。
  std::unique_ptr<PGPeeringEvent> evt(m->get_event());
  return pg_shard_manager.start_pg_operation<RemotePeeringEvent>(
    conn,
    // 以发送方编号和消息携带的分片号构造来源标识。
    pg_shard_t{from, m->get_spg().shard},
    m->get_spg(),
    std::move(*evt)).second;
}

// 将批量删除拆成独立对等事件，统一等待各操作返回。
seastar::future<> OSD::handle_pg_remove(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGRemove> m)
{
  LOG_PREFIX(OSD::handle_pg_remove);
  const int from = m->get_source().num();
  std::vector<seastar::future<>> futs;
  // 每个目标保留自己的分片号并沿用同一消息版本。
  for (auto &pg : m->pg_list) {
    DEBUG("{} from {}", pg, from);
    futs.emplace_back(
      // 请求状态机启动删除，实际清理由后续状态转换驱动。
      pg_shard_manager.start_pg_operation<RemotePeeringEvent>(
	conn,
	pg_shard_t{from, pg.shard},
	pg,
	m->get_epoch(),
	m->get_epoch(),
	PeeringState::DeleteStart()).second);
  }
  // 所有操作都成功才整体成功，任一失败向分发链传播。
  return seastar::when_all_succeed(std::move(futs));
}

// 在主核将地图要求的最低 OSD 发行版同步到存储元数据。
seastar::future<> OSD::check_osdmap_features()
{
  LOG_PREFIX(OSD::check_osdmap_features);
  assert(seastar::this_shard_id() == PRIMARY_CORE);
  // 版本未变时省去重复写入。
  if (osdmap->require_osd_release != last_require_osd_release) {
    DEBUG("updating require_osd_release from {} to {}",
          to_string(last_require_osd_release),
          to_string(osdmap->require_osd_release));
    // 先更新内存缓存再异步写入，写失败时此处没有恢复旧缓存。
    last_require_osd_release = osdmap->require_osd_release;
    co_await store.write_meta(
        "require_osd_release",
        stringify((int)osdmap->require_osd_release));
  }
}

// 合并显式回包与地图下线两种确认，只有先到的一方兑现承诺。
void OSD::got_stop_ack(const char* from)
{
  LOG_PREFIX(OSD::got_stop_ack);
  // 检查和兑现之间不让出主核，重复确认只留下记录。
  if (!stop_acked.available()) {
    INFO("osd.{}: stop acked via {}", whoami, from);
    stop_acked.set_value();
  } else {
    DEBUG("osd.{}: stop already acked, ignoring {}", whoami, from);
  }
}

// 保留消息入口，限时等待监视器把本实例标记为下线。
seastar::future<> OSD::prepare_to_stop()
{
  // 没有地图或本机已下线时无需请求确认。
  if (osdmap && osdmap->is_up(whoami)) {
    // 发送前先进入预停机，以便立即到达的确认也能生效。
    pg_shard_manager.set_prestop();
    const auto timeout =
      // 将配置的浮点秒转换为毫秒，作为整个发送与等待过程的期限。
      std::chrono::duration_cast<std::chrono::milliseconds>(
	std::chrono::duration<double>(
	  local_conf().get_val<double>("osd_mon_shutdown_timeout")));

    try {
      // 用同一截止时间覆盖消息发送及其后的确认等待。
      co_await seastar::with_timeout(
        seastar::timer<>::clock::now() + timeout,
        monc->send_message(
	  // 携带地图登记的地址和版本，末尾标志要求监视器回复。
	  crimson::make_message<MOSDMarkMeDown>(
	    monc->get_fsid(),
	    whoami,
	    osdmap->get_addrs(whoami),
	    osdmap->get_epoch(),
	    true)).then([this] {
	// 已提前到达的确认会让共享等待立即就绪。
	return stop_acked.get_shared_future();
      }));
    // 仅吞掉超时以继续停机，其他异常仍会传给调用方。
    } catch (seastar::timed_out_error&) {}
  }
}

}
