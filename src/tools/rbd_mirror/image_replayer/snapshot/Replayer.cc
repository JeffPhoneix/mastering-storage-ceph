// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Replayer.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "common/perf_counters_key.h"
#include "include/stringify.h"
#include "common/Timer.h"
#include "cls/rbd/cls_rbd_client.h"
#include "json_spirit/json_spirit.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/deep_copy/Handler.h"
#include "librbd/deep_copy/ImageCopyRequest.h"
#include "librbd/deep_copy/SnapshotCopyRequest.h"
#include "librbd/mirror/ImageStateUpdateRequest.h"
#include "librbd/mirror/snapshot/CreateNonPrimaryRequest.h"
#include "librbd/mirror/snapshot/GetImageStateRequest.h"
#include "librbd/mirror/snapshot/ImageMeta.h"
#include "librbd/mirror/snapshot/UnlinkPeerRequest.h"
#include "tools/rbd_mirror/InstanceWatcher.h"
#include "tools/rbd_mirror/PoolMetaCache.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/image_replayer/CloseImageRequest.h"
#include "tools/rbd_mirror/image_replayer/ReplayerListener.h"
#include "tools/rbd_mirror/image_replayer/Utils.h"
#include "tools/rbd_mirror/image_replayer/snapshot/ApplyImageStateRequest.h"
#include "tools/rbd_mirror/image_replayer/snapshot/StateBuilder.h"
#include "tools/rbd_mirror/image_replayer/snapshot/Utils.h"

#include <set>
#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::snapshot::" \
                           << "Replayer: " << this << " " << __func__ << ": "

extern PerfCounters *g_snapshot_perf_counters;

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {

namespace {

double round_to_two_places(double value) {
  return abs(round(value * 100) / 100);
}

template<typename I>
std::pair<uint64_t, librbd::SnapInfo*> get_newest_mirror_snapshot(
    I* image_ctx) {
  for (auto snap_info_it = image_ctx->snap_info.rbegin();
       snap_info_it != image_ctx->snap_info.rend(); ++snap_info_it) {
    const auto& snap_ns = snap_info_it->second.snap_namespace;
    auto mirror_ns = std::get_if<
      cls::rbd::MirrorSnapshotNamespace>(&snap_ns);
    if (mirror_ns == nullptr || !mirror_ns->complete) {
      continue;
    }

    return {snap_info_it->first, &snap_info_it->second};
  }

  return {CEPH_NOSNAP, nullptr};
}

} // anonymous namespace

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 让任一端的映像变化都能唤醒同一条扫描链。
template <typename I>
struct Replayer<I>::C_UpdateWatchCtx : public librbd::UpdateWatchCtx {
  // 借用回放器，注销两端观察者之前须保持有效。
  Replayer<I>* replayer;

  // 注册时绑定所属回放器，不区分通知来自哪一端。
  C_UpdateWatchCtx(Replayer<I>* replayer) : replayer(replayer) {
  }

  // 将更新交给状态机决定是立即扫描还是记下重扫请求。
  void handle_notify() override {
     replayer->handle_image_update_notify();
  }
};

// 在一次深复制期间接收读取统计与可用于续传的对象进度。
template <typename I>
struct Replayer<I>::DeepCopyHandler : public librbd::deep_copy::Handler {
  // 复制结束前由回放器持有本处理器。
  Replayer *replayer;

  // 将本轮复制的回调定位到发起它的回放实例。
  DeepCopyHandler(Replayer* replayer) : replayer(replayer) {
  }

  // 转交本次读取字节数，不能用它推算连续完成的对象位置。
  void handle_read(uint64_t bytes_read) override {
    replayer->handle_copy_image_read(bytes_read);
  }

  // 向回放器报告对象进度，返回零让深复制继续运行。
  int update_progress(uint64_t object_number, uint64_t object_count) override {
    replayer->handle_copy_image_progress(object_number, object_count);
    return 0;
  }
};

// 分别保存站点标识和池内对等端标识，并为每个回放实例建立状态锁。
template <typename I>
Replayer<I>::Replayer(
    Threads<I>* threads,
    InstanceWatcher<I>* instance_watcher,
    const std::string& local_mirror_uuid,
    const std::string& local_mirror_peer_uuid,
    PoolMetaCache* pool_meta_cache,
    StateBuilder<I>* state_builder,
    ReplayerListener* replayer_listener)
  : m_threads(threads),
    m_instance_watcher(instance_watcher),
    m_local_mirror_uuid(local_mirror_uuid),
    m_local_mirror_peer_uuid(local_mirror_peer_uuid),
    m_pool_meta_cache(pool_meta_cache),
    m_state_builder(state_builder),
    m_replayer_listener(replayer_listener),
    m_lock(ceph::make_mutex(librbd::util::unique_lock_name(
      "rbd::mirror::image_replayer::snapshot::Replayer", this))) {
  dout(10) << dendl;
}

// 析构时核实关闭流程已经清理所有直接回调入口。
template <typename I>
Replayer<I>::~Replayer() {
  dout(10) << dendl;

  {
    std::unique_lock locker{m_lock};
    unregister_perf_counters();
  }

  // 进入终态还不够，观察者和深复制处理器都必须已解绑。
  ceph_assert(m_state == STATE_COMPLETE);
  ceph_assert(m_update_watch_ctx == nullptr);
  ceph_assert(m_deep_copy_handler == nullptr);
}

// 先解析远端对等关系，再依次订阅两端更新。
template <typename I>
void Replayer<I>::init(Context* on_finish) {
  dout(10) << dendl;

  // 只允许从未启动状态进入初始化。
  ceph_assert(m_state == STATE_INIT);

  std::string remote_fsid;
  // 从远端映像的元数据池连接取得集群标识。
  librados::Rados remote_rados(m_state_builder->remote_image_ctx->md_ctx);
  int r = remote_rados.cluster_fsid(&remote_fsid);
  // 此分支只记录错误并返回，未完成传入的初始化回调。
  if (r < 0) {
    derr << "failed to retrieve remote cluster fsid: " << cpp_strerror(r)
	 << dendl;
    return;
  }

  RemotePoolMeta remote_pool_meta;
  // 池编号只在集群内有意义，因此用远端集群标识和池编号共同查找。
  r = m_pool_meta_cache->get_remote_pool_meta(
    remote_fsid, m_state_builder->remote_image_ctx->md_ctx.get_id(),
    &remote_pool_meta);
  // 查询失败或本站在远端没有对等端标识时都不能订阅。
  if (r < 0 || remote_pool_meta.mirror_peer_uuid.empty()) {
    derr << "failed to retrieve mirror peer uuid from remote pool" << dendl;
    m_state = STATE_COMPLETE;
    // 原样投递查询返回码，标识为空时这里没有额外设置负错误码。
    m_threads->work_queue->queue(on_finish, r);
    return;
  }

  // 保存远端快照对等端集合中代表本站的标识。
  m_remote_mirror_peer_uuid = remote_pool_meta.mirror_peer_uuid;
  dout(10) << "local_mirror_peer_uuid=" << m_local_mirror_peer_uuid
           << ", remote_mirror_peer_uuid=" << m_remote_mirror_peer_uuid
           << dendl;

  {
    auto local_image_ctx = m_state_builder->local_image_ctx;
    // 在映像读锁下取得一致的本地名称和池信息。
    std::shared_lock image_locker{local_image_ctx->image_lock};
    m_image_spec = image_replayer::util::compute_image_spec(
      local_image_ctx->md_ctx, local_image_ctx->name);
  }

  {
    std::unique_lock locker{m_lock};
    register_perf_counters();
  }

  // 初始化和关闭不能同时占用同一个完成回调位置。
  ceph_assert(m_on_init_shutdown == nullptr);
  m_on_init_shutdown = on_finish;

  // 先注册本地观察者，远端注册失败时需撤销它。
  register_local_update_watcher();
}

// 将停止意图交给正在运行的阶段，空闲时直接开始注销。
template <typename I>
void Replayer<I>::shut_down(Context* on_finish) {
  dout(10) << dendl;

  // 在同一临界区记录关闭回调并切换状态，防止更新通知重新启动空闲实例。
  std::unique_lock locker{m_lock};
  ceph_assert(m_on_init_shutdown == nullptr);
  m_on_init_shutdown = on_finish;
  // 关闭结果与之前向外层报告的回放错误分开。
  m_error_code = 0;
  m_error_description = "";

  // 初始化须已交还回调，交换后保留旧状态以判断是否有推进中的工作。
  ceph_assert(m_state != STATE_INIT);
  auto state = STATE_COMPLETE;
  std::swap(m_state, state);

  // 运行中的扫描或复制将在后续中断检查处接手注销。
  if (state == STATE_REPLAYING) {
    // if a sync request was pending, request a cancelation
    // 只尝试撤销尚在等待的同步申请，不能据此认定对象复制已停止。
    m_instance_watcher->cancel_sync_request(
      m_state_builder->local_image_ctx->id);

    // TODO interrupt snapshot copy and image copy state machines even if remote
    // cluster is unreachable
    dout(10) << "shut down pending on completion of snapshot replay" << dendl;
    // 仍有回调可能访问观察者，此处不抢先注销。
    return;
  }
  // 无需等待回放链交接，放锁后从远端观察者开始清理。
  locker.unlock();

  unregister_remote_update_watcher();
}

// 当前刷新接口只异步返回成功，不等待进度写入或对象复制。
template <typename I>
void Replayer<I>::flush(Context* on_finish) {
  dout(10) << dendl;

  // TODO
  // 完成回调排入工作队列，与快照完成标记没有先后保证。
  m_threads->work_queue->queue(on_finish, 0);
}

template <typename I>
bool Replayer<I>::get_replay_status(std::string* description,
                                    Context* on_finish) {
  dout(10) << dendl;

  std::unique_lock locker{m_lock};
  if (m_state != STATE_REPLAYING && m_state != STATE_IDLE) {
    locker.unlock();

    derr << "replay not running" << dendl;
    on_finish->complete(-EAGAIN);
    return false;
  }

  std::shared_lock local_image_locker{
    m_state_builder->local_image_ctx->image_lock};
  auto [local_snap_id, local_snap_info] = get_newest_mirror_snapshot(
    m_state_builder->local_image_ctx);

  std::shared_lock remote_image_locker{
    m_state_builder->remote_image_ctx->image_lock};
  auto [remote_snap_id, remote_snap_info] = get_newest_mirror_snapshot(
    m_state_builder->remote_image_ctx);

  if (remote_snap_info == nullptr) {
    remote_image_locker.unlock();
    local_image_locker.unlock();
    locker.unlock();

    derr << "remote image does not contain mirror snapshots" << dendl;
    on_finish->complete(-EAGAIN);
    return false;
  }

  std::string replay_state = "idle";
  if (m_remote_snap_id_end != CEPH_NOSNAP) {
    replay_state = "syncing";
  }

  json_spirit::mObject root_obj;
  root_obj["replay_state"] = replay_state;
  root_obj["remote_snapshot_timestamp"] =
    static_cast<int64_t>(remote_snap_info->timestamp.sec());
  if (m_perf_counters) {
    m_perf_counters->tset(l_rbd_mirror_snapshot_remote_timestamp,
                          remote_snap_info->timestamp);
  }

  auto matching_remote_snap_id = util::compute_remote_snap_id(
    m_state_builder->local_image_ctx->image_lock,
    m_state_builder->local_image_ctx->snap_info,
    local_snap_id, m_state_builder->remote_mirror_uuid);
  auto matching_remote_snap_it =
    m_state_builder->remote_image_ctx->snap_info.find(matching_remote_snap_id);
  if (matching_remote_snap_id != CEPH_NOSNAP &&
      matching_remote_snap_it !=
        m_state_builder->remote_image_ctx->snap_info.end()) {
    // use the timestamp from the matching remote image since
    // the local snapshot would just be the time the snapshot was
    // synced and not the consistency point in time.
    root_obj["local_snapshot_timestamp"] =
      static_cast<int64_t>(matching_remote_snap_it->second.timestamp.sec());
    if (m_perf_counters) {
      m_perf_counters->tset(l_rbd_mirror_snapshot_local_timestamp,
                            matching_remote_snap_it->second.timestamp);
    }
  }

  matching_remote_snap_it = m_state_builder->remote_image_ctx->snap_info.find(
    m_remote_snap_id_end);
  if (m_remote_snap_id_end != CEPH_NOSNAP &&
      matching_remote_snap_it !=
        m_state_builder->remote_image_ctx->snap_info.end()) {
    root_obj["syncing_snapshot_timestamp"] =
      static_cast<int64_t>(remote_snap_info->timestamp.sec());

    if (m_local_object_count > 0) {
      root_obj["syncing_percent"] =
	100 * m_local_mirror_snap_ns.last_copied_object_number /
	m_local_object_count;
    } else {
      // Set syncing_percent to 0 if m_local_object_count has
      // not yet been set (last_copied_object_number may be > 0
      // if the sync is being resumed).
      root_obj["syncing_percent"] = 0;
    }
  }

  m_bytes_per_second(0);
  auto bytes_per_second = m_bytes_per_second.get_average();
  root_obj["bytes_per_second"] = round_to_two_places(bytes_per_second);

  auto bytes_per_snapshot = boost::accumulators::rolling_mean(
    m_bytes_per_snapshot);
  root_obj["bytes_per_snapshot"] = round_to_two_places(bytes_per_snapshot);

  root_obj["last_snapshot_sync_seconds"] = m_last_snapshot_sync_seconds;
  root_obj["last_snapshot_bytes"] = m_last_snapshot_bytes;

  auto pending_bytes = bytes_per_snapshot * m_pending_snapshots;
  if (bytes_per_second > 0 && m_pending_snapshots > 0) {
    std::uint64_t seconds_until_synced = round_to_two_places(
      pending_bytes / bytes_per_second);
    if (seconds_until_synced >= std::numeric_limits<uint64_t>::max()) {
      seconds_until_synced = std::numeric_limits<uint64_t>::max();
    }

    root_obj["seconds_until_synced"] = seconds_until_synced;
  }

  *description = json_spirit::write(
    root_obj, json_spirit::remove_trailing_zeros);

  local_image_locker.unlock();
  remote_image_locker.unlock();
  locker.unlock();
  on_finish->complete(-EEXIST);
  return true;
}

// 在运行期间用最新镜像快照重新判断远端角色。
template <typename I>
bool Replayer<I>::is_remote_primary() {
  auto remote_image_ctx = m_state_builder->remote_image_ctx;
  // 读锁下逆序查找，避免刷新期间混读两版快照历史。
  std::shared_lock image_locker{remote_image_ctx->image_lock};
  for (auto snap_info_it = remote_image_ctx->snap_info.rbegin();
       snap_info_it != remote_image_ctx->snap_info.rend(); ++snap_info_it) {
    const auto& snap_ns = snap_info_it->second.snap_namespace;
    auto mirror_ns = std::get_if<
      cls::rbd::MirrorSnapshotNamespace>(&snap_ns);
    // 首个镜像快照即决定结果，已降级的主快照也不符合条件。
    if (mirror_ns != nullptr) {
      return mirror_ns->state == cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY;
    }
  }
  // 没有镜像快照时不能据此执行重同步。
  return false;
}

// 每轮从本地镜像元数据重新检查重同步请求和名称变化。
template <typename I>
void Replayer<I>::load_local_image_meta() {
  dout(10) << dendl;

  {
    // reset state in case new snapshot is added while we are scanning
    // 与更新回调共用状态锁，从此处开始收集本轮新增通知。
    std::unique_lock locker{m_lock};
    m_image_updated = false;
  }

  bool update_status = false;
  {
    auto local_image_ctx = m_state_builder->local_image_ctx;
    // 在本地映像读锁下重新取得当前名称和所属池。
    std::shared_lock image_locker{local_image_ctx->image_lock};
    auto image_spec = image_replayer::util::compute_image_spec(
      local_image_ctx->md_ctx, local_image_ctx->name);
    // 名称等标识变化时刷新缓存，并在离开映像锁后通知外层。
    if (m_image_spec != image_spec) {
      m_image_spec = image_spec;
      update_status = true;
    }
  }
  // 只有标识改变才需要重新发布状态。
  if (update_status) {
    std::unique_lock locker{m_lock};
    unregister_perf_counters();
    register_perf_counters();
    // 将通知排队，避免在状态锁内直接回调外层。
    notify_status_updated();
  }

  // 复用引导阶段创建的元数据对象，不能在每轮扫描中覆盖它。
  ceph_assert(m_state_builder->local_image_meta != nullptr);
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_load_local_image_meta>(this);
  // 读取完成后才继续检查远端映像是否过期。
  m_state_builder->local_image_meta->load(ctx);
}

// 复用的 ImageMeta 遇到 -ENOENT 会保留原有重同步标志，后续仍会检查它。
template <typename I>
void Replayer<I>::handle_load_local_image_meta(int r) {
  dout(10) << "r=" << r << dendl;

  // 其他读错误结束回放，避免依据未确认的重同步状态继续。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to load local image-meta: " << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to load local image-meta");
    return;
  }

  // 先刷新远端，后面需要依据其最新角色决定是否重建。
  refresh_remote_image();
}

// 仅在缓存失效时发起远端刷新。
template <typename I>
void Replayer<I>::refresh_remote_image() {
  // 无需刷新就直接进入本地检查，不等待异步回调。
  if (!m_state_builder->remote_image_ctx->state->is_refresh_required()) {
    refresh_local_image();
    return;
  }

  dout(10) << dendl;
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_refresh_remote_image>(this);
  // 刷新远端快照表后再判定主从关系。
  m_state_builder->remote_image_ctx->state->refresh(ctx);
}

// 远端刷新完成是检查本地重同步标志的前提。
template <typename I>
void Replayer<I>::handle_refresh_remote_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 刷新失败交给统一终止路径，不能继续使用旧的远端角色。
  if (r < 0) {
    derr << "failed to refresh remote image: " << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to refresh remote image");
    return;
  }

  // 远端状态就绪，继续检查本地是否需要刷新。
  refresh_local_image();
}

// 区分显式要求重建副本与普通的增量复制或续传。
template <typename I>
void Replayer<I>::refresh_local_image() {
  // 仅在本地提出重同步且远端仍为主时退出当前回放。
  if (m_state_builder->local_image_meta->resync_requested &&
      is_remote_primary()) {
    // 持状态锁先发布重同步标志，外层收到通知时可据此选择重建。
    std::unique_lock locker{m_lock};
    m_resync_requested = true;

    dout(10) << "local image resync requested" << dendl;
    // 正常停止并保留重同步原因，由外层负责后续处置。
    handle_replay_complete(&locker, 0, "resync requested");
    return;
  }
  // 本地快照表仍有效时省去刷新，直接持状态锁扫描。
  if (!m_state_builder->local_image_ctx->state->is_refresh_required()) {
    std::unique_lock locker{m_lock};
    // 传入锁对象，扫描可在发起异步操作前主动释放它。
    scan_local_mirror_snapshots(&locker);
    return;
  }

  dout(10) << dendl;
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_refresh_local_image>(this);
  // 需要刷新时等本地映像状态更新后再选择复制起点。
  m_state_builder->local_image_ctx->state->refresh(ctx);
}

// 将异步刷新路径接回与缓存有效时相同的扫描入口。
template <typename I>
void Replayer<I>::handle_refresh_local_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 本地刷新失败后无法安全选择续传位置，停止本次回放。
  if (r < 0) {
    derr << "failed to refresh local image: " << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to refresh local image");
    return;
  }

  // 锁住状态转换，避免关闭与选择下一步并发执行。
  std::unique_lock locker{m_lock};
  scan_local_mirror_snapshots(&locker);
}

// 按编号从旧到新确定本地增量基线、未完成终点和可清理快照。
template <typename I>
void Replayer<I>::scan_local_mirror_snapshots(
    std::unique_lock<ceph::mutex>* locker) {
  // 刷新期间可能已请求关闭，中断处理会接管锁并启动注销。
  if (is_replay_interrupted(locker)) {
    return;
  }

  dout(10) << dendl;

  // 清除上轮本地边界和进度，零起点表示尚无完整基线。
  m_local_snap_id_start = 0;
  m_local_snap_id_end = CEPH_NOSNAP;
  m_local_mirror_snap_ns = {};
  m_local_object_count = 0;

  // 两端快照编号独立，远端起点需从来源记录重新推导。
  m_remote_snap_id_start = 0;
  m_remote_snap_id_end = CEPH_NOSNAP;
  m_remote_mirror_snap_ns = {};

  // 暂存可删编号，扫描结束后还要排除增量所需的最新基线。
  std::set<uint64_t> prune_snap_ids;

  auto local_image_ctx = m_state_builder->local_image_ctx;
  // 保持状态锁并共享读取本地快照表，防止遍历期间刷新使迭代器失效。
  std::shared_lock image_locker{local_image_ctx->image_lock};
  // 按递增顺序覆盖完整起点，在首个未完成的非主快照处停止。
  for (auto snap_info_it = local_image_ctx->snap_info.begin();
       snap_info_it != local_image_ctx->snap_info.end(); ++snap_info_it) {
    const auto& snap_ns = snap_info_it->second.snap_namespace;
    auto mirror_ns = std::get_if<
      cls::rbd::MirrorSnapshotNamespace>(&snap_ns);
    // 用户快照等其他命名空间不能作为镜像复制边界。
    if (mirror_ns == nullptr) {
      continue;
    }

    dout(15) << "local mirror snapshot: id=" << snap_info_it->first << ", "
             << "mirror_ns=" << *mirror_ns << dendl;
    // 复制命名空间内容，释放映像锁后仍需检查来源和进度。
    m_local_mirror_snap_ns = *mirror_ns;

    auto local_snap_id = snap_info_it->first;
    // 非主快照可能是已同步的基线，也可能记录中断的复制。
    if (mirror_ns->is_non_primary()) {
      // 完成项替换之前的起点，后续若出现未完成项仍需保留它。
      if (mirror_ns->complete) {
        // if remote has new snapshots, we would sync from here
        m_local_snap_id_start = local_snap_id;
        // 一旦选定未完成终点，就不应再遇到更晚的完整起点。
        ceph_assert(m_local_snap_id_end == CEPH_NOSNAP);
        const auto& peer_uuids = mirror_ns->mirror_peer_uuids;
        // 无依赖者或降级后只剩当前对端时，先列入候选而不立即删除。
        if (peer_uuids.empty() ||
            (mirror_ns->state == cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED &&
             peer_uuids.size() == 1 &&
             peer_uuids.count(m_local_mirror_peer_uuid) == 1)) {
          // no other peer will attempt to sync to this snapshot so store as
          // a candidate for removal
          prune_snap_ids.insert(local_snap_id);
        }
      // 已有完整基线且进度为零时，先删除可能缺少映像状态的未完成终点。
      } else if (mirror_ns->last_copied_object_number == 0 &&
                 m_local_snap_id_start > 0) {
        // snapshot might be missing image state, object-map, etc, so just
        // delete and re-create it if we haven't started copying data
        // objects. Also only prune this snapshot since we will need the
        // previous mirror snapshot for syncing. Special case exception for
        // the first non-primary snapshot since we know its snapshot is
        // well-formed because otherwise the mirror-image-state would have
        // forced an image deletion.
        // 本轮只清理这个可能不完整的终点，保留此前历史供重建使用。
        prune_snap_ids.clear();
        prune_snap_ids.insert(local_snap_id);
        break;
      } else {
        // start snap will be last complete mirror snapshot or initial
        // image revision
        // 有进度或没有旧基线时保留终点，待远端候选完整后读取本地状态。
        m_local_snap_id_end = local_snap_id;
        break;
      }
    // 角色切换后本地仍可能保留此前作为主端时的快照。
    } else if (mirror_ns->is_primary()) {
      // 只有完整主快照可作为切换后的基线。
      if (mirror_ns->complete) {
        const auto& peer_uuids = mirror_ns->mirror_peer_uuids;
        // 无其他依赖的旧主快照可列入清理候选，降级快照允许仅剩当前对端。
        if (peer_uuids.empty() ||
            (mirror_ns->state == cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED &&
             peer_uuids.size() == 1 &&
             peer_uuids.count(m_local_mirror_peer_uuid) == 1)) {
          // After relocation, the primary snapshots on the new secondary become
          // obsolete snapshots. They can be pruned if they are already unlinked.
          // Additionally, in this case, a demoted primary snapshot that is linked
          // to only a single remote (current primary) peer is safe to prune,
          // because no other peer depends on it waiting for sync.
          prune_snap_ids.insert(local_snap_id);
        }
        // 先记录最新完整主快照，稍后区分仍为主或已降级。
        m_local_snap_id_start = local_snap_id;
        ceph_assert(m_local_snap_id_end == CEPH_NOSNAP);
      } else {
        derr << "incomplete local primary snapshot" << dendl;
        // 不完整的本地主快照不能按非主复制中断恢复。
        handle_replay_complete(locker, -EINVAL,
                               "incomplete local primary snapshot");
        return;
      }
    } else {
      derr << "unknown local mirror snapshot state" << dendl;
      // 未知角色无法建立复制方向，按无效状态结束。
      handle_replay_complete(locker, -EINVAL,
                             "invalid local mirror snapshot state");
      return;
    }
  }
  // 已保存判断所需的副本，放开本地映像锁后再处理清理或远端扫描。
  image_locker.unlock();

  // 即使没有其他对等端引用，增量复制仍需保留最近的完整起点。
  if (m_local_snap_id_start > 0) {
    // remove candidate that is required for delta snapshot sync
    prune_snap_ids.erase(m_local_snap_id_start);
  }
  // 每轮只清理一个候选，完成后重新检查依赖。
  if (!prune_snap_ids.empty()) {
    // 释放状态锁，避免跨异步删除持锁。
    locker->unlock();

    // 选择编号最小的候选，删除前还会重新查询快照。
    auto prune_snap_id = *prune_snap_ids.begin();
    dout(5) << "pruning unused mirror snapshot " << prune_snap_id << dendl;
    // 将后续重扫交给删除完成路径。
    prune_mirror_snapshot(prune_snap_id);
    return;
  }

  // 存在完整起点或未完成终点时才有本地来源可核对。
  if (m_local_snap_id_start > 0 || m_local_snap_id_end != CEPH_NOSNAP) {
    // 非主快照必须来自当前复制源，不能把另一站点的编号当成远端起点。
    if (m_local_mirror_snap_ns.is_non_primary() &&
        m_local_mirror_snap_ns.primary_mirror_uuid !=
          m_state_builder->remote_mirror_uuid) {
      // 孤立快照表明正在强制提升，本次回放正常停止。
      if (m_local_mirror_snap_ns.is_orphan()) {
        dout(5) << "local image being force promoted" << dendl;
        handle_replay_complete(locker, 0, "orphan (force promoting)");
        return;
      }
      // TODO support multiple peers
      derr << "local image linked to unknown peer: "
           << m_local_mirror_snap_ns.primary_mirror_uuid << dendl;
      // 其他来源不匹配按未知对等端报错，不能自动切换复制源。
      handle_replay_complete(locker, -EEXIST,
                             "local image linked to unknown peer");
      return;
    // 本地已成为主端时停止接收远端数据，降级状态另行匹配。
    } else if (m_local_mirror_snap_ns.state ==
                 cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY) {
      dout(5) << "local image promoted" << dendl;
      handle_replay_complete(locker, 0, "force promoted");
      return;
    }

    dout(10) << "found local mirror snapshot: "
             << "local_snap_id_start=" << m_local_snap_id_start << ", "
             << "local_snap_id_end=" << m_local_snap_id_end << ", "
             << "local_snap_ns=" << m_local_mirror_snap_ns << dendl;
    // 完整非主快照可直接提供远端起点，未完成项的来源编号是目标。
    if (!m_local_mirror_snap_ns.is_primary() &&
        m_local_mirror_snap_ns.complete) {
      // our remote sync should start after this completed snapshot
      // 使用主端记录的编号，不能拿本地快照编号查询远端。
      m_remote_snap_id_start = m_local_mirror_snap_ns.primary_snap_id;
    }
  }

  // we don't have any mirror snapshots or only completed non-primary
  // mirror snapshots
  // 带着本地边界继续匹配远端，未完成终点也由这一步决定能否续传。
  scan_remote_mirror_snapshots(locker);
}

// 在远端历史中选择首个可用终点，并找出上次未解除的旧关联。
template <typename I>
void Replayer<I>::scan_remote_mirror_snapshots(
    std::unique_lock<ceph::mutex>* locker) {
  dout(10) << dendl;

  // 重新统计本轮候选数，后续候选只计数不替换选中的终点。
  m_pending_snapshots = 0;

  // 暂存可能过期的关联，必须等复制边界确定后才能解除。
  std::set<uint64_t> unlink_snap_ids;
  // 分别跟踪历史无法衔接和远端已降级，两者的退出原因不同。
  bool split_brain = false;
  bool remote_demoted = false;
  auto remote_image_ctx = m_state_builder->remote_image_ctx;
  // 在状态锁内共享读取远端表，保持角色判断与边界选择一致。
  std::shared_lock image_locker{remote_image_ctx->image_lock};
  // 沿时间顺序扫描全部记录，选到目标后仍需观察后续角色变化。
  for (auto snap_info_it = remote_image_ctx->snap_info.begin();
       snap_info_it != remote_image_ctx->snap_info.end(); ++snap_info_it) {
    const auto& snap_ns = snap_info_it->second.snap_namespace;
    auto mirror_ns = std::get_if<
      cls::rbd::MirrorSnapshotNamespace>(&snap_ns);
    // 普通用户快照不参与主从角色和复制区间判断。
    if (mirror_ns == nullptr) {
      continue;
    }

    dout(15) << "remote mirror snapshot: id=" << snap_info_it->first << ", "
             << "mirror_ns=" << *mirror_ns << dendl;
    // 每个镜像快照都更新降级状态，包括随后因未关联本站而跳过的项。
    remote_demoted = mirror_ns->is_demoted();
    // 无法识别的远端角色直接终止，避免沿错误方向复制。
    if (!mirror_ns->is_primary() && !mirror_ns->is_non_primary()) {
      derr << "unknown remote mirror snapshot state" << dendl;
      handle_replay_complete(locker, -EINVAL,
                             "invalid remote mirror snapshot state");
      return;
    // 只有远端登记了本站对等端标识的快照才参与边界匹配。
    } else if (mirror_ns->mirror_peer_uuids.count(m_remote_mirror_peer_uuid) ==
                 0) {
      dout(15) << "skipping remote snapshot due to missing mirror peer"
               << dendl;
      continue;
    }

    auto remote_snap_id = snap_info_it->first;
    // 有本地历史时需先对齐两端基线，不能简单从最早主快照开始。
    if (m_local_snap_id_start > 0 || m_local_snap_id_end != CEPH_NOSNAP) {
      // we have a local mirror snapshot
      // 本地是非主时，依据其记录的主端编号区分已完成区间与续传目标。
      if (m_local_mirror_snap_ns.is_non_primary()) {
        // previously validated that it was linked to remote
        // 本地扫描已排除关联到其他站点的非主快照。
        ceph_assert(m_local_mirror_snap_ns.primary_mirror_uuid ==
                      m_state_builder->remote_mirror_uuid);

        // 尚未选定终点时先收集旧关联，稍后排除仍需使用的两个端点。
        if (m_remote_snap_id_end == CEPH_NOSNAP) {
          // haven't found the end snap so treat this as a candidate for unlink
          unlink_snap_ids.insert(remote_snap_id);
        }
        // 本地已完成时跳过来源编号及其之前的项，保留最近匹配的远端起点。
        if (m_local_mirror_snap_ns.complete &&
            m_local_mirror_snap_ns.primary_snap_id >= remote_snap_id) {
          // skip past completed remote snapshot
          m_remote_snap_id_start = remote_snap_id;
          m_remote_mirror_snap_ns = *mirror_ns;
          dout(15) << "skipping synced remote snapshot " << remote_snap_id
                   << dendl;
          continue;
        // 本地未完成时只跳过严格更早的项，来源编号本身仍需参与选择。
        } else if (!m_local_mirror_snap_ns.complete &&
                   m_local_mirror_snap_ns.primary_snap_id > remote_snap_id) {
          // skip until we get to the in-progress remote snapshot
          dout(15) << "skipping synced remote snapshot " << remote_snap_id
                   << " while search for in-progress sync" << dendl;
          // 记录续传目标之前最近的关联快照，供增量复制使用。
          m_remote_snap_id_start = remote_snap_id;
          m_remote_mirror_snap_ns = *mirror_ns;
          continue;
        }
      // 本地原为主且已降级，要在新主端历史中寻找共同的切换点。
      } else if (m_local_mirror_snap_ns.state ==
                   cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED) {
        // find the matching demotion snapshot in remote image
        ceph_assert(m_local_snap_id_start > 0);
        // 同时匹配降级角色、本站来源和原本地编号，单凭编号不足以确认连续性。
        if (mirror_ns->state ==
              cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED &&
            mirror_ns->primary_mirror_uuid == m_local_mirror_uuid &&
            mirror_ns->primary_snap_id == m_local_snap_id_start) {
          dout(10) << "located matching demotion snapshot: "
                   << "remote_snap_id=" << remote_snap_id << ", "
                   << "local_snap_id=" << m_local_snap_id_start << dendl;
          // 找到共同降级点后采用远端编号为起点，并解除此前的分叉疑虑。
          m_remote_snap_id_start = remote_snap_id;
          split_brain = false;
          continue;
        // 尚未找到切换点时先记下疑似分叉，后续匹配仍能消除它。
        } else if (m_remote_snap_id_start == 0) {
          // still looking for our matching demotion snapshot
          dout(15) << "skipping remote snapshot " << remote_snap_id << " "
                   << "while searching for demotion" << dendl;
          split_brain = true;
          continue;
        }
      } else {
        // should not have been able to reach this
        // 本地仍为主或来源无效的情况应已在本地扫描中退出。
        ceph_assert(false);
      }
    // 没有本地基线时只接受远端主类快照作为初始目标。
    } else if (!mirror_ns->is_primary()) {
      dout(15) << "skipping non-primary remote snapshot" << dendl;
      continue;
    }

    // found candidate snapshot to sync
    // 通过筛选的快照都计入待处理数量，包括本轮目标。
    ++m_pending_snapshots;
    // 已选定最早的目标后，不让后面的快照覆盖它。
    if (m_remote_snap_id_end != CEPH_NOSNAP) {
      continue;
    }

    // first primary snapshot where were are listed as a peer
    // 保存远端编号及命名空间副本，释放映像锁后仍可判断完成状态。
    m_remote_snap_id_end = remote_snap_id;
    m_remote_mirror_snap_ns = *mirror_ns;
  }

  // 非零起点必须仍在远端表中，否则增量历史无法衔接。
  if (m_remote_snap_id_start != 0 &&
      remote_image_ctx->snap_info.count(m_remote_snap_id_start) == 0) {
    // the remote start snapshot was deleted out from under us
    derr << "failed to locate remote start snapshot: "
         << "snap_id=" << m_remote_snap_id_start << dendl;
    split_brain = true;
  }

  // 结束远端表访问，后续操作只依赖已保存的边界和快照信息。
  image_locker.unlock();

  // 存在分叉疑虑时先保留所有关联，不推进复制。
  if (!split_brain) {
    // 起点用于增量读取，终点用于本轮复制，两者都不能提前解除关联。
    unlink_snap_ids.erase(m_remote_snap_id_start);
    unlink_snap_ids.erase(m_remote_snap_id_end);
    // 有旧关联时优先补做上次可能中断的解除操作。
    if (!unlink_snap_ids.empty()) {
      // 释放状态锁后一次只处理最早的一项，完成后重新扫描。
      locker->unlock();

      // retry the unlinking process for a remote snapshot that we do not
      // need anymore
      auto remote_snap_id = *unlink_snap_ids.begin();
      dout(10) << "unlinking from remote snapshot " << remote_snap_id << dendl;
      // 补做旧关联清理，无需再复制对象或改写本地完成位。
      unlink_peer(remote_snap_id);
      return;
    }

    // 找到候选终点后还要确认远端已完成快照创建。
    if (m_remote_snap_id_end != CEPH_NOSNAP) {
      dout(10) << "found remote mirror snapshot: "
               << "remote_snap_id_start=" << m_remote_snap_id_start << ", "
               << "remote_snap_id_end=" << m_remote_snap_id_end << ", "
               << "remote_snap_ns=" << m_remote_mirror_snap_ns << dendl;
      // 只有完整的远端目标才允许读取状态或复制数据。
      if (m_remote_mirror_snap_ns.complete) {
        // 复制流程通过回调继续，不跨请求持有回放器状态锁。
        locker->unlock();

        // 已有本地未完成终点时复用其映射与进度。
        if (m_local_snap_id_end != CEPH_NOSNAP &&
            !m_local_mirror_snap_ns.complete) {
          // attempt to resume image-sync
          dout(10) << "local image contains in-progress mirror snapshot"
                   << dendl;
          // 读取本地保存的目标状态，跳过重复创建快照的步骤。
          get_local_image_state();
        } else {
          // 新目标先复制快照结构，再从远端取得对应属性。
          copy_snapshots();
        }
        return;
      } else {
        // might have raced with the creation of a remote mirror snapshot
        // so we will need to refresh and rescan once it completes
        // 目标仍在创建时等待重扫，不跳到编号更大的快照。
        dout(15) << "remote mirror snapshot not complete" << dendl;
      }
    }
  }

  // 进入空闲或判定分叉前先消费扫描期间到达的更新。
  if (m_image_updated) {
    // received update notification while scanning image, restart ...
    // 清除合并标志并释放状态锁，下一轮会重新加载两端状态。
    m_image_updated = false;
    locker->unlock();

    dout(10) << "restarting snapshot scan due to remote update notification"
             << dendl;
    // 更新可能改变起点或角色，不能仅重试当前候选。
    load_local_image_meta();
    return;
  }

  // 优先交接关闭请求，再根据本轮稳定结果报告终止原因。
  if (is_replay_interrupted(locker)) {
    return;
  // 找不到共同历史时以冲突错误停止，避免在错误基线上复制。
  } else if (split_brain) {
    derr << "split-brain detected: failed to find matching non-primary "
         << "snapshot in remote image: "
         << "local_snap_id_start=" << m_local_snap_id_start << ", "
         << "local_snap_ns=" << m_local_mirror_snap_ns << dendl;
    handle_replay_complete(locker, -EEXIST, "split-brain");
    return;
  // 没有可推进的任务且远端已降级时告知外层复制源不可用。
  } else if (remote_demoted) {
    dout(10) << "remote image demoted" << dendl;
    handle_replay_complete(locker, -EREMOTEIO, "remote image demoted");
    return;
  }

  dout(10) << "all remote snapshots synced: idling waiting for new snapshot"
           << dendl;
  // 持锁转为空闲，与更新回调的唤醒判断互斥。
  ceph_assert(m_state == STATE_REPLAYING);
  m_state = STATE_IDLE;

  // 让外层得知正在等待更新，观察者继续保留。
  notify_status_updated();
}

// 删除一个已筛选的本地镜像快照，然后重新计算其余候选。
template <typename I>
void Replayer<I>::prune_mirror_snapshot(uint64_t snap_id) {
  dout(10) << "snap_id=" << snap_id << dendl;

  auto local_image_ctx = m_state_builder->local_image_ctx;
  bool snap_valid = false;
  cls::rbd::SnapshotNamespace snap_namespace;
  std::string snap_name;

  {
    // 扫描后曾释放映像锁，必须在新读锁下复查候选是否仍存在。
    std::shared_lock image_locker{local_image_ctx->image_lock};
    // 以稳定编号再次查找，不能沿用上一轮遍历的指针。
    auto snap_info = local_image_ctx->get_snap_info(snap_id);
    // 复制删除接口需要的命名空间和名称，避免解锁后引用旧表项。
    if (snap_info != nullptr) {
      snap_valid = true;
      snap_namespace = snap_info->snap_namespace;
      snap_name = snap_info->name;

      // 核实待删项仍属于镜像命名空间。
      ceph_assert(std::holds_alternative<cls::rbd::MirrorSnapshotNamespace>(
        snap_namespace));
    }
  }

  // 候选已消失时无需删除，直接开始新一轮检查。
  if (!snap_valid) {
    load_local_image_meta();
    return;
  }

  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_prune_mirror_snapshot>(this);
  // 在映像锁外按命名空间和名称异步删除。
  local_image_ctx->operations->snap_remove(snap_namespace, snap_name, ctx);
}

// 允许其他操作先一步删除同一个候选。
template <typename I>
void Replayer<I>::handle_prune_mirror_snapshot(int r) {
  dout(10) << "r=" << r << dendl;

  // 除目标已不存在外，清理失败都会停止回放。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to prune mirror snapshot: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(r, "failed to prune mirror snapshot");
    return;
  }

  // 删除期间可能进入关闭流程，先检查再启动下一轮。
  if (is_replay_interrupted()) {
    return;
  }

  // 重新读取元数据和快照表，避免依赖上一轮候选列表。
  load_local_image_meta();
}

// 新任务先将远端区间内的快照结构复制到本地。
template <typename I>
void Replayer<I>::copy_snapshots() {
  dout(10) << "remote_snap_id_start=" << m_remote_snap_id_start << ", "
           << "remote_snap_id_end=" << m_remote_snap_id_end << ", "
           << "local_snap_id_start=" << m_local_snap_id_start << dendl;

  // 起点可为初始版本零，终点必须是实际存在的快照编号。
  ceph_assert(m_remote_snap_id_start != CEPH_NOSNAP);
  ceph_assert(m_remote_snap_id_end > 0 &&
              m_remote_snap_id_end != CEPH_NOSNAP);
  ceph_assert(m_local_snap_id_start != CEPH_NOSNAP);

  // 清空上轮命名空间副本，让本轮快照复制填入新的对应关系。
  m_local_mirror_snap_ns = {};
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_copy_snapshots>(this);
  // 传入两端基线和远端终点，关闭扁平化并接收远端到本地的编号映射。
  auto req = librbd::deep_copy::SnapshotCopyRequest<I>::create(
    m_state_builder->remote_image_ctx, m_state_builder->local_image_ctx,
    m_remote_snap_id_start, m_remote_snap_id_end, m_local_snap_id_start,
    false, m_threads->work_queue, &m_local_mirror_snap_ns.snap_seqs,
    ctx);
  // 等快照结构就绪后才能读取并保存本轮目标状态。
  req->send();
}

// 快照结构复制与数据对象复制分属不同阶段。
template <typename I>
void Replayer<I>::handle_copy_snapshots(int r) {
  dout(10) << "r=" << r << dendl;

  // 映射尚不可靠时不能据此创建非主终点。
  if (r < 0) {
    derr << "failed to copy snapshots from remote to local image: "
         << cpp_strerror(r) << dendl;
    handle_replay_complete(
      r, "failed to copy snapshots from remote to local image");
    return;
  }

  dout(10) << "remote_snap_id_start=" << m_remote_snap_id_start << ", "
           << "remote_snap_id_end=" << m_remote_snap_id_end << ", "
           << "local_snap_id_start=" << m_local_snap_id_start << ", "
           << "snap_seqs=" << m_local_mirror_snap_ns.snap_seqs << dendl;
  // 从选定的远端终点获取属性，避免误用远端当前映像状态。
  get_remote_image_state();
}

// 为新任务读取随远端快照保存的映像状态。
template <typename I>
void Replayer<I>::get_remote_image_state() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_get_remote_image_state>(this);
  // 以远端终点为查询键，结果保存在跨回调使用的状态对象中。
  auto req = librbd::mirror::snapshot::GetImageStateRequest<I>::create(
    m_state_builder->remote_image_ctx, m_remote_snap_id_end,
    &m_image_state, ctx);
  // 读取完成后才能建立带有恢复信息的本地终点。
  req->send();
}

// 决定是否具备创建本地非主快照所需的完整输入。
template <typename I>
void Replayer<I>::handle_get_remote_image_state(int r) {
  dout(10) << "r=" << r << dendl;

  // 远端状态读取失败时停止，不构造缺少属性的本地恢复点。
  if (r < 0) {
    derr << "failed to retrieve remote snapshot image state: "
         << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to retrieve remote snapshot image state");
    return;
  }

  // 将快照映射和刚读到的状态一起交给本地创建流程。
  create_non_primary_snapshot();
}

// 中断恢复时从已有本地非主快照读取上次保存的目标状态。
template <typename I>
void Replayer<I>::get_local_image_state() {
  dout(10) << dendl;

  // 续传必须已有实际的本地终点。
  ceph_assert(m_local_snap_id_end != CEPH_NOSNAP);
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_get_local_image_state>(this);
  // 使用本地编号和本地上下文，不能把远端编号直接用于查询。
  auto req = librbd::mirror::snapshot::GetImageStateRequest<I>::create(
    m_state_builder->local_image_ctx, m_local_snap_id_end,
    &m_image_state, ctx);
  // 读取结果与新建路径共用后续属性应用逻辑。
  req->send();
}

// 复用已有恢复点，不重复复制快照结构。
template <typename I>
void Replayer<I>::handle_get_local_image_state(int r) {
  dout(10) << "r=" << r << dendl;

  // 本地恢复信息读取失败直接终止，不在此改用远端最新属性。
  if (r < 0) {
    derr << "failed to retrieve local snapshot image state: "
         << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to retrieve local snapshot image state");
    return;
  }

  // 保留已扫描出的复制位置，进入是否需要对象复制的判断。
  request_sync();
}

// 创建非主终点前补齐早于本轮增量范围的用户快照映射。
template <typename I>
void Replayer<I>::create_non_primary_snapshot() {
  auto local_image_ctx = m_state_builder->local_image_ctx;

  // 有历史基线时才需要从旧记录继承编号关系。
  if (m_local_snap_id_start > 0) {
    // 先取本地读锁，防止查找过程中基线及名称索引变化。
    std::shared_lock local_image_locker{local_image_ctx->image_lock};

    // 快照结构复制期间可能发生更新，重新定位原本地起点。
    auto local_snap_info_it = local_image_ctx->snap_info.find(
      m_local_snap_id_start);
    // 起点已消失时先放锁，再报告无法建立增量关系。
    if (local_snap_info_it == local_image_ctx->snap_info.end()) {
      local_image_locker.unlock();

      derr << "failed to locate local snapshot " << m_local_snap_id_start
           << dendl;
      handle_replay_complete(-ENOENT, "failed to locate local start snapshot");
      return;
    }

    // 从基线的镜像命名空间取得降级状态及旧映射。
    auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &local_snap_info_it->second.snap_namespace);
    ceph_assert(mirror_ns != nullptr);

    auto remote_image_ctx = m_state_builder->remote_image_ctx;
    // 按本地再远端的顺序持有两端读锁，同时比对两张快照表。
    std::shared_lock remote_image_locker{remote_image_ctx->image_lock};

    // (re)build a full mapping from remote to local snap ids for all user
    // snapshots to support applying image state in the future
    // 按远端编号递增检查目标之前的全部用户快照。
    for (auto& [remote_snap_id, remote_snap_info] :
           remote_image_ctx->snap_info) {
      // 到达终点即结束，不能让以后创建的快照进入本轮状态。
      if (remote_snap_id >= m_remote_snap_id_end) {
        break;
      }

      // we can ignore all non-user snapshots since image state only includes
      // user snapshots
      // 非用户快照不需要参与后续用户属性的对应处理。
      if (!std::holds_alternative<cls::rbd::UserSnapshotNamespace>(
            remote_snap_info.snap_namespace)) {
        continue;
      }

      // 先标记为未知，只有找到有效的本地编号才会补入映射。
      uint64_t local_snap_id = CEPH_NOSNAP;
      // 跨过降级点后原有映射方向可能不适用，改按命名空间和名称重建。
      if (mirror_ns->is_demoted() && !m_remote_mirror_snap_ns.is_demoted()) {
        // if we are creating a non-primary snapshot following a demotion,
        // re-build the full snapshot sequence since we don't have a valid
        // snapshot mapping
        // 在本地名称索引中查询远端用户快照的对应项。
        auto local_snap_id_it = local_image_ctx->snap_ids.find(
          {remote_snap_info.snap_namespace, remote_snap_info.name});
        // 查不到同名快照时保留未匹配状态。
        if (local_snap_id_it != local_image_ctx->snap_ids.end()) {
          local_snap_id = local_snap_id_it->second;
        }
      } else {
        // 普通增量沿用旧非主快照中以远端编号为键的映射。
        auto snap_seq_it = mirror_ns->snap_seqs.find(remote_snap_id);
        // 仅继承基线确实记录过的对应关系。
        if (snap_seq_it != mirror_ns->snap_seqs.end()) {
          local_snap_id = snap_seq_it->second;
        }
      }

      // 本轮新复制的映射优先，只用有效的历史编号补缺。
      if (m_local_mirror_snap_ns.snap_seqs.count(remote_snap_id) == 0 &&
          local_snap_id != CEPH_NOSNAP) {
        dout(15) << "mapping remote snapshot " << remote_snap_id << " to "
                 << "local snapshot " << local_snap_id << dendl;
        // 保存远端到本地的方向，应用属性时还会建立反向查询表。
        m_local_mirror_snap_ns.snap_seqs[remote_snap_id] = local_snap_id;
      }
    }
  }

  dout(10) << "demoted=" << m_remote_mirror_snap_ns.is_demoted() << ", "
           << "primary_mirror_uuid="
           << m_state_builder->remote_mirror_uuid << ", "
           << "primary_snap_id=" << m_remote_snap_id_end << ", "
           << "snap_seqs=" << m_local_mirror_snap_ns.snap_seqs << dendl;

  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_create_non_primary_snapshot>(this);
  // 将远端降级标志、来源、目标编号、映射和映像状态写入本地非主快照。
  auto req = librbd::mirror::snapshot::CreateNonPrimaryRequest<I>::create(
    local_image_ctx, m_remote_mirror_snap_ns.is_demoted(),
    m_state_builder->remote_mirror_uuid, m_remote_snap_id_end,
    m_local_mirror_snap_ns.snap_seqs, m_image_state, &m_local_snap_id_end, ctx);
  // 等创建回调确认输出的本地终点编号可用。
  req->send();
}

// 本地恢复点建立后再检查镜像登记状态。
template <typename I>
void Replayer<I>::handle_create_non_primary_snapshot(int r) {
  dout(10) << "r=" << r << dendl;

  // 创建失败时不启用新映像，也不开始对象复制。
  if (r < 0) {
    derr << "failed to create local mirror snapshot: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(r, "failed to create local mirror snapshot");
    return;
  }

  dout(15) << "local_snap_id_end=" << m_local_snap_id_end << dendl;

  // 首轮需要从创建中切换到启用，后续增量可跳过。
  update_mirror_image_state();
}

// 将首次建立两端关联与全部对象复制完成区分开。
template <typename I>
void Replayer<I>::update_mirror_image_state() {
  // 已有本地起点说明不必再执行首次启用。
  if (m_local_snap_id_start > 0) {
    // 增量任务直接检查是否需要同步名额。
    request_sync();
    return;
  }

  // a newly created non-primary image has a local mirror state of CREATING
  // until this point so that we could avoid preserving the image until
  // the first non-primary snapshot linked the two images together.
  dout(10) << dendl;
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_update_mirror_image_state>(this);
  // 首个非主快照已记录来源，此时才将本地镜像登记改为启用。
  auto req = librbd::mirror::ImageStateUpdateRequest<I>::create(
    m_state_builder->local_image_ctx->md_ctx,
    m_state_builder->local_image_ctx->id,
    cls::rbd::MIRROR_IMAGE_STATE_ENABLED, {}, ctx);
  // 异步更新池内登记，完成之前不发起对象复制。
  req->send();
}

// 启用结果决定新建副本能否开始同步。
template <typename I>
void Replayer<I>::handle_update_mirror_image_state(int r) {
  dout(10) << "r=" << r << dendl;

  // 登记变更失败时结束回放，不在此撤销已建的非主快照。
  if (r < 0) {
    derr << "failed to update local mirror image state: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(r, "failed to update local mirror image state");
    return;
  }

  // 即使镜像已启用，仍需单独判定和记录本轮对象复制。
  request_sync();
}

// 先判定区间内是否有数据变化，只有需要复制对象时才申请同步名额。
template <typename I>
void Replayer<I>::request_sync() {
  // 目标记录的 clean_since_snap_id 必须与远端起点相等，才能跳过名额申请和对象复制。
  if (m_remote_mirror_snap_ns.clean_since_snap_id == m_remote_snap_id_start) {
    dout(10) << "skipping unnecessary image copy: "
             << "remote_snap_id_start=" << m_remote_snap_id_start << ", "
             << "remote_mirror_snap_ns=" << m_remote_mirror_snap_ns << dendl;
    // 数据没有变化仍需应用名称、特性及用户快照等属性。
    apply_image_state();
    return;
  }

  dout(10) << dendl;
  // 将中断检查和提交同步申请放在同一临界区，避免关闭错过待取消的申请。
  std::unique_lock locker{m_lock};
  // 若已进入关闭流程，中断处理会释放锁并接手清理。
  if (is_replay_interrupted(&locker)) {
    return;
  }

  // 让许可回调在工作队列执行，避免在持锁提交时同步重入。
  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      Replayer<I>, &Replayer<I>::handle_request_sync>(this));
  // 以本地映像标识申请名额，关闭时也用同一标识取消等待。
  m_instance_watcher->notify_sync_request(m_state_builder->local_image_ctx->id,
                                          ctx);
}

// 许可返回后重新检查关闭状态，再决定是否开始对象复制。
template <typename I>
void Replayer<I>::handle_request_sync(int r) {
  dout(10) << "r=" << r << dendl;

  // 在状态锁下协调关闭与同步名额的占用标记。
  std::unique_lock locker{m_lock};
  // 许可回调排队期间可能已请求关闭，此时直接注销，不设置同步占用标志。
  if (is_replay_interrupted(&locker)) {
    return;
  // 申请被取消时按取消原因结束，不启动深复制。
  } else if (r == -ECANCELED) {
    dout(5) << "image-sync canceled" << dendl;
    handle_replay_complete(&locker, r, "image-sync canceled");
    return;
  // 其他申请错误同样交由统一退出路径报告。
  } else if (r < 0) {
    derr << "failed to request image-sync: " << cpp_strerror(r) << dendl;
    handle_replay_complete(&locker, r, "failed to request image-sync");
    return;
  }

  // 先记下需归还的同步名额，再释放状态锁启动复制。
  m_sync_in_progress = true;
  locker.unlock();

  // 只有许可获批才进入对象复制阶段。
  copy_image();
}

// 以两端快照边界和已保存的进度启动对象级深复制。
template <typename I>
void Replayer<I>::copy_image() {
  dout(10) << "remote_snap_id_start=" << m_remote_snap_id_start << ", "
           << "remote_snap_id_end=" << m_remote_snap_id_end << ", "
           << "local_snap_id_start=" << m_local_snap_id_start << ", "
           << "last_copied_object_number="
           << m_local_mirror_snap_ns.last_copied_object_number << ", "
           << "snap_seqs=" << m_local_mirror_snap_ns.snap_seqs << dendl;

  m_snapshot_bytes = 0;
  m_snapshot_replay_start = ceph_clock_now();
  // 进度处理器在本次请求期间有效，由最终复制回调回收。
  m_deep_copy_handler = new DeepCopyHandler(this);
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_copy_image>(this);
  // 使用选定的远端区间、本地起点和快照编号映射，不要求扁平化。
  auto req = librbd::deep_copy::ImageCopyRequest<I>::create(
    m_state_builder->remote_image_ctx,  m_state_builder->local_image_ctx,
    m_remote_snap_id_start, m_remote_snap_id_end, m_local_snap_id_start, false,
    // 进度大于零时原样传入，深复制会从该值加一处开始，零则不指定位置。
    (m_local_mirror_snap_ns.last_copied_object_number > 0 ?
      librbd::deep_copy::ObjectNumber{
        m_local_mirror_snap_ns.last_copied_object_number} :
      librbd::deep_copy::ObjectNumber{}),
    m_local_mirror_snap_ns.snap_seqs, m_deep_copy_handler, ctx);
  // 子请求负责调度对象，读量与进度回调均不代表整个请求已结束。
  req->send();
}

// 对象复制结束后先回收进度接口，再决定是否应用映像属性。
template <typename I>
void Replayer<I>::handle_copy_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 无论成功失败，子请求结束后都不再需要深复制处理器。
  delete m_deep_copy_handler;
  m_deep_copy_handler = nullptr;

  // 复制失败时不写完成标志，后续回放可依据此前保存的位置重新判断。
  if (r < 0) {
    derr << "failed to copy remote image to local image: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(r, "failed to copy remote image");
    return;
  }

  {
    std::unique_lock locker{m_lock};
    m_last_snapshot_bytes = m_snapshot_bytes;
    m_bytes_per_snapshot(m_snapshot_bytes);
    utime_t duration = ceph_clock_now() - m_snapshot_replay_start;
    m_last_snapshot_sync_seconds = duration.sec();

    if (g_snapshot_perf_counters) {
      g_snapshot_perf_counters->inc(l_rbd_mirror_snapshot_sync_bytes,
                                    m_snapshot_bytes);
      g_snapshot_perf_counters->inc(l_rbd_mirror_snapshot_snapshots);
      g_snapshot_perf_counters->tinc(l_rbd_mirror_snapshot_sync_time,
                                     duration);
    }
    if (m_perf_counters) {
      m_perf_counters->inc(l_rbd_mirror_snapshot_sync_bytes, m_snapshot_bytes);
      m_perf_counters->inc(l_rbd_mirror_snapshot_snapshots);
      m_perf_counters->tinc(l_rbd_mirror_snapshot_sync_time, duration);
      m_perf_counters->tset(l_rbd_mirror_snapshot_last_sync_time, duration);
      m_perf_counters->set(l_rbd_mirror_snapshot_last_sync_bytes,
                           m_snapshot_bytes);
    }
  }

  // 对象复制成功仍需应用快照保存的映像属性。
  apply_image_state();
}

// 接收深复制报告的连续完成进度，单位为对象而非字节。
template <typename I>
void Replayer<I>::handle_copy_image_progress(uint64_t object_number,
                                             uint64_t object_count) {
  dout(10) << "object_number=" << object_number << ", "
           << "object_count=" << object_count << dendl;

  // 持锁更新进度和总数，并与中间写回调协调是否可再次提交。
  std::unique_lock locker{m_lock};
  // 深复制上报连续完成数量，按对象总数截断后直接保存，不减一。
  m_local_mirror_snap_ns.last_copied_object_number = std::min(
    object_number, object_count);
  // 总数随进度一同更新，恢复初期尚未收到回调时可能为零。
  m_local_object_count = object_count;

  // 尝试记录中间进度，不推进快照完成状态。
  update_non_primary_snapshot(false);
}

template <typename I>
void Replayer<I>::handle_copy_image_read(uint64_t bytes_read) {
  dout(20) << "bytes_read=" << bytes_read << dendl;

  std::unique_lock locker{m_lock};
  m_bytes_per_second(bytes_read);
  m_snapshot_bytes += bytes_read;
}

// 将本轮固定的目标状态与本地属性对齐，数据未变时也走此路径。
template <typename I>
void Replayer<I>::apply_image_state() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_apply_image_state>(this);
  // 两端站点标识及映像上下文用于在角色切换前后解析用户快照映射。
  auto req = ApplyImageStateRequest<I>::create(
    m_local_mirror_uuid,
    m_state_builder->remote_mirror_uuid,
    m_state_builder->local_image_ctx,
    m_state_builder->remote_image_ctx,
    m_image_state, ctx);
  // 由应用请求串行执行各项修改，最终回调才决定是否确认完成。
  req->send();
}

// 解释属性应用结果并开始最终进度写入。
template <typename I>
void Replayer<I>::handle_apply_image_state(int r) {
  dout(10) << "r=" << r << dendl;

  // 属性应用即使因 -ENOENT 提前结束也继续写完成位，其他负值才终止回放。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to apply remote image state to local image: "
         << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to apply remote image state");
    return;
  }

  // 和中间进度回调共用状态锁，确保最终写入取到当前进度。
  std::unique_lock locker{m_lock};
  // 即使已有中间写在途，也要单独提交完成标记。
  update_non_primary_snapshot(true);
}

// 将本轮对象进度及完成位写到本地非主快照。
template <typename I>
void Replayer<I>::update_non_primary_snapshot(bool complete) {
  // 调用方须持锁，避免进度更新与在途标志的检查分离。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  // 只有中间进度写需要限制并发。
  if (!complete) {
    // disallow two in-flight updates if this isn't the completion of the sync
    // 已有中间写时跳过此次提交，最新进度仍留在内存中。
    if (m_updating_sync_point) {
      return;
    }
    // 在提交前占用中间写位置，由它自己的完成回调释放。
    m_updating_sync_point = true;
  } else {
    // 先修改内存副本，头对象写成功后才可通知映像观察者。
    m_local_mirror_snap_ns.complete = true;
  }

  dout(10) << dendl;

  librados::ObjectWriteOperation op;
  // 按本地终点编号把完成位和复制进度编码进同一操作。
  librbd::cls_client::mirror_image_snapshot_set_copy_progress(
    &op, m_local_snap_id_end, m_local_mirror_snap_ns.complete,
    m_local_mirror_snap_ns.last_copied_object_number);

  // 将每次写入计入关闭等待范围，回调捕获本次提交类型。
  auto ctx = new C_TrackedOp(
    m_in_flight_op_tracker, new LambdaContext([this, complete](int r) {
      handle_update_non_primary_snapshot(complete, r);
    }));
  auto aio_comp = create_rados_callback(ctx);
  // 写入本地映像头，提交成功与对象类更新成功分开判断。
  int r = m_state_builder->local_image_ctx->md_ctx.aio_operate(
    m_state_builder->local_image_ctx->header_oid, aio_comp, &op);
  // 这里只确认异步操作已提交，调用方可释放完成句柄引用。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 根据提交时捕获的类型区分中间写与最终写，不能只读当前内存完成位。
template <typename I>
void Replayer<I>::handle_update_non_primary_snapshot(bool complete, int r) {
  dout(10) << "r=" << r << dendl;

  // 所有写失败都会记录，但只有最终写失败会使回放停止。
  if (r < 0) {
    derr << "failed to update local snapshot progress: " << cpp_strerror(r)
         << dendl;
    // 最终完成标记未确认时不能通知成功或解除远端起点依赖。
    if (complete) {
      // only fail if this was the final update
      handle_replay_complete(r, "failed to update local snapshot progress");
      return;
    }
  }

  // 中间写无论成败都只释放提交限制，不触发下一阶段。
  if (!complete) {
    // periodic sync-point update -- do not advance state machine
    // 与进度上报方互斥，确保只有已登记的中间写能解除限制。
    std::unique_lock locker{m_lock};

    ceph_assert(m_updating_sync_point);
    // 下次进度上报才会再次尝试写入，这里不主动重发。
    m_updating_sync_point = false;
    return;
  }

  // 最终写已获确认，通知本地观察者刷新状态。
  notify_image_update();
}

// 在本地头对象记录完成状态后发布映像更新。
template <typename I>
void Replayer<I>::notify_image_update() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_notify_image_update>(this);
  // 等待通知回调后再解除对远端旧快照的依赖。
  m_state_builder->local_image_ctx->notify_update(ctx);
}

// 将通知失败与快照完成标记写失败区别处理。
template <typename I>
void Replayer<I>::handle_notify_image_update(int r) {
  dout(10) << "r=" << r << dendl;

  // 通知失败只记录错误，已确认的完成标志不回退。
  if (r < 0) {
    derr << "failed to notify local image update: " << cpp_strerror(r) << dendl;
  }

  // 解除旧起点关联，保留本轮终点作为下一轮可能使用的基线。
  unlink_peer(m_remote_snap_id_start);
}

// 既可清理刚用完的远端起点，也可补做扫描发现的遗留解除操作。
template <typename I>
void Replayer<I>::unlink_peer(uint64_t remote_snap_id) {
  // 初始版本零没有实际快照需要解绑，直接结束本轮。
  if (remote_snap_id == 0) {
    finish_sync();
    return;
  }

  // local snapshot fully synced -- we no longer depend on the sync
  // start snapshot in the remote image
  dout(10) << "remote_snap_id=" << remote_snap_id << dendl;

  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_unlink_peer>(this);
  // 先禁止直接删快照，若解除最后一个关联返回 -ERESTART，子请求会刷新并允许清理旧快照。
  auto req = librbd::mirror::snapshot::UnlinkPeerRequest<I>::create(
    m_state_builder->remote_image_ctx, remote_snap_id,
    m_remote_mirror_peer_uuid, false, ctx);
  // 等待解除结果后再归还本轮可能持有的同步名额。
  req->send();
}

// 解除操作允许目标已经不存在。
template <typename I>
void Replayer<I>::handle_unlink_peer(int r) {
  dout(10) << "r=" << r << dendl;

  // 其余错误停止本轮回放，已经写入的本地完成状态仍保留。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to unlink local peer from remote image: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(r, "failed to unlink local peer from remote image");
    return;
  }

  // 解除成功或无需再解除时统一收尾。
  finish_sync();
}

// 完成一轮同步或旧关联清理，随后重新发现待处理快照。
template <typename I>
void Replayer<I>::finish_sync() {
  dout(10) << dendl;

  {
    // 锁内安排状态通知并检查是否实际获得过同步名额。
    std::unique_lock locker{m_lock};
    // 异步通知外层重新读取回放状态。
    notify_status_updated();

    // 跳过深复制或仅补做解除时没有名额需要归还。
    if (m_sync_in_progress) {
      // 先清除占用标志，避免其他收尾路径重复归还。
      m_sync_in_progress = false;
      // 按申请时使用的本地映像标识通知实例同步结束。
      m_instance_watcher->notify_sync_complete(
        m_state_builder->local_image_ctx->id);
    }
  }

  // 关闭可能在通知或解绑期间到达，此时不应启动下一轮。
  if (is_replay_interrupted()) {
    return;
  }

  // 正常完成后从元数据重读开始，不能沿用上次扫描的边界。
  load_local_image_meta();
}

// 先订阅本地映像，确保回放能感知角色和元数据变化。
template <typename I>
void Replayer<I>::register_local_update_watcher() {
  dout(10) << dendl;

  // 为两端创建同一个回调对象，直至最后一个订阅撤销才释放。
  m_update_watch_ctx = new C_UpdateWatchCtx(this);

  // 保存本地句柄，远端注册失败时也要用它撤销订阅。
  int r = m_state_builder->local_image_ctx->state->register_update_watcher(
    m_update_watch_ctx, &m_local_update_watcher_handle);
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_register_local_update_watcher>(this);
  // 将同步注册结果交给工作队列继续初始化。
  m_threads->work_queue->queue(ctx, r);
}

// 根据首个订阅结果决定能否继续注册远端。
template <typename I>
void Replayer<I>::handle_register_local_update_watcher(int r) {
  dout(10) << "r=" << r << dendl;

  // 本地注册失败时尚无有效订阅，可直接回收回调对象。
  if (r < 0) {
    derr << "failed to register local update watcher: " << cpp_strerror(r)
         << dendl;
    // 先保存初始化错误，再将实例标记为终态。
    handle_replay_complete(r, "failed to register local image update watcher");
    m_state = STATE_COMPLETE;

    // 远端尚未注册，释放后清空指针以满足析构约束。
    delete m_update_watch_ctx;
    m_update_watch_ctx = nullptr;

    Context* on_init = nullptr;
    // 先取走唯一初始化回调，完成后外层可能立即销毁实例。
    std::swap(on_init, m_on_init_shutdown);
    on_init->complete(r);
    return;
  }

  // 本地订阅已就绪，继续监视复制源。
  register_remote_update_watcher();
}

// 注册远端更新以便在新镜像快照出现时唤醒回放。
template <typename I>
void Replayer<I>::register_remote_update_watcher() {
  dout(10) << dendl;

  // 共用通知对象，注销时仍需使用远端单独返回的句柄。
  int r = m_state_builder->remote_image_ctx->state->register_update_watcher(
    m_update_watch_ctx, &m_remote_update_watcher_handle);
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_register_remote_update_watcher>(this);
  // 通过工作队列串接首次扫描或失败清理。
  m_threads->work_queue->queue(ctx, r);
}

// 两端均已注册才向外层宣布初始化成功。
template <typename I>
void Replayer<I>::handle_register_remote_update_watcher(int r) {
  dout(10) << "r=" << r << dendl;

  // 远端注册失败时仍有本地订阅，不能直接删除共用回调。
  if (r < 0) {
    derr << "failed to register remote update watcher: " << cpp_strerror(r)
         << dendl;
    // 保存错误供注销及等待在途操作后的初始化回调使用。
    handle_replay_complete(r, "failed to register remote image update watcher");
    m_state = STATE_COMPLETE;

    // 只撤销已经注册成功的本地观察者。
    unregister_local_update_watcher();
    return;
  }

  // 切到运行态后，更新回调可以记下需要重扫的变化。
  m_state = STATE_REPLAYING;

  Context* on_init = nullptr;
  // 先腾出回调位置再通知初始化成功，后续扫描错误另行上报。
  std::swap(on_init, m_on_init_shutdown);
  on_init->complete(0);

  // delay initial snapshot scan until after we have alerted
  // image replayer that we have initialized in case an error
  // occurs
  {
    // 在状态锁下安排向外层报告启动状态。
    std::unique_lock locker{m_lock};
    notify_status_updated();
  }

  // 首次扫描从读取本地重同步请求开始。
  load_local_image_meta();
}

// 正常关闭按注册逆序先停止远端更新来源。
template <typename I>
void Replayer<I>::unregister_remote_update_watcher() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    Replayer<I>,
    &Replayer<I>::handle_unregister_remote_update_watcher>(this);
  // 使用远端注册句柄，等待注销回调再处理本地订阅。
  m_state_builder->remote_image_ctx->state->unregister_update_watcher(
    m_remote_update_watcher_handle, ctx);
}

// 远端注销返回后继续本地清理。
template <typename I>
void Replayer<I>::handle_unregister_remote_update_watcher(int r) {
  dout(10) << "r=" << r << dendl;

  // 注销异常只记录，不覆盖挂起回调的返回码。
  if (r < 0) {
    derr << "failed to unregister remote update watcher: " << cpp_strerror(r)
         << dendl;
  }

  // 共用回调仍供本地订阅使用，须等本地注销后才能释放。
  unregister_local_update_watcher();
}

// 正常关闭和远端订阅失败共用本地注销步骤。
template <typename I>
void Replayer<I>::unregister_local_update_watcher() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    Replayer<I>,
    &Replayer<I>::handle_unregister_local_update_watcher>(this);
  // 按本地注册时返回的句柄异步撤销。
  m_state_builder->local_image_ctx->state->unregister_update_watcher(
    m_local_update_watcher_handle, ctx);
}

// 最后一次注销回调负责回收两端共用的通知对象。
template <typename I>
void Replayer<I>::handle_unregister_local_update_watcher(int r) {
  dout(10) << "r=" << r << dendl;

  // 即使本地注销报错，当前路径仍继续释放和等待。
  if (r < 0) {
    derr << "failed to unregister local update watcher: " << cpp_strerror(r)
         << dendl;
  }

  // 清空回调对象指针，避免析构时仍保留已释放的地址。
  delete m_update_watch_ctx;
  m_update_watch_ctx = nullptr;

  // 仍可能有独立的进度写入或监听者通知在途。
  wait_for_in_flight_ops();
}

// 等待所有受跟踪的异步回调完成后再允许外层销毁实例。
template <typename I>
void Replayer<I>::wait_for_in_flight_ops() {
  dout(10) << dendl;

  // 最终回调转交工作队列，避免在最后一个被跟踪的操作中直接销毁实例。
  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      Replayer<I>, &Replayer<I>::handle_wait_for_in_flight_ops>(this));
  // 等待范围包括进度写和已排队的外层状态通知。
  m_in_flight_op_tracker.wait_for_ops(ctx);
}

// 交还正常关闭或初始化失败时留下的完成回调。
template <typename I>
void Replayer<I>::handle_wait_for_in_flight_ops(int r) {
  dout(10) << "r=" << r << dendl;

  Context* on_shutdown = nullptr;
  {
    // 锁内取走唯一回调，避免结束通知与状态切换交错。
    std::unique_lock locker{m_lock};
    ceph_assert(m_on_init_shutdown != nullptr);
    std::swap(on_shutdown, m_on_init_shutdown);
  }
  // 锁外传递保存的结果，回调返回后不能再依赖实例存活。
  on_shutdown->complete(m_error_code);
}

// 将两端更新合并到当前扫描，或从空闲状态启动新扫描。
template <typename I>
void Replayer<I>::handle_image_update_notify() {
  dout(10) << dendl;

  // 状态检查与唤醒标记在同一锁内，避免两个通知同时开启扫描。
  std::unique_lock locker{m_lock};
  // 已有回放链时只记下变化，进入空闲前会复查。
  if (m_state == STATE_REPLAYING) {
    dout(15) << "flagging snapshot rescan required" << dendl;
    m_image_updated = true;
  // 空闲时由第一个通知切回运行态，初始化和终态均不启动扫描。
  } else if (m_state == STATE_IDLE) {
    m_state = STATE_REPLAYING;
    // 重新加载元数据也会取状态锁，须先解锁。
    locker.unlock();

    dout(15) << "restarting idle replayer" << dendl;
    // 从完整扫描入口重新确认角色与增量边界。
    load_local_image_meta();
  }
}

// 为未持锁的异步错误回调提供统一终止入口。
template <typename I>
void Replayer<I>::handle_replay_complete(int r,
                                         const std::string& description) {
  // 将停止原因和同步名额的处理放在同一状态锁内。
  std::unique_lock locker{m_lock};
  handle_replay_complete(&locker, r, description);
}

// 持锁收尾时先归还同步名额，再区分主动关闭与回放终止。
template <typename I>
void Replayer<I>::handle_replay_complete(std::unique_lock<ceph::mutex>* locker,
                                         int r,
                                         const std::string& description) {
  // 调用者须持有传入的状态锁，中断路径可能主动释放它。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 对象复制及后续步骤失败时也必须归还已获批的名额。
  if (m_sync_in_progress) {
    m_sync_in_progress = false;
    // 清除占用标志后按本地映像标识报告同步结束。
    m_instance_watcher->notify_sync_complete(
      m_state_builder->local_image_ctx->id);
  }

  // don't set error code and description if resuming a pending
  // shutdown
  // 已请求关闭时转入观察者注销，不再覆盖关闭结果。
  if (is_replay_interrupted(locker)) {
    return;
  }

  // 保留首个非零错误，正常角色切换也可留下停止说明。
  if (m_error_code == 0) {
    m_error_code = r;
    m_error_description = description;
  }

  // 初始化失败由注册回调自行清理，不能按运行期退出再通知一次。
  if (m_state != STATE_REPLAYING && m_state != STATE_IDLE) {
    return;
  }

  // 先发布终态再通知监听者，使外层能够读到停止原因。
  m_state = STATE_COMPLETE;
  notify_status_updated();
}

// 异步通知外层检查运行状态和重同步标记。
template <typename I>
void Replayer<I>::notify_status_updated() {
  // 要求状态变更和通知入队由同一把锁串行化。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  dout(10) << dendl;
  // 将通知纳入在途计数，防止监听者尚未执行就结束关闭。
  auto ctx = new C_TrackedOp(m_in_flight_op_tracker, new LambdaContext(
    [this](int) {
      // 监听者收到的是变化信号，具体状态由外层重新查询。
      m_replayer_listener->handle_notification();
    }));
  // 交由工作队列执行，避免持锁直接回调外层。
  m_threads->work_queue->queue(ctx, 0);
}

// 在未持状态锁的阶段边界检查挂起的关闭请求。
template <typename I>
bool Replayer<I>::is_replay_interrupted() {
  // 加锁后复用同一个判断与注销入口。
  std::unique_lock locker{m_lock};
  return is_replay_interrupted(&locker);
}

// 运行中的回调遇到终态时负责接续此前挂起的关闭。
template <typename I>
bool Replayer<I>::is_replay_interrupted(std::unique_lock<ceph::mutex>* locker) {
  // 关闭路径已把运行态替换为终态，此时不再推进复制。
  if (m_state == STATE_COMPLETE) {
    // 释放调用者传入的锁后再启动异步注销。
    locker->unlock();

    dout(10) << "resuming pending shut down" << dendl;
    // 由远端注销接管剩余清理，调用者收到真值后须立即返回。
    unregister_remote_update_watcher();
    return true;
  }
  // 未中断时调用者仍持有原锁，可以继续本轮操作。
  return false;
}

template <typename I>
void Replayer<I>::register_perf_counters() {
  dout(5) << dendl;

  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  ceph_assert(m_perf_counters == nullptr);

  auto cct = static_cast<CephContext *>(m_state_builder->local_image_ctx->cct);
  auto prio = cct->_conf.get_val<int64_t>("rbd_mirror_image_perf_stats_prio");

  auto local_image_ctx = m_state_builder->local_image_ctx;
  std::string labels = ceph::perf_counters::key_create(
      "rbd_mirror_snapshot_image",
      {{"pool", local_image_ctx->md_ctx.get_pool_name()},
       {"namespace", local_image_ctx->md_ctx.get_namespace()},
       {"image", local_image_ctx->name}});

  PerfCountersBuilder plb(g_ceph_context, labels, l_rbd_mirror_snapshot_first,
                          l_rbd_mirror_snapshot_last);
  plb.add_u64_counter(l_rbd_mirror_snapshot_snapshots, "snapshots",
                      "Number of snapshots synced", nullptr, prio);
  plb.add_time_avg(l_rbd_mirror_snapshot_sync_time, "sync_time",
                   "Average sync time", nullptr, prio);
  plb.add_u64_counter(l_rbd_mirror_snapshot_sync_bytes, "sync_bytes",
                      "Total bytes synced", nullptr, prio, unit_t(UNIT_BYTES));
  plb.add_time(l_rbd_mirror_snapshot_remote_timestamp, "remote_timestamp",
               "Timestamp of the remote snapshot", nullptr, prio);
  plb.add_time(l_rbd_mirror_snapshot_local_timestamp, "local_timestamp",
               "Timestamp of the local snapshot", nullptr, prio);
  plb.add_time(l_rbd_mirror_snapshot_last_sync_time, "last_sync_time",
               "Time taken to sync the last snapshot", nullptr, prio);
  plb.add_u64(l_rbd_mirror_snapshot_last_sync_bytes, "last_sync_bytes",
              "Bytes synced for the last snapshot", nullptr, prio,
              unit_t(UNIT_BYTES));

  m_perf_counters = plb.create_perf_counters();
  g_ceph_context->get_perfcounters_collection()->add(m_perf_counters);
}

template <typename I>
void Replayer<I>::unregister_perf_counters() {
  dout(5) << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  PerfCounters *perf_counters = nullptr;
  std::swap(perf_counters, m_perf_counters);

  if (perf_counters != nullptr) {
    g_ceph_context->get_perfcounters_collection()->remove(perf_counters);
    delete perf_counters;
  }
}

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::snapshot::Replayer<librbd::ImageCtx>;
