// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/compat.h"
#include "common/Formatter.h"
#include "common/admin_socket.h"
#include "common/Cond.h"
#include "common/debug.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/Timer.h"
#include "global/global_context.h"
#include "journal/Journaler.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "ImageDeleter.h"
#include "ImageReplayer.h"
#include "MirrorStatusUpdater.h"
#include "Threads.h"
#include "tools/rbd_mirror/image_replayer/BootstrapRequest.h"
#include "tools/rbd_mirror/image_replayer/ReplayerListener.h"
#include "tools/rbd_mirror/image_replayer/StateBuilder.h"
#include "tools/rbd_mirror/image_replayer/Utils.h"
#include "tools/rbd_mirror/image_replayer/journal/Replayer.h"
#include "tools/rbd_mirror/image_replayer/journal/StateBuilder.h"
#include <map>
#include <shared_mutex> // for std::shared_lock

#include <boost/optional/optional_io.hpp>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::" << *this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {

using librbd::util::create_context_callback;

template <typename I>
std::ostream &operator<<(std::ostream &os,
                         const typename ImageReplayer<I>::State &state);

namespace {

template <typename I>
class ImageReplayerAdminSocketCommand {
public:
  ImageReplayerAdminSocketCommand(const std::string &desc,
                                  ImageReplayer<I> *replayer)
    : desc(desc), replayer(replayer) {
  }
  virtual ~ImageReplayerAdminSocketCommand() {}
  virtual int call(Formatter *f) = 0;

  std::string desc;
  ImageReplayer<I> *replayer;
  bool registered = false;
};

template <typename I>
class StatusCommand : public ImageReplayerAdminSocketCommand<I> {
public:
  explicit StatusCommand(const std::string &desc, ImageReplayer<I> *replayer)
    : ImageReplayerAdminSocketCommand<I>(desc, replayer) {
  }

  int call(Formatter *f) override {
    this->replayer->print_status(f);
    return 0;
  }
};

template <typename I>
class StartCommand : public ImageReplayerAdminSocketCommand<I> {
public:
  explicit StartCommand(const std::string &desc, ImageReplayer<I> *replayer)
    : ImageReplayerAdminSocketCommand<I>(desc, replayer) {
  }

  int call(Formatter *f) override {
    this->replayer->start(nullptr, true);
    return 0;
  }
};

template <typename I>
class StopCommand : public ImageReplayerAdminSocketCommand<I> {
public:
  explicit StopCommand(const std::string &desc, ImageReplayer<I> *replayer)
    : ImageReplayerAdminSocketCommand<I>(desc, replayer) {
  }

  int call(Formatter *f) override {
    this->replayer->stop(nullptr, true);
    return 0;
  }
};

template <typename I>
class RestartCommand : public ImageReplayerAdminSocketCommand<I> {
public:
  explicit RestartCommand(const std::string &desc, ImageReplayer<I> *replayer)
    : ImageReplayerAdminSocketCommand<I>(desc, replayer) {
  }

  int call(Formatter *f) override {
    this->replayer->restart();
    return 0;
  }
};

template <typename I>
class FlushCommand : public ImageReplayerAdminSocketCommand<I> {
public:
  explicit FlushCommand(const std::string &desc, ImageReplayer<I> *replayer)
    : ImageReplayerAdminSocketCommand<I>(desc, replayer) {
  }

  int call(Formatter *f) override {
    this->replayer->flush();
    return 0;
  }
};

template <typename I>
class ImageReplayerAdminSocketHook : public AdminSocketHook {
public:
  ImageReplayerAdminSocketHook(CephContext *cct, const std::string &name,
			       ImageReplayer<I> *replayer)
    : admin_socket(cct->get_admin_socket()),
      commands{{"rbd mirror flush " + name,
                new FlushCommand<I>("flush rbd mirror " + name, replayer)},
               {"rbd mirror restart " + name,
                new RestartCommand<I>("restart rbd mirror " + name, replayer)},
               {"rbd mirror start " + name,
                new StartCommand<I>("start rbd mirror " + name, replayer)},
               {"rbd mirror status " + name,
                new StatusCommand<I>("get status for rbd mirror " + name, replayer)},
               {"rbd mirror stop " + name,
                new StopCommand<I>("stop rbd mirror " + name, replayer)}} {
  }

  int register_commands() {
    for (auto &it : commands) {
      int r = admin_socket->register_command(it.first, this,
                                             it.second->desc);
      if (r < 0) {
        return r;
      }
      it.second->registered = true;
    }
    return 0;
  }

  ~ImageReplayerAdminSocketHook() override {
    admin_socket->unregister_commands(this);
    for (auto &it : commands) {
      delete it.second;
    }
    commands.clear();
  }

  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    auto i = commands.find(command);
    ceph_assert(i != commands.end());
    return i->second->call(f);
  }

private:
  typedef std::map<std::string, ImageReplayerAdminSocketCommand<I>*,
		   std::less<>> Commands;

  AdminSocket *admin_socket;
  Commands commands;
};

} // anonymous namespace

// 引导报告的是当前步骤，刷新描述不会推进日志或快照的复制位置。
template <typename I>
void ImageReplayer<I>::BootstrapProgressContext::update_progress(
  const std::string &description, bool flush)
{
  // 标明描述来自引导阶段，并清除上一步的错误码。
  const std::string desc = "bootstrapping, " + description;
  replayer->set_state_description(0, desc);
  // 仅要求刷新时才安排状态更新，连续进度可以只更新内存描述。
  if (flush) {
    replayer->update_mirror_image_status(false, boost::none);
  }
}

// 将不同回放后端的通知统一交给单镜像状态机。
template <typename I>
struct ImageReplayer<I>::ReplayerListener
  : public image_replayer::ReplayerListener {
  // 回指拥有监听器的对象，后端停止后才会释放监听器。
  ImageReplayer<I>* image_replayer;

  // 构造时固定通知目标，重新启动可复用同一监听器。
  ReplayerListener(ImageReplayer<I>* image_replayer)
    : image_replayer(image_replayer) {
  }

  // 通知本身不携带结果，由上层查询后端当前状态。
  void handle_notification() override {
    image_replayer->handle_replayer_notification();
  }
};

// 创建时只绑定镜像身份与共享服务，实际远端在引导时选择。
template <typename I>
ImageReplayer<I>::ImageReplayer(
    librados::IoCtx &local_io_ctx, const std::string &local_mirror_uuid,
    const std::string &global_image_id, Threads<I> *threads,
    InstanceWatcher<I> *instance_watcher,
    MirrorStatusUpdater<I>* local_status_updater,
    journal::CacheManagerHandler *cache_manager_handler,
    PoolMetaCache* pool_meta_cache) :
  m_local_io_ctx(local_io_ctx), m_local_mirror_uuid(local_mirror_uuid),
  m_global_image_id(global_image_id), m_threads(threads),
  m_instance_watcher(instance_watcher),
  m_local_status_updater(local_status_updater),
  m_cache_manager_handler(cache_manager_handler),
  m_pool_meta_cache(pool_meta_cache),
  // 本地名称尚未解析，先以全局编号标识该镜像。
  m_local_image_name(global_image_id),
  m_lock(ceph::make_mutex("rbd::mirror::ImageReplayer " +
      stringify(local_io_ctx.get_id()) + " " + global_image_id)),
  // 进度接收器和后端监听器都回调本对象。
  m_progress_cxt(this),
  m_replayer_listener(new ReplayerListener(this))
{
  // Register asok commands using a temporary "remote_pool_name/global_image_id"
  // name.  When the image name becomes known on start the asok commands will be
  // re-registered using "remote_pool_name/remote_image_name" name.

  m_image_spec = image_replayer::util::compute_image_spec(
    local_io_ctx, global_image_id);
  register_admin_socket_hook();
}

// 销毁前核对异步启停流程已经交还资源和回调。
template <typename I>
ImageReplayer<I>::~ImageReplayer()
{
  unregister_admin_socket_hook();
  // 构建器、引导引用、待完成通知和定时事件都必须已清空。
  ceph_assert(m_state_builder == nullptr);
  ceph_assert(m_on_start_finish == nullptr);
  ceph_assert(m_on_stop_contexts.empty());
  ceph_assert(m_bootstrap_request == nullptr);
  ceph_assert(m_update_status_task == nullptr);
  // 后端不会再发通知，此时可释放监听器。
  delete m_replayer_listener;
}

// 实例汇总健康度时读取最近缓存的站点状态。
template <typename I>
image_replayer::HealthState ImageReplayer<I>::get_health_state() const {
  // 与状态发布路径互斥，按同一份可选状态判断。
  std::lock_guard locker{m_lock};

  // 没有保留异常状态时计为正常。
  if (!m_mirror_image_status_state) {
    return image_replayer::HEALTH_STATE_OK;
  } else if (*m_mirror_image_status_state ==
               cls::rbd::MIRROR_IMAGE_STATUS_STATE_SYNCING ||
             *m_mirror_image_status_state ==
               cls::rbd::MIRROR_IMAGE_STATUS_STATE_UNKNOWN) {
    // 初始同步和远端角色未确定均计为警告。
    return image_replayer::HEALTH_STATE_WARNING;
  }
  // 其余被保留的异常状态按错误计入实例统计。
  return image_replayer::HEALTH_STATE_ERROR;
}

// 把实例提供的对端加入下一轮引导的候选集合。
template <typename I>
void ImageReplayer<I>::add_peer(const Peer<I>& peer) {
  dout(10) << "peer=" << peer << dendl;

  // 与引导选择共用状态锁，避免选择过程中集合变化。
  std::lock_guard locker{m_lock};
  auto it = m_peers.find(peer);
  // 相同 UUID 已登记时不覆盖原连接。
  if (it == m_peers.end()) {
    m_peers.insert(peer);
  }
}

// 让下一次状态读取看到配套的结果码和描述。
template <typename I>
void ImageReplayer<I>::set_state_description(int r, const std::string &desc) {
  dout(10) << "r=" << r << ", desc=" << desc << dendl;

  // 持锁成对写入，避免状态任务组合不同阶段的信息。
  std::lock_guard l{m_lock};
  m_last_r = r;
  m_state_desc = desc;
}

// 只有通过启动条件检查后才接管调用方的完成回调。
template <typename I>
void ImageReplayer<I>::start(Context *on_finish, bool manual, bool restart)
{
  dout(10) << "on_finish=" << on_finish << dendl;

  int r = 0;
  {
    // 将检查和转入启动态放在同一临界区，防止并发启动。
    std::lock_guard locker{m_lock};
    // 上轮尚未彻底停止时拒绝新一轮引导。
    if (!is_stopped_()) {
      derr << "already running" << dendl;
      r = -EINVAL;
    } else if (m_manual_stop && !manual) {
      // 自动轮询不能覆盖先前的手动停止。
      dout(5) << "stopped manually, ignoring start without manual flag"
	      << dendl;
      r = -EPERM;
    } else if (restart && !m_restart_requested) {
      // 延迟到达的重启回调须确认期间没有普通停止撤销重启。
      dout(10) << "canceled restart" << dendl;
      r = -ECANCELED;
    } else {
      // 先占用启动态，再清理上一轮结果和一次性请求标志。
      m_state = STATE_STARTING;
      m_last_r = 0;
      m_state_desc.clear();
      m_manual_stop = false;
      m_delete_requested = false;
      m_restart_requested = false;
      // 新一轮停机仍需走两端状态清理。
      m_status_removed = false;

      // 允许无回调启动，否则保留唯一等待者直到成功或清理结束。
      if (on_finish != nullptr) {
        ceph_assert(m_on_start_finish == nullptr);
        m_on_start_finish = on_finish;
      }
      // 只有上一轮停止等待者已移交才能启动。
      ceph_assert(m_on_stop_contexts.empty());
    }
  }

  // 条件检查失败时在锁外直接答复，不启动异步清理。
  if (r < 0) {
    if (on_finish) {
      on_finish->complete(r);
    }
    return;
  }

  // 启动态已发布，若此刻收到停止，引导阶段会补查。
  bootstrap();
}

// 发起本地与远端镜像检查，必要时由引导请求进行初始同步。
template <typename I>
void ImageReplayer<I>::bootstrap() {
  dout(10) << dendl;

  // 选择对端和登记可取消请求期间与停止路径互斥。
  std::unique_lock locker{m_lock};
  // 没有远端时先释放状态锁，再按缺失错误进入启动收尾。
  if (m_peers.empty()) {
    locker.unlock();

    dout(5) << "no peer clusters" << dendl;
    on_start_fail(-ENOENT, "no peer clusters");
    return;
  }

  // TODO need to support multiple remote images
  ceph_assert(!m_peers.empty());
  // 当前只选按 UUID 排序的首个对端，不会并行回放多个来源。
  m_remote_image_peer = *m_peers.begin();

  // 上轮构建器必须已销毁，本次引导才可写入新对象。
  ceph_assert(m_state_builder == nullptr);
  // 引导结束时统一回到角色、错误和重同步判断。
  auto ctx = create_context_callback<
      ImageReplayer, &ImageReplayer<I>::handle_bootstrap>(this);
  // 传入两端上下文，并由请求回填模式构建器和重同步标志。
  auto request = image_replayer::BootstrapRequest<I>::create(
      m_threads, m_local_io_ctx, m_remote_image_peer.io_ctx, m_instance_watcher,
      m_global_image_id, m_local_mirror_uuid,
      m_remote_image_peer.remote_pool_meta, m_cache_manager_handler,
      m_pool_meta_cache, &m_progress_cxt, &m_state_builder, &m_resync_requested,
      ctx);

  // 额外持有一份引用，使停止和状态查询能在完成前获取请求。
  request->get();
  m_bootstrap_request = request;

  // proceed even if stop was requested to allow for m_delete_requested
  // to get set; cancel() would prevent BootstrapRequest from going into
  // image sync
  // 若停止先到则预置取消，仍让引导检查远端是否已消失。
  if (m_stop_requested) {
    request->cancel();
  }
  // 锁外提交状态和请求，避免进度回调重入状态锁。
  locker.unlock();

  // 先排入启动状态更新，后续进度可能继续更新描述。
  update_mirror_image_status(false, boost::none);
  // 发送后由完成回调决定进入回放还是关闭已有资源。
  request->send();
}

// 引导返回时先处理请求所有权，再解释镜像关系。
template <typename I>
void ImageReplayer<I>::handle_bootstrap(int r) {
  dout(10) << "r=" << r << dendl;
  {
    // 在状态锁内撤销可供停止路径借用的请求指针。
    std::lock_guard locker{m_lock};
    // 归还引导时额外取得的引用，请求自身的引用由其完成路径释放。
    m_bootstrap_request->put();
    m_bootstrap_request = nullptr;
  }

  // set m_delete_requested early to ensure that in case remote
  // image no longer exists local image gets deleted even if start
  // is interrupted
  // 远端关联丢失须先记下删除意图，普通缺失错误不会走此分支。
  if (r == -ENOLINK) {
    dout(5) << "remote image no longer exists" << dendl;
    m_delete_requested = true;
  }

  // 停止优先于继续启动，但不会丢掉上面记录的删除意图。
  if (on_start_interrupted()) {
    return;
  } else if (r == -ENOMSG) {
    dout(5) << "local image is primary" << dendl;
    // 本地已是主镜像，无需接收远端更新，以零结果收尾。
    on_start_fail(0, "local image is primary");
    return;
  } else if (r == -EREMOTEIO) {
    dout(5) << "remote image is not primary" << dendl;
    // 远端不是主镜像，保留错误供停止状态映射为未知。
    on_start_fail(-EREMOTEIO, "remote image is not primary");
    return;
  } else if (r == -EEXIST) {
    // 发现分裂脑时中止，不能直接把一端变更覆盖到另一端。
    on_start_fail(r, "split-brain detected");
    return;
  } else if (r == -ENOLINK) {
    // 远端已消失时不创建后端，清理阶段再核对本地副本。
    on_start_fail(0, "remote image no longer exists");
    return;
  } else if (r == -ERESTART) {
    // 暂态冲突留给外层下一次启动重新检查。
    on_start_fail(r, "image in transient state, try again");
    return;
  } else if (r < 0) {
    // 其余负返回码原样传入统一关闭流程。
    on_start_fail(r, "error bootstrapping replay");
    return;
  } else if (m_resync_requested) {
    // 要求重建副本时先停机移入回收站，不能继续使用当前副本。
    on_start_fail(0, "resync requested");
    return;
  }

  // 引导成功且无重同步请求后才初始化具体后端。
  start_replay();
}

// 把回放模式的选择交给引导阶段创建的构建器。
template <typename I>
void ImageReplayer<I>::start_replay() {
  dout(10) << dendl;

  // 在状态锁下安装唯一后端，避免停止路径看见未安装的对象。
  std::unique_lock locker{m_lock};
  ceph_assert(m_replayer == nullptr);
  // 日志后端跟踪提交位置，快照后端更新非主快照的复制进度。
  m_replayer = m_state_builder->create_replayer(m_threads, m_instance_watcher,
                                                m_local_mirror_uuid,
                                                m_remote_image_peer.uuid,
                                                m_pool_meta_cache,
                                                m_replayer_listener);

  // 后端初始化异步返回，此时外层仍处于启动态。
  auto ctx = create_context_callback<
    ImageReplayer<I>, &ImageReplayer<I>::handle_start_replay>(this);
  // 初始化完成只决定能否进入回放，尚不能说明两端数据已追平。
  m_replayer->init(ctx);
}

// 接收初始化结果，并处理初始化期间到达的停止请求。
template <typename I>
void ImageReplayer<I>::handle_start_replay(int r) {
  dout(10) << "r=" << r << dendl;

  // 已请求停止时由中断路径接手清理，不再发布启动成功。
  if (on_start_interrupted()) {
    return;
  } else if (r < 0) {
    // 初始化失败时先复制后端描述，销毁后无法再查询。
    std::string error_description = m_replayer->get_error_description();
    // 仅当连接断开且后端明确要求重同步时才安排重建。
    if (r == -ENOTCONN && m_replayer->is_resync_requested()) {
      std::unique_lock locker{m_lock};
      m_resync_requested = true;
    }

    // shut down not required if init failed
    // 初始化失败的后端直接销毁，剩余镜像资源仍由构建器关闭。
    m_replayer->destroy();
    m_replayer = nullptr;

    derr << "error starting replay: " << cpp_strerror(r) << dendl;
    // 保留初始化错误供最终启动回调使用。
    on_start_fail(r, error_description);
    return;
  }

  Context *on_finish = nullptr;
  {
    // 锁内切换状态并取走启动回调，停机尾声不会重复完成它。
    std::unique_lock locker{m_lock};
    ceph_assert(m_state == STATE_STARTING);
    m_state = STATE_REPLAYING;
    std::swap(m_on_start_finish, on_finish);

    // 先取状态锁再取定时器锁，使首个周期任务与回放态一起建立。
    std::unique_lock timer_locker{m_threads->timer_lock};
    schedule_update_mirror_image_replay_status();
  }

  // 强制排队发布回放状态，无需等待状态写入才答复启动。
  update_mirror_image_status(true, boost::none);
  // 补查前一次中断检查后到达的停止请求。
  if (on_replay_interrupted()) {
    if (on_finish != nullptr) {
      // 即使已开始停机，本次初始化仍按后端返回值完成。
      on_finish->complete(r);
    }
    return;
  }

  dout(10) << "start succeeded" << dendl;
  // 仅向实际登记的调用方报告启动结果。
  if (on_finish != nullptr) {
    dout(10) << "on finish complete, r=" << r << dendl;
    on_finish->complete(r);
  }
}

// 把启动未进入回放的各个出口转到工作队列统一收尾。
template <typename I>
void ImageReplayer<I>::on_start_fail(int r, const std::string &desc)
{
  dout(10) << "r=" << r << ", desc=" << desc << dendl;
  // 捕获原始启动结果和说明，队列自身的返回值不参与判断。
  Context *ctx = new LambdaContext([this, r, desc](int _r) {
      {
	// 锁内切换到停止中，使后续停止调用加入已有清理。
	std::lock_guard locker{m_lock};
        ceph_assert(m_state == STATE_STARTING);
        m_state = STATE_STOPPING;
        // 这些错误的区别只影响日志级别，传给收尾的结果保持不变。
        if (r < 0 && r != -ECANCELED && r != -EREMOTEIO && r != -ENOENT) {
          derr << "start failed: " << cpp_strerror(r) << dendl;
        } else {
          dout(10) << "start canceled" << dendl;
        }
      }

      // 在关闭前保存原因，供最后一次状态更新使用。
      set_state_description(r, desc);
      // 普通状态请求在停止中会被过滤，最终状态由关闭链强制更新。
      update_mirror_image_status(false, boost::none);
      // 原始结果随异步关闭链一直传到启动等待者。
      shut_down(r);
    });
  // 入队使持有状态锁的中断检查也能安全发起收尾。
  m_threads->work_queue->queue(ctx, 0);
}

// 在异步阶段交界处取锁检查停止意图。
template <typename I>
bool ImageReplayer<I>::on_start_interrupted() {
  std::lock_guard locker{m_lock};
  return on_start_interrupted(m_lock);
}

// 调用方必须仍在启动态，已被中断时不得再推进后端。
template <typename I>
bool ImageReplayer<I>::on_start_interrupted(ceph::mutex& lock) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_state == STATE_STARTING);
  // 未收到停止时由当前回调继续处理引导或初始化结果。
  if (!m_stop_requested) {
    return false;
  }

  // 排队报告启动取消，返回真要求调用方立即退出。
  on_start_fail(-ECANCELED, "");
  return true;
}

// 合并并发停止，分别处理中断引导、停止回放和已停止三种情况。
template <typename I>
void ImageReplayer<I>::stop(Context *on_finish, bool manual, bool restart)
{
  dout(10) << "on_finish=" << on_finish << ", manual=" << manual
           << ", restart=" << restart << dendl;

  image_replayer::BootstrapRequest<I> *bootstrap_request = nullptr;
  bool shut_down_replay = false;
  bool is_stopped = false;
  {
    // 锁内决定由谁发起清理，同时保存其余等待者。
    std::lock_guard locker{m_lock};

    // 已停止或已有停止请求时不重复发起清理。
    if (!is_running_()) {
      // 后到的手动停止仍可禁止下一轮自动启动。
      if (manual && !m_manual_stop) {
        dout(10) << "marking manual" << dendl;
        m_manual_stop = true;
      }
      // 普通停止撤销待执行的重启，重启自身调用的停止保留意图。
      if (!restart && m_restart_requested) {
        dout(10) << "canceling restart" << dendl;
        m_restart_requested = false;
      }
      // 已彻底停止时无需排队，出锁后立即答复。
      if (is_stopped_()) {
        dout(10) << "already stopped" << dendl;
        is_stopped = true;
      } else {
        dout(10) << "joining in-flight stop" << dendl;
        // 清理尚未完成，追加等待者共享最终结果。
        if (on_finish != nullptr) {
          m_on_stop_contexts.push_back(on_finish);
        }
      }
    } else {
      // 启动期间由引导或初始化回调检查中断并发起收尾。
      if (m_state == STATE_STARTING) {
        dout(10) << "canceling start" << dendl;
        // 引导请求可能尚未登记，或已交给后端初始化阶段。
        if (m_bootstrap_request != nullptr) {
          bootstrap_request = m_bootstrap_request;
          // 额外引用跨越解锁窗口，即使引导同时完成也能安全调用取消。
          bootstrap_request->get();
        }
      } else {
        dout(10) << "interrupting replay" << dendl;
        // 回放已开始，由本次停止在锁外触发关闭。
        shut_down_replay = true;
      }

      // 首个停止请求负责建立等待列表并发布停止意图。
      ceph_assert(m_on_stop_contexts.empty());
      if (on_finish != nullptr) {
        m_on_stop_contexts.push_back(on_finish);
      }
      // 立即阻止新的运行态工作，实际状态切换可晚于此处。
      m_stop_requested = true;
      m_manual_stop = manual;
    }
  }

  // 已停止的重复调用返回参数错误，回调可在锁外重入。
  if (is_stopped) {
    if (on_finish) {
      on_finish->complete(-EINVAL);
    }
    return;
  }

  // avoid holding lock since bootstrap request will update status
  // 只取消已取得引用的请求，其余启动阶段依靠中断检查退出。
  if (bootstrap_request != nullptr) {
    dout(10) << "canceling bootstrap" << dendl;
    // 取消可能触发进度更新，调用时不得占用外层状态锁。
    bootstrap_request->cancel();
    // 归还停止路径的临时引用，引导结果仍由原完成回调接收。
    bootstrap_request->put();
  }

  // 已进入回放时走幂等的停止入口。
  if (shut_down_replay) {
    on_stop_replay();
  }
}

// 主动停止和后端中断共用此入口，只执行一次关闭。
template <typename I>
void ImageReplayer<I>::on_stop_replay(int r, const std::string &desc)
{
  dout(10) << dendl;

  {
    // 锁内检查并离开回放态，避免两次通知同时启动关闭链。
    std::lock_guard locker{m_lock};
    // 迟到或重复的通知不覆盖首次停止原因。
    if (m_state != STATE_REPLAYING) {
      // might be invoked multiple times while stopping
      return;
    }

    // 标记停止并切换阶段，周期回调后续不再续排。
    m_stop_requested = true;
    m_state = STATE_STOPPING;
  }

  // 先撤销尚未触发的周期事件，在途工作另行等待。
  cancel_update_mirror_image_replay_status();
  // 保存实际回放错误，供站点状态和封禁检查使用。
  set_state_description(r, desc);
  // 强制发布停止中状态，绕过普通更新的停机过滤。
  update_mirror_image_status(true, boost::none);
  // 回放错误已单独记录，正常停止流程从零结果开始。
  shut_down(0);
}

// 通过停止回调串联重新启动，允许期间撤销重启。
template <typename I>
void ImageReplayer<I>::restart(Context *on_finish)
{
  {
    // 在状态锁下登记重启意图，供普通停止和启动回调共同检查。
    std::lock_guard locker{m_lock};
    m_restart_requested = true;
  }

  // 回调保留最终等待者，停止结果不直接交给它。
  auto ctx = new LambdaContext(
    [this, on_finish](int r) {
      if (r < 0) {
	// Try start anyway.
      }
      // 即使停止报告已停止，也按手动启动并复查重启标志。
      start(on_finish, true, true);
    });
  // 标明此次停止属于重启，避免撤销自己刚登记的请求。
  stop(ctx, false, true);
}

// 同步等待当前后端完成刷新，不暴露后端返回码。
template <typename I>
void ImageReplayer<I>::flush()
{
  C_SaferCond ctx;

  {
    // 持锁确认回放器仍可用，并在停机切换前提交请求。
    std::unique_lock locker{m_lock};
    // 启动或清理阶段不向后端提交刷新。
    if (m_state != STATE_REPLAYING) {
      return;
    }

    dout(10) << dendl;
    ceph_assert(m_replayer != nullptr);
    // 日志模式刷新本地回放和提交位置，快照模式当前仅排队报告成功。
    m_replayer->flush(&ctx);
  }

  // 释放状态锁后等待，允许异步回调取得锁继续执行。
  int r = ctx.wait();
  // 只有刷新成功才尝试重新发布状态。
  if (r >= 0) {
    update_mirror_image_status(false, boost::none);
  }
}

// 检查初始化成功交接期间是否已经请求停止。
template <typename I>
bool ImageReplayer<I>::on_replay_interrupted()
{
  bool shut_down;
  {
    // 在锁内读取标志，锁外调用会重新取锁的停止入口。
    std::lock_guard locker{m_lock};
    shut_down = m_stop_requested;
  }

  // 已收到停止时立即发起收尾，由停止入口过滤重复调用。
  if (shut_down) {
    on_stop_replay();
  }
  return shut_down;
}

template <typename I>
void ImageReplayer<I>::print_status(Formatter *f)
{
  dout(10) << dendl;

  std::lock_guard l{m_lock};

  f->open_object_section("image_replayer");
  f->dump_string("name", m_image_spec);
  f->dump_string("state", to_string(m_state));
  f->close_section();
}

// 只在回放期间安排周期状态采集，任务每次触发后再续排。
template <typename I>
void ImageReplayer<I>::schedule_update_mirror_image_replay_status() {
  // 调用方同时持有状态锁和定时器锁，避免停机与安装事件交错。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  ceph_assert(ceph_mutex_is_locked_by_me(m_threads->timer_lock));
  // 工作队列接手前可能已经停止，重新检查后再决定是否续排。
  if (m_state != STATE_REPLAYING) {
    return;
  }

  dout(10) << dendl;

  // periodically update the replaying status even if nothing changes
  // so that we can adjust our performance stats
  // 每个回放器同一时刻只保留一个尚未触发的事件。
  ceph_assert(m_update_status_task == nullptr);
  m_update_status_task = create_context_callback<
    ImageReplayer<I>,
    &ImageReplayer<I>::handle_update_mirror_image_replay_status>(this);
  // 十秒后重新采集状态，这个周期不控制数据提交。
  m_threads->timer->add_event_after(10, m_update_status_task);
}

// 定时器回调只负责移交工作，不在定时器锁内获取状态锁。
template <typename I>
void ImageReplayer<I>::handle_update_mirror_image_replay_status(int r) {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked_by_me(m_threads->timer_lock));

  // 事件已触发，清除指针使取消路径不再撤销它。
  ceph_assert(m_update_status_task != nullptr);
  m_update_status_task = nullptr;

  // 工作队列先请求一次普通更新，再检查是否需要下一轮。
  auto ctx = new LambdaContext([this](int) {
      update_mirror_image_status(false, boost::none);

      {
	// 按状态锁在前的顺序重取两把锁，避免与启动时反向等待。
	std::unique_lock locker{m_lock};
	std::unique_lock timer_locker{m_threads->timer_lock};

	// 根据此刻的回放状态续排，停机后跳过。
	schedule_update_mirror_image_replay_status();
      }
      // 转交任务到此结束，状态查询本身还有独立的计数。
      m_in_flight_op_tracker.finish_op();
    });

  // 在入队前计数，使关闭路径也能等待尚未执行的任务。
  m_in_flight_op_tracker.start_op();
  m_threads->work_queue->queue(ctx, 0);
}

// 撤销未触发的周期事件，已转交的任务由在途计数保护。
template <typename I>
void ImageReplayer<I>::cancel_update_mirror_image_replay_status() {
  // 与事件触发共用定时器锁，避免同时修改事件指针。
  std::unique_lock timer_locker{m_threads->timer_lock};
  if (m_update_status_task != nullptr) {
    dout(10) << dendl;

    // 只有成功撤销才在此处清空指针。
    if (m_threads->timer->cancel_event(m_update_status_task)) {
      m_update_status_task = nullptr;
    }
  }
}

// 过滤停机期间的普通更新，允许显式发布最终状态。
template <typename I>
void ImageReplayer<I>::update_mirror_image_status(
    bool force, const OptionalState &opt_state) {
  dout(15) << "force=" << force << ", "
           << "state=" << opt_state << dendl;

  {
    // 锁内同时检查当前阶段和停止标志。
    std::lock_guard locker{m_lock};
    // 已请求停止但尚未完全停止时，只接收强制更新。
    if (!force && !is_stopped_() && !is_running_()) {
      dout(15) << "shut down in-progress: ignoring update" << dendl;
      return;
    }
  }

  // 每次更新单独计数，后端需要异步生成描述时延续这份计数。
  m_in_flight_op_tracker.start_op();
  auto ctx = new LambdaContext(
    [this, force, opt_state](int r) {
      // 在工作队列读取实际状态，显式阶段参数随回调保留。
      set_mirror_image_status_update(force, opt_state);
    });
  // 排队即返回，调用方不等待两端更新器写入。
  m_threads->work_queue->queue(ctx, 0);
}

// 生成站点状态并交给两端更新器，不在这里提交复制检查点。
template <typename I>
void ImageReplayer<I>::set_mirror_image_status_update(
    bool force, const OptionalState &opt_state) {
  dout(15) << "force=" << force << ", "
           << "state=" << opt_state << dendl;

  reregister_admin_socket_hook();

  State state;
  std::string state_desc;
  int last_r;
  bool stopping_replay;

  // 初始为空，随后从锁内快照继承上轮未消除的健康状态。
  auto mirror_image_status_state = boost::make_optional(
    false, cls::rbd::MIRROR_IMAGE_STATUS_STATE_UNKNOWN);
  image_replayer::BootstrapRequest<I>* bootstrap_request = nullptr;
  {
    // 同时复制阶段、描述、结果和后端是否仍存在，避免跨阶段拼接。
    std::lock_guard locker{m_lock};
    state = m_state;
    state_desc = m_state_desc;
    mirror_image_status_state = m_mirror_image_status_state;
    last_r = m_last_r;
    stopping_replay = (m_replayer != nullptr);

    // 查询同步进度前额外持有引导请求，允许其完成回调并发释放引用。
    if (m_bootstrap_request != nullptr) {
      bootstrap_request = m_bootstrap_request;
      bootstrap_request->get();
    }
  }

  bool syncing = false;
  // 在外层锁外查询请求自身的同步状态，避免嵌套两层状态锁。
  if (bootstrap_request != nullptr) {
    syncing = bootstrap_request->is_syncing();
    // 查询完成即归还临时引用，不延长请求到发布结束。
    bootstrap_request->put();
    bootstrap_request = nullptr;
  }

  // 显式阶段只影响本次发布，内部仍可处于停止中。
  if (opt_state) {
    state = *opt_state;
  }

  cls::rbd::MirrorImageSiteStatus status;
  // 此字段说明站点正在报告状态，停止回放时也可为真。
  status.up = true;
  switch (state) {
  // 启动阶段进一步区分实际镜像同步与普通引导。
  case STATE_STARTING:
    // 仅存在同步请求时发布同步进度，并保留警告状态。
    if (syncing) {
      status.state = cls::rbd::MIRROR_IMAGE_STATUS_STATE_SYNCING;
      status.description = state_desc.empty() ? "syncing" : state_desc;
      mirror_image_status_state = status.state;
    } else {
      // 普通启动使用固定描述，暂时沿用之前的健康标记。
      status.state = cls::rbd::MIRROR_IMAGE_STATUS_STATE_STARTING_REPLAY;
      status.description = "starting replay";
    }
    break;
  // 回放阶段向具体后端获取描述，可能需要异步补充信息。
  case STATE_REPLAYING:
    status.state = cls::rbd::MIRROR_IMAGE_STATUS_STATE_REPLAYING;
    {
      std::string desc;
      // 查询回调和同步返回路径共享本次更新的在途计数。
      auto on_req_finish = new LambdaContext(
        [this, force](int r) {
          dout(15) << "replay status ready: r=" << r << dendl;
          // 异步准备成功后重新读取当前阶段，期间可能已开始停止。
          if (r >= 0) {
            set_mirror_image_status_update(force, boost::none);
          } else if (r == -EAGAIN) {
            // 暂时无法提供状态时放弃本次更新并归还计数。
            m_in_flight_op_tracker.finish_op();
          }
        });

      // 同步取得描述时后端以-EEXIST 完成回调，由下方继续发布。
      ceph_assert(m_replayer != nullptr);
      // 返回假表示本次不能直接使用描述，计数由查询回调接管。
      if (!m_replayer->get_replay_status(&desc, on_req_finish)) {
        dout(15) << "waiting for replay status" << dendl;
        return;
      }

      // 后端已提供可用描述，清除上轮保留的异常状态。
      status.description = "replaying, " + desc;
      mirror_image_status_state = boost::make_optional(
        false, cls::rbd::MIRROR_IMAGE_STATUS_STATE_UNKNOWN);
    }
    break;
  // 关闭阶段根据后端是否仍存在选择过渡状态或最终结果。
  case STATE_STOPPING:
    // 回放器尚在关闭时先报告停止中，避免提前显示已停止。
    if (stopping_replay) {
      status.state = cls::rbd::MIRROR_IMAGE_STATUS_STATE_STOPPING_REPLAY;
      status.description = state_desc.empty() ? "stopping replay" : state_desc;
      break;
    }
    // FALLTHROUGH
  // 后端已释放的停止阶段也在此根据最近结果分类。
  case STATE_STOPPED:
    // 远端不是主镜像时发布未知状态，健康汇总按警告处理。
    if (last_r == -EREMOTEIO) {
      status.state = cls::rbd::MIRROR_IMAGE_STATUS_STATE_UNKNOWN;
      status.description = state_desc;
      mirror_image_status_state = status.state;
    } else if (last_r < 0 && last_r != -ECANCELED) {
      // 除取消外的其余负值保留错误，便于重启期间继续显示。
      status.state = cls::rbd::MIRROR_IMAGE_STATUS_STATE_ERROR;
      status.description = state_desc;
      mirror_image_status_state = status.state;
    } else {
      // 正常退出和主动取消都报告停止并清除异常标记。
      status.state = cls::rbd::MIRROR_IMAGE_STATUS_STATE_STOPPED;
      status.description = state_desc.empty() ? "stopped" : state_desc;
      mirror_image_status_state = boost::none;
    }
    break;
  default:
    ceph_assert(!"invalid state");
  }

  {
    // 将本次分类写回状态锁保护的缓存，供实例汇总读取。
    std::lock_guard locker{m_lock};
    m_mirror_image_status_state = mirror_image_status_state;
  }

  // prevent the status from ping-ponging when failed replays are restarted
  // 如果本次仍保留错误，覆盖临时启动状态以免反复切换。
  if (mirror_image_status_state &&
      *mirror_image_status_state == cls::rbd::MIRROR_IMAGE_STATUS_STATE_ERROR) {
    status.state = *mirror_image_status_state;
  }

  dout(15) << "status=" << status << dendl;
  // 本地更新器先缓存状态，强制标志要求尽快排队写入。
  m_local_status_updater->set_mirror_image_status(m_global_image_id, status,
                                                  force);
  // 只有选定对端提供了更新器才向远端同步同一份站点状态。
  if (m_remote_image_peer.mirror_status_updater != nullptr) {
    m_remote_image_peer.mirror_status_updater->set_mirror_image_status(
      m_global_image_id, status, force);
  }

  // 此处只确认状态已交给更新器，实际存储写入由更新器跟踪。
  m_in_flight_op_tracker.finish_op();
}

// 在停止态排空状态查询，再按后端、镜像资源、最终通知的顺序关闭。
template <typename I>
void ImageReplayer<I>::shut_down(int r) {
  dout(10) << "r=" << r << dendl;

  {
    // 确认已进入停止中，普通周期更新不会再启动新一轮回放采集。
    std::lock_guard locker{m_lock};
    ceph_assert(m_state == STATE_STOPPING);
  }

  // 状态回调仍可能访问回放器，不能提前销毁后端。
  if (!m_in_flight_op_tracker.empty()) {
    dout(15) << "waiting for in-flight operations to complete" << dendl;
    // 归零后重新进入并复查计数，保留最初的启动或停止结果。
    m_in_flight_op_tracker.wait_for_ops(new LambdaContext([this, r](int) {
        shut_down(r);
      }));
    return;
  }

  // chain the shut down sequence (reverse order)
  // 从末尾向前包装回调，内部关闭返回码不替换原始结果。
  Context *ctx = new LambdaContext(
    [this, r](int _r) {
      // 先排队发布停止态，内部状态仍需等后续清理才可切换。
      update_mirror_image_status(true, STATE_STOPPED);
      // 进入删除和状态清理阶段，必要时再等此次发布任务。
      handle_shut_down(r);
    });

  // destruct the state builder
  // 即使启动失败也可能已有部分镜像资源需要关闭。
  if (m_state_builder != nullptr) {
    ctx = new LambdaContext([this, ctx](int r) {
      // 构建器先关闭所持资源，保留镜像编号供随后判断删除条件。
      m_state_builder->close(ctx);
    });
  }

  // close the replayer
  // 只有实际创建且仍保留的后端才需要执行异步关闭。
  if (m_replayer != nullptr) {
    ctx = new LambdaContext([this, ctx](int r) {
      // 关闭回调到达后才销毁后端，清空指针再移交构建器。
      m_replayer->destroy();
      m_replayer = nullptr;
      ctx->complete(0);
    });
    // 最后包装的回调最先执行，后端停止期间仍可使用构建器资源。
    ctx = new LambdaContext([this, ctx](int r) {
      m_replayer->shut_down(ctx);
    });
  }

  // 在工作队列启动整条关闭链，避免在当前回调内同步拆除资源。
  m_threads->work_queue->queue(ctx, 0);
}

// 每次异步清理返回都重新进入，依靠已消费的标志跳过完成步骤。
template <typename I>
void ImageReplayer<I>::handle_shut_down(int r) {
  bool resync_requested = false;
  bool delete_requested = false;
  bool unregister_asok_hook = false;
  {
    // 锁内提取本轮清理意图，避免后续回调再次提交同一次移入。
    std::lock_guard locker{m_lock};

    // 仅远端关联消失且仍有本地镜像编号时安排删除。
    if (m_delete_requested && m_state_builder != nullptr &&
        !m_state_builder->local_image_id.empty()) {
      // 删除路径要求远端编号为空，不能移走仍有关联的副本。
      ceph_assert(m_state_builder->remote_image_id.empty());
      dout(0) << "remote image no longer exists: scheduling deletion" << dendl;
      unregister_asok_hook = true;
      // 取走删除请求并另记删除进行中，供稍后的状态移除使用。
      std::swap(delete_requested, m_delete_requested);
      m_delete_in_progress = true;
    }

    // 重同步也需要移走旧副本，单独保留其语义传给回收站。
    std::swap(resync_requested, m_resync_requested);
    // 没有移入任务且找不到任一端镜像时，缺失错误才标记为结束。
    if (!delete_requested && !resync_requested && m_last_r == -ENOENT &&
        ((m_state_builder == nullptr) ||
         (m_state_builder->local_image_id.empty() &&
          m_state_builder->remote_image_id.empty()))) {
      dout(0) << "mirror image no longer exists" << dendl;
      unregister_asok_hook = true;
      // 外层实例轮询可据此销毁对象，不再为它重复启动。
      m_finished = true;
    }
  }

  if (unregister_asok_hook) {
    unregister_admin_socket_hook();
  }

  // 删除和重同步共用移入请求，真正清除由回收站监听器另行调度。
  if (delete_requested || resync_requested) {
    dout(5) << "moving image to trash" << dendl;
    // 移入回调忽略自身返回码，继续沿用进入关闭时的结果。
    auto ctx = new LambdaContext([this, r](int) {
      handle_shut_down(r);
    });
    // 用全局编号定位本地副本，重同步标志影响孤立副本的处理。
    ImageDeleter<I>::trash_move(m_local_io_ctx, m_global_image_id,
                                resync_requested, m_threads->work_queue, ctx);
    return;
  }

  // 最终状态更新可能尚在排队，先等它交给更新器。
  if (!m_in_flight_op_tracker.empty()) {
    dout(15) << "waiting for in-flight operations to complete" << dendl;
    // 等待后重新检查清理阶段，避免过早移除待发布状态。
    m_in_flight_op_tracker.wait_for_ops(new LambdaContext([this, r](int) {
        handle_shut_down(r);
      }));
    return;
  }

  // 每轮只发起一次两端状态清理，完成后再继续销毁构建器。
  if (!m_status_removed) {
    auto ctx = new LambdaContext([this, r](int) {
      // 此标志表示清理回调已返回，不单独传播其错误码。
      m_status_removed = true;
      handle_shut_down(r);
    });
    // 删除路径要求移除状态，普通停机只取消后续刷新。
    remove_image_status(m_delete_in_progress, ctx);
    return;
  }

  // 已不再需要镜像编号和模式资源，可以释放已关闭的构建器。
  if (m_state_builder != nullptr) {
    m_state_builder->destroy();
    m_state_builder = nullptr;
  }

  dout(10) << "stop complete" << dendl;
  Context *on_start = nullptr;
  Contexts on_stop_contexts;
  {
    // 在锁内一次取走所有等待者并发布停止态，回调在锁外执行。
    std::lock_guard locker{m_lock};
    // 尚未交付的启动回调来自未成功切入回放的路径。
    std::swap(on_start, m_on_start_finish);
    on_stop_contexts = std::move(m_on_stop_contexts);
    // 清除停止请求，使后续启动可重新进入运行状态。
    m_stop_requested = false;
    ceph_assert(m_state == STATE_STOPPING);
    m_state = STATE_STOPPED;
  }

  // 若启动者仍在等待，先由它接收原始结果。
  if (on_start != nullptr) {
    dout(10) << "on start finish complete, r=" << r << dendl;
    on_start->complete(r);
    // 启动错误已交给启动者，此后加入的停止等待者收到成功。
    r = 0;
  }
  // 没有启动等待者时，所有停止回调直接接收传入结果。
  for (auto ctx : on_stop_contexts) {
    dout(10) << "on stop finish " << ctx << " complete, r=" << r << dendl;
    ctx->complete(r);
  }
}

// 将后端通知分为重命名、要求重同步、回放终止和普通状态变化。
template <typename I>
void ImageReplayer<I>::handle_replayer_notification() {
  dout(10) << dendl;

  // 先在状态锁下确认仍可访问构建器与本地镜像。
  std::unique_lock locker{m_lock};
  // 非回放阶段忽略迟到通知，避免与关闭路径重复清理。
  if (m_state != STATE_REPLAYING) {
    // might be attempting to shut down
    return;
  }

  {
    // detect a rename of the local image
    ceph_assert(m_state_builder != nullptr &&
                m_state_builder->local_image_ctx != nullptr);
    // 共享持有镜像锁读取名称，避免并发重命名造成不一致。
    std::shared_lock image_locker{m_state_builder->local_image_ctx->image_lock};
    // 名称改变仅更新本地缓存，全局镜像编号保持不变。
    if (m_local_image_name != m_state_builder->local_image_ctx->name) {
      // will re-register with new name after next status update
      dout(10) << "image renamed" << dendl;
      m_local_image_name = m_state_builder->local_image_ctx->name;
    }
  }

  // replayer cannot be shut down while notification is in-flight
  ceph_assert(m_replayer != nullptr);
  // 在途通知保证后端仍有效，释放外层锁后再查询或发起停机。
  locker.unlock();

  // 重同步优先于一般回放终止，保留移走旧副本的意图。
  if (m_replayer->is_resync_requested()) {
    dout(10) << "resync requested" << dendl;
    m_resync_requested = true;
    // 按正常停止收尾，重建工作留给后续引导。
    on_stop_replay(0, "resync requested");
    return;
  }

  // 后端已停止回放时取得实际错误码和说明。
  if (!m_replayer->is_replaying()) {
    auto error_code = m_replayer->get_error_code();
    auto error_description = m_replayer->get_error_description();
    dout(10) << "replay interrupted: "
             << "r=" << error_code << ", "
             << "error=" << error_description << dendl;
    // 将后端原因交给停止入口，最终状态按该原因分类。
    on_stop_replay(error_code, error_description);
    return;
  }

  // 回放仍在继续时只请求更新描述。
  update_mirror_image_status(false, {});
}

template <typename I>
std::string ImageReplayer<I>::to_string(const State state) {
  switch (state) {
  case ImageReplayer<I>::STATE_STARTING:
    return "Starting";
  case ImageReplayer<I>::STATE_REPLAYING:
    return "Replaying";
  case ImageReplayer<I>::STATE_STOPPING:
    return "Stopping";
  case ImageReplayer<I>::STATE_STOPPED:
    return "Stopped";
  default:
    break;
  }
  return "Unknown(" + stringify(state) + ")";
}

template <typename I>
void ImageReplayer<I>::register_admin_socket_hook() {
  ImageReplayerAdminSocketHook<I> *asok_hook;
  {
    std::lock_guard locker{m_lock};
    if (m_asok_hook != nullptr) {
      return;
    }

    dout(15) << "registered asok hook: " << m_image_spec << dendl;
    asok_hook = new ImageReplayerAdminSocketHook<I>(
      g_ceph_context, m_image_spec, this);
    int r = asok_hook->register_commands();
    if (r == 0) {
      m_asok_hook = asok_hook;
      return;
    }
    derr << "error registering admin socket commands" << dendl;
  }
  delete asok_hook;
}

template <typename I>
void ImageReplayer<I>::unregister_admin_socket_hook() {
  dout(15) << dendl;

  AdminSocketHook *asok_hook = nullptr;
  {
    std::lock_guard locker{m_lock};
    std::swap(asok_hook, m_asok_hook);
  }
  delete asok_hook;
}

template <typename I>
void ImageReplayer<I>::reregister_admin_socket_hook() {
  std::unique_lock locker{m_lock};
  if (m_state == STATE_STARTING && m_bootstrap_request != nullptr) {
    m_local_image_name = m_bootstrap_request->get_local_image_name();
  }

  auto image_spec = image_replayer::util::compute_image_spec(
    m_local_io_ctx, m_local_image_name);
  if (m_asok_hook != nullptr && m_image_spec == image_spec) {
    return;
  }

  dout(15) << "old_image_spec=" << m_image_spec << ", "
           << "new_image_spec=" << image_spec << dendl;
  m_image_spec = image_spec;

  if (m_state == STATE_STOPPING || m_state == STATE_STOPPED) {
    // no need to re-register if stopping
    return;
  }
  locker.unlock();

  unregister_admin_socket_hook();
  register_admin_socket_hook();
}

// 先处理本地状态，再把同一清理要求传给远端。
template <typename I>
void ImageReplayer<I>::remove_image_status(bool force, Context *on_finish)
{
  // 无论本地回调结果如何都继续远端步骤。
  auto ctx = new LambdaContext([this, force, on_finish](int) {
    remove_image_status_remote(force, on_finish);
  });

  // 只有本地更新器还持有该镜像记录时才需要发起清理。
  if (m_local_status_updater->exists(m_global_image_id)) {
    dout(15) << "removing local mirror image status" << dendl;
    // 删除镜像时请求立即排队移除状态。
    if (force) {
      m_local_status_updater->remove_mirror_image_status(
        m_global_image_id, true, ctx);
    } else {
      // 普通停止只移出刷新集合，保留已经发布的最终状态。
      m_local_status_updater->remove_refresh_mirror_image_status(
        m_global_image_id, ctx);
    }
    return;
  }

  // 本地无记录也要进入远端清理路径。
  ctx->complete(0);
}

// 远端状态可能从未建立，跳过时同样结束清理。
template <typename I>
void ImageReplayer<I>::remove_image_status_remote(bool force, Context *on_finish)
{
  // 选中对端且其更新器仍有该镜像记录时才提交操作。
  if (m_remote_image_peer.mirror_status_updater != nullptr &&
      m_remote_image_peer.mirror_status_updater->exists(m_global_image_id)) {
    dout(15) << "removing remote mirror image status" << dendl;
    // 强制清理会向远端更新器登记状态删除。
    if (force) {
      m_remote_image_peer.mirror_status_updater->remove_mirror_image_status(
        m_global_image_id, true, on_finish);
    } else {
      // 普通停止让远端停止周期刷新该条目。
      m_remote_image_peer.mirror_status_updater->remove_refresh_mirror_image_status(
        m_global_image_id, on_finish);
    }
    return;
  }
  // 无远端操作可等待时直接完成可选回调。
  if (on_finish) {
    on_finish->complete(0);
  }
}

template <typename I>
std::ostream &operator<<(std::ostream &os, const ImageReplayer<I> &replayer)
{
  os << "ImageReplayer: " << &replayer << " [" << replayer.get_local_pool_id()
     << "/" << replayer.get_global_image_id() << "]";
  return os;
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::ImageReplayer<librbd::ImageCtx>;
