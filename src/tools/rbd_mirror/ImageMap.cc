// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "include/container_ios.h"

#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "tools/rbd_mirror/Threads.h"

#include "ImageMap.h"
#include "image_map/LoadRequest.h"
#include "image_map/SimplePolicy.h"
#include "image_map/UpdateRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::ImageMap: " << this << " " \
                           << __func__ << ": "

using namespace std;

namespace rbd {
namespace mirror {

using ::operator<<;
using image_map::Policy;

using librbd::util::unique_lock_name;
using librbd::util::create_async_context_callback;

// 每条实例通知对应一次在途计数，应答处理完毕后才归还。
template <typename I>
struct ImageMap<I>::C_NotifyInstance : public Context {
  // 回到原映射对象更新策略或来源表。
  ImageMap* image_map;
  // 复制编号，使应答不依赖临时通知批次。
  std::string global_image_id;
  // 真值表示接管或释放，假值表示对端镜像移除。
  bool acquire_release;

  // 构造时登记操作，覆盖通知发送到异步应答之间的时间。
  C_NotifyInstance(ImageMap* image_map, const std::string& global_image_id,
                   bool acquire_release)
    : image_map(image_map), global_image_id(global_image_id),
      acquire_release(acquire_release) {
    image_map->start_async_op();
  }

  // 根据通知类型选择应答路径，两条路径共用计数收尾。
  void finish(int r) override {
    // 接管和释放都属于策略动作，失败可能触发重试。
    if (acquire_release) {
      image_map->handle_peer_ack(global_image_id, r);
    } else {
      // 对端删除通知不推进映射状态机。
      image_map->handle_peer_ack_remove(global_image_id, r);
    }
    // 完成应答处理后，关闭等待者才可继续。
    image_map->finish_async_op();
  }
};

// 绑定命名空间及本实例，后续通过监听器向选中的实例发消息。
template <typename I>
ImageMap<I>::ImageMap(librados::IoCtx &ioctx, Threads<I> *threads,
                      const std::string& instance_id,
                      image_map::Listener &listener)
  : m_ioctx(ioctx), m_threads(threads), m_instance_id(instance_id),
    m_listener(listener),
    m_lock(ceph::make_mutex(
      unique_lock_name("rbd::mirror::ImageMap::m_lock", this))) {
}

// 析构时不再允许异步应答或任一计时事件引用本对象。
template <typename I>
ImageMap<I>::~ImageMap() {
  ceph_assert(m_async_op_tracker.empty());
  ceph_assert(m_timer_task == nullptr);
  ceph_assert(m_rebalance_task == nullptr);
}

// 把本次结果逐个交给策略，决定后续动作。
template <typename I>
void ImageMap<I>::continue_action(const std::set<std::string> &global_image_ids,
                                  int r) {
  dout(20) << dendl;

  {
    // 持锁检查关闭标志并访问策略，避免与关闭释放策略交错。
    std::lock_guard locker{m_lock};
    // 迟到的应答只需由外层归还在途计数。
    if (m_shutting_down) {
      return;
    }

    // 同一批使用同一结果，各镜像仍按自己的状态转换。
    for (auto const &global_image_id : global_image_ids) {
      // 策略通常重试失败动作，对已判死实例的通知失败则可继续推进。
      bool schedule = m_policy->finish_action(global_image_id, r);
      // 需要重试或还有下一步时才重新加入待处理集合。
      if (schedule) {
        schedule_action(global_image_id);
      }
    }
  }

  // 释放映射锁后再获取定时器锁，遵循全局锁顺序。
  schedule_update_task();
}

// 用请求保存的两组编号恢复本次存储操作影响的镜像集合。
template <typename I>
void ImageMap<I>::handle_update_request(
    const Updates &updates,
    const std::set<std::string> &remove_global_image_ids, int r) {
  dout(20) << "r=" << r << dendl;

  std::set<std::string> global_image_ids;

  // 删除项没有更新记录，先把它们单独加入。
  global_image_ids.insert(remove_global_image_ids.begin(),
                          remove_global_image_ids.end());
  // 补入写入项并按全局编号去重。
  for (auto const &update : updates) {
    global_image_ids.insert(update.global_image_id);
  }

  // 将批次结果交回状态机，成功写入后才能安排接管。
  continue_action(global_image_ids, r);
}

// 异步提交实例分配，记录中没有日志位置或快照复制进度。
template <typename I>
void ImageMap<I>::update_image_mapping(Updates&& map_updates,
                                       std::set<std::string>&& map_removals) {
  // 本轮仅有实例通知时无需构造存储请求。
  if (map_updates.empty() && map_removals.empty()) {
    return;
  }

  dout(5) << "updates=[" << map_updates << "], "
          << "removes=[" << map_removals << "]" << dendl;

  // 回调按值保留批次，提交后仍能定位每个待推进的镜像。
  Context *on_finish = new LambdaContext(
    [this, map_updates, map_removals](int r) {
      handle_update_request(map_updates, map_removals, r);
      // 先处理完更新结果再解除关闭等待。
      finish_async_op();
    });
  // 将完成处理转交工作队列，避免从存储回调直接进入策略。
  on_finish = create_async_context_callback(m_threads->work_queue, on_finish);

  // empty meta policy for now..
  image_map::PolicyMetaNone policy_meta;

  bufferlist bl;
  // 即使没有额外策略参数，也编码约定的空策略数据。
  encode(image_map::PolicyData(policy_meta), bl);

  // prepare update map
  std::map<std::string, cls::rbd::MirrorImageMap> update_mapping;
  // 每个全局编号保存目标实例、策略分配时间和编码后的元数据。
  for (auto const &update : map_updates) {
    update_mapping.emplace(
      update.global_image_id, cls::rbd::MirrorImageMap(update.instance_id,
      update.mapped_time, bl));
  }

  // 在发送前计数，移动给请求的记录与回调副本各自独立。
  start_async_op();
  image_map::UpdateRequest<I> *req = image_map::UpdateRequest<I>::create(
    m_ioctx, std::move(update_mapping), std::move(map_removals), on_finish);
  // 提交结果由工作队列上的完成回调消费。
  req->send();
}

// 每轮只启动每个镜像当前的一步，后续步骤等待对应应答。
template <typename I>
void ImageMap<I>::process_updates() {
  dout(20) << dendl;

  // 更新事件已出队，定时器锁仍阻止关闭路径同时撤销策略。
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(m_timer_task == nullptr);

  Updates map_updates;
  std::set<std::string> map_removals;
  Updates acquire_updates;
  Updates release_updates;

  // gather updates by advancing the state machine
  // 锁住待办集合和策略，使动作选择与目标查询看到同一次分配。
  m_lock.lock();
  // 遍历去重后的镜像编号，分别收集四类动作。
  for (auto const &global_image_id : m_global_image_ids) {
    // 启动动作可能改变归属，因此随后才读取实例信息。
    image_map::ActionType action_type =
      m_policy->start_action(global_image_id);
    image_map::LookupInfo info = m_policy->lookup(global_image_id);

    dout(15) << "global_image_id=" << global_image_id << ", "
             << "action=" << action_type << ", "
             << "instance=" << info.instance_id << dendl;
    switch (action_type) {
    // 已无动作的镜像不产生任何请求。
    case image_map::ACTION_TYPE_NONE:
      continue;
    // 新建或迁移分配时必须先确定目标实例，再保存映射。
    case image_map::ACTION_TYPE_MAP_UPDATE:
      ceph_assert(info.instance_id != image_map::UNMAPPED_INSTANCE_ID);
      map_updates.emplace_back(global_image_id, info.instance_id,
                               info.mapped_time);
      break;
    // 解除分配只需按全局编号删除持久记录。
    case image_map::ACTION_TYPE_MAP_REMOVE:
      map_removals.emplace(global_image_id);
      break;
    // 将接管通知发往已选定的实例。
    case image_map::ACTION_TYPE_ACQUIRE:
      ceph_assert(info.instance_id != image_map::UNMAPPED_INSTANCE_ID);
      acquire_updates.emplace_back(global_image_id, info.instance_id);
      break;
    // 释放动作仍需知道当前持有者，不能提前清掉映射。
    case image_map::ACTION_TYPE_RELEASE:
      ceph_assert(info.instance_id != image_map::UNMAPPED_INSTANCE_ID);
      release_updates.emplace_back(global_image_id, info.instance_id);
      break;
    }
  }
  // 本轮工作已复制到局部批次，后续应答可重新登记编号。
  m_global_image_ids.clear();
  m_lock.unlock();

  // notify listener (acquire, release) and update on-disk map. note
  // that its safe to process this outside m_lock as we still hold
  // timer lock.
  // 在映射锁外派发通知，应答通过工作队列返回。
  notify_listener_acquire_release_images(acquire_updates, release_updates);
  // 另一组镜像需要写入或移除映射，独立等待存储结果。
  update_image_mapping(std::move(map_updates), std::move(map_removals));
}

// 普通回调先取得定时器锁，与事件触发和撤销互斥。
template <typename I>
void ImageMap<I>::schedule_update_task() {
  std::lock_guard timer_lock{m_threads->timer_lock};
  schedule_update_task(m_threads->timer_lock);
}

// 调度时合并待办，并重新计算空闲检查时间。
template <typename I>
void ImageMap<I>::schedule_update_task(const ceph::mutex &timer_lock) {
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));

  // 即使当前没有待办，也要考虑空闲再均衡。
  schedule_rebalance_task();

  // 已有批次会读取整个待办集合，无需重设其触发时间。
  if (m_timer_task != nullptr) {
    return;
  }

  {
    // 按定时器锁在前的顺序读取待办集合。
    std::lock_guard locker{m_lock};
    // 空集合无需单独触发一次更新。
    if (m_global_image_ids.empty()) {
      return;
    }
  }

  // 事件触发后先释放任务槽位，允许后续回调调度下一批。
  m_timer_task = new LambdaContext([this](int r) {
      ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
      m_timer_task = nullptr;

      // 在定时器锁下提取并发送当前批次。
      process_updates();
    });

  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  // 配置以秒为单位，窗口内的多次变化合并执行。
  double after = cct->_conf.get_val<double>("rbd_mirror_image_policy_update_throttle_interval");

  dout(20) << "scheduling image check update (" << m_timer_task << ")"
           << " after " << after << " second(s)" << dendl;
  // 从本次调度起等待指定秒数。
  m_threads->timer->add_event_after(after, m_timer_task);
}

// 空闲检查触发时重新确认是否还有正在推进的动作。
template <typename I>
void ImageMap<I>::rebalance() {
  ceph_assert(m_rebalance_task == nullptr);

  {
    // 在同一临界区检查待办并登记策略选出的迁移项。
    std::lock_guard locker{m_lock};
    // 有在途通知、存储请求或待办时跳过本轮迁移。
    if (m_async_op_tracker.empty() && m_global_image_ids.empty()){
      dout(20) << "starting rebalance" << dendl;

      std::set<std::string> remap_global_image_ids;
      // 传空实例列表，复用策略的负载调整逻辑而不新增成员。
      m_policy->add_instances({}, &remap_global_image_ids);

      // 只调度策略选中的镜像，后续按释放、改写、接管推进。
      for (auto const &global_image_id : remap_global_image_ids) {
        schedule_action(global_image_id);
      }
    }
  }

  // 仍持定时器锁，直接安排待办和下一次空闲检查。
  schedule_update_task(m_threads->timer_lock);
}

// 以最近一次调度为起点计算再均衡等待时间。
template <typename I>
void ImageMap<I>::schedule_rebalance_task() {
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));

  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());

  // fetch the updated value of idle timeout for (re)scheduling
  double resched_after = cct->_conf.get_val<double>(
    "rbd_mirror_image_policy_rebalance_timeout");
  // 零秒时不新建事件，此分支也不会撤销已有事件。
  if (!resched_after) {
    return;
  }

  // cancel existing rebalance task if any before scheduling
  // 非零配置下先取消旧事件，重新计算空闲窗口。
  if (m_rebalance_task != nullptr) {
    m_threads->timer->cancel_event(m_rebalance_task);
  }

  // 触发时清空任务指针，使再均衡可以安排下一轮。
  m_rebalance_task = new LambdaContext([this](int _) {
      ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
      m_rebalance_task = nullptr;

      rebalance();
    });

  dout(20) << "scheduling rebalance (" << m_rebalance_task << ")"
           << " after " << resched_after << " second(s)" << dendl;
  // 按配置的秒数延迟执行空闲检查。
  m_threads->timer->add_event_after(resched_after, m_rebalance_task);
}

// 持锁登记全局编号，重复调度由集合自动合并。
template <typename I>
void ImageMap<I>::schedule_action(const std::string &global_image_id) {
  dout(20) << "global_image_id=" << global_image_id << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));

  m_global_image_ids.emplace(global_image_id);
}

// 将交接动作交给监听器，每条应答独立返回工作队列。
template <typename I>
void ImageMap<I>::notify_listener_acquire_release_images(
    const Updates &acquire, const Updates &release) {
  // 两类通知都为空时本批只需考虑存储操作。
  if (acquire.empty() && release.empty()) {
    return;
  }

  dout(5) << "acquire=[" << acquire << "], "
          << "release=[" << release << "]" << dendl;

  // 逐个通知目标实例接管，应答只表示实例处理了请求。
  for (auto const &update : acquire) {
    m_listener.acquire_image(
      update.global_image_id, update.instance_id,
      create_async_context_callback(
        m_threads->work_queue,
        new C_NotifyInstance(this, update.global_image_id, true)));
  }

  // 逐个通知原实例释放，策略依据应答决定是否迁移或撤销。
  for (auto const &update : release) {
    m_listener.release_image(
      update.global_image_id, update.instance_id,
      create_async_context_callback(
        m_threads->work_queue,
        new C_NotifyInstance(this, update.global_image_id, true)));
  }
}

// 通知实例某个远端来源消失，保留站点身份供接收方判断。
template <typename I>
void ImageMap<I>::notify_listener_remove_images(const std::string &mirror_uuid,
                                                const Updates &remove) {
  dout(5) << "mirror_uuid=" << mirror_uuid << ", "
          << "remove=[" << remove << "]" << dendl;

  // 每项使用独立回调，假值将应答导向来源表清理。
  for (auto const &update : remove) {
    m_listener.remove_image(
      mirror_uuid, update.global_image_id, update.instance_id,
      create_async_context_callback(
        m_threads->work_queue,
        new C_NotifyInstance(this, update.global_image_id, false)));
  }
}

// 从持久记录恢复分配后，向原实例重新发送接管动作。
template <typename I>
void ImageMap<I>::handle_load(const std::map<std::string,
                              cls::rbd::MirrorImageMap> &image_mapping) {
  dout(20) << dendl;

  {
    // 锁内初始化策略和待办，避免外部增删看到半份映射。
    std::lock_guard locker{m_lock};
    // 策略把已有记录置于初始化状态，首个动作是接管。
    m_policy->init(image_mapping);

    // 逐项登记，避免把读回映射当成实例已经接管。
    for (auto& pair : image_mapping) {
      schedule_action(pair.first);
    }
  }
  // 锁外启动合并调度，实际通知在定时器触发后发送。
  schedule_update_task();
}

// 对端移除应答清理该镜像的整个来源条目。
template <typename I>
void ImageMap<I>::handle_peer_ack_remove(const std::string &global_image_id,
                                         int r) {
  // 与并发的来源增删共用映射锁。
  std::lock_guard locker{m_lock};
  dout(5) << "global_image_id=" << global_image_id << dendl;

  // 即使通知失败也继续清理，此处不安排重试。
  if (r < 0) {
    derr << "failed to remove global_image_id=" << global_image_id << dendl;
  }

  auto peer_it = m_peer_map.find(global_image_id);
  // 其他应答可能已经移除了这个编号。
  if (peer_it == m_peer_map.end()) {
    return;
  }

  // 按全局编号整项删除，不再逐个核对站点。
  m_peer_map.erase(peer_it);
}

// 合并同一镜像的多个来源，避免重复发起分配。
template <typename I>
void ImageMap<I>::update_images_added(
    const std::string &mirror_uuid,
    const std::set<std::string> &global_image_ids) {
  dout(5) << "mirror_uuid=" << mirror_uuid << ", "
          << "global_image_ids=[" << global_image_ids << "]" << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 在调用方持锁期间逐个登记本站点报告的镜像。
  for (auto const &global_image_id : global_image_ids) {
    auto result = m_peer_map[global_image_id].insert(mirror_uuid);
    // 只有本次插入成功且集合从空变为非空才通知策略。
    if (result.second && m_peer_map[global_image_id].size() == 1) {
      // 策略可以把变更留给在途动作，要求立即推进时才入队。
      if (m_policy->add_image(global_image_id)) {
        schedule_action(global_image_id);
      }
    }
  }
}

// 分开判断单个远端消失和镜像整体解除分配。
template <typename I>
void ImageMap<I>::update_images_removed(
    const std::string &mirror_uuid,
    const std::set<std::string> &global_image_ids) {
  dout(5) << "mirror_uuid=" << mirror_uuid << ", "
          << "global_image_ids=[" << global_image_ids << "]" << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));

  Updates to_remove;
  // 对每个消失的镜像先查原归属，供稍后的通知使用。
  for (auto const &global_image_id : global_image_ids) {
    image_map::LookupInfo info = m_policy->lookup(global_image_id);
    bool image_mapped = (info.instance_id != image_map::UNMAPPED_INSTANCE_ID);

    // 尚无来源记录时，以已有映射作为需要移除的初始判断。
    bool image_removed = image_mapped;
    bool peer_removed = false;
    auto peer_it = m_peer_map.find(global_image_id);
    // 存在来源集合时改用实际删除结果，重复通知不会再次触发。
    if (peer_it != m_peer_map.end()) {
      auto& peer_set = peer_it->second;
      peer_removed = peer_set.erase(mirror_uuid);
      // 只有本次确实移除了最后一个来源才解除分配。
      image_removed = peer_removed && peer_set.empty();
    }

    // 远端来源确实消失且有实例负责时，即使本地仍存在也要通知。
    if (image_mapped && peer_removed && !mirror_uuid.empty()) {
      // peer image has been deleted
      to_remove.emplace_back(global_image_id, info.instance_id);
    }

    // 整体消失需要通过策略释放实例并撤销持久分配。
    if (image_removed) {
      // local and peer images have been deleted
      // 已有动作时由策略决定立即调度还是延后推进。
      if (m_policy->remove_image(global_image_id)) {
        schedule_action(global_image_id);
      }
    }
  }

  // 在映射锁内先发出对端移除通知，不等待下一轮批处理。
  if (!to_remove.empty()) {
    // removal notification will be notified instantly. this is safe
    // even after scheduling action for images as we still hold m_lock
    notify_listener_remove_images(mirror_uuid, to_remove);
  }
}

// 根据新增成员重新评估现有分配。
template <typename I>
void ImageMap<I>::update_instances_added(
    const std::vector<std::string> &instance_ids) {
  {
    // 锁内检查生命周期，关闭后策略可能已经释放。
    std::lock_guard locker{m_lock};
    if (m_shutting_down) {
      return;
    }

    std::vector<std::string> filtered_instance_ids;
    // 按加入方向筛选，禁用分布式分配时只接纳本实例。
    filter_instance_ids(instance_ids, &filtered_instance_ids, false);
    // 没有合格成员时不触发策略调整。
    if (filtered_instance_ids.empty()) {
      return;
    }

    dout(20) << "instance_ids=" << filtered_instance_ids << dendl;

    std::set<std::string> remap_global_image_ids;
    // 首次成员更新还会核对加载的旧实例是否仍然存活。
    m_policy->add_instances(filtered_instance_ids, &remap_global_image_ids);

    // 收集需要迁移的镜像，同一编号在一轮内只调度一次。
    for (auto const &global_image_id : remap_global_image_ids) {
      schedule_action(global_image_id);
    }
  }

  // 释放映射锁再调度，避免与定时器回调逆序取锁。
  schedule_update_task();
}

// 成员离开时安排移交其负责的镜像。
template <typename I>
void ImageMap<I>::update_instances_removed(
    const std::vector<std::string> &instance_ids) {
  {
    // 在检查关闭和更新策略之间保持锁，避免策略失效。
    std::lock_guard locker{m_lock};
    if (m_shutting_down) {
      return;
    }

    std::vector<std::string> filtered_instance_ids;
    // 移除方向的过滤规则与加入方向不同。
    filter_instance_ids(instance_ids, &filtered_instance_ids, true);
    // 过滤后无离线实例时保持当前分配。
    if (filtered_instance_ids.empty()) {
      return;
    }

    dout(20) << "instance_ids=" << filtered_instance_ids << dendl;

    std::set<std::string> remap_global_image_ids;
    // 策略标记离线实例并返回需要重新分配的镜像。
    m_policy->remove_instances(filtered_instance_ids, &remap_global_image_ids);

    // 把受影响编号并入下一批，实际目标由状态机选择。
    for (auto const &global_image_id : remap_global_image_ids) {
      schedule_action(global_image_id);
    }
  }

  // 出锁后统一安排更新和空闲检查。
  schedule_update_task();
}

// 接收命名空间监听器报告的单个来源的镜像变化。
template <typename I>
void ImageMap<I>::update_images(const std::string &mirror_uuid,
                                std::set<std::string> &&added_global_image_ids,
                                std::set<std::string> &&removed_global_image_ids) {
  dout(5) << "mirror_uuid=" << mirror_uuid << ", " << "added_count="
          << added_global_image_ids.size() << ", " << "removed_count="
          << removed_global_image_ids.size() << dendl;

  {
    // 来源表和策略必须一起变更，关闭开始后不再接收新批次。
    std::lock_guard locker{m_lock};
    if (m_shutting_down) {
      return;
    }

    // 先撤销旧来源，同批重新出现的编号随后再登记。
    if (!removed_global_image_ids.empty()) {
      update_images_removed(mirror_uuid, removed_global_image_ids);
    }
    // 非空新增集合才参与来源查重和分配。
    if (!added_global_image_ids.empty()) {
      update_images_added(mirror_uuid, added_global_image_ids);
    }
  }

  // 两组变化合并调度，避免在增删之间启动动作。
  schedule_update_task();
}

// 一次交接应答只推进对应的一个全局镜像编号。
template <typename I>
void ImageMap<I>::handle_peer_ack(const std::string &global_image_id, int r) {
  dout (20) << "global_image_id=" << global_image_id << ", r=" << r
            << dendl;

  continue_action({global_image_id}, r);
}

// 初始化分配策略并异步读取本命名空间的已有映射。
template <typename I>
void ImageMap<I>::init(Context *on_finish) {
  dout(20) << dendl;

  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  std::string policy_type = cct->_conf.get_val<string>("rbd_mirror_image_policy_type");

  // 两种配置共用简单策略，差别体现在实例过滤。
  if (policy_type == "none" || policy_type == "simple") {
    m_policy.reset(image_map::SimplePolicy::create(m_ioctx));
  } else {
    // 未识别的配置直接终止，不能带空策略继续加载。
    ceph_abort(); // not really needed as such, but catch it.
  }

  dout(20) << "mapping policy=" << policy_type << dendl;

  // 计数覆盖加载和策略恢复，回调对象同时保存读取结果。
  start_async_op();
  C_LoadMap *ctx = new C_LoadMap(this, on_finish);
  // 请求将结果写入回调持有的容器。
  image_map::LoadRequest<I> *req = image_map::LoadRequest<I>::create(
    m_ioctx, &ctx->image_mapping, ctx);
  // 完成回调负责区分加载失败和成功恢复。
  req->send();
}

// 先阻止定时器再进入策略，然后等待异步通知和存储请求。
template <typename I>
void ImageMap<I>::shut_down(Context *on_finish) {
  dout(20) << dendl;

  {
    // 按定时器锁、映射锁的顺序与批处理互斥。
    std::lock_guard timer_lock{m_threads->timer_lock};

    {
      // 标记关闭和释放策略不可被外部更新拆开。
      std::lock_guard locker{m_lock};
      ceph_assert(!m_shutting_down);

      m_shutting_down = true;
      m_policy.reset();
    }

    // 撤销尚未派发的批次，避免访问已释放的策略。
    if (m_timer_task != nullptr) {
      m_threads->timer->cancel_event(m_timer_task);
      m_timer_task = nullptr;
    }
    // 空闲检查有独立的事件，也须一并撤销。
    if (m_rebalance_task != nullptr) {
      m_threads->timer->cancel_event(m_rebalance_task);
      m_rebalance_task = nullptr;
    }
  }

  // 释放两把锁后等待，使在途应答能够检查关闭标志并退出。
  wait_for_async_ops(on_finish);
}

// 按配置限制加入和离开事件的可见范围。
template <typename I>
void ImageMap<I>::filter_instance_ids(
    const std::vector<std::string> &instance_ids,
    std::vector<std::string> *filtered_instance_ids, bool removal) const {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  std::string policy_type = cct->_conf.get_val<string>("rbd_mirror_image_policy_type");

  // 普通策略保留调用方报告的全部实例。
  if (policy_type != "none") {
    *filtered_instance_ids = instance_ids;
    return;
  }

  // 禁用分布式分配时仍需清理外部实例遗留的归属。
  if (removal) {
    // propagate removals for external instances
    for (auto& instance_id : instance_ids) {
      // 本实例不参与这条离线清理路径。
      if (instance_id != m_instance_id) {
        filtered_instance_ids->push_back(instance_id);
      }
    }
  } else if (std::find(instance_ids.begin(), instance_ids.end(),
                       m_instance_id) != instance_ids.end()) {
    // propagate addition only for local instance
    // 加入事件中明确出现本实例时才把它交给策略。
    filtered_instance_ids->push_back(m_instance_id);
  }
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::ImageMap<librbd::ImageCtx>;
