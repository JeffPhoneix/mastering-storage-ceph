// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_MAP_H
#define CEPH_RBD_MIRROR_IMAGE_MAP_H

#include <vector>

#include "common/ceph_mutex.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "include/Context.h"
#include "common/AsyncOpTracker.h"
#include "cls/rbd/cls_rbd_types.h"
#include "include/rados/librados.hpp"

#include "image_map/Policy.h"
#include "image_map/Types.h"

namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct Threads;

// 在命名空间内分配镜像回放责任，持久化全局镜像编号到实例的映射。
template <typename ImageCtxT = librbd::ImageCtx>
class ImageMap {
public:
  // 由调用方提供实例身份和负责发送实例通知的监听器。
  static ImageMap *create(librados::IoCtx &ioctx, Threads<ImageCtxT> *threads,
                          const std::string& instance_id,
                          image_map::Listener &listener) {
    return new ImageMap(ioctx, threads, instance_id, listener);
  }

  // 销毁前必须结束所有异步操作并撤销两个定时任务。
  ~ImageMap();

  // init (load) the instance map from disk
  // 读回已有分配后安排重新接管，初始化回调不等待接管应答。
  void init(Context *on_finish);

  // shut down map operations
  // 关闭入口并等待已发出的存储请求和实例通知收尾。
  void shut_down(Context *on_finish);

  // update (add/remove) images
  // 空站点标识代表本地，同一批先撤销旧来源再登记新增来源。
  void update_images(const std::string &mirror_uuid,
                     std::set<std::string> &&added_global_image_ids,
                     std::set<std::string> &&removed_global_image_ids);

  // add/remove instances
  // 实例加入时由策略决定哪些镜像需要重新分配。
  void update_instances_added(const std::vector<std::string> &instances);
  // 离线实例负责的镜像交回策略选择新归属。
  void update_instances_removed(const std::vector<std::string> &instances);

private:
  // 实例通知的单次回调，区分交接应答与对端删除应答。
  struct C_NotifyInstance;

  // 保存外部资源引用，策略延迟到初始化时按配置创建。
  ImageMap(librados::IoCtx &ioctx, Threads<ImageCtxT> *threads,
           const std::string& instance_id, image_map::Listener &listener);

  // 一条映射变更或实例通知所需的目标信息。
  struct Update {
    // 用跨集群一致的镜像标识关联策略状态和持久记录。
    std::string global_image_id;
    // 指定接管、释放或接收对端删除通知的实例。
    std::string instance_id;
    // 分配发生的时间，供策略恢复映射时使用。
    utime_t mapped_time;

    // 持久化时沿用策略给出的分配时间。
    Update(const std::string &global_image_id, const std::string &instance_id,
           utime_t mapped_time)
      : global_image_id(global_image_id),
        instance_id(instance_id),
        mapped_time(mapped_time) {
    }
    // 仅发送通知时用当前时间构造记录，不改写磁盘映射。
    Update(const std::string &global_image_id, const std::string &instance_id)
      : Update(global_image_id, instance_id, ceph_clock_now()) {
    }

    friend std::ostream& operator<<(std::ostream& os,
                                    const Update& update) {
      os << "{global_image_id=" << update.global_image_id << ", "
         << "instance_id=" << update.instance_id << "}";
      return os;
    }

  };
  // 按动作类别收集本轮需要交付的记录。
  typedef std::list<Update> Updates;

  // Lock ordering: m_threads->timer_lock, m_lock

  // 读写当前池和命名空间中的实例映射。
  librados::IoCtx &m_ioctx;
  // 共享定时器负责合并变更，工作队列接收异步结果。
  Threads<ImageCtxT> *m_threads;
  // 禁用分布式分配时用本实例编号筛选成员变化。
  std::string m_instance_id;
  // 借用命名空间监听器转发实例间通知。
  image_map::Listener &m_listener;

  // 持有各镜像的分配状态机，关闭时在锁内释放。
  std::unique_ptr<image_map::Policy> m_policy; // our mapping policy

  // 非空时后续变更并入已安排的更新批次。
  Context *m_timer_task = nullptr;
  // 保护策略、来源集合、待处理编号和关闭标志。
  ceph::mutex m_lock;
  // 关闭后拒绝新的变更及迟到应答对策略的推进。
  bool m_shutting_down = false;
  // 统计读写请求与通知，关闭回调等待计数归零。
  AsyncOpTracker m_async_op_tracker;

  // global_image_id -> registered peers ("" == local, remote otherwise)
  // 记录哪些来源仍报告该镜像，用于区分单侧消失与整体移除。
  std::map<std::string, std::set<std::string> > m_peer_map;

  // 待推进的全局编号集合，同一批内每个镜像最多推进一步。
  std::set<std::string> m_global_image_ids;

  // 空闲再均衡事件独立于批量更新事件。
  Context *m_rebalance_task = nullptr;

  // 读请求把映射写入回调自身，直至初始化策略时仍有效。
  struct C_LoadMap : Context {
    // 返回发起读取的映射对象，在途计数覆盖此次回调。
    ImageMap *image_map;
    // 向初始化调用方传递加载结果。
    Context *on_finish;

    // 按全局编号暂存从池中读回的实例和分配时间。
    std::map<std::string, cls::rbd::MirrorImageMap> image_mapping;

    // 将结果容器的生命周期与上层完成通知绑定。
    C_LoadMap(ImageMap *image_map, Context *on_finish)
      : image_map(image_map),
        on_finish(on_finish) {
    }

    // 只有读取成功才安装映射，失败时不采用部分结果。
    void finish(int r) override {
      if (r == 0) {
        image_map->handle_load(image_mapping);
      }

      // 先结束加载计数，再将原始返回码交给调用方。
      image_map->finish_async_op();
      on_finish->complete(r);
    }
  };

  // async op-tracker helper routines
  // 发出异步请求前登记，防止关闭提前完成。
  void start_async_op() {
    m_async_op_tracker.start_op();
  }
  // 结果处理完毕后归还一次计数。
  void finish_async_op() {
    m_async_op_tracker.finish_op();
  }
  // 等待已登记操作退出，允许无在途操作时直接完成。
  void wait_for_async_ops(Context *on_finish) {
    m_async_op_tracker.wait_for_ops(on_finish);
  }

  // 接管和释放应答继续驱动对应镜像的策略。
  void handle_peer_ack(const std::string &global_image_id, int r);
  // 对端删除应答只清理来源记录。
  void handle_peer_ack_remove(const std::string &global_image_id, int r);

  // 从已有映射恢复策略并安排重新通知。
  void handle_load(const std::map<std::string, cls::rbd::MirrorImageMap> &image_mapping);
  // 汇总同批写入和删除的编号并分发请求结果。
  void handle_update_request(const Updates &updates,
                             const std::set<std::string> &remove_global_image_ids, int r);

  // continue (retry or resume depending on state machine) processing
  // current action.
  // 根据各镜像当前动作决定重试、前进或结束。
  void continue_action(const std::set<std::string> &global_image_ids, int r);

  // schedule an image for update
  // 持映射锁合并同一镜像的重复调度。
  void schedule_action(const std::string &global_image_id);

  // 未持有定时器锁的调用方从这里进入调度。
  void schedule_update_task();
  // 定时回调复用已有锁，避免重复获取。
  void schedule_update_task(const ceph::mutex &timer_lock);
  // 按当前动作把待处理镜像拆成通知和存储两类工作。
  void process_updates();
  // 将分配变更和撤销交给同一个映射更新请求。
  void update_image_mapping(Updates&& map_updates,
                            std::set<std::string>&& map_removals);

  // 只在没有待办和在途工作时尝试调整分配。
  void rebalance();
  // 按最新空闲间隔安排下一次策略检查。
  void schedule_rebalance_task();

  // 分别向目标实例发出接管和释放通知。
  void notify_listener_acquire_release_images(const Updates &acquire, const Updates &release);
  // 通知当前实例指定远端的镜像已消失。
  void notify_listener_remove_images(const std::string &mirror_uuid,
                                     const Updates &remove);

  // 首个来源出现时才向策略申请分配。
  void update_images_added(const std::string &mirror_uuid,
                           const std::set<std::string> &global_image_ids);
  // 撤销来源并分别判断是否通知实例和解除分配。
  void update_images_removed(const std::string &mirror_uuid,
                             const std::set<std::string> &global_image_ids);

  // 根据策略配置和增删方向筛选可参与分配的实例。
  void filter_instance_ids(const std::vector<std::string> &instance_ids,
                           std::vector<std::string> *filtered_instance_ids,
                           bool removal) const;

};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_MAP_H
