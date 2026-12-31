// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_POOL_WATCHER_H
#define CEPH_RBD_MIRROR_POOL_WATCHER_H

#include <map>
#include <memory>
#include <set>
#include <string>

#include "common/AsyncOpTracker.h"
#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "include/rados/librados.hpp"
#include "tools/rbd_mirror/Types.h"
#include <boost/functional/hash.hpp>
#include <boost/optional.hpp>
#include "include/ceph_assert.h"
#include "tools/rbd_mirror/pool_watcher/Types.h"

namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct Threads;

/**
 * Keeps track of images that have mirroring enabled within all
 * pools.
 */
// 跟踪一个池命名空间的镜像目录，向领导实例交付两次视图间的差异。
template <typename ImageCtxT = librbd::ImageCtx>
class PoolWatcher {
public:
  // 由命名空间持有新建的观察器，调用方须保持监听器有效。
  static PoolWatcher* create(Threads<ImageCtxT> *threads,
                             librados::IoCtx &io_ctx,
                             const std::string& mirror_uuid,
                             pool_watcher::Listener &listener) {
    return new PoolWatcher(threads, io_ctx, mirror_uuid, listener);
  }

  // 绑定一侧的目录上下文及其镜像 UUID。
  PoolWatcher(Threads<ImageCtxT> *threads,
              librados::IoCtx &io_ctx,
              const std::string& mirror_uuid,
              pool_watcher::Listener &listener);
  // 待关闭回调确认异步操作排空后才能析构。
  ~PoolWatcher();
  // 订阅回调指回原对象，禁止复制。
  PoolWatcher(const PoolWatcher&) = delete;
  // 禁止覆盖仍被定时器引用的观察器。
  PoolWatcher& operator=(const PoolWatcher&) = delete;

  // 向池线程报告注册、重连或扫描发现的客户端封禁。
  bool is_blocklisted() const;

  // 先订阅再扫描，允许调用方省略首次结果回调。
  void init(Context *on_finish = nullptr);
  // 取消定时任务并等待注销、扫描和通知全部结束。
  void shut_down(Context *on_finish);

  // 返回最近一次计算差异时采纳的镜像数。
  inline uint64_t get_image_count() const {
    // 与通知任务替换整张目录视图互斥。
    std::lock_guard locker{m_lock};
    return m_image_ids.size();
  }

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   *  INIT
   *    |
   *    v
   * REGISTER_WATCHER
   *    |
   *    |/--------------------------------\
   *    |                                 |
   *    v                                 |
   * REFRESH_IMAGES                       |
   *    |                                 |
   *    |/----------------------------\   |
   *    |                             |   |
   *    v                             |   |
   * NOTIFY_LISTENER                  |   |
   *    |                             |   |
   *    v                             |   |
   *  IDLE ---\                       |   |
   *    |     |                       |   |
   *    |     |\---> IMAGE_UPDATED    |   |
   *    |     |         |             |   |
   *    |     |         v             |   |
   *    |     |      GET_IMAGE_NAME --/   |
   *    |     |                           |
   *    |     \----> WATCH_ERROR ---------/
   *    v
   * SHUT_DOWN
   *    |
   *    v
   * UNREGISTER_WATCHER
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 把底层目录订阅事件转给本观察器。
  class MirroringWatcher;

  // 借用池共享的定时器和工作队列。
  Threads<ImageCtxT> *m_threads;
  // 指定本次扫描和订阅使用的池及命名空间。
  librados::IoCtx m_io_ctx;
  // 随差异交给监听器，供其辨别来源。
  std::string m_mirror_uuid;
  // 由命名空间持有，通知时在目录锁外调用。
  pool_watcher::Listener &m_listener;

  // 当前全量请求独占的分页结果，完成后才移入候选集合。
  ImageIds m_refresh_image_ids;
  // 保留的输出缓冲区，当前分页读取使用请求自身的缓冲区。
  bufferlist m_out_bl;

  // 串行修改目录视图、待合并事件和调度标志。
  mutable ceph::mutex m_lock;

  // 首次结果只取走一次，普通重试期间继续保留。
  Context *m_on_init_finish = nullptr;

  // 上次生成差异时的基准，按全局镜像 ID 排序。
  ImageIds m_image_ids;

  // 通知执行期间再收到更新时据此补排下一轮。
  bool m_pending_updates = false;
  // 从通知入队到监听器返回期间阻止重复派发。
  bool m_notify_listener_in_progress = false;
  // 全量扫描或上轮合并留下的候选目录。
  ImageIds m_pending_image_ids;
  // 待覆盖进候选目录的启用事件。
  ImageIds m_pending_added_image_ids;
  // 待移除的全局 ID，重新启用或重新扫描时清除。
  ImageIds m_pending_removed_image_ids;

  // 本对象拥有的底层订阅适配器。
  MirroringWatcher *m_mirroring_watcher;

  // 非空表示已有刷新定时事件，由共享定时器锁保护。
  Context *m_timer_ctx = nullptr;

  // 统计会继续访问本对象的异步任务，关闭时等到归零。
  AsyncOpTracker m_async_op_tracker;
  // 一旦发现封禁便留给池线程处理。
  bool m_blocklisted = false;
  // 关闭开始后禁止新排刷新定时器和监听通知。
  bool m_shutting_down = false;
  // 初始及重新扫描前目录不可信，暂缓发布差异。
  bool m_image_ids_invalid = true;
  // 从占用刷新机会到注册失败或扫描返回期间为真。
  bool m_refresh_in_progress = false;
  // 扫描期间再次失效时合并为一次后续重扫。
  bool m_deferred_refresh = false;

  // 仅在底层未注册时发起新订阅。
  void register_watcher();
  // 根据注册结果转入扫描、延时重试或回报封禁。
  void handle_register_watcher(int r);
  // 将异步注销纳入关闭等待范围。
  void unregister_watcher();

  // 请求分页列出镜像，保留扫描期间到达的增量。
  void refresh_images();
  // 决定接纳结果、丢弃过期结果或安排重试。
  void handle_refresh_images(int r);

  // 按秒延时刷新，同一时间最多保留一个定时事件。
  void schedule_refresh_images(double interval);
  // 定时器触发后将注册检查转交工作队列。
  void process_refresh_images();

  // 重连后补扫订阅中断期间的目录变化。
  void handle_rewatch_complete(int r);
  // 同一全局 ID 只保留最后一次启用或移除意图。
  void handle_image_updated(const std::string &image_id,
                            const std::string &global_image_id,
                            bool enabled);

  // 持锁标记有更新，在目录有效且通知空闲时排队。
  void schedule_listener();
  // 合并目录事件并在锁外交付增删集合。
  void notify_listener();

};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::PoolWatcher<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_POOL_WATCHER_H
