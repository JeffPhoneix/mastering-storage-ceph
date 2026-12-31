// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_DELETE_TRASH_WATCHER_H
#define CEPH_RBD_MIRROR_IMAGE_DELETE_TRASH_WATCHER_H

#include "include/rados/librados.hpp"
#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "librbd/TrashWatcher.h"
#include <set>
#include <string>

struct Context;
namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct Threads;

namespace image_deleter {

struct TrashListener;

// 通过目录扫描和实时通知发现待删镜像，实际调度交给监听者。
template <typename ImageCtxT = librbd::ImageCtx>
class TrashWatcher : public librbd::TrashWatcher<ImageCtxT> {
public:
  // 由删除器创建并持有，关闭回调完成后才能释放。
  static TrashWatcher* create(librados::IoCtx &io_ctx,
                              Threads<ImageCtxT> *threads,
                              TrashListener& trash_listener) {
    return new TrashWatcher(io_ctx, threads, trash_listener);
  }

  // 绑定本地目录、共享线程资源和接收条目的监听者。
  TrashWatcher(librados::IoCtx &io_ctx, Threads<ImageCtxT> *threads,
               TrashListener& trash_listener);
  // 在途回调绑定当前实例，禁止复制观察者。
  TrashWatcher(const TrashWatcher&) = delete;
  // 禁止赋值覆盖已有的注册和定时状态。
  TrashWatcher& operator=(const TrashWatcher&) = delete;

  // 启动注册和首轮扫描，初始化完成不代表条目已删除。
  void init(Context *on_finish);
  // 停止安排刷新，等待已跟踪操作后注销观察。
  void shut_down(Context *on_finish);

protected:
  // 新增通知和扫描结果使用同一套来源过滤规则。
  void handle_image_added(const std::string &image_id,
                          const cls::rbd::TrashImageSpec& spec) override;

  // 忽略移除通知，已有任务执行时重新检查条目。
  void handle_image_removed(const std::string &image_id) override;

  // 重新注册后尝试安排补扫，以发现断开期间的条目。
  void handle_rewatch_complete(int r) override;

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
   * CREATE_TRASH
   *    |
   *    v
   * REGISTER_WATCHER
   *    |
   *    |/--------------------------------\
   *    |                                 |
   *    |/---------\                      |
   *    |          |                      |
   *    v          | (more images)        |
   * TRASH_LIST ---/                      |
   *    |                                 |
   *    |/----------------------------\   |
   *    |                             |   |
   *    v                             |   |
   * <idle> --\                       |   |
   *    |     |                       |   |
   *    |     |\---> IMAGE_ADDED -----/   |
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

  // 按值保存本地池上下文，用于创建和列举回收站目录。
  librados::IoCtx m_io_ctx;
  // 借用删除器线程资源，分别用于定时和异步派发。
  Threads<ImageCtxT> *m_threads;
  // 借用删除器提供的接收者，异步交付期间必须存活。
  TrashListener& m_trash_listener;

  // 有序分页的排他起点，空串表示从目录开头读取。
  std::string m_last_image_id;
  // 当前页的响应缓冲区，解码完成后下一页才能复用。
  bufferlist m_out_bl;

  // 串行保护初始化回调、刷新和关闭标志，定时事件另受定时器锁保护。
  mutable ceph::mutex m_lock;

  // 首轮扫描结束或遇到终止错误时取走，重试期间保留。
  Context *m_on_init_finish = nullptr;
  // 尚未触发的刷新事件，取消或触发后在定时器锁内置空。
  Context *m_timer_ctx = nullptr;

  // 跟踪目录操作和排队中的监听回调，供关闭流程等待。
  AsyncOpTracker m_async_op_tracker;
  // 覆盖创建、注册和全部分页，防止并发扫描共用游标和缓冲区。
  bool m_trash_list_in_progress = false;
  // 记录刷新期间又收到调度请求，本实现未在扫描结束时消费此标志。
  bool m_deferred_trash_list = false;
  // 关闭开始后禁止再通过定时器安排刷新。
  bool m_shutting_down = false;

  // 仅在基类处于未注册状态时发起注册。
  void register_watcher();
  // 成功开始扫描，失败按错误类别结束初始化或延迟重试。
  void handle_register_watcher(int r);

  // 注册观察前创建回收站对象，允许对象已经存在。
  void create_trash();
  // 区分对象已存在、不可继续和可重试的创建结果。
  void handle_create_trash(int r);

  // 在关闭等待结束后发起注销并传递最终回调。
  void unregister_watcher(Context* on_finish);
  // 注销错误仅记录，结束跟踪后完成关闭。
  void handle_unregister_watcher(int r, Context* on_finish);

  // 首请求重置游标并登记整轮扫描，续页沿用同一登记。
  void trash_list(bool initial_request);
  // 解码本页，交付匹配条目并决定续页或结束本轮。
  void handle_trash_list(int r);

  // 按秒安排一次刷新，避免同时挂入多个定时事件。
  void schedule_trash_list(double interval);
  // 在定时器回调内认领本轮刷新，转到工作队列执行。
  void process_trash_list();

  // 仅有镜像站点标识查询声明，当前扫描流程未调用。
  void get_mirror_uuid();
  // 对应的查询回调也未接入本实现。
  void handle_get_mirror_uuid(int r);

  // 在观察者锁内筛选镜像来源并排队交付本地标识和截止时间。
  void add_image(const std::string& image_id,
                 const cls::rbd::TrashImageSpec& spec);

};

} // namespace image_deleter
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_deleter::TrashWatcher<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_DELETE_TRASH_WATCHER_H
