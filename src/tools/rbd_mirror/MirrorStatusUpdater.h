// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_MIRROR_STATUS_UPDATER_H
#define CEPH_RBD_MIRROR_MIRROR_STATUS_UPDATER_H

#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "cls/rbd/cls_rbd_types.h"
#include <list>
#include <map>
#include <set>
#include <string>

struct Context;
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct MirrorStatusWatcher;
template <typename> struct Threads;

// 按全局镜像编号合并站点状态，向指定命名空间批量发布。
template <typename ImageCtxT = librbd::ImageCtx>
class MirrorStatusUpdater {
public:

  // 调用者为本地和远端分别创建更新器并指定写入身份。
  static MirrorStatusUpdater* create(librados::IoCtx& io_ctx,
                                     Threads<ImageCtxT> *threads,
                                     const std::string& local_mirror_uuid) {
    return new MirrorStatusUpdater(io_ctx, threads, local_mirror_uuid);
  }

  // 保存目标连接和站点标识，借用共享线程执行刷新。
  MirrorStatusUpdater(librados::IoCtx& io_ctx, Threads<ImageCtxT> *threads,
                      const std::string& local_mirror_uuid);
  // 释放观察者前必须已退出初始化状态。
  ~MirrorStatusUpdater();

  // 启动定时刷新并等待状态观察注册完成。
  void init(Context* on_finish);
  // 停止新批次，等待观察注销和当前批次收尾。
  void shut_down(Context* on_finish);

  // 只查询内存中是否仍有该镜像的刷新记录。
  bool exists(const std::string& global_image_id);
  // 替换最新状态，要求立即更新时尽快安排一次批写。
  void set_mirror_image_status(
      const std::string& global_image_id,
      const cls::rbd::MirrorImageSiteStatus& mirror_image_site_status,
      bool immediate_update);
  // 从缓存移除并登记删除，完成回调不保证对象操作成功。
  void remove_mirror_image_status(const std::string& global_image_id,
                                  bool immediate_update, Context* on_finish);
  // 停止周期刷新，不额外请求删除对象上的状态。
  void remove_refresh_mirror_image_status(const std::string& global_image_id,
                                          Context* on_finish);

private:
  /**
   * @verbatim
   *
   * <uninitialized> <----------------------\
   *    | (init)                 ^ (error)  |
   *    v                        *          |
   * INIT_STATUS_WATCHER * * * * *          |
   *    |                                   |
   *    |                           SHUT_DOWN_STATUS_WATCHER
   *    |                                   ^
   *    |                                   |
   *    |           (shutdown)              |
   * <initialized> -------------------------/
   *
   * @endverbatim
   */
  // 批次结束时唤醒的删除重试和关闭回调。
  typedef std::list<Context*> Contexts;
  // 用全局编号去重，同一轮每个镜像只构造一次操作。
  typedef std::set<std::string> GlobalImageIds;
  // 每个镜像仅保留本更新器负责的最新站点状态。
  typedef std::map<std::string, cls::rbd::MirrorImageSiteStatus>
      GlobalImageStatus;

  // 指定状态对象所在的集群、池和命名空间。
  librados::IoCtx m_io_ctx;
  // 借用定时器和工作队列，生命周期由外层管理。
  Threads<ImageCtxT>* m_threads;
  // 写本地时为空，写远端时标示状态来自哪个本地镜像站点。
  std::string m_local_mirror_uuid;

  // 由共享定时器锁保护的下一次刷新事件。
  Context* m_timer_task = nullptr;

  // 保护状态缓存、两组镜像编号、批次标志和等待回调。
  ceph::mutex m_lock;

  // 初始化开始即允许排队，关闭时清零以拒绝新任务。
  bool m_initialized = false;

  // 维护状态来源的在线身份，初始化失败时复位。
  MirrorStatusWatcher<ImageCtxT>* m_mirror_status_watcher = nullptr;

  // 下次取批时要处理的编号，包含待删除项。
  GlobalImageIds m_update_global_image_ids;
  // 最新值供周期刷新，取批时缺少对应值意味着删除。
  GlobalImageStatus m_global_image_status;

  // 从任务排队到批次结束一直为真。
  bool m_update_in_progress = false;
  // 工作线程已取走本批数据，新请求不能再并入该批。
  bool m_update_in_flight = false;
  // 取批后收到新的调度请求，当前批次结束时需再排一次。
  bool m_update_requested = false;
  // 本批完成后在锁外依次调用的等待者。
  Contexts m_update_on_finish_ctxs;
  // 本批已取走的编号，删除前据此判断是否需要等待。
  GlobalImageIds m_updating_global_image_ids;

  // 返回假表示已接管回调并安排重试，真表示调用者可通知完成。
  bool try_remove_mirror_image_status(const std::string& global_image_id,
                                      bool queue_update, bool immediate_update,
                                      Context* on_finish);

  // 创建观察者并开始清理旧状态。
  void init_mirror_status_watcher(Context* on_finish);
  // 注册失败先撤销定时刷新，再返回原错误。
  void handle_init_mirror_status_watcher(int r, Context* on_finish);

  // 正常关闭时注销观察，初始化回滚时可跳过。
  void shut_down_mirror_status_watcher(Context* on_finish);
  // 注销失败仍须检查是否有未完成的批次。
  void handle_shut_down_mirror_status_watcher(int r, Context* on_finish);
  // 将关闭完成通知排到当前批次之后。
  void finalize_shutdown(int r, Context* on_finish);

  // 在定时器锁内登记唯一的周期事件。
  void schedule_timer_task();
  // 重新排期并把所有缓存项合入待更新集合。
  void handle_timer_task(int r);

  // 接管调用者的互斥锁，合并重复请求或启动新任务。
  void queue_update_task(std::unique_lock<ceph::mutex> locker);
  // 取出一致的状态副本并拆分成多个对象写请求。
  void update_task(int r);
  // 汇合各次写入，按需安排下一批并释放等待者。
  void handle_update_task(int r);

};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::MirrorStatusUpdater<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_MIRROR_STATUS_UPDATER_H
