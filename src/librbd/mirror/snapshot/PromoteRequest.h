// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_PROMOTE_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_PROMOTE_REQUEST_H

#include "include/buffer.h"
#include "include/rbd/librbd.hpp"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include "librbd/internal.h"

#include <string>
#include <set>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 在快照模式下把本地副本提升为主镜像，必要时先回滚。
template <typename ImageCtxT = librbd::ImageCtx>
class PromoteRequest {
public:
  // 外层已判断是否允许提升，此处接收镜像和完成通知。
  static PromoteRequest *create(ImageCtxT *image_ctx,
                                const std::string& global_image_id,
                                Context *on_finish) {
    return new PromoteRequest(image_ctx, global_image_id, on_finish);
  }

  // 保存跨阶段使用的全局标识，镜像上下文由调用者维持。
  PromoteRequest(ImageCtxT *image_ctx, const std::string& global_image_id,
                 Context *on_finish)
    : m_image_ctx(image_ctx), m_global_image_id(global_image_id),
      m_on_finish(on_finish) {
  }

  // 检查最近的镜像快照，决定是否需要先隔离旧来源。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |          (can promote)
   *    |\----------------------------------------\
   *    |                                         |
   *    |                                         |
   *    v (skip if not needed)                    |
   * CREATE_ORPHAN_SNAPSHOT                       |
   *    |                                         |
   *    |     /-- UNREGISTER_UPDATE_WATCHER <-\   |
   *    v     v                               |   |
   * LIST_WATCHERS ----> WAIT_UPDATE_NOTIFY --/   |
   *    |                                         |
   *    | (no watchers)                           |
   *    v                                         |
   * ACQUIRE_EXCLUSIVE_LOCK                       |
   *    |  (skip if not needed)                   |
   *    v                                         |
   * ROLLBACK                                     |
   *    |                                         |
   *    v                                         |
   * CREATE_PROMOTE_SNAPSHOT <--------------------/
   *    |
   *    v
   * DISABLE_NON_PRIMARY_FEATURE
   *    |
   *    v
   * RELEASE_EXCLUSIVE_LOCK (skip if not needed)
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用待提升镜像，访问快照表、独占锁和工作队列。
  ImageCtxT *m_image_ctx;
  // 新主快照名称使用的全局镜像标识。
  std::string m_global_image_id;
  // 完成提升或遇到错误时通知外层请求。
  Context *m_on_finish;

  // 回滚目标为本地快照编号，无快照哨兵表示跳过恢复。
  uint64_t m_rollback_snap_id = CEPH_NOSNAP;
  // 发起取锁前即置位，记录由本请求走取锁分支，并不证明仍持锁。
  bool m_lock_acquired = false;
  // 内部回滚不向外报告进度。
  NoOpProgressContext m_progress_ctx;

  // 将镜像更新事件转交给当前提升请求的内嵌观察者。
  class UpdateWatchCtx : public librbd::UpdateWatchCtx {
  public:
    // 保存回指以便通知到达时缩短等待。
    UpdateWatchCtx(PromoteRequest *promote_request)
      : promote_request(promote_request) {
    }

    // 通知只改变倒计时，观察者列表仍须重新查询。
    void handle_notify() {
      promote_request->handle_update_notify();
    }

  private:
    // 借用外层请求，注销完成后才进入下一轮检查。
    PromoteRequest *promote_request;

  // 内嵌实例随请求存活，每轮等待复用同一观察者。
  } m_update_watch_ctx = {this};

  // 本轮查到的其他镜像复制实例，重新查询前清空。
  std::list<obj_watch_t> m_watchers;
  // 注册成功后取得的句柄，注销时原样传回。
  uint64_t m_update_watcher_handle = 0;
  // 定时器锁保护的剩余秒级轮次，零表示下次调度可注销。
  uint64_t m_scheduler_ticks = 0;
  // 借用共享定时器安排下一次检查。
  SafeTimer *m_timer = nullptr;
  // 串行化更新通知和定时器对倒计时的修改。
  ceph::mutex *m_timer_lock = nullptr;

  // 保留的刷新声明，当前提升入口直接检查快照表。
  void refresh_image();
  // 对应的刷新回调未接入本文件实现的提升流程。
  void handle_refresh_image(int r);

  // 创建不再引用原主站的非主快照。
  void create_orphan_snapshot();
  // 孤立快照成功后检查是否仍有复制实例。
  void handle_create_orphan_snapshot(int r);

  // 列举除自身以外的镜像复制观察者。
  void list_watchers();
  // 依据列表选择等待更新或进入独占锁阶段。
  void handle_list_watchers(int r);

  // 注册临时观察者并启动本轮倒计时。
  void wait_update_notify();
  // 事件到达时把剩余轮次清零。
  void handle_update_notify();
  // 在定时器锁内安排下一秒检查或投递注销工作。
  void scheduler_unregister_update_watcher();

  // 在操作队列中按句柄异步注销。
  void unregister_update_watcher();
  // 注销成功才再次列举，避免重叠注册。
  void handle_unregister_update_watcher(int r);

  // 仅在启用独占锁且本地尚未持有时申请。
  void acquire_exclusive_lock();
  // 取锁成功后重新确认当前所有权。
  void handle_acquire_exclusive_lock(int r);

  // 根据预检得到的本地编号恢复镜像内容。
  void rollback();
  // 回滚失败时禁止继续创建主快照。
  void handle_rollback(int r);

  // 强制创建新的主端起点，允许对端为空。
  void create_promote_snapshot();
  // 新主快照建立后才能解除非主写入限制。
  void handle_create_promote_snapshot(int r);

  // 清除镜像头中的非主特性位。
  void disable_non_primary_feature();
  // 确认特性写入后进入放锁阶段。
  void handle_disable_non_primary_feature(int r);

  // 仅对本请求走过取锁分支的情形尝试释放。
  void release_exclusive_lock();
  // 释放失败也要向上层报告。
  void handle_release_exclusive_lock(int r);

  // 通知并自毁，不在此处统一撤销已完成的步骤。
  void finish(int r);

};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::PromoteRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_PROMOTE_REQUEST_H
