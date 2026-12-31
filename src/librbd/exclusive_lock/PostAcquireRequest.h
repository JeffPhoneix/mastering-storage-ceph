// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_POST_ACQUIRE_REQUEST_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_POST_ACQUIRE_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "librbd/ImageCtx.h"
#include "msg/msg_types.h"
#include <string>

class Context;

namespace librbd {

namespace exclusive_lock {

// 底层锁已取得后恢复当前镜像的对象映射、日志和插件状态。
template <typename ImageCtxT = ImageCtx>
class PostAcquireRequest {
public:
  // 分开接收进入持锁准备阶段的通知和全部初始化结束的通知。
  static PostAcquireRequest* create(ImageCtxT &image_ctx, Context *on_acquire,
                                    Context *on_finish);

  // 提前失败时补完镜像准备动作并回收未触发的中间回调。
  ~PostAcquireRequest();
  // 从检查镜像元数据是否过期开始接管。
  void send();

private:

  /**
   * @verbatim
   *
   *    <start>
   *      |
   *      |
   *      v
   * REFRESH (skip if not
   *      |   needed)
   *      v
   * OPEN_OBJECT_MAP (skip if
   *      |           disabled)
   *      v
   * OPEN_JOURNAL (skip if
   *      |   *     disabled)
   *      |   *
   *      |   * * * * * * * *
   *      v                 *
   *  ALLOCATE_JOURNAL_TAG  *
   *      |            *    *
   *      |            *    *
   *      v            *    *
   *  PROCESS_PLUGIN_ACQUIRE*
   *      |            *    *
   *      |            *    *
   *      |         v  v    v
   *      |         PROCESS_PLUGIN_RELEASE
   *      |               |
   *      |               v
   *      |         CLOSE_JOURNAL
   *      |               |
   *      |               v
   *      |         CLOSE_OBJECT_MAP
   *      |               |
   *      v               |
   *  <finish> <----------/
   *
   * @endverbatim
   */

  // 保存中间回调，将最终结果交给镜像工作队列传递。
  PostAcquireRequest(ImageCtxT &image_ctx, Context *on_acquire,
                     Context *on_finish);

  // 借用镜像，在其元数据锁保护下安装或撤销资源。
  ImageCtxT &m_image_ctx;
  // 通知独占锁进入取得后的准备状态，调用后置空。
  Context *m_on_acquire;
  // 全部步骤成功或回滚完毕后只完成一次。
  Context *m_on_finish;

  // 暂存当前可写版本的映射，成功后由镜像持有该引用。
  decltype(m_image_ctx.object_map) m_object_map;
  // 日志回放前发布到镜像，若后续失败则关闭并撤回。
  decltype(m_image_ctx.journal) m_journal;

  // 标记是否已结束镜像准备动作，防止析构时重复通知。
  bool m_prepare_lock_completed = false;
  // 零表示尚无错误，清理错误不覆盖最初的失败原因。
  int m_error_result;

  // 需要时绕过正在等待锁动作的状态队列直接刷新镜像。
  void send_refresh();
  // 识别动态禁用独占锁的重试信号，其余失败走回滚。
  void handle_refresh(int r);

  // 先通知已持锁，再按镜像特性和日志策略决定是否打开日志。
  void send_open_journal();
  // 打开成功后申请日志标签，失败则从关闭日志开始回退。
  void handle_open_journal(int r);

  // 交给当前日志策略决定本次持锁所需的标签。
  void send_allocate_journal_tag();
  // 标签就绪后才能通知插件，否则关闭已打开的日志。
  void handle_allocate_journal_tag(int r);

  // 仅在启用对象映射时为当前可写版本打开映射。
  void send_open_object_map();
  // 区分映射过大时的降级和必须终止接管的错误。
  void handle_open_object_map(int r);

  // 失败清理时优先关闭日志，保留其可能依赖的对象映射。
  void send_close_journal();
  // 收到日志关闭结果后继续清理映射。
  void handle_close_journal(int r);

  // 回滚时关闭已打开的映射，无映射则直接撤销发布。
  void send_close_object_map();
  // 映射关闭完成后撤回镜像指针并报告原始错误。
  void handle_close_object_map(int r);

  // 请求各插件建立本轮持锁状态。
  void send_process_plugin_acquire_lock();
  // 插件全部就绪才报告成功，失败时启动配对清理。
  void handle_process_plugin_acquire_lock(int r);

  // 让插件撤销可能已完成的部分初始化。
  void send_process_plugin_release_lock();
  // 插件回退结束后继续清理日志与映射。
  void handle_process_plugin_release_lock(int r);

  // 一并发布映射和日志，再放行排队的镜像动作。
  void apply();
  // 失败时清空镜像上的两个入口并归还临时引用。
  void revert();

  // 将最终结果异步交回独占锁并回收请求。
  void finish();

  // 保留最先发生的错误，避免回滚结果掩盖接管失败原因。
  void save_result(int result) {
    // 只有结果仍为零时才接收第一个负值。
    if (m_error_result == 0 && result < 0) {
      m_error_result = result;
    }
  }
};

} // namespace exclusive_lock
} // namespace librbd

extern template class librbd::exclusive_lock::PostAcquireRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_POST_ACQUIRE_REQUEST_H
