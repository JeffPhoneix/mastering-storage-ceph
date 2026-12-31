// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_RESIZE_REQUEST_H
#define CEPH_LIBRBD_OPERATION_RESIZE_REQUEST_H

#include "librbd/operation/Request.h"
#include "include/xlist.h"

namespace librbd
{

class ImageCtx;
class ProgressContext;

namespace operation {

// 在同一镜像上串行调整容量，协调写入、对象映射和父镜像重叠区。
template <typename ImageCtxT = ImageCtx>
class ResizeRequest : public Request<ImageCtxT> {
public:
  // 允许回滚等外层操作复用调容流程并关闭嵌套日志。
  static ResizeRequest *create(ImageCtxT &image_ctx, Context *on_finish,
                               uint64_t new_size, bool allow_shrink,
                               ProgressContext &prog_ctx, uint64_t journal_op_tid,
                               bool disable_journal) {
    return new ResizeRequest(image_ctx, on_finish, new_size, allow_shrink, prog_ctx,
                             journal_op_tid, disable_journal);
  }

  // 目标为镜像原始字节数，进度接收者需覆盖裁剪过程。
  ResizeRequest(ImageCtxT &image_ctx, Context *on_finish, uint64_t new_size,
                bool allow_shrink, ProgressContext &prog_ctx, uint64_t journal_op_tid,
                bool disable_journal);
  // 析构时退出调容队列并唤醒下一项。
  ~ResizeRequest() override;

  // 仅在允许公开缩容边界后才改变当前镜像的大小查询。
  inline bool shrinking() const {
    return (m_shrink_size_visible && m_new_size < m_original_size);
  }

  // 供镜像上下文读取队首请求的目标字节数。
  inline uint64_t get_image_size() const {
    return m_new_size;
  }

  // 新请求先排队，被唤醒的队首才采样当前容量。
  void send() override;

protected:
  // 在排队结束后检查取消状态并开始阻写。
  void send_op() override;
  // 通用完成入口只接收终态结果，阶段转换由专用回调驱动。
  bool should_complete(int r) override {
    return true;
  }
  // 调容会改变可访问范围，需在阻写后自行协调日志。
  bool can_affect_io() const override {
    return true;
  }
  // 重放按目标容量恢复，无需记录排队时的大小。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::ResizeEvent(op_tid, m_new_size);
  }

private:
  /**
   * Resize goes through the following state machine to resize the image
   * and update the object map:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * STATE_PRE_BLOCK_WRITES
   *    |
   *    v
   * STATE_APPEND_OP_EVENT (skip if journaling
   *    |                   disabled)
   *    |
   *    | (grow)
   *    |\--------> STATE_GROW_OBJECT_MAP (skip if object map
   *    |                 |                disabled)
   *    |                 v
   *    |           STATE_UPDATE_HEADER ----------------------------\
   *    |                                 (unblock writes)          |
   *    |                                                           |
   *    | (unblock writes)                                          |
   *    |                                                           |
   *    | (shrink)                                                  |
   *    |\--------> STATE_FLUSH_CACHE                               |
   *    |                 |                                         |
   *    |                 v                                         |
   *    |           STATE_INVALIDATE_CACHE                          |
   *    |                 |                                         |
   *    |                 v                                         |
   *    |           STATE_TRIM_IMAGE                                |
   *    |                 |                                         |
   *    |                 v                                         |
   *    |           STATE_POST_BLOCK_WRITES                         |
   *    |                 |                                         |
   *    |                 v                                         |
   *    |           STATE_UPDATE_HEADER                             |
   *    |                 |                                         |
   *    |                 v                                         |
   *    |           STATE_SHRINK_OBJECT_MAP (skip if object map     |
   *    |                 |                  disabled)              |
   *    |                 | (unblock writes)                        |
   *    | (no change)     v                                         |
   *    \------------> <finish> <-----------------------------------/
   *
   * @endverbatim
   *
   * The _OBJECT_MAP states are skipped if the object map isn't enabled.
   * The state machine will immediately transition to _FINISHED if there
   * are no objects to trim.
   */

  // 成为队首时读取的原始容量，单位为字节。
  uint64_t m_original_size;
  // 含内部区域的目标字节数，供头部和对象映射共同使用。
  uint64_t m_new_size;
  // 为假时拒绝相对实际起始容量的缩小操作。
  bool m_allow_shrink = true;
  // 借用上层进度对象向外报告尾部裁剪进度。
  ProgressContext &m_prog_ctx;
  // 预计算的父镜像可继承字节数，扩容不会增加它。
  uint64_t m_new_parent_overlap;
  // 在镜像锁下开启队首缩容边界的提前可见性。
  bool m_shrink_size_visible = false;
  // 外层已管理日志时跳过本次调容的独立事件。
  bool m_disable_journal = false;

  // 嵌入镜像调容队列的节点，生命周期随请求结束。
  typename xlist<ResizeRequest<ImageCtxT>*>::item m_xlist_item;

  // 在判断容量变化前阻止新写并等待已有写入。
  void send_pre_block_writes();
  // 失败时归还本次阻写计数，成功才检查缩容许可。
  Context *handle_pre_block_writes(int *result);

  // 校验方向后选择是否等待日志或重放。
  Context *send_append_op_event();
  // 日志阶段通过后按容量变化方向分流。
  Context *handle_append_op_event(int *result);

  // 缩容公开新边界后先刷新缓存中的旧写入。
  void send_flush_cache();
  // 缓存刷新失败时不能继续删对象。
  Context *handle_flush_cache(int *result);

  // 让缓存丢弃即将被裁剪的对象内容。
  void send_invalidate_cache();
  // 区分仍有缓存占用和真正阻止裁剪的错误。
  Context *handle_invalidate_cache(int *result);

  // 按新旧字节边界清除尾部数据。
  void send_trim_image();
  // 裁剪成功才为更新头部重新阻写。
  Context *handle_trim_image(int *result);

  // 等长直接完成，缩容转入清理，扩容先扩大映射。
  Context *send_grow_object_map();
  // 映射扩大成功后才能向头部写入更大的容量。
  Context *handle_grow_object_map(int *result);

  // 头部已更新后才允许丢弃多余的对象映射项。
  Context *send_shrink_object_map();
  // 缩表成功后发布内存大小并恢复写入。
  Context *handle_shrink_object_map(int *result);

  // 收拢裁剪期间允许的写入，准备切换头部。
  void send_post_block_writes();
  // 第二次阻写失败时停止头部切换。
  Context *handle_post_block_writes(int *result);

  // 按镜像格式提交目标大小，完成结果由异步回调接收。
  void send_update_header();
  // 头部写入成功后决定是否还需缩小对象映射。
  Context *handle_update_header(int *result);

  // 在队首采样时确定新容量可保留的父镜像范围。
  void compute_parent_overlap();
  // 在同一写锁内发布大小与重叠区，再解除阻写。
  void update_size_and_overlap();

};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::ResizeRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_RESIZE_REQUEST_H
