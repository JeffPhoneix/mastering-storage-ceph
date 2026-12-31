// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_TRIM_REQUEST_H
#define CEPH_LIBRBD_OPERATION_TRIM_REQUEST_H

#include "librbd/AsyncRequest.h"

namespace librbd
{

class ImageCtx;
class ProgressContext;

namespace operation {

// // 为缩容或删除镜像清理旧范围内的数据对象，镜像头由外层请求处理。
template <typename ImageCtxT = ImageCtx>
class TrimRequest : public AsyncRequest<ImageCtxT>
{
public:
  // // 创建异步请求，调用方在持有所有权锁时调用 send 启动清理。
  static TrimRequest *create(ImageCtxT &image_ctx, Context *on_finish,
                             uint64_t original_size, uint64_t new_size,
                             ProgressContext &prog_ctx) {
    return new TrimRequest(image_ctx, on_finish, original_size, new_size,
                           prog_ctx);
  }

  // // 用原大小和目标大小的字节数划分整对象删除区和边界丢弃区。
  TrimRequest(ImageCtxT &image_ctx, Context *on_finish,
	      uint64_t original_size, uint64_t new_size,
	      ProgressContext &prog_ctx);

  // // 先验证数据池，再决定是否需要更新对象映射。
  void send() override;

protected:
  /**
   * Trim goes through the following state machine to remove whole objects,
   * clean partially trimmed objects, and update the object map:
   *
   * @verbatim
   *
   *     <start>  . . . . . . . . . . . . . . . . .
   *        |                                     .
   *        v (skip if not needed)                .
   * STATE_PRE_TRIM                               .
   *        |                                     .
   *        v (skip if not needed)                .
   * STATE_COPYUP_OBJECTS                         .
   *        |                                     .
   *        v (skip if not needed)                .
   * STATE_REMOVE_OBJECTS                         .
   *        |                                     .
   *        v (skip if not needed)                .
   * STATE_POST_TRIM                              .
   *        |                                     .
   *        v (skip if not needed)                .
   * STATE_CLEAN_BOUNDARY                         .
   *        |                                     .
   *        v                                     .
   * STATE_FINISHED < . . . . . . . . . . . . . . .
   *        |
   *        v
   *    <finish>
   *
   * The _COPYUP_OBJECTS state is skipped if there is no parent overlap
   * within the new image size and the image does not have any snapshots.
   * The _PRE_TRIM/_POST_TRIM states are skipped if the object map
   * isn't enabled. The _REMOVE_OBJECTS state is skipped if no whole objects
   * are removed.  The _CLEAN_BOUNDARY state is skipped if no boundary
   * objects are cleaned.  The state machine will immediately transition
   * to _FINISHED state if there are no bytes to trim.
   */

  // // 每个状态对应当前等待的批次，空区间可直接跨过多个步骤。
  enum State {
    // // 等待整对象范围的映射预更新。
    STATE_PRE_TRIM,
    // // 等待可能需要为快照保留父数据的整对象丢弃。
    STATE_COPYUP_OBJECTS,
    // // 等待其余整对象从数据池删除。
    STATE_REMOVE_OBJECTS,
    // // 等待仍处于待删除状态的映射项转为不存在。
    STATE_POST_TRIM,
    // // 等待保留条带周期内的尾部丢弃请求汇合。
    STATE_CLEAN_BOUNDARY,
    // // 已排入最终回调，不再启动新的清理步骤。
    STATE_FINISHED
  };

  // // 错误立即交还上层，成功时按当前阶段继续。
  bool should_complete(int r) override;

  // // 回调共用的阶段标记，跳过预更新时由实际发起的步骤覆盖。
  State m_state = STATE_PRE_TRIM;

private:
  // // 直接删除的起始对象号，会越过已走写时复制路径的对象。
  uint64_t m_delete_start;
  // // 固定的整对象起点，前后两次映射更新都从这里开始。
  uint64_t m_delete_start_min = 0;
  // // 按旧镜像大小换算的对象总数，也是删除区间的排他上界。
  uint64_t m_num_objects;
  // // 边界丢弃的结束字节偏移，最多到旧镜像末尾。
  uint64_t m_delete_off;
  // // 保留的字节数，也是边界丢弃的起始偏移。
  uint64_t m_new_size;
  // // 两批整对象任务共用调用方提供的进度接口。
  ProgressContext &m_prog_ctx;

  // // 对整对象范围预先标记待删除，避免过早宣告对象不存在。
  void send_pre_trim();
  // // 为有快照且与父镜像重叠的部分选择可触发复制的丢弃路径。
  void send_copyup_objects();
  // // 直接删除剩余对象，不再经过对象丢弃分派。
  void send_remove_objects();
  // // 两批都成功后再确认整对象范围的映射状态。
  void send_post_trim();

  // // 按条带布局拆分新末尾到下一个周期边界之间的丢弃请求。
  void send_clean_boundary();
  // // 将最终结果排到工作队列，避免在发送栈内同步结束。
  void send_finish(int r);
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::TrimRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_TRIM_REQUEST_H
