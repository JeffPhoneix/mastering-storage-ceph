// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_IMAGE_DEEP_COPY_REQUEST_H
#define CEPH_LIBRBD_DEEP_COPY_IMAGE_DEEP_COPY_REQUEST_H

#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include "common/bit_vector.hpp"
#include "common/ceph_mutex.h"
#include "common/RefCountedObj.h"
#include "librbd/Types.h"
#include "librbd/deep_copy/Types.h"
#include <functional>
#include <map>
#include <queue>
#include <set>
#include <vector>
#include <boost/optional.hpp>

class Context;

namespace librbd {

class ImageCtx;

namespace deep_copy {

class Handler;

// 在目标对象粒度并行复制多个版本，并按对象编号顺序发布进度。
template <typename ImageCtxT = ImageCtx>
class ImageCopyRequest : public RefCountedObject {
public:
  // 返回持初始引用的请求，外层若要保留取消入口需另持引用。
  static ImageCopyRequest* create(ImageCtxT *src_image_ctx,
                                  ImageCtxT *dst_image_ctx,
                                  librados::snap_t src_snap_id_start,
                                  librados::snap_t src_snap_id_end,
                                  librados::snap_t dst_snap_id_start,
                                  bool flatten,
                                  const ObjectNumber &object_number,
                                  const SnapSeqs &snap_seqs,
                                  Handler *handler,
                                  Context *on_finish) {
    return new ImageCopyRequest(src_image_ctx, dst_image_ctx, src_snap_id_start,
                                src_snap_id_end, dst_snap_id_start, flatten,
                                object_number, snap_seqs, handler, on_finish);
  }

  // 保存快照配对和断点副本，镜像上下文与通知处理器由调用方维持。
  ImageCopyRequest(ImageCtxT *src_image_ctx, ImageCtxT *dst_image_ctx,
                   librados::snap_t src_snap_id_start,
                   librados::snap_t src_snap_id_end,
                   librados::snap_t dst_snap_id_start,
                   bool flatten, const ObjectNumber &object_number,
                   const SnapSeqs &snap_seqs, Handler *handler,
                   Context *on_finish);

  // 建立版本映射并开始调度，映射为空时可直接回调失败。
  void send();
  // 请求停止派发，已经提交的对象仍需回调。
  void cancel();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * COMPUTE_DIFF
   *    |
   *    |      . . . . .
   *    |      .       .  (parallel execution of
   *    v      v       .   multiple objects at once)
   * COPY_OBJECT . . . .
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 源镜像提供历史大小、条带布局及差异状态。
  ImageCtxT *m_src_image_ctx;
  // 目标布局决定任务拆分粒度，目标快照决定写入历史。
  ImageCtxT *m_dst_image_ctx;
  // 源增量基线，零表示没有起始快照。
  librados::snap_t m_src_snap_id_start;
  // 最后需要复制的源版本，允许用 CEPH_NOSNAP 指向 HEAD。
  librados::snap_t m_src_snap_id_end;
  // 传给对象请求的目标基线编号，实际写上下文由快照映射确定。
  librados::snap_t m_dst_snap_id_start;
  // 展平时不能仅凭子镜像的空洞跳过父数据。
  bool m_flatten;
  // 最近连续完成的零基对象号，空值表示尚未完成首个对象。
  ObjectNumber m_object_number;
  // 调度前固定的源到目标快照编号配对。
  SnapSeqs m_snap_seqs;
  // 借用的读流量和有序进度接收者。
  Handler *m_handler;
  // 全部在途任务与进度回调退出后通知上层。
  Context *m_on_finish;

  // 目标镜像所属的 Ceph 上下文，供布局换算和日志使用。
  CephContext *m_cct;
  // 串行化取消、领取对象号、完成记账和进度发布权的交接。
  ceph::mutex m_lock;
  // 取消意图由下一次尝试派发时转成返回码。
  bool m_canceled = false;

  // 下一个可领取的目标对象号，可能领先于连续完成位置。
  uint64_t m_object_no = 0;
  // 按最大历史字节数折算的目标对象号上界，不包含该值。
  uint64_t m_end_object_no = 0;
  // 已领取但尚未回调的数量，包含异步跳过的空洞。
  uint64_t m_current_ops = 0;
  // 最小堆暂存乱序完成的编号，等待前面的缺口补齐。
  std::priority_queue<
    uint64_t, std::vector<uint64_t>, std::greater<uint64_t>> m_copied_objects;
  // 外部进度回调期间保持为真，防止并发通知和提前销毁。
  bool m_updating_progress = false;
  // 多个对象共用的源版本到目标快照序列映射。
  SnapMap m_snap_map;
  // 保留首个生效的错误，零表示仍可继续调度。
  int m_ret_val = 0;

  // 每个源对象占两位，向量为空表示不能依据快速差异跳过对象。
  BitVector<2> m_object_diff_state;

  // 收集覆盖一个目标对象的所有源对象号，允许两端布局不同。
  void map_src_objects(uint64_t dst_object, std::set<uint64_t> *src_objects);

  // 非展平复制先尝试读取源对象映射差异。
  void compute_diff();
  // 差异查询失败时退回逐对象检查。
  void handle_compute_diff(int r);

  // 确定断点和对象范围后填充首批并发任务。
  void send_object_copies();
  // 持请求锁领取至多一个对象并为其安排回调。
  void send_next_object_copy();
  // 回收并发名额，推进连续进度并尝试补发任务。
  void handle_object_copy(uint64_t object_no, int r);

  // 交付最终结果并归还请求自身的引用。
  void finish(int r);
};

} // namespace deep_copy
} // namespace librbd

extern template class librbd::deep_copy::ImageCopyRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_DEEP_COPY_IMAGE_DEEP_COPY_REQUEST_H
