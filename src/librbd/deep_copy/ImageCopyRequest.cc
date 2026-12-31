// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ImageCopyRequest.h"
#include "ObjectCopyRequest.h"
#include "common/errno.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/deep_copy/Handler.h"
#include "librbd/deep_copy/Utils.h"
#include "librbd/object_map/DiffRequest.h"
#include "osdc/Striper.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::deep_copy::ImageCopyRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace deep_copy {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::unique_lock_name;

// 固定本次复制的版本范围和恢复位置，为各对象共享一把请求锁。
template <typename I>
ImageCopyRequest<I>::ImageCopyRequest(I *src_image_ctx, I *dst_image_ctx,
                                      librados::snap_t src_snap_id_start,
                                      librados::snap_t src_snap_id_end,
                                      librados::snap_t dst_snap_id_start,
                                      bool flatten,
                                      const ObjectNumber &object_number,
                                      const SnapSeqs &snap_seqs,
                                      Handler *handler,
                                      Context *on_finish)
  : RefCountedObject(dst_image_ctx->cct), m_src_image_ctx(src_image_ctx),
    m_dst_image_ctx(dst_image_ctx), m_src_snap_id_start(src_snap_id_start),
    m_src_snap_id_end(src_snap_id_end), m_dst_snap_id_start(dst_snap_id_start),
    m_flatten(flatten), m_object_number(object_number), m_snap_seqs(snap_seqs),
    m_handler(handler), m_on_finish(on_finish), m_cct(dst_image_ctx->cct),
    m_lock(ceph::make_mutex(unique_lock_name("ImageCopyRequest::m_lock", this))) {

    ldout(m_cct, 20) << "src_image_id=" << m_src_image_ctx->id
		     << ", dst_image_id=" << m_dst_image_ctx->id
	             << ", src_snap_id_start=" << m_src_snap_id_start
                     << ", src_snap_id_end=" << m_src_snap_id_end
		     << ", dst_snap_id_start=" << m_dst_snap_id_start
		     << dendl;
}

// 先把版本配对扩展为写入所需的完整快照序列。
template <typename I>
void ImageCopyRequest<I>::send() {
  // 共享锁使目标快照列表在遍历期间不被镜像刷新替换。
  m_dst_image_ctx->image_lock.lock_shared();
  // 同时纳入目标端已有但不在配对表中的历史快照。
  util::compute_snap_map(m_dst_image_ctx->cct, m_src_snap_id_start,
                         m_src_snap_id_end, m_dst_image_ctx->snaps, m_snap_seqs,
                         &m_snap_map);
  // 映射已独立保存，后续回调无需持有目标镜像锁。
  m_dst_image_ctx->image_lock.unlock_shared();

  // 区间内没有可定位的目标版本，无法为对象构造写上下文。
  if (m_snap_map.empty()) {
    lderr(m_cct) << "failed to map snapshots within boundary" << dendl;
    // 将无效边界直接交还调用方，不启动对象任务。
    finish(-EINVAL);
    return;
  }

  // 尝试在派发前缩小需要实际读取的范围。
  compute_diff();
}

// 记录停止意图，交给调度路径统一收尾。
template <typename I>
void ImageCopyRequest<I>::cancel() {
  // 与对象领取共用互斥锁，使取消后新一轮派发能看到标志。
  std::lock_guard locker{m_lock};

  ldout(m_cct, 20) << dendl;
  // 已在途的请求仍持有完成回调，不能在这里结束复制。
  m_canceled = true;
}

// 经镜像字节区间中转，找出一个目标对象依赖的源对象集合。
template <typename I>
void ImageCopyRequest<I>::map_src_objects(uint64_t dst_object,
                                          std::set<uint64_t> *src_objects) {
  std::vector<std::pair<uint64_t, uint64_t>> image_extents;
  // 按目标条带布局逆推出整个对象在镜像中的各段偏移与长度。
  Striper::extent_to_file(m_cct, &m_dst_image_ctx->layout, dst_object, 0,
                          m_dst_image_ctx->layout.object_size, image_extents);

  // 同一目标对象的条带在镜像地址空间中可能不连续。
  for (auto &e : image_extents) {
    std::map<object_t, std::vector<ObjectExtent>> src_object_extents;
    // 用源布局重新拆分当前字节段，不能直接沿用目标对象号。
    Striper::file_to_extents(m_cct, m_src_image_ctx->format_string,
                             &m_src_image_ctx->layout, e.first, e.second, 0,
                             src_object_extents);
    // 遍历按源对象名分组的区间，收齐每段实际引用的编号。
    for (auto &p : src_object_extents) {
      for (auto &s : p.second) {
        // 多条带可能落在同一源对象上，集合只保留一次。
        src_objects->insert(s.objectno);
      }
    }
  }

  // 合法布局下完整目标对象至少对应一个源对象。
  ceph_assert(!src_objects->empty());

  ldout(m_cct, 20) << dst_object << " -> " << *src_objects << dendl;
}

// 判断能否用源对象映射代替部分逐对象查询。
template <typename I>
void ImageCopyRequest<I>::compute_diff() {
  // 展平还要读取继承数据，子镜像的空洞不能证明目标也应为空。
  if (m_flatten) {
    // 跳过差异优化，直接调度整个目标范围。
    send_object_copies();
    return;
  }

  ldout(m_cct, 10) << dendl;

  // 查询完成后由回调统一决定是否保留差异结果。
  auto ctx = create_context_callback<
    ImageCopyRequest<I>, &ImageCopyRequest<I>::handle_compute_diff>(this);
  // 从对象零开始请求整个源范围的两位差异状态。
  auto req = object_map::DiffRequest<I>::create(m_src_image_ctx,
                                                m_src_snap_id_start,
                                                m_src_snap_id_end, 0, UINT64_MAX,
                                                &m_object_diff_state, ctx);
  // 交给源对象映射请求异步收集版本变化。
  req->send();
}

// 将快速差异失败降级为完整检查，避免使用部分结果。
template <typename I>
void ImageCopyRequest<I>::handle_compute_diff(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 查询失败只影响优化，不能据残留位图判定空洞。
  if (r < 0) {
    ldout(m_cct, 10) << "fast-diff optimization disabled" << dendl;
    // 清空向量，让派发路径对所有对象创建复制请求。
    m_object_diff_state.resize(0);
  }

  // 无论是否取得位图，都按相同的目标布局计算任务数。
  send_object_copies();
}

// 从连续完成位置之后开始，按历史最大容量初始化并发调度。
template <typename I>
void ImageCopyRequest<I>::send_object_copies() {
  m_object_no = 0;
  // 可选值存在即表示该编号已完成，包括对象零。
  if (m_object_number) {
    m_object_no = *m_object_number + 1;
  }

  uint64_t size;
  {
    // 在同一共享锁下读取 HEAD 和各快照大小，避免列表与大小信息错位。
    std::shared_lock image_locker{m_src_image_ctx->image_lock};
    // 以当前可写版本的字节数为初值。
    size =  m_src_image_ctx->get_image_size(CEPH_NOSNAP);
    // 缩容前的快照可能更大，仍须覆盖那些尾部对象。
    for (auto snap_id : m_src_image_ctx->snaps) {
      size = std::max(size, m_src_image_ctx->get_image_size(snap_id));
    }
  }
  // 用目标条带布局把最大字节数转换为排他对象号上界。
  m_end_object_no = Striper::get_num_objects(m_dst_image_ctx->layout, size);

  ldout(m_cct, 20) << "start_object=" << m_object_no << ", "
                   << "end_object=" << m_end_object_no << dendl;

  bool complete;
  {
    // 首批领取和并发回调共用请求锁，避免重复分配编号。
    std::lock_guard locker{m_lock};
    // 使用源镜像配置限制初始并发数。
    auto max_ops = m_src_image_ctx->config.template get_val<uint64_t>(
      "rbd_concurrent_management_ops");

    // attempt to schedule at least 'max_ops' initial requests where
    // some objects might be skipped if fast-diff notes no change
    // 每轮尝试填入一个名额，跳过的对象也会异步归还名额。
    for (uint64_t i = 0; i < max_ops; i++) {
      send_next_object_copy();
    }

    // 没有在途回调且无人发布进度时，本路径负责结束。
    complete = (m_current_ops == 0) && !m_updating_progress;
  }

  // 空范围或已停止派发时可能没有回调来触发收尾。
  if (complete) {
    // 在请求锁外通知上层，允许其释放引用。
    finish(m_ret_val);
  }
}

// 在锁内领取一个目标对象，合并所有相关源对象的差异状态。
template <typename I>
void ImageCopyRequest<I>::send_next_object_copy() {
  // 领取编号和增加在途数必须与完成路径互斥。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 取消只在尚无错误时生效，保留先前失败原因。
  if (m_canceled && m_ret_val == 0) {
    ldout(m_cct, 10) << "image copy canceled" << dendl;
    m_ret_val = -ECANCELED;
  }

  // 出错后停止补发，到达上界后只等待已有任务返回。
  if (m_ret_val < 0 || m_object_no >= m_end_object_no) {
    return;
  }

  // 先推进领取游标，再把本次编号按值绑定到回调。
  uint64_t ono = m_object_no++;
  Context *ctx = new LambdaContext(
    [this, ono](int r) {
      // 实际复制与跳过共用同一套完成记账。
      handle_object_copy(ono, r);
    });

  ldout(m_cct, 20) << "object_num=" << ono << dendl;
  // 在任何异步出口之前占用一个并发名额。
  ++m_current_ops;

  // 以空洞为合并初值，只有存在有效位图时才允许据此跳过。
  uint8_t object_diff_state = object_map::DIFF_STATE_HOLE;
  // 空向量表示没有可用提示，仍需执行对象复制。
  if (m_object_diff_state.size() > 0) {
    std::set<uint64_t> src_objects;
    // 找到所有贡献条带的源对象，任一变化都可能影响目标。
    map_src_objects(ono, &src_objects);

    // 将多个源对象的状态归并为一个目标对象的处理策略。
    for (auto src_ono : src_objects) {
      // 位图覆盖不到的对象按数据已变化处理，防止误跳过。
      if (src_ono >= m_object_diff_state.size()) {
        object_diff_state = object_map::DIFF_STATE_DATA_UPDATED;
      } else {
        // 读取该源对象的两位状态。
        auto state = m_object_diff_state[src_ono];
        // 优先级从高到低为数据更新、空洞更新、干净数据和未变空洞。
        if ((state == object_map::DIFF_STATE_HOLE_UPDATED &&
             object_diff_state != object_map::DIFF_STATE_DATA_UPDATED) ||
            (state == object_map::DIFF_STATE_DATA &&
             object_diff_state == object_map::DIFF_STATE_HOLE) ||
            (state == object_map::DIFF_STATE_DATA_UPDATED)) {
          object_diff_state = state;
        }
      }
    }

    // 只有全部来源均为未变空洞才无需提交对象请求。
    if (object_diff_state == object_map::DIFF_STATE_HOLE) {
      ldout(m_cct, 20) << "skipping non-existent object " << ono << dendl;
      // 转到工作队列完成，避免在持锁派发时同步重入完成路径。
      create_async_context_callback(*m_src_image_ctx, ctx)->complete(0);
      return;
    }
  }

  uint32_t flags = 0;
  // 将读取父镜像数据的要求传给单对象请求。
  if (m_flatten) {
    flags |= OBJECT_COPY_REQUEST_FLAG_FLATTEN;
  }
  // 干净数据仍需维护目标对象映射，不能按空洞跳过。
  if (object_diff_state == object_map::DIFF_STATE_DATA) {
    // no source objects have been updated and at least one has clean data
    flags |= OBJECT_COPY_REQUEST_FLAG_EXISTS_CLEAN;
  }

  // 传递两端基线、版本历史和目标编号，让子请求自行拆分读写。
  auto req = ObjectCopyRequest<I>::create(
    m_src_image_ctx, m_dst_image_ctx, m_src_snap_id_start, m_dst_snap_id_start,
    m_snap_map, ono, flags, m_handler, ctx);
  // 后续由绑定了对象号的回调归还名额。
  req->send();
}

// 汇合乱序结果，按连续前缀通知上层并维持并发窗口。
template <typename I>
void ImageCopyRequest<I>::handle_object_copy(uint64_t object_no, int r) {
  ldout(m_cct, 20) << "object_no=" << object_no << ", r=" << r << dendl;

  bool complete;
  {
    // 与取消和其他完成回调互斥，先归还本对象的名额。
    std::lock_guard locker{m_lock};
    ceph_assert(m_current_ops > 0);
    --m_current_ops;

    // 对象不存在按已处理计入进度，其余负值阻止继续派发。
    if (r < 0 && r != -ENOENT) {
      lderr(m_cct) << "object copy failed: " << cpp_strerror(r) << dendl;
      // 多个对象先后失败时只记录首个错误。
      if (m_ret_val == 0) {
        m_ret_val = r;
      }
    } else {
      // 把已完成编号放入最小堆，不能用最大编号直接更新断点。
      m_copied_objects.push(object_no);
      // 只有无人通知且堆顶恰好补齐下一个编号时才能推进。
      while (!m_updating_progress && !m_copied_objects.empty() &&
             m_copied_objects.top() ==
               (m_object_number ? *m_object_number + 1 : 0)) {
        // 在锁内提交新断点并移除已消费的堆项。
        m_object_number = m_copied_objects.top();
        m_copied_objects.pop();
        // 将零基编号转换为已完成对象数。
        uint64_t progress_object_no = *m_object_number + 1;
        // 标记通知仍在进行，使其他回调可以入堆但不能抢先结束。
        m_updating_progress = true;
        // 调用外部代码前释放请求锁，允许其他对象完成或调用方取消。
        m_lock.unlock();
        // 返回值未参与调度决策，取消需走独立入口。
        m_handler->update_progress(progress_object_no, m_end_object_no);
        // 重新持锁后再交还通知权，循环会检查期间新增的堆项。
        m_lock.lock();
        ceph_assert(m_updating_progress);
        m_updating_progress = false;
      }
    }

    // 每次完成尝试补发一个对象，同时检查取消和首错。
    send_next_object_copy();
    // 最后一个退出的对象或进度通知负责触发最终回调。
    complete = (m_current_ops == 0) && !m_updating_progress;
  }

  // 离开互斥区后才允许上层回调释放其持有的请求引用。
  if (complete) {
    finish(m_ret_val);
  }
}

// 交付对象复制阶段的结果并结束自身生命周期。
template <typename I>
void ImageCopyRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 上层可在回调中清除取消入口并释放额外引用。
  m_on_finish->complete(r);
  // 归还初始引用，此后请求可能已经销毁。
  put();
}

} // namespace deep_copy
} // namespace librbd

template class librbd::deep_copy::ImageCopyRequest<librbd::ImageCtx>;
