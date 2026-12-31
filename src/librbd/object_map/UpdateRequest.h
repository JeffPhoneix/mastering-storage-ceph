// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_UPDATE_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_UPDATE_REQUEST_H

#include "include/int_types.h"
#include "librbd/object_map/Request.h"
#include "common/bit_vector.hpp"
#include "common/zipkin_trace.h"
#include "librbd/Utils.h"
#include <boost/optional.hpp>

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 把对象号区间拆成串行批次，按同一状态条件更新远端映射和当前缓存。
template <typename ImageCtxT = librbd::ImageCtx>
class UpdateRequest : public Request {
public:
  // 创建覆盖整个区间的请求，所有批次共用一个上层完成通知。
  static UpdateRequest *create(ImageCtx &image_ctx,
                               ceph::shared_mutex* object_map_lock,
                               ceph::BitVector<2> *object_map,
                               uint64_t snap_id, uint64_t start_object_no,
                               uint64_t end_object_no, uint8_t new_state,
                               const boost::optional<uint8_t> &current_state,
                               const ZTracer::Trace &parent_trace,
                               bool ignore_enoent, Context *on_finish) {
    return new UpdateRequest(image_ctx, object_map_lock, object_map, snap_id,
                             start_object_no, end_object_no, new_state,
                             current_state, parent_trace, ignore_enoent,
                             on_finish);
  }

  // 借用映射及其锁，将目标版本交给基类用于失败时的失效处理。
  UpdateRequest(ImageCtx &image_ctx, ceph::shared_mutex* object_map_lock,
                ceph::BitVector<2> *object_map, uint64_t snap_id,
                uint64_t start_object_no, uint64_t end_object_no,
                uint8_t new_state,
                const boost::optional<uint8_t> &current_state,
      	        const ZTracer::Trace &parent_trace, bool ignore_enoent,
                Context *on_finish)
    : Request(image_ctx, snap_id, on_finish),
      m_object_map_lock(object_map_lock), m_object_map(*object_map),
      m_start_object_no(start_object_no), m_end_object_no(end_object_no),
      // 首批从原区间起点开始，后续批次只推进批次游标。
      m_update_start_object_no(start_object_no), m_new_state(new_state),
      m_current_state(current_state),
      // 从调用方的跟踪上下文派生覆盖所有批次的请求记录。
      m_trace(util::create_trace(image_ctx, "update object map", parent_trace)),
      m_ignore_enoent(ignore_enoent)
  {
    m_trace.event("start");
  }
  // 请求销毁时结束整段跟踪，单批应答不会结束跟踪。
  virtual ~UpdateRequest() {
    m_trace.event("finish");
  }

  // 在镜像锁和映射锁保护下启动首批更新。
  void send() override;

protected:
  // 基类正常结束更新时调用，内存同步已在各批回调中完成。
  void finish_request() override;

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |/------------------\
   *    v                   | (repeat in batches)
   * UPDATE_OBJECT_MAP -----/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 外层映射的共享互斥锁，回调写位图时须独占。
  ceph::shared_mutex* m_object_map_lock;
  // 借用当前打开版本的两位状态表，目标版本不同时跳过本地更新。
  ceph::BitVector<2> &m_object_map;
  // 原始起始对象号，包含该对象，分批时保持不变。
  uint64_t m_start_object_no;
  // 整个请求的结束对象号，不包含该对象。
  uint64_t m_end_object_no;
  // 当前批次首个对象号，上一批结束后才推进。
  uint64_t m_update_start_object_no;
  // 当前批次的排他上界，首次提交前由零改为实际边界。
  uint64_t m_update_end_object_no = 0;
  // 写入匹配项的目标状态，每个对象占两位。
  uint8_t m_new_state;
  // 可选旧状态，未指定时不按原值筛选。
  boost::optional<uint8_t> m_current_state;
  // 所有批次共用的跟踪上下文，有效时随异步写提交。
  ZTracer::Trace m_trace;
  // 为真时仅将映射对象缺失错误视为成功。
  bool m_ignore_enoent;

  // 零表示尚无需要保留的错误，首次失败后不再覆盖。
  int m_ret_val = 0;

  // 计算下一批半开区间并发起对象类条件更新。
  void update_object_map();
  // 归并批次错误，同步缓存后继续分批或交给基类收尾。
  void handle_update_object_map(int r);

  // 只改当前版本中落在本批范围且满足旧状态条件的条目。
  void update_in_memory_object_map();

};

} // namespace object_map
} // namespace librbd

extern template class librbd::object_map::UpdateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_UPDATE_REQUEST_H
