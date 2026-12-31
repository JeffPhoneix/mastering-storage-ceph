// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_COPYUP_REQUEST_H
#define CEPH_LIBRBD_IO_COPYUP_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/interval_set.h"
#include "common/ceph_mutex.h"
#include "common/zipkin_trace.h"
#include "librbd/io/AsyncOperation.h"
#include "librbd/io/Types.h"

#include <map>
#include <string>
#include <vector>

namespace ZTracer { struct Trace; }

namespace librbd {

struct ImageCtx;

namespace io {

template <typename I> class AbstractObjectWriteRequest;

// 每个子对象共用一次向上复制，协调父数据、快照状态与并发写。
template <typename ImageCtxT = librbd::ImageCtx>
class CopyupRequest {
public:
  // 为一个对象接管与父镜像重叠的区域字节范围，发送后自行回收。
  static CopyupRequest* create(ImageCtxT *ictx, uint64_t objectno,
                               Extents &&image_extents, ImageArea area,
                               const ZTracer::Trace &parent_trace) {
    return new CopyupRequest(ictx, objectno, std::move(image_extents), area,
                             parent_trace);
  }

  // 绑定子镜像和对象号，构造时即登记异步操作。
  CopyupRequest(ImageCtxT *ictx, uint64_t objectno,
                Extents &&image_extents, ImageArea area,
                const ZTracer::Trace &parent_trace);
  // 等待写交付完毕后解除镜像在途登记。
  ~CopyupRequest();

  // 在合并截止前接收写和覆盖范围，截止后只登记等待重试的写。
  void append_request(AbstractObjectWriteRequest<ImageCtxT> *req,
                      const Extents& object_extents);

  // 从检查父镜像是否仍可用开始异步推进。
  void send();

private:
  /**
   * Copyup requests go through the following state machine to read from the
   * parent image, update the object map, and copyup the object:
   *
   *
   * @verbatim
   *
   *              <start>
   *                 |
   *      /---------/ \---------\
   *      |                     |
   *      v                     v
   *  READ_FROM_PARENT      DEEP_COPY
   *      |                     |
   *      \---------\ /---------/
   *                 |
   *                 v (skip if not needed)
   *         UPDATE_OBJECT_MAPS
   *                 |
   *                 v (skip if not needed)
   *              COPYUP
   *                 |
   *                 v
   *              <finish>
   *
   * @endverbatim
   *
   * The OBJECT_MAP state is skipped if the object map isn't enabled or if
   * an object map update isn't required. The COPYUP state is skipped if
   * no data was read from the parent *and* there are no additional ops.
   */

  // 按加入先后保留原对象写指针，结果交回各写请求处理。
  typedef std::vector<AbstractObjectWriteRequest<ImageCtxT> *> WriteRequests;

  // 子镜像提供父关系、快照状态、对象映射及写入上下文。
  ImageCtxT *m_image_ctx;
  // 子镜像内的对象编号，也是并发请求汇合表的键。
  uint64_t m_object_no;
  // 父读使用的镜像区域内字节区间，发出后移入读规格。
  Extents m_image_extents;
  // 区分数据与加密头，反向映射时须沿用同一区域。
  ImageArea m_image_area;
  // 关联父读、映射更新和对象写的跟踪上下文。
  ZTracer::Trace m_trace;

  // 本轮迁移深拷贝是否要求展开父层数据。
  bool m_flatten = false;
  // 是否还须执行对象复制阶段，可能仅剩映射更新。
  bool m_copyup_required = true;
  // 默认按全零处理，普通父读经分派层加工后重新判定。
  bool m_copyup_is_zero = true;
  // 记录是否进入过迁移深拷贝，以区别普通读时复制。
  bool m_deep_copied = false;

  // 稀疏读先返回镜像区间，转换后保存对象内偏移和字节长度。
  Extents m_copyup_extent_map;
  // 按区间顺序紧密拼接的数据，空洞不占缓冲区字节。
  ceph::bufferlist m_copyup_data;

  // 独立登记使原读先完成时关闭路径仍能等待后台复制。
  AsyncOperation m_async_op;

  // 待更新的快照编号，末尾可追加代表当前版本的哨兵。
  std::vector<uint64_t> m_snap_ids;
  // 深拷贝已覆盖早期快照时允许首个待更新快照标为干净。
  bool m_first_snap_is_clean = false;

  // 串行化追加、冻结合并集合和多个对象回调的结果裁决。
  ceph::mutex m_lock = ceph::make_mutex("CopyupRequest", false);
  // 截止前加入的写，参与覆盖范围计算并接收本轮结果。
  WriteRequests m_pending_requests;
  // 尚未回报的对象操作数，独立复制与当前版本写可各占一份。
  unsigned m_pending_copyups = 0;
  // 锁内保存最先观察到的负结果，零表示尚无错误。
  int m_copyup_ret_val = 0;

  // 冻结后到达的写没有合入本轮，通常需重新发起对象写。
  WriteRequests m_restart_requests;
  // 在请求锁下关闭合并入口，此后到达的写转入重试队列。
  bool m_append_request_permitted = true;

  // 可合并写确定覆盖的对象字节区间并集，用于省略无用父数据。
  interval_set<uint64_t> m_write_object_extents;

  // 检查父关系并选择普通稀疏读或迁移深拷贝。
  void read_from_parent();
  // 收到父数据后冻结合并集合并确定要复制的区间。
  void handle_read_from_parent(int r);

  // 依迁移映射和展开标志发起逐对象深拷贝。
  void deep_copy();
  // 复查并发写需求，必要时重新发起展开复制。
  void handle_deep_copy(int r);

  // 计算各快照与当前版本的目标对象状态并限制更新并发数。
  void update_object_maps();
  // 映射更新失败时停止，成功才进入数据写阶段。
  void handle_update_object_maps(int r);

  // 按快照隔离需求拆开或合并复制和写操作。
  void copyup();
  // 汇总对象回调，最后一份负责交付等待写。
  void handle_copyup(int r);

  // 通知剩余写并销毁本请求。
  void finish(int r);
  // 开关为真时仅把迟到写的结果改为重新执行。
  void complete_requests(bool override_restart_retval, int r);

  // 持请求锁冻结本轮可合并写集合。
  void disable_append_requests();
  // 在通知原写之前从镜像的按对象索引中移除登记。
  void remove_from_list();

  // 综合读时复制、非零父数据和非空写判断是否继续。
  bool is_copyup_required();
  // 判断深拷贝后是否仍需为目标版本补更新映射。
  bool is_update_object_map_required(int r);
  // 在镜像锁内依据迁移信息选择深拷贝路径。
  bool is_deep_copy() const;

  // 筛出未由迁移复制更新且与父对象重叠的目标快照。
  void compute_deep_copy_snap_ids();
  // 将父读返回的镜像区间转换为子对象内字节范围。
  void convert_copyup_extent_map();
  // 剔除可跳过的覆盖区间并交给对象各层加工稀疏数据。
  int prepare_copyup_data();
};

} // namespace io
} // namespace librbd

extern template class librbd::io::CopyupRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_COPYUP_REQUEST_H
