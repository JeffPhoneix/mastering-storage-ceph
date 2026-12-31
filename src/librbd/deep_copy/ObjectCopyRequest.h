// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_OBJECT_COPY_REQUEST_H
#define CEPH_LIBRBD_DEEP_COPY_OBJECT_COPY_REQUEST_H

#include "include/int_types.h"
#include "include/interval_set.h"
#include "include/rados/librados.hpp"
#include "common/snap_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/deep_copy/Types.h"
#include "librbd/io/Types.h"
#include <list>
#include <map>
#include <string>

class Context;
class RWLock;

namespace librbd {

namespace io { class AsyncOperation; }

namespace deep_copy {

struct Handler;

// 重建一个目标对象跨快照的内容，先计算全部版本再按序写入。
template <typename ImageCtxT = librbd::ImageCtx>
class ObjectCopyRequest {
public:
  // 创建自销毁请求，迁移调用可不提供读统计处理器。
  static ObjectCopyRequest* create(ImageCtxT *src_image_ctx,
                                   ImageCtxT *dst_image_ctx,
                                   librados::snap_t src_snap_id_start,
                                   librados::snap_t dst_snap_id_start,
                                   const SnapMap &snap_map,
                                   uint64_t object_number, uint32_t flags,
                                   Handler* handler, Context *on_finish) {
    return new ObjectCopyRequest(src_image_ctx, dst_image_ctx,
                                 src_snap_id_start, dst_snap_id_start, snap_map,
                                 object_number, flags, handler, on_finish);
  }

  // 复制非空版本映射并登记源镜像在途操作，两端数据池均须有效。
  ObjectCopyRequest(ImageCtxT *src_image_ctx, ImageCtxT *dst_image_ctx,
                    librados::snap_t src_snap_id_start,
                    librados::snap_t dst_snap_id_start, const SnapMap &snap_map,
                    uint64_t object_number, uint32_t flags, Handler* handler,
                    Context *on_finish);

  // 从目标对象覆盖的镜像范围开始查询源快照差异。
  void send();

  // testing support
  inline librados::IoCtx &get_src_io_ctx() {
    return m_src_io_ctx;
  }
  inline librados::IoCtx &get_dst_io_ctx() {
    return m_dst_io_ctx;
  }

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * LIST_SNAPS
   *    |
   *    |/---------\
   *    |          | (repeat for each snapshot)
   *    v          |
   * READ ---------/
   *    |
   *    |     /-----------\
   *    |     |           | (repeat for each snapshot)
   *    v     v           |
   * UPDATE_OBJECT_MAP ---/ (skip if object
   *    |                    map disabled)
   *    |     /-----------\
   *    |     |           | (repeat for each snapshot)
   *    v     v           |
   * WRITE_OBJECT --------/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 同一写入版本和读取版本组合共用一次稀疏读。
  struct ReadOp {
    // 请求读取的镜像字节区间，合并结果时会扣除实际数据。
    interval_set<uint64_t> image_interval;
    // 稀疏读返回的有效数据位置，按镜像偏移和字节长度表示。
    io::Extents image_extent_map;
    // 依返回区间顺序紧密排列的数据，不为洞保留字节。
    bufferlist out_bl;
  };

  // 首项决定变化归入哪个源版本，次项指定实际读取的源快照。
  typedef std::pair<librados::snap_t, librados::snap_t> WriteReadSnapIds;

  // 提供差异查询、父重叠信息和源数据读路径。
  ImageCtxT *m_src_image_ctx;
  // 提供对象布局、对象映射和独占锁操作入口。
  ImageCtxT *m_dst_image_ctx;
  // 借用目标端上下文记录各版本的复制过程。
  CephContext *m_cct;
  // 源端增量基线，零允许检查初始区间的父数据。
  librados::snap_t m_src_snap_id_start;
  // 保存调用方传入的目标基线，实际写序列从版本映射推导。
  librados::snap_t m_dst_snap_id_start;
  // 私有映射副本，每项首编号是目标版本，其后是写入需保留的历史。
  SnapMap m_snap_map;
  // 本请求负责的零基目标对象号。
  uint64_t m_dst_object_number;
  // 按位携带展平、迁移与干净对象提示。
  uint32_t m_flags;
  // 可空的读字节通知接口，不负责整幅镜像的进度。
  Handler* m_handler;
  // 销毁请求前取出，待私有数据池上下文释放后调用。
  Context *m_on_finish;

  // 源数据池上下文副本，镜像读另行复制带快照的读上下文。
  decltype(m_src_image_ctx->data_ctx) m_src_io_ctx;
  // 向目标对象提交指定快照序列的写操作。
  decltype(m_dst_image_ctx->data_ctx) m_dst_io_ctx;
  // 由目标对象号及镜像命名规则生成的对象名。
  std::string m_dst_oid;

  // 目标对象覆盖的镜像字节区间，供查询差异及裁剪父重叠复用。
  io::Extents m_image_extents;
  // 区间所属镜像区域，与偏移一起参与双向布局换算。
  io::ImageArea m_image_area = io::ImageArea::DATA;

  // 按写入和读取版本对组织的数据、置零与不存在区间。
  io::SnapshotDelta m_snapshot_delta;

  // 每对版本的读取计划及返回数据，直到合成目标写入时仍需保留。
  std::map<WriteReadSnapIds, ReadOp> m_read_ops;
  // 未读取的版本对队列，每次只提交队首。
  std::list<WriteReadSnapIds> m_read_snaps;
  // 按源写入版本排序的目标对象稀疏操作，写完一版删除一项。
  io::SnapshotSparseBufferlist m_snapshot_sparse_bufferlist;

  // 按源版本合并读到的镜像数据区间，用于排除重叠清零。
  std::map<librados::snap_t, interval_set<uint64_t>> m_dst_data_interval;
  // 稀疏读空洞和显式置零区间的并集，坐标仍是镜像字节偏移。
  std::map<librados::snap_t, interval_set<uint64_t>> m_dst_zero_interval;
  // 待更新的对象映射状态，键是尚未换算的源版本。
  std::map<librados::snap_t, uint8_t> m_dst_object_state;
  // 目标版本到容量范围判断的映射，真值只说明对象号未越界。
  std::map<librados::snap_t, bool> m_dst_object_may_exist;

  // 将整个对象复制纳入源端异步操作跟踪，结束时显式注销。
  io::AsyncOperation* m_src_async_op = nullptr;

  // 查询源镜像自身的版本变化，父数据留待单独裁剪。
  void send_list_snaps();
  // 核对目标各版本的范围后生成读计划。
  void handle_list_snaps(int r);

  // 串行读取下一个版本对，读完后合并写入与置零。
  void send_read();
  // 统计实际读回字节并消费队首，失败终止。
  void handle_read(int r);

  // 为下一个需要标记存在的目标版本更新对象映射。
  void send_update_object_map();
  // 映射全部处理后才进入数据准备阶段。
  void handle_update_object_map(int r);

  // 允许对象分派层调整稀疏写入内容，空计划按起点返回。
  void process_copyup();
  // 用早于当前目标版本的快照上下文提交一版内容。
  void send_write_object();
  // 归并可忽略的写结果并推进到下一版本。
  void handle_write_object(int r);

  // 返回必须完成的操作跟踪回调，拒绝登记时通过输出参数返回错误。
  Context *start_lock_op(ceph::shared_mutex &owner_lock, int* r);

  // 合并源数据区间，必要时补读初始缺失区间中的父数据。
  void compute_read_ops();
  // 将稀疏读结果拆为目标对象数据段和待置零的镜像区间。
  void merge_write_ops();
  // 跨版本推算对象末端、清零方式及映射状态。
  void compute_zero_ops();

  // 按目标各快照与 HEAD 的容量排除越界对象号。
  void compute_dst_object_may_exist();

  // 先结束源端跟踪并释放请求，再通知调用者。
  void finish(int r);
};

} // namespace deep_copy
} // namespace librbd

extern template class librbd::deep_copy::ObjectCopyRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_DEEP_COPY_OBJECT_COPY_REQUEST_H
