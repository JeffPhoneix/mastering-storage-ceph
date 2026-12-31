// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_GROUP_LIST_SNAPSHOTS_REQUEST_H
#define CEPH_LIBRBD_GROUP_LIST_SNAPSHOTS_REQUEST_H

#include "include/int_types.h"
#include "include/types.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"

#include <string>
#include <vector>

class Context;

namespace librbd {

struct ImageCtx;

namespace group {

// 从组头分页读取组快照，可按创建序号排序，整个请求无需打开成员镜像。
template <typename ImageCtxT = librbd::ImageCtx>
class ListSnapshotsRequest {
public:
  // 返回待启动的堆对象，调用方只需发送一次，请求在通知完成后自行销毁。
  static ListSnapshotsRequest *create(
      librados::IoCtx &group_io_ctx, const std::string &group_id,
      bool try_to_sort, bool fail_if_not_sorted,
      std::vector<cls::rbd::GroupSnapshot> *snaps, Context *on_finish) {
    return new ListSnapshotsRequest(group_io_ctx, group_id, try_to_sort,
                                    fail_if_not_sorted, snaps, on_finish);
  }

  // 调用方须让组所在的 I/O 上下文、结果向量和完成通知在异步读取期间保持有效。
  ListSnapshotsRequest(librados::IoCtx &group_io_ctx,
                       const std::string &group_id,
                       bool try_to_sort, bool fail_if_not_sorted,
                       std::vector<cls::rbd::GroupSnapshot> *snaps,
                       Context *on_finish);

  // 启动分页读取，最终状态通过 on_finish 交回调用方。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>    /--------\
   *    |       |        | (if requested, repeat if more
   *    v       v        |  entries)
   *  LIST_SNAP_ORDERS --/
   *    |
   *    |       /--------\
   *    |       |        | (repeat if more
   *    v       v        |  snapshots)
   *  LIST_SNAPS --------/
   *    |
   *    |                          /--------\
   *    |/-------<--------\        |        | (repeat if more
   *    |                 |        v        |  entries)
   *    |                LIST_SNAP_ORDERS --/
   *    |                 ^
   *    |                 | (retry if ordering is required and
   *    |                 |  an entry is missing for a snapshot)
   *    v (if requested)  |
   *  SORT_SNAPS ---------/
   *    |
   *    v
   *  <finish>
   *
   * @endverbatim
   */

  // 借用调用方选定的存储池和命名空间，所有分页都在这里读取同一组头。
  librados::IoCtx &m_group_io_ctx;
  // 保存目录查询得到的组 ID，用它构造组头对象名。
  std::string m_group_id;
  // 为假时跳过序号查询，直接保留快照的列举顺序。
  bool m_try_to_sort;
  //Fail if m_try_to_sort is true and sorting fails. Ignored if m_try_to_sort is false.
  // 启用排序且要求有序时，缺少序号须补查一次，仍缺失则报错。
  bool m_fail_if_not_sorted;
  // 调用方提供空向量接收各页，后续失败不会撤销已追加的记录。
  std::vector<cls::rbd::GroupSnapshot> *m_snaps;
  // 按快照 ID 索引组内创建序号，补查时保留首轮已收集的映射。
  std::map<std::string, uint64_t> m_snap_orders;
  // 最终通知接收者，组接口用它唤醒等待请求结果的线程。
  Context *m_on_finish;

  // 快照页以末条记录续读，服务端只用其中的 ID 定位，初始空 ID 表示从头读。
  cls::rbd::GroupSnapshot m_start_after;
  // 序号页单独记录末尾快照 ID，空串用于首查或从头补查。
  std::string m_start_after_order;
  // 两种查询串行复用这块响应缓冲区，每页在发起下一次读之前解码。
  bufferlist m_out_bl;
  // 标记已经开始补查，防止再次重读快照列表或无限补查序号。
  bool m_retried_snap_orders = false;

  // 从快照游标之后请求一页完整的组快照记录。
  void list_snaps();
  // 追加成功解码的记录，满页续读，短页转入排序检查。
  void handle_list_snaps(int r);

  // 按排序策略决定读取下一页序号还是直接列举快照。
  void list_snap_orders();
  // 合并本页序号，读完后根据是否处于补查阶段选择下一步。
  void handle_list_snap_orders(int r);

  // 先核对每个快照都有序号，再原地排序，缺项时按调用方策略收尾或补查。
  void sort_snaps();

  // 交付最终返回码并释放请求，调用后不得再访问成员。
  void finish(int r);
};

} // namespace group
} // namespace librbd

// 默认镜像类型的实例由实现文件统一提供。
extern template class librbd::group::ListSnapshotsRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_GROUP_LIST_SNAPSHOTS_REQUEST_H
