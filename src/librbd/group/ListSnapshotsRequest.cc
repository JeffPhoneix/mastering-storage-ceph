// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/group/ListSnapshotsRequest.h"
#include "include/ceph_assert.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/ceph_context.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::group::ListSnapshotsRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace group {

namespace {

// 两种查询每页最多返回 1024 条，恰好满页时还要再读一页才能确认结束。
const uint32_t MAX_RETURN = 1024;

} // anonymous namespace

// 复制组 ID 和排序策略，保留调用方的上下文、输出向量和完成通知供各页回调使用。
template <typename I>
ListSnapshotsRequest<I>::ListSnapshotsRequest(librados::IoCtx &group_io_ctx,
                                              const std::string &group_id,
                                              bool try_to_sort,
                                              bool fail_if_not_sorted,
                                              std::vector<cls::rbd::GroupSnapshot> *snaps,
                                              Context *on_finish)
     : m_group_io_ctx(group_io_ctx), m_group_id(group_id),
       m_try_to_sort(try_to_sort), m_fail_if_not_sorted(fail_if_not_sorted),
       m_snaps(snaps), m_on_finish(on_finish) {
  auto cct = reinterpret_cast<CephContext*>(m_group_io_ctx.cct());
  ldout(cct, 20) << "group_id=" << m_group_id
                 << ", try_to_sort=" << m_try_to_sort
                 << ", fail_if_not_sorted=" << m_fail_if_not_sorted
                 << dendl;
}

// 首次发送也走序号查询入口，由它决定能否直接读取快照。
template <typename I>
void ListSnapshotsRequest<I>::send() {
  list_snap_orders();
}

// 首查和补查共用同一分页逻辑，起点由序号表的独立游标决定。
template <typename I>
void ListSnapshotsRequest<I>::list_snap_orders() {
  // 只需按名称查找快照等场景不依赖创建顺序，可省去整轮序号读取。
  if (!m_try_to_sort) {
    list_snaps();
    return;
  }

  auto cct = reinterpret_cast<CephContext*>(m_group_io_ctx.cct());
  ldout(cct, 10) << dendl;

  librados::ObjectReadOperation op;
  // 将上一页末尾的快照 ID 和条数上限编码到组头的序号查询中。
  cls_client::group_snap_list_order_start(&op, m_start_after_order, MAX_RETURN);
  // 把本页实际的完成状态交给序号回调，届时才能解码响应。
  auto comp = util::create_rados_callback<
      ListSnapshotsRequest<I>,
      &ListSnapshotsRequest<I>::handle_list_snap_orders>(this);
  // 清掉上页响应，补查时这里可能还存着最后一页快照记录。
  m_out_bl.clear();
  // 在组头对象上异步执行读操作，响应写入请求持有的缓冲区。
  int r = m_group_io_ctx.aio_operate(util::group_header_name(m_group_id), comp,
                                     &op, &m_out_bl);
  // 此处只检查提交是否成功，读操作本身的错误由回调处理。
  ceph_assert(r == 0);
  // 提交后释放本地完成句柄引用，异步操作仍持有回调所需的引用。
  comp->release();
}

// 收集一页序号，区分接口不受支持、读取失败和正常翻页。
template <typename I>
void ListSnapshotsRequest<I>::handle_list_snap_orders(int r) {
  auto cct = reinterpret_cast<CephContext*>(m_group_io_ctx.cct());
  ldout(cct, 10) << "r=" << r << dendl;

  // 用独立的页内映射判断是否满页，避免把前几页或首轮的条目计入。
  std::map<std::string, uint64_t> snap_orders;
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    // 仅在读成功后解码，响应格式错误会转成 -EBADMSG。
    r = cls_client::group_snap_list_order_finish(&iter, &snap_orders);
  }

  if (r < 0) {
    // 只有允许无序且服务端不支持序号查询时，才忽略本次错误继续取快照。
    if (r == -EOPNOTSUPP && !m_fail_if_not_sorted) {
      list_snaps();
      return;
    } else {
      lderr(cct) << "failed to get group snapshot orders: " << cpp_strerror(r)
                 << dendl;
      // 严格模式下不支持查询也直接报错，其他读取或解码错误在两种模式下都上报。
      finish(r);
      return;
    }
  }

  // 插入时保留已有 ID 的值，因此补查只会填入之前未见的序号。
  m_snap_orders.insert(snap_orders.begin(), snap_orders.end());
  // 不足一页即已读完，包括上一页恰好取完所有条目后返回的空页。
  if (snap_orders.size() < MAX_RETURN) {
    // 补查前已收齐快照，直接重新核对，避免把同一批记录再追加一遍。
    if (m_retried_snap_orders) {
      sort_snaps();
    } else {
      // 首轮只拿到了序号映射，还需从头读取快照本身。
      list_snaps();
    }
    return;
  }

  // 服务端按快照 ID 的键序翻页，续读位置取本页最大 ID，不能取最大创建序号。
  m_start_after_order = snap_orders.rbegin()->first;
  list_snap_orders();
}

// 每次只提交一页快照读取，由回调决定续读位置。
template <typename I>
void ListSnapshotsRequest<I>::list_snaps() {
  auto cct = reinterpret_cast<CephContext*>(m_group_io_ctx.cct());
  ldout(cct, 10) << dendl;

  librados::ObjectReadOperation op;
  // 编码整条游标记录，服务端从其 ID 对应的快照键之后开始列举。
  cls_client::group_snap_list_start(&op, m_start_after, MAX_RETURN);
  // 本页返回的是快照向量，交给与序号表不同的解码回调。
  auto comp = util::create_rados_callback<
      ListSnapshotsRequest<I>,
      &ListSnapshotsRequest<I>::handle_list_snaps>(this);
  // 前一个回调已取走所需数据，可以清空缓冲区接收当前快照页。
  m_out_bl.clear();
  // 快照记录与序号分次读取，期间组头可能新增快照。
  int r = m_group_io_ctx.aio_operate(util::group_header_name(m_group_id), comp,
                                     &op, &m_out_bl);
  // 断言只覆盖提交结果，快照页是否可用要等回调确认。
  ceph_assert(r == 0);
  // 释放本地引用后，仍由在途读操作触发快照回调。
  comp->release();
}

// 逐页追加快照，直到短页出现才检查整个结果的顺序。
template <typename I>
void ListSnapshotsRequest<I>::handle_list_snaps(int r) {
  auto cct = reinterpret_cast<CephContext*>(m_group_io_ctx.cct());
  ldout(cct, 10) << "r=" << r << dendl;

  // 先在局部向量中解码，避免把损坏响应中的部分记录写入调用方结果。
  std::vector<cls::rbd::GroupSnapshot> snaps;
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    // 读取成功才解析快照页，解码失败以 -EBADMSG 进入同一错误出口。
    r = cls_client::group_snap_list_finish(&iter, &snaps);
  }

  if (r < 0) {
    lderr(cct) << "failed to list group snapshots: " << cpp_strerror(r)
               << dendl;
    // 快照记录本身不可省略，保留已追加的页并报告失败，调用方据返回码判断结果。
    finish(r);
    return;
  }

  // 按返回顺序拼接各页，若最终无法排序仍可保留这一顺序。
  m_snaps->insert(m_snaps->end(), snaps.begin(), snaps.end());
  // 短页或空页都标志列举结束，此时无需再取页尾游标。
  if (snaps.size() < MAX_RETURN) {
    sort_snaps();
    return;
  }

  // 满页必有末条记录，用它续读下一页并排除已经追加的最后一条。
  m_start_after = *snaps.rbegin();
  list_snaps();
}

// 在改动输出顺序前检查序号覆盖情况，按策略决定补查、保留原序或报错。
template <typename I>
void ListSnapshotsRequest<I>::sort_snaps() {
  // 未请求排序时无需检查序号，严格标志也不生效。
  if (!m_try_to_sort) {
    finish(0);
    return;
  }

  auto cct = reinterpret_cast<CephContext*>(m_group_io_ctx.cct());
  ldout(cct, 10) << dendl;

  // 逐个核对实际列出的快照，序号表中多出的 ID 不影响排序。
  for (const auto& snap : *m_snaps) {
    // 两轮读取之间新建的快照可能出现在列表中，却没有出现在首轮序号表中。
    if (m_snap_orders.find(snap.id) == m_snap_orders.end()) {
      ldout(cct, 10) << "Missing order for snap_id=" << snap.id << dendl;
      // 只有调用方要求有序时才为缺项再读一轮序号。
      if (m_fail_if_not_sorted) {
        if (!m_retried_snap_orders) {
          ldout(cct, 10) << "Retrying to fetch missing snap orders..." << dendl;
          // 先标记补查，最后一页回调据此回到排序检查。
          m_retried_snap_orders = true;
          // 缺失的 ID 可能排在旧游标之前，从头扫描并保留已取得的快照。
          m_start_after_order = "";
          list_snap_orders();
        } else {
          // 补查后仍有任一快照缺少序号，无法满足有序返回的要求。
          finish(-EINVAL);
        }
      } else {
        // 允许无序时，遇到首个缺项就按原列举顺序成功返回整批快照。
        finish(0);
      }
      // 补查已交给异步回调，其他分支已销毁请求，当前路径都须立即退出。
      return;
    }
  }

  // 所有 ID 均已核实存在，比较时按组内创建序号升序排列，不会为缺项插入默认值。
  std::sort(m_snaps->begin(), m_snaps->end(),
            [this](const cls::rbd::GroupSnapshot &a,
                   const cls::rbd::GroupSnapshot &b) {
	       return this->m_snap_orders[a.id] < this->m_snap_orders[b.id];
	    });

  // 原地排序完成后再通知调用方读取向量。
  finish(0);
}

// 所有终止路径都先交付状态，再释放请求自身。
template <typename I>
void ListSnapshotsRequest<I>::finish(int r) {
  auto cct = reinterpret_cast<CephContext*>(m_group_io_ctx.cct());
  ldout(cct, 10) << "r=" << r << dendl;

  // 唤醒等待方后，它即可读取结果或结束借用对象的生命周期。
  m_on_finish->complete(r);
  // 随请求销毁序号表和响应缓冲区，结果向量仍归调用方所有。
  delete this;
}

} // namespace group
} // namespace librbd

// 为组接口显式实例化默认类型，请求本身不持有镜像上下文。
template class librbd::group::ListSnapshotsRequest<librbd::ImageCtx>;
