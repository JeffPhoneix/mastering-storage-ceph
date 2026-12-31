// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/errno.h"

#include "librbd/Utils.h"
#include "include/rbd_types.h"
#include "cls/rbd/cls_rbd_client.h"

#include "UpdateRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_map::UpdateRequest: "   \
                           << this << " " << __func__

namespace rbd {
namespace mirror {
namespace image_map {

using librbd::util::create_rados_callback;

// 每个对象写操作最多包含 256 条映射变更，更新和删除合计。
static const uint32_t MAX_UPDATE = 256;

// 具名右值引用在初始化列表中按左值复制，请求持有独立的待写集合。
template <typename I>
UpdateRequest<I>::UpdateRequest(librados::IoCtx &ioctx,
                                std::map<std::string, cls::rbd::MirrorImageMap> &&update_mapping,
                                std::set<std::string> &&remove_global_image_ids, Context *on_finish)
  : m_ioctx(ioctx),
    m_update_mapping(update_mapping),
    m_remove_global_image_ids(remove_global_image_ids),
    m_on_finish(on_finish) {
}

// 从第一批开始，后续批次由前一批的完成回调驱动。
template <typename I>
void UpdateRequest<I>::send() {
  dout(20) << dendl;

  // 统一由组批入口判断是否还有工作，空请求也能完成回调。
  update_image_map();
}

// 将尚未提交的变更编入同一个领导者对象的写操作。
template <typename I>
void UpdateRequest<I>::update_image_map() {
  dout(20) << dendl;

  // 初次没有变更或最后一批已成功时，整组才返回成功。
  if (m_update_mapping.empty() && m_remove_global_image_ids.empty()) {
    finish(0);
    return;
  }

  // 每批重新计数，后置自增用于限制进入循环体的次数。
  uint32_t nr_updates = 0;
  librados::ObjectWriteOperation op;

  auto it1 = m_update_mapping.begin();
  // 先按全局 ID 遍历更新项，满额后将余项留到下批。
  while (it1 != m_update_mapping.end() && nr_updates++ < MAX_UPDATE) {
    // 把实例、映射时间和策略数据一起写入该全局 ID 的记录。
    librbd::cls_client::mirror_image_map_update(&op, it1->first, it1->second);
    // 从待组批集合移除仅表示已编入操作，此时尚未提交。
    it1 = m_update_mapping.erase(it1);
  }

  auto it2 = m_remove_global_image_ids.begin();
  // 删除沿用本批计数，更新占满时本轮不会加入删除。
  while (it2 != m_remove_global_image_ids.end() && nr_updates++ < MAX_UPDATE) {
    // 删除的是领导者对象上的归属键，镜像数据不受此操作影响。
    librbd::cls_client::mirror_image_map_remove(&op, *it2);
    // 擦除已编入的键并取得下一待删项。
    it2 = m_remove_global_image_ids.erase(it2);
  }

  // 让完成回调决定能否提交下一批，批次之间没有并发写入。
  librados::AioCompletion *aio_comp = create_rados_callback<
    UpdateRequest, &UpdateRequest::handle_update_image_map>(this);
  // 提交本批复合操作，断言只检查提交结果。
  int r = m_ioctx.aio_operate(RBD_MIRROR_LEADER, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放提交方引用，异步完成仍由已注册的回调接收。
  aio_comp->release();
}

// 根据本批实际写结果决定终止或继续消耗剩余集合。
template <typename I>
void UpdateRequest<I>::handle_update_image_map(int r) {
  dout(20) << ": r=" << r << dendl;

  // 失败即上报，先前成功的批次不回滚，本请求也不重放已取出的条目。
  if (r < 0) {
    derr << ": failed to update image map: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 成功后重新组批，集合耗尽时从同一入口完成整组请求。
  update_image_map();
}

// 向加载清理或常规更新的发起者交付整组状态。
template <typename I>
void UpdateRequest<I>::finish(int r) {
  dout(20) << ": r=" << r << dendl;

  // 先通知调用方，再销毁请求及未提交的余项。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image_map
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_map::UpdateRequest<librbd::ImageCtx>;
