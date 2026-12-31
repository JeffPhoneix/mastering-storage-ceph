// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/GetInfoRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::GetInfoRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace mirror {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 仅有映像编号时保留元数据访问上下文和日志查询用的工作队列。
template <typename I>
GetInfoRequest<I>::GetInfoRequest(librados::IoCtx& io_ctx,
                                  asio::ContextWQ *op_work_queue,
                                  const std::string &image_id,
                                  cls::rbd::MirrorImage *mirror_image,
                                  PromotionState *promotion_state,
                                  std::string* primary_mirror_uuid,
                                  Context *on_finish)
  : m_io_ctx(io_ctx), m_op_work_queue(op_work_queue), m_image_id(image_id),
    m_mirror_image(mirror_image), m_promotion_state(promotion_state),
    m_primary_mirror_uuid(primary_mirror_uuid), m_on_finish(on_finish),
    m_cct(reinterpret_cast<CephContext *>(io_ctx.cct())) {
}

// 已打开映像还提供受映像锁保护的快照缓存。
template <typename I>
GetInfoRequest<I>::GetInfoRequest(I &image_ctx,
                                  cls::rbd::MirrorImage *mirror_image,
                                  PromotionState *promotion_state,
                                  std::string* primary_mirror_uuid,
                                  Context *on_finish)
  : m_image_ctx(&image_ctx), m_io_ctx(image_ctx.md_ctx),
    m_op_work_queue(image_ctx.op_work_queue), m_image_id(image_ctx.id),
    m_mirror_image(mirror_image), m_promotion_state(promotion_state),
    m_primary_mirror_uuid(primary_mirror_uuid), m_on_finish(on_finish),
    m_cct(image_ctx.cct) {
}

// 从镜像登记读取模式，再选择角色判定依据。
template <typename I>
void GetInfoRequest<I>::send() {
  get_mirror_image();
}

// 按本地映像编号查询池内镜像对象。
template <typename I>
void GetInfoRequest<I>::get_mirror_image() {
  ldout(m_cct, 20) << dendl;

  librados::ObjectReadOperation op;
  // 将登记查询编码到读操作中，返回数据由完成回调解码。
  cls_client::mirror_image_get_start(&op, m_image_id);

  librados::AioCompletion *comp = create_rados_callback<
    GetInfoRequest<I>, &GetInfoRequest<I>::handle_get_mirror_image>(this);
  // 断言只检查提交是否成功，释放提交方的完成对象引用后仍需等待回调。
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

// 先为缺失记录设置禁用状态，再解析实际登记。
template <typename I>
void GetInfoRequest<I>::handle_get_mirror_image(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 调用方可在查无登记时据此排除已启用状态。
  m_mirror_image->state = cls::rbd::MIRROR_IMAGE_STATE_DISABLED;
  // 先按非主初始化，日志标签指向普通远端时沿用此值。
  *m_promotion_state = PROMOTION_STATE_NON_PRIMARY;
  // 仅在对象读取成功后从响应中取出模式、状态和全局标识。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = cls_client::mirror_image_get_finish(&iter, m_mirror_image);
  }

  // 保留记录不存在的错误码，交由各调用方决定是否容忍。
  if (r == -ENOENT) {
    ldout(m_cct, 20) << "mirroring is disabled" << dendl;
    finish(r);
    return;
  // 读取或解码失败时不能使用模式字段。
  } else if (r < 0) {
    lderr(m_cct) << "failed to retrieve mirroring state: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 日志模式以标签所有者判定角色。
  if (m_mirror_image->mode == cls::rbd::MIRROR_IMAGE_MODE_JOURNAL) {
    get_journal_tag_owner();
  // 快照模式需要找到编号最大的镜像快照。
  } else if (m_mirror_image->mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    get_snapcontext();
  } else {
    ldout(m_cct, 20) << "unknown mirror image mode: " << m_mirror_image->mode
                     << dendl;
    // 未知模式没有可用的角色判定规则。
    finish(-EOPNOTSUPP);
  }
}

// 异步取得日志标签的所有者标识。
template <typename I>
void GetInfoRequest<I>::get_journal_tag_owner() {
  ldout(m_cct, 20) << dendl;

  auto ctx = create_context_callback<
    GetInfoRequest<I>, &GetInfoRequest<I>::handle_get_journal_tag_owner>(this);
  // 日志层使用调用者提供的工作队列推进查询。
  Journal<I>::get_tag_owner(m_io_ctx, m_image_id, &m_mirror_uuid,
                            m_op_work_queue, ctx);
}

// 将特殊所有者标识转换为本地主角色或孤立角色。
template <typename I>
void GetInfoRequest<I>::handle_get_journal_tag_owner(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 所有者读取失败时不改写角色输出。
  if (r < 0) {
    lderr(m_cct) << "failed to determine tag ownership: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 本地拥有标签时清空远端主站标识。
  if (m_mirror_uuid == Journal<>::LOCAL_MIRROR_UUID) {
    *m_promotion_state = PROMOTION_STATE_PRIMARY;
    *m_primary_mirror_uuid = "";
  // 孤立标签表示没有当前主站。
  } else if (m_mirror_uuid == Journal<>::ORPHAN_MIRROR_UUID) {
    *m_promotion_state = PROMOTION_STATE_ORPHAN;
    *m_primary_mirror_uuid = "";
  } else {
    // 普通远端所有者沿用查询开始时设置的非主角色，并给出主站标识。
    *m_primary_mirror_uuid = m_mirror_uuid;
  }

  finish(0);
}

// 优先读取打开映像的快照表，否则从映像头获取快照编号。
template <typename I>
void GetInfoRequest<I>::get_snapcontext() {
  // 有映像上下文时不再提交快照元数据读取。
  if (m_image_ctx != nullptr) {
    {
      // 持读锁遍历快照表，防止并发刷新使迭代器失效。
      std::shared_lock image_locker{m_image_ctx->image_lock};
      calc_promotion_state(m_image_ctx->snap_info);
    }
    // 退出锁作用域后再通知可能访问映像的上层。
    finish(0);
    return;
  }

  ldout(m_cct, 20) << dendl;

  librados::ObjectReadOperation op;
  // 无缓存时先读取快照上下文，为批量查询确定编号集合。
  cls_client::get_snapcontext_start(&op);

  librados::AioCompletion *comp = create_rados_callback<
    GetInfoRequest<I>, &GetInfoRequest<I>::handle_get_snapcontext>(this);
  // 复用响应缓冲区前清除先前的镜像登记数据。
  m_out_bl.clear();
  // 此处改读映像头，提交结果和快照查询结果分别检查。
  int r = m_io_ctx.aio_operate(util::header_name(m_image_id), comp, &op,
                               &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

// 处理登记已经创建但映像头尚不存在的过渡状态。
template <typename I>
void GetInfoRequest<I>::handle_get_snapcontext(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 从头对象响应恢复本轮快照编号列表。
  if (r >= 0) {
    auto it = m_out_bl.cbegin();
    r = cls_client::get_snapcontext_finish(&it, &m_snapc);
  }

  // 仅创建中允许头对象缺失，此时成功返回未知角色且没有主站标识。
  if (r == -ENOENT &&
      m_mirror_image->state == cls::rbd::MIRROR_IMAGE_STATE_CREATING) {
    // image doesn't exist but we have a mirror image record for it
    ldout(m_cct, 10) << "image does not exist for mirror image id "
                     << m_image_id << dendl;
    *m_promotion_state = PROMOTION_STATE_UNKNOWN;
    *m_primary_mirror_uuid = "";
    finish(0);
    return;
  // 其他状态下读头失败不能按空快照集合处理。
  } else if (r < 0) {
    lderr(m_cct) << "failed to get snapcontext: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 使用本轮取得的编号查询对应命名空间。
  get_snapshots();
}


// 将所有快照详情合并到一次映像头读取。
template <typename I>
void GetInfoRequest<I>::get_snapshots() {
  ldout(m_cct, 20) << dendl;

  // 空集合直接复用解析结束路径，最终得到未知角色。
  if (m_snapc.snaps.empty()) {
    handle_get_snapshots(0);
    return;
  }

  librados::ObjectReadOperation op;
  // 按编号列表顺序追加子操作，回调须按相同顺序解码。
  for (auto snap_id : m_snapc.snaps) {
    cls_client::snapshot_get_start(&op, snap_id);
  }

  librados::AioCompletion *comp = create_rados_callback<
    GetInfoRequest<I>, &GetInfoRequest<I>::handle_get_snapshots>(this);
  // 清除编号列表的原始响应，保留已解码的快照上下文。
  m_out_bl.clear();
  // 提交批量读后释放本地完成对象引用，结果交给回调。
  int r = m_io_ctx.aio_operate(util::header_name(m_image_id), comp, &op,
                               &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

// 从批量响应重建按编号排序的快照表。
template <typename I>
void GetInfoRequest<I>::handle_get_snapshots(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  std::map<librados::snap_t, SnapInfo> snap_info;

  auto it = m_out_bl.cbegin();
  // 每个编号对应一个响应项，解析出错后不再消耗后续数据。
  for (auto snap_id : m_snapc.snaps) {
    cls::rbd::SnapshotInfo snap;
    // 保留首次读取或解码错误，失败时不会用临时表推断角色。
    if (r >= 0) {
      r = cls_client::snapshot_get_finish(&it, &snap);
    }
    // 角色判定只需命名空间，其余未查询的属性使用占位值。
    snap_info.emplace(
      snap_id, SnapInfo(snap.name, snap.snapshot_namespace, 0, {}, 0, 0, {}));
  }

  // 两次读取之间快照可能已删除，丢弃本轮结果并重新获取编号。
  if (r == -ENOENT) {
    // restart
    get_snapcontext();
    return;
  }

  // 其他错误直接上报，避免把不完整的集合当作有效快照表。
  if (r < 0) {
    lderr(m_cct) << "failed to get snapshots: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 与打开映像的缓存路径共用同一套角色规则。
  calc_promotion_state(snap_info);
  finish(0);
}

// 在输出写入调用者提供的存储后通知结果并释放请求。
template <typename I>
void GetInfoRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

// 从最新的镜像快照推断角色，普通快照不参与判断。
template <typename I>
void GetInfoRequest<I>::calc_promotion_state(
    const std::map<librados::snap_t, SnapInfo> &snap_info) {
  // 缺少镜像快照时保留未知角色并清空主站标识。
  *m_promotion_state = PROMOTION_STATE_UNKNOWN;
  *m_primary_mirror_uuid = "";

  // 按快照编号从大到小查找，避免旧角色覆盖新角色。
  for (auto it = snap_info.rbegin(); it != snap_info.rend(); it++) {
    auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &it->second.snap_namespace);

    // 跳过其他命名空间，命中第一条镜像快照后即停止。
    if (mirror_ns != nullptr) {
      switch (mirror_ns->state) {
      // 主快照表明本地为主，无需填写远端标识。
      case cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY:
        *m_promotion_state = PROMOTION_STATE_PRIMARY;
        break;
      // 非主快照同时记录其对应的主站标识。
      case cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY:
        *m_promotion_state = PROMOTION_STATE_NON_PRIMARY;
        *m_primary_mirror_uuid = mirror_ns->primary_mirror_uuid;
        break;
      // 本地主快照已降级时将角色标为孤立。
      case cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED:
        *m_promotion_state = PROMOTION_STATE_ORPHAN;
        break;
      case cls::rbd::MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED:
        // 非主端只有完成该降级快照的复制才转为孤立，否则仍为非主。
        if (mirror_ns->complete) {
          *m_promotion_state = PROMOTION_STATE_ORPHAN;
        } else {
          *m_promotion_state = PROMOTION_STATE_NON_PRIMARY;
        }
        break;
      }
      // 即使最新降级快照尚未完成，也不回退到更早快照。
      break;
    }
  }

  ldout(m_cct, 10) << "promotion_state=" << *m_promotion_state << ", "
                   << "primary_mirror_uuid=" << *m_primary_mirror_uuid << dendl;
}

} // namespace mirror
} // namespace librbd

template class librbd::mirror::GetInfoRequest<librbd::ImageCtx>;
