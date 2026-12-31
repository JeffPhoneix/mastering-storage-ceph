// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/DisableRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/journal/cls_journal_client.h"
#include "journal/Journaler.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/journal/PromoteRequest.h"
#include "librbd/mirror/GetInfoRequest.h"
#include "librbd/mirror/ImageRemoveRequest.h"
#include "librbd/mirror/ImageStateUpdateRequest.h"
#include "librbd/mirror/snapshot/PromoteRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::DisableRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {

using util::create_rados_callback;

// 分别记录是否允许强制提升和日志清理后是否删除登记。
template <typename I>
DisableRequest<I>::DisableRequest(I *image_ctx, bool force, bool remove,
                                  Context *on_finish)
  : m_image_ctx(image_ctx), m_force(force), m_remove(remove),
    m_on_finish(on_finish) {
}

// 从当前镜像信息开始，后续阶段由各自的完成回调驱动。
template <typename I>
void DisableRequest<I>::send() {
  send_get_mirror_info();
}

// 通过已打开映像取得模式、全局标识和角色。
template <typename I>
void DisableRequest<I>::send_get_mirror_info() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;


  using klass = DisableRequest<I>;
  Context *ctx = util::create_context_callback<
      klass, &klass::handle_get_mirror_info>(this);

  // 输出写入请求成员，查询回调据此决定是否允许禁用。
  auto req = GetInfoRequest<I>::create(*m_image_ctx, &m_mirror_image,
                                       &m_promotion_state,
                                       &m_primary_mirror_uuid, ctx);
  req->send();
}

// 在改动镜像状态之前拒绝未经强制授权的非主映像。
template <typename I>
Context *DisableRequest<I>::handle_get_mirror_info(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << *result << dendl;

  // 查询失败时返回最终回调，由适配器结束请求。
  if (*result < 0) {
    // 将查询返回的不存在视为已禁用，无需再清理。
    if (*result == -ENOENT) {
      ldout(cct, 20) << "mirroring is not enabled for this image" << dendl;
      *result = 0;
    } else {
      lderr(cct) << "failed to get mirroring info: " << cpp_strerror(*result)
                 << dendl;
    }
    return m_on_finish;
  }

  // 此处未知角色也按主映像处理，后续不会触发提升。
  m_is_primary = (m_promotion_state == PROMOTION_STATE_PRIMARY ||
                  m_promotion_state == PROMOTION_STATE_UNKNOWN);

  // 非主或孤立映像必须显式允许强制禁用。
  if (!m_is_primary && !m_force) {
    lderr(cct) << "mirrored image is not primary, "
               << "add force option to disable mirroring" << dendl;
    *result = -EINVAL;
    return m_on_finish;
  }

  // 先标记禁用中，再交由下一个回调推进清理。
  send_image_state_update();
  // 空返回值表示请求仍在进行，当前适配器不能销毁它。
  return nullptr;
}

// 用已取得的登记内容请求切换到禁用中。
template <typename I>
void DisableRequest<I>::send_image_state_update() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  auto ctx = util::create_context_callback<
    DisableRequest<I>,
    &DisableRequest<I>::handle_image_state_update>(this);
  // 保留原模式和全局标识，已处于目标状态时下层可跳过写入。
  auto req = ImageStateUpdateRequest<I>::create(
    m_image_ctx->md_ctx, m_image_ctx->id,
    cls::rbd::MIRROR_IMAGE_STATE_DISABLING, m_mirror_image, ctx);
  req->send();
}

// 等待状态更新结束后再决定是否需要提升。
template <typename I>
Context *DisableRequest<I>::handle_image_state_update(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << *result << dendl;

  // 状态写入失败时不触碰同步快照和日志客户端。
  if (*result < 0) {
    lderr(cct) << "failed to disable mirroring: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 转入角色检查，只有需要接管时才发起提升。
  send_promote_image();
  return nullptr;
}

// 强制禁用时直接调用对应模式的提升实现。
template <typename I>
void DisableRequest<I>::send_promote_image() {
  // 主映像和按主映像处理的未知角色直接清理。
  if (m_is_primary) {
    clean_mirror_state();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  auto ctx = util::create_context_callback<
    DisableRequest<I>, &DisableRequest<I>::handle_promote_image>(this);
  // 非主日志映像此时不应持有打开的日志实例。
  if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_JOURNAL) {
    // Not primary -- shouldn't have the journal open
    ceph_assert(m_image_ctx->journal == nullptr);

    // 强制提升日志所有权后才能继续注销镜像客户端。
    auto req = journal::PromoteRequest<I>::create(m_image_ctx, true, ctx);
    req->send();
  // 快照提升以现有全局标识关联本地映像。
  } else if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    auto req = mirror::snapshot::PromoteRequest<I>::create(
      m_image_ctx, m_mirror_image.global_image_id, ctx);
    req->send();
  } else {
    lderr(cct) << "unknown image mirror mode: " << m_mirror_image.mode << dendl;
    // 不支持的模式通过同一提升回调结束请求。
    ctx->complete(-EOPNOTSUPP);
  }
}

// 提升成功后检查本地元数据是否需要刷新。
template <typename I>
Context *DisableRequest<I>::handle_promote_image(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << *result << dendl;

  // 接管失败时停止清理，本请求不回写原登记状态。
  if (*result < 0) {
    lderr(cct) << "failed to promote image: " << cpp_strerror(*result) << dendl;
    return m_on_finish;
  }

  // 在使用本地快照表之前检查提升造成的状态变化。
  send_refresh_image();
  return nullptr;
}

// 仅在映像状态已经失效时等待刷新。
template <typename I>
void DisableRequest<I>::send_refresh_image() {
  // 当前缓存可用时省去异步刷新。
  if (!m_image_ctx->state->is_refresh_required()) {
    clean_mirror_state();
    return;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  auto ctx = util::create_context_callback<
    DisableRequest<I>,
    &DisableRequest<I>::handle_refresh_image>(this);
  // 刷新完成前不遍历可能过期的快照表。
  m_image_ctx->state->refresh(ctx);
}

// 按刷新结果决定是否可以清理镜像资源。
template <typename I>
Context *DisableRequest<I>::handle_refresh_image(int* result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << *result << dendl;

  // 元数据不可用时将失败交给调用方。
  if (*result < 0) {
    lderr(cct) << "failed to refresh image: " << cpp_strerror(*result) << dendl;
    return m_on_finish;
  }

  // 使用刷新后的映像状态选择清理路径。
  clean_mirror_state();
  return nullptr;
}

// 按模式区分镜像命名空间快照与日志客户端的同步点。
template <typename I>
void DisableRequest<I>::clean_mirror_state() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 快照模式直接从映像的快照表收集目标。
  if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    remove_mirror_snapshots();
  } else {
    // 日志模式须先从客户端元数据找到各自的同步点。
    send_get_clients();
  }
}

// 读取当前注册在本地日志头上的客户端。
template <typename I>
void DisableRequest<I>::send_get_clients() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  using klass = DisableRequest<I>;
  Context *ctx = util::create_context_callback<
    klass, &klass::handle_get_clients>(this);

  // 按本地映像编号定位日志头，避免把客户端信息读自镜像登记对象。
  std::string header_oid = ::journal::Journaler::header_oid(m_image_ctx->id);
  // 每轮重新列举，不能沿用上轮已注销的客户端。
  m_clients.clear();
  // 由列表回调统一建立本轮待清理客户端集合。
  cls::journal::client::client_list(m_image_ctx->md_ctx, header_oid, &m_clients,
                                    ctx);
}

// 分派各对端的清理任务，并处理本轮无需等待回调的情况。
template <typename I>
Context *DisableRequest<I>::handle_get_clients(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << *result << dendl;

  // 持锁完成整轮登记，避免先完成的删除回调误判全部任务已结束。
  std::unique_lock locker{m_lock};
  // 上一轮所有客户端退出后才能重新分派。
  ceph_assert(m_current_ops.empty());

  // 列举失败无法判定是否清理完毕，保留镜像登记。
  if (*result < 0) {
    lderr(cct) << "failed to get registered clients: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 逐个解析客户端的类型及其同步点。
  for (auto client : m_clients) {
    journal::ClientData client_data;
    auto bl_it = client.data.cbegin();
    try {
      using ceph::decode;
      // 先解码通用客户端数据，确认类型后才能取出对端元数据。
      decode(client_data, bl_it);
    } catch (const buffer::error &err) {
      lderr(cct) << "failed to decode client data" << dendl;
      // 记下损坏数据并继续清理其余可解析客户端。
      m_error_result = -EBADMSG;
      continue;
    }

    journal::ClientMetaType type = client_data.get_client_meta_type();
    // 跳过非镜像客户端，避免注销普通日志使用者。
    if (type != journal::ClientMetaType::MIRROR_PEER_CLIENT_META_TYPE) {
      continue;
    }

    // 同一客户端编号只建立一组计数和注销回调。
    if (m_current_ops.find(client.id) != m_current_ops.end()) {
      // Should not happen.
      lderr(cct) << "clients with the same id "
                 << client.id << dendl;
      continue;
    }

    // 零计数表示没有待删快照，键仍存在表示客户端尚未收尾。
    m_current_ops[client.id] = 0;
    // 各客户端单独保存删除错误，避免相互阻止清理。
    m_ret[client.id] = 0;

    // 仅镜像对端元数据提供本轮需要清理的同步点。
    journal::MirrorPeerClientMeta client_meta =
      std::get<journal::MirrorPeerClientMeta>(client_data.client_meta);

    // 按每个同步点记录的命名空间和名称排队删除。
    for (const auto& sync : client_meta.sync_points) {
      send_remove_snap(client.id, sync.snap_namespace, sync.snap_name);
    }

    // 没有同步点时不会收到删除回调，直接安排注销。
    if (m_current_ops[client.id] == 0) {
      // no snaps to remove
      send_unregister_client(client.id);
    }
  }

  // 只有没有任何客户端等待收尾时才能在此结束本轮。
  if (m_current_ops.empty()) {
    // 解析失败优先于保留或删除登记的选择。
    if (m_error_result < 0) {
      *result = m_error_result;
      return m_on_finish;
    // 日志路径允许调用方保留禁用中的登记。
    } else if (!m_remove) {
      return m_on_finish;
    }
    // 发起下一阶段前释放计数锁，后续不再访问本轮集合。
    locker.unlock();

    // no mirror clients to unregister
    // 确认没有待注销对端后才移除镜像登记。
    send_remove_mirror_image();
  }

  return nullptr;
}

// 收集镜像命名空间中的快照并共用一个完成计数。
template <typename I>
void DisableRequest<I>::remove_mirror_snapshots() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // remove snapshot-based mirroring snapshots
  bool removing_snapshots = false;
  {
    // 先锁住任务计数，再持映像读锁遍历快照表，避免刷新和删除回调干扰分派。
    std::lock_guard locker{m_lock};
    std::shared_lock image_locker{m_image_ctx->image_lock};

    // 检查每个快照的命名空间，用户快照不参与禁用清理。
    for (auto &it : m_image_ctx->snap_info) {
      auto &snap_info = it.second;
      auto type = cls::rbd::get_snap_namespace_type(
        snap_info.snap_namespace);
      // 以空客户端编号归并所有镜像快照的删除结果。
      if (type == cls::rbd::SNAPSHOT_NAMESPACE_TYPE_MIRROR) {
        send_remove_snap("", snap_info.snap_namespace, snap_info.name);
        // 一旦有任务排队，后续步骤就由最后一个删除回调负责。
        removing_snapshots = true;
      }
    }
  }

  // 无快照时直接删登记，快照路径此处不检查移除选项。
  if (!removing_snapshots) {
    send_remove_mirror_image();
  }
}

// 在持有计数锁时登记删除任务，将实际映像操作移到工作队列。
template <typename I>
void DisableRequest<I>::send_remove_snap(
    const std::string &client_id,
    const cls::rbd::SnapshotNamespace &snap_namespace,
    const std::string &snap_name) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "client_id=" << client_id
                 << ", snap_name=" << snap_name << dendl;

  // 调用者必须串行修改客户端计数，防止与完成回调交错。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 先计入在途任务，避免快速完成时找不到对应计数。
  m_current_ops[client_id]++;

  // 将客户端编号绑定到回调，供并发删除完成时归组。
  Context *ctx = create_context_callback(
    &DisableRequest<I>::handle_remove_snap, client_id);

  // 按值保存快照标识，工作线程执行时原快照表可能已变。
  ctx = new LambdaContext([this, snap_namespace, snap_name, ctx](int r) {
      // 删除结果由内层回调接收，排队成功并不表示快照已删除。
      m_image_ctx->operations->snap_remove(snap_namespace,
                                           snap_name.c_str(),
                                           ctx);
    });

  // 延后调用映像操作，分派线程无需持锁等待删除。
  m_image_ctx->op_work_queue->queue(ctx, 0);
}

// 汇总同一客户端的删除结果，最后一个回调接续清理。
template <typename I>
Context *DisableRequest<I>::handle_remove_snap(int *result,
    const std::string &client_id) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << *result << dendl;

  // 在同一临界区递减计数并决定由谁发起下一阶段。
  std::unique_lock locker{m_lock};

  // 每个完成回调必须对应一个已登记的删除任务。
  ceph_assert(m_current_ops[client_id] > 0);
  m_current_ops[client_id]--;

  // 快照已不存在也满足清理目标，其他失败保存在该组中。
  if (*result < 0 && *result != -ENOENT) {
    lderr(cct) << "failed to remove mirroring snapshot: "
               << cpp_strerror(*result) << dendl;
    m_ret[client_id] = *result;
  }

  // 同组还有在途删除时不能注销客户端或删除登记。
  if (m_current_ops[client_id] == 0) {
    // 快照模式仅有空编号这一组，无需注销日志客户端。
    if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
      ceph_assert(client_id.empty());
      m_current_ops.erase(client_id);
      // 组内有失败就结束，此处没有把先前保存的错误复制到本次返回码。
      if (m_ret[client_id] < 0) {
        return m_on_finish;
      }
      // 先放开计数锁，再移交给登记删除请求。
      locker.unlock();

      // 快照组清理成功后直接删除登记，不检查日志路径的移除选项。
      send_remove_mirror_image();
      return nullptr;
    }

    // 日志模式交由注销阶段判断是否存在同步点删除错误。
    send_unregister_client(client_id);
  }

  return nullptr;
}

// 仅在该对端所有同步点删除结束后安排注销。
template <typename I>
void DisableRequest<I>::send_unregister_client(
  const std::string &client_id) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 在锁内核对计数，客户端键保留至注销回调完成。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_current_ops[client_id] == 0);

  // 正常注销和删除失败共用相同的客户端收尾回调。
  Context *ctx = create_context_callback(
    &DisableRequest<I>::handle_unregister_client, client_id);

  // 删除失败时保留客户端，通过工作队列传递错误以避免持锁重入。
  if (m_ret[client_id] < 0) {
    m_image_ctx->op_work_queue->queue(ctx, m_ret[client_id]);
    return;
  }

  librados::ObjectWriteOperation op;
  // 在日志头上按客户端编号注销对应对端。
  cls::journal::client::client_unregister(&op, client_id);
  std::string header_oid = ::journal::Journaler::header_oid(m_image_ctx->id);
  librados::AioCompletion *comp = create_rados_callback(ctx);

  // 提交写操作后释放提交方引用，注销结果由回调汇总。
  int r = m_image_ctx->md_ctx.aio_operate(header_oid, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 等所有客户端收尾后决定是报错还是重新列举。
template <typename I>
Context *DisableRequest<I>::handle_unregister_client(
  int *result, const std::string &client_id) {

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << *result << dendl;

  // 持锁移除已结束的客户端键，保证仅最后一个回调能推进。
  std::unique_lock locker{m_lock};
  ceph_assert(m_current_ops[client_id] == 0);
  m_current_ops.erase(client_id);

  // 已注销的客户端无需再删，其他错误汇入请求结果。
  if (*result < 0 && *result != -ENOENT) {
    lderr(cct) << "failed to unregister remote journal client: "
               << cpp_strerror(*result) << dendl;
    m_error_result = *result;
  }

  // 其余客户端仍可能回调，当前回调不能完成请求。
  if (!m_current_ops.empty()) {
    return nullptr;
  }

  // 将累计错误交给最终回调，失败时不再重新列举。
  if (m_error_result < 0) {
    *result = m_error_result;
    return m_on_finish;
  }
  // 释放计数锁后才重新发起异步读取。
  locker.unlock();

  // 重新确认日志头上没有镜像客户端，再决定是否删除登记。
  send_get_clients();
  return nullptr;
}

// 将本地编号和全局标识交给登记删除请求。
template <typename I>
void DisableRequest<I>::send_remove_mirror_image() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  auto ctx = util::create_context_callback<
    DisableRequest<I>,
    &DisableRequest<I>::handle_remove_mirror_image>(this);
  // 子请求负责移除记录及通知监听者，完成后回到禁用流程。
  auto req = ImageRemoveRequest<I>::create(
    m_image_ctx->md_ctx, m_mirror_image.global_image_id, m_image_ctx->id,
    ctx);
  req->send();
}

// 将登记移除的最终结果交还禁用调用方。
template <typename I>
Context *DisableRequest<I>::handle_remove_mirror_image(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << *result << dendl;

  // 删除失败直接结束，本层不会重建已经清理的同步点。
  if (*result < 0) {
    lderr(cct) << "failed to remove mirror image: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  ldout(cct, 20) << "removed image state from rbd_mirroring object" << dendl;
  return m_on_finish;
}

// 为并行任务保存客户端编号并适配可改写的返回码。
template <typename I>
Context *DisableRequest<I>::create_context_callback(
  Context*(DisableRequest<I>::*handle)(int*, const std::string &client_id),
  const std::string &client_id) {

  // 按值捕获编号，避免枚举循环结束后引用失效。
  return new LambdaContext([this, handle, client_id](int r) {
      // 处理函数可改写本次结果并指定是否触发最终回调。
      Context *on_finish = (this->*handle)(&r, client_id);
      // 只有返回非空完成上下文的分支负责通知和销毁请求。
      if (on_finish != nullptr) {
        on_finish->complete(r);
        delete this;
      }
    });
}

} // namespace mirror
} // namespace librbd

template class librbd::mirror::DisableRequest<librbd::ImageCtx>;
