// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "StateBuilder.h"
#include "include/ceph_assert.h"
#include "include/Context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "librbd/ImageCtx.h"
#include "tools/rbd_mirror/image_replayer/CloseImageRequest.h"
#include "tools/rbd_mirror/image_sync/Types.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::" \
                           << "StateBuilder: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {

// 先固定两端共用的全局标识，各端的镜像 ID 和角色随后由准备请求填入。
template <typename I>
StateBuilder<I>::StateBuilder(const std::string& global_image_id)
  : global_image_id(global_image_id) {
  dout(10) << "global_image_id=" << global_image_id << dendl;
}

// 析构只核验资源已交还，调用方必须先等关闭链完成。
template <typename I>
StateBuilder<I>::~StateBuilder() {
  // 两端的关闭请求都要回写成员指针，不能带着未关闭的镜像销毁构建器。
  ceph_assert(local_image_ctx == nullptr);
  ceph_assert(remote_image_ctx == nullptr);
  // 引导阶段借给 ImageSync 的同步点处理器也必须已经释放。
  ceph_assert(m_sync_point_handler == nullptr);
}

// 引导时据此排除本地已是主镜像的情况，避免把它作为回放目标。
template <typename I>
bool StateBuilder<I>::is_local_primary() const {
  // 角色未知时也返回假，不能据此断言本地已是非主镜像。
  if (local_promotion_state == librbd::mirror::PROMOTION_STATE_PRIMARY) {
    // 确认主角色时应已解析出本地镜像 ID，无需等到打开镜像。
    ceph_assert(!local_image_id.empty());
    return true;
  }
  return false;
}

// 远端失去主角色后，已关联的本地镜像仍可能需要回放降级操作。
template <typename I>
bool StateBuilder<I>::is_remote_primary() const {
  // 仅明确的主角色能通过此检查。
  if (remote_promotion_state == librbd::mirror::PROMOTION_STATE_PRIMARY) {
    // 远端主角色必须对应已定位的远端镜像。
    ceph_assert(!remote_image_id.empty());
    return true;
  }
  return false;
}

// 引导时据此区分关联源消失与普通查找失败，也用它判断能否继续回放降级操作。
template <typename I>
bool StateBuilder<I>::is_linked() const {
  // 本地为主或角色未知时，不能仅凭对端登记信息认定关联。
  if (local_promotion_state == librbd::mirror::PROMOTION_STATE_NON_PRIMARY) {
    // 必须先定位到具体的本地非主镜像。
    ceph_assert(!local_image_id.empty());
    // 日志模式比对主站点 UUID，快照模式检查远端是否登记了本端。
    return is_linked_impl();
  }
  return false;
}

// 关闭本地回放目标，完成后由派生类安排下一项清理。
template <typename I>
void StateBuilder<I>::close_local_image(Context* on_finish) {
  // 引导可能在打开本地镜像前失败，此时直接在当前调用栈继续收尾。
  if (local_image_ctx == nullptr) {
    on_finish->complete(0);
    return;
  }

  dout(10) << dendl;
  // 回调还会访问构建器，外层要等关闭通知后才能销毁它。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_close_local_image(r, on_finish);
    });
  // 传入成员地址，让请求在通知上层前清空本地句柄。
  auto request = image_replayer::CloseImageRequest<I>::create(
    &local_image_ctx, ctx);
  // 启动 ImageState 关闭，后续清理由回调接手。
  request->send();
}

// 本地关闭请求交还句柄后，把请求报告的结果传给关闭链。
template <typename I>
void StateBuilder<I>::handle_close_local_image(int r, Context* on_finish) {
  dout(10) << "r=" << r << dendl;

  // 后续阶段不能再通过构建器访问本地镜像。
  ceph_assert(local_image_ctx == nullptr);
  // 此处分支只看请求返回码，当前 CloseImageRequest 记录底层错误后仍回调零。
  if (r < 0) {
    derr << "failed to close local image for image " << global_image_id << ": "
         << cpp_strerror(r) << dendl;
  }

  // 日志模式接着关闭远端日志，快照模式接着关闭远端镜像。
  on_finish->complete(r);
}

// 日志模式在引导末尾即可关闭远端镜像，快照模式要留到停止时。
template <typename I>
void StateBuilder<I>::close_remote_image(Context* on_finish) {
  // 若引导时已经关闭，停止时再走到这里就直接完成。
  if (remote_image_ctx == nullptr) {
    on_finish->complete(0);
    return;
  }

  dout(10) << dendl;
  // 保存当前阶段的完成回调，待远端镜像关闭后再继续。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_close_remote_image(r, on_finish);
    });
  // 请求通过成员地址清空远端镜像指针，远端日志对象另行关闭。
  auto request = image_replayer::CloseImageRequest<I>::create(
    &remote_image_ctx, ctx);
  // 发起关闭后由请求负责通知并释放自身。
  request->send();
}

// 远端关闭结束后把控制权交回引导请求或停止流程。
template <typename I>
void StateBuilder<I>::handle_close_remote_image(int r, Context* on_finish) {
  dout(10) << "r=" << r << dendl;

  // 先确认请求已清空指针，后续停止流程才能跳过这个句柄。
  ceph_assert(remote_image_ctx == nullptr);
  // 当前请求已将底层关闭错误记入日志并返回零，这里只记录透传到本层的负值。
  if (r < 0) {
    derr << "failed to close remote image for image " << global_image_id << ": "
         << cpp_strerror(r) << dendl;
  }

  // 引导回调另用保存的引导结果完成，关闭成功不能覆盖之前的同步失败。
  on_finish->complete(r);
}

// 引导请求在锁内清空同步请求指针并销毁处理器，避免取消路径再访问已结束的同步。
template <typename I>
void StateBuilder<I>::destroy_sync_point_handler() {
  // 没有待释放的处理器时无需再次销毁。
  if (m_sync_point_handler == nullptr) {
    return;
  }

  dout(15) << dendl;
  // 通过处理器接口释放实例，已写入远端客户端记录的同步点仍然保留。
  m_sync_point_handler->destroy();
  // 清除所有权标记，供后续清理和析构检查。
  m_sync_point_handler = nullptr;
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::StateBuilder<librbd::ImageCtx>;
