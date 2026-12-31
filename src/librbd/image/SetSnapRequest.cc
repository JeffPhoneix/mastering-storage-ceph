// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/SetSnapRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/image/RefreshParentRequest.h"
#include "librbd/io/ImageDispatcherInterface.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::SetSnapRequest: "

namespace librbd {
namespace image {

using util::create_context_callback;

// 先记录目标版本，资源随异步阶段按需取得。
template <typename I>
SetSnapRequest<I>::SetSnapRequest(I &image_ctx, uint64_t snap_id,
                                  Context *on_finish)
  : m_image_ctx(image_ctx), m_snap_id(snap_id), m_on_finish(on_finish),
    m_exclusive_lock(nullptr), m_object_map(nullptr), m_refresh_parent(nullptr),
    m_writes_blocked(false) {
}

// 切换结束后释放仍由请求持有的引用。
template <typename I>
SetSnapRequest<I>::~SetSnapRequest() {
  // 析构不会代为解除阻塞，各出口必须先配平。
  ceph_assert(!m_writes_blocked);
  // 父请求由切换流程持有到最后一次回调结束。
  delete m_refresh_parent;
  // 交换后这里可能持有旧视图的对象映射。
  if (m_object_map) {
    m_object_map->put();
  }
  // 关闭后的旧锁或尚未安装的新锁都由请求释放引用。
  if (m_exclusive_lock) {
    m_exclusive_lock->put();
  }
}

// 根据目标版本选择进入快照或返回 HEAD 的准备流程。
template <typename I>
void SetSnapRequest<I>::send() {
  // HEAD 可能恢复写入能力，先检查是否需要安装锁管理器。
  if (m_snap_id == CEPH_NOSNAP) {
    send_init_exclusive_lock();
  } else {
    // 快照切换必须等旧视图的在途写排空。
    send_block_writes();
  }
}

// 为 HEAD 准备独占锁管理器，初始化本身不代表已取得锁。
template <typename I>
void SetSnapRequest<I>::send_init_exclusive_lock() {
  {
    // 共享镜像锁下同时观察已安装的锁和当前版本。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    // 已有管理器意味着当前就是 HEAD，无需再次切换。
    if (m_image_ctx.exclusive_lock != nullptr) {
      ceph_assert(m_image_ctx.snap_id == CEPH_NOSNAP);
      // 此分支没有后继回调，由请求直接完成。
      send_complete();
      return;
    }
  }

  // 只读打开或未启用独占锁时仍须切换父镜像和读版本。
  if (m_image_ctx.read_only ||
      !m_image_ctx.test_features(RBD_FEATURE_EXCLUSIVE_LOCK)) {
    int r = 0;
    // 非空表示父检查已同步走到终点，此快捷路径固定以成功完成。
    if (send_refresh_parent(&r) != nullptr) {
      send_complete();
    }
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << dendl;

  // 先私有地构造管理器，等应用目标视图时才安装。
  m_exclusive_lock = ExclusiveLock<I>::create(m_image_ctx);

  using klass = SetSnapRequest<I>;
  // 将初始化结果交给状态回调，避免提前切换读版本。
  Context *ctx = create_context_callback<
    klass, &klass::handle_init_exclusive_lock>(this);

  // 共享持有所有权锁发起初始化，返回后不持锁等待。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  m_exclusive_lock->init(m_image_ctx.features, ctx);
}

// 根据锁管理器准备结果决定是否继续切换。
template <typename I>
Context *SetSnapRequest<I>::handle_init_exclusive_lock(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 初始化失败时保留旧视图，由析构释放候选锁。
  if (*result < 0) {
    lderr(cct) << "failed to initialize exclusive lock: "
               << cpp_strerror(*result) << dendl;
    finalize();
    return m_on_finish;
  }
  // 锁已准备好，下一步核对 HEAD 的父关系。
  return send_refresh_parent(result);
}

// 通过镜像调度器暂停写入并等待已有写完成刷新。
template <typename I>
void SetSnapRequest<I>::send_block_writes() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << dendl;

  // 先记下解除义务，阻塞回调报错也必须撤销计数。
  m_writes_blocked = true;

  using klass = SetSnapRequest<I>;
  // 回调收到排空结果后才允许检查快照并关闭旧锁。
  Context *ctx = create_context_callback<
    klass, &klass::handle_block_writes>(this);

  // 在所有权锁保护下登记阻塞，调度器内部另行统计在途写。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  m_image_ctx.io_image_dispatcher->block_writes(ctx);
}

template <typename I>
// 写阻塞回调是关闭 HEAD 锁之前的最后一次目标检查。
Context *SetSnapRequest<I>::handle_block_writes(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 排空失败就恢复调度并把错误交还镜像状态机。
  if (*result < 0) {
    lderr(cct) << "failed to block writes: " << cpp_strerror(*result)
               << dendl;
    finalize();
    return m_on_finish;
  }

  {
    // 等待期间目标可能消失，在共享镜像锁下重新查表。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    auto it = m_image_ctx.snap_info.find(m_snap_id);
    // 缺失时不关闭现有管理器，避免为不存在的快照改变锁状态。
    if (it == m_image_ctx.snap_info.end()) {
      ldout(cct, 5) << "failed to locate snapshot '" << m_snap_id << "'"
                    << dendl;

      // 把成功的阻塞结果改为目标不存在，并配平阻塞。
      *result = -ENOENT;
      finalize();
      return m_on_finish;
    }
  }

  // 离开镜像锁后才能让关锁流程修改镜像资源。
  return send_shut_down_exclusive_lock(result);
}

// 取出原视图的锁指针，关闭工作在镜像锁之外进行。
template <typename I>
Context *SetSnapRequest<I>::send_shut_down_exclusive_lock(int *result) {
  {
    // 与安装管理器的写侧互斥，读取当前实例。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    m_exclusive_lock = m_image_ctx.exclusive_lock;
  }

  // 从其他快照切入等路径可能没有锁，直接检查父关系。
  if (m_exclusive_lock == nullptr) {
    return send_refresh_parent(result);
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << dendl;

  using klass = SetSnapRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_shut_down_exclusive_lock>(this);
  // 关闭流程负责从镜像摘下锁，当前请求保留指针等待释放引用。
  m_exclusive_lock->shut_down(ctx);
  // 后续由关闭回调推进，此时不能完成上层请求。
  return nullptr;
}

// 旧锁关闭成功才准备快照的父镜像。
template <typename I>
Context *SetSnapRequest<I>::handle_shut_down_exclusive_lock(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 关锁错误终止切换，解除写阻塞但不重建锁。
  if (*result < 0) {
    lderr(cct) << "failed to shut down exclusive lock: "
               << cpp_strerror(*result) << dendl;
    finalize();
    return m_on_finish;
  }

  // 写仍被阻塞，继续准备目标的读依赖。
  return send_refresh_parent(result);
}

// 按目标版本寻找父信息，决定是否需要异步打开或关闭父镜像。
template <typename I>
Context *SetSnapRequest<I>::send_refresh_parent(int *result) {
  CephContext *cct = m_image_ctx.cct;

  ParentImageInfo parent_md;
  bool refresh_parent;
  {
    // 共享持锁复制父信息，避免锁外继续使用快照表内部地址。
    std::shared_lock image_locker{m_image_ctx.image_lock};

    // HEAD 取镜像父信息，快照则查指定编号对应的记录。
    const auto parent_info = m_image_ctx.get_parent_info(m_snap_id);
    // 空指针意味着找不到版本，无父镜像的有效记录仍可继续。
    if (parent_info == nullptr) {
      *result = -ENOENT;
      lderr(cct) << "failed to retrieve snapshot parent info" << dendl;
      finalize();
      return m_on_finish;
    }

    // 保存值副本，并把迁移源一并纳入父关系判断。
    parent_md = *parent_info;
    refresh_parent = RefreshParentRequest<I>::is_refresh_required(
        m_image_ctx, parent_md, m_image_ctx.migration_info);
  }

  // 父关系不变就无需等待子请求。
  if (!refresh_parent) {
    // HEAD 的对象映射留待实际取得独占锁时加载。
    if (m_snap_id == CEPH_NOSNAP) {
      // object map is loaded when exclusive lock is acquired
      // 在本次回调内同步切换并完成，返回值交由外层传递。
      *result = apply();
      finalize();
      return m_on_finish;
    } else {
      // load snapshot object map
      // 快照不依靠后续取锁，需在此准备它自己的对象映射。
      return send_open_object_map(result);
    }
  }

  ldout(cct, 10) << __func__ << dendl;

  using klass = SetSnapRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_refresh_parent>(this);
  // 创建父请求暂存候选父镜像，当前视图仍使用旧父镜像。
  m_refresh_parent = RefreshParentRequest<I>::create(m_image_ctx, parent_md,
                                                     m_image_ctx.migration_info,
                                                     ctx);
  // 交由父请求回调续接，暂不解除写阻塞。
  m_refresh_parent->send();
  return nullptr;
}

// 在父镜像准备完成后选择目标版本所需的剩余步骤。
template <typename I>
Context *SetSnapRequest<I>::handle_refresh_parent(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 准备失败则结束切换，不交换当前父指针。
  if (*result < 0) {
    lderr(cct) << "failed to refresh snapshot parent: " << cpp_strerror(*result)
               << dendl;
    finalize();
    return m_on_finish;
  }

  // 返回 HEAD 时直接发布准备好的锁和父关系。
  if (m_snap_id == CEPH_NOSNAP) {
    // object map is loaded when exclusive lock is acquired
    *result = apply();
    // 发布失败先配平阻塞，再将错误交回上层。
    if (*result < 0) {
      finalize();
      return m_on_finish;
    }

    // 成功交换后再清理旧父镜像。
    return send_finalize_refresh_parent(result);
  } else {
    // load snapshot object map
    // 切入快照还需等待与该编号匹配的对象映射。
    return send_open_object_map(result);
  }
}

// 根据镜像特性决定是否为快照加载对象映射。
template <typename I>
Context *SetSnapRequest<I>::send_open_object_map(int *result) {
  // 未启用映射时以空候选替换旧映射。
  if (!m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP)) {
    *result = apply();
    // 切换读版本失败时不能继续正常的父镜像收尾路径。
    if (*result < 0) {
      finalize();
      return m_on_finish;
    }

    // 视图已应用，父请求若存在则负责清理旧父。
    return send_finalize_refresh_parent(result);
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << dendl;

  using klass = SetSnapRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_open_object_map>(this);
  // 用目标编号创建映射，不能沿用 HEAD 的对象存在状态。
  m_object_map = ObjectMap<I>::create(m_image_ctx, m_snap_id);
  // 映射加载完成前保留原视图和写阻塞。
  m_object_map->open(ctx);
  return nullptr;
}

// 映射打开失败允许降级，切换本身仍可能成功。
template <typename I>
Context *SetSnapRequest<I>::handle_open_object_map(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << ": r=" << *result << dendl;

  // 丢弃不可用的映射，防止应用时安装失败对象。
  if (*result < 0) {
    lderr(cct) << "failed to open object map: " << cpp_strerror(*result)
               << dendl;
    m_object_map->put();
    m_object_map = nullptr;
  }

  // 以视图切换结果覆盖打开映射的错误。
  *result = apply();
  // 若快照已无法设置，解除阻塞并返回设置错误。
  if (*result < 0) {
    finalize();
    return m_on_finish;
  }

  // 即使未加载映射，也要完成可能存在的父镜像替换。
  return send_finalize_refresh_parent(result);
}

// 在锁外清理旧父镜像，等待期间保持本次写阻塞。
template <typename I>
Context *SetSnapRequest<I>::send_finalize_refresh_parent(int *result) {
  // 没有父请求就可以直接解除阻塞并结束。
  if (m_refresh_parent == nullptr) {
    finalize();
    return m_on_finish;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  using klass = SetSnapRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_finalize_refresh_parent>(this);
  // 若换出了旧父镜像，子请求关闭它后还会重置对象存在性缓存。
  m_refresh_parent->finalize(ctx);
  return nullptr;
}

// 父请求完成后再放行等待中的写入。
template <typename I>
Context *SetSnapRequest<I>::handle_finalize_refresh_parent(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 此处只记录子请求返回的错误，不回滚已发布的读视图。
  if (*result < 0) {
    lderr(cct) << "failed to close parent image: " << cpp_strerror(*result)
               << dendl;
  }
  // 解除本次阻塞，适配器随后用当前结果通知调用方。
  finalize();
  return m_on_finish;
}

// 将锁管理器、读版本、父镜像和对象映射作为同一次视图切换发布。
template <typename I>
int SetSnapRequest<I>::apply() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << __func__ << dendl;

  // 同时独占所有权锁和镜像锁，防止调度侧观察到新版本配旧资源。
  std::scoped_lock locker{m_image_ctx.owner_lock, m_image_ctx.image_lock};
  // 切入快照前必须已摘下 HEAD 的独占锁管理器。
  if (m_snap_id != CEPH_NOSNAP) {
    ceph_assert(m_image_ctx.exclusive_lock == nullptr);
    // 再次按编号查表并设置数据池读快照，重建数据读上下文。
    int r = m_image_ctx.snap_set(m_snap_id);
    // 目标消失时直接返回，尚未交换父镜像或映射。
    if (r < 0) {
      return r;
    }
  } else {
    // 将准备好的管理器交给 HEAD，未启用时可为空。
    std::swap(m_image_ctx.exclusive_lock, m_exclusive_lock);
    // 清除快照身份并让后续数据读取使用 HEAD。
    m_image_ctx.snap_unset();
  }

  // 仅在父关系需要变化时交换父句柄。
  if (m_refresh_parent != nullptr) {
    m_refresh_parent->apply();
  }

  // 安装目标映射，换出的旧引用留给本请求析构。
  std::swap(m_object_map, m_image_ctx.object_map);
  return 0;
}

// 归还本次阻塞计数，其他请求仍可能保持写阻塞。
template <typename I>
void SetSnapRequest<I>::finalize() {
  // 返回 HEAD 等未登记阻塞的路径不能减少别人的计数。
  if (m_writes_blocked) {
    // 调度器在最后一个阻塞者退出时才恢复等待的写。
    m_image_ctx.io_image_dispatcher->unblock_writes();
    // 清除标记，避免重复解除并满足析构约束。
    m_writes_blocked = false;
  }
}

// 不经过状态回调适配器时自行完成并销毁请求。
template <typename I>
void SetSnapRequest<I>::send_complete() {
  // 在通知上层前先完成写阻塞清理。
  finalize();
  // 快捷出口固定传零，不读取父检查使用的局部结果。
  m_on_finish->complete(0);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::SetSnapRequest<librbd::ImageCtx>;
