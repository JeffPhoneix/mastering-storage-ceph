// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_mutex.h"
#include "common/debug.h"
#include "common/errno.h"
#include "include/Context.h"
#include "include/rados.h" // for EBLOCKLISTED
#include "tools/cephfs_mirror/aio_utils.h"
#include "RewatchRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::watcher:RewatchRequest " << __func__

namespace cephfs {
namespace mirror {
namespace watcher {

// 复制监听目标名称，保留 Watcher 提供的共享状态和完成回调供两个异步阶段使用。
RewatchRequest::RewatchRequest(librados::IoCtx &ioctx, const std::string &oid,
                               ceph::shared_mutex &watch_lock,
                               librados::WatchCtx2 *watch_ctx,
                               uint64_t *watch_handle, Context *on_finish)
  : m_ioctx(ioctx), m_oid(oid), m_lock(watch_lock),
    m_watch_ctx(watch_ctx), m_watch_handle(watch_handle),
    m_on_finish(on_finish) {
}

// 从清理旧监听开始，沿用 Watcher::rewatch 调用时持有的写锁。
void RewatchRequest::send() {
  unwatch();
}

// 在发出注销请求前先从 Watcher 取走旧句柄。
void RewatchRequest::unwatch() {
  // 检查句柄和将其清零必须在同一次独占访问中完成。
  ceph_assert(ceph_mutex_is_wlocked(m_lock));
  // 上轮注册失败后句柄为零，重试时无需等待注销回调。
  if (*m_watch_handle == 0) {
    rewatch();
    return;
  }

  dout(10) << dendl;

  // 用零换出旧值，后续注销只使用局部副本，共享字段不再指向旧监听。
  uint64_t watch_handle = 0;
  std::swap(*m_watch_handle, watch_handle);

  // 将注销完成码转交给本请求的 handle_unwatch，由它决定是否继续。
  librados::AioCompletion *aio_comp =
    librados::Rados::aio_create_completion(
      this, &rados_callback<RewatchRequest, &RewatchRequest::handle_unwatch>);
  // 按旧句柄异步注销，提交后由调用方退出持锁区。
  int r = m_ioctx.aio_unwatch(watch_handle, aio_comp);
  // 这里只断言提交成功，注销结果要等回调。
  ceph_assert(r == 0);
  // 释放提交方持有的完成对象引用，异步操作仍可回调本请求。
  aio_comp->release();
}

// 根据旧监听的注销结果决定本轮能否继续注册。
void RewatchRequest::handle_unwatch(int r) {
  dout(20) << ": r=" << r << dendl;

  // 客户端已被集群隔离，保留清零后的共享句柄并直接上报隔离错误。
  if (r == -EBLOCKLISTED) {
    derr << ": client blocklisted" << dendl;
    finish(r);
    return;
  // 其他注销错误只记日志，不恢复旧句柄，也不阻止新监听注册。
  } else if (r < 0) {
    derr << ": failed to unwatch: " << cpp_strerror(r) << dendl;
  }

  // 进入注册阶段后，本轮向上返回的是新监听的注册结果。
  rewatch();
}

// 无论从零句柄分支还是注销回调进入，都只让 librados 写请求私有的句柄。
void RewatchRequest::rewatch() {
  dout(20) << dendl;

  // 将注册完成码交给 handle_rewatch，届时再决定是否发布句柄。
  librados::AioCompletion *aio_comp =
    librados::Rados::aio_create_completion(
      this, &rados_callback<RewatchRequest, &RewatchRequest::handle_rewatch>);
  // 重新监听原对象，让通知和监听错误继续送达原 WatchCtx。
  int r = m_ioctx.aio_watch(m_oid, aio_comp, &m_rewatch_handle, m_watch_ctx);
  // 提交失败会触发断言，异步注册失败才由回调上报。
  ceph_assert(r == 0);
  // 交还本地完成对象引用，请求本身仍须存活到注册回调收尾。
  aio_comp->release();
}

// 先更新 Watcher 可见的句柄，再让它处理本轮结果。
void RewatchRequest::handle_rewatch(int r) {
  dout(20) << ": r=" << r << dendl;

  // 注册失败时即使输出参数已有值，也不能把它当作有效监听句柄。
  if (r < 0) {
    derr << ": failed to watch object: " << cpp_strerror(r) << dendl;
    m_rewatch_handle = 0;
  }

  {
    // 回调重新独占 Watcher 的锁，与注销路径对共享句柄的访问互斥。
    std::unique_lock locker(m_lock);
    // 成功时留下新句柄供以后注销，失败时让下一轮跳过注销。
    *m_watch_handle = m_rewatch_handle;
  }

  // Watcher::handle_rewatch 会再次获取同一把锁，必须先解锁再通知。
  finish(r);
}

// 注销遇到隔离错误和注册完成都从这里结束请求。
void RewatchRequest::finish(int r) {
  dout(20) << ": r=" << r << dendl;
  // 同步进入 Watcher 的完成处理，它可能立即发起下一轮请求。
  m_on_finish->complete(r);
  // 回调返回后释放本轮请求，借用的 Watcher 成员仍由调用方管理。
  delete this;
}

} // namespace watcher
} // namespace mirror
} // namespace cephfs
