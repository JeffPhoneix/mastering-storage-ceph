// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_WATCHER_REWATCH_REQUEST_H
#define CEPHFS_MIRROR_WATCHER_REWATCH_REQUEST_H

#include "common/ceph_mutex.h"
#include "include/int_types.h"
#include "include/rados/librados.hpp"

struct Context;

namespace cephfs {
namespace mirror {
namespace watcher {

// Rewatch an existing watch -- the watch can be in an operatioal
// or error state.

// 为同一个镜像对象重建一次监听，是否再试由 Watcher 根据完成结果决定。
class RewatchRequest {
public:

  // 只分配请求，调用方还需持写锁调用 send，完成后请求自行销毁。
  static RewatchRequest *create(librados::IoCtx &ioctx, const std::string &oid,
                                ceph::shared_mutex &watch_lock,
                                librados::WatchCtx2 *watch_ctx,
                                uint64_t *watch_handle, Context *on_finish) {
    return new RewatchRequest(ioctx, oid, watch_lock, watch_ctx, watch_handle,
                              on_finish);
  }

  // 调用方须让对象访问上下文、锁、监听回调和句柄存储在异步操作期间保持有效。
  RewatchRequest(librados::IoCtx &ioctx, const std::string &oid,
                 ceph::shared_mutex &watch_lock, librados::WatchCtx2 *watch_ctx,
                 uint64_t *watch_handle, Context *on_finish);

  // 在 Watcher 的写锁内启动，最终结果通过 on_finish 交回。
  void send();

private:
  // 借用原监听的 RADOS 上下文，注销和重新注册都通过它提交。
  librados::IoCtx& m_ioctx;
  // 保存对象名副本，旧监听注销完成后仍要用它定位注册目标。
  std::string m_oid;
  // 与 Watcher 共用这把锁，取走旧句柄和写回新句柄都需要独占访问。
  ceph::shared_mutex &m_lock;
  // 新监听沿用 Watcher 的通知和错误接收端。
  librados::WatchCtx2 *m_watch_ctx;
  // 指向 Watcher 的句柄字段，值为零表示当前没有可供注销的句柄。
  uint64_t *m_watch_handle;
  // 由 finish 完成一次，把本轮结果交给 Watcher 的状态机。
  Context *m_on_finish;

  // 暂存 librados 输出的句柄，注册结果确定前不写入共享字段。
  uint64_t m_rewatch_handle = 0;

  // 在锁内取走旧句柄，没有旧句柄时直接开始注册。
  void unwatch();
  // 注销回调只有在客户端被列入阻止名单时才提前结束本轮。
  void handle_unwatch(int r);

  // 向原对象异步注册监听，输出句柄由请求保管。
  void rewatch();
  // 在通知调用方前写回新句柄，注册失败则写回零。
  void handle_rewatch(int r);

  // 回传最终状态并释放请求，调用后不得再访问请求成员。
  void finish(int r);
};

} // namespace watcher
} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_WATCHER_REWATCH_REQUEST_H
