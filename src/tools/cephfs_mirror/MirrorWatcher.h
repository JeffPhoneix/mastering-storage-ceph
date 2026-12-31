// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_MIRROR_WATCHER_H
#define CEPHFS_MIRROR_MIRROR_WATCHER_H

#include <string_view>

#include "common/ceph_mutex.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "Watcher.h"
#include "Types.h"

class ContextWQ;
class Messenger;

namespace cephfs {
namespace mirror {

class FSMirror;

// watch for notifications via cephfs_mirror object (in metadata
// pool). this is used sending keepalived with keepalive payload
// being the rados instance address (used by the manager module
// to blocklist when needed).

// 在元数据池公共对象上响应管理模块的存活探测。
class MirrorWatcher : public Watcher {
public:
  // 将监听器的释放责任交给创建它的文件系统镜像。
  static MirrorWatcher *create(librados::IoCtx &ioctx, FSMirror *fs_mirror,
                               ErrorListener &elistener, ContextWQ *work_queue) {
    return new MirrorWatcher(ioctx, fs_mirror, elistener, work_queue);
  }

  // 借用文件系统对象取得应答地址，共用其错误计时入口。
  MirrorWatcher(librados::IoCtx &ioctx, FSMirror *fs_mirror, ErrorListener &elistener,
                ContextWQ *work_queue);
  // 析构本身不发起异步注销。
  ~MirrorWatcher();

  // 注册公共监听并把结果交给调用者。
  void init(Context *on_finish);
  // 初始化尚未返回时延后注销。
  void shutdown(Context *on_finish);

  // 用本地集群客户端地址应答同一条通知。
  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist& bl) override;
  // 将重新监听失败区分为隔离和普通错误。
  void handle_rewatch_complete(int r) override;

  // 供文件系统层汇总两类监听器的隔离状态。
  bool is_blocklisted() {
    std::scoped_lock locker(m_lock);
    return m_blocklisted;
  }

  // 查询公共对象的监听是否已报告普通失败。
  bool is_failed() {
    std::scoped_lock locker(m_lock);
    return m_failed;
  }

private:
  // 借用元数据池上下文取得客户端实例编号。
  librados::IoCtx &m_ioctx;
  // 所属镜像保存管理模块执行隔离所需的地址。
  FSMirror *m_fs_mirror;
  // 把异常时间记录到所属文件系统上。
  ErrorListener &m_elistener;
  // 用于异步交付注销结果。
  ContextWQ *m_work_queue;

  // 保护回调登记和提取，并串行化隔离标志的读写。
  ceph::mutex m_lock;
  // 缓存客户端编号文本，探测应答另取地址。
  std::string m_instance_id;

  // 从注册开始保留到基类返回结果。
  Context *m_on_init_finish = nullptr;
  // 暂存延迟关闭的继续动作或最终关闭通知。
  Context *m_on_shutdown_finish = nullptr;

  // 隔离事件触发单独的重启计时。
  bool m_blocklisted = false;
  // 普通错误标记在重监听回调中直接写入。
  bool m_failed = false;

  // 借助基类在公共对象上建立监听。
  void register_watcher();
  // 将注册结果原样传给初始化方。
  void handle_register_watcher(int r);

  // 仅注销本客户端的监听，保留共享对象。
  void unregister_watcher();
  // 在工作队列上结束关闭请求。
  void handle_unregister_watcher(int r);
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_MIRROR_WATCHER_H
