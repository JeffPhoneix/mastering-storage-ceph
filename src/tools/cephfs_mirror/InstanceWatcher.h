// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_INSTANCE_WATCHER_H
#define CEPHFS_MIRROR_INSTANCE_WATCHER_H

#include <string_view>

#include "common/ceph_mutex.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "Watcher.h"
#include "Types.h"

class ContextWQ;

namespace cephfs {
namespace mirror {

// watch directory update notifications via per daemon rados
// object and invoke listener callback.

// 通过本客户端专属的对象接收目录分配和释放请求。
class InstanceWatcher : public Watcher {
public:
  // 文件系统镜像实现此接口，将路径变更传给各个重放器。
  struct Listener {
    // 支持通过接口销毁监听者。
    virtual ~Listener() {
    }

    // 路径视图借自本次通知，需要长期保存时应复制。
    virtual void acquire_directory(std::string_view dir_path) = 0;
    // 清理标志决定释放目录时是否移除持久化同步统计。
    virtual void release_directory(std::string_view dir_path, bool purging) = 0;
  };

  // 返回由文件系统镜像负责释放的实例监听器。
  static InstanceWatcher *create(librados::IoCtx &ioctx,
                                 Listener &listener, ErrorListener &elistener, ContextWQ *work_queue) {
    return new InstanceWatcher(ioctx, listener, elistener, work_queue);
  }

  // 用元数据池所属的客户端编号确定通知对象。
  InstanceWatcher(librados::IoCtx &ioctx, Listener &listener, ErrorListener &elistener, ContextWQ *work_queue);
  // 销毁前由关闭流程撤销监听。
  ~InstanceWatcher();

  // 异步创建实例对象并在其上注册监听。
  void init(Context *on_finish);
  // 撤销监听后删除实例对象，初始化在途时推迟关闭。
  void shutdown(Context *on_finish);

  // 解析目录命令，并用原通知编号和监听句柄应答。
  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist& bl) override;
  // 将重新注册的终止错误分类交给重启逻辑。
  void handle_rewatch_complete(int r) override;

  // 读取该实例客户端是否被集群隔离。
  bool is_blocklisted() {
    std::scoped_lock locker(m_lock);
    return m_blocklisted;
  }

  // 查询对象消失等普通失败标志。
  bool is_failed() {
    std::scoped_lock locker(m_lock);
    return m_failed;
  }

private:
  // 借用文件系统的元数据池上下文创建和删除对象。
  librados::IoCtx &m_ioctx;
  // 将目录请求传回所属文件系统。
  Listener &m_listener;
  // 在所属文件系统上记录隔离或失败时间。
  ErrorListener &m_elistener;
  // 注销回调通过此队列转交，避免同步重入。
  ContextWQ *m_work_queue;

  // 保护初始化和关闭回调的交接以及隔离标志。
  ceph::mutex m_lock;
  // 非空表示创建、注册或失败清理仍在进行。
  Context *m_on_init_finish = nullptr;
  // 初始化期间保存续办关闭的回调，正常关闭时保存最终通知。
  Context *m_on_shutdown_finish = nullptr;

  // 重新监听返回隔离错误后置位。
  bool m_blocklisted = false;
  // 查询时持锁，重新监听失败时直接写入此标志。
  bool m_failed = false;

  // 非排他创建以允许实例对象已经存在。
  void create_instance();
  // 创建成功继续注册，失败则直接结束初始化。
  void handle_create_instance(int r);

  // 在已创建的对象上发起监听。
  void register_watcher();
  // 注册失败先回收对象，成功直接通知上层。
  void handle_register_watcher(int r);

  // 注册回滚与正常关闭共用同一删除请求。
  void remove_instance();
  // 以删除结果完成尚未交付的回调。
  void handle_remove_instance(int r);

  // 经工作队列异步接收注销结果。
  void unregister_watcher();
  // 注销失败直接报告，成功才继续删除实例对象。
  void handle_unregister_watcher(int r);
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_INSTANCE_WATCHER_H
