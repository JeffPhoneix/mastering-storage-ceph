// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/WorkQueue.h"
#include "include/stringify.h"
#include "msg/Messenger.h"
#include "aio_utils.h"
#include "MirrorWatcher.h"
#include "FSMirror.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::MirrorWatcher " << __func__

namespace cephfs {
namespace mirror {

// 选择公共镜像对象，使同一池中的实例都能收到探测通知。
MirrorWatcher::MirrorWatcher(librados::IoCtx &ioctx, FSMirror *fs_mirror,
                             ErrorListener &elistener, ContextWQ *work_queue)
  : Watcher(ioctx, CEPHFS_MIRROR_OBJECT, work_queue),
    m_ioctx(ioctx),
    m_fs_mirror(fs_mirror),
    m_elistener(elistener),
    m_work_queue(work_queue),
    m_lock(ceph::make_mutex("cephfs::mirror::mirror_watcher")),
    // 保存客户端编号，应答时还需要从所属镜像取得地址。
    m_instance_id(stringify(m_ioctx.get_instance_id())) {
}

// 公共对象由多个实例共享，析构不删除它。
MirrorWatcher::~MirrorWatcher() {
}

// 登记初始化完成通知后再向公共对象注册。
void MirrorWatcher::init(Context *on_finish) {
  dout(20) << dendl;

  {
    // 锁内检查唯一性，避免覆盖在途注册的回调。
    std::scoped_lock locker(m_lock);
    ceph_assert(m_on_init_finish == nullptr);
    // 包装上层通知，让初始化结果先于延期关闭送达。
    m_on_init_finish = new LambdaContext([this, on_finish](int r) {
                                           on_finish->complete(r);
                                           // 若注册期间请求过停机，在此重新启动关闭流程。
                                           if (m_on_shutdown_finish != nullptr) {
                                             m_on_shutdown_finish->complete(0);
                                           }
                                         });
  }

  // 在锁外进入需要重新取锁的注册步骤。
  register_watcher();
}

// 关闭流程需要等到初次注册有明确结果。
void MirrorWatcher::shutdown(Context *on_finish) {
  dout(20) << dendl;

  {
    // 和初始化共用互斥量，防止重复登记关闭通知。
    std::scoped_lock locker(m_lock);
    ceph_assert(m_on_shutdown_finish == nullptr);
    // 初始化未交付时只保存继续动作。
    if (m_on_init_finish != nullptr) {
      dout(10) << ": delaying shutdown -- init in progress" << dendl;
      m_on_shutdown_finish = new LambdaContext([this, on_finish](int r) {
                                                 // 重入前先清空临时回调，允许登记最终关闭通知。
                                                 m_on_shutdown_finish = nullptr;
                                                 shutdown(on_finish);
                                               });
      return;
    }

    // 正常注销的结果将直接交给此等待者。
    m_on_shutdown_finish = on_finish;
  }

  // 释放锁后发起基类注销。
  unregister_watcher();
}

// 管理模块通过应答中的地址识别可隔离的客户端。
void MirrorWatcher::handle_notify(uint64_t notify_id, uint64_t handle,
                                  uint64_t notifier_id, bufferlist& bl) {
  dout(20) << dendl;

  // 构造只含实例地址的应答，无需解析探测内容。
  JSONFormatter f;
  f.open_object_section("info");
  // 地址来自该文件系统连接本地集群时保存的地址串。
  encode_json("addr", m_fs_mirror->get_instance_addr(), &f);
  f.close_section();

  bufferlist outbl;
  // 将 JSON 写入应答缓冲区。
  f.flush(outbl);
  // 以本次通知编号和监听句柄匹配发起方的请求。
  acknowledge_notify(notify_id, handle, outbl);
}

// 将重新注册的终止错误转换成文件系统级重启信号。
void MirrorWatcher::handle_rewatch_complete(int r) {
  dout(5) << ": r=" << r << dendl;

  // 客户端被隔离时使用专门的隔离计时。
  if (r == -EBLOCKLISTED) {
    dout(0) << ": client blocklisted" <<dendl;
    {
      // 持锁发布隔离标志，供文件系统层查询。
      std::scoped_lock locker(m_lock);
      m_blocklisted = true;
    }
    // 在锁外通过错误监听者记录单调时钟值。
    m_elistener.set_blocklisted_ts();
  // 公共对象不存在时记录普通失败，等待上层决定是否重启。
  } else if (r == -ENOENT) {
    derr << ": mirroring object deleted" << dendl;
    m_failed = true;
    // 记录失败时刻供定时检查计算经过秒数。
    m_elistener.set_failed_ts();
  // 其他负值若由基类交付也使用普通失败间隔。
  } else if (r < 0) {
    derr << ": rewatch error: " << cpp_strerror(r) << dendl;
    m_failed = true;
    m_elistener.set_failed_ts();
  }
}

// 在共享对象上注册当前客户端的监听。
void MirrorWatcher::register_watcher() {
  dout(20) << dendl;

  // 持锁绑定本轮注册的结果接收者。
  std::scoped_lock locker(m_lock);
  Context *on_finish = new C_CallbackAdapter<
    MirrorWatcher, &MirrorWatcher::handle_register_watcher>(this);
  // 由基类管理监听状态和实际句柄。
  register_watch(on_finish);
}

// 初次注册无论成功失败都结束本层初始化。
void MirrorWatcher::handle_register_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_init_finish = nullptr;
  {
    // 锁内取走回调并清空在途标志。
    std::scoped_lock locker(m_lock);
    std::swap(on_init_finish, m_on_init_finish);
  }

  // 锁外交付结果，失败时文件系统层会撤销实例监听。
  on_init_finish->complete(r);
}

// 将注销结果转交工作队列，避免同步完成重入。
void MirrorWatcher::unregister_watcher() {
  dout(20) << dendl;

  // 在互斥量保护下构造注销后的收尾回调。
  std::scoped_lock locker(m_lock);
  Context *on_finish = new C_CallbackAdapter<
    MirrorWatcher, &MirrorWatcher::handle_unregister_watcher>(this);
  // 由基类撤销监听，异步适配器负责切换到队列。
  unregister_watch(new C_AsyncCallback<ContextWQ>(m_work_queue, on_finish));
}

// 注销返回后把关闭完成权还给文件系统层。
void MirrorWatcher::handle_unregister_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_shutdown_finish = nullptr;
  {
    // 锁内清空关闭槽，锁外才能安全调用上层。
    std::scoped_lock locker(m_lock);
    std::swap(on_shutdown_finish, m_on_shutdown_finish);
  }

  // 上层收到此结果后继续关闭实例监听。
  on_shutdown_finish->complete(r);
}

} // namespace mirror
} // namespace cephfs
