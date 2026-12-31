// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/WorkQueue.h"
#include "cls/cephfs/cls_cephfs_client.h"
#include "include/stringify.h"
#include "aio_utils.h"
#include "InstanceWatcher.h"
#include "Types.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::InstanceWatcher " << __func__

using namespace std;

namespace cephfs {
namespace mirror {

namespace {

// 将客户端实例编号附到公共对象名后，供管理模块定向通知。
std::string instance_oid(const std::string &instance_id) {
  return CEPHFS_MIRROR_OBJECT + "." + instance_id;
}

} // anonymous namespace

// 让基类监听当前元数据池中本客户端专属的对象。
InstanceWatcher::InstanceWatcher(librados::IoCtx &ioctx,
                                 Listener &listener, ErrorListener &elistener, ContextWQ *work_queue)
  : Watcher(ioctx, instance_oid(stringify(ioctx.get_instance_id())), work_queue),
    m_ioctx(ioctx),
    m_listener(listener),
    m_elistener(elistener),
    m_work_queue(work_queue),
    m_lock(ceph::make_mutex("cephfs::mirror::instance_watcher")) {
}

// 异步注销和对象删除由显式关闭流程负责。
InstanceWatcher::~InstanceWatcher() {
}

// 建立一次性初始化回调，再启动实例对象创建。
void InstanceWatcher::init(Context *on_finish) {
  dout(20) << dendl;

  {
    // 与关闭请求串行登记回调，防止重复初始化覆盖等待者。
    std::scoped_lock locker(m_lock);
    ceph_assert(m_on_init_finish == nullptr);
    // 先向文件系统层报告初始化结果，再续办等待中的关闭。
    m_on_init_finish = new LambdaContext([this, on_finish](int r) {
                                           on_finish->complete(r);
                                           // 初始化期间若收到关闭请求，唤起保存的续办回调。
                                           if (m_on_shutdown_finish != nullptr) {
                                             m_on_shutdown_finish->complete(0);
                                           }
                                         });
  }

  // 释放互斥量后再进入需要同一把锁的创建流程。
  create_instance();
}

// 关闭时先撤销监听，再删除管理模块用来发送通知的对象。
void InstanceWatcher::shutdown(Context *on_finish) {
  dout(20) << dendl;

  {
    // 取锁检查初始化阶段，并确保只有一个待完成的关闭请求。
    std::scoped_lock locker(m_lock);
    ceph_assert(m_on_shutdown_finish == nullptr);
    // 创建或注册尚未结束时暂不提交注销。
    if (m_on_init_finish != nullptr) {
      dout(10) << ": delaying shutdown -- init in progress" << dendl;
      // 保存原始完成通知，等初始化回调触发后重新进入关闭流程。
      m_on_shutdown_finish = new LambdaContext([this, on_finish](int r) {
                                                 // 先腾出回调位置，使再次进入时能通过唯一性检查。
                                                 m_on_shutdown_finish = nullptr;
                                                 shutdown(on_finish);
                                               });
      return;
    }

    // 无在途初始化时直接保存最终关闭回调。
    m_on_shutdown_finish = on_finish;
  }

  // 锁外启动注销，以免在下一阶段重复持锁。
  unregister_watcher();
}

// 解析一次目录通知，按操作分发后发出空应答。
void InstanceWatcher::handle_notify(uint64_t notify_id, uint64_t handle,
                                    uint64_t notifier_id, bufferlist& bl) {
  dout(20) << dendl;

  std::string dir_path;
  std::string mode;
  // 未携带清理标志时按普通释放处理。
  bool purging = false;
  try {
    // 将通知载荷作为管理模块发送的 JSON 对象解析。
    JSONDecoder jd(bl);
    // 路径和操作类型是必需字段。
    JSONDecoder::decode_json("dir_path", dir_path, &jd.parser, true);
    JSONDecoder::decode_json("mode", mode, &jd.parser, true);
    // 允许旧通知省略清理标志。
    JSONDecoder::decode_json("purging", purging, &jd.parser, false);
  // 解码异常只记日志，之后仍按已经解析出的模式分发。
  } catch (const JSONDecoder::err &e) {
    derr << ": failed to decode notify json: " << e.what() << dendl;
  }

  dout(20) << ": notifier_id=" << notifier_id << ", dir_path=" << dir_path
           << ", mode=" << mode << ", purging=" << purging << dendl;

  // 接管目录时只传路径，重放进度由下游异步推进。
  if (mode == "acquire") {
    m_listener.acquire_directory(dir_path);
  // 释放时把是否清理持久化统计一并交给重放器。
  } else if (mode == "release") {
    m_listener.release_directory(dir_path, purging);
  // 未识别的操作不变更目录分配。
  } else {
    derr << ": unknown mode" << dendl;
  }

  bufferlist outbl;
  // 未知模式也走此应答路径，收到应答不能证明快照同步成功。
  acknowledge_notify(notify_id, handle, outbl);
}

// 记录基类重新监听结束后的异常，供定时任务判断是否重建。
void InstanceWatcher::handle_rewatch_complete(int r) {
  dout(5) << ": r=" << r << dendl;

  // 被隔离时走独立的重启等待时间。
  if (r == -EBLOCKLISTED) {
    dout(0) << ": client blocklisted" <<dendl;
    {
      // 与隔离状态的查询使用同一把锁。
      std::scoped_lock locker(m_lock);
      m_blocklisted = true;
    }
    // 释放监听器锁后把隔离时刻写到文件系统层。
    m_elistener.set_blocklisted_ts();
  // 实例对象已消失时将该监听器标为失败。
  } else if (r == -ENOENT) {
    derr << ": mirroring object deleted" << dendl;
    m_failed = true;
    // 记录普通失败的计时起点。
    m_elistener.set_failed_ts();
  // 其余负值若传到此处也按普通失败计时。
  } else if (r < 0) {
    derr << ": rewatch error: " << cpp_strerror(r) << dendl;
    m_failed = true;
    m_elistener.set_failed_ts();
  }
}

// 创建可供管理模块向本实例发送通知的对象。
void InstanceWatcher::create_instance() {
  dout(20) << dendl;

  // 持锁提交创建，完成回调取得同一把锁后才能交接初始化结果。
  std::scoped_lock locker(m_lock);
  librados::ObjectWriteOperation op;
  // 非排他创建允许复用已存在的同名对象。
  op.create(false);

  // 绑定对象创建的实际结果接收者。
  librados::AioCompletion *aio_comp =
    librados::Rados::aio_create_completion(
      this, &rados_callback<InstanceWatcher, &InstanceWatcher::handle_create_instance>);
  // 提交返回零只说明请求已受理。
  int r = m_ioctx.aio_operate(m_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放提交者的完成句柄引用，异步结果由回调接收。
  aio_comp->release();
}

// 依据创建结果选择直接报错或继续注册监听。
void InstanceWatcher::handle_create_instance(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_init_finish = nullptr;
  {
    // 锁内只在失败时取走初始化完成权。
    std::scoped_lock locker(m_lock);
    if (r < 0) {
      std::swap(on_init_finish, m_on_init_finish);
    }
  }

  // 锁外回报创建错误，避免进入监听注册。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
    return;
  }

  // 创建成功后保留原回调直到监听结果确定。
  register_watcher();
}

// 将基类的注册结果接回实例初始化流程。
void InstanceWatcher::register_watcher() {
  dout(20) << dendl;

  // 在锁内为当前注册绑定完成回调。
  std::scoped_lock locker(m_lock);
  Context *on_finish = new C_CallbackAdapter<
    InstanceWatcher, &InstanceWatcher::handle_register_watcher>(this);
  // 基类管理实际的监听句柄和注册状态。
  register_watch(on_finish);
}

// 成功交付初始化，失败改走对象删除流程。
void InstanceWatcher::handle_register_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_init_finish = nullptr;
  {
    std::scoped_lock locker(m_lock);
    // 只有注册成功才能在此取走初始化回调。
    if (r == 0) {
      std::swap(on_init_finish, m_on_init_finish);
    }
  }

  // 锁外通知上层可以继续注册公共对象监听。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
    return;
  }

  // 注册错误未另存，后续初始化回调收到的是删除操作的结果。
  remove_instance();
}

// 发起注销并把后续删除步骤移到工作队列。
void InstanceWatcher::unregister_watcher() {
  dout(20) << dendl;

  // 持锁绑定注销回调，实际完成通知需排队以避免重入此锁。
  std::scoped_lock locker(m_lock);
  Context *on_finish = new C_CallbackAdapter<
    InstanceWatcher, &InstanceWatcher::handle_unregister_watcher>(this);
  // 即使基类立即完成，适配器也会排队执行下一步。
  unregister_watch(new C_AsyncCallback<ContextWQ>(m_work_queue, on_finish));
}

// 只在注销成功后继续回收实例对象。
void InstanceWatcher::handle_unregister_watcher(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_shutdown_finish = nullptr;
  {
    std::scoped_lock locker(m_lock);
    // 注销失败时直接取走关闭回调，不提交对象删除。
    if (r < 0) {
      std::swap(on_shutdown_finish, m_on_shutdown_finish);
    }
  }

  // 锁外交付注销错误，保留实例对象。
  if (on_shutdown_finish != nullptr) {
    on_shutdown_finish->complete(r);
    return;
  }

  // 注销成功后由删除回调结束关闭。
  remove_instance();
}

// 异步删除本客户端专属对象，不触及公共镜像对象。
void InstanceWatcher::remove_instance() {
  dout(20) << dendl;

  // 与删除完成时提取回调的路径串行。
  std::scoped_lock locker(m_lock);
  librados::ObjectWriteOperation op;
  // 构造整对象删除操作。
  op.remove();

  // 将删除结果接回共用的收尾入口。
  librados::AioCompletion *aio_comp =
    librados::Rados::aio_create_completion(
      this, &rados_callback<InstanceWatcher, &InstanceWatcher::handle_remove_instance>);
  // 向元数据池提交删除，断言只检查提交结果。
  int r = m_ioctx.aio_operate(m_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 交还调用方引用，无需在此等待删除完成。
  aio_comp->release();
}

// 从注册回滚或正常停机路径收回待完成的通知。
void InstanceWatcher::handle_remove_instance(int r) {
  dout(20) << ": r=" << r << dendl;

  Context *on_init_finish = nullptr;
  Context *on_shutdown_finish = nullptr;
  {
    // 同时取走两个回调，避免初始化包装器再次触发同一关闭回调。
    std::scoped_lock locker(m_lock);
    std::swap(on_init_finish, m_on_init_finish);
    std::swap(on_shutdown_finish, m_on_shutdown_finish);
  }

  // 注册回滚时向初始化方传递删除结果。
  if (on_init_finish != nullptr) {
    on_init_finish->complete(r);
  }
  // 若仍有关闭等待者，在初始化通知之后交付结果。
  if (on_shutdown_finish != nullptr) {
    on_shutdown_finish->complete(r);
  }
}

} // namespace mirror
} // namespace cephfs
