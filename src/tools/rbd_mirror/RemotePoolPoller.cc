// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "RemotePoolPoller.h"
#include "include/ceph_assert.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/Types.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::RemotePoolPoller: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {

// 从本轮收尾起再等三十秒，远端请求耗时另计。
static const double POLL_INTERVAL_SECONDS = 30;

using librbd::util::create_rados_callback;

// 析构时检查定时器不再持有捕获本实例的事件。
template <typename I>
RemotePoolPoller<I>::~RemotePoolPoller() {
  ceph_assert(m_timer_task == nullptr);
}

// 保存唯一的初始化回调，从远端池身份读取开始首轮探测。
template <typename I>
void RemotePoolPoller<I>::init(Context* on_finish) {
  dout(10) << dendl;

  // 只允许尚未进入周期轮询的实例开始初始化。
  ceph_assert(m_state == STATE_INITIALIZING);
  // 禁止重复启动覆盖仍在等待的回调。
  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;

  // 首轮直接发起读取，无需等待定时器。
  get_mirror_uuid();
}

// 按任务是否已触发选择立即取消或等待本轮结束。
template <typename I>
void RemotePoolPoller<I>::shut_down(Context* on_finish) {
  dout(10) << dendl;

  // 与定时器触发和本轮续排互斥，避免取消已经交给工作队列的任务。
  std::unique_lock locker(m_threads->timer_lock);
  // 池重放器先等初始化成功，失败时直接释放轮询器。
  ceph_assert(m_state == STATE_POLLING);
  // 先禁止续排，即使在途请求稍后成功也不会启动下一轮。
  m_state = STATE_SHUTTING_DOWN;

  // 事件为空也包括任务已入工作队列但尚未发出读取的窗口。
  if (m_timer_task == nullptr) {
    // currently executing a poll
    // 初始化回调应已交还，留下关闭回调供本轮收尾完成。
    ceph_assert(m_on_finish == nullptr);
    m_on_finish = on_finish;
    return;
  }

  // 事件尚未触发，取消后不会再从定时器进入本实例。
  m_threads->timer->cancel_event(m_timer_task);
  m_timer_task = nullptr;
  // 关闭结果交给工作队列，避免在持锁路径直接调用外部代码。
  m_threads->work_queue->queue(on_finish, 0);
}

// 构造一次针对远端池镜像对象的异步只读请求。
template <typename I>
void RemotePoolPoller<I>::get_mirror_uuid() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 把读取池镜像 UUID 的对象类方法加入本次操作。
  librbd::cls_client::mirror_uuid_get_start(&op);

  // 将远端执行结果交给解码回调，提交返回值只反映能否发出请求。
  auto aio_comp = create_rados_callback<
    RemotePoolPoller<I>, &RemotePoolPoller<I>::handle_get_mirror_uuid>(this);
  // 清除上一轮可能留下的对等端列表响应。
  m_out_bl.clear();
  // 远端返回的编码结果写入成员缓冲区，供回调读取。
  int r = m_remote_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op, &m_out_bl);
  // 提交失败触发断言，异步读取错误由回调处理。
  ceph_assert(r == 0);
  // 释放提交方的完成对象引用，实际完成仍由 librados 通知。
  aio_comp->release();
}

// 区分首次无法建立远端身份和运行期间暂时读不到身份。
template <typename I>
void RemotePoolPoller<I>::handle_get_mirror_uuid(int r) {
  dout(10) << "r=" << r << dendl;
  std::string remote_mirror_uuid;
  // 远端执行成功才尝试解析，解码错误也参与后续失败判断。
  if (r >= 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_uuid_get_finish(&it, &remote_mirror_uuid);
    // 空字符串不能标识远端池，按标识缺失处理。
    if (r >= 0 && remote_mirror_uuid.empty()) {
      r = -ENOENT;
    }
  }

  // 读取和解码失败都清空缓存，缺失与其他错误仅日志级别不同。
  if (r < 0) {
    if (r == -ENOENT) {
      dout(5) << "remote mirror uuid missing" << dendl;
    } else {
      derr << "failed to retrieve remote mirror uuid: " << cpp_strerror(r)
           << dendl;
    }

    // 此处清空不置变化标记，后面若仍与空串比较相等就不会单独通知。
    m_remote_pool_meta.mirror_uuid = "";
  }

  // if we have the mirror uuid, we will poll until shut down
  // 仅首次探测要求取得有效 UUID 才能继续。
  if (m_state == STATE_INITIALIZING) {
    // 初始化错误经统一收尾原样返回，尚未进入轮询态所以不安排重试。
    if (r < 0) {
      schedule_task(r);
      return;
    }

    // 首次成功先允许续排，初始化回调留到对等端探测结束。
    m_state = STATE_POLLING;
  }

  dout(10) << "remote_mirror_uuid=" << remote_mirror_uuid << dendl;
  // 与缓存比较，恢复读到原 UUID 时也可能因缓存已清空而判为变化。
  if (m_remote_pool_meta.mirror_uuid != remote_mirror_uuid) {
    m_remote_pool_meta.mirror_uuid = remote_mirror_uuid;
    // 暂缓通知，让本轮对等端标识与池标识一起交付。
    m_updated = true;
  }

  // 已进入轮询后，即使本轮读取失败也继续尝试刷新远端登记。
  mirror_peer_ping();
}

// 通过远端写操作报告本地身份，供快照镜像识别接收方。
template <typename I>
void RemotePoolPoller<I>::mirror_peer_ping() {
  dout(10) << dendl;

  librados::ObjectWriteOperation op;
  // 传入本地站点和本地池 UUID，远端据此识别向谁发送数据。
  librbd::cls_client::mirror_peer_ping(&op, m_site_name, m_local_mirror_uuid);

  // 写入结果决定是否还需要查询远端列表。
  auto aio_comp = create_rados_callback<
    RemotePoolPoller<I>, &RemotePoolPoller<I>::handle_mirror_peer_ping>(this);
  // 向远端镜像对象提交登记请求，不涉及镜像数据写入。
  int r = m_remote_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op);
  // 断言提交成功后释放调用方引用，等待异步结果。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 区分旧版对象类不支持探测与单次登记失败。
template <typename I>
void RemotePoolPoller<I>::handle_mirror_peer_ping(int r) {
  dout(10) << "r=" << r << dendl;

  // 远端不支持此方法时跳过列表，保留当前缓存中的对等端标识。
  if (r == -EOPNOTSUPP) {
    // older OSD that doesn't support snapshot-based mirroring, so no need
    // to query remote peers
    dout(10) << "remote peer does not support snapshot-based mirroring"
             << dendl;
    // 仍交付池身份变化并安排收尾，兼容无需快照对等端标识的路径。
    notify_listener();
    return;
  // 其他错误不阻断查询，先前登记的记录仍可能存在。
  } else if (r < 0) {
    // we can still see if we can perform a peer list and find ourselves
    derr << "failed to ping remote mirror peer: " << cpp_strerror(r) << dendl;
  }

  // 尝试从远端表中找出分配给本端的对等端 UUID。
  mirror_peer_list();
}

// 读取远端当前的全部对等端记录。
template <typename I>
void RemotePoolPoller<I>::mirror_peer_list() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 把列表查询编码进读操作，结果将在回调中解码。
  librbd::cls_client::mirror_peer_list_start(&op);

  // 指定列表专用回调，避免将响应按池 UUID 解析。
  auto aio_comp = create_rados_callback<
    RemotePoolPoller<I>, &RemotePoolPoller<I>::handle_mirror_peer_list>(this);
  // 上一次池标识已解析完毕，可复用同一缓冲区。
  m_out_bl.clear();
  // 在发出登记请求的同一远端池查询记录。
  int r = m_remote_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op, &m_out_bl);
  // 这里只检查提交状态并释放提交方引用。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 从远端能够向本地发送数据的记录中挑选最佳匹配。
template <typename I>
void RemotePoolPoller<I>::handle_mirror_peer_list(int r) {
  dout(10) << "r=" << r << dendl;

  std::vector<cls::rbd::MirrorPeer> peers;
  // 只有列表调用成功才解码，失败时继续用现有结果进行匹配。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_peer_list_finish(&iter, &peers);
  }

  // 查询或解码报错只记录日志，不把该错误传给初始化回调。
  if (r < 0) {
    derr << "failed to retrieve mirror peers: " << cpp_strerror(r) << dendl;
  }

  cls::rbd::MirrorPeer* matched_peer = nullptr;
  // 遍历候选时保留最近的同名项，直到命中精确标识。
  for (auto& peer : peers) {
    // 方向以远端为准，只接收的记录不能向本地发送快照。
    if (peer.mirror_peer_direction == cls::rbd::MIRROR_PEER_DIRECTION_RX) {
      continue;
    }

    // 本地池镜像 UUID 一致即可确定身份，不要求站点名也一致。
    if (peer.mirror_uuid == m_local_mirror_uuid) {
      matched_peer = &peer;
      break;
    // 同名仅作备选，后续精确命中可替换它。
    } else if (peer.site_name == m_site_name) {
      // keep searching in case we hit an exact match by fsid
      matched_peer = &peer;
    }
  }

  // older OSDs don't support peer ping so we might fail to find a match,
  // which will prevent snapshot mirroring from functioning
  std::string remote_mirror_peer_uuid;
  // 无匹配时保持空串，有匹配时取记录自身的 UUID。
  if (matched_peer != nullptr) {
    remote_mirror_peer_uuid = matched_peer->uuid;
  }

  dout(10) << "remote_mirror_peer_uuid=" << remote_mirror_peer_uuid << dendl;
  // 原记录消失也算变化，空串会替换此前缓存的对等端标识。
  if (m_remote_pool_meta.mirror_peer_uuid != remote_mirror_peer_uuid) {
    m_remote_pool_meta.mirror_peer_uuid = remote_mirror_peer_uuid;
    m_updated = true;
  }

  // 列表阶段结束后直接通知，本轮不会再次读取池 UUID。
  notify_listener();
}

// 合并两种标识的变化，每轮至多同步通知一次。
template <typename I>
void RemotePoolPoller<I>::notify_listener() {
  bool updated = false;
  // 先取走变化标记并清零，避免下一轮重复报告。
  std::swap(updated, m_updated);
  // 两个标识均未触发更新时只安排下一轮。
  if (updated) {
    dout(10) << dendl;
    // 池重放器启动时复制元数据，已有领导权监听器时则请求停止。
    m_listener.handle_updated(m_remote_pool_meta);
  }

  // 到达通知阶段就以成功收尾，即使之前无法取得对等端列表。
  schedule_task(0);
}

// 汇合首轮失败、常规轮询和等待在途操作的关闭路径。
template <typename I>
void RemotePoolPoller<I>::schedule_task(int r) {
  // 与关闭请求共用定时器锁，检查状态和挂入事件之间不能插入取消。
  std::unique_lock locker{m_threads->timer_lock};

  // 初始化失败或关闭中都不得安装下一轮事件。
  if (m_state == STATE_POLLING) {
    dout(10) << dendl;

    // 一轮只允许有一个待触发事件，避免并行复用响应缓冲区。
    ceph_assert(m_timer_task == nullptr);
    m_timer_task = new LambdaContext([this](int) {
      // 定时器触发后由专门入口接管事件指针。
      handle_task();
    });

    // 从当前收尾时刻起计算间隔，避免前后两次探测重叠。
    m_threads->timer->add_event_after(POLL_INTERVAL_SECONDS, m_timer_task);
  }

  // finish init or shut down callback
  // 普通周期没有外部等待者，只有初始化或关闭需要交回结果。
  if (m_on_finish != nullptr) {
    // 释放定时器锁后再完成外部回调，允许调用方继续清理。
    locker.unlock();
    Context* on_finish = nullptr;
    // 取走唯一回调，完成后调用方可能立即释放轮询器。
    std::swap(on_finish, m_on_finish);
    // 关闭只要求本轮退出，初始化则保留首次读失败的错误码。
    on_finish->complete(m_state == STATE_SHUTTING_DOWN ? 0 : r);
  }
}

// 将定时事件转换为工作队列任务，缩短占用共享定时器的时间。
template <typename I>
void RemotePoolPoller<I>::handle_task() {
  dout(10) << dendl;

  // 安全定时器持锁调用，关闭路径据此判断还能否取消。
  ceph_assert(ceph_mutex_is_locked_by_me(m_threads->timer_lock));
  // 摘下事件后，关闭请求必须等待本轮收尾。
  m_timer_task = nullptr;

  auto ctx = new LambdaContext([this](int) {
    // 工作线程从远端池 UUID 开始新一轮完整探测。
    get_mirror_uuid();
  });
  // 排队即移交执行权，此处不等待远端返回。
  m_threads->work_queue->queue(ctx);
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::RemotePoolPoller<librbd::ImageCtx>;
