// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "InstanceWatcher.h"
#include "include/stringify.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/AsioEngine.h"
#include "librbd/ManagedLock.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "InstanceReplayer.h"
#include "Throttler.h"
#include "common/Cond.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::InstanceWatcher: "

namespace rbd {
namespace mirror {

using namespace instance_watcher;

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;
using librbd::util::unique_lock_name;

namespace {

// 让名单读取的输出缓冲一直存活到异步解码结束。
struct C_GetInstances : public Context {
  // 调用者提供的实例标识容器，读取成功后填入。
  std::vector<std::string> *instance_ids;
  // 接收读取或解码错误的最终回调。
  Context *on_finish;
  // 保存领导对象返回的原始数据。
  bufferlist out_bl;

  // 绑定输出容器和完成通知，缓冲由本回调持有。
  C_GetInstances(std::vector<std::string> *instance_ids, Context *on_finish)
    : instance_ids(instance_ids), on_finish(on_finish) {
  }

  // 区分读取失败、注册对象缺失及有效结果解码。
  void finish(int r) override {
    dout(10) << "C_GetInstances: " << this << " " <<  __func__ << ": r=" << r
             << dendl;

    // 只有读取成功才按实例名单格式解码。
    if (r == 0) {
      auto it = out_bl.cbegin();
      // 将解码结果作为最终状态，不能只看读操作是否成功。
      r = librbd::cls_client::mirror_instances_list_finish(&it, instance_ids);
    // 尚无领导对象时按空名单处理，不改动输出容器。
    } else if (r == -ENOENT) {
      r = 0;
    }
    // 返回规范化后的结果，调用者此后才能使用名单。
    on_finish->complete(r);
  }
};

// 清退时按目标实例创建短期观察者，随回调一起释放。
template <typename I>
struct C_RemoveInstanceRequest : public Context {
  // 内嵌对象维持查询、破锁和注销所需的状态。
  InstanceWatcher<I> instance_watcher;
  // 对应批量清退中的一个子回调。
  Context *on_finish;

  // 清退只访问目标对象与锁，无需本地回放器和限流器。
  C_RemoveInstanceRequest(librados::IoCtx &io_ctx,
                          librbd::AsioEngine& asio_engine,
                          const std::string &instance_id, Context *on_finish)
    : instance_watcher(io_ctx, asio_engine, nullptr, nullptr, instance_id),
      on_finish(on_finish) {
  }

  // 直接从移除入口开始，无需先监听目标对象。
  void send() {
    dout(10) << "C_RemoveInstanceRequest: " << this << " " << __func__ << dendl;

    // 把本上下文交给观察者，等清理链全部返回。
    instance_watcher.remove(this);
  }

  // 清退路径约定返回零，内部记录的错误不在此重试。
  void finish(int r) override {
    dout(10) << "C_RemoveInstanceRequest: " << this << " " << __func__ << ": r="
             << r << dendl;
    ceph_assert(r == 0);

    // 通知汇合方该实例的清退流程已结束。
    on_finish->complete(r);
  }
};

} // anonymous namespace

// 一次逻辑通知可多次投递，只有最终结束时才销毁请求。
template <typename I>
struct InstanceWatcher<I>::C_NotifyInstanceRequest : public Context {
  // 借用所属观察者，其关闭流程等待通知计数归零。
  InstanceWatcher<I> *instance_watcher;
  // 当前投递目标，跟随领导的请求会在重发时更新。
  std::string instance_id;
  // 同一逻辑请求的所有尝试共享序号。
  uint64_t request_id;
  // 保留已编码的载荷，重发无需重新分配业务序号。
  bufferlist bl;
  // 仅在不再重试时向调用者交付结果。
  Context *on_finish;
  // 初始目标为空时置位，后续即使填入目标仍跟随领导。
  bool send_to_leader;
  // 每个通知器绑定一个实例对象，切换目标时重建。
  std::unique_ptr<librbd::watcher::Notifier> notifier;
  // 承接本次传输的应答集合和超时信息。
  librbd::watcher::NotifyResponse response;
  // 标记取消，使挂起恢复或再次发送时转入取消回调。
  bool canceling = false;

  // 构造时确定路由方式并登记到观察者的在途集合。
  C_NotifyInstanceRequest(InstanceWatcher<I> *instance_watcher,
                          const std::string &instance_id, uint64_t request_id,
                          bufferlist &&bl, Context *on_finish)
    : instance_watcher(instance_watcher), instance_id(instance_id),
      request_id(request_id), bl(bl), on_finish(on_finish),
      send_to_leader(instance_id.empty()) {
    dout(10) << "C_NotifyInstanceRequest: " << this << " " << __func__
             << ": instance_watcher=" << instance_watcher << ", instance_id="
             << instance_id << ", request_id=" << request_id << dendl;

    // 调用者已持锁，登记不会与定向取消交错。
    ceph_assert(ceph_mutex_is_locked(instance_watcher->m_lock));

    // 目标固定时立即绑定实例对象，领导路由留到发送时解析。
    if (!send_to_leader) {
      ceph_assert((!instance_id.empty()));
      notifier.reset(new librbd::watcher::Notifier(
                         instance_watcher->m_work_queue,
                         instance_watcher->m_ioctx,
                         RBD_MIRROR_INSTANCE_PREFIX + instance_id));
    }

    // 整个重试周期只登记一次，挂起期间也阻止观察者销毁。
    instance_watcher->m_notify_op_tracker.start_op();
    // 同一目标可并存多个请求，用请求地址区分。
    auto result = instance_watcher->m_notify_ops.insert(
        std::make_pair(instance_id, this)).second;
    ceph_assert(result);
  }

  // 首发与重发共用入口，每次重新检查取消和领导地址。
  void send() {
    dout(10) << "C_NotifyInstanceRequest: " << this << " " << __func__ << dendl;

    // 在观察者锁内协调挂起集合和目标索引的变更。
    ceph_assert(ceph_mutex_is_locked(instance_watcher->m_lock));

    // 取消优先于等待选举，避免已取消请求继续挂起。
    if (canceling) {
      dout(10) << "C_NotifyInstanceRequest: " << this << " " << __func__
               << ": canceling" << dendl;
      // 经队列交付取消，最终清理需要重新取得观察者锁。
      instance_watcher->m_work_queue->queue(this, -ECANCELED);
      return;
    }

    // 只有发往领导的请求才允许动态更换目标。
    if (send_to_leader) {
      // 暂无领导地址时保留原请求，等待领导变更通知。
      if (instance_watcher->m_leader_instance_id.empty()) {
        dout(10) << "C_NotifyInstanceRequest: " << this << " " << __func__
                 << ": suspending" << dendl;
        // 挂起期间没有网络回调，由恢复或取消路径再次调用发送。
        instance_watcher->suspend_notify_request(this);
        return;
      }

      // 初次确定领导或发生换届时必须迁移当前目标索引。
      if (instance_watcher->m_leader_instance_id != instance_id) {
        // 先删除旧键，避免定向查找仍指向先前的实例。
        auto count = instance_watcher->m_notify_ops.erase(
            std::make_pair(instance_id, this));
        ceph_assert(count > 0);

        // 记录本次实际目标，供完成时按相同键删除。
        instance_id = instance_watcher->m_leader_instance_id;

        // 新键沿用原请求指针，通知操作计数保持不变。
        auto result = instance_watcher->m_notify_ops.insert(
            std::make_pair(instance_id, this)).second;
        ceph_assert(result);

        // 重建指向新领导专属对象的通知器。
        notifier.reset(new librbd::watcher::Notifier(
                           instance_watcher->m_work_queue,
                           instance_watcher->m_ioctx,
                           RBD_MIRROR_INSTANCE_PREFIX + instance_id));
      }
    }

    dout(10) << "C_NotifyInstanceRequest: " << this << " " << __func__
             << ": sending to " << instance_id << dendl;
    // 发出消息并保留自身接收异步结果，此处尚未得到业务应答。
    notifier->notify(bl, &response, this);
  }

  // 取消只标记请求并唤醒挂起项，已发出的通知仍等待返回。
  void cancel() {
    dout(10) << "C_NotifyInstanceRequest: " << this << " " << __func__ << dendl;

    ceph_assert(ceph_mutex_is_locked(instance_watcher->m_lock));

    // 先置位再尝试恢复，确保恢复时走取消分支。
    canceling = true;
    instance_watcher->unsuspend_notify_request(this);
  }

  // 从传输结果中寻找匹配的业务应答，再决定重发或结束。
  void finish(int r) override {
    dout(10) << "C_NotifyInstanceRequest: " << this << " " << __func__ << ": r="
             << r << dendl;

    // 即使整体超时，也可能已有目标实例的有效应答。
    if (r == 0 || r == -ETIMEDOUT) {
      bool found = false;
      // 遍历各监听者的应答，首个来源和序号均匹配的结果生效。
      for (auto &it : response.acks) {
        auto &bl = it.second;
        // 空应答未携带业务结果，继续检查其余应答。
        if (it.second.length() == 0) {
          dout(5) << "C_NotifyInstanceRequest: " << this << " " << __func__
                  << ": no payload in ack, ignoring" << dendl;
          continue;
        }
        try {
          auto iter = bl.cbegin();
          NotifyAckPayload ack;
          // 解码发送方标识、请求序号及远端业务返回值。
          decode(ack, iter);
          // 应答回显的是原请求发起者，必须与本地实例一致。
          if (ack.instance_id != instance_watcher->get_instance_id()) {
            derr << "C_NotifyInstanceRequest: " << this << " " << __func__
                 << ": ack instance_id (" << ack.instance_id << ") "
                 << "does not match, ignoring" << dendl;
            continue;
          }
          // 同一实例可并发发送多个通知，序号不符不能消费。
          if (ack.request_id != request_id) {
            derr << "C_NotifyInstanceRequest: " << this << " " << __func__
                 << ": ack request_id (" << ack.request_id << ") "
                 << "does not match, ignoring" << dendl;
            continue;
          }
          // 用匹配的业务结果替代传输状态，包括整体超时的情况。
          r = ack.ret_val;
          found = true;
          break;
        // 损坏的应答不阻断其他监听者提供有效结果。
        } catch (const buffer::error &err) {
          derr << "C_NotifyInstanceRequest: " << this << " " << __func__
               << ": failed to decode ack: " << err.what() << dendl;
          continue;
        }
      }

      // 没有匹配应答时按传输是否超时分别处理。
      if (!found) {
        // 超时才重投相同请求号，接收方可合并仍在处理的重复请求。
        if (r == -ETIMEDOUT) {
          derr << "C_NotifyInstanceRequest: " << this << " " << __func__
               << ": resending after timeout" << dendl;
	  // 重新取锁后再解析当前领导和取消状态。
	  std::lock_guard locker{instance_watcher->m_lock};
          send();
          return;
        } else {
          // 传输成功却没有有效结果时返回参数错误，避免当成业务成功。
          r = -EINVAL;
        }
      } else {
        // 只有动态领导路由才因过期应答重试，定向通知将错误交还调用者。
        if (r == -ESTALE && send_to_leader) {
          derr << "C_NotifyInstanceRequest: " << this << " " << __func__
               << ": resending due to leader change" << dendl;
	  // 在锁内重新选取目标，领导未知时会转入挂起。
	  std::lock_guard locker{instance_watcher->m_lock};
          send();
          return;
        }
      }
    }

    // 在观察者锁外交付最终结果，回调期间仍保留在途计数。
    on_finish->complete(r);

    {
      // 回调返回后按最后一次投递目标撤销登记。
      std::lock_guard locker{instance_watcher->m_lock};
      auto result = instance_watcher->m_notify_ops.erase(
        std::make_pair(instance_id, this));
      ceph_assert(result > 0);
      // 从索引移除后才允许等待关闭的操作继续。
      instance_watcher->m_notify_op_tracker.finish_op();
    }

    // 重发路径均已提前返回，只有最终结果负责释放请求。
    delete this;
  }

  // 覆盖默认完成时自动删除的行为，允许超时后复用同一上下文。
  void complete(int r) override {
    finish(r);
  }
};

// 同一上下文先接收申请结果，再负责本地同步结束时的延迟应答。
template <typename I>
struct InstanceWatcher<I>::C_SyncRequest : public Context {
  // 观察者按同步标识管理本上下文。
  InstanceWatcher<I> *instance_watcher;
  // 使用本地镜像标识关联两条方向相反的通知。
  std::string sync_id;
  // 非空时仍在申请阶段，取走后取消须交给复制路径。
  Context *on_start;
  // 保存领导发来的启动通知的应答，可能尚未到达。
  Context *on_complete = nullptr;
  // 指向可取消的外发申请，申请回调取走后清空。
  C_NotifyInstanceRequest *req = nullptr;

  // 登记本地启动回调，反向通知的回调稍后再绑定。
  C_SyncRequest(InstanceWatcher<I> *instance_watcher,
                const std::string &sync_id, Context *on_start)
    : instance_watcher(instance_watcher), sync_id(sync_id),
      on_start(on_start) {
    dout(10) << "C_SyncRequest: " << this << " " << __func__ << ": sync_id="
             << sync_id << dendl;
  }

  // 根据启动回调是否已移交来区分两次完成。
  void finish(int r) override {
    dout(10) << "C_SyncRequest: " << this << " " << __func__ << ": r="
             << r << dendl;

    // 第一次完成只交付申请结果，保留上下文供同步收尾。
    if (on_start != nullptr) {
      instance_watcher->handle_notify_sync_request(this, r);
    } else {
      // 第二次完成转交等待中的应答，随后释放上下文。
      instance_watcher->handle_notify_sync_complete(this, r);
      delete this;
    }
  }

  // called twice
  // 由阶段判断决定释放时机，第一次完成不能自动删除。
  void complete(int r) override {
    finish(r);
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::InstanceWatcher: " \
                           << this << " " << __func__ << ": "
// 从领导对象异步读取注册实例，名单仅代表已登记的连接。
template <typename I>
void InstanceWatcher<I>::get_instances(librados::IoCtx &io_ctx,
                                       std::vector<std::string> *instance_ids,
                                       Context *on_finish) {
  librados::ObjectReadOperation op;
  // 构造对象类读取操作，交给专用回调解码。
  librbd::cls_client::mirror_instances_list_start(&op);
  // 读取缓冲和最终应答由同一上下文持有。
  C_GetInstances *ctx = new C_GetInstances(instance_ids, on_finish);
  librados::AioCompletion *aio_comp = create_rados_callback(ctx);

  // 返回零仅确认提交成功，读取结果稍后写入回调缓冲。
  int r = io_ctx.aio_operate(RBD_MIRROR_LEADER, aio_comp, &op, &ctx->out_bl);
  ceph_assert(r == 0);
  // 释放提交者持有的完成句柄引用，异步操作仍可回调。
  aio_comp->release();
}

// 成员超时后为指定目标建立独立的清退请求。
template <typename I>
void InstanceWatcher<I>::remove_instance(librados::IoCtx &io_ctx,
                                         librbd::AsioEngine& asio_engine,
                                         const std::string &instance_id,
                                         Context *on_finish) {
  // 临时观察者随请求存活，直到破锁和登记清理流程返回。
  auto req = new C_RemoveInstanceRequest<I>(io_ctx, asio_engine, instance_id,
                                            on_finish);
  // 从查找目标实例的持锁者开始。
  req->send();
}

// 常驻观察者以本地连接的实例号命名，便于与通知来源匹配。
template <typename I>
InstanceWatcher<I> *InstanceWatcher<I>::create(
    librados::IoCtx &io_ctx, librbd::AsioEngine& asio_engine,
    InstanceReplayer<I> *instance_replayer,
    Throttler<I> *image_sync_throttler) {
  // 把回放管理器和同步限流器绑定到该连接的实例对象。
  return new InstanceWatcher<I>(io_ctx, asio_engine, instance_replayer,
                                image_sync_throttler,
                                stringify(io_ctx.get_instance_id()));
}

// 专属对象同时承载通知监听和实例排他锁。
template <typename I>
InstanceWatcher<I>::InstanceWatcher(librados::IoCtx &io_ctx,
                                    librbd::AsioEngine& asio_engine,
                                    InstanceReplayer<I> *instance_replayer,
                                    Throttler<I> *image_sync_throttler,
                                    const std::string &instance_id)
  // 由基类保存池上下文、工作队列及实际监听的对象名。
  : Watcher(io_ctx, asio_engine.get_work_queue(),
            RBD_MIRROR_INSTANCE_PREFIX + instance_id),
    m_instance_replayer(instance_replayer),
    m_image_sync_throttler(image_sync_throttler), m_instance_id(instance_id),
    m_lock(ceph::make_mutex(
      unique_lock_name("rbd::mirror::InstanceWatcher::m_lock", this))),
    // 启用破锁时的封禁选项，封禁有效期取配置秒数。
    m_instance_lock(librbd::ManagedLock<I>::create(
      m_ioctx, asio_engine, m_oid, this, librbd::managed_lock::EXCLUSIVE, true,
      m_cct->_conf.get_val<uint64_t>("rbd_blocklist_expire_seconds"))) {
}

// 析构前接收端、发送端、挂起队列和同步登记都必须清空。
template <typename I>
InstanceWatcher<I>::~InstanceWatcher() {
  ceph_assert(m_requests.empty());
  ceph_assert(m_notify_ops.empty());
  ceph_assert(m_notify_op_tracker.empty());
  ceph_assert(m_suspended_ops.empty());
  ceph_assert(m_inflight_sync_reqs.empty());
  // 确认没有请求再使用观察者后释放托管锁。
  m_instance_lock->destroy();
}

// 同步初始化等待异步注册链交付最终结果。
template <typename I>
int InstanceWatcher<I>::init() {
  C_SaferCond init_ctx;
  init(&init_ctx);
  return init_ctx.wait();
}

// 注册、创建对象、监听和取锁共用一个初始化回调。
template <typename I>
void InstanceWatcher<I>::init(Context *on_finish) {
  dout(10) << "instance_id=" << m_instance_id << dendl;

  // 在观察者锁内占用回调槽，防止另一条生命周期操作覆盖它。
  std::lock_guard locker{m_lock};

  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;
  // 初始结果为成功，后续失败时保留最先触发回退的错误。
  m_ret_val = 0;

  // 首先让领导对象的实例名单能发现本连接。
  register_instance();
}

// 同步关闭等待通知排空，清理阶段的错误仅在内部记录。
template <typename I>
void InstanceWatcher<I>::shut_down() {
  C_SaferCond shut_down_ctx;
  shut_down(&shut_down_ctx);
  int r = shut_down_ctx.wait();
  ceph_assert(r == 0);
}

// 正常退出从关闭实例锁开始，按注册依赖的逆序拆除。
template <typename I>
void InstanceWatcher<I>::shut_down(Context *on_finish) {
  dout(10) << dendl;

  // 在锁内登记唯一的关闭等待者并重置结果。
  std::lock_guard locker{m_lock};

  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;
  m_ret_val = 0;

  // 托管锁关闭返回后才注销监听。
  release_lock();
}

// 临时观察者代表领导清退其他实例，无需先取得目标锁。
template <typename I>
void InstanceWatcher<I>::remove(Context *on_finish) {
  dout(10) << dendl;

  // 互斥登记清退回调，沿用关闭时的结果槽。
  std::lock_guard locker{m_lock};

  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;
  m_ret_val = 0;

  // 查询当前持锁者，为按身份强制破锁提供依据。
  get_instance_locker();
}

// 向分配策略选中的实例发出镜像接管通知。
template <typename I>
void InstanceWatcher<I>::notify_image_acquire(
    const std::string &instance_id, const std::string &global_image_id,
    Context *on_notify_ack) {
  dout(10) << "instance_id=" << instance_id << ", global_image_id="
           << global_image_id << dendl;

  // 持锁检查生命周期状态并分配请求号，直至登记完成。
  std::lock_guard locker{m_lock};

  // 注册或退出尚未结束时不能发出接管通知。
  ceph_assert(m_on_finish == nullptr);

  // 每次新接管取得独立序号，超时重发沿用此值。
  uint64_t request_id = ++m_request_seq;
  bufferlist bl;
  // 载荷携带全局镜像标识，目标实例由通知对象名决定。
  encode(NotifyMessage{ImageAcquirePayload{request_id, global_image_id}}, bl);
  // 请求接管编码数据和应答回调，按指定实例投递。
  auto req = new C_NotifyInstanceRequest(this, instance_id, request_id,
                                         std::move(bl), on_notify_ack);
  // 发送后由通知回调判断是否重试。
  req->send();
}

// 通知原持有者释放分配，已有镜像要等停止销毁才应答。
template <typename I>
void InstanceWatcher<I>::notify_image_release(
    const std::string &instance_id, const std::string &global_image_id,
    Context *on_notify_ack) {
  dout(10) << "instance_id=" << instance_id << ", global_image_id="
           << global_image_id << dendl;

  // 持锁使就绪检查、序号递增和外发登记不可分割。
  std::lock_guard locker{m_lock};

  ceph_assert(m_on_finish == nullptr);

  // 释放是独立请求，不能复用先前接管时的序号。
  uint64_t request_id = ++m_request_seq;
  bufferlist bl;
  // 按全局标识编码释放目标，便于接收端查找当前分配。
  encode(NotifyMessage{ImageReleasePayload{request_id, global_image_id}}, bl);
  // 将最终结果交给分配策略提供的应答回调。
  auto req = new C_NotifyInstanceRequest(this, instance_id, request_id,
                                         std::move(bl), on_notify_ack);
  // 定向发送到原持有者，领导地址改变不会改投其他实例。
  req->send();
}

// 把远端镜像消失的事件转交给当前分配的实例。
template <typename I>
void InstanceWatcher<I>::notify_peer_image_removed(
    const std::string &instance_id, const std::string &global_image_id,
    const std::string &peer_mirror_uuid, Context *on_notify_ack) {
  dout(10) << "instance_id=" << instance_id << ", "
           << "global_image_id=" << global_image_id << ", "
           << "peer_mirror_uuid=" << peer_mirror_uuid << dendl;

  // 在生命周期操作之外持锁登记本次删除通知。
  std::lock_guard locker{m_lock};
  ceph_assert(m_on_finish == nullptr);

  // 新序号区分不同轮次的远端变更。
  uint64_t request_id = ++m_request_seq;
  bufferlist bl;
  // 同时携带镜像和远端站点标识，供接收方重新判断删除传播。
  encode(NotifyMessage{PeerImageRemovedPayload{request_id, global_image_id,
                                               peer_mirror_uuid}}, bl);
  // 保留本次载荷和等待者，允许通知超时后重投。
  auto req = new C_NotifyInstanceRequest(this, instance_id, request_id,
                                         std::move(bl), on_notify_ack);
  // 发出通知只触发远端状态复查，本地删除另由回放器决定。
  req->send();
}

// 本地同步先登记申请，再等待领导侧限流结果。
template <typename I>
void InstanceWatcher<I>::notify_sync_request(const std::string &sync_id,
                                             Context *on_sync_start) {
  dout(10) << "sync_id=" << sync_id << dendl;

  // 登记和发送与取消、反向启动通知共用观察者锁。
  std::lock_guard locker{m_lock};

  // 同一同步标识只允许一份本地在途记录。
  ceph_assert(m_inflight_sync_reqs.count(sync_id) == 0);

  // 传输请求号独立于同步标识，前者用于应答去重。
  uint64_t request_id = ++m_request_seq;

  bufferlist bl;
  // 把同步标识交给领导作为命名空间内的限流键。
  encode(NotifyMessage{SyncRequestPayload{request_id, sync_id}}, bl);

  // 保存本地启动回调，使申请返回后仍可等待同步结束。
  auto sync_ctx = new C_SyncRequest(this, sync_id, on_sync_start);
  // 空目标让外发请求在每次尝试时动态解析领导。
  sync_ctx->req = new C_NotifyInstanceRequest(this, "", request_id,
                                              std::move(bl), sync_ctx);

  // 先发布登记再发送，取消和反向通知都按此键查找。
  m_inflight_sync_reqs[sync_id] = sync_ctx;
  sync_ctx->req->send();
}

// 观察者只负责启动回调交付前的取消。
template <typename I>
bool InstanceWatcher<I>::cancel_sync_request(const std::string &sync_id) {
  dout(10) << "sync_id=" << sync_id << dendl;

  // 与申请回调互斥，避免对已经释放的外发请求调用取消。
  std::lock_guard locker{m_lock};

  auto it = m_inflight_sync_reqs.find(sync_id);
  // 未登记或已经摘除时没有可取消的申请。
  if (it == m_inflight_sync_reqs.end()) {
    return false;
  }

  auto sync_ctx = it->second;

  // 启动回调已取走，后续取消由同步请求自行处理。
  if (sync_ctx->on_start == nullptr) {
    return false;
  }

  // 申请仍存在时标记取消，最终结果由申请回调交付。
  ceph_assert(sync_ctx->req != nullptr);
  sync_ctx->req->cancel();
  return true;
}

// 领导向申请方反向发送启动通知，借延迟应答跟踪同步结束。
template <typename I>
void InstanceWatcher<I>::notify_sync_start(const std::string &instance_id,
                                           const std::string &sync_id) {
  dout(10) << "sync_id=" << sync_id << dendl;

  // 持锁生成反向通知自己的请求号并登记外发操作。
  std::lock_guard locker{m_lock};

  uint64_t request_id = ++m_request_seq;

  bufferlist bl;
  // 沿用原同步标识，让申请方找到保存的上下文。
  encode(NotifyMessage{SyncStartPayload{request_id, sync_id}}, bl);

  // 应答回调按发送时的同步标识释放本命名空间内的名额。
  auto ctx = new LambdaContext(
    [this, sync_id] (int r) {
      dout(10) << "finish: sync_id=" << sync_id << ", r=" << r << dendl;
      // 重新取锁检查当前领导身份，期间可能已经换届。
      std::lock_guard locker{m_lock};
      // 过期应答可能已由新通知接替，失去领导身份时限流表也已清理。
      if (r != -ESTALE && is_leader()) {
        // 其余结果均结束限流操作，允许下一项排队申请启动。
        m_image_sync_throttler->finish_op(m_ioctx.get_namespace(), sync_id);
      }
    });
  // 目标固定为申请实例，不能随领导身份改变而重定向。
  auto req = new C_NotifyInstanceRequest(this, instance_id, request_id,
                                         std::move(bl), ctx);
  // 反向通知异步发送，原申请无需等待它完成。
  req->send();
}

// 本地同步结束时按标识找到需要完成的延迟应答。
template <typename I>
void InstanceWatcher<I>::notify_sync_complete(const std::string &sync_id) {
  // 与启动通知绑定应答的过程互斥。
  std::lock_guard locker{m_lock};
  notify_sync_complete(m_lock, sync_id);
}

// 申请已返回才能撤销同步登记，取消申请时也复用本路径。
template <typename I>
void InstanceWatcher<I>::notify_sync_complete(const ceph::mutex&,
                                              const std::string &sync_id) {
  dout(10) << "sync_id=" << sync_id << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 每份登记只能结束一次，重复结束违反调用约定。
  auto it = m_inflight_sync_reqs.find(sync_id);
  ceph_assert(it != m_inflight_sync_reqs.end());

  auto sync_ctx = it->second;
  // 确认申请指针已清空，第二次完成才会进入收尾分支。
  ceph_assert(sync_ctx->req == nullptr);

  // 先摘除记录，迟到的启动通知将直接收到成功应答。
  m_inflight_sync_reqs.erase(it);
  // 排队以零结束第二阶段，复制错误由引导请求另行接收。
  m_work_queue->queue(sync_ctx, 0);
}

// 申请返回与本地取消可能交错，在锁内决定由谁结束登记。
template <typename I>
void InstanceWatcher<I>::handle_notify_sync_request(C_SyncRequest *sync_ctx,
                                                    int r) {
  dout(10) << "sync_id=" << sync_ctx->sync_id << ", r=" << r << dendl;

  Context *on_start = nullptr;
  {
    // 固定申请和启动回调，避免取消同时取走请求指针。
    std::lock_guard locker{m_lock};
    ceph_assert(sync_ctx->req != nullptr);
    ceph_assert(sync_ctx->on_start != nullptr);

    // 即使网络结果成功，本地已标记取消也优先返回取消。
    if (sync_ctx->req->canceling) {
      r = -ECANCELED;
    }

    // 取走启动回调并清空申请指针，切换到等待本地结束的阶段。
    std::swap(sync_ctx->on_start, on_start);
    sync_ctx->req = nullptr;

    // 取消时上层不会再通知同步完成，因此这里主动摘除登记。
    if (r == -ECANCELED) {
      notify_sync_complete(m_lock, sync_ctx->sync_id);
    }
  }

  // 仅向上层透传取消，其余结果均转为零，不能据此断定领导确已授予名额。
  on_start->complete(r == -ECANCELED ? r : 0);
}

// 第二阶段只负责回答领导的反向通知。
template <typename I>
void InstanceWatcher<I>::handle_notify_sync_complete(C_SyncRequest *sync_ctx,
                                                     int r) {
  dout(10) << "sync_id=" << sync_ctx->sync_id << ", r=" << r << dendl;

  // 本地同步可能先于反向通知结束，此时没有应答需要交付。
  if (sync_ctx->on_complete != nullptr) {
    sync_ctx->on_complete->complete(r);
  }
}

// 本实例当选后也通过实例对象承接发往领导的请求。
template <typename I>
void InstanceWatcher<I>::handle_acquire_leader() {
  dout(10) << dendl;

  // 在锁内先公布自身地址，再唤醒等待者重新解析目标。
  std::lock_guard locker{m_lock};

  m_leader_instance_id = m_instance_id;
  unsuspend_notify_requests();
}

// 失去领导身份后撤销本命名空间的同步限流状态。
template <typename I>
void InstanceWatcher<I>::handle_release_leader() {
  dout(10) << dendl;

  // 持锁清空路由，防止新的领导申请仍发往自身。
  std::lock_guard locker{m_lock};

  m_leader_instance_id.clear();

  // 移除在途记录并让排队回调返回过期错误，促使申请方重新路由。
  m_image_sync_throttler->drain(m_ioctx.get_namespace(), -ESTALE);
}

// 跟随领导观察者更新当前可投递的目标。
template <typename I>
void InstanceWatcher<I>::handle_update_leader(
  const std::string &leader_instance_id) {
  dout(10) << "leader_instance_id=" << leader_instance_id << dendl;

  // 在同一临界区替换地址并决定是否唤醒挂起请求。
  std::lock_guard locker{m_lock};

  m_leader_instance_id = leader_instance_id;

  // 空地址表示选举尚未给出目标，已有请求继续等待。
  if (!m_leader_instance_id.empty()) {
    unsuspend_notify_requests();
  }
}

// 仅取消固定发往指定实例的通知。
template <typename I>
void InstanceWatcher<I>::cancel_notify_requests(
    const std::string &instance_id) {
  dout(10) << "instance_id=" << instance_id << dendl;

  // 在锁内扫描外发索引，避免目标迁移或完成删除使指针失效。
  std::lock_guard locker{m_lock};

  // 逐项匹配当前目标，动态领导请求保留重新路由的机会。
  for (auto op : m_notify_ops) {
    if (op.first == instance_id && !op.second->send_to_leader) {
      // 标记取消并尝试唤醒挂起项，实际释放由完成路径执行。
      op.second->cancel();
    }
  }
}

// 初始化先在共享领导对象上登记实例，专属对象随后创建。
template <typename I>
void InstanceWatcher<I>::register_instance() {
  // 调用者已在锁内保存初始化回调。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  dout(10) << dendl;

  librados::ObjectWriteOperation op;
  // 把实例标识加入注册名单，供领导初始化时读取。
  librbd::cls_client::mirror_instances_add(&op, m_instance_id);
  // 异步写回结果由登记回调决定下一步。
  librados::AioCompletion *aio_comp = create_rados_callback<
    InstanceWatcher<I>, &InstanceWatcher<I>::handle_register_instance>(this);

  // 此处只断言操作成功提交，完成状态由回调检查。
  int r = m_ioctx.aio_operate(RBD_MIRROR_LEADER, aio_comp, &op);
  ceph_assert(r == 0);
  // 归还提交方的完成句柄引用，不在当前线程等待写入。
  aio_comp->release();
}

// 登记是第一步，失败时没有先前创建的资源需要回退。
template <typename I>
void InstanceWatcher<I>::handle_register_instance(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    // 在锁内选择下一阶段或取走初始化回调。
    std::lock_guard locker{m_lock};

    // 只有登记确认成功才创建通知目标对象。
    if (r == 0) {
      create_instance_object();
      return;
    }

    derr << "error registering instance: " << cpp_strerror(r) << dendl;

    // 登记失败直接保留原错误，解锁后交付。
    std::swap(on_finish, m_on_finish);
  }
  on_finish->complete(r);
}


// 排他创建实例对象，避免误用已存在的同名对象。
template <typename I>
void InstanceWatcher<I>::create_instance_object() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  librados::ObjectWriteOperation op;
  // 排他标志使同名对象已存在时返回创建错误。
  op.create(true);

  // 将创建结果接到监听注册或撤销登记路径。
  librados::AioCompletion *aio_comp = create_rados_callback<
    InstanceWatcher<I>,
    &InstanceWatcher<I>::handle_create_instance_object>(this);
  // 写入实例专属对象，区别于前一步共享的领导对象。
  int r = m_ioctx.aio_operate(m_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 提交后释放调用方引用，异步回调继续持有完成所需状态。
  aio_comp->release();
}

// 根据创建结果界定本次初始化可以回收的资源。
template <typename I>
void InstanceWatcher<I>::handle_create_instance_object(int r) {
  dout(10) << "r=" << r << dendl;

  // 持锁记录失败状态或进入下一步监听。
  std::lock_guard locker{m_lock};

  // 创建失败时对象可能属于其他操作，只回退已完成的登记。
  if (r < 0) {
    derr << "error creating " << m_oid << " object: " << cpp_strerror(r)
         << dendl;

    // 保存原始错误，后续注销结果不替换它。
    m_ret_val = r;
    unregister_instance();
    return;
  }

  // 对象已经存在，可以在其上接收通知。
  register_watch();
}

// 在实例对象上建立监听，成功后才能申请托管锁。
template <typename I>
void InstanceWatcher<I>::register_watch() {
  dout(10) << dendl;

  // 初始化链仍持观察者锁，完成处理须异步移交。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 把监听结果切回工作队列，避免同步回调重入本锁。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
    InstanceWatcher<I>, &InstanceWatcher<I>::handle_register_watch>(this));

  // 调用基类注册底层监听，返回结果通过上下文交付。
  librbd::Watcher::register_watch(ctx);
}

// 根据监听是否建立决定继续取锁还是回收专属对象。
template <typename I>
void InstanceWatcher<I>::handle_register_watch(int r) {
  dout(10) << "r=" << r << dendl;

  // 保护失败结果及后续生命周期阶段的切换。
  std::lock_guard locker{m_lock};

  // 监听注册失败，无需注销监听，但已创建的对象必须移除。
  if (r < 0) {
    derr << "error registering instance watcher for " << m_oid << " object: "
         << cpp_strerror(r) << dendl;

    // 先保存监听错误，再进入共享清理流程。
    m_ret_val = r;
    remove_instance_object();
    return;
  }

  // 监听可用后尝试取得该实例对象的排他锁。
  acquire_lock();
}

// 实例锁让清退方能定位并尝试隔离旧连接。
template <typename I>
void InstanceWatcher<I>::acquire_lock() {
  dout(10) << dendl;

  // 状态切换由本地互斥锁保护，实际排他权由托管锁提供。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 将取锁结果转至工作线程，避免在本地临界区回调。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
    InstanceWatcher<I>, &InstanceWatcher<I>::handle_acquire_lock>(this));

  // 发起异步取锁，初始化等待者仍留在观察者中。
  m_instance_lock->acquire_lock(ctx);
}

// 取得实例锁是初始化成功的最后条件。
template <typename I>
void InstanceWatcher<I>::handle_acquire_lock(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    // 在锁内决定回退还是单次交付就绪结果。
    std::lock_guard locker{m_lock};

    // 未取得排他锁时从已建立的监听开始回退。
    if (r < 0) {

      derr << "error acquiring instance lock: " << cpp_strerror(r) << dendl;

      // 先保留取锁错误，撤销监听后继续删除对象与登记。
      m_ret_val = r;
      unregister_watch();
      return;
    }

    // 成功时清空生命周期回调槽，允许后续发出镜像通知。
    std::swap(on_finish, m_on_finish);
  }

  // 在观察者锁外通知上层实例已就绪。
  on_finish->complete(r);
}

// 正常关闭先停止托管锁，随后再撤销监听。
template <typename I>
void InstanceWatcher<I>::release_lock() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 通过工作队列接续关闭，避免在持锁调用栈中执行清理。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
    InstanceWatcher<I>, &InstanceWatcher<I>::handle_release_lock>(this));

  // 请求托管锁整体关闭，等待其释放过程返回。
  m_instance_lock->shut_down(ctx);
}

// 释放结果不改变后续清理顺序。
template <typename I>
void InstanceWatcher<I>::handle_release_lock(int r) {
  dout(10) << "r=" << r << dendl;

  // 取回观察者锁再推进生命周期。
  std::lock_guard locker{m_lock};

  // 释放失败只记日志，不覆盖关闭结果。
  if (r < 0) {
    derr << "error releasing instance lock: " << cpp_strerror(r) << dendl;
  }

  // 继续撤销实例对象上的通知监听。
  unregister_watch();
}

// 正常关闭与初始化取锁失败共用监听注销步骤。
template <typename I>
void InstanceWatcher<I>::unregister_watch() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 在工作队列处理注销完成，避免重入当前观察者锁。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
      InstanceWatcher<I>, &InstanceWatcher<I>::handle_unregister_watch>(this));

  // 由基类撤销底层监听，完成后才能继续删除对象。
  librbd::Watcher::unregister_watch(ctx);
}

// 监听注销返回后继续回收专属对象。
template <typename I>
void InstanceWatcher<I>::handle_unregister_watch(int r) {
  dout(10) << "r=" << r << dendl;

  // 注销失败仅记录，仍保留最初的初始化错误或关闭结果。
  if (r < 0) {
    derr << "error unregistering instance watcher for " << m_oid << " object: "
         << cpp_strerror(r) << dendl;
  }

  // 重新取锁后进入对象删除阶段。
  std::lock_guard locker{m_lock};
  remove_instance_object();
}

// 清退、正常关闭和初始化回退都可从这里删除实例对象。
template <typename I>
void InstanceWatcher<I>::remove_instance_object() {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  dout(10) << dendl;

  librados::ObjectWriteOperation op;
  // 删除目标为实例专属对象，共享名单另行更新。
  op.remove();

  // 对象删除返回后再发出注销请求。
  librados::AioCompletion *aio_comp = create_rados_callback<
    InstanceWatcher<I>,
    &InstanceWatcher<I>::handle_remove_instance_object>(this);
  // 异步提交删除操作，断言只检查是否成功提交。
  int r = m_ioctx.aio_operate(m_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放本地完成句柄引用，删除结果由回调消费。
  aio_comp->release();
}

// 即使专属对象已被其他清退路径删除，也要更新共享名单。
template <typename I>
void InstanceWatcher<I>::handle_remove_instance_object(int r) {
  dout(10) << "r=" << r << dendl;

  // 对象缺失符合清理目标，按成功处理。
  if (r == -ENOENT) {
    r = 0;
  }

  // 其他删除错误记入日志，不中断注销。
  if (r < 0) {
    derr << "error removing " << m_oid << " object: " << cpp_strerror(r)
         << dendl;
  }

  // 在观察者锁内切换到共享登记清理。
  std::lock_guard locker{m_lock};
  unregister_instance();
}

// 清除领导对象中该实例的注册信息。
template <typename I>
void InstanceWatcher<I>::unregister_instance() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  librados::ObjectWriteOperation op;
  // 只删除指定实例标识，保留其他实例登记。
  librbd::cls_client::mirror_instances_remove(&op, m_instance_id);
  // 注销回调继续等待外发通知结束。
  librados::AioCompletion *aio_comp = create_rados_callback<
    InstanceWatcher<I>, &InstanceWatcher<I>::handle_unregister_instance>(this);

  // 目标为领导对象，提交成功不说明名单已经更新。
  int r = m_ioctx.aio_operate(RBD_MIRROR_LEADER, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放提交方引用，异步回调负责推进清理。
  aio_comp->release();
}

// 注销结果不替换此前保存的生命周期错误。
template <typename I>
void InstanceWatcher<I>::handle_unregister_instance(int r) {
  dout(10) << "r=" << r << dendl;

  // 注销出错也要等待仍引用观察者的通知。
  if (r < 0) {
    derr << "error unregistering instance: " << cpp_strerror(r) << dendl;
  }

  // 持锁扫描和取消外发请求，避免与完成摘除交错。
  std::lock_guard locker{m_lock};
  wait_for_notify_ops();
}

// 清理末尾阻止通知继续重发，并等待已跟踪操作结束。
template <typename I>
void InstanceWatcher<I>::wait_for_notify_ops() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 遍历全部外发请求，包含尚在等待领导地址的通知。
  for (auto op : m_notify_ops) {
    // 挂起请求会被唤醒，已发送请求仍需等待各自的回调。
    op.second->cancel();
  }

  // 即使已经排空也异步接续，避免在当前锁内完成上层请求。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
    InstanceWatcher<I>, &InstanceWatcher<I>::handle_wait_for_notify_ops>(this));

  // 跟踪器还覆盖已经排入工作队列的镜像分派动作。
  m_notify_op_tracker.wait_for_ops(ctx);
}

// 通知排空后返回原始生命周期结果。
template <typename I>
void InstanceWatcher<I>::handle_wait_for_notify_ops(int r) {
  dout(10) << "r=" << r << dendl;

  // 等待动作本身应成功，其结果与初始化失败原因分开保存。
  ceph_assert(r == 0);

  Context *on_finish = nullptr;
  {
    // 取锁核实外发索引已清空并取走最终回调。
    std::lock_guard locker{m_lock};

    ceph_assert(m_notify_ops.empty());

    std::swap(on_finish, m_on_finish);
    // 恢复先前的初始化错误，正常关闭和清退保持零。
    r = m_ret_val;
  }
  // 锁外完成后调用者可能立即销毁观察者。
  on_finish->complete(r);
}

// 清退路径先定位目标实例对象的持锁者。
template <typename I>
void InstanceWatcher<I>::get_instance_locker() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 将查询结果移交工作线程，再决定是否发起破锁。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
    InstanceWatcher<I>, &InstanceWatcher<I>::handle_get_instance_locker>(this));

  // 让托管锁把持锁者信息写入跨回调保留的成员。
  m_instance_lock->get_locker(&m_instance_locker, ctx);
}

// 查询不到持锁者时跳过破锁，仍尝试清理登记。
template <typename I>
void InstanceWatcher<I>::handle_get_instance_locker(int r) {
  dout(10) << "r=" << r << dendl;

  // 持锁串行选择直接删除或使用查询结果破锁。
  std::lock_guard locker{m_lock};

  // 查询失败没有可用的持锁者信息。
  if (r < 0) {
    // 未找到属于允许的缺失情况，其余查询错误记录后同样继续。
    if (r != -ENOENT) {
      derr << "error retrieving instance locker: " << cpp_strerror(r) << dendl;
    }
    // 即使未能核实持锁者，也继续删除实例对象。
    remove_instance_object();
    return;
  }

  // 使用刚查询的身份发起破锁，避免凭实例标识猜测持锁者。
  break_instance_lock();
}

// 请求托管锁强制打破已定位的实例锁。
template <typename I>
void InstanceWatcher<I>::break_instance_lock() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 破锁完成转回工作队列，接续对象清理。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
    InstanceWatcher<I>, &InstanceWatcher<I>::handle_break_instance_lock>(this));

  // 布尔参数开启强制破锁，封禁选项在构造托管锁时配置。
  m_instance_lock->break_lock(m_instance_locker, true, ctx);
}

// 破锁失败也继续删除，因此清退返回零不能证明封禁已成功。
template <typename I>
void InstanceWatcher<I>::handle_break_instance_lock(int r) {
  dout(10) << "r=" << r << dendl;

  // 持锁推进与正常退出共用的对象删除步骤。
  std::lock_guard locker{m_lock};

  // 破锁期间锁可能已经消失，缺失时不记录额外错误。
  if (r < 0) {
    if (r != -ENOENT) {
      derr << "error breaking instance lock: " << cpp_strerror(r) << dendl;
    }
    // 其余失败记录后也不重试破锁。
    remove_instance_object();
    return;
  }

  // 破锁成功后清除对象，再从领导名单注销。
  remove_instance_object();
}

// 领导地址未知时暂存通知，仍保留外发索引和操作计数。
template <typename I>
void InstanceWatcher<I>::suspend_notify_request(C_NotifyInstanceRequest *req) {
  dout(10) << req << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 每个请求只能挂起一次，等待路由更新或取消。
  auto result = m_suspended_ops.insert(req).second;
  ceph_assert(result);
}

// 取消时尝试单独取出挂起项，避免等待下一轮选举。
template <typename I>
bool InstanceWatcher<I>::unsuspend_notify_request(
  C_NotifyInstanceRequest *req) {
  dout(10) << req << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 在持锁状态下摘除，防止换届路径同时恢复同一请求。
  auto result = m_suspended_ops.erase(req);
  // 未挂起的请求已有其他完成路径，不能重复投递。
  if (result == 0) {
    return false;
  }

  // 再走发送入口，已标记取消时会异步返回取消错误。
  req->send();
  return true;
}

// 领导地址确定后批量恢复等待中的通知。
template <typename I>
void InstanceWatcher<I>::unsuspend_notify_requests() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  std::set<C_NotifyInstanceRequest *> suspended_ops;
  // 将原集合整体移出，重新发送时可独立修改成员集合。
  std::swap(m_suspended_ops, suspended_ops);

  // 每个请求重新检查取消标志及当前领导地址。
  for (auto op : suspended_ops) {
    op->send();
  }
}

// 按发送方和请求号合并仍在执行的重投通知。
template <typename I>
Context *InstanceWatcher<I>::prepare_request(const std::string &instance_id,
                                             uint64_t request_id,
                                             C_NotifyAck *on_notify_ack) {
  dout(10) << "instance_id=" << instance_id << ", request_id=" << request_id
           << dendl;

  // 查重、替换应答和重新插入必须与业务完成取回应答互斥。
  std::lock_guard locker{m_lock};

  Context *ctx = nullptr;
  // 同一请求号可被不同发送方使用，必须组合查找。
  Request request(instance_id, request_id);
  auto it = m_requests.find(request);

  // 找到在途请求时沿用原业务操作，不再生成第二个回调。
  if (it != m_requests.end()) {
    dout(10) << "duplicate for in-progress request" << dendl;
    // 丢弃旧投递的应答对象，让原操作最终回复最新一次通知。
    delete it->on_notify_ack;
    m_requests.erase(it);
  } else {
    // 首次投递创建异步完成入口，仅捕获键以便完成时查找最新应答。
    ctx = create_async_context_callback(
        m_work_queue, new LambdaContext(
            [this, instance_id, request_id] (int r) {
              complete_request(instance_id, request_id, r);
            }));
  }

  // 无论是否重投，表内都只保留最近一次接收的应答对象。
  request.on_notify_ack = on_notify_ack;
  m_requests.insert(request);
  // 空回调要求分派方跳过重复业务调用。
  return ctx;
}

// 业务完成后按原请求键取走当前应答，结束本次去重周期。
template <typename I>
void InstanceWatcher<I>::complete_request(const std::string &instance_id,
                                          uint64_t request_id, int r) {
  dout(10) << "instance_id=" << instance_id << ", request_id=" << request_id
           << dendl;

  C_NotifyAck *on_notify_ack;
  {
    // 在锁内取出应答指针，避免重投路径同时替换它。
    std::lock_guard locker{m_lock};
    Request request(instance_id, request_id);
    auto it = m_requests.find(request);
    // 每个实际执行的业务回调必须对应一个在途条目。
    ceph_assert(it != m_requests.end());
    on_notify_ack = it->on_notify_ack;
    // 删除后若再次收到相同请求，将按新投递处理。
    m_requests.erase(it);
  }

  // 锁外编码原发送方、序号和业务结果，供发起端校验。
  encode(NotifyAckPayload(instance_id, request_id, r), on_notify_ack->out);
  // 传输应答本身返回成功，业务错误随载荷传递。
  on_notify_ack->complete(0);
}

// 底层通知入口将传输编号和业务请求号分开处理。
template <typename I>
void InstanceWatcher<I>::handle_notify(uint64_t notify_id, uint64_t handle,
                                       uint64_t notifier_id, bufferlist &bl) {
  dout(10) << "notify_id=" << notify_id << ", handle=" << handle << ", "
           << "notifier_id=" << notifier_id << dendl;

  // 绑定本次通知编号和监听句柄，供异步业务结束后应答。
  auto ctx = new C_NotifyAck(this, notify_id, handle);

  NotifyMessage notify_message;
  try {
    auto iter = bl.cbegin();
    // 解码带类型的消息，再选择对应业务处理函数。
    decode(notify_message, iter);
  // 载荷损坏时无法构造匹配的业务结果，只返回空应答。
  } catch (const buffer::error &err) {
    derr << "error decoding image notification: " << err.what() << dendl;
    ctx->complete(0);
    return;
  }

  // 以传输层提供的发送方标识参与去重，将应答交给载荷处理器。
  std::visit(HandlePayloadVisitor(this, stringify(notifier_id), ctx),
	     notify_message.payload);
}

// 将接管移出监听回调栈，交由实例回放管理器执行。
template <typename I>
void InstanceWatcher<I>::handle_image_acquire(
    const std::string &global_image_id, Context *on_finish) {
  dout(10) << "global_image_id=" << global_image_id << dendl;

  // 按值保存全局镜像标识，排队后原始消息可以释放。
  auto ctx = new LambdaContext(
      [this, global_image_id, on_finish] (int r) {
        // 把观察者传入回放器，后续引导会通过它申请同步。
        m_instance_replayer->acquire_image(this, global_image_id, on_finish);
        // 分派返回便结束跟踪，接管应答由回放管理器另行排队。
        m_notify_op_tracker.finish_op();
      });

  // 先记账再排队，关闭期间不会漏掉未执行的分派。
  m_notify_op_tracker.start_op();
  m_work_queue->queue(ctx, 0);
}

// 异步分派释放，业务应答跟随回放器的实际停止流程。
template <typename I>
void InstanceWatcher<I>::handle_image_release(
    const std::string &global_image_id, Context *on_finish) {
  dout(10) << "global_image_id=" << global_image_id << dendl;

  // 保存镜像标识和业务回调，供队列线程调用。
  auto ctx = new LambdaContext(
      [this, global_image_id, on_finish] (int r) {
        // 释放方接手应答，已有镜像要先停止并销毁。
        m_instance_replayer->release_image(global_image_id, on_finish);
        // 这里仅结束分派计数，不能据此判断镜像已释放。
        m_notify_op_tracker.finish_op();
      });

  // 排入队列前先让关闭流程能看到本次分派。
  m_notify_op_tracker.start_op();
  m_work_queue->queue(ctx, 0);
}

// 保留远端身份，将删除事件交给本地实例回放器判断。
template <typename I>
void InstanceWatcher<I>::handle_peer_image_removed(
    const std::string &global_image_id, const std::string &peer_mirror_uuid,
    Context *on_finish) {
  dout(10) << "global_image_id=" << global_image_id << ", "
           << "peer_mirror_uuid=" << peer_mirror_uuid << dendl;

  // 跨越工作队列保存镜像和远端站点标识。
  auto ctx = new LambdaContext(
      [this, peer_mirror_uuid, global_image_id, on_finish] (int r) {
        // 当前单对端实现通过重启重新检查远端是否消失。
        m_instance_replayer->remove_peer_image(global_image_id,
                                               peer_mirror_uuid, on_finish);
        // 分派已交接，实际重启由回放管理器跟踪。
        m_notify_op_tracker.finish_op();
      });

  // 在提交工作线程之前将分派纳入通知排空范围。
  m_notify_op_tracker.start_op();
  m_work_queue->queue(ctx, 0);
}

// 领导侧处理同步申请，将名额分配与复制结束分开应答。
template <typename I>
void InstanceWatcher<I>::handle_sync_request(const std::string &instance_id,
                                             const std::string &sync_id,
                                             Context *on_finish) {
  dout(10) << "instance_id=" << instance_id << ", sync_id=" << sync_id << dendl;

  // 在同一临界区检查领导身份并向限流器登记，避免换届清理漏掉新申请。
  std::lock_guard locker{m_lock};

  // 收到投给旧领导的申请时，提示发起端重新选择目标。
  if (!is_leader()) {
    dout(10) << "sync request for non-leader" << dendl;
    // 异步交付过期错误，避免持锁回调应答路径。
    m_work_queue->queue(on_finish, -ESTALE);
    return;
  }

  // 限流器可能立即返回，通过工作队列避免反向通知重入观察者锁。
  Context *on_start = create_async_context_callback(
    m_work_queue, new LambdaContext(
      [this, instance_id, sync_id, on_finish] (int r) {
        dout(10) << "handle_sync_request: finish: instance_id=" << instance_id
                 << ", sync_id=" << sync_id << ", r=" << r << dendl;
        // 取得名额后先发反向启动通知，其应答可延迟到复制结束。
        if (r == 0) {
          notify_sync_start(instance_id, sync_id);
        }
        // 相同键已排队时旧回调被替换，旧申请按成功应答但不再发启动通知。
        if (r == -ENOENT) {
          r = 0;
        }
        // 原申请的应答让本地启动回调继续，无需等待反向通知返回。
        on_finish->complete(r);
      }));
  // 按命名空间与同步标识申请名额，满额时由限流器保留回调。
  m_image_sync_throttler->start_op(m_ioctx.get_namespace(), sync_id, on_start);
}

// 申请方收到反向启动通知后保留应答，供本地同步结束时归还名额。
template <typename I>
void InstanceWatcher<I>::handle_sync_start(const std::string &instance_id,
                                           const std::string &sync_id,
                                           Context *on_finish) {
  dout(10) << "instance_id=" << instance_id << ", sync_id=" << sync_id << dendl;

  // 查表和绑定应答与同步完成摘除使用同一把锁。
  std::lock_guard locker{m_lock};

  auto it = m_inflight_sync_reqs.find(sync_id);
  // 通知可能晚于本地取消或结束，此时立即应答以释放领导侧名额。
  if (it == m_inflight_sync_reqs.end()) {
    dout(5) << "not found" << dendl;
    m_work_queue->queue(on_finish, 0);
    return;
  }

  auto sync_ctx = it->second;

  // 同一同步标识已有等待者时，旧通知的应答不应释放新通知对应的名额。
  if (sync_ctx->on_complete != nullptr) {
    dout(5) << "duplicate request" << dendl;
    // 让旧应答返回过期，领导侧会跳过该次名额释放。
    m_work_queue->queue(sync_ctx->on_complete, -ESTALE);
  }

  // 只保留最新完成回调，实际启动由原申请的返回路径驱动。
  sync_ctx->on_complete = on_finish;
}

// 接管消息先登记应答，再决定是否需要执行接管。
template <typename I>
void InstanceWatcher<I>::handle_payload(const std::string &instance_id,
                                        const ImageAcquirePayload &payload,
                                        C_NotifyAck *on_notify_ack) {
  dout(10) << "image_acquire: instance_id=" << instance_id << ", "
           << "request_id=" << payload.request_id << dendl;

  // 使用发送方和消息序号查重，重复时只替换应答。
  auto on_finish = prepare_request(instance_id, payload.request_id,
                                   on_notify_ack);
  // 只有首次在途投递才交给回放管理器。
  if (on_finish != nullptr) {
    handle_image_acquire(payload.global_image_id, on_finish);
  }
}

// 释放消息复用在途去重，防止重投提前应答尚未完成的停止。
template <typename I>
void InstanceWatcher<I>::handle_payload(const std::string &instance_id,
                                        const ImageReleasePayload &payload,
                                        C_NotifyAck *on_notify_ack) {
  dout(10) << "image_release: instance_id=" << instance_id << ", "
           << "request_id=" << payload.request_id << dendl;

  // 同一请求的最新通知接收原释放操作的结果。
  auto on_finish = prepare_request(instance_id, payload.request_id,
                                   on_notify_ack);
  // 取得新回调才排入释放动作。
  if (on_finish != nullptr) {
    handle_image_release(payload.global_image_id, on_finish);
  }
}

// 远端删除事件按消息去重，保留镜像和站点两个业务标识。
template <typename I>
void InstanceWatcher<I>::handle_payload(const std::string &instance_id,
                                        const PeerImageRemovedPayload &payload,
                                        C_NotifyAck *on_notify_ack) {
  dout(10) << "remove_peer_image: instance_id=" << instance_id << ", "
           << "request_id=" << payload.request_id << dendl;

  // 查重只针对相同来源和序号，不合并不同轮次的删除事件。
  auto on_finish = prepare_request(instance_id, payload.request_id,
                                   on_notify_ack);
  // 首次投递触发回放器重查，重复投递等待原操作。
  if (on_finish != nullptr) {
    handle_peer_image_removed(payload.global_image_id, payload.peer_mirror_uuid,
                              on_finish);
  }
}

// 同步申请先按传输请求去重，再按同步标识申请限流。
template <typename I>
void InstanceWatcher<I>::handle_payload(const std::string &instance_id,
                                        const SyncRequestPayload &payload,
                                        C_NotifyAck *on_notify_ack) {
  dout(10) << "sync_request: instance_id=" << instance_id << ", "
           << "request_id=" << payload.request_id << dendl;

  // 登记原发送方，以便限流回调反向通知正确实例。
  auto on_finish = prepare_request(instance_id, payload.request_id,
                                   on_notify_ack);
  // 已有相同在途申请时不再占用第二个排队位置。
  if (on_finish == nullptr) {
    return;
  }

  // 由领导身份检查决定受理或要求重投。
  handle_sync_request(instance_id, payload.sync_id, on_finish);
}

// 反向启动通知也可能因长时间等待同步完成而重投。
template <typename I>
void InstanceWatcher<I>::handle_payload(const std::string &instance_id,
                                        const SyncStartPayload &payload,
                                        C_NotifyAck *on_notify_ack) {
  dout(10) << "sync_start: instance_id=" << instance_id << ", "
           << "request_id=" << payload.request_id << dendl;

  // 用通知序号识别重投，按同步标识关联业务是下一步。
  auto on_finish = prepare_request(instance_id, payload.request_id,
                                   on_notify_ack);
  // 相同请求仅更新应答对象，保留原本地完成回调。
  if (on_finish == nullptr) {
    return;
  }

  // 新请求才绑定延迟应答或替换同一同步标识的旧等待者。
  handle_sync_start(instance_id, payload.sync_id, on_finish);
}

// 未知载荷缺少可用的业务处理入口。
template <typename I>
void InstanceWatcher<I>::handle_payload(const std::string &instance_id,
                                        const UnknownPayload &payload,
                                        C_NotifyAck *on_notify_ack) {
  dout(5) << "unknown: instance_id=" << instance_id << dendl;

  // 只完成传输层应答，发送端不会把空载荷当成匹配结果。
  on_notify_ack->complete(0);
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::InstanceWatcher<librbd::ImageCtx>;
