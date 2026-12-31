// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_INSTANCE_WATCHER_H
#define CEPH_RBD_MIRROR_INSTANCE_WATCHER_H

#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "common/AsyncOpTracker.h"
#include "librbd/Watcher.h"
#include "librbd/managed_lock/Types.h"
#include "tools/rbd_mirror/instance_watcher/Types.h"

namespace librbd {

class AsioEngine;
class ImageCtx;
template <typename> class ManagedLock;

} // namespace librbd

namespace rbd {
namespace mirror {

template <typename> class InstanceReplayer;
template <typename> class Throttler;
template <typename> struct Threads;

// 在实例专属对象上接收镜像分配通知，并协调跨实例同步限流。
template <typename ImageCtxT = librbd::ImageCtx>
class InstanceWatcher : protected librbd::Watcher {
  using librbd::Watcher::unregister_watch; // Silence overloaded virtual warning
public:
  // 异步读取领导对象中的实例名单，调用方保持输出容器有效。
  static void get_instances(librados::IoCtx &io_ctx,
                            std::vector<std::string> *instance_ids,
                            Context *on_finish);
  // 为指定实例建立临时观察者，尝试破锁并移除登记。
  static void remove_instance(librados::IoCtx &io_ctx,
                              librbd::AsioEngine& asio_engine,
                              const std::string &instance_id,
                              Context *on_finish);

  // 使用本地连接的实例标识创建常驻观察者。
  static InstanceWatcher *create(
    librados::IoCtx &io_ctx, librbd::AsioEngine& asio_engine,
    InstanceReplayer<ImageCtxT> *instance_replayer,
    Throttler<ImageCtxT> *image_sync_throttler);
  // 所有通知和同步登记收尾后才能删除观察者。
  void destroy() {
    delete this;
  }

  // 显式实例标识允许清退路径定位其他实例的对象。
  InstanceWatcher(librados::IoCtx &io_ctx, librbd::AsioEngine& asio_engine,
                  InstanceReplayer<ImageCtxT> *instance_replayer,
                  Throttler<ImageCtxT> *image_sync_throttler,
                  const std::string &instance_id);
  // 析构时验证请求集合为空并销毁托管锁。
  ~InstanceWatcher() override;

  // 返回观察对象对应的实例标识，供应答匹配。
  inline std::string &get_instance_id() {
    return m_instance_id;
  }

  // 同步等待注册、监听和取锁结果。
  int init();
  // 同步等待释放资源和通知排空。
  void shut_down();

  // 异步登记实例，成功取得实例锁后报告就绪。
  void init(Context *on_finish);
  // 从关闭托管锁开始撤销监听和登记。
  void shut_down(Context *on_finish);
  // 清退其他实例时从查询持锁者开始，跳过注册。
  void remove(Context *on_finish);

  // 通知目标实例接管全局镜像，回调表示接管请求已应答。
  void notify_image_acquire(const std::string &instance_id,
                            const std::string &global_image_id,
                            Context *on_notify_ack);
  // 通知目标实例停止并释放该镜像。
  void notify_image_release(const std::string &instance_id,
                            const std::string &global_image_id,
			    Context *on_notify_ack);
  // 向持有分配的实例传递远端站点和消失的镜像标识。
  void notify_peer_image_removed(const std::string &instance_id,
                                 const std::string &global_image_id,
                                 const std::string &peer_mirror_uuid,
                                 Context *on_notify_ack);

  // 向当前领导申请同步，启动回调与同步结束应答分开。
  void notify_sync_request(const std::string &sync_id, Context *on_sync_start);
  // 仅在启动回调尚未取走时接受取消，返回值表示是否接手。
  bool cancel_sync_request(const std::string &sync_id);
  // 结束本地同步登记，并完成可能在等待的启动通知。
  void notify_sync_complete(const std::string &sync_id);

  // 按目标取消定向通知，保留可随领导变更重发的请求。
  void cancel_notify_requests(const std::string &instance_id);

  // 成为领导后允许挂起请求转发给自身。
  void handle_acquire_leader();
  // 失去领导身份时清理本命名空间的限流记录。
  void handle_release_leader();
  // 更新领导地址，非空时唤醒等待选举的通知。
  void handle_update_leader(const std::string &leader_instance_id);

private:
  /**
   * @verbatim
   *
   *       BREAK_INSTANCE_LOCK -------\
   *          ^                       |
   *          |               (error) |
   *       GET_INSTANCE_LOCKER  * * *>|
   *          ^ (remove)              |
   *          |                       |
   * <uninitialized> <----------------+---- WAIT_FOR_NOTIFY_OPS
   *    | (init)         ^            |        ^
   *    v        (error) *            |        |
   * REGISTER_INSTANCE * *     * * * *|* *> UNREGISTER_INSTANCE
   *    |                      *      |        ^
   *    v              (error) *      v        |
   * CREATE_INSTANCE_OBJECT  * *   * * * *> REMOVE_INSTANCE_OBJECT
   *    |                          *           ^
   *    v           (error)        *           |
   * REGISTER_WATCH  * * * * * * * *   * *> UNREGISTER_WATCH
   *    |                              *       ^
   *    v         (error)              *       |
   * ACQUIRE_LOCK  * * * * * * * * * * *    RELEASE_LOCK
   *    |                                      ^
   *    v       (shut_down)                    |
   * <watching> -------------------------------/
   *
   * @endverbatim
   */

  // 持有可重发的编码消息，直到得到最终结果或取消。
  struct C_NotifyInstanceRequest;
  // 连接同步申请的应答和反向启动通知的延迟应答。
  struct C_SyncRequest;

  // 字符串对的类型别名，当前请求索引另用请求结构。
  typedef std::pair<std::string, std::string> Id;

  // 将解码出的具体载荷分派给对应重载。
  struct HandlePayloadVisitor : public boost::static_visitor<void> {
    // 执行业务操作和管理应答的观察者。
    InstanceWatcher *instance_watcher;
    // 从通知来源取得的发送方标识。
    std::string instance_id;
    // 绑定本次通知编号和监听句柄的应答对象。
    C_NotifyAck *on_notify_ack;

    // 将来源和应答上下文一起带入载荷访问过程。
    HandlePayloadVisitor(InstanceWatcher *instance_watcher,
                         const std::string &instance_id,
                         C_NotifyAck *on_notify_ack)
      : instance_watcher(instance_watcher), instance_id(instance_id),
        on_notify_ack(on_notify_ack) {
    }

    // 按载荷类型选择处理函数，移交应答责任。
    template <typename Payload>
    inline void operator()(const Payload &payload) const {
      instance_watcher->handle_payload(instance_id, payload, on_notify_ack);
    }
  };

  // 接收端只对仍在执行的请求去重。
  struct Request {
    // 区分不同实例产生的相同序号。
    std::string instance_id;
    // 原发送方分配的请求号，重发时保持不变。
    uint64_t request_id;
    // 保存最近一次投递的应答对象，重复到达时替换旧值。
    C_NotifyAck *on_notify_ack = nullptr;

    // 仅用发送方和序号就能构造查找键。
    Request(const std::string &instance_id, uint64_t request_id)
      : instance_id(instance_id), request_id(request_id) {
    }

    // 先比较发送方再比较序号，应答指针不影响去重。
    inline bool operator<(const Request &rhs) const {
      return instance_id < rhs.instance_id ||
        (instance_id == rhs.instance_id && request_id < rhs.request_id);
    }
  };

  // 此成员未参与本实现的调度，实际使用基类工作队列。
  Threads<ImageCtxT> *m_threads;
  // 处理本实例的镜像分配，临时清退观察者无需回放器。
  InstanceReplayer<ImageCtxT> *m_instance_replayer;
  // 领导侧按命名空间和同步标识限制并发，清退路径可为空。
  Throttler<ImageCtxT> *m_image_sync_throttler;
  // 实例对象名称的后缀，常驻观察者使用本地连接标识。
  std::string m_instance_id;

  // 保护生命周期回调、领导地址、通知索引和同步登记。
  mutable ceph::mutex m_lock;
  // 管理实例专属对象的排他锁，独立于领导选举锁。
  librbd::ManagedLock<ImageCtxT> *m_instance_lock;
  // 注册、正常关闭或清退共用的最终回调槽。
  Context *m_on_finish = nullptr;
  // 初始化失败后保留原错误，清理过程不覆盖它。
  int m_ret_val = 0;
  // 当前领导的实例标识，空串表示暂时无法路由。
  std::string m_leader_instance_id;
  // 清退时保存查询到的持锁者信息，传给强制破锁操作。
  librbd::managed_lock::Locker m_instance_locker;
  // 以当前目标和请求地址索引外发通知，换领导时迁移键。
  std::set<std::pair<std::string, C_NotifyInstanceRequest *>> m_notify_ops;
  // 等待外发通知和已排队的镜像分派动作退出。
  AsyncOpTracker m_notify_op_tracker;
  // 持锁递增的本地请求序号，首次使用一。
  uint64_t m_request_seq = 0;
  // 接收端正在执行的请求集合，业务回调取走应答后删除。
  std::set<Request> m_requests;
  // 领导未知时保留等待重新路由的外发请求。
  std::set<C_NotifyInstanceRequest *> m_suspended_ops;
  // 以本地同步标识关联申请、取消及延迟应答。
  std::map<std::string, C_SyncRequest *> m_inflight_sync_reqs;

  // 调用者持锁比较领导地址与本实例标识。
  inline bool is_leader() const {
    return m_leader_instance_id == m_instance_id;
  }

  // 在领导对象中添加实例登记。
  void register_instance();
  // 登记失败直接返回，成功后创建专属对象。
  void handle_register_instance(int r);

  // 排他创建用于监听和加锁的实例对象。
  void create_instance_object();
  // 创建失败只撤销登记，不删除已存在的对象。
  void handle_create_instance_object(int r);

  // 通过基类监听实例对象的通知。
  void register_watch();
  // 监听成功继续取锁，失败删除本次创建的对象。
  void handle_register_watch(int r);

  // 申请实例对象的排他锁。
  void acquire_lock();
  // 取锁成功完成初始化，失败从撤销监听开始回退。
  void handle_acquire_lock(int r);

  // 关闭托管锁并等待释放回调。
  void release_lock();
  // 释放出错也继续撤销监听。
  void handle_release_lock(int r);

  // 停止接收实例对象上的通知。
  void unregister_watch();
  // 监听注销返回后继续移除对象。
  void handle_unregister_watch(int r);

  // 删除实例专属对象，正常退出和清退共用。
  void remove_instance_object();
  // 对象已经不存在也继续撤销登记。
  void handle_remove_instance_object(int r);

  // 从领导对象移除实例标识。
  void unregister_instance();
  // 注销结束后进入通知排空阶段。
  void handle_unregister_instance(int r);

  // 取消未完通知并等待操作计数归零。
  void wait_for_notify_ops();
  // 将先前保存的生命周期结果交还调用者。
  void handle_wait_for_notify_ops(int r);

  // 读取待清退实例对象上的持锁者。
  void get_instance_locker();
  // 找到持锁者才尝试破锁，否则直接进入删除流程。
  void handle_get_instance_locker(int r);

  // 对查到的持锁者发起强制破锁。
  void break_instance_lock();
  // 无论破锁结果如何都继续清理对象。
  void handle_break_instance_lock(int r);

  // 将等待领导地址的请求加入挂起集合。
  void suspend_notify_request(C_NotifyInstanceRequest *req);
  // 只唤醒仍在挂起集合中的单个请求，取消时也走此入口。
  bool unsuspend_notify_request(C_NotifyInstanceRequest *req);
  // 取走当前全部挂起请求并重新判断路由。
  void unsuspend_notify_requests();

  // 已持锁时按同步标识摘除记录，异步完成第二阶段。
  void notify_sync_complete(const ceph::mutex& lock, const std::string &sync_id);
  // 将申请结果转换为本地启动回调，取消时主动结束登记。
  void handle_notify_sync_request(C_SyncRequest *sync_ctx, int r);
  // 交付反向启动通知等待的应答。
  void handle_notify_sync_complete(C_SyncRequest *sync_ctx, int r);

  // 领导向申请方发送启动通知，以其回执决定何时释放名额。
  void notify_sync_start(const std::string &instance_id,
                         const std::string &sync_id);

  // 首次投递返回业务回调，重复投递只更新应答目标并返回空。
  Context *prepare_request(const std::string &instance_id, uint64_t request_id,
                           C_NotifyAck *on_notify_ack);
  // 从在途集合取出最新应答并编码业务结果。
  void complete_request(const std::string &instance_id, uint64_t request_id,
                        int r);

  // 解码通知并用传输层来源标识分派载荷。
  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist &bl) override;

  // 将接管动作排入工作队列。
  void handle_image_acquire(const std::string &global_image_id,
                            Context *on_finish);
  // 委托回放管理器完成释放后应答。
  void handle_image_release(const std::string &global_image_id,
                            Context *on_finish);
  // 通知回放管理器重新检查已移除的远端镜像。
  void handle_peer_image_removed(const std::string &global_image_id,
                                 const std::string &peer_mirror_uuid,
                                 Context *on_finish);

  // 领导侧申请限流名额，旧领导返回过期错误。
  void handle_sync_request(const std::string &instance_id,
                           const std::string &sync_id, Context *on_finish);
  // 申请侧保留启动通知的应答，直到本地同步结束。
  void handle_sync_start(const std::string &instance_id,
                         const std::string &sync_id, Context *on_finish);

  // 对接管消息去重后按全局镜像标识分派。
  void handle_payload(const std::string &instance_id,
                      const instance_watcher::ImageAcquirePayload &payload,
                      C_NotifyAck *on_notify_ack);
  // 对释放消息去重，避免并发停止同一请求。
  void handle_payload(const std::string &instance_id,
                      const instance_watcher::ImageReleasePayload &payload,
                      C_NotifyAck *on_notify_ack);
  // 对远端删除消息去重后保留站点标识。
  void handle_payload(const std::string &instance_id,
                      const instance_watcher::PeerImageRemovedPayload &payload,
                      C_NotifyAck *on_notify_ack);
  // 以发送方和请求号识别重发的同步申请。
  void handle_payload(const std::string &instance_id,
                      const instance_watcher::SyncRequestPayload &payload,
                      C_NotifyAck *on_notify_ack);
  // 识别反向启动消息并关联本地同步登记。
  void handle_payload(const std::string &instance_id,
                      const instance_watcher::SyncStartPayload &payload,
                      C_NotifyAck *on_notify_ack);
  // 不识别的载荷只返回空应答。
  void handle_payload(const std::string &instance_id,
                      const instance_watcher::UnknownPayload &payload,
                      C_NotifyAck *on_notify_ack);
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_INSTANCE_WATCHER_H
