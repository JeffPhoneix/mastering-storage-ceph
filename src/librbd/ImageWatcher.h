// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_WATCHER_H
#define CEPH_LIBRBD_IMAGE_WATCHER_H

#include "cls/rbd/cls_rbd_types.h"
#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "include/Context.h"
#include "include/rbd/librbd.hpp"
#include "librbd/Operations.h"
#include "librbd/Watcher.h"
#include "librbd/WatchNotifyTypes.h"
#include "librbd/exclusive_lock/Policy.h"
#include "librbd/internal.h"
#include <functional>
#include <set>
#include <string>
#include <utility>

class entity_name_t;

namespace librbd {

class ImageCtx;
template <typename> class TaskFinisher;

// 监听镜像头对象，在请求方和独占锁持有方之间传递操作、进度和结果。
template <typename ImageCtxT = ImageCtx>
class ImageWatcher : public Watcher {
public:
  // 绑定元数据池和镜像头，实际注册由镜像打开流程发起。
  ImageWatcher(ImageCtxT& image_ctx);
  // 镜像关闭流程排空回调后才可销毁任务调度器。
  ~ImageWatcher() override;

  // 注销监听并等待本层跟踪的完成通知和解冻工作收尾。
  void unregister_watch(Context *on_finish) override;
  // 阻止后续通知进入业务处理，并让普通远程请求重新选择执行端。
  void block_notifies(Context *on_finish) override;

  // 委托持锁端展平克隆，通过进度回调报告处理量。
  void notify_flatten(uint64_t request_id, ProgressContext &prog_ctx,
                      Context *on_finish);
  // 目标大小以字节计，只有允许缩小时才可减小容量。
  void notify_resize(uint64_t request_id, uint64_t size, bool allow_shrink,
                     ProgressContext &prog_ctx, Context *on_finish);
  // 将快照命名空间、名称和创建标志一并传给执行端。
  void notify_snap_create(uint64_t request_id,
                          const cls::rbd::SnapshotNamespace &snap_namespace,
			  const std::string &snap_name,
                          uint64_t flags,
                          ProgressContext &prog_ctx,
			  Context *on_finish);
  // 用源快照编号指定改名对象，目标只需提供新名称。
  void notify_snap_rename(uint64_t request_id,
                          const snapid_t &src_snap_id,
                          const std::string &dst_snap_name,
                          Context *on_finish);
  // 由持锁端按命名空间和名称解析待删除快照。
  void notify_snap_remove(uint64_t request_id,
                          const cls::rbd::SnapshotNamespace &snap_namespace,
			  const std::string &snap_name,
			  Context *on_finish);
  // 请求保护指定快照，操作结果通过完成回调返回。
  void notify_snap_protect(uint64_t request_id,
                           const cls::rbd::SnapshotNamespace &snap_namespace,
			   const std::string &snap_name,
			   Context *on_finish);
  // 请求解除保护，子镜像依赖检查留给执行端。
  void notify_snap_unprotect(uint64_t request_id,
                             const cls::rbd::SnapshotNamespace &snap_namespace,
			     const std::string &snap_name,
			     Context *on_finish);
  // 转发重建对象映射的请求并接收远程进度。
  void notify_rebuild_object_map(uint64_t request_id,
                                 ProgressContext &prog_ctx, Context *on_finish);
  // 将镜像新名称交给持锁端更新。
  void notify_rename(uint64_t request_id,
                     const std::string &image_name, Context *on_finish);

  // 对掩码选中的特性统一启用或禁用。
  void notify_update_features(uint64_t request_id,
                              uint64_t features, bool enabled,
                              Context *on_finish);

  // 请求持锁端执行迁移，并向发起者回传进度。
  void notify_migrate(uint64_t request_id, ProgressContext &prog_ctx,
                      Context *on_finish);

  // 以字节指定稀疏化粒度，远端执行时沿用该值。
  void notify_sparsify(uint64_t request_id, size_t sparse_size,
                       ProgressContext &prog_ctx, Context *on_finish);

  // 本地取得独占锁后发布当前监听身份。
  void notify_acquired_lock();
  // 发布释放公告供等待者重新探测，消息不携带实际释放结果。
  void notify_released_lock();
  // 向现有持锁端请求让锁，实际获取仍由独占锁状态机推进。
  void notify_request_lock();

  // 异步广播头部变化，回调反映通知发送结果。
  void notify_header_update(Context *on_finish);
  // 未持有监听实例时可用元数据池和对象名同步广播。
  static void notify_header_update(librados::IoCtx &io_ctx,
                                   const std::string &oid);

  // 输出本轮静默请求编号，后续解除静默时必须沿用。
  void notify_quiesce(uint64_t *request_id, ProgressContext &prog_ctx,
                      Context *on_finish);
  // 广播解除静默，不等待各端本地恢复回调全部结束。
  void notify_unquiesce(uint64_t request_id, Context *on_finish);

  // 设置元数据，空字符串也是一个有效值。
  void notify_metadata_set(uint64_t request_id,
                           const std::string &key, const std::string &value,
                           Context *on_finish);
  // 删除元数据时省略值，接收端据此区分写入与删除。
  void notify_metadata_remove(uint64_t request_id,
                              const std::string &key, Context *on_finish);

private:
  // 任务类型决定排队时哪些重复工作可以合并。
  enum TaskCode {
    // 同一镜像只需保留一次待发送的让锁请求。
    TASK_CODE_REQUEST_LOCK,
    // 一次取消任务可覆盖所有普通远程等待者。
    TASK_CODE_CANCEL_ASYNC_REQUESTS,
    // 预留的重注册任务码，当前重连由 Watcher 基类调度。
    TASK_CODE_REREGISTER_WATCH,
    // 每个远程请求独立计算等待进度或结果的期限。
    TASK_CODE_ASYNC_REQUEST,
    // 同一请求尚未发送的进度通知可以合并。
    TASK_CODE_ASYNC_PROGRESS,
    // 为每轮静默单独安排兜底解冻。
    TASK_CODE_QUIESCE,
  };

  // 首项保存完成回调或静默应答，第二项为空标识静默请求。
  typedef std::pair<Context *, ProgressContext *> AsyncRequest;

  // 作为 TaskFinisher 的有序键，控制取消和去重的粒度。
  class Task {
  public:
    // 镜像级任务用类型即可唯一定位。
    Task(TaskCode task_code) : m_task_code(task_code) {}
    // 请求级任务还需携带来源客户端和请求序号。
    Task(TaskCode task_code, const watch_notify::AsyncRequestId &id)
      : m_task_code(task_code), m_async_request_id(id) {}

    // 比较规则同时决定两个任务能否占用同一队列项。
    inline bool operator<(const Task& rhs) const {
      // 不同类型的任务即使请求编号相同也独立排队。
      if (m_task_code != rhs.m_task_code) {
        return m_task_code < rhs.m_task_code;
      // 仅超时、进度和静默任务需要按请求进一步区分。
      } else if ((m_task_code == TASK_CODE_ASYNC_REQUEST ||
                  m_task_code == TASK_CODE_ASYNC_PROGRESS ||
                  m_task_code == TASK_CODE_QUIESCE) &&
                 m_async_request_id != rhs.m_async_request_id) {
        return m_async_request_id < rhs.m_async_request_id;
      }
      // 其余同类任务视为等价键。
      return false;
    }
  private:
    // 标识需要调度的工作种类。
    TaskCode m_task_code;
    // 请求级任务据此定位具体定时器或进度消息。
    watch_notify::AsyncRequestId m_async_request_id;
  };

  // 将执行端本地进度转换为请求方可识别的广播。
  class RemoteProgressContext : public ProgressContext {
  public:
    // 绑定接收请求的监听器并复制请求身份。
    RemoteProgressContext(ImageWatcher &image_watcher,
                          const watch_notify::AsyncRequestId &id)
      : m_image_watcher(image_watcher), m_async_request_id(id)
    {
    }

    // 沿用具体操作的计量单位，静默通知进度按尝试次数计。
    int update_progress(uint64_t offset, uint64_t total) override {
      // 将进度发送移出当前操作的回调栈。
      m_image_watcher.schedule_async_progress(m_async_request_id, offset,
                                              total);
      // 排队后允许本地操作继续，无需等待远端确认。
      return 0;
    }

  private:
    // 借用执行端监听器向镜像头发送通知。
    ImageWatcher &m_image_watcher;
    // 进度和最终结果使用相同的请求键。
    watch_notify::AsyncRequestId m_async_request_id;
  };

  // 持锁端用此回调把实际操作结果送回远程发起者。
  class RemoteContext : public Context {
  public:
    // 接管本次执行专用的进度适配器。
    RemoteContext(ImageWatcher &image_watcher,
      	          const watch_notify::AsyncRequestId &id,
      	          ProgressContext *prog_ctx)
      : m_image_watcher(image_watcher), m_async_request_id(id),
        m_prog_ctx(prog_ctx)
    {
    }

    // 操作结束后进度适配器随完成上下文一起释放。
    ~RemoteContext() override {
      delete m_prog_ctx;
    }

    // 将结果交给独立的完成通知任务。
    void finish(int r) override;

  private:
    // 由所属监听器跟踪完成通知的重发和收尾。
    ImageWatcher &m_image_watcher;
    // 保存原始请求身份，异步结束时无需再访问载荷。
    watch_notify::AsyncRequestId m_async_request_id;
    // 仅拥有执行端分配的进度对象。
    ProgressContext *m_prog_ctx;
  };

  // 跨越镜像刷新保存通知内容和应答所需标识。
  struct C_ProcessPayload;
  // 将延迟得到的业务结果编码进原通知的应答。
  struct C_ResponseMessage : public Context {
    // 持有待完成的应答上下文，发送时由 complete 消费。
    C_NotifyAck *notify_ack;

    // 从分发入口接手本次通知的应答责任。
    C_ResponseMessage(C_NotifyAck *notify_ack) : notify_ack(notify_ack) {
    }
    // 业务错误写入消息体，外层应答仍按正常发送完成。
    void finish(int r) override;
  };

  // 借用镜像的锁、状态机和 Operations 执行入口。
  ImageCtxT &m_image_ctx;

  // 本实例拥有调度器，用于按任务键排队、延时和取消。
  TaskFinisher<Task> *m_task_finisher;

  // 保护等待表、执行记录、结果缓存及过期索引之间的切换。
  ceph::shared_mutex m_async_request_lock;
  // 按请求身份保存本端发出的操作等待者和收到的静默应答。
  std::map<watch_notify::AsyncRequestId, AsyncRequest> m_async_requests;
  // 执行端已接收但尚未转入完成缓存的请求，防止重发时重复执行。
  std::set<watch_notify::AsyncRequestId> m_async_pending;
  // 保存已完成请求的业务返回码，供相同请求再次到达时查询。
  std::map<watch_notify::AsyncRequestId, int> m_async_complete;
  // 以过期时间和请求身份排序，同一时刻可有多条到期记录。
  std::set<std::pair<utime_t,
                     watch_notify::AsyncRequestId>> m_async_complete_expiration;

  // 将持锁身份的比较与替换放在同一临界区。
  ceph::mutex m_owner_client_id_lock;
  // 缓存最近获知的持锁身份，默认值表示未知。
  watch_notify::ClientId m_owner_client_id;

  // 注销时等待本层计数归零，涵盖刷新后分发、结果通知和静默恢复。
  AsyncOpTracker m_async_op_tracker;

  // 无需展示进度的普通请求仍传非空对象，以区别静默应答。
  NoOpProgressContext m_no_op_prog_ctx;

  // 此处仅声明注册回调，实际注册流程见基类 Watcher。
  void handle_register_watch(int r);

  // 将锁归属变化引起的批量取消移至任务队列。
  void schedule_cancel_async_requests();
  // 以要求重试的错误结束普通等待者，保留静默请求。
  void cancel_async_requests();

  // 调用方须持有身份锁才能更新持锁端缓存。
  void set_owner_client_id(const watch_notify::ClientId &client_id);
  // 组合客户端实例号和当前监听句柄，区分同一客户端的多次监听。
  watch_notify::ClientId get_client_id();

  // 根据持锁方的应答决定唤醒取锁流程或推迟再询问。
  void handle_request_lock(int r);
  // 可立即排队或按秒延迟，负延迟选择默认重试间隔。
  void schedule_request_lock(bool use_timer, int timer_delay = -1);

  // 广播后只接受一份非空持锁端应答。
  void notify_lock_owner(watch_notify::Payload *payload, Context *on_finish);

  // 持请求锁检查执行中和已完成两组记录。
  bool is_new_request(const watch_notify::AsyncRequestId &id) const;
  // 更新去重缓存，返回此前是否存在执行中记录。
  bool mark_async_request_complete(const watch_notify::AsyncRequestId &id,
                                   int r);
  // 竞争取走唯一完成回调，未命中表示已无等待者。
  Context *remove_async_request(const watch_notify::AsyncRequestId &id);
  // 已持写锁时可在同一临界区完成查表和移除。
  Context *remove_async_request(const watch_notify::AsyncRequestId &id,
                                ceph::shared_mutex &lock);
  // 首次发送或收到进度时重新计算等待期限。
  void schedule_async_request_timed_out(const watch_notify::AsyncRequestId &id);
  // 超时只结束本端等待，无法据此判断对端执行结果。
  void async_request_timed_out(const watch_notify::AsyncRequestId &id);
  // 先登记回调和进度对象，再通知持锁者执行。
  void notify_async_request(const watch_notify::AsyncRequestId &id,
                            watch_notify::Payload *payload,
                            ProgressContext& prog_ctx,
                            Context *on_finish);

  // 按请求合并排队中的进度更新。
  void schedule_async_progress(const watch_notify::AsyncRequestId &id,
                               uint64_t offset, uint64_t total);
  // 广播已完成量和总量，不收集应答内容。
  int notify_async_progress(const watch_notify::AsyncRequestId &id,
                            uint64_t offset, uint64_t total);
  // 在排队前计入注销需等待的在途工作。
  void schedule_async_complete(const watch_notify::AsyncRequestId &id, int r);
  // 发送业务结果并单独接收发送状态。
  void notify_async_complete(const watch_notify::AsyncRequestId &id, int r);
  // 根据发送状态重试或缓存原操作返回值。
  void handle_async_complete(const watch_notify::AsyncRequestId &request, int r,
                             int ret_val);

  // 只有新请求才输出执行用的完成和进度上下文。
  int prepare_async_request(const watch_notify::AsyncRequestId& id,
                            bool* new_request, Context** ctx,
                            ProgressContext** prog_ctx);

  // 仅首次收到静默请求时返回供本地静默流程调用的回调。
  Context *prepare_quiesce_request(const watch_notify::AsyncRequestId &request,
                                   C_NotifyAck *ack_ctx);
  // 通过取消对应的兜底定时器触发解冻。
  void prepare_unquiesce_request(const watch_notify::AsyncRequestId &request);
  // 注销时丢弃仍等待本地静默结果的应答。
  void cancel_quiesce_requests();

  // 复用请求身份按次数重试超时的静默广播。
  void notify_quiesce(const watch_notify::AsyncRequestId &async_request_id,
                      size_t attempt, size_t total_attempts,
                      ProgressContext &prog_ctx, Context *on_finish);

  // 统一检查锁策略和操作队列，返回值指示是否由分发层立即应答。
  bool handle_operation_request(
    const watch_notify::AsyncRequestId& async_request_id,
    exclusive_lock::OperationRequestType request_type, Operation operation,
    std::function<void(ProgressContext &prog_ctx, Context*)> execute,
    C_NotifyAck *ack_ctx);

  // 推进刷新序号，有应答时等待更新监听者排空。
  bool handle_payload(const watch_notify::HeaderUpdatePayload& payload,
                      C_NotifyAck *ctx);
  // 识别持锁端变化并唤醒正在等锁的状态机。
  bool handle_payload(const watch_notify::AcquiredLockPayload& payload,
                      C_NotifyAck *ctx);
  // 核对释放者身份，防止过时通知清掉新持锁端。
  bool handle_payload(const watch_notify::ReleasedLockPayload& payload,
                      C_NotifyAck *ctx);
  // 由本地持锁策略判断是否同意让锁。
  bool handle_payload(const watch_notify::RequestLockPayload& payload,
                      C_NotifyAck *ctx);
  // 只为仍在等待的请求续期并交付进度。
  bool handle_payload(const watch_notify::AsyncProgressPayload& payload,
                      C_NotifyAck *ctx);
  // 取走匹配的完成回调，忽略重复或迟到结果。
  bool handle_payload(const watch_notify::AsyncCompletePayload& payload,
                      C_NotifyAck *ctx);
  // 将解除克隆父依赖的操作交给执行端。
  bool handle_payload(const watch_notify::FlattenPayload& payload,
                      C_NotifyAck *ctx);
  // 绑定目标大小和缩小许可后进入调整容量队列。
  bool handle_payload(const watch_notify::ResizePayload& payload,
                      C_NotifyAck *ctx);
  // 识别强制提升产生的孤立镜像快照并选择准入类型。
  bool handle_payload(const watch_notify::SnapCreatePayload& payload,
                      C_NotifyAck *ctx);
  // 将源编号和新名称交给快照改名操作。
  bool handle_payload(const watch_notify::SnapRenamePayload& payload,
                      C_NotifyAck *ctx);
  // 对回收站快照使用单独的删除准入类型。
  bool handle_payload(const watch_notify::SnapRemovePayload& payload,
                      C_NotifyAck *ctx);
  // 转发指定命名空间内的快照保护操作。
  bool handle_payload(const watch_notify::SnapProtectPayload& payload,
                      C_NotifyAck *ctx);
  // 将解除保护交给独立的操作队列。
  bool handle_payload(const watch_notify::SnapUnprotectPayload& payload,
                      C_NotifyAck *ctx);
  // 把进度和完成回调传给对象映射重建流程。
  bool handle_payload(const watch_notify::RebuildObjectMapPayload& payload,
                      C_NotifyAck *ctx);
  // 在持锁端执行镜像改名。
  bool handle_payload(const watch_notify::RenamePayload& payload,
                      C_NotifyAck *ctx);
  // 将特性掩码和开关方向交给执行端。
  bool handle_payload(const watch_notify::UpdateFeaturesPayload& payload,
                      C_NotifyAck *ctx);
  // 由本地迁移请求接续远程进度报告。
  bool handle_payload(const watch_notify::MigratePayload& payload,
                      C_NotifyAck *ctx);
  // 把发起端选择的稀疏粒度交给执行端。
  bool handle_payload(const watch_notify::SparsifyPayload& payload,
                      C_NotifyAck *ctx);
  // 去重后通知本地静默监听者，延后应答。
  bool handle_payload(const watch_notify::QuiescePayload& payload,
                      C_NotifyAck *ctx);
  // 启动本地恢复后即可应答解除通知。
  bool handle_payload(const watch_notify::UnquiescePayload& payload,
                      C_NotifyAck *ctx);
  // 根据值是否存在选择设置或删除元数据。
  bool handle_payload(const watch_notify::MetadataUpdatePayload& payload,
                      C_NotifyAck *ctx);
  // 由有资格响应的客户端报告不支持的操作。
  bool handle_payload(const watch_notify::UnknownPayload& payload,
                      C_NotifyAck *ctx);
  // 按消息类型分派，并根据处理器返回值决定应答归属。
  void process_payload(uint64_t notify_id, uint64_t handle,
                       watch_notify::Payload *payload);

  // 兼容空载荷头更新，必要时先刷新镜像再分派。
  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist &bl) override;
  // 监听失效时清空持锁身份并交由基类恢复。
  void handle_error(uint64_t cookie, int err) override;
  // 重连回调中尝试更新锁凭据并补发本地更新提示。
  void handle_rewatch_complete(int r) override;

  // 编码时接管载荷，可选回调只接收通知状态。
  void send_notify(watch_notify::Payload *payload, Context *ctx = nullptr);

};

} // namespace librbd

extern template class librbd::ImageWatcher<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_WATCHER_H
