// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_STATE_H
#define CEPH_LIBRBD_IMAGE_STATE_H

#include "include/int_types.h"
#include "common/ceph_mutex.h"
#include <list>
#include <string>
#include <utility>
#include "cls/rbd/cls_rbd_types.h"

class Context;
class RWLock;

namespace librbd {

class QuiesceWatchCtx;
class QuiesceWatchers;
class ImageCtx;
class ImageUpdateWatchers;
class UpdateWatchCtx;

// 将镜像生命周期、元数据刷新和切换快照串行化，分别管理两类监听者。
template <typename ImageCtxT = ImageCtx>
class ImageState {
public:
  // 为一个镜像上下文建立独立动作队列。
  ImageState(ImageCtxT *image_ctx);
  // 仅允许在未初始化或已关闭时拆除状态机。
  ~ImageState();

  // 同步等待打开，失败时镜像上下文由完成路径回收。
  int open(uint64_t flags);
  // 按打开标志发起初始化并回报最终结果。
  void open(uint64_t flags, Context *on_finish);

  // 等到关闭完成再返回，原镜像上下文届时已释放。
  int close();
  // 将关闭排在已有动作之后，回调不能再使用原镜像。
  void close(Context *on_finish);

  // 收到元数据变更后推进序号，按状态决定是否转发。
  void handle_update_notification();

  // 判断本地视图是否落后或仍有可匹配的刷新动作。
  bool is_refresh_required() const;

  // 强制排入一次刷新并等待结果。
  int refresh();
  // 尝试复用排队的刷新，序号已追平时可直接返回。
  int refresh_if_required();
  // 异步刷新，即使没有新通知也可显式请求。
  void refresh(Context *on_finish);

  // 串行切换到指定快照或头版本。
  void snap_set(uint64_t snap_id, Context *on_finish);

  // 轮到锁操作时通知就绪，后续动作继续等待。
  void prepare_lock(Context *on_ready);
  // 锁处理方完成准备阶段后交还动作队列。
  void handle_prepare_lock_complete();

  // 注册元数据更新监听者并返回注销句柄。
  int register_update_watcher(UpdateWatchCtx *watcher, uint64_t *handle);
  // 停止新通知，已投递的调用退出后才通知注销完成。
  void unregister_update_watcher(uint64_t handle, Context *on_finish);
  // 同步等待指定更新监听者不再被队列引用。
  int unregister_update_watcher(uint64_t handle);
  // 在先前投递的更新通知之后执行完成回调。
  void flush_update_watchers(Context *on_finish);
  // 清空注册表并等待更新通知排空。
  void shut_down_update_watchers(Context *on_finish);

  // 注册可配合快照暂停和恢复的监听者。
  int register_quiesce_watcher(QuiesceWatchCtx *watcher, uint64_t *handle);
  // 同步等待静默监听者注销结果。
  int unregister_quiesce_watcher(uint64_t handle);
  // 请求所有监听者静默，等待显式应答汇总。
  void notify_quiesce(Context *on_finish);
  // 向未报告静默失败的监听者发送恢复通知。
  void notify_unquiesce(Context *on_finish);
  // 由监听者用注册句柄交回本轮静默结果。
  void quiesce_complete(uint64_t handle, int r);

private:
  // 稳定状态允许派发队首，过渡状态由当前动作独占。
  enum State {
    // 初始状态或打开失败后的回收状态。
    STATE_UNINITIALIZED,
    // 已打开，可以继续处理排队动作。
    STATE_OPEN,
    // 关闭已结束，即将释放镜像上下文。
    STATE_CLOSED,
    // 打开请求尚未回报。
    STATE_OPENING,
    // 关闭请求正在拆除镜像资源。
    STATE_CLOSING,
    // 等待元数据刷新结果。
    STATE_REFRESHING,
    // 正在更换读快照视图。
    STATE_SETTING_SNAP,
    // 已把执行权交给锁处理方。
    STATE_PREPARING_LOCK
  };

  // 决定队首动作由哪个请求或就绪回调推进。
  enum ActionType {
    // 初始化镜像资源。
    ACTION_TYPE_OPEN,
    // 终止镜像生命周期。
    ACTION_TYPE_CLOSE,
    // 按通知序号刷新元数据。
    ACTION_TYPE_REFRESH,
    // 切换到排队时指定的版本。
    ACTION_TYPE_SET_SNAP,
    // 为一次独立锁操作保留执行位置。
    ACTION_TYPE_LOCK
  };

  // 动作携带合并判据和执行时所需的参数。
  struct Action {
    // 不同类型绝不共用一次执行结果。
    ActionType action_type;
    // 入队时记录的变更序号，默认构造为零。
    uint64_t refresh_seq = 0;
    // 目标快照编号，默认选头版本。
    uint64_t snap_id = CEPH_NOSNAP;
    // 锁动作专用的就绪通知，与普通完成列表分离。
    Context *on_ready = nullptr;

    // 只传类型时其余字段取默认值，比较时也可能发生这种转换。
    Action(ActionType action_type) : action_type(action_type) {
    }
    // 按动作语义决定能否让多个调用方共享结果。
    inline bool operator==(const Action &action) const {
      // 先排除不同种类，避免比较无关参数。
      if (action_type != action.action_type) {
        return false;
      }
      switch (action_type) {
      case ACTION_TYPE_REFRESH:
        // 新通知到达后生成的刷新不能并入旧序号。
        return (refresh_seq == action.refresh_seq);
      case ACTION_TYPE_SET_SNAP:
        // 只有相同目标版本的切换才合并。
        return (snap_id == action.snap_id);
      case ACTION_TYPE_LOCK:
        // 每个锁处理方都需要单独的就绪通知。
        return false;
      default:
        // 打开和关闭仅按类型判断相等。
        return true;
      }
    }
  };

  // 保存共享同一结果的全部回调。
  typedef std::list<Context *> Contexts;
  // 一个动作和所有等待它结束的调用方。
  typedef std::pair<Action, Contexts> ActionContexts;
  // 队首保留正在执行的动作，后续动作按入队顺序推进。
  typedef std::list<ActionContexts> ActionsContexts;

  // 所属镜像在关闭或打开失败后由外部完成线程删除。
  ImageCtxT *m_image_ctx;
  // 当前阶段决定是否允许启动另一个动作。
  State m_state;

  // 同时保护状态、动作队列和通知序号。
  mutable ceph::mutex m_lock;
  // 可供后到请求合并的执行中及待执行动作。
  ActionsContexts m_actions_contexts;

  // 最近一次非重启刷新所记下的目标序号。
  uint64_t m_last_refresh;
  // 每次收到变更通知都递增，包括不转发的通知。
  uint64_t m_refresh_seq;

  // 管理元数据通知及其独立工作队列。
  ImageUpdateWatchers *m_update_watchers;
  // 管理静默应答计数和配对的恢复通知。
  QuiesceWatchers *m_quiesce_watchers;

  // 打开动作发送时使用的标志位组合。
  uint64_t m_open_flags;

  // 判断是否已有动作占用状态机。
  bool is_transition_state() const;
  // 已关闭或队尾已经安排关闭时返回真。
  bool is_closed() const;

  // 逆向查找与默认刷新动作比较相等的队列项。
  const Action *find_pending_refresh() const;

  // 合并相等动作或追加新项，保留每个非空回调。
  void append_context(const Action &action, Context *context);
  // 持锁选择队首，由各发送函数释放锁。
  void execute_next_action_unlock();
  // 登记动作并在空闲时启动，返回时不再持锁。
  void execute_action_unlock(const Action &action, Context *context);
  // 移除队首并发布状态，锁外交付结果或安排销毁。
  void complete_action_unlock(State next_state, int r);

  // 建立打开请求并在锁外发送。
  void send_open_unlock();
  // 按打开结果决定进入可用状态还是回收。
  void handle_open(int r);

  // 进入关闭阶段后将资源拆除交给关闭请求。
  void send_close_unlock();
  // 关闭报错也结束上下文生命周期。
  void handle_close(int r);

  // 启动常规刷新并保留队首的目标序号。
  void send_refresh_unlock();
  // 按刷新返回值更新序号和唤醒等待者。
  void handle_refresh(int r);

  // 用队首快照号发起版本切换。
  void send_set_snap_unlock();
  // 将切换结果交还所有合并的调用方。
  void handle_set_snap(int r);

  // 解锁后通知锁处理方可以继续。
  void send_prepare_lock_unlock();

};

} // namespace librbd

extern template class librbd::ImageState<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_STATE_H
