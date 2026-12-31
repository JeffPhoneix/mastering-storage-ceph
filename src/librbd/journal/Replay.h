// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_REPLAY_H
#define CEPH_LIBRBD_JOURNAL_REPLAY_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/Context.h"
#include "common/ceph_mutex.h"
#include "librbd/io/Types.h"
#include "librbd/journal/Types.h"
#include <list>
#include <unordered_set>
#include <unordered_map>

namespace librbd {

class ImageCtx;
namespace io { struct AioCompletion; }

namespace journal {

// 本地恢复和日志镜像复制共用的事件执行器，提交位置由各自调用方维护。
template <typename ImageCtxT = ImageCtx>
class Replay {
public:
  // 创建绑定目标镜像的执行器，所有者负责排空后释放。
  static Replay *create(ImageCtxT &image_ctx) {
    return new Replay(image_ctx);
  }

  // 借用应用事件的目标镜像。
  Replay(ImageCtxT &image_ctx);
  // 销毁时不得遗留异步请求和待通知的事件。
  ~Replay();

  // 从迭代器当前位置解出一条事件，损坏时返回 -EBADMSG。
  int decode(bufferlist::const_iterator *it, EventEntry *event_entry);
  // 分开通知何时可继续取事件以及本条能否提交。
  void process(const EventEntry &event_entry,
               Context *on_ready, Context *on_safe);

  // 停止接收新修改，按取消标志处理等待中的操作并等待在途工作结束。
  void shut_down(bool cancel_ops, Context *on_finish);
  // 为此前的异步修改建立刷新边界，允许后续继续重放。
  void flush(Context *on_finish);

  // 操作达到可放行后续事件的阶段时登记恢复执行的回调。
  void replay_op_ready(uint64_t op_tid, Context *on_resume);

private:
  // 按返回码区分日志记录的失败与本次执行的可忽略错误。
  typedef std::unordered_set<int> ReturnValues;

  // 用一份状态关联同一操作的开始事件、结束事件和实际执行。
  struct OpEvent {
    // 为真表示操作已提前启动，结束记录到来时要恢复其状态机。
    bool op_in_progress = false;
    // 正常关闭时不再等待结束记录，准备好后直接继续。
    bool finish_on_ready = false;
    // 保存延迟启动的操作或已启动操作的恢复入口。
    Context *on_op_finish_event = nullptr;
    // 暂扣开始事件的放行通知，直到操作准备好或提前失败。
    Context *on_start_ready = nullptr;
    // 操作结束才向开始事件回报能否提交。
    Context *on_start_safe = nullptr;
    // 收到结束事件后保存的取下一条许可。
    Context *on_finish_ready = nullptr;
    // 与开始记录一起接收操作最终结果的结束记录回调。
    Context *on_finish_safe = nullptr;
    // 按操作编号结算的回调，未启动即失败时需显式释放。
    Context *on_op_complete = nullptr;
    // 允许忽略的原日志结束错误，仅供尚未启动的操作判断。
    ReturnValues op_finish_error_codes;
    // 结算时可视为重复执行成功的错误集合。
    ReturnValues ignore_error_codes;
  };

  // 表示一组操作事务编号。
  typedef std::list<uint64_t> OpTids;
  // 按登记顺序保存同一刷新批次的回调。
  typedef std::list<Context *> Contexts;
  // 按回调地址识别已成功修改且尚待刷新的条目。
  typedef std::unordered_set<Context *> ContextSet;
  // 以操作事务编号配对开始和结束记录。
  typedef std::unordered_map<uint64_t, OpEvent> OpEvents;

  // 将异步管理操作结果送回对应事务。
  struct C_OpOnComplete : public Context {
    // 持有该事务表的重放执行器。
    Replay *replay;
    // 发起操作时保留的配对键。
    uint64_t op_tid;
    // 固定完成后定位事务所需的信息。
    C_OpOnComplete(Replay *replay, uint64_t op_tid)
      : replay(replay), op_tid(op_tid) {
    }
    // 将结果交回执行器统一完成两条日志记录。
    void finish(int r) override {
      replay->handle_op_complete(op_tid, r);
    }
  };

  // 承接修改应答，将取下一条和提交许可分开处理。
  struct C_AioModifyComplete : public Context {
    // 维护批次和水位的执行器。
    Replay *replay;
    // 达到高水位时由执行器暂存，此处可为空。
    Context *on_ready;
    // 失败时直接通知，成功时等对应刷新完成。
    Context *on_safe;
    // 本类修改可视作成功的返回值。
    std::set<int> filters;
    // 保存本次修改的双回调及错误过滤条件。
    C_AioModifyComplete(Replay *replay, Context *on_ready,
                        Context *on_safe, std::set<int> &&filters)
      : replay(replay), on_ready(on_ready), on_safe(on_safe),
        filters(std::move(filters)) {
    }
    // 将修改结果送入成功集合或失败通知路径。
    void finish(int r) override {
      replay->handle_aio_modify_complete(on_ready, on_safe, r, filters);
    }
  };

  // 保存一次刷新所覆盖的修改集合及刷新自身的通知。
  struct C_AioFlushComplete : public Context {
    // 负责扣减在途计数并唤醒等待者。
    Replay *replay;
    // 显式刷新自身的完成通知，内部批量刷新可为空。
    Context *on_flush_safe;
    // 此次刷新划定的修改回调列表，可能包含已失败项。
    Contexts on_safe_ctxs;
    // 固定本批回调，后来的写入归入下一批。
    C_AioFlushComplete(Replay *replay, Context *on_flush_safe,
                       Contexts &&on_safe_ctxs)
      : replay(replay), on_flush_safe(on_flush_safe),
        on_safe_ctxs(on_safe_ctxs) {
    }
    // 把刷新状态传给本批仍待通知的修改。
    void finish(int r) override {
      replay->handle_aio_flush_complete(on_flush_safe, on_safe_ctxs, r);
    }
  };

  // 根据日志变体的实际类型选择对应事件处理函数。
  struct EventVisitor {
    // 在同一目标镜像上执行不同类型事件。
    Replay *replay;
    // 通知上游何时可取下一条。
    Context *on_ready;
    // 通知上游本条是否可以推进提交位置。
    Context *on_safe;

    // 绑定这条记录的两种完成通知。
    EventVisitor(Replay *_replay, Context *_on_ready, Context *_on_safe)
      : replay(_replay), on_ready(_on_ready), on_safe(_on_safe) {
    }

    // 将具体事件及双回调交给匹配的重载。
    template <typename Event>
    inline void operator()(const Event &event) const {
      replay->handle_event(event, on_ready, on_safe);
    }
  };

  // 目标镜像提供独占锁状态、操作接口和异步队列。
  ImageCtxT &m_image_ctx;

  // 保护批次、操作配对表、在途计数和关闭等待者。
  ceph::mutex m_lock = ceph::make_mutex("Replay<I>::m_lock");

  // 已建立而尚未完成的刷新请求数。
  uint64_t m_in_flight_aio_flush = 0;
  // 已登记但所属刷新尚未结算的修改条数，包含已应答项。
  uint64_t m_in_flight_aio_modify = 0;
  // 尚未划入某次刷新的修改回调，按到达顺序积累。
  Contexts m_aio_modify_unsafe_contexts;
  // 修改已成功且仍待刷新确认的回调集合。
  ContextSet m_aio_modify_safe_contexts;

  // 以操作编号索引尚待配对或执行完成的状态。
  OpEvents m_op_events;
  // 包含已移出表但尚在通知回调的管理操作。
  uint64_t m_in_flight_op_events = 0;

  // 置位后拒绝新建修改、刷新和管理操作。
  bool m_shut_down = false;
  // 关闭时等待最后一个在途操作或刷新交付的通知。
  Context *m_flush_ctx = nullptr;
  // 到达高水位时暂存的唯一放行通知。
  Context *m_on_aio_ready = nullptr;

  // 在目标数据区按记录的粒度丢弃范围。
  void handle_event(const AioDiscardEvent &event, Context *on_ready,
                    Context *on_safe);
  // 重放普通写并按批次等待刷新。
  void handle_event(const AioWriteEvent &event, Context *on_ready,
                    Context *on_safe);
  // 用记录的模式填充整个目标范围。
  void handle_event(const AioWriteSameEvent &event, Context *on_ready,
                    Context *on_safe);
  // 重放比较写并过滤比较不匹配。
  void handle_event(const AioCompareAndWriteEvent &event, Context *on_ready,
                    Context *on_safe);
  // 为此前修改建立显式刷新边界。
  void handle_event(const AioFlushEvent &event, Context *on_ready,
                    Context *on_safe);
  // 按事务编号恢复、启动或取消匹配的操作。
  void handle_event(const OpFinishEvent &event, Context *on_ready,
                    Context *on_safe);
  // 提前启动快照创建并等到可继续重放。
  void handle_event(const SnapCreateEvent &event, Context *on_ready,
                    Context *on_safe);
  // 延迟删除快照，允许目标已不存在。
  void handle_event(const SnapRemoveEvent &event, Context *on_ready,
                    Context *on_safe);
  // 按快照编号重放改名。
  void handle_event(const SnapRenameEvent &event, Context *on_ready,
                    Context *on_safe);
  // 延迟执行快照保护并处理重复保护。
  void handle_event(const SnapProtectEvent &event, Context *on_ready,
                    Context *on_safe);
  // 分别过滤原日志和本次取消保护的特定错误。
  void handle_event(const SnapUnprotectEvent &event, Context *on_ready,
                    Context *on_safe);
  // 等结束记录决定是否执行快照回滚。
  void handle_event(const SnapRollbackEvent &event, Context *on_ready,
                    Context *on_safe);
  // 重放镜像名称变更。
  void handle_event(const RenameEvent &event, Context *on_ready,
                    Context *on_safe);
  // 在后续写入前协调容量变化。
  void handle_event(const ResizeEvent &event, Context *on_ready,
                    Context *on_safe);
  // 重放解除父镜像依赖的操作。
  void handle_event(const FlattenEvent &event, Context *on_ready,
                    Context *on_safe);
  // 消费升降级标记，所有权由标签表达。
  void handle_event(const DemotePromoteEvent &event, Context *on_ready,
                    Context *on_safe);
  // 按记录更新快照数量上限。
  void handle_event(const SnapLimitEvent &event, Context *on_ready,
                    Context *on_safe);
  // 在继续分发前协调功能位变更。
  void handle_event(const UpdateFeaturesEvent &event, Context *on_ready,
                    Context *on_safe);
  // 设置元数据后按需刷新镜像状态。
  void handle_event(const MetadataSetEvent &event, Context *on_ready,
                    Context *on_safe);
  // 删除元数据并容忍键已消失。
  void handle_event(const MetadataRemoveEvent &event, Context *on_ready,
                    Context *on_safe);
  // 跳过已解码但未知的事件类型。
  void handle_event(const UnknownEvent &event, Context *on_ready,
                    Context *on_safe);

  // 修改应答时放行后续事件或直接报告失败。
  void handle_aio_modify_complete(Context *on_ready, Context *on_safe,
                                  int r, std::set<int> &filters);
  // 结算一个刷新批次并检查关闭条件。
  void handle_aio_flush_complete(Context *on_flush_safe, Contexts &on_safe_ctxs,
                                 int r);

  // 持锁登记新的操作编号和开始回调，拒绝时返回空。
  Context *create_op_context_callback(uint64_t op_tid, Context *on_ready,
                                      Context *on_safe, OpEvent **op_event);
  // 在锁外通知操作双方，再复查关闭等待。
  void handle_op_complete(uint64_t op_tid, int r);

  // 统计修改并返回是否需要在提交修改后追加刷新。
  io::AioCompletion *create_aio_modify_completion(Context *on_ready,
                                                  Context *on_safe,
                                                  io::aio_type_t aio_type,
                                                  bool *flush_required,
                                                  std::set<int> &&filters);
  // 持锁把待刷新列表划给新的刷新请求。
  io::AioCompletion *create_aio_flush_completion(Context *on_safe);
  // 这里只声明通用完成入口，修改和刷新实际分别由上面的专用回调接收。
  void handle_aio_completion(io::AioCompletion *aio_comp);

  // 起点已在镜像末尾或之外时以零个子请求完成。
  bool clipped_io(uint64_t image_offset, io::AioCompletion *aio_comp);

};

} // namespace journal
} // namespace librbd

extern template class librbd::journal::Replay<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_JOURNAL_REPLAY_H
