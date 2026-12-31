// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_JOURNAL_PLAYER_H
#define CEPH_JOURNAL_JOURNAL_PLAYER_H

#include "include/int_types.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "common/AsyncOpTracker.h"
#include "common/Timer.h"
#include "journal/JournalMetadata.h"
#include "journal/ObjectPlayer.h"
#include "journal/Types.h"
#include "cls/journal/cls_journal_types.h"
#include <boost/none.hpp>
#include <boost/optional.hpp>
#include <map>

namespace journal {

class CacheManagerHandler;
class Entry;
class ReplayHandler;

// 从各条带的提交位置恢复读取顺序，向上层交付可回放条目。
class JournalPlayer {
public:
  // 用对象号和标签内坐标定位一条已提交记录。
  typedef cls::journal::ObjectPosition ObjectPosition;
  // 按提交先后组织的各条带位置列表。
  typedef cls::journal::ObjectPositions ObjectPositions;
  // 当前客户端在日志头保存的恢复起点。
  typedef cls::journal::ObjectSetPosition ObjectSetPosition;

  // 复制数据池上下文，持有元数据引用，借用回放和可选缓存接口。
  JournalPlayer(librados::IoCtx &ioctx, std::string_view object_oid_prefix,
                ceph::ref_t<JournalMetadata> journal_metadata,
                ReplayHandler* replay_handler,
                CacheManagerHandler *cache_manager_handler);
  // 关闭排空异步操作后才能析构。
  ~JournalPlayer();

  // 启动有限回放，读尽且无需补读时报告结束。
  void prefetch();
  // 启动持续回放，暂时无数据时按给定秒数轮询。
  void prefetch_and_watch(double interval);
  // 停止新读取，取消对象轮询并等待已登记操作退出。
  void shut_down(Context *on_finish);

  // 成功才交付条目与待确认编号，返回假时由通知区分等待和结束。
  bool try_pop_front(Entry *entry, uint64_t *commit_tid);

private:
  // 尚未完成恢复定位的条带槽位集合。
  typedef std::set<uint8_t> PrefetchSplayOffsets;
  // 每个槽位只跟踪一个当前对象读取器。
  typedef std::map<uint8_t, ceph::ref_t<ObjectPlayer>> SplayedObjectPlayers;
  // 将每条带已提交的位置关联到对应的槽位。
  typedef std::map<uint8_t, ObjectPosition> SplayedObjectPositions;
  // 按绝对对象号排除重复在途读取。
  typedef std::set<uint64_t> ObjectNumbers;

  // 读取阶段决定异步结果进入定位还是正常交付路径。
  enum State {
    // 尚未开始预取，或正准备从缓存等待中重新启动。
    STATE_INIT,
    // 已请求启动但还没有单对象读取预算。
    STATE_WAITCACHE,
    // 等待所有条带越过各自已提交的记录。
    STATE_PREFETCH,
    // 可以检查条带顺序并尝试出队。
    STATE_PLAYBACK,
    // 已报告错误，禁止继续交付。
    STATE_ERROR
  };

  // 持续回放无数据时按步骤检查条带和标签。
  enum WatchStep {
    // 优先补读下一条应当出现的槽位。
    WATCH_STEP_FETCH_CURRENT,
    // 再查新标签首条记录所在的零号槽位。
    WATCH_STEP_FETCH_FIRST,
    // 通过元数据确认是否已有更晚标签。
    WATCH_STEP_ASSERT_ACTIVE
  };

  // 普通对象读取的回调把绝对对象号带回状态机。
  struct C_Fetch : public Context {
    // 关闭等待跟踪器清零前保持该回放器存活。
    JournalPlayer *player;
    // 读取发起时的对象号，用于核销在途集合。
    uint64_t object_num;
    // 发出读取前登记关闭依赖。
    C_Fetch(JournalPlayer *p, uint64_t o) : player(p), object_num(o) {
      player->m_async_op_tracker.start_op();
    }
    // 读取完成处理返回后才释放计数。
    ~C_Fetch() override {
      player->m_async_op_tracker.finish_op();
    }
    // 把底层结果交给持锁的读取收尾入口。
    void finish(int r) override {
      player->handle_fetched(object_num, r);
    }
  };

  // 包装定时轮询，取消时也要经过同一完成路径。
  struct C_Watch : public Context {
    // 指向本次轮询所属的回放器。
    JournalPlayer *player;
    // 可能是当前槽位，也可能是额外探查的首槽对象。
    uint64_t object_num;
    // 定时等待和实际读取共用一次登记。
    C_Watch(JournalPlayer *player, uint64_t object_num)
      : player(player), object_num(object_num) {
      player->m_async_op_tracker.start_op();
    }
    // 轮询回调销毁时解除关闭等待。
    ~C_Watch() override {
      player->m_async_op_tracker.finish_op();
    }

    // 将轮询结果及实际探查对象一起交还状态机。
    void finish(int r) override {
      player->handle_watch(object_num, r);
    }
  };

  // 将共享缓存管理器下发的预算转给回放器。
  struct CacheRebalanceHandler : public journal::CacheRebalanceHandler {
    // 回调借用注册缓存的实例。
    JournalPlayer *player;

    // 注册前绑定预算调整的接收者。
    CacheRebalanceHandler(JournalPlayer *player) : player(player) {
    }

    // 参数是整个回放器的新字节预算，尚未按槽位均分。
    void handle_cache_rebalanced(uint64_t new_cache_bytes) override {
      player->handle_cache_rebalanced(new_cache_bytes);
    }
  };

  // 用于读取日志数据对象的池上下文。
  librados::IoCtx m_ioctx;
  // 从数据池上下文取得的进程环境。
  CephContext *m_cct = nullptr;
  // 拼接绝对对象编号前的公共名称部分。
  std::string m_object_oid_prefix;
  // 提供布局、提交位置、序号分配和异步设施的共享实例。
  ceph::ref_t<JournalMetadata> m_journal_metadata;
  // 上层提供的可读和结束通知接收者。
  ReplayHandler* m_replay_handler;
  // 为空时直接采用固定读取上限。
  CacheManagerHandler *m_cache_manager_handler;

  // 以池编号和对象前缀区分缓存注册项。
  std::string m_cache_name;
  // 嵌入式预算回调随回放器一起存在。
  CacheRebalanceHandler m_cache_rebalance_handler;
  // 单个对象每次读取的字节上限，等待初始分配时为零。
  uint64_t m_max_fetch_bytes;

  // 跟踪读取、轮询、标签检查和排队的预取启动。
  AsyncOpTracker m_async_op_tracker;

  // 串行化异步读取结果、消费出队、缓存调整和关闭状态变更。
  mutable ceph::mutex m_lock = ceph::make_mutex("JournalPlayer::m_lock");
  // 初始阶段只能由预取入口启动。
  State m_state = STATE_INIT;
  // 下一条应从哪个组内槽位取出，按条带宽度循环。
  uint8_t m_splay_offset = 0;

  // 是否在追到尾部后继续等待追加。
  bool m_watch_enabled = false;
  // 对象轮询或标签检查在途时禁止并发启动下一步。
  bool m_watch_scheduled = false;
  // 常规对象轮询的延迟秒数，立即补读用零。
  double m_watch_interval = 0;
  // 下次轮询要检查的对象或标签。
  WatchStep m_watch_step = WATCH_STEP_FETCH_CURRENT;
  // 标签已过期的提示，仍须补读当前对象确认没有剩余记录。
  bool m_watch_prune_active_tag = false;

  // 关闭后晚到的读取结果只做收尾。
  bool m_shut_down = false;
  // 已发出可读通知时抑制重复提醒，等待消费或补读重置。
  bool m_handler_notified = false;

  // 尚未收到普通读取回调的绝对对象号。
  ObjectNumbers m_fetch_object_numbers;

  // 所有槽位都完成定位后才能进入正常回放。
  PrefetchSplayOffsets m_prefetch_splay_offsets;
  // 槽位映射到当前集合或更早集合的读取器。
  SplayedObjectPlayers m_object_players;

  // 区分没有历史位置与恰好提交到零号对象。
  bool m_commit_position_valid = false;
  // 已提交列表首项，决定预取后从哪个槽位继续。
  ObjectPosition m_commit_position;
  // 每个槽位仍需跳过的提交点，找到后移除。
  SplayedObjectPositions m_commit_positions;
  // 最近确认的活动集合，变化时要复查旧对象尾部。
  uint64_t m_active_set = 0;

  // 当前接续的标签号，空值与有效的标签零不同。
  boost::optional<uint64_t> m_active_tag_tid = boost::none;
  // 已清理的最大标签号，过滤补读中再次出现的旧记录。
  boost::optional<uint64_t> m_prune_tag_tid = boost::none;

  // 前进一个槽位并重置轮询步骤。
  void advance_splay_object();

  // 无轮询且无普通读取在途时才能统一判断条带状态。
  bool is_object_set_ready() const;
  // 检查队首是否可交付，必要时清理旧标签并重新定位。
  bool verify_playback_ready();
  // 从所有条带的缓存头部移除指定标签的连续记录。
  void prune_tag(uint64_t tag_tid);
  // 结束原标签并回到首槽，可选地指定后继标签。
  void prune_active_tag(const boost::optional<uint64_t>& tag_tid);

  // 取当前消费槽位的读取器。
  ceph::ref_t<ObjectPlayer> get_object_player() const;
  // 按绝对对象号查槽位，同时核对对象没有被替换。
  ceph::ref_t<ObjectPlayer> get_object_player(uint64_t object_number) const;
  // 返回真表示已用下一集合的同槽对象接替空对象。
  bool remove_empty_object_player(const ceph::ref_t<ObjectPlayer> &object_player);

  // 按当前阶段分派读取结果，负值转入错误状态。
  void process_state(uint64_t object_number, int r);
  // 跳过历史记录并等待全部槽位就绪。
  int process_prefetch(uint64_t object_number);
  // 补读完成后重新判断是否可通知上层。
  int process_playback(uint64_t object_number);

  // 创建指定对象的读取器并安装到槽位。
  void fetch(uint64_t object_num);
  // 复用读取器已有的偏移和缓冲继续读取。
  void fetch(const ceph::ref_t<ObjectPlayer> &object_player);
  // 先核销在途对象号，再决定是否推进回放。
  void handle_fetched(uint64_t object_num, int r);
  // 持续模式安排轮询，有限模式补读或结束。
  void refetch(bool immediate);

  // 在对象轮询与标签检查之间选择一个异步动作。
  void schedule_watch(bool immediate);
  // 接收对象轮询或取消结果，选择下个检查步骤。
  void handle_watch(uint64_t object_num, int r);
  // 标签过期时先记录提示，再安排对象复查。
  void handle_watch_assert_active(int r);

  // 通过工作队列提醒上层主动取记录。
  void notify_entries_available();
  // 通过工作队列报告读尽或回放错误。
  void notify_complete(int r);

  // 将总预算换算为单对象读取上限，必要时唤醒预取。
  void handle_cache_rebalanced(uint64_t new_cache_bytes);
};

} // namespace journal

#endif // CEPH_JOURNAL_JOURNAL_PLAYER_H
