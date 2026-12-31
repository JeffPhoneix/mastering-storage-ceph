// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_OBJECT_PLAYER_H
#define CEPH_JOURNAL_OBJECT_PLAYER_H

#include "include/Context.h"
#include "include/interval_set.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include "common/RefCountedObj.h"
#include "journal/Entry.h"
#include <list>
#include <string>
#include <boost/noncopyable.hpp>
#include <boost/unordered_map.hpp>
#include "include/ceph_assert.h"

namespace journal {

// 从单个日志对象增量取数，向跨分条播放器提供完整条目。
class ObjectPlayer : public RefCountedObject {
public:
  // 按解码顺序保存尚未消费的记录。
  typedef std::list<Entry> Entries;
  // 以对象内字节偏移记录未通过校验的区间。
  typedef interval_set<uint64_t> InvalidRanges;

  // 上层据此决定是否以及何时再次读取该对象。
  enum RefetchState {
    // 上层已消费本次重读提示。
    REFETCH_STATE_NONE,
    // 已读到新字节，后续还需确认是否到达对象尾部。
    REFETCH_STATE_REQUIRED,
    // 提示轮询当前对象时将延迟降为零。
    REFETCH_STATE_IMMEDIATE
  };

  // 返回用于本次增量读取的完整对象名。
  inline const std::string &get_oid() const {
    return m_oid;
  }
  // 上层据此计算所属组和分条位置。
  inline uint64_t get_object_number() const {
    return m_object_num;
  }

  // 从上次读取终点继续，必要时内部续读再通知。
  void fetch(Context *on_finish);
  // 安排一次延迟读取，间隔以秒计，零表示尽快触发。
  void watch(Context *on_fetch, double interval);
  // 取消未触发的定时任务，已发出的读取由完成路径处理取消。
  void unwatch();

  // 复制队首供上层检查，调用前须确认非空。
  void front(Entry *entry) const;
  // 消费队首并同步移除去重索引。
  void pop_front();
  // 在解码锁下检查当前是否有完整条目可用。
  inline bool empty() const {
    std::lock_guard locker{m_lock};
    return m_entries.empty();
  }

  // 在同一时刻复制全部待消费条目。
  inline void get_entries(Entries *entries) {
    std::lock_guard locker{m_lock};
    *entries = m_entries;
  }
  // 返回当前判定的异常字节范围，半条记录续读后可能消失。
  inline void get_invalid_ranges(InvalidRanges *invalid_ranges) {
    std::lock_guard locker{m_lock};
    *invalid_ranges = m_invalid_ranges;
  }

  // 两种非空状态都要求上层考虑重读。
  inline bool refetch_required() const {
    return (get_refetch_state() != REFETCH_STATE_NONE);
  }
  // 返回上层调度使用的重读提示。
  inline RefetchState get_refetch_state() const {
    return m_refetch_state;
  }
  // 由上层在安排读取或切换活动组时更新提示。
  inline void set_refetch_state(RefetchState refetch_state) {
    m_refetch_state = refetch_state;
  }

  // 持锁修改单次读取的字节预算，已提交的操作不随之改变。
  inline void set_max_fetch_bytes(uint64_t max_fetch_bytes) {
    std::lock_guard locker{m_lock};
    m_max_fetch_bytes = max_fetch_bytes;
  }

private:
  FRIEND_MAKE_REF(ObjectPlayer);
  // 保存对象身份并借用上层的计时器及配套锁。
  ObjectPlayer(librados::IoCtx &ioctx, const std::string& object_oid_prefix,
               uint64_t object_num, SafeTimer &timer, ceph::mutex &timer_lock,
               uint8_t order, uint64_t max_fetch_bytes);
  // 销毁时不应有在途读取或未交付的轮询回调。
  ~ObjectPlayer() override;

  // 标签与标签内序号共同标识条目。
  typedef std::pair<uint64_t, uint64_t> EntryKey;
  // 仅为尚未消费的条目保存链表位置，便于原位替换。
  typedef boost::unordered_map<EntryKey, Entries::iterator> EntryKeys;

  // 每次异步读取独占结果缓冲，并可将最终回调转交续读。
  struct C_Fetch : public Context {
    // 保持播放器存活直到本次读取处理完毕。
    ceph::ref_t<ObjectPlayer> object_player;
    // 多次补读共用的最终通知目标。
    Context *on_finish;
    // 只接收这一次读取返回的新字节。
    bufferlist read_bl;
    // 在提交读取之前绑定播放器与外层通知。
    C_Fetch(ObjectPlayer *o, Context *ctx) : object_player(o), on_finish(ctx) {
    }
    // 解码后决定补读还是向调用者交付结果。
    void finish(int r) override;
  };
  // 将定时触发的读取转回轮询完成路径。
  struct C_WatchFetch : public Context {
    // 轮询已发出后由此引用维持播放器寿命。
    ceph::ref_t<ObjectPlayer> object_player;
    // 创建时接管一次轮询读取的生命周期。
    C_WatchFetch(ObjectPlayer *o) : object_player(o) {
    }
    // 在交付结果前复查是否已经取消。
    void finish(int r) override;
  };

  // 数据对象所在池的独立操作句柄。
  librados::IoCtx m_ioctx;
  // 日志内绝对对象编号。
  uint64_t m_object_num;
  // 前缀加编号形成的读取目标。
  std::string m_oid;
  // 来自数据池的进程上下文。
  CephContext *m_cct = nullptr;

  // 只调度下一次轮询，后续轮次由上层决定。
  SafeTimer &m_timer;
  // 串行化轮询登记、定时触发和取消。
  ceph::mutex &m_timer_lock;

  // 对象大小阶数，用于识别完整读取预算。
  uint8_t m_order;
  // 每次向对象请求的最大字节数。
  uint64_t m_max_fetch_bytes;

  // 本轮定时读取前的等待秒数。
  double m_watch_interval = 0;
  // 尚未触发的定时事件，开始读取前清空。
  Context *m_watch_task = nullptr;

  // 保护读取占用标记、缓冲、解码队列和索引。
  mutable ceph::mutex m_lock;
  // 同一对象一次只允许一个读取请求占用偏移。
  bool m_fetch_in_progress = false;
  // 未消费的原始字节，跨次读取保留不完整尾部。
  bufferlist m_read_bl;
  // 下次向对象请求数据的绝对字节偏移。
  uint32_t m_read_off = 0;
  // 当前解码缓冲起点在对象内的绝对字节偏移。
  uint32_t m_read_bl_off = 0;

  // 完整且尚未弹出的条目队列。
  Entries m_entries;
  // 从条目标识定位队列节点，弹出时一并移除。
  EntryKeys m_entry_keys;
  // 解码异常区间，重试前清除与新解码窗口重叠的部分。
  InvalidRanges m_invalid_ranges;

  // 外层等待本轮轮询结果的唯一回调。
  Context *m_watch_ctx = nullptr;

  // 取消标记供已触发的读取在交付前复查。
  bool m_unwatched = false;
  // 初始要求立即读，读到新数据后改为需要再读。
  RefetchState m_refetch_state = REFETCH_STATE_IMMEDIATE;

  // 返回本轮解码状态，并单独指示是否内部接续读取。
  int handle_fetch_complete(int r, const bufferlist &bl, bool *refetch);

  // 仅撤销指定字节范围内的旧异常判断。
  void clear_invalid_range(uint32_t off, uint32_t len);

  // 在计时器锁内为已有等待者安排一次事件。
  void schedule_watch();
  // 返回真表示取回尚未触发的任务，可以立即通知取消。
  bool cancel_watch();
  // 定时到期后把通知责任移交异步读取。
  void handle_watch_task();
  // 合并读取和取消状态，在计时器锁外通知。
  void handle_watch_fetched(int r);
};

} // namespace journal

#endif // CEPH_JOURNAL_OBJECT_PLAYER_H
