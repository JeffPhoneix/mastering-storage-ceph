// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/PriorityCache.h"
#include "include/intarith.h" // for p2align()
#include "include/stringify.h"
#include "journal/JournalPlayer.h"
#include "journal/Entry.h"
#include "journal/ReplayHandler.h"
#include "journal/Types.h"
#include "journal/Utils.h"

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << "JournalPlayer: " << this << " "

namespace journal {

namespace {

// 等待首次缓存分配时，每个条带槽位至少需要 32768 字节。
static const uint64_t MIN_FETCH_BYTES = 32768;

// 将回放结束通知移到工作队列执行。
struct C_HandleComplete : public Context {
  // 上层提供的处理器须存活到排队通知执行。
  ReplayHandler* replay_handler;

  // 仅保存通知地址，所有权仍在调用方。
  explicit C_HandleComplete(ReplayHandler* r) : replay_handler(std::move(r)) {}
  // 释放通知包装时不销毁处理器。
  ~C_HandleComplete() override {}
  // 将读尽的零值或具体错误原样交给上层。
  void finish(int r) override {
    replay_handler->handle_complete(r);
  }
};

// 可读通知仅唤醒消费者，条目仍由回放器持有。
struct C_HandleEntriesAvailable : public Context {
  // 回调借用创建回放器时提供的接收者。
  ReplayHandler* replay_handler;

  // 把接收者带到工作队列线程。
  explicit C_HandleEntriesAvailable(ReplayHandler* r) : replay_handler(std::move(r)) {}
  // 包装销毁不释放外部接收者。
  ~C_HandleEntriesAvailable() override {}
  // 提醒上层主动取条目，不在通知中推进提交位置。
  void finish(int r) override {
    replay_handler->handle_entries_available();
  }
};

} // anonymous namespace

// 从当前客户端的提交位置恢复各槽位，并确定对象读取预算。
JournalPlayer::JournalPlayer(librados::IoCtx &ioctx,
                             std::string_view object_oid_prefix,
                             ceph::ref_t<JournalMetadata> journal_metadata,
                             ReplayHandler* replay_handler,
                             CacheManagerHandler *cache_manager_handler)
  : m_object_oid_prefix(object_oid_prefix),
    m_journal_metadata(std::move(journal_metadata)),
    m_replay_handler(std::move(replay_handler)),
    m_cache_manager_handler(cache_manager_handler),
    m_cache_rebalance_handler(this)
{
  // 复制数据池上下文供后续对象读取器使用。
  m_ioctx.dup(ioctx);
  m_cct = reinterpret_cast<CephContext *>(m_ioctx.cct());

  ObjectSetPosition commit_position;
  // 读取最近刷新出的客户端位置，尚未确认的交付不能作为起点。
  m_journal_metadata->get_commit_position(&commit_position);

  // 没有历史进度时保留默认首槽，等首条记录确定标签。
  if (!commit_position.object_positions.empty()) {
    ldout(m_cct, 5) << "commit position: " << commit_position << dendl;

    // start replay after the last committed entry's object
    uint8_t splay_width = m_journal_metadata->get_splay_width();
    // 列表首项是最近推进的位置，决定活动标签和初始槽位。
    auto &active_position = commit_position.object_positions.front();
    m_active_tag_tid = active_position.tag_tid;
    // 单独记录有效性，因为零号对象本身也可能已经提交。
    m_commit_position_valid = true;
    m_commit_position = active_position;
    // 对象号取余还原上一次提交所在的条带槽位。
    m_splay_offset = active_position.object_number % splay_width;
    // 每个槽位保存自己的跳过终点，不能只用列表首项定位全部对象。
    for (auto &position : commit_position.object_positions) {
      uint8_t splay_offset = position.object_number % splay_width;
      m_commit_positions[splay_offset] = position;
    }
  }

  // 有共享缓存管理器时先登记整个回放器的预算范围。
  if (m_cache_manager_handler != nullptr) {
    // 组合数据池编号和对象前缀，区分不同日志的缓存。
    m_cache_name = "JournalPlayer/" + stringify(m_ioctx.get_id()) + "/" +
        m_object_oid_prefix;
    auto order = m_journal_metadata->get_order();
    auto splay_width = m_journal_metadata->get_splay_width();
    // 总下限按槽位累加，总上限为每槽两个对象的容量。
    uint64_t min_size = MIN_FETCH_BYTES * splay_width;
    uint64_t max_size = (2 << order) * splay_width;

    // 登记预算变化回调，后续按槽位均分管理器下发的总量。
    m_cache_manager_handler->register_cache(m_cache_name, min_size, max_size,
                                            &m_cache_rebalance_handler);
    // 初始零预算使预取等待首次分配。
    m_max_fetch_bytes = 0;
  } else {
    // 未接入缓存管理器时每次最多读取两个对象容量的字节。
    m_max_fetch_bytes = 2 << m_journal_metadata->get_order();
  }
}

// 确认异步读取已经退出后解除缓存注册。
JournalPlayer::~JournalPlayer() {
  // 在途上下文仍引用本实例，销毁前必须排空。
  ceph_assert(m_async_op_tracker.empty());
  {
    // 在锁内核对关闭标志、普通读取和轮询均已收尾。
    std::lock_guard locker{m_lock};
    ceph_assert(m_shut_down);
    ceph_assert(m_fetch_object_numbers.empty());
    ceph_assert(!m_watch_scheduled);
  }

  // 只对构造时注册过的缓存执行注销。
  if (m_cache_manager_handler != nullptr) {
    m_cache_manager_handler->unregister_cache(m_cache_name);
  }
}

// 在每个条带槽位选择起始对象并发起预取。
void JournalPlayer::prefetch() {
  // 锁内完成状态切换和全部登记，避免快速回调提前判定预取结束。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_INIT);

  // 缓存回调排队后可能已发生关闭，此时不再启动读取。
  if (m_shut_down) {
    return;
  }

  // 首次预算还未到达时交由缓存回调重新启动。
  if (m_cache_manager_handler != nullptr && m_max_fetch_bytes == 0) {
    m_state = STATE_WAITCACHE;
    return;
  }

  // 先标记预取阶段，读取结果才能走历史位置过滤逻辑。
  m_state = STATE_PREFETCH;

  // 保存活动集合快照，后面据此判断是否需要重读旧对象。
  m_active_set = m_journal_metadata->get_active_set();
  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 所有槽位都要参与就绪判断，包括尚无提交记录的槽位。
  for (uint8_t splay_offset = 0; splay_offset < splay_width; ++splay_offset) {
    m_prefetch_splay_offsets.insert(splay_offset);
  }

  // compute active object for each splay offset (might be before
  // active set)
  std::map<uint8_t, uint64_t> splay_offset_to_objects;
  // 用各自的历史对象号定位，某些槽位可能仍落后于活动集合。
  for (auto &position : m_commit_positions) {
    // 每个槽位应当只有一个最新提交位置。
    ceph_assert(splay_offset_to_objects.count(position.first) == 0);
    splay_offset_to_objects[position.first] = position.second.object_number;
  }

  // prefetch the active object for each splay offset
  std::set<uint64_t> prefetch_object_numbers;
  // 逐槽位选一个起始对象，无记录时从第零组开始。
  for (uint8_t splay_offset = 0; splay_offset < splay_width; ++splay_offset) {
    uint64_t object_number = splay_offset;
    // 已知进度的槽位仍需读取提交点所在对象，后面可能还有记录。
    if (splay_offset_to_objects.count(splay_offset) != 0) {
      object_number = splay_offset_to_objects[splay_offset];
    }

    prefetch_object_numbers.insert(object_number);
  }

  ldout(m_cct, 10) << __func__ << ": prefetching "
                   << prefetch_object_numbers.size() << " " << "objects"
                   << dendl;
  // 按对象号发起各槽位读取，返回顺序由异步回调决定。
  for (auto object_number : prefetch_object_numbers) {
    fetch(object_number);
  }
}

// 在普通预取前开启持续跟读，使首次读尽也能转入轮询。
void JournalPlayer::prefetch_and_watch(double interval) {
  {
    // 将轮询开关、秒数和首步作为一组发布。
    std::lock_guard locker{m_lock};
    m_watch_enabled = true;
    m_watch_interval = interval;
    m_watch_step = WATCH_STEP_FETCH_CURRENT;
  }
  // 释放锁后再调用内部会自行加锁的预取入口。
  prefetch();
}

// 阻止新工作，取消对象定时轮询并等待已发出的请求结束。
void JournalPlayer::shut_down(Context *on_finish) {
  ldout(m_cct, 20) << __func__ << dendl;
  // 与读取回调互斥切换关闭状态，避免其继续排定轮询。
  std::lock_guard locker{m_lock};

  ceph_assert(!m_shut_down);
  // 先禁止继续推进，再撤销已经安排的工作。
  m_shut_down = true;
  m_watch_enabled = false;

  // 即使当前没有在途操作也将最终通知转入工作队列。
  on_finish = utils::create_async_context_callback(
      m_journal_metadata, on_finish);

  // 只有已经排定的步骤才需要区分取消方式。
  if (m_watch_scheduled) {
    auto object_player = get_object_player();
    // 按实际在途步骤选择要取消的对象。
    switch (m_watch_step) {
    case WATCH_STEP_FETCH_FIRST:
      // 首槽探查可能与消费槽不同，改选首槽后共用下方取消路径。
      object_player = m_object_players.begin()->second;
      // fallthrough
    case WATCH_STEP_FETCH_CURRENT:
      // 取消仍需经过轮询完成回调清除在途标志。
      object_player->unwatch();
      break;
    case WATCH_STEP_ASSERT_ACTIVE:
      // 标签查询已经交给元数据层，等待其自然返回。
      break;
    }
  }

  // 最后一个跟踪操作退出后才能交还关闭回调。
  m_async_op_tracker.wait_for_ops(on_finish);
}

// 尝试交付下一条连续记录，并为后续上层确认登记提交编号。
bool JournalPlayer::try_pop_front(Entry *entry, uint64_t *commit_tid) {
  ldout(m_cct, 20) << __func__ << dendl;
  // 持锁完成检查、出队和轮转，避免并发消费者取走同一条。
  std::lock_guard locker{m_lock};

  // 尚在预取或已出错时不能交付，解除可读通知抑制。
  if (m_state != STATE_PLAYBACK) {
    m_handler_notified = false;
    return false;
  }

  // 通知发出后状态可能变化，真正出队前重新验证队首。
  if (!verify_playback_ready()) {
    // 有读取在途时等回调再次发出可读通知。
    if (!is_object_set_ready()) {
      m_handler_notified = false;
    } else {
      // 没有在途操作可唤醒消费者，主动要求立即补读或判定结束。
      refetch(true);
    }
    return false;
  }

  // 就绪检查可能已切换标签或槽位，需重新取得当前读取器。
  auto object_player = get_object_player();
  ceph_assert(object_player && !object_player->empty());

  // 先复制出条目再从对象缓存移除，后续检查失败也不会放回。
  object_player->front(entry);
  object_player->pop_front();

  uint64_t last_entry_tid;
  // 已知同标签前驱时只接受紧邻序号，重复、回退和跳号都失败。
  if (m_journal_metadata->get_last_allocated_entry_tid(
        entry->get_tag_tid(), &last_entry_tid) &&
      entry->get_entry_tid() != last_entry_tid + 1) {
    lderr(m_cct) << "missing prior journal entry: " << *entry << dendl;

    // 序号异常终止回放，该条目不会获得提交编号。
    m_state = STATE_ERROR;
    // 通过结束通知报告缺失消息，单看出队返回假不能区分原因。
    notify_complete(-ENOMSG);
    return false;
  }

  // 下一序号应落在下一个条带槽位。
  advance_splay_object();
  // 旧槽位读空时尝试预取下一集合的同槽对象。
  remove_empty_object_player(object_player);

  // 保存已交付序号，供下一次连续性判断及后续追加使用。
  m_journal_metadata->reserve_entry_tid(entry->get_tag_tid(),
                                        entry->get_entry_tid());
  // 用原读取器的对象号登记位置，此时上层尚未确认应用成功。
  *commit_tid = m_journal_metadata->allocate_commit_tid(
    object_player->get_object_number(), entry->get_tag_tid(),
    entry->get_entry_tid());
  return true;
}

// 将普通读取和轮询结果分派给当前阶段。
void JournalPlayer::process_state(uint64_t object_number, int r) {
  ldout(m_cct, 10) << __func__ << ": object_num=" << object_number << ", "
                   << "r=" << r << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 负值跳过正常处理，直接进入统一错误收尾。
  if (r >= 0) {
    switch (m_state) {
    case STATE_PREFETCH:
      ldout(m_cct, 10) << "PREFETCH" << dendl;
      // 预取期间先越过该槽位的提交点。
      r = process_prefetch(object_number);
      break;
    case STATE_PLAYBACK:
      ldout(m_cct, 10) << "PLAYBACK" << dendl;
      // 正常回放期间用补读结果重新判断可读性。
      r = process_playback(object_number);
      break;
    // 先前已出错时晚到的成功结果不再推进。
    case STATE_ERROR:
      ldout(m_cct, 10) << "ERROR" << dendl;
      break;
    // 初始和等待缓存阶段不应出现对象读取回调。
    default:
      lderr(m_cct) << "UNEXPECTED STATE (" << m_state << ")" << dendl;
      ceph_abort();
      break;
    }
  }

  // 读取或阶段处理失败都禁止继续交付并通知上层。
  if (r < 0) {
    m_state = STATE_ERROR;
    notify_complete(r);
  }
}

// 在各槽位独立跳过已提交前缀，最后一个就绪槽位负责启动回放。
int JournalPlayer::process_prefetch(uint64_t object_number) {
  ldout(m_cct, 10) << __func__ << ": object_num=" << object_number << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));

  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 回调携带绝对对象号，预取完成度按组内槽位统计。
  uint8_t splay_offset = object_number % splay_width;

  PrefetchSplayOffsets::iterator it = m_prefetch_splay_offsets.find(
    splay_offset);
  // 槽位已经完成定位时忽略重复推进。
  if (it == m_prefetch_splay_offsets.end()) {
    return 0;
  }

  bool prefetch_complete = false;
  ceph_assert(m_object_players.count(splay_offset) == 1);
  // 槽位可能已换成下一集合的读取器，以当前映射为准。
  auto object_player = m_object_players[splay_offset];

  // prefetch in-order since a newer splay object could prefetch first
  // 新对象仍在读取时不能用旧对象的完成事件宣布就绪。
  if (m_fetch_object_numbers.count(object_player->get_object_number()) == 0) {
    // skip past known committed records
    // 仅尚未找到提交点且缓存有条目时需要扫描。
    if (m_commit_positions.count(splay_offset) != 0 &&
        !object_player->empty()) {
      ObjectPosition &position = m_commit_positions[splay_offset];

      ldout(m_cct, 15) << "seeking known commit position " << position << " in "
                       << object_player->get_oid() << dendl;

      bool found_commit = false;
      Entry entry;
      // 从缓存头逐条比对，跨次读取通过保留槽位提交点继续查找。
      while (!object_player->empty()) {
        object_player->front(&entry);

        // 标签和序号必须同时相等，不同标签可以复用序号。
        if (entry.get_tag_tid() == position.tag_tid &&
            entry.get_entry_tid() == position.entry_tid) {
          found_commit = true;
        // 匹配点本身也要跳过，其后的第一条不同记录留给正常回放。
        } else if (found_commit) {
          ldout(m_cct, 10) << "located next uncommitted entry: " << entry
                           << dendl;
          break;
        }

        ldout(m_cct, 20) << "skipping committed entry: " << entry << dendl;
        // 虽然不再交付历史记录，仍要恢复各标签已见的序号。
        m_journal_metadata->reserve_entry_tid(entry.get_tag_tid(),
                                              entry.get_entry_tid());
        // 消费已提交前缀，未找到目标时继续扫描本次缓冲。
        object_player->pop_front();
      }

      // do not search for commit position for this object
      // if we've already seen it
      // 找到目标才移除定位条件，后续补读不能再次跳过新记录。
      if (found_commit) {
        m_commit_positions.erase(splay_offset);
      }
    }

    // if the object is empty, pre-fetch the next splay object
    // 当前缓冲已空但对象还需补读时，先读原对象的下一段。
    if (object_player->empty() && object_player->refetch_required()) {
      ldout(m_cct, 10) << "refetching potentially partially decoded object"
                       << dendl;
      // 消费本轮补读标志，后续读取可按结果重新设置。
      object_player->set_refetch_state(ObjectPlayer::REFETCH_STATE_NONE);
      fetch(object_player);
    // 没有启动替代对象读取时，此槽位完成预取。
    } else if (!remove_empty_object_player(object_player)) {
      ldout(m_cct, 10) << "prefetch of object complete" << dendl;
      prefetch_complete = true;
    }
  }

  // 等原对象补读或替代对象的回调继续定位。
  if (!prefetch_complete) {
    return 0;
  }

  // 只移除本次已就绪的槽位。
  m_prefetch_splay_offsets.erase(it);
  // 其他槽位仍在定位时不能向上层交付。
  if (!m_prefetch_splay_offsets.empty()) {
    return 0;
  }

  ldout(m_cct, 10) << "switching to playback mode" << dendl;
  // 全部槽位已定位，后续读取改走正常回放路径。
  m_state = STATE_PLAYBACK;

  // if we have a valid commit position, our read should start with
  // the next consistent journal entry in the sequence
  // 存在历史进度时从最后提交所在槽位判断下一步。
  if (m_commit_position_valid) {
    splay_offset = m_commit_position.object_number % splay_width;
    object_player = m_object_players[splay_offset];

    // 空槽仍需补读时保留当前槽位，避免过早跳到后继。
    if (object_player->empty()) {
      // 确认不需补读才轮转到下一槽位。
      if (!object_player->refetch_required()) {
        advance_splay_object();
      }
    } else {
      Entry entry;
      // 查看剩余首条的标签，避免跨标签沿用旧轮转位置。
      object_player->front(&entry);
      // 同标签的下一序号应在相邻槽位，新标签则留给就绪检查处理。
      if (entry.get_tag_tid() == m_commit_position.tag_tid) {
        advance_splay_object();
      }
    }
  }

  // 定位完成后仍要验证标签顺序才能发出可读通知。
  if (verify_playback_ready()) {
    notify_entries_available();
  // 无可交付条目且无在途读取时进入补读或结束判断。
  } else if (is_object_set_ready()) {
    refetch(false);
  }
  return 0;
}

// 正常回放阶段每次读取结束都重新评估整组就绪状态。
int JournalPlayer::process_playback(uint64_t object_number) {
  ldout(m_cct, 10) << __func__ << ": object_num=" << object_number << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 当前槽位已有可交付记录就唤醒消费者。
  if (verify_playback_ready()) {
    notify_entries_available();
  // 若仍有别的读取在途，由其回调负责继续检查。
  } else if (is_object_set_ready()) {
    refetch(false);
  }
  return 0;
}

// 判断当前是否可以基于稳定的对象队列作出读取决策。
bool JournalPlayer::is_object_set_ready() const {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 即使当前槽有数据，只要还有轮询或任一普通读取也先等待。
  if (m_watch_scheduled || !m_fetch_object_numbers.empty()) {
    ldout(m_cct, 20) << __func__ << ": waiting for in-flight fetch" << dendl;
    return false;
  }

  return true;
}

// 在持锁状态下清除过期队首，直到找到可交付条目或必须等待。
bool JournalPlayer::verify_playback_ready() {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 清理旧标签后槽位和读取状态都可能变化，每轮重新检查。
  while (true) {
    // 清理若启动了新读取，先交还控制权等待完成。
    if (!is_object_set_ready()) {
      ldout(m_cct, 10) << __func__ << ": waiting for full object set" << dendl;
      return false;
    }

    // 重新按当前槽位定位，不能沿用上轮清理前的读取器。
    auto object_player = get_object_player();
    ceph_assert(object_player);
    uint64_t object_num = object_player->get_object_number();

    // Verify is the active object player has another entry available
    // in the sequence
    // NOTE: replay currently does not check tag class to playback multiple tags
    // from different classes (issue #14909).  When a new tag is discovered, it
    // is assumed that the previous tag was closed at the last replayable entry.
    Entry entry;
    // 当前对象仍有记录时优先检查数据，撤销先前的过期提示。
    if (!object_player->empty()) {
      m_watch_prune_active_tag = false;
      object_player->front(&entry);

      // 没有历史活动标签时采用首个可见标签，此分支不要求序号为零。
      if (!m_active_tag_tid) {
        ldout(m_cct, 10) << __func__ << ": "
                         << "object_num=" << object_num << ", "
                         << "initial tag=" << entry.get_tag_tid()
                         << dendl;
        m_active_tag_tid = entry.get_tag_tid();
        return true;
      // 早于活动标签或已落入清理范围的记录不能再次交付。
      } else if (entry.get_tag_tid() < *m_active_tag_tid ||
                 (m_prune_tag_tid && entry.get_tag_tid() <= *m_prune_tag_tid)) {
        // entry occurred before the current active tag
        ldout(m_cct, 10) << __func__ << ": detected stale entry: "
                         << "object_num=" << object_num << ", "
                         << "entry=" << entry << dendl;
        // 跨槽清理这个旧标签，再重新检查队首。
        prune_tag(entry.get_tag_tid());
        continue;
      // 更大编号表示遇到后继标签，需先判断是否在它的起点。
      } else if (entry.get_tag_tid() > *m_active_tag_tid) {
        // new tag at current playback position -- implies that previous
        // tag ended abruptly without flushing out all records
        // search for the start record for the next tag
        ldout(m_cct, 10) << __func__ << ": new tag detected: "
                         << "object_num=" << object_num << ", "
                         << "active_tag=" << *m_active_tag_tid << ", "
                         << "new_tag=" << entry.get_tag_tid() << dendl;
        // 只有序号零才可直接接替当前标签。
        if (entry.get_entry_tid() == 0) {
          // first entry in new tag -- can promote to active
          // 记住后继并切回首槽，清理旧标签残留。
          prune_active_tag(entry.get_tag_tid());
          return true;
        } else {
          // prune current active and wait for initial entry for new tag
          // 只见到后继中段时先清理旧标签，回首槽寻找起点。
          prune_active_tag(boost::none);
          continue;
        }
      } else {
        ldout(m_cct, 20) << __func__ << ": "
                         << "object_num=" << object_num << ", "
                         << "entry: " << entry << dendl;
        // 标签相同且未被清理，序号连续性留给实际出队检查。
        ceph_assert(entry.get_tag_tid() == *m_active_tag_tid);
        return true;
      }
    } else {
      // 空槽且尚无活动标签时等待首条记录。
      if (!m_active_tag_tid) {
        // waiting for our first entry
        ldout(m_cct, 10) << __func__ << ": waiting for first entry: "
                         << "object_num=" << object_num << dendl;
        return false;
      // 当前标签已经清理过，停止循环以免重复清理空队列。
      } else if (m_prune_tag_tid && *m_prune_tag_tid == *m_active_tag_tid) {
        ldout(m_cct, 10) << __func__ << ": no more entries" << dendl;
        return false;
      // 持续模式已知标签过期且复查仍为空，才结束该标签。
      } else if (m_watch_enabled && m_watch_prune_active_tag) {
        // detected current tag is now longer active and we have re-read the
        // current object but it's still empty, so this tag is done
        ldout(m_cct, 10) << __func__ << ": assuming no more in-sequence entries: "
                         << "object_num=" << object_num << ", "
                         << "active_tag " << *m_active_tag_tid << dendl;
        // 不预设下一标签，回到首槽重新探查。
        prune_active_tag(boost::none);
        continue;
      // 当前对象还有待补读内容时不能据空缓存认定标签结束。
      } else if (object_player->refetch_required()) {
        // if the active object requires a refetch, don't proceed looking for a
        // new tag before this process completes
        ldout(m_cct, 10) << __func__ << ": refetch required: "
                         << "object_num=" << object_num << dendl;
        return false;
      // 有限回放无需等后续追加，可转去检查下一标签。
      } else if (!m_watch_enabled) {
        // current playback position is empty so this tag is done
        ldout(m_cct, 10) << __func__ << ": no more in-sequence entries: "
                         << "object_num=" << object_num << ", "
                         << "active_tag=" << *m_active_tag_tid << dendl;
        // 清理当前标签后继续寻找仍可回放的记录。
        prune_active_tag(boost::none);
        continue;
      // 持续模式暂时无数据，返回外层安排下一轮轮询。
      } else if (!m_watch_scheduled) {
        // no more entries and we don't have an active watch in-progress
        ldout(m_cct, 10) << __func__ << ": no more entries -- watch required"
                         << dendl;
        return false;
      }
    }
  }
  return false;
}

// 只清理对象读取器中的旧记录，不删除日志池中的对象。
void JournalPlayer::prune_tag(uint64_t tag_tid) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ldout(m_cct, 10) << __func__ << ": pruning remaining entries for tag "
                   << tag_tid << dendl;

  // prune records that are at or below the largest prune tag tid
  // 清理上界单调前进，使迟到的旧标签仍能被识别。
  if (!m_prune_tag_tid || *m_prune_tag_tid < tag_tid) {
    m_prune_tag_tid = tag_tid;
  }

  bool pruned = false;
  // 同一标签的连续序号分散在多个槽位，逐槽检查队首。
  for (const auto &player_pair : m_object_players) {
    auto& object_player = player_pair.second;
    ldout(m_cct, 15) << __func__ << ": checking " << object_player->get_oid()
                     << dendl;
    // 每个槽位只移除开头连续匹配的条目。
    while (!object_player->empty()) {
      Entry entry;
      object_player->front(&entry);
      // 标签相同才丢弃缓存记录并记下本轮发生过清理。
      if (entry.get_tag_tid() == tag_tid) {
        ldout(m_cct, 20) << __func__ << ": pruned " << entry << dendl;
        object_player->pop_front();
        pruned = true;
      } else {
        // 遇到其他标签立即停止，保留其后的原始顺序。
        break;
      }
    }
  }

  // avoid watch delay when pruning stale tags from journal objects
  // 实际移除了记录才要求所有槽位尽快复查。
  if (pruned) {
    ldout(m_cct, 15) << __func__ << ": resetting refetch state to immediate"
                     << dendl;
    // 将每个读取器标为立即补读，避免按常规轮询间隔等待。
    for (const auto &player_pair : m_object_players) {
      auto& object_player = player_pair.second;
      object_player->set_refetch_state(ObjectPlayer::REFETCH_STATE_IMMEDIATE);
    }
  }

  // trim empty player to prefetch the next available object
  // 逐槽检查是否可以换到下一集合，仍需补读的对象会保留。
  for (const auto &player_pair : m_object_players) {
    remove_empty_object_player(player_pair.second);
  }
}

// 结束当前标签并恢复从首槽查找下一标签的顺序。
void JournalPlayer::prune_active_tag(const boost::optional<uint64_t>& tag_tid) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_active_tag_tid);

  // 先保存旧编号，后面只清理旧标签的记录。
  uint64_t active_tag_tid = *m_active_tag_tid;
  // 未指定后继时保留原活动编号，清理上界会标明它已结束。
  if (tag_tid) {
    m_active_tag_tid = tag_tid;
  }
  // 新标签的零号条目从首槽开始，轮询也重新从当前槽启动。
  m_splay_offset = 0;
  m_watch_step = WATCH_STEP_FETCH_CURRENT;

  // 跨条带清理切换前的标签。
  prune_tag(active_tag_tid);
}

// 取当前轮转槽位的读取器引用，供出队或轮询使用。
ceph::ref_t<ObjectPlayer> JournalPlayer::get_object_player() const {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 锁内查找槽位映射，正常回放时该槽必须已有读取器。
  SplayedObjectPlayers::const_iterator it = m_object_players.find(
    m_splay_offset);
  ceph_assert(it != m_object_players.end());
  return it->second;
}

// 将异步回调中的绝对对象号还原为读取器。
ceph::ref_t<ObjectPlayer> JournalPlayer::get_object_player(uint64_t object_number) const {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 不同集合会复用槽位，先取余找到候选读取器。
  uint8_t splay_offset = object_number % splay_width;
  auto splay_it = m_object_players.find(splay_offset);
  ceph_assert(splay_it != m_object_players.end());

  auto object_player = splay_it->second;
  // 核对绝对编号，防止把旧对象的结果交给同槽新对象。
  ceph_assert(object_player->get_object_number() == object_number);
  return object_player;
}

// 消费一个序号后按写入端相同的条带顺序轮转。
void JournalPlayer::advance_splay_object() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ++m_splay_offset;
  // 到达条带末端时回绕到零号槽。
  m_splay_offset %= m_journal_metadata->get_splay_width();
  // 新槽位从当前对象探查开始，不继承前一槽位的标签检查阶段。
  m_watch_step = WATCH_STEP_FETCH_CURRENT;
  ldout(m_cct, 20) << __func__ << ": new offset "
                   << static_cast<uint32_t>(m_splay_offset) << dendl;
}

// 仅在旧对象已读尽且集合边界稳定时切换到同槽的下一对象。
bool JournalPlayer::remove_empty_object_player(const ceph::ref_t<ObjectPlayer> &player) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 轮询仍引用当前读取器时不能替换槽位。
  ceph_assert(!m_watch_scheduled);

  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 将对象编号换算成集合编号，再与元数据中的当前写入集合比较。
  uint64_t object_set = player->get_object_number() / splay_width;
  uint64_t active_set = m_journal_metadata->get_active_set();
  // 未消费完的对象必须保留，活动集合的空对象也可能继续收到追加。
  if (!player->empty() || object_set == active_set) {
    return false;
  // 需要复查尾部时空缓存不能证明对象已读尽。
  } else if (player->refetch_required()) {
    ldout(m_cct, 20) << __func__ << ": " << player->get_oid() << " requires "
                     << "a refetch" << dendl;
    return false;
  // 首次发现活动集合已变时，旧对象可能还有切换前写入的尾部。
  } else if (m_active_set != active_set) {
    ldout(m_cct, 20) << __func__ << ": new active set detected, all players "
                     << "require refetch" << dendl;
    // 记下新边界，下一次检查可区分是否又发生切换。
    m_active_set = active_set;
    // 将所有槽位都标记为立即补读，本次暂不替换。
    for (const auto& pair : m_object_players) {
      pair.second->set_refetch_state(ObjectPlayer::REFETCH_STATE_IMMEDIATE);
    }
    return false;
  }

  ldout(m_cct, 15) << __func__ << ": " << player->get_oid() << " empty"
                   << dendl;

  // 旧对象的过期提示不能沿用到新对象。
  m_watch_prune_active_tag = false;
  m_watch_step = WATCH_STEP_FETCH_CURRENT;

  // 跨过一个条带宽度即到下一集合的同一槽位。
  uint64_t next_object_num = player->get_object_number() + splay_width;
  // 安装新读取器并启动异步读取，返回真表示已发生替换。
  fetch(next_object_num);
  return true;
}

// 为指定绝对对象号建立独立的读取游标和缓存。
void JournalPlayer::fetch(uint64_t object_num) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 传入共享定时设施、对象大小指数和当前单槽读取上限。
  auto object_player = ceph::make_ref<ObjectPlayer>(
    m_ioctx, m_object_oid_prefix, object_num, m_journal_metadata->get_timer(),
    m_journal_metadata->get_timer_lock(), m_journal_metadata->get_order(),
    m_max_fetch_bytes);

  auto splay_width = m_journal_metadata->get_splay_width();
  // 先发布槽位映射，后续回调才能按编号找到读取器。
  m_object_players[object_num % splay_width] = object_player;
  // 使用新读取器从对象起点发起读取。
  fetch(object_player);
}

// 在现有读取器上发起普通读取并登记在途对象。
void JournalPlayer::fetch(const ceph::ref_t<ObjectPlayer> &object_player) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  uint64_t object_num = object_player->get_object_number();
  std::string oid = utils::get_object_name(m_object_oid_prefix, object_num);
  // 同一对象不能同时发起两次普通读取。
  ceph_assert(m_fetch_object_numbers.count(object_num) == 0);
  // 先登记再发出读取，阻止就绪检查过早放行。
  m_fetch_object_numbers.insert(object_num);

  ldout(m_cct, 10) << __func__ << ": " << oid << dendl;
  // 跟踪上下文在读取回调退出之前阻止回放器销毁。
  C_Fetch *fetch_ctx = new C_Fetch(this, object_num);

  // 由对象层从当前偏移读取并解析完整记录。
  object_player->fetch(fetch_ctx);
}

// 归还普通读取的在途标记，再由当前状态决定后续动作。
void JournalPlayer::handle_fetched(uint64_t object_num, int r) {
  ldout(m_cct, 10) << __func__ << ": "
                   << utils::get_object_name(m_object_oid_prefix, object_num)
                   << ": r=" << r << dendl;

  // 与关闭和消费路径互斥核销绝对对象号。
  std::lock_guard locker{m_lock};
  ceph_assert(m_fetch_object_numbers.count(object_num) == 1);
  m_fetch_object_numbers.erase(object_num);

  // 关闭期间仍须移除在途记录，但不能继续发起预取。
  if (m_shut_down) {
    return;
  }

  // 仅成功读取后才根据缓存是否为空决定跨集合推进。
  if (r == 0) {
    auto object_player = get_object_player(object_num);
    // 如果读取器被替换，预取阶段还会检查新对象是否仍在途。
    remove_empty_object_player(object_player);
  }
  // 错误也交给统一状态入口报告。
  process_state(object_num, r);
}

// 所有读取空闲且没有可交付记录时决定如何继续。
void JournalPlayer::refetch(bool immediate) {
  ldout(m_cct, 10) << __func__ << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 重置通知标志，使补读得到新条目后能再次唤醒消费者。
  m_handler_notified = false;

  // if watching the object, handle the periodic re-fetch
  // 持续回放通过轮询跟进后续追加，不在暂时读空时报结束。
  if (m_watch_enabled) {
    schedule_watch(immediate);
    return;
  }

  auto object_player = get_object_player();
  // 有限回放仅在对象要求补读时继续读取。
  if (object_player->refetch_required()) {
    // 发起前消耗补读请求，避免空响应导致无限重发。
    object_player->set_refetch_state(ObjectPlayer::REFETCH_STATE_NONE);
    fetch(object_player);
    return;
  }

  // 当前没有待补读内容，通知有限回放正常读尽。
  notify_complete(0);
}

// 安排一次对象轮询或活动标签验证，任何时刻只保留一个步骤。
void JournalPlayer::schedule_watch(bool immediate) {
  ldout(m_cct, 10) << __func__ << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 同一轮尚未回报时不重复安装任务。
  if (m_watch_scheduled) {
    return;
  }

  // 先占用轮询状态，防止对象集合在异步检查期间被替换。
  m_watch_scheduled = true;

  // 缺少预期条目时查标签列表，判断写入端是否已经切换标签。
  if (m_watch_step == WATCH_STEP_ASSERT_ACTIVE) {
    // detect if a new tag has been created in case we are blocked
    // by an incomplete tag sequence
    ldout(m_cct, 20) << __func__ << ": asserting active tag="
                     << *m_active_tag_tid << dendl;

    // 元数据查询没有对象轮询上下文，需单独登记关闭依赖。
    m_async_op_tracker.start_op();
    auto ctx = new LambdaContext([this](int r) {
        // 把标签检查结果转回回放器，交由它决定是否再读对象。
        handle_watch_assert_active(r);
      });
    // 查询未结束前保持轮询占用，不能同时发起对象轮询。
    m_journal_metadata->assert_active_tag(*m_active_tag_tid, ctx);
    return;
  }

  ceph::ref_t<ObjectPlayer> object_player;
  // 普通跟读采用调用者配置的延迟秒数。
  double watch_interval = m_watch_interval;

  switch (m_watch_step) {
  // 当前槽位可能位于旧集合，需要判断能否跳过等待。
  case WATCH_STEP_FETCH_CURRENT:
    {
      object_player = get_object_player();

      uint8_t splay_width = m_journal_metadata->get_splay_width();
      // 比较最新活动集合与待读对象所在集合。
      uint64_t active_set = m_journal_metadata->get_active_set();
      uint64_t object_set = object_player->get_object_number() / splay_width;
      // 显式催读、立即补读标记或旧集合尚未读完时都无需延迟。
      if (immediate ||
          (object_player->get_refetch_state() ==
             ObjectPlayer::REFETCH_STATE_IMMEDIATE) ||
          (object_set < active_set && object_player->refetch_required())) {
        ldout(m_cct, 20) << __func__ << ": immediately refetching "
                         << object_player->get_oid()
                         << dendl;
        // 本轮已接管补读请求，清除标志并把间隔改为零。
        object_player->set_refetch_state(ObjectPlayer::REFETCH_STATE_NONE);
        watch_interval = 0;
      }
    }
    break;
  // 额外探查首槽以发现新标签的起点，不再等待一个周期。
  case WATCH_STEP_FETCH_FIRST:
    object_player = m_object_players.begin()->second;
    watch_interval = 0;
    break;
  // 标签检查已在前面返回，其余未知步骤均不合法。
  default:
    ceph_abort();
  }

  ldout(m_cct, 20) << __func__ << ": scheduling watch on "
                   << object_player->get_oid() << dendl;
  // 经工作队列交付轮询回调，避免在对象定时器调用栈直接推进。
  Context *ctx = utils::create_async_context_callback(
    m_journal_metadata, new C_Watch(this, object_player->get_object_number()));
  // 由对象读取器按本轮确定的秒数延迟读取。
  object_player->watch(ctx, watch_interval);
}

// 轮询返回后选择下一探查步骤，再按正常读取结果推进。
void JournalPlayer::handle_watch(uint64_t object_num, int r) {
  ldout(m_cct, 10) << __func__ << ": r=" << r << dendl;
  // 锁内解除本轮占用，允许后续检查替换空对象。
  std::lock_guard locker{m_lock};
  ceph_assert(m_watch_scheduled);
  m_watch_scheduled = false;

  // 主动取消和关闭不作为回放错误上报。
  if (m_shut_down || r == -ECANCELED) {
    // unwatch of object player(s)
    return;
  }

  // 按实际轮询的对象号取读取器，首槽探查不一定对应当前消费槽。
  auto object_player = get_object_player(object_num);
  // 成功读空后才尝试越过旧集合的对象。
  if (r == 0 && object_player->empty()) {
    // possibly need to prune this empty object player if we've
    // already fetched it after the active set was advanced with no
    // new records
    // 若已经换入新对象，其普通读取会阻止提前交付。
    remove_empty_object_player(object_player);
  }

  // determine what object to query on next watch schedule tick
  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 本轮读的是非首槽当前对象时，下轮先检查首槽是否出现新标签。
  if (m_watch_step == WATCH_STEP_FETCH_CURRENT &&
      object_player->get_object_number() % splay_width != 0) {
    m_watch_step = WATCH_STEP_FETCH_FIRST;
  // 首槽也已检查且存在活动标签时，接下来验证标签是否过期。
  } else if (m_active_tag_tid) {
    m_watch_step = WATCH_STEP_ASSERT_ACTIVE;
  } else {
    // 未建立活动标签时继续探查当前槽位。
    m_watch_step = WATCH_STEP_FETCH_CURRENT;
  }

  // 把轮询结果交给状态机，读取失败时按原错误码报告结束。
  process_state(object_num, r);
}

// 将标签过期作为下次读空时的清理依据。
void JournalPlayer::handle_watch_assert_active(int r) {
  ldout(m_cct, 10) << __func__ << ": r=" << r << dendl;

  // 锁内结束标签检查，避免关闭与重新安排轮询交错。
  std::lock_guard locker{m_lock};
  ceph_assert(m_watch_scheduled);
  m_watch_scheduled = false;

  // 仅过期错误证明有更新标签，其他查询结果不触发清理。
  if (r == -ESTALE) {
    // newer tag exists -- since we are at this step in the watch sequence,
    // we know we can prune the active tag if watch fails again
    ldout(m_cct, 10) << __func__ << ": tag " << *m_active_tag_tid << " "
                     << "no longer active" << dendl;
    // 暂不丢弃旧标签，当前对象可能还有最后一批记录。
    m_watch_prune_active_tag = true;
  }

  // 无论检查结果如何都重新从当前对象开始。
  m_watch_step = WATCH_STEP_FETCH_CURRENT;
  // 若关闭已禁用跟读则不再排期。
  if (!m_shut_down && m_watch_enabled) {
    schedule_watch(false);
  }
  // 在下一步登记后再释放本次查询的在途计数。
  m_async_op_tracker.finish_op();
}

// 合并重复的可读提醒，消费者可以在一次通知后连续取多条。
void JournalPlayer::notify_entries_available() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 已有通知时无需为每个对象的读取完成重复排队。
  if (m_handler_notified) {
    return;
  }
  // 入队前先置位，防止下一次读取完成重复通知。
  m_handler_notified = true;

  ldout(m_cct, 10) << __func__ << ": entries available" << dendl;
  // 锁内只排队，实际取条目由上层在工作队列回调中驱动。
  m_journal_metadata->queue(new C_HandleEntriesAvailable(m_replay_handler), 0);
}

// 把有限回放读尽或回放错误交给上层收尾。
void JournalPlayer::notify_complete(int r) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 标志用于抑制后续可读提醒，此处没有据它过滤结束通知。
  m_handler_notified = true;

  ldout(m_cct, 10) << __func__ << ": replay complete: r=" << r << dendl;
  // 工作队列将结果码交给回放处理器，未等待上层应用所有条目。
  m_journal_metadata->queue(new C_HandleComplete(m_replay_handler), r);
}

// 按新的缓存总量调整每个对象的读取上限。
void JournalPlayer::handle_cache_rebalanced(uint64_t new_cache_bytes) {
  // 与读取器创建、预取启动和关闭共用状态锁。
  std::lock_guard locker{m_lock};

  // 已出错或关闭时忽略晚到的预算调整。
  if (m_state == STATE_ERROR || m_shut_down) {
    return;
  }

  auto splay_width = m_journal_metadata->get_splay_width();
  // 总字节数按槽位均分，再向下对齐到 4096 字节。
  m_max_fetch_bytes = p2align<uint64_t>(new_cache_bytes / splay_width, 4096);

  ldout(m_cct, 10) << __func__ << ": new_cache_bytes=" << new_cache_bytes
                   << ", max_fetch_bytes=" << m_max_fetch_bytes << dendl;

  uint64_t min_bytes = MIN_FETCH_BYTES;

  // 等待首次预算的预取必须满足完整的单槽最低额度。
  if (m_state == STATE_WAITCACHE) {
    // 恢复初始状态，使排队的预取可以通过入口检查。
    m_state = STATE_INIT;
    // 达到最低值才异步重启预取。
    if (m_max_fetch_bytes >= min_bytes) {
      // 跟踪排队任务，避免执行前回放器被销毁。
      m_async_op_tracker.start_op();
      auto ctx = new LambdaContext(
        [this](int r) {
          // 预取入口会重新检查关闭状态，返回后归还在途计数。
          prefetch();
          m_async_op_tracker.finish_op();
        });
      // 通过队列重新进入预取，避免在当前持锁路径递归加锁。
      m_journal_metadata->queue(ctx, 0);
      return;
    }
  } else {
    // 非等待阶段随机下调最低值并按 4096 字节对齐。
    min_bytes = p2align<uint64_t>(min_bytes - (rand() % min_bytes) / 2, 4096);
  }

  // 单槽预算低于本轮阈值时终止回放，报告内存不足。
  if (m_max_fetch_bytes < min_bytes) {
    lderr(m_cct) << __func__ << ": can't allocate enough memory from cache"
                 << dendl;
    m_state = STATE_ERROR;
    notify_complete(-ENOMEM);
    return;
  }

  // 将新上限同步给已有读取器，新建读取器直接使用成员值。
  for (auto &pair : m_object_players) {
    pair.second->set_max_fetch_bytes(m_max_fetch_bytes);
  }
}


} // namespace journal
