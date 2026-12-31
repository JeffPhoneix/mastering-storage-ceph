// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/ObjectPlayer.h"
#include "journal/Utils.h"
#include "common/Timer.h"
#include "include/rados.h" // for CEPH_OSD_OP_FLAG_FADVISE_DONTNEED
#include <limits>

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << "ObjectPlayer: " << this << " "

namespace journal {

namespace {

// 试探到下一个八字节边界的全零填充，成功才推进调用方游标。
bool advance_to_last_pad_byte(uint32_t off, bufferlist::const_iterator *iter,
                              uint32_t *pad_len, bool *partial_entry) {
  const uint32_t MAX_PAD = 8;
  // 已对齐时仍要验证完整八字节，避免零步长循环。
  auto pad_bytes = MAX_PAD - off % MAX_PAD;
  // 用副本向前检查，失败时保留原始解码起点。
  auto next = *iter;

  ceph_assert(!next.end());
  // 首字节非零就不能按填充跳过。
  if (*next != '\0') {
    return false;
  }

  // 首字节已验过，只检查本次对齐还需的剩余字节。
  for (auto i = pad_bytes - 1; i > 0; i--) {
    // 读到缓冲末尾仍未对齐，暂按不完整尾部等待补读。
    if ((++next).end()) {
      *partial_entry = true;
      return false;
    }
    // 中间出现非零值说明这段不是合法全零填充。
    if (*next != '\0') {
      return false;
    }
  }

  // 游标停在最后一个零字节，由调用方再前进一步。
  *iter = next;
  // 累加连续填充长度，解码下一条时一并推进绝对偏移。
  *pad_len += pad_bytes;
  return true;
}

} // anonymous namespace

// 构造单对象读取器，首次读取从对象起点开始。
ObjectPlayer::ObjectPlayer(librados::IoCtx &ioctx,
                           const std::string& object_oid_prefix,
                           uint64_t object_num, SafeTimer &timer,
                           ceph::mutex &timer_lock, uint8_t order,
                           uint64_t max_fetch_bytes)
  : m_object_num(object_num),
    // 与写入和删除使用同一套对象命名规则。
    m_oid(utils::get_object_name(object_oid_prefix, m_object_num)),
    m_timer(timer), m_timer_lock(timer_lock), m_order(order),
    // 传入零预算时默认请求两倍额定对象字节数。
    m_max_fetch_bytes(max_fetch_bytes > 0 ? max_fetch_bytes : 2 << order),
    m_lock(ceph::make_mutex(utils::unique_lock_name("ObjectPlayer::m_lock", this)))
{
  // 独立保存数据池句柄供异步读取使用。
  m_ioctx.dup(ioctx);
  m_cct = reinterpret_cast<CephContext*>(m_ioctx.cct());
}

// 最后一个引用释放时检查读取及轮询通知均已退出。
ObjectPlayer::~ObjectPlayer() {
  ceph_assert(!m_fetch_in_progress);
  ceph_assert(m_watch_ctx == nullptr);
}

// 从尚未读取的字节位置投递一次异步读。
void ObjectPlayer::fetch(Context *on_finish) {
  ldout(m_cct, 10) << __func__ << ": " << m_oid << dendl;

  // 在同一把锁下检查并占用读取状态，禁止重复使用相同偏移。
  std::lock_guard locker{m_lock};
  ceph_assert(!m_fetch_in_progress);
  m_fetch_in_progress = true;

  // 每次读取独立保存返回缓冲和最终通知目标。
  C_Fetch *context = new C_Fetch(this, on_finish);
  librados::ObjectReadOperation op;
  // 保留的半条记录已在内存中，只读取其后的新字节。
  op.read(m_read_off, m_max_fetch_bytes, &context->read_bl, NULL);
  // 提示底层不必为顺序回放长期保留缓存。
  op.set_op_flags2(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);

  // 完成句柄把实际读取结果送回本轮上下文。
  auto rados_completion =
    librados::Rados::aio_create_completion(context, utils::rados_ctx_callback);
  int r = m_ioctx.aio_operate(m_oid, rados_completion, &op, 0, NULL);
  // 同步检查仅覆盖投递，返回数据由异步路径解码。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 为一次实时回放轮询登记回调与延迟。
void ObjectPlayer::watch(Context *on_fetch, double interval) {
  ldout(m_cct, 20) << __func__ << ": " << m_oid << " watch" << dendl;

  // 计时器锁使登记与取消、触发互斥。
  std::lock_guard timer_locker{m_timer_lock};
  m_watch_interval = interval;

  // 前一次等待者尚未交付时不能覆盖其通知。
  ceph_assert(m_watch_ctx == nullptr);
  m_watch_ctx = on_fetch;

  // 在同一锁内完成事件登记，避免取消看到半初始化状态。
  schedule_watch();
}

// 区分定时事件尚可撤销和读取已接手两种情况。
void ObjectPlayer::unwatch() {
  ldout(m_cct, 20) << __func__ << ": " << m_oid << " unwatch" << dendl;
  Context *watch_ctx = nullptr;
  {
    // 先在计时器锁内发布取消意图，再尝试取回任务。
    std::lock_guard timer_locker{m_timer_lock};
    ceph_assert(!m_unwatched);
    m_unwatched = true;

    // 没有可撤销事件时留给已触发的读取收尾。
    if (!cancel_watch()) {
      return;
    }

    // 成功撤销后取出唯一回调，防止重复通知。
    std::swap(watch_ctx, m_watch_ctx);
  }

  // 锁外报告取消，允许上层进入其他调度路径。
  if (watch_ctx != nullptr) {
    watch_ctx->complete(-ECANCELED);
  }
}

// 在解码锁内复制非空队首，暂时保留索引。
void ObjectPlayer::front(Entry *entry) const {
  std::lock_guard locker{m_lock};
  ceph_assert(!m_entries.empty());
  *entry = m_entries.front();
}

// 从待消费队列和去重表同时删除同一条记录。
void ObjectPlayer::pop_front() {
  // 排除解码线程按旧迭代器原位替换队首。
  std::lock_guard locker{m_lock};
  ceph_assert(!m_entries.empty());

  auto &entry = m_entries.front();
  // 节点失效前先移除指向它的索引。
  m_entry_keys.erase({entry.get_tag_tid(), entry.get_entry_tid()});
  m_entries.pop_front();
}

// 拼接上轮尾部和本轮新数据，区分缺字节与校验失败。
int ObjectPlayer::handle_fetch_complete(int r, const bufferlist &bl,
                                        bool *refetch) {
  ldout(m_cct, 10) << __func__ << ": " << m_oid << ", r=" << r << ", len="
                   << bl.length() << dendl;

  // 默认不自动续读，只有特定的半条记录才会改写此标记。
  *refetch = false;
  // 分条对象可能尚未创建，缺失按本次无数据处理。
  if (r == -ENOENT) {
    return 0;
  // 其他读错误原样返回，不推进读取偏移。
  } else if (r < 0) {
    return r;
  // 空读不再立即重试，也不丢弃此前保留的尾部。
  } else if (bl.length() == 0) {
    return 0;
  }

  // 在同一临界区更新读取位置、解码缓冲和可消费队列。
  std::lock_guard locker{m_lock};
  ceph_assert(m_fetch_in_progress);
  // 下次读取的起点按实际返回长度前移，不依赖已解码多少条。
  m_read_off += bl.length();
  // 新字节接在未解码尾部之后，供跨批次校验。
  m_read_bl.append(bl);
  // 读到数据后提示上层后续仍需检查该对象。
  m_refetch_state = REFETCH_STATE_REQUIRED;

  // 按预算是否等于两倍额定大小判断读取模式，与本次实际长度无关。
  bool full_fetch = (m_max_fetch_bytes == 2U << m_order);
  bool partial_entry = false;
  bool invalid = false;
  uint32_t invalid_start_off = 0;

  // 先撤销当前解码窗口内的旧异常标记，允许补齐后重新判定。
  clear_invalid_range(m_read_bl_off, m_read_bl.length());
  bufferlist::const_iterator iter{&m_read_bl, 0};
  uint32_t pad_len = 0;
  // 每轮尝试解出一条记录或跨过一段对齐填充。
  while (!iter.end()) {
    uint32_t bytes_needed;
    // 保存相对起点，用于计算条目长度及异常的绝对位置。
    uint32_t bl_off = iter.get_off();
    // 先用迭代器副本检查头部、长度和校验值，不消耗原游标。
    if (!Entry::is_readable(iter, &bytes_needed)) {
      // 明确缺字节时保留整段尾部，不跳过疑似条目。
      if (bytes_needed != 0) {
        // 异常区间以对象起点为基准，不能只记录缓冲内偏移。
        invalid_start_off = m_read_bl_off + bl_off;
        invalid = true;
        partial_entry = true;
        if (full_fetch) {
          lderr(m_cct) << ": partial record at offset " << invalid_start_off
                       << dendl;
        } else {
          ldout(m_cct, 20) << ": partial record detected, will re-fetch"
                           << dendl;
        }
        // 停在不完整条目处，等待后续数据拼接。
        break;
      }

      // 无明确缺口时再试全零填充，避免把对齐字节误报为损坏。
      if (!advance_to_last_pad_byte(m_read_bl_off + iter.get_off(), &iter,
                                    &pad_len, &partial_entry)) {
        // 既不能解码也不能跨过填充，从此处标记异常尾部。
        invalid_start_off = m_read_bl_off + bl_off;
        invalid = true;
        // 填充截断可等候续读，含非零异常字节则不能按半条处理。
        if (partial_entry) {
          if (full_fetch) {
            lderr(m_cct) << ": partial pad at offset " << invalid_start_off
                         << dendl;
          } else {
            ldout(m_cct, 20) << ": partial pad detected, will re-fetch"
                             << dendl;
          }
        } else {
          lderr(m_cct) << ": detected corrupt journal entry at offset "
                       << invalid_start_off << dendl;
        }
        // 首次异常即停止扫描，后面的字节不会独立交付。
        break;
      }
      // 试探函数停在最后一个填充字节，继续到下一候选起点。
      ++iter;
      continue;
    }

    Entry entry;
    // 只有完整且校验通过的条目才进入解码。
    decode(entry, iter);
    ldout(m_cct, 20) << ": " << entry << " decoded" << dendl;

    // 解码消耗的长度不含此前跳过的填充。
    uint32_t entry_len = iter.get_off() - bl_off;
    // 此分支用于封闭先前异常区间，当前循环遇到异常时已直接跳出。
    if (invalid) {
      // new corrupt region detected
      uint32_t invalid_end_off = m_read_bl_off + bl_off;
      lderr(m_cct) << ": corruption range [" << invalid_start_off
                   << ", " << invalid_end_off << ")" << dendl;
      // 以半开区间记录异常字节，右端是有效条目的起点。
      m_invalid_ranges.insert(invalid_start_off,
                              invalid_end_off - invalid_start_off);
      invalid = false;

      m_read_bl_off = invalid_end_off;
    }

    // 标签内序号可跨标签重复，因此索引同时包含标签号。
    EntryKey entry_key(std::make_pair(entry.get_tag_tid(),
                                      entry.get_entry_tid()));
    // 首次看到的键追加到队尾并保存迭代器。
    if (m_entry_keys.find(entry_key) == m_entry_keys.end()) {
      m_entry_keys[entry_key] = m_entries.insert(m_entries.end(), entry);
    } else {
      ldout(m_cct, 10) << ": " << entry << " is duplicate, replacing" << dendl;
      // 重复键只替换未消费节点，保持原队列顺序。
      *m_entry_keys[entry_key] = entry;
    }

    // prune decoded / corrupted journal entries from front of bl
    bufferlist sub_bl;
    // 仅保留当前条目之后的字节，下一轮从新缓冲起点解码。
    sub_bl.substr_of(m_read_bl, iter.get_off(),
                     m_read_bl.length() - iter.get_off());
    sub_bl.swap(m_read_bl);
    // 更换缓冲后重建迭代器，旧偏移不能继续使用。
    iter = bufferlist::iterator(&m_read_bl, 0);

    // advance the decoded entry offset
    // 绝对解码位置需同时计入本条长度和此前累计的填充。
    m_read_bl_off += entry_len + pad_len;
    pad_len = 0;
  }

  // 扫描中断时将未解码尾部记入异常区间，补读后可重新验证。
  if (invalid) {
    uint32_t invalid_end_off = m_read_bl_off + m_read_bl.length();
    if (!partial_entry) {
      lderr(m_cct) << ": corruption range [" << invalid_start_off
                   << ", " << invalid_end_off << ")" << dendl;
    }
    // 记录从异常起点到缓冲末尾的字节数。
    m_invalid_ranges.insert(invalid_start_off,
                            invalid_end_off - invalid_start_off);
  }

  // 异常不能用尾部截断解释时，返回数据损坏错误。
  if (!m_invalid_ranges.empty() && !partial_entry) {
    return -EBADMSG;
  // 完整预算仍缺数据或当前没有可交付条目时立即接续读取。
  } else if (partial_entry && (full_fetch || m_entries.empty())) {
    // 内部重读标记使本轮暂时错误不会直接交给外层。
    *refetch = true;
    return -EAGAIN;
  }

  // 分段读取已有完整条目时可先交付，半条留到后续读取。
  return 0;
}

// 重解码前只清除与当前窗口相交的异常范围。
void ObjectPlayer::clear_invalid_range(uint32_t off, uint32_t len) {
  // possibly remove previously partial record region
  InvalidRanges decode_range;
  // 用对象内起点及长度构造本次重试窗口。
  decode_range.insert(off, len);
  InvalidRanges intersect_range;
  // 取交集使窗口之外的异常证据保持不变。
  intersect_range.intersection_of(m_invalid_ranges, decode_range);
  // 仅删除确实重叠的部分。
  if (!intersect_range.empty()) {
    ldout(m_cct, 20) << ": clearing invalid range: " << intersect_range
                     << dendl;
    m_invalid_ranges.subtract(intersect_range);
  }
}

// 持计时器锁安排一次轮询，不在事件内自行循环。
void ObjectPlayer::schedule_watch() {
  ceph_assert(ceph_mutex_is_locked(m_timer_lock));
  // 没有外层等待者就无需创建事件。
  if (m_watch_ctx == NULL) {
    return;
  }

  ldout(m_cct, 20) << __func__ << ": " << m_oid << " scheduling watch" << dendl;
  // 一个播放器最多保留一个尚未触发的定时事件。
  ceph_assert(m_watch_task == nullptr);
  // 按秒延后执行，零延迟也通过计时器触发。
  m_watch_task = m_timer.add_event_after(
    m_watch_interval,
    new LambdaContext([this](int) {
	handle_watch_task();
      }));
}

// 在触发前尝试撤销事件，返回值决定谁负责完成通知。
bool ObjectPlayer::cancel_watch() {
  ceph_assert(ceph_mutex_is_locked(m_timer_lock));
  ldout(m_cct, 20) << __func__ << ": " << m_oid << " cancelling watch" << dendl;
  // 只有任务指针仍在时才能向计时器申请撤销。
  if (m_watch_task != nullptr) {
    bool canceled = m_timer.cancel_event(m_watch_task);
    // 同锁排除了并发触发，此时要求撤销成功。
    ceph_assert(canceled);

    // 清除已失效的任务地址，调用方接手取消通知。
    m_watch_task = nullptr;
    return true;
  }
  // 定时事件已不在手中，不能在这里重复完成。
  return false;
}

// 定时器在持有配套锁的情况下触发一次增量读取。
void ObjectPlayer::handle_watch_task() {
  ceph_assert(ceph_mutex_is_locked(m_timer_lock));

  ldout(m_cct, 10) << __func__ << ": " << m_oid << " polling" << dendl;
  ceph_assert(m_watch_ctx != nullptr);
  ceph_assert(m_watch_task != nullptr);

  // 发起读取前清空事件指针，此后取消只能影响返回状态。
  m_watch_task = nullptr;
  // 由轮询专用上下文把最终读取结果送回取消检查。
  fetch(new C_WatchFetch(this));
}

// 读取结束后取走本轮唯一的轮询通知。
void ObjectPlayer::handle_watch_fetched(int r) {
  ldout(m_cct, 10) << __func__ << ": " << m_oid << " poll complete, r=" << r
                   << dendl;

  Context *watch_ctx = nullptr;
  {
    // 与取消路径共用计时器锁，决定最终交付的结果。
    std::lock_guard timer_locker{m_timer_lock};
    std::swap(watch_ctx, m_watch_ctx);

    // 若取消已到达，消费标记并用取消状态覆盖读取结果。
    if (m_unwatched) {
      m_unwatched = false;
      r = -ECANCELED;
    }
  }

  // 释放计时器锁后才通知外层，允许再次安排事件。
  if (watch_ctx != nullptr) {
    watch_ctx->complete(r);
  }
}

// 将一次底层读取折叠进可能需要多次补读的上层请求。
void ObjectPlayer::C_Fetch::finish(int r) {
  bool refetch = false;
  // 根据读取结果更新缓存并取得是否需要内部续读的独立判断。
  r = object_player->handle_fetch_complete(r, read_bl, &refetch);

  {
    // 在对象锁下结束本轮占用，后续请求才能再次进入。
    std::lock_guard locker{object_player->m_lock};
    object_player->m_fetch_in_progress = false;
  }

  // 续读沿用原通知目标，本次不单独完成调用者。
  if (refetch) {
    object_player->fetch(on_finish);
    return;
  }

  // 通知前放弃本轮持有的播放器引用，外层可安全收尾。
  object_player.reset();
  on_finish->complete(r);
}

// 将普通读取结果转回本次定时轮询的交付逻辑。
void ObjectPlayer::C_WatchFetch::finish(int r) {
  object_player->handle_watch_fetched(r);
}

} // namespace journal
