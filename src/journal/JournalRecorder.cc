// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/JournalRecorder.h"
#include "common/errno.h"
#include "journal/Entry.h"
#include "journal/Utils.h"

#include <atomic>

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << "JournalRecorder: " << this << " " << __func__ \
                           << ": "

using std::shared_ptr;

namespace journal {

namespace {

// 汇合多个对象的刷写回调，额外保留一个由发起方释放的名额。
struct C_Flush : public Context {
  // 保持元数据及其完成队列入口可用。
  ceph::ref_t<JournalMetadata> journal_metadata;
  // 只由计数归零的一方投递最终通知。
  Context *on_finish;
  // 原子递减决定最后一个完成者，计数也包含发起方。
  std::atomic<int64_t> pending_flushes{0};
  // 零表示尚未记下失败，此字段自身没有原子保护。
  int ret_val = 0;

  // 预置全部名额以允许空对象在遍历期间同步返回。
  C_Flush(ceph::ref_t<JournalMetadata> _journal_metadata, Context *_on_finish,
          size_t _pending_flushes)
    : journal_metadata(std::move(_journal_metadata)),
      on_finish(_on_finish),
      pending_flushes(_pending_flushes) {
  }

  // 自行管理多次完成与销毁，不能由首个回调释放上下文。
  void complete(int r) override {
    // 已有错误时不再覆盖，原子计数并不串行化这里的读写。
    if (r < 0 && ret_val == 0) {
      ret_val = r;
    }
    // 发起方及所有分条都已交回名额才能通知。
    if (--pending_flushes == 0) {
      // ensure all prior callback have been flushed as well
      // 把最终结果排到元数据队列，避免在对象回调栈内直接收尾。
      journal_metadata->queue(on_finish, ret_val);
      // 工作队列已接管外层通知，共享计数器可以释放。
      delete this;
    }
  }
  // 汇合与销毁均由重载的完成入口负责。
  void finish(int r) override {
  }
};

} // anonymous namespace

// 从当前活动组建立分条表，使每个偏移都有独立追加队列。
JournalRecorder::JournalRecorder(librados::IoCtx &ioctx,
                                 std::string_view object_oid_prefix,
                                 ceph::ref_t<JournalMetadata> journal_metadata,
                                 uint64_t max_in_flight_appends)
  : m_object_oid_prefix(object_oid_prefix),
    m_journal_metadata(std::move(journal_metadata)),
    m_max_in_flight_appends(max_in_flight_appends),
    m_listener(this),
    m_object_handler(this),
    // 以缓存的活动组作为第一个写入目标。
    m_current_set(m_journal_metadata->get_active_set()),
    // 按分条宽度一次建齐锁，换组时沿用相同地址。
    m_object_locks{ceph::make_lock_container<ceph::mutex>(
      m_journal_metadata->get_splay_width(), [](const size_t splay_offset) {
      return ceph::make_mutex("ObjectRecorder::m_lock::" +
			      std::to_string(splay_offset));
    })}
{
  // 持总锁初始化映射，遵守后续查表与切换使用的锁序。
  std::lock_guard locker{m_lock};
  // 复制数据池句柄供后续换组时构造对象。
  m_ioctx.dup(ioctx);
  m_cct = reinterpret_cast<CephContext*>(m_ioctx.cct());

  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 每个偏移对应组内一个连续编号的对象。
  for (uint8_t splay_offset = 0; splay_offset < splay_width; ++splay_offset) {
    // 将组内偏移换算为跨组唯一的对象号。
    uint64_t object_number = splay_offset + (m_current_set * splay_width);
    // 持槽锁创建记录器，初次设置批量参数也要求此锁。
    std::lock_guard locker{m_object_locks[splay_offset]};
    m_object_ptrs[splay_offset] = create_object_recorder(
      object_number, &m_object_locks[splay_offset]);
  }

  // 所有槽就绪后再接收活动组变化。
  m_journal_metadata->add_listener(&m_listener);
}

// 解绑元数据通知后检查是否还有可能访问本实例的切换回调。
JournalRecorder::~JournalRecorder() {
  // 注销可能等待进行中的通知，先于获取总锁执行。
  m_journal_metadata->remove_listener(&m_listener);

  // 在切组状态的保护锁下核对两类在途计数。
  std::lock_guard locker{m_lock};
  ceph_assert(m_in_flight_advance_sets == 0);
  ceph_assert(m_in_flight_object_closes == 0);
}

// 先刷各对象，再检查能否向上层交还记录器。
void JournalRecorder::shut_down(Context *on_safe) {
  // 包装刷写结果，使后续等待切组时仍能回报原始状态。
  on_safe = new LambdaContext(
    [this, on_safe](int r) {
      Context *ctx = nullptr;
      {
	// 与推进回调共用总锁，防止检查后错过完成通知。
	std::lock_guard locker{m_lock};
        // 若本地仍在推进组号，把唯一的关闭等待者交给推进回调。
        if (m_in_flight_advance_sets != 0) {
          ceph_assert(m_on_object_set_advanced == nullptr);
          // 捕获刷写结果，忽略稍后唤醒时传入的状态。
          m_on_object_set_advanced = new LambdaContext(
            [on_safe, r](int) {
              on_safe->complete(r);
            });
        } else {
          // 没有推进请求就把通知留给当前回调。
          ctx = on_safe;
        }
      }
      // 在锁外完成，调用方可能随即释放记录器。
      if (ctx != nullptr) {
        ctx->complete(r);
      }
    });
  // 所有分条共享一次汇合，最后才进入上面的关闭检查。
  flush(on_safe);
}

// 同时修改换组模板和已经打开的对象。
void JournalRecorder::set_append_batch_options(int flush_interval,
                                               uint64_t flush_bytes,
                                               double flush_age) {
  ldout(m_cct, 5) << "flush_interval=" << flush_interval << ", "
                  << "flush_bytes=" << flush_bytes << ", "
                  << "flush_age=" << flush_age << dendl;

  // 总锁排除换组，防止新对象继承一半更新的参数。
  std::lock_guard locker{m_lock};
  // 保存条数、字节数和秒数，后续创建对象时沿用。
  m_flush_interval = flush_interval;
  m_flush_bytes = flush_bytes;
  m_flush_age = flush_age;

  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 逐槽更新，其他槽上的已开始追加仍可独立结束。
  for (uint8_t splay_offset = 0; splay_offset < splay_width; ++splay_offset) {
    // 再取槽锁，避免发送路径同时读取批量条件。
    std::lock_guard object_locker{m_object_locks[splay_offset]};
    auto object_recorder = get_object(splay_offset);
    // 只修改阈值，不在此处主动触发发送。
    object_recorder->set_append_batch_options(flush_interval, flush_bytes,
                                              flush_age);
  }
}

// 为一条载荷分配日志身份和提交身份，再交给选中的分条。
Future JournalRecorder::append(uint64_t tag_tid,
                               const bufferlist &payload_bl) {
  ldout(m_cct, 20) << "tag_tid=" << tag_tid << dendl;

  // 串行分配序号并建立前驱关系，避免并发追加打乱跨槽顺序。
  m_lock.lock();

  // 条目序号按标签分配，决定该条在分条中的位置。
  uint64_t entry_tid = m_journal_metadata->allocate_entry_tid(tag_tid);
  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 同一标签内按序号取模轮转写入。
  uint8_t splay_offset = entry_tid % splay_width;

  // 在同一次锁定下确定对象及提交记录中的初始对象号。
  auto object_ptr = get_object(splay_offset);
  // 本地提交序号关联对象、标签与条目，溢出迁移时可修正对象号。
  uint64_t commit_tid = m_journal_metadata->allocate_commit_tid(
    object_ptr->get_object_number(), tag_tid, entry_tid);
  // 凭据同时携带日志身份和供业务确认的提交序号。
  auto future = ceph::make_ref<FutureImpl>(tag_tid, entry_tid, commit_tid);
  // 等前驱完成才能按顺序通知，即使不同对象的写回调乱序到达。
  future->init(m_prev_future);
  // 后续追加以本条为前驱。
  m_prev_future = future;

  // 先锁定所选槽再放总锁，防止换组在查表与入队之间替换对象。
  m_object_locks[splay_offset].lock();
  m_lock.unlock();

  // 在槽锁下编码，其他分条可同时处理各自的载荷。
  bufferlist entry_bl;
  // 写入标签、条目序号和载荷，提交序号只在本地使用。
  encode(Entry(future->get_tag_tid(), future->get_entry_tid(), payload_bl),
	 entry_bl);
  // 连同条目封装也必须能装入单个空对象。
  ceph_assert(entry_bl.length() <= m_journal_metadata->get_object_size());

  // 返回值表示容量触及边界，实际写结果由凭据报告。
  bool object_full = object_ptr->append({{future, entry_bl}});
  // 先放槽锁再申请总锁，避免与整组取锁形成反向依赖。
  m_object_locks[splay_offset].unlock();

  // 达到本地容量边界也要触发切换，无需等待服务端拒绝。
  if (object_full) {
    ldout(m_cct, 10) << "object " << object_ptr->get_oid() << " now full"
                     << dendl;
    // 重新持总锁后按原对象号核对，其他槽可能已发起切换。
    std::lock_guard l{m_lock};
    close_and_advance_object_set(object_ptr->get_object_number() / splay_width);
  }
  // 返回时追加可能仍在排队。
  return Future(future);
}

// 在对象表稳定期间向所有分条发起刷写。
void JournalRecorder::flush(Context *on_safe) {
  ldout(m_cct, 20) << dendl;

  C_Flush *ctx;
  {
    // 总锁防止遍历中途替换记录器。
    std::lock_guard locker{m_lock};

    // 多计发起方一次，所有对象都同步完成也不会在锁内结束汇合。
    ctx = new C_Flush(m_journal_metadata, on_safe, m_object_ptrs.size() + 1);
    // 空槽可以直接完成，有数据的槽等待其尾部凭据。
    for (const auto& p : m_object_ptrs) {
      p.second->flush(ctx);
    }

  }

  // avoid holding the lock in case there is nothing to flush
  // 解锁后交还额外名额，此后不能再访问汇合对象。
  ctx->complete(0);
}

// 调用者持总锁取得当前槽的强引用。
ceph::ref_t<ObjectRecorder> JournalRecorder::get_object(uint8_t splay_offset) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 偏移必须已在建表时分配，不允许查找时隐式新建。
  const auto& object_recorder = m_object_ptrs.at(splay_offset);
  ceph_assert(object_recorder);
  return object_recorder;
}

// 合并指向同一旧组的多个溢出请求。
void JournalRecorder::close_and_advance_object_set(uint64_t object_set) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // entry overflow from open object
  // 组号已变说明其他路径已接手切换，忽略迟到的溢出。
  if (m_current_set != object_set) {
    ldout(m_cct, 20) << "close already in-progress" << dendl;
    return;
  }

  // we shouldn't overflow upon append if already closed and we
  // shouldn't receive an overflowed callback if already closed
  // 同一当前组只能启动一轮本地推进。
  ceph_assert(m_in_flight_advance_sets == 0);
  ceph_assert(m_in_flight_object_closes == 0);

  // 检查本地起点与元数据缓存一致后再选择下一组。
  uint64_t active_set = m_journal_metadata->get_active_set();
  ceph_assert(m_current_set == active_set);
  // 先改目标组并登记推进，后到的旧组通知会被过滤。
  ++m_current_set;
  ++m_in_flight_advance_sets;

  ldout(m_cct, 10) << "closing active object set " << object_set << dendl;
  // 同步关完可立即发布，否则由最后一个关闭回调接手。
  if (close_object_set(m_current_set)) {
    advance_object_set();
  }
}

// 请求元数据层更新活动组，完成回调负责重新开组。
void JournalRecorder::advance_object_set() {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 仍有旧对象等待关闭时不得发布新组。
  ceph_assert(m_in_flight_object_closes == 0);
  ldout(m_cct, 10) << "advance to object set " << m_current_set << dendl;
  // 元数据层可能已跟上目标，此时也经队列返回。
  m_journal_metadata->set_active_set(m_current_set, new C_AdvanceObjectSet(
    this));
}

// 接收活动组更新结果并衔接等待的关闭请求。
void JournalRecorder::handle_advance_object_set(int r) {
  Context *on_object_set_advanced = nullptr;
  {
    // 持总锁和并发的元数据通知协调最终目标。
    std::lock_guard locker{m_lock};
    ldout(m_cct, 20) << __func__ << ": r=" << r << dendl;

    ceph_assert(m_in_flight_advance_sets > 0);
    // 无论更新是否成功，都先归还本次推进名额。
    --m_in_flight_advance_sets;

    // 过期不报错，其他失败也只记录，不在此处重发或终止开组。
    if (r < 0 && r != -ESTALE) {
      lderr(m_cct) << "failed to advance object set: " << cpp_strerror(r)
                   << dendl;
    }

    // 两类切换操作都已返回才可替换旧槽。
    if (m_in_flight_advance_sets == 0 && m_in_flight_object_closes == 0) {
      open_object_set();
      // 取走暂存通知，在总锁外唤醒等待者。
      std::swap(on_object_set_advanced, m_on_object_set_advanced);
    }
  }
  // 若关闭曾被推迟，唤醒包装回调以传递之前的刷写结果。
  if (on_object_set_advanced != nullptr) {
    on_object_set_advanced->complete(0);
  }
}

// 在完整持有各槽锁时将异组记录器替换为目标组记录器。
void JournalRecorder::open_object_set() {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  ldout(m_cct, 10) << "opening object set " << m_current_set << dendl;

  uint8_t splay_width = m_journal_metadata->get_splay_width();
  bool overflowed = false;

  // 保持各槽稳定，避免迁移中又有追加进入旧队列。
  auto lockers{lock_object_recorders()};
  // 逐槽核对实际对象号，已在目标组的对象保持不变。
  for (const auto& p : m_object_ptrs) {
    const auto& object_recorder = p.second;
    uint64_t object_number = object_recorder->get_object_number();
    // 仅迁移已关闭的旧组对象，在途批次须已收回。
    if (object_number / splay_width != m_current_set) {
      ceph_assert(object_recorder->is_closed());

      // ready to close object and open object in active set
      // 暂存任一新对象再次写满的事实，先完成其余槽的迁移。
      if (create_next_object_recorder(object_recorder)) {
        overflowed = true;
      }
    }
  }
  // 下次关组会重新获取全部槽锁，必须先释放这一轮。
  lockers.clear();

  // 积压条目可能一次填满新对象，需要继续推进整组。
  if (overflowed) {
    ldout(m_cct, 10) << "object set " << m_current_set << " now full" << dendl;
    ldout(m_cct, 10) << "" << dendl;
    close_and_advance_object_set(m_current_set);
  }
}

// 停止向目标组以外的对象发送，统计需要等待的关闭数。
bool JournalRecorder::close_object_set(uint64_t active_set) {
  ldout(m_cct, 10) << "active_set=" << active_set << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // object recorders will invoke overflow handler as they complete
  // closing the object to ensure correct order of future appends
  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 在总锁内依次锁住所有槽，使关组不与单槽追加交错。
  auto lockers{lock_object_recorders()};
  // 每个旧对象只登记一次异步关闭。
  for (const auto& p : m_object_ptrs) {
    const auto& object_recorder = p.second;
    // 已位于目标组的记录器无需关闭。
    if (object_recorder->get_object_number() / splay_width != active_set) {
      ldout(m_cct, 10) << "closing object " << object_recorder->get_oid()
                       << dendl;
      // flush out all queued appends and hold future appends
      // 返回假表示还有请求或回调，稍后会收到关闭通知。
      if (!object_recorder->close()) {
        ++m_in_flight_object_closes;
        ldout(m_cct, 10) << "object " << object_recorder->get_oid() << " "
                         << "close in-progress" << dendl;
      } else {
        ldout(m_cct, 10) << "object " << object_recorder->get_oid() << " closed"
                         << dendl;
      }
    }
  }
  // 返回真时调用者可以同步执行下一阶段。
  return (m_in_flight_object_closes == 0);
}

// 用同一数据池、分条锁和回调入口建立指定编号的记录器。
ceph::ref_t<ObjectRecorder> JournalRecorder::create_object_recorder(
    uint64_t object_number, ceph::mutex* lock) {
  ldout(m_cct, 10) << "object_number=" << object_number << dendl;
  // 由前缀和对象号定位数据，容量由元数据中的阶数决定。
  auto object_recorder = ceph::make_ref<ObjectRecorder>(
    m_ioctx, utils::get_object_name(m_object_oid_prefix, object_number),
    object_number, lock, m_journal_metadata->get_work_queue(),
    &m_object_handler, m_journal_metadata->get_order(),
    m_max_in_flight_appends);
  // 新槽首次接收迁移数据前先继承当前批量策略。
  object_recorder->set_append_batch_options(m_flush_interval, m_flush_bytes,
                                            m_flush_age);
  return object_recorder;
}

// 在同一分条内迁移尚未完成的追加，保留原凭据和顺序。
bool JournalRecorder::create_next_object_recorder(
    ceph::ref_t<ObjectRecorder> object_recorder) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  uint64_t object_number = object_recorder->get_object_number();
  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 由旧编号恢复槽位，切换只改变组号。
  uint8_t splay_offset = object_number % splay_width;
  ldout(m_cct, 10) << "object_number=" << object_number << dendl;

  // 新旧记录器共用这把锁，交接过程中不能再向旧队列追加。
  ceph_assert(ceph_mutex_is_locked(m_object_locks[splay_offset]));

  // 用最新目标组计算编号，允许跟随其他客户端跨过多组。
  auto new_object_recorder = create_object_recorder(
     (m_current_set * splay_width) + splay_offset, &m_object_locks[splay_offset]);

  ldout(m_cct, 10) << "old oid=" << object_recorder->get_oid() << ", "
                   << "new oid=" << new_object_recorder->get_oid() << dendl;
  AppendBuffers append_buffers;
  // 接收旧对象未发或因溢出退回的条目，并解绑旧刷写入口。
  object_recorder->claim_append_buffers(&append_buffers);

  // update the commit record to point to the correct object number
  // 每条待迁移记录都须改写提交位置，避免回收器仍按旧对象计算。
  for (auto &append_buffer : append_buffers) {
    m_journal_metadata->overflow_commit_tid(
      append_buffer.first->get_commit_tid(),
      new_object_recorder->get_object_number());
  }

  // 整批交给新对象，重新绑定凭据并检查是否再次触及容量边界。
  bool object_full = new_object_recorder->append(std::move(append_buffers));
  if (object_full) {
    ldout(m_cct, 10) << "object " << new_object_recorder->get_oid() << " "
                     << "now full" << dendl;
  }

  // 完成队列交接后才将新引用公布到槽表。
  m_object_ptrs[splay_offset] = std::move(new_object_recorder);
  return object_full;
}

// 跟随其他客户端已发布的更大活动组。
void JournalRecorder::handle_update() {
  // 在总锁下合并外部更新与本地切组。
  std::lock_guard locker{m_lock};

  uint64_t active_set = m_journal_metadata->get_active_set();
  // 相同或更早的通知不能使本地目标倒退。
  if (m_current_set < active_set) {
    // peer journal client advanced the active set
    ldout(m_cct, 10) << "current_set=" << m_current_set << ", "
                     << "active_set=" << active_set << dendl;

    uint64_t current_set = m_current_set;
    // 先更新目标，让进行中的关闭或推进回调也能看到最新组号。
    m_current_set = active_set;
    // 已有切换时由原回调续接，避免重复关闭。
    if (m_in_flight_advance_sets == 0 && m_in_flight_object_closes == 0) {
      ldout(m_cct, 10) << "closing current object set " << current_set << dendl;
      // 外部已发布组号，同步关闭后可直接打开目标组。
      if (close_object_set(active_set)) {
        open_object_set();
      }
    }
  }
}

// 处理未能同步关闭的单个对象，最后一个负责继续切换。
void JournalRecorder::handle_closed(ObjectRecorder *object_recorder) {
  ldout(m_cct, 10) << object_recorder->get_oid() << dendl;

  // 在总锁内验证通知来源并核销等待名额。
  std::lock_guard locker{m_lock};

  uint64_t object_number = object_recorder->get_object_number();
  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 由编号定位原槽，确认回调仍属于表中的对象。
  uint8_t splay_offset = object_number % splay_width;
  auto& active_object_recorder = m_object_ptrs.at(splay_offset);
  ceph_assert(active_object_recorder->get_object_number() == object_number);

  // 对应的异步关闭必须尚未核销。
  ceph_assert(m_in_flight_object_closes > 0);
  --m_in_flight_object_closes;

  // object closed after advance active set committed
  ldout(m_cct, 10) << "object " << active_object_recorder->get_oid()
                   << " closed" << dendl;
  // 等所有旧对象退出后才能复用槽位。
  if (m_in_flight_object_closes == 0) {
    // 没有本地推进请求说明组号由外部更新，直接开组。
    if (m_in_flight_advance_sets == 0) {
      // peer forced closing of object set
      open_object_set();
    } else {
      // local overflow advanced object set
      // 本地溢出导致的关闭还需先提交活动组更新。
      advance_object_set();
    }
  }
}

// 将对象层异步发现的容量不足转为整组切换。
void JournalRecorder::handle_overflow(ObjectRecorder *object_recorder) {
  ldout(m_cct, 10) << object_recorder->get_oid() << dendl;

  // 持总锁检查通知对应的槽还未被替换。
  std::lock_guard locker{m_lock};

  uint64_t object_number = object_recorder->get_object_number();
  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 用组内偏移查表，再按完整编号核实回调来源。
  uint8_t splay_offset = object_number % splay_width;
  auto& active_object_recorder = m_object_ptrs.at(splay_offset);
  ceph_assert(active_object_recorder->get_object_number() == object_number);

  ldout(m_cct, 10) << "object " << active_object_recorder->get_oid()
                   << " overflowed" << dendl;
  // 按发生溢出的原组去重，避免重复推进。
  close_and_advance_object_set(object_number / splay_width);
}

// 按固定顺序获取全体槽锁，锁的寿命由返回容器控制。
JournalRecorder::Lockers JournalRecorder::lock_object_recorders() {
  Lockers lockers;
  // 提前留出每槽一个锁持有者的位置。
  lockers.reserve(m_object_ptrs.size());
  // 与追加一致地先持总锁，再依槽序取得各对象锁。
  for (auto& lock : m_object_locks) {
    lockers.emplace_back(lock);
  }
  return lockers;
}

} // namespace journal
