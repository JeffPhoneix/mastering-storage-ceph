// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/JournalTrimmer.h"
#include "journal/Utils.h"
#include "common/Cond.h"
#include "common/errno.h"
#include <limits>

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << "JournalTrimmer: " << this << " "

namespace journal {

// 每组共用一个完成上下文，所有分条的删除结果到齐后才推进边界。
struct JournalTrimmer::C_RemoveSet : public Context {
  // 外层跟踪器在整组收尾前阻止关闭流程释放回收器。
  JournalTrimmer *journal_trimmer;
  // 保留发起时的组号，回调时全局保留边界可能已经改变。
  uint64_t object_set;
  // 这把锁只串行化同组回调，不保护跨组的回收目标。
  ceph::mutex lock = ceph::make_mutex("JournalTrimmer::m_lock");
  // 每个对象消耗一个名额，包括原本不存在的对象。
  uint32_t refs;
  // 初值表示全组缺失，实际删除成功或其他错误会改变汇总结果。
  int return_value;

  // 按分条宽度预置计数，允许先发出的请求立即完成。
  C_RemoveSet(JournalTrimmer *_journal_trimmer, uint64_t _object_set,
              uint8_t _splay_width);
  // 覆盖默认完成逻辑，避免首个回调就销毁共享上下文。
  void complete(int r) override;
  // 最后一个回调负责衔接下一组及本组的在途记账。
  void finish(int r) override {
    // 先决定是否发起下一组，使连续删除期间跟踪计数不会提前归零。
    journal_trimmer->handle_set_removed(r, object_set);
    // 此后关闭等待者可能释放回收器。
    journal_trimmer->m_async_op_tracker.finish_op();
  }
};

// 绑定数据池和日志头元数据，监听客户端位置变化以回收旧组。
JournalTrimmer::JournalTrimmer(librados::IoCtx &ioctx,
                               const std::string &object_oid_prefix,
                               const ceph::ref_t<JournalMetadata>& journal_metadata)
    : m_cct(NULL), m_object_oid_prefix(object_oid_prefix),
      m_journal_metadata(journal_metadata), m_metadata_listener(this),
      m_remove_set_pending(false),
      m_remove_set(0), m_remove_set_ctx(NULL) {
  // 复制数据池上下文，删除对象时无需借用调用方的句柄。
  m_ioctx.dup(ioctx);
  m_cct = reinterpret_cast<CephContext *>(m_ioctx.cct());

  // 初始状态就绪后才接受元数据通知。
  m_journal_metadata->add_listener(&m_metadata_listener);
}

// 析构要求上层已启动关闭并按回调约定等待。
JournalTrimmer::~JournalTrimmer() {
  ceph_assert(m_shutdown);
}

// 先切断新通知，再催写提交位置并等待已有操作退出。
void JournalTrimmer::shut_down(Context *on_finish) {
  ldout(m_cct, 20) << __func__ << dendl;
  {
    // 将关闭标记的检查与设置串行化，拒绝重复关闭。
    std::lock_guard locker{m_lock};
    ceph_assert(!m_shutdown);
    m_shutdown = true;
  }

  // 在回收锁外注销，避免与正在进入回收路径的通知互等。
  m_journal_metadata->remove_listener(&m_metadata_listener);

  // chain the shut down sequence (reverse order)
  // 位置刷写返回后无论结果如何都转入排空，原错误未传给等待者。
  on_finish = new LambdaContext([this, on_finish](int r) {
      m_async_op_tracker.wait_for_ops(on_finish);
    });
  // 让延迟提交持有的回调也有机会释放跟踪名额。
  m_journal_metadata->flush_commit_position(on_finish);
}

// 显式清空从当前最小组开始，目标包括活动组。
void JournalTrimmer::remove_objects(bool force, Context *on_finish) {
  ldout(m_cct, 20) << __func__ << dendl;

  // 在先前跟踪的操作退出后再检查删除资格。
  on_finish = new LambdaContext([this, force, on_finish](int r) {
				    // 持锁检查已有任务并登记本次目标，避免与后台裁剪同时改写状态。
				    std::lock_guard locker{m_lock};

      // 此处报告忙后没有返回，后续检查和删除仍可能执行。
      if (m_remove_set_pending) {
        on_finish->complete(-EBUSY);
      }

      // 强制模式跳过注册数量检查，普通模式要求恰有一个注册项。
      if (!force) {
        JournalMetadata::RegisteredClients registered_clients;
        // 取全部注册项计数，断开状态也计入。
        m_journal_metadata->get_registered_clients(&registered_clients);

        // 没有注册项时以参数错误结束本次检查。
        if (registered_clients.size() == 0) {
          on_finish->complete(-EINVAL);
          return;
        // 多个注册项可能仍需这些数据，拒绝普通清空。
        } else if (registered_clients.size() > 1) {
          on_finish->complete(-EBUSY);
          return;
        }
      }

      // 使用最大组号让后续循环由活动组上界决定何时停止。
      m_remove_set = std::numeric_limits<uint64_t>::max();
      // 在投递首组前占用删除状态并保存整个清空请求的回调。
      m_remove_set_pending = true;
      m_remove_set_ctx = on_finish;

      // 从元数据记录的最老保留组开始逐组删除。
      remove_set(m_journal_metadata->get_minimum_set());
    });

  // 等待此前的位置回调和整组删除结束后才进入上述检查。
  m_async_op_tracker.wait_for_ops(on_finish);
}

// 将业务确认交给元数据层，只有连续已确认的前缀才能推进位置。
void JournalTrimmer::committed(uint64_t commit_tid) {
  ldout(m_cct, 20) << __func__ << ": commit_tid=" << commit_tid << dendl;
  // 传入工厂，位置真正推进时才为这次更新计入在途操作。
  m_journal_metadata->committed(commit_tid,
                                m_create_commit_position_safe_context);
}

// 后台裁剪以要保留的第一组为排他上界。
void JournalTrimmer::trim_objects(uint64_t minimum_set) {
  // 调用者必须持锁，使目标合并和启动删除不可分割。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  ldout(m_cct, 20) << __func__ << ": min_set=" << minimum_set << dendl;
  // 已到达或越过目标时无需重删旧组。
  if (minimum_set <= m_journal_metadata->get_minimum_set()) {
    return;
  }

  // 已有删除时只扩展目标，由当前组的完成回调继续推进。
  if (m_remove_set_pending) {
    m_remove_set = std::max(m_remove_set, minimum_set);
    return;
  }

  // 空闲时登记新边界，先删最老的一组。
  m_remove_set = minimum_set;
  m_remove_set_pending = true;
  remove_set(m_journal_metadata->get_minimum_set());
}

// 对同组各对象并发发起删除，组间由完成回调串行推进。
void JournalTrimmer::remove_set(uint64_t object_set) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 跟踪单位为整组，单个对象完成不会单独释放名额。
  m_async_op_tracker.start_op();
  uint8_t splay_width = m_journal_metadata->get_splay_width();
  // 一个共享上下文汇集整个分条宽度的结果。
  C_RemoveSet *ctx = new C_RemoveSet(this, object_set, splay_width);

  ldout(m_cct, 20) << __func__ << ": removing object set " << object_set
                   << dendl;
  // 组号乘宽度得到首对象号，下一组首对象不在本次范围内。
  for (uint64_t object_number = object_set * splay_width;
       object_number < (object_set + 1) * splay_width;
       ++object_number) {
    // 使用与追加端相同的编号规则定位数据对象。
    std::string oid = utils::get_object_name(m_object_oid_prefix,
                                             object_number);

    ldout(m_cct, 20) << "removing journal object " << oid << dendl;
    // 各请求各自持有完成句柄，结果都交给同一个组上下文。
    auto comp =
      librados::Rados::aio_create_completion(ctx, utils::rados_ctx_callback);
    // 带满池相关标志尝试释放空间，最终结果仍由异步回调判断。
    int r = m_ioctx.aio_remove(oid, comp,
                               CEPH_OSD_FLAG_FULL_FORCE | CEPH_OSD_FLAG_FULL_TRY);
    // 这里只验证请求已提交，释放调用方的句柄引用不代表删除完成。
    ceph_assert(r == 0);
    comp->release();
  }
}

// 根据所有未断开客户端仍需的最老分条计算保留边界。
void JournalTrimmer::handle_metadata_updated() {
  ldout(m_cct, 20) << __func__ << dendl;

  // 锁内计算并合并目标，避免删除完成回调穿插修改任务状态。
  std::lock_guard locker{m_lock};

  JournalMetadata::RegisteredClients registered_clients;
  // 复制注册表后遍历，后续元数据更新可再次触发计算。
  m_journal_metadata->get_registered_clients(&registered_clients);

  uint8_t splay_width = m_journal_metadata->get_splay_width();
  uint64_t minimum_set = m_journal_metadata->get_minimum_set();
  uint64_t active_set = m_journal_metadata->get_active_set();
  // 默认保留活动组，即使没有客户端给出更早的位置。
  uint64_t minimum_commit_set = active_set;
  std::string minimum_client_id;

  // 每个参与者都能把保留边界向更早的组拉回。
  for (auto &client : registered_clients) {
    // 已断开的客户端不再阻止历史对象回收。
    if (client.state == cls::journal::CLIENT_STATE_DISCONNECTED) {
      continue;
    }

    // 任一参与者尚无提交位置就保留现有全部组，无需继续取最小值。
    if (client.commit_position.object_positions.empty()) {
      // client hasn't recorded any commits
      minimum_commit_set = minimum_set;
      minimum_client_id = client.id;
      break;
    }

    // 同一客户端各分条可能跨组，不能只看最新的一条。
    for (auto &position : client.commit_position.object_positions) {
      // 用对象号整除分条宽度还原所在组。
      uint64_t object_set = position.object_number / splay_width;
      // 只向更早的方向收紧边界，同时记下限制回收的客户端。
      if (object_set < minimum_commit_set) {
        minimum_client_id = client.id;
        minimum_commit_set = object_set;
      }
    }
  }

  // 只有保留边界前移才启动或扩展回收。
  if (minimum_commit_set > minimum_set) {
    trim_objects(minimum_commit_set);
  } else {
    ldout(m_cct, 20) << "object set " << minimum_commit_set << " still "
                     << "in-use by client " << minimum_client_id << dendl;
  }
}

// 一组收齐后先消除全组缺失，再决定是否继续删除。
void JournalTrimmer::handle_set_removed(int r, uint64_t object_set) {
  ldout(m_cct, 20) << __func__ << ": r=" << r << ", set=" << object_set << ", "
                   << "trim=" << m_remove_set << dendl;

  // 与新目标合并共用锁，当前组退出后可立即登记下一组。
  std::lock_guard locker{m_lock};
  m_remove_set_pending = false;

  // 全组均已不存在也满足回收目的，允许重试跨过空洞。
  if (r == -ENOENT) {
    // no objects within the set existed
    r = 0;
  }
  // 其他错误停在原边界，已成功删除的对象不会回滚。
  if (r == 0) {
    // advance the minimum set to the next set
    // 元数据层异步写头并更新本地最小组，此处不等待头写完成。
    m_journal_metadata->set_minimum_set(object_set + 1);
    // 重读两个边界，后续选择以当前缓存为准。
    uint64_t active_set = m_journal_metadata->get_active_set();
    uint64_t minimum_set = m_journal_metadata->get_minimum_set();

    // 尚未达到目标且没有越过活动组时，接续删除新的最小组。
    if (m_remove_set > minimum_set && minimum_set <= active_set) {
      m_remove_set_pending = true;
      remove_set(minimum_set);
    }
  }

  // 后台裁剪没有外部回调，显式清空在终止或出错时才回报。
  if (m_remove_set_ctx != nullptr && !m_remove_set_pending) {
    ldout(m_cct, 20) << "completing remove set context" << dendl;
    // 此处持有回收锁，回调返回后清除保存的指针。
    m_remove_set_ctx->complete(r);
    m_remove_set_ctx = nullptr;
  }
}

// 初值按所有对象均不存在处理，每次回调核销一个分条。
JournalTrimmer::C_RemoveSet::C_RemoveSet(JournalTrimmer *_journal_trimmer,
                                         uint64_t _object_set,
                                         uint8_t _splay_width)
  : journal_trimmer(_journal_trimmer), object_set(_object_set),
    lock(ceph::make_mutex(utils::unique_lock_name("C_RemoveSet::lock", this))),
    refs(_splay_width), return_value(-ENOENT) {
}

// 合并乱序结果，首个非缺失错误优先于成功和缺失。
void JournalTrimmer::C_RemoveSet::complete(int r) {
  // 保护汇总值及剩余数，确保只有一个回调负责收尾。
  lock.lock();
  // 一旦记录实际错误，后到的其他结果都不能覆盖它。
  if (r < 0 && r != -ENOENT &&
      (return_value == -ENOENT || return_value == 0)) {
    return_value = r;
  // 只要删到一个对象就不再是全组缺失。
  } else if (r == 0 && return_value == -ENOENT) {
    return_value = 0;
  }

  // 最后一个名额耗尽才允许外层推进最小组。
  if (--refs == 0) {
    finish(return_value);
    // 销毁包含互斥量的上下文前先解锁。
    lock.unlock();
    delete this;
  } else {
    // 尚有回调未到，保留共享上下文。
    lock.unlock();
  }
}

} // namespace journal
