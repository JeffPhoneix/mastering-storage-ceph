// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/managed_lock/BreakRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/neorados/RADOS.hpp"
#include "include/stringify.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_types.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/asio/Utils.h"
#include "librbd/managed_lock/GetLockerRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::managed_lock::BreakRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace managed_lock {

using util::create_context_callback;
using util::create_rados_callback;

// 保留原始锁记录和策略副本，供观察者查询及后续复查共同使用。
template <typename I>
BreakRequest<I>::BreakRequest(librados::IoCtx& ioctx,
                              AsioEngine& asio_engine,
                              const std::string& oid, const Locker &locker,
                              bool exclusive, bool blocklist_locker,
                              uint32_t blocklist_expire_seconds,
                              bool force_break_lock, Context *on_finish)
  : m_ioctx(ioctx), m_cct(reinterpret_cast<CephContext *>(m_ioctx.cct())),
    m_asio_engine(asio_engine), m_oid(oid), m_locker(locker),
    m_exclusive(exclusive), m_blocklist_locker(blocklist_locker),
    m_blocklist_expire_seconds(blocklist_expire_seconds),
    m_force_break_lock(force_break_lock), m_on_finish(on_finish) {
}

// 从列举观察者开始，强制破锁也要等待读取结果。
template <typename I>
void BreakRequest<I>::send() {
  send_get_watchers();
}

// 一次异步读取分别接收观察者列表和列表子操作的返回值。
template <typename I>
void BreakRequest<I>::send_get_watchers() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectReadOperation op;
  // 让列表子操作将数据和状态写入能存活至回调的成员。
  op.list_watchers(&m_watchers, &m_watchers_ret_val);

  using klass = BreakRequest<I>;
  // 绑定读完成回调，在该回调内统一检查两层状态。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_get_watchers>(this);
  // 清空接收区后向锁所在的对象提交读取。
  m_out_bl.clear();
  int r = m_ioctx.aio_operate(m_oid, rados_completion, &op, &m_out_bl);
  // 此处只断言提交成功，尚不能判定观察者是否存在。
  ceph_assert(r == 0);
  // 放下提交方持有的完成句柄引用，保留异步回调。
  rados_completion->release();
}

// 从观察者列表判断原持有者是否仍有对应注册。
template <typename I>
void BreakRequest<I>::handle_get_watchers(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 外层失败时保留其错误，只有成功才读取子操作状态。
  if (r == 0) {
    r = m_watchers_ret_val;
  }
  // 列举失败不能当作没有观察者，即使强制破锁也在这里停止。
  if (r < 0) {
    lderr(m_cct) << "failed to retrieve watchers: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 空列表不会命中，仍需复查锁记录。
  bool found_alive_locker = false;
  // 逐条核对同一对象的观察注册，后续不匹配的记录不会清除先前的命中。
  for (auto &watcher : m_watchers) {
    ldout(m_cct, 20) << "watcher=["
                     << "addr=" << watcher.addr << ", "
                     << "entity=client." << watcher.watcher_id << "]" << dendl;

    // 在地址数组长度内比较地址，还须匹配从锁 cookie 解出的观察句柄。
    if ((strncmp(m_locker.address.c_str(),
                 watcher.addr, sizeof(watcher.addr)) == 0) &&
        (m_locker.handle == watcher.cookie)) {
      ldout(m_cct, 10) << "lock owner is still alive" << dendl;
      // 任一注册同时满足两个条件就按原持有者仍在线处理。
      found_alive_locker = true;
    }
  }

  // 普通破锁遇到匹配注册时返回可重试状态，不封禁也不删除锁。
  if (!m_force_break_lock && found_alive_locker) {
    finish(-EAGAIN);
    return;
  }

  // 未命中或允许强制时仍要复查，列举期间锁可能已转手。
  send_get_locker();
}

// 读取新的持有者记录，与调用方最初选中的目标分开保存。
template <typename I>
void BreakRequest<I>::send_get_locker() {
  ldout(m_cct, 10) << dendl;

  using klass = BreakRequest<I>;
  // 在子请求回调中核对观察者查询期间是否发生换主。
  Context *ctx = create_context_callback<klass, &klass::handle_get_locker>(
    this);
  // 按原来的锁模式重新筛选记录，输出写入独立的复查槽。
  auto req = GetLockerRequest<I>::create(m_ioctx, m_oid, m_exclusive,
                                         &m_refreshed_locker, ctx);
  // 等待查锁完成后才决定是否封禁原地址。
  req->send();
}

// 只有复查得到同一条非空记录，才能继续针对原目标操作。
template <typename I>
void BreakRequest<I>::handle_get_locker(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 原锁已消失，直接报告成功，无需封禁或再次删除。
  if (r == -ENOENT) {
    ldout(m_cct, 5) << "no lock owner" << dendl;
    finish(0);
    return;
  // 除不兼容以外的读取错误原样上报，不能据此推断锁已释放。
  } else if (r < 0 && r != -EBUSY) {
    lderr(m_cct) << "failed to retrieve lockers: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  // 剩下的锁忙表示当前记录不兼容，清除可能只填了一部分的复查结果。
  } else if (r < 0) {
    m_refreshed_locker = {};
  }

  // 身份有变或复查无有效记录都要求重新选定目标，强制模式也不例外。
  if (m_refreshed_locker != m_locker || m_refreshed_locker == Locker{}) {
    ldout(m_cct, 5) << "no longer lock owner" << dendl;
    finish(-EAGAIN);
    return;
  }

  // 确认仍是原持有者后才进入可能影响整个客户端的封禁步骤。
  send_blocklist();
}

// 按调用者策略决定是否先阻止原客户端继续访问集群。
template <typename I>
void BreakRequest<I>::send_blocklist() {
  // 禁用封禁时直接破锁，也无需等待封禁对应的映射更新。
  if (!m_blocklist_locker) {
    send_break_lock();
    return;
  }

  // 由当前连接的实例号构造本地客户端实体，用来识别自身。
  entity_name_t entity_name = entity_name_t::CLIENT(m_ioctx.get_instance_id());
  ldout(m_cct, 10) << "local entity=" << entity_name << ", "
                   << "locker entity=" << m_locker.entity << dendl;

  // 同一客户端实体即使使用不同 cookie 也不能封禁自己。
  if (m_locker.entity == entity_name) {
    lderr(m_cct) << "attempting to self-blocklist" << dendl;
    finish(-EINVAL);
    return;
  }

  entity_addr_t locker_addr;
  // 先验证目标地址能否解析，失败时不提交封禁或破锁。
  if (!locker_addr.parse(m_locker.address)) {
    lderr(m_cct) << "unable to parse locker address: " << m_locker.address
                 << dendl;
    finish(-EINVAL);
    return;
  }

  std::optional<std::chrono::seconds> expire;
  // 零值让可选期限保持为空，非零值按秒传递。
  if (m_blocklist_expire_seconds != 0) {
    expire = std::chrono::seconds(m_blocklist_expire_seconds);
  }
  // 使用原地址字符串异步添加封禁项，完成适配器将结果交给本请求。
  m_asio_engine.get_rados_api().blocklist_add(
    m_locker.address, expire,
    librbd::asio::util::get_callback_adapter(
      [this](int r) { handle_blocklist(r); }));
}

// 检查封禁命令结果，成功后还需等待本地映射跟进。
template <typename I>
void BreakRequest<I>::handle_blocklist(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 封禁失败时返回错误，本请求不再尝试删除锁记录。
  if (r < 0) {
    lderr(m_cct) << "failed to blocklist lock owner: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 先等待客户端更新映射，再允许发送删除锁记录的写操作。
  wait_for_osd_map();
}

// 异步等待本客户端取得最新 OSD 映射，完成结果交回当前请求。
template <typename I>
void BreakRequest<I>::wait_for_osd_map() {
  ldout(m_cct, 10) << dendl;

  m_asio_engine.get_rados_api().wait_for_latest_osd_map(
    librbd::asio::util::get_callback_adapter(
      [this](int r) { handle_wait_for_osd_map(r); }));
}

// 根据映射同步结果决定是否能继续破锁。
template <typename I>
void BreakRequest<I>::handle_wait_for_osd_map(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 等待失败就停止，之前成功添加的封禁项不会在这里撤销。
  if (r < 0) {
    lderr(m_cct) << "failed to wait for updated OSD map: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 本地映射等待成功后才提交需要先封禁的破锁操作。
  send_break_lock();
}

// 对指定客户端的锁记录执行删除，避免误删其他持有者的记录。
template <typename I>
void BreakRequest<I>::send_break_lock() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectWriteOperation op;
  // 对象类按锁名、原 cookie 和原实体定位，破锁操作本身不再比较地址与句柄。
  rados::cls::lock::break_lock(&op, RBD_LOCK_NAME, m_locker.cookie,
                               m_locker.entity);

  using klass = BreakRequest<I>;
  // 将实际删除结果送交回调，处理复查后目标自行释放的竞争。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_break_lock>(this);
  // 写操作发往此前核验过的同一个对象。
  int r = m_ioctx.aio_operate(m_oid, rados_completion, &op);
  // 提交成功仍需等待对象类应答才能判定破锁结果。
  ceph_assert(r == 0);
  // 交还本地完成句柄引用，不影响在途写操作。
  rados_completion->release();
}

// 将并发释放导致的记录缺失与正常删除统一处理。
template <typename I>
void BreakRequest<I>::handle_break_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 其他写入错误需要上报，若此前已封禁则本请求不做回滚。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to break lock: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 目标记录已删除或已不存在，竞争者仍须自行申请锁。
  finish(0);
}

// 直接完成调用者提供的上下文，后续动作由调用者决定。
template <typename I>
void BreakRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 取锁路径可在此回调中立即重试，直接破锁路径则通知自己的等待者。
  m_on_finish->complete(r);
  // 回调返回后释放本次核验保留的记录和观察者列表。
  delete this;
}

} // namespace managed_lock
} // namespace librbd

template class librbd::managed_lock::BreakRequest<librbd::ImageCtx>;
