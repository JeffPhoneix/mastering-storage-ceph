// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tri_mutex.h"

#include <seastar/util/later.hh>

SET_SUBSYS(osd);
//TODO: SET_SUBSYS(crimson_tri_mutex);

// 读视图把所属锁的异步结果直接交给调用者。
seastar::future<> read_lock::lock()
{
  return static_cast<tri_mutex*>(this)->lock_for_read();
}

// 通过原锁扣减读者数，使排队写者有机会接手。
void read_lock::unlock()
{
  static_cast<tri_mutex*>(this)->unlock_for_read();
}

// 写视图使用共享写模式，允许已有写者继续持有。
seastar::future<> write_lock::lock()
{
  return static_cast<tri_mutex*>(this)->lock_for_write();
}

// 归还一份写权限，由原锁判断本批是否结束。
void write_lock::unlock()
{
  static_cast<tri_mutex*>(this)->unlock_for_write();
}

// 独占视图等待所有共享份额归还。
seastar::future<> excl_lock::lock()
{
  return static_cast<tri_mutex*>(this)->lock_for_excl();
}

// 独占结束后由同一把锁处理积压的申请。
void excl_lock::unlock()
{
  static_cast<tri_mutex*>(this)->unlock_for_excl();
}

// 析构时检查调用方是否已完成持锁清理。
tri_mutex::~tri_mutex()
{
  LOG_PREFIX(tri_mutex::~tri_mutex());
  DEBUGDPP("", *this);
  // 只检查已授予的权限，这里不会代替持有者解锁。
  assert(!is_acquired());
}

// 为同一对象申请读权限，争用时把等待交给 future。
seastar::future<> tri_mutex::lock_for_read()
{
  LOG_PREFIX(tri_mutex::lock_for_read());
  DEBUGDPP("", *this);
  // 尝试成功时读者数已增加，调用者无需等一次唤醒。
  if (try_lock_for_read()) {
    DEBUGDPP("lock_for_read successfully", *this);
    return seastar::now();
  }
  DEBUGDPP("can't lock_for_read, adding to waiters", *this);
  // 把读申请放在已有申请之后，保留更早写者的次序。
  waiters.emplace_back(seastar::promise<>(), type_t::read);
  // 队尾的承诺由 wake 授锁或 abort 传回异常。
  return waiters.back().pr.get_future();
}

// 同步尝试只修改持有计数，调用者可在失败后另选等待路径。
bool tri_mutex::try_lock_for_read() noexcept
{
  LOG_PREFIX(tri_mutex::try_lock_for_read());
  DEBUGDPP("", *this);
  // 允许已有读者共存，但队列非空时禁止新读者越过队首。
  if (!writers && !exclusively_used && waiters.empty()) {
    // 先记下本次持有，后续写申请才能看到读冲突。
    ++readers;
    return true;
  }
  // 未取得读权限，调用者不能为这次尝试解锁。
  return false;
}

// 结束一次读访问，检查是否可以切换到下一批申请。
void tri_mutex::unlock_for_read()
{
  LOG_PREFIX(tri_mutex::unlock_for_read());
  DEBUGDPP("", *this);
  // 每次归还都必须对应一份已授予的读权限。
  assert(readers > 0);
  // 仍有读者时保持读模式，只有减到零的调用者负责交接。
  if (--readers == 0) {
    // 读期间不应出现写者或独占者，此时三种模式应全部空闲。
    assert(!readers && !writers && !exclusively_used);
    // 不再限制下一批的模式，由最早等待者选择。
    wake(type_t::none);
  }
}

// 首次加载成功后可直接从独占转为读，避免重新排队时被写者插入。
void tri_mutex::demote_to_read()
{
  LOG_PREFIX(tri_mutex::demote_to_read());
  DEBUGDPP("", *this);
  // 只有当前独占者可以降级。
  assert(exclusively_used);
  // 在同一分片上连续完成模式转换，中途不让出执行权。
  exclusively_used = false;
  // 独占期间不能积累任何共享份额。
  assert(!readers && !writers && !exclusively_used);
  // 先为降级者保留一份读权限，再通知其他读者。
  ++readers;
  // 只接纳从队首开始连续等待的读者，不能跳过写者。
  wake(type_t::read);
}

// 为可与同类操作重叠的写请求申请权限。
seastar::future<> tri_mutex::lock_for_write()
{
  LOG_PREFIX(tri_mutex::lock_for_write());
  DEBUGDPP("", *this);
  // 成功时已占一份写权限，即使还有其他写者也可立即继续。
  if (try_lock_for_write()) {
    DEBUGDPP("lock_for_write successfully", *this);
    return seastar::now();
  }
  DEBUGDPP("can't lock_for_write, adding to waiters", *this);
  // 冲突时保留写模式入队，后到的读写申请都要排在其后。
  waiters.emplace_back(seastar::promise<>(), type_t::write);
  // 等待本项获授写权限或被中断，无需循环重试。
  return waiters.back().pr.get_future();
}

// 检查能否立即加入写模式，不要求其他写者先退出。
bool tri_mutex::try_lock_for_write() noexcept
{
  LOG_PREFIX(tri_mutex::try_lock_for_write());
  DEBUGDPP("", *this);
  // 读者、独占者或更早排队的申请都会阻止本次直接进入。
  if (!readers && !exclusively_used && waiters.empty()) {
    // 每个写者独立计数，避免一个写者退出就放行读者。
    ++writers;
    return true;
  }
  // 失败时保留原有计数，是否排队由上层决定。
  return false;
}

// 归还当前写者的份额，保留其他在途写者的保护。
void tri_mutex::unlock_for_write()
{
  LOG_PREFIX(tri_mutex::unlock_for_write());
  DEBUGDPP("", *this);
  // 没有写份额时再减会使无符号计数回绕。
  assert(writers > 0);
  // 最后一个写者离开之前，读者仍不能观察对象状态。
  if (--writers == 0) {
    // 切换批次前确认没有不兼容的持有者。
    assert(!readers && !writers && !exclusively_used);
    // 交给队首重新确定下一批，不延续原写模式。
    wake(type_t::none);
  }
}

// 加载者完成初始化后可保留写权限，让同批写请求继续。
void tri_mutex::demote_to_write()
{
  LOG_PREFIX(tri_mutex::demote_to_write());
  DEBUGDPP("", *this);
  // 降级要求调用者此前独占整个对象上下文。
  assert(exclusively_used);
  // 撤销独占标记后直接登记写者，中间不唤醒其他模式。
  exclusively_used = false;
  // 原独占者必须是唯一持有者。
  assert(!readers && !writers && !exclusively_used);
  // 把降级者自己算入本批，防止其他写者先退出时过早交接。
  ++writers;
  // 队首若为读或独占申请，须等本批写者全部释放。
  wake(type_t::write);
}

// for exclusive users
// 申请完全独占的访问权，连同模式的申请也要逐个执行。
seastar::future<> tri_mutex::lock_for_excl()
{
  LOG_PREFIX(tri_mutex::lock_for_excl());
  DEBUGDPP("", *this);
  // 空闲时已置独占标记，可立即开始受保护的操作。
  if (try_lock_for_excl()) {
    DEBUGDPP("lock_for_excl, successfully", *this);
    return seastar::now();
  }
  DEBUGDPP("can't lock_for_excl, adding to waiters", *this);
  // 保留本次独占申请的位置，避免后来的共享申请插队。
  waiters.emplace_back(seastar::promise<>(), type_t::exclusive);
  // 由队列单独通知这一次独占申请的结果。
  return waiters.back().pr.get_future();
}

// 首次加载路径用此接口同步确认对象尚无人持有。
bool tri_mutex::try_lock_for_excl() noexcept
{
  LOG_PREFIX(tri_mutex::try_lock_for_excl());
  DEBUGDPP("", *this);
  // 只检查三类持有状态，正常交接会在最后一次释放时同步为队首记账。
  if (readers == 0u && writers == 0u && !exclusively_used) {
    // 在返回前占住独占模式，阻止其他申请进入加载中的上下文。
    exclusively_used = true;
    return true;
  } else {
    // 任一种权限尚未释放都不能直接转为独占。
    return false;
  }
}

// 完全释放独占权限，区别于保留读写份额的降级路径。
void tri_mutex::unlock_for_excl()
{
  LOG_PREFIX(tri_mutex::unlock_for_excl());
  DEBUGDPP("", *this);
  // 只有尚未降级的独占者能走此路径。
  assert(exclusively_used);
  // 先清除独占标记，使新批次能够接管。
  exclusively_used = false;
  // 独占结束时不允许有遗留的读写份额。
  assert(!readers && !writers && !exclusively_used);
  // 允许队首选择任意一种有效模式。
  wake(type_t::none);
}

// 判断对象是否仍被占用，等待项本身不算持有者。
bool tri_mutex::is_acquired() const
{
  LOG_PREFIX(tri_mutex::is_acquired());
  DEBUGDPP("", *this);
  // 任意一份读权限都足以阻止对象被视为空闲。
  if (readers != 0u) {
    return true;
  // 没有读者时仍可能存在一批并行写者。
  } else if (writers != 0u) {
    return true;
  // 独占者不计入读写数，须单独检查。
  } else if (exclusively_used) {
    return true;
  } else {
    // 三类持有状态均为空，不能据此推断元数据已经加载成功。
    return false;
  }
}

// 一次只授予队首连续且兼容的一批申请，后续批次留给下一次交接。
void tri_mutex::wake(type_t type_to_wake)
{
  LOG_PREFIX(tri_mutex::wake());
  DEBUGDPP("", *this);
  // 入口只允许完全释放或降为共享模式，独占只能由队首选出。
  assert(type_to_wake != type_t::exclusive);
  // 逐项从队首授锁，直到队列耗尽或下一项不能加入本批。
  while (!waiters.empty()) {
    auto& waiter = waiters.front();
    // 上一轮已授予唯一的独占权限，即使下一项也是独占也要停下。
    if (type_to_wake == type_t::exclusive) {
      break;
    } if (type_to_wake == type_t::none) {
      // 完全释放后的首项确定本批模式，降级时沿用调用者保留的模式。
      type_to_wake = waiter.type;
    } else if (type_to_wake != waiter.type) {
      // to be woken in the next batch
      // 保留不兼容的队首及其后所有申请，不跨过它寻找同类。
      break;
    }
    // 先替即将恢复的申请登记持有状态，防止回调执行前又授出冲突权限。
    switch (type_to_wake) {
    case type_t::read:
      // 每唤醒一个读者都要预留一次读解锁。
      ++readers;
      break;
    case type_t::write:
      // 同批写者各自负责归还一份写权限。
      ++writers;
      break;
    case type_t::exclusive:
      // 置位后本批不能再授予第二项。
      exclusively_used = true;
      break;
    default:
      // 选过队首后不应再出现未定模式。
      assert(0);
    }
    DEBUGDPP("waking up", *this);
    // 此处只通知已获锁，加载器恢复后仍须检查对象是否加载成功。
    waiter.pr.set_value();
    // 通知后移除已授锁项，下轮只考察新的队首。
    waiters.pop_front();
  }
  DEBUGDPP("no waiters", *this);
}
