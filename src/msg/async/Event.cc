// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 UnitedStack <haomai@unitedstack.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/compat.h"
#include "common/errno.h"
#include <cerrno>
#include <tuple>
#include "Event.h"

#ifdef HAVE_DPDK
#include "dpdk/EventDPDK.h"
#endif

#ifdef HAVE_EPOLL
#include "EventEpoll.h"
#else
#ifdef HAVE_KQUEUE
#include "EventKqueue.h"
#else
#ifdef HAVE_POLL
#include "EventPoll.h"
#else
#include "EventSelect.h"
#endif
#endif
#endif

#ifdef __linux__
#include <sys/eventfd.h>
#endif

#define dout_subsys ceph_subsys_ms

#undef dout_prefix
#define dout_prefix *_dout << "EventCallback "
// 通知描述符只负责唤醒循环，实际任务保存在中心的外部队列。
class C_handle_notify : public EventCallback {
  // 记录通知通道所属中心，读取通知时直接使用传入的描述符。
  EventCenter *center;
  // 非阻塞读取出现意外错误时使用所属上下文记录原因。
  CephContext *cct;

 public:
  // 中心注册读事件前将自身和上下文借给处理器。
  C_handle_notify(EventCenter *c, CephContext *cc): center(c), cct(cc) {}
  // Linux 一次读取累计计数，其他平台分批读到不再有数据，遇到暂时无数据正常结束。
  void do_request(uint64_t fd_or_id) override {
#ifdef __linux__
    eventfd_t value;
    std::ignore = read(fd_or_id, &value, sizeof(value));
#else
    char c[256];
    int r = 0;
    do {
      #ifdef _WIN32
      r = recv(fd_or_id, c, sizeof(c), 0);
      #else
      r = read(fd_or_id, c, sizeof(c));
      #endif
      if (r < 0) {
        if (ceph_sock_errno() != EAGAIN)
          ldout(cct, 1) << __func__ << " read notify pipe failed: " << cpp_strerror(ceph_sock_errno()) << dendl;
      }
    } while (r > 0);
#endif
  }
};

#undef dout_prefix
#define dout_prefix _event_prefix(_dout)

/**
 * Construct a Poller.
 *
 * \param center
 *      EventCenter object through which the poller will be invoked (defaults
 *      to the global #RAMCloud::center object).
 * \param pollerName
 *      Human readable name that can be printed out in debugging messages
 *      about the poller. The name of the superclass is probably sufficient
 *      for most cases.
 */
// 以追加前的数组长度作为新轮询器的槽号。
EventCenter::Poller::Poller(EventCenter* center, const std::string& name)
    : owner(center), poller_name(name), slot(owner->pollers.size())
{
  // 注册后中心会采用零超时等待，为主动轮询留出机会。
  owner->pollers.push_back(this);
}

/**
 * Destroy a Poller.
 */
// 在所属中心仍有效时用尾项填补当前位置，无需移动后续全部元素。
EventCenter::Poller::~Poller()
{
  // Erase this Poller from the vector by overwriting it with the
  // poller that used to be the last one in the vector.
  //
  // Note: this approach is reentrant (it is safe to delete a
  // poller from a poller callback, which means that the poll
  // method is in the middle of scanning the list of all pollers;
  // the worst that will happen is that the poller that got moved
  // may not be invoked in the current scan).
  // 回调内移除当前项时，替补者可能错过本轮已扫描的位置。
  owner->pollers[slot] = owner->pollers.back();
  // 修正替补者记录的槽号，使它稍后能按下标移除自己。
  owner->pollers[slot]->slot = slot;
  // 去掉原尾槽，即使被移除者本来就在末尾也只缩短一项。
  owner->pollers.pop_back();
  // 标记该对象已退出轮询数组。
  slot = -1;
}

std::ostream& EventCenter::_event_prefix(std::ostream *_dout)
{
  return *_dout << "Event(" << this << " nevent=" << nevent
                << " time_id=" << time_event_next_id << ").";
}

// 按网络栈类型准备每个工作线程独立使用的事件驱动。
int EventCenter::init(int nevent, unsigned center_id, const std::string &type)
{
  // can't init multi times
  // 文件表容量一旦设置便禁止再次初始化。
  ceph_assert(this->nevent == 0);

  // 类型参与共享中心表的命名，编号决定在表中的位置。
  this->type = type;
  this->center_id = center_id;

  // 显式请求用户态网络栈时只尝试对应驱动，其他类型按平台选择系统驱动。
  if (type == "dpdk") {
#ifdef HAVE_DPDK
    driver = new DPDKDriver(cct);
#endif
  } else {
#ifdef HAVE_EPOLL
  driver = new EpollDriver(cct);
#else
#ifdef HAVE_KQUEUE
  driver = new KqueueDriver(cct);
#else
#ifdef HAVE_POLL
  driver = new PollDriver(cct);
#else
  driver = new SelectDriver(cct);
#endif
#endif
#endif
  }

  // 未编入所请求的驱动时直接失败，避免继续使用空指针。
  if (!driver) {
    lderr(cct) << __func__ << " failed to create event driver " << dendl;
    return -1;
  }

  // 先让驱动准备等待所需资源，再建立按描述符索引的回调表。
  int r = driver->init(this, nevent);
  // 保留驱动返回的具体负错误码供网络栈检查。
  if (r < 0) {
    lderr(cct) << __func__ << " failed to init event driver." << dendl;
    return r;
  }

  // 初始槽数同时作为后续判断是否扩容的边界。
  file_events.resize(nevent);
  this->nevent = nevent;

  // 无需中断等待的驱动可以省去整个通知通道。
  if (!driver->need_wakeup())
    return 0;

// Linux 共用非阻塞计数器，其他平台分别配置非阻塞读写端，创建或设置失败即返回错误。
#ifdef __linux__
  int efd = eventfd(0, EFD_NONBLOCK|EFD_CLOEXEC);
  if (efd < 0) {
    const int e = errno;
    lderr(cct) << __func__ << " can't create eventfd: " << cpp_strerror(e) << dendl;
    return -e;
  }

  notify_receive_fd = notify_send_fd = efd;
#else
  int fds[2];

  #ifdef _WIN32
  if (win_socketpair(fds) < 0) {
  #else
  if (pipe_cloexec(fds, 0) < 0) {
  #endif
    int e = ceph_sock_errno();
    lderr(cct) << __func__ << " can't create notify pipe: " << cpp_strerror(e) << dendl;
    return -e;
  }

  notify_receive_fd = fds[0];
  notify_send_fd = fds[1];

  r = net.set_nonblock(notify_receive_fd);
  if (r < 0) {
    return r;
  }
  r = net.set_nonblock(notify_send_fd);
  if (r < 0) {
    return r;
  }
#endif

  return r;
}

// 停止循环后收尾外部任务，未到期的定时器不再触发。
EventCenter::~EventCenter()
{
  {
    // 析构时持队列锁直接执行剩余回调，回调不能再向同一队列重入提交。
    std::lock_guard<std::mutex> l(external_lock);
    // 按入队次序逐个取出尚未被循环换走的任务。
    for (auto e : external_events) {
      // 跳过空指针，外部任务使用零作为回调参数。
      if (e)
        e->do_request(0);
    }
    // 清除指针记录，回调对象的释放仍由各自的提交方式决定。
    external_events.clear();
  }
  // 丢弃截止时间记录，其余成员索引随中心销毁。
  time_events.clear();
  //assert(time_events.empty());

  // 仅关闭已创建的通知端，共用同一描述符的平台只关闭一次。
  if (notify_receive_fd >= 0)
    compat_closesocket(notify_receive_fd);
#ifndef __linux__
  /* on Linux, notify_receive_fd and notify_send_fd are the same
     eventfd, therefore we close only one of them */
  if (notify_send_fd >= 0)
    compat_closesocket(notify_send_fd);
#endif

  // 驱动拥有等待资源，通知回调则由中心单独释放。
  delete driver;
  // 未安装通知回调的中心无需清理处理器。
  if (notify_handler)
    delete notify_handler;
}


// 工作线程进入循环前登记身份，首次绑定时发布中心并监听通知端。
void EventCenter::set_owner()
{
  // 重新绑定也要刷新线程标识，供同步提交判断是否可直接调用。
  owner = pthread_self();
  ldout(cct, 2) << __func__ << " center_id=" << center_id << " owner=" << owner << dendl;
  // 已有共享表时沿用先前登记和通知处理器。
  if (!global_centers) {
    // 按网络栈类型取得同一上下文内共享的中心数组。
    global_centers = &cct->lookup_or_create_singleton_object<
      EventCenter::AssociatedCenters>(
	"AsyncMessenger::EventCenter::global_center::" + type, true);
    ceph_assert(global_centers);
    // 其他线程可通过工作线程编号找到本中心。
    global_centers->centers[center_id] = this;
    // 只有可能睡眠的驱动才要将通知端纳入等待集合。
    if (driver->need_wakeup()) {
      // 通知处理器随中心存活，可重复消费唤醒信号。
      notify_handler = new C_handle_notify(this, cct);
      // 注册读端使外部提交能打断文件等待。
      int r = create_file_event(notify_receive_fd, EVENT_READABLE, notify_handler);
      // 唤醒注册失败时无法依赖跨线程投递，启动直接中止。
      ceph_assert(r == 0);
    }
  }
}

// 在所属线程扩展注册表并为指定方向安装回调。
int EventCenter::create_file_event(int fd, int mask, EventCallbackRef ctxt)
{
  // 文件表没有跨线程写锁，其他线程须先把操作投递到这里。
  ceph_assert(in_thread());
  // 描述符直接作数组下标，不能使用负值。
  ceph_assert(fd >= 0);
  int r = 0;
  // 即使已登记的连接很少，稀疏的大描述符也可能超出容量。
  if (fd >= nevent) {
    // 从当前正容量开始按四倍增长。
    int new_size = nevent << 2;
    // 新容量必须严格大于下标才能容纳该槽。
    while (fd >= new_size)
      new_size <<= 2;
    ldout(cct, 20) << __func__ << " event count exceed " << nevent << ", expand to " << new_size << dendl;
    // 先询问驱动能否覆盖新的描述符范围。
    r = driver->resize_events(new_size);
    // 扩容失败统一返回范围错误，中心仍保留原表规模。
    if (r < 0) {
      lderr(cct) << __func__ << " event count is exceed." << dendl;
      return -ERANGE;
    }
    // 调整数组可能移动已有槽，因此在扩容之后再取槽地址。
    file_events.resize(new_size);
    nevent = new_size;
  }

  // 读取此描述符已有的两个方向及处理器。
  EventCenter::FileEvent *event = _get_file_event(fd);
  ldout(cct, 20) << __func__ << " create event started fd=" << fd << " mask=" << mask
                 << " original mask is " << event->mask << dendl;
  // 完整掩码相等时直接成功，即使传入另一回调也不会替换。
  if (event->mask == mask)
    return 0;

  // 将旧订阅和本次请求分别交给驱动，以便区分新增与修改。
  r = driver->add_event(fd, event->mask, mask);
  // 驱动登记失败被视为内部错误，不能继续发布本地回调。
  if (r < 0) {
    // Actually we don't allow any failed error code, caller doesn't prepare to
    // handle error status. So now we need to assert failure here. In practice,
    // add_event shouldn't report error, otherwise it must be a innermost bug!
    lderr(cct) << __func__ << " add event failed, ret=" << r << " fd=" << fd
               << " mask=" << mask << " original mask is " << event->mask << dendl;
    ceph_abort_msg("BUG!");
    return r;
  }

  // 驱动成功后合并订阅，未请求的方向保留原处理器。
  event->mask |= mask;
  // 新增读监听时绑定本次提供的回调。
  if (mask & EVENT_READABLE) {
    event->read_cb = ctxt;
  }
  // 同时请求两个方向时写槽也指向同一对象。
  if (mask & EVENT_WRITABLE) {
    event->write_cb = ctxt;
  }
  ldout(cct, 20) << __func__ << " create event end fd=" << fd << " mask=" << mask
                 << " current mask is " << event->mask << dendl;
  return 0;
}

// 从驱动和本地槽撤销订阅，描述符的关闭由调用方负责。
void EventCenter::delete_file_event(int fd, int mask)
{
  // 与注册一样，撤销必须在所属线程使用合法下标。
  ceph_assert(in_thread() && fd >= 0);
  // 越界描述符在当前表中没有可移除的事件。
  if (fd >= nevent) {
    ldout(cct, 1) << __func__ << " delete event fd=" << fd << " is equal or greater than nevent=" << nevent
                  << "mask=" << mask << dendl;
    return ;
  }
  // 以本地槽的当前掩码为准决定驱动需要保留哪些方向。
  EventCenter::FileEvent *event = _get_file_event(fd);
  ldout(cct, 30) << __func__ << " delete event started fd=" << fd << " mask=" << mask
                 << " original mask is " << event->mask << dendl;
  // 空槽允许重复撤销，无需再次调用驱动。
  if (!event->mask)
    return ;

  // 先变更系统监听集合，再让本地回调失效。
  int r = driver->del_event(fd, event->mask, mask);
  // 允许内核条目已消失，其他负值触发内部错误中止。
  if (r < 0 && r != -ENOENT) {
    // if the socket fd is closed by the underlying nic driver, the
    // corresponding epoll item would be removed from the interest list, that'd
    // lead to ENOENT when removing the fd from the list.
    // see create_file_event
    ceph_abort_msg("BUG!");
  }

  // 撤销读方向后解除对读回调的引用。
  if (mask & EVENT_READABLE && event->read_cb) {
    event->read_cb = nullptr;
  }
  // 单独撤销写方向不会影响仍在使用的读回调。
  if (mask & EVENT_WRITABLE && event->write_cb) {
    event->write_cb = nullptr;
  }

  // 清除指定订阅位，本轮尚未分派的就绪记录也会受此限制。
  event->mask = event->mask & (~mask);
  ldout(cct, 30) << __func__ << " delete event end fd=" << fd << " mask=" << mask
                 << " current mask is " << event->mask << dendl;
}

// 将相对微秒延迟换算成绝对截止时间并返回取消编号。
uint64_t EventCenter::create_time_event(uint64_t microseconds, EventCallbackRef ctxt)
{
  // 两张定时器索引由所属线程一起维护。
  ceph_assert(in_thread());
  // 每次登记分配新编号，零不作为正常起始编号。
  uint64_t id = time_event_next_id++;

  ldout(cct, 30) << __func__ << " id=" << id << " trigger after " << microseconds << "us"<< dendl;
  EventCenter::TimeEvent event;
  // 使用与等待预算相同的单调时钟计算到期点。
  clock_type::time_point expire = clock_type::now() + std::chrono::microseconds(microseconds);
  // 将编号和借用的回调一起放入时间表节点。
  event.id = id;
  event.time_cb = ctxt;
  std::multimap<clock_type::time_point, TimeEvent>::value_type s_val(expire, event);
  // 相同到期点可保留多项，插入结果精确指向本次任务。
  auto it = time_events.insert(std::move(s_val));
  // 保存反向索引，取消时直接定位对应节点。
  event_map[id] = it;

  return id;
}

// 按编号撤销尚未触发的一次性任务。
void EventCenter::delete_time_event(uint64_t id)
{
  // 取消与到期分派在同一线程串行进行。
  ceph_assert(in_thread());
  ldout(cct, 30) << __func__ << " id=" << id << dendl;
  // 零号和尚未分配的编号无需查表。
  if (id >= time_event_next_id || id == 0)
    return ;

  // 已分配过的编号还可能已经到期或被取消。
  auto it = event_map.find(id);
  // 查无记录时无需再次执行或释放回调。
  if (it == event_map.end()) {
    ldout(cct, 10) << __func__ << " id=" << id << " not found" << dendl;
    return ;
  }

  // 先用保存的迭代器删除时间节点，再移除编号映射。
  time_events.erase(it->second);
  event_map.erase(it);
}

// 写入一个通知，让可能睡眠的中心重新检查工作队列。
void EventCenter::wakeup()
{
  // No need to wake up since we never sleep
  // 主动轮询或驱动自行保持运行时无需写通知。
  if (!pollers.empty() || !driver->need_wakeup())
    return ;

  ldout(cct, 20) << __func__ << dendl;
// 计数器写入整数一，流式通知端写入一个字节，均不携带任务内容。
#ifdef __linux__
  static constexpr eventfd_t buf = 1;
#else
  static constexpr char buf = 'c';
#endif
  // wake up "event_wait"
  #ifdef _WIN32
  int n = send(notify_send_fd, &buf, sizeof(buf), 0);
  #else
  int n = write(notify_send_fd, &buf, sizeof(buf));
  #endif
  // 写入失败时区分通知端已满与通道异常。
  if (n < 0) {
    // 暂时写不进时已有通知待消费，其他错误则中止。
    if (ceph_sock_errno() != EAGAIN) {
      ldout(cct, 1) << __func__ << " write notify pipe failed: "
                    << cpp_strerror(ceph_sock_errno()) << dendl;
      ceph_abort();
    }
  }
}

// 以本次采样时间为界分派到期任务。
int EventCenter::process_time_events()
{
  int processed = 0;
  // 整轮使用同一时间快照，执行回调期间流逝的时间留待后续检查。
  clock_type::time_point now = clock_type::now();
  using ceph::operator <<;
  ldout(cct, 30) << __func__ << " cur time is " << now << dendl;

  // 每次重新取表首，允许上一回调取消或新增定时器。
  while (!time_events.empty()) {
    auto it = time_events.begin();
    // 只有截止时间已经到达的任务才可触发。
    if (now >= it->first) {
      TimeEvent &e = it->second;
      // 删除表节点前先复制回调和编号。
      EventCallbackRef cb = e.time_cb;
      uint64_t id = e.id;
      // 调用前摘除两张表中的记录，回调再次取消自身也找不到旧项。
      time_events.erase(it);
      event_map.erase(id);
      ldout(cct, 30) << __func__ << " process time event: id=" << id << dendl;
      // 每个任务只计一次，周期性工作需由回调重新登记。
      processed++;
      // 传回注册编号，便于复用的处理器区分不同任务。
      cb->do_request(id);
    } else {
      // 表首仍在未来，后续任务也都未到期。
      break;
    }
  }

  return processed;
}

// 执行一轮等待和分派，依次检查文件、定时器、外部任务和主动轮询器。
int EventCenter::process_events(unsigned timeout_microseconds,  ceph::timespan *working_dur)
{
  struct timeval tv;
  int numevents;
  // 先判断本轮预算内是否可能到期，实际触发还需等待后复查时钟。
  bool trigger_time = false;
  auto now = clock_type::now();
  // 将调用者给出的微秒预算换成可与定时器比较的时间点。
  clock_type::time_point end_time = now + std::chrono::microseconds(timeout_microseconds);

  // 有序表只需检查最早一项。
  auto it = time_events.begin();
  // 仅当最早期限落入本轮预算内才计划扫描定时器。
  if (it != time_events.end() && end_time >= it->first) {
    trigger_time = true;
    // 以最早截止点重新计算驱动等待时间。
    end_time = it->first;

    // 未来到期的任务按剩余时长等待。
    if (end_time > now) {
      timeout_microseconds = std::chrono::duration_cast<std::chrono::microseconds>(end_time - now).count();
      // 配置的最小等待微秒数可能把很短的等待向上延长。
      timeout_microseconds = std::max<unsigned>(timeout_microseconds,
                                                cct->_conf->ms_time_events_min_wait_interval);
    } else {
      // 已到期时跳过最小等待限制，立即检查文件事件。
      timeout_microseconds = 0;
    }
  }

  // 主动轮询器或已排队的外部工作都会阻止本轮睡眠。
  bool blocking = pollers.empty() && !external_num_events.load();
  // 零超时仍会查询驱动，以免已有任务挤掉文件事件。
  if (!blocking)
    timeout_microseconds = 0;
  // 将微秒拆成整秒和不足一秒的微秒余数。
  tv.tv_sec = timeout_microseconds / 1000000;
  tv.tv_usec = timeout_microseconds % 1000000;

  ldout(cct, 30) << __func__ << " wait second " << tv.tv_sec << " usec " << tv.tv_usec << dendl;
  // The Poll and Select drivers push_back() into this, so it must start
  // empty.  clear() keeps the capacity from the previous pass.
  // 清掉上轮结果，允许驱动直接追加本轮记录。
  fired_events.clear();
  // 返回值作为初始计数，负值会跳过文件循环，后续工作仍可累加。
  numevents = driver->event_wait(fired_events, &tv);
  // 工作耗时从驱动返回后开始，排除等待时间。
  auto working_start = ceph::mono_clock::now();
  // 按就绪记录逐项分派，一条记录可以触发两个不同回调。
  for (int event_id = 0; event_id < numevents; event_id++) {
    // 只在同一条记录内记住读方向是否已执行。
    int rfired = 0;
    FileEvent *event;
    EventCallbackRef cb;
    // 按描述符查当前注册槽，驱动快照中没有回调指针。
    event = _get_file_event(fired_events[event_id].fd);

    /* note the event->mask & mask & ... code: maybe an already processed
    * event removed an element that fired and we still didn't
    * processed, so we check if the event is still valid. */
    // 读方向须同时出现在当前订阅和就绪快照中。
    if (event->mask & fired_events[event_id].mask & EVENT_READABLE) {
      // 记录读处理器已执行，供写方向判断是否重复。
      rfired = 1;
      cb = event->read_cb;
      // 读回调可同步推进连接状态，并改变该描述符的订阅。
      cb->do_request(fired_events[event_id].fd);
    }

    // 读回调返回后再检查写订阅，避免调用已撤销的处理器。
    if (event->mask & fired_events[event_id].mask & EVENT_WRITABLE) {
      // 读写共用处理器且本条已触发读时，省去第二次调用。
      if (!rfired || event->read_cb != event->write_cb) {
        cb = event->write_cb;
        // 写就绪交给当前写处理器判断能否继续发送或建连。
        cb->do_request(fired_events[event_id].fd);
      }
    }

    ldout(cct, 30) << __func__ << " event_wq process is " << fired_events[event_id].fd
                   << " mask is " << fired_events[event_id].mask << dendl;
  }

  // 文件提前唤醒时，定时器扫描仍会按实际时间过滤未到期项。
  if (trigger_time)
    numevents += process_time_events();

  // 原子计数仅用于快速判断，访问队列本身仍须加锁。
  if (external_num_events.load()) {
    // 与生产者互斥地取走整批指针并重置待取数量。
    external_lock.lock();
    // The two vectors trade buffers: external_events_process was cleared
    // at the end of the last pass, so external_events is left empty but
    // with that buffer's capacity, and neither has to reallocate.
    // 换出后新任务进入另一缓冲区，不会改变正在遍历的批次。
    external_events_process.swap(external_events);
    // 在解锁前清零，使下一个生产者能识别从空到非空的转换。
    external_num_events.store(0);
    // 回调在锁外执行，允许其向同一中心再次提交。
    external_lock.unlock();
    // 本轮只统计已换出的任务。
    numevents += external_events_process.size();
    // 按原入队次序执行，批次内追加的任务留待后续循环。
    for (auto e : external_events_process) {
      ldout(cct, 30) << __func__ << " do " << e << dendl;
      // 外部回调没有关联文件描述符或定时器编号。
      e->do_request(0);
    }
    // Drop the entries but keep the capacity for the next swap().
    // 清除本批指针并保留容量供下次交换。
    external_events_process.clear();
  }

  // 仅在非阻塞轮次且前面没有工作时才调用主动轮询器。
  if (!numevents && !blocking) {
    // 每轮重新检查数组大小，回调期间可能发生尾项补位。
    for (uint32_t i = 0; i < pollers.size(); i++)
      // 把各轮询器报告的工作量加入本轮计数。
      numevents += pollers[i]->poll();
  }

  // 调用者需要时才输出等待结束以来的处理耗时。
  if (working_dur)
    *working_dur = ceph::mono_clock::now() - working_start;
  // 返回累计工作量，同一文件记录触发两次回调仍只计一项。
  return numevents;
}

// 把回调交给目标中心，仅在必要时通知等待线程。
void EventCenter::dispatch_event_external(EventCallbackRef e)
{
  uint64_t num = 0;
  {
    // 将检查队尾、追加和更新计数置于同一临界区，避免与换批交错。
    std::lock_guard lock{external_lock};
    // 只合并相邻且指针相同的待取项，隔着其他任务仍可重复入队。
    if (external_num_events > 0 && *external_events.rbegin() == e) {
      return;
    }
    // 先保存回调再发布计数，消费者看到非零后可加锁取走。
    external_events.push_back(e);
    // 保存追加后的数量，解锁后无需再次访问队列。
    num = ++external_num_events;
  }
  // 只有其他线程向空队列加入首项时才需要打断等待。
  if (num == 1 && !in_thread())
    // 在队列锁外写通知，接收端醒来即可竞争取走任务。
    wakeup();

  ldout(cct, 30) << __func__ << " " << e << " pending " << num << dendl;
}
