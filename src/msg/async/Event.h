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

#ifndef CEPH_MSG_EVENT_H
#define CEPH_MSG_EVENT_H

#ifdef __APPLE__
#include <AvailabilityMacros.h>
#endif

// We use epoll, kqueue, evport, select in descending order by performance.
#if defined(__linux__)
#define HAVE_EPOLL 1
#endif

#if (defined(__APPLE__) && defined(MAC_OS_X_VERSION_10_6)) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined (__NetBSD__)
#define HAVE_KQUEUE 1
#endif

#ifdef _WIN32
#define HAVE_POLL 1
#endif

#ifdef __sun
#include <sys/feature_tests.h>
#ifdef _DTRACE_VERSION
#define HAVE_EVPORT 1
#endif
#endif

#include <atomic>
#include <mutex>
#include <condition_variable>
#include <vector>

#include "common/ceph_time.h"
#include "common/dout.h"
#include "net_handler.h"

// 零表示没有订阅，读写位可组合，也用于筛选驱动返回的就绪方向。
#define EVENT_NONE 0
#define EVENT_READABLE 1
#define EVENT_WRITABLE 2

class EventCenter;

// 文件、定时器和外部任务共用一个回调入口。
class EventCallback {

 public:
  // 文件事件传描述符，定时器传注册编号，外部队列固定传零。
  virtual void do_request(uint64_t fd_or_id) = 0;
  // 允许持有基类指针的一方销毁具体回调。
  virtual ~EventCallback() {}       // we want a virtual destructor!!!
};

// 注册表只保存裸指针，调用方须安排回调存活到撤销或执行结束。
typedef EventCallback* EventCallbackRef;

// 驱动只交回就绪快照，实际回调由事件中心在分派时查找。
struct FiredFileEvent {
  // 用描述符直接索引中心的注册表。
  int fd;
  // 同一条记录可以同时报告读写就绪。
  int mask;
};

/*
 * EventDriver is a wrap of event mechanisms depends on different OS.
 * For example, Linux will use epoll(2), BSD will use kqueue(2) and select will
 * be used for worst condition.
 */
// 各平台驱动负责维护监听集合并把系统通知转换为统一掩码。
class EventDriver {
 public:
  // 中心通过基类指针释放驱动持有的系统资源。
  virtual ~EventDriver() {}       // we want a virtual destructor!!!
  // 接收所属中心和初始容量，失败时返回负值。
  virtual int init(EventCenter *center, int nevent) = 0;
  // 在现有订阅上加入指定方向，原有方向仍需监听。
  virtual int add_event(int fd, int cur_mask, int mask) = 0;
  // 撤销指定方向，保留其他方向的订阅。
  virtual int del_event(int fd, int cur_mask, int del_mask) = 0;
  // 将本轮可分派记录写入结果数组，返回记录数或驱动上报的错误。
  virtual int event_wait(std::vector<FiredFileEvent> &fired_events, struct timeval *tp) = 0;
  // 中心扩大描述符范围前先让驱动调整自身所需的表。
  virtual int resize_events(int newsize) = 0;
  // 默认需要通知通道打断等待，持续轮询的驱动可覆盖此约定。
  virtual bool need_wakeup() { return true; }
};

/*
 * EventCenter maintain a set of file descriptor and handle registered events.
 */
// 每个工作线程在自己的中心串行分派文件事件、定时器和跨线程任务。
class EventCenter {
 public:
  // should be enough;
  // 工作线程编号直接用作共享中心表下标。
  static const int MAX_EVENTCENTER = 24;

 private:
  // 定时器按粗粒度单调时钟排序，避免墙上时间跳变影响相对期限。
  using clock_type = ceph::coarse_mono_clock;

  // 同一上下文按网络栈类型分别保存中心表。
  struct AssociatedCenters {
    // 空槽表示对应工作线程尚未在此表登记中心。
    EventCenter *centers[MAX_EVENTCENTER]{};
  };

  // 每个描述符占一槽，两个方向可绑定同一个处理器。
  struct FileEvent {
    // 以当前订阅位过滤等待返回后已经撤销的方向。
    int mask;
    // 监听套接字和连接分别在读就绪时接收连接或推进读取。
    EventCallbackRef read_cb;
    // 建连时可借用读处理器，发送积压时由写处理器续发。
    EventCallbackRef write_cb;
    // 新槽尚未向驱动登记任何方向。
    FileEvent(): mask(0), read_cb(NULL), write_cb(NULL) {}
  };

  // 到期时间由有序表的键保存，值携带取消编号和回调。
  struct TimeEvent {
    // 同一时刻到期的任务仍能按各自编号取消。
    uint64_t id;
    // 到期摘除索引后才调用此指针。
    EventCallbackRef time_cb;

    // 零号留给未登记的定时器。
    TimeEvent(): id(0), time_cb(NULL) {}
  };

 public:
  /**
     * A Poller object is invoked once each time through the dispatcher's
     * inner polling loop.
     */
  // 主动轮询对象在构造时登记，析构时从所属中心摘除。
  class Poller {
   public:
    // 名称用于辨认轮询器，中心必须在对象存续期间有效。
    explicit Poller(EventCenter* center, const std::string& pollerName);
    // 允许在轮询回调内移除对象，换入的尾项可能留到下一轮。
    virtual ~Poller();

    /**
     * This method is defined by a subclass and invoked once by the
     * center during each pass through its inner polling loop.
     *
     * \return
     *      1 means that this poller did useful work during this call.
     *      0 means that the poller found no work to do.
     */
    // 本轮没有其他事件且未阻塞时才轮询，返回值累加到工作量。
    virtual int poll() = 0;

   private:
    /// The EventCenter object that owns this Poller.  NULL means the
    /// EventCenter has been deleted.
    // 析构时通过所属中心更新轮询数组。
    EventCenter* owner;

    /// Human-readable string name given to the poller to make it
    /// easy to identify for debugging. For most pollers just passing
    /// in the subclass name probably makes sense.
    // 保存注册方提供的可读名称。
    std::string poller_name;

    /// Index of this Poller in EventCenter::pollers.  Allows deletion
    /// without having to scan all the entries in pollers. -1 means
    /// this poller isn't currently in EventCenter::pollers (happens
    /// after EventCenter::reset).
    // 尾项补位时需同步修正此下标。
    int slot;
  };

 private:
  // 提供驱动配置和同类中心共享的上下文。
  CephContext *cct;
  // 网络栈名称同时决定驱动选择和中心表的查找键。
  std::string type;
  // 文件事件表的槽数，合法描述符必须小于它。
  int nevent;
  // Used only to external event
  // 由工作线程登记，用于判断能否直接执行同步提交。
  pthread_t owner = 0;
  // 串行化生产者追加、队尾去重和消费者换出整批任务。
  std::mutex external_lock;
  // 待取队列的原子计数，允许等待前先判断是否还有任务。
  std::atomic_ulong external_num_events;
  // 各提交者在锁内追加，队列本身不接管回调对象的销毁。
  std::vector<EventCallbackRef> external_events;
  // Scratch buffers reused across process_events() calls to avoid
  // allocating.  This relies on std::vector::clear() keeping the
  // capacity; a std::deque would free its blocks as it drains.
  // 仅供消费端执行已换出的批次，期间新提交进入另一数组。
  std::vector<EventCallbackRef> external_events_process;
  // 保存本轮驱动返回的描述符和就绪位。
  std::vector<FiredFileEvent> fired_events;
  // 只由所属线程按描述符更新回调与订阅位。
  std::vector<FileEvent> file_events;
  // 中心拥有平台驱动，析构时经虚析构函数释放。
  EventDriver *driver;
  // 允许多个定时器共享一个截止时间，表首决定下一次等待期限。
  std::multimap<clock_type::time_point, TimeEvent> time_events;
  // Keeps track of all of the pollers currently defined.  We don't
  // use an intrusive list here because it isn't reentrant: we need
  // to add/remove elements while the center is traversing the list.
  // 按槽保存主动轮询对象，非空时事件循环不睡眠。
  std::vector<Poller*> pollers;
  // 从取消编号反查有序表节点，避免按时间逐项搜索。
  std::map<uint64_t, std::multimap<clock_type::time_point, TimeEvent>::iterator> event_map;
  // 从一开始分配，取消时不回收编号。
  uint64_t time_event_next_id;
  // 注册读事件的通知端，负值表示尚未创建。
  int notify_receive_fd;
  // 跨线程唤醒写入端，Linux 下与读端共用描述符。
  int notify_send_fd;
  // 为分离的通知端设置非阻塞模式。
  ceph::NetHandler net;
  // 中心自行创建并释放耗尽通知的回调。
  EventCallbackRef notify_handler;
  // 同类网络栈内的工作线程编号。
  unsigned center_id;
  // 首次绑定线程时取得共享表，跨中心提交依赖它。
  AssociatedCenters *global_centers = nullptr;

  // 按截止时间依次执行已到期任务，返回实际触发数。
  int process_time_events();
  // 调用方先检查非负范围，返回的槽地址依赖当前数组存储。
  FileEvent *_get_file_event(int fd) {
    ceph_assert(fd < nevent);
    return &file_events[fd];
  }

 public:
  // 先建立未初始化状态，驱动和通知端留到选定网络栈后创建。
  explicit EventCenter(CephContext *c):
    cct(c), nevent(0),
    external_num_events(0),
    driver(NULL), time_event_next_id(1),
    notify_receive_fd(-1), notify_send_fd(-1), net(c),
    notify_handler(NULL), center_id(0) { }
  // 清退待执行外部任务并释放通知通道和驱动。
  ~EventCenter();
  std::ostream& _event_prefix(std::ostream *_dout);

  // 在工作线程启动前准备驱动、文件表和所需的唤醒通道。
  int init(int nevent, unsigned center_id, const std::string &type);
  // 在实际运行循环的线程登记身份并安装通知回调。
  void set_owner();
  // 返回最近一次绑定的线程标识。
  pthread_t get_owner() const { return owner; }
  // 返回可供同类中心提交任务的目标编号。
  unsigned get_id() const { return center_id; }

  // 借出当前驱动，生命周期由中心管理。
  EventDriver *get_driver() { return driver; }

  // Used by internal thread
  // 在所属线程登记读写方向，相同完整掩码不会替换回调。
  int create_file_event(int fd, int mask, EventCallbackRef ctxt);
  // 以微秒指定相对延迟，返回一次性定时器的取消编号。
  uint64_t create_time_event(uint64_t microseconds, EventCallbackRef ctxt);
  // 仅撤销给定方向，不关闭描述符。
  void delete_file_event(int fd, int mask);
  // 已触发或已取消的编号再次删除无副作用。
  void delete_time_event(uint64_t id);
  // 以微秒给出等待预算，可选输出从等待返回后开始计量的耗时。
  int process_events(unsigned timeout_microseconds, ceph::timespan *working_dur = nullptr);
  // 通过通知端打断可能阻塞的驱动等待。
  void wakeup();

  // Used by external thread
  // 将回调排入中心队列，连续相同指针只保留一项。
  void dispatch_event_external(EventCallbackRef e);
  // 同线程同步提交可直接调用，避免等待自身消费队列。
  inline bool in_thread() const {
    return pthread_equal(pthread_self(), owner);
  }

 private:
  // 将可调用对象适配成可等待或执行后自销毁的外部事件。
  template <typename func>
  class C_submit_event : public EventCallback {
    // 保护完成标记，并隔开回调末尾与等待方销毁栈对象的时点。
    std::mutex lock;
    // 让同步提交者休眠到目标线程执行完函数。
    std::condition_variable cond;
    // 即使通知早于等待，也能通过此标记观察完成。
    bool done = false;
    // 保存移入的工作函数，其捕获对象须满足执行时的生命周期。
    func f;
    // 为真时由回调释放堆对象，否则由等待者管理栈对象。
    bool nonwait;
   public:
    // 提交时固定函数及释放责任。
    C_submit_event(func &&_f, bool nowait)
      : f(std::move(_f)), nonwait(nowait) {}
    // 在目标中心执行函数，随后向等待方发布完成状态。
    void do_request(uint64_t id) override {
      // 执行业务函数期间无需持有完成通知锁。
      f();
      // 等待者重新得锁前，通知和标记更新都会完成。
      lock.lock();
      cond.notify_all();
      done = true;
      // 解锁后同步提交者可能立即销毁对象，先取出释放决定。
      bool del = nonwait;
      lock.unlock();
      // 仅异步提交使用堆分配且没有等待者。
      if (del)
        delete this;
    }
    // 同步调用者在栈对象离开作用域前等到函数完成。
    void wait() {
      ceph_assert(!nonwait);
      // 与执行端用同一把锁检查完成状态。
      std::unique_lock<std::mutex> l(lock);
      // 等待时释放锁，唤醒后重新加锁并排除虚假唤醒。
      while (!done)
        cond.wait(l);
    }
  };

 public:
  // 默认等待目标函数返回，强制异步时即使同线程也排队。
  template <typename func>
  void submit_to(int i, func &&f, bool always_async = false) {
    // 目标编号必须落在已取得的中心表内。
    ceph_assert(i < MAX_EVENTCENTER && global_centers);
    EventCenter *c = global_centers->centers[i];
    // 目标工作线程须已完成登记。
    ceph_assert(c);
    if (always_async) {
      // 异步任务可活过提交栈帧，由执行端负责删除。
      C_submit_event<func> *event = new C_submit_event<func>(std::move(f), true);
      // 排入目标中心后即可返回，函数可能尚未开始执行。
      c->dispatch_event_external(event);
    // 同一线程直接调用，避免阻塞事件循环等待自己。
    } else if (c->in_thread()) {
      f();
      return;
    } else {
      // 跨线程同步调用把回调放在提交者栈上。
      C_submit_event<func> event(std::move(f), false);
      // 目标中心只借用此地址，等待结束后才允许离开作用域。
      c->dispatch_event_external(&event);
      // 等到函数执行完成，函数另行发起的异步操作可能仍在途。
      event.wait();
    }
  };
};

#endif
