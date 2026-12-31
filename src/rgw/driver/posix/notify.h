// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <iostream>
#include <string>
#include <memory>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <chrono>
#include <optional>
#include <filesystem>
#include <limits>
#include <cstdlib>
#include "unordered_dense.h"
#include <unistd.h>
#include <poll.h>
#ifdef __linux__
#include <sys/inotify.h>
#include <sys/eventfd.h>
#endif
#include <fmt/format.h>

namespace file::listing {

  namespace sf = std::filesystem;

  // 桶缓存实现此接口，由监听线程同步交付目录变化。
  class Notifiable
  {
  public:
    // 事件只表达目录名字变化或整桶失效，不追踪文件内容写入。
    enum class EventType : uint8_t
    {
      // 创建或移入使接收者按名字补查目录项。
      ADD = 0,
      // 删除或移出使接收者按通知名移除缓存键。
      REMOVE,
      // 增量不可信时请求放弃整个桶的列表。
      INVALIDATE
    };

    // 事件借用本次读取缓冲区内的名字，不能随回调结果长期保存。
    struct Event
    {
      // 接收者据此决定是否需要解引用名字。
      EventType type;
      // 增删携带目录内的相对名字，整桶失效使用空值。
      std::optional<std::string_view> name;

      // 将事件种类和可选视图一起放入派发向量。
      Event(EventType type, std::optional<std::string_view> name) noexcept
	: type(type), name(name)
	{}

      // 移动只复制视图，底层字节的有效期不随之延长。
      Event(Event&& rhs) noexcept
	: type(rhs.type), name(rhs.name)
	{}
    };

    // 允许经接口析构接收者，监听线程须先停止回调。
    virtual ~Notifiable() {};

    // 依次传入桶名、注册时的指针和事件，当前监听实现忽略返回码。
    virtual int notify(const std::string&, void*, const std::vector<Event>&) = 0;
  };

  // 封装监听的增删和后台线程的生命期，按桶名对外提供接口。
  class Notify
  {
    // 非拥有指针指向桶缓存，后端退出前接收者必须有效。
    Notifiable* n;
    // 桶名相对此路径解析为实际监听的目录。
    sf::path rp;

    // 先保存回调目标与根路径，再由派生类启动事件循环。
    Notify(Notifiable* n, const std::string& bucket_root)
      : n(n), rp(bucket_root)
      {}

    // 允许具体后端访问私有构造函数、根路径和回调目标。
    friend class Inotify;
  public:
    // 返回值拥有后台线程，调用方销毁前无需另行派发停止事件。
    static std::unique_ptr<Notify> factory(Notifiable* n, const std::string& bucket_root);
    
    // 注册成功返回监听描述符，失败返回负一，附带指针只作身份核对。
    virtual int add_watch(const std::string& dname, void* opaque) = 0;
    // 按桶名撤销监听，未登记返回零，内核撤销失败仍移除两份映射。
    virtual int remove_watch(const std::string& dname) = 0;
    // 经基类指针销毁时必须运行派生类的唤醒和等待流程。
    virtual ~Notify()
      {}
  }; /* Notify */

// Linux 后端用同一把锁维护描述符到回调记录、桶名到描述符两张表。
// 事件线程同时等待目录和退出描述符，每次最多读入八千一百九十二字节并按变长记录前进。
// 在锁内复制桶名和指针后才解锁回调，撤销监听不会取消已复制的事件。
// 找不到描述符时先跳过记录，因此溢出事件若未匹配登记，也不会走到失效分支。
// 普通事件逐条同步交付后清空向量，下一次读取可复用名字所在的缓冲区。
// 析构先发布退出标记并写入事件描述符唤醒等待，线程退出后才关闭两个描述符。
#ifdef __linux__
  class Inotify : public Notify
  {
    static constexpr uint32_t rd_size = 8192;
    static constexpr uint32_t aw_mask = IN_ALL_EVENTS &
      ~(IN_MOVE_SELF|IN_OPEN|IN_ACCESS|IN_ATTRIB|IN_CLOSE_WRITE|IN_CLOSE_NOWRITE|IN_MODIFY|IN_DELETE_SELF);

    static constexpr uint64_t sig_shutdown = std::numeric_limits<uint64_t>::max() - 0xdeadbeef;

    class WatchRecord
    {
    public:
      int wd;
      std::string name;
      void* opaque;
    public:
      WatchRecord(int wd, const std::string& name, void* opaque) noexcept
	: wd(wd), name(name), opaque(opaque)
	{}

      WatchRecord(WatchRecord&& wr) noexcept
	: wd(wr.wd), name(wr.name), opaque(wr.opaque)
	{}

      WatchRecord& operator=(WatchRecord&& wr) {
	wd = wr.wd;
	name = std::move(wr.name);
	opaque = wr.opaque;
	return *this;
      }
    }; /* WatchRecord */

    using wd_callback_map_t = ankerl::unordered_dense::map<int, WatchRecord>;
    using wd_remove_map_t = ankerl::unordered_dense::map<std::string, int>;

    int wfd, efd;
    std::mutex map_mutex;  // protects wd_callback_map and wd_remove_map
    wd_callback_map_t wd_callback_map;
    wd_remove_map_t wd_remove_map;
    std::atomic<bool> shutdown{false};
    /* must be last: starting the thread (ev_loop) reaches every member
     * above, which are constructed in declaration order */
    std::thread thrd;

    class AlignedBuf
    {
      char* m;
    public:
      AlignedBuf() {
	m = static_cast<char*>(aligned_alloc(__alignof__(struct inotify_event), rd_size));
	if (! m) [[unlikely]] {
	  std::cerr << fmt::format("{} buffer allocation failure", __func__) << std::endl;
	  abort();
	}
      }
      ~AlignedBuf() {
	std::free(m);
      }
      char* get() {
	return m;
      }
    }; /* AlignedBuf */
    
    void ev_loop() {
      std::unique_ptr<AlignedBuf> up_buf = std::make_unique<AlignedBuf>();
      struct inotify_event* event;
      char* buf = up_buf.get()->get();
      ssize_t len;
      int npoll;

      nfds_t nfds{2};
      struct pollfd fds[2] = {{wfd, POLLIN}, {efd, POLLIN}};

    restart:
      while(! shutdown.load(std::memory_order_acquire)) {
	npoll = poll(fds, nfds, -1); /* for up to 10 fds, poll is fast as epoll */
	if (shutdown.load(std::memory_order_acquire)) {
	  return;
	}
	if (npoll == -1) {
	  if (errno == EINTR) {
	    continue;
	  }
	  // XXX
	}
	if (npoll > 0) {
	  len = read(wfd, buf, rd_size);
	  if (len == -1) {
	    continue; // hopefully, was EAGAIN
	  }
	  std::vector<Notifiable::Event> evec;
	  for (char* ptr = buf; ptr < buf + len;
	       ptr += sizeof(struct inotify_event) + event->len) {
	    event = reinterpret_cast<struct inotify_event*>(ptr);

	    // Copy watch record data while holding the lock to avoid use-after-free
	    std::string watch_name;
	    void* watch_opaque;
	    {
	      std::lock_guard lock(map_mutex);
	      const auto& it = wd_callback_map.find(event->wd);
	      //std::cout << fmt::format("event! {}", event->name) << std::endl;
	      if (it == wd_callback_map.end()) [[unlikely]] {
		/* non-destructive race, it happens */
		continue;
	      }
	      const auto& wr = it->second;
	      watch_name = wr.name;
	      watch_opaque = wr.opaque;
	    }

	    if (event->mask & IN_Q_OVERFLOW) [[unlikely]] {
	      /* cache blown, invalidate */
	      evec.clear();
	      evec.emplace_back(Notifiable::Event(Notifiable::EventType::INVALIDATE, std::nullopt));
	      n->notify(watch_name, watch_opaque, evec);
	      goto restart;
	    } else {
	      if ((event->mask & IN_CREATE) ||
		  (event->mask & IN_MOVED_TO)) {
		/* new object in dir */
		evec.emplace_back(Notifiable::Event(Notifiable::EventType::ADD, event->name));
	      } else if ((event->mask & IN_DELETE) ||
			 (event->mask & IN_MOVED_FROM)) {
		/* object removed from dir */
		evec.emplace_back(Notifiable::Event(Notifiable::EventType::REMOVE, event->name));
	      }
	    } /* !overflow */
	    if (evec.size() > 0) {
	      n->notify(watch_name, watch_opaque, evec);
	      evec.clear();
	    }
	  } /* events */
	} /* n > 0 */
      }
    } /* ev_loop */

    Inotify(Notifiable* n, const std::string& bucket_root)
      : Notify(n, bucket_root),
	wfd(inotify_init1(IN_NONBLOCK)),
	efd(eventfd(0, EFD_NONBLOCK)),
	thrd(&Inotify::ev_loop, this)
      {
	if (wfd == -1) {
	  std::cerr << fmt::format("{} inotify_init1 failed with {}", __func__, wfd) << std::endl;
	  exit(1);
	}
	if (efd == -1) {
	  std::cerr << fmt::format("{} eventfd failed", __func__) << std::endl;
	  exit(1);
	}
      }

    void signal_shutdown() {
      uint64_t msg{sig_shutdown};
      std::ignore = write(efd, &msg, sizeof(uint64_t));
    }

    friend class Notify;
  public:
    virtual int add_watch(const std::string& dname, void* opaque) override {
      sf::path wp{rp / dname};
      int wd = inotify_add_watch(wfd, wp.c_str(), aw_mask);
      if (wd == -1) {
	std::cerr << fmt::format("{} inotify_add_watch {} failed with {}", __func__, dname, wd) << std::endl;
      } else {
	std::lock_guard lock(map_mutex);
	wd_callback_map.insert(wd_callback_map_t::value_type(wd, WatchRecord(wd, dname, opaque)));
	wd_remove_map.insert(wd_remove_map_t::value_type(dname, wd));
      }
      return wd;
    }

    virtual int remove_watch(const std::string& dname) override {
      int r{0};
      std::lock_guard lock(map_mutex);
      const auto& elt = wd_remove_map.find(dname);
      if (elt != wd_remove_map.end()) {
	auto& wd = elt->second;
	r = inotify_rm_watch(wfd, wd);
	if (r == -1) {
	  std::cerr << fmt::format("{} inotify_rm_watch {} failed with {}", __func__, dname, wd) << std::endl;
	}
	wd_callback_map.erase(wd);
	wd_remove_map.erase(std::string(dname));
      }
      return r;
    }

    virtual ~Inotify() {
      shutdown.store(true, std::memory_order_release);
      signal_shutdown();
      thrd.join();
      close(wfd);
      close(efd);
    }
  };
#endif /* linux */

} // namespace file::listing
