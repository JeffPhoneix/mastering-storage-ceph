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

#include "acconfig.h"

#include <algorithm>
#include <iostream>
#include <fstream>
#include <iterator>

#include "AsyncMessenger.h"
#include <utime.h>
#include <errno.h>

#include "common/Clock.h"
#include "common/Formatter.h"
#include "common/cmdparse.h"
#include "common/config.h"
#include "common/Timer.h"
#include "common/errno.h"

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "common/EventTrace.h"

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)
static std::ostream& _prefix(std::ostream *_dout, AsyncMessenger *m) {
  return *_dout << "-- " << m->get_myaddrs() << " ";
}

static std::ostream& _prefix(std::ostream *_dout, Processor *p) {
  return *_dout << " Processor -- ";
}


/*******************
 * Processor
 */

// 监听端点可读时通知处理器扫描接入队列。
class Processor::C_processor_accept : public EventCallback {
  // 回调借用处理器，停止监听后才由处理器析构释放。
  Processor *pro;

 public:
  explicit C_processor_accept(Processor *p): pro(p) {}
  void do_request(uint64_t id) override {
    // 回调不按传入编号选端点，接收循环会检查整组监听套接字。
    pro->accept();
  }
};

// 将监听任务固定在指定工作者，并为全部地址共用一个回调。
Processor::Processor(AsyncMessenger *r, Worker *w, CephContext *c)
  : msgr(r), net(c), worker(w),
    listen_handler(new C_processor_accept(this)) {}

// 逐地址创建监听套接字，失败时撤销本处理器此前成功的绑定。
int Processor::bind(const entity_addrvec_t &bind_addrs,
		    const std::set<int>& avoid_ports,
		    entity_addrvec_t* bound_addrs)
{
  const auto& conf = msgr->cct->_conf;
  // bind to socket(s)
  ldout(msgr->cct, 10) << __func__ << " " << bind_addrs << dendl;

  // 监听选项沿用配置中的小包发送策略和接收缓冲区大小。
  SocketOptions opts;
  opts.nodelay = msgr->cct->_conf->ms_tcp_nodelay;
  opts.rcbuf_size = msgr->cct->_conf->ms_tcp_rcvbuf;

  // 预先按地址数量分配槽位，接入时按相同下标找回地址。
  listen_sockets.resize(bind_addrs.v.size());
  // 在输出副本中记录选定端口，保留调用者的原始请求。
  *bound_addrs = bind_addrs;

  // 每个地址独立执行端口选择和重试，全部成功才返回零。
  for (unsigned k = 0; k < bind_addrs.v.size(); ++k) {
    auto& listen_addr = bound_addrs->v[k];

    /* bind to port */
    // 初始负值也覆盖没有可尝试端口的情况。
    int r = -1;

    // 重试次数限制作用于当前地址，首次尝试无需等待。
    for (int i = 0; i < conf->ms_bind_retry_count; i++) {
      if (i > 0) {
	lderr(msgr->cct) << __func__ << " was unable to bind. Trying again in "
			 << conf->ms_bind_retry_delay << " seconds " << dendl;
	// 以秒为单位等待后再尝试绑定。
	sleep(conf->ms_bind_retry_delay);
      }

      // 显式端口直接尝试，不走自动选端口的排除集合。
      if (listen_addr.get_port()) {
	// 同步提交到所属事件线程，返回后才能读取按引用写回的结果。
	worker->center.submit_to(
	  worker->center.get_id(),
	  [this, k, &listen_addr, &opts, &r]() {
	    // 将地址槽号交给后端，使新连接能追溯监听来源。
	    r = worker->listen(listen_addr, k, opts, &listen_sockets[k]);
	  }, false);
	// 固定端口失败后重试同一地址，不擅自改用其他端口。
	if (r < 0) {
	  lderr(msgr->cct) << __func__ << " unable to bind to " << listen_addr
			   << ": " << cpp_strerror(r) << dendl;
	  continue;
	}
      } else {
	// try a range of ports
	// 端口为零时按闭区间从小到大扫描。
	for (int port = msgr->cct->_conf->ms_bind_port_min;
	     port <= msgr->cct->_conf->ms_bind_port_max;
	     port++) {
	  // 调用者要求避开的端口不提交给网络后端。
	  if (avoid_ports.count(port))
	    continue;

	  // 将候选写入输出地址，成功后它就是实际监听端口。
	  listen_addr.set_port(port);
	  // 每次等待当前候选的监听结果，再决定是否修改端口。
	  worker->center.submit_to(
	    worker->center.get_id(),
	    [this, k, &listen_addr, &opts, &r]() {
	      r = worker->listen(listen_addr, k, opts, &listen_sockets[k]);
	    }, false);
	  // 第一个成功的端口结束本轮扫描。
	  if (r == 0)
	    break;
	}
	// 只有整轮没有成功才进入地址级重试。
	if (r < 0) {
	  lderr(msgr->cct) << __func__ << " unable to bind to " << listen_addr
			   << " on any port in range "
			   << msgr->cct->_conf->ms_bind_port_min
			   << "-" << msgr->cct->_conf->ms_bind_port_max << ": "
			   << cpp_strerror(r) << dendl;
	  // 还原零端口，否则下一轮会误入固定端口分支。
	  listen_addr.set_port(0); // Clear port before retry, otherwise we shall fail again.
	  continue;
	}
	ldout(msgr->cct, 10) << __func__ << " bound on random port "
			     << listen_addr << dendl;
      }
      // 当前地址已绑定，结束重试并处理下一个槽位。
      if (r == 0) {
	break;
      }
    }

    // It seems that binding completely failed, return with that exit status
    // 当前地址耗尽重试次数，不能把部分成功的地址组交给上层。
    if (r < 0) {
      lderr(msgr->cct) << __func__ << " was unable to bind after "
		       << conf->ms_bind_retry_count
		       << " attempts: " << cpp_strerror(r) << dendl;
      // 只撤销下标小于当前槽位的已成功监听端点。
      for (unsigned j = 0; j < k; ++j) {
	// clean up previous bind
	listen_sockets[j].abort_accept();
      }
      // 保留失败返回码供信使判断是否可以继续。
      return r;
    }
  }

  ldout(msgr->cct, 10) << __func__ << " bound to " << *bound_addrs << dendl;
  return 0;
}

// 在所属事件线程为已绑定的端点挂上可读通知。
void Processor::start()
{
  ldout(msgr->cct, 1) << __func__ << dendl;

  // start thread
  // 同线程直接执行，跨线程则等注册操作完成再返回。
  worker->center.submit_to(worker->center.get_id(), [this]() {
      // 遍历已有槽位，未持有监听实现的空槽位直接跳过。
      for (auto& listen_socket : listen_sockets) {
	if (listen_socket) {
          // 已关闭的描述符无法重新注册，本次启动任务就此结束。
          if (listen_socket.fd() == -1) {
            ldout(msgr->cct, 1) << __func__ 
                << " Error: processor restart after listen_socket.fd closed. " 
                << this << dendl;
            return;
          }
	  // 监听可读表示可以尝试接入，共用回调随后扫描所有端点。
	  worker->center.create_file_event(listen_socket.fd(), EVENT_READABLE,
					   listen_handler); }
      }
    }, false);
}

// 逐个排空监听队列，把成功接收的套接字交给信使管理。
void Processor::accept()
{
  // 新端点使用配置的收发选项以及本信使的套接字优先级。
  SocketOptions opts;
  opts.nodelay = msgr->cct->_conf->ms_tcp_nodelay;
  opts.rcbuf_size = msgr->cct->_conf->ms_tcp_rcvbuf;
  opts.priority = msgr->get_socket_priority();

  // 每个监听端点单独累计本轮接入错误。
  for (auto& listen_socket : listen_sockets) {
    ldout(msgr->cct, 10) << __func__ << " listen_fd=" << listen_socket.fd()
			 << dendl;
    unsigned accept_error_num = 0;

    // 成功后继续尝试下一条连接，直到后端报告暂时无请求。
    while (true) {
      entity_addr_t addr;
      ConnectedSocket cli_socket;
      // 默认沿用监听工作者，分配方式取决于后端监听表是否共享。
      Worker *w = worker;
      // 共享监听表可选择当前引用最少的工作者，选择时已经计入负载。
      if (!msgr->get_stack()->support_local_listen_table())
	w = msgr->get_stack()->get_worker();
      else
	// 独立监听表必须留在原工作者，因此手动增加一次引用。
	++w->references;
      // 由后端同时填入新端点和套接字来源地址。
      int r = listen_socket.accept(&cli_socket, opts, &addr, w);
      // 零表示接入成功，协议身份仍需后续握手确定。
      if (r == 0) {
	ldout(msgr->cct, 10) << __func__ << " accepted incoming on sd "
			     << cli_socket.fd() << dendl;

	// 转交套接字和工作者份额，按监听槽位取出本端地址。
	msgr->add_accept(
	  w, std::move(cli_socket),
	  msgr->get_myaddrs().v[listen_socket.get_addr_slot()],
	  addr);
	// 每次成功后从零开始累计后续失败。
	accept_error_num = 0;
	continue;
      } else {
	// 未创建连接时归还预先增加的工作者引用。
	--w->references;
	// 中断后立即重试，不消耗错误次数。
	if (r == -EINTR) {
	  continue;
	// 当前端点暂时没有更多请求，转到下一个监听端点。
	} else if (r == -EAGAIN) {
	  break;
	// 进程或系统描述符耗尽时计入失败次数。
	} else if (r == -EMFILE || r == -ENFILE) {
	  lderr(msgr->cct) << __func__ << " open file descriptors limit reached fd = " << listen_socket.fd()
			   << " errno " << r << " " << cpp_strerror(r) << dendl;
	  // 严格超过配置上限才中止进程，否则继续接入。
	  if (++accept_error_num > msgr->cct->_conf->ms_max_accept_failures) {
	    lderr(msgr->cct) << "Proccessor accept has encountered too many errors, just do ceph_abort()." << dendl;
	    ceph_abort();
	  }
	  continue;
	// 对端在接入前复位只影响该请求，不计入失败上限。
	} else if (r == -ECONNABORTED) {
	  ldout(msgr->cct, 0) << __func__ << " closed because of rst arrival fd = " << listen_socket.fd()
			      << " errno " << r << " " << cpp_strerror(r) << dendl;
	  continue;
	} else {
	  lderr(msgr->cct) << __func__ << " no incoming connection?"
			   << " errno " << r << " " << cpp_strerror(r) << dendl;
	  // 其他错误也受同一上限约束，防止无限失败重试。
	  if (++accept_error_num > msgr->cct->_conf->ms_max_accept_failures) {
	    lderr(msgr->cct) << "Proccessor accept has encountered too many errors, just do ceph_abort()." << dendl;
	    ceph_abort();
	  }
	  continue;
	}
      }
    }
  }
}

// 在监听工作者上同步停止接入，返回后可释放监听回调。
void Processor::stop()
{
  ldout(msgr->cct,10) << __func__ << dendl;

  worker->center.submit_to(worker->center.get_id(), [this]() {
      // 只清理已创建的端点，未绑定的槽位无需撤销。
      for (auto& listen_socket : listen_sockets) {
	if (listen_socket) {
	  // 先移除可读通知，再中止底层监听。
	  worker->center.delete_file_event(listen_socket.fd(), EVENT_READABLE);
	  listen_socket.abort_accept();
	}
      }
    }, false);
}


// 同一上下文中相同传输类型的信使共享网络栈。
struct StackSingleton {
  // 保存创建后端时需要的上下文。
  CephContext *cct;
  // 单例持有网络栈所有权，各信使只借用指针。
  std::shared_ptr<NetworkStack> stack;

  explicit StackSingleton(CephContext *c): cct(c) {}
  // 首次指定传输类型时创建后端，后来的信使复用它。
  void ready(std::string &type) {
    if (!stack)
      stack = NetworkStack::create(cct, type);
  }
  // 共享对象销毁时统一停止工作者。
  ~StackSingleton() {
    stack->stop();
  }
};


// 将连接表的延迟删除任务转到本地工作者执行。
class C_handle_reap : public EventCallback {
  // 信使持有回调，销毁前需等排队任务运行完毕。
  AsyncMessenger *msgr;

  public:
  explicit C_handle_reap(AsyncMessenger *m): msgr(m) {}
  void do_request(uint64_t id) override {
    // judge whether is a time event
    // 一次唤醒检查整个待回收集合，无需为每条连接分配事件。
    msgr->reap_dead();
  }
};

/*******************
 * Admin Socket Hook
 */

AsyncMessengerSocketHook::AsyncMessengerSocketHook(
    AsyncMessenger& m, const std::string& name)
    : m_msgrs{{name, &m}} {}

int AsyncMessengerSocketHook::call(
    std::string_view command, const cmdmap_t& cmdmap, const bufferlist&,
    Formatter* f, std::ostream& errss, ceph::buffer::list& out) {
  if (command == "messenger dump") {
    std::string name;
    if (common::cmd_getval(cmdmap, "msgr", name)) {
      if (auto it = m_msgrs.find(name); it != m_msgrs.end()) {
        std::vector<std::string> opts;
        const bool tcp_info =
            common::cmd_getval_or<bool>(cmdmap, "tcp_info", false);
        const bool has_filter =
            common::cmd_getval(cmdmap, "dumpcontents", opts);
        const std::set<std::string> optset(opts.begin(), opts.end());
        const bool all = !has_filter || optset.contains("all");
        const auto filter_fn = [&](const std::string& key) {
          if (key == "tcp_info") {
            return tcp_info;
          } else if (all) {
            return true;
          } else {
            return optset.contains(key);
          }
        };

        const auto msgr = (*it).second;
        f->open_object_section("status");
	f->dump_string("name", name);
        f->open_object_section("messenger");
        msgr->dump(f, filter_fn);
        f->close_section();  // messenger
        f->close_section();  // status
        return 0;
      } else {
        return -ENOENT;
      }
    } else {
      f->open_object_section("status");
      f->open_array_section("messengers");
      for (const auto& [name, _] : m_msgrs) {
        f->dump_string("name", name);
      }
      f->close_section();
      f->close_section();
      return 0;
    }
  }
  return -ENOSYS;
}

bool AsyncMessengerSocketHook::add_messenger(
    const std::string& name, AsyncMessenger& msgr) {
  const auto result = m_msgrs.try_emplace(name, &msgr);
  return result.second;
}

void AsyncMessengerSocketHook::remove_messenger(
    AsyncMessenger& msgr) {
  for (auto it = m_msgrs.begin(); it != m_msgrs.end(); ++it) {
    if (&msgr == it->second) {
      m_msgrs.erase(it);
      break;
    }
  }
}
std::list<std::string> AsyncMessengerSocketHook::messengers() const {
  std::list<std::string> result;
  std::transform(m_msgrs.begin(), m_msgrs.end(), std::back_inserter(result),
		 [](const auto& pair) { return pair.first; });
  return result;
}

/*******************
 * AsyncMessenger
 */

// 为本信使建立分发和回环路径，复用上下文中的传输工作者。
AsyncMessenger::AsyncMessenger(CephContext *cct, entity_name_t name,
                               const std::string &type, std::string mname, uint64_t _nonce)
  : SimplePolicyMessenger(cct, name),
    // 分发队列归本实例所有，独立于共享网络栈。
    dispatch_queue(cct, this, mname),
    nonce(_nonce)
{
  // 默认选择 POSIX，按类型串中匹配到的后端名称覆盖。
  std::string transport_type = "posix";
  if (type.find("rdma") != std::string::npos)
    transport_type = "rdma";
  else if (type.find("dpdk") != std::string::npos)
    transport_type = "dpdk";
  else if (type.find("smc") != std::string::npos)
    transport_type = "smc";

  // 将传输类型纳入单例键，避免不同网络后端共用同一实例。
  auto single = &cct->lookup_or_create_singleton_object<StackSingleton>(
    "AsyncMessenger::NetworkStack::" + transport_type, true, cct);
  // 确保单例已创建网络栈，再取得借用指针并启动工作者。
  single->ready(transport_type);
  stack = single->stack.get();
  stack->start();
  // 选取负载较低的工作者承载回环连接和回收事件。
  local_worker = stack->get_worker();
  // 最后一个参数指定本地回环，构造时会优先选择回环协议。
  local_connection = ceph::make_ref<AsyncConnection>(cct, this, &dispatch_queue,
					 local_worker, true, true);
  // 同步本端身份并向快速处理器报告回环连接。
  init_local_connection();
  // 预建可复用的回收事件，供连接注销达到阈值时投递。
  reap_handler = new C_handle_reap(this);
  // 共享监听表只需一个入口，独立监听表则要求每个工作者都有入口。
  unsigned processor_num = 1;
  if (stack->support_local_listen_table())
    processor_num = stack->get_num_worker();
  // 按工作者编号建立对应处理器，此时尚未注册监听事件。
  for (unsigned i = 0; i < processor_num; ++i)
    processors.push_back(new Processor(this, stack->get_worker(i), cct));

  cct->modify_msgr_hook(
      [&]() {
        auto hook = new AsyncMessengerSocketHook(*this, mname);
        const int asok_ret = cct->get_admin_socket()->register_command(
            AsyncMessengerSocketHook::COMMAND, hook, "dump messenger status");
        if (asok_ret != 0) {
          ldout(cct, 0) << __func__ << " messenger asok command \""
                        << AsyncMessengerSocketHook::COMMAND << "\" failed with"
                        << asok_ret << dendl;
        }
        return hook;
      },
      [&](AdminSocketHook* ptr) {
        if (auto hook = dynamic_cast<AsyncMessengerSocketHook*>(ptr)) {
          // Name collisions may occur. A common case is RGW running
          // multiple librados connections - each with a "radosclient"
          // messenger.
          std::string msgr_key(mname);
          if (mname == "radosclient") {  // librados
            msgr_key.append("-");
            msgr_key.append(std::to_string(_nonce));
          }
          bool added = hook->add_messenger(msgr_key, *this);
          if (!added) {
            msgr_key.append("-");
            msgr_key.append(std::to_string(_nonce));
          }
          added = hook->add_messenger(msgr_key, *this);
          if (!added) {
            ldout(cct, 10)
                << __func__ << " registering messenger " << mname
                << " using key " << msgr_key
                << " failed due to a name collision. "
                   "messenger won't be available to \"messenger dump\""
                << dendl;
          }
        } else {
          ceph_abort(
              "BUG: messenger hook obj set, but not of type "
              "AsyncMessengerSocketHook");
        }
      });
}

/**
 * Destroy the AsyncMessenger. Pretty simple since all the work is done
 * elsewhere.
 */
// 信使销毁时释放自身回调和处理器，共享网络栈仍归单例所有。
AsyncMessenger::~AsyncMessenger()
{
  cct->modify_msgr_hook(
      []() -> AdminSocketHook* { return nullptr; },
      [&](AdminSocketHook* ptr) {
	if (auto hook = dynamic_cast<AsyncMessengerSocketHook*>(ptr)) {
	  hook->remove_messenger(*this);
	} else {
	  ceph_abort(
	      "BUG: messenger hook obj set, but not of type "
	      "AsyncMessengerSocketHook");
	}
      });
  // 回收事件借用了本对象，异步任务应在销毁前处理完毕。
  delete reap_handler;
  // 已绑定的实例必须先经关闭路径停止监听。
  ceph_assert(!did_bind); // either we didn't bind or we shut down the Processor
  for (auto &&p : processors)
    delete p;
}

// 首个分发器注册后，完成网络栈准备并启动消息接入。
void AsyncMessenger::ready()
{
  ldout(cct,10) << __func__ << " " << get_myaddrs() << dendl;

  // 先让后端进入可绑定阶段，再重放此前保存的请求。
  stack->ready();
  // 只有先前推迟的绑定才需要在此补做。
  if (pending_bind) {
    int err = bindv(pending_bind_addrs, saved_public_addrs);
    // 原调用已返回，补绑失败无法再向它返回错误，因此中止进程。
    if (err) {
      lderr(cct) << __func__ << " postponed bind failed" << dendl;
      ceph_abort();
    }
  }

  // 在主锁内启用监听和分发，接入登记也需要这把锁。
  std::lock_guard l{lock};
  // 每个处理器只为自身已绑定的端点注册通知。
  for (auto &&p : processors)
    p->start();
  // 启动普通分发和本地投递线程。
  dispatch_queue.start();
}

// 停止产生新连接并通知等待方，分发线程由 wait 收回。
int AsyncMessenger::shutdown()
{
  ldout(cct,10) << __func__ << " " << get_myaddrs() << dendl;

  // 等各网络工作者处理到本轮同步事件，再开始撤销监听。
  stack->drain();
  // done!  clean up.
  // 先停止所有接入入口，随后批量停止远程连接并要求重置通知。
  for (auto &&p : processors)
    p->stop();
  mark_down_all();
  // break ref cycles on the loopback connection
  // 先断开回环私有上下文的引用环，再单独停止回环协议。
  local_connection->clear_priv();
  local_connection->mark_down();
  // 清除绑定标志，使析构时可确认监听已经停止。
  did_bind = false;
  // 通知和修改条件都在主锁内，等待者重新拿锁后才能观察结果。
  lock.lock();
  stop_cond.notify_all();
  stopped = true;
  lock.unlock();

  return 0;
}

void AsyncMessenger::dump(
    Formatter* f, std::function<bool(const std::string&)> filter) const {
  const bool tcp_info = filter("tcp_info");
  std::lock_guard l{lock};
  f->dump_unsigned("nonce", nonce);
  f->open_object_section("my_name");
  my_name.dump(f);
  f->close_section();  // my_name
  f->open_object_section("my_addrs");
  my_addrs->dump(f);
  f->close_section();  // my_addrs

  if (filter("listen_sockets")) {
    f->open_array_section("listen_sockets");
    for (const auto& proc : processors) {
      for (const auto& sock : proc->listen_sockets) {
        f->open_object_section("socket");
        f->dump_int("socket_fd", sock.fd());

        f->dump_int("worker_id", proc->worker ? proc->worker->id : -1);
        f->close_section();  // socket
      }
    }
    f->close_section();  // listen_sockets
  }

  f->open_object_section("dispatch_queue");
  f->dump_int("length", get_dispatch_queue_len());
  utime_t dispatch_queue_max_age;
  dispatch_queue_max_age.set_from_double(
      get_dispatch_queue_max_age(ceph_clock_now()));
  f->dump_string("max_age_ago", utimespan_str(dispatch_queue_max_age));
  f->close_section();  // dispatch_queue

  f->dump_int("connections_count", conns.size());

  if (filter("connections")) {
    f->open_array_section("connections");
    for (const auto& [e, c] : conns) {
      f->open_object_section("connection");
      e.dump(f);
      c->dump(f, tcp_info);
      f->close_section();  // connection
    }
    f->close_section();  // connections
  }

  if (filter("anon_conns")) {
    f->open_array_section("anon_conns");
    for (const auto& c : anon_conns) {
      c->dump(f, tcp_info);
    }
    f->close_section();  // anon_conns
  }

  if (filter("accepting_conns")) {
    f->open_array_section("accepting_conns");
    for (const auto& c : accepting_conns) {
      c->dump(f, tcp_info);
    }
    f->close_section();  // accepting_conns
  }

  if (filter("deleted_conns")) {
    f->open_array_section("deleted_conns");
    for (const auto& c : deleted_conns) {
      c->dump(f, tcp_info);
    }
    f->close_section();  // deleted_conns
  }

  if (local_connection) {
    f->open_array_section("local_connection");
    local_connection->dump(f, tcp_info);
    f->close_section();  // local_connection
  }
}

// 将旧式单地址绑定请求转换为统一的向量绑定。
int AsyncMessenger::bind(const entity_addr_t &bind_addr,
                         std::optional<entity_addrvec_t> public_addrs)
{
  ldout(cct, 10) << __func__ << " " << bind_addr
                 << " public " << public_addrs << dendl;
  // old bind() can take entity_addr_t(). new bindv() can take a
  // 0.0.0.0-like address but needs type and family to be set.
  auto a = bind_addr;
  // 默认构造的空地址缺少协议和地址族，先补成旧版通配地址。
  if (a == entity_addr_t()) {
    a.set_type(entity_addr_t::TYPE_LEGACY);
    // 根据配置为通配地址选择 IPv6 或 IPv4。
    if (cct->_conf->ms_bind_ipv6) {
      a.set_family(AF_INET6);
    } else {
      a.set_family(AF_INET);
    }
  }
  // 继续传递可选的对外通告地址，允许它不同于监听地址。
  return bindv(entity_addrvec_t(a), public_addrs);
}

// 记录通告参数，按网络栈就绪情况立即绑定或留待 ready 补做。
int AsyncMessenger::bindv(const entity_addrvec_t &bind_addrs,
                          std::optional<entity_addrvec_t> public_addrs)
{
  // 主锁覆盖启动状态检查和待绑定参数的保存。
  lock.lock();

  // 启动后只允许补做已登记的延迟绑定，其他请求解锁后报错。
  if (!pending_bind && started) {
    ldout(cct,10) << __func__ << " already started" << dendl;
    lock.unlock();
    return -1;
  }

  ldout(cct, 10) << __func__ << " " << bind_addrs
                 << " public " << public_addrs << dendl;
  // 只单独保存与监听地址不同的通告向量，供补绑或重绑使用。
  if (public_addrs && bind_addrs != public_addrs) {
    // for the sake of rebind() and the is-not-ready case let's
    // store public_addrs. there is no point in that if public
    // addrs are indifferent from bind_addrs.
    saved_public_addrs = std::move(public_addrs);
  }

  // 网络栈尚未就绪时只记录请求，返回零并不表示端口已经可用。
  if (!stack->is_ready()) {
    ldout(cct, 10) << __func__ << " Network Stack is not ready for bind yet - postponed" << dendl;
    pending_bind_addrs = bind_addrs;
    pending_bind = true;
    // 释放主锁，让后续就绪回调能够再次进入绑定流程。
    lock.unlock();
    return 0;
  }

  // 实际监听可能跨线程等待和重试，执行前释放主锁。
  lock.unlock();

  // bind to a socket
  // 初次绑定没有额外需要排除的候选端口。
  std::set<int> avoid_ports;
  entity_addrvec_t bound_addrs;
  unsigned i = 0;
  // 每个拥有独立监听表的处理器都要完成整组绑定。
  for (auto &&p : processors) {
    int r = p->bind(bind_addrs, avoid_ports, &bound_addrs);
    // 首个处理器失败可直接返回，后续处理器失败视为违反后端约定。
    if (r) {
      // Note: this is related to local tcp listen table problem.
      // Posix(default kernel implementation) backend shares listen table
      // in the kernel, so all threads can use the same listen table naturally
      // and only one thread need to bind. But other backends(like dpdk) uses local
      // listen table, we need to bind/listen tcp port for each worker. So if the
      // first worker failed to bind, it could be think the normal error then handle
      // it, like port is used case. But if the first worker successfully to bind
      // but the second worker failed, it's not expected and we need to assert
      // here
      ceph_assert(i == 0);
      return r;
    }
    ++i;
  }
  // 全部成功后才根据实际端口发布本端身份。
  _finish_bind(bind_addrs, bound_addrs);
  return 0;
}

// 重绑先停掉旧入口和连接，再换用新的地址实例标识。
int AsyncMessenger::rebind(const std::set<int>& avoid_ports)
{
  ldout(cct,1) << __func__ << " rebind avoid " << avoid_ports << dendl;
  // 只有已经完成过绑定的信使才能走重绑路径。
  ceph_assert(did_bind);

  // 逐个撤销监听，避免继续向旧地址接入。
  for (auto &&p : processors)
    p->stop();
  // 原连接不沿用到新身份，停止时请求重置通知。
  mark_down_all();

  // adjust the nonce; we want our entity_addr_t to be truly unique.
  // 增加固定偏移以区分重绑前后通告的地址。
  nonce += 1000000;
  ldout(cct, 10) << __func__ << " new nonce " << nonce
		 << " and addr " << get_myaddrs() << dendl;

  entity_addrvec_t bound_addrs;
  // 从当前通告地址复制候选，保留调用者传入的排除集合。
  entity_addrvec_t bind_addrs = get_myaddrs();
  std::set<int> new_avoid(avoid_ports);
  // 把旧端口加入局部集合，并将各地址端口清零以重新选取。
  for (auto& a : bind_addrs.v) {
    new_avoid.insert(a.get_port());
    a.set_port(0);
  }
  ldout(cct, 10) << __func__ << " will try " << bind_addrs
		 << " and avoid ports " << new_avoid << dendl;
  unsigned i = 0;
  // 逐个重新绑定监听处理器，成功前不重新开放接入。
  for (auto &&p : processors) {
    // 实际传入的是原始排除集合，局部新增的旧端口没有传给选端口逻辑。
    int r = p->bind(bind_addrs, avoid_ports, &bound_addrs);
    // 此处失败不会恢复已经停止的旧监听。
    if (r) {
      ceph_assert(i == 0);
      return r;
    }
    ++i;
  }
  // 按新端口刷新通告地址，再为各处理器重新注册监听。
  _finish_bind(bind_addrs, bound_addrs);
  for (auto &&p : processors) {
    p->start();
  }
  return 0;
}

// 为主动拨号预设本端地址，实际建连时再交给网络后端。
int AsyncMessenger::client_bind(const entity_addr_t &bind_addr)
{
  // 禁用先绑定选项时直接成功，不改动本端地址。
  if (!cct->_conf->ms_bind_before_connect)
    return 0;
  // 在主锁内检查绑定和启动状态，避免覆盖已经确定的身份。
  std::lock_guard l{lock};
  // 已有监听绑定时沿用原地址。
  if (did_bind) {
    return 0;
  }
  // 尚未绑定但已经启动时拒绝更改源地址。
  if (started) {
    ldout(cct, 10) << __func__ << " already started" << dendl;
    return -1;
  }
  ldout(cct, 10) << __func__ << " " << bind_addr << dendl;

  // 只保存源地址，不创建服务端监听套接字。
  set_myaddrs(entity_addrvec_t(bind_addr));
  return 0;
}

// 结合请求地址、实际监听端口和公开地址生成最终通告向量。
void AsyncMessenger::_finish_bind(const entity_addrvec_t& bind_addrs,
				  const entity_addrvec_t& listen_addrs)
{
  // 先以请求向量为基础，让明确给出的地址参与本端地址学习。
  set_myaddrs(bind_addrs);
  for (auto& a : bind_addrs.v) {
    // 通配地址不提供可学习的具体 IP。
    if (!a.is_blank_ip()) {
      learned_addr(a);
    }
  }

  // 首项端口为零时以实际监听结果整体替换请求向量。
  if (get_myaddrs().front().get_port() == 0) {
    set_myaddrs(listen_addrs);
  }

  entity_addrvec_t newaddrs;
  // 有独立通告配置时优先使用其地址，并写入本实例标识。
  if (saved_public_addrs) {
    newaddrs = *saved_public_addrs;
    for (auto& public_addr : newaddrs.v) {
      public_addr.set_nonce(nonce);
      // 仅对未指定端口的公开 IP 地址借用监听端口。
      if (public_addr.is_ip() && public_addr.get_port() == 0) {
	// port is not explicitly set. This is fine as it can be figured
	// out by msgr. For instance, the low-level `Processor::bind`
	// scans for free ports in a range controlled by ms_bind_port_min
	// and ms_bind_port_max.
        // 遍历本端地址按协议类型匹配，多个匹配项会依次覆盖端口。
        for (const auto& a : my_addrs->v) {
          if (public_addr.get_type() == a.get_type() && a.is_ip()) {
             public_addr.set_port(a.get_port());
          }
        }
      }
    }
  } else {
    // 未另配公开地址时沿用本端地址，只统一更新实例标识。
    newaddrs = *my_addrs;
    for (auto& a : newaddrs.v) {
      a.set_nonce(nonce);
    }
  }
  // 发布最终地址后再同步回环身份。
  set_myaddrs(newaddrs);

  init_local_connection();

  ldout(cct,1) << __func__ << " bind my_addrs is " << get_myaddrs() << dendl;
  // 地址和回环更新完毕才标明已完成绑定。
  did_bind = true;
}

// 客户端重置会更换地址身份，无需重新创建监听端点。
int AsyncMessenger::client_reset()
{
  // 批量停止会自行获取主锁，必须在下面的临界区之前调用。
  mark_down_all();

  // 在主锁内同时更新实例标识、各地址和回环连接。
  std::scoped_lock l{lock};
  // adjust the nonce; we want our entity_addr_t to be truly unique.
  nonce += 1000000;
  ldout(cct, 10) << __func__ << " new nonce " << nonce << dendl;

  // 复制现有向量并为每个地址写入同一新标识。
  entity_addrvec_t newaddrs = *my_addrs;
  for (auto& a : newaddrs.v) {
    a.set_nonce(nonce);
  }
  set_myaddrs(newaddrs);
  // 已持有主锁，直接调用不重复加锁的回环初始化入口。
  _init_local_connection();
  return 0;
}

// 确认实体身份并记录启动状态，监听和分发由就绪回调启用。
int AsyncMessenger::start()
{
  // 与绑定检查和等待停止的路径共用主锁。
  std::scoped_lock l{lock};
  ldout(cct,1) << __func__ << " start" << dendl;

  // register at least one entity, first!
  // 必须已有有效实体类型，且同一实例不能重复启动。
  ceph_assert(my_name.type() >= 0);

  ceph_assert(!started);
  // 设置等待条件，使 wait 在收到关闭信号前保持等待。
  started = true;
  stopped = false;

  // 未完成监听绑定的实例也需要把当前标识写入本端地址。
  if (!did_bind) {
    entity_addrvec_t newaddrs = *my_addrs;
    for (auto& a : newaddrs.v) {
      a.nonce = nonce;
    }
    // 更新通告向量后同步回环，保持本地消息身份一致。
    set_myaddrs(newaddrs);
    _init_local_connection();
  }

  return 0;
}

// 等待关闭通知，随后依次收回分发线程、连接和网络事件。
void AsyncMessenger::wait()
{
  {
    std::unique_lock locker{lock};
    // 未启动时没有需要等待的停止流程。
    if (!started) {
      return;
    }
    // 等待期间释放主锁，每次唤醒重新检查停止条件。
    while (!stopped)
      stop_cond.wait(locker);
  }
  // 离开信使临界区再请求分发线程退出。
  dispatch_queue.shutdown();
  // 仅当线程确实启动过才等待退出并清理剩余本地消息。
  if (dispatch_queue.is_started()) {
    ldout(cct, 10) << __func__ << ": waiting for dispatch queue" << dendl;
    dispatch_queue.wait();
    dispatch_queue.discard_local();
    ldout(cct, 10) << __func__ << ": dispatch queue is stopped" << dendl;
  }

  // close all connections
  // 分发已停止，清理余下连接时不再排入重置通知。
  shutdown_connections(false);
  // 等工作者处理到同步事件，覆盖停止连接时投递的清理任务。
  stack->drain();

  ldout(cct, 10) << __func__ << ": done." << dendl;
  ldout(cct, 1) << __func__ << " complete." << dendl;
  // 最后清除启动标志，后续等待无需重复收尾。
  started = false;
}

// 登记刚接入的端点，待协议取得对端身份后再决定是否按地址复用。
void AsyncMessenger::add_accept(Worker *w, ConnectedSocket cli_socket,
				const entity_addr_t &listen_addr,
				const entity_addr_t &peer_addr)
{
  // 持主锁完成接入调度和集合登记，协议登记时也必须取得此锁。
  std::lock_guard l{lock};
  // 由监听地址确定协议版本，新接入的远程连接禁用回环。
  auto conn = ceph::make_ref<AsyncConnection>(cct, this, &dispatch_queue, w,
						listen_addr.is_msgr2(), false);
  // 套接字所有权交给连接，异步握手由所选工作者推进。
  conn->accept(std::move(cli_socket), listen_addr, peer_addr);
  // 先以对象身份保存引用，当前套接字来源地址还不能充当复用键。
  accepting_conns.insert(conn);
  // 接入时即计为活动连接，回收时再扣减。
  w->get_perf_counter()->inc(l_msgr_active_connections);
}

// 在信使主锁内选择拨号端点，创建并登记逻辑连接。
AsyncConnectionRef AsyncMessenger::create_connect(
  const entity_addrvec_t& addrs, int type, bool anon)
{
  // 调用者必须把查表未命中和创建操作串行化。
  ceph_assert(ceph_mutex_is_locked(lock));

  ldout(cct, 10) << __func__ << " " << addrs
      << ", creating connection and registering" << dendl;

  // here is where we decide which of the addrs to connect to.  always prefer
  // the first one, if we support it.
  entity_addr_t target;
  // 按候选顺序寻找第一个支持的协议地址，不额外重排地址族。
  for (auto& a : addrs.v) {
    // 跳过既非第二版也非旧版的地址，无匹配时目标保留默认值。
    if (!a.is_msgr2() && !a.is_legacy()) {
      continue;
    }
    // FIXME: for ipv4 vs ipv6, check whether local host can handle ipv6 before
    // trying it?  for now, just pick whichever is listed first.
    target = a;
    break;
  }

  // create connection
  // 选取引用数较少的工作者，同时为这条连接增加负载计数。
  Worker *w = stack->get_worker();
  // 具体目标决定协议版本，完整向量仍用于标识对端。
  auto conn = ceph::make_ref<AsyncConnection>(cct, this, &dispatch_queue, w,
						target.is_msgr2(), false);
  conn->anon = anon;
  // 异步发起连接，返回时可能还没有创建套接字。
  conn->connect(addrs, type, target);
  // 匿名连接单独持有，后续地址查找不会复用它。
  if (anon) {
    anon_conns.insert(conn);
  } else {
    // 普通连接必须占用空闲的向量键，避免覆盖另一条会话。
    ceph_assert(!conns.count(addrs));
    ldout(cct, 10) << __func__ << " " << conn << " " << addrs << " "
		   << *conn->peer_addrs << dendl;
    // 按整组经过筛选的地址登记，保留目标以外的身份信息。
    conns[addrs] = conn;
  }
  // 统计的是已创建的逻辑连接，握手成功与否尚未确定。
  w->get_perf_counter()->inc(l_msgr_active_connections);

  return conn;
}


// 返回本实例持有的回环连接引用，不发起网络握手。
ConnectionRef AsyncMessenger::get_loopback_connection()
{
  return local_connection;
}

// 依据本端通告能力限制主动连接，保持双向建连时的协议选择一致。
bool AsyncMessenger::should_use_msgr2()
{
  // if we are bound to v1 only, and we are connecting to a v2 peer,
  // we cannot use the peer's v2 address. otherwise the connection
  // is assymetrical, because they would have to use v1 to connect
  // to us, and we would use v2, and connection race detection etc
  // would totally break down (among other things).  or, the other
  // end will be confused that we advertise ourselve with a v1
  // address only (that we bound to) but connected with protocol v2.
  // 未绑定时不受监听协议约束，已绑定时要求存在第二版地址。
  return !did_bind || get_myaddrs().has_msgr2();
}

// 在查表和新建之前使用同一套地址筛选规则。
entity_addrvec_t AsyncMessenger::_filter_addrs(const entity_addrvec_t& addrs)
{
  // 仅当本端不能使用第二版时才重建候选向量。
  if (!should_use_msgr2()) {
    ldout(cct, 10) << __func__ << " " << addrs << " limiting to v1 ()" << dendl;
    entity_addrvec_t r;
    // 逐项剔除第二版地址，其余按原顺序保留。
    for (auto& i : addrs.v) {
      if (i.is_msgr2()) {
	continue;
      }
      r.v.push_back(i);
    }
    return r;
  } else {
    // 允许第二版时保持全部候选，具体端点由创建路径选择。
    return addrs;
  }
}

// 接管原始消息引用，按目的地址取得连接并提交发送。
int AsyncMessenger::send_to(Message *m, int type, const entity_addrvec_t& addrs)
{
  FUNCTRACE(cct);
  ceph_assert(m);

#if defined(WITH_EVENTTRACE)
  if (m->get_type() == CEPH_MSG_OSD_OP)
    OID_EVENT_TRACE(((MOSDOp *)m)->get_oid().name.c_str(), "SEND_MSG_OSD_OP");
  else if (m->get_type() == CEPH_MSG_OSD_OPREPLY)
    OID_EVENT_TRACE(((MOSDOpReply *)m)->get_oid().name.c_str(), "SEND_MSG_OSD_OP_REPLY");
#endif

  ldout(cct, 1) << __func__ << "--> " << ceph_entity_type_name(type) << " "
      << addrs << " -- " << *m << " -- ?+"
      << m->get_data().length() << " " << m << dendl;

  // 空目的地无法选择连接，必须在错误返回前释放传入引用。
  if (addrs.empty()) {
    ldout(cct,0) << __func__ <<  " message " << *m
        << " with empty dest " << addrs << dendl;
    m->put();
    return -EINVAL;
  }

  if (cct->_conf->ms_dump_on_send) {
    m->encode(-1, MSG_CRC_ALL);
    ldout(cct, 0) << __func__ << " submit_message " << *m << "\n";
    m->get_payload().hexdump(*_dout);
    if (m->get_data().length() > 0) {
      *_dout << " data:\n";
      m->get_data().hexdump(*_dout);
    }
    *_dout << dendl;
    m->clear_payload();
  }

  // 使用非匿名连接并忽略发送返回码，即使连接拒绝发送也会走到下方的零返回。
  connect_to(type, addrs, false)->send_message(m);
  return 0;
}

// 先判断回环，再为远程目的地选择匿名新建或按地址复用。
ConnectionRef AsyncMessenger::connect_to(int type,
					 const entity_addrvec_t& addrs,
					 bool anon, bool not_local_dest)
{
  // 调用者明确排除本地目的地时跳过回环判断。
  if (!not_local_dest) {
    // 整组相同或唯一目标属于本端地址集合时直接使用回环。
    if (*my_addrs == addrs ||
	(addrs.v.size() == 1 &&
	 my_addrs->contains(addrs.front()))) {
      // local
      return local_connection;
    }
  }

  // 筛选后的地址向量同时作为查找键和新连接的对端身份。
  auto av = _filter_addrs(addrs);
  // 主锁覆盖查找及未命中后的创建，避免并发请求重复登记。
  std::lock_guard l{lock};
  // 匿名请求不查地址表，每次单独创建连接。
  if (anon) {
    return create_connect(av, type, anon);
  }

  // 查找还会顺便剔除已注销的旧表项。
  AsyncConnectionRef conn = _lookup_conn(av);
  if (conn) {
    ldout(cct, 10) << __func__ << " " << av << " existing " << conn << dendl;
  } else {
    // 只有未命中才调度新握手，已有连接可能仍在建连中。
    conn = create_connect(av, type, false);
    ldout(cct, 10) << __func__ << " " << av << " new " << conn << dendl;
  }

  // 返回强引用供调用者立即提交消息，不等待协议就绪。
  return conn;
}

/**
 * If my_addr doesn't have an IP set, this function
 * will fill it in from the passed addr. Otherwise it does nothing and returns.
 */
// 用同地址族的外部候选补齐空白 IP，同时保留各槽位的身份字段。
bool AsyncMessenger::set_addr_unknowns(const entity_addrvec_t &addrs)
{
  ldout(cct,1) << __func__ << " " << addrs << dendl;
  bool ret = false;
  // 在主锁内复制并整体发布地址向量，避免分步修改回环身份。
  std::lock_guard l{lock};

  entity_addrvec_t newaddrs = *my_addrs;
  // 逐个检查本端槽位，已有明确 IP 的地址保持不变。
  for (auto& a : newaddrs.v) {
    if (a.is_blank_ip()) {
      // 借用候选地址前保存本端协议类型、端口和实例标识。
      int type = a.get_type();
      int port = a.get_port();
      uint32_t nonce = a.get_nonce();
      // 每个空白槽位只取第一个地址族相同的候选。
      for (auto& b : addrs.v) {
	if (a.get_family() == b.get_family()) {
	  ldout(cct,1) << __func__ << " assuming my addr " << a
		       << " matches provided addr " << b << dendl;
	  // 替换地址后恢复本端三项属性，不沿用候选的监听身份。
	  a = b;
	  a.set_nonce(nonce);
	  a.set_type(type);
	  a.set_port(port);
	  ret = true;
	  break;
	}
      }
    }
  }
  set_myaddrs(newaddrs);
  // 只在找到过匹配时刷新回环并触发快速连接通知。
  if (ret) {
    _init_local_connection();
  }
  ldout(cct,1) << __func__ << " now " << *my_addrs << dendl;
  return ret;
}

// 批量停止各类远程连接，再统一清理停止过程中登记的待回收引用。
void AsyncMessenger::shutdown_connections(bool queue_reset)
{
  ldout(cct,1) << __func__ << " " << dendl;
  // 主锁阻止接入登记和地址查找在遍历期间修改容器。
  std::lock_guard l{lock};
  // 先停止尚在握手的入站连接，避免遗漏未进入地址表的对象。
  for (const auto& c : accepting_conns) {
    ldout(cct, 5) << __func__ << " accepting_conn " << c << dendl;
    c->stop(queue_reset);
  }
  // 释放接入集合持有的引用，事件清理可能仍未完成。
  accepting_conns.clear();

  // 对每个地址表项调用停止，是否通知由当前关闭阶段决定。
  for (const auto& [e, c] : conns) {
    ldout(cct, 5) << __func__ << " mark down " << e << " " << c << dendl;
    c->stop(queue_reset);
  }
  conns.clear();

  // 匿名连接没有可查找的地址键，必须单独遍历。
  for (const auto& c : anon_conns) {
    ldout(cct, 5) << __func__ << " mark down " << c << dendl;
    c->stop(queue_reset);
  }
  anon_conns.clear();

  {
    // 停止回调已登记注销，此时按主锁再删除锁的顺序统一收尾。
    std::lock_guard l{deleted_lock};
    // 按待回收集合中的对象逐一归还活动计数，再释放集合引用。
    for (const auto& c : deleted_conns) {
      ldout(cct, 5) << __func__ << " delete " << c << dendl;
      c->get_perf_counter()->dec(l_msgr_active_connections);
    }
    deleted_conns.clear();
  }
}

// 只针对指定向量键停止连接，不扫描匿名集合。
void AsyncMessenger::mark_down_addrs(const entity_addrvec_t& addrs)
{
  // 在主锁保护下使用表内引用，直到停止调用结束。
  std::lock_guard l{lock};
  const AsyncConnectionRef& conn = _lookup_conn(addrs);
  // 命中时请求重置通知，找不到时无需创建新连接。
  if (conn) {
    ldout(cct, 1) << __func__ << " " << addrs << " -- " << conn << dendl;
    conn->stop(true);
  } else {
    ldout(cct, 1) << __func__ << " " << addrs << " -- connection dne" << dendl;
  }
}

// 为建连握手分配全局序号，必要时先追平给定的旧值。
__u32 AsyncMessenger::get_global_seq(__u32 old_global_seq)
{
  __u32 ret;
  // These are only used for logging.
  __u32 prev_global = 0;
  __u32 updated_to = 0;
  bool did_update_to_old = false;

  { // acquire lock
    // 将比较、追平和递增放在同一自旋锁内，避免并发握手领到相同序号。
    std::lock_guard<ceph::spinlock> lg(global_seq_lock);

    // 仅当传入值领先时推进本地计数，不让较旧的值使其倒退。
    if (old_global_seq > global_seq) {
      // These are all for logging purposes
      prev_global = global_seq;
      updated_to = old_global_seq;
      did_update_to_old = true;
      // global_seq and ret are the only that matters.
      global_seq = old_global_seq;
    }
    // 在锁内保存本次分配结果，解锁后其他连接还可继续递增。
    ret = ++global_seq;
  } // release lock

  if (did_update_to_old) {
    ldout(cct, 10) 
      << __func__ << " old_global_seq=" << old_global_seq
      << " > global_seq=" << global_seq
      << "; new global_seq=" << updated_to
      << " (was " << prev_global << ")"
      << dendl;
  }
  ldout(cct, 10) << __func__ << " increment to global_seq=" << global_seq << dendl;
  return ret;
}

// 按双方角色选择握手中的实体协议版本。
int AsyncMessenger::get_proto_version(int peer_type, bool connect) const
{
  int my_type = my_name.type();

  // set reply protocol version
  // 相同实体类型采用预先配置的集群内部版本。
  if (peer_type == my_type) {
    // internal
    return cluster_protocol;
  } else {
    // public
    // 主动方看对端类型，被动方看本端类型，双方据此选择服务端协议。
    switch (connect ? peer_type : my_type) {
      case CEPH_ENTITY_TYPE_OSD: return CEPH_OSDC_PROTOCOL;
      case CEPH_ENTITY_TYPE_MDS: return CEPH_MDSC_PROTOCOL;
      case CEPH_ENTITY_TYPE_MON: return CEPH_MONC_PROTOCOL;
    }
  }
  // 未列出的服务端类型没有对应的公开版本号。
  return 0;
}

// 入站握手取得身份后尝试登记，冲突由调用协议处理。
int AsyncMessenger::accept_conn(const AsyncConnectionRef& conn)
{
  // 主锁串行化入站登记与主动连接创建。
  std::lock_guard l{lock};
  // 服务端若允许丢失且不登记有损客户端，就绕过地址索引。
  if (conn->policy.server &&
      conn->policy.lossy &&
      !conn->policy.register_lossy_clients) {
    // 该分支直接返回，没有执行下方移出接入集合的步骤。
    anon_conns.insert(conn);
    return 0;
  }
  // 常规连接使用握手确认的完整对端地址向量查重。
  auto it = conns.find(*conn->peer_addrs);
  if (it != conns.end()) {
    auto& existing = it->second;

    // lazy delete, see "deleted_conns"
    // If conn already in, we will return 0
    // 在主锁内核实旧对象是否已注销，防止同时被回收路径删除。
    std::lock_guard l{deleted_lock};
    // 已注销的旧对象可以让出地址键，同时扣回其活动计数。
    if (deleted_conns.erase(existing)) {
      it->second->get_perf_counter()->dec(l_msgr_active_connections);
      conns.erase(it);
    // 同一对象重复登记可以继续，另一个未注销对象占用该键则报冲突。
    } else if (conn != existing) {
      return -1;
    }
  }
  ldout(cct, 10) << __func__ << " " << conn << " " << *conn->peer_addrs << dendl;
  // 先把引用放入地址表，再从接入集合移除。
  conns[*conn->peer_addrs] = conn;
  accepting_conns.erase(conn);
  return 0;
}


// 接受首次学习机会，用对端观察到的地址补齐本端身份。
bool AsyncMessenger::learned_addr(const entity_addr_t &peer_addr_for_me)
{
  // be careful here: multiple threads may block here, and readers of
  // my_addr do NOT hold any lock.

  // this always goes from true -> false under the protection of the
  // mutex.  if it is already false, we need not retake the mutex at
  // all.
  // 已完成学习时直接跳过，避免每次握手都获取主锁。
  if (!need_addr)
    return false;
  std::lock_guard l(lock);
  // 等锁期间其他连接可能已完成学习，必须再次检查。
  if (need_addr) {
    // 本端还没有地址时，以对端观察值创建通用类型地址。
    if (my_addrs->empty()) {
      auto a = peer_addr_for_me;
      a.set_type(entity_addr_t::TYPE_ANY);
      a.set_nonce(nonce);
      // 没有监听绑定时清掉来源端口，避免将临时端口当作监听端口通告。
      if (!did_bind) {
	a.set_port(0);
      }
      set_myaddrs(entity_addrvec_t(a));
      ldout(cct,10) << __func__ << " had no addrs" << dendl;
    } else {
      // fix all addrs of the same family, regardless of type (msgr2 vs legacy)
      // 已有地址时逐项补齐，仅修改同地址族的空白 IP。
      entity_addrvec_t newaddrs = *my_addrs;
      for (auto& a : newaddrs.v) {
	if (a.is_blank_ip() &&
	    a.get_family() == peer_addr_for_me.get_family()) {
	  entity_addr_t t = peer_addr_for_me;
	  // 未绑定时使用通用类型和零端口，已绑定时保留原协议和监听端口。
	  if (!did_bind) {
	    t.set_type(entity_addr_t::TYPE_ANY);
	    t.set_port(0);
	  } else {	  
	    t.set_type(a.get_type());
	    t.set_port(a.get_port());
	  }
	  // 继续沿用该槽位原有的实例标识。
	  t.set_nonce(a.get_nonce());
	  ldout(cct,10) << __func__ << " " << a << " -> " << t << dendl;
	  a = t;
	}
      }
      // 一次发布更新后的向量，不在遍历中逐项替换共享地址。
      set_myaddrs(newaddrs);
    }
    ldout(cct, 1) << __func__ << " learned my addr " << *my_addrs
		  << " (peer_addr_for_me " << peer_addr_for_me << ")" << dendl;
    // 即使没有匹配的空白槽位，这一次学习也会同步回环并关闭后续学习。
    _init_local_connection();
    need_addr = false;
    return true;
  }
  // 等锁期间学习已由其他线程完成，本次没有取得更新权。
  return false;
}

// 集中清除注销对象在各连接容器中的引用。
void AsyncMessenger::reap_dead()
{
  ldout(cct, 1) << __func__ << " start" << dendl;

  // 先锁定地址表及两个集合，再锁定待回收记录。
  std::lock_guard l1{lock};

  {
    std::lock_guard l2{deleted_lock};
    // 逐个处理已注销对象，可能有多个对象先后使用过同一地址。
    for (auto& c : deleted_conns) {
      ldout(cct, 5) << __func__ << " delete " << c << dendl;
      auto conns_it = conns.find(*c->peer_addrs);
      // 只有表项仍指向待删除对象时才擦除，以免误删同地址的新连接。
      if (conns_it != conns.end() && conns_it->second == c)
        conns.erase(conns_it);
      // 同时清除接入和匿名集合中的引用，兼顾未完成登记的连接。
      accepting_conns.erase(c);
      anon_conns.erase(c);
      // 每个待回收对象只扣一次活动计数。
      c->get_perf_counter()->dec(l_msgr_active_connections);
    }
    // 最后释放待回收集合的引用，其他持有者仍可延后对象析构。
    deleted_conns.clear();
  }
}
