// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_common.h"
#include "rgw_acl.h"
#include "driver/rados/rgw_user.h"
#include "rgw_rest.h"
#include "include/ceph_assert.h"

#include "common/WorkQueue.h"
#include "common/Throttle.h"

#include <atomic>

#define dout_context g_ceph_context


namespace rgw::dmclock {
  class Scheduler;
}

struct RGWProcessEnv;
class RGWFrontendConfig;
class RGWRequest;

// 使用线程池的前端通过此基类排队，Asio 流式入口可直接调用 process_request。
class RGWProcess {
  // 线程池锁保护等待队列，已取走但仍在执行的请求不在其中。
  std::deque<RGWRequest*> m_req_queue;
protected:
  // 工作线程和请求节流器共用进程上下文。
  CephContext *cct;
  // 引用前端装配的服务，暂停后恢复仍通过该引用访问配置。
  RGWProcessEnv& env;
  // 工作线程从注册在此池上的 req_wq 取请求。
  ThreadPool m_tp;
  // 提交者排队前占一个名额，工作线程处理返回后才归还。
  Throttle req_throttle;
  // 派生前端借用自己的配置对象。
  RGWFrontendConfig* conf;
  // 负值表示当前没有可关闭的套接字。
  int sock_fd;
  // 保存前端挂载前缀，供请求路由时与资源路径一起解析。
  std::string uri_prefix;

  // 把线程池的入队、取件和执行回调接到所属前端。
  struct RGWWQ : public DoutPrefixProvider, public ThreadPool::WorkQueue<RGWRequest> {
    // 回指拥有队列和节流器的进程对象。
    RGWProcess* process;
    // 注册到指定线程池，并传入工作线程心跳超时与强制终止时限。
    RGWWQ(RGWProcess* p, ceph::timespan timeout, ceph::timespan suicide_timeout,
	  ThreadPool* tp)
      : ThreadPool::WorkQueue<RGWRequest>("RGWWQ", timeout, suicide_timeout,
					  tp), process(p) {}

    // 在池锁内追加请求，返回成功后由线程池唤醒工作线程。
    bool _enqueue(RGWRequest* req) override;

    // 不支持按指针撤销指定请求，调用此重载会终止进程。
    void _dequeue(RGWRequest* req) override {
      ceph_abort();
    }

    // 排空检查还需由线程池另行确认正在处理的请求数。
    bool _empty() override {
      return process->m_req_queue.empty();
    }

    // 只取队首，空指针表示线程池可继续检查其他队列。
    RGWRequest* _dequeue() override;

    using ThreadPool::WorkQueue<RGWRequest>::_process;

    // 线程池释放队列锁后调用，允许其他线程同时取件。
    void _process(RGWRequest *req, ThreadPool::TPHandle &) override;

    void _dump_queue();

    // 清理前应已排空，遗留请求会触发断言。
    void _clear() override {
      ceph_assert(process->m_req_queue.empty());
    }

  CephContext *get_cct() const override { return process->cct; }
  unsigned get_subsys() const { return ceph_subsys_rgw; }
  std::ostream& gen_prefix(std::ostream& out) const { return out << "rgw request work queue: ";}

  // 队列随进程对象构造，使用上面已初始化的线程池。
  } req_wq;

public:
  // 按前端指定的并发度创建工作池和覆盖排队、执行两阶段的节流器。
  RGWProcess(CephContext* const cct,
             RGWProcessEnv& env,
             const int num_threads,
             std::string uri_prefix,
             RGWFrontendConfig* const conf)
    : cct(cct), env(env),
      m_tp(cct, "RGWProcess::m_tp", "tp_rgw_process", num_threads),
      // 以请求为单位配置名额，数量取工作线程数的两倍。
      req_throttle(cct, "rgw_ops", num_threads * 2),
      conf(conf),
      sock_fd(-1),
      uri_prefix(std::move(uri_prefix)),
      // 把配置中的秒数转换为线程池心跳检查使用的时长。
      req_wq(this,
	     ceph::make_timespan(g_conf()->rgw_op_thread_timeout),
	     ceph::make_timespan(g_conf()->rgw_op_thread_suicide_timeout),
	     &m_tp) {
  }

  // 经基类指针销毁时也执行派生前端的清理。
  virtual ~RGWProcess() = default;

  // 返回共享环境的只读引用，调用方不接管其生命周期。
  const RGWProcessEnv& get_env() const { return env; }

  // 控制线程从这里进入派生前端的运行循环。
  virtual void run() = 0;
  // 工作线程交付已出队请求，派生类决定如何执行和处置请求对象。
  virtual void handle_request(const DoutPrefixProvider *dpp, RGWRequest *req) = 0;

  // 停止取新请求并等待在途处理结束，已排队的请求可以保留。
  void pause() {
    m_tp.pause();
  }

  // 外部更新配置后解除本次暂停，恢复动作本身不加载配置。
  void unpause_with_new_config() {
    m_tp.unpause();
  }

  // 仅关闭有效描述符，随后清除记录以免重复关闭。
  void close_fd() {
    if (sock_fd >= 0) {
      ::close(sock_fd);
      sock_fd = -1;
    }
  }
}; /* RGWProcess */

// 将前端运行循环放到独立于请求工作线程的控制线程中。
class RGWProcessControlThread : public Thread {
  // 前端须保证进程对象存活到运行循环退出。
  RGWProcess *pprocess;
public:
  // 构造时只保存运行目标，线程启动后才调用它。
  explicit RGWProcessControlThread(RGWProcess *_pprocess) : pprocess(_pprocess) {}

  // 派生前端的 run 返回即结束控制线程。
  void *entry() override {
    pprocess->run();
    return NULL;
  }
};

class RGWLoadGenProcess : public RGWProcess {
  RGWAccessKey access_key;
public:
  RGWLoadGenProcess(CephContext* cct, RGWProcessEnv& env, int num_threads,
                    std::string uri_prefix, RGWFrontendConfig* _conf)
    : RGWProcess(cct, env, num_threads, std::move(uri_prefix), _conf) {}
  void run() override;
  void checkpoint();
  void handle_request(const DoutPrefixProvider *dpp, RGWRequest* req) override;
  void gen_request(const std::string& method, const std::string& resource,
		  int content_length, std::atomic<bool>* fail_flag);

  void set_access_key(RGWAccessKey& key) { access_key = key; }
};
/* process stream request */
// 处理一次流式请求，返回内部状态码，前端可另取用户、耗时、HTTP 状态和 RDMA 字节数。
extern int process_request(const RGWProcessEnv& penv,
                           RGWRequest* req,
                           const std::string& frontend_prefix,
                           RGWRestfulIO* client_io,
                           optional_yield y,
                           rgw::dmclock::Scheduler *scheduler,
                           std::string* user,
                           ceph::coarse_real_clock::duration* latency,
                           int* http_ret = nullptr,
                           uint64_t* rdma_bytes = nullptr);

// 在已有身份上执行授权和操作，默认允许替换操作指针，子操作可指定跳过重定向。
extern int rgw_process_authenticated(RGWHandler_REST* handler,
                                     RGWOp*& op,
                                     RGWRequest* req,
                                     req_state* s,
				                             optional_yield y,
                                     rgw::sal::Driver* driver,
                                     bool skip_retarget = false);

#undef dout_context
