// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/intrusive_ptr.hpp>
#include "include/ceph_assert.h"
#include "include/timegm.h" // for internal_timegm()
#include "rgw_coroutine.h"
#include "rgw_sal.h"
#include "rgw_sal_rados.h"
#include "rgw_bucket_sync.h"
#include "common/WorkQueue.h"
#include "common/Throttle.h"

#include <atomic>
#include "common/ceph_time.h"

#include "services/svc_sys_obj.h"
#include "services/svc_bucket.h"
#include "include/common_fwd.h"

struct rgw_http_param_pair;
class RGWRESTConn;

// 把工作线程的同步调用包装成协程可等待的请求，双方各自管理引用。
class RGWAsyncRadosRequest : public RefCountedObject {
  // 仅记录发起协程的地址，完成时通过通知器唤醒栈。
  RGWCoroutine *caller;
  // 回调或提前清理会消耗这份通知引用，置空后不再回调。
  RGWAioCompletionNotifier *notifier;

  // 初值为零，只有收到完成信号后才能据此判断业务结果。
  int retcode;

  // 请求私有锁串行化完成通知和提前解绑，不覆盖阻塞的存储调用。
  ceph::mutex lock = ceph::make_mutex("RGWAsyncRadosRequest::lock");

protected:
  // 子类在工作线程执行具体操作并返回供协程读取的状态。
  virtual int _send_request(const DoutPrefixProvider *dpp) = 0;
public:
  // 接收发起栈创建的通知器，尚未向线程池提交。
  RGWAsyncRadosRequest(RGWCoroutine *_caller, RGWAioCompletionNotifier *_cn)
    : caller(_caller), notifier(_cn), retcode(0) {
  }
  // 析构时兜底释放未被回调或清理消耗的通知引用。
  ~RGWAsyncRadosRequest() override {
    // 已通知的请求会清空指针，不能再次归还。
    if (notifier) {
      notifier->put();
    }
  }

  // 先完成存储操作，再向仍有兴趣的协程报告结果。
  void send_request(const DoutPrefixProvider *dpp) {
    // 临时持有自身，防止通知触发的清理提前销毁请求。
    get();
    // 在锁外执行可能阻塞的操作，允许等待方同时撤销通知。
    retcode = _send_request(dpp);
    {
      // 和清理方争用同一把锁，决定由哪一方消耗通知引用。
      std::lock_guard l{lock};
      // 若等待方已退出，保留结果但跳过回调。
      if (notifier) {
        // 回调自行归还通知引用，随后清空指针防止重复消费。
        notifier->cb(); // drops its own ref
        notifier = nullptr;
      }
    }
    // 退出临界区再归还临时引用，避免析构仍持锁的对象。
    put();
  }

  // Complete immediately with a specific rc without sending any request.
  // 停机拒收时直接发布指定错误，不经过排队和存储调用。
  void complete_immediate(int rc) {
    // 即时回调也可能使协程释放请求，先保护自身。
    get();
    // 先写入取消原因，恢复后的协程才能取得正确状态。
    retcode = rc;
    {
      // 与正常完成共用解绑互斥规则。
      std::lock_guard l{lock};
      // 通知仍有效时才发出本次完成事件。
      if (notifier) {
        notifier->cb(); // drops its own ref
        notifier = nullptr;
      }
    }
    // 回调结束且锁已释放，可以归还保护引用。
    put();
  }

  // 等待方从请求取回执行结果，队列的接收状态不存于此处。
  int get_ret_status() { return retcode; }

  // 撤销未发出的通知并放下调用方引用，不中断已提交的存储操作。
  void finish() {
    {
      // 若工作线程正在回调，等待其清空指针后再检查。
      std::lock_guard l{lock};
      // 只有提前解绑的一方才需要代替回调释放通知器。
      if (notifier) {
        // we won't call notifier->cb() to drop its ref, so drop it here
        notifier->put();
        notifier = nullptr;
      }
    }
    // 协程侧只应结束一次，队列引用由工作线程另行释放。
    put();
  }
};


// 为阻塞式网关请求提供限流、排队和工作线程执行入口。
class RGWAsyncRadosProcessor {
  // 线程池锁保护待取队列，每个槽位持有一个请求引用。
  std::deque<RGWAsyncRadosRequest *> m_req_queue;
  // 提交者与停机线程共享的标志，读取本身不预留队列位置。
  std::atomic<bool> going_down = { false };
protected:
  // 创建线程池并向工作项提供网关运行上下文。
  CephContext *cct;
  // 负责串行取出队首并在锁外并发执行请求。
  ThreadPool m_tp;
  // 按请求个数限制已获准排队及执行的工作量。
  Throttle req_throttle;

  // 将线程池的队列钩子接到处理器持有的请求队列。
  struct RGWWQ : public DoutPrefixProvider, public ThreadPool::WorkQueue<RGWAsyncRadosRequest> {
    // 借用外层处理器，取队列、限流器及运行上下文。
    RGWAsyncRadosProcessor *processor;
    // 把工作超时和强制退出超时传给所属线程池。
    RGWWQ(RGWAsyncRadosProcessor *p,
	  ceph::timespan timeout, ceph::timespan suicide_timeout,
	  ThreadPool *tp)
      : ThreadPool::WorkQueue<RGWAsyncRadosRequest>("RGWWQ", timeout, suicide_timeout, tp), processor(p) {}

    // 仅在接收请求时取得额外引用，返回假表示拒绝。
    bool _enqueue(RGWAsyncRadosRequest *req) override;
    // 不支持按指针撤回排队项，调用此重载会终止进程。
    void _dequeue(RGWAsyncRadosRequest *req) override {
      ceph_abort();
    }
    // 排空时检查是否仍有请求等候领取。
    bool _empty() override;
    // 交出队首引用，空队列返回空指针。
    RGWAsyncRadosRequest *_dequeue() override;
    using ThreadPool::WorkQueue<RGWAsyncRadosRequest>::_process;
    // 执行领取的请求并归还一个限流名额。
    void _process(RGWAsyncRadosRequest *req, ThreadPool::TPHandle& handle) override;
    void _dump_queue();
    // 清理只验证已排空，不能代替正常的停机等待。
    void _clear() override {
      ceph_assert(processor->m_req_queue.empty());
    }

  CephContext *get_cct() const { return processor->cct; }
  unsigned get_subsys() const { return ceph_subsys_rgw; }
  std::ostream& gen_prefix(std::ostream& out) const { return out << "rgw async rados processor: ";}

  // 作为成员随处理器注册到线程池，并在池销毁前撤销注册。
  } req_wq;

public:
  // 用线程数确定并发规模和允许的在途请求数。
  RGWAsyncRadosProcessor(CephContext *_cct, int num_threads);
  // 析构函数未主动调用停机流程，所有者需安排停止时机。
  ~RGWAsyncRadosProcessor() {}
  // 启动处理已注册工作队列的线程。
  void start();
  // 拒绝新工作并等待已接收的工作排空。
  void stop();
  // 请求返回后放下队列持有的引用。
  void handle_request(const DoutPrefixProvider *dpp, RGWAsyncRadosRequest *req);
  // 提交可能因限流等待，结果通过请求的通知器取得。
  void queue(RGWAsyncRadosRequest *req);

  // 返回当前停机标志，后续入队仍需复查。
  bool is_going_down() {
    return going_down;
  }

};

// 只需返回状态码的后台任务按参数类型特化执行逻辑。
template <class P>
class RGWSimpleWriteOnlyAsyncCR : public RGWSimpleCoroutine {
  // 将特化操作调度到工作线程的处理器。
  RGWAsyncRadosProcessor *async_rados;
  // 供请求调用用户或桶等驱动接口的存储入口。
  rgw::sal::RadosStore* store;

  // 在创建请求前保留调用参数的副本。
  P params;
  // 构造时传入的日志上下文，发送时另有同名形参。
  const DoutPrefixProvider *dpp;

  // 将参数从协程复制到可独立存活的工作项。
  class Request : public RGWAsyncRadosRequest {
    // 特化实现借此访问具体服务。
    rgw::sal::RadosStore* store;
    // 工作线程使用的参数副本，其中的指针仍按原类型管理。
    P params;
    // 保存创建工作项时的日志上下文指针。
    const DoutPrefixProvider *dpp;
  protected:
    // 用户创建、生命周期配置等操作分别提供特化实现。
    int _send_request(const DoutPrefixProvider *dpp) override;
  public:
    // 绑定通知器和执行所需参数，由外层保存请求初始引用。
    Request(RGWCoroutine *caller,
            RGWAioCompletionNotifier *cn,
            rgw::sal::RadosStore* store,
            const P& _params,
            const DoutPrefixProvider *dpp) : RGWAsyncRadosRequest(caller, cn),
                                store(store),
                                params(_params),
                                dpp(dpp) {}
  // 未发送或已清理时为空，供析构判断是否还需解绑。
  } *req{nullptr};

 public:
  // 保存参数到协程，真正排队发生在发送阶段。
  RGWSimpleWriteOnlyAsyncCR(RGWAsyncRadosProcessor *_async_rados,
			    rgw::sal::RadosStore* _store,
			    const P& _params,
                            const DoutPrefixProvider *_dpp) : RGWSimpleCoroutine(_store->ctx()),
                                                async_rados(_async_rados),
                                                store(_store),
				                params(_params),
                                                dpp(_dpp) {}

  // 提前销毁协程时也要放弃等待中的通知。
  ~RGWSimpleWriteOnlyAsyncCR() override {
    request_cleanup();
  }
  // 仅清理仍由本协程持有的请求。
  void request_cleanup() override {
    // 空指针表示未创建请求或已由框架清理。
    if (req) {
      // 解除通知并归还初始引用，随后清空本地指针。
      req->finish();
      req = NULL;
    }
  }

  // 为这次写操作建立独立工作项和完成事件。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 将参数复制给请求，栈通知器负责恢复本协程。
    req = new Request(this,
                      stack->create_completion_notifier(),
                      store,
                      params,
                      dpp);

    // 提交后返回零进入等待，写操作仍可能失败。
    async_rados->queue(req);
    return 0;
  }
  // 透传特化写操作的结果，不额外复制业务数据。
  int request_complete() override {
    return req->get_ret_status();
  }
};


// 需要返回业务数据时，协程和后台请求共享同一结果对象。
template <class P, class R>
class RGWSimpleAsyncCR : public RGWSimpleCoroutine {
  // 接收有返回数据的后台查询。
  RGWAsyncRadosProcessor *async_rados;
  // 为查询提供用户、桶或同步策略服务。
  rgw::sal::RadosStore* store;

  // 保存创建查询所需的输入参数。
  P params;
  // 调用者可在成功完成后从共享对象取得结果。
  std::shared_ptr<R> result;
  // 保留调用方提供的日志上下文。
  const DoutPrefixProvider *dpp;

  // 工作项单独持有输入副本和结果引用，允许协程提前退出。
  class Request : public RGWAsyncRadosRequest {
    // 特化查询通过此指针调用存储服务。
    rgw::sal::RadosStore* store;
    // 查询所用的参数不依赖外层参数变量继续存在。
    P params;
    // 工作线程填充结果期间保持输出对象存活。
    std::shared_ptr<R> result;
    // 创建请求时传入的上下文，不拥有其生命期。
    const DoutPrefixProvider *dpp;
  protected:
    // 各参数与结果类型组合负责填充结果并返回状态。
    int _send_request(const DoutPrefixProvider *dpp) override;
  public:
    // 复制输入和共享指针，避免复制整个结果对象。
    Request(const DoutPrefixProvider *dpp,
            RGWCoroutine *caller,
            RGWAioCompletionNotifier *cn,
            rgw::sal::RadosStore* _store,
            const P& _params,
            std::shared_ptr<R>& _result,
            const DoutPrefixProvider *_dpp) : RGWAsyncRadosRequest(caller, cn),
                                           store(_store),
                                           params(_params),
                                           result(_result),
                                           dpp(_dpp) {}
  // 指向当前查询，完成清理后不再访问。
  } *req{nullptr};

 public:
  // 从调用方取得输出对象的共享所有权。
  RGWSimpleAsyncCR(RGWAsyncRadosProcessor *_async_rados,
                   rgw::sal::RadosStore* _store,
                   const P& _params,
                   std::shared_ptr<R>& _result,
                   const DoutPrefixProvider *_dpp) : RGWSimpleCoroutine(_store->ctx()),
                                                  async_rados(_async_rados),
                                                  store(_store),
                                                  params(_params),
                                                  result(_result),
                                                  dpp(_dpp) {}

  // 析构时兼顾查询尚未返回的情况。
  ~RGWSimpleAsyncCR() override {
    request_cleanup();
  }
  // 释放查询引用，结果对象仍可由调用者继续持有。
  void request_cleanup() override {
    // 重复进入时跳过已经清理的请求。
    if (req) {
      // 在忘记请求地址前撤销尚未发送的通知。
      req->finish();
      req = NULL;
    }
  }

  // 建立携带共享输出区的查询请求。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 将当前栈的完成事件和结果对象交给同一工作项。
    req = new Request(dpp,
                      this,
                      stack->create_completion_notifier(),
                      store,
                      params,
                      result,
                      dpp);

    // 等待方以通知为准，入队返回时不能读取结果。
    async_rados->queue(req);
    return 0;
  }
  // 先报告查询状态，调用方据此决定是否使用共享结果。
  int request_complete() override {
    return req->get_ret_status();
  }
};

// 把自带输入与输出的动作交给工作线程执行。
class RGWGenericAsyncCR : public RGWSimpleCoroutine {
  // 动作共用后台请求队列和限流额度。
  RGWAsyncRadosProcessor *async_rados;
  // 当前动作从自身取得依赖，构造和发送路径未使用此成员。
  rgw::sal::RadosStore* store;


public:
  // 具体动作负责保存执行所需状态并实现同步调用。
  class Action {
  public:
    // 允许通过动作基类释放派生对象。
    virtual ~Action() {}
    // 返回值作为等待协程的操作状态。
    virtual int operate() = 0;
  };

private:
  // 协程持有动作，创建请求时再共享给工作线程。
  std::shared_ptr<Action> action;

  // 将任意动作接入通用请求的完成通知机制。
  class Request : public RGWAsyncRadosRequest {
    // 保持动作存活到最后一个持有者释放。
    std::shared_ptr<Action> action;
  protected:
    // 在工作线程执行动作，空动作按成功处理。
    int _send_request(const DoutPrefixProvider *dpp) override {
      // 没有动作时无需任何存储调用。
      if (!action) {
	return 0;
      }
      // 原样转交动作结果，基类负责发布完成事件。
      return action->operate();
    }
  public:
    // 共享同一动作实例，使调用者能读取动作内保存的输出。
    Request(const DoutPrefixProvider *dpp,
            RGWCoroutine *caller,
            RGWAioCompletionNotifier *cn,
            std::shared_ptr<Action>& _action) : RGWAsyncRadosRequest(caller, cn),
                                           action(_action) {}
  // 持有本次提交的请求，清理后恢复为空。
  } *req{nullptr};

 public:
  // 直接接受通过基类指针传入的动作。
  RGWGenericAsyncCR(CephContext *_cct,
		    RGWAsyncRadosProcessor *_async_rados,
		    std::shared_ptr<Action>& _action) : RGWSimpleCoroutine(_cct),
                                                  async_rados(_async_rados),
                                                  action(_action) {}
  // 接受具体动作类型，共享转换后仍指向原实例。
  template<typename T>
  RGWGenericAsyncCR(CephContext *_cct,
		    RGWAsyncRadosProcessor *_async_rados,
		    std::shared_ptr<T>& _action) : RGWSimpleCoroutine(_cct),
                                                  async_rados(_async_rados),
                                                  action(std::static_pointer_cast<Action>(_action)) {}

  // 协程提前退出时解除请求通知。
  ~RGWGenericAsyncCR() override {
    request_cleanup();
  }
  // 清理工作项的协程引用，不强制终止动作。
  void request_cleanup() override {
    // 仅在请求仍与本协程关联时执行解绑。
    if (req) {
      // 先结束等待关系再清空指针，避免重复释放。
      req->finish();
      req = NULL;
    }
  }

  // 将动作和当前协程栈的通知器一起交给请求。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 新请求共享动作，不复制派生类的业务状态。
    req = new Request(dpp, this,
                      stack->create_completion_notifier(),
                      action);

    // 工作线程负责执行，当前返回值只让框架进入等待。
    async_rados->queue(req);
    return 0;
  }
  // 从工作项取得动作执行结果或停机取消码。
  int request_complete() override {
    return req->get_ret_status();
  }
};


// 通过系统对象服务读取内部状态，结果保留在请求中等待解码。
class RGWAsyncGetSystemObj : public RGWAsyncRadosRequest {
  // 记录发起方上下文，工作线程另传执行上下文。
  const DoutPrefixProvider *dpp;
  // 读取系统对象的服务入口，由外部保证存活。
  RGWSI_SysObj* svc_sysobj;
  // 复制目标池、对象名和定位信息。
  rgw_raw_obj obj;
  // 关闭时不要求服务输出扩展属性。
  const bool want_attrs;
  // 请求属性时决定是否保留原始属性集合。
  const bool raw_attrs;
protected:
  // 同步读取正文及可选属性，缺失错误由调用协程解释。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 复制可选版本跟踪器，避免异步读直接改写原变量。
  RGWAsyncGetSystemObj(const DoutPrefixProvider *dpp, 
                       RGWCoroutine *caller, RGWAioCompletionNotifier *cn, RGWSI_SysObj *_svc,
                       RGWObjVersionTracker *_objv_tracker, const rgw_raw_obj& _obj,
                       bool want_attrs, bool raw_attrs);

  // 保存服务返回的编码正文，空正文由上层决定如何处理。
  bufferlist bl;
  // 仅请求属性时作为读取输出。
  std::map<std::string, bufferlist> attrs;
  // 请求私有的版本状态，成功后由调用方按需复制回去。
  RGWObjVersionTracker objv_tracker;
};

// 通过系统对象写接口持久化已编码的内部数据。
class RGWAsyncPutSystemObj : public RGWAsyncRadosRequest {
  // 借用发起方的日志上下文。
  const DoutPrefixProvider *dpp;
  // 执行正文写入的系统对象服务。
  RGWSI_SysObj *svc;
  // 待更新的原始对象地址。
  rgw_raw_obj obj;
  // 为真时请求独占创建，防止覆盖已有对象。
  bool exclusive;
  // 请求持有编码结果直至写入返回。
  bufferlist bl;

protected:
  // 将正文和版本条件一并交给系统对象写操作。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 接收正文缓冲区并保存排队所需的对象信息。
  RGWAsyncPutSystemObj(const DoutPrefixProvider *dpp, RGWCoroutine *caller, 
                       RGWAioCompletionNotifier *cn, RGWSI_SysObj *_svc,
                       RGWObjVersionTracker *_objv_tracker, const rgw_raw_obj& _obj,
                       bool _exclusive, bufferlist _bl);

  // 随请求保留写操作使用的版本副本。
  RGWObjVersionTracker objv_tracker;
};

// 用系统对象属性接口单独更新扩展属性。
class RGWAsyncPutSystemObjAttrs : public RGWAsyncRadosRequest {
  // 保存构造请求时的日志来源。
  const DoutPrefixProvider *dpp;
  // 属性操作由此服务构造并执行。
  RGWSI_SysObj *svc;
  // 指明属性依附的池和对象。
  rgw_raw_obj obj;
  // 移入请求的属性名与二进制值集合。
  std::map<std::string, bufferlist> attrs;
  // 将独占选项传给服务的写操作构造器。
  bool exclusive;

protected:
  // 提交属性表，不调用正文写接口。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 取得属性集合并复制可选的版本条件。
  RGWAsyncPutSystemObjAttrs(const DoutPrefixProvider *dpp, RGWCoroutine *caller, RGWAioCompletionNotifier *cn, RGWSI_SysObj *_svc,
			    RGWObjVersionTracker *_objv_tracker, const rgw_raw_obj& _obj,
			    std::map<std::string, bufferlist> _attrs, bool exclusive);

  // 供属性写操作使用的独立跟踪器。
  RGWObjVersionTracker objv_tracker;
};

// 直接异步读取原始对象，完成后将正文解码为指定类型。
template <class T>
class RGWSimpleRadosReadCR : public RGWSimpleCoroutine {
  // 构造时的日志上下文，实际发送使用框架传入的参数。
  const DoutPrefixProvider* dpp;
  // 负责把原始地址转换成可提交操作的对象引用。
  rgw::sal::RadosStore* store;
  // 跨挂起点保存待解码的对象地址。
  rgw_raw_obj obj;
  // 完成函数直接解引用该成员，调用者应提供有效输出位置。
  T* result;
  /// on ENOENT, call handle_data() with an empty object instead of failing
  // 控制是否允许把对象缺失解释为默认值。
  const bool empty_on_enoent;
  // 可选的版本输入输出，需在异步读取期间有效。
  RGWObjVersionTracker* objv_tracker;

  // 预留的内部结果值，构造函数内的同名形参遮蔽了结果指针成员。
  T val;
  // 保持读取目标和池上下文直到请求结束。
  rgw_rados_ref ref;
  // 接收完整编码数据，等待完成后再遍历。
  ceph::buffer::list bl;
  // 连接底层完成对象和等待中的协程栈。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 默认允许缺失对象，以便同步状态首次读取时从空值开始。
  RGWSimpleRadosReadCR(const DoutPrefixProvider* dpp,
		       rgw::sal::RadosStore* store,
		       const rgw_raw_obj& obj,
		       T* result, bool empty_on_enoent = true,
		       RGWObjVersionTracker* objv_tracker = nullptr)
    : RGWSimpleCoroutine(store->ctx()), dpp(dpp), store(store),
      obj(obj), result(result), empty_on_enoent(empty_on_enoent),
      objv_tracker(objv_tracker) {
    // 此处赋值只改变同名形参，传空指针不会改写成员中的空值。
    if (!result) {
      result = &val;
    }
  }

  // 将可选版本操作和正文读取合并为一次异步请求。
  int send_request(const DoutPrefixProvider *dpp) {
    // 打开原始对象对应的池并设置路由信息。
    int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
    // 定位失败直接报告发送错误，无需等待完成事件。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret="
			 << r << dendl;
      return r;
    }

    set_status() << "sending request";

    librados::ObjectReadOperation op;
    // 指定跟踪器时把版本读取或校验放入同一操作。
    if (objv_tracker) {
      objv_tracker->prepare_op_for_read(&op);
    }

    // 从字节偏移零开始请求整个对象。
    op.read(0, -1, &bl, nullptr);

    // 在提交前关联协程栈，确保快速完成也有通知接收方。
    cn = stack->create_completion_notifier();
    // 返回提交状态，正文尚不能在此处解码。
    return ref.ioctx.aio_operate(ref.obj.oid, cn->completion(), &op, nullptr);
  }

  // 区分允许缺失、已有空对象、编码正文和读取错误。
  int request_complete() {
    // 先从完成对象取得存储端返回值。
    int ret = cn->completion()->get_return_value();
    set_status() << "request complete; ret=" << ret;

    // 只有明确允许缺失时才把不存在转换为默认对象。
    if (ret == -ENOENT && empty_on_enoent) {
      *result = T();
    } else {
      // 其他读错误直接返回，不调用数据消费钩子。
      if (ret < 0) {
	return ret;
      }
      try {
	// 从返回缓冲区起点检查是否确有编码数据。
	auto iter = bl.cbegin();
	// 加锁可能先创建空对象，即使不允许缺失也接受成功的空读。
	if (iter.end()) {
	  // allow successful reads with empty buffers. ReadSyncStatus coroutines
	  // depend on this to be able to read without locking, because the
	  // cls lock from InitSyncStatus will create an empty object if it didn't
	  // exist
	  *result = T();
	} else {
	  // 非空正文必须能按调用方指定的类型解码。
	  decode(*result, iter);
	}
      // 损坏的编码转换为输入输出错误，不交付部分结果。
      } catch (buffer::error& err) {
	return -EIO;
      }
    }

    // 默认构造和正常解码的结果共用后处理入口。
    return handle_data(*result);
  }

  // 派生类可在此消费结果，默认无需额外操作。
  virtual int handle_data(T& data) {
    return 0;
  }
};

// 单独读取扩展属性，调用方可选择原始集合或网关前缀过滤。
class RGWSimpleRadosReadAttrsCR : public RGWSimpleCoroutine {
  // 保存发起读取时的上下文指针。
  const DoutPrefixProvider* dpp;
  // 解析属性所依附的原始对象。
  rgw::sal::RadosStore* const store;

  // 异步操作期间保持目标地址不变。
  const rgw_raw_obj obj;
  // 可选输出表，直接接收原始值时必须跨请求存活。
  std::map<std::string, bufferlist>* const pattrs;
  // 为真时跳过网关前缀过滤。
  const bool raw_attrs;
  // 可选跟踪器把版本条件附加到读取中。
  RGWObjVersionTracker* const objv_tracker;

  // 保存属性查询使用的池上下文和对象名。
  rgw_rados_ref ref;
  // 不能直接写到输出表时暂存未过滤的属性。
  std::map<std::string, bufferlist> unfiltered_attrs;
  // 完成事件到达后才能读取属性和最终状态。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 接管对象地址，借用输出表和版本跟踪器。
  RGWSimpleRadosReadAttrsCR(const DoutPrefixProvider* dpp,
			    rgw::sal::RadosStore* store,
                            rgw_raw_obj obj,
			    std::map<std::string, bufferlist>* pattrs,
                            bool raw_attrs,
			    RGWObjVersionTracker* objv_tracker = nullptr)
    : RGWSimpleCoroutine(store->ctx()), dpp(dpp), store(store),
      obj(std::move(obj)), pattrs(pattrs), raw_attrs(raw_attrs),
      objv_tracker(objv_tracker) {}

  // 提交属性读取，按输出要求选择接收缓冲区。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 根据前缀筛选所需属性并返回底层结果。
  int request_complete() override;
};

// 把同步状态等结构编码成原始对象正文并整对象写入。
template <class T>
class RGWSimpleRadosWriteCR : public RGWSimpleCoroutine {
  // 保存构造时的日志来源，发送阶段另传上下文。
  const DoutPrefixProvider* dpp;
  // 通过驱动取得原始对象引用。
  rgw::sal::RadosStore* const store;
  // 指定整段正文要替换的目标。
  rgw_raw_obj obj;
  // 可选版本跟踪器在成功完成后才应用写入结果。
  RGWObjVersionTracker* objv_tracker;
  // 开启时在写正文之前要求对象尚不存在。
  bool exclusive;

  // 构造阶段生成的编码正文，保留到提交完成。
  bufferlist bl;
  // 保存此次写入的目标与路由上下文。
  rgw_rados_ref ref;
  // 当前整对象写路径不使用这张属性表。
  std::map<std::string, bufferlist> unfiltered_attrs;
  // 协程从通知器的完成对象读取写入结果。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;


public:
  // 固定数据快照和写入条件，默认允许覆盖。
  RGWSimpleRadosWriteCR(const DoutPrefixProvider* dpp,
			rgw::sal::RadosStore* const store,
			rgw_raw_obj obj, const T& data,
			RGWObjVersionTracker* objv_tracker = nullptr,
			bool exclusive = false)
    : RGWSimpleCoroutine(store->ctx()), dpp(dpp), store(store),
      obj(std::move(obj)), objv_tracker(objv_tracker), exclusive(exclusive) {
    // 在排队前编码，之后调用者可修改原结构。
    encode(data, bl);
  }

  // 在同一个对象操作中组合创建条件、版本约束和正文替换。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 解析写入位置后才有可用的池上下文。
    int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
    // 定位错误直接结束发送阶段。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret="
			 << r << dendl;
      return r;
    }

    set_status() << "sending request";

    librados::ObjectWriteOperation op;
    // 独占模式下已有对象会使本次写入失败。
    if (exclusive) {
      op.create(true);
    }
    // 有跟踪器才准备版本比较和写版本操作。
    if (objv_tracker) {
      objv_tracker->prepare_op_for_write(&op);
    }
    // 替换整个编码正文，旧内容超出新长度的部分不会保留。
    op.write_full(bl);

    // 把本次提交和协程栈上的完成事件关联起来。
    cn = stack->create_completion_notifier();
    // 此处返回成功仅表示已提交，不能提前推进版本。
    return ref.ioctx.aio_operate(ref.obj.oid, cn->completion(), &op);
  }

  // 写入成功后才更新调用者持有的版本状态。
  int request_complete() override {
    // 从异步完成对象获取最终写入状态。
    int ret = cn->completion()->get_return_value();
    set_status() << "request complete; ret=" << ret;
    // 失败时保留原版本供调用者重新读取或处理冲突。
    if (ret >= 0 && objv_tracker) {
      // 将此次写版本应用到后续读写所用的跟踪器。
      objv_tracker->apply_write();
    }
    return ret;
  }
};

// 在单个原始对象上批量设置非空扩展属性，不改正文。
class RGWSimpleRadosWriteAttrsCR : public RGWSimpleCoroutine {
  // 记录属性写入的发起上下文。
  const DoutPrefixProvider* dpp;
  // 负责定位属性所属的存储对象。
  rgw::sal::RadosStore* const store;
  // 可选版本约束本批属性的写入。
  RGWObjVersionTracker* objv_tracker;
  // 按值保留原始对象标识。
  rgw_raw_obj obj;
  // 待写入的属性集合，空缓冲区会被跳过。
  std::map<std::string, bufferlist> attrs;
  // 即使没有有效属性也可能要求独占创建。
  bool exclusive;

  // 跨异步写入保存对象引用。
  rgw_rados_ref ref;
  // 真实提交与空操作共用的完成通知入口。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;


public:
  // 取得属性表所有权，借用可选版本状态。
  RGWSimpleRadosWriteAttrsCR(const DoutPrefixProvider* dpp,
			     rgw::sal::RadosStore* const store,
                             rgw_raw_obj obj,
                             std::map<std::string, bufferlist> attrs,
                             RGWObjVersionTracker* objv_tracker = nullptr,
                             bool exclusive = false)
			     : RGWSimpleCoroutine(store->ctx()), dpp(dpp),
			       store(store), objv_tracker(objv_tracker),
			       obj(std::move(obj)), attrs(std::move(attrs)),
			       exclusive(exclusive) {}

  // 先组合全部子操作，再判断是否需要访问存储端。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 打开目标池并解析属性写入对象。
    int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
    // 定位失败时没有可提交的属性操作。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed to get ref for (" << obj << ") ret="
			 << r << dendl;
      return r;
    }

    set_status() << "sending request";

    librados::ObjectWriteOperation op;
    // 要求独占创建时，创建本身就算一项操作。
    if (exclusive) {
      op.create(true);
    }
    // 版本操作也计入最后判断是否为空的操作数。
    if (objv_tracker) {
      objv_tracker->prepare_op_for_write(&op);
    }

    // 按属性名依次组装本批写操作。
    for (const auto& [name, bl] : attrs) {
      // 空值会跳过，不能用来删除已有属性。
      if (!bl.length())
	continue;
      // 将非空二进制值绑定到对应属性名。
      op.setxattr(name.c_str(), bl);
    }

    // 即使没有子操作也要准备通知器，框架仍会等待完成。
    cn = stack->create_completion_notifier();
    // 仅当创建、版本和属性操作全部为空才走本地完成。
    if (!op.size()) {
      // 主动触发回调，避免等待永远不会提交的异步请求。
      cn->cb();
      return 0;
    }

    // 有实际工作时由存储端的完成回调唤醒协程。
    return ref.ioctx.aio_operate(ref.obj.oid, cn->completion(), &op);
  }

  // 统一检查完成值，按结果更新版本状态。
  int request_complete() override {
    // 读取本次属性操作的返回值。
    int ret = cn->completion()->get_return_value();
    set_status() << "request complete; ret=" << ret;
    // 只在操作成功且提供了跟踪器时应用写版本。
    if (ret >= 0 && objv_tracker) {
      objv_tracker->apply_write();
    }
    return ret;
  }
};

// 把一批键值设置到同一对象的 OMAP 中。
class RGWRadosSetOmapKeysCR : public RGWSimpleCoroutine {
  // 解析目标对象所在的存储池。
  rgw::sal::RadosStore* store;
  // 持有整批副本，允许生产者立即复用原映射。
  std::map<std::string, bufferlist> entries;

  // 保存提交 OMAP 写操作的上下文。
  rgw_rados_ref ref;

  // 指向这一批键共同所属的原始对象。
  rgw_raw_obj obj;

  // 通知上层本批设置的执行结果。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 构造时复制输入表，不要求其在异步期间保持不变。
  RGWRadosSetOmapKeysCR(rgw::sal::RadosStore* _store,
		      const rgw_raw_obj& _obj,
		      std::map<std::string, bufferlist>& _entries);

  // 提交一次批量设置操作。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 返回整批写入的完成码。
  int request_complete() override;
};

// 按键分页读取 OMAP，适合只需要名字的同步清单。
class RGWRadosGetOmapKeysCR : public RGWSimpleCoroutine {
 public:
  // 将异步输出和对象引用放在同一个共享结果中。
  struct Result {
    // 读取期间保持目标池与对象上下文有效。
    rgw_rados_ref ref;
    // 当前页按键排序，末键可作为下一次查询的起点。
    std::set<std::string> entries;
    // 由存储端指出本页之后是否还有键。
    bool more = false;
  };
  // 查询者与通知器分别持有结果，避免迟到回调写入失效内存。
  using ResultPtr = std::shared_ptr<Result>;

  // 调用者提供已分配的结果对象及分页边界。
  RGWRadosGetOmapKeysCR(rgw::sal::RadosStore* _store, const rgw_raw_obj& _obj,
                        const std::string& _marker, int _max_entries,
                        ResultPtr result);

  // 从游标之后开始提交列键操作。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 先判定读页是否成功，再消费键集合。
  int request_complete() override;

 private:
  // 提供按原始地址打开对象的驱动。
  rgw::sal::RadosStore* store;
  // 确定所列键属于哪一个对象。
  rgw_raw_obj obj;
  // 上一页最后的键，起始页可从空串开始。
  std::string marker;
  // 本页请求的最大键数，单位为条。
  int max_entries;
  // 保存通知回调将要写入的页面。
  ResultPtr result;
  // 将共享页面和完成事件一起交给协程框架。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
};

// 分页取得 OMAP 键及其对应数据，供同步错误记录等查询使用。
class RGWRadosGetOmapValsCR : public RGWSimpleCoroutine {
 public:
  // 聚合一页结果，异步读直接回填其成员。
  struct Result {
    // 在结果存活期间保留目标引用。
    rgw_rados_ref ref;
    // 当前页中每个键对应的原始二进制值。
    std::map<std::string, bufferlist> entries;
    // 独立标记后续是否还有记录，不能只按本页长度推断。
    bool more = false;
  };
  // 调用者可在查询协程结束后继续持有该页。
  using ResultPtr = std::shared_ptr<Result>;

  // 保存分页起点和上限，结果指针必须非空。
  RGWRadosGetOmapValsCR(rgw::sal::RadosStore* _store, const rgw_raw_obj& _obj,
                        const std::string& _marker, int _max_entries,
                        ResultPtr result);

  // 提交同时读取键和值的请求。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 返回页面读取状态，输出留在共享结果中。
  int request_complete() override;

 private:
  // 取得执行分页操作的存储连接。
  rgw::sal::RadosStore* store;
  // 保存被分页读取的对象标识。
  rgw_raw_obj obj;
  // 从此键之后继续，避免重复读取页尾。
  std::string marker;
  // 单次最多请求的键值对数。
  int max_entries;
  // 共享映射和续页标志的存储空间。
  ResultPtr result;
  // 通知器持有结果直至异步读取完成。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
};

// 按给定集合删除 OMAP 中的部分记录。
class RGWRadosRemoveOmapKeysCR : public RGWSimpleCoroutine {
  // 提供待清理对象的路由信息。
  rgw::sal::RadosStore* store;

  // 保存本次批量删键使用的对象引用。
  rgw_rados_ref ref;

  // 按键去重后的删除清单。
  std::set<std::string> keys;

  // 承载这些键的对象本身不会被移除。
  rgw_raw_obj obj;

  // 用于等待整组删键操作完成。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 在提交前复制待删清单。
  RGWRadosRemoveOmapKeysCR(rgw::sal::RadosStore* _store,
		      const rgw_raw_obj& _obj,
		      const std::set<std::string>& _keys);

  // 将键集合交给单对象删除操作。
  int send_request(const DoutPrefixProvider *dpp) override;

  // 反馈本批删除的最终结果。
  int request_complete() override;
};

// 从原始地址打开池并删除对象，可附带版本约束。
class RGWRadosRemoveCR : public RGWSimpleCoroutine {
  // 获取打开目标池所需的集群句柄。
  rgw::sal::RadosStore* store;
  // 独立保存池和本对象的定位键。
  librados::IoCtx ioctx;
  // 给出池、对象名和定位信息。
  const rgw_raw_obj obj;
  // 提供时阻止未通过版本校验的移除。
  RGWObjVersionTracker* objv_tracker;
  // 将删除结果送回当前协程栈。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 保存待删除地址，发送阶段再初始化上下文。
  RGWRadosRemoveCR(rgw::sal::RadosStore* store, const rgw_raw_obj& obj,
                   RGWObjVersionTracker* objv_tracker = nullptr);

  // 组合可选版本检查与对象删除。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 返回存储端对移除操作的裁决。
  int request_complete() override;
};

// 复用已有池上下文删除对象，适用于已打开的旧索引分片。
class RGWRadosRemoveOidCR : public RGWSimpleCoroutine {
  // 从调用方接手已配置好路由的上下文。
  librados::IoCtx ioctx;
  // 独立保存对象名，避免依赖外部字符串视图。
  const std::string oid;
  // 可选跟踪器将版本条件加入删除操作。
  RGWObjVersionTracker* objv_tracker;
  // 保存本次异步移除的完成句柄。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 接管上下文并复制名称视图中的字节。
  RGWRadosRemoveOidCR(rgw::sal::RadosStore* store,
		      librados::IoCtx&& ioctx, std::string_view oid,
		      RGWObjVersionTracker* objv_tracker = nullptr);

  // 从完整对象引用中提取上下文及对象名。
  RGWRadosRemoveOidCR(rgw::sal::RadosStore* store,
		      rgw_rados_ref obj,
		      RGWObjVersionTracker* objv_tracker = nullptr);

  // 在既有上下文中直接提交删除。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 将缺失等结果留给上层决定是否忽略。
  int request_complete() override;
};

// 在指定对象上取得或续期一把具名排他锁。
class RGWSimpleRadosLockCR : public RGWSimpleCoroutine {
    // 保留处理器参数，当前实现直接向对象提交异步操作。
    RGWAsyncRadosProcessor *async_rados;
    // 解析承载锁的原始对象。
    rgw::sal::RadosStore* store;
    // 区分同一对象上的不同锁。
    std::string lock_name;
    // 同一持有者在续期和解锁时复用的凭据。
    std::string cookie;
    // 传给对象类的租期，单位为秒。
    uint32_t duration;

    // 竞争者须定位到同一对象和同名锁才会互斥。
    rgw_raw_obj obj;
    // 保存加锁请求所需的池上下文。
    rgw_rados_ref ref;
    // 完成值决定调用者能否认为本轮已取得锁。
    boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 保存一次加锁所需的身份、位置和租期。
  RGWSimpleRadosLockCR(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
		      const rgw_raw_obj& _obj,
          const std::string& _lock_name,
		      const std::string& _cookie,
		      uint32_t _duration);
  // 析构沿用清理钩子，远端释放由独立解锁操作负责。
  ~RGWSimpleRadosLockCR() override {
    request_cleanup();
  }
  // 直接异步路径没有后台请求引用需要清理。
  void request_cleanup() override;

  // 请求允许续期的排他锁。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 返回锁竞争或续期的实际结果。
  int request_complete() override;

  // 为连续租约生成一次凭据，后续各轮保持不变。
  static std::string gen_random_cookie(CephContext* cct) {
    // 传给生成器的容量包含字符串结束符。
    static constexpr std::size_t COOKIE_LEN = 16;
    char buf[COOKIE_LEN + 1];
    // 实际传入十六字节容量，生成器写入十五个随机字符和结束符。
    gen_rand_alphanumeric(cct, buf, sizeof(buf) - 1);
    return buf;
  }
};

// 按对象、锁名和持有凭据释放租约。
class RGWSimpleRadosUnlockCR : public RGWSimpleCoroutine {
  // 保留上层传入的处理器，实际解锁直接使用异步接口。
  RGWAsyncRadosProcessor *async_rados;
  // 通过存储驱动找到加锁所用对象。
  rgw::sal::RadosStore* store;
  // 必须与申请时指定的锁名相同。
  std::string lock_name;
  // 匹配本次持有者的凭据，避免释放其他持有者的租约。
  std::string cookie;

  // 锁所在的原始对象。
  rgw_raw_obj obj;
  // 为对象类解锁请求保留路由上下文。
  rgw_rados_ref ref;
  // 保存释放锁的异步完成状态。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 使用加锁时的地址和凭据构造释放请求。
  RGWSimpleRadosUnlockCR(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
		      const rgw_raw_obj& _obj, 
                      const std::string& _lock_name,
		      const std::string& _cookie);
  // 析构时执行本地清理，不会重复发送解锁。
  ~RGWSimpleRadosUnlockCR() override {
    request_cleanup();
  }
  // 此实现无需清理线程池工作项。
  void request_cleanup() override;

  // 提交携带凭据的对象类解锁操作。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 交回远端释放锁的结果。
  int request_complete() override;
};

// 默认每积累一百条输入就交给消费者。
#define OMAP_APPEND_MAX_ENTRIES_DEFAULT 100

// 分两步收集分片键，生产端按次数移交，消费端按不同键数写入。
class RGWOmapAppend : public RGWConsumerCR<std::string> {
  // 保存传入的处理器，批量写实际由子协程直接提交。
  RGWAsyncRadosProcessor *async_rados;
  // 创建批量设置键的子协程所需的存储入口。
  rgw::sal::RadosStore* store;

  // 本消费者只负责一个分片对象。
  rgw_raw_obj obj;

  // 生产者请求收尾后，消费端不再等待完整窗口。
  bool going_down;

  // 尚未转入消费队列的输入条数。
  int num_pending_entries;
  // 暂存原始输入，移交时整段拼接到消费链表。
  std::list<std::string> pending_entries;

  // 以键为索引合并重复项，每个键对应空值。
  std::map<std::string, bufferlist> entries;

  // 批次阈值以条为单位，生产和消费两侧统计口径不同。
  uint64_t window_size;
  // 累计接受的输入次数，包含重复键和未完成写入的键。
  uint64_t total_entries;
public:
  // 创建尚未收到输入的分片消费者。
  RGWOmapAppend(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
                const rgw_raw_obj& _obj,
                uint64_t _window_size = OMAP_APPEND_MAX_ENTRIES_DEFAULT);
  // 等待输入并串行提交本分片的批次。
  int operate(const DoutPrefixProvider *dpp) override;
  // 将暂存输入送到消费队列，不直接访问存储端。
  void flush_pending();
  // 消费者已结束时返回假，否则接收一个键。
  bool append(const std::string& s);
  // 发出收尾请求并返回当前是否尚未结束。
  bool finish();

  // 返回累计接收量，不能据此推算实际持久化键数。
  uint64_t get_total_entries() {
    return total_entries;
  }

  // 借用当前分片的目标地址，引用随消费者失效。
  const rgw_raw_obj& get_obj() {
    return obj;
  }
};

// 为每个分片运行独立消费者，分片选择由上游负责。
class RGWShardedOmapCRManager {
  // 创建分片消费者时沿用同一个异步处理器。
  RGWAsyncRadosProcessor *async_rados;
  // 所有分片共享存储驱动。
  rgw::sal::RadosStore* store;
  // 父协程负责派生并回收各分片子协程。
  RGWCoroutine *op;

  // 分片数量限定合法下标范围。
  int num_shards;

  // 下标对应分片号，管理器为每个消费者额外持有引用。
  std::vector<RGWOmapAppend *> shards;
public:
  // 按对象名前缀和分片号建立一组独立的追加目标。
  RGWShardedOmapCRManager(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store, RGWCoroutine *_op, int _num_shards, const rgw_pool& pool, const std::string& oid_prefix)
                      : async_rados(_async_rados),
		        store(_store), op(_op), num_shards(_num_shards) {
    // 预留指针槽位，随后按分片号顺序填入。
    shards.reserve(num_shards);
    // 从零开始为每个分片构造一个消费者。
    for (int i = 0; i < num_shards; ++i) {
      // 在给定池内用前缀加点号和分片号命名对象。
      RGWOmapAppend *shard = new RGWOmapAppend(
	async_rados, store, rgw_raw_obj(pool,
					fmt::format("{}.{}", oid_prefix, i)));
      // 增加管理器引用，子协程结束后仍可读取计数和状态。
      shard->get();
      // 顺序插入使分片号可以直接作为下标。
      shards.push_back(shard);
      // 交给父协程并发调度，不等待当前分片退出。
      op->spawn(shard, false);
    }
  }

  // 管理器析构只释放自身的引用，收尾请求由调用者另行发出。
  ~RGWShardedOmapCRManager() {
    // 逐个归还构造时为查询状态保留的引用。
    for (auto shard : shards) {
      shard->put();
    }
  }

  // 调用方须先选定合法分片号，此处不检查越界。
  bool append(const std::string& entry, int shard_id) {
    return shards[shard_id]->append(entry);
  }
  // 通知全部消费者收尾，汇总当下状态，不等待最后一批完成。
  bool finish() {
    bool success = true;
    // 即使某个分片失败也要继续通知其余分片。
    for (auto& append_op : shards) {
      // 已结束或已报错的分片使汇总结果为假。
      success &= (append_op->finish() && (!append_op->is_error()));
    }
    return success;
  }

  // 按分片读取接收次数，重复键也会计入。
  uint64_t get_total_entries(int shard_id) {
    return shards[shard_id]->get_total_entries();
  }
};

// 后台读取桶实例信息，将结果暂存在请求内。
class RGWAsyncGetBucketInstanceInfo : public RGWAsyncRadosRequest {
  // 既能按实例直接读取，也能通过桶控制器解析入口。
  rgw::sal::RadosStore* store;
  // 是否包含实例标识决定读取路径。
  rgw_bucket bucket;
  // 保留发起读取时的上下文。
  const DoutPrefixProvider *dpp;

protected:
  // 读取桶信息和扩展属性，失败返回底层错误。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 复制桶标识，异步返回时由外层移出结果。
  RGWAsyncGetBucketInstanceInfo(RGWCoroutine *caller, RGWAioCompletionNotifier *cn,
                                rgw::sal::RadosStore* _store, const rgw_bucket& bucket,
                                const DoutPrefixProvider *dpp)
    : RGWAsyncRadosRequest(caller, cn), store(_store), bucket(bucket), dpp(dpp) {}

  // 保存本次解析到的实例元数据。
  RGWBucketInfo bucket_info;
  // 接收与实例信息一起读取的属性表。
  std::map<std::string, bufferlist> attrs;
};

// 将桶实例元数据写入委托给工作线程。
class RGWAsyncPutBucketInstanceInfo : public RGWAsyncRadosRequest {
  // 提供实例写接口及其所需的桶控制器。
  rgw::sal::RadosStore* store;
  // 借用可更新的桶信息，调用方须保持它存活到写回结束。
  RGWBucketInfo& bucket_info;
  // 决定是否要求仅在实例不存在时写入。
  bool exclusive;
  // 交给实例写接口的修改时间。
  real_time mtime;
  // 借用待写属性指针，允许调用方传递不改属性的约定值。
  std::map<std::string, ceph::bufferlist>* attrs;
  // 保存本次写入的发起上下文。
  const DoutPrefixProvider *dpp;

protected:
  // 将实例写入状态直接报告给外层。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 复制写入选项，桶信息和属性仍由调用者持有。
  RGWAsyncPutBucketInstanceInfo(RGWCoroutine* caller,
				RGWAioCompletionNotifier* cn,
                                rgw::sal::RadosStore* store,
				RGWBucketInfo& bucket_info,
				bool exclusive,
				real_time mtime,
				std::map<std::string, ceph::bufferlist>* attrs,
                                const DoutPrefixProvider* dpp)
    : RGWAsyncRadosRequest(caller, cn), store(store), bucket_info(bucket_info),
      exclusive(exclusive), mtime(mtime), attrs(attrs), dpp(dpp) {}
};

// 通过工作线程读取桶信息，按需向调用方移交两个输出。
class RGWGetBucketInstanceInfoCR : public RGWSimpleCoroutine {
  // 为桶查询提供阻塞操作的执行线程。
  RGWAsyncRadosProcessor *async_rados;
  // 负责解析桶名或读取指定实例。
  rgw::sal::RadosStore* store;
  // 保存查询时给出的桶身份。
  rgw_bucket bucket;
  // 可选的实例信息输出位置。
  RGWBucketInfo *bucket_info;
  // 可选的属性表输出，允许仅刷新桶布局。
  std::map<std::string, bufferlist> *pattrs;
  // 调用方提供的日志上下文指针。
  const DoutPrefixProvider *dpp;

  // 请求持有两个中间结果，移交前需保留引用。
  RGWAsyncGetBucketInstanceInfo *req{nullptr};

public:
  // rgw_bucket constructor
  // 保存查询标识及调用者选择的输出位置。
  RGWGetBucketInstanceInfoCR(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
                             const rgw_bucket& _bucket, RGWBucketInfo *_bucket_info,
                             std::map<std::string, bufferlist> *_pattrs, const DoutPrefixProvider *dpp)
    : RGWSimpleCoroutine(_store->ctx()), async_rados(_async_rados), store(_store),
      bucket(_bucket), bucket_info(_bucket_info), pattrs(_pattrs), dpp(dpp) {}
  // 协程提前销毁也要解除等待关系。
  ~RGWGetBucketInstanceInfoCR() override {
    request_cleanup();
  }
  // 只释放仍与此查询关联的请求。
  void request_cleanup() override {
    // 正常清理已完成时析构无需重复解绑。
    if (req) {
      // 未送达的通知在此撤销，随后清空请求指针。
      req->finish();
      req = NULL;
    }
  }

  // 用当前协程栈注册桶查询的完成事件。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 创建请求时复制桶标识，输出暂存于工作项中。
    req = new RGWAsyncGetBucketInstanceInfo(this, stack->create_completion_notifier(), store, bucket, dpp);
    // 将实际查询交给线程池，当前协程等待通知。
    async_rados->queue(req);
    return 0;
  }
  // 先按需移出结果再返回状态，调用者须检查状态后再使用。
  int request_complete() override {
    // 未提供实例信息输出时不移交该部分。
    if (bucket_info) {
      *bucket_info = std::move(req->bucket_info);
    }
    // 属性输出独立可选，避免无需求时替换外部表。
    if (pattrs) {
      *pattrs = std::move(req->attrs);
    }
    // 移动结果不表示读取成功，仍以请求状态为准。
    return req->get_ret_status();
  }
};

// 让同步或日志清理协程异步更新桶实例元数据。
class RGWPutBucketInstanceInfoCR : public RGWSimpleCoroutine {
  // 承担阻塞式实例写入的工作队列。
  RGWAsyncRadosProcessor *async_rados;
  // 转交给实例请求的存储驱动。
  rgw::sal::RadosStore* store;
  // 需要跨异步写入保持有效的实例信息引用。
  RGWBucketInfo& bucket_info;
  // 为真时要求新建，更新已有布局时传假。
  bool exclusive;
  // 实例写接口使用的修改时间参数。
  real_time mtime;
  // 透传属性更新参数，协程不接管映射所有权。
  std::map<std::string, ceph::bufferlist>* attrs;
  // 记录创建协程时的日志上下文。
  const DoutPrefixProvider *dpp;

  // 跟踪本次写入，未发送及清理后为空。
  RGWAsyncPutBucketInstanceInfo* req = nullptr;

public:
  // rgw_bucket constructor
  // 固定写入条件，保留调用方提供的实例引用。
  RGWPutBucketInstanceInfoCR(RGWAsyncRadosProcessor *async_rados,
			     rgw::sal::RadosStore* store,
			     RGWBucketInfo& bucket_info,
			     bool exclusive,
			     real_time mtime,
			     std::map<std::string, ceph::bufferlist>* attrs,
                             const DoutPrefixProvider *dpp)
    : RGWSimpleCoroutine(store->ctx()), async_rados(async_rados), store(store),
      bucket_info(bucket_info), exclusive(exclusive),
      mtime(mtime), attrs(attrs), dpp(dpp) {}
  // 销毁写协程时释放尚未清理的请求。
  ~RGWPutBucketInstanceInfoCR() override {
    request_cleanup();
  }
  // 清理只解除通知关系，不撤销已发起的实例更新。
  void request_cleanup() override {
    // 排除尚未发送及已经结束的情况。
    if (req) {
      // 归还协程引用后标记为无请求。
      req->finish();
      req = nullptr;
    }
  }

  // 把桶信息和更新条件组织为一次后台写入。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 关联当前栈的通知器并转交借用的属性参数。
    req = new RGWAsyncPutBucketInstanceInfo(this,
					    stack->create_completion_notifier(),
					    store, bucket_info, exclusive,
					    mtime, attrs, dpp);
    // 排队后等工作线程报告写入或冲突。
    async_rados->queue(req);
    return 0;
  }
  // 将版本冲突等错误交给上层重读布局后决定是否重试。
  int request_complete() override {
    return req->get_ret_status();
  }
};

// 后台移除桶实例记录，保留控制器所需的实例上下文。
class RGWAsyncRemoveBucketInstanceInfo : public RGWAsyncRadosRequest {
  // 用于取得桶控制器的存储入口。
  rgw::sal::RadosStore* store;
  // 独立保存待删除的桶标识。
  rgw_bucket bucket;
  // 借用实例详情供移除接口校验和处理。
  RGWBucketInfo& bucket_info;
  // 发起移除请求的日志上下文。
  const DoutPrefixProvider *dpp;

protected:
  // 返回控制器移除指定实例的结果。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 复制桶标识并保留实例引用，不复制整份桶信息。
  RGWAsyncRemoveBucketInstanceInfo(RGWCoroutine* caller,
				RGWAioCompletionNotifier* cn,
                                rgw::sal::RadosStore* store,
        const rgw_bucket& bucket,
				RGWBucketInfo& bucket_info,
				const DoutPrefixProvider* dpp)
    : RGWAsyncRadosRequest(caller, cn), store(store), bucket(bucket), bucket_info(bucket_info),
      dpp(dpp) {}
};

// 将桶实例元数据移除封装成可等待的协程。
class RGWRemoveBucketInstanceInfoCR : public RGWSimpleCoroutine {
  // 提交给处理桶元数据操作的线程池。
  RGWAsyncRadosProcessor *async_rados;
  // 为移除请求提供桶服务。
  rgw::sal::RadosStore* store;
  // 待移除实例的地址副本。
  rgw_bucket bucket;
  // 调用者持有的桶实例信息，工作线程仍需访问。
  RGWBucketInfo& bucket_info;
  // 保存构造阶段传入的日志来源。
  const DoutPrefixProvider *dpp;

  // 持有请求直到回调处理完毕或协程被清理。
  RGWAsyncRemoveBucketInstanceInfo* req = nullptr;

public:
  // rgw_bucket constructor
  // 仅保存桶和实例信息，属性形参没有传入删除请求。
  RGWRemoveBucketInstanceInfoCR(RGWAsyncRadosProcessor *async_rados,
			     rgw::sal::RadosStore* store,
           const rgw_bucket& bucket,
			     RGWBucketInfo& bucket_info,
			     std::map<std::string, ceph::bufferlist>* attrs,
           const DoutPrefixProvider *dpp)
    : RGWSimpleCoroutine(store->ctx()), async_rados(async_rados), store(store),
      bucket(bucket), bucket_info(bucket_info), dpp(dpp) {}
  // 提前退出时也释放协程对请求的引用。
  ~RGWRemoveBucketInstanceInfoCR() override {
    request_cleanup();
  }
  // 清理不会同步等待可能仍在进行的删除。
  void request_cleanup() override {
    // 只对已创建且未解绑的请求执行一次清理。
    if (req) {
      // 解除通知后清空指针，避免析构再次释放。
      req->finish();
      req = nullptr;
    }
  }

  // 向后台提交桶实例删除操作。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 将目标标识和实例引用连同栈通知器交给工作项。
    req = new RGWAsyncRemoveBucketInstanceInfo(this,
					    stack->create_completion_notifier(),
					    store, bucket, bucket_info, dpp);
    // 删除状态稍后从请求获取。
    async_rados->queue(req);
    return 0;
  }
  // 返回控制器报告的移除状态，不将缺失自行解释为成功。
  int request_complete() override {
    return req->get_ret_status();
  }
};

// 仅裁剪指定布局代次中一个桶索引分片的变更日志。
class RGWRadosBILogTrimCR : public RGWSimpleCoroutine {
  // 借用桶信息以解析该代索引对象。
  const RGWBucketInfo& bucket_info;
  // 指定布局内的目标分片号。
  int shard_id;
  // 保存布局快照，避免重分片后按新布局定位旧日志。
  const rgw::bucket_index_layout_generation generation;
  // 初始化后持有分片对象及操作上下文。
  RGWRados::BucketShard bs;
  // 分片内起点，裁剪从该键之后开始。
  std::string start_marker;
  // 指定终点时包含该日志键，空值表示到日志范围末端。
  std::string end_marker;
  // 连接分片对象类调用与等待清理的协程。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
 public:
  // 将外层游标转换成分片内部游标。
  RGWRadosBILogTrimCR(const DoutPrefixProvider *dpp,
                      rgw::sal::RadosStore* store, const RGWBucketInfo& bucket_info,
                      int shard_id,
		      const rgw::bucket_index_layout_generation& generation,
		      const std::string& start_marker,
                      const std::string& end_marker);

  // 定位既有分片并提交日志范围裁剪。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 原样返回对象类的完成值，空范围也由上层判断。
  int request_complete() override;
};

// 在工作线程执行跨区域对象拉取和目标端写入。
class RGWAsyncFetchRemoteObj : public RGWAsyncRadosRequest {
  // 通过目标端驱动访问远端连接和本地对象处理器。
  rgw::sal::RadosStore* store;
  // 决定从哪个区域读取对象。
  rgw_zone_id source_zone;

  // 用户模式下传给复制接口的身份，未设置时传空指针。
  std::optional<rgw_user> user_id;

  // 源键所属的桶，可能不同于目标桶。
  rgw_bucket src_bucket;
  // 可选的目标放置规则，未指定时交由驱动选择。
  std::optional<rgw_placement_rule> dest_placement_rule;
  // 保存目标桶的配置快照，供本地对象和写入流程共用。
  RGWBucketInfo dest_bucket_info;

  // 指定远端读取的对象名及版本实例。
  rgw_obj_key key;
  // 仅需要映射目标键时设置，缺省沿用源键。
  std::optional<rgw_obj_key> dest_key;
  // 可选的逻辑头更新代次，与传输字节数相互独立。
  std::optional<uint64_t> versioned_epoch;

  // 当前请求没有向拉取接口提供源修改时间输出。
  real_time src_mtime;

  // 为真时让驱动结合目标状态决定是否需要更新。
  bool copy_if_newer;
  // 共享过滤器，在拉取中按对象属性检查同步条件。
  std::shared_ptr<RGWFetchObjFilter> filter;
  // 控制比较状态时是否跟随对象逻辑头。
  bool stat_follow_olh;
  // 记录本次同步来源，供驱动构建传播轨迹。
  rgw_zone_set_entry source_trace_entry;
  // 请求独立保存已遍历区域集合，避免依赖外部集合的生命期。
  rgw_zone_set zones_trace;
  PerfCounters* counters;
  // 保留同步请求的发起上下文，拉取时另用工作线程传入的上下文。
  const DoutPrefixProvider *dpp;
  // 将同步策略对标签保留的选择传给拉取接口。
  bool keep_tags;

protected:
  // 返回拉取状态，成功时按是否回填传输量决定是否发布创建事件。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 复制源和目标标识，共享过滤器，准备跨线程执行。
  RGWAsyncFetchRemoteObj(RGWCoroutine *caller, RGWAioCompletionNotifier *cn, rgw::sal::RadosStore* _store,
                         const rgw_zone_id& _source_zone,
                         std::optional<rgw_user>& _user_id,
                         const rgw_bucket& _src_bucket,
			 std::optional<rgw_placement_rule> _dest_placement_rule,
                         const RGWBucketInfo& _dest_bucket_info,
                         const rgw_obj_key& _key,
                         const std::optional<rgw_obj_key>& _dest_key,
                         std::optional<uint64_t> _versioned_epoch,
                         bool _if_newer,
                         std::shared_ptr<RGWFetchObjFilter> _filter,
                         bool _stat_follow_olh,
                         const rgw_zone_set_entry& source_trace_entry,
                         rgw_zone_set *_zones_trace,
                         PerfCounters* counters,
                         const DoutPrefixProvider *dpp,
                         bool _keep_tags)
    : RGWAsyncRadosRequest(caller, cn), store(_store),
      source_zone(_source_zone),
      user_id(_user_id),
      src_bucket(_src_bucket),
      dest_placement_rule(_dest_placement_rule),
      dest_bucket_info(_dest_bucket_info),
      key(_key),
      dest_key(_dest_key),
      versioned_epoch(_versioned_epoch),
      copy_if_newer(_if_newer),
      filter(_filter),
      stat_follow_olh(_stat_follow_olh),
      source_trace_entry(source_trace_entry),
      counters(counters),
      dpp(dpp),
      keep_tags(_keep_tags)
  {
    // 有上游轨迹才复制，否则从空集合开始。
    if (_zones_trace) {
      zones_trace = *_zones_trace;
    }
  }
};

// 使同步协程能等待远端拉取及目标对象写入结束。
class RGWFetchRemoteObjCR : public RGWSimpleCoroutine {
  // 保存目标驱动使用的网关上下文。
  CephContext *cct;
  // 把可能阻塞的跨区访问交给工作线程。
  RGWAsyncRadosProcessor *async_rados;
  // 目标端存储驱动，实际拉取从这里进入。
  rgw::sal::RadosStore* store;
  // 源区域标识，交给请求选择对端。
  rgw_zone_id source_zone;

  // 可选的复制用户，随请求传给驱动。
  std::optional<rgw_user> user_id;

  // 源对象所属桶的标识副本。
  rgw_bucket src_bucket;
  // 策略指定的目标放置覆盖值。
  std::optional<rgw_placement_rule> dest_placement_rule;
  // 创建目标存储对象所需的桶信息副本。
  RGWBucketInfo dest_bucket_info;

  // 保留源版本键，例如显式指定的空版本字符串。
  rgw_obj_key key;
  // 目标索引可要求用空实例表示源端的空版本。
  std::optional<rgw_obj_key> dest_key;
  // 供逻辑头排序使用的可选版本代次。
  std::optional<uint64_t> versioned_epoch;

  // 该成员未作为本次请求的时间条件传入。
  real_time src_mtime;

  // 决定是否请求驱动避免覆盖较新的目标。
  bool copy_if_newer;

  // 由调用者和后台请求共同持有的复制过滤器。
  std::shared_ptr<RGWFetchObjFilter> filter;

  // 保存拉取工作项，供完成和清理阶段访问。
  RGWAsyncFetchRemoteObj *req;
  // 为目标状态比较选择是否解析逻辑头。
  bool stat_follow_olh;
  // 借用来源条目，发送时再复制给工作项。
  const rgw_zone_set_entry& source_trace_entry;
  // 可选的上游传播记录，构造工作项时复制集合。
  rgw_zone_set *zones_trace;
  PerfCounters* counters;
  // 保存同步模块传入的日志来源。
  const DoutPrefixProvider *dpp;
  // 控制同步时是否保留对象标签。
  bool keep_tags;

public:
  // 保存复制策略和两端桶信息，延迟到发送时创建工作项。
  RGWFetchRemoteObjCR(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
                      const rgw_zone_id& _source_zone,
                      std::optional<rgw_user> _user_id,
                      const rgw_bucket& _src_bucket,
		      std::optional<rgw_placement_rule> _dest_placement_rule,
                      const RGWBucketInfo& _dest_bucket_info,
                      const rgw_obj_key& _key,
                      const std::optional<rgw_obj_key>& _dest_key,
                      std::optional<uint64_t> _versioned_epoch,
                      bool _if_newer,
                      std::shared_ptr<RGWFetchObjFilter> _filter,
                      bool _stat_follow_olh,
                      const rgw_zone_set_entry& source_trace_entry,
                      rgw_zone_set *_zones_trace,
                      PerfCounters* counters,
                      const DoutPrefixProvider *dpp,
                      bool _keep_tags)
    : RGWSimpleCoroutine(_store->ctx()), cct(_store->ctx()),
      async_rados(_async_rados), store(_store),
      source_zone(_source_zone),
      user_id(_user_id),
      src_bucket(_src_bucket),
      dest_placement_rule(_dest_placement_rule),
      dest_bucket_info(_dest_bucket_info),
      key(_key),
      dest_key(_dest_key),
      versioned_epoch(_versioned_epoch),
      copy_if_newer(_if_newer),
      filter(_filter),
      req(NULL),
      stat_follow_olh(_stat_follow_olh),
      source_trace_entry(source_trace_entry),
      zones_trace(_zones_trace), counters(counters), dpp(dpp), keep_tags(_keep_tags) {}


  // 析构时放弃等待，已提交的拉取仍可能继续。
  ~RGWFetchRemoteObjCR() override {
    request_cleanup();
  }

  // 解绑请求通知，不对目标端写入执行回滚。
  void request_cleanup() override {
    // 仅在仍持有本次拉取请求时清理。
    if (req) {
      // 释放调用方引用并将指针恢复为空。
      req->finish();
      req = NULL;
    }
  }

  // 组合一次跨区复制的参数和完成通知。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 将源目标键、逻辑头代次及过滤器一起传入独立请求。
    req = new RGWAsyncFetchRemoteObj(this, stack->create_completion_notifier(), store,
    source_zone, user_id, src_bucket, dest_placement_rule, dest_bucket_info,
                                     key, dest_key, versioned_epoch, copy_if_newer, filter,
                                     stat_follow_olh, source_trace_entry, zones_trace, counters, dpp, keep_tags);
    // 工作线程接手后，协程从完成事件取得执行结果。
    async_rados->queue(req);
    return 0;
  }

  // 返回复制状态，是否需要按新策略重试由上层判断。
  int request_complete() override {
    return req->get_ret_status();
  }
};

// 查询源对象属性和响应头，供实际拉取前选择同步策略。
class RGWAsyncStatRemoteObj : public RGWAsyncRadosRequest {
  // 提供远端状态查询接口。
  rgw::sal::RadosStore* store;
  // 决定访问哪一个源区域。
  rgw_zone_id source_zone;

  // 标识远端桶，工作项保留副本。
  rgw_bucket src_bucket;
  // 查询指定对象名及版本。
  rgw_obj_key key;

  // 接收远端高精度修改时间。
  ceph::real_time *pmtime;
  // 接收远端报告的对象字节数。
  uint64_t *psize;
  // 接收源实体标签字符串。
  std::string *petag;
  // 接收网关对象属性的二进制值。
  std::map<std::string, bufferlist> *pattrs;
  // 接收远端返回的响应头文本。
  std::map<std::string, std::string> *pheaders;

protected:
  // 执行远端状态读取，将结果直接写入外部输出区。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 复制查询目标，各输出指针仍指向调用者提供的存储。
  RGWAsyncStatRemoteObj(RGWCoroutine *caller, RGWAioCompletionNotifier *cn, rgw::sal::RadosStore* _store,
                         const rgw_zone_id& _source_zone,
                         rgw_bucket& _src_bucket,
                         const rgw_obj_key& _key,
                         ceph::real_time *_pmtime,
                         uint64_t *_psize,
                         std::string *_petag,
                         std::map<std::string, bufferlist> *_pattrs,
                         std::map<std::string, std::string> *_pheaders) : RGWAsyncRadosRequest(caller, cn), store(_store),
                                                      source_zone(_source_zone),
                                                      src_bucket(_src_bucket),
                                                      key(_key),
                                                      pmtime(_pmtime),
                                                      psize(_psize),
                                                      petag(_petag),
                                                      pattrs(_pattrs),
                                                      pheaders(_pheaders) {}
};

// 让协程在不复制正文的前提下等待源对象状态。
class RGWStatRemoteObjCR : public RGWSimpleCoroutine {
  // 沿用本地驱动的运行上下文。
  CephContext *cct;
  // 接手远端探测的工作线程池。
  RGWAsyncRadosProcessor *async_rados;
  // 为后台请求提供远端连接入口。
  rgw::sal::RadosStore* store;
  // 需要查询状态的区域标识。
  rgw_zone_id source_zone;

  // 保存远端桶地址，避免依赖构造参数的引用。
  rgw_bucket src_bucket;
  // 远端对象及其实例标识。
  rgw_obj_key key;

  // 传给工作线程的修改时间输出。
  ceph::real_time *pmtime;
  // 由调用者保存的字节数输出。
  uint64_t *psize;
  // 供后续比较或处理的实体标签输出。
  std::string *petag;
  // 可供同步规则使用的对象属性输出。
  std::map<std::string, bufferlist> *pattrs;
  // 保存远端协议头的外部映射。
  std::map<std::string, std::string> *pheaders;

  // 等待查询完成期间持有的工作项。
  RGWAsyncStatRemoteObj *req;

public:
  // 保存查询参数，外部输出区应保持有效直至后台调用返回。
  RGWStatRemoteObjCR(RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
                      const rgw_zone_id& _source_zone,
                      rgw_bucket& _src_bucket,
                      const rgw_obj_key& _key,
                      ceph::real_time *_pmtime,
                      uint64_t *_psize,
                      std::string *_petag,
                      std::map<std::string, bufferlist> *_pattrs,
                      std::map<std::string, std::string> *_pheaders) : RGWSimpleCoroutine(_store->ctx()), cct(_store->ctx()),
                                       async_rados(_async_rados), store(_store),
                                       source_zone(_source_zone),
                                       src_bucket(_src_bucket),
                                       key(_key),
                                       pmtime(_pmtime),
                                       psize(_psize),
                                       petag(_petag),
                                       pattrs(_pattrs),
                                       pheaders(_pheaders),
                                       req(NULL) {}


  // 析构时清理尚未解绑的探测请求。
  ~RGWStatRemoteObjCR() override {
    request_cleanup();
  }

  // 释放协程持有的请求，不接管查询输出区。
  void request_cleanup() override {
    // 尚未发送或已清理时不重复释放。
    if (req) {
      // 撤销未送达的通知并清空请求指针。
      req->finish();
      req = NULL;
    }
  }

  // 将源对象身份和各输出位置交给后台探测。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 当前栈的通知器负责在状态查询结束时恢复协程。
    req = new RGWAsyncStatRemoteObj(this, stack->create_completion_notifier(), store, source_zone,
                                    src_bucket, key, pmtime, psize, petag, pattrs, pheaders);
    // 发送成功后等待通知，尚不能消费远端属性。
    async_rados->queue(req);
    return 0;
  }

  // 返回探测状态，失败时不应将输出解释为完整快照。
  int request_complete() override {
    return req->get_ret_status();
  }
};

// 在目标端按同步管道规则重放删除，区分移除对象与创建删除标记。
class RGWAsyncRemoveObj : public RGWAsyncRadosRequest {
  // 保存发起删除时的上下文，执行时另传工作线程上下文。
  const DoutPrefixProvider *dpp;
  // 提供目标桶和复制权限检查所需的服务。
  rgw::sal::RadosStore* store;
  // 构造时记录的运行上下文，权限初始化使用执行方的上下文。
  CephContext *cct;
  // 记录删除事件来源，实际目标从同步管道取得。
  rgw_zone_id source_zone;
  // 借用同步管道，后台仍需访问其规则、桶信息和属性。
  rgw_bucket_sync_pipe& sync_pipe;

  // 请求持有目标桶，确保对象引用的桶在操作期间有效。
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 目标对象用于加载状态、检查条件并构造删除操作。
  std::unique_ptr<rgw::sal::Object> obj;

  // 请求携带的所有者标识，最终写入删除参数。
  std::string owner;
  // 与所有者标识一起传递的显示名称。
  std::string owner_display_name;
  // 指示是否为本次操作补上版本化标志。
  bool versioned;
  // 用于逻辑头更新排序的源代次。
  uint64_t versioned_epoch;
  // 重放删除标记时从源键提取版本实例。
  std::string marker_version_id;

  // 有源时间条件时才保护较新的目标对象。
  bool del_if_older;
  // 源事件时间，同时用于删除时间和可选的未修改条件。
  ceph::real_time timestamp;
  // 复制已途经区域，供驱动记录删除的传播路径。
  rgw_zone_set zones_trace;

protected:
  // 检查目标状态、策略与权限后才调用存储抽象层删除。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 固定事件参数并根据目标桶信息创建本次请求独有的句柄。
  RGWAsyncRemoveObj(const DoutPrefixProvider *_dpp, RGWCoroutine *caller, RGWAioCompletionNotifier *cn, 
                    rgw::sal::RadosStore* _store,
                    CephContext *_cct,
                    const rgw_zone_id& _source_zone,
                    rgw_bucket_sync_pipe& _sync_pipe,
                    const rgw_obj_key& _key,
                    const std::string& _owner,
                    const std::string& _owner_display_name,
                    bool _versioned,
                    uint64_t _versioned_epoch,
                    bool _delete_marker,
                    bool _if_older,
                    real_time& _timestamp,
                    rgw_zone_set* _zones_trace) : RGWAsyncRadosRequest(caller, cn), dpp(_dpp), store(_store), cct(_cct),
                                                  source_zone(_source_zone),
                                                  sync_pipe(_sync_pipe),
                                                  owner(_owner),
                                                  owner_display_name(_owner_display_name),
                                                  versioned(_versioned),
                                                  versioned_epoch(_versioned_epoch),
                                                  del_if_older(_if_older),
                                                  timestamp(_timestamp) {
    // 仅重放删除标记时将键实例作为标记版本传递。
    if (_delete_marker) {
      marker_version_id = _key.instance;
    }

    // 上游提供轨迹时为异步操作复制一份。
    if (_zones_trace) {
      zones_trace = *_zones_trace;
    }
    // 从管道目标端取得桶，避免对源桶执行删除。
    bucket = store->get_bucket(sync_pipe.dest_bucket_info);
    // 在目标桶内按给定版本键构造对象，状态稍后加载。
    obj = bucket->get_object(_key);
  }
};

// 把同步模块给出的删除事件转换为可等待的后台请求。
class RGWRemoveObjCR : public RGWSimpleCoroutine {
  // 保存同步调用方的日志上下文。
  const DoutPrefixProvider *dpp;
  // 构造工作项时传入本地网关上下文。
  CephContext *cct;
  // 让阻塞的权限和删除操作在工作线程执行。
  RGWAsyncRadosProcessor *async_rados;
  // 用于构造目标端存储对象的驱动。
  rgw::sal::RadosStore* store;
  // 标识这次删除从哪个区域传来。
  rgw_zone_id source_zone;

  // 管道由上层持有，须覆盖后台规则检查的生命期。
  rgw_bucket_sync_pipe& sync_pipe;

  // 保留源事件涉及的对象名与版本。
  rgw_obj_key key;
  // 控制删除请求是否启用版本语义。
  bool versioned;
  // 携带事件中的逻辑头代次。
  uint64_t versioned_epoch;
  // 为真时将源实例作为删除标记版本。
  bool delete_marker;
  // 复制可选的源所有者标识，未提供时为空串。
  std::string owner;
  // 复制可选的源所有者显示名称。
  std::string owner_display_name;

  // 时间指针是否存在决定是否启用新旧判断。
  bool del_if_older;
  // 保存事件时间值，避免请求排队后再解引用原指针。
  real_time timestamp;

  // 保存待完成的删除工作项。
  RGWAsyncRemoveObj *req;
  
  // 发送时才复制上游的区域轨迹。
  rgw_zone_set *zones_trace;

public:
  // 同时支持普通删除与带所有者信息的删除标记事件。
  RGWRemoveObjCR(const DoutPrefixProvider *_dpp, RGWAsyncRadosProcessor *_async_rados, rgw::sal::RadosStore* _store,
                      const rgw_zone_id& _source_zone,
                      rgw_bucket_sync_pipe& _sync_pipe,
                      const rgw_obj_key& _key,
                      bool _versioned,
                      uint64_t _versioned_epoch,
                      std::string *_owner,
                      std::string *_owner_display_name,
                      bool _delete_marker,
                      real_time *_timestamp,
                      rgw_zone_set *_zones_trace) : RGWSimpleCoroutine(_store->ctx()), dpp(_dpp), cct(_store->ctx()),
                                       async_rados(_async_rados), store(_store),
                                       source_zone(_source_zone),
                                       sync_pipe(_sync_pipe),
                                       key(_key),
                                       versioned(_versioned),
                                       versioned_epoch(_versioned_epoch),
                                       delete_marker(_delete_marker), req(NULL), zones_trace(_zones_trace) {
    // 按指针存在性启用条件删除，零时间值本身不会关闭条件。
    del_if_older = (_timestamp != NULL);
    // 传入时间时保存副本用于目标状态比较。
    if (_timestamp) {
      timestamp = *_timestamp;
    }

    // 普通删除可以不带所有者标识。
    if (_owner) {
      owner = *_owner;
    }

    // 显示名称与标识分别判断是否提供。
    if (_owner_display_name) {
      owner_display_name = *_owner_display_name;
    }
  }
  // 等待期间被销毁时也要解除通知。
  ~RGWRemoveObjCR() override {
    request_cleanup();
  }

  // 释放协程对删除请求的引用，不撤回已提交的删除。
  void request_cleanup() override {
    // 清理已执行时避免再次结束同一请求。
    if (req) {
      // 结束等待关系后清空本地指针。
      req->finish();
      req = NULL;
    }
  }

  // 把版本语义、时间条件和传播轨迹一并提交。
  int send_request(const DoutPrefixProvider *dpp) override {
    // 创建目标端工作项并绑定当前栈的完成通知。
    req = new RGWAsyncRemoveObj(dpp, this, stack->create_completion_notifier(), store, cct, source_zone, sync_pipe,
                                key, owner, owner_display_name, versioned, versioned_epoch,
                                delete_marker, del_if_older, timestamp, zones_trace);
    // 排队后由工作线程加载目标状态和校验权限。
    async_rados->queue(req);
    return 0;
  }

  // 返回请求状态，因目标更新而跳过删除也可能成功。
  int request_complete() override {
    return req->get_ret_status();
  }
};

// 同一调度线程内汇总锁操作延迟，供数据同步调整并发度。
/// \brief Collect average latency
///
/// Used in data sync to back off on concurrency when latency of lock
/// operations rises.
///
/// \warning This class is not thread safe. We do not use a mutex
/// because all coroutines spawned by RGWDataSyncCR share a single thread.
class LatencyMonitor {
  // 以时间跨度保存指数加权平均值，未采样时为零。
  ceph::timespan avg{ceph::timespan::zero()};
  // 区分尚无样本和首个样本恰好为零。
  bool initialized = false;
  // Weight for new samples in running average. Recent samples matter
  // most; after ~20 new samples a past spike decays to <4%.
  // Example: if avg is poisoned at 30s but real latency is 0.1s,
  // after 20 good samples the avg drops to ~1.2s (fully recovered).
  // 每次更新赋予最新样本百分之十五的权重。
  static constexpr double alpha = 0.15;

public:

  // 默认从未采样状态开始，不需要跨线程同步。
  LatencyMonitor() = default;
  // 将一次锁操作的耗时纳入当前平均值。
  void add_latency(ceph::timespan latency) {
    // 首次直接采用实测时长，避免初始零值压低结果。
    if (!initialized) {
      avg = latency;
      initialized = true;
    } else {
      // 后续按相同时间单位加权，再转回时间跨度的计数类型。
      avg = ceph::timespan(
        static_cast<ceph::timespan::rep>(
          alpha * latency.count() + (1.0 - alpha) * avg.count()));
    }
  }

  // 返回当前平滑值，读取不会清空已有样本。
  ceph::timespan avg_latency() {
    return avg;
  }
};

// 由独立协程维持远端排他租约，调用者还需检查本地有效期。
class RGWContinuousLeaseCR : public RGWCoroutine {
  // 传给单次加锁与解锁协程的处理器。
  RGWAsyncRadosProcessor* async_rados;
  // 用于访问承载租约的存储对象。
  rgw::sal::RadosStore* store;

  // 整个续租循环始终操作同一原始对象。
  const rgw_raw_obj obj;

  // 在锁对象内区分不同的协作任务。
  const std::string lock_name;
  // 每个租约协程只生成一次凭据，申请、续租和释放时复用。
  const std::string cookie{RGWSimpleRadosLockCR::gen_random_cookie(cct)};

  // 租期单位为秒，正常轮次等待其一半的整秒数。
  int interval;
  // 正常退出标记，下一次离开循环时执行解锁。
  bool going_down{false};
  // 最近一次申请结果的本地标志，还需结合经过时间判断。
  bool locked{false};
  
  // 按租期九成向下取整到秒的延迟告警阈值。
  const ceph::timespan interval_tolerance;
  // 完整租期用于本地过期判断，区别于告警阈值。
  const ceph::timespan ts_interval;

  // 等待锁结果的上层协程，申请返回或中止时解除其睡眠。
  RGWCoroutine* caller;

  // 强制结束标记，再次进入时绕过正常解锁分支。
  bool aborted{false};
  
  // 首次尝试前初始化，之后以每次加锁返回时间刷新。
  ceph::coarse_mono_time last_renew_try_time;
  // 在挂起前保存计时起点，恢复后计算锁操作耗时。
  ceph::coarse_mono_time current_time;

  // 可选的平滑延迟统计，供同步并发控制使用。
  LatencyMonitor* latency;
  PerfCounters* counters;

public:
  // 将秒数转换为两个时间阈值，保存需要唤醒的调用方。
  RGWContinuousLeaseCR(RGWAsyncRadosProcessor* async_rados,
                       rgw::sal::RadosStore* _store,
                       rgw_raw_obj obj, std::string lock_name,
                       int interval, RGWCoroutine* caller,
                       LatencyMonitor* const latency,
                       PerfCounters* counters = nullptr)
    : RGWCoroutine(_store->ctx()), async_rados(async_rados), store(_store),
      obj(std::move(obj)), lock_name(std::move(lock_name)),
      interval(interval), interval_tolerance(ceph::make_timespan(9*interval/10)),
      ts_interval(ceph::make_timespan(interval)), caller(caller), latency(latency),
      counters(counters)
  {}

  // 析构本身不向远端发送解锁，正常释放依赖运行循环。
  virtual ~RGWContinuousLeaseCR() override;

  // 持续申请同一把锁，失败时唤醒调用者并结束。
  int operate(const DoutPrefixProvider *dpp) override;

  // 用本地时钟保守判断上一次持锁状态是否仍可使用。
  bool is_locked() const {
    // 即使尚未收到续租错误，超过完整租期也不再报告持锁。
    if (ceph::coarse_mono_clock::now() - last_renew_try_time > ts_interval) {
      return false;
    }
    // 未超时才沿用最近一次申请结果，此处不查询远端。
    return locked;
  }

  // 更新本地标志，不直接修改存储端租约。
  void set_locked(bool status) {
    locked = status;
  }

  // 请求正常退出并打断续租间隔中的等待。
  void go_down() {
    going_down = true;
    // 让协程尽快重新检查退出标记。
    wakeup();
  }

  // 只标记强制中止，等下一次调度时处理。
  void abort() {
    aborted = true;
  }
};

// 通过时间日志服务异步追加一条记录。
class RGWRadosTimelogAddCR : public RGWSimpleCoroutine {
  // 保留创建日志请求时的上下文。
  const DoutPrefixProvider *dpp;
  // 经驱动访问对象类时间日志接口。
  rgw::sal::RadosStore* store;
  // 单条输入也装入批量追加接口所需的列表。
  std::vector<cls::log::entry> entries;

  // 指定应接收该记录的日志分片对象名。
  std::string oid;

  // 持有追加请求的完成事件。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 构造时复制日志条目，调用方无需保留原变量。
  RGWRadosTimelogAddCR(const DoutPrefixProvider *dpp, rgw::sal::RadosStore* _store, const std::string& _oid,
		        const cls::log::entry& entry);

  // 发送日志追加请求并让出协程。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 从完成对象取得实际追加结果。
  int request_complete() override;
};

// 按时间或游标给出的范围清理时间日志。
class RGWRadosTimelogTrimCR : public RGWSimpleCoroutine {
  // 记录发起裁剪时的上下文。
  const DoutPrefixProvider *dpp;
  // 通过驱动取得时间日志服务。
  rgw::sal::RadosStore* store;
  // 将裁剪完成事件关联到当前栈。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
 protected:
  // 指定待清理的时间日志对象。
  std::string oid;
  // 按时间裁剪时的起始时间。
  real_time start_time;
  // 按时间裁剪时的结束时间。
  real_time end_time;
  // 按游标裁剪时的起点，派生类传入空串。
  std::string from_marker;
  // 目标终点，派生类据此维护最近清理位置。
  std::string to_marker;

 public:
  // 保存两种范围参数，供后续异步调用使用。
  RGWRadosTimelogTrimCR(const DoutPrefixProvider *dpp, 
                        rgw::sal::RadosStore* store, const std::string& oid,
                        const real_time& start_time, const real_time& end_time,
                        const std::string& from_marker,
                        const std::string& to_marker);

  // 请求时间日志服务清除指定范围。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 原样交回裁剪结果，允许派生类解释范围为空的状态。
  int request_complete() override;
};

// 同步日志清理只在范围确认为空后推进外部记录。
// wrapper to update last_trim_marker on success
class RGWSyncLogTrimCR : public RGWRadosTimelogTrimCR {
  // 保存日志所属驱动的运行上下文。
  CephContext *cct;
  // 指向调用方维护的最近确认位置，完成时可能被更新。
  std::string *last_trim_marker;
 public:
  // 代表清理到末尾的特殊上界，不写回真实进度。
  static constexpr const char* max_marker = "99999999";

  // 从起点清理到指定游标，并借用进度字符串。
  RGWSyncLogTrimCR(const DoutPrefixProvider *dpp,
                   rgw::sal::RadosStore* store, const std::string& oid,
                   const std::string& to_marker, std::string *last_trim_marker);
  // 识别无剩余数据的结果，保持记录的游标单调前进。
  int request_complete() override;
};

// 在工作线程查询逻辑对象映射到的原始对象状态。
class RGWAsyncStatObj : public RGWAsyncRadosRequest {
  // 保存发起统计查询时的上下文。
  const DoutPrefixProvider *dpp;
  // 提供地址映射和原始对象状态查询。
  rgw::sal::RadosStore* store;
  // 映射会读取此成员的放置规则，但下方构造器未从参数初始化它。
  RGWBucketInfo bucket_info;
  // 保存用于地址转换的逻辑对象标识。
  rgw_obj obj;
  // 可选输出为原始对象的字节数。
  uint64_t *psize;
  // 可选输出为原始对象修改时间。
  real_time *pmtime;
  // 可选输出为底层对象版本序号。
  uint64_t *pepoch;
  // 借用版本跟踪器，随状态查询传给驱动。
  RGWObjVersionTracker *objv_tracker;
protected:
  // 映射完成后直接回填调用方指定的输出位置。
  int _send_request(const DoutPrefixProvider *dpp) override;
public:
  // 保存对象和输出指针，当前初始化列表没有使用传入的桶信息。
  RGWAsyncStatObj(const DoutPrefixProvider *dpp, RGWCoroutine *caller, RGWAioCompletionNotifier *cn, rgw::sal::RadosStore* store,
                  const RGWBucketInfo& _bucket_info, const rgw_obj& obj, uint64_t *psize = nullptr,
                  real_time *pmtime = nullptr, uint64_t *pepoch = nullptr,
                  RGWObjVersionTracker *objv_tracker = nullptr)
	  : RGWAsyncRadosRequest(caller, cn), dpp(dpp), store(store), obj(obj), psize(psize),
	  pmtime(pmtime), pepoch(pepoch), objv_tracker(objv_tracker) {}
};

// 提供协程接口等待本地原始对象状态查询。
class RGWStatObjCR : public RGWSimpleCoroutine {
  // 保存构造本次查询时的日志上下文。
  const DoutPrefixProvider *dpp;
  // 创建统计请求所用的存储驱动。
  rgw::sal::RadosStore* store;
  // 承担阻塞式对象状态读取的处理器。
  RGWAsyncRadosProcessor *async_rados;
  // 协程复制并传出桶信息，工作项是否接收由其构造器决定。
  RGWBucketInfo bucket_info;
  // 等待转换成原始地址的逻辑对象。
  rgw_obj obj;
  // 调用者可选择接收对象字节数。
  uint64_t *psize;
  // 调用者可选择接收最后修改时间。
  real_time *pmtime;
  // 调用者可选择取得底层版本序号。
  uint64_t *pepoch;
  // 提供时交给工作项用于版本处理。
  RGWObjVersionTracker *objv_tracker;
  // 保留请求以读取统计状态并在结束时解绑。
  RGWAsyncStatObj *req = nullptr;
 public:
  // 按值保存查询目标，输出位置由调用者提供。
  RGWStatObjCR(const DoutPrefixProvider *dpp, RGWAsyncRadosProcessor *async_rados, rgw::sal::RadosStore* store,
	  const RGWBucketInfo& _bucket_info, const rgw_obj& obj, uint64_t *psize = nullptr,
	  real_time* pmtime = nullptr, uint64_t *pepoch = nullptr,
	  RGWObjVersionTracker *objv_tracker = nullptr);
  // 协程销毁时释放仍持有的查询请求。
  ~RGWStatObjCR() override {
    request_cleanup();
  }
  // 解除可能尚未发出的统计完成通知。
  void request_cleanup() override;

  // 把查询参数和输出指针交给工作线程。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 返回后台查询状态，数据由工作项直接填写。
  int request_complete() override;
};

// 等待对象监视者应答的异步通知协程。
/// coroutine wrapper for IoCtx::aio_notify()
class RGWRadosNotifyCR : public RGWSimpleCoroutine {
  // 解析被监视对象所属的存储池。
  rgw::sal::RadosStore* const store;
  // 通知发往在该对象上注册的监视者。
  const rgw_raw_obj obj;
  // 保存待广播的二进制消息。
  bufferlist request;
  // 等待通知应答的超时上限，单位为毫秒。
  const uint64_t timeout_ms;
  // 借用调用者提供的响应缓冲区。
  bufferlist *response;
  // 保存通知使用的对象引用和池上下文。
  rgw_rados_ref ref;
  // 用于取得通知协议的最终完成值。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;

public:
  // 复制消息并保留外部响应位置。
  RGWRadosNotifyCR(rgw::sal::RadosStore* store, const rgw_raw_obj& obj,
                   bufferlist& request, uint64_t timeout_ms,
                   bufferlist *response);

  // 向被监视对象发出通知并传入毫秒超时。
  int send_request(const DoutPrefixProvider *dpp) override;
  // 返回通知状态，应答内容另从响应缓冲区读取。
  int request_complete() override;
};

// 通过管理接口向其他区域提示哪些数据日志分片发生变化。
class RGWDataPostNotifyCR : public RGWCoroutine {
  // 提供创建远端请求协程所需的上下文。
  RGWRados *store;
  // 由外层管理的异步网络请求调度器。
  RGWHTTPManager& http_manager;
  // 分片号映射到去重后的变更集合，两版协议共享这批输入。
  bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >& shards;
  // 借用源区域字符串，随查询参数发给对端。
  const char *source_zone;
  // 指向接收变更提示的远端连接。
  RGWRESTConn *conn;

public:
  // 借用连接和分片集合，回退到旧协议时仍需访问它们。
  RGWDataPostNotifyCR(RGWRados *_store, RGWHTTPManager& _http_manager, bc::flat_map<int,
                    bc::flat_set<rgw_data_notify_entry> >& _shards, const char *_zone, RGWRESTConn *_conn)
                    : RGWCoroutine(_store->ctx()), store(_store), http_manager(_http_manager),
                      shards(_shards), source_zone(_zone), conn(_conn) {}

  // 新协议被明确拒绝时才尝试旧协议。
  int operate(const DoutPrefixProvider* dpp) override;
};

// 记录远端版本列表返回的对象所有者信息。
struct rgw_bucket_entry_owner {
  // 复制删除标记时沿用的所有者身份。
  std::string id;
  // 随删除标记传递的所有者显示名。
  std::string display_name;

  // 默认留空，等列表解码时填入。
  rgw_bucket_entry_owner() {}
  // 从已有身份和显示名复制一份所有者信息。
  rgw_bucket_entry_owner(const std::string& _id, const std::string& _display_name) : id(_id), display_name(_display_name) {}

  // 从远端列表的所有者字段还原身份。
  void decode_json(JSONObj *obj);
};

// 把远端版本列表的一项转换为全量同步所需的对象描述。
struct bucket_list_entry {
  // 标识该项代表删除标记，决定后续重放操作。
  bool delete_marker;
  // 由对象名和版本实例共同标识源条目。
  rgw_obj_key key;
  // 记录远端是否把这一项标为最新版本。
  bool is_latest;
  // 保留源端修改时间及其纳秒部分。
  real_time mtime;
  // 远端条目的实体标签，与网关内部标签分开保存。
  std::string etag;
  // 列表报告的对象长度，单位为字节。
  uint64_t size;
  // 源对象所属存储类别。
  std::string storage_class;
  // 删除标记重放时可用的所有者信息。
  rgw_bucket_entry_owner owner;
  // 版本代次参与空版本识别和逻辑头更新。
  uint64_t versioned_epoch;
  // 网关返回的内部操作标签。
  std::string rgw_tag;

  // 在解析列表前将标志、大小和版本代次置为默认值。
  bucket_list_entry() : delete_marker(false), is_latest(false), size(0), versioned_epoch(0) {}

  // 解析一条远端版本记录并规范化空版本表示。
  void decode_json(JSONObj *obj) {
    // 先保留删除标记属性，之后选择操作时具有最高优先级。
    JSONDecoder::decode_json("IsDeleteMarker", delete_marker, obj);
    // 将名称和版本号分别填入对象键。
    JSONDecoder::decode_json("Key", key.name, obj);
    JSONDecoder::decode_json("VersionId", key.instance, obj);
    // 最新版本标志单独保存，不直接决定操作类型。
    JSONDecoder::decode_json("IsLatest", is_latest, obj);
    std::string mtime_str;
    // 取出带高精度时间信息的网关扩展字段。
    JSONDecoder::decode_json("RgwxMtime", mtime_str, obj);

    struct tm t;
    uint32_t nsec;
    // 仅在时间解析成功时覆盖修改时间。
    if (parse_iso8601(mtime_str.c_str(), &t, &nsec)) {
      ceph_timespec ts;
      // 将世界时的日历值转换为纪元秒，再补入纳秒部分。
      ts.tv_sec = (uint64_t)internal_timegm(&t);
      ts.tv_nsec = nsec;
      // 转为同步逻辑使用的实时时钟类型。
      mtime = real_clock::from_ceph_timespec(ts);
    }
    // 读取实体标签、字节数和存储类别，供同步条目使用。
    JSONDecoder::decode_json("ETag", etag, obj);
    JSONDecoder::decode_json("Size", size, obj);
    JSONDecoder::decode_json("StorageClass", storage_class, obj);
    // 还原所有者以及版本代次和内部标签。
    JSONDecoder::decode_json("Owner", owner, obj);
    JSONDecoder::decode_json("VersionedEpoch", versioned_epoch, obj);
    JSONDecoder::decode_json("RgwxTag", rgw_tag, obj);
    // 仅在没有版本代次时清掉字面空版本，带代次的源读取仍需保留它。
    if (key.instance == "null" && !versioned_epoch) {
      key.instance.clear();
    }
  }

  // 为全量同步选择等价的桶索引操作，不在此处实际写索引。
  RGWModifyOp get_modify_op() const {
    // 删除标记优先映射为逻辑头指向删除标记的操作。
    if (delete_marker) {
      return CLS_RGW_OP_LINK_OLH_DM;
    // 具名且非空版本的实例通过链接逻辑头重放。
    } else if (!key.instance.empty() && key.instance != "null") {
      return CLS_RGW_OP_LINK_OLH;
    } else {
      // 空实例和字面空版本都走普通新增操作。
      return CLS_RGW_OP_ADD;
    }
  }
};

// 保存无序版本列表的一页响应，远端判空只需检查条目集合。
struct bucket_unordered_list_result {
  // 对端返回的桶名。
  std::string name;
  // 对端列举时采用的键前缀。
  std::string prefix;
  // 本页允许返回的最大条目数。
  int max_keys;
  // 标明是否仍有后续页面。
  bool is_truncated;
  // 版本和删除标记都可能出现在返回列表中。
  std::list<bucket_list_entry> entries;

  // 尚未解码时默认条数上限为零且未截断。
  bucket_unordered_list_result() : max_keys(0), is_truncated(false) {}

  // 从对象容器格式的响应中取得列表信息和各版本条目。
  void decode_json(JSONObj *obj) {
    // 先读取桶名和前缀，确定该页的列举范围。
    JSONDecoder::decode_json("Name", name, obj);
    JSONDecoder::decode_json("Prefix", prefix, obj);
    // 读取实际分页上限及截断标志。
    JSONDecoder::decode_json("MaxKeys", max_keys, obj);
    JSONDecoder::decode_json("IsTruncated", is_truncated, obj);
    // 逐项调用版本条目解码逻辑。
    JSONDecoder::decode_json("Entries", entries, obj);
  }
};

// 并发查询多个区域的桶列表，供上层检查远端桶是否为空。
class RGWStatRemoteBucketCR: public RGWCoroutine {
  // 每次回收子协程时接收其完成码。
  int child_ret = 0;
  // 保存发起探测时的上下文。
  const DoutPrefixProvider *dpp;
  // 提供区域连接映射和协程上下文。
  rgw::sal::RadosStore* const store;
  // 记录来源区域，实际查询范围由传入的区域列表决定。
  const rgw_zone_id source_zone;
  // 借用待检查的桶以构造各个请求路径。
  const rgw_bucket& bucket;
  // 多个并发读取共享的网络请求管理器。
  RGWHTTPManager* http;
  // 接管需探测的区域序列，按序查找连接。
  std::vector<rgw_zone_id> zids;
  // 调用方预先分配结果槽位，子请求存活期间不得使其地址失效。
  std::vector<bucket_unordered_list_result>& peer_result;

public:
  // 持有查询范围，借用桶和外部结果数组。
  RGWStatRemoteBucketCR(const DoutPrefixProvider *dpp,
				    rgw::sal::RadosStore* const store,
            const rgw_zone_id source_zone,
            const rgw_bucket& bucket,
            RGWHTTPManager* http, std::vector<rgw_zone_id> zids,
            std::vector<bucket_unordered_list_result>& peer_result);

  // 每个可连接区域最多请求一项，回收子请求后交回状态。
  int operate(const DoutPrefixProvider *dpp) override;
};
