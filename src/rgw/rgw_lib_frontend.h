// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/container/flat_map.hpp>

#include "rgw_lib.h"
#include "rgw_file_int.h"

namespace rgw {

  // 库调用直接提交请求对象，复用操作权限检查和执行流程。
  class RGWLibProcess : public RGWProcess {
    // 保存调用方设置的访问密钥副本。
    RGWAccessKey access_key;
    // 注册和注销与后台扫描共用此锁，扫描单个文件系统时会暂时释放。
    std::mutex mtx;
    // 让后台清理按间隔休眠，停止时可提前唤醒。
    std::condition_variable cv;
    // 挂载表变更代数，扫描重新取锁后若发现变化就从头遍历。
    int gen;
    // 后台循环在下一轮入口检查退出标志。
    bool shutdown;

    // 文件系统地址同时作为查找键和访问目标。
    typedef flat_map<RGWLibFS*, RGWLibFS*> FSMAP;
    // 记录已挂载实例，后台扫描在解锁前另取文件系统引用。
    FSMAP mounted_fs;

    // 修改挂载表时使用作用域锁。
    using lock_guard = std::lock_guard<std::mutex>;
    // 扫描过程中需要显式解锁、重新加锁和条件等待。
    using unique_lock = std::unique_lock<std::mutex>;

  public:
    // 将请求环境和线程数交给基类，初始挂载代数为零且允许后台运行。
    RGWLibProcess(CephContext* cct, RGWProcessEnv& pe, int num_threads,
		  std::string uri_prefix, RGWFrontendConfig* _conf) :
      RGWProcess(cct, pe, num_threads, std::move(uri_prefix), _conf),
      gen(0), shutdown(false) {}

    // 启动写完成定时器，周期清理目录缓存并更新用户。
    void run() override;
    // 等待请求工作队列排空。
    void checkpoint();

    // 请求后台循环退出并通知每个挂载实例停止。
    void stop() {
      shutdown = true;
      // 此处直接遍历挂载表，函数自身没有取得注册路径使用的锁。
      for (const auto& fs: mounted_fs) {
	fs.second->stop();
      }
      // 唤醒处于轮次间等待的清理线程。
      cv.notify_all();
    }

    // 在同一临界区登记文件系统并更新扫描代数。
    void register_fs(RGWLibFS* fs) {
      lock_guard guard(mtx);
      mounted_fs.insert(FSMAP::value_type(fs, fs));
      // 即使键已存在也递增，扫描方会保守地重启遍历。
      ++gen;
    }

    // 在锁内查找并删除，避免扫描方同时推进迭代器。
    void unregister_fs(RGWLibFS* fs) {
      lock_guard guard(mtx);
      FSMAP::iterator it = mounted_fs.find(fs);
      // 仅实际找到实例时才改变注销侧的代数。
      if (it != mounted_fs.end()) {
	mounted_fs.erase(it);
	++gen;
      }
    }

    // 异步提交后由工作线程处理并删除请求。
    void enqueue_req(RGWLibRequest* req) {

      lsubdout(g_ceph_context, rgw, 10)
	<< __func__ << " enqueue request req="
	<< std::hex << req << std::dec << dendl;

      // 先取得一个在途名额，限流等待发生在入队之前。
      req_throttle.get(1);
      // 把请求交给工作队列，返回时操作可能尚未执行。
      req_wq.queue(req);
    } /* enqueue_req */

    /* "regular" requests */
    // 工作线程创建库 I/O 上下文，执行结束后释放请求对象。
    void handle_request(const DoutPrefixProvider *dpp, RGWRequest* req) override; // async handler, deletes req
    // 同步入口在栈上创建 I/O 上下文并把结果返回调用者。
    int process_request(RGWLibRequest* req);
    // 用给定上下文驱动鉴权、权限检查、操作执行和请求收尾。
    int process_request(RGWLibRequest* req, RGWLibIO* io);
    // 复制密钥，调用后无需保留传入的引用。
    void set_access_key(RGWAccessKey& key) { access_key = key; }

    /* requests w/continue semantics */
    // 对分段请求执行前置检查，成功路径进入执行起始阶段。
    int start_request(RGWLibContinuedReq* req);
    // 从同一个请求取回操作并返回结束阶段的结果。
    int finish_request(RGWLibContinuedReq* req);
  }; /* RGWLibProcess */

  // 将通用前端接口适配为库内的排队、同步和分段调用。
  class RGWLibFrontend : public RGWProcessFrontend {
  public:
    // 基类保留进程环境和配置，具体处理器在初始化阶段创建。
    RGWLibFrontend(RGWProcessEnv& pe, RGWFrontendConfig *_conf)
      : RGWProcessFrontend(pe, _conf) {}
		
    // 以空 URI 前缀和配置的线程数创建库请求处理器。
    int init() override;

    // 先执行通用前端停止步骤，再唤醒库处理器的后台循环。
    void stop() override {
      RGWProcessFrontend::stop();
      get_process()->stop();
    }

    // 初始化成功后基类指针指向上面创建的库处理器。
    RGWLibProcess* get_process() {
      return static_cast<RGWLibProcess*>(pprocess);
    }

    // 只移交请求，调用方不再负责删除它。
    inline void enqueue_req(RGWLibRequest* req) {
      static_cast<RGWLibProcess*>(pprocess)->enqueue_req(req); // async
    }

    // 在当前调用中取得结果，请求对象仍由调用方管理。
    inline int execute_req(RGWLibRequest* req) {
      return static_cast<RGWLibProcess*>(pprocess)->process_request(req); // !async
    }

    // 开始可跨调用继续的操作，调用方需保留请求状态。
    inline int start_req(RGWLibContinuedReq* req) {
      return static_cast<RGWLibProcess*>(pprocess)->start_request(req);
    }

    // 将先前启动的请求交回处理器结束执行。
    inline int finish_req(RGWLibContinuedReq* req) {
      return static_cast<RGWLibProcess*>(pprocess)->finish_request(req);
    }

  }; /* RGWLibFrontend */

} /* namespace rgw */
