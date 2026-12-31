// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <sys/types.h>
#include <string.h>
#include <chrono>

#include "include/rados/librgw.h"
#include "rgw_acl.h"

#include "include/str_list.h"
#include "global/signal_handler.h"
#include "common/Timer.h"
#include "common/WorkQueue.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "common/dout.h"

#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_log.h"
#include "rgw_frontend.h"
#include "rgw_request.h"
#include "rgw_process.h"
#include "rgw_auth.h"
#include "rgw_lib.h"
#include "rgw_lib_frontend.h"
#include "rgw_perf_counters.h"
#include "rgw_signal.h"
#include "rgw_main.h"

#include <errno.h>
#include <thread>
#include <string>
#include <mutex>

#define dout_subsys ceph_subsys_rgw

using namespace std;

namespace rgw {

  // 库初始化后由文件接口共享此实例，启动前尚无可用前端。
  RGWLib* g_rgwlib = nullptr;

  // 初始化看门狗随定时事件交给 SafeTimer 管理。
  class C_InitTimeout : public Context {
  public:
    C_InitTimeout() {}
    // 超时回调直接终止进程，调用方收不到普通初始化错误。
    void finish(int r) override {
      derr << "Initialization timeout, failed to initialize" << dendl;
      exit(1);
    }
  };

  // 等待请求工作队列排空，文件层直接执行的调用不经过该队列。
  void RGWLibProcess::checkpoint()
  {
    m_tp.drain(&req_wq);
  }

#define MIN_EXPIRE_S 120

  // 进程主循环维护挂载实例，文件请求另有分派入口。
  void RGWLibProcess::run()
  {
    /* write completion interval */
    // 将配置的秒数交给文件层安排首次写完成事件。
    RGWLibFS::write_completion_interval_s =
      cct->_conf->rgw_nfs_write_completion_interval_s;

    /* start write timer */
    // 恢复共享定时器，让无状态打开的写入可由回调收尾。
    RGWLibFS::write_timer.resume();

    /* gc loop */
    // 每轮重新读取过期配置，停止通知唤醒后也回到此处判断。
    while (! shutdown) {
      lsubdout(cct, rgw, 5) << "RGWLibProcess GC" << dendl;

      /* dirent invalidate timeout--basically, the upper-bound on
       * inconsistency with the S3 namespace */
      // 目录项的有效期决定检查命名空间变化的频率。
      auto expire_s = cct->_conf->rgw_nfs_namespace_expire_secs;

      /* delay between gc cycles */
      // 取过期秒数的一半并限制在一至一百二十秒之间。
      auto delay_s = std::max(int64_t(1), std::min(int64_t(MIN_EXPIRE_S), expire_s/2));

      // 与挂载注册和注销共用互斥锁，保护容器及其变更代数。
      unique_lock uniq(mtx);
    restart:
      // 每次重新扫描都记下当前代数，用于识别解锁期间的增删。
      int cur_gen = gen;
      // 逐个处理挂载实例，不能跨容器变更继续递增旧迭代器。
      for (auto iter = mounted_fs.begin(); iter != mounted_fs.end();
	   ++iter) {
	// 在锁内取得引用，解锁后即使注销也能完成本轮访问。
	RGWLibFS* fs = iter->first->ref();
	// 耗时的清理和用户刷新期间允许其他线程改变挂载集合。
	uniq.unlock();
	// 清理当前文件系统中的过期项。
	fs->gc();
        const DoutPrefix dp(cct, dout_subsys, "librgw: ");
	// 按挂载访问键重新获取用户，刷新函数未将查询结果传回循环。
	fs->update_user(&dp);
	// 归还本轮临时引用，此后不再解引用该实例。
	fs->rele();
	// 重新取得容器锁后才能核对迭代器是否仍有效。
	uniq.lock();
	// 代数变化就从头扫描，已访问的实例可能再次被处理。
	if (cur_gen != gen)
	  goto restart; /* invalidated */
      }
      // 等待期间释放锁，停止通知或超时后重新持锁返回。
      cv.wait_for(uniq, std::chrono::seconds(delay_s));
      // 结束本轮锁的保护范围，再检查停止标志。
      uniq.unlock();
    }
  }

  // 工作队列将请求所有权交给此入口，处理结束后统一释放。
  void RGWLibProcess::handle_request(const DoutPrefixProvider *dpp, RGWRequest* r)
  {
    /*
     * invariant: valid requests are derived from RGWLibRequest
     */
    // 入队接口只接收库请求，因此按该派生类型取回。
    RGWLibRequest* req = static_cast<RGWLibRequest*>(r);

    // XXX move RGWLibIO and timing setup into process_request

#if 0 /* XXX */
    utime_t tm = ceph_clock_now();
#endif

    // 客户端仅覆盖本次工作线程调用。
    RGWLibIO io_ctx;

    // 与同步入口共用执行流程，负值只在此记录。
    int ret = process_request(req, &io_ctx);
    if (ret < 0) {
      /* we don't really care about return code */
      dout(20) << "process_request() returned " << ret << dendl;

    }
    // 先销毁队列交付的请求，返回后由 RGWWQ::_process 归还一个限流名额。
    delete req;
  } /* handle_request */

  // 同步调用保留调用方对请求的所有权，允许传入栈对象。
  int RGWLibProcess::process_request(RGWLibRequest* req)
  {
    // XXX move RGWLibIO and timing setup into process_request

#if 0 /* XXX */
    utime_t tm = ceph_clock_now();
#endif

    // 为本次执行单独创建环境，返回后不能再使用它。
    RGWLibIO io_ctx;

    // 将具体分派结果原样交还文件层。
    int ret = process_request(req, &io_ctx);
    if (ret < 0) {
      /* we don't really care about return code */
      dout(20) << "process_request() returned " << ret << dendl;
    }
    return ret;
  } /* process_request */

  // 库路径的中止函数仅统计失败，错误码由外层保存。
  static inline void abort_req(req_state *s, RGWOp *op, int err_no)
  {
    // 没有请求状态时连失败计数也跳过。
    if (!s)
      return;

    /* XXX the dump_errno and dump_bucket_from_state behaviors in
     * the abort_early (rgw_rest.cc) might be valuable, but aren't
     * safe to call presently as they return HTTP data */

    // 这里不设置状态错误，也不向客户端写入响应体。
    perfcounter->inc(l_rgw_failed_req);
  } /* abort_req */

  // 对已选定操作的文件请求执行初始化、身份补全、授权和收尾。
  int RGWLibProcess::process_request(RGWLibRequest* req, RGWLibIO* io)
  {
    int ret = 0;
    bool should_log = true; // XXX

    dout(1) << "====== " << __func__
	    << " starting new request req=" << hex << req << dec
	    << " ======" << dendl;

    /*
     * invariant: valid requests are derived from RGWOp--well-formed
     * requests should have assigned RGWRequest::op in their descendant
     * constructor--if not, the compiler can find it, at the cost of
     * a runtime check
     */
    // 优先使用构造器绑定的操作，否则尝试从同一对象取得操作基类。
    RGWOp *op = (req->op) ? req->op : dynamic_cast<RGWOp*>(req);
    // 无法定位操作时尚未建立状态，直接返回参数错误。
    if (! op) {
      ldpp_dout(op, 1) << "failed to derive cognate RGWOp (invalid op?)" << dendl;
      return -EINVAL;
    }

    // 用请求上下文准备客户端环境。
    io->init(req->cct);

    // 普通请求在开始执行前计数，包含后续检查失败的请求。
    perfcounter->inc(l_rgw_req);

    // 借用客户端环境，后续构造状态和记录操作使用同一份字段。
    RGWEnv& rgw_env = io->get_env();

    /* XXX
     * until major refactoring of req_state and req_info, we need
     * to build their RGWEnv boilerplate from the RGWLibRequest,
     * pre-staging any strings (HTTP_HOST) that provoke a crash when
     * not found
     */

    /* XXX for now, use "";  could be a legit hostname, or, in future,
     * perhaps a tenant (Yehuda) */
    // 预置空字符串，让请求信息构造器查询主机名时得到有效指针。
    rgw_env.set("HTTP_HOST", "");

    /* XXX and -then- bloat up req_state with string copies from it */
    // 状态只活到本次同步分派返回，操作和处理器都借用它。
    req_state rstate(req->cct, env, &rgw_env, req->id);
    req_state *s = &rstate;

    // XXX fix this
    // 将通用客户端接口接入状态，供操作访问。
    s->cio = io;

    /* XXX and -then- stash req_state pointers everywhere they are needed */
    // 绑定请求用户、租户和操作目标，尚未读取资源策略。
    ret = req->init(rgw_env, env.driver, io, s);
    // 解析失败后跳过操作初始化，仍执行公共收尾。
    if (ret < 0) {
      ldpp_dout(op, 10) << "failed to initialize request" << dendl;
      abort_req(s, op, ret);
      goto done;
    }

    s->trace = tracing::rgw::tracer.start_trace(op->name());

    /* req is-a RGWOp, currently initialized separately */
    // 单独初始化派生操作，让后续权限方法能访问同一状态。
    ret = req->op_init();
    // 操作绑定失败时禁止继续认证和执行。
    if (ret < 0) {
      dout(10) << "failed to initialize RGWOp" << dendl;
      abort_req(s, op, ret);
      goto done;
    }

    /* now expected by rgw_log_op() */
    // 把文件操作合成的方法和路径回填给日志读取者，查询串置空。
    rgw_env.set("REQUEST_METHOD", s->info.method);
    rgw_env.set("REQUEST_URI", s->info.request_uri);
    rgw_env.set("QUERY_STRING", "");

    try {
      /* XXX authorize does less here then in the REST path, e.g.,
       * the user's info is cached, but still incomplete */
      ldpp_dout(s, 2) << "authorizing" << dendl;
      // 库处理器从已有用户填充掩码和所有者，不在此验证挂载密钥。
      ret = req->authorize(op, null_yield);
      // 授权钩子若拒绝请求，保留负值并直接收尾。
      if (ret < 0) {
	dout(10) << "failed to authorize request" << dendl;
	abort_req(s, op, ret);
	goto done;
      }

      /* FIXME: remove this after switching all handlers to the new
       * authentication infrastructure. */
      // 已提供身份时沿用它，避免覆盖已有认证信息。
      if (! s->auth.identity) {
        // 将旧用户资料转换为通用权限接口所需的身份。
        auto result = rgw::auth::transform_old_authinfo(
            op, null_yield, env.driver, s->user.get());
        // 转换失败时提取具体错误，后续不能使用空身份。
        if (!result) {
          ret = result.error();
          abort_req(s, op, ret);
          goto done;
        }
	// 将转换结果移入状态，供操作权限及管理员判断共用。
	s->auth.identity = std::move(result).value();
      }

      ldpp_dout(s, 2) << "reading op permissions" << dendl;
      // 按操作范围准备桶策略和可能需要的对象策略。
      ret = req->read_permissions(op, null_yield);
      // 策略读取失败在管理员例外判断之前即终止。
      if (ret < 0) {
	abort_req(s, op, ret);
	goto done;
      }

      ldpp_dout(s, 2) << "init op" << dendl;
      // 让操作基于已加载的资源状态准备执行条件。
      ret = op->init_processing(null_yield);
      // 准备失败时不再检查操作掩码。
      if (ret < 0) {
	abort_req(s, op, ret);
	goto done;
      }

      ldpp_dout(s, 2) << "verifying op mask" << dendl;
      // 检查用户掩码是否包含全部必需位，并限制非系统请求在只读区域执行修改。
      ret = op->verify_op_mask();
      // 掩码拒绝不能通过下方管理员分支覆盖。
      if (ret < 0) {
	abort_req(s, op, ret);
	goto done;
      }

      ldpp_dout(s, 2) << "verifying op permissions" << dendl;
      // 由具体操作结合目标资源和身份判定访问权限。
      ret = op->verify_permission(null_yield);
      // 库路径对权限方法的所有负值都查管理员身份，REST 路径只对三类授权错误这样做。
      if (ret < 0) {
	// 管理员可继续进入参数检查，后者会重新赋值给返回码。
	if (s->auth.identity->is_admin()) {
	  ldpp_dout(op, 2) << "overriding permissions due to admin operation" << dendl;
	} else {
	  // 普通身份保留权限错误并跳过执行。
	  abort_req(s, op, ret);
	  goto done;
	}
      }

      ldpp_dout(s, 2) << "verifying op params" << dendl;
      // 即使管理员覆盖了权限错误，操作参数也必须有效。
      ret = op->verify_params();
      // 无效参数直接进入公共收尾。
      if (ret < 0) {
	abort_req(s, op, ret);
	goto done;
      }

      ldpp_dout(s, 2) << "executing" << dendl;
      // 参数校验通过后执行前置钩子，此前的资源权限错误可能已由管理员身份覆盖。
      op->pre_exec();
      // 同步调用实际操作，操作自身的结果还可由调用者查询。
      op->execute(null_yield);
      // 正常走到这里时由完成钩子在栈上状态销毁前提取结果，例如桶统计和属性。
      op->complete();

    } catch (const ceph::crypto::DigestException& e) {
      dout(0) << "authentication failed" << e.what() << dendl;
      // 异常路径只把密钥错误传给计数函数，未将它赋给局部返回码。
      abort_req(s, op, -ERR_INVALID_SECRET_KEY);
    }

  done:
    try {
      // 正常完成和中途跳转都尝试结束客户端请求。
      io->complete_request();
    // 收尾异常只记录，不取代前面保存的结果。
    } catch (rgw::io::Exception& e) {
      dout(0) << "ERROR: io->complete_request() returned "
              << e.what() << dendl;
    }
    // 当前开关固定开启，失败请求也会进入操作日志。
    if (should_log) {
      // 空管理器指明这是库调用，日志从状态和操作读取字段。
      rgw_log_op(nullptr /* !rest */, s, op, env.olog.get());
    }

    int http_ret = s->err.http_ret;

    ldpp_dout(s, 2) << "http status=" << http_ret << dendl;

    ldpp_dout(op, 1) << "====== " << __func__
	    << " req done req=" << hex << req << dec << " http_status="
	    << http_ret
	    << " ======" << dendl;

    // 优先返回流程负值，否则取状态错误，调用方还需区分操作自身结果。
    return (ret < 0 ? ret : s->err.ret);
  } /* process_request */

  // 分段写入只在启动时完成权限链，数据和结束由文件层另行驱动。
  int RGWLibProcess::start_request(RGWLibContinuedReq* req)
  {

    dout(1) << "====== " << __func__
	    << " starting new continued request req=" << hex << req << dec
	    << " ======" << dendl;

    /*
     * invariant: valid requests are derived from RGWOp--well-formed
     * requests should have assigned RGWRequest::op in their descendant
     * constructor--if not, the compiler can find it, at the cost of
     * a runtime check
     */
    // 从长寿命请求中取得操作，后续写入仍复用它。
    RGWOp *op = (req->op) ? req->op : dynamic_cast<RGWOp*>(req);
    // 请求未提供操作时无法建立写事务。
    if (! op) {
      ldpp_dout(op, 1) << "failed to derive cognate RGWOp (invalid op?)" << dendl;
      return -EINVAL;
    }

    // 使用请求成员状态和客户端，确保启动函数返回后仍然有效。
    req_state* s = req->get_state();
    RGWLibIO& io_ctx = req->get_io();
    RGWEnv& rgw_env = io_ctx.get_env();

    // 为路径初始化提供库请求的空主机名。
    rgw_env.set("HTTP_HOST", "");

    // 解析写入目标并移交用户，此后各段共用同一身份上下文。
    int ret = req->init(rgw_env, env.driver, &io_ctx, s);
    // 初始化失败只计数并返回，释放请求由文件层负责。
    if (ret < 0) {
      ldpp_dout(op, 10) << "failed to initialize request" << dendl;
      abort_req(s, op, ret);
      goto done;
    }

    /* req is-a RGWOp, currently initialized separately */
    // 将写操作绑定到持久状态。
    ret = req->op_init();
    // 操作初始化失败时不能启动分段执行。
    if (ret < 0) {
      dout(10) << "failed to initialize RGWOp" << dendl;
      abort_req(s, op, ret);
      goto done;
    }

    /* XXX authorize does less here then in the REST path, e.g.,
     * the user's info is cached, but still incomplete */
    ldpp_dout(s, 2) << "authorizing" << dendl;
    // 从挂载用户建立本次写入的权限掩码和所有者。
    ret = req->authorize(op, null_yield);
    // 授权钩子失败即停止，尚未接受任何数据段。
    if (ret < 0) {
      dout(10) << "failed to authorize request" << dendl;
      abort_req(s, op, ret);
      goto done;
    }

    /* FIXME: remove this after switching all handlers to the new authentication
     * infrastructure. */
    // 仅为尚无通用身份的请求做兼容转换。
    if (! s->auth.identity) {
      // 使用状态接管的用户建立可供权限检查的身份。
      auto result = rgw::auth::transform_old_authinfo(
          op, null_yield, env.driver, s->user.get());
      // 身份构造失败时返回转换错误。
      if (!result) {
        ret = result.error();
        abort_req(s, op, ret);
        goto done;
      }
      // 保存身份供后续权限检查复用。
      s->auth.identity = std::move(result).value();
    }

    ldpp_dout(s, 2) << "reading op permissions" << dendl;
    // 准备写目标涉及的桶和对象策略。
    ret = req->read_permissions(op, null_yield);
    // 读取策略失败时不能进入写操作准备阶段。
    if (ret < 0) {
      abort_req(s, op, ret);
      goto done;
    }

    ldpp_dout(s, 2) << "init op" << dendl;
    // 在接收首段数据前初始化操作处理状态。
    ret = op->init_processing(null_yield);
    // 保留准备阶段的错误并放弃启动。
    if (ret < 0) {
      abort_req(s, op, ret);
      goto done;
    }

    ldpp_dout(s, 2) << "verifying op mask" << dendl;
    // 检查用户是否具备该类操作的掩码。
    ret = op->verify_op_mask();
    // 此处拒绝会直接结束，管理员例外仅位于下一阶段。
    if (ret < 0) {
      abort_req(s, op, ret);
      goto done;
    }

    ldpp_dout(s, 2) << "verifying op permissions" << dendl;
    // 对具体写入目标执行权限判定。
    ret = op->verify_permission(null_yield);
    // 只有权限方法返回负值时才查询管理员身份。
    if (ret < 0) {
      // 管理员继续校验参数，普通用户则带原错误离开。
      if (s->auth.identity->is_admin()) {
	ldpp_dout(op, 2) << "overriding permissions due to admin operation" << dendl;
      } else {
	abort_req(s, op, ret);
	goto done;
      }
    }

    ldpp_dout(s, 2) << "verifying op params" << dendl;
    // 先验证整笔操作的参数，再允许启动数据处理。
    ret = op->verify_params();
    // 参数错误不会触发执行前钩子。
    if (ret < 0) {
      abort_req(s, op, ret);
      goto done;
    }

    // 开始分段执行前调用一次操作前置钩子。
    op->pre_exec();
    // 写入器准备失败会记入 op_ret，此处忽略 exec_start 的返回值，文件层只凭 start_req 的返回值判断能否续写。
    req->exec_start();

  done:
    // 启动返回不代表写入完成，后续仍需继续及结束调用。
    return (ret < 0 ? ret : s->err.ret);
  }

  // 文件层完成写事务时调用此入口，随后自行释放请求。
  int RGWLibProcess::finish_request(RGWLibContinuedReq* req)
  {
    // 从请求重新取得操作，用于区分结束钩子结果和操作状态。
    RGWOp *op = (req->op) ? req->op : dynamic_cast<RGWOp*>(req);
    // 缺少操作时直接拒绝结束调用。
    if (! op) {
      ldpp_dout(op, 1) << "failed to derive cognate RGWOp (invalid op?)" << dendl;
      return -EINVAL;
    }

    // RGWWriteRequest 在此提交对象，若写入器完成失败则恢复文件句柄上的时间和大小。
    int ret = req->exec_finish();
    // 操作状态另行读取，文件层在结束调用成功后还会检查它。
    int op_ret = op->get_ret();

    ldpp_dout(op, 1) << "====== " << __func__
	    << " finishing continued request req=" << hex << req << dec
	    << " op status=" << op_ret
	    << " ======" << dendl;

    // 分段请求在结束阶段计数，不按数据段数累加。
    perfcounter->inc(l_rgw_req);

    // 只返回结束钩子的结果，不用操作状态覆盖它。
    return ret;
  }

  // 库前端创建专用进程对象，沿用网关配置的线程池大小。
  int RGWLibFrontend::init()
  {
    std::string uri_prefix; // empty
    // 传入空路径前缀，具体文件请求自行构造目标路径。
    pprocess = new RGWLibProcess(g_ceph_context, env,
				 g_conf()->rgw_thread_pool_size, uri_prefix, conf);
    return 0;
  }

  // 保存主程序注册的库前端，供文件层直接调用。
  void RGWLib::set_fe(rgw::RGWLibFrontend* fe)
  {
    this->fe = fe;
  }

  // 未提供命令行参数时以空列表进入完整初始化流程。
  int RGWLib::init(rgw::ProtocolType protocol_type)
  {
    vector<const char*> args;
    return init(args, protocol_type);
  }

  // 依次准备全局上下文、存储和前端，并在启动期间监控超时。
  int RGWLib::init(vector<const char*>& args, rgw::ProtocolType protocol_type)
  {
    int r{0};
    /* alternative default for module */
    // 为库模式提供可由后续配置覆盖的默认值。
    map<std::string,std::string> defaults = {
      { "debug_rgw", "1/5" },
      { "keyring", "$rgw_data/keyring" },
      { "log_file", "/var/log/radosgw/$cluster-$name.log" },
      { "objecter_inflight_ops", "24576" },
      // require a secure mon connection by default
      { "ms_mon_client_mode", "secure" },
      { "auth_client_required", "cephx" },
    };

    // 以客户端实体创建运行上下文，采用非特权守护进程默认设置。
    cct = rgw_global_init(&defaults, args,
			  CEPH_ENTITY_TYPE_CLIENT,
			  CODE_ENVIRONMENT_DAEMON,
			  CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);

    // 局部互斥锁协调定时事件注册、回调和撤销。
    ceph::mutex mutex = ceph::make_mutex("main");
    SafeTimer init_timer(g_ceph_context, mutex);
    // 启动定时器后才能安排初始化超时事件。
    init_timer.init();
    // 持定时器关联锁登记事件，随后释放让超时线程有机会执行。
    mutex.lock();
    // 超时配置以秒计，回调触发将直接退出进程。
    init_timer.add_event_after(g_conf()->rgw_init_timeout, new C_InitTimeout);
    mutex.unlock();

    /* stage all front-ends (before common-init-finish) */
    // 在公共初始化完成前按库模式和协议准备前端配置。
    main.init_frontends1(InstanceType::Library, protocol_type);

    // 完成共用运行环境初始化后再启动网关组件。
    common_init_finish(g_ceph_context);

    // 在请求可进入之前准备计数器和对外请求客户端。
    main.init_perfcounters();
    main.init_http_clients();

    // 建立前端访问存储所需的驱动。
    main.init_storage();
    // 以驱动是否可用判定存储初始化结果。
    if (! main.get_driver()) {
      // 错误返回前持锁撤销事件并关闭定时器，避免回调继续等待。
      mutex.lock();
      init_timer.cancel_all_events();
      init_timer.shutdown();
      mutex.unlock();

      derr << "Couldn't init storage provider (RADOS)" << dendl;
      // 存储不可用统一向库调用方报告输入输出错误。
      return -EIO;
    }

    // 按配置初始化协议接口，该阶段仍受超时事件约束。
    main.cond_init_apis();

    // 在同一把锁下撤销看门狗，后续前端启动不再受此事件限制。
    mutex.lock();
    init_timer.cancel_all_events();
    init_timer.shutdown();
    mutex.unlock();

    // 在前端接收请求前准备外部认证和操作日志。
    main.init_ldap();
    main.init_opslog();

    // 初始化异步信号分派，再登记库使用的退出处理函数。
    init_async_signal_handler();
    register_async_signal_handler(SIGUSR1, rgw::signal::handle_sigterm);

    main.init_tracepoints();
    // 将库实例传给第二阶段以绑定并启动前端。
    r = main.init_frontends2(this /* rgwlib */);
    // 前端启动失败时先关闭主程序组件，再返回原错误。
    if (r != 0) {
      derr << "ERROR: unable to initialize frontend, r = " << r << dendl;
      main.shutdown();
      return r;
    }

    // 前端阶段成功后才初始化脚本支持。
    main.init_lua();
#ifdef WITH_RADOSGW_LANCEDB
    main.init_s3vector();
#endif
#ifdef WITH_RADOSGW_RADOS
    main.init_dedup();
#endif

    return 0;
  } /* RGWLib::init() */

  // 通过主程序的关停顺序回收库组件及信号资源。
  int RGWLib::stop()
  {
    derr << "shutting down" << dendl;

    // 将信号清理作为回调交给主程序选择执行时点。
    const auto finalize_async_signals = []() {
      // 先注销本库的处理函数，再停止异步分派。
      unregister_async_signal_handler(SIGUSR1, rgw::signal::handle_sigterm);
      shutdown_async_signal_handler();
    };

    // 由主程序统一协调前端、驱动与回调的退出。
    main.shutdown(finalize_async_signals);

    return 0;
  } /* RGWLib::stop() */

  // 根据用户标识刷新客户端缓存，读取失败时保留旧副本。
  int RGWLibIO::set_uid(rgw::sal::Driver* driver, const rgw_user& uid)
  {
    const DoutPrefix dp(driver->ctx(), dout_subsys, "librgw: ");
    // 驱动先构造用户句柄，此时尚未确认用户资料可读。
    std::unique_ptr<rgw::sal::User> user = driver->get_user(uid);
    /* object exists, but policy is broken */
    // 同步加载持久化用户资料。
    int ret = user->load_user(&dp, null_yield);
    // 查找或读取失败时原样返回驱动错误。
    if (ret < 0) {
      derr << "ERROR: failed reading user info: uid=" << uid << " ret="
	   << ret << dendl;
      return ret;
    }
    // 复制已加载资料，局部用户句柄随后即可销毁。
    user_info = user->get_info();
    return 0;
  }

  // 先加载桶策略，再按派生请求指定的范围决定是否加载对象策略。
  int RGWLibRequest::read_permissions(RGWOp* op, optional_yield y) {
    /* bucket and object ops */
    int ret =
      // 在共享状态中准备桶级权限信息。
      rgw_build_bucket_policies(op, g_rgwlib->get_driver(), get_state(), y);
    // 桶阶段出错时不再访问对象策略。
    if (ret < 0) {
      ldpp_dout(op, 10) << "read_permissions (bucket policy) on "
				  << get_state()->bucket << ":"
				  << get_state()->object
				  << " only_bucket=" << only_bucket()
				  << " ret=" << ret << dendl;
      // 仅把缺少数据映射为拒绝访问，保留其他存储错误。
      if (ret == -ENODATA)
	ret = -EACCES;
    // 是否继续构造对象策略由派生类决定，查询桶状态的请求也可能返回假。
    } else if (! only_bucket()) {
      /* object ops */
      // 由操作决定读取对象策略时是否同时预取数据。
      ret = rgw_build_object_policies(op, g_rgwlib->get_driver(), get_state(),
				      op->prefetch_data(), y);
      // 对象读取错误同样传回分派层，阻止执行。
      if (ret < 0) {
	ldpp_dout(op, 10) << "read_permissions (object policy) on"
				    << get_state()->bucket << ":"
				    << get_state()->object
				    << " ret=" << ret << dendl;
	// 对象策略数据缺失也按拒绝访问处理。
	if (ret == -ENODATA)
	  ret = -EACCES;
      }
    }
    return ret;
  } /* RGWLibRequest::read_permissions */

  // 沿用挂载侧取得的用户，为后续资源权限检查填充基础信息。
  int RGWHandler_Lib::authorize(const DoutPrefixProvider *dpp, optional_yield y)
  {
    /* TODO: handle
     *  1. subusers
     *  2. anonymous access
     *  3. system access
     *  4. ?
     *
     *  Much or all of this depends on handling the cached authorization
     *  correctly (e.g., dealing with keystone) at mount time.
     */
    // 全控制掩码并不跳过操作掩码及具体资源的权限判定。
    s->perm_mask = RGW_PERM_FULL_CONTROL;

    // populate the owner info
    // 从状态持有的用户复制所有者标识和显示名。
    s->owner.id = s->user->get_id();
    s->owner.display_name = s->user->get_display_name();

    return 0;
  } /* RGWHandler_Lib::authorize */

} /* namespace rgw */
