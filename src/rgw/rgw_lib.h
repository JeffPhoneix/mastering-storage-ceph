// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <mutex>
#include <optional>
#include "rgw_common.h"
#include "rgw_client_io.h"
#include "rgw_rest.h"
#include "rgw_request.h"
#include "rgw_ldap.h"
#include "include/ceph_assert.h"
#include "rgw_main.h"

class OpsLogSink;

namespace rgw {

  class RGWLibFrontend;

  // 库实例通过 AppMain 管理网关组件，文件接口从这里取得当前前端。
  class RGWLib : public DoutPrefixProvider {
    // 持有全局初始化返回的上下文引用，供库实例存活期间使用。
    boost::intrusive_ptr<CephContext> cct;
    // 两阶段启动和关停共用同一个组件管理器。
    AppMain main;
    // 前端在第二阶段回填，初始化前不能经此指针分派请求。
    RGWLibFrontend* fe;

  public:
    // 将库实例作为主程序的日志上下文，暂不绑定前端。
    RGWLib() : main(this), fe(nullptr)
      {}
    // 组件的显式关停由 stop 负责。
    ~RGWLib() {}

    // 借用主程序已打开的存储驱动来分配请求号和访问用户。
    rgw::sal::Driver* get_driver() { return main.get_driver(); }

    // 文件操作通过该入口同步执行请求或分阶段写入。
    RGWLibFrontend* get_fe() { return fe; }

    // 挂载时可借用主程序配置的外部认证助手。
    rgw::LDAPHelper* get_ldh() { return main.get_ldh(); }
    // 日志接口借用上下文，不增加引用计数。
    CephContext *get_cct() const override { return cct.get(); }
    unsigned get_subsys() const { return ceph_subsys_rgw; }
    std::ostream& gen_prefix(std::ostream& out) const { return out << "lib rgw: "; }

    // 注册库前端供后续挂载和请求分派使用。
    void set_fe(RGWLibFrontend* fe);

    // 无显式启动参数时仍由协议类型决定前端配置。
    int init(ProtocolType protocol_type);
    // 接收可由全局初始化解析的参数列表，返回启动状态。
    int init(std::vector<const char *>& args, ProtocolType protocol_type);
    // 经主程序关闭组件并撤销异步信号处理。
    int stop();
  };

  // 文件接口和请求构造器共享已初始化的库实例。
  extern RGWLib* g_rgwlib;

/* request interface */

  // 用进程内环境适配网关客户端接口，供通用请求状态读取。
  class RGWLibIO : public rgw::io::BasicClient,
                   public rgw::io::Accounter
  {
    // 保存用户信息副本，与请求持有的存储用户对象分开。
    RGWUserInfo user_info;
    // 环境字符串需覆盖借用它的请求状态的使用期。
    RGWEnv env;
  public:
    // 默认提供空主机名，让缺少网络请求头的调用也能构造请求信息。
    RGWLibIO() {
      get_env().set("HTTP_HOST", "");
    }
    // 从调用者复制用户资料，此构造路径未设置主机名。
    explicit RGWLibIO(const RGWUserInfo &_user_info)
      : user_info(_user_info) {}

    // 用当前上下文初始化环境配置。
    int init_env(CephContext *cct) override {
      env.init(cct);
      return 0;
    }

    // 返回内部缓存的只读引用，更新用户后内容随之变化。
    const RGWUserInfo& get_user() {
      return user_info;
    }

    // 仅在驱动成功加载指定用户后替换缓存。
    int set_uid(rgw::sal::Driver* driver, const rgw_user& uid);

    // 写接口按字节指定缓冲区长度。
    int write_data(const char *buf, int len);
    // 读取接口由调用方提供目标缓冲区和容量。
    int read_data(char *buf, int len);
    // 状态码与对应名称由同一接口接收。
    int send_status(int status, const char *status_name);
    // 声明继续接收请求体的中间状态接口。
    int send_100_continue();
    // 标识响应头阶段结束的接口。
    int complete_header();
    // 响应体长度以字节计。
    int send_content_length(uint64_t len);

    // 返回可修改的环境，供分派前补齐请求字段。
    RGWEnv& get_env() noexcept override {
      return env;
    }

    // 库请求收尾无需刷新网络缓冲区，返回零。
    size_t complete_request() override { /* XXX */
      return 0;
    };

    // 此适配器忽略字节统计开关。
    void set_account(bool) override {
      return;
    }

    // 返回零表示这里没有累计发送量。
    uint64_t get_bytes_sent() const override {
      return 0;
    }

    // 接收量也不从文件操作的数据长度推导。
    uint64_t get_bytes_received() const override {
      return 0;
    }

  }; /* RGWLibIO */

  // 保留库路径的管理器类型，具体操作由请求自身携带。
  class RGWRESTMgr_Lib : public RGWRESTMgr {
  public:
    RGWRESTMgr_Lib() {}
    ~RGWRESTMgr_Lib() override {}
  }; /* RGWRESTMgr_Lib */

  // 库处理器复用通用请求状态，使用挂载侧提供的用户。
  class RGWHandler_Lib : public RGWHandler {
    friend class RGWRESTMgr_Lib;
  public:

    // 设置权限掩码和所有者，资源权限仍需由操作检查。
    int authorize(const DoutPrefixProvider *dpp, optional_yield y) override;

    RGWHandler_Lib() {}
    ~RGWHandler_Lib() override {}
    // 解析派生类填好的相对路径和参数，补齐桶名、对象键及版本。
    static int init_from_header(rgw::sal::Driver* driver,
				req_state *s);
  }; /* RGWHandler_Lib */

  // 同一实例兼作请求和处理器，具体派生类还要提供操作实现。
  class RGWLibRequest : public RGWRequest,
			public RGWHandler_Lib {
  private:
    // 构造后暂存用户，初始化时与请求状态中的用户指针交换。
    std::unique_ptr<rgw::sal::User> tuser; // Don't use this.  It's empty except during init.
  public:
    // 借用创建请求时传入的上下文来初始化本次调用。
    CephContext* cct;

    /* unambiguously return req_state */
    // 显式选择请求基类的状态指针，避免与处理器成员混淆。
    inline req_state* get_state() { return this->RGWRequest::s; }

    // 从驱动分配请求序号并接管调用者移入的用户。
    RGWLibRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user)
      :  RGWRequest(g_rgwlib->get_driver()->get_new_req_id()),
	 tuser(std::move(_user)), cct(_cct)
      {}

  // 库处理器无需额外的认证后初始化。
  int postauth_init(optional_yield) override { return 0; }

    /* descendant equivalent of *REST*::init_from_header(...):
     * prepare request for execute()--should mean, fixup URI-alikes
     * and any other expected stat vars in local req_state, for
     * now */
    // 派生类先把文件操作转换为请求方法、路径等字段。
    virtual int header_init() = 0;

    /* descendant initializer responsible to call RGWOp::init()--which
     * descendants are required to inherit */
    // 派生类负责将操作基类绑定到同一请求状态。
    virtual int op_init() = 0;

    // 保留处理器基类的初始化重载。
    using RGWHandler::init;

    // 绑定两个基类并移交用户，路径解析失败也不会把用户交换回来。
    int init(const RGWEnv& rgw_env, rgw::sal::Driver* _driver,
	     RGWLibIO* io, req_state* _s) {

      // 请求端保存状态供 get_state 访问。
      RGWRequest::init_state(_s);
      // 处理器端绑定同一状态以及驱动和客户端。
      RGWHandler::init(_driver, _s, io);

      // 用同一序号产生区域内的请求标识和事务标识。
      get_state()->req_id = driver->zone_unique_id(id);
      get_state()->trans_id = driver->zone_unique_trans_id(id);
      // 先取出租户，交换后原用户由状态持有。
      get_state()->bucket_tenant = tuser->get_tenant();
      // 交换唯一指针，后续认证从状态读取用户。
      get_state()->set_user(tuser);

      ldpp_dout(_s, 2) << "initializing for trans_id = "
	  << get_state()->trans_id.c_str() << dendl;

      // 先由具体操作构造路径，失败时保留其错误。
      int ret = header_init();
      // 只有派生类成功填好字段才运行公共解析。
      if (ret == 0) {
	ret = init_from_header(driver, _s);
      }
      return ret;
    }

    // 返回真时读取权限只需构造桶策略。
    virtual bool only_bucket() = 0;

    // 按资源范围加载策略，并将缺失策略数据映射为拒绝访问。
    int read_permissions(RGWOp *op, optional_yield y) override;

  }; /* RGWLibRequest */

  // 分段请求把环境和状态保存在对象内，跨越多次文件写调用。
  class RGWLibContinuedReq : public RGWLibRequest {
    // 先构造客户端，让后声明的状态能借用其环境。
    RGWLibIO io_ctx;
    // 状态随请求对象销毁，结束阶段仍能读取启动时的上下文。
    req_state rstate;
  public:

    // 创建持久状态并提前接好两个基类，目标解析留给启动阶段。
    RGWLibContinuedReq(CephContext* _cct, const RGWProcessEnv& penv,
		       std::unique_ptr<rgw::sal::User> _user)
      :  RGWLibRequest(_cct, std::move(_user)), io_ctx(),
	 rstate(_cct, penv, &io_ctx.get_env(), id)
      {
	// 用请求上下文初始化成员客户端。
	io_ctx.init(_cct);

	// 将请求与处理器同时指向成员状态。
	RGWRequest::init_state(&rstate);
	RGWHandler::init(g_rgwlib->get_driver(), &rstate, &io_ctx);

	// 在分段执行前建立贯穿各次调用的标识。
	get_state()->req_id = driver->zone_unique_id(id);
	get_state()->trans_id = driver->zone_unique_trans_id(id);

	ldpp_dout(get_state(), 2) << "initializing for trans_id = "
	    << get_state()->trans_id.c_str() << dendl;
      }

    // 返回处理器绑定的借用驱动。
    inline rgw::sal::Driver* get_driver() { return driver; }
    // 启动阶段复用成员客户端，不能换成栈上临时对象。
    inline RGWLibIO& get_io() { return io_ctx; }

    // 禁止经此无参入口一次性执行分段请求。
    virtual int execute() final { ceph_abort(); }
    // 权限及参数检查通过后开始操作。
    virtual int exec_start() = 0;
    // 每次准备好一段数据后由文件层继续执行。
    virtual int exec_continue() = 0;
    // 文件层结束事务时取得最终阶段的返回码。
    virtual int exec_finish() = 0;

  }; /* RGWLibContinuedReq */

} /* namespace rgw */
