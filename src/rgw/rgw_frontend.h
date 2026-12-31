// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include <string>
#include <vector>

#include "common/RWLock.h"

#include "rgw_request.h"
#include "rgw_process.h"
#include "rgw_process_env.h"
#include "rgw_realm_reloader.h"

#include "rgw_auth_registry.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_sal_rados.h"
#endif

#define dout_context g_ceph_context

namespace rgw::dmclock {
  class SyncScheduler;
  class ClientConfig;
  class SchedulerCtx;
}

// 保存单个网关前端实例的原始描述及解析结果。
class RGWFrontendConfig {
  // 原始文本保留调用方给出的选项，不随默认值合并而改变。
  std::string config;
  // 多值表允许同名参数并存，单值接口只取一项。
  std::multimap<std::string, std::string> config_map;
  // 首个配置项供应用选择前端实现和对应默认配置。
  std::string framework;

  // 向目标表追加选项，遇到无法解析的赋值项返回负值。
  int parse_config(const std::string& config,
                   std::multimap<std::string, std::string>& config_map);

public:
  // 先保存描述，实际拆分推迟到显式初始化。
  explicit RGWFrontendConfig(const std::string& config)
    : config(config) {
  }

  // 解析保留的配置并将负错误码传给创建前端的调用方。
  int init() {
    const int ret = parse_config(config, config_map);
    return ret < 0 ? ret : 0;
  }

  // 合并未指定的键，保留实例显式配置。
  void set_default_config(RGWFrontendConfig& def_conf);

  // 用空可选值表示缺项，允许返回已配置的空串。
  std::optional<std::string> get_val(const std::string& key);

  // 命中时返回真，缺失时写入默认字符串并返回假。
  bool get_val(const std::string& key,
               const std::string& def_val,
               std::string* out);
  // 缺项和成功均返回假，整数解析出错时返回真。
  bool get_val(const std::string& key, int def_val, int *out);

  // 只需要最终字符串时忽略是否使用了默认值。
  std::string get_val(const std::string& key,
                      const std::string& def_val) {
    std::string out;
    // 复用带输出参数的查询以保持相同的缺项语义。
    get_val(key, def_val, &out);
    return out;
  }

  // 返回原始描述的借用引用。
  const std::string& get_config() {
    return config;
  }

  // 允许按键遍历全部同名项，也允许调用方修改解析表。
  std::multimap<std::string, std::string>& get_config_map() {
    return config_map;
  }

  // 返回应用选择前端类型时使用的框架名。
  std::string get_framework() const {
    return framework;
 }
};

// 统一各协议入口的初始化、运行、退出和配置重载接口。
class RGWFrontend {
public:
  // 允许应用通过基类指针释放具体前端资源。
  virtual ~RGWFrontend() {}

  // 为启动准备资源，负值会中止该前端的启动流程。
  virtual int init() = 0;

  // 初始化成功后启动服务，返回值反映启动结果。
  virtual int run() = 0;
  // 通知前端停止，具体退出动作由实现决定。
  virtual void stop() = 0;
  // 在资源销毁前等待已启动的执行线程退出。
  virtual void join() = 0;

  // 配置切换前给具体前端暂停工作的机会。
  virtual void pause_for_new_config() = 0;
  // 新环境就绪后通知前端恢复工作。
  virtual void unpause_with_new_config() = 0;
};


// 为使用 RGWProcess 的入口提供控制线程和线程池管理。
class RGWProcessFrontend : public RGWFrontend {
protected:
  // 借用应用解析好的前端配置。
  RGWFrontendConfig* conf;
  // 具体前端初始化时创建，由本基类释放。
  RGWProcess* pprocess;
  // 共享应用环境，进程通过它访问驱动等请求依赖。
  RGWProcessEnv& env;
  // 运行时创建的控制线程持有进程指针。
  RGWProcessControlThread* thread;

public:
  // 构造时只绑定环境和配置，进程和控制线程分阶段建立。
  RGWProcessFrontend(RGWProcessEnv& pe, RGWFrontendConfig* _conf)
    : conf(_conf), pprocess(nullptr), env(pe), thread(nullptr) {
  }

  // 调用方等待线程退出后，先释放线程对象再释放它引用的进程。
  ~RGWProcessFrontend() override {
    delete thread;
    delete pprocess;
  }

  // 让专用控制线程执行具体进程的运行入口。
  int run() override {
    // 派生类必须在初始化阶段提供有效进程。
    ceph_assert(pprocess); /* should have initialized by init() */
    // 线程入口会调用该进程的 run 方法。
    thread = new RGWProcessControlThread(pprocess);
    // 创建线程后返回，进程工作在该线程中继续。
    thread->create("rgw_frontend");
    return 0;
  }

  // 关闭进程套接字并通知控制线程停止。
  void stop() override;

  // 等待控制线程返回，要求此前已经成功启动。
  void join() override {
    thread->join();
  }

  // 由进程暂停其工作线程池，控制线程对象继续保留。
  void pause_for_new_config() override {
    pprocess->pause();
  }

  // 让同一工作线程池在配置更新后恢复运行。
  void unpause_with_new_config() override {
    pprocess->unpause_with_new_config();
  }
}; /* RGWProcessFrontend */

class RGWLoadGenFrontend : public RGWProcessFrontend, public DoutPrefixProvider {
public:
  RGWLoadGenFrontend(RGWProcessEnv& pe, RGWFrontendConfig *_conf)
    : RGWProcessFrontend(pe, _conf) {}

  CephContext *get_cct() const {
    return env.driver->ctx();
  }

  unsigned get_subsys() const
  {
    return ceph_subsys_rgw;
  }

  std::ostream& gen_prefix(std::ostream& out) const
  {
    return out << "rgw loadgen frontend: ";
  }

  int init() override {
    int num_threads;
    conf->get_val("num_threads", g_conf()->rgw_thread_pool_size, &num_threads);
    std::string uri_prefix;
    conf->get_val("prefix", "", &uri_prefix);

    RGWLoadGenProcess *pp = new RGWLoadGenProcess(
        g_ceph_context, env, num_threads, std::move(uri_prefix), conf);

    pprocess = pp;

    std::string uid_str;
    conf->get_val("uid", "", &uid_str);
    if (uid_str.empty()) {
      derr << "ERROR: uid param must be specified for loadgen frontend"
	   << dendl;
      return -EINVAL;
    }

    rgw_user uid(uid_str);
    std::unique_ptr<rgw::sal::User> user = env.driver->get_user(uid);

    int ret = user->load_user(this, null_yield);
    if (ret < 0) {
      derr << "ERROR: failed reading user info: uid=" << uid << " ret="
	   << ret << dendl;
      return ret;
    }

    auto aiter = user->get_info().access_keys.begin();
    if (aiter == user->get_info().access_keys.end()) {
      derr << "ERROR: user has no S3 access keys set" << dendl;
      return -EINVAL;
    }

    pp->set_access_key(aiter->second);

    return 0;
  }
}; /* RGWLoadGenFrontend */

// FrontendPauser implementation for RGWRealmReloader
// 将域配置重载通知按顺序分发给各前端及可选的附加参与者。
class RGWFrontendPauser : public RGWRealmReloader::Pauser {
  // 引用应用维护的前端列表，不接管各前端的生命周期。
  std::vector<RGWFrontend*> &frontends;
  // 可选的后续暂停对象，应用可在此接入周期推送器。
  RGWRealmReloader::Pauser* pauser;

 public:
  // 保留列表引用，未传额外参与者时只通知前端。
  RGWFrontendPauser(std::vector<RGWFrontend*> &frontends,
                    RGWRealmReloader::Pauser* pauser = nullptr)
    : frontends(frontends), pauser(pauser) {}

  // 在重载前依次调用每个前端各自的暂停实现。
  void pause() override {
    for (auto frontend : frontends)
      frontend->pause_for_new_config();
    // 如有附加参与者，在前端之后暂停它。
    if (pauser)
      pauser->pause();
  }
  // 前端通过共享环境恢复，额外参与者直接接收新驱动。
  void resume(rgw::sal::Driver* driver) override {
    // 按列表顺序恢复各入口，具体实现可以忽略该通知。
    for (auto frontend : frontends)
      frontend->unpause_with_new_config();
    // 仅在注册了额外参与者时向它转交驱动。
    if (pauser)
      pauser->resume(driver);
  }
};
