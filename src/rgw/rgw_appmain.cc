// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <set>
#include <boost/intrusive/list.hpp>
#include "global/global_init.h"
#include "global/signal_handler.h"
#include "common/admin_socket.h"
#include "common/cmdparse.h"
#include "common/config.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "common/TracepointProvider.h"
#include "common/numa.h"
#include "common/split.h"
#include "include/compat.h"
#include "include/str_list.h"
#include "include/stringify.h"
#include "rgw_kms_cache.h"
#include "rgw_main.h"
#include "rgw_asio_thread.h"
#include "rgw_common.h"
#include "rgw_sal.h"
#include "rgw_sal_config.h"
#include "rgw_period_pusher.h"
#include "rgw_realm_reloader.h"
#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_swift.h"
#include "rgw_rest_admin.h"
#include "rgw_rest_info.h"
#include "rgw_rest_usage.h"
#include "rgw_rest_account.h"
#include "rgw_rest_bucket.h"
#include "rgw_rest_metadata.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_rest_log.h"
#endif
#include "rgw_rest_config.h"
#include "rgw_rest_realm.h"
#include "rgw_rest_ratelimit.h"
#include "rgw_rest_zero.h"
#include "rgw_rest_restore.h"
#include "rgw_swift_auth.h"
#include "rgw_log.h"
#include "rgw_lib.h"
#include "rgw_frontend.h"
#include "rgw_lib_frontend.h"
#include "rgw_tools.h"
#include "rgw_resolve.h"
#include "rgw_process.h"
#include "rgw_frontend.h"
#include "rgw_http_client_curl.h"
#include "rgw_kmip_client.h"
#include "rgw_kmip_client_impl.h"
#include "rgw_perf_counters.h"
#include "rgw_signal.h"
#ifdef WITH_ARROW_FLIGHT
#include "rgw_flight_frontend.h"
#endif
#include "rgw_asio_frontend.h"
#include "rgw_dmclock_scheduler_ctx.h"
#include "rgw_lua.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_dedup.h"
#endif
#ifdef WITH_RADOSGW_DBSTORE
#include "rgw_sal_dbstore.h"
#endif
#include "rgw_cuobj.h"
#include "rgw_lua_background.h"
#include "services/svc_zone.h"
#ifdef WITH_RADOSGW_LANCEDB
#include "rgw_s3vector_background.h"
#endif

#ifdef HAVE_SYS_PRCTL_H
#include <sys/prctl.h>
#endif

#define dout_subsys ceph_subsys_rgw

using namespace std;
using TOPNSPC::common::cmd_getval;

namespace {
  TracepointProvider::Traits rgw_op_tracepoint_traits(
    "librgw_op_tp.so", "rgw_op_tracing");
  TracepointProvider::Traits rgw_rados_tracepoint_traits(
    "librgw_rados_tp.so", "rgw_rados_tracing");

} // anonymous namespace

// 保存文件日志接收端的进程级指针，实际接收端加入操作日志分发器。
OpsLogFile* rgw::AppMain::ops_log_file;

// 保存调用上下文并准备延迟创建的事件线程池。
rgw::AppMain::AppMain(const DoutPrefixProvider* dpp) : dpp(dpp), context_pool(dpp) {}

rgw::AppMain::~AppMain()
{
  unregister_heap_profiler_hook();
}

void rgw::AppMain::unregister_heap_profiler_hook()
{
  if (heap_profiler_hook) {
    g_ceph_context->get_admin_socket()->unregister_commands(heap_profiler_hook);
    delete heap_profiler_hook;
    heap_profiler_hook = nullptr;
  }
}


// Helper methods for instance and protocol handling
// 库实例沿用宿主进程，选择默认入口和设置线程亲和性时需要区分。
bool rgw::AppMain::is_library_instance() const {
  return instance_type == InstanceType::Library;
}

// 按实例采用的协议判断，具体是否配置 HTTP 监听端另行记录。
bool rgw::AppMain::is_http_protocol() const {
  return protocol_type == ProtocolType::HTTP_S3;
}

// 为不同协议选取配置键前缀，未单列的协议沿用通用前缀。
std::string rgw::AppMain::get_config_prefix() const {
  switch (protocol_type) {
    case ProtocolType::NFS: return "rgw_nfs";
    case ProtocolType::SMB: return "rgw_smb";
    case ProtocolType::HTTP_S3:
    default: return "rgw";
  }
}

// 生成库默认入口及服务登记使用的名称，注意与配置键的下划线写法不同。
std::string rgw::AppMain::get_frontend_name() const {
  switch (protocol_type) {
    case ProtocolType::NFS: return "rgw-nfs";
    case ProtocolType::SMB: return "rgw-smb";
    case ProtocolType::HTTP_S3:
    default: return "rgw";
  }
}


// 第一阶段只收集前端配置并兼容旧区域参数，驱动和认证策略稍后建立。
void rgw::AppMain::init_frontends1(InstanceType inst_type, ProtocolType proto_type)
{
  // 保存启动方传入的实例模式和协议，供后续存储与前端初始化复用。
  this->instance_type = inst_type;
  this->protocol_type = proto_type;

  // HTTP 使用通用配置键，NFS 和 SMB 各自读取对应的前端列表。
  std::string fe_key = (protocol_type == ProtocolType::HTTP_S3)
                       ? "rgw_frontends"
                       : get_config_prefix() + "_frontends";

  std::vector<std::string> frontends;
  // 先取出完整配置串，保留每项中的框架参数。
  std::string rgw_frontends_str = g_conf().get_val<string>(fe_key);
  // 在拆分前展开此阶段可用的配置变量。
  g_conf().early_expand_meta(rgw_frontends_str, &cerr);
  // 逗号分隔不同前端，单个前端的参数留给配置对象解析。
  get_str_vec(rgw_frontends_str, ",", frontends);

  /* default frontends */
  // 库实例即使已有其他配置也检查是否包含协议默认入口。
  if (is_library_instance()) {
    std::string default_fe = get_frontend_name();
    // 按整项字符串比较，带附加参数的项与裸框架名并不相等。
    auto is_default = [&default_fe](const auto& s){return s == default_fe;};
    // 缺少完全匹配项时才追加默认名称。
    if (std::find_if(frontends.begin(), frontends.end(), is_default) == frontends.end()) {
      frontends.push_back(default_fe);
    }
  } else {
    // 非库实例仅在配置列表为空时补入 Beast。
    if (frontends.empty()) {
      frontends.push_back("beast");
    }
  }

  // 逐项识别 HTTP 入口并建立配置对象，个别解析失败可跳过。
  for (auto &f : frontends) {
    // 这里按子串提前标记 HTTP 能力，尚未验证框架或绑定端口。
    if (f.find("beast") != string::npos) {
      have_http_frontend = true;
      if (f.find("port") != string::npos) {
        // check for the most common ws problems
        if ((f.find("port=") == string::npos) ||
            (f.find("port= ") != string::npos)) {
          derr <<
    R"(WARNING: radosgw frontend config found unexpected spacing around 'port'
    (ensure frontend port parameter has the form 'port=80' with no spaces
    before or after '='))"
               << dendl;
        }
      }
    } else {
      // 旧框架名也会触发 API 注册，第二阶段仍要另行匹配可用实现。
      if (f.find("civetweb") != string::npos) {
        have_http_frontend = true;
      }
    } /* fe !beast */

    // 每项独立保存原始配置和解析出的框架参数。
    RGWFrontendConfig *config = new RGWFrontendConfig(f);
    // 将框架名和选项拆开供第二阶段按框架合并默认值。
    int r = config->init();
    // 失败时释放尚未登记的配置，仅跳过这一项。
    if (r < 0) {
      delete config;
      cerr << "ERROR: failed to init config: " << f << std::endl;
      continue;
    }

    // 保存配置指针以便在所有前端销毁后统一释放。
    fe_configs.push_back(config);
    // 用多重映射按框架索引，同名的多个监听配置都能进入第二阶段。
    fe_map.insert(
        pair<string, RGWFrontendConfig *>(config->get_framework(), config));
  } /* for each frontend */

  // maintain existing region root pool for new multisite objects
  // 存在旧区域根池时，分别补齐未指定的新多站点元数据池。
  if (!g_conf()->rgw_region_root_pool.empty()) {
    const char *root_pool = g_conf()->rgw_region_root_pool.c_str();
    // 已显式指定的区域组根池优先于旧值。
    if (g_conf()->rgw_zonegroup_root_pool.empty()) {
      g_conf().set_val_or_die("rgw_zonegroup_root_pool", root_pool);
    }
    // 周期对象的根池独立判断是否需要继承。
    if (g_conf()->rgw_period_root_pool.empty()) {
      g_conf().set_val_or_die("rgw_period_root_pool", root_pool);
    }
    // 域对象也只在缺少新配置时沿用旧根池。
    if (g_conf()->rgw_realm_root_pool.empty()) {
      g_conf().set_val_or_die("rgw_realm_root_pool", root_pool);
    }
  }

  // for region -> zonegroup conversion (must happen before
  // common_init_finish())
  // 在公共初始化完成前将旧区域名补作区域组名，保留显式新值。
  if (!g_conf()->rgw_region.empty() && g_conf()->rgw_zonegroup.empty()) {
    g_conf().set_val_or_die("rgw_zonegroup", g_conf()->rgw_region.c_str());
  }
} /* init_frontends1 */

// 按配置尝试设置守护进程线程的 CPU 亲和性，失败不阻断启动。
void rgw::AppMain::init_numa()
{
  // 库实例直接返回，避免修改宿主进程其他线程的调度范围。
  if (is_library_instance()) {
    return;
  }

  // 读取目标 NUMA 节点编号，负数表示跳过绑定。
  int numa_node = g_conf().get_val<int64_t>("rgw_numa_node");
  size_t numa_cpu_set_size = 0;
  cpu_set_t numa_cpu_set;

  // 仅为非负节点查询可用 CPU 掩码和范围。
  if (numa_node >= 0) {
    // 同时取得掩码及亲和性接口所需的范围参数。
    int r = get_numa_node_cpu_set(numa_node, &numa_cpu_set_size, &numa_cpu_set);
    // 查询失败时不使用未取得的掩码，继续后续初始化。
    if (r < 0) {
      dout(1) << __func__ << " unable to determine rgw numa node " << numa_node
              << " CPUs" << dendl;
      numa_node = -1;
    } else {
      // 将该节点的 CPU 范围应用到进程已有线程。
      r = set_cpu_affinity_all_threads(numa_cpu_set_size, &numa_cpu_set);
      // 设置失败只报告错误，调用方不据此退出。
      if (r < 0) {
        derr << __func__ << " failed to set numa affinity: " << cpp_strerror(r)
        << dendl;
      }
    }
  } else {
    dout(1) << __func__ << " not setting numa affinity" << dendl;
  }
} /* init_numa */

// 先取得站点配置，再用它建立供请求处理共享的存储驱动。
int rgw::AppMain::init_storage()
{
  // 配置存储和对象存储分别选择，前者负责加载站点元数据。
  auto config_store_type = g_conf().get_val<std::string>("rgw_config_store");
  // 由应用持有配置存储对象，后续环境仅借用它。
  cfgstore = DriverManager::create_config_store(dpp, config_store_type);
  // 无法创建配置存储时还不能解析站点，统一返回输入输出错误。
  if (!cfgstore) {
    return -EIO;
  }
  // 将非拥有指针交给进程环境，供驱动初始化和域重载使用。
  env.cfgstore = cfgstore.get();

  // 在启动调用线程同步加载站点，不传请求协程。
  int r = site.load(dpp, null_yield, cfgstore.get());
  // 保留站点加载的具体错误码，避免继续构造驱动。
  if (r < 0) {
    return r;
  }
  // 站点成功加载后再把引用暴露给请求环境。
  env.site = &site;

  // Helper lambda to get thread config flag based on protocol type
  // 这一层只判断协议是否允许运行指定后台任务。
  auto get_thread_flag = [this](const char* thread_type) -> bool {
    // HTTP 路径无需协议级开关，仍受下方各全局开关约束。
    if (protocol_type == ProtocolType::HTTP_S3) {
      return true;  // HTTP/S3 always runs threads if enabled
    }

    // NFS 按垃圾回收、生命周期、恢复、配额和同步分别读取许可。
    if (protocol_type == ProtocolType::NFS) {
      if (strcmp(thread_type, "gc") == 0) return g_conf()->rgw_nfs_run_gc_threads;
      if (strcmp(thread_type, "lc") == 0) return g_conf()->rgw_nfs_run_lc_threads;
      if (strcmp(thread_type, "restore") == 0) return g_conf()->rgw_nfs_run_restore_threads;
      if (strcmp(thread_type, "quota") == 0) return g_conf()->rgw_nfs_run_quota_threads;
      if (strcmp(thread_type, "sync") == 0) return g_conf()->rgw_nfs_run_sync_thread;
      // NFS 未识别的任务名默认不启动。
      return false;
    // SMB 使用独立配置，避免沿用 NFS 实例的后台任务选择。
    } else if (protocol_type == ProtocolType::SMB) {
      if (strcmp(thread_type, "gc") == 0) return g_conf()->rgw_smb_run_gc_threads;
      if (strcmp(thread_type, "lc") == 0) return g_conf()->rgw_smb_run_lc_threads;
      if (strcmp(thread_type, "restore") == 0) return g_conf()->rgw_smb_run_restore_threads;
      if (strcmp(thread_type, "quota") == 0) return g_conf()->rgw_smb_run_quota_threads;
      if (strcmp(thread_type, "sync") == 0) return g_conf()->rgw_smb_run_sync_thread;
      // SMB 同样拒绝未列出的任务类型。
      return false;
    }
    // 其他协议不额外限制全局开关。
    return true;  // Default to true
  };

  // 垃圾回收须同时通过全局和协议两层开关。
  auto run_gc = g_conf()->rgw_enable_gc_threads && get_thread_flag("gc");
  // 生命周期扫描按本协议的独立许可决定。
  auto run_lc = g_conf()->rgw_enable_lc_threads && get_thread_flag("lc");
  // 恢复后台任务与生命周期扫描可分别启停。
  auto run_restore = g_conf()->rgw_enable_restore_threads && get_thread_flag("restore");
  // 配额线程只有在两级配置都允许时启动。
  auto run_quota = g_conf()->rgw_enable_quota_threads && get_thread_flag("quota");
  // 多站点同步还受全局同步线程选项控制。
  auto run_sync = g_conf()->rgw_run_sync_thread && get_thread_flag("sync");

  // 按非管理工具模式解析网关的数据存储配置。
  DriverManager::Config cfg = DriverManager::get_config(false, g_ceph_context);
  // 用共享事件循环和已加载站点创建驱动，把各类后台任务选择传给存储层。
  env.driver = DriverManager::get_storage(dpp, dpp->get_cct(),
          cfg,
          *context_pool,
          site,
          run_gc,
          run_lc,
          run_restore,
          run_quota,
          run_sync,
          // 动态分片单独取配置，通知和桶日志线程在这里显式请求启用。
          g_conf().get_val<bool>("rgw_dynamic_resharding"),
          true, // run notification thread
          true, // run bucket-logging thread
          // 允许后台任务，启动阶段同步初始化并传入前面创建的配置存储。
          true, null_yield, env.cfgstore,
          g_conf()->rgw_cache_enabled);
  // 空驱动无法为后续 REST 初始化提供区域信息，向启动方报告失败。
  if (!env.driver) {
    return -EIO;
  }
  return 0;
} /* init_storage */

// 在客户端登记活跃请求之前建立网关计数器。
void rgw::AppMain::init_perfcounters()
{
  (void) rgw_perf_start(dpp->get_cct());
} /* init_perfcounters */

// 为网关主动发起的外部请求建立解析、HTTP 和密钥管理客户端。
void rgw::AppMain::init_http_clients()
{
  // 先初始化名称解析服务。
  rgw_init_resolver();
  // 准备进程级 curl 状态和可复用的句柄。
  rgw::curl::setup_curl(fe_map);
  // 启动网关外发 HTTP 请求所用的客户端设施。
  rgw_http_client_init(dpp->get_cct());
  // 将具体密钥管理器交给 KMIP 客户端入口。
  rgw_kmip_client_init(*new RGWKMIPManagerImpl(dpp->get_cct()));
} /* init_http_clients */

// 根据 HTTP 前端标记和 API 配置建立 REST 资源树。
void rgw::AppMain::cond_init_apis() 
{
   // 即使没有 HTTP 入口也先按当前区域组初始化公共属性和域名映射。
   rgw_rest_init(g_ceph_context, env.driver->get_zone()->get_zonegroup());

  // 只有第一阶段识别到 HTTP 框架才挂载协议管理器。
  if (have_http_frontend) {
    // 将启用列表拆分成独立协议名。
    const auto apis = ceph::split(g_conf()->rgw_enable_apis);

    std::set<std::string> apis_set;
    // 去重后按成员关系决定各功能是否开放。
    apis_set.insert(apis.begin(), apis.end());

    /* warn about insecure keystone secret config options */
    if (!g_ceph_context->_conf->rgw_keystone_admin_password.empty()) {
      dout(0)
          << "WARNING: The use of rgw_keystone_admin_password should be avoided as "
             "it can expose the plaintext password. Prefer the rgw_keystone_admin_password_path "
             "option which read the password from a file."
          << dendl;
    }

    // S3 website mode is a specialization of S3
    // 网站模式本身就能触发 S3 管理器注册。
    const bool s3website_enabled = apis_set.contains("s3website");
    // 控制面、令牌服务和身份管理开关传给同一个 S3 管理器。
    const bool s3control_enabled = apis_set.contains("s3control");
    const bool sts_enabled = apis_set.contains("sts");
    const bool iam_enabled = apis_set.contains("iam");
    // 发布订阅的两个配置名称任一存在即可启用对应功能。
    const bool pubsub_enabled =
        apis_set.contains("pubsub") || apis_set.contains("notifications");
    // 向量接口也作为 S3 管理器的可选能力传入。
    const bool s3vectors_enabled = apis_set.contains("s3vectors");
    // Swift API entrypoint could placed in the root instead of S3
    // 是否占用根路径只看 Swift 前缀，此时尚未检查 Swift API 开关。
    const bool swift_at_root = g_conf()->rgw_swift_url_prefix == "/";
    // 普通 S3 或网站模式任一开启就尝试设置默认管理器。
    if (apis_set.contains("s3") || s3website_enabled) {
      // Swift 前缀占根时跳过 S3 注册，避免两个默认入口竞争。
      if (!swift_at_root) {
        // 未命中显式资源的请求交给默认管理器，允许同步模块按协议包装它。
        rest.register_default_mgr(set_logging(
            rest_filter(env.driver, RGW_REST_S3,
                        new RGWRESTMgr_S3(s3control_enabled, s3website_enabled, sts_enabled,
                                          iam_enabled, pubsub_enabled, s3vectors_enabled))));
      } else {
        // 冲突只报告错误，后面的其他协议仍继续注册。
        derr << "Cannot have the S3 or S3 Website enabled together with "
             << "Swift API placed in the root of hierarchy" << dendl;
      }
    }

    // 启用 Swift 后先建立其子资源，再决定在树中的挂载位置。
    if (apis_set.contains("swift")) {
      RGWRESTMgr_SWIFT* const swift_resource = new RGWRESTMgr_SWIFT;

      // 配置跨域策略后才开放对应的策略文件资源。
      if (! g_conf()->rgw_cross_domain_policy.empty()) {
        swift_resource->register_resource("crossdomain.xml",
                            set_logging(new RGWRESTMgr_SWIFT_CrossDomain));
      }

      // 将健康检查挂在 Swift 子树内。
      swift_resource->register_resource("healthcheck",
                            set_logging(new RGWRESTMgr_SWIFT_HealthCheck));

      // 将能力查询交给 Swift 的信息资源。
      swift_resource->register_resource("info",
                            set_logging(new RGWRESTMgr_SWIFT_Info));

      // 非根前缀下显式注册 Swift 子树，并允许同步模块提供过滤器。
      if (! swift_at_root) {
        rest.register_resource(g_conf()->rgw_swift_url_prefix,
                            set_logging(rest_filter(env.driver, RGW_REST_SWIFT,
                                                    swift_resource)));
      } else {
        // 多区域时提示另需 S3 实例，仍继续设置 Swift 默认入口。
        if (env.driver->get_zone()->get_zonegroup().get_zone_count() > 1) {
          derr << "Placing Swift API in the root of URL hierarchy while running"
              << " multi-site configuration requires another instance of RadosGW"
              << " with S3 API enabled!" << dendl;
        }

        // 根路径模式直接使用 Swift 管理器作为默认分派目标。
        rest.register_default_mgr(set_logging(swift_resource));
      }
    }

    // Swift 认证入口有独立开关和路径，可与数据接口分别注册。
    if (apis_set.contains("swift_auth")) {
      rest.register_resource(g_conf()->rgw_swift_auth_entry,
                set_logging(new RGWRESTMgr_SWIFT_Auth));
    }

    // 管理 API 先构建公共子资源，再交由驱动扩充。
    if (apis_set.contains("admin")) {
      RGWRESTMgr_Admin *admin_resource = new RGWRESTMgr_Admin;
      // 分别为信息、用量、账户和恢复请求绑定处理入口。
      admin_resource->register_resource("info", new RGWRESTMgr_Info);
      admin_resource->register_resource("usage", new RGWRESTMgr_Usage);
      admin_resource->register_resource("account", new RGWRESTMgr_Account);
      admin_resource->register_resource("restore", new RGWRESTMgr_Restore);
      /* Register driver-specific admin APIs */
      // 由实际驱动补充存储后端特有的管理资源。
      env.driver->register_admin_apis(admin_resource);
      // 将组装好的管理子树挂到配置指定的入口。
      rest.register_resource(g_conf()->rgw_admin_entry, admin_resource);
    }

    if (apis_set.contains("zero")) {
      rest.register_resource("zero", new rgw::RESTMgr_Zero());
    }
  } /* have_http_frontend */
} /* init_apis */

// 根据目录服务配置准备 LDAP 辅助对象，本阶段尚无请求用户身份。
void rgw::AppMain::init_ldap()
{
  // 从当前驱动取得连接、绑定和搜索所用的配置。
  CephContext* cct = env.driver->ctx();
  const string &ldap_uri = cct->_conf->rgw_ldap_uri;
  const string &ldap_binddn = cct->_conf->rgw_ldap_binddn;
  const string &ldap_searchdn = cct->_conf->rgw_ldap_searchdn;
  const string &ldap_searchfilter = cct->_conf->rgw_ldap_searchfilter;
  const string &ldap_dnattr = cct->_conf->rgw_ldap_dnattr;
  // 解析服务绑定凭据，供后续创建辅助对象使用。
  std::string ldap_bindpw = parse_rgw_ldap_bindpw(cct);

  // 未配置目录地址时不建立 LDAP 会话。
  if (ldap_uri.empty()) {
    return;
  }

  // 由应用持有携带绑定身份和搜索条件的辅助对象。
  ldh.reset(new rgw::LDAPHelper(ldap_uri, ldap_binddn,
            ldap_bindpw.c_str(), ldap_searchdn, ldap_searchfilter, ldap_dnattr));
  // 初始化后尝试绑定，这里未根据返回值中止启动。
  ldh->init();
  ldh->bind();
} /* init_ldap */

// 为请求收尾准备使用量统计和操作日志接收端。
void rgw::AppMain::init_opslog()
{
  // 用当前驱动初始化使用量记录。
  rgw_log_usage_init(dpp->get_cct(), env.driver);

  // 用一个分发器汇集可选的套接字、文件和存储日志接收端。
  OpsLogManifold *olog_manifold = new OpsLogManifold();
  // 指定套接字路径时按配置的积压容量创建接收端。
  if (!g_conf()->rgw_ops_log_socket_path.empty()) {
    OpsLogSocket *olog_socket =
        new OpsLogSocket(g_ceph_context, g_conf()->rgw_ops_log_data_backlog);
    // 初始化指定路径后再加入日志分发器。
    olog_socket->init(g_conf()->rgw_ops_log_socket_path);
    olog_manifold->add_sink(olog_socket);
  }
  // 文件路径独立控制文件接收端，可与套接字同时启用。
  if (!g_conf()->rgw_ops_log_file_path.empty()) {
    ops_log_file =
        new OpsLogFile(g_ceph_context, g_conf()->rgw_ops_log_file_path,
                       g_conf()->rgw_ops_log_data_backlog);
    // 启动文件接收端后把它交给分发器。
    ops_log_file->start();
    olog_manifold->add_sink(ops_log_file);
  }
  // 即使未配置外部路径也加入面向存储的接收端。
  olog_manifold->add_sink(new OpsLogRados(env.driver));
  // 将分发器交给进程环境，供请求结束时按需记录操作。
  env.olog.reset(olog_manifold);
} /* init_opslog */

// 第二阶段补齐默认配置和共享请求环境，再逐个启动前端。
int rgw::AppMain::init_frontends2(RGWLib* rgwlib)
{
  int r{0};
  vector<string> frontends_def;
  // 获取按框架提供的默认选项，区别于第一阶段的实例列表。
  std::string frontend_defs_str =
    g_conf().get_val<string>("rgw_frontend_defaults");
  // 拆分各框架默认项，后面按框架名匹配。
  get_str_vec(frontend_defs_str, ",", frontends_def);

  // 将进程号与后续前端信息一起用于服务登记。
  service_map_meta["pid"] = stringify(getpid());

  // 默认配置只在合并阶段使用，由局部映射持有。
  std::map<std::string, std::unique_ptr<RGWFrontendConfig> > fe_def_map;
  // 每轮解析一个默认项，失败不影响其他框架。
  for (auto& f : frontends_def) {
    RGWFrontendConfig *config = new RGWFrontendConfig(f);
    // 沿用实例配置解析规则提取框架名和参数。
    int r = config->init();
    // 无效默认项尚未交给智能指针，先释放再跳过。
    if (r < 0) {
      delete config;
      cerr << "ERROR: failed to init default config: " << f << std::endl;
      continue;
    }
    // 同名框架以后出现的默认配置替换先前对象。
    fe_def_map[config->get_framework()].reset(config);
  }

  /* Initialize the registry of auth strategies which will coordinate
   * the dynamic reconfiguration. */
  // 建立认证策略所依赖的隐式租户配置状态。
  implicit_tenant_context.reset(new rgw::auth::ImplicitTenants{g_conf()});
  // 注册配置观察者，让租户规则能随运行时配置更新。
  g_conf().add_observer(implicit_tenant_context.get());

  /* allocate a mime table (you'd never guess that from the name) */
  // 请求处理前准备媒体类型查询表。
  rgw_tools_init(dpp, dpp->get_cct());

  /* Header custom behavior */
  // 登记操作日志需要额外收集的 HTTP 字段。
  rest.register_x_headers(g_conf()->rgw_log_http_headers);

  // 在创建前端调度器前准备共享客户端配置和计数。
  sched_ctx.reset(new rgw::dmclock::SchedulerCtx{dpp->get_cct()});
  // 单独建立请求限速器，调度准入和操作执行前的限速分别判断。
  ratelimiter.reset(new ActiveRateLimiter{dpp->get_cct()});
  // 启动限速器后再将其交给请求环境。
  ratelimiter->start();

  // 仅按配置尝试启动对象传输加速服务。
  if (g_conf().get_val<bool>("rgw_cuobj_enabled")) {
    int cuobj_r = RGWCuObjServer::init(dpp->get_cct());
    // 初始化失败只停用加速，不阻止普通 HTTP 前端启动。
    if (cuobj_r < 0) {
      derr << "WARNING: cuObj RDMA server init failed: " << cuobj_r
           << " (RDMA acceleration disabled)" << dendl;
    }
  }

  // initialize RGWProcessEnv
  // 将已注册协议资源的 REST 分派器交给公共请求入口。
  env.rest = &rest;
  // 用当前驱动和隐式租户配置创建认证策略表，供操作验证请求者。
  env.auth_registry = rgw::auth::StrategyRegistry::create(
      dpp->get_cct(), *implicit_tenant_context, env.driver);
  // 环境借用限速器，生命周期由应用管理。
  env.ratelimiting = ratelimiter.get();

  int fe_count = 0;
  // 按框架索引遍历每份实例配置，跳过的项也占用本轮编号。
  for (multimap<string, RGWFrontendConfig *>::iterator fiter = fe_map.begin();
       fiter != fe_map.end(); ++fiter, ++fe_count) {
    RGWFrontendConfig *config = fiter->second;
    string framework = config->get_framework();

    // 用解析出的框架名查找适用的默认值。
    auto def_iter = fe_def_map.find(framework);
    // 仅补上实例中缺少的键，显式配置保持优先。
    if (def_iter != fe_def_map.end()) {
      config->set_default_config(*def_iter->second);
    }

    // 未识别框架时保留空指针，后面统一跳过。
    RGWFrontend* fe = nullptr;

    if (framework == "loadgen") {
      fe = new RGWLoadGenFrontend(env, config);
    }
    // 精确匹配 Beast 框架后才创建负责 HTTP 连接的前端。
    else if (framework == "beast") {
      // 将进程环境、调度上下文和公共事件循环一起交给 Beast。
      fe = new RGWAsioFrontend(env, config, *sched_ctx, *context_pool);
      // 启用密钥缓存时还需安排过期项清理。
      if (g_conf()->rgw_crypt_s3_kms_cache_enabled) {
        // 异步模式提供线程池执行器，其他模式传入空选项。
        env.kms_cache->initialize_ttl_reaper(
            g_conf()->rgw_beast_enable_async
            ? std::optional(context_pool->get_executor())
                : nullopt);
      }
    }
    // NFS 和 SMB 通过库入口接入，复用同一进程环境。
    else if ((framework == "rgw-nfs") || (framework == "rgw-smb")) {
      fe = new RGWLibFrontend(env, config);
      // 仅库调用方提供实例时才回填对应前端指针。
      if (rgwlib) {
        rgwlib->set_fe(static_cast<RGWLibFrontend*>(fe));
      }
    }
    // 可选的 Flight 实现由编译条件决定，未编入时跳过本项。
    else if (framework == "arrow_flight") {
#ifdef WITH_ARROW_FLIGHT
      int port;
      config->get_val("port", 8077, &port);
      fe = new rgw::flight::FlightFrontend(env, config, port);
#else
      derr << "WARNING: arrow_flight frontend requested, but not included in build; skipping" << dendl;
      continue;
#endif
    }

    // 按遍历编号记录框架及原配置，登记信息本身不能证明监听成功。
    service_map_meta["frontend_type#" + stringify(fe_count)] = framework;
    service_map_meta["frontend_config#" + stringify(fe_count)] = config->get_config();

    // 未创建实现的框架不进入初始化和运行阶段。
    if (! fe) {
      dout(0) << "WARNING: skipping unknown framework: " << framework << dendl;
      continue;
    }

    dout(0) << "starting handler: " << fiter->first << dendl;
    // Beast 在初始化中就开始监听，可能早于全部前端启动完毕。
    int r = fe->init();
    // 初始化错误转为正值返回，本轮对象尚未加入已启动列表。
    if (r < 0) {
      derr << "ERROR: failed initializing frontend" << dendl;
      return -r;
    }
    // 初始化成功后再调用统一运行接口，Beast 此时无需重复提交接收。
    r = fe->run();
    // 运行失败也转换错误符号并结束后续前端启动。
    if (r < 0) {
      derr << "ERROR: failed run" << dendl;
      return -r;
    }

    // 两阶段均通过才登记到停机时遍历的前端列表。
    fes.push_back(fe);
  }

  // 按实例协议确定服务名，与单个监听框架名分开。
  std::string fe_name = get_frontend_name();
  // Skip service map registration for rgw-smb frontend. Since SMB forks a
  // process per client connection, each client-driven RGW init would
  // would create a spurious service entry and inflate the service count.
  // SMB 跳过服务登记，避免每个客户端进程产生独立服务记录。
  if (fe_name != "rgw-smb") {
    // 这里写入外层返回变量，登记失败后仍继续后续初始化。
    r = env.driver->register_to_service_map(dpp, fe_name, service_map_meta);
    if (r < 0) {
      derr << "ERROR: failed to register to service map: " << cpp_strerror(-r) << dendl;
      /* ignore error */
    }
  }
// RADOS 分支在域观察器可用时关联周期推送和配置重载，重载先暂停前端再替换驱动与认证策略。
#ifdef WITH_RADOSGW_RADOS
  if (env.driver->get_name() == "rados") {
    // add a watcher to respond to realm configuration changes
    // if we're part of a realm, add a watcher to respond to configuration changes
    if (const auto& realm = env.site->get_realm(); realm) {
      realm_watcher = env.cfgstore->create_realm_watcher(dpp, null_yield, *realm);
    }
    if (realm_watcher) {
      pusher = std::make_unique<RGWPeriodPusher>(dpp, env.driver, env.cfgstore, null_yield);
      realm_watcher->add_watcher(RGWRealmNotify::ZonesNeedPeriod, *pusher);

      fe_pauser = std::make_unique<RGWFrontendPauser>(fes, pusher.get());
      rgw_pauser = std::make_unique<RGWPauser>();
      rgw_pauser->add_pauser(fe_pauser.get());
      if (env.lua.background) {
        rgw_pauser->add_pauser(env.lua.background);
      }
    if (dedup_background) {
      rgw_pauser->add_pauser(dedup_background.get());
    }
#ifdef WITH_RADOSGW_LANCEDB
    if (s3vector_pauser) {
      rgw_pauser->add_pauser(s3vector_pauser.get());
    }
#endif
      reloader = std::make_unique<RGWRealmReloader>(
          env, *implicit_tenant_context, service_map_meta, rgw_pauser.get(), *context_pool);
      realm_watcher->add_watcher(RGWRealmNotify::Reload, *reloader);
    }
  }
#endif

  // 登记失败时外层错误码仍会返回，守护进程对非零结果调用关闭流程。
  return r;
} /* init_frontends2 */

void rgw::AppMain::init_tracepoints()
{
  TracepointProvider::initialize<rgw_rados_tracepoint_traits>(dpp->get_cct());
  TracepointProvider::initialize<rgw_op_tracepoint_traits>(dpp->get_cct());
  tracing::rgw::tracer.init(dpp->get_cct(), "rgw");
} /* init_tracepoints() */

// 为启用脚本的请求准备管理器及可选的后台执行环境。
void rgw::AppMain::init_lua()
{
  // 全局关闭 Lua 时跳过脚本环境创建。
  if (!g_conf().get_val<bool>("rgw_lua_enable"))
    return;
  rgw::sal::Driver* driver = env.driver;
  // 未启用包管理时安装目录保持为空。
  std::string install_dir;
#ifdef WITH_RADOSGW_LUA_PACKAGES
  rgw::lua::packages_t failed_packages;
  int r = rgw::lua::install_packages(dpp, driver, null_yield, g_conf().get_val<std::string>("rgw_luarocks_location"),
                                     failed_packages, install_dir);
  if (r < 0) {
    ldpp_dout(dpp, 5) << "WARNING: failed to install Lua packages from allowlist. error: " << r
            << dendl;
  }
  for (const auto &p : failed_packages) {
    ldpp_dout(dpp, 5) << "WARNING: failed to install Lua package: " << p
            << " from allowlist" << dendl;
  }
#endif

  // 将驱动提供的脚本管理器交给请求环境，RADOS 分支还会启动后台任务并监听重载。
  env.lua.manager = env.driver->get_lua_manager(install_dir);
#ifdef WITH_RADOSGW_RADOS
  if (driver->get_name() == "rados") { /* Supported for only RadosStore */
    lua_background = std::make_unique<
      rgw::lua::Background>(dpp->get_cct(), env.lua.manager.get());
    lua_background->start();
    env.lua.background = lua_background.get();
    static_cast<rgw::sal::RadosLuaManager*>(env.lua.manager.get())->watch_reload(dpp);
    env.lua.manager.get()->set_lua_background(lua_background.get());
  }
#endif
} /* init_lua */

// 可选的 RADOS 去重任务同时受全局和协议开关控制，启动后登记重载监听。
#ifdef WITH_RADOSGW_RADOS
void rgw::AppMain::init_dedup()
{
  // Helper lambda to get dedup thread config flag based on protocol type
  auto get_dedup_flag = [this]() -> bool {
    if (protocol_type == ProtocolType::HTTP_S3) {
      return true;  // HTTP/S3 always runs dedup threads if enabled
    }

    if (protocol_type == ProtocolType::NFS) {
      return g_conf()->rgw_nfs_run_dedup_threads;
    } else if (protocol_type == ProtocolType::SMB) {
      return g_conf()->rgw_smb_run_dedup_threads;
    }
    return true;  // Default to true
  };

  auto run_dedup = g_conf()->rgw_enable_dedup_threads && get_dedup_flag();

  if (!run_dedup) {
    return;
  }

  rgw::sal::Driver* driver = env.driver;
  if (driver->get_name() == "rados") { /* Supported for only RadosStore */
    try {
      dedup_background = std::make_unique<rgw::dedup::Background>(driver, dpp->get_cct());
      dedup_background->start();
      dedup_background->watch_reload(dpp);
    }
    catch (const std::runtime_error&) {
      ldpp_dout(dpp, 0) << __func__ << "::failed create dedup background job" << dendl;
    }
  }
}
#endif

// 按需创建供 S3 密钥管理使用的缓存。
void rgw::AppMain::init_kms_cache()
{
  // 未启用缓存时不分配对象，前端也应跳过过期清理初始化。
  if (!g_conf().get_val<bool>("rgw_crypt_s3_kms_cache_enabled")) {
    return;
  }
  // 由进程环境持有缓存，过期清理在 Beast 前端创建时配置。
  env.kms_cache = std::make_unique<rgw::kms::KMSCache>(
      dpp->get_cct(), Keyring::get_best());
}

// 启用向量存储支持时用当前驱动初始化后台服务，并保留重载时的暂停对象。
#ifdef WITH_RADOSGW_LANCEDB
void rgw::AppMain::init_s3vector()
{
  s3vector::init(dpp, env.driver);
  s3vector_pauser = std::make_unique<S3VectorPauser>(dpp);
}
#endif

// 按依赖顺序停止重载、前端和后台任务，再回收存储与进程资源。
void rgw::AppMain::shutdown(std::function<void(void)> finalize_async_signals)
{
  // stop the realm reloader. its destructor waits for a reload in progress,
  // which still uses the pausers
  // 先撤销域通知来源，避免关闭过程中再触发更新。
  realm_watcher.reset();
  // 等待已开始的重载退出，此时暂停协调对象还必须存活。
  reloader.reset();
  // 先释放总协调器，再释放它借用的前端暂停对象。
  rgw_pauser.reset();
  fe_pauser.reset();
// RADOS 路径还要停止周期推送，并在驱动存活时注销脚本和去重监听。
#ifdef WITH_RADOSGW_RADOS
  pusher.reset();
  if (env.driver->get_name() == "rados") {
    if (g_conf().get_val<bool>("rgw_lua_enable"))
      static_cast<rgw::sal::RadosLuaManager*>(env.lua.manager.get())->
          unwatch_reload(dpp);

    if (dedup_background) {
      dedup_background->unwatch_reload(dpp);
    }
  }
#endif

  // 向所有已启动前端发出停止请求，连接取消回调仍可能在事件循环中排队。
  for (auto& fe : fes) {
    fe->stop();
  }

  // 只有初始化过缓存才需要停止过期清理。
  if (env.kms_cache) {
    env.kms_cache->stop_ttl_reaper();
  }
  // 释放可选的目录服务辅助对象。
  ldh.reset(nullptr); // deletes ldap helper if it was created
  // 在驱动仍可用时结束使用量记录。
  rgw_log_usage_finalize();

// 先前登记的去重任务在撤销重载监听后才进入关闭阶段。
#ifdef WITH_RADOSGW_RADOS
  if (dedup_background) {
    dedup_background->shutdown();
  }
#endif

  // 若已创建脚本后台任务，在驱动关闭前停止它。
  if (lua_background) {
    lua_background->shutdown();
  }

// 向量后台服务停止后才能释放对应的暂停对象。
#ifdef WITH_RADOSGW_LANCEDB
  s3vector::shutdown();
  s3vector_pauser.reset();
#endif

  // 通知驱动停止服务，此时尚未释放驱动对象。
  env.driver->shutdown();
  // Do this before closing storage so requests don't try to call into
  // closed storage.
  // 释放事件循环工作守卫并等待工作线程退出，避免仍有协程访问即将释放的存储。
  context_pool->finish();

  // 先释放应用持有的配置存储，再关闭数据驱动。
  cfgstore.reset(); // deletes
  DriverManager::close_storage(env.driver);

  // Fe can't be deleted until nobody's exeucting `io_context::run`
  // 等事件线程退出后才可销毁被协程按指针引用的前端。
  for (auto& fe : fes) {
    // 逐个执行前端收尾，随后释放实例。
    fe->join();
    delete fe;
  }

  // 所有借用配置的前端销毁后再逐项释放配置。
  for (auto& fec : fe_configs) {
    delete fec;
  }

  // 交给调用方完成异步信号收尾。
  finalize_async_signals(); // callback

  // 停止可选的对象传输加速服务。
  RGWCuObjServer::shutdown();

  // 释放请求处理阶段建立的媒体类型表。
  rgw_tools_cleanup();
  // 依次关闭解析和外发客户端设施。
  rgw_shutdown_resolver();
  rgw_http_client_cleanup();
  rgw_kmip_client_cleanup();
  // 上层客户端清理后再释放 curl 句柄及全局状态。
  rgw::curl::cleanup_curl();
  // 销毁租户配置对象前先阻止新的配置通知。
  g_conf().remove_observer(implicit_tenant_context.get());
  // 观察者注销后释放应用持有的对象。
  implicit_tenant_context.reset(); // deletes
  heap_releaser = std::jthread{};
  unregister_heap_profiler_hook();
  // 请求处理已退出，此时可撤销网关计数器。
  rgw_perf_stop(g_ceph_context);
  // 在应用其他成员析构前显式释放限速器。
  ratelimiter.reset(); // deletes--ensure this happens before we destruct
} /* AppMain::shutdown */

// 首次访问时创建共享事件线程池，后续调用返回同一实例。
ceph::async::io_context_pool& rgw::AppMain::IOContextPoolHolder::get() {
  // 仅在可选对象尚未构造时读取线程数并启动线程。
  if (!pool_) {
    // 按网关线程池配置构造工作线程及其初始化回调。
    pool_.emplace(
        dpp_->get_cct()->_conf->rgw_thread_pool_size,
        // 每个工作线程进入事件循环前都设置自己的线程局部标记。
        [] { is_asio_thread = true; });
  }
  return *pool_;
}
