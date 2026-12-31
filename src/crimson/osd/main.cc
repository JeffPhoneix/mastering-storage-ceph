// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/types.h>
#include <unistd.h>

#include <iostream>
#include <fstream>
#include <limits>
#include <random>

#include <seastar/core/app-template.hh>
#include <seastar/core/print.hh>
#include <seastar/core/prometheus.hh>
#include <seastar/core/thread.hh>
#include <seastar/http/httpd.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/std-compat.hh>
#include <seastar/core/signal.hh>

#include "auth/KeyRing.h"
#include "common/ceph_argparse.h"
#include "common/config_tracker.h"
#include "crimson/common/buffer_io.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/fatal_signal.h"
#include "crimson/common/perf_counters_collection.h"
#include "crimson/mon/MonClient.h"
#include "crimson/net/Messenger.h"
#include "crimson/osd/stop_signal.h"
#include "crimson/osd/main_config_bootstrap_helpers.h"
#include "global/pidfile.h"
#include "osd.h"
#include "pgo_dump.h"

SET_SUBSYS(osd);

using namespace std::literals;
namespace bpo = boost::program_options;
using crimson::common::local_conf;
using crimson::common::sharded_conf;
using crimson::common::sharded_perf_coll;

static seastar::logger& logger()
{
  return crimson::get_logger(ceph_subsys_osd);
}

// 按当前 OSD 身份检查密钥环，已有可读的对应条目时保留原密钥。
seastar::future<> make_keyring()
{
  // 从当前分片的配置取得路径，按值捕获使异步检查结束后仍可使用。
  const auto path = local_conf().get_val<std::string>("keyring");
  // 等文件存在性检查完成后，才决定是否尝试加载已有密钥环。
  return seastar::file_exists(path).then([path](bool exists) {
    KeyRing keyring;
    // 以完整实体名查找本 OSD，文件存在不代表已包含它的密钥。
    EntityName name{local_conf()->name};
    EntityAuth auth;
    // 文件存在、加载成功且查到本实体时才跳过写入。
    if (exists &&
        keyring.load(nullptr, path) == 0 &&
        keyring.get_auth(name, auth)) {
      fmt::print(std::cerr, "already have key in keyring: {}\n", path);
      // 返回已完成的结果，后续启动步骤无需再等文件写入。
      return seastar::now();
    } else {
      // 文件缺失、加载失败或条目缺失都会进入生成分支。
      CephContext temp_cct{};
      // 用临时 Ceph 上下文为本实体创建新密钥。
      auth.key.create(&temp_cct, CEPH_CRYPTO_AES256KRB5);
      // 将认证信息加入当前密钥环，随后序列化整份内容。
      keyring.add(name, auth);
      bufferlist bl;
      // 按密钥环的明文文件格式编码，写入时限制创建权限。
      keyring.encode_plaintext(bl);
      // 仅请求文件属主读写权限。
      const auto permissions = (seastar::file_permissions::user_read |
                              seastar::file_permissions::user_write);
      // 转交缓冲区并返回写入任务，调用方会等待其结果。
      return crimson::write_file(std::move(bl), path, permissions);
    }
  // 文件系统异常在补充路径信息后继续向上传播。
  }).handle_exception_type([path](const std::filesystem::filesystem_error& e) {
    fmt::print(std::cerr, "FATAL: writing new keyring to {}: {}\n", path, e.what());
    throw e;
  });
}


// 先确定反应器启动参数，再在正式 Seastar 运行时内管理 OSD 生命周期。
int main(int argc, const char* argv[])
{
  LOG_PREFIX(OSD::main);

  INFO("parsing early config");
  // 在主进程启动反应器前取得子进程汇总的参数和实体身份。
  auto early_config_result = crimson::osd::get_early_config(argc, argv);
  // 引导失败就将错误值交给进程入口，不再创建正式运行时。
  if (!early_config_result.has_value()) {
    int r = early_config_result.error();
    std::cerr << "do_early_config returned error: " << r << std::endl;
    return r;
  }
  // 保存配置对象直到运行结束，参数指针借用其中的字符串。
  auto &early_config = early_config_result.value();
  INFO("early config parsed successfully");

  // 将启动选项交给 Seastar，另存一份 Ceph 参数供正式配置服务解析。
  auto seastar_n_early_args = early_config.get_early_args();
  auto config_proxy_args = early_config.ceph_args;

  INFO("initializing seastar app_template");
  seastar::app_template::config app_cfg;
  app_cfg.name = "Crimson";
  // 关闭框架的默认信号接管，后续由停止信号对象协调退出。
  app_cfg.auto_handle_sigint_sigterm = false;
  seastar::app_template app(std::move(app_cfg));

  INFO("registering CLI options");
  // 把 OSD 专有选项加入同一个解析器，供运行时回调读取。
  app.add_options()
    ("mkkey", "generate a new secret key. "
              "This is normally used in combination with --mkfs")
    ("mkfs", "create a [new] data directory")
    ("debug", "enable debug output on all loggers")
    ("trace", "enable trace output on all loggers")
    ("osdspec-affinity", bpo::value<std::string>()->default_value(std::string{}),
     "set affinity to an osdspec");

  try {
    INFO("entering seastar runtime");
    // 以引导阶段选定的核数或核集合启动正式反应器。
    return app.run(
      seastar_n_early_args.size(),
      const_cast<char**>(seastar_n_early_args.data()),
      [&] {
      auto& config = app.configuration();
      // 在 Seastar 线程内按依赖顺序等待各项启动和关闭任务。
      return seastar::async([&] {
        try {
          INFO("seastar runtime started");

          FatalSignal fatal_signal;
          // 同一个停止对象既向 OSD 提供取消源，也供主流程等待退出。
          seastar_apps_lib::stop_signal should_stop;

          if (config.count("debug")) {
            INFO("enabling debug logging");
            seastar::global_logger_registry().set_all_loggers_level(
              seastar::log_level::debug
            );
          }
          if (config.count("trace")) {
            INFO("enabling trace logging");
            seastar::global_logger_registry().set_all_loggers_level(
              seastar::log_level::trace
            );
          }

          DEBUG("starting sharded config service");
          // 在各分片建立同一实体和集群的配置代理。
          sharded_conf().start(
	    early_config.init_params.name, early_config.cluster_name).get();
          // 启动本地配置服务后安排退出清理，后建的依赖先于配置服务停止。
          local_conf().start().get();
          auto stop_conf = seastar::deferred_stop(sharded_conf());

          DEBUG("starting performance counters");
          sharded_perf_coll().start().get();
          auto stop_perf_coll = seastar::deferred_stop(sharded_perf_coll());

          DEBUG("parsing config files");
          // 正式进程依次读取文件、环境和命令行，子进程的配置对象不会跨进程沿用。
          local_conf().parse_config_files(early_config.conf_file_list).get();
          local_conf().parse_env().get();
          // 将引导阶段分出的 Ceph 参数移交给正式代理。
          local_conf().parse_argv(std::move(config_proxy_args)).get();

          DEBUG("initializing logger output");
          std::ofstream log_file_stream;
          if (auto log_file = local_conf()->log_file; !log_file.empty()) {
            // seastar::logger::do_log() writes to _out from every shard's thread
            // with no lock. std::cerr is safe because it is unbuffered; a buffered
            // ofstream is not. Disable buffering so each write() is a single syscall,
            // matching cerr's thread-safety guarantee.
            log_file_stream.rdbuf()->pubsetbuf(nullptr, 0);
            log_file_stream.open(log_file, std::ios::app | std::ios::out);
            try {
              seastar::throw_system_error_on(log_file_stream.fail());
            } catch (const std::system_error& e) {
              ceph_abort_msg(fmt::format("unable to open log file: {}", e.what()));
            }
            logger().set_ostream(log_file_stream);
          }
          auto reset_logger = seastar::defer([] {
            logger().set_ostream(std::cerr);
          });

          DEBUG("writing pidfile");
          // 写入进程标识时检查占用冲突，避免同一身份重复运行。
          if (const auto ret = pidfile_write(local_conf()->pid_file);
              ret == -EACCES || ret == -EAGAIN) {
            ceph_abort_msg(
              "likely there is another crimson-osd instance with the same id");
          // 其他写入错误同样阻止服务继续启动。
          } else if (ret < 0) {
            ceph_abort_msg(fmt::format("pidfile_write failed with {} {}",
                                       ret, cpp_strerror(-ret)));
          }

          DEBUG("setting ignore SIGHUP");
          // just ignore SIGHUP, we don't reread settings. keep in mind signals
          // handled by S* must be blocked for alien threads (see AlienStore).
          // 忽略挂起信号，此处不通过它重新读取配置。
          seastar::handle_signal(SIGHUP, [] {});

          // Declared here so the socket stays up through osd.stop(). The
          // listen itself happens after the monitor config is applied.
          seastar::httpd::http_server_control prom_server;
          std::any stop_prometheus;

          DEBUG("creating messengers");
          // 从实体名提取数字编号，用于构造各通信通道共用的 OSD 身份。
          const int whoami = std::stoi(local_conf()->name.get_id());
          // 本次进程实例的各个通信通道共用同一个随机标识。
          const auto nonce = crimson::osd::get_nonce();
          crimson::net::MessengerRef cluster_msgr, client_msgr;
          crimson::net::MessengerRef hb_front_msgr, hb_back_msgr;
          // 分别创建客户端和集群通道，末尾的假值允许跨分片分发消息。
          for (auto [msgr, name] : {make_pair(std::ref(client_msgr), "client"s),
                                    make_pair(std::ref(cluster_msgr), "cluster"s)}) {
            msgr = crimson::net::Messenger::create(entity_name_t::OSD(whoami),
                                                   name,
                                                   nonce,
                                                   false);
          }
          // 前后端心跳通道只在创建它们的当前分片分发消息。
          for (auto [msgr, name] : {make_pair(std::ref(hb_front_msgr), "hb_front"s),
                                    make_pair(std::ref(hb_back_msgr), "hb_back"s)}) {
            msgr = crimson::net::Messenger::create(entity_name_t::OSD(whoami),
                                                   name,
                                                   nonce,
                                                   true);
          }

          DEBUG("creating object store");
          // 按配置的存储类型和数据目录创建异步存储实例。
          auto store = crimson::os::FuturizedStore::create(
            local_conf().get_val<std::string>("osd_objectstore"),
            local_conf().get_val<std::string>("osd_data"),
            local_conf().get_config_values());
          INFO("passed objectstore is {}", local_conf().get_val<std::string>("osd_objectstore"));

          // 将存储引用、四个通信通道和停止源交给 OSD，外层对象覆盖其运行期。
          crimson::osd::OSD osd(
            whoami, nonce, std::ref(should_stop.abort_source()),
            std::ref(*store), cluster_msgr, client_msgr,
	    hb_front_msgr, hb_back_msgr);

          // 请求生成密钥时先等写入完成，再进行可能需要认证的监视器连接。
          if (config.count("mkkey")) {
            DEBUG("generating keyring");
            make_keyring().get();
          }

          // 禁用监视器配置时沿用本地配置，否则正式进程还需获取自己的配置。
          if (local_conf()->no_mon_config) {
            INFO("bypassing the config fetch due to --no-mon-config");
          } else {
            DEBUG("fetching config from monitors");
            // 等配置与集群标识就绪后才继续初始化或启动服务。
            crimson::osd::populate_config_from_mon().get();
          }
          // 格式化分支使用正式配置中的 OSD 标识和集群标识。
          if (config.count("mkfs")) {
            DEBUG("running mkfs");
            auto osd_uuid = local_conf().get_val<uuid_d>("osd_uuid");
            // 只有未指定有效的非零标识时才生成新的 OSD UUID。
            if (osd_uuid.is_zero()) {
              DEBUG("uuid not specified, generating random osd uuid");
              // use a random osd uuid if not specified
              osd_uuid.generate_random();
            }
            // 等待存储初始化完成，传入的集群 FSID 与本 OSD 的 UUID 含义不同。
            osd.mkfs(
	      *store,
	      whoami,
              osd_uuid,
              local_conf().get_val<uuid_d>("fsid"),
              config["osdspec-affinity"].as<std::string>()).get();
          }
          // 生成密钥或格式化任一模式完成后直接退出，不进入常驻服务循环。
          if (config.count("mkkey") || config.count("mkfs")) {
            DEBUG("exiting, mkkey {}, mkfs {}", config.count("mkkey"), config.count("mkfs"));
            return EXIT_SUCCESS;
          } else {
            const uint64_t prom_base = local_conf().get_val<uint64_t>(
              "crimson_prometheus_port_base");
            if (prom_base != 0) {
              if (whoami < 0) {
                ERROR("osd id {} must be non-negative to bind the Prometheus endpoint",
                      whoami);
                ceph_abort_msg(
                  "osd id must be non-negative to bind the Prometheus endpoint");
              }
              const uint64_t prom_port64 =
                prom_base + static_cast<uint64_t>(whoami);
              if (prom_port64 > std::numeric_limits<uint16_t>::max()) {
                ERROR("crimson_prometheus_port_base {} + osd id {} exceeds 65535",
                      prom_base, whoami);
                ceph_abort_msg(fmt::format(
                  "crimson_prometheus_port_base {} + osd id {} exceeds 65535",
                  prom_base, whoami));
              }
              const uint16_t prom_port = static_cast<uint16_t>(prom_port64);
              const auto prom_addr_str = local_conf().get_val<std::string>(
                "crimson_prometheus_address");
              seastar::net::inet_address prom_addr(prom_addr_str);
              INFO("starting prometheus server on {}:{} "
                   "(crimson_prometheus_port_base {} + osd id {})",
                   prom_addr_str, prom_port, prom_base, whoami);
              prom_server.start("prometheus").get();
              stop_prometheus = seastar::make_shared(
                seastar::deferred_stop(prom_server));

              seastar::prometheus::config prom_config;
              prom_config.prefix = local_conf().get_val<std::string>(
                "crimson_prometheus_prefix");
              seastar::prometheus::start(prom_server, prom_config).get();
              prom_server.listen(seastar::socket_address{prom_addr, prom_port})
                .handle_exception([=] (auto ep) {
                std::cerr << seastar::format(
                  "Could not start Prometheus API server on {}:{}: {}\n",
                  prom_addr, prom_port, ep);
                return seastar::make_exception_future(ep);
              }).get();
            }

            DEBUG("starting OSD services");
            // 等待 OSD 服务启动成功后才进入停机等待阶段。
            osd.start().get();
          }
          INFO("crimson startup completed");
          crimson::osd::maybe_install_pgo_dump_handler();

          // 挂起主流程等待退出信号，各分片仍可处理工作。
          should_stop.wait().get();
          INFO("crimson shutting down");
          // 等待 OSD 停止后再退出作用域，随后按逆序释放外层服务。
          osd.stop().get();
        // 运行时内启动或关闭步骤抛出的异常转换为失败退出码。
        } catch (...) {
          logger().error("startup failed: {}", std::current_exception());
          return EXIT_FAILURE;
        }
        INFO("crimson shutdown complete");
        return EXIT_SUCCESS;
      });
    });
  // 正式运行时入口本身抛出的异常由外层捕获。
  } catch (...) {
    fmt::print(std::cerr, "FATAL: Exception during startup, aborting: {}\n", std::current_exception());
    return EXIT_FAILURE;
  }
}

/*
 * Local Variables:
 * compile-command: "make -j4 \
 * -C ../../../build \
 * crimson-osd"
 * End:
 */
