// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/main_config_bootstrap_helpers.h"

#include <fcntl.h>
#include <fmt/ranges.h>
#include <seastar/core/app-template.hh>
#include <seastar/core/print.hh>
#include <seastar/core/prometheus.hh>
#include <seastar/core/thread.hh>
#include <seastar/http/httpd.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/std-compat.hh>
#include <sys/wait.h>

#include "common/ceph_argparse.h"
#include "common/config_tracker.h"
#include "crimson/common/buffer_io.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/fatal_signal.h"
#include "crimson/common/perf_counters_collection.h"
#include "crimson/mon/MonClient.h"
#include "crimson/net/Messenger.h"

using namespace std::literals;
using crimson::common::local_conf;
using crimson::common::sharded_conf;
using crimson::common::sharded_perf_coll;

static seastar::logger& logger()
{
  return crimson::get_logger(ceph_subsys_osd);
}

namespace crimson::osd {

void usage(const char* prog)
{
  std::cout << "crimson osd usage: " << prog << " -i <ID> [flags...]" << std::endl;
  generic_server_usage();
}


// 在已有反应器的进程中临时连接监视器，将收到的集群配置用于当前进程。
seastar::future<> populate_config_from_mon()
{
  logger().info("populating config from monitor");
  // i don't have any client before joining the cluster, so no need to have
  // a proper auth handler
  // 引导期没有入站客户端需要登记权限，仍由监视器客户端负责对外认证。
  class DummyAuthHandler : public crimson::common::AuthHandler {
  public:
    // 这里无需保存认证回调提供的实体和权限信息。
    void handle_authentication(const EntityName& name,
                               const AuthCapsInfo& caps)
    {}
  };
  // 在 Seastar 线程内等待各异步步骤，让局部对象一直存活到清理完成。
  return seastar::async([] {
    // 认证处理器必须覆盖监视器客户端的使用期。
    auto auth_handler = std::make_unique<DummyAuthHandler>();
    // 用独立的客户端通信通道取配置，只在本分片分发消息。
    auto msgr = crimson::net::Messenger::create(entity_name_t::CLIENT(),
                                                "temp_mon_client",
                                                get_nonce(),
                                                true);
    // 监视器客户端借用通信通道和认证处理器。
    crimson::mon::Client monc{*msgr, *auth_handler};
    // 将认证交给监视器客户端，再启动以它为消息接收者的通道。
    msgr->set_auth_client(&monc);
    msgr->start({&monc}).get();
    // 先登记通信层的清理动作，使后登记的客户端清理先执行。
    auto stop_msgr = seastar::defer([&] {
      // 先停止分发，再等待通信通道完成关闭。
      msgr->stop();
      msgr->shutdown().get();
    });
    // also when start() fails: it may have started work in the background
    // 在尝试启动客户端前就登记停止动作，覆盖部分启动后失败的情况。
    auto stop_monc = seastar::defer([&] {
      monc.stop().get();
    });
    // 等连接建立后才能请求配置，失败时保留原异常交给上层。
    monc.start().handle_exception([] (auto ep) {
      fmt::print(std::cerr, "FATAL: unable to connect to cluster: {}\n", ep);
      return seastar::make_exception_future<>(ep);
    }).get();
    // 从版本零开始订阅配置，随后将订阅请求发往监视器。
    monc.sub_want("config", 0, 0);
    monc.renew_subs().get();
    // wait for monmap and config
    // 等待收到配置和监视器映射，订阅发送完成还不能读取最终集群标识。
    monc.wait_for_config().get();
    // 从监视器客户端取得集群标识，转成配置接口需要的字符串。
    auto fsid = monc.get_fsid().to_string();
    // 等待配置更新完成再退出，随后按逆序关闭临时客户端和通道。
    local_conf().set_val("fsid", fsid).get();
    logger().debug("{}: got config from monitor, fsid {}", __func__, fsid);
  });
}

// 描述一个 Ceph 配置项如何转换为正式反应器的命令行参数。
struct SeastarOption {
  // 交给 Seastar 解析的选项名称，包含前导连字符。
  std::string option_name;
  // 从本地配置代理读取的 Ceph 键名。
  std::string config_key;
  // 决定读取类型以及是否需要在选项名后附加参数值。
  Option::type_t value_type;
};

// 任务配额和输入输出延迟按毫秒传递，空闲轮询时间按微秒传递。
const std::vector<SeastarOption> seastar_options = {
  {"--task-quota-ms", "crimson_reactor_task_quota_ms", Option::TYPE_FLOAT},
  {"--io-latency-goal-ms", "crimson_reactor_io_latency_goal_ms", Option::TYPE_FLOAT},
  {"--idle-poll-time-us", "crimson_reactor_idle_poll_time_us", Option::TYPE_UINT},
  {"--poll-mode", "crimson_poll_mode", Option::TYPE_BOOL},
  {"--reactor-backend", "crimson_reactor_backend", Option::TYPE_STR},
  {"--memory", "crimson_memory", Option::TYPE_SIZE}
};

// 将有实际取值的配置转为启动参数文本，未启用的选项留给运行时处理。
std::optional<std::string> get_option_value(const SeastarOption& option) {
  // 按映射表声明的类型取值，避免把布尔开关当成带值参数。
  switch (option.value_type) {
    case Option::TYPE_FLOAT: {
      // 浮点时间为零时不追加选项，其他值直接转成十进制文本。
      if (auto value = crimson::common::get_conf<double>(option.config_key)) {
        return std::to_string(value);
      }
      break;
    }
    case Option::TYPE_UINT: {
      // 无符号轮询时长也仅在非零时显式传入。
      if (auto value = crimson::common::get_conf<uint64_t>(option.config_key)) {
        return std::to_string(value);
      }
      break;
    }
    case Option::TYPE_SIZE: {
      // 内存容量按配置解析后的大小传递，零值省略。
      if (auto value = crimson::common::get_conf<Option::size_t>(option.config_key)) {
        return std::to_string(value);
      }
      break;
    }
    case Option::TYPE_BOOL: {
     // 真值仅标记需要追加开关，调用者不会再传递字符串真值。
     if (crimson::common::get_conf<bool>(option.config_key)) {
        return "true";
      }
      break;
    }
    case Option::TYPE_STR: {
      auto value = crimson::common::get_conf<std::string>(option.config_key);
      // 后端名称为空时保留运行时自己的选择。
      if (!value.empty()) {
        return value;
      }
      break;
    }
    default:
      // 未知类型不参与参数拼接，避免错用其他类型读取。
      logger().warn("get_option_value: {} has unknown type {}", option.option_name,
                    static_cast<int>(option.value_type));
      return std::nullopt;
  }
  // 各类型的空值统一以无返回值表示。
  return std::nullopt;
}

// 子进程借助单分片运行时解析参数并读取决定正式分片布局的配置。
static tl::expected<early_config_t, int>
_get_early_config(
  int argc,
  const char *argv[],
  std::vector<const char *> &extra_args)
{
  early_config_t ret;

  // pull off ceph configs the stuff from early_args
  std::vector<const char *> early_args;
  // 先保留原始参数顺序和程序名，再把额外参数放在末尾。
  early_args.insert(
    std::end(early_args),
    argv, argv + argc);
  early_args.insert(std::end(early_args), extra_args.begin(), extra_args.end());

  // 提前提取实体身份、集群和配置路径，余下参数留待后续拆分。
  ret.init_params = ceph_argparse_early_args(
    early_args,
    CEPH_ENTITY_TYPE_OSD,
    &ret.cluster_name,
    &ret.conf_file_list);

  seastar::app_template::config app_cfg;
  app_cfg.name = "Crimson-startup";
  // 引导运行时不安装默认的中断和终止信号处理。
  app_cfg.auto_handle_sigint_sigterm = false;
  seastar::app_template app(std::move(app_cfg));
  // 临时反应器固定只用一个分片，此时尚不知道正式运行时需要多少核。
  const char *bootstrap_args[] = { argv[0], "--smp", "1" };
  // 等临时运行时退出后才将汇总结果交给管道写端。
  int r = app.run(
    sizeof(bootstrap_args) / sizeof(bootstrap_args[0]),
    const_cast<char**>(bootstrap_args),
    [argc, argv, &ret, &early_args] {
      // 在可等待异步结果的线程中修改外层持有的参数和返回对象。
      return seastar::async([argc, argv, &ret, &early_args] {
	seastar::global_logger_registry().set_all_loggers_level(
	  seastar::log_level::debug);
	// 用早期解析的实体名和集群名创建临时配置服务。
	sharded_conf().start(
	  ret.init_params.name, ret.cluster_name).get();
	// 启动本地代理并安排离开引导线程时停止配置服务。
	local_conf().start().get();
	auto stop_conf = seastar::deferred_stop(sharded_conf());

	sharded_perf_coll().start().get();
	auto stop_perf_coll = seastar::deferred_stop(sharded_perf_coll());

	// 先解析环境和命令行，以便识别哪些参数应留给运行时。
	local_conf().parse_env().get();
	// 交给配置代理的是字符串副本，保留原参数指针用于后续分组。
	auto remaining_args = local_conf().parse_argv(
	  std::vector<std::string>(early_args.begin(), early_args.end())).get();
	// 用游标按顺序匹配代理未消费的参数，每次命中只前进一项。
	auto next = remaining_args.begin();
	std::erase_if(early_args, [&next, &remaining_args](const char* arg) {
	  // 匹配项保留在原指针序列中，即使相同文本出现多次也逐次比较。
	  if (next != remaining_args.end() && *next == arg) {
	    ++next;
	    return false;
	  }
	  // 没有匹配当前剩余项的参数从运行时参数列表移除。
	  return true;
	});
	// 读取先前确定的配置文件，随后判断是否还要访问监视器。
	local_conf().parse_config_files(ret.conf_file_list).get();

	// 禁用远端配置时直接用已有值推导反应器参数。
	if (local_conf()->no_mon_config) {
	  logger().info("bypassing the config fetch due to --no-mon-config");
	} else {
	  // 等监视器配置生效后再读取核数、内存和调度选项。
	  populate_config_from_mon().get();
	}

	// get ceph configs
	// 对原始参数与保留的指针序列取差，收集正式配置代理要重读的参数。
	std::set_difference(
	  argv, argv + argc,
	  std::begin(early_args),
	  std::end(early_args),
	  std::back_inserter(ret.ceph_args));

	// 将保留项复制为自有字符串，跨进程传输不能依赖子进程地址。
	ret.early_args.insert(
	  std::end(ret.early_args),
	  std::begin(early_args),
	  std::end(early_args));

        // 逐项把配置中启用的反应器选项追加到正式参数列表。
        for (const auto& option : seastar_options) {
          std::optional<std::string> option_value;
          try {
            // 按表中类型读取当前配置，取值异常会中止此次引导。
            option_value = get_option_value(option);
          } catch (const std::exception& e) {
            logger().error("get_option_value failed for {} (config_key={}): {}",
                           option.option_name, option.config_key, e.what());
            // 记录出错的配置键后继续抛出，避免带着部分参数启动。
            throw;
          }
          // 只有转换得到有效值的选项才写入参数列表。
          if (option_value) {
            logger().info("configure {} with value: {}", option.option_name, option_value);
            ret.early_args.emplace_back(option.option_name);
            // 布尔开关只写名字，其他选项还需紧跟独立的值参数。
            if (option.value_type != Option::TYPE_BOOL) {
              ret.early_args.emplace_back(*option_value);
            }
          }
        }
	// 查找独立的核集合选项名，防止与下方配置生成的选项冲突。
	if (auto found = std::find_if(
	      std::begin(early_args),
	      std::end(early_args),
	      [](auto* arg) { return "--cpuset"sv == arg; });
	    found == std::end(early_args)) {
	  // 没有该命令行选项时优先采用配置中的 CPU 集合。
	  auto cpu_cores = crimson::common::get_conf<std::string>("crimson_cpu_set");
	  // 指定集合后启用线程绑核，分片数由运行时按可用核推导。
	  if (!cpu_cores.empty()) {
	    // Set --cpuset based on crimson_cpu_set config option
	    // --smp default is one per CPU
	    ret.early_args.emplace_back("--cpuset");
	    ret.early_args.emplace_back(cpu_cores);
	    ret.early_args.emplace_back("--thread-affinity");
	    ret.early_args.emplace_back("1");
	    logger().info("get_early_config: set --thread-affinity 1 --cpuset {}",
	                  cpu_cores);
	  } else {
	    // 未指定集合时改用配置的反应器数量。
	    auto reactor_num = crimson::common::get_conf<uint64_t>("crimson_cpu_num");
	    // 核数也为零就终止引导，避免默认启用全部可用核。
	    if (!reactor_num) {
	      // We would like to avoid seastar using all available cores.
	      logger().error("get_early_config: crimson_cpu_set"
	                     " or crimson_cpu_num must be set");
	      ceph_abort();
	    }
	    // 只指定分片数量时显式关闭线程绑核。
	    ret.early_args.emplace_back("--smp");
	    ret.early_args.emplace_back(fmt::format("{}", reactor_num));
	    ret.early_args.emplace_back("--thread-affinity");
	    ret.early_args.emplace_back("0");
	    logger().info("get_early_config: set --thread-affinity 0 --smp {}",
	                  reactor_num);

	  }
	} else {
	  // 发现独立的核集合参数就拒绝启动，要求通过配置项指定。
	  logger().error("get_early_config: --cpuset can be "
	                 "set only using crimson_cpu_set");
	  ceph_abort();
	}
	logger().info("get_early_config: early_args: {}",
	              fmt::join(ret.early_args, " "));
	return 0;
      });
    });
  // 临时运行时返回非零状态时不交付部分填充的配置。
  if (r != 0) {
    logger().error("get_early_config: bootstrap app.run() returned {}", r);
    return tl::unexpected(r);
  }
  return ret;
}

// 将临时反应器隔离到子进程，父进程只接收编码结果，避免复用残留的运行时状态。
/* get_early_config handles obtaining config parameters required prior
 * to reactor startup.  Most deployment mechanisms (cephadm for one)
 * rely on pulling configs from the monitor rather than shipping around
 * config files, so this process needs to support pulling config options
 * from the monitors.
 *
 * Of particular interest are config params related to the seastar
 * reactor itself which can't be modified after the reactor has been
 * started -- like the number of cores to use (smp::count).  Contacting
 * the monitors, however, requires a MonClient, which in turn needs a
 * running reactor.
 *
 * Unfortunately, seastar doesn't clean up thread local state
 * associated with seastar::smp task queues etc, so we can't
 * start a reactor, stop it, and restart it in the same thread
 * without an impractical amount of cleanup in seastar.
 *
 * More unfortunately, starting a reactor in a seperate thread
 * and then joining the thread still doesn't avoid all global state,
 * I observed tasks from the previous reactor incarnation nevertheless
 * continuing to run in the new one resulting in a crash as they access
 * freed memory.
 *
 * The approach taken here, therefore, is to actually fork, start a
 * reactor in the child process, encode the resulting early_config_t,
 * and send it back to the parent process.
 */
tl::expected<early_config_t, int>
get_early_config(
  int argc,
  const char *argv[],
  std::vector<const char*> extra_args)
{
  // 在创建管道前处理无需启动反应器的命令行请求。
  auto args = argv_to_vec(argc, argv);
  // 缺少启动参数时提示用法并以失败状态退出。
  if (args.empty()) {
    std::cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  // 明确请求帮助时打印用法并成功退出。
  if (ceph_argparse_need_usage(args)) {
    usage(argv[0]);
    exit(0);
  }
  int pipes[2];
  // 建立单向管道，两个描述符在执行新程序时自动关闭。
  int r = pipe2(pipes, O_CLOEXEC);
  // 建管道失败时还没有子进程，直接返回负错误码。
  if (r < 0) {
    std::cerr << "get_early_config: failed to create pipes: "
	      << -errno << std::endl;
    return tl::unexpected(-errno);
  }

  // 此时主进程尚未启动正式反应器，子进程可以独立创建临时运行时。
  pid_t worker = fork();
  // 创建子进程失败要在当前进程关闭管道两端。
  if (worker < 0) {
    close(pipes[0]);
    close(pipes[1]);
    std::cerr << "get_early_config: failed to fork: "
	      << -errno << std::endl;
    return tl::unexpected(-errno);
  } else if (worker == 0) { // child
    // 子进程只发送配置，先关闭继承的读端。
    close(pipes[0]);
    // 在隔离进程中完成本地和可选的远端配置读取。
    auto ret = _get_early_config(argc, argv, extra_args);
    // 仅成功时编码整份配置，失败分支不向管道发送错误对象。
    if (ret.has_value()) {
      bufferlist bl;
      // 先编码为连续的逻辑记录，再经写端传给父进程。
      ::encode(ret.value(), bl);
      r = bl.write_fd(pipes[1]);
      // 写完即关闭描述符，父进程读尽已有数据后才能看到流结束。
      close(pipes[1]);
      // 写入失败时将负返回值取反作为子进程退出状态。
      if (r < 0) {
	std::cerr << "get_early_config: child failed to write_fd: "
		  << r << std::endl;
	exit(-r);
      } else {
	// 传输成功后直接结束子进程，正式运行时由父进程启动。
	exit(0);
      }
    } else {
      std::cerr << "get_early_config: child failed: "
		<< -ret.error() << std::endl;
      // 引导失败通过退出状态报告，父进程仍按管道内容决定能否解码。
      exit(-ret.error());
    }
    return tl::unexpected(-1);
  } else { // parent
    // 父进程必须关闭自己的写端，否则子进程退出后读端仍可能等不到流结束。
    close(pipes[1]);

    bufferlist bl;
    early_config_t ret;
    // 单独记录是否收到过字节，以区分正常提前退出和有配置返回。
    bool have_data = false;
    // 每次最多追加一千零二十四字节，先读完再等子进程，避免大配置写满管道。
    while ((r = bl.read_fd(pipes[0], 1024)) > 0) {
      have_data = true;
    }
    // 读到流结束或错误后关闭读端并回收子进程。
    close(pipes[0]);

    int status;
    waitpid(worker, &status, 0);

    // child exited via exit(0) for early-exit paths (e.g. --help, --version)
    // 只有无数据且子进程正常返回零时，父进程才沿用提前成功退出的语义。
    if (!have_data && WIFEXITED(status) && WEXITSTATUS(status) == 0) {
      exit(0);
    }
    // 排除提前退出后，读取错误直接返回，不能把部分内容当成配置。
    if (r < 0) {
      std::cerr << "get_early_config: parent failed to read from pipe: "
		<< r << std::endl;
      return tl::unexpected(r);
    }
    try {
      // 从累积数据起点解码，子进程退出状态本身不能替代配置内容。
      auto bliter = bl.cbegin();
      ::decode(ret, bliter);
      return ret;
    // 空记录或损坏记录等解码异常统一转为无效参数错误。
    } catch (...) {
      std::cerr << "get_early_config: parent failed to decode" << std::endl;
      return tl::unexpected(-EINVAL);
    }
  }
}

}
