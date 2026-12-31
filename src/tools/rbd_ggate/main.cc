// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/int_types.h"

#include <sys/types.h>

#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <errno.h>
#include <string.h>
#include <assert.h>

#include <iostream>
#include <memory>
#include <boost/algorithm/string/predicate.hpp>
#include <regex>

#include "common/JSONFormatter.h"
#include "common/XMLFormatter.h"
#include "common/Preforker.h"
#include "common/TextTable.h"
#include "common/ceph_argparse.h"
#include "common/config_proxy.h"
#include "common/debug.h"
#include "common/errno.h"
#include "global/global_init.h"
#include "global/signal_handler.h"

#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"
#include "include/stringify.h"

#include "Driver.h"
#include "Server.h"
#include "Watcher.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd-ggate: " << __func__ << ": "

static void usage() {
  std::cout << "Usage: rbd-ggate [options] map <image-or-snap-spec>  Map an image to ggate device\n"
            << "                           unmap <device path>       Unmap ggate device\n"
            << "                           list                      List mapped ggate devices\n"
            << "\n"
            << "Map options:\n"
            << "  --device <device path>  Specify ggate device path\n"
            << "  --read-only             Map readonly\n"
            << "  --exclusive             Forbid writes by other clients\n"
            << "\n"
            << "List options:\n"
            << "  --format plain|json|xml Output format (default: plain)\n"
            << "  --pretty-format         Pretty formatting (json and xml)\n"
            << std::endl;
  generic_server_usage();
}

// 设备路径用于创建或销毁，后四项共同定位镜像及可选快照。
static std::string devpath, poolname, nsname, imgname, snapname;
// 显式只读选项和快照选择都可使设备只读。
static bool readonly = false;
// 仅在请求独占访问时主动获取镜像独占锁。
static bool exclusive = false;

// 映射进程持有驱动对象，信号处理和观察者通过它撤销设备。
static std::unique_ptr<rbd::ggate::Driver> drv;

// 终止信号通过销毁设备触发接收路径停机。
static void handle_signal(int signum)
{
  derr << "*** Got signal " << sig_str(signum) << " ***" << dendl;

  // 仅为两种终止信号注册本处理函数，注册时设备应已创建。
  ceph_assert(signum == SIGINT || signum == SIGTERM);
  ceph_assert(drv);

  // 这里不直接关闭镜像，服务线程还可能在等待异步结果。
  drv->shut_down();
}

// 打开目标镜像视图，创建对应块设备并运行请求服务。
static int do_map(int argc, const char *argv[])
{
  int r;

  librados::Rados rados;
  librbd::RBD rbd;
  librados::IoCtx io_ctx;
  librbd::Image image;

  librbd::image_info_t info;
  std::string desc;

  // 在后台运行时协调父进程返回和子进程继续提供服务。
  Preforker forker;

  // 重新使用完整参数初始化客户端，让映射进程读取集群配置。
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_DAEMON,
                         CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);
  // 映射进程不使用默认的进程号文件。
  g_ceph_context->_conf.set_val_or_die("pid_file", "");

  // 需要派生后台进程时，在连接集群之前完成分叉。
  if (global_init_prefork(g_ceph_context) >= 0) {
    std::string err;
    // 让父进程可以等待子进程报告启动结果。
    r = forker.prefork(err);
    // 分叉失败时尚未连接集群，可直接返回。
    if (r < 0) {
      std::cerr << err << std::endl;
      return r;
    }
    // 父进程只等待启动结果，设备由子进程创建。
    if (forker.is_parent()) {
      // 等待返回非零时统一向上层报告设备不可用。
      if (forker.parent_wait(err) != 0) {
        return -ENXIO;
      }
      return 0;
    }
    // 子进程继续完成分叉后的初始化。
    global_init_postfork_start(g_ceph_context);
  }

  // 前台路径和分叉后的子进程都在此完成公共初始化。
  common_init_finish(g_ceph_context);
  // 按运行配置切换工作目录。
  global_init_chdir(g_ceph_context);

  // 只有映射路径初始化了全局配置，可在省略池名时补入默认池。
  if (poolname.empty()) {
    poolname = g_ceph_context->_conf.get_val<std::string>("rbd_default_pool");
  }

  // 内核接口接收裸名称，空名称留给驱动自动分配。
  std::string devname = boost::starts_with(devpath, "/dev/") ?
    devpath.substr(5) : devpath;
  // 观察者由本函数持有，注销时使用注册返回的句柄。
  std::unique_ptr<rbd::ggate::Watcher> watcher;
  uint64_t handle;

  // 让集群客户端复用映射进程的配置和身份。
  r = rados.init_with_context(g_ceph_context);
  // 初始化失败也进入统一的客户端清理路径。
  if (r < 0) {
    goto done;
  }

  // 连接成功后才能取得目标池的访问上下文。
  r = rados.connect();
  // 连接失败时跳过镜像打开与设备创建。
  if (r < 0) {
    std::cerr << "rbd-ggate: failed to connect to cluster: " << cpp_strerror(r)
              << std::endl;
    goto done;
  }

  // 为目标池建立后续打开镜像所需的上下文。
  r = rados.ioctx_create(poolname.c_str(), io_ctx);
  // 无法访问池时不再尝试解析其中的镜像。
  if (r < 0) {
    std::cerr << "rbd-ggate: failed to acces pool " << poolname << ": "
              << cpp_strerror(r) << std::endl;
    goto done;
  }

  // 在打开镜像前选择命名空间，空名称使用默认命名空间。
  io_ctx.set_namespace(nsname);

  // 先按名称打开镜像，指定的快照稍后单独切换。
  r = rbd.open(io_ctx, image, imgname.c_str());
  // 打开失败时尚无内核设备需要撤销。
  if (r < 0) {
    std::cerr << "rbd-ggate: failed to open image " << imgname << ": "
              << cpp_strerror(r) << std::endl;
    goto done;
  }

  // 仅显式要求独占时在选择快照之前申请镜像锁。
  if (exclusive) {
    // 这里获取的是镜像独占锁，与服务内部的队列锁无关。
    r = image.lock_acquire(RBD_LOCK_MODE_EXCLUSIVE);
    // 获取失败时放弃映射，不降级为普通访问。
    if (r < 0) {
      std::cerr << "rbd-ggate: failed to acquire exclusive lock: "
                << cpp_strerror(r) << std::endl;
      goto done;
    }
  }

  // 将完整来源写入设备描述，解除映射时可按此反查设备名。
  desc = "RBD " + poolname + "/" + (nsname.empty() ? "" : nsname + "/") +
    imgname;

  // 有快照名时先切换视图，后续容量查询和读取才能指向该快照。
  if (!snapname.empty()) {
    // 在已打开的镜像上选择指定快照。
    r = image.snap_set(snapname.c_str());
    // 选择失败时不回退到当前镜像内容。
    if (r < 0) {
      std::cerr << "rbd-ggate: failed to set snapshot " << snapname << ": "
                << cpp_strerror(r) << std::endl;
      goto done;
    }
    // 快照设备强制只读，描述中也保留快照名以区别同名镜像。
    readonly = true;
    desc += "@" + snapname;
  }

  // 查询最终视图的容量，供创建设备和初始化观察者共用。
  r = image.stat(info, sizeof(info));
  // 容量未知时不能创建设备。
  if (r < 0) {
    std::cerr << "rbd-ggate: image stat failed: " << cpp_strerror(r)
              << std::endl;
    goto done;
  }

  // 尝试加载内核模块，此处未检查返回值，随后仍会尝试创建设备。
  rbd::ggate::Driver::load();
  // 逻辑扇区固定为 512 字节，介质容量直接取镜像字节数。
  drv.reset(new rbd::ggate::Driver(devname, 512, info.size, readonly, desc));
  // 创建内核设备并取得后续收发请求使用的句柄。
  r = drv->init();
  // 初始化失败时用当前系统错误号覆盖驱动返回值，两者未必一致。
  if (r < 0) {
    r = -errno;
    std::cerr << "rbd-ggate: failed to create ggate device: " << cpp_strerror(r)
              << std::endl;
    goto done;
  }

  // 以创建设备时的容量为基准，后续通知只同步变化的大小。
  watcher.reset(new rbd::ggate::Watcher(drv.get(), io_ctx, image, info.size));
  // 注册镜像更新回调，保留句柄供服务退出时注销。
  r = image.update_watch(watcher.get(), &handle);
  // 注册失败时设备已经存在，需要先撤销再关闭镜像。
  if (r < 0) {
    std::cerr << "rbd-ggate: failed to set watcher: " << cpp_strerror(r)
              << std::endl;
    // 此时收发线程尚未启动，无需等待在途请求。
    drv->shut_down();
    goto done;
  }

  std::cout << "/dev/" << drv->get_devname() << std::endl;

  // 设备和观察者准备好后才进入后台运行阶段。
  if (g_conf()->daemonize) {
    // 完成子进程初始化，再通知等待中的父进程。
    global_init_postfork_finish(g_ceph_context);
    forker.daemonize();
  }

  // 在服务启动前设置异步信号处理，终止信号各自只注册一次。
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, sighup_handler);
  register_async_signal_handler_oneshot(SIGINT, handle_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_signal);

  // 服务阻塞期间驱动、镜像和观察者保持在作用域中。
  rbd::ggate::Server(drv.get(), image).run();

  // 服务返回后先解除信号处理，避免后续清理期间再由信号触发销毁。
  unregister_async_signal_handler(SIGHUP, sighup_handler);
  unregister_async_signal_handler(SIGINT, handle_signal);
  unregister_async_signal_handler(SIGTERM, handle_signal);
  // 停止异步信号处理后再撤销镜像观察。
  shutdown_async_signal_handler();

  // 用注册时返回的句柄注销回调，随后才关闭被观察的镜像。
  r = image.update_unwatch(handle);
  // 此处要求注销成功，失败会触发断言。
  ceph_assert(r == 0);

done:
  // 正常退出和初始化失败都按镜像、池上下文、集群连接的顺序清理。
  image.close();
  io_ctx.close();
  rados.shutdown();

  if (r < 0) {
    std::cerr << "rbd-ggate: failed to map: " << cpp_strerror(r) << std::endl;
  }

  // 将当前结果映射为进程退出状态，服务循环本身没有返回错误码。
  forker.exit(r < 0 ? EXIT_FAILURE : 0);
  // Unreachable;
  return r;
}

// 解除映射只操作本机设备，无需重新连接集群。
static int do_unmap()
{
  // 与创建时一样剥离设备目录，保留内核识别的名称。
  std::string devname = boost::starts_with(devpath, "/dev/") ?
    devpath.substr(5) : devpath;

  // 通过独立控制描述符按名称销毁设备。
  int r = rbd::ggate::Driver::kill(devname);
  // 销毁失败时将负错误码传回命令入口。
  if (r < 0) {
    cerr << "rbd-ggate: failed to destroy " << devname << ": "
         << cpp_strerror(r) << std::endl;
    return r;
  }

  return 0;
}

// 将用户输入或设备描述中的镜像路径拆成可逐项比较的字段。
static int parse_imgpath(const std::string &imgpath, std::string *poolname,
                         std::string *nsname, std::string *imgname,
                         std::string *snapname) {
  // 捕获组依次对应池、命名空间、镜像和快照。
  std::regex pattern("^(?:([^/]+)/(?:([^/@]+)/)?)?([^@]+)(?:@([^/@]+))?$");
  std::smatch match;
  // 整串匹配失败时不改动输出字段。
  if (!std::regex_match(imgpath, match, pattern)) {
    std::cerr << "rbd-ggate: invalid spec '" << imgpath << "'" << std::endl;
    return -EINVAL;
  }

  // 未指定池时保留调用方原值，映射路径稍后补默认池。
  if (match[1].matched) {
    *poolname = match[1];
  }

  // 仅在捕获到命名空间时覆盖输出。
  if (match[2].matched) {
    *nsname = match[2];
  }

  // 匹配成功必须有镜像部分。
  *imgname = match[3];

  // 无快照后缀时保留调用方给定的初值。
  if (match[4].matched) {
    *snapname = match[4];
  }

  return 0;
}

// 尝试把解除映射参数解析为镜像路径，并查找首个匹配的本机设备。
static bool find_mapped_dev_by_spec(const std::string &spec,
                                    std::string *devname) {
  std::string poolname, nsname, imgname, snapname;
  // 使用与创建映射时相同的路径拆分规则。
  int r = parse_imgpath(spec, &poolname, &nsname, &imgname, &snapname);
  // 解析失败时交由命令入口按设备名处理。
  if (r < 0) {
    return false;
  }
  // 此路径未初始化集群配置，不能推断省略的池名。
  if (poolname.empty()) {
    // We could use rbd_default_pool config to set pool name but then
    // we would need to initialize the global context. So right now it
    // is mandatory for the user to specify a pool. Fortunately the
    // preferred way for users to call rbd-ggate is via rbd, which
    // cares to set the pool name.
    return false;
  }

  std::map<std::string, rbd::ggate::Driver::DevInfo> devs;
  // 从本机拓扑取回设备名和创建时保存的描述。
  r = rbd::ggate::Driver::list(&devs);
  // 枚举失败与未找到匹配一样返回假，调用方会尝试原始名称。
  if (r < 0) {
    return false;
  }

  // 按单元号字符串的排序遍历，重复映射只返回首个匹配项。
  for (auto &it : devs) {
    auto &name = it.second.first;
    auto &info = it.second.second;
    // 跳过未带本工具来源前缀的 Gate 设备。
    if (!boost::starts_with(info, "RBD ")) {
      continue;
    }

    std::string p, n, i, s;
    // 去掉来源前缀后解析描述，此处未单独检查解析返回值。
    parse_imgpath(info.substr(4), &p, &n, &i, &s);
    // 池、命名空间、镜像和快照必须全部相同，避免混淆不同视图。
    if (p == poolname && n == nsname && i == imgname && s == snapname) {
      // 交给销毁接口的是设备名，单元号只作为枚举索引。
      *devname = name;
      return true;
    }
  }

  return false;
}

static int do_list(const std::string &format, bool pretty_format)
{
  rbd::ggate::Driver::load();

  std::map<std::string, rbd::ggate::Driver::DevInfo> devs;
  int r = rbd::ggate::Driver::list(&devs);
  if (r < 0) {
    return -r;
  }

  std::unique_ptr<ceph::Formatter> f;
  TextTable tbl;

  if (format == "json") {
    f.reset(new JSONFormatter(pretty_format));
  } else if (format == "xml") {
    f.reset(new XMLFormatter(pretty_format));
  } else if (!format.empty() && format != "plain") {
    std::cerr << "rbd-ggate: invalid output format: " << format << std::endl;
    return -EINVAL;
  }

  if (f) {
    f->open_array_section("devices");
  } else {
    tbl.define_column("id", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("pool", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("namespace", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("image", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("snap", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("device", TextTable::LEFT, TextTable::LEFT);
  }

  int count = 0;

  for (auto &it : devs) {
    auto &id = it.first;
    auto &name = it.second.first;
    auto &info = it.second.second;
    if (!boost::starts_with(info, "RBD ")) {
      continue;
    }

    std::string poolname;
    std::string nsname;
    std::string imgname;
    std::string snapname(f ? "" : "-");
    parse_imgpath(info.substr(4), &poolname, &nsname, &imgname, &snapname);

    if (f) {
      f->open_object_section("device");
      f->dump_string("id", id);
      f->dump_string("pool", poolname);
      f->dump_string("namespace", nsname);
      f->dump_string("image", imgname);
      f->dump_string("snap", snapname);
      f->dump_string("device", "/dev/" + name);
      f->close_section();
    } else {
      tbl << id << poolname << nsname << imgname << snapname << "/dev/" + name
          << TextTable::endrow;
    }
    count++;
  }

  if (f) {
    f->close_section(); // devices
    f->flush(std::cout);
  } else if (count > 0) {
    std::cout << tbl;
  }

  return 0;
}

int main(int argc, const char *argv[]) {
  int r;
  enum {
    None,
    Connect,
    Disconnect,
    List
  } cmd = None;

  auto args = argv_to_vec(argc, argv);
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }
  // filter out ceph config options
  ConfigProxy{false}.parse_argv(args);

  std::string format;
  bool pretty_format = false;

  for (auto i = args.begin(); i != args.end(); ) {
    if (ceph_argparse_flag(args, i, "-h", "--help", (char*)NULL)) {
      usage();
      return 0;
    } else if (ceph_argparse_witharg(args, i, &devpath, "--device",
                                     (char *)NULL)) {
    } else if (ceph_argparse_flag(args, i, "--read-only", (char *)NULL)) {
      readonly = true;
    } else if (ceph_argparse_flag(args, i, "--exclusive", (char *)NULL)) {
      exclusive = true;
    } else if (ceph_argparse_witharg(args, i, &format, "--format",
                                     (char *)NULL)) {
    } else if (ceph_argparse_flag(args, i, "--pretty-format", (char *)NULL)) {
      pretty_format = true;
    } else {
      ++i;
    }
  }

  if (args.begin() != args.end()) {
    if (strcmp(*args.begin(), "map") == 0) {
      cmd = Connect;
    } else if (strcmp(*args.begin(), "unmap") == 0) {
      cmd = Disconnect;
    } else if (strcmp(*args.begin(), "list") == 0) {
      cmd = List;
    } else {
      cerr << "rbd-ggate: unknown command: " << *args.begin() << std::endl;
      return EXIT_FAILURE;
    }
    args.erase(args.begin());
  }

  if (cmd == None) {
    cerr << "rbd-ggate: must specify command" << std::endl;
    return EXIT_FAILURE;
  }

  switch (cmd) {
    case Connect:
      if (args.begin() == args.end()) {
        cerr << "rbd-ggate: must specify image-or-snap-spec" << std::endl;
        return EXIT_FAILURE;
      }
      if (parse_imgpath(*args.begin(), &poolname, &nsname, &imgname,
                        &snapname) < 0) {
        return EXIT_FAILURE;
      }
      args.erase(args.begin());
      break;
    case Disconnect:
      if (args.begin() == args.end()) {
        std::cerr << "rbd-ggate: must specify ggate device or image-or-snap-spec"
                  << std::endl;
        return EXIT_FAILURE;
      }
      // 显式设备路径直接使用，按镜像反查失败也回退到原参数。
      if (boost::starts_with(*args.begin(), "/dev/") ||
          !find_mapped_dev_by_spec(*args.begin(), &devpath)) {
        devpath = *args.begin();
      }
      args.erase(args.begin());
      break;
    default:
      break;
  }

  if (args.begin() != args.end()) {
    cerr << "rbd-ggate: unknown args: " << *args.begin() << std::endl;
    return EXIT_FAILURE;
  }

  switch (cmd) {
    case Connect:
      if (imgname.empty()) {
        cerr << "rbd-ggate: image name was not specified" << std::endl;
        return EXIT_FAILURE;
      }

      r = do_map(argc, argv);
      if (r < 0)
        return EXIT_FAILURE;
      break;
    case Disconnect:
      r = do_unmap();
      if (r < 0)
        return EXIT_FAILURE;
      break;
    case List:
      r = do_list(format, pretty_format);
      if (r < 0)
        return EXIT_FAILURE;
      break;
    default:
      usage();
      return EXIT_FAILURE;
  }

  return 0;
}
