// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <sys/stat.h>
#include <sys/utsname.h>
#include <iostream>
#include <string>
#include <optional>

#include "common/async/context_pool.h"
#include "common/config.h"
#include "common/errno.h"
#include "log/Log.h" // for g_ceph_context->_log

#include "client/Client.h"
#include "client/fuse_ll.h"

#include "msg/Messenger.h"

#include "mon/MonClient.h"

#include "common/Timer.h"
#include "common/ceph_argparse.h"
#include "common/debug.h"
#if defined(__linux__)
#include "common/linux_version.h"
#endif
#include "global/global_init.h"
#include "global/signal_handler.h"
#include "common/Preforker.h"
#include "common/safe_io.h"

#include <sys/types.h>
#include <fcntl.h>

#include "include/ceph_fuse.h"
#include <fuse_lowlevel.h>

#define dout_context g_ceph_context

using namespace std;

// 进程内的异步执行池供监视器通信和独立客户端共用，派生后台进程后才启动。
ceph::async::io_context_pool icp;

static void fuse_usage()
{
  const char* argv[] = {
    "ceph-fuse",
    "-h",
  };
  struct fuse_args args = FUSE_ARGS_INIT(2, (char**)argv);
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  struct fuse_cmdline_opts opts = {};
  if (fuse_parse_cmdline(&args, &opts) != -1) {
    if (opts.show_help) {
      cout << "usage: " << argv[0] << " [options] <mountpoint>\n\n";
      cout << "FUSE options:\n";
      fuse_cmdline_help();
      fuse_lowlevel_help();
      cout << "\n";
    }
  } else {
#else
  if (fuse_parse_cmdline(&args, nullptr, nullptr, nullptr) == -1) {
#endif
    derr << "fuse_parse_cmdline failed." << dendl;
  }
  ceph_assert(args.allocated);
  fuse_opt_free_args(&args);
}

void usage()
{
  cout <<
"\nusage: ceph-fuse [-n client.username] [-m mon-ip-addr:mon-port] [--client_fs <fsname>] [--client_mountpoint/-r <sub_directory>] <mount point> [OPTIONS]\n\n"

"  --client_mountpoint/-r: use sub_directory as the mounted root, rather than the full CephFS tree.\n"
"  --client_fs: named file system to mount (default: usually the first file system created).\n"
"\n";
  fuse_usage();
  generic_client_usage();
}

// 先在集群中挂载 CephFS 子树，再把本地挂载点交给 FUSE 接收内核请求。
int main(int argc, const char **argv, const char *envp[]) {
  // 累积文件数据访问标志，零值保留客户端原有策略。
  int filer_flags = 0;
  //cerr << "ceph-fuse starting " << myrank << "/" << world << std::endl;
  auto args = argv_to_vec(argc, argv);
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // 允许普通用户启动守护进程，并使工作目录与 FUSE 后续切换的目录一致。
  std::map<std::string,std::string> defaults = {
    { "pid_file", "" },
    { "chdir", "/" }  // FUSE will chdir("/"); be ready.
  };

  // 先消耗 Ceph 通用选项，剩余参数还要交给本程序和 libfuse。
  auto cct = global_init(&defaults, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_DAEMON,
			 CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);

  // 匹配成功的解析器会移除选项，只有未识别的参数才需手动前移迭代器。
  for (auto i = args.begin(); i != args.end();) {
    // 双横线之后的内容留给下一层解析。
    if (ceph_argparse_double_dash(args, i)) {
      break;
    } else if (ceph_argparse_flag(args, i, "--localize-reads", (char*)nullptr)) {
      cerr << "setting CEPH_OSD_FLAG_LOCALIZE_READS" << std::endl;
      // 请求优先就近读取，实际副本选择仍取决于对象映射。
      filer_flags |= CEPH_OSD_FLAG_LOCALIZE_READS;
    } else if (ceph_argparse_flag(args, i, "-V", (char*)nullptr)) {
      const char* tmpargv[] = {
	"ceph-fuse",
	"-V"
      };

      struct fuse_args fargs = FUSE_ARGS_INIT(2, (char**)tmpargv);
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
      struct fuse_cmdline_opts opts = {};
      if (fuse_parse_cmdline(&fargs, &opts) == -1) {
#else
      if (fuse_parse_cmdline(&fargs, nullptr, nullptr, nullptr) == -1) {
#endif
       derr << "fuse_parse_cmdline failed." << dendl;
      }
      ceph_assert(fargs.allocated);
      fuse_opt_free_args(&fargs);
      exit(0);
    } else {
      ++i;
    }
  }

  // args for fuse
  const char **newargv;
  int newargc;
  // 还原带程序名的参数数组，保留本地挂载点供 CephFuse 解析。
  vec_to_argv(argv[0], args, &newargc, &newargv);

  // check for 32-bit arch
#ifndef __LP64__
    cerr << std::endl;
    cerr << "WARNING: Ceph inode numbers are 64 bits wide, and FUSE on 32-bit kernels does" << std::endl;
    cerr << "         not cope well with that situation.  Expect to crash shortly." << std::endl;
    cerr << std::endl;
#endif

  // 父子进程用 Preforker 传递启动结果，前台模式沿用同一退出接口。
  Preforker forker;
  auto daemonize = g_conf().get_val<bool>("daemonize");
  // 只有后台模式需要在启动通信线程前派生子进程。
  if (daemonize) {
    // 先让全局上下文进入可派生进程的状态。
    global_init_prefork(g_ceph_context);
    int r;
    string err;
    // 创建父子通知通道并分出负责实际挂载的子进程。
    r = forker.prefork(err);
    if (r < 0 || forker.is_parent()) {
      // Start log if current process is about to exit. Otherwise, we hit an assert
      // in the Ceph context destructor.
      g_ceph_context->_log->start();
    }
    // 派生失败时没有子进程可等待，直接返回错误。
    if (r < 0) {
      cerr << "ceph-fuse " << err << std::endl;
      return r;
    }
    // 父进程等待 FUSE 初始化回调报就绪或子进程提前退出。
    if (forker.is_parent()) {
      r = forker.parent_wait(err);
      if (r < 0) {
	cerr << "ceph-fuse " << err << std::endl;
      }
      return r;
    }
    // 子进程恢复全局服务后才进入与前台模式共用的初始化路径。
    global_init_postfork_start(cct.get());
  }

  {
    // 完成公共上下文初始化，使后续网络组件能使用其服务。
    common_init_finish(g_ceph_context);

    // 启用异步信号处理，将挂起信号交给 Ceph 的重载处理器。
    init_async_signal_handler();
    register_async_signal_handler(SIGHUP, sighup_handler);

    //cout << "child, mounting" << std::endl;
    // 挂载后用独立线程选择内核目录项缓存失效方式，让主线程同时服务 FUSE 请求。
    class RemountTest : public Thread {
    public:
      // 借用本地挂载信息，失败时可据此请求卸载。
      CephFuse *cfuse;
      // 借用已挂载的客户端，由它选择逐项失效或重新挂载。
      Client *client;
      // 主线程创建挂载对象之前先把两个借用指针置空。
      RemountTest() : cfuse(nullptr), client(nullptr) {}
      // 在线程启动前绑定两个对象，主线程等它退出后才释放对象。
      void init(CephFuse *cf, Client *cl) {
	cfuse = cf;
	client = cl;
      }
      // 线程不拥有挂载对象，析构时无需代替主线程卸载。
      ~RemountTest() override {}
      // Linux 下至少探测一次，每次失败休眠一秒，重试受总次数限制，其他平台直接返回零。
      void *entry() override {
        // 非特权用户由 Client 强制选择逐项失效，只有选择重新挂载时才会调用重挂载回调。
        // 探测失败后配置决定是否尝试延迟卸载，最后一次返回的布尔值决定是否中止进程。
#if defined(__linux__)
        bool can_invalidate_dentries = g_conf().get_val<bool>(
	  "client_try_dentry_invalidate");
        uint64_t max_retries = g_conf().get_val<uint64_t>(
          "client_max_retries_on_remount_failure");
        std::pair<int, bool> test_result;
        uint64_t i = 0;
        int tr = 0;
        do {
          test_result = client->test_dentry_handling(can_invalidate_dentries);
          tr = test_result.first;
          if (tr) {
            sleep(1);
          }
        } while (++i < max_retries && tr);

	bool abort_on_failure = test_result.second;
        bool client_die_on_failed_dentry_invalidate = g_conf().get_val<bool>(
          "client_die_on_failed_dentry_invalidate");
	if (tr != 0 && client_die_on_failed_dentry_invalidate) {
	  cerr << "ceph-fuse[" << getpid()
	       << "]: fuse failed dentry invalidate/remount test with error "
	       << cpp_strerror(tr) << ", stopping" << std::endl;

	  char buf[5050];
	  string mountpoint = cfuse->get_mount_point();
	  snprintf(buf, sizeof(buf), "fusermount -u -z %s", mountpoint.c_str());
	  int umount_r = system(buf);
	  if (umount_r) {
	    if (umount_r != -1) {
	      if (WIFEXITED(umount_r)) {
		umount_r = WEXITSTATUS(umount_r);
		cerr << "got error " << umount_r
		     << " when unmounting Ceph on failed remount test!" << std::endl;
	      } else {
		cerr << "attempt to umount on failed remount test failed (on a signal?)" << std::endl;
	      }
	    } else {
	      cerr << "system() invocation failed during remount test" << std::endl;
	    }
	  }
	}
	if(abort_on_failure) {
	  ceph_abort();
	}
	return reinterpret_cast<void*>(tr);
#else
	return reinterpret_cast<void*>(0);
#endif
      }
    } tester;


    // get monmap
    // 消息通道在监视器初始地址可用后才创建。
    Messenger *messenger = nullptr;
    // 独立客户端承接 FUSE 的低层文件请求。
    StandaloneClient *client;
    // 适配器保存内核会话和本地挂载点。
    CephFuse *cfuse;
    // 挂载时的身份用于查询远端根目录，后续请求可另带调用者身份。
    UserPerm perms;
    // 线程状态单独记录，退出时仍传递主流程的返回值。
    int tester_r = 0;
    // 接收线程通过指针槽返回的探测结果。
    void *tester_rp = nullptr;

    // 按配置启动工作线程，为监视器和客户端提供同一执行环境。
    icp.start(cct->_conf.get_val<std::uint64_t>("client_asio_thread_count"));
    // 由监视器客户端建立初始集群入口。
    MonClient *mc = new MonClient(g_ceph_context, icp);
    int r = mc->build_initial_monmap();
    // 初始地址配置无效时直接退出，不经过下方分级回收路径。
    if (r == -EINVAL) {
      cerr << "failed to generate initial mon list" << std::endl;
      exit(1);
    }
    // 其他负错误码只需跳到尚未创建消息通道的清理层。
    if (r < 0)
      goto out_mc_start_failed;

    // start up network
    // 创建客户端消息通道，先配置连接策略再启动收发。
    messenger = Messenger::create_client_messenger(g_ceph_context, "client");
    // 普通连接采用有损策略，单独为 MDS 会话指定无损策略。
    messenger->set_default_policy(Messenger::Policy::lossy_client(0));
    messenger->set_policy(entity_name_t::TYPE_MDS,
			  Messenger::Policy::lossless_client(0));

    // 把消息通道、监视器和执行池交给同一个独立客户端使用。
    client = new StandaloneClient(messenger, mc, icp);
    // 只有命令行选中了数据访问策略才追加相应标志。
    if (filer_flags) {
      client->set_filer_flags(filer_flags);
    }

    // 将启动通知描述符交给适配器，后台模式由 FUSE 初始化回调报告成功。
    cfuse = new CephFuse(client, forker.get_signal_fd());

    // 解析本地挂载参数并在挂载前向 Client 注册缓存失效等回调。
    r = cfuse->init(newargc, newargv);
    // 适配器初始化失败时消息通道还没有启动。
    if (r != 0) {
      cerr << "ceph-fuse[" << getpid() << "]: fuse failed to initialize" << std::endl;
      goto out_messenger_start_failed;
    }

    cerr << "ceph-fuse[" << getpid() << "]: starting ceph client" << std::endl;
    // 先启动消息收发，客户端初始化才能使用该通道。
    r = messenger->start();
    // 启动失败直接销毁对象，跳过已运行通道的等待路径。
    if (r < 0) {
      cerr << "ceph-fuse[" << getpid() << "]: ceph messenger failed with " << cpp_strerror(-r) << std::endl;
      goto out_messenger_start_failed;
    }

    // start client
    // 初始化客户端内部服务，此时尚未取得 CephFS 根目录。
    r = client->init();
    // 通道已启动，失败时仍须停止收发并等待退出。
    if (r < 0) {
      cerr << "ceph-fuse[" << getpid() << "]: ceph client failed with " << cpp_strerror(-r) << std::endl;
      goto out_init_failed;
    }
    
    // 将本地挂载路径写入客户端元数据，供建立会话时报告。
    client->update_metadata("mount_point", cfuse->get_mount_point());
    // 选取挂载用户和组，未指定的身份由 UserPerm 取进程有效值。
    perms = client->pick_my_perms();
    {
      // start up fuse
      // use my argc, argv (make sure you pass a mount point!)
      // 这里选择远端子树，和命令行给出的本地挂载目录分别使用。
      auto client_mountpoint = g_conf().get_val<std::string>(
        "client_mountpoint");
      auto mountpoint = client_mountpoint.c_str();
      // 开启检查时，Client 会等待暂时不可用的 MDS 恢复或明确判定不可用。
      auto fuse_require_active_mds = g_conf().get_val<bool>(
        "fuse_require_active_mds");
      // 按挂载身份发起根目录属性查询，成功后才能对内核暴露文件系统。
      // Client 通过 GETATTR 元数据请求逐级查询祖先，取得根后遇到父目录拒绝访问仍可继续。
      r = client->mount(mountpoint, perms, fuse_require_active_mds);
      // 远端挂载失败时尚无本地会话可卸载，直接关闭客户端。
      if (r < 0) {
        // 单独提示 MDS 持续不可用，其他挂载错误也统一转为进程失败状态。
        if (r == CEPH_FUSE_NO_MDS_UP) {
          cerr << "ceph-fuse[" << getpid() << "]: probably no MDS server is up?" << std::endl;
        }
        cerr << "ceph-fuse[" << getpid() << "]: ceph mount failed with " << cpp_strerror(-r) << std::endl;
        r = EXIT_FAILURE;
        goto out_shutdown;
      }
    }

    // 建立本地 FUSE 会话，把已取得的远端根接到挂载点。
    r = cfuse->start();
    // 本地启动失败仍要撤销已经成功的远端挂载。
    if (r != 0) {
      cerr << "ceph-fuse[" << getpid() << "]: fuse failed to start" << std::endl;
      goto out_client_unmount;
    }

    cerr << "ceph-fuse[" << getpid() << "]: starting fuse" << std::endl;
    // 先绑定两端对象，再启动可能触发重新挂载的线程。
    tester.init(cfuse, client);
    tester.create("tester");
    // 主线程在会话循环中把内核操作分派给低层回调。
    r = cfuse->loop();
    // 循环结束后等探测线程归还借用的对象，再解出其状态供记录。
    tester.join(&tester_rp);
    tester_r = static_cast<int>(reinterpret_cast<uint64_t>(tester_rp));
    cerr << "ceph-fuse[" << getpid() << "]: fuse finished with error " << r
	 << " and tester_r " << tester_r <<std::endl;

  out_client_unmount:
    // 先退出 CephFS 挂载，再释放本地 FUSE 会话资源。
    client->unmount();
    cfuse->finalize();
  out_shutdown:
    // 停止异步池并关闭已初始化的客户端，随后才拆除底层消息通道。
    icp.stop();
    client->shutdown();
  out_init_failed:
    // 注销挂起信号并停止异步信号处理，避免退出期间继续重载。
    unregister_async_signal_handler(SIGHUP, sighup_handler);
    shutdown_async_signal_handler();

    // wait for messenger to finish
    // 发出停止请求后等待消息线程退出，再销毁它们引用的对象。
    messenger->shutdown();
    messenger->wait();
  out_messenger_start_failed:
    // 按适配器、客户端、消息通道的顺序释放已分配的对象。
    delete cfuse;
    cfuse = nullptr;
    delete client;
    client = nullptr;
    delete messenger;
    messenger = nullptr;
  out_mc_start_failed:
    // 归还重建的参数数组并释放监视器客户端。
    free(newargv);
    delete mc;
    mc = nullptr;
    //cout << "child done" << std::endl;
    // 将主流程状态交回启动通知通道，探测线程的返回码不会覆盖它。
    return forker.signal_exit(r);
  }
}
