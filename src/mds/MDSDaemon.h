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

#ifndef CEPH_MDS_H
#define CEPH_MDS_H

#include <string_view>

#include "common/admin_finisher.h" // for asok_finisher
#include "common/LogClient.h"
#include "common/fair_mutex.h"
#include "common/Timer.h"
#include "mgr/MgrClient.h"
#include "msg/Dispatcher.h"

#include "Beacon.h"

// 集群内部通信使用的协议版本与下面按 epoch 更新的 MDSMap 分开维护。
#define CEPH_MDS_PROTOCOL    36 /* cluster internal */

namespace boost::asio { class io_context; }
class Context;
class MDSAuthCaps;
class MDSMap;
class MDSRankDispatcher;
class Messenger;
class MonClient;
class MCommand;
class MMDSMap;

// 守护进程在尚未获分 rank 时就接收集群消息，获分后再把元数据业务交给 rank。
class MDSDaemon : public Dispatcher {
 public:
  // 调用方需让通信对象和异步执行环境在守护进程使用期间保持有效。
  MDSDaemon(std::string_view n, Messenger *m, MonClient *mc,
	    boost::asio::io_context& ioctx);

  // 主程序确认可清理后才析构，所创建的 rank 随守护进程释放。
  ~MDSDaemon() override;

  // 返回构造时记录的单调时钟起点，分配 rank 不会重置它。
  mono_time get_starttime() const {
    return starttime;
  }
  // 返回自构造以来的浮点秒数，包含等待加入集群的时间。
  std::chrono::duration<double> get_uptime() const {
    mono_time now = mono_clock::now();
    return std::chrono::duration<double>(now-starttime);
  }

  // handle a signal (e.g., SIGTERM)
  // 信号回调与消息分派共用停机标志，重复信号无需再次拆除子系统。
  void handle_signal(int signum);

  // 完成认证、订阅和周期调度即可返回，rank 分配另由地图消息驱动。
  int init();

  /**
   * Hint at whether we were shutdown gracefully (i.e. we were only
   * in standby, or our rank was stopped).  Should be removed once
   * we handle shutdown properly (e.g. clear out all message queues)
   * such that deleting xlists doesn't assert.
   */
  // 主程序据此决定是否显式析构守护进程和 Messenger。
  bool is_clean_shutdown();

  /* Global MDS lock: every time someone takes this, they must
   * also check the `stopping` flag.  If stopping is true, you
   * must either do nothing and immediately drop the lock, or
   * never drop the lock again (i.e. call respawn()) */
  // 地图替换、rank 分派、连接回调和定时任务在这把锁下串行访问共享状态。
  ceph::fair_mutex mds_lock{"MDSDaemon::mds_lock"};
  // 停机等待信标应答时会暂时放锁，后来取锁的分派线程必须先检查此标志。
  bool stopping = false;

  // 定时器以同一把全局锁执行回调，获分 rank 后也供其安排任务。
  class CommonSafeTimer<ceph::fair_mutex> timer;
  // 非空时用此路径覆盖进程的 Kerberos 客户端密钥表设置。
  std::string gss_ktfile_client{};

  // 主程序在初始化前补入原始参数个数，不含结尾的空指针。
  int orig_argc;
  // 借用启动参数数组，重启时逐项复用字符串。
  const char **orig_argv;


 protected:
  // admin socket handling
  // 异步钩子通过受保护的命令入口把完成回调交给守护进程。
  friend class MDSSocketHook;

  // special message types
  friend class C_MDS_Send_Command_Reply;

  // 持锁替换下一次周期事件，启动和每轮回调共用此入口。
  void reset_tick();
  // 此处仅声明等待接口，当前初始化路径没有等待支持对象映射的存储节点。
  void wait_for_omap_osds();

  // 在全局锁外注册命令，因为命令执行路径也会获取全局锁。
  void set_up_admin_socket();
  // 注销同一钩子下的命令后再释放钩子对象。
  void clean_up_admin_socket();
  void check_ops_in_flight(); // send off any slow ops to monitor
  // 本地处理或转交 rank，最终由接手的一方通过回调返回结果。
  void asok_command(
    std::string_view command,
    const cmdmap_t& cmdmap,
    Formatter *f,
    const bufferlist &inbl,
    asok_finisher on_finish);

  void dump_status(Formatter *f);

  /**
   * Terminate this daemon process.
   *
   * This function will return, but once it does so the calling thread
   * must do no more work as all subsystems will have been shut down.
   */
  // 调用时须持锁，返回时已重获锁且不能继续分派业务。
  void suicide();

  /**
   * Start a new daemon process with the same command line parameters that
   * this process was run with, then terminate this process
   */
  // 成功时替换进程映像，失败也不会返回旧 rank 继续执行。
  void respawn();

  // 每轮先安排下一次定时事件，有 rank 时才推进其后台工作。
  void tick();

  // 返回真表示消息已消费，包含因来源不符而丢弃的消息。
  bool handle_core_message(const cref_t<Message> &m);
  
  // 校验连接会话及命令权限，合法请求转到管理套接字队列。
  void handle_command(const cref_t<MCommand> &m);
  // 持锁接纳更新的地图，按本进程的全局标识决定等待、建 rank 或重启。
  void handle_mds_map(const cref_t<MMDSMap> &m);

  // 信标向监视器报告期望状态和已知地图版本。
  Beacon beacon;

  // 保存启动时的守护进程名，分配的 rank 编号可以稍后才确定。
  std::string name;

  // 主程序持有通信对象，守护进程用它注册分派器并断开失效地址。
  Messenger    *messenger;
  // 监视器客户端负责认证、提供本进程全局标识和维护地图订阅。
  MonClient    *monc;
  // 将主程序的异步执行环境传给之后创建的 rank。
  boost::asio::io_context& ioctx;
  // 本进程首次出现在地图中时才启动管理器客户端。
  MgrClient     mgrc;
  // rank 引用这个智能指针本身，替换其内容后即可读到新图。
  std::unique_ptr<MDSMap> mdsmap;
  // 监视器会话重置时由监视器客户端通知日志客户端。
  LogClient    log_client;
  // 守护进程与 rank 共用的集群日志通道。
  LogChannelRef clog;

  // 普通待命时为空，跟随回放也需要创建 rank 分派器。
  MDSRankDispatcher *mds_rank = nullptr;

  // tick and other timer fun
  // 保存最近安排的周期事件以便替换或在停机时取消。
  Context *tick_event = nullptr;
  // 所有已注册命令共用此钩子，注销后置空。
  class MDSSocketHook *asok_hook = nullptr;

 private:
  // 先尝试进程级分派，余下消息只有在存在 rank 时才可下交。
  Dispatcher::dispatch_result_t ms_dispatch2(const ref_t<Message> &m) override;
  // 快速认证只校验权限能否解析，不接触会话表。
  bool ms_handle_fast_authentication(Connection *con) override;
  // 接收入站连接时按对端身份复用或创建会话并更新权限。
  void ms_handle_accept(Connection *con) override;
  // 主动建连回调不负责建立客户端会话。
  void ms_handle_connect(Connection *con) override;
  // 本地重置可清除已关闭会话的连接引用，仍允许其他分派器观察重置。
  bool ms_handle_reset(Connection *con) override;
  // 对端重置只拆除已绑定且已关闭的客户端会话连接。
  void ms_handle_remote_reset(Connection *con) override;
  // 连接被拒时不在本层接管重试。
  bool ms_handle_refused(Connection *con) override;

  // 先清除旧授权，再按全权标志或编码的规则填充输出参数。
  bool parse_caps(const AuthCapsInfo&, MDSAuthCaps&);

  // 构造时取单调时钟读数，避免系统时间校正改变运行时长。
  mono_time starttime = mono_clock::zero();
};

#endif
