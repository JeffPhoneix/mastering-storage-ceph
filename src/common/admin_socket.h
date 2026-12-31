// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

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

#ifndef CEPH_COMMON_ADMIN_SOCKET_H
#define CEPH_COMMON_ADMIN_SOCKET_H

#ifdef WITH_CRIMSON
#include "crimson/admin/admin_socket.h"
#else

#include <atomic>
#include <condition_variable>
#include <list>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>

#include "include/buffer_fwd.h"
#include "include/common_fwd.h"
#include "common/admin_finisher.h"
#include "common/ref.h"
#include "common/cmdparse.h"

#ifdef WIN32
#include "include/win32/fs_compat.h" // for uid_t, gid_t
#endif

// 普通 tell 请求和兼容的监视器请求需要各自的应答类型。
class MCommand;
class MMonCommand;

// 探活命令直接返回这一字节的协议版本，客户端按长度判断。
inline constexpr auto CEPH_ADMIN_SOCK_VERSION = std::string_view("2");

// 完成时传回状态、借用的错误文本和可移走的输出缓冲。
typedef std::function<void(int,std::string_view,ceph::buffer::list&)> asok_finisher;

// 注册表通过这个接口调用各子系统提供的命令实现。
class AdminSocketHook {
public:
  // 同步实现可直接写出字节，也可把结构化内容留给分发层输出。
  /**
   * @brief
   * Handler for admin socket commands, synchronous version
   *
   * Executes action associated with admin command and returns byte-stream output @c out.
   * There is no restriction on output. Each handler defines output semantics.
   * Typically output is textual representation of some ceph's internals.
   * Handler should use provided formatter @c f if structuralized output is being produced.
   *
   * @param command[in] String matching constant part of cmddesc in @ref AdminSocket::register_command
   * @param cmdmap[in]  Parameters extracted from argument part of cmddesc in @ref AdminSocket::register_command
   * @param f[in]       Formatter created according to requestor preference, used by `ceph --format`
   * @param errss[out]  Error stream, should contain details in case of execution failure
   * @param out[out]    Produced output
   *
   * @retval 0 Success, errss is ignored and does not contribute to output
   * @retval <0 Error code, errss is prepended to @c out
   *
   * @note If @c out is empty, then admin socket will try to flush @c f to out.
   */
  virtual int call(
    std::string_view command,
    const cmdmap_t& cmdmap,
    const ceph::buffer::list& inbl,
    ceph::Formatter *f,
    std::ostream& errss,
    ceph::buffer::list& out) = 0;

  // 延后完成时须自行保存所需请求数据，并且只调用一次完成函数。
  /**
   * @brief
   * Handler for admin socket commands, asynchronous version
   *
   * Executes action associated with admin command and prepares byte-stream response.
   * When processing is done @c on_finish must be called.
   * There is no restriction on output. Each handler defines own output semantics.
   * Typically output is textual representation of some ceph's internals.
   * Input @c inbl can be passed, see ceph --in-file.
   * Handler should use provided formatter @c f if structuralized output is being produced.
   * on_finish handler has following parameters:
   * - result code of handler (same as @ref AdminSocketHook::call)
   * - error message, text
   * - output
   *
   * @param[in] command String matching constant part of cmddesc in @ref AdminSocket::register_command
   * @param[in] cmdmap  Parameters extracted from argument part of cmddesc in @ref AdminSocket::register_command
   * @param[in] f       Formatter created according to requestor preference, used by `ceph --format`
   * @param[in] inbl    Input content for handler
   * @param[in] on_finish Function to call when processing is done
   *
   * @note If @c out is empty, then admin socket will try to flush @c f to out.
   */
  virtual void call_async(
    std::string_view command,
    const cmdmap_t& cmdmap,
    ceph::Formatter *f,
    const ceph::buffer::list& inbl,
    asok_finisher on_finish);
  // 允许内置命令通过基类指针释放各自持有的资源。
  virtual ~AdminSocketHook() {}
};

// 本地连接和远端消息共用命令注册表，分别按各自协议应答。
class AdminSocket
{
public:
  // 借用进程上下文，监听资源等到初始化时才申请。
  AdminSocket(CephContext *cct);
  // 析构时请求线程退出并清理套接字路径。
  ~AdminSocket();

  // 禁止复制监听资源，线程入口还依赖对象地址保持不变。
  AdminSocket(const AdminSocket&) = delete;
  AdminSocket& operator =(const AdminSocket&) = delete;
  AdminSocket(AdminSocket&&) = delete;
  AdminSocket& operator =(AdminSocket&&) = delete;

  // 实际按描述提取固定前缀，查找时对请求中的前缀做等值匹配。
  /**
   * register an admin socket command
   *
   * The command is registered under a command string.  Incoming
   * commands are split by space and matched against the longest
   * registered command.  For example, if 'foo' and 'foo bar' are
   * registered, and an incoming command is 'foo bar baz', it is
   * matched with 'foo bar', while 'foo fud' will match 'foo'.
   *
   * The entire incoming command string is passed to the registered
   * hook.
   *
   * @param command command string
   * @param cmddesc command syntax descriptor
   * @param hook implementation
   * @param help help text.  if empty, command will not be included in 'help' output.
   *
   * @return 0 for success, -EEXIST if command already registered.
   */
  int register_command(std::string_view cmddesc,
		       AdminSocketHook *hook,
		       std::string_view help);

  // 按处理器地址移除所有关联项，调用方仍负责其生命周期。
  /*
   * unregister all commands belong to hook.
   */
  void unregister_commands(const AdminSocketHook *hook);

  // 成功时监听线程已启动，失败时调用方不能依赖本地入口可用。
  bool init(const std::string& path);

  // 对已绑定的路径设置属主和属组。
  void chown(uid_t uid, gid_t gid);
  // 按传入的模式位调整套接字文件权限。
  void chmod(mode_t mode);

  // 解析或匹配失败也通过回调返回，回调可能在本次调用内执行。
  /// execute (async)
  void execute_command(
    const std::vector<std::string>& cmd,
    const ceph::buffer::list& inbl,
    asok_finisher on_fin);

  // 普通构建中等待结果移交后返回，输出指针须在等待期间有效。
  /// execute (blocking)
  int execute_command(
    const std::vector<std::string>& cmd,
    const ceph::buffer::list& inbl,
    std::ostream& errss,
    ceph::buffer::list *outbl);

  // 保存普通消息引用，唤醒管理线程后由完成回调应答。
  void queue_tell_command(ceph::cref_t<MCommand> m);
  // 旧监视器协议另行排队，以便回送带原命令的确认消息。
  void queue_tell_command(ceph::cref_t<MMonCommand> m); // for compat

private:

  // 先请求退出，再撤销内置命令及路径登记。
  void shutdown();
  // 写入一个提示字节，命令数据仍留在队列中。
  void wakeup();

  // 成功时同时交出读写端，失败时返回非空错误说明。
  std::string create_wakeup_pipe(int *pipe_rd, int *pipe_wr);
  // 写入成功后才等待线程结束并关闭读端。
  std::string destroy_wakeup_pipe();
  // 仅在绑定和监听均成功后交出描述符。
  std::string bind_and_listen(const std::string &sock_path, int *fd);

  // 线程由本对象持有，正常关闭时由发起关闭的一方等待退出。
  std::thread th;
  // 轮询本地监听端和内部唤醒端。
  void entry() noexcept;
  // 每条本地连接只接收一条命令并回送一次结果。
  void do_accept();
  // 在锁内取走两批消息，锁外分别分发。
  void do_tell_queue();

  // 上下文提供配置和日志，延后完成的回调也会使用它。
  CephContext *m_cct;
  // 保存绑定路径，供权限调整和退出清理使用。
  std::string m_path;
  // 监听描述符初值表示尚未绑定，单次连接另有描述符。
  int m_sock_fd = -1;
  // 管理线程轮询读端，正常退出前须保持可读。
  int m_wakeup_rd_fd = -1;
  // 入队和关闭共用写端，负值也用于跳过重复关闭。
  int m_wakeup_wr_fd = -1;
  // 退出标志只传递停止请求，队列的可见性由另一把锁保证。
  // set by shutdown(), polled by entry(); relaxed is enough: it guards
  // no other data, and shutdown() joins the thread
  std::atomic<bool> m_shutdown = false;

  // 标记已选中处理器到调用返回的区间，不统计尚未完成的回调。
  bool in_hook = false;
  // 注销方在此等待调用返回，再检查占用标志。
  std::condition_variable in_hook_cond;
  // 注册、查找和注销共用此锁，调用外部处理器时释放。
  std::mutex lock;  // protects `hooks`
  // 同一版本处理器服务探活和版本查询等多个前缀。
  std::unique_ptr<AdminSocketHook> version_hook;
  // 持有读取注册表中帮助文本的内置处理器。
  std::unique_ptr<AdminSocketHook> help_hook;
  // 持有导出命令参数描述的内置处理器。
  std::unique_ptr<AdminSocketHook> getdescs_hook;
  // 信号处理器随管理套接字销毁。
  std::unique_ptr<AdminSocketHook> raise_hook;

  // 同一把锁协调两种消息的入队与整批取走。
  std::mutex tell_lock;
  // 普通队列保留消息引用，直至移交给管理线程。
  std::list<ceph::cref_t<MCommand>> tell_queue;
  // 兼容队列单独保持入队顺序，两队之间没有全局顺序。
  std::list<ceph::cref_t<MMonCommand>> tell_legacy_queue;

  // 同一前缀可有多份参数描述，每项绑定一个处理器。
  struct hook_info {
    // 注册表借用指针，注销时不负责删除对象。
    AdminSocketHook* hook;
    // 保存完整语法，匹配时用它校验请求参数。
    std::string desc;
    // 空帮助文本使该项在帮助列表中隐藏。
    std::string help;

    // 复制两个字符串视图，使登记信息独立于调用方的字符串。
    hook_info(AdminSocketHook* hook, std::string_view desc,
	      std::string_view help)
      : hook(hook), desc(desc), help(help) {}
  };

  // 返回首个通过校验的处理器，失败时用正错误码区分无前缀和参数不符。
  /// find the first hook which matches the given prefix and cmdmap
  std::pair<int, AdminSocketHook*> find_matched_hook(
    std::string& prefix,
    const cmdmap_t& cmdmap);

  // 以固定命令前缀为键，保留参数形式不同的候选项。
  std::multimap<std::string, hook_info, std::less<>> hooks;

  friend class AdminSocketTest;
  friend class HelpHook;
  friend class GetdescsHook;
};

#endif
#endif
