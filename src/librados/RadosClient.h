// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2012 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_LIBRADOS_RADOSCLIENT_H
#define CEPH_LIBRADOS_RADOSCLIENT_H

#include <functional>
#include <memory>
#include <string>

#include "msg/Dispatcher.h"

#include "common/async/context_pool.h"
#include "common/config_fwd.h"
#include "common/Cond.h"
#include "common/ceph_mutex.h"
#include "common/ceph_time.h"
#include "common/config_obs.h"
#include "include/common_fwd.h"
#include "include/rados/librados.h"
#include "include/rados/librados.hpp"
#include "mon/MonClient.h"
#include "mgr/MgrClient.h"

#include "IoCtxImpl.h"

struct Context;
class Message;
class MLog;
class Messenger;
class AioCompletionImpl;

namespace neorados { namespace detail { class RadosClient; }}

// 一个客户端管理集群会话和共享的对象请求通道，各池上下文复用它们。
class librados::RadosClient : public Dispatcher,
			      public md_config_obs_t
{
  // 允许新接口的适配层访问现有客户端内部组件。
  friend neorados::detail::RadosClient;
public:
  // 沿用分发器中的上下文指针，引用的归还由下方成员负责。
  using Dispatcher::cct;
private:
  // 接管构造时取得的上下文引用，最后调用 put 以配对释放。
  std::unique_ptr<CephContext,
		  std::function<void(CephContext*)>> cct_deleter;

public:
  // 引用上下文中的实时配置，供连接和订阅更新使用。
  const ConfigProxy& conf{cct->_conf};
  // 运行监视器与 Objecter 的异步任务，线程数可随配置调整。
  ceph::async::io_context_pool poolctx;
private:
  // 连接状态决定能否查询地图以及是否丢弃迟到消息。
  enum {
    // 初始和停机状态，等图入口返回未连接。
    DISCONNECTED,
    // 引导和认证期间再次连接会报告正在进行。
    CONNECTING,
    // 对象请求通道已启动，首次查池仍可能等待地图。
    CONNECTED,
  } state{DISCONNECTED};

  // 负责认证、订阅地图和提交监视器命令。
  MonClient monclient{cct, poolctx};
  // 复用监视器地图，传输端点等连接时再绑定。
  MgrClient mgrclient{cct, nullptr, &monclient.monmap};
  // 多个协议客户端共享的传输端点，创建前和失败清理后为空。
  Messenger *messenger{nullptr};

  // 认证成功后发布的全局编号，零表示尚未发布或已经停机。
  uint64_t instance_id{0};

  // Optional name suffix for objecter admin socket command.
  // If empty, registers as "objecter_requests".
  // If non-empty, registers as "objecter_requests.<name>".
  std::string objecter_admin_socket_name;

  // 在客户端锁内按消息类型决定是否接手消息引用。
  bool _dispatch(Message *m);
  // 串行检查断开状态并处理前序分发器留下的消息。
  bool ms_dispatch(Message *m) override;

  // 底层连接建立不直接发布集群已连接状态。
  void ms_handle_connect(Connection *con) override;
  // 返回未处理，让分发链继续处理本端重置。
  bool ms_handle_reset(Connection *con) override;
  // 对端重置由具体协议组件跟踪。
  void ms_handle_remote_reset(Connection *con) override;
  // 拒绝连接事件继续交由其他分发器判断。
  bool ms_handle_refused(Connection *con) override;

  // 连接时创建，负责地图、对象请求路由和回复匹配。
  Objecter *objecter{nullptr};

  // 协调消息分发、首图等待、停机状态切换和客户端引用计数。
  ceph::mutex lock = ceph::make_mutex("librados::RadosClient::lock");
  // 地图分发唤醒等待线程，是否已有首图仍由 Objecter 的版本决定。
  ceph::condition_variable cond;
  // 初始持有者占一份，最后一次归还由调用者负责销毁客户端。
  int refcnt{1};

  version_t log_last_version{0};
  rados_log_callback_t log_cb{nullptr};
  rados_log_callback2_t log_cb2{nullptr};
  void *log_cb_arg{nullptr};
  std::string log_watch;

  // 记录是否已经登记服务，连接前登记也会占用注册位置。
  bool service_daemon = false;
  // 实例名与服务类型共同标识上报给管理器的守护进程。
  std::string daemon_name, service_name;
  // 保存系统信息和调用方附加的静态键值，供连接时补交。
  std::map<std::string,std::string> daemon_metadata;
  // 从秒数配置转换的等待时长，零表示等首图时不设限。
  ceph::timespan rados_mon_op_timeout{};

  // 等到本地图版本非零，调用方进入前不能持客户端锁。
  int wait_for_osdmap();

public:
  // 在执行池上串行运行完成回调，和 Objecter 的监听回调队列分开。
  boost::asio::strand<boost::asio::io_context::executor_type>
      finish_strand{poolctx.get_executor()};

  // 持有上下文并订阅配置，网络连接由调用方另行建立。
  explicit RadosClient(CephContext *cct);
  // 解除配置订阅并销毁残留组件，运行中的连接需先停机。
  ~RadosClient() override;
  int ping_monitor(std::string mon_id, std::string *result);
  // 完成认证并启动对象通道，返回零不保证首张地图已到。
  int connect();
  // 停止会话和工作线程，已断开时可直接返回。
  void shutdown();

  /// Set the name suffix for the objecter admin socket command.
  /// Call before connect(). If non-empty, the command will be
  /// registered as "objecter_requests.<name>" instead of "objecter_requests".
  void set_objecter_admin_socket_name(std::string name) {
    objecter_admin_socket_name = std::move(name);
  }

  // 阻塞到 Objecter 先前排入的监听回调执行完毕。
  int watch_flush();
  // 异步排入监听队列标记，完成状态和用户回调分阶段交付。
  int async_watch_flush(AioCompletionImpl *c);

  // 读取当前实例编号，停机时重置为零。
  uint64_t get_instance_id();

  // 取得地图要求的最低 OSD 发行版。
  int get_min_compatible_osd(int8_t* require_osd_release);
  // 同时输出地图推导和集群要求的两个客户端兼容下限。
  int get_min_compatible_client(int8_t* min_compat_client,
                                int8_t* require_min_compat_client);

  // 追到监视器查询所得的地图版本，等待失败返回错误。
  int wait_for_latest_osdmap();

  // 名称解析成功后才交付绑定池编号的上下文。
  int create_ioctx(const char *name, IoCtxImpl **io);
  // 按编号反查确认池存在后创建当前版本视图。
  int create_ioctx(int64_t, IoCtxImpl **io);

  // 将集群唯一标识写入非空字符串地址。
  int get_fsid(std::string *s);
  // 返回池编号或负错误，名称未命中时最多补查一次。
  int64_t lookup_pool(const char *name);
  // 旧接口在查询失败时也返回假。
  bool pool_requires_alignment(int64_t pool_id);
  // 仅成功时写出是否要求对齐追加，错误由返回码区分。
  int pool_requires_alignment2(int64_t pool_id, bool *req);
  // 返回条带宽度的字节数，失败退化为零。
  uint64_t pool_required_alignment(int64_t pool_id);
  // 成功时写出条带字节数，单独保留参数和查池错误。
  int pool_required_alignment2(int64_t pool_id, uint64_t *alignment);
  // 反查名称默认只看本地图，可显式要求未命中时追图一次。
  int pool_get_name(uint64_t pool_id, std::string *name,
		    bool wait_latest_map = false);

  // 向列表追加可见池，省略迁移源池。
  int pool_list(std::list<std::pair<int64_t, std::string> >& ls);
  // 按池名合并统计，调用方应将按池统计标志预置为假。
  int get_pool_stats(std::list<std::string>& ls, std::map<std::string,::pool_stat_t> *result,
    bool *per_pool);
  // 等待不限定池编号的全局容量统计。
  int get_fs_stats(ceph_statfs& result);
  // 以一或零表示自管快照模式，负值表示查询失败。
  int pool_is_in_selfmanaged_snaps_mode(const std::string& pool);

  /*
  -1 was set as the default value and monitor will pickup the right crush rule with below order:
    a) osd pool default crush replicated rule
    b) the first rule
    c) error out if no value find
  */
  // 同步建池，空名称在本地被拒绝。
  int pool_create(std::string& name, int16_t crush_rule=-1);
  // 提交前仍可能等首图，最终结果通过池完成对象交付。
  int pool_create_async(std::string& name, PoolAsyncCompletionImpl *c,
			int16_t crush_rule=-1);
  // 缓存池返回基础池编号，无上级时返回自身编号。
  int pool_get_base_tier(int64_t pool_id, int64_t* base_tier);
  // 按名删除并等待最终状态。
  int pool_delete(const char *name);

  // 转交删除请求，池不存在也可能从完成对象获知。
  int pool_delete_async(const char *name, PoolAsyncCompletionImpl *c);

  // 请求封禁客户端地址，过期秒数为零时采用服务端默认值。
  int blocklist_add(const std::string& client_address, uint32_t expire_seconds);

  // 等待监视器命令结果，文本和二进制输出均可省略。
  int mon_command(std::vector<std::string> &&cmd, bufferlist &&inbl,
	          bufferlist *outbl, std::string *outs);
  // 完成通知前先写可选输出，调用方需维持这些存储的生命周期。
  void mon_command_async(std::vector<std::string>&& cmd, bufferlist &&inbl,
                         bufferlist *outbl, std::string *outs, Context *on_finish);
  // 指定监视器序号并同步取得命令结果。
  int mon_command(int rank,
		  std::vector<std::string>&& cmd, bufferlist &&inbl,
	          bufferlist *outbl, std::string *outs);
  // 指定监视器名称并同步取得命令结果。
  int mon_command(std::string&& name,
		  std::vector<std::string>&& cmd, bufferlist &&inbl,
	          bufferlist *outbl, std::string *outs);
  // 向管理器提交命令，按配置决定是否限时等待。
  int mgr_command(std::vector<std::string>&& cmd, bufferlist &&inbl,
	          bufferlist *outbl, std::string *outs);
  // 定向发送给具名管理器，启动失败直接返回。
  int mgr_command(
    std::string&& name,
    std::vector<std::string>&& cmd, bufferlist &&inbl,
    bufferlist *outbl, std::string *outs);
  // 由 Objecter 向非负编号的 OSD 路由命令。
  int osd_command(int osd, std::vector<std::string>&& cmd, bufferlist&& inbl,
                  bufferlist *poutbl, std::string *prs);
  // 按放置组定位命令目标并等待回复。
  int pg_command(pg_t pgid, std::vector<std::string>&& cmd, bufferlist&& inbl,
	         bufferlist *poutbl, std::string *prs);

  void handle_log(MLog *m);
  int monitor_log(const std::string& level, rados_log_callback_t cb,
		  rados_log_callback2_t cb2, void *arg);

  // 增加共享客户端的持有计数。
  void get();
  // 仅归还最后一份引用时返回真，函数本身不销毁客户端。
  bool put();
  void blocklist_self(bool set);

  // 复制消息器当前地址列表的文本表示。
  std::string get_addrs() const;

  // 登记唯一服务身份，允许连接前暂存静态元数据。
  int service_daemon_register(
    const std::string& service,  ///< service name (e.g., 'rgw')
    const std::string& name,     ///< daemon name (e.g., 'gwfoo')
    const std::map<std::string,std::string>& metadata); ///< static metadata about daemon
  // 仅在连接建立后向管理器移交动态状态表。
  int service_daemon_update_status(
    std::map<std::string,std::string>&& status);

  // 读取监视器地图标明的必需特性集合。
  mon_feature_t get_required_monitor_features() const;

  int get_inconsistent_pgs(int64_t pool_id, std::vector<std::string>* pgs);
  // 返回需要动态跟踪的线程数和超时配置键。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 仅重建发生变化的线程池或更新后续等待使用的时长。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override;
};

#endif
