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

#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>

#include <iostream>
#include <string>
#include <sstream>
#include <pthread.h>
#include <errno.h>

#include "common/ceph_context.h"
#include "common/config.h"
#include "common/common_init.h"
#include "common/ceph_json.h"
#include "common/errno.h"
#include "common/ceph_json.h"
#include "common/async/blocked_completion.h"
#include "include/buffer.h"
#include "include/stringify.h"
#include "include/util.h"
#include "log/Log.h"

#include "msg/Messenger.h"

// needed for static_cast
#include "messages/MLog.h"

#include "AioCompletionImpl.h"
#include "IoCtxImpl.h"
#include "PoolAsyncCompletionImpl.h"
#include "RadosClient.h"

#include "include/ceph_assert.h"
#include "common/EventTrace.h"

#define dout_subsys ceph_subsys_rados
#undef dout_prefix
#define dout_prefix *_dout << "librados: "

using std::ostringstream;
using std::string;
using std::map;
using std::vector;
using namespace std::literals;

namespace bc = boost::container;
namespace bs = boost::system;
namespace ca = ceph::async;
namespace cb = ceph::buffer;

// 客户端持有一份上下文引用，成员析构时由删除器配对归还。
librados::RadosClient::RadosClient(CephContext *cct_)
  : Dispatcher(cct_->get()),
    cct_deleter{cct, [](CephContext *p) {p->put();}}
{
  auto& conf = cct->_conf;
  // 先订阅配置变更，再按秒读取首次等图和管理命令使用的超时。
  conf.add_observer(this);
  rados_mon_op_timeout = conf.get_val<std::chrono::seconds>("rados_mon_op_timeout");
}

// 按池名解析编号，本地图查无此池时再向监视器核对版本。
int64_t librados::RadosClient::lookup_pool(const char *name)
{
  // 连接成功时首张图可能尚未送达，不能直接把空图当作查无此池。
  int r = wait_for_osdmap();
  // 未连接或等图超时就原样返回，保留与池不存在的区别。
  if (r < 0) {
    return r;
  }

  // 在 Objecter 的共享锁内查名，只带出编号或错误码。
  int64_t ret = objecter->with_osdmap(std::mem_fn(&OSDMap::lookup_pg_pool_name),
                                 name);
  // 仅未命中可能因新池尚未同步而补查，命中不会主动刷新。
  if (-ENOENT == ret) {
    // Make sure we have the latest map
    // 离开读图回调后再等新版本，让更新路径能取得写锁。
    int r = wait_for_latest_osdmap();
    // 追图失败时优先报告等待错误，不能确认池是否存在。
    if (r < 0)
      return r;
    // 用更新后的图再查一次，仍未命中就返回该次错误。
    ret = objecter->with_osdmap(std::mem_fn(&OSDMap::lookup_pg_pool_name),
                                 name);
  }

  return ret;
}

// 旧接口把查询失败也映射为假，调用方无法据此排除对齐要求。
bool librados::RadosClient::pool_requires_alignment(int64_t pool_id)
{
  bool required;
  // 由带状态码的接口填入结果，失败时不读取未赋值的布尔量。
  int r = pool_requires_alignment2(pool_id, &required);
  if (r < 0) {
    // Cast answer to false, this is a little bit problematic
    // since we really don't know the answer yet, say.
    return false;
  }

  return required;
}

// a safer version of pool_requires_alignment
// 将追加是否要求对齐与查询本身的成败分开返回。
int librados::RadosClient::pool_requires_alignment2(int64_t pool_id,
						    bool *req)
{
  // 缺少结果地址时直接拒绝，无需等待集群视图。
  if (!req)
    return -EINVAL;

  // 至少取得一张有效图，失败时保持调用方的输出不变。
  int r = wait_for_osdmap();
  if (r < 0) {
    return r;
  }

  // 在同一版图中检查池并读取属性，避免两次访问之间池被移除。
  return objecter->with_osdmap([req, pool_id](const OSDMap& o) {
      // 本地图缺少该编号就报错，此处不触发按名称查询的刷新。
      if (!o.have_pg_pool(pool_id)) {
	return -ENOENT;
      }
      // 纠删码池未启用覆盖写时才要求对齐追加。
      *req = o.get_pg_pool(pool_id)->requires_aligned_append();
      return 0;
    });
}

// 旧接口用零兼容查询失败，不能用它判断池是否存在。
uint64_t librados::RadosClient::pool_required_alignment(int64_t pool_id)
{
  uint64_t alignment;
  // 仅在查询成功后读取按字节表示的条带宽度。
  int r = pool_required_alignment2(pool_id, &alignment);
  if (r < 0) {
    return 0;
  }

  return alignment;
}

// a safer version of pool_required_alignment
// 返回池的条带宽度，是否强制对齐需另查追加策略。
int librados::RadosClient::pool_required_alignment2(int64_t pool_id,
						    uint64_t *alignment)
{
  // 输出指针为空时返回参数错误，避免在读图回调中解引用。
  if (!alignment)
    return -EINVAL;

  // 等图失败直接传回错误，不向输出地址写入默认值。
  int r = wait_for_osdmap();
  if (r < 0) {
    return r;
  }

  // 共享锁覆盖存在性判断和宽度读取，池指针不离开回调。
  return objecter->with_osdmap([alignment, pool_id](const OSDMap &o) {
      // 未找到池就返回缺失错误，不根据编号推算宽度。
      if (!o.have_pg_pool(pool_id)) {
	return -ENOENT;
      }
      // 取池配置的整条条带字节数，即使未要求对齐也不在这里改成零。
      *alignment = o.get_pg_pool(pool_id)->required_alignment();
      return 0;
    });
}

// 按编号反查池名，由调用方选择首次未命中后是否追图。
int librados::RadosClient::pool_get_name(uint64_t pool_id, std::string *s, bool wait_latest_map)
{
  // 先等首图，连接或等待错误不进入补查流程。
  int r = wait_for_osdmap();
  if (r < 0)
    return r;
  retry:
  // 每轮都重新进入读图临界区，避免沿用旧图中的池指针。
  objecter->with_osdmap([&](const OSDMap& o) {
      // 缺失时只记录错误，保留调用方原有字符串。
      if (!o.have_pg_pool(pool_id)) {
	r = -ENOENT;
      } else {
	r = 0;
	// 复制名称后即可释放共享锁，调用方无需持有地图。
	*s = o.get_pool_name(pool_id);
      }
    });
  // 仅在允许追图且池不存在时向监视器查询最新版本。
  if (r == -ENOENT && wait_latest_map) {
    r = wait_for_latest_osdmap();
    // 等待失败时返回新错误，避免将超时解释成池已删除。
    if (r < 0)
      return r;
    // 回跳前耗尽补查机会，防止不存在的编号引起无限等待。
    wait_latest_map = false;
    goto retry;
  }

  return r;
}

// 从监视器客户端取得集群唯一标识并以文本交给调用方。
int librados::RadosClient::get_fsid(std::string *s)
{
  // 没有接收字符串的地址时拒绝查询。
  if (!s)
    return -EINVAL;
  // 与客户端状态切换的持锁段互斥，在锁内取出并转换标识。
  std::lock_guard l(lock);
  ostringstream oss;
  oss << monclient.get_fsid();
  *s = oss.str();
  return 0;
}

int librados::RadosClient::ping_monitor(const string mon_id, string *result)
{
  int err = 0;
  /* If we haven't yet connected, we have no way of telling whether we
   * already built monc's initial monmap.  IF we are in CONNECTED state,
   * then it is safe to assume that we went through connect(), which does
   * build a monmap.
   */
  if (state != CONNECTED) {
    ldout(cct, 10) << __func__ << " build monmap" << dendl;
    err = monclient.build_initial_monmap();
  }
  if (err < 0) {
    return err;
  }

  err = monclient.ping_monitor(mon_id, result);
  return err;
}

// 建立监视器会话和对象请求通道，首张 OSDMap 由使用方另等。
int librados::RadosClient::connect()
{
  int err;

  // already connected?
  // 区分连接仍在进行和连接已经建立，避免重复初始化组件。
  if (state == CONNECTING)
    return -EINPROGRESS;
  if (state == CONNECTED)
    return -EISCONN;
  // 在引导前标记连接中，后续注册服务会据此判断能否立即转交。
  state = CONNECTING;

  if (!cct->_log->is_started()) {
    cct->_log->start();
  }

  {
    // 临时监视器客户端只负责引导，离开作用域即释放。
    MonClient mc_bootstrap(cct, poolctx);
    // 先取监视器图和集群配置，让后续初始化使用引导结果。
    err = mc_bootstrap.get_monmap_and_config();
    // 此处直接返回会保留连接中状态，没有经过末尾的状态复位。
    if (err < 0)
      return err;
  }

  // 配置就绪后完成公共上下文初始化。
  common_init_finish(cct);

  // 按配置线程数启动执行池，供监视器和对象请求的异步工作使用。
  poolctx.start(cct->_conf.get_val<std::uint64_t>("librados_thread_count"));

  // get monmap
  // 为常驻监视器客户端建立初始寻址信息。
  err = monclient.build_initial_monmap();
  // 从这里开始的失败转入公共出口恢复断开状态。
  if (err < 0)
    goto out;

  // 为接下来的消息器和 Objecter 分配失败预置内存错误。
  err = -ENOMEM;
  // 创建本客户端共享的消息传输端点。
  messenger = Messenger::create_client_messenger(cct, "radosclient");
  // 缺少传输端点时无法继续注册分发器。
  if (!messenger)
    goto out;

  // require OSDREPLYMUX feature.  this means we will fail to talk to
  // old servers.  this is necessary because otherwise we won't know
  // how to decompose the reply data into its constituent pieces.
  // 协商时要求对端能区分复合操作中各子操作的回复数据。
  messenger->set_default_policy(Messenger::Policy::lossy_client(CEPH_FEATURE_OSDREPLYMUX));

  ldout(cct, 1) << "starting msgr at " << messenger->get_myaddrs() << dendl;

  ldout(cct, 1) << "starting objecter" << dendl;

  // 让所有池上下文共用同一套路由、监视器会话和执行池。
  objecter = new (std::nothrow) Objecter(cct, messenger, &monclient, poolctx,
					 objecter_admin_socket_name);
  // 分配失败保留预置错误，由出口回收已创建的消息器。
  if (!objecter)
    goto out;
  // 启用请求预算限制，提交路径可能等待在途请求释放额度。
  objecter->set_balanced_budget();
  // Clients must direct ops to the source of a pool migration
  // 迁移期间按源池路由客户端操作，区别于列池时展示的目标池。
  objecter->set_honor_pool_migration();

  // 监视器和管理器共用传输端点，各自维护协议状态。
  monclient.set_messenger(messenger);
  mgrclient.set_messenger(messenger);

  // 在消息器开始接收前初始化对象请求分发器。
  objecter->init();
  // 先让管理器识别自己的消息，再让 Objecter 处理对象回复和地图。
  messenger->add_dispatcher_head(&mgrclient);
  messenger->add_dispatcher_tail(objecter);
  // 本客户端排在 Objecter 后面，收到地图通知时可复查已更新的版本。
  messenger->add_dispatcher_tail(this);

  // 分发顺序确定后再启动传输。
  messenger->start();

  ldout(cct, 1) << "setting wanted keys" << dendl;
  // 认证时同时申请访问监视器、存储守护进程和管理器的服务密钥。
  monclient.set_want_keys(
      CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD | CEPH_ENTITY_TYPE_MGR);
  ldout(cct, 1) << "calling monclient init" << dendl;
  // 初始化常驻监视器会话，之后才能发起认证。
  err = monclient.init();
  // 传输已启动，初始化失败需先停用已运行组件再释放对象。
  if (err) {
    ldout(cct, 0) << conf->name << " initialization error " << cpp_strerror(-err) << dendl;
    shutdown();
    goto out;
  }

  // 将挂载超时换算为秒，限制本次认证等待。
  err = monclient.authenticate(std::chrono::duration<double>(conf.get_val<std::chrono::seconds>("client_mount_timeout")).count());
  // 认证失败沿用停机清理路径，不对外发布实例编号。
  if (err) {
    ldout(cct, 0) << conf->name << " authentication error " << cpp_strerror(-err) << dendl;
    shutdown();
    goto out;
  }
  // 用认证分配的全局编号标识后续客户端连接。
  messenger->set_myname(entity_name_t::CLIENT(monclient.get_global_id()));

  // Detect older cluster, put mgrclient into compatible mode
  // 监视器未要求 Luminous 特性时允许集群缺少管理器。
  mgrclient.set_mgr_optional(
      !get_required_monitor_features().contains_all(
        ceph::features::mon::FEATURE_LUMINOUS));

  // MgrClient needs this (it doesn't have MonClient reference itself)
  // 由监视器客户端代订管理器地图，从版本零开始请求。
  monclient.sub_want("mgrmap", 0, 0);
  // 发出更新后的订阅，让管理器客户端获得寻址信息。
  monclient.renew_subs();

  // 连接前登记过服务时，在启动管理器客户端前补交身份和元数据。
  if (service_daemon) {
    ldout(cct, 10) << __func__ << " registering as " << service_name << "."
		   << daemon_name << dendl;
    mgrclient.service_daemon_register(service_name, daemon_name,
				      daemon_metadata);
  }
  // 启动管理器客户端以处理服务注册和命令。
  mgrclient.init();

  // 设置对象请求携带的客户端实例代次，区别于认证分配的全局编号。
  objecter->set_client_incarnation(0);
  // 启动对象路由和地图跟踪，此时不能假定首图已到。
  objecter->start();
  // 与停机和消息分发的持锁段互斥，一起更新连接状态和实例编号。
  lock.lock();

  state = CONNECTED;
  instance_id = monclient.get_global_id();

  // 发布完实例信息即释放客户端锁。
  lock.unlock();

  ldout(cct, 1) << "init done" << dendl;
  err = 0;

 out:
  // 只有失败才撤销连接状态并回收已分配组件。
  if (err) {
    state = DISCONNECTED;

    // 先销毁引用消息器的 Objecter，清空指针避免析构时重复释放。
    if (objecter) {
      delete objecter;
      objecter = NULL;
    }
    // 即使 Objecter 分配失败也要释放先前创建的传输端点。
    if (messenger) {
      delete messenger;
      messenger = NULL;
    }
  }

  return err;
}

// 按依赖次序停止请求和传输，组件内存留给析构或连接失败出口释放。
void librados::RadosClient::shutdown()
{
  // 持锁检查状态，避免与消息分发同时切换到断开状态。
  std::unique_lock l{lock};
  // 已断开时直接返回，局部锁随作用域释放。
  if (state == DISCONNECTED) {
    return;
  }

  bool need_objecter = false;
  // 连接中途失败可能仅完成部分初始化，只有已初始化的 Objecter 需要停机。
  if (objecter && objecter->initialized) {
    need_objecter = true;
  }

  // 正常连接才在断开前等待先前排入的监听回调。
  if (state == CONNECTED) {
    if (need_objecter) {
      // make sure watch callbacks are flushed
      // 此时仍持有客户端锁，等待的是 Objecter 的回调队列。
      watch_flush();
    }
  }
  // 先撤销连接标志和实例编号，让后续分发丢弃迟到消息。
  state = DISCONNECTED;
  instance_id = 0;
  // 释放客户端锁后再停组件，避免等待需要同一把锁的分发线程。
  l.unlock();
  // 停止对象请求后再拆除它依赖的监视器通道。
  if (need_objecter) {
    objecter->shutdown();
  }
  // 先结束管理器会话，再停止提供认证和订阅的监视器客户端。
  mgrclient.shutdown();

  monclient.shutdown();
  // 部分初始化时消息器可能尚未创建。
  if (messenger) {
    messenger->shutdown();
    // 等传输线程退出后才停止异步执行池。
    messenger->wait();
  }
  poolctx.stop();
  ldout(cct, 1) << "shutdown" << dendl;
}

// 在 Objecter 的监听回调队列中排入标记并阻塞到标记被执行。
int librados::RadosClient::watch_flush()
{
  ldout(cct, 10) << __func__ << " enter" << dendl;
  // 这里只等待先前排队的监听回调，不检查 IoCtx 的在途写列表。
  objecter->linger_callback_flush(ca::use_blocked);

  ldout(cct, 10) << __func__ << " exit" << dendl;
  return 0;
}

// 将 Objecter 队列中的标记转换为 librados 异步完成通知。
struct CB_aio_watch_flush_Complete {
  // 借用客户端以定位用户回调所在的串行执行器。
  librados::RadosClient *client;
  // 保存这次刷新独有的完成状态，供等待者和回调共享。
  librados::AioCompletionImpl *c;

  // 构造时额外持有完成对象，调用方交还自身引用后仍可通知。
  CB_aio_watch_flush_Complete(librados::RadosClient *_client, librados::AioCompletionImpl *_c)
    : client(_client), c(_c) {
    c->get();
  }

  // 禁止复制，避免为同一份引用安排多次归还。
  CB_aio_watch_flush_Complete(const CB_aio_watch_flush_Complete&) = delete;
  // 禁止复制赋值覆盖已经绑定的完成对象。
  CB_aio_watch_flush_Complete operator =(const CB_aio_watch_flush_Complete&) = delete;
  // 队列移动处理器只转交指针，不再增加引用。
  CB_aio_watch_flush_Complete(CB_aio_watch_flush_Complete&& rhs) {
    client = rhs.client;
    c = rhs.c;
  }
  // 移动赋值沿用同一对客户端和完成对象，由最终执行者归还引用。
  CB_aio_watch_flush_Complete& operator =(CB_aio_watch_flush_Complete&& rhs) {
    client = rhs.client;
    c = rhs.c;
    return *this;
  }

  // 标记执行时先发布完成状态，再安排可选的用户回调。
  void operator()() {
    // 与查询和等待完成状态的线程共用完成对象锁。
    c->lock.lock();
    // 监听队列已推进到标记，写入成功结果后才置完成标志。
    c->rval = 0;
    c->complete = true;
    // 普通等待者只检查完成标志，等待回调结束的线程还需等回调指针清空。
    c->cond.notify_all();

    // 任一回调已注册就需要额外安排一次串行执行。
    if (c->callback_complete ||
	c->callback_safe) {
      // 回调包装器另持引用，在客户端队列上依次调用已注册的回调。
      boost::asio::defer(client->finish_strand, librados::CB_AioComplete(c));
    }
    // 放掉刷新标记持有的引用并解锁，无回调时也要执行。
    c->put_unlock();
  }
};

// 异步刷新只提交队列标记，结果由传入的完成对象发布。
int librados::RadosClient::async_watch_flush(AioCompletionImpl *c)
{
  ldout(cct, 10) << __func__ << " enter" << dendl;
  // 将客户端和完成对象绑定到 Objecter 的监听队列尾部。
  objecter->linger_callback_flush(CB_aio_watch_flush_Complete(this, c));
  ldout(cct, 10) << __func__ << " exit" << dendl;
  return 0;
}

// 返回认证取得的实例编号，初始和停机后均为零。
uint64_t librados::RadosClient::get_instance_id()
{
  return instance_id;
}

// 查询当前地图要求的最低 OSD 发行版。
int librados::RadosClient::get_min_compatible_osd(int8_t* require_osd_release)
{
  // 首图尚不可用时传回等待错误，避免读取初始版本值。
  int r = wait_for_osdmap();
  if (r < 0) {
    return r;
  }

  // 在共享锁下将发行版枚举转换为接口约定的八位整数。
  objecter->with_osdmap(
    [require_osd_release](const OSDMap& o) {
      *require_osd_release = to_integer<int8_t>(o.require_osd_release);
    });
  return 0;
}

// 在同一版图上读取实际兼容下限和显式要求的客户端下限。
int librados::RadosClient::get_min_compatible_client(int8_t* min_compat_client,
                                                     int8_t* require_min_compat_client)
{
  // 等图失败时两个输出都不写入。
  int r = wait_for_osdmap();
  if (r < 0) {
    return r;
  }

  // 一次读图覆盖两个值，避免混合不同版本的兼容要求。
  objecter->with_osdmap(
    [min_compat_client, require_min_compat_client](const OSDMap& o) {
      // 先取地图特性推导的客户端版本。
      *min_compat_client = to_integer<int8_t>(o.get_min_compat_client());
      // 再取集群设置的最低客户端要求。
      *require_min_compat_client =
	to_integer<int8_t>(o.get_require_min_compat_client());
    });
  return 0;
}

// 注销配置观察者并释放仍由客户端持有的组件。
librados::RadosClient::~RadosClient()
{
  // 先解除观察关系，避免配置更新再访问正在析构的成员。
  cct->_conf.remove_observer(this);
  // 连接失败出口可能已经清空组件指针，按剩余所有权分别释放。
  if (messenger)
    delete messenger;
  if (objecter)
    delete objecter;
  // 清空分发器的借用指针，上下文引用由成员删除器归还。
  cct = NULL;
}

// 按名称创建池上下文，将连接阶段建立的 Objecter 交给后续读写。
int librados::RadosClient::create_ioctx(const char *name, IoCtxImpl **io)
{
  // 复用按名称未命中时追图一次的查找策略。
  int64_t poolid = lookup_pool(name);
  // 负值是查找错误，不分配上下文也不改写输出指针。
  if (poolid < 0) {
    return (int)poolid;
  }

  // 初始视图指向当前版本，异步写会从这个上下文取得共享的 Objecter。
  *io = new librados::IoCtxImpl(this, objecter, poolid, CEPH_NOSNAP);
  return 0;
}

// 按编号创建上下文时也要先确认池存在。
int librados::RadosClient::create_ioctx(int64_t pool_id, IoCtxImpl **io)
{
  std::string pool_name;
  // 开启未命中补查，返回的名称仅用于完成存在性验证。
  int r = pool_get_name(pool_id, &pool_name, true);
  // 反查失败时保留错误，不能为未知编号建立上下文。
  if (r < 0)
    return r;
  // 校验通过后沿用原编号和共享的 Objecter，初始不选快照。
  *io = new librados::IoCtxImpl(this, objecter, pool_id, CEPH_NOSNAP);
  return 0;
}

// 作为后置分发器决定是否消费前面组件留下的消息。
bool librados::RadosClient::ms_dispatch(Message *m)
{
  bool ret;

  // 与停机共用客户端锁，使状态判断和本次消息处置处于同一临界区。
  std::lock_guard l(lock);
  // 断开后仍可能收到队列中残留的消息。
  if (state == DISCONNECTED) {
    ldout(cct, 10) << "disconnected, discarding " << *m << dendl;
    // 主动归还消息引用并报告已消费，避免再向后分发。
    m->put();
    ret = true;
  } else {
    // 连接中也允许进入类型分派，只有断开状态统一丢弃。
    ret = _dispatch(m);
  }
  return ret;
}

// 底层连接建立不等于认证完成，这里不改变客户端状态。
void librados::RadosClient::ms_handle_connect(Connection *con)
{
}

// 不接管连接重置，让其他分发器有机会处理。
bool librados::RadosClient::ms_handle_reset(Connection *con)
{
  return false;
}

// 对端重置不会在此直接结束整个集群会话。
void librados::RadosClient::ms_handle_remote_reset(Connection *con)
{
}

// 未接管连接被拒事件，返回未处理。
bool librados::RadosClient::ms_handle_refused(Connection *con)
{
  return false;
}

// 区分需要唤醒等图者的消息与应留给其他分发器的消息。
bool librados::RadosClient::_dispatch(Message *m)
{
  // 调用方需持有客户端锁，使通知与等待前的版本复查互斥。
  ceph_assert(ceph_mutex_is_locked(lock));
  switch (m->get_type()) {
  // OSD
  // Objecter 已先处理地图，本层只负责通知等待者并释放消息。
  case CEPH_MSG_OSD_MAP:
    // 所有等首图的线程都可重查版本，无需逐个发送通知。
    cond.notify_all();
    m->put();
    break;

  // 对象客户端不使用元数据服务器地图，直接归还引用。
  case CEPH_MSG_MDS_MAP:
    m->put();
    break;

  // 日志消息由专用处理函数接手释放。
  case MSG_LOG:
    handle_log(static_cast<MLog *>(m));
    break;

  default:
    // 保留未知消息的引用，交给后续分发器判断。
    return false;
  }

  // 已消费的消息不能再由下一层释放。
  return true;
}


// 等到本地拥有非零版本的地图即可，查询最新版本另有入口。
int librados::RadosClient::wait_for_osdmap()
{
  // 慢路径会自行取客户端锁，调用方不能持有它进入。
  ceph_assert(ceph_mutex_is_not_locked_by_me(lock));

  // 尚未完成连接时没有可依赖的地图更新通道。
  if (state != CONNECTED) {
    return -ENOTCONN;
  }

  bool need_map = false;
  // 先只取 Objecter 共享锁检查版本，已有地图时省去客户端锁。
  objecter->with_osdmap([&](const OSDMap& o) {
      // 版本零表示初始空图，即使连接成功也还不能查询池。
      if (o.get_epoch() == 0) {
        need_map = true;
      }
    });

  // 仅初查无图时进入条件变量等待路径。
  if (need_map) {
    // 与地图通知方共用锁，封住版本复查和进入等待之间的空隙。
    std::unique_lock l(lock);

    // 本次等待沿用同一份超时值，后续配置变更不改写局部副本。
    ceph::timespan timeout = rados_mon_op_timeout;
    // 获取客户端锁前地图可能已经到达，先复查再决定是否睡眠。
    if (objecter->with_osdmap(std::mem_fn(&OSDMap::get_epoch)) == 0) {
      ldout(cct, 10) << __func__ << " waiting" << dendl;
      // 每次唤醒后重新读图，单凭通知无法排除虚假唤醒。
      while (objecter->with_osdmap(std::mem_fn(&OSDMap::get_epoch)) == 0) {
        // 零表示不设等待时限。
        if (timeout == timeout.zero()) {
          // 等待时释放客户端锁供消息分发进入，返回时已重新持锁。
          cond.wait(l);
        } else {
          // 每轮按完整时长重新计时，超时就退出并由局部锁自动解锁。
          if (cond.wait_for(l, timeout) == std::cv_status::timeout) {
            lderr(cct) << "timed out waiting for first osdmap from monitors"
                       << dendl;
            return -ETIMEDOUT;
          }
        }
      }
      ldout(cct, 10) << __func__ << " done waiting" << dendl;
    }
    return 0;
  } else {
    // 快路径只承诺已有首图，不保证包含刚创建的池。
    return 0;
  }
}


// 等待本地图追到监视器报告的版本，供查池补偿和封禁后同步使用。
int librados::RadosClient::wait_for_latest_osdmap()
{
  bs::error_code ec;
  // Objecter 向监视器查询版本并在需要时等图，阻塞令牌接收最终错误。
  objecter->wait_for_latest_osdmap(ca::use_blocked[ec]);
  // 将异步错误码还原为 librados 的整数返回值。
  return ceph::from_error_code(ec);
}

// 按当前地图追加可见池的编号和名称，不清空调用方列表。
int librados::RadosClient::pool_list(std::list<std::pair<int64_t, string> >& v)
{
  // 取不到首图时不向列表追加任何项。
  int r = wait_for_osdmap();
  if (r < 0)
    return r;

  // 在一次共享锁内遍历池并取名，保持编号和名称来自同一版本。
  objecter->with_osdmap([&](const OSDMap& o) {
      for (auto p : o.get_pools()) {
        // Skip migration source pools — only show the leaf (latest target)
        // pool in a migration cascade, consistent with "osd pool ls".
        // 迁移链中的每个源池都跳过，只展示不再作为源的目标。
        if (p.second.is_migration_src())
          continue;
 v.push_back(std::make_pair(p.first, o.get_pool_name(p.first)));
      }
    });
  return 0;
}

// 同步取得指定池的统计信息，并按调用方提供的容器合并结果。
int librados::RadosClient::get_pool_stats(std::list<string>& pools,
					  map<string,::pool_stat_t> *result,
					  bool *pper_pool)
{
  bs::error_code ec;

  // 将输入名称列表转换为 Objecter 接收的连续容器。
  std::vector<std::string> v(pools.begin(), pools.end());

  // 等待统计回复，同时取回是否按池统计的标志。
  auto [res, per_pool] = objecter->get_pool_stats(v, ca::use_blocked[ec]);
  // 出错即返回，不合并部分结果。
  if (ec)
    return ceph::from_error_code(ec);

  // 仅当返回标志为真时写入输出，调用方需预先初始化假值。
  if (per_pool)
    *pper_pool = per_pool;
  // 允许省略结果容器，提供时按键插入并保留已有同名项。
  if (result)
    result->insert(res.begin(), res.end());

  return 0;
}

// 查询指定池是否由客户端自行管理快照，负值表示查询失败。
int librados::RadosClient::pool_is_in_selfmanaged_snaps_mode(
  const std::string& pool)
{
  // 先确保有可查的地图，避免把等待错误折算为模式关闭。
  int r = wait_for_osdmap();
  if (r < 0) {
    return r;
  }

  // 在同一份地图中完成名称解析与快照模式判断。
  return objecter->with_osdmap([&pool](const OSDMap& osdmap) {
      int64_t poolid = osdmap.lookup_pg_pool_name(pool);
      // 名称缺失直接报错，此路径没有调用补查最新图的接口。
      if (poolid < 0) {
        return -ENOENT;
      }
      // 将自管模式转换为一或零，与负错误码分开。
      return static_cast<int>(
        osdmap.get_pg_pool(poolid)->is_unmanaged_snaps_mode());
    });
}

// 用本次请求独有的条件变量把异步容量查询转成同步返回。
int librados::RadosClient::get_fs_stats(ceph_statfs& stats)
{
  // 局部锁只协调本次完成标志和返回码，不阻塞其他客户端请求。
  ceph::mutex mylock = ceph::make_mutex("RadosClient::get_fs_stats::mylock");
  ceph::condition_variable cond;
  bool done;
  int ret = 0;
  {
    // 持锁安装完成上下文，由其构造函数把完成标志初始化为假。
    std::lock_guard l{mylock};
    // 省略池编号以查询集群整体统计，回调发布结果后再唤醒等待者。
    objecter->get_fs_stats(stats, std::optional<int64_t> (),
			   new C_SafeCond(mylock, cond, &done, &ret));
  }
  {
    // 重新持锁后检查完成标志，兼容回调在两段临界区之间先完成。
    std::unique_lock l{mylock};
    // 等待时释放局部锁，直到回调不再需要栈上的结果存储。
    cond.wait(l, [&done] { return done;});
  }
  return ret;
}

// 为共享客户端增加持有者，禁止从零引用恢复。
void librados::RadosClient::get() {
  // 与归还引用共用客户端锁，检查和递增不可分开。
  std::lock_guard l(lock);
  ceph_assert(refcnt > 0);
  refcnt++;
}

// 返回是否已归还最后一份引用，由上层决定停机和销毁。
bool librados::RadosClient::put() {
  // 串行化减计数与判零，避免多个持有者同时承担销毁职责。
  std::lock_guard l(lock);
  // 拒绝重复归还已经耗尽的引用。
  ceph_assert(refcnt > 0);
  refcnt--;
  return (refcnt == 0);
}
 
// 同步建池，等 Objecter 把最终状态写回后才返回。
int librados::RadosClient::pool_create(string& name,
				       int16_t crush_rule)
{
  // 空名称在本地拒绝，不会提交监视器请求。
  if (!name.length())
    return -EINVAL;

  // 等首图失败时尚未创建回调或发送操作。
  int r = wait_for_osdmap();
  if (r < 0) {
    return r;
  }

  // 这把局部锁只保护本次建池的完成标志和回复值。
  ceph::mutex mylock = ceph::make_mutex("RadosClient::pool_create::mylock");
  int reply;
  ceph::condition_variable cond;
  bool done;
  // 完成上下文先清除标志，回调时持同一把锁写结果再通知。
  Context *onfinish = new C_SafeCond(mylock, cond, &done, &reply);
  // 将规则编号原样交给 Objecter，默认值由监视器选择规则。
  objecter->create_pool(name, onfinish, crush_rule);

  // 提交后取锁检查标志，提前到达的完成通知也不会丢失。
  std::unique_lock l{mylock};
  // 等待期间放锁，返回时回复值已由回调填好。
  cond.wait(l, [&done] { return done; });
  return reply;
}

// 异步建池仍需同步等首图，提交后由池专用完成对象报告结果。
int librados::RadosClient::pool_create_async(string& name,
					     PoolAsyncCompletionImpl *c,
					     int16_t crush_rule)
{
  int r = wait_for_osdmap();
  // 等图错误直接返回，此时尚未绑定异步回调。
  if (r < 0)
    return r;

  // 包装器持有完成对象引用，最终先写结果并通知，再解锁调用用户回调。
  Context *onfinish = make_lambda_context(CB_PoolAsync_Safe(c));
  // 转交建池请求，回复要求更高地图版本时 Objecter 可延后完成。
  objecter->create_pool(name, onfinish, crush_rule);
  // 返回的是等图成功状态，建池结果另从完成对象取得。
  return r;
}

// 根据分层关系把缓存池编号还原为基础池编号。
int librados::RadosClient::pool_get_base_tier(int64_t pool_id, int64_t* base_tier)
{
  // 未取得有效地图时不能判定分层关系。
  int r = wait_for_osdmap();
  if (r < 0) {
    return r;
  }

  // 在读锁范围内使用池指针，仅将编号带出回调。
  objecter->with_osdmap([&](const OSDMap& o) {
      const pg_pool_t* pool = o.get_pg_pool(pool_id);
      // 先确认池仍存在，再访问分层字段。
      if (pool) {
	// 负值表示没有上级基础池，返回输入编号本身。
	if (pool->tier_of < 0) {
	  *base_tier = pool_id;
	} else {
	  // 缓存池直接返回配置中的基础池编号。
	  *base_tier = pool->tier_of;
	}
	r = 0;
      } else {
	// 池已不存在时保留输出原值并返回缺失错误。
	r = -ENOENT;
      }
    });
  return r;
}

// 同步删池等待完成上下文，包含本地解析池名失败的情况。
int librados::RadosClient::pool_delete(const char *name)
{
  // 缺少首图时不向 Objecter 提交删除请求。
  int r = wait_for_osdmap();
  if (r < 0) {
    return r;
  }

  // 删除结果和完成标志由本次请求的局部锁协调。
  ceph::mutex mylock = ceph::make_mutex("RadosClient::pool_delete::mylock");
  ceph::condition_variable cond;
  bool done;
  int ret;
  // 构造时置为未完成，回调持锁写入删除结果并唤醒等待者。
  Context *onfinish = new C_SafeCond(mylock, cond, &done, &ret);
  // Objecter 先查名称，未命中也会异步交回错误。
  objecter->delete_pool(name, onfinish);

  // 提交后再取锁，谓词同时覆盖回调已先执行的情况。
  std::unique_lock l{mylock};
  // 睡眠时释放锁，完成后才允许栈上的回调参数失效。
  cond.wait(l, [&done] { return done;});
  return ret;
}

// 异步删池把本地提交状态与删除结果分开报告。
int librados::RadosClient::pool_delete_async(const char *name, PoolAsyncCompletionImpl *c)
{
  int r = wait_for_osdmap();
  // 首图等待失败就同步返回，尚未移交完成对象。
  if (r < 0)
    return r;

  // 让回调持有池完成对象，直到结果写入及可选用户回调结束。
  Context *onfinish = make_lambda_context(CB_PoolAsync_Safe(c));
  // 按名删除，即使池名未命中也通过完成路径报告。
  objecter->delete_pool(name, onfinish);
  // 零仅表明已转交，不能据此断定池已消失。
  return r;
}

void librados::RadosClient::blocklist_self(bool set) {
  std::lock_guard l(lock);
  objecter->blocklist_self(set);
}

// 从消息器复制本客户端的地址列表文本，返回值不依赖临时流。
std::string librados::RadosClient::get_addrs() const {
  CachedStackStringStream cos;
  *cos << messenger->get_myaddrs();
  return std::string(cos->strv());
}

// 请求监视器封禁地址，命令成功后再等待本地地图同步。
int librados::RadosClient::blocklist_add(const string& client_address,
					 uint32_t expire_seconds)
{
  entity_addr_t addr;
  // 地址无法解析时直接返回参数错误，不尝试旧命令。
  if (!addr.parse(client_address)) {
    lderr(cct) << "unable to parse address " << client_address << dendl;
    return -EINVAL;
  }

  // 用原始地址文本构造监视器接受的封禁命令。
  std::stringstream cmd;
  cmd << "{"
      << "\"prefix\": \"osd blocklist\", "
      << "\"blocklistop\": \"add\", "
      << "\"addr\": \"" << client_address << "\"";
  // 非零时显式指定有效秒数，零则省略并沿用服务端默认值。
  if (expire_seconds != 0) {
    cmd << ", \"expire\": " << expire_seconds << ".0";
  }
  cmd << "}";

  std::vector<std::string> cmds;
  cmds.push_back(cmd.str());
  // 本次只关心命令状态，不接收文本或二进制输出。
  int r = mon_command(std::move(cmds), {}, NULL, NULL);
  // 仅参数错误触发旧名称兼容重试，其他错误不重复发送。
  if (r == -EINVAL) {
    // try legacy blacklist command
    std::stringstream cmd;
    cmd << "{"
	<< "\"prefix\": \"osd blacklist\", "
	<< "\"blacklistop\": \"add\", "
	<< "\"addr\": \"" << client_address << "\"";
    // 兼容命令保持相同过期策略。
    if (expire_seconds != 0) {
      cmd << ", \"expire\": " << expire_seconds << ".0";
    }
    cmd << "}";
    // 重建已移交的命令列表，只发送旧拼写的请求。
    cmds.clear();
    cmds.push_back(cmd.str());
    // 使用兼容请求的返回值决定是否继续追图。
    r = mon_command(std::move(cmds), {}, NULL, NULL);
  }
  // 命令失败直接上报，无需等待后续地图。
  if (r < 0) {
    return r;
  }

  // ensure we have the latest osd map epoch before proceeding
  // 此处失败只说明追图未成功，先前已接受的封禁不会在这里撤销。
  r = wait_for_latest_osdmap();
  return r;
}

// 用栈上完成条件将无指定目标的监视器命令转为同步调用。
int librados::RadosClient::mon_command(vector<string>&& cmd,
				       bufferlist &&inbl,
				       bufferlist *outbl, string *outs)
{
  C_SaferCond ctx;
  // 把命令和输入移交异步入口，输出地址保留到等待结束。
  mon_command_async(std::move(cmd), std::move(inbl), outbl, outs, &ctx);
  // 等回调填完可选输出并发布状态，栈上的条件对象才可销毁。
  return ctx.wait();
}

// 异步提交监视器命令，调用方提供的输出存储要保持到完成通知。
void librados::RadosClient::mon_command_async(vector<string>&& cmd,
                                              bufferlist &&inbl,
                                              bufferlist *outbl, string *outs,
                                              Context *on_finish)
{
  // 客户端锁覆盖发起过程，不随捕获对象延续到回复阶段。
  std::lock_guard l{lock};
  // 移交命令和输入，由回复闭包接管完成上下文。
  monclient.start_mon_command(std::move(cmd), std::move(inbl),
			      [outs, outbl,
			       on_finish = std::unique_ptr<Context>(on_finish)]
			      (bs::error_code e,
			       std::string&& s,
			       ceph::bufferlist&& b) mutable {
				// 即使返回错误也可带说明文字，按需先交付文本。
				if (outs)
				  *outs = std::move(s);
				// 二进制输出独立可选，移动后由调用方持有。
				if (outbl)
				  *outbl = std::move(b);
				// 最后交回上下文并调用其完成方法，让等待者看到已填好的输出。
				if (on_finish)
				  on_finish.release()->complete(
				    ceph::from_error_code(e));
			      });
}

// 向管理器提交普通命令，区分启动失败和等待结束。
int librados::RadosClient::mgr_command(vector<string>&& cmd,
				       bufferlist &&inbl,
				       bufferlist *outbl, string *outs)
{
  // 在客户端锁内发起命令，等待回复时暂时让出该锁。
  std::lock_guard l(lock);

  C_SaferCond cond;
  // 管理器通过局部条件对象报告异步结果。
  int r = mgrclient.start_command(std::move(cmd), std::move(inbl), outbl, outs, &cond);
  // 启动失败没有可等的正常回复，直接返回。
  if (r < 0)
    return r;

  // 等待前释放客户端锁，允许分发和停机路径进入。
  lock.unlock();
  // 只有正超时值才限制等待时长。
  if (rados_mon_op_timeout.count() > 0) {
    // 条件等待超时返回正的 ETIMEDOUT，此处没有显式取消命令。
    r = cond.wait_for(rados_mon_op_timeout);
  } else {
    // 未设正时限时等到管理器完成回调。
    r = cond.wait();
  }
  // 恢复持锁状态，使作用域退出时由锁守卫正常解锁。
  lock.lock();

  return r;
}

// 将定向命令交给指定名称的管理器并等待结果。
int librados::RadosClient::mgr_command(
  string&& name,
  vector<string>&& cmd,
  bufferlist &&inbl,
  bufferlist *outbl, string *outs)
{
  // 持客户端锁完成定向提交，不跨越阻塞等待。
  std::lock_guard l(lock);

  C_SaferCond cond;
  // 将目标名称与命令一起移交，回复通过局部条件对象发布。
  int r = mgrclient.start_tell_command(std::move(name), std::move(cmd), std::move(inbl), outbl, outs, &cond);
  // 启动失败时尚未手动解锁，由锁守卫完成清理。
  if (r < 0)
    return r;

  // 等待前让出客户端锁，避免阻挡消息处理。
  lock.unlock();
  // 定向命令沿用相同超时配置，非正值不设等待上限。
  if (rados_mon_op_timeout.count() > 0) {
    // 超时结束的是本次等待，此处未向管理器发送撤销请求。
    r = cond.wait_for(rados_mon_op_timeout);
  } else {
    // 无时限时由完成回调唤醒。
    r = cond.wait();
  }
  // 返回前重新取锁，配对外层锁守卫的析构解锁。
  lock.lock();

  return r;
}


// 按监视器序号定向执行命令，用阻塞令牌收取回复。
int librados::RadosClient::mon_command(int rank, vector<string>&& cmd,
				       bufferlist &&inbl,
				       bufferlist *outbl, string *outs)
{
  bs::error_code ec;
  // 序号参与目标选择，状态单独写入错误码。
  auto&& [s, bl] = monclient.start_mon_command(rank, std::move(cmd), std::move(inbl),
					       ca::use_blocked[ec]);
  // 调用者可以只取文本说明或只取二进制数据。
  if (outs)
    *outs = std::move(s);
  if (outbl)
    *outbl = std::move(bl);

  // 即使携带输出也需单独检查转换后的命令状态。
  return ceph::from_error_code(ec);
}

// 按名称选择监视器，与按序号寻址的重载共享输出约定。
int librados::RadosClient::mon_command(std::string&& name, vector<string>&& cmd,
				       bufferlist &&inbl,
				       bufferlist *outbl, string *outs)
{
  bs::error_code ec;
  // 移交名称和请求内容，等待目标监视器返回两种输出。
  auto&& [s, bl] = monclient.start_mon_command(std::move(name), std::move(cmd), std::move(inbl),
					       ca::use_blocked[ec]);
  // 按两个可空指针分别转交文本与数据。
  if (outs)
    *outs = std::move(s);
  if (outbl)
    *outbl = std::move(bl);

  // 将阻塞令牌收集的错误转换成接口返回码。
  return ceph::from_error_code(ec);
}

// 将命令发往指定编号的 OSD，同步等待命令回复。
int librados::RadosClient::osd_command(int osd, vector<string>&& cmd,
				       bufferlist&& inbl,
				       bufferlist *poutbl, string *prs)
{
  ceph_tid_t tid;

  // 负编号不是有效目标，直接拒绝提交。
  if (osd < 0)
    return -EINVAL;


  // XXX do anything with tid?
  bs::error_code ec;
  // 由 Objecter 分配事务编号并路由，编号仅在本次调用内保存。
  auto [s, bl] = objecter->osd_command(osd, std::move(cmd), cb::list(inbl),
				       &tid, ca::use_blocked[ec]);
  // 按需取回二进制数据和状态说明，二者均可省略。
  if (poutbl)
    *poutbl = std::move(bl);
  if (prs)
    *prs = std::move(s);
  // 输出是否为空不能代表执行结果，另行返回错误码。
  return ceph::from_error_code(ec);
}

// 按放置组提交命令，由 Objecter 解析请求目标。
int librados::RadosClient::pg_command(pg_t pgid, vector<string>&& cmd,
				      bufferlist&& inbl,
				      bufferlist *poutbl, string *prs)
{
  ceph_tid_t tid;
  bs::error_code ec;
  // 移交输入并等待对应事务完成，调用方无需自行选定 OSD。
  auto [s, bl] = objecter->pg_command(pgid, std::move(cmd), std::move(inbl), &tid,
				      ca::use_blocked[ec]);
  // 将可选的回复数据和说明分别移入调用方存储。
  if (poutbl)
    *poutbl = std::move(bl);
  if (prs)
    *prs = std::move(s);
  // 单独返回转换后的操作状态。
  return ceph::from_error_code(ec);
}

int librados::RadosClient::monitor_log(const string& level,
				       rados_log_callback_t cb,
				       rados_log_callback2_t cb2,
				       void *arg)
{
  std::lock_guard l(lock);

  if (state != CONNECTED) {
    return -ENOTCONN;
  }

  if (cb == NULL && cb2 == NULL) {
    // stop watch
    ldout(cct, 10) << __func__ << " removing cb " << (void*)log_cb
		   << " " << (void*)log_cb2 << dendl;
    monclient.sub_unwant(log_watch);
    log_watch.clear();
    log_cb = NULL;
    log_cb2 = NULL;
    log_cb_arg = NULL;
    return 0;
  }

  string watch_level;
  if (level == "debug") {
    watch_level = "log-debug";
  } else if (level == "info") {
    watch_level = "log-info";
  } else if (level == "warn" || level == "warning") {
    watch_level = "log-warn";
  } else if (level == "err" || level == "error") {
    watch_level = "log-error";
  } else if (level == "sec") {
    watch_level = "log-sec";
  } else {
    ldout(cct, 10) << __func__ << " invalid level " << level << dendl;
    return -EINVAL;
  }

  if (log_cb || log_cb2)
    monclient.sub_unwant(log_watch);

  // (re)start watch
  ldout(cct, 10) << __func__ << " add cb " << (void*)cb << " " << (void*)cb2
		 << " level " << level << dendl;
  monclient.sub_want(watch_level, 0, 0);

  monclient.renew_subs();
  log_cb = cb;
  log_cb2 = cb2;
  log_cb_arg = arg;
  log_watch = watch_level;
  return 0;
}

void librados::RadosClient::handle_log(MLog *m)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct, 10) << __func__ << " version " << m->version << dendl;

  if (log_last_version < m->version) {
    log_last_version = m->version;

    if (log_cb || log_cb2) {
      for (std::deque<LogEntry>::iterator it = m->entries.begin(); it != m->entries.end(); ++it) {
        LogEntry e = *it;
        ostringstream ss;
        ss << e.stamp << " " << e.name << " " << e.prio << " " << e.msg;
        string line = ss.str();
        string who = stringify(e.rank) + " " + stringify(e.addrs);
	string name = stringify(e.name);
        string level = stringify(e.prio);
        struct timespec stamp;
        e.stamp.to_timespec(&stamp);

        ldout(cct, 20) << __func__ << " delivering " << ss.str() << dendl;
	if (log_cb)
	  log_cb(log_cb_arg, line.c_str(), who.c_str(),
		 stamp.tv_sec, stamp.tv_nsec,
		 e.seq, level.c_str(), e.msg.c_str());
	if (log_cb2)
	  log_cb2(log_cb_arg, line.c_str(),
		  e.channel.c_str(),
		  who.c_str(), name.c_str(),
		  stamp.tv_sec, stamp.tv_nsec,
		  e.seq, level.c_str(), e.msg.c_str());
      }
    }

    monclient.sub_got(log_watch, log_last_version);
  }

  m->put();
}

// 为客户端登记一个服务实例，允许在连接前暂存身份。
int librados::RadosClient::service_daemon_register(
  const std::string& service,  ///< service name (e.g., 'rgw')
  const std::string& name,     ///< daemon name (e.g., 'gwfoo')
  const std::map<std::string,std::string>& metadata)
{
  // 已占用注册位置时拒绝覆盖此前登记的服务。
  if (service_daemon) {
    return -EEXIST;
  }
  // 保留集群内建实体类型，禁止作为外部服务名注册。
  if (service == "osd" ||
      service == "mds" ||
      service == "client" ||
      service == "mon" ||
      service == "mgr") {
    // normal ceph entity types are not allowed!
    return -EINVAL;
  }
  // 服务类型和实例名都必须非空。
  if (service.empty() || name.empty()) {
    return -EINVAL;
  }

  // 先收集系统元数据，再合并调用方提供的附加字段。
  collect_sys_info(&daemon_metadata, cct);

  ldout(cct,10) << __func__ << " " << service << "." << name << dendl;
  // 在判断连接状态之前就记录注册意图和身份。
  service_daemon = true;
  service_name = service;
  daemon_name = name;
  // 按键插入，不覆盖已经收集的同名字段。
  daemon_metadata.insert(metadata.begin(), metadata.end());

  // 尚未连接时保留登记信息，由连接流程补交。
  if (state == DISCONNECTED) {
    return 0;
  }
  // 连接中返回忙，但前面保存的注册标志不会回滚。
  if (state == CONNECTING) {
    return -EBUSY;
  }
  // 已连接时立即交给管理器客户端，本层不等待远端确认。
  mgrclient.service_daemon_register(service_name, daemon_name,
				    daemon_metadata);
  return 0;
}

// 将服务实例的动态状态交给已连接的管理器客户端。
int librados::RadosClient::service_daemon_update_status(
  std::map<std::string,std::string>&& status)
{
  // 与静态注册不同，未连接时不会在这里暂存状态更新。
  if (state != CONNECTED) {
    return -ENOTCONN;
  }
  // 移交状态表并原样返回管理器客户端的处理结果。
  return mgrclient.service_daemon_update_status(std::move(status));
}

// 从监视器地图读取集群要求的特性集合，用于连接阶段兼容判断。
mon_feature_t librados::RadosClient::get_required_monitor_features() const
{
  // 在受保护的地图访问期间复制特性，避免向外暴露地图引用。
  return monclient.with_monmap([](const MonMap &monmap) {
      return monmap.get_required_features(); } );
}

int librados::RadosClient::get_inconsistent_pgs(int64_t pool_id,
						std::vector<std::string>* pgs)
{
  vector<string> cmd = {
    "{\"prefix\": \"pg ls\","
    "\"pool\": " + std::to_string(pool_id) + ","
    "\"states\": [\"inconsistent\"],"
    "\"format\": \"json\"}"
  };
  bufferlist outbl;
  string outstring;
  if (auto ret = mgr_command(std::move(cmd), {}, &outbl, &outstring); ret) {
    return ret;
  }
  if (!outbl.length()) {
    // no pg returned
    return 0;
  }
  JSONParser parser;
  if (!parser.parse(outbl)) {
    return -EINVAL;
  }
  vector<string> v;
  if (!parser.is_array()) {
    JSONObj *pgstat_obj = parser.find_obj("pg_stats");
    if (!pgstat_obj)
      return 0;
    auto s = pgstat_obj->get_data();
    JSONParser pg_stats;
    if (!pg_stats.parse(s)) {
      return -EINVAL;
    }
    v = pg_stats.get_array_elements();
  } else {
    v = parser.get_array_elements();
  }
  for (auto i : v) {
    JSONParser pg_json;
    if (!pg_json.parse(i)) {
      return -EINVAL;
    }
    string pgid;
    JSONDecoder::decode_json("pgid", pgid, &pg_json);
    pgs->emplace_back(std::move(pgid));
  }
  return 0;
}

// 只订阅影响执行线程数和等待时限的配置键。
std::vector<std::string> librados::RadosClient::get_tracked_keys()
    const noexcept
{
  return {
    "librados_thread_count"s,
    "rados_mon_op_timeout"s
  };
}

// 根据变更集合分别更新执行池和后续操作采用的超时。
void librados::RadosClient::handle_conf_change(const ConfigProxy& conf,
					       const std::set<std::string> &changed)
{
  // 线程数改变才重启执行池，单改时限无需停止线程。
  if (changed.count("librados_thread_count")) {
    // 先停止原工作线程，再按新的配置数量启动。
    poolctx.stop();
    poolctx.start(conf.get_val<std::uint64_t>("librados_thread_count"));
  }
  // 两项配置可以同时改变，因此独立检查超时键。
  if (changed.count("rados_mon_op_timeout")) {
    // 按秒读取配置并转换为内部时长，已复制到等待栈的值保持不变。
    rados_mon_op_timeout = conf.get_val<std::chrono::seconds>("rados_mon_op_timeout");
  }
}
