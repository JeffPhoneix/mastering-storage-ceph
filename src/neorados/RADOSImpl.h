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
#ifndef CEPH_NEORADOS_RADOSIMPL_H
#define CEPH_NEORADOS_RADOSIMPL_H

#include <atomic>
#include <memory>
#include <optional>
#include <string>
#include <boost/intrusive_ptr.hpp>

#include "common/async/service.h"

#include "common/ceph_context.h"
#include "common/ceph_mutex.h"

#include "librados/RadosClient.h"

#include "mon/MonClient.h"

#include "mgr/MgrClient.h"

#include "osdc/Objecter.h"

namespace boost::asio { class io_context; }

namespace neorados {

class RADOS;

namespace detail {

class NeoClient;

// 自建客户端独占通信组件，并在分发链尾接收尚未消费的消息。
class RADOS : public Dispatcher {
  friend ::neorados::RADOS;
  friend NeoClient;

  // 事件循环由创建者驱动，通信组件共用这个执行环境。
  boost::asio::io_context& ioctx;
  // 持有配置上下文引用，供各客户端和消息层使用。
  boost::intrusive_ptr<CephContext> cct;

  // 构造末尾写入实例号时持锁，访问器在构造完成后直接读取。
  ceph::mutex lock = ceph::make_mutex("neorados::detail::RADOSImpl");
  // 认证前用负值占位，随后保存监视器分配的全局编号。
  int instance_id = -1;

  // 消息通道要等依赖它的客户端停止后才能关闭。
  std::unique_ptr<Messenger> messenger;

  // 负责认证、订阅集群映射和提交监视器命令。
  MonClient monclient;
  // 通过共享的监视器映射初始化管理器连接。
  MgrClient mgrclient;

  // 持有对象请求路由、在途操作和应答分发状态。
  std::unique_ptr<Objecter> objecter;
  // 原子标志初值为假，本实现的关闭路径未用它判断完成。
  std::atomic<bool> finished = false;

public:
  // 建立会话并启动请求组件，首张 OSDMap 由外层另行等待。
  RADOS(
      boost::asio::io_context& ioctx,
      boost::intrusive_ptr<CephContext> cct,
      const std::optional<std::string>& objecter_admin_socket_name);
  // 最后一个所有者释放实现时也会触发关闭。
  ~RADOS();
  // 返回真表示已消费消息并接管其引用。
  bool ms_dispatch(Message *m) override;
  // 建连事件无需在此层额外登记。
  void ms_handle_connect(Connection *con) override;
  // 本地重置留给其他分发器继续处理。
  bool ms_handle_reset(Connection *con) override;
  // 对端重置不在这一层触发请求重发。
  void ms_handle_remote_reset(Connection *con) override;
  // 拒绝连接时不截断其他分发器的处理。
  bool ms_handle_refused(Connection *con) override;
  // 在 MonClient 保护映射期间取出集群要求的特性集合。
  mon_feature_t get_required_monitor_features() const {
    return monclient.with_monmap(std::mem_fn(&MonMap::get_required_features));
  }
  // 先停请求和控制连接，再等待消息通道退出。
  void shutdown();
};

// 两类后端向公共句柄提供相同的提交入口，资源归属由派生类决定。
class Client : public std::enable_shared_from_this<Client> {
public:
  // 仅增加上下文引用，外部传入的事件循环和通信组件沿用原所有者。
  Client(boost::asio::io_context& ioctx,
         boost::intrusive_ptr<CephContext> cct,
         MonClient& monclient, Objecter* objecter)
    : ioctx(ioctx), cct(cct), monclient(monclient), objecter(objecter) {
  }
  // 经基类释放时仍执行具体后端的注销和清理。
  virtual ~Client() {}

  // 禁止复制后端对象，公共句柄通过共享指针复用同一会话。
  Client(const Client&) = delete;
  // 禁止赋值替换已绑定的通信组件。
  Client& operator=(const Client&) = delete;

  // 完成处理器从所选后端取得执行器。
  boost::asio::io_context& ioctx;

  // 让公共接口能在后端存活期间访问配置。
  boost::intrusive_ptr<CephContext> cct;
  // 借用当前会话的监视器客户端发送控制命令。
  MonClient& monclient;
  // 借用后端的请求组件，提交操作时不另建连接。
  Objecter* objecter;

  // 读取监视器要求的特性，供应用标记接口做兼容性判断。
  mon_feature_t get_required_monitor_features() const {
    return monclient.with_monmap(std::mem_fn(&MonMap::get_required_features));
  }

  // 由实际建立连接的后端提供实例编号。
  virtual int get_instance_id() const = 0;
};

// 自建后端挂入事件循环的服务链表，以便循环销毁时主动关闭。
class NeoClient : public Client,
		  public ceph::async::service_list_base_hook {
public:

  // 在接管实现之前先从中提取基类要借用的组件。
  NeoClient(std::unique_ptr<RADOS>&& rados)
    : Client(rados->ioctx, rados->cct, rados->monclient,
	     rados->objecter.get()),
      svc(boost::asio::use_service<ceph::async::service<NeoClient>>(
	  boost::asio::query(ioctx.get_executor(),
			     boost::asio::execution::context))),
      rados(std::move(rados)) {
    // 实现已经归本对象所有，此时才登记关闭通知。
    svc.add(*this);
  }

  // 析构时摘除链表节点，避免服务再次访问已释放的客户端。
  ~NeoClient() {
    svc.remove(*this);
  }

  // 返回构造结束时记录的认证结果。
  int get_instance_id() const override {
    return rados->instance_id;
  }

  // 事件循环关闭时，即使请求仍持有客户端也要开始清理。
  void service_shutdown() {
    // In case the last owner of a reference is an op we're about to
    // cancel. (This can happen if the `RADOS` object
    // 临时保留自身，防止取消在途操作释放最后一个外部引用。
    auto service_ref = shared_from_this();
    // 在临时引用离开作用域前停止底层通信。
    rados->shutdown();
  }

private:
  friend ceph::async::service<RADOS>;
  // 服务由事件循环拥有，负责遍历仍登记的客户端。
  async::service<NeoClient>& svc;
  // 独占底层实现，为基类借用的组件提供生命周期。
  std::unique_ptr<RADOS> rados;
};

// 适配已有 librados 会话，原客户端须覆盖借用期间。
class RadosClient : public Client {
public:
  // 沿用原线程池和 Objecter，避免重复认证或建立第二套请求状态。
  RadosClient(librados::RadosClient* rados_client)
    : Client(rados_client->poolctx, {rados_client->cct},
             rados_client->monclient, rados_client->objecter),
      rados_client(rados_client) {
  }

  // 从原客户端读取编号，使两个接口看到同一会话身份。
  int get_instance_id() const override {
    return rados_client->instance_id;
  }

public:
  // 裸指针只供转发访问，适配器不负责销毁原客户端。
  librados::RadosClient* rados_client;
};

} // namespace detail
} // namespace neorados

#endif
