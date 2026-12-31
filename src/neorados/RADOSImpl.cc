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

#include "RADOSImpl.h"

#include <boost/system/system_error.hpp>

#include "msg/Messenger.h"

namespace neorados {
namespace detail {

// 自建会话依次准备监视器地址、消息分发、认证和对象请求通道。
RADOS::RADOS(boost::asio::io_context& ioctx,
             boost::intrusive_ptr<CephContext> cct,
             const std::optional<std::string>& objecter_admin_socket_name)
  : Dispatcher(cct.get()),
    ioctx(ioctx),
    cct(cct),
    monclient(cct.get(), ioctx),
    mgrclient(cct.get(), nullptr, &monclient.monmap) {
  // 先从本地配置构造初始监视器映射，后续认证需要可连接的地址。
  auto err = monclient.build_initial_monmap();
  // 初始化失败在启动通信前抛出标准库异常。
  if (err < 0)
    throw std::system_error(ceph::to_error_code(err));

  // 为这个会话创建客户端消息通道。
  messenger.reset(Messenger::create_client_messenger(cct.get(), "radosclient"));
  // 工厂未返回实例时以分配失败退出构造。
  if (!messenger)
    throw std::bad_alloc();

  // Require OSDREPLYMUX feature. This means we will fail to talk to
  // old servers. This is necessary because otherwise we won't know
  // how to decompose the reply data into its constituent pieces.
  // 要求对端支持拆分复合操作应答，以便逐项匹配输出和回调。
  messenger->set_default_policy(
    Messenger::Policy::lossy_client(CEPH_FEATURE_OSDREPLYMUX));

  // 让对象请求和监视器共用通信通道与事件循环。
  objecter = std::make_unique<Objecter>(cct.get(), messenger.get(), &monclient,
					ioctx,
					objecter_admin_socket_name.value_or(""));

  // 启用在途预算控制，提交时可能等待额度。
  objecter->set_balanced_budget();
  // 将认证和订阅流量接到刚创建的通道。
  monclient.set_messenger(messenger.get());
  // 管理器连接也使用同一消息层。
  mgrclient.set_messenger(messenger.get());
  // 在接收应答前准备 Objecter 的内部状态。
  objecter->init();
  // 让管理器先识别自己负责的消息。
  messenger->add_dispatcher_head(&mgrclient);
  // 注册对象应答和映射的处理者，再启动消息收发。
  messenger->add_dispatcher_tail(objecter.get());
  // 消息通道运行后才能进行监视器认证。
  messenger->start();
  // 一次请求访问监视器、存储节点和管理器所需的服务密钥。
  monclient.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD | CEPH_ENTITY_TYPE_MGR);
  // 初始化监视器会话，失败时不再发起认证。
  err = monclient.init();
  // 用 Boost 系统异常把初始化错误交给上层构造入口。
  if (err) {
    throw boost::system::system_error(ceph::to_error_code(err));
  }
  // 将挂载超时换算为浮点秒，等待认证返回。
  err = monclient.authenticate(std::chrono::duration<double>(cct->_conf.get_val<std::chrono::seconds>("client_mount_timeout")).count());
  // 认证失败时不能使用未确认的客户端身份启动对象请求。
  if (err) {
    throw boost::system::system_error(ceph::to_error_code(err));
  }
  // 后续消息以监视器分配的全局编号标识客户端。
  messenger->set_myname(entity_name_t::CLIENT(monclient.get_global_id()));
  // Detect older cluster, put mgrclient into compatible mode
  // 集群未要求 Luminous 特性时允许管理器缺席。
  mgrclient.set_mgr_optional(
      !get_required_monitor_features().contains_all(
        ceph::features::mon::FEATURE_LUMINOUS));

  // MgrClient needs this (it doesn't have MonClient reference itself)
  // 由 MonClient 代订阅管理器映射，从版本零开始请求。
  monclient.sub_want("mgrmap", 0, 0);
  // 将刚登记的订阅发送给监视器。
  monclient.renew_subs();

  // 启动管理器客户端接收映射更新。
  mgrclient.init();
  // 显式指定请求使用的客户端代次初值。
  objecter->set_client_incarnation(0);
  // 启动对象请求组件，外层仍需等待可用的 OSDMap。
  objecter->start();

  // 将本层放在 Objecter 之后，只接收前面未消费的消息。
  messenger->add_dispatcher_tail(this);

  // 在构造锁内保存认证编号，公开句柄随后才交给调用方。
  std::unique_lock l(lock);
  instance_id = monclient.get_global_id();
}

// 服务关闭和普通析构共用同一清理入口。
RADOS::~RADOS() {
  shutdown();
}

// 只消费传到分发链末尾的映射消息。
bool RADOS::ms_dispatch(Message *m)
{
  switch (m->get_type()) {
  // OSD
  case CEPH_MSG_OSD_MAP:
    // 释放消息引用后返回真，阻止继续分发。
    m->put();
    return true;
  }
  // 未认领的消息仍归分发链管理。
  return false;
}

// 连接建立无需本层维护额外状态。
void RADOS::ms_handle_connect(Connection *con) {}
// 不认领连接重置事件，允许后续处理者响应。
bool RADOS::ms_handle_reset(Connection *con) {
  return false;
}
// 对端重置时这里不直接结束任何对象操作。
void RADOS::ms_handle_remote_reset(Connection *con) {}
// 拒绝连接时也不在本层截获事件。
bool RADOS::ms_handle_refused(Connection *con) {
  return false;
}

// 按依赖顺序停机，服务关闭后析构可能再次进入。
void RADOS::shutdown() {
  // 仅在请求组件仍处于初始化状态时执行其关闭流程。
  if (objecter && objecter->initialized) {
    // 先停止对象请求，保留其清理时所需的通信组件。
    objecter->shutdown();
  }

  // These shutdowns are idempotent
  // 先关闭管理器连接，再停负责订阅和认证的监视器客户端。
  mgrclient.shutdown();
  monclient.shutdown();

  // 有消息通道时先请求停止，再等待其退出。
  if (messenger) {
    messenger->shutdown();
    // 此处等待的是消息层停机，不能据此判定每笔写入成功。
    messenger->wait();
  }
}
} // namespace detail
} // namespace neorados
