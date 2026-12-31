// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Messenger.h"
#include "SocketMessenger.h"

namespace crimson::net {

// 在调用分片创建套接字信使，监听和启动分发由调用者分步完成。
MessengerRef
Messenger::create(const entity_name_t& name,
                  const std::string& lname,
                  uint64_t nonce,
                  bool dispatch_only_on_this_shard,
                  bool listen_on_primary_only)
{
  // 以本地共享引用返回实例，实体名标识通信身份，逻辑名区分信使用途。
  return seastar::make_shared<SocketMessenger>(
      // 地址使用传入的进程标识，固定分发与限制监听范围分别交给监听实现。
      name, lname, nonce, dispatch_only_on_this_shard,
      listen_on_primary_only);
}

} // namespace crimson::net
