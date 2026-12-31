// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

class EntityName;
class AuthCapsInfo;

namespace crimson::common {
// MonClient 验证对端凭据成功后，通过此接口通知使用连接的服务。
class AuthHandler {
public:
  // the peer just got authorized
  // 身份和权限只按引用借给同步回调，仍需应答挑战时不会进入这里。
  virtual void handle_authentication(const EntityName& name,
				     const AuthCapsInfo& caps) = 0;
  // 允许通过基类指针销毁具体服务的认证处理器。
  virtual ~AuthHandler() = default;
};
}
