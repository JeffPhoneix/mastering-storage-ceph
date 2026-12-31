#include "Protocol.h"

#include "AsyncConnection.h"
#include "AsyncMessenger.h"

// 为具体协议绑定所属连接及其运行上下文，握手状态由派生类设置。
Protocol::Protocol(int type, AsyncConnection *connection)
  // 保留协议版本以供连接层查询。
  : proto_type(type),
    // 记录借用的连接，后续续体通过它发起异步读写。
    connection(connection),
    // 沿同一连接取得消息器及其配置上下文。
    messenger(connection->async_msgr),
    cct(connection->async_msgr->cct) {
  // 为本协议实例创建初始认证元数据，后续协商填入连接模式。
  auth_meta.reset(new AuthConnectionMeta());
}

// 成员按自身生命周期释放，基类不负责销毁借用的连接和消息器。
Protocol::~Protocol() {}
