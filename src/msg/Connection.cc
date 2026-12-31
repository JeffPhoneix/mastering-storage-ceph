// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "msg/Connection.h"
#include "msg/Messenger.h"

// 最后一个连接引用释放时，由成员各自清理会话引用和地址历史。
Connection::~Connection() = default;

// 收发路径都用对端角色判断是否静默丢弃消息。
bool Connection::is_blackhole() const {
  // 读取所属 Messenger 的当前配置，连接建立时不缓存开关。
  auto& conf = msgr->cct->_conf;

  // 按远端类型选择开关，同一本地进程可只屏蔽某类对端。
  switch (peer_type) {
  // 只检查远端是否为监视器，本地角色不参与匹配。
  case CEPH_ENTITY_TYPE_MON:
    return conf->ms_blackhole_mon;
  // 对端为 OSD 时匹配整个角色，不区分具体编号。
  case CEPH_ENTITY_TYPE_OSD:
    return conf->ms_blackhole_osd;
  // 元数据服务连接使用独立开关。
  case CEPH_ENTITY_TYPE_MDS:
    return conf->ms_blackhole_mds;
  // 只有对端声明为客户端才走这一项。
  case CEPH_ENTITY_TYPE_CLIENT:
    return conf->ms_blackhole_client;
  // 管理器及尚未识别的类型均不命中上述开关。
  default:
    return false;
  }
}
