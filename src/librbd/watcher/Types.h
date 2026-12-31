// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_WATCHER_TYPES_H
#define CEPH_LIBRBD_WATCHER_TYPES_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/encoding.h"

#include <iosfwd>
#include <map>
#include <vector>

namespace ceph { class Formatter; }

namespace librbd {

class Watcher;

namespace watcher {

// 用客户端实例和监听句柄共同标识一次监听注册。
struct ClientId {
  // 客户端连接的全局实例号，取自元数据 I/O 上下文。
  uint64_t gid;
  // 同一客户端可有多个监听，重新注册后句柄也可能变化。
  uint64_t handle;

  // 两个字段全零用来表示尚未指定客户端。
  ClientId() : gid(0), handle(0) {}
  // 保留实例号和对应的注册句柄，供通知和应答匹配。
  ClientId(uint64_t gid, uint64_t handle) : gid(gid), handle(handle) {}

  // 按实例号在前、句柄在后的顺序追加标识。
  void encode(bufferlist& bl) const;
  // 从当前位置读出一对字段并推进迭代器。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  // 只排除全零标识，单独一个字段为零仍可通过此检查。
  inline bool is_valid() const {
    return (*this != ClientId());
  }

  // 仅当实例和监听注册都相同才视为同一应答者。
  inline bool operator==(const ClientId &rhs) const {
    return (gid == rhs.gid && handle == rhs.handle);
  }
  // 任一字段变化都会区分两个客户端标识。
  inline bool operator!=(const ClientId &rhs) const {
    return !(*this == rhs);
  }
  // 为应答映射提供与相等判断一致的字典序。
  inline bool operator<(const ClientId &rhs) const {
    // 不同客户端先按全局实例号排列。
    if (gid != rhs.gid) {
      return gid < rhs.gid;
    } else {
      // 同一实例下再按句柄区分各次注册。
      return handle < rhs.handle;
    }
  }
};

// 一次广播可同时包含已应答的监听者和未及时应答的监听者。
struct NotifyResponse {
  // 按监听标识索引原始应答，空负载也表示对方已确认通知。
  std::map<ClientId, bufferlist> acks;
  // 记录超时未应答的监听标识，不能从应答负载是否为空推断超时。
  std::vector<ClientId> timeouts;

  // 依次写入应答映射和超时列表。
  void encode(bufferlist& bl) const;
  // 还原整组响应，各条应答的业务内容由接收方另行解析。
  void decode(bufferlist::const_iterator& it);
};

// 让托管锁及其获取和释放请求按镜像上下文类型选用监听接口。
template <typename ImageCtxT>
struct Traits {
  // 默认使用负责对象监听注册和通知的公共基类。
  typedef librbd::Watcher Watcher;
};

std::ostream &operator<<(std::ostream &out,
                         const ClientId &client);

// 让容器编解码可直接读写作为键或列表元素的客户端标识。
WRITE_CLASS_ENCODER(ClientId);
// 让通知完成路径可通过通用解码入口读取整组响应。
WRITE_CLASS_ENCODER(NotifyResponse);

} // namespace watcher
} // namespace librbd

#endif // CEPH_LIBRBD_WATCHER_TYPES_H
