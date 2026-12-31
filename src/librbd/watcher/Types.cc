// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/watcher/Types.h"
#include "common/Formatter.h"

namespace librbd {
namespace watcher {

// 将监听标识按固定的两个整数写入通知协议。
void ClientId::encode(bufferlist &bl) const {
  using ceph::encode;
  // 先写客户端实例号，供接收端区分不同连接。
  encode(gid, bl);
  // 再写该实例的监听句柄，区分同一连接上的多次注册。
  encode(handle, bl);
}

// 从当前游标恢复一个监听标识，后续字段紧随其后。
void ClientId::decode(bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 按发送顺序先取实例号。
  decode(gid, iter);
  // 读完句柄后，游标已越过完整的客户端标识。
  decode(handle, iter);
}

void ClientId::dump(Formatter *f) const {
  f->dump_unsigned("gid", gid);
  f->dump_unsigned("handle", handle);
}

// 把一轮通知的两类结果顺序写入同一缓冲区。
void NotifyResponse::encode(bufferlist& bl) const {
  using ceph::encode;
  // 先保留每个已应答监听者与其原始负载的对应关系。
  encode(acks, bl);
  // 随后只写未及时应答者的标识，它们没有应答负载。
  encode(timeouts, bl);
}

// 按 RADOS 回包布局解析响应，缓冲区异常交给通知完成路径处理。
void NotifyResponse::decode(bufferlist::const_iterator& iter) {
  using ceph::decode;
  // 先取应答映射，保留空应答和带业务结果的应答。
  decode(acks, iter);
  // 再读超时名单，若此处解码失败，前面的映射可能已被改写。
  decode(timeouts, iter);
}
std::ostream &operator<<(std::ostream &out,
                         const ClientId &client_id) {
  out << "[" << client_id.gid << "," << client_id.handle << "]";
  return out;
}

} // namespace watcher
} // namespace librbd
