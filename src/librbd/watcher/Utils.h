// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_WATCHER_UTILS_H
#define CEPH_LIBRBD_WATCHER_UTILS_H

#include "include/buffer_fwd.h"
#include "include/encoding.h"
#include "include/Context.h"
#include "librbd/Watcher.h"

namespace ceph { class Formatter; }

namespace librbd {
namespace watcher {
namespace util {

// 为镜像复制和回收站等监听者按负载的实际类型分派通知。
template <typename Watcher>
struct HandlePayloadVisitor : public boost::static_visitor<void> {
  // 借用接收通知的监听者，由它选择对应的处理重载并发送确认。
  Watcher *watcher;
  // 标识本次广播，确认时须原样返回。
  uint64_t notify_id;
  // 保留收件时的监听句柄，避免重注册后误用新句柄确认旧通知。
  uint64_t handle;

  // 将一次通知的应答信息绑定到访问器，供选中的负载类型使用。
  HandlePayloadVisitor(Watcher *watcher_, uint64_t notify_id_,
      uint64_t handle_)
    : watcher(watcher_), notify_id(notify_id_), handle(handle_)
  {
  }

  // 调用匹配的处理函数，并根据返回值决定由谁完成确认。
  template <typename P>
  inline void operator()(const P &payload) const {
    // 为本次通知创建确认上下文，完成时用原通知号和句柄发送应答。
    typename Watcher::C_NotifyAck *ctx =
      new typename Watcher::C_NotifyAck(watcher, notify_id, handle);
    // 返回真表示可立即确认，返回假时处理方负责安排确认。
    if (watcher->handle_payload(payload, ctx)) {
      // 以零完成确认上下文，实际应答内容由上下文的输出缓冲区携带。
      ctx->complete(0);
    }
  }
};

// 把变体中选中的负载编码成操作码和对应消息体。
class EncodePayloadVisitor : public boost::static_visitor<void> {
public:
  // 复用外层消息已写入版本头的缓冲区。
  explicit EncodePayloadVisitor(bufferlist &bl) : m_bl(bl) {}

  // 从当前负载类型取得协议操作码，避免依赖变体下标。
  template <typename P>
  inline void operator()(const P &payload) const {
    using ceph::encode;
    // 固定写入三十二位操作码，解码方先据此选择负载类型。
    encode(static_cast<uint32_t>(P::NOTIFY_OP), m_bl);
    // 紧接操作码追加该类型自己的字段。
    payload.encode(m_bl);
  }

private:
  // 引用外层输出，消息体与消息头连续写入。
  bufferlist &m_bl;
};

// 外层已读操作码并选好变体，这里只解码对应的消息体。
class DecodePayloadVisitor : public boost::static_visitor<void> {
public:
  // 保留外层结构版本和越过操作码后的读取位置。
  DecodePayloadVisitor(__u8 version, bufferlist::const_iterator &iter)
    : m_version(version), m_iter(iter) {}

  // 直接填充已选中的变体成员，供接收方随后分派。
  template <typename P>
  inline void operator()(P &payload) const {
    // 由具体负载按消息版本解释字段，并同步推进外层游标。
    payload.decode(m_version, m_iter);
  }

private:
  // 来自消息头的八位结构版本，供负载兼容旧格式。
  __u8 m_version;
  // 与外层解码器共享游标，让它能从消息体末尾继续读取。
  bufferlist::const_iterator &m_iter;
};

} // namespace util
} // namespace watcher
} // namespace librbd

#endif // CEPH_LIBRBD_WATCHER_UTILS_H
