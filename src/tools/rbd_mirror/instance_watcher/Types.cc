// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Types.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "common/Formatter.h"

namespace rbd {
namespace mirror {
namespace instance_watcher {

namespace {

// 从当前载荷类型同时确定操作码和字段布局，避免两者分开指定。
class EncodePayloadVisitor {
public:
  // 借用外层已写入版本头的缓冲区。
  explicit EncodePayloadVisitor(bufferlist &bl) : m_bl(bl) {}

  // 访问变体中的具体对象，按接收端读取顺序连续写入。
  template <typename Payload>
  inline void operator()(const Payload &payload) const {
    using ceph::encode;
    // 线路上写固定宽度的操作码，变体成员的排列顺序不参与编码。
    encode(static_cast<uint32_t>(Payload::NOTIFY_OP), m_bl);
    // 具体载荷从请求序号开始写入自己的字段。
    payload.encode(m_bl);
  }

private:
  // 与外层共用输出，便于结束时一次回填整个通知体的长度。
  bufferlist &m_bl;
};

// 外层先按操作码选好类型，访问器只负责把剩余字段读入该对象。
class DecodePayloadVisitor {
public:
  // 记住发送方写入的结构版本和刚越过操作码的读取位置。
  DecodePayloadVisitor(__u8 version, bufferlist::const_iterator &iter)
    : m_version(version), m_iter(iter) {}

  // 原地填充变体，避免业务分派看到默认构造的空字段。
  template <typename Payload>
  inline void operator()(Payload &payload) const {
    // 解码异常沿调用栈交给 InstanceWatcher，失败的消息不会进入业务处理。
    payload.decode(m_version, m_iter);
  }

private:
  // 载荷沿用通知头中的版本，没有独立版本头。
  __u8 m_version;
  // 引用同一迭代器，外层才能核对读取位置与声明的结构末尾。
  bufferlist::const_iterator &m_iter;
};

class DumpPayloadVisitor {
public:
  explicit DumpPayloadVisitor(Formatter *formatter) : m_formatter(formatter) {}

  template <typename Payload>
  inline void operator()(const Payload &payload) const {
    NotifyOp notify_op = Payload::NOTIFY_OP;
    m_formatter->dump_string("notify_op", stringify(notify_op));
    payload.dump(m_formatter);
  }

private:
  ceph::Formatter *m_formatter;
};

} // anonymous namespace

// 所有已知载荷共用这个前缀，超时重发时沿用同一份编码。
void PayloadBase::encode(bufferlist &bl) const {
  using ceph::encode;
  // 只写发送实例内的序号，实例身份由接收端从 notifier_id 取得。
  encode(request_id, bl);
}

// 当前格式的各类请求都先读同一宽度的序号。
void PayloadBase::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  // prepare_request 将它与发送实例配对，重复在途请求只替换应答回调。
  decode(request_id, iter);
}

void PayloadBase::dump(Formatter *f) const {
  f->dump_unsigned("request_id", request_id);
}

// 接管和释放共用同一消息体，动作已由前面的操作码指定。
void ImagePayloadBase::encode(bufferlist &bl) const {
  using ceph::encode;
  // 先写应答需要回显的请求序号。
  PayloadBase::encode(bl);
  // 再写跨站点识别镜像的全局标识。
  encode(global_image_id, bl);
}

// 恢复一条镜像分配变更所需的请求键和目标镜像。
void ImagePayloadBase::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 消费公共前缀后，迭代器才指向字符串长度。
  PayloadBase::decode(version, iter);
  // 后续按此标识创建、重启或停止对应的重放器。
  decode(global_image_id, iter);
}

void ImagePayloadBase::dump(Formatter *f) const {
  PayloadBase::dump(f);
  f->dump_string("global_image_id", global_image_id);
}

// 对端移除通知还要注明哪个站点的镜像消失。
void PeerImageRemovedPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  // 仍以公共序号开头，沿用实例通知的在途去重机制。
  PayloadBase::encode(bl);
  // 两个字符串都按长度编码，先放镜像标识再放站点标识。
  encode(global_image_id, bl);
  encode(peer_mirror_uuid, bl);
}

// 还原移除事件，交由重放器重新判断是否要传播删除。
void PeerImageRemovedPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 先恢复本次通知的序号，随后两个标识才是业务参数。
  PayloadBase::decode(version, iter);
  // 两个字段类型相同，必须按发送顺序区分镜像和对端。
  decode(global_image_id, iter);
  decode(peer_mirror_uuid, iter);
}

void PeerImageRemovedPayload::dump(Formatter *f) const {
  PayloadBase::dump(f);
  f->dump_string("global_image_id", global_image_id);
  f->dump_string("peer_mirror_uuid", peer_mirror_uuid);
}

// 同步申请与反向通知复用字段布局，各自独立等待应答。
void SyncPayloadBase::encode(bufferlist &bl) const {
  using ceph::encode;
  // 编入当前发送方分配的序号，反向通知不回用申请序号。
  PayloadBase::encode(bl);
  // 两个方向都传同一个同步标识，以便申请方找到等待完成的上下文。
  encode(sync_id, bl);
}

// 从调度通知中分别取出请求身份和同步任务身份。
void SyncPayloadBase::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 序号用于当前方向的应答匹配。
  PayloadBase::decode(version, iter);
  // 主实例按此标识申请名额，申请方按它登记反向通知的完成回调。
  decode(sync_id, iter);
}

void SyncPayloadBase::dump(Formatter *f) const {
  PayloadBase::dump(f);
  f->dump_string("sync_id", sync_id);
}

// 未知类型没有可供重新编码的原始操作码和字段。
void UnknownPayload::encode(bufferlist &bl) const {
  // 若误把默认构造的消息直接发出，在这里中止，无法生成有效通知。
  ceph_abort();
}

// 保持迭代器不动，由外层结束检查跳过未知操作的全部剩余字节。
void UnknownPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void UnknownPayload::dump(Formatter *f) const {
}

// 把一次实例操作封装成可按长度跳过的通知。
void NotifyMessage::encode(bufferlist& bl) const {
  // 当前结构版本和要求接收端支持的最低版本均为 2。
  ENCODE_START(2, 2, bl);
  // 在同一结构体内写入操作码及其专属载荷。
  std::visit(EncodePayloadVisitor(bl), payload);
  // 回填从操作码到载荷末尾的字节数。
  ENCODE_FINISH(bl);
}

// 将线路操作码映射为业务访问器可分派的具体载荷。
void NotifyMessage::decode(bufferlist::const_iterator& iter) {
  // 以本端版本 2 检查兼容要求和可用长度，记录本条通知的结束位置。
  DECODE_START(2, iter);

  // 先按无符号整数读取，保留进入未知分支的可能。
  uint32_t notify_op;
  decode(notify_op, iter);

  // select the correct payload variant based upon the encoded op
  switch (notify_op) {
  case NOTIFY_OP_IMAGE_ACQUIRE:
    // 接管和释放字段相同，必须在读取前就区分两种动作。
    payload = ImageAcquirePayload();
    break;
  case NOTIFY_OP_IMAGE_RELEASE:
    // 后续由释放处理函数等待已有重放器停止。
    payload = ImageReleasePayload();
    break;
  case NOTIFY_OP_PEER_IMAGE_REMOVED:
    // 选择还会读取对端 UUID 的布局，避免把移除当成释放。
    payload = PeerImageRemovedPayload();
    break;
  case NOTIFY_OP_SYNC_REQUEST:
    // 主实例收到申请后将同步标识交给限流器。
    payload = SyncRequestPayload();
    break;
  case NOTIFY_OP_SYNC_START:
    // 申请方若仍有在途同步，就把这条反向通知的应答留到同步收尾。
    payload = SyncStartPayload();
    break;
  default:
    // 未知操作不猜测请求序号，InstanceWatcher 只返回空应答。
    payload = UnknownPayload();
    break;
  }

  // 将线上实际版本交给选中的解码器，所有字段共用当前读取位置。
  std::visit(DecodePayloadVisitor(struct_v, iter), payload);
  // 读过声明末尾会抛出异常，未读完则跳过兼容扩展或未知载荷。
  DECODE_FINISH(iter);
}

void NotifyMessage::dump(Formatter *f) const {
  std::visit(DumpPayloadVisitor(f), payload);
}

std::list<NotifyMessage> NotifyMessage::generate_test_instances() {
  std::list<NotifyMessage> o;
  o.push_back(NotifyMessage(ImageAcquirePayload()));
  o.push_back(NotifyMessage(ImageAcquirePayload(1, "gid")));

  o.push_back(NotifyMessage(ImageReleasePayload()));
  o.push_back(NotifyMessage(ImageReleasePayload(1, "gid")));

  o.push_back(NotifyMessage(PeerImageRemovedPayload()));
  o.push_back(NotifyMessage(PeerImageRemovedPayload(1, "gid", "uuid")));

  o.push_back(NotifyMessage(SyncRequestPayload()));
  o.push_back(NotifyMessage(SyncRequestPayload(1, "sync_id")));

  o.push_back(NotifyMessage(SyncStartPayload()));
  o.push_back(NotifyMessage(SyncStartPayload(1, "sync_id")));
  return o;
}

std::ostream &operator<<(std::ostream &out, const NotifyOp &op) {
  switch (op) {
  case NOTIFY_OP_IMAGE_ACQUIRE:
    out << "ImageAcquire";
    break;
  case NOTIFY_OP_IMAGE_RELEASE:
    out << "ImageRelease";
    break;
  case NOTIFY_OP_PEER_IMAGE_REMOVED:
    out << "PeerImageRemoved";
    break;
  case NOTIFY_OP_SYNC_REQUEST:
    out << "SyncRequest";
    break;
  case NOTIFY_OP_SYNC_START:
    out << "SyncStart";
    break;
  default:
    out << "Unknown (" << static_cast<uint32_t>(op) << ")";
    break;
  }
  return out;
}

// complete_request 从在途表取出应答回调后，将业务结果写入回包。
void NotifyAckPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  // 回显原通知发送方的实例标识，而非执行操作的实例标识。
  encode(instance_id, bl);
  // 同一实例可并发发送多条通知，序号进一步限定应答归属。
  encode(request_id, bl);
  // 通道完成状态另行传递，这里保存业务回调返回的结果。
  encode(ret_val, bl);
}

// 发送方逐条解码非空应答，字段损坏时跳过该条继续查找。
void NotifyAckPayload::decode(bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 调用方会先核对本实例身份，再核对正等待的请求序号。
  decode(instance_id, iter);
  decode(request_id, iter);
  // 只有两项都匹配才采纳结果，发往主实例的请求遇到 -ESTALE 会重发。
  decode(ret_val, iter);
}

void NotifyAckPayload::dump(Formatter *f) const {
  f->dump_string("instance_id", instance_id);
  f->dump_unsigned("request_id", request_id);
  f->dump_int("ret_val", ret_val);
}

} // namespace instance_watcher
} // namespace mirror
} // namespace rbd
