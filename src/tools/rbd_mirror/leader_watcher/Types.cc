// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Types.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "common/Formatter.h"

namespace rbd {
namespace mirror {
namespace leader_watcher {

namespace {

// 从同一个载荷类型取得操作码和编码方法，避免两者不匹配。
class EncodePayloadVisitor {
public:
  // 借用外层已写入版本头的缓冲区，继续追加本条通知。
  explicit EncodePayloadVisitor(bufferlist &bl) : m_bl(bl) {}

  // 访问变体当前持有的事件，按接收端的读取顺序写入。
  template <typename Payload>
  inline void operator()(const Payload &payload) const {
    using ceph::encode;
    // 先写固定宽度的操作码，接收端才能在读取载荷前选定类型。
    encode(static_cast<uint32_t>(Payload::NOTIFY_OP), m_bl);
    // 具体类型只负责操作码之后的字段，未知占位类型会在这里中止编码。
    payload.encode(m_bl);
  }

private:
  // 与外层共用输出缓冲区，最终回填的长度涵盖操作码和载荷。
  bufferlist &m_bl;
};

// 操作码已决定变体类型，此访问器只负责把剩余字节交给对应解码器。
class DecodePayloadVisitor {
public:
  // 保存消息头中的版本，并引用刚读完操作码的游标。
  DecodePayloadVisitor(__u8 version, bufferlist::const_iterator &iter)
    : m_version(version), m_iter(iter) {}

  // 在已选中的变体成员上原地解码，异常直接传回消息接收路径。
  template <typename Payload>
  inline void operator()(Payload &payload) const {
    payload.decode(m_version, m_iter);
  }

private:
  // 传给载荷的是发送端的结构版本，兼容性已在外层检查。
  __u8 m_version;
  // 共享游标使外层能核对载荷实际消耗的字节数。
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

// 心跳操作码已足以触发接收端的定时器检查，无需写入时间参数。
void HeartbeatPayload::encode(bufferlist &bl) const {
}

// 接收端按本地配置重新安排竞争时间，心跳正文不消耗字节。
void HeartbeatPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void HeartbeatPayload::dump(Formatter *f) const {
}

// 获锁通知不附带持锁者身份，其他实例会自行查询锁记录。
void LockAcquiredPayload::encode(bufferlist &bl) const {
}

// 获锁操作码已经选定事件，当前版本无需再读锁信息。
void LockAcquiredPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void LockAcquiredPayload::dump(Formatter *f) const {
}

// 释放方只通告本次释放，不在消息里指定下一任领导者。
void LockReleasedPayload::encode(bufferlist &bl) const {
}

// 释放事件没有附加字段，锁是否空闲留给后续查询判断。
void LockReleasedPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void LockReleasedPayload::dump(Formatter *f) const {
}

// 未知载荷未保留原始操作码和正文，禁止把占位对象重新发送。
void UnknownPayload::encode(bufferlist &bl) const {
  ceph_abort();
}

// 保持游标不动，让外层按声明的通知长度跳过无法解释的正文。
void UnknownPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void UnknownPayload::dump(Formatter *f) const {
}

// 生成可供 LeaderWatcher 交给通知接口的单条消息。
void NotifyMessage::encode(bufferlist& bl) const {
  // 结构版本和最低兼容版本均为 1，先为正文长度预留空间。
  ENCODE_START(1, 1, bl);
  // 按当前事件类型追加操作码和载荷。
  std::visit(EncodePayloadVisitor(bl), payload);
  // 回填正文的字节数，供接收端定位下一段数据。
  ENCODE_FINISH(bl);
}

// 解码失败时由 LeaderWatcher 捕获缓冲区异常并应答，跳过事件分派。
void NotifyMessage::decode(bufferlist::const_iterator& iter) {
  // 检查本端版本能否读取该消息，并用声明长度和剩余字节数核定结束位置。
  DECODE_START(1, iter);

  // 先按无符号整数读取，保留判别本端尚未定义的操作码的机会。
  uint32_t notify_op;
  decode(notify_op, iter);

  // select the correct payload variant based upon the encoded op
  switch (notify_op) {
  case NOTIFY_OP_HEARTBEAT:
    // 后续心跳处理仅在本端非领导者且已知持锁者时重排竞争计时。
    payload = HeartbeatPayload();
    break;
  case NOTIFY_OP_LOCK_ACQUIRED:
    // 非领导者收到获锁事件后会安排查询，以确认新的持锁者。
    payload = LockAcquiredPayload();
    break;
  case NOTIFY_OP_LOCK_RELEASED:
    // 非领导者收到释放事件后也要查锁，不能直接认定自己已获锁。
    payload = LockReleasedPayload();
    break;
  default:
    // 兼容版本中未识别的操作仍可完成解码，接收端只应答这条通知。
    payload = UnknownPayload();
    break;
  }

  // 将发送端版本和同一个游标交给上面选定的载荷解码器。
  std::visit(DecodePayloadVisitor(struct_v, iter), payload);
  // 读取超过声明边界会抛出异常，未读完则跳过本条通知的剩余字段。
  DECODE_FINISH(iter);
}

void NotifyMessage::dump(Formatter *f) const {
  std::visit(DumpPayloadVisitor(f), payload);
}

std::list<NotifyMessage> NotifyMessage::generate_test_instances() {
  std::list<NotifyMessage> o;
  o.push_back(NotifyMessage(HeartbeatPayload()));
  o.push_back(NotifyMessage(LockAcquiredPayload()));
  o.push_back(NotifyMessage(LockReleasedPayload()));
  return o;
}

std::ostream &operator<<(std::ostream &out, const NotifyOp &op) {
  switch (op) {
  case NOTIFY_OP_HEARTBEAT:
    out << "Heartbeat";
    break;
  case NOTIFY_OP_LOCK_ACQUIRED:
    out << "LockAcquired";
    break;
  case NOTIFY_OP_LOCK_RELEASED:
    out << "LockReleased";
    break;
  default:
    out << "Unknown (" << static_cast<uint32_t>(op) << ")";
    break;
  }
  return out;
}

} // namespace leader_watcher
} // namespace mirror
} // namespace librbd
