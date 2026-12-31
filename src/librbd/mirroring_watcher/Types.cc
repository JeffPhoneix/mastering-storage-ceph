// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/Formatter.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "librbd/mirroring_watcher/Types.h"
#include "librbd/watcher/Utils.h"

namespace librbd {
namespace mirroring_watcher {

namespace {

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

// 模式更新的正文只占一个固定宽度的整数。
void ModeUpdatedPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  // 显式转成协议规定的 32 位值，避免依赖枚举的内存宽度。
  encode(static_cast<uint32_t>(mirror_mode), bl);
}

// 当前布局对所有兼容版本都从操作码后读取池镜像模式。
void ModeUpdatedPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  uint32_t mirror_mode_decode;
  // 先读完整的 32 位值，缓冲区不足时不会覆盖原模式。
  decode(mirror_mode_decode, iter);
  // 这里只转换类型，不检查取值范围，PoolWatcher 收到模式更新就安排刷新。
  mirror_mode = static_cast<cls::rbd::MirrorMode>(mirror_mode_decode);
}

void ModeUpdatedPayload::dump(Formatter *f) const {
  f->dump_stream("mirror_mode") << mirror_mode;
}

// 将单个映像的状态与两个标识编码在同一条通知中。
void ImageUpdatedPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  // 状态固定占 32 位，接收端据此找到第一个字符串的长度字段。
  encode(static_cast<uint32_t>(mirror_image_state), bl);
  // 先写发送方的本地标识，供观察者识别该站点的具体映像。
  encode(image_id, bl);
  // 再写跨站点共用的标识，供后续映像映射使用。
  encode(global_image_id, bl);
}

// 当前兼容布局没有按版本分支，三个字段都读完后才能分派映像更新。
void ImageUpdatedPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  uint32_t mirror_image_state_decode;
  // 按发送端使用的整数宽度读取，不能直接按枚举大小推进迭代器。
  decode(mirror_image_state_decode, iter);
  // 转换本身不校验状态，PoolWatcher 将非 ENABLED 值都归入待移除集合。
  mirror_image_state = static_cast<cls::rbd::MirrorImageState>(
    mirror_image_state_decode);
  // 两个标识都是字符串，颠倒读取顺序也可能解码成功，却会混淆两种身份。
  decode(image_id, iter);
  // 若末尾的全局标识截断，异常向上传递，观察者不会分派前面已读出的状态。
  decode(global_image_id, iter);
}

void ImageUpdatedPayload::dump(Formatter *f) const {
  f->dump_stream("mirror_image_state") << mirror_image_state;
  f->dump_string("image_id", image_id);
  f->dump_string("global_image_id", global_image_id);
}

// 未知载荷不保存原操作码和正文，无法重新编码转发。
void UnknownPayload::encode(bufferlist &bl) const {
  // 把发送占位载荷视为调用错误，直接终止进程。
  ceph_abort();
}

// 保持迭代器不动，让外层依据结构长度越过无法解释的正文。
void UnknownPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void UnknownPayload::dump(Formatter *f) const {
}

// 在观察者发起异步通知前，将当前载荷封装为一条有长度边界的消息。
void NotifyMessage::encode(bufferlist& bl) const {
  // 结构版本和最低兼容版本均为 1，先为正文长度留位。
  ENCODE_START(1, 1, bl);
  // 访问器先写具体类型的 32 位操作码，再调用该类型的正文编码函数。
  std::visit(watcher::util::EncodePayloadVisitor(bl), payload);
  // 回填操作码和载荷合计的字节数，接收端可据此跳过未知内容。
  ENCODE_FINISH(bl);
}

// 先验证通知头，再按操作码构造载荷，整条消息解码成功后才交给观察者。
void NotifyMessage::decode(bufferlist::const_iterator& iter) {
  // 最低兼容版本超过 1 或声明长度超出剩余缓冲区时抛出异常。
  DECODE_START(1, iter);

  uint32_t notify_op;
  // 用原始整数接收操作码，让未识别的数值也能进入默认分支。
  decode(notify_op, iter);

  // select the correct payload variant based upon the encoded op
  switch (notify_op) {
  case NOTIFY_OP_MODE_UPDATED:
    // 模式通知只读池级模式，不继续读取映像标识。
    payload = ModeUpdatedPayload();
    break;
  case NOTIFY_OP_IMAGE_UPDATED:
    // 切换到映像载荷，使访问器继续读取状态及两个标识。
    payload = ImageUpdatedPayload();
    break;
  default:
    // 兼容版本内的未知操作可安全跳过，观察者只应答，不更新映像集合。
    payload = UnknownPayload();
    break;
  }

  // 将消息头中的实际版本和同一迭代器交给选中的载荷，读取错误由 handle_notify 捕获。
  std::visit(watcher::util::DecodePayloadVisitor(struct_v, iter), payload);
  // 已读越界则报错，未读到结尾则跳过未知操作的正文或已知操作的扩展字段。
  DECODE_FINISH(iter);
}

void NotifyMessage::dump(Formatter *f) const {
  std::visit(DumpPayloadVisitor(f), payload);
}

std::list<NotifyMessage> NotifyMessage::generate_test_instances() {
  std::list<NotifyMessage> o;
  o.push_back(NotifyMessage(ModeUpdatedPayload(cls::rbd::MIRROR_MODE_DISABLED)));
  o.push_back(NotifyMessage(ImageUpdatedPayload(cls::rbd::MIRROR_IMAGE_STATE_DISABLING,
					       "image id", "global image id")));
  return o;
}

std::ostream &operator<<(std::ostream &out, const NotifyOp &op) {
  switch (op) {
  case NOTIFY_OP_MODE_UPDATED:
    out << "ModeUpdated";
    break;
  case NOTIFY_OP_IMAGE_UPDATED:
    out << "ImageUpdated";
    break;
  default:
    out << "Unknown (" << static_cast<uint32_t>(op) << ")";
    break;
  }
  return out;
}

} // namespace mirroring_watcher
} // namespace librbd
