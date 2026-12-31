// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/Formatter.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "librbd/trash_watcher/Types.h"
#include "librbd/watcher/Utils.h"

namespace librbd {
namespace trash_watcher {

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

// 新增通知先写条目键，再写这次移入回收站的记录。
void ImageAddedPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(image_id, bl);
  // 由记录自身封装版本，外层通知无需逐个编码来源、时间和状态。
  encode(trash_image_spec, bl);
}

// 当前新增载荷按固定顺序读取，不根据外层版本切换字段。
void ImageAddedPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(image_id, iter);
  // 记录解码器按内部版本决定是否读取状态，旧版记录沿用默认状态。
  decode(trash_image_spec, iter);
}

void ImageAddedPayload::dump(Formatter *f) const {
  f->dump_string("image_id", image_id);
  f->open_object_section("trash_image_spec");
  trash_image_spec.dump(f);
  f->close_section();
}

// 移除通知只写条目键，恢复镜像时也使用这一布局。
void ImageRemovedPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(image_id, bl);
}

// 读完镜像 ID 即可分派移除事件，继续读回收记录会越过当前格式的末尾。
void ImageRemovedPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(image_id, iter);
}

void ImageRemovedPayload::dump(Formatter *f) const {
  f->dump_string("image_id", image_id);
}

// 占位对象没有保存原始载荷，误用于发送时立即中止。
void UnknownPayload::encode(bufferlist &bl) const {
  ceph_abort();
}

// 未知操作的字段布局不可推断，保留迭代器位置供外层统一跳过余下字节。
void UnknownPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void UnknownPayload::dump(Formatter *f) const {
}

// 在提交异步通知前，把操作码与载荷封装在同一个长度范围内。
void NotifyMessage::encode(bufferlist& bl) const {
  // 当前格式版本和最低兼容版本均为 1。
  ENCODE_START(1, 1, bl);
  // 访问者先写载荷类型声明的 32 位操作码，再调用该类型的编码函数。
  std::visit(watcher::util::EncodePayloadVisitor(bl), payload);
  // 回填头部的版本和正文长度，长度按操作码及载荷实际占用的字节数计算。
  ENCODE_FINISH(bl);
}

// 从当前位置解出一条通知，读取失败时由 TrashWatcher 捕获异常并应答，跳过业务分派。
void NotifyMessage::decode(bufferlist::const_iterator& iter) {
  // 先检查本端版本能否读取消息及声明长度是否可用，并记下消息终点。
  DECODE_START(1, iter);

  // 先按无符号整数读取，未定义的操作码也能进入兜底分支。
  uint32_t notify_op;
  decode(notify_op, iter);

  // select the correct payload variant based upon the encoded op
  switch (notify_op) {
  case NOTIFY_OP_IMAGE_ADDED:
    // 为镜像 ID 和回收记录准备接收对象。
    payload = ImageAddedPayload();
    break;
  case NOTIFY_OP_IMAGE_REMOVED:
    // 移除事件只需读取镜像 ID。
    payload = ImageRemovedPayload();
    break;
  default:
    // 放弃原操作码，观察者收到占位载荷后直接应答，不调用镜像回调。
    payload = UnknownPayload();
    break;
  }

  // 将发送方的格式版本和同一迭代器传给选中的载荷，从操作码之后接着读。
  std::visit(watcher::util::DecodePayloadVisitor(struct_v, iter), payload);
  // 读过声明终点会抛出异常，未读完则跳过兼容扩展字段或整个未知载荷。
  DECODE_FINISH(iter);
}

void NotifyMessage::dump(Formatter *f) const {
  std::visit(DumpPayloadVisitor(f), payload);
}

std::list<NotifyMessage> NotifyMessage::generate_test_instances() {
  std::list<NotifyMessage> o;
  o.push_back(NotifyMessage{ImageAddedPayload{
    "id", {cls::rbd::TRASH_IMAGE_SOURCE_USER, "name", {}, {}}}});
  o.push_back(NotifyMessage{ImageRemovedPayload{"id"}});
  return o;
}

std::ostream &operator<<(std::ostream &out, const NotifyOp &op) {
  switch (op) {
  case NOTIFY_OP_IMAGE_ADDED:
    out << "ImageAdded";
    break;
  case NOTIFY_OP_IMAGE_REMOVED:
    out << "ImageRemoved";
    break;
  default:
    out << "Unknown (" << static_cast<uint32_t>(op) << ")";
    break;
  }
  return out;
}

} // namespace trash_watcher
} // namespace librbd
