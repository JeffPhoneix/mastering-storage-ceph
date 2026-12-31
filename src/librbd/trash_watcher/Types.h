// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_TRASH_WATCHER_TYPES_H
#define CEPH_LIBRBD_TRASH_WATCHER_TYPES_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/encoding.h"
#include "cls/rbd/cls_rbd_types.h"
#include <iosfwd>
#include <list>
#include <string>
#include <variant>


namespace librbd {
namespace trash_watcher {

// 回收站通知用固定的 32 位操作码区分载荷，收发双方依赖这些数值。
enum NotifyOp : uint32_t {
  // 新增条目时同时告知观察者镜像的回收信息。
  NOTIFY_OP_IMAGE_ADDED = 0,
  // 删除和恢复镜像都可能让条目离开回收站。
  NOTIFY_OP_IMAGE_REMOVED = 1
};

// 将镜像标识和回收记录一起交给观察者，便于按来源筛选待清理镜像。
struct ImageAddedPayload {
  // 编码访问者从载荷类型取得操作码，发送方无需另传。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_IMAGE_ADDED;

  // 回收站以镜像 ID 标识条目，原镜像名保存在下方记录中。
  std::string image_id;
  // 镜像同步服务用记录中的来源筛选条目，并把延迟删除截止时刻传给监听器。
  cls::rbd::TrashImageSpec trash_image_spec;

  // 收到新增操作码后先构造空载荷，再从消息中填充两个字段。
  ImageAddedPayload() {
  }
  // 发送端按值保存这次移入回收站时的 ID 和记录。
  ImageAddedPayload(const std::string& image_id,
                    const cls::rbd::TrashImageSpec& trash_image_spec)
    : image_id(image_id), trash_image_spec(trash_image_spec) {
  }

  // 在操作码后依次追加镜像 ID 和带自身版本的回收记录。
  void encode(bufferlist &bl) const;
  // 传入的是外层通知版本，回收记录的版本由其解码器读取。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 条目离开回收站时只发送 ID，接收方无法据此区分恢复和删除。
struct ImageRemovedPayload {
  // 该操作码让接收方按单字段布局读取载荷。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_IMAGE_REMOVED;

  // 用原条目的键指明哪一个镜像已离开回收站。
  std::string image_id;

  // 解码器选中移除分支后再读入实际 ID。
  ImageRemovedPayload() {
  }
  // 发送方只需提供镜像 ID，无需再查已移除的记录。
  ImageRemovedPayload(const std::string& image_id)
    : image_id(image_id) {
  }

  // 在移除操作码之后追加镜像 ID。
  void encode(bufferlist &bl) const;
  // 从操作码后的当前位置读取 ID，消息尾部由外层处理。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 接收端用此类型表示无法识别的操作，观察者可直接应答并忽略它。
struct UnknownPayload {
  // 统一的占位值不会保留发送方的原始操作码。
  static const NotifyOp NOTIFY_OP = static_cast<NotifyOp>(-1);

  // 尚未解码的通知也使用这个无字段的占位对象。
  UnknownPayload() {
  }

  // 占位对象不能发送，尝试编码会中止进程。
  void encode(bufferlist &bl) const;
  // 不消费未知字段，由外层按声明长度跳过。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 每条通知只持有一种载荷，编码和接收分派都依据当前类型。
typedef std::variant<ImageAddedPayload,
		     ImageRemovedPayload,
		     UnknownPayload> Payload;

// 回收站通知共用版本和长度头，头后的操作码决定载荷布局。
struct NotifyMessage {
  // 发送时传入具体载荷，接收时可先默认构造再解码。
  NotifyMessage(const Payload &payload = UnknownPayload()) : payload(payload) {
  }

  // 解码成功后，观察者访问此成员以选择对应的处理函数。
  Payload payload;

  // 向缓冲区追加一条完整通知，异步发送由 TrashWatcher 发起。
  void encode(bufferlist& bl) const;
  // 成功时迭代器停在本条通知末尾，解码异常交由观察者捕获。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<NotifyMessage> generate_test_instances();
};

// 为 TrashWatcher 的通用编解码调用提供转入成员函数的重载。
WRITE_CLASS_ENCODER(NotifyMessage);

std::ostream &operator<<(std::ostream &out, const NotifyOp &op);

} // namespace trash_watcher
} // namespace librbd

// 将回收站通知的编解码重载引入全局作用域。
using librbd::trash_watcher::encode;
using librbd::trash_watcher::decode;

#endif // CEPH_LIBRBD_TRASH_WATCHER_TYPES_H
