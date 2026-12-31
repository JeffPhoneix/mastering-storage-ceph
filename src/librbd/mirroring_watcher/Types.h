// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRRORING_WATCHER_TYPES_H
#define CEPH_LIBRBD_MIRRORING_WATCHER_TYPES_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/encoding.h"
#include "cls/rbd/cls_rbd_types.h"
#include <iosfwd>
#include <list>
#include <string>
#include <variant>

namespace ceph { class Formatter; }

namespace librbd {
namespace mirroring_watcher {

// 通知正文以固定的 32 位操作码开头，收发双方按这些数值约定后续字段。
enum NotifyOp : uint32_t {
  // 池的镜像模式变更会触发 PoolWatcher 重新读取映像列表。
  NOTIFY_OP_MODE_UPDATED  = 0,
  // 单个映像的镜像状态变更只需携带该映像的身份和状态。
  NOTIFY_OP_IMAGE_UPDATED = 1
};

// 池和命名空间由接收通知的对象上下文确定，载荷只传新模式。
struct ModeUpdatedPayload {
  // 编码访问器从载荷类型取得操作码，调用方无需另传标签。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_MODE_UPDATED;

  // 默认按关闭初始化，解码成功后以发送方给出的池镜像模式为准。
  cls::rbd::MirrorMode mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;

  // 接收端识别出模式更新后先构造空载荷，再读模式值。
  ModeUpdatedPayload() {
  }
  // 发送端复制本次变更后的模式，供通知编码使用。
  ModeUpdatedPayload(cls::rbd::MirrorMode mirror_mode)
    : mirror_mode(mirror_mode) {
  }

  // 将模式追加到外层已写入的操作码之后。
  void encode(bufferlist &bl) const;
  // 从正文当前位置读取模式，版本号沿用整条通知的结构版本。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 这条通知描述映像是否参与镜像复制，不携带日志位置或快照同步进度。
struct ImageUpdatedPayload {
  // 该操作码要求接收端按状态和两个标识的布局解码。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_IMAGE_UPDATED;

  // 默认启用只是构造初值，PoolWatcher 仅将实际收到的 ENABLED 归入待添加集合。
  cls::rbd::MirrorImageState mirror_image_state =
    cls::rbd::MIRROR_IMAGE_STATE_ENABLED;
  // 标识发送方所在池和命名空间内的映像，对端的本地标识可能不同。
  std::string image_id;
  // 各站点通过这个全局标识关联同一镜像映像的不同副本。
  std::string global_image_id;

  // 接收端选定此分支后由解码器填入全部三个字段。
  ImageUpdatedPayload() {
  }
  // 发送端把状态与两个标识一起复制到载荷中，编码时无需再查镜像目录。
  ImageUpdatedPayload(cls::rbd::MirrorImageState mirror_image_state,
                      const std::string &image_id,
                      const std::string &global_image_id)
    : mirror_image_state(mirror_image_state), image_id(image_id),
      global_image_id(global_image_id) {
  }

  // 按状态、本地标识、全局标识的协议顺序追加正文。
  void encode(bufferlist &bl) const;
  // 依次消费三个字段，读取失败时调用方应丢弃已部分填充的消息。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 为本端无法识别的操作保留可分派的类型，观察者会直接应答。
struct UnknownPayload {
  // 此值只标记占位类型，不保留收到的原始操作码。
  static const NotifyOp NOTIFY_OP = static_cast<NotifyOp>(-1);

  // 尚未读到操作码的接收对象也使用这个空载荷。
  UnknownPayload() {
  }

  // 占位类型没有可发送的正文，尝试编码会终止进程。
  void encode(bufferlist &bl) const;
  // 不消费未知字段，由外层按消息长度跳过剩余内容。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 每条通知只保存一种载荷，变体的下标不参与协议编码。
typedef std::variant<ModeUpdatedPayload,
		     ImageUpdatedPayload,
		     UnknownPayload> Payload;

// 为发往 RBD_MIRRORING 对象的通知统一封装版本、长度和带操作码的正文。
struct NotifyMessage {
  // 发送时复制具体载荷，接收时可先用未知类型占位。
  NotifyMessage(const Payload &payload = UnknownPayload()) : payload(payload) {
  }

  // 解码选定的类型同时决定 MirroringWatcher 调用哪个处理函数。
  Payload payload;

  // 向缓冲区追加一条完整通知，异步发送由 MirroringWatcher 负责。
  void encode(bufferlist& bl) const;
  // 成功时迭代器越过整条通知，格式错误由上层捕获后应答并丢弃。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<NotifyMessage> generate_test_instances();
};

// 让观察者使用通用编解码接口时转调消息自身的成员函数。
WRITE_CLASS_ENCODER(NotifyMessage);

std::ostream &operator<<(std::ostream &out, const NotifyOp &op);

} // namespace mirroring_watcher
} // namespace librbd

// 将通知的编解码重载引入全局作用域，供非限定调用使用。
using librbd::mirroring_watcher::encode;
using librbd::mirroring_watcher::decode;

#endif // CEPH_LIBRBD_MIRRORING_WATCHER_TYPES_H
