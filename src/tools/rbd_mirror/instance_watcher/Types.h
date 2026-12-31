// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_INSTANCE_WATCHER_TYPES_H
#define RBD_MIRROR_INSTANCE_WATCHER_TYPES_H

#include <string>
#include <set>
#include <variant>

#include "include/buffer_fwd.h"
#include "include/encoding.h"
#include "include/int_types.h"

namespace ceph { class Formatter; }

namespace rbd {
namespace mirror {
namespace instance_watcher {

// 通知在线路上使用固定的 32 位操作码，接收端按数值选择载荷类型。
enum NotifyOp : uint32_t {
  // 让目标实例接管指定镜像的重放。
  NOTIFY_OP_IMAGE_ACQUIRE      = 0,
  // 让当前实例停止负责该镜像。
  NOTIFY_OP_IMAGE_RELEASE      = 1,
  // 提醒负责重放的实例重新检查对端镜像是否存在。
  NOTIFY_OP_PEER_IMAGE_REMOVED = 2,
  // 同步发起方向主实例申请并发名额。
  NOTIFY_OP_SYNC_REQUEST       = 3,
  // 主实例获准调度后反向发出通知，以其应答跟踪名额的释放。
  NOTIFY_OP_SYNC_START         = 4
};

// 五种已知通知都以请求序号开头，发送实例身份由通知通道提供。
struct PayloadBase {
  // 发送方在锁内递增分配，接收方用发送实例和序号共同识别在途重试。
  uint64_t request_id;

  // 解码前先置零，读到线上序号后覆盖。
  PayloadBase() : request_id(0) {
  }

  // 发送时沿用通知请求持有的序号，便于回包匹配。
  PayloadBase(uint64_t request_id) : request_id(request_id) {
  }

  // 在操作码之后写入公共请求序号。
  void encode(bufferlist &bl) const;
  // 从外层通知的当前位置读取序号，版本由外层传入。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 接管和释放使用相同字段，由操作码决定对重放器执行哪种动作。
struct ImagePayloadBase : public PayloadBase {
  // InstanceReplayer 用全局镜像标识查找本实例管理的重放器。
  std::string global_image_id;

  // 接收时为尚未读取的镜像标识保留空串。
  ImagePayloadBase() : PayloadBase() {
  }

  // 保存本次分配变更针对的镜像，供通知编码时使用。
  ImagePayloadBase(uint64_t request_id, const std::string &global_image_id)
    : PayloadBase(request_id), global_image_id(global_image_id) {
  }

  // 在公共序号后追加全局镜像标识。
  void encode(bufferlist &bl) const;
  // 依次恢复请求和镜像，供接管或释放路径共用。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 接管通知可触发创建或重启重放器，应答不代表镜像已追平。
struct ImageAcquirePayload : public ImagePayloadBase {
  // 编码访问器由具体类型取得接管操作码。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_IMAGE_ACQUIRE;

  // 收到接管操作码后，先选定类型再读取公共字段。
  ImageAcquirePayload() {
  }
  // 把目标镜像和此次接管的请求序号绑定。
  ImageAcquirePayload(uint64_t request_id, const std::string &global_image_id)
    : ImagePayloadBase(request_id, global_image_id) {
  }
};

// 释放通知要求实例交出重放职责，镜像数据本身不随通知删除。
struct ImageReleasePayload : public ImagePayloadBase {
  // 同样的镜像字段配此操作码时转入停止重放路径。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_IMAGE_RELEASE;

  // 接收端选定释放分支后再填入镜像标识。
  ImageReleasePayload() {
  }
  // 为这次释放单独记录请求序号，以便等待停止回调。
  ImageReleasePayload(uint64_t request_id, const std::string &global_image_id)
    : ImagePayloadBase(request_id, global_image_id) {
  }
};

// 对端移除事件让现有重放器重新检查是否需要传播删除。
struct PeerImageRemovedPayload : public PayloadBase {
  // 此操作码要求在镜像标识后继续读取对端信息。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_PEER_IMAGE_REMOVED;

  // 用于查找受此次移除影响的本地重放器。
  std::string global_image_id;
  // 标识报告镜像移除的对端镜像站点，区别于发送通知的守护进程实例。
  std::string peer_mirror_uuid;

  // 解码前两个标识均为空，随后按协议顺序填充。
  PeerImageRemovedPayload() {
  }
  // 将镜像和对端标识复制到同一请求中，供异步通知使用。
  PeerImageRemovedPayload(uint64_t request_id,
                          const std::string& global_image_id,
                          const std::string& peer_mirror_uuid)
    : PayloadBase(request_id),
      global_image_id(global_image_id), peer_mirror_uuid(peer_mirror_uuid) {
  }

  // 写入请求序号、全局镜像标识和对端 UUID。
  void encode(bufferlist &bl) const;
  // 必须读完两个字符串才能将移除事件交给实例处理。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 同步申请和反向开始通知各有请求序号，靠同一同步标识关联。
struct SyncPayloadBase : public PayloadBase {
  // ImageSync 和快照重放器传入本地镜像 ID，主实例在命名空间内按它限流。
  std::string sync_id;

  // 为解码预留尚未关联在途同步的空标识。
  SyncPayloadBase() : PayloadBase() {
  }

  // 保留当前方向的请求序号和双方共用的同步标识。
  SyncPayloadBase(uint64_t request_id, const std::string &sync_id)
    : PayloadBase(request_id), sync_id(sync_id) {
  }

  // 仅传递调度所需的两个标识，不携带已复制对象数。
  void encode(bufferlist &bl) const;
  // 读出的同步标识供限流器或在途同步表查找。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 发往主实例的同步申请，其应答驱动申请方的启动回调。
struct SyncRequestPayload : public SyncPayloadBase {
  // 将同一组同步字段路由到主实例的限流入口。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_SYNC_REQUEST;

  // 接收时先构造申请载荷，再读同步标识。
  SyncRequestPayload() : SyncPayloadBase() {
  }

  // 发送时使用申请方分配的序号。
  SyncRequestPayload(uint64_t request_id, const std::string &sync_id)
    : SyncPayloadBase(request_id, sync_id) {
  }
};

// 主实例发回的独立请求，申请方仍在同步时会保留其应答回调。
struct SyncStartPayload : public SyncPayloadBase {
  // 指示接收方按同步标识查找先前登记的申请。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_SYNC_START;

  // 为反向通知选定载荷类型，避免再次进入申请分支。
  SyncStartPayload() : SyncPayloadBase() {
  }

  // 主实例分配新序号，沿用原申请的同步标识。
  SyncStartPayload(uint64_t request_id, const std::string &sync_id)
    : SyncPayloadBase(request_id, sync_id) {
  }
};

// 未识别的通知只保留类型占位，接收方无法据此回送带序号的业务应答。
struct UnknownPayload {
  // 这是本地哨兵值，无法从它还原收到的原始操作码。
  static const NotifyOp NOTIFY_OP = static_cast<NotifyOp>(-1);

  // 空对象也用作通知尚未解码时的初始状态。
  UnknownPayload() {
  }

  // 禁止发送占位载荷，调用会中止进程。
  void encode(bufferlist &bl) const;
  // 不消费未知字段，外层根据结构长度跳到末尾。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 每条通知只保存一种载荷，编码和业务分派都访问当前选中的类型。
typedef std::variant<ImageAcquirePayload,
		     ImageReleasePayload,
		     PeerImageRemovedPayload,
		     SyncRequestPayload,
		     SyncStartPayload,
		     UnknownPayload> Payload;

// 实例通知统一使用带版本和长度的外层结构。
struct NotifyMessage {
  // 发送时复制具体载荷，接收时允许先构造空占位。
  NotifyMessage(const Payload &payload = UnknownPayload()) : payload(payload) {
  }

  // 解码成功后由 InstanceWatcher 访问此成员并选择处理函数。
  Payload payload;

  // 将操作码与相应字段一起追加到通知缓冲区。
  void encode(bufferlist& bl) const;
  // 按操作码恢复载荷，结构损坏时向接收入口抛出缓冲区异常。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<NotifyMessage> generate_test_instances();
};

// 让通知发送和接收入口通过通用编解码函数调用上述成员。
WRITE_CLASS_ENCODER(NotifyMessage);

std::ostream &operator<<(std::ostream &out, const NotifyOp &op);

// 业务应答独立于通知外层，发送方先核对原请求身份再采纳结果。
struct NotifyAckPayload {
  // 回显原发起实例的标识，接收应答时应与本实例相符。
  std::string instance_id;
  // 回显原请求序号，用于排除同一实例其他请求的应答。
  uint64_t request_id;
  // 保存处理回调的有符号结果，通知通道成功时这里仍可能是负错误码。
  int ret_val;

  // 默认零值只供解码前初始化，不能据此认定已收到成功应答。
  NotifyAckPayload() : request_id(0), ret_val(0) {
  }

  // 请求完成时将原请求键与业务结果一起交给应答通道。
  NotifyAckPayload(const std::string &instance_id, uint64_t request_id,
                   int ret_val)
    : instance_id(instance_id), request_id(request_id), ret_val(ret_val) {
  }

  // 按固定顺序直接写三个字段，不加通知操作码。
  void encode(bufferlist &bl) const;
  // 只负责还原字段，身份匹配由等待通知结果的请求执行。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 为应答缓冲区提供与请求消息分开的编解码重载。
WRITE_CLASS_ENCODER(NotifyAckPayload);

} // namespace instance_watcher
} // namespace mirror
} // namespace librbd

using rbd::mirror::instance_watcher::encode;
using rbd::mirror::instance_watcher::decode;

#endif // RBD_MIRROR_INSTANCE_WATCHER_TYPES_H
