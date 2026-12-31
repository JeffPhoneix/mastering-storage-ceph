// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_LEADER_WATCHER_TYPES_H
#define RBD_MIRROR_LEADER_WATCHER_TYPES_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/encoding.h"
#include <string>
#include <variant>
#include <vector>

struct Context;

namespace ceph { class Formatter; }

namespace rbd {
namespace mirror {
namespace leader_watcher {

// LeaderWatcher 通过此接口把领导权切换和实例变化交给池级重放器。
struct Listener {
  // 每项是一个镜像守护进程的实例标识，心跳应答中的数字标识会转成字符串。
  typedef std::vector<std::string> InstanceIds;

  // 允许通过监听接口析构具体实现。
  virtual ~Listener() {
  }

  // 取得领导锁后汇总各命名空间的接管结果，完成回调后才继续广播获锁通知。
  virtual void post_acquire_handler(Context *on_finish) = 0;
  // 释放领导锁前先撤销各命名空间的领导职责，完成回调后才继续关闭实例跟踪。
  virtual void pre_release_handler(Context *on_finish) = 0;

  // 将查询到的领导者实例标识转交给各命名空间的实例观察器。
  virtual void update_leader_handler(
    const std::string &leader_instance_id) = 0;

  // 池级重放器复查本端仍是领导者后，才把新增实例交给各命名空间的镜像映射。
  virtual void handle_instances_added(const InstanceIds& instance_ids) = 0;
  // 通知本批移除的实例，池级重放器已失去领导权时会忽略这批变化。
  virtual void handle_instances_removed(const InstanceIds& instance_ids) = 0;
};

// 通知协议使用固定的 32 位操作码，取值不依赖下方变体的排列顺序。
enum NotifyOp : uint32_t {
  // 领导者周期性发出心跳，借应答识别活跃实例。
  NOTIFY_OP_HEARTBEAT        = 0,
  // 提醒其他实例领导锁已有持有者。
  NOTIFY_OP_LOCK_ACQUIRED    = 1,
  // 提醒其他实例重新检查释放后的锁归属。
  NOTIFY_OP_LOCK_RELEASED    = 2,
};

// 心跳只表达领导者活动，接收端根据本地持锁者记录决定是否推迟竞争。
struct HeartbeatPayload {
  // 编码时由类型提供心跳操作码。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_HEARTBEAT;

  // 发送心跳无需提供镜像标识或重放进度。
  HeartbeatPayload() {
  }

  // 心跳操作码之后没有附加字段。
  void encode(bufferlist &bl) const;
  // 当前版本无需读取时间戳，保留操作码之后的游标位置。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 获锁通知提示非领导者重新查询锁记录，消息自身不指定新领导者。
struct LockAcquiredPayload {
  // 以获锁操作码区分同样没有附加字段的释放通知。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_LOCK_ACQUIRED;

  // 本端获锁后可直接构造通知，无需复制锁记录。
  LockAcquiredPayload() {
  }

  // 获锁事件只需外层写入操作码。
  void encode(bufferlist &bl) const;
  // 接收方另行查询持锁者，此处不读取实例标识。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 释放通知到达时锁可能已被重新取得，接收方仍需核实归属。
struct LockReleasedPayload {
  // 发送端据此标记本次变更为释放领导锁。
  static const NotifyOp NOTIFY_OP = NOTIFY_OP_LOCK_RELEASED;

  // 构造释放事件时无需指定接任实例。
  LockReleasedPayload() {
  }

  // 释放事件没有需要随操作码发送的锁参数。
  void encode(bufferlist &bl) const;
  // 当前协议没有接任者字段可供解码。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 未识别的操作统一落到此类型，接收端只应答，不触发领导权切换。
struct UnknownPayload {
  // 此哨兵值供本地标识未知类型，无法还原收到的原始操作码。
  static const NotifyOp NOTIFY_OP = static_cast<NotifyOp>(-1);

  // 消息尚未解码时也使用这个占位对象。
  UnknownPayload() {
  }

  // 对占位对象编码会终止进程，发送前必须选定已知类型。
  void encode(bufferlist &bl) const;
  // 不解释未知字段，由外层按消息长度跳过。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 每条通知只持有一种载荷，编解码和接收分派都依据当前类型选择处理函数。
typedef std::variant<HeartbeatPayload,
		     LockAcquiredPayload,
		     LockReleasedPayload,
		     UnknownPayload> Payload;

// 为领导者通知统一封装版本、长度、操作码和对应载荷。
struct NotifyMessage {
  // 发送端传入具体事件，接收端可先默认构造再解码。
  NotifyMessage(const Payload &payload = UnknownPayload()) : payload(payload) {
  }

  // 按值保存事件，解码成功后由 LeaderWatcher 访问对应类型。
  Payload payload;

  // 将一条已知类型的完整通知追加到发送缓冲区。
  void encode(bufferlist& bl) const;
  // 成功时游标移到通知末尾，格式错误以缓冲区异常交给接收端处理。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<NotifyMessage> generate_test_instances();
};

// 为通知收发端提供调用成员编解码函数的自由函数重载。
WRITE_CLASS_ENCODER(NotifyMessage);

std::ostream &operator<<(std::ostream &out, const NotifyOp &op);

} // namespace leader_watcher
} // namespace mirror
} // namespace librbd

// 让外部调用者可以直接使用通知消息的编解码重载。
using rbd::mirror::leader_watcher::encode;
using rbd::mirror::leader_watcher::decode;

#endif // RBD_MIRROR_LEADER_WATCHER_TYPES_H
