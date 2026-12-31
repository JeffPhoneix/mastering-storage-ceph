// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_WATCH_NOTIFY_TYPES_H
#define LIBRBD_WATCH_NOTIFY_TYPES_H

#include "cls/rbd/cls_rbd_types.h"
#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/encoding.h"
#include "librbd/watcher/Types.h"
#include <iosfwd>
#include <list>
#include <memory>
#include <string>

namespace ceph {
class Formatter;
}

namespace librbd {
namespace watch_notify {

// 沿用监听层的客户端标识，包含集群实例号和本次监听句柄。
using librbd::watcher::ClientId;

// 让通知载荷可通过通用编码接口读写客户端标识。
WRITE_CLASS_ENCODER(ClientId);

// 将发起端身份与本地序号组合，供两端匹配请求、进度和结果。
struct AsyncRequestId {
  // 区分不同客户端以及同一客户端的不同监听实例。
  ClientId client_id;
  // 由发起端分配，同一操作的后续通知沿用此序号。
  uint64_t request_id;

  // 全零组合表示未携带异步标识，兼容等待操作结果再应答的旧请求。
  AsyncRequestId() : request_id() {}
  // 发起请求时固定身份和序号，接收方按整个组合去重。
  AsyncRequestId(const ClientId &client_id_, uint64_t request_id_)
    : client_id(client_id_), request_id(request_id_) {}

  // 按客户端在前、序号在后的顺序写入载荷。
  void encode(bufferlist& bl) const;
  // 从当前载荷位置恢复请求键，不另读版本头。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  // 为在途请求表和已完成请求表提供一致的键顺序。
  inline bool operator<(const AsyncRequestId &rhs) const {
    // 先比较来源，避免不同客户端使用相同序号时互相覆盖。
    if (client_id != rhs.client_id) {
      return client_id < rhs.client_id;
    } else {
      // 仅在客户端相同时按请求序号区分。
      return request_id < rhs.request_id;
    }
  }
  // 身份或序号任一不同即属于不同的请求键。
  inline bool operator!=(const AsyncRequestId &rhs) const {
    return (client_id != rhs.client_id || request_id != rhs.request_id);
  }
  // 只排除全零组合，不单独要求序号或客户端标识有效。
  inline operator bool() const {
    return (*this != AsyncRequestId());
  }
};

// 这些数值直接写入通知，接收端以同一编号选择载荷布局。
enum NotifyOp {
  // 锁状态公告和让锁请求分别由三个操作码区分。
  NOTIFY_OP_ACQUIRED_LOCK      = 0,
  NOTIFY_OP_RELEASED_LOCK      = 1,
  NOTIFY_OP_REQUEST_LOCK       = 2,
  // 提醒监听者重新检查镜像头状态。
  NOTIFY_OP_HEADER_UPDATE      = 3,
  // 进度只更新等待状态，完成通知才携带远端操作结果。
  NOTIFY_OP_ASYNC_PROGRESS     = 4,
  NOTIFY_OP_ASYNC_COMPLETE     = 5,
  // 委托锁持有者解除父镜像依赖或调整容量。
  NOTIFY_OP_FLATTEN            = 6,
  NOTIFY_OP_RESIZE             = 7,
  // 按快照身份区分创建与删除请求。
  NOTIFY_OP_SNAP_CREATE        = 8,
  NOTIFY_OP_SNAP_REMOVE        = 9,
  // 由持锁端重建对象映射。
  NOTIFY_OP_REBUILD_OBJECT_MAP = 10,
  // 快照改名和保护状态变更各有独立的接收入口。
  NOTIFY_OP_SNAP_RENAME        = 11,
  NOTIFY_OP_SNAP_PROTECT       = 12,
  NOTIFY_OP_SNAP_UNPROTECT     = 13,
  // 镜像改名与特性切换使用不同的参数布局。
  NOTIFY_OP_RENAME             = 14,
  NOTIFY_OP_UPDATE_FEATURES    = 15,
  // 迁移和稀疏化可通过异步请求标识上报进度。
  NOTIFY_OP_MIGRATE            = 16,
  NOTIFY_OP_SPARSIFY           = 17,
  // 同一请求标识关联静默与恢复两次通知。
  NOTIFY_OP_QUIESCE            = 18,
  NOTIFY_OP_UNQUIESCE          = 19,
  // 写入和删除元数据共用操作码，由可选值区分。
  NOTIFY_OP_METADATA_UPDATE    = 20,
};

// 每种载荷定义自己的操作码、刷新条件和线上的字段布局。
struct Payload {
  // 消息通过基类指针释放实际持有的派生载荷。
  virtual ~Payload() {}

  // 操作码同时决定发送端写入的编号和接收端的处理入口。
  virtual NotifyOp get_notify_op() const = 0;
  // 返回真时还需检查镜像状态是否已过期，才决定是否先刷新。
  virtual bool check_for_refresh() const = 0;

  // 只写操作专属字段，外层消息负责版本头和操作码。
  virtual void encode(bufferlist &bl) const = 0;
  // 按外层通知版本读取本类型已有的字段。
  virtual void decode(__u8 version, bufferlist::const_iterator &iter) = 0;
  virtual void dump(Formatter *f) const = 0;
};

// 独占锁持有者公告自己的身份，供其他监听者更新持锁记录。
struct AcquiredLockPayload : public Payload {
  // 与本地记录相同的有效身份可识别重复公告。
  ClientId client_id;

  // 解码旧公告时允许持锁者身份缺省。
  AcquiredLockPayload() {}
  // 发出公告时记录本次获得锁的监听者。
  AcquiredLockPayload(const ClientId &client_id) : client_id(client_id) {}

  // 将公告交给获得锁的处理入口。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_ACQUIRED_LOCK;
  }
  // 直接推进锁状态机，无需预先刷新镜像头。
  bool check_for_refresh() const override {
    return false;
  }

  // 发送当前持锁客户端的身份。
  void encode(bufferlist &bl) const override;
  // 兼容不带客户端身份的首版公告。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 释放锁的公告可唤醒正在等待独占锁的客户端。
struct ReleasedLockPayload : public Payload {
  // 用原持锁者身份防止迟到的公告清除新持锁记录。
  ClientId client_id;

  // 为旧版无身份公告保留默认客户端。
  ReleasedLockPayload() {}
  // 发送时标明哪一个监听者刚释放锁。
  ReleasedLockPayload(const ClientId &client_id) : client_id(client_id) {}

  // 让接收端走释放锁分支。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_RELEASED_LOCK;
  }
  // 释放公告直接更新锁状态，无需先读取镜像元数据。
  bool check_for_refresh() const override {
    return false;
  }

  // 把释放者身份写入公告。
  void encode(bufferlist &bl) const override;
  // 按版本确定是否存在释放者身份。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 请求当前持锁者按其锁策略决定是否让锁。
struct RequestLockPayload : public Payload {
  // 请求方可据此过滤自己收到的让锁广播。
  ClientId client_id;
  // 强制意图交给持锁端策略判断，缺省按普通请求处理。
  bool force = false;

  // 解码前默认关闭强制选项。
  RequestLockPayload() {}
  // 发送时同时保存请求来源和让锁意图。
  RequestLockPayload(const ClientId &client_id, bool force)
    : client_id(client_id), force(force) {
  }

  // 区分请求让锁和已经释放锁的公告。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_REQUEST_LOCK;
  }
  // 接收方检查本地持锁状态即可决定是否响应。
  bool check_for_refresh() const override {
    return false;
  }

  // 先写请求方身份，再附加强制选项。
  void encode(bufferlist &bl) const override;
  // 旧协议分两次引入身份和强制选项，需分别判断。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 头更新只通知镜像状态发生变化，不传输新的头内容。
struct HeaderUpdatePayload : public Payload {
  // 以操作码本身标识头更新事件。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_HEADER_UPDATE;
  }
  // 由此通知触发状态更新，无需在处理前刷新。
  bool check_for_refresh() const override {
    return false;
  }

  // 本事件无需写入附加字段。
  void encode(bufferlist &bl) const override;
  // 收到操作码后即可分派，不消耗正文。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 为远端操作及其进度、完成通知共享请求标识。
struct AsyncRequestPayloadBase : public Payload {
public:
  // 接收方用该键查找等待回调或识别重复提交。
  AsyncRequestId async_request_id;

  // 只含请求标识的操作可直接复用此编码。
  void encode(bufferlist &bl) const override;
  // 按组合键的固定布局读取发起端和序号。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;

protected:
  // 解码前保持空标识，兼容省略该字段的旧布局。
  AsyncRequestPayloadBase() {}
  // 派生载荷沿用发起请求时的同一个键。
  AsyncRequestPayloadBase(const AsyncRequestId &id) : async_request_id(id) {}
};

// 远端操作回报进度，发起方只为仍在等待的请求延长超时。
struct AsyncProgressPayload : public AsyncRequestPayloadBase {
  // 当前进度由具体操作定义，未必是镜像字节偏移。
  uint64_t offset = 0;
  // 总工作量和当前进度采用同一计量单位。
  uint64_t total = 0;

  // 收到通知后再填入进度计数。
  AsyncProgressPayload() {}
  // 将本次进度样本关联到原始请求。
  AsyncProgressPayload(const AsyncRequestId &id, uint64_t offset, uint64_t total)
    : AsyncRequestPayloadBase(id), offset(offset), total(total) {}

  // 分派到进度更新入口，保留等待中的完成回调。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_ASYNC_PROGRESS;
  }
  // 进度只访问请求表，无需先刷新镜像。
  bool check_for_refresh() const override {
    return false;
  }

  // 把当前值和总量附在请求键之后。
  void encode(bufferlist &bl) const override;
  // 恢复进度样本供发起端更新进度回调。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 远端执行结束后把操作结果送回原请求方。
struct AsyncCompletePayload : public AsyncRequestPayloadBase {
  // 负值表示操作失败，接收方将其传给仍在等待的回调。
  int result = 0;

  // 接收端解码时用消息中的结果覆盖初值。
  AsyncCompletePayload() {}
  // 发送端将最终返回码与原请求键绑定。
  AsyncCompletePayload(const AsyncRequestId &id, int r)
    : AsyncRequestPayloadBase(id), result(r) {}

  // 分派到移除等待项并完成回调的入口。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_ASYNC_COMPLETE;
  }
  // 结果交付不依赖镜像头是否最新。
  bool check_for_refresh() const override {
    return false;
  }

  // 写出请求键及其最终结果。
  void encode(bufferlist &bl) const override;
  // 读回请求键后取得有符号返回码。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 解除父镜像依赖的请求只需异步标识，镜像由监听对象确定。
struct FlattenPayload : public AsyncRequestPayloadBase {
  // 接收方随后用基类解码填入请求键。
  FlattenPayload() {}
  // 发送方绑定用于回传扁平化进度的标识。
  FlattenPayload(const AsyncRequestId &id) : AsyncRequestPayloadBase(id) {}

  // 选择远端扁平化操作。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_FLATTEN;
  }
  // 处理前检查父子关系等镜像状态是否需要刷新。
  bool check_for_refresh() const override {
    return true;
  }
};

// 委托持锁端按目标容量和缩容约束调整镜像。
struct ResizePayload : public AsyncRequestPayloadBase {
  // 目标是调整后的总字节数。
  uint64_t size = 0;
  // 旧版没有缩容开关，默认沿用允许缩小的行为。
  bool allow_shrink = true;

  // 先保留旧版默认值，再由新版字段覆盖。
  ResizePayload() {}
  // 将目标大小与缩容许可一起发送，避免仅从目标值推断意图。
  ResizePayload(const AsyncRequestId &id, uint64_t size, bool allow_shrink)
    : AsyncRequestPayloadBase(id), size(size), allow_shrink(allow_shrink) {}

  // 按调整容量的布局分派请求。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_RESIZE;
  }
  // 比较当前容量和目标容量前先检查镜像是否过期。
  bool check_for_refresh() const override {
    return true;
  }

  // 目标容量先于请求标识，缩容许可追加在末尾。
  void encode(bufferlist &bl) const override;
  // 按消息版本决定是否覆盖缩容许可。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 快照操作共享名称、命名空间和远端请求标识。
struct SnapPayloadBase : public AsyncRequestPayloadBase {
public:
  // 同名快照可属于不同命名空间，查找时需同时使用。
  cls::rbd::SnapshotNamespace snap_namespace;
  // 改名时保存目标名称，其他操作用它指定快照名。
  std::string snap_name;

  // 处理快照请求前先检查本地快照视图是否需要刷新。
  bool check_for_refresh() const override {
    return true;
  }

  // 按快照协议顺序写入名称、命名空间和请求键。
  void encode(bufferlist &bl) const override;
  // 按版本恢复公共字段，缺省请求键沿用旧应答方式。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;

protected:
  // 为旧版只携带名称的请求保留默认命名空间和空标识。
  SnapPayloadBase() {}
  // 创建发送载荷时同时固定快照身份和请求来源。
  SnapPayloadBase(const AsyncRequestId &id,
                  const cls::rbd::SnapshotNamespace& snap_namespace,
		  const std::string &name)
    : AsyncRequestPayloadBase(id), snap_namespace(snap_namespace),
      snap_name(name) {
  }
};

// 快照创建还需向执行端传递内部创建选项。
struct SnapCreatePayload : public SnapPayloadBase {
  // 未携带标志时不跳过静默，也不忽略静默错误。
  uint64_t flags = 0;

  // 接收旧请求时允许缺省创建标志。
  SnapCreatePayload() {}
  // 发送请求时保留调用方已转换的内部标志。
  SnapCreatePayload(const AsyncRequestId &id,
                    const cls::rbd::SnapshotNamespace &snap_namespace,
		    const std::string &name, uint64_t flags)
    : SnapPayloadBase(id, snap_namespace, name), flags(flags) {
  }

  // 分派到持锁端的快照创建流程。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_SNAP_CREATE;
  }

  // 在公共快照字段后追加内部标志。
  void encode(bufferlist &bl) const override;
  // 单独兼容第五版仅创建操作携带命名空间的布局。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 快照改名用源标识定位原快照，用公共名称字段传递新名。
struct SnapRenamePayload : public SnapPayloadBase {
  // 源快照的数值标识在改名过程中保持不变。
  uint64_t snap_id = 0;

  // 预留接收源标识和目标名的位置。
  SnapRenamePayload() {}
  // 改名请求将目标名称限定在用户快照命名空间。
  SnapRenamePayload(const AsyncRequestId &id,
                    const uint64_t &src_snap_id,
		    const std::string &dst_name)
    : SnapPayloadBase(id, cls::rbd::UserSnapshotNamespace(), dst_name),
      snap_id(src_snap_id) {
  }

  // 选择以源标识查找快照的改名入口。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_SNAP_RENAME;
  }

  // 先写源快照标识，再写目标快照信息。
  void encode(bufferlist &bl) const override;
  // 从公共快照字段之前取出源标识。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 删除快照由命名空间和名称定位，无额外载荷字段。
struct SnapRemovePayload : public SnapPayloadBase {
  // 接收端复用公共快照解码。
  SnapRemovePayload() {}
  // 把待删除快照的完整名称与请求标识绑定。
  SnapRemovePayload(const AsyncRequestId &id,
                    const cls::rbd::SnapshotNamespace& snap_namespace,
		    const std::string &name)
    : SnapPayloadBase(id, snap_namespace, name) {
  }

  // 通知持锁端执行快照删除。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_SNAP_REMOVE;
  }
};

// 将指定快照置于保护状态，沿用公共快照布局。
struct SnapProtectPayload : public SnapPayloadBase {
  // 接收保护请求时由基类恢复快照身份。
  SnapProtectPayload() {}
  // 保存需要开启保护的快照名及其命名空间。
  SnapProtectPayload(const AsyncRequestId &id,
                     const cls::rbd::SnapshotNamespace& snap_namespace,
		     const std::string &name)
    : SnapPayloadBase(id, snap_namespace, name) {
  }

  // 用操作码表达开启保护，无需另传布尔值。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_SNAP_PROTECT;
  }
};

// 解除保护与开启保护共用快照字段，执行入口不同。
struct SnapUnprotectPayload : public SnapPayloadBase {
  // 接收解除保护请求时沿用基类初值。
  SnapUnprotectPayload() {}
  // 指定要解除保护的快照及回传结果所用的请求键。
  SnapUnprotectPayload(const AsyncRequestId &id,
                       const cls::rbd::SnapshotNamespace& snap_namespace,
		       const std::string &name)
    : SnapPayloadBase(id, snap_namespace, name) {
  }

  // 用独立操作码选择解除保护流程。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_SNAP_UNPROTECT;
  }
};

// 重建当前镜像的对象映射，只传递跟踪任务所需的标识。
struct RebuildObjectMapPayload : public AsyncRequestPayloadBase {
  // 等待从公共字段解出重建请求键。
  RebuildObjectMapPayload() {}
  // 用发起端的标识关联重建进度。
  RebuildObjectMapPayload(const AsyncRequestId &id)
    : AsyncRequestPayloadBase(id) {}

  // 由持锁端识别对象映射重建请求。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_REBUILD_OBJECT_MAP;
  }
  // 重建前先检查本地镜像视图是否需要更新。
  bool check_for_refresh() const override {
    return true;
  }
};

// 镜像改名请求通过被监听的头对象确定源镜像。
struct RenamePayload : public AsyncRequestPayloadBase {
  // 只需携带目标镜像名称。
  std::string image_name;

  // 解码旧请求时允许异步标识缺省。
  RenamePayload() {}
  // 将新名称和本次改名请求键一起保存。
  RenamePayload(const AsyncRequestId &id, const std::string _image_name)
    : AsyncRequestPayloadBase(id), image_name(_image_name) {
  }

  // 区分镜像改名和快照改名。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_RENAME;
  }
  // 处理改名前检查镜像元数据是否已过期。
  bool check_for_refresh() const override {
    return true;
  }

  // 新名称后跟异步标识。
  void encode(bufferlist &bl) const;
  // 兼容只发送新名称的旧客户端。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 委托持锁端对选中的特性执行同一方向的变更。
struct UpdateFeaturesPayload : public AsyncRequestPayloadBase {
  // 掩码指定要修改的特性位集合。
  uint64_t features = 0;
  // 为真时启用这些位，为假时禁用。
  bool enabled = false;

  // 解码前不选择任何特性位。
  UpdateFeaturesPayload() {}
  // 保存特性集合及操作方向以便远端重放请求。
  UpdateFeaturesPayload(const AsyncRequestId &id, uint64_t features,
                        bool enabled)
    : AsyncRequestPayloadBase(id), features(features), enabled(enabled) {
  }

  // 将掩码和方向分派给更新特性的入口。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_UPDATE_FEATURES;
  }
  // 计算特性变更前先检查现有镜像状态。
  bool check_for_refresh() const override {
    return true;
  }

  // 按掩码、方向、请求键的顺序发送。
  void encode(bufferlist &bl) const override;
  // 旧版只提供掩码和方向，保留默认请求键。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 迁移请求只传异步标识，迁移参数由镜像状态提供。
struct MigratePayload : public AsyncRequestPayloadBase {
  // 接收端用公共布局恢复迁移请求标识。
  MigratePayload() {}
  // 把迁移任务和后续进度通知关联起来。
  MigratePayload(const AsyncRequestId &id) : AsyncRequestPayloadBase(id) {}

  // 选择远端执行迁移的入口。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_MIGRATE;
  }
  // 开始迁移前检查镜像状态是否需要刷新。
  bool check_for_refresh() const override {
    return true;
  }
};

// 稀疏化请求向执行端指定检查全零区域的粒度。
struct SparsifyPayload : public AsyncRequestPayloadBase {
  // 以字节为单位传递稀疏化粒度。
  uint64_t sparse_size = 0;

  // 接收时由解码器填入发送端指定的粒度。
  SparsifyPayload() {}
  // 绑定稀疏化任务的请求键和检查粒度。
  SparsifyPayload(const AsyncRequestId &id, uint64_t sparse_size)
    : AsyncRequestPayloadBase(id), sparse_size(sparse_size) {
  }

  // 分派到镜像稀疏化操作。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_SPARSIFY;
  }
  // 扫描对象前检查镜像视图是否已过期。
  bool check_for_refresh() const override {
    return true;
  }

  // 在请求标识之后写入字节粒度。
  void encode(bufferlist &bl) const override;
  // 恢复执行端所需的稀疏化粒度。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 通知监听客户端进入静默状态，重复通知可按请求键识别。
struct QuiescePayload : public AsyncRequestPayloadBase {
  // 接收时从公共字段恢复静默请求键。
  QuiescePayload() {}
  // 记录本轮静默标识供后续恢复通知匹配。
  QuiescePayload(const AsyncRequestId &id) : AsyncRequestPayloadBase(id) {}

  // 让接收端准备静默并等待静默回调。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_QUIESCE;
  }
  // 直接通知本地监听者，无需先刷新镜像头。
  bool check_for_refresh() const override {
    return false;
  }
};

// 按原静默请求的标识通知客户端恢复。
struct UnquiescePayload : public AsyncRequestPayloadBase {
  // 接收端等待解出所对应的静默请求键。
  UnquiescePayload() {}
  // 复用进入静默时的标识以找到待恢复的请求。
  UnquiescePayload(const AsyncRequestId &id) : AsyncRequestPayloadBase(id) {}

  // 选择恢复通知入口。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_UNQUIESCE;
  }
  // 恢复只需匹配已有静默状态。
  bool check_for_refresh() const override {
    return false;
  }
};

// 元数据设置与删除共享同一种通知布局。
struct MetadataUpdatePayload : public AsyncRequestPayloadBase {
  // 目标元数据键保留完整名称，包括可能存在的配置前缀。
  std::string key;
  // 缺值表示删除，有值即设置，即使值为空串。
  std::optional<std::string> value;
  // 默认构造时尚未读入可选值。
  MetadataUpdatePayload() {}
  // 同时保存请求键、元数据名称和可选内容。
  MetadataUpdatePayload(const AsyncRequestId &id, std::string key,
                        std::optional<std::string> value)
    : AsyncRequestPayloadBase(id), key(key), value(value) {
  }

  // 设置与删除均交给元数据更新入口。
  NotifyOp get_notify_op() const override {
    return NOTIFY_OP_METADATA_UPDATE;
  }
  // 接收端直接根据可选值选择操作，无需预刷新。
  bool check_for_refresh() const override {
    return false;
  }

  // 按键、可选值、请求标识写入通知。
  void encode(bufferlist &bl) const;
  // 恢复值是否存在的区别，供接收端选择设置或删除。
  void decode(__u8 version, bufferlist::const_iterator &iter);
  void dump(Formatter *f) const;
};

// 默认接收载荷为未知类型，供无法识别操作码时使用。
struct UnknownPayload : public Payload {
  // 用本地哨兵值进入未知操作分支。
  NotifyOp get_notify_op() const override {
    return static_cast<NotifyOp>(-1);
  }
  // 未知操作不会触发镜像刷新。
  bool check_for_refresh() const override {
    return false;
  }

  // 占位载荷禁止作为有效通知发送。
  void encode(bufferlist &bl) const override;
  // 跳过未知正文的职责留给外层消息边界。
  void decode(__u8 version, bufferlist::const_iterator &iter) override;
  void dump(Formatter *f) const override;
};

// 为所有镜像通知统一封装版本、操作码和具体载荷。
struct NotifyMessage {
  // 新接收消息从未知类型开始，匹配到已知编号后再替换。
  NotifyMessage() : payload(new UnknownPayload()) {}
  // 发送时接管调用方新建的具体载荷。
  NotifyMessage(Payload *payload) : payload(payload) {}

  // 独占载荷所有权，若需异步刷新可将其移交刷新回调。
  std::unique_ptr<Payload> payload;

  // 向监听器提供当前操作是否要求检查刷新状态的策略。
  bool check_for_refresh() const;

  // 将完整通知写入 RADOS 通知正文。
  void encode(bufferlist& bl) const;
  // 解码新到的通知，版本或缓冲区错误交给接收端捕获。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
  // 取得与当前具体载荷对应的分派编号。
  NotifyOp get_notify_op() const;

  static std::list<NotifyMessage>  generate_test_instances();
};

// 监听应答只携带本次响应码，异步执行结果另有完成通知。
struct ResponseMessage {
  // 为接收应答准备默认结果。
  ResponseMessage() : result(0) {}
  // 把本次请求的受理或执行结果封装到应答中。
  ResponseMessage(int result_) : result(result_) {}

  // 具体含义由请求协议决定，负值可表示拒绝或操作错误。
  int result;

  // 使用应答自身的版本头写入返回码。
  void encode(bufferlist& bl) const;
  // 从应答缓冲区恢复对端的有符号返回码。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<ResponseMessage> generate_test_instances();
};

std::ostream &operator<<(std::ostream &out,
                         const NotifyOp &op);
std::ostream &operator<<(std::ostream &out,
                         const AsyncRequestId &request);

// 注册组合键、通知与应答的通用编解码入口。
WRITE_CLASS_ENCODER(AsyncRequestId);
WRITE_CLASS_ENCODER(NotifyMessage);
WRITE_CLASS_ENCODER(ResponseMessage);

} // namespace watch_notify
} // namespace librbd


#endif // LIBRBD_WATCH_NOTIFY_TYPES_H
