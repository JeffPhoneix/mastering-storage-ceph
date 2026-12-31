// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/rbd/cls_rbd_types.h"
#include "common/Formatter.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "librbd/WatchNotifyTypes.h"

#include <map>

namespace librbd {
namespace watch_notify {

// 组合请求键没有独立版本头，先写监听身份再写发起端序号。
void AsyncRequestId::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(client_id, bl);
  // 同一监听者发出的多次操作靠序号区分。
  encode(request_id, bl);
}

// 按发送顺序恢复两部分，供请求表按完整键查找。
void AsyncRequestId::decode(bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(client_id, iter);
  decode(request_id, iter);
}

void AsyncRequestId::dump(Formatter *f) const {
  f->open_object_section("client_id");
  client_id.dump(f);
  f->close_section();
  f->dump_unsigned("request_id", request_id);
}

// 获得独占锁后公告当前持锁者，便于接收方识别重复公告。
void AcquiredLockPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(client_id, bl);
}

// 根据通知版本恢复持锁者身份。
void AcquiredLockPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 首版未携带身份，新建载荷保留无效的默认客户端标识。
  if (version >= 2) {
    decode(client_id, iter);
  }
}

void AcquiredLockPayload::dump(Formatter *f) const {
  f->open_object_section("client_id");
  client_id.dump(f);
  f->close_section();
}

// 释放锁时写出原持锁者，接收端可与当前记录核对。
void ReleasedLockPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(client_id, bl);
}

// 读取释放公告时兼容没有身份字段的旧客户端。
void ReleasedLockPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 从第二版起才能判断释放者是否与已知持锁者一致。
  if (version >= 2) {
    decode(client_id, iter);
  }
}

void ReleasedLockPayload::dump(Formatter *f) const {
  f->open_object_section("client_id");
  client_id.dump(f);
  f->close_section();
}

// 让锁请求先标明请求方，再传给持锁端策略所需的强制选项。
void RequestLockPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(client_id, bl);
  // 强制选项仅表达请求意图，是否释放由持锁者决定。
  encode(force, bl);
}

// 分别检查让锁请求的两个扩展字段，避免读取旧消息末尾之外的数据。
void RequestLockPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 第二版起可据请求方标识过滤本端发出的广播。
  if (version >= 2) {
    decode(client_id, iter);
  }
  // 第三版才携带强制选项，更早的请求沿用普通让锁策略。
  if (version >= 3) {
    decode(force, iter);
  }
}

void RequestLockPayload::dump(Formatter *f) const {
  f->open_object_section("client_id");
  client_id.dump(f);
  f->close_section();
  f->dump_bool("force", force);
}

// 头更新只发送外层操作码，新头内容由接收端另行刷新。
void HeaderUpdatePayload::encode(bufferlist &bl) const {
}

// 有操作码的头更新没有附加字段，旧式空通知由监听器直接识别。
void HeaderUpdatePayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void HeaderUpdatePayload::dump(Formatter *f) const {
}

// 只需请求键的操作和后续通知共用这段编码。
void AsyncRequestPayloadBase::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(async_request_id, bl);
}

// 从当前位置读出完整请求键，具体位置由派生载荷布局决定。
void AsyncRequestPayloadBase::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(async_request_id, iter);
}

void AsyncRequestPayloadBase::dump(Formatter *f) const {
  f->open_object_section("async_request_id");
  async_request_id.dump(f);
  f->close_section();
}

// 进度通知在请求标识之后附上当前进度和总工作量。
void AsyncProgressPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  // 沿用发起端的键，以便进度到达时找到原等待项。
  AsyncRequestPayloadBase::encode(bl);
  // 先写当前进度，再写同单位的总量。
  encode(offset, bl);
  encode(total, bl);
}

// 按原请求键恢复进度，接收端只更新仍在等待的请求。
void AsyncProgressPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  AsyncRequestPayloadBase::decode(version, iter);
  // 两个计数原样交给进度接口，这里不换算百分比。
  decode(offset, iter);
  decode(total, iter);
}

void AsyncProgressPayload::dump(Formatter *f) const {
  AsyncRequestPayloadBase::dump(f);
  f->dump_unsigned("offset", offset);
  f->dump_unsigned("total", total);
}

// 异步执行结束后单独发送完成消息，区别于最初的受理应答。
void AsyncCompletePayload::encode(bufferlist &bl) const {
  using ceph::encode;
  AsyncRequestPayloadBase::encode(bl);
  // 保留有符号的操作返回码，使失败也能沿完成路径交付。
  encode(result, bl);
}

// 恢复请求键和最终结果，供监听器移除等待项并完成回调。
void AsyncCompletePayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  AsyncRequestPayloadBase::decode(version, iter);
  // 超时路径若已取走回调，监听器会忽略这个迟到的结果。
  decode(result, iter);
}

void AsyncCompletePayload::dump(Formatter *f) const {
  AsyncRequestPayloadBase::dump(f);
  f->dump_int("result", result);
}

// 调整容量沿用先写目标字节数、再写请求键的历史顺序。
void ResizePayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(size, bl);
  AsyncRequestPayloadBase::encode(bl);
  // 把后引入的缩容许可放在旧字段之后。
  encode(allow_shrink, bl);
}

// 先解析各版共有的容量和请求标识。
void ResizePayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(size, iter);
  AsyncRequestPayloadBase::decode(version, iter);

  // 第四版以前无此字段，保留新建载荷默认允许缩容的行为。
  if (version >= 4) {
    decode(allow_shrink, iter);
  }
}

void ResizePayload::dump(Formatter *f) const {
  AsyncRequestPayloadBase::dump(f);
  f->dump_unsigned("size", size);
  f->dump_bool("allow_shrink", allow_shrink);
}

// 快照公共布局以名称开头，不能直接把异步基类放在最前面。
void SnapPayloadBase::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(snap_name, bl);
  // 命名空间用于区分同名快照，后面再跟踪这次操作的请求键。
  encode(snap_namespace, bl);
  encode(async_request_id, bl);
}

// 按快照协议演进顺序恢复各操作共有的字段。
void SnapPayloadBase::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(snap_name, iter);
  // 第六版起所有快照操作都在名称后携带命名空间。
  if (version >= 6) {
    decode(snap_namespace, iter);
  }
  // 第七版起带请求键，旧请求保留空键并由操作结束时直接应答。
  if (version >= 7) {
    decode(async_request_id, iter);
  }
}

void SnapPayloadBase::dump(Formatter *f) const {
  AsyncRequestPayloadBase::dump(f);
  f->dump_string("snap_name", snap_name);
  snap_namespace.dump(f);
}

// 创建快照在公共字段之后写出执行端所需的内部标志。
void SnapCreatePayload::encode(bufferlist &bl) const {
  using ceph::encode;
  // 公共部分已经包含命名空间和请求键。
  SnapPayloadBase::encode(bl);
  encode(flags, bl);
}

// 创建请求需兼容命名空间尚未成为公共字段时的布局。
void SnapCreatePayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 先消费该版本所有快照操作共享的字段。
  SnapPayloadBase::decode(version, iter);
  // 只有第五版在创建专属部分写命名空间，第六版起基类已读过。
  if (version == 5) {
    decode(snap_namespace, iter);
  }
  // 第七版才追加创建标志，早期请求沿用零标志。
  if (version >= 7) {
    decode(flags, iter);
  }
}

void SnapCreatePayload::dump(Formatter *f) const {
  SnapPayloadBase::dump(f);
  f->dump_unsigned("flags", flags);
}

// 改名时先写源快照标识，再用公共名称字段携带新名。
void SnapRenamePayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(snap_id, bl);
  // 公共部分还记录目标名称所属的用户快照命名空间。
  SnapPayloadBase::encode(bl);
}

// 先定位源快照，再按对应协议版本恢复改名目标。
void SnapRenamePayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(snap_id, iter);
  // 按公共布局读取目标名称和已有的扩展字段。
  SnapPayloadBase::decode(version, iter);
}

void SnapRenamePayload::dump(Formatter *f) const {
  SnapPayloadBase::dump(f);
  f->dump_unsigned("src_snap_id", snap_id);
}

// 镜像改名只写目标名称和请求键，源镜像由监听对象确定。
void RenamePayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(image_name, bl);
  encode(async_request_id, bl);
}

// 先读所有版本共有的目标名称。
void RenamePayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(image_name, iter);
  // 第七版以前没有改名请求键，接收端通过原通知应答结果。
  if (version >= 7) {
    decode(async_request_id, iter);
  }
}

void RenamePayload::dump(Formatter *f) const {
  AsyncRequestPayloadBase::dump(f);
  f->dump_string("image_name", image_name);
}

// 更新特性时同时传递修改范围和启用方向。
void UpdateFeaturesPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(features, bl);
  // 掩码无法区分开启与关闭，方向紧跟在掩码后。
  encode(enabled, bl);
  // 新增请求键放在原有字段之后以兼容旧布局。
  encode(async_request_id, bl);
}

// 恢复需要变更的特性位及其共同的操作方向。
void UpdateFeaturesPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(features, iter);
  decode(enabled, iter);
  // 只有第七版及以后的特性请求才能从尾部读取异步标识。
  if (version >= 7) {
    decode(async_request_id, iter);
  }
}

void UpdateFeaturesPayload::dump(Formatter *f) const {
  AsyncRequestPayloadBase::dump(f);
  f->dump_unsigned("features", features);
  f->dump_bool("enabled", enabled);
}

// 稀疏化在异步标识之后传递检查零区间的字节粒度。
void SparsifyPayload::encode(bufferlist &bl) const {
  using ceph::encode;
  AsyncRequestPayloadBase::encode(bl);
  encode(sparse_size, bl);
}

// 先恢复进度和结果所用的键，再读取远端指定的粒度。
void SparsifyPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  AsyncRequestPayloadBase::decode(version, iter);
  decode(sparse_size, iter);
}

void SparsifyPayload::dump(Formatter *f) const {
  AsyncRequestPayloadBase::dump(f);
  f->dump_unsigned("sparse_size", sparse_size);
}

// 元数据更新用可选值的存在性区分设置和删除。
void MetadataUpdatePayload::encode(bufferlist &bl) const {
  using ceph::encode;
  encode(key, bl);
  // 保留存在标志，设置空字符串也必须编码为有值。
  encode(value, bl);
  // 末尾的请求键用来关联远端操作结果。
  encode(async_request_id, bl);
}

// 恢复元数据键和值，供监听器选择设置或删除入口。
void MetadataUpdatePayload::decode(__u8 version, bufferlist::const_iterator &iter) {
  using ceph::decode;
  decode(key, iter);
  // 缺值时接收方走删除分支，不把它转为空字符串。
  decode(value, iter);
  // 只在协议包含请求标识时从尾部读取。
  if (version >= 7) {
    decode(async_request_id, iter);
  }
}

void MetadataUpdatePayload::dump(Formatter *f) const {
  AsyncRequestPayloadBase::dump(f);
  f->dump_string("key", key);
  f->dump_string("value", *value);
}

// 未知载荷只用于接收，尝试发送会直接终止。
void UnknownPayload::encode(bufferlist &bl) const {
  ceph_abort();
}

// 不猜测未知操作的字段布局，由消息结束检查越过剩余正文。
void UnknownPayload::decode(__u8 version, bufferlist::const_iterator &iter) {
}

void UnknownPayload::dump(Formatter *f) const {
}

// 把刷新检查策略交给具体操作，镜像是否过期由监听器另行判断。
bool NotifyMessage::check_for_refresh() const {
  return payload->check_for_refresh();
}

// 把操作码和正文封装在同一条带版本和长度的通知中。
void NotifyMessage::encode(bufferlist& bl) const {
  // 写入第七版布局，并声明最低兼容版本为第一版。
  ENCODE_START(7, 1, bl);
  // 固定使用 32 位操作码，使接收方能先选类型再读正文。
  encode(static_cast<uint32_t>(payload->get_notify_op()), bl);
  // 按载荷自己的字段顺序追加正文。
  payload->encode(bl);
  // 回填消息长度，便于旧端跳过无法解释的尾部字段。
  ENCODE_FINISH(bl);
}

// 从新建消息解出具体载荷，缓冲区错误向上传给监听器。
void NotifyMessage::decode(bufferlist::const_iterator& iter) {
  // 检查兼容版本并取得消息结束位置，实际发送版本留给载荷判断。
  DECODE_START(1, iter);

  uint32_t notify_op;
  // 先读取固定宽度的编号，避免按错误的派生类型消费字段。
  decode(notify_op, iter);

  // select the correct payload variant based upon the encoded op
  // 已知编号替换占位载荷，未匹配时保留新消息自带的未知载荷。
  switch (notify_op) {
  // 获得锁的公告可更新本地记录的持锁者。
  case NOTIFY_OP_ACQUIRED_LOCK:
    payload.reset(new AcquiredLockPayload());
    break;
  // 释放公告需要核对旧持锁者，避免误清新记录。
  case NOTIFY_OP_RELEASED_LOCK:
    payload.reset(new ReleasedLockPayload());
    break;
  // 请求让锁时需要读取请求方和可能存在的强制选项。
  case NOTIFY_OP_REQUEST_LOCK:
    payload.reset(new RequestLockPayload());
    break;
  // 头更新无需读取新的镜像元数据内容。
  case NOTIFY_OP_HEADER_UPDATE:
    payload.reset(new HeaderUpdatePayload());
    break;
  // 进度消息保留等待项，只更新计数和超时。
  case NOTIFY_OP_ASYNC_PROGRESS:
    payload.reset(new AsyncProgressPayload());
    break;
  // 完成消息携带最终结果，供发起方取走等待回调。
  case NOTIFY_OP_ASYNC_COMPLETE:
    payload.reset(new AsyncCompletePayload());
    break;
  // 扁平化只需公共请求标识。
  case NOTIFY_OP_FLATTEN:
    payload.reset(new FlattenPayload());
    break;
  // 调整容量还要恢复目标大小和缩容约束。
  case NOTIFY_OP_RESIZE:
    payload.reset(new ResizePayload());
    break;
  // 创建快照有独立的版本兼容分支和创建标志。
  case NOTIFY_OP_SNAP_CREATE:
    payload.reset(new SnapCreatePayload());
    break;
  // 删除快照只使用公共快照身份和请求标识。
  case NOTIFY_OP_SNAP_REMOVE:
    payload.reset(new SnapRemovePayload());
    break;
  // 快照改名从公共名称之前读取源标识。
  case NOTIFY_OP_SNAP_RENAME:
    payload.reset(new SnapRenamePayload());
    break;
  // 开启保护和解除保护共用字段，靠具体类型选择操作。
  case NOTIFY_OP_SNAP_PROTECT:
    payload.reset(new SnapProtectPayload());
    break;
  // 解除保护必须保留与开启保护不同的操作码。
  case NOTIFY_OP_SNAP_UNPROTECT:
    payload.reset(new SnapUnprotectPayload());
    break;
  // 重建对象映射由被监听镜像确定范围。
  case NOTIFY_OP_REBUILD_OBJECT_MAP:
    payload.reset(new RebuildObjectMapPayload());
    break;
  // 镜像改名使用目标镜像名，不套用快照改名布局。
  case NOTIFY_OP_RENAME:
    payload.reset(new RenamePayload());
    break;
  // 特性变更同时需要掩码和启用方向。
  case NOTIFY_OP_UPDATE_FEATURES:
    payload.reset(new UpdateFeaturesPayload());
    break;
  // 迁移任务使用公共请求标识关联远端执行。
  case NOTIFY_OP_MIGRATE:
    payload.reset(new MigratePayload());
    break;
  // 稀疏化需要额外读取零区间检查粒度。
  case NOTIFY_OP_SPARSIFY:
    payload.reset(new SparsifyPayload());
    break;
  // 静默请求的键用于识别重复通知。
  case NOTIFY_OP_QUIESCE:
    payload.reset(new QuiescePayload());
    break;
  // 恢复通知用相同的键匹配此前的静默请求。
  case NOTIFY_OP_UNQUIESCE:
    payload.reset(new UnquiescePayload());
    break;
  // 元数据更新由正文中可选值的存在性决定操作方向。
  case NOTIFY_OP_METADATA_UPDATE:
    payload.reset(new MetadataUpdatePayload());
    break;
  }

  // 传递发送端的实际版本，缺失字段保留新建载荷的默认值。
  payload->decode(struct_v, iter);
  // 检查有无越界并跳过未读取的扩展字段或未知载荷。
  DECODE_FINISH(iter);
}

void NotifyMessage::dump(Formatter *f) const {
  payload->dump(f);
}

// 从当前载荷取操作码，未知类型返回本地哨兵值。
NotifyOp NotifyMessage::get_notify_op() const {
  return payload->get_notify_op();
}

std::list<NotifyMessage> NotifyMessage::generate_test_instances() {
  std::list<NotifyMessage> o;
  o.push_back(NotifyMessage(new AcquiredLockPayload(ClientId(1, 2))));
  o.push_back(NotifyMessage(new ReleasedLockPayload(ClientId(1, 2))));
  o.push_back(NotifyMessage(new RequestLockPayload(ClientId(1, 2), true)));
  o.push_back(NotifyMessage(new HeaderUpdatePayload()));
  o.push_back(NotifyMessage(new AsyncProgressPayload(AsyncRequestId(ClientId(0, 1), 2), 3, 4)));
  o.push_back(NotifyMessage(new AsyncCompletePayload(AsyncRequestId(ClientId(0, 1), 2), 3)));
  o.push_back(NotifyMessage(new FlattenPayload(AsyncRequestId(ClientId(0, 1), 2))));
  o.push_back(NotifyMessage(new ResizePayload(AsyncRequestId(ClientId(0, 1), 2), 123, true)));
  o.push_back(NotifyMessage(new SnapCreatePayload(AsyncRequestId(ClientId(0, 1), 2),
						  cls::rbd::UserSnapshotNamespace(),
						  "foo", 1)));
  o.push_back(NotifyMessage(new SnapRemovePayload(AsyncRequestId(ClientId(0, 1), 2),
						  cls::rbd::UserSnapshotNamespace(), "foo")));
  o.push_back(NotifyMessage(new SnapProtectPayload(AsyncRequestId(ClientId(0, 1), 2),
						   cls::rbd::UserSnapshotNamespace(), "foo")));
  o.push_back(NotifyMessage(new SnapUnprotectPayload(AsyncRequestId(ClientId(0, 1), 2),
						     cls::rbd::UserSnapshotNamespace(), "foo")));
  o.push_back(NotifyMessage(new RebuildObjectMapPayload(AsyncRequestId(ClientId(0, 1), 2))));
  o.push_back(NotifyMessage(new RenamePayload(AsyncRequestId(ClientId(0, 1), 2), "foo")));
  o.push_back(NotifyMessage(new UpdateFeaturesPayload(AsyncRequestId(ClientId(0, 1), 2),
						      1, true)));
  o.push_back(NotifyMessage(new MigratePayload(AsyncRequestId(ClientId(0, 1), 2))));
  o.push_back(NotifyMessage(new SparsifyPayload(AsyncRequestId(ClientId(0, 1), 2), 1)));
  o.push_back(NotifyMessage(new QuiescePayload(AsyncRequestId(ClientId(0, 1), 2))));
  o.push_back(NotifyMessage(new UnquiescePayload(AsyncRequestId(ClientId(0, 1), 2))));
  o.push_back(NotifyMessage(new MetadataUpdatePayload(AsyncRequestId(ClientId(0, 1), 2),
						      "foo", std::optional<std::string>{"xyz"})));
  return o;
}

// 应答单独使用第一版封装，不随通知正文的版本演进。
void ResponseMessage::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 异步请求可在受理时应答，旧式同步请求在这里返回执行结果。
  encode(result, bl);
  ENCODE_FINISH(bl);
}

// 按应答自己的版本和长度边界读取返回码。
void ResponseMessage::decode(bufferlist::const_iterator& iter) {
  DECODE_START(1, iter);
  // 保留负错误码供通知发起方判断失败原因。
  decode(result, iter);
  // 越过兼容扩展字段并检查解码位置。
  DECODE_FINISH(iter);
}

void ResponseMessage::dump(Formatter *f) const {
  f->dump_int("result", result);
}

std::list<ResponseMessage> ResponseMessage::generate_test_instances() {
  std::list<ResponseMessage> o;
  o.push_back(ResponseMessage(1));
  return o;
}

std::ostream &operator<<(std::ostream &out,
                         const librbd::watch_notify::NotifyOp &op) {
  using namespace librbd::watch_notify;

  switch (op) {
  case NOTIFY_OP_ACQUIRED_LOCK:
    out << "AcquiredLock";
    break;
  case NOTIFY_OP_RELEASED_LOCK:
    out << "ReleasedLock";
    break;
  case NOTIFY_OP_REQUEST_LOCK:
    out << "RequestLock";
    break;
  case NOTIFY_OP_HEADER_UPDATE:
    out << "HeaderUpdate";
    break;
  case NOTIFY_OP_ASYNC_PROGRESS:
    out << "AsyncProgress";
    break;
  case NOTIFY_OP_ASYNC_COMPLETE:
    out << "AsyncComplete";
    break;
  case NOTIFY_OP_FLATTEN:
    out << "Flatten";
    break;
  case NOTIFY_OP_RESIZE:
    out << "Resize";
    break;
  case NOTIFY_OP_SNAP_CREATE:
    out << "SnapCreate";
    break;
  case NOTIFY_OP_SNAP_REMOVE:
    out << "SnapRemove";
    break;
  case NOTIFY_OP_SNAP_RENAME:
    out << "SnapRename";
    break;
  case NOTIFY_OP_SNAP_PROTECT:
    out << "SnapProtect";
    break;
  case NOTIFY_OP_SNAP_UNPROTECT:
    out << "SnapUnprotect";
    break;
  case NOTIFY_OP_REBUILD_OBJECT_MAP:
    out << "RebuildObjectMap";
    break;
  case NOTIFY_OP_RENAME:
    out << "Rename";
    break;
  case NOTIFY_OP_UPDATE_FEATURES:
    out << "UpdateFeatures";
    break;
  case NOTIFY_OP_MIGRATE:
    out << "Migrate";
    break;
  case NOTIFY_OP_SPARSIFY:
    out << "Sparsify";
    break;
  case NOTIFY_OP_QUIESCE:
    out << "Quiesce";
    break;
  case NOTIFY_OP_UNQUIESCE:
    out << "Unquiesce";
    break;
  case NOTIFY_OP_METADATA_UPDATE:
    out << "MetadataUpdate";
    break;
  default:
    out << "Unknown (" << static_cast<uint32_t>(op) << ")";
    break;
  }
  return out;
}

std::ostream &operator<<(std::ostream &out,
                         const librbd::watch_notify::AsyncRequestId &request) {
  out << "[" << request.client_id.gid << "," << request.client_id.handle << ","
      << request.request_id << "]";
  return out;
}
} // namespace watch_notify
} // namespace librbd
