// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/Types.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "include/types.h"
#include "common/Formatter.h"

namespace librbd {
namespace journal {

using ceph::encode;
using ceph::decode;

namespace {

// 事件和客户端共用访问器，从实际负载类型取得对应的协议枚举。
template <typename E>
class GetTypeVisitor {
public:
  // 只取类型常量，无需检查对象内容或变体下标。
  template <typename T>
  inline E operator()(const T&) const {
    return T::TYPE;
  }
};

// 将协议类型和具体负载连续写入同一个版本段。
class EncodeVisitor {
public:
  // 借用外层已写好版本头的缓冲区。
  explicit EncodeVisitor(bufferlist &bl) : m_bl(bl) {
  }

  // 由当前变体决定写入的类型号及其字段布局。
  template <typename T>
  inline void operator()(const T& t) const {
    // 类型号固定占四字节，避免依赖枚举在内存中的宽度。
    encode(static_cast<uint32_t>(T::TYPE), m_bl);
    // 紧接类型号追加该角色或事件独有的字段。
    t.encode(m_bl);
  }
private:
  // 引用外层输出，使段长度包含本次访问写入的全部内容。
  bufferlist &m_bl;
};

// 读端先按类型号建立变体，再通过访问器解析相应负载。
class DecodeVisitor {
public:
  // 记录外层版本及已越过类型号的读取位置。
  DecodeVisitor(__u8 version, bufferlist::const_iterator &iter)
    : m_version(version), m_iter(iter) {
  }

  // 将实际记录版本交给具体类型选择兼容分支。
  template <typename T>
  inline void operator()(T& t) const {
    t.decode(m_version, m_iter);
  }
private:
  // 负载与外层共用版本号，无需逐字段另写版本。
  __u8 m_version;
  // 引用原游标，让外层能检查负载是否越过段尾。
  bufferlist::const_iterator &m_iter;
};

class DumpVisitor {
public:
  explicit DumpVisitor(Formatter *formatter, const std::string &key)
    : m_formatter(formatter), m_key(key) {}

  template <typename T>
  inline void operator()(const T& t) const {
    auto type = T::TYPE;
    m_formatter->dump_string(m_key.c_str(), stringify(type));
    t.dump(m_formatter);
  }
private:
  ceph::Formatter *m_formatter;
  std::string m_key;
};

} // anonymous namespace

// 丢弃事件保留旧布尔位，并在末尾添加精确字节粒度。
void AioDiscardEvent::encode(bufferlist& bl) const {
  using ceph::encode;
  // 先记录镜像范围，使旧读端仍能取出起点和长度。
  encode(offset, bl);
  encode(length, bl);
  // 旧格式只能表达是否跳过部分丢弃，将非零粒度折算为真。
  bool skip_partial_discard = (discard_granularity_bytes > 0);
  encode(skip_partial_discard, bl);
  // 新版回放使用真实粒度，不必从布尔值估算。
  encode(discard_granularity_bytes, bl);
}

// 按事件版本把三种历史表示统一成字节粒度。
void AioDiscardEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 所有版本都先给出偏移和长度。
  decode(offset, it);
  decode(length, it);

  // 第四版以前没有跳过标志，默认允许部分丢弃。
  bool skip_partial_discard = false;
  // 第五版也保留该字节，需先消费它才能对齐后面的粒度。
  if (version >= 4) {
    decode(skip_partial_discard, it);
  }

  // 从第五版起直接使用记录中的精确值。
  if (version >= 5) {
    decode(discard_granularity_bytes, it);
  } else {
    // 只有旧格式的真值需要模拟按整个对象丢弃。
    if (skip_partial_discard) {
      // use a size larger than the maximum object size which will
      // truncated down to object size during IO processing
      // 用足够大的粒度交给后续对象层按实际对象大小截断。
      discard_granularity_bytes = std::numeric_limits<uint32_t>::max();
    } else {
      // 旧标志为假或根本不存在时，不增加粒度限制。
      discard_granularity_bytes = 0;
    }
  }
}

void AioDiscardEvent::dump(Formatter *f) const {
  f->dump_unsigned("offset", offset);
  f->dump_unsigned("length", length);
  f->dump_unsigned("discard_granularity_bytes", discard_granularity_bytes);
}

// 普通写分片在公共预算外为两个八字节范围字段留出空间。
uint32_t AioWriteEvent::get_fixed_size() {
  return EventEntry::get_fixed_size() + 16 /* offset, length */;
}

// 把写入范围和该分片实际数据作为一个负载保存。
void AioWriteEvent::encode(bufferlist& bl) const {
  using ceph::encode;
  // 先写镜像坐标，回放时可直接定位这一片。
  encode(offset, bl);
  encode(length, bl);
  // 缓冲区编码自带长度，随后才是写入内容。
  encode(data, bl);
}

// 恢复独立写分片，解码本身不向镜像发起写入。
void AioWriteEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 依次读取起点和声明的写入长度。
  decode(offset, it);
  decode(length, it);
  // 按缓冲区自身的编码取出数据，此处不额外比较两个长度。
  decode(data, it);
}

void AioWriteEvent::dump(Formatter *f) const {
  f->dump_unsigned("offset", offset);
  f->dump_unsigned("length", length);
}

// 将模式写的完整覆盖区间和单个重复单元分开存储。
void AioWriteSameEvent::encode(bufferlist& bl) const {
  using ceph::encode;
  // 范围描述最终要填满的字节区间。
  encode(offset, bl);
  encode(length, bl);
  // 只保存重复单元，以免按目标长度展开数据。
  encode(data, bl);
}

// 还原模式写时保留覆盖长度与模式长度的区别。
void AioWriteSameEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 读出目标区间后，剩余缓冲区给出重复单元。
  decode(offset, it);
  decode(length, it);
  decode(data, it);
}

void AioWriteSameEvent::dump(Formatter *f) const {
  f->dump_unsigned("offset", offset);
  f->dump_unsigned("length", length);
}

// 比较写按公共预算再预留三十二字节，追加方将余量平分给两份数据。
uint32_t AioCompareAndWriteEvent::get_fixed_size() {
  return EventEntry::get_fixed_size() + 32 /* offset, length */;
}

// 比较内容和替换内容共用同一个分片范围。
void AioCompareAndWriteEvent::encode(bufferlist& bl) const {
  using ceph::encode;
  // 偏移和长度只记录一次，两段数据按同一范围解释。
  encode(offset, bl);
  encode(length, bl);
  // 先写比较条件，再写满足条件后使用的新内容。
  encode(cmp_data, bl);
  encode(write_data, bl);
}

// 回放需要同时恢复比较条件和写入结果。
void AioCompareAndWriteEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 先取共用范围，再按原顺序分别读取两份内容。
  decode(offset, it);
  decode(length, it);
  // 第一段用于校验，不能将它当成要写入的新值。
  decode(cmp_data, it);
  decode(write_data, it);
}

void AioCompareAndWriteEvent::dump(Formatter *f) const {
  f->dump_unsigned("offset", offset);
  f->dump_unsigned("length", length);
}

// 刷新由类型号及其所在顺序表达，无额外字段。
void AioFlushEvent::encode(bufferlist& bl) const {
}

// 刷新没有负载可读，实际刷新由回放器发起。
void AioFlushEvent::decode(__u8 version, bufferlist::const_iterator& it) {
}

void AioFlushEvent::dump(Formatter *f) const {
}

// 所有管理操作以操作编号开头，供结束记录配对。
void OpEventBase::encode(bufferlist& bl) const {
  using ceph::encode;
  encode(op_tid, bl);
}

// 先恢复管理操作的查找键，再交给派生类读取其参数。
void OpEventBase::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  decode(op_tid, it);
}

void OpEventBase::dump(Formatter *f) const {
  f->dump_unsigned("op_tid", op_tid);
}

// 现有结束记录格式在结果码前连续保存两份操作编号。
void OpFinishEvent::encode(bufferlist& bl) const {
  // 基类写入第一份公共编号。
  OpEventBase::encode(bl);
  using ceph::encode;
  // 保留第二份编号的位置，使现有读端能在其后读到返回码。
  encode(op_tid, bl);
  encode(r, bl);
}

// 按历史布局依次读取两份编号和原操作结果。
void OpFinishEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  // 消费公共前缀里的第一份编号。
  OpEventBase::decode(version, it);
  using ceph::decode;
  // 第二次读取会覆盖同一字段，这里不校验两份编号是否一致。
  decode(op_tid, it);
  // 记录中的返回码供回放按操作类型处理失败。
  decode(r, it);
}

void OpFinishEvent::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_unsigned("op_tid", op_tid);
  f->dump_int("result", r);
}

// 快照公共格式按操作、名称、命名空间排列。
void SnapEventBase::encode(bufferlist& bl) const {
  using ceph::encode;
  // 先写配对编号，再保留旧版约定的快照名位置。
  OpEventBase::encode(bl);
  encode(snap_name, bl);
  // 命名空间追加在名称之后，避免改变已有字段的偏移。
  encode(snap_namespace, bl);
}

// 公共解码保留旧快照事件的无命名空间布局。
void SnapEventBase::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 所有快照版本先读取操作编号和名称。
  OpEventBase::decode(version, it);
  using ceph::decode;
  decode(snap_name, it);
  // 从第四版起各类快照操作共用命名空间字段。
  if (version >= 4) {
    decode(snap_namespace, it);
  }
}

void SnapEventBase::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_string("snap_name", snap_name);
  snap_namespace.dump(f);
}

// 当前创建事件的全部字段已经包含在快照公共格式内。
void SnapCreateEvent::encode(bufferlist &bl) const {
  SnapEventBase::encode(bl);
}

// 第三版只有创建事件额外保存了命名空间。
void SnapCreateEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 先按公共规则取回编号和名称，第四版起还会读出命名空间。
  SnapEventBase::decode(version, it);
  // 只在第三版补读一次，避免新版重复消费后续字段。
  if (version == 3) {
    decode(snap_namespace, it);
  }
}

void SnapCreateEvent::dump(Formatter *f) const {
  SnapEventBase::dump(f);
}

// 数量上限属于整个镜像，在操作编号后直接记录上限。
void SnapLimitEvent::encode(bufferlist &bl) const {
  OpEventBase::encode(bl);
  using ceph::encode;
  // 上限按快照个数编码，不包含快照名称。
  encode(limit, bl);
}

// 先恢复配对编号，再读取要设置的绝对上限。
void SnapLimitEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  OpEventBase::decode(version, it);
  using ceph::decode;
  decode(limit, it);
}

void SnapLimitEvent::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_unsigned("limit", limit);
}

// 改名保留旧版目标名和源编号的位置，再追加源名称。
void SnapRenameEvent::encode(bufferlist& bl) const {
  // 写出与改名结束事件配对的操作编号。
  OpEventBase::encode(bl);
  using ceph::encode;
  // 目标名排在源编号之前，顺序与构造函数参数不同。
  encode(dst_snap_name, bl);
  encode(snap_id, bl);
  // 追加原名称，供对端缺少编号映射时查找。
  encode(src_snap_name, bl);
}

// 兼容只含目标名和源编号的第一版改名记录。
void SnapRenameEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 先取操作编号及历代共有的两个改名字段。
  OpEventBase::decode(version, it);
  decode(dst_snap_name, it);
  decode(snap_id, it);
  // 第二版才有源名称，旧版不能继续向后读取。
  if (version >= 2) {
    decode(src_snap_name, it);
  }
}

void SnapRenameEvent::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_unsigned("src_snap_id", snap_id);
  f->dump_string("src_snap_name", src_snap_name);
  f->dump_string("dest_snap_name", dst_snap_name);
}

// 镜像身份由日志确定，改名只记录配对编号和目标名。
void RenameEvent::encode(bufferlist& bl) const {
  OpEventBase::encode(bl);
  using ceph::encode;
  encode(image_name, bl);
}

// 恢复原操作编号及回放后要使用的镜像名。
void RenameEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  OpEventBase::decode(version, it);
  using ceph::decode;
  decode(image_name, it);
}

void RenameEvent::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_string("image_name", image_name);
}

// 在操作编号后保存调整完成时应达到的总字节数。
void ResizeEvent::encode(bufferlist& bl) const {
  OpEventBase::encode(bl);
  using ceph::encode;
  encode(size, bl);
}

// 读回绝对容量，回放无需据原容量计算增减量。
void ResizeEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  OpEventBase::decode(version, it);
  using ceph::decode;
  decode(size, it);
}

void ResizeEvent::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_unsigned("size", size);
}

// 升降主事件只写外层类型，标签负责记录属主变化。
void DemotePromoteEvent::encode(bufferlist& bl) const {
}

// 标记没有待解析的方向参数，游标停在负载起点。
void DemotePromoteEvent::decode(__u8 version, bufferlist::const_iterator& it) {
}

void DemotePromoteEvent::dump(Formatter *f) const {
}

// 同一组特性位可以开启或关闭，必须同时记录修改方向。
void UpdateFeaturesEvent::encode(bufferlist& bl) const {
  // 先保存与结束记录配对的操作编号。
  OpEventBase::encode(bl);
  using ceph::encode;
  // 掩码只指明涉及哪些位，后面的开关决定置位还是清位。
  encode(features, bl);
  encode(enabled, bl);
}

// 按操作编号、位掩码、开关恢复这次特性变更。
void UpdateFeaturesEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  OpEventBase::decode(version, it);
  using ceph::decode;
  // 即使掩码为零也要读完方向字段。
  decode(features, it);
  decode(enabled, it);
}

void UpdateFeaturesEvent::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_unsigned("features", features);
  f->dump_bool("enabled", enabled);
}

// 设置操作在配对编号后同时保存键和值。
void MetadataSetEvent::encode(bufferlist& bl) const {
  OpEventBase::encode(bl);
  using ceph::encode;
  // 键和值分开编码，以便区分空值和没有值的删除操作。
  encode(key, bl);
  encode(value, bl);
}

// 按原顺序还原操作编号及要写入的元数据。
void MetadataSetEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  OpEventBase::decode(version, it);
  using ceph::decode;
  // 读出键后继续读取值，即使该值是空字符串。
  decode(key, it);
  decode(value, it);
}

void MetadataSetEvent::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_string("key", key);
  f->dump_string("value", value);
}

// 删除操作只记录配对编号和目标键，不保存被删除的内容。
void MetadataRemoveEvent::encode(bufferlist& bl) const {
  OpEventBase::encode(bl);
  using ceph::encode;
  encode(key, bl);
}

// 读完编号和键就到达删除事件的负载末尾。
void MetadataRemoveEvent::decode(__u8 version, bufferlist::const_iterator& it) {
  OpEventBase::decode(version, it);
  using ceph::decode;
  decode(key, it);
}

void MetadataRemoveEvent::dump(Formatter *f) const {
  OpEventBase::dump(f);
  f->dump_string("key", key);
}

// 未知占位对象无法重建原始事件，禁止编码成看似有效的记录。
void UnknownEvent::encode(bufferlist& bl) const {
  ceph_abort();
}

// 未知负载由外层按长度跳过，此处不猜测字段布局。
void UnknownEvent::decode(__u8 version, bufferlist::const_iterator& it) {
}

void UnknownEvent::dump(Formatter *f) const {
}

// 返回协议类型，供镜像预处理识别需要转换快照编号的事件。
EventType EventEntry::get_event_type() const {
  return std::visit(GetTypeVisitor<EventType>(), event);
}

// 将操作和时间分别封装，使事件段长度只覆盖类型和负载。
void EventEntry::encode(bufferlist& bl) const {
  // 第五版写入精确丢弃粒度，段头声明最低兼容版本为一。
  ENCODE_START(5, 1, bl);
  // 实际变体决定四字节类型号及紧随其后的操作参数。
  std::visit(EncodeVisitor(bl), event);
  // 先回填事件段长度，时间段从该边界之后开始。
  ENCODE_FINISH(bl);
  // 时间单独编码，供镜像端计算延迟回放时间。
  encode_metadata(bl);
}

// 先确定负载类型，再按记录版本解码并移动到下一段。
void EventEntry::decode(bufferlist::const_iterator& it) {
  // 检查兼容版本和声明长度，保存事件段结束位置。
  DECODE_START(5, it);

  uint32_t event_type;
  // 读取显式协议号，不能直接当作变体下标。
  decode(event_type, it);

  // select the correct payload variant based upon the encoded op
  switch (event_type) {
  // 丢弃需要按版本解释粒度。
  case EVENT_TYPE_AIO_DISCARD:
    event = AioDiscardEvent();
    break;
  // 普通写的缓冲区就是目标范围的写入内容。
  case EVENT_TYPE_AIO_WRITE:
    event = AioWriteEvent();
    break;
  // 刷新没有范围或数据字段。
  case EVENT_TYPE_AIO_FLUSH:
    event = AioFlushEvent();
    break;
  // 结束记录需要解出操作编号和执行结果。
  case EVENT_TYPE_OP_FINISH:
    event = OpFinishEvent();
    break;
  // 创建快照有第三版命名空间兼容分支。
  case EVENT_TYPE_SNAP_CREATE:
    event = SnapCreateEvent();
    break;
  // 删除按名称和命名空间定位快照。
  case EVENT_TYPE_SNAP_REMOVE:
    event = SnapRemoveEvent();
    break;
  // 改名单独携带源编号及新旧名称。
  case EVENT_TYPE_SNAP_RENAME:
    event = SnapRenameEvent();
    break;
  // 保护与解除保护共用字段，回放方向由类型决定。
  case EVENT_TYPE_SNAP_PROTECT:
    event = SnapProtectEvent();
    break;
  // 选择解除保护，避免按相同负载重新加保护。
  case EVENT_TYPE_SNAP_UNPROTECT:
    event = SnapUnprotectEvent();
    break;
  // 回滚将快照身份解释为恢复来源。
  case EVENT_TYPE_SNAP_ROLLBACK:
    event = SnapRollbackEvent();
    break;
  // 镜像改名只需目标名称。
  case EVENT_TYPE_RENAME:
    event = RenameEvent();
    break;
  // 容量调整读取绝对字节数。
  case EVENT_TYPE_RESIZE:
    event = ResizeEvent();
    break;
  // 扁平化只需公共操作编号。
  case EVENT_TYPE_FLATTEN:
    event = FlattenEvent();
    break;
  // 升降主标记不读取标签数据。
  case EVENT_TYPE_DEMOTE_PROMOTE:
    event = DemotePromoteEvent();
    break;
  // 数量限制针对镜像整体，负载中没有快照名。
  case EVENT_TYPE_SNAP_LIMIT:
    event = SnapLimitEvent();
    break;
  // 更新特性需要位掩码和启停方向。
  case EVENT_TYPE_UPDATE_FEATURES:
    event = UpdateFeaturesEvent();
    break;
  // 设置元数据必须同时读键和值。
  case EVENT_TYPE_METADATA_SET:
    event = MetadataSetEvent();
    break;
  // 移除元数据只读取键。
  case EVENT_TYPE_METADATA_REMOVE:
    event = MetadataRemoveEvent();
    break;
  // 模式写把数据解释为重复单元。
  case EVENT_TYPE_AIO_WRITESAME:
    event = AioWriteSameEvent();
    break;
  // 条件写必须按顺序取出比较和替换缓冲区。
  case EVENT_TYPE_AIO_COMPARE_AND_WRITE:
    event = AioCompareAndWriteEvent();
    break;
  // 保留未知占位，让段尾检查跳过未识别的负载。
  default:
    event = UnknownEvent();
    break;
  }

  // 把实际记录版本传给刚选出的解码器，兼容旧版字段缺失。
  std::visit(DecodeVisitor(struct_v, it), event);
  // 拒绝越界读取，并越过当前解码器不认识的尾部字段。
  DECODE_FINISH(it);
  // 第四版才开始另附时间段，旧记录在事件段末尾停止。
  if (struct_v >= 4) {
    decode_metadata(it);
  }
}

void EventEntry::dump(Formatter *f) const {
  std::visit(DumpVisitor(f, "event_type"), event);
  f->dump_stream("timestamp") << timestamp;
}

// 时间戳拥有独立版本头，可与操作格式分别演进。
void EventEntry::encode_metadata(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 记录事件时间，供对端按配置延后回放。
  encode(timestamp, bl);
  ENCODE_FINISH(bl);
}

// 按时间段自己的版本及长度恢复时间戳。
void EventEntry::decode_metadata(bufferlist::const_iterator& it) {
  DECODE_START(1, it);
  decode(timestamp, it);
  DECODE_FINISH(it);
}

std::list<EventEntry> EventEntry::generate_test_instances() {
  std::list<EventEntry> o;

  o.push_back(EventEntry(AioDiscardEvent()));
  o.push_back(EventEntry(AioDiscardEvent(123, 345, 4096), utime_t(1, 1)));

  bufferlist bl;
  bl.append(std::string(32, '1'));
  o.push_back(EventEntry(AioWriteEvent()));
  o.push_back(EventEntry(AioWriteEvent(123, 456, bl), utime_t(1, 1)));

  o.push_back(EventEntry(AioFlushEvent()));

  o.push_back(EventEntry(OpFinishEvent(123, -1), utime_t(1, 1)));

  o.push_back(EventEntry(SnapCreateEvent(), utime_t(1, 1)));
  o.push_back(EventEntry(SnapCreateEvent(234, cls::rbd::UserSnapshotNamespace(), "snap"), utime_t(1, 1)));

  o.push_back(EventEntry(SnapRemoveEvent()));
  o.push_back(EventEntry(SnapRemoveEvent(345, cls::rbd::UserSnapshotNamespace(), "snap"), utime_t(1, 1)));

  o.push_back(EventEntry(SnapRenameEvent()));
  o.push_back(EventEntry(SnapRenameEvent(456, 1, "src snap", "dest snap"),
                             utime_t(1, 1)));

  o.push_back(EventEntry(SnapProtectEvent()));
  o.push_back(EventEntry(SnapProtectEvent(567, cls::rbd::UserSnapshotNamespace(), "snap"), utime_t(1, 1)));

  o.push_back(EventEntry(SnapUnprotectEvent()));
  o.push_back(EventEntry(SnapUnprotectEvent(678, cls::rbd::UserSnapshotNamespace(), "snap"), utime_t(1, 1)));

  o.push_back(EventEntry(SnapRollbackEvent()));
  o.push_back(EventEntry(SnapRollbackEvent(789, cls::rbd::UserSnapshotNamespace(), "snap"), utime_t(1, 1)));

  o.push_back(EventEntry(RenameEvent()));
  o.push_back(EventEntry(RenameEvent(890, "image name"), utime_t(1, 1)));

  o.push_back(EventEntry(ResizeEvent()));
  o.push_back(EventEntry(ResizeEvent(901, 1234), utime_t(1, 1)));

  o.push_back(EventEntry(FlattenEvent(123), utime_t(1, 1)));

  o.push_back(EventEntry(DemotePromoteEvent()));

  o.push_back(EventEntry(UpdateFeaturesEvent()));
  o.push_back(EventEntry(UpdateFeaturesEvent(123, 127, true), utime_t(1, 1)));

  o.push_back(EventEntry(MetadataSetEvent()));
  o.push_back(EventEntry(MetadataSetEvent(123, "key", "value"), utime_t(1, 1)));

  o.push_back(EventEntry(MetadataRemoveEvent()));
  o.push_back(EventEntry(MetadataRemoveEvent(123, "key"), utime_t(1, 1)));

  return o;
}

// Journal Client

// 镜像客户端将标签类别和重新同步请求保存在同一注册记录中。
void ImageClientMeta::encode(bufferlist& bl) const {
  using ceph::encode;
  // 类别供打开日志时筛选标签，请求位供刷新时判断是否通知监听者。
  encode(tag_class, bl);
  encode(resync_requested, bl);
}

// 先读类别再读请求位，后者只表达重新同步意图。
void ImageClientMeta::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  decode(tag_class, it);
  decode(resync_requested, it);
}

void ImageClientMeta::dump(Formatter *f) const {
  f->dump_unsigned("tag_class", tag_class);
  f->dump_bool("resync_requested", resync_requested);
}

// 同步点在原有快照范围及断点之后追加命名空间。
void MirrorPeerSyncPoint::encode(bufferlist& bl) const {
  using ceph::encode;
  // 先写目标快照，再写可为空的起始快照。
  encode(snap_name, bl);
  encode(from_snap_name, bl);
  // 保留编号是否存在，不能把未开始和已完成对象零合并。
  encode(object_number, bl);
  // 此字段由外层客户端格式的第二版引入。
  encode(snap_namespace, bl);
}

// 同步点没有独立版本头，字段选择由客户端记录版本决定。
void MirrorPeerSyncPoint::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 先恢复复制终点和可选起点，再读连续完成的对象位置。
  decode(snap_name, it);
  decode(from_snap_name, it);
  decode(object_number, it);
  // 第一版没有命名空间，不能把下一个同步点的开头当成该字段。
  if (version >= 2) {
    decode(snap_namespace, it);
  }
}

void MirrorPeerSyncPoint::dump(Formatter *f) const {
  f->dump_string("snap_name", snap_name);
  f->dump_string("from_snap_name", from_snap_name);
  if (object_number) {
    f->dump_unsigned("object_number", *object_number);
  }
  snap_namespace.dump(f);
}

// 把对端身份、复制阶段和可恢复的同步进度编码成一次客户端更新的负载。
void MirrorPeerClientMeta::encode(bufferlist& bl) const {
  using ceph::encode;
  // 先标明这份进度对应的目标镜像。
  encode(image_id, bl);
  // 阶段统一写成四字节整数。
  encode(static_cast<uint32_t>(state), bl);
  // 历史最大对象数与每个同步点的当前断点分别保存。
  encode(sync_object_count, bl);
  // 列表长度决定读端要连续解析多少个同步点。
  encode(static_cast<uint32_t>(sync_points.size()), bl);
  // 按原顺序逐个写入，保留队首正在复制的范围。
  for (auto &sync_point : sync_points) {
    sync_point.encode(bl);
  }
  // 最后追加源端到目标端的快照编号映射，供后续事件转换。
  encode(snap_seqs, bl);
}

// 恢复对端复制状态时按记录中的数量重建有序断点列表。
void MirrorPeerClientMeta::decode(__u8 version, bufferlist::const_iterator& it) {
  using ceph::decode;
  // 先读镜像标识，供准备回放时核对本地副本。
  decode(image_id, it);

  uint32_t decode_state;
  decode(decode_state, it);
  // 此处只转换枚举，不校验是否属于已知阶段。
  state = static_cast<MirrorPeerState>(decode_state);

  // 恢复历史最大对象数，不用它替代某个同步点的断点。
  decode(sync_object_count, it);

  uint32_t sync_point_count;
  decode(sync_point_count, it);
  // 按编码数量调整列表长度，这里不强制限制为两个同步点。
  sync_points.resize(sync_point_count);
  // 依次填充所有元素，每一项都沿用外层客户端版本。
  for (auto &sync_point : sync_points) {
    sync_point.decode(version, it);
  }

  // 所有同步点消费完毕后才到达快照编号映射。
  decode(snap_seqs, it);
}

void MirrorPeerClientMeta::dump(Formatter *f) const {
  f->dump_string("image_id", image_id);
  f->dump_stream("state") << state;
  f->dump_unsigned("sync_object_count", sync_object_count);
  f->open_array_section("sync_points");
  for (auto &sync_point : sync_points) {
    f->open_object_section("sync_point");
    sync_point.dump(f);
    f->close_section();
  }
  f->close_section();
  f->open_array_section("snap_seqs");
  for (auto &pair : snap_seqs) {
    f->open_object_section("snap_seq");
    f->dump_unsigned("local_snap_seq", pair.first);
    f->dump_unsigned("peer_snap_seq", pair.second);
    f->close_section();
  }
  f->close_section();
}

// 命令行角色由外层类型号表示，没有专用注册字段。
void CliClientMeta::encode(bufferlist& bl) const {
}

// 该角色不消费额外字节，由外层收尾校验长度。
void CliClientMeta::decode(__u8 version, bufferlist::const_iterator& it) {
}

void CliClientMeta::dump(Formatter *f) const {
}

// 未知客户端没有保留原负载，强行写回会中止进程。
void UnknownClientMeta::encode(bufferlist& bl) const {
  ceph_abort();
}

// 不解释未知角色的数据，交给版本段结束逻辑跳过。
void UnknownClientMeta::decode(__u8 version, bufferlist::const_iterator& it) {
}

void UnknownClientMeta::dump(Formatter *f) const {
}

// 从客户端变体取得协议角色号，供使用方判断负载类型。
ClientMetaType ClientData::get_client_meta_type() const {
  return std::visit(GetTypeVisitor<ClientMetaType>(), client_meta);
}

// 客户端第二版为同步点增加命名空间，最低兼容版本仍为一。
void ClientData::encode(bufferlist& bl) const {
  ENCODE_START(2, 1, bl);
  // 写入角色号后分派到相应的注册数据编码器。
  std::visit(EncodeVisitor(bl), client_meta);
  ENCODE_FINISH(bl);
}

// 按兼容版本检查段头，再用实际写入版本解释角色字段。
void ClientData::decode(bufferlist::const_iterator& it) {
  // 参数 1 用来检查最低兼容版本，第二版记录仍将版本 2 传给同步点解码器。
  DECODE_START(1, it);

  uint32_t client_meta_type;
  // 先消费四字节角色编号，再决定如何解析剩余数据。
  decode(client_meta_type, it);

  // select the correct payload variant based upon the encoded op
  switch (client_meta_type) {
  // 镜像自身只需要标签类别和重新同步请求。
  case IMAGE_CLIENT_META_TYPE:
    client_meta = ImageClientMeta();
    break;
  // 镜像对端还需恢复同步阶段、断点和快照映射。
  case MIRROR_PEER_CLIENT_META_TYPE:
    client_meta = MirrorPeerClientMeta();
    break;
  // 命令行客户端无需额外字段。
  case CLI_CLIENT_META_TYPE:
    client_meta = CliClientMeta();
    break;
  // 未知角色保留占位，避免误用默认镜像客户端。
  default:
    client_meta = UnknownClientMeta();
    break;
  }

  // 实际版本会继续传递到对端的每一个同步点。
  std::visit(DecodeVisitor(struct_v, it), client_meta);
  // 按声明长度跳过未识别字段并检查是否读过段尾。
  DECODE_FINISH(it);
}

void ClientData::dump(Formatter *f) const {
  std::visit(DumpVisitor(f, "client_meta_type"), client_meta);
}

std::list<ClientData> ClientData::generate_test_instances() {
  std::list<ClientData> o;
  o.push_back(ClientData(ImageClientMeta()));
  o.push_back(ClientData(ImageClientMeta(123)));
  o.push_back(ClientData(MirrorPeerClientMeta()));
  o.push_back(ClientData(MirrorPeerClientMeta("image_id",
					      {{{}, "snap 2", "snap 1", 123}},
					      {{1, 2}, {3, 4}})));
  o.push_back(ClientData(CliClientMeta()));
  return o;
}

// Journal Tag

// 前驱按站点、有效位、标签编号、条目编号的固定顺序嵌入标签。
void TagPredecessor::encode(bufferlist& bl) const {
  using ceph::encode;
  // 先指明提交来自哪个站点，再声明提交坐标是否可用。
  encode(mirror_uuid, bl);
  encode(commit_valid, bl);
  // 即使提交无效也写入两个编号，保持后续字段位置一致。
  encode(tag_tid, bl);
  encode(entry_tid, bl);
}

// 读取整组前驱信息后，由消费方判断提交坐标是否有效。
void TagPredecessor::decode(bufferlist::const_iterator& it) {
  using ceph::decode;
  // 先恢复前驱属主，不能用当前属主替代。
  decode(mirror_uuid, it);
  decode(commit_valid, it);
  // 有效位为假也要消费编号，零值本身不能判断是否有提交。
  decode(tag_tid, it);
  decode(entry_tid, it);
}

void TagPredecessor::dump(Formatter *f) const {
  f->dump_string("mirror_uuid", mirror_uuid);
  f->dump_string("commit_valid", commit_valid ? "true" : "false");
  f->dump_unsigned("tag_tid", tag_tid);
  f->dump_unsigned("entry_tid", entry_tid);
}

// 将本次持锁的属主与上一段历史的交接点写入同一标签负载。
void TagData::encode(bufferlist& bl) const {
  using ceph::encode;
  // 当前属主在前，允许它与前驱站点不同。
  encode(mirror_uuid, bl);
  // 紧接着嵌入前驱字段，不另写版本头。
  predecessor.encode(bl);
}

// 原地恢复标签，读取中途失败可能已更新部分字段。
void TagData::decode(bufferlist::const_iterator& it) {
  using ceph::decode;
  // 先取用于判断本地是否为主端的属主标识。
  decode(mirror_uuid, it);
  // 再恢复前驱，供镜像端核对提交历史是否衔接。
  predecessor.decode(it);
}

void TagData::dump(Formatter *f) const {
  f->dump_string("mirror_uuid", mirror_uuid);
  f->open_object_section("predecessor");
  predecessor.dump(f);
  f->close_section();
}

std::list<TagData> TagData::generate_test_instances() {
  std::list<TagData> o;
  o.push_back(TagData());
  o.push_back(TagData("mirror-uuid"));
  o.push_back(TagData("mirror-uuid", "remote-mirror-uuid", true, 123, 234));
  return o;
}

std::ostream &operator<<(std::ostream &out, const EventType &type) {
  using namespace librbd::journal;

  switch (type) {
  case EVENT_TYPE_AIO_DISCARD:
    out << "AioDiscard";
    break;
  case EVENT_TYPE_AIO_WRITE:
    out << "AioWrite";
    break;
  case EVENT_TYPE_AIO_FLUSH:
    out << "AioFlush";
    break;
  case EVENT_TYPE_OP_FINISH:
    out << "OpFinish";
    break;
  case EVENT_TYPE_SNAP_CREATE:
    out << "SnapCreate";
    break;
  case EVENT_TYPE_SNAP_REMOVE:
    out << "SnapRemove";
    break;
  case EVENT_TYPE_SNAP_RENAME:
    out << "SnapRename";
    break;
  case EVENT_TYPE_SNAP_PROTECT:
    out << "SnapProtect";
    break;
  case EVENT_TYPE_SNAP_UNPROTECT:
    out << "SnapUnprotect";
    break;
  case EVENT_TYPE_SNAP_ROLLBACK:
    out << "SnapRollback";
    break;
  case EVENT_TYPE_RENAME:
    out << "Rename";
    break;
  case EVENT_TYPE_RESIZE:
    out << "Resize";
    break;
  case EVENT_TYPE_FLATTEN:
    out << "Flatten";
    break;
  case EVENT_TYPE_DEMOTE_PROMOTE:
    out << "Demote/Promote";
    break;
  case EVENT_TYPE_SNAP_LIMIT:
    out << "SnapLimit";
    break;
  case EVENT_TYPE_UPDATE_FEATURES:
    out << "UpdateFeatures";
    break;
  case EVENT_TYPE_METADATA_SET:
    out << "MetadataSet";
    break;
  case EVENT_TYPE_METADATA_REMOVE:
    out << "MetadataRemove";
    break;
  case EVENT_TYPE_AIO_WRITESAME:
    out << "AioWriteSame";
    break;
  case EVENT_TYPE_AIO_COMPARE_AND_WRITE:
    out << "AioCompareAndWrite";
    break;
  default:
    out << "Unknown (" << static_cast<uint32_t>(type) << ")";
    break;
  }
  return out;
}

std::ostream &operator<<(std::ostream &out, const ClientMetaType &type) {
  using namespace librbd::journal;

  switch (type) {
  case IMAGE_CLIENT_META_TYPE:
    out << "Master Image";
    break;
  case MIRROR_PEER_CLIENT_META_TYPE:
    out << "Mirror Peer";
    break;
  case CLI_CLIENT_META_TYPE:
    out << "CLI Tool";
    break;
  default:
    out << "Unknown (" << static_cast<uint32_t>(type) << ")";
    break;
  }
  return out;
}

std::ostream &operator<<(std::ostream &out, const ImageClientMeta &meta) {
  out << "[tag_class=" << meta.tag_class << "]";
  return out;
}

std::ostream &operator<<(std::ostream &out, const MirrorPeerSyncPoint &sync) {
  out << "[snap_name=" << sync.snap_name << ", "
      << "from_snap_name=" << sync.from_snap_name;
  if (sync.object_number) {
    out << ", " << *sync.object_number;
  }
  out << "]";
  return out;
}

std::ostream &operator<<(std::ostream &out, const MirrorPeerState &state) {
  switch (state) {
  case MIRROR_PEER_STATE_SYNCING:
    out << "Syncing";
    break;
  case MIRROR_PEER_STATE_REPLAYING:
    out << "Replaying";
    break;
  default:
    out << "Unknown (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return out;
}

std::ostream &operator<<(std::ostream &out, const MirrorPeerClientMeta &meta) {
  out << "[image_id=" << meta.image_id << ", "
      << "state=" << meta.state << ", "
      << "sync_object_count=" << meta.sync_object_count << ", "
      << "sync_points=[";
  std::string delimiter;
  for (auto &sync_point : meta.sync_points) {
    out << delimiter << "[" << sync_point << "]";
    delimiter = ", ";
  }
  out << "], snap_seqs=[";
  delimiter = "";
  for (auto &pair : meta.snap_seqs) {
    out << delimiter << "["
        << "local_snap_seq=" << pair.first << ", "
        << "peer_snap_seq" << pair.second << "]";
    delimiter = ", ";
  }
  out << "]";
  return out;
}

std::ostream &operator<<(std::ostream &out, const TagPredecessor &predecessor) {
  out << "["
      << "mirror_uuid=" << predecessor.mirror_uuid;
  if (predecessor.commit_valid) {
    out << ", "
        << "tag_tid=" << predecessor.tag_tid << ", "
        << "entry_tid=" << predecessor.entry_tid;
  }
  out << "]";
  return out;
}

std::ostream &operator<<(std::ostream &out, const TagData &tag_data) {
  out << "["
      << "mirror_uuid=" << tag_data.mirror_uuid << ", "
      << "predecessor=" << tag_data.predecessor
      << "]";
  return out;
}

} // namespace journal
} // namespace librbd

