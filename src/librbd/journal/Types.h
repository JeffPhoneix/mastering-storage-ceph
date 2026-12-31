// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_TYPES_H
#define CEPH_LIBRBD_JOURNAL_TYPES_H

#include "cls/rbd/cls_rbd_types.h"
#include "include/int_types.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/types.h"
#include "include/utime.h"
#include "librbd/Types.h"
#include <iosfwd>
#include <list>
#include <variant>
#include <boost/none.hpp>
#include <boost/optional.hpp>
#include <boost/mpl/vector.hpp>

namespace ceph {
class Formatter;
}

namespace librbd {
namespace journal {

// 这些数值写入日志，读端按编号选择负载，不能随变体排列重新编号。
enum EventType : uint32_t {
  EVENT_TYPE_AIO_DISCARD           = 0,
  EVENT_TYPE_AIO_WRITE             = 1,
  EVENT_TYPE_AIO_FLUSH             = 2,
  EVENT_TYPE_OP_FINISH             = 3,
  EVENT_TYPE_SNAP_CREATE           = 4,
  EVENT_TYPE_SNAP_REMOVE           = 5,
  EVENT_TYPE_SNAP_RENAME           = 6,
  EVENT_TYPE_SNAP_PROTECT          = 7,
  EVENT_TYPE_SNAP_UNPROTECT        = 8,
  EVENT_TYPE_SNAP_ROLLBACK         = 9,
  EVENT_TYPE_RENAME                = 10,
  EVENT_TYPE_RESIZE                = 11,
  EVENT_TYPE_FLATTEN               = 12,
  EVENT_TYPE_DEMOTE_PROMOTE        = 13,
  EVENT_TYPE_SNAP_LIMIT            = 14,
  EVENT_TYPE_UPDATE_FEATURES       = 15,
  EVENT_TYPE_METADATA_SET          = 16,
  EVENT_TYPE_METADATA_REMOVE       = 17,
  EVENT_TYPE_AIO_WRITESAME         = 18,
  EVENT_TYPE_AIO_COMPARE_AND_WRITE = 19,
};

// 丢弃事件保留原请求的镜像范围和粒度，供回放重现部分对象的处理方式。
struct AioDiscardEvent {
  // 编码时用此编号选择带粒度的丢弃格式。
  static const EventType TYPE = EVENT_TYPE_AIO_DISCARD;

  // 从镜像起点算起的字节偏移。
  uint64_t offset = 0;
  // 请求丢弃的字节数，尚未按对象边界裁剪。
  uint64_t length = 0;
  // 丢弃粒度以字节计，零表示不按额外粒度跳过部分丢弃。
  uint32_t discard_granularity_bytes = 0;

  // 解码前将范围和粒度置零。
  AioDiscardEvent() {
  }
  // 记录原请求的范围和策略，回放时再按对象布局处理。
  AioDiscardEvent(uint64_t _offset, uint64_t _length,
                  uint32_t discard_granularity_bytes)
    : offset(_offset), length(_length),
      discard_granularity_bytes(discard_granularity_bytes) {
  }

  // 同时保存旧版跳过标志和精确粒度。
  void encode(bufferlist& bl) const;
  // 根据事件版本还原旧标志或直接读取粒度。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 普通写事件携带指定镜像区间的实际写入内容。
struct AioWriteEvent {
  // 用普通写编号与模式写、比较写区分。
  static const EventType TYPE = EVENT_TYPE_AIO_WRITE;

  // 这段写数据在镜像内的起始字节位置。
  uint64_t offset;
  // 当前日志分片覆盖的字节数。
  uint64_t length;
  // 对应分片的数据，回放时无需重读源镜像。
  bufferlist data;

  // 给追加方计算单条日志可用数据字节数。
  static uint32_t get_fixed_size();

  // 先构造空写范围，再由解码填入实际分片。
  AioWriteEvent() : offset(0), length(0) {
  }
  // 把分片起点与同一段缓冲区一起保存。
  AioWriteEvent(uint64_t _offset, uint64_t _length, const bufferlist &_data)
    : offset(_offset), length(_length), data(_data) {
  }

  // 按范围在前、内容在后的顺序记录写入。
  void encode(bufferlist& bl) const;
  // 读取本片范围及其自带长度的数据缓冲区。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 模式写只需记录一份可重复的内容和整个目标范围。
struct AioWriteSameEvent {
  // 回放依据此类型重复模式，不把模式长度当作总长度。
  static const EventType TYPE = EVENT_TYPE_AIO_WRITESAME;

  // 开始重复写入的镜像字节偏移。
  uint64_t offset;
  // 重复填充的总字节数。
  uint64_t length;
  // 供反复写入的模式，可短于目标区间。
  bufferlist data;

  // 为解码准备空范围和空模式。
  AioWriteSameEvent() : offset(0), length(0) {
  }
  // 将目标范围和重复单元分别保留。
  AioWriteSameEvent(uint64_t _offset, uint64_t _length,
                    const bufferlist &_data)
    : offset(_offset), length(_length), data(_data) {
  }

  // 只编码一次模式，不展开整个目标区间。
  void encode(bufferlist& bl) const;
  // 分别读取填充长度和模式缓冲区。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 比较写记录预期内容及替换内容，回放时仍执行条件写入。
struct AioCompareAndWriteEvent {
  // 该编号要求读端解出两段缓冲区。
  static const EventType TYPE = EVENT_TYPE_AIO_COMPARE_AND_WRITE;

  // 比较与替换共用的镜像字节偏移。
  uint64_t offset;
  // 单段比较范围的字节数，不含第二份缓冲区。
  uint64_t length;
  // 写入前应匹配的原内容。
  bufferlist cmp_data;
  // 比较成功后写入的新内容。
  bufferlist write_data;

  // 供追加方预留固定开销后将剩余字节平分给两段数据。
  static uint32_t get_fixed_size();

  // 构造尚未从日志读取范围的比较写。
  AioCompareAndWriteEvent() : offset(0), length(0) {
  }
  // 同一分片使用相同偏移截取的比较数据和写入数据。
  AioCompareAndWriteEvent(uint64_t _offset, uint64_t _length,
                          const bufferlist &_cmp_data, const bufferlist &_write_data)
    : offset(_offset), length(_length), cmp_data(_cmp_data), write_data(_write_data) {
  }

  // 约定先写预期内容，再写替换内容。
  void encode(bufferlist& bl) const;
  // 按编码顺序恢复两段数据，互换会改变写入条件。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 刷新事件在日志序列中标出需要执行刷新的位置。
struct AioFlushEvent {
  // 类型本身已能表达刷新，无需指定字节范围。
  static const EventType TYPE = EVENT_TYPE_AIO_FLUSH;

  // 不向事件体追加字段。
  void encode(bufferlist& bl) const;
  // 保留当前游标，刷新动作由回放层执行。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 管理操作的开始记录与结束记录共用同一操作编号。
struct OpEventBase {
  // 回放器以此为键查找在途操作，区别于日志条目的提交编号。
  uint64_t op_tid;

protected:
  // 无参构造供读端随后填入操作编号。
  OpEventBase() : op_tid(0) {
  }
  // 沿用发起方分配的编号以便与结束记录配对。
  OpEventBase(uint64_t op_tid) : op_tid(op_tid) {
  }

  // 把操作编号写在派生事件的业务参数之前。
  void encode(bufferlist& bl) const;
  // 在读取派生字段前先恢复配对键。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 操作结束记录携带原操作的执行结果，供回放器决定如何完成在途操作。
struct OpFinishEvent : public OpEventBase {
  // 以单独的结束类型关联不同种类的管理操作。
  static const EventType TYPE = EVENT_TYPE_OP_FINISH;

  // 原操作返回码，负值可由回放器按操作类型过滤。
  int r;

  // 默认结果仅供构造，解码后才代表原操作状态。
  OpFinishEvent() : r(0) {
  }
  // 保存对应开始记录的编号及其最终状态。
  OpFinishEvent(uint64_t op_tid, int r) : OpEventBase(op_tid), r(r) {
  }

  // 保留既有格式中两次出现的操作编号。
  void encode(bufferlist& bl) const;
  // 读完两份编号后再取结果码。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 按名称定位快照的操作共享操作编号、命名空间和名称。
struct SnapEventBase : public OpEventBase {
  // 限定快照名称的查找范围，避免同名快照混淆。
  cls::rbd::SnapshotNamespace snap_namespace;
  // 在指定命名空间中创建或查找的名称。
  std::string snap_name;

protected:
  // 旧记录没有命名空间字段时沿用默认构造值。
  SnapEventBase() {
  }
  // 把快照身份与管理操作编号绑定。
  SnapEventBase(uint64_t op_tid, const cls::rbd::SnapshotNamespace& _snap_namespace,
		const std::string &_snap_name)
    : OpEventBase(op_tid),
      snap_namespace(_snap_namespace),
      snap_name(_snap_name) {
  }

  // 保留旧版名称字段的位置，将命名空间追加在后。
  void encode(bufferlist& bl) const;
  // 公共解码从第四版开始读取命名空间。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 创建快照需要额外识别第三版独有的命名空间布局。
struct SnapCreateEvent : public SnapEventBase {
  // 创建编号让读端进入带历史兼容处理的分支。
  static const EventType TYPE = EVENT_TYPE_SNAP_CREATE;

  // 构造空的快照身份供版本化解码使用。
  SnapCreateEvent() {
  }
  // 记录要创建的名称及所属命名空间。
  SnapCreateEvent(uint64_t op_tid, const cls::rbd::SnapshotNamespace& snap_namespace,
		  const std::string &snap_name)
    : SnapEventBase(op_tid, snap_namespace, snap_name) {
  }

  // 新记录沿用快照公共格式。
  void encode(bufferlist& bl) const;
  // 第三版在公共字段之外补读命名空间。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 删除快照按命名空间和名称定位，无需记录快照内容。
struct SnapRemoveEvent : public SnapEventBase {
  // 同一快照身份通过此类型解释为删除目标。
  static const EventType TYPE = EVENT_TYPE_SNAP_REMOVE;

  // 预留由公共解码器填充的删除目标。
  SnapRemoveEvent() {
  }
  // 保存删除时的完整快照名称及操作编号。
  SnapRemoveEvent(uint64_t op_tid, const cls::rbd::SnapshotNamespace& snap_namespace,
		  const std::string &snap_name)
    : SnapEventBase(op_tid, snap_namespace, snap_name) {
  }

  // 删除没有附加参数，读写都使用公共快照格式。
  using SnapEventBase::encode;
  using SnapEventBase::decode;
  using SnapEventBase::dump;
};

// 快照改名保留源编号和名称，跨集群回放时可据此查找目标端编号。
struct SnapRenameEvent : public OpEventBase{
  // 改名使用独立格式，不能按普通快照事件解码。
  static const EventType TYPE = EVENT_TYPE_SNAP_RENAME;

  // 源端快照编号，镜像预处理可将它替换成本地编号。
  uint64_t snap_id;
  // 编号映射缺失时用于按原名查找，第一版记录不含此项。
  std::string src_snap_name;
  // 操作完成后希望使用的新名称。
  std::string dst_snap_name;

  // 尚未解析源编号时使用无快照哨兵。
  SnapRenameEvent() : snap_id(CEPH_NOSNAP) {
  }
  // 将改名前后的名称与同一个源快照编号关联。
  SnapRenameEvent(uint64_t op_tid, uint64_t src_snap_id,
                  const std::string &src_snap_name,
                  const std::string &dest_snap_name)
    : OpEventBase(op_tid),
      snap_id(src_snap_id),
      src_snap_name(src_snap_name),
      dst_snap_name(dest_snap_name) {
  }

  // 按目标名、源编号、源名称的历史顺序写入。
  void encode(bufferlist& bl) const;
  // 从第二版起才能取得用于回退查找的源名称。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 保护快照时只需指定被保护的快照身份。
struct SnapProtectEvent : public SnapEventBase {
  // 保护与解除保护共用字段，由类型编号区分方向。
  static const EventType TYPE = EVENT_TYPE_SNAP_PROTECT;

  // 供回放解码填入待保护的快照。
  SnapProtectEvent() {
  }
  // 记录保护操作对应的名称和命名空间。
  SnapProtectEvent(uint64_t op_tid, const cls::rbd::SnapshotNamespace& snap_namespace,
		   const std::string &snap_name)
    : SnapEventBase(op_tid, snap_namespace, snap_name) {
  }

  // 复用快照公共读写规则，不再添加布尔开关。
  using SnapEventBase::encode;
  using SnapEventBase::decode;
  using SnapEventBase::dump;
};

// 解除保护事件保留要撤销保护的目标。
struct SnapUnprotectEvent : public SnapEventBase {
  // 读端据此选择解除保护的操作。
  static const EventType TYPE = EVENT_TYPE_SNAP_UNPROTECT;

  // 在解码前保留默认快照身份。
  SnapUnprotectEvent() {
  }
  // 传入的操作编号用于匹配解除保护的结果。
  SnapUnprotectEvent(uint64_t op_tid, const cls::rbd::SnapshotNamespace &snap_namespace,
		     const std::string &snap_name)
    : SnapEventBase(op_tid, snap_namespace, snap_name) {
  }

  // 解除保护与保护的负载布局相同。
  using SnapEventBase::encode;
  using SnapEventBase::decode;
  using SnapEventBase::dump;
};

// 快照数量上限作用于整个镜像，无需定位某一个快照。
struct SnapLimitEvent : public OpEventBase {
  // 按数量限制事件解读操作编号后的整数。
  static const EventType TYPE = EVENT_TYPE_SNAP_LIMIT;
  // 目标快照数量上限，单位是快照个数。
  uint64_t limit;

  // 无参构造不设置上限，使用前必须由解码填充。
  SnapLimitEvent() {
  }
  // 记录请求设定的绝对上限。
  SnapLimitEvent(uint64_t op_tid, const uint64_t _limit)
    : OpEventBase(op_tid), limit(_limit) {
  }

  // 在操作编号后保存数量上限。
  void encode(bufferlist& bl) const;
  // 恢复上限值供回放设置镜像限制。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 回滚事件引用目标快照，数据恢复由回放时的镜像操作完成。
struct SnapRollbackEvent : public SnapEventBase {
  // 用回滚类型指明快照是恢复来源。
  static const EventType TYPE = EVENT_TYPE_SNAP_ROLLBACK;

  // 创建待解码的回滚目标。
  SnapRollbackEvent() {
  }
  // 保留回滚所依据的快照名和命名空间。
  SnapRollbackEvent(uint64_t op_tid, const cls::rbd::SnapshotNamespace& snap_namespace,
		    const std::string &snap_name)
    : SnapEventBase(op_tid, snap_namespace, snap_name) {
  }

  // 回滚记录只读写快照公共字段。
  using SnapEventBase::encode;
  using SnapEventBase::decode;
  using SnapEventBase::dump;
};

// 镜像改名在当前镜像的日志中记录目标名称。
struct RenameEvent : public OpEventBase {
  // 用镜像改名编号区别于快照改名。
  static const EventType TYPE = EVENT_TYPE_RENAME;

  // 回放期望设置的新镜像名。
  std::string image_name;

  // 解码前尚无目标名称。
  RenameEvent() {
  }
  // 将新名称与这次改名操作关联。
  RenameEvent(uint64_t op_tid, const std::string &_image_name)
    : OpEventBase(op_tid), image_name(_image_name) {
  }

  // 只需在操作编号后追加目标名。
  void encode(bufferlist& bl) const;
  // 读取目标名，镜像身份由回放上下文提供。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 调整容量记录目标大小，回放无需按增量重新计算。
struct ResizeEvent : public OpEventBase {
  // 扩容和缩容共用同一事件编号。
  static const EventType TYPE = EVENT_TYPE_RESIZE;

  // 调整后的镜像总字节数。
  uint64_t size;

  // 以零初始化待解码容量。
  ResizeEvent() : size(0) {
  }
  // 保存发起方指定的绝对容量。
  ResizeEvent(uint64_t op_tid, uint64_t _size)
    : OpEventBase(op_tid), size(_size) {
  }

  // 将目标字节数写在操作编号之后。
  void encode(bufferlist& bl) const;
  // 取出本次操作要达到的容量。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 扁平化操作由当前镜像及其父子关系确定，只记录操作编号。
struct FlattenEvent : public OpEventBase {
  // 类型号指示回放器执行扁平化。
  static const EventType TYPE = EVENT_TYPE_FLATTEN;

  // 待解码实例由基类初始化操作编号。
  FlattenEvent() {
  }
  // 沿用扁平化开始时分配的编号。
  FlattenEvent(uint64_t op_tid) : OpEventBase(op_tid) {
  }

  // 没有额外参数，直接复用操作编号的编解码。
  using OpEventBase::encode;
  using OpEventBase::decode;
  using OpEventBase::dump;
};

// 主从切换标记自身不携带属主，属主保存在日志标签中。
struct DemotePromoteEvent {
  // 升主和降主使用同一事件编号。
  static const EventType TYPE = static_cast<EventType>(
    EVENT_TYPE_DEMOTE_PROMOTE);

  // 只由外层写入标记类型。
  void encode(bufferlist& bl) const;
  // 无需读取方向字段，回放器可直接完成该标记。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 镜像特性更新同时描述受影响的位和修改方向。
struct UpdateFeaturesEvent : public OpEventBase {
  // 据此选择位掩码及开关组成的负载。
  static const EventType TYPE = EVENT_TYPE_UPDATE_FEATURES;

  // 本次要改变的特性位集合。
  uint64_t features;
  // 真表示开启所选位，假表示关闭。
  bool enabled;

  // 解码前未选中任何特性位。
  UpdateFeaturesEvent() : features(0), enabled(false) {
  }
  // 保留原操作的掩码与开关，不展开为多个事件。
  UpdateFeaturesEvent(uint64_t op_tid, uint64_t _features, bool _enabled)
    : OpEventBase(op_tid), features(_features), enabled(_enabled) {
  }

  // 将开关写在位掩码之后。
  void encode(bufferlist& bl) const;
  // 恢复本次变更的范围和方向。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 设置镜像元数据需要把值本身带到回放端。
struct MetadataSetEvent : public OpEventBase {
  // 设置类型要求键后还跟有值。
  static const EventType TYPE = EVENT_TYPE_METADATA_SET;

  // 镜像元数据中的目标键。
  std::string key;
  // 要写入的完整值，空值与删除键含义不同。
  std::string value;

  // 构造尚未解码的键值对。
  MetadataSetEvent() {
  }
  // 将本次设置的键值与操作编号一起保留。
  MetadataSetEvent(uint64_t op_tid, const std::string &_key, const std::string &_value)
    : OpEventBase(op_tid), key(_key), value(_value) {
  }

  // 依次写入操作编号、键和值。
  void encode(bufferlist& bl) const;
  // 从同一条记录恢复设置操作所需的键值对。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 移除镜像元数据只需标明要删除的键。
struct MetadataRemoveEvent : public OpEventBase {
  // 删除编号让读端在键之后停止取值。
  static const EventType TYPE = EVENT_TYPE_METADATA_REMOVE;

  // 要从镜像元数据中移除的键名。
  std::string key;

  // 为解码预留空键名。
  MetadataRemoveEvent() {
  }
  // 保存删除目标，无需复制旧值。
  MetadataRemoveEvent(uint64_t op_tid, const std::string &_key)
    : OpEventBase(op_tid), key(_key) {
  }

  // 将键作为唯一的删除参数写入。
  void encode(bufferlist& bl) const;
  // 读取操作编号和键后即完成负载解析。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 未识别的事件只作占位，回放器可跳过它继续处理后续记录。
struct UnknownEvent {
  // 哨兵值仅表示未知，未保留原始类型编号。
  static const EventType TYPE = static_cast<EventType>(-1);

  // 占位对象没有原始负载，尝试重新编码会中止进程。
  void encode(bufferlist& bl) const;
  // 不解析未知字段，由外层按记录长度越过剩余内容。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 每条日志只承载一种具体事件，持久化时使用各类型的显式编号。
using Event = std::variant<AioDiscardEvent,
                           AioWriteEvent,
                           AioFlushEvent,
                           OpFinishEvent,
                           SnapCreateEvent,
                           SnapRemoveEvent,
                           SnapRenameEvent,
                           SnapProtectEvent,
                           SnapUnprotectEvent,
                           SnapRollbackEvent,
                           RenameEvent,
                           ResizeEvent,
                           FlattenEvent,
                           DemotePromoteEvent,
                           SnapLimitEvent,
                           UpdateFeaturesEvent,
                           MetadataSetEvent,
                           MetadataRemoveEvent,
                           AioWriteSameEvent,
                           AioCompareAndWriteEvent,
                           UnknownEvent>;

// 单条镜像日志把操作负载和回放时间信息分段保存。
struct EventEntry {
  // 供写请求切分时预留事件和元数据两段的固定字节预算。
  static uint32_t get_fixed_size() {
    return EVENT_FIXED_SIZE + METADATA_FIXED_SIZE;
  }

  // 默认以未知事件占位，避免误把空记录当成丢弃请求。
  EventEntry() : event(UnknownEvent()) {
  }
  // 调用方可附带事件发生时间，省略时使用零时间。
  EventEntry(const Event &_event, const utime_t &_timestamp = utime_t())
    : event(_event), timestamp(_timestamp) {
  }

  // 回放器按当前变体分派实际操作。
  Event event;
  // 事件时间供镜像端计算延迟回放的等待时长。
  utime_t timestamp;

  // 取得当前负载的协议编号，避免依赖变体下标。
  EventType get_event_type() const;

  // 先封装事件，再追加独立的时间元数据段。
  void encode(bufferlist& bl) const;
  // 按类型和版本解析单条事件，并兼容没有时间段的旧格式。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<EventEntry> generate_test_instances();

private:
  // 追加方为事件段预留的固定字节数，不含具体操作参数。
  static const uint32_t EVENT_FIXED_SIZE = 14; /// version encoding, type
  // 时间段的预算包含版本头和时间戳。
  static const uint32_t METADATA_FIXED_SIZE = 14; /// version encoding, timestamp

  // 单独封装时间，避免改变事件体长度的含义。
  void encode_metadata(bufferlist& bl) const;
  // 在事件体结束位置读取时间段自己的版本头。
  void decode_metadata(bufferlist::const_iterator& it);
};

// Journal Client data structures

// 客户端注册数据按角色选择格式，与日志事件编号分别解释。
enum ClientMetaType : uint32_t {
  // 镜像自身保存标签类别及重新同步请求。
  IMAGE_CLIENT_META_TYPE       = 0,
  // 镜像对端保存复制阶段与同步断点。
  MIRROR_PEER_CLIENT_META_TYPE = 1,
  // 命令行客户端没有角色专用字段。
  CLI_CLIENT_META_TYPE         = 2
};

// 镜像客户端的注册信息用于打开正确的标签链和检查重新同步请求。
struct ImageClientMeta {
  // 编码时标识当前记录属于镜像自身。
  static const ClientMetaType TYPE = IMAGE_CLIENT_META_TYPE;

  // 创建首个标签后取得的类别，打开日志时据此筛选标签。
  uint64_t tag_class = 0;
  // 置位表示请求重新同步，不表示数据复制已完成。
  bool resync_requested = false;

  // 解码前默认没有重新同步请求。
  ImageClientMeta() {
  }
  // 新建日志时用分配到的类别注册镜像客户端。
  ImageClientMeta(uint64_t tag_class) : tag_class(tag_class) {
  }

  // 一并保存标签类别和重新同步请求位。
  void encode(bufferlist& bl) const;
  // 读出客户端状态供打开和刷新流程检查。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 日志镜像建立初始副本时，以快照范围和连续复制进度记录断点。
struct MirrorPeerSyncPoint {
  // 可选编号区分尚无完成对象与已完成第零号对象。
  typedef boost::optional<uint64_t> ObjectNumber;

  // 同步点保存的快照命名空间，当前 ImageSync 查找快照时显式使用用户命名空间。
  cls::rbd::SnapshotNamespace snap_namespace;
  // 本轮复制要达到的快照名称。
  std::string snap_name;
  // 增量复制的起始快照名，空串表示未指定起始快照。
  std::string from_snap_name;
  // 已连续完成的最后一个对象编号，恢复时从下一号开始。
  ObjectNumber object_number;

  // 空同步点还没有快照名，也没有可续传的位置。
  MirrorPeerSyncPoint() : MirrorPeerSyncPoint({}, "", "", boost::none) {
  }
  // 未给出起始快照时仍可保留已有的对象进度。
  MirrorPeerSyncPoint(const cls::rbd::SnapshotNamespace& snap_namespace,
		      const std::string &snap_name,
                      const ObjectNumber &object_number)
    : MirrorPeerSyncPoint(snap_namespace, snap_name, "", object_number) {
  }
  // 完整记录起止快照及该区间内的复制断点。
  MirrorPeerSyncPoint(const cls::rbd::SnapshotNamespace& snap_namespace,
		      const std::string &snap_name,
                      const std::string &from_snap_name,
                      const ObjectNumber &object_number)
    : snap_namespace(snap_namespace), snap_name(snap_name),
    from_snap_name(from_snap_name), object_number(object_number) {
  }

  // 只有快照范围、命名空间和可选对象编号都相同才是同一断点。
  inline bool operator==(const MirrorPeerSyncPoint &sync) const {
    return (snap_name == sync.snap_name &&
            from_snap_name == sync.from_snap_name &&
            object_number == sync.object_number &&
	    snap_namespace == sync.snap_namespace);
  }

  // 在两个名称和可选编号之后追加命名空间。
  void encode(bufferlist& bl) const;
  // 按外层客户端版本判断是否存在命名空间。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 日志镜像区分快照数据同步和后续日志回放两个阶段。
enum MirrorPeerState {
  // 仍须按同步点复制镜像对象。
  MIRROR_PEER_STATE_SYNCING,
  // 同步完成且同步点已清空后可转入日志回放。
  MIRROR_PEER_STATE_REPLAYING
};

// 镜像对端把恢复复制所需的状态保存在源端日志的客户端记录中。
struct MirrorPeerClientMeta {
  // 有序保存当前及后续同步范围，队首用于当前复制。
  typedef std::list<MirrorPeerSyncPoint> SyncPoints;

  // 标明后续字段由镜像对端协议解释。
  static const ClientMetaType TYPE = MIRROR_PEER_CLIENT_META_TYPE;

  // 对端注册的目标镜像标识，用于关联本地副本。
  std::string image_id;
  // 新对端默认先同步，再根据已保存的阶段决定是否进入回放。
  MirrorPeerState state = MIRROR_PEER_STATE_SYNCING; ///< replay state
  // 已记录的最大同步对象数，按最后完成编号加一更新，不能当作下一条日志位置。
  uint64_t sync_object_count = 0; ///< maximum number of objects ever sync'ed
  // 每个同步点各自保存复制区间和进度，切换快照时可同时保留两个。
  SyncPoints sync_points;         ///< max two in-use snapshots for sync
  // 以日志源端快照编号为键，映射到复制目标端的快照编号。
  SnapSeqs snap_seqs;             ///< local to peer snap seq mapping

  // 默认构造供客户端记录解码，初始无同步点。
  MirrorPeerClientMeta() {
  }
  // 建立对端记录时可带入已有断点及快照映射。
  MirrorPeerClientMeta(const std::string &image_id,
                       const SyncPoints &sync_points = SyncPoints(),
                       const SnapSeqs &snap_seqs = SnapSeqs())
    : image_id(image_id), sync_points(sync_points), snap_seqs(snap_seqs) {
  }

  // 比较复制状态时同时检查镜像身份、阶段、计数、断点和映射。
  inline bool operator==(const MirrorPeerClientMeta &meta) const {
    return (image_id == meta.image_id &&
            state == meta.state &&
            sync_object_count == meta.sync_object_count &&
            sync_points == meta.sync_points &&
            snap_seqs == meta.snap_seqs);
  }

  // 按列表顺序保存所有断点，最后写快照编号映射。
  void encode(bufferlist& bl) const;
  // 先恢复阶段和数量，再逐项解析同步点及映射。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 命令行客户端使用仅含角色编号的注册格式。
struct CliClientMeta {
  // 通过类型编号即可辨认此客户端。
  static const ClientMetaType TYPE = CLI_CLIENT_META_TYPE;

  // 角色之外无字段需要持久化。
  void encode(bufferlist& bl) const;
  // 无需从客户端负载再取数据。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 无法识别的客户端角色保留为独立占位类型。
struct UnknownClientMeta {
  // 未知哨兵不代表可注册的客户端角色。
  static const ClientMetaType TYPE = static_cast<ClientMetaType>(-1);

  // 原始未知字段未保留，禁止将占位对象写回。
  void encode(bufferlist& bl) const;
  // 由外层长度界定未知负载的结束位置。
  void decode(__u8 version, bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 一个注册客户端只对应一种角色的元数据。
using ClientMeta = std::variant<ImageClientMeta,
                                MirrorPeerClientMeta,
                                CliClientMeta,
                                UnknownClientMeta>;

// 客户端注册和进度更新共用这层带版本的封装。
struct ClientData {
  // 默认变体为镜像客户端，解码时按实际角色替换。
  ClientData() {
  }
  // 封装待注册或更新的角色数据。
  ClientData(const ClientMeta &client_meta) : client_meta(client_meta) {
  }

  // 读取方须确认角色后再解释其中的同步状态或标签类别。
  ClientMeta client_meta;

  // 返回当前角色的协议编号。
  ClientMetaType get_client_meta_type() const;

  // 把角色编号和负载写入同一版本段。
  void encode(bufferlist& bl) const;
  // 选择目标变体后把记录版本传给具体解码器。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<ClientData> generate_test_instances();
};

// Journal Tag data structures

// 前驱指明新标签与上一段已提交历史的衔接位置。
struct TagPredecessor {
  // 前驱所属的镜像站点，空串按本地解释。
  std::string mirror_uuid; // empty if local
  // 仅为真时后面的两个编号才指向有效提交记录。
  bool commit_valid = false;
  // 前驱提交所在的标签编号。
  uint64_t tag_tid = 0;
  // 该标签内最后提交的条目编号。
  uint64_t entry_tid = 0;

  // 初始标签没有可引用的前驱提交点。
  TagPredecessor() {
  }
  // 将前驱站点和提交坐标作为一组保存。
  TagPredecessor(const std::string &mirror_uuid, bool commit_valid,
                 uint64_t tag_tid, uint64_t entry_tid)
    : mirror_uuid(mirror_uuid), commit_valid(commit_valid), tag_tid(tag_tid),
      entry_tid(entry_tid) {
  }

  // 比较整组前驱字段，即使有效位为假也会比较两个编号。
  inline bool operator==(const TagPredecessor &rhs) const {
    return (mirror_uuid == rhs.mirror_uuid &&
            commit_valid == rhs.commit_valid &&
            tag_tid == rhs.tag_tid &&
            entry_tid == rhs.entry_tid);
  }

  // 按固定顺序保存前驱身份、有效位和提交坐标。
  void encode(bufferlist& bl) const;
  // 无论有效位如何都消费两个编号以保持游标对齐。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;
};

// 每个标签描述本次独占锁期间的属主及其承接的提交历史。
struct TagData {
  // owner of the tag (exclusive lock epoch)
  // 空串代表本地，孤立标签使用专门标记，不能当作本地属主。
  std::string mirror_uuid; // empty if local

  // mapping to last committed record of previous tag
  // 记录上一段历史的交接点，与当前标签自身编号分开。
  TagPredecessor predecessor;

  // 为解码准备默认属主和无效前驱。
  TagData() {
  }
  // 只指定属主时不从旧日志继承提交坐标。
  TagData(const std::string &mirror_uuid) : mirror_uuid(mirror_uuid) {
  }
  // 建立新标签时可显式指向另一站点的已提交条目。
  TagData(const std::string &mirror_uuid,
          const std::string &predecessor_mirror_uuid,
          bool predecessor_commit_valid,
          uint64_t predecessor_tag_tid, uint64_t predecessor_entry_tid)
    : mirror_uuid(mirror_uuid),
      predecessor(predecessor_mirror_uuid, predecessor_commit_valid,
                  predecessor_tag_tid, predecessor_entry_tid) {
  }

  // 先保存当前属主，再嵌入完整前驱记录。
  void encode(bufferlist& bl) const;
  // 依次恢复当前属主和历史衔接信息。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<TagData> generate_test_instances();
};

std::ostream &operator<<(std::ostream &out, const EventType &type);
std::ostream &operator<<(std::ostream &out, const ClientMetaType &type);
std::ostream &operator<<(std::ostream &out, const ImageClientMeta &meta);
std::ostream &operator<<(std::ostream &out, const MirrorPeerSyncPoint &sync);
std::ostream &operator<<(std::ostream &out, const MirrorPeerState &meta);
std::ostream &operator<<(std::ostream &out, const MirrorPeerClientMeta &meta);
std::ostream &operator<<(std::ostream &out, const TagPredecessor &predecessor);
std::ostream &operator<<(std::ostream &out, const TagData &tag_data);

// 日志通过监听接口通知上层关闭、升主和重新同步请求。
struct Listener {
  // 允许经监听接口析构具体实现。
  virtual ~Listener() {
  }

  /// invoked when journal close is requested
  // 通知监听者日志正在请求关闭，调用时尚不能推断关闭已完成。
  virtual void handle_close() = 0;

  /// invoked when journal is promoted to primary
  // 刷新标签发现属主从非本地转为本地时通知。
  virtual void handle_promoted() = 0;

  /// invoked when journal resync is requested
  // 刷新时未触发升主通知且检测到重新同步请求时调用。
  virtual void handle_resync() = 0;
};

// 为事件、客户端和标签提供统一的缓冲区编解码入口。
WRITE_CLASS_ENCODER(EventEntry);
WRITE_CLASS_ENCODER(ClientData);
WRITE_CLASS_ENCODER(TagData);

} // namespace journal
} // namespace librbd

#endif // CEPH_LIBRBD_JOURNAL_TYPES_H
