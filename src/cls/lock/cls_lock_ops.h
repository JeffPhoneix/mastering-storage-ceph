// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_LOCK_OPS_H
#define CEPH_CLS_LOCK_OPS_H

#include "include/types.h"
#include "include/utime.h"
#include "cls/lock/cls_lock_types.h"
#include "include/rados/cls_traits.hpp"

// 新申请和续约共用一份报文，服务端根据标志和当前持有者决定结果。
struct cls_lock_lock_op
{
  // 对象内的非空锁名，目标对象由外层操作指定。
  std::string name;
  // 请求共享、普通独占或临时独占。
  ClsLockType type;
  // 与请求来源实体共同标识本次申请。
  std::string cookie;
  // 当前还有持有者时必须与锁上保存的标签相同。
  std::string tag;
  // 随持有记录返回的说明，不用作身份条件。
  std::string description;
  // 相对租期以秒和纳秒表示，零表示无期限。
  utime_t duration;
  // 零表示普通申请，允许续约和强制续约两位不能同时设置。
  uint8_t flags;

  // 默认未选模式，发送前须由申请方指定有效类型。
  cls_lock_lock_op() : type(ClsLockType::NONE), flags(0) {}

  // 按第一版协议封装申请参数，持有者实体由服务端另取。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    // 锁名在前，紧随其后的是固定一字节的模式。
    encode(name, bl);
    uint8_t t = (uint8_t)type;
    encode(t, bl);
    // 凭据和标签分别限定持有者与整把锁。
    encode(cookie, bl);
    encode(tag, bl);
    encode(description, bl);
    // 报文尾部携带相对时长和重复申请策略。
    encode(duration, bl);
    encode(flags, bl);
    ENCODE_FINISH(bl);
  }
  // 服务端按同一顺序还原请求，格式错误交由入口转换为 EINVAL。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(name, bl);
    uint8_t t;
    // 先读取单字节，再由申请逻辑检查枚举是否受支持。
    decode(t, bl);
    type = (ClsLockType)t;
    // 恢复身份条件与本次持有者说明。
    decode(cookie, bl);
    decode(tag, bl);
    decode(description, bl);
    // 续约策略和期限一起交给 lock_obj 判断。
    decode(duration, bl);
    decode(flags, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_lock_lock_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_lock_lock_op)

// 普通释放只传锁名和凭据，目标实体取自请求来源。
struct cls_lock_unlock_op
{
  // 指定对象内待释放的锁。
  std::string name;
  // 匹配该实体名下要删除的记录。
  std::string cookie;

  // 先构造空字符串，供调用方填入或解码覆盖。
  cls_lock_unlock_op() {}

  // 普通释放报文省去实体字段。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    // 先确定锁属性，再写入持有者凭据。
    encode(name, bl);
    encode(cookie, bl);
    ENCODE_FINISH(bl);
  }
  // 服务端解析释放目标后还需补上请求实体。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(name, bl);
    // 凭据按原值匹配，不能以空串代替任意凭据。
    decode(cookie, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_lock_unlock_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_lock_unlock_op)

// 强制释放报文显式携带目标客户端。
struct cls_lock_break_op
{
  // 选择要修改的锁属性。
  std::string name;
  // 目标实体可以与发起强制释放的实体不同。
  entity_name_t locker;
  // 限定目标实体的具体记录，避免误删其他共享项。
  std::string cookie;

  // 目标身份由组包方或解码器随后补齐。
  cls_lock_break_op() {}

  // 线上顺序为锁名、实体、凭据，与客户端函数的入参顺序不同。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(name, bl);
    // 显式编码目标实体是与普通释放报文的区别。
    encode(locker, bl);
    encode(cookie, bl);
    ENCODE_FINISH(bl);
  }
  // 解码出的实体和凭据直接用于查表。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(name, bl);
    // 从报文读取目标，不从连接来源推断。
    decode(locker, bl);
    decode(cookie, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_lock_break_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_lock_break_op)

// 查询只选择锁名，服务端返回该锁下全部有效记录。
struct cls_lock_get_info_op
{
  // 由服务端补上属性前缀。
  std::string name;

  // 默认构造后由查询方写入名称。
  cls_lock_get_info_op() {}

  // 查询输入仅封装一个字符串。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(name, bl);
    ENCODE_FINISH(bl);
  }
  // 从输入恢复锁名，查询不要求调用者自身持锁。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(name, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_lock_get_info_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_lock_get_info_op)

// 查询回复将过滤后的持有者与锁级信息一起返回。
struct cls_lock_get_info_reply
{
  // 按实体和凭据区分有效租约，空表表示当前无人持有。
  std::map<rados::cls::lock::locker_id_t, rados::cls::lock::locker_info_t> lockers;
  // 可能是上次持锁模式，不能据此推断表非空。
  ClsLockType lock_type;
  // 返回锁上保存的共同标签，可能为空串。
  std::string tag;

  // 未填入实际状态前以未指定模式初始化。
  cls_lock_get_info_reply() : lock_type(ClsLockType::NONE) {}

  // 根据请求方支持的特性编码回复中的地址。
  void encode(ceph::buffer::list &bl, uint64_t features) const {
    ENCODE_START(1, 1, bl);
    // 持有者表排在模式和标签之前，客户端必须先解析整表。
    encode(lockers, bl, features);
    // 模式沿用属性中的单字节表示。
    uint8_t t = (uint8_t)lock_type;
    encode(t, bl);
    encode(tag, bl);
    ENCODE_FINISH(bl);
  }
  // 客户端完整解码后再按需分发各输出字段。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    // 即使调用者只需要标签也要先消费持有者表。
    decode(lockers, bl);
    uint8_t t;
    decode(t, bl);
    // 还原具体模式，保留两种独占之间的区别。
    lock_type = (ClsLockType)t; 
    decode(tag, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_lock_get_info_reply> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(cls_lock_get_info_reply)

// 枚举回复只给出名称，不表达持有者数量。
struct cls_lock_list_locks_reply
{
  // 从属性键去掉前缀得到，可能包含已释放的普通锁。
  std::list<std::string> locks;

  // 无匹配属性时仍可编码空列表。
  cls_lock_list_locks_reply() {}

  // 将名称列表作为一个带版本的回复写入输出缓冲区。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(locks, bl);
    ENCODE_FINISH(bl);
  }
  // 客户端按列表格式消费回复，无需解码持有者信息。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(locks, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_lock_list_locks_reply> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_lock_list_locks_reply)

// 断言报文描述当前操作依赖的持锁条件。
struct cls_lock_assert_op
{
  // 在目标对象上检查的锁名。
  std::string name;
  // 要求与已存模式完全相同。
  ClsLockType type;
  // 与请求来源合成必须存在的持有者键。
  std::string cookie;
  // 预期的锁级标签，空串也参与比较。
  std::string tag;

  // 默认模式不能通过服务端断言参数校验。
  cls_lock_assert_op() : type(ClsLockType::NONE) {}

  // 断言只需身份和模式条件，不携带新租期。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(name, bl);
    // 将预期模式压成协议规定的一字节。
    uint8_t t = (uint8_t)type;
    encode(t, bl);
    // 同时发送持有者凭据和锁级标签。
    encode(cookie, bl);
    encode(tag, bl);
    ENCODE_FINISH(bl);
  }
  // 服务端解出预期条件，再与过滤后的当前状态比较。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(name, bl);
    uint8_t t;
    decode(t, bl);
    // 类型转换后仍需检查模式合法性。
    type = (ClsLockType)t;
    decode(cookie, bl);
    decode(tag, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_lock_assert_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_lock_assert_op)

// 用原持锁条件限定一次凭据替换。
struct cls_lock_set_cookie_op
{
  // 定位待更新的锁属性。
  std::string name;
  // 旧锁必须仍是该模式。
  ClsLockType type;
  // 旧凭据用于确认请求者仍持锁。
  std::string cookie;
  // 标签必须与现存锁一致。
  std::string tag;
  // 新凭据在同一实体下必须尚未使用。
  std::string new_cookie;

  // 默认未指定旧锁模式，组包方需显式赋值。
  cls_lock_set_cookie_op() : type(ClsLockType::NONE) {}

  // 在与断言相同的条件字段之后追加新凭据。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(name, bl);
    // 模式以单字节写入，随后才是旧身份条件。
    uint8_t t = (uint8_t)type;
    encode(t, bl);
    encode(cookie, bl);
    encode(tag, bl);
    // 新凭据置于末尾，不能与查找用的旧凭据对调。
    encode(new_cookie, bl);
    ENCODE_FINISH(bl);
  }
  // 一次解出更新前提和目标键，避免分两次请求检查与替换。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(name, bl);
    uint8_t t;
    decode(t, bl);
    type = (ClsLockType)t;
    // 先还原旧凭据和标签以校验原持有关系。
    decode(cookie, bl);
    decode(tag, bl);
    // 新凭据只用于检查键冲突和重新插入。
    decode(new_cookie, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_lock_set_cookie_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_lock_set_cookie_op)

namespace rados::cls::lock {
// 客户端构造类调用和服务端注册方法共用此类标识。
struct ClassId {
  // 线上类名与加载入口 CLS_INIT 对应。
  static constexpr auto name = "lock";
};

namespace method {
// 申请读取并更新属性，声明读写和提升标志。
constexpr auto lock = ClsMethod<RdWrPromoteTag, ClassId>("lock");
// 普通释放可能删除临时对象，同样需要写权限。
constexpr auto unlock = ClsMethod<RdWrPromoteTag, ClassId>("unlock");
// 强制释放需要读写，未声明提升标志。
constexpr auto break_lock = ClsMethod<RdWrTag, ClassId>("break_lock");
// 查询只读，过滤过期项时不能删除对象。
constexpr auto get_info = ClsMethod<RdTag, ClassId>("get_info");
// 枚举只访问属性集合。
constexpr auto list_locks = ClsMethod<RdTag, ClassId>("list_locks");
// 断言带提升标志但只允许读，不能借此清理临时对象。
constexpr auto assert_locked = ClsMethod<RdPromoteTag, ClassId>("assert_locked");
// 替换凭据声明读写和提升标志，以便检查旧键并写入新键。
constexpr auto set_cookie = ClsMethod<RdWrPromoteTag, ClassId>("set_cookie");
}
}

#endif
