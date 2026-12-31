// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_OTP_OPS_H
#define CEPH_CLS_OTP_OPS_H

#include "include/types.h"
#include "include/utime.h"
#include "cls/otp/cls_otp_types.h"
#include "include/rados/cls_traits.hpp"

// 单设备创建与批量更新共用设置请求。
struct cls_otp_set_otp_op
{
  // 每项携带完整设备配置，服务端按列表顺序处理。
  std::list<rados::cls::otp::otp_info_t> entries;

  // 第一版请求把整批配置封装在同一个版本段中。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    ENCODE_FINISH(bl);
  }
  // 服务端还原条目列表后再逐项解析种子。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_set_otp_op)

// 校验写入和实际的结果回查都使用这个请求结构。
struct cls_otp_check_otp_op
{
  // 在目标对象内选择设备实例。
  std::string id;
  // 保存待校验的口令文本，回查时无需再次验证。
  std::string val;
  // 关联一次尝试和后续读请求，由客户端生成。
  std::string token;

  // 按设备、口令、令牌的固定顺序编码，供两个阶段复用。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(val, bl);
    encode(token, bl);
    ENCODE_FINISH(bl);
  }
  // 回查也要解出中间的口令字段才能读到末尾的令牌。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(val, bl);
    decode(token, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_check_otp_op)

// 仅含令牌的短请求，当前客户端虽构造它，实际回查仍发送完整请求。
struct cls_otp_get_result_op
{
  // 单独的令牌不包含定位实例所需的设备标识。
  std::string token;

  // 此格式只在版本段内写入令牌。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(token, bl);
    ENCODE_FINISH(bl);
  }
  // 该解码器对应短格式，当前服务端回查入口未使用它。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(token, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_get_result_op)

// 回查方法通过回复体交付业务结论。
struct cls_otp_get_result_reply
{
  // 未命中历史也返回一条带查询令牌的未知记录。
  rados::cls::otp::otp_check_t result;

  // 将记录整体写入回复，保留时间戳与令牌。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(result, bl);
    ENCODE_FINISH(bl);
  }
  // 客户端解出记录后由上层单独判断是否认证成功。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(result, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_get_result_reply)

// 按设备标识批量删除实例的请求。
struct cls_otp_remove_otp_op
{
  // 列表允许重复，服务端按更新后的目录逐项判断。
  std::list<std::string> ids;

  // 删除请求只需编码标识列表，无需种子或校验历史。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(ids, bl);
    ENCODE_FINISH(bl);
  }
  // 还原待删列表，目录成员检查留给删除方法。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(ids, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_remove_otp_op)

// 指定查询和全量枚举共用一个读取请求。
struct cls_otp_get_otp_op
{
  // 默认只查给定标识，置真时以服务端目录为准。
  bool get_all{false};
  // 指定查询按列表顺序收集命中项，空列表本身不触发全量查询。
  std::list<std::string> ids;

  // 即使指定全量读取也在标志后编码列表字段。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(get_all, bl);
    encode(ids, bl);
    ENCODE_FINISH(bl);
  }
  // 先读选择标志再读列表，服务端随后决定是否替换列表。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(get_all, bl);
    decode(ids, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_get_otp_op)

// 配置查询以列表形式返回命中项。
struct cls_otp_get_otp_reply
{
  // 仅含设备配置，不包含尝试记录或上次成功步号。
  std::list<rados::cls::otp::otp_info_t> found_entries;

  // 空列表也有完整的回复编码，表示没有匹配的配置。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(found_entries, bl);
    ENCODE_FINISH(bl);
  }
  // 客户端恢复命中列表，单项接口再将空列表解释为缺失。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(found_entries, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_get_otp_reply)

// 取时请求由目标对象确定执行位置，无需设备参数。
struct cls_otp_get_current_time_op
{
  // 写入空的版本段，使接收方仍可检查请求格式。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    ENCODE_FINISH(bl);
  }
  // 只消费版本封装，不读取设备标识。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_get_current_time_op)

// 返回对象类方法执行期间采集的时刻。
struct cls_otp_get_current_time_reply
{
  // 服务端实时时钟值，与实例的校验时间戳使用相同时间类型。
  ceph::real_time time;

  // 将采样时刻封装进第一版取时回复。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(time, bl);
    ENCODE_FINISH(bl);
  }
  // 读取服务端时刻，客户端无需根据步长换算。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(time, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_otp_get_current_time_reply)

namespace rados::cls::otp {
// 为客户端调用和服务端注册提供共同的类标识。
struct ClassId {
  // 线上类名与对象类装载名一致。
  static constexpr auto name = "otp";
};
namespace method {
// 设置要读取旧实例并写入配置和目录。
constexpr auto set = ClsMethod<RdWrTag, ClassId>("otp_set");
// 配置查询只读目录和实例。
constexpr auto get = ClsMethod<RdTag, ClassId>("otp_get");
// 校验会改变尝试历史，必须允许读写。
constexpr auto check = ClsMethod<RdWrTag, ClassId>("otp_check");
// 回查不持久化过期记录的清理结果。
constexpr auto get_result = ClsMethod<RdTag, ClassId>("otp_get_result");
// 删除先查目录再移除键并更新目录。
constexpr auto remove = ClsMethod<RdWrTag, ClassId>("otp_remove");
// 取时方法名不带 otp_ 前缀，注册为只读方法。
constexpr auto get_current_time = ClsMethod<RdTag, ClassId>("get_current_time");
}
}

#endif
