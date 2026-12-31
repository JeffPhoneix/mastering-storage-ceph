/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once
#include "QuiesceDb.h"
#include "include/encoding.h"
#include <stdint.h>

// 将成员任期和集合变更序号作为一对版本信息发送。
inline void encode(QuiesceDbVersion const& v, bufferlist& bl, uint64_t features = 0)
{
  // 结构版本与最低兼容版本均为一，区别于载荷中的数据库版本。
  ENCODE_START(1, 1, bl);
  // 先写成员映射任期，再写该视图的变更进度。
  encode(v.epoch, bl, features);
  encode(v.set_version, bl, features);
  // 回填本结构长度，供接收方定位下一字段。
  ENCODE_FINISH(bl);
}

// 按写入顺序恢复数据库版本，供接收方核对任期和进度。
inline void decode(QuiesceDbVersion& v, bufferlist::const_iterator& p)
{
  // 检查兼容版本并确定本结构的读取边界。
  DECODE_START(1, p);
  decode(v.epoch, p);
  decode(v.set_version, p);
  // 核对读取位置并越过本版未识别的尾部字段。
  DECODE_FINISH(p);
}

// 状态在消息中固定占一个字节，枚举顺序同时决定线上数值。
inline void encode(QuiesceState const & state, bufferlist& bl, uint64_t features=0)
{
  // 编译期检查状态上界能否放进原有字段宽度。
  static_assert(QuiesceState::QS__MAX <= UINT8_MAX);
  uint8_t v = (uint8_t)state;
  encode(v, bl, features);
}

// 只恢复枚举数值，根能否使用该状态由业务层另行校验。
inline void decode(QuiesceState & state, bufferlist::const_iterator& p)
{
  uint8_t v = 0;
  decode(v, p);
  // 强制转换本身不会过滤集合专属状态。
  state = (QuiesceState)v;
}

// 时长按无符号纳秒计数传输，保留最大时长的特殊值。
inline void encode(QuiesceTimeInterval const & interval, bufferlist& bl, uint64_t features=0)
{
  encode(interval.count(), bl, features);
}

// 按静默时钟的计数类型读取，双方必须约定相同的时间单位。
inline void decode(QuiesceTimeInterval & interval, bufferlist::const_iterator& p)
{
  QuiesceClock::rep count;
  decode(count, p);
  // 直接用计数构造时长，无需按命令接口的秒数换算。
  interval = QuiesceTimeInterval { count };
}

// 一起传输状态与进入该状态时的数据库年龄。
inline void encode(RecordedQuiesceState const& rstate, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  encode(rstate.state, bl, features);
  // 写入相对年龄的纳秒数，接管者可沿用原来的计时起点。
  encode(rstate.at_age.count(), bl, features);
  ENCODE_FINISH(bl);
}

// 还原状态记录，避免将消息到达时刻当成状态变更时刻。
inline void decode(RecordedQuiesceState& rstate, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(rstate.state, p);
  // 时长解码器按原始计数读取编码端写入的年龄。
  decode(rstate.at_age, p);
  DECODE_FINISH(p);
}

// 成员状态和是否参与集合分别编码，排除后仍保留历史状态。
inline void encode(QuiesceSet::MemberInfo const& member, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  encode(member.rstate, bl, features);
  // 排除位决定接收方汇总进度时是否跳过该根。
  encode(member.excluded, bl, features);
  ENCODE_FINISH(bl);
}

// 恢复单个集合内的成员记录，同一根在其它集合可有不同标志。
inline void decode(QuiesceSet::MemberInfo& member, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(member.rstate, p);
  // 读完状态后还要恢复排除位，防止旧成员重新参与静默。
  decode(member.excluded, p);
  DECODE_FINISH(p);
}

// 复制完整集合记录，使新管理器能够继续判断状态和期限。
inline void encode(QuiesceSet const& set, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  // 先写集合最近变更的版本，再写集合阶段及时间基准。
  encode(set.version, bl, features);
  encode(set.rstate, bl, features);
  // 成员静默超时和集合过期时长依次写入，两者计时起点不同。
  ::encode(set.timeout, bl, features);
  ::encode(set.expiration, bl, features);
  // 逐根携带成员进度和排除标志，保留重建集合所需的信息。
  encode(set.members, bl, features);
  ENCODE_FINISH(bl);
}

// 按集合格式恢复版本、状态、两种时限和根索引。
inline void decode(QuiesceSet& set, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(set.version, p);
  decode(set.rstate, p);
  // 两个字段类型相同，必须保持先超时后过期的顺序。
  ::decode(set.timeout, p);
  ::decode(set.expiration, p);
  // 恢复全部成员后才有足够信息重新汇总集合进度。
  decode(set.members, p);
  DECODE_FINISH(p);
}

// 将一次集合请求的控制字、条件、等待预算和根列表编码在同一结构中。
inline void encode(QuiesceDbRequest const& req, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  // 传输完整控制字以同时保留根操作和附加标志。
  encode(req.control.raw, bl, features);
  // 可选字段区分省略与显式给值，尤其要保留值为零的条件版本。
  encode(req.set_id, bl);
  encode(req.if_version, bl);
  // 分别编码静默、过期和本次调用等待的时长。
  encode(req.timeout, bl);
  encode(req.expiration, bl);
  encode(req.await, bl);
  // 根表为空也必须写入，接收方据此区分重置和释放等动作。
  encode(req.roots, bl);
  ENCODE_FINISH(bl);
}

// 恢复请求表示，目标与动作是否合法仍由执行请求的管理器检查。
inline void decode(QuiesceDbRequest& req, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  // 先读操作和标志，再恢复可选的目标及其版本条件。
  decode(req.control.raw, p);
  decode(req.set_id, p);
  decode(req.if_version, p);
  // 按约定次序恢复三个独立的时间选项，保留未设置状态。
  decode(req.timeout, p);
  decode(req.expiration, p);
  decode(req.await, p);
  // 读完根表才可结合控制字确定实际动作。
  decode(req.roots, p);
  DECODE_FINISH(p);
}

// 将清单生成时的版本、数据库年龄和选中的集合一起复制。
inline void encode(QuiesceDbListing const& listing, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  encode(listing.db_version, bl, features);
  // 即使只发送增量，也要提供与记录匹配的相对时间基准。
  ::encode(listing.db_age, bl, features);
  encode(listing.sets, bl, features);
  ENCODE_FINISH(bl);
}

// 恢复清单内容，是否接受该任期的更新留给管理器决定。
inline void decode(QuiesceDbListing& listing, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(listing.db_version, p);
  // 数据库年龄配合集合内的相对时间用于接管后继续计时。
  ::decode(listing.db_age, p);
  decode(listing.sets, p);
  DECODE_FINISH(p);
}

// 在清单外层记录来源，使领导者能够区分各成员的接管答复。
inline void encode(QuiesceDbPeerListing const& listing, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  // 发送者使用全局编号，内层数据库版本另行编码。
  encode(listing.origin, bl, features);
  encode(listing.db, bl, features);
  ENCODE_FINISH(bl);
}

// 先还原发送者再解码完整清单，供消息分派层整体提交。
inline void decode(QuiesceDbPeerListing& listing, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(listing.origin, p);
  // 内层清单自带结构边界和数据库版本。
  decode(listing.db, p);
  DECODE_FINISH(p);
}

// 根视图只传阶段和剩余时长，无需携带所属集合的整个记录。
inline void encode(QuiesceMap::RootInfo const& root, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  encode(root.state, bl, features);
  // 剩余时长允许接收代理按本地时钟建立截止点。
  ::encode(root.ttl, bl, features);
  ENCODE_FINISH(bl);
}

// 恢复单根报告，状态是否合法仍需按根的取值范围判断。
inline void decode(QuiesceMap::RootInfo& root, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(root.state, p);
  // 保留发送端给出的剩余时长，此处不扣减传输时间。
  ::decode(root.ttl, p);
  DECODE_FINISH(p);
}

// 将根表与对应版本一同发送，空差异表也需要携带版本。
inline void encode(QuiesceMap const& map, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  encode(map.db_version, bl, features);
  // 每个根键后跟状态和剩余时间，确认方向只列出差异。
  encode(map.roots, bl, features);
  ENCODE_FINISH(bl);
}

// 恢复版本对应的根映射，供上层按通知或确认语义使用。
inline void decode(QuiesceMap& map, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(map.db_version, p);
  // 空根表仍保留先前读出的版本信息。
  decode(map.roots, p);
  DECODE_FINISH(p);
}

// 给差异表加上发送者身份，便于领导者按成员记录最新报告。
inline void encode(QuiesceDbPeerAck const& ack, bufferlist& bl, uint64_t features = 0)
{
  ENCODE_START(1, 1, bl);
  encode(ack.origin, bl, features);
  // 版本位于内层差异表，外层只补充报告来源。
  encode(ack.diff_map, bl, features);
  ENCODE_FINISH(bl);
}

// 从确认消息恢复成员身份及其针对某一版本的差异。
inline void decode(QuiesceDbPeerAck& ack, bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(ack.origin, p);
  // 内层解码完成后，管理器才能按来源和版本核对进度。
  decode(ack.diff_map, p);
  DECODE_FINISH(p);
}
