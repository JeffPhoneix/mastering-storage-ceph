// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_LOGEVENT_H
#define CEPH_LOGEVENT_H

// 首字段为零时还要读版本封装，其他值直接作为旧格式的事件号。
#define EVENT_NEW_ENCODING 0 // indicates that the encoding is versioned
#define EVENT_UNUSED       1 // was previously EVENT_STRING

// 这些编号随事件落盘，恢复时据此选择子树、迁移和目录分片的解码器。
#define EVENT_SUBTREEMAP   2
#define EVENT_EXPORT       3
#define EVENT_IMPORTSTART  4
#define EVENT_IMPORTFINISH 5
#define EVENT_FRAGMENT     6

// 日志重置也提供可供重放起步的主段边界。
#define EVENT_RESETJOURNAL 9

// 单会话和两代批量会话分别占用独立编号。
#define EVENT_SESSION      10
#define EVENT_SESSIONS_OLD 11
#define EVENT_SESSIONS     12

// 更新、协作提交和清除记录各自携带不同的恢复信息。
#define EVENT_UPDATE       20
#define EVENT_PEERUPDATE   21
#define EVENT_OPEN         22
#define EVENT_COMMITTED    23
#define EVENT_PURGED       24

// 表事务的客户端和服务端分别恢复各自的进度。
#define EVENT_TABLECLIENT  42
#define EVENT_TABLESERVER  43

#define EVENT_SUBTREEMAP_TEST   50
#define EVENT_NOOP        51

// 普通切段与可作主边界的封口事件需要在重放时区分。
#define EVENT_SEGMENT      100
#define EVENT_LID          101



#include "include/buffer_fwd.h"
#include "include/utime.h"

#include "LogSegmentRef.h"

#include <map>
#include <memory>
#include <ostream>
#include <string>

class MDSRank;
class LogSegment;
class EMetaBlob;

// generic log event
// 统一事件的磁盘封装，并让各子类分别维护在线段依赖和重放状态。
class LogEvent {
public:
  // 事件判别码在日志中占四字节。
  typedef __u32 EventType;
  // 提交与重放两条路径都由日志管理器直接绑定所属段。
  friend class MDLog;

  // 创建时必须给出事件类型，不能把封装标记当成业务事件。
  LogEvent() = delete;
  // 子类在构造时确定将写入事件头的编号。
  explicit LogEvent(int t) : _type(t) {}
  // 排队后事件由提交线程接管，禁止复制或赋值整个事件。
  LogEvent(const LogEvent&) = delete;
  LogEvent& operator=(const LogEvent&) = delete;
  // 经基类指针释放时也要销毁子类持有的载荷。
  virtual ~LogEvent() {}

  std::string_view get_type_str() const;
  static EventType str_to_type(std::string_view str);
  // 读取实际类型以决定重写时是否修正子树图中的过期位置。
  EventType get_type() const { return _type; }
  // 同一载荷类可保留不同的磁盘类型标记。
  void set_type(EventType t) { _type = t; }

  // 返回事件在日志流中的起始字节位置。
  uint64_t get_start_off() const { return _start_off; }
  // 写入取追加前的位置，重放取读取前的位置。
  void set_start_off(uint64_t o) { _start_off = o; }

  // 返回子类记录的事件时间，事件排序仍依据日志顺序。
  utime_t get_stamp() const { return stamp; }
  // 在线入队时采样，早于提交线程实际追加。
  void set_stamp(utime_t t) { stamp = t; }

  // encoding
  // 子类按集群特性编码自身载荷，公共头由外层写入。
  virtual void encode(bufferlist& bl, uint64_t features) const = 0;
  // 从类型字段之后开始消费本类的载荷。
  virtual void decode(bufferlist::const_iterator &) = 0;
  // 成功时移交独占所有权，未知类型返回空，首个类型字段截断则抛出异常。
  static std::unique_ptr<LogEvent> decode_event(bufferlist::const_iterator);
  virtual void dump(Formatter *f) const = 0;

  // 生成可由新旧格式分派入口识别的版本化事件。
  void encode_with_header(bufferlist& bl, uint64_t features) {
    using ceph::encode;
    // 先写零标记，避免把后面的版本信息当成旧类型号。
    encode(EVENT_NEW_ENCODING, bl);
    // 外层版本和长度覆盖真实类型及子类载荷。
    ENCODE_START(1, 1, bl)
    // 恢复端先读类型再构造对应子类。
    encode(_type, bl);
    // 特性掩码交给子类选择可兼容的载荷格式。
    this->encode(bl, features);
    // 用实际写入量回填封装长度。
    ENCODE_FINISH(bl);
  }

  virtual void print(std::ostream& out) const {
    out << "event(" << _type << ")";
  }

  /*** live journal ***/
  /* update_segment() - adjust any state we need to in the LogSegment 
   */
  // 在线提交已绑定段，子类可登记过期前必须满足的依赖。
  virtual void update_segment() { }

  /*** recovery ***/
  /* replay() - replay given event.  this is idempotent.
   */
  // 恢复端要求子类实现可重复应用的操作，遗漏实现会直接中止。
  virtual void replay(MDSRank *m) { ceph_abort(); }

  /**
   * If the subclass embeds a MetaBlob, return it here so that
   * tools can examine metablobs while traversing lists of LogEvent.
   */
  // 没有元数据载荷的事件返回空，提交和格式迁移均需判空。
  virtual EMetaBlob *get_metablob() { return NULL; }

protected:
  // 子类借用日志管理器绑定的段引用来登记依赖。
  LogSegmentRef const& get_segment() const { return _segment; }

  // 事件时间由在线提交设置，是否写入载荷取决于子类。
  utime_t stamp;

private:
  static const std::map<std::string, LogEvent::EventType> types;

  // 已剥离公共头，按已知类型构造对象并推进同一迭代器。
  static std::unique_ptr<LogEvent> decode_event(bufferlist::const_iterator&, EventType);

  // 实际事件编号与外层版本标记分开保存。
  EventType _type = 0;
  // 起始字节偏移在提交或重放时补填，初值零。
  uint64_t _start_off = 0;
  // 持有段的共享引用，异步编码期间仍能更新段末位置。
  LogSegmentRef _segment = nullptr;
};

#endif
