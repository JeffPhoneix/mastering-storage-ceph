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

#include "LogEvent.h"
#include "common/config.h"
#include "common/debug.h"

#include "MDSRank.h"

// events i know of
#include "events/ESubtreeMap.h"
#include "events/EExport.h"
#include "events/EImportStart.h"
#include "events/EImportFinish.h"
#include "events/EFragment.h"

#include "events/EResetJournal.h"
#include "events/ESession.h"
#include "events/ESessions.h"

#include "events/EUpdate.h"
#include "events/EPeerUpdate.h"
#include "events/EOpen.h"
#include "events/ECommitted.h"
#include "events/EPurged.h"

#include "events/ETableClient.h"
#include "events/ETableServer.h"

#include "events/ENoOp.h"

#include "events/ESegment.h"
#include "events/ELid.h"


#define dout_context g_ceph_context


// 从单条日志记录识别封装格式，再把载荷交给对应子类。
std::unique_ptr<LogEvent> LogEvent::decode_event(bufferlist::const_iterator p)
{
  // parse type, length
  EventType type;
  std::unique_ptr<LogEvent> event;
  using ceph::decode;
  // 首个类型字段在异常捕获范围外，连该字段都不完整时异常会向外传播。
  decode(type, p);

  // 零标记说明真实事件号位于版本封装内。
  if (EVENT_NEW_ENCODING == type) {
    try {
      // 校验外层兼容版本和长度，再读取实际类型。
      DECODE_START(1, p);
      decode(type, p);
      // 内层解码推进本地迭代器，随后结束外层封装。
      event = decode_event(p, type);
      DECODE_FINISH(p);
    }
    // 封装解码异常返回空，重放按配置跳过或报损，格式转写仍复制原字节。
    catch (const buffer::error &e) {
      generic_dout(0) << "failed to decode LogEvent (type maybe " << type << ")" << dendl;
      return NULL;
    }
  } else { // we are using classic encoding
    // 旧格式已经取到真实类型，直接从当前位置解码。
    event = decode_event(p, type);
  }
  return event;
}


std::string_view LogEvent::get_type_str() const
{
  switch(_type) {
  case EVENT_SUBTREEMAP: return "SUBTREEMAP";
  case EVENT_SUBTREEMAP_TEST: return "SUBTREEMAP_TEST";
  case EVENT_EXPORT: return "EXPORT";
  case EVENT_IMPORTSTART: return "IMPORTSTART";
  case EVENT_IMPORTFINISH: return "IMPORTFINISH";
  case EVENT_FRAGMENT: return "FRAGMENT";
  case EVENT_RESETJOURNAL: return "RESETJOURNAL";
  case EVENT_SESSION: return "SESSION";
  case EVENT_SESSIONS_OLD: return "SESSIONS_OLD";
  case EVENT_SESSIONS: return "SESSIONS";
  case EVENT_UPDATE: return "UPDATE";
  case EVENT_PEERUPDATE: return "PEERUPDATE";
  case EVENT_OPEN: return "OPEN";
  case EVENT_COMMITTED: return "COMMITTED";
  case EVENT_PURGED: return "PURGED";
  case EVENT_TABLECLIENT: return "TABLECLIENT";
  case EVENT_TABLESERVER: return "TABLESERVER";
  case EVENT_NOOP: return "NOOP";
  case EVENT_SEGMENT: return "SEGMENT";
  case EVENT_LID: return "LID";

  default:
    generic_dout(0) << "get_type_str: unknown type " << _type << dendl;
    return "UNKNOWN";
  }
}

const std::map<std::string, LogEvent::EventType> LogEvent::types = {
  {"SUBTREEMAP", EVENT_SUBTREEMAP},
  {"SUBTREEMAP_TEST", EVENT_SUBTREEMAP_TEST},
  {"EXPORT", EVENT_EXPORT},
  {"IMPORTSTART", EVENT_IMPORTSTART},
  {"IMPORTFINISH", EVENT_IMPORTFINISH},
  {"FRAGMENT", EVENT_FRAGMENT},
  {"RESETJOURNAL", EVENT_RESETJOURNAL},
  {"SESSION", EVENT_SESSION},
  {"SESSIONS_OLD", EVENT_SESSIONS_OLD},
  {"SESSIONS", EVENT_SESSIONS},
  {"UPDATE", EVENT_UPDATE},
  {"PEERUPDATE", EVENT_PEERUPDATE},
  {"OPEN", EVENT_OPEN},
  {"COMMITTED", EVENT_COMMITTED},
  {"PURGED", EVENT_PURGED},
  {"TABLECLIENT", EVENT_TABLECLIENT},
  {"TABLESERVER", EVENT_TABLESERVER},
  {"NOOP", EVENT_NOOP},
  {"SEGMENT", EVENT_SEGMENT},
  {"LID", EVENT_LID}
};

/*
 * Resolve type string to type enum
 *
 * Return -1 if not found
 */
LogEvent::EventType LogEvent::str_to_type(std::string_view str)
{
  return LogEvent::types.at(std::string(str));
}


// 按磁盘类型构造具体事件，只有完整消费载荷才交给调用方。
std::unique_ptr<LogEvent> LogEvent::decode_event(bufferlist::const_iterator& p, LogEvent::EventType type)
{
  const auto length = p.get_remaining();
  generic_dout(15) << "decode_log_event type " << type << ", size " << length << dendl;
  
  // create event
  std::unique_ptr<LogEvent> le;
  switch (type) {
  // 子树图为重放提供目录权属和主段起点。
  case EVENT_SUBTREEMAP:
    le = std::make_unique<ESubtreeMap>();
    break;
  case EVENT_SUBTREEMAP_TEST: 
    le = std::make_unique<ESubtreeMap>();
    le->set_type(type);
    break;
  // 导出记录与导入的开始、结束记录分别恢复迁移各阶段。
  case EVENT_EXPORT:
    le = std::make_unique<EExport>();
    break;
  case EVENT_IMPORTSTART:
    le = std::make_unique<EImportStart>();
    break;
  case EVENT_IMPORTFINISH:
    le = std::make_unique<EImportFinish>();
    break;
  // 目录分片变化由专门的事件恢复。
  case EVENT_FRAGMENT:
    le = std::make_unique<EFragment>();
    break;
  // 日志重置边界有独立的重放语义。
  case EVENT_RESETJOURNAL:
    le = std::make_unique<EResetJournal>();
    break;
  // 单会话变更与批量恢复使用不同载荷。
  case EVENT_SESSION:
    le = std::make_unique<ESession>();
    break;
  // 旧批量记录复用当前类，但须在解码前切到旧布局。
  case EVENT_SESSIONS_OLD:
    {
      auto e = std::make_unique<ESessions>();
      e->mark_old_encoding();
      // 把已选好布局的实例移交给统一解码路径。
      le = std::move(e);
    }
    break;
  // 当前批量格式使用默认解码布局。
  case EVENT_SESSIONS:
    le = std::make_unique<ESessions>();
    break;
  // 元数据更新通过内嵌载荷重建缓存和段依赖。
  case EVENT_UPDATE:
    le = std::make_unique<EUpdate>();
    break;
  // 协作方的更新有独立于主导方的事务状态。
  case EVENT_PEERUPDATE:
    le = std::make_unique<EPeerUpdate>();
    break;
  // 打开文件记录供恢复时重建相应跟踪状态。
  case EVENT_OPEN:
    le = std::make_unique<EOpen>();
    break;
  // 提交记录用于解除先前更新留下的未提交依赖。
  case EVENT_COMMITTED:
    le = std::make_unique<ECommitted>();
    break;
  // 清除完成记录携带已处理的 inode 范围。
  case EVENT_PURGED:
    le = std::make_unique<EPurged>();
    break;
  // 表客户端和服务端按各自的事务阶段解码。
  case EVENT_TABLECLIENT:
    le = std::make_unique<ETableClient>();
    break;
  case EVENT_TABLESERVER:
    le = std::make_unique<ETableServer>();
    break;
  // 空操作仍需消费其载荷以保持记录边界。
  case EVENT_NOOP:
    le = std::make_unique<ENoOp>();
    break;
  // 普通边界只切段，不能单独提供主段起点。
  case EVENT_SEGMENT:
    le = std::make_unique<ESegment>();
    break;
  // 封口事件是否生效还取决于重放时是否已有段。
  case EVENT_LID:
    le = std::make_unique<ELid>();
    break;
  // 未知编号无法选择载荷布局，向调用者返回空指针。
  default:
    generic_dout(0) << "uh oh, unknown log event type " << type << " length " << length << dendl;
    return nullptr;
  }

  // decode
  try {
    // 虚调用从类型字段之后读入子类数据。
    le->decode(p);
  }
  // 载荷损坏时局部独占指针负责释放尚未完成的实例。
  catch (const buffer::error &e) {
    generic_dout(0) << "failed to decode LogEvent type " << type << dendl;
    return nullptr;
  }

  // 成功路径要求整条记录耗尽，多余字节触发断言。
  ceph_assert(p.end());
  return le;
}

