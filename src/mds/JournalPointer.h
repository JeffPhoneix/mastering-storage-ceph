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


#ifndef JOURNAL_POINTER_H
#define JOURNAL_POINTER_H

#include <iosfwd>
#include <list>
#include <string>

#include "common/Formatter.h"
#include "include/fs_types.h" // for inodeno_t
#include "include/encoding.h"

class Context;
class Objecter;

// This always lives in the same location for a given MDS
// instance, it tells the daemon where to look for the journal.
// 每个秩通过固定对象找到当前日志，重写时只需切换其中的两个 inode 号。
class JournalPointer {
  public:
  // 用秩确定对象名，用元数据池确定查找范围。
  JournalPointer(int node_id_, int64_t pool_id_) : node_id(node_id_), pool_id(pool_id_) {}
  // 默认构造只提供空值，解码内容不会补齐对象的定位参数。
  JournalPointer() {}

  // 版本一的载荷只保存日志位置，池和秩由打开方提供。
  void encode(bufferlist &bl) const {
    ENCODE_START(1, 1, bl);
    // 先写当前日志，再写重写过程中需要清理的另一份日志。
    encode(front, bl);
    encode(back, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入顺序恢复两个位置，缓冲区异常交给读取入口处理。
  void decode(bufferlist::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(front, bl);
    decode(back, bl);
    DECODE_FINISH(bl);
  }

  // 阻塞到整对象读取结束，调用方需区分对象不存在与内容损坏。
  int load(Objecter *objecter);
  // 重写线程用返回值确认指针写入结果，再决定能否进入下一步。
  int save(Objecter *objecter) const;
  // 创建日志时把写入结果交给汇聚回调，调用者无需保留本对象。
  void save(Objecter *objecter, Context *completion) const;

  // 只有两端都为零才算空，单独清零后端表示没有待清理日志。
  bool is_null() const {
    return front == 0 && back == 0;
  }

  void dump(Formatter *f) const {
    f->open_object_section("journal_pointer");
    {
      f->dump_unsigned("front", front);
      f->dump_unsigned("back", back);
    }
    f->close_section(); // journal_header
  }

  static std::list<JournalPointer> generate_test_instances()
  {
    std::list<JournalPointer> ls;
    ls.push_back(JournalPointer());
    ls.push_back(JournalPointer());
    ls.back().front = 0xdeadbeef;
    ls.back().back = 0xfeedbead;
    return ls;
  }

  // The currently active journal
  // 唯一的活动日志 inode，恢复失败时不能用可能尚未写完的 back 顶替。
  inodeno_t front = 0;
  // The backup journal, if any (may be 0)
  // 切换前记录转写目标，切换后记录待删旧日志，非零时跟随重放的备机会退回重试。
  inodeno_t back = 0;

  private:
  // MDS rank
  // 秩参与计算固定指针对象的 inode，默认负值尚未指定秩。
  int node_id = -1;
  // Metadata pool ID
  // 对象定位器使用的元数据池编号，默认负值尚未绑定池。
  int64_t pool_id = -1;

  // 返回指针文件的第零个对象名，日志切换不会改变它。
  std::string get_object_id() const;
};
WRITE_CLASS_ENCODER(JournalPointer)

#endif // JOURNAL_POINTER_H
