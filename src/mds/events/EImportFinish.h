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

#ifndef CEPH_EIMPORTFINISH_H
#define CEPH_EIMPORTFINISH_H

#include "common/config.h"
#include "include/types.h"

#include "../MDSRank.h"
#include "../LogEvent.h"

// 用明确的成功或撤销结果结束此前挂起的导入。
class EImportFinish : public LogEvent {
 protected:
  // 通过根分片查找开始阶段保存的边界，无需再次携带边界列表。
  dirfrag_t base; // imported dir
  // 成功时确认接管，失败时撤销范围内的权威并尝试裁剪。
  bool success;

 public:
  // 在正常收尾或恢复裁决时截取目录标识和结果。
  EImportFinish(CDir *dir, bool s) : LogEvent(EVENT_IMPORTFINISH), 
				     base(dir->dirfrag()),
				     success(s) { }
  // 空对象的失败初值会由日志中的实际结果覆盖。
  EImportFinish() : LogEvent(EVENT_IMPORTFINISH), base(), success(false) { }
  
  void print(std::ostream& out) const override {
    out << "EImportFinish " << base;
    if (success)
      out << " success";
    else
      out << " failed";
  }

  // 只需记录时间戳、导入根和裁决结果。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 读回导入根以关联此前的未决导入。
  void decode(bufferlist::const_iterator &bl) override;
  void dump(Formatter *f) const override;
  static std::list<EImportFinish> generate_test_instances();
  
  // 找不到匹配的未决导入时按日志损坏处理，不能把它当作重复成功。
  void replay(MDSRank *mds) override;

};
WRITE_CLASS_ENCODER_FEATURES(EImportFinish)

#endif
