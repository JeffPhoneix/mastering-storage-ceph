// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "mds/Anchor.h"

#include "common/Formatter.h"
#include "include/denc.h"

#include <dirent.h> // for DT_DIR

// 为打开文件表组装单条记录，实际写入由 OpenFileTable::commit 汇总发起。
void Anchor::encode(bufferlist &bl) const
{
  // 写出版本 2 并允许版本 1 的读端按记录长度跳过新增字段。
  ENCODE_START(2, 1, bl);
  // 两个编号按目标在前、父目录在后的顺序连续写入，读端逐个取回。
  encode(std::tuple{
    ino,
    dirino,
  }, bl, 0);
  // 父目录号与这个名字共同定位主目录项。
  encode(d_name, bl);
  // 保存目录项类型，恢复时据此分批预取目录和文件。
  encode(d_type, bl);
  // 版本 2 将分片集合纳入记录，表层仍在记录外为旧格式追加空集合。
  encode(frags, bl);
  // 回填本条记录的长度，外层追加的数据不计入其中。
  ENCODE_FINISH(bl);
}

// 原地恢复主链接，解码异常交给打开文件表的加载或日志重放路径处理。
void Anchor::decode(bufferlist::const_iterator &bl)
{
  // 检查最低兼容版本和可读长度，记下本条记录的结束位置。
  DECODE_START(2, bl);
  // 先取目标编号供表层核对键值，再取父目录号和名字构造祖先回指。
  decode(ino, bl);
  decode(dirino, bl);
  decode(d_name, bl);
  // 类型是版本 1 记录内的最后一个字段。
  decode(d_type, bl);
  // 版本 1 不改动现有分片集合，记录外的旧分片数据由表层另读并丢弃。
  if (struct_v >= 2)
    // 只从版本 2 及后续兼容版本的记录内部恢复分片。
    decode(frags, bl);
  // 越过记录边界会抛出异常，未读完的兼容扩展则跳过，以便表层继续解码。
  DECODE_FINISH(bl);
}

void Anchor::dump(Formatter *f) const
{
  f->dump_unsigned("ino", ino);
  f->dump_unsigned("dirino", dirino);
  f->dump_string("d_name", d_name);
  f->dump_unsigned("d_type", d_type);
}

std::list<Anchor> Anchor::generate_test_instances()
{
  std::list<Anchor> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().ino = 1;
  ls.back().dirino = 2;
  ls.back().d_name = "hello";
  ls.back().d_type = DT_DIR;
  return ls;
}

std::ostream& operator<<(std::ostream& out, const Anchor &a)
{
  return out << "a(" << a.ino << " " << a.dirino << "/'" << a.d_name << "' " << a.d_type << ")";
}
