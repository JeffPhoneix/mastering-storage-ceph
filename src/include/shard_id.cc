// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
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

#include "shard_id.h"
#include "common/Formatter.h"

// 复制池构造不带分片号的 spg_t 时使用负一，给首个纠删码分片保留零。
const shard_id_t shard_id_t::NO_SHARD(-1);

void shard_id_t::dump(ceph::Formatter *f) const {
  f->dump_int("id", id);
}

std::list<shard_id_t> shard_id_t::generate_test_instances() {
  std::list<shard_id_t> ls;
  ls.push_back(shard_id_t(1));
  ls.push_back(shard_id_t(2));
  return ls;
}

// 先取低八位再按整数输出，避免按字符插入流，负一在这里显示为 255。
std::ostream& operator<<(std::ostream& lhs, const shard_id_t& rhs)
{
  return lhs << (unsigned)(uint8_t)rhs.id;
}
