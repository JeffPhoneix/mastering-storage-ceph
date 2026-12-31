// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "uuid.h"
#include "random.h"
#include "common/Formatter.h"

#include <boost/uuid/random_generator.hpp>
#include <boost/uuid/string_generator.hpp>
#include <boost/uuid/uuid_io.hpp>

#include <random>

// 每次调用都用局部随机源生成新的 UUID，调用间不共享生成器状态。
void uuid_d::generate_random() {
  random_device_t rng;
  // 随机源先于生成器构造，直到生成器析构后才释放。
  boost::uuids::basic_random_generator gen(rng);
  // 生成成功后才覆盖对象原来的标识。
  uuid = gen();
}

// 调用方传入以空字符结尾的文本，文件末尾的换行需在调用前去掉。
bool uuid_d::parse(const char *s) {
  try {
    boost::uuids::string_generator gen;
    // 先由 Boost 解析整个字符串，抛出异常时赋值尚未发生。
    uuid = gen(s);
    // 成功只表示格式可解析，全零值也能通过。
    return true;
  } catch (std::runtime_error& e) {
    // 将解析器的运行时错误交给调用方判定，其他异常继续向外传播。
    return false;
  }
}

// 在临时字符串销毁前把完整文本复制到调用方的缓冲区。
void uuid_d::print(char *s) const {
  // 32 个十六进制数字加 4 个连字符，最后一个字节存放终止符。
  memcpy(s, boost::uuids::to_string(uuid).c_str(), 37);
}

// 用 Boost 统一生成带连字符的文本，供字符串比较和字段输出复用。
std::string uuid_d::to_string() const {
  return boost::uuids::to_string(uuid);
}

// 将标识作为名为 uuid 的文本字段写入调用方提供的格式化器。
void uuid_d::dump(ceph::Formatter *f) const
{
  f->dump_stream("uuid") << to_string();
}

std::list<uuid_d> uuid_d::generate_test_instances()
{
  std::list<uuid_d> o;
  // these are sourced from examples at
  // https://www.boost.org/doc/libs/1_62_0/libs/uuid/uuid.html#Synopsis_generators
  boost::uuids::string_generator gen;
  o.push_back(uuid_d());
  o.back().uuid = gen("{01234567-89ab-cdef-0123-456789abcdef}");
  o.push_back(uuid_d());
  o.back().uuid = gen(L"01234567-89ab-cdef-0123-456789abcdef");
  o.push_back(uuid_d());
  o.back().uuid = gen(std::string("0123456789abcdef0123456789abcdef"));
  o.push_back(uuid_d());
  o.back().uuid = gen(std::wstring(L"01234567-89ab-cdef-0123-456789abcdef"));
  return o;
}
