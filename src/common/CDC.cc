// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CDC.h"

#include <random>

#include "FastCDC.h"
#include "FixedCDC.h"
#include "include/byteorder.h" // for ceph_le64

// 把池配置转换为本次分块独占的算法对象。
std::unique_ptr<CDC> CDC::create(
  const std::string& type,
  int bits,
  int windowbits)
{
  // 按内容选边界时把目标指数和硬限制窗口一起交给 FastCDC。
  if (type == "fastcdc") {
    return std::unique_ptr<CDC>(new FastCDC(bits, windowbits));
  }
  // 固定分块只用目标指数决定步长，保留统一的构造参数。
  if (type == "fixed") {
    return std::unique_ptr<CDC>(new FixedCDC(bits, windowbits));
  }
  // 让 do_cdc 在读取对象前以 -EINVAL 拒绝未知算法。
  return nullptr;
}

void generate_buffer(int size, bufferlist *outbl, int seed)
{
  std::mt19937_64 engine, engine2;
  engine.seed(seed);
  engine2.seed(seed);

  // assemble from randomly-sized segments!
  outbl->clear();
  auto left = size;
  while (left) {
    size_t l = std::min<size_t>((engine2() & 0xffff0) + 16, left);
    left -= l;
    bufferptr p(l);
    p.set_length(l);
    char *b = p.c_str();
    for (size_t i = 0; i < l / sizeof(uint64_t); ++i) {
      ((ceph_le64 *)b)[i] = ceph_le64(engine());
    }
    outbl->append(p);
  }
}

