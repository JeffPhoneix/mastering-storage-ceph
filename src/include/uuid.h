// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#ifndef _CEPH_UUID_H
#define _CEPH_UUID_H

/*
 * Thin C++ wrapper around libuuid.
 */

#include "encoding.h"

#include <ostream>

#include <boost/uuid/uuid.hpp>
#include <boost/uuid/nil_generator.hpp>
#include <boost/version.hpp>

namespace ceph {
  class Formatter;
}

// 集群和 OSD 标识共用此值类型，二进制编码直接使用内部 UUID 的布局。
struct uuid_d {
  // 唯一的数据成员占 16 字节，解码时要求整个包装对象与它等长。
  boost::uuids::uuid uuid;

  // 默认构造得到全零标识，OSDMap 清除某个槽位的 UUID 时也使用此值。
  uuid_d() {
    boost::uuids::nil_generator gen;
    uuid = gen();
  }

  // 仅判断所有字节是否为零，是否需要生成新标识由调用方决定。
  bool is_zero() const {
    return uuid.is_nil();
  }

  // 用新生成的随机标识替换当前值。
  void generate_random();
  
  // 从非空指针指向的 C 字符串解析，返回 false 时保留原值。
  bool parse(const char *s);
  // 调用方须提供至少 37 字节的可写空间，包含字符串终止符。
  void print(char *s) const;

  // 返回独立持有的 36 字符文本，原对象随后可被改写。
  std::string to_string() const;

  // 借用对象内的 16 个原始字节，可能含零，不能按 C 字符串读取或在对象销毁后使用。
  const char *bytes() const {
    // Boost 1.86 起通过成员函数访问字节区，旧版本直接取数组成员。
#if BOOST_VERSION >= 108600
    return (const char*)uuid.data();
#else
    return (const char*)uuid.data;
#endif
  }

  // 在已预留的连续空间中按原字节顺序写入 UUID，不附加长度或终止符。
  void encode(::ceph::buffer::list::contiguous_appender& p) const {
    // 追加器复制字节并推进写位置，后续改写原对象不影响已编码的数据。
    p.append(reinterpret_cast<const char *>(&uuid), sizeof(uuid));
  }

  // 在外层已累计的字节数上加一个固定宽度的 UUID，供编码前预留空间。
  void bound_encode(size_t& p) const {
    p += sizeof(uuid);
  }

  // 从连续缓冲区恢复整个包装对象，因此新增成员会破坏与编码端的长度约定。
  void decode(::ceph::buffer::ptr::const_iterator& p) {
    // 断言检查剩余字节是否足够，本接口不返回可供重试的短读状态。
    assert((p.get_end() - p.get_pos()) >= (int)sizeof(*this));
    // 取推进前的地址复制数据，返回时迭代器已指向下一字段，对象不再依赖输入缓冲区。
    memcpy((char *)this, p.get_pos_add(sizeof(*this)), sizeof(*this));
  }

  // 向现有格式化器写入 UUID 文本字段。
  void dump(ceph::Formatter *f) const;
  static std::list<uuid_d> generate_test_instances();
};
// 注册有界编码特征，让外层容器按统一的大小上界预估每个元素的空间。
WRITE_CLASS_DENC_BOUNDED(uuid_d)

// 流输出与元数据文本使用同一写法，供 fmt 的流适配器复用。
inline std::ostream& operator<<(std::ostream& out, const uuid_d& u) {
  // 栈上缓冲区多留一字节给终止符，插入流时只输出前面的文本。
  char b[37];
  u.print(b);
  return out << b;
}

// 按解析后的 UUID 值判断相等，输入文本的大小写不参与比较。
inline bool operator==(const uuid_d& l, const uuid_d& r) {
  return l.uuid == r.uuid;
}
// 直接比较内部标识，供存储后端检查已有标识与传入值是否冲突。
inline bool operator!=(const uuid_d& l, const uuid_d& r) {
  return l.uuid != r.uuid;
}
// 小于关系采用规范文本的字典序，每次比较都要构造两份字符串。
inline bool operator<(const uuid_d& l, const uuid_d& r) {
  return l.to_string() < r.to_string();
}
// 大于关系沿用相同的文本顺序，避免按主机字节序解释整数。
inline bool operator>(const uuid_d& l, const uuid_d& r) {
  return l.to_string() > r.to_string();
}

#endif
