// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Types.h"
#include "include/ceph_assert.h"
#include "include/stringify.h"
#include "common/Formatter.h"
#include <iostream>

namespace rbd {
namespace mirror {
namespace image_map {

// 空串不指向真实实例，策略以此识别尚未分配的镜像。
const std::string UNMAPPED_INSTANCE_ID("");

namespace {

// 从当前变体分支取得类型常量，避免依赖分支排列顺序。
template <typename E>
class GetTypeVisitor {
public:
  // 只读取具体类型的静态标签，无需访问对象字段。
  template <typename T>
  inline E operator()(const T&) const {
    return T::TYPE;
  }
};

// 把选中分支的类型和内容顺序追加到同一缓冲区。
class EncodeVisitor {
public:
  // 借用外层已写入结构头的缓冲区。
  explicit EncodeVisitor(bufferlist &bl) : m_bl(bl) {
  }

  // 对实际持有的元数据类型执行编码。
  template <typename T>
  inline void operator()(const T& t) const {
    using ceph::encode;
    // 统一写成 32 位标签，解码端据此选择载荷类型。
    encode(static_cast<uint32_t>(T::TYPE), m_bl);
    // 标签之后由具体分支追加字段，空类型不再写入字节。
    t.encode(m_bl);
  }
private:
  // 引用外层输出，使结构长度覆盖标签和载荷。
  bufferlist &m_bl;
};

// 在外层选定分支后，将结构版本和当前读位置传给对应解码器。
class DecodeVisitor {
public:
  // 保存已经越过类型标签的迭代器引用。
  DecodeVisitor(__u8 version, bufferlist::const_iterator &iter)
    : m_version(version), m_iter(iter) {
  }

  // 按选定类型读取载荷，外层可继续使用更新后的读位置。
  template <typename T>
  inline void operator()(T& t) const {
    t.decode(m_version, m_iter);
  }
private:
  // 外层策略数据的编码版本，供具体分支解释字段。
  __u8 m_version;
  // 与外层共享读位置，避免重复读取类型标签。
  bufferlist::const_iterator &m_iter;
};

class DumpVisitor {
public:
  explicit DumpVisitor(Formatter *formatter, const std::string &key)
    : m_formatter(formatter), m_key(key) {}

  template <typename T>
  inline void operator()(const T& t) const {
    auto type = T::TYPE;
    m_formatter->dump_string(m_key.c_str(), stringify(type));
    t.dump(m_formatter);
  }
private:
  ceph::Formatter *m_formatter;
  std::string m_key;
};

} // anonymous namespace

// 通过变体访问器取得当前元数据的语义标签。
PolicyMetaType PolicyData::get_policy_meta_type() const {
  return std::visit(GetTypeVisitor<PolicyMetaType>(), policy_meta);
}

// 使用版本一的长度封装保存策略数据，使读取方能定位结构末尾。
void PolicyData::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 在结构头之后写入标签及其对应的载荷。
  std::visit(EncodeVisitor(bl), policy_meta);
  // 回填本次结构长度，供读端跳过未解释的尾部。
  ENCODE_FINISH(bl);
}

// 先识别标签再分派载荷，未识别的标签只留下未知标记。
void PolicyData::decode(bufferlist::const_iterator& it) {
  // 检查版本兼容性并取得结构边界。
  DECODE_START(1, it);

  uint32_t policy_meta_type;
  // 按写入时的固定宽度读取标签，迭代器随后指向载荷。
  decode(policy_meta_type, it);

  switch (policy_meta_type) {
  // 已知的零标签对应可重新编码的空元数据。
  case POLICY_META_TYPE_NONE:
    policy_meta = PolicyMetaNone();
    break;
  // 其他标签统一转为未知分支，原始类型编号不会留在对象中。
  default:
    policy_meta = PolicyMetaUnknown();
    break;
  }

  // 让选定分支消费已知字段，当前两个分支均不读取额外字节。
  std::visit(DecodeVisitor(struct_v, it), policy_meta);
  // 按结构长度越过未解析的尾部，保持下一项的读位置正确。
  DECODE_FINISH(it);
}

void PolicyData::dump(Formatter *f) const {
  std::visit(DumpVisitor(f, "policy_meta_type"), policy_meta);
}

std::list<PolicyData> PolicyData::generate_test_instances() {
  std::list<PolicyData> o;
  o.push_back(PolicyData(PolicyMetaNone()));
  return o;
}

std::ostream &operator<<(std::ostream &os, const ActionType& action_type) {
  switch (action_type) {
  case ACTION_TYPE_NONE:
    os << "NONE";
    break;
  case ACTION_TYPE_MAP_UPDATE:
    os << "MAP_UPDATE";
    break;
  case ACTION_TYPE_MAP_REMOVE:
    os << "MAP_REMOVE";
    break;
  case ACTION_TYPE_ACQUIRE:
    os << "ACQUIRE";
    break;
  case ACTION_TYPE_RELEASE:
    os << "RELEASE";
    break;
  default:
    os << "UNKNOWN (" << static_cast<uint32_t>(action_type) << ")";
    break;
  }
  return os;
}

} // namespace image_map
} // namespace mirror
} // namespace rbd
