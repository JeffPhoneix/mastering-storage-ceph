// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*- 
// vim: ts=8 sw=2 smarttab
#ifndef CEPH_METAREQID_T_H
#define CEPH_METAREQID_T_H

#include <iosfwd>
#include <string_view>
#include <stdexcept>

#include "include/encoding.h"
#include "include/types.h" // for ceph_tid_t
#include "msg/msg_types.h" // for entity_name_t

namespace ceph { class Formatter; }

// requests
// 活跃请求以来源实体和事务号联合标识，转发次数另存，重发仍可命中原请求。
struct metareqid_t {
  // 留给反序列化填充，事务号初始为零。
  metareqid_t() {}
  // 用请求来源限定事务号的作用域，避免不同客户端的同号请求冲突。
  metareqid_t(entity_name_t n, ceph_tid_t t) : name(n), tid(t) {}
  // 从实体名和事务号组成的文本恢复请求键，格式错误统一抛出参数异常。
  metareqid_t(std::string_view sv) {
    // 以第一个冒号划分来源和事务号。
    auto p = sv.find(':');
    // 缺少分隔符时无法确定两个字段的边界。
    if (p == std::string::npos) {
      throw std::invalid_argument("invalid format: expected colon");
    }
    // 先校验实体类型和编号，失败时不再转换事务号。
    if (!name.parse(sv.substr(0, p))) {
      throw std::invalid_argument("invalid format: invalid entity name");
    }
    try {
      // 基数零允许按前缀推断进制，未取结束位置，数值后的多余字符不会在此被拒绝。
      tid = std::stoul(std::string(sv.substr(p+1)), nullptr, 0);
    // 没有可转换的数字时明确指出事务号格式错误。
    } catch (const std::invalid_argument& e) {
      throw std::invalid_argument("invalid format: tid is not a number");
    // 超出无符号长整型范围时也向上层报告参数错误。
    } catch (const std::out_of_range& e) {
      throw std::invalid_argument("invalid format: tid is out of range");
    }
  }
  // 将联合键写入消息或日志，供对端关联同一请求。
  void encode(ceph::buffer::list& bl) const;
  // 按来源在前、事务号在后的顺序恢复请求身份。
  void decode(ceph::buffer::list::const_iterator &p);
  void dump(ceph::Formatter *f) const;
  void print(std::ostream& out) const;
  static std::list<metareqid_t> generate_test_instances();
  // 实体类型和编号共同限定来源，不能只看数字编号。
  entity_name_t name;
  // 同一来源内用于匹配重试的事务号，不包含本次尝试的序号。
  uint64_t tid = 0;
};
WRITE_CLASS_ENCODER(metareqid_t)

// 只有两个分量同时相等才命中同一请求。
inline bool operator==(const metareqid_t& l, const metareqid_t& r) {
  return (l.name == r.name) && (l.tid == r.tid);
}
// 来源或事务号任一变化就需要区分两笔请求。
inline bool operator!=(const metareqid_t& l, const metareqid_t& r) {
  return (l.name != r.name) || (l.tid != r.tid);
}
// 有序索引先按来源分组，再在组内按事务号排序。
inline bool operator<(const metareqid_t& l, const metareqid_t& r) {
  return (l.name < r.name) || 
    (l.name == r.name && l.tid < r.tid);
}
// 同一来源下允许边界事务号本身落入比较范围。
inline bool operator<=(const metareqid_t& l, const metareqid_t& r) {
  return (l.name < r.name) ||
    (l.name == r.name && l.tid <= r.tid);
}
// 复用包含相等情形的比较，排除相同请求。
inline bool operator>(const metareqid_t& l, const metareqid_t& r) { return !(l <= r); }
// 取严格小于的补集，保留相等的请求键。
inline bool operator>=(const metareqid_t& l, const metareqid_t& r) { return !(l < r); }

namespace std {
  // 活跃请求散列表使用与相等判断相同的身份分量。
  template<> struct hash<metareqid_t> {
    // 混合实体编号、类型和事务号，散列碰撞仍由联合键判等。
    size_t operator()(const metareqid_t &r) const { 
      hash<uint64_t> H;
      return H(r.name.num()) ^ H(r.name.type()) ^ H(r.tid);
    }
  };
} // namespace std

#endif
