// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_ENTRY_H
#define CEPH_JOURNAL_ENTRY_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/encoding.h"

#include <iosfwd>
#include <list>
#include <string>

namespace ceph {
class Formatter;
}

namespace journal {

// 一条日志用标签号和标签内序号定位，载荷格式由上层解释。
class Entry {
public:
  // 为从对象缓冲区解码预留空条目。
  Entry() : m_tag_tid(0), m_entry_tid() {}
  // 追加时先传标签号，再传该标签内分配的序号。
  Entry(uint64_t tag_tid, uint64_t entry_tid, const bufferlist &data)
    : m_tag_tid(tag_tid), m_entry_tid(entry_tid), m_data(data)
  {
  }

  // 返回每条记录除载荷外固定占用的字节数。
  static uint32_t get_fixed_size();

  // 回放器据此判断是否跨入另一个标签。
  inline uint64_t get_tag_tid() const {
    return m_tag_tid;
  }
  // 同一标签内用此序号检查跨对象的连续性。
  inline uint64_t get_entry_tid() const {
    return m_entry_tid;
  }
  // 调用者借用条目持有的载荷，引用随条目失效。
  inline const bufferlist &get_data() const {
    return m_data;
  }

  // 将带长度和校验尾的完整记录追加到已有缓冲区。
  void encode(bufferlist &bl) const;
  // 成功后迭代器越过校验尾，格式错误通过异常报告。
  void decode(bufferlist::const_iterator &iter);
  void dump(ceph::Formatter *f) const;

  // 两个编号和载荷内容都相同才视为同一条目。
  bool operator==(const Entry& rhs) const;

  // 探测不消耗调用方游标，失败时正数表示当前阶段缺少的字节数。
  static bool is_readable(bufferlist::const_iterator iter, uint32_t *bytes_needed);
  static std::list<Entry> generate_test_instances();

private:
  // 每条记录以相同的八字节标记起始，供对象读取器辨认边界。
  static constexpr uint64_t preamble = 0x3141592653589793;

  // 标识该条目所属的日志标签。
  uint64_t m_tag_tid;
  // 在标签内从零开始编号，切换标签后可重复。
  uint64_t m_entry_tid;
  // 只保存上层数据，不含长度前缀或校验值。
  bufferlist m_data;
};

std::ostream &operator<<(std::ostream &os, const Entry &entry);
// 让通用编解码入口沿用此处定义的记录布局。
WRITE_CLASS_ENCODER(journal::Entry)

} // namespace journal


#endif // CEPH_JOURNAL_ENTRY_H
