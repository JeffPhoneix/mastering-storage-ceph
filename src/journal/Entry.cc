// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "journal/Entry.h"
#include "include/encoding.h"
#include "include/stringify.h"
#include "common/Formatter.h"

#include <sstream>

#define dout_subsys ceph_subsys_journaler
#undef dout_prefix
#define dout_prefix *_dout << "Entry: " << this << " "

namespace journal {

namespace {

// 读完八字节标记、一字节版本和两个八字节编号才能定位长度字段。
const uint32_t HEADER_FIXED_SIZE = 25; /// preamble, version, entry tid, tag id
// 空载荷也保留四字节长度和四字节校验尾。
const uint32_t REMAINDER_FIXED_SIZE = 8; /// data size, crc

} // anonymous namespace

// 追加方估算可用载荷时须扣除这两段固定开销。
uint32_t Entry::get_fixed_size() {
  return HEADER_FIXED_SIZE + REMAINDER_FIXED_SIZE;
}

// 单独组装本条记录，使校验范围不受输出缓冲区已有内容影响。
void Entry::encode(bufferlist &bl) const {
  using ceph::encode;
  bufferlist data_bl;
  // 标记后紧跟版本号，当前写出的布局版本为一。
  encode(preamble, data_bl);
  encode(static_cast<uint8_t>(1), data_bl);
  // 线上先写条目序号再写标签号，顺序与构造参数相反。
  encode(m_entry_tid, data_bl);
  encode(m_tag_tid, data_bl);
  // 缓冲区编码会在载荷前写入其字节长度。
  encode(m_data, data_bl);

  // 从标记到载荷末尾计算校验，包含长度字段。
  uint32_t crc = data_bl.crc32c(0);
  // 记录追加前的长度，以便核对本次实际增长量。
  uint32_t bl_offset = bl.length();
  // 转移已编码的缓冲段，再把校验值放在记录末尾。
  bl.claim_append(data_bl);
  encode(crc, bl);
  // 若固定开销与编码布局偏离，追加方的容量估计也会失准。
  ceph_assert(get_fixed_size() + m_data.length() + bl_offset == bl.length());
}

// 从当前游标消费一条记录，拒绝标记、版本或校验不符的输入。
void Entry::decode(bufferlist::const_iterator &iter) {
  using ceph::decode;
  // 保存条目在整个缓冲区中的起点，允许前面还有其他条目。
  uint32_t start_offset = iter.get_off();
  uint64_t bl_preamble;
  decode(bl_preamble, iter);
  // 起始标记不符时不能按后续字段布局解读。
  if (bl_preamble != preamble) {
    throw buffer::malformed_input("incorrect preamble: " +
                                  stringify(bl_preamble));
  }

  uint8_t version;
  decode(version, iter);
  // 探测阶段跳过了版本字节，此处才拒绝未知版本。
  if (version != 1) {
    throw buffer::malformed_input("unknown version: " + stringify(version));
  }

  // 按线上顺序恢复两个编号，再按长度取出载荷。
  decode(m_entry_tid, iter);
  decode(m_tag_tid, iter);
  decode(m_data, iter);
  // 在读取校验尾之前划定参与校验的区间。
  uint32_t end_offset = iter.get_off();

  uint32_t crc;
  decode(crc, iter);

  bufferlist data_bl;
  // 直接对原始字节重算，避免重新编码改变校验输入。
  data_bl.substr_of(iter.get_bl(), start_offset, end_offset - start_offset);
  uint32_t actual_crc = data_bl.crc32c(0);
  // 此时成员和游标均已更新，异常后不能把条目交给回放器。
  if (crc != actual_crc) {
    throw buffer::malformed_input("crc mismatch: " + stringify(crc) +
                                  " != " + stringify(actual_crc));
  }
}

void Entry::dump(Formatter *f) const {
  f->dump_unsigned("tag_tid", m_tag_tid);
  f->dump_unsigned("entry_tid", m_entry_tid);

  std::stringstream data;
  m_data.hexdump(data);
  f->dump_string("data", data.str());
}

// 用游标副本区分分段读取留下的残片和需要检查填充的无效起点。
bool Entry::is_readable(bufferlist::const_iterator iter, uint32_t *bytes_needed) {
  using ceph::decode;
  uint32_t start_off = iter.get_off();
  // 连固定头都不够时，先检查剩余部分是否可能是填充。
  if (iter.get_remaining() < HEADER_FIXED_SIZE) {
    bufferlist sub_bl;
    sub_bl.substr_of(iter.get_bl(), iter.get_off(), iter.get_remaining());
    // 只有非空全零片段才按填充候选返回，空输入仍需补头。
    if (sub_bl.length() > 0 && sub_bl.is_zero()) {
      // pad bytes
      *bytes_needed = 0;
    } else {
      // 这里只报补齐固定头所需的字节数，尚不知道载荷长度。
      *bytes_needed = HEADER_FIXED_SIZE - iter.get_remaining();
    }
    return false;
  }
  uint64_t bl_preamble;
  decode(bl_preamble, iter);
  // 标记不匹配时让对象读取器检查填充或损坏，继续补读头部无济于事。
  if (bl_preamble != preamble) {
    *bytes_needed = 0;
    return false;
  }
  // 跳过版本和两个编号，探测成功仍需由解码器验证版本。
  iter += HEADER_FIXED_SIZE - sizeof(bl_preamble);

  // 长度字段本身可能跨越两次读取的边界。
  if (iter.get_remaining() < sizeof(uint32_t)) {
    *bytes_needed = sizeof(uint32_t) - iter.get_remaining();
    return false;
  }
  uint32_t data_size;
  decode(data_size, iter);

  // 载荷未齐时只报告载荷缺口，校验尾另行判断。
  if (iter.get_remaining() < data_size) {
    *bytes_needed = data_size - iter.get_remaining();
    return false;
  }
  // 无需复制载荷即可定位校验尾。
  iter += data_size;
  uint32_t end_off = iter.get_off();

  // 即使载荷完整，少一个校验字节也只能等待补读。
  if (iter.get_remaining() < sizeof(uint32_t)) {
    *bytes_needed = sizeof(uint32_t) - iter.get_remaining();
    return false;
  }

  bufferlist crc_bl;
  // 取与写入端相同的半开区间，不含末尾的校验值。
  crc_bl.substr_of(iter.get_bl(), start_off, end_off - start_off);

  // 字节已齐，后续若失败也不再要求补读。
  *bytes_needed = 0;
  uint32_t crc;
  decode(crc, iter);
  // 校验失败和填充候选都返回零缺口，调用者还需辨别二者。
  if (crc != crc_bl.crc32c(0)) {
    return false;
  }
  return true;
}

std::list<Entry> Entry::generate_test_instances() {
  std::list<Entry> o;

  o.push_back(Entry(1, 123, bufferlist()));

  bufferlist bl;
  bl.append("data");
  o.push_back(Entry(2, 123, bl));

  return o;
}

// 对比逻辑内容，缓冲区分段不同不影响相等性。
bool Entry::operator==(const Entry& rhs) const {
  return (m_tag_tid == rhs.m_tag_tid && m_entry_tid == rhs.m_entry_tid &&
          const_cast<bufferlist&>(m_data).contents_equal(
            const_cast<bufferlist&>(rhs.m_data)));
}

std::ostream &operator<<(std::ostream &os, const Entry &entry) {
  os << "Entry[tag_tid=" << entry.get_tag_tid() << ", "
     << "entry_tid=" << entry.get_entry_tid() << ", "
     << "data size=" << entry.get_data().length() << "]";
  return os;
}

} // namespace journal
