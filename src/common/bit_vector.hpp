// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * LGPL2.1 (see COPYING-LGPL2.1) or later
 */

#ifndef BIT_VECTOR_HPP
#define BIT_VECTOR_HPP

#include "common/Formatter.h"
#include "include/ceph_assert.h"
#include "include/encoding.h"
#include <memory>
#include <utility>
#include <vector>

namespace ceph {

// RBD 对象映射用两位表示一个对象的状态，逻辑下标与缓冲区字节偏移分开计算。
template <uint8_t _bit_count>
class BitVector
{
private:
  // 打包和移位都以八位字节为单位。
  static const uint8_t BITS_PER_BYTE = 8;
  // 这里的容量指每字节元素数，校验块另按 BLOCK_SIZE 字节划分。
  static const uint32_t ELEMENTS_PER_BLOCK = BITS_PER_BYTE / _bit_count;
  // 低位掩码同时限定读取宽度和写入值域。
  static const uint8_t MASK = static_cast<uint8_t>((1 << _bit_count) - 1);

  // must be power of 2
  // 位宽只能取一、二、四或八，单个元素不会跨字节。
  static_assert((_bit_count != 0) && !(_bit_count & (_bit_count - 1)));
  static_assert(_bit_count <= BITS_PER_BYTE);

  // 代理借用底层迭代器，缓冲链被替换后应重新定位。
  template <typename DataIterator>
  class ReferenceImpl {
  protected:
    // 迭代器指向包含目标元素的整个字节。
    DataIterator m_data_iterator;
    // 右移位数由元素在字节内的位置决定。
    uint64_t m_shift;

    // 解引用时复制当前位置，外层迭代器随后可独立前进。
    ReferenceImpl(const DataIterator& data_iterator, uint64_t shift)
      : m_data_iterator(data_iterator), m_shift(shift) {
    }
    // 下标访问把临时定位结果移交给代理。
    ReferenceImpl(DataIterator&& data_iterator, uint64_t shift)
      : m_data_iterator(std::move(data_iterator)), m_shift(shift) {
    }

  public:
    // 转成整数时才读取字节，移位后屏蔽同字节的其他元素。
    inline operator uint8_t() const {
      return (*m_data_iterator >> m_shift) & MASK;
    }
  };

public:

  // 只读代理允许提取状态，底层位置由向量构造。
  class ConstReference : public ReferenceImpl<bufferlist::const_iterator> {
  private:
    friend class BitVector;

    // 顺序读取保留原只读游标。
    ConstReference(const bufferlist::const_iterator& data_iterator,
                   uint64_t shift)
      : ReferenceImpl<bufferlist::const_iterator>(data_iterator, shift) {
    }
    // 随机读取接收已经定位的临时游标。
    ConstReference(bufferlist::const_iterator&& data_iterator, uint64_t shift)
      : ReferenceImpl<bufferlist::const_iterator>(std::move(data_iterator),
                                                  shift) {
    }
  };

  // 可写代理在原字节上读改写，同字节并发更新需要调用方协调。
  class Reference : public ReferenceImpl<bufferlist::iterator> {
  public:
    // 赋整数时只覆盖本元素占用的位。
    Reference& operator=(uint8_t v);

  private:
    friend class BitVector;

    // 从可写迭代器复制位置以便更新当前元素。
    Reference(const bufferlist::iterator& data_iterator, uint64_t shift)
      : ReferenceImpl<bufferlist::iterator>(data_iterator, shift) {
    }
    // 接管下标查询产生的可写位置。
    Reference(bufferlist::iterator&& data_iterator, uint64_t shift)
      : ReferenceImpl<bufferlist::iterator>(std::move(data_iterator), shift) {
    }
  };

public:
  // 只读和可写遍历共用元素定位规则，通过模板选择返回的代理。
  template <typename BitVectorT, typename DataIteratorT, typename ReferenceT>
  class IteratorImpl {
  private:
    friend class BitVector;

    // 逻辑偏移按元素计，末端等于元素总数。
    uint64_t m_offset = 0;
    // 借用所属向量以判断边界和区分不同容器。
    BitVectorT *m_bit_vector;

    // cached derived values
    // 缓存当前元素所在的字节下标。
    uint64_t m_index = 0;
    // 缓存从字节低端到目标位域的距离。
    uint64_t m_shift = 0;
    // 保留缓冲链位置，连续遍历时无需反复从头搜索。
    DataIteratorT m_data_iterator;

    // 从缓冲链起点按逻辑偏移建立缓存，空向量也走末端分支。
    IteratorImpl(BitVectorT *bit_vector, uint64_t offset)
      : m_bit_vector(bit_vector),
        m_data_iterator(bit_vector->m_data.begin()) {
      *this += offset;
    }

  public:
    // 前置递增仅在跨字节时移动底层游标。
    inline IteratorImpl& operator++() {
      ++m_offset;

      uint64_t index;
      // 即使字节未变，目标位域也已改变。
      compute_index(m_offset, &index, &m_shift);

      // 单步最多跨过一个字节。
      ceph_assert(index == m_index || index == m_index + 1);
      // 跨界时同步字节下标和缓冲链位置。
      if (index > m_index) {
        m_index = index;
        ++m_data_iterator;
      }
      return *this;
    }
    // 跳过指定数量的元素后按绝对字节位置重新定位。
    inline IteratorImpl& operator+=(uint64_t offset) {
      m_offset += offset;
      compute_index(m_offset, &m_index, &m_shift);
      // 只有有效元素才需要查找所在的缓冲段。
      if (m_offset < m_bit_vector->size()) {
        m_data_iterator.seek(m_index);
      } else {
        // 到达或超过逻辑末端时不再提供可解引用的位置。
        m_data_iterator = m_bit_vector->m_data.end();
      }
      return *this;
    }

    // 后置递增返回移动前的副本。
    inline IteratorImpl operator++(int) {
      IteratorImpl iterator_impl(*this);
      ++*this;
      return iterator_impl;
    }
    // 加法只移动副本，便于从同一起点构造区间两端。
    inline IteratorImpl operator+(uint64_t offset) {
      IteratorImpl iterator_impl(*this);
      iterator_impl += offset;
      return iterator_impl;
    }

    // 末字节可能未用满，比较逻辑位置即可识别末端。
    inline bool operator==(const IteratorImpl& rhs) const {
      return (m_offset == rhs.m_offset && m_bit_vector == rhs.m_bit_vector);
    }
    // 即使偏移相同，不同向量的游标也不相等。
    inline bool operator!=(const IteratorImpl& rhs) const {
      return (m_offset != rhs.m_offset || m_bit_vector != rhs.m_bit_vector);
    }

    // 代理保存当前字节和位移，读写权限取决于迭代器类型。
    inline ReferenceT operator*() const {
      return ReferenceT(m_data_iterator, m_shift);
    }
  };

  // 常量向量只暴露只读状态代理。
  typedef IteratorImpl<const BitVector,
                       bufferlist::const_iterator,
                       ConstReference> ConstIterator;
  // 可写遍历允许通过解引用直接更新状态。
  typedef IteratorImpl<BitVector, bufferlist::iterator, Reference> Iterator;

  // 数据分段和块校验共用此字节数。
  static const uint32_t BLOCK_SIZE;
  // 向调用方公开每个元素的编码位宽。
  static const uint8_t BIT_COUNT = _bit_count;

  // 默认构造空向量并启用校验。
  BitVector();

  // 从首个逻辑元素开始只读遍历。
  inline ConstIterator begin() const {
    return ConstIterator(this, 0);
  }
  // 只读终点排除末字节未用的位。
  inline ConstIterator end() const {
    return ConstIterator(this, m_size);
  }
  // 从偏移零开始可写遍历。
  inline Iterator begin() {
    return Iterator(this, 0);
  }
  // 可写终点只用于界定范围。
  inline Iterator end() {
    return Iterator(this, m_size);
  }

  // 控制是否输出校验内容以及读块时是否核验，完整解码会按尾部重新设置。
  void set_crc_enabled(bool enabled) {
    m_crc_enabled = enabled;
  }
  // 丢弃内容和校验记录，保留校验开关。
  void clear();

  // 调整元素数，扩展时清零新增字节。
  void resize(uint64_t elements);
  // 返回可寻址的元素数量。
  uint64_t size() const;

  // 借用打包数据，不含编码头尾。
  const bufferlist& get_data() const;

  // 调用方须保证元素下标有效，返回代理可原地改写。
  Reference operator[](uint64_t offset);
  // 只读下标访问也按元素而非字节定位。
  ConstReference operator[](uint64_t offset) const;

  // 写出元素数并缓存头部校验值。
  void encode_header(bufferlist& bl) const;
  // 解析元素数并预留数据区，此时尚未填入对象状态。
  void decode_header(bufferlist::const_iterator& it);
  // 局部读取用固定头长定位首个数据字节。
  uint64_t get_header_length() const;

  // 按数据区相对偏移输出块并刷新对应校验值。
  void encode_data(bufferlist& bl, uint64_t data_byte_offset,
		   uint64_t byte_length) const;
  // 将输入剩余字节装入指定块，开启校验时需先装入对应校验值。
  void decode_data(bufferlist::const_iterator& it, uint64_t data_byte_offset);
  // 将元素区间换算成数据内偏移、对象内偏移及实际读取字节数。
  void get_data_extents(uint64_t offset, uint64_t length,
                        uint64_t *data_byte_offset,
                        uint64_t *object_byte_offset,
                        uint64_t *byte_length) const;

  // 数据编码后才能写出对应的最新校验表。
  void encode_footer(bufferlist& bl) const;
  // 读取尾部并据其长度决定校验模式。
  void decode_footer(bufferlist::const_iterator& it);
  // 返回尾部长度前缀在对象内的字节位置。
  uint64_t get_footer_offset() const;

  // 用局部读取的校验值核对先前解析的头部。
  void decode_header_crc(bufferlist::const_iterator& it);
  // 给出头部校验字段的对象偏移及宽度。
  void get_header_crc_extents(uint64_t *byte_offset,
                              uint64_t *byte_length) const;

  // 按元素范围输出相交数据块的校验值。
  void encode_data_crcs(bufferlist& bl, uint64_t offset,
                        uint64_t length) const;
  // 从起始元素所在块开始填入连续校验值。
  void decode_data_crcs(bufferlist::const_iterator& it, uint64_t offset);
  // 为局部读取计算尾部校验项的字节范围。
  void get_data_crcs_extents(uint64_t offset, uint64_t length,
                             uint64_t *byte_offset,
                             uint64_t *byte_length) const;

  // 依次追加头部、紧凑数据和带长度的尾部。
  void encode(bufferlist& bl) const;
  // 完整解码会先修改头部状态，异常后不能假设原向量仍完整。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  // 相等性只取决于逻辑长度和打包字节。
  bool operator==(const BitVector &b) const;

  static std::list<BitVector> generate_test_instances();
private:
  // 缓冲链持有打包字节，局部替换可沿用未改动的片段。
  bufferlist m_data;
  // 记录有效元素数，以区分占用相同字节数的不同长度。
  uint64_t m_size;
  // 空尾部表示本次解码不检查数据块。
  bool m_crc_enabled;

  // 常量编码也会更新头部缓存，并发编码需由外部协调。
  mutable __u32 m_header_crc;

  // inhibit value-initialization when used in std::vector
  // 包装单个校验值以省去扩容时的逐项清零。
  struct u32_struct {
    // 空构造使新槽位在编码或解码赋值前没有可用校验值。
    u32_struct() {}
    // 每项保存一个数据块的 CRC32C。
    __u32 val;
  };
  // 以数据区块号为下标，末尾不足整块也占一项。
  mutable std::vector<u32_struct> m_data_crcs;

  // 内部解码可跳过即将被输入覆盖的新字节清零。
  void resize(uint64_t elements, bool zero);

  // 将元素号拆成字节位置和字节内位移。
  static void compute_index(uint64_t offset, uint64_t *index, uint64_t *shift);

};

// 每个完整校验块覆盖四千零九十六字节，两位映射可容纳一万六千三百八十四项。
template <uint8_t _b>
const uint32_t BitVector<_b>::BLOCK_SIZE = 4096;

// 初始没有数据，头部校验值待首次编解码计算。
template <uint8_t _b>
BitVector<_b>::BitVector() : m_size(0), m_crc_enabled(true), m_header_crc(0)
{
}

// 清空当前向量持有的片段和校验项。
template <uint8_t _b>
void BitVector<_b>::clear() {
  // 释放本链引用，其他共享片段的缓冲链仍可持有底层存储。
  m_data.clear();
  m_data_crcs.clear();
  // 同步复位逻辑长度和头部缓存。
  m_size = 0;
  m_header_crc = 0;
}

// 普通扩容要求补入的字节初值为零。
template <uint8_t _b>
void BitVector<_b>::resize(uint64_t size) {
  resize(size, true);
}

// 按实际字节需求扩缩缓冲链，并同步调整校验槽数。
template <uint8_t _b>
void BitVector<_b>::resize(uint64_t size, bool zero) {
  // 末字节即使只用一个元素也必须保留。
  uint64_t buffer_size = (size + ELEMENTS_PER_BLOCK - 1) / ELEMENTS_PER_BLOCK;
  // 同一字节内先缩再扩不会清掉原有尾位。
  if (buffer_size > m_data.length()) {
    // 根据调用方是否会自行填充决定是否清零。
    if (zero) {
      m_data.append_zero(buffer_size - m_data.length());
    } else {
      // 解码阶段只分配空间，尚未读入的区域不可作为有效状态使用。
      m_data.append(buffer::ptr(buffer_size - m_data.length()));
    }
  // 缩短时取原链前缀，交换后由局部变量释放旧链引用。
  } else if (buffer_size < m_data.length()) {
    bufferlist bl;
    bl.substr_of(m_data, 0, buffer_size);
    bl.swap(m_data);
  }
  // 即使字节数不变也要更新末端位置。
  m_size = size;

  // 校验项数按字节向上取整，与是否输出尾部无关。
  uint64_t block_count = (buffer_size + BLOCK_SIZE - 1) / BLOCK_SIZE;
  m_data_crcs.resize(block_count);
}

// 返回元素上界供区间检查使用。
template <uint8_t _b>
uint64_t BitVector<_b>::size() const {
  return m_size;
}

// 直接返回内部链的引用，调用方不能据此延长向量寿命。
template <uint8_t _b>
const bufferlist& BitVector<_b>::get_data() const {
  return m_data;
}

// 每个字节从高位向低位依次放置元素。
template <uint8_t _b>
void BitVector<_b>::compute_index(uint64_t offset, uint64_t *index, uint64_t *shift) {
  // 整除得到零起点字节下标。
  *index = offset / ELEMENTS_PER_BLOCK;
  // 两位元素在一个字节内依次右移六、四、二、零位。
  *shift = ((ELEMENTS_PER_BLOCK - 1) - (offset % ELEMENTS_PER_BLOCK)) * _b;
}

// 先在独立缓冲链中完成版本封装，再计算头部校验。
template <uint8_t _b>
void BitVector<_b>::encode_header(bufferlist& bl) const {
  bufferlist header_bl;
  ENCODE_START(1, 1, header_bl);
  // 头部记录元素数，位宽由双方使用的模板类型确定。
  encode(m_size, header_bl);
  ENCODE_FINISH(header_bl);
  // 版本头已回填，校验范围不含外层缓冲链长度。
  m_header_crc = header_bl.crc32c(0);

  // 外层长度让解码器能单独取出头部。
  encode(header_bl, bl);
}

// 先读出带长度的头部，再用内部游标解析版本和元素数。
template <uint8_t _b>
void BitVector<_b>::decode_header(bufferlist::const_iterator& it) {
  using ceph::decode;
  bufferlist header_bl;
  // 外层游标越过头部后指向数据区。
  decode(header_bl, it);

  auto header_it = header_bl.cbegin();
  uint64_t size;
  DECODE_START(1, header_it);
  // 按编码的逻辑长度决定后续数据占用。
  decode(size, header_it);
  DECODE_FINISH(header_it);

  // 预留未清零空间和块校验槽，完整性检查留到读取尾部。
  resize(size, false);
  // 按收到的头部原始字节重算待比较的值。
  m_header_crc = header_bl.crc32c(0);
}

// 当前版本的固定头长同时用于局部读和对象内偏移计算。
template <uint8_t _b>
uint64_t BitVector<_b>::get_header_length() const {
  // 4 byte bl length, 6 byte encoding header, 8 byte size
  return 18;
}

// 局部编码按块刷新缓存，输出中仅追加数据字节。
template <uint8_t _b>
void BitVector<_b>::encode_data(bufferlist& bl, uint64_t data_byte_offset,
				uint64_t byte_length) const {
  // 起点必须对齐，只有抵达数据末端才允许短块。
  ceph_assert(data_byte_offset % BLOCK_SIZE == 0);
  ceph_assert(data_byte_offset + byte_length == m_data.length() ||
              byte_length % BLOCK_SIZE == 0);

  uint64_t end_offset = data_byte_offset + byte_length;
  // 每轮截取一块，最后一轮最多取到请求末端。
  while (data_byte_offset < end_offset) {
    uint64_t len = std::min<uint64_t>(BLOCK_SIZE,
                                      end_offset - data_byte_offset);

    bufferlist bit;
    // 共享原数据片段，校验与输出针对同一段字节。
    bit.substr_of(m_data, data_byte_offset, len);
    // 以全向量块号更新缓存，供随后单独写尾部使用。
    m_data_crcs[data_byte_offset / BLOCK_SIZE].val = bit.crc32c(0);

    // 将临时链的片段移交输出链，原向量仍持有数据。
    bl.claim_append(bit);
    data_byte_offset += BLOCK_SIZE;
  }
}

// 在临时链中拼接替换区间，全部通过后才交换数据链。
template <uint8_t _b>
void BitVector<_b>::decode_data(bufferlist::const_iterator& it,
                                uint64_t data_byte_offset) {
  // 局部输入从完整块边界开始。
  ceph_assert(data_byte_offset % BLOCK_SIZE == 0);
  // 空输入直接保留现有数据。
  if (it.end()) {
    return;
  }

  // 输入游标剩余部分必须只含待替换数据。
  uint64_t end_offset = data_byte_offset + it.get_remaining();
  // 超出头部预留的字节范围时拒绝写入。
  if (end_offset > m_data.length()) {
    throw buffer::end_of_buffer();
  }

  bufferlist data;
  // 非首块更新沿用替换区间之前的原始片段。
  if (data_byte_offset > 0) {
    data.substr_of(m_data, 0, data_byte_offset);
  }

  // 逐块读取，短尾按实际字节数参与校验。
  while (data_byte_offset < end_offset) {
    uint64_t len = std::min<uint64_t>(BLOCK_SIZE, end_offset - data_byte_offset);

    bufferptr ptr;
    // 深拷贝使后续状态修改与输入缓冲区隔离。
    it.copy_deep(len, ptr);

    bufferlist bit;
    bit.append(ptr);
    // 开启校验时，当前块必须匹配预先读入的对应槽位。
    if (m_crc_enabled &&
	m_data_crcs[data_byte_offset / BLOCK_SIZE].val != bit.crc32c(0)) {
      // 失败时临时链随栈释放，输入游标已经前进。
      throw buffer::malformed_input("invalid data block CRC");
    }
    // 通过检查后才将此块接入候选数据链。
    data.append(bit);
    data_byte_offset += bit.length();
  }

  // 局部更新还需接回未覆盖的原后缀。
  if (m_data.length() > end_offset) {
    bufferlist tail;
    tail.substr_of(m_data, end_offset, m_data.length() - end_offset);
    data.append(tail);
  }
  // 确认总字节数不变后一次换入新链。
  ceph_assert(data.length() == m_data.length());
  data.swap(m_data);
}

// 将非空元素区间扩展到覆盖它的完整校验块。
template <uint8_t _b>
void BitVector<_b>::get_data_extents(uint64_t offset, uint64_t length,
                                     uint64_t *data_byte_offset,
                                     uint64_t *object_byte_offset,
                                     uint64_t *byte_length) const {
  // read BLOCK_SIZE-aligned chunks
  // 先限制范围，避免计算最后一个元素时下溢。
  ceph_assert(length > 0 && offset + length <= m_size);
  uint64_t shift;
  // 起始字节向下对齐到块首。
  compute_index(offset, data_byte_offset, &shift);
  *data_byte_offset -= (*data_byte_offset % BLOCK_SIZE);

  uint64_t end_offset;
  // 用最后一个有效元素定位末块，恰好跨到边界时不多取下一块数据。
  compute_index(offset + length - 1, &end_offset, &shift);
  end_offset += (BLOCK_SIZE - (end_offset % BLOCK_SIZE));
  ceph_assert(*data_byte_offset <= end_offset);

  // 对象偏移还需跨过编码头，数据区偏移则从零计。
  *object_byte_offset = get_header_length() + *data_byte_offset;
  *byte_length = end_offset - *data_byte_offset;
  // 最后一个短块只能读到数据末尾，避免混入尾部。
  if (*data_byte_offset + *byte_length > m_data.length()) {
    *byte_length = m_data.length() - *data_byte_offset;
  }
}

// 尾部用外层长度区分是否携带校验信息。
template <uint8_t _b>
void BitVector<_b>::encode_footer(bufferlist& bl) const {
  using ceph::encode;
  bufferlist footer_bl;
  // 启用时先写头部校验值，随后写块数和每块校验值。
  if (m_crc_enabled) {
    encode(m_header_crc, footer_bl);

    __u32 size = m_data_crcs.size();
    encode(size, footer_bl);
    // 以全部逻辑元素为范围输出缓存中的校验表。
    encode_data_crcs(footer_bl, 0, m_size);
  }
  // 禁用时仍写零长度前缀，供接收端识别。
  encode(footer_bl, bl);
}

// 完整读取尾部后恢复校验模式并核对头部。
template <uint8_t _b>
void BitVector<_b>::decode_footer(bufferlist::const_iterator& it) {
  using ceph::decode;
  bufferlist footer_bl;
  // 将尾部限制在自身长度内，避免误读后续字段。
  decode(footer_bl, it);

  // 空尾部关闭本次数据校验，覆盖构造时的默认值。
  m_crc_enabled = (footer_bl.length() > 0);
  if (m_crc_enabled) {
    auto footer_it = footer_bl.cbegin();
    // 校验失败会在装入数据块前抛出异常。
    decode_header_crc(footer_it);

    __u32 data_src_size;
    // 读取消耗声明的块数，后续循环实际由剩余字节数驱动。
    decode(data_src_size, footer_it);
    decode_data_crcs(footer_it, 0);

    // 按数据区长度重新推算应有槽数。
    uint64_t block_count = (m_data.length() + BLOCK_SIZE - 1) / BLOCK_SIZE;
    // 此处比较的是已分配槽数，未直接比对线上声明值或实际读入项数。
    if (m_data_crcs.size() != block_count) {
      throw buffer::malformed_input("invalid data block CRCs");
    }
  }
}

// 数据区无额外长度字段，紧跟其后的就是尾部前缀。
template <uint8_t _b>
uint64_t BitVector<_b>::get_footer_offset() const {
  return get_header_length() + m_data.length();
}

// 局部读取没有返回字节时跳过头部校验。
template <uint8_t _b>
void BitVector<_b>::decode_header_crc(bufferlist::const_iterator& it) {
  if (it.get_remaining() > 0) {
    __u32 header_crc;
    // 有输入时必须能解出完整的三十二位值。
    ceph::decode(header_crc, it);
    // 以先前解析头部得到的缓存为准报告不匹配。
    if (m_header_crc != header_crc) {
      throw buffer::malformed_input("incorrect header CRC");
    }
  }
}

// 定位尾部中的首个校验字段。
template <uint8_t _b>
void BitVector<_b>::get_header_crc_extents(uint64_t *byte_offset,
                                           uint64_t *byte_length) const {
  // footer is prefixed with a bufferlist length
  // 跳过外层长度后只读一个校验值。
  *byte_offset = get_footer_offset() + sizeof(__u32);
  *byte_length = sizeof(__u32);
}

// 只输出与请求区间相交的块校验项。
template <uint8_t _b>
void BitVector<_b>::encode_data_crcs(bufferlist& bl, uint64_t offset,
                                     uint64_t length) const {
  // 空向量没有末元素，也无需输出任何项。
  if (length == 0) {
    return;
  }

  uint64_t index;
  uint64_t shift;
  // 先把元素号换成字节号，再换成起始块号。
  compute_index(offset, &index, &shift);
  uint64_t crc_index = index / BLOCK_SIZE;

  // 末元素所在块也要写回。
  compute_index(offset + length - 1, &index, &shift);
  uint64_t end_crc_index = index / BLOCK_SIZE;
  // 按块号递增输出，每项占四字节。
  while (crc_index <= end_crc_index) {
    __u32 crc = m_data_crcs[crc_index++].val;
    ceph::encode(crc, bl);
  }
}

// 将局部校验表写入全向量对应的槽位。
template <uint8_t _b>
void BitVector<_b>::decode_data_crcs(bufferlist::const_iterator& it,
                                     uint64_t offset) {
  // 没有校验字节时不改变任何槽位。
  if (it.end()) {
    return;
  }

  uint64_t index;
  uint64_t shift;
  // 起始元素即使在块中间也从该块的校验项开始。
  compute_index(offset, &index, &shift);

  uint64_t crc_index = index / BLOCK_SIZE;
  // 只计完整的四字节项，调用方须保证项数不超出剩余槽位。
  uint64_t remaining = it.get_remaining() / sizeof(__u32);
  while (remaining > 0) {
    __u32 crc;
    // 每解出一项就推进目标块号，未覆盖的槽位保持原状。
    ceph::decode(crc, it);
    m_data_crcs[crc_index++].val = crc;
    --remaining;
  }
}

// 计算局部更新需从对象尾部读取的校验范围。
template <uint8_t _b>
void BitVector<_b>::get_data_crcs_extents(uint64_t offset, uint64_t length,
                                          uint64_t *byte_offset,
                                          uint64_t *byte_length) const {
  // data CRCs immediately follow the header CRC
  // 从头部校验字段末端继续定位。
  get_header_crc_extents(byte_offset, byte_length);
  *byte_offset += *byte_length;

  // skip past data CRC vector size
  // 越过块数后才是第零块的校验值。
  *byte_offset += sizeof(__u32);

  // CRCs are computed over BLOCK_SIZE chunks
  // 局部读取要求区间非空且不超出元素上界。
  ceph_assert(length > 0 && offset + length <= m_size);
  uint64_t index;
  uint64_t shift;
  // 将起点换成块号，再按每项四字节定位。
  compute_index(offset, &index, &shift);
  uint64_t start_byte_offset =
    *byte_offset + ((index / BLOCK_SIZE) * sizeof(__u32));

  // 这里使用排他终点，恰落在块边界时会比编码范围多请求一项。
  compute_index(offset + length, &index, &shift);
  uint64_t end_byte_offset =
    *byte_offset + (((index / BLOCK_SIZE) + 1) * sizeof(__u32));
  ceph_assert(start_byte_offset < end_byte_offset);

  // 返回对象内绝对起点和所需字节数。
  *byte_offset = start_byte_offset;
  *byte_length = end_byte_offset - start_byte_offset;
}

// 完整编码依赖先计算两个层次的校验值再写尾部。
template <uint8_t _b>
void BitVector<_b>::encode(bufferlist& bl) const {
  // 先确定头部校验值。
  encode_header(bl);
  // 全量遍历刷新每个数据块的校验槽。
  encode_data(bl, 0, m_data.length());
  // 最后按开关封装校验信息。
  encode_footer(bl);
}

// 顺序读入编码，但先取尾部校验值再验证数据。
template <uint8_t _b>
void BitVector<_b>::decode(bufferlist::const_iterator& it) {
  // 头部决定从输入中分离多少数据字节。
  decode_header(it);

  bufferlist data_bl;
  // 空向量没有数据段，直接读取尾部。
  if (m_data.length() > 0) {
    it.copy(m_data.length(), data_bl);
  }

  // 在数据校验之前恢复开关和预期校验值。
  decode_footer(it);

  // 用独立游标限制数据解码范围，外层游标已越过尾部。
  auto data_it = data_bl.cbegin();
  decode_data(data_it, 0);
}

template <uint8_t _b>
void BitVector<_b>::dump(Formatter *f) const {
  f->dump_unsigned("size", m_size);
  f->open_array_section("bit_table");
  for (unsigned i = 0; i < m_data.length(); ++i) {
    f->dump_format("byte", "0x%02hhX", m_data[i]);
  }
  f->close_section();
}

// 比较全部打包字节，包括末字节未使用的位，忽略校验缓存。
template <uint8_t _b>
bool BitVector<_b>::operator==(const BitVector &b) const {
  return (this->m_size == b.m_size && this->m_data == b.m_data);
}

// 随机写访问先定位字节，再把游标交给代理。
template <uint8_t _b>
typename BitVector<_b>::Reference BitVector<_b>::operator[](uint64_t offset) {
  uint64_t index;
  uint64_t shift;
  // 从逻辑下标派生位域位置，此处不检查逻辑上界。
  compute_index(offset, &index, &shift);

  bufferlist::iterator data_iterator(m_data.begin());
  // 在分段缓冲链中定位目标字节。
  data_iterator.seek(index);
  return Reference(std::move(data_iterator), shift);
}

// 常量下标访问只能产生只读代理。
template <uint8_t _b>
typename BitVector<_b>::ConstReference BitVector<_b>::operator[](uint64_t offset) const {
  uint64_t index;
  uint64_t shift;
  // 读路径与写路径共用高位优先的布局。
  compute_index(offset, &index, &shift);

  bufferlist::const_iterator data_iterator(m_data.begin());
  // 定位后移交只读游标，实际取值延迟到类型转换时。
  data_iterator.seek(index);
  return ConstReference(std::move(data_iterator), shift);
}

// 写一个元素需要保留同字节内其他元素的状态。
template <uint8_t _b>
typename BitVector<_b>::Reference& BitVector<_b>::Reference::operator=(uint8_t v) {
  // 将低位掩码对齐到目标位域。
  uint8_t mask = MASK << this->m_shift;
  // 清除旧位域后合并新值，超出位宽的高位被丢弃。
  char packed_value = (*this->m_data_iterator & ~mask) |
                      ((v << this->m_shift) & mask);
  // 使用游标副本写入，避免推进代理自身的位置。
  bufferlist::iterator it(this->m_data_iterator);
  // 最后一个参数使底层缓冲的缓存校验失效，向量块校验待编码时重算。
  it.copy_in(1, &packed_value, true);
  return *this;
}

template <uint8_t _b>
auto BitVector<_b>::generate_test_instances() -> std::list<BitVector> {
  std::list<BitVector> o;

  o.emplace_back();

  BitVector b;
  const uint64_t radix = 1 << b.BIT_COUNT;
  const uint64_t size = 1024;

  b.resize(size, false);
  for (uint64_t i = 0; i < size; ++i) {
    b[i] = rand() % radix;
  }
  o.push_back(std::move(b));
  return o;
}


// 为两位对象映射接入通用编解码入口。
WRITE_CLASS_ENCODER(ceph::BitVector<2>)

template <uint8_t _b>
inline std::ostream& operator<<(std::ostream& out, const ceph::BitVector<_b> &b)
{
  out << "ceph::BitVector<" << _b << ">(size=" << b.size() << ", data="
      << b.get_data() << ")";
  return out;
}
}

#endif // BIT_VECTOR_HPP
