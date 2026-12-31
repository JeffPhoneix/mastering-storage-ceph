// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

// SloppyCRCMap 按块首字节偏移保存整块 CRC，缺项表示内容未知，共享实例的读写互斥由调用方负责。
// 构造时允许 block_size 为零以便随后解码，调用任何按块取模的接口前须设为正数。
// set_block_size 用全一初值 crc_iv 重算整块零数据的 zero_crc，块长为零时直接保留初值。
// 改变块长不会重建 crc_map，原有条目不能直接按新粒度解释。
// write 和 zero 只为完整覆盖的块建立记录，truncate 从包含截断点的块起删除记录。
// clone_range 从 srcoff 向目标 offset 转移可复用的校验值，调用方另行复制数据。
// write 和 clone_range 的 out 仅用于报告表项变化，传空指针仍会更新映射。
// read 返回有记录且校验不符的整块数，传空 err 只省略明细。
// encode 只保存块长和映射，decode 从块长恢复零块校验值。
#ifndef CEPH_COMMON_SLOPPYCRCMAP_H
#define CEPH_COMMON_SLOPPYCRCMAP_H

#include <map>

#include "include/encoding.h"

namespace ceph {
class Formatter;
}

/**
 * SloppyCRCMap
 *
 * Opportunistically track CRCs on any reads or writes that cover full
 * blocks.  Verify read results when we have CRC data available for
 * the given extent.
 */
class SloppyCRCMap {
  static const int crc_iv = 0xffffffff;

  std::map<uint64_t, uint32_t> crc_map;  // offset -> crc(-1)
  uint32_t block_size;
  uint32_t zero_crc;

public:
  SloppyCRCMap(uint32_t b=0) {
    set_block_size(b);
  }

  void set_block_size(uint32_t b) {
    block_size = b;
    //zero_crc = ceph_crc32c(0xffffffff, NULL, block_size);
    if (b) {
      ceph::buffer::list bl;
      bl.append_zero(block_size);
      zero_crc = bl.crc32c(crc_iv);
    } else {
      zero_crc = crc_iv;
    }
  }

  /// update based on a write
  void write(uint64_t offset, uint64_t len, const ceph::buffer::list& bl,
	     std::ostream *out = NULL);

  /// update based on a truncate
  void truncate(uint64_t offset);

  /// update based on a zero/punch_hole
  void zero(uint64_t offset, uint64_t len);

  /// update based on a zero/punch_hole
  void clone_range(uint64_t offset, uint64_t len, uint64_t srcoff, const SloppyCRCMap& src,
		   std::ostream *out = NULL);

  /**
   * validate a read result
   *
   * @param offset offset
   * @param length length
   * @param bl data read
   * @param err option ostream to describe errors in detail
   * @returns error count, 0 for success
   */
  int read(uint64_t offset, uint64_t len, const ceph::buffer::list& bl, std::ostream *err);

  void encode(ceph::buffer::list& bl) const;
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<SloppyCRCMap> generate_test_instances();
};
WRITE_CLASS_ENCODER(SloppyCRCMap)

#endif
