// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_LUKS_MAGIC_H
#define CEPH_LIBRBD_CRYPTO_LUKS_MAGIC_H

#include "common/ceph_context.h"
#include "include/buffer.h"

namespace librbd {
namespace crypto {
namespace luks {

// 在镜像头缓冲区中识别和双向转换标准标记与克隆标记。
class Magic {
public:
  // 标准头匹配返回一，不匹配返回零，字节不足返回负值。
  static int is_luks(ceph::bufferlist& bl);
  // 按相同三态约定识别克隆头，不检查版本和密钥槽。
  static int is_rbd_clone(ceph::bufferlist& bl);

  // 根据原标记决定转换方向，第二版还要求副头标记与主头一致。
  static int replace_magic(CephContext* cct, ceph::bufferlist& bl);
private:
  // 从字节偏移处把定长字段复制到调用者提供的空间。
  static int read(ceph::bufferlist& bl, uint32_t bl_off,
                  uint32_t read_size, char* result);
  // 按目标串的实际长度比较，区分数据不足与内容不符。
  static int cmp(ceph::bufferlist& bl, uint32_t bl_off,
                 const std::string& cmp_str);
  // 就地反转副头标记前四字节，重复一次即可复原。
  static void transform_secondary_header_magic(char* magic);
};

} // namespace luks
} // namespace crypto
} // namespace librbd

#endif // CEPH_LIBRBD_CRYPTO_LUKS_MAGIC_H
