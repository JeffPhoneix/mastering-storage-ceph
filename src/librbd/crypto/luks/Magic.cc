// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Magic.h"

#include "common/dout.h"
#include "common/errno.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::luks::Magic: " << __func__ \
                           << ": "

namespace librbd {
namespace crypto {
namespace luks {

namespace {

// 主副头的标记都由四个字母和两个固定尾字节组成。
constexpr uint64_t MAGIC_LENGTH = 6;
// 库解析前要求恢复的标准头标记。
const std::string LUKS_MAGIC = "LUKS\xba\xbe";
// 有父镜像时写入的专用标记，保留标准尾字节。
const std::string RBD_CLONE_MAGIC = "RBDL\xba\xbe";

} // anonymous namespace

// 按字节提取版本或头长度，字节序由字段使用方转换。
int Magic::read(ceph::bufferlist &bl, uint32_t bl_off,
                uint32_t read_size, char* result) {
  // 当前缓冲区不足以覆盖字段时返回参数错误，供加载方决定是否重读。
  if (bl_off + read_size > bl.length()) {
    return -EINVAL;
  }

  // 复制到本地整数，避免直接按整数类型解引用缓冲区。
  memcpy(result, bl.c_str() + bl_off, read_size);
  return 0;
}

// 将字节比较结果转成可区分短读的三态值。
int Magic::cmp(ceph::bufferlist &bl, uint32_t bl_off,
               const std::string &cmp_str) {
  auto cmp_length = cmp_str.length();

  // 缺少比较所需字节时不能直接判定为不匹配。
  if (bl_off + cmp_length > bl.length()) {
    return -EINVAL;
  }

  // 只要有字节不同就返回零，语义与原始比较函数相反。
  if (memcmp(bl.c_str() + bl_off, cmp_str.c_str(), cmp_length)) {
    return 0;
  }

  // 整段相等时返回正值供调用者判断命中。
  return 1;
}

// 仅检查主头起始处的标准标记，版本留待后续解析。
int Magic::is_luks(ceph::bufferlist& bl) {
  return cmp(bl, 0, LUKS_MAGIC);
}

// 从同一位置检测子镜像使用的专用标记。
int Magic::is_rbd_clone(ceph::bufferlist& bl) {
  return cmp(bl, 0, RBD_CLONE_MAGIC);
}

// 主副头的四个字母顺序相反，交换两对位置并保留尾字节。
void Magic::transform_secondary_header_magic(char* magic) {
  std::swap(magic[0], magic[3]);
  std::swap(magic[1], magic[2]);
}

// 先确定转换方向并校验版本相关字段，最后才改写主头。
int Magic::replace_magic(CephContext* cct, ceph::bufferlist& bl) {
  const std::string *old_magic, *new_magic;
  // 格式化子镜像时从标准标记切换到克隆标记。
  if (is_luks(bl) > 0) {
    old_magic = &LUKS_MAGIC;
    new_magic = &RBD_CLONE_MAGIC;
  } else if (is_rbd_clone(bl) > 0) {
    // 加载或扁平化克隆头时执行反向转换。
    old_magic = &RBD_CLONE_MAGIC;
    new_magic = &LUKS_MAGIC;
  } else {
    // 两种标记都未命中时返回序列错误，不猜测原格式。
    lderr(cct) << "invalid magic: " << dendl;
    return -EILSEQ;
  }

  // read luks version
  uint16_t version;
  // 紧跟六字节标记的是两字节大端版本号。
  auto r = read(bl, MAGIC_LENGTH, sizeof(version), (char*)&version);
  // 版本字段不完整时不能决定是否还要检查副头。
  if (r < 0) {
    lderr(cct) << "cannot read header version: " << cpp_strerror(r) << dendl;
    return r;
  }
  // 先转为主机字节序，再按版本选择布局。
  boost::endian::big_to_native_inplace(version);

  switch (version) {
    // 第一版只需执行末尾的主头替换。
    case 1: {
      // LUKS1, no secondary header
      break;
    }
    // 第二版通过主头内记录的长度定位副头。
    case 2: {
      // LUKS2, secondary header follows primary header
      // read header size
      uint64_t hdr_size;
      // 从版本号之后取八字节主头长度，单位为字节。
      r = read(bl, MAGIC_LENGTH + sizeof(version), sizeof(hdr_size),
                    (char*)&hdr_size);
      // 长度字段缺失时把读取错误传回，尚未修改缓冲区。
      if (r < 0) {
        lderr(cct) << "cannot read header size: " << cpp_strerror(r) << dendl;
        return r;
      }
      // 将磁盘大端长度转换为本机可用的偏移。
      boost::endian::big_to_native_inplace(hdr_size);

      // 按转为 32 位的长度检查副头六字节是否已读入，缺失时允许加载方扩大读取范围。
      if ((uint32_t)hdr_size + MAGIC_LENGTH > bl.length()) {
        ldout(cct, 20) << "cannot replace secondary header magic" << dendl;
        return -EINVAL;
      }

      // check secondary header magic
      // 主头长度也是副头相对镜像开头的字节偏移。
      auto secondary_header_magic = bl.c_str() + hdr_size;
      // 暂时还原为主头字母顺序，以便和旧标记逐字节比较。
      transform_secondary_header_magic(secondary_header_magic);
      auto is_secondary_header_magic_valid =
              !memcmp(secondary_header_magic, old_magic->c_str(), MAGIC_LENGTH);
      // 主副头原标记不一致时不能只转换其中一份。
      if (!is_secondary_header_magic_valid) {
        // 返回序列错误前撤销刚才的原地反转。
        transform_secondary_header_magic(secondary_header_magic);
        lderr(cct) << "invalid secondary header magic" << dendl;
        return -EILSEQ;
      }

      // replace secondary header magic
      // 先写入目标标记，再恢复副头要求的逆序字母排列。
      memcpy(secondary_header_magic, new_magic->c_str(), MAGIC_LENGTH);
      transform_secondary_header_magic(secondary_header_magic);

      break;
    }
    // 未知版本无法确定副头布局，拒绝改写。
    default: {
      lderr(cct) << "bad header version: " << version << dendl;
      return -EINVAL;
    }
  }

  // switch primary header magic
  // 只有版本检查及所需副头转换都成功后才覆盖开头六字节。
  memcpy(bl.c_str(), new_magic->c_str(), MAGIC_LENGTH);

  return 0;
}

} // namespace luks
} // namespace crypto
} // namespace librbd
