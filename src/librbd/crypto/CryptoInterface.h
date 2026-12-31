// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_CRYPTO_INTERFACE_H
#define CEPH_LIBRBD_CRYPTO_CRYPTO_INTERFACE_H

#include "include/buffer.h"
#include "include/intarith.h"
#include "librbd/io/Types.h"

namespace librbd {
namespace crypto {

// 对象分派层通过此接口按镜像数据区位置变换整块，并整理稀疏读结果。
class CryptoInterface {

public:
  // 格式对象可通过接口指针销毁块加密实现。
  virtual ~CryptoInterface() = default;

  // 用数据区内的字节偏移定位首块，成功时缓冲链内容替换为密文。
  virtual int encrypt(ceph::bufferlist* data, uint64_t image_offset) = 0;
  // 按写入时相同的位置解密整块，失败后不能将缓冲链当作完整明文。
  virtual int decrypt(ceph::bufferlist* data, uint64_t image_offset) = 0;
  // 返回读写对齐所用的加密块字节数。
  virtual uint64_t get_block_size() const = 0;
  // 返回从原始镜像起点到数据区的字节距离。
  virtual uint64_t get_data_offset() const = 0;
  // 密钥指针由实现持有，使用时须保证实现仍存活。
  virtual const unsigned char* get_key() const = 0;
  // 返回密钥占用的字节数，包含 XTS 的两个子密钥。
  virtual int get_key_length() const = 0;

  // 返回覆盖原区间所需的前补和后补字节数。
  inline std::pair<uint64_t, uint64_t> get_pre_and_post_align(
          uint64_t off, uint64_t len) {
    // 空区间即使起点未对齐也不触及任何块。
    if (len == 0) {
      return std::make_pair(0, 0);
    }
    // 块大小为二的幂，按块内余量计算两端距离。
    auto block_size = get_block_size();
    // 起点回退到块首，右开端点已对齐时无需再向后扩展。
    return std::make_pair(p2phase(off, block_size),
                          p2nphase(off + len, block_size));
  }

  // 将补齐量换算为新的起点和长度，第二项仍以字节计。
  inline std::pair<uint64_t, uint64_t> align(uint64_t off, uint64_t len) {
    // 读扩展与写时保留旧数据使用相同的边界。
    auto aligns = get_pre_and_post_align(off, len);
    return std::make_pair(off - aligns.first,
                          len + aligns.first + aligns.second);
  }

  // 只有两端都无需补齐时才允许直接走整块路径。
  inline bool is_aligned(uint64_t off, uint64_t len) {
    auto aligns = get_pre_and_post_align(off, len);
    return aligns.first == 0 && aligns.second == 0;
  }

  // 对象读按整批选择路径，任一段需要扩展就转入裁剪流程。
  inline bool is_aligned(const io::ReadExtents& extents) {
    // 逐段检查，空列表会直接通过。
    for (const auto& extent: extents) {
      // 首个未对齐区间即可决定整批的处理方式。
      if (!is_aligned(extent.offset, extent.length)) {
        return false;
      }
    }
    return true;
  }

  // 为每个原区间追加一个覆盖它的整块区间。
  inline void align_extents(const io::ReadExtents& extents,
                            io::ReadExtents* aligned_extents) {
    // 保留输入顺序，即使扩展后重叠也要让裁剪方能按下标配对。
    for (const auto& extent: extents) {
      // 只计算读取范围，明文由后续对象读填入。
      auto aligned = align(extent.offset, extent.length);
      // 追加到调用方的结果容器，不清空原有条目。
      aligned_extents->emplace_back(aligned.first, aligned.second);
    }
  }

  // 消费按对象偏移排序的紧凑密文，在整块边界上重建明文及其区间表。
  inline int decrypt_aligned_extent(io::ReadExtent& extent,
                                    uint64_t image_offset) {
    // 无请求长度或未返回任何数据时保留空洞，避免对整段空洞做解密。
    if (extent.length == 0 || extent.bl.length() == 0) {
      return 0;
    }

    // 有字节却没有稀疏表时，按从请求起点连续返回的数据处理。
    if (extent.extent_map.empty()) {
      // 使用实际返回长度，不能将请求末尾未读到的字节算作密文。
      extent.extent_map.emplace_back(extent.offset, extent.bl.length());
    }

    // 紧凑存放已解密的各组数据，整块间隙不占缓冲空间。
    ceph::bufferlist result_bl;
    // 每个结果区间记录对象内的起点和明文字节数。
    io::Extents result_extent_map;

    // 暂存扩展后相接或重叠的一组密文。
    ceph::bufferlist curr_block_bl;
    // 游标指向下一处待填充的对象字节。
    auto curr_offset = extent.offset;
    // 组首决定解密所需的镜像偏移。
    auto curr_block_start_offset = curr_offset;
    // 组尾为右开端点，初始区间为空。
    auto curr_block_end_offset = curr_offset;

    // this will add a final loop iteration for decrypting the last extent
    // 在请求末尾再隔一块放置空段，保证最后一组也会触发结算。
    extent.extent_map.emplace_back(
            extent.offset + extent.length + get_block_size(), 0);

    // 每轮从缓冲链头部取出当前区间对应的实际密文。
    for (auto [off, len]: extent.extent_map) {
      // 先看整块覆盖范围，原始片段之间有空隙仍可能属于同一块。
      auto [aligned_off, aligned_len] = align(off, len);
      // 只有扩展后仍隔着空洞才结束上一组，相接的区间一起解密。
      if (aligned_off > curr_block_end_offset) {
        // 末段不足整块时先补齐尾部密文字节。
        curr_block_bl.append_zero(curr_block_end_offset - curr_offset);
        auto curr_block_length = curr_block_bl.length();
        // 起始位置就是空洞时没有上一组需要输出。
        if (curr_block_length > 0) {
          // 将组首相对请求起点的增量加到数据区偏移，保持块位置与写入一致。
          auto r = decrypt(
                  &curr_block_bl,
                  image_offset + curr_block_start_offset - extent.offset);
          // 失败立即返回，原缓冲链已被逐段取走，不能直接重用它重试。
          if (r != 0) {
            return r;
          }

          // 把整组明文移入结果，并按扩展后的范围登记。
          curr_block_bl.splice(0, curr_block_length, &result_bl);
          result_extent_map.emplace_back(
                  curr_block_start_offset, curr_block_length);
        }

        // 跳过整块空洞，从新组的块首重新累计。
        curr_block_start_offset = aligned_off;
        curr_block_end_offset = aligned_off + aligned_len;
        curr_offset = aligned_off;
      }

      // 将本组内未返回的密文字节补零，保留后续片段在块内的位置。
      curr_block_bl.append_zero(off - curr_offset);
      // 紧凑输入不含空洞，按实际长度从链首移走即可。
      extent.bl.splice(0, len, &curr_block_bl);
      // 游标跟随实际片段末尾，组尾则跟随对齐后的末尾。
      curr_offset = off + len;
      curr_block_end_offset = aligned_off + aligned_len;
    }

    // 所有组成功后一起替换数据和区间表，哨兵不会进入结果。
    extent.bl = std::move(result_bl);
    extent.extent_map = std::move(result_extent_map);

    return 0;
  }
};

} // namespace crypto
} // namespace librbd

#endif // CEPH_LIBRBD_CRYPTO_CRYPTO_INTERFACE_H
