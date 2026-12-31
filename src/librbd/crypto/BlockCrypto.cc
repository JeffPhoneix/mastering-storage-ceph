// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/crypto/BlockCrypto.h"
#include "include/byteorder.h"
#include "include/ceph_assert.h"
#include "include/scope_guard.h"

#include <bit>
#include <stdlib.h>

namespace librbd {
namespace crypto {

// 从已初始化的后端取得初始向量长度，并在接收请求前校验分块参数。
template <typename T>
BlockCrypto<T>::BlockCrypto(CephContext* cct, DataCryptor<T>* data_cryptor,
                            uint64_t block_size, uint64_t data_offset)
     : m_cct(cct), m_data_cryptor(data_cryptor), m_block_size(block_size),
       m_data_offset(data_offset), m_iv_size(data_cryptor->get_iv_size()) {
  // CryptoInterface 用二次幂掩码计算首尾补齐量，块大小必须是非零的二次幂。
  ceph_assert(std::has_single_bit(block_size));
  // 每次只提交一个加密块，其长度必须容纳整数个后端密码块。
  ceph_assert((block_size % data_cryptor->get_block_size()) == 0);
  // 相邻块的起始扇区号按整扇区递增，不能留下不足一个扇区的余数。
  ceph_assert((block_size % 512) == 0);
}

// 释放构造时接管的后端，OpenSSL 后端在析构时擦除并释放密钥副本。
template <typename T>
BlockCrypto<T>::~BlockCrypto() {
  if (m_data_cryptor != nullptr) {
    delete m_data_cryptor;
    m_data_cryptor = nullptr;
  }
}

// 同步变换整个列表，每块按镜像位置设置初始向量，缓冲段边界不改变分块。
template <typename T>
int BlockCrypto<T>::crypt(ceph::bufferlist* data, uint64_t image_offset,
                           CipherMode mode) {
  // 即使列表为空也先检查起点，块内偏移无法直接作为新块的起点。
  if (image_offset % m_block_size != 0) {
    lderr(m_cct) << "image offset: " << image_offset
                 << " not aligned to block size: " << m_block_size << dendl;
    return -EINVAL;
  }
  // 只要求总长覆盖整块，尾块不足时返回参数错误，两处早退均保留输入。
  if (data->length() % m_block_size != 0) {
    lderr(m_cct) << "data length: " << data->length()
                 << " not aligned to block size: " << m_block_size << dendl;
    return -EINVAL;
  }

  // 整次调用复用栈上的初始向量，每块只改写扇区号，其余字节保持为零。
  unsigned char* iv = (unsigned char*)alloca(m_iv_size);
  memset(iv, 0, m_iv_size);

  // 先让源列表持有输入各段的引用，再将调用方列表腾出作为输出。
  bufferlist src = *data;
  data->clear();

  // 按加密或解密方向取得一个上下文，后续各块只需重设初始向量。
  auto ctx = m_data_cryptor->get_context(mode);
  // 获取失败时尚无上下文可归还，返回输入输出错误时调用方列表已空。
  if (ctx == nullptr) {
    lderr(m_cct) << "unable to get crypt context" << dendl;
    return -EIO;
  }

  // 成功和中途出错都按原方向归还上下文，直接使用 OpenSSL 后端时在此释放。
  auto sg = make_scope_guard([&] {
      m_data_cryptor->return_context(ctx, mode); });

  // 上层已扣除加密头，按数据区内的字节偏移计算首个 512 字节扇区的编号。
  auto sector_number = image_offset / 512;
  // XTS 整块变换保持长度，按输入总长准备连续输出，追加器析构时更新列表长度。
  auto appender = data->get_contiguous_appender(src.length());
  // 当前块的输出位置要保留到拼齐输入为止。
  unsigned char* out_buf_ptr = nullptr;
  // 跨段时复用一块栈空间，计数为零表示没有待补齐的前缀。
  unsigned char* leftover_block = (unsigned char*)alloca(m_block_size);
  uint32_t leftover_size = 0;
  // 按列表顺序遍历各段，进入下一段时继承尚未凑齐的块及其上下文。
  for (auto buf = src.buffers().begin(); buf != src.buffers().end(); ++buf) {
    // 输入指针和未消费字节数只描述当前段。
    auto in_buf_ptr = reinterpret_cast<const unsigned char*>(buf->c_str());
    auto remaining_buf_bytes = buf->length();
    // 每轮处理至多一块，当前段耗尽时可带着半块数据退出内层循环。
    while (remaining_buf_bytes > 0) {
      // 只有新块才分配输出位置并推进扇区号，续接前一段时沿用原块的设置。
      if (leftover_size == 0) {
        // 将块首扇区号按 64 位小端序写入初始向量，读写双方使用相同的字节布局。
        auto block_offset_le = ceph_le64(sector_number);
        memcpy(iv, &block_offset_le, sizeof(block_offset_le));
        // 为这一块重置密码状态，避免沿用上一块的运算进度。
        auto r = m_data_cryptor->init_context(ctx, iv, m_iv_size);
        // 初始化失败时原样上报后端错误，之前完成的块不会回滚。
        if (r != 0) {
          lderr(m_cct) << "unable to init cipher's IV" << dendl;
          return r;
        }

        // 先预留整块并推进追加器，即使后续变换失败，列表长度也可能包含这块。
        out_buf_ptr = reinterpret_cast<unsigned char*>(
                appender.get_pos_add(m_block_size));
        // 例如块长为 4096 字节时，下一块的扇区号增加 8。
        sector_number += m_block_size / 512;
      }

      // 有待补前缀或本段不够一块时才复制，连续的整块可直接交给后端。
      if (leftover_size > 0 || remaining_buf_bytes < m_block_size) {
        // 同时受本块缺口和当前段余量限制，下一块的数据留给下一轮。
        auto copy_size = std::min(
                (uint32_t)m_block_size - leftover_size, remaining_buf_bytes);
        // 接在已有前缀之后，按实际复制量同步推进输入位置和拼块进度。
        memcpy(leftover_block + leftover_size, in_buf_ptr, copy_size);
        in_buf_ptr += copy_size;
        leftover_size += copy_size;
        remaining_buf_bytes -= copy_size;
      }

      // 尚未拼齐时跳过两条变换路径，产出为零，输出指针留在原位。
      int crypto_output_length = 0;
      if (leftover_size == 0) {
        // 未走复制路径说明本段至少还剩一整块，直接读取源缓冲区。
        crypto_output_length = m_data_cryptor->update_context(
              ctx, in_buf_ptr, out_buf_ptr, m_block_size);

        // 直接读取的输入此时才计入本段已消费字节。
        in_buf_ptr += m_block_size;
        remaining_buf_bytes -= m_block_size;
      } else if (leftover_size == m_block_size) {
        // 跨段块凑齐后一次提交，复制时已消费输入，此处只清零拼块计数。
        crypto_output_length = m_data_cryptor->update_context(
              ctx, leftover_block, out_buf_ptr, m_block_size);
        leftover_size = 0;
      }

      // 两条路径都以负值表示失败，调用方必须丢弃本次输出。
      if (crypto_output_length < 0) {
        lderr(m_cct) << "crypt update failed" << dendl;
        return crypto_output_length;
      }

      // 按后端返回的字节数移动局部指针，追加器已在块开始时预留空间。
      out_buf_ptr += crypto_output_length;
    }
  }

  // 总长对齐保证末段不会留下半块，返回零只表示内存中的变换完成。
  return 0;
}

// 普通写入和克隆复制到子镜像时，都用目标数据区偏移生成密文。
template <typename T>
int BlockCrypto<T>::encrypt(ceph::bufferlist* data, uint64_t image_offset) {
  return crypt(data, image_offset, CipherMode::CIPHER_MODE_ENC);
}

// 读取时按对齐区间的起点还原写入时的初始向量序列。
template <typename T>
int BlockCrypto<T>::decrypt(ceph::bufferlist* data, uint64_t image_offset) {
  return crypt(data, image_offset, CipherMode::CIPHER_MODE_DEC);
}

} // namespace crypto
} // namespace librbd

// 为 build_crypto 创建的 OpenSSL 后端显式实例化分块实现。
template class librbd::crypto::BlockCrypto<EVP_CIPHER_CTX>;
