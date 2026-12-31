/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Mirantis, Inc.
 *
 * Author: Adam Kupczyk <akupczyk@mirantis.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#include "crypto/isa-l/isal_crypto_accel.h"

#include "isa-l_crypto/aes_cbc.h"
#include "isa-l_crypto/aes_gcm.h"
#include "isa-l_crypto/aes_keyexp.h"
#include "include/compat.h"  // for ceph_memzero_s
#include <cstdint>
#include <cstring>

// 同步加密一段 CBC 数据，初始向量由 RGW 根据流偏移生成。
bool ISALCryptoAccel::cbc_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                             const unsigned char (&iv)[AES_256_IVSIZE],
                             const unsigned char (&key)[AES_256_KEYSIZE],
                             optional_yield y)
{
  // size 按字节计，必须是 16 字节分组的整数倍，接口不补齐尾部。
  if (unlikely((size % AES_256_IVSIZE) != 0)) {
    return false;
  }
  // 在本次调用的栈上按 16 字节对齐存放加密和解密轮密钥。
  alignas(16) struct isal_cbc_key_data keys_blk;
  // 从 256 位原始密钥展开两套轮密钥，失败时不调用加密函数。
  if (isal_aes_keyexp_256(&key[0], keys_blk.enc_keys, keys_blk.dec_keys) != 0) {
    return false;
  }
  // 只取加密轮密钥，从指定初始向量开始写出等长密文，底层返回零才算成功。
  return isal_aes_cbc_enc_256(in, &iv[0], keys_blk.enc_keys, out, size) == 0;
}
// 按本段的初始向量解密，RGW 在返回失败时停止后续分块。
bool ISALCryptoAccel::cbc_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                             const unsigned char (&iv)[AES_256_IVSIZE],
                             const unsigned char (&key)[AES_256_KEYSIZE],
                             optional_yield y)
{
  // 密文长度若不是 16 字节的整数倍，整段拒绝解密。
  if (unlikely((size % AES_256_IVSIZE) != 0)) {
    return false;
  }
  // 每次调用独占对齐的轮密钥缓冲区，不依赖前一次加密留下的状态。
  alignas(16) struct isal_cbc_key_data keys_blk;
  // 解密也从原始密钥展开，展开出错就直接向上层返回失败。
  if (isal_aes_keyexp_256(&key[0], keys_blk.enc_keys, keys_blk.dec_keys) != 0) {
    return false;
  }
  // 选用解密轮密钥恢复 size 字节明文，并将底层状态码转换为布尔结果。
  return isal_aes_cbc_dec_256(in, &iv[0], keys_blk.dec_keys, out, size) == 0;
}

/*
 * Constant-time byte comparison to prevent timing attacks on tag verification.
 * Always compares all bytes regardless of differences found.
 */
// 密钥匹配和标签核对共用此比较，长度由各自的固定字节数决定。
static inline bool ct_memeq(const unsigned char* a, const unsigned char* b, size_t len)
{
  // 从无差异开始，用同一字节累计所有位置的差异位。
  volatile unsigned char diff = 0;
  // 即使前面已有差异，仍遍历剩下的每个字节。
  for (size_t i = 0; i < len; ++i) {
    // 异或找出当前字节的不同位，按位或保留之前已发现的差异。
    diff |= static_cast<unsigned char>(a[i] ^ b[i]);
  }
  // 仅当所有位置都相等时累计值才为零。
  return diff == 0;
}

/*
 * Thread-local GCM key cache to avoid re-running isal_aes_gcm_pre_256() for
 * repeated keys. Key material is securely wiped on thread exit.
 */
// 每个使用 GCM 的线程只保留最近一把密钥及其预计算结果。
struct gcm_key_cache_t {
  // 保存原始密钥的 32 字节副本，后续按内容判断能否复用。
  unsigned char last_key[CryptoAccel::AES_256_KEYSIZE];
  // 按 16 字节对齐存放供加密和解密共用的预计算数据。
  alignas(16) isal_gcm_key_data cached_gkey;

  // 线程退出销毁缓存时，原始密钥和预计算材料都要清除。
  ~gcm_key_cache_t() {
    // 覆盖用于命中比较的整个密钥数组。
    ceph_memzero_s(last_key, sizeof(last_key), sizeof(last_key));
    // 连同结构体内的派生数据一起清零，再由智能指针释放存储。
    ceph_memzero_s(&cached_gkey, sizeof(cached_gkey), sizeof(cached_gkey));
  }
};

// 借出当前线程的预计算数据，同线程换用其他密钥时会改写这块存储。
static inline const isal_gcm_key_data* get_cached_gcm_key(const unsigned char* key)
{
  // 各线程分别持有缓存，无需给不同线程的密钥替换操作加互斥锁。
  static thread_local std::unique_ptr<gcm_key_cache_t> cache;

  // 本线程首次使用时才分配缓存，后续调用沿用同一对象。
  if (!cache)
    // 值初始化会把 last_key 置零，此处没有单独记录是否已完成预计算。
    cache = std::make_unique<gcm_key_cache_t>();

  // 只有密钥内容不同时才更新，因此首次传入全零密钥也会跳过预计算。
  if (!ct_memeq(cache->last_key, key, CryptoAccel::AES_256_KEYSIZE)) {
    // 在原槽位为新密钥生成 GCM 所需的数据。
    isal_aes_gcm_pre_256(key, &cache->cached_gkey);
    // 复制本次密钥供下次比较，无需调用方延长输入数组的生命周期。
    memcpy(cache->last_key, key, CryptoAccel::AES_256_KEYSIZE);
  }

  // 命中和更新都返回缓存内部地址，调用方不负责释放。
  return &cache->cached_gkey;
}

// 同步加密一块数据，由调用方分别接收等长密文和认证标签。
bool ISALCryptoAccel::gcm_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                                   const unsigned char (&iv)[AES_GCM_IV_SIZE],
                                   const unsigned char (&key)[AES_256_KEYSIZE],
                                   const unsigned char* aad, size_t aad_len,
                                   unsigned char* tag,
                                   optional_yield y)
{
  // 即便 size 为零也要求输入和输出指针非空，失败时尚未写入标签。
  if (!out || !in) {
    return false;
  }

  // 取本线程的密钥预计算结果，连续处理同一对象的分块时可以复用。
  const isal_gcm_key_data* gkey = get_cached_gcm_key(&key[0]);
  // 每块单独分配运算上下文，避免把上一块的认证状态带入本块。
  alignas(16) struct isal_gcm_context_data gctx;

  // 正文和附加数据长度均以字节计，RGW 将块序号编码为 8 字节大端附加数据参与认证。
  isal_aes_gcm_enc_256(gkey, &gctx,
                  reinterpret_cast<uint8_t*>(out),
                  reinterpret_cast<const uint8_t*>(in),
                  static_cast<uint64_t>(size),
                  const_cast<unsigned char*>(&iv[0]),
                  reinterpret_cast<const uint8_t*>(aad),
                  static_cast<uint64_t>(aad_len),
                  tag, AES_GCM_TAGSIZE);

  // 底层调用结束后直接返回真，RGW 据此继续处理下一块。
  return true;
}

// 先解密并计算本块标签，再与调用方从密文末尾取出的标签核对。
bool ISALCryptoAccel::gcm_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                                   const unsigned char (&iv)[AES_GCM_IV_SIZE],
                                   const unsigned char (&key)[AES_256_KEYSIZE],
                                   const unsigned char* aad, size_t aad_len,
                                   const unsigned char* tag,
                                   optional_yield y)
{
  // 缺少输入或输出缓冲区就直接失败，不进入后面的标签失配清零分支。
  if (!out || !in) {
    return false;
  }

  // 复用当前线程的密钥材料，本块的初始向量和附加数据仍由调用方指定。
  const isal_gcm_key_data* gkey = get_cached_gcm_key(&key[0]);
  // 本次解密独占对齐的上下文，返回后不再保留块内状态。
  alignas(16) struct isal_gcm_context_data gctx;

  // 另存 16 字节计算结果，保留调用方提供的预期标签用于比较。
  unsigned char computed_tag[AES_GCM_TAGSIZE];
  // 底层先向 out 写入待验证的明文，size 只包含密文字节，不含尾随标签。
  isal_aes_gcm_dec_256(gkey, &gctx,
                  reinterpret_cast<uint8_t*>(out),
                  reinterpret_cast<const uint8_t*>(in),
                  static_cast<uint64_t>(size),
                  const_cast<unsigned char*>(&iv[0]),
                  reinterpret_cast<const uint8_t*>(aad),
                  static_cast<uint64_t>(aad_len),
                  computed_tag, AES_GCM_TAGSIZE);

  // 比较完整标签，RGW 收到失败后直接终止本次解密，不再改用软件实现重试。
  if (!ct_memeq(computed_tag, &tag[0], AES_GCM_TAGSIZE)) {
    // 只清零本次调用写入的 size 字节，之前各块的暂存结果由上层管理。
    memset(out, 0, size);  // Clear output on auth failure
    return false;
  }

  // 标签一致才允许使用该块明文，RGW 等所有块通过后再追加到输出。
  return true;
}
