/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Intel Corporation
 *
 * Author: Qiaowei Ren <qiaowei.ren@intel.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#include "crypto/openssl/openssl_crypto_accel.h"
#include <openssl/evp.h>
#include "common/debug.h"

// -----------------------------------------------------------------------------
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_crypto
#undef dout_prefix
#define dout_prefix _prefix(_dout)

static std::ostream&
_prefix(std::ostream* _dout)
{
  return *_dout << "OpensslCryptoAccel: ";
}
// -----------------------------------------------------------------------------

// EVP 用 1 表示调用成功，初始化时另用 1 和 0 区分加密与解密方向。
#define EVP_SUCCESS 1
#define AES_ENCRYPT 1
#define AES_DECRYPT 0

// 两个 CBC 入口共用无填充变换，调用方负责传入整分组并预留等长输出区。
bool evp_transform(unsigned char* out, const unsigned char* in, size_t size,
                   const unsigned char* iv,
                   const unsigned char* key,
                   ENGINE* engine,
                   const EVP_CIPHER* const type,
                   const int encrypt)
{
  // 将 EVP 的释放函数绑定到局部指针，后续任一步早退都会释放已分配的上下文。
  using pctx_t = std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)>;
  // 每段独立建立链式状态，避免沿用上一段的末尾密文作为初始向量。
  pctx_t pctx{ EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free };

  // 分配失败时尚未读取输入或写入输出。
  if (!pctx) {
    derr << "failed to create evp cipher context" << dendl;
    return false;
  }

  // 一次设定算法、引擎、密钥、初始向量和方向，初始化失败就停止本段变换。
  if (EVP_CipherInit_ex(pctx.get(), type, engine, key, iv, encrypt) != EVP_SUCCESS) {
    derr << "EVP_CipherInit_ex failed" << dendl;
    return false;
  }

  // RGW 单独处理不足一组的尾部，若无法关闭填充就不能维持整组输入输出等长的约定。
  if (EVP_CIPHER_CTX_set_padding(pctx.get(), 0) != EVP_SUCCESS) {
    derr << "failed to disable PKCS padding" << dendl;
    return false;
  }

  // EVP 以 int 计字节，RGW 每次最多传入 4096 字节，实际写入量由 len_update 接收。
  int len_update = 0;
  // 一次提交整段，失败时调用方不能把输出区当作完整结果。
  if (EVP_CipherUpdate(pctx.get(), out, &len_update, in, size) != EVP_SUCCESS) {
    derr << "EVP_CipherUpdate failed" << dendl;
    return false;
  }
  
  // 收尾从已写字节之后开始，即使预期没有剩余数据也要检查 EVP 的完成状态。
  int len_final = 0;
  if (EVP_CipherFinal_ex(pctx.get(), out + len_update, &len_final) != EVP_SUCCESS) {
    derr << "EVP_CipherFinal_ex failed" << dendl;
    return false;
  }

  // 无填充且输入为整组时，全部输出都应已在更新阶段写完。
  ceph_assert(len_final == 0);
  // 总字节数不符也向上返回失败，RGW 据此停止后续分块。
  return (len_update + len_final) == static_cast<int>(size);
}
                        
// 对 RGW 已按流偏移准备好初始向量的一段明文执行 AES-256-CBC 加密。
bool OpenSSLCryptoAccel::cbc_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                             const unsigned char (&iv)[AES_256_IVSIZE],
                             const unsigned char (&key)[AES_256_KEYSIZE],
                             optional_yield y)
{
  // CBC 初始向量与 AES 分组同为 16 字节，长度有余数时直接拒绝整次调用。
  if (unlikely((size % AES_256_IVSIZE) != 0)) {
    return false;
  }

  // 使用调用方的 32 字节密钥和本段初始向量，空引擎指针让 EVP 使用默认实现。
  return evp_transform(out, in, size, const_cast<unsigned char*>(&iv[0]),
                       const_cast<unsigned char*>(&key[0]),
                       nullptr, // Hardware acceleration engine can be used in the future
                       EVP_aes_256_cbc(), AES_ENCRYPT);
}
                             
// 用对应分段的初始向量恢复明文，成功只表示 CBC 变换完成。
bool OpenSSLCryptoAccel::cbc_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                             const unsigned char (&iv)[AES_256_IVSIZE],
                             const unsigned char (&key)[AES_256_KEYSIZE],
                             optional_yield y)
{
  // 不足 16 字节的末组无法独立解密，先拒绝以免写出部分明文。
  if (unlikely((size % AES_256_IVSIZE) != 0)) {
    return false;
  }

  // 沿用加密时的分组算法和密钥，切换到解密方向并直接返回等长检查结果。
  return evp_transform(out, in, size, const_cast<unsigned char*>(&iv[0]),
                       const_cast<unsigned char*>(&key[0]),
                       nullptr, // Hardware acceleration engine can be used in the future
                       EVP_aes_256_cbc(), AES_DECRYPT);
}

// 每次为一个数据块生成密文和独立的认证标签，尾块无需补齐到 AES 分组长度。
bool OpenSSLCryptoAccel::gcm_encrypt(unsigned char* out, const unsigned char* in, size_t size,
                                      const unsigned char (&iv)[AES_GCM_IV_SIZE],
                                      const unsigned char (&key)[AES_256_KEYSIZE],
                                      const unsigned char* aad, size_t aad_len,
                                      unsigned char* tag,
                                      optional_yield y)
{
  // 认证状态只属于当前块，取完标签或中途失败时都由局部指针释放。
  using pctx_t = std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)>;
  pctx_t pctx{ EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free };

  // 没有可用上下文时直接报错，调用方不能取得本块的认证标签。
  if (!pctx) {
    derr << "failed to create evp cipher context for GCM encrypt" << dendl;
    return false;
  }

  // 两次更新复用长度槽位，只有正文更新返回的字节数用于定位密文末尾。
  int outlen;

  // 先选定 GCM 算法，暂缓传入密钥和初始向量，以便先配置向量长度。
  if (EVP_EncryptInit_ex(pctx.get(), EVP_aes_256_gcm(), nullptr, nullptr, nullptr) != EVP_SUCCESS) {
    derr << "EVP_EncryptInit_ex failed for GCM" << dendl;
    return false;
  }

  // 按接口约定以字节设置 12 字节初始向量，设置失败便停止初始化。
  if (EVP_CIPHER_CTX_ctrl(pctx.get(), EVP_CTRL_GCM_SET_IVLEN, AES_GCM_IV_SIZE, nullptr) != EVP_SUCCESS) {
    derr << "failed to set GCM IV length" << dendl;
    return false;
  }

  // 保留已选算法并装入本块的密钥和初始向量，成功后才能提交认证数据。
  if (EVP_EncryptInit_ex(pctx.get(), nullptr, nullptr, &key[0], &iv[0]) != EVP_SUCCESS) {
    derr << "failed to set GCM key/IV" << dendl;
    return false;
  }

  // Add AAD (pass nullptr for out to process AAD only)
  // 长度为零时不访问 aad，RGW 在这里传入按大端序编码的 8 字节块序号。
  if (aad_len > 0) {
    // 在正文之前纳入附加数据，空输出指针使块序号参与认证而不占密文空间。
    if (EVP_EncryptUpdate(pctx.get(), nullptr, &outlen, aad,
                          static_cast<int>(aad_len)) != EVP_SUCCESS) {
      derr << "failed to set GCM AAD" << dendl;
      return false;
    }
  }

  // 只加密 size 字节正文，更新失败时不再尝试生成标签。
  if (EVP_EncryptUpdate(pctx.get(), out, &outlen, in,
                        static_cast<int>(size)) != EVP_SUCCESS) {
    derr << "EVP_EncryptUpdate failed for GCM" << dendl;
    return false;
  }

  // 在已写密文之后收尾，只有成功结束加密才能读取最终标签。
  int final_len;
  if (EVP_EncryptFinal_ex(pctx.get(), out + outlen, &final_len) != EVP_SUCCESS) {
    derr << "EVP_EncryptFinal_ex failed for GCM" << dendl;
    return false;
  }

  // 将 16 字节标签写到调用方指定的位置，提取失败时即使已有密文也要报错。
  if (EVP_CIPHER_CTX_ctrl(pctx.get(), EVP_CTRL_GCM_GET_TAG, AES_GCM_TAGSIZE, tag) != EVP_SUCCESS) {
    derr << "failed to get GCM tag" << dendl;
    return false;
  }

  // 至此 RGW 才能将密文和标签作为完整的一块使用。
  return true;
}

// 校验单个数据块及其附加数据，只有最终认证通过才允许调用方使用明文。
bool OpenSSLCryptoAccel::gcm_decrypt(unsigned char* out, const unsigned char* in, size_t size,
                                      const unsigned char (&iv)[AES_GCM_IV_SIZE],
                                      const unsigned char (&key)[AES_256_KEYSIZE],
                                      const unsigned char* aad, size_t aad_len,
                                      const unsigned char* tag,
                                      optional_yield y)
{
  // 每块独立保存预期标签和认证状态，无论校验结果如何都在返回时释放上下文。
  using pctx_t = std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)>;
  pctx_t pctx{ EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free };

  // 分配失败时无法开始校验，直接向上报告本块解密失败。
  if (!pctx) {
    derr << "failed to create evp cipher context for GCM decrypt" << dendl;
    return false;
  }

  // 正文更新会覆盖附加数据阶段的计数，收尾只使用实际写出的明文字节数。
  int outlen;

  // 先建立 AES-256-GCM 解密上下文，再配置读取初始向量所需的长度。
  if (EVP_DecryptInit_ex(pctx.get(), EVP_aes_256_gcm(), nullptr, nullptr, nullptr) != EVP_SUCCESS) {
    derr << "EVP_DecryptInit_ex failed for GCM" << dendl;
    return false;
  }

  // 解密沿用加密端的 12 字节约定，配置失败时不继续装入向量。
  if (EVP_CIPHER_CTX_ctrl(pctx.get(), EVP_CTRL_GCM_SET_IVLEN, AES_GCM_IV_SIZE, nullptr) != EVP_SUCCESS) {
    derr << "failed to set GCM IV length" << dendl;
    return false;
  }

  // 用本块对应的密钥和初始向量开始解密，此时还没有验证数据。
  if (EVP_DecryptInit_ex(pctx.get(), nullptr, nullptr, &key[0], &iv[0]) != EVP_SUCCESS) {
    derr << "failed to set GCM key/IV" << dendl;
    return false;
  }

  // 登记从密文尾部另行取出的 16 字节预期标签，设置成功仅表示 EVP 已接收它。
  if (EVP_CIPHER_CTX_ctrl(pctx.get(), EVP_CTRL_GCM_SET_TAG, AES_GCM_TAGSIZE,
                          const_cast<unsigned char*>(tag)) != EVP_SUCCESS) {
    derr << "failed to set GCM expected tag" << dendl;
    return false;
  }

  // Add AAD (must match encryption)
  // 无附加数据时跳过此步，否则必须按加密时的顺序先提交相同字节。
  if (aad_len > 0) {
    // RGW 用块序号参与校验，空输出指针使其不计入恢复的明文。
    if (EVP_DecryptUpdate(pctx.get(), nullptr, &outlen, aad,
                          static_cast<int>(aad_len)) != EVP_SUCCESS) {
      derr << "failed to set GCM AAD" << dendl;
      return false;
    }
  }

  // 更新阶段可能已经写出明文，成功也须等待最终校验，失败则直接返回且不在此处清零。
  if (EVP_DecryptUpdate(pctx.get(), out, &outlen, in,
                        static_cast<int>(size)) != EVP_SUCCESS) {
    derr << "EVP_DecryptUpdate failed for GCM" << dendl;
    return false;
  }

  // 收尾时 EVP 才核验标签，RGW 直接接收失败结果，不再换用其他实现重试。
  int final_len;
  if (EVP_DecryptFinal_ex(pctx.get(), out + outlen, &final_len) != EVP_SUCCESS) {
    // Authentication failure - tag mismatch
    derr << "GCM authentication failed - tag mismatch" << dendl;
    // 仅清零本次调用的 size 字节，先前各块由 RGW 留在尚未交付的缓冲区内。
    memset(out, 0, size);  // Clear output on auth failure
    return false;
  }

  // 本块认证通过，RGW 可继续解下一块，全部成功后才追加到输出。
  return true;
}
