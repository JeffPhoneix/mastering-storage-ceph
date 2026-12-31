// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Utils.h"

#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/crypto/BlockCrypto.h"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/crypto/CryptoObjectDispatch.h"
#include "librbd/crypto/EncryptionFormat.h"
#include "librbd/crypto/openssl/DataCryptor.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ObjectDispatcherInterface.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::util: " << __func__ << ": "

namespace librbd {
namespace crypto {
namespace util {

// 为单个镜像安装对象加密层，并让镜像持有其依赖的格式。
template <typename I>
void set_crypto(I *image_ctx,
                decltype(I::encryption_format) encryption_format) {
  // 独占镜像锁，将空值检查、注册和格式赋值与卸载时的清空操作互斥。
  std::unique_lock image_locker{image_ctx->image_lock};
  // 调用方必须先卸载旧格式，不能覆盖仍被分派层借用的实现。
  ceph_assert(!image_ctx->encryption_format);

  // 从待移交的格式借出接口，创建分派层时即需读取数据区起点。
  auto crypto = encryption_format->get_crypto();

  // 按当前布局计算头部占用的对象范围。
  auto object_dispatch = CryptoObjectDispatch<I>::create(image_ctx, crypto);
  // 交由对象分派器管理，后续经过该层的数据请求才执行变换。
  image_ctx->io_object_dispatcher->register_dispatch(object_dispatch);

  // 移交所有权，使本函数返回后借出的接口仍有效。
  image_ctx->encryption_format = std::move(encryption_format);
}

// 用格式提供的密钥、加密块大小和头部占用字节数构造块加密实现。
int build_crypto(
        CephContext* cct, const unsigned char* key, uint32_t key_length,
        uint64_t block_size, uint64_t data_offset,
        std::unique_ptr<CryptoInterface>* result_crypto) {
  const char* cipher_suite;
  // 按完整密钥的字节数选择套件，XTS 的两个子密钥各占一半。
  switch (key_length) {
    // 两个各占十六字节的子密钥对应 AES-128。
    case 32:
      cipher_suite = "aes-128-xts";
      break;
    // 两个各占三十二字节的子密钥对应 AES-256。
    case 64:
      cipher_suite = "aes-256-xts";
      break;
    // 其他长度在分配后端前直接拒绝。
    default:
      lderr(cct) << "unsupported key length: " << key_length << dendl;
      return -ENOTSUP;
  }

  // 此处直接构造 OpenSSL 后端，未套用上下文池。
  auto data_cryptor = new openssl::DataCryptor(cct);
  // 先验证套件并初始化密钥，成功后才能查询算法参数。
  int r = data_cryptor->init(cipher_suite, key, key_length);
  // 初始化失败时输出指针仍保留原值。
  if (r != 0) {
    lderr(cct) << "error initializing data cryptor: " << cpp_strerror(r)
               << dendl;
    // 所有权尚未交给块加密对象，此处释放并返回原错误。
    delete data_cryptor;
    return r;
  }

  // 由块加密对象接管后端，再将新接口交给格式持有。
  result_crypto->reset(BlockCrypto<EVP_CIPHER_CTX>::create(
          cct, data_cryptor, block_size, data_offset));
  return 0;
}

} // namespace util
} // namespace crypto
} // namespace librbd

template void librbd::crypto::util::set_crypto(
    librbd::ImageCtx *image_ctx,
    std::unique_ptr<EncryptionFormat<librbd::ImageCtx>> encryption_format);
