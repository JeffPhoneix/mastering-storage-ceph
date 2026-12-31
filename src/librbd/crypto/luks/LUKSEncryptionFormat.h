// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_LUKS_ENCRYPTION_FORMAT_H
#define CEPH_LIBRBD_CRYPTO_LUKS_ENCRYPTION_FORMAT_H

#include <string_view>
#include "include/rbd/librbd.hpp"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/crypto/EncryptionFormat.h"

namespace librbd {

struct ImageCtx;

namespace crypto {
namespace luks {

// 各版本共用加密接口的所有权和扁平化时的头区恢复流程。
template <typename ImageCtxT>
class EncryptionFormat : public crypto::EncryptionFormat<ImageCtxT> {
public:
  // 在外层解除父子关系之前写回并刷新加密头。
  void flatten(ImageCtxT* ictx, Context* on_finish) override;

  // 返回借用指针，调用者必须先成功加载或构造加密接口。
  CryptoInterface* get_crypto() override {
    // 新克隆的格式对象尚无接口，不能直接用于数据读写。
    ceph_assert(m_crypto);
    return m_crypto.get();
  }

protected:
  // 独占本镜像的加密接口，供对象分发层借用。
  std::unique_ptr<CryptoInterface> m_crypto;
};

// 通用格式只提供口令，由已有头决定具体版本。
template <typename ImageCtxT>
class LUKSEncryptionFormat : public EncryptionFormat<ImageCtxT> {
public:
  // 保存非持有视图，调用者负责维持口令存储。
  LUKSEncryptionFormat(std::string_view passphrase)
      : m_passphrase(passphrase) {}

  // 为下一层镜像复用口令视图，独立解析其卷密钥。
  std::unique_ptr<crypto::EncryptionFormat<ImageCtxT>> clone() const override {
    return std::make_unique<LUKSEncryptionFormat>(m_passphrase);
  }

  // 创建新头必须明确版本，此入口直接报告参数错误。
  void format(ImageCtxT* ictx, Context* on_finish) override;
  // 探测已有版本，将识别结果和加载状态分别传回。
  void load(ImageCtxT* ictx, std::string* detected_format_name,
            Context* on_finish) override;

private:
  // 加载请求按字节长度使用这段口令。
  std::string_view m_passphrase;
};

// 固定第一版布局，创建时另需指定算法。
template <typename ImageCtxT>
class LUKS1EncryptionFormat : public EncryptionFormat<ImageCtxT> {
public:
  // 保存创建选项，读取已有头时由头中信息决定算法。
  LUKS1EncryptionFormat(encryption_algorithm_t alg, std::string_view passphrase)
      : m_alg(alg), m_passphrase(passphrase) {}

  // 复制选项供祖先镜像使用，新的格式对象单独持有加载结果。
  std::unique_ptr<crypto::EncryptionFormat<ImageCtxT>> clone() const override {
    return std::make_unique<LUKS1EncryptionFormat>(m_alg, m_passphrase);
  }

  // 使用第一版参数生成密钥槽并写入镜像。
  void format(ImageCtxT* ictx, Context* on_finish) override;
  // 限定库按第一版解析并返回探测名称。
  void load(ImageCtxT* ictx, std::string* detected_format_name,
            Context* on_finish) override;

private:
  // 创建第一版头时选取卷密钥长度。
  encryption_algorithm_t m_alg;
  // 创建和解锁密钥槽共用调用方提供的口令视图。
  std::string_view m_passphrase;
};

// 固定第二版布局，扁平化时沿用公共的主副头转换逻辑。
template <typename ImageCtxT>
class LUKS2EncryptionFormat : public EncryptionFormat<ImageCtxT> {
public:
  // 记录第二版创建所需算法以及加载时也要用到的口令。
  LUKS2EncryptionFormat(encryption_algorithm_t alg, std::string_view passphrase)
      : m_alg(alg), m_passphrase(passphrase) {}

  // 为下一镜像新建独立格式对象，只沿用算法和口令视图。
  std::unique_ptr<crypto::EncryptionFormat<ImageCtxT>> clone() const override {
    return std::make_unique<LUKS2EncryptionFormat>(m_alg, m_passphrase);
  }

  // 以第二版布局和指定算法创建新头。
  void format(ImageCtxT* ictx, Context* on_finish) override;
  // 只接受第二版解析结果，并把接口保留在本对象中。
  void load(ImageCtxT* ictx, std::string* detected_format_name,
            Context* on_finish) override;

private:
  // 用于新建第二版头，加载时不覆盖已有头中的参数。
  encryption_algorithm_t m_alg;
  // 借用口令字节，复制格式对象不会复制底层字符。
  std::string_view m_passphrase;
};

} // namespace luks
} // namespace crypto
} // namespace librbd

extern template class librbd::crypto::luks::LUKSEncryptionFormat<
        librbd::ImageCtx>;
extern template class librbd::crypto::luks::LUKS1EncryptionFormat<
        librbd::ImageCtx>;
extern template class librbd::crypto::luks::LUKS2EncryptionFormat<
        librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CRYPTO_LUKS_ENCRYPTION_FORMAT_H
