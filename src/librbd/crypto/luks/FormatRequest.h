// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_LUKS_FORMAT_REQUEST_H
#define CEPH_LIBRBD_CRYPTO_LUKS_FORMAT_REQUEST_H

#include <string_view>
#include "include/rbd/librbd.hpp"
#include "librbd/ImageCtx.h"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/crypto/luks/Header.h"

namespace librbd {

class ImageCtx;

namespace crypto {
namespace luks {

// 为单个镜像生成带密钥槽的头并异步写入，刷新由外层负责。
template <typename I>
class FormatRequest {
public:
    // 分配一次性请求，调用者需保持口令和输出位置有效。
    static FormatRequest* create(
            I* image_ctx, encryption_format_t format,
            encryption_algorithm_t alg, std::string_view passphrase,
            std::unique_ptr<CryptoInterface>* result_crypto, Context* on_finish,
            bool insecure_fast_mode) {
      return new FormatRequest(image_ctx, format, alg, passphrase,
                               result_crypto, on_finish, insecure_fast_mode);
    }

    // 保存格式化选项并为本次操作独立管理临时头。
    FormatRequest(I* image_ctx, encryption_format_t format,
                  encryption_algorithm_t alg, std::string_view passphrase,
                  std::unique_ptr<CryptoInterface>* result_crypto,
                  Context* on_finish, bool insecure_fast_mode);
    // 在内存中准备头，前置检查失败可直接完成回调。
    void send();
    // 交还结果并释放请求，之后不得再访问请求成员。
    void finish(int r);

private:
    // 借用目标镜像以查询条带布局、容量和父镜像关系。
    I* m_image_ctx;

    // 指定要创建的版本，不能使用自动探测值。
    encryption_format_t m_format;
    // 决定 AES XTS 两部分密钥的总长度。
    encryption_algorithm_t m_alg;
    // 只引用口令字节，添加密钥槽时按显式长度传入。
    std::string_view m_passphrase;
    // 指向格式对象持有的加密接口，写头前即可填入。
    std::unique_ptr<CryptoInterface>* m_result_crypto;
    // 向外层格式化流程报告准备或写入结果。
    Context* m_on_finish;
    // 为真时选择非生产用快速模式，两个版本的正式入口均传假。
    bool m_insecure_fast_mode;
    // 持有本次生成头所用的匿名文件和库句柄。
    Header m_header;

    // 将镜像写完成状态转换成外层可用的格式化结果。
    void handle_write_header(int r);
};

} // namespace luks
} // namespace crypto
} // namespace librbd

extern template class librbd::crypto::luks::FormatRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CRYPTO_LUKS_FORMAT_REQUEST_H
