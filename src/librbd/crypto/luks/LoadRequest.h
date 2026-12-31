// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_LUKS_LOAD_REQUEST_H
#define CEPH_LIBRBD_CRYPTO_LUKS_LOAD_REQUEST_H

#include <string_view>
#include "include/rbd/librbd.hpp"
#include "librbd/ImageCtx.h"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/crypto/luks/Header.h"

namespace librbd {

class ImageCtx;

namespace crypto {
namespace luks {

// max header size in LUKS1/2 (excl. keyslots) is 4MB
// 解析头失败时以 4 MiB 为补读目标，密钥槽另按数据起点确定范围。
const uint64_t MAXIMUM_HEADER_SIZE = 4 * 1024 * 1024;
// default header size in LUKS2 2 X 16KB + 1 X 256KB keyslot
// 首轮尝试用 288 KiB 同时覆盖常见的双头和首个密钥槽。
const uint64_t DEFAULT_INITIAL_READ_SIZE = 288 * 1024;

// 分段读取单个镜像的头与密钥槽，解锁成功后交出独立的加密接口。
template <typename I>
class LoadRequest {
public:
    // 为当前镜像分配请求，探测名称和接口由外层提供存储位置。
    static LoadRequest* create(
            I* image_ctx, encryption_format_t format,
            std::string_view passphrase,
            std::unique_ptr<CryptoInterface>* result_crypto,
            std::string* detected_format_name,
            Context* on_finish) {
      return new LoadRequest(image_ctx, format, passphrase, result_crypto,
                             detected_format_name, on_finish);
    }

    // 借用口令及输出位置，读取进度从镜像开头算起。
    LoadRequest(I* image_ctx, encryption_format_t format,
                std::string_view passphrase,
                std::unique_ptr<CryptoInterface>* result_crypto,
                std::string* detected_format_name, Context* on_finish);
    // 先读前缀，后续由解析和解锁结果决定是否继续。
    void send();
    // 交还最终状态并释放请求持有的临时设备。
    void finish(int r);
    // 在发送前指定首轮读取的目标字节数。
    void set_initial_read_size(uint64_t read_size);

private:
    // 当前待识别的镜像，随外层遍历可能是祖先镜像。
    I* m_image_ctx;
    // 指定可接受的头版本，通用值允许自动识别。
    encryption_format_t m_format;
    // 解锁时按长度使用的外部口令视图。
    std::string_view m_passphrase;
    // 只在本镜像最终成功或失败时通知外层。
    Context* m_on_finish;
    // 暂存本轮返回的字节，写入匿名文件后清空。
    ceph::bufferlist m_bl;
    // 调用方格式对象中接收加密接口的独占指针。
    std::unique_ptr<CryptoInterface>* m_result_crypto;
    // 依次报告初步标记和具体版本，未知值供外层判断明文回退。
    std::string* m_detected_format_name;
    // 首轮读取的排他末端，默认等于常见头和首槽的总字节数。
    uint64_t m_initial_read_size;
    // 各轮共用的临时设备，保留已写入的前缀和解析状态。
    Header m_header;
    // 下一段的起始字节偏移，零表示仍需识别主头标记。
    uint64_t m_offset;

    // 读取当前偏移至指定末端之前的字节，完成后进入指定阶段。
    void read(uint64_t end_offset, Context* on_finish);
    // 仅返回真时可继续，假表示已结束请求或另行发起读取。
    bool handle_read(int r);
    // 解析头并校验算法、容量和条带边界。
    void handle_read_header(int r);
    // 追加缺失的槽位内容后直接重试解锁。
    void handle_read_keyslots(int r);
    // 尝试提取卷密钥，仍有未读槽位时可延后最终判定。
    void read_volume_key();
};

} // namespace luks
} // namespace crypto
} // namespace librbd

extern template class librbd::crypto::luks::LoadRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CRYPTO_LUKS_LOAD_REQUEST_H
