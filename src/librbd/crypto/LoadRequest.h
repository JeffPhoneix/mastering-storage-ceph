// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_LOAD_REQUEST_H
#define CEPH_LIBRBD_CRYPTO_LOAD_REQUEST_H

#include "include/rbd/librbd.hpp"
#include "librbd/ImageCtx.h"

struct Context;

namespace librbd {

class ImageCtx;

namespace crypto {

// 从目标镜像沿父链探测格式，缓存失效成功后逐层启用。
template <typename I>
class LoadRequest {
public:
    // 每层独占自己的格式实例及其加载出的加密接口。
    using EncryptionFormat = decltype(I::encryption_format);

    // 探测方明确标记未识别时，才可能将推测的祖先视为明文。
    static constexpr char UNKNOWN_FORMAT[] = "<unknown>";

    // 接管按目标镜像到祖先顺序排列的格式列表。
    static LoadRequest* create(
            I* image_ctx, std::vector<EncryptionFormat>&& formats,
            Context* on_finish) {
      return new LoadRequest(image_ctx, std::move(formats), on_finish);
    }

    // 初始化首个显式格式的位置及最终回调。
    LoadRequest(I* image_ctx, std::vector<EncryptionFormat>&& formats,
                Context* on_finish);
    // 在提交刷新前检查参数、当前加载状态和全链日志特性。
    void send();
    // 刷新目标镜像已有写入。
    void flush();
    // 刷新成功才开始读取格式头。
    void handle_flush(int r);
    // 探测当前镜像并回填本轮识别的名称。
    void load();
    // 判断是否继续父链、补充格式或终止加载。
    void handle_load(int r);
    // 清除切换加密视图前留下的缓存。
    void invalidate_cache();
    // 将失效操作的结果交给最终安装步骤。
    void handle_invalidate_cache(int r);
    // 成功时逐层移交格式，失败时释放暂存结果。
    void finish(int r);

private:
    // 保留原始目标，供刷新、失效和安装时重新定位。
    I* m_image_ctx;
    // 向发起加载的接口交付最终状态。
    Context* m_on_finish;

    // 当前格式的零基下标，成功后也表示已加载层数。
    size_t m_format_idx;
    // 格式列表耗尽后置真，控制未知格式是否允许按明文结束。
    bool m_is_current_format_assumed;
    // 暂存显式配置和遍历途中克隆的实例，成功前不交给镜像。
    std::vector<EncryptionFormat> m_formats;
    // 当前正在探测的镜像，每轮成功后指向父镜像。
    I* m_current_image_ctx;
    // 由具体格式回填，区别未识别的头部和已识别格式的加载错误。
    std::string m_detected_format_name;
};

} // namespace crypto
} // namespace librbd

extern template class librbd::crypto::LoadRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CRYPTO_LOAD_REQUEST_H
