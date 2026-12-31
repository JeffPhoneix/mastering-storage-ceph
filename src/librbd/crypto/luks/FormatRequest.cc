// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "FormatRequest.h"

#include <stdlib.h>
#include <openssl/rand.h>
#include "common/dout.h"
#include "common/errno.h"
#include "include/compat.h"
#include "librbd/Utils.h"
#include "librbd/crypto/Utils.h"
#include "librbd/crypto/luks/Header.h"
#include "librbd/crypto/luks/Magic.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::luks::FormatRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace crypto {
namespace luks {

using librbd::util::create_context_callback;

// 将调用方提供的口令视图和加密接口输出位置保留到头部准备阶段。
template <typename I>
FormatRequest<I>::FormatRequest(
        I* image_ctx, encryption_format_t format, encryption_algorithm_t alg,
        std::string_view passphrase,
        std::unique_ptr<CryptoInterface>* result_crypto, Context* on_finish,
        bool insecure_fast_mode) : m_image_ctx(image_ctx), m_format(format),
                                   m_alg(alg),
                                   m_passphrase(passphrase),
                                   m_result_crypto(result_crypto),
                                   m_on_finish(on_finish),
                                   m_insecure_fast_mode(insecure_fast_mode),
                                   m_header(image_ctx->cct) {
}

// 先在匿名文件生成头并检查镜像布局，再发起唯一一次镜像写。
template <typename I>
void FormatRequest<I>::send() {
  const char* type;
  size_t sector_size;
  // 版本同时决定库的格式参数和加密扇区的字节数。
  switch (m_format) {
    // 第一版使用固定的 512 字节扇区。
    case RBD_ENCRYPTION_FORMAT_LUKS1:
      type = CRYPT_LUKS1;
      sector_size = 512;
      break;
    // 第二版创建时显式选择 4096 字节扇区。
    case RBD_ENCRYPTION_FORMAT_LUKS2:
      type = CRYPT_LUKS2;
      sector_size = 4096;
      break;
    // 自动探测值和未知版本都无法指定新头布局。
    default:
      lderr(m_image_ctx->cct) << "unsupported format type: " << m_format
                              << dendl;
      finish(-EINVAL);
      return;
  }

  const char* cipher;
  size_t key_size;
  // XTS 使用两部分等长密钥，以下长度是两部分合计的字节数。
  switch (m_alg) {
    // 两个 128 位密钥共占 32 字节。
    case RBD_ENCRYPTION_ALGORITHM_AES128:
      cipher = "aes";
      key_size = 32;
      break;
    // 两个 256 位密钥共占 64 字节。
    case RBD_ENCRYPTION_ALGORITHM_AES256:
      cipher = "aes";
      key_size = 64;
      break;
    // 不支持的算法在生成卷密钥前以参数错误结束。
    default:
      lderr(m_image_ctx->cct) << "unsupported cipher algorithm: " << m_alg
                              << dendl;
      finish(-EINVAL);
      return;
  }

  // generate encryption key
  // 临时卷密钥只供本次同步准备阶段使用，异步写不引用这块栈空间。
  unsigned char* key = (unsigned char*)alloca(key_size);
  // 随机源只有返回一才算成功，否则以可重试错误结束本次请求。
  if (RAND_bytes((unsigned char *)key, key_size) != 1) {
    lderr(m_image_ctx->cct) << "cannot generate random encryption key"
                            << dendl;
    finish(-EAGAIN);
    return;
  }

  // setup interface with libcryptsetup
  // 初始化本次请求专用的内存文件和库句柄，尚未触及目标镜像。
  auto r = m_header.init();
  // 无法建立临时设备时原样返回初始化错误。
  if (r < 0) {
    finish(r);
    return;
  }

  // format (create LUKS header)
  // 一个条带周期等于对象大小乘条带数，以字节作为数据区对齐要求。
  auto stripe_period = m_image_ctx->get_stripe_period();
  // 让库按所选版本和卷密钥生成头，实际数据起点由生成结果决定。
  r = m_header.format(type, cipher, reinterpret_cast<char*>(key), key_size,
                      "xts-plain64", sector_size, stripe_period,
                      m_insecure_fast_mode);
  // 生成失败时没有可用于容量校验的头布局。
  if (r != 0) {
    finish(r);
    return;
  }

  // 与调整大小请求的独占更新互斥，读取镜像当前版本的容量及在途缩小限制。
  m_image_ctx->image_lock.lock_shared();
  uint64_t image_size = m_image_ctx->get_image_size(CEPH_NOSNAP);
  // 只在取容量时持共享锁，不跨密钥槽计算或异步写持锁。
  m_image_ctx->image_lock.unlock_shared();

  // 数据起点恰好等于容量仍可通过，只有头区放不下才报空间不足。
  if (m_header.get_data_offset() > image_size) {
    lderr(m_image_ctx->cct) << "image is too small, format requires "
                            << m_header.get_data_offset() << " bytes" << dendl;
    finish(-ENOSPC);
    return;
  }

  // add keyslot (volume key encrypted with passphrase)
  // 按视图长度传入口令，可保留其中的零字节。
  r = m_header.add_keyslot(m_passphrase.data(), m_passphrase.size());
  // 添加失败则不发布缺少可用密钥槽的头。
  if (r != 0) {
    finish(r);
    return;
  }

  // 用库返回的实际扇区大小和字节偏移构造接口，此时尚未注册到镜像。
  r = util::build_crypto(m_image_ctx->cct, key, key_size,
                         m_header.get_sector_size(),
                         m_header.get_data_offset(), m_result_crypto);
  // 构造调用返回后无论成功与否都擦除这份栈上卷密钥。
  ceph_memzero_s(key, key_size, key_size);
  // 接口构造失败时阻止头写入镜像。
  if (r != 0) {
    finish(r);
    return;
  }

  // read header from libcryptsetup interface
  ceph::bufferlist bl;
  // 导出含密钥槽的文件内容，后续只编辑这份待写缓冲区。
  r = m_header.read(&bl);
  // 读取错误直接回传，即使输出位置已有加密接口也不能据此判成功。
  if (r < 0) {
    finish(r);
    return;
  }

  // 有父镜像时需要标明数据可能依赖另一套加密参数。
  if (m_image_ctx->parent != nullptr) {
    // parent is not encrypted with same key
    // change LUKS magic to prevent decryption by other LUKS implementations
    // 将标准魔数换成克隆标记，第二版的主副头需一起转换。
    r = Magic::replace_magic(m_image_ctx->cct, bl);
    // 转换失败则放弃整次镜像写，避免留下误导性的标准头。
    if (r < 0) {
      lderr(m_image_ctx->cct) << "error replacing LUKS magic: "
                              << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }
  }

  // pad header to stripe period alignment to prevent copyup of parent data
  // when writing encryption header to the child image
  // 按导出长度计算末尾不足一个完整条带周期的字节数。
  auto alignment = bl.length() % stripe_period;
  // 已对齐时不额外填充一个周期。
  if (alignment > 0) {
    // 补齐最后一组对象，避免部分覆盖引发父数据复制。
    bl.append_zero(stripe_period - alignment);
  }

  // write header to offset 0 of the image
  // 由写完成回调向外层报告结果，刷新仍由外层发起。
  auto ctx = create_context_callback<
          FormatRequest<I>, &FormatRequest<I>::handle_write_header>(this);
  // 使用一个镜像完成对象汇总条带拆分后的各个对象写。
  auto aio_comp = io::AioCompletion::create_and_start(
          ctx, librbd::util::get_image_ctx(m_image_ctx), io::AIO_TYPE_WRITE);

  ZTracer::Trace trace;
  // 此时镜像未安装加密格式，数据区零偏移直接对应原始镜像开头。
  auto req = io::ImageDispatchSpec::create_write(
          *m_image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
          {{0, bl.length()}}, io::ImageArea::DATA, std::move(bl), 0, trace);
  // 移交缓冲区后等待异步结果，发送返回不能证明写入成功。
  req->send();
}

// 将整个头的写入结果传回通用格式化流程。
template <typename I>
void FormatRequest<I>::handle_write_header(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 写失败时不走外层的成功刷新路径，也不回滚已写对象。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "error writing header to image: "
                            << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 非负写结果统一为成功，外层刷新成功后仅为无父镜像安装格式。
  finish(0);
}

// 同步准备失败与异步写完成在此汇合。
template <typename I>
void FormatRequest<I>::finish(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 先通知外层使用结果，接口所有权留在格式对象中。
  m_on_finish->complete(r);
  // 请求销毁时一并释放匿名文件和库句柄。
  delete this;
}

} // namespace luks
} // namespace crypto
} // namespace librbd

template class librbd::crypto::luks::FormatRequest<librbd::ImageCtx>;
