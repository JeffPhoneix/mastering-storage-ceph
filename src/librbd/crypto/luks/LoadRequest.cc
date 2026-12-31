// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "LoadRequest.h"

#include "common/dout.h"
#include "common/errno.h"
#include "librbd/Utils.h"
#include "librbd/crypto/Utils.h"
#include "librbd/crypto/LoadRequest.h"
#include "librbd/crypto/luks/Magic.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ReadResult.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::luks::LoadRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace crypto {
namespace luks {

using librbd::util::create_context_callback;

// 为单镜像加载保存外层输出位置，首轮从零偏移按默认大小读取。
template <typename I>
LoadRequest<I>::LoadRequest(
        I* image_ctx, encryption_format_t format, std::string_view passphrase,
        std::unique_ptr<CryptoInterface>* result_crypto,
        std::string* detected_format_name,
        Context* on_finish) : m_image_ctx(image_ctx),
                              m_format(format),
                              m_passphrase(passphrase),
                              m_on_finish(on_finish),
                              m_result_crypto(result_crypto),
                              m_detected_format_name(detected_format_name),
                              m_initial_read_size(DEFAULT_INITIAL_READ_SIZE),
                              m_header(image_ctx->cct), m_offset(0) {
}

// 只调整首轮目标字节数，后续补读仍由解析结果决定。
template <typename I>
void LoadRequest<I>::set_initial_read_size(uint64_t read_size) {
  m_initial_read_size = read_size;
}

// 把首轮读取交给头解析回调，尚不假定密钥槽已经完整。
template <typename I>
void LoadRequest<I>::send() {
  // 绑定本请求以便在整段读完成后继续解析。
  auto ctx = create_context_callback<
          LoadRequest<I>, &LoadRequest<I>::handle_read_header>(this);
  // 默认先取常见第二版头和一个密钥槽所需的前缀。
  read(m_initial_read_size, ctx);
}

// 将排他末端转换为本轮镜像读范围，回调由当前解析阶段指定。
template <typename I>
void LoadRequest<I>::read(uint64_t end_offset, Context* on_finish) {
  // 调用方给出目标末端，扣除前面各轮已经取得的字节。
  auto length = end_offset - m_offset;
  // 每轮使用独立的读完成对象汇总本轮对象片段。
  auto aio_comp = io::AioCompletion::create_and_start(
          on_finish, librbd::util::get_image_ctx(m_image_ctx),
          io::AIO_TYPE_READ);
  ZTracer::Trace trace;
  // 加密格式尚未安装，数据区偏移直接定位原始镜像，结果写入本轮缓冲区。
  auto req = io::ImageDispatchSpec::create_read(
          *m_image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
          {{m_offset, length}}, io::ImageArea::DATA, io::ReadResult{&m_bl},
          m_image_ctx->get_data_io_context(), 0, 0, trace);
  // 提交后由指定回调继续，实际返回长度可能已按镜像边界裁剪。
  req->send();
}

// 将本轮数据交给临时设备，返回值指示当前回调能否继续访问请求。
template <typename I>
bool LoadRequest<I>::handle_read(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 镜像读错误直接结束，不把读失败当成未识别的明文镜像。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "error reading from image: " << cpp_strerror(r)
                            << dendl;
    finish(r);
    return false;
  }

  // first, check LUKS magic at the beginning of the image
  // If no magic is detected, caller may assume image is actually plaintext
  // 只有从零开始的读才含主头标记，后续片段不能重复探测。
  if (m_offset == 0) {
    // 两种标记只要有一种明确命中，就先记录通用格式名。
    if (Magic::is_luks(m_bl) > 0 || Magic::is_rbd_clone(m_bl) > 0) {
      *m_detected_format_name = "LUKS";
    } else {
      // 标记不符或不足六字节都记为未知，只有外层推定的格式才允许明文回退。
      *m_detected_format_name = crypto::LoadRequest<I>::UNKNOWN_FORMAT;
      // 通过错误回调让外层结合探测名称决定是否继续遍历。
      finish(-EINVAL);
      return false;
    }

    // 仅在仍有父镜像且识别为克隆头时，为库恢复标准标记。
    if (m_image_ctx->parent != nullptr && Magic::is_rbd_clone(m_bl) > 0) {
      // 只改本轮缓冲区，加载流程不向原镜像写回魔数。
      r = Magic::replace_magic(m_image_ctx->cct, m_bl);
      // 转换失败可能是首轮未覆盖第二版副头，先求可重读的上限。
      if (r < 0) {
        // 用共享锁同时读取当前快照编号和对应容量，避免与快照切换或容量更新交错。
        m_image_ctx->image_lock.lock_shared();
        auto image_size = m_image_ctx->get_image_size(m_image_ctx->snap_id);
        // 取完容量即释放锁，后续重读不跨异步边界持锁。
        m_image_ctx->image_lock.unlock_shared();

        // 从头重读不能越过当前镜像视图末端，也不超过头解析上限。
        auto max_header_size = std::min(MAXIMUM_HEADER_SIZE, image_size);

        // 只有参数错误且还有更多字节可取时才扩大范围，序列错误直接失败。
        if (r == -EINVAL && m_bl.length() < max_header_size) {
          // 此时偏移仍为零，丢弃旧前缀以重新检查整段主副头。
          m_bl.clear();
          // 新读仍回到头解析阶段，不能直接跳到解锁。
          auto ctx = create_context_callback<
                LoadRequest<I>, &LoadRequest<I>::handle_read_header>(this);
          // 从零重读至上限，当前回调返回假以免同时使用旧数据。
          read(max_header_size, ctx);
          return false;
        }

        lderr(m_image_ctx->cct) << "error replacing rbd clone magic: "
                                << cpp_strerror(r) << dendl;
        // 无法扩大范围或错误不满足重读条件时保留转换错误。
        finish(r);
        return false;
      }
    }
  }
  
  // setup interface with libcryptsetup
  // 首轮创建临时设备，后续各轮复用同一描述符及文件位置。
  r = m_header.init();
  // 初始化失败时结束请求，已取得的资源由析构路径清理。
  if (r < 0) {
    finish(r);
    return false;
  }

  // 按实际组装的字节数推进，不能按原先请求的长度跳过数据。
  m_offset += m_bl.length();

  // write header to libcryptsetup interface
  // 顺序写入本轮字节，让库通过同一设备看到累积前缀。
  r = m_header.write(m_bl);
  // 写失败即终止，已推进的偏移不会再用于补读。
  if (r < 0) {
    finish(r);
    return false;
  }

  // 临时文件已保留内容，释放本轮缓冲区供下次读取使用。
  m_bl.clear();

  // 只有写入成功才允许当前回调继续调用库。
  return true;
}

// 从已收集的前缀解析布局，确认数据区可用后才尝试解锁。
template <typename I>
void LoadRequest<I>::handle_read_header(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 返回假时请求可能已销毁，或新回调已接手从零重读。
  if (!handle_read(r)) {
    return;
  }

  const char* type;
  // 将外层要求转换为库接受的类型，限制允许解析的版本。
  switch (m_format) {
  // 通用格式由库识别具体版本。
  case RBD_ENCRYPTION_FORMAT_LUKS:
    type = CRYPT_LUKS;
    break;
  // 指定第一版时不自动切换到第二版。
  case RBD_ENCRYPTION_FORMAT_LUKS1:
    type = CRYPT_LUKS1;
    break;
  // 指定第二版时只按第二版布局解析。
  case RBD_ENCRYPTION_FORMAT_LUKS2:
    type = CRYPT_LUKS2;
    break;
  // 其他格式在调用库之前以参数错误退出。
  default:
    lderr(m_image_ctx->cct) << "unsupported format type: " << m_format
                            << dendl;
    finish(-EINVAL);
    return;
  }

  // parse header via libcryptsetup
  // 在累积前缀上尝试解析，成功后才可查询数据起点。
  r = m_header.load(type);
  // 解析失败时先检查是否还有未提供给库的头部字节。
  if (r != 0) {
    // 此处按已读偏移与固定上限比较，不像魔数重读那样先取快照容量。
    if (m_offset < MAXIMUM_HEADER_SIZE) {
      // perhaps we did not feed the entire header to libcryptsetup, retry
      // 补读完成后重新解析完整前缀，已写入的部分无需再读。
      auto ctx = create_context_callback<
              LoadRequest<I>, &LoadRequest<I>::handle_read_header>(this);
      // 只请求当前位置到 4 MiB 之间的差额，实际范围由镜像分发层裁剪。
      read(MAXIMUM_HEADER_SIZE, ctx);
      return;
    }

    // 已达到上限仍不能解析时返回库错误。
    finish(r);
    return;
  }

  // gets actual LUKS version (only used for logging)
  // 具体版本应建立在首轮已经命中标记的前提上。
  ceph_assert(*m_detected_format_name == "LUKS");
  // 将通用名称细化为实际版本，即使后续解锁失败也保留识别结果。
  *m_detected_format_name = m_header.get_format_name();

  // 算法取自头部，不能依赖格式对象创建时的选项。
  auto cipher = m_header.get_cipher();
  // 可识别的头也可能使用未支持的算法，此时返回不支持错误。
  if (strcmp(cipher, "aes") != 0) {
    lderr(m_image_ctx->cct) << "unsupported cipher: " << cipher << dendl;
    finish(-ENOTSUP);
    return;
  }

  // 单独核对工作模式和初始化向量方案。
  auto cipher_mode = m_header.get_cipher_mode();
  // 即使算法为 AES，也只接受当前数据加密实现支持的模式。
  if (strcmp(cipher_mode, "xts-plain64") != 0) {
    lderr(m_image_ctx->cct) << "unsupported cipher mode: " << cipher_mode
                            << dendl;
    finish(-ENOTSUP);
    return;
  }

  // 在共享锁内读取镜像当前版本的容量，包括调整大小队列中生效的缩小限制。
  m_image_ctx->image_lock.lock_shared();
  uint64_t image_size = m_image_ctx->get_image_size(CEPH_NOSNAP);
  // 校验使用本次读取的容量值，解锁密钥槽时不再持有镜像锁。
  m_image_ctx->image_lock.unlock_shared();

  // 此处按 CEPH_NOSNAP 对应的容量校验数据起点，超出时判为无效布局。
  if (m_header.get_data_offset() > image_size) {
    lderr(m_image_ctx->cct) << "image is too small, data offset "
                            << m_header.get_data_offset() << dendl;
    finish(-EINVAL);
    return;
  }

  // 按镜像对象大小和条带数求出完整条带周期的字节数。
  uint64_t stripe_period = m_image_ctx->get_stripe_period();
  // 数据起点必须落在完整对象组边界，才能按对象号区分头区和数据区。
  if (m_header.get_data_offset() % stripe_period != 0) {
    lderr(m_image_ctx->cct) << "incompatible stripe pattern, data offset "
                            << m_header.get_data_offset() << dendl;
    finish(-EINVAL);
    return;
  }

  // 布局通过后先尝试现有槽位，避免无条件读取整个保留区。
  read_volume_key();
  return;
}

// 补读密钥槽后复用已解析的头，不再重复版本与布局校验。
template <typename I>
void LoadRequest<I>::handle_read_keyslots(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 追加失败时公共路径已结束请求，不能再次通知完成。
  if (!handle_read(r)) {
    return;
  }

  // 用更新后的临时文件再次尝试同一口令。
  read_volume_key();
}

// 从任一槽位取得卷密钥，并据实际密钥长度构造数据加密接口。
template <typename I>
void LoadRequest<I>::read_volume_key() {
  // 栈上最多容纳 64 字节，足以保存两部分各 256 位的 XTS 密钥。
  char volume_key[64];
  // 初值表示容量，成功后由库改为实际密钥字节数。
  size_t volume_key_size = sizeof(volume_key);

  // 口令按视图长度传入，临时密钥只在本次同步调用链中使用。
  auto r = m_header.read_volume_key(
          m_passphrase.data(), m_passphrase.size(),
          reinterpret_cast<char*>(volume_key), &volume_key_size);
  // 取密钥失败也可能是槽位尚未读全，不能直接归因于口令。
  if (r != 0) {
    // 数据起点是密钥槽补读的排他上界，可超过头解析的 4 MiB 目标。
    auto keyslots_end_offset = m_header.get_data_offset();
    // 仅在此前读取尚未覆盖全部保留区时继续取数据。
    if (m_offset < keyslots_end_offset) {
      // perhaps we did not feed the necessary keyslot, retry
      // 回调只需追加槽位并重试取密钥，保留已有解析结果。
      auto ctx = create_context_callback<
              LoadRequest<I>, &LoadRequest<I>::handle_read_keyslots>(this);
      // 从当前偏移补到数据起点，交给新回调继续本次请求。
      read(keyslots_end_offset, ctx);
      return;
    }

    // 已覆盖槽位范围仍失败时将库错误传给外层。
    finish(r);
    return;
  }

  // 由实际密钥长度选择 XTS 算法，用头中扇区大小和偏移构造接口。
  r = util::build_crypto(
          m_image_ctx->cct, reinterpret_cast<unsigned char*>(volume_key),
          volume_key_size, m_header.get_sector_size(),
          m_header.get_data_offset(), m_result_crypto);
  // 无论接口构造是否成功，都擦除整个临时密钥缓冲区。
  ceph_memzero_s(volume_key, 64, 64);
  // 回传构造结果，外层还需完成祖先加载和缓存失效才能安装接口。
  finish(r);
}

// 将单镜像结果交回负责遍历父链的通用加载请求。
template <typename I>
void LoadRequest<I>::finish(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;
  
  // 外层在回调中同时查看状态码和已写出的格式名称。
  m_on_finish->complete(r);
  // 通知之后释放临时文件与设备句柄，输出接口仍归格式对象。
  delete this;
}

} // namespace luks
} // namespace crypto
} // namespace librbd

template class librbd::crypto::luks::LoadRequest<librbd::ImageCtx>;
