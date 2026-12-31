// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "compression_onwire.h"
#include "compression_meta.h"
#include "common/dout.h"

#define dout_subsys ceph_subsys_ms

namespace ceph::compression::onwire {

// 根据连接协商结果一次性创建双向处理器。
rxtx_t rxtx_t::create_handler_pair(
    CephContext* ctx,
    const CompConnectionMeta& comp_meta,
    std::uint64_t compress_min_size)
{
  // 模式未启用时跳过算法实例化。
  if (comp_meta.is_compress()) {
     // 使用双方选定的算法创建共享压缩器。
     CompressorRef compressor = Compressor::create(ctx, comp_meta.get_method());
    // 只有拿到实例才同时启用收发两端，最小字节数仅传给发送端。
    if (compressor) {
      return {std::make_unique<RxHandler>(ctx, compressor),
	      std::make_unique<TxHandler>(ctx, compressor,
					  comp_meta.get_mode(),
					  compress_min_size)};
    }
  }
  // 无可用处理器时，组帧路径直接保留原始分段。
  return {};
}

// 尝试压缩一段，原始输入保留到整帧确定采用压缩结果为止。
std::optional<ceph::bufferlist> TxHandler::compress(const ceph::bufferlist &input)
{
  // 比较整帧原始长度，达到阈值后即使单段很小也会尝试。
  if (m_init_onwire_size < m_min_size) {
    ldout(m_cct, 20) << __func__ 
		     << " discovered frame that is smaller than threshold, aborting compression"
		     << dendl;
    // 无值通知组帧方停止本帧后续尝试。
    return {};
  }

  // 扣除本段原始字节数，剩余量不参与本次阈值判断。
  m_compress_potential -= input.length();

  ceph::bufferlist out;
  // 中间空段需要保留位置，但无需调用算法。
  if (input.length() == 0) {
    ldout(m_cct, 20) << __func__ 
		     << " discovered an empty segment, skipping compression without aborting"
		     << dendl;
    out.clear();
    // 返回有值的空链，组帧方仍会处理下一段。
    return out;
  }

  // 为本次算法调用提供可选消息槽。
  std::optional<int32_t> compressor_message;
  // 非零返回值使此前暂存的其他段也一并作废。
  if (m_compressor->compress(input, out, compressor_message)) {
    return {};
  } else {
    ldout(m_cct, 20) << __func__ << " uncompressed.length()=" << input.length()
                     << " compressed.length()=" << out.length() << dendl;
    // 只累计成功输出的字节数，这里未按压缩收益筛选。
    m_onwire_size += out.length();
    return out;
  }
}

// 按协商算法还原一段，由拆帧方把失败转换为帧错误。
std::optional<ceph::bufferlist> RxHandler::decompress(const ceph::bufferlist &input)
{
  ceph::bufferlist out;
  // 空段直接返回有值的空链，与压缩时跳过空段对应。
  if (input.length() == 0) {
    ldout(m_cct, 20) << __func__
		     << " discovered an empty segment, skipping decompression without aborting"
		     << dendl;
    out.clear();
    return out;
  }

  std::optional<int32_t> compressor_message;
  // 算法报错时不把部分解压结果交给消息解码器。
  if (m_compressor->decompress(input, out, compressor_message)) {
    return {};
  } else {
    ldout(m_cct, 20) << __func__ << " compressed.length()=" << input.length()
                     << " uncompressed.length()=" << out.length() << dendl;
    // 成功后由调用者替换原有压缩段。
    return out;
  }
}

// 全帧压缩成功后记录比值，是否替换缓冲由组帧方决定。
void TxHandler::done()
{
  ldout(m_cct, 25) << __func__ << " compression ratio=" << get_ratio() << dendl;
}

std::string_view RxHandler::compressor_name() const {
  return m_compressor->get_type_name();
}

std::string_view TxHandler::compressor_name() const {
  return m_compressor->get_type_name();
}

} // namespace ceph::compression::onwire
