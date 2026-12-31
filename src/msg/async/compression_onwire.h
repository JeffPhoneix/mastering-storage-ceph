// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_COMPRESSION_ONWIRE_H
#define CEPH_COMPRESSION_ONWIRE_H

#include <cstdint>
#include <optional>

#include "compressor/Compressor.h"
#include "include/buffer.h"

class CompConnectionMeta;

namespace ceph::compression::onwire {
  // 沿用压缩库的模式和算法定义，避免在线路层重新编号。
  using Compressor = TOPNSPC::Compressor;
  // 两个方向通过引用共享同一压缩器实例。
  using CompressorRef = TOPNSPC::CompressorRef;

  // 提取收发处理器共用的上下文和算法实例。
  class Handler {
  public:
    // 构造时保留算法引用，工厂返回后仍可继续使用。
    Handler(CephContext* const cct, CompressorRef compressor)
      : m_cct(cct), m_compressor(compressor) {}

  protected:
    // 借用连接所在的运行上下文。
    CephContext* const m_cct;
    // 保持协商选出的压缩器存活。
    CompressorRef m_compressor;
  };

  // 接收端按段还原带压缩标志的帧。
  class RxHandler final : private Handler {
  public:
    // 接收方向无需发送端的最小长度阈值。
    RxHandler(CephContext* const cct, CompressorRef compressor)
      : Handler(cct, compressor) {}
    // 析构时随基类归还算法引用。
    ~RxHandler() {};

    // 返回有值的空缓冲表示合法空段，无值才表示解压失败。
    /**
     * Decompresses a bufferlist 
     *
     * @param input compressed bufferlist
     * @param out decompressed bufferlist
     *
     * @returns true on success, false on failure
     */
    std::optional<ceph::bufferlist> decompress(const ceph::bufferlist &input);

    // 返回当前接收算法名称的视图。
    std::string_view compressor_name() const;
  };

  // 发送端在每帧开始时重置统计，再按段尝试压缩。
  class TxHandler final : private Handler {
  public:
    // 保存连接级模式和按字节计的最小帧长。
    TxHandler(CephContext* const cct, CompressorRef compressor, int mode, std::uint64_t min_size)
      : Handler(cct, compressor),
	m_min_size(min_size),
	m_mode(static_cast<Compressor::CompressionMode>(mode))
    {}
    // 销毁时释放本方向持有的算法引用。
    ~TxHandler() {}

    // 每帧按各段原始字节总数初始化，当前实现不使用段数。
    void reset_handler(int num_segments, uint64_t size) {
      // 保留固定基数供每段检查阈值和计算压缩比。
      m_init_onwire_size = size;
      // 初始时所有输入字节都尚未处理。
      m_compress_potential = size;
      // 清除上一帧累计的压缩输出长度。
      m_onwire_size = 0;
    }

    // 仅在所有段压缩成功后记录本帧压缩比。
    void done();

    // 无值要求组帧方放弃整帧压缩，有值则暂存该段结果。
    /**
     * Compresses a bufferlist 
     *
     * @param input bufferlist to compress
     * @param out compressed bufferlist
     *
     * @returns true on success, false on failure
     */
    std::optional<ceph::bufferlist> compress(const ceph::bufferlist &input);

    // 以原始长度除以压缩长度，计算时没有单独处理零输出。
    double get_ratio() const {
      return get_initial_size() / (double) get_final_size();
    }

    // 返回本帧压缩前各段总字节数。
    uint64_t get_initial_size() const {
      return m_init_onwire_size;
    } 

    // 返回迄今压缩成功的各段输出字节总数。
    uint64_t get_final_size() const {
      return m_onwire_size;
    }

    // 返回发送所用算法的名称视图。
    std::string_view compressor_name() const;

  private:
    // 整帧输入达到此字节数才尝试压缩。
    uint64_t m_min_size; 
    // 保留协商模式，当前逐段压缩函数未按模式再分支。
    Compressor::CompressionMode m_mode;

    // 本帧各段最初的总长度，不含前导和尾部。
    uint64_t m_init_onwire_size;
    // 已生成的压缩段总字节数，不含后续加密填充。
    uint64_t m_onwire_size;
    // 尚未尝试压缩的输入字节数，随每段扣减。
    uint64_t m_compress_potential;
  };

  // 会话整体替换收发处理器，空指针对表示未启用压缩。
  struct rxtx_t {
    // 接收端仅在帧声明已压缩时调用。
    std::unique_ptr<RxHandler> rx;
    // 发送端按帧决定是否采用压缩结果。
    std::unique_ptr<TxHandler> tx;

    // 模式禁用或算法实例创建失败时返回空处理器对。
    static rxtx_t create_handler_pair(
      CephContext* ctx,
      const CompConnectionMeta& comp_meta,
      std::uint64_t compress_min_size);
  };
}

#endif // CEPH_COMPRESSION_ONWIRE_H
