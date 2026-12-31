// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "compressor_registry.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "include/container_ios.h"

using namespace std::literals;

#define dout_subsys ceph_subsys_ms
#undef dout_prefix
#define dout_prefix *_dout << "CompressorRegistry(" << this << ") "

// 注册配置观察者，初始缓存由消息端点构造时另行刷新。
CompressorRegistry::CompressorRegistry(CephContext *cct)
  : cct(cct)
{
  // 从此接收所订阅压缩选项的变化通知。
  cct->_conf.add_observer(this);
}

// 先撤销订阅，再由成员析构释放算法列表等资源。
CompressorRegistry::~CompressorRegistry()
{
  cct->_conf.remove_observer(this);
}

// 模式、算法、最小帧长和加密连接开关都影响压缩协商或发送。
std::vector<std::string> CompressorRegistry::get_tracked_keys() const noexcept
{
  return {
    "ms_osd_compress_mode"s,
    "ms_osd_compression_algorithm"s,
    "ms_osd_compress_min_size"s,
    "ms_compress_secure"s
  };
}

// 配置变更时从上下文重读整组参数，不逐项合并变更集。
void CompressorRegistry::handle_conf_change(
  const ConfigProxy& conf,
  const std::set<std::string>& changed)
{
  // 整次刷新与查询互斥，避免复制到正在构造的算法列表。
  std::scoped_lock l(lock);
  _refresh_config();
}

// 把配置中的算法名称按原顺序转换成握手使用的编号。
std::vector<uint32_t> CompressorRegistry::_parse_method_list(const std::string& s)
{
  std::vector<uint32_t> methods;

  // 逐个处理由分号、逗号、等号、空格或制表符分出的名称。
  for_each_substr(s, ";,= \t", [&] (auto method) {
    ldout(cct,20) << "adding algorithm method: " << method << dendl;

    // 查表结果用可选值表示，合法的无压缩编号也可以加入列表。
    auto alg_type = Compressor::get_comp_alg_type(method);
    if (alg_type) {
      methods.push_back(*alg_type);
    // 未识别的名称只记错，继续扫描后续候选。
    } else {
      lderr(cct) << "unknown compression algorithm '" << method
                 << "', valid: none, snappy, zlib, zstd, lz4, brotli" << dendl;
    }
  });

  // 一个有效名称都没有时显式提供无压缩选项。
  if (methods.empty()) {
    methods.push_back(Compressor::COMP_ALG_NONE);
  }
  ldout(cct,20) << __func__ << " " << s << " -> " << methods << dendl;

  return methods;
}

// 在调用者持锁期间替换缓存，已有连接的处理器不会在此重建。
void CompressorRegistry::_refresh_config()
{
  // 先解析是否启用压缩，再单独解析可供选择的算法。
  auto c_mode = Compressor::get_comp_mode_type(cct->_conf.get_val<std::string>("ms_osd_compress_mode"));

  // 识别成功才取出模式编号。
  if (c_mode) {
    ms_osd_compress_mode = *c_mode;
  } else {
    ldout(cct,1) << __func__ << " failed to identify ms_osd_compress_mode " 
      << ms_osd_compress_mode << dendl;

    // 无法识别模式时禁用压缩，避免继续沿用旧模式。
    ms_osd_compress_mode = Compressor::COMP_NONE;
  }

  // 用新配置整体替换偏好顺序，不追加到旧列表。
  ms_osd_compression_methods = _parse_method_list(cct->_conf.get_val<std::string>("ms_osd_compression_algorithm"));
  // 按字节读取发送端判断帧大小的门槛。
  ms_osd_compress_min_size = cct->_conf.get_val<std::uint64_t>("ms_osd_compress_min_size");

  // 加密连接还要单独通过此开关才能使用压缩。
  ms_compress_secure = cct->_conf.get_val<bool>("ms_compress_secure");

  ldout(cct,10) << __func__ << " ms_osd_compression_mode " << ms_osd_compress_mode
    << " ms_osd_compression_methods " << ms_osd_compression_methods
    << " ms_osd_compress_above_min_size " << ms_osd_compress_min_size
    << " ms_compress_secure " << ms_compress_secure
    << dendl;
}

// 接收压缩请求后按请求方的优先级求交集。
Compressor::CompressionAlgorithm
CompressorRegistry::pick_method(uint32_t peer_type,
                                const std::vector<uint32_t>& preferred_methods)
{
  // 先在锁内取得本地允许列表的副本，后续搜索不占用注册表锁。
  std::vector<uint32_t> allowed_methods = get_methods(peer_type);
  // 外层搜索请求方列表，因此本地配置顺序不会改变请求方的优先级。
  auto preferred = std::find_first_of(preferred_methods.begin(),
                                      preferred_methods.end(),
                                      allowed_methods.begin(),
                                      allowed_methods.end());
  // 没有交集时协商结果为不压缩，协议仍可继续握手。
  if (preferred == preferred_methods.end()) {
    ldout(cct,1) << "failed to pick compression method from client's "
                 << preferred_methods
                 << " and our " << allowed_methods << dendl;
    return Compressor::COMP_ALG_NONE;
  } else {
    // 返回最先匹配的编号，若它本身表示无压缩也不会再向后查找。
    return static_cast<Compressor::CompressionAlgorithm>(*preferred);
  }
}

// 计算当前连接可用的压缩模式，尚未确定具体算法。
Compressor::CompressionMode
CompressorRegistry::get_mode(uint32_t peer_type, bool is_secure)
{
  // 同一次查询中的加密许可和角色模式来自同一轮缓存。
  std::scoped_lock l(lock);
  ldout(cct, 20) << __func__ << " peer_type " << peer_type 
    << " is_secure " << is_secure << dendl;

  // 已加密且配置未允许压缩时直接拒绝，不再检查角色。
  if (is_secure && !ms_compress_secure) {
    return Compressor::COMP_NONE;
  }

  switch (peer_type) {
  // 只有对端为存储守护进程时才采用配置中的模式。
  case CEPH_ENTITY_TYPE_OSD:
    return static_cast<Compressor::CompressionMode>(ms_osd_compress_mode);
  // 未列出的对端类型统一禁用压缩。
  default:
    return Compressor::COMP_NONE;
  }
}
