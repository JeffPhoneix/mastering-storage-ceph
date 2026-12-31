// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <mutex> // for std::scoped_lock
#include <vector>

#include "compressor/Compressor.h"
#include "common/ceph_mutex.h"
#include "common/config_obs.h"
#include "include/common_fwd.h" // for CephContext
#include "include/msgr.h" // for CEPH_ENTITY_TYPE_OSD

// 为协议握手提供压缩模式、候选算法和发送门槛，实际编解码由连接负责。
class CompressorRegistry : public md_config_obs_t {
public:
  // 借用上下文并订阅配置，首次查询前由消息端点主动刷新。
  CompressorRegistry(CephContext *cct);
  // 解除配置通知，避免对象销毁后再次进入刷新路径。
  ~CompressorRegistry();

  // 构造消息端点时主动载入当前配置，无需等待第一次变更。
  void refresh_config() {
    // 主动刷新和通知刷新共用锁，查询不会读到正在替换的列表。
    std::scoped_lock l(lock);
    _refresh_config();
  }

  // 列出影响后续协商和发送门槛的配置键。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 任一订阅项变化都会触发整组参数重读。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override;

  // 按请求方给出的先后顺序选双方共有的算法，找不到则返回无压缩。
  TOPNSPC::Compressor::CompressionAlgorithm pick_method(uint32_t peer_type,
					       const std::vector<uint32_t>& preferred_methods);

  // 结合对端角色与本次连接是否加密判断压缩模式。
  TOPNSPC::Compressor::CompressionMode get_mode(uint32_t peer_type, bool is_secure);

  // 返回候选编号的副本，调用者可以在锁外遍历。
  const std::vector<uint32_t> get_methods(uint32_t peer_type) { 
    // 持锁复制列表，避免刷新时原向量存储被替换。
    std::scoped_lock l(lock);
    switch (peer_type) {
      // 仅向存储守护进程类型的对端提供配置的算法集。
      case CEPH_ENTITY_TYPE_OSD:
        return ms_osd_compression_methods;
      // 其他角色返回空列表，不能从中挑出共同算法。
      default:
        return {};
    }
   }

  // 供发送处理器取得压缩前帧大小的字节门槛。
  uint64_t get_min_compression_size(uint32_t peer_type) const {
    // 与刷新互斥地读取阈值，此次加锁不跨越其他查询。
    std::scoped_lock l(lock);
    switch (peer_type) {
      case CEPH_ENTITY_TYPE_OSD:
        return ms_osd_compress_min_size;
      // 未配置该角色的门槛时返回零，是否启用仍由模式决定。
      default:
        return 0;
    }
  }

  // 查询是否允许加密连接同时压缩，不代表某条连接已经协商成功。
  bool get_is_compress_secure() const { 
    // 常量查询也需要和配置回调对同一标志的写入互斥。
    std::scoped_lock l(lock);
    return ms_compress_secure; 
  }

private:
  // 配置来源由外部持有，注销观察者前必须仍然有效。
  CephContext *cct;
  // 保护下方四项缓存，多个独立查询之间仍可能发生刷新。
  mutable ceph::mutex lock = ceph::make_mutex("CompressorRegistry::lock");

  // 保存面向存储守护进程的模式编号，和具体算法编号分开。
  uint32_t ms_osd_compress_mode;
  // 关闭时加密连接优先禁用压缩。
  bool ms_compress_secure;
  // 小于此字节数的帧由发送处理器跳过压缩。
  std::uint64_t ms_osd_compress_min_size;
  // 保留配置中的算法顺序，作为主动握手时的偏好顺序。
  std::vector<uint32_t> ms_osd_compression_methods;

  // 两条刷新入口都必须先取得注册表锁。
  void _refresh_config();
  // 将分隔的算法名转换为协议可传递的编号列表。
  std::vector<uint32_t> _parse_method_list(const std::string& s);
};
