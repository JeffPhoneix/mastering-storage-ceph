// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/types.h"
#include "osd/OSDMap.h"

class OSDMap;

// 分片服务向调用方提供历史地图、当前视图和本次上线的版本边界。
class OSDMapService {
public:
  // 用引用保留地图，避免后续更新替换当前指针时丢失旧视图。
  using cached_map_t = OSDMapRef;
  // 本地处理一批地图时使用核内引用。
  using local_cached_map_t = LocalOSDMapRef;
  // 同一版本可以由完整编码或依赖前一版的增量表示。
  enum class encoded_osdmap_type_t {
    FULLMAP,
    INCMAP
  };
  // 携带编码类型，组装消息时据此选择完整表或增量表。
  using bls_pair = std::pair<encoded_osdmap_type_t, bufferlist>;
  // 单次异步读取完成后带回版本，便于归并乱序结果。
  using bls_map_pair_t = std::pair<epoch_t, bls_pair>;
  // 按版本排序，保留各版实际取得的编码形式。
  using bls_map_t = std::map<epoch_t, bls_pair>;

  // 允许通过服务接口释放实现对象。
  virtual ~OSDMapService() = default;
  // 指定版本可能需要读元数据，调用方应等待返回的引用。
  virtual seastar::future<cached_map_t> get_map(epoch_t e) = 0;
  /// get the latest map
  // 直接取得该服务当前持有的地图，不向监视器探测最新版本。
  virtual cached_map_t get_map() const = 0;
  // 供请求判断消息是否早于本次上线。
  virtual epoch_t get_up_epoch() const = 0;
};
