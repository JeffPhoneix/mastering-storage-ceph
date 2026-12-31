// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
      
#ifndef CEPH_LIBRBD_CACHE_SSD_TYPES_H
#define CEPH_LIBRBD_CACHE_SSD_TYPES_H
  
#include "acconfig.h"
    
#include "common/Formatter.h"
#include "librbd/io/Types.h"
#include "librbd/cache/pwl/Types.h"

namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

// SSD 池在设备起始块保存超级块，重开时从这里恢复环形日志边界。
struct SuperBlock{
  // 根记录包含布局、池大小、已刷回代次及有效区首尾的字节位置。
  WriteLogPoolRoot root;

  // 外层编码版本和最低兼容版本均为一，根内另有 SSD 布局版本。
  DENC(SuperBlock, v, p) {
    DENC_START(1, 1, p);
    // 编解码共用根记录格式，块尾对齐填充由写设备的一方补齐。
    denc(v.root, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_object("super", root);
  }

  static std::list<SuperBlock> generate_test_instances() {
    std::list<SuperBlock> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().root.layout_version = 3;
    ls.back().root.cur_sync_gen = 1;
    ls.back().root.pool_size = 10737418240;
    ls.back().root.flushed_sync_gen = 1;
    ls.back().root.block_size = 4096;
    ls.back().root.num_log_entries = 0;
    ls.back().root.first_free_entry = 30601;
    ls.back().root.first_valid_entry = 2;
    return ls;
  }
};

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

// 为超级块提供初始化和重开时调用的编解码入口。
WRITE_CLASS_DENC(librbd::cache::pwl::ssd::SuperBlock)

#endif // CEPH_LIBRBD_CACHE_SSD_TYPES_H
