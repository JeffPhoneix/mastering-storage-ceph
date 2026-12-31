// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/seastore_dma_alloc.h"

#include "include/buffer.h"
#ifdef HAVE_CRIMSON_SPDK
#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/spdk_dma_buffer.h"
#endif

namespace crimson::os::seastore {

// 各分片首次调用时缓存启动配置中传输标识是否非空，这个判断不检查设备是否已连接。
#ifdef HAVE_CRIMSON_SPDK
namespace {

// seastore_spdk_transport_id is a startup option, so read it once per shard
// on first use instead of looking it up on every allocation.
bool spdk_transport_active()
{
  static thread_local const bool active =
    !crimson::common::local_conf().get_val<std::string>(
      "seastore_spdk_transport_id").empty();
  return active;
}

}
#endif

// 为没有设备句柄的调用方同步选择内存来源，两个底层分配接口都用 unsigned 表示字节数。
ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_dma_or_page_aligned(
  size_t len)
{
  // 编译支持 SPDK 且传输标识非空时走 DMA 分配路径，spdk_dma_malloc 返回空指针会终止进程。
#ifdef HAVE_CRIMSON_SPDK
  if (spdk_transport_active()) {
    return create_spdk_dma(len);
  }
#endif
  // 普通路径按页对齐起始地址，不把长度向上取整到整页，分配异常向上传播。
  return ceph::buffer::create_page_aligned(len);
}

}
