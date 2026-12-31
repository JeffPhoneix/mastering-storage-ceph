// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_SSD_READ_REQUEST_H
#define CEPH_LIBRBD_CACHE_PWL_SSD_READ_REQUEST_H

#include "librbd/cache/pwl/ReadRequest.h"

namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

// 按区间保存读缓冲描述的值类型集合。
typedef std::vector<pwl::ImageExtentBuf> ImageExtentBufs;

// 通用层按请求顺序登记分段，SSD 完成路径负责裁剪命中数据并拼回缺失段。
class C_ReadRequest : public pwl::C_ReadRequest {
protected:
  // 复用请求所属的集群上下文。
  using pwl::C_ReadRequest::m_cct;
  // 拼接结束后向上层传递读结果。
  using pwl::C_ReadRequest::m_on_finish;
  // 该指针指向通用读入口已清空的调用方输出列表。
  using pwl::C_ReadRequest::m_out_bl;
  // 以进入缓存的时间为读延迟起点。
  using pwl::C_ReadRequest::m_arrived_time;
  // 命中字节与整笔请求的命中分类分别累计。
  using pwl::C_ReadRequest::m_perfcounter;
public:
  // 将输出位置和完成通知交给基类保存到异步读取结束。
  C_ReadRequest(CephContext *cct, utime_t arrived, PerfCounters *perfcounter, bufferlist *out_bl, Context *on_finish)
    : pwl::C_ReadRequest(cct, arrived, perfcounter, out_bl, on_finish) {}
  // 非负结果才组装数据，错误也要通知调用方。
  void finish(int r) override;
};

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_PWL_SSD_READ_REQUEST_H
