// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_RWL_READ_REQUEST_H
#define CEPH_LIBRBD_CACHE_RWL_READ_REQUEST_H

#include "include/Context.h"
#include "librbd/cache/pwl/Types.h"

namespace librbd {
namespace cache {
namespace pwl {

// 按读请求顺序保留分段对象，后端异步取数时可直接填充各段缓冲。
typedef std::vector<std::shared_ptr<pwl::ImageExtentBuf>> ImageExtentBufs;

// 汇集日志命中和下层补读结果，由具体后端在完成回调中拼接。
class C_ReadRequest : public Context {
public:
  // 只收集未被日志覆盖的镜像区间，随后整体移交下层读取。
  io::Extents miss_extents; // move back to caller
  // 同时保留命中片段与缺口，决定最终输出的拼接位置。
  ImageExtentBufs read_extents;
  // 下层按缺口顺序返回的连续数据，命中片段不消耗这里的字节。
  bufferlist miss_bl;

  // 保存输出和回调，等待日志读取及必要的下层补读完成。
  C_ReadRequest(
      CephContext *cct, utime_t arrived, PerfCounters *perfcounter,
      bufferlist *out_bl, Context *on_finish)
    : m_cct(cct), m_on_finish(on_finish), m_out_bl(out_bl),
      m_arrived_time(arrived), m_perfcounter(perfcounter) {}
  ~C_ReadRequest() {}

  const char *get_name() const {
    return "C_ReadRequest";
  }

protected:
  // 借用所属缓存的运行上下文。
  CephContext *m_cct;
  // 后端完成拼接或收到补读错误后通知上层结束在途跟踪。
  Context *m_on_finish;
  // 调用者提供的目标缓冲，读入口先清空，成功时依次追加各段。
  bufferlist *m_out_bl;
  // 记录整笔读到达时间，包含后续补读等待。
  utime_t m_arrived_time;
  // 借用缓存统计对象，按整笔请求汇总命中和缺失字节。
  PerfCounters *m_perfcounter;
};

} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_RWL_READ_REQUEST_H
