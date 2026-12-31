// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ReadRequest.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "common/perf_counters.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::ssd::ReadRequest: " << this << " " \
                           <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

// 命中数据已就绪且缺失读结束后，按原区间顺序生成一份输出。
void C_ReadRequest::finish(int r) {
  ldout(m_cct, 20) << "(" << get_name() << "): r=" << r << dendl;
  // 分段数用于区分全命中与部分命中，字节数用于核对输出长度。
  int hits = 0;
  int misses = 0;
  int hit_bytes = 0;
  int miss_bytes = 0;
  // 负结果跳过全部拼接，避免向调用方返回部分命中数据。
  if (r >= 0) {
      /*
       * At this point the miss read has completed. We'll iterate through
       * m_read_extents and produce *m_out_bl by assembling pieces of m_miss_bl
       * and the individual hit extent bufs in the read extents that represent
       * hits.
       */
    // 缺失缓冲只含下层读取的片段，命中段不推进此字节游标。
    uint64_t miss_bl_offset = 0;
    // 按登记顺序交错消费缓存数据和下层数据，不能按设备完成次序拼接。
    for (auto extent : read_extents) {
      // 非空列表表示已取得命中数据，也包括基类为丢弃范围构造的零。
      if (extent->m_bl.length()) {
        /* This was a hit */
        bufferlist data_bl;
        // 重复写保存的是模式，先定位读起点在模式内的位置。
        if (extent->writesame) {
          int data_len = extent->m_bl.length();
          int read_buffer_offset = extent->truncate_offset;
          // 偏移跨过至少一个周期时取余，跳过前面的完整重复。
          if (extent->need_to_truncate && extent->truncate_offset >= data_len) {
            read_buffer_offset = (extent->truncate_offset) % data_len;
          }
          // build data and truncate
          bufferlist temp_bl;
          // 临时数据还要覆盖首个周期内被跳过的前缀。
          uint64_t total_left_bytes = read_buffer_offset + extent->second;
          // 每轮追加完整模式，无符号余量只有恰好减到零才退出。
          while (total_left_bytes > 0) {
            temp_bl.append(extent->m_bl);
            // 若最后剩余不足一个周期，这次减法会发生无符号下溢。
            total_left_bytes = total_left_bytes - data_len;
          }
          // 从模式内起点裁出请求字节数，输出不包含跳过的前缀。
          data_bl.substr_of(temp_bl, read_buffer_offset, extent->second);
          m_out_bl->claim_append(data_bl);
        // 普通写可能只命中条目中间的一段。
        } else if (extent->need_to_truncate) {
          // 先验证切片末端没有超出取回的有效数据。
          assert(extent->m_bl.length() >= extent->truncate_offset + extent->second);
          data_bl.substr_of(extent->m_bl, extent->truncate_offset, extent->second);
          // 将截出的片段接到已有结果之后。
          m_out_bl->claim_append(data_bl);
        } else {
          // 无须裁剪时要求整段等长，直接移交缓冲列表。
          assert(extent->second == extent->m_bl.length());
          m_out_bl->claim_append(extent->m_bl);
        }
        // 命中量按实际返回长度统计，重复写也按展开后的字节计。
        ++hits;
        hit_bytes += extent->second;
      } else {
        /* This was a miss. */
        // 缺失段只从下层返回的连续列表取数。
        ++misses;
        miss_bytes += extent->second;
        bufferlist miss_extent_bl;
        // 从上一个缺失段结束处截取当前长度。
        miss_extent_bl.substr_of(miss_bl, miss_bl_offset, extent->second);
        /* Add this read miss bufferlist to the output bufferlist */
        m_out_bl->claim_append(miss_extent_bl);
        /* Consume these bytes in the read miss bufferlist */
        // 游标按缺失字节累加，与镜像中的绝对地址无关。
        miss_bl_offset += extent->second;
      }
    }
  }
  ldout(m_cct, 20) << "(" << get_name() << "): r=" << r << " bl=" << *m_out_bl << dendl;
  // 延迟截止于用户回调之前，排除回调本身的耗时。
  utime_t now = ceph_clock_now();
  // 成功时核对两类字节总和，失败时要求输出仍为空。
  ceph_assert((int)m_out_bl->length() == hit_bytes + miss_bytes);
  // 先传递原结果，再更新本次请求的统计值。
  m_on_finish->complete(r);
  m_perfcounter->inc(l_librbd_pwl_rd_bytes, hit_bytes + miss_bytes);
  m_perfcounter->inc(l_librbd_pwl_rd_hit_bytes, hit_bytes);
  m_perfcounter->tinc(l_librbd_pwl_rd_latency, now - m_arrived_time);
  // 这里仅检查缺失段数，跳过拼装的失败请求也会进入此分支。
  if (!misses) {
    m_perfcounter->inc(l_librbd_pwl_rd_hit_req, 1);
    m_perfcounter->tinc(l_librbd_pwl_rd_hit_latency, now - m_arrived_time);
  } else {
    // 已有缺失且至少一段命中才算部分命中。
    if (hits) {
      m_perfcounter->inc(l_librbd_pwl_rd_part_hit_req, 1);
    }
  }
}

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd
