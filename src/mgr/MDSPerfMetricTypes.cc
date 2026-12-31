// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <ostream>
#include "mgr/MDSPerfMetricTypes.h"

std::ostream& operator<<(std::ostream& os, const MDSPerfMetricSubKeyDescriptor &d) {
  switch (d.type) {
  case MDSPerfMetricSubKeyType::MDS_RANK:
    os << "mds_rank";
    break;
  case MDSPerfMetricSubKeyType::CLIENT_ID:
    os << "client_id";
    break;
  default:
    os << "unknown (" << static_cast<int>(d.type) << ")";
  }

  return os << "~/" << d.regex_str << "/";
}

// 将一个 MDS 指标的两个无符号分量连续写入分组缓冲。
void MDSPerformanceCounterDescriptor::pack_counter(
    const PerformanceCounter &c, bufferlist *bl) const {
  using ceph::encode;
  // 首项的含义由列决定，例如读操作总次数。
  encode(c.first, *bl);
  // 次项也固定写入，例如对应的总字节数。
  encode(c.second, *bl);
  // 所有支持的列共用双整数布局，类型检查发生在写入之后。
  switch(type) {
  case MDSPerformanceCounterType::CAP_HIT_METRIC:
  case MDSPerformanceCounterType::READ_LATENCY_METRIC:
  case MDSPerformanceCounterType::WRITE_LATENCY_METRIC:
  case MDSPerformanceCounterType::METADATA_LATENCY_METRIC:
  case MDSPerformanceCounterType::DENTRY_LEASE_METRIC:
  case MDSPerformanceCounterType::OPENED_FILES_METRIC:
  case MDSPerformanceCounterType::PINNED_ICAPS_METRIC:
  case MDSPerformanceCounterType::OPENED_INODES_METRIC:
  case MDSPerformanceCounterType::READ_IO_SIZES_METRIC:
  case MDSPerformanceCounterType::WRITE_IO_SIZES_METRIC:
  case MDSPerformanceCounterType::AVG_READ_LATENCY_METRIC:
  case MDSPerformanceCounterType::STDEV_READ_LATENCY_METRIC:
  case MDSPerformanceCounterType::AVG_WRITE_LATENCY_METRIC:
  case MDSPerformanceCounterType::STDEV_WRITE_LATENCY_METRIC:
  case MDSPerformanceCounterType::AVG_METADATA_LATENCY_METRIC:
  case MDSPerformanceCounterType::STDEV_METADATA_LATENCY_METRIC:
  case MDSPerformanceCounterType::SUBV_READ_IOPS_METRIC:
  case MDSPerformanceCounterType::SUBV_WRITE_IOPS_METRIC:
  case MDSPerformanceCounterType::SUBV_READ_THROUGHPUT_METRIC:
  case MDSPerformanceCounterType::SUBV_WRITE_THROUGHPUT_METRIC:
  case MDSPerformanceCounterType::SUBV_AVG_READ_LATENCY_METRIC:
  case MDSPerformanceCounterType::SUBV_AVG_WRITE_LATENCY_METRIC:
  case MDSPerformanceCounterType::SUBV_QUOTA_BYTES_METRIC:
  case MDSPerformanceCounterType::SUBV_USED_BYTES_METRIC:
    break;
  default:
    // 遇到未知列直接终止，已经追加的字节没有回滚路径。
    ceph_abort_msg("unknown counter type");
  }
}

// 从当前分组游标读出一列完整的 MDS 数值对。
void MDSPerformanceCounterDescriptor::unpack_counter(
    bufferlist::const_iterator& bl, PerformanceCounter *c) const {
  using ceph::decode;
  // 先还原首项，读取会推进调用方传入的游标。
  decode(c->first, bl);
  // 即使该指标只使用首项，也要消费次项以对齐下一列。
  decode(c->second, bl);
  // 解出两项后核对描述符是否属于已知指标。
  switch(type) {
  case MDSPerformanceCounterType::CAP_HIT_METRIC:
  case MDSPerformanceCounterType::READ_LATENCY_METRIC:
  case MDSPerformanceCounterType::WRITE_LATENCY_METRIC:
  case MDSPerformanceCounterType::METADATA_LATENCY_METRIC:
  case MDSPerformanceCounterType::DENTRY_LEASE_METRIC:
  case MDSPerformanceCounterType::OPENED_FILES_METRIC:
  case MDSPerformanceCounterType::PINNED_ICAPS_METRIC:
  case MDSPerformanceCounterType::OPENED_INODES_METRIC:
  case MDSPerformanceCounterType::READ_IO_SIZES_METRIC:
  case MDSPerformanceCounterType::WRITE_IO_SIZES_METRIC:
  case MDSPerformanceCounterType::AVG_READ_LATENCY_METRIC:
  case MDSPerformanceCounterType::STDEV_READ_LATENCY_METRIC:
  case MDSPerformanceCounterType::AVG_WRITE_LATENCY_METRIC:
  case MDSPerformanceCounterType::STDEV_WRITE_LATENCY_METRIC:
  case MDSPerformanceCounterType::AVG_METADATA_LATENCY_METRIC:
  case MDSPerformanceCounterType::STDEV_METADATA_LATENCY_METRIC:
  case MDSPerformanceCounterType::SUBV_READ_IOPS_METRIC:
  case MDSPerformanceCounterType::SUBV_WRITE_IOPS_METRIC:
  case MDSPerformanceCounterType::SUBV_READ_THROUGHPUT_METRIC:
  case MDSPerformanceCounterType::SUBV_WRITE_THROUGHPUT_METRIC:
  case MDSPerformanceCounterType::SUBV_AVG_READ_LATENCY_METRIC:
  case MDSPerformanceCounterType::SUBV_AVG_WRITE_LATENCY_METRIC:
  case MDSPerformanceCounterType::SUBV_QUOTA_BYTES_METRIC:
  case MDSPerformanceCounterType::SUBV_USED_BYTES_METRIC:
    break;
  default:
    // 未知类型触发进程终止，不会作为缺失列返回。
    ceph_abort_msg("unknown counter type");
  }
}

std::ostream& operator<<(std::ostream &os, const MDSPerformanceCounterDescriptor &d) {
   switch(d.type) {
   case MDSPerformanceCounterType::CAP_HIT_METRIC:
     os << "cap_hit_metric";
     break;
   case MDSPerformanceCounterType::READ_LATENCY_METRIC:
     os << "read_latency_metric";
     break;
   case MDSPerformanceCounterType::WRITE_LATENCY_METRIC:
     os << "write_latency_metric";
     break;
   case MDSPerformanceCounterType::METADATA_LATENCY_METRIC:
     os << "metadata_latency_metric";
     break;
   case MDSPerformanceCounterType::DENTRY_LEASE_METRIC:
     os << "dentry_lease_metric";
     break;
   case MDSPerformanceCounterType::OPENED_FILES_METRIC:
     os << "opened_files_metric";
     break;
   case MDSPerformanceCounterType::PINNED_ICAPS_METRIC:
     os << "pinned_icaps_metric";
     break;
   case MDSPerformanceCounterType::OPENED_INODES_METRIC:
     os << "opened_inodes_metric";
     break;
   case MDSPerformanceCounterType::READ_IO_SIZES_METRIC:
     os << "read_io_sizes_metric";
     break;
   case MDSPerformanceCounterType::WRITE_IO_SIZES_METRIC:
     os << "write_io_sizes_metric";
     break;
   case MDSPerformanceCounterType::AVG_READ_LATENCY_METRIC:
     os << "avg_read_latency";
     break;
   case MDSPerformanceCounterType::STDEV_READ_LATENCY_METRIC:
     os << "stdev_read_latency";
     break;
   case MDSPerformanceCounterType::AVG_WRITE_LATENCY_METRIC:
     os << "avg_write_latency";
     break;
   case MDSPerformanceCounterType::STDEV_WRITE_LATENCY_METRIC:
     os << "stdev_write_latency";
     break;
   case MDSPerformanceCounterType::AVG_METADATA_LATENCY_METRIC:
     os << "avg_metadata_latency";
     break;
   case MDSPerformanceCounterType::STDEV_METADATA_LATENCY_METRIC:
     os << "stdev_metadata_latency";
     break;
     case MDSPerformanceCounterType::SUBV_READ_IOPS_METRIC:
       os << "subv_read_iops";
       break;
     case MDSPerformanceCounterType::SUBV_WRITE_IOPS_METRIC:
       os << "subv_write_iops";
       break;
     case MDSPerformanceCounterType::SUBV_READ_THROUGHPUT_METRIC:
       os << "subv_last_read_tp_Bps";
       break;
     case MDSPerformanceCounterType::SUBV_WRITE_THROUGHPUT_METRIC:
       os << "subv_last_write_tp_Bps";
       break;
     case MDSPerformanceCounterType::SUBV_AVG_READ_LATENCY_METRIC:
       os << "subv_avg_read_latency";
       break;
     case MDSPerformanceCounterType::SUBV_AVG_WRITE_LATENCY_METRIC:
       os << "subv_avg_write_latency";
       break;
    case MDSPerformanceCounterType::SUBV_QUOTA_BYTES_METRIC:
      os << "subv_quota_bytes";
      break;
    case MDSPerformanceCounterType::SUBV_USED_BYTES_METRIC:
      os << "subv_used_bytes";
      break;
   }

   return os;
}

std::ostream &operator<<(std::ostream &os, const MDSPerfMetricLimit &limit) {
  return os << "[order_by=" << limit.order_by << ", max_count=" << limit.max_count << "]";
}

// 按查询声明的列顺序打包一组指标，输出长度由列数决定。
void MDSPerfMetricQuery::pack_counters(const PerformanceCounters &counters,
                                       bufferlist *bl) const {
  // 值迭代器只在取到真实槽位时前进。
  auto it = counters.begin();
  // 每个描述符写一对整数，多出的输入值不写入。
  for (auto &descriptor : performance_counter_descriptors) {
    // 输入提前耗尽时，后续每一列都需要占位。
    if (it == counters.end()) {
      // 将缺失值写成零对，接收端仍能按描述符依次解包。
      descriptor.pack_counter(PerformanceCounter(), bl);
    } else {
      // 让当前列描述符写出对应槽位并检查类型。
      descriptor.pack_counter(*it, bl);
      it++;
    }
  }
}

std::ostream &operator<<(std::ostream &os, const MDSPerfMetricQuery &query) {
  return os << "[key=" << query.key_descriptor << ", counter="
            << query.performance_counter_descriptors << "]";
}
