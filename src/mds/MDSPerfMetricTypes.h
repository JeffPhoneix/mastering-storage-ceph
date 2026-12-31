// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_PERF_METRIC_TYPES_H
#define CEPH_MDS_PERF_METRIC_TYPES_H

#include <ostream>
#include <shared_mutex>

#include "common/Formatter.h"
#include "include/cephfs/types.h" // for mds_rank_t
#include "include/container_ios.h"
#include "include/denc.h"
#include "include/utime.h"
#include "mdstypes.h"

// 聚合端按操作码决定是否保留该客户端与上报秩的关联。
enum UpdateType : uint32_t {
  // 零值表示刷新，清空一轮采样后默认仍保留会话。
  UPDATE_TYPE_REFRESH = 0,
  // 删除只针对消息所指的秩，同一客户端还可能连着其他秩。
  UPDATE_TYPE_REMOVE,
};

inline constexpr uint32_t l_mds_rank_perf_start = 40000;
inline constexpr uint32_t l_mds_rank_perf_cpu_usage = l_mds_rank_perf_start + 1;
inline constexpr uint32_t l_mds_rank_perf_open_requests = l_mds_rank_perf_start + 2;
inline constexpr uint32_t l_mds_rank_perf_last = l_mds_rank_perf_start + 3;

// 能力命中统计没有更新标志，聚合端每次刷新都读取这一对值。
struct CapHitMetric {
  // 客户端报告的能力命中次数。
  uint64_t hits = 0;
  // 与命中数配对的未命中次数。
  uint64_t misses = 0;

  // 首版格式按命中、未命中的顺序传送两个计数。
  DENC(CapHitMetric, v, p) {
    DENC_START(1, 1, p);
    denc(v.hits, p);
    denc(v.misses, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("hits", hits);
    f->dump_unsigned("misses", misses);
  }

  friend std::ostream& operator<<(std::ostream& os, const CapHitMetric &metric) {
    os << "{hits=" << metric.hits << ", misses=" << metric.misses << "}";
    return os;
  }
};

// 客户端读延迟的原始时间和用于计算分布的统计量分开传递。
struct ReadLatencyMetric {
  // 原始延迟按秒和纳秒分量传给查询方。
  utime_t lat;
  // 客户端计算的读延迟均值。
  utime_t mean;
  // 与样本数配对传递给标准差查询的平方和字段。
  uint64_t sq_sum;
  // 对应读延迟统计的样本数。
  uint64_t count;
  // 只有本轮收到读延迟载荷才置位，缺报时保留聚合端旧值。
  bool updated = false;

  // 保留首版时间字段，按版本追加有效标记和分布数据。
  DENC(ReadLatencyMetric, v, p) {
    DENC_START(3, 1, p);
    denc(v.lat, p);
    // 第二版才携带本轮是否更新的标志。
    if (struct_v >= 2)
      denc(v.updated, p);
    // 第三版开始同时携带均值、平方和与样本数。
    if (struct_v >= 3) {
      denc(v.mean, p);
      denc(v.sq_sum, p);
      denc(v.count, p);
    }
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_object("read_latency", lat);
    f->dump_object("avg_read_alatency", mean);
    f->dump_unsigned("sq_sum", sq_sum);
    f->dump_unsigned("count", count);
  }

  friend std::ostream& operator<<(std::ostream& os, const ReadLatencyMetric &metric) {
    os << "{latency=" << metric.lat << ", avg_latency=" << metric.mean
       << ", sq_sum=" << metric.sq_sum << ", count=" << metric.count << "}";
    return os;
  }
};

// 写延迟独立采样，读延迟更新不会使这组数据生效。
struct WriteLatencyMetric {
  // 写操作的原始延迟，查询时拆为秒与纳秒。
  utime_t lat;
  // 单独保存客户端上报的写延迟均值。
  utime_t mean;
  // 写延迟标准差查询使用的平方和字段。
  uint64_t sq_sum;
  // 与写延迟平方和对应的计数。
  uint64_t count;
  // 区分本轮未报告与实际报告零延迟。
  bool updated = false;

  // 写延迟沿用先时间、后标记、再统计量的兼容布局。
  DENC(WriteLatencyMetric, v, p) {
    DENC_START(3, 1, p);
    denc(v.lat, p);
    // 第一版只含原始时间，不消费标记字节。
    if (struct_v >= 2)
      denc(v.updated, p);
    // 旧于第三版时不读取写延迟分布。
    if (struct_v >= 3) {
      denc(v.mean, p);
      denc(v.sq_sum, p);
      denc(v.count, p);
    }
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_object("write_latency", lat);
    f->dump_object("avg_write_alatency", mean);
    f->dump_unsigned("sq_sum", sq_sum);
    f->dump_unsigned("count", count);
  }

  friend std::ostream& operator<<(std::ostream& os, const WriteLatencyMetric &metric) {
    os << "{latency=" << metric.lat << ", avg_latency=" << metric.mean
       << ", sq_sum=" << metric.sq_sum << ", count=" << metric.count  << "}";
    return os;
  }
};

// 元数据请求延迟单独传送，不与文件数据读写合并。
struct MetadataLatencyMetric {
  // 查询原始元数据延迟时使用的时间值。
  utime_t lat;
  // 供平均延迟查询使用的客户端均值。
  utime_t mean;
  // 元数据操作的平方和字段随样本数一同传递。
  uint64_t sq_sum;
  // 元数据延迟统计覆盖的样本数。
  uint64_t count;
  // 标识本批是否带有新的元数据延迟。
  bool updated = false;

  // 按结构自身版本读取扩展字段，与外围消息版本分开判断。
  DENC(MetadataLatencyMetric, v, p) {
    DENC_START(3, 1, p);
    denc(v.lat, p);
    // 从第二版开始区分缺报和零值。
    if (struct_v >= 2)
      denc(v.updated, p);
    // 第三版起才有平均值和标准差所需的数据。
    if (struct_v >= 3) {
      denc(v.mean, p);
      denc(v.sq_sum, p);
      denc(v.count, p);
    }
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_object("metadata_latency", lat);
    f->dump_object("avg_metadata_alatency", mean);
    f->dump_unsigned("sq_sum", sq_sum);
    f->dump_unsigned("count", count);
  }

  friend std::ostream& operator<<(std::ostream& os, const MetadataLatencyMetric &metric) {
    os << "{latency=" << metric.lat << ", avg_latency=" << metric.mean
       << ", sq_sum=" << metric.sq_sum << ", count=" << metric.count << "}";
    return os;
  }
};

// 客户端目录项租约统计只反映命中情况，不改变租约状态。
struct DentryLeaseHitMetric {
  // 在客户端命中目录项租约的次数。
  uint64_t hits = 0;
  // 与命中次数一起更新的未命中次数。
  uint64_t misses = 0;
  // 缺少本组载荷时聚合端跳过这两个计数。
  bool updated = false;

  // 首版租约格式已包含有效标记。
  DENC(DentryLeaseHitMetric, v, p) {
    DENC_START(1, 1, p);
    denc(v.hits, p);
    denc(v.misses, p);
    denc(v.updated, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("hits", hits);
    f->dump_unsigned("misses", misses);
  }

  friend std::ostream& operator<<(std::ostream& os, const DentryLeaseHitMetric &metric) {
    os << "{hits=" << metric.hits << ", misses=" << metric.misses << "}";
    return os;
  }
};

// 打开文件数和客户端报告的索引节点总数作为一组快照。
struct OpenedFilesMetric {
  // 该客户端报告的打开文件数。
  uint64_t opened_files = 0;
  // 同次采样报告的索引节点总数。
  uint64_t total_inodes = 0;
  // 两个计数共用一个更新标志。
  bool updated = false;

  // 文件数在前，节点总数和有效标记随后传输。
  DENC(OpenedFilesMetric, v, p) {
    DENC_START(1, 1, p);
    denc(v.opened_files, p);
    denc(v.total_inodes, p);
    denc(v.updated, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("opened_files", opened_files);
    f->dump_unsigned("total_inodes", total_inodes);
  }

  friend std::ostream& operator<<(std::ostream& os, const OpenedFilesMetric &metric) {
    os << "{opened_files=" << metric.opened_files  << ", total_inodes="
       << metric.total_inodes << "}";
    return os;
  }
};

// 客户端固定的索引节点能力数量独立于已打开文件数。
struct PinnedIcapsMetric {
  // 上报时固定的能力数量。
  uint64_t pinned_icaps = 0;
  // 与固定能力数一同采集的节点总量。
  uint64_t total_inodes = 0;
  // 仅在收到对应载荷后允许本组覆盖旧值。
  bool updated = false;

  // 将固定能力数与同批节点总量成对编码。
  DENC(PinnedIcapsMetric, v, p) {
    DENC_START(1, 1, p);
    denc(v.pinned_icaps, p);
    denc(v.total_inodes, p);
    denc(v.updated, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("pinned_icaps", pinned_icaps);
    f->dump_unsigned("total_inodes", total_inodes);
  }

  friend std::ostream& operator<<(std::ostream& os, const PinnedIcapsMetric &metric) {
    os << "{pinned_icaps=" << metric.pinned_icaps << ", total_inodes="
       << metric.total_inodes << "}";
    return os;
  }
};

// 打开节点数按节点统计，与打开文件数使用不同载荷。
struct OpenedInodesMetric {
  // 客户端当前打开的索引节点数。
  uint64_t opened_inodes = 0;
  // 客户端同时报告的全部索引节点数。
  uint64_t total_inodes = 0;
  // 标记这对节点计数是否来自本轮更新。
  bool updated = false;

  // 分别传送已打开数量和总量，供接收方区分。
  DENC(OpenedInodesMetric, v, p) {
    DENC_START(1, 1, p);
    denc(v.opened_inodes, p);
    denc(v.total_inodes, p);
    denc(v.updated, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("opened_inodes", opened_inodes);
    f->dump_unsigned("total_inodes", total_inodes);
  }

  friend std::ostream& operator<<(std::ostream& os, const OpenedInodesMetric &metric) {
    os << "{opened_inodes=" << metric.opened_inodes << ", total_inodes="
       << metric.total_inodes << "}";
    return os;
  }
};

// 读操作次数和总字节数共同描述读取规模。
struct ReadIoSizesMetric {
  // 由客户端累计的读取操作次数。
  uint64_t total_ops = 0;
  // 上述读取操作对应的总字节数。
  uint64_t total_size = 0;
  // 本轮缺报时不使用默认零值覆盖读统计。
  bool updated = false;

  // 读次数与字节数之后附带本组的有效标记。
  DENC(ReadIoSizesMetric, v, p) {
    DENC_START(1, 1, p);
    denc(v.total_ops, p);
    denc(v.total_size, p);
    denc(v.updated, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("total_ops", total_ops);
    f->dump_unsigned("total_size", total_size);
  }

  friend std::ostream& operator<<(std::ostream& os, const ReadIoSizesMetric &metric) {
    os << "{total_ops=" << metric.total_ops << ", total_size=" << metric.total_size <<"}";
    return os;
  }
};

// 写入规模单独统计，不从延迟样本数推算写入次数。
struct WriteIoSizesMetric {
  // 客户端报告的写操作总次数。
  uint64_t total_ops = 0;
  // 写操作累计传输的字节数。
  uint64_t total_size = 0;
  // 标记本批是否收到写入规模数据。
  bool updated = false;

  // 写入次数和字节数按固定顺序传递给聚合端。
  DENC(WriteIoSizesMetric, v, p) {
    DENC_START(1, 1, p);
    denc(v.total_ops, p);
    denc(v.total_size, p);
    denc(v.updated, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("total_ops", total_ops);
    f->dump_unsigned("total_size", total_size);
  }

  friend std::ostream& operator<<(std::ostream& os, const WriteIoSizesMetric &metric) {
    os << "{total_ops=" << metric.total_ops << ", total_size=" << metric.total_size <<"}";
    return os;
  }
};

WRITE_CLASS_DENC(CapHitMetric)
WRITE_CLASS_DENC(ReadLatencyMetric)
WRITE_CLASS_DENC(WriteLatencyMetric)
WRITE_CLASS_DENC(MetadataLatencyMetric)
WRITE_CLASS_DENC(DentryLeaseHitMetric)
WRITE_CLASS_DENC(OpenedFilesMetric)
WRITE_CLASS_DENC(PinnedIcapsMetric)
WRITE_CLASS_DENC(OpenedInodesMetric)
WRITE_CLASS_DENC(ReadIoSizesMetric)
WRITE_CLASS_DENC(WriteIoSizesMetric)
WRITE_CLASS_DENC(SubvolumeMetric)

// 每条秩间更新只带一份发送方负载快照。
struct RankPerfMetrics {
  // 各核使用率相加，一个满载核心计为一百。
  uint64_t cpu_usage_percent = 0;
  // 采样时操作跟踪器中的在途数量，关闭跟踪也会得到零。
  uint64_t open_requests = 0;

  // 首版按处理器使用率和在途数的顺序传递。
  DENC(RankPerfMetrics, v, p) {
    DENC_START(1, 1, p);
    denc(v.cpu_usage_percent, p);
    denc(v.open_requests, p);
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("cpu_usage_percent", cpu_usage_percent);
    f->dump_unsigned("open_requests", open_requests);
  }

  friend std::ostream& operator<<(std::ostream& os, const RankPerfMetrics &metric) {
    os << "{cpu_usage_percent=" << metric.cpu_usage_percent
       << ", open_requests=" << metric.open_requests << "}";
    return os;
  }
};
WRITE_CLASS_DENC(RankPerfMetrics)

// metrics that are forwarded to the MDS by client(s).
// 每个客户端实例独立维护本轮刷新数据或删除标记。
struct Metrics {
  // metrics
  // 能力统计随每次刷新一起覆盖。
  CapHitMetric cap_hit_metric;
  // 读延迟有独立的有效标志和样本数。
  ReadLatencyMetric read_latency_metric;
  // 写延迟可与读延迟分批到达。
  WriteLatencyMetric write_latency_metric;
  // 元数据操作单独维护延迟分布。
  MetadataLatencyMetric metadata_latency_metric;
  // 目录项租约命中数与能力命中数分开上报。
  DentryLeaseHitMetric dentry_lease_metric;
  // 文件打开数量及其对应的节点总量。
  OpenedFilesMetric opened_files_metric;
  // 固定能力快照仅在该组更新时生效。
  PinnedIcapsMetric pinned_icaps_metric;
  // 已打开节点数与文件打开数不共用计数。
  OpenedInodesMetric opened_inodes_metric;
  // 读操作总数和读字节数成对更新。
  ReadIoSizesMetric read_io_sizes_metric;
  // 写操作总数和写字节数成对更新。
  WriteIoSizesMetric write_io_sizes_metric;

  // metric update type
  // 接收方先按此字段选择刷新或删除，删除时无需应用各项数值。
  uint32_t update_type = UpdateType::UPDATE_TYPE_REFRESH;

  // 兼容旧端时保留操作码、能力和三种延迟组成的首版前缀。
  DENC(Metrics, v, p) {
    DENC_START(4, 1, p);
    denc(v.update_type, p);
    denc(v.cap_hit_metric, p);
    denc(v.read_latency_metric, p);
    denc(v.write_latency_metric, p);
    denc(v.metadata_latency_metric, p);
    // 第二版追加目录项租约统计。
    if (struct_v >= 2) {
      denc(v.dentry_lease_metric, p);
    }
    // 第三版加入文件、能力固定和节点打开三组快照。
    if (struct_v >= 3) {
      denc(v.opened_files_metric, p);
      denc(v.pinned_icaps_metric, p);
      denc(v.opened_inodes_metric, p);
    }
    // 第四版再追加读写规模，旧版数据到此无需继续读取。
    if (struct_v >= 4) {
      denc(v.read_io_sizes_metric, p);
      denc(v.write_io_sizes_metric, p);
    }
    DENC_FINISH(p);
  }

  void dump(Formatter *f) const {
    f->dump_int("update_type", static_cast<uint32_t>(update_type));
    f->dump_object("cap_hit_metric", cap_hit_metric);
    f->dump_object("read_latency_metric", read_latency_metric);
    f->dump_object("write_latency_metric", write_latency_metric);
    f->dump_object("metadata_latency_metric", metadata_latency_metric);
    f->dump_object("dentry_lease_metric", dentry_lease_metric);
    f->dump_object("opened_files_metric", opened_files_metric);
    f->dump_object("pinned_icaps_metric", pinned_icaps_metric);
    f->dump_object("opened_inodes_metric", opened_inodes_metric);
    f->dump_object("read_io_sizes_metric", read_io_sizes_metric);
    f->dump_object("write_io_sizes_metric", write_io_sizes_metric);
  }

  friend std::ostream& operator<<(std::ostream& os, const Metrics& metrics) {
    os << "[update_type=" << metrics.update_type << ", metrics={"
       << "cap_hit_metric=" << metrics.cap_hit_metric
       << ", read_latency=" << metrics.read_latency_metric
       << ", write_latency=" << metrics.write_latency_metric
       << ", metadata_latency=" << metrics.metadata_latency_metric
       << ", dentry_lease=" << metrics.dentry_lease_metric
       << ", opened_files_metric=" << metrics.opened_files_metric
       << ", pinned_icaps_metric=" << metrics.pinned_icaps_metric
       << ", opened_inodes_metric=" << metrics.opened_inodes_metric
       << ", read_io_sizes_metric=" << metrics.read_io_sizes_metric
       << ", write_io_sizes_metric=" << metrics.write_io_sizes_metric
       << "}]";
    return os;
  }
};
WRITE_CLASS_DENC(Metrics)

// 从一个秩发往零号秩的一批更新，同时回送探测序号。
struct metrics_message_t {
  // 回显最近收到的探测序号，尚未收到探测时为零。
  version_t seq = 0;
  // 发送秩与序号共同确定聚合端要查找的探测记录。
  mds_rank_t rank = MDS_RANK_NONE;
  // 按客户端实例区分同一秩上的多个会话来源。
  std::map<entity_inst_t, Metrics> client_metrics_map;
  // 每个路径在发送端先汇总为一项子卷样本。
  std::vector<SubvolumeMetric> subvolume_metrics;
  // 独立携带秩负载，即使客户端列表为空也能更新。
  RankPerfMetrics rank_metrics;

  // 默认构造供逐项填充或从消息解码。
  metrics_message_t() {
  }
  // 已知探测序号和来源秩时可先设置消息头。
  metrics_message_t(version_t seq, mds_rank_t rank)
    : seq(seq), rank(rank) {
  }

  // 按第三版输出，保留首版可读的序号、来源秩和客户端表。
  void encode(bufferlist &bl, uint64_t features) const {
    using ceph::encode;
    ENCODE_START(3, 1, bl);
    encode(seq, bl);
    encode(rank, bl);
    // 将连接特性传给含客户端地址的映射编码器。
    encode(client_metrics_map, bl, features);
    encode(subvolume_metrics, bl);
    encode(rank_metrics, bl);
    ENCODE_FINISH(bl);
  }

  // 从消息版本判断是否还有子卷与秩级扩展数据。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(3, iter);
    decode(seq, iter);
    decode(rank, iter);
    decode(client_metrics_map, iter);
    // 第二版起才附带子卷列表。
    if (struct_v >= 2) {
      decode(subvolume_metrics, iter);
    }
    // 第三版才有发送秩的负载快照。
    if (struct_v >= 3) {
      decode(rank_metrics, iter);
    } else {
      // 旧消息缺少负载字段时显式清空，避免沿用旧快照。
      rank_metrics = {};
    }
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_unsigned("seq", seq);
    f->dump_int("rank", rank);
    for (auto &[client, metrics] : client_metrics_map) {
      f->dump_object("client", client);
      f->dump_object("metrics", metrics);
    }
    f->dump_object("rank_metrics", rank_metrics);
    f->open_array_section("subvolume_metrics");
    for (const auto &metric : subvolume_metrics) {
      f->open_object_section("metric");
      metric.dump(f);
      f->close_section();
    }
    f->close_section();
  }

    friend std::ostream& operator<<(std::ostream& os, const metrics_message_t &m) {
      os << "[sequence=" << m.seq << ", rank=" << m.rank
         << ", client_metrics=" << m.client_metrics_map
         << ", subvolume_metrics=" << m.subvolume_metrics;
      os << ", rank_metrics=" << m.rank_metrics;
      os << "]";
      return os;
    }
};

WRITE_CLASS_ENCODER_FEATURES(metrics_message_t)

#endif // CEPH_MDS_PERF_METRIC_TYPES_H
