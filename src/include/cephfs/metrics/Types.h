// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_INCLUDE_CEPHFS_METRICS_TYPES_H
#define CEPH_INCLUDE_CEPHFS_METRICS_TYPES_H

#include <string>
#include <variant>

#include "common/Formatter.h"
#include "include/buffer_fwd.h"
#include "include/encoding.h"
#include "include/int_types.h"
#include "include/stringify.h"
#include "include/utime.h"
#include "include/fs_types.h"

namespace ceph { class Formatter; }

// 这些编号既是会话指标位图的下标，也是消息中的类型码，调整顺序会改变已有编号。
enum ClientMetricType {
  // 上报客户端对能力缓存的命中和未命中次数。
  CLIENT_METRIC_TYPE_CAP_INFO,
  // 读耗时及其扩展统计共用这个类型码。
  CLIENT_METRIC_TYPE_READ_LATENCY,
  // 写耗时按独立的写请求样本集统计。
  CLIENT_METRIC_TYPE_WRITE_LATENCY,
  // 元数据耗时取自客户端的元数据请求计时。
  CLIENT_METRIC_TYPE_METADATA_LATENCY,
  // 目录项租约命中与能力命中分开记账。
  CLIENT_METRIC_TYPE_DENTRY_LEASE,
  // 按打开引用计数，同一文件可贡献多次。
  CLIENT_METRIC_TYPE_OPENED_FILES,
  // 标识客户端固定的 inode 能力数量。
  CLIENT_METRIC_TYPE_PINNED_ICAPS,
  // 按 inode 和打开模式统计仍有引用的组合。
  CLIENT_METRIC_TYPE_OPENED_INODES,
  // 读操作数和累计读字节数成对上报。
  CLIENT_METRIC_TYPE_READ_IO_SIZES,
  // 写操作数和累计写字节数成对上报。
  CLIENT_METRIC_TYPE_WRITE_IO_SIZES,
  // 以下六个位用于声明延迟统计能力，解码器没有为它们单设载荷。
  CLIENT_METRIC_TYPE_AVG_READ_LATENCY,
  // 读延迟的离散程度由读载荷中的平方偏差和与样本数描述。
  CLIENT_METRIC_TYPE_STDEV_READ_LATENCY,
  // 写延迟均值随第二版写延迟载荷发送。
  CLIENT_METRIC_TYPE_AVG_WRITE_LATENCY,
  // 写延迟标准差所需的统计量也随写延迟发送。
  CLIENT_METRIC_TYPE_STDEV_WRITE_LATENCY,
  // 元数据均值取自元数据请求样本。
  CLIENT_METRIC_TYPE_AVG_METADATA_LATENCY,
  // 元数据标准差使用同一组请求的统计量。
  CLIENT_METRIC_TYPE_STDEV_METADATA_LATENCY,
  // 一条子卷指标可携带多个子卷的读写汇总。
  CLIENT_METRIC_TYPE_SUBVOLUME_METRICS,
};
inline std::ostream &operator<<(std::ostream &os, const ClientMetricType &type) {
  switch(type) {
  case ClientMetricType::CLIENT_METRIC_TYPE_CAP_INFO:
    os << "CAP_INFO";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_READ_LATENCY:
    os << "READ_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_WRITE_LATENCY:
    os << "WRITE_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_METADATA_LATENCY:
    os << "METADATA_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_DENTRY_LEASE:
    os << "DENTRY_LEASE";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_OPENED_FILES:
    os << "OPENED_FILES";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_PINNED_ICAPS:
    os << "PINNED_ICAPS";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_OPENED_INODES:
    os << "OPENED_INODES";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_READ_IO_SIZES:
    os << "READ_IO_SIZES";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_WRITE_IO_SIZES:
    os << "WRITE_IO_SIZES";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_AVG_READ_LATENCY:
    os << "AVG_READ_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_STDEV_READ_LATENCY:
    os << "STDEV_READ_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_AVG_WRITE_LATENCY:
    os << "AVG_WRITE_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_STDEV_WRITE_LATENCY:
    os << "STDEV_WRITE_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_AVG_METADATA_LATENCY:
    os << "AVG_METADATA_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_STDEV_METADATA_LATENCY:
    os << "STDEV_METADATA_LATENCY";
    break;
  case ClientMetricType::CLIENT_METRIC_TYPE_SUBVOLUME_METRICS:
    os << "SUBVOLUME_METRICS";
    break;
  default:
    os << "(UNKNOWN:" << static_cast<std::underlying_type<ClientMetricType>::type>(type) << ")";
    break;
  }

  return os;
}

// 每种载荷自行绑定协议编号，外层编码时无需依赖变体的排列顺序。
struct ClientMetricPayloadBase {
  // 具体类型传入固定编号，未知载荷则可沿用收到的编号。
  ClientMetricPayloadBase(ClientMetricType type) : metric_type(type) {}

  // 供编码访问器在正文之前写出类型码。
  ClientMetricType get_type() const {
    return metric_type;
  }

  void print_type(std::ostream *out) const {
    *out << metric_type;
  }

  private:
    // 编号保存在载荷内，具体正文无需再编码一次。
    ClientMetricType metric_type;
};

// 记录能力缓存的使用情况，接收此项不会向客户端授予能力。
struct CapInfoPayload : public ClientMetricPayloadBase {
  // 客户端累计记下的能力命中次数。
  uint64_t cap_hits = 0;
  // 与命中次数一起传输，接收端可以自行计算命中率。
  uint64_t cap_misses = 0;
  // 用户态客户端目前固定传零，不能据此断定客户端未持有能力。
  uint64_t nr_caps = 0;

  // 解码前先绑定能力指标类型并将三个计数置零。
  CapInfoPayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_CAP_INFO) { }
  // 发送端传入同一次采集得到的命中、未命中和能力数量。
  CapInfoPayload(uint64_t cap_hits, uint64_t cap_misses, uint64_t nr_caps)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_CAP_INFO),
    cap_hits(cap_hits), cap_misses(cap_misses), nr_caps(nr_caps) {
  }

  // 将能力统计写入带版本和正文长度的独立记录。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    // 第一版要求接收方至少能读取第一版布局。
    ENCODE_START(1, 1, bl);
    // 先写两个累计次数，最后保留能力数量字段。
    encode(cap_hits, bl);
    encode(cap_misses, bl);
    encode(nr_caps, bl);
    // 回填正文长度，供解码端定位下一条指标。
    ENCODE_FINISH(bl);
  }

  // 从类型码之后读取能力统计，覆盖原有计数。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    // 最低兼容版本过高或声明长度超过剩余数据时抛出格式异常。
    DECODE_START(1, iter);
    // 按发送顺序恢复命中、未命中和能力数量，三者宽度相同。
    decode(cap_hits, iter);
    decode(cap_misses, iter);
    decode(nr_caps, iter);
    // 越过声明边界会报错，未读的兼容扩展则跳到记录末尾。
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("cap_hits", cap_hits);
    f->dump_int("cap_misses", cap_misses);
    f->dump_int("num_caps", nr_caps);
  }

  void print(std::ostream *out) const {
    *out << "cap_hits: " << cap_hits << " "
	 << "cap_misses: " << cap_misses << " "
	 << "num_caps: " << nr_caps;
  }
};

// 将读耗时累计值和计算读延迟分布所需的统计量放在同一条记录中。
struct ReadLatencyPayload : public ClientMetricPayloadBase {
  // 客户端从读计时器取出的累计耗时，以秒和纳秒表示。
  utime_t lat;
  // 按读请求数递推得到的单次平均耗时。
  utime_t mean;
  // 以纳秒为样本单位累计相对均值的平方偏差，量纲为纳秒平方。
  uint64_t sq_sum;  // sum of squares
  // 参与延迟统计的读请求数，和读大小统计分别记账。
  uint64_t count;   // IO count

  // 默认构造只绑定读类型，两个整数成员没有初值。
  ReadLatencyPayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_READ_LATENCY) { }
  // 发送端从读计时器和读请求计数器取得这四项。
  ReadLatencyPayload(utime_t lat, utime_t mean, uint64_t sq_sum, uint64_t count)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_READ_LATENCY),
      lat(lat),
      mean(mean),
      sq_sum(sq_sum),
      count(count) {
  }

  // 保留第一版的累计耗时前缀，把新增统计量追加在末尾。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    // 第二版仍允许第一版读者读取前缀并跳过余下正文。
    ENCODE_START(2, 1, bl);
    encode(lat, bl);
    // 均值之后依次写入平方偏差和及样本数。
    encode(mean, bl);
    encode(sq_sum, bl);
    encode(count, bl);
    ENCODE_FINISH(bl);
  }

  // 按收到的正文版本决定是否读取扩展统计。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(2, iter);
    // 第一版也包含这个累计读耗时。
    decode(lat, iter);
    // 第一版在此跳过三个字段，尤其不会给平方偏差和与次数补零。
    if (struct_v >= 2) {
      decode(mean, iter);
      decode(sq_sum, iter);
      decode(count, iter);
    }
    // 利用记录长度跳过本版本不认识的尾部字段。
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("latency", lat);
    f->dump_int("avg_latency", mean);
    f->dump_unsigned("sq_sum", sq_sum);
    f->dump_unsigned("count", count);
  }

  void print(std::ostream *out) const {
    *out << "latency: " << lat << ", avg_latency: " << mean
         << ", sq_sum: " << sq_sum << ", count=" << count;
  }
};

// 写延迟单独采样，接收端据此刷新该客户端的写延迟统计。
struct WriteLatencyPayload : public ClientMetricPayloadBase {
  // 写计时器累加的耗时，按秒和纳秒保存。
  utime_t lat;
  // 客户端逐次更新的平均写耗时。
  utime_t mean;
  // 按纳秒计算的写延迟平方偏差和，尚未开方。
  uint64_t sq_sum;  // sum of squares
  // 计算写延迟均值时采用的写请求数。
  uint64_t count;   // IO count

  // 为解码选择写类型，平方偏差和与请求数未显式初始化。
  WriteLatencyPayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_WRITE_LATENCY) { }
  // 将写计时器的累计值与同方向的分布统计一起保存。
  WriteLatencyPayload(utime_t lat, utime_t mean, uint64_t sq_sum, uint64_t count)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_WRITE_LATENCY),
      lat(lat),
      mean(mean),
      sq_sum(sq_sum),
      count(count){
  }

  // 将写延迟编码为保留第一版前缀的第二版记录。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(2, 1, bl);
    // 先写旧读者认识的累计耗时，再写均值、平方偏差和与次数。
    encode(lat, bl);
    encode(mean, bl);
    encode(sq_sum, bl);
    encode(count, bl);
    ENCODE_FINISH(bl);
  }

  // 读取写耗时并按版本恢复可用的分布统计。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(2, iter);
    // 累计写耗时是两个版本共有的字段。
    decode(lat, iter);
    // 只有第二版及以上才从正文取出后三项，旧版不会重置它们。
    if (struct_v >= 2) {
      decode(mean, iter);
      decode(sq_sum, iter);
      decode(count, iter);
    }
    // 按声明长度对齐下一条记录，避免把扩展内容当作类型码。
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("latency", lat);
    f->dump_int("avg_latency", mean);
    f->dump_unsigned("sq_sum", sq_sum);
    f->dump_unsigned("count", count);
  }

  void print(std::ostream *out) const {
    *out << "latency: " << lat << ", avg_latency: " << mean
         << ", sq_sum: " << sq_sum << ", count=" << count;
  }
};

// 客户端按元数据请求计时，独立于文件数据的读写延迟。
struct MetadataLatencyPayload : public ClientMetricPayloadBase {
  // 元数据计时器中累计的秒和纳秒。
  utime_t lat;
  // 由客户端按元数据请求数更新的平均耗时。
  utime_t mean;
  // 由纳秒样本递推得到的平方偏差和，单位为纳秒平方。
  uint64_t sq_sum;  // sum of squares
  // 元数据延迟样本数，供接收方解释累计统计。
  uint64_t count;   // IO count

  // 解码前确定元数据类型，两个整数统计量仍待填入。
  MetadataLatencyPayload()
  : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_METADATA_LATENCY) { }
  // 将元数据请求的累计耗时与分布统计封装在一起。
  MetadataLatencyPayload(utime_t lat, utime_t mean, uint64_t sq_sum, uint64_t count)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_METADATA_LATENCY),
      lat(lat),
      mean(mean),
      sq_sum(sq_sum),
      count(count) {
  }

  // 第二版沿用第一版元数据耗时的起始位置。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(2, 1, bl);
    // 累计耗时之后的均值、平方偏差和与次数构成扩展部分。
    encode(lat, bl);
    encode(mean, bl);
    encode(sq_sum, bl);
    encode(count, bl);
    ENCODE_FINISH(bl);
  }

  // 先读共有的元数据耗时，再按版本读取统计量。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(2, iter);
    decode(lat, iter);
    // 对第一版正文只消耗累计耗时，缺少的整数统计量没有默认零值。
    if (struct_v >= 2) {
      decode(mean, iter);
      decode(sq_sum, iter);
      decode(count, iter);
    }
    // 跳过可能追加的兼容字段，保留下一条指标的起点。
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("latency", lat);
    f->dump_int("avg_latency", mean);
    f->dump_unsigned("sq_sum", sq_sum);
    f->dump_unsigned("count", count);
  }

  void print(std::ostream *out) const {
    *out << "latency: " << lat << ", avg_latency: " << mean
         << ", sq_sum: " << sq_sum << ", count=" << count;
  }
};

// 汇总目录项租约查找结果，客户端同时附带目录项数。
struct DentryLeasePayload : public ClientMetricPayloadBase {
  // 客户端累计的租约命中次数。
  uint64_t dlease_hits = 0;
  // 未命中次数独立累加，发送时尚未折算为比例。
  uint64_t dlease_misses = 0;
  // 取自客户端目录项计数，接收端刷新命中统计时只用前两项。
  uint64_t nr_dentries = 0;

  // 解码目标初始为三个零计数并带有租约类型码。
  DentryLeasePayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_DENTRY_LEASE) { }
  // 直接接收客户端租约统计快照，保留原始次数。
  DentryLeasePayload(uint64_t dlease_hits, uint64_t dlease_misses, uint64_t nr_dentries)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_DENTRY_LEASE),
    dlease_hits(dlease_hits), dlease_misses(dlease_misses), nr_dentries(nr_dentries) { }

  // 以第一版布局发送两个查找计数和目录项数量。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(1, 1, bl);
    // 目录项数排在命中和未命中之后，不能用作两者之和。
    encode(dlease_hits, bl);
    encode(dlease_misses, bl);
    encode(nr_dentries, bl);
    ENCODE_FINISH(bl);
  }

  // 从租约记录中恢复全部三项，即使接收方只使用前两项。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(1, iter);
    // 先还原查找结果，再消耗末尾的目录项计数。
    decode(dlease_hits, iter);
    decode(dlease_misses, iter);
    decode(nr_dentries, iter);
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("dlease_hits", dlease_hits);
    f->dump_int("dlease_misses", dlease_misses);
    f->dump_int("num_dentries", nr_dentries);
  }

  void print(std::ostream *out) const {
    *out << "dlease_hits: " << dlease_hits << " "
	 << "dlease_misses: " << dlease_misses << " "
	 << "num_dentries: " << nr_dentries;
  }
};

// 同时报告打开引用数和客户端所跟踪的 inode 数。
struct OpenedFilesPayload : public ClientMetricPayloadBase {
  // 每次取得打开引用都会增加，释放引用时减少。
  uint64_t opened_files = 0;
  // 采集时客户端 inode 映射表的大小，包含没有打开引用的项。
  uint64_t total_inodes = 0;

  // 为接收打开文件统计准备零值快照。
  OpenedFilesPayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_OPENED_FILES) { }
  // 保留两个不同口径的数量，打开引用数可以大于 inode 数。
  OpenedFilesPayload(uint64_t opened_files, uint64_t total_inodes)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_OPENED_FILES),
    opened_files(opened_files), total_inodes(total_inodes) { }

  // 发送打开引用数在前、映射表大小在后的第一版记录。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(1, 1, bl);
    encode(opened_files, bl);
    encode(total_inodes, bl);
    ENCODE_FINISH(bl);
  }

  // 按相同顺序恢复两项当前值，供接收方覆盖上次快照。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(1, iter);
    decode(opened_files, iter);
    decode(total_inodes, iter);
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("opened_files", opened_files);
    f->dump_int("total_inodes", total_inodes);
  }

  void print(std::ostream *out) const {
    *out << "opened_files: " << opened_files << " "
	 << "total_inodes: " << total_inodes;
  }
};

// 记录客户端固定的 inode 能力数以及同期 inode 表规模。
struct PinnedIcapsPayload : public ClientMetricPayloadBase {
  // 能力的增减由客户端维护，与能力查找命中次数无关。
  uint64_t pinned_icaps = 0;
  // 取自客户端 inode 映射表，计量单位是 inode。
  uint64_t total_inodes = 0;

  // 接收时先选择固定能力类型并清零数量。
  PinnedIcapsPayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_PINNED_ICAPS) { }
  // 采集端将固定能力数与当时的 inode 总数配对。
  PinnedIcapsPayload(uint64_t pinned_icaps, uint64_t total_inodes)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_PINNED_ICAPS),
    pinned_icaps(pinned_icaps), total_inodes(total_inodes) { }

  // 第一版正文先存能力数量，再存 inode 数量。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(1, 1, bl);
    encode(pinned_icaps, bl);
    encode(total_inodes, bl);
    ENCODE_FINISH(bl);
  }

  // 依次读出两种数量，接收端据此刷新固定能力统计。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(1, iter);
    decode(pinned_icaps, iter);
    decode(total_inodes, iter);
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("pinned_icaps", pinned_icaps);
    f->dump_int("total_inodes", total_inodes);
  }

  void print(std::ostream *out) const {
    *out << "pinned_icaps: " << pinned_icaps << " "
	 << "total_inodes: " << total_inodes;
  }
};

// 记录有打开引用的 inode 与模式组合，并附带客户端 inode 表大小。
struct OpenedInodesPayload : public ClientMetricPayloadBase {
  // 同一 inode 的两种模式分别从零变为有引用时会计两次。
  uint64_t opened_inodes = 0;
  // 对照值按 inode 映射表条目计数，不按打开模式展开。
  uint64_t total_inodes = 0;

  // 初始化接收端的打开 inode 快照。
  OpenedInodesPayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_OPENED_INODES) { }
  // 保留客户端按模式统计的打开数和按表项统计的总数。
  OpenedInodesPayload(uint64_t opened_inodes, uint64_t total_inodes)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_OPENED_INODES),
    opened_inodes(opened_inodes), total_inodes(total_inodes) { }

  // 第一版先编码有引用的组合数，再编码映射表大小。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(1, 1, bl);
    encode(opened_inodes, bl);
    encode(total_inodes, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复这两项快照，接收时不再合并不同打开模式。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(1, iter);
    decode(opened_inodes, iter);
    decode(total_inodes, iter);
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("opened_inodes", opened_inodes);
    f->dump_int("total_inodes", total_inodes);
  }

  void print(std::ostream *out) const {
    *out << "opened_inodes: " << opened_inodes << " "
	 << "total_inodes: " << total_inodes;
  }
};

// 客户端按读大小记账次数和字节总量上报，接收端无需逐次接收样本。
struct ReadIoSizesPayload : public ClientMetricPayloadBase {
  // 每次更新读大小时增加一次，即使本次字节数为零。
  uint64_t total_ops = 0;
  // 累加传给读大小统计的字节数。
  uint64_t total_size = 0;

  // 解码前将读次数和字节数置零。
  ReadIoSizesPayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_READ_IO_SIZES) { }
  // 发送时保留累计值，不在这里除以读次数。
  ReadIoSizesPayload(uint64_t total_ops, uint64_t total_size)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_READ_IO_SIZES),
    total_ops(total_ops), total_size(total_size) {  }

  // 第一版正文将读次数放在总字节数之前。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(1, 1, bl);
    encode(total_ops, bl);
    encode(total_size, bl);
    ENCODE_FINISH(bl);
  }

  // 按次数、字节数的顺序读取客户端的累计读统计。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(1, iter);
    decode(total_ops, iter);
    decode(total_size, iter);
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("total_ops", total_ops);
    f->dump_int("total_size", total_size);
  }

  void print(std::ostream *out) const {
    *out << "total_ops: " << total_ops << " total_size: " << total_size;
  }
};

// 写大小统计单独累计，和子卷采样使用不同的计数器。
struct WriteIoSizesPayload : public ClientMetricPayloadBase {
  // 每次更新写大小统计时增加一次。
  uint64_t total_ops = 0;
  // 客户端传给写大小统计的累计字节数。
  uint64_t total_size = 0;

  // 为写大小记录建立零值解码目标。
  WriteIoSizesPayload()
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_WRITE_IO_SIZES) { }
  // 用客户端的写次数和总字节数构造上报快照。
  WriteIoSizesPayload(uint64_t total_ops, uint64_t total_size)
    : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_WRITE_IO_SIZES),
    total_ops(total_ops), total_size(total_size) {
  }

  // 第一版写大小正文依次保存操作数与总字节数。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(1, 1, bl);
    encode(total_ops, bl);
    encode(total_size, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复写大小的两个累计量，供接收方替换旧值。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(1, iter);
    decode(total_ops, iter);
    decode(total_size, iter);
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->dump_int("total_ops", total_ops);
    f->dump_int("total_size", total_size);
  }

  void print(std::ostream *out) const {
    *out << "total_ops: " << total_ops << " total_size: " << total_size;
  }
};

// 为没有匹配解码分支的类型保留编号，接收端可忽略这条更新。
struct UnknownPayload : public ClientMetricPayloadBase {
  // 默认消息以负一转换出的类型码占位，尚无可发送的指标正文。
  UnknownPayload()
    : ClientMetricPayloadBase(static_cast<ClientMetricType>(-1)) { }
  // 未识别的输入沿用原编号，便于区分不同的未知类型。
  UnknownPayload(ClientMetricType metric_type)
    : ClientMetricPayloadBase(metric_type) { }

  // 此处不保存也不重放未知正文，不能用它无损转发原消息。
  void encode(bufferlist &bl) const {
  }

  // 借助标准版本头定位未知记录的结束位置。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    // 仍须校验最低兼容版本和正文长度，格式错误会向上传播。
    DECODE_START(254, iter);
    // 这里按缓冲区起点绝对定位到长度值，尚未计入正文的起始偏移。
    iter.seek(struct_len);
    // 收尾按先前算出的正文结束偏移补足距离，才到达下一条记录。
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
  }

  void print(std::ostream *out) const {
  }
};

/**
 * @brief Struct to hold single IO metric
 * To save the memory for clients with high number of subvolumes, the layout is as following:
 * 64 bits of data:
 *  MSB - read or write (0/1)
 *  32 bits for latency, in microsecs
 *  31 bits for payload size, bytes
 */
// 单次读写只在客户端以压缩样本参与累加，发送给 MDS 的是子卷汇总。
struct SimpleIOMetric {
    // 一个整数保存方向、耗时和字节数，三个字段各占互不重叠的位。
    uint64_t packed_data;

    // is_write flag (1 bit) - MSB
    // 方向只需一位，置位代表写，清零代表读。
    static constexpr uint64_t OP_TYPE_BITS = 1;
    // 从总位宽扣除方向位宽得到最高位的位置。
    static constexpr uint64_t OP_TYPE_SHIFT = 64 - OP_TYPE_BITS; // 63
    // 单独测试最高位就能选择读或写的累计量。
    static constexpr uint64_t OP_TYPE_MASK = 1ULL << OP_TYPE_SHIFT; // 0x8000000000000000ULL

    // latency in microseconds (32 bits)
    // directly after is_write bit
    // 耗时字段最多容纳一个无符号三十二位微秒值。
    static constexpr uint64_t LATENCY_BITS = 32;
    // 从方向位向低位留出耗时字段，余下低位交给字节数。
    static constexpr uint64_t LATENCY_SHIFT = OP_TYPE_SHIFT - LATENCY_BITS; // 63 - 32 = 31
    // 掩码覆盖中间三十二位，提取耗时时排除方向和大小。
    static constexpr uint64_t LATENCY_MASK = ((1ULL << LATENCY_BITS) - 1) << LATENCY_SHIFT;

    // payload size (31 bits)
    // Placed directly after latency, occupying the lowest 31 bits
    // 剩余三十一位存储单次传输的字节数。
    static constexpr uint64_t PAYLOAD_SIZE_BITS = 31;
    // 字节数从最低位开始，无需额外移位。
    static constexpr uint64_t PAYLOAD_SIZE_SHIFT = 0; // Starts from the LSB (bit 0)
    // 仅保留低三十一位，避免读出耗时位。
    static constexpr uint64_t PAYLOAD_SIZE_MASK = (1ULL << PAYLOAD_SIZE_BITS) - 1;

    // 耗时上限由未移位的字段宽度决定。
    static constexpr uint32_t MAX_LATENCY_US = (1ULL << LATENCY_BITS) - 1; // 2^32 - 1 microseconds
    // 超过此字节数的样本按上限计入汇总。
    static constexpr uint32_t MAX_PAYLOAD_SIZE = (1ULL << PAYLOAD_SIZE_BITS) - 1; // 2^31 - 1 bytes

    // 从全零位图开始，把一次操作的方向、耗时和大小打包。
    SimpleIOMetric(bool is_write, utime_t latency, uint32_t payload_size) : packed_data(0) {
      // 读操作沿用初始零位，只有写操作才设置最高位。
      if (is_write) {
        packed_data |= OP_TYPE_MASK;
      }

      // usec() 只取纳秒分量除以一千，整秒部分不会进入样本。
      uint64_t current_latency_usec = latency.usec();

      // if less than 1 microsecond - set to 1 microsecond
      // 微秒分量为零时按一微秒累计，恰好一整秒也走此分支。
      if (current_latency_usec == 0) {
        current_latency_usec = 1;
      }

      // handle overflow
      // 写入前检查字段上限，规范化时间的秒内微秒分量达不到该上限。
      if (current_latency_usec > MAX_LATENCY_US) {
        current_latency_usec = MAX_LATENCY_US; // Truncate if too large
      }
      // 把微秒数放到中间位，保留已写入的方向。
      packed_data |= (current_latency_usec << LATENCY_SHIFT) & LATENCY_MASK;


      // payload_size (31 bits)
      // 大小超限时取最大可表示值，避免直接截低位使大请求变小。
      if (payload_size > MAX_PAYLOAD_SIZE) {
        payload_size = MAX_PAYLOAD_SIZE; // Truncate if too large
      }
      // 将限幅后的字节数并入低位，不改变方向和耗时。
      packed_data |= (static_cast<uint64_t>(payload_size) << PAYLOAD_SIZE_SHIFT) & PAYLOAD_SIZE_MASK;
    }

    // 默认空样本全为零，未经过有参构造的一微秒下限处理。
    SimpleIOMetric() : packed_data(0) {}

    // 仅根据最高位选择写统计，大小和耗时不影响方向。
    bool is_write() const {
      return (packed_data & OP_TYPE_MASK) != 0;
    }

    // 屏蔽首尾两段再右移，返回打包后保留的微秒值。
    uint32_t get_latency_us() const {
      return static_cast<uint32_t>((packed_data & LATENCY_MASK) >> LATENCY_SHIFT);
    }

    // 读取低位字节数，无法还原超过上限的部分。
    uint32_t get_payload_size() const {
      return static_cast<uint32_t>((packed_data & PAYLOAD_SIZE_MASK) >> PAYLOAD_SIZE_SHIFT);
    }

    // --- Dump method ---
    void dump(Formatter *f) const {
      f->dump_string("op", is_write() ? "w" : "r");
      f->dump_unsigned("lat_us", get_latency_us());
      f->dump_unsigned("size", get_payload_size());
    }
};

/**
 * brief holds result of the SimpleIOMetrics aggregation, for each subvolume, on the client
 * the aggregation occurs just before sending metrics to the MDS
 */
// 客户端在样本到达时累加，发送前再按子卷取出这一批汇总。
struct AggregatedIOMetrics {
    // 跟踪器导出时从映射键填入子卷 inode 号，供 MDS 解析路径。
    inodeno_t subvolume_id = 0;
    // 本批计入该子卷的读样本数。
    uint32_t read_count = 0;
    // 写样本独立计数，计算平均写延迟时只用这一项。
    uint32_t write_count = 0;
    // 累加每个读样本经限幅后的字节数。
    uint64_t read_bytes = 0;
    // 累加每个写样本实际编码的字节数。
    uint64_t write_bytes = 0;
    // 所有读样本的微秒值之和，可能与采集窗口时长不同。
    uint64_t read_latency_us = 0;
    // 写耗时也按样本求和，并发操作的重叠时间会重复计入。
    uint64_t write_latency_us = 0;
    // 客户端初值为零，MDS 按路径保存副本时填入单调时钟毫秒数。
    uint64_t time_stamp = 0; // set on MDS

    // 跟踪器持有指标写锁并找到文件所属子卷后，向对应条目累加一次。
    void add(const SimpleIOMetric& m) {
      // 两个方向均使用已压缩的微秒值，不再访问原始时间。
      auto lat = m.get_latency_us();
      // 方向位只选择一组计数器，避免同一操作同时计入读写。
      if (m.is_write()) {
        // 写次数增加一次，并把该样本的字节数和耗时加到写总量。
        ++write_count;
        write_bytes += m.get_payload_size();
        write_latency_us += lat;
      } else {
        // 读样本只影响读次数、读字节数和读耗时。
        ++read_count;
        read_bytes += m.get_payload_size();
        read_latency_us += lat;
      }
    }

    // 用累计读字节数除以累计读耗时，换算为字节每秒，耗时为零时返回零。
    uint64_t avg_read_throughput_Bps() const {
      return read_latency_us > 0 ? (read_bytes * 1'000'000ULL) / read_latency_us : 0;
    }

    // 按累计写微秒数计算每秒写字节数，整数除法舍去小数，零耗时返回零。
    uint64_t avg_write_throughput_Bps() const {
      return write_latency_us > 0 ? (write_bytes * 1'000'000ULL) / write_latency_us : 0;
    }

    // 按读次数取整得到平均微秒数，无读样本时返回零。
    uint64_t avg_read_latency_us() const {
      return read_count ? read_latency_us / read_count : 0;
    }

    // 只用写样本求平均微秒数，写次数为零时避免除零。
    uint64_t avg_write_latency_us() const {
      return write_count ? write_latency_us / write_count : 0;
    }

    // 以累计读耗时换算每秒读次数，分母为零时返回零。
    double read_iops() const {
      return read_latency_us > 0 ? static_cast<double>(read_count) * 1e6 / read_latency_us : 0.0;
    }

    // 以累计写耗时换算每秒写次数，零耗时返回零，分母不含空闲时间。
    double write_iops() const {
      return write_latency_us > 0 ? static_cast<double>(write_count) * 1e6 / write_latency_us : 0.0;
    }

    void dump(Formatter *f) const {
      f->dump_unsigned("subvolume_id", subvolume_id);
      f->dump_unsigned("read_count", read_count);
      f->dump_unsigned("read_bytes", read_bytes);
      f->dump_unsigned("avg_read_latency_us", avg_read_latency_us());
      f->dump_unsigned("read_iops", read_iops());
      f->dump_float("avg_read_tp_Bps", avg_read_throughput_Bps());
      f->dump_unsigned("write_count", write_count);
      f->dump_unsigned("write_bytes", write_bytes);
      f->dump_unsigned("avg_write_latency_us", avg_write_latency_us());
      f->dump_float("write_iops", write_iops());
      f->dump_float("avg_write_tp_Bps", avg_write_throughput_Bps());
      f->dump_unsigned("time_stamp", time_stamp);
    }

    friend std::ostream& operator<<(std::ostream& os, const AggregatedIOMetrics& m) {
      os << "{subvolume_id=\""    << m.subvolume_id
         << "\", read_count="      << m.read_count
         << ", write_count="       << m.write_count
         << ", read_bytes="        << m.read_bytes
         << ", write_bytes="       << m.write_bytes
         << ", read_latency_ns="   << m.read_latency_us
         << ", write_latency_ns="  << m.write_latency_us
         << ", time_stamp_ms="  << m.time_stamp
         << "}";
      return os;
    }

    // 只传汇总原值，接收方可在合并多个批次后重新计算均值。
    void encode(bufferlist& bl) const {
      using ceph::encode;
      ENCODE_START(1, 1, bl);
      // 先写子卷标识，再按次数、字节、微秒三组分别写读值和写值。
      encode(subvolume_id, bl);
      encode(read_count, bl);
      encode(write_count, bl);
      encode(read_bytes, bl);
      encode(write_bytes, bl);
      encode(read_latency_us, bl);
      encode(write_latency_us, bl);
      // 时间戳占用固定位置，即使客户端尚未填入时间也会发送。
      encode(time_stamp, bl);
      ENCODE_FINISH(bl);
    }

    // 从子卷列表中消费一条有独立版本头的汇总记录。
    void decode(bufferlist::const_iterator& p) {
      using ceph::decode;
      DECODE_START(1, p);
      // 先恢复路径解析所需的子卷号，再按读写成对恢复各组总量。
      decode(subvolume_id, p);
      decode(read_count, p);
      decode(write_count, p);
      decode(read_bytes, p);
      decode(write_bytes, p);
      decode(read_latency_us, p);
      decode(write_latency_us, p);
      // 读出记录末尾的时间戳，MDS 收集客户端数据时会另行赋值。
      decode(time_stamp, p);
      // 将迭代器留在下一条子卷记录或外层列表末尾。
      DECODE_FINISH(p);
    }
};

// 客户端在汇总结果非空时将整批子卷统计作为一项指标上报。
struct SubvolumeMetricsPayload : public ClientMetricPayloadBase {
  // 每个元素对应一个子卷，MDS 按相同下标匹配解锁期间解析出的路径。
  std::vector<AggregatedIOMetrics> subvolume_metrics;

  // 接收时先建立带子卷类型码的空列表。
  SubvolumeMetricsPayload() : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_SUBVOLUME_METRICS) { }
  // 将按值传入的向量移入载荷，调用方传左值时仍会先复制。
  SubvolumeMetricsPayload(std::vector<AggregatedIOMetrics> metrics)
  : ClientMetricPayloadBase(ClientMetricType::CLIENT_METRIC_TYPE_SUBVOLUME_METRICS), subvolume_metrics(std::move(metrics)) {}

  // 外层记录封装子卷条数以及各自带版本头的汇总。
  void encode(bufferlist &bl) const {
    using ceph::encode;
    ENCODE_START(1, 1, bl);
    // 条数显式占八字节，与外层正文的字节长度含义不同。
    encode(static_cast<uint64_t>(subvolume_metrics.size()), bl);
    // 按向量顺序逐项写出，每项自行封装版本和长度。
    for(auto const& m : subvolume_metrics) {
      m.encode(bl);
    }
    ENCODE_FINISH(bl);
  }

  // 用收到的完整列表替换旧批次，解码异常直接交给上层。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;
    DECODE_START(1, iter) ;
    uint64_t size = 0;
    // 先取出子卷条数，空批次也会清除旧记录。
    decode(size, iter);
    // 清空已有元素后预留空间，此时尚无可写的汇总对象。
    subvolume_metrics.clear();
    subvolume_metrics.reserve(size);
    // 每轮在尾部新建一项，再从同一迭代器读取该项。
    for (size_t i = 0; i < size; ++i) {
      subvolume_metrics.emplace_back();
      // 若当前项解码抛错，已追加的元素不会在这里回滚。
      subvolume_metrics.back().decode(iter);
    }
    // 各项读完后再核对整个列表的正文边界。
    DECODE_FINISH(iter);
  }

  void dump(Formatter *f) const {
    f->open_array_section("metrics");
    for(auto const& m : subvolume_metrics)
      m.dump(f);
    f->close_section();
  }

  void print(std::ostream *out) const {
    *out << "metrics_count: " << subvolume_metrics.size();
  }
};

// 一项更新仅持有一种载荷，变体下标与协议类型码并不一一对应。
typedef std::variant<CapInfoPayload,
        ReadLatencyPayload,
        WriteLatencyPayload,
        MetadataLatencyPayload,
        DentryLeasePayload,
        OpenedFilesPayload,
        PinnedIcapsPayload,
        OpenedInodesPayload,
        ReadIoSizesPayload,
        WriteIoSizesPayload,
        SubvolumeMetricsPayload,
        UnknownPayload> ClientMetricPayload;

// metric update message sent by clients
// 这是批量消息中单条更新的封装，外层由 MClientMetrics 编解码整个向量。
struct ClientMetricMessage {
public:
  // 按值保存传入载荷的副本，默认占位由解码时读出的类型替换。
  ClientMetricMessage(const ClientMetricPayload &payload = UnknownPayload())
    : payload(payload) {
  }

  // 访问当前变体，将类型码与对应正文连续追加到同一缓冲区。
  class EncodePayloadVisitor {
  public:
    // 借用批量消息的输出缓冲区，后续指标继续追加。
    explicit EncodePayloadVisitor(bufferlist &bl) : m_bl(bl) {
    }

    // 由当前载荷的具体类型选定正文编码方法。
    template <typename ClientMetricPayload>
    inline void operator()(const ClientMetricPayload &payload) const {
      using ceph::encode;
      // 类型码统一按四字节写入，位于正文版本头之前。
      encode(static_cast<uint32_t>(payload.get_type()), m_bl);
      // 具体载荷负责正文布局和版本，不再重复写类型码。
      payload.encode(m_bl);
    }

  private:
    // 引用由外层编码调用持有的缓冲区，访问器不接管其生命周期。
    bufferlist &m_bl;
  };

  // 解码访问器只负责已经选好类型的正文。
  class DecodePayloadVisitor {
  public:
    // 引用读过类型码的原迭代器，让外层能接着读取下一项。
    DecodePayloadVisitor(bufferlist::const_iterator &iter) : m_iter(iter) {
    }

    // 以可写引用填充变体中的对象，避免解码到临时副本。
    template <typename ClientMetricPayload>
    inline void operator()(ClientMetricPayload &payload) const {
      using ceph::decode;
      // 正文版本或长度校验失败时，异常直接传回批量消息解码器。
      payload.decode(m_iter);
    }

  private:
    // 多项更新共享读取位置，每次访问都推进外层迭代器。
    bufferlist::const_iterator &m_iter;
  };

  class DumpPayloadVisitor {
  public:
    explicit DumpPayloadVisitor(Formatter *formatter) : m_formatter(formatter) {
    }

    template <typename ClientMetricPayload>
    inline void operator()(const ClientMetricPayload &payload) const {
      m_formatter->dump_string("client_metric_type", stringify(payload.get_type()));
      payload.dump(m_formatter);
    }

  private:
    Formatter *m_formatter;
  };

  class PrintPayloadVisitor {
  public:
    explicit PrintPayloadVisitor(std::ostream *out) : _out(out) {
    }

    template <typename ClientMetricPayload>
    inline void operator()(const ClientMetricPayload &payload) const {
      *_out << "[client_metric_type: ";
      payload.print_type(_out);
      *_out << " ";
      payload.print(_out);
      *_out << "]";
    }

  private:
    std::ostream *_out;
  };

  // 以当前载荷为准写出一项，外层向量负责记录更新总数。
  void encode(bufferlist &bl) const {
    std::visit(EncodePayloadVisitor(bl), payload);
  }

  // 先按线上编号构造目标载荷，再由其解码器消费正文。
  void decode(bufferlist::const_iterator &iter) {
    using ceph::decode;

    uint32_t metric_type;
    // 读取独立的四字节类型码，不能直接拿它当变体下标。
    decode(metric_type, iter);

    // 此处分派只决定正文布局，字段是否齐全由各自版本决定。
    switch (metric_type) {
    // 能力命中统计还包含客户端当前填零的能力数量。
    case ClientMetricType::CLIENT_METRIC_TYPE_CAP_INFO:
      payload = CapInfoPayload();
      break;
    // 读延迟的均值和离散统计由读正文版本决定。
    case ClientMetricType::CLIENT_METRIC_TYPE_READ_LATENCY:
      payload = ReadLatencyPayload();
      break;
    // 写计时使用独立载荷，避免接收端刷新读统计。
    case ClientMetricType::CLIENT_METRIC_TYPE_WRITE_LATENCY:
      payload = WriteLatencyPayload();
      break;
    // 元数据请求计时有自己的样本数和累计值。
    case ClientMetricType::CLIENT_METRIC_TYPE_METADATA_LATENCY:
      payload = MetadataLatencyPayload();
      break;
    // 租约命中统计的末项是目录项数。
    case ClientMetricType::CLIENT_METRIC_TYPE_DENTRY_LEASE:
      payload = DentryLeasePayload();
      break;
    // 打开引用数和 inode 总数按一对快照读取。
    case ClientMetricType::CLIENT_METRIC_TYPE_OPENED_FILES:
      payload = OpenedFilesPayload();
      break;
    // 同样的两个整数在此表示固定能力数和 inode 总数。
    case ClientMetricType::CLIENT_METRIC_TYPE_PINNED_ICAPS:
      payload = PinnedIcapsPayload();
      break;
    // 打开 inode 统计与打开文件引用统计分开分派。
    case ClientMetricType::CLIENT_METRIC_TYPE_OPENED_INODES:
      payload = OpenedInodesPayload();
      break;
    // 将操作数和字节数归入读方向。
    case ClientMetricType::CLIENT_METRIC_TYPE_READ_IO_SIZES:
      payload = ReadIoSizesPayload();
      break;
    // 写大小与读大小布局相同，依靠类型码区分方向。
    case ClientMetricType::CLIENT_METRIC_TYPE_WRITE_IO_SIZES:
      payload = WriteIoSizesPayload();
      break;
    // 一个子卷类型码后面跟着整批汇总，接收端会单独处理路径解析。
    case ClientMetricType::CLIENT_METRIC_TYPE_SUBVOLUME_METRICS:
      payload = SubvolumeMetricsPayload();
      break;
    // 即使是枚举中的均值或标准差编号，单独出现也落到未知载荷分支。
    default:
      // 保留原编号，仍需按版本头越过正文才能继续读下一项。
      payload = UnknownPayload(static_cast<ClientMetricType>(metric_type));
      break;
    }

    // 只调用所选载荷的解码器，成功返回后外层才能继续遍历更新。
    std::visit(DecodePayloadVisitor(iter), payload);
  }

  void dump(Formatter *f) const {
    std::visit(DumpPayloadVisitor(f), payload);
  }

  static std::list<ClientMetricMessage> generate_test_instances() {
    std::list<ClientMetricMessage> ls;
    ls.push_back(ClientMetricMessage(CapInfoPayload(1, 2, 3)));
    return ls;
  }

  void print(std::ostream *out) const {
    std::visit(PrintPayloadVisitor(out), payload);
  }

  // 接收端直接访问此变体，子卷走专用分支，其余按实际类型分派。
  ClientMetricPayload payload;
};
// 提供通用编解码入口，让外层向量逐项调用上述方法。
WRITE_CLASS_ENCODER(ClientMetricMessage);

#endif // CEPH_INCLUDE_CEPHFS_METRICS_TYPES_H
