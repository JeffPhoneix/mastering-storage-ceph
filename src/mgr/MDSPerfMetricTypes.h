// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MGR_MDS_PERF_METRIC_TYPES_H
#define CEPH_MGR_MDS_PERF_METRIC_TYPES_H

#include <regex>
#include <shared_mutex>
#include <vector>
#include <iosfwd>

#include "include/cephfs/types.h" // for mds_rank_t
#include "include/container_ios.h"
#include "include/denc.h"
#include "include/ceph_fs_encoder.h"
#include "include/stringify.h"
#include "include/utime.h"
#include "common/Formatter.h"

#include "mgr/Types.h"

// 一个分组维度可贡献多个捕获串，顺序由取键回调决定。
typedef std::vector<std::string> MDSPerfMetricSubKey; // array of regex match
// 外层向量按查询中各维度的顺序组成完整分组键。
typedef std::vector<MDSPerfMetricSubKey> MDSPerfMetricKey;

// 固定的单字节编号决定从哪类 MDS 数据提取子键。
enum class MDSPerfMetricSubKeyType : uint8_t {
  // 客户端查询匹配上报秩，子卷查询可直接填入本地秩。
  MDS_RANK = 0,
  // 按客户端标识分组，子卷路径回调不提供此维度。
  CLIENT_ID = 1,
  // 在子卷刷新路径上按路径字符串提取捕获组。
  SUBVOLUME_PATH = 2,
};

// 描述一个维度的来源和提取规则，供查询比较及远端匹配。
struct MDSPerfMetricSubKeyDescriptor {
  // 未指定来源时使用支持列表之外的编号。
  MDSPerfMetricSubKeyType type = static_cast<MDSPerfMetricSubKeyType>(-1);
  // 保留原始表达式作为查询身份的一部分并随配置传输。
  std::string regex_str;
  // 接收方解码整组规则时才编译此对象。
  std::regex regex;

  // 仅检查维度编号，表达式能否产生捕获组另行验证。
  bool is_supported() const {
    switch (type) {
    // 三种已知来源都能解码，具体取键回调仍可拒绝某种组合。
    case MDSPerfMetricSubKeyType::MDS_RANK:
    case MDSPerfMetricSubKeyType::CLIENT_ID:
    case MDSPerfMetricSubKeyType::SUBVOLUME_PATH:
      return true;
    default:
      // 未知来源会使整个分组规则失效。
      return false;
    }
  }

  // 解码时先建立尚未指定来源的描述符。
  MDSPerfMetricSubKeyDescriptor() {
  }
  // 注册侧只记录来源和表达式文本，不在此处编译。
  MDSPerfMetricSubKeyDescriptor(MDSPerfMetricSubKeyType type, const std::string &regex_str)
      : type(type), regex_str(regex_str) {
  }

  // 先比较来源，再比较原文，使相同规则可以共享查询。
  bool operator<(const MDSPerfMetricSubKeyDescriptor &other) const {
    // 来源编号较小的规则排在前面。
    if (type < other.type) {
      return true;
    }
    // 来源不同时无需比较表达式。
    if (type > other.type) {
      return false;
    }
    // 来源相同才按文本区分不同的捕获方式。
    return regex_str < other.regex_str;
  }

  // 协议只传维度编号和表达式原文，省去本地正则对象。
  DENC(MDSPerfMetricSubKeyDescriptor, v, p) {
    DENC_START(1, 1, p);
    denc(v.type, p);
    denc(v.regex_str, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("type", static_cast<uint8_t>(type));
    f->dump_string("regex_str", regex_str);
  }
};
WRITE_CLASS_DENC(MDSPerfMetricSubKeyDescriptor)

std::ostream& operator<<(std::ostream& os, const MDSPerfMetricSubKeyDescriptor &d);
// 维度次序决定分组键各项的含义。
typedef std::vector<MDSPerfMetricSubKeyDescriptor> MDSPerfMetricKeyDescriptor;

// 为整组维度定义带正则校验的编解码规则。
template<>
struct denc_traits<MDSPerfMetricKeyDescriptor> {
  // 启用此向量的专用编码路径。
  static constexpr bool supported = true;
  // 维度数和表达式长度可变，需按内容估算空间。
  static constexpr bool bounded = false;
  // 此层编码不接收连接特性位。
  static constexpr bool featured = false;
  // 读取规则时使用连续缓冲区的迭代器。
  static constexpr bool need_contiguous = true;
  // 按首项大小估算所有维度，未逐项计算不同长度的表达式。
  static void bound_encode(const MDSPerfMetricKeyDescriptor& v, size_t& p) {
    // 为维度数量计入四字节预算，实际写入使用变长整数。
    p += sizeof(uint32_t);
    const auto size = v.size();
    // 空规则没有可供估算的首项。
    if (size) {
      size_t per = 0;
      // 用首个描述符累加其版本头和内容所需空间。
      denc(v.front(), per);
      // 将单项估算按维度数计入外层预算。
      p += per * size;
    }
  }
  // 先编码维度数，再按取键顺序写出描述符。
  static void encode(const MDSPerfMetricKeyDescriptor& v,
		     ceph::buffer::list::contiguous_appender& p) {
    // 变长前缀告诉解码方需要读取多少条规则。
    denc_varint(v.size(), p);
    // 各维度按向量原序传输，不能按类型重排。
    for (auto& i : v) {
      // 单项只写来源和正则原文。
      denc(i, p);
    }
  }
  // 逐项恢复取键规则，任一项不可用就清空整个结果。
  static void decode(MDSPerfMetricKeyDescriptor& v,
                     ceph::buffer::ptr::const_iterator& p) {
    unsigned num;
    // 从前缀取得本次维度数。
    denc_varint(num, p);
    // 丢弃上次解码的维度，按新数量预留空间。
    v.clear();
    v.reserve(num);
    // 每轮只在来源和捕获规则均有效后才保留该项。
    for (unsigned i=0; i < num; ++i) {
      MDSPerfMetricSubKeyDescriptor d;
      // 先恢复类型和文本，再构造本地匹配对象。
      denc(d, p);
      // 未知来源不能靠删除单个维度来兼容，否则分组键会改变。
      if (!d.is_supported()) {
        // 清掉已通过的前缀并立即返回，余下维度未在此处消费。
        v.clear();
        return;
      }
      try {
        // 从协议文本编译可供聚合器搜索的正则表达式。
        d.regex = d.regex_str.c_str();
      // 编译失败时舍弃全部维度，当前函数不向上重抛正则异常。
      } catch (const std::regex_error& e) {
        v.clear();
        return;
      }
      // 没有捕获组时，即使整串匹配也无法提取所需子键。
      if (d.regex.mark_count() == 0) {
        // 用空描述符序列表示这组规则未通过检查。
        v.clear();
        return;
      }
      // 将编译好的对象随描述符移入最终序列。
      v.push_back(std::move(d));
    }
  }
};

// 每个协议编号对应一列，两个整数分量的解释由该列决定。
enum class MDSPerformanceCounterType : uint8_t {
  // 客户端能力缓存的命中数和未命中数。
  CAP_HIT_METRIC = 0,
  // 读延迟以秒和秒内纳秒分开上报。
  READ_LATENCY_METRIC = 1,
  // 写延迟同样保留秒与纳秒分量。
  WRITE_LATENCY_METRIC = 2,
  // 元数据操作延迟取自客户端报告的时间值。
  METADATA_LATENCY_METRIC = 3,
  // 目录项租约的命中数和未命中数。
  DENTRY_LEASE_METRIC = 4,
  // 已打开文件数与 inode 总数。
  OPENED_FILES_METRIC = 5,
  // 固定的 inode 能力数量与 inode 总数。
  PINNED_ICAPS_METRIC = 6,
  // 已打开的 inode 数与 inode 总数。
  OPENED_INODES_METRIC = 7,
  // 读操作总数与累计读取字节数。
  READ_IO_SIZES_METRIC = 8,
  // 写操作总数与累计写入字节数。
  WRITE_IO_SIZES_METRIC = 9,
  // 读延迟均值拆为秒和纳秒。
  AVG_READ_LATENCY_METRIC = 10,
  // 读延迟离散程度上报平方和与样本数，仍需消费方计算。
  STDEV_READ_LATENCY_METRIC = 11,
  // 写延迟均值采用时间的两个分量。
  AVG_WRITE_LATENCY_METRIC = 12,
  // 写延迟的平方和与对应样本数。
  STDEV_WRITE_LATENCY_METRIC = 13,
  // 元数据操作平均延迟的秒与纳秒分量。
  AVG_METADATA_LATENCY_METRIC = 14,
  // 元数据延迟的平方和与对应样本数。
  STDEV_METADATA_LATENCY_METRIC = 15,
  // 子卷窗口内每秒读操作数。
  SUBV_READ_IOPS_METRIC = 16,
  // 子卷窗口内每秒写操作数。
  SUBV_WRITE_IOPS_METRIC = 17,
  // 子卷读取速率以每秒字节数表示。
  SUBV_READ_THROUGHPUT_METRIC = 18,
  // 子卷写入速率以每秒字节数表示。
  SUBV_WRITE_THROUGHPUT_METRIC = 19,
  // 子卷按读操作数加权的平均延迟，单位为毫秒。
  SUBV_AVG_READ_LATENCY_METRIC = 20,
  // 子卷按写操作数加权的平均延迟，单位为毫秒。
  SUBV_AVG_WRITE_LATENCY_METRIC = 21,
  // 取最近样本中的子卷配额字节数。
  SUBV_QUOTA_BYTES_METRIC = 22,
  // 取最近样本中的子卷已用字节数。
  SUBV_USED_BYTES_METRIC = 23
};

// 描述单列的协议身份和一对数值的读写方式。
struct MDSPerformanceCounterDescriptor {
  // 默认编号不属于任何可上报列。
  MDSPerformanceCounterType type = static_cast<MDSPerformanceCounterType>(-1);

  // 供解码器筛选本端知道如何解释的列。
  bool is_supported() const {
    switch(type) {
    // 客户端和子卷列都在同一支持列表中。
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
      return true;
    default:
      // 未知列被描述符向量的解码器跳过。
      return false;
    }
  }

  // 先构造空描述符供协议读取类型。
  MDSPerformanceCounterDescriptor() {
  }
  // 从已选指标创建查询列，无须额外指定数值宽度。
  MDSPerformanceCounterDescriptor(MDSPerformanceCounterType type) : type(type) {
  }

  // 查询和限制排序均以列编号为依据。
  bool operator<(const MDSPerformanceCounterDescriptor &other) const {
    return type < other.type;
  }

  // 查找排序列时按指标类型判断相等。
  bool operator==(const MDSPerformanceCounterDescriptor &other) const {
    return type == other.type;
  }

  // 报告与请求列不同则暂不消费报告字节。
  bool operator!=(const MDSPerformanceCounterDescriptor &other) const {
    return type != other.type;
  }

  // 描述符只传类型，数值另存于各组的打包缓冲。
  DENC(MDSPerformanceCounterDescriptor, v, p) {
    DENC_START(1, 1, p);
    denc(v.type, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("type", static_cast<uint8_t>(type));
  }

  // 在当前组尾部追加一列的两个整数分量。
  void pack_counter(const PerformanceCounter &c, ceph::buffer::list *bl) const;
  // 消费完整数值对并把游标留在下一列起点。
  void unpack_counter(ceph::buffer::list::const_iterator& bl, PerformanceCounter *c) const;
};
WRITE_CLASS_DENC(MDSPerformanceCounterDescriptor)

std::ostream& operator<<(std::ostream &os, const MDSPerformanceCounterDescriptor &d);
// 请求列序同时决定聚合槽位和打包顺序。
typedef std::vector<MDSPerformanceCounterDescriptor> MDSPerformanceCounterDescriptors;

// 为计数列列表提供可跳过未知描述符的解码路径。
template<>
struct denc_traits<MDSPerformanceCounterDescriptors> {
  // 启用专用列序列格式。
  static constexpr bool supported = true;
  // 总长度取决于请求的列数。
  static constexpr bool bounded = false;
  // 列编号编码独立于连接协商特性。
  static constexpr bool featured = false;
  // 使用连续输入遍历各个列描述符。
  static constexpr bool need_contiguous = true;
  // 以固定布局的单列开销估算整组列的大小。
  static void bound_encode(const MDSPerformanceCounterDescriptors& v, size_t& p) {
    // 先计入列数前缀的空间预算。
    p += sizeof(uint32_t);
    const auto size = v.size();
    // 非空时才访问首列来确定单项长度。
    if (size) {
      size_t per = 0;
      // 计算带版本信息的单个类型描述符长度。
      denc(v.front(), per);
      // 将全部列的预算追加到已有长度。
      p += per * size;
    }
  }
  // 在列数之后按请求顺序写出各列类型。
  static void encode(const MDSPerformanceCounterDescriptors& v,
                     ceph::buffer::list::contiguous_appender& p) {
    // 用变长整数记录列表长度。
    denc_varint(v.size(), p);
    // 按原序遍历以保留后续解包的槽位对应关系。
    for (auto& i : v) {
      // 写的是类型描述符，分组数值不在此处写入。
      denc(i, p);
    }
  }
  // 读完全部描述符，只保留本端支持的列。
  static void decode(MDSPerformanceCounterDescriptors& v,
                     ceph::buffer::ptr::const_iterator& p) {
    unsigned num;
    // 以线上列数控制读取次数，不能以最终保留数为准。
    denc_varint(num, p);
    // 清除旧列并按输入数量预留容量。
    v.clear();
    v.reserve(num);
    // 每轮消费一个完整描述符，即便其类型未知。
    for (unsigned i=0; i < num; ++i) {
      MDSPerformanceCounterDescriptor d;
      // 先读出类型，才能决定该列是否保留。
      denc(d, p);
      // 按原相对顺序留下支持的列，不在这里处理打包数值。
      if (d.is_supported()) {
        v.push_back(std::move(d));
      }
    }
  }
};

// 限制随配置发送，当前 MDS 聚合器按查询键维护分组。
struct MDSPerfMetricLimit {
  // 排序依据须能在查询的计数列中找到。
  MDSPerformanceCounterDescriptor order_by;
  // 请求的分组数量上限，默认构造未为该整数赋值。
  uint64_t max_count;

  // 供后续解码填充，使用前需写入数量。
  MDSPerfMetricLimit() {
  }
  // 将指定列与请求数量组成一条限制。
  MDSPerfMetricLimit(const MDSPerformanceCounterDescriptor &order_by, uint64_t max_count)
      : order_by(order_by), max_count(max_count) {
  }

  // 为同一查询的限制集合定义去重顺序。
  bool operator<(const MDSPerfMetricLimit &other) const {
    // 排序列不同时先按列的协议编号比较。
    if (order_by != other.order_by) {
      return order_by < other.order_by;
    }

    // 同列下不同数量上限仍是不同限制。
    return max_count < other.max_count;
  }

  // 按排序列、数量上限的顺序传输。
  DENC(MDSPerfMetricLimit, v, p) {
    DENC_START(1, 1, p);
    denc(v.order_by, p);
    denc(v.max_count, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_object("order_by", order_by);
    f->dump_unsigned("max_count", max_count);
  }
};
WRITE_CLASS_DENC(MDSPerfMetricLimit)

std::ostream &operator<<(std::ostream &os, const MDSPerfMetricLimit &limit);
// 保留各订阅显式指定的不同限制组合。
typedef std::set<MDSPerfMetricLimit> MDSPerfMetricLimits;

// 由取键规则和有序计数列共同标识可共享的 MDS 查询。
struct MDSPerfMetricQuery {
  // 描述聚合器如何从客户端或子卷数据形成分组。
  MDSPerfMetricKeyDescriptor key_descriptor;
  // 描述每组需要更新和打包的数值槽位。
  MDSPerformanceCounterDescriptors performance_counter_descriptors;

  // 空查询供解码或逐项构造时使用。
  MDSPerfMetricQuery() {
  }
  // 复制两组描述符，使查询可独立作为映射键保存。
  MDSPerfMetricQuery(const MDSPerfMetricKeyDescriptor &key_descriptor,
                     const MDSPerformanceCounterDescriptors &performance_counter_descriptors)
      : key_descriptor(key_descriptor),
      performance_counter_descriptors(performance_counter_descriptors)
  {
  }

  // 按分组规则和列序区分查询，本地订阅编号不参与比较。
  bool operator<(const MDSPerfMetricQuery &other) const {
    // 分组规则已能决定先后时直接返回。
    if (key_descriptor < other.key_descriptor) {
      return true;
    }
    // 反向次序也在比较列之前确定。
    if (key_descriptor > other.key_descriptor) {
      return false;
    }
    // 同一分组下请求列或列序不同仍需分别维护结果。
    return performance_counter_descriptors < other.performance_counter_descriptors;
  }

  // 让具体数据源逐维提取子键，调用方应传入空的输出键。
  template <typename L>
  bool get_key(L&& get_sub_key, MDSPerfMetricKey *key) const {
    // 按规则顺序遍历，每轮用独立容器接收捕获串。
    for (auto &sub_key_descriptor : key_descriptor) {
      MDSPerfMetricSubKey sub_key;
      // 任一维度无法提供时立即失败，已追加的前缀由调用方舍弃。
      if (!get_sub_key(sub_key_descriptor, &sub_key)) {
        return false;
      }
      // 将同一维度的多个捕获串作为整体保留。
      key->push_back(sub_key);
    }
    // 没有维度时也会成功，此时未追加任何子键。
    return true;
  }

  // 将列序复制到报告中，供管理器对照请求解包。
  void get_performance_counter_descriptors(MDSPerformanceCounterDescriptors *descriptors) const {
    *descriptors = performance_counter_descriptors;
  }

  // 按查询列序更新一个分组，具体指标取值由聚合器提供。
  template <typename L>
  void update_counters(L &&update_counter, PerformanceCounters *counters) const {
    // 从已有槽位开始，便于回调保留本次未更新的值。
    auto it = counters->begin();
    // 每个描述符恰好对应一个数值对。
    for (auto &descriptor : performance_counter_descriptors) {
      // TODO: optimize
      // 现有槽位不足时为当前列追加零对。
      if (it == counters->end()) {
        counters->push_back(PerformanceCounter());
        // 追加可能导致向量重新分配，重新取得末项位置。
        it = std::prev(counters->end());
      }
      // 回调根据列类型决定写入哪些分量。
      update_counter(descriptor, &(*it));
      // 无论回调是否改值都要移到下一列。
      it++;
    }
  }

  // 先交换分组规则，再交换决定结果布局的列序。
  DENC(MDSPerfMetricQuery, v, p) {
    DENC_START(1, 1, p);
    denc(v.key_descriptor, p);
    denc(v.performance_counter_descriptors, p);
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_stream("key_descriptor") << key_descriptor;
    f->dump_stream("performance_counter_descriptors") << performance_counter_descriptors;
  }

  // 按声明列数写入整组数值，缺少的尾列补零。
  void pack_counters(const PerformanceCounters &counters, ceph::buffer::list *bl) const;
};
WRITE_CLASS_DENC(MDSPerfMetricQuery)

std::ostream &operator<<(std::ostream &os, const MDSPerfMetricQuery &query);

// 模块按订阅编号接收一次读取结果及报告时效信息。
struct MDSPerfCollector : PerfCollector {
  // 每个分组键对应按请求列排列的未读数值对。
  std::map<MDSPerfMetricKey, PerformanceCounters> counters;
  // 最近报告标记的滞后秩，集合由各编号共享状态复制而来。
  std::set<mds_rank_t> delayed_ranks;
  // 管理器处理最近报告时的单调时刻，用于和切换时刻比较。
  utime_t last_updated_mono;

  // 基类保存读取编号，分组结果由收集器移入。
  MDSPerfCollector(MetricQueryID query_id)
      : PerfCollector(query_id) {
  }
};

// 单条查询下的所有分组共用一份列描述。
struct MDSPerfMetrics {
  // 标明每个分组字节流的列序。
  MDSPerformanceCounterDescriptors performance_counter_descriptors;
  // 每个完整分组键独立对应一段连续打包的数值。
  std::map<MDSPerfMetricKey, ceph::buffer::list> group_packed_performance_counters;

  // 先交换列布局，再交换按该布局打包的各组数据。
  DENC(MDSPerfMetrics, v, p) {
    DENC_START(1, 1, p);
    denc(v.performance_counter_descriptors, p);
    denc(v.group_packed_performance_counters, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_stream("performance_counter_descriptors") << performance_counter_descriptors;
    f->open_array_section("group_packed_performance_counters");
    for (auto &i : group_packed_performance_counters) {
      f->dump_stream("key") << i.first;
      f->dump_stream("value") << i.second;
    }
    f->close_section();
  }
};

// 一份上行报告合并多条查询及发送方判定的滞后状态。
struct MDSPerfMetricReport {
  // 用完整查询匹配管理器中的订阅，不传本地编号。
  std::map<MDSPerfMetricQuery, MDSPerfMetrics> reports;
  // set of active ranks that have delayed (stale) metrics
  // 聚合器遍历活跃秩，将探测判定为滞后的秩放入此集合。
  std::set<mds_rank_t> rank_metrics_delayed;

  // 查询结果之后单独传输滞后集合，空查询表也可携带状态。
  DENC(MDSPerfMetricReport, v, p) {
    DENC_START(1, 1, p);
    denc(v.reports, p);
    denc(v.rank_metrics_delayed, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->open_array_section("reports");
    for (auto &i : reports) {
      f->open_object_section("query");
      f->dump_object("query",i.first);
      f->close_section();
      f->open_object_section("metrics");
      f->dump_object("metrics",i.second);
      f->close_section();
    }
    f->close_section();
  }
  static std::list<MDSPerfMetricReport> generate_test_instances() {
    std::list<MDSPerfMetricReport> o;
    o.emplace_back();
    o.emplace_back();
    o.back().reports.emplace(MDSPerfMetricQuery(), MDSPerfMetrics());
    o.back().rank_metrics_delayed.insert(1);
    return o;
  }
};

// 汇总单个子卷窗口，速率按窗口跨度计算，容量取最近样本。
// all latencies are converted to millisec during the aggregation
struct AggregatedSubvolumeMetric {
    // 以子卷路径关联采样窗口和查询分组。
    std::string subvolume_path;

    // 窗口读操作总数除以采用的秒数，舍去小数。
    uint64_t read_iops = 0;
    // 同一窗口内平均每秒写操作数。
    uint64_t write_iops = 0;
    // 累计读取字节数换算为每秒字节数。
    uint64_t read_tpBs = 0;
    // 累计写入字节数换算为每秒字节数。
    uint64_t write_tBps = 0;
    // 按样本时间戳选取的最新配额，单位为字节。
    uint64_t quota_bytes = 0;
    // 与配额取自同一最新样本的已用字节数。
    uint64_t used_bytes = 0;

    // 最小读延迟初值为最大整数，当前窗口汇总路径未更新此项。
    uint64_t min_read_latency = std::numeric_limits<uint64_t>::max();
    // 最大读延迟保留零初值，不能据此推断窗口没有读操作。
    uint64_t max_read_latency = 0;
    // 读延迟按操作数加权后从微秒转为整数毫秒，无读时为零。
    uint64_t avg_read_latency = 0;

    // 最小写延迟采用尚未取到极小值的哨兵。
    uint64_t min_write_latency = std::numeric_limits<uint64_t>::max();
    // 当前汇总路径未计算最大写延迟。
    uint64_t max_write_latency = 0;
    // 写延迟按写次数加权后换算为毫秒，无写时为零。
    uint64_t avg_write_latency = 0;

    // 保存距末次采样的整秒数，不能当作绝对时间戳使用。
    uint64_t time_window_last_end_sec = 0;
    // 首尾样本间隔取整秒，聚合器把零改为一再计算速率。
    uint64_t time_window_last_dur_sec = 0;

    void dump(ceph::Formatter* f) const {
      f->dump_string("subvolume_path", subvolume_path);
      f->dump_unsigned("read_iops", read_iops);
      f->dump_unsigned("write_iops", write_iops);
      f->dump_unsigned("read_tpBs", read_tpBs);
      f->dump_unsigned("write_tBps", write_tBps);
      f->dump_unsigned("quota_bytes", quota_bytes);
      f->dump_unsigned("used_bytes", used_bytes);

      f->dump_unsigned("min_read_latency_ns", min_read_latency);
      f->dump_unsigned("max_read_latency_ns", max_read_latency);
      f->dump_unsigned("avg_read_latency_ns", avg_read_latency);

      f->dump_unsigned("min_write_latency_ns", min_write_latency);
      f->dump_unsigned("max_write_latency_ns", max_write_latency);
      f->dump_unsigned("avg_write_latency_ns", avg_write_latency);

      f->dump_unsigned("time_window_sec_end", time_window_last_end_sec);
      f->dump_unsigned("time_window_sec_dur", time_window_last_dur_sec);
    }
};

// 窗口使用单调时钟，避免系统时间校正改变样本年龄。
using TimePoint = std::chrono::steady_clock::time_point;
// 用同一时钟的时长类型计算裁剪边界。
using Duration  = std::chrono::steady_clock::duration;

// 为每份窗口样本附上本地采样时刻。
template <typename T>
struct DataPoint {
    // 用于判断过期和计算首尾跨度。
    TimePoint timestamp;
    // 按值保存样本，遍历时交给聚合回调。
    T value;
};

// 每个子卷单独维护样本队列，追加与过期清理分开进行。
/**
* @brief Holds a collection of I/O performance metrics for a specific storage subvolume.
*
* Simple sliding window to hold values for some period of time, allows to iterate over values
* to calculate whatever is needed.
* See for_each_value usage in the MetricsHandler.cc
*/
template <typename T>
class SlidingWindowTracker {
public:
    // 将配置的秒数转为单调时钟时长，作为保留范围。
    explicit SlidingWindowTracker(uint64_t window_duration_seconds)
            : window_duration(std::chrono::seconds(window_duration_seconds))
    {}

    // 默认取当前时刻，显式传入的时间应按入队顺序非递减。
    void add_value(const T& value, TimePoint timestamp = std::chrono::steady_clock::now()) {
      // 独占队列，避免读者遍历期间尾部插入使迭代器失效。
      std::unique_lock lock(data_lock);
      // 只追加样本，过期项留待显式更新时裁剪。
      data_points.push_back({timestamp, value});
    }

    // prune old data
    // 按执行更新时的时刻清理过期样本。
    void update() {
      // 独占锁覆盖整轮删除，读者不会看到裁剪一半的队列。
      std::unique_lock lock(data_lock);
      // 在取得锁后取当前时刻，统一计算这轮的过期边界。
      prune_old_data(std::chrono::steady_clock::now());
    }

    // Call function on each value in window
    // 按入队顺序访问保留值，若要排除过期样本，调用方应先裁剪。
    template <typename Fn>
    void for_each_value(Fn&& fn) const {
      // 共享锁贯穿全部回调，期间追加和裁剪都要等待。
      std::shared_lock lock(data_lock);
      // 每个样本参与一次聚合，遍历本身不检查时间。
      for (const auto& dp : data_points) {
        // 回调只接收样本值，持锁期间不能重入本窗口的写操作。
        fn(dp.value);
      }
    }

    // 计算实有样本的覆盖秒数，可能小于配置的保留时长。
    uint64_t get_current_window_duration_sec() const {
      // 在同一读锁内检查数量并访问首尾，防止中途被裁剪。
      std::shared_lock lock(data_lock);
      // 零个或一个样本无法形成非零跨度。
      if (data_points.size() < 2) {
        return 0;
      }
      // 仅取末样本与首样本之差，不包含距现在的空闲时间。
      auto duration = data_points.back().timestamp - data_points.front().timestamp;
      // 转为整秒会截去不足一秒的部分。
      return std::chrono::duration_cast<std::chrono::seconds>(duration).count();
    }

    // 判断队列当前是否为空，过期但未裁剪的样本仍在其中。
    bool is_empty() const {
      // 读锁只保护此次检查，返回后队列仍可变化。
      std::shared_lock lock(data_lock);
      return data_points.empty();
    }

   // 计算末样本年龄，此函数未取队列锁，调用方需排除并发修改。
   uint64_t get_time_from_last_sample() const {
    // 空队列没有可用于计算年龄的尾项。
    if (data_points.empty()) {
      // 用最大无符号整数表示没有最近样本。
      return std::numeric_limits<uint64_t>::max();
    }
    // 用同一单调时钟计算距尾项的间隔。
    auto duration = std::chrono::steady_clock::now() - data_points.back().timestamp;
    // 以整秒返回样本年龄。
    return std::chrono::duration_cast<std::chrono::seconds>(duration).count();
   }
 private:
    // 在写锁保护下移除早于窗口左边界的连续前缀。
    void prune_old_data(TimePoint now) {
      // 按配置时长从本轮当前时刻回推下界。
      TimePoint window_start = now - window_duration;
      // 恰好落在边界的样本仍保留，遇到首个未过期项即停止。
      while (!data_points.empty() && data_points.front().timestamp < window_start) {
        // 删除队首后重新检查下一项以及队列是否已空。
        data_points.pop_front();
      }
    }

    // 同一窗口的遍历可共享读锁，追加与删除需要独占。
    mutable std::shared_mutex data_lock;
    // 按插入顺序保存样本，裁剪依赖时间顺序与之相符。
    std::deque<DataPoint<T>> data_points;
    // 记录允许保留的时长，实际统计跨度由样本决定。
    Duration window_duration;
};

WRITE_CLASS_DENC(MDSPerfMetrics)
WRITE_CLASS_DENC(MDSPerfMetricReport)

#endif // CEPH_MGR_MDS_PERF_METRIC_TYPES_H
