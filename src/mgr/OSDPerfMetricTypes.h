// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef OSD_PERF_METRIC_H_
#define OSD_PERF_METRIC_H_

#include "common/ceph_json.h"
#include "include/denc.h"
#include "include/stringify.h"
#include "common/Formatter.h"

#include "mgr/Types.h"

#include <iosfwd>
#include <list>
#include <map>
#include <regex>
#include <set>
#include <string>
#include <vector>

// 一个请求属性的各个正则捕获组按编号组成子键。
typedef std::vector<std::string> OSDPerfMetricSubKey; // array of regex match
// 依查询维度顺序拼成完整分组键，同键请求共用计数槽位。
typedef std::vector<OSDPerfMetricSubKey> OSDPerfMetricKey;

// 单字节编号指定从请求或其处理环境提取哪种属性。
enum class OSDPerfMetricSubKeyType : uint8_t {
  // 使用请求标识中的客户端实体名。
  CLIENT_ID = 0,
  // 匹配请求连接的对端地址。
  CLIENT_ADDRESS = 1,
  // 从请求的放置组标识中取存储池编号。
  POOL_ID = 2,
  // 取目标对象所在的命名空间。
  NAMESPACE = 3,
  // 取执行统计的 OSD 编号。
  OSD_ID = 4,
  // 使用当前放置组信息中的标识。
  PG_ID = 5,
  // 用对象名提取业务分组，例如同一镜像的对象前缀。
  OBJECT_NAME = 6,
  // 取请求指定的快照编号。
  SNAP_ID = 7,
};

// 把待匹配的请求属性与捕获规则绑定为一个维度。
struct OSDPerfMetricSubKeyDescriptor {
  // 初始编号不属于任何支持的请求属性。
  OSDPerfMetricSubKeyType type = static_cast<OSDPerfMetricSubKeyType>(-1);
  // 文本用于协议交换，也参与查询的排序和去重。
  std::string regex_str;
  // OSD 取键时使用由接收方编译好的表达式。
  std::regex regex;

  // 只判断是否认识该属性，正则合法性由列表解码器检查。
  bool is_supported() const {
    switch (type) {
    // 只有取键路径能够提供的属性才通过此检查。
    case OSDPerfMetricSubKeyType::CLIENT_ID:
    case OSDPerfMetricSubKeyType::CLIENT_ADDRESS:
    case OSDPerfMetricSubKeyType::POOL_ID:
    case OSDPerfMetricSubKeyType::NAMESPACE:
    case OSDPerfMetricSubKeyType::OSD_ID:
    case OSDPerfMetricSubKeyType::PG_ID:
    case OSDPerfMetricSubKeyType::OBJECT_NAME:
    case OSDPerfMetricSubKeyType::SNAP_ID:
      return true;
    default:
      // 未知属性使接收方无法按原定义构造分组键。
      return false;
    }
  }

  // 解码前先构造未指定属性的规则。
  OSDPerfMetricSubKeyDescriptor() {
  }

  // 注册时保存属性和原文，编译工作留到解码规则列表时。
  OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType type,
                                const std::string regex)
    : type(type), regex_str(regex) {
  }

  // 用属性和表达式的稳定次序比较分组规则。
  bool operator<(const OSDPerfMetricSubKeyDescriptor &other) const {
    // 属性编号更小则直接排在前面。
    if (type < other.type) {
      return true;
    }
    // 属性编号更大时不再检查正则文本。
    if (type > other.type) {
      return false;
    }
    // 同一属性可用不同捕获组定义不同查询。
    return regex_str < other.regex_str;
  }

  // 只交换属性编号和表达式原文，编译结果保留在本地。
  DENC(OSDPerfMetricSubKeyDescriptor, v, p) {
    DENC_START(1, 1, p);
    denc(v.type, p);
    denc(v.regex_str, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("type", static_cast<uint8_t>(type));
    f->dump_string("regex", regex_str);
  }

  static std::list<OSDPerfMetricSubKeyDescriptor> generate_test_instances() {
    std::list<OSDPerfMetricSubKeyDescriptor> o;
    o.push_back(OSDPerfMetricSubKeyDescriptor());
    o.push_back(OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::CLIENT_ID, ".*"));
    o.push_back(OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::CLIENT_ADDRESS, ".*"));
    o.push_back(OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::POOL_ID, ".*"));
    o.push_back(OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::NAMESPACE, ".*"));
    o.push_back(OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::OSD_ID, ".*"));
    o.push_back(OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::PG_ID, ".*"));
    o.push_back(OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::OBJECT_NAME, ".*"));
    o.push_back(OSDPerfMetricSubKeyDescriptor(OSDPerfMetricSubKeyType::SNAP_ID, ".*"));
    return o;
  }
};
WRITE_CLASS_DENC(OSDPerfMetricSubKeyDescriptor)

std::ostream& operator<<(std::ostream& os,
                         const OSDPerfMetricSubKeyDescriptor &d);

// 多个属性按此顺序共同决定一个请求能否入组。
typedef std::vector<OSDPerfMetricSubKeyDescriptor> OSDPerfMetricKeyDescriptor;

// 专用编码将属性序列和接收时的规则校验放在一起。
template<>
struct denc_traits<OSDPerfMetricKeyDescriptor> {
  // 让查询编解码选用此维度列表实现。
  static constexpr bool supported = true;
  // 属性数量及表达式长度均可能变化。
  static constexpr bool bounded = false;
  // 列表自身不需要连接特性参数。
  static constexpr bool featured = false;
  // 解码规则时要求连续输入缓冲。
  static constexpr bool need_contiguous = true;
  // 用首维大小估算整个列表，不会单独测量更长的后续表达式。
  static void bound_encode(const OSDPerfMetricKeyDescriptor& v, size_t& p) {
    // 给维度数量预留四字节预算，写入时采用变长整数。
    p += sizeof(uint32_t);
    const auto size = v.size();
    // 没有维度时只计入数量开销。
    if (size) {
      size_t per = 0;
      // 通过首个描述符估算单项的编码长度。
      denc(v.front(), per);
      // 将单项估值按维度数累加到查询预算。
      p +=  per * size;
    }
  }
  // 按分组键需要的顺序编码维度及各自规则。
  static void encode(const OSDPerfMetricKeyDescriptor& v,
		     ceph::buffer::list::contiguous_appender& p) {
    // 先写变长数量以界定后续规则个数。
    denc_varint(v.size(), p);
    // 按查询顺序遍历属性，避免改变分组键的位置含义。
    for (auto& i : v) {
      // 逐项交换类型和正则文本。
      denc(i, p);
    }
  }
  // 恢复分组规则，遇到无法取键的维度就舍弃整个列表。
  static void decode(OSDPerfMetricKeyDescriptor& v,
                     ceph::buffer::ptr::const_iterator& p) {
    unsigned num;
    // 从输入读取本次要恢复的维度数。
    denc_varint(num, p);
    // 清掉旧规则，再按输入数量预留空间。
    v.clear();
    v.reserve(num);
    // 每轮恢复并校验一个属性的提取方式。
    for (unsigned i=0; i < num; ++i) {
      OSDPerfMetricSubKeyDescriptor d;
      // 先解出协议中的编号和正则原文。
      denc(d, p);
      // 略过未知属性会把不同请求错误归到一起，因此放弃整组。
      if (!d.is_supported()) {
        // 清除已解出的前缀并立即返回，此处未继续读取后面的维度。
        v.clear();
        return;
      }
      try {
        // 将文本编译为可直接搜索请求属性的正则对象。
        d.regex = d.regex_str.c_str();
      // 表达式无效时清空已有规则并结束本次列表解码。
      } catch (const std::regex_error& e) {
        v.clear();
        return;
      }
      // 取键回调只使用捕获组，单有整体匹配无法产生子键。
      if (d.regex.mark_count() == 0) {
        // 无捕获组与编译失败都留下空的规则列表。
        v.clear();
        return;
      }
      // 保留已编译的规则供后续每个请求复用。
      v.push_back(std::move(d));
    }
  }
};

// OSD 的列编号同时决定计数含义和打包宽度。
enum class PerformanceCounterType : uint8_t {
  // 每个匹配请求计一次。
  OPS = 0,
  // 可写或可执行缓存操作的请求计入写次数。
  WRITE_OPS = 1,
  // 可读请求计入读次数，同一请求可能也计入写次数。
  READ_OPS = 2,
  // 输入和输出字节数相加得到总流量。
  BYTES = 3,
  // 对写或缓存请求累计输入字节数。
  WRITE_BYTES = 4,
  // 对读请求累计输出字节数。
  READ_BYTES = 5,
  // 总延迟以纳秒和样本数成对累计。
  LATENCY = 6,
  // 仅对写或缓存请求累计延迟及次数。
  WRITE_LATENCY = 7,
  // 仅对可读请求累计延迟及次数。
  READ_LATENCY = 8,
};

// 单列描述符决定如何解释分组缓冲中的下一个数值。
struct PerformanceCounterDescriptor {
  // 默认哨兵在支持列表之外，须先指定有效列。
  PerformanceCounterType type = static_cast<PerformanceCounterType>(-1);

  // 在解码列序列时排除本端无法处理的编号。
  bool is_supported() const {
    switch (type) {
    // 操作数、字节数和延迟三类指标均可独立选择读写范围。
    case PerformanceCounterType::OPS:
    case PerformanceCounterType::WRITE_OPS:
    case PerformanceCounterType::READ_OPS:
    case PerformanceCounterType::BYTES:
    case PerformanceCounterType::WRITE_BYTES:
    case PerformanceCounterType::READ_BYTES:
    case PerformanceCounterType::LATENCY:
    case PerformanceCounterType::WRITE_LATENCY:
    case PerformanceCounterType::READ_LATENCY:
      return true;
    default:
      // 未知类型不进入已解码的列向量。
      return false;
    }
  }

  // 解码器先创建尚无有效列号的目标。
  PerformanceCounterDescriptor() {
  }

  // 注册查询时从指标编号直接构造列描述。
  PerformanceCounterDescriptor(PerformanceCounterType type) : type(type) {
  }

  // 按编号为查询列序和限制集合提供排序。
  bool operator<(const PerformanceCounterDescriptor &other) const {
    return type < other.type;
  }

  // OSD 查找采样权重列时使用类型相等判断。
  bool operator==(const PerformanceCounterDescriptor &other) const {
    return type == other.type;
  }

  // 管理器遇到不同类型时跳过请求槽位，保留报告游标。
  bool operator!=(const PerformanceCounterDescriptor &other) const {
    return type != other.type;
  }

  // 单列描述只交换编号，实际数值在分组缓冲内另行编码。
  DENC(PerformanceCounterDescriptor, v, p) {
    DENC_START(1, 1, p);
    denc(v.type, p);
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("type", static_cast<uint8_t>(type));
  }

  static std::list<PerformanceCounterDescriptor> generate_test_instances() {
    std::list<PerformanceCounterDescriptor> o;
    o.push_back(PerformanceCounterDescriptor());
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::OPS));
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::WRITE_OPS));
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::READ_OPS));
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::BYTES));
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::WRITE_BYTES));
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::READ_BYTES));
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::LATENCY));
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::WRITE_LATENCY));
    o.push_back(PerformanceCounterDescriptor(PerformanceCounterType::READ_LATENCY));
    return o;
  }

  // 追加一列数值，只有延迟需要额外的样本数。
  void pack_counter(const PerformanceCounter &c, ceph::buffer::list *bl) const;
  // 按类型推进分组游标，单值列不会写第二分量。
  void unpack_counter(ceph::buffer::list::const_iterator& bl,
                      PerformanceCounter *c) const;
};
WRITE_CLASS_DENC(PerformanceCounterDescriptor)

std::ostream& operator<<(std::ostream& os,
                         const PerformanceCounterDescriptor &d);

// 列序决定每组计数槽位及其打包宽度。
typedef std::vector<PerformanceCounterDescriptor> PerformanceCounterDescriptors;

// 对整列描述符列表使用带数量前缀的专用格式。
template<>
struct denc_traits<PerformanceCounterDescriptors> {
  // 选用本特化提供的列表读写函数。
  static constexpr bool supported = true;
  // 列数随查询改变，整表没有固定编码长度。
  static constexpr bool bounded = false;
  // 读取类型编号无须协商额外的特性。
  static constexpr bool featured = false;
  // 以连续迭代器消费列表中的描述符。
  static constexpr bool need_contiguous = true;
  // 按列数和固定的单项布局估算描述信息长度。
  static void bound_encode(const PerformanceCounterDescriptors& v, size_t& p) {
    // 为列表长度前缀计入空间。
    p += sizeof(uint32_t);
    const auto size = v.size();
    // 空列表无需估算单列大小。
    if (size) {
      size_t per = 0;
      // 取首个描述符测量版本头和类型编号的开销。
      denc(v.front(), per);
      // 其余列的描述符宽度相同，按数量计入预算。
      p +=  per * size;
    }
  }
  // 将列数与列类型按查询定义写入连续缓冲。
  static void encode(const PerformanceCounterDescriptors& v,
                     ceph::buffer::list::contiguous_appender& p) {
    // 以变长整数标明后续描述符个数。
    denc_varint(v.size(), p);
    // 保持计数向量的列序，便于接收端逐槽对齐。
    for (auto& i : v) {
      // 编码当前列的类型信息，不包含分组值。
      denc(i, p);
    }
  }
  // 逐项读取列号并保留本端认识的描述符。
  static void decode(PerformanceCounterDescriptors& v,
                     ceph::buffer::ptr::const_iterator& p) {
    unsigned num;
    // 输入个数决定需要消费的描述符数量。
    denc_varint(num, p);
    // 清空旧列，预留足以容纳全部已知列的空间。
    v.clear();
    v.reserve(num);
    // 逐项消费，某列未知时仍继续解析后续描述符。
    for (unsigned i=0; i < num; ++i) {
      PerformanceCounterDescriptor d;
      // 解出当前编号后再决定是否保留。
      denc(d, p);
      // 仅筛选描述符，这里不读取各分组的计数字节流。
      if (d.is_supported()) {
        v.push_back(std::move(d));
      }
    }
  }
};

// 指定 OSD 按哪列的权重抽样以及每次抽取多少组。
struct OSDPerfMetricLimit {
  // OSD 在请求列中定位该列，使用数值对的首项作权重。
  PerformanceCounterDescriptor order_by;
  // 每条限制的样本组数，零初值与空限制集合含义不同。
  uint64_t max_count = 0;

  // 默认对象等待调用者填写权重列和样本数。
  OSDPerfMetricLimit() {
  }

  // 将指定列和抽样数量绑定为一条配置。
  OSDPerfMetricLimit(const PerformanceCounterDescriptor &order_by,
                     uint64_t max_count)
    : order_by(order_by), max_count(max_count) {
  }

  // 集合按权重列和数量区分不同订阅的抽样要求。
  bool operator<(const OSDPerfMetricLimit &other) const {
    // 权重列不同时优先按其编号排序。
    if (order_by != other.order_by) {
      return order_by < other.order_by;
    }
    // 相同权重列下仍保留不同的抽样数量。
    return max_count < other.max_count;
  }

  // 先传权重列描述符，再传所需的分组数量。
  DENC(OSDPerfMetricLimit, v, p) {
    DENC_START(1, 1, p);
    denc(v.order_by, p);
    denc(v.max_count, p);
    DENC_FINISH(p);
  }
};
WRITE_CLASS_DENC(OSDPerfMetricLimit)

std::ostream& operator<<(std::ostream& os, const OSDPerfMetricLimit &limit);

// OSD 合并各次抽样选中的键，结果组数可能超过单条限制。
typedef std::set<OSDPerfMetricLimit> OSDPerfMetricLimits;

// 以分组规则和计数列序定义一项可供多个订阅共享的查询。
struct OSDPerfMetricQuery {
  // 为配置表和报告表提供一致的查询顺序。
  bool operator<(const OSDPerfMetricQuery &other) const {
    // 优先比较属性和正则组成的维度序列。
    if (key_descriptor < other.key_descriptor) {
      return true;
    }
    // 维度序列不同就无需继续比较计数列。
    if (key_descriptor > other.key_descriptor) {
      return false;
    }
    // 分组相同时仍区分请求列及其排列顺序。
    return (performance_counter_descriptors <
            other.performance_counter_descriptors);
  }

  // 空查询可供协议解码或注册入口逐步填充。
  OSDPerfMetricQuery() {
  }

  // 复制维度和计数列，供查询作为独立映射键保存。
  OSDPerfMetricQuery(
      const OSDPerfMetricKeyDescriptor &key_descriptor,
      const PerformanceCounterDescriptors &performance_counter_descriptors)
    : key_descriptor(key_descriptor),
      performance_counter_descriptors(performance_counter_descriptors) {
  }

  // 逐维调用请求取键函数，所有维度成功后才能使用结果。
  template <typename L>
  bool get_key(L&& get_sub_key, OSDPerfMetricKey *key) const {
    // 按规则顺序取出每个属性的捕获串。
    for (auto &sub_key_descriptor : key_descriptor) {
      OSDPerfMetricSubKey sub_key;
      // 某个属性不匹配就停止，调用方应丢弃已拼出的部分键。
      if (!get_sub_key(sub_key_descriptor, &sub_key)) {
        return false;
      }
      // 将同一属性的捕获组整体追加到输出键。
      key->push_back(sub_key);
    }
    // 空规则也会成功，此时没有新增分组维度。
    return true;
  }

  // 在查询中先传取键规则，再传分组内的计数布局。
  DENC(OSDPerfMetricQuery, v, p) {
    DENC_START(1, 1, p);
    denc(v.key_descriptor, p);
    denc(v.performance_counter_descriptors, p);
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    encode_json("key_descriptor", key_descriptor, f);
    encode_json("performance_counter_descriptors",
                performance_counter_descriptors, f);
  }

  static std::list<OSDPerfMetricQuery> generate_test_instances() {
    std::list<OSDPerfMetricQuery> o;
    o.push_back(OSDPerfMetricQuery());
    o.push_back(OSDPerfMetricQuery(OSDPerfMetricKeyDescriptor(),
				   PerformanceCounterDescriptors()));
    o.push_back(OSDPerfMetricQuery(OSDPerfMetricKeyDescriptor(),
				   PerformanceCounterDescriptors{
				     PerformanceCounterType::WRITE_OPS,
				     PerformanceCounterType::READ_OPS,
				     PerformanceCounterType::BYTES,
				     PerformanceCounterType::WRITE_BYTES,
				     PerformanceCounterType::READ_BYTES,
				     PerformanceCounterType::LATENCY,
				     PerformanceCounterType::WRITE_LATENCY,
				     PerformanceCounterType::READ_LATENCY}));
    return o;
  }

  // 复制列序给报告，接收端用它确定每列的解包宽度。
  void get_performance_counter_descriptors(
      PerformanceCounterDescriptors *descriptors) const {
    *descriptors = performance_counter_descriptors;
  }

  // 对一个分组按查询顺序执行计数回调，复用已有累计值。
  template <typename L>
  void update_counters(L &&update_counter,
                       PerformanceCounters *counters) const {
    // 从第一列起将槽位与描述符同步推进。
    auto it = counters->begin();
    // 每轮针对一种指标更新同一分组。
    for (auto &descriptor : performance_counter_descriptors) {
      // TODO: optimize
      // 尚无对应槽位时先为该列补一对零值。
      if (it == counters->end()) {
        counters->push_back(PerformanceCounter());
        // 追加可能使原迭代器失效，改用新尾项的位置。
        it = std::prev(counters->end());
      }
      // 由调用方决定按请求计数还是合并已有分组值。
      update_counter(descriptor, &(*it));
      // 即便当前请求未增加该列，也要推进到下一槽位。
      it++;
    }
  }

  // 按列序打包一个分组，缺失的尾列以相应宽度补零。
  void pack_counters(const PerformanceCounters &counters, ceph::buffer::list *bl) const;

  // 确定从请求提取哪些属性以及分组键顺序。
  OSDPerfMetricKeyDescriptor key_descriptor;
  // 决定每组需维护哪些计数以及读取顺序。
  PerformanceCounterDescriptors performance_counter_descriptors;
};
WRITE_CLASS_DENC(OSDPerfMetricQuery)

// 模块以此对象取走一次 OSD 订阅的未读结果。
struct OSDPerfCollector : PerfCollector {
  // 按完整分组键保存各列累加后的数值对。
  std::map<OSDPerfMetricKey, PerformanceCounters> counters;

  // 从基类携带的编号定位独立结果表。
  OSDPerfCollector(MetricQueryID query_id)
    : PerfCollector(query_id) {
  }
};

std::ostream& operator<<(std::ostream& os, const OSDPerfMetricQuery &query);

// 单个 OSD 查询的报告按分组共享一套列布局。
struct OSDPerfMetricReport {
  // 记录各字节流中实际发送的有序计数列。
  PerformanceCounterDescriptors performance_counter_descriptors;
  // 一个分组只保存一份打包值，多条采样限制可命中同一组。
  std::map<OSDPerfMetricKey, ceph::buffer::list> group_packed_performance_counters;

  // 在分组缓冲之前传输描述符，供接收方依次解出变宽列。
  DENC(OSDPerfMetricReport, v, p) {
    DENC_START(1, 1, p);
    denc(v.performance_counter_descriptors, p);
    denc(v.group_packed_performance_counters, p);
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    encode_json("performance_counter_descriptors",
                performance_counter_descriptors, f);
    encode_json("group_packed_performance_counters",
                group_packed_performance_counters, f);
  }

  static std::list<OSDPerfMetricReport> generate_test_instances() {
    std::list<OSDPerfMetricReport> o;
    o.emplace_back();
    o.emplace_back();
    o.back().performance_counter_descriptors.push_back(
        PerformanceCounterDescriptor(PerformanceCounterType::OPS));
    o.back().performance_counter_descriptors.push_back(
        PerformanceCounterDescriptor(PerformanceCounterType::WRITE_OPS));
    o.back().performance_counter_descriptors.push_back(
        PerformanceCounterDescriptor(PerformanceCounterType::READ_OPS));
    return o;
  }
};
WRITE_CLASS_DENC(OSDPerfMetricReport)

#endif // OSD_PERF_METRIC_H_

