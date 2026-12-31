// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MGR_METRIC_TYPES_H
#define CEPH_MGR_METRIC_TYPES_H

#include <boost/variant/static_visitor.hpp>

#include <list>
#include <map>
#include <variant>

#include "common/Formatter.h"
#include "include/denc.h"
#include "include/ceph_features.h"
#include "mgr/OSDPerfMetricTypes.h"
#include "mgr/MDSPerfMetricTypes.h"

// 报告先传固定类型编号，接收端据此选择后续数据布局。
enum class MetricReportType {
  // 编号零对应按 OSD 查询组织的报告表。
  METRIC_REPORT_TYPE_OSD = 0,
  // 编号一对应附带滞后秩集合的 MDS 报告。
  METRIC_REPORT_TYPE_MDS = 1,
};

// 将 OSD 查询结果封装为通用报告的一种载荷。
struct OSDMetricPayload {
  // 编码访问器从具体类型取协议编号，不依赖变体下标。
  static const MetricReportType METRIC_REPORT_TYPE = MetricReportType::METRIC_REPORT_TYPE_OSD;
  // 每个查询对应一份含分组字节流的报告。
  std::map<OSDPerfMetricQuery, OSDPerfMetricReport> report;

  // 解码前先构造空报告表。
  OSDMetricPayload() {
  }
  // 允许已有的 OSD 报告表直接转换成变体所需的载荷。
  OSDMetricPayload(const std::map<OSDPerfMetricQuery, OSDPerfMetricReport> &report)
    : report(report) {
  }

  // 第一版载荷只交换查询到报告的映射。
  DENC(OSDMetricPayload, v, p) {
    DENC_START(1, 1, p);
    denc(v.report, p);
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    f->open_array_section("report");
    for (auto& i : report) {
      f->open_object_section("query");
      i.first.dump(f);
      f->close_section();
      f->open_object_section("report");
      i.second.dump(f);
      f->close_section();
    }
    f->close_section();
  }
  static std::list<OSDMetricPayload> generate_test_instances() {
    std::list<OSDMetricPayload> ls;
    ls.push_back(OSDMetricPayload());
    return ls;
  }
};

// 将 MDS 的分组数值和时效信息作为整体传递。
struct MDSMetricPayload {
  // 该标记让管理器选择 MDS 收集器。
  static const MetricReportType METRIC_REPORT_TYPE = MetricReportType::METRIC_REPORT_TYPE_MDS;
  // 报告级滞后集合只存一份，供各查询共用。
  MDSPerfMetricReport metric_report;

  // 先创建空的 MDS 报告供访问器填充。
  MDSMetricPayload() {
  }
  // 复制完整报告，保留即使没有查询结果也存在的滞后信息。
  MDSMetricPayload(const MDSPerfMetricReport &metric_report)
    : metric_report(metric_report) {
  }

  // 版本封装内委托 MDS 报告自身交换两个字段。
  DENC(MDSMetricPayload, v, p) {
    DENC_START(1, 1, p);
    denc(v.metric_report, p);
    DENC_FINISH(p);
  }
  void dump(ceph::Formatter *f) const {
    metric_report.dump(f);
  }
  static std::list<MDSMetricPayload> generate_test_instances() {
    std::list<MDSMetricPayload> ls;
    ls.push_back(MDSMetricPayload());
    return ls;
  }
};

// 未选择有效报告类型时使用占位载荷。
struct UnknownMetricPayload {
  // 保留正常 OSD 和 MDS 编号之外的哨兵值。
  static const MetricReportType METRIC_REPORT_TYPE = static_cast<MetricReportType>(-1);

  // 默认消息在获得真实报告前可持有此空对象。
  UnknownMetricPayload() { }

  // 未知格式没有可用的编解码路径，访问时直接终止。
  DENC(UnknownMetricPayload, v, p) {
    ceph_abort();
  }

  void dump(ceph::Formatter *f) const {
    ceph_abort();
  }
};

WRITE_CLASS_DENC(OSDMetricPayload)
WRITE_CLASS_DENC(MDSMetricPayload)
WRITE_CLASS_DENC(UnknownMetricPayload)

// 每次报告仅携带一种具体载荷，接收端据此分派。
typedef std::variant<OSDMetricPayload,
		     MDSMetricPayload,
		     UnknownMetricPayload> MetricPayload;

// 将具体报告的协议标记和正文依次追加到同一缓冲。
class EncodeMetricPayloadVisitor : public boost::static_visitor<void> {
public:
  // 借用外层消息的输出缓冲，访问结束后由消息继续写入。
  explicit EncodeMetricPayloadVisitor(ceph::buffer::list &bl) : m_bl(bl) {
  }

  // 由变体当前分支推导正文类型和对应的编码函数。
  template <typename MetricPayload>
  inline void operator()(const MetricPayload &payload) const {
    using ceph::encode;
    // 类型在消息中固定占用一个无符号三十二位整数。
    encode(static_cast<uint32_t>(MetricPayload::METRIC_REPORT_TYPE), m_bl);
    // 正文紧跟编号，内部字段由具体载荷的版本决定。
    encode(payload, m_bl);
  }

private:
  // 保存引用以便访问器副本仍写入原消息。
  ceph::buffer::list &m_bl;
};

// 在外层读完编号后，按选定的报告类型消费正文。
class DecodeMetricPayloadVisitor : public boost::static_visitor<void> {
public:
  // 共享外层游标，使解码后的位置反映实际正文长度。
  DecodeMetricPayloadVisitor(ceph::buffer::list::const_iterator &iter) : m_iter(iter) {
  }

  // 访问可写分支，将结果直接填入消息持有的对象。
  template <typename MetricPayload>
  inline void operator()(MetricPayload &payload) const {
    using ceph::decode;
    // 从编号之后开始解码，不重复读取类型。
    decode(payload, m_iter);
  }

private:
  // 引用由消息解码方持有，访问器不另存字节流。
  ceph::buffer::list::const_iterator &m_iter;
};

// 作为管理器上报消息中的可选字段承载带类型的报告。
struct MetricReportMessage {
  // 保存分派时需要的具体报告对象。
  MetricPayload payload;

  // 无实参时先占位，发送前应换成可编码的载荷。
  MetricReportMessage(const MetricPayload &payload = UnknownMetricPayload())
    : payload(payload) {
  }

  // 供外层消息按对端协商特性决定是否写入可选报告。
  bool should_encode(uint64_t features) const {
    // 对端缺少 Pacific 特性时省略 MDS 报告。
    if (!HAVE_FEATURE(features, SERVER_PACIFIC) &&
	std::get_if<MDSMetricPayload>(&payload)) {
      return false;
    }
    // 此检查只过滤不兼容的 MDS 分支，不验证占位载荷。
    return true;
  }

  // 外层完成特性判断后才访问具体报告进行编码。
  void encode(ceph::buffer::list &bl) const {
    std::visit(EncodeMetricPayloadVisitor(bl), payload);
  }

  // 按线上编号构造目标分支，再让访问器读取正文。
  void decode(ceph::buffer::list::const_iterator &iter) {
    using ceph::decode;

    uint32_t metric_report_type;
    // 先取出固定宽度的报告编号以确定后续布局。
    decode(metric_report_type, iter);

    switch (static_cast<MetricReportType>(metric_report_type)) {
    // OSD 分支准备接收按查询索引的分组报告。
    case MetricReportType::METRIC_REPORT_TYPE_OSD:
      payload = OSDMetricPayload();
      break;
    // MDS 分支还要接收所有查询共用的滞后秩。
    case MetricReportType::METRIC_REPORT_TYPE_MDS:
      payload = MDSMetricPayload();
      break;
    // 未知编号落入占位分支，随后访问会终止，无法跳过未知正文。
    default:
      payload = UnknownMetricPayload();
      break;
  }

  // 复用已前移的迭代器填充当前分支。
  std::visit(DecodeMetricPayloadVisitor(iter), payload);
  }
  void dump(ceph::Formatter *f) const {
    f->open_object_section("payload");
    if (const OSDMetricPayload* osdPayload = std::get_if<OSDMetricPayload>(&payload)) {
      osdPayload->dump(f);
    } else if (const MDSMetricPayload* mdsPayload = std::get_if<MDSMetricPayload>(&payload)) {
      mdsPayload->dump(f);
    } else if (const UnknownMetricPayload* unknownPayload = std::get_if<UnknownMetricPayload>(&payload)) {
      unknownPayload->dump(f);
    } else {
      ceph_abort();
    }
    f->close_section();
  }
  static std::list<MetricReportMessage> generate_test_instances() {
    std::list<MetricReportMessage> ls;
    ls.push_back(MetricReportMessage(OSDMetricPayload()));
    ls.push_back(MetricReportMessage(MDSMetricPayload()));
    return ls;
  }
};

WRITE_CLASS_ENCODER(MetricReportMessage);

// variant for sending configure message to mgr clients

// 下行配置使用独立的类型编号来选择查询格式。
enum MetricConfigType : uint32_t {
  // OSD 分支描述对象请求的分组与采样限制。
  METRIC_CONFIG_TYPE_OSD = 0,
  // MDS 分支描述文件系统指标的分组与计数列。
  METRIC_CONFIG_TYPE_MDS = 1,
};

// 将 OSD 查询及其限制表封装为配置载荷。
struct OSDConfigPayload {
  // 编码时使用固定的 OSD 配置编号。
  static const MetricConfigType METRIC_CONFIG_TYPE = MetricConfigType::METRIC_CONFIG_TYPE_OSD;
  // 同一查询的不同采样条件合并在一个集合中。
  std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> config;

  // 空表可作为配置解码的目标。
  OSDConfigPayload() {
  }
  // 允许将独立的 OSD 查询表转换为通用配置分支。
  OSDConfigPayload(const std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> &config)
    : config(config) {
  }

  // 在版本边界内交换整张查询表，保留每条查询的限制集合。
  DENC(OSDConfigPayload, v, p) {
    DENC_START(1, 1, p);
    denc(v.config, p);
    DENC_FINISH(p);
  }
};

// 将管理器汇总的 MDS 查询快照交给指标聚合器。
struct MDSConfigPayload {
  // 接收端凭该编号选择 MDS 的查询描述符。
  static const MetricConfigType METRIC_CONFIG_TYPE = MetricConfigType::METRIC_CONFIG_TYPE_MDS;
  // 协议携带限制集合，当前 MDS 聚合器按查询键保留或移除数据。
  std::map<MDSPerfMetricQuery, MDSPerfMetricLimits> config;

  // 默认空表可表示没有需要保留的查询。
  MDSConfigPayload() {
  }
  // 从收集器返回的快照复制配置，发送期间无须持收集器锁。
  MDSConfigPayload(const std::map<MDSPerfMetricQuery, MDSPerfMetricLimits> &config)
    : config(config) {
  }

  // 第一版配置交换完整映射，接收端据此重建查询集合。
  DENC(MDSConfigPayload, v, p) {
    DENC_START(1, 1, p);
    denc(v.config, p);
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    f->open_object_section("config");
    for (auto& i : config) {
      f->dump_object("query", i.first);
      f->open_object_section("limits");
      for (auto& j : i.second) {
        f->dump_object("limit", j);
      }
      f->close_section();
    }
    f->close_section();
  }
  static std::list<MDSConfigPayload> generate_test_instances() {
    std::list<MDSConfigPayload> ls;
    ls.emplace_back();
    return ls;
  }
};

// 配置类型尚未确定时用空对象占位。
struct UnknownConfigPayload {
  // 哨兵编号不对应任何已知守护进程配置。
  static const MetricConfigType METRIC_CONFIG_TYPE = static_cast<MetricConfigType>(-1);

  // 供默认配置消息在解码前持有。
  UnknownConfigPayload() { }

  // 没有未知配置的正文格式，尝试编解码会终止进程。
  DENC(UnknownConfigPayload, v, p) {
    ceph_abort();
  }
};

WRITE_CLASS_DENC(OSDConfigPayload)
WRITE_CLASS_DENC(MDSConfigPayload)
WRITE_CLASS_DENC(UnknownConfigPayload)

// 配置分派只访问当前选中的守护进程类型。
typedef std::variant<OSDConfigPayload,
		     MDSConfigPayload,
		     UnknownConfigPayload> ConfigPayload;

// 为下行配置写入类型前缀和匹配的查询表。
class EncodeConfigPayloadVisitor : public boost::static_visitor<void> {
public:
  // 绑定外层配置消息正在追加的缓冲。
  explicit EncodeConfigPayloadVisitor(ceph::buffer::list &bl) : m_bl(bl) {
  }

  // 由具体配置分支选择编号和序列化实现。
  template <typename ConfigPayload>
  inline void operator()(const ConfigPayload &payload) const {
    using ceph::encode;
    // 先写三十二位配置编号，接收端可据此构造目标表。
    encode(static_cast<uint32_t>(ConfigPayload::METRIC_CONFIG_TYPE), m_bl);
    // 再写当前分支的配置正文，保留查询和限制的关联。
    encode(payload, m_bl);
  }

private:
  // 访问器借用消息缓冲，写入结果由调用方持有。
  ceph::buffer::list &m_bl;
};

// 使用配置编号已选定的分支来还原查询表。
class DecodeConfigPayloadVisitor : public boost::static_visitor<void> {
public:
  // 绑定指向配置正文起点的迭代器。
  DecodeConfigPayloadVisitor(ceph::buffer::list::const_iterator &iter) : m_iter(iter) {
  }

  // 按实际分支类型就地填充可写配置。
  template <typename ConfigPayload>
  inline void operator()(ConfigPayload &payload) const {
    using ceph::decode;
    // 消费正文时同步推进外层迭代器。
    decode(payload, m_iter);
  }

private:
  // 保存游标引用，避免解码结束后外层仍指向正文起点。
  ceph::buffer::list::const_iterator &m_iter;
};

// 供管理器配置消息携带按守护进程类型区分的查询快照。
struct MetricConfigMessage {
  // 保存待发送或刚解出的具体配置。
  ConfigPayload payload;

  // 无配置参数时以占位对象开始，解码时再替换。
  MetricConfigMessage(const ConfigPayload &payload = UnknownConfigPayload())
    : payload(payload) {
  }

  // 由外层配置消息在发送前检查对端的特性位。
  bool should_encode(uint64_t features) const {
    // 对端不支持 Pacific 时不写 MDS 查询配置。
    if (!HAVE_FEATURE(features, SERVER_PACIFIC) &&
	std::get_if<MDSConfigPayload>(&payload)) {
      return false;
    }
    // 其他分支通过此特性检查，调用方仍须提供有效配置。
    return true;
  }

  // 访问当前配置分支，依次写入协议编号和正文。
  void encode(ceph::buffer::list &bl) const {
    std::visit(EncodeConfigPayloadVisitor(bl), payload);
  }

  // 先选出对应的查询表类型，再从同一游标解码表内容。
  void decode(ceph::buffer::list::const_iterator &iter) {
    using ceph::decode;

    uint32_t metric_config_type;
    // 读出下行配置编号，不能从查询内容猜测类型。
    decode(metric_config_type, iter);

    switch (metric_config_type) {
    // 为对象请求的分组规则准备 OSD 查询表。
    case MetricConfigType::METRIC_CONFIG_TYPE_OSD:
      payload = OSDConfigPayload();
      break;
    // 为文件系统指标准备 MDS 查询表。
    case MetricConfigType::METRIC_CONFIG_TYPE_MDS:
      payload = MDSConfigPayload();
      break;
    // 未知配置进入占位分支，后续解码将终止。
    default:
      payload = UnknownConfigPayload();
      break;
  }

  // 此时游标已越过编号，访问器从正文开始读取。
  std::visit(DecodeConfigPayloadVisitor(iter), payload);
  }
};

WRITE_CLASS_ENCODER(MetricConfigMessage);

#endif // CEPH_MGR_METRIC_TYPES_H
