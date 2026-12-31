// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <sstream>

// 集群日志条目携带的优先级，供接收端区分消息类别。
typedef enum {
  // 调试记录使用零值。
  CLOG_DEBUG = 0,
  // 常规运行信息。
  CLOG_INFO = 1,
  // 安全相关事件单独分类。
  CLOG_SEC = 2,
  // 尚可继续工作的告警。
  CLOG_WARN = 3,
  // 错误级别会影响日志通道的本地输出级别。
  CLOG_ERROR = 4,
  // 无法归类时以负值区别于已知级别。
  CLOG_UNKNOWN = -1,
} clog_type;

// 将一串流插入操作汇集到同一条临时日志中。
class OstreamTemp
{
public:
  // 接收端在临时对象析构期间消费其缓冲区。
  class OstreamTempSink {
  public:
    // 流仅在回调期间可借用，需要延后使用的内容应另存。
    virtual void do_log(clog_type prio, std::stringstream& ss) = 0;
    // 允许通过接收端接口销毁具体实现。
    virtual ~OstreamTempSink() {}
  };
  // 绑定消息级别和借用的接收端，后者需存活到提交结束。
  OstreamTemp(clog_type type_, OstreamTempSink *parent_);
  // 默认移动会移动流内容，原对象的裸指针不会自动清空。
  OstreamTemp(OstreamTemp &&rhs) = default;
  // 析构时检查是否还有可提交的内容。
  ~OstreamTemp();

  // 首次插入后返回内部流，后续插入沿用同一缓冲区。
  template<typename T>
  std::ostream& operator<<(const T& rhs)
  {
    return ss << rhs;
  }

private:
  // 记录构造时选定的级别，提交时原样传回。
  clog_type type;
  // 这里只借用接收端，空指针令析构跳过回调。
  OstreamTempSink *parent;
  // 每个临时对象独占一份待提交文本。
  std::stringstream ss;
};

// 同时支持提交已有的流和按级别创建临时流。
class LoggerSinkSet : public OstreamTemp::OstreamTempSink {
public:
  // 将已组装的文本作为普通信息提交。
  virtual void info(std::stringstream &s) = 0;
  // 用告警级别消费已有的流。
  virtual void warn(std::stringstream &s) = 0;
  // 为已收集的错误文本选择错误级别。
  virtual void error(std::stringstream &s) = 0;
  // 将已有内容归入安全事件。
  virtual void sec(std::stringstream &s) = 0;
  // 将现成的调试内容交给通道。
  virtual void debug(std::stringstream &s) = 0;
  // 为链式写入创建普通信息缓冲区。
  virtual OstreamTemp info() = 0;
  // 返回析构时提交告警的临时对象。
  virtual OstreamTemp warn() = 0;
  // 让后续插入的文本沿用错误级别。
  virtual OstreamTemp error() = 0;
  // 为安全事件保留独立的临时流。
  virtual OstreamTemp sec() = 0;
  // 返回绑定调试级别的写入对象。
  virtual OstreamTemp debug() = 0;
  // 接收临时对象的整段流，LogChannel 会按行拆出非空消息。
  virtual void do_log(clog_type prio, std::stringstream& ss) = 0;
  // 接收已成形的字符串，具体通道在此决定投递目标。
  virtual void do_log(clog_type prio, const std::string& ss) = 0;
  // 允许经由通用日志接口释放通道实现。
  virtual ~LoggerSinkSet() {};
};
