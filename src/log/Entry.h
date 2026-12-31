// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef __CEPH_LOG_ENTRY_H
#define __CEPH_LOG_ENTRY_H

#include "include/compat.h"

#include "log/LogClock.h"

#include "common/StackStringStream.h"
#include "common/Thread.h"

#include "boost/container/small_vector.hpp"

#include <pthread.h>

#include <string_view>


namespace ceph {
namespace logging {

// 日志头在产生日志的线程中采集，正文由各派生类提供只读视图。
class Entry {
public:
  // 时间点随条目携带采样精度，延迟输出时仍可还原小数位数。
  using time = log_time;
  // 线程名按固定的十六字节缓冲保存，避免依赖线程退出后的查询。
  using thread_name_t = std::array<char, 16>;

  // 每条记录都必须有优先级和所属子系统。
  Entry() = delete;
  // 在正文写入前记录现场，排队耗时不会计入时间戳。
  Entry(short pr, short sub) :
    // 读取所有条目共用的实时时钟。
    m_stamp(clock().now()),
    // 保存生产者标识，后台线程输出时沿用此值。
    m_thread(pthread_self()),
    m_prio(pr),
    m_subsys(sub)
  {
    // 立即复制当前线程名，后续改名不会修改这条记录。
    ceph_pthread_getname(m_thread_name.data(), m_thread_name.size());
  }
  // 从任意派生条目复制基类时只取得日志头。
  Entry(const Entry &) = default;
  // 复用条目时可单独覆盖整组元数据。
  Entry& operator=(const Entry &) = default;
  // 移动基类仍保留原始采样时间与线程身份。
  Entry(Entry &&e) = default;
  // 移动赋值只涉及头部，正文归派生类管理。
  Entry& operator=(Entry &&e) = default;
  // 经基类销毁时也要释放派生类持有的正文资源。
  virtual ~Entry() = default;

  // 视图借用当前正文，跨线程排队前必须取得独立副本。
  virtual std::string_view strv() const = 0;
  // 返回正文字节数，不计输出端补写的时间前缀和换行。
  virtual std::size_t size() const = 0;

  // 保存构造时的墙上时间，供文本和结构化后端分别转换。
  time m_stamp;
  // 刷新时以该标识关联近期线程名。
  pthread_t m_thread;
  // 前者是日志详细级别，后者用于索引子系统阈值表。
  short m_prio, m_subsys;
  // 先将名称缓冲清零，再由平台接口填入生产者名称。
  thread_name_t m_thread_name{};

  // 所有生产者通过同一实例选择粗粒度或精细采样。
  static log_clock& clock() {
    static log_clock clock;
    return clock;
  }
};

/* This should never be moved to the heap! Only allocate this on the stack. See
 * CachedStackStringStream for rationale.
 */
// 流式日志在调用者栈上组装，提交后即可结束借用。
class MutableEntry : public Entry {
public:
  // 未指定级别和子系统时无法初始化日志头。
  MutableEntry() = delete;
  // 先捕获生产现场，再由成员取得可写流。
  MutableEntry(short pr, short sub) : Entry(pr, sub) {}
  // 缓存流由本次构造独占，禁止复制借用关系。
  MutableEntry(const MutableEntry&) = delete;
  MutableEntry& operator=(const MutableEntry&) = delete;
  // 禁止转移栈上记录，提交时由队列读取其内容。
  MutableEntry(MutableEntry&&) = delete;
  MutableEntry& operator=(MutableEntry&&) = delete;
  // 成员析构时若线程缓存仍可用且未满就归还流，否则释放它。
  ~MutableEntry() override = default;

  // 日志宏把各个插入运算的结果写入同一个流。
  std::ostream& get_ostream() {
    return *cos;
  }

  // 提交期间直接查看流中已写入的字节。
  std::string_view strv() const override {
    return cos->strv();
  }
  // 以已写范围计长，排除流缓冲的空闲容量。
  std::size_t size() const override {
    return cos->strv().size();
  }

private:
  // 从本线程缓存取流并重置，缓存无可用项时另行分配。
  CachedStackStringStream cos;
};

// 队列和历史环持有正文副本，生产者可在提交返回后复用原缓冲。
class ConcreteEntry : public Entry {
public:
  // 队列槽位由实际提交的条目构造。
  ConcreteEntry() = delete;
  // 即使提交参数是基类右值，也由此构造函数复制日志头和正文。
  ConcreteEntry(const Entry& e) : Entry(e) {
    // 在源条目仍存活时取得连续字节范围。
    auto strv = e.strv();
    // 按正文长度预留空间，长消息可以超出内联容量。
    str.reserve(strv.size());
    // 按范围复制，正文中间的零字节也会保留。
    str.insert(str.end(), strv.begin(), strv.end());
  }
  // 从基类覆盖已有记录时同时替换元数据和正文。
  ConcreteEntry& operator=(const Entry& e) {
    // 先更新产生时间、线程和级别等头部信息。
    Entry::operator=(e);
    // 通过虚接口读取源条目的实际存储。
    auto strv = e.strv();
    // 容量足够时可继续使用原有分配。
    str.reserve(strv.size());
    // 替换整个有效范围，短消息不会留下旧正文尾部。
    str.assign(strv.begin(), strv.end());
    return *this;
  }
  // 在容器间转移具体条目时复制头部并移动正文容器。
  ConcreteEntry(ConcreteEntry&& e) noexcept : Entry(e), str(std::move(e.str)) {}
  // 历史环覆盖已有槽位时可用移动赋值接收新记录。
  ConcreteEntry& operator=(ConcreteEntry&& e) {
    // 覆盖旧槽位对应的生产现场。
    Entry::operator=(e);
    // 交接正文后不能继续使用源条目的旧视图。
    str = std::move(e.str);
    return *this;
  }
  // 槽位销毁时由容器释放仍持有的外部分配。
  ~ConcreteEntry() override = default;

  // 输出端按长度借用正文，无需尾部终止符。
  std::string_view strv() const override {
    return std::string_view(str.data(), str.size());
  }
  // 返回实际需要复制到输出缓冲的字节数。
  std::size_t size() const override {
    return str.size();
  }

private:
  // 每条记录内联容纳一千零二十四字节，超出后由容器扩容。
  boost::container::small_vector<char, 1024> str;
};

// 策略日志可直接把格式化结果追加到带前缀的字节序列。
class StringEntry : public Entry {
public:
  // 调用者必须同时提供日志头参数和起始前缀。
  StringEntry() = delete;
  // 复制前缀后即可独立追加，调用者无需维持前缀视图的寿命。
  StringEntry(short pr, short sub, std::string_view prefix)
      : Entry(pr, sub), str(prefix.begin(), prefix.end()) {}
  // 析构时释放格式化期间扩展的存储。
  ~StringEntry() override = default;

  // 复制时连同前缀和已追加的内容一起保留。
  StringEntry(const StringEntry&) = default;
  StringEntry& operator=(const StringEntry&) = default;
  // 移动时由成员接管正文，已有视图不能随之转交。
  StringEntry(StringEntry&&) = default;
  StringEntry& operator=(StringEntry&&) = default;

  // 入队时一次读取前缀和格式化正文。
  std::string_view strv() const override {
    return std::string_view(str.data(), str.size());
  }
  // 统计包含前缀在内的有效字节。
  std::size_t size() const override {
    return str.size();
  }

  // 给格式化器提供尾插位置，避免中间字符串。
  auto get_inserter() {
    return std::back_inserter(str);
  }

private:
  // 前缀和后续字符共用一千零二十四字节的内联空间。
  boost::container::small_vector<char, 1024> str;
};
}
}

#endif
