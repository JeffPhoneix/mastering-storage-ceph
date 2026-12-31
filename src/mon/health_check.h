// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>
#include <map>
#include <string>

#include "include/container_ios.h"
#include "include/health.h"
#include "include/types.h"
#include "include/utime.h"
#include "common/CanHasPrint.h"
#include "common/Formatter.h"
#include "common/dout.h"

// 记录一个健康检查代码对应的告警内容，代码本身由外层映射保存。
struct health_check_t {
  // 严重程度由添加检查的服务指定，合并同名条目时保留接收方的值。
  health_status_t severity;
  // 摘要概括整项告警，按摘要静音时还用它识别告警变化。
  std::string summary;
  // 明细按追加顺序保存，多个来源可以分别提供说明。
  std::list<std::string> detail;
  // 受影响对象数由报告方填写，不能从明细行数推断。
  int64_t count = 0;

  // 检查项采用兼容第一版的布局，新增计数放在原有字段之后。
  DENC(health_check_t, v, p) {
    DENC_START(2, 1, p);
    // 固定顺序保留严重程度、摘要和明细，供新旧两版共用。
    denc(v.severity, p);
    denc(v.summary, p);
    denc(v.detail, p);
    // 第一版没有计数字段，解码时跳过它，新建对象沿用零初值。
    if (struct_v >= 2) {
      denc(v.count, p);
    }
    DENC_FINISH(p);
  }

  // 比较完整报告，明细顺序或计数变化也会使检查项不相等。
  friend bool operator==(const health_check_t& l,
			 const health_check_t& r) {
    return l.severity == r.severity &&
      l.summary == r.summary &&
      l.detail == r.detail &&
      l.count == r.count;
  }
  // 复用完整比较，确保差异检测也包含新增的计数。
  friend bool operator!=(const health_check_t& l,
			 const health_check_t& r) {
    return !(l == r);
  }

  void print(std::ostream& os) const {
    os << "hc"
       << "(" << summary
       << " count=" << count
       << ")";
  }

  void dump(ceph::Formatter *f, bool want_detail=true) const {
    f->dump_stream("severity") << severity;

    f->open_object_section("summary");
    f->dump_string("message", summary);
    f->dump_int("count", count);
    f->close_section();

    if (want_detail) {
      f->open_array_section("detail");
      for (auto& p : detail) {
	f->open_object_section("detail_item");
	f->dump_string("message", p);
	f->close_section();
      }
      f->close_section();
    }
  }

  static std::list<health_check_t> generate_test_instances() {
    std::list<health_check_t> ls;
    ls.emplace_back();
    ls.back().severity = HEALTH_WARN;
    ls.emplace_back();
    ls.back().severity = HEALTH_ERR;
    ls.back().summary = "summarization";
    ls.back().detail = {"one", "two", "three"};
    ls.back().count = 42;
    return ls;
  }
};
WRITE_CLASS_DENC(health_check_t)


// 保存一条静音规则，HealthMonitor 周期性核对到期时间和告警变化。
struct health_mute_t {
  // 以检查代码关联当前告警，多个来源合并后使用同一个代码。
  std::string code;
  // 这里保存绝对到期时刻，零时间表示不按时间解除。
  utime_t ttl;
  // 粘性静音跳过告警消失和内容变化检查，仍受到期时间限制。
  bool sticky = false;
  // 非粘性静音的计数为零时，摘要变化会解除静音。
  std::string summary;
  // 非零计数是比较基准，数量下降则下调基准，超过基准则解除静音。
  int64_t count;

  // 把静音规则和判断变化所需的基准一起保存，恢复后可继续比较。
  DENC(health_mute_t, v, p) {
    DENC_START(1, 1, p);
    // 先保存目标与有效期，再保存粘性选择及摘要、计数快照。
    denc(v.code, p);
    denc(v.ttl, p);
    denc(v.sticky, p);
    denc(v.summary, p);
    denc(v.count, p);
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("code", code);
    if (ttl != utime_t()) {
      f->dump_stream("ttl") << ttl;
    }
    f->dump_bool("sticky", sticky);
    f->dump_string("summary", summary);
    f->dump_int("count", count);
  }

  static std::list<health_mute_t> generate_test_instances() {
    std::list<health_mute_t> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().code = "OSD_DOWN";
    ls.back().ttl = utime_t(1, 2);
    ls.back().sticky = true;
    ls.back().summary = "foo bar";
    ls.back().count = 2;
    return ls;
  }
};
WRITE_CLASS_DENC(health_mute_t)

// 按检查代码汇总服务报告，支持单项更新和多来源合并。
struct health_check_map_t {
  // 同一代码只保留一个检查项，各来源的明细可汇入该项。
  std::map<std::string,health_check_t> checks;

  // 整体编码代码到检查项的映射，每个值仍使用自身版本。
  DENC(health_check_map_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.checks, p);
    DENC_FINISH(p);
  }

  // PaxosMap 每轮从空表创建待提交的检查结果，避免把已消失的告警带到下一轮。
  static constexpr bool is_ephemeral() {
    return true;
  }

  void print(std::ostream& os) const {
    os << "health_check_map_t"
       << "("
       << checks
       << ")";
  }

  void dump(ceph::Formatter *f) const {
    for (auto& [code, check] : checks) {
      f->dump_object(code, check);
    }
  }

  static std::list<health_check_map_t> generate_test_instances() {
    std::list<health_check_map_t> ls;

    ls.emplace_back();
    ls.emplace_back();
    {
      auto& d = ls.back().add("FOO", HEALTH_WARN, "foo", 2);
      d.detail.push_back("a");
      d.detail.push_back("b");
    }
    {
      auto& d = ls.back().add("BAR", HEALTH_ERR, "bar!", 3);
      d.detail.push_back("c");
      d.detail.push_back("d");
      d.detail.push_back("e");
    }
    return ls;
  }

  // 丢弃当前所有检查项，重新收集时不会累加上轮明细。
  void clear() {
    checks.clear();
  }
  // 只看是否还有检查代码，计数为零的告警也占一项。
  bool empty() const {
    return checks.empty();
  }
  // 交换两份完整报告，原内容转交给对方持有。
  void swap(health_check_map_t& other) {
    checks.swap(other.checks);
  }

  // 新建唯一代码并返回可写引用，供调用方继续追加明细。
  health_check_t& add(const std::string& code,
		      health_status_t severity,
		      const std::string& summary,
		      int64_t count) {
    // 重复添加属于调用错误，需要累加时应使用 get_or_add。
    ceph_assert(checks.count(code) == 0);
    // 确认无旧记录后才创建条目，初始计数直接取本次报告值。
    health_check_t& r = checks[code];
    r.severity = severity;
    r.summary = summary;
    r.count = count;
    return r;
  }
  // 同一代码可分批报告，保留旧明细并累加数量。
  health_check_t& get_or_add(const std::string& code,
			     health_status_t severity,
			     const std::string& summary,
			     int64_t count) {
    // 不存在时默认构造，已有条目则沿用原来的明细和累计数。
    health_check_t& r = checks[code];
    // 严重程度和摘要采用这次传入的值，不比较两次的严重程度。
    r.severity = severity;
    r.summary = summary;
    // 新条目从零起算，已有条目把参数作为增量。
    r.count += count;
    return r;
  }

  // 合并另一份报告，同名项沿用接收方摘要和严重程度。
  void merge(const health_check_map_t& o) {
    // 按来源中的每个检查代码独立合并。
    for (auto& [code, check] : o.checks) {
      // 首次出现就复制完整记录，已存在时返回原条目的位置。
      auto [it, new_check] = checks.try_emplace(code, check);
      // 只有冲突项需要追加明细，避免把刚复制的内容计算两次。
      if (!new_check) {
        // merge details, and hope the summary matches!
        // 来源明细接在已有明细之后，重复文字也会保留。
        it->second.detail.insert(
          it->second.detail.end(),
          check.detail.begin(),
          check.detail.end());
        // 按来源报告的数量累加，即使没有明细也要计数。
        it->second.count += check.count;
      }
    }
  }

  // 同时比较代码集合与每个检查项的完整内容。
  friend bool operator==(const health_check_map_t& l,
			 const health_check_map_t& r) {
    return l.checks == r.checks;
  }
  // 任一代码增删或对应检查项变化都会使整份报告不同。
  friend bool operator!=(const health_check_map_t& l,
			 const health_check_map_t& r) {
    return !(l == r);
  }
};
WRITE_CLASS_DENC(health_check_map_t)
