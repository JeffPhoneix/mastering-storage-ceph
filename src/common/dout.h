// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2010 Sage Weil <sage@newdream.net>
 * Copyright (C) 2010 Dreamhost
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_DOUT_H
#define CEPH_DOUT_H

#include <fmt/core.h> // for FMT_VERSION
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include <ostream>
#include <type_traits>

#include "common/CanHasPrint.h"
#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#ifdef WITH_CRIMSON
#include <seastar/util/log.hh>
#include "crimson/common/log.h"
#include "crimson/common/config_proxy.h"
#include <sstream>
#else
#include "global/global_context.h"
#include "common/ceph_context.h"
#include "common/config.h"
#include "log/Log.h"
#endif

// 紧急输出直接写标准错误流，调用方无需提供日志上下文。
extern void dout_emergency(const char * const str);
// 字符串重载按对象长度写出，可直接接收临时字符串。
extern void dout_emergency(const std::string &str);

// intentionally conflict with endl
// 用专门的占位类型拦截误用的无限定名 endl。
class _bad_endl_use_dendl_t { public: _bad_endl_use_dendl_t(int) {} };
static const _bad_endl_use_dendl_t endl = 0;
// 流插入命中占位类型时终止执行，避免遗漏日志条目的提交步骤。
inline std::ostream& operator<<(std::ostream& out, _bad_endl_use_dendl_t) {
  ceph_abort_msg("you are using the wrong endl.. use std::endl or dendl");
  return out;
}

// 让业务对象同时提供日志上下文、过滤所用的子系统和前缀生成方式。
class DoutPrefixProvider {
public:
  // 在当前条目的流上追加前缀并返回可继续写入的流。
  virtual std::ostream& gen_prefix(std::ostream& out) const = 0;
  // 返回借用的上下文，常规日志路径用它查配置和提交条目。
  virtual CephContext *get_cct() const = 0;
  // 子系统编号决定使用哪组收集级别。
  virtual unsigned get_subsys() const = 0;
  // 支持通过接口指针析构派生提供者。
  virtual ~DoutPrefixProvider() {}
};

// 流插入委托给具体对象，格式化适配器也可复用同一前缀。
inline std::ostream &operator<<(
  std::ostream &lhs, const DoutPrefixProvider &dpp) {
  return dpp.gen_prefix(lhs);
}
#if FMT_VERSION >= 90000
template <> struct fmt::formatter<DoutPrefixProvider> : fmt::ostream_formatter {};
#endif

// a prefix provider with empty prefix
// 只提供日志归属信息，适用于没有额外前缀的调用点。
class NoDoutPrefix : public DoutPrefixProvider {
  // 借用上下文，提供者不会延长其生命周期。
  CephContext *const cct;
  // 固定子系统编号，后续每次查询使用同一归属。
  const unsigned subsys;
 public:
  // 构造时绑定调用方选定的上下文和子系统。
  NoDoutPrefix(CephContext *cct, unsigned subsys) : cct(cct), subsys(subsys) {}

  // 原样返回条目流，正文从当前位置开始写入。
  std::ostream& gen_prefix(std::ostream& out) const override { return out; }
  // 取回构造时绑定的日志上下文。
  CephContext *get_cct() const override { return cct; }
  // 返回保存的编号供动态过滤使用。
  unsigned get_subsys() const override { return subsys; }
};

// a prefix provider with static (const char*) prefix
// 在固定日志归属上附加一段可复用的文本。
class DoutPrefix : public NoDoutPrefix {
  // 仅保留指针，前缀字符存储须覆盖每次输出。
  const char *const prefix;
 public:
  // 复用基类的上下文和子系统，派生类只保存前缀地址。
  DoutPrefix(CephContext *cct, unsigned subsys, const char *prefix)
    : NoDoutPrefix(cct, subsys), prefix(prefix) {}

  // 先写入固定文本，再把同一流交回正文写入方。
  std::ostream& gen_prefix(std::ostream& out) const override {
    return out << prefix;
  }
};

// a prefix provider that composes itself on top of another
// 包装已有提供者，在保留日志归属的同时扩充前缀。
class DoutPrefixPipe : public DoutPrefixProvider {
  // 被包装对象必须在组合前缀使用期间保持有效。
  const DoutPrefixProvider& dpp;
 public:
  // 按引用连接上一层，避免复制或截断派生对象。
  DoutPrefixPipe(const DoutPrefixProvider& dpp) : dpp(dpp) {}

  // 固定先写被包装对象再写当前层的顺序，派生类只负责新增部分。
  std::ostream& gen_prefix(std::ostream& out) const override final {
    // 先让已有提供者写出原前缀。
    dpp.gen_prefix(out);
    // 在同一条目中续写当前层信息。
    add_prefix(out);
    return out;
  }
  // 复用上一层上下文，使整条消息提交到同一日志实例。
  CephContext *get_cct() const override { return dpp.get_cct(); }
  // 沿用上层子系统的收集策略。
  unsigned get_subsys() const override { return dpp.get_subsys(); }

  // 派生类在此追加自己的业务标识。
  virtual void add_prefix(std::ostream& out) const = 0;
};

// helpers
namespace ceph::dout {

// 用类型标记运行期才确定的子系统或级别，供宏选择过滤接口。
template<typename T>
struct dynamic_marker_t {
  // 左值转发时这里可以是引用，标记本身不负责延长引用目标的寿命。
  T value;
  // constexpr ctor isn't needed as it's an aggregate type
  // 传给普通过滤接口或日志条目时恢复原来的值或引用。
  constexpr operator T() const { return value; }
};

// 转发实参并保留其类型信息，使宏能识别非常量参数。
template<typename T>
constexpr dynamic_marker_t<T> need_dynamic(T&& t) {
  return dynamic_marker_t<T>{ std::forward<T>(t) };
}

// 未包装的类型默认走常量模板参数路径。
template<typename T>
struct is_dynamic : public std::false_type {};

// 命中包装类型后选择接收运行期参数的过滤重载。
template<typename T>
struct is_dynamic<dynamic_marker_t<T>> : public std::true_type {};

} // ceph::dout

// generic macros
// 默认前缀直接给出条目流，业务文件可重定义它来追加标识。
#define dout_prefix *_dout

// Crimson 按本地配置过滤，收集时用字符串流组装消息，再交给对应的 Seastar 日志器。
// 常规路径只要子系统或级别带动态标记就运行期查配置，否则用模板重载过滤。
// 通过过滤后才创建可写条目并执行流表达式，未收集时正文参数不会求值。
// 常规路径的 dendl 刷新条目流并提交，队列复制正文后局部流即可销毁。
// 队列积压时提交线程可能等待刷新线程腾出空间，提交返回不表示已经写入文件。
#ifdef WITH_CRIMSON
#define dout_impl(cct, sub, v)                                          \
  do {                                                                  \
    if (crimson::common::local_conf()->subsys.should_gather(sub, v)) {  \
      seastar::logger& _logger = crimson::get_logger(sub);              \
      const auto _lv = v;                                               \
      std::ostringstream _out;                                          \
      std::ostream* _dout = &_out;
#define dendl_impl                              \
     "";                                        \
      _logger.log(crimson::to_log_level(_lv),   \
                  "{}", _out.str().c_str());    \
    }                                           \
  } while (0)
#else
#define dout_impl(cct, sub, v)						\
  do {									\
  const bool should_gather = [&](const auto cctX, auto sub_, auto v_) {	\
    /* The check is performed on `sub_` and `v_` to leverage the C++'s 	\
     * guarantee on _discarding_ one of blocks of `if constexpr`, which	\
     * includes also the checks for ill-formed code (`should_gather<>`	\
     * must not be feed with non-const expresions), BUT ONLY within	\
     * a template (thus the generic lambda) and under the restriction	\
     * it's dependant on a parameter of this template).			\
     * GCC prior to v14 was not enforcing these restrictions. */	\
    if constexpr (ceph::dout::is_dynamic<decltype(sub_)>::value ||	\
		  ceph::dout::is_dynamic<decltype(v_)>::value) {	\
      return cctX->_conf->subsys.should_gather(sub, v);			\
    } else {								\
      constexpr auto sub_helper = static_cast<decltype(sub_)>(sub);	\
      constexpr auto v_helper = static_cast<decltype(v_)>(v);		\
      /* The parentheses are **essential** because commas in angle	\
       * brackets are NOT ignored on macro expansion! A language's	\
       * limitation, sorry. */						\
      return (cctX->_conf->subsys.template should_gather<sub_helper,	\
							 v_helper>());	\
    }									\
  }(cct, sub, v);							\
									\
  if (should_gather) {							\
    ceph::logging::MutableEntry _dout_e(v, sub);                        \
    static_assert(std::is_convertible<decltype(&*cct), 			\
				      CephContext* >::value,		\
		  "provided cct must be compatible with CephContext*"); \
    auto _dout_cct = cct;						\
    std::ostream* _dout = &_dout_e.get_ostream();

#define dendl_impl std::flush;                                          \
    _dout_cct->_log->submit_entry(std::move(_dout_e));                  \
  }                                                                     \
  } while (0)
#endif	// WITH_CRIMSON

// 显式子系统名拼成编号，前缀仍由当前文件决定。
#define lsubdout(cct, sub, v)  dout_impl(cct, ceph_subsys_##sub, v) dout_prefix
// 沿用文件指定的子系统和前缀，调用方提供上下文与级别。
#define ldout(cct, v)  dout_impl(cct, dout_subsys, v) dout_prefix
// 错误消息固定使用公共子系统和负一级。
#define lderr(cct) dout_impl(cct, ceph_subsys_, -1) dout_prefix

// 提供者为空时跳过整条消息，否则用指定子系统过滤并由提供者生成前缀。
#define ldpp_subdout(dpp, sub, v) 						\
  if (decltype(auto) pdpp = (dpp); pdpp) /* workaround -Wnonnull-compare for 'this' */ \
    dout_impl(pdpp->get_cct(), ceph_subsys_##sub, v) \
      pdpp->gen_prefix(*_dout)

// 只求值一次提供者表达式，其子系统编号经动态标记传给过滤逻辑。
#define ldpp_dout(dpp, v) 						\
  if (decltype(auto) pdpp = (dpp); pdpp) /* workaround -Wnonnull-compare for 'this' */ \
    dout_impl(pdpp->get_cct(), ceph::dout::need_dynamic(pdpp->get_subsys()), v) \
      pdpp->gen_prefix(*_dout)

// 通用入口直接写条目流，绕过当前文件定制的前缀。
#define lgeneric_subdout(cct, sub, v) dout_impl(cct, ceph_subsys_##sub, v) *_dout
// 未指定子系统的通用消息共享公共子系统配置。
#define lgeneric_dout(cct, v) dout_impl(cct, ceph_subsys_, v) *_dout
// 通用错误入口同时固定公共子系统和负一级。
#define lgeneric_derr(cct) dout_impl(cct, ceph_subsys_, -1) *_dout

// 只预查收集条件，便于调用方跳过昂贵的消息准备工作。
#define ldlog_p1(cct, sub, lvl)                 \
  (cct->_conf->subsys.should_gather((sub), (lvl)))

// 结束宏同时关闭收集分支并完成对应后端的提交。
#define dendl dendl_impl

#endif
