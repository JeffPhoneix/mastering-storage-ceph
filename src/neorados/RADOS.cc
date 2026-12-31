// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat <contact@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <boost/asio/associated_executor.hpp>
#include <boost/asio/error.hpp>
#include <optional>
#include <deque>
#include <queue>
#include <string_view>

#include <boost/asio/execution/context.hpp>

#include <boost/asio/any_completion_handler.hpp>
#include <boost/asio/append.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/consign.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/execution_context.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/query.hpp>
#include <boost/asio/strand.hpp>

#include <boost/system/error_code.hpp>

#include "common/async/service.h"

#define BOOST_BIND_NO_PLACEHOLDERS

#include <boost/intrusive_ptr.hpp>

#include <fmt/format.h>

#include "include/any.h"
#include "include/ceph_fs.h"

#include "common/ceph_context.h"
#include "common/ceph_argparse.h"
#include "common/common_init.h"
#include "common/hobject.h"
#include "common/EventTrace.h"
#include "log/Log.h"

#include "global/global_init.h"

#include "osd/osd_types.h"
#include "osdc/error_code.h"

#include "neorados/RADOSImpl.h"
#include "include/neorados/RADOS.hpp"

using namespace std::literals;

namespace asio = boost::asio;
namespace bc = boost::container;
namespace bs = boost::system;
namespace cb = ceph::buffer;

namespace async = ceph::async;

namespace neorados {
// Object

// 默认对象名为空，先核对内联空间的大小和对齐，再原位构造内部对象。
Object::Object() {
  static_assert(impl_size >= sizeof(object_t));
  static_assert(alignof(decltype(impl)) >= alignof(object_t));
  new (&impl) object_t();
}

// 从以空字符结尾的名称构造自有对象名。
Object::Object(const char* s) {
  static_assert(impl_size >= sizeof(object_t));
  static_assert(alignof(decltype(impl)) >= alignof(object_t));
  new (&impl) object_t(s);
}

// 按视图长度构造对象名，调用者无需保留视图。
Object::Object(std::string_view s) {
  static_assert(impl_size >= sizeof(object_t));
  static_assert(alignof(decltype(impl)) >= alignof(object_t));
  new (&impl) object_t(s);
}

// 接管临时字符串中的名称存储。
Object::Object(std::string&& s) {
  static_assert(impl_size >= sizeof(object_t));
  static_assert(alignof(decltype(impl)) >= alignof(object_t));
  new (&impl) object_t(std::move(s));
}

// 复制左值名称，后续修改原字符串不影响对象标识。
Object::Object(const std::string& s) {
  static_assert(impl_size >= sizeof(object_t));
  static_assert(alignof(decltype(impl)) >= alignof(object_t));
  new (&impl) object_t(s);
}

// 内联存储不会自动析构其中的对象，需显式释放名称。
Object::~Object() {
  reinterpret_cast<object_t*>(&impl)->~object_t();
}

// 在新句柄中独立构造同名对象。
Object::Object(const Object& o) {
  static_assert(impl_size >= sizeof(object_t));
  static_assert(alignof(decltype(impl)) >= alignof(object_t));
  new (&impl) object_t(*reinterpret_cast<const object_t*>(&o.impl));
}
// 已有内部对象直接接受名称副本。
Object& Object::operator =(const Object& o) {
  *reinterpret_cast<object_t*>(&impl) =
    *reinterpret_cast<const object_t*>(&o.impl);
  return *this;
}
// 在新存储中移动构造内部标识。
Object::Object(Object&& o) {
  static_assert(impl_size >= sizeof(object_t));
  static_assert(alignof(decltype(impl)) >= alignof(object_t));
  new (&impl) object_t(std::move(*reinterpret_cast<object_t*>(&o.impl)));
}
// 将源名称移入已经构造的目标。
Object& Object::operator =(Object&& o) {
  *reinterpret_cast<object_t*>(&impl) =
    std::move(*reinterpret_cast<object_t*>(&o.impl));
  return *this;
}

// 返回借用名称的视图，原对象销毁或改名后不能依赖它。
Object::operator std::string_view() const {
  return std::string_view(reinterpret_cast<const object_t*>(&impl)->name);
}

// 对象排序沿用内部名称顺序，不考虑所在池。
bool operator <(const Object& lhs, const Object& rhs) {
  return (*reinterpret_cast<const object_t*>(&lhs.impl) <
	  *reinterpret_cast<const object_t*>(&rhs.impl));
}
// 比较名称时允许两者相同。
bool operator <=(const Object& lhs, const Object& rhs) {
  return (*reinterpret_cast<const object_t*>(&lhs.impl) <=
	  *reinterpret_cast<const object_t*>(&rhs.impl));
}
// 按内部对象顺序判断左侧是否不早于右侧。
bool operator >=(const Object& lhs, const Object& rhs) {
  return (*reinterpret_cast<const object_t*>(&lhs.impl) >=
	  *reinterpret_cast<const object_t*>(&rhs.impl));
}
// 判定严格后继方向时也使用内部对象的比较规则。
bool operator >(const Object& lhs, const Object& rhs) {
  return (*reinterpret_cast<const object_t*>(&lhs.impl) >
	  *reinterpret_cast<const object_t*>(&rhs.impl));
}

// 同名对象在此相等，实际定位还需要另给上下文。
bool operator ==(const Object& lhs, const Object& rhs) {
  return (*reinterpret_cast<const object_t*>(&lhs.impl) ==
	  *reinterpret_cast<const object_t*>(&rhs.impl));
}
// 名称差异足以区分两个对象标识。
bool operator !=(const Object& lhs, const Object& rhs) {
  return (*reinterpret_cast<const object_t*>(&lhs.impl) !=
	  *reinterpret_cast<const object_t*>(&rhs.impl));
}

std::ostream& operator <<(std::ostream& m, const Object& o) {
  return (m << *reinterpret_cast<const object_t*>(&o.impl));
}

// IOContext

// 将对象定位、读版本和写快照上下文分别保存，提交时按操作类型取用。
struct IOContextImpl {
  // 池和命名空间划定范围，键或显式哈希参与放置。
  object_locator_t oloc;
  // 默认读当前对象，指定快照后只改变读请求选取的版本。
  snapid_t snap_seq = CEPH_NOSNAP;
  // 写入携带序列号和快照列表，供存储端维护历史版本。
  SnapContext snapc;
  // 提交时与单次操作的标志按位合并，初始不附加限制。
  int extra_op_flags = 0;
};

// 在公开句柄预留的存储内构造默认定位和快照状态。
IOContext::IOContext() {
  static_assert(impl_size >= sizeof(IOContextImpl));
  static_assert(alignof(decltype(impl)) >= alignof(IOContextImpl));
  new (&impl) IOContextImpl();
}

// 仅指定池时沿用默认命名空间和定位方式。
IOContext::IOContext(std::int64_t pool) : IOContext() {
  set_pool(pool);
}

// 同时设置池、命名空间和定位键，键的设置会取消显式哈希。
IOContext::IOContext(std::int64_t pool, std::string ns, std::string key)
  : IOContext() {
  set_pool(pool);
  set_ns(std::move(ns));
  set_key(std::move(key));
}

// 结束内联实现的生命周期，释放字符串和快照列表。
IOContext::~IOContext() {
  reinterpret_cast<IOContextImpl*>(&impl)->~IOContextImpl();
}

// 复制完整上下文，使后续修改不影响原请求参数。
IOContext::IOContext(const IOContext& rhs) {
  static_assert(impl_size >= sizeof(IOContextImpl));
  static_assert(alignof(decltype(impl)) >= alignof(IOContextImpl));
  new (&impl) IOContextImpl(*reinterpret_cast<const IOContextImpl*>(&rhs.impl));
}

// 用源上下文覆盖已有定位、快照和附加标志。
IOContext& IOContext::operator =(const IOContext& rhs) {
  *reinterpret_cast<IOContextImpl*>(&impl) =
    *reinterpret_cast<const IOContextImpl*>(&rhs.impl);
  return *this;
}

// 移交定位字符串及快照列表，避免逐项复制。
IOContext::IOContext(IOContext&& rhs) {
  static_assert(impl_size >= sizeof(IOContextImpl));
  static_assert(alignof(decltype(impl)) >= alignof(IOContextImpl));
  new (&impl) IOContextImpl(
    std::move(*reinterpret_cast<IOContextImpl*>(&rhs.impl)));
}

// 在已有上下文上接收源对象的内部状态。
IOContext& IOContext::operator =(IOContext&& rhs) {
  *reinterpret_cast<IOContextImpl*>(&impl) =
    std::move(*reinterpret_cast<IOContextImpl*>(&rhs.impl));
  return *this;
}

// 读取定位器中的池编号，无需查询当前映射。
std::int64_t IOContext::get_pool() const {
  return reinterpret_cast<const IOContextImpl*>(&impl)->oloc.pool;
}

// 仅改写目标池，是否存在留给请求路由阶段判断。
void IOContext::set_pool(std::int64_t pool) & {
  reinterpret_cast<IOContextImpl*>(&impl)->oloc.pool = pool;
}

// 临时上下文设置池后仍可继续链式指定命名空间。
IOContext&& IOContext::set_pool(std::int64_t pool) && {
  set_pool(pool);
  return std::move(*this);
}

// 命名空间视图借用定位器中的字符串。
std::string_view IOContext::get_ns() const {
  return reinterpret_cast<const IOContextImpl*>(&impl)->oloc.nspace;
}

// 移入新命名空间，使同名对象能在同一池内隔离。
void IOContext::set_ns(std::string ns) & {
  reinterpret_cast<IOContextImpl*>(&impl)->oloc.nspace = std::move(ns);
}

// 临时上下文接管名称并保留右值调用方式。
IOContext&& IOContext::set_ns(std::string ns) && {
  set_ns(std::move(ns));
  return std::move(*this);
}

// 读取参与放置计算的键，空键时还需考虑显式哈希。
std::string_view IOContext::get_key() const {
  return reinterpret_cast<const IOContextImpl*>(&impl)->oloc.key;
}

// 设置定位键时切回按名称或键计算放置的模式。
void IOContext::set_key(std::string key) & {
  auto& oloc = reinterpret_cast<IOContextImpl*>(&impl)->oloc;
  // 用负一撤销旧哈希，避免同时指定两种定位依据。
  oloc.hash = -1;
  oloc.key = std::move(key);
}

// 链式设置也走同一条清除哈希的路径。
IOContext&& IOContext::set_key(std::string key) && {
  set_key(std::move(key));
  return std::move(*this);
}

// 返回显式放置哈希，负一表示未指定。
std::int64_t IOContext::get_hash() const {
  return reinterpret_cast<const IOContextImpl*>(&impl)->oloc.hash;
}

// 直接给定放置哈希后，旧键不再参与定位。
void IOContext::set_hash(std::int64_t hash) & {
  auto& oloc = reinterpret_cast<IOContextImpl*>(&impl)->oloc;
  oloc.hash = hash;
  // 清空互斥的定位键，避免向下层传递冲突参数。
  oloc.key.clear();
}

// 将哈希设置应用到即将移交的上下文。
IOContext&& IOContext::set_hash(std::int64_t hash) && {
  set_hash(hash);
  return std::move(*this);
}

// 读取读请求要访问的快照编号或当前版本标记。
std::uint64_t IOContext::get_read_snap() const {
  return reinterpret_cast<const IOContextImpl*>(&impl)->snap_seq;
}

// 这里不改写维护历史版本所用的写快照集合。
void IOContext::set_read_snap(std::uint64_t snapid) & {
  reinterpret_cast<IOContextImpl*>(&impl)->snap_seq = snapid;
}

// 链式选择读取版本后返回原上下文。
IOContext&& IOContext::set_read_snap(std::uint64_t snapid) && {
  set_read_snap(snapid);
  return std::move(*this);
}

// 按值导出写快照序列和编号列表，调用方可独立保存。
std::optional<std::pair<std::uint64_t, std::vector<std::uint64_t>>>
IOContext::get_write_snap_context() const {
  auto& snapc = reinterpret_cast<const IOContextImpl*>(&impl)->snapc;
  // 空状态由序列号为零判定，即使列表为空，非零序列仍会返回。
  if (snapc.empty()) {
    return std::nullopt;
  } else {
    // 保持原顺序，将内部快照编号转换为公开的整数类型。
    std::vector<uint64_t> v(snapc.snaps.begin(), snapc.snaps.end());
    return std::make_optional(std::make_pair(uint64_t(snapc.seq), v));
  }
}

// 先验证候选上下文，再替换后续写入使用的状态。
void IOContext::set_write_snap_context(
  std::optional<std::pair<std::uint64_t,
                          std::vector<std::uint64_t>>> _snapc) & {
  auto& snapc = reinterpret_cast<IOContextImpl*>(&impl)->snapc;
  // 未提供值表示显式清除序列号和快照列表。
  if (!_snapc) {
    snapc.clear();
  } else {
    // 在临时对象中保留调用方给出的顺序，不自动排序或去重。
    SnapContext n(_snapc->first, { _snapc->second.begin(), _snapc->second.end()});
    // 序列不得超过上限，列表首项不得大于序列，后续编号须严格递减。
    if (!n.is_valid()) {
      // 校验失败同步抛出参数错误，旧上下文仍可使用。
      throw bs::system_error(EINVAL,
			     bs::system_category(),
			     "Invalid snap context.");

    } else {
      // 只有候选值合法才整体替换原状态。
      snapc = n;
    }
  }
}

// 右值重载复用相同校验，异常时不会返回可继续串接的上下文。
IOContext&& IOContext::set_write_snap_context(
  std::optional<std::pair<std::uint64_t,
                          std::vector<std::uint64_t>>> snapc) && {
  set_write_snap_context(std::move(snapc));
  return std::move(*this);
}

// 只检查上下文附带的满池尝试位，单次操作还可独立设置。
bool IOContext::get_full_try() const {
  const auto ioc = reinterpret_cast<const IOContextImpl*>(&impl);
  return (ioc->extra_op_flags & CEPH_OSD_FLAG_FULL_TRY) != 0;
}

// 控制使用该上下文的请求在满池时是否仍尝试执行。
void IOContext::set_full_try(bool full_try) & {
  auto ioc = reinterpret_cast<IOContextImpl*>(&impl);
  // 置位仅允许尝试，存储端仍可能拒绝。
  if (full_try) {
    ioc->extra_op_flags |= CEPH_OSD_FLAG_FULL_TRY;
  } else {
    // 关闭时只清除此位，保留其他请求标志。
    ioc->extra_op_flags &= ~CEPH_OSD_FLAG_FULL_TRY;
  }
}

// 为临时上下文更新满池策略并继续传递。
IOContext&& IOContext::set_full_try(bool full_try) && {
  set_full_try(full_try);
  return std::move(*this);
}

// 排序只看池、命名空间和键，快照、哈希和标志均不参与。
bool operator <(const IOContext& lhs, const IOContext& rhs) {
  const auto l = reinterpret_cast<const IOContextImpl*>(&lhs.impl);
  const auto r = reinterpret_cast<const IOContextImpl*>(&rhs.impl);

  return (std::tie(l->oloc.pool, l->oloc.nspace, l->oloc.key) <
	  std::tie(r->oloc.pool, r->oloc.nspace, r->oloc.key));
}

// 按定位三元组判断小于或相等，忽略读写版本。
bool operator <=(const IOContext& lhs, const IOContext& rhs) {
  const auto l = reinterpret_cast<const IOContextImpl*>(&lhs.impl);
  const auto r = reinterpret_cast<const IOContextImpl*>(&rhs.impl);

  return (std::tie(l->oloc.pool, l->oloc.nspace, l->oloc.key) <=
	  std::tie(r->oloc.pool, r->oloc.nspace, r->oloc.key));
}

// 以同一字段顺序判断定位三元组的下界。
bool operator >=(const IOContext& lhs, const IOContext& rhs) {
  const auto l = reinterpret_cast<const IOContextImpl*>(&lhs.impl);
  const auto r = reinterpret_cast<const IOContextImpl*>(&rhs.impl);

  return (std::tie(l->oloc.pool, l->oloc.nspace, l->oloc.key) >=
	  std::tie(r->oloc.pool, r->oloc.nspace, r->oloc.key));
}

// 从池号开始按字典序比较，前项相同时才看后项。
bool operator >(const IOContext& lhs, const IOContext& rhs) {
  const auto l = reinterpret_cast<const IOContextImpl*>(&lhs.impl);
  const auto r = reinterpret_cast<const IOContextImpl*>(&rhs.impl);

  return (std::tie(l->oloc.pool, l->oloc.nspace, l->oloc.key) >
	  std::tie(r->oloc.pool, r->oloc.nspace, r->oloc.key));
}

// 相等只表示三个定位字段一致，显式哈希不同也可能相等。
bool operator ==(const IOContext& lhs, const IOContext& rhs) {
  const auto l = reinterpret_cast<const IOContextImpl*>(&lhs.impl);
  const auto r = reinterpret_cast<const IOContextImpl*>(&rhs.impl);

  return (std::tie(l->oloc.pool, l->oloc.nspace, l->oloc.key) ==
	  std::tie(r->oloc.pool, r->oloc.nspace, r->oloc.key));
}

// 仅池号、命名空间或键不同才判为不等。
bool operator !=(const IOContext& lhs, const IOContext& rhs) {
  const auto l = reinterpret_cast<const IOContextImpl*>(&lhs.impl);
  const auto r = reinterpret_cast<const IOContextImpl*>(&rhs.impl);

  return (std::tie(l->oloc.pool, l->oloc.nspace, l->oloc.key) !=
	  std::tie(r->oloc.pool, r->oloc.nspace, r->oloc.key));
}

std::ostream& operator <<(std::ostream& m, const IOContext& o) {
  const auto l = reinterpret_cast<const IOContextImpl*>(&o.impl);
  return (m << l->oloc.pool << ":" << l->oloc.nspace << ":" << l->oloc.key);
}


// Op

// 一次请求可积累多个子操作，写入时间由整笔请求共享。
struct OpImpl {
  // 子操作及各自的输出位置和处理器按下标对应。
  ObjectOperation op;
  // 未指定修改时间时，写提交入口再读取实时时钟。
  std::optional<ceph::real_time> mtime;

  // 初始没有子操作，也没有显式修改时间。
  OpImpl() = default;

  // 禁止复制含有独占完成处理器的子操作集合。
  OpImpl(const OpImpl& rhs) = delete;
  // 移动构造同时转移操作内容和可选时间。
  OpImpl(OpImpl&& rhs)
    : op(std::move(rhs.op)), mtime(std::move(rhs.mtime)) {
    // 重新初始化源操作，避免再次提交已移走的子操作。
    rhs.op = ObjectOperation{};
    // 清除源时间，避免复用时沿用上次写入的时间戳。
    rhs.mtime.reset();
  }

  // 赋值同样不能复制一次性回调。
  OpImpl& operator =(const OpImpl& rhs) = delete;
  // 用源请求替换当前构造内容，源对象恢复为空。
  OpImpl& operator =(OpImpl&& rhs) {
    // 子操作和修改时间必须随同一次赋值转移。
    op = std::move(rhs.op);
    mtime = std::move(rhs.mtime);

    // 显式重建空操作并撤销源时间，移动可选值本身不会清空它。
    rhs.op = ObjectOperation{};
    rhs.mtime.reset();

    return *this;
  }
};

// 检查内联存储布局后创建空的复合操作。
Op::Op() {
  static_assert(Op::impl_size >= sizeof(OpImpl));
  static_assert(alignof(decltype(impl)) >= alignof(OpImpl));
  new (&impl) OpImpl;
}

// 由内部移动构造接管各子操作的结果处理器。
Op::Op(Op&& rhs) {
  new (&impl) OpImpl(std::move(*reinterpret_cast<OpImpl*>(&rhs.impl)));
}
// 公开赋值走析构再构造路径，并未调用内部移动赋值运算符。
Op& Op::operator =(Op&& rhs) {
  // 先释放目标原有操作占用的资源。
  reinterpret_cast<OpImpl*>(&impl)->~OpImpl();
  // 在原存储上重新构造，源对象由内部移动构造清空。
  new (&impl) OpImpl(std::move(*reinterpret_cast<OpImpl*>(&rhs.impl)));
  return *this;
}
// 释放尚未移交的子操作、缓冲区和处理器。
Op::~Op() {
  reinterpret_cast<OpImpl*>(&impl)->~OpImpl();
}

// 要求最后一个子操作排他执行，必须先追加子操作才能设置。
void Op::set_excl() {
  // 底层直接赋值给最后一项，连续调用这些设置函数会覆盖先前的子操作标志。
  reinterpret_cast<OpImpl*>(&impl)->op.set_last_op_flags(CEPH_OSD_OP_FLAG_EXCL);
}
// 用允许失败标志替换最后一项的原标志，使失败后仍可继续执行后续项。
void Op::set_failok() {
  reinterpret_cast<OpImpl*>(&impl)->op.set_last_op_flags(
    CEPH_OSD_OP_FLAG_FAILOK);
}
// 仅提示最后一个子操作采用随机访问模式。
void Op::set_fadvise_random() {
  reinterpret_cast<OpImpl*>(&impl)->op.set_last_op_flags(
    CEPH_OSD_OP_FLAG_FADVISE_RANDOM);
}
// 为最后一次访问提供顺序读写提示。
void Op::set_fadvise_sequential() {
  reinterpret_cast<OpImpl*>(&impl)->op.set_last_op_flags(
    CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL);
}
// 提示最后访问的数据近期还会用到。
void Op::set_fadvise_willneed() {
  reinterpret_cast<OpImpl*>(&impl)->op.set_last_op_flags(
    CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
}
// 提示最后访问的数据近期无需保留。
void Op::set_fadvise_dontneed() {
  reinterpret_cast<OpImpl*>(&impl)->op.set_last_op_flags(
    CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);
}
// 请求最后一个子操作尽量避免污染缓存。
void Op::set_fadvise_nocache() {
  reinterpret_cast<OpImpl*>(&impl)->op.set_last_op_flags(
    CEPH_OSD_OP_FLAG_FADVISE_NOCACHE);
}

// 从字节偏移处比较给定数据，失配位置可通过输出指针取回。
void Op::cmpext(uint64_t off, bufferlist cmp_bl, uint64_t* unmatch) {
  reinterpret_cast<OpImpl*>(&impl)->op.cmpext(off, std::move(cmp_bl), nullptr,
					      unmatch);
}
// 按字符串模式比较扩展属性的原始值。
void Op::cmpxattr(std::string_view name, cmp_op op, const bufferlist& val) {
  reinterpret_cast<OpImpl*>(&impl)->
    op.cmpxattr(name, std::uint8_t(op), CEPH_OSD_CMPXATTR_MODE_STRING, val);
}
// 数值重载使用无符号整数比较，避免按字符串字典序判定。
void Op::cmpxattr(std::string_view name, cmp_op op, std::uint64_t val) {
  bufferlist bl;
  // 先将整数编码成协议载荷，再指定数值比较模式。
  encode(val, bl);
  reinterpret_cast<OpImpl*>(&impl)->
    op.cmpxattr(name, std::uint8_t(op), CEPH_OSD_CMPXATTR_MODE_U64, bl);
}

// 把目标版本作为后续操作在存储端执行的前提。
void Op::assert_version(uint64_t ver) {
  reinterpret_cast<OpImpl*>(&impl)->op.assert_version(ver);
}
// 追加不接收大小和时间的属性查询，借其返回状态检查对象存在性。
void Op::assert_exists() {
  reinterpret_cast<OpImpl*>(&impl)->op.stat(
    nullptr,
    static_cast<ceph::real_time*>(nullptr),
    static_cast<bs::error_code*>(nullptr));
}
// 将多项键值断言编码为一次对象映射比较。
void Op::cmp_omap(const std::vector<cmp_assertion>& assertions) {
  buffer::list bl;
  // 先写入断言数量，让接收端知道需读取多少组条件。
  encode(uint32_t(assertions.size()), bl);
  // 每项按键、值、比较符顺序编码，与输入元组的字段顺序不同。
  for (const auto& [key, op, value] : assertions) {
    encode(key, bl);
    encode(value, bl);
    encode(int(op), bl);
  }
  // 移交编码缓冲区，比较失败交由复合操作报告。
  reinterpret_cast<OpImpl*>(&impl)->op.omap_cmp(std::move(bl), nullptr);
}

// 登记对象类方法及其输出地址，结果缓冲区须保持到异步处理结束。
void Op::exec_impl(std::string_view cls, std::string_view method,
              const bufferlist& inbl,
              cb::list* out,
              bs::error_code* ec) {
  reinterpret_cast<OpImpl*>(&impl)->op.call(cls, method, inbl, ec, out);
}
// 将只需要错误码和返回数据的回调交给该子操作。
void Op::exec_impl(std::string_view cls, std::string_view method,
              const bufferlist& inbl,
              fu2::unique_function<void(bs::error_code,
                                        const cb::list&) &&> f) {
  reinterpret_cast<OpImpl*>(&impl)->op.call(cls, method, inbl, std::move(f));
}
// 这个回调还接收类方法的整数返回值。
void Op::exec_impl(std::string_view cls, std::string_view method,
              const bufferlist& inbl,
              fu2::unique_function<void(bs::error_code, int,
                                        const cb::list&) &&> f) {
  reinterpret_cast<OpImpl*>(&impl)->op.call(cls, method, inbl, std::move(f));
}
// 仅登记错误码输出，调用者无需提供方法结果缓冲区。
void Op::exec_impl(std::string_view cls, std::string_view method,
              const bufferlist& inbl, bs::error_code* ec) {
  reinterpret_cast<OpImpl*>(&impl)->op.call(cls, method, inbl, ec);
}

// 对整个请求启用副本间读负载均衡。
void Op::balance_reads() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_BALANCE_READS;
}
// 提示路由层优先选择位置较近的副本读取。
void Op::localize_reads() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_LOCALIZE_READS;
}
// 要求读取遵循与写入一致的排序约束。
void Op::order_reads_writes() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_RWORDERED;
}
// 请求忽略缓存层处理，作用范围覆盖整组子操作。
void Op::ignore_cache() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_IGNORE_CACHE;
}
// 向存储端请求跳过对象读写锁，不改变客户端自身的锁。
void Op::skiprwlocks() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_SKIPRWLOCKS;
}
// 路由时忽略池的覆盖层设置。
void Op::ignore_overlay() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_IGNORE_OVERLAY;
}
// 只为本次请求设置满池仍尝试执行的标志。
void Op::full_try() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_FULL_TRY;
}
// 传递强制满池操作标志，与普通尝试位分开编码。
void Op::full_force() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_FULL_FORCE;
}
// 设置忽略重定向标志，交由下层解释。
void Op::ignore_redirect() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_IGNORE_REDIRECT;
}
// 要求存储端检查写快照顺序，过旧的上下文可被拒绝。
void Op::ordersnap() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_ORDERSNAP;
}
// 请求保留各子操作的非负返回值和输出数据。
void Op::returnvec() {
  reinterpret_cast<OpImpl*>(&impl)->op.flags |= CEPH_OSD_FLAG_RETURNVEC;
}

// 返回已追加的子操作数，提交入口用零判断是否需要访问集群。
std::size_t Op::size() const {
  return reinterpret_cast<const OpImpl*>(&impl)->op.size();
}

std::ostream& operator <<(std::ostream& m, const Op& o) {
  return m << reinterpret_cast<const OpImpl*>(&o.impl)->op;
}


// ---

// ReadOp / WriteOp

// 按字节偏移和长度追加读取，输出和错误地址由子操作保留至完成。
ReadOp& ReadOp::read(size_t off, uint64_t len, cb::list* out,
		      bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)->op.read(off, len, ec, out);
  return *this;
}

// 按名称读取单个扩展属性，回包时填充对应缓冲区。
ReadOp& ReadOp::get_xattr(std::string_view name, cb::list* out,
			  bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)->op.getxattr(name, ec, out);
  return *this;
}

// 读取对象映射的头部数据，不枚举键值对。
ReadOp& ReadOp::get_omap_header(cb::list* out,
				bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)->op.omap_get_header(ec, out);
  return *this;
}

// 稀疏读分别返回有效区间的字节偏移与长度，以及这些区间的数据。
ReadOp& ReadOp::sparse_read(uint64_t off, uint64_t len, cb::list* out,
			    std::vector<std::pair<std::uint64_t,
			    std::uint64_t>>* extents,
			    bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)->op.sparse_read(off, len, ec, extents, out);
  return *this;
}

// 登记对象字节数和修改时间的输出位置。
ReadOp& ReadOp::stat(std::uint64_t* size, ceph::real_time* mtime,
		     bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)->op.stat(size, mtime, ec);
  return *this;
}

// 从指定键之后分页取键，数量上限按键数计算。
ReadOp& ReadOp::get_omap_keys(std::optional<std::string_view> start_after,
			      std::uint64_t max_return,
			      bc::flat_set<std::string>* keys,
			      bool* done,
			      bs::error_code* ec) & {
  // 此处的 done 直接传给底层截断标志，真表示结果被截断。
  reinterpret_cast<OpImpl*>(&impl)->op.omap_get_keys(start_after, max_return,
						     ec, keys, done);
  return *this;
}

// 将全部扩展属性解码到按名称索引的结果表。
ReadOp& ReadOp::get_xattrs(bc::flat_map<std::string, cb::list>* kv,
			   bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)->op.getxattrs(ec, kv);
  return *this;
}

// 分页读取符合前缀的键值对，起始键本身不包含在本页。
ReadOp& ReadOp::get_omap_vals(std::optional<std::string_view> start_after,
			      std::optional<std::string_view> filter_prefix,
			      uint64_t max_return,
			      bc::flat_map<std::string, cb::list>* kv,
			      bool* done,
			      bs::error_code* ec) & {
  // 结果表与截断标志均由应答处理器填写，后者为真时仍需续查。
  reinterpret_cast<OpImpl*>(&impl)->op.omap_get_vals(start_after, filter_prefix,
						     max_return, ec, kv, done);
  return *this;
}

// 按给定键集查询，避免遍历整个对象映射。
ReadOp& ReadOp::get_omap_vals_by_keys(
  const bc::flat_set<std::string>& keys,
  bc::flat_map<std::string, cb::list>* kv,
  bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)->op.omap_get_vals_by_keys(keys, ec, kv);
  return *this;
}

// 登记观察者列表输出，等待对象应答提供当前注册信息。
ReadOp& ReadOp::list_watchers(std::vector<ObjWatcher>* watchers,
			      bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)-> op.list_watchers(watchers, ec);
  return *this;
}

// 取得对象克隆及快照关系，区别于查询池的命名快照。
ReadOp& ReadOp::list_snaps(SnapSet* snaps,
			   bs::error_code* ec) & {
  reinterpret_cast<OpImpl*>(&impl)->op.list_snaps(snaps, nullptr, ec);
  return *this;
}

// 为三十二位散列选择对应的协议算法编号。
inline uint8_t checksum_op_type(hash_alg::xxhash32_t) {
  return CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH32;
}
// 六十四位散列使用独立编号，返回元素宽度也随算法变化。
inline uint8_t checksum_op_type(hash_alg::xxhash64_t) {
  return CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64;
}
// 将循环冗余校验类型映射到存储端识别的编号。
inline uint8_t checksum_op_type(hash_alg::crc32c_t) {
    return CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C;
}

// 请求存储端按字节区间和分块大小计算校验值。
template<HashAlg T>
ReadOp& ReadOp::checksum(T t, const typename T::init_value& iv,
			 std::uint64_t off, std::uint64_t len,
			 std::uint64_t chunk_size,
			 std::vector<typename T::hash_value>* out,
			 boost::system::error_code* ec) & {
  using ceph::encode;
  buffer::list init_bl;
  // 将选定算法的初值编码为请求载荷。
  encode(iv, init_bl);
  // If this isn't the case we have a programming error
  // 编码宽度必须和算法约定一致，避免存储端误读初值。
  assert(init_bl.length() == sizeof(typename T::init_value));
  // 将算法、初值和区间连同专属解码回调登记到同一子操作。
  reinterpret_cast<OpImpl*>(&impl)->op.
    checksum(checksum_op_type(t), std::move(init_bl),
	     off, len, chunk_size,
	     [out](bs::error_code ec, int, const buffer::list& bl) {
	       // 子操作失败时跳过解码，保留原输出内容。
	       if (!ec) {
		 std::vector<typename T::hash_value> v;
		 auto bi = bl.begin();
		 // 按算法规定的元素类型解出各块结果。
		 decode(v, bi);
		 // 提供输出地址时才移交完整向量。
		 if (out) {
		   *out = std::move(v);
		 };
	       }
	     }, ec);
  return *this;
}

// 为公开接口生成三十二位散列的模板实例。
template
ReadOp& ReadOp::checksum<hash_alg::xxhash32_t>(
  hash_alg::xxhash32_t, const typename hash_alg::xxhash32_t::init_value&,
  std::uint64_t off, std::uint64_t len, std::uint64_t chunk_size,
  std::vector<typename hash_alg::xxhash32_t::hash_value>* out,
  boost::system::error_code* ec) &;
// 六十四位实例按对应宽度解释初值和结果。
template
ReadOp& ReadOp::checksum<hash_alg::xxhash64_t>(
  hash_alg::xxhash64_t, const typename hash_alg::xxhash64_t::init_value&,
  std::uint64_t off, std::uint64_t len, std::uint64_t chunk_size,
  std::vector<typename hash_alg::xxhash64_t::hash_value>* out,
  boost::system::error_code* ec) &;
// 为循环冗余校验提供同一套分块读取接口。
template
ReadOp& ReadOp::checksum<hash_alg::crc32c_t>(
  hash_alg::crc32c_t, const typename hash_alg::crc32c_t::init_value&,
  std::uint64_t off, std::uint64_t len, std::uint64_t chunk_size,
  std::vector<typename hash_alg::crc32c_t::hash_value>* out,
  boost::system::error_code* ec) &;

// WriteOp

// 保存整笔写入的修改时间，此调用本身不增加子操作数。
WriteOp& WriteOp::set_mtime(ceph::real_time t) & {
  auto o = reinterpret_cast<OpImpl*>(&impl);
  o->mtime = t;
  return *this;
}

// 排他创建要求对象尚不存在，冲突由存储端报告。
WriteOp& WriteOp::create(bool exclusive) & {
  reinterpret_cast<OpImpl*>(&impl)->op.create(exclusive);
  return *this;
}

// 将数据移入指定字节偏移的写子操作，实际提交发生在 execute。
WriteOp& WriteOp::write(uint64_t off, bufferlist bl) & {
  reinterpret_cast<OpImpl*>(&impl)->op.write(off, std::move(bl));
  return *this;
}

// 用给定内容替换整个对象的数据，旧尾部不会保留。
WriteOp& WriteOp::write_full(bufferlist bl) & {
  reinterpret_cast<OpImpl*>(&impl)->op.write_full(std::move(bl));
  return *this;
}

// 重复写入给定模式，写入总字节数由 write_len 指定。
WriteOp& WriteOp::writesame(uint64_t off, uint64_t write_len, bufferlist bl) & {
  reinterpret_cast<OpImpl*>(&impl)->op.writesame(off, write_len, std::move(bl));
  return *this;
}

// 把追加位置交由存储端根据对象末尾确定。
WriteOp& WriteOp::append(bufferlist bl) & {
  reinterpret_cast<OpImpl*>(&impl)->op.append(std::move(bl));
  return *this;
}

// 追加删除对象的请求，构造阶段不判断对象是否存在。
WriteOp& WriteOp::remove() & {
  reinterpret_cast<OpImpl*>(&impl)->op.remove();
  return *this;
}

// 将偏移作为截断后的对象字节长度。
WriteOp& WriteOp::truncate(uint64_t off) & {
  reinterpret_cast<OpImpl*>(&impl)->op.truncate(off);
  return *this;
}

// 将指定字节区间置零，无需提交等长的零缓冲区。
WriteOp& WriteOp::zero(uint64_t off, uint64_t len) & {
  reinterpret_cast<OpImpl*>(&impl)->op.zero(off, len);
  return *this;
}

// 删除指定名称的扩展属性，保留其他属性。
WriteOp& WriteOp::rmxattr(std::string_view name) & {
  reinterpret_cast<OpImpl*>(&impl)->op.rmxattr(name);
  return *this;
}

// 将扩展属性值的缓冲区交给写操作保存。
WriteOp& WriteOp::setxattr(std::string_view name,
			   bufferlist bl) & {
  reinterpret_cast<OpImpl*>(&impl)->op.setxattr(name, std::move(bl));
  return *this;
}

// 追加按快照编号恢复对象的操作，与选择读快照相互独立。
WriteOp& WriteOp::rollback(uint64_t snapid) & {
  reinterpret_cast<OpImpl*>(&impl)->op.rollback(snapid);
  return *this;
}

// 批量写入所列键值，未列出的键无需随请求重传。
WriteOp& WriteOp::set_omap(
  const bc::flat_map<std::string, cb::list>& map) & {
  reinterpret_cast<OpImpl*>(&impl)->op.omap_set(map);
  return *this;
}

// 单独替换对象映射头部的数据。
WriteOp& WriteOp::set_omap_header(bufferlist bl) & {
  reinterpret_cast<OpImpl*>(&impl)->op.omap_set_header(std::move(bl));
  return *this;
}

// 追加清空对象映射的操作，无需逐个指定键。
WriteOp& WriteOp::clear_omap() & {
  reinterpret_cast<OpImpl*>(&impl)->op.omap_clear();
  return *this;
}

// 仅移除集合指定的映射键。
WriteOp& WriteOp::rm_omap_keys(const bc::flat_set<std::string>& to_rm) & {
  reinterpret_cast<OpImpl*>(&impl)->op.omap_rm_keys(to_rm);
  return *this;
}

// 将预计对象大小、单次写入大小和访问模式作为分配提示传递。
WriteOp& WriteOp::set_alloc_hint(uint64_t expected_object_size,
				 uint64_t expected_write_size,
				 alloc_hint::alloc_hint_t flags) & {
  using namespace alloc_hint;
  // 逐位核对公开枚举与协议常量，确保组合标志可原样下传。
  static_assert(sequential_write ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_SEQUENTIAL_WRITE));
  static_assert(random_write ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_RANDOM_WRITE));
  static_assert(sequential_read ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_SEQUENTIAL_READ));
  static_assert(random_read ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_RANDOM_READ));
  static_assert(append_only ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_APPEND_ONLY));
  static_assert(immutable ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_IMMUTABLE));
  static_assert(shortlived ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_SHORTLIVED));
  static_assert(longlived ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_LONGLIVED));
  static_assert(compressible ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_COMPRESSIBLE));
  static_assert(incompressible ==
		static_cast<int>(CEPH_OSD_ALLOC_HINT_FLAG_INCOMPRESSIBLE));

  // 两项大小都以字节计，提示本身不写入对象数据。
  reinterpret_cast<OpImpl*>(&impl)->op.set_alloc_hint(expected_object_size,
						      expected_write_size,
						      flags);
  return *this;
}

// RADOS

// 将多次指定的配置路径合成配置解析器接受的列表。
RADOS::Builder& RADOS::Builder::add_conf_file(std::string_view f) {
  // 已有路径时才添加分隔符，首次设置直接保存路径。
  if (conf_files)
    *conf_files += (", " + std::string(f));
  else
    conf_files = std::string(f);
  return *this;
}

// 在库环境中准备配置，构造结果通过完成处理器交付。
void RADOS::Builder::build_(asio::io_context& ioctx,
			    BuildComp c) {
  constexpr auto env = CODE_ENVIRONMENT_LIBRARY;
  CephInitParameters ci(env);
  // 显式名称作为客户端身份，缺省使用管理员名称。
  if (name)
    ci.name.set(CEPH_ENTITY_TYPE_CLIENT, *name);
  else
    ci.name.set(CEPH_ENTITY_TYPE_CLIENT, "admin");
  uint32_t flags = 0;
  // 跳过默认文件和跳过监视器配置是两个独立选项。
  if (no_default_conf)
    flags |= CINIT_FLAG_NO_DEFAULT_CONFIG_FILE;
  // 禁用监视器配置时预初始化也要遵守这一选择。
  if (no_mon_conf)
    flags |= CINIT_FLAG_NO_MON_CONFIG;

  // 接管预初始化返回的已有引用，不额外增加一次引用计数。
  boost::intrusive_ptr<CephContext> cct
  {
    common_preinit(ci, env, flags),
    false //< So the intrusive_ptr adopts the reference we already have
  };
  // 在读取配置文件前应用指定的集群名。
  if (cluster)
    cct->_conf->cluster = *cluster;

  // 同步设置运行期配置，后续引导也会跳过远端取值。
  if (no_mon_conf)
    cct->_conf->no_mon_config = true;

  // TODO: Come up with proper error codes here. Maybe augment the
  // functions with a default bs::error_code* parameter to
  // pass back.
  {
    std::ostringstream ss;
    // 未列出文件时传空指针，由配置标志决定默认查找行为。
    auto r = cct->_conf.parse_config_files(conf_files ? conf_files->data() : nullptr,
					   &ss, flags);
    // 文件解析失败就投递原错误与空句柄，停止后续连接步骤。
    if (r < 0) {
      asio::post(ioctx.get_executor(),
		 asio::append(std::move(c), ceph::to_error_code(r),
			      RADOS{nullptr}));
      return;
    }
  }

  // 文件解析成功后读取环境覆盖项。
  cct->_conf.parse_env(cct->get_module_type());
  // 先应用当前配置，再处理构造器指定的逐项覆盖。
  cct->_conf.apply_changes(nullptr);

  // 按构造器保存的配置项逐个设置，首个失败即终止。
  for (const auto& [n, v] : configs) {
    std::stringstream ss;
    auto r = cct->_conf.set_val(n, v, &ss);
    // 设置失败统一向调用者报告参数无效，不再请求集群配置。
    if (r < 0) {
      asio::post(ioctx.get_executor(),
		 asio::append(std::move(c), ceph::to_error_code(-EINVAL),
			      RADOS{nullptr}));
      return;
    }
  }

  // 允许远端配置时使用临时监视器客户端引导。
  if (!no_mon_conf) {
    MonClient mc_bootstrap(cct.get(), ioctx);
    // TODO This function should return an error code.
    // 正式会话建立前先取监视器映射和集群配置。
    auto err = mc_bootstrap.get_monmap_and_config();
    // 引导失败后异步交回错误，不继续创建对象请求组件。
    if (err < 0) {
      asio::post(ioctx.get_executor(),
		 asio::append(std::move(c), ceph::to_error_code(err),
			      RADOS{nullptr}));
      return;
    }
  }
  if (!cct->_log->is_started()) {
    cct->_log->start();
  }
  // 完成公共上下文初始化，供独立客户端接管。
  common_init_finish(cct.get());

  // 移交上下文和唯一构造回调，后续由映射就绪路径通知成功。
  RADOS::make_with_cct_(
      std::move(cct), ioctx, std::move(c), objecter_admin_socket_name);
}

// 用已初始化的上下文创建会话，等待首张对象存储映射后再交付。
void
RADOS::make_with_cct_(
    boost::intrusive_ptr<CephContext> cct,
    asio::io_context& ioctx,
    BuildComp c,
    const std::optional<std::string>& objecter_admin_socket_name)
{
  try {
    // 将独占的通信实现包装成可由句柄和在途操作共享的客户端。
    auto r = std::make_shared<detail::NeoClient>(std::make_unique<detail::RADOS>(
        ioctx, std::move(cct), objecter_admin_socket_name));
    // 等待期间回调同时持有客户端与构造完成处理器。
    r->objecter->wait_for_osd_map([c = std::move(c),
                                   r = std::move(r)]() mutable {
      // 映射可用后才分派有效句柄，执行器允许时可直接执行回调。
      asio::dispatch(
          asio::append(std::move(c), bs::error_code{}, RADOS{std::move(r)}));
    });
  // 此处仅捕获 Boost 系统异常，标准库异常和内存分配失败未在此转换。
  } catch (const bs::system_error& err) {
    // 将捕获的错误和空句柄排入事件循环，避免返回半初始化对象。
    asio::post(ioctx.get_executor(),
	       asio::append(std::move(c), err.code(), RADOS{nullptr}));
  }
}

// 复用已有 librados 会话，调用方仍需维持原客户端存活。
RADOS RADOS::make_with_librados(librados::Rados& rados) {
  return RADOS{std::make_shared<detail::RadosClient>(rados.client)};
}

// 默认句柄尚未绑定可执行请求的后端。
RADOS::RADOS() = default;

// 接收已有共享后端，构造失败路径可传入空指针。
RADOS::RADOS(std::shared_ptr<detail::Client> impl)
  : impl(std::move(impl)) {}

// 复制句柄共享同一连接和在途请求组件。
RADOS::RADOS(const RADOS&) = default;
// 复制赋值让目标改用源句柄的后端。
RADOS& RADOS::operator =(const RADOS&) = default;

// 移动构造转交后端引用，无需重新认证。
RADOS::RADOS(RADOS&&) = default;
// 移动赋值释放旧引用并接收源句柄的引用。
RADOS& RADOS::operator =(RADOS&&) = default;

// 析构只放下本句柄的引用，在途回调仍可能持有后端。
RADOS::~RADOS() = default;

// 从当前后端取得用于投递异步工作的执行器。
RADOS::executor_type RADOS::get_executor() const {
  return impl->ioctx.get_executor();
}

// 返回借用的事件循环，生命周期由后端或外部创建者管理。
asio::io_context& RADOS::get_io_context() {
  return impl->ioctx;
}

// 公开读入口已把执行器工作守卫和客户端引用绑定到完成令牌。
void RADOS::execute_(Object o, IOContext _ioc, ReadOp _op,
		     cb::list* bl,
		     ReadOp::Completion c, version_t* objver,
		     const blkin_trace_info *trace_info,
		     std::uint64_t subsystem) {
  // 没有子操作时直接分派成功，不查询对象也不填写版本号。
  if (_op.size() == 0) {
    asio::dispatch(asio::append(std::move(c), bs::error_code{}));
    return;
  }
  // 从按值传入的对象和上下文中取得本次读取的定位参数。
  auto oid = reinterpret_cast<const object_t*>(&o.impl);
  auto ioc = reinterpret_cast<const IOContextImpl*>(&_ioc.impl);
  auto op = reinterpret_cast<OpImpl*>(&_op.impl);
  // 单次请求标志与上下文附加位取并集。
  auto flags = op->op.flags | ioc->extra_op_flags;

  ZTracer::Trace trace;
  if (trace_info) {
    ZTracer::Trace parent_trace("", nullptr, trace_info);
    trace.init("rados execute", &impl->objecter->trace_endpoint, &parent_trace);
  }

  trace.event("init");
  // 将操作序列及完成处理器移交给 Objecter，读版本取自读快照。
  impl->objecter->read(
    // 整体输出缓冲区与子操作各自的输出地址可同时存在。
    *oid, ioc->oloc, std::move(op->op), ioc->snap_seq, bl, flags,
    // 版本地址由调用方保管至完成，这里不请求数据偏移或额外特性。
    std::move(c), objver, nullptr /* data_offset */, 0 /* features */, &trace,
    subsystem);

  // 到此仅能确认提交路径返回，不能推断数据已填入输出缓冲区。
  trace.event("submitted");
}

// 写入口将复合操作直接交给 Objecter，完成通知沿 Asio 处理器返回。
void RADOS::execute_(Object o, IOContext _ioc, WriteOp _op,
		     WriteOp::Completion c, version_t* objver,
		     const blkin_trace_info *trace_info,
		     std::uint64_t subsystem) {
  // 没有子操作便按成功分派，即使设置了修改时间也不会发出写入。
  if (_op.size() == 0) {
    asio::dispatch(asio::append(std::move(c), bs::error_code{}));
    return;
  }
  // 提取目标名称、定位参数和即将转交的复合写操作。
  auto oid = reinterpret_cast<const object_t*>(&o.impl);
  auto ioc = reinterpret_cast<const IOContextImpl*>(&_ioc.impl);
  auto op = reinterpret_cast<OpImpl*>(&_op.impl);
  // 两级标志按位合并，单次请求不会清除上下文已经置位的选项。
  auto flags = op->op.flags | ioc->extra_op_flags;
  ceph::real_time mtime;
  // 显式修改时间优先，缺省取提交时的实时时钟。
  if (op->mtime)
    mtime = *op->mtime;
  else
    mtime = ceph::real_clock::now();

  ZTracer::Trace trace;
  if (trace_info) {
    ZTracer::Trace parent_trace("", nullptr, trace_info);
    trace.init("rados execute", &impl->objecter->trace_endpoint, &parent_trace);
  }

  trace.event("init");
  // Objecter 接管操作和回调，先登记到会话，再按路由状态决定是否立即发送。
  impl->objecter->mutate(
    // 写请求携带完整写快照上下文，读快照编号不参与这次调用。
    *oid, ioc->oloc, std::move(op->op), ioc->snapc,
    mtime, flags,
    // 应答路径先回填可选版本并处理各子结果，再经关联执行器分派整笔写的状态。
    std::move(c), objver, osd_reqid_t{}, &trace, subsystem);
  // 提交返回不保证写入成功，允许重试的临时错误可由 Objecter 重新提交。
  trace.event("submitted");
}

// 从当前监视器会话读取集群唯一标识。
boost::uuids::uuid RADOS::get_fsid() const noexcept {
  return impl->monclient.get_fsid().uuid;
}

// 先用本地映射解析池名，首次未命中才等待更新。
void RADOS::lookup_pool_(std::string name, LookupPoolComp c)
{
  // I kind of want to make lookup_pg_pool return
  // std::optional<int64_t> since it can only return one error code.
  // 共享锁保护本次查表，返回池号后释放，不跨异步等待持锁。
  int64_t ret = impl->objecter->with_osdmap(
    std::mem_fn(&OSDMap::lookup_pg_pool_name),
    name);
  // 负值可能源于映射滞后，将名称和回调保留到刷新结束。
  if (ret < 0) {
    impl->objecter->wait_for_latest_osdmap(
      [name = std::move(name), c = std::move(c),
       objecter = impl->objecter](bs::error_code ec) mutable {
	// 等待回调未直接转发刷新错误，最终结果取决于第二次查表。
	int64_t ret =
	  objecter->with_osdmap([&](const OSDMap &osdmap) {
	    return osdmap.lookup_pg_pool_name(name);
	  });
	// 再次未命中才报告池不存在，附带的零值不能作为有效结果使用。
	if (ret < 0)
	  asio::dispatch(asio::append(std::move(c),
				      make_error_code(osdc_errc::pool_dne),
				      std::int64_t(0)));
	else
	  // 刷新后命中就分派新查得的池编号。
	  asio::dispatch(asio::append(std::move(c), bs::error_code{}, ret));
      });
  } else {
    // 首次命中也通过执行器排队交付，不在查询栈内直接回调。
    asio::post(get_executor(),
	       asio::append(std::move(c), bs::error_code{}, ret));
  }
}


// 查询追加写的字节对齐要求，区分池不存在和无需对齐。
std::optional<uint64_t> RADOS::get_pool_alignment(int64_t pool_id)
{
  return impl->objecter->with_osdmap(
    [pool_id](const OSDMap &o) -> std::optional<uint64_t> {
      // 当前映射没有该池时同步抛出找不到条目的错误。
      if (!o.have_pg_pool(pool_id)) {
	throw bs::system_error(
	  ENOENT, bs::system_category(),
	  "Cannot find pool in OSDMap.");
      // 仅要求对齐追加的池才返回具体粒度。
      } else if (o.get_pg_pool(pool_id)->requires_aligned_append()) {
	return o.get_pg_pool(pool_id)->required_alignment();
      } else {
	// 空值表示池存在且没有此项约束。
	return std::nullopt;
      }
    });
}

// 在一次映射读取中生成池编号和名称的独立副本。
void RADOS::list_pools_(LSPoolsComp c) {
  asio::dispatch(asio::append(std::move(c),
			      impl->objecter->with_osdmap(
				[&](OSDMap& o) {
				  std::vector<std::pair<std::int64_t, std::string>> v;
				  // 遍历映射内各池，按编号取同一版本中的名称。
				  for (auto p : o.get_pools())
				    v.push_back(std::make_pair(p.first,
							       o.get_pool_name(p.first)));
				  return v;
				})));
}

// 按池号和快照名创建池级快照，完成接口只返回状态。
void RADOS::create_pool_snap_(std::int64_t pool,
			      std::string snap_name,
			      SimpleOpComp c)
{
  // 让执行器在等待快照操作回调时仍有未完成工作。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 将快照名交给 Objecter，并把中间回调绑定到受跟踪的执行器。
  impl->objecter->create_pool_snap(
    pool, snap_name,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c)](bs::error_code e, const bufferlist&) mutable {
	// 忽略额外应答载荷，将创建结果分派给调用者。
	asio::dispatch(asio::append(std::move(c), e));
      }));
}

// 申请由调用者管理的快照编号，后续写上下文需另行设置。
void RADOS::allocate_selfmanaged_snap_(int64_t pool,
				       SMSnapComp c) {
  // 在编号分配完成之前维持事件循环的工作计数。
  auto e = asio::prefer(
    get_executor(),
    asio::execution::outstanding_work.tracked);

  // 按池申请编号，无需提供池级快照名。
  impl->objecter->allocate_selfmanaged_snap(
    pool,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c)](bs::error_code e, snapid_t snap) mutable {
	// 错误和分配结果一起返回，成功时才能使用编号。
	asio::dispatch(asio::append(std::move(c), e, snap));
      }));
}

// 用名称删除池级快照，与按编号回收自管快照分开。
void RADOS::delete_pool_snap_(std::int64_t pool,
			      std::string snap_name,
			      SimpleOpComp c)
{
  // 跟踪等待删除应答的工作，直到中间处理器释放。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 把池号和名称作为删除目标交给请求组件。
  impl->objecter->delete_pool_snap(
    pool, snap_name,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c)](bs::error_code e, const bufferlist&) mutable {
	// 只向上层传递删除状态，丢弃附带数据。
	asio::dispatch(asio::append(std::move(c), e));
      }));
}

// 在给定池中释放指定的自管快照编号。
void RADOS::delete_selfmanaged_snap_(std::int64_t pool,
				     std::uint64_t snap,
				     SimpleOpComp c)
{
  // 将删除回调绑定到保持活动的客户端执行器。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 使用数值编号提交自管快照删除操作。
  impl->objecter->delete_selfmanaged_snap(
    pool, snap,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c)](bs::error_code e, const bufferlist&) mutable {
	// 将底层删除错误原样分派给完成处理器。
	asio::dispatch(asio::append(std::move(c), e));
      }));
}

// 按池号在当前映射内判定是否使用自管快照。
bool RADOS::get_self_managed_snaps_mode(std::int64_t pool) const {
  return impl->objecter->with_osdmap([pool](const OSDMap& osdmap) {
    int64_t poolid = pool;
    // 迁移关系能解析出根池时，以根池元数据为准。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 找不到最终选定的池时抛错，不能按未启用解释。
    if (!pgpool) {
      throw bs::system_error(errc::pool_dne);
    }
    // 返回池记录中的自管模式判断结果。
    return pgpool->is_unmanaged_snaps_mode();
  });
}

// 按名称查询时，解析池号和检查模式共用同一次映射读锁。
bool RADOS::get_self_managed_snaps_mode(std::string_view pool) const {
  return impl->objecter->with_osdmap([pool](const OSDMap& osdmap) {
    int64_t poolid = osdmap.lookup_pg_pool_name(pool);
    // 名称未命中就停止，不用负编号查迁移关系。
    if (poolid < 0) {
      throw bs::system_error(errc::pool_dne);
    }
    // 找到迁移根池时改查它的快照模式。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 名称解析成功后仍须确认最终池记录存在。
    if (!pgpool) {
      throw bs::system_error(errc::pool_dne);
    }
    // 由实际池记录判断模式，不靠快照列表是否为空推断。
    return pgpool->is_unmanaged_snaps_mode();
  });
}

// 从池记录复制命名快照编号，返回值不借用映射内存。
std::vector<std::uint64_t> RADOS::list_snaps(std::int64_t pool) const {
  return impl->objecter->with_osdmap([pool](const OSDMap& osdmap) {
    int64_t poolid = pool;
    // 迁移中的池使用根池的快照表。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 池不存在抛错，与已有池的空快照列表区分。
    if (!pgpool) {
      throw bs::system_error(bs::error_code(errc::pool_dne));
    }
    std::vector<std::uint64_t> snaps;
    // 按表的迭代顺序收集编号，不复制名称和时间。
    for (const auto& [snapid, snapinfo] : pgpool->snaps) {
      snaps.push_back(snapid);
    }
    return snaps;
  });
}

// 通过池名列举快照，在同一映射版本内完成所有查询。
std::vector<std::uint64_t> RADOS::list_snaps(std::string_view pool) const {
  return impl->objecter->with_osdmap([pool](const OSDMap& osdmap) {
    int64_t poolid = osdmap.lookup_pg_pool_name(pool);
    // 无法解析池名时直接报告池不存在。
    if (poolid < 0) {
      throw bs::system_error(errc::pool_dne);
    }
    // 若存在迁移根池，从根池收集快照编号。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 读取快照表前再次核实重定向后的池记录。
    if (!pgpool) {
      throw bs::system_error(errc::pool_dne);
    }
    std::vector<std::uint64_t> snaps;
    // 每条命名快照只导出其编号。
    for (const auto& [snapid, snapinfo] : pgpool->snaps) {
      snaps.push_back(snapid);
    }
    return snaps;
  });
}

// 在指定池的快照表中按名称反查编号。
std::uint64_t RADOS::lookup_snap(std::int64_t pool, std::string_view snap) const {
  return impl->objecter->with_osdmap([pool, snap](const OSDMap& osdmap) {
    int64_t poolid = pool;
    // 优先选取迁移根池，以免只查到迁移目标的局部状态。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 缺少池记录时无法进行快照查找。
    if (!pgpool) {
      throw bs::system_error(errc::pool_dne);
    }
    // 表按编号索引，因此逐项比较名称，首次匹配即返回。
    for (const auto& [id, snapinfo] : pgpool->snaps) {
      if (snapinfo.name == snap) return id;
    }
    // 完整遍历仍未命中才报告快照不存在。
    throw bs::system_error(errc::snap_dne);
  });
}

// 在映射读锁内依次解析池名和快照名。
std::uint64_t RADOS::lookup_snap(std::string_view pool, std::string_view snap) const {
  return impl->objecter->with_osdmap([pool, snap](const OSDMap& osdmap) {
    int64_t poolid = osdmap.lookup_pg_pool_name(pool);
    // 先区分池名无效，避免误报快照缺失。
    if (poolid < 0) {
      throw bs::system_error(errc::pool_dne);
    }
    // 迁移期间用根池编号定位快照表。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 最终池记录缺失时同样报告池不存在。
    if (!pgpool) {
      throw bs::system_error(errc::pool_dne);
    }
    // 比较各条记录的名称，返回匹配记录的键。
    for (const auto& [id, snapinfo] : pgpool->snaps) {
      if (snapinfo.name == snap) return id;
    }
    // 池存在但无同名记录时返回专门的快照错误。
    throw bs::system_error(errc::snap_dne);
  });
}

// 用池号和快照编号取回快照名副本。
std::string RADOS::get_snap_name(std::int64_t pool, std::uint64_t snap) const {
  return impl->objecter->with_osdmap([pool, snap](const OSDMap& osdmap) {
    int64_t poolid = pool;
    // 有迁移关系时先切换到根池再查编号。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 最终池记录不存在时停止查找。
    if (!pgpool) {
      throw bs::system_error(errc::pool_dne);
    }
    // 按编号直接查表，缺项与缺池使用不同错误码。
    if (auto i = pgpool->snaps.find(snap); i == pgpool->snaps.cend()) {
      throw bs::system_error(errc::snap_dne);
    } else {
      // 复制名称后即可释放映射读锁。
      return i->second.name;
    }
  });
}
// 按池名定位快照，在锁内取出自有名称字符串。
std::string RADOS::get_snap_name(std::string_view pool,
				 std::uint64_t snap) const {
  return impl->objecter->with_osdmap([pool, snap](const OSDMap& osdmap) {
    int64_t poolid = osdmap.lookup_pg_pool_name(pool);
    // 解析失败时抛出池不存在错误。
    if (poolid < 0) {
      throw bs::system_error(errc::pool_dne);
    }
    // 根据迁移根池修正实际查询的池编号。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 即使原池名有效，仍需验证所选池记录。
    if (!pgpool) {
      throw bs::system_error(bs::error_code(errc::pool_dne));
    }
    // 在已确认存在的池内查找编号，缺失时报告快照不存在。
    if (auto i = pgpool->snaps.find(snap); i == pgpool->snaps.cend()) {
      throw bs::system_error(errc::snap_dne);
    } else {
      // 返回名称值，避免把表项引用带出锁外。
      return i->second.name;
    }
  });
}

// 从池级快照记录读取创建时间。
ceph::real_time RADOS::get_snap_timestamp(std::int64_t pool,
					  std::uint64_t snap) const {
  return impl->objecter->with_osdmap([pool, snap](const OSDMap& osdmap) {
    int64_t poolid = pool;
    // 若池正在迁移则优先使用根池时间记录。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 无法取得池元数据时报告缺池。
    if (!pgpool) {
      throw bs::system_error(errc::pool_dne);
    }
    // 快照编号查找失败时不能用零时间代替。
    if (auto i = pgpool->snaps.find(snap); i == pgpool->snaps.cend()) {
      throw bs::system_error(errc::snap_dne);
    } else {
      // 将记录中的时间戳转换为公开接口的实时时间类型。
      return i->second.stamp.to_real_time();
    }
  });
}
// 按名称选池后读取指定编号快照的时间。
ceph::real_time RADOS::get_snap_timestamp(std::string_view pool,
					  std::uint64_t snap) const {
  return impl->objecter->with_osdmap([pool, snap](const OSDMap& osdmap) {
    int64_t poolid = osdmap.lookup_pg_pool_name(pool);
    // 池名未解析成功时不再读取快照。
    if (poolid < 0) {
      throw bs::system_error(errc::pool_dne);
    }
    // 迁移根池存在时切换查询对象。
    if (auto root = osdmap.get_pool_migration_root(poolid); root >= 0)
      poolid = root;
    const auto pgpool = osdmap.get_pg_pool(poolid);
    // 缺失最终池记录时抛出池错误。
    if (!pgpool) {
      throw bs::system_error(errc::pool_dne);
    }
    // 在该池快照表内区分编号不存在的情况。
    if (auto i = pgpool->snaps.find(snap); i == pgpool->snaps.cend()) {
      throw bs::system_error(errc::snap_dne);
    } else {
      // 转换并按值返回时间，映射更新不会改变已返回的结果。
      return i->second.stamp.to_real_time();
    }
  });
}

// 将建池请求及可选的放置规则交给 Objecter。
void RADOS::create_pool_(std::string name,
			 std::optional<int> crush_rule,
			 SimpleOpComp c)
{
  // 跟踪等待建池结果的工作，避免执行器因暂时空闲而退出。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);

  // 按名称发起创建，回调只保留操作状态。
  impl->objecter->create_pool(
    name,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c)](bs::error_code e, const bufferlist&) mutable {
	// 分派建池结果，不向调用者暴露底层应答缓冲区。
	asio::dispatch(asio::append(std::move(c), e));
      }),
      // 未指定规则时用负一表示交由下层选择。
      crush_rule.value_or(-1));
}

// 按池名提交删除，完成时只通知错误码。
void RADOS::delete_pool_(std::string name, SimpleOpComp c)
{
  // 为等待删除结果保留执行器工作计数。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 名称解析由底层删除接口负责。
  impl->objecter->delete_pool(
    name,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c)](bs::error_code e, const bufferlist&) mutable {
	// 转交按名称删除的最终状态。
	asio::dispatch(asio::append(std::move(c), e));
      }));
}

// 已有池编号时直接使用编号重载。
void RADOS::delete_pool_(std::int64_t pool,
			 SimpleOpComp c)
{
  // 在异步删除期间维持执行器工作跟踪。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 以数值编号为删除目标，无需在这里反查池名。
  impl->objecter->delete_pool(
    pool,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c)](bs::error_code e, const bufferlist&) mutable {
	// 按编号删除也只分派状态，不转发附带数据。
	asio::dispatch(asio::append(std::move(c), e));
      }));
}

// 请求池统计并将内部统计结构转换为按池名索引的公开结果。
void RADOS::stat_pools_(std::vector<std::string> pools,
			PoolStatComp c) {
  // 由 Objecter 返回各池原始计数和是否具备逐池统计的标记。
  impl->objecter->get_pool_stats(
    pools,
    [c = std::move(c)]
    (bs::error_code ec,
     bc::flat_map<std::string, pool_stat_t> rawresult,
     bool per_pool) mutable {
      bc::flat_map<std::string, PoolStats> result;
      // 逐池转换，同名结果集中填写到同一条记录中。
      for (auto p = rawresult.begin(); p != rawresult.end(); ++p) {
	auto& pv = result[p->first];
	auto& pstat = p->second;
	store_statfs_t &statfs = pstat.store_stats;
	// 合并数据和对象映射占用的已分配字节数，计算口径取决于逐池标记。
	uint64_t allocated_bytes = pstat.get_allocated_data_bytes(per_pool) +
	  pstat.get_allocated_omap_bytes(per_pool);
	// FIXME: raw_used_rate is unknown hence use 1.0 here
	// meaning we keep net amount aggregated over all replicas
	// Not a big deal so far since this field isn't exposed
	// 缺少原始占用倍率时取一，保留各副本汇总的用户字节数。
	uint64_t user_bytes = pstat.get_user_data_bytes(1.0, per_pool) +
	  pstat.get_user_omap_bytes(1.0, per_pool);

	object_stat_sum_t *sum = &p->second.stats.sum;
	// 按每单位一千零二十四字节向上取整，同时保留精确字节数。
	pv.num_kb = shift_round_up(allocated_bytes, 10);
	pv.num_bytes = allocated_bytes;
	// 分别保留对象、克隆和副本数量，三者统计范围不同。
	pv.num_objects = sum->num_objects;
	pv.num_object_clones = sum->num_object_clones;
	pv.num_object_copies = sum->num_object_copies;
	// 主副本缺失、无法定位和降级对象分别计数。
	pv.num_objects_missing_on_primary = sum->num_objects_missing_on_primary;
	pv.num_objects_unfound = sum->num_objects_unfound;
	pv.num_objects_degraded = sum->num_objects_degraded;
	// 读写次数和对应数据量沿用汇总记录的单位。
	pv.num_rd = sum->num_rd;
	pv.num_rd_kb = sum->num_rd_kb;
	pv.num_wr = sum->num_wr;
	pv.num_wr_kb = sum->num_wr_kb;
	pv.num_user_bytes = user_bytes;
	// 区分压缩前大小、压缩后长度及实际分配的字节数。
	pv.compressed_bytes_orig = statfs.data_compressed_original;
	pv.compressed_bytes = statfs.data_compressed;
	pv.compressed_bytes_alloc = statfs.data_compressed_allocated;
      }

      // 一并交付错误、结果表和逐池统计标志，便于解释统计口径。
      asio::dispatch(asio::append(std::move(c), ec, std::move(result),
				  per_pool));
    });
}

// 请求容量和对象计数，池参数可省略。
void RADOS::stat_fs_(std::optional<std::int64_t> _pool,
		     StatFSComp c) {
  std::optional<int64_t> pool;
  // 传入池号时这里解引用尚未赋值的局部 pool，未读取输入的 _pool。
  if (_pool)
    pool = *pool;
  // 将局部可选池号传给统计接口，缺省为空。
  impl->objecter->get_fs_stats(
    pool,
    [c = std::move(c)](bs::error_code ec, const struct ceph_statfs s) mutable {
      // 容量字段沿用底层千字节计数，对象数单独传递。
      FSStats fso{s.kb, s.kb_used, s.kb_avail, s.num_objects};
      // 将查询状态与转换后的统计结果一起交付。
      asio::dispatch(asio::append(std::move(c), ec, std::move(fso)));
    });
}

// --- Watch/Notify

// 轮询式观察把先到的通知或先到的等待者分别排队，按到达顺序配对。
class Notifier : public async::service_list_base_hook {
  friend ceph::async::service<Notifier>;

  // 将一次等待的取消编号与其唯一完成处理器绑定。
  struct id_and_handler {
    // 编号只在本观察者内使用，与服务端通知编号无关。
    uint64_t id = 0;
    // 等待者被配对或取消后移走该处理器。
    RADOS::NextNotificationComp comp;
  };

  // 普通析构用此执行器异步通知仍在等待的调用者。
  asio::io_context::executor_type ex;
  // 保持长期注册对象存活，服务停机时移出此引用。
  boost::intrusive_ptr<Objecter::LingerOp> linger_op;
  // Zero for unbounded. I would not recommend this.
  // 上限按通知条数计，零表示不限制，溢出标记可额外占一项。
  const uint32_t capacity;

  // 事件循环销毁时由此服务通知停止等待。
  async::service<Notifier>& svc;
  // 保存尚未领取的通知以及按顺序插入的溢出错误。
  std::queue<std::pair<bs::error_code, Notification>> notifications;
  // 双端队列便于从队首交付，也允许按编号移除中间的等待者。
  std::deque<id_and_handler> handlers;
  // 同一把锁保护编号分配和两条队列，防止到达、领取和取消重复取走处理器。
  std::mutex m;
  // 在锁内先递增再返回，第一次等待取得编号一。
  uint64_t next_id = 0;
  // 观察期间保留客户端，清理长期注册仍要访问其请求组件。
  std::shared_ptr<detail::Client> neoref;

  // 服务停机时不再执行用户处理器，先断开互相持有的引用。
  void service_shutdown() {
    // Ensure neorados object and operation live to the end of the
    // function.
    // 用局部引用维持注册对象和客户端，直到取消调用返回。
    auto localop = std::move(linger_op);
    [[maybe_unused]] auto localneo = std::move(neoref);
    // 与登记和通知投递互斥，直接销毁未完成的等待处理器。
    std::unique_lock l(m);
    handlers.clear();
    // 进入 Objecter 的取消路径前释放队列锁。
    l.unlock();
    // 只有仍持有注册对象时才需要从本地会话移除。
    if (localop) {
      // We are being taken down and will execute no more
      // handlers. Call `linger_cancel` to clean up properly in
      // Objecter. (It doesn't call out to the OSD or anything.)
      //
      // Removal and decrement are guarded by `linger_op->canceled`
      // so there's no risk of an underflow.
      // 此调用可能释放观察者，之后不能再访问其成员。
      localop->objecter->linger_cancel(localop.get());
    }
    // The Notifier object is freed by the `linger_cancel` above.
  }

public:

  // 按单次观察创建独立队列，并登记到执行器所在的服务。
  Notifier(asio::io_context::executor_type ex,
	   boost::intrusive_ptr<Objecter::LingerOp> linger_op,
	   uint32_t capacity, std::shared_ptr<detail::Client> neoref)
    : ex(ex), linger_op(std::move(linger_op)), capacity(capacity),
      svc(asio::use_service<async::service<Notifier>>(
	    asio::query(ex, boost::asio::execution::context))),
      neoref(std::move(neoref)) {
    // register for service_shutdown() notifications
    // 让事件循环停止时能找到仍被长期操作持有的观察者。
    svc.add(*this);
  }

  // 普通析构仍可投递取消结果，服务停机路径则已清空等待队列。
  ~Notifier() {
    // 逐个取走还没有匹配到通知的处理器。
    while (!handlers.empty()) {
      auto h = std::move(handlers.front());
      // 将取消状态和空通知排队，避免在析构栈中直接运行用户逻辑。
      asio::post(ex, asio::append(std::move(h.comp),
				  asio::error::operation_aborted,
				  Notification{}));
      // 移除已交出的等待项，继续处理下一项。
      handlers.pop_front();
    }
    // 注销服务链表节点，避免后续停机重复访问。
    svc.remove(*this);
  }

  // 为单次领取申请取消编号，不持锁跨越取消槽安装过程。
  auto next_tid() {
    // 串行递增计数，多个等待者不能同时取得同一个编号。
    std::unique_lock l(m);
    return ++next_id;
  }
  // 登记一次领取，有积压就直接交付最早一项。
  void add_handler(uint64_t id, RADOS::NextNotificationComp&& h) {
    // 在同一临界区检查积压并决定入队，避免通知恰在两步间到达。
    std::unique_lock l(m);
    // 没有积压时保存编号与处理器，等待通知或取消。
    if (notifications.empty()) {
      handlers.push_back({id, std::move(h)});
    } else {
      // 取走队首的状态和数据，溢出标记也按此顺序交付。
      auto [e, n] = std::move(notifications.front());
      notifications.pop();
      // 分派前解锁，允许回调立即发起下一次领取。
      l.unlock();
      dispatch(asio::append(std::move(h), std::move(e), std::move(n)));
    }
  }

  // 取消仅针对尚在等待的编号，不撤销整条观察。
  void cancel(uint64_t id) {
    // 与通知到达竞争同一把锁，已被取走的等待者不会再次匹配。
    std::unique_lock l(m);
    // 扫描等待队列，不改动已缓存的通知。
    for (auto i = handlers.begin(); i != handlers.end(); ++i) {
      // 仅命中目标编号时才发出取消，未命中就直接结束。
      if (i->id == id) {
	// 此处分派时仍持有队列锁，内联执行的回调需留意重入。
	dispatch(asio::append(std::move(i->comp),
			      asio::error::operation_aborted, Notification{}));
	// 删除该等待项后立即结束遍历，其他等待者顺序不变。
	handlers.erase(i);
	break;
      }
    }
  }

  // 接收 Objecter 推送的通知，决定直接交付、缓存或报告丢失。
  void operator ()(bs::error_code ec, uint64_t notify_id, uint64_t cookie,
		   uint64_t notifier_id, buffer::list&& bl) {
    // 持锁检查等待队列，使同一个处理器只能被到达或取消的一方取走。
    std::unique_lock l(m);
    // 已有等待者时优先满足最早登记的一次领取。
    if (!handlers.empty()) {
      auto h = std::move(handlers.front());
      handlers.pop_front();
      // 完成出队后再解锁，用户代码无需在队列锁下运行。
      l.unlock();
      // 直接交付会传递原始错误码、通知编号、观察凭据、发送方和载荷。
      dispatch(asio::append(std::move(h.comp), std::move(ec),
			    Notification{
			      .notify_id = notify_id,
			      .cookie = cookie,
			      .notifier_id = notifier_id,
			      .bl = std::move(bl),
			    }));
    // 有限队列达到容量时丢弃新通知，零容量绕过此判断。
    } else if (capacity && notifications.size() >= capacity) {
      // We are allowed one over, so the client knows where in the
      // sequence of notifications we started losing data.
      // 仅在恰好满时追加一个溢出标记，超限期间不重复追加。
      if (notifications.size() == capacity) {
        notifications.push({errc::notification_overflow, {}});
      }
    } else {
      // 缓存分支使用默认成功状态，未像直接交付分支那样保存传入的错误码。
      notifications.push({{},
			  Notification{
			      .notify_id = notify_id,
			      .cookie = cookie,
			      .notifier_id = notifier_id,
			      .bl = std::move(bl),
			  }});
    }
  }
};

// 取消槽按编号定位一次等待，弱引用避免延长整条观察的寿命。
struct next_notify_cancellation {
  // 取消到达时观察者可能已析构。
  std::weak_ptr<Notifier> ptr;
  // 保存本次领取的本地编号，不能拿观察凭据替代。
  uint64_t id;

  // 安装时固定目标观察者和等待编号。
  next_notify_cancellation(std::weak_ptr<Notifier> ptr, uint64_t id)
    : ptr(std::move(ptr)), id(id) {}

  // 收到取消信号后按类型决定是否移除等待者。
  void operator ()(asio::cancellation_type_t type) {
    // 只接受恰为完全取消或终止取消的值，其他值直接略过。
    if (type == asio::cancellation_type::total ||
	type == asio::cancellation_type::terminal) {
      // Since nobody can cancel until we return (I hope) we shouldn't
      // need a mutex or anything.
      // 尝试取得临时强引用，观察者已销毁时无需再通知。
      auto notifier = ptr.lock();
      // 对象仍存在才按编号查找尚未交付的处理器。
      if (notifier) {
	notifier->cancel(id);
      }
    }
  }
};


// 回调式观察用一个处理器接收持续通知，另一个报告注册结果。
void RADOS::watch_(Object o, IOContext _ioc,
		   std::optional<std::chrono::seconds> timeout, WatchCB cb,
		   WatchComp c) {
  auto oid = reinterpret_cast<const object_t*>(&o.impl);
  auto ioc = reinterpret_cast<const IOContextImpl*>(&_ioc.impl);

  ObjectOperation op;

  // 先在本地按对象和定位参数建立长期操作，尚未确认远端注册。
  auto linger_op = impl->objecter->linger_register(*oid, ioc->oloc,
                                                   ioc->extra_op_flags);
  // 取出本地注册凭据，后续检查和注销都用它定位操作。
  uint64_t cookie = linger_op->get_cookie();
  // 直接保存用户回调，这种观察没有可供轮询的通知队列。
  linger_op->handle = std::move(cb);
  // 将凭据与以秒计的超时编码进观察操作，缺省传零。
  op.watch(cookie, CEPH_OSD_WATCH_OP_WATCH, timeout.value_or(0s).count());
  bufferlist bl;
  // 注册应答到达前保持执行器工作计数。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 提交带写快照上下文的观察操作，回调持有注册引用。
  impl->objecter->linger_watch(
    linger_op.get(), op, ioc->snapc, ceph::real_clock::now(), bl,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c), cookie, linger_op](bs::error_code e, cb::list) mutable {
	// 注册失败先撤销本地状态，再将凭据清零。
	if (e) {
	  linger_op->objecter->linger_cancel(linger_op.get());
	  cookie = 0;
	}
	// 向调用方交付注册状态，成功不代表已收到首条通知。
	asio::dispatch(asio::append(std::move(c), e, cookie));
      }), nullptr);
}

// 轮询式观察将通知暂存在本地，队列上限按条数指定。
void RADOS::watch_(Object o, IOContext _ioc, WatchComp c,
		   std::optional<std::chrono::seconds> timeout,
		   std::uint32_t queue_size = 128u) {
  auto oid = reinterpret_cast<const object_t*>(&o.impl);
  auto ioc = reinterpret_cast<const IOContextImpl*>(&_ioc.impl);

  ObjectOperation op;

  // 先登记长期操作以取得与目标对象关联的凭据。
  auto linger_op = impl->objecter->linger_register(*oid, ioc->oloc,
                                                   ioc->extra_op_flags);
  // 后续轮询凭此值查找仍有效的长期操作。
  uint64_t cookie = linger_op->get_cookie();
  // Shared pointer to avoid a potential race condition
  // 由注册对象持有共享队列，队列反向保留注册对象和客户端。
  linger_op->user_data.emplace<std::shared_ptr<Notifier>>(
    std::make_shared<Notifier>(get_executor(), linger_op, queue_size, impl));
  // 从附加数据中取出共享指针，以便设置通知接收者。
  auto& n = ceph::any_cast<std::shared_ptr<Notifier>&>(
    linger_op->user_data);
  // 回调引用同一个队列实例，不复制内部等待状态。
  linger_op->handle = std::ref(*n);
  // 用秒数编码超时，未设置时向存储端传零。
  op.watch(cookie, CEPH_OSD_WATCH_OP_WATCH, timeout.value_or(0s).count());
  bufferlist bl;
  // 将注册完成处理器绑定到跟踪未完成工作的执行器。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 队列和回调准备好后才发出观察请求。
  impl->objecter->linger_watch(
    linger_op.get(), op, ioc->snapc, ceph::real_clock::now(), bl,
    asio::bind_executor(
      std::move(e),
      [c = std::move(c), cookie, linger_op](bs::error_code e, cb::list) mutable {
	// 注册出错时先清掉持有队列的引用，断开相互持有关系。
	if (e) {
	  linger_op->user_data.reset();
	  // 从 Objecter 注销失败的长期操作，返回零凭据。
	  linger_op->objecter->linger_cancel(linger_op.get());
	  cookie = 0;
	}
	// 将注册结果交付给等待建立观察的调用者。
	asio::dispatch(asio::append(std::move(c), e, cookie));
      }), nullptr);
}

// 轮询一次通知，已失效凭据与使用错误观察模式分别报错。
void RADOS::next_notification_(uint64_t cookie, NextNotificationComp c) {
  // 在 Objecter 的登记集合中验证凭据并临时持有结果。
  boost::intrusive_ptr linger_op = impl->objecter->linger_by_cookie(cookie);
  // 查不到注册时以未连接和空通知结束本次领取。
  if (!linger_op) {
    dispatch(asio::append(std::move(c),
			  bs::error_code(ENOTCONN, bs::generic_category()),
			  Notification{}));
  } else try {
      // 复制队列强引用，使其存活到本次登记完成。
      auto n = ceph::any_cast<std::shared_ptr<Notifier>&>(
	linger_op->user_data);
      // Arrange for cancellation
      // 从调用者处理器获取取消槽，为本次等待单独编号。
      auto slot = boost::asio::get_associated_cancellation_slot(c);
      auto id = n->next_tid();
      // 仅对已连接的槽安装取消处理器，槽本身不拥有观察者。
      if (slot.is_connected()) {
	slot.template emplace<next_notify_cancellation>(
	  std::weak_ptr<Notifier>(n), id);
      }
      // 将完成处理器移入队列或立即消费一条积压项。
      n->add_handler(id, std::move(c));
    // 附加数据不是轮询队列时，报告试图轮询回调式观察。
    } catch (const std::bad_any_cast&) {
      dispatch(asio::append(std::move(c),
			    make_error_code(errc::polled_callback_watch),
			    Notification{}));
    }
}

// 为指定通知和观察凭据发送确认，可同时携带回复内容。
void RADOS::notify_ack_(Object o, IOContext _ioc,
			uint64_t notify_id,
			uint64_t cookie,
			bufferlist bl,
			SimpleOpComp c)
{
  auto oid = reinterpret_cast<const object_t*>(&o.impl);
  auto ioc = reinterpret_cast<const IOContextImpl*>(&_ioc.impl);

  ObjectOperation op;
  // 通知编号区分事件，凭据区分同一事件的不同观察者。
  op.notify_ack(notify_id, cookie, bl);

  // notify_ack must go to the primary OSD
  // 强制通过主副本提交确认，不启用副本负载均衡。
  impl->objecter->read_primary(*oid, ioc->oloc, std::move(op), ioc->snap_seq,
		       nullptr, ioc->extra_op_flags, std::move(c));
}

// 检查本地观察状态，返回距有效确认或较早待处理回调的时长。
tl::expected<ceph::timespan, bs::error_code> RADOS::check_watch(uint64_t cookie)
{
  // 先取得仍登记的长期操作引用，避免检查时对象提前释放。
  boost::intrusive_ptr linger_op = impl->objecter->linger_by_cookie(cookie);
  // 有效注册交由 Objecter 在观察锁内读取时间和最近错误。
  if (linger_op) {
    return impl->objecter->linger_check(linger_op.get());
  } else {
    // 未登记或已取消的凭据返回未连接错误。
    return tl::unexpected(bs::error_code(ENOTCONN, bs::generic_category()));
  }
}

// 撤销远端观察，提交完成后无论成功与否都清除本地登记。
void RADOS::unwatch_(uint64_t cookie, IOContext _ioc,
		     SimpleOpComp c)
{
  auto ioc = reinterpret_cast<const IOContextImpl*>(&_ioc.impl);

  // 按凭据取得原始对象名称及贯穿注销回调的引用。
  boost::intrusive_ptr linger_op = impl->objecter->linger_by_cookie(cookie);
  // 找不到登记时立即分派未连接错误，不发送注销请求。
  if (!linger_op) {
    dispatch(asio::append(std::move(c),
			  bs::error_code(ENOTCONN, bs::generic_category())));
    return;
  }

  ObjectOperation op;
  // 使用原凭据生成注销子操作。
  op.watch(cookie, CEPH_OSD_WATCH_OP_UNWATCH);
  // 在等待注销应答期间保持执行器活动。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 用登记时的对象名和本次传入的定位、快照参数提交修改。
  impl->objecter->mutate(linger_op->target.base_oid, ioc->oloc, std::move(op),
			 ioc->snapc, ceph::real_clock::now(), ioc->extra_op_flags,
			 asio::bind_executor(
			   std::move(e),
			   [objecter = impl->objecter,
			    linger_op, c = std::move(c)]
			   (bs::error_code ec) mutable {
			     // 即使远端返回错误也取消本地长期操作，再把原状态交给调用者。
			     objecter->linger_cancel(linger_op.get());
			     asio::dispatch(asio::append(std::move(c), ec));
			   }));
}

// 将完成点排在 Objecter 的观察回调串行队列中。
void RADOS::flush_watch_(VoidOpComp c)
{
  // 等排在前面的回调工作经过该队列，不等待未来到达的通知。
  impl->objecter->linger_callback_flush([c = std::move(c)]() mutable {
					  asio::dispatch(std::move(c));
					});
}

// 发送端把注册确认与通知结束汇合成一次用户完成，允许两者乱序到达。
struct NotifyHandler : std::enable_shared_from_this<NotifyHandler> {
  // 借用客户端事件循环创建串行执行器。
  asio::io_context& ioc;
  // 两路回调均在此串行更新状态，避免并发收尾。
  asio::strand<asio::io_context::executor_type> strand;
  // 收尾时通过原请求组件注销长期操作。
  Objecter* objecter;
  // 保留注册引用直到清理，供两路异步回调共享。
  boost::intrusive_ptr<Objecter::LingerOp> op;
  // 只在首次满足收尾条件时移走用户完成处理器。
  RADOS::NotifyComp c;

  // 标记通知请求的注册应答已到，不能据此认定所有观察者已回复。
  bool acked = false;
  // 标记汇总通知结果已到，与注册应答分开记录。
  bool finished = false;
  // 记录先观察到的错误，成功值不覆盖已有错误。
  bs::error_code res;
  // 保存结束回调交来的回复和未响应者编码数据。
  bufferlist rbl;
  // 一旦进入清理就忽略迟到的另一路完成信号。
  bool cleaned = false;

  // 每次通知独占一条串行执行路径和一组完成状态。
  NotifyHandler(asio::io_context& ioc,
		Objecter* objecter,
		boost::intrusive_ptr<Objecter::LingerOp> op,
		RADOS::NotifyComp c)
    : ioc(ioc), strand(asio::make_strand(ioc)),
      objecter(objecter), op(std::move(op)), c(std::move(c)) {}

  // Use bind or a lambda to pass this in.
  // 注册应答只贡献状态，返回缓冲区不作为观察者回复解析。
  void handle_ack(bs::error_code ec,
		  bufferlist&&) {
    // 投递到串行执行器，捕获自身强引用直到状态更新完毕。
    asio::post(
      strand,
      [this, ec, p = shared_from_this()]() mutable {
	// 先记下确认到达，再检查是否还需等待汇总结果。
	acked = true;
	maybe_cleanup(ec);
      });
  }

  // Notify finish callback. It can actually own the object's storage.

  // 结束回调负责提供各观察者的汇总应答。
  void operator()(bs::error_code ec,
		  bufferlist&& bl) {
    // 把载荷和自身引用一起移交给串行任务，避免回调返回后数据失效。
    asio::post(
      strand,
      [this, ec, bl = std::move(bl), p = shared_from_this()]() mutable {
	// 即使确认尚未到达，也先记录结束状态并保存结果。
	finished = true;
	rbl = std::move(bl);
	maybe_cleanup(ec);
      });
  }

  // Should be called from strand.
  // 两路状态只在串行执行器内汇合，成功等两路，失败可提前结束。
  void maybe_cleanup(bs::error_code ec) {
    // 已经收尾时不再注销，也不重复调用已移走的处理器。
    if (cleaned) {
      return;
    }
    // 只保留第一个非零错误。
    if (!res && ec)
      res = ec;
    // 任一路失败即可收尾，单路成功则等待另一信号。
    if ((acked && finished) || res) {
      // 在撤销登记前标记已清理，阻止后续信号重复完成。
      cleaned = true;
      // 先释放 Objecter 中的长期登记，再向用户分派结果。
      objecter->linger_cancel(op.get());
      ceph_assert(c);
      // 用观察者身份和凭据组成的键分别记录回复与未响应者。
      bc::flat_map<std::pair<uint64_t, uint64_t>, buffer::list> reply_map;
      bc::flat_set<std::pair<uint64_t, uint64_t>> missed_set;
      // 即使操作有错，只要拿到载荷也尝试提取部分回复。
      if (rbl.length() > 0) try {
          auto p = rbl.cbegin();
          // 依照编码顺序先读回复表，再从同一迭代位置读未响应集合。
          decode(reply_map, p);
          decode(missed_set, p);
      // 解码异常不会改写操作状态，已解出的部分结果也未清空。
      } catch (const std::exception&) {
        // Swallowing the decode error.
      }
      // 一次性交付状态、回复表和未响应集合。
      asio::dispatch(
          asio::append(
              std::move(c), res, std::move(reply_map), std::move(missed_set)));
    }
  }
};

// 为一笔通知登记长期操作，分别接收初始确认与最终汇总。
void RADOS::notify_(Object o, IOContext _ioc, bufferlist bl,
		    std::optional<std::chrono::seconds> timeout,
		    NotifyComp c)
{
  auto oid = reinterpret_cast<const object_t*>(&o.impl);
  auto ioc = reinterpret_cast<const IOContextImpl*>(&_ioc.impl);
  // 本地登记生成的凭据用于关联后续通知结束事件。
  auto linger_op = impl->objecter->linger_register(*oid, ioc->oloc,
                                                   ioc->extra_op_flags);

  // 两条回调共享同一个收尾对象和用户完成处理器。
  auto cb = std::make_shared<NotifyHandler>(impl->ioctx, impl->objecter,
                                            linger_op, std::move(c));
  // 跟踪执行器的未完成工作，两路回调都使用该执行器。
  auto e = asio::prefer(get_executor(),
			asio::execution::outstanding_work.tracked);
  // 发送前先安装结束回调，允许汇总事件先于确认到达。
  linger_op->on_notify_finish =
    asio::bind_executor(
      e,
      [cb](bs::error_code ec, ceph::bufferlist bl) mutable {
	// 把汇总载荷移交给串行处理路径。
	(*cb)(ec, std::move(bl));
      });
  ObjectOperation rd;
  bufferlist inbl;
  // 30s is the default in librados. Use that rather than borrowing from CephFS.
  // TODO add a config option later.
  // 写入凭据、协议版本和秒级超时，未指定时采用三十秒。
  rd.notify(
    linger_op->get_cookie(), 1,
    timeout.value_or(30s).count(),
    bl, &inbl);

  // 以读快照发起通知，此处绑定的是初始应答处理器。
  impl->objecter->linger_notify(
    linger_op.get(), rd, ioc->snap_seq, inbl,
    asio::bind_executor(
      e,
      [cb](bs::error_code ec, ceph::bufferlist bl) mutable {
	// 确认结果送往同一收尾对象，与汇总回调共同决定何时完成。
	cb->handle_ack(ec, std::move(bl));
      }), nullptr);
}

// Enumeration

// 使用默认内部对象位置表示枚举起点，构造前核对预留空间布局。
Cursor::Cursor() {
  static_assert(impl_size >= sizeof(hobject_t));
  static_assert(alignof(decltype(impl)) >= alignof(hobject_t));
  new (&impl) hobject_t();
};

// 用内部最大值标记范围终点，避免与普通对象名混淆。
Cursor::Cursor(end_magic_t) {
  static_assert(impl_size >= sizeof(hobject_t));
  static_assert(alignof(decltype(impl)) >= alignof(hobject_t));
  new (&impl) hobject_t(hobject_t::get_max());
}

// 从枚举回调移入下一位置，不保留指向回调参数的裸指针。
Cursor::Cursor(void* p) {
  static_assert(impl_size >= sizeof(hobject_t));
  static_assert(alignof(decltype(impl)) >= alignof(hobject_t));
  new (&impl) hobject_t(std::move(*reinterpret_cast<hobject_t*>(p)));
}

// 返回可用于首次请求的默认游标。
Cursor Cursor::begin() {
  Cursor e;
  return e;
}

// 通过专用构造标记取得整个枚举范围的终点。
Cursor Cursor::end() {
  Cursor e(end_magic_t{});
  return e;
}

// 复制内部位置，允许调用者独立保存分页进度。
Cursor::Cursor(const Cursor& rhs) {
  static_assert(impl_size >= sizeof(hobject_t));
  static_assert(alignof(decltype(impl)) >= alignof(hobject_t));
  new (&impl) hobject_t(*reinterpret_cast<const hobject_t*>(&rhs.impl));
}

// 复制赋值先结束旧位置的生命周期，再从源游标重建。
Cursor& Cursor::operator =(const Cursor& rhs) {
  static_assert(impl_size >= sizeof(hobject_t));
  static_assert(alignof(decltype(impl)) >= alignof(hobject_t));
  reinterpret_cast<hobject_t*>(&impl)->~hobject_t();
  new (&impl) hobject_t(*reinterpret_cast<const hobject_t*>(&rhs.impl));
  return *this;
}

// 将内部对象位置移入新游标，转交其中的名称等存储。
Cursor::Cursor(Cursor&& rhs) {
  static_assert(impl_size >= sizeof(hobject_t));
  static_assert(alignof(decltype(impl)) >= alignof(hobject_t));
  new (&impl) hobject_t(std::move(*reinterpret_cast<hobject_t*>(&rhs.impl)));
}

// 移动赋值在原地址上替换目标游标持有的位置。
Cursor& Cursor::operator =(Cursor&& rhs) {
  static_assert(impl_size >= sizeof(hobject_t));
  static_assert(alignof(decltype(impl)) >= alignof(hobject_t));
  reinterpret_cast<hobject_t*>(&impl)->~hobject_t();
  new (&impl) hobject_t(std::move(*reinterpret_cast<hobject_t*>(&rhs.impl)));
  return *this;
}
// 显式销毁内联存储中的内部对象标识。
Cursor::~Cursor() {
  reinterpret_cast<hobject_t*>(&impl)->~hobject_t();
}

// 比较完整内部位置，可用于识别枚举终点。
bool operator ==(const Cursor& lhs, const Cursor& rhs) {
  return (*reinterpret_cast<const hobject_t*>(&lhs.impl) ==
	  *reinterpret_cast<const hobject_t*>(&rhs.impl));
}

// 判断游标是否仍与给定边界不同。
bool operator !=(const Cursor& lhs, const Cursor& rhs) {
  return (*reinterpret_cast<const hobject_t*>(&lhs.impl) !=
	  *reinterpret_cast<const hobject_t*>(&rhs.impl));
}

// 排序遵循内部对象顺序，不能按显示名称的字典序切分范围。
bool operator <(const Cursor& lhs, const Cursor& rhs) {
  return (*reinterpret_cast<const hobject_t*>(&lhs.impl) <
	  *reinterpret_cast<const hobject_t*>(&rhs.impl));
}

// 判断位置是否位于给定上界或其之前。
bool operator <=(const Cursor& lhs, const Cursor& rhs) {
  return (*reinterpret_cast<const hobject_t*>(&lhs.impl) <=
	  *reinterpret_cast<const hobject_t*>(&rhs.impl));
}

// 将下界本身也视作满足范围条件的位置。
bool operator >=(const Cursor& lhs, const Cursor& rhs) {
  return (*reinterpret_cast<const hobject_t*>(&lhs.impl) >=
	  *reinterpret_cast<const hobject_t*>(&rhs.impl));
}

// 判断当前位置是否严格越过给定游标。
bool operator >(const Cursor& lhs, const Cursor& rhs) {
  return (*reinterpret_cast<const hobject_t*>(&lhs.impl) >
	  *reinterpret_cast<const hobject_t*>(&rhs.impl));
}

// 将枚举进度保存为可再次解析的文本。
std::string Cursor::to_str() const {
  using namespace std::literals;
  auto& h = *reinterpret_cast<const hobject_t*>(&impl);

  // 终点单独编码为最大值标记，其余位置使用内部序列化格式。
  return h.is_max() ? "MAX"s : h.to_str();
}

// 从保存的文本恢复游标，使用空值表示解析失败。
std::optional<Cursor>
Cursor::from_str(const std::string& s) {
  Cursor e;
  auto& h = *reinterpret_cast<hobject_t*>(&e.impl);
  // 不合法的文本不能被当作从头枚举的默认位置。
  if (!h.parse(s))
    return std::nullopt;

  return e;
}

// 按池、命名空间和游标范围异步取一批对象。
void RADOS::enumerate_objects_(IOContext _ioc, Cursor begin, Cursor end,
			       const std::uint32_t max,
			       bufferlist filter,
			       EnumerateComp c) {
  auto ioc = reinterpret_cast<const IOContextImpl*>(&_ioc.impl);
  // 将内部边界、条数上限和过滤载荷交给 Objecter 执行枚举。
  impl->objecter->enumerate_objects<Entry>(
    ioc->oloc.pool,
    ioc->oloc.nspace,
    *reinterpret_cast<const hobject_t*>(&begin.impl),
    *reinterpret_cast<const hobject_t*>(&end.impl),
    max,
    filter,
    [c = std::move(c)]
    (bs::error_code ec, std::vector<Entry>&& v,
     hobject_t&& n) mutable {
      // 同时返回状态、本批条目和可供下次继续的游标。
      asio::dispatch(asio::append(std::move(c), ec, std::move(v),
				  Cursor(static_cast<void*>(&n))));
    });
}

// 按指定存储节点编号提交命令，移交命令参数和二进制输入。
void RADOS::osd_command_(int osd, std::vector<std::string>&& cmd,
			 ceph::bufferlist&& in, CommandComp c) {
  // 由 Objecter 管理命令应答，本层不索取事务编号。
  impl->objecter->osd_command(
    osd, std::move(cmd), std::move(in), nullptr,
    [c = std::move(c)]
    (bs::error_code ec, std::string&& s, ceph::bufferlist&& b) mutable {
      // 将状态、文字说明和二进制结果移交给完成处理器。
      asio::dispatch(asio::append(std::move(c), ec, std::move(s),
				  std::move(b)));
    });
}

// 按放置组定位命令目标，实际节点由请求组件解析。
void RADOS::pg_command_(PG pg, std::vector<std::string>&& cmd,
			ceph::bufferlist&& in, CommandComp c) {
  impl->objecter->pg_command(
    // 用种子和池号还原内部放置组标识。
    pg_t{pg.seed, pg.pool}, std::move(cmd), std::move(in), nullptr,
    [c = std::move(c)]
    (bs::error_code ec, std::string&& s,
     ceph::bufferlist&& b) mutable {
      // 透传放置组命令的错误和两种输出。
      asio::dispatch(asio::append(std::move(c), ec, std::move(s),
				  std::move(b)));
    });
}

// 启用池的应用标记前先确认集群能持久保存它。
void RADOS::enable_application_(std::string pool, std::string app_name,
				bool force, SimpleOpComp c) {
  // pre-Luminous clusters will return -EINVAL and application won't be
  // preserved until Luminous is configured as minimum version.
  // 以监视器要求的最低特性集判断兼容性。
  if (!impl->get_required_monitor_features().contains_all(
	ceph::features::mon::FEATURE_LUMINOUS)) {
    // 条件不满足则排队返回不支持，跳过监视器命令。
    asio::post(get_executor(),
	       asio::append(std::move(c), ceph::to_error_code(-EOPNOTSUPP)));
  } else {
    // 将池名和应用名交给监视器修改集群状态。
    impl->monclient.start_mon_command(
      { fmt::format("{{ \"prefix\": \"osd pool application enable\","
		    "\"pool\": \"{}\", \"app\": \"{}\"{}}}",
		    pool, app_name,
		    // 仅强制模式才加入显式确认字段。
		    force ? " ,\"yes_i_really_mean_it\": true" : "")},
      {}, [c = std::move(c)](bs::error_code e,
			     std::string, cb::list) mutable {
	// 应用标记接口只向上层交付命令状态。
	asio::dispatch(asio::append(std::move(c), e));
      });
  }
}

// 为客户端地址添加阻止记录，兼容旧版监视器命令名。
void RADOS::blocklist_add_(std::string client_address,
			   std::optional<std::chrono::seconds> expire,
			   SimpleOpComp c) {
  // 有期限时以秒编码，省略字段则沿用监视器默认值。
  auto expire_arg = (expire ?
    fmt::format(", \"expire\": {}.0", expire->count()) : std::string{});
  // 首次采用新命令名称，并为可能的兼容重试保留地址和期限。
  impl->monclient.start_mon_command(
    { fmt::format("{{"
                  "\"prefix\": \"osd blocklist\", "
                  "\"blocklistop\": \"add\", "
                  "\"addr\": \"{}\"{}}}",
                  client_address, expire_arg) },
    {},
    [this, client_address = std::string(client_address), expire_arg,
     c = std::move(c)](bs::error_code ec, std::string, cb::list) mutable {
      // 成功或参数无效以外的错误都直接排队返回，避免无条件重复提交。
      if (ec != bs::errc::invalid_argument) {
        asio::post(get_executor(),
		   asio::append(std::move(c), ec));
        return;
      }

      // retry using the legacy command
      // 仅参数无效时换用旧命令和旧字段名重试一次。
      impl->monclient.start_mon_command(
        { fmt::format("{{"
                      "\"prefix\": \"osd blacklist\", "
                      "\"blacklistop\": \"add\", "
                      "\"addr\": \"{}\"{}}}",
                      client_address, expire_arg) },
        {},
        [c = std::move(c)](bs::error_code ec, std::string, cb::list) mutable {
          // 第二次结果直接分派，不再递归重试。
          asio::dispatch(asio::append(std::move(c), ec));
        });
    });
}

// 将等待最新映射的完成处理器交给 Objecter 管理。
void RADOS::wait_for_latest_osd_map_(SimpleOpComp c) {
  impl->objecter->wait_for_latest_osdmap(std::move(c));
}

// 提交监视器命令，可分别接收文本说明和二进制应答。
void RADOS::mon_command_(std::vector<std::string>&& command,
			 cb::list&& bl, std::string* outs, cb::list* outbl,
			 SimpleOpComp c) {

  // 输入随请求移交，可选输出地址由调用者维持到完成。
  impl->monclient.start_mon_command(
    std::move(command), std::move(bl),
    [c = std::move(c), outs, outbl](bs::error_code e,
				    std::string s, cb::list bl) mutable {
      // 即使命令报错也保留返回的说明，空地址表示放弃此项。
      if (outs)
	*outs = std::move(s);
      // 二进制输出独立可选，移动后不再依赖回调参数。
      if (outbl)
	*outbl = std::move(bl);
      // 先填完输出再分派状态，用户回调可以直接读取结果。
      asio::dispatch(asio::append(std::move(c), e));
    });
}

// 委托实际后端取得认证会话编号，兼容借用的客户端。
uint64_t RADOS::instance_id() const {
  return impl->get_instance_id();
}

// 从当前 Objecter 分配分组编号，供后续请求按组取消。
uint64_t RADOS::new_subsystem() const
{
  return impl->objecter->unique_subsystem_id();
}

// 请求取消指定分组内的在途操作，不能据此推断已执行的写入被撤销。
void RADOS::cancel_subsystem(uint64_t subsystem) const
{
  // 将操作中止作为取消结果传给请求组件。
  impl->objecter->subsystem_cancel(subsystem,
				   asio::error::operation_aborted);
}

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-virtual-dtor"
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wnon-virtual-dtor"
class category : public ceph::converting_category {
public:
  category() {}
  const char* name() const noexcept override;
  const char* message(int ev, char*, std::size_t) const noexcept override;
  std::string message(int ev) const override;
  bs::error_condition default_error_condition(int ev) const noexcept
    override;
  bool equivalent(int ev, const bs::error_condition& c) const
    noexcept override;
  using ceph::converting_category::equivalent;
  int from_code(int ev) const noexcept override;
};
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

// 返回公开错误类别的稳定名称。
const char* category::name() const noexcept {
  return "RADOS";
}

// 将本模块错误映射为静态说明，调用者提供的临时缓冲区无需填写。
const char* category::message(int ev, char*,
			      std::size_t) const noexcept {
  // 零值表示成功，不参与下面的错误枚举转换。
  if (ev == 0)
    return "No error";

  // 区分池、快照、上下文和通知使用错误。
  switch (static_cast<errc>(ev)) {
  case errc::pool_dne:
    return "Pool does not exist";
  case errc::snap_dne:
    return "Snapshot does not exist";
  case errc::invalid_snapcontext:
    return "Invalid snapcontext";
  case errc::notification_overflow:
    return "Notificaton overflow";
  case errc::polled_callback_watch:
    return "Attempted to poll a callback watch";
  }

  // 未识别的数值仍提供固定说明。
  return "Unknown error";
}

// 需要自有字符串时沿用同一套错误说明。
std::string category::message(int ev) const {
  return message(ev, nullptr, 0);
}

// 把领域错误归入可供跨类别比较的通用条件。
bs::error_condition category::default_error_condition(int ev) const noexcept {
  switch (static_cast<errc>(ev)) {
  // 池和快照缺失共享不存在条件，但保留各自的原始错误值。
  case errc::pool_dne:
    return ceph::errc::does_not_exist;
  case errc::snap_dne:
    return ceph::errc::does_not_exist;
  // 无效写快照上下文归为参数错误。
  case errc::invalid_snapcontext:
    return bs::errc::invalid_argument;
  // 通知溢出映射到中断条件，已丢失的通知不会因此重放。
  case errc::notification_overflow:
    // I don't know if this is the right choice, but it at least has a
    // sense of "Try again". Maybe just map it to itself?
    return bs::errc::interrupted;
  // 轮询回调式观察默认归为错误的描述符。
  case errc::polled_callback_watch:
    return bs::errc::bad_file_descriptor;
  }

  // 未知错误保持原类别和编号，避免错误归类。
  return { ev, *this };
}

// 在默认条件之外兼容调用方常用的系统错误比较。
bool category::equivalent(int ev, const bs::error_condition& c) const noexcept {
  // 缺池也允许与系统的条目不存在条件匹配。
  if (static_cast<errc>(ev) == errc::pool_dne) {
    if (c == bs::errc::no_such_file_or_directory) {
      return true;
    }
  }
  // 缺快照同样能按系统的找不到条目条件识别。
  if (static_cast<errc>(ev) == errc::snap_dne) {
    if (c == bs::errc::no_such_file_or_directory) {
      return true;
    }
  }
  // 允许用中断条件识别通知队列溢出。
  if (static_cast<errc>(ev) == errc::notification_overflow) {
    if (c == bs::errc::interrupted) {
      return true;
    }
  }
  // 观察模式不匹配还可按参数错误识别，与默认条件不同。
  if (static_cast<errc>(ev) == errc::polled_callback_watch) {
    if (c == bs::errc::invalid_argument) {
      return true;
    }
  }

  // 其他组合回到本类别定义的默认条件判断。
  return default_error_condition(ev) == c;
}

// 将领域错误转换为传统接口使用的负错误号。
int category::from_code(int ev) const noexcept {
  switch (static_cast<errc>(ev)) {
  // 缺池与缺快照都转成同一个负错误号，转换后无法区分来源。
  case errc::pool_dne:
    return -ENOENT;
  case errc::snap_dne:
    return -ENOENT;
  // 快照上下文不合法对应参数错误。
  case errc::invalid_snapcontext:
    return -EINVAL;
  // 通知丢失以中断错误返回。
  case errc::notification_overflow:
    return -EINTR;
  // 轮询模式错误按默认条件转换为描述符错误。
  case errc::polled_callback_watch:
    return -EBADF;
  }
  // 未定义的转换统一使用域错误作为回退。
  return -EDOM;
}

// 共享同一静态类别实例，使不同调用点的错误类别可按身份比较。
const bs::error_category& error_category() noexcept {
  static const class category c;
  return c;
}

// 返回借用的上下文指针，不额外增加引用计数。
CephContext* RADOS::cct() {
  return impl->cct.get();
}
}

namespace std {
// 使用内部对象的散列规则，保持与名称相等判断一致。
size_t hash<neorados::Object>::operator ()(
  const neorados::Object& r) const {
  static constexpr const hash<object_t> H;
  return H(*reinterpret_cast<const object_t*>(&r.impl));
}

// 与上下文相等比较选取相同的三个字段，忽略快照和显式哈希。
size_t hash<neorados::IOContext>::operator ()(
  const neorados::IOContext& r) const {
  static constexpr const hash<int64_t> H;
  static constexpr const hash<std::string> G;
  const auto l = reinterpret_cast<const neorados::IOContextImpl*>(&r.impl);
  // 对命名空间和键的散列分别移位后与池号组合。
  return H(l->oloc.pool) ^ (G(l->oloc.nspace) << 1) ^ (G(l->oloc.key) << 2);
}
}
