// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat <contact@redhat.com>
 * Author: Adam C. Emerson
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef NEORADOS_RADOS_HPP
#define NEORADOS_RADOS_HPP

#include <concepts>
#include <cstddef>
#include <memory>
#include <optional>
#include <tuple>
#include <string>
#include <string_view>
#include <type_traits>

#include <fmt/format.h>
#include <fmt/ostream.h>

#include <boost/asio/any_completion_handler.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/consign.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>

#include <boost/smart_ptr/intrusive_ptr.hpp>

#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>
#include <boost/uuid/uuid.hpp>

#include <boost/system/error_code.hpp>

// Will be in C++20!

#include "include/expected.hpp"

// Had better be in C++20. Why is this not in Boost?

#include "include/function2.hpp"

// Things broken out so we can decode them in Objecter.

#include "include/neorados/RADOS_Decodable.hpp"

// These are needed for RGW, but in general as a 'shiny new interface'
// we should try to use forward declarations and provide standard alternatives.

#include "include/common_fwd.h"

#include "include/buffer.h"
#include "include/rados/librados_fwd.hpp"

#include "common/ceph_time.h"

// For compile-time policing of class calls.
#include "include/rados/cls_traits.hpp"

namespace neorados {
class Object;
class IOContext;
}
namespace std {
template<>
struct hash<neorados::Object>;
template<>
struct hash<neorados::IOContext>;
}

namespace neorados {
namespace detail {
// 客户端代理把独立连接和复用 librados 连接的路径统一到同一套底层接口。
class Client;
// 给隐藏的实现类型预留对齐空间，构造时再静态核对大小和对齐。
template<std::size_t S, std::size_t Alignment = alignof(std::max_align_t)>
struct alignas(Alignment) aligned_storage {
  // 字节数组只承载对象，外层类负责原位构造和析构。
  std::byte data[S];
};
}

class RADOS;

// Exists mostly so that repeated operations on the same object don't
// have to pay for the string copy to construct an object_t.

// 对象名可以跨请求复用，池和快照由每次提交的 IOContext 决定。
class Object final {
  friend RADOS;
  friend std::hash<Object>;

public:
  // 默认构造空对象名，后续可赋入具体目标。
  Object();
  // 从以空字符结尾的名称创建自有副本。
  Object(const char* s);
  // 按视图长度保存名称，无需调用方继续持有视图。
  Object(std::string_view s);
  // 接收临时字符串的存储以构造内部 object_t。
  Object(std::string&& s);
  // 从仍需复用的字符串复制对象名。
  Object(const std::string& s);
  // 销毁在内嵌空间中构造的对象名。
  ~Object();

  // 复制得到可独立传入另一笔请求的名称。
  Object(const Object& o);
  Object& operator =(const Object& o);

  // 移动时转交名称存储，源对象仍负责自身析构。
  Object(Object&& o);
  Object& operator =(Object&& o);

  // 返回借用视图，赋值、移动或销毁后不能依赖原地址。
  operator std::string_view() const;

  friend std::ostream& operator <<(std::ostream& m, const Object& o);
  // 排序依据内部 object_t，同名对象在不同池中的位置不参与比较。
  friend bool operator <(const Object& lhs, const Object& rhs);
  friend bool operator <=(const Object& lhs, const Object& rhs);
  friend bool operator >=(const Object& lhs, const Object& rhs);
  friend bool operator >(const Object& lhs, const Object& rhs);

  // 相等只表示对象名相同，定位还要核对上下文。
  friend bool operator ==(const Object& lhs, const Object& rhs);
  friend bool operator !=(const Object& lhs, const Object& rhs);

private:

  // 为内部 object_t 预留固定字节数，避免公开其定义。
  static constexpr std::size_t impl_size = 4 * 8;
  // 这里直接存放对象名实现，提交时由 RADOS 取出。
  detail::aligned_storage<impl_size> impl;
};

// 指定快照目录视图，供列举对象的各个快照版本使用。
inline constexpr std::uint64_t snap_dir = -1;
// 指定当前可写版本，也是默认读取视图。
inline constexpr std::uint64_t snap_head = -2;

// Not the same as the librados::IoCtx, but it does gather together
// some of the same metadata. Since we're likely to do multiple
// operations in the same pool or namespace, it doesn't make sense to
// redo a bunch of lookups and string copies.

// 每次 execute 按值取得定位、读快照、写快照上下文和附加标志。
class IOContext final {
  friend RADOS;
  friend std::hash<IOContext>;

public:

  // 初始读目标为当前版本，写快照上下文为空。
  IOContext();
  // 已知池号时可省略命名空间和定位键。
  explicit IOContext(std::int64_t pool);
  // 命名空间区分对象，定位键可使不同名称使用相同的放置输入。
  IOContext(std::int64_t pool, std::string ns, std::string key = {});
  // 析构内嵌的定位字符串和快照列表。
  ~IOContext();

  // 复制后可分别修改两笔请求的快照选择。
  IOContext(const IOContext& rhs);
  IOContext& operator =(const IOContext& rhs);

  // 移动上下文时一并转交定位信息和快照列表。
  IOContext(IOContext&& rhs);
  IOContext& operator =(IOContext&& rhs);

  // 池号用于查询 OSDMap，也供池级接口从上下文中单独提取。
  std::int64_t get_pool() const;
  // 更换池号会保留原命名空间和快照设置。
  void set_pool(std::int64_t _pool) &;
  // 临时上下文可继续串接其他定位设置。
  IOContext&& set_pool(std::int64_t _pool) &&;

  // 命名空间视图借用内部字符串，空串表示默认命名空间。
  std::string_view get_ns() const;
  // 转入新的命名空间字符串后应重新获取视图。
  void set_ns(std::string ns) &;
  // 返回同一临时上下文以继续设置定位键。
  IOContext&& set_ns(std::string ns) &&;

  // 定位键视图不包含对象名，未设置键时可以为空。
  std::string_view get_key() const;
  // 设置键会把显式哈希重置为 -1，让放置路径重新计算。
  void set_key(std::string key) &;
  // 链式设置同样会取消此前指定的哈希。
  IOContext&& set_key(std::string key) &&;

  // 返回显式放置哈希，-1 表示没有指定。
  std::int64_t get_hash() const;
  // 设置哈希会清空定位键，两种覆盖方式不能同时保留。
  void set_hash(std::int64_t hash) &;
  // 链式调用中最后一次设置键或哈希决定最终定位方式。
  IOContext&& set_hash(std::int64_t hash) &&;

  // 读取单个快照号，写请求另取 SnapContext。
  std::uint64_t get_read_snap() const;
  // 仅改变后续读操作选取的对象版本。
  void set_read_snap(std::uint64_t snapid) &;
  // 临时上下文可直接带着选定版本传给读入口。
  IOContext&& set_read_snap(std::uint64_t snapid) &&;

  // I can't actually move-construct here since snapid_t is its own
  // separate class type, not an alias.
  // 非空时复制出序号和快照号列表，空上下文返回 nullopt。
  std::optional<
    std::pair<std::uint64_t,
	      std::vector<std::uint64_t>>> get_write_snap_context() const;
  // 传空值清除上下文，非法序列抛出 EINVAL 并保留原设置。
  // 序号不能超过 CEPH_MAXSNAP，非空列表首项不能超过序号，后续快照号必须严格递减。
  void set_write_snap_context(
    std::optional<std::pair<std::uint64_t,
                            std::vector<std::uint64_t>>> snapc) &;
  // 临时对象也先校验快照上下文，成功后才返回自身。
  IOContext&& set_write_snap_context(
    std::optional<std::pair<std::uint64_t,
                            std::vector<std::uint64_t>>> snapc) &&;

  // 这里只查询上下文附加标志，单次请求也能独立指定 FULL_TRY。
  bool get_full_try() const;
  // 真值置位，假值只清除上下文中的这一位。
  void set_full_try(bool full_try) &;
  // 链式返回的设置会在提交时与操作标志按位合并。
  IOContext&& set_full_try(bool full_try) &&;

  friend std::ostream& operator <<(std::ostream& m, const IOContext& o);
  // 排序只依次比较池号、命名空间和定位键。
  friend bool operator <(const IOContext& lhs, const IOContext& rhs);
  friend bool operator <=(const IOContext& lhs, const IOContext& rhs);
  friend bool operator >=(const IOContext& lhs, const IOContext& rhs);
  friend bool operator >(const IOContext& lhs, const IOContext& rhs);

  // 即使显式哈希、快照或满池策略不同，这三个字段相同仍判等。
  friend bool operator ==(const IOContext& lhs, const IOContext& rhs);
  friend bool operator !=(const IOContext& lhs, const IOContext& rhs);

private:

  // 固定空间须容纳定位器、两种快照状态及附加标志。
  static constexpr std::size_t impl_size = 16 * 8;
  // 由 IOContext 管理内嵌实现的生命周期，按值传递无需共享可变状态。
  detail::aligned_storage<impl_size> impl;
};

// 枚举时用此特殊值跨命名空间查找，空串只选默认命名空间。
inline const std::string all_nspaces("\001");

// 这些数值直接编码为 OSD 比较操作，依次表示等于、不等及四种大小关系。
enum class cmp_op : std::uint8_t {
  eq  = 1,
  ne  = 2,
  gt  = 3,
  gte = 4,
  lt  = 5,
  lte = 6
};

// 一条 OMAP 断言把键、比较关系和待比较的值绑定在一起。
struct cmp_assertion {
  // 指定被检查的 OMAP 键。
  std::string attr;
  // 指定该键应满足的比较关系。
  cmp_op op;
  // 保存比较用的二进制值，编码时排在关系码之前。
  ceph::buffer::list bl;
};

namespace alloc_hint {
// 每一位描述预计的访问模式，作为分配建议随 SETALLOCHINT 发出。
enum alloc_hint_t {
  // 写入位置预计顺序推进。
  sequential_write = 1,
  // 写偏移预计分散跳转。
  random_write = 2,
  // 读取以连续范围为主。
  sequential_read = 4,
  // 读取以随机范围为主。
  random_read = 8,
  // 预计只在对象尾部追加。
  append_only = 16,
  // 预计内容写成后保持不变。
  immutable = 32,
  // 提示对象预计很快删除。
  shortlived = 64,
  // 提示对象预计长期保留。
  longlived = 128,
  // 提示数据有压缩收益。
  compressible = 256,
  // 提示压缩这类内容可能收益很低。
  incompressible = 512
};
}

namespace hash_alg {
// 选择 32 位 xxHash，初值和每块结果都按 32 位编码。
struct xxhash32_t {
  using init_value = std::uint32_t;
  using hash_value = std::uint32_t;
};
// 选择 64 位 xxHash，初值与结果向量元素都扩为 64 位。
struct xxhash64_t {
  using init_value = std::uint64_t;
  using hash_value = std::uint64_t;
};
// CRC32C 使用 32 位初值和校验结果。
struct crc32c_t {
  using init_value = std::uint32_t;
  using hash_value = std::uint32_t;
};

// 三个常量用于推导算法类型，实际初值由调用者另传。
inline constexpr xxhash32_t xxhash32;
inline constexpr xxhash64_t xxhash64;
inline constexpr crc32c_t crc32c;
};

// 此处只要求括号内表达式合法，具体算法还依赖实现中的映射和显式实例化。
template<typename T>
concept HashAlg = requires {
  // Just enumerate, what's supported is what's on the OSD.
  (std::is_same_v<hash_alg::xxhash32_t, T> ||
   std::is_same_v<hash_alg::xxhash64_t, T> ||
   std::is_same_v<hash_alg::crc32c_t, T>);
};

class Op;
class ReadOp;
class WriteOp;

// 把可作用于公共 Op 的类方法组装器适配给读链和写链。
template<std::invocable<Op&> F>
class ClsOp {
  // 按值保存可调用对象及其捕获的输入，执行组装时以右值调用。
  F f;
public:
  // 接收组装器的所有权，尚未向 OSD 发请求。
  ClsOp(F&& f) : f(std::move(f)) {}

  // 在已有读操作上追加步骤并保持左值引用。
  ReadOp& operator()(ReadOp& op) {
    std::move(f)(op);
    return op;
  }

  // 临时读操作也作为可修改的左值传给组装器，再恢复右值返回。
  ReadOp&& operator()(ReadOp&& op) {
    std::move(f)(op);
    return std::move(op);
  }

  // 公共组装器也能把同样的步骤插入写操作序列。
  WriteOp& operator()(WriteOp& op) {
    std::move(f)(op);
    return op;
  }

  // 保留写操作的右值类别，便于直接移交给 execute。
  WriteOp&& operator()(WriteOp&& op) {
    std::move(f)(op);
    return std::move(op);
  }
};

// 只提供接受 ReadOp 的入口，使组装器可以调用读专用方法。
template<std::invocable<ReadOp&> F>
class ClsReadOp {
  // 捕获的解码目标仍需由调用者保持到请求完成。
  F f;
public:
  // 移入读组装器，等 exec 选定目标后再调用。
  ClsReadOp(F&& f) : f(std::move(f)) {}

  // 修改调用方已有的读序列，后续步骤仍追加到该序列。
  ReadOp& operator()(ReadOp& op) {
    std::move(f)(op);
    return op;
  }

  // 在临时读序列上完成组装后把它交回调用链。
  ReadOp&& operator()(ReadOp&& op) {
    std::move(f)(op);
    return std::move(op);
  }
};

// 只对 WriteOp 开放可能改变对象内容的组装器。
template<std::invocable<WriteOp&> F>
class ClsWriteOp {
  // 保存写入所需的捕获状态，调用时可从中移走数据。
  F f;
public:
  // 接管写组装器，不在构造阶段执行写入。
  ClsWriteOp(F&& f) : f(std::move(f)) {}

  // 就地扩充已有写请求，返回原引用供继续追加。
  WriteOp& operator()(WriteOp& op) {
    std::move(f)(op);
    return op;
  }

  // 临时写序列完成组装后仍可被移动提交。
  WriteOp&& operator()(WriteOp&& op) {
    std::move(f)(op);
    return std::move(op);
  }
};

// 按顺序收集同一对象的子操作及各自的结果接收位置。
class Op {
  friend RADOS;

public:

  // 禁止复制含有独占回调的操作序列。
  Op(const Op&) = delete;
  Op& operator =(const Op&) = delete;
  // 移动时转交回调和输出指针，源序列恢复为空并清除指定的修改时间。
  Op(Op&&);
  Op& operator =(Op&&);
  // 释放仍留在组装器中的操作和回调。
  ~Op();

  // 将末项设为排他操作，以下七个设置都要求已有子操作且会覆盖末项原有标志。
  void set_excl();
  // 允许该子操作失败后继续执行后续步骤。
  void set_failok();
  // 提示最后一项访问位置随机。
  void set_fadvise_random();
  // 提示最后一项按顺序访问。
  void set_fadvise_sequential();
  // 提示近期还会用到这段数据。
  void set_fadvise_willneed();
  // 提示本次访问后近期无需保留数据。
  void set_fadvise_dontneed();
  // 请求本次访问尽量绕过缓存。
  void set_fadvise_nocache();

  // 从字节偏移 off 比较，失配时可选输出记录相对比较起点的位置，其他结果写入无符号的 -1。
  void cmpext(uint64_t off, ceph::buffer::list cmp_bl,
	      uint64_t* unmatch = nullptr);
  // 按字符串模式检查扩展属性的内容。
  void cmpxattr(std::string_view name, cmp_op op,
		const ceph::buffer::list& val);
  // 先编码无符号整数，再按数值模式比较属性。
  void cmpxattr(std::string_view name, cmp_op op, std::uint64_t val);
  // 把期望对象版本作为后续步骤的执行条件。
  void assert_version(uint64_t ver);
  // 追加不接收大小和时间的 stat，借其返回值检查存在性。
  void assert_exists();
  // 将多条键值断言编码到同一个 OMAP 比较子操作。
  void cmp_omap(const std::vector<cmp_assertion>& assertions);

 protected:
  // These methods being protected is part of the compile-time protection for
  // read/write execs.
  // 登记类方法的输出缓冲和独立错误位置，调用方负责维持其有效期。
  void exec_impl(std::string_view cls, std::string_view method,
            const ceph::buffer::list& inbl,
            ceph::buffer::list* out,
            boost::system::error_code* ec);

  // 把子操作状态和借用的返回数据交给一次性回调。
  void exec_impl(std::string_view cls, std::string_view method,
            const ceph::buffer::list& inbl,
            fu2::unique_function<void(boost::system::error_code,
                                      const ceph::buffer::list&) &&> f);
  // 需要保留方法的整数返回值时使用这个回调签名。
  void exec_impl(std::string_view cls, std::string_view method,
            const ceph::buffer::list& inbl,
            fu2::unique_function<void(boost::system::error_code, int,
                                      const ceph::buffer::list&) &&> f);
  // 只接收子操作错误码时无需分配输出缓冲。
  void exec_impl(std::string_view cls, std::string_view method,
            const ceph::buffer::list& inbl,
            boost::system::error_code* ec);
  // templates don't work well with default arguments.
  // 调用者不取单项结果时仍保留整笔请求的完成通知。
  void exec_impl(std::string_view cls, std::string_view method,
          const ceph::buffer::list& inbl) {
    // 显式指定错误码指针类型，避免空指针选错重载。
    exec_impl(cls, method, inbl, (boost::system::error_code*)nullptr);
  }
  // 只要求回填方法输出时省略单项错误位置。
  void exec_impl(std::string_view cls, std::string_view method,
          const ceph::buffer::list& inbl,
          ceph::buffer::list* out) {
    // 保留输出指针并将错误位置置空。
    exec_impl(cls, method, inbl, out, (boost::system::error_code*)nullptr);
  }
 public:

  /**
   * Execute an OSD class method on an object
   *
   * The OSD has a plugin mechanism for performing complicated
   * operations on an object atomically. These plugins are called
   * "Ceph Classes". This function allows librados users to call the custom
   * methods. The input and output formats are defined by the Ceph Class.
   * Ceph Classes in ceph.git can be found in src/cls subdirectories
   *
   * This Op may be a read, so only read execs are permitted with this interface
   *
   * @param method the method as defined in cls/<class>/cls_<class>_ops.h
   * @param inbl where to find input
   * @param out (optional) where to store output
   * @param ec (optional) storage for error code
   * @param f (optional) handler callback
   * @returns return code (>=0 for success, otherwise stanard OSD errors)
   */
  // 公共入口可能被读请求使用，因此只能组装只读类方法。
  template <typename Tag, typename ClassID, typename... Args>
  void exec(const ClsMethod<Tag, ClassID>& method, const ceph::buffer::list& inbl, Args&&... args) {
    // 在展开参数之前按方法标签拒绝可能写入的调用。
    static_assert(FlagTraits<Tag>::is_readonly,
      "Attempt to call a non-readonly class method as part of a non-write op ");
    // 将类名、方法名和结果接收方式登记到当前序列。
    exec_impl(method.cls, method.name, inbl, std::forward<Args>(args)...);
  }

  // Flags that apply to all ops in the operation vector
  // 允许在可用副本间分担读取。
  void balance_reads();
  // 提示优先从距离较近的副本读取。
  void localize_reads();
  // 要求读与写按序处理。
  void order_reads_writes();
  // 指示 OSD 忽略缓存层的常规处理。
  void ignore_cache();
  // 请求跳过 OSD 的对象读写锁，不提供客户端线程同步。
  void skiprwlocks();
  // 禁止 Objecter 将请求自动映射到覆盖池。
  void ignore_overlay();
  // 满池时仍尝试发送，由服务端返回操作结果。
  void full_try();
  // 设置强制处理满池请求的标志，区别于允许尝试后报错。
  void full_force();
  // 指示忽略对象重定向。
  void ignore_redirect();
  // 请求检查写快照上下文的顺序。
  void ordersnap();
  // 请求返回各子操作的结果向量。
  void returnvec();

  // 只计入实际子操作，单设请求级标志不会使空请求变为非空。
  std::size_t size() const;
  // 整笔请求只回传错误码，数据和版本经另行登记的地址交付。
  using Signature = void(boost::system::error_code);
  // 擦除处理器具体类型后可跨过模板接口传给 Objecter。
  using Completion = boost::asio::any_completion_handler<Signature>;

  friend std::ostream& operator <<(std::ostream& m, const Op& o);
protected:
  // 从空序列开始，具体读写类型决定提交路径。
  Op();
  // 固定空间容纳 ObjectOperation 和可选的修改时间。
  static constexpr std::size_t impl_size = 85 * 8;
  // 组装阶段由当前 Op 独占，提交时把内部序列移出。
  detail::aligned_storage<impl_size> impl;
};

// This class is /not/ thread-safe. If you want you can wrap it in
// something that locks it.

// 同一读序列的组装需要外部串行化，所有非空输出地址都须保持到完成。
class ReadOp final : public Op {
  friend RADOS;

public:

  // 空读序列可以移动提交，禁止复制其中的回调。
  ReadOp() = default;
  ReadOp(const ReadOp&) = delete;
  ReadOp(ReadOp&&) = default;

  ReadOp& operator =(const ReadOp&) = delete;
  ReadOp& operator =(ReadOp&&) = default;

  // 按字节偏移和长度登记读取，out 接收这一项的数据，ec 可单独接收错误。
  ReadOp& read(size_t off, uint64_t len, ceph::buffer::list* out,
	       boost::system::error_code* ec = nullptr) &;
  ReadOp&& read(size_t off, uint64_t len, ceph::buffer::list* out,
		boost::system::error_code* ec = nullptr) && {
    // 复用左值实现登记输出，再交回可移动的读序列。
    return std::move(read(off, len, out, ec));
  }
  // 读取一个命名扩展属性的原始值。
  ReadOp& get_xattr(std::string_view name, ceph::buffer::list* out,
		    boost::system::error_code* ec = nullptr) &;
  ReadOp&& get_xattr(std::string_view name, ceph::buffer::list* out,
		     boost::system::error_code* ec = nullptr) && {
    // 临时请求保留同一组属性输出地址。
    return std::move(get_xattr(name, out, ec));
  }
  // 单独读取 OMAP 头部，无需枚举键值。
  ReadOp& get_omap_header(ceph::buffer::list* bl,
			  boost::system::error_code* ec = nullptr) &;
  ReadOp&& get_omap_header(ceph::buffer::list* bl,
			   boost::system::error_code* ec = nullptr) && {
    // 将头部输出与本项错误位置一起登记。
    return std::move(get_omap_header(bl, ec));
  }
  // 稀疏读把有效数据和对应的字节偏移、长度对分开返回。
  ReadOp& sparse_read(uint64_t off, uint64_t len,
		      ceph::buffer::list* out,
		      std::vector<std::pair<std::uint64_t,
		                            std::uint64_t>>* extents,
		      boost::system::error_code* ec = nullptr) &;
  ReadOp&& sparse_read(uint64_t off, uint64_t len,
		       ceph::buffer::list* out,
		       std::vector<std::pair<std::uint64_t,
		                             std::uint64_t>>* extents,
		       boost::system::error_code* ec = nullptr) && {
    // 两个输出共同描述一次稀疏读取，须按区间顺序解释数据。
    return std::move(sparse_read(off, len, out, extents, ec));
  }

  // 查询对象字节数和修改时间，可省略不需要的输出。
  ReadOp& stat(std::uint64_t* size, ceph::real_time* mtime,
	       boost::system::error_code* ec = nullptr) &;
  ReadOp&& stat(std::uint64_t* size, ceph::real_time* mtime,
		boost::system::error_code* ec = nullptr) && {
    // 复用同一条 stat 子操作收集元数据。
    return std::move(stat(size, mtime, ec));
  }

  // 从指定键之后取至多 max_return 个键，truncated 为真时应继续翻页。
  ReadOp& get_omap_keys(std::optional<std::string_view> start_after,
			std::uint64_t max_return,
			boost::container::flat_set<std::string>* keys,
			bool* truncated,
			boost::system::error_code* ec = nullptr) &;
  ReadOp&& get_omap_keys(std::optional<std::string_view> start_after,
			 std::uint64_t max_return,
			 boost::container::flat_set<std::string>* keys,
			 bool* truncated,
			 boost::system::error_code* ec = nullptr) && {
    // 旧回包缺少截断位时按是否取满推断，下一页可能为空。
    return std::move(get_omap_keys(start_after, max_return, keys, truncated, ec));
  }


  // 批量取回对象扩展属性，键为属性名。
  ReadOp& get_xattrs(boost::container::flat_map<std::string,
		                               ceph::buffer::list>* kv,
		     boost::system::error_code* ec = nullptr) &;
  ReadOp&& get_xattrs(boost::container::flat_map<std::string,
		                                ceph::buffer::list>* kv,
		      boost::system::error_code* ec = nullptr) && {
    // 返回读链时属性表仍由调用者持有。
    return std::move(get_xattrs(kv, ec));
  }

  // 在排他起点之后按前缀筛选，数量上限按键值对计。
  ReadOp& get_omap_vals(std::optional<std::string_view> start_after,
			std::optional<std::string_view> filter_prefix,
			uint64_t max_return,
			boost::container::flat_map<std::string,
		                                   ceph::buffer::list>* kv,
			bool* truncated,
			boost::system::error_code* ec = nullptr) &;
  ReadOp&& get_omap_vals(std::optional<std::string_view> start_after,
			 std::optional<std::string_view> filter_prefix,
			 uint64_t max_return,
			 boost::container::flat_map<std::string,
		                                    ceph::buffer::list>* kv,
			 bool* truncated,
			 boost::system::error_code* ec = nullptr) && {
    // 同时登记结果表和截断位，便于用末键续读。
    return std::move(get_omap_vals(start_after, filter_prefix, max_return, kv,
				   truncated, ec));
  }

  // 已知目标键时可直接查值，无需从头分页。
  ReadOp& get_omap_vals_by_keys(
    const boost::container::flat_set<std::string>& keys,
    boost::container::flat_map<std::string, ceph::buffer::list>* kv,
    boost::system::error_code* ec = nullptr) &;
  ReadOp&& get_omap_vals_by_keys(
    const boost::container::flat_set<std::string>& keys,
    boost::container::flat_map<std::string, ceph::buffer::list>* kv,
    boost::system::error_code* ec = nullptr) && {
    // 传入待查键集和独立的结果表。
    return std::move(get_omap_vals_by_keys(keys, kv, ec));
  }

  // 解码器向向量追加观察者，重复使用容器时应留意旧条目。
  ReadOp& list_watchers(std::vector<ObjWatcher>* watchers,
			boost::system::error_code* ec = nullptr) &;
  ReadOp&& list_watchers(std::vector<ObjWatcher>* watchers,
			 boost::system::error_code* ec = nullptr) && {
    // 临时读操作也把观察者列表留给调用方接收。
    return std::move(list_watchers(watchers, ec));
  }

  // 读取对象快照目录，成功解码时重建克隆列表和序号。
  ReadOp& list_snaps(struct SnapSet* snaps,
		     boost::system::error_code* ec = nullptr) &;
  ReadOp&& list_snaps(struct SnapSet* snaps,
		      boost::system::error_code* ec = nullptr) && {
    // 这里只追加列举步骤，读快照视图仍由提交时的上下文指定。
    return std::move(list_snaps(snaps, ec));
  }

  // 按字节范围和分块大小请求校验，算法类型决定初值与输出元素宽度。
  template<HashAlg T>
  ReadOp& checksum(T, const typename T::init_value& iv,
		   std::uint64_t off, std::uint64_t len,
		   std::uint64_t chunk_size,
		   std::vector<typename T::hash_value>* out,
		   boost::system::error_code* ec = nullptr) &;
  template<HashAlg T>
  ReadOp&& checksum(T t, const typename T::init_value& iv,
		    std::uint64_t off, std::uint64_t len,
		    std::uint64_t chunk_size,
		    std::vector<typename T::hash_value>* out,
		    boost::system::error_code* ec = nullptr) && {
    // 登记回包解码器，子操作成功后才把校验值向量移入输出。
    return std::move(checksum(t, iv, off, len, chunk_size, out, ec));
  }

  // Chaining versions of functions from Op
  // 为已有读链的末项设置排他标志。
  ReadOp& set_excl() & {
    Op::set_excl();
    return *this;
  }
  ReadOp&& set_excl() && {
    // 只改临时序列末项，保留读操作类型。
    Op::set_excl();
    return std::move(*this);
  }

  // 允许末项失败后继续读取其他结果。
  ReadOp& set_failok() & {
    Op::set_failok();
    return *this;
  }
  ReadOp&& set_failok() && {
    // 在追加下一项之前标记当前项可失败。
    Op::set_failok();
    return std::move(*this);
  }

  // 将最后一次读取标为随机访问。
  ReadOp& set_fadvise_random() & {
    Op::set_fadvise_random();
    return *this;
  }
  ReadOp&& set_fadvise_random() && {
    // 临时链上的随机访问提示也只作用于末项。
    Op::set_fadvise_random();
    return std::move(*this);
  }

  // 提示最后一次读取按顺序进行。
  ReadOp& set_fadvise_sequential() & {
    Op::set_fadvise_sequential();
    return *this;
  }
  ReadOp&& set_fadvise_sequential() && {
    // 在临时请求中选择顺序访问模式。
    Op::set_fadvise_sequential();
    return std::move(*this);
  }

  // 提示保留末项数据供近期复用。
  ReadOp& set_fadvise_willneed() & {
    Op::set_fadvise_willneed();
    return *this;
  }
  ReadOp&& set_fadvise_willneed() && {
    // 把近期复用提示附到当前读取。
    Op::set_fadvise_willneed();
    return std::move(*this);
  }

  // 提示读完后无需继续缓存该范围。
  ReadOp& set_fadvise_dontneed() & {
    Op::set_fadvise_dontneed();
    return *this;
  }
  ReadOp&& set_fadvise_dontneed() && {
    // 将近期不再使用的提示限制在末项。
    Op::set_fadvise_dontneed();
    return std::move(*this);
  }

  // 请求最后一次读取尽量不使用缓存。
  ReadOp& set_fadvise_nocache() & {
    Op::set_fadvise_nocache();
    return *this;
  }
  ReadOp&& set_fadvise_nocache() && {
    // 为临时读链中的当前项选择无缓存提示。
    Op::set_fadvise_nocache();
    return std::move(*this);
  }

  // 在读取结果前检查指定范围是否符合预期。
  ReadOp& cmpext(uint64_t off, ceph::buffer::list cmp_bl,
		 uint64_t* unmatch = nullptr) & {
    Op::cmpext(off, std::move(cmp_bl), unmatch);
    return *this;
  }
  ReadOp&& cmpext(uint64_t off, ceph::buffer::list cmp_bl,
		  uint64_t* unmatch = nullptr) && {
    // 转交比较缓冲，失配位置仍写回调用方地址。
    Op::cmpext(off, std::move(cmp_bl), unmatch);
    return std::move(*this);
  }

  // 用字符串属性值限定后续读取。
  ReadOp& cmpxattr(std::string_view name, cmp_op op,
		   const ceph::buffer::list& val) & {
    Op::cmpxattr(name, op, val);
    return *this;
  }
  ReadOp&& cmpxattr(std::string_view name, cmp_op op,
		    const ceph::buffer::list& val) && {
    // 把属性名、关系和二进制值交给字符串比较路径。
    Op::cmpxattr(name, op, val);
    return std::move(*this);
  }

  // 按整数关系验证属性后再继续读。
  ReadOp& cmpxattr(std::string_view name, cmp_op op, std::uint64_t val) & {
    Op::cmpxattr(name, op, val);
    return *this;
  }
  ReadOp&& cmpxattr(std::string_view name, cmp_op op, std::uint64_t val) && {
    // 整数重载会选择数值编码，避免按字符串排序。
    Op::cmpxattr(name, op, val);
    return std::move(*this);
  }

  // 只接受指定版本上的读取。
  ReadOp& assert_version(uint64_t ver) & {
    Op::assert_version(ver);
    return *this;
  }
  ReadOp&& assert_version(uint64_t ver) && {
    // 将版本检查插入当前读序列的位置。
    Op::assert_version(ver);
    return std::move(*this);
  }

  // 在后续步骤前显式检查对象是否存在。
  ReadOp& assert_exists() & {
    Op::assert_exists();
    return *this;
  }
  ReadOp&& assert_exists() && {
    // 复用无输出的 stat 实现存在性断言。
    Op::assert_exists();
    return std::move(*this);
  }

  // 要求对象的 OMAP 满足给定的键值条件。
  ReadOp& cmp_omap(const std::vector<cmp_assertion>& assertions) & {
    Op::cmp_omap(assertions);
    return *this;
  }
  ReadOp&& cmp_omap(const std::vector<cmp_assertion>& assertions) && {
    // 把整组断言作为一项插入临时读链。
    Op::cmp_omap(assertions);
    return std::move(*this);
  }

  // 通过带标签的方法描述构造读类调用。
  template <typename Tag, typename ClassID, typename... Args>
  ReadOp& exec(const ClsMethod<Tag, ClassID>& method, Args&&... args) & {
    // 写方法不能随只读请求发送。
    static_assert(FlagTraits<Tag>::is_readonly,
      "Attempt to call a non-readonly class method as part of read. ");
    // 由转发参数决定结果写入指针还是交给解码回调。
    Op::exec_impl(method.cls, method.name, std::forward<Args>(args)...);
    return *this;
  }

  // 临时读链沿用相同的类方法权限检查。
  template <typename Tag, typename ClassID, typename... Args>
  ReadOp&& exec(const ClsMethod<Tag, ClassID>& method, Args&&... args) && {
    // 在编译期拒绝未标明只读的方法。
    static_assert(FlagTraits<Tag>::is_readonly,
      "Attempt to call a non-readonly class method as part of read. ");
    // 追加类调用后仍可移动整条读链。
    Op::exec_impl(method.cls, method.name, std::forward<Args>(args)...);
    return std::move(*this);
  }

  // 就地运行可跨读写复用的组装器。
  template<typename F>
  ReadOp& exec(ClsOp<F>&& clsop) & {
    return clsop(*this);
  }
  // 把公共组装器返回的引用恢复为右值。
  template<typename F>
  ReadOp&& exec(ClsOp<F>&& clsop) && {
    return std::move(clsop(*this));
  }
  // 允许组装器追加 ReadOp 专有的取数步骤。
  template<typename F>
  ReadOp& exec(ClsReadOp<F>&& clsop) & {
    return clsop(*this);
  }
  // 将读专用组装结果直接交给下一步或提交入口。
  template<typename F>
  ReadOp&& exec(ClsReadOp<F>&& clsop) && {
    return std::move(clsop(*this));
  }

  // Flags that apply to all ops in the operation vector
  // 为整笔读请求启用副本负载分担。
  ReadOp& balance_reads() & {
    Op::balance_reads();
    return *this;
  }
  ReadOp&& balance_reads() && {
    // 临时读链也允许从副本中选择读取目标。
    Op::balance_reads();
    return std::move(*this);
  }
  // 按位置就近选择读副本。
  ReadOp& localize_reads() & {
    Op::localize_reads();
    return *this;
  }
  ReadOp&& localize_reads() && {
    // 提交前保留就近读取偏好。
    Op::localize_reads();
    return std::move(*this);
  }
  // 让本次读参与读写排序。
  ReadOp& order_reads_writes() & {
    Op::order_reads_writes();
    return *this;
  }
  ReadOp&& order_reads_writes() && {
    // 为临时读请求增加读写顺序约束。
    Op::order_reads_writes();
    return std::move(*this);
  }
  // 跳过常规缓存层处理。
  ReadOp& ignore_cache() & {
    Op::ignore_cache();
    return *this;
  }
  ReadOp&& ignore_cache() && {
    // 为整条临时读链附加忽略缓存标志。
    Op::ignore_cache();
    return std::move(*this);
  }
  // 请求跳过服务端对象读写锁。
  ReadOp& skiprwlocks() & {
    Op::skiprwlocks();
    return *this;
  }
  ReadOp&& skiprwlocks() && {
    // 此标志不保护并发修改同一读序列的线程。
    Op::skiprwlocks();
    return std::move(*this);
  }
  // 保持原池定位，避免自动改投覆盖池。
  ReadOp& ignore_overlay() & {
    Op::ignore_overlay();
    return *this;
  }
  ReadOp&& ignore_overlay() && {
    // 临时读取沿用指定池而忽略覆盖关系。
    Op::ignore_overlay();
    return std::move(*this);
  }
  // 满池时允许尝试执行这笔请求。
  ReadOp& full_try() & {
    Op::full_try();
    return *this;
  }
  ReadOp&& full_try() && {
    // 把满池尝试策略限定在本次读链。
    Op::full_try();
    return std::move(*this);
  }
  // 附加强制满池处理标志。
  ReadOp& full_force() & {
    Op::full_force();
    return *this;
  }
  ReadOp&& full_force() && {
    // 该标志随读请求发送，不改变上下文默认值。
    Op::full_force();
    return std::move(*this);
  }
  // 要求忽略对象重定向信息。
  ReadOp& ignore_redirect() & {
    Op::ignore_redirect();
    return *this;
  }
  ReadOp&& ignore_redirect() && {
    // 保持当前读链的忽略重定向设置。
    Op::ignore_redirect();
    return std::move(*this);
  }
  // 给请求附加快照顺序检查标志。
  ReadOp& ordersnap() & {
    Op::ordersnap();
    return *this;
  }
  ReadOp&& ordersnap() && {
    // 设置标志不会替换 IOContext 选择的读快照。
    Op::ordersnap();
    return std::move(*this);
  }
  // 请求保留每项的返回结果。
  ReadOp& returnvec() & {
    Op::returnvec();
    return *this;
  }
  ReadOp&& returnvec() && {
    // 整体完成签名仍只传递一个错误码。
    Op::returnvec();
    return std::move(*this);
  }
};

// 把前置条件、写入和元数据更新按追加顺序组成单对象请求。
class WriteOp final : public Op {
  friend RADOS;
public:

  // 写序列可转移所有权，不能复制后分别提交。
  WriteOp() = default;
  WriteOp(const WriteOp&) = delete;
  WriteOp(WriteOp&&) = default;

  WriteOp& operator =(const WriteOp&) = delete;
  WriteOp& operator =(WriteOp&&) = default;

  // 指定整笔修改时间，未设置时由 execute_ 在提交阶段取当前时间。
  WriteOp& set_mtime(ceph::real_time t) &;
  WriteOp&& set_mtime(ceph::real_time t) && {
    // 仅设置时间不会追加写子操作。
    return std::move(set_mtime(t));
  }
  // 排他创建遇到已有对象时报错，非排他创建允许对象已存在。
  WriteOp& create(bool exclusive) &;
  WriteOp&& create(bool exclusive) && {
    // 将排他选择传给创建步骤后可继续追加数据。
    return std::move(create(exclusive));
  }
  // 从指定字节偏移覆盖缓冲所含的数据，长度由缓冲决定。
  WriteOp& write(uint64_t off, ceph::buffer::list bl) &;
  WriteOp&& write(uint64_t off, ceph::buffer::list bl) && {
    // 移交数据缓冲并返回写序列，此时仍未调用 Objecter。
    return std::move(write(off, std::move(bl)));
  }
  // 用给定内容整体替换对象数据，旧尾部不保留。
  WriteOp& write_full(ceph::buffer::list bl) &;
  WriteOp&& write_full(ceph::buffer::list bl) && {
    // 将完整的新内容转入覆盖操作。
    return std::move(write_full(std::move(bl)));
  }
  // 从 off 开始重复写入模式块，write_len 是总字节数。
  WriteOp& writesame(std::uint64_t off, std::uint64_t write_len,
		     ceph::buffer::list bl) &;
  WriteOp&& writesame(std::uint64_t off, std::uint64_t write_len,
		      ceph::buffer::list bl) && {
    // 模式缓冲只传一次，目标范围长度另行传递。
    return std::move(writesame(off, write_len, std::move(bl)));
  }
  // 将内容追加到执行时的对象末尾。
  WriteOp& append(ceph::buffer::list bl) &;
  WriteOp&& append(ceph::buffer::list bl) && {
    // 交给追加操作决定位置，客户端无需先查询长度。
    return std::move(append(std::move(bl)));
  }
  // 追加删除目标对象的子操作。
  WriteOp& remove() &;
  WriteOp&& remove() && {
    // 保留删除前已经组装的条件检查。
    return std::move(remove());
  }
  // 把对象逻辑长度调整为 off 字节。
  WriteOp& truncate(uint64_t off) &;
  WriteOp&& truncate(uint64_t off) && {
    // 长度参数表示新的对象末尾位置。
    return std::move(truncate(off));
  }
  // 从 off 起将 len 字节范围置零。
  WriteOp& zero(uint64_t off, uint64_t len) &;
  WriteOp&& zero(uint64_t off, uint64_t len) && {
    // 传递范围即可，无需构造等长的全零缓冲。
    return std::move(zero(off, len));
  }
  // 删除一个命名扩展属性。
  WriteOp& rmxattr(std::string_view name) &;
  WriteOp&& rmxattr(std::string_view name) && {
    // 将属性删除插入当前写序列。
    return std::move(rmxattr(name));
  }
  // 用二进制缓冲设置指定扩展属性。
  WriteOp& setxattr(std::string_view name,
		    ceph::buffer::list bl) &;
  WriteOp&& setxattr(std::string_view name,
		     ceph::buffer::list bl) && {
    // 移交属性值，后续步骤仍作用于同一对象。
    return std::move(setxattr(name, std::move(bl)));
  }
  // 请求将当前对象回滚到指定快照的状态。
  WriteOp& rollback(uint64_t snapid) &;
  WriteOp&& rollback(uint64_t snapid) && {
    // 回滚是修改步骤，和选择历史读视图的作用不同。
    return std::move(rollback(snapid));
  }
  // 批量设置给定的 OMAP 键值对。
  WriteOp& set_omap(
    const boost::container::flat_map<std::string, ceph::buffer::list>& map) &;
  WriteOp&& set_omap(
    const boost::container::flat_map<std::string, ceph::buffer::list>& map) && {
    // 把整张输入表编码到一次更新中。
    return std::move(set_omap(map));
  }
  // 单独更新 OMAP 头部。
  WriteOp& set_omap_header(ceph::buffer::list bl) &;
  WriteOp&& set_omap_header(ceph::buffer::list bl) && {
    // 将头部内容转入当前写操作。
    return std::move(set_omap_header(std::move(bl)));
  }
  // 追加清空对象 OMAP 的操作。
  WriteOp& clear_omap() &;
  WriteOp&& clear_omap() && {
    // 不需要先枚举要清除的键。
    return std::move(clear_omap());
  }
  // 仅移除给定键集合对应的 OMAP 项。
  WriteOp& rm_omap_keys(const boost::container::flat_set<std::string>& to_rm) &;
  WriteOp&& rm_omap_keys(const boost::container::flat_set<std::string>& to_rm) && {
    // 将选定的键集交给批量删除步骤。
    return std::move(rm_omap_keys(to_rm));
  }
  // 按字节提供预计对象大小和单次写入大小，底层自动为建议项设置 FAILOK。
  WriteOp& set_alloc_hint(uint64_t expected_object_size,
			  uint64_t expected_write_size,
			  alloc_hint::alloc_hint_t flags) &;
  WriteOp&& set_alloc_hint(uint64_t expected_object_size,
			   uint64_t expected_write_size,
			   alloc_hint::alloc_hint_t flags) && {
    // 一并传递访问模式，旧 OSD 不支持该建议时仍可继续后续写入。
    return std::move(set_alloc_hint(expected_object_size,
				    expected_write_size,
				    flags));
  }

  // Chaining versions of functions from Op
  // 为最后一个写步骤指定排他语义。
  WriteOp& set_excl() & {
    Op::set_excl();
    return *this;
  }
  WriteOp&& set_excl() && {
    // 排他标志覆盖当前项已有的子操作标志。
    Op::set_excl();
    return std::move(*this);
  }

  // 允许末项出错后继续后续修改。
  WriteOp& set_failok() & {
    Op::set_failok();
    return *this;
  }
  WriteOp&& set_failok() && {
    // 仅放宽当前项的失败处理，其他写步骤仍可使请求失败。
    Op::set_failok();
    return std::move(*this);
  }

  // 提示写偏移呈随机分布。
  WriteOp& set_fadvise_random() & {
    Op::set_fadvise_random();
    return *this;
  }
  WriteOp&& set_fadvise_random() && {
    // 随机访问提示绑定在刚追加的写步骤上。
    Op::set_fadvise_random();
    return std::move(*this);
  }

  // 提示写入位置连续推进。
  WriteOp& set_fadvise_sequential() & {
    Op::set_fadvise_sequential();
    return *this;
  }
  WriteOp&& set_fadvise_sequential() && {
    // 将顺序访问提示赋给末项。
    Op::set_fadvise_sequential();
    return std::move(*this);
  }

  // 提示写入的数据近期会再次访问。
  WriteOp& set_fadvise_willneed() & {
    Op::set_fadvise_willneed();
    return *this;
  }
  WriteOp&& set_fadvise_willneed() && {
    // 允许后端据此决定是否保留当前数据。
    Op::set_fadvise_willneed();
    return std::move(*this);
  }

  // 提示写完后近期无需复用这段数据。
  WriteOp& set_fadvise_dontneed() & {
    Op::set_fadvise_dontneed();
    return *this;
  }
  WriteOp&& set_fadvise_dontneed() && {
    // 在临时链中只标记最近的操作。
    Op::set_fadvise_dontneed();
    return std::move(*this);
  }

  // 请求本次写入尽量不占用缓存。
  WriteOp& set_fadvise_nocache() & {
    Op::set_fadvise_nocache();
    return *this;
  }
  WriteOp&& set_fadvise_nocache() && {
    // 这项缓存提示不改变写完成通知的条件。
    Op::set_fadvise_nocache();
    return std::move(*this);
  }

  // 先比较原内容，正常情况下只有匹配才继续修改。
  WriteOp& cmpext(uint64_t off, ceph::buffer::list cmp_bl,
		  uint64_t* unmatch = nullptr) & {
    Op::cmpext(off, std::move(cmp_bl), unmatch);
    return *this;
  }
  WriteOp&& cmpext(uint64_t off, ceph::buffer::list cmp_bl,
		   uint64_t* unmatch = nullptr) && {
    // 转移期望数据，失配时通过可选指针报告相对偏移。
    Op::cmpext(off, std::move(cmp_bl), unmatch);
    return std::move(*this);
  }

  // 用扩展属性的字符串比较约束后续写入。
  WriteOp& cmpxattr(std::string_view name, cmp_op op,
		   const ceph::buffer::list& val) & {
    Op::cmpxattr(name, op, val);
    return *this;
  }
  WriteOp&& cmpxattr(std::string_view name, cmp_op op,
		    const ceph::buffer::list& val) && {
    // 按字符串模式编码写前条件。
    Op::cmpxattr(name, op, val);
    return std::move(*this);
  }

  // 依照无符号整数关系检查扩展属性。
  WriteOp& cmpxattr(std::string_view name, cmp_op op, std::uint64_t val) & {
    Op::cmpxattr(name, op, val);
    return *this;
  }
  WriteOp&& cmpxattr(std::string_view name, cmp_op op, std::uint64_t val) && {
    // 把数值条件插入修改之前，避免客户端先读再写的间隙。
    Op::cmpxattr(name, op, val);
    return std::move(*this);
  }

  // 要求对象仍处于预期版本才继续修改。
  WriteOp& assert_version(uint64_t ver) & {
    Op::assert_version(ver);
    return *this;
  }
  WriteOp&& assert_version(uint64_t ver) && {
    // 将版本判断与后续更新置于同一请求。
    Op::assert_version(ver);
    return std::move(*this);
  }

  // 要求已有对象，避免后续写入隐式创建新对象。
  WriteOp& assert_exists() & {
    Op::assert_exists();
    return *this;
  }
  WriteOp&& assert_exists() && {
    // 缺失时可由上层根据 ENOENT 决定是否先复制父对象。
    Op::assert_exists();
    return std::move(*this);
  }

  // 在修改前验证一组 OMAP 条件。
  WriteOp& cmp_omap(const std::vector<cmp_assertion>& assertions) & {
    Op::cmp_omap(assertions);
    return *this;
  }
  WriteOp&& cmp_omap(const std::vector<cmp_assertion>& assertions) && {
    // 将多个键的比较合并成一个前置步骤。
    Op::cmp_omap(assertions);
    return std::move(*this);
  }

  /**
   * Execute an OSD class method on an object
   *
   * The OSD has a plugin mechanism for performing complicated
   * operations on an object atomically. These plugins are called
   * "Ceph Classes". This function allows librados users to call the custom
   * methods. The input and output formats are defined by the Ceph Class.
   * Ceph Classes in ceph.git can be found in src/cls subdirectories
   *
   * This is a write op, so all execs are permitted (including reads)
   *
   * @param method the method as defined in cls/<class>/cls_<class>_ops.h
   * @param inbl where to find input
   * @param out (optional) where to store output
   * @param ec (optional) storage for error code
   * @param f (optional) handler callback
   * @returns return code (>=0 for success, otherwise stanard OSD errors)
   */
  // 写请求可混合只读和修改类方法。
  template <typename Tag, typename ClassID, typename... Args>
  decltype(auto) exec(const ClsMethod<Tag, ClassID>& method, const ceph::buffer::list& inbl, Args&&... args) & {
    // 直接登记方法输入以及可选的输出或回调。
    Op::exec_impl(method.cls, method.name, inbl, std::forward<Args>(args)...);
    return *this;
  }

  // 临时写操作也接受两类方法并保留右值返回。
  template <typename Tag, typename ClassID, typename... Args>
  decltype(auto) exec(const ClsMethod<Tag, ClassID>& method, const ceph::buffer::list& inbl, Args&&... args) && {
    // 转发结果接收器，方法将在服务端随复合请求执行。
    Op::exec_impl(method.cls, method.name, inbl, std::forward<Args>(args)...);
    return std::move(*this);
  }

  // 把公共组装器应用到现有写序列。
  template<typename F>
  WriteOp& exec(ClsOp<F>&& clsop) & {
    return clsop(*this);
  }
  // 公共组装完成后恢复可移动的写引用。
  template<typename F>
  WriteOp&& exec(ClsOp<F>&& clsop) && {
    return std::move(clsop(*this));
  }
  // 允许写专用组装器追加修改对象的步骤。
  template<typename F>
  WriteOp& exec(ClsWriteOp<F>&& clsop) & {
    return clsop(*this);
  }
  // 让组装后的临时写请求可以直接移交给 execute。
  template<typename F>
  WriteOp&& exec(ClsWriteOp<F>&& clsop) && {
    return std::move(clsop(*this));
  }


  // Flags that apply to all ops in the operation vector
  // 附加读负载分担标志，写路径仍由 mutate 提交。
  WriteOp& balance_reads() & {
    Op::balance_reads();
    return *this;
  }
  WriteOp&& balance_reads() && {
    // 临时写序列不会因此转成只读请求。
    Op::balance_reads();
    return std::move(*this);
  }
  // 附加就近读偏好，保留写操作类型。
  WriteOp& localize_reads() & {
    Op::localize_reads();
    return *this;
  }
  WriteOp&& localize_reads() && {
    // 偏好设置本身不会选择写入目标。
    Op::localize_reads();
    return std::move(*this);
  }
  // 要求本次操作参与读写排序。
  WriteOp& order_reads_writes() & {
    Op::order_reads_writes();
    return *this;
  }
  WriteOp&& order_reads_writes() && {
    // 为整笔临时写请求保留顺序约束。
    Op::order_reads_writes();
    return std::move(*this);
  }
  // 指示忽略缓存层常规处理。
  WriteOp& ignore_cache() & {
    Op::ignore_cache();
    return *this;
  }
  WriteOp&& ignore_cache() && {
    // 跳过缓存处理的请求仍需等待写完成结果。
    Op::ignore_cache();
    return std::move(*this);
  }
  // 请求绕过服务端的对象读写锁。
  WriteOp& skiprwlocks() & {
    Op::skiprwlocks();
    return *this;
  }
  WriteOp&& skiprwlocks() && {
    // 设置该标志不会串行化客户端的组装操作。
    Op::skiprwlocks();
    return std::move(*this);
  }
  // 忽略覆盖池映射，保留指定的写入池。
  WriteOp& ignore_overlay() & {
    Op::ignore_overlay();
    return *this;
  }
  WriteOp&& ignore_overlay() && {
    // 让临时写链沿用原池定位。
    Op::ignore_overlay();
    return std::move(*this);
  }
  // 满池时仍尝试写入，调用方须检查最终错误。
  WriteOp& full_try() & {
    Op::full_try();
    return *this;
  }
  WriteOp&& full_try() && {
    // 仅对当前写请求附加满池尝试标志。
    Op::full_try();
    return std::move(*this);
  }
  // 请求在满池条件下强制执行写入。
  WriteOp& full_force() & {
    Op::full_force();
    return *this;
  }
  WriteOp&& full_force() && {
    // 强制标志不代表服务端已经接受写入。
    Op::full_force();
    return std::move(*this);
  }
  // 指示忽略写入目标的重定向。
  WriteOp& ignore_redirect() & {
    Op::ignore_redirect();
    return *this;
  }
  WriteOp&& ignore_redirect() && {
    // 将忽略重定向的选择带入提交路径。
    Op::ignore_redirect();
    return std::move(*this);
  }
  // 要求服务端检查写快照序号，防止使用过旧上下文。
  WriteOp& ordersnap() & {
    Op::ordersnap();
    return *this;
  }
  WriteOp&& ordersnap() && {
    // 真正的快照序列由提交时的 IOContext 提供。
    Op::ordersnap();
    return std::move(*this);
  }
  // 要求写回包携带各子操作的结果。
  WriteOp& returnvec() & {
    Op::returnvec();
    return *this;
  }
  WriteOp&& returnvec() && {
    // 保留分项结果不增加整笔写入的完成次数。
    Op::returnvec();
    return std::move(*this);
  }
};


// 容量查询返回的空间单位是 KiB，对象数单独统计。
struct FSStats {
  // 查询范围内的总容量。
  uint64_t kb;
  // 已使用的容量，不能直接当作用户数据字节数。
  uint64_t kb_used;
  // 报告的可用容量，供调用方估算剩余空间。
  uint64_t kb_avail;
  // 同一统计范围内的对象数量。
  uint64_t num_objects;
};

// From librados.h, maybe move into a common file. But I want to see
// if we need/want to amend/add/remove anything first.
// 按池名汇总分配量、对象状态、读写计数和压缩数据量。
struct PoolStats {
  // 数据和 OMAP 实际分配的字节数之和。
  /// space used in bytes
  uint64_t num_bytes;
  // 将分配字节数除以 1024 并向上取整。
  /// space used in KB
  uint64_t num_kb;
  // 池内对象总数，副本数另计。
  /// number of objects in the pool
  uint64_t num_objects;
  // 单列快照产生的对象克隆数。
  /// number of clones of objects
  uint64_t num_object_clones;
  // 池统计报告的对象副本总数。
  /// num_objects * num_replicas
  uint64_t num_object_copies;
  // 主副本所在位置缺失的对象计数。
  /// number of objects missing on primary
  uint64_t num_objects_missing_on_primary;
  // 尚无法找到可用副本的对象数。
  /// number of objects found on no OSDs
  uint64_t num_objects_unfound;
  // 仍可找到但冗余不足的对象统计。
  /// number of objects replicated fewer times than they should be
  /// (but found on at least one OSD)
  uint64_t num_objects_degraded;
  // 累计读操作数，同一对象可多次计入。
  /// number of objects read
  uint64_t num_rd;
  // 累计读取量，单位为 KiB。
  /// objects read in KB
  uint64_t num_rd_kb;
  // 累计写操作数，与当前对象数无直接对应关系。
  /// number of objects written
  uint64_t num_wr;
  // 累计写入量，单位为 KiB。
  /// objects written in KB
  uint64_t num_wr_kb;
  // 实现按倍率 1.0 汇总数据和 OMAP，不能假定已经扣除所有副本开销。
  /// bytes originally provided by user
  uint64_t num_user_bytes;
  // 进入压缩流程前的原始字节数。
  /// bytes passed compression
  uint64_t compressed_bytes_orig;
  // 压缩后内容占用的字节数。
  /// bytes resulted after compression
  uint64_t compressed_bytes;
  // 存储层实际为压缩数据分配的字节数，可包含对齐开销。
  /// bytes allocated at storage
  uint64_t compressed_bytes_alloc;
};

// Placement group, for PG commands
// PG 命令用池号和种子共同确定目标放置组。
struct PG {
  // 所属池号构造 pg_t 时放在第二个参数。
  uint64_t pool;
  // 池内放置组种子构造 pg_t 时放在第一个参数。
  uint32_t seed;
};

// 游标保留 Objecter 的对象排序位置，用于限定范围和跨页续查。
class Cursor final {
public:
  // 从默认的最小位置开始遍历。
  static Cursor begin();
  // 以最大位置作为遍历结束哨兵。
  static Cursor end();

  // 默认构造与 begin 使用相同的起点。
  Cursor();
  // 复制游标可独立保存本页的起始位置。
  Cursor(const Cursor&);
  Cursor& operator =(const Cursor&);
  // 移动时转交内部对象位置及其字符串。
  Cursor(Cursor&&);
  Cursor& operator =(Cursor&&);
  // 销毁内嵌的 hobject_t。
  ~Cursor();

  // 相等判断可用于确认是否已经到达结束游标。
  friend bool operator ==(const Cursor& lhs,
			  const Cursor& rhs);
  friend bool operator !=(const Cursor& lhs,
			  const Cursor& rhs);
  // 区间比较使用 hobject_t 顺序，不能按对象名字典序代替。
  friend bool operator <(const Cursor& lhs,
			 const Cursor& rhs);
  friend bool operator <=(const Cursor& lhs,
			  const Cursor& rhs);
  friend bool operator >=(const Cursor& lhs,
			  const Cursor& rhs);
  friend bool operator >(const Cursor& lhs,
			 const Cursor& rhs);

  // 将位置保存为文本，最大位置单独输出 MAX。
  std::string to_str() const;
  // 解析失败返回空值，调用者自行决定是否从头枚举。
  static std::optional<Cursor> from_str(const std::string& s);

private:
  // 用私有标签区分构造终点和默认起点。
  struct end_magic_t {};
  // 从最大 hobject_t 创建结束游标。
  Cursor(end_magic_t);
  // 从枚举回调传来的内部位置移入内容，不保留临时指针。
  Cursor(void*);
  friend RADOS;
  // 预留容纳完整 hobject_t 的固定字节数。
  static constexpr std::size_t impl_size = 16 * 8;
  // 续查需要完整的内部位置，仅保存上一个名字不足以恢复。
  detail::aligned_storage<impl_size> impl;
};

// Result from `next_notification`
// 拉取式观察每次交付一条通知，出错时应先检查完成错误码。
struct Notification {
  // 本次广播的标识，确认时应原样返回。
  std::uint64_t notify_id = 0;
  // 收到通知的观察注册标识，与通知号一起匹配应答。
  std::uint64_t cookie = 0;
  // 发出这次通知的客户端标识。
  std::uint64_t notifier_id = 0;
  // 通知负载随队列条目转交给接收者。
  ceph::buffer::list bl;
};

// Clang reports a spurious warning that a captured `this` is unused
// in the public 'wrapper' functions that construct the completion
// handler and pass it to the actual worker member functions. The `this` is
// used to call the member functions, and even doing so explicitly
// (e.g. `this->execute`) doesn't silence it.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunused-lambda-capture"
// 共享客户端负责连接和请求分发，具体完成形式由调用方的 Asio 令牌选择。
class RADOS final
{
public:
  // 返回接口自身的版本三元组，不查询集群版本。
  static constexpr std::tuple<uint32_t, uint32_t, uint32_t> version() {
    return {0, 0, 1};
  }

  // 构造完成同时给出状态和句柄，失败路径交付空句柄。
  using BuildSig = void(boost::system::error_code, RADOS);
  // 统一保存由不同构造令牌产生的完成处理器。
  using BuildComp = boost::asio::any_completion_handler<BuildSig>;
  // 先收集初始化参数，调用 build 时才读取配置并创建连接。
  class Builder {
    // 显式指定的配置文件按加入顺序组成逗号分隔的列表。
    std::optional<std::string> conf_files;
    // 可选集群名在解析配置文件之前写入配置。
    std::optional<std::string> cluster;
    // 客户端实体名未指定时实现使用 admin。
    std::optional<std::string> name;
    // 自定义 Objecter 管理套接字名称随新客户端构造传入。
    std::optional<std::string> objecter_admin_socket_name;
    // 环境配置应用后再按加入顺序逐项写入这些选项。
    std::vector<std::pair<std::string, std::string>> configs;
    // 默认允许查找默认配置文件。
    bool no_default_conf = false;
    // 默认向监视器获取启动配置。
    bool no_mon_conf = false;

  public:
    // 空构造器沿用初始化路径的默认配置来源。
    Builder() = default;
    // 追加文件路径而不替换此前登记的路径。
    Builder& add_conf_file(std::string_view v);
    // 保存所属集群，供后续初始化选取配置。
    Builder& set_cluster(std::string_view c) {
      // 复制视图内容，使调用者的临时字符串可立即释放。
      cluster = std::string(c);
      return *this;
    }
    // 设置客户端实体名，实体类型由构造路径指定为客户端。
    Builder& set_name(std::string_view n) {
      // 保存自有名称，直到初始化参数建立。
      name = std::string(n);
      return *this;
    }

    // 为新建的 Objecter 指定管理套接字名称。
    Builder&
    set_objecter_admin_socket_name(std::string_view n)
    {
      // 保存名称副本，供后续连接构造使用。
      objecter_admin_socket_name = std::string(n);
      return *this;
    }
    // 禁止默认配置文件查找，仍可单独提供文件列表。
    Builder& set_no_default_conf() {
      // 在 build_ 生成初始化标志时生效。
      no_default_conf = true;
      return *this;
    }
    // 跳过从监视器拉取启动配置的步骤。
    Builder& set_no_mon_conf() {
      // 构造路径同时据此设置初始化标志和配置项。
      no_mon_conf = true;
      return *this;
    }
    // 登记一项配置覆盖，非法值会在构造阶段报错。
    Builder& set_conf_option(std::string_view opt, std::string_view val) {
      // 分别复制键和值，保留同一键多次指定的顺序。
      configs.emplace_back(std::string(opt), std::string(val));
      return *this;
    }

    // 令牌决定何时发起构造，延迟发起时 Builder 和事件循环必须仍然有效。
    template<boost::asio::completion_token_for<BuildSig> CompletionToken>
    auto build(boost::asio::io_context& ioctx, CompletionToken&& token) {
      // 把工作守卫附着到完成令牌上，等待初始化期间维持关联执行器的工作计数。
      auto consigned = boost::asio::consign(
	std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	  boost::asio::get_associated_executor(token, ioctx.get_executor())));
      // 按构造完成签名生成处理器，返回值由令牌决定。
      return boost::asio::async_initiate<decltype(consigned), BuildSig>(
	[&ioctx, this](auto handler) {
          // 配置或启动失败交付错误和空句柄，成功路径等待首份 OSDMap。
	  build_(ioctx, std::move(handler));
	}, consigned);
    }

  private:
    // 在非模板实现中解析配置、初始化 CephContext 并转入连接构造。
    void build_(boost::asio::io_context& ioctx,
		BuildComp c);
  };

  /// We take an `intrusive_ptr<CephContext>` to make it clear that we
  /// will take ownership of the reference.
  // 复用已有 CephContext 时转交一份引用，事件循环仍由调用方提供。
  template<boost::asio::completion_token_for<BuildSig> CompletionToken>
  static auto make_with_cct(
      boost::intrusive_ptr<CephContext> cct,
      boost::asio::io_context& ioctx,
      CompletionToken&& token,
      std::optional<std::string> objecter_admin_socket_name = std::nullopt) {
    // 优先保活令牌关联的执行器，缺省使用传入的事件循环。
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	boost::asio::get_associated_executor(token, ioctx.get_executor())));
    // 将构造参数保存在发起函数中，支持令牌延迟启动。
    return boost::asio::async_initiate<decltype(consigned), BuildSig>(
      [cct = std::move(cct), &ioctx,
       objecter_admin_socket_name =
	 std::move(objecter_admin_socket_name)](auto&& handler) mutable {
        // 把上下文引用和处理器一起交给新客户端创建路径。
	make_with_cct_(std::move(cct), ioctx, std::move(handler),
		       objecter_admin_socket_name);
      }, consigned);
  }

  // 复用已有 librados 客户端，后续对象请求仍走这里的 Objecter 接口。
  static RADOS make_with_librados(librados::Rados& rados);

  // 复制句柄会共享同一客户端及连接。
  RADOS(const RADOS&);
  RADOS& operator =(const RADOS&);

  // 移动句柄会转交其持有的共享引用。
  RADOS(RADOS&&);
  RADOS& operator =(RADOS&&);

  // 释放当前引用，在途处理器可继续持有客户端。
  ~RADOS();

  // 借用客户端的 CephContext，不向调用者转移所有权。
  CephContext* cct();

  // 默认执行器来自客户端使用的 Asio 事件循环。
  using executor_type = boost::asio::io_context::executor_type;
  // 提供未指定关联执行器时的回退选择。
  executor_type get_executor() const;
  // 借用驱动底层异步工作的事件循环。
  boost::asio::io_context& get_io_context();

  // 仅判断是否持有实现，不能据此推断集群可达。
  operator bool() {
    return bool(impl);
  }

private:
  // 给每笔异步操作同时保留执行器工作计数和客户端引用。
  template<typename CompletionToken>
  auto consign(CompletionToken&& token) {
    // 额外资源跟随完成处理器生存，调用包装函数返回时不会立即释放。
    return boost::asio::consign(
      std::forward<CompletionToken>(token),
      std::make_pair(
        // 防止执行器仅因暂时没有可运行任务而退出。
	boost::asio::make_work_guard(
	  boost::asio::get_associated_executor(token, get_executor())),
        // 共享引用只延长实现的寿命，延迟发起仍需保证捕获的 this 有效。
	impl));
  }

public:


  // 将一个对象上的读序列交给 Asio，整包数据和各子操作输出可分别接收。
  template<boost::asio::completion_token_for<Op::Signature> CompletionToken>
  auto execute(Object o, IOContext ioc, ReadOp op,
	       ceph::buffer::list* bl,
	       CompletionToken&& token, uint64_t* objver = nullptr,
	       const blkin_trace_info* trace_info = nullptr,
	       std::uint64_t subsystem = 0) {
    // 让客户端在等待回包期间保持有效，调用者仍须维护非空输出地址到完成。
    auto consigned = consign(std::forward<CompletionToken>(token));
    // 令牌决定发起时机和返回类型，实际读取从发起函数运行时开始。
    // 对象、上下文和操作按值移交，允许延迟发起时保存这些参数。
    return boost::asio::async_initiate<decltype(consigned), Op::Signature>(
      // 按值捕获的是指针，跟踪信息须在发起时有效，版本号由回包路径填写。
      [bl, objver, trace_info,
       subsystem, this](auto&& handler, Object o, IOContext ioc,
			ReadOp op) {
        // 空序列直接派发成功，非空序列携带读快照交给 Objecter::read。
	execute_(std::move(o), std::move(ioc), std::move(op), bl,
		 std::move(handler), objver, trace_info, subsystem);
      }, consigned, std::move(o), std::move(ioc), std::move(op));
  }

  // 写入口接收已组装的单对象操作，最终状态通过令牌对应的完成处理器交付。
  template<boost::asio::completion_token_for<Op::Signature> CompletionToken>
  auto execute(Object o, IOContext ioc, WriteOp op,
	       CompletionToken&& token, uint64_t* objver = nullptr,
	       const blkin_trace_info* trace_info = nullptr,
	       std::uint64_t subsystem = 0) {
    // 等待调度、重试和回包期间由处理器保留客户端引用。
    auto consigned = consign(std::forward<CompletionToken>(token));
    // 请求移交后可能仍在等待地图，写入结果以完成处理器收到的状态为准。
    // 处理器接收整笔请求的错误码，子操作登记的输出地址须一直有效到完成。
    return boost::asio::async_initiate<decltype(consigned), Op::Signature>(
      // 可选版本地址须保持到完成，子系统编号供 Objecter 匹配取消范围。
      [objver, trace_info,
       subsystem, this](auto&& handler, Object o, IOContext ioc, WriteOp op) {
        // 非空写合并上下文标志并携带写快照及修改时间进入 Objecter::mutate。
        // 可重试的 EAGAIN 会重新提交，最终回包先处理分项输出再派发整体完成。
	execute_(std::move(o), std::move(ioc), std::move(op),
		 std::move(handler), objver, trace_info, subsystem);
      }, consigned, std::move(o), std::move(ioc), std::move(op));
  }

  // 读取监视器客户端记录的集群唯一标识。
  boost::uuids::uuid get_fsid() const noexcept;

  // 仅在查询成功时使用返回的池号，失败时的零是占位值。
  using LookupPoolSig = void(boost::system::error_code,
			     std::int64_t);
  // 将池号查询处理器交给可能跨越地图更新的实现。
  using LookupPoolComp = boost::asio::any_completion_handler<LookupPoolSig>;
  // 按名称异步查池，本地未命中时等待最新地图再查一次。
  template<boost::asio::completion_token_for<LookupPoolSig> CompletionToken>
  auto lookup_pool(std::string name, CompletionToken&& token) {
    // 等待地图期间保留客户端和完成执行器。
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), LookupPoolSig>(
      [this](auto&& handler, std::string name) {
        // 转交名称供第二次查询复用，仍未命中则报告池不存在。
	lookup_pool_(std::move(name), std::move(handler));
      }, consigned, std::move(name));
  }

  // 返回追加对齐的字节要求，无要求时为空，池不存在时抛出 ENOENT。
  std::optional<uint64_t> get_pool_alignment(int64_t pool_id);

  // 枚举结果由池号和名称配对组成，签名没有独立错误参数。
  using LSPoolsSig = void(std::vector<std::pair<std::int64_t, std::string>>);
  // 处理器接收整份池列表的所有权。
  using LSPoolsComp = boost::asio::any_completion_handler<LSPoolsSig>;
  // 从客户端当前持有的 OSDMap 枚举池。
  template<boost::asio::completion_token_for<LSPoolsSig> CompletionToken>
  auto list_pools(CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), LSPoolsSig>(
      [this](auto&& handler) {
        // 地图读取结束后把生成的列表派发给处理器。
	list_pools_(std::move(handler));
      }, consigned);
  }

  // 只需报告成功或失败的异步接口共用这一签名。
  using SimpleOpSig = void(boost::system::error_code);
  // 类型擦除后底层可以统一持有一次性状态回调。
  using SimpleOpComp = boost::asio::any_completion_handler<SimpleOpSig>;
  // 在指定池创建命名快照，完成时只报告状态。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto create_pool_snap(int64_t pool, std::string snap_name,
			CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [pool, this](auto&& handler, std::string snap_name) {
        // 把池号、快照名和处理器转交给 Objecter 的池操作路径。
	create_pool_snap_(pool, std::move(snap_name),
			  std::move(handler));
      }, consigned, std::move(snap_name));
  }

  // 上下文重载只提取池号，命名空间不限制池快照范围。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto create_pool_snap(const IOContext& pool, std::string snap_name,
			CompletionToken&& token) {
    // 沿用池号重载的发起和完成方式。
    return create_pool_snap(pool.get_pool(), std::move(snap_name),
			    std::forward<CompletionToken>(token));
  }

  // 自管理快照分配成功后另行交付快照号。
  using SMSnapSig = void(boost::system::error_code, std::uint64_t);
  // 保留快照号输出的处理器与仅返回状态的处理器分开。
  using SMSnapComp = boost::asio::any_completion_handler<SMSnapSig>;
  // 申请自管理快照号，调用者另行维护写快照上下文。
  template<boost::asio::completion_token_for<SMSnapSig> CompletionToken>
  auto allocate_selfmanaged_snap(int64_t pool, CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SMSnapSig>(
      [pool, this](auto&& handler) {
        // 将申请交给指定池，返回的编号经处理器交付。
	allocate_selfmanaged_snap_(pool, std::move(handler));
      }, consigned);
  }

  // 按名称删除池级快照。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto delete_pool_snap(int64_t pool, std::string snap_name,
			CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [pool, this](auto&& handler, std::string snap_name) {
        // 将快照名移入删除流程，完成时报告底层状态。
	delete_pool_snap_(pool, std::move(snap_name),
			  std::move(handler));
      }, consigned, std::move(snap_name));
  }

  // 按快照号删除自管理快照。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto delete_selfmanaged_snap(int64_t pool, std::uint64_t snap,
			       CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [pool, snap, this](auto&& handler) {
        // 同时传入池号和快照号以确定要移除的记录。
	delete_selfmanaged_snap_(pool, snap, std::move(handler));
      }, consigned);
  }

  // 有迁移根池时以根池为准检查快照模式，缺池时抛出异常。
  bool get_self_managed_snaps_mode(std::int64_t pool) const;
  // 名称重载先解析池号，再检查该池的模式。
  bool get_self_managed_snaps_mode(std::string_view pool) const;
  // 上下文中的读快照不参与池模式判定。
  bool get_self_managed_snaps_mode(const IOContext& pool) const {
    return get_self_managed_snaps_mode(pool.get_pool());
  }

  // 枚举当前地图记录的池快照号，缺池与空列表含义不同。
  std::vector<std::uint64_t> list_snaps(std::int64_t pool) const;
  // 以池名定位快照表，找不到池时抛出 pool_dne。
  std::vector<std::uint64_t> list_snaps(std::string_view pool) const;
  // 从上下文选取池，不按对象或命名空间过滤。
  std::vector<std::uint64_t> list_snaps(const IOContext& pool) const {
    return list_snaps(pool.get_pool());
  }

  // 在指定池内按名称查快照号，分别报告缺池和缺快照。
  std::uint64_t lookup_snap(std::int64_t pool, std::string_view snap) const;
  // 两个名称依次定位池及其快照。
  std::uint64_t lookup_snap(std::string_view pool, std::string_view snap) const;
  // 复用上下文中的池号查询命名快照。
  std::uint64_t lookup_snap(const IOContext& pool, std::string_view snap) const {
    return lookup_snap(pool.get_pool(), snap);
  }

  // 反查快照名称，池存在但编号缺失时抛出 snap_dne。
  std::string get_snap_name(std::int64_t pool, std::uint64_t snap) const;
  // 用池名和快照号定位地图中的快照记录。
  std::string get_snap_name(std::string_view pool, std::uint64_t snap) const;
  // 只提取所属池，快照号由调用方明确给出。
  std::string get_snap_name(const IOContext& pool, std::uint64_t snap) const {
    return get_snap_name(pool.get_pool(), snap);
  }

  // 从池快照记录中取创建时间，缺失时抛出异常。
  ceph::real_time get_snap_timestamp(std::int64_t pool,
				     std::uint64_t snap) const;
  // 按名称定位池后再按编号查时间戳。
  ceph::real_time get_snap_timestamp(std::string_view pool,
				     std::uint64_t snap) const;
  // 取上下文所属池中指定快照的时间，与对象修改时间分开。
  ceph::real_time get_snap_timestamp(const IOContext& pool,
				     std::uint64_t snap) const {
    return get_snap_timestamp(pool.get_pool(), snap);
  }

  // 创建命名池，未指定 CRUSH 规则时实现向下传 -1。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto create_pool(std::string name, std::optional<int> crush_rule,
		   CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [crush_rule, this](auto&& handler, std::string name) {
        // 规则选择与池名一起提交，结果通过状态回调返回。
	create_pool_(std::move(name), crush_rule,
		     std::move(handler));
      }, consigned, std::move(name));
  }

  // 通过池名提交删除操作。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto delete_pool(std::string name, CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [this](auto&& handler, std::string name) {
        // 转移名称和处理器，等待底层删除结果。
	delete_pool_(std::move(name), std::move(handler));
      }, consigned, std::move(name));
  }

  // 已知池号时直接按编号删除。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto delete_pool(int64_t pool, CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [pool, this](auto&& handler) {
        // 用捕获的池号选择数值重载，避免重新按名称查找。
	delete_pool_(pool, std::move(handler));
      }, consigned);
  }

  // 统计按池名分组，末尾布尔值报告底层是否提供逐池统计。
  using PoolStatSig = void(boost::system::error_code,
			   boost::container::flat_map<std::string,
						      PoolStats>, bool);
  // 完成处理器同时接收错误码、统计表和统计口径。
  using PoolStatComp = boost::asio::any_completion_handler<PoolStatSig>;
  // 按输入的池名列表请求容量和对象计数。
  template<boost::asio::completion_token_for<PoolStatSig> CompletionToken>
  auto stat_pools(std::vector<std::string> pools, CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), PoolStatSig>(
      [this](auto&& handler, std::vector<std::string> pools) {
        // 底层把原始统计转换为 PoolStats 后一次性交付。
	stat_pools_(std::move(pools), std::move(handler));
      }, consigned, std::move(pools));
  }

  // 容量查询的完成值同时携带错误码和空间统计。
  using StatFSSig = void(boost::system::error_code,
			 FSStats);
  // 类型擦除后仍按值交付统计结构。
  using StatFSComp = boost::asio::any_completion_handler<StatFSSig>;
  // 可选池号表达查询范围，未指定时请求整体统计。
  template<boost::asio::completion_token_for<StatFSSig> CompletionToken>
  auto statfs(std::optional<int64_t> pool, CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), StatFSSig>(
      [pool, this](auto&& handler) {
	statfs_(pool, std::move(handler));
      }, consigned);
  }

  // 回调式观察可多次收到通知或错误，每次通知单独移交负载。
  using WatchCB = fu2::unique_function<void(boost::system::error_code,
					    uint64_t notify_id,
					    uint64_t cookie,
					    uint64_t notifier_id,
					    ceph::buffer::list&& bl)>;

  // 注册完成只报告状态和 cookie，后续通知走独立通道。
  using WatchSig = void(boost::system::error_code ec,
			uint64_t cookie);
  // 保存一次性注册结果处理器，区别于长期持有的观察回调。
  using WatchComp = boost::asio::any_completion_handler<WatchSig>;
  // 直接注册通知回调，未指定超时时向 OSD 传零秒。
  template<boost::asio::completion_token_for<WatchSig> CompletionToken>
  auto watch(Object o, IOContext ioc,
	     std::optional<std::chrono::seconds> timeout,
	     WatchCB cb, CompletionToken&& token) {
    // 让注册完成处理器持有客户端，观察回调另由长期请求保存。
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), WatchSig>(
      [timeout, this](auto&& handler, Object o, IOContext ioc, WatchCB cb) {
        // 注册失败时取消长期请求并把返回的 cookie 清零。
	watch_(std::move(o), std::move(ioc), timeout, std::move(cb),
	       std::move(handler));
      }, consigned, std::move(o), std::move(ioc), std::move(cb));
  }

  // 拉取式观察默认缓存 128 条通知，容量零表示不设队列上限。
  template<boost::asio::completion_token_for<WatchSig> CompletionToken>
  auto watch(Object o, IOContext ioc, CompletionToken&& token,
	     std::optional<std::chrono::seconds> timeout = std::nullopt,
	     std::uint32_t queue_size = 128u) {
    // 注册期间保留执行器工作计数，后续拉取各有自己的完成处理器。
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), WatchSig>(
      [timeout, queue_size, this]
      (auto&& handler, Object o, IOContext ioc) mutable {
        // 创建队列接收通知，失败时清除队列关联并取消注册。
	watch_(std::move(o), std::move(ioc), std::move(handler), timeout,
	       queue_size);
      }, consigned, std::move(o), std::move(ioc));
  }

  // 每次拉取交付一个错误码和一条通知，出错时负载可能为空。
  using NextNotificationSig = void(boost::system::error_code ec,
				   Notification);
  // 队列既能缓存先到的通知，也能保存先到的等待处理器。
  using NextNotificationComp =
    boost::asio::any_completion_handler<NextNotificationSig>;
  // 按拉取式注册的 cookie 请求下一条通知。
  template<boost::asio::completion_token_for<
	     NextNotificationSig> CompletionToken>
  auto next_notification(uint64_t cookie, CompletionToken&& token) {
    // 没有可用通知时等待可能持续到通知到达或请求被取消。
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<
      decltype(consigned), NextNotificationSig>(
	[cookie, this](auto&& handler) mutable {
        // 失效注册返回 ENOTCONN，回调式注册则报告不能轮询。
	next_notification_(cookie, std::move(handler));
	}, consigned);
  }

  // 用原通知号和观察 cookie 确认接收，并可携带响应数据。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto notify_ack(Object o, IOContext ioc,
		  uint64_t notify_id, uint64_t cookie,
		  ceph::buffer::list bl,
		  CompletionToken&& token) {
    // 确认请求也有自己的完成状态，和原始通知的完成分开。
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [notify_id, cookie, this](auto&& handler, Object o, IOContext ioc,
				buffer::list bl) {
        // Objecter 固定将确认送往主 OSD，避免副本无法匹配通知。
	notify_ack_(std::move(o), std::move(ioc), notify_id,
		    cookie, std::move(bl), std::move(handler));
      }, consigned, std::move(o), std::move(ioc), std::move(bl));
  }

  // 根据 cookie 注销观察，定位信息仍由传入的上下文提供。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto unwatch(std::uint64_t cookie, IOContext ioc,
	       CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [cookie, this](auto&& handler, IOContext ioc) {
        // 找不到注册时直接报错，否则取消本地长期请求后再交付注销结果。
	unwatch_(cookie, std::move(ioc), std::move(handler));
      }, consigned, std::move(ioc));
  }

  // This is one of those places where having to force everything into
  // a .cc file is really infuriating. If we had modules, that would
  // let us separate out the implementation details without
  // sacrificing all the benefits of templates.
  // 观察回调排空只通知到达排队位置，没有错误码输出。
  using VoidOpSig = void();
  // 保存等待回调队列推进的完成处理器。
  using VoidOpComp = boost::asio::any_completion_handler<VoidOpSig>;
  // 等待先前排到 Objecter 完成串行执行器上的工作通过。
  template<boost::asio::completion_token_for<VoidOpSig> CompletionToken>
  auto flush_watch(CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), VoidOpSig>(
      [this](auto&& handler) {
        // 向同一串行执行器追加完成任务，不会主动注销现有观察。
	flush_watch_(std::move(handler));
      }, consigned);
  }

  // 返回观察有效时间及待处理回调估算出的时长，注册失效时返回错误。
  tl::expected<ceph::timespan, boost::system::error_code>
  check_watch(uint64_t cookie);

  // 用观察者编号和 cookie 共同索引已回复的数据与未确认的注册。
  using NotifySig =
      void(boost::system::error_code,
           boost::container::flat_map<std::pair<std::uint64_t, std::uint64_t>,
                                      ceph::buffer::list> reply_map,
	   boost::container::flat_set<std::pair<std::uint64_t, std::uint64_t>>
	       missed_set);
  // 一次性交付通知状态、应答表和缺失集合。
  using NotifyComp = boost::asio::any_completion_handler<NotifySig>;
  // 向目标对象的观察者广播，未指定时默认等待三十秒。
  template<boost::asio::completion_token_for<NotifySig> CompletionToken>
  auto notify(Object o, IOContext ioc, ceph::buffer::list bl,
	      std::optional<std::chrono::seconds> timeout,
	      CompletionToken&& token) {
    // 通知请求应答与通知结束可能先后到达，期间保持客户端存活。
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), NotifySig>(
      [timeout, this](auto&& handler, Object o, IOContext ioc,
		      buffer::list bl) {
        // 底层串行汇合两个信号，均成功才正常结束，遇错可提前清理且只完成一次。
	notify_(std::move(o), std::move(ioc), std::move(bl), timeout,
		std::move(handler));
      }, consigned, std::move(o), std::move(ioc), std::move(bl));
  }

  // The versions with pointers are fine for coroutines, but
  // extraordinarily unappealing for callback-oriented programming.
  // 枚举完成同时返回本页条目和下一次请求的起始位置。
  using EnumerateSig = void(boost::system::error_code,
			    std::vector<Entry>,
			    Cursor);
  // 完成处理器接收结果所有权，调用方无需预留条目数组。
  using EnumerateComp = boost::asio::any_completion_handler<EnumerateSig>;
  // 从起始游标扫描至结束游标之前，max 限制本次返回的对象数。
  template<boost::asio::completion_token_for<EnumerateSig> CompletionToken>
  auto enumerate_objects(IOContext ioc, Cursor begin,
			 Cursor end, std::uint32_t max,
			 ceph::buffer::list filter,
			 CompletionToken&& token) {
    // 一次枚举可能需要多次向 OSD 取数，期间保留客户端。
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), EnumerateSig>(
      [max, this](auto&& handler, IOContext ioc, Cursor begin, Cursor end,
		  buffer::list filter) {
        // 交出范围和过滤条件，到达上限时用首个未返回对象的位置续查。
	enumerate_objects_(std::move(ioc), std::move(begin), std::move(end),
			   std::move(max), std::move(filter),
			   std::move(handler));
      }, consigned, std::move(ioc), std::move(begin), std::move(end), std::move(filter));
  }

  // OSD 和 PG 命令都经完成参数交付状态、文本和二进制结果。
  using CommandSig = void(boost::system::error_code,
			  std::string, ceph::buffer::list);
  // 处理器接管两种输出，无需保留调用方的输出指针。
  using CommandComp = boost::asio::any_completion_handler<CommandSig>;
  // 按 OSD 编号指定命令的接收端。
  template<boost::asio::completion_token_for<CommandSig> CompletionToken>
  auto osd_command(int osd, std::vector<std::string>&& cmd,
		   ceph::buffer::list&& in, CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), CommandSig>(
      [osd, this](auto&& handler, std::vector<std::string> cmd,
		  buffer::list in) {
        // 将命令字符串数组及输入负载交由 Objecter 路由。
	osd_command_(osd, std::move(cmd), std::move(in),
		     std::move(handler));
      }, consigned, std::move(cmd), std::move(in));
  }
  // 按放置组定位目标，调用者无需先确定主 OSD。
  template<boost::asio::completion_token_for<CommandSig> CompletionToken>
  auto pg_command(PG pg, std::vector<std::string>&& cmd,
		  ceph::buffer::list&& in, CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), CommandSig>(
      [this](auto&& handler, PG pg, std::vector<std::string> cmd,
	     buffer::list in) {
        // 将池号与种子交给内部实现转换成 pg_t。
	pg_command_(std::move(pg), std::move(cmd), std::move(in),
		    std::move(handler));
      }, consigned, std::move(pg), std::move(cmd), std::move(in));
  }

  // 监视器命令通过可选指针回填文本和二进制数据，指针须保持到完成。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto mon_command(std::vector<std::string>&& command,
		   ceph::buffer::list&& bl,
		   std::string* outs, ceph::buffer::list* outbl,
		   CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [outs, outbl, this](auto&& handler, std::vector<std::string> command,
			  buffer::list bl) {
        // 回包先分别写入非空输出地址，再向处理器交付状态。
	mon_command_(std::move(command), std::move(bl), outs, outbl,
		     std::move(handler));
      }, consigned, std::move(command), std::move(bl));
  }

  // 为池启用指定应用，force 为真时附带显式确认。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto enable_application(std::string pool, std::string app_name,
			  bool force, CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [force, this](auto&& handler, std::string pool, std::string app_name) {
        // 监视器缺少所需特性时报告不支持，无需发命令。
	enable_application_(std::move(pool), std::move(app_name), force,
			    std::move(handler));
      }, consigned, std::move(pool), std::move(app_name));
  }

  // 按客户端地址加入阻止列表，可选过期时长按秒传递。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto blocklist_add(std::string client_address,
                     std::optional<std::chrono::seconds> expire,
                     CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [expire, this](auto&& handler, std::string client_address) {
        // 新命令返回参数无效时改用旧命令重试一次，其余结果直接交付。
	blocklist_add_(std::move(client_address), expire,
		       std::move(handler));
      }, consigned, std::move(client_address));
  }

  // 等待客户端取得最新 OSDMap，供后续依赖地图的查询使用。
  template<boost::asio::completion_token_for<SimpleOpSig> CompletionToken>
  auto wait_for_latest_osd_map(CompletionToken&& token) {
    auto consigned = consign(std::forward<CompletionToken>(token));
    return boost::asio::async_initiate<decltype(consigned), SimpleOpSig>(
      [this](auto&& handler) {
        // 把完成处理器转交给 Objecter 的地图等待路径。
	wait_for_latest_osd_map_(std::move(handler));
      }, consigned);
  }

  // 取当前客户端实例编号，用于区分不同连接实例。
  uint64_t instance_id() const;

  // 分配可随读写请求传入的子系统编号。
  uint64_t new_subsystem() const;
  // 将编号交给 Objecter 发起取消，取消结果不能证明已发出的写入未生效。
  void cancel_subsystem(uint64_t subsystem) const;

private:

  // 仅内部可构造不带客户端的空句柄。
  RADOS();

  friend Builder;

  // 从已建立的客户端代理接管一份共享引用。
  RADOS(std::shared_ptr<detail::Client> impl);
  // 创建独立客户端后等首份地图就绪，构造异常经错误码和空句柄交付。
  static void make_with_cct_(
      boost::intrusive_ptr<CephContext> cct,
      boost::asio::io_context& ioctx,
      BuildComp c,
      const std::optional<std::string>& objecter_admin_socket_name = std::nullopt);

  // 空读直接派发成功，非空读将整包输出、版本地址和分项输出一起交给 Objecter。
  // 回包在会话锁下匹配在途编号，找不到请求或可核对的重试轮次过旧时丢弃。
  void execute_(Object o, IOContext ioc, ReadOp op,
		ceph::buffer::list* bl, Op::Completion c,
		uint64_t* objver, const blkin_trace_info* trace_info,
		uint64_t subsystem);

  // 空写不访问 OSD，非空写未指定修改时间时在这里取当前时间。
  // 正常回包路径在会话锁下移出完成处理器并移除请求，解锁后才向关联执行器派发。
  // 即使 OSD 返回成功，分项回调报告的解码错误仍可能成为整笔请求的完成错误。
  void execute_(Object o, IOContext ioc, WriteOp op,
		Op::Completion c, uint64_t* objver,
		const blkin_trace_info* trace_info,
		uint64_t subsystem);

  // 首次查找命中时异步投递池号，未命中才等待地图更新并复查。
  void lookup_pool_(std::string name, LookupPoolComp c);
  // 在同一份地图上配对池号与名称后交付结果。
  void list_pools_(LSPoolsComp c);
  // 将命名快照创建请求的底层回包转换成状态通知。
  void create_pool_snap_(int64_t pool, std::string snap_name,
			 SimpleOpComp c);
  // 把 Objecter 分配的自管理快照号转交给调用方。
  void allocate_selfmanaged_snap_(int64_t pool, SMSnapComp c);
  // 命名快照删除仅需向上层转发结果状态。
  void delete_pool_snap_(int64_t pool, std::string snap_name,
			 SimpleOpComp c);
  // 自管理快照删除通过编号选定目标。
  void delete_selfmanaged_snap_(int64_t pool, std::uint64_t snap,
				SimpleOpComp c);
  // 创建池时把可选规则转换成底层接受的规则编号。
  void create_pool_(std::string name, std::optional<int> crush_rule,
		    SimpleOpComp c);
  // 保留按名称删除的调用方式。
  void delete_pool_(std::string name,
		    SimpleOpComp c);
  // 数值重载将池号直接交给 Objecter。
  void delete_pool_(int64_t pool,
		    SimpleOpComp c);
  // 按池汇总数据和 OMAP 分配量，再转交对象状态及压缩统计。
  void stat_pools_(std::vector<std::string> pools,
		   PoolStatComp c);
  // 将底层容量字段组合成 FSStats 交付。
  void stat_fs_(std::optional<std::int64_t> pool,
		StatFSComp c);
  // 回调式注册由长期请求持有通知回调，注册结果另行派发。
  void watch_(Object o, IOContext ioc,
	      std::optional<std::chrono::seconds> timeout,
	      WatchCB cb, WatchComp c);
  // 拉取式注册在长期请求中保存共享的通知队列。
  void watch_(Object o, IOContext ioc, WatchComp c,
	      std::optional<std::chrono::seconds> timeout,
	      std::uint32_t queue_size);
  // 队列锁保护通知与等待者的配对，取出已有通知后先解锁再派发。
  void next_notification_(uint64_t cookie, NextNotificationComp c);
  // 此私有声明采用与公开检查接口相同的时长或错误返回类型。
  tl::expected<ceph::timespan, boost::system::error_code>
  watch_check_(std::uint64_t cookie);
  // 构造发给主 OSD 的通知确认子操作。
  void notify_ack_(Object o, IOContext _ioc,
		   uint64_t notify_id,
		   uint64_t cookie,
		   ceph::buffer::list bl,
		   SimpleOpComp);
  // 注销写请求返回后，无论成功与否都清理本地长期请求。
  void unwatch_(uint64_t cookie, IOContext ioc,
		SimpleOpComp);
  // 广播处理器在串行执行器上记录首次错误并防止重复清理。
  void notify_(Object oid, IOContext ioctx,
	       ceph::buffer::list bl,
	       std::optional<std::chrono::seconds> timeout,
	       NotifyComp c);
  // 在回调串行执行器上排入一个无参数完成任务。
  void flush_watch_(VoidOpComp);

  // 指针形式将条目和续查位置分开放在调用方提供的存储中。
  void enumerate_objects_(IOContext ioc, Cursor begin,
			  Cursor end, std::uint32_t max,
			  ceph::buffer::list filter,
			  std::vector<Entry>* ls,
			  Cursor* cursor,
			  SimpleOpComp c);
  // 公开枚举入口选择此重载，按值交付结果和游标。
  void enumerate_objects_(IOContext ioc, Cursor begin,
			  Cursor end, std::uint32_t max,
			  ceph::buffer::list filter,
			  EnumerateComp c);
  // 保留指定的 OSD 编号并转发命令回包的两种输出。
  void osd_command_(int osd, std::vector<std::string>&& cmd,
		    ceph::buffer::list&& in, CommandComp c);
  // 将公开的 PG 字段转换为内部放置组标识再提交。
  void pg_command_(PG pg, std::vector<std::string>&& cmd,
		   ceph::buffer::list&& in, CommandComp c);

  // 监视器命令使用 MonClient，结果按调用者提供的地址分别回填。
  void mon_command_(std::vector<std::string>&& command,
		    ceph::buffer::list&& bl,
		    std::string* outs, ceph::buffer::list* outbl,
		    SimpleOpComp c);

  // 校验监视器特性后再构造应用启用命令。
  void enable_application_(std::string pool, std::string app_name,
			   bool force, SimpleOpComp c);

  // 兼容旧命令的重试沿用原地址和过期参数。
  void blocklist_add_(std::string client_address,
		      std::optional<std::chrono::seconds> expire,
		      SimpleOpComp c);

  // 地图等待的结果直接交由传入的完成处理器接收。
  void wait_for_latest_osd_map_(SimpleOpComp c);

  // Proxy object to provide access to low-level RADOS messaging clients
  // 句柄副本和附着到完成令牌的引用共同维持客户端代理的寿命。
  std::shared_ptr<detail::Client> impl;
};
#pragma clang diagnostic pop

// 这些错误由 neorados 自身解释，底层系统和 OSD 错误还可使用其他类别。
enum class errc {
  // 当前地图无法定位目标池。
  pool_dne = 1,
  // 已定位池但找不到指定快照。
  snap_dne,
  // 表示快照上下文无效，设置器的校验失败路径实际抛出系统 EINVAL。
  invalid_snapcontext,
  // 有界队列首次溢出时插入错误标记，读到标记后仍可继续拉取。
  // Indicates that notifications were received while the queue was
  // full. The watch is still valid and `next_notification` may be
  // called again.
  notification_overflow,
  // 回调式注册没有可供 next_notification 消费的队列。
  // Attempted to poll a callback watch
  polled_callback_watch
};

// 返回本模块共享的错误类别，使相同数值可按来源区分。
const boost::system::error_category& error_category() noexcept;
}

namespace boost::system {
// 允许 Boost.System 将此枚举隐式转换成错误码。
template<>
struct is_error_code_enum<::neorados::errc> {
  static const bool value = true;
};

// 不启用从该枚举到错误条件的隐式转换。
template<>
struct is_error_condition_enum<::neorados::errc> {
  static const bool value = false;
};
}

namespace neorados {
//  explicit conversion:
// 用枚举值和模块类别构造可传给完成处理器的错误码。
inline boost::system::error_code make_error_code(errc e) noexcept {
  return { static_cast<int>(e), error_category() };
}

// implicit conversion:
// 显式调用可构造同类别的错误条件用于比较。
inline boost::system::error_condition make_error_condition(errc e) noexcept {
  return { static_cast<int>(e), error_category() };
}
}

namespace std {
// 复用内部 object_t 的散列，与按名称判等一致。
template<>
struct hash<neorados::Object> {
  size_t operator ()(const neorados::Object& r) const;
};
// 只组合池号、命名空间和定位键，与 IOContext 的比较字段一致。
template<>
struct hash<neorados::IOContext> {
  size_t operator ()(const neorados::IOContext& r) const;
};
} // namespace std

#if FMT_VERSION >= 90000
template<> struct fmt::formatter<neorados::Object> : fmt::ostream_formatter {};
template<> struct fmt::formatter<neorados::IOContext>
  : fmt::ostream_formatter {};
#endif // FMT_VERSION

#endif // NEORADOS_RADOS_HPP
