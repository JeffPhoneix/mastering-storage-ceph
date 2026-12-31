// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <optional>
#include <iostream>
#include <string>
#include <string_view>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <boost/container/flat_map.hpp>
#include <boost/system/error_code.hpp>

#include <fmt/format.h>

#include "include/neorados/RADOS.hpp"
#include "include/encoding.h"
#include "include/function2.hpp"

#include "cls/version/cls_version_types.h"

#include "common/strtol.h"

#include "neorados/cls/fifo.h"

namespace container = boost::container;
namespace sys = boost::system;
namespace asio = boost::asio;
namespace fifo = neorados::cls::fifo;

// 持久化的后端编号决定数据日志为这一代创建哪种读写实现。
/// Type of log backing, stored in the mark used in the quick check,
/// and passed to checking functions.
enum class log_type {
  // 零号格式使用对象的键值映射保存日志。
  omap = 0,
  // 一号格式使用由元数据和分段对象组成的队列。
  fifo = 1
};

// 类型只占一个无符号字节，避免依赖枚举在内存中的宽度。
inline void encode(const log_type& type, ceph::buffer::list& bl) {
  auto t = static_cast<uint8_t>(type);
  encode(t, bl);
}

// 按写入时的字节宽度还原编号，此处不校验是否为已知后端。
inline void decode(log_type& type, bufferlist::const_iterator& bl) {
  uint8_t t;
  decode(t, bl);
  type = static_cast<log_type>(t);
}

// 按输入长度忽略大小写比较，较短前缀也可能匹配。
inline std::optional<log_type> to_log_type(std::string_view s) {
  // 先比较旧格式，因此长度为零时也会选中这一支。
  if (strncasecmp(s.data(), "omap", s.length()) == 0) {
    return log_type::omap;
  // 未匹配旧格式时再尝试队列名称。
  } else if (strncasecmp(s.data(), "fifo", s.length()) == 0) {
    return log_type::fifo;
  } else {
    // 两次比较都失败时由调用方决定如何处理未知配置。
    return std::nullopt;
  }
}
inline std::ostream& operator <<(std::ostream& m, const log_type& t) {
  switch (t) {
  case log_type::omap:
    return m << "log_type::omap";
  case log_type::fifo:
    return m << "log_type::fifo";
  }

  return m << "log_type::UNKNOWN=" << static_cast<uint32_t>(t);
}

// 逐片探测已有格式，全部缺失时才按默认值决定是否创建首片。
/// Look over the shards in a log and determine the type.
asio::awaitable<log_type>
log_backing_type(const DoutPrefixProvider* dpp,
		 neorados::RADOS rados,
                 const neorados::IOContext& loc,
		 log_type def,
		 int shards,
		 const fu2::unique_function<std::string(int) const>& get_oid);

// 清理一代的分片及队列分段，可选择保留零号分片的锁属性。
/// Remove all log shards and associated parts of fifos.
asio::awaitable<void> log_remove(
  const DoutPrefixProvider *dpp,
  neorados::RADOS rados,
  const neorados::IOContext& loc,
  int shards,
  fu2::unique_function<std::string(int) const> get_oid,
  bool leave_zero);

// 一代描述同一组分片的存储格式和退出使用的时间。
struct logback_generation {
  // 从零开始分配，后续切换后端时在最大代号上递增。
  uint64_t gen_id = 0;
  // 同一代各分片必须使用同一后端。
  log_type type;
  // 未设置时仍可用，设置后以此墙钟时间计算物理清理的宽限期。
  std::optional<ceph::real_time> pruned;

  // 在同一版本化记录中保存代号、类型和可选的清空时刻。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(gen_id, bl);
    encode(type, bl);
    encode(pruned, bl);
    ENCODE_FINISH(bl);
  }

  // 按相同字段顺序恢复分代状态，供重启后继续延迟清理。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(gen_id, bl);
    decode(type, bl);
    decode(pruned, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(logback_generation)
inline std::ostream& operator <<(std::ostream& m, const logback_generation& g) {
  return m << "[" << g.gen_id << "," << g.type << ","
	   << (g.pruned ? "PRUNED" : "NOT PRUNED") << "]";
}

// 管理共享的分代表，具体日志后端由派生类随代际变化创建或撤下。
class logback_generations {
public:
  // 按代号升序保存，末项是当前写入代，前缀可能已标记清空。
  using entries_t = container::flat_map<uint64_t, logback_generation>;

protected:
  // 持有客户端句柄，用于元数据读写和跨实例通知。
  neorados::RADOS rados;
  // 定位分代表和日志分片所在的存储池与命名空间。
  neorados::IOContext loc;
  // 保存定位参数和分片命名函数，异步读取留给工厂的初始化阶段。
  logback_generations(
    neorados::RADOS rados,
    neorados::Object oid,
    neorados::IOContext loc,
    fu2::unique_function<std::string(uint64_t, int) const> get_oid,
    int shards) noexcept
    : rados(rados), loc(std::move(loc)), oid(oid), get_oid(std::move(get_oid)),
      shards(shards) {}

  // 用客户端实例号识别自己发出的通知，避免重复执行更新。
  uint64_t my_id = rados.instance_id();

private:
  // 分代表的元数据对象名，也是注册监听和发送通知的目标。
  const std::string oid;
  // 由日志实现按代号和分片号生成数据对象名。
  const fu2::unique_function<std::string(uint64_t, int) const> get_oid;

protected:
  // 各代探测和删除时遍历的分片总数。
  const int shards;

private:

  // 监听注册返回的句柄，零表示当前没有记录可注销的监听。
  uint64_t watchcookie = 0;

  // 本地分代表对应的对象版本，供后续读写设置版本条件。
  obj_version version;
  // 串行执行本实例的状态访问片段，协程等待期间仍可插入其他任务。
  asio::strand<neorados::RADOS::executor_type> strand{
    asio::make_strand(rados.get_executor())};
  // 最近装入或写成功的整张表，包含尚在宽限期内的旧代。
  entries_t entries;

  // 在同一对象操作中取回分代表与对应版本。
  asio::awaitable<std::pair<entries_t, obj_version>>
  read(const DoutPrefixProvider *dpp);
  // 在串行执行器上提交候选表，返回真表示需刷新后重试。
  asio::awaitable<bool> write(const DoutPrefixProvider *dpp, entries_t&& e);
  // 读取或创建分代表并建立监听，随后交给派生类初始化后端。
  asio::awaitable<void> setup(const DoutPrefixProvider *dpp, log_type def);
  // 把当前实例注册为元数据对象的通知接收者。
  asio::awaitable<void> watch();

  // 找到首个未标记清空的代，判定依据是元数据而非逐片读取。
  auto lowest_nomempty(const entries_t& es) {
    return std::find_if(es.begin(), es.end(),
			[](const auto& e) {
			  return !e.second.pruned;
			});
  }

public:

  // 将底层监听回调转交协程并等待本次处理结束。
  /// For the use of watch/notify.
  void operator ()(sys::error_code ec,
		   uint64_t notify_id,
		   uint64_t cookie,
		   uint64_t notifier_id,
		   bufferlist&& bl);
  // 收到正常通知时确认，监听出错时尝试重新注册。
  asio::awaitable<void> handle_notify(sys::error_code ec,
				      uint64_t notify_id,
				      uint64_t cookie,
				      uint64_t notifier_id,
				      bufferlist&& bl);

  // 析构仅检查是否遗漏关闭，调用者须预先注销监听。
  /// Public interface
  virtual ~logback_generations();

  // 让派生实例先有明确所有者，再执行可能挂起或抛错的初始化。
  template<typename T, typename... Args>
  static asio::awaitable<std::unique_ptr<T>> init(
    const DoutPrefixProvider *dpp,
    neorados::RADOS r_,
    const neorados::Object& oid_,
    const neorados::IOContext& loc_,
    fu2::unique_function<std::string(uint64_t, int) const>&& get_oid_,
    int shards_, log_type def,
    Args&& ...args) {
    // 命名函数移入新实例，其他构造参数转发给派生后端。
    std::unique_ptr<T> lg{new T(r_, oid_, loc_,
				std::move(get_oid_),
				shards_, std::forward<Args>(args)...)};
    // 等监听和初始后端准备完成后再把独占所有权交给调用方。
    co_await lg->setup(dpp, def);
    co_return lg;
  }

  // 重读分代表，按变化向派生类报告清空范围和新增代。
  asio::awaitable<void> update(const DoutPrefixProvider *dpp);

  // 返回本地表的副本，此访问器自身没有调度到串行执行器。
  entries_t get_entries() const {
    return entries;
  }

  // 请求以指定格式开启新一代，已有相同格式时不追加代号。
  asio::awaitable<void> new_backing(const DoutPrefixProvider *dpp,
				    log_type type);

  // 将不超过给定代号的前缀标记清空，必须保留当前写入代。
  asio::awaitable<void> empty_to(const DoutPrefixProvider *dpp, uint64_t gen_id);

  // 删除已标记满一小时的旧代分片并更新分代表。
  asio::awaitable<void> remove_empty(const DoutPrefixProvider *dpp);

  // Callbacks, to be defined by descendant.

  // 启动时按未清空的各代建立实际日志后端。
  /// Handle initialization on startup
  ///
  /// @param e All non-empty generations
  virtual void handle_init(entries_t e) = 0;

  // 交出增量表，派生类按各代类型补建后端。
  /// Handle new generations.
  ///
  /// @param e Map of generations added since last update
  virtual void handle_new_gens(entries_t e) = 0;

  // 当前实现传入的是清空区间的最高代号，消费时包含该边界。
  /// Handle generations being marked empty
  ///
  /// @param new_tail Lowest non-empty generation
  virtual void handle_empty_to(uint64_t new_tail) = 0;

  // 派生类收尾后还需调用此方法注销元数据监听。
  /// If you override this, call the superclass method *at the end*.
  virtual void shutdown();
};

// 将后端内部位置包装为数据日志对外返回的跨代游标。
inline std::string gencursor(uint64_t gen_id, std::string_view cursor) {
  // 零代保留历史格式，后续代使用二十位补零十进制代号和分隔符。
  return (gen_id > 0 ?
	  fmt::format("G{:0>20}@{}", gen_id, cursor) :
	  std::string(cursor));
}

// 拆出起始代和代内位置，旧游标按零代解释。
inline std::pair<uint64_t, std::string>
cursorgen(std::optional<std::string> cursor_) {
  // 缺省或空位置都从零代的起点开始。
  if (!cursor_ || cursor_->empty()) {
    return { 0, "" };
  }
  std::string_view cursor = *cursor_;
  // 没有代际前缀时原样保留后端标记。
  if (cursor[0] != 'G') {
    return { 0, std::string{cursor} };
  }
  // 只移动视图，解析失败时仍可取回原字符串。
  cursor.remove_prefix(1);
  // 消费十进制代号后，视图应指向分隔符。
  auto gen_id = ceph::consume<uint64_t>(cursor);
  // 无法解析代号或分隔符不符时按旧格式回退。
  if (!gen_id || cursor[0] != '@') {
    return { 0, *cursor_ };
  }
  // 略过分隔符，仅将后缀交给对应代的后端。
  cursor.remove_prefix(1);
  return { *gen_id, std::string{cursor} };
}

// 按分片延迟创建队列句柄，让未访问的分片无需提前打开。
class LazyFIFO {
  // 保存创建队列时需要的客户端。
  neorados::RADOS r;
  // 队列元数据对象名固定到这一分片。
  const std::string oid;
  // 保存队列所在的池和命名空间，供首次访问使用。
  const neorados::IOContext loc;
  // 只保护本地句柄的检查和发布，后端请求在锁外执行。
  std::mutex m;
  // 首个发布成功的句柄由包装对象独占，后续操作复用它。
  std::unique_ptr<fifo::FIFO> fifo;

  // 为等待式协程取得共享使用的分片句柄。
  asio::awaitable<void> lazy_init(const DoutPrefixProvider *dpp) {
    // 先在锁内检查是否已有并发调用完成初始化。
    std::unique_lock l(m);
    if (fifo) {
      // 已发布的句柄不会在后续初始化中替换，可直接返回。
      co_return;
    } else {
      // 创建可能挂起，先放锁让其他访问者也能尝试初始化。
      l.unlock();
      // FIFO supports multiple clients by design, so it's safe to
      // race to create them.
      // 候选句柄暂由本协程持有，创建异常不会发布半初始化对象。
      auto fifo_tmp = co_await fifo::FIFO::create(dpp, r, oid, loc,
						  asio::use_awaitable);
      // 等待期间其他调用可能抢先发布，重新加锁后必须复查。
      l.lock();
      if (!fifo) {
	// We won the race
	// 只有仍为空时才移入候选句柄，竞争失败者释放自己的临时实例。
	fifo = std::move(fifo_tmp);
      }
    }
    // 发布完成即释放互斥锁，后续读写不占用初始化锁。
    l.unlock();
    co_return;
  }

  // 为使用让出上下文的协程执行同样的延迟初始化。
  void lazy_init(const DoutPrefixProvider *dpp, asio::yield_context y) {
    std::unique_lock l(m);
    // 在互斥保护下复用已发布的分片句柄。
    if (fifo) {
      return;
    } else {
      // 放锁后才允许创建过程让出执行权。
      l.unlock();
      // FIFO supports multiple clients by design, so it's safe to
      // race to create them.
      // 使用调用方的协程上下文等待队列创建或打开。
      auto fifo_tmp = fifo::FIFO::create(dpp, r, oid, loc, y);
      // 恢复执行后再次持锁，避免覆盖先完成者的句柄。
      l.lock();
      if (!fifo) {
	// We won the race
	// 把获胜的临时实例移入长期持有的成员。
	fifo = std::move(fifo_tmp);
      }
    }
    l.unlock();
    return;
  }

public:

  // 构造时只保存定位信息，不访问存储池。
  LazyFIFO(neorados::RADOS r,  std::string oid, neorados::IOContext loc)
    : r(r), oid(std::move(oid)), loc(std::move(loc)) {}

  // 批量追加时接管已编码的记录队列。
  asio::awaitable<void> push(const DoutPrefixProvider *dpp,
			     std::deque<ceph::buffer::list> entries) {
    // 首次写入先等分片句柄可用。
    co_await lazy_init(dpp);
    // 将整批记录移交底层并等待追加完成。
    co_return co_await fifo->push(dpp, std::move(entries), asio::use_awaitable);
  }

  // push a single entry (awaitable)
  // 单条追加与批量追加共用同一个分片句柄。
  asio::awaitable<void> push(const DoutPrefixProvider *dpp,
			     ceph::buffer::list entry) {
    // 在转移缓冲区前完成初始化。
    co_await lazy_init(dpp);
    // 等待单条写入结果，错误沿协程传播。
    co_return co_await fifo->push(dpp, std::move(entry), asio::use_awaitable);
  }

  // push a single entry (yield_context)
  // 在调用方提供的协程上下文中追加一条记录。
  void push(const DoutPrefixProvider *dpp,
	    ceph::buffer::list entry,
	    asio::yield_context y) {
    // 初始化和写入都通过同一个上下文让出执行权。
    lazy_init(dpp, y);
    // 将单条编码缓冲区移交底层写入。
    fifo->push(dpp, std::move(entry), y);
  }

  // push a batch of entries (yield_context)
  // 让使用栈式协程的调用方一次交出整批日志。
  void push(const DoutPrefixProvider *dpp,
	    std::deque<ceph::buffer::list> entries,
	    asio::yield_context y) {
    // 批量请求同样按需打开目标分片。
    lazy_init(dpp, y);
    // 等底层批量追加返回后再恢复调用方。
    fifo->push(dpp, std::move(entries), y);
  }

  // list entries (awaitable)
  // 读取结果借用调用方的数组，只返回实际填充的范围和可选续读位置。
  asio::awaitable<std::tuple<std::span<fifo::entry>, std::optional<std::string>>>
  list(const DoutPrefixProvider *dpp, std::string markstr,
       std::span<fifo::entry> entries) {
    // 读路径也可能是该分片首次访问。
    co_await lazy_init(dpp);
    // 用代内标记读取，调用方提供的存储在等待期间必须有效。
    auto [cur, next] = co_await fifo->list(dpp, markstr, entries,
                                           asio::use_awaitable);
    // 底层空标记转为无续页值，非空标记移入返回结果。
    co_return std::tuple{cur, next.empty()
                              ? std::nullopt
                              : std::optional<std::string>{std::move(next)}};
  }

  // list entries (yield_context)
  // 栈式协程列举也将结果视图限定在调用方的缓冲区内。
  std::tuple<std::span<fifo::entry>, std::optional<std::string>>
  list(const DoutPrefixProvider *dpp, std::string markstr,
       std::span<fifo::entry> entries, asio::yield_context y) {
    // 先确保用于读取的队列已经发布。
    lazy_init(dpp, y);
    // 按标记和可写范围限制本次读取。
    auto [cur, next] = fifo->list(dpp, markstr, entries, y);
    // 统一用可选值表示是否有下一页。
    return {cur, next.empty()
                 ? std::nullopt
                 : std::optional<std::string>{std::move(next)}};
  }

  // trim up to markstr (awaitable)
  // 按代内位置裁剪，排他模式保留标记指向的记录。
  asio::awaitable<void> trim(const DoutPrefixProvider *dpp,
			     std::string markstr, bool exclusive) {
    // 裁剪前也要按需取得目标分片句柄。
    co_await lazy_init(dpp);
    // 将边界是否排除原样传给队列并等待完成。
    co_return co_await fifo->trim(dpp, markstr, exclusive, asio::use_awaitable);
  }

  // trim up to markstr (yield_context)
  // 让栈式协程按相同的包含或排除规则裁剪前缀。
  void trim(const DoutPrefixProvider *dpp,
	    std::string markstr, bool exclusive,
	    asio::yield_context y) {
    // 通过传入的上下文等待首次初始化。
    lazy_init(dpp, y);
    // 底层完成裁剪后才返回给调用方。
    fifo->trim(dpp, markstr, exclusive, y);
  }

  // 异步取得末条记录的代内位置和实时时间戳。
  asio::awaitable<std::tuple<std::string, ceph::real_time>>
  last_entry_info(const DoutPrefixProvider *dpp) {
    // 首次查询尾部也需要打开分片。
    co_await lazy_init(dpp);
    // 原样返回队列提供的位置和时间，由上层包装代号。
    co_return co_await fifo->last_entry_info(dpp, asio::use_awaitable);
  }

  // 在栈式协程中查询同一组末条记录信息。
  std::tuple<std::string, ceph::real_time>
  last_entry_info(const DoutPrefixProvider *dpp, asio::yield_context y) {
    // 若句柄尚未发布，先通过该协程上下文初始化。
    lazy_init(dpp, y);
    // 位置和时间来自同一次底层查询。
    return fifo->last_entry_info(dpp, y);
  }
};
