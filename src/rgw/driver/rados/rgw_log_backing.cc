// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <boost/system/detail/errc.hpp>
#include <boost/system/error_code.hpp>
#include <boost/system/errc.hpp>
#include <boost/system/system_error.hpp>

#include "include/neorados/RADOS.hpp"

#include "common/async/blocked_completion.h"
#include "common/async/async_call.h"

#include "neorados/cls/log.h"
#include "neorados/cls/version.h"
#include "neorados/cls/fifo.h"

#include "rgw_log_backing.h"
#include "rgw_common.h"


using namespace std::chrono_literals;

namespace async = ceph::async;
namespace buffer = ceph::buffer;

namespace version = neorados::cls::version;

static constexpr auto dout_subsys = ceph_subsys_rgw;

// 探测结果区分对象缺失、两种可识别格式及无法安全判定的错误。
enum class shard_check { dne, omap, fifo, corrupt };
inline std::ostream& operator <<(std::ostream& m, const shard_check& t) {
  switch (t) {
  case shard_check::dne:
    return m << "shard_check::dne";
  case shard_check::omap:
    return m << "shard_check::omap";
  case shard_check::fifo:
    return m << "shard_check::fifo";
  case shard_check::corrupt:
    return m << "shard_check::corrupt";
  }

  return m << "shard_check::UNKNOWN=" << static_cast<uint32_t>(t);
}

namespace {
// 通过试开队列识别分片，引用参数记录本轮是否还应尝试队列接口。
/// Return the shard type, and a bool to see whether it has entries.
asio::awaitable<shard_check>
probe_shard(const DoutPrefixProvider* dpp, neorados::RADOS rados,
	    const neorados::Object& obj, const neorados::IOContext& loc,
	    bool& fifo_unsupported)
{
  ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
		     << " probing obj=" << obj << dendl;
  // 本轮尚未遇到不支持队列的错误时才访问队列元数据。
  if (!fifo_unsupported) {
    sys::error_code ec;
    // 以探测模式打开已有对象，把错误转为可分类的错误码。
    auto fifo = co_await fifo::FIFO::open(
      dpp, rados, obj, loc,
      asio::redirect_error(asio::use_awaitable, ec),
      std::nullopt, true);
    // 成功解析队列元数据就确定格式，无需列举实际记录。
    if (!ec) {
      ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": obj=" << obj << " is FIFO"
			 << dendl;
      co_return shard_check::fifo;
    // 对象存在但没有队列元数据时按旧式键值映射解释。
    } else if (ec == sys::errc::no_message_available) {
      ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": obj=" << obj << " is empty and therefore OMAP"
			 << dendl;
      co_return shard_check::omap;
    // 缺失的分片不参与已有格式的一致性判断。
    } else if (ec == sys::errc::no_such_file_or_directory) {
      ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": obj=" << obj << " does not exist"
			 << dendl;
      co_return shard_check::dne;
    // 这里把操作不允许解释为后端不支持队列。
    } else if (ec == sys::errc::operation_not_permitted) {
      ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": FIFO is unsupported, marking."
			 << dendl;
      // 将判断传给随后的分片，避免继续调用同一接口。
      fifo_unsupported = true;
      co_return shard_check::omap;
    } else {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": error probing: " << ec.message()
			 << ", obj=" << obj << dendl;
      // 其余探测错误统一标为无法识别，由外层中止选型。
      co_return shard_check::corrupt;
    }
  } else {
    // Since FIFO is unsupported, OMAP is the only alternative
    // 已判定不支持队列时直接按旧格式返回，不再检查对象是否存在。
    co_return shard_check::omap;
  }
}

// 所有分片都缺失时按默认格式建立首片或延迟到首次写入。
asio::awaitable<log_type> handle_dne(const DoutPrefixProvider *dpp,
				     neorados::RADOS rados,
				     const neorados::Object& obj,
				     const neorados::IOContext& loc,
				     log_type def,
				     bool fifo_unsupported)
{
  // 只有默认队列格式需要在探测阶段显式创建对象。
  if (def == log_type::fifo) {
    // 已知后端不支持队列时改选旧格式。
    if (fifo_unsupported) {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
		 << " WARNING: FIFO set as default but not supported by OSD. "
		 << "Falling back to OMAP." << dendl;
      co_return log_type::omap;
    }
    try {
      // 在传入的零号分片上创建队列，使后续探测能识别格式。
      auto fifo = co_await fifo::FIFO::create(dpp, rados, obj, loc,
					      asio::use_awaitable);
    } catch (const std::exception& e) {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << " error creating FIFO: " << e.what()
			 << ", obj=" << obj << dendl;
      // 创建失败向上传播，不能把目标格式当成已经就绪。
      throw;
    }
  }
  // 旧格式无需预建队列，直接返回选定类型。
  co_return def;
}
}

// 确认一代内已有分片格式一致，避免用不同后端解释同一组日志。
asio::awaitable<log_type>
log_backing_type(const DoutPrefixProvider* dpp,
		 neorados::RADOS rados,
                 const neorados::IOContext& loc,
		 log_type def,
		 int shards,
		 const fu2::unique_function<std::string(int) const>& get_oid)
{
  // 初值表示还没有发现可作为判据的分片。
  auto check = shard_check::dne;
  // 对队列支持情况的判断只在此次遍历期间共享。
  bool fifo_unsupported = false;
  // 按分片号调用命名函数并等待每次探测完成。
  for (int i = 0; i < shards; ++i) {
    auto c = co_await probe_shard(dpp, rados, neorados::Object(get_oid(i)), loc,
				  fifo_unsupported);
    // 无法识别的分片使整个选型失败，不能按缺失处理。
    if (c == shard_check::corrupt)
      throw sys::system_error(EIO, sys::generic_category());
    // 跳过缺失对象，让其余已存在的分片决定格式。
    if (c == shard_check::dne) continue;
    // 首个有效结果作为后续分片的比较基准。
    if (check == shard_check::dne) {
      check = c;
      continue;
    }
    // 两种格式并存时拒绝初始化，避免只读取部分日志。
    if (check != c) {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
		 << " clashing types: check=" << check
		 << ", c=" << c << dendl;
      throw sys::system_error(EIO, sys::generic_category());
    }
  }
  // 防御性检查阻止错误状态落到默认格式分支。
  if (check == shard_check::corrupt) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
	       << " should be unreachable!" << dendl;
    throw sys::system_error(EIO, sys::system_category());
  }

  // 全部缺失才使用配置默认值，并以零号分片作为创建目标。
  if (check == shard_check::dne)
    co_return co_await handle_dne(dpp, rados, get_oid(0), loc, def,
				  fifo_unsupported);

  // 已有格式优先于当前配置。
  co_return (check == shard_check::fifo ? log_type::fifo : log_type::omap);
}

// 逐片先清队列分段再清主对象，零代可保留同步锁所在的对象。
asio::awaitable<void> log_remove(
  const DoutPrefixProvider *dpp,
  neorados::RADOS rados,
  const neorados::IOContext& loc,
  int shards,
  fu2::unique_function<std::string(int) const> get_oid,
  bool leave_zero)
{
  sys::error_code ec;
  // 各分片独立尝试删除，后续操作会复用同一个错误码。
  for (int i = 0; i < shards; ++i) {
    auto oid = get_oid(i);
    // 从主对象读取队列头尾分段号及生成分段对象名所需的信息。
    auto [info, part_header_size, part_entry_overhead]
      = co_await fifo::FIFO::get_meta(rados, oid, loc, std::nullopt,
				      asio::redirect_error(asio::use_awaitable,
							   ec));
    // 主对象已不存在时跳过整片，允许清理过程重入。
    if (ec == sys::errc::no_such_file_or_directory) {
      ec.clear();
      continue;
    }
    // 只有成功读到元数据且已有头分段时才能枚举数据对象。
    if (!ec && info.head_part_num > -1) {
      // 从最旧分段遍历到最新分段，两端都要删除。
      for (auto j = info.tail_part_num; j <= info.head_part_num; ++j) {
	sys::error_code subec;
	// 使用元数据生成实际分段名，等待单个删除操作返回。
	co_await rados.execute(info.part_oid(j),
			       loc, neorados::WriteOp{}.remove(),
			       asio::redirect_error(asio::use_awaitable, subec));
	// 已缺失的分段视为清理完毕，其他错误仍允许继续尝试。
	if (subec && subec != sys::errc::no_such_file_or_directory) {
	  // 暂存本片首个分段错误供下面记录，主对象操作会再次写入错误码。
	  if (!ec) ec = subec;
	  ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			     << ": failed removing FIFO part " << j
			     << ": " << subec.message() << dendl;
	}
      }
    }
    // 缺少队列消息是旧格式的正常情况，其余错误记录后仍处理主对象。
    if (ec && ec != sys::errc::no_message_available) {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": failed checking FIFO part: oid=" << oid
			 << ": " << ec.message() << dendl;
    }
    neorados::WriteOp op;
    // 仅在调用方要求保留且当前为零号分片时清内容而保留对象。
    if (i == 0 && leave_zero) {
      // Leave shard 0 in existence, but remove contents and
      // omap. cls_lock stores things in the xattrs. And sync needs to
      // rendezvous with locks on generation 0 shard 0.
      // 清空映射头、键值和数据区，避免连同扩展属性里的同步锁一起删除。
      op.set_omap_header({})
	.clear_omap()
	.truncate(0);
    } else {
      // 其余分片直接移除主对象。
      op.remove();
    }
    // 即使前面有分段删除失败，也会尝试执行这次主对象操作。
    co_await rados.execute(oid, loc, std::move(op),
			   asio::redirect_error(asio::use_awaitable, ec));
    // 记录本片错误后继续下一片，未汇总历次失败。
    if (ec && ec != sys::errc::no_such_file_or_directory) {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": failed removing shard: oid=" << oid
			 << ": " << ec.message() << dendl;
    }
  }
  // 结束时只检查最后保留的错误码，较早的错误可能已被覆盖。
  if (ec && ec != sys::errc::no_such_file_or_directory)
    throw sys::system_error(ec);
  co_return;
}

// 同步注销元数据监听，避免回调继续引用即将销毁的实例。
void logback_generations::shutdown() {
  // 没有有效注册句柄时不发注销请求。
  if (watchcookie > 0) {
    auto cct = rados.cct();
    sys::error_code ec;
    // 阻塞等待注销返回，将错误留给本地记录。
    rados.unwatch(watchcookie, loc, async::use_blocked[ec]);
    // 注销失败只记录，不在这里重新注册或重试。
    if (ec) {
      lderr(cct) << __PRETTY_FUNCTION__ << ":" << __LINE__
		 << ": failed unwatching oid=" << oid
		 << ", " << ec.message() << dendl;
    }
    // 无论注销结果如何都清除本地句柄。
    watchcookie = 0;
  }
}


// 析构时检查调用方是否在释放实例前显式关闭监听。
logback_generations::~logback_generations() {
  auto cct = rados.cct();
  // 句柄仍在只发出告警，析构路径不会代为注销。
  if (watchcookie > 0) {
    lderr(cct) << __PRETTY_FUNCTION__ << ":" << __LINE__
	       << ": logback_generations destroyed without shutdown." << dendl;
  }
}

// 启动时优先采用已有分代表，缺失时竞争创建零代元数据。
asio::awaitable<void> logback_generations::setup(const DoutPrefixProvider *dpp,
						 log_type def)
{
  bool must_create = false;
  try {
    // First, read.
    entries_t es;
    obj_version v;
    // 一次取回分代表和匹配的版本，避免分两次读取混入并发更新。
    std::tie(es, v) = co_await read(dpp);
    // 将表和版本一起交给串行执行器安装到本地。
    co_await async::async_dispatch(
      strand,
      [&] {
	entries = std::move(es);
	version = std::move(v);
      }, asio::use_awaitable);
  } catch (const sys::system_error& e) {
    // 仅对象不存在允许走首次创建路径，其他错误保留原异常。
    if (e.code() != sys::errc::no_such_file_or_directory) {
      throw;
    }
    // No co_awaiting in a catch block.
    // 离开异常处理块后再执行需要挂起的创建操作。
    must_create = true;
  }
  // 首次建立分代表时还可能存在旧部署留下的零代日志。
  if (must_create) {
    // Are we the first? Then create generation 0 and the generations
    // metadata.
    // 使用零代的命名规则探测各片，不能直接以当前配置覆盖旧格式。
    auto type = co_await log_backing_type(dpp, rados, loc, def, shards,
					  [this](int shard) {
					    return this->get_oid(0, shard);
					  });
    // 在串行执行器内构造初始本地状态和待提交的对象操作。
    auto op = co_await async::async_dispatch(
      strand,
      [this, type] {
	neorados::WriteOp op;
	logback_generation l;
	// 零代使用探测结果，代号沿用结构默认值。
	l.type = type;
	// 元数据对象版本从一开始，独立于从零开始的日志代号。
	version.ver = 1;
	static constexpr auto TAG_LEN = 24;
	version.tag.clear();
	// 为这次创建生成二十四字符的版本标签。
	append_rand_alpha(rados.cct(), version.tag, version.tag, TAG_LEN);
	buffer::list bl;
	// 将零代纳入有序表后编码整张表。
	entries.emplace(0, std::move(l));
	encode(entries, bl);
	// 排他创建、设置版本和写表在同一对象操作中执行。
	op.create(true)
	  .exec(version::set(version))
	  .write_full(std::move(bl));
	return op;
      }, asio::use_awaitable);

    sys::error_code ec;
    // 向共享元数据对象提交创建请求，区分并发创建和真正失败。
    co_await rados.execute(oid, loc, std::move(op),
			   asio::redirect_error(asio::use_awaitable, ec));
    // 对象已存在以外的错误无法靠重读竞争者结果恢复。
    if (ec && ec != sys::errc::file_exists) {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": failed writing oid=" << oid
			 << ", " << ec.message() << dendl;
      throw sys::system_error(ec);
    }
    // Did someone race us? Then re-read.
    // 其他实例抢先创建时，丢弃本次拟定的表和版本。
    if (ec == sys::errc::file_exists) {
      entries_t es;
      obj_version v;
      // 重新读取实际生效的分代信息。
      std::tie(es, v) = co_await read(dpp);
      // 已有元数据却没有任何代时无法定位写入后端，按输入输出错误退出。
      if (es.empty()) {
	throw sys::system_error{
	  EIO, sys::generic_category(),
	  "Generations metadata object exists, but empty."};
      }
      // 有序表的首项可判断零代是否仍由元数据跟踪。
      auto l = es.begin()->second;
      // In the unlikely event that someone raced us, created
      // generation zero, incremented, then erased generation zero,
      // don't leave generation zero lying around.
      // 如果竞争者已经移除零代，清理本次探测可能新建的零代对象。
      if (l.gen_id != 0) {
	// 清理时保留零号分片的锁属性供同步继续使用。
	co_await log_remove(dpp, rados, loc, shards,
			    [this](int shard) {
			      return this->get_oid(0, shard);
			    }, true);
      }
      // 在同一串行片段中以竞争者的表和版本替换本地候选值。
      co_await async::async_dispatch(
	strand,
	[&] {
	  entries = std::move(es);
	  version = std::move(v);
	}, asio::use_awaitable);
    }
  }

  // Pass all non-empty generations to the handler
  // 为派生后端截取仍可用的后缀，本地完整表继续保留待删除的前缀。
  auto e = co_await async::async_dispatch(
    strand,
    [&] {
      // 以首个没有清空时间的代作为初始化起点。
      auto i = lowest_nomempty(entries);
      entries_t e;
      // 从起点复制到当前写入代，避免把整张内部表移走。
      std::copy(i, entries.cend(),
		std::inserter(e, e.end()));
      return e;
    }, asio::use_awaitable);
  try {
    // 先注册元数据监听，再把初始快照交给派生类。
    co_await watch();
  } catch (const std::exception& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
		       << ": failed to re-establish watch, unsafe to continue: oid="
		       << oid << ", " << e.what() << dendl;
    // 注册失败就终止初始化，避免在无法接收后续变化时继续。
    throw;
  }
  // 派生类按各代的实际格式建立读写后端。
  handle_init(std::move(e));
  co_return;
}

// 重读共享分代表并计算本实例应交给派生后端的增量。
asio::awaitable<void> logback_generations::update(const DoutPrefixProvider *dpp)
{
  entries_t es;
  obj_version v;
  // 先等待对象读取，再与进入串行执行器时的本地状态比较。
  std::tie(es, v) = co_await read(dpp);
  // 将一致性检查和缓存替换放在同一串行片段中，回调留到片段外。
  auto [do_nothing, highest_empty, new_entries] =
    co_await async::async_dispatch(
      strand,
      [&]() -> std::tuple<bool, std::optional<std::uint64_t>, entries_t> {
	// 版本相同表明本地已处理该状态，重复通知无需再次创建后端。
	if (v == version) {
	  // Nothing to do!
	  return {true, {}, {}};
	}
	// Check consistency and prepare update
	// 空表没有可用写入代，拒绝用它覆盖已知状态。
	if (es.empty()) {
	  throw sys::system_error{
	    EFAULT, sys::generic_category(),
	    "logback_generations::update: INCONSISTENCY! Read empty update."};
	}
	// 找出本地仍可读取的最早一代。
	auto cur_lowest = lowest_nomempty(entries);
	// Straight up can't happen
	// 已完成初始化的本地表必须至少保留一个活跃代。
	assert(cur_lowest != entries.cend());
	// 在新快照中跳过已标记清空的前缀。
	auto new_lowest = lowest_nomempty(es);
	// 即使表非空，也不能接受所有代均已清空的状态。
	if (new_lowest == es.cend()) {
	  throw sys::system_error{
	    EFAULT, sys::generic_category(),
	    "logback_generations::update: INCONSISTENCY! Read update with no "
	    "active head!"};
	}
	// 最早活跃代不能回退，否则已退出的日志会重新参与读取。
	if (new_lowest->first < cur_lowest->first) {
	  throw sys::system_error{
	    EFAULT, sys::generic_category(),
	    "logback_generations::update: INCONSISTENCY! Tail moved wrong way."};
	}
	std::optional<uint64_t> highest_empty;
	// 只有边界前移且新表仍保留清空前缀时才生成清空回调参数。
	if (new_lowest->first > cur_lowest->first && new_lowest != es.begin()) {
	  // 从首个活跃代退一项，得到最后一个已标记清空的代号。
	  --new_lowest;
	  highest_empty = new_lowest->first;
	}
	entries_t new_entries;

	// 最高代号是写入端，更新不能让写入端回到过去。
	if ((es.end() - 1)->first < (entries.end() - 1)->first) {
	  throw sys::system_error{
	    EFAULT, sys::generic_category(),
	    "logback_generations::update: INCONSISTENCY! Head moved wrong way."};
	}
	// 若一次通知跨越多代，需要把所有新增代一起交给派生类。
	if ((es.end() - 1)->first > (entries.end() - 1)->first) {
	  // 从严格大于旧最大代号的第一项开始复制。
	  auto ei = es.lower_bound((entries.end() - 1)->first + 1);
	  std::copy(ei, es.end(), std::inserter(new_entries, new_entries.end()));
	}
	// Everything checks out!
	// 全部检查通过后才同时替换缓存版本和分代表。
	version = std::move(v);
	entries = std::move(es);
	return {false, highest_empty, new_entries};
      }, asio::use_awaitable);

  // 相同版本直接结束，不触发任何派生回调。
  if (do_nothing) {
    co_return;
  }
  // 先通知清空的最高代号，零代也能由可选值明确表示。
  if (highest_empty) {
    handle_empty_to(*highest_empty);
  }

  // 有新代时再转移增量表的所有权以建立后端。
  if (!new_entries.empty()) {
    handle_new_gens(std::move(new_entries));
  }
  co_return;
}

// 用同一读取操作检查版本下界并取得版本和完整分代表。
auto logback_generations::read(const DoutPrefixProvider *dpp)
  -> asio::awaitable<std::pair<entries_t, obj_version>>
{
  neorados::ReadOp op;
  // 在串行执行器内复制本地版本，要求对象版本号不低于该值。
  op.exec(version::check(co_await async::async_dispatch(
			   strand,
			   [this] {
			     return version;
			   }, asio::use_awaitable),
			 VER_COND_GE));
  obj_version v2;
  // 与表内容一起读取实际版本，供后续更新缓存。
  op.exec(version::read(&v2));
  buffer::list bl;
  // 从偏移零读取整个元数据对象的数据区。
  op.read(0, 0, &bl, nullptr);
  sys::error_code ec;
  // 等待组合读取完成，错误先转成错误码以区分对象缺失。
  co_await rados.execute(oid, loc, std::move(op), nullptr,
			 asio::redirect_error(asio::use_awaitable, ec));
  if (ec) {
    // 缺失在首次启动时可以恢复，仍需将错误交给初始化调用方判断。
    if (ec == sys::errc::no_such_file_or_directory) {
      ldpp_dout(dpp, 5) << __PRETTY_FUNCTION__ << ":" << __LINE__
			<< ": oid=" << oid
			<< " not found" << dendl;
    } else {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": failed reading oid=" << oid
			 << ", " << ec.message() << dendl;
    }
    // 保留原始错误码抛出，失败时不尝试解码缓冲区。
    throw sys::system_error(ec);
  }
  auto bi = bl.cbegin();
  entries_t e;
  // 解码有序分代表，格式错误沿协程传播。
  decode(e, bi);
  // 把解码结果和这次读取的版本成对交给调用方。
  co_return std::pair{std::move(e), std::move(v2)};
}

// This *must* be executed in logback_generations::strand
//
// The return value must be used. If true, run update and retry.
// 提交完整候选表，返回值专门表示是否因取消而需要重试。
asio::awaitable<bool> logback_generations::write(const DoutPrefixProvider *dpp,
						 entries_t&& e)
{
  // 本函数直接访问共享表和版本，调用协程必须运行在指定串行执行器上。
  ceph_assert(co_await asio::this_coro::executor == strand);
  bool canceled = false;
  buffer::list bl;
  // 编码候选副本，等待写入期间不提前替换已发布的表。
  encode(e, bl);
  neorados::WriteOp op;
  // 版本条件是对象版本号大于等于本地值，更高版本也能通过。
  op.exec(version::check(version, VER_COND_GE))
    // 整表覆盖与对象版本递增合并为一次写入。
    .write_full(std::move(bl))
    .exec(version::inc());
  sys::error_code ec;
  // 等待对象写返回，期间串行执行器仍可运行其他就绪任务。
  co_await rados.execute(oid, loc, std::move(op),
			 asio::redirect_error(asio::use_awaitable, ec));
  // 写成功才接管候选表，并在本地递增版本。
  if (!ec) {
    entries = std::move(e);
    version.inc();
  // 操作取消转换为重试信号，由上层重新读取后构造候选表。
  } else if (ec == sys::errc::operation_canceled) {
    canceled = true;
  } else {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
		       << ": failed reading oid=" << oid
		       << ", " << ec.message() << dendl;
    // 其余写错误直接抛出，不能按版本冲突反复尝试。
    throw sys::system_error(ec);
  }
  co_return canceled;
}


// 以当前对象的引用注册监听，调用方必须让实例存活到注销结束。
asio::awaitable<void> logback_generations::watch()
{
  // 保存注册返回的句柄，后续确认通知和注销都要用它。
  watchcookie = co_await rados.watch(oid, loc, std::nullopt, std::ref(*this),
				     asio::use_awaitable);
  co_return;
}

// 切换写入格式时追加一代，已有日志仍按原先的代号和格式读取。
asio::awaitable<void>
logback_generations::new_backing(const DoutPrefixProvider* dpp, log_type type) {
  static constexpr auto max_tries = 10;
  auto tries = 0;
  // 待回调的新增代集合在多次尝试间复用。
  entries_t new_entries;
  bool canceled = false;
  do {
    // 每次尝试先吸收其他实例已发布的变更。
    co_await update(dpp);
    canceled =
      // 在串行执行器上读取当前写入代并构造候选表。
      co_await asio::co_spawn(
	strand,
	[](logback_generations& l, log_type type, entries_t& new_entries,
	   const DoutPrefixProvider* dpp)
	-> asio::awaitable<bool> {
	  // 有序表最后一项决定当前写入格式。
	  auto last = l.entries.end() - 1;
	  // 格式相同就跳过元数据写，外层仍会发送通知并调用回调。
	  if (last->second.type == type) {
	    // Nothing to be done
	    co_return false;
	  }
	  // 新代号紧接当前最大代号，原有各代保持不变。
	  auto newgenid = last->first + 1;
	  logback_generation newgen;
	  newgen.gen_id = newgenid;
	  newgen.type = type;
	  // 单独记录供本地回调使用的新增项。
	  new_entries.emplace(newgenid, newgen);
	  // 复制当前表后再追加，写失败时不直接改动缓存。
	  auto es = l.entries;
	  es.emplace(newgenid, std::move(newgen));
	  // 将写入是否被取消交回外层决定是否再试。
	  co_return co_await l.write(dpp, std::move(es));
	}(*this, type, new_entries, dpp),
	asio::use_awaitable);
    ++tries;
  // 只有取消才重复刷新和写入，最多尝试十次。
  } while (canceled && tries < max_tries);
  // 此处仅判断次数，因此第十次即使没有取消也会进入报错分支。
  if (tries >= max_tries) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
		       << ": exhausted retry attempts." << dendl;
    throw sys::system_error(ECANCELED, sys::generic_category(),
			    "Exhausted retry attempts");
  }

  // 对元数据对象发送空通知并等待确认，超时为十秒，失败不会回滚已写的表。
  co_await rados.notify(oid, loc, {}, 10s, asio::use_awaitable);
  // 通知成功返回后才由本地派生类安装新增后端。
  handle_new_gens(new_entries);
  co_return;
}

// 为指定代及更早各代写入清空时间，实际删除由后续清理完成。
asio::awaitable<void>
logback_generations::empty_to(const DoutPrefixProvider* dpp,
			      uint64_t gen_id) {
  static constexpr auto max_tries = 10;
  auto tries = 0;
  // 回调边界初值为零，循环中更新为最后一个被标记的代号。
  uint64_t newtail = 0;
  bool canceled = false;
  do {
    // 每轮先刷新元数据，防止依据过期的写入代决定裁剪范围。
    co_await update(dpp);
    canceled =
      // 在串行执行器内检查边界并生成整表副本。
      co_await asio::co_spawn(
	strand,
	[](logback_generations& l, uint64_t gen_id,
	   uint64_t& newtail, const DoutPrefixProvider* dpp)
	-> asio::awaitable<bool> {
	  {
	    auto last = l.entries.end() - 1;
	    // 禁止清空当前写入代或越过它，否则没有可继续写入的后端。
	    if (gen_id >= last->first) {
	      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				 << ": Attempt to trim beyond the possible."
				 << dendl;
	      throw sys::system_error{EINVAL, sys::system_category()};
	    }
	  }
	  auto es = l.entries;
	  // 取首个大于目标代号的位置，使标记区间包含目标代本身。
	  auto ei = es.upper_bound(gen_id);
	  // 表中没有落入范围的代时跳过写入，外层仍继续通知。
	  if (ei == es.begin()) {
	    // Nothing to be done.
	    co_return false;
	  }
	  // 从表头遍历到排他上界，已有清空时间的项也会重新赋值。
	  for (auto i = es.begin(); i < ei; ++i) {
	    // 记录实际遍历到的最后一个代号，作为本地回调的包含边界。
	    newtail = i->first;
	    // 从本次标记的墙钟时间开始计算一小时宽限期。
	    i->second.pruned = ceph::real_clock::now();
	  }
	  // 提交含清空时间的完整表，此时没有删除日志分片。
	  co_return co_await l.write(dpp, std::move(es));
	}(*this, gen_id, newtail, dpp),
	asio::use_awaitable);
    // 写被取消时重读共享状态，下一轮再按当前表确定范围。
    if (canceled) {
      co_await update(dpp);
    }
    ++tries;
  } while (canceled && tries < max_tries);
  // 达到十次即报取消，此判断没有再次检查末次写入结果。
  if (tries >= max_tries) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
		       << ": exhausted retry attempts." << dendl;
    throw sys::system_error(ECANCELED, sys::generic_category(),
			    "Exhausted retry attempts");
  }
  // 元数据写与通知是两个阶段，通知等待上限为十秒。
  co_await rados.notify(oid, loc, {}, 10s, asio::use_awaitable);
  // 本地派生类收到的是最后标记的代号，未遍历时沿用已有值。
  handle_empty_to(newtail);
  co_return;
}

// 为已过宽限期的旧代删除实体分片，再从共享表移除对应记录。
asio::awaitable<void>
logback_generations::remove_empty(const DoutPrefixProvider* dpp) {
  static constexpr auto max_tries = 10;
  // 先取得最新清空标记，决定是否需要进入清理循环。
  co_await update(dpp);
  auto tries = 0;
  entries_t new_entries;
  // 在串行执行器上检查有序表是否含已清空前缀。
  bool nothing_to_do =
    co_await async::async_dispatch(
      strand,
      [this] {
	// 清理过程依赖表中至少保留当前写入代。
	ceph_assert(!entries.empty());
	auto i = lowest_nomempty(entries);
	// 第一项仍可用意味着前面没有待清理的旧代。
	return i == entries.begin();
      }, asio::use_awaitable);
  // 没有清空前缀时无需写表或通知其他实例。
  if (nothing_to_do)
    co_return;
  entries_t es;
  // 所有重试沿用本次清理开始时的墙钟时间。
  auto now = ceph::real_clock::now();
  bool canceled = false;
  do {
    // 每轮重新复制一张待写回的完整表。
    entries_t es2;
    // 在同一串行片段内选出候选代并取得它们所属的表快照。
    co_await async::async_dispatch(
      strand,
      [this, now, &es, &es2] {
	std::copy_if(entries.cbegin(), entries.cend(),
		     std::inserter(es, es.end()),
		     [now](const auto& e) {
		       // 尚未标记的代不参与物理清理。
		       if (!e.second.pruned)
			 return false;
		       auto pruned = *e.second.pruned;
		       // 清空标记距离本轮起点至少一小时才允许删除。
		       return (now - pruned) >= 1h;
		     });
	// 在独立副本里移除清理项，避免提前改变本地已发布状态。
	es2 = entries;
      }, asio::use_awaitable);
    // 按代号逐个清理候选代的所有分片。
    for (const auto& [gen_id, e] : es) {
      ceph_assert(e.pruned);
      // 先等分片清理返回，只有零代要求保留零号分片的同步锁。
      co_await log_remove(dpp, rados, loc, shards,
			  [this, gen_id = gen_id](int shard) {
			    return this->get_oid(gen_id, shard);
			  }, (gen_id == 0));
      // 从待写回的快照中删除这一代的元数据项。
      if (auto i = es2.find(gen_id); i != es2.end()) {
	es2.erase(i);
      }
    }
    // 清空候选集合，以便取消后按更新过的表重新筛选。
    es.clear();
    // 即使已标记的代暂时都未满一小时，这里仍会提交表副本。
    canceled = co_await co_spawn(
      strand,
      write(dpp, std::move(es2)),
      asio::use_awaitable);
    // 取消后重读再试，已经执行的分片删除不会随元数据写取消而撤销。
    if (canceled) {
      co_await update(dpp);
    }
    ++tries;
  } while (canceled && tries < max_tries);
  // 达到尝试上限直接抛错，末次未取消也受此判断影响。
  if (tries >= max_tries) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
		       << ": exhausted retry attempts." << dendl;
    throw sys::system_error(ECANCELED, sys::generic_category(),
			    "Exhausted retry attempts");
  }
  // 更新表后发出十秒超时的通知，接收方通过重读获知变化。
  co_await rados.notify(oid, loc, {}, 10s, asio::use_awaitable);
}

// 将同步监听入口桥接到客户端执行器上的异步通知处理。
void logback_generations::operator ()(sys::error_code ec,
				      uint64_t notify_id,
				      uint64_t cookie,
				      uint64_t notifier_id,
				      bufferlist&& bl) {
  // 阻塞等待协程结束，回调返回前完成本次确认或重建尝试。
  co_spawn(rados.get_executor(),
	   handle_notify(ec, notify_id, cookie, notifier_id, std::move(bl)),
	   async::use_blocked);
}

// 区分正常变更通知和监听故障，前者按来源决定是否刷新。
asio::awaitable<void>
logback_generations::handle_notify(sys::error_code ec,
				   uint64_t notify_id,
				   uint64_t cookie,
				   uint64_t notifier_id,
				   bufferlist&& bl) {
  const DoutPrefix dp(rados.cct(), dout_subsys,
		      "logback generations handle_notify: ");
  // 正常通知以共享对象中的分代表为准，无需从消息体重建增量。
  if (!ec) {
    // 本实例的写路径自行调用派生回调，因此自身通知只需确认。
    if (notifier_id != my_id) {
      try {
	// 对其他实例的通知先刷新本地状态，完成后才应答。
	co_await update(&dp);
      } catch (const std::exception& e) {
	ldpp_dout(&dp, -1)
	  << __PRETTY_FUNCTION__ << ":" << __LINE__
	  << ": update failed (" << e.what()
	  << "), no one to report to and no safe way to continue."
	  << dendl;
	// 刷新异常无法回传给普通请求路径，此处直接终止进程。
	std::terminate();
      }
    }
    // 用本次通知号和当前保存的监听句柄确认，自身通知也要应答。
    co_await rados.notify_ack(oid, loc, notify_id, watchcookie, {},
			      asio::use_awaitable);
  } else {
    // 监听失败时清除原错误，单独收集注销旧监听的结果。
    ec.clear();
    // 等旧监听注销返回，再尝试申请新的监听句柄。
    co_await rados.unwatch(watchcookie, loc,
			   asio::redirect_error(asio::use_awaitable, ec));
    // 注销失败只记录，仍继续重建。
    if (ec) {
      ldpp_dout(&dp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			 << ": failed to set unwatch oid=" << oid
			 << ", " << ec.message() << dendl;
    }

    try {
      // 重新注册只更新监听句柄，此分支没有主动补读失联期间的版本。
      co_await watch();
    } catch (const std::exception& e) {
      ldpp_dout(&dp, -1)
	<< __PRETTY_FUNCTION__ << ":" << __LINE__
	<< ": failed to re-establish watch, unsafe to continue: oid="
	<< oid << ": " << e.what() << dendl;
      // 无法恢复监听时终止进程，避免继续使用可能过期的分代表。
      std::terminate();
    }
  }
}
