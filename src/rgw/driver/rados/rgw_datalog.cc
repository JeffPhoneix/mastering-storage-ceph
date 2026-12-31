// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <exception>
#include <ranges>
#include <shared_mutex> // for std::shared_lock
#include <utility>
#include <vector>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>

#include <boost/container/flat_set.hpp>
#include <boost/container/flat_map.hpp>

#include <boost/system/system_error.hpp>
#include <boost/system/generic_category.hpp>

#include "include/fs_types.h"
#include "include/neorados/RADOS.hpp"

#include "common/async/blocked_completion.h"
#include "common/async/co_throttle.h"
#include "common/async/librados_completion.h"
#include "common/async/yield_context.h"

#include "common/dout.h"
#include "common/containers.h"
#include "common/error_code.h"

#include "neorados/cls/fifo.h"
#include "neorados/cls/log.h"
#include "neorados/cls/sem_set.h"

#include "rgw_asio_thread.h"
#include "rgw_bucket.h"
#include "rgw_bucket_layout.h"
#include "rgw_datalog.h"
#include "rgw_log_backing.h"
#include "rgw_tools.h"
#include "rgw_sal_rados.h"

static constexpr auto dout_subsys = ceph_subsys_rgw;

using namespace std::literals;

namespace ranges = std::ranges;

namespace sys = boost::system;

namespace nlog = ::neorados::cls::log;
namespace fifo = ::neorados::cls::fifo;
namespace ss = neorados::cls::sem_set;

namespace async = ceph::async;
namespace buffer = ceph::buffer;

using ceph::containers::tiny_vector;

// 向远端列举接口输出桶变更载荷。
void rgw_data_change::dump(ceph::Formatter *f) const
{
  std::string type;
  // 协议用文字标识类型，未识别的枚举值统一写为未知。
  switch (entity_type) {
    case ENTITY_TYPE_BUCKET:
      type = "bucket";
      break;
    default:
      type = "unknown";
  }
  encode_json("entity_type", type, f);
  // 传递可供同步端解析的桶分片键。
  encode_json("key", key, f);
  // 先转换为协议使用的时间类型，再编码实时时刻。
  utime_t ut(timestamp);
  encode_json("timestamp", ut, f);
  // 另传桶日志代号，使同一桶分片的不同布局可区分。
  encode_json("gen", gen, f);
}

// 解析远端日志中嵌套的变更内容。
void rgw_data_change::decode_json(JSONObj *obj) {
  std::string s;
  JSONDecoder::decode_json("entity_type", s, obj);
  // 只把明确的桶类型识别为桶变更，其余保留为未知。
  if (s == "bucket") {
    entity_type = ENTITY_TYPE_BUCKET;
  } else {
    entity_type = ENTITY_TYPE_UNKNOWN;
  }
  // 保留原键，由增量同步阶段再解析桶实例和分片。
  JSONDecoder::decode_json("key", key, obj);
  utime_t ut;
  // 先按协议时间解码，再转回本地实时时钟。
  JSONDecoder::decode_json("timestamp", ut, obj);
  timestamp = ut.to_real_time();
  // 读取桶日志布局代号，供后续同步选择对应日志。
  JSONDecoder::decode_json("gen", gen, obj);
}

std::list<rgw_data_change> rgw_data_change::generate_test_instances() {
  std::list<rgw_data_change> l;
  l.emplace_back();
  l.emplace_back();
  l.back().entity_type = ENTITY_TYPE_BUCKET;
  l.back().key = "bucket_name";
  l.back().timestamp = ceph::real_clock::zero();
  l.back().gen = 0;
  return l;
}

// 一条列举结果同时包含续读位置和实际变更。
void rgw_data_change_log_entry::dump(Formatter *f) const
{
  // 日志标记供同步端跟踪进度，不能用桶分片键替代。
  encode_json("log_id", log_id, f);
  // 外层时间来自后端，与载荷中的变更时间分别编码。
  utime_t ut(log_timestamp);
  encode_json("log_timestamp", ut, f);
  // 复用变更协议输出内层记录。
  encode_json("entry", entry, f);
}

// 从远端页面还原可独立跟踪进度的日志条目。
void rgw_data_change_log_entry::decode_json(JSONObj *obj) {
  // 保留完整标记，跨代续读还需其中的后端代号。
  JSONDecoder::decode_json("log_id", log_id, obj);
  utime_t ut;
  JSONDecoder::decode_json("log_timestamp", ut, obj);
  // 将日志时间转换为进度跟踪器使用的实时时刻。
  log_timestamp = ut.to_real_time();
  // 交由内层解码器恢复桶分片和布局代号。
  JSONDecoder::decode_json("entry", entry, obj);
}

// 新版主动通知只携带定位桶日志所需的两个字段。
void rgw_data_notify_entry::dump(Formatter *f) const
{
  encode_json("key", key, f);
  encode_json("gen", gen, f);
}

// 从已初始化的代号有序表中选取当前写入后端。
boost::intrusive_ptr<RGWDataChangesBE> DataLogBackends::head() {
  // 持锁覆盖定位与引用复制，避免并发增删使迭代器失效。
  std::unique_lock l(m);
  auto i = end();
  // 表非空时末项即代号最大的后端。
  --i;
  // 返回强引用，解锁后即使表项被移除也能继续调用该实例。
  return i->second;
}

// 接收新版通知时保留键和代号，供分片内去重。
void rgw_data_notify_entry::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("key", key, obj);
  JSONDecoder::decode_json("gen", gen, obj);
}

// 每代以独立的分片对象保存对象类时间日志。
class RGWDataChangesOmap final : public RGWDataChangesBE {
  // 批次中的每项同时携带时间、键和编码载荷。
  using centries = std::vector<cls::log::entry>;
  // 下标为数据日志分片号，名称中已体现本后端代号。
  std::vector<std::string> oids;

public:
  // 创建后端时一次确定本代所有分片的对象名。
  RGWDataChangesOmap(neorados::RADOS r,
		     neorados::IOContext loc,
		     RGWDataChangesLog& datalog,
		     uint64_t gen_id,
		     int num_shards)
    : RGWDataChangesBE(r, std::move(loc), datalog, gen_id) {
    oids.reserve(num_shards);
    // 为每个分片预计算对象名，读写和裁剪共用。
    for (auto i = 0; i < num_shards; ++i) {
      oids.push_back(get_oid(i));
    }
  }
  ~RGWDataChangesOmap() override = default;

  // 将变更载荷封装为可批量提交的对象类日志条目。
  void prepare(ceph::real_time ut, const std::string& key,
	       buffer::list&& entry, entries& out) override {
    // 只有空批次才能从另一种后端表示切换过来。
    if (!std::holds_alternative<centries>(out)) {
      // 若已有不同格式的待写记录，直接切换会丢失它们。
      ceph_assert(std::visit([](const auto& v) { return std::empty(v); }, out));
      out = centries();
    }

    // 类别留空，桶分片键作为日志名称，载荷所有权随条目转移。
    cls::log::entry e{ut, {}, key, std::move(entry)};
    // 按准备顺序加入同一分片的批次。
    std::get<centries>(out).push_back(std::move(e));
  }
  // 用一次对象写操作提交当前分片的整批续写或恢复记录。
  asio::awaitable<void> push(const DoutPrefixProvider *dpp, int index,
			     entries&& items) override {
    // 等待对象类追加完成，异常由调用者决定是否保留信号量。
    co_await r.execute(
      oids[index], loc,
      neorados::WriteOp{}.exec(nlog::add(std::get<centries>(items))),
      asio::use_awaitable);
    co_return;
  }
  // 前台单条追加直接使用请求的挂起上下文。
  void push(const DoutPrefixProvider *dpp, int index,
	    ceph::real_time now, const std::string& key,
	    buffer::list&& bl, asio::yield_context y) override {
    // 在该分片对象上执行追加，恢复请求前取得操作结果。
    r.execute(oids[index], loc,
	      neorados::WriteOp{}.exec(nlog::add(now, {}, key, std::move(bl))),
	      y);
    return;
  }

  // 把单个对象的日志页转换为统一的数据日志条目。
  asio::awaitable<std::tuple<std::span<rgw_data_change_log_entry>,
			     std::string>>
  list(const DoutPrefixProvider* dpp, int shard,
       std::span<rgw_data_change_log_entry> entries,
       std::string marker) override {
    // 按调用方剩余容量分配对象类输出空间。
    std::vector<cls::log::entry> entrystore{entries.size()};

    try {
      // 时间上下界留空，只由片内标记和容量控制列举。
      auto [lentries, lmark] =
	co_await nlog::list(r, oids[shard], loc, {}, {}, marker, entrystore,
			    asio::use_awaitable);

      // 只向调用方暴露实际取得的条目。
      entries = entries.first(lentries.size());
      // 每条记录分别保留后端位置和时间，再解析桶变更。
      std::ranges::transform(lentries, std::begin(entries),
			     [](const auto& e) {
			       rgw_data_change_log_entry entry;
			       // 此处保留原始标记，外层代管理器统一补代号。
			       entry.log_id = e.id;
			       entry.log_timestamp = e.timestamp;
			       auto liter = e.data.cbegin();
			       // 从对象类载荷中解码变更，失败时整页抛错。
			       decode(entry.entry, liter);
			       return entry;
			     });
      // 返回借用的有效区间及对象类提供的续读位置。
      co_return std::make_tuple(std::move(entries), lmark);
    } catch (const buffer::error& err) {
      // 载荷损坏时不交付已转换的部分页面。
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
			 << ": failed to decode data changes log entry: "
			 << err.what() << dendl;
      throw;
    } catch (const sys::system_error& e) {
      // 系统错误为对象不存在或缓冲区结束时按空页处理。
      if (e.code() == sys::errc::no_such_file_or_directory ||
          e.code() == ceph::buffer::errc::end_of_buffer) {
        co_return std::make_tuple(entries.first(0), std::string{});
      } else {
        ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
              << ": failed to list " << oids[shard]
              << ": " << e.what() << dendl;
	      // 其他存储错误向上传递，避免把读取失败当成页尾。
	      throw;
      }
    }
  }
  // 从对象类日志头获取当前分片的末端信息。
  asio::awaitable<RGWDataChangesLogInfo> get_info(const DoutPrefixProvider *dpp,
						  int index) override {
    try {
      // 直接读头，避免为了定位末条记录遍历分片。
      auto header = co_await nlog::info(r, oids[index], loc,
					asio::use_awaitable);
      // 最大标记和最大时间原样交给上层。
      co_return RGWDataChangesLogInfo{.marker = header.max_marker,
				      .last_update = header.max_time};
    } catch (const sys::system_error& e) {
      // 对象不存在或头部读取报告缓冲区结束时返回默认进度。
      if (e.code() == sys::errc::no_such_file_or_directory || 
          e.code() == ceph::buffer::errc::end_of_buffer) {
	co_return RGWDataChangesLogInfo{};
      }
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
			 << ": failed to get info from " << oids[index]
			 << ": " << e.what() << dendl;
      // 其他错误保留给查询方处理。
      throw;
    }
  }
  // 从分片起点裁剪到上层拆出的本代标记。
  asio::awaitable<void> trim(const DoutPrefixProvider *dpp, int index,
			     std::string_view marker) override {
    try {
      // 起始标记留空，将结束标记复制给异步操作。
      co_await nlog::trim(r, oids[index], loc, {}, std::string{marker},
			  asio::use_awaitable);
      co_return;
    } catch (const sys::system_error& e) {
      // 对象缺失或缓冲区结束时无需继续裁剪。
      if (e.code() == sys::errc::no_such_file_or_directory || 
          e.code() == ceph::buffer::errc::end_of_buffer) {
	co_return;
      } else {
	ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
			   << ": failed to get trim " << oids[index]
			   << ": " << e.what() << dendl;
	// 其他失败中止上层逐代裁剪。
	throw;
      }
    }
  }
  // 用该格式的高位字符串作为整代分片裁剪终点。
  std::string_view max_marker() const override {
    return "99999999";
  }
  // 对每个分片至多读取一条，发现记录便排除整代回收。
  asio::awaitable<bool> is_empty(const DoutPrefixProvider* dpp) override {
    // 单条容量足以判断有无可读记录。
    std::vector<cls::log::entry> entrystore{1};
    // 逐片从起点读取，不复用上一片的标记。
    for (auto oid = 0; oid < std::ssize(oids); ++oid) {
      try {
	auto [entries, marker] =
	  co_await nlog::list(r, oids[oid], loc, {}, {}, {}, entrystore,
			      asio::use_awaitable);
	// 任一分片有记录即可提前返回非空。
	if (!entries.empty()) {
	  co_return false;
	}
      } catch (const sys::system_error& e) {
	// 显式跳过对象缺失和缓冲区结束，其他系统异常也未再抛出。
	if (e.code() == sys::errc::no_such_file_or_directory || 
      e.code() == ceph::buffer::errc::end_of_buffer) {
	  continue;
	}
      }
    }
    // 走到这里表示未读到记录，不能据此断言所有查询都成功。
    co_return true;
  }
};

// 每个数据日志分片使用一个按需打开的先进先出队列。
class RGWDataChangesFIFO final : public RGWDataChangesBE {
  // 队列批次只保存已编码的变更载荷。
  using centries = std::deque<buffer::list>;
  // 固定分片下标与延迟初始化队列的对应关系。
  tiny_vector<LazyFIFO> fifos;

public:
  // 构造时准备分片访问入口，实际队列初始化推迟到操作时。
  RGWDataChangesFIFO(neorados::RADOS r,
		     neorados::IOContext loc,
		     RGWDataChangesLog& datalog,
		     uint64_t gen_id,
		     int num_shards)
    : RGWDataChangesBE(r, std::move(loc), datalog, gen_id),
      fifos(num_shards, [&r, &loc, this](std::size_t i, auto emplacer) {
	// 用本代对象名定位各分片的队列。
	emplacer.emplace(r, get_oid(i), loc);
      }) {}
  ~RGWDataChangesFIFO() override = default;
  // 入队时间和位置由队列提供，批次无需另包对象类日志头。
  void prepare(ceph::real_time, const std::string&,
	       buffer::list&& entry, entries& out) override {
    // 默认批次可能是对象类向量，首次使用时切换为队列格式。
    if (!std::holds_alternative<centries>(out)) {
      // 禁止在已有待写条目时更换批次表示。
      ceph_assert(std::visit([](auto& v) { return std::empty(v); }, out));
      out = centries();
    }
    // 接管编码缓冲区，保留批次内的追加顺序。
    std::get<centries>(out).push_back(std::move(entry));
  }
  // 续写和恢复共用同一分片的批量入队接口。
  asio::awaitable<void> push(const DoutPrefixProvider* dpp, int index,
			     entries&& items) override {
    // 等待队列返回批量操作结果后再让上层处理计数。
    co_return co_await fifos[index].push(dpp, std::get<centries>(items));
  }
  // 在前台请求的挂起上下文中写入单条队列载荷。
  void push(const DoutPrefixProvider* dpp, int index,
	    ceph::real_time, const std::string&,
	    buffer::list&& bl, asio::yield_context y) override {
    // 交出缓冲区并等待所选分片的队列追加结束。
    fifos[index].push(dpp, std::move(bl), y);
  }
  // 把队列位置和修改时间转换为统一日志页。
  asio::awaitable<std::tuple<std::span<rgw_data_change_log_entry>,
			     std::string>>
  list(const DoutPrefixProvider* dpp, int shard,
       std::span<rgw_data_change_log_entry> entries,
       std::string marker) override {
    try {
      // 以调用者提供的空间大小限制本页队列读取量。
      std::vector<fifo::entry> log_entries{entries.size()};
      // 从传入的队列标记续读，同时取得可选的下一页位置。
      auto [lentries, outmark] =
	co_await fifos[shard].list(dpp, marker, log_entries);
      // 收窄输出视图，跳过未填充的预留空间。
      entries = entries.first(lentries.size());
      // 逐项解码载荷并保留队列提供的定位信息。
      std::ranges::transform(lentries, entries.begin(),
			     [](const auto& e) {
			       rgw_data_change_log_entry entry ;
			       // 使用队列标记跟踪进度，修改时间取自队列条目。
			       entry.log_id = e.marker;
			       entry.log_timestamp = e.mtime;
			       auto liter = e.data.cbegin();
			       // 内层仍按通用桶变更格式解析。
			       decode(entry.entry, liter);
			       return entry;
			     });
      // 无后续位置时用空字符串适配上层游标契约。
      co_return  std::make_tuple(std::move(entries),
				 outmark ? std::move(*outmark) : std::string{});
    } catch (const buffer::error& err) {
      // 变更解码失败时不返回半页结果。
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
			 << ": failed to decode data changes log entry: "
			 << err.what() << dendl;
      throw;
    }
  }
  // 从本代队列末条记录取得分片摘要。
  asio::awaitable<RGWDataChangesLogInfo>
  get_info(const DoutPrefixProvider *dpp, int index) override {
    auto& fifo = fifos[index];
    // 等待队列查询返回原始标记与最后更新时间。
    auto [marker, last_update] = co_await fifo.last_entry_info(dpp);
    co_return RGWDataChangesLogInfo{ .marker = marker,
				     .last_update = last_update };
  }
  // 按队列格式裁剪给定分片的前段。
  asio::awaitable<void> trim(const DoutPrefixProvider *dpp, int index,
	   std::string_view marker) override {
    try {
      // 排他参数为假，裁剪范围包含标记所指条目。
      co_await fifos[index].trim(dpp, std::string{marker}, false);
    } catch (const sys::system_error& e) {
      // 无消息可裁剪视作完成，其他系统错误继续上抛。
      if (e.code() != sys::errc::no_message_available) {
	ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
			   << ": trim failed: " << e.what() << dendl;
	throw;
      }
    }
  }
  // 提供队列定义的全片裁剪终点。
  std::string_view max_marker() const override {
    // 用静态存储保证返回的字符串视图持续有效。
    static const auto max_mark = fifo::FIFO::max_marker();
    return std::string_view(max_mark);
  }
  // 依次依据各分片列举结果判定是否有旧记录。
  asio::awaitable<bool> is_empty(const DoutPrefixProvider *dpp) override {
    // 此处传入零长度缓冲区，底层按剩余容量循环时不会读取条目。
    std::vector<fifo::entry> entrystore;
    // 从每片起点调用列举，未向缓冲区增加容量。
    for (auto shard = 0u; shard < fifos.size(); ++shard) {
      auto [lentries, outmark] =
	co_await fifos[shard].list(dpp, {}, entrystore);
      // 只有返回了实际条目才会阻止本代被判空。
      if (!lentries.empty()) {
	co_return false;
      }
    }
    co_return true;
  }
};

// 从驱动取得存储客户端与事件循环，窗口缓存大小由配置限定。
RGWDataChangesLog::RGWDataChangesLog(rgw::sal::RadosStore* driver)
  : cct(driver->ctx()), rados(driver->get_neorados()),
    executor(driver->get_io_context().get_executor()),
    num_shards(cct->_conf->rgw_data_log_num_shards),
    prefix(get_prefix()),
    changes(cct->_conf->rgw_data_log_changes_size) {}

RGWDataChangesLog::RGWDataChangesLog(CephContext *cct, bool log_data,
                                     neorados::RADOS rados,
                                     std::optional<int> num_shards,
                                     std::optional<uint64_t> sem_max_keys)
  : cct(cct), rados(rados), log_data(log_data), executor(rados.get_executor()), 
      num_shards(num_shards ? *num_shards :
		 cct->_conf->rgw_data_log_num_shards),
      prefix(get_prefix()), changes(cct->_conf->rgw_data_log_changes_size),
      sem_max_keys(sem_max_keys ? *sem_max_keys : ss::max_keys) {}


// 按代元数据逐项建立可按代号查找的后端。
void DataLogBackends::handle_init(entries_t e) {
  // 在同一临界区内填表，避免读者看到构造中的表项。
  std::unique_lock l(m);
  // 每代独立选择存储格式，旧代与当前代可以不同。
  for (const auto& [gen_id, gen] : e) {
    // 已标记裁剪的代只报告异常情况，仍继续走插入逻辑。
    if (gen.pruned) {
      lderr(datalog.cct)
	<< __PRETTY_FUNCTION__ << ":" << __LINE__
	<< ": ERROR: given empty generation: gen_id=" << gen_id << dendl;
    }
    // 重复代号会记录错误，后续插入不会覆盖已有映射。
    if (count(gen_id) != 0) {
      lderr(datalog.cct)
	<< __PRETTY_FUNCTION__ << ":" << __LINE__
	<< ": ERROR: generation already exists: gen_id=" << gen_id << dendl;
    }
    try {
      // 依照持久化类型选择实现，避免按当前默认格式误读旧代。
      switch (gen.type) {
      case log_type::omap:
	// 将本代所有分片交给对象类日志后端。
	emplace(gen_id,
		boost::intrusive_ptr<RGWDataChangesBE>(
		  new RGWDataChangesOmap(rados, loc, datalog, gen_id, shards)));
	break;
      case log_type::fifo:
	// 为队列格式建立按需初始化的分片入口。
	emplace(gen_id,
		boost::intrusive_ptr<RGWDataChangesBE>(
		  new RGWDataChangesFIFO(rados, loc, datalog, gen_id, shards)));
	break;
      // 未知格式无法解释已有记录，以故障错误中断初始化。
      default:
	lderr(datalog.cct)
	  << __PRETTY_FUNCTION__ << ":" << __LINE__
	  << ": IMPOSSIBLE: invalid log type: gen_id=" << gen_id
	  << ", type" << gen.type << dendl;
	throw sys::system_error{EFAULT, sys::generic_category()};
      }
    } catch (const sys::system_error& err) {
      lderr(datalog.cct)
	  << __PRETTY_FUNCTION__ << ":" << __LINE__
	  << ": error setting up backend: gen_id=" << gen_id
	  << ", err=" << err.what() << dendl;
      // 保留原异常让启动或代更新调用者获知失败。
      throw;
    }
  }
}

// 新代到达时沿用同一套格式分派和引用管理。
void DataLogBackends::handle_new_gens(entries_t e) {
  handle_init(std::move(e));
}

// 接受代管理器给出的回收边界并更新内存后端表。
void DataLogBackends::handle_empty_to(uint64_t new_tail) {
  // 在删除区间确定前锁住代号表，避免与新代插入交错。
  std::unique_lock l(m);
  auto i = cbegin();
  // 按当前比较方向，最老代号小于给定边界时直接返回。
  if (i->first < new_tail) {
    return;
  }
  // 到达此处才检查边界，禁止删除当前写入代。
  if (new_tail >= (cend() - 1)->first) {
    lderr(datalog.cct)
      << __PRETTY_FUNCTION__ << ":" << __LINE__
      << ": ERROR: attempt to trim head: new_tail=" << new_tail << dendl;
    throw sys::system_error(EFAULT, sys::system_category());
  }
  // 删除至包含给定代号的区间，外部强引用仍可持有实例。
  erase(i, upper_bound(new_tail));
}


// 把区域服务的同步启动调用接到异步初始化流程。
int RGWDataChangesLog::start(const DoutPrefixProvider *dpp,
			     const RGWZone* zone,
			     const RGWZoneParams& zoneparams,
			     bool background_tasks) noexcept
{
  // 先保存区域记录开关，后续启动和写入均据此决定是否工作。
  log_data = zone->log_data;
  try {
    // Blocking in startup code, not ideal, but won't hurt anything.
    // 在事件循环执行初始化并阻塞等待，三个后台任务沿用同一开关。
    asio::co_spawn(executor,
		   start(dpp, zoneparams.log_pool,
			 background_tasks, background_tasks,
			 background_tasks),
		   async::use_blocked);
  } catch (const sys::system_error& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		       << ": Failed to start datalog: " << e.what()
		       << dendl;
    // 保留系统错误对应的返回码供服务启动方判断。
    return ceph::from_error_code(e.code());
  } catch (const std::exception& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		       << ": Failed to start datalog: " << e.what()
		       << dendl;
    // 将其他标准异常折算为网关错误码，避免越过无异常接口。
    return ceph::from_exception(std::current_exception());
  }
  return 0;
}

// 准备日志池与代管理器，再按开关启动各后台任务。
asio::awaitable<void>
RGWDataChangesLog::start(const DoutPrefixProvider *dpp,
			 const rgw_pool& log_pool,
			 bool recovery,
			 bool watch,
			 bool renew)
{
  // 打开运行标志，供写入和监听循环检查。
  down_flag = false;
  // 此值表示请求了后台任务，不能推断每个任务都已启动。
  ran_background = (recovery || watch || renew);

  try {
    // 以允许创建的方式初始化日志池上下文，后续操作共用该位置。
    loc = co_await rgw::init_iocontext(dpp, *rados, log_pool,
				       rgw::create, asio::use_awaitable);
  } catch (const std::exception& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		       << ": Failed to initialized ioctx: " << e.what()
		       << ", pool=" << log_pool << dendl;
    // 无法打开日志池时中止，避免用无效位置构造后端。
    throw;
  }

  try {
    // 读取或建立代元数据，初始化时传入队列作为默认格式。
    bes = co_await logback_generations::init<DataLogBackends>(
      dpp, *rados, metadata_log_oid(), loc,
      // 将代号和分片号到对象名的映射交给代管理器。
      [this](uint64_t gen_id, int shard) {
	return get_oid(gen_id, shard);
      }, num_shards, log_type::fifo, *this);
  } catch (const std::exception& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		       << ": Error initializing backends: " << e.what()
		       << dendl;
    // 代信息初始化失败时不再启动任何后台协程。
    throw;
  }

  // 禁止记录的区域仍保留已初始化的后端供读取。
  if (!log_data) {
    co_return;
  }

  // 允许续写时保存任务完成状态，供阻塞关闭等待。
  if (renew) {
    renew_future = asio::co_spawn(
      renew_strand,
      renew_run(),
      // 取消信号和完成处理使用续写任务自己的串行执行器。
      asio::bind_cancellation_slot(renew_signal.slot(),
				   asio::bind_executor(renew_strand,
						       asio::use_future)));
  }
  // 启用监听时启动过程必须等首次注册返回。
  if (watch) {
    // Establish watch here so we won't be 'started up' until we're watching.
    // 所有分片共用第零片信号量对象收发工作集查询。
    const auto oid = get_sem_set_oid(0);
    // 注册成功之后才有可用于等待通知的句柄。
    auto established = co_await establish_watch(dpp, oid);
    // 初始监听失败向启动方报告未连接，此前可能已派发续写。
    if (!established) {
      throw sys::system_error{ENOTCONN, sys::generic_category(),
			      "Unable to establish recovery watch!"};
    }
    // 将后续接收任务交给监听执行器并保留完成状态。
    watch_future = asio::co_spawn(
      watch_strand,
      watch_loop(),
      asio::bind_cancellation_slot(watch_signal.slot(),
				   asio::bind_executor(watch_strand,
						       asio::use_future)));
  }
  // 恢复可与正常写入重叠，启动方不等所有分片扫描结束。
  if (recovery) {
    // Recovery can run concurrent with normal operation, so we don't
    // have to block startup while we do all that I/O.
    // 保存恢复任务的完成状态，并为关闭路径绑定取消槽。
    recovery_future = asio::co_spawn(
      recovery_strand,
      recover(dpp),
      asio::bind_cancellation_slot(recovery_signal.slot(),
				   asio::bind_executor(recovery_strand,
						       asio::use_future)));
  }
  co_return;
}

// 尝试建立信号量恢复监听，返回值反映是否取得有效句柄。
asio::awaitable<bool>
RGWDataChangesLog::establish_watch(const DoutPrefixProvider* dpp,
				   std::string_view oid) {
  // 按每个日志分片一百二十八个通知名额设置队列深度。
  const auto queue_depth = num_shards * 128;
  try {
    // 非排他创建允许其他网关已建立同一监听对象。
    co_await rados->execute(oid, loc, neorados::WriteOp{}.create(false),
			    asio::use_awaitable);
    // 注册完成后保存句柄，后续收取和确认通知都需要它。
    watchcookie = co_await rados->watch(oid, loc, asio::use_awaitable,
					std::nullopt, queue_depth);
  } catch (const std::exception& e) {
    ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__
		       << ": Unable to start watch! Error: "
		       << e.what() << dendl;
    // 创建或监听失败都清零句柄，使前台改为直接写日志。
    watchcookie = 0;
  }

  // 没有有效监听时无法响应占用查询，先尝试排出本地工作集。
  if (watchcookie == 0) {
    // Dump our current working set.
    // 复用批量续写流程，扣减异常仍可能传给调用方。
    co_await renew_entries(dpp);
  }

  // 启动方与重连循环分别决定失败后退出还是重试。
  co_return watchcookie != 0;
}

// 网关间探询一页信号量键的本地占用情况。
struct recovery_check {
  // 指明实际查询的日志分片，与接收通知的第零片对象分开。
  int64_t shard = 0;
  // 键顺序是各接收方回复计数的共同下标。
  std::vector<std::string> keys;

  // 接收端先构造空请求，再解码通知载荷。
  recovery_check() = default;

  // 发起方可直接移交已收集的整页键。
  recovery_check(uint64_t shard, std::vector<std::string> keys)
    : shard(shard), keys(std::move(keys)) {}

  // 先写目标分片，再写有序键序列。
  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(shard, bl);
    encode(keys, bl);
    ENCODE_FINISH(bl);
  }

  // 按发送顺序还原分片号和回复下标对应的键。
  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(shard, bl);
    decode(keys, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(recovery_check);


// 监听者按原请求顺序返回本机仍在承担的计数。
struct recovery_reply {
  // 同一键可同时处于当前周期和待扣减集合，故使用计数。
  std::vector<unsigned> reply_set;

  // 恢复端为每个回复单独构造接收对象。
  recovery_reply() = default;

  // 允许将准备好的整组计数移交给回复对象。
  recovery_reply(std::vector<unsigned> reply_set)
    : reply_set(std::move(reply_set)) {}

  // 只发送按位置对应的次数，省去重复传输长键。
  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(reply_set, bl);
    ENCODE_FINISH(bl);
  }

  // 先取得计数数组，发起方还要核对数组长度。
  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(reply_set, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(recovery_reply);

// 消费一次恢复探询，返回当前网关尚未释放的工作份额。
asio::awaitable<void>
RGWDataChangesLog::process_notification(const DoutPrefixProvider* dpp,
					std::string_view oid) {
  // 等待当前监听上的下一条消息，接收错误交给外层循环。
  auto notification = co_await rados->next_notification(watchcookie,
							asio::use_awaitable);
  recovery_check rc;
  // Don't send a reply if we get a bogus notification, we don't
  // want recovery to delete semaphores improperly.
  try {
    // 成功解析整份请求后才允许生成确认。
    decode(rc, notification.bl);
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 2) << "Got malformed notification: " << e.what() << dendl;
    // 畸形通知不回复，避免被发起方误解为零占用。
    co_return;
  }
  // 此处只检查分片号上界，后续下标访问还依赖发送方提供非负编号。
  if (rc.shard >= num_shards) {
    ldpp_dout(dpp, 2) << "Got unknown shard " << rc.shard << dendl;
    co_return;
  }
  recovery_reply reply;
  // 每个请求键预留一个从零开始的计数槽。
  reply.reply_set.resize(rc.keys.size(), 0);
  // 与登记和续写移交共用锁，使两组占用来自同一快照。
  std::unique_lock l(lock);
  // 按原次序逐键检查，回复不再携带键名。
  for (auto i = 0u; i < rc.keys.size(); ++i) {
    const auto& key = rc.keys[i];
    try {
      // 先反解桶分片和代号，统计尚未交给批量发送的份额。
      if (cur_cycle.contains(BucketGen{key})) {
	++reply.reply_set[i];
      }
    } catch (const std::exception&) {
      ldpp_dout(dpp, 2) << "Got invalid BucketGen key: " << key << dendl;
      // 任一键无效都放弃整份回复，作用域退出时释放工作集锁。
      co_return;
    }
    // 已移交但还未扣减的份额另计，可与新周期的同键并存。
    if (semaphores[rc.shard].contains(key)) {
      ++reply.reply_set[i];
    }
  }
  // 取完快照即解锁，编码和网络等待不阻塞新变更登记。
  l.unlock();
  buffer::list replybl;
  // 把位置对应的计数组装为确认载荷。
  encode(reply, replybl);
  try {
    // 使用原通知编号和本机监听句柄，让恢复方关联本次应答。
    co_await rados->notify_ack(oid, loc, notification.notify_id, watchcookie,
			       std::move(replybl), asio::use_awaitable);
  } catch (const std::exception& e) {
    // 确认失败不在监听端重发，恢复方需检查缺失应答。
    ldpp_dout(dpp, 10) << __PRETTY_FUNCTION__
		       << ": Failed ack. Whatever server is in "
		       << "recovery won't decrement semaphores: "
		       << e.what() << dendl;
  }
}

// 循环答复恢复探询，并在监听异常时尝试重建。
asio::awaitable<void>
RGWDataChangesLog::watch_loop()
{
  const DoutPrefix dp(cct, dout_subsys, "rgw data changes log: ");
  // 与启动和恢复广播使用同一个固定对象。
  const auto oid = get_sem_set_oid(0);
  bool need_rewatch = false;

  // 每次取下一条消息前检查关闭标志。
  while (!going_down()) {
    try {
      // 一次处理包括取消息、核对本机占用和发送确认。
      co_await process_notification(&dp, oid);
    } catch (const sys::system_error& e) {
      // 队列溢出时跳过本次接收，不为遗漏的请求补造确认。
      if (e.code() == neorados::errc::notification_overflow) {
	ldpp_dout(&dp, 10) << __PRETTY_FUNCTION__
			   << ": Notification overflow. Whatever server is in "
			   << "recovery won't decrement semaphores." << dendl;
	continue;
      }
      // 关闭或取消时退出，避免停机期间重新注册。
      if (going_down() || e.code() == asio::error::operation_aborted){
	need_rewatch = false;
	break;
      } else {
	// 其他系统错误转入重连流程。
	need_rewatch = true;
      }
    }
    // 此标志在重连成功后没有复位，后续正常处理也可能再进入此分支。
    if (need_rewatch) {
      try {
	// 仅有旧句柄时才需要尝试注销。
	if (watchcookie) {
	  auto wc = watchcookie;
	  // 等待注销前先清空公开句柄，让新写入绕过窗口。
	  watchcookie = 0;
	  // 旧监听可能已失效，注销异常不阻止再次注册。
	  co_await rados->unwatch(wc, loc, asio::use_awaitable);
	}
      } catch (const std::exception& e) {
	// Watch may not exist, don't care.
      }
      bool rewatched = false;
      ldpp_dout(&dp, 10) << __PRETTY_FUNCTION__
			 << ": Trying to re-establish watch" << dendl;

      // 首次重连立即尝试，注册失败会触发续写处理。
      rewatched = co_await establish_watch(&dp, oid);
      // 尚未建立监听时按固定间隔重试。
      while (!rewatched) {
	// 用单调定时器等待五百毫秒，避免持续发起注册请求。
	boost::asio::steady_timer t(co_await asio::this_coro::executor, 500ms);
	co_await t.async_wait(asio::use_awaitable);
	ldpp_dout(&dp, 10) << __PRETTY_FUNCTION__
			   << ": Trying to re-establish watch" << dendl;
	// 每次都重新创建或打开监听对象再注册。
	rewatched = co_await establish_watch(&dp, oid);
      }
    }
  }
}

// 把桶分片路由到数据日志分片，供写入和续写共用。
int RGWDataChangesLog::choose_oid(const rgw_bucket_shard& bs) {
  const auto& name = bs.bucket.name;
  // 未分片的负编号和第零片均不增加偏移。
  auto shard_shift = (bs.shard_id > 0 ? bs.shard_id : 0);
  // 桶名散列加上分片偏移后对数据日志分片总数取模。
  auto r = (ceph_str_hash_linux(name.data(), name.size()) +
	    shard_shift) % num_shards;
  return static_cast<int>(r);
}

// 将窗口内合并的变更按数据日志分片批量追加。
asio::awaitable<void>
RGWDataChangesLog::renew_entries(const DoutPrefixProvider* dpp)
{
  // 关闭数据记录时无需接管或扣减工作集。
  if (!log_data) {
    co_return;
  }

  /* we can't keep the bucket name as part of the datalog entry, and
   * we need it later, so we keep two lists under the map */
  // 每片并排保留窗口更新需要的桶身份和后端需要的编码批次。
  bc::flat_map<int, std::pair<std::vector<BucketGen>,
			      RGWDataChangesBE::entries>> m;

  // 锁住工作集，避免恢复探询在两组集合交接中间漏计。
  std::unique_lock l(lock);
  decltype(cur_cycle) entries;
  // 取走本轮键，后到的变更可在下一轮再次登记。
  entries.swap(cur_cycle);
  // 逐键标入对应分片的待扣减集合，直到远端扣减完成。
  for (const auto& [bs, gen] : entries) {
    unsigned index = choose_oid(bs);
    // 信号量键包含代号，与前台增加计数时的表示一致。
    semaphores[index].insert(BucketGen{bs, gen}.get_key());
  }
  // 交接完成后再放锁，编码和追加期间仍能答复占用查询。
  l.unlock();

  // 整轮变更共用一次实时时钟采样。
  auto ut = real_clock::now();
  // 持有同一写入代，防止准备和提交使用不同格式。
  auto be = bes->head();

  // 每个去重后的桶分片和代号只生成一条续写记录。
  for (const auto& [bs, gen] : entries) {
    // 按前台相同的规则选取批次所属日志分片。
    auto index = choose_oid(bs);

    rgw_data_change change;
    buffer::list bl;
    change.entity_type = ENTITY_TYPE_BUCKET;
    // 载荷分别保存桶分片键和桶日志代号。
    change.key = bs.get_key();
    change.timestamp = ut;
    change.gen = gen;
    // 将变更按版本化格式编码后交给当前后端。
    encode(change, bl);

    // 另存原身份，提交后可直接查找对应窗口。
    m[index].first.push_back({bs, gen});
    // 由当前代决定使用对象类条目还是队列缓冲区。
    be->prepare(ut, change.key, std::move(bl), m[index].second);
  }

  auto push_failed = false;
  // 逐片等待提交，某片失败也继续尝试其他分片。
  for (auto& [index, p] : m) {
    auto& [buckets, entries] = p;

    // 每个分片在提交前独立记录窗口起点。
    auto now = real_clock::now();
    // Failure on push isn't fatal.
    try {
      // 将整批载荷交给已选定的后端。
      co_await be->push(dpp, index, std::move(entries));
    } catch (const std::exception& e) {
      // 任一片出错就记下整轮不可扣减，已成功的分片不回滚。
      push_failed = true;
      ldpp_dout(dpp, 5) << "RGWDataChangesLog::renew_entries(): Backend push failed "
			<< "with exception: " << e.what() << dendl;
    }

    // 即使追加抛出已捕获的异常，也从本片提交前的时刻计算到期时间。
    auto expiration = now;
    expiration += ceph::make_timespan(cct->_conf->rgw_data_log_window);
    // 同一批次内的所有桶分片使用相同的窗口截止时间。
    for (auto& [bs, gen] : buckets) {
      // 按桶分片和布局代更新各自的共享状态。
      update_renewed(bs, gen, expiration);
    }
  }
  // 失败时跳过整轮扣减，已取走的键不会在这里放回当前周期。
  if (push_failed) {
    co_return;
  }

  // If we didn't error in pushing, we can now decrement the semaphores
  // 重新锁住工作集，准备消费各片待扣减键。
  l.lock();
  // 遍历全部分片，范围包括先前遗留的待扣减键。
  for (auto index = 0u; index < unsigned(num_shards); ++index) {
    using neorados::WriteOp;
    auto& keys = semaphores[index];
    // 一个分片的键可能超过单次对象类操作的上限。
    while (!keys.empty()) {
      bc::flat_set<std::string> batch;
      // Can't use a move iterator here, since the keys have to stay
      // until they're safely on the OSD to avoid the risk of
      // double-decrement from recovery.
      // 本批最多取对象类允许的键数。
      auto to_copy = std::min<uint64_t>(sem_max_keys, keys.size());
      // 复制有序前缀，等待期间本地原键仍能被探询命中。
      std::copy_n(keys.begin(), to_copy,
		  std::inserter(batch, batch.end()));
      // 普通续写按键各请求减一，不附加恢复使用的保护期。
      auto op = WriteOp{}.exec(ss::decrement(std::move(batch)));
      // 释放工作集锁再等待存储，允许监听协程读取在途集合。
      l.unlock();
      // 扣减若抛错则不会执行下面的本地删除。
      co_await rados->execute(get_sem_set_oid(index), loc, std::move(op),
			      asio::use_awaitable);
      // 等待返回后重新取锁，再从集合起点计算删除范围。
      l.lock();
      auto iter = keys.cbegin();
      // 这里按先前复制的数量定位前缀，依赖等待期间前缀未被改变。
      std::advance(iter, to_copy);
      // 远端操作完成后才移除本地占用，新周期集合不受影响。
      keys.erase(keys.cbegin(), iter);
    }
  }
  co_return;
}

// 在调用者持有全局锁时取得桶分片及代号对应的发送状态。
auto RGWDataChangesLog::_get_change(const rgw_bucket_shard& bs,
				    uint64_t gen)
  -> ChangeStatusPtr
{
  ChangeStatusPtr status;
  // 未命中时在同一临界区创建并发布状态，避免并发创建两个发送者。
  if (!changes.find({bs, gen}, status)) {
    // 条件变量的唤醒工作使用存储客户端执行器。
    status = std::make_shared<ChangeStatus>(rados->get_executor());
    changes.add({bs, gen}, status);
  }
  // 返回共享引用，后续缓存淘汰不影响当前持有者。
  return status;
}

// 为本轮续写登记一个桶分片及其日志代号。
bool RGWDataChangesLog::register_renew(BucketGen bg)
{
  // 与批量取走当前周期和恢复查询互斥。
  std::scoped_lock l{lock};
  // 只有插入新键的请求负责增加远端信号量。
  return cur_cycle.insert(bg).second;
}

// 把本批次计算的到期时刻写回单键窗口。
void RGWDataChangesLog::update_renewed(const rgw_bucket_shard& bs,
				       uint64_t gen,
				       real_time expiration)
{
  // 在缓存锁下取得当前映射的共享状态。
  std::unique_lock l{lock};
  auto status = _get_change(bs, gen);
  // 持有引用后先放缓存锁，再等待单键锁。
  l.unlock();

  ldout(cct, 20) << "RGWDataChangesLog::update_renewed() bucket_name="
		 << bs.bucket.name << " shard_id=" << bs.shard_id
		 << " expiration=" << expiration << dendl;

  // 与前台的到期判断及发送收尾串行修改同一截止时间。
  std::unique_lock sl(status->lock);
  status->cur_expiration = expiration;
}

// 对外提供与实际追加一致的分片计算。
int RGWDataChangesLog::get_log_shard_id(rgw_bucket& bucket, int shard_id) {
  rgw_bucket_shard bs(bucket, shard_id);
  return choose_oid(bs);
}

// 在生成任何变更提示之前应用桶导出策略。
bool RGWDataChangesLog::filter_bucket(const DoutPrefixProvider *dpp,
				      const rgw_bucket& bucket,
				      asio::yield_context y) const
{
  // 尚未注册策略回调时默认放行。
  if (!bucket_filter) {
    return true;
  }

  // 转交挂起上下文，允许桶控制器查询导出策略。
  return bucket_filter(bucket, y, dpp);
}

// 第零代沿用旧对象名，后续代显式加入代号以隔离不同格式。
std::string RGWDataChangesLog::get_oid(uint64_t gen_id, int i) const {
  return (gen_id > 0 ?
	  fmt::format("{}@G{}.{}", prefix, gen_id, i) :
	  fmt::format("{}.{}", prefix, i));
}

// 信号量按数据日志分片独立存储，不随后端换代改名。
std::string RGWDataChangesLog::get_sem_set_oid(int i) const {
  return fmt::format("_sem_set{}.{}", prefix, i);
}

// 将可等待接口桥接到复用窗口逻辑的有栈协程。
asio::awaitable<void>
RGWDataChangesLog::add_entry(const DoutPrefixProvider* dpp,
			     const RGWBucketInfo& bucket_info,
			     const rgw::bucket_log_layout_generation& gen,
			     int shard_id)
{
  // 在当前执行器派发并等待完成，引用捕获的桶信息和布局须保持有效。
  co_await asio::spawn(
    co_await asio::this_coro::executor,
    [this, dpp, &bucket_info, &gen, shard_id](asio::yield_context y) {
      // 由内层执行实际登记，未捕获的异常经等待点返回。
      return add_entry(dpp, bucket_info, gen, shard_id, y);
    }, asio::use_awaitable);
  co_return;
}


// 根据区域、桶策略、监听状态和发送窗口决定本次变更如何记录。
void RGWDataChangesLog::add_entry(const DoutPrefixProvider* dpp,
				  const RGWBucketInfo& bucket_info,
				  const rgw::bucket_log_layout_generation& gen,
				  int shard_id, asio::yield_context y)
{
  // 区域未启用数据日志或服务正在关闭时直接跳过。
  if (!log_data || down_flag) {
    return;
  }

  auto& bucket = bucket_info.bucket;

  // 桶不向外导出数据时，观察者和日志后端都不会收到本次变更。
  if (!filter_bucket(dpp, bucket, y)) {
    return;
  }

  // 观察者可选，桶裁剪跟踪发生在实际日志写入之前。
  if (observer) {
    // 上报桶身份，尚未拆成数据日志分片通知。
    observer->on_bucket_changed(bucket.get_key());
  }

  // 用调用者选定的桶日志分片构造同步端可解析的键。
  rgw_bucket_shard bs(bucket, shard_id);

  // 由桶分片确定日志对象和信号量共用的下标。
  int index = choose_oid(bs);
  // 缺少有效监听时无法回答恢复探询，绕过窗口直接追加。
  if (!(watchcookie && rados->check_watch(watchcookie))) {
    auto now = real_clock::now();
    ldpp_dout(dpp, 2) << "RGWDataChangesLog::add_entry(): "
		      << "Bypassing window optimization and pushing directly: "
		      << "bucket.name=" << bucket.name
		      << " shard_id=" << shard_id << " now="
		      << now << " cur_expiration=" << dendl;

    buffer::list bl;
    rgw_data_change change;
    // 直接写入也携带完整桶分片键、当前时间和桶日志布局代号。
    change.entity_type = ENTITY_TYPE_BUCKET;
    change.key = bs.get_key();
    change.timestamp = now;
    change.gen = gen.gen;
    // 将变更编码成两种后端均可保存的载荷。
    encode(change, bl);

    // 固定本次追加使用的写入代。
    auto be = bes->head();
    // Failure on push is fatal if we're bypassing semaphores.
    // 此路径未登记信号量，追加异常直接传出，成功后也不进入通知集合。
    be->push(dpp, index, now, change.key, std::move(bl), y);
    return;
  }

  // 监听可用时先登记站点通知，后续即使合并写入也能唤醒对端。
  mark_modified(index, bs, gen.gen);

  // 在缓存锁内查找或创建同键状态。
  std::unique_lock l(lock);

  // 窗口按桶分片和桶日志代号隔离。
  auto status = _get_change(bs, gen.gen);
  // 带着共享引用释放缓存锁，避免单键等待阻塞其他桶。
  l.unlock();

  auto now = real_clock::now();

  // 串行判断该键的窗口和发送资格，批量续写也用这把锁更新到期时间。
  std::unique_lock sl(status->lock);

  ldpp_dout(dpp, 20) << "RGWDataChangesLog::add_entry() bucket.name=" << bucket.name
		     << " shard_id=" << shard_id << " now=" << now
		     << " cur_expiration=" << status->cur_expiration << dendl;


  // 只有严格早于截止时刻才走合并路径，到期瞬间重新竞争发送。
  if (now < status->cur_expiration) {
    /* no need to send, recently completed */
    // 先放单键锁，再进入需要工作集锁的登记路径。
    sl.unlock();
    auto bg = BucketGen{bs, gen.gen};
    // 用含代号的持久化键关联后续恢复和扣减。
    auto key = bg.get_key();
    // 登记结果决定是否由本次请求增加远端计数。
    auto need_sem_set = register_renew(std::move(bg));
    // 同一周期重复命中只复用已有登记，不重复增加计数。
    if (need_sem_set) {
      using neorados::WriteOp;
      // 等待对象类增量操作，失败向外传播且这里没有撤销本地登记。
      rados->execute(get_sem_set_oid(index), loc,
		     WriteOp{}.exec(ss::increment(std::move(key))), y);
    }
    return;
  }

  // 窗口外已有发送者时，后到请求共享这次发送的收尾通知。
  if (status->pending) {
    // 排入等待队列后释放单键锁，恢复处理会先重新取得该锁。
    status->cond.async_wait(sl, y);
    // 被唤醒后直接返回，不复查发送结果或另行追加。
    sl.unlock();
    return;
  }

  // 在同一临界区通知已有等待者并标记本次发送在途。
  status->cond.notify(sl);
  status->pending = true;

  ceph::real_time expiration;
  // 保存起点，后端等待时间也计入窗口。
  status->cur_sent = now;

  // 此处计算的是本次发送预计到期时间，实际状态在收尾时更新。
  expiration = now;
  expiration += ceph::make_timespan(cct->_conf->rgw_data_log_window);

  // 放锁后其他同键请求可以看到在途标志并挂起。
  sl.unlock();

  buffer::list bl;
  rgw_data_change change;
  // 载荷中保存桶日志布局代号，日志后端的代号由下层管理。
  change.entity_type = ENTITY_TYPE_BUCKET;
  change.key = bs.get_key();
  change.timestamp = now;
  change.gen = gen.gen;
  // 在发送前把完整提示编码为独立缓冲区。
  encode(change, bl);

  ldpp_dout(dpp, 20) << "RGWDataChangesLog::add_entry() sending update with now=" << now << " cur_expiration=" << expiration << dendl;

  // 持有本次选定的后端直到单条追加返回。
  auto be = bes->head();
  // Failure on push isn't fatal.
  try {
    // 交出编码载荷，使用请求协程等待写入结果。
    be->push(dpp, index, now, change.key, std::move(bl), y);
  } catch (const std::exception& e) {
    // 与无监听直写不同，这里记录异常后仍进入窗口更新和唤醒流程。
    ldpp_dout(dpp, 5) << "RGWDataChangesLog::add_entry(): Backend push failed "
		      << "with exception: " << e.what() << dendl;
  }


  now = real_clock::now();

  // 重新持有单键锁，一起发布发送结束与新的截止时间。
  sl.lock();

  // 清除发送者标志后仍持锁，等待者尚不能读取半更新的状态。
  status->pending = false;
  /* time of when operation started, not completed */
  // 使用发送起点加配置的窗口秒数，慢写完成时窗口可能已经过期。
  status->cur_expiration = status->cur_sent;
  status->cur_expiration += make_timespan(cct->_conf->rgw_data_log_window);
  // 通知只表示在途处理已结束，不携带追加成功与否。
  status->cond.notify(sl);
  // 释放单键锁后，已投递的等待者才可重新持锁返回。
  sl.unlock();

  return;
}

// 为使用可选挂起上下文的调用者提供错误码接口。
int RGWDataChangesLog::add_entry(const DoutPrefixProvider* dpp,
				 const RGWBucketInfo& bucket_info,
				 const rgw::bucket_log_layout_generation& gen,
				 int shard_id, optional_yield y) noexcept
{
  try {
    // 已有请求协程时直接复用其挂起上下文。
    if (y) {
      add_entry(dpp, bucket_info, gen, shard_id, y.get_yield_context());
    } else {
      // 没有挂起上下文时检查阻塞调用环境。
      maybe_warn_about_blocking(dpp);
      // 启动有栈协程并同步等待，引用捕获不会脱离本次调用。
      asio::spawn(rados->get_executor(),
		  [this, dpp, &bucket_info, &gen,
		   &shard_id](asio::yield_context y) {
		    add_entry(dpp, bucket_info, gen, shard_id, y);
		  }, async::use_blocked);
    }
  } catch (const std::exception&) {
    // 仅转换内层未自行吸收的异常，包括信号量增加失败。
    return ceph::from_exception(std::current_exception());
  }
  // 返回零也可能是策略跳过、合并登记或等待其他发送者结束。
  return 0;
}

// 在一个数据日志分片内按后端代号解释续读标记。
asio::awaitable<std::tuple<std::span<rgw_data_change_log_entry>,
			   std::string>>
DataLogBackends::list(const DoutPrefixProvider *dpp, int shard,
		      std::span<rgw_data_change_log_entry> entries,
		      std::string marker)
{
  // 断言仅核对上界，调用者还需保证分片号非负。
  assert(shard < shards);
  // 将复合标记拆为后端代号和该代能识别的原始位置。
  const auto [start_id, // Starting generation
	      start_cursor // Cursor to be used when listing the
			   // starting generation
    ] = cursorgen(marker);
  auto gen_id = start_id; // Current generation being listed
  // Cursor with prepended generation, returned to caller
  std::string out_cursor;
  // Span to return to caller
  auto entries_out = entries;
  // Iterator (for inserting stuff into span)
  auto out = entries_out.begin();
  // Allocated storage for raw listings from backend
  // 临时数组承接各代原始记录，转换标记后再移入调用方空间。
  std::vector<rgw_data_change_log_entry> gentries{entries.size()};
  // 输出区间仍有空位时才尝试定位下一代。
  while (out < entries_out.end()) {
    // 每轮重新加锁查表，不让容器迭代器跨越异步等待。
    std::unique_lock l(m);
    // 起始代已被移除时从不小于它的首个现存代开始。
    auto i = lower_bound(gen_id);
    // 没有符合条件的后端时结束，保留此前形成的输出游标。
    if (i == end())
      break;
    // 复制强引用后解锁，允许并发加入新代或移除表项。
    auto be = i->second;
    l.unlock();
    // 后续编码使用实际找到的代号，避免沿用已被裁掉的代号。
    gen_id = be->gen_id;
    // 只将输出区间剩余容量提供给本次读取。
    auto inspan = std::span{gentries}.first(entries_out.end() - out);
    // Since later generations continue listings from the
    // first, start them at the beginning.
    // 片内位置仅对起始代有效，切换后端时从头读。
    auto incursor = gen_id == start_id ? start_cursor : std::string{};
    // 等待该代分片返回有效记录和原始续读标记。
    auto [raw_entries, raw_cursor]
      = co_await be->list(dpp, shard, inspan, incursor);
    // 将记录移动到输出区间，并将写入位置推进到本批之后。
    out = std::transform(std::make_move_iterator(raw_entries.begin()),
			 std::make_move_iterator(raw_entries.end()),
			 out, [gen_id](rgw_data_change_log_entry e) {
			   // 对每条记录的标记补上后端代号，第零代保留旧格式。
			   e.log_id = gencursor(gen_id, e.log_id);
			   return e;
			 });
    // 非空续读位置也按同一规则封装，供调用者下次拆解。
    if (!raw_cursor.empty()) {
      out_cursor = gencursor(gen_id, raw_cursor);
    } else {
      // 原始游标为空时清空返回位置并立即退出，即使还有容量也不切代。
      out_cursor.clear();
      break;
    }
    // 只有原始游标非空并且仍有空位时才会继续尝试更高代。
    ++gen_id;
  }
  // 依据实际写入数量截取有效范围，底层存储仍由调用者持有。
  entries_out = entries_out.first(out - entries_out.begin());
  co_return std::make_tuple(entries_out, std::move(out_cursor));
}

// 按单分片接口返回拥有记录的页面、续读位置及截断状态。
asio::awaitable<std::tuple<std::vector<rgw_data_change_log_entry>,
			   std::string, bool>>
RGWDataChangesLog::list_entries(const DoutPrefixProvider* dpp, int shard,
				int max_entries, std::string marker)
{
  // 分片号达到配置上限时拒绝访问后端数组。
  if (shard >= num_shards) [[unlikely]] {
    throw sys::system_error{
      EINVAL, sys::generic_category(),
      fmt::format("{} is not a valid shard. Valid shards are integers in [0, {})",
		  shard, num_shards)};
  }
  // 非正条数直接返回空页和未截断状态。
  if (max_entries <= 0) {
    co_return std::make_tuple(std::vector<rgw_data_change_log_entry>{},
			      std::string{}, false);
  }
  // 为后端输出分配足够的可写条目。
  std::vector<rgw_data_change_log_entry> entries(max_entries);
  entries.resize(max_entries);
  // 让代管理器解析起始位置并填充当前页。
  auto [spanentries, outmark] = co_await bes->list(dpp, shard, entries, marker);
  // 去掉预留但未被后端写入的尾部元素。
  entries.resize(spanentries.size());
  // 以续读标记是否为空判断截断，不能仅比较页长。
  bool truncated = !outmark.empty();
  co_return std::make_tuple(std::move(entries), std::move(outmark), truncated);
}

// 用同一页容量顺序容纳多个数据日志分片的记录。
asio::awaitable<std::tuple<std::vector<rgw_data_change_log_entry>,
			   RGWDataChangesLogMarker, bool>>
RGWDataChangesLog::list_entries(const DoutPrefixProvider *dpp,
				int max_entries, RGWDataChangesLogMarker marker)
{
  // 没有可用容量时返回默认复合标记，不进入分片循环。
  if (max_entries <= 0) {
    co_return std::make_tuple(std::vector<rgw_data_change_log_entry>{},
			      RGWDataChangesLogMarker{}, false);
  }

  std::vector<rgw_data_change_log_entry> entries(max_entries);
  // 后续分片只写入尚未占用的数组尾部。
  std::span remaining{entries};

  // 默认复合标记也要先读取一次第零片。
  do {
    std::span<rgw_data_change_log_entry> outspan;
    std::string outmark;
    // 以复合标记指定的分片和片内位置开始本轮读取。
    std::tie(outspan, outmark) = co_await bes->list(dpp, marker.shard,
						    remaining, marker.marker);
    // 只扣除实际返回的条数，空片不会消耗页面容量。
    remaining = remaining.last(remaining.size() - outspan.size());
    // 有后续位置时留在本片续读。
    if (!outmark.empty()) {
      marker.marker = std::move(outmark);
    } else if (outmark.empty() && marker.shard < (num_shards - 1)) {
      // 本片结束但还有下一片时，推进片号并丢弃旧片的位置。
      ++marker.shard;
      marker.marker.clear();
    } else {
      // 最后一片也没有后续位置，复位整个标记结束遍历。
      marker.clear();
    }
  // 本轮结束后只有页未满且复合标记仍有效时才继续。
  } while (!remaining.empty() && marker);
  // 最终页不足请求条数时移除未填充的尾部。
  if (!remaining.empty()) {
    entries.resize(entries.size() - remaining.size());
  }
  // 下一片起点也算截断，此时片内字符串可以为空。
  bool truncated = marker;
  co_return std::make_tuple(std::move(entries), std::move(marker), truncated);
}

// 从当前写入代获取一个分片的高水位。
asio::awaitable<RGWDataChangesLogInfo>
RGWDataChangesLog::get_info(const DoutPrefixProvider* dpp, int shard_id)
{
  // 超出分片上界时在访问后端之前抛错。
  if (shard_id >= num_shards) [[unlikely]] {
    throw sys::system_error{-EINVAL, sys::generic_category(),
      fmt::format(
	"{} is not a valid shard. Valid shards are integers in [0, {})",
	shard_id, num_shards)};
  }
  // 保留同一后端引用，使返回标记与实际查询的代相符。
  auto be = bes->head();
  // 等待后端按自身格式读取末端位置和时间。
  auto info = co_await be->get_info(dpp, shard_id);
  // 空标记保持为空，避免仅有代号就被误判为有效位置。
  if (!info.marker.empty()) {
    info.marker = gencursor(be->gen_id, info.marker);
  }
  co_return info;
}

// 将一个分片的全局裁剪位置拆成各后端可执行的范围。
asio::awaitable<void> DataLogBackends::trim_entries(
  const DoutPrefixProvider *dpp, int shard_id,
  std::string_view marker)
{
  assert(shard_id < shards);
  // 拆出目标代，只有该代需要使用标记中的片内位置。
  auto [target_gen, cursor] = cursorgen(std::string{marker});
  // 在代号表锁下确定本次可访问的首尾代号。
  std::unique_lock l(m);

  const auto head_gen = (end() - 1)->second->gen_id;
  const auto tail_gen = begin()->first;
  // 目标早于当前最老代时无需再裁剪。
  if (target_gen < tail_gen)
    co_return;

  // 从最老后端开始，不越过目标代或开始时的写入代。
  for (auto be = lower_bound(0)->second;
       be->gen_id <= target_gen && be->gen_id <= head_gen;
       be = upper_bound(be->gen_id)->second) {
    // 由本轮强引用维持后端寿命，存储等待期间不占表锁。
    l.unlock();
    // 较早各代整片裁剪，目标代保留标记之后的记录。
    auto c = be->gen_id == target_gen ? cursor : be->max_marker();
    // 每代完成后才继续，异常不会回滚此前已裁剪的分片内容。
    co_await be->trim(dpp, shard_id, c);
    // 达到任一边界就退出，避免递增时越过末项。
    if (be->gen_id == target_gen || be->gen_id >= head_gen)
      break;
    // 重新持锁后按代号查找后继，不沿用等待前的迭代器。
    l.lock();
  };

  co_return;
}

// 为可等待裁剪入口检查数据日志分片上界。
asio::awaitable<void>
RGWDataChangesLog::trim_entries(const DoutPrefixProvider *dpp, int shard_id,
				    std::string_view marker)
{
  // 拒绝超出数组上界的分片，调用方仍需传入非负编号。
  if (shard_id >= num_shards) [[unlikely]] {
    throw sys::system_error{-EINVAL, sys::generic_category(),
      fmt::format(
	"{} is not a valid shard. Valid shards are integers in [0, {})",
	shard_id, num_shards)};
  }
  // 在委托逐代裁剪期间保留当前写入后端引用。
  auto be = bes->head();
  // 等待代管理器完成整个分片的裁剪。
  co_return co_await bes->trim_entries(dpp, shard_id, marker);
}

// 将协程裁剪接到旧式异步完成句柄。
void RGWDataChangesLog::trim_entries(const DoutPrefixProvider* dpp, int shard_id,
				     std::string_view marker,
				     librados::AioCompletion* c)
{
  // 这里只派发任务，调用方从完成句柄读取最终返回码并须维持标记存储。
  asio::co_spawn(rados->get_executor(),
		 trim_entries(dpp, shard_id, marker),
		 c);
}


// 先标记连续空代，再交给代管理器清理达到保留期的旧代。
asio::awaitable<void> DataLogBackends::trim_generations(
  const DoutPrefixProvider *dpp,
  std::optional<uint64_t>& through)
{
  // 仅剩写入代时跳过判空，仍可进入已标记代的清理流程。
  if (size() != 1) {
    std::vector<mapped_type> candidates;
    {
      // 持锁复制候选引用，后续判空等待不占用代号表锁。
      std::scoped_lock l(m);
      // 排除最后一项，防止正在接收新记录的后端进入候选。
      auto e = cend() - 1;
      for (auto i = cbegin(); i < e; ++i) {
	// 强引用保证候选在锁外查询期间仍可访问。
	candidates.push_back(i->second);
      }
    }

    std::optional<uint64_t> highest;
    // 从旧到新逐代等待判空结果。
    for (auto& be : candidates) {
      // 仅在后端报告整代为空时推进候选边界。
      if (co_await be->is_empty(dpp)) {
	highest = be->gen_id;
      } else {
	// 遇到首个非空代立即停止，后面的空代也不能越过它回收。
	break;
      }
    }

    // 先交付扫描边界，持久化是否成功还需看后续等待结果。
    through = highest;
    // 多代并存但没有连续空前缀时本次直接结束。
    if (!highest) {
      co_return;
    }
    // 请求代管理器写入裁剪时间并通知其他实例。
    co_await empty_to(dpp, *highest);
  }

  // 基类另行筛选已标记至少一小时的代，标记完成不等于立即删除。
  co_await remove_empty(dpp);
  co_return;
}

// 供续写和监听循环读取服务的原子关闭标志。
bool RGWDataChangesLog::going_down() const
{
  return down_flag;
}

// Now, if we had an awaitable future…
// 异步关闭发出终止请求并注销监听，不等待各后台任务的完成状态。
asio::awaitable<void> RGWDataChangesLog::async_shutdown()
{
  DoutPrefix dp{cct, ceph_subsys_rgw, "Datalog Shutdown"};
  // 已置停用标志时直接返回，不能据此判定取消已全部完成。
  if (down_flag) {
    co_return;
  }
  // 先阻止后续前台登记，再处理后台任务。
  down_flag = true;
  // 未请求任何后台任务时无需投递取消。
  if (!ran_background)  {
    co_return;
  }
  // 尝试打断续写定时等待。
  renew_stop();
  // Revisit this later
  // 在续写任务所属执行器上发出终止信号。
  asio::dispatch(renew_strand,
		 [this]() {
		   renew_signal.emit(asio::cancellation_type::terminal);
		 });
  // 单独取消恢复扫描，避免继续派发分片工作。
  asio::dispatch(recovery_strand,
		 [this]() {
		   recovery_signal.emit(asio::cancellation_type::terminal);
		 });
  // 请求中断监听循环对下一条通知的等待。
  asio::dispatch(watch_strand,
		 [this]() {
		   watch_signal.emit(asio::cancellation_type::terminal);
		 });
  // 仅对非零且检查仍有效的监听句柄执行注销。
  if (watchcookie && rados->check_watch(watchcookie)) {
    auto wc = watchcookie;
    // 在异步注销前清除成员，其他路径不再使用该句柄。
    watchcookie = 0;
    try {
      // 等待底层注销操作返回，未在这里等待监听协程结束。
      co_await rados->unwatch(wc, loc, asio::use_awaitable);
    } catch (const std::exception& e) {
      // 注销异常只记录，不让关闭流程因它失败。
      ldpp_dout(&dp, 2)
	<< "RGWDataChangesLog::async_shutdown: unwatch failed: " << e.what()
	<< dendl;
    }
  }
  co_return;
}

// 阻塞关闭逐个等待后台任务，再关闭代管理器。
void RGWDataChangesLog::blocking_shutdown()
{
  DoutPrefix dp{cct, ceph_subsys_rgw, "Datalog Shutdown"};
  // 已进入停用状态时跳过此路径，包括先前发起过异步关闭的情况。
  if (down_flag) {
    return;
  }
  // 让后续登记和循环检查观察到停止请求。
  down_flag = true;
  // 只有启动参数请求了后台工作才尝试逐项等待。
  if (ran_background)  {
    // 先打断定时器等待，再投递续写取消请求。
    renew_stop();
    // Revisit this later
    // 通过续写执行器触发绑定的取消槽。
    asio::dispatch(renew_strand,
		   [this]() {
		     renew_signal.emit(asio::cancellation_type::terminal);
		   });
    try {
      // 只等完成状态就绪，不通过取值重新抛出任务自身的异常。
      renew_future.wait();
    } catch (const std::future_error& e) {
      // 任务未启动时可能没有关联状态，仅忽略这一类等待错误。
      if (e.code() != std::future_errc::no_state) {
	throw;
      }
    }
    // 续写等待结束后再向恢复任务发出终止请求。
    asio::dispatch(recovery_strand,
		   [this]() {
		     recovery_signal.emit(asio::cancellation_type::terminal);
		   });
    try {
      // 等待分片恢复外层协程结束。
      recovery_future.wait();
    } catch (const std::future_error& e) {
      // 恢复未创建时允许无状态，其他等待错误向外传播。
      if (e.code() != std::future_errc::no_state) {
	throw;
      }
    }
    // 最后请求终止处理工作集查询的监听任务。
    asio::dispatch(watch_strand,
		   [this]() {
		     watch_signal.emit(asio::cancellation_type::terminal);
		   });
    try {
      // 等待监听循环结束，再检查是否遗留有效句柄。
      watch_future.wait();
    } catch (const std::future_error& e) {
      // 仅容忍未启动监听导致的无状态错误。
      if (e.code() != std::future_errc::no_state) {
	throw;
      }
    }
    // 监听任务结束后仍有有效注册时显式注销。
    if (watchcookie && rados->check_watch(watchcookie)) {
      auto wc = watchcookie;
      // 先将句柄移出成员，避免后续重复注销。
      watchcookie = 0;
      try {
	// 同步等到底层注销返回再继续销毁后端。
	rados->unwatch(wc, loc, async::use_blocked);
      } catch (const std::exception& e) {
	// 注销失败仍继续后端清理。
	ldpp_dout(&dp, 2)
	  << "RGWDataChangesLog::blocking_shutdown: unwatch failed: " << e.what()
	  << dendl;
      }
    }
  }
  // 代管理器可能未初始化，也可能在未启用后台任务时已经创建。
  if (bes) {
    // 先停止代管理器自身的活动，再释放所属实例。
    bes->shutdown();
    bes.reset();
  }
  return;
}

// 析构阶段只报告遗漏的显式关闭，不在这里等待后台协程。
RGWDataChangesLog::~RGWDataChangesLog() {
  // 启用了数据记录且仍处于运行状态才报告异常销毁。
  if (log_data && !down_flag) {
    lderr(cct) << __PRETTY_FUNCTION__ << ":" << __LINE__
	       << ": RGWDataChangesLog destructed without shutdown." << dendl;
  }
}

// 周期性排出窗口内的合并变更，并按轮次检查旧代。
asio::awaitable<void> RGWDataChangesLog::renew_run() {
  // 计数达到一百五十后的下一次检查才进入裁剪分支。
  static constexpr auto runs_per_prune = 150;
  auto run = 0;
  // 在当前续写执行器上创建可取消的单调定时器。
  renew_timer.emplace(co_await asio::this_coro::executor);
  std::string_view operation;
  const DoutPrefix dp(cct, dout_subsys, "rgw data changes log: ");
  // 每轮先执行续写，首轮无需等待一个窗口。
  for (;;) try {
      ldpp_dout(&dp, 2) << "RGWDataChangesLog::ChangesRenewThread: start"
			<< dendl;
      operation = "RGWDataChangesLog::renew_entries"sv;
      // 等待本轮批量写入和可能的信号量扣减结束。
      co_await renew_entries(&dp);
      operation = {};
      // 已请求关闭时跳过本轮剩余工作和定时等待。
      if (going_down())
	break;

      // 使用轮次计数触发旧代检查，不按固定墙钟时刻调度。
      if (run == runs_per_prune) {
	std::optional<uint64_t> through;
	ldpp_dout(&dp, 2) << "RGWDataChangesLog::ChangesRenewThread: pruning old generations" << dendl;
	operation = "trim_generations"sv;
	// 等待旧代检查返回，输出参数记录连续空代的末端。
	co_await trim_generations(&dp, through);
	operation = {};
	// 可选值有内容才有本轮选中的回收边界。
	if (through) {
	  ldpp_dout(&dp, 2)
	    << "RGWDataChangesLog::ChangesRenewThread: pruned generations "
	    << "through " << *through << "." << dendl;
	} else {
	  ldpp_dout(&dp, 2)
	    << "RGWDataChangesLog::ChangesRenewThread: nothing to prune."
	    << dendl;
	}
        // 裁剪检查返回后重新累计常规续写轮次。
        run = 0;
      } else {
	// 尚未到达阈值时累计一轮。
	++run;
      }

      // 取配置窗口的四分之三并按整数秒截断。
      int interval = cct->_conf->rgw_data_log_window * 3 / 4;
      // 从本轮处理结束时开始计时，实际周期还包含存储等待。
      renew_timer->expires_after(std::chrono::seconds(interval));
      // 挂起到定时器到期或被关闭路径取消。
      co_await renew_timer->async_wait(asio::use_awaitable);
    } catch (sys::system_error& e) {
      // 操作取消时退出循环，不再重试续写。
      if (e.code() == asio::error::operation_aborted) {
	ldpp_dout(&dp, 10)
	  << "RGWDataChangesLog::renew_entries canceled, going down" << dendl;
	break;
      } else {
	ldpp_dout(&dp, 0)
	  << "renew_thread: ERROR: "
	  << (operation.empty() ? operation : "<unknown"sv)
	  << "threw exception: " << e.what() << dendl;
	// 其他系统错误立即返回循环开头，本次不再经过定时等待。
	continue;
      }
    }
}

// 尝试唤醒正在等待下一轮续写的协程。
void RGWDataChangesLog::renew_stop()
{
  // 持有服务锁检查定时器，此处不等待协程退出。
  std::lock_guard l{lock};
  // 尚未进入续写循环时可能没有定时器。
  if (renew_timer) {
    // 取消当前异步等待，由循环识别操作取消错误。
    renew_timer->cancel();
  }
}

// 为站点通知按数据日志分片合并重复的桶变更提示。
void RGWDataChangesLog::mark_modified(int shard_id, const rgw_bucket_shard& bs, uint64_t gen)
{
  assert(shard_id < num_shards);
  // 通知间隔配置为零毫秒时不积累待发送提示。
  if (!cct->_conf->rgw_data_notify_interval_msec) {
    return;
  }

  // 通知使用桶分片原键，代号作为独立字段。
  auto key = bs.get_key();
  {
    // 先以共享锁查重，允许多个请求并发检查。
    std::shared_lock rl{modified_lock}; // read lock to check for existence
    auto shard = modified_shards.find(shard_id);
    // 本批已有相同键和代号时无需再竞争写锁。
    if (shard != modified_shards.end() && shard->second.count({key, gen})) {
      return;
    }
  }

  // 释放读锁后改用独占锁，与发送方整表交换互斥。
  std::unique_lock wl{modified_lock}; // write lock for insertion
  // 换锁期间表可能已被取走，重新按分片定位并由集合去重。
  modified_shards[shard_id].insert(rgw_data_notify_entry{key, gen});
}

// 构造跨全部代的裁剪哨兵，区别于已消费的实际日志位置。
std::string RGWDataChangesLog::max_marker() const {
  // 用最大代号和高位字符组成上界，覆盖普通分片游标。
  return gencursor(std::numeric_limits<uint64_t>::max(),
		   "~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~");
}

// 将格式切换交给持久化代管理器协调。
asio::awaitable<void>
RGWDataChangesLog::change_format(const DoutPrefixProvider *dpp, log_type type)
{
  // 等待新后端请求结束，调用方通过异常获知失败。
  co_return co_await bes->new_backing(dpp, type);
}

// 为定期续写任务提供旧代清理入口。
asio::awaitable<void>
RGWDataChangesLog::trim_generations(const DoutPrefixProvider *dpp,
				    std::optional<uint64_t>& through)
{
  // 将可选输出参数直接交给代管理器填写。
  co_return co_await bes->trim_generations(dpp, through);
}

// 读取单个分片的一页持久化信号量，返回按键排列的计数。
asio::awaitable<std::pair<bc::flat_map<std::string, uint64_t>,
			  std::string>>
RGWDataChangesLog::read_sems(int index, std::string cursor) {
  bc::flat_map<std::string, uint64_t> out;
  try {
    // 在该分片对应的信号量对象上执行只读操作。
    co_await rados->execute(
      get_sem_set_oid(index), loc,
      // 传入本页起点和键数上限，原游标变量接收续读位置。
      neorados::ReadOp{}.exec(ss::list(sem_max_keys, std::move(cursor),
				       &out, &cursor)),
      nullptr, asio::use_awaitable);
  } catch (const sys::system_error& e) {
    // 只容忍对象不存在，缓冲区结束等其他错误仍向上抛出。
    if (e.code() != sys::errc::no_such_file_or_directory || 
        e.code() == ceph::buffer::errc::end_of_buffer) {
      throw;
    }
  }
  // 将本页计数和续读位置一并移交给恢复循环。
  co_return std::make_pair(std::move(out), std::move(cursor));
}

// 将一页遗留计数重新生成可供多站同步消费的变更提示。
asio::awaitable<bool>
RGWDataChangesLog::synthesize_entries(
  const DoutPrefixProvider* dpp,
  int index,
  const bc::flat_map<std::string, uint64_t>& semcount)
{
  // 使用恢复时刻作为新提示时间，原信号量键没有保存变更时间。
  const auto timestamp = real_clock::now();
  // 固定本页使用的写入后端，准备和提交共享同一格式。
  auto be = bes->head();
  auto push_failed = false;

  RGWDataChangesBE::entries batch;
  // 每个键只补写一条，计数大小不代表需要重放的对象操作次数。
  for (const auto& [key, sem] : semcount) {
    try {
      // 从持久化键拆出桶分片和桶日志布局代号。
      BucketGen bg{key};
      rgw_data_change change;
      buffer::list bl;
      change.entity_type = ENTITY_TYPE_BUCKET;
      // 重新生成不含代号后缀的桶分片键，代号另填字段。
      change.key = bg.shard.get_key();
      change.timestamp = timestamp;
      change.gen = bg.gen;
      // 按正常变更的二进制格式编码，供原有读取路径消费。
      encode(change, bl);
      // 把可解析的条目加入当前分片批次。
      be->prepare(timestamp, change.key, std::move(bl), batch);
    } catch (const sys::system_error& e) {
      // 单键失败仍继续准备其余键，但本页不能进入扣减流程。
      push_failed = true;
      ldpp_dout(dpp, -1) << "RGWDataChangesLog::synthesize_entries(): Unable to "
			 << "parse Bucketgen key: " << key << "Got exception: "
			 << e.what() << dendl;
    }
  }
  try {
    // 即使已有单键解析失败，也尝试提交已准备的批次。
    co_await be->push(dpp, index, std::move(batch));
  } catch (const std::exception& e) {
    // 提交失败保留计数，后续恢复可能再次追加相同桶提示。
    push_failed = true;
    ldpp_dout(dpp, 5) << "RGWDataChangesLog::synthesize_entries(): Backend push "
		      << " failed with exception: " << e.what() << dendl;
  }
  // 只有准备和提交均未记录失败才允许查询活跃份额。
  co_return !push_failed;
}

// 从持久化计数中排除各监听网关仍持有的工作份额。
asio::awaitable<bool>
RGWDataChangesLog::gather_working_sets(
  const DoutPrefixProvider* dpp,
  int shard,
  bc::flat_map<std::string, uint64_t>& semcount)
{
  buffer::list bl;
  recovery_check rc;
  // 消息体携带实际分片号，广播对象固定在第零片。
  rc.shard = shard;
  rc.keys.reserve(semcount.size());
  // 固定本页的键序，之后即使删除计数表项也能按下标解析回复。
  for (const auto& [key, count] : semcount) {
    rc.keys.emplace_back(key);
  }
  // 编码分片号和键序列，各网关按同一顺序回报次数。
  encode(rc, bl);
  // 向公共监听对象广播并等待应答，超时参数为六十秒。
  auto [reply_map, missed_set] = co_await rados->notify(
      get_sem_set_oid(0), loc, bl, 60s, asio::use_awaitable);
  // If we didn't get an answer from someone, don't decrement anything.
  // 只要有监听者未答复，整页都不具备安全扣减的依据。
  if (!missed_set.empty()) {
    ldpp_dout(dpp, 5) << "RGWDataChangesLog::gather_working_sets(): Missed responses: "
		      << missed_set << dendl;
    co_return false;
  }
  // 各网关分别报告本机计数，逐份从剩余值中扣除。
  for (const auto& [source, reply] : reply_map) {
    recovery_reply counts;
    try {
      // 每个回复独立解码，不能把坏回复当作零占用。
      decode(counts, reply);
    } catch (const std::exception& e) {
      ldpp_dout(dpp, -1)
	<< "RGWDataChangesLog::gather_working_sets(): Failed decoding reply from: "
	<< source << dendl;
      // 放弃本页扣减，先前对内存计数的修改不会写回存储。
      co_return false;
    }
    // 数组长度必须与请求键数一致，否则无法可靠对应下标。
    if (rc.keys.size() != counts.reply_set.size()) {
      ldpp_dout(dpp, -1)
	<< "RGWDataChangesLog::gather_working_sets(): reply set does not match: "
	<< source << dendl;
      co_return false;
    }
    // 始终遍历原始请求序列，避免已删除的键引起位置错配。
    for (auto i = 0u; i < rc.keys.size(); ++i) {
      const auto& key = rc.keys[i];
      const auto& count = counts.reply_set[i];
      auto iter = semcount.find(key);
      // 已被先前回复完全解释的键无需再扣除。
      if (iter == semcount.end()) {
	continue;
      }
      // 活跃份额达到或超过剩余值时移除候选，避免无符号下溢。
      if (iter->second <= count) {
	semcount.erase(iter);
      } else {
	// 只留下尚未被已知工作集解释的计数。
	(iter->second) -= count;
      }
    }
  }
  // 应答检查通过，剩余集合可以为空。
  co_return true;
}

// 将未被认领的键分批交给对象类尝试扣减。
asio::awaitable<void>
RGWDataChangesLog::decrement_sems(
  int index,
  ceph::mono_time fetch_time,
  bc::flat_map<std::string, uint64_t>&& semcount)
{
  namespace sem_set = neorados::cls::sem_set;
  // 每批消费一部分本地候选，直至本页没有剩余键。
  while (!semcount.empty()) {
    bc::flat_set<std::string> batch;
    // 一次对象类请求不超过配置的键数上限。
    for (auto j = 0u; j < sem_max_keys && !semcount.empty(); ++j) {
      auto iter = std::begin(semcount);
      // 仅发送键，每键请求减一，即使剩余计数大于一也不重复展开。
      batch.insert(iter->first);
      // 从本地快照移除已选键，远端是否扣减仍取决于后续操作。
      semcount.erase(std::move(iter));
    }
    // 将从读页前到本批提交前的单调耗时放大至三分之四。
    auto grace = ((ceph::mono_clock::now() - fetch_time) * 4) / 3;
    // 等待对象类检查上次扣减时间，保护期内可跳过该键。
    co_await rados->execute(
      get_sem_set_oid(index), loc, neorados::WriteOp{}.exec(
	// 同批共用保护期，减少多个恢复者对同一份额重复扣减。
	ss::decrement(std::move(batch), grace)),
      asio::use_awaitable);
  }
}

// 对单个数据日志分片逐页执行补写、询问和扣减。
asio::awaitable<void>
RGWDataChangesLog::recover_shard(const DoutPrefixProvider* dpp, int index)
{
  // 空游标从信号量对象起点开始，后续由每页读取结果推进。
  std::string cursor;
  do {
    bc::flat_map<std::string, uint64_t> semcount;

    // 读前记录单调时刻，使扣减保护期包含读取和收集应答时间。
    auto fetch_time = ceph::mono_clock::now();
    // Gather entries in the shard
    // 一次带回本页快照和下一页位置，后续失败不会回退游标。
    std::tie(semcount, cursor) = co_await read_sems(index, std::move(cursor));
    // If we have none, no point doing the rest
    // 空页直接结束该分片，不广播空请求。
    if (semcount.empty()) {
      break;
    }

    // Synthesize entries to push
    // 先补写整页提示，之后才询问哪些计数还在使用。
    auto pushed = co_await synthesize_entries(dpp, index, semcount);
    // 解析或写入失败时跳过整页扣减，已写入的提示不撤销。
    if (!pushed) {
      // If pushing failed, don't decrement any semaphores
      ldpp_dout(dpp, 5) << "RGWDataChangesLog::recover_shard(): Pushing shard "
			<< index << " failed, skipping decrement" << dendl;
      // 根据已取得的游标决定是否继续下一页，本轮不重读失败页。
      continue;
    }

    // Check with other running RGWs, make sure not to decrement
    // anything they have in flight. This doesn't cause an issue for
    // partial upgrades, since older versions won't be using the
    // semaphores at all.
    // 从候选计数中排除仍在登记和等待扣减的份额。
    auto notified = co_await gather_working_sets(dpp, index, semcount);
    // 回复不全或不可用时保留本页所有远端计数。
    if (!notified) {
      ldpp_dout(dpp, 5) << "RGWDataChangesLog::recover_shard(): Gathering "
			<< "working sets for shard " << index
			<< "failed, skipping decrement" << dendl;
      continue;
    }
    // 只有补写和应答核对均成功，才移交剩余候选执行扣减。
    co_await decrement_sems(index, fetch_time, std::move(semcount));
  // 本轮结束后非空游标继续下一页，空串表示分片扫描结束。
  } while (!cursor.empty());
  co_return;
}

// 启动一次覆盖全部分片的恢复扫描。
asio::awaitable<void> RGWDataChangesLog::recover(
  const DoutPrefixProvider* dpp)
{
  // 在恢复专用串行执行器上组织任务组，等待期间各分片可交错推进。
  co_await asio::co_spawn(
    recovery_strand,
    [this](const DoutPrefixProvider* dpp)-> asio::awaitable<void, strand_t> {
      auto ex = recovery_strand;
      // 按分片总数为任务组准备完成跟踪。
      auto group = async::spawn_group{ex, static_cast<size_t>(num_shards)};
      // 每片独立持有分页游标和读取时刻。
      for (auto i = 0; i < num_shards; ++i) {
	// 将子协程完成通知交给任务组统一接收。
	boost::asio::co_spawn(ex, recover_shard(dpp, i), group);
      }
      // 等待全部子任务结束，若有异常则重抛首个异常，外层不会更新恢复时间。
      co_await group.wait();
    }(dpp),
    asio::use_awaitable);

  // 在服务锁内更新最近一次扫描的单调时刻。
  std::unique_lock l(lock);
  // 此时间反映扫描返回，不能证明所有页都已扣减成功。
  last_recovery = ceph::mono_clock::now();
  l.unlock();
}

asio::awaitable<void>
RGWDataChangesLog::admin_sem_list(std::optional<int> req_shard,
				  std::uint64_t max_entries,
				  std::string marker,
				  std::ostream& m,
				  ceph::Formatter& formatter)
{
  int shard = req_shard.value_or(0);
  std::string keptmark;

  if (!marker.empty()) {
    // Signal caught by radosgw-admin
    BucketGen bg{marker};
    auto index = choose_oid(bg.shard);
    if (req_shard && *req_shard != index) {
      throw sys::system_error{
	EINVAL, sys::generic_category(),
	fmt::format("Requested shard {} but marker is for shard {}",
		    shard, index)};
    }
  }
  bc::flat_map<std::string, std::uint64_t> entries;
  std::uint64_t count = 0;
  bool begin_next = false;
  // So the marker traverses between shards if the last entry in the
  // shard is the last needed for max_entries
  std::string mkeep;
  entries.reserve(sem_max_keys);
  formatter.open_object_section("semaphores");
  formatter.open_array_section("entries");
  while ((max_entries == 0 || (count < max_entries)) && shard < num_shards) {
    entries.clear();
    try {
      if (begin_next) {
	marker.clear();
	begin_next = false;
      }
      co_await rados->execute(get_sem_set_oid(shard), loc,
			      neorados::ReadOp{}.
			      exec(ss::list(std::min(max_entries - count,
						     sem_max_keys),
					    marker,
					    &entries, &marker)),
	nullptr, asio::use_awaitable);
      if (!marker.empty()) {
	mkeep = marker;
      }
    } catch (const sys::system_error& e) {
      if (e.code() == sys::errc::no_such_file_or_directory || 
          e.code() == ceph::buffer::errc::end_of_buffer) {
	if (!req_shard) {
	  begin_next = true;
	  ++shard;
	  continue;
	} else {
	  break;
	}
      } else {
	throw;
      }
    }
    for (auto i = entries.cbegin(); i != entries.cend(); ++i) {
      const auto& [k, v] = *i;
      formatter.open_object_section("semaphore");
      formatter.dump_string("key", k);
      formatter.dump_unsigned("count", v);
      formatter.close_section();
      ++count;
    }
    formatter.flush(m);
    if (marker.empty()) {
      if (!entries.empty()) {
	mkeep = (entries.cend() - 1)->first;
      }
      if (!req_shard) {
	++shard;
      } else {
	break;
      }
    }
  }
  if (shard < num_shards && !req_shard && count == max_entries) {
    marker = std::move(mkeep);
  }
  formatter.close_section();
  formatter.dump_string("marker", marker);
  formatter.close_section();
  formatter.flush(m);
  co_return;
}

asio::awaitable<void>
RGWDataChangesLog::admin_sem_reset(std::string_view marker,
				   std::uint64_t count)
{
  // Exceptions here are caught by radosgw-admin
  BucketGen bg{marker};
  unsigned index = choose_oid(bg.shard);
  auto wop = neorados::WriteOp{}.exec(ss::reset(std::string(marker), count));
  co_await rados->execute(get_sem_set_oid(index), loc,
			  std::move(wop), asio::use_awaitable);
}

// 将分片末端标记和更新时间写入跨站日志信息响应。
void RGWDataChangesLogInfo::dump(Formatter *f) const
{
  encode_json("marker", marker, f);
  // 用协议时间类型输出后端报告的最后更新时间。
  utime_t ut(last_update);
  encode_json("last_update", ut, f);
}

// 从远端分片摘要恢复高水位和实时时间。
void RGWDataChangesLogInfo::decode_json(JSONObj *obj)
{
  // 保留完整标记供后续请求使用，不在解码时剥离代号。
  JSONDecoder::decode_json("marker", marker, obj);
  JSONDecoder::decode_json("last_update", last_update, obj);
}
