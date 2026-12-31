// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <future>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <boost/asio/use_future.hpp>
#include <boost/asio/steady_timer.hpp>

#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>
#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <fmt/format.h>

#include "include/neorados/RADOS.hpp"

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/function2.hpp"

#include "common/async/async_cond.h"
#include "common/async/yield_context.h"

#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/ceph_time.h"
#include "common/Formatter.h"
#include "common/lru_map.h"

#include "cls/log/cls_log_types.h"
#include "neorados/cls/sem_set.h"
#include "rgw_basic_types.h"
#include "rgw_log_backing.h"
#include "rgw_sync_policy.h"
#include "rgw_trim_bilog.h"
#include "rgw_zone.h"

#include "common/async/spawn_group.h"

namespace asio = boost::asio;
namespace bc = boost::container;

// 用稳定的数值标识变更来源，二进制载荷按单字节保存。
enum DataLogEntityType {
  // 未识别的协议类型保留为未知值。
  ENTITY_TYPE_UNKNOWN = 0,
  // 桶类型提示同步端继续读取桶分片日志。
  ENTITY_TYPE_BUCKET = 1,
};
inline std::ostream& operator <<(std::ostream& m,
				 const DataLogEntityType& t) {
  switch (t) {
  case ENTITY_TYPE_BUCKET:
    return m << "bucket";
  default:
    return m << "unknown";
  }
}

// 描述需要重新检查的桶日志位置，具体对象操作留在桶日志中。
struct rgw_data_change {
  // 接收端依此区分桶变更和未知来源。
  DataLogEntityType entity_type;
  // 桶分片键由同步端解析，代号另存。
  std::string key;
  // 生成变更提示时的实时时间，恢复补写时会重新取值。
  ceph::real_time timestamp;
  // 桶日志布局代号，独立于存储数据日志的后端代号。
  uint64_t gen = 0;

  // 追加代号字段的同时保留第零代与旧解码器的兼容性。
  void encode(ceph::buffer::list& bl) const {
    // require decoders to recognize v2 when gen>0
    // 非零代若被忽略会读错桶日志，因此要求解码器至少支持第二版。
    const uint8_t compat = (gen == 0) ? 1 : 2;
    ENCODE_START(2, compat, bl);
    // 固定类型宽度，避免把编译器的枚举布局写入日志。
    auto t = std::uint8_t(entity_type);
    encode(t, bl);
    encode(key, bl);
    encode(timestamp, bl);
    // 即使允许第一版读取，也按第二版格式在末尾写代号。
    encode(gen, bl);
    ENCODE_FINISH(bl);
  }

  // 从对象类记录或队列载荷读取桶变更。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(2, bl);
     std::uint8_t t;
     // 按写入时的单字节宽度还原实体类型。
     decode(t, bl);
     entity_type = DataLogEntityType(t);
     decode(key, bl);
     decode(timestamp, bl);
     // 第一版没有代号字段，明确覆盖可能复用的旧值。
     if (struct_v < 2) {
       gen = 0;
     } else {
       // 新格式保留重分片后的桶日志代号。
       decode(gen, bl);
     }
     DECODE_FINISH(bl);
  }

  // 输出跨站列举协议中的变更详情。
  void dump(ceph::Formatter* f) const;
  // 将远端变更详情恢复为同步任务的输入。
  void decode_json(JSONObj* obj);
  static std::list<rgw_data_change> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_data_change)
inline std::ostream& operator <<(std::ostream& m,
				 const rgw_data_change& c) {
  return m << "[entity_type: " << c.entity_type
	   << ", key: " << c.key
	   << ", timestamp: " << c.timestamp
	   << ", gen: " << c.gen << "]";
}

// 将日志定位信息和桶变更载荷分层保存。
struct rgw_data_change_log_entry {
  // 分片内定位记录的标记，跨后端代列举时带上相应代号。
  std::string log_id;
  // 后端记录时间，队列实现取条目的修改时间。
  ceph::real_time log_timestamp;
  // 同步端从载荷取桶分片键和桶日志代号。
  rgw_data_change entry;

  // 先写定位字段，再调用内层变更自己的版本编码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(log_id, bl);
    encode(log_timestamp, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 按外层格式读出位置和时间后交由载荷解码器处理版本差异。
  void decode(ceph::buffer::list::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(log_id, bl);
     decode(log_timestamp, bl);
     decode(entry, bl);
     DECODE_FINISH(bl);
  }

  // 将外层日志位置与内层变更一起返回给远端。
  void dump(ceph::Formatter* f) const;
  // 恢复远端记录，供增量同步按日志标记跟踪进度。
  void decode_json(JSONObj* obj);
};
WRITE_CLASS_ENCODER(rgw_data_change_log_entry)
inline std::ostream& operator <<(std::ostream& m,
				 const rgw_data_change_log_entry& e) {
  return m << "[log_id: " << e.log_id
	   << ", log_timestamp: " << e.log_timestamp
	   << ", entry: " << e.entry << "]";
}

// 当前写入代中一个数据日志分片的末端信息。
struct RGWDataChangesLogInfo {
  // 经后端代号封装的最大位置，空值不加前缀。
  std::string marker;
  // 后端报告的末次更新时间，独立于同步端读取时间。
  ceph::real_time last_update;

  // 输出供远端比较的分片进度与时间。
  void dump(ceph::Formatter* f) const;
  // 读取远端分片信息以恢复日志末端位置。
  void decode_json(JSONObj* obj);
};

// 跨分片列举需要同时保存分片编号和片内游标。
struct RGWDataChangesLogMarker {
  // 从第零片开始，前一片耗尽时递增。
  int shard = 0;
  // 空串从指定分片起点读，非空串可携带后端代号。
  std::string marker;

  // 默认值兼作首次读取位置和遍历结束信号。
  RGWDataChangesLogMarker() = default;
  // 接管已有的片内位置以便延续上一页。
  RGWDataChangesLogMarker(int shard, std::string marker)
    : shard(shard), marker(std::move(marker)) {}

  // 切到非零分片起点时即使片内游标为空也要继续。
  operator bool() const {
    return (shard > 0 || !marker.empty());
  }

  // 最后一片读完时同时复位两部分，令截断判断为假。
  void clear() {
    shard = 0;
    marker.clear();
  }
};

class RGWDataChangesLog;

// 供站点间主动唤醒使用的轻量提示，不含可提交的日志位置。
struct rgw_data_notify_entry {
  // 对端凭此键定位发生变更的桶分片。
  std::string key;
  // 新协议保留桶日志代号，旧版通知解码时补零。
  uint64_t gen = 0;

  // 新版通知将键和代号同时发给对端。
  void dump(ceph::Formatter* f) const;
  // 解析新版对象形式的通知。
  void decode_json(JSONObj* obj);

  // 复制时保持键与代号配对。
  rgw_data_notify_entry& operator=(const rgw_data_notify_entry&) = default;

  // 集合先按桶分片键排序，再区分同一键的不同代。
  bool operator <(const rgw_data_notify_entry& d) const {
    if (key < d.key) {
      return true;
    }
    // 反向比较排除较大键，只有相同键才比较代号。
    if (d.key < key) {
      return false;
    }
    return gen < d.gen;
  }
  friend std::ostream& operator <<(std::ostream& m,
				   const rgw_data_notify_entry& e) {
    return m << "[key: " << e.key << ", gen: " << e.gen << "]";
  }
};

class RGWDataChangesBE;

// 在持久化代管理器之上按代号索引各代的数据日志后端。
class DataLogBackends final
  : public logback_generations,
    private bc::flat_map<uint64_t, boost::intrusive_ptr<RGWDataChangesBE>> {
  friend class logback_generations;
  friend class GenTrim;

  // 查找和变更后端表时互斥，异步读取期间由引用计数保活后端。
  std::mutex m;
  // 借用所属日志服务生成分片对象名。
  RGWDataChangesLog& datalog;

  // 将元数据对象、命名函数和分片数交给基类跟踪代变化。
  DataLogBackends(neorados::RADOS rados,
		  const neorados::Object oid,
		  const neorados::IOContext& loc,
		  fu2::unique_function<std::string(
		    uint64_t, int) const>&& get_oid,
		  int shards, RGWDataChangesLog& datalog) noexcept
    : logback_generations(rados, oid, loc, std::move(get_oid),
			  shards), datalog(datalog) {}
public:

  // 在已初始化的非空表中取得最新写入代的强引用。
  boost::intrusive_ptr<RGWDataChangesBE> head();
  // 向调用方缓冲区填入单片记录，返回有效区间及带代号的续读位置。
  asio::awaitable<std::tuple<std::span<rgw_data_change_log_entry>,
			     std::string>>
  list(const DoutPrefixProvider *dpp, int shard,
       std::span<rgw_data_change_log_entry> entries,
       std::string marker);
  // 目标代之前使用各自的最大标记，目标代只裁到指定位置。
  asio::awaitable<void> trim_entries(const DoutPrefixProvider *dpp, int shard_id,
				     std::string_view marker);
  // 根据持久化的格式选择每一代对应的实现。
  void handle_init(entries_t e) override;
  // 代变更通知复用初始化路径扩充本地后端表。
  void handle_new_gens(entries_t e) override;
  // 根据基类报告的边界更新本地表，并检查是否触及写入代。
  void handle_empty_to(uint64_t new_tail) override;

  // 只从最老的一端检查连续空代，保留最新写入代。
  asio::awaitable<void> trim_generations(const DoutPrefixProvider *dpp,
					 std::optional<uint64_t>& through);
};

// 将桶分片及其日志布局代号合成窗口去重和恢复使用的身份。
struct BucketGen {
  // 包含桶实例与桶分片编号，不能直接用数据日志分片号替代。
  rgw_bucket_shard shard;
  // 区分同一桶分片在不同日志布局下的变更。
  uint64_t gen = 0;

  // 复制仍由请求持有的桶分片以便在请求结束后续写。
  BucketGen(const rgw_bucket_shard& shard, uint64_t gen)
    : shard(shard), gen(gen) {}

  // 接管临时桶分片，避免再复制桶名和实例标识。
  BucketGen(rgw_bucket_shard&& shard, uint64_t gen)
    : shard(std::move(shard)), gen(gen) {}

  // 从信号量键反解桶身份，供恢复补写和工作集查询共用。
  BucketGen(std::string_view key) {
    {
      // 从最后一个冒号切分，前面的冒号可能属于实例和分片。
      auto genpos = key.rfind(':');
      // 缺少末尾代号分隔符时拒绝把整个键当作桶名。
      if (genpos == key.npos) {
	throw sys::system_error{
	  EILSEQ, sys::generic_category(),
	  fmt::format("Missing delimeter for generation in: {}", key)};
      }
      // 只解析末段数字，避免把实例号误作代号。
      auto gensub = key.substr(genpos + 1);
      auto maybegen = ceph::parse<decltype(gen)>(gensub);
      // 无法解析时抛出编码错误，调用方据此放弃本批扣减。
      if (!maybegen) {
	throw sys::system_error{
	  EILSEQ, sys::generic_category(),
	  fmt::format("Invalid generation: {}", gensub)};
      }
      gen = *maybegen;
      // 去掉分隔符和代号，后续只解析桶分片键。
      key.remove_suffix(key.size() - genpos);
    }
    std::string_view name{key};
    std::string_view instance;

    // split tenant/name
    auto pos = name.find('/');
    // 存在租户前缀时单独保存，否则使用空租户。
    if (pos != name.npos) {
      auto tenant = name.substr(0, pos);
      shard.bucket.tenant.assign(tenant.begin(), tenant.end());
      // 将解析起点推进到桶名。
      name = name.substr(pos + 1);
    } else {
      shard.bucket.tenant.clear();
    }

    // split name:instance
    pos = name.find(':');
    // 首个冒号之后还可能包含显式分片号。
    if (pos != name.npos) {
      instance = name.substr(pos + 1);
      name = name.substr(0, pos);
    }
    // 将桶名复制到自有存储，避免依赖输入视图寿命。
    shard.bucket.name.assign(name.begin(), name.end());

    // split instance:shard
    pos = instance.find(':');
    // 仅余一段时按能否解析为数字区分分片号和实例标识。
    if (pos == instance.npos) {
      auto maybeshard = ceph::parse<decltype(gen)>(instance);
      // 数字单段优先解释为分片号。
      if (maybeshard) {
	shard.shard_id = *maybeshard;
      } else {
	// 非数字单段保留为实例标识并默认使用第零片。
	shard.bucket.bucket_id.assign(instance.begin(), instance.end());
	shard.shard_id = 0;
      }
    } else {
      // 有两个后缀时，后一段必须是数字分片号。
      auto shardsub = instance.substr(pos + 1);
      auto maybeshard = ceph::parse<decltype(gen)>(shardsub);
      // 显式分片无效时拒绝回退到第零片。
      if (!maybeshard) {
	throw sys::system_error{
	  EILSEQ, sys::generic_category(),
	  fmt::format("Invalid shard: {}", shardsub)};
      }
      shard.shard_id = *maybeshard;
      // 剩余前段才是桶实例标识。
      instance = instance.substr(0, pos);
      shard.bucket.bucket_id.assign(instance.begin(), instance.end());
    }
  }

  // 复制完整身份，便于续写批次保留原桶信息。
  BucketGen(const BucketGen&) = default;
  // 移动时将桶分片随代号交给目标容器。
  BucketGen(BucketGen&&) = default;
  // 覆盖已有键时同步替换桶分片和代号。
  BucketGen& operator =(const BucketGen&) = default;
  // 移动赋值沿用成员各自的资源移交规则。
  BucketGen& operator =(BucketGen&&) = default;

  // 键只拥有本地值，销毁时不操作远端信号量。
  ~BucketGen() = default;

  // 在桶分片键后追加补零至二十位的代号，使同键数字顺序与字典序一致。
  auto get_key() const {
    return fmt::format("{}:{:0>20}", shard.get_key(), gen);
  }
};

// 只有桶分片和代号同时相同才共享窗口状态。
inline bool operator ==(const BucketGen& l, const BucketGen& r) {
  return (l.shard == r.shard) && (l.gen == r.gen);
}

// 有序工作集先按桶分片排列，重分片前后的代分别占位。
inline bool operator <(const BucketGen& l, const BucketGen& r) {
  if (l.shard < r.shard) {
    return true;
  } else if (l.shard == r.shard) {
    return l.gen < r.gen;
  } else {
    return false;
  }
}

inline std::ostream& operator <<(std::ostream& m, const BucketGen& bg) {
  return m << "{" << bg.shard << ", " << bg.gen << "}";
}

// 同时散列桶分片与代号，与窗口缓存的相等条件一致。
namespace std {
template <>
struct hash<BucketGen> {
  std::size_t operator ()(const BucketGen& bg) const noexcept {
    return (hash<decltype(bg.shard)>{}(bg.shard) << 1)
          ^ hash<decltype(bg.gen)>{}(bg.gen);
  }
};
}

// 协调桶变更写入、窗口续写、站点通知和遗留信号量恢复。
class RGWDataChangesLog {
  friend class DataLogTestBase;
  friend DataLogBackends;
  // 从网关上下文读取窗口秒数、通知间隔和缓存容量。
  CephContext *cct;
  // 保存供前台请求和后台协程共用的存储客户端。
  std::optional<neorados::RADOS> rados;
  // 启动时绑定区域日志池，后端与信号量操作沿用该位置。
  neorados::IOContext loc;
  // 借用桶裁剪观察者，空指针表示无需上报活跃桶。
  rgw::BucketChangeObserver *observer = nullptr;
  // 由区域是否记录数据变更决定，关闭时仍可初始化读取后端。
  bool log_data = false;
  // 独占各代后端管理器，阻塞关闭时先停管理器再释放。
  std::unique_ptr<DataLogBackends> bes;

  // 后台任务使用网关事件循环的执行器类型。
  using executor_t = asio::io_context::executor_type;
  // 启动协程和构造各自串行执行器的共同入口。
  executor_t executor;
  // 同一串行执行器内的处理函数互斥，不覆盖其他任务。
  using strand_t = asio::strand<executor_t>;
  // 续写循环与它的取消请求在此串行投递。
  strand_t renew_strand{executor};
  // 将终止请求送往绑定的续写协程。
  asio::cancellation_signal renew_signal = asio::cancellation_signal();
  // 阻塞关闭时等待续写任务结束。
  std::future<void> renew_future;
  // 监听循环单独调度，允许续写和恢复在等待通知时推进。
  strand_t watch_strand{executor};
  // 用于中断监听任务的异步等待。
  asio::cancellation_signal watch_signal = asio::cancellation_signal();
  // 保存监听任务的完成状态供阻塞关闭等待。
  std::future<void> watch_future;
  // 各分片恢复协程共享串行执行器，等待存储时可以交错。
  strand_t recovery_strand{executor};
  // 将关闭请求送入恢复协程的取消槽。
  asio::cancellation_signal recovery_signal = asio::cancellation_signal();
  // 保存整组恢复任务的完成状态。
  std::future<void> recovery_future;

  // 恢复组等待返回后记录单调时刻，初值为零。
  ceph::mono_time last_recovery = ceph::mono_clock::zero();

  // 固定数据日志分片总数，也是信号量集合数组的长度。
  const int num_shards;
  // 提供各代共用的对象名前缀。
  std::string get_prefix() { return "data_log"; }
  // 生成保存数据日志后端代信息的独立对象名。
  std::string metadata_log_oid() {
    return get_prefix() + "generations_metadata";
  }
  // 缓存分片和信号量对象名共用的前缀。
  std::string prefix;

  // 保护窗口缓存和两组本地工作集，单键状态另有互斥锁。
  std::mutex lock;
  // 通知表单独加读写锁，发送方取走整表时排斥插入。
  std::shared_mutex modified_lock;
  // 按数据日志分片聚合同一轮待发送的桶分片及代号。
  bc::flat_map<int, bc::flat_set<rgw_data_notify_entry>> modified_shards;

  // 初始处于停用状态，启动后放行写入，关闭时通知循环退出。
  std::atomic<bool> down_flag = { true };
  // 记录启动参数是否请求过任一后台任务，供关闭路径判断。
  bool ran_background = false;

  // 同一桶分片同一代的请求共享发送窗口及在途状态。
  struct ChangeStatus {
    // 可持有只读同步策略，本实现实际通过桶过滤回调决定是否记录。
    std::shared_ptr<const rgw_sync_policy_info> sync_policy;
    // 该实时时刻之前到达的变更并入续写集合。
    ceph::real_time cur_expiration;
    // 记录本次直接发送的起始时刻，用于计算窗口截止时间。
    ceph::real_time cur_sent;
    // 窗口外已有发送者时，后到请求等待该发送者收尾。
    bool pending = false;
    // 挂起同键等待者，通知时在重新持有单键锁后恢复。
    ceph::async::async_cond<boost::asio::io_context::executor_type> cond;
    // 把窗口判断和抢占发送资格放在同一临界区。
    std::mutex lock;

    // 条件等待的恢复处理交给存储客户端执行器。
    ChangeStatus(boost::asio::io_context::executor_type executor)
      : cond(executor) {}
  };

  // 允许在释放缓存锁后跨异步等待持有单键状态。
  using ChangeStatusPtr = std::shared_ptr<ChangeStatus>;

  // 以桶分片和代号为键缓存最近使用的发送状态。
  lru_map<BucketGen, ChangeStatusPtr> changes;
  // 限制每次信号量列举或扣减涉及的键数。
  const uint64_t sem_max_keys = neorados::cls::sem_set::max_keys;

  // 本轮已登记的续写键，同一键首次插入才请求增加计数。
  bc::flat_set<BucketGen> cur_cycle;
  // 每片保留已移出本轮但尚未完成扣减的键，供恢复查询。
  std::vector<bc::flat_set<std::string>> semaphores{unsigned(num_shards)};

  // 调用者持有缓存锁，未命中时创建共享状态。
  ChangeStatusPtr _get_change(const rgw_bucket_shard& bs, uint64_t gen);
  // 返回本轮是否首次登记，决定本次是否需要增加信号量。
  bool register_renew(BucketGen bg);
  // 更新指定桶分片和代的窗口截止时刻。
  void update_renewed(const rgw_bucket_shard& bs,
		      uint64_t gen,
		      ceph::real_time expiration);

  // 首次进入续写循环后才创建，可由停止路径取消等待。
  std::optional<asio::steady_timer> renew_timer;
  // 周期性批量续写并检查可回收的历史代。
  asio::awaitable<void> renew_run();
  // 若定时器已存在则打断等待，不负责等待协程结束。
  void renew_stop();

  // 桶控制器安装导出策略判断，允许在查询期间让出执行权。
  std::function<bool(const rgw_bucket& bucket, optional_yield y,
                     const DoutPrefixProvider *dpp)> bucket_filter;
  // 读取原子停用标志供后台循环决定是否退出。
  bool going_down() const;
  // 未安装过滤器时默认允许记录。
  bool filter_bucket(const DoutPrefixProvider* dpp,
		     const rgw_bucket& bucket,
		     asio::yield_context y) const;
  // 取走当前续写集合，分片提交后按结果决定是否扣减。
  asio::awaitable<void> renew_entries(const DoutPrefixProvider *dpp);

  // 第零片信号量对象的监听句柄，零表示当前没有可用句柄。
  uint64_t watchcookie = 0;

public:

  // 从存储驱动取得执行环境，并按配置固定分片数和缓存容量。
  RGWDataChangesLog(rgw::sal::RadosStore* driver);
  // For testing.
  RGWDataChangesLog(CephContext* cct, bool log_data,
		    neorados::RADOS rados,
		    std::optional<int> num_shards = std::nullopt,
		    std::optional<uint64_t> sem_max_keys = std::nullopt);
  // 析构只检查遗漏的关闭动作，后台任务需提前停止。
  ~RGWDataChangesLog();

  // 初始化日志池和各代后端，按开关启动恢复、监听与续写。
  asio::awaitable<void> start(const DoutPrefixProvider* dpp,
			      const rgw_pool& log_pool,
			      // Broken out for testing, in use
			      // they're either all on (radosgw) or
			      // all off (radosgw-admin)
			      bool recovery, bool watch, bool renew);

  // 同步启动入口统一控制三个后台开关并返回错误码。
  int start(const DoutPrefixProvider *dpp, const RGWZone* _zone,
	    const RGWZoneParams& zoneparams, bool background_tasks) noexcept;
  // 确保监听对象存在并注册监听，失败时尝试排出当前续写。
  asio::awaitable<bool> establish_watch(const DoutPrefixProvider* dpp,
					std::string_view oid);
  // 接收一次恢复探询并按请求键序返回本机占用次数。
  asio::awaitable<void> process_notification(const DoutPrefixProvider* dpp,
					     std::string_view oid);
  // 持续接收工作集查询，在监听异常后尝试重新注册。
  asio::awaitable<void> watch_loop();
  // 按桶名散列和桶分片偏移映射到数据日志分片。
  int choose_oid(const rgw_bucket_shard& bs);
  // 供协程等待变更登记结束，桶信息和布局在等待期间须有效。
  asio::awaitable<void> add_entry(const DoutPrefixProvider *dpp,
				  const RGWBucketInfo& bucket_info,
				  const rgw::bucket_log_layout_generation& gen,
				  int shard_id);
  // 使用调用者的挂起上下文执行窗口合并或直接追加。
  void add_entry(const DoutPrefixProvider *dpp,
		 const RGWBucketInfo& bucket_info,
		 const rgw::bucket_log_layout_generation& gen,
		 int shard_id, asio::yield_context y);
  // 兼容无协程的调用者，将向外传播的异常转换为返回码。
  int add_entry(const DoutPrefixProvider *dpp,
		const RGWBucketInfo& bucket_info,
		const rgw::bucket_log_layout_generation& gen,
		int shard_id, optional_yield y) noexcept;
  // 根据桶和桶分片号复现写入时的数据日志路由。
  int get_log_shard_id(rgw_bucket& bucket, int shard_id);
  // 单片分页返回有效记录、片内续读位置和截断标志。
  asio::awaitable<std::tuple<std::vector<rgw_data_change_log_entry>,
			     std::string, bool>>
  list_entries(const DoutPrefixProvider* dpp, int shard, int max_entries,
	       std::string marker);
  // 跨片分页用复合游标保留下一次起读的分片。
  asio::awaitable<std::tuple<std::vector<rgw_data_change_log_entry>,
			     RGWDataChangesLogMarker, bool>>
  list_entries(const DoutPrefixProvider *dpp, int max_entries,
	       RGWDataChangesLogMarker marker);
  // 查询当前写入代的分片头并补齐代号。
  asio::awaitable<RGWDataChangesLogInfo>
  get_info(const DoutPrefixProvider* dpp, int shard_id);
  // 等待指定分片逐代裁剪至传入的标记。
  asio::awaitable<void>
  trim_entries(const DoutPrefixProvider *dpp, int shard_id,
	       std::string_view marker);
  // 由完成句柄异步接收裁剪结果，标记视图本身不拥有字符。
  void trim_entries(const DoutPrefixProvider *dpp, int shard_id,
		    std::string_view marker, librados::AioCompletion* c);
  // 委托后端检查旧代，并通过可选值报告扫描边界。
  asio::awaitable<void>
  trim_generations(const DoutPrefixProvider *dpp,
		   std::optional<uint64_t>& through);
  // 请求代管理器切换写入格式，已有记录仍按所属代解释。
  asio::awaitable<void>
  change_format(const DoutPrefixProvider *dpp, log_type type);
  // 通知开启时把桶分片和代号记入待发送集合。
  void mark_modified(int shard_id, const rgw_bucket_shard& bs, uint64_t gen);
  // 发送方一次接管整批提示，此后新变更进入下一批。
  auto read_clear_modified() {
    // 交换前独占通知表，避免写入者向已取走的批次追加。
    std::unique_lock wl{modified_lock};
    decltype(modified_shards) modified;
    // 交换容器所有权，发送过程无需持有通知表锁。
    modified.swap(modified_shards);
    modified_shards.clear();
    // 调用者取得快照，发送失败不会在此处自动回填。
    return modified;
  }

  // 注册外部持有的桶变更观察者，供桶日志裁剪跟踪活跃桶。
  void set_observer(rgw::BucketChangeObserver *observer) {
    this->observer = observer;
  }

  // 接管桶控制器提供的导出策略回调。
  void set_bucket_filter(decltype(bucket_filter)&& f) {
    bucket_filter = std::move(f);
  }
  // a marker that compares greater than any other
  // 构造覆盖全部后端代的裁剪上界。
  std::string max_marker() const;
  // 生成指定后端代和数据日志分片对应的对象名。
  std::string get_oid(uint64_t gen_id, int shard_id) const;
  // 信号量只按数据日志分片命名，格式切换后仍查同一对象。
  std::string get_sem_set_oid(int shard_id) const;


  // 从给定位置读取一页信号量计数和下一页游标。
  asio::awaitable<std::pair<bc::flat_map<std::string, uint64_t>,
			    std::string>>
  read_sems(int index, std::string cursor);
  // 每个键补写一条变更，解析或提交失败时禁止本页扣减。
  asio::awaitable<bool>
  synthesize_entries(const DoutPrefixProvider* dpp, int index,
		     const bc::flat_map<std::string, uint64_t>& semcount);
  // 向监听者征询占用数，并原地扣除仍在使用的份额。
  asio::awaitable<bool>
  gather_working_sets(const DoutPrefixProvider* dpp,
		      int index,
		      bc::flat_map<std::string, uint64_t>& semcount);
  // 消费剩余键集合，按读取以来的耗时设置扣减保护期。
  asio::awaitable<void>
  decrement_sems(int index,
		 ceph::mono_time fetch_time,
		 bc::flat_map<std::string, uint64_t>&& semcount);
  // 分页恢复单片，补写后才核对活跃引用。
  asio::awaitable<void> recover_shard(const DoutPrefixProvider* dpp, int index);
  // 派发所有分片的恢复任务并等待任务组。
  asio::awaitable<void> recover(const DoutPrefixProvider* dpp);
  // 发出取消并尝试注销监听，不在这里等待三个任务的完成状态。
  asio::awaitable<void> async_shutdown();
  // 阻塞等待已启动的后台任务后关闭后端管理器。
  void blocking_shutdown();

  asio::awaitable<void> admin_sem_list(std::optional<int> req_shard,
				       std::uint64_t max_entries,
				       std::string marker,
				       std::ostream& m,
				       ceph::Formatter& formatter);
  asio::awaitable<void> admin_sem_reset(std::string_view marker,
					std::uint64_t count);
};

// 每个后端实例只负责一代，以引用计数支持跨等待持有。
class RGWDataChangesBE : public boost::intrusive_ref_counter<RGWDataChangesBE> {
protected:
  // 各代通过该客户端访问日志分片。
  neorados::RADOS r;
  // 保存该代对象所在的日志池上下文。
  neorados::IOContext loc;
  // 借用上层服务以复用对象命名规则。
  RGWDataChangesLog& datalog;

  // 取客户端所属上下文供后端使用。
  CephContext* cct{r.cct()};

  // 将本实例的固定代号与调用者指定的分片号组合。
  std::string get_oid(int shard_id) {
    return datalog.get_oid(gen_id, shard_id);
  }
public:
  // 批量容器随格式选择对象类条目向量或队列载荷序列。
  using entries = std::variant<std::vector<cls::log::entry>,
			       std::deque<ceph::buffer::list>>;

  // 数据日志存储代号，用于对象名和外层游标。
  const uint64_t gen_id;

  // 保存该代访问所需的客户端、池位置和上层服务引用。
  RGWDataChangesBE(neorados::RADOS r,
		   neorados::IOContext loc,
		   RGWDataChangesLog& datalog,
		   uint64_t gen_id)
    : r(r), loc(std::move(loc)), datalog(datalog), gen_id(gen_id) {}
  // 最后一个引用释放时按实际后端类型销毁。
  virtual ~RGWDataChangesBE() = default;

  // 按实现所需的批次格式接管一条已编码的变更。
  virtual void prepare(ceph::real_time now, const std::string& key,
		       ceph::buffer::list&& entry, entries& out) = 0;
  // 等待整批提交到指定数据日志分片。
  virtual asio::awaitable<void> push(const DoutPrefixProvider *dpp, int index,
				     entries&& items) = 0;
  // 在有栈协程中追加单条变更，失败由具体调用路径决定如何处理。
  virtual void push(const DoutPrefixProvider *dpp, int index,
		    ceph::real_time now,
		    const std::string& key,
		    ceph::buffer::list&& bl,
		    asio::yield_context y) = 0;
  // 在调用者提供的容量内读取并返回有效子区间和原始游标。
  virtual asio::awaitable<std::tuple<std::span<rgw_data_change_log_entry>,
			  std::string>>
  list(const DoutPrefixProvider* dpp, int shard,
       std::span<rgw_data_change_log_entry> entries, std::string marker) = 0;
  // 查询本代分片末端位置，上层负责添加代号。
  virtual asio::awaitable<RGWDataChangesLogInfo>
  get_info(const DoutPrefixProvider *dpp, int index) = 0;
  // 接受剥离后端代号的片内裁剪标记。
  virtual asio::awaitable<void> trim(const DoutPrefixProvider *dpp, int index,
				     std::string_view marker) = 0;
  // 提供本格式用于整片裁剪的上界。
  virtual std::string_view max_marker() const = 0;
  // 1 on empty, 0 on non-empty, negative on error.
  // 返回布尔判空结果，调用方据此决定是否继续检查下一代。
  virtual asio::awaitable<bool> is_empty(const DoutPrefixProvider *dpp) = 0;
};
