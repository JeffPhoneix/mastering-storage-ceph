// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "svc_bilog_rados.h"
#include "svc_bi_rados.h"
#include "svc_zone.h"

#include "rgw_asio_thread.h"
#include "driver/rados/shard_io.h"
#include "driver/rados/rgw_bilog.h"
#include "driver/rados/rgw_log_backing.h"
#include "cls/rgw/cls_rgw_client.h"
#include "common/async/blocked_completion.h"
#include "common/async/librados_completion.h"

#include <boost/asio/spawn.hpp>
#include <boost/asio/co_spawn.hpp>

#define dout_subsys ceph_subsys_rgw

using namespace std;
using rgwrados::shard_io::Result;
namespace asio = boost::asio;
namespace fifo = neorados::cls::fifo;

// 每个索引分片单独判断裁剪是否结束，已处理的分片无需随其他分片重做。
struct TrimWriter : rgwrados::shard_io::RadosWriter {
  // 借用调用栈上的起点表，按分片取出排除在删除范围外的起始键。
  const BucketIndexShardsManager& start;
  // 终点表独立解析，空终点在索引对象类中延伸到日志键空间末尾。
  const BucketIndexShardsManager& end;

  // 写入器和两张表都由等待批次完成的调用者保持存活。
  TrimWriter(const DoutPrefixProvider& dpp,
             boost::asio::any_io_executor ex,
             librados::IoCtx& ioctx,
             const BucketIndexShardsManager& start,
             const BucketIndexShardsManager& end)
    : RadosWriter(dpp, std::move(ex), ioctx), start(start), end(end)
  {}
  // 首次发送和重新排队后都用同一对边界构造请求。
  void prepare_write(int shard, librados::ObjectWriteOperation& op) override {
    // 对象类从起点之后找首键，非空终点补零后作为开上界，缺少该片终点则一直删到日志区末尾。
    cls_rgw_bilog_trim(op, start.get(shard, ""), end.get(shard, ""));
  }
  // 完成码决定这一片退出、报错或重新进入发送队列。
  Result on_complete(int, boost::system::error_code ec) override {
    // continue trimming until -ENODATA or other error
    // 对象类找不到范围内的键时返回 ENODATA，至此才确认清空。
    if (ec == boost::system::errc::no_message_available) {
      return Result::Success;
    // 调度器保留首个错误，仍等其他分片完成各自的写入和重试。
    } else if (ec) {
      return Result::Error;
    } else {
      // 返回零只说明本轮删除成功，调度器把该片放回队尾，按原边界再探测。
      return Result::Retry;
    }
  }
  void add_prefix(std::ostream& out) const override {
    out << "trim bilog shards: ";
  }
};

// 恢复和停止都沿用普通写判定，成功即结束该片，失败也不由分片调度器重发。
struct StartWriter : rgwrados::shard_io::RadosWriter {
  // 使用本批次的执行器和索引池上下文。
  StartWriter(const DoutPrefixProvider& dpp,
              boost::asio::any_io_executor ex,
              librados::IoCtx& ioctx)
    : RadosWriter(dpp, std::move(ex), ioctx)
  {}
  // 分片由目标对象名确定，操作体无需再带编号。
  void prepare_write(int /*shard*/,
                     librados::ObjectWriteOperation& op) override {
    // 对象类写入 RESYNC 并清除目录头的停止位。
    cls_rgw_bilog_start(op);
  }
  void add_prefix(std::ostream& out) const override {
    out << "start bilog shards: ";
  }
};

// 停止同步与裁剪分开，已有日志仍可供读取。
struct StopWriter : rgwrados::shard_io::RadosWriter {
  // 复用分片调度器选定的执行器和池。
  StopWriter(const DoutPrefixProvider& dpp,
             boost::asio::any_io_executor ex,
             librados::IoCtx& ioctx)
    : RadosWriter(dpp, std::move(ex), ioctx)
  {}
  // 对所有选中对象构造相同的停止操作。
  void prepare_write(int /*shard*/,
                     librados::ObjectWriteOperation& op) override {
    // 对象类写入 SYNCSTOP 并设置目录头的停止位。
    cls_rgw_bilog_stop(op);
  }
  void add_prefix(std::ostream& out) const override {
    out << "stop bilog shards: ";
  }
};


// 把服务依赖保存到索引后端，供后续按代定位。
void RGWSI_BILog_RADOS_InIndex::init(RGWSI_BucketIndex_RADOS *bi_rados_svc,
                                     neorados::RADOS rados_neo_)
{
  // 索引服务由外层管理，此处只借用。
  svc.bi = bi_rados_svc;
  // rados_neo stored on base for rgw_rados.cc access
  // 移入基类存储，供初始化后的访问器解引用。
  rados_neo.emplace(std::move(rados_neo_));
}

// 先核实对象和两端游标，再并发裁剪索引内日志。
int RGWSI_BILog_RADOS_InIndex::log_trim(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id,
    std::string_view start_marker,
    std::string_view end_marker)
{
  // 池上下文和分片对象表必须覆盖所有异步写的执行期。
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;
  // 起止位置分别维护，允许不同分片有不同进度。
  BucketIndexShardsManager start_marker_mgr;
  BucketIndexShardsManager end_marker_mgr;

  // 从请求的日志代还原索引布局，不能直接套用当前桶布局。
  const auto& current_index = rgw::log_to_index_layout(log_layout);
  // 枚举此次允许修改的分片对象。
  int r = svc.bi->open_bucket_index(dpp, bucket_info, shard_id, current_index,
                                    &index_pool, &bucket_objs, nullptr);
  // 打不开目标索引时尚未提交删除。
  if (r < 0) {
    return r;
  }

  // 将裸起点归入指定分片，未指定时裸值归入零号分片。
  r = start_marker_mgr.from_string(start_marker, shard_id);
  // 单片请求携带多个位置等格式冲突直接返回。
  if (r < 0) {
    return r;
  }

  // 终点也必须独立通过分片格式检查。
  r = end_marker_mgr.from_string(end_marker, shard_id);
  // 拒绝解析失败的终点，避免误用空上界扩大裁剪范围。
  if (r < 0) {
    return r;
  }

  // 配置限制同时在途的分片请求数。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 有协程时让出执行权，恢复后再读取汇总错误。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    // 写入器引用本次解析的两张表，重发无需重解游标。
    auto writer = TrimWriter{*dpp, ex, index_pool, start_marker_mgr, end_marker_mgr};
    // 等待各片的完成判定，包括成功删除后发起的再次探测。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时用串行执行器协调分片完成回调。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = TrimWriter{*dpp, ex, index_pool, start_marker_mgr, end_marker_mgr};

    maybe_warn_about_blocking(dpp);
    // 阻塞至批次收尾后才能释放局部写入器。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 返回批次错误，已删除的其他分片数据不会回滚。
  return ceph::from_error_code(ec);
}

// 向该代选中的索引分片发布恢复记录。
int RGWSI_BILog_RADOS_InIndex::log_start(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id)
{
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;
  // 用日志代定位恢复标记所属的索引代。
  const auto& current_index = rgw::log_to_index_layout(log_layout);
  // 负分片号让索引服务展开全部目标。
  int r = svc.bi->open_bucket_index(dpp, bucket_info, shard_id, current_index,
                                    &index_pool, &bucket_objs, nullptr);
  // 对象定位失败时不启动写入。
  if (r < 0) {
    return r;
  }

  // 限制并发写数，分片总数可以超过此值。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 在调用者协程中等待本批恢复操作。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    // 每个目标都由同一个写入器生成恢复请求。
    auto writer = StartWriter{*dpp, ex, index_pool};
    // 等到写请求收尾，不等待远端重放。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 同步调用借系统执行器串行处理调度状态。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = StartWriter{*dpp, ex, index_pool};

    maybe_warn_about_blocking(dpp);
    // 阻塞路径也遵守同一并发上限。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 将批次完成码转换成服务接口的负错误码。
  return ceph::from_error_code(ec);
}

// 在选定索引分片上设置停止状态并留下可读取的控制记录。
int RGWSI_BILog_RADOS_InIndex::log_stop(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id)
{
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;
  // 停止位属于日志代对应的目录头。
  const auto& current_index = rgw::log_to_index_layout(log_layout);
  // 先确定写入对象，避免把分片号当作对象名。
  int r = svc.bi->open_bucket_index(dpp, bucket_info, shard_id, current_index,
                                    &index_pool, &bucket_objs, nullptr);
  // 定位失败直接上报，尚未修改停止位。
  if (r < 0) {
    return r;
  }

  // 按索引服务配置限制在途停止请求。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 协程路径允许等待期间执行其他工作。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    // 以停止写入器替换恢复写入器，沿用同一分片调度。
    auto writer = StopWriter{*dpp, ex, index_pool};
    // 完成范围只覆盖本地索引写。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时让回调在同一个串行执行器上推进。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = StopWriter{*dpp, ex, index_pool};

    maybe_warn_about_blocking(dpp);
    // 等待完成再离开作用域，保持池上下文有效。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 返回错误时其他分片可能已写入停止标记。
  return ceph::from_error_code(ec);
}

// 把十进制分片号和片内位置拼成一条带来源的记录标识。
static void build_bucket_index_marker(const string& shard_id_str,
                                      const string& shard_marker,
                                      string *marker) {
  // 允许调用者省略输出，提供缓冲时覆盖原内容。
  if (marker) {
    *marker = shard_id_str;
    // 使用与分片游标解析器一致的键值分隔符。
    marker->append(BucketIndexShardsManager::KEY_VALUE_SEPARATOR);
    marker->append(shard_marker);
  }
}

// 每片独立预取，待所有读结束后由上层合并。
struct LogReader : rgwrados::shard_io::RadosReader {
  // 只读借用本页起点，预取本身不推进对外游标。
  const BucketIndexShardsManager& start;
  // 单片最多预取的记录条数，合并时还会限制总数。
  uint32_t max;
  // 解码结果写到调用者的表中，按分片隔离。
  std::map<int, cls_rgw_bi_log_list_ret>& logs;

  // 将输入位置和输出表绑定到同一批读取。
  LogReader(const DoutPrefixProvider& dpp, boost::asio::any_io_executor ex,
            librados::IoCtx& ioctx, const BucketIndexShardsManager& start,
            uint32_t max, std::map<int, cls_rgw_bi_log_list_ret>& logs)
    : RadosReader(dpp, std::move(ex), ioctx),
      start(start), max(max), logs(logs)
  {}
  // 为当前对象建立独立的结果槽。
  void prepare_read(int shard, librados::ObjectReadOperation& op) override {
    auto& result = logs[shard];
    // 未记录过位置的分片从空游标开始读取。
    cls_rgw_bilog_list(op, start.get(shard, ""), max, &result, nullptr);
  }
  void add_prefix(std::ostream& out) const override {
    out << "list bilog shards: ";
  }
};

// 在日志代指向的索引对象上并发收集各片的一页。
static int bilog_list(const DoutPrefixProvider* dpp, optional_yield y,
                      RGWSI_BucketIndex_RADOS* svc_bi,
                      const RGWBucketInfo& bucket_info,
                      const rgw::bucket_log_layout_generation& log_layout,
                      const BucketIndexShardsManager& start,
                      int shard_id, uint32_t max,
                      std::map<int, cls_rgw_bi_log_list_ret>& logs)
{
  librados::IoCtx index_pool;
  map<int, string> oids;
  // 旧代日志仍按旧索引布局寻址。
  const auto& current_index = rgw::log_to_index_layout(log_layout);
  // 取得池及分片号到对象名的映射。
  int r = svc_bi->open_bucket_index(dpp, bucket_info, shard_id, current_index, &index_pool, &oids, nullptr);
  // 定位错误直接传给分页入口。
  if (r < 0) {
    return r;
  }

  // 同时读取多少个分片与每页条数分别受限。
  const size_t max_aio = dpp->get_cct()->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 复用调用协程的执行器等待分片结果。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    // 读取器只持有结果表引用，表由外层合并逻辑持有。
    auto reader = LogReader{*dpp, ex, index_pool, start, max, logs};

    // 等待异步解码完成后才可遍历各片列表。
    rgwrados::shard_io::async_reads(reader, oids, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 非协程入口用串行执行器管理读请求。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto reader = LogReader{*dpp, ex, index_pool, start, max, logs};

    maybe_warn_about_blocking(dpp);
    // 阻塞等待防止读取器先于回调销毁。
    rgwrados::shard_io::async_reads(reader, oids, max_aio,
                                    ceph::async::use_blocked[ec]);
  }
  // 任何读取错误都会阻止上层合并残缺页面。
  return ceph::from_error_code(ec);
}

// 轮询各片的预取结果，仅为实际交付的记录推进位置。
int RGWSI_BILog_RADOS_InIndex::log_list(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id, string& marker, uint32_t max,
    std::list<rgw_bi_log_entry>& result, bool *truncated)
{
  ldpp_dout(dpp, 20) << __func__ << ": " << bucket_info.bucket
                     << " marker " << marker << " shard_id=" << shard_id
                     << " max " << max << dendl;
  // 清除上次结果，解析失败也不会留下旧页。
  result.clear();

  BucketIndexShardsManager marker_mgr;
  // 此标志只检查是否显式指定分片，与桶的实际分片数无关。
  const bool has_shards = (shard_id >= 0);
  // If there are multiple shards for the bucket index object, the marker
  // should have the pattern '{shard_id_1}#{shard_marker_1},{shard_id_2}#
  // {shard_marker_2}...', if there is no sharding, the bi_log_list should
  // only contain one record, and the key is the bucket instance id.
  // 将输入位置拆开供各片独立续读。
  int r = marker_mgr.from_string(marker, shard_id);
  // 游标与分片选择冲突时不发起读取。
  if (r < 0) {
    return r;
  }

  std::map<int, cls_rgw_bi_log_list_ret> bi_log_lists;
  // 每片都可预取至多 max 条，尚未分配全局页内名额。
  r = bilog_list(dpp, y, svc.bi, bucket_info, log_layout, marker_mgr,
                 shard_id, max, bi_log_lists);
  // 失败时不把部分预取结果当作一页返回。
  if (r < 0) {
    return r;
  }

  // 两张同键表分别记录下一条和片尾，便于逐轮推进。
  map<int, list<rgw_bi_log_entry>::iterator> vcurrents;
  map<int, list<rgw_bi_log_entry>::iterator> vends;
  // 调用方需要截断信息时先清除旧值。
  if (truncated) {
    *truncated = false;
  }
  // 为每个分片保存独立迭代区间。
  for (auto& [sid, shard_result] : bi_log_lists) {
    vcurrents[sid] = shard_result.entries.begin();
    vends[sid] = shard_result.entries.end();
    // 任一底层读取未到末尾，合并页就仍可续读。
    if (truncated) {
      *truncated = (*truncated || shard_result.truncated);
    }
  }

  size_t total = 0;
  bool has_more = true;
  // 页未满且上一轮取得过条目时才继续扫描。
  while (total < max && has_more) {
    // 先假定本轮没有进展，所有片耗尽即可退出。
    has_more = false;
    auto viter = vcurrents.begin();
    auto eiter = vends.begin();
    // 每轮按分片号各取至多一条，不按跨片时间排序。
    for (; total < max && viter != vcurrents.end(); ++viter, ++eiter) {
      // 起点与终点表必须由相同分片集合构建。
      assert(eiter != vends.end());
      int sid = viter->first;
      auto& liter = viter->second;
      // 跳过已耗尽的片，给其他片保留名额。
      if (liter == eiter->second) {
        continue;
      }
      rgw_bi_log_entry& entry = *liter;
      // 指定分片时先把分片号编码进对外条目标识。
      if (has_shards) {
        char buf[16];
        snprintf(buf, sizeof(buf), "%d", sid);
        string tmp_id;
        // 先写临时串，避免覆盖作为输入的原标识。
        build_bucket_index_marker(buf, entry.id, &tmp_id);
        entry.id.swap(tmp_id);
      }
      // 此处保存的是改写后的标识，后续序列化还会添加分片号。
      marker_mgr.add(sid, entry.id);
      // 只有加入结果的记录才计入全局限额。
      result.push_back(entry);
      total++;
      // 记录本轮有进展，并仅推进当前片迭代器。
      has_more = true;
      ++liter;
    }
  }

  // 即使底层未截断，预取后未装入本页的记录也需续读。
  if (truncated) {
    // 逐片比较消费位置和预取终点。
    for (auto viter = vcurrents.begin(), eiter = vends.begin();
         viter != vcurrents.end(); ++viter, ++eiter) {
      assert(eiter != vends.end());
      *truncated = (*truncated || (viter->second != eiter->second));
    }
  }

  // Refresh marker, if there are multiple shards, the output will look like
  // '{shard_oid_1}#{shard_marker_1},{shard_oid_2}#{shard_marker_2}...',
  // if there is no sharding, then simply marker (without oid) is returned
  // 显式查询第 3 片时，条目 3#x 会序列化为 3#3#x，REST 列举随后用末条的 3#x 覆盖它。
  if (has_shards) {
    marker_mgr.to_string(&marker);
  // 未指定分片时只取末条标识，空页保留输入游标。
  } else if (!result.empty()) {
    marker = result.rbegin()->id;
  }

  return 0;
}

// 从目录头读取各片曾记录的最大位置，不扫描剩余日志。
int RGWSI_BILog_RADOS_InIndex::get_log_status(
    const DoutPrefixProvider *dpp,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id,
    map<int, string> *markers,
    optional_yield y)
{
  vector<rgw_bucket_dir_header> headers;
  map<int, string> bucket_instance_ids;
  // 目录头与对应代的索引分片一一对应。
  const auto& current_index = rgw::log_to_index_layout(log_layout);
  // 同时取得头数组和可还原分片号的实例表。
  int r = svc.bi->cls_bucket_head(dpp, bucket_info, current_index, shard_id,
                                   &headers, &bucket_instance_ids, y);
  // 读头失败时不填充输出表。
  if (r < 0) {
    return r;
  }

  // 依赖两组结果等长才能同步迭代。
  ceph_assert(headers.size() == bucket_instance_ids.size());

  auto iter = headers.begin();
  auto viter = bucket_instance_ids.begin();
  // 按头数组与实例表的对应顺序提取最大标记。
  for (; iter != headers.end(); ++iter, ++viter) {
    // 单片请求直接沿用显式编号。
    if (shard_id >= 0) {
      (*markers)[shard_id] = iter->max_marker;
    } else {
      // 整代查询从实例表恢复各头所属的分片。
      (*markers)[viter->first] = iter->max_marker;
    }
  }

  return 0;
}

// FIFO backend
// ------------
// FIFO bilog objects are stored in the log pool and the shard count for an active
// generation is stored in log_layout.layout.fifo.num_shards and chosen at
// bucket creation/reshard time via bilog_shards_for_index().
//
// FIFO objects are created lazily on the first write. callers just construct a
// LazyFIFO and call list/trim/etc.
//
// Marker format
// -------------
// raw FIFO markers are strings like "00000001".
// when a bucket has multiple shards, callers of log_list expect
// markers of the form "<shard_id>#<raw_marker>" (e.g. "3#00000001") — the
// same format used by the InIndex backend. we build those in log_entry.id
// via build_bucket_index_marker()

// 为独立队列后端接入区域配置和异步客户端。
void RGWSI_BILog_RADOS_FIFO::init(RGWSI_BucketIndex_RADOS *bi_rados_svc,
                                   neorados::RADOS rados_neo_)
{
  // 保留索引服务指针以查询日志池，队列内容不写入桶目录。
  bi_ = bi_rados_svc;
  // 客户端由后端持有，供延迟打开队列时使用。
  rados_neo.emplace(std::move(rados_neo_));
}

// 用同一条恢复记录逐片通知后续日志消费者。
int RGWSI_BILog_RADOS_FIFO::log_start(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id)
{
  // push a CLS_RGW_OP_RESYNC entry to each shard to
  // clear the syncstopped state and resume sync.
  librados::IoCtx log_ioctx;
  // 从本区域配置确定独立日志池。
  const auto& zone_params = bi_->svc.zone->get_zone_params();
  // 打开日志池并取得可传给异步客户端的池编号。
  int r = rgw_init_ioctx(dpp, bi_->rados, zone_params.log_pool, log_ioctx,
                         true, false);
  // 池不可用时没有任何分片收到控制记录。
  if (r < 0) {
    return r;
  }
  neorados::IOContext neo_loc(log_ioctx.get_id());

  // 分片范围取自日志布局，编号空间与桶实例及日志代绑定。
  const auto& fifo_layout = log_layout.layout.fifo;
  const std::string& bucket_id = bucket_info.bucket.bucket_id;
  const uint64_t log_gen = log_layout.gen;

  // 非负编号只写一个队列，负值遍历布局记录的全部分片。
  const int first = (shard_id >= 0) ? shard_id : 0;
  const int last  = (shard_id >= 0) ? shard_id
                                     : static_cast<int>(fifo_layout.num_shards) - 1;

  rgw_bi_log_entry entry;
  // 恢复标记是已完成的控制事件，无需等待对象操作提交。
  entry.op = CLS_RGW_OP_RESYNC;
  entry.state = CLS_RGW_STATE_COMPLETE;
  // 所有分片复用同一事件时间和编码内容。
  entry.timestamp = ceph::real_clock::now();
  ceph::buffer::list bl;
  encode(entry, bl);

  int ret = 0;
  // 逐片等待写入，某片失败后仍访问下一片。
  for (int sid = first; sid <= last; ++sid) {
    // 对象名包含实例和代，避免与重建桶或旧队列混淆。
    const std::string fifo_oid = bilog_fifo_oid(bucket_id, log_gen, sid);
    // 直到首次操作才初始化该队列。
    LazyFIFO lf(*rados_neo, fifo_oid, neo_loc);
    try {
      // 有协程时直接等待追加完成。
      if (y) {
        lf.push(dpp, bl, y.get_yield_context());
      } else {
        maybe_warn_about_blocking(dpp);
        // 无协程时启动内部协程并阻塞，引用的队列和缓冲区在此期间有效。
        asio::spawn(
            rados_neo->get_executor(),
            [&](asio::yield_context inner_y) {
              lf.push(dpp, bl, inner_y);
            },
            ceph::async::use_blocked);
      }
    // 将当前片的异常转换为错误码，保留其他片已追加的记录。
    } catch (const boost::system::system_error& e) {
      ldpp_dout(dpp, 1) << __func__ << ": FIFO push RESYNC on " << fifo_oid
                        << " shard=" << sid << " failed: " << e.what() << dendl;
      // 后续成功不会清零，多个失败只返回最后一个错误。
      ret = ceph::from_error_code(e.code());
    }
  }
  return ret;
}

// 将停止事件放入队列，消费端读到它时截断本轮处理范围。
int RGWSI_BILog_RADOS_FIFO::log_stop(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id)
{
  // push a CLS_RGW_OP_SYNCSTOP control entry to each shard
  // to detect the stop and transition to StateStopped.
  librados::IoCtx log_ioctx;
  // 停止标记也写入区域日志池。
  const auto& zone_params = bi_->svc.zone->get_zone_params();
  // 先取得旧客户端的池上下文，再用池号构造异步位置。
  int r = rgw_init_ioctx(dpp, bi_->rados, zone_params.log_pool, log_ioctx,
                         true, false);
  // 开池失败时无法向任何队列追加。
  if (r < 0) {
    return r;
  }
  neorados::IOContext neo_loc(log_ioctx.get_id());

  // 使用待停止日志代自己的分片数和实例标识。
  const auto& fifo_layout = log_layout.layout.fifo;
  const std::string& bucket_id = bucket_info.bucket.bucket_id;
  const uint64_t log_gen = log_layout.gen;

  // 指定单片时首尾相同，整代时从零开始。
  const int first = (shard_id >= 0) ? shard_id : 0;
  const int last  = (shard_id >= 0) ? shard_id
                                     : static_cast<int>(fifo_layout.num_shards) - 1;

  rgw_bi_log_entry entry;
  // 标为已完成，使消费者可直接识别停止边界。
  entry.op = CLS_RGW_OP_SYNCSTOP;
  entry.state = CLS_RGW_STATE_COMPLETE;
  // 在循环前编码，所有片共享同一停止时间。
  entry.timestamp = ceph::real_clock::now();
  ceph::buffer::list bl;
  encode(entry, bl);

  int ret = 0;
  // 分片独立追加，不构成跨片事务。
  for (int sid = first; sid <= last; ++sid) {
    // 代号参与队列命名，只影响目标代。
    const std::string fifo_oid = bilog_fifo_oid(bucket_id, log_gen, sid);
    LazyFIFO lf(*rados_neo, fifo_oid, neo_loc);
    try {
      // 在调用协程内等该片的停止记录写完。
      if (y) {
        lf.push(dpp, bl, y.get_yield_context());
      } else {
        maybe_warn_about_blocking(dpp);
        // 阻塞到内部协程退出，再销毁本轮队列包装对象。
        asio::spawn(
            rados_neo->get_executor(),
            [&](asio::yield_context inner_y) {
              lf.push(dpp, bl, inner_y);
            },
            ceph::async::use_blocked);
      }
    // 单片异常不撤回已发布的停止事件。
    } catch (const boost::system::system_error& e) {
      ldpp_dout(dpp, 1) << __func__ << ": FIFO push SYNCSTOP on " << fifo_oid
                        << " shard=" << sid << " failed: " << e.what() << dendl;
      // 只保留最后一个错误码，调用方无法由此区分哪些分片已成功。
      ret = ceph::from_error_code(e.code());
    }
  }
  return ret;
}

// 从队列前端裁剪至各自终点，调用方传入的起点不参与定位。
int RGWSI_BILog_RADOS_FIFO::log_trim(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id,
    std::string_view start_marker,
    std::string_view end_marker)
{
  // discard all FIFO entries up to (but not including) end_marker from every
  // relevant shard.  start_marker is intentionally unused: FIFO trim always
  // progresses from the tail and cls_fifo tracks what has already been
  // trimmed internally, so there is no need to pass a lower bound.
  //
  // end_marker is a BucketIndexShardsManager composite string of the form
  // "<sid>#<raw>,...".  We look up each shard's raw marker
  // with end_marker_mgr.get(sid, "").  Shards absent from the composite
  // string are skipped (their per-shard marker is empty).
  //
  // LazyFIFO::trim(inclusive=false) trims everything *before* the given
  // marker, consistent with InIndex bilog semantics where the end marker
  // itself is not removed.
  // 空终点直接成功，不会清空整代。
  if (end_marker.empty()) {
    return 0;
  }

  librados::IoCtx log_ioctx;
  // 队列与索引对象可能位于不同池，按日志池寻址。
  const auto& zone_params = bi_->svc.zone->get_zone_params();
  int r = rgw_init_ioctx(dpp, bi_->rados, zone_params.log_pool, log_ioctx,
                         true, false);
  // 初始化失败发生在任何分片修改之前。
  if (r < 0) {
    return r;
  }
  neorados::IOContext neo_loc(log_ioctx.get_id());

  // 固定此次裁剪的桶实例、日志代及分片布局。
  const auto& fifo_layout = log_layout.layout.fifo;
  const std::string& bucket_id = bucket_info.bucket.bucket_id;
  const uint64_t log_gen = log_layout.gen;

  BucketIndexShardsManager end_marker_mgr;
  // 将复合终点拆为各队列可直接使用的原始位置。
  r = end_marker_mgr.from_string(end_marker, shard_id);
  // 格式错误时不尝试按部分解析结果删除。
  if (r < 0) {
    return r;
  }

  // 只在指定片或该代的完整编号范围内查找终点。
  const int first = (shard_id >= 0) ? shard_id : 0;
  const int last  = (shard_id >= 0) ? shard_id
                                     : static_cast<int>(fifo_layout.num_shards) - 1;
  int ret = 0;
  // 逐片独立回收，各片可以处于不同消费进度。
  for (int sid = first; sid <= last; ++sid) {
    const std::string shard_end = end_marker_mgr.get(sid, "");
    // 没有终点的分片缺少回收依据，保持原样。
    if (shard_end.empty()) {
      continue;
    }
    // 仅给有终点的分片构造队列对象。
    const std::string fifo_oid = bilog_fifo_oid(bucket_id, log_gen, sid);
    LazyFIFO lf(*rados_neo, fifo_oid, neo_loc);
    try {
      // 下层参数名为 exclusive，传入假值会把有效终点记录也裁掉。
      if (y) {
        lf.trim(dpp, shard_end, false /* inclusive */, y.get_yield_context());
      } else {
        maybe_warn_about_blocking(dpp);
        // 无外层协程时同步等待相同的包含终点操作。
        asio::spawn(
            rados_neo->get_executor(),
            [&](asio::yield_context inner_y) {
              lf.trim(dpp, shard_end, false /* inclusive */, inner_y);
            },
            ceph::async::use_blocked);
      }
    // 捕获分片错误后继续循环，本次调用不会立即重试该片。
    } catch (const boost::system::system_error& e) {
      // log and continue trimming remaining shards; trim is best-effort and
      // the trim cycle will retry any skipped shards on its next iteration.
      ldpp_dout(dpp, 5) << __func__ << ": FIFO trim on " << fifo_oid
                        << " shard=" << sid << " failed: " << e.what()
                        << " (continuing)" << dendl;
      // 汇总值保留最后一次失败，成功片的删除已经生效。
      ret = ceph::from_error_code(e.code());
    }
  }
  return ret;
}

// 周期裁剪跳过空位置和最大值哨兵，这里按传入位置异步裁剪单片，不再拆分复合游标。
int RGWSI_BILog_RADOS_FIFO::trim_shard(
    const DoutPrefixProvider* dpp,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id,
    std::string_view marker,
    librados::AioCompletion* c)
{
  librados::IoCtx log_ioctx;
  // 先同步取得日志池编号，再创建异步任务。
  const auto& zone_params = bi_->svc.zone->get_zone_params();
  int r = rgw_init_ioctx(dpp, bi_->rados, zone_params.log_pool, log_ioctx,
                         true, false);
  // 此时尚未提交协程，调用者应直接处理负返回值。
  if (r < 0) {
    return r;
  }
  neorados::IOContext neo_loc(log_ioctx.get_id());
  // 这里接收确切分片号，不展开整代。
  const std::string fifo_oid = bilog_fifo_oid(
      bucket_info.bucket.bucket_id, log_layout.gen, shard_id);
  // 共享所有权让队列跨越当前栈帧存活。
  auto lf = std::make_shared<LazyFIFO>(*rados_neo, fifo_oid, neo_loc);
  // 将队列和位置按值交给协程，日志前缀指针仍由外部保证有效。
  asio::co_spawn(
      rados_neo->get_executor(),
      [](std::shared_ptr<LazyFIFO> lf, const DoutPrefixProvider* dpp,
         std::string marker_str) -> asio::awaitable<void> {
        // 与同步入口一样，非排他裁剪包含指定位置。
        co_return co_await lf->trim(dpp, marker_str, false);
      // 把借用的字符串视图复制成协程持有的字符串。
      }(lf, dpp, std::string{marker}),
      // 适配器持有完成对象的内部引用，协程结束时先写入结果，再回调并释放引用。
      c);
  // 零只表示已提交，父协程收集完成码时容忍分片已不存在，其他错误需排空子任务后上报。
  return 0;
}

// 为已退役的 FIFO 日志代异步清理所有队列及分段。
int RGWSI_BILog_RADOS_FIFO::remove_log_shards(
    const DoutPrefixProvider* dpp,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    librados::AioCompletion* c)
{
  librados::IoCtx log_ioctx;
  const auto& zone_params = bi_->svc.zone->get_zone_params();
  // 开池是提交前的同步步骤。
  int r = rgw_init_ioctx(dpp, bi_->rados, zone_params.log_pool, log_ioctx,
                         true, false);
  // 定位失败直接返回，不依赖异步通知。
  if (r < 0) {
    return r;
  }
  neorados::IOContext neo_loc(log_ioctx.get_id());
  // 按待删除代的布局计算队列数量。
  const int n = static_cast<int>(rgw::num_shards(log_layout.layout.fifo));
  // 复制客户端、池位置和桶实例标识，使任务不依赖调用者的桶信息引用。
  asio::co_spawn(
      rados_neo->get_executor(),
      [](neorados::RADOS neo, neorados::IOContext neo_loc,
         const DoutPrefixProvider* dpp,
         std::string bucket_id, uint64_t gen, int n) -> asio::awaitable<void> {
        // 等待整代清理流程返回，末参数为假表示零号分片也要删除。
        co_return co_await log_remove(
            dpp, std::move(neo), neo_loc, n,
            // 对象名生成器借用外层协程持有的实例字符串。
            [&bucket_id, gen](int shard_id) {
              return bilog_fifo_oid(bucket_id, gen, shard_id);
            },
            false);
      }(*rados_neo, neo_loc, dpp,
        std::string{bucket_info.bucket.bucket_id}, log_layout.gen, n),
      // log_remove 复用错误码，后续删除成功可能覆盖分段删除错误，完成通知只反映协程最终结果。
      c);
  // 此处返回时旧代对象可能仍在删除中。
  return 0;
}

// 按分片号依次取一批记录，以原始队列位置维护每片续读进度。
int RGWSI_BILog_RADOS_FIFO::log_list(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id, string& marker, uint32_t max,
    std::list<rgw_bi_log_entry>& result, bool *truncated)
{
  // read up to `max` bilog entries across all relevant shards starting after
  // `marker`. shards are visited in ascending shard-id order (shard_oids is a
  // std::map). entries from each shard are appended consecutively
  ldpp_dout(dpp, 20) << __func__ << ": " << bucket_info.bucket
                     << " marker " << marker << " shard_id=" << shard_id
                     << " max " << max << dendl;
  // 重置本页结果，允许省略截断标志。
  result.clear();
  if (truncated) {
    *truncated = false;
  }
  // 零条预算不读队列，也不改写输入游标。
  if (max == 0) {
    return 0;
  }

  librados::IoCtx log_ioctx;
  const auto& zone_params = bi_->svc.zone->get_zone_params();
  // 使用日志池编号建立队列访问位置。
  int r = rgw_init_ioctx(dpp, bi_->rados, zone_params.log_pool, log_ioctx,
                         true, false);
  // 打不开池时返回错误，不能据此判定队列为空。
  if (r < 0) {
    return r;
  }
  neorados::IOContext neo_loc(log_ioctx.get_id());

  // 以该代记录的队列布局构造目标集合。
  const auto& fifo_layout = log_layout.layout.fifo;
  const std::string& bucket_id = bucket_info.bucket.bucket_id;
  const uint64_t log_gen = log_layout.gen;

  // build a shard_id → fifo_oid map directly from the bilog layout.
  std::map<int, std::string> shard_oids;
  {
    // 单片请求仅生成一个对象名。
    const int first = (shard_id >= 0) ? shard_id : 0;
    const int last  = (shard_id >= 0) ? shard_id
                                       : static_cast<int>(fifo_layout.num_shards) - 1;
    // 有序表决定页内分片的访问顺序。
    for (int sid = first; sid <= last; ++sid) {
      shard_oids[sid] = bilog_fifo_oid(bucket_id, log_gen, sid);
    }
  }

  BucketIndexShardsManager marker_mgr;
  // 先恢复各片位置，再开始读取，避免重复消费已有进度。
  r = marker_mgr.from_string(marker, shard_id);
  // 解析失败不覆盖调用者的游标。
  if (r < 0) {
    return r;
  }

  uint32_t total = 0;
  // 每片至多读取一次，前面的片可能用完整页预算。
  for (auto& [sid, oid] : shard_oids) {
    // 仍有未访问的片时保守标记截断，无需先探测它是否为空。
    if (total >= max) {
      if (truncated) {
        *truncated = true;
      }
      break;
    }

    // 单片单批上限为一百二十八条，页更大也不会在本轮重复读取该片。
    static constexpr uint32_t FIFO_BATCH_SIZE = 128;
    // 缓冲区按本页剩余条数与批次上限中的较小值分配。
    const uint32_t fetch = std::min<uint32_t>(max - total, FIFO_BATCH_SIZE);
    std::vector<fifo::entry> entries_buf(fetch);
    const std::string& fifo_oid = oid;  // oid is already bilog_fifo_oid(bucket_id, log_gen, sid)
    LazyFIFO lf(*rados_neo, fifo_oid, neo_loc);
    // raw per-shard resume marker. empty string means from the beginning.
    // 查不到该片位置时从可见队首开始。
    std::string shard_marker = marker_mgr.get(sid, "");
    // next_marker is returned by LazyFIFO::list when more entries exist
    // beyond the batch
    // 可选值表示还有下一批，实际交付位置另行记录。
    std::optional<std::string> next_marker;
    // 返回视图借用本轮缓冲区，必须在循环结束前完成解码。
    std::span<fifo::entry> got;

    try {
      // 协程直接接收有效记录视图和续页提示。
      if (y) {
        std::tie(got, next_marker) =
            lf.list(dpp, shard_marker, std::span{entries_buf},
                    y.get_yield_context());
      } else {
        maybe_warn_about_blocking(dpp);
        // 阻塞路径等待内部协程填好两个输出后再遍历。
        asio::spawn(
            rados_neo->get_executor(),
            [&](asio::yield_context inner_y) {
              std::tie(got, next_marker) =
                  lf.list(dpp, shard_marker, std::span{entries_buf}, inner_y);
            },
            ceph::async::use_blocked);
      }
    // 读取失败直接退出，前面已填入的结果不能视为完整页。
    } catch (const boost::system::system_error& e) {
      ldpp_dout(dpp, 5) << __func__ << ": FIFO list on " << fifo_oid
                        << " failed: " << e.what() << dendl;
      return ceph::from_error_code(e.code());
    }

    // 只解码队列实际填入的元素，跳过缓冲区空余部分。
    for (auto& entry : got) {
      // each FIFO entry is an encoded rgw_bi_log_entry.
      rgw_bi_log_entry log_entry;
      try {
        auto p = entry.data.cbegin();
        // 载荷还原日志语义，续读位置来自队列本身。
        decode(log_entry, p);
      // 坏记录使整次读取报错，外部游标尚未更新。
      } catch (const ceph::buffer::error& e) {
        ldpp_dout(dpp, 0) << __func__ << ": failed to decode bilog entry from "
                          << fifo_oid << ": " << e.what() << dendl;
        return -EIO;
      }
      // build the composite id returned to the caller. multi-shard queries
      // require "<sid>#<raw>". single-shard queries use the raw marker directly.
      // 实际按是否显式传入分片号决定前缀，非负编号才加前缀。
      if (shard_id >= 0) {
        char buf[16];
        snprintf(buf, sizeof(buf), "%d", sid);
        std::string prefixed;
        // 组合对外标识时保留原始队列位置供分页使用。
        build_bucket_index_marker(buf, entry.marker, &prefixed);
        log_entry.id = std::move(prefixed);
      } else {
        // 负分片号查询直接暴露片内位置。
        log_entry.id = entry.marker;
      }
      // track the raw FIFO marker.
      // marker_mgr.to_string() will prepend the shard prefix.
      // 保存未加前缀的位置，序列化时再统一添加编号。
      marker_mgr.add(sid, entry.marker);
      // 交付一条已解码记录并扣减全局剩余名额。
      result.push_back(std::move(log_entry));
      ++total;
    }
    // 任何一片还有后续批次都要保留截断信号。
    if (next_marker && truncated) {
      *truncated = true;
    }
  }

  // always encode per-shard positions using the marker format
  // ("0#<xxx>,1#<xxx>,..."). using a raw FIFO marker (no shard prefix) here
  // would cause from_string() to assign it to shard 0 only, causing all other
  // shards to restart from the beginning on the next paginated call.
  // 成功后统一输出各片位置，未读取的已有位置仍保留。
  marker_mgr.to_string(&marker);

  return 0;
}

// 查询队列末条位置，为每片提供独立的日志上界。
int RGWSI_BILog_RADOS_FIFO::get_log_status(
    const DoutPrefixProvider *dpp,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id,
    map<int, string> *markers,
    optional_yield y)
{
  // returns the marker of the most recently pushed entry in each shard FIFO.
  // callers (e.g. radosgw-admin bilog status, bilog trim logic) use this as
  // the upper bound for a subsequent log_trim() call.
  //
  // LazyFIFO::last_entry_info() reads the FIFO tail pointer and returns a
  // tuple<marker, timestamp>.

  // if a FIFO object does not yet exist for a shard (new bucket with no
  // operations logged), last_entry_info() returns an empty marker string.
  // the caller should treat an empty marker as nothing to trim.

  librados::IoCtx log_ioctx;
  const auto& zone_params = bi_->svc.zone->get_zone_params();
  // 先打开区域日志池以定位 FIFO 对象。
  int r = rgw_init_ioctx(dpp, bi_->rados, zone_params.log_pool, log_ioctx,
                         true, false);
  // 开池失败不能解释成所有分片均无记录。
  if (r < 0) {
    return r;
  }
  neorados::IOContext neo_loc(log_ioctx.get_id());

  // 状态查询也以请求指定的日志代为准。
  const auto& fifo_layout = log_layout.layout.fifo;
  const std::string& bucket_id = bucket_info.bucket.bucket_id;
  const uint64_t log_gen = log_layout.gen;

  std::map<int, std::string> shard_oids;
  {
    // 负编号展开整代，显式编号只查询对应队列。
    const int first = (shard_id >= 0) ? shard_id : 0;
    const int last  = (shard_id >= 0) ? shard_id
                                       : static_cast<int>(fifo_layout.num_shards) - 1;
    // 将每片与其队列名配对，供结果按编号回填。
    for (int sid = first; sid <= last; ++sid) {
      shard_oids[sid] = bilog_fifo_oid(bucket_id, log_gen, sid);
    }
  }

  // 逐片查询尾位置，各次读取不构成同一时刻的快照。
  for (auto& [sid, oid] : shard_oids) {
    const std::string& fifo_oid = oid;  // oid is already bilog_fifo_oid(bucket_id, log_gen, sid)
    LazyFIFO lf(*rados_neo, fifo_oid, neo_loc);
    try {
      // 将两种等待方式统一成位置和时间戳二元组。
      auto get_info = [&]() -> std::tuple<std::string, ceph::real_time> {
        // 协程路径直接等待末条信息。
        if (y) {
          return lf.last_entry_info(dpp, y.get_yield_context());
        } else {
          maybe_warn_about_blocking(dpp);
          std::tuple<std::string, ceph::real_time> result;
          // 非协程路径阻塞到局部结果已被赋值。
          asio::spawn(
              rados_neo->get_executor(),
              [&](asio::yield_context inner_y) {
                result = lf.last_entry_info(dpp, inner_y);
              },
              ceph::async::use_blocked);
          return result;
        }
      };
      // 只向调用者交付位置，忽略事件时间。
      (*markers)[sid] = std::get<0>(get_info());
    // 任一片查询失败即返回，输出表可能已有前面分片的值。
    } catch (const boost::system::system_error& e) {
      ldpp_dout(dpp, 5) << __func__ << ": FIFO last_entry_info on "
                        << fifo_oid << " failed: " << e.what() << dendl;
      return ceph::from_error_code(e.code());
    }
  }

  return 0;
}

// ── BackendDispatcher ─────────────────────────────────────────────────────────

// 两个后端随分派器一起构造，使用相同的网关上下文。
RGWSI_BILog_RADOS_BackendDispatcher::RGWSI_BILog_RADOS_BackendDispatcher(
    CephContext *cct)
  : RGWSI_BILog_RADOS(cct),
    backend_inindex(cct),
    backend_fifo(cct)
{
}

// 一次装配同时满足外部客户端访问和两种布局的读写需要。
void RGWSI_BILog_RADOS_BackendDispatcher::init(
    RGWSI_BucketIndex_RADOS *bi_rados_svc, neorados::RADOS rados_neo_)
{
  // 分派器自己也保留客户端，供基类访问器使用。
  rados_neo.emplace(rados_neo_);
  // 先复制给索引后端，最后再移入队列后端。
  backend_inindex.init(bi_rados_svc, rados_neo_);
  backend_fifo.init(bi_rados_svc, std::move(rados_neo_));
}

// 每次调用重新按传入日志代选取实现，允许跨代切换布局。
RGWSI_BILog_RADOS& RGWSI_BILog_RADOS_BackendDispatcher::get_backend(
    const rgw::bucket_log_layout_generation& log_layout)
{
  // 只有明确标为 FIFO 的布局使用独立日志队列。
  if (log_layout.layout.type == rgw::BucketLogType::FIFO) {
    return backend_fifo;
  }
  // 其余类型落到索引内实现。
  return backend_inindex;
}

// 启动请求保留调用方选定的代和分片范围。
int RGWSI_BILog_RADOS_BackendDispatcher::log_start(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout, int shard_id)
{
  // 交由对应后端写入恢复事件并返回其结果。
  return get_backend(log_layout).log_start(dpp, y, bucket_info, log_layout,
                                           shard_id);
}

// 停止标记沿用该代已有的存储形式。
int RGWSI_BILog_RADOS_BackendDispatcher::log_stop(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout, int shard_id)
{
  // 直接传播本地写入结果，远端消费另行推进。
  return get_backend(log_layout).log_stop(dpp, y, bucket_info, log_layout,
                                          shard_id);
}

// 分派层不统一两种存储的空边界语义。
int RGWSI_BILog_RADOS_BackendDispatcher::log_trim(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id, std::string_view start_marker, std::string_view end_marker)
{
  // 传递两端游标，由后端决定采用哪些位置。
  return get_backend(log_layout).log_trim(dpp, y, bucket_info, log_layout,
                                          shard_id, start_marker, end_marker);
}

// 分页时使用目标代对应的条目标识和续读格式。
int RGWSI_BILog_RADOS_BackendDispatcher::log_list(
    const DoutPrefixProvider *dpp, optional_yield y,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id, string& marker, uint32_t max,
    std::list<rgw_bi_log_entry>& result, bool *truncated)
{
  // 透传可写游标、结果列表及可空的截断标志。
  return get_backend(log_layout).log_list(dpp, y, bucket_info, log_layout,
                                          shard_id, marker, max, result,
                                          truncated);
}

// 按请求布局选择目录头或队列尾查询。
int RGWSI_BILog_RADOS_BackendDispatcher::get_log_status(
    const DoutPrefixProvider *dpp,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id, map<int, string> *markers, optional_yield y)
{
  // 调用者提供的表由后端按分片号填充。
  return get_backend(log_layout).get_log_status(dpp, bucket_info, log_layout,
                                                 shard_id, markers, y);
}

// 单片异步回收入口仅供 FIFO 清理协程调用。
int RGWSI_BILog_RADOS_BackendDispatcher::trim_shard(
    const DoutPrefixProvider* dpp,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    int shard_id,
    std::string_view marker,
    librados::AioCompletion* c)
{
  // 直接交给队列后端，调用方负责预先判断布局。
  return backend_fifo.trim_shard(dpp, bucket_info, log_layout, shard_id,
                                 marker, c);
}

// 整代异步删除也要求上层已选定退役的 FIFO 代。
int RGWSI_BILog_RADOS_BackendDispatcher::remove_log_shards(
    const DoutPrefixProvider* dpp,
    const RGWBucketInfo& bucket_info,
    const rgw::bucket_log_layout_generation& log_layout,
    librados::AioCompletion* c)
{
  // 绕过通用分派，将最终完成通知交给队列清理任务。
  return backend_fifo.remove_log_shards(dpp, bucket_info, log_layout, c);
}

