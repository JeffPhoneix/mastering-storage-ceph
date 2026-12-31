// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#include "rgw_bilog.h"

#include <span>
#include <string>

#include <boost/system/system_error.hpp>

#include "common/async/blocked_completion.h"
#include "common/dout.h"
#include "common/errno.h"
#include "rgw_asio_thread.h"
#include "services/svc_bi_rados.h"

#define dout_subsys ceph_subsys_rgw

using ceph::containers::tiny_vector;

// 按本代日志布局一次建好分片句柄，构造时不访问日志池。
RGWBILogFIFO::RGWBILogFIFO(neorados::RADOS rados,
                             const neorados::IOContext& log_pool,
                             std::string_view bucket_id,
                             uint64_t log_gen,
                             uint32_t num_shards)
  // 容器按分片数原地构造各自带有互斥量的 LazyFIFO。
  : fifos(num_shards,
          [&rados, &log_pool, bucket_id, log_gen](std::size_t i, auto emplacer) {
            // 各分片保存自己的客户端句柄和池位置，首次访问时才在锁外创建 FIFO，重获锁后只安装首个结果。
            emplacer.emplace(rados,
                             // 把借用的桶实例名和当前下标写入独立对象名，避免不同代次复用同一队列。
                             bilog_fifo_oid(bucket_id, log_gen,
                             static_cast<int>(i)),
                             log_pool);
          })
{}

// 协程将一条编码后的日志交给指定分片，追加失败由等待方处理。
asio::awaitable<void>
RGWBILogFIFO::push(const DoutPrefixProvider* dpp,
                   int shard_id,
                   ceph::buffer::list entry)
{
  // 移动缓冲区后等待底层追加结束，此处没有远端站点的重放确认。
  co_return co_await fifos[shard_id].push(dpp, std::move(entry));
}

// 复用调用方的有栈协程执行单条追加。
void RGWBILogFIFO::push(const DoutPrefixProvider* dpp,
                   int shard_id,
                   ceph::buffer::list entry,
                   asio::yield_context y)
{
  // 让出当前协程等待目标分片，系统异常沿调用栈返回批次刷写处。
  fifos[shard_id].push(dpp, std::move(entry), y);
}

// 从指定分片的原始游标之后读取一页，空游标从最早保留的位置开始。
asio::awaitable<std::tuple<std::span<fifo::entry>, std::optional<std::string>>>
RGWBILogFIFO::list(const DoutPrefixProvider* dpp,
                   int shard_id,
                   std::string marker,
                   std::span<fifo::entry> entries)
{
  // 只传递输出视图，底层用实际填充的前缀和可选续读游标组成结果。
  co_return co_await fifos[shard_id].list(dpp, std::move(marker), entries);
}

// 在有栈协程中列举单个分片，不拼接跨分片的复合游标。
std::tuple<std::span<fifo::entry>, std::optional<std::string>>
RGWBILogFIFO::list(const DoutPrefixProvider* dpp,
                   int shard_id,
                   std::string marker,
                   std::span<fifo::entry> entries,
                   asio::yield_context y)
{
  // 底层若仍可能有后续数据就返回本页末条标记，空标记由 LazyFIFO 转成空可选值。
  return fifos[shard_id].list(dpp, std::move(marker), entries, y);
}

// 等待单个分片裁掉指定边界之前的日志。
asio::awaitable<void>
RGWBILogFIFO::trim(const DoutPrefixProvider* dpp,
                   int shard_id,
                   std::string marker,
                   bool exclusive)
{
  // 原样传递排除标志，只有为假时才连边界记录一起移除。
  co_return co_await fifos[shard_id].trim(dpp, std::move(marker), exclusive);
}

// 用调用方的协程上下文等待日志裁剪。
void RGWBILogFIFO::trim(const DoutPrefixProvider* dpp,
                   int shard_id,
                   std::string marker,
                   bool exclusive,
                   asio::yield_context y)
{
  // 游标必须属于所选队列，底层负责解析分段号和段内偏移。
  fifos[shard_id].trim(dpp, std::move(marker), exclusive, y);
}

// 提供比实际记录位置更大的哨兵，不查询当前队尾。
std::string_view RGWBILogFIFO::max_marker()
{
  // 底层按最大分段号和最大偏移构造字符串，用静态存储延续其生命周期。
  static const std::string s = fifo::FIFO::max_marker();
  // 返回只读视图，调用者无需持有 FIFO 实例。
  return std::string_view(s);
}


// 批次借用日志上下文，接管客户端和可为空的共享队列句柄。
RGWBILogUpdateBatch::RGWBILogUpdateBatch(const DoutPrefixProvider* dpp,
                                         neorados::RADOS r,
                                         std::shared_ptr<RGWBILogFIFO> fifo)
  : dpp(dpp),
    rados_(std::move(r)),
    fifo_(std::move(fifo))
{}

// 按日志布局计算写入下标，同一代内沿用桶索引的散列规则。
int RGWBILogUpdateBatch::shard_of(const cls_rgw_obj_key& key) const
{
  // 日志池打开失败时没有队列，仍允许调用方按正常流程暂存。
  const int n = fifo_ ? fifo_->num_shards() : 0;
  // 单分片直接选零，空句柄也暂记为零并在刷写时丢弃。
  if (n <= 1) {
    return 0;
  }
  // 仅复用索引的键映射算法，取模所用分片数来自本代 FIFO。
  return RGWSI_BucketIndex_RADOS::bucket_shard_index(key, n);
}

// 将目标分片和待编码记录一起保存在批次内。
void RGWBILogUpdateBatch::stage(int shard, rgw_bi_log_entry entry)
{
  // 按调用次序追加，不按分片重排，也没有达到阈值自动刷写的分支。
  pending.push_back(Pending{shard, std::move(entry)});
}

// 从索引操作携带的公共字段构造日志，解除实例关联时走此入口。
void RGWBILogUpdateBatch::add_maybe_flush(uint64_t olh_epoch,
                                          ceph::real_time mtime,
                                          const cls_rgw_bi_log_related_op& op_info)
{
  ldpp_dout(dpp, 20) << __func__ << ": key=" << op_info.key
                     << " op=" << (int)op_info.op << dendl;
  rgw_bi_log_entry entry;
  // 对象名与实例号共同标识本次变动的具体版本。
  entry.object = op_info.key.name;
  entry.instance = op_info.key.instance;
  // 记录调用方选定的事件时间，排队和刷写的耗时不计入该时间戳。
  entry.timestamp = mtime;
  // 保留原操作码，同步端即使看到完成状态也会另行跳过取消操作。
  entry.op = op_info.op;
  // 覆盖构造时的待修改状态，让增量同步按已完成记录筛选。
  entry.state = CLS_RGW_STATE_COMPLETE;
  // 保留操作标签和版本标志，日志的分页标识由读取端从 FIFO 位置另取。
  entry.tag = op_info.op_tag;
  entry.bilog_flags = op_info.bilog_flags;
  // 同步端用已访问的站点和目标位置过滤重复传播。
  entry.zones_trace = op_info.zones_trace;
  // 保留默认池号负一，使同步端将此字段解释为 OLH 版本序号。
  entry.ver.epoch = olh_epoch;
  // 在操作描述仍有效时算好分片，后续刷写只依赖批次持有的副本。
  stage(shard_of(op_info.key), std::move(entry));
}

// 桶索引链接逻辑头成功后，按实际链接的版本构造日志。
void RGWBILogUpdateBatch::add_maybe_flush(uint64_t olh_epoch,
                                          const cls_rgw_obj_key& key,
                                          const std::string& op_tag,
                                          bool delete_marker,
                                          ceph::real_time mtime,
                                          const rgw_zone_set& zones_trace)
{
  ldpp_dout(dpp, 20) << __func__ << ": key=" << key
                     << " delete_marker=" << delete_marker << dendl;
  rgw_bi_log_entry entry;
  // 同时保留对象名和目标实例，区分同名对象的不同链接目标。
  entry.object = key.name;
  entry.instance = key.instance;
  // 调用方优先使用对象元数据时间，缺少元数据时才取当前时间。
  entry.timestamp = mtime;
  // 链接删除标记会让同步端创建删除标记，不能当作直接删除对象来重放。
  entry.op = delete_marker ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH;
  // 索引链接已返回成功，此时 FIFO 追加仍待执行。
  entry.state = CLS_RGW_STATE_COMPLETE;
  // 复制链接操作标签，避免暂存记录依赖传入字符串的寿命。
  entry.tag = op_tag;
  // 两种链接都按版本化操作重放，包括链接删除标记的情形。
  entry.bilog_flags = RGW_BILOG_FLAG_VERSIONED_OP;
  // 复制传播路径，供接收站点判断当前目标是否已处理。
  entry.zones_trace = zones_trace;
  // 调用方优先传入索引返回的提交序号，解码失败时沿用请求序号。
  entry.ver.epoch = olh_epoch;
  // 普通链接和删除标记按同一对象键选择日志分片。
  stage(shard_of(key), std::move(entry));
}

// 从目录项快照构造索引完成或磁盘校正日志。
void RGWBILogUpdateBatch::add_maybe_flush(RGWModifyOp op,
                                          const rgw_bucket_dir_entry& list_state,
                                          rgw_zone_set zones_trace)
{
  ldpp_dout(dpp, 20) << __func__ << ": key=" << list_state.key
                     << " op=" << (int)op << dendl;
  rgw_bi_log_entry entry;
  // 以本次目录项中的键标识被新增、移除或校正的对象实例。
  entry.object = list_state.key.name;
  entry.instance = list_state.key.instance;
  // 沿用目录项的修改时间，校正发生的时间可能更晚。
  entry.timestamp = list_state.meta.mtime;
  // 连同池号复制完整版本，同步端仅在池号为负时按版本化序号解释 epoch。
  entry.ver = list_state.ver;
  // 由调用方指定操作类型，磁盘校正时分别传入新增或删除。
  entry.op = op;
  // 普通完成路径在提交索引异步操作前就写此状态，不能据此推断索引已更新。
  entry.state = CLS_RGW_STATE_COMPLETE;
  // 取目录项标签，此重载没有另传版本标志，bilog_flags 保持默认零值。
  entry.tag = list_state.tag;
  // 接管按值传入的传播路径，磁盘校正调用方传入空集合。
  entry.zones_trace = std::move(zones_trace);
  // 用与记录内容相同的目录键分片，等待调用方显式刷写。
  stage(shard_of(list_state.key), std::move(entry));
}

// 在有栈协程中依次等待每条日志追加，首个系统错误终止本批。
int RGWBILogUpdateBatch::do_flush(asio::yield_context y)
{
  // 打开日志池失败时上层会传空句柄，此处没有可写的分片。
  if (!fifo_) {
    // 丢弃已暂存的记录并返回零，调用者无法从该返回值识别漏写。
    pending.clear();
    return 0;
  }
  // 按暂存顺序逐条提交，即使相邻记录属于不同分片也不并行发出。
  for (auto& [shard, entry] : pending) {
    // 每条记录使用独立缓冲区，读取端按一个 FIFO 元素解码一条日志。
    ceph::buffer::list bl;
    // 编码发生在追加异常处理范围之外。
    encode(entry, bl);
    try {
      // 交出编码数据并等待追加返回，原记录仍留在批次中供失败时定位。
      fifo_->push(dpp, shard, std::move(bl), y);
    // 只将追加抛出的系统异常转换为返回码，之前成功的追加不会回滚。
    } catch (const boost::system::system_error& e) {
      ldpp_dout(dpp, 1) << __func__ << ": failed to push bilog entry for "
                       << entry.object << "/" << entry.instance
                       << " shard=" << shard
                       << ": " << e.what() << dendl;
      // 连失败项和尚未尝试的后缀一起清掉，析构时不会再次提交。
      pending.clear();
      // 把首个失败的错误值取负交给业务调用方决定是否继续。
      return -e.code().value();
    }
  }
  // 全部追加均已返回，清空暂存区避免析构重复写入。
  pending.clear();
  return 0;
}

// 没有可借用的协程时，阻塞调用线程等待批次完成。
int RGWBILogUpdateBatch::do_flush()
{
  // 空句柄直接丢弃暂存记录，无需调度协程。
  if (!fifo_) {
    pending.clear();
    return 0;
  }
  // 若调用线程承担异步事件处理，阻塞等待可能妨碍执行器推进。
  maybe_warn_about_blocking(dpp);
  int ret = 0;
  // 在客户端执行器上启动有栈协程，复用逐条追加和错误收尾逻辑。
  asio::spawn(rados_.get_executor(),
              // 协程借用批次和栈上结果变量，阻塞完成令牌使两者在返回前保持有效。
              [this, &ret](asio::yield_context y) { ret = do_flush(y); },
              ceph::async::use_blocked);
  // 等待结束后才读取协程写回的结果。
  return ret;
}

// 根据调用方是否已有协程上下文选择等待方式。
int RGWBILogUpdateBatch::flush(optional_yield y)
{
  // 批次为空时直接成功，避免为无写入的请求启动协程。
  if (!pending.empty()) {
    // 已有上下文时挂起当前协程，保留线程处理其他完成事件的能力。
    if (y) {
      return do_flush(y.get_yield_context());
    } else {
      // 缺少上下文时由同步入口创建协程并等待结果。
      return do_flush();
    }
  }
  return 0;
}

// 在可等待协程中直接串行写入各分片，避免阻塞执行器线程。
asio::awaitable<int> RGWBILogUpdateBatch::co_flush()
{
  // 空批次无需访问队列，也无需挂起。
  if (pending.empty()) {
    co_return 0;
  }
  // 沿用同步入口的空句柄约定，丢弃暂存记录后报告成功。
  if (!fifo_) {
    pending.clear();
    co_return 0;
  }
  // 循环跨挂起点引用暂存元素，等待期间批次及其容器必须保持有效。
  for (auto& [shard, entry] : pending) {
    // 为本轮追加单独编码，下一轮不再复用已移交的缓冲区。
    ceph::buffer::list bl;
    encode(entry, bl);
    try {
      // 等待这一条追加完成再取下一条，失败会在此恢复协程并抛出异常。
      co_await fifo_->push(dpp, shard, std::move(bl));
    // 仅捕获追加的系统异常，保留已成功写入各分片的前缀。
    } catch (const boost::system::system_error& e) {
      ldpp_dout(dpp, 1) << __func__ << ": failed to push bilog entry for "
                       << entry.object << "/" << entry.instance
                       << " shard=" << shard
                       << ": " << e.what() << dendl;
      // 清空整批后返回负错误码，后续再次刷写不会重试未写入的记录。
      pending.clear();
      co_return -e.code().value();
    }
  }
  // 最后一次等待成功后释放所有暂存项，批次可接收新记录。
  pending.clear();
  co_return 0;
}

// 为没有协程参数的调用者提供同步刷写入口。
int RGWBILogUpdateBatch::flush()
{
  // 只有仍有记录时才进入可能阻塞的等待路径。
  if (!pending.empty()) {
    return do_flush();
  }
  return 0;
}

// 批次销毁时同步补写调用者尚未显式刷出的记录。
RGWBILogUpdateBatch::~RGWBILogUpdateBatch()
{
  // 显式刷写成功或捕获追加错误后都已清空，本次不会重放。
  if (!pending.empty()) {
    // 析构没有协程上下文，必须等补写结束才能释放批次成员。
    int r = do_flush();
    // 析构无法返回负错误码，补写失败只记日志。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__
                        << ": failed to flush pending bilog entries: "
                        << cpp_strerror(r) << dendl;
    }
  }
}
