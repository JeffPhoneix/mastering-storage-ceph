// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#pragma once

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <algorithm>
#include <cmath>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/spawn.hpp>

#include <fmt/format.h>

#include "include/neorados/RADOS.hpp"
#include "include/buffer.h"

#include "common/async/yield_context.h"
#include "common/containers.h"

#include "cls/rgw/cls_rgw_ops.h"

#include "neorados/cls/fifo.h"

#include "rgw_log_backing.h"
#include "rgw_bucket_layout.h"

class RGWSI_BucketIndex_RADOS;

namespace asio = boost::asio;
namespace fifo = neorados::cls::fifo;
using ceph::containers::tiny_vector;

// build a bilog FIFO OID with format: "{bucket_id}.{log_gen}.{shard_id}.bilog".
// 写入批次和读取服务按桶实例、日志代次和分片号定位同一条队列。
inline std::string bilog_fifo_oid(std::string_view bucket_id,
                                   uint64_t log_gen,
                                   int shard_id)
{
  return fmt::format("{}.{}.{}.bilog", bucket_id, log_gen, shard_id);
}

// per-bucket FIFO bilog: one LazyFIFO per bilog shard, stored in the log pool.
// shard count is recorded in bucket_log_layout_generation::layout::fifo::num_shards.
// RGWRados 按桶实例和日志代次缓存此对象，同代的多个批次可共享分片句柄。
class RGWBILogFIFO {
  // 下标就是日志分片号，调用方须传入本代布局内的有效下标。
  tiny_vector<LazyFIFO> fifos;

public:
  // 只为各分片准备日志池位置和对象名，首次访问时才初始化底层队列。
  RGWBILogFIFO(neorados::RADOS rados,
               const neorados::IOContext& log_pool,
               std::string_view bucket_id,
               uint64_t log_gen,
               uint32_t num_shards);

  // 写入时按这组队列的实际数量分片，不查询当前桶索引的分片数。
  int num_shards() const {
    return static_cast<int>(fifos.size());
  }

  // append a single bilog entry to shard_id (awaitable).
  // 接管一条已编码日志，等待完成的协程可捕获追加错误。
  asio::awaitable<void> push(const DoutPrefixProvider* dpp,
                             int shard_id,
                             ceph::buffer::list entry);

  // append a single bilog entry to shard_id (yield_context).
  // 借用调用者的有栈协程等待这条记录写完。
  void push(const DoutPrefixProvider* dpp,
            int shard_id,
            ceph::buffer::list entry,
            asio::yield_context y);

  // list up to entries.size() entries from shard_id starting after marker.
  // 调用者须保持输出缓冲区有效，返回视图只覆盖已填入的前缀。
  asio::awaitable<std::tuple<std::span<fifo::entry>, std::optional<std::string>>>
  list(const DoutPrefixProvider* dpp,
       int shard_id,
       std::string marker,
       std::span<fifo::entry> entries);

  // 在当前协程中读取同一分片，续读标记有值时可传给下一次列举。
  std::tuple<std::span<fifo::entry>, std::optional<std::string>>
  list(const DoutPrefixProvider* dpp,
       int shard_id,
       std::string marker,
       std::span<fifo::entry> entries,
       asio::yield_context y);

  // trim shard_id up to and including marker.
  // exclusive=true leaves the entry at marker; exclusive=false removes it.
  // 调用方选定可裁剪的分片边界，此处不核对其他站点的同步进度。
  asio::awaitable<void> trim(const DoutPrefixProvider* dpp,
                             int shard_id,
                             std::string marker,
                             bool exclusive);

  // 在有栈协程中等待裁剪完成，传 true 时保留游标所指记录。
  void trim(const DoutPrefixProvider* dpp,
            int shard_id,
            std::string marker,
            bool exclusive,
            asio::yield_context y);

  // 返回可长期引用的游标上界，无需读取任何分片。
  static std::string_view max_marker();
};

// per-shard FIFO bilog batch writer for FIFO-backed buckets.
// entries are staged internally and flushed to each shard's LazyFIFO either
// via an explicit flush() call or on destruction.
// 每个批次独立暂存日志，调用者需要错误码时应在离开作用域前显式刷写。
class RGWBILogUpdateBatch {
  // 借用调用方的日志上下文，析构时补写失败仍会用到它。
  const DoutPrefixProvider* dpp;
  // 无协程上下文时，从这个客户端取得执行器来启动刷写协程。
  neorados::RADOS rados_;
  // 共享所有权让批次在缓存锁释放后仍能访问原代队列，打开日志池失败时为空。
  std::shared_ptr<RGWBILogFIFO> fifo_;
  // 暂存时一并确定写入位置，刷写时无需重新查询桶布局。
  struct Pending {
    // 本代日志队列的零起始下标。
    int shard;
    // 按值保存日志，编码时无需再借用原目录项或操作描述。
    rgw_bi_log_entry entry;
  };
  // 跨分片按加入顺序逐条写，挂起期间调用方不能并发修改此容器。
  std::vector<Pending> pending;

  // returns the shard index for 'key' using the same hash as the bucket index.
  // 复用桶索引的键映射规则，分片数取自当前日志代。
  int shard_of(const cls_rgw_obj_key& key) const;
  // append an entry to the pending list.
  // 只转移记录所有权，不触发队列写入。
  void stage(int shard, rgw_bi_log_entry entry);
  // encode and push all pending entries to their respective FIFO shards.
  // 任一追加抛出系统错误就清空整批并返回负错误码，已写记录保留。
  int do_flush(asio::yield_context y);
  // 阻塞等待有栈协程结束，供无协程上下文的路径使用。
  int do_flush();

public:
  // fifo may be null (error-path batch — silently drops all entries).
  // 接受空队列句柄，此时仍可暂存，刷写会丢弃记录并返回零。
  RGWBILogUpdateBatch(const DoutPrefixProvider* dpp,
                      neorados::RADOS r,
                      std::shared_ptr<RGWBILogFIFO> fifo);

  // generic complete/cancel/add/del ops — built from an OpIssuer's base fields.
  // 解除实例关联时从操作发起者复制键和标志，另传操作时间及 OLH 版本号。
  void add_maybe_flush(uint64_t olh_epoch,
                       ceph::real_time mtime,
                       const cls_rgw_bi_log_related_op& op_info);

  // OLH link entry — built during apply_olh_log replay (no OpIssuer available).
  // bucket_index_link_olh 在索引链接成功后调用此重载，按目标是否为删除标记选择操作。
  void add_maybe_flush(uint64_t olh_epoch,
                       const cls_rgw_obj_key& key,
                       const std::string& op_tag,
                       bool delete_marker,
                       ceph::real_time mtime,
                       const rgw_zone_set& zones_trace);

  // disk-state correction entry — built during check_disk_state reconciliation.
  // 普通索引完成和磁盘状态校正都可用目录项提供对象版本及修改时间。
  void add_maybe_flush(RGWModifyOp op,
                       const rgw_bucket_dir_entry& list_state,
                       rgw_zone_set zones_trace);

  // 有上下文就让出协程等待，否则阻塞调用线程。
  int flush(optional_yield y);
  // 同步等待非空批次刷完或遇到首个追加错误。
  int flush();
  // awaitable variant — use from coroutine contexts (avoids use_blocked).
  // 调用者须保持批次存活直至等待结束，返回值只反映本批本地追加结果。
  asio::awaitable<int> co_flush();

  // 仅补写仍在暂存区的记录，无法把错误码交回已退出的业务路径。
  ~RGWBILogUpdateBatch();
};
