// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "buckets.h"
#include "include/rados/librados.hpp"
#include "common/async/yield_context.h"
#include "common/dout.h"
#include "cls/user/cls_user_client.h"
#include "rgw_common.h"
#include "rgw_sal.h"
#include "rgw_tools.h"

namespace rgwrados::buckets {

// 将登记和统计刷新交给同一个对象类方法，由模式决定缺项时能否新增。
static int set(const DoutPrefixProvider* dpp, optional_yield y,
               librados::Rados& rados, const rgw_raw_obj& obj,
               cls_user_bucket_entry&& entry, bool add)
{
  // 对象类接受一批桶，这里把单桶条目的所有权移入批次。
  std::list<cls_user_bucket_entry> entries;
  entries.push_back(std::move(entry));

  rgw_rados_ref ref;
  // 用调用方选好的所有者目录定位池和对象名。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 定位失败时尚未发出目录写请求。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类按桶名更新条目，并在同一对象内调整头部汇总。
  ::cls_user_set_buckets(op, entries, add);
  // 等待目录写操作返回，将错误交给关联或统计同步流程。
  return ref.operate(dpp, std::move(op), y);
}

// 构造所有者目录条目，桶入口的关联由上层另写。
int add(const DoutPrefixProvider* dpp, optional_yield y,
        librados::Rados& rados, const rgw_raw_obj& obj,
        const rgw_bucket& bucket, ceph::real_time creation_time)
{
  cls_user_bucket_entry entry;
  // 将桶名、标记和实例标识转换成对象类使用的桶描述。
  bucket.convert(&entry.bucket);

  // 零时间表示调用方没有提供建桶时刻。
  if (ceph::real_clock::is_zero(creation_time)) {
    entry.creation_time = ceph::real_clock::now();
  } else {
    // 重新关联已有桶时保留传入的创建时间。
    entry.creation_time = creation_time;
  }

  // 同名条目已存在时更新实例标识和创建时间，保留已有用量。
  constexpr bool add = true; // create/update entry
  return set(dpp, y, rados, obj, std::move(entry), add);
}

// 从所有者目录摘除桶，桶内数据和桶索引不在此处删除。
int remove(const DoutPrefixProvider* dpp, optional_yield y,
           librados::Rados& rados, const rgw_raw_obj& obj,
           const rgw_bucket& bucket)
{
  cls_user_bucket clsbucket;
  // 传入桶描述，对象类实际以桶名查找旧条目。
  bucket.convert(&clsbucket);

  rgw_rados_ref ref;
  // 在与登记时相同的目录对象上执行删除。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 无法定位目录时将错误留给解除关联的调用方处理。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类忽略缺失的键，仅对已计入汇总的旧条目扣减用量。
  ::cls_user_remove_bucket(op, clsbucket);
  // 返回本次目录操作的结果，入口元数据尚由上层处理。
  return ref.operate(dpp, std::move(op), y);
}

// 合并对象类返回的多批桶条目，组成调用者请求的一页。
int list(const DoutPrefixProvider* dpp, optional_yield y,
         librados::Rados& rados, const rgw_raw_obj& obj,
         const std::string& tenant, const std::string& start_marker,
         const std::string& end_marker, uint64_t max,
         rgw::sal::BucketList& listing)
{
  // 丢弃上次的桶集合，续列标记只在成功路径上更新。
  listing.buckets.clear();

  rgw_rados_ref ref;
  // 先定位所有者目录，后续各批复用同一引用。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 打开池失败不能按目录对象缺失处理。
  if (r < 0) {
    return r;
  }

  // 首批跳过起始键，后续使用对象类回填的最后扫描键。
  std::string marker = start_marker;
  bool truncated = false;

  // 对象类每批最多读取一千项，未到末尾时继续补足本页。
  do {
    // 按已收集的桶数扣减额度，避免每批重复请求整页。
    const uint64_t count = max - listing.buckets.size();
    std::list<cls_user_bucket_entry> entries;

    librados::ObjectReadOperation op;
    // 单独接收对象类完成状态，包括客户端解码错误。
    int rc = 0;
    // 非空结束键不计入结果，完成回调同时更新游标和截断标志。
    ::cls_user_bucket_list(op, marker, end_marker, count,
                           entries, &marker, &truncated, &rc);

    bufferlist bl;
    // 等待读操作完成后再访问回调填充的条目。
    int r = ref.operate(dpp, std::move(op), &bl, y);
    // 目录尚未创建或在批次间消失时终止续列，已收集的桶仍保留。
    if (r == -ENOENT) {
      listing.next_marker.clear();
      return 0;
    }
    // 其他读取错误直接上报，不能把部分结果当作完整页。
    if (r < 0) {
      return r;
    }
    // 即使外层读取成功，回包解码失败也不能消费这一批。
    if (rc < 0) {
      return rc;
    }

    // 按对象类给出的键顺序逐桶转换为网关条目。
    for (auto& entry : entries) {
      RGWBucketEnt ent;
      // 目录条目未携带租户，列向量桶时这里传入的是命名空间。
      ent.bucket.tenant = tenant;
      ent.bucket.name = std::move(entry.bucket.name);
      // 桶自身的标记和实例标识随桶名移交，与续列游标无关。
      ent.bucket.marker = std::move(entry.bucket.marker);
      ent.bucket.bucket_id = std::move(entry.bucket.bucket_id);
      // 复制目录缓存的字节数和取整字节数，需要最新统计时由上层另查。
      ent.size = entry.size;
      ent.size_rounded = entry.size_rounded;
      // 创建时间和对象数都取自该桶条目。
      ent.creation_time = entry.creation_time;
      ent.count = entry.count;

      // 追加后以整个结果集的长度判断剩余额度。
      listing.buckets.push_back(std::move(ent));
    }
  } while (truncated && listing.buckets.size() < max);

  // 只有服务端仍有后续键时才交出下一次请求的起点。
  if (truncated) {
    listing.next_marker = std::move(marker);
  } else {
    // 已到范围末尾，清掉调用方可能复用的旧游标。
    listing.next_marker.clear();
  }
  return 0;
}

// 把桶索引读出的用量同步到所有者目录。
int write_stats(const DoutPrefixProvider* dpp, optional_yield y,
                librados::Rados& rados, const rgw_raw_obj& obj,
                const RGWBucketEnt& ent)
{
  cls_user_bucket_entry entry;
  // 将网关统计转换成对象类可编码的条目。
  ent.convert(&entry);

  // 若并发解除关联已删掉该键，对象类跳过更新并可返回成功。
  constexpr bool add = false; // bucket entry must exist
  return set(dpp, y, rados, obj, std::move(entry), add);
}

// 读取所有者目录头中已汇总的统计及可选时间戳。
int read_stats(const DoutPrefixProvider* dpp, optional_yield y,
               librados::Rados& rados, const rgw_raw_obj& obj,
               RGWStorageStats& stats, ceph::real_time* last_synced,
               ceph::real_time* last_updated)
{
  rgw_rados_ref ref;
  // 选定汇总所在的目录对象，无需逐桶访问索引。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 定位失败时不改写调用方的统计输出。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;
  cls_user_header header;
  // 仅请求头部，未传单独接收对象类解码状态的指针。
  ::cls_user_get_header(op, &header, nullptr);

  bufferlist bl;
  // 等待头部读完，目录不存在时沿用默认构造的零统计。
  r = ref.operate(dpp, std::move(op), &bl, y);
  // 其余操作错误在填写输出之前返回。
  if (r < 0 && r != -ENOENT) {
    return r;
  }

  // 分别传出总字节数、取整后的总字节数和对象总数。
  stats.size = header.stats.total_bytes;
  stats.size_rounded = header.stats.total_bytes_rounded;
  stats.num_objects = header.stats.total_entries;
  // 调用方可单独查询上次整轮同步完成的时间。
  if (last_synced) {
    *last_synced = header.last_stats_sync;
  }
  // 条目统计的更新时间与整轮同步时间分别记录。
  if (last_updated) {
    *last_updated = header.last_stats_update;
  }
  return 0;
}

// 在对象类回调和存储抽象层之间转换统计结果。
// callback wrapper for cls_user_get_header_async()
class AsyncHeaderCB : public RGWGetUserHeader_CB {
  // 持有上层回调的引用，使其可跨越异步提交函数的返回点。
  boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb;
 public:
  // 接管本次读取的回调引用，不复制回调对象。
  explicit AsyncHeaderCB(boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb)
    : cb(std::move(cb)) {}

  // 对象类客户端进入响应分支后，将解码状态连同统计转交上层。
  void handle_response(int r, cls_user_header& header) override {
    const cls_user_stats& hs = header.stats;
    RGWStorageStats stats;
    // 与同步读取保持相同的字节数、取整字节数和对象数口径。
    stats.size = hs.total_bytes;
    stats.size_rounded = hs.total_bytes_rounded;
    stats.num_objects = hs.total_entries;
    // 统计对象只在本次调用期间有效，接收方需结合返回码使用。
    cb->handle_response(r, stats);
    // 通知结束即放下上层引用，包装器由对象类完成上下文另行释放。
    cb.reset();
  }
};

// 启动目录头异步读取，返回提交状态。
int read_stats_async(const DoutPrefixProvider* dpp,
                     librados::Rados& rados,
                     const rgw_raw_obj& obj,
                     boost::intrusive_ptr<rgw::sal::ReadStatsCB> cb)
{
  rgw_rados_ref ref;
  // 提交前先取得异步接口需要的池上下文和对象名。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 此处失败不会进入对象类回调路径。
  if (r < 0) {
    return r;
  }

  // 先由局部智能指针持有适配器，向对象类接口传入裸指针。
  auto headercb = std::make_unique<AsyncHeaderCB>(std::move(cb));
  r = ::cls_user_get_header_async(ref.ioctx, ref.obj.oid, headercb.get());
  // 提交成功后放弃本地所有权，完成上下文析构时会调用适配器的引用释放方法。
  if (r >= 0) {
    headercb.release(); // release ownership, handle_response() will free
  }
  // 提交报错时本地指针未释放所有权，返回码直接交给调用方。
  return r;
}

// 按对象类返回的游标分批重算所有者用量，末批才写目录头。
int reset_stats(const DoutPrefixProvider* dpp, optional_yield y,
                librados::Rados& rados, const rgw_raw_obj& obj)
{
  rgw_rados_ref ref;
  // 各批都针对同一目录对象，批次之间没有跨请求锁。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 定位失败时还未开始扫描。
  if (r < 0) {
    return r;
  }

  // 单独保存写操作内对象类方法的返回值。
  int rval;

  // 请求和回包跨轮保留，首轮从空游标和零统计开始。
  cls_user_reset_stats2_op call;
  cls_user_reset_stats2_ret ret;

  do {
    // 每轮重建缓冲区和写操作，避免重复执行上一批命令。
    buffer::list in, out;
    librados::ObjectWriteOperation op;

    // 末批写头时使用该轮提供的实时时间。
    call.time = ceph::real_clock::now();
    // 将上一批的游标和统计传回服务端，是否合入前批用量取决于对象类实现。
    ret.update_call(call);

    // 编码本轮起点和统计，要求写方法同时返回分页结果。
    encode(call, in);
    op.exec(cls::user::method::reset_user_stats2, in, &out, &rval);
    // 启用写操作返回向量以取得子操作的输出和状态。
    r = ref.operate(dpp, std::move(op), y, librados::OPERATION_RETURNVEC);
    // 外层操作失败时没有可供续扫的可靠回包。
    if (r < 0) {
      return r;
    }
    try {
      auto bliter = out.cbegin();
      // 解出截断标志及下一批所需的状态。
      decode(ret, bliter);
    } catch (ceph::buffer::error& err) {
      // 回包损坏时无法确定续扫位置，终止本次重算。
      return -EINVAL;
    }
  // 只有对象类报告仍有键时才发起下一轮。
  } while (ret.truncated);

  // 完成扫描后返回末次对象类方法的状态。
  return rval;
}

// 在各桶统计刷新后单独推进所有者目录的同步时间。
int complete_flush_stats(const DoutPrefixProvider* dpp, optional_yield y,
                         librados::Rados& rados, const rgw_raw_obj& obj)
{
  rgw_rados_ref ref;
  // 定位刚完成统计同步的所有者目录。
  int r = rgw_get_rados_ref(dpp, &rados, obj, &ref);
  // 无法取得引用时不发送完成标记。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类仅在请求时间较新时推进头部的同步时间。
  ::cls_user_complete_stats_sync(op);
  // 返回标记写入结果，此处不会回滚先前各桶的统计写入。
  return ref.operate(dpp, std::move(op), y);
}

} // namespace rgwrados::buckets
