// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc
 *
 * Author: Casey Bodley <cbodley@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <mutex>
#include <boost/circular_buffer.hpp>
#include <boost/container/flat_map.hpp>

#include "include/scope_guard.h"
#include "common/bounded_key_counter.h"
#include "common/errno.h"
#include "rgw_trim_bilog.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"
#include "rgw_cr_tools.h"
#include "rgw_data_sync.h"
#include "rgw_metadata.h"
#include "rgw_sal.h"
#include "rgw_zone.h"
#include "rgw_sync.h"
#include "rgw_bucket.h"

#include "services/svc_zone.h"
#include "services/svc_bilog_rados.h"
#include "cls/rgw/cls_rgw_client.h"

#include <boost/asio/yield.hpp>
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "trim: ")

using namespace std;

using rgw::BucketTrimConfig;
// 同一种有界计数器既保存本机活动，也用于汇总本轮收到的热点。
using BucketChangeCounter = BoundedKeyCounter<std::string, int>;

// 各网关在区域日志池使用相同对象名协调桶日志裁剪。
const std::string rgw::BucketTrimStatus::oid = "bilog.trim";
using rgw::BucketTrimStatus;


// watch/notify api for gateways to coordinate about which buckets to trim
// 通知首字段决定接下来解码哪一种请求。
enum TrimNotifyType {
  // 请求各监听者返回当前热点快照。
  NotifyTrimCounters = 0,
  // 通知监听者结束本轮统计并清空计数。
  NotifyTrimComplete,
};
WRITE_RAW_ENCODER(TrimNotifyType);

// 两类通知共用请求解码和应答写入接口。
struct TrimNotifyHandler {
  virtual ~TrimNotifyHandler() = default;

  // 输入迭代器已经越过类型字段，输出缓冲区由监听回调发回应答。
  virtual void handle(bufferlist::const_iterator& input, bufferlist& output) = 0;
};

/// api to share the bucket trim counters between gateways in the same zone.
/// each gateway will process different datalog shards, so the gateway that runs
/// the trim process needs to accumulate their counters
// 约定区域内网关交换热点计数的请求、响应和处理接口。
struct TrimCounters {
  /// counter for a single bucket
  // 一项以实例键区分同名桶的不同实例。
  struct BucketCounter {
    // 此键可直接用作后续裁剪候选。
    std::string bucket; //< bucket instance metadata key
    // 统计本机观察到的变更次数，初值为零。
    int count{0};

    // 解码容器元素时先构造空记录。
    BucketCounter() = default;
    // 复制计数器中的键和次数，使回包独立于原计数器。
    BucketCounter(const std::string& bucket, int count)
      : bucket(bucket), count(count) {}

    // 写出单项的键和计数。
    void encode(bufferlist& bl) const;
    // 按同一字段顺序恢复单项。
    void decode(bufferlist::const_iterator& p);
  };
  // 一份响应可携带多个桶的计数快照。
  using Vector = std::vector<BucketCounter>;

  /// request bucket trim counters from peer gateways
  // 查询只传所需数量，具体候选由各网关选择。
  struct Request {
    // 请求上限用十六位表示，接收方还会再限制一次。
    uint16_t max_buckets; //< maximum number of bucket counters to return

    // 在通知类型之后封装数量上限。
    void encode(bufferlist& bl) const;
    // 从请求中取出发送方需要的热点数。
    void decode(bufferlist::const_iterator& p);
  };

  /// return the current bucket trim counters
  // 回包只列出本机选出的候选实例。
  struct Response {
    // 计数向量随应答一起编码，接收方按实例键汇总。
    Vector bucket_counters;

    // 序列化本次提取的快照。
    void encode(bufferlist& bl) const;
    // 解码后各项可并入本轮计数。
    void decode(bufferlist::const_iterator& p);
  };

  /// server interface to query the hottest buckets
  // 两种处理器共用管理器提供的计数服务。
  struct Server {
    virtual ~Server() = default;

    // 将频次最高的若干实例复制到调用方容器。
    virtual void get_bucket_counters(int count, Vector& counters) = 0;
    // 收到完成通知时结束当前统计周期。
    virtual void reset_bucket_counters() = 0;
  };

  /// notify handler
  // 把热点查询通知转换为对本机计数服务的调用。
  class Handler : public TrimNotifyHandler {
    // 借用管理器实现，处理器不拥有计数服务。
    Server *const server;
   public:
    // 注册时绑定响应查询的本机服务。
    explicit Handler(Server *server) : server(server) {}

    // 读取请求上限并编码受限的热点列表。
    void handle(bufferlist::const_iterator& input, bufferlist& output) override;
  };
};
std::ostream& operator<<(std::ostream& out, const TrimCounters::BucketCounter& rhs)
{
  return out << rhs.bucket << ":" << rhs.count;
}

// 每个元素省去版本头，外层响应统一携带版本。
void TrimCounters::BucketCounter::encode(bufferlist& bl) const
{
  using ceph::encode;
  // no versioning to save space
  encode(bucket, bl);
  encode(count, bl);
}
// 紧按写入顺序消费实例键与计数，定位下一项。
void TrimCounters::BucketCounter::decode(bufferlist::const_iterator& p)
{
  using ceph::decode;
  decode(bucket, p);
  decode(count, p);
}
WRITE_CLASS_ENCODER(TrimCounters::BucketCounter);

// 用第一版请求格式发送每个监听者的回复上限。
void TrimCounters::Request::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(max_buckets, bl);
  ENCODE_FINISH(bl);
}
// 先检查请求版本再读取数量限制。
void TrimCounters::Request::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(max_buckets, p);
  DECODE_FINISH(p);
}
WRITE_CLASS_ENCODER(TrimCounters::Request);

// 给整个计数向量加一层版本信息。
void TrimCounters::Response::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(bucket_counters, bl);
  ENCODE_FINISH(bl);
}
// 按响应版本解开向量并逐项还原计数。
void TrimCounters::Response::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  decode(bucket_counters, p);
  DECODE_FINISH(p);
}
WRITE_CLASS_ENCODER(TrimCounters::Response);

// 监听端仅复制热点快照，清零留到完成通知。
void TrimCounters::Handler::handle(bufferlist::const_iterator& input,
                                   bufferlist& output)
{
  Request request;
  // 从类型字段后的剩余数据还原查询。
  decode(request, input);
  // 即使发送方要求更多，每个监听者也至多返回一百二十八项。
  auto count = std::min<uint16_t>(request.max_buckets, 128);

  Response response;
  // 由管理器加锁选出本机最高频的实例。
  server->get_bucket_counters(count, response.bucket_counters);
  // 快照已脱离计数器，可在管理器锁外编码。
  encode(response, output);
}

/// api to notify peer gateways that trim has completed and their bucket change
/// counters can be reset
// 以单独的通知结束统计周期，不携带逐桶裁剪结果。
struct TrimComplete {
  // 完成请求只包含版本框架。
  struct Request {
    // 发送端写入空请求的版本边界。
    void encode(bufferlist& bl) const;
    // 接收端验证请求框架后才能重置计数。
    void decode(bufferlist::const_iterator& p);
  };
  // 空响应确认处理器已走完重置步骤。
  struct Response {
    // 写出版本化的空应答。
    void encode(bufferlist& bl) const;
    // 为需要读取应答的调用方提供对称解码。
    void decode(bufferlist::const_iterator& p);
  };

  /// server interface to reset bucket counters
  // 复用查询热点时绑定的本机计数服务。
  using Server = TrimCounters::Server;

  /// notify handler
  // 将完成通知转为本机计数重置。
  class Handler : public TrimNotifyHandler {
    // 借用监听者注册时传入的服务。
    Server *const server;
   public:
    // 固定本通知对应的重置目标。
    explicit Handler(Server *server) : server(server) {}

    // 先解码通知，完成重置后再生成应答。
    void handle(bufferlist::const_iterator& input, bufferlist& output) override;
  };
};

// 请求没有业务字段，仍保留协议版本。
void TrimComplete::Request::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  ENCODE_FINISH(bl);
}
// 消费空请求的版本边界，损坏时由监听回调捕获异常。
void TrimComplete::Request::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  DECODE_FINISH(p);
}
WRITE_CLASS_ENCODER(TrimComplete::Request);

// 完成应答仅写协议头和结束位置。
void TrimComplete::Response::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  ENCODE_FINISH(bl);
}
// 按空响应格式推进输入位置。
void TrimComplete::Response::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  DECODE_FINISH(p);
}
WRITE_CLASS_ENCODER(TrimComplete::Response);

// 本机收到轮次结束通知后同时重置热度并清理近期记录。
void TrimComplete::Handler::handle(bufferlist::const_iterator& input,
                                   bufferlist& output)
{
  Request request;
  // 先解析请求，避免无效载荷直接清空计数。
  decode(request, input);

  // 清除的是处理通知时的本机计数，并未按查询时的快照做差。
  server->reset_bucket_counters();

  Response response;
  // 把重置后的空应答交还监听回调。
  encode(response, output);
}


/// rados watcher for bucket trim notifications
// 在共享裁剪对象上接收本区域网关的查询和完成通知。
class BucketTrimWatcher : public librados::WatchCtx2 {
  // 借用驱动解析对象所属池。
  rgw::sal::RadosStore* const store;
  // 引用管理器持有的裁剪状态对象。
  const rgw_raw_obj& obj;
  // 保存监听与应答所需的对象引用和池上下文。
  rgw_rados_ref ref;
  // 当前注册的句柄用来过滤旧监听回调，零表示初始未注册。
  uint64_t handle{0};

  // 监听者独占每个通知处理器。
  using HandlerPtr = std::unique_ptr<TrimNotifyHandler>;
  // 按通知类型分派，未知值不会触发计数操作。
  boost::container::flat_map<TrimNotifyType, HandlerPtr> handlers;

 public:
  // 两类处理器共用管理器提供的计数服务。
  BucketTrimWatcher(rgw::sal::RadosStore* store, const rgw_raw_obj& obj,
                    TrimCounters::Server *counters)
    : store(store), obj(obj) {
    // 注册只读热点快照的请求。
    handlers.emplace(NotifyTrimCounters,
        std::make_unique<TrimCounters::Handler>(counters));
    // 注册会重置计数的完成通知。
    handlers.emplace(NotifyTrimComplete,
        std::make_unique<TrimComplete::Handler>(counters));
  }

  // 析构时撤销监听再释放处理器。
  ~BucketTrimWatcher() {
    stop();
  }

  // 先定位共享对象，首次使用时允许多个网关竞争创建。
  int start(const DoutPrefixProvider *dpp) {
    // 打开对应池并取得后续监听使用的对象引用。
    int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
    // 定位失败时尚未注册回调，直接返回错误。
    if (r < 0) {
      return r;
    }

    // register a watch on the realm's control object
    // 在桶裁剪状态对象上注册当前回调并接收句柄。
    r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
    // 对象尚不存在时才尝试创建。
    if (r == -ENOENT) {
      constexpr bool exclusive = true;
      // 独占创建避免覆盖其他网关刚建立的状态。
      r = ref.ioctx.create(ref.obj.oid, exclusive);
      // 本机创建成功或另一网关先创建都可重新注册。
      if (r == -EEXIST || r == 0) {
        r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
      }
    }
    // 创建或重试失败时关闭已打开的池上下文。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "Failed to watch " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
      ref.ioctx.close();
      return r;
    }

    ldpp_dout(dpp, 10) << "Watching " << ref.obj.oid << dendl;
    return 0;
  }

  // 断线时利用原对象引用重建监听。
  int restart() {
    // 先尝试注销旧句柄，失败也继续注册新监听。
    int r = ref.ioctx.unwatch2(handle);
    if (r < 0) {
      lderr(store->ctx()) << "Failed to unwatch on " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
    }
    // 用新注册得到的句柄识别后续回调。
    r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
    // 重建失败就关闭上下文，此处不循环重试。
    if (r < 0) {
      lderr(store->ctx()) << "Failed to restart watch on " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
      ref.ioctx.close();
    }
    return r;
  }

  // 有注册句柄时先撤销监听再关闭池上下文。
  void stop() {
    if (handle) {
      ref.ioctx.unwatch2(handle);
      ref.ioctx.close();
    }
  }

  /// respond to bucket trim notifications
  // 按当前监听句柄分派通知并以原通知编号应答。
  void handle_notify(uint64_t notify_id, uint64_t cookie,
                     uint64_t notifier_id, bufferlist& bl) override {
    // 旧句柄的迟到通知直接丢弃，不参与新一轮统计。
    if (cookie != handle) {
      return;
    }
    bufferlist reply;
    try {
      auto p = bl.cbegin();
      TrimNotifyType type;
      // 从载荷开头解出类型，剩余内容交给对应处理器。
      decode(type, p);

      auto handler = handlers.find(type);
      // 只有已注册的通知类型才能调用管理器。
      if (handler != handlers.end()) {
        // 处理器把返回载荷填入本次通知专用的缓冲区。
        handler->second->handle(p, reply);
      } else {
        lderr(store->ctx()) << "no handler for notify type " << type << dendl;
      }
    // 解码异常仅记录，仍会走下方的应答路径。
    } catch (const buffer::error& e) {
      lderr(store->ctx()) << "Failed to decode notification: " << e.what() << dendl;
    }
    // 即使类型未知或解码失败也应答，收到确认不等于得到有效计数。
    ref.ioctx.notify_ack(ref.obj.oid, notify_id, cookie, reply);
  }

  /// reestablish the watch if it gets disconnected
  // 只有当前监听的连接断开才尝试恢复。
  void handle_error(uint64_t cookie, int err) override {
    // 忽略重注册之前的迟到错误。
    if (cookie != handle) {
      return;
    }
    // 其他错误不会在此触发重注册。
    if (err == -ENOTCONN) {
      ldout(store->ctx(), 4) << "Disconnected watch on " << ref.obj << dendl;
      // 就地尝试恢复一次，失败由重建过程记录。
      restart();
    }
  }
};


/// Interface to communicate with the trim manager about completed operations
// 在选桶与单桶收尾之间共享本机近期处理记录。
struct BucketTrimObserver {
  virtual ~BucketTrimObserver() = default;

  // 接管已处理的实例键，供后续选桶过滤。
  virtual void on_bucket_trimmed(std::string&& bucket_instance) = 0;
  // 查询本机近期列表，不向其他网关取状态。
  virtual bool trimmed_recently(const std::string_view& bucket_instance) = 0;
};

/// trim each bilog shard to the given marker, while limiting the number of
/// concurrent requests
// 对索引内日志按分片限流，逐一把结束游标交给对象类调用。
class BucketTrimShardCollectCR : public RGWShardCollectCR {
  // 每个收集器至多同时调度十六个分片。
  static constexpr int MAX_CONCURRENT_SHARDS = 16;
  // 将父任务的日志上下文传给分片协程。
  const DoutPrefixProvider *dpp;
  // 借用驱动定位索引对象并发起异步写。
  rgw::sal::RadosStore* const store;
  // 引用父协程持有的桶信息，直到分片任务收齐。
  const RGWBucketInfo& bucket_info;
  // 复制目标索引布局，避免用新一代的分片位置解释旧游标。
  rgw::bucket_index_layout_generation generation;
  // 每个槽位保存同编号分片允许裁剪到的位置。
  const std::vector<std::string>& markers; //< shard markers to trim
  // 下个待检查的分片下标，跨多次调度保留。
  size_t i{0}; //< index of current shard marker

  // 将没有更多日志可删视为完成，其他负值交由收集器汇总。
  int handle_result(int r) override {
    if (r == -ENODATA) { // ENODATA is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to trim bilog shard: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 将单桶的布局和游标表绑定到受并发上限约束的收集器。
  BucketTrimShardCollectCR(const DoutPrefixProvider *dpp,
                           rgw::sal::RadosStore* store, const RGWBucketInfo& bucket_info,
			   const rgw::bucket_index_layout_generation& generation,
                           const std::vector<std::string>& markers)
    : RGWShardCollectCR(store->ctx(), MAX_CONCURRENT_SHARDS),
      dpp(dpp), store(store), bucket_info(bucket_info),
      generation(generation), markers(markers)
  {}
  // 每次至多发出一个请求，耗尽游标后返回假。
  bool spawn_next() override;
};

// 连续跳过无进度分片，直至发出任务或扫描结束。
bool BucketTrimShardCollectCR::spawn_next()
{
  while (i < markers.size()) {
    const auto& marker = markers[i];
    // 先保存当前编号再前移，空标记也占一个分片位置。
    const auto shard_id = i++;

    // skip empty markers
    // 空位置没有可提交的裁剪边界。
    if (!marker.empty()) {
      ldpp_dout(dpp, 10) << "trimming bilog shard " << shard_id
          << " of " << bucket_info.bucket << " at marker " << marker << dendl;
      // 从空起点裁到该分片上界，子栈结果由基类统一回收。
      spawn(new RGWRadosBILogTrimCR(dpp, store, bucket_info, shard_id,
                                    generation, std::string{}, marker),
            false);
      // 只在确实启动子任务时通知基类增加在途计数。
      return true;
    }
  }
  // 所有槽位已检查，基类接着等待剩余请求。
  return false;
}

/// Delete a BI generation, limiting the number of requests in flight.
// 对退役代逐分片删除索引对象，区别于只裁剪其中的日志。
class BucketCleanIndexCollectCR : public RGWShardCollectCR {
  // 索引删除也限制为每桶最多十六个在途分片。
  static constexpr int MAX_CONCURRENT_SHARDS = 16;
  // 为分片定位提供调用方上下文。
  const DoutPrefixProvider *dpp;
  // 从驱动取得底层存储接口。
  rgw::sal::RadosStore* const store;
  // 借用待写回的桶信息副本定位旧索引。
  const RGWBucketInfo& bucket_info;
  // 保留已从候选日志列表移除的那一代索引布局。
  rgw::bucket_index_layout_generation index;
  // 从零开始逐个分派删除请求。
  uint32_t shard = 0;
  // 分片数取自退役布局，不能套用当前索引的分片数。
  const uint32_t num_shards = rgw::num_shards(index);

  // 重跑时允许部分索引已经删除，其余错误上交。
  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "clean index: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 初始化旧代删除任务并将并发控制交给基类。
  BucketCleanIndexCollectCR(const DoutPrefixProvider *dpp,
			    rgw::sal::RadosStore* store,
			    const RGWBucketInfo& bucket_info,
			    rgw::bucket_index_layout_generation index)
    : RGWShardCollectCR(store->ctx(), MAX_CONCURRENT_SHARDS),
      dpp(dpp), store(store), bucket_info(bucket_info),
      index(index)
  {}
  // 每次为一个尚未调度的分片构造删除协程。
  bool spawn_next() override {
    // 到达退役布局的分片总数后不再派发。
    if (shard < num_shards) {
      RGWRados::BucketShard bs(store->getRados());
      // 用旧布局解析对象位置，此处未单独检查初始化返回值。
      bs.init(dpp, bucket_info, index, shard, null_yield);
      // 将对象引用移入删除子栈，不等待它完成就可继续分派。
      spawn(new RGWRadosRemoveOidCR(store, std::move(bs.bucket_obj), nullptr),
	    false);
      // 已派发的编号不再重复使用。
      ++shard;
      return true;
    } else {
      return false;
    }
  }
};

// per-shard FIFO bilog trim coroutine.
// 用完成通知把单分片队列裁剪接回当前协程栈。
class RGWFIFOBILogTrimShardCR : public RGWSimpleCoroutine {
  // 保存构造时传入的日志上下文。
  const DoutPrefixProvider *dpp;
  // 借用驱动访问桶日志后端。
  rgw::sal::RadosStore *store;
  // 引用父任务保留的桶身份信息。
  const RGWBucketInfo& bucket_info;
  // 复制日志代，后端用它和桶实例、分片号共同定位队列。
  const rgw::bucket_log_layout_generation log_layout;
  // 分片编号对应最小游标表的下标。
  const int shard_id;
  // 将传入的字符串视图复制成跨异步等待有效的游标。
  const std::string marker;
  // 持有异步完成通知，供恢复执行时读取返回值。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
 public:
  // 为一个分片固定本轮的裁剪目标。
  RGWFIFOBILogTrimShardCR(const DoutPrefixProvider *dpp,
                           rgw::sal::RadosStore* store,
                           const RGWBucketInfo& bucket_info,
                           const rgw::bucket_log_layout_generation& log_layout,
                           int shard_id,
                           std::string_view marker)
    : RGWSimpleCoroutine(store->ctx()),
      dpp(dpp), store(store), bucket_info(bucket_info),
      log_layout(log_layout), shard_id(shard_id), marker(marker) {}

  // 绑定当前栈的通知器并返回后端的提交状态。
  int send_request(const DoutPrefixProvider *dpp) override {
    cn = stack->create_completion_notifier();
    // 后端打开日志池后异步裁剪队列，打开失败可在提交时直接返回。
    return store->svc()->bilog_rados->trim_shard(
        dpp, bucket_info, log_layout, shard_id, marker, cn->completion());
  }

  // 等待结束后向父任务报告实际裁剪结果。
  int request_complete() override {
    int r = cn->completion()->get_return_value();
    set_status() << "FIFO bilog trim shard complete; ret=" << r;
    return r;
  }
};

// remove all cls_fifo head + part objects for a retired FIFO bilog generation
// 一次提交整代队列清理，供旧索引已处理后的回收路径使用。
class RGWFIFOBILogRemoveShardsCR : public RGWSimpleCoroutine {
  // 借用驱动选择队列日志服务。
  rgw::sal::RadosStore *store;
  // 自持桶信息副本，后端使用其中的实例标识。
  const RGWBucketInfo bucket_info;
  // 退役布局给出队列代号与需清理的分片数。
  const rgw::bucket_log_layout_generation log_layout;
  // 通过一个完成通知接收整代清理结果。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
 public:
  // 创建任务时保存退役代信息，避免后续依赖可变的布局列表。
  RGWFIFOBILogRemoveShardsCR(rgw::sal::RadosStore* store,
                              const RGWBucketInfo& bucket_info,
                              const rgw::bucket_log_layout_generation& log_layout)
    : RGWSimpleCoroutine(store->ctx()), store(store),
      bucket_info(bucket_info), log_layout(log_layout) {}

  // 提交删除该代队列头及数据部分的异步工作。
  int send_request(const DoutPrefixProvider *dpp) override {
    cn = stack->create_completion_notifier();
    // 将完成对象交给后端，立即返回值只反映提交阶段。
    return store->svc()->bilog_rados->remove_log_shards(
        dpp, bucket_info, log_layout, cn->completion());
  }
  // 把异步结果交给单桶流程判断是否可以更新布局。
  int request_complete() override {
    int r = cn->completion()->get_return_value();
    set_status() << "FIFO bilog remove shards complete. ret=" << r;
    return r;
  }
};

// 一份对端状态把增量游标和解释它们所需的日志代绑定。
struct StatusShards {
  // 旧协议按第零代解释，缺少同步状态另用最大值表示。
  uint64_t generation = 0;
  // 按分片顺序保留对端报告的增量同步信息。
  std::vector<rgw_bucket_shard_sync_info> shards;
};

// 读取一个目标区域针对给定源桶的合并同步状态。
class RGWReadRemoteStatusShardsCR : public RGWCoroutine {
  // 保留发起查询时的日志上下文。
  const DoutPrefixProvider *dpp;
  // 从驱动的区域服务查找目标连接。
  rgw::sal::RadosStore* const store;
  // 创建远端读取协程所需的运行上下文。
  CephContext *cct;
  // 借用本轮共享的网络管理器。
  RGWHTTPManager *http;
  // 复制源桶实例键，供请求参数引用。
  std::string bucket_instance;
  // 目标区域决定向哪条连接发送请求。
  const rgw_zone_id zid;
  // 本区域作为同步来源写入查询参数。
  const std::string& zone_id;
  // 指向父协程预分配的独立响应槽。
  StatusShards *p;

public:
  // 分别保存源区域、目标区域和结果地址，避免混淆查询方向。
  RGWReadRemoteStatusShardsCR(const DoutPrefixProvider *dpp,
				    rgw::sal::RadosStore* const store,
            CephContext *cct,
            RGWHTTPManager *http,
				    std::string bucket_instance,
            const rgw_zone_id zid,
            const std::string& zone_id,
            StatusShards *p)
    : RGWCoroutine(cct), dpp(dpp), store(store),
      cct(cct), http(http), bucket_instance(bucket_instance),
      zid(zid), zone_id(zone_id), p(p) {}

  // 取得目标连接后提交状态查询，将缺少状态与读取失败分开上报。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      yield {
        auto& zone_conn_map = store->svc()->zone->get_zone_conn_map();
        // 按目标区域标识查找连接。
        auto ziter = zone_conn_map.find(zid);
        // 缺少连接时取消该桶本轮处理，不能推定对端已追平。
        if (ziter == zone_conn_map.end()) {
          ldpp_dout(dpp, 0) << "WARNING: no connection to zone " << zid << ", can't trim bucket: " << bucket_instance << dendl;
          return set_cr_error(-ECANCELED);
        }

        // query data sync status from each sync peer
        // 请求第二版合并状态，使对端汇总来自本源桶的同步进度。
        rgw_http_param_pair params[] = {
          { "type", "bucket-index" },
          { "status", nullptr },
          { "options", "merge" },
          { "bucket", bucket_instance.c_str() }, /* equal to source-bucket when `options==merge` and source-bucket
                                                    param is not provided */
          { "source-zone", zone_id.c_str() },
          { "version", "2" },
          { nullptr, nullptr }
        };

        // 等远端响应解码到目标槽位后再检查请求结果。
        call(new RGWReadRESTResourceCR<StatusShards>(cct, ziter->second, http, "/admin/log/", params, p));
      }

      // 除缺少状态外的请求错误直接阻止本轮裁剪。
      if (retcode < 0 && retcode != -ENOENT) {
        return set_cr_error(retcode);
      // 未初始化的同步状态也可能返回不存在。
      } else if (retcode == -ENOENT) {
        // the peer has no bucket-index sync status for this bucket which does
        // not by itself mean it is deleted there (an uninitialized sync status,
        // e.g. no data written yet, looks the same). UINT64_MAX just excludes
        // this peer from the minimum trim generation; we will confirm real
        // deletion via the bucket entrypoint before removing anything.
        // 以最大代号排除该响应对最小代的限制，保留后续核验入口的机会。
        p->generation = UINT64_MAX;
        ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
          << ": peer zone=" << zid.id << " has no sync status (-ENOENT); "
          << "excluding it from the trim generation" << dendl;
      }

      return set_cr_done();
    }
    return 0;
  }
};


/// result of a metadata GET for a bucket ENTRYPOINT, unwrapping the
/// {"key":..., "ver":..., "mtime":..., "data":{...}} envelope returned by
/// /admin/metadata/bucket/<key>
// 从元数据主区域返回的外层记录中提取桶入口。
struct RGWBucketEntrypointMetadataResult {
  // 入口包含当前桶名所指向的实例信息。
  RGWBucketEntryPoint data;

  // 只解码业务数据，外层元数据版本不参与本次身份比较。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("data", data, obj);
  }
};

/// Resolve a bucket's entrypoint to the instance id it currently points at.
///
/// The entrypoint is a reliable deletion signal: its removal is a real metadata
/// op (unlike the no-op instance removal), so its absence means a deletion has synced.
/// But a zone's *local* entrypoint copy is not authoritative during creation: the
/// instance syncs to peers before the entrypoint does (put_linked_bucket_info() in
/// rgw_rados.cc writes the instance, then the entrypoint), so a peer can hold the
/// instance without yet holding the entrypoint: i.e., indistinguishable locally from
/// a real deletion.
/// The metadata master is authoritative and has the entrypoint immediately on
/// creation, so consult it, unless this zone is the master, whose local copy
/// is itself authoritative.
///
/// On success sets *bucket_id to the resolved instance id, or empty if the
/// entrypoint no longer exists. Returns an error only if the authoritative copy
/// could not be read (the caller should then skip and retry on a later cycle).
// 向元数据主区域确认同名桶当前指向的实例，避免误删尚在创建的桶。
class RGWReadMasterBucketEntrypointCR : public RGWCoroutine {
  // 用区域服务判断本机是否持有权威入口。
  rgw::sal::RadosStore* const store;
  // 非主区域借用网络管理器读取主区域元数据。
  RGWHTTPManager *http;
  // 保留待核验实例，查询入口只使用租户与桶名。
  const rgw_bucket bucket;
  // 回写当前实例标识，空串表示没有解析到实例。
  std::string *bucket_id;
  // 本地查询与调用协程共享结果对象。
  std::shared_ptr<rgw_get_bucket_info_result> local_result;
  // 远端分支在协程恢复前把入口解码到成员中。
  RGWBucketEntrypointMetadataResult master_result;

public:
  // 保存查询目标和调用方提供的回写位置。
  RGWReadMasterBucketEntrypointCR(rgw::sal::RadosStore* store,
                                  RGWHTTPManager *http,
                                  const rgw_bucket& bucket,
                                  std::string *bucket_id)
    : RGWCoroutine(store->ctx()), store(store), http(http),
      bucket(bucket), bucket_id(bucket_id),
      local_result(make_shared<rgw_get_bucket_info_result>()) {}

  // 按主区域所在位置选择本地查询或跨区读取。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 仅元数据主区域直接使用本地桶查询结果。
      if (store->svc()->zone->is_meta_master()) {
        // 省略旧实例标识，按租户和桶名解析当前入口。
        yield call(new RGWGetBucketInfoCR(store->svc()->async_processor, store,
                                          {bucket.tenant, bucket.name},
                                          local_result, dpp));
        // 主区域查无此桶时清空结果并按查询完成返回。
        if (retcode == -ENOENT) {
          bucket_id->clear();
          return set_cr_done();
        }
        // 其他错误保留给调用方决定是否推迟回收。
        if (retcode < 0) {
          return set_cr_error(retcode);
        }
        // 从已加载的桶取得实例标识，未返回桶对象时写空串。
        *bucket_id = local_result->bucket ? local_result->bucket->get_bucket_id()
                                          : std::string();
        return set_cr_done();
      }

      yield {
        // 非主区域需要连接权威数据源，不能凭本地缺失下结论。
        auto *master_conn = store->svc()->zone->get_master_conn();
        // 无法联系主区域时返回取消，外层会跳过该桶。
        if (!master_conn) {
          ldpp_dout(dpp, 0) << "WARNING: no connection to metadata master zone, "
            "can't resolve entrypoint for bucket=" << bucket << dendl;
          return set_cr_error(-ECANCELED);
        }
        // 构造不带实例号的入口键，允许识别同名重建。
        std::string key = rgw_bucket(bucket.tenant, bucket.name).get_key();
        rgw_http_param_pair params[] = { { "key", key.c_str() }, { nullptr, nullptr } };
        // 从桶入口元数据接口读取当前映射。
        call(new RGWReadRESTResourceCR<RGWBucketEntrypointMetadataResult>(
          cct, master_conn, http, "/admin/metadata/bucket", params, &master_result));
      }
      // 远端入口不存在与主区域本地未找到使用相同的空结果。
      if (retcode == -ENOENT) {
        bucket_id->clear();
        return set_cr_done();
      }
      // 其他读取错误不转换为删除信号。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      // 将实际指向的实例标识交给上层与旧实例比较。
      *bucket_id = master_result.data.bucket.bucket_id;
      return set_cr_done();
    }
    return 0;
  }
};


/// trim the bilog of all of the given bucket instance's shards
// 单桶流程先解析同步策略和消费进度，再选择整代回收或分片裁剪。
class BucketTrimInstanceCR : public RGWCoroutine {
  // 限制更新桶实例布局时因版本冲突产生的写入尝试次数。
  static constexpr auto MAX_RETRIES = 25u;
  // 借用驱动读取策略并操作索引和实例元数据。
  rgw::sal::RadosStore* const store;
  // 跨区域状态查询共用此网络管理器。
  RGWHTTPManager *const http;
  // 将处理过的实例键移交给本机近期列表。
  BucketTrimObserver *const observer;
  // 从选桶列表复制实例键，完成时可转移所有权。
  std::string bucket_instance;
  // 携带源区域与具体桶实例的策略查询参数。
  rgw_bucket_get_sync_policy_params get_policy_params;
  // 共享策略结果维持其内部桶信息在异步调用期间有效。
  std::shared_ptr<rgw_bucket_get_sync_policy_result> source_policy;
  // 保存主区域按桶名解析出的当前实例号。
  std::string cur_entrypoint_bucket_id;
  // 从候选元数据键解析出的源桶标识。
  rgw_bucket bucket;
  // 作为查询同步策略和远端进度的源区域。
  const std::string& zone_id; //< my zone id
  // 孤立实例删除分支使用独立的可写副本。
  RGWBucketInfo _bucket_info;
  // 借用策略处理器提供的只读桶信息。
  const RGWBucketInfo *pbucket_info; //< pointer to bucket instance info to locate bucket indices
  // 跨等待保留对端查询子栈的结果。
  int child_ret = 0;
  // 在最小代计算等辅助方法中沿用调用方上下文。
  const DoutPrefixProvider *dpp;
  // 每个不同目标区域对应一个状态槽位。
  std::vector<StatusShards> peer_status; //< sync status for each peer

  /// The log generation to trim
  // 正常情况下保存最慢对端所在代的本地布局。
  rgw::bucket_log_layout_generation totrim;

  /// Generation to be cleaned/New bucket info (if any)
  // 前项为待写回的桶信息，后项单独保存将要删除的旧代。
  std::optional<std::pair<RGWBucketInfo,
			  rgw::bucket_log_layout_generation>> clean_info;
  /// Maximum number of times to attempt to put bucket info
  // 每次冲突重读后仍需移除原代时递增。
  unsigned retries = 0;

  // 把对端最小代解析为本地布局，区分无对端和对端均无状态。
  int take_min_generation() {
    // Initialize the min_generation to the bucket's current
    // generation, used in case we have no peers.
    // 空目标集沿用最新本地代，调用前已排除空布局。
    auto min_generation = pbucket_info->layout.logs.back().gen;

    // Determine the minimum generation
    // 存在目标时用最小回报代替换缺省值。
    if (auto m = std::min_element(peer_status.begin(),
				  peer_status.end(),
				  [](const StatusShards& l,
				     const StatusShards& r) {
				    return l.generation < r.generation;
				  }); m != peer_status.end()) {
      min_generation = m->generation;
    }

    // 全部响应都缺少状态时没有具体布局可选。
    if (min_generation == UINT64_MAX) {
      // no peer is syncing this bucket (all returned -ENOENT); this alone does
      // not confirm deletion: we will check the entrypoint before cleanup.
      // 只设置哨兵代号，后续不能把它当作实际分片布局。
      totrim.gen = UINT64_MAX;
      return 0;
    }

    ldpp_dout(dpp, 10) << "min_generation is " << min_generation << dendl;
    auto& logs = pbucket_info->layout.logs;
    // 在本地保留的日志代中精确匹配，避免跨代解释分片位置。
    auto log = std::find_if(logs.begin(), logs.end(),
			    rgw::matches_gen(min_generation));
    // 找不到对端仍在使用的代时停止处理，不能擅自改用最新代。
    if (log == logs.end()) {
      ldpp_dout(dpp, 5) << __PRETTY_FUNCTION__ << ":" << __LINE__
			<< "ERROR: No log layout for min_generation="
			<< min_generation << dendl;
      return -ENOENT;
    }

    // 复制匹配到的布局供后续分片裁剪。
    totrim = *log;
    return 0;
  }

  // every peer returned -ENOENT for this bucket's sync status (no peer is
  // syncing it). NOTE: this alone does not confirm deletion. A live bucket
  // whose sync status is not yet initialized looks the same; the entrypoint
  // check in operate() disambiguates.
  // 该谓词只说明所有对端均无状态，桶是否删除还需独立证据。
  bool all_peers_report_bucket_gone() const {
    return totrim.gen == UINT64_MAX;
  }

  // the local layout already carries the Deleted flag, i.e. metadata sync has
  // delivered the deletion to this zone. That is authoritative on its own, so
  // the normal Deleted-driven cleanup applies and we can skip the entrypoint
  // round-trip to the metadata master.
  // 只检查本地最后一个日志布局是否已标明删除。
  bool locally_confirmed_deleted() const {
    return pbucket_info->layout.logs.back().layout.type == rgw::BucketLogType::Deleted;
  }

  /// If there is a generation below the minimum, prepare to clean it up.
  // 在桶信息副本中规划最多一代回收，尚未向存储提交删除。
  int maybe_remove_generation() {
    // 已有待清理项时不重复摘除下一代。
    if (clean_info)
      return 0;

    // 本地删除标志决定是否允许回收与最小代相等的首代。
    bool deleted_type = locally_confirmed_deleted();
    // 正常只退役早于最慢对端的首代，已标删除时也允许相等。
    if (pbucket_info->layout.logs.front().gen < totrim.gen ||
      (pbucket_info->layout.logs.front().gen <= totrim.gen && deleted_type)) {
      // 复制桶信息，保留策略返回的原布局以供核对。
      clean_info = {*pbucket_info, {}};
      auto log = clean_info->first.layout.logs.cbegin();
      // 将旧代另存后才能从待写回列表中移除。
      clean_info->second = *log;

      // the local zone still sees this bucket as a normal live bucket
      // with one generation and no Deleted flag.
      // 仅剩一个布局且未标删除时，不能按普通退役流程得到空列表。
      if (clean_info->first.layout.logs.size() == 1 && !deleted_type) {
	// 若有真实对端代仍要移除唯一布局，按状态矛盾报错。
	if (!all_peers_report_bucket_gone()) { // unexpected: a peer reported a real generation but local has only one
	  ldpp_dout(dpp, -1)
	    << "Critical error! Attempt to remove only log generation! "
	    << "log.gen=" << log->gen << ", totrim.gen=" << totrim.gen
	    << dendl;
	  return -EIO;
	}
	ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
	  << " all peers gone, deferring instance removal" << dendl;
	// 全部缺少状态时撤销整代清理计划，交由孤立实例路径收尾。
	clean_info = std::nullopt;
	return 0;
      }
      // 此时只修改内存中的候选布局，实际写回在旧分片清理之后。
      clean_info->first.layout.logs.erase(log);
    }
    return 0;
  }


 public:
  // 为每个选中的桶建立独立的策略和进度查询状态。
  BucketTrimInstanceCR(rgw::sal::RadosStore* store, RGWHTTPManager *http,
                       BucketTrimObserver *observer,
                       const std::string& bucket_instance,
                       const DoutPrefixProvider *dpp)
    : RGWCoroutine(store->ctx()), store(store),
      http(http), observer(observer),
      bucket_instance(bucket_instance),
      zone_id(store->svc()->zone->get_zone().id),
      dpp(dpp) {
    // 把元数据键拆成后续策略查询所需的桶标识。
    rgw_bucket_parse_bucket_key(cct, bucket_instance, &bucket, nullptr);
    // 预留跨异步策略查询共享的结果对象。
    source_policy = make_shared<rgw_bucket_get_sync_policy_result>();
  }

  // 串联状态收集、删除核验、旧代回收和当前代裁剪。
  int operate(const DoutPrefixProvider *dpp) override;
};

namespace {
/// populate the status with the minimum stable marker of each shard
// 只在同一日志代内比较各分片的增量位置。
int take_min_status(
  CephContext *cct,
  const uint64_t min_generation,
  std::vector<StatusShards>::const_iterator first,
  std::vector<StatusShards>::const_iterator last,
  std::vector<std::string> *status, const DoutPrefixProvider *dpp) {
  // 逐个核对目标区域的代号及分片数量。
  for (auto peer = first; peer != last; ++peer) {
    // Peers on later generations don't get a say in the matter
    // 更高代和缺失状态哨兵都不参与本代位置比较。
    if (peer->generation > min_generation) {
      continue;
    }
    // 分片数不一致时无法按下标对齐，整次计算失败。
    if (peer->shards.size() != status->size()) {
    ldpp_dout(dpp, 5) << __PRETTY_FUNCTION__ << ":"
    << "ERROR: shards don't match. peer shard:" << peer->shards.size() << " my shards:" << status->size()
    << "for generation:" << peer->generation << dendl;
      // all peers must agree on the number of shards
      return -EINVAL;
    }

    // 每个参与比较的区域都从第零分片开始。
    auto m = status->begin();
    // 依次把对应分片的增量游标并入结果。
    for (auto& shard : peer->shards) {
      auto& marker = *m++;
      // always take the first marker, or any later marker that's smaller
      // 首个回包若被跳过，后续回包仍可用较小位置替换预填的最大值。
      if (peer == first || marker > shard.inc_marker.position) {
	// 取较小的增量位置，空串会使该分片跳过裁剪。
	marker = std::move(shard.inc_marker.position);
      }
    }
  }
  return 0;
}
}

// 为远端状态请求提供兼容两种回包格式的解码入口。
template<>
inline int parse_decode_json<StatusShards>(
  StatusShards& s, bufferlist& bl)
{
  JSONParser p;
  // 文档语法错误直接返回无效参数，无需再尝试旧格式。
  if (!p.parse(bl.c_str(), bl.length())) {
    return -EINVAL;
  }

  try {
    bilog_status_v2 v;
    // 优先按带同步代号的第二版结构解码。
    decode_json_obj(v, &p);
    // 取增量同步代号作为分片游标的解释依据。
    s.generation = v.sync_status.incremental_gen;
    // 将各分片增量状态移交父协程的结果槽位。
    s.shards = std::move(v.inc_status);
  // 只有结构解码抛错才尝试旧协议。
  } catch (JSONDecoder::err& e) {
    try {
      // Fall back if we're talking to an old node that can't give v2
      // output.
      // 旧格式只提供分片数组，统一归入第零代。
      s.generation = 0;
      decode_json_obj(s.shards, &p);
    // 两种格式都无法解码时拒绝用该回包裁剪。
    } catch (JSONDecoder::err& e) {
      return -EINVAL;
    }
  }
  return 0;
}

/// coroutine that trims all shards of an InIndex bilog generation.
// 对索引内日志先归并分片上界，再交给限流收集器。
class TrimInIndexGenerationCR : public RGWCoroutine {
  // 保存传入的日志上下文。
  const DoutPrefixProvider *dpp;
  // 借用驱动访问桶索引。
  rgw::sal::RadosStore* const store;
  // 引用单桶任务所持有的实例信息。
  const RGWBucketInfo& bucket_info;
  // 目标日志布局决定本代索引的分片数。
  const rgw::bucket_log_layout_generation& totrim;
  // 借用已收齐的对端状态，计算过程中保持只读。
  const std::vector<StatusShards>& peer_status;
  // 分片上界保存在成员中，供异步收集器引用。
  std::vector<std::string> min_markers;

 public:
  // 由父协程在整个分片处理期间保留桶信息和状态表。
  TrimInIndexGenerationCR(const DoutPrefixProvider *dpp,
                          rgw::sal::RadosStore* store,
                          const RGWBucketInfo& bucket_info,
                          const rgw::bucket_log_layout_generation& totrim,
                          const std::vector<StatusShards>& peer_status)
    : RGWCoroutine(store->ctx()), dpp(dpp), store(store),
      bucket_info(bucket_info), totrim(totrim), peer_status(peer_status) {}

  // 为每个索引分片确定可裁剪范围并等待子任务结束。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 未分片布局也分配一个槽，无对端时保留最大上界。
      min_markers.assign(std::max(1u, rgw::num_shards(totrim.layout.in_index)),
                         RGWSyncLogTrimCR::max_marker);
      // 用同代对端的进度逐分片收紧上界。
      retcode = take_min_status(cct, totrim.gen, peer_status.cbegin(),
                                peer_status.cend(), &min_markers, dpp);
      // 进度无法对齐时不发出任何删除请求。
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to correlate InIndex bucket sync status from peers" << dendl;
        return set_cr_error(retcode);
      }
      ldpp_dout(dpp, 10) << "trimming InIndex bilogs for bucket=" << bucket_info.bucket
                         << " markers=" << min_markers
                         << ", shards=" << min_markers.size() << dendl;
      // 等限流收集器派完并收齐各分片的裁剪结果。
      yield call(new BucketTrimShardCollectCR(dpp, store, bucket_info,
                                              totrim.layout.in_index, min_markers));
      // 允许目标索引分片已经不存在。
      if (retcode == -ENOENT) {
        retcode = 0; // not fatal: shard removed unexpectedly
      }
      // 其他失败返回单桶调用方，不进入正常完成记录。
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to trim InIndex bilog shards: "
                          << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 队列日志只对具有具体消费位置的分片发起裁剪。
class TrimFIFOGenerationCR : public RGWCoroutine {
  // 保留创建任务时传入的日志上下文。
  const DoutPrefixProvider *dpp;
  // 借用驱动选择队列日志后端。
  rgw::sal::RadosStore* const store;
  // 从父任务借用桶实例信息以构造队列对象名。
  const RGWBucketInfo& bucket_info;
  // 引用被选中的队列代布局。
  const rgw::bucket_log_layout_generation& totrim;
  // 使用状态查询阶段已收齐的各区域回包。
  const std::vector<StatusShards>& peer_status;
  // 每个分片保留一个最小位置，初值为最大哨兵。
  std::vector<std::string> min_markers;

 public:
  // 固定本轮借用的桶、目标代与对端状态。
  TrimFIFOGenerationCR(const DoutPrefixProvider *dpp,
                       rgw::sal::RadosStore* store,
                       const RGWBucketInfo& bucket_info,
                       const rgw::bucket_log_layout_generation& totrim,
                       const std::vector<StatusShards>& peer_status)
    : RGWCoroutine(store->ctx()), dpp(dpp), store(store),
      bucket_info(bucket_info), totrim(totrim), peer_status(peer_status) {}

  // 并发提交具备进度的队列分片，回收结果后报告错误。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      // 根据队列布局分配位置表，至少保留第零分片。
      min_markers.assign(std::max(1u, rgw::num_shards(totrim.layout.fifo)),
                         RGWSyncLogTrimCR::max_marker);
      // 只合并与目标代相符的分片进度。
      retcode = take_min_status(cct, totrim.gen, peer_status.cbegin(),
                                peer_status.cend(), &min_markers, dpp);
      // 上界计算失败时不启动队列裁剪。
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to correlate FIFO bucket sync status from peers" << dendl;
        return set_cr_error(retcode);
      }
      ldpp_dout(dpp, 10) << "trimming FIFO bilogs for bucket=" << bucket_info.bucket
                         << " gen=" << totrim.gen
                         << " markers=" << min_markers << dendl;
      yield {
        // 一次遍历所有分片，按具体游标决定是否发起子栈。
        for (size_t i = 0; i < min_markers.size(); ++i) {
          const auto& m = min_markers[i];
          // 空位置和未被替换的最大哨兵均跳过，无对端时不会清空队列。
          if (m.empty() || m == RGWSyncLogTrimCR::max_marker) {
            continue;
          }
          ldpp_dout(dpp, 10) << "trimming FIFO bilog shard " << i
              << " of " << bucket_info.bucket << " at marker " << m << dendl;
          // 每个子协程复制自己的位置，父栈继续分派其余分片。
          spawn(new RGWFIFOBILogTrimShardCR(dpp, store, bucket_info,
                                             totrim, static_cast<int>(i), m),
                false);
        }
      }
      // -ENOENT means the shard was already trimmed/removed.
      retcode = 0;
      // 尚未发现致命错误时逐个等待并收取返回码。
      while (retcode == 0 && num_spawned() > 0) {
        yield wait_for_child();
        int r = 0;
        // 从已完成的子栈取出本次分片操作的结果。
        collect_next(&r);
        // 已经消失的分片可视为完成，其他负值终止正常收集。
        if (r < 0 && r != -ENOENT) {
          retcode = r;
        }
      }
      // 即使中途失败也等已提交的请求收尾，避免父任务先释放桶信息。
      drain_all();
      // 分片失败上报给单桶任务，已完成的裁剪不会回滚。
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to trim FIFO bilog shards: "
                          << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 从源桶策略确定消费方，再根据各方进度及桶入口选择清理路径。
int BucketTrimInstanceCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    ldpp_dout(dpp, 1) << "starting trim on bucket=" << bucket_instance << dendl;

    // 以本区域和具体桶实例作为源端查询条件。
    get_policy_params.zone = zone_id;
    get_policy_params.bucket = bucket;
    // 在异步处理器加载策略，结果由成员持有以跨越后续等待。
    yield call(new RGWBucketGetSyncPolicyHandlerCR(store->svc()->async_processor,
                                                   store,
                                                   get_policy_params,
                                                   source_policy,
                                                   dpp));
    // 读取策略失败时无法确定需保护哪些消费方。
    if (retcode < 0) {
      // 桶已不存在时省略错误日志，仍把返回码传给收集器。
      if (retcode != -ENOENT) {
        ldpp_dout(dpp, 0) << "ERROR: failed to fetch policy handler for bucket=" << bucket << dendl;
      }

      return set_cr_error(retcode);
    }

    // 从策略中借用桶信息，后续计算以这份布局为准。
    if (auto& opt_bucket_info = source_policy->policy_handler->get_bucket_info();
        opt_bucket_info) {
      pbucket_info = &(*opt_bucket_info);
    } else {
      /* this shouldn't really happen */
      // 策略没有附带桶信息时按实例缺失结束。
      return set_cr_error(-ENOENT);
    }

    // vector buckets are local to the zone and are never synced, so no peer
    // holds a sync status for them, and they have no S3 entrypoint. trimming
    // one would mistake it for a deleted bucket and remove its instance
    // 向量桶不参与跨区同步，必须在按入口判断删除之前排除。
    if (pbucket_info->is_vector()) {
      ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
          << " is a vector bucket, skipping trim" << dendl;
      return set_cr_done();
    }

    // 空日志列表无需处理，也不能再取首尾代。
    if (pbucket_info->layout.logs.empty()) {
      return set_cr_done(); // no bilogs to trim
    }

    // query peers for sync status
    set_status("fetching sync status from relevant peers");
    yield {
      // 只查询该源桶策略列出的目的区域。
      const auto& all_dests = source_policy->policy_handler->get_all_dests();

      vector<rgw_zone_id> zids;
      rgw_zone_id last_zid;
      // 目标按区域键排列，一个区域可包含多条同步管道。
      for (auto& diter : all_dests) {
        const auto& zid = diter.first;
        // 同一区域只发一次合并查询。
        if (zid == last_zid) {
          continue;
        }
        last_zid = zid;
        zids.push_back(zid);
      }

      // 发请求前一次性分配结果槽，避免扩容使已传出的指针失效。
      peer_status.resize(zids.size());

      auto p = peer_status.begin();
      // 并行查询各区域，按派发顺序分配槽位而非按返回顺序写入。
      for (auto& zid : zids) {
        // 子栈借用对应槽位，父栈稍后统一等待。
        spawn(new RGWReadRemoteStatusShardsCR(dpp, store, cct, http, bucket_instance, zid, zone_id, &*p), false);
        ++p;
      }
    }
    // wait for a response from each peer. all must respond to attempt trim
    // 所有目标都应答后才能计算最慢进度。
    while (num_spawned()) {
      yield wait_for_child();
      // 回收已完成的查询，检查子栈传播的错误。
      collect(&child_ret, nullptr);
      // 任何未被查询协程消化的失败都会阻断该桶裁剪。
      if (child_ret < 0) {
        // 先收尾仍可能写入状态表的其他查询。
        drain_all();
        return set_cr_error(child_ret);
      }
    }

    // Determine the minimum generation
    // 先选代再比较位置，不跨重分片边界直接比较游标。
    retcode = take_min_generation();
    // 无法将最小代对应到本地布局时放弃该桶。
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "failed to find minimum generation" << dendl;
      return set_cr_error(retcode);
    }

    // When all peers report -ENOENT the bucket may be deleted, or it may be a
    // live bucket whose sync status is not yet initialized (both look the same).
    // But, if the local layout already carries the Deleted flag, metadata sync has
    // delivered the deletion and that is authoritative on its own; i.e., go through
    // to the normal Deleted-driven cleanup below. Otherwise, confirm real deletion
    // by resolving the authoritative entrypoint before touching the instance
    // metadata; only an absent (or repointed) entrypoint means this instance is
    // truly gone.
    // 全部目标缺少状态且本地无删除标志时，必须另核验桶名的权威指向。
    if (all_peers_report_bucket_gone() && !locally_confirmed_deleted()) {
      // 查询元数据主区域，结果保存到当前协程的实例号字段。
      yield call(new RGWReadMasterBucketEntrypointCR(store, http, bucket,
                                                     &cur_entrypoint_bucket_id));
      // 核验失败按本轮跳过返回，不删除也不登记近期处理记录。
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "bucket=" << bucket_instance
          << " could not confirm deletion via entrypoint: " << cpp_strerror(retcode)
          << ", skipping to avoid removing a live bucket" << dendl;
        return set_cr_done();
      }
      // 同名入口仍指向原实例时保留整个实例及其日志。
      if (cur_entrypoint_bucket_id == pbucket_info->bucket.bucket_id) {
        // entrypoint still resolves to this instance: the bucket is live and its
        // sync status must be uninitialized, not deleted. Leave it alone.
        ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
          << " still has a live entrypoint, skipping (not deleted)" << dendl;
        return set_cr_done();
      }
      ldpp_dout(dpp, 10) << "bucket=" << bucket_instance
        << " entrypoint absent or repointed, treating as deleted" << dendl;
    }

    // 入口缺失或已改指后才能沿无状态路径规划清理，其他桶按代号判断。
    retcode = maybe_remove_generation();
    // 规划失败时旧索引尚未提交删除。
    if (retcode < 0) {
      ldpp_dout(dpp, 4) << "error removing old generation from log: "
			<< cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }

    // The no-Deleted-flag orphan path (#70858): all peers are gone, the
    // entrypoint check above confirmed the bucket is deleted, and there's no
    // generation cleanup pending. This is only reachable when the Deleted flag
    // never arrived. What remains is a single InIndex generation, so remove the
    // orphaned instance metadata directly.
    // 所有目标都无状态且未安排整代清理时，处理已核实的孤立实例。
    if (all_peers_report_bucket_gone() && !clean_info) {
      ldpp_dout(dpp, 1) << "all peers report bucket gone, removing "
			 << "orphaned bucket instance metadata" << dendl;
      // 复制只读策略信息，为异步删除提供可写的实例信息。
      _bucket_info = *pbucket_info;
      // 删除针对原实例键，避免按可能已重建的桶名重新定位。
      yield call(new RGWRemoveBucketInstanceInfoCR(
	store->svc()->async_processor,
	store, _bucket_info.bucket,
	_bucket_info, nullptr, dpp));
      // 孤立实例已不存在也算完成，其他错误阻止近期登记。
      if (retcode < 0 && retcode != -ENOENT) {
	ldpp_dout(dpp, 0) << "failed to remove instance bucket info: "
			  << cpp_strerror(retcode) << dendl;
	return set_cr_error(retcode);
      }
      // 交出实例键后立即结束，不再走分片裁剪。
      observer->on_bucket_trimmed(std::move(bucket_instance));
      return set_cr_done();
    }

    // 有退役计划时本轮只处理首代，不同时裁剪在用代。
    if (clean_info) {
      // 仅允许已知的索引内或队列布局进入物理清理。
      if (clean_info->second.layout.type != rgw::BucketLogType::InIndex &&
	  clean_info->second.layout.type != rgw::BucketLogType::FIFO) {
	ldpp_dout(dpp, 0) << "Unable to clean log of unknown type "
			  << clean_info->second.layout.type << dendl;
	return set_cr_error(-EINVAL);
      }

      // 两类布局都先用退役代保存的索引信息清除旧索引分片。
      yield call(new BucketCleanIndexCollectCR(dpp, store, clean_info->first,
					       clean_info->second.layout.in_index));
      // 索引清理失败时停止，尚未写回缩短后的日志列表。
      if (retcode < 0) {
	ldpp_dout(dpp, 0) << "failed to remove bucket-index shards for retired generation: "
			  << cpp_strerror(retcode) << dendl;
	return set_cr_error(retcode);
      }

      // -ENOENT is tolerated for idempotency on re-runs.
      // 队列布局在索引之外还有独立日志对象。
      if (clean_info->second.layout.type == rgw::BucketLogType::FIFO) {
	// 等整代队列清理完成再尝试修改实例元数据。
	yield call(new RGWFIFOBILogRemoveShardsCR(store, clean_info->first,
						  clean_info->second));
	// 重跑时允许队列已删除，其他失败保留原布局供后续处理。
	if (retcode < 0 && retcode != -ENOENT) {
	  ldpp_dout(dpp, 0) << "failed to remove FIFO log shards for retired generation: "
			    << cpp_strerror(retcode) << dendl;
	  return set_cr_error(retcode);
	}
      }

      // 最多尝试写入二十五次，冲突重试不重复提交前面的物理删除。
      while (clean_info && retries < MAX_RETRIES) {
	// 用删去旧代后的桶信息更新实例，保留现有扩展属性。
	yield call(new RGWPutBucketInstanceInfoCR(
		     store->svc()->async_processor,
		     store, clean_info->first, false, {},
		     no_change_attrs(), dpp));

	// Raced, try again.
	// 版本冲突时重新加载实例，不能用旧副本覆盖并发修改。
	if (retcode == -ECANCELED) {
	  // 将最新信息读回候选副本，另存的退役代仍用于比较。
	  yield call(new RGWGetBucketInstanceInfoCR(
		       store->svc()->async_processor,
		       store, clean_info->first.bucket,
		       &(clean_info->first), nullptr, dpp));
	  // 重读失败时终止，先前删除的分片不会恢复。
	  if (retcode < 0) {
	    ldpp_dout(dpp, 0) << "failed to get bucket info: "
			      << cpp_strerror(retcode) << dendl;
	    return set_cr_error(retcode);
	  }
	  // 只有重读后的首代仍是原目标时才重新删去该项。
	  if (clean_info->first.layout.logs.front().gen ==
	      clean_info->second.gen) {
	    // 在最新列表上重做修改，保留其他写入者增加的后续代。
	    clean_info->first.layout.logs.erase(
	      clean_info->first.layout.logs.begin());
	    // 达到上限会退出循环，此处没有额外返回冲突错误。
	    ++retries;
	    continue;
	  }
	  // Raced, but someone else did what we needed to.
	  // 首代已变化时按其他写入者已完成处理，不再移除新的首代。
	  retcode = 0;
	}

	// 非冲突写入失败直接上报。
	if (retcode < 0) {
	  ldpp_dout(dpp, 0) << "failed to put bucket info: "
			    << cpp_strerror(retcode) << dendl;
	  return set_cr_error(retcode);
	}

  //remove bucket instance metadata
  // 移除旧代后若删除标志已位于首项，就继续删除桶实例元数据。
  if (clean_info->first.layout.logs.front().layout.type == rgw::BucketLogType::Deleted) {
    // 用当前候选信息发起实例删除，等待结果再清空计划。
    yield call(new RGWRemoveBucketInstanceInfoCR(
      store->svc()->async_processor,
      store, clean_info->first.bucket,
      clean_info->first, nullptr, dpp));
    // 此分支上报所有删除错误，由外层收集器处理实例缺失。
    if (retcode < 0) {
      ldpp_dout(dpp, 0) << "failed to remove instance bucket info: "
                        << cpp_strerror(retcode) << dendl;
      return set_cr_error(retcode);
    }
  }

	// 清空计划以结束写回循环，本轮不继续处理下一代。
	clean_info = std::nullopt;
      }
    } else {
      // no old generation to clean. trim the active generation instead.
      // 无退役计划时按目标日志的存储类型选择裁剪流程。
      if (totrim.layout.type == rgw::BucketLogType::InIndex) {
	set_status("trimming InIndex bilog shards");
	// 索引内日志使用受并发限制的分片收集器。
	yield call(new TrimInIndexGenerationCR(dpp, store, *pbucket_info,
					       totrim, peer_status));
      // 队列日志要按本代队列的分片布局计算位置。
      } else if (totrim.layout.type == rgw::BucketLogType::FIFO) {
	set_status("trimming FIFO bilog shards");
	// 等队列分片收尾，保留子协程返回的失败状态。
	yield call(new TrimFIFOGenerationCR(dpp, store, *pbucket_info,
					    totrim, peer_status));
      } else {
	// 未知布局没有可用裁剪方式，按无效参数结束。
	ldpp_dout(dpp, 0) << "Unable to trim log of unknown type "
			  << totrim.layout.type << dendl;
	return set_cr_error(-EINVAL);
      }
      // 分片处理失败时跳过近期记录。
      if (retcode < 0) {
	return set_cr_error(retcode);
      }
    }

    // 将实例加入本机近期列表，写入重试耗尽也能到达此处，不能据此确认布局已写回。
    observer->on_bucket_trimmed(std::move(bucket_instance));
    return set_cr_done();
  }
  return 0;
}

/// trim each bucket instance while limiting the number of concurrent operations

// 以桶为单位限制在途任务数量，每个任务独立查询策略和进度。
class BucketTrimInstanceCollectCR : public RGWShardCollectCR {
  // 各桶共用同一驱动。
  rgw::sal::RadosStore* const store;
  // 把网络管理器借给各桶的远端查询。
  RGWHTTPManager *const http;
  // 各桶完成时向同一个本机观察者登记。
  BucketTrimObserver *const observer;
  // 指向父任务候选列表中下一个待派发的实例。
  std::vector<std::string>::const_iterator bucket;
  // 记录列表末尾，派发期间父任务不再改变列表。
  std::vector<std::string>::const_iterator end;
  // 向各单桶协程传递调用方上下文。
  const DoutPrefixProvider *dpp;

  // 允许选桶后实例已消失，其余错误留给基类汇总。
  int handle_result(int r) override {
    if (r == -ENOENT) { // ENOENT is not a fatal error
      return 0;
    }
    if (r < 0) {
      ldout(cct, 4) << "failed to trim bucket instance: " << cpp_strerror(r) << dendl;
    }
    return r;
  }
 public:
  // 将桶级并发上限交给基类并借用已选定的列表范围。
  BucketTrimInstanceCollectCR(rgw::sal::RadosStore* store, RGWHTTPManager *http,
                              BucketTrimObserver *observer,
                              const std::vector<std::string>& buckets,
                              int max_concurrent,
                              const DoutPrefixProvider *dpp)
    : RGWShardCollectCR(store->ctx(), max_concurrent),
      store(store), http(http), observer(observer),
      bucket(buckets.begin()), end(buckets.end()),
      dpp(dpp)
  {}
  // 每次有空位时尝试派发一个实例。
  bool spawn_next() override;
};

// 为当前候选创建独立子栈并推进列表位置。
bool BucketTrimInstanceCollectCR::spawn_next()
{
  // 没有候选时结束派发，基类仍会等待在途任务。
  if (bucket == end) {
    return false;
  }
  // 单桶任务复制实例键，父栈可继续派发。
  spawn(new BucketTrimInstanceCR(store, http, observer, *bucket, dpp), false);
  // 迭代器记录派发进度，不代表该桶已经处理成功。
  ++bucket;
  return true;
}

/// correlate the replies from each peer gateway into the given counter
// 汇总本区域各网关的热点计数，结果只影响选桶顺序。
int accumulate_peer_counters(bufferlist& bl, BucketChangeCounter& counter)
{
  // 每轮重新统计，避免上次快照重复计入。
  counter.clear();

  try {
    // decode notify responses
    auto p = bl.cbegin();
    // 按监听者的标识对保存应答载荷。
    std::map<std::pair<uint64_t, uint64_t>, bufferlist> replies;
    // 超时集合也要解码，此处不为缺席的监听者补计数。
    std::set<std::pair<uint64_t, uint64_t>> timeouts;
    // 按通知接口约定先读取回复再读取超时集合。
    decode(replies, p);
    decode(timeouts, p);

    // 逐个解开实际收到的应答。
    for (auto& peer : replies) {
      auto q = peer.second.cbegin();
      TrimCounters::Response response;
      // 每份应答都有自己的版本头和热点列表。
      decode(response, q);
      // 按实例键合并不同网关报告的同一桶。
      for (const auto& b : response.bucket_counters) {
        // 增量取报告中的次数，不能仅按报告该桶的网关数累计。
        counter.insert(b.bucket, b.count);
      }
    }
  // 任一回复损坏都中断汇总，调用方不会用部分结果选桶。
  } catch (const buffer::error& e) {
    return -EIO;
  }
  return 0;
}

/// metadata callback has the signature bool(string&& key, string&& marker)
// 回调接收实例键和续读位置，返回假表示名额已满。
using MetadataListCallback = std::function<bool(std::string&&, std::string&&)>;

/// lists metadata keys, passing each to a callback until it returns false.
/// on reaching the end, it will restart at the beginning and list up to the
/// initial marker
// 工作线程从上轮位置开始枚举，必要时回绕补选。
class AsyncMetadataList : public RGWAsyncRadosRequest {
  // 保存异步请求所属的运行上下文。
  CephContext *const cct;
  // 借用元数据管理器创建和释放枚举句柄。
  RGWMetadataManager *const mgr;
  // 按值持有待扫描的元数据区名称。
  const std::string section;
  // 起点也用作回绕后停止枚举的边界。
  const std::string start_marker;
  // 复制回调及其捕获的父协程引用。
  MetadataListCallback callback;

  // 工作线程执行枚举，结果经通知器传回。
  int _send_request(const DoutPrefixProvider *dpp) override;
 public:
  // 复制枚举参数并将调用协程与通知器交给基类。
  AsyncMetadataList(CephContext *cct, RGWCoroutine *caller,
                    RGWAioCompletionNotifier *cn, RGWMetadataManager *mgr,
                    const std::string& section, const std::string& start_marker,
                    const MetadataListCallback& callback)
    : RGWAsyncRadosRequest(caller, cn), cct(cct), mgr(mgr),
      section(section), start_marker(start_marker), callback(callback)
  {}
};

// 先扫描起点后的区间，再按需扫描开头至原起点。
int AsyncMetadataList::_send_request(const DoutPrefixProvider *dpp)
{
  // 两段扫描分别取得和释放枚举句柄。
  void* handle = nullptr;
  // 一次最多读取一个键以便与续读位置对应。
  std::list<std::string> keys;
  // 用后端的截断标志决定是否继续读取。
  bool truncated{false};
  // 枚举位置另从句柄取得，与实例键分开传递。
  std::string marker;

  // start a listing at the given marker
  // 从上次入选的冷桶位置恢复。
  int r = mgr->list_keys_init(dpp, section, start_marker, &handle);
  // 无效游标转到从头枚举的分支。
  if (r == -EINVAL) {
    // restart with empty marker below
  // 其他错误直接返回，不再使用无效句柄。
  } else if (r < 0) {
    ldpp_dout(dpp, 10) << "failed to init metadata listing: "
        << cpp_strerror(r) << dendl;
    return r;
  } else {
    ldpp_dout(dpp, 20) << "starting metadata listing at " << start_marker << dendl;

    // release the handle when scope exits
    // 正常结束、提前返回或读取失败都会释放第一段句柄。
    auto g = make_scope_guard([=, this] { mgr->list_keys_complete(handle); });

    // 逐项拉取直到区间结束或回调要求停止。
    do {
      // get the next key and marker
      // 每次只取一个键，避免提前停止时越过未处理的候选。
      r = mgr->list_keys_next(dpp, handle, 1, keys, &truncated);
      // 分页失败向上传播，不提交本轮新游标。
      if (r < 0) {
        ldpp_dout(dpp, 10) << "failed to list metadata: "
            << cpp_strerror(r) << dendl;
        return r;
      }
      // 从已推进的句柄取得本次读取后的续读位置。
      marker = mgr->get_marker(handle);

      // 空页不触发选桶回调，仍按截断标志决定是否继续。
      if (!keys.empty()) {
        ceph_assert(keys.size() == 1);
        auto& key = keys.front();
        // 将键和位置移交回调，名额已满时按成功返回。
        if (!callback(std::move(key), std::move(marker))) {
          return 0;
        }
      }
    } while (truncated);

    // 原起点为空说明已扫完全表，无需回绕。
    if (start_marker.empty()) {
      // already listed all keys
      return 0;
    }
  }

  // restart the listing from the beginning (empty marker)
  // 清除上一段句柄值，准备第二段枚举。
  handle = nullptr;

  // 用空起点补扫前半段或恢复无效游标。
  r = mgr->list_keys_init(dpp, section, "", &handle);
  // 重新初始化失败时结束枚举。
  if (r < 0) {
    ldpp_dout(dpp, 10) << "failed to restart metadata listing: "
        << cpp_strerror(r) << dendl;
    return r;
  }
  ldpp_dout(dpp, 20) << "restarting metadata listing" << dendl;

  // release the handle when scope exits
  // 第二段也在所有退出路径释放句柄。
  auto g = make_scope_guard([=, this] { mgr->list_keys_complete(handle); });
  do {
    // get the next key and marker
    // 继续逐项读取，确保能在原起点处停止。
    r = mgr->list_keys_next(dpp, handle, 1, keys, &truncated);
    // 读取错误不能当作已经抵达边界。
    if (r < 0) {
      ldpp_dout(dpp, 10) << "failed to list metadata: "
          << cpp_strerror(r) << dendl;
      return r;
    }
    // 以当前枚举位置判断是否已经越过原起点。
    marker = mgr->get_marker(handle);

    // 有候选键时才比较边界并调用回调。
    if (!keys.empty()) {
      ceph_assert(keys.size() == 1);
      auto& key = keys.front();
      // stop at original marker
      // 等于起点仍可入选，越过后停止以免重复扫描。
      if (marker > start_marker) {
        return 0;
      }
      // 回绕过程中也可因名额已满而提前成功结束。
      if (!callback(std::move(key), std::move(marker))) {
        return 0;
      }
    }
  } while (truncated);

  return 0;
}

/// coroutine wrapper for AsyncMetadataList
// 将工作线程上的枚举请求包装成可等待的协程。
class MetadataListCR : public RGWSimpleCoroutine {
  // 异步处理器负责排队，避免调度栈同步扫描全表。
  RGWAsyncRadosProcessor *const async_rados;
  // 元数据管理器的所有权保留在网关服务中。
  RGWMetadataManager *const mgr;
  // 提交前借用元数据区名称。
  const std::string& section;
  // 起始位置引用来自父协程读取的共享状态。
  const std::string& start_marker;
  // 保存选桶回调，构造工作请求时再复制。
  MetadataListCallback callback;
  // 非空表示尚有异步请求引用需要释放。
  RGWAsyncRadosRequest *req{nullptr};
 public:
  // 将枚举范围和回调保留到请求提交阶段。
  MetadataListCR(CephContext *cct, RGWAsyncRadosProcessor *async_rados,
                 RGWMetadataManager *mgr, const std::string& section,
                 const std::string& start_marker,
                 const MetadataListCallback& callback)
    : RGWSimpleCoroutine(cct), async_rados(async_rados), mgr(mgr),
      section(section), start_marker(start_marker), callback(callback)
  {}
  // 析构时也调用收尾逻辑，覆盖未正常完成的请求。
  ~MetadataListCR() override {
    request_cleanup();
  }

  // 构造带当前栈唤醒通知的枚举任务。
  int send_request(const DoutPrefixProvider *dpp) override {
    req = new AsyncMetadataList(cct, this, stack->create_completion_notifier(),
                                mgr, section, start_marker, callback);
    // 入队成功后由工作线程执行，尚不能使用候选结果。
    async_rados->queue(req);
    return 0;
  }
  // 恢复后读取工作线程实际返回的枚举状态。
  int request_complete() override {
    return req->get_ret_status();
  }
  // 释放持有的引用并撤下尚未触发的通知器。
  void request_cleanup() override {
    // 仅在仍持有请求时执行释放。
    if (req) {
      // 请求内部与完成回调共用锁，避免对同一个通知器重复释放。
      req->finish();
      // 置空后析构再调用清理也不会重复释放。
      req = nullptr;
    }
  }
};

// 一轮依次汇总热点、补选冷桶、调度裁剪和发布完成通知。
class BucketTrimCR : public RGWCoroutine {
  // 借用驱动访问元数据服务及共享状态对象。
  rgw::sal::RadosStore* const store;
  // 交给单桶任务查询消费区域的进度。
  RGWHTTPManager *const http;
  // 管理器提供本轮的选桶预算和并发限制。
  const BucketTrimConfig& config;
  // 过滤冷桶和登记处理结果共用本机观察者。
  BucketTrimObserver *const observer;
  // 共享对象承载轮询锁、枚举状态和网关通知。
  const rgw_raw_obj& obj;
  // 单调时间用于计算整轮耗时。
  ceph::mono_time start_time;
  // 跨等待保留热点查询的聚合回复。
  bufferlist notify_replies;
  // 本轮私有汇总表独立于本机的变更计数。
  BucketChangeCounter counter;
  // 先存热点再补冷桶，分派期间保持列表稳定。
  std::vector<std::string> buckets; //< buckets selected for trim
  // 保存从共享对象读取的枚举起点。
  BucketTrimStatus status;
  // 以读取时的版本约束写回，检测并发更新。
  RGWObjVersionTracker objv; //< version tracker for trim status object
  // 仅在接受冷桶时才更新待写回位置。
  std::string last_cold_marker; //< position for next trim marker
  // 向状态读写及单桶任务传递调用方上下文。
  const DoutPrefixProvider *dpp;

  // 全局列表按桶实例元数据枚举。
  static const std::string section; //< metadata section for bucket instances
 public:
  // 绑定管理器资源，按配置限制本轮汇总表容量。
  BucketTrimCR(rgw::sal::RadosStore* store, RGWHTTPManager *http,
               const BucketTrimConfig& config, BucketTrimObserver *observer,
               const rgw_raw_obj& obj, const DoutPrefixProvider *dpp)
    : RGWCoroutine(store->ctx()), store(store), http(http), config(config),
      observer(observer), obj(obj), counter(config.counter_size), dpp(dpp)
  {}

  // 运行一次裁剪协调流程。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 按实例枚举可区分同名桶的不同实例。
const std::string BucketTrimCR::section{"bucket.instance"};

// 分开维护本轮选桶进度与每个桶的处理结果。
int BucketTrimCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 记录起始时间以统计本轮耗时。
    start_time = ceph::mono_clock::now();

    // 零预算跳过热点查询和冷桶补选，仍进入轮次收尾。
    if (config.buckets_per_interval) {
      // query watch/notify for hot buckets
      ldpp_dout(dpp, 10) << "fetching active bucket counters" << dendl;
      set_status("fetching active bucket counters");
      yield {
        // request the top bucket counters from each peer gateway
        // 通知首字段指定热点快照处理器。
        const TrimNotifyType type = NotifyTrimCounters;
        // 向每个监听者请求最多三十二项。
        TrimCounters::Request request{32};
        bufferlist bl;
        // 先写类型再写请求体，与监听者解码顺序一致。
        encode(type, bl);
        encode(request, bl);
        // 按毫秒超时等待监听者回复并保存聚合载荷。
        call(new RGWRadosNotifyCR(store, obj, bl, config.notify_timeout_ms,
                                  &notify_replies));
      }
      // 通知失败时中止整轮，不使用部分回复。
      if (retcode < 0) {
        ldpp_dout(dpp, 10) << "failed to fetch peer bucket counters" << dendl;
        return set_cr_error(retcode);
      }

      // select the hottest buckets for trim
      // 汇总各监听者对同一实例的活动计数。
      retcode = accumulate_peer_counters(notify_replies, counter);
      // 解码出错则放弃本轮候选。
      if (retcode < 0) {
        ldout(cct, 4) << "failed to correlate peer bucket counters" << dendl;
        return set_cr_error(retcode);
      }
      // 预留冷热桶合计的名额。
      buckets.reserve(config.buckets_per_interval);

      // 先扣除冷桶保留数，此处没有校验它是否超过总预算。
      const int max_count = config.buckets_per_interval -
                            config.min_cold_buckets_per_interval;
      // 从汇总表按频次选出热点配额内的实例。
      counter.get_highest(max_count,
        [this] (const std::string& bucket, int count) {
          // 复制实例键供后续单桶任务使用。
          buckets.push_back(bucket);
        });
    }

    // 热点未填满总预算时从全局列表补齐。
    if (buckets.size() < config.buckets_per_interval) {
      // read BucketTrimStatus for marker position
      set_status("reading trim status");
      using ReadStatus = RGWSimpleRadosReadCR<BucketTrimStatus>;
      // 读取游标及版本，状态缺失时允许从默认空位置开始。
      yield call(new ReadStatus(dpp, store, obj, &status, true, &objv));
      // 其他读取或解码错误阻止继续选桶。
      if (retcode < 0) {
        ldpp_dout(dpp, 10) << "failed to read bilog trim status: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
      // 末尾标记转换成空起点，下次从头扫描。
      if (status.marker == "MAX") {
        status.marker.clear(); // restart at the beginning
      }
      ldpp_dout(dpp, 10) << "listing cold buckets from marker="
          << status.marker << dendl;

      set_status("listing cold buckets for trim");
      yield {
        // capture a reference so 'this' remains valid in the callback
        // 回调强持有当前协程，确保工作线程访问成员时父对象仍有效。
        auto ref = boost::intrusive_ptr<RGWCoroutine>{this};
        // list cold buckets to consider for trim
        // 回调返回真表示继续扫描，跳过当前键时也应返回真。
        auto cb = [this, ref] (std::string&& bucket, std::string&& marker) {
          // filter out keys that we trimmed recently
          // 本机近期处理过的实例不占本轮名额。
          if (observer->trimmed_recently(bucket)) {
            return true;
          }
          // filter out active buckets that we've already selected
          // 在已选列表中查重，防止热桶再次入选。
          auto i = std::find(buckets.begin(), buckets.end(), bucket);
          // 重复项也不推进待写回位置。
          if (i != buckets.end()) {
            return true;
          }
          // 将实例键移入候选列表，脱离枚举页的生命周期。
          buckets.emplace_back(std::move(bucket));
          // remember the last cold bucket spawned to update the status marker
          // 保存最后入选冷桶的位置，此时尚未启动单桶操作。
          last_cold_marker = std::move(marker);
          // return true if there's room for more
          // 填满预算即要求枚举线程停止。
          return buckets.size() < config.buckets_per_interval;
        };

        // 等异步枚举返回后才使用补齐的候选列表。
        call(new MetadataListCR(cct, store->svc()->async_processor,
                                store->ctl()->meta.mgr,
                                section, status.marker, cb));
      }
      // 枚举失败时不分派部分候选，也不写回游标。
      if (retcode < 0) {
        ldout(cct, 4) << "failed to list bucket instance metadata: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
    }

    // trim bucket instances with limited concurrency
    set_status("trimming buckets");
    ldpp_dout(dpp, 1) << "collected " << buckets.size() << " buckets for trim" << dendl;
    // 限制在途桶数并等收集器结束，单桶错误不阻止后续写回。
    yield call(new BucketTrimInstanceCollectCR(store, http, observer, buckets,
                                               config.concurrent_buckets, dpp));
    // ignore errors from individual buckets

    // write updated trim status
    // 仅当有冷桶入选且枚举位置变化时才写回。
    if (!last_cold_marker.empty() && status.marker != last_cold_marker) {
      set_status("writing updated trim status");
      // 记录的是选桶进度，即使有桶失败也可能前移。
      status.marker = std::move(last_cold_marker);
      ldpp_dout(dpp, 20) << "writing bucket trim marker=" << status.marker << dendl;
      using WriteStatus = RGWSimpleRadosWriteCR<BucketTrimStatus>;
      // 带读取时的版本提交状态，避免覆盖其他轮次的更新。
      yield call(new WriteStatus(dpp, store, obj, status, &objv));
      // 写回失败不撤销已完成的分片操作，也不再发送完成通知。
      if (retcode < 0) {
        ldpp_dout(dpp, 4) << "failed to write updated trim status: "
            << cpp_strerror(retcode) << dendl;
        return set_cr_error(retcode);
      }
    }

    // notify peers that trim completed
    set_status("trim completed");
    yield {
      // 完成消息表示轮次结束，不包含各个桶的成功清单。
      const TrimNotifyType type = NotifyTrimComplete;
      TrimComplete::Request request;
      bufferlist bl;
      // 依次写入类型及空请求的版本框架。
      encode(type, bl);
      encode(request, bl);
      // 通知各监听者清空计数，不要求返回业务载荷。
      call(new RGWRadosNotifyCR(store, obj, bl, config.notify_timeout_ms,
                                nullptr));
    }
    // 通知失败仍上报整轮错误，已写入的枚举位置不回退。
    if (retcode < 0) {
      ldout(cct, 10) << "failed to notify peers of trim completion" << dendl;
      return set_cr_error(retcode);
    }

    ldpp_dout(dpp, 1) << "bucket index log processing completed in "
        << ceph::mono_clock::now() - start_time << dendl;
    // 协调流程完成不能证明所有候选桶均裁剪成功。
    return set_cr_done();
  }
  return 0;
}

// 多个网关通过共享对象的限时锁协调周期性桶日志裁剪。
class BucketTrimPollCR : public RGWCoroutine {
  // 借用驱动的异步处理器执行取锁和解锁。
  rgw::sal::RadosStore* const store;
  // 跨轮复用状态查询所需的网络管理器。
  RGWHTTPManager *const http;
  // 轮询间隔与租期取自同一份配置。
  const BucketTrimConfig& config;
  // 各轮共用管理器维护的本机近期处理记录。
  BucketTrimObserver *const observer;
  // 将锁加在保存冷桶游标的共享对象上。
  const rgw_raw_obj& obj;
  // 使用固定锁名让同一区域各网关竞争同一把锁。
  const std::string name{"trim"}; //< lock name
  // 随机持锁标识在本轮询实例内复用，错误解锁也需携带。
  const std::string cookie;
  // 保留发起轮询时的日志上下文。
  const DoutPrefixProvider *dpp;

 public:
  // 绑定管理器持有的配置及对象，生成本实例的随机持锁标识。
  BucketTrimPollCR(rgw::sal::RadosStore* store, RGWHTTPManager *http,
                   const BucketTrimConfig& config,
                   BucketTrimObserver *observer, const rgw_raw_obj& obj,
                   const DoutPrefixProvider *dpp)
    : RGWCoroutine(store->ctx()), store(store), http(http),
      config(config), observer(observer), obj(obj),
      cookie(RGWSimpleRadosLockCR::gen_random_cookie(cct)),
      dpp(dpp) {}

  // 周期性竞争租约并运行单轮任务。
  int operate(const DoutPrefixProvider *dpp) override;
};

// 单轮失败时主动尝试解锁，成功时等待租约到期。
int BucketTrimPollCR::operate(const DoutPrefixProvider *dpp)
{
  reenter(this) {
    // 每次循环重新等待，取锁失败也不会立即忙重试。
    for (;;) {
      set_status("sleeping");
      // 首轮也先登记定时等待，协程栈在后面的让出点阻塞。
      wait(utime_t{static_cast<time_t>(config.trim_interval_sec), 0});

      // prevent others from trimming for our entire wait interval
      set_status("acquiring trim lock");
      // 请求一个间隔的租期，此处没有为超长轮次续租。
      yield call(new RGWSimpleRadosLockCR(store->svc()->async_processor, store,
                                          obj, name, cookie,
                                          config.trim_interval_sec));
      // 未取得锁就跳过整轮，不读取或更新选桶状态。
      if (retcode < 0) {
        ldout(cct, 4) << "failed to lock: " << cpp_strerror(retcode) << dendl;
        continue;
      }

      set_status("trimming");
      // 获得租约后等待单轮协调流程结束。
      yield call(new BucketTrimCR(store, http, config, observer, obj, dpp));
      // 只检查整轮返回码，已被忽略的单桶错误不会触发解锁。
      if (retcode < 0) {
        // on errors, unlock so other gateways can try
        set_status("unlocking");
        // 以原持锁标识尝试提前释放，解锁返回后仍进入下一轮等待。
        yield call(new RGWSimpleRadosUnlockCR(store->svc()->async_processor, store,
                                              obj, name, cookie));
      }
    }
  }
  return 0;
}

/// tracks a bounded list of events with timestamps. old events can be expired,
/// and recent events can be searched by key. expiration depends on events being
/// inserted in temporal order
// 用定长环形队列保存本机近期事件，要求调用方按时间顺序插入。
template <typename T, typename Clock = ceph::coarse_mono_clock>
class RecentEventList {
 public:
  // 默认使用单调时钟，避免系统时间调整改变事件顺序。
  using clock_type = Clock;
  // 事件时间与过期阈值使用同一时钟类型。
  using time_point = typename clock_type::time_point;

  // 分别限制记录容量及保留时长。
  RecentEventList(size_t max_size, const ceph::timespan& max_duration)
    : events(max_size), max_duration(max_duration)
  {}

  /// insert an event at the given point in time. this time must be at least as
  /// recent as the last inserted event
  // 按调用方给出的时间追加事件，满容量时覆盖最早记录。
  void insert(T&& value, const time_point& now) {
    // ceph_assert(events.empty() || now >= events.back().time)
    // 将键移入队尾，队首始终保留最早的未淘汰事件。
    events.push_back(Event{std::move(value), now});
  }

  /// performs a linear search for an event matching the given key, whose type
  /// U can be any that provides operator==(U, T)
  // 支持用字符串视图查找持有字符串的记录，无需复制查询键。
  template <typename U>
  bool lookup(const U& key) const {
    // 线性遍历当前记录，查询本身不执行过期清理。
    for (const auto& event : events) {
      // 任意一条同键事件仍在队列就视为近期处理过。
      if (key == event.value) {
        return true;
      }
    }
    return false;
  }

  /// remove events that are no longer recent compared to the given point in time
  // 在收到轮次完成通知时按当前时间淘汰旧记录。
  void expire_old(const time_point& now) {
    // 用当前时刻减去保留时长得到截止点。
    const auto expired_before = now - max_duration;
    // 仅删除严格早于截止点的队首记录，等于边界时保留。
    while (!events.empty() && events.front().time < expired_before) {
      events.pop_front();
    }
  }

 private:
  // 每个事件把实例键和处理时间绑定在一起。
  struct Event {
    // 记录拥有键值，避免依赖调用方的字符串视图。
    T value;
    // 插入时间决定后续过期顺序。
    time_point time;
  };
  // 固定容量在高负载时可早于时间窗口淘汰旧记录。
  boost::circular_buffer<Event> events;
  // 只在显式清理时应用保留时长。
  const ceph::timespan max_duration;
};

namespace rgw {

// read bucket trim configuration from ceph context
// 读取可配置的轮询和选桶参数，补齐内部使用的容量与超时。
void configure_bucket_trim(CephContext *cct, BucketTrimConfig& config)
{
  const auto& conf = cct->_conf;

  // 后台轮询及取锁共用以秒为单位的间隔。
  config.trim_interval_sec =
      conf.get_val<int64_t>("rgw_sync_log_trim_interval");
  // 本机与汇总计数器各自最多追踪五百一十二个键。
  config.counter_size = 512;
  // 总预算限制每轮参与处理的桶实例数。
  config.buckets_per_interval =
      conf.get_val<int64_t>("rgw_sync_log_trim_max_buckets");
  // 给全局实例枚举预留配额，减少冷桶长期得不到处理的情况。
  config.min_cold_buckets_per_interval =
      conf.get_val<int64_t>("rgw_sync_log_trim_min_cold_buckets");
  // 桶级并发数独立于单桶分片并发数。
  config.concurrent_buckets =
      conf.get_val<int64_t>("rgw_sync_log_trim_concurrent_buckets");
  // 网关间通知最多等待一万毫秒。
  config.notify_timeout_ms = 10000;
  // 近期记录最多保留一百二十八项，以限制线性查找成本。
  config.recent_size = 128;
  // 每次过期检查淘汰超过两小时的记录。
  config.recent_duration = std::chrono::hours(2);
}

// 同一实现对象连接变更计数、通知应答和本机裁剪结果。
class BucketTrimManager::Impl : public TrimCounters::Server,
                                public BucketTrimObserver {
 public:
   // 借用驱动取得本区域日志池及运行上下文。
   rgw::sal::RadosStore* const store;
  // 构造时复制配置，供之后创建的协程引用。
  const BucketTrimConfig config;

  // 区域内所有网关用相同池和对象名定位协调状态。
  const rgw_raw_obj status_obj;

  /// count frequency of bucket instance entries in the data changes log
  // 只累计未被近期列表过滤掉的本机桶活动。
  BucketChangeCounter counter;

  // 近期列表持有实例键的副本或移入的字符串。
  using RecentlyTrimmedBucketList = RecentEventList<std::string>;
  // 插入和过期计算必须使用同一时钟。
  using clock_type = RecentlyTrimmedBucketList::clock_type;
  /// track recently trimmed buckets to focus trim activity elsewhere
  // 记录本机近期处理过的实例，完成通知不会把其他网关的名单复制过来。
  RecentlyTrimmedBucketList trimmed;

  /// serve the bucket trim watch/notify api
  // 监听者持有指向当前计数服务的借用指针。
  BucketTrimWatcher watcher;

  /// protect data shared between data sync, trim, and watch/notify threads
  // 进程内互斥锁保护计数器与近期队列，跨网关调度另由租约协调。
  std::mutex mutex;

  // 先准备状态对象及两张本机表，再把自身绑定给监听者。
  Impl(rgw::sal::RadosStore* store, const BucketTrimConfig& config)
    : store(store), config(config),
      status_obj(store->svc()->zone->get_zone_params().log_pool, BucketTrimStatus::oid),
      counter(config.counter_size),
      trimmed(config.recent_size, config.recent_duration),
      watcher(store, status_obj, this)
  {}

  /// TrimCounters::Server interface for watch/notify api
  // 为热点通知生成独立的本机计数快照。
  void get_bucket_counters(int count, TrimCounters::Vector& buckets) {
    // 在取锁前为回复预留容量。
    buckets.reserve(count);
    // 取快照时持锁，避免变更回调增加计数或完成通知清空计数器。
    std::lock_guard<std::mutex> lock(mutex);
    // 在锁内遍历最高频条目并复制键值，返回后可独立编码。
    counter.get_highest(count, [&buckets] (const std::string& key, int count) {
                          buckets.emplace_back(key, count);
                        });
    ldout(store->ctx(), 20) << "get_bucket_counters: " << buckets << dendl;
  }

  // 完成通知同时结束热度统计周期并淘汰过期记录。
  void reset_bucket_counters() override {
    ldout(store->ctx(), 20) << "bucket trim completed" << dendl;
    // 与变更回调和选桶查询互斥，使清零和过期清理一起生效。
    std::lock_guard<std::mutex> lock(mutex);
    // 清空本机计数，包括查询快照后到本次取锁前新增的计数。
    counter.clear();
    // 只清理超龄的近期记录，保留仍需过滤的实例。
    trimmed.expire_old(clock_type::now());
  }

  /// BucketTrimObserver interface to remember successfully-trimmed buckets
  // 单桶任务在本机登记处理结果，供后续变更和枚举过滤。
  void on_bucket_trimmed(std::string&& bucket_instance) override {
    ldout(store->ctx(), 20) << "trimmed bucket instance " << bucket_instance << dendl;
    // 在同一把锁中取时间并追加记录，保持队列的时间顺序。
    std::lock_guard<std::mutex> lock(mutex);
    // 接管实例字符串，调用方无需保留候选副本。
    trimmed.insert(std::move(bucket_instance), clock_type::now());
  }

  // 冷桶枚举通过此接口查看本机近期列表。
  bool trimmed_recently(const std::string_view& bucket_instance) override {
    // 遍历期间阻止并发插入覆盖队首或过期清理移除记录。
    std::lock_guard<std::mutex> lock(mutex);
    // 以当前队列内容为准，年龄判断留到完成通知。
    return trimmed.lookup(bucket_instance);
  }
};

// 管理器独占实现对象，构造本身尚未向存储注册监听。
BucketTrimManager::BucketTrimManager(rgw::sal::RadosStore* store,
                                     const BucketTrimConfig& config)
  : impl(new Impl(store, config))
{
}
// 默认析构释放实现对象，监听者随之执行注销。
BucketTrimManager::~BucketTrimManager() = default;

// 注册共享对象监听，将初始化失败返回给创建方。
int BucketTrimManager::init()
{
  return impl->watcher.start(this);
}

// 数据日志在筛选桶后报告活动，计数不能证明日志已经落盘。
void BucketTrimManager::on_bucket_changed(const std::string_view& bucket)
{
  // 在同一临界区检查近期记录并计数，避免中途插入新的裁剪记录。
  std::lock_guard<std::mutex> lock(impl->mutex);
  // filter recently trimmed bucket instances out of bucket change counter
  // 本机近期处理过的实例暂不再参与热度竞争。
  if (impl->trimmed.lookup(bucket)) {
    return;
  }
  // 复制借用的实例键并尝试加一，计数器满时只接受已有键。
  impl->counter.insert(std::string(bucket));
}

// 后台线程取得带等待和竞争租约逻辑的轮询任务。
RGWCoroutine* BucketTrimManager::create_bucket_trim_cr(RGWHTTPManager *http)
{
  // 返回的协程借用实现对象中的配置、观察者及共享对象。
  return new BucketTrimPollCR(impl->store, http, impl->config,
                              impl.get(), impl->status_obj, this);
}

// 单次入口直接调度一轮，仍共享同一份选桶状态。
RGWCoroutine* BucketTrimManager::create_admin_bucket_trim_cr(RGWHTTPManager *http)
{
  // return the trim coroutine without any polling
  return new BucketTrimCR(impl->store, http, impl->config,
                          impl.get(), impl->status_obj, this);
}

CephContext* BucketTrimManager::get_cct() const
{
  return impl->store->ctx();
}

unsigned BucketTrimManager::get_subsys() const
{
  return dout_subsys;
}

std::ostream& BucketTrimManager::gen_prefix(std::ostream& out) const
{
  return out << "rgw bucket trim manager: ";
}

} // namespace rgw

// 直接裁剪入口使用调用方给定的代和范围，不主动查询对端进度。
int bilog_trim(const DoutPrefixProvider* p, optional_yield y,
	       rgw::sal::RadosStore* store,
	       RGWBucketInfo& bucket_info, uint64_t gen, int shard_id,
	       std::string_view start_marker, std::string_view end_marker)
{
  auto& logs = bucket_info.layout.logs;
  // 从桶保存的日志布局中匹配指定代号。
  auto log = std::find_if(logs.begin(), logs.end(), rgw::matches_gen(gen));
  // 目标代已经退役或不存在时拒绝改用其他代。
  if (log == logs.end()) {
    ldpp_dout(p, 5) << __PRETTY_FUNCTION__ << ":" << __LINE__
		    << "ERROR: no log layout with gen=" << gen << dendl;
    return -ENOENT;
  }

  // 复制匹配的布局供后端选择对应的存储路径。
  auto log_layout = *log;

  // 原样传入分片号和起止游标，队列后端忽略起点且保留结束游标所指条目。
  auto r = store->svc()->bilog_rados->log_trim(p, y, bucket_info, log_layout, shard_id, start_marker, end_marker);
  // 记录错误后保留服务返回码，交给调用方决定如何处理。
  if (r < 0) {
    ldpp_dout(p, 5) << __PRETTY_FUNCTION__ << ":" << __LINE__
		    << "ERROR: bilog_rados->log_trim returned r=" << r << dendl;
  }
  return r;
}
