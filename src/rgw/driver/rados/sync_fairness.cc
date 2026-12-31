// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <mutex>
#include <random>
#include <vector>
#include <boost/container/flat_map.hpp>
#include "include/encoding.h"
#include "include/rados/librados.hpp"
#include "rgw_sal_rados.h"
#include "rgw_cr_rados.h"
#include "sync_fairness.h"

#include <boost/asio/yield.hpp>

#define dout_subsys ceph_subsys_rgw

namespace rgw::sync_fairness {

// 单个分片的出价和初始化循环下标都使用十六位无符号整数。
using bid_value = uint16_t;
// 下标对应复制日志分片号，值越大越优先尝试获取租约。
using bid_vector = std::vector<bid_value>; // bid per replication log shard

// 用 RADOS 通知者标识关联主动广播与应答中的同一参与者。
using notifier_id = uint64_t;
// 每个参与者只保留一组出价，收到新向量时整组替换。
using bidder_map = boost::container::flat_map<notifier_id, bid_vector>;

// 广播请求一次携带发送方所有分片的出价。
struct BidRequest {
  // 请求持有副本，后续编码无需继续引用管理器的向量。
  bid_vector bids;

  // 用版本一的封装写入完整向量，接收端按相同顺序解码。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bids, bl);
    ENCODE_FINISH(bl);
  }
  // 从通知载荷恢复发送方的出价，解码异常由监听回调处理。
  void decode(bufferlist::const_iterator& p) {
    DECODE_START(1, p);
    decode(bids, p);
    DECODE_FINISH(p);
  }
};
WRITE_CLASS_ENCODER(BidRequest);

// 应答携带接收方自己的出价，让发起方一次广播即可收集各方状态。
struct BidResponse {
  // 监听回调从管理器取得这份快照后再发送确认。
  bid_vector bids;

  // 将应答按独立的版本一结构编码到确认消息中。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bids, bl);
    ENCODE_FINISH(bl);
  }
  // 按单个监听者的应答边界解出整组分片出价。
  void decode(bufferlist::const_iterator& p) {
    DECODE_START(1, p);
    decode(bids, p);
    DECODE_FINISH(p);
  }
};
WRITE_CLASS_ENCODER(BidResponse);


// 在构造通知协程时生成请求，避免异步发送期间借用原向量。
static void encode_notify_request(const bid_vector& bids, bufferlist& bl)
{
  BidRequest request;
  request.bids = bids; // copy the vector
  // 编码后的字节由通知协程一直保存到请求完成。
  encode(request, bl);
}

// 将本轮应答并入调用方提供的表，再剔除明确超时的参与者。
static int apply_notify_responses(const bufferlist& bl, bidder_map& bidders)
{
  // 应答以客户端标识和监听句柄为键，值为该监听者的确认载荷。
  bc::flat_map<std::pair<uint64_t, uint64_t>, bufferlist> replies;
  // 超时列表只有身份信息，没有可用于比较的出价。
  std::vector<std::pair<uint64_t, uint64_t>> timeouts;
  try {
    // decode notify responses
    auto p = bl.cbegin();

    using ceph::decode;
    // 按 RADOS 返回格式先解应答集合，再解超时列表。
    decode(replies, p);
    decode(timeouts, p);

    // add peers that replied
    // 逐个解码内层消息，前面已写入的记录不会因后续解码失败而撤销。
    for (const auto& peer : replies) {
      auto q = peer.second.cbegin();
      BidResponse response;
      decode(response, q);

      // 只用客户端标识建表，同一客户端的多个监听句柄会共用一项。
      uint64_t peer_id = peer.first.first;
      bidders[peer_id] = std::move(response.bids);
    }

    // remove peers that timed out
    // 超时项最后处理，同一标识即使已有应答也会被删除。
    for (const auto& peer : timeouts) {
      uint64_t peer_id = peer.first;
      bidders.erase(peer_id);
    }
  // 外层集合或任一应答损坏都返回输入输出错误。
  } catch (const buffer::error& e) {
    return -EIO;
  }
  return 0;
}


// server interface to handle bid notifications from peers
// 把监听协议与本地出价表分开，回调通过此接口交换向量。
struct Server {
  // 保留多态析构入口，监听器只借用服务实现。
  virtual ~Server() = default;

  // 接收对端向量的所有权，并通过输出引用交回本地出价副本。
  virtual void on_peer_bid(uint64_t peer_id, bid_vector peer_bids,
                           bid_vector& my_bids) = 0;
};


// rados watcher for sync fairness notifications
// 在控制对象上注册回调，负责确认通知和断线重连。
class Watcher : public librados::WatchCtx2 {
  // 借用管理器提供的日志前缀记录监听错误。
  const DoutPrefixProvider* dpp;
  // 通过存储驱动把控制对象定位到对应的池。
  sal::RadosStore* const store;
  // 保存控制对象地址供首次注册时解析。
  rgw_raw_obj obj;
  // 指向所属管理器，回调通过它更新出价表。
  Server* server;
  // 注册、确认和撤销监听共用解析出的对象与池上下文。
  rgw_rados_ref ref;
  // 保存注册返回的句柄，零初值让未启动的监听器跳过撤销。
  uint64_t handle = 0;

 public:
  // 构造时只绑定对象和回调接收者，由同步启动路径显式注册。
  Watcher(const DoutPrefixProvider* dpp, sal::RadosStore* store,
          const rgw_raw_obj& obj, Server* server)
    : dpp(dpp), store(store), obj(obj), server(server)
  {}
  // 随管理器释放监听成员时尝试撤销注册。
  ~Watcher()
  {
    stop();
  }

  // 返回建立监听的结果，控制对象尚不存在时允许并发创建。
  int start()
  {
    // 先取得对象引用，后续注册和创建必须落在同一池中。
    int r = store->getRados()->get_raw_obj_ref(dpp, obj, &ref);
    // 解析失败时尚未注册，直接向同步启动方报告错误。
    if (r < 0) {
      return r;
    }

    // register a watch on the control object
    // 先尝试监听已有对象，成功时由 RADOS 填入句柄。
    r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
    // 只有对象不存在才进入创建路径，其他错误留给统一收尾。
    if (r == -ENOENT) {
      constexpr bool exclusive = true;
      // 排他创建让同时启动的网关能识别已有创建者。
      r = ref.ioctx.create(ref.obj.oid, exclusive);
      // 自己创建成功或其他网关抢先创建都需要重新注册一次。
      if (r == -EEXIST || r == 0) {
        r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
      }
    }
    // 创建或注册最终失败时关闭池上下文并返回原错误。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "Failed to watch " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
      ref.ioctx.close();
      return r;
    }

    ldpp_dout(dpp, 10) << "Watching " << ref.obj.oid << dendl;
    return 0;
  }

  // 断线后沿用现有对象引用重建监听，返回最后一次注册的结果。
  int restart()
  {
    // 先按原句柄撤销旧监听，失败只记日志，仍尝试恢复。
    int r = ref.ioctx.unwatch2(handle);
    if (r < 0) {
      ldpp_dout(dpp, -1) << "Failed to unwatch on " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
    }
    // 直接重新注册并接收新句柄，此处不重走缺失对象的创建流程。
    r = ref.ioctx.watch2(ref.obj.oid, &handle, this);
    // 重连失败就关闭上下文，本次回调不再循环重试。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "Failed to restart watch on " << ref.obj
          << " with " << cpp_strerror(-r) << dendl;
      ref.ioctx.close();
    }
    return r;
  }

  // 按保存的句柄清理监听，撤销结果不向析构路径传播。
  void stop()
  {
    // 仅在句柄非零时发起撤销并关闭池上下文。
    if (handle) {
      ref.ioctx.unwatch2(handle);
      ref.ioctx.close();
    }
  }

  // respond to bid notifications
  // 用通知编号和监听句柄匹配应答，用发送者标识更新出价。
  void handle_notify(uint64_t notify_id, uint64_t cookie,
                     uint64_t notifier_id, bufferlist& bl)
  {
    // 忽略旧注册迟到的通知，防止它改写当前出价表。
    if (cookie != handle) {
      return;
    }

    BidRequest request;
    try {
      auto p = bl.cbegin();
      // 先完整解码再交给管理器，损坏的消息不会覆盖旧记录。
      decode(request, p);
    // 解码失败直接返回，发送方收不到本次确认。
    } catch (const buffer::error& e) {
      ldpp_dout(dpp, -1) << "Failed to decode notification: " << e.what() << dendl;
      return;
    }

    BidResponse response;
    // 移交对端向量并取回本地快照，返回后管理器的互斥锁已释放。
    server->on_peer_bid(notifier_id, std::move(request.bids), response.bids);

    bufferlist reply;
    // 在锁外编码应答，避免占用其他分片查询出价的时间。
    encode(response, reply);

    // 对原通知发出携带出价的确认，此处不检查确认发送结果。
    ref.ioctx.notify_ack(ref.obj.oid, notify_id, cookie, reply);
  }

  // reestablish the watch if it gets disconnected
  // 只为当前注册的断线事件发起一次重连。
  void handle_error(uint64_t cookie, int err)
  {
    // 旧句柄的错误回调不能撤销已经换新的监听。
    if (cookie != handle) {
      return;
    }
    ldpp_dout(dpp, 4) << "Disconnected watch on " << ref.obj
        << " err=" << err << dendl;
    // 重连内部记录错误，回调不向同步协程传递返回码。
    restart();
  }
}; // Watcher


// 通知协程只保存管理器指针，待完整定义后再实现回调。
class RadosBidManager;

// RGWRadosNotifyCR wrapper coroutine
// 将一次异步广播和成功后的出价表更新串在同一协程中。
class NotifyCR : public RGWCoroutine {
  // 借用存储驱动创建底层 RADOS 通知请求。
  rgw::sal::RadosStore* store;
  // 广播完成后仍要回调管理器，协程不延长其生命周期。
  RadosBidManager* mgr;
  // 固定本次广播使用的控制对象，与监听目标一致。
  rgw_raw_obj obj;
  // 保存发送前编码好的本地出价。
  bufferlist request;
  // 由底层通知协程填充，跨挂起点保留各监听者的应答。
  bufferlist response;
 public:
  // 在管理器构造本轮协程时就确定广播内容。
  NotifyCR(rgw::sal::RadosStore* store, RadosBidManager* mgr,
           const rgw_raw_obj& obj, const bid_vector& my_bids)
      : RGWCoroutine(store->ctx()), store(store), mgr(mgr), obj(obj)
  {
    // 将当前出价复制并序列化，实际网络请求留待调度。
    encode_notify_request(my_bids, request);
  }

  // 调用方从协程状态获取通知请求的成败。
  int operate(const DoutPrefixProvider* dpp) override;
};


// 管理器同时接收主动通知、汇总广播应答并供同步线程查询。
class RadosBidManager : public BidManager, public Server, public DoutPrefix {
  // 存储驱动由同步调用方持有，供每轮广播复用。
  sal::RadosStore* store;
  // 控制对象决定哪些同步实例互相比较出价。
  rgw_raw_obj obj;
  // 内嵌监听器把控制对象上的通知转交给本实例。
  Watcher watcher;

  // 互斥锁串行化监听写入、整表替换和分片遍历，避免遍历时容器失效。
  std::mutex mutex;
  // 构造时生成一次，后续广播和应答复用相同的本地排列。
  bid_vector my_bids;
  // 保存当前已知的参与者，广播完成时会清空并重建。
  bidder_map all_bids;

 public:
  // 监听器借用本实例作为日志提供者和回调接收者。
  RadosBidManager(sal::RadosStore* store, const rgw_raw_obj& watch_obj,
                 std::size_t num_shards)
    : DoutPrefix(store->ctx(), dout_subsys, "sync fairness: "),
      store(store), obj(watch_obj), watcher(this, store, watch_obj, this)
  {
    // fill my_bids with random values
    std::random_device rd;
    // 每个管理器独立播种，减少各网关生成相同排列的机会。
    std::default_random_engine rng{rd()};

    // 每个分片分配一个位置，初始化循环要求分片数能由出价类型表示。
    my_bids.resize(num_shards);
    // 先填入从零起的连续名次，保证本地不同分片的出价各不相同。
    for(bid_value i = 0; i < num_shards; ++i) {
      my_bids[i] = i;
    }
    // 随机打乱名次，不同网关在同一分片上仍可能同价。
    std::shuffle(my_bids.begin(), my_bids.end(), rng);
  }

  // 将注册结果交给同步启动路径，失败时调用方可中止启动。
  int start() override
  {
    return watcher.start();
  }

  // 在监听回调中记录发送方的最新向量，并准备本次应答。
  void on_peer_bid(uint64_t peer_id, bid_vector peer_bids,
                   bid_vector& my_bids) override
  {
    ldpp_dout(this, 10) << "received bids from peer " << peer_id << dendl;

    // 与整表重建及最高价检查共用一把锁，更新和取快照期间不能交错访问。
    auto lock = std::scoped_lock{mutex};
    // 对同一通知者直接替换旧值，协议未比较消息序号。
    all_bids[peer_id] = std::move(peer_bids);
    // 形参是应答的输出向量，复制成员以保留后续广播所需的本地值。
    my_bids = this->my_bids;
  }

  // 判断本地是否有资格竞争指定分片的同步租约。
  bool is_highest_bidder(std::size_t index) override
  {
    // 持锁读完整张表，提前返回或下标异常时由作用域释放锁。
    auto lock = std::scoped_lock{mutex};
    // 本地下标越界会抛出异常，调用方应使用初始化时的分片范围。
    const bid_value my_bid = my_bids.at(index); // may throw

    // 逐个比较同一分片，对端向量过短也会触发越界异常。
    for (const auto& peer_bids : all_bids) {
      const bid_value peer_bid = peer_bids.second.at(index); // may throw
      // 只有严格更高的出价才让本地退出竞争。
      if (peer_bid > my_bid) {
        return false;
      }
    }
    // 无已知对手或并列最高都允许尝试取锁，最终归属由租约决定。
    return true;
  }

  // 为同步循环创建一次通知任务，调用方稍后在锁外调度。
  RGWCoroutine* notify_cr() override
  {
    // 持锁构造并编码请求，返回时即释放锁，无需持锁等待网络。
    auto lock = std::scoped_lock{mutex};
    return new NotifyCR(store, this, obj, my_bids);
  }

  // 用一次成功广播收集到的结果替换当前参与者集合。
  void notify_response(const bufferlist& bl)
  {
    ldpp_dout(this, 10) << "received notify response from peers" << dendl;

    // 清空和解码期间禁止分片查询看到中间状态。
    auto lock = std::scoped_lock{mutex};

    // clear existing bids in case any peers went away. note that this may
    // remove newer bids from peer notifications that raced with ours
    // 先去掉未再响应的旧记录，也可能抹去等待广播期间刚收到的出价。
    all_bids.clear();

    // 此处忽略解码错误，失败后表可能为空或只含已解出的部分。
    apply_notify_responses(bl, all_bids);
  }
};


// 等底层通知完成后再决定是否替换管理器中的出价表。
int NotifyCR::operate(const DoutPrefixProvider* dpp)
{
  // 传给 RADOS 的超时单位是毫秒，本轮最多指定十五秒等待应答。
  static constexpr uint64_t timeout_ms = 15'000;
  reenter(this) {
    // 把响应缓冲区地址交给子协程，恢复后才能读取结果。
    yield call(new RGWRadosNotifyCR(store, obj, request,
                                    timeout_ms, &response));
    // 通知失败时不应用响应，交由外层同步循环在下一轮重新广播。
    if (retcode < 0) {
      return set_cr_error(retcode);
    }
    // 只有通知请求成功才重建出价表，解码结果不改变本协程的成功状态。
    mgr->notify_response(response);
    return set_cr_done();
  }
  return 0;
}


// 按控制对象和分片数创建独占持有的实现，监听由调用方另行启动。
auto create_rados_bid_manager(sal::RadosStore* store,
                              const rgw_raw_obj& watch_obj,
                              std::size_t num_shards)
  -> std::unique_ptr<BidManager>
{
  return std::make_unique<RadosBidManager>(store, watch_obj, num_shards);
}

} // namespace rgw::sync_fairness
