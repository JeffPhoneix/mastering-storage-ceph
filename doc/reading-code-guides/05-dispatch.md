# 05　消息已到 OSD，为什么还没有开始执行对象操作？

上一篇 [04 消息传输与连接](04-messenger.md)　·　[目录](README.md)　·　下一篇 [06 主 PG 的读写、版本和去重](06-primary.md)

[交接依据](architecture.md#arrows)　/　[O 经典 OSD 详图](images/role-O.svg)　/　[O1 请求调度](architecture.md#layer-o1)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · 经典 OSD](images/loc-05.svg)](images/loc-05.svg)

假设这是普通客户端写，走经典 OSD。跟踪同一条请求时，要把消息到达、进入分片队列、线程取到任务、真正交到 PG 这四个时间点分开。处理函数返回也不意味着第 7 章的异步回调已经结束。

[![O1 请求调度 · 非旧路径且支持拆分后重发吗](images/dispatch.svg)](images/dispatch.svg)

固定消息为普通 MOSDOp。直接进入分片队列需要同时满足路径和连接能力条件。队列接收之后还会重新检查映射，避免在错误的 PG 上执行。

从[具备相应能力时直接向目标分片排队](../../src/osd/OSD.cc#L8753)进入。对照[普通操作把请求引用移给 PGOpItem](../../src/osd/OSD.cc#L11236)。队列放行后还要检查目标分片和映射。等待中的请求可能改变去向。

## 直达和等待映射两条路

**[具备相应能力时直接向目标分片排队 · OSD.cc L8753–8761](../../src/osd/OSD.cc#L8753)**

<a href="../../src/osd/OSD.cc#L8753">

```cpp
if (!legacy &&
    (m->get_connection()->has_features(CEPH_FEATUREMASK_RESEND_ON_SPLIT) ||
     m->get_type() != CEPH_MSG_OSD_OP)) {
  // queue it directly
  // 直接移动请求引用，调度项携带发送版本而非最低可处理版本。
  enqueue_op(
    spg,
    std::move(op),
    static_cast<MOSDFastDispatchOp*>(m)->get_map_epoch());
```

</a>

在 [判断兼容行为](../../src/osd/OSD.cc#L8739) 时，协议特性与分片号都参与判断。本例假设 legacy 为假且支持 RESEND_ON_SPLIT。消息带着 spg 与映射 epoch 一起交给队列。对于不满足条件的客户端消息，再看另一条路径。

**换一个条件推演**　固定消息类型，单独去掉 RESEND_ON_SPLIT 能力。此时不能再靠同一条件直接入分片队列。恢复能力后仍要追踪工作项出队时的映射，队列位置不保证 PG 还在本机。

对照[普通操作把请求引用移给 PGOpItem](../../src/osd/OSD.cc#L11236)，再回到[O1 请求调度](architecture.md#layer-o1)。

**[先进入会话的等待列表 · OSD.cc L8767–8778](../../src/osd/OSD.cc#L8767)**

<a href="../../src/osd/OSD.cc#L8767">

```cpp
auto priv = m->get_connection()->get_priv();
if (auto session = static_cast<Session*>(priv.get()); session) {
  // 与切图重试、连接清理串行，避免并发摘取同一条请求。
  std::lock_guard l{session->session_dispatch_lock};
  // 侵入式链表自身不增引用，额外持有到摘链或会话清理。
  op->get();
  // 即使当前地图已经足够也先追加到队尾，避免绕过同会话的旧请求。
  session->waiting_on_map.push_back(*op);
  // 预留即将使用的地图，让切图方能等本轮定位和等待登记结束。
  OSDMapRef nextmap = service.get_nextmap_reserved();
  // 新请求到达也从旧队首开始尝试，地图足够时无需等下一次更新。
  dispatch_session_waiting(session, nextmap);
```

</a>

假设存在会话。持有 session_dispatch_lock 时先把操作放进等待表，再取得映射并尝试分派。进入等待表也可能立即被处理，单凭列表曾经非空无法证明映射长期落后。另有 [独立排队的 Peering 事件](../../src/osd/OSD.cc#L8695)，它们不按本例的普通对象写处理。

## 负责调度的信息从哪里来？

**[从消息读取时间、优先级、成本与来源 · OSD.cc L11198–11204](../../src/osd/OSD.cc#L11198)**

<a href="../../src/osd/OSD.cc#L11198">

```cpp
const utime_t stamp = op->get_req()->get_recv_stamp();
const utime_t latency = ceph_clock_now() - stamp;
// 优先级和成本取自消息，来源实体编号作为调度所有者。
const unsigned priority = op->get_req()->get_priority();
const int cost = op->get_req()->get_cost();
const uint64_t owner = op->get_req()->get_source().num();
const int type = op->get_req()->get_type();
```

</a>

同一条链路上消息长度、调度成本与占用时间可以不同。不要把 4096 字节直接填成等待时长。代码随后在 [恢复消息判断](../../src/osd/OSD.cc#L11228) 处分流，恢复工作和客户端操作有不同的队列对象。

**[普通操作把请求引用移给 PGOpItem · OSD.cc L11236–11239](../../src/osd/OSD.cc#L11236)**

<a href="../../src/osd/OSD.cc#L11236">

```cpp
op_shardedwq.queue(
  OpSchedulerItem(
    unique_ptr<OpSchedulerItem::OpQueueable>(new PGOpItem(pg, std::move(op))),
    cost, priority, stamp, owner, epoch));
```

</a>

排队期间，集群可以继续处理映射变化。等到出队时，原来的 PG 可能正在删除。即使已经找到了 PG，也不能无条件进入业务函数。

**[先检查映射分享和 PG 生存状态 · OSD.cc L11286–11299](../../src/osd/OSD.cc#L11286)**

<a href="../../src/osd/OSD.cc#L11286">

```cpp
  service.maybe_share_map(m->get_connection().get(),
			  pg->get_osdmap(),
			  op->sent_epoch);

  // 删除中的 PG 不再承接请求，提前返回仍由外层工作项解锁。
  if (pg->is_deleting())
    return;

  // 到达 PG 只标记分发进度，不能据此认定操作已完成。
  op->mark_reached_pg();
  op->osd_trace.event("dequeue_op");

  // 已有同来源积压时先保序，否则最低版本不足会挂入 PG 的 waiting_for_map 并请求补图。
  pg->do_request(op, handle);
```

</a>

这里能看到提前返回与 mark_reached_pg 的分界。若请求在这次出队时被挡住，后续的业务代码不会在这次调用里执行。至于客户端最终会不会重发，回第 2 章核对客户端状态。

## 更换映射能唤醒所有等待者吗？

**[分片仍属于本机时保留等待项 · OSD.cc L12148–12155](../../src/osd/OSD.cc#L12148)**

<a href="../../src/osd/OSD.cc#L12148">

```cpp
    if (!slot->waiting.empty()) {
      // 本机仍在 up 或 acting 中时保留普通项，等建 PG 或分裂完成等路径唤醒槽位。
      if (new_osdmap->is_up_acting_osd_shard(pgid, osd->get_nodeid())) {
	dout(20) << __func__ << "  " << pgid << " maps to us, keeping"
		 << dendl;
	++p;
	continue;
      }
```

</a>

设目标 PG 还没有创建，槽中只有普通请求，没有需要处理的对等事件。新图仍然把这个分片交给本机，循环就在这里继续，普通请求留在原槽。换图消除了版本落后的条件，也可能仍缺一个能接手请求的 PG。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [具备相应能力时直接向目标分片排队](../../src/osd/OSD.cc#L8753)
- [先进入会话的等待列表](../../src/osd/OSD.cc#L8767)
- [从消息读取时间、优先级、成本与来源](../../src/osd/OSD.cc#L11198)
- [普通操作把请求引用移给 PGOpItem](../../src/osd/OSD.cc#L11236)
- [先检查映射分享和 PG 生存状态](../../src/osd/OSD.cc#L11286)
- [分片仍属于本机时保留等待项](../../src/osd/OSD.cc#L12148)

</details>

日志里有 enqueue 却没有开始对象事务，如何缩小范围？先核实排队的具体类型，再看是否出队、是否通过删除检查、是否到达 PG。到达之后还可能因为已经处理过同一请求而等待旧版本。

**关联阅读**　[06　丢了回包再写一次，主 PG 会重新修改对象吗？](06-primary.md)　·　[回到 经典 OSD](architecture.md#role-o)

上一篇 [04 消息传输与连接](04-messenger.md)　·　[目录](README.md)　·　下一篇 [06 主 PG 的读写、版本和去重](06-primary.md)
