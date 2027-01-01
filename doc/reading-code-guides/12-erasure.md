# 12　纠删池里，能读出对象和写入已提交有何区别？

上一篇 [11 回填、快照清理与巡检](11-backfill.md)　·　[目录](README.md)　·　下一篇 [13 Monitor 选举与 Paxos](13-quorum.md)

[交接依据](architecture.md#arrows)　/　[O 经典 OSD 详图](images/role-O.svg)　/　[O3 后端提交](architecture.md#layer-o3)

[![Ceph 系统定位 · 经典 OSD](images/loc-12.svg)](images/loc-12.svg)

换一个池，假定采用支持任意四片恢复的 4+2 编码，并走优化实现。正常复制池里每位同伴可以保存完整对象，这里的每个分片只负责一部分信息。读时能够恢复、写时需要等待、出错后补足冗余分别要问什么？

[![O3 后端提交 · pending_cache_ops 也为零吗](images/erasure.svg)](images/erasure.svg)

从队首读，先把提交计数设为零，再改变缓存计数。队首只要仍欠一项，后面的事务即使全部完成也不能越过它。

从[同时构造成员并依据池属性选择](../../src/osd/ECSwitch.h#L51)进入。关键判断见[队首还有第二个等待计数](../../src/osd/ECCommon.cc#L1510)。先确定哪个后端接手，再看这次写要等哪些分片。

## 先确认用的是哪个后端

**[同时构造成员并依据池属性选择 · ECSwitch.h L51–55](../../src/osd/ECSwitch.h#L51)**

<a href="../../src/osd/ECSwitch.h#L51">

```cpp
PGBackend(cct, pg, store, coll, ch),
legacy(pg, cct, ec_impl, stripe_width, this),
optimized(pg, cct, ec_impl, stripe_width, this, lru),
// 初始选择只取决于池的编码优化标志。
is_optimized_actual(get_parent()->get_pool().allows_ecoptimizations()) {}
```

</a>

从 [创建后端](../../src/osd/PGBackend.cc#L970) 继续追到 ECSwitch。看到两个实现成员同时存在，不代表同一次写会执行两遍。以下核对 ECBackend。跟踪兼容路径时要改查 ECBackendL。

**[将完成处理和请求身份交给读改写操作 · ECBackend.cc L1381–1387](../../src/osd/ECBackend.cc#L1381)**

<a href="../../src/osd/ECBackend.cc#L1381">

```cpp
op->on_all_commit = on_all_commit;
// 事务号供内部确认查表，原请求号随子写传递以标识客户端操作。
op->tid = tid;
op->reqid = reqid;
// 保留原请求并绑定所属流水线，后续缓存回调需要回到该实例。
op->client_op = client_op;
op->pipeline = &rmw_pipeline;
```

</a>

后面进入 [start_rmw](../../src/osd/ECBackend.cc#L1407)。对一个只改条带局部的请求，先核对写计划需要哪些旧内容，再问哪些分片收到事务。尽管用户只改了很少字节，同伴还可能需要同步日志状态。

## 数有效数据片，还是数待确认事务？

**[空事务也可能登记一次等待 · ECCommon.cc L1356–1360](../../src/osd/ECCommon.cc#L1356)**

<a href="../../src/osd/ECCommon.cc#L1356">

```cpp
if (!should_send || transaction.empty()) {
  dout(20) << __func__ << " Sending empty transaction for shard " << pg_shard.shard << dendl;
}
// 即使只同步日志，也要等该目标确认提交。
op.pending_commits++;
```

</a>

上方有[跳过事务的条件](../../src/osd/ECCommon.cc#L1349)。真正跳过时 continue 跨过计数。走到这里即使事务为空，计数也会增加。区分“没有业务数据”和“本次完全不参与”，才能解释为什么没有新数据的分片仍然可能影响回程。

**[只有 committed 分支扣减 · ECBackend.cc L907–913](../../src/osd/ECBackend.cc#L907)**

<a href="../../src/osd/ECBackend.cc#L907">

```cpp
RMWPipeline::OpRef &op = rmw_pipeline.tid_to_op_map.at(ec_write_reply_op.tid);
// 只有已提交标志才核销一次，单独的已应用标志不计数。
if (ec_write_reply_op.committed) {
  trace.event("sub write committed");
  // 这里按次数计数，依赖每个已派发子写只提交确认一次。
  ceph_assert(op->pending_commits > 0);
  op->pending_commits--;
```

</a>

当 [pending_commits 降为零](../../src/osd/ECBackend.cc#L940)，程序请流水线尝试结束。实际调用 [on_all_commit](../../src/osd/ECCommon.cc#L1531) 还有自己的执行位置。不能用收到任意四份回包来替换这套判断。

**[队首还有第二个等待计数 · ECCommon.cc L1510–1518](../../src/osd/ECCommon.cc#L1510)**

<a href="../../src/osd/ECCommon.cc#L1510">

```cpp
void ECCommon::RMWPipeline::try_finish_rmw() {
  while (waiting_commit.size() > 0) {
    // 取一份强引用，出队及回调期间仍可访问操作。
    OpRef op = waiting_commit.front();

    // 缓存准备未完时提交计数也可能为零，必须同时检查两者。
    if (op->pending_commits != 0 || op->pending_cache_ops != 0) {
      return;
    }
```

</a>

即使后面的写请求全部确认，只要队首 pending_cache_ops 仍为 1，循环就直接返回。必须轮到本操作且这两个计数都为零，才会[弹出队首并交给 finish_rmw](../../src/osd/ECCommon.cc#L1521)。

**换一个条件推演**　把第二笔的两个计数都置零，第一笔仍留一个缓存操作。循环从队首开始检查，第二笔不能越过第一笔。读端能够解码所需分片也无法改变这两个计数。

对照[读回复检查本次所需分片](../../src/osd/ECBackend.cc#L1064)，再回到[O3 后端提交](architecture.md#layer-o3)。

## 缺片时换一个问题

**[巡检检查可用集合能否解码 · ECBackend.cc L1722–1728](../../src/osd/ECBackend.cc#L1722)**

<a href="../../src/osd/ECBackend.cc#L1722">

```cpp
shard_id_set want_to_read = sinfo.get_all_shards();
shard_id_set available(available_shards);
shard_id_set minimum_set;

// 这里只检查插件返回码，无需使用算出的最小输入集合。
int r = ec_impl->minimum_to_decode(want_to_read, available, minimum_set);
return (r == 0);
```

</a>

这段函数可从[巡检摘要检查](../../src/osd/scrubber/scrub_backend.cc#L968)进入。它用来判断现有分片能否满足解码要求。在本章的参数假设下，六片里四片完好且版本一致，理论上可以还原内容。实现把可用集合交给插件判断。即使这个判断通过，也没说明刚才那次写的提交计数已经归零，更没说明丢失的两个分片已经写回。

**[读回复检查本次所需分片 · ECBackend.cc L1064–1066](../../src/osd/ECBackend.cc#L1064)**

<a href="../../src/osd/ECBackend.cc#L1064">

```cpp
if (attrs_satisfied && omap_satisfied) {
  // 目标取本次请求的分片，实际解码留给客户端读或恢复读各自的完成器。
  err = ec_impl->minimum_to_decode(want_to_read, have, dummy_minimum);
```

</a>

实际读回复根据[这次想读的分片](../../src/osd/ECBackend.cc#L1027)准备 want_to_read，并单独检查[所需属性是否已取得](../../src/osd/ECBackend.cc#L1043)以及[指定的 OMAP 来源是否报错](../../src/osd/ECBackend.cc#L1053)。少量数据可恢复时，这笔请求若还需要未取得的属性，仍不能跨过这道判断。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [同时构造成员并依据池属性选择](../../src/osd/ECSwitch.h#L51)
- [将完成处理和请求身份交给读改写操作](../../src/osd/ECBackend.cc#L1381)
- [空事务也可能登记一次等待](../../src/osd/ECCommon.cc#L1356)
- [只有 committed 分支扣减](../../src/osd/ECBackend.cc#L907)
- [队首还有第二个等待计数](../../src/osd/ECCommon.cc#L1510)
- [巡检检查可用集合能否解码](../../src/osd/ECBackend.cc#L1722)
- [读回复检查本次所需分片](../../src/osd/ECBackend.cc#L1064)

</details>

一个分片不含本次更新的数据，是否就可以不等它？先看写计划是否真的跳过该事务，再看计数与回复。只检查分片字节数会漏掉携带其他状态的事务。

**关联阅读**　[07　本地和两份副本，谁最后触发写回包？](07-replication.md)　·　[回到 经典 OSD](architecture.md#role-o)

上一篇 [11 回填、快照清理与巡检](11-backfill.md)　·　[目录](README.md)　·　下一篇 [13 Monitor 选举与 Paxos](13-quorum.md)
