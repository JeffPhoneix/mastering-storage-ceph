# 12　纠删池里，能读出对象和写入已提交有何区别？

上一篇 [11 回填、快照清理与巡检](11-backfill.md)　·　[目录](README.md)　·　下一篇 [13 Monitor 选举与 Paxos](13-quorum.md)

换一个池，假定采用支持任意四片恢复的 4+2 编码，并走优化实现。正常复制池里每位同伴可以保存完整对象，这里的每个分片只负责一部分信息。读时能够恢复、写时需要等待、出错后补足冗余分别要问什么？

![纠删码读写和修复](images/erasure.svg)

图中从 01「移交对象事务」读到 06「完成聚合回调」。先确定哪个后端接手，再看这次写要等哪些分片。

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

从 [创建后端](../../src/osd/PGBackend.cc#L969) 继续追到 ECSwitch。看到两个实现成员同时存在，不代表同一次写会执行两遍。以下核对 ECBackend。跟踪兼容路径时要改查 ECBackendL。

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

## 缺片时换一个问题

**[把需要的片与可用的片交给编码实现 · ECBackend.cc L1722–1728](../../src/osd/ECBackend.cc#L1722)**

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

在本章的参数假设下，六片里四片完好且版本一致，理论上可以还原内容。实现把可用集合交给插件判断。即使这个判断通过，也没说明刚才那次写的提交计数已经归零，更没说明丢失的两个分片已经写回。

## 顺着源码复盘

[同时构造成员并依据池属性选择](../../src/osd/ECSwitch.h#L51) → [将完成处理和请求身份交给读改写操作](../../src/osd/ECBackend.cc#L1381) → [空事务也可能登记一次等待](../../src/osd/ECCommon.cc#L1356) → [只有 committed 分支扣减](../../src/osd/ECBackend.cc#L907) → [把需要的片与可用的片交给编码实现](../../src/osd/ECBackend.cc#L1722)

一个分片不含本次更新的数据，是否就可以不等它？先看写计划是否真的跳过该事务，再看计数与回复。只检查分片字节数会漏掉携带其他状态的事务。

上一篇 [11 回填、快照清理与巡检](11-backfill.md)　·　[目录](README.md)　·　下一篇 [13 Monitor 选举与 Paxos](13-quorum.md)
