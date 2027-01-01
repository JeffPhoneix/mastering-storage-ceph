# 26　全量同步已经遍历最后一个键，为什么还不能切到增量？

上一篇 [25 对象网关写入与索引](25-put.md)　·　[目录](README.md)　·　下一篇 [27 对象类与服务端扩展](27-cls.md)

[交接依据](architecture.md#arrows)　/　[W RGW 详图](images/role-W.svg)　/　[W3 后台同步](architecture.md#layer-w3)

[![Ceph 系统定位 · RGW](images/loc-26.svg)](images/loc-26.svg)

沿一个数据同步分片的全量阶段阅读。区分已扫描的键、已完成的任务以及下一阶段可恢复的起点。它们的数值可能恰好相同，却在不同位置更新。

[![W3 后台同步 · 先前记录的 lost_bid 或 lost_lock 已置位吗](images/multisite.svg)](images/multisite.svg)

等完在途任务后仍有两道关。先前已记录失标会先刷新跟踪器，仅记录丢锁则跳过这次刷新。两条路径都返回 -EBUSY。只有两个标志均为假才尝试持久化增量标记，写标记失败仍会报错。

从[解析失败时尝试更新高水位后跳过](../../src/rgw/driver/rados/rgw_data_sync.cc#L2256)进入。关键判断见[收回在途任务后选择如何保存进度](../../src/rgw/driver/rados/rgw_data_sync.cc#L2290)。最后一个键已扫描时，前面的协程仍可能没有结束。

## 让后一个键先完成

**[解析失败时尝试更新高水位后跳过 · rgw_data_sync.cc L2256–2262](../../src/rgw/driver/rados/rgw_data_sync.cc#L2256)**

<a href="../../src/rgw/driver/rados/rgw_data_sync.cc#L2256">

```cpp
          retcode = parse_bucket_key(iter->first, source_bs);
          if (retcode < 0) {
            tn->log(1, SSTR("failed to parse bucket shard: " << iter->first));
            // 坏键只登记可跳过位置，仍不能越过更早的在途任务。
            marker_tracker->try_update_high_marker(iter->first, 0,
						   entry_timestamp);
            continue;
```

</a>

这一支直接 continue。看到高水位移动，不能反推每个键都启动了同步。正常键要先登记，登记失败的条目也不会走派发分支。

**[由跟踪器登记，再按并发窗口启动协程 · rgw_data_sync.cc L2266–2279](../../src/rgw/driver/rados/rgw_data_sync.cc#L2266)**

<a href="../../src/rgw/driver/rados/rgw_data_sync.cc#L2266">

```cpp
          total_entries++;
          if (!marker_tracker->start(iter->first, total_entries,
				     entry_timestamp)) {
            tn->log(0, SSTR("ERROR: cannot start syncing " << iter->first
			    << ". Duplicate entry?"));
          } else {
            tn->log(10, SSTR("timestamp for " << iter->first << " is :" << entry_timestamp));
            // 用动态并发窗口限制同时展开的桶数。
            yield_spawn_window(new RGWDataFullSyncSingleEntryCR(
				 sc, pool, source_bs, iter->first, sync_status,
				 error_repo, entry_timestamp, lease_cr,
				 bucket_shard_cache, bucket_gen_cache, &*marker_tracker, tn),
			       sc->lcc.adj_concurrency(cct->_conf->rgw_data_sync_spawn_window),
             std::nullopt);
```

</a>

设 A 和 B 依次派发，B 先完成。[遍历位置](../../src/rgw/driver/rados/rgw_data_sync.cc#L2282)可以已经指向 B，A 仍在处理。这里没有用遍历位置直接证明任务已完成。

## 哪一刻检查了所有权？

**[取下一页之前检查锁与竞标结果 · rgw_data_sync.cc L2223–2233](../../src/rgw/driver/rados/rgw_data_sync.cc#L2223)**

<a href="../../src/rgw/driver/rados/rgw_data_sync.cc#L2223">

```cpp
if (!lease_cr->is_locked()) {
  tn->log(1, "lease is lost, abort");
  lost_lock = true;
  break;
  }

// 竞标落后时让出分片，仍可在持租期间刷新已完成前缀。
if (!sc->env->bid_manager->is_highest_bidder(shard_id)) {
  tn->log(1, "lost bid");
  lost_bid = true;
  break;
```

</a>

先回到取页循环的顶部。两个标志记录检查当时观察到的状态，下面的 drain_all 负责等待在途任务，紧随其后的分支没有再调用一次 is_locked。

**[收回在途任务后选择如何保存进度 · rgw_data_sync.cc L2290–2302](../../src/rgw/driver/rados/rgw_data_sync.cc#L2290)**

<a href="../../src/rgw/driver/rados/rgw_data_sync.cc#L2290">

```cpp
drain_all();

tn->unset_flag(RGW_SNS_FLAG_ACTIVE);

// 竞标落后时尝试刷新完成前缀，即使刷新失败也在下方返回忙。
if (lost_bid) {
  yield call(marker_tracker->flush());
// 这里只看取页前记录的标志，排空后不再复查租约或竞标结果。
} else if (!lost_lock) {
  /* update marker to reflect we're done with full sync */
  sync_marker.state = rgw_data_sync_marker::IncrementalSync;
  // 用建表前保存的日志尾标替换全量索引键，随后清空过渡字段。
  sync_marker.marker = sync_marker.next_step_marker;
```

</a>

| 取页时留下的标志 | 排空后的动作 | 本轮能否完成切换 |
|---|---|---|
| `lost_bid` 为真 | 尝试刷新进度前缀 | [返回 -EBUSY](../../src/rgw/driver/rados/rgw_data_sync.cc#L2324) |
| 只有 `lost_lock` 为真 | 跳过刷新和状态写入 | 同样返回 -EBUSY |
| 两个标志均为假 | 取 `next_step_marker`，尝试[写状态对象](../../src/rgw/driver/rados/rgw_data_sync.cc#L2305) | [写入失败](../../src/rgw/driver/rados/rgw_data_sync.cc#L2309)仍会返回错误 |

**换一个条件推演**　对照两个时点。取下一页之前已记下 lost_lock 时，排空后返回 -EBUSY。若只在排空期间失租，两个标志仍为假，代码仍可能尝试写入增量标记。能否保存成功要看写入结果。

对照[取下一页之前检查锁与竞标结果](../../src/rgw/driver/rados/rgw_data_sync.cc#L2223)，再回到[W3 后台同步](architecture.md#layer-w3)。

## 元数据日志已经裁剪怎么办？

**[本地历史早于远端保留范围时回到初始化 · rgw_sync.cc L3121–3124](../../src/rgw/driver/rados/rgw_sync.cc#L3121)**

<a href="../../src/rgw/driver/rados/rgw_sync.cc#L3121">

```cpp
if (sync_status.sync_info.period.empty() ||
    sync_status.sync_info.realm_epoch < mdlog_info.realm_epoch) {
  // 回到初始化阶段，重新采集位置并构建全量索引。
  sync_status.sync_info.state = rgw_meta_sync_info::StateInit;
```

</a>

这里切到另一条路径，跟踪非主区的元数据同步。[元数据主区在入口直接返回](../../src/rgw/driver/rados/rgw_sync.cc#L3064)。在远端有可用周期的前提下，若本地保存的 realm_epoch 是 18，远端最早只剩 21，一味重试旧位置也取不回中间的历史。此处还会处理本地周期为空的情形。

**[初始化遇忙时退避重来 · rgw_sync.cc L3152–3156](../../src/rgw/driver/rados/rgw_sync.cc#L3152)**

<a href="../../src/rgw/driver/rados/rgw_sync.cc#L3152">

```cpp
r = run(dpp, new RGWInitSyncStatusCoroutine(&sync_env, sync_status.sync_info));
// 初始化忙时先退避，下轮重读其他实例可能已写入的状态。
if (r == -EBUSY) {
  backoff.backoff_sleep();
  continue;
```

</a>

上面的数据分片在遍历完成后选择增量起点，这里的元数据循环先判断历史是否还在。保留检查点只解决了从哪里继续的问题，能否继续还取决于日志保留范围。

## 对照另一种后台工作

**[回收链带标签与最小等待时间入队 · rgw_gc.cc L156–164](../../src/rgw/driver/rados/rgw_gc.cc#L156)**

<a href="../../src/rgw/driver/rados/rgw_gc.cc#L156">

```cpp
cls_rgw_gc_obj_info info;
// 一条记录同时携带尾对象位置和释放引用时要匹配的标签。
info.chain = chain;
info.tag = tag;
// 将最短等待秒数写入入队请求，后台只扫描到期项时据此筛选。
gc_log_enqueue2(op, cct->_conf->rgw_gc_obj_min_wait, info);

// 按标签选回收分片，尾对象本身可以位于不同数据池。
int i = tag_index(tag);
```

</a>

回收有独立队列。[首次操作返回后](../../src/rgw/driver/rados/rgw_gc.cc#L169)只有 -ECANCELED 或 -EPERM 会走另一种写入方式，其余结果直接返回。入队成功仍不代表数据已经被清理。仅凭同步进度无法判断回收链是否处理完毕。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [解析失败时尝试更新高水位后跳过](../../src/rgw/driver/rados/rgw_data_sync.cc#L2256)
- [由跟踪器登记，再按并发窗口启动协程](../../src/rgw/driver/rados/rgw_data_sync.cc#L2266)
- [取下一页之前检查锁与竞标结果](../../src/rgw/driver/rados/rgw_data_sync.cc#L2223)
- [收回在途任务后选择如何保存进度](../../src/rgw/driver/rados/rgw_data_sync.cc#L2290)
- [本地历史早于远端保留范围时回到初始化](../../src/rgw/driver/rados/rgw_sync.cc#L3121)
- [初始化遇忙时退避重来](../../src/rgw/driver/rados/rgw_sync.cc#L3152)
- [回收链带标签与最小等待时间入队](../../src/rgw/driver/rados/rgw_gc.cc#L156)

</details>

如果只知道在 drain_all 期间丢了锁，能否断言不会发起状态写入？不能。要看之前的检查有没有置位 lost_lock 或 lost_bid，以及后续状态写入的实际结果。

**关联阅读**　[25　最后一段数据被接收后，桶索引何时能看见新对象？](25-put.md)　·　[回到 RGW](architecture.md#role-w)

上一篇 [25 对象网关写入与索引](25-put.md)　·　[目录](README.md)　·　下一篇 [27 对象类与服务端扩展](27-cls.md)
