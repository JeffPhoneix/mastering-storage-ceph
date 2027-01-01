# 08　BlueStore 在什么位置交回本地提交？

上一篇 [07 副本提交与回包](07-replication.md)　·　[目录](README.md)　·　下一篇 [09 BlueFS、键值存储和空间分配](09-bluefs.md)

[交接依据](architecture.md#arrows)　/　[L BlueStore 详图](images/role-L.svg)　/　[L1 本地提交](architecture.md#layer-l1)　｜　相关角色　[经典 OSD](architecture.md#role-o)

[![Ceph 系统定位 · BlueStore](images/loc-08.svg)](images/loc-08.svg)

将第 7 章的 A 放大。只讨论经典 OSD 采用 BlueStore 且没有开启跳过 KV 提交的调试选项。4096 字节是用户请求长度，不能据此判定实际设备操作次数、分配长度或是否采用延迟写。

[![L1 本地提交 · 集合是否配置了提交队列](images/bluestore.svg)](images/bluestore.svg)

从 KV_DONE 向上追一次通知。先分清回调被放到哪个队列，再查回调执行后谁修改 PG 等待状态。排队和执行之间存在时间差。

从[分离应用与提交处理](../../src/os/bluestore/BlueStore.cc#L13122)进入。关键判断见[设置 KV_DONE 并选择回调队列](../../src/os/bluestore/BlueStore.cc#L11927)。延迟记录可以伴随元数据先提交。回调入队和实际运行仍有间隔。

## 三组回调为什么从入口就分开？

**[分离应用与提交处理 · BlueStore.cc L13122–13125](../../src/os/bluestore/BlueStore.cc#L13122)**

<a href="../../src/os/bluestore/BlueStore.cc#L13122">

```cpp
list<Context *> on_applied, on_commit, on_applied_sync;
// 按输入顺序移走三类回调，提交回调随事务上下文继续流转。
ObjectStore::Transaction::collect_contexts(
  tls, &on_applied, &on_commit, &on_applied_sync);
```

</a>

[建立事务上下文](../../src/os/bluestore/BlueStore.cc#L13136) 时传入 on_commit。另一边，入口在[驱动状态机后](../../src/os/bluestore/BlueStore.cc#L13214) 会直接调用同步应用处理，并把其他应用处理交给队列。第 7 章等待的是提交链路。把 applied 当作已完成副本提交，会过早移去等待集合中的 A。

## 后续还要写的数据，提交前靠什么保存？

**[写入器的延迟写选择 · BlueStore.cc L14832–14840](../../src/os/bluestore/BlueStore.cc#L14832)**

<a href="../../src/os/bluestore/BlueStore.cc#L14832">

```cpp
    if (!g_conf()->bluestore_debug_omit_block_device_write) {
      // 比较本次写计划的总数据量与阈值，不能只凭当前片段长度判断。
      if (data_size < prefer_deferred_size_snapshot) {
	dout(20) << __func__ << " deferring 0x" << std::hex
		 << l->length()  << " write via deferred, pds=0x"
                 << prefer_deferred_size_snapshot
                 << std::dec<< dendl;
	bluestore_deferred_op_t *op = _get_deferred_op(txc, l->length());
	op->op = bluestore_deferred_op_t::OP_WRITE;
```

</a>

先在[写入版本分派](../../src/os/bluestore/BlueStore.cc#L15470)核对 use_write_v2。本段只解释经典分配写入器。另一条实现会使用[第二版 Writer](../../src/os/bluestore/BlueStore.cc#L15431)，判断延迟写时需要另行追踪。在经典分支里，先排除调试选项，再将 data_size 与当时取到的阈值严格比较。即便比较值恰好为 4096，阈值若也是 4096，就不会从这个分支创建延迟操作。

**[给延迟事务编号并编码进键值事务 · BlueStore.cc L13156–13162](../../src/os/bluestore/BlueStore.cc#L13156)**

<a href="../../src/os/bluestore/BlueStore.cc#L13156">

```cpp
txc->deferred_txn->seq = ++deferred_seq;
bufferlist bl;
encode(*txc->deferred_txn, bl);
string key;
get_deferred_key(txc->deferred_txn->seq, &key);
// 恢复时可以从同一条记录取回目标物理区间与对应写入内容。
txc->t->set(PREFIX_DEFERRED, key, bl);
```

</a>

假定本次选择了延迟写。新的序号构成记录键，内容跟随元数据事务一起保存。重新打开存储时还可从 [延迟记录迭代器](../../src/os/bluestore/BlueStore.cc#L12971) 追查需要重放的工作。没有这种记录，单凭已发布的对象地址无法重建尚未写完的内容。

**[有待提交的异步 I/O 时先进入等待 · BlueStore.cc L11547–11551](../../src/os/bluestore/BlueStore.cc#L11547)**

<a href="../../src/os/bluestore/BlueStore.cc#L11547">

```cpp
    case TransContext::STATE_PREPARE:
      throttle.log_state_latency(*txc, logger, l_bluestore_state_prepare_lat);
      // 有待发的直接写时先发布等待状态，设备回调才能从正确位置继续。
      if (txc->ioc.has_pending_aios()) {
	txc->set_state(TransContext::STATE_AIO_WAIT);
```

</a>

接着看 [交给设备后返回](../../src/os/bluestore/BlueStore.cc#L11560)。不能从一次函数调用顺着文本一路读到结束。这里有异步边界，之后还要经过 KV 的提交与批次同步。对照 [普通提交](../../src/os/bluestore/BlueStore.cc#L11874) 和 [同步提交](../../src/os/bluestore/BlueStore.cc#L12515)，再追到完成批次。

## 条件已经满足，回调就已经运行了吗？

**[从本轮完成列表重新驱动状态机 · BlueStore.cc L12656–12661](../../src/os/bluestore/BlueStore.cc#L12656)**

<a href="../../src/os/bluestore/BlueStore.cc#L12656">

```cpp
      while (!kv_committed.empty()) {
	TransContext *txc = kv_committed.front();
	ceph_assert(txc->get_state() == TransContext::STATE_KV_SUBMITTED);
	// 从已提交状态进入提交回调分发，可能继续排队延迟写。
	_txc_state_proc(txc);
	kv_committed.pop_front();
```

</a>

此时断言检查 STATE_KV_SUBMITTED。沿 [这个状态的分支](../../src/os/bluestore/BlueStore.cc#L11645) 进入 _txc_committed_kv，核对它怎样把控制权交还给上层。

**[设置 KV_DONE 并选择回调队列 · BlueStore.cc L11927–11935](../../src/os/bluestore/BlueStore.cc#L11927)**

<a href="../../src/os/bluestore/BlueStore.cc#L11927">

```cpp
std::lock_guard l(txc->osr->qlock);
// flush_commit 检查队尾，若已有后继，仅本事务达到 KV_DONE 还不够。
txc->set_state(TransContext::STATE_KV_DONE);
// 优先使用集合指定的回调队列，未配置时由存储实例的完成线程接管。
if (txc->ch->commit_queue) {
  // 这里只交出回调列表，实际执行时间由接收队列决定。
  txc->ch->commit_queue->queue(txc->oncommits);
} else {
  finisher.queue(txc->oncommits);
```

</a>

若存在集合级队列就用它，否则进入 finisher。队列接走的是回调，执行时才能进入第 7 章的本地确认。另看 [延迟操作的后续分支](../../src/os/bluestore/BlueStore.cc#L11652)，KV_DONE 后仍可能向延迟写队列交付工作。不能从这些语句单独判断设备每个物理扇区在哪一刻完成写入。

**换一个条件推演**　在回调刚排队时停下。上层等待集合可能还没有移除本地分片。再查延迟记录是否随本次事务保存，不能从回调的入队时刻推断所有延迟数据已经归位。

对照[给延迟事务编号并编码进键值事务](../../src/os/bluestore/BlueStore.cc#L13156)，再回到[L1 本地提交](architecture.md#layer-l1)。

## 同一对象的 4096 字节怎样读回来？

**[区分对象缺失和正常读取 · BlueStore.cc L9515–9524](../../src/os/bluestore/BlueStore.cc#L9515)**

<a href="../../src/os/bluestore/BlueStore.cc#L9515">

```cpp
if (!o || !o->exists) {
  r = -ENOENT;
  goto out;
}

// 起点和长度同时为零约定为读取整个对象。
if (offset == length && offset == 0)
  length = o->onode.size;

r = _do_read(c, o, offset, length, bl, op_flags);
```

</a>

沿第 6 章的普通复制池路径进入。没有有效 Onode 时返回 -ENOENT。若对象存在而[起点已经越过末尾](../../src/os/bluestore/BlueStore.cc#L9914)，则在清空输出后返回零。两种情形都没有数据，调用者收到的状态却不同。

**[再按本地大小裁剪并调入范围映射 · BlueStore.cc L9933–9939](../../src/os/bluestore/BlueStore.cc#L9933)**

<a href="../../src/os/bluestore/BlueStore.cc#L9933">

```cpp
if (offset + length > o->onode.size) {
  length = o->onode.size - offset;
}

auto start = mono_clock::now();
// 根据逻辑范围载入需要的映射分片。
o->extent_map.fault_range(db, offset, length);
```

</a>

假设请求仍是 [8192, 12288)，对象足够长，前 1024 字节命中缓存，后 3072 字节需要另取。下面只按逻辑区间计数，物理读取还受压缩、对齐和校验块影响。

**[把就绪区间和待读数据分别收集 · BlueStore.cc L9956–9961](../../src/os/bluestore/BlueStore.cc#L9956)**

<a href="../../src/os/bluestore/BlueStore.cc#L9956">

```cpp
ready_regions_t ready_regions;
blobs2read_t blobs2read;
// 区分已就绪的缓存片段与仍需读取的物理范围。
_read_cache(o, offset, length, read_cache_policy, ready_regions, blobs2read);

bool is_miss = !blobs2read.empty();
```

</a>

[准备设备请求](../../src/os/bluestore/BlueStore.cc#L9972)后，只有[存在待发异步操作](../../src/os/bluestore/BlueStore.cc#L9979)才会[提交并等候设备](../../src/os/bluestore/BlueStore.cc#L9987)。即使上层调用的是 objects_read_sync，内部仍可以并行提交多笔 I/O。全部命中时也不要求再发一笔读取来凑足请求次数。

**[用两类来源合成返回缓冲 · BlueStore.cc L10034–10041](../../src/os/bluestore/BlueStore.cc#L10034)**

<a href="../../src/os/bluestore/BlueStore.cc#L10034">

```cpp
bool csum_error = false;
// 拼装时同时传入回填策略和独立的校验错误标志。
r = _generate_read_result_bl(o, offset, length, ready_regions,
                            compressed_blob_bls, blobs2read,
                            buffered && !ioc.skip_cache(),
                            &csum_error, bl);
// 这里依据校验标志决定重试，其他拼装错误没有进入该分支。
if (csum_error) {
```

</a>

若校验失败，[重读上限](../../src/os/bluestore/BlueStore.cc#L10048)决定返回 -EIO 还是把计数加一后重新读取。正常分支取[最终缓冲长度](../../src/os/bluestore/BlueStore.cc#L10054)，而非仅把读设备的 3072 字节返回。带着这个区别回到第 1 章的用户缓冲。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [分离应用与提交处理](../../src/os/bluestore/BlueStore.cc#L13122)
- [写入器的延迟写选择](../../src/os/bluestore/BlueStore.cc#L14832)
- [给延迟事务编号并编码进键值事务](../../src/os/bluestore/BlueStore.cc#L13156)
- [有待提交的异步 I/O 时先进入等待](../../src/os/bluestore/BlueStore.cc#L11547)
- [从本轮完成列表重新驱动状态机](../../src/os/bluestore/BlueStore.cc#L12656)
- [设置 KV_DONE 并选择回调队列](../../src/os/bluestore/BlueStore.cc#L11927)
- [区分对象缺失和正常读取](../../src/os/bluestore/BlueStore.cc#L9515)
- [再按本地大小裁剪并调入范围映射](../../src/os/bluestore/BlueStore.cc#L9933)
- [把就绪区间和待读数据分别收集](../../src/os/bluestore/BlueStore.cc#L9956)
- [用两类来源合成返回缓冲](../../src/os/bluestore/BlueStore.cc#L10034)

</details>

如果 A 上已经看到 STATE_KV_DONE，客户端仍在等待，下一步查什么？依次确认本地回调是否执行、同伴是否逐个确认、主 PG 有没有中止，以及应答是否到达客户端。

**关联阅读**　[09　BlueFS 同步一个文件，要等到哪一版日志？](09-bluefs.md)　·　[回到 BlueStore](architecture.md#role-l)

上一篇 [07 副本提交与回包](07-replication.md)　·　[目录](README.md)　·　下一篇 [09 BlueFS、键值存储和空间分配](09-bluefs.md)
