# 06　丢了回包再写一次，主 PG 会重新修改对象吗？

上一篇 [05 OSD 接入与调度](05-dispatch.md)　·　[目录](README.md)　·　下一篇 [07 副本提交与回包](07-replication.md)

[交接依据](architecture.md#arrows)　/　[O 经典 OSD 详图](images/role-O.svg)　/　[O2 对象语义](architecture.md#layer-o2)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · 经典 OSD](images/loc-06.svg)](images/loc-06.svg)

在同一份对象历史中分别追踪两次到达。本章讨论可能写入或操作缓存的请求，第二次携带相同请求身份。应用主动再发一笔内容相同的写，可能获得不同身份，不能自动套用本章的结论。

[![O2 对象语义 · already_complete 是否成立](images/primary.svg)](images/primary.svg)

请求身份命中历史版本后，再查这个版本的提交状态。先前的写若还在复制，重复请求会挂到对应版本的等待表，不能提前拿到成功。

从[按请求身份取出历史结果](../../src/osd/PrimaryLogPG.cc#L2788)进入。关键判断见[直接应答或排入版本等待表](../../src/osd/PrimaryLogPG.cc#L2802)。第二次收到相同请求，先追踪原操作的版本和提交进度。

## 找到旧记录，先问什么？

**[按请求身份取出历史结果 · PrimaryLogPG.cc L2788–2798](../../src/osd/PrimaryLogPG.cc#L2788)**

<a href="../../src/osd/PrimaryLogPG.cc#L2788">

```cpp
eversion_t version;
// 客户端可见版本与内部纪元序号分开保存，复制对象时二者可以不同。
version_t user_version;
int return_code = 0;
// 各子操作的历史返回项用于重建允许逐项返回的应答。
vector<pg_log_op_return_item_t> op_returns;
// 按请求号先查预记日志，再查恢复状态维护的 PG 日志。
bool got = check_in_progress_op(
  m->get_reqid(), &version, &user_version, &return_code, &op_returns);
// 查到旧记录后只选择回复或等待，不能继续走新写路径。
if (got) {
```

</a>

检查点受 [是否可能写入或缓存](../../src/osd/PrimaryLogPG.cc#L2781) 约束。这里保留了内部版本、用户可见版本、返回码和逐操作结果。用笔在每个值下面画一条线。它们要回答的是“之前那笔操作发生了什么”，只保存一个成功位不足以重建应答。

**[直接应答或排入版本等待表 · PrimaryLogPG.cc L2802–2810](../../src/osd/PrimaryLogPG.cc#L2802)**

<a href="../../src/osd/PrimaryLogPG.cc#L2802">

```cpp
      if (already_complete(version)) {
	osd->reply_op_error(op, return_code, version, user_version, op_returns);
      } else {
	dout(10) << " waiting for " << version << " to commit" << dendl;
        // always queue ondisk waiters, so that we can requeue if needed
	// 以内部版本聚合重试，分别保存每个请求应看到的版本、状态和返回向量。
	waiting_for_ondisk[version].emplace_back(op, user_version, return_code,
						 op_returns);
	op->mark_delayed("waiting for ondisk");
```

</a>

设旧请求对应版本 v。若已经可以交付，连同原先的结果一起回复。否则重复到达者挂到 waiting_for_ondisk[v]，随后返回。此处返回结束的是这次分派，重复请求仍在等。

**换一个条件推演**　同一写请求第一次仍在复制，第二次已到达。它可以命中版本，却不能立刻回成功。等该版本完成后，沿 waiting_for_ondisk 找到后来者。改用新身份则要重新判断是否命中。

对照[给等在同一版本上的重复请求发回结果](../../src/osd/PrimaryLogPG.cc#L13626)，再回到[O2 对象语义](architecture.md#layer-o2)。

## 重复请求对应的版本 v 已交齐，为什么还要看队头？

这里讨论已经查到请求记录、需要判断旧操作是否完成的路径。[already_complete](../../src/osd/PrimaryLogPG.cc#L20094)按队列检查截至 v 的在途记录。第 7 章首次写入在 eval_repop 中选取回包时机，不能把这次前缀检查套用到每一笔普通应答。

**[跳过空版本并在越过 v 时停止 · PrimaryLogPG.cc L20103–20112](../../src/osd/PrimaryLogPG.cc#L20103)**

<a href="../../src/osd/PrimaryLogPG.cc#L20103">

```cpp
    if ((*i)->v == eversion_t()) {
      dout(20) << __func__ << ": " << **i
	       << " version is empty" << dendl;
      continue;
    }
    // 队列按版本推进，遇到更高版本即可停止检查。
    if ((*i)->v > v) {
      dout(20) << __func__ << ": " << **i
	       << " (*i)->v past v" << dendl;
      break;
```

</a>

考虑按序排着 v−1、v 两个有效版本，前一个仍未交齐。扫描中 [遇到未提交项即返回 false](../../src/osd/PrimaryLogPG.cc#L20115)。这说明已经完成的判断涉及一个前缀。即使只关心 v，也不能把判断简化成在表里找到它。

## 这次确实是新请求

**[创建副本操作编号并提交 · PrimaryLogPG.cc L5422–5431](../../src/osd/PrimaryLogPG.cc#L5422)**

<a href="../../src/osd/PrimaryLogPG.cc#L5422">

```cpp
ceph_tid_t rep_tid = osd->get_tid();

// 构造时移走锁管理器及三组回调，锁的寿命随复制记录延长。
RepGather *repop = new_repop(ctx, rep_tid);

// 将事务和日志交给后端，再检查此时是否已满足完成条件。
issue_repop(repop, ctx);
eval_repop(repop);
// 只归还本地引用，排队记录和提交回调另持引用。
repop->put();
```

</a>

假定 [事务准备](../../src/osd/PrimaryLogPG.cc#L5252) 成功，走普通写入分支。这里取得的是副本操作的 rep_tid，和客户端用来查重的 reqid 各有使用方。issue_repop 之后立即调用 eval_repop，并不足以让异步事务同步完成。第 7 章会看到提交回调再次评估它。

**[给等在同一版本上的重复请求发回结果 · PrimaryLogPG.cc L13626–13639](../../src/osd/PrimaryLogPG.cc#L13626)**

<a href="../../src/osd/PrimaryLogPG.cc#L13626">

```cpp
auto it = waiting_for_ondisk.find(repop->v);
if (it != waiting_for_ondisk.end()) {
  // 有重复请求等待的版本必须按从小到大完成。
  ceph_assert(waiting_for_ondisk.begin()->first == repop->v);
  // 同一版本可能有多次客户端重传，每一项都要单独回复。
  for (auto& i : it->second) {
    // 复制记录有负错误时优先返回它，否则恢复每个请求原来的返回码。
    int return_code = repop->r;
    if (return_code >= 0) {
      return_code = std::get<2>(i);
    }
    // 分别带回保存的用户版本和子操作结果，不重新解释请求。
    osd->reply_op_error(std::get<0>(i), return_code, repop->v,
                        std::get<1>(i), std::get<3>(i));
```

</a>

聚合结果为负时保留它，否则再取登记时保留的返回码。只看 reply_op_error 的函数名，容易误以为此处只能返回失败。走完本轮应答才[移除等待项](../../src/osd/PrimaryLogPG.cc#L13642)。

## 换成读操作，哪一层决定短读？

**[核对截断序号和请求指定的截断位置 · PrimaryLogPG.cc L7056–7063](../../src/osd/PrimaryLogPG.cc#L7056)**

<a href="../../src/osd/PrimaryLogPG.cc#L7056">

```cpp
if ( (seq < op.extent.truncate_seq) &&
     (op.extent.offset + op.extent.length > op.extent.truncate_size) &&
     (size > op.extent.truncate_size) )
  size = op.extent.truncate_size;

// 零长度先按整对象展开，再从非零起点裁到末尾。
if (op.extent.length == 0) //length is zero mean read the whole object
  op.extent.length = size;
```

</a>

仍从偏移 8192 读 4096 字节。无截断、对象大小至少 12288 时，要求的区间可以保留。换一组前提，假定本地记录的截断序号较旧，实际大小 12288，请求带来的更新截断位置是 10240。三个条件同时满足，这次计算用的有效长度上界缩到 10240。

**[先判断起点，再裁剪右端 · PrimaryLogPG.cc L7066–7071](../../src/osd/PrimaryLogPG.cc#L7066)**

<a href="../../src/osd/PrimaryLogPG.cc#L7066">

```cpp
if (op.extent.offset >= size) {
  op.extent.length = 0;
  trimmed_read = true;
} else if (op.extent.offset + op.extent.length > size) {
  op.extent.length = size - op.extent.offset;
  trimmed_read = true;
```

</a>

原来的 [8192, 12288) 只剩 [8192, 10240)，要读取 2048 字节。若起点已经是 10240，长度就被置零。注意[裁剪到零时的单独处理](../../src/osd/PrimaryLogPG.cc#L7081)。这与最初传入长度为零、要求按对象大小计算的情况不同。

**[普通复制池把调整后的范围和输出缓冲交给后端 · PrimaryLogPG.cc L7142–7144](../../src/osd/PrimaryLogPG.cc#L7142)**

<a href="../../src/osd/PrimaryLogPG.cc#L7142">

```cpp
int r = pgbackend->objects_read_sync(
  soid, op.extent.offset, op.extent.length, op.flags, &osd_op.outdata,
  oi.size, ctx->op->coro_handles);
```

</a>

[复制后端的读取实现](../../src/osd/ReplicatedBackend.cc#L395)把集合句柄、对象标识、偏移、长度和标志传到本地存储。第 8 章继续跟这个调用。这里不走上一节为写入建立的副本确认集合，纠删池则另有分片读取分支。

**[额外请求的精简记录保留哪些结果 · PGLog.cc L145–148](../../src/osd/PGLog.cc#L145)**

<a href="../../src/osd/PGLog.cc#L145">

```cpp
dups.push_back(pg_log_dup_t(e.version, extra.second,
			    extra.first, return_code));
// 将附带请求也纳入后续重发查询。
index(dups.back());
```

</a>

从完整日志裁剪出重复请求记录时，[主请求](../../src/osd/PGLog.cc#L125)和额外请求使用不同的构造参数。额外请求保留版本、标识与返回码，这里没有一起传递逐操作的 op_returns。命中记录和能复现全部子操作输出是两个问题。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [按请求身份取出历史结果](../../src/osd/PrimaryLogPG.cc#L2788)
- [直接应答或排入版本等待表](../../src/osd/PrimaryLogPG.cc#L2802)
- [跳过空版本并在越过 v 时停止](../../src/osd/PrimaryLogPG.cc#L20103)
- [创建副本操作编号并提交](../../src/osd/PrimaryLogPG.cc#L5422)
- [给等在同一版本上的重复请求发回结果](../../src/osd/PrimaryLogPG.cc#L13626)
- [核对截断序号和请求指定的截断位置](../../src/osd/PrimaryLogPG.cc#L7056)
- [先判断起点，再裁剪右端](../../src/osd/PrimaryLogPG.cc#L7066)
- [普通复制池把调整后的范围和输出缓冲交给后端](../../src/osd/PrimaryLogPG.cc#L7142)
- [额外请求的精简记录保留哪些结果](../../src/osd/PGLog.cc#L145)

</details>

相同偏移、相同长度、相同内容，是否足够辨认重复写？不够。先要有可匹配的请求身份和仍可查到的记录，再结合版本是否已经完成判断等待或应答。

**关联阅读**　[07　本地和两份副本，谁最后触发写回包？](07-replication.md)　·　[回到 经典 OSD](architecture.md#role-o)

上一篇 [05 OSD 接入与调度](05-dispatch.md)　·　[目录](README.md)　·　下一篇 [07 副本提交与回包](07-replication.md)
