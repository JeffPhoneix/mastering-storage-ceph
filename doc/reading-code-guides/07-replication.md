# 07　本地和两份副本，谁最后触发写回包？

上一篇 [06 主 PG 的读写、版本和去重](06-primary.md)　·　[目录](README.md)　·　下一篇 [08 对象事务与 BlueStore](08-bluestore.md)

[交接依据](architecture.md#arrows)　/　[O 经典 OSD 详图](images/role-O.svg)　/　[O3 后端提交](architecture.md#layer-o3)　｜　相关角色　[BlueStore](architecture.md#role-l)　·　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · 经典 OSD](images/loc-07.svg)](images/loc-07.svg)

假设普通复制池当前参与写入的分片集合为 A、B、C，A 是主分片。本例没有额外恢复目标。本地提交回调移除 A，带 ONDISK 的同伴应答分别移除 B 和 C。把三个名字写在纸上，每收到一次有效确认就划掉一个，观察谁让集合变空。

[![O3 后端提交 · 本地提交移除 A 后集合是否为空](images/replication.svg)](images/replication.svg)

在本地和同伴两条路径上追踪同一个集合。每次有效确认只删除自己的分片，最后一个删除者负责触发总回调。客户端回包还要经过主 PG。

从[取本轮实际参与的分片](../../src/osd/ReplicatedBackend.cc#L827)进入。关键判断见[本地完成只移除自己](../../src/osd/ReplicatedBackend.cc#L901)。把本地完成与同伴完成对调，找出两种情况下最后一个被移除的成员。

## 谁被放进等待集合？

**[取本轮实际参与的分片 · ReplicatedBackend.cc L827–829](../../src/osd/ReplicatedBackend.cc#L827)**

<a href="../../src/osd/ReplicatedBackend.cc#L827">

```cpp
op.waiting_for_commit.insert(
  parent->get_acting_recovery_backfill_shards().begin(),
  parent->get_acting_recovery_backfill_shards().end());
```

</a>

实际来源是 acting、recovery、backfill 涉及的分片集合。不能用池配置的副本数代替这组身份，也不能把客户端记住的旧目标列表拿来计数。[分发同伴操作](../../src/osd/ReplicatedBackend.cc#L832) 在等待集合建立之后进行。

**[本地事务带着提交回调入队 · ReplicatedBackend.cc L867–876](../../src/osd/ReplicatedBackend.cc#L867)**

<a href="../../src/osd/ReplicatedBackend.cc#L867">

```cpp
op_t.register_on_commit(
  parent->bless_context(
    new C_OSD_OnOpCommit(this, &op)));

vector<ObjectStore::Transaction> tls;
// 将带回调的事务移入存储层接收的批次。
tls.push_back(std::move(op_t));

// 交给本地存储队列，远端确认和本地提交没有固定的到达顺序。
parent->queue_transactions(tls, op.op);
```

</a>

本地事务注册 C_OSD_OnOpCommit，随后进入对象存储队列。这里还可以看到 [op_applied 的调用位置](../../src/osd/ReplicatedBackend.cc#L879)。只看队列接受或者 applied 的信号，无法把 A 从等待集合划掉。

## 两条回调究竟在哪里会合？

**[远端确认要带 ONDISK · ReplicatedBackend.cc L952–956](../../src/osd/ReplicatedBackend.cc#L952)**

<a href="../../src/osd/ReplicatedBackend.cc#L952">

```cpp
if (r->ack_type & CEPH_OSD_FLAG_ONDISK) {
  // 事务仍在表中时重复的落盘确认会触发断言。
  ceph_assert(ip_op.waiting_for_commit.count(from));
  // 只移除回包分片，本机若已先提交，此时可能直接清空集合。
  ip_op.waiting_for_commit.erase(from);
```

</a>

B、C 各发一次符合条件的回复，等待集合从 {A, B, C} 变成 {A, C} 再变成 {A}。没有 ONDISK 标志的旧式应答不会在这里删除分片。即使两个同伴已经完成，A 仍然留在集合里。

**[本地完成只移除自己 · ReplicatedBackend.cc L901–909](../../src/osd/ReplicatedBackend.cc#L901)**

<a href="../../src/osd/ReplicatedBackend.cc#L901">

```cpp
op->waiting_for_commit.erase(get_parent()->whoami_shard());

// 若远端先全部回包，或参与者只有本机，由本地提交触发总回调。
if (op->waiting_for_commit.empty()) {
  // 同步进入上层 repop_all_committed，通知后不再持有该回调。
  op->on_commit->complete(0);
  op->on_commit = 0;
  // 清除事务号索引，当前回调仍持有操作引用。
  in_progress_ops.erase(op->tid);
```

</a>

如果 A 最后完成，回调在此触发。若顺序变成 A、C、B，前两次各自留下未确认的分片，最后由 [同伴回复中的空集判断](../../src/osd/ReplicatedBackend.cc#L977) 调用完成处理。两条路径都会清掉回调并移除在途记录。代码中的断言还表明，不能把任意重复的同伴确认当作可以随意消费的计数。

**换一个条件推演**　假设只收到不含 ONDISK 的 ACK，处理器不会从集合扣掉 C。普通复制写实际构造的是带 ONDISK 的应答。再交换 A 和 C 的提交顺序，最后触发聚合的可以是任意一方，响应还受主 PG 状态约束。

对照[远端确认要带 ONDISK](../../src/osd/ReplicatedBackend.cc#L952)，再回到[O3 后端提交](architecture.md#layer-o3)。

## 为什么等齐之后仍然要回到 PG？

**[聚合状态还要检查是否已经中止 · PrimaryLogPG.cc L13571–13580](../../src/osd/PrimaryLogPG.cc#L13571)**

<a href="../../src/osd/PrimaryLogPG.cc#L13571">

```cpp
repop->all_committed = true;
// 已中止的记录不能再推进恢复状态或发送成功回复。
if (!repop->rep_aborted) {
  // 零版本没有可推进的日志位置，仍可进入回调收尾。
  if (repop->v != eversion_t()) {
    // 用提交版本及创建记录时保存的本地完整位置更新写进度。
    recovery_state.complete_write(repop->v, repop->pg_local_last_complete);
  }
  // 重新检查此前提交返回时尚未满足的完成条件。
  eval_repop(repop);
```

</a>

[创建聚合回调](../../src/osd/PrimaryLogPG.cc#L13694) 的一方掌握请求上下文。标记所有分片已提交以后，rep_aborted 仍然能挡住本次正常收尾。未中止时再沿 [执行已登记的提交处理](../../src/osd/PrimaryLogPG.cc#L13619) 找回原始请求。

**[取出应答并交给客户端连接 · PrimaryLogPG.cc L5395–5403](../../src/osd/PrimaryLogPG.cc#L5395)**

<a href="../../src/osd/PrimaryLogPG.cc#L5395">

```cpp
      if (m && !ctx->sent_reply) {
	MOSDOpReply *reply = ctx->reply;
	ctx->reply = nullptr;
	reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
	dout(10) << " sending reply on " << *m << " " << reply << dendl;
	osd->send_message_osd_client(reply, m->get_connection());
	// 标记客户端提交回复已经发出，供后续检查区分重复发送。
	ctx->sent_reply = true;
	ctx->op->mark_commit_sent();
```

</a>

普通写路径有原始消息且尚未回复时，给应答加上 ACK 和 ONDISK 并递交发送。网络随后断开，客户端仍可能完全没收到。另一路 [按队头连续清理](../../src/osd/PrimaryLogPG.cc#L13651) 处理成功动作和聚合对象的退出，不能把所有回调都解释为发包。

## 所有分片都确认了同一份数据吗？

**[根据目标决定是否编码空事务 · ReplicatedBackend.cc L1488–1495](../../src/osd/ReplicatedBackend.cc#L1488)**

<a href="../../src/osd/ReplicatedBackend.cc#L1488">

```cpp
if (!parent->should_send_op(peer, soid)) {
  ObjectStore::Transaction t;
  // 对端仍要解码事务并写 PG 日志，所以空事务也要编码。
  encode(t, wr->get_data());
} else {
  bufferlist p, d;
  // 按共同特性编码对象操作，分离后的载荷和数据走不同消息段。
  op_t.encode(p, d, get_parent()->min_peer_features());
```

</a>

上述三副本例子假定每个目标都接收对象变更。若额外的恢复目标暂时不应接收这次对象操作，复制后端会编码空事务，消息仍[携带日志条目](../../src/osd/ReplicatedBackend.cc#L1508)。该目标确认了交给它的事务。等待集合清空并不能单独证明恢复目标已经补齐全部对象正文。

[![三份提交的等待集合](images/wait.svg)](images/wait.svg)

图中换成 B、本地 A、C 依次完成。把 C 的回复移到 A 之前，观察集合清空的时刻怎样变化。

## 如果本地 A 先完成，最后一份 C 的回复从哪里触发总回调？

**[远端补齐最后一票 · ReplicatedBackend.cc L977–984](../../src/osd/ReplicatedBackend.cc#L977)**

<a href="../../src/osd/ReplicatedBackend.cc#L977">

```cpp
if (ip_op.waiting_for_commit.empty() &&
    ip_op.on_commit) {
  // 总回调经 repop_all_committed 再进 eval_repop，未取消的普通写此时才可回复客户端。
  ip_op.on_commit->complete(0);
  ip_op.on_commit = 0;
  // 完成后立即撤销索引，防止后续消息再次触发总回调。
  in_progress_ops.erase(iter);
}
```

</a>

远端路径同时检查集合为空和回调仍存在。回调被消费以后置空，随后从事务表删除。对照本地路径可以解释为什么没有一台预先指定的“最后确认者”。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [取本轮实际参与的分片](../../src/osd/ReplicatedBackend.cc#L827)
- [本地事务带着提交回调入队](../../src/osd/ReplicatedBackend.cc#L867)
- [远端确认要带 ONDISK](../../src/osd/ReplicatedBackend.cc#L952)
- [本地完成只移除自己](../../src/osd/ReplicatedBackend.cc#L901)
- [聚合状态还要检查是否已经中止](../../src/osd/PrimaryLogPG.cc#L13571)
- [取出应答并交给客户端连接](../../src/osd/PrimaryLogPG.cc#L5395)
- [根据目标决定是否编码空事务](../../src/osd/ReplicatedBackend.cc#L1488)

</details>

只收到 B、C 的确认时，A 能返回普通写成功吗？在这个集合中不能。若应用最终超时，也不能反推 A 一定未提交。沿第 8 章追踪本地提交点，再沿第 2 章查响应的接受条件。

**关联阅读**　[08　BlueStore 在什么位置交回本地提交？](08-bluestore.md)　·　[回到 经典 OSD](architecture.md#role-o)

上一篇 [06 主 PG 的读写、版本和去重](06-primary.md)　·　[目录](README.md)　·　下一篇 [08 对象事务与 BlueStore](08-bluestore.md)
