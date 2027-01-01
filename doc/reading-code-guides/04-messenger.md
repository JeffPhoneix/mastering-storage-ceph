# 04　收到连接确认，就能通知用户写成功吗？

上一篇 [03 CRUSH 放置与 OSDMap](03-placement.md)　·　[目录](README.md)　·　下一篇 [05 OSD 接入与调度](05-dispatch.md)

[交接依据](architecture.md#arrows)　/　[N Messenger 详图](images/role-N.svg)　/　[N1 帧管理](architecture.md#layer-n1)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · Messenger](images/loc-04.svg)](images/loc-04.svg)

这里选经典异步 Messenger 的 ProtocolV2，连接采用保留已发消息的策略。确认可以随反向消息捎带，一次确认也可以覆盖多个序号。

[![N1 帧管理 · 连接策略是否为 lossy](images/messenger.svg)](images/messenger.svg)

这里按连接序号确认一段发送历史。对象写另有事务号和结果回包。即使含写请求的帧已从发送队列移除，用户仍可能在等写入结果。

从[为一个方向编号并读取反方向进度](../../src/msg/async/ProtocolV2.cc#L672)进入。关键判断见[先判断连接是否保留已发送消息](../../src/msg/async/ProtocolV2.cc#L763)。帧确认只约束传输层的发送进度。对象写的结果还要等操作应答。

## 消息序号和操作编号并存

**[为一个方向编号并读取反方向进度 · ProtocolV2.cc L672–681](../../src/msg/async/ProtocolV2.cc#L672)**

<a href="../../src/msg/async/ProtocolV2.cc#L672">

```cpp
ceph_assert(connection->center->in_thread());
// 直到实际组帧才分配序号，因而编号反映出队次序。
m->set_seq(++out_seq);

// 在连接锁内一起取接收进度和清待确认计数，避免漏掉新到消息。
connection->lock.lock();
uint64_t ack_seq = in_seq;
ack_left = 0;
// 取完快照立即释放连接锁，后面的组帧和套接字写入由事件线程执行。
connection->lock.unlock();
```

</a>

本端本次发送序号取 41，此前本端接收到对端的序号 17。两者的计数方向相反。[构造帧头](../../src/msg/async/ProtocolV2.cc#L687) 时还能看到 tid，回到第 2 章又有尝试号。重发一次操作可能产生新的消息，不能拿消息序号代替请求身份。

**[先判断连接是否保留已发送消息 · ProtocolV2.cc L763–766](../../src/msg/async/ProtocolV2.cc#L763)**

<a href="../../src/msg/async/ProtocolV2.cc#L763">

```cpp
void ProtocolV2::handle_message_ack(uint64_t seq) {
  // 有损策略不保存待确认副本。
  if (connection->policy.lossy) {  // lossy connections don't keep sent messages
    return;
```

</a>

若使用 lossy 策略，该处理在这里就返回。下面只讨论维护 sent 的路径。假设其中还有 40、41、42 三条消息，收到的确认序号为 41。

**换一个条件推演**　设发送序号为 6、7、8，确认到 7。若本轮批量上限至少为 2，可靠路径可以释放队首两项，但第 7 条若恰好携带写请求，应用仍要等对象应答。把确认丢失和写结果丢失分开处理。

对照[从队头移走已确认的前缀](../../src/msg/async/ProtocolV2.cc#L779)，再回到[N1 帧管理](architecture.md#layer-n1)。

**[从队头移走已确认的前缀 · ProtocolV2.cc L779–783](../../src/msg/async/ProtocolV2.cc#L779)**

<a href="../../src/msg/async/ProtocolV2.cc#L779">

```cpp
connection->write_lock.lock();
// 只弹出已覆盖的队首前缀，达到批次上限后余项留待后续处理。
while (!sent.empty() && sent.front()->get_seq() <= seq && i < max_pending) {
  auto& m = pending[i++] = std::move(sent.front());
  sent.pop_front();
```

</a>

本次可以取走 40、41，42 仍留着。循环还受 [一次转移的容量](../../src/msg/async/ProtocolV2.cc#L773) 约束。若一次确认覆盖 200 个仍在队列中的连续序号，这次循环最多取走 128 条，剩下 72 条还在队列里。[更新时间戳](../../src/msg/async/ProtocolV2.cc#L789)还要求实际取走过消息。这里操作的对象是待释放的消息引用。和第 7 章对照，本段没有访问 PG 的提交集合。

## 掉线时为何从尾部拿、往头部放？

**[为重连准备发送队列 · ProtocolV2.cc L262–273](../../src/msg/async/ProtocolV2.cc#L262)**

<a href="../../src/msg/async/ProtocolV2.cc#L262">

```cpp
auto& rq = out_queue[CEPH_MSG_PRIO_HIGHEST];
// 回退已分配的序号，重发时由写路径重新递增。
out_seq -= sent.size();
// 从尾部取出再插到队首，保留原发送顺序并排在新消息前。
for (; !sent.empty(); sent.pop_back()) {
  auto& m = sent.back();
  ldout(cct, 5) << __func__ << " requeueing message m=" << m
                << " seq=" << m->get_seq() << " type=" << m->get_type() << " "
                << *m << dendl;
  // 清掉旧编码，恢复后按届时协商的特性准备载荷。
  m->clear_payload();
  rq.emplace_front(out_queue_entry_t{false, std::move(m)});
```

</a>

假设断线时尚有 41、42。先取 42 放到队首，再取 41 放到队首，顺序又回到 41、42。代码同时回退 out_seq 并清理旧的编码负载。真正重新发送前还需沿 [重连时核对进度](../../src/msg/async/ProtocolV2.cc#L2631) 查哪些消息不必再发。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [为一个方向编号并读取反方向进度](../../src/msg/async/ProtocolV2.cc#L672)
- [先判断连接是否保留已发送消息](../../src/msg/async/ProtocolV2.cc#L763)
- [从队头移走已确认的前缀](../../src/msg/async/ProtocolV2.cc#L779)
- [为重连准备发送队列](../../src/msg/async/ProtocolV2.cc#L262)

</details>

连接状态已经确认到 41，客户端等待的 ledger 仍然超时，两者能同时发生吗？能。对端取得消息后，OSD 还有排队、检查 PG、提交事务和发送应答等步骤。下一章从请求进入 OSD 开始。

**关联阅读**　[02　同一笔写换了目标，迟到的回复还算数吗？](02-objecter.md)　·　[回到 Messenger](architecture.md#role-n)

上一篇 [03 CRUSH 放置与 OSDMap](03-placement.md)　·　[目录](README.md)　·　下一篇 [05 OSD 接入与调度](05-dispatch.md)
