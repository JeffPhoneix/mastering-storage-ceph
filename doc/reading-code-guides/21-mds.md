# 21　为什么元数据操作能在日志安全之前回复？

上一篇 [20 CephFS 客户端和文件条带](20-striper.md)　·　[目录](README.md)　·　下一篇 [22 元数据日志与重放](22-journal.md)

沿客户端收到两次消息的场景读。选取允许提前回复的普通请求，假定未分配新 inode，没有需要排除的同伴日志操作，其他开关也已满足。只讨论 MDS 的元数据变更，不直接套用普通对象写的 ONDISK 语义。

![MDS 请求、缓存与锁](images/mds.svg)

图中从 01「提交元数据变更」读到 06「交回安全确认」。收到提前应答后，沿日志路径追踪剩下的安全确认。

## 哪些对象必须跨过异步边界？

**[为响应所需的 inode 与目录项保留引用 · Server.cc L2425–2432](../../src/mds/Server.cc#L2425)**

<a href="../../src/mds/Server.cc#L2425">

```cpp
mdr->tracei = in;
if (in)
  mdr->pin(in);

mdr->tracedn = dn;
// 只有提供了名字才需在日志等待期间额外固定目录项。
if (dn)
  mdr->pin(dn);
```

</a>

客户端请求先经过 [分派入口](../../src/mds/Server.cc#L3179)。变更涉及的锁由 [Locker](../../src/mds/Locker.cc#L289) 等路径协调。这里 pin 的作用是保留对象以供后续处理，不能把持有引用直接当作已取得修改权限。

**[先尝试早回复，再交出日志 · Server.cc L2435–2440](../../src/mds/Server.cc#L2435)**

<a href="../../src/mds/Server.cc#L2435">

```cpp
early_reply(mdr, in, dn);

// 标记进入提交阶段，实际应用投影由传入的完成回调负责。
mdr->committing = true;
// 将事件交给日志线程后仍需等待 fin 执行实际收尾。
submit_mdlog_entry(le, fin, mdr, __func__);
```

</a>

注意 early_reply 是一次尝试。[开关和禁止标记](../../src/mds/Server.cc#L2621)、[同伴已有日志工作](../../src/mds/Server.cc#L2631)、[本次分配 inode](../../src/mds/Server.cc#L2637) 和 [回放请求](../../src/mds/Server.cc#L2649) 都可能使它提前返回。比如新建文件需要分配 inode，和修改已有目录项走出的时序可能不同。

## 客户端如何分辨两次回复？

**[把临时结果明确标为 unsafe · Server.cc L2655–2657](../../src/mds/Server.cc#L2655)**

<a href="../../src/mds/Server.cc#L2655">

```cpp
auto reply = ceph::make_message<MClientReply>(*req, 0);
// 显式标记尚不安全，后面仍要发送最终提交确认。
reply->set_unsafe();
```

</a>

向下跟到 [发给客户端](../../src/mds/Server.cc#L2684)。完成这一次发包后，MDS 还要登记 did_early_reply，并继续处理日志与锁。只凭返回码 0 不能抹掉这个标志。

**[把尚未安全的请求挂到会话上 · Client.cc L3536–3538](../../src/client/Client.cc#L3536)**

<a href="../../src/client/Client.cc#L3536">

```cpp
if (!is_safe) {
  request->got_unsafe = true;
  session->unsafe_requests.push_back(&request->unsafe_item);
```

</a>

若这时发生会话恢复，[重送尚未安全的请求](../../src/client/Client.cc#L4059) 仍能找到它。等到安全回复到达，再看 [摘除登记并唤醒等待者](../../src/client/Client.cc#L3581)。应用已经收到早期结果和内部请求对象仍然活着，可以同时成立。

## 顺着源码复盘

[为响应所需的 inode 与目录项保留引用](../../src/mds/Server.cc#L2425) → [先尝试早回复，再交出日志](../../src/mds/Server.cc#L2435) → [把临时结果明确标为 unsafe](../../src/mds/Server.cc#L2655) → [把尚未安全的请求挂到会话上](../../src/client/Client.cc#L3536)

如果关闭提前回复，为什么仍能看到 early_reply 调用？调用点不负责所有准入条件，必须进入函数查看它有没有真正构造和发送消息。

上一篇 [20 CephFS 客户端和文件条带](20-striper.md)　·　[目录](README.md)　·　下一篇 [22 元数据日志与重放](22-journal.md)
