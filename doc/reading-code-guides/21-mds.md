# 21　为什么元数据操作能在日志安全之前回复？

上一篇 [20 CephFS 客户端和文件条带](20-striper.md)　·　[目录](README.md)　·　下一篇 [22 元数据日志与重放](22-journal.md)

[交接依据](architecture.md#arrows)　/　[F CephFS 客户端 详图](images/role-F.svg)　/　[F1 文件请求](architecture.md#layer-f1)　｜　相关角色　[MDS](architecture.md#role-d)

[![Ceph 系统定位 · CephFS 客户端](images/loc-21.svg)](images/loc-21.svg)

沿客户端收到两次消息的场景读。选取允许提前回复的普通请求，假定未分配新 inode，没有需要排除的同伴日志操作，其他开关也已满足。只讨论 MDS 的元数据变更，不直接套用普通对象写的 ONDISK 语义。

[![F1 文件请求 · 这条回复是否标成安全](images/mds.svg)](images/mds.svg)

先排除重复的早回复。首次 unsafe 回复到达后，调用者可能已经得到结果，客户端仍要保留会话里的未安全请求，以便后续同步或恢复。

从[为响应所需的 inode 与目录项保留引用](../../src/mds/Server.cc#L2425)进入。关键判断见[把尚未安全的请求挂到会话上](../../src/client/Client.cc#L3538)。收到提前应答后，沿日志路径追踪剩下的安全确认。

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

注意 early_reply 是一次尝试。[开关和禁止标记](../../src/mds/Server.cc#L2621)、[同伴已有日志工作](../../src/mds/Server.cc#L2631)、[本次直接从 InoTable 分配编号](../../src/mds/Server.cc#L2637) 和 [回放请求](../../src/mds/Server.cc#L2649) 都可能使它提前返回。比如新建文件需要分配 inode，和修改已有目录项走出的时序可能不同。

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

**[把尚未安全的请求挂到会话上 · Client.cc L3538–3540](../../src/client/Client.cc#L3538)**

<a href="../../src/client/Client.cc#L3538">

```cpp
if (!is_safe) {
  request->got_unsafe = true;
  session->unsafe_requests.push_back(&request->unsafe_item);
```

</a>

若这时发生会话恢复，[重送尚未安全的请求](../../src/client/Client.cc#L4061) 仍能找到它。等到安全回复到达，再看 [摘除登记并唤醒等待者](../../src/client/Client.cc#L3583)。应用已经收到早期结果和内部请求对象仍然活着，可以同时成立。

**换一个条件推演**　在早回复之后、日志安全之前断开连接。客户端还保存 unsafe 请求，服务端也仍有日志责任。把早回复关闭重新读同一调用点，区分调用 early_reply 和实际发出早回复。

对照[把临时结果明确标为 unsafe](../../src/mds/Server.cc#L2655)，再回到[F1 文件请求](architecture.md#layer-f1)。

**[预分配号码由会话交出 · Server.cc L4200–4204](../../src/mds/Server.cc#L4200)**

<a href="../../src/mds/Server.cc#L4200">

```cpp
do {
  // 优先尝试会话可用范围，按需取客户端指定的号码。
  if (allow_prealloc_inos && (mdr->used_prealloc_ino = _inode->ino = mdr->session->take_ino(_useino))) {
    // 即使号码来自预分配集合，恢复期间也可能发现它已被占用。
    if (mdcache->test_and_clear_taken_inos(_inode->ino)) {
```

</a>

新建文件并不总是使 alloc_ino 非零。会话里还有预分配号码时，代码先写 used_prealloc_ino。需要[再向 InoTable 申请](../../src/mds/Server.cc#L4228)才会写 alloc_ino。前者不会单凭这个条件挡住早回复，但仍要经过其余检查。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [为响应所需的 inode 与目录项保留引用](../../src/mds/Server.cc#L2425)
- [先尝试早回复，再交出日志](../../src/mds/Server.cc#L2435)
- [把临时结果明确标为 unsafe](../../src/mds/Server.cc#L2655)
- [把尚未安全的请求挂到会话上](../../src/client/Client.cc#L3538)
- [预分配号码由会话交出](../../src/mds/Server.cc#L4200)

</details>

如果关闭提前回复，为什么仍能看到 early_reply 调用？调用点不负责所有准入条件，必须进入函数查看它有没有真正构造和发送消息。

**关联阅读**　[22　MDS 日志写指针前进了，等待者可以被唤醒吗？](22-journal.md)　·　[回到 CephFS 客户端](architecture.md#role-f)

上一篇 [20 CephFS 客户端和文件条带](20-striper.md)　·　[目录](README.md)　·　下一篇 [22 元数据日志与重放](22-journal.md)
