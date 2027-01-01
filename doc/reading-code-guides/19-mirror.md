# 19　镜像复制正在处理下一条，上一条已经安全了吗？

上一篇 [18 RBD 锁、快照和克隆](18-exclusive.md)　·　[目录](README.md)　·　下一篇 [20 CephFS 客户端和文件条带](20-striper.md)

[交接依据](architecture.md#arrows)　/　[I rbd-mirror 详图](images/role-I.svg)　/　[I2 回放进度](architecture.md#layer-i2)　｜　相关角色　[librbd](architecture.md#role-b)

[![Ceph 系统定位 · rbd-mirror](images/loc-19.svg)](images/loc-19.svg)

这里选基于日志的 RBD 镜像复制。快照方式的增量同步有另一套进度依据。设两条日志项为 E1、E2，先问何时可以继续取下一条，再问何时可以向远端日志客户端登记 E1 已提交。

[![I2 回放进度 · 上一条的本地提交是否成功](images/mirror.svg)](images/mirror.svg)

同一条日志带着两个回调进入本地回放器。on_ready 允许管线继续，on_commit 才能报告这一条是否提交成功，远端进度依赖后者。

从[将旧实例逐个同目标表比对](../../src/tools/rbd_mirror/PoolReplayer.cc#L742)进入。关键判断见[根据本地提交结果通知远端日志客户端](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1455)。可以接收下一项时，上一项的提交结果可能尚未返回。

## 复制目标改变时，旧实例怎么办？

**[将旧实例逐个同目标表比对 · PoolReplayer.cc L742–748](../../src/tools/rbd_mirror/PoolReplayer.cc#L742)**

<a href="../../src/tools/rbd_mirror/PoolReplayer.cc#L742">

```cpp
for (auto it = m_namespace_replayers.begin();
     it != m_namespace_replayers.end(); ) {
  auto iter = mirroring_namespaces.find(it->first);
  // 空间被移除或远端目标变更时必须退出旧上下文。
  if (iter == mirroring_namespaces.end() ||
      it->second->get_remote_namespace() != iter->second) {
    auto namespace_replayer = it->second;
```

</a>

设本地命名空间仍叫 images，对端从 west 改成 east。只看本地名称会复用指向 west 的旧实例。这里还比较远端名字，发生变化时[发起旧实例关闭](../../src/tools/rbd_mirror/PoolReplayer.cc#L759)。未变化的项才从本轮待建集合移去。同一个本地名因此仍能进入[新实例创建循环](../../src/tools/rbd_mirror/PoolReplayer.cc#L770)。

**[新实例完成初始化后才登记 · PoolReplayer.cc L782–792](../../src/tools/rbd_mirror/PoolReplayer.cc#L782)**

<a href="../../src/tools/rbd_mirror/PoolReplayer.cc#L782">

```cpp
std::lock_guard locker{m_lock};
// 失败对象没有入表，删除后从本轮接管候选中去除。
if (r < 0) {
  derr << "failed to initialize namespace replayer for namespace '"
       << names.first << "': " << cpp_strerror(r) << dendl;
  delete namespace_replayer;
  mirroring_namespaces.erase(names.first);
} else {
  // 成功后才让池级事件和服务登记看到此命名空间。
  m_namespace_replayers[names.first] = namespace_replayer;
  m_service_daemon->add_namespace(m_local_pool_id, names.first);
```

</a>

回调持有 m_lock。调用者[释放锁再等待聚合结果](../../src/tools/rbd_mirror/PoolReplayer.cc#L805)，否则等待线程会挡住完成回调。这里收齐的是命名空间实例的变更结果。下面把视角移到已经运行的单个镜像，观察一条日志的完成条件。

## 同一次调用交出两个回调

**[区分 on_ready 与 on_commit · Replayer.cc L1396–1404](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1396)**

<a href="../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1396">

```cpp
Context *on_ready = create_context_callback<
  Replayer, &Replayer<I>::handle_process_entry_ready>(this);
// 移走原始条目，确保稍后的提交回调对应正确的远端编号。
Context *on_commit = new C_ReplayCommitted(this, std::move(m_replay_entry),
                                           m_replay_bytes,
                                           m_replay_start_time);

// 本地接口消费已解码事件，后续由两个回调分别推进。
m_local_journal_replay->process(m_event_entry, on_ready, on_commit);
```

</a>

原日志项移给 C_ReplayCommitted，它还保留字节数和起始时间。ready 回调只需要回到重放器。两者持有的内容已经提示了它们要做的工作不同。

**[更新处理状态并继续推进 · Replayer.cc L1432–1443](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1432)**

<a href="../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1432">

```cpp
m_replay_status_formatter->handle_entry_processed(m_replay_bytes);

// 仅名称等标识变化时额外通知，避免每条都触发状态更新。
if (update_status) {
  unregister_perf_counters();
  register_perf_counters();
  notify_status_updated();
}

// attempt to process the next event
// 复用已持有的状态锁取下一条，无需等待本条提交。
handle_replay_ready(locker);
```

</a>

这里可以更新已处理字节数，必要时重新登记状态，然后再次进入 handle_replay_ready。就算可以开始 E2，也不应凭处理计数宣布 E1 已经持久完成。

## 提交失败时，哪一步不会发生？

**[根据本地提交结果通知远端日志客户端 · Replayer.cc L1455–1461](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1455)**

<a href="../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1455">

```cpp
if (r < 0) {
  derr << "failed to commit journal event: " << cpp_strerror(r) << dendl;
  handle_replay_complete(r, "failed to commit journal event");
} else {
  ceph_assert(m_state_builder->remote_journaler != nullptr);
  // 日志层按提交编号合并连续完成的条目，保存位置还需后续刷新。
  m_state_builder->remote_journaler->committed(replay_entry);
```

</a>

若 E1 提交结果为负，进入重放结束处理。只有成功分支调用 committed(replay_entry)。这里完成了向远端日志客户端的交接，不能仅凭这个调用断言远端设备已经刷新进度记录。

**换一个条件推演**　把 on_ready 提前到本地提交之前，让后者失败。此时允许推进流水线的通知已经发出，但远端不能据此释放旧进度。快照回放另有最终进度写入。

对照[区分 on_ready 与 on_commit](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1396)，再回到[I2 回放进度](architecture.md#layer-i2)。

**[在工作队列上继续调度刷新 · Replayer.cc L1474–1479](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1474)**

<a href="../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1474">

```cpp
auto ctx = new LambdaContext(
  [this, replay_bytes, latency](int r) {
    // 持状态锁检查是否还能安排进度刷新。
    std::unique_lock locker{m_lock};
    // 多条完成可共用一次定时刷新，停止态不会新建任务。
    schedule_flush_local_replay_task();
```

</a>

对照 [结束事件跟踪](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1488) 和 [把这份工作真正排队](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1491)。代码中的匿名函数体先写出来，却要到排队后才有机会运行。逐行阅读时，记得把它放回实际执行顺序。

## 快照回放用什么表示完成？

**[最终进度写失败时终止回放 · Replayer.cc L1554–1562](../../src/tools/rbd_mirror/image_replayer/snapshot/Replayer.cc#L1554)**

<a href="../../src/tools/rbd_mirror/image_replayer/snapshot/Replayer.cc#L1554">

```cpp
if (r < 0) {
  derr << "failed to update local snapshot progress: " << cpp_strerror(r)
       << dendl;
  // 最终完成标记未确认时不能通知成功或解除远端起点依赖。
  if (complete) {
    // only fail if this was the final update
    handle_replay_complete(r, "failed to update local snapshot progress");
    return;
  }
```

</a>

换成基于快照的复制，这里看的是本地非主快照的进度。若只是中间更新失败，下面会[释放正在写进度的标志](../../src/tools/rbd_mirror/image_replayer/snapshot/Replayer.cc#L1573)并返回。若 complete 已置位，错误则提前结束回放，只有最终更新成功才往下[通知镜像更新](../../src/tools/rbd_mirror/image_replayer/snapshot/Replayer.cc#L1578)。不要把日志回放的 on_ready 搬到这条路径上。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [将旧实例逐个同目标表比对](../../src/tools/rbd_mirror/PoolReplayer.cc#L742)
- [新实例完成初始化后才登记](../../src/tools/rbd_mirror/PoolReplayer.cc#L782)
- [区分 on_ready 与 on_commit](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1396)
- [更新处理状态并继续推进](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1432)
- [根据本地提交结果通知远端日志客户端](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1455)
- [在工作队列上继续调度刷新](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1474)
- [最终进度写失败时终止回放](../../src/tools/rbd_mirror/image_replayer/snapshot/Replayer.cc#L1554)

</details>

处理量持续增加，是否足以证明复制点同样前进？查同一条目的 commit_tid、提交回调结果与后续刷新。单独看到 ready 只能说明流水线能够继续。

**关联阅读**　[18　镜像锁已经拿到，为什么管理操作仍要等待？](18-exclusive.md)　·　[回到 rbd-mirror](architecture.md#role-i)

上一篇 [18 RBD 锁、快照和克隆](18-exclusive.md)　·　[目录](README.md)　·　下一篇 [20 CephFS 客户端和文件条带](20-striper.md)
