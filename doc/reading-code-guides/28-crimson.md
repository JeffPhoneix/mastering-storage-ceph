# 28　Crimson 的本地事务与远端回复，谁负责完成这笔写？

上一篇 [27 对象类与服务端扩展](27-cls.md)　·　[目录](README.md)　·　下一篇 [29 SeaStore 的事务与回收](29-seastore.md)

[交接依据](architecture.md#arrows)　/　[X Crimson 详图](images/role-X.svg)　/　[X1 事务管理](architecture.md#layer-x1)

[![Ceph 系统定位 · Crimson](images/loc-28.svg)](images/loc-28.svg)

这里跟踪 Crimson 的复制后端。它通过分片内的事务记录、计数和共享 future 等待结果。与经典 OSD 的第七章对照时，分开看两套实现的等待对象。

[![X1 事务管理 · 等待期间 acting 集合是否变化](images/crimson.svg)](images/crimson.svg)

用 Crimson 后端的事务号跟踪等待项。成员集合变化会让旧等待以异常结束，所以看到表被清空时，还要检查完成值是正常结果还是异常。

从[按事务号建立在途记录](../../src/crimson/osd/replicated_backend.cc#L175)进入。关键判断见[用异常结束旧的等待并清表](../../src/crimson/osd/replicated_backend.cc#L345)。两种完成顺序共享同一个计数，参与集合变化还会使等待异常结束。

## 先固定需要等待的参与者

**[按事务号建立在途记录 · replicated_backend.cc L175–181](../../src/crimson/osd/replicated_backend.cc#L175)**

<a href="../../src/crimson/osd/replicated_backend.cc#L175">

```cpp
auto pending_txn =
  // 按 PG 传入的完整成员集合计数，包含走本地存储的主副本。
  pending_trans.try_emplace(
    tid,
    pg_shards.size(),
    osd_op_p.at_version,
    pg.get_last_complete()).first;
```

</a>

假定集合包含本地和两个远端分片，初值为 3。[提交本地事务](../../src/crimson/osd/replicated_backend.cc#L284)时捕获在途记录的弱引用。先假设本地最早结束，计数只会从 3 变成 2。

**[未归零就等待同一个完成信号 · replicated_backend.cc L300–313](../../src/crimson/osd/replicated_backend.cc#L300)**

<a href="../../src/crimson/osd/replicated_backend.cc#L300">

```cpp
pg.scrubber.on_log_update(peers->at_version);
// 若远端都已先回包，本地也可能成为最后一个确认者。
if (--peers->pending == 0) {
  // no peers other than me, replication size is 1
  // 用登记时的版本报告完成，PG 会忽略落后于已提交位置的旧版本。
  pg.complete_write(peers->at_version, peers->last_complete);
  // 唤醒共享此提交的等待者，再换掉已兑现的承诺。
  peers->all_committed.set_value();
  peers->all_committed = {};
  return seastar::now();
}
// wait for all peers to ack (ReplicatedBackend::got_rep_op_reply)
// 还有未确认成员时，由最后一个远端回包唤醒本链。
return peers->all_committed.get_shared_future();
```

</a>

这里假定两条远端回复已经通过 PG 的过滤，例如[来源已下线时的丢弃判断](../../src/crimson/osd/pg.cc#L2568)。进入后端后还要先[按事务号查找](../../src/crimson/osd/replicated_backend.cc#L363)，再核对来源。按每个远端正常回复一次推演，第一次变成 1，第二次变成 0。

**[记录分片落盘进度再判断是否结束 · replicated_backend.cc L373–383](../../src/crimson/osd/replicated_backend.cc#L373)**

<a href="../../src/crimson/osd/replicated_backend.cc#L373">

```cpp
    if (peer.shard == reply.from) {
      // 先保存对方报告的完整落盘位置，再更新 PG 对该成员的记录。
      peer.last_complete_ondisk = reply.get_last_complete_ondisk();
      pg.update_peer_last_complete_ondisk(
	peer.shard, peer.last_complete_ondisk);
      // 最后一个确认若来自远端，由此报告写完成，较晚返回的旧写不能回退 PG 进度。
      if (--peers.pending == 0) {
        pg.complete_write(peers.at_version, peers.last_complete);
        // 兑现共享等待，表项留给完成链统一移除。
        peers.all_committed.set_value();
        peers.all_committed = {};
```

</a>

若两条远端回复先到，本地回调就会触发 complete_write。两条路径都用 at_version 与 last_complete 完成写入，不能把某个固定来源当成最后一位。

**[给不同目标选择是否携带完整事务 · replicated_backend.cc L221–231](../../src/crimson/osd/replicated_backend.cc#L221)**

<a href="../../src/crimson/osd/replicated_backend.cc#L221">

```cpp
    if (pg.should_send_op(pg_shard, hoid) &&
	!(_new_clone && pg.is_missing_on_peer(pg_shard, hoid))) {
      // 复用已编码的载荷，所有成员共享本笔事务号。
      m = new_repop_msg(
	pg_shard, hoid, encoded_txn_p_bl, encoded_txn_d_bl, osd_op_p,
	min_epoch, map_epoch, log_entries, true, tid);
    } else {
      // 无法直接执行时只同步日志，避免在缺少源对象时执行克隆。
      m = new_repop_msg(
	pg_shard, hoid, encoded_txn_p_bl, encoded_txn_d_bl, osd_op_p,
	min_epoch, map_epoch, log_entries, false, tid);
```

</a>

另取一个缺少新克隆的目标。它可以走参数为 false 的分支，仍有日志和事务标识，并在后面[登记到参与列表](../../src/crimson/osd/replicated_backend.cc#L253)。计数归零只说明交给各参与者的这笔工作已经确认。数据补齐还要看回填和恢复任务。

## 等待期间换了参与集合

**[用异常结束旧的等待并清表 · replicated_backend.cc L345–355](../../src/crimson/osd/replicated_backend.cc#L345)**

<a href="../../src/crimson/osd/replicated_backend.cc#L345">

```cpp
void ReplicatedBackend::on_actingset_changed(bool same_primary)
{
  // 把本机是否继续任主传给共享等待者，上层据此处理重排。
  crimson::common::actingset_changed e_actingset_changed{same_primary};
  // 逐笔以异常结束等待，避免继续等已离开的成员。
  for (auto& [tid, pending_txn] : pending_trans) {
    pending_txn.all_committed.set_exception(e_actingset_changed);
  }
  // 清表使旧弱引用失效，并取消针对旧成员的进度通知。
  pending_trans.clear();
  cancel_pct_update();
```

</a>

一旦走到这里，已经拿到共享 future 的等待者会得到集合变化异常。若仍在等本地存储，继续执行前还要经过[可中断的本地回调](../../src/crimson/osd/replicated_backend.cc#L287)。旧回复后来到达时，[查不到对应事务](../../src/crimson/osd/replicated_backend.cc#L365)就直接返回。晚到消息不会在这条分支创建新的等待项。

**换一个条件推演**　令本地和一个同伴已经完成，最后一份应答尚在途中。改变参与集合会终止旧等待，不能把清表解释为成功归零。追踪这条路径要用 Crimson 的事务号和 future。

对照[记录分片落盘进度再判断是否结束](../../src/crimson/osd/replicated_backend.cc#L373)，再回到[X1 事务管理](architecture.md#layer-x1)。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [按事务号建立在途记录](../../src/crimson/osd/replicated_backend.cc#L175)
- [未归零就等待同一个完成信号](../../src/crimson/osd/replicated_backend.cc#L300)
- [记录分片落盘进度再判断是否结束](../../src/crimson/osd/replicated_backend.cc#L373)
- [给不同目标选择是否携带完整事务](../../src/crimson/osd/replicated_backend.cc#L221)
- [用异常结束旧的等待并清表](../../src/crimson/osd/replicated_backend.cc#L345)

</details>

只知道某个远端更新了 last_complete_ondisk，能否断定整笔写已完成？还要看减一后的 pending，另一个分片或本地事务可能仍未完成。

**关联阅读**　[29　SeaStore 已经写完外置数据，为什么事务还要等待日志？](29-seastore.md)　·　[回到 Crimson](architecture.md#role-x)

上一篇 [27 对象类与服务端扩展](27-cls.md)　·　[目录](README.md)　·　下一篇 [29 SeaStore 的事务与回收](29-seastore.md)
