# 13　三台 Monitor 在线，收到几份接受消息才会提交？

上一篇 [12 纠删码读写和修复](12-erasure.md)　·　[目录](README.md)　·　下一篇 [14 集群映射变更与订阅](14-epochs.md)

[交接依据](architecture.md#arrows)　/　[M MON 详图](images/role-M.svg)　/　[M2 一致性](architecture.md#layer-m2)

[![Ceph 系统定位 · MON](images/loc-13.svg)](images/loc-13.svg)

假设有三个 Monitor，A、B、C 都属于当前 quorum，A 为主。区分三个问题。选举结束需要多少支持者？当前提议在代码中等谁？本地提交又在哪里结束？它们和三个对象副本的等待集合毫无共享关系。

[![M2 一致性 · accepted 与本轮成员集合相等吗](images/quorum.svg)](images/quorum.svg)

先固定本轮已经建立的 quorum，再比较接受提议的成员集合。这里检查集合相等，不能把选举阶段的多数门槛直接搬过来。

从[检查参选状态和支持票](../../src/mon/ElectionLogic.cc#L240)进入。关键判断见[以当前 quorum 的成员集合为准](../../src/mon/Paxos.cc#L970)。先固定参与者，再跟踪同一轮提议怎样进入本地提交。

## 选举期结束看的是什么？

**[检查参选状态和支持票 · ElectionLogic.cc L240–244](../../src/mon/ElectionLogic.cc#L240)**

<a href="../../src/mon/ElectionLogic.cc#L240">

```cpp
if (electing_me &&
    acked_me.size() > (elector->paxos_size() / 2)) {
  // i win
  // 未获全票的候选者到此时才按多数宣告获胜。
  declare_victory();
```

</a>

假设 paxos_size 为 3，这里整数除法得到 1，支持者数量至少是 2。能按这个判断宣布胜选，不表示接下来每次更新都直接数到 2 就调用提交。

**[开始本轮时先记入自己 · Paxos.cc L757–760](../../src/mon/Paxos.cc#L757)**

<a href="../../src/mon/Paxos.cc#L757">

```cpp
accepted.clear();
accepted.insert(mon.rank);
// 留存编码事务，后续提交和广播都使用同一份内容。
new_value = v;
```

</a>

沿正常的多成员提议分支阅读。A 已在 accepted，收到 B 的回复以后集合有两个成员。接下来要读真正的条件表达式。

## 为什么不能只看日志里的 majority？

**[以当前 quorum 的成员集合为准 · Paxos.cc L970–975](../../src/mon/Paxos.cc#L970)**

<a href="../../src/mon/Paxos.cc#L970">

```cpp
if (accepted == mon.get_quorum()) {
  // yay, commit!
  dout(10) << " got majority, committing, done with update" << dendl;
  op->mark_paxos_event("commit_start");
  // 此处仅开始本地提交，服务状态要等写入回调再刷新。
  commit_start();
```

</a>

若 quorum 仍是 {A,B,C}，{A,B} 尚未满足相等。若当前 quorum 本来就是 {A,B}，相同的两位参与者便能满足此处的判断。先核对 [提议号](../../src/mon/Paxos.cc#L937) 与 [过旧轮次](../../src/mon/Paxos.cc#L944)，然后再看 [登记来源](../../src/mon/Paxos.cc#L959)。重复应答也不能替另一个成员补票。

**换一个条件推演**　把成员集合改成只有 A、B，再给同样的两份接受。结果随本轮集合而变。选举的过半门槛和已建立成员后的提议条件分别读，开始提交后还要等本地完成。

对照[检查参选状态和支持票](../../src/mon/ElectionLogic.cc#L240)，再回到[M2 一致性](architecture.md#layer-m2)。

## 调用 commit_start 时，版本已经前进了吗？

**[将下一版本和变更装入事务 · Paxos.cc L1038–1043](../../src/mon/Paxos.cc#L1038)**

<a href="../../src/mon/Paxos.cc#L1038">

```cpp
t->put(get_name(), "last_committed", last_committed + 1);

// decode the value and apply its transaction to the store.
// this value can now be read from last_committed.
// 服务键与提交上界原子更新，避免重启后只看到其中一方。
decode_append_transaction(t, new_value);
```

</a>

假设内存里的 last_committed 是 90。事务里准备写 91，随后[把事务和回调一起排队](../../src/mon/Paxos.cc#L1058)。此时不能据事务内容认为本地提交已经回报完成。

**[完成回调推进本地版本 · Paxos.cc L1094–1098](../../src/mon/Paxos.cc#L1094)**

<a href="../../src/mon/Paxos.cc#L1094">

```cpp
lease_expire = {};  // cancel lease

// 到此才推进内存版本，服务可用提交时刻计算下一次提议延迟。
last_committed++;
last_commit_time = ceph_clock_now();
```

</a>

再看 [向其他成员传递已提交内容](../../src/mon/Paxos.cc#L1119) 和 [刷新后结束本轮](../../src/mon/Paxos.cc#L1145)。这里用 90 和 91 表示本例的 Paxos 版本。第 14 章讨论各业务服务自己的映射版本，数字不要求一一对应。

**[先检查本轮更新状态和回复来源 · Paxos.cc L955–959](../../src/mon/Paxos.cc#L955)**

<a href="../../src/mon/Paxos.cc#L955">

```cpp
ceph_assert(is_updating() || is_updating_previous());
// 重复接受会触发断言，这里没有静默忽略重复消息。
ceph_assert(accepted.count(from) == 0);
// 记录该成员已经完成候选写入。
accepted.insert(from);
```

</a>

不能把 accepted 理解成可以随便重复插入的集合。较早的[提议号检查](../../src/mon/Paxos.cc#L937)和旧轮次检查各有返回路径。通过这些检查后，如果同一来源已经登记过，这里会触发断言。收到 ACCEPT 也不等于这个值已经完成本轮提交。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [检查参选状态和支持票](../../src/mon/ElectionLogic.cc#L240)
- [开始本轮时先记入自己](../../src/mon/Paxos.cc#L757)
- [以当前 quorum 的成员集合为准](../../src/mon/Paxos.cc#L970)
- [将下一版本和变更装入事务](../../src/mon/Paxos.cc#L1038)
- [完成回调推进本地版本](../../src/mon/Paxos.cc#L1094)
- [先检查本轮更新状态和回复来源](../../src/mon/Paxos.cc#L955)

</details>

三个 Monitor 的配置里暂时失去一位，是否一定无法更新？不能从配置数直接得出答案。要查选举结果、实际 quorum、当前提议和本地事务的阶段。

**关联阅读**　[14　集群已发布新图，客户端为什么还按旧图发包？](14-epochs.md)　·　[回到 MON](architecture.md#role-m)

上一篇 [12 纠删码读写和修复](12-erasure.md)　·　[目录](README.md)　·　下一篇 [14 集群映射变更与订阅](14-epochs.md)
