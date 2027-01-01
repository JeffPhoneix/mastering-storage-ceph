# 11　回填扫描已经走到末尾，为什么还不能宣布完成？

上一篇 [10 Peering、日志与恢复](10-peering.md)　·　[目录](README.md)　·　下一篇 [12 纠删码读写和修复](12-erasure.md)

[交接依据](architecture.md#arrows)　/　[O 经典 OSD 详图](images/role-O.svg)　/　[O4 恢复维护](architecture.md#layer-o4)

[![Ceph 系统定位 · 经典 OSD](images/loc-11.svg)](images/loc-11.svg)

为方便演算，把三个按对象排序规则有序的键简记为 K1、K2、K3，假设工作已经发到 K3，K2 仍然在途。这里的排序是 hobject_t 的顺序，不应直接用用户可见的名字做字典序比较。

[![O4 恢复维护 · 还有待结算的回填更新吗](images/backfill.svg)](images/backfill.svg)

扫描游标已经到末尾时，继续检查待更新项和在途集合。前者决定是否进入收尾分支，后者在分支内用断言核实。

从[以每个目标自己的位置建立扫描区间](../../src/osd/PrimaryLogPG.cc#L16724)进入。关键判断见[区分已扫到末尾与可以宣告结束](../../src/osd/PrimaryLogPG.cc#L17044)。比较已扫描、在途和已确认三个边界，观察最早未完成的对象。

## 从哪个位置开始下一轮？

**[以每个目标自己的位置建立扫描区间 · PrimaryLogPG.cc L16724–16732](../../src/osd/PrimaryLogPG.cc#L16724)**

<a href="../../src/osd/PrimaryLogPG.cc#L16724">

```cpp
    for (set<pg_shard_t>::const_iterator i = get_backfill_targets().begin();
	 i != get_backfill_targets().end();
	 ++i) {
      peer_backfill_info[*i].reset(
	recovery_state.get_peer_info(*i).last_backfill);
    }
    backfill_info.reset(last_backfill_started);

    backfills_in_flight.clear();
```

</a>

新一轮开始时，目标分片分别使用自己的 last_backfill。本地以 last_backfill_started 初始化。继续看[刷新本地范围](../../src/osd/PrimaryLogPG.cc#L16748)，范围起点和已经对外确认的完成位置可以不一样。某个目标已经走得较远，不意味着其他目标也走到了那里。

## 为何 K3 先完成也得等 K2？

**[以最早的在途对象限制前进范围 · PrimaryLogPG.cc L17019–17028](../../src/osd/PrimaryLogPG.cc#L17019)**

<a href="../../src/osd/PrimaryLogPG.cc#L17019">

```cpp
  hobject_t next_backfill_to_complete = backfills_in_flight.empty() ?
    backfill_pos : *(backfills_in_flight.begin());
  hobject_t new_last_backfill = recovery_state.earliest_backfill();
  dout(10) << "starting new_last_backfill at " << new_last_backfill << dendl;
  // 只合并该边界以前已完成对象的统计，再推进回填水位。
  for (map<hobject_t, pg_stat_t>::iterator i =
	 pending_backfill_updates.begin();
       i != pending_backfill_updates.end() &&
	 i->first < next_backfill_to_complete;
       pending_backfill_updates.erase(i++)) {
```

</a>

有在途对象时取集合的首项，否则使用 backfill_pos。本例假设只有 K2 在途。注意循环里严格的小于号。K1 的待结算统计可以被取出，K2 和 K3 暂时不能随这一轮推进。

**[结算对象统计再前移游标 · PrimaryLogPG.cc L17034–17037](../../src/osd/PrimaryLogPG.cc#L17034)**

<a href="../../src/osd/PrimaryLogPG.cc#L17034">

```cpp
recovery_state.update_complete_backfill_object_stats(
  i->first,
  i->second);
new_last_backfill = i->first;
```

</a>

此处把统计更新与游标更新放在同一轮迭代里。若越过 K2，就可能把缺失的对象留在已宣告完成的区域。等 K2 也完成，还要检查是否仍有积压项以及扫描边界是否已经达到最大值。

## 最后一个通知是什么？

**[区分已扫到末尾与可以宣告结束 · PrimaryLogPG.cc L17044–17047](../../src/osd/PrimaryLogPG.cc#L17044)**

<a href="../../src/osd/PrimaryLogPG.cc#L17044">

```cpp
if (pending_backfill_updates.empty() &&
    backfill_pos.is_max()) {
  ceph_assert(backfills_in_flight.empty());
  new_last_backfill = backfill_pos;
```

</a>

逐目标检查进度是否向前。推进到末尾才会构造 [FINISH 消息](../../src/osd/PrimaryLogPG.cc#L17068)，中途采用 [PROGRESS](../../src/osd/PrimaryLogPG.cc#L17076)。继续沿 [接收端生成确认](../../src/osd/PrimaryLogPG.cc#L5621) 和 [主端接收确认](../../src/osd/PrimaryLogPG.cc#L5654) 看最后一跳。

**换一个条件推演**　假设对象 x 先发后回，y 后发先回。即便扫描器已到末尾，最早在途的 x 仍约束完成边界。先结算统计，再判断能否对目标宣布结束。

对照[以最早的在途对象限制前进范围](../../src/osd/PrimaryLogPG.cc#L17019)，再回到[O4 恢复维护](architecture.md#layer-o4)。

## 对照巡检的完成条件

**[收齐巡检图后仍然要检查抢占 · scrub_machine.cc L796–807](../../src/osd/scrubber/scrub_machine.cc#L796)**

<a href="../../src/osd/scrubber/scrub_machine.cc#L796">

```cpp
if (scrbr->get_preemptor().disable_and_test()) {  // a test&set


  dout(10) << "WaitReplicas::react(const GotReplicas&) PREEMPTED!" << dendl;
  // 发生过抢占时跳过比图，保留原起点重新调度。
  return transit<PendingTimer>();

} else {
  // 经典后端比较各图、处理快照映射修正、推进起点并唤醒等待写入。
  scrbr->maps_compare_n_cleanup();
  // 范围已经推进，仍须等本块的摘要修改收尾。
  return transit<WaitDigestUpdate>();
```

</a>

回填用有序进度确认完成范围。巡检则在[所有图已经就绪](../../src/osd/scrubber/scrub_machine.cc#L788)之后，封闭本轮抢占窗口并检查结果。若本段已经被抢占，转入 PendingTimer，未被抢占才会比较各图并等摘要更新。即使收到最后一份图，也不能直接推导修复已经完成。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [以每个目标自己的位置建立扫描区间](../../src/osd/PrimaryLogPG.cc#L16724)
- [以最早的在途对象限制前进范围](../../src/osd/PrimaryLogPG.cc#L17019)
- [结算对象统计再前移游标](../../src/osd/PrimaryLogPG.cc#L17034)
- [区分已扫到末尾与可以宣告结束](../../src/osd/PrimaryLogPG.cc#L17044)
- [收齐巡检图后仍然要检查抢占](../../src/osd/scrubber/scrub_machine.cc#L796)

</details>

如果 K2 一直没有完成，能否据 K3 的成功更新最后完成位置为 K3？不能。要先核对在途集合和等待结算的有序前缀。巡检发现不一致与把缺失内容补齐也是两件不同的事。

**关联阅读**　[10　重新选主后，哪份 PG 历史可以用来恢复？](10-peering.md)　·　[回到 经典 OSD](architecture.md#role-o)

上一篇 [10 Peering、日志与恢复](10-peering.md)　·　[目录](README.md)　·　下一篇 [12 纠删码读写和修复](12-erasure.md)
