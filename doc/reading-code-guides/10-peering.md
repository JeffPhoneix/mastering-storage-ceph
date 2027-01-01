# 10　重新选主后，哪份 PG 历史可以用来恢复？

上一篇 [09 BlueFS、键值存储和空间分配](09-bluefs.md)　·　[目录](README.md)　·　下一篇 [11 回填、快照清理与巡检](11-backfill.md)

[交接依据](architecture.md#arrows)　/　[O 经典 OSD 详图](images/role-O.svg)　/　[O4 恢复维护](architecture.md#layer-o4)　｜　相关角色　[MON](architecture.md#role-m)

[![Ceph 系统定位 · 经典 OSD](images/loc-10.svg)](images/loc-10.svg)

回到第 3 章的目标变化。假设 A 暂时离开，B 接手协调。B 需要判断哪些旧写应当保留，哪些对象仍缺数据。只按各自报告的最大更新版本排序，会丢失一个重要条件，这份历史是否有资格参加比较。

[![O4 恢复维护 · 本地 last_update 能否接上日志尾](images/peering.svg)](images/peering.svg)

日志能否接上取决于远端还保留着哪一段历史。先比较本地末版本和远端日志尾，再看后续如何补齐对象，不能只选末版本最大的同伴。

从[先求历史与更新下界](../../src/osd/PeeringState.cc#L2022)进入。关键判断见[发现本地更新与对端日志之间有缺口](../../src/osd/PeeringState.cc#L10113)。先筛资格，再选来源。拿到日志还要验证两端的历史有无重叠。

## 候选怎么进场？

**[先求历史与更新下界 · PeeringState.cc L2022–2030](../../src/osd/PeeringState.cc#L2022)**

<a href="../../src/osd/PeeringState.cc#L2022">

```cpp
  calculate_maxles_and_minlua( infos,
			       max_last_epoch_started,
			       min_last_update_acceptable,
			       exclude_nonprimary_shards,
			       history_les_bound);

  // 无法为最近启动代次找到更新下界时返回空迭代器。
  if (min_last_update_acceptable == eversion_t::max())
    return infos.end();
```

</a>

假定计算结果允许继续。把版本和最后一次启动的 epoch 分栏。一个候选更新版本很高，却可能没有参加最近一次有效启动。另一个候选可能正在回填，只有部分历史。

**[排除历史过旧或不完整的项 · PeeringState.cc L2044–2052](../../src/osd/PeeringState.cc#L2044)**

<a href="../../src/osd/PeeringState.cc#L2044">

```cpp
if (p->second.last_update < min_last_update_acceptable)
  continue;
// Disqualify anyone with a too old last_epoch_started
if (p->second.last_epoch_started < max_last_epoch_started)
  continue;
// Disqualify anyone who is incomplete (not fully backfilled)
// 无法提供完整历史基准的分片不得当选。
if (p->second.is_incomplete())
  continue;
```

</a>

让 X 的 last_update 比 Y 大，但 X 的 last_epoch_started 早于所需界限，Y 则通过门槛。X 在这里就退出本轮比较。即使都过关，后面还有[需要回滚时的比较方向](../../src/osd/PeeringState.cc#L2065)，不能无条件把最大版本当作最终答案。

## 为什么用同一组信息选两次？

**[区分权威候选与日志来源 · PeeringState.cc L3262–3265](../../src/osd/PeeringState.cc#L3262)**

<a href="../../src/osd/PeeringState.cc#L3262">

```cpp
  auto auth_log_shard = find_best_info(all_info, restrict_to_up_acting,
				       true, history_les_bound);
  auto get_log_shard = find_best_info(all_info, restrict_to_up_acting,
				    false, history_les_bound);
```

</a>

注意第三个实参。第一遍启用[非主分片资格过滤](../../src/osd/PeeringState.cc#L2055)，第二遍放开这个过滤。两个结果可以指向同一个分片，但含义不同。任何一边都没有候选时，[失败分支](../../src/osd/PeeringState.cc#L3267) 还要根据 up 与 acting 的差异决定是否请求撤下临时映射。

**[是否需要改变本轮取日志的来源 · PeeringState.cc L3284–3286](../../src/osd/PeeringState.cc#L3284)**

<a href="../../src/osd/PeeringState.cc#L3284">

```cpp
if ((repeat_getlog != nullptr) &&
    (info.last_update < auth_log_shard->second.last_update) &&
    pool.info.is_nonprimary_shard(get_log_shard->first.shard)) {
```

</a>

若调用者允许记录重选、本地落后于权威候选，且初选的日志来源属于非主分片，[本轮先改选权威候选](../../src/osd/PeeringState.cc#L3297)，同时置位 repeat_getlog。这样就能分别理解本轮向谁取、后面是否还需再选。三个前提缺一时不能照搬这条路线。

## 取到日志就能立即拼起来吗？

**[发现本地更新与对端日志之间有缺口 · PeeringState.cc L10113–10118](../../src/osd/PeeringState.cc#L10113)**

<a href="../../src/osd/PeeringState.cc#L10113">

```cpp
if (ps->info.last_update < best.log_tail) {
  psdout(10) << " not contiguous with osd." << auth_log_shard << ", down" << dendl;
  // 日志不重叠时重复查询也无法填补缺口，终止本次两轮选择。
  repeat_getlog = false;
  post_event(IsIncomplete());
  return;
```

</a>

假定本地更新到同一轮的第 30 项，对端日志下界已经到第 35 项。这里会投递 IsIncomplete 事件并返回。若刚好相等，严格小于的条件就不成立，后面仍要检查其他条件。

**换一个条件推演**　固定相同 epoch 和其他筛选条件。较新的远端末版本不能填补更早已经裁掉的历史。把本地推进到尾部仅解除这个障碍，缺失对象仍要靠后续恢复补齐。

对照[区分权威候选与日志来源](../../src/osd/PeeringState.cc#L3262)，再回到[O4 恢复维护](architecture.md#layer-o4)。

**[核对本地历史与送来历史的范围 · PGLog.cc L508–511](../../src/osd/PGLog.cc#L508)**

<a href="../../src/osd/PGLog.cc#L508">

```cpp
ceph_assert(!log.null() || olog.tail == eversion_t());
// The logs must overlap.
// 任一端的头都不能早于另一端的尾，头尾相等即可衔接，无需共有实体条目。
ceph_assert(log.head >= olog.tail && olog.head >= log.tail);
```

</a>

把两个区间写成各自的 tail 和 head。若本地 head 比对端 tail 更早，缺口不能靠简单追加来越过。这里是调用方应满足的断言，不能把它当作自动请求缺失片段的实现。向上追 [状态机移交](../../src/osd/PeeringState.cc#L4153)，向下追缺失记录的变化。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [先求历史与更新下界](../../src/osd/PeeringState.cc#L2022)
- [排除历史过旧或不完整的项](../../src/osd/PeeringState.cc#L2044)
- [区分权威候选与日志来源](../../src/osd/PeeringState.cc#L3262)
- [是否需要改变本轮取日志的来源](../../src/osd/PeeringState.cc#L3284)
- [发现本地更新与对端日志之间有缺口](../../src/osd/PeeringState.cc#L10113)
- [核对本地历史与送来历史的范围](../../src/osd/PGLog.cc#L508)

</details>

一个分片已经被选作日志来源，是否代表它持有所有对象的最新正文？不能从这个选择推出结论。日志描述版本要求，真正让各分片补齐还要有恢复和回填流程。

**关联阅读**　[11　回填扫描已经走到末尾，为什么还不能宣布完成？](11-backfill.md)　·　[回到 经典 OSD](architecture.md#role-o)

上一篇 [09 BlueFS、键值存储和空间分配](09-bluefs.md)　·　[目录](README.md)　·　下一篇 [11 回填、快照清理与巡检](11-backfill.md)
