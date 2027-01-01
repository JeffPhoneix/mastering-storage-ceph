# 22　MDS 日志写指针前进了，等待者可以被唤醒吗？

上一篇 [21 MDS 请求、缓存与锁](21-mds.md)　·　[目录](README.md)　·　下一篇 [23 目录迁移、快照和隔离](23-migration.md)

[交接依据](architecture.md#arrows)　/　[D MDS 详图](images/role-D.svg)　/　[D2 事件日志](architecture.md#layer-d2)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · MDS](images/loc-22.svg)](images/loc-22.svg)

把一条元数据事件记为 E，其后紧跟一个要求等到安全位置的操作 W。要读懂 E 和 W 的先后关系，先分清事件序号、编码后占据的字节区间、已经得到刷出通知的位置。

[![D2 事件日志 · 调用者是否传入 onsafe](images/journal.svg)](images/journal.svg)

事件追加之后，写位置只标识要等到哪里。调用方若提供 onsafe，Journaler 才会为它保留等待项。回调仍需等安全位置推进。

从[在提交保护范围内分配事件序号](../../src/mds/MDLog.cc#L483)进入。关键判断见[以写位置为键登记等待者](../../src/osdc/Journaler.cc#L1005)。先找到登记的等待位置，再检查刷新结果由谁转交。

## 事件在哪一步取得字节地址？

**[在提交保护范围内分配事件序号 · MDLog.cc L483–490](../../src/mds/MDLog.cc#L483)**

<a href="../../src/mds/MDLog.cc#L483">

```cpp
ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));
// 重放和封口后都不能混入新的在线事件。
ceph_assert(!mds->is_any_replay());
ceph_assert(!mds_is_shutting_down);

// 普通事件也占一个序号，所以相邻段号无需连续。
event_seq++;
```

</a>

这里检查调用环境和两把锁。event_seq 先前进，遇到 [日志段边界](../../src/mds/MDLog.cc#L493) 还要开始新段。序号用于标识事件，不能乘以一个固定长度来推算字节位置。

**[编码后取得当前追加位置 · MDLog.cc L789–799](../../src/mds/MDLog.cc#L789)**

<a href="../../src/mds/MDLog.cc#L789">

```cpp
      bufferlist bl;
      // 使用出队时复制的特性掩码生成带类型头的载荷。
      le->encode_with_header(bl, features);

      // 追加前的写尾就是本事件起点。
      uint64_t write_pos = journaler->get_write_pos();

      // 记录起始偏移，边界事件还要替换段的占位起点。
      le->set_start_off(write_pos);
      if (dynamic_cast<SegmentBoundary*>(le)) {
	ls->offset = write_pos;
```

</a>

假设起点是 8192。新的结束位置取决于 Journaler 的实际追加结果。[把末端写回日志段](../../src/mds/MDLog.cc#L812) 后，还会给完成处理记录写入位置并[登记刷新等待](../../src/mds/MDLog.cc#L829)。已经分配字节范围不代表等待者此刻可以返回。

## W 到达时，E 还在队列里怎么办？

**[让等待动作排在已有事件后面 · MDLog.cc L873–881](../../src/mds/MDLog.cc#L873)**

<a href="../../src/mds/MDLog.cc#L873">

```cpp
bool no_pending = true;
// 段键仍在也可能表示最后一个事件正处于锁外追加阶段。
if (!pending_events.empty()) {
  // 将等待项放到最后一段尾部，待消费者处理时再确定目标位置。
  pending_events.rbegin()->second.push_back(PendingEvent(NULL, c));
  no_pending = false;
  // 唤醒消费者处理新增的等待项。
  submit_cond.notify_all();
}
```

</a>

如果 W 只去询问 Journaler 当前写指针，此刻可能根本看不到 E。把空事件连同回调放在队尾，提交线程处理到它时才能[取得此刻的写位置](../../src/mds/MDLog.cc#L846)。若本来就没有积压且提供了回调，则直接 [等待 Journaler 刷出](../../src/mds/MDLog.cc#L887)。

**[刷新请求同样可以经队列交接 · MDLog.cc L901–913](../../src/mds/MDLog.cc#L901)**

<a href="../../src/mds/MDLog.cc#L901">

```cpp
if (!pending_events.empty()) {
  pending_events.rbegin()->second.push_back(PendingEvent(NULL, NULL, true));
  // 已由消费者负责刷写，调用线程无需提前刷旧写尾。
  do_flush = false;
  submit_cond.notify_all();
}

// 先释放提交锁，再调用内部会自行加锁的日志流接口。
submit_mutex.unlock();

// 没有待提交项且存在刷写需求时由当前线程发起。
if (do_flush)
  journaler->flush();
```

</a>

比较两个 PendingEvent 的参数。一个携带需要唤醒的人，另一个携带需要执行的刷新动作。它们都没有普通日志事件体，却不能随手丢弃。恢复过程则从 [重放线程](../../src/mds/MDLog.cc#L1935) 和可读状态重新开始，不能使用上一进程的内存队列还原历史。

**[以写位置为键登记等待者 · Journaler.cc L1005–1008](../../src/osdc/Journaler.cc#L1005)**

<a href="../../src/osdc/Journaler.cc#L1005">

```cpp
if (onsafe) {
  // 后续追加不会改变这次等待的目标字节位置。
  waitfor_safe[write_pos].push_back(wrap_finisher(onsafe));
}
```

</a>

假定 write_pos 为 200，safe_pos 为 160。这里把回调登记在 200，主动刷新还要沿[flush 的内部调用](../../src/osdc/Journaler.cc#L1023)继续读。如果两个位置已经相同，[完成回调交给 finisher](../../src/osdc/Journaler.cc#L998)，也不需要重复写入一份数据。

**换一个条件推演**　把两位等待者放在同一写位置，观察容器按位置追加回调。写指针前进仅确定他们在等哪里，还要追踪安全位置和回调转交。空回调也不能证明日志已安全。

对照[让等待动作排在已有事件后面](../../src/mds/MDLog.cc#L873)，再回到[D2 事件日志](architecture.md#layer-d2)。

## 重新启动时如何读出已经写入的事件？

**[读取一条记录，再按事件格式解码 · MDLog.cc L2038–2047](../../src/mds/MDLog.cc#L2038)**

<a href="../../src/mds/MDLog.cc#L2038">

```cpp
bool r = journaler->try_read_entry(bl);
// 取记录过程中出现错误时回到顶部统一分类。
if (!r && journaler->get_error())
  continue;
// 排除错误和读尾后仍未得到完整记录则违反读取约定。
ceph_assert(r);

// unpack event
// 解开公共头并按类型构造子类，当前迭代器只覆盖一条事件。
auto le = LogEvent::decode_event(bl.cbegin());
```

</a>

此处进入重放线程，先按日志器当前读位置取一条记录。已取出字节并不代表事件一定可识别。[解码失败](../../src/mds/MDLog.cc#L2049)有单独的处理逻辑，不能把它等同于流里暂时没有新字节。

**[重新取得 MDS 锁后确认守护进程仍可继续 · MDLog.cc L2142–2149](../../src/mds/MDLog.cc#L2142)**

<a href="../../src/mds/MDLog.cc#L2142">

```cpp
std::lock_guard l(mds->mds_lock);
// 若守护进程已经退出服务，放弃本条及本轮启动通知。
if (mds->is_daemon_stopping()) {
  return;
}
logger->inc(l_mdl_replayed);
// 由具体事件应用元数据，例如更新事件还会恢复未提交的主导请求。
le->replay(mds);
```

</a>

正常分支把已经解码的事件交给具体类型的 replay。若此时正在停机，函数直接返回，不能根据已经推进的读位置宣称事件已应用。

另一种中断发生在[备用实例重读日志头](../../src/mds/MDLog.cc#L1993)时。如果读头得到 -ENOENT 并处于 standby replay，[映射为可重试错误](../../src/mds/MDLog.cc#L1998)。这条路径允许上层重新取得日志视图，不能把所有日志读取错误都归到这一类。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [在提交保护范围内分配事件序号](../../src/mds/MDLog.cc#L483)
- [编码后取得当前追加位置](../../src/mds/MDLog.cc#L789)
- [让等待动作排在已有事件后面](../../src/mds/MDLog.cc#L873)
- [刷新请求同样可以经队列交接](../../src/mds/MDLog.cc#L901)
- [以写位置为键登记等待者](../../src/osdc/Journaler.cc#L1005)
- [读取一条记录，再按事件格式解码](../../src/mds/MDLog.cc#L2038)
- [重新取得 MDS 锁后确认守护进程仍可继续](../../src/mds/MDLog.cc#L2142)

</details>

E 已经取得序号，进度查询却还看不到对应字节，是否矛盾？不矛盾。沿提交线程观察编码、追加、等待登记和实际通知，才能判断 E 走到了哪里。

**关联阅读**　[21　为什么元数据操作能在日志安全之前回复？](21-mds.md)　·　[回到 MDS](architecture.md#role-d)

上一篇 [21 MDS 请求、缓存与锁](21-mds.md)　·　[目录](README.md)　·　下一篇 [23 目录迁移、快照和隔离](23-migration.md)
