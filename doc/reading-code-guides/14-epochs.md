# 14　集群已发布新图，客户端为什么还按旧图发包？

上一篇 [13 Monitor 选举与 Paxos](13-quorum.md)　·　[目录](README.md)　·　下一篇 [15 认证、会话与授权](15-caps.md)

[交接依据](architecture.md#arrows)　/　[R RADOS 客户端 详图](images/role-R.svg)　/　[R2 对象路由](architecture.md#layer-r2)　｜　相关角色　[MON](architecture.md#role-m)

[![Ceph 系统定位 · RADOS 客户端](images/loc-14.svg)](images/loc-14.svg)

假设客户端持有 epoch 91，服务端已经走到 93。一次对象操作从计算目标到发出消息之间，也可能正好遇到映射更新。把待议变更、服务端已提交版本、客户端当前版本分别记下来。

[![R2 对象路由 · 手里的增量能否接上本地地图](images/epochs.svg)](images/epochs.svg)

把本地地图停在 40。增量 42 需要的基线是 41，若缺少这一版，就要沿全图或补取路径继续追踪。服务端版本不会自动成为客户端版本。

从[在同一事务中登记增量和版本](../../src/mon/OSDMonitor.cc#L2474)进入。关键判断见[应用增量先核对相邻关系](../../src/osdc/Objecter.cc#L1781)。把服务端产生新版本与每个参与者实际采纳新版本分开画。

## 谁把变更变成可以按版本查找的内容？

**[在同一事务中登记增量和版本 · OSDMonitor.cc L2474–2476](../../src/mon/OSDMonitor.cc#L2474)**

<a href="../../src/mon/OSDMonitor.cc#L2474">

```cpp
put_version(t, pending_inc.epoch, bl);
// 记录本服务最新版本的写操作仍属于同一个未提交事务。
put_last_committed(t, pending_inc.epoch);
```

</a>

这两行处在 [编码待提交变更](../../src/mon/OSDMonitor.cc#L1837) 的路径里。参数 t 仍是一笔待提交事务，放进 t 的内容不能当作已经通过第 13 章的确认。

**[比较持久版本与手中的映射 · OSDMonitor.cc L891–895](../../src/mon/OSDMonitor.cc#L891)**

<a href="../../src/mon/OSDMonitor.cc#L891">

```cpp
version_t version = get_last_committed();
// 已追平就跳过本轮回放和订阅扫描，新订阅仍可在登记时单独取图。
if (version == osdmap.epoch)
  return;
ceph_assert(version > osdmap.epoch);
```

</a>

版本相等时直接退出这一次回放。落后时还得把内存状态追上来。沿 [应用增量](../../src/mon/OSDMonitor.cc#L1017) 看如何把编码的记录变成可用的映射。在这里前进的首先是服务端自己的状态。

## 客户端先收到 93 的增量，能跨过 92 吗？

**[应用增量先核对相邻关系 · Objecter.cc L1781–1787](../../src/osdc/Objecter.cc#L1781)**

<a href="../../src/osdc/Objecter.cc#L1781">

```cpp
if (osdmap->get_epoch() == e-1 &&
    m->incremental_maps.count(e)) {
  ldout(cct, 3) << "handle_osd_map decoding incremental epoch " << e
		<< dendl;
  OSDMap::Incremental inc(m->incremental_maps[e]);
  // 增量直接修改当前图，新增屏蔽事件可从增量中取得。
  osdmap->apply_incremental(inc);
```

</a>

令 e 为正在处理的目标版本。要用 93 的增量，本地必须已有 92，而且消息中要有这份增量。若从 91 开始，需要先处理 92，或者找到可以独立解码的完整映射。

**换一个条件推演**　让缺失的 41 已被裁掉。此时请求相邻增量可能无法补洞，应查完整地图路径。MON 已提交到 42 只给出了服务端进度，不能替客户端改变路由。

对照[缺失版本仍在可请求范围内时补取](../../src/osdc/Objecter.cc#L1807)，再回到[R2 对象路由](architecture.md#layer-r2)。

**[完整映射可以替换现有对象 · Objecter.cc L1794–1801](../../src/osdc/Objecter.cc#L1794)**

<a href="../../src/osdc/Objecter.cc#L1794">

```cpp
	else if (m->maps.count(e)) {
	  ldout(cct, 3) << "handle_osd_map decoding full epoch " << e << dendl;
          auto new_osdmap = std::make_unique<OSDMap>();
          new_osdmap->decode(m->maps[e]);

          // 替换前比较新旧屏蔽集合，保留新增事件。
          emit_blocklist_events(*osdmap, *new_osdmap);
          osdmap = std::move(new_osdmap);
```

</a>

完整图和增量的使用前提不同。只收到未来版本的增量，不能直接把本地计数改到那个版本。再看下面的缺口处理。

**[缺失版本仍在可请求范围内时补取 · Objecter.cc L1807–1811](../../src/osdc/Objecter.cc#L1807)**

<a href="../../src/osdc/Objecter.cc#L1807">

```cpp
  if (e >= m->cluster_osdmap_trim_lower_bound) {
    ldout(cct, 3) << "handle_osd_map requesting missing epoch "
		  << osdmap->get_epoch()+1 << dendl;
    _maybe_request_map();
    break;
```

</a>

当缺失的 e 不低于消息给出的裁剪下界，请求更多映射并退出本次循环。低于下界时还需读后面的处理，不能保证任意老的增量都保留在集群里。

**[新订阅可以立即取得当前映射 · OSDMonitor.cc L6106–6120](../../src/mon/OSDMonitor.cc#L6106)**

<a href="../../src/mon/OSDMonitor.cc#L6106">

```cpp
if (sub->next <= osdmap.get_epoch()) {
  // 只有一次性订阅且连接支持 INCSUBOSDMAP 时，才限制为一批增量。
  if (sub->next >= 1)
    // 把增量单批选项传给发送器，正起点早于裁剪边界时仍可先收到全图。
    send_incremental(sub->next, sub->session, sub->incremental_onetime);
  else
    // 零起点直接发送最新全图，不经过 send_full 的设备准入检查，也不更新 osd_epoch。
    sub->session->con->send_message(build_latest_full(sub->session->con_features));
  // 无论发送器是否提前返回，这里都按订阅的一次性标志决定去留。
  if (sub->onetime)
    // 从会话表摘除后当前订阅对象不再供本轮遍历使用。
    mon.session_map.remove_sub(sub);
  else
    // 持续订阅等待当前图的下一版，这里没有等待接收方确认。
    sub->next = osdmap.get_epoch() + 1;
```

</a>

服务端已在 93，假设之前的订阅者已经追到最新。一个新客户端从 0 订阅，走发送全图的分支，不必等到 94。若是持续订阅，发送之后才把 next 设为 94。比较版本时先问清楚正在比较的是服务版本还是某一个订阅者的起点。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [在同一事务中登记增量和版本](../../src/mon/OSDMonitor.cc#L2474)
- [比较持久版本与手中的映射](../../src/mon/OSDMonitor.cc#L891)
- [应用增量先核对相邻关系](../../src/osdc/Objecter.cc#L1781)
- [完整映射可以替换现有对象](../../src/osdc/Objecter.cc#L1794)
- [缺失版本仍在可请求范围内时补取](../../src/osdc/Objecter.cc#L1807)
- [新订阅可以立即取得当前映射](../../src/mon/OSDMonitor.cc#L6106)

</details>

收到 93 的报文足以证明所有在途写已经发给新主节点吗？先看客户端实际装入哪个 epoch，再查第 2 章换锁后的重算和重发。先前已经发出的消息不会因新的映射到达而消失。

**关联阅读**　[03　为什么 CRUSH 给出的第一个 OSD 可能没有收到写入？](03-placement.md)　·　[回到 RADOS 客户端](architecture.md#role-r)

上一篇 [13 Monitor 选举与 Paxos](13-quorum.md)　·　[目录](README.md)　·　下一篇 [15 认证、会话与授权](15-caps.md)
