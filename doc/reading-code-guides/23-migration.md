# 23　目录导出收到 ACK 后，为什么还不能解冻？

上一篇 [22 元数据日志与重放](22-journal.md)　·　[目录](README.md)　·　下一篇 [24 RGW 协议入口与鉴权](24-gateway.md)

[交接依据](architecture.md#arrows)　/　[D MDS 详图](images/role-D.svg)　/　[D1 元数据](architecture.md#layer-d1)

[![Ceph 系统定位 · MDS](images/loc-23.svg)](images/loc-23.svg)

假设目录分片从 rank A 迁到 rank B，双方都处于允许迁移的状态。这里追踪目录树的管理权、边界和客户端能力。文件正文仍可由原 RADOS 对象承载，迁移元数据职责本身不要求逐字节复制所有文件。

[![D1 元数据 · 目录、迁移阶段与事务号都匹配吗](images/migration.svg)](images/migration.svg)

导出方按目录取出状态，并检查迁移阶段与事务编号。这里使用断言约束协议，不能把编号不符解释为正常忽略旧消息。

从[导出前先检查文件系统与集群状态](../../src/mds/Migrator.cc#L1106)进入。关键判断见[按目录、阶段和迁移编号核对确认](../../src/mds/Migrator.cc#L2484)。比较接收端的确认与导出端完成记账之间的时间窗口。

## 一条确认对应哪一次导出？

**[导出前先检查文件系统与集群状态 · Migrator.cc L1106–1116](../../src/mds/Migrator.cc#L1106)**

<a href="../../src/mds/Migrator.cc#L1106">

```cpp
} else if (mdcache->is_readonly()) {
  dout(7) << "Cannot export to mds." << dest << " " << *dir << ": read-only FS, no exports for now" << dendl;
  return;
// 接收方必须已进入活动状态。
} else if (!mds->mdsmap->is_active(dest)) {
  dout(7) << "Cannot export to mds." << dest << " " << *dir << ": destination not active" << dendl;
  return;
// 集群降级时不启动新的交接。
} else if (mds->is_cluster_degraded()) {
  dout(7) << "Cannot export to mds." << dest << " " << *dir << ": cluster degraded" << dendl;
  return;
```

</a>

即使本机拥有当前目录，文件系统只读、目标不活跃或集群退化都会使这里退出。接下来看走通后的一次 ACK。

**[按目录、阶段和迁移编号核对确认 · Migrator.cc L2484–2495](../../src/mds/Migrator.cc#L2484)**

<a href="../../src/mds/Migrator.cc#L2484">

```cpp
map<CDir*,export_state_t>::iterator it = export_state.find(dir);
ceph_assert(it != export_state.end());
// 只有等待数据确认的同一事务才能进入日志阶段。
ceph_assert(it->second.state == EXPORT_EXPORTING);
ceph_assert(it->second.tid == m->get_tid());

auto bp = m->imported_caps.cbegin();
// 保留新能力号和序号，待源端最终降权时通知客户端。
decode(it->second.peer_imported, bp);

// 从这里起故障清理不再执行源端逆转。
it->second.set_state(EXPORT_LOGGINGFINISH);
```

</a>

此时还要求 [子树处于冻结状态](../../src/mds/Migrator.cc#L2476)。这里使用断言表达预期，不能解释成收到任意旧消息都会被温和忽略。确认中的能力信息被保存，阶段推进到 EXPORT_LOGGINGFINISH。

**换一个条件推演**　把同一目录的上一次迁移编号代入。这里用断言要求编号一致，不能把这段当作允许迟到消息的过滤器。合法 ACK 到达后还要核对完成日志和末次通知。

对照[非末次通知保留导入状态](../../src/mds/Migrator.cc#L3999)，再回到[D1 元数据](architecture.md#layer-d1)。

**[更新权威关系并登记完成回调 · Migrator.cc L2522–2528](../../src/mds/Migrator.cc#L2522)**

<a href="../../src/mds/Migrator.cc#L2522">

```cpp
mdcache->adjust_subtree_auth(dir, it->second.peer, mds->get_nodeid());

ceph_assert(g_conf()->mds_kill_export_at != 10);
// log export completion, then finish (unfreeze, trigger finish context, etc.)
// 提交后主动刷日志，最终通知由日志完成回调发起。
mds->mdlog->submit_entry(le, new C_MDS_ExportFinishLogged(this, dir));
mds->mdlog->flush();
```

</a>

检查 [EExport 中收集的边界](../../src/mds/Migrator.cc#L2509)，被移交的子树不会自动吞掉所有嵌套管理范围。交出日志和发起 flush 后，仍有 C_MDS_ExportFinishLogged 在等。第 22 章的提交顺序在这里派上用场。

## 收到 Finish，也要分辨是不是最后一条

**[非末次通知保留导入状态 · Migrator.cc L3999–4002](../../src/mds/Migrator.cc#L3999)**

<a href="../../src/mds/Migrator.cc#L3999">

```cpp
if (!last) {
  ceph_assert(it->second.state == IMPORT_ACKING);
  it->second.state = IMPORT_FINISHING;
  return;
```

</a>

[接收方把 is_last 传入收尾函数](../../src/mds/Migrator.cc#L3940)。若它是假，进入 IMPORT_FINISHING 后立即返回。正常收取 Finish 消息时，最后一条才会继续经过 [提交 EImportFinish](../../src/mds/Migrator.cc#L4027)、延迟过期处理和[解冻子树](../../src/mds/Migrator.cc#L4035)。这里能确认调用顺序，不能把 submit_entry 直接当成等待持久化结束。

**[对端退出时对已进入收尾的导入继续处理 · Migrator.cc L762–767](../../src/mds/Migrator.cc#L762)**

<a href="../../src/mds/Migrator.cc#L762">

```cpp
      case IMPORT_FINISHING:
	ceph_assert(dir);
	dout(10) << "import state=finishing : finishing import on " << *dir << dendl;
	// 已收到首轮结束消息，源端退出也可在本地完成接管并通知副本。
	import_finish(dir, true);
	break;
```

</a>

若导出方在两条消息之间退出，导入方已处于 IMPORT_FINISHING，故障处理会直接调用 import_finish(dir, true)。这里依靠本地状态决定是否继续，已经没有必要等待原导出方补发最后一条消息。其他导入状态有各自的处置分支。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [导出前先检查文件系统与集群状态](../../src/mds/Migrator.cc#L1106)
- [按目录、阶段和迁移编号核对确认](../../src/mds/Migrator.cc#L2484)
- [更新权威关系并登记完成回调](../../src/mds/Migrator.cc#L2522)
- [非末次通知保留导入状态](../../src/mds/Migrator.cc#L3999)
- [对端退出时对已进入收尾的导入继续处理](../../src/mds/Migrator.cc#L762)

</details>

日志出现 ExportAck 可以宣布迁移完成吗？要继续查看导出方的日志回调和通知阶段，再到导入方核对末次标记、子树状态与解冻。

**关联阅读**　[22　MDS 日志写指针前进了，等待者可以被唤醒吗？](22-journal.md)　·　[回到 MDS](architecture.md#role-d)

上一篇 [22 元数据日志与重放](22-journal.md)　·　[目录](README.md)　·　下一篇 [24 RGW 协议入口与鉴权](24-gateway.md)
