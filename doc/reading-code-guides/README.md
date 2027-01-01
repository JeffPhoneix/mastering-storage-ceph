# Ceph 源码导读

**[在线查看交互式架构图集](https://jeffphoneix.github.io/mastering-storage-ceph/)**　30 章 · 82 张图　｜　[下载离线版 HTML](https://github.com/JeffPhoneix/mastering-storage-ceph/raw/refs/heads/reading-code-branch-main/doc/reading-code-guides/ceph-atlas.html)

打开图集，切换章节即可对照系统定位图与局部详图。点击组件名查看内部层次，在「沿箭头查源码」中选择一条路径，查看触发条件和两端源码。

**[先读架构与组件分层](architecture.md)**　·　[按 C++ 类型找持有关系](classes.md)　·　[按判断找源码](architecture.md#questions)

从一次 RADOS 异步写开始。给普通复制池中的对象 `ledger` 写入 4096 字节，起始偏移 8192。主 OSD 记为 A，同伴为 B、C。假定这三个分片都参与本次写入，经典 OSD 使用 BlueStore。先预测成功回包的最早时刻，再试着让 B 先完成、让 A 在提交之后丢失回包。

[![Ceph 系统分层与交互](images/map.svg)](images/map.svg)

[沿图中箭头查发起方、接收方和生效条件](architecture.md#arrows)

## 按组件查实现

| 职责区域 | 按角色进入独立详图 |
|---|---|
| 控制面与元数据 | [MDS](architecture.md#role-d)　·　[MON](architecture.md#role-m)　·　[MGR](architecture.md#role-g)　·　[rbd-mirror](architecture.md#role-i) |
| 数据面 · 客户端与网关 | [CephFS 客户端](architecture.md#role-f)　·　[RADOS 客户端](architecture.md#role-r)　·　[librbd](architecture.md#role-b)　·　[RGW](architecture.md#role-w) |
| 数据面 · 可选代理与共享设施 | [Buffer](architecture.md#role-u)　·　[Messenger](architecture.md#role-n)　·　[libcephfs_proxy](architecture.md#role-p)　·　[libcephfsd](architecture.md#role-a) |
| 数据面 · 两套执行路径 | [BlueStore](architecture.md#role-l)　·　[经典 OSD](architecture.md#role-o)　·　[Crimson](architecture.md#role-x)　·　[SeaStore](architecture.md#role-s) |

[![Ceph 各组件内部分层总览](images/layers.svg)](images/layers.svg)

静态走读基线为 [d84db77f9a](https://github.com/JeffPhoneix/mastering-storage-ceph/tree/d84db77f9a42469e60211f8808a3db04dd3605bc)。源码链接指向本阅读分支，点击图片可放大。

## 第一次阅读

1. 从 [01 RADOS 客户端提交与异步完成](01-aio.md) 开始。在纸上分别记录对象区间、请求标识和当前发送轮次。第 2 至 5 章说明它落在哪个 PG，如何越过网络和本地队列。
2. 重点看 [06 主 PG 的读写、版本和去重](06-primary.md) 与 [07 副本提交与回包](07-replication.md)。在 A、B、C 三个名字上逐个划掉已提交者。若最后一条回复在路上丢失，重读第 2 章的尝试号和第 6 章的请求去重，它们解决两个不同的问题。
3. 在 [08 对象事务与 BlueStore](08-bluestore.md) 放大本地事务。把已经交付回调、回调已经运行、设备上的延迟工作全部结束分栏。回到第 1 章，找出用户从哪个完成对象读到结果。
4. 假设 A 离开，B 接手。转到 [10 Peering、日志与恢复](10-peering.md)，先确定新参与者能否取得连续历史，再看第 11 章怎样确认补齐。恢复时仍用同一个对象名找版本，不能按客户端的发送轮次替代 PG 日志版本。

## 选择另一条入口

| 想核对的问题 | 阅读顺序 |
|---|---|
| 集群怎样形成可用映射？ | [13 Monitor 选举与 Paxos](13-quorum.md) → [14 集群映射变更与订阅](14-epochs.md) → [03 CRUSH 放置与 OSDMap](03-placement.md) |
| 块设备与文件怎样落到对象？ | [17 RBD 镜像读写与缓存](17-rbd.md) 或 [20 CephFS 客户端和文件条带](20-striper.md) → [02 Objecter 路由、重发与响应](02-objecter.md) |
| 一个目录变更何时安全？ | [21 MDS 请求、缓存与锁](21-mds.md) → [22 元数据日志与重放](22-journal.md) → [23 目录迁移、快照和隔离](23-migration.md) |
| 上传返回错误，数据和索引分别怎样了？ | [24 RGW 协议入口与鉴权](24-gateway.md) → [25 对象网关写入与索引](25-put.md) → [26 网关多站点同步与回收](26-multisite.md) |
| 哪些实现不能直接套用三副本推演？ | 纠删池单看 [12 纠删码读写和修复](12-erasure.md)。Crimson 单看 [28 Crimson 的分片执行](28-crimson.md)，采用 SeaStore 时再读 [29 SeaStore 的事务与回收](29-seastore.md)。 |

## 按章节查找

| 章节 | 本章要回答的问题 | 模块数 |
|---|---|---:|
| [01 RADOS 客户端提交与异步完成](01-aio.md) | 异步写已经返回 0，应用现在知道什么？ | 18 |
| [02 Objecter 路由、重发与响应](02-objecter.md) | 同一笔写换了目标，迟到的回复还算数吗？ | 5 |
| [03 CRUSH 放置与 OSDMap](03-placement.md) | 为什么 CRUSH 给出的第一个 OSD 可能没有收到写入？ | 9 |
| [04 消息传输与连接](04-messenger.md) | 收到连接确认，就能通知用户写成功吗？ | 16 |
| [05 OSD 接入与调度](05-dispatch.md) | 消息已到 OSD，为什么还没有开始执行对象操作？ | 10 |
| [06 主 PG 的读写、版本和去重](06-primary.md) | 丢了回包再写一次，主 PG 会重新修改对象吗？ | 7 |
| [07 副本提交与回包](07-replication.md) | 本地和两份副本，谁最后触发写回包？ | 2 |
| [08 对象事务与 BlueStore](08-bluestore.md) | BlueStore 在什么位置交回本地提交？ | 17 |
| [09 BlueFS、键值存储和空间分配](09-bluefs.md) | BlueFS 同步一个文件，要等到哪一版日志？ | 18 |
| [10 Peering、日志与恢复](10-peering.md) | 重新选主后，哪份 PG 历史可以用来恢复？ | 9 |
| [11 回填、快照清理与巡检](11-backfill.md) | 回填扫描已经走到末尾，为什么还不能宣布完成？ | 7 |
| [12 纠删码读写和修复](12-erasure.md) | 纠删池里，能读出对象和写入已提交有何区别？ | 15 |
| [13 Monitor 选举与 Paxos](13-quorum.md) | 三台 Monitor 在线，收到几份接受消息才会提交？ | 10 |
| [14 集群映射变更与订阅](14-epochs.md) | 集群已发布新图，客户端为什么还按旧图发包？ | 20 |
| [15 认证、会话与授权](15-caps.md) | 身份已确认，为什么这笔对象操作仍然返回 EPERM？ | 13 |
| [16 Manager 与集群调节](16-manager.md) | 管理服务已经切换，均衡计划也会立刻执行吗？ | 33 |
| [17 RBD 镜像读写与缓存](17-rbd.md) | 一笔镜像读为什么会等两份对象结果？ | 33 |
| [18 RBD 锁、快照和克隆](18-exclusive.md) | 镜像锁已经拿到，为什么管理操作仍要等待？ | 25 |
| [19 块镜像与日志复制](19-mirror.md) | 镜像复制正在处理下一条，上一条已经安全了吗？ | 29 |
| [20 CephFS 客户端和文件条带](20-striper.md) | 一次文件读取经过三个条带，为什么只需要两个对象区间？ | 26 |
| [21 MDS 请求、缓存与锁](21-mds.md) | 为什么元数据操作能在日志安全之前回复？ | 20 |
| [22 元数据日志与重放](22-journal.md) | MDS 日志写指针前进了，等待者可以被唤醒吗？ | 8 |
| [23 目录迁移、快照和隔离](23-migration.md) | 目录导出收到 ACK 后，为什么还不能解冻？ | 17 |
| [24 RGW 协议入口与鉴权](24-gateway.md) | 为什么同一个上传请求会在四个不同位置提前结束？ | 39 |
| [25 对象网关写入与索引](25-put.md) | 最后一段数据被接收后，桶索引何时能看见新对象？ | 62 |
| [26 网关多站点同步与回收](26-multisite.md) | 全量同步已经遍历最后一个键，为什么还不能切到增量？ | 28 |
| [27 对象类与服务端扩展](27-cls.md) | 对象类方法返回了结果，OSD 为什么还能改写它？ | 28 |
| [28 Crimson 的分片执行](28-crimson.md) | Crimson 的本地事务与远端回复，谁负责完成这笔写？ | 28 |
| [29 SeaStore 的事务与回收](29-seastore.md) | SeaStore 已经写完外置数据，为什么事务还要等待日志？ | 39 |
| [30 公共缓冲、编码与并发](30-buffers.md) | 拼接两个缓冲链，再截取中间一段，会复制多少数据？ | 53 |

## 模块与源码入口

拆解时列入 644 个模块、3598 个候选文件。逐项核对后，639 个模块的 3489 个文件有新增讲解。表中标有“仅核对”的五组涉及诊断工具、模拟资源、独立统计代码、SDK 示例和日志宏，保留原文。每行选一个定位点，章节按主要职责归类。辅助实现、平台适配和备用驱动不一定在示例配置中启用。前端、测试、运维部署和集成任务不在本次范围内。

示例数值用于逐步核算。点击标题或代码块可定位源码。图中的箭头表示逻辑交接，跨线程处请结合正文中的队列和完成条件阅读。

| 编号 | 模块 | 文件数 | 主要章节 | 源码入口 |
|---:|---|---:|---|---|
| 0001 | osd · 副本事务 · ReplicatedBackend | 2 | [07 副本提交与回包](07-replication.md) | [ReplicatedBackend.cc](../../src/osd/ReplicatedBackend.cc#L827) |
| 0002 | librados · 异步提交 · AioCompletionImpl、IoCtxImpl | 5 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [IoCtxImpl.cc](../../src/librados/IoCtxImpl.cc#L1281) |
| 0003 | osdc · 寻址和重发 · Objecter | 1 | [02 Objecter 路由、重发与响应](02-objecter.md) | [Objecter.cc](../../src/osdc/Objecter.cc#L4008) |
| 0004 | osd · 操作上下文 · PrimaryLogPG | 1 | [06 主 PG 的读写、版本和去重](06-primary.md) | [PrimaryLogPG.cc](../../src/osd/PrimaryLogPG.cc#L2788) |
| 0005 | os/bluestore · 对象写入 · BlueStore | 1 | [08 对象事务与 BlueStore](08-bluestore.md) | [BlueStore.cc](../../src/os/bluestore/BlueStore.cc#L13122) |
| 0006 | osd · OSD | 1 | [05 OSD 接入与调度](05-dispatch.md) | [OSD.cc](../../src/osd/OSD.cc#L8753) |
| 0007 | osd · 路由视图 · OSDMap | 1 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [OSDMap.cc](../../src/osd/OSDMap.cc#L3400) |
| 0008 | mon · 共识 · OSDMonitor | 1 | [14 集群映射变更与订阅](14-epochs.md) | [OSDMonitor.cc](../../src/mon/OSDMonitor.cc#L2474) |
| 0009 | osd · 副本状态 · PeeringState | 1 | [10 Peering、日志与恢复](10-peering.md) | [PeeringState.cc](../../src/osd/PeeringState.cc#L2022) |
| 0010 | mds · 目录缓存 · MDCache | 1 | [21 MDS 请求、缓存与锁](21-mds.md) | [MDCache.cc](../../src/mds/MDCache.cc#L15396) |
| 0011 | mds · 请求执行 · Server | 2 | [21 MDS 请求、缓存与锁](21-mds.md) | [Server.cc](../../src/mds/Server.cc#L2425) |
| 0012 | client · Client | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [Client.cc](../../src/client/Client.cc#L13375) |
| 0013 | rgw · 对象写入 · rgw_op | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_op.cc](../../src/rgw/rgw_op.cc#L5567) |
| 0014 | rgw/driver/rados · 存储服务 · rgw_rados | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_rados.cc](../../src/rgw/driver/rados/rgw_rados.cc#L4082) |
| 0015 | librbd · librbd | 1 | [17 RBD 镜像读写与缓存](17-rbd.md) | [librbd.cc](../../src/librbd/librbd.cc#L1549) |
| 0016 | crush · mapper、types | 3 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [mapper.c](../../src/crush/mapper.c#L1026) |
| 0017 | osd · PG 日志 · PGLog、PGLogTrimmer | 3 | [10 Peering、日志与恢复](10-peering.md) | [PGLog.cc](../../src/osd/PGLog.cc#L508) |
| 0018 | msg/async · ProtocolV2 | 2 | [04 消息传输与连接](04-messenger.md) | [ProtocolV2.cc](../../src/msg/async/ProtocolV2.cc#L672) |
| 0019 | mon · 共识 · Paxos、PaxosMap | 3 | [13 Monitor 选举与 Paxos](13-quorum.md) | [Paxos.cc](../../src/mon/Paxos.cc#L757) |
| 0020 | osd · 纠删编码 · ECBackend | 2 | [12 纠删码读写和修复](12-erasure.md) | [ECBackend.cc](../../src/osd/ECBackend.cc#L1381) |
| 0021 | crimson/osd · 对象操作 · recovery_backend、replicated_backend | 9 | [28 Crimson 的分片执行](28-crimson.md) | [replicated_backend.cc](../../src/crimson/osd/replicated_backend.cc#L175) |
| 0022 | crimson/os/seastore · 事务执行 · transaction_manager | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [transaction_manager.cc](../../src/crimson/os/seastore/transaction_manager.cc#L833) |
| 0023 | os/bluestore · 文件系统 · BlueFS | 1 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [BlueFS.cc](../../src/os/bluestore/BlueFS.cc#L5163) |
| 0024 | mon · 共识 · Monitor | 1 | [13 Monitor 选举与 Paxos](13-quorum.md) | [Monitor.cc](../../src/mon/Monitor.cc#L5292) |
| 0025 | rgw · S3 接口 · rgw_rest_s3 | 1 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest_s3.cc](../../src/rgw/rgw_rest_s3.cc#L8032) |
| 0026 | osd · PG | 2 | [10 Peering、日志与恢复](10-peering.md) | [PG.cc](../../src/osd/PG.cc#L2781) |
| 0027 | mds · 锁与能力 · Locker | 2 | [21 MDS 请求、缓存与锁](21-mds.md) | [Locker.cc](../../src/mds/Locker.cc#L289) |
| 0028 | mds · 迁移与均衡 · Migrator | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [Migrator.cc](../../src/mds/Migrator.cc#L1106) |
| 0029 | mgr · 服务与会话 · DaemonState、Mgr | 8 | [16 Manager 与集群调节](16-manager.md) | [Mgr.cc](../../src/mgr/Mgr.cc#L370) |
| 0030 | librbd/io · ImageRequest、IoOperations | 12 | [17 RBD 镜像读写与缓存](17-rbd.md) | [ImageRequest.cc](../../src/librbd/io/ImageRequest.cc#L489) |
| 0031 | osd · 副本事务 · PGBackend | 2 | [07 副本提交与回包](07-replication.md) | [PGBackend.cc](../../src/osd/PGBackend.cc#L257) |
| 0032 | librados · 库入口 · librados_c | 2 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [librados_c.cc](../../src/librados/librados_c.cc#L3088) |
| 0033 | os · Transaction、kv | 3 | [08 对象事务与 BlueStore](08-bluestore.md) | [Transaction.h](../../src/os/Transaction.h#L556) |
| 0034 | os · FuseStore、ObjectStore | 5 | [08 对象事务与 BlueStore](08-bluestore.md) | [FuseStore.cc](../../src/os/FuseStore.cc#L512) |
| 0035 | auth/cephx · CephxAuthorizeHandler、CephxClientHandler | 10 | [15 认证、会话与授权](15-caps.md) | [CephxServiceHandler.cc](../../src/auth/cephx/CephxServiceHandler.cc#L183) |
| 0036 | osd/scrubber · pg_scrubber | 2 | [11 回填、快照清理与巡检](11-backfill.md) | [pg_scrubber.cc](../../src/osd/scrubber/pg_scrubber.cc#L2289) |
| 0037 | mon · 集群状态 · PGMap | 2 | [14 集群映射变更与订阅](14-epochs.md) | [PGMap.cc](../../src/mon/PGMap.cc#L4000) |
| 0038 | librbd · 镜像变更 · ExclusiveLock、ManagedLock | 8 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [ManagedLock.cc](../../src/librbd/ManagedLock.cc#L654) |
| 0039 | mds · 日志分段 · JournalPointer、LogEvent | 10 | [22 元数据日志与重放](22-journal.md) | [MDLog.cc](../../src/mds/MDLog.cc#L483) |
| 0040 | osdc · 条带与文件 · Striper、StriperTypes | 3 | [20 CephFS 客户端和文件条带](20-striper.md) | [Striper.cc](../../src/osdc/Striper.cc#L267) |
| 0041 | crimson/osd/osd_operations · background_recovery、client_request | 17 | [28 Crimson 的分片执行](28-crimson.md) | [client_request.cc](../../src/crimson/osd/osd_operations/client_request.cc#L622) |
| 0042 | osd · 纠删编码 · ECBackendL、ECListener | 4 | [12 纠删码读写和修复](12-erasure.md) | [ECSwitch.h](../../src/osd/ECSwitch.h#L51) |
| 0043 | osd · 纠删读写协调 · ECCommon | 2 | [12 纠删码读写和修复](12-erasure.md) | [ECCommon.cc](../../src/osd/ECCommon.cc#L1356) |
| 0044 | rgw/driver/rados · 多站复制 · rgw_data_sync | 1 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_data_sync.cc](../../src/rgw/driver/rados/rgw_data_sync.cc#L2256) |
| 0045 | cls/rbd · cls_rbd | 2 | [27 对象类与服务端扩展](27-cls.md) | [cls_rbd.cc](../../src/cls/rbd/cls_rbd.cc#L9126) |
| 0046 | osd · 对象标识和编码 · osd_types | 1 | [06 主 PG 的读写、版本和去重](06-primary.md) | [osd_types.cc](../../src/osd/osd_types.cc#L2592) |
| 0047 | osd · 对象标识和编码 · osd_types | 1 | [06 主 PG 的读写、版本和去重](06-primary.md) | [osd_types.h](../../src/osd/osd_types.h#L4601) |
| 0048 | rgw/driver/rados · 存储服务 · rgw_sal_rados | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_rados.cc](../../src/rgw/driver/rados/rgw_sal_rados.cc#L5338) |
| 0049 | pybind/rbd · rbd | 1 | [17 RBD 镜像读写与缓存](17-rbd.md) | [rbd.pyx](../../src/pybind/rbd/rbd.pyx#L7298) |
| 0050 | mds · 目录缓存 · CInode | 1 | [21 MDS 请求、缓存与锁](21-mds.md) | [CInode.cc](../../src/mds/CInode.cc#L5672) |
| 0051 | include/rados · librados | 2 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [librados.hpp](../../src/include/rados/librados.hpp#L1095) |
| 0052 | rgw · rgw_common | 2 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_common.h](../../src/rgw/rgw_common.h#L903) |
| 0053 | rgw/driver/posix · zpp_bits | 1 | [25 对象网关写入与索引](25-put.md) | [zpp_bits.h](../../src/rgw/driver/posix/zpp_bits.h#L5214) |
| 0054 | cls/rgw · cls_rgw | 1 | [27 对象类与服务端扩展](27-cls.md) | [cls_rgw.cc](../../src/cls/rgw/cls_rgw.cc#L3860) |
| 0055 | crimson/os/seastore · 事务执行 · seastore | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [seastore.cc](../../src/crimson/os/seastore/seastore.cc#L2787) |
| 0056 | crimson/os/seastore · 缓存与区间 · cache | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [cache.cc](../../src/crimson/os/seastore/cache.cc#L130) |
| 0057 | crimson/os/seastore · 事务执行 · seastore_types | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [seastore_types.cc](../../src/crimson/os/seastore/seastore_types.cc#L1042) |
| 0058 | mds · 集群状态 · MDSRank | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [MDSRank.cc](../../src/mds/MDSRank.cc#L3295) |
| 0059 | rgw/driver/rados · 存储服务 · rgw_bucket | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_bucket.cc](../../src/rgw/driver/rados/rgw_bucket.cc#L1507) |
| 0060 | tools/cephfs_mirror · PeerReplayer | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [PeerReplayer.cc](../../src/tools/cephfs_mirror/PeerReplayer.cc#L3063) |
| 0061 | kv · RocksDBStore | 2 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [RocksDBStore.cc](../../src/kv/RocksDBStore.cc#L4253) |
| 0062 | rgw/driver/posix · rgw_sal_posix | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_posix.cc](../../src/rgw/driver/posix/rgw_sal_posix.cc#L5238) |
| 0063 | crush · CrushWrapper | 1 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [CrushWrapper.cc](../../src/crush/CrushWrapper.cc#L5073) |
| 0064 | mds · 目录缓存 · CDir | 2 | [21 MDS 请求、缓存与锁](21-mds.md) | [CDir.cc](../../src/mds/CDir.cc#L2556) |
| 0065 | rgw · 生命周期 · rgw_lc | 2 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_lc.cc](../../src/rgw/rgw_lc.cc#L2538) |
| 0066 | rgw/driver/dbstore/common · dbstore | 2 | [25 对象网关写入与索引](25-put.md) | [dbstore.cc](../../src/rgw/driver/dbstore/common/dbstore.cc#L2260) |
| 0067 | os/bluestore · 对象写入 · BlueStore_objects | 2 | [08 对象事务与 BlueStore](08-bluestore.md) | [BlueStore_objects.cc](../../src/os/bluestore/BlueStore_objects.cc#L2852) |
| 0068 | pybind/rados · rados | 2 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [rados.pyx](../../src/pybind/rados/rados.pyx#L5277) |
| 0069 | mgr · 服务与会话 · DaemonServer | 2 | [16 Manager 与集群调节](16-manager.md) | [DaemonServer.cc](../../src/mgr/DaemonServer.cc#L918) |
| 0070 | osdc · 寻址和重发 · Objecter | 1 | [02 Objecter 路由、重发与响应](02-objecter.md) | [Objecter.h](../../src/osdc/Objecter.h#L1091) |
| 0071 | crimson/osd · 放置组 · pg | 2 | [28 Crimson 的分片执行](28-crimson.md) | [pg.cc](../../src/crimson/osd/pg.cc#L986) |
| 0072 | rgw/driver/rados · rgw_dedup | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_dedup.cc](../../src/rgw/driver/rados/rgw_dedup.cc#L1715) |
| 0073 | crimson/os/seastore · 磁盘与日志 · async_cleaner | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [async_cleaner.cc](../../src/crimson/os/seastore/async_cleaner.cc#L1073) |
| 0074 | pybind/cephfs · cephfs | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [cephfs.pyx](../../src/pybind/cephfs/cephfs.pyx#L4782) |
| 0075 | rgw/driver/dbstore/sqlite · sqliteDB | 2 | [25 对象网关写入与索引](25-put.md) | [sqliteDB.cc](../../src/rgw/driver/dbstore/sqlite/sqliteDB.cc#L2807) |
| 0076 | crimson/osd/scrub · pg_scrubber | 2 | [28 Crimson 的分片执行](28-crimson.md) | [pg_scrubber.cc](../../src/crimson/osd/scrub/pg_scrubber.cc#L2699) |
| 0077 | rgw/driver/rados · 身份与元数据 · rgw_user | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_user.cc](../../src/rgw/driver/rados/rgw_user.cc#L2375) |
| 0078 | rgw · 请求分发 · rgw_rest_swift | 2 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest_swift.cc](../../src/rgw/rgw_rest_swift.cc#L3703) |
| 0079 | cls/rbd · cls_rbd_client | 2 | [27 对象类与服务端扩展](27-cls.md) | [cls_rbd_client.cc](../../src/cls/rbd/cls_rbd_client.cc#L3331) |
| 0080 | rgw · 数据格式 · rgw_crypt | 2 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_crypt.cc](../../src/rgw/rgw_crypt.cc#L3068) |
| 0081 | rgw · rgw_s3vector | 2 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_s3vector.cc](../../src/rgw/rgw_s3vector.cc#L3190) |
| 0082 | rgw/driver/d4n · rgw_sal_d4n | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_d4n.cc](../../src/rgw/driver/d4n/rgw_sal_d4n.cc#L3111) |
| 0083 | osdc · 缓存与回写 · ObjectCacher | 2 | [20 CephFS 客户端和文件条带](20-striper.md) | [ObjectCacher.cc](../../src/osdc/ObjectCacher.cc#L1730) |
| 0084 | mds · 日志分段 · journal | 1 | [22 元数据日志与重放](22-journal.md) | [journal.cc](../../src/mds/journal.cc#L1575) |
| 0085 | crimson/os/seastore · 事务执行 · backref_manager、collection_manager | 11 | [29 SeaStore 的事务与回收](29-seastore.md) | [object_data_handler.cc](../../src/crimson/os/seastore/object_data_handler.cc#L1875) |
| 0086 | pybind/mgr · ceph_secrets_client、ceph_secrets_types、mgr_module | 3 | [16 Manager 与集群调节](16-manager.md) | [mgr_module.py](../../src/pybind/mgr/mgr_module.py#L1325) |
| 0087 | common · 计数与日志 · BackTrace、EventTrace | 17 | [30 公共缓冲、编码与并发](30-buffers.md) | [darwin_errno.cc](../../src/common/darwin_errno.cc#L23) |
| 0088 | rgw/services · svc_bilog_rados、svc_bucket_sync | 9 | [26 网关多站点同步与回收](26-multisite.md) | [svc_bilog_rados.cc](../../src/rgw/services/svc_bilog_rados.cc#L864) |
| 0089 | rgw · 请求分发 · rgw_rest_client、rgw_rest_config | 10 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest_ratelimit.cc](../../src/rgw/rgw_rest_ratelimit.cc#L273) |
| 0090 | crimson/osd · ops_executer、projected_log | 8 | [28 Crimson 的分片执行](28-crimson.md) | [ops_executer.cc](../../src/crimson/osd/ops_executer.cc#L905) |
| 0091 | rgw · rgw_lib、rgw_lua | 17 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_lib.cc](../../src/rgw/rgw_lib.cc#L202) |
| 0092 | osd/scrubber · scrub_job、scrub_machine | 7 | [11 回填、快照清理与巡检](11-backfill.md) | [scrub_machine.cc](../../src/osd/scrubber/scrub_machine.cc#L982) |
| 0093 | librbd/api · Migration、Snapshot | 6 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [Trash.cc](../../src/librbd/api/Trash.cc#L456) |
| 0094 | crimson/net · ProtocolV2、Socket | 4 | [28 Crimson 的分片执行](28-crimson.md) | [ProtocolV2.cc](../../src/crimson/net/ProtocolV2.cc#L2367) |
| 0095 | include · function2、health、inline_memory | 12 | [30 公共缓冲、编码与并发](30-buffers.md) | [function2.hpp](../../src/include/function2.hpp#L1013) |
| 0096 | msg/async/dpdk · TCP、UserspaceEvent | 14 | [04 消息传输与连接](04-messenger.md) | [TCP.cc](../../src/msg/async/dpdk/TCP.cc#L427) |
| 0097 | tools/rbd_mirror/image_replayer/snapshot · ApplyImageStateRequest、CreateLocalImageRequest | 10 | [19 块镜像与日志复制](19-mirror.md) | [Replayer.cc](../../src/tools/rbd_mirror/image_replayer/snapshot/Replayer.cc#L733) |
| 0098 | crimson/os/seastore/onode_manager/staged-fltree · node_extent_accessor、node_extent_manager | 13 | [29 SeaStore 的事务与回收](29-seastore.md) | [node_layout.h](../../src/crimson/os/seastore/onode_manager/staged-fltree/node_layout.h#L748) |
| 0099 | rgw/driver/rados · rgw_putobj_processor、rgw_service | 7 | [25 对象网关写入与索引](25-put.md) | [rgw_service.cc](../../src/rgw/driver/rados/rgw_service.cc#L52) |
| 0100 | rgw/driver/rados · 多站复制 · rgw_sync_error_repo、rgw_sync_module | 8 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_sync_module_aws.cc](../../src/rgw/driver/rados/rgw_sync_module_aws.cc#L1055) |
| 0101 | mds · 锁与能力 · MDSAuthCaps、MDSDmclockScheduler | 7 | [21 MDS 请求、缓存与锁](21-mds.md) | [MDSAuthCaps.cc](../../src/mds/MDSAuthCaps.cc#L321) |
| 0102 | mon · 网关 · NVMeofGwBeaconConstants、NVMeofGwMap | 5 | [14 集群映射变更与订阅](14-epochs.md) | [NVMeofGwMon.cc](../../src/mon/NVMeofGwMon.cc#L789) |
| 0103 | librbd/api · Config、DiffIterate | 16 | [17 RBD 镜像读写与缓存](17-rbd.md) | [Io.cc](../../src/librbd/api/Io.cc#L301) |
| 0104 | rgw/driver/daos · rgw_sal_daos | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_daos.cc](../../src/rgw/driver/daos/rgw_sal_daos.cc#L2013) |
| 0105 | rgw · S3 接口 · rgw_rest_s3control、rgw_rest_s3vector | 9 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_s3select.cc](../../src/rgw/rgw_s3select.cc#L761) |
| 0106 | common · histogram、hobject | 18 | [30 公共缓冲、编码与并发](30-buffers.md) | [iso_8601.h](../../src/common/iso_8601.h#L128) |
| 0107 | crimson/osd · 对象操作 · ec_backend、ec_recovery_backend | 12 | [28 Crimson 的分片执行](28-crimson.md) | [ec_backend.cc](../../src/crimson/osd/ec_backend.cc#L400) |
| 0108 | librbd · AsioEngine、AsyncRequest | 13 | [17 RBD 镜像读写与缓存](17-rbd.md) | [Journal.cc](../../src/librbd/Journal.cc#L2346) |
| 0109 | rgw · rgw_kafka、rgw_kmip_client | 8 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_kafka.cc](../../src/rgw/rgw_kafka.cc#L922) |
| 0110 | crimson/osd · 服务分片 · osd、osd_connection_priv | 8 | [28 Crimson 的分片执行](28-crimson.md) | [osd.cc](../../src/crimson/osd/osd.cc#L653) |
| 0111 | os/bluestore · bluestore_types | 2 | [08 对象事务与 BlueStore](08-bluestore.md) | [bluestore_types.cc](../../src/os/bluestore/bluestore_types.cc#L1445) |
| 0112 | osd · 纠删读写协调 · ECCommonL、ECExtentCache | 6 | [12 纠删码读写和修复](12-erasure.md) | [ECExtentCache.cc](../../src/osd/ECExtentCache.cc#L14) |
| 0113 | librbd · 镜像上下文 · AsyncObjectThrottle、ImageCtx | 9 | [17 RBD 镜像读写与缓存](17-rbd.md) | [ImageCtx.cc](../../src/librbd/ImageCtx.cc#L988) |
| 0114 | rgw · 多站点 · async_utils、rgw_bucket_sync | 14 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_bucket_sync.cc](../../src/rgw/rgw_bucket_sync.cc#L356) |
| 0115 | include · 二进制表示 · buffer、buffer_fwd、buffer_raw | 6 | [30 公共缓冲、编码与并发](30-buffers.md) | [denc.h](../../src/include/denc.h#L1138) |
| 0116 | common · 内存与容器 · CompatSet、HeartbeatMap | 16 | [30 公共缓冲、编码与并发](30-buffers.md) | [MemoryModel.cc](../../src/common/MemoryModel.cc#L50) |
| 0117 | rgw · rgw_ssd_driver、rgw_tar | 15 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_ssd_driver.cc](../../src/rgw/rgw_ssd_driver.cc#L536) |
| 0118 | include · 二进制表示 · encoding、event_type、fs_types | 9 | [30 公共缓冲、编码与并发](30-buffers.md) | [interval_set.h](../../src/include/interval_set.h#L844) |
| 0119 | crimson/common · fixed_kv_node_layout、formatter | 6 | [28 Crimson 的分片执行](28-crimson.md) | [layout.h](../../src/crimson/common/layout.h#L742) |
| 0120 | mds · MDSContext、MDSContinuation | 11 | [21 MDS 请求、缓存与锁](21-mds.md) | [MetricAggregator.cc](../../src/mds/MetricAggregator.cc#L443) |
| 0121 | common · 时钟与调度 · OpQueue、PrioritizedQueue、PriorityCache | 13 | [30 公共缓冲、编码与并发](30-buffers.md) | [PriorityCache.cc](../../src/common/PriorityCache.cc#L189) |
| 0122 | librbd/migration · QCOW、QCOWFormat | 14 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [QCOWFormat.cc](../../src/librbd/migration/QCOWFormat.cc#L1308) |
| 0123 | tools/rbd_mirror/image_replayer/journal · CreateLocalImageRequest、EventPreprocessor | 14 | [19 块镜像与日志复制](19-mirror.md) | [Replayer.cc](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1396) |
| 0124 | tools/rbd_wnbd · rados_client_cache、rbd_mapping | 12 | [17 RBD 镜像读写与缓存](17-rbd.md) | [rbd_mapping.cc](../../src/tools/rbd_wnbd/rbd_mapping.cc#L366) |
| 0125 | crimson/osd/scrub · scrub_machine、scrub_metrics | 11 | [28 Crimson 的分片执行](28-crimson.md) | [scrub_metrics.cc](../../src/crimson/osd/scrub/scrub_metrics.cc#L9) |
| 0126 | rgw · 存储抽象 · rgw_sal_filter、rgw_sal_fwd | 4 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_filter.cc](../../src/rgw/rgw_sal_filter.cc#L1330) |
| 0127 | rgw/driver/rados · rgw_lc_tier、rgw_notify | 4 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_notify.cc](../../src/rgw/driver/rados/rgw_notify.cc#L500) |
| 0128 | crimson/net · SocketConnection、SocketMessenger | 9 | [28 Crimson 的分片执行](28-crimson.md) | [io_handler.cc](../../src/crimson/net/io_handler.cc#L1317) |
| 0129 | common · 锁与等待 · WorkQueue、ceph_mutex | 14 | [30 公共缓冲、编码与并发](30-buffers.md) | [mclock_common.cc](../../src/common/mclock_common.cc#L198) |
| 0130 | rgw/driver/rados · 多站复制 · rgw_sync、rgw_sync_counters | 4 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_sync.cc](../../src/rgw/driver/rados/rgw_sync.cc#L3121) |
| 0131 | rgw · 请求分发 · rgw_http_client、rgw_http_client_curl | 11 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_http_client.cc](../../src/rgw/rgw_http_client.cc#L766) |
| 0132 | librbd/cache/pwl · AbstractWriteLog、Builder | 9 | [17 RBD 镜像读写与缓存](17-rbd.md) | [AbstractWriteLog.cc](../../src/librbd/cache/pwl/AbstractWriteLog.cc#L120) |
| 0133 | tools/rbd_mirror · BaseRequest、CancelableRequest、ClusterWatcher | 10 | [19 块镜像与日志复制](19-mirror.md) | [ImageReplayer.cc](../../src/tools/rbd_mirror/ImageReplayer.cc#L922) |
| 0134 | librbd/migration · FileStream、FormatInterface | 16 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [NativeFormat.cc](../../src/librbd/migration/NativeFormat.cc#L83) |
| 0135 | tools/rbd_mirror · ImageSync、InstanceReplayer | 8 | [19 块镜像与日志复制](19-mirror.md) | [ImageSync.cc](../../src/tools/rbd_mirror/ImageSync.cc#L251) |
| 0136 | libcephfs_proxy · libcephfsd、proxy、proxy_async | 6 | [20 CephFS 客户端和文件条带](20-striper.md) | [libcephfsd.c](../../src/libcephfs_proxy/libcephfsd.c#L2505) |
| 0137 | librbd/operation · DisableFeaturesRequest、EnableFeaturesRequest | 18 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [EnableFeaturesRequest.cc](../../src/librbd/operation/EnableFeaturesRequest.cc#L169) |
| 0138 | msg/async/dpdk · ARP、DPDK | 8 | [04 消息传输与连接](04-messenger.md) | [DPDK.cc](../../src/msg/async/dpdk/DPDK.cc#L170) |
| 0139 | rgw · 身份与权限 · rgw_account、rgw_auth | 4 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_account.cc](../../src/rgw/rgw_account.cc#L342) |
| 0140 | rgw · 多站点 · rgw_zone、rgw_zone_features | 3 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_zone.cc](../../src/rgw/rgw_zone.cc#L1766) |
| 0141 | common · 缓冲与编码 · ceph_json、escape | 13 | [30 公共缓冲、编码与并发](30-buffers.md) | [pretty_binary.cc](../../src/common/pretty_binary.cc#L8) |
| 0142 | tools/rbd_mirror · NamespaceReplayer、PoolMetaCache | 9 | [19 块镜像与日志复制](19-mirror.md) | [PoolReplayer.cc](../../src/tools/rbd_mirror/PoolReplayer.cc#L742) |
| 0143 | crimson/os/seastore/random_block_manager · avlallocator、block_rb_manager | 16 | [29 SeaStore 的事务与回收](29-seastore.md) | [rbm_device.cc](../../src/crimson/os/seastore/random_block_manager/rbm_device.cc#L156) |
| 0144 | rgw/driver/d4n · d4n_directory、d4n_policy | 4 | [25 对象网关写入与索引](25-put.md) | [d4n_policy.cc](../../src/rgw/driver/d4n/d4n_policy.cc#L781) |
| 0145 | rgw/driver/rados · rgw_object_expirer_core、rgw_pubsub_push | 6 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_reshard.cc](../../src/rgw/driver/rados/rgw_reshard.cc#L1973) |
| 0146 | common · scrub_types、secret | 18 | [30 公共缓冲、编码与并发](30-buffers.md) | [strtol.cc](../../src/common/strtol.cc#L190) |
| 0147 | auth · Auth、AuthAuthorizeHandler | 18 | [15 认证、会话与授权](15-caps.md) | [AuthRegistry.cc](../../src/auth/AuthRegistry.cc#L238) |
| 0148 | librbd/image · CloneRequest、CreateRequest | 10 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [CreateRequest.cc](../../src/librbd/image/CreateRequest.cc#L137) |
| 0149 | osd · 纠删事务 · ECMsgTypes、ECOmapJournal | 6 | [12 纠删码读写和修复](12-erasure.md) | [ECTransaction.cc](../../src/osd/ECTransaction.cc#L863) |
| 0150 | rgw · rgw_coroutine、rgw_cors | 9 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_coroutine.cc](../../src/rgw/rgw_coroutine.cc#L810) |
| 0151 | common · cmdparse、cohort_lru | 9 | [30 公共缓冲、编码与并发](30-buffers.md) | [cmdparse.cc](../../src/common/cmdparse.cc#L101) |
| 0152 | mgr · 模块运行 · PyModule、PyModuleRegistry | 14 | [16 Manager 与集群调节](16-manager.md) | [PyModule.cc](../../src/mgr/PyModule.cc#L414) |
| 0153 | librbd/journal · CreateRequest、DemoteRequest | 16 | [19 块镜像与日志复制](19-mirror.md) | [Replay.cc](../../src/librbd/journal/Replay.cc#L1312) |
| 0154 | rgw · 请求分发 · rgw_rest_pubsub、rgw_rest_restore | 8 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_restore.cc](../../src/rgw/rgw_restore.cc#L542) |
| 0155 | pybind/mgr/volumes/fs · async_cloner、async_job、exception | 8 | [16 Manager 与集群调节](16-manager.md) | [volume.py](../../src/pybind/mgr/volumes/fs/volume.py#L96) |
| 0156 | common · OutputDataSocket、PluginRegistry | 16 | [30 公共缓冲、编码与并发](30-buffers.md) | [SubProcess.cc](../../src/common/SubProcess.cc#L373) |
| 0157 | include · 对象与协议 · blobhash、ceph_assert、ceph_features | 17 | [30 公共缓冲、编码与并发](30-buffers.md) | [object.cc](../../src/include/object.cc#L69) |
| 0158 | rgw · 身份与权限 · rgw_iam_policy、rgw_iam_policy_keywords | 3 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_iam_policy.cc](../../src/rgw/rgw_iam_policy.cc#L1655) |
| 0159 | crimson/os/seastore · 缓存与区间 · extent_placement_manager、lba_manager | 4 | [29 SeaStore 的事务与回收](29-seastore.md) | [extent_placement_manager.cc](../../src/crimson/os/seastore/extent_placement_manager.cc#L1238) |
| 0160 | rgw · 存储抽象 · rgw_sal_dbstore | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_dbstore.cc](../../src/rgw/rgw_sal_dbstore.cc#L1170) |
| 0161 | rgw · S3 接口 · rgw_auth_s3、rgw_cors_s3 | 6 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_auth_s3.cc](../../src/rgw/rgw_auth_s3.cc#L1853) |
| 0162 | pybind/mgr/rbd_support · __init__、cli、common | 9 | [16 Manager 与集群调节](16-manager.md) | [task.py](../../src/pybind/mgr/rbd_support/task.py#L226) |
| 0163 | librbd/deep_copy · Handler、ImageCopyRequest | 16 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [ObjectCopyRequest.cc](../../src/librbd/deep_copy/ObjectCopyRequest.cc#L807) |
| 0164 | mon · 订阅 · MonClient、MonSub | 4 | [14 集群映射变更与订阅](14-epochs.md) | [MonClient.cc](../../src/mon/MonClient.cc#L1620) |
| 0165 | librbd/cache/pwl · LogEntry、LogMap | 15 | [17 RBD 镜像读写与缓存](17-rbd.md) | [Request.cc](../../src/librbd/cache/pwl/Request.cc#L224) |
| 0166 | crimson/os/seastore/btree · fixed_kv_btree | 1 | [29 SeaStore 的事务与回收](29-seastore.md) | [fixed_kv_btree.h](../../src/crimson/os/seastore/btree/fixed_kv_btree.h#L2427) |
| 0167 | messages · MClientCapRelease、MClientCaps、MClientLease | 18 | [21 MDS 请求、缓存与锁](21-mds.md) | [MClientReply.h](../../src/messages/MClientReply.h#L237) |
| 0168 | mds · 异步清理 · DamageTable、PurgeQueue | 8 | [22 元数据日志与重放](22-journal.md) | [StrayManager.cc](../../src/mds/StrayManager.cc#L680) |
| 0169 | libcephfs_proxy · proxy_link、proxy_list | 9 | [20 CephFS 客户端和文件条带](20-striper.md) | [proxy_link.c](../../src/libcephfs_proxy/proxy_link.c#L424) |
| 0170 | journal · Entry、Future | 11 | [19 块镜像与日志复制](19-mirror.md) | [JournalPlayer.cc](../../src/journal/JournalPlayer.cc#L348) |
| 0171 | common · bit_vector、bloom_filter | 13 | [30 公共缓冲、编码与并发](30-buffers.md) | [ceph_fs.cc](../../src/common/ceph_fs.cc#L69) |
| 0172 | librados · 库入口 · librados_cxx | 1 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [librados_cxx.cc](../../src/librados/librados_cxx.cc#L3884) |
| 0173 | rgw/driver/rados · 多站复制 · rgw_sync_module_es_rest、rgw_sync_module_log | 10 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_sync_module_es_rest.cc](../../src/rgw/driver/rados/rgw_sync_module_es_rest.cc#L238) |
| 0174 | crimson/os/seastore/journal · circular_bounded_journal、circular_journal_space | 10 | [29 SeaStore 的事务与回收](29-seastore.md) | [record_submitter.cc](../../src/crimson/os/seastore/journal/record_submitter.cc#L360) |
| 0175 | crimson/os/seastore · 缓存与区间 · cached_extent、extent_pinboard | 4 | [29 SeaStore 的事务与回收](29-seastore.md) | [cached_extent.cc](../../src/crimson/os/seastore/cached_extent.cc#L327) |
| 0176 | crimson/os/seastore/lba · btree_lba_manager、lba_btree_node | 4 | [29 SeaStore 的事务与回收](29-seastore.md) | [lba_btree_node.h](../../src/crimson/os/seastore/lba/lba_btree_node.h#L390) |
| 0177 | common · 计数与日志 · debug、debug_level_guard | 18 | [30 公共缓冲、编码与并发](30-buffers.md) | [perf_counters.cc](../../src/common/perf_counters.cc#L658) |
| 0178 | rgw · 请求分发 · rgw_appmain、rgw_asio_client | 11 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_asio_frontend.cc](../../src/rgw/rgw_asio_frontend.cc#L792) |
| 0179 | pybind/mgr/nfs · __init__、cli、cluster | 6 | [16 Manager 与集群调节](16-manager.md) | [export.py](../../src/pybind/mgr/nfs/export.py#L261) |
| 0180 | common · 锁与等待 · AsyncOpTracker、AsyncReserver | 15 | [30 公共缓冲、编码与并发](30-buffers.md) | [Throttle.cc](../../src/common/Throttle.cc#L378) |
| 0181 | crimson/osd · 对象操作 · osd_operation_external_tracking、pg_backend | 3 | [28 Crimson 的分片执行](28-crimson.md) | [pg_backend.cc](../../src/crimson/osd/pg_backend.cc#L1096) |
| 0182 | rgw · 请求分发 · rgw_rest、rgw_rest_admin | 3 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest.cc](../../src/rgw/rgw_rest.cc#L2622) |
| 0183 | java/native · JniConstants、ScopedLocalRef | 4 | [20 CephFS 客户端和文件条带](20-striper.md) | [libcephfs_jni.cc](../../src/java/native/libcephfs_jni.cc#L883) |
| 0184 | mon · 选举与连通性 · ConnectionTracker、ElectionLogic | 6 | [13 Monitor 选举与 Paxos](13-quorum.md) | [ElectionLogic.cc](../../src/mon/ElectionLogic.cc#L240) |
| 0185 | librbd/operation · Request、ResizeRequest | 16 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [SnapshotCreateRequest.cc](../../src/librbd/operation/SnapshotCreateRequest.cc#L485) |
| 0186 | 入口 · ceph_fuse、libcephfs | 2 | [20 CephFS 客户端和文件条带](20-striper.md) | [ceph_fuse.cc](../../src/ceph_fuse.cc#L58) |
| 0187 | crimson/os/seastore/onode_manager/staged-fltree · node、node_delta_recorder | 3 | [29 SeaStore 的事务与回收](29-seastore.md) | [node.cc](../../src/crimson/os/seastore/onode_manager/staged-fltree/node.cc#L1082) |
| 0188 | crush · builder、crush | 9 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [builder.c](../../src/crush/builder.c#L526) |
| 0189 | rgw · ceph_fdb、librgw、rgw_aio | 14 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_arn.cc](../../src/rgw/rgw_arn.cc#L35) |
| 0190 | librbd/image · AttachChildRequest、AttachParentRequest | 16 | [17 RBD 镜像读写与缓存](17-rbd.md) | [RefreshParentRequest.cc](../../src/librbd/image/RefreshParentRequest.cc#L134) |
| 0191 | msg/async · Stack、Timeout | 12 | [04 消息传输与连接](04-messenger.md) | [frames_v2.cc](../../src/msg/async/frames_v2.cc#L230) |
| 0192 | librbd/io · AioCompletion、AsyncOperation | 18 | [17 RBD 镜像读写与缓存](17-rbd.md) | [AioCompletion.cc](../../src/librbd/io/AioCompletion.cc#L259) |
| 0193 | rgw/driver/rados · 存储服务 · rgw_cr_rados | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_cr_rados.cc](../../src/rgw/driver/rados/rgw_cr_rados.cc#L1087) |
| 0194 | rgw/fdb · query、scan、transaction | 3 | [25 对象网关写入与索引](25-put.md) | [scan.h](../../src/rgw/fdb/scan.h#L882) |
| 0195 | rgw/driver/rados · rgw_dedup_utils、rgw_etag_verifier | 8 | [25 对象网关写入与索引](25-put.md) | [rgw_dedup_utils.cc](../../src/rgw/driver/rados/rgw_dedup_utils.cc#L688) |
| 0196 | osd · ECTypes、ECUtil | 5 | [12 纠删码读写和修复](12-erasure.md) | [ECUtil.cc](../../src/osd/ECUtil.cc#L58) |
| 0197 | crimson/common · assert、auth_handler、buffer_io | 17 | [28 Crimson 的分片执行](28-crimson.md) | [errorator.h](../../src/crimson/common/errorator.h#L608) |
| 0198 | mon · CommandHandler、MonCommand | 10 | [13 Monitor 选举与 Paxos](13-quorum.md) | [MonitorBackup.cc](../../src/mon/MonitorBackup.cc#L33) |
| 0199 | os/bluestore · 分配 · Btree2Allocator、BtreeAllocator | 11 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [StupidAllocator.cc](../../src/os/bluestore/StupidAllocator.cc#L75) |
| 0200 | rgw · 身份与权限 · rgw_rest_role、rgw_rest_sts | 4 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest_role.cc](../../src/rgw/rgw_rest_role.cc#L274) |
| 0201 | librbd/io · ObjectRequest、QosImageDispatch | 10 | [17 RBD 镜像读写与缓存](17-rbd.md) | [ObjectRequest.cc](../../src/librbd/io/ObjectRequest.cc#L1005) |
| 0202 | mon · 共识 · ConfigMonitor、HealthMonitor | 4 | [14 集群映射变更与订阅](14-epochs.md) | [HealthMonitor.cc](../../src/mon/HealthMonitor.cc#L1271) |
| 0203 | include · error、errorcode32 | 5 | [30 公共缓冲、编码与并发](30-buffers.md) | [expected.hpp](../../src/include/expected.hpp#L1432) |
| 0204 | osd/scrubber · scrub_backend | 2 | [11 回填、快照清理与巡检](11-backfill.md) | [scrub_backend.cc](../../src/osd/scrubber/scrub_backend.cc#L2158) |
| 0205 | osdc · 条带与文件 · Filer、SplitOp | 4 | [20 CephFS 客户端和文件条带](20-striper.md) | [Filer.cc](../../src/osdc/Filer.cc#L86) |
| 0206 | msg · Connection、DispatchQueue | 8 | [04 消息传输与连接](04-messenger.md) | [Message.cc](../../src/msg/Message.cc#L335) |
| 0207 | msg/async/rdma · Infiniband、RDMAConnectedSocketImpl | 6 | [04 消息传输与连接](04-messenger.md) | [RDMAIWARPServerSocketImpl.cc](../../src/msg/async/rdma/RDMAIWARPServerSocketImpl.cc#L68) |
| 0208 | common · 校验和 · SloppyCRCMap、ceph_hash | 16 | [30 公共缓冲、编码与并发](30-buffers.md) | [crc32c_aarch64.c](../../src/common/crc32c_aarch64.c#L102) |
| 0209 | crimson/common · local_shared_foreign_ptr、log | 18 | [28 Crimson 的分片执行](28-crimson.md) | [metrics_helpers.h](../../src/crimson/common/metrics_helpers.h#L19) |
| 0210 | include/cephfs · ceph_ll_client、dump、json | 6 | [20 CephFS 客户端和文件条带](20-striper.md) | [json.h](../../src/include/cephfs/json.h#L41) |
| 0211 | rgw · 事件与日志 · rgw_log、rgw_mdlog_types | 7 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_log.h](../../src/rgw/rgw_log.h#L207) |
| 0212 | rgw/driver/rados · 身份与元数据 · account、group | 13 | [25 对象网关写入与索引](25-put.md) | [group.cc](../../src/rgw/driver/rados/group.cc#L206) |
| 0213 | common · 文件与设备 · admin_socket、admin_socket_client | 7 | [30 公共缓冲、编码与并发](30-buffers.md) | [admin_socket.cc](../../src/common/admin_socket.cc#L186) |
| 0214 | os/bluestore · 对象写入 · BlueStore | 1 | [08 对象事务与 BlueStore](08-bluestore.md) | [BlueStore.h](../../src/os/bluestore/BlueStore.h#L1492) |
| 0215 | mon · 共识 · MonitorDBStore、MonmapMonitor | 3 | [13 Monitor 选举与 Paxos](13-quorum.md) | [MonmapMonitor.cc](../../src/mon/MonmapMonitor.cc#L608) |
| 0216 | msg/async · ProtocolV1 | 2 | [04 消息传输与连接](04-messenger.md) | [ProtocolV1.cc](../../src/msg/async/ProtocolV1.cc#L2314) |
| 0217 | crimson/os/seastore/onode_manager/staged-fltree/stages · stage、stage_types | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [stage.h](../../src/crimson/os/seastore/onode_manager/staged-fltree/stages/stage.h#L792) |
| 0218 | rgw · 对象写入 · rgw_op | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_op.h](../../src/rgw/rgw_op.h#L3635) |
| 0219 | osd · 副本状态 · PeeringState | 1 | [10 Peering、日志与恢复](10-peering.md) | [PeeringState.h](../../src/osd/PeeringState.h#L367) |
| 0220 | mon · 共识 · AuthMonitor | 2 | [15 认证、会话与授权](15-caps.md) | [AuthMonitor.cc](../../src/mon/AuthMonitor.cc#L1901) |
| 0221 | common/async · async_call、async_cond、bind_handler | 18 | [30 公共缓冲、编码与并发](30-buffers.md) | [completion.h](../../src/common/async/completion.h#L123) |
| 0222 | msg/async · AsyncConnection、AsyncMessenger | 4 | [04 消息传输与连接](04-messenger.md) | [AsyncConnection.cc](../../src/msg/async/AsyncConnection.cc#L491) |
| 0223 | mds · 集群状态 · Beacon、FSMap | 6 | [23 目录迁移、快照和隔离](23-migration.md) | [Beacon.cc](../../src/mds/Beacon.cc#L376) |
| 0224 | rgw · 存储抽象 · rgw_sal、rgw_sal_config | 3 | [25 对象网关写入与索引](25-put.md) | [rgw_sal.cc](../../src/rgw/rgw_sal.cc#L87) |
| 0225 | crimson/osd · 放置组 · pg_activation_blocker、pg_interval_interrupt_condition | 15 | [28 Crimson 的分片执行](28-crimson.md) | [pg_map.cc](../../src/crimson/osd/pg_map.cc#L74) |
| 0226 | pybind/mgr/volumes/fs/operations/versions · __init__、auth_metadata、metadata_manager | 8 | [16 Manager 与集群调节](16-manager.md) | [subvolume_v2.py](../../src/pybind/mgr/volumes/fs/operations/versions/subvolume_v2.py#L20) |
| 0227 | tools/rbd_mirror/image_replayer · BootstrapRequest、CloseImageRequest | 18 | [19 块镜像与日志复制](19-mirror.md) | [CreateImageRequest.cc](../../src/tools/rbd_mirror/image_replayer/CreateImageRequest.cc#L278) |
| 0228 | os/bluestore · 分配 · Allocator、AllocatorBase | 10 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [BitmapFreelistManager.cc](../../src/os/bluestore/BitmapFreelistManager.cc#L476) |
| 0229 | common · 运行配置 · config、config_cacher | 14 | [30 公共缓冲、编码与并发](30-buffers.md) | [config.cc](../../src/common/config.cc#L1434) |
| 0230 | tools/rbd_mirror · LeaderWatcher、Mirror | 8 | [19 块镜像与日志复制](19-mirror.md) | [Mirror.cc](../../src/tools/rbd_mirror/Mirror.cc#L842) |
| 0231 | rgw · 身份与权限 · rgw_acl、rgw_acl_swift | 7 | [25 对象网关写入与索引](25-put.md) | [rgw_swift_auth.cc](../../src/rgw/rgw_swift_auth.cc#L868) |
| 0232 | librbd/image · RefreshRequest、SetFlagsRequest | 10 | [17 RBD 镜像读写与缓存](17-rbd.md) | [RefreshRequest.cc](../../src/librbd/image/RefreshRequest.cc#L1616) |
| 0233 | rgw · 存储抽象 · rgw_file_int | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_file_int.h](../../src/rgw/rgw_file_int.h#L1435) |
| 0234 | rgw · 存储抽象 · rgw_file | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_file.cc](../../src/rgw/rgw_file.cc#L206) |
| 0235 | libradosstriper · MultiAioCompletionImpl、RadosStriperImpl | 5 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [RadosStriperImpl.cc](../../src/libradosstriper/RadosStriperImpl.cc#L1999) |
| 0236 | journal · JournalRecorder、JournalTrimmer | 16 | [19 块镜像与日志复制](19-mirror.md) | [ObjectPlayer.cc](../../src/journal/ObjectPlayer.cc#L167) |
| 0237 | librbd/cache · ImageWriteback、ObjectCacherObjectDispatch | 15 | [17 RBD 镜像读写与缓存](17-rbd.md) | [WriteAroundObjectDispatch.cc](../../src/librbd/cache/WriteAroundObjectDispatch.cc#L344) |
| 0238 | mgr · 模块运行 · BaseMgrModule、BaseMgrStandbyModule | 8 | [16 Manager 与集群调节](16-manager.md) | [BaseMgrModule.cc](../../src/mgr/BaseMgrModule.cc#L1488) |
| 0239 | librbd/mirror · DemoteRequest、DisableRequest | 18 | [19 块镜像与日志复制](19-mirror.md) | [DisableRequest.cc](../../src/librbd/mirror/DisableRequest.cc#L259) |
| 0240 | rgw/lancedb-rgw-store/src · ffi、lib、provider | 4 | [25 对象网关写入与索引](25-put.md) | [store.rs](../../src/rgw/lancedb-rgw-store/src/store.rs#L695) |
| 0241 | mon · 共识 · MDSMonitor | 2 | [14 集群映射变更与订阅](14-epochs.md) | [MDSMonitor.cc](../../src/mon/MDSMonitor.cc#L1179) |
| 0242 | rgw/services · svc_bi_rados、svc_bucket | 12 | [25 对象网关写入与索引](25-put.md) | [svc_bucket_sobj.cc](../../src/rgw/services/svc_bucket_sobj.cc#L454) |
| 0243 | msg · Messenger、Policy | 9 | [04 消息传输与连接](04-messenger.md) | [msg_types.cc](../../src/msg/msg_types.cc#L134) |
| 0244 | crimson/os/seastore/omap_manager/log · log_manager、log_node | 4 | [29 SeaStore 的事务与回收](29-seastore.md) | [log_manager.cc](../../src/crimson/os/seastore/omap_manager/log/log_manager.cc#L98) |
| 0245 | librbd/mirror/snapshot · CreateNonPrimaryRequest、CreatePrimaryRequest | 18 | [19 块镜像与日志复制](19-mirror.md) | [CreatePrimaryRequest.cc](../../src/librbd/mirror/snapshot/CreatePrimaryRequest.cc#L215) |
| 0246 | tools/cephfs_mirror · Checkpoint、ClusterWatcher | 12 | [23 目录迁移、快照和隔离](23-migration.md) | [ClusterWatcher.cc](../../src/tools/cephfs_mirror/ClusterWatcher.cc#L82) |
| 0247 | crimson/os/seastore · backref_entry、laddr_interval_set、linked_tree_node | 9 | [29 SeaStore 的事务与回收](29-seastore.md) | [laddr_interval_set.h](../../src/crimson/os/seastore/laddr_interval_set.h#L709) |
| 0248 | rgw · 身份与权限 · rgw_rest_user_policy、rgw_role | 11 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_sts.cc](../../src/rgw/rgw_sts.cc#L47) |
| 0249 | rgw/fdb · base、content、conversion | 5 | [25 对象网关写入与索引](25-put.md) | [base.h](../../src/rgw/fdb/base.h#L2022) |
| 0250 | rgw/fdb · interface、interval | 2 | [25 对象网关写入与索引](25-put.md) | [interval.h](../../src/rgw/fdb/interval.h#L1293) |
| 0251 | rgw/driver/rados · rgw_dedup_cluster、rgw_dedup_epoch | 8 | [25 对象网关写入与索引](25-put.md) | [rgw_dedup_cluster.cc](../../src/rgw/driver/rados/rgw_dedup_cluster.cc#L1189) |
| 0252 | os/bluestore · 对象写入 · Compression、Writer | 4 | [08 对象事务与 BlueStore](08-bluestore.md) | [Compression.cc](../../src/os/bluestore/Compression.cc#L943) |
| 0253 | crimson/osd/osd_operations · pgpct_request、recovery_subrequest | 12 | [28 Crimson 的分片执行](28-crimson.md) | [scrub_events.cc](../../src/crimson/osd/osd_operations/scrub_events.cc#L468) |
| 0254 | rgw/services · svc_sys_obj_cache、svc_sys_obj_core | 8 | [25 对象网关写入与索引](25-put.md) | [svc_sys_obj_cache.cc](../../src/rgw/services/svc_sys_obj_cache.cc#L145) |
| 0255 | crimson/os/seastore · 磁盘与日志 · block_io_driver、device | 18 | [29 SeaStore 的事务与回收](29-seastore.md) | [record_scanner.cc](../../src/crimson/os/seastore/record_scanner.cc#L13) |
| 0256 | include/rbd · features、librbd | 3 | [17 RBD 镜像读写与缓存](17-rbd.md) | [librbd.hpp](../../src/include/rbd/librbd.hpp#L646) |
| 0257 | crimson/os/seastore/segment_manager · block、ephemeral | 6 | [29 SeaStore 的事务与回收](29-seastore.md) | [block.cc](../../src/crimson/os/seastore/segment_manager/block.cc#L792) |
| 0258 | rgw/driver/rados · 多站复制 · rgw_datalog、rgw_datalog_notify | 5 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_datalog.cc](../../src/rgw/driver/rados/rgw_datalog.cc#L1151) |
| 0259 | rgw · 数据格式 · rgw_crypt_sanitize、rgw_dencoder | 15 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_s3vector_filter.cc](../../src/rgw/rgw_s3vector_filter.cc#L444) |
| 0260 | rgw · 身份与权限 · rgw_keystone、rgw_keystone_scope | 14 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_ldap.cc](../../src/rgw/rgw_ldap.cc#L65) |
| 0261 | rgw/driver/dbstore/config · sqlite、sqlite_schema | 5 | [25 对象网关写入与索引](25-put.md) | [sqlite.cc](../../src/rgw/driver/dbstore/config/sqlite.cc#L2133) |
| 0262 | crimson/os/seastore/onode_manager/staged-fltree/stages · item_iterator_stage、key_layout | 8 | [29 SeaStore 的事务与回收](29-seastore.md) | [node_stage.cc](../../src/crimson/os/seastore/onode_manager/staged-fltree/stages/node_stage.cc#L343) |
| 0263 | crimson/osd · 服务分片 · shard_services | 2 | [28 Crimson 的分片执行](28-crimson.md) | [shard_services.cc](../../src/crimson/osd/shard_services.cc#L1468) |
| 0264 | cls/rgw · cls_rgw_ops | 2 | [27 对象类与服务端扩展](27-cls.md) | [cls_rgw_ops.h](../../src/cls/rgw/cls_rgw_ops.h#L165) |
| 0265 | cls/rbd · cls_rbd_ops、cls_rbd_types | 3 | [27 对象类与服务端扩展](27-cls.md) | [cls_rbd_types.cc](../../src/cls/rbd/cls_rbd_types.cc#L483) |
| 0266 | mds · cephfs_features、fscrypt | 7 | [21 MDS 请求、缓存与锁](21-mds.md) | [mdstypes.cc](../../src/mds/mdstypes.cc#L777) |
| 0267 | mgr · 模块运行 · ActivePyModule、ActivePyModules | 4 | [16 Manager 与集群调节](16-manager.md) | [ActivePyModules.cc](../../src/mgr/ActivePyModules.cc#L291) |
| 0268 | client · Client | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [Client.h](../../src/client/Client.h#L476) |
| 0269 | rgw · rgw_es_query、rgw_flight | 8 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_flight.cc](../../src/rgw/rgw_flight.cc#L773) |
| 0270 | tools/rbd_nbd · nbd-netlink、rbd-nbd | 2 | [17 RBD 镜像读写与缓存](17-rbd.md) | [rbd-nbd.cc](../../src/tools/rbd_nbd/rbd-nbd.cc#L2085) |
| 0271 | common · 运行配置 · ConfUtils、ContextCompletion | 10 | [30 公共缓冲、编码与并发](30-buffers.md) | [ConfUtils.cc](../../src/common/ConfUtils.cc#L171) |
| 0272 | cls/rgw · cls_rgw_types | 2 | [27 对象类与服务端扩展](27-cls.md) | [cls_rgw_types.cc](../../src/cls/rgw/cls_rgw_types.cc#L405) |
| 0273 | common · 缓冲与编码 · buffer、buffer_instrumentation | 2 | [30 公共缓冲、编码与并发](30-buffers.md) | [buffer.cc](../../src/common/buffer.cc#L1615) |
| 0274 | neorados · RADOS、RADOSImpl | 3 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [RADOS.cc](../../src/neorados/RADOS.cc#L1005) |
| 0275 | crimson/os/seastore/omap_manager/btree · btree_omap_manager、omap_btree_node | 6 | [29 SeaStore 的事务与回收](29-seastore.md) | [omap_btree_node_impl.cc](../../src/crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.cc#L391) |
| 0276 | mds · 元数据表 · InoTable、MDSTable | 8 | [22 元数据日志与重放](22-journal.md) | [OpenFileTable.cc](../../src/mds/OpenFileTable.cc#L992) |
| 0277 | os/memstore · MemStore、PageSet | 3 | [08 对象事务与 BlueStore](08-bluestore.md) | [MemStore.cc](../../src/os/memstore/MemStore.cc#L829) |
| 0278 | 入口 · SimpleRADOSStriper、libcephsqlite | 3 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [SimpleRADOSStriper.cc](../../src/SimpleRADOSStriper.cc#L1182) |
| 0279 | os/bluestore · 分配 · fastbmap_allocator_impl、simple_bitmap | 4 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [fastbmap_allocator_impl.cc](../../src/os/bluestore/fastbmap_allocator_impl.cc#L392) |
| 0280 | rgw/driver/rados · 身份与元数据 · role、roles | 12 | [25 对象网关写入与索引](25-put.md) | [topic_migration.cc](../../src/rgw/driver/rados/topic_migration.cc#L59) |
| 0281 | client · FSCrypt、ObjecterWriteback | 9 | [20 CephFS 客户端和文件条带](20-striper.md) | [FSCrypt.cc](../../src/client/FSCrypt.cc#L1142) |
| 0282 | include · 容器和引用 · Context、bitmapper、btree_map | 11 | [30 公共缓冲、编码与并发](30-buffers.md) | [compact_set.h](../../src/include/compact_set.h#L23) |
| 0283 | client · 挂载与 FUSE · fuse_ll、ioctl | 5 | [20 CephFS 客户端和文件条带](20-striper.md) | [fuse_ll.cc](../../src/client/fuse_ll.cc#L1162) |
| 0284 | mon · 共识 · MgrMonitor、MgrStatMonitor | 4 | [14 集群映射变更与订阅](14-epochs.md) | [MgrMonitor.cc](../../src/mon/MgrMonitor.cc#L1439) |
| 0285 | mds · 静默与隔离 · MDSRankQuarantine、MDSRankQuiesce、QuarantineManager | 8 | [23 目录迁移、快照和隔离](23-migration.md) | [MDSRankQuiesce.cc](../../src/mds/MDSRankQuiesce.cc#L541) |
| 0286 | tools/immutable_object_cache · CacheClient、CacheController | 18 | [17 RBD 镜像读写与缓存](17-rbd.md) | [CacheClient.cc](../../src/tools/immutable_object_cache/CacheClient.cc#L382) |
| 0287 | osd · OSD | 1 | [05 OSD 接入与调度](05-dispatch.md) | [OSD.h](../../src/osd/OSD.h#L100) |
| 0288 | include · CompatSet、Distribution、addr_parsing | 18 | [30 公共缓冲、编码与并发](30-buffers.md) | [any.h](../../src/include/any.h#L110) |
| 0289 | librbd/api · Mirror | 2 | [19 块镜像与日志复制](19-mirror.md) | [Mirror.cc](../../src/librbd/api/Mirror.cc#L1336) |
| 0290 | osd/scrubber · PrimaryLogScrub、ScrubStore | 8 | [11 回填、快照清理与巡检](11-backfill.md) | [PrimaryLogScrub.cc](../../src/osd/scrubber/PrimaryLogScrub.cc#L201) |
| 0291 | cls/journal · cls_journal、cls_journal_client | 6 | [27 对象类与服务端扩展](27-cls.md) | [cls_journal.cc](../../src/cls/journal/cls_journal.cc#L140) |
| 0292 | msg/async · Event、EventEpoll | 14 | [04 消息传输与连接](04-messenger.md) | [Event.cc](../../src/msg/async/Event.cc#L136) |
| 0293 | blk/kernel · KernelDevice、io_uring | 4 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [KernelDevice.cc](../../src/blk/kernel/KernelDevice.cc#L201) |
| 0294 | rgw · 桶与索引 · rgw_bucket、rgw_bucket_encryption | 10 | [25 对象网关写入与索引](25-put.md) | [rgw_bucket.cc](../../src/rgw/rgw_bucket.cc#L154) |
| 0295 | mds · 会话与权限 · SessionMap | 2 | [21 MDS 请求、缓存与锁](21-mds.md) | [SessionMap.cc](../../src/mds/SessionMap.cc#L548) |
| 0296 | dmclock/src · dmclock_client、dmclock_recs、dmclock_server | 5 | [05 OSD 接入与调度](05-dispatch.md) | [dmclock_server.h](../../src/dmclock/src/dmclock_server.h#L1115) |
| 0297 | osdc · 日志 · Journaler | 2 | [20 CephFS 客户端和文件条带](20-striper.md) | [Journaler.cc](../../src/osdc/Journaler.cc#L853) |
| 0298 | common · 缓冲与编码 · Formatter、HTMLFormatter | 14 | [30 公共缓冲、编码与并发](30-buffers.md) | [TableFormatter.cc](../../src/common/TableFormatter.cc#L387) |
| 0299 | common · dns_resolve、dout | 18 | [30 公共缓冲、编码与并发](30-buffers.md) | [dns_resolve.cc](../../src/common/dns_resolve.cc#L317) |
| 0300 | rgw · rgw_s3vector_background、rgw_signal | 4 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_s3vector_background.cc](../../src/rgw/rgw_s3vector_background.cc#L1137) |
| 0301 | rgw · 身份与权限 · rgw_rest_iam_user、rgw_rest_oidc_provider | 4 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest_oidc_provider.cc](../../src/rgw/rgw_rest_oidc_provider.cc#L209) |
| 0302 | mgr · 性能信息 · MDSPerfMetricCollector、MDSPerfMetricTypes | 13 | [16 Manager 与集群调节](16-manager.md) | [MetricCollector.cc](../../src/mgr/MetricCollector.cc#L181) |
| 0303 | osd · 操作上下文 · PrimaryLogPG | 1 | [06 主 PG 的读写、版本和去重](06-primary.md) | [PrimaryLogPG.h](../../src/osd/PrimaryLogPG.h#L67) |
| 0304 | mds · 迁移与均衡 · MDBalancer、Mantle | 4 | [23 目录迁移、快照和隔离](23-migration.md) | [MDBalancer.cc](../../src/mds/MDBalancer.cc#L1426) |
| 0305 | rgw · 请求分发 · rgw_client_io_filters、rgw_cors_swift、rgw_cr_rest | 9 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_cr_rest.cc](../../src/rgw/rgw_cr_rest.cc#L376) |
| 0306 | librbd/journal · ResetRequest、StandardPolicy | 9 | [19 块镜像与日志复制](19-mirror.md) | [Types.cc](../../src/librbd/journal/Types.cc#L525) |
| 0307 | cls/user · cls_user、cls_user_client | 7 | [27 对象类与服务端扩展](27-cls.md) | [cls_user.cc](../../src/cls/user/cls_user.cc#L559) |
| 0308 | mon · 文件系统 · FSCommands | 2 | [14 集群映射变更与订阅](14-epochs.md) | [FSCommands.cc](../../src/mon/FSCommands.cc#L2279) |
| 0309 | rgw · 身份与权限 · rgw_rest_iam_group | 2 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest_iam_group.cc](../../src/rgw/rgw_rest_iam_group.cc#L730) |
| 0310 | pybind/mgr/nfs · ganesha_conf、ganesha_raw_conf、module | 6 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/nfs/module.py#L134) |
| 0311 | mds · 集群状态 · MDSMap | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [MDSMap.cc](../../src/mds/MDSMap.cc#L962) |
| 0312 | librbd · 镜像变更 · Operations | 2 | [17 RBD 镜像读写与缓存](17-rbd.md) | [Operations.cc](../../src/librbd/Operations.cc#L1754) |
| 0313 | mon · 共识 · KVMonitor、LogMonitor | 4 | [14 集群映射变更与订阅](14-epochs.md) | [LogMonitor.cc](../../src/mon/LogMonitor.cc#L965) |
| 0314 | common · CDC、CanHasPrint | 18 | [30 公共缓冲、编码与并发](30-buffers.md) | [FastCDC.cc](../../src/common/FastCDC.cc#L130) |
| 0315 | os/bluestore · OnodeScan、Recovery | 2 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [Recovery.cc](../../src/os/bluestore/Recovery.cc#L643) |
| 0316 | osd · 快照 · SnapMapReaderI、SnapMapper | 4 | [11 回填、快照清理与巡检](11-backfill.md) | [SnapMapper.cc](../../src/osd/SnapMapper.cc#L1297) |
| 0317 | mgr · 服务与会话 · MgrCommands、MgrContext、MgrMapCache | 11 | [16 Manager 与集群调节](16-manager.md) | [MgrStandby.cc](../../src/mgr/MgrStandby.cc#L534) |
| 0318 | crimson/osd · acked_peers、attr_cache_update | 10 | [28 Crimson 的分片执行](28-crimson.md) | [attr_cache_update.cc](../../src/crimson/osd/attr_cache_update.cc#L14) |
| 0319 | include/neorados · RADOS、RADOS_Decodable | 2 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [RADOS.hpp](../../src/include/neorados/RADOS.hpp#L1636) |
| 0320 | global · global_context、global_init | 9 | [30 公共缓冲、编码与并发](30-buffers.md) | [global_init.cc](../../src/global/global_init.cc#L236) |
| 0321 | librbd/object_map · CreateRequest、DiffRequest | 18 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [DiffRequest.cc](../../src/librbd/object_map/DiffRequest.cc#L98) |
| 0322 | librbd · 镜像上下文 · ConfigWatcher、ImageWatcher | 4 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [ImageWatcher.cc](../../src/librbd/ImageWatcher.cc#L1813) |
| 0323 | rgw · 数据格式 · rgw_cache、rgw_cache_driver | 10 | [25 对象网关写入与索引](25-put.md) | [rgw_compression.h](../../src/rgw/rgw_compression.h#L175) |
| 0324 | rgw/driver/rados · 存储服务 · rgw_gc、rgw_gc_log | 5 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_gc.cc](../../src/rgw/driver/rados/rgw_gc.cc#L156) |
| 0325 | crimson/osd/scrub · scrub_validator | 2 | [28 Crimson 的分片执行](28-crimson.md) | [scrub_validator.cc](../../src/crimson/osd/scrub/scrub_validator.cc#L833) |
| 0326 | rgw · 存储抽象 · rgw_sal_wrapper | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_wrapper.cc](../../src/rgw/rgw_sal_wrapper.cc#L1666) |
| 0327 | rgw/driver/rados · 存储服务 · rgw_rados | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_rados.h](../../src/rgw/driver/rados/rgw_rados.h#L2241) |
| 0328 | librbd/cache/pwl/ssd · Builder、LogEntry | 12 | [17 RBD 镜像读写与缓存](17-rbd.md) | [WriteLog.cc](../../src/librbd/cache/pwl/ssd/WriteLog.cc#L875) |
| 0329 | cls/fifo · cls_fifo、cls_fifo_ops、cls_fifo_types | 3 | [27 对象类与服务端扩展](27-cls.md) | [cls_fifo.cc](../../src/cls/fifo/cls_fifo.cc#L556) |
| 0330 | common · 校验和 · crc32c_s390x、crc32c_s390x_vx-insn | 5 | [30 公共缓冲、编码与并发](30-buffers.md) | [sctp_crc32.c](../../src/common/sctp_crc32.c#L519) |
| 0331 | crush · CrushCompiler、CrushLocation | 5 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [CrushCompiler.cc](../../src/crush/CrushCompiler.cc#L953) |
| 0332 | tools/rbd_mirror/image_deleter · SnapshotPurgeRequest、TrashMoveRequest | 9 | [19 块镜像与日志复制](19-mirror.md) | [SnapshotPurgeRequest.cc](../../src/tools/rbd_mirror/image_deleter/SnapshotPurgeRequest.cc#L140) |
| 0333 | msg/async/dpdk · IP、IPChecksum | 8 | [04 消息传输与连接](04-messenger.md) | [IP.cc](../../src/msg/async/dpdk/IP.cc#L170) |
| 0334 | librbd · internal | 2 | [17 RBD 镜像读写与缓存](17-rbd.md) | [internal.cc](../../src/librbd/internal.cc#L739) |
| 0335 | erasure-code/shec · ErasureCodePluginShec、ErasureCodeShec | 7 | [12 纠删码读写和修复](12-erasure.md) | [ErasureCodeShec.cc](../../src/erasure-code/shec/ErasureCodeShec.cc#L947) |
| 0336 | erasure-code · ErasureCode、ErasureCodeInterface | 5 | [12 纠删码读写和修复](12-erasure.md) | [ErasureCode.cc](../../src/erasure-code/ErasureCode.cc#L97) |
| 0337 | kv/rocksdb_cache · BinnedLRUCache、ShardedCache | 4 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [ShardedCache.cc](../../src/kv/rocksdb_cache/ShardedCache.cc#L95) |
| 0338 | mds · 异步清理 · ScrubHeader、ScrubStack | 3 | [23 目录迁移、快照和隔离](23-migration.md) | [ScrubStack.cc](../../src/mds/ScrubStack.cc#L1257) |
| 0339 | cls/lock · cls_lock、cls_lock_client | 7 | [27 对象类与服务端扩展](27-cls.md) | [cls_lock.cc](../../src/cls/lock/cls_lock.cc#L768) |
| 0340 | librbd/exclusive_lock · AutomaticPolicy、ImageDispatch | 15 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [ImageDispatch.cc](../../src/librbd/exclusive_lock/ImageDispatch.cc#L278) |
| 0341 | librados · 集群连接 · RadosClient、librados_asio | 3 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [RadosClient.cc](../../src/librados/RadosClient.cc#L256) |
| 0342 | client · 文件标识 · ClientSnapRealm、Dentry | 11 | [20 CephFS 客户端和文件条带](20-striper.md) | [Inode.cc](../../src/client/Inode.cc#L927) |
| 0343 | pybind/mgr/volumes/fs/operations · access、charmap_util、clone_index | 14 | [16 Manager 与集群调节](16-manager.md) | [group.py](../../src/pybind/mgr/volumes/fs/operations/group.py#L19) |
| 0344 | librbd/crypto · CryptoContextPool、CryptoInterface | 16 | [17 RBD 镜像读写与缓存](17-rbd.md) | [LoadRequest.cc](../../src/librbd/crypto/LoadRequest.cc#L128) |
| 0345 | rgw/driver/rados · 存储服务 · rgw_d3n_datacache、rgw_dedup_store | 4 | [25 对象网关写入与索引](25-put.md) | [rgw_d3n_datacache.h](../../src/rgw/driver/rados/rgw_d3n_datacache.h#L232) |
| 0346 | mds · 快照 · SnapClient、SnapRealm | 6 | [23 目录迁移、快照和隔离](23-migration.md) | [SnapClient.cc](../../src/mds/SnapClient.cc#L56) |
| 0347 | common/win32 · SubProcess、blkdev、dlfcn | 13 | [30 公共缓冲、编码与并发](30-buffers.md) | [SubProcess.cc](../../src/common/win32/SubProcess.cc#L208) |
| 0348 | osd · 路由视图 · OSDMap | 1 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [OSDMap.h](../../src/osd/OSDMap.h#L337) |
| 0349 | mon · 选举与连通性 · MonMap | 2 | [13 Monitor 选举与 Paxos](13-quorum.md) | [MonMap.cc](../../src/mon/MonMap.cc#L477) |
| 0350 | crimson/os/cyanstore · cyan_collection、cyan_object | 6 | [29 SeaStore 的事务与回收](29-seastore.md) | [cyan_store.cc](../../src/crimson/os/cyanstore/cyan_store.cc#L700) |
| 0351 | include · sha_digest、shard_id | 14 | [30 公共缓冲、编码与并发](30-buffers.md) | [utime.cc](../../src/include/utime.cc#L188) |
| 0352 | rgw · 身份与权限 · rgw_auth_filters、rgw_auth_keystone | 6 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_auth_keystone.cc](../../src/rgw/rgw_auth_keystone.cc#L295) |
| 0353 | log · Entry、Log | 6 | [30 公共缓冲、编码与并发](30-buffers.md) | [Log.cc](../../src/log/Log.cc#L495) |
| 0354 | pybind/mgr/mirroring/fs · blocklist、checkpoint、exception | 6 | [16 Manager 与集群调节](16-manager.md) | [snapshot_mirror.py](../../src/pybind/mgr/mirroring/fs/snapshot_mirror.py#L574) |
| 0355 | rgw · 请求分发 · rgw_d3n_cacherequest、rgw_rest_bucket_logging | 11 | [25 对象网关写入与索引](25-put.md) | [rgw_rest_vector_bucket.cc](../../src/rgw/rgw_rest_vector_bucket.cc#L40) |
| 0356 | tools/rbd_ggate · Driver、Request | 12 | [17 RBD 镜像读写与缓存](17-rbd.md) | [main.cc](../../src/tools/rbd_ggate/main.cc#L401) |
| 0357 | crush · CrushWrapper | 1 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [CrushWrapper.h](../../src/crush/CrushWrapper.h#L56) |
| 0358 | dokan · ceph_dokan、dbg | 7 | [20 CephFS 客户端和文件条带](20-striper.md) | [ceph_dokan.cc](../../src/dokan/ceph_dokan.cc#L164) |
| 0359 | mds · 目录缓存 · MDCache | 1 | [21 MDS 请求、缓存与锁](21-mds.md) | [MDCache.h](../../src/mds/MDCache.h#L177) |
| 0360 | pybind/mgr/balancer · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/balancer/module.py#L828) |
| 0361 | mount · canonicalize、conf、mount.ceph | 5 | [20 CephFS 客户端和文件条带](20-striper.md) | [mount.ceph.c](../../src/mount/mount.ceph.c#L581) |
| 0362 | rgw/driver/rados · 存储服务 · rgw_rest_log | 2 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_rest_log.cc](../../src/rgw/driver/rados/rgw_rest_log.cc#L1326) |
| 0363 | rgw · 事件与日志 · rgw_bucket_logging、rgw_bucket_logging_types | 3 | [25 对象网关写入与索引](25-put.md) | [rgw_bucket_logging.cc](../../src/rgw/rgw_bucket_logging.cc#L655) |
| 0364 | rgw/driver/posix · bucket_cache、lmdb-safe-global | 8 | [25 对象网关写入与索引](25-put.md) | [bucket_cache.h](../../src/rgw/driver/posix/bucket_cache.h#L699) |
| 0365 | osd/scheduler · OpScheduler、OpSchedulerItem | 6 | [05 OSD 接入与调度](05-dispatch.md) | [mClockScheduler.cc](../../src/osd/scheduler/mClockScheduler.cc#L237) |
| 0366 | neorados/cls · common、fifo、log | 5 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [sem_set.h](../../src/neorados/cls/sem_set.h#L289) |
| 0367 | mds/events · ECommitted、EExport、EFragment | 18 | [22 元数据日志与重放](22-journal.md) | [EMetaBlob.h](../../src/mds/events/EMetaBlob.h#L52) |
| 0368 | librbd · 镜像上下文 · Utils、WatchNotifyTypes | 4 | [17 RBD 镜像读写与缓存](17-rbd.md) | [WatchNotifyTypes.cc](../../src/librbd/WatchNotifyTypes.cc#L413) |
| 0369 | crimson/os/seastore/omap_manager/btree · string_kv_node_layout | 1 | [29 SeaStore 的事务与回收](29-seastore.md) | [string_kv_node_layout.h](../../src/crimson/os/seastore/omap_manager/btree/string_kv_node_layout.h#L983) |
| 0370 | osd · 请求生命周期 · OSDCap、OpRequest | 6 | [05 OSD 接入与调度](05-dispatch.md) | [OSDCap.cc](../../src/osd/OSDCap.cc#L508) |
| 0371 | rgw/driver/posix · rgw_standalone、unordered_dense | 2 | [25 对象网关写入与索引](25-put.md) | [unordered_dense.h](../../src/rgw/driver/posix/unordered_dense.h#L417) |
| 0372 | neorados/cls/fifo/detail · fifo | 1 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [fifo.h](../../src/neorados/cls/fifo/detail/fifo.h#L1398) |
| 0373 | crimson/mon · MonClient | 2 | [28 Crimson 的分片执行](28-crimson.md) | [MonClient.cc](../../src/crimson/mon/MonClient.cc#L876) |
| 0374 | messages · MBackfillReserve、MCacheExpire、MCommand | 18 | [04 消息传输与连接](04-messenger.md) | [MBackfillReserve.h](../../src/messages/MBackfillReserve.h#L68) |
| 0375 | rgw · 计费与限流 · rgw_quota、rgw_quota_types | 5 | [25 对象网关写入与索引](25-put.md) | [rgw_usage.cc](../../src/rgw/rgw_usage.cc#L34) |
| 0376 | java/java/com/ceph/fs · CephAlreadyMountedException、CephFileAlreadyExistsException、CephFileExtent | 10 | [20 CephFS 客户端和文件条带](20-striper.md) | [CephStat.java](../../src/java/java/com/ceph/fs/CephStat.java#L64) |
| 0377 | messages · MOSDPGBackfill、MOSDPGBackfillRemove、MOSDPGCreate2 | 18 | [10 Peering、日志与恢复](10-peering.md) | [MOSDPGInfo2.h](../../src/messages/MOSDPGInfo2.h#L65) |
| 0378 | librbd/io · SimpleSchedulerObjectDispatch、TypeTraits | 7 | [17 RBD 镜像读写与缓存](17-rbd.md) | [SimpleSchedulerObjectDispatch.cc](../../src/librbd/io/SimpleSchedulerObjectDispatch.cc#L75) |
| 0379 | rgw · 对象写入 · rgw_multipart_meta_filter、rgw_obj_manifest | 8 | [25 对象网关写入与索引](25-put.md) | [rgw_obj_manifest.cc](../../src/rgw/rgw_obj_manifest.cc#L11) |
| 0380 | tools/rbd_mirror · RemotePoolPoller、ServiceDaemon | 11 | [19 块镜像与日志复制](19-mirror.md) | [ServiceDaemon.cc](../../src/tools/rbd_mirror/ServiceDaemon.cc#L352) |
| 0381 | messages · MMDSFragmentNotifyAck、MMDSLoadTargets、MMDSMap | 17 | [21 MDS 请求、缓存与锁](21-mds.md) | [MMDSScrubStats.h](../../src/messages/MMDSScrubStats.h#L135) |
| 0382 | mds · 静默与隔离 · QuiesceDbManager | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [QuiesceDbManager.cc](../../src/mds/QuiesceDbManager.cc#L887) |
| 0383 | librbd/operation · SnapshotUnprotectRequest、SparsifyRequest | 6 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [TrimRequest.cc](../../src/librbd/operation/TrimRequest.cc#L276) |
| 0384 | common · 授权与地址 · addr_parsing、ceph_crypto | 8 | [30 公共缓冲、编码与并发](30-buffers.md) | [pick_address.cc](../../src/common/pick_address.cc#L681) |
| 0385 | rgw · 身份与权限 · rgw_sync_policy | 2 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_sync_policy.cc](../../src/rgw/rgw_sync_policy.cc#L500) |
| 0386 | tools/rbd_mirror/image_map · LoadRequest、Policy | 12 | [19 块镜像与日志复制](19-mirror.md) | [Policy.cc](../../src/tools/rbd_mirror/image_map/Policy.cc#L285) |
| 0387 | cls/2pc_queue · cls_2pc_queue、cls_2pc_queue_client | 6 | [27 对象类与服务端扩展](27-cls.md) | [cls_2pc_queue.cc](../../src/cls/2pc_queue/cls_2pc_queue.cc#L178) |
| 0388 | messages · MMonCommand、MMonCommandAck、MMonElection | 18 | [14 集群映射变更与订阅](14-epochs.md) | [MMonElection.h](../../src/messages/MMonElection.h#L144) |
| 0389 | osd · BloomHitSet、ExplicitHashHitSet、ExplicitObjectHitSet | 7 | [11 回填、快照清理与巡检](11-backfill.md) | [BloomHitSet.h](../../src/osd/BloomHitSet.h#L24) |
| 0390 | rgw/driver/posix · rgw_sal_posix | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_posix.h](../../src/rgw/driver/posix/rgw_sal_posix.h#L713) |
| 0391 | os/bluestore · 文件系统 · BlueFS | 1 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [BlueFS.h](../../src/os/bluestore/BlueFS.h#L1632) |
| 0392 | messages · MOSDPGReadyToMerge、MOSDPGRecoveryDelete、MOSDPGRecoveryDeleteReply | 14 | [10 Peering、日志与恢复](10-peering.md) | [MOSDPGUpdateLogMissing.h](../../src/messages/MOSDPGUpdateLogMissing.h#L89) |
| 0393 | librbd/crypto/luks · FlattenRequest、FormatRequest | 12 | [17 RBD 镜像读写与缓存](17-rbd.md) | [FormatRequest.cc](../../src/librbd/crypto/luks/FormatRequest.cc#L46) |
| 0394 | mds · 集群状态 · MDSDaemon | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [MDSDaemon.cc](../../src/mds/MDSDaemon.cc#L325) |
| 0395 | crimson/net · Connection、Dispatcher、Errors | 10 | [28 Crimson 的分片执行](28-crimson.md) | [FrameAssemblerV2.cc](../../src/crimson/net/FrameAssemblerV2.cc#L492) |
| 0396 | rgw · 计费与限流 · rgw_dmclock、rgw_dmclock_scheduler、rgw_dmclock_scheduler_ctx | 7 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_ratelimit.h](../../src/rgw/rgw_ratelimit.h#L204) |
| 0397 | common/async/detail · call_once、co_spawn_group、co_throttle_impl | 7 | [30 公共缓冲、编码与并发](30-buffers.md) | [co_throttle_impl.h](../../src/common/async/detail/co_throttle_impl.h#L225) |
| 0398 | osd · 操作上下文 · Watch、object_state | 6 | [06 主 PG 的读写、版本和去重](06-primary.md) | [osd_op_util.cc](../../src/osd/osd_op_util.cc#L164) |
| 0399 | mon · 共识 · PaxosService | 2 | [13 Monitor 选举与 Paxos](13-quorum.md) | [PaxosService.cc](../../src/mon/PaxosService.cc#L52) |
| 0400 | erasure-code/isa · ErasureCodeIsa、ErasureCodeIsaTableCache | 6 | [12 纠删码读写和修复](12-erasure.md) | [ErasureCodeIsa.cc](../../src/erasure-code/isa/ErasureCodeIsa.cc#L210) |
| 0401 | librbd/api · Group | 2 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [Group.cc](../../src/librbd/api/Group.cc#L1136) |
| 0402 | rgw/driver/rados/config · period、period_config、realm | 7 | [26 网关多站点同步与回收](26-multisite.md) | [realm.cc](../../src/rgw/driver/rados/config/realm.cc#L223) |
| 0403 | messages · MNVMeofGwBeacon、MNVMeofGwMap、MPing | 17 | [04 消息传输与连接](04-messenger.md) | [MNVMeofGwBeacon.h](../../src/messages/MNVMeofGwBeacon.h#L61) |
| 0404 | erasure-code/lrc · ErasureCodeLrc、ErasureCodePluginLrc | 4 | [12 纠删码读写和修复](12-erasure.md) | [ErasureCodeLrc.cc](../../src/erasure-code/lrc/ErasureCodeLrc.cc#L747) |
| 0405 | crimson/osd · 放置组 · backfill_facades、backfill_state | 3 | [28 Crimson 的分片执行](28-crimson.md) | [backfill_state.cc](../../src/crimson/osd/backfill_state.cc#L481) |
| 0406 | mds · 请求执行 · BatchOp、MDSMetaRequest | 6 | [21 MDS 请求、缓存与锁](21-mds.md) | [Mutation.cc](../../src/mds/Mutation.cc#L178) |
| 0407 | common · numa、openssl_opts_handler | 18 | [30 公共缓冲、编码与并发](30-buffers.md) | [run_cmd.cc](../../src/common/run_cmd.cc#L32) |
| 0408 | os/bluestore · 对象写入 · BlueStore_components、BlueStore_fwd | 4 | [08 对象事务与 BlueStore](08-bluestore.md) | [BlueStore_components.cc](../../src/os/bluestore/BlueStore_components.cc#L55) |
| 0409 | mon · 共识 · OSDMonitor | 1 | [14 集群映射变更与订阅](14-epochs.md) | [OSDMonitor.h](../../src/mon/OSDMonitor.h#L964) |
| 0410 | cls/rgw · cls_rgw_client、cls_rgw_const | 3 | [27 对象类与服务端扩展](27-cls.md) | [cls_rgw_client.h](../../src/cls/rgw/cls_rgw_client.h#L111) |
| 0411 | crimson/os/alienstore · alien_collection、alien_log | 8 | [29 SeaStore 的事务与回收](29-seastore.md) | [alien_store.cc](../../src/crimson/os/alienstore/alien_store.cc#L129) |
| 0412 | rgw/driver/rados · 存储服务 · rgw_sal_rados | 1 | [25 对象网关写入与索引](25-put.md) | [rgw_sal_rados.h](../../src/rgw/driver/rados/rgw_sal_rados.h#L182) |
| 0413 | osdc/crimson_core_route · session_routes | 2 | [02 Objecter 路由、重发与响应](02-objecter.md) | [session_routes.cc](../../src/osdc/crimson_core_route/session_routes.cc#L223) |
| 0414 | cls/lua · cls_lua、cls_lua_client | 6 | [27 对象类与服务端扩展](27-cls.md) | [cls_lua.cc](../../src/cls/lua/cls_lua.cc#L1029) |
| 0415 | rgw/services · svc_sync_modules、svc_tier_rados | 7 | [26 网关多站点同步与回收](26-multisite.md) | [svc_zone.cc](../../src/rgw/services/svc_zone.cc#L289) |
| 0416 | include/cephfs · types | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [types.h](../../src/include/cephfs/types.h#L1471) |
| 0417 | erasure-code/jerasure · ErasureCodeJerasure、ErasureCodePluginJerasure | 6 | [12 纠删码读写和修复](12-erasure.md) | [ErasureCodeJerasure.cc](../../src/erasure-code/jerasure/ErasureCodeJerasure.cc#L238) |
| 0418 | mon · MonCap、Session | 3 | [15 认证、会话与授权](15-caps.md) | [MonCap.cc](../../src/mon/MonCap.cc#L185) |
| 0419 | crimson/osd · 服务分片 · heartbeat | 2 | [28 Crimson 的分片执行](28-crimson.md) | [heartbeat.cc](../../src/crimson/osd/heartbeat.cc#L411) |
| 0420 | mds · 目录缓存 · CInode | 1 | [21 MDS 请求、缓存与锁](21-mds.md) | [CInode.h](../../src/mds/CInode.h#L337) |
| 0421 | mon · 网关 · NVMeofGwSerialize、NVMeofGwTypes | 2 | [14 集群映射变更与订阅](14-epochs.md) | [NVMeofGwSerialize.h](../../src/mon/NVMeofGwSerialize.h#L667) |
| 0422 | libcephfs_proxy · libcephfs_proxy | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [libcephfs_proxy.c](../../src/libcephfs_proxy/libcephfs_proxy.c#L310) |
| 0423 | messages · MExportDirNotify、MExportDirNotifyAck、MExportDirPrep | 18 | [04 消息传输与连接](04-messenger.md) | [MForward.h](../../src/messages/MForward.h#L94) |
| 0424 | tools/cephfs_mirror · ServiceDaemon、Types | 10 | [23 目录迁移、快照和隔离](23-migration.md) | [Utils.cc](../../src/tools/cephfs_mirror/Utils.cc#L21) |
| 0425 | rgw · S3 接口 · rgw_rest_s3 | 1 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest_s3.h](../../src/rgw/rgw_rest_s3.h#L1237) |
| 0426 | cls/queue · cls_queue、cls_queue_client | 8 | [27 对象类与服务端扩展](27-cls.md) | [cls_queue_src.cc](../../src/cls/queue/cls_queue_src.cc#L341) |
| 0427 | librbd/managed_lock · AcquireRequest、BreakRequest | 13 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [GetLockerRequest.cc](../../src/librbd/managed_lock/GetLockerRequest.cc#L66) |
| 0428 | osd · ClassHandler、objclass | 3 | [27 对象类与服务端扩展](27-cls.md) | [ClassHandler.cc](../../src/osd/ClassHandler.cc#L177) |
| 0429 | msg/async/dpdk · ip_types、net | 8 | [04 消息传输与连接](04-messenger.md) | [net.cc](../../src/msg/async/dpdk/net.cc#L173) |
| 0430 | mds · 目录缓存 · CDentry | 2 | [21 MDS 请求、缓存与锁](21-mds.md) | [CDentry.cc](../../src/mds/CDentry.cc#L675) |
| 0431 | rgw/driver/rados · 存储服务 · buckets、rgw_bl_rados | 4 | [25 对象网关写入与索引](25-put.md) | [rgw_bl_rados.cc](../../src/rgw/driver/rados/rgw_bl_rados.cc#L541) |
| 0432 | messages · MOSDECSubOpRead、MOSDECSubOpReadReply、MOSDECSubOpWrite | 14 | [05 OSD 接入与调度](05-dispatch.md) | [MOSDPing.h](../../src/messages/MOSDPing.h#L92) |
| 0433 | pybind/mgr/volumes · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/volumes/module.py#L62) |
| 0434 | mds · 锁与能力 · flock、locks | 4 | [21 MDS 请求、缓存与锁](21-mds.md) | [flock.cc](../../src/mds/flock.cc#L526) |
| 0435 | erasure-code/clay · ErasureCodeClay、ErasureCodePluginClay | 4 | [12 纠删码读写和修复](12-erasure.md) | [ErasureCodeClay.cc](../../src/erasure-code/clay/ErasureCodeClay.cc#L641) |
| 0436 | rgw/driver/rados · 多站复制 · rgw_trim_mdlog、sync_fairness | 4 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_trim_mdlog.cc](../../src/rgw/driver/rados/rgw_trim_mdlog.cc#L620) |
| 0437 | rgw/driver/rados · 身份与元数据 · rgw_rest_user | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_rest_user.cc](../../src/rgw/driver/rados/rgw_rest_user.cc#L190) |
| 0438 | cls/otp · cls_otp、cls_otp_client | 6 | [27 对象类与服务端扩展](27-cls.md) | [cls_otp_client.cc](../../src/cls/otp/cls_otp_client.cc#L74) |
| 0439 | erasure-code/consistency · ConsistencyChecker、ECEncoder（仅核对） | 13 | [12 纠删码读写和修复](12-erasure.md) | [ConsistencyChecker.cc](../../src/erasure-code/consistency/ConsistencyChecker.cc#L42) |
| 0440 | osd · error_code、osd_perf_counters | 7 | [05 OSD 接入与调度](05-dispatch.md) | [osd_perf_counters.cc](../../src/osd/osd_perf_counters.cc#L9) |
| 0441 | pybind/mgr/ceph_secrets · __init__、backends、cli | 7 | [16 Manager 与集群调节](16-manager.md) | [secret_store.py](../../src/pybind/mgr/ceph_secrets/secret_store.py#L377) |
| 0442 | libcephfs_proxy · proxy_requests | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [proxy_requests.h](../../src/libcephfs_proxy/proxy_requests.h#L1317) |
| 0443 | msg/async/rdma · RDMAStack | 2 | [04 消息传输与连接](04-messenger.md) | [RDMAStack.cc](../../src/msg/async/rdma/RDMAStack.cc#L137) |
| 0444 | mon · 共识 · Monitor | 1 | [13 Monitor 选举与 Paxos](13-quorum.md) | [Monitor.h](../../src/mon/Monitor.h#L138) |
| 0445 | pybind/mgr/pg_autoscaler · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/pg_autoscaler/module.py#L253) |
| 0446 | 入口 · krbd | 1 | [17 RBD 镜像读写与缓存](17-rbd.md) | [krbd.cc](../../src/krbd.cc#L356) |
| 0447 | messages · MOSDBackoff、MOSDOp、MOSDOpReply | 3 | [02 Objecter 路由、重发与响应](02-objecter.md) | [MOSDOp.h](../../src/messages/MOSDOp.h#L342) |
| 0448 | common · 运行配置 · options、version | 5 | [30 公共缓冲、编码与并发](30-buffers.md) | [options.cc](../../src/common/options.cc#L170) |
| 0449 | include/rados · librados_fwd、librgw、objclass | 6 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [rados_types.hpp](../../src/include/rados/rados_types.hpp#L74) |
| 0450 | rgw · rgw_os_lib、rgw_pool_types | 9 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_os_lib.cc](../../src/rgw/rgw_os_lib.cc#L15) |
| 0451 | blk/spdk · NVMEDevice | 2 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [NVMEDevice.cc](../../src/blk/spdk/NVMEDevice.cc#L768) |
| 0452 | crimson/os/seastore · 事务执行 · transaction、transaction_interruptor | 3 | [29 SeaStore 的事务与回收](29-seastore.md) | [transaction.h](../../src/crimson/os/seastore/transaction.h#L143) |
| 0453 | mgr · 服务与会话 · ClusterState、DaemonHealthMetric | 10 | [16 Manager 与集群调节](16-manager.md) | [ClusterState.cc](../../src/mgr/ClusterState.cc#L94) |
| 0454 | rgw · rgw_cksum、rgw_cksum_digest | 5 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_cksum.cc](../../src/rgw/rgw_cksum.cc#L33) |
| 0455 | messages · MMonQuorumService、MMonScrub、MMonSubscribe | 12 | [14 集群映射变更与订阅](14-epochs.md) | [MOSDMap.h](../../src/messages/MOSDMap.h#L130) |
| 0456 | common/async · shared_mutex、spawn_group、spawn_throttle | 6 | [30 公共缓冲、编码与并发](30-buffers.md) | [yield_waiter.h](../../src/common/async/yield_waiter.h#L290) |
| 0457 | compressor · CompressionPlugin、Compressor | 7 | [08 对象事务与 BlueStore](08-bluestore.md) | [QatAccel.cc](../../src/compressor/QatAccel.cc#L261) |
| 0458 | pybind/mgr/snap_schedule/fs · schedule、schedule_client | 2 | [16 Manager 与集群调节](16-manager.md) | [schedule_client.py](../../src/pybind/mgr/snap_schedule/fs/schedule_client.py#L202) |
| 0459 | mon · 集群状态 · PoolCreateParams | 2 | [14 集群映射变更与订阅](14-epochs.md) | [PoolCreateParams.cc](../../src/mon/PoolCreateParams.cc#L173) |
| 0460 | cls/cas · cls_cas、cls_cas_client | 7 | [27 对象类与服务端扩展](27-cls.md) | [cls_cas_internal.cc](../../src/cls/cas/cls_cas_internal.cc#L130) |
| 0461 | common · 文件与设备 · filepath、safe_io | 4 | [30 公共缓冲、编码与并发](30-buffers.md) | [filepath.cc](../../src/common/filepath.cc#L150) |
| 0462 | auth/krb · KrbAuthorizeHandler、KrbClientHandler | 9 | [15 认证、会话与授权](15-caps.md) | [KrbClientHandler.cpp](../../src/auth/krb/KrbClientHandler.cpp#L111) |
| 0463 | crimson/os/seastore/onode_manager/staged-fltree · fltree_onode_manager、fwd | 3 | [29 SeaStore 的事务与回收](29-seastore.md) | [fltree_onode_manager.cc](../../src/crimson/os/seastore/onode_manager/staged-fltree/fltree_onode_manager.cc#L102) |
| 0464 | pybind/mgr · mgr_util | 1 | [16 Manager 与集群调节](16-manager.md) | [mgr_util.py](../../src/pybind/mgr/mgr_util.py#L206) |
| 0465 | 入口 · ceph_mon | 1 | [13 Monitor 选举与 Paxos](13-quorum.md) | [ceph_mon.cc](../../src/ceph_mon.cc#L307) |
| 0466 | crypto/qat · qat_crypto_accel、qat_crypto_plugin | 6 | [15 认证、会话与授权](15-caps.md) | [qcccrypto.cc](../../src/crypto/qat/qcccrypto.cc#L165) |
| 0467 | messages · MMgrBeacon、MMgrClose、MMgrCommand | 10 | [16 Manager 与集群调节](16-manager.md) | [MMgrReport.h](../../src/messages/MMgrReport.h#L72) |
| 0468 | rbd_fuse · rbd-fuse | 1 | [17 RBD 镜像读写与缓存](17-rbd.md) | [rbd-fuse.cc](../../src/rbd_fuse/rbd-fuse.cc#L323) |
| 0469 | crimson/os/seastore/backref · backref_tree_node、btree_backref_manager | 3 | [29 SeaStore 的事务与回收](29-seastore.md) | [btree_backref_manager.cc](../../src/crimson/os/seastore/backref/btree_backref_manager.cc#L408) |
| 0470 | rgw/driver/rados · 多站复制 · rgw_data_sync | 1 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_data_sync.h](../../src/rgw/driver/rados/rgw_data_sync.h#L366) |
| 0471 | nvmeof · NVMeofGwClient、NVMeofGwMonitorClient | 8 | [14 集群映射变更与订阅](14-epochs.md) | [NVMeofGwMonitorClient.cc](../../src/nvmeof/NVMeofGwMonitorClient.cc#L503) |
| 0472 | include/cephfs/metrics · Types | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [Types.h](../../src/include/cephfs/metrics/Types.h#L1087) |
| 0473 | rgw · 请求分发 · rgw_process、rgw_process_env | 5 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_process.cc](../../src/rgw/rgw_process.cc#L615) |
| 0474 | cls/log · cls_log、cls_log_client | 5 | [27 对象类与服务端扩展](27-cls.md) | [cls_log.cc](../../src/cls/log/cls_log.cc#L192) |
| 0475 | crimson/osd/scheduler · level_queue、mclock_scheduler | 5 | [28 Crimson 的分片执行](28-crimson.md) | [mclock_scheduler.cc](../../src/crimson/osd/scheduler/mclock_scheduler.cc#L196) |
| 0476 | crimson/os/seastore/btree · fixed_kv_node | 1 | [29 SeaStore 的事务与回收](29-seastore.md) | [fixed_kv_node.h](../../src/crimson/os/seastore/btree/fixed_kv_node.h#L747) |
| 0477 | librbd/object_map · SnapshotRemoveRequest、SnapshotRollbackRequest | 9 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [UpdateRequest.cc](../../src/librbd/object_map/UpdateRequest.cc#L40) |
| 0478 | os/bluestore · KV 适配 · BlueEnv、BlueRocksEnv | 3 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [BlueRocksEnv.cc](../../src/os/bluestore/BlueRocksEnv.cc#L298) |
| 0479 | rgw · S3 接口 · rgw_acl_s3、rgw_tag_s3 | 4 | [25 对象网关写入与索引](25-put.md) | [rgw_acl_s3.cc](../../src/rgw/rgw_acl_s3.cc#L818) |
| 0480 | os/bluestore · 文件系统 · bluefs_types | 2 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [bluefs_types.cc](../../src/os/bluestore/bluefs_types.cc#L46) |
| 0481 | crimson/os/seastore · spdk_nvme_io | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [spdk_nvme_io.cc](../../src/crimson/os/seastore/spdk_nvme_io.cc#L639) |
| 0482 | cls/timeindex · cls_timeindex、cls_timeindex_client | 6 | [27 对象类与服务端扩展](27-cls.md) | [cls_timeindex.cc](../../src/cls/timeindex/cls_timeindex.cc#L310) |
| 0483 | mon · mon_types | 1 | [13 Monitor 选举与 Paxos](13-quorum.md) | [mon_types.h](../../src/mon/mon_types.h#L759) |
| 0484 | include/radosstriper · libradosstriper | 2 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [libradosstriper.hpp](../../src/include/radosstriper/libradosstriper.hpp#L71) |
| 0485 | osd · 纠删事务 · ECTransactionL | 2 | [12 纠删码读写和修复](12-erasure.md) | [ECTransactionL.cc](../../src/osd/ECTransactionL.cc#L114) |
| 0486 | cls/rgw_gc · cls_rgw_gc、cls_rgw_gc_client | 6 | [27 对象类与服务端扩展](27-cls.md) | [cls_rgw_gc.cc](../../src/cls/rgw_gc/cls_rgw_gc.cc#L306) |
| 0487 | mds · 锁与能力 · Capability、LocalLockC | 3 | [21 MDS 请求、缓存与锁](21-mds.md) | [Capability.cc](../../src/mds/Capability.cc#L236) |
| 0488 | rgw · 多站点 · rgw_period_pusher、rgw_realm | 7 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_realm_reloader.cc](../../src/rgw/rgw_realm_reloader.cc#L108) |
| 0489 | 入口 · ceph_osd | 1 | [05 OSD 接入与调度](05-dispatch.md) | [ceph_osd.cc](../../src/ceph_osd.cc#L128) |
| 0490 | rgw/services · svc_bi、svc_cls | 6 | [24 RGW 协议入口与鉴权](24-gateway.md) | [svc_cls.cc](../../src/rgw/services/svc_cls.cc#L401) |
| 0491 | mon · 管理服务 · MgrMap | 2 | [14 集群映射变更与订阅](14-epochs.md) | [MgrMap.cc](../../src/mon/MgrMap.cc#L461) |
| 0492 | osd · 操作上下文 · ObjectVersioner、PGTransaction | 2 | [06 主 PG 的读写、版本和去重](06-primary.md) | [PGTransaction.h](../../src/osd/PGTransaction.h#L45) |
| 0493 | client · 会话与请求 · Delegation、MetaRequest | 7 | [20 CephFS 客户端和文件条带](20-striper.md) | [MetaRequest.h](../../src/client/MetaRequest.h#L25) |
| 0494 | osd/scrubber · scrub_reservations、scrub_resources | 4 | [11 回填、快照清理与巡检](11-backfill.md) | [scrub_reservations.cc](../../src/osd/scrubber/scrub_reservations.cc#L172) |
| 0495 | pybind/mgr/mirroring/fs/dir_map · create、load、policy | 5 | [16 Manager 与集群调节](16-manager.md) | [update.py](../../src/pybind/mgr/mirroring/fs/dir_map/update.py#L101) |
| 0496 | pybind/rbd · c_rbd、ctime | 2 | [17 RBD 镜像读写与缓存](17-rbd.md) | [ctime.pxd](../../src/pybind/rbd/ctime.pxd#L8) |
| 0497 | common · 计数与日志 · signal、solaris_errno | 6 | [30 公共缓冲、编码与并发](30-buffers.md) | [solaris_errno.cc](../../src/common/solaris_errno.cc#L21) |
| 0498 | rgw · 多站点 · rgw_zone_types | 1 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_zone_types.h](../../src/rgw/rgw_zone_types.h#L870) |
| 0499 | librbd/mirror/snapshot · UnlinkPeerRequest、Utils | 6 | [19 块镜像与日志复制](19-mirror.md) | [UnlinkPeerRequest.cc](../../src/librbd/mirror/snapshot/UnlinkPeerRequest.cc#L71) |
| 0500 | kv · KeyValueDB、KeyValueHistogram | 4 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [KeyValueDB.cc](../../src/kv/KeyValueDB.cc#L30) |
| 0501 | common · 内存与容器 · simple_cache、web_cache | 2 | [30 公共缓冲、编码与并发](30-buffers.md) | [web_cache.h](../../src/common/web_cache.h#L303) |
| 0502 | pybind/rgw · c_rgw、cstat、rgw | 3 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw.pyx](../../src/pybind/rgw/rgw.pyx#L717) |
| 0503 | cls/version · cls_version、cls_version_client | 6 | [27 对象类与服务端扩展](27-cls.md) | [cls_version_client.cc](../../src/cls/version/cls_version_client.cc#L116) |
| 0504 | crimson/os/seastore/onode_manager/staged-fltree/stages · sub_items_stage | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [sub_items_stage.cc](../../src/crimson/os/seastore/onode_manager/staged-fltree/stages/sub_items_stage.cc#L352) |
| 0505 | extblkdev/fcm · ExtBlkDevPluginFcm | 1 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [ExtBlkDevPluginFcm.cc](../../src/extblkdev/fcm/ExtBlkDevPluginFcm.cc#L54) |
| 0506 | tools/rbd_mirror/image_sync · SyncPointCreateRequest、SyncPointPruneRequest | 7 | [19 块镜像与日志复制](19-mirror.md) | [SyncPointPruneRequest.cc](../../src/tools/rbd_mirror/image_sync/SyncPointPruneRequest.cc#L43) |
| 0507 | mds · 请求执行 · SnapServer | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [SnapServer.cc](../../src/mds/SnapServer.cc#L167) |
| 0508 | cls/cephfs · cls_cephfs、cls_cephfs_client | 5 | [27 对象类与服务端扩展](27-cls.md) | [cls_cephfs_client.cc](../../src/cls/cephfs/cls_cephfs_client.cc#L105) |
| 0509 | common/json · BalancerStructures、ConfigStructures | 6 | [30 公共缓冲、编码与并发](30-buffers.md) | [OSDStructures.cc](../../src/common/json/OSDStructures.cc#L231) |
| 0510 | cls/refcount · cls_refcount、cls_refcount_client | 5 | [27 对象类与服务端扩展](27-cls.md) | [cls_refcount_client.cc](../../src/cls/refcount/cls_refcount_client.cc#L63) |
| 0511 | rgw/driver/immutable_config · store | 2 | [25 对象网关写入与索引](25-put.md) | [store.cc](../../src/rgw/driver/immutable_config/store.cc#L437) |
| 0512 | crimson/os/seastore · 缓存与区间 · lba_mapping、spdk_dma_buffer | 3 | [29 SeaStore 的事务与回收](29-seastore.md) | [lba_mapping.cc](../../src/crimson/os/seastore/lba_mapping.cc#L131) |
| 0513 | cls/cmpomap · client、ops | 5 | [27 对象类与服务端扩展](27-cls.md) | [server.cc](../../src/cls/cmpomap/server.cc#L172) |
| 0514 | osd · PG 日志 · MissingLoc | 2 | [10 Peering、日志与恢复](10-peering.md) | [MissingLoc.cc](../../src/osd/MissingLoc.cc#L87) |
| 0515 | common · types、util、valgrind | 4 | [30 公共缓冲、编码与并发](30-buffers.md) | [util.cc](../../src/common/util.cc#L261) |
| 0516 | osd · 路由视图 · OSDMapMapping | 2 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [OSDMapMapping.cc](../../src/osd/OSDMapMapping.cc#L224) |
| 0517 | blk · BlockDevice | 2 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [BlockDevice.cc](../../src/blk/BlockDevice.cc#L226) |
| 0518 | crimson/os/seastore/onode_manager/staged-fltree · value | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [value.cc](../../src/crimson/os/seastore/onode_manager/staged-fltree/value.cc#L162) |
| 0519 | mds · 请求执行 · MDSTableServer | 2 | [22 元数据日志与重放](22-journal.md) | [MDSTableServer.cc](../../src/mds/MDSTableServer.cc#L278) |
| 0520 | librbd/watcher · Notifier、RewatchRequest | 7 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [RewatchRequest.cc](../../src/librbd/watcher/RewatchRequest.cc#L40) |
| 0521 | crimson/os/seastore/collection_manager · collection_flat_node、flat_collection_manager | 4 | [29 SeaStore 的事务与回收](29-seastore.md) | [flat_collection_manager.cc](../../src/crimson/os/seastore/collection_manager/flat_collection_manager.cc#L89) |
| 0522 | auth · KeyRing、RotatingKeyRing | 4 | [15 认证、会话与授权](15-caps.md) | [KeyRing.cc](../../src/auth/KeyRing.cc#L214) |
| 0523 | crimson/os · futurized_collection、futurized_store | 3 | [29 SeaStore 的事务与回收](29-seastore.md) | [futurized_store.cc](../../src/crimson/os/futurized_store.cc#L20) |
| 0524 | mon · 配置 · ConfigMap | 2 | [14 集群映射变更与订阅](14-epochs.md) | [ConfigMap.cc](../../src/mon/ConfigMap.cc#L147) |
| 0525 | pybind/mgr/mirroring/fs/metrics · cache、format、load | 3 | [16 Manager 与集群调节](16-manager.md) | [cache.py](../../src/pybind/mgr/mirroring/fs/metrics/cache.py#L125) |
| 0526 | crimson/os/seastore/onode_manager/staged-fltree/node_extent_manager · dummy、seastore | 3 | [29 SeaStore 的事务与回收](29-seastore.md) | [seastore.cc](../../src/crimson/os/seastore/onode_manager/staged-fltree/node_extent_manager/seastore.cc#L84) |
| 0527 | rgw/driver/rados/config · impl、store | 4 | [25 对象网关写入与索引](25-put.md) | [impl.h](../../src/rgw/driver/rados/config/impl.h#L112) |
| 0528 | mgr · JSONCommand、ThreadMonitor | 8 | [16 Manager 与集群调节](16-manager.md) | [ThreadMonitor.cc](../../src/mgr/ThreadMonitor.cc#L105) |
| 0529 | librbd/trash · MoveRequest、RemoveRequest | 4 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [RemoveRequest.cc](../../src/librbd/trash/RemoveRequest.cc#L54) |
| 0530 | librbd/plugin · Api、ParentCache | 7 | [17 RBD 镜像读写与缓存](17-rbd.md) | [ParentCache.cc](../../src/librbd/plugin/ParentCache.cc#L41) |
| 0531 | rgw · rgw_data_access、rgw_placement_types | 3 | [25 对象网关写入与索引](25-put.md) | [rgw_data_access.cc](../../src/rgw/rgw_data_access.cc#L142) |
| 0532 | extblkdev · ExtBlkDevInterface、ExtBlkDevPlugin | 3 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [ExtBlkDevPlugin.cc](../../src/extblkdev/ExtBlkDevPlugin.cc#L278) |
| 0533 | rgw · S3 接口 · rgw_lc_s3 | 2 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_lc_s3.cc](../../src/rgw/rgw_lc_s3.cc#L304) |
| 0534 | cls/sem_set · module、ops | 2 | [27 对象类与服务端扩展](27-cls.md) | [module.cc](../../src/cls/sem_set/module.cc#L193) |
| 0535 | rgw/driver/rados · 存储服务 · rgw_rest_bucket | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_rest_bucket.cc](../../src/rgw/driver/rados/rgw_rest_bucket.cc#L348) |
| 0536 | compressor/zlib · CompressionPluginZlib、ZlibCompressor | 4 | [08 对象事务与 BlueStore](08-bluestore.md) | [ZlibCompressor.cc](../../src/compressor/zlib/ZlibCompressor.cc#L263) |
| 0537 | mds · 目录缓存 · MDSCacheObject | 2 | [21 MDS 请求、缓存与锁](21-mds.md) | [MDSCacheObject.h](../../src/mds/MDSCacheObject.h#L183) |
| 0538 | os/fs · FS、XFS | 6 | [08 对象事务与 BlueStore](08-bluestore.md) | [FS.cc](../../src/os/fs/FS.cc#L132) |
| 0539 | tools/rbd_mirror/instance_watcher · Types | 2 | [19 块镜像与日志复制](19-mirror.md) | [Types.cc](../../src/tools/rbd_mirror/instance_watcher/Types.cc#L188) |
| 0540 | crimson/common · tri_mutex、type_helpers | 4 | [28 Crimson 的分片执行](28-crimson.md) | [tri_mutex.cc](../../src/crimson/common/tri_mutex.cc#L256) |
| 0541 | tools/rbd_mirror/image_replayer · StateBuilder、TimeRollingMean | 7 | [19 块镜像与日志复制](19-mirror.md) | [Utils.cc](../../src/tools/rbd_mirror/image_replayer/Utils.cc#L37) |
| 0542 | arch · arm、intel | 12 | [30 公共缓冲、编码与并发](30-buffers.md) | [intel.c](../../src/arch/intel.c#L70) |
| 0543 | osd · 副本状态 · PGPeeringEvent、PGStateUtils | 4 | [10 Peering、日志与恢复](10-peering.md) | [PGPeeringEvent.h](../../src/osd/PGPeeringEvent.h#L57) |
| 0544 | rgw/driver/rados · 多站复制 · rgw_bilog | 2 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_bilog.cc](../../src/rgw/driver/rados/rgw_bilog.cc#L302) |
| 0545 | include/win32 · dlfcn、fs_compat、ifaddrs | 10 | [30 公共缓冲、编码与并发](30-buffers.md) | [syslog.h](../../src/include/win32/syslog.h#L61) |
| 0546 | rgw/driver/rados · rgw_rest_realm | 2 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_rest_realm.cc](../../src/rgw/driver/rados/rgw_rest_realm.cc#L135) |
| 0547 | librados · ListObjectImpl、RadosXattrIter | 8 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [snap_set_diff.cc](../../src/librados/snap_set_diff.cc#L20) |
| 0548 | librbd/io · WriteBlockImageDispatch | 2 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [WriteBlockImageDispatch.cc](../../src/librbd/io/WriteBlockImageDispatch.cc#L99) |
| 0549 | osd · 对象标识和编码 · osd_types_fmt | 1 | [06 主 PG 的读写、版本和去重](06-primary.md) | [osd_types_fmt.h](../../src/osd/osd_types_fmt.h#L334) |
| 0550 | rgw/driver/dbstore · dbstore_main、dbstore_mgr | 3 | [25 对象网关写入与索引](25-put.md) | [dbstore_mgr.cc](../../src/rgw/driver/dbstore/dbstore_mgr.cc#L53) |
| 0551 | crimson/mgr · client | 2 | [28 Crimson 的分片执行](28-crimson.md) | [client.cc](../../src/crimson/mgr/client.cc#L284) |
| 0552 | common · 锁与等待 · shunique_lock | 1 | [30 公共缓冲、编码与并发](30-buffers.md) | [shunique_lock.h](../../src/common/shunique_lock.h#L51) |
| 0553 | pybind/mgr/snap_schedule · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/snap_schedule/module.py#L19) |
| 0554 | crimson/os/seastore/btree · btree_types | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [btree_types.h](../../src/crimson/os/seastore/btree/btree_types.h#L283) |
| 0555 | crypto/openssl · openssl_crypto_accel、openssl_crypto_plugin | 4 | [15 认证、会话与授权](15-caps.md) | [openssl_crypto_accel.cc](../../src/crypto/openssl/openssl_crypto_accel.cc#L200) |
| 0556 | osd · 对象标识和编码 · osd_internal_types | 1 | [05 OSD 接入与调度](05-dispatch.md) | [osd_internal_types.h](../../src/osd/osd_internal_types.h#L207) |
| 0557 | mds · inode_backtrace、mds_table_types | 3 | [22 元数据日志与重放](22-journal.md) | [inode_backtrace.cc](../../src/mds/inode_backtrace.cc#L155) |
| 0558 | objclass · class_api、objclass | 2 | [27 对象类与服务端扩展](27-cls.md) | [class_api.cc](../../src/objclass/class_api.cc#L181) |
| 0559 | cls/numops · cls_numops、cls_numops_client | 4 | [27 对象类与服务端扩展](27-cls.md) | [cls_numops.cc](../../src/cls/numops/cls_numops.cc#L121) |
| 0560 | pybind/rados · c_rados、ctime | 2 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [ctime.pxd](../../src/pybind/rados/ctime.pxd#L12) |
| 0561 | osd · Coroutines、DynamicPerfStats | 2 | [05 OSD 接入与调度](05-dispatch.md) | [DynamicPerfStats.h](../../src/osd/DynamicPerfStats.h#L229) |
| 0562 | extblkdev/vdo · ExtBlkDevPluginVdo、ExtBlkDevVdo | 4 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [ExtBlkDevVdo.cc](../../src/extblkdev/vdo/ExtBlkDevVdo.cc#L36) |
| 0563 | crypto/isa-l · isal_crypto_accel、isal_crypto_plugin | 4 | [15 认证、会话与授权](15-caps.md) | [isal_crypto_accel.cc](../../src/crypto/isa-l/isal_crypto_accel.cc#L157) |
| 0564 | librbd/group · ListSnapshotsRequest | 2 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [ListSnapshotsRequest.cc](../../src/librbd/group/ListSnapshotsRequest.cc#L189) |
| 0565 | rgw/driver/dbstore/sqlite · statement | 2 | [25 对象网关写入与索引](25-put.md) | [statement.cc](../../src/rgw/driver/dbstore/sqlite/statement.cc#L206) |
| 0566 | crimson/auth · AuthClient、AuthServer、DummyAuth | 5 | [28 Crimson 的分片执行](28-crimson.md) | [KeyRing.cc](../../src/crimson/auth/KeyRing.cc#L22) |
| 0567 | blk/aio · aio | 2 | [09 BlueFS、键值存储和空间分配](09-bluefs.md) | [aio.cc](../../src/blk/aio/aio.cc#L20) |
| 0568 | rgw · S3 接口 · rgw_s3select_private | 1 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_s3select_private.h](../../src/rgw/rgw_s3select_private.h#L52) |
| 0569 | tools/rbd_mirror/leader_watcher · Types | 2 | [19 块镜像与日志复制](19-mirror.md) | [Types.cc](../../src/tools/rbd_mirror/leader_watcher/Types.cc#L129) |
| 0570 | compressor/lz4 · CompressionPluginLZ4、LZ4Compressor | 4 | [08 对象事务与 BlueStore](08-bluestore.md) | [LZ4Compressor.cc](../../src/compressor/lz4/LZ4Compressor.cc#L41) |
| 0571 | auth/none · AuthNoneAuthorizeHandler、AuthNoneClientHandler | 6 | [15 认证、会话与授权](15-caps.md) | [AuthNoneAuthorizeHandler.cc](../../src/auth/none/AuthNoneAuthorizeHandler.cc#L22) |
| 0572 | 入口 · ceph_mds | 1 | [21 MDS 请求、缓存与锁](21-mds.md) | [ceph_mds.cc](../../src/ceph_mds.cc#L88) |
| 0573 | auth/cephx · CephxSessionHandler | 2 | [15 认证、会话与授权](15-caps.md) | [CephxSessionHandler.cc](../../src/auth/cephx/CephxSessionHandler.cc#L42) |
| 0574 | compressor/zstd · CompressionPluginZstd、ZstdCompressor | 3 | [08 对象事务与 BlueStore](08-bluestore.md) | [ZstdCompressor.h](../../src/compressor/zstd/ZstdCompressor.h#L131) |
| 0575 | mon · 集群状态 · CreatingPGs | 1 | [14 集群映射变更与订阅](14-epochs.md) | [CreatingPGs.h](../../src/mon/CreatingPGs.h#L248) |
| 0576 | librbd/mirroring_watcher · Types | 2 | [19 块镜像与日志复制](19-mirror.md) | [Types.cc](../../src/librbd/mirroring_watcher/Types.cc#L109) |
| 0577 | osd · PG 日志 · recovery_types | 1 | [10 Peering、日志与恢复](10-peering.md) | [recovery_types.h](../../src/osd/recovery_types.h#L156) |
| 0578 | rgw/spdk · crc64、crc_internal | 3 | [24 RGW 协议入口与鉴权](24-gateway.md) | [crc64.c](../../src/rgw/spdk/crc64.c#L159) |
| 0579 | pybind/cephfs · c_cephfs | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [c_cephfs.pxd](../../src/pybind/cephfs/c_cephfs.pxd#L111) |
| 0580 | rgw · 请求分发 · rgw_rest_zero（仅核对） | 2 | [24 RGW 协议入口与鉴权](24-gateway.md) | [rgw_rest_zero.cc](../../src/rgw/rgw_rest_zero.cc#L133) |
| 0581 | osdc · 寻址和重发 · error_code | 2 | [02 Objecter 路由、重发与响应](02-objecter.md) | [error_code.cc](../../src/osdc/error_code.cc#L59) |
| 0582 | 入口 · perf_histogram（仅核对） | 1 | [30 公共缓冲、编码与并发](30-buffers.md) | [perf_histogram.h](../../src/perf_histogram.h#L78) |
| 0583 | librbd/trash_watcher · Types | 2 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [Types.cc](../../src/librbd/trash_watcher/Types.cc#L94) |
| 0584 | crimson/crush · CrushLocation | 2 | [28 Crimson 的分片执行](28-crimson.md) | [CrushLocation.cc](../../src/crimson/crush/CrushLocation.cc#L60) |
| 0585 | rgw/driver/dbstore/sqlite · connection、error | 4 | [25 对象网关写入与索引](25-put.md) | [error.cc](../../src/rgw/driver/dbstore/sqlite/error.cc#L21) |
| 0586 | rgw/driver/rados · rgw_cr_tools | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_cr_tools.cc](../../src/rgw/driver/rados/rgw_cr_tools.cc#L25) |
| 0587 | librbd · 镜像变更 · MirroringWatcher | 2 | [19 块镜像与日志复制](19-mirror.md) | [MirroringWatcher.cc](../../src/librbd/MirroringWatcher.cc#L113) |
| 0588 | rgw/driver/json_config · store | 2 | [25 对象网关写入与索引](25-put.md) | [store.cc](../../src/rgw/driver/json_config/store.cc#L83) |
| 0589 | librbd/crypto/openssl · DataCryptor | 2 | [17 RBD 镜像读写与缓存](17-rbd.md) | [DataCryptor.cc](../../src/librbd/crypto/openssl/DataCryptor.cc#L15) |
| 0590 | include · 二进制表示 · uuid、uuid_fmt | 4 | [30 公共缓冲、编码与并发](30-buffers.md) | [uuid.cc](../../src/include/uuid.cc#L36) |
| 0591 | librbd/crypto · BlockCrypto | 2 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [BlockCrypto.cc](../../src/librbd/crypto/BlockCrypto.cc#L40) |
| 0592 | tools/rbd_mirror/pool_watcher · RefreshImagesRequest、Types | 3 | [19 块镜像与日志复制](19-mirror.md) | [RefreshImagesRequest.cc](../../src/tools/rbd_mirror/pool_watcher/RefreshImagesRequest.cc#L59) |
| 0593 | compressor/brotli · BrotliCompressor、CompressionPluginBrotli | 4 | [08 对象事务与 BlueStore](08-bluestore.md) | [BrotliCompressor.cc](../../src/compressor/brotli/BrotliCompressor.cc#L69) |
| 0594 | compressor/snappy · CompressionPluginSnappy、SnappyCompressor | 3 | [08 对象事务与 BlueStore](08-bluestore.md) | [SnappyCompressor.h](../../src/compressor/snappy/SnappyCompressor.h#L106) |
| 0595 | pybind/mgr/mirroring · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/mirroring/module.py#L10) |
| 0596 | librbd · BlockGuard | 1 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [BlockGuard.h](../../src/librbd/BlockGuard.h#L84) |
| 0597 | rgw · 对象写入 · rgw_putobj | 2 | [25 对象网关写入与索引](25-put.md) | [rgw_putobj.cc](../../src/rgw/rgw_putobj.cc#L68) |
| 0598 | librbd/migration · Utils | 2 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [Utils.cc](../../src/librbd/migration/Utils.cc#L19) |
| 0599 | tools/cephfs_mirror/watcher · RewatchRequest | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [RewatchRequest.cc](../../src/tools/cephfs_mirror/watcher/RewatchRequest.cc#L37) |
| 0600 | mds · MDSPinger | 2 | [23 目录迁移、快照和隔离](23-migration.md) | [MDSPinger.cc](../../src/mds/MDSPinger.cc#L46) |
| 0601 | include · 二进制表示 · rbd_types | 1 | [17 RBD 镜像读写与缓存](17-rbd.md) | [rbd_types.h](../../src/include/rbd_types.h#L171) |
| 0602 | cls/sdk · cls_sdk、cls_sdk_ops（仅核对） | 2 | [27 对象类与服务端扩展](27-cls.md) | [cls_sdk.cc](../../src/cls/sdk/cls_sdk.cc#L121) |
| 0603 | crimson/os/seastore · 磁盘与日志 · spdk_block_io_driver | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [spdk_block_io_driver.cc](../../src/crimson/os/seastore/spdk_block_io_driver.cc#L23) |
| 0604 | librbd · 插件与运行态 · PluginRegistry | 2 | [17 RBD 镜像读写与缓存](17-rbd.md) | [PluginRegistry.cc](../../src/librbd/PluginRegistry.cc#L33) |
| 0605 | mds · 元数据表 · Anchor | 2 | [21 MDS 请求、缓存与锁](21-mds.md) | [Anchor.cc](../../src/mds/Anchor.cc#L24) |
| 0606 | rgw/driver/dbstore/common · connection_pool | 1 | [25 对象网关写入与索引](25-put.md) | [connection_pool.h](../../src/rgw/driver/dbstore/common/connection_pool.h#L151) |
| 0607 | librbd/image_watcher · NotifyLockOwner | 2 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [NotifyLockOwner.cc](../../src/librbd/image_watcher/NotifyLockOwner.cc#L50) |
| 0608 | pybind/mgr/localpool · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/localpool/module.py#L12) |
| 0609 | messages · MAuth、MAuthReply | 2 | [15 认证、会话与授权](15-caps.md) | [MAuthReply.h](../../src/messages/MAuthReply.h#L40) |
| 0610 | librbd/asio · ContextWQ、Utils | 3 | [17 RBD 镜像读写与缓存](17-rbd.md) | [ContextWQ.cc](../../src/librbd/asio/ContextWQ.cc#L47) |
| 0611 | osd · 纠删读写协调 · ECReadReply | 1 | [12 纠删码读写和修复](12-erasure.md) | [ECReadReply.cc](../../src/osd/ECReadReply.cc#L13) |
| 0612 | rgw · yield_completion | 1 | [24 RGW 协议入口与鉴权](24-gateway.md) | [yield_completion.h](../../src/rgw/yield_completion.h#L123) |
| 0613 | rgw · 对象写入 · rgw_object_expirer | 1 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_object_expirer.cc](../../src/rgw/rgw_object_expirer.cc#L69) |
| 0614 | crypto · crypto_accel、crypto_plugin | 2 | [15 认证、会话与授权](15-caps.md) | [crypto_accel.h](../../src/crypto/crypto_accel.h#L29) |
| 0615 | os/bluestore · bluestore_common | 1 | [08 对象事务与 BlueStore](08-bluestore.md) | [bluestore_common.h](../../src/os/bluestore/bluestore_common.h#L60) |
| 0616 | pybind/mgr/mds_autoscaler · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/mds_autoscaler/module.py#L18) |
| 0617 | mon · 共识 · PaxosFSMap | 1 | [14 集群映射变更与订阅](14-epochs.md) | [PaxosFSMap.h](../../src/mon/PaxosFSMap.h#L58) |
| 0618 | tools/rbd_mirror/image_replayer/snapshot · Utils | 2 | [19 块镜像与日志复制](19-mirror.md) | [Utils.cc](../../src/tools/rbd_mirror/image_replayer/snapshot/Utils.cc#L22) |
| 0619 | rgw/lancedb-rgw-store/include · lancedb_rgw_store | 1 | [25 对象网关写入与索引](25-put.md) | [lancedb_rgw_store.h](../../src/rgw/lancedb-rgw-store/include/lancedb_rgw_store.h#L61) |
| 0620 | 入口 · ceph_nvmeof_monitor_client | 1 | [14 集群映射变更与订阅](14-epochs.md) | [ceph_nvmeof_monitor_client.cc](../../src/ceph_nvmeof_monitor_client.cc#L50) |
| 0621 | 入口 · ceph_mgr | 1 | [16 Manager 与集群调节](16-manager.md) | [ceph_mgr.cc](../../src/ceph_mgr.cc#L44) |
| 0622 | common/options · build_options、legacy_config_opts | 3 | [30 公共缓冲、编码与并发](30-buffers.md) | [build_options.cc](../../src/common/options/build_options.cc#L31) |
| 0623 | crimson/os/seastore · 事务执行 · seastore_dma_alloc | 2 | [29 SeaStore 的事务与回收](29-seastore.md) | [seastore_dma_alloc.cc](../../src/crimson/os/seastore/seastore_dma_alloc.cc#L32) |
| 0624 | crimson/os/seastore · 缓存与区间 · backref_mapping | 1 | [29 SeaStore 的事务与回收](29-seastore.md) | [backref_mapping.h](../../src/crimson/os/seastore/backref_mapping.h#L12) |
| 0625 | tools/rbd_mirror/service_daemon · Types | 2 | [19 块镜像与日志复制](19-mirror.md) | [Types.h](../../src/tools/rbd_mirror/service_daemon/Types.h#L22) |
| 0626 | osdc · 缓存与回写 · WritebackHandler | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [WritebackHandler.h](../../src/osdc/WritebackHandler.h#L48) |
| 0627 | mds/events · EUpdate | 1 | [22 元数据日志与重放](22-journal.md) | [EUpdate.h](../../src/mds/events/EUpdate.h#L43) |
| 0628 | pybind/mgr/nvmeof · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/nvmeof/module.py#L14) |
| 0629 | mds/balancers · greedyspill | 1 | [23 目录迁移、快照和隔离](23-migration.md) | [greedyspill.lua](../../src/mds/balancers/greedyspill.lua#L44) |
| 0630 | include/rados · cls_flags、cls_traits | 2 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [cls_traits.hpp](../../src/include/rados/cls_traits.hpp#L36) |
| 0631 | java/java/com/ceph/crush · Bucket | 1 | [03 CRUSH 放置与 OSDMap](03-placement.md) | [Bucket.java](../../src/java/java/com/ceph/crush/Bucket.java#L46) |
| 0632 | pybind/cephfs · types | 1 | [20 CephFS 客户端和文件条带](20-striper.md) | [types.pxd](../../src/pybind/cephfs/types.pxd#L68) |
| 0633 | neorados/cls/fifo · entry | 1 | [01 RADOS 客户端提交与异步完成](01-aio.md) | [entry.h](../../src/neorados/cls/fifo/entry.h#L27) |
| 0634 | include/win32/sys · errno、socket、statvfs | 5 | [30 公共缓冲、编码与并发](30-buffers.md) | [statvfs.h](../../src/include/win32/sys/statvfs.h#L12) |
| 0635 | tools/rbd_mirror/instances · Types | 1 | [19 块镜像与日志复制](19-mirror.md) | [Types.h](../../src/tools/rbd_mirror/instances/Types.h#L20) |
| 0636 | rgw · 生命周期 · rgw_gc_log | 1 | [26 网关多站点同步与回收](26-multisite.md) | [rgw_gc_log.h](../../src/rgw/rgw_gc_log.h#L37) |
| 0637 | pybind/mgr/osd_support · __init__、cli、module | 3 | [16 Manager 与集群调节](16-manager.md) | [module.py](../../src/pybind/mgr/osd_support/module.py#L9) |
| 0638 | rgw/rgw-lancedb/src · lib | 1 | [25 对象网关写入与索引](25-put.md) | [lib.rs](../../src/rgw/rgw-lancedb/src/lib.rs#L16) |
| 0639 | common/detail · construct_suspended | 1 | [30 公共缓冲、编码与并发](30-buffers.md) | [construct_suspended.h](../../src/common/detail/construct_suspended.h#L22) |
| 0640 | librbd/mirror · Types | 1 | [19 块镜像与日志复制](19-mirror.md) | [Types.h](../../src/librbd/mirror/Types.h#L11) |
| 0641 | rgw/driver/dbstore/common · dbstore_log（仅核对） | 1 | [26 网关多站点同步与回收](26-multisite.md) | [dbstore_log.h](../../src/rgw/driver/dbstore/common/dbstore_log.h#L15) |
| 0642 | include/rbd · object_map_types | 1 | [18 RBD 锁、快照和克隆](18-exclusive.md) | [object_map_types.h](../../src/include/rbd/object_map_types.h#L14) |
| 0643 | include/win32/arpa · inet | 1 | [30 公共缓冲、编码与并发](30-buffers.md) | [inet.h](../../src/include/win32/arpa/inet.h#L2) |
| 0644 | include/win32/netinet · in | 1 | [30 公共缓冲、编码与并发](30-buffers.md) | [in.h](../../src/include/win32/netinet/in.h#L2) |
