# Ceph 架构导读

[首页](README.md)　·　[按组件查实现](#roles)　·　[按判断查源码](#questions)　·　[C++ 持有关系](classes.md)

**先区分对象、文件和镜像。** 对象写从 RADOS 找到负责的 PG，文件名和目录权威归 MDS，块镜像由 librbd 映射成对象操作。MON 给出集群地图，MGR 的策略可以请求变更。两者都不转送普通对象写的载荷。

<a id="map"></a>

## 系统分层与交互

[![Ceph 系统分层与交互](images/map.svg)](images/map.svg)

图中 16 个框对应本书涉及的服务、进程内模块和外部接口。虚线表示控制信息，实线表示数据路径或执行依赖。按箭头方向读动作。反向的结果、事件和回调另画一条线，普通回包省略。同一角色可以有多个实例。

### 以一次 4096 字节的写检验层次

| 问题 | 去哪里找 | 能确认的边界 |
|---|---|---|
| 写入被受理了吗 | [IoCtxImpl](01-aio.md) → [Objecter](02-objecter.md) | 对象 ledger 的区间是 [8192,12288)，同一操作可以发出多轮消息 |
| 哪台 OSD 会收到 | [本地地图](03-placement.md) → [消息层](04-messenger.md) → [分片队列](05-dispatch.md) | acting 和主分片来自地图，连接确认不结算对象事务 |
| 谁可以回复 | [主 PG 去重](06-primary.md) → [复制后端](07-replication.md) → [本地事务](08-bluestore.md) | 本地和远端分别移除自己的等待项，最后一方触发总回调，再检查操作是否已中止 |
| 没收到回复怎么办 | [尝试号](02-objecter.md) → [版本等待](06-primary.md) → [对等协商](10-peering.md) | 旧轮次回包、同身份重传和主分片换届分别依赖不同的历史 |

假设 B 和 C 已报告落盘，A 的提交回调还在排队。等待集合仍有 A。若 A 随后成功并发出应答，网络却丢了应答，客户端不知道结果。服务端能否复用结果取决于请求身份及历史是否保留。读回同一区间时沿[对象大小裁剪与本地缓存](08-bluestore.md)核对，不能把消息发送轮次当成对象版本。

### 哪些边只在特定入口出现

- CephFS 可以直连库，也可以从 [libcephfs_proxy 建立本地连接](../../src/libcephfs_proxy/libcephfs_proxy.c#L108)，由 [libcephfsd 接收挂载](../../src/libcephfs_proxy/libcephfsd.c#L413)，再[调用真正的库](../../src/libcephfs_proxy/proxy_mount.c#L1439)。[文件客户端请求元数据](../../src/client/Client.cc#L2641) 和[数据条带寻址](20-striper.md)随后分开。
- [librbd 的对象读](../../src/librbd/io/ObjectRequest.cc#L307) 和 [RGW 的 RADOS 驱动](../../src/rgw/driver/rados/rgw_rados.cc#L1921) 复用对象存储，但镜像锁、桶索引和多站点进度分别归各自入口。rbd-mirror 是独立回放角色。
- 经典 OSD 的 [PGBackend 事务提交](../../src/osd/PrimaryLogPG.cc#L13711) 分复制与纠删。BlueStore 选用 [BlueRocksEnv](../../src/os/bluestore/BlueStore.cc#L4682) 时才追 BlueFS。换到 [Crimson](28-crimson.md) 后从 FuturizedStore 工厂重新判断，只有选择 [SeaStore](29-seastore.md) 才沿该日志路径继续。

<a id="arrows"></a>

### 沿箭头查源码

按组件名称及动作查找连线。主图保留影响结果判断的应答和回调，其余应答省略。层名概括代码职责，具体入口见下方组件表。查找回调时先确定谁保留等待状态，再查谁有权移除它。

| 方向与动作 | 接口或传递方式 | 何时发生，接收方做什么 | 源码依据 |
|---|---|---|---|
| [MGR](#role-g) → [MON](#role-m)　建权重集 | MON 命令 | 以兼容权重集为例，均衡器请求创建，MON 解析命令并校验。调整计划本身没有直接改写集群地图。 | [发出命令](../../src/pybind/mgr/balancer/module.py#L1850) · [解析命令](../../src/mon/OSDMonitor.cc#L14760) |
| [CephFS 客户端](#role-f) → [RADOS 客户端](#role-r)　读取区间 | 进程内接口 | CephFS 通过绑定 Objecter 的 Filer 做文件数据读，元数据请求另走 MDS。 | [提交区间读](../../src/client/Client.cc#L12691) · [交给对象路由](../../src/osdc/Filer.cc#L89) |
| [librbd](#role-b) → [RADOS 客户端](#role-r)　读取对象 | 进程内接口 | 镜像读把对象名和读区间交给 neorados，再由 Objecter 发送。 | [提交对象读](../../src/librbd/io/ObjectRequest.cc#L307) · [移交路由](../../src/neorados/RADOS.cc#L1184) |
| [libcephfs_proxy](#role-p) → [libcephfsd](#role-a)　代理挂载 | Unix 域套接字 | 仅使用代理库时，挂载入口编码 MOUNT，独立守护进程验证句柄再挂载。 | [发出挂载](../../src/libcephfs_proxy/libcephfs_proxy.c#L1186) · [挂载处理](../../src/libcephfs_proxy/libcephfsd.c#L413) |
| [经典 OSD](#role-o) → [BlueStore](#role-l)　提交事务 | ObjectStore 接口 | 以经典复制池使用 BlueStore 为例，后端经父 PG 的存储接口提交本地事务。队列接受后另等提交回调。 | [交给父PG](../../src/osd/ReplicatedBackend.cc#L876) · [存储入口](../../src/os/bluestore/BlueStore.cc#L13115) |
| [Crimson](#role-x) → [SeaStore](#role-s)　选用后端 | 进程内接口 | Crimson 只有在工厂选中 seastore 时才走此实现。事务管理器负责后续日志提交。 | [选择 SeaStore](../../src/crimson/os/futurized_store.cc#L25) · [日志提交](../../src/crimson/os/seastore/transaction_manager.cc#L1110) |
| [CephFS 客户端](#role-f) → [MDS](#role-d)　请求元数据 | MClientRequest | 客户端用会话向 MDS 发请求，MDS 按消息类型接收。早回复仍可能留下等待。 | [发起请求](../../src/client/Client.cc#L2641) · [MDS分派](../../src/mds/Server.cc#L463) |
| [MON](#role-m) → [RADOS 客户端](#role-r)　下发地图 | MOSDMap | 订阅起点决定 MON 发送的范围。Objecter 检查版本是否连续，决定如何更新本地映射。 | [检查订阅](../../src/mon/OSDMonitor.cc#L6106) · [处理地图](../../src/osdc/Objecter.cc#L1728) |
| [RADOS 客户端](#role-r) → [Messenger](#role-n)　发送消息 | Messenger | 对象操作交给连接。远端异步连接将消息转给协议，发送函数返回时可能还在队列里。 | [提交消息](../../src/osdc/Objecter.cc#L5531) · [交给协议](../../src/msg/async/AsyncConnection.cc#L762) |
| [Messenger](#role-n) → [经典 OSD](#role-o)　分派请求 | Messenger | OSD 注册为客户端消息的接收方。进入快速分派后仍需按映射和分片排队。 | [注册分派器](../../src/osd/OSD.cc#L4350) · [快速分派](../../src/osd/OSD.cc#L8647) |
| [RGW](#role-w) → [RADOS 客户端](#role-r)　读取属性 | 进程内接口 | 选择 RADOS 驱动时，网关通过池上下文读对象头的长度、时间和属性。此处与桶索引的写入收尾无关。 | [提交异步操作](../../src/rgw/driver/rados/rgw_rados.cc#L8801) · [分派异步读](../../src/librados/librados_cxx.cc#L2092) |
| [libcephfsd](#role-a) → [CephFS 客户端](#role-f)　调用挂载 | 进程内接口 | 守护进程中的挂载实现使用 libcephfs，代理进程与代理库分别承担两端。 | [调用挂载](../../src/libcephfs_proxy/proxy_mount.c#L1439) · [挂载入口](../../src/libcephfs.cc#L798) |
| [RADOS 客户端](#role-r) → [Buffer](#role-u)　使用缓冲 | 进程内接口 | Objecter 保存读结果缓冲区，按布局重组多个结果。箭头表示对字节视图的依赖。 | [输出指针](../../src/osdc/Objecter.h#L107) · [重组结果](../../src/osdc/Objecter.cc#L7323) |
| [经典 OSD](#role-o) → [经典 OSD](#role-o)　复制操作 | 集群 Messenger | 普通复制池的主端提交同伴操作，远端按复制消息进入处理路径。 | [发送同伴操作](../../src/osd/ReplicatedBackend.cc#L1597) · [接收复制](../../src/osd/ReplicatedBackend.cc#L305) |
| [MDS](#role-d) → [RADOS 客户端](#role-r)　写日志头 | 进程内接口 | MDS 的 Journaler 通过 Objecter 写入日志头，日志等待按位置管理。 | [写入对象](../../src/osdc/Journaler.cc#L656) · [挂接等待者](../../src/osdc/Journaler.cc#L1005) |
| [rbd-mirror](#role-i) → [librbd](#role-b)　回放日志 | 进程内接口 | 日志镜像路径把事件交给本地 librbd 回放器。可继续与本地已提交是不同通知。 | [转交事件](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1404) · [回放入口](../../src/librbd/journal/Replay.cc#L270) |
| [BlueStore](#role-l) → [经典 OSD](#role-o)　提交通知 | 本地提交回调 | 在 BlueStore 的 KV_DONE 路径先排入回调，实际执行时复制后端才从等待集合中删除本地分片。 | [排入回调](../../src/os/bluestore/BlueStore.cc#L11933) · [移除本地](../../src/osd/ReplicatedBackend.cc#L901) |
| [MDS](#role-d) → [CephFS 客户端](#role-f)　提前应答 | MClientReply | 允许早回复的变更会带 unsafe。客户端保留会话等待项，后续安全回复另行结算。 | [设置标志](../../src/mds/Server.cc#L2657) · [保留等待项](../../src/client/Client.cc#L3538) |
| [经典 OSD](#role-o) → [经典 OSD](#role-o)　回报提交 | 集群 Messenger | 同伴在复制提交路径构造 ONDISK 响应。主端按实际发送分片注销，单独的 ACK 不会注销。 | [构造应答](../../src/osd/ReplicatedBackend.cc#L1763) · [检验标志](../../src/osd/ReplicatedBackend.cc#L952) |
| [经典 OSD](#role-o) → [RADOS 客户端](#role-r)　回复对象写 | MOSDOpReply | 主端经 Messenger 发送对象响应。客户端还需核对请求身份和尝试号。 | [发送回复](../../src/osd/PrimaryLogPG.cc#L5400) · [接收响应](../../src/osdc/Objecter.cc#L1461) |

本地代理通过[Unix 域流套接字](../../src/libcephfs_proxy/proxy_link.c#L73)传递请求。经典复制写由[父 PG 转交对象存储](../../src/osd/PrimaryLogPG.h#L544)，[注册的本地回调](../../src/osd/ReplicatedBackend.cc#L867)和同伴应答共同决定完成时点。

<a id="roles"></a>

## 组件与层次

| 职责区域 | 按角色进入独立详图 |
|---|---|
| 控制面与元数据 | [MDS](architecture.md#role-d)　·　[MON](architecture.md#role-m)　·　[MGR](architecture.md#role-g)　·　[rbd-mirror](architecture.md#role-i) |
| 数据面 · 客户端与网关 | [CephFS 客户端](architecture.md#role-f)　·　[RADOS 客户端](architecture.md#role-r)　·　[librbd](architecture.md#role-b)　·　[RGW](architecture.md#role-w) |
| 数据面 · 可选代理与共享设施 | [Buffer](architecture.md#role-u)　·　[Messenger](architecture.md#role-n)　·　[libcephfs_proxy](architecture.md#role-p)　·　[libcephfsd](architecture.md#role-a) |
| 数据面 · 两套执行路径 | [BlueStore](architecture.md#role-l)　·　[经典 OSD](architecture.md#role-o)　·　[Crimson](architecture.md#role-x)　·　[SeaStore](architecture.md#role-s) |

按总图中的组件名找到对应区域。层名所在的虚线框标出职责边界，内侧实框为具体成员。同一行的成员并列，层的上下位置不表示执行顺序。进入章节后，红框在相同位置标出参与方，第二张图只展开当前判断所在的组件。

[![各组件内部分层总览](images/layers.svg)](images/layers.svg)

<a id="role-d"></a>

## MDS · 子树权威与日志

控制面与元数据　/　[元数据](#layer-d1)　·　[事件日志](#layer-d2)

[![MDS内部职责](images/role-D.svg)](images/role-D.svg)

**Server → MDLog**　[提交元数据事件](../../src/mds/Server.cc#L2479)。允许早回复时仍须完成日志提交。

<a id="layer-d1"></a>

### 元数据

| 实现入口 | 状态、条件和交接 |
|---|---|
| [Server](../../src/mds/Server.cc#L2435) | 变更可先尝试早回复，再移交日志。 |
| [Migrator](../../src/mds/Migrator.cc#L2484) | 维护迁移编号与阶段，收到导出确认后仍需记账。 |

<a id="layer-d2"></a>

### 事件日志

| 实现入口 | 状态、条件和交接 |
|---|---|
| [MDLog](../../src/mds/MDLog.cc#L789) | 编码事件并记录追加位置。 |
| [Journaler](../../src/osdc/Journaler.cc#L1005) | 按位置保管安全等待者，底层通过对象请求写入。 |

[回到总图](#map)　·　[第 21 章](21-mds.md)　·　[第 22 章](22-journal.md)　·　[第 23 章](23-migration.md)

<a id="role-m"></a>

## MON · 集群历史与地图

控制面与元数据　/　[映射服务](#layer-m1)　·　[一致性](#layer-m2)

[![MON内部职责](images/role-M.svg)](images/role-M.svg)

**OSDMonitor → 订阅者**　[发送地图更新](../../src/mon/OSDMonitor.cc#L6106)。订阅起点决定发送范围。

<a id="layer-m1"></a>

### 映射服务

| 实现入口 | 状态、条件和交接 |
|---|---|
| [OSDMonitor](../../src/mon/OSDMonitor.cc#L2474) | 登记增量和对应版本。 |
| [订阅分发](../../src/mon/OSDMonitor.cc#L6106) | 依据订阅起点决定可发送的地图。 |

<a id="layer-m2"></a>

### 一致性

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ElectionLogic](../../src/mon/ElectionLogic.cc#L240) | 选举阶段检查支持票。 |
| [Paxos](../../src/mon/Paxos.cc#L970) | 既定成员内检查接受集合，再启动本地提交。 |

[回到总图](#map)　·　[第 10 章](10-peering.md)　·　[第 13 章](13-quorum.md)　·　[第 14 章](14-epochs.md)　·　[第 16 章](16-manager.md)

<a id="role-g"></a>

## MGR · 管理角色与策略

控制面与元数据　/　[管理服务](#layer-g1)　·　[均衡策略](#layer-g2)

[![MGR内部职责](images/role-G.svg)](images/role-G.svg)

**balancer → MON**　[请求创建兼容权重集](../../src/pybind/mgr/balancer/module.py#L1850)。命令成功后再请求 CRUSH 现状。

**MON → balancer**　[返回命令状态](../../src/mon/OSDMonitor.cc#L14760)，再看[接收后的处理](../../src/pybind/mgr/balancer/module.py#L1855)。

<a id="layer-g1"></a>

### 管理服务

| 实现入口 | 状态、条件和交接 |
|---|---|
| [MgrStandby](../../src/mgr/MgrStandby.cc#L552) | 根据映射决定是否创建活动实例。 |
| [DaemonServer](../../src/mgr/DaemonServer.cc#L918) | 识别守护进程上报的来源。 |

<a id="layer-g2"></a>

### 均衡策略

| 实现入口 | 状态、条件和交接 |
|---|---|
| [balancer](../../src/pybind/mgr/balancer/module.py#L828) | 从已保存的计划中选择，自动均衡和优化状态影响准入。 |
| [MON命令](../../src/pybind/mgr/balancer/module.py#L1850) | 向监视器请求创建兼容权重集，数据另行迁移。 |

[回到总图](#map)　·　[第 16 章](16-manager.md)

<a id="role-i"></a>

## rbd-mirror · 异地回放

控制面与元数据　/　[实例管理](#layer-i1)　·　[回放进度](#layer-i2)

[![rbd-mirror内部职责](images/role-I.svg)](images/role-I.svg)

**日志回放器 → 远端日志客户端**　[报告条目已提交](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1455)。仅本地提交成功时通知。

<a id="layer-i1"></a>

### 实例管理

| 实现入口 | 状态、条件和交接 |
|---|---|
| [PoolReplayer](../../src/tools/rbd_mirror/PoolReplayer.cc#L782) | 初始化成功后登记各命名空间的回放器。 |

<a id="layer-i2"></a>

### 回放进度

| 实现入口 | 状态、条件和交接 |
|---|---|
| [日志回放](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1455) | 本地提交成功后通知远端日志客户端。 |
| [快照回放](../../src/tools/rbd_mirror/image_replayer/snapshot/Replayer.cc#L1554) | 另一路径要核对快照进度能否保存。 |

[回到总图](#map)　·　[第 19 章](19-mirror.md)

<a id="role-f"></a>

## CephFS 客户端 · 文件偏移与会话

数据面 · 客户端与网关　/　[文件请求](#layer-f1)

[![CephFS 客户端内部职责](images/role-F.svg)](images/role-F.svg)

**Client → MDS**　[发送元数据请求](../../src/client/Client.cc#L2641)。unsafe 回复先挂回会话。

**MDS → Client**　[提前应答携带 unsafe](../../src/mds/Server.cc#L2657)，再看[接收后的处理](../../src/client/Client.cc#L3538)。

<a id="layer-f1"></a>

### 文件请求

| 实现入口 | 状态、条件和交接 |
|---|---|
| [Client](../../src/client/Client.cc#L3538) | 用会话跟踪未安全的元数据请求。 |
| [Striper](../../src/osdc/Striper.cc#L334) | 计算对象区间并保留各段回填位置。 |

[回到总图](#map)　·　[第 20 章](20-striper.md)　·　[第 21 章](21-mds.md)

<a id="role-r"></a>

## RADOS 客户端 · 对象请求与尝试

数据面 · 客户端与网关　/　[提交接口](#layer-r1)　·　[对象路由](#layer-r2)

[![RADOS 客户端内部职责](images/role-R.svg)](images/role-R.svg)

**IoCtxImpl → Objecter**　[提交对象写](../../src/librados/IoCtxImpl.cc#L1310)。受理返回与完成通知分开。

<a id="layer-r1"></a>

### 提交接口

| 实现入口 | 状态、条件和交接 |
|---|---|
| [IoCtxImpl](../../src/librados/IoCtxImpl.cc#L392) | 持锁记录写序号和在途完成对象。 |
| [完成处理](../../src/librados/IoCtxImpl.cc#L2689) | 在完成对象上写入返回值并发通知。 |

<a id="layer-r2"></a>

### 对象路由

| 实现入口 | 状态、条件和交接 |
|---|---|
| [Objecter](../../src/osdc/Objecter.cc#L5788) | 追踪发包轮次，丢弃携带旧尝试号的应答。 |
| [OSDMap](../../src/osd/OSDMap.cc#L4080) | 使用本地地图确定实际服务集合，缺临时结果时回退。 |

[回到总图](#map)　·　[第 01 章](01-aio.md)　·　[第 02 章](02-objecter.md)　·　[第 03 章](03-placement.md)　·　[第 04 章](04-messenger.md)　·　[第 05 章](05-dispatch.md)　·　[第 06 章](06-primary.md)　·　[第 07 章](07-replication.md)　·　[第 14 章](14-epochs.md)　·　[第 15 章](15-caps.md)　·　[第 17 章](17-rbd.md)　·　[第 18 章](18-exclusive.md)　·　[第 20 章](20-striper.md)　·　[第 22 章](22-journal.md)　·　[第 25 章](25-put.md)　·　[第 30 章](30-buffers.md)

<a id="role-b"></a>

## librbd · 镜像区间与独占锁

数据面 · 客户端与网关　/　[镜像请求](#layer-b1)　·　[独占协调](#layer-b2)

[![librbd内部职责](images/role-B.svg)](images/role-B.svg)

**ImageRequest → C_ObjectReadRequest**　[构造区间完成对象](../../src/librbd/io/ImageRequest.cc#L535)。最后一份结果触发汇总。

<a id="layer-b1"></a>

### 镜像请求

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ImageRequest](../../src/librbd/io/ImageRequest.cc#L507) | 将镜像范围拆成对象区间。 |
| [AioCompletion](../../src/librbd/io/AioCompletion.cc#L271) | 最后一个子请求完成时触发汇总。 |

<a id="layer-b2"></a>

### 独占协调

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ExclusiveLock](../../src/librbd/ExclusiveLock.cc#L65) | 对普通请求检查锁状态与阻塞策略。 |
| [PostAcquireRequest](../../src/librbd/exclusive_lock/PostAcquireRequest.cc#L130) | 获取锁后的工作包含日志开启，和内部准入分开核对。 |

[回到总图](#map)　·　[第 17 章](17-rbd.md)　·　[第 18 章](18-exclusive.md)　·　[第 19 章](19-mirror.md)

<a id="role-w"></a>

## RGW · 请求与桶索引

数据面 · 客户端与网关　/　[协议入口](#layer-w1)　·　[对象提交](#layer-w2)　·　[后台同步](#layer-w3)

[![RGW内部职责](images/role-W.svg)](images/role-W.svg)

**RGWPutObj → 写入处理器**　[请求完成写入](../../src/rgw/rgw_op.cc#L6083)。传入属性和条件头，后续仍须检查结果。

<a id="layer-w1"></a>

### 协议入口

| 实现入口 | 状态、条件和交接 |
|---|---|
| [rgw_process](../../src/rgw/rgw_process.cc#L519) | 完成权限和参数检查后执行操作，随后进入协议收尾。 |

<a id="layer-w2"></a>

### 对象提交

| 实现入口 | 状态、条件和交接 |
|---|---|
| [RGWPutObj](../../src/rgw/rgw_op.cc#L6083) | 完成时传入属性和条件头。 |
| [RGWRados](../../src/rgw/driver/rados/rgw_rados.cc#L4211) | 写入结果不明时避免误撤销索引准备项。 |

<a id="layer-w3"></a>

### 后台同步

| 实现入口 | 状态、条件和交接 |
|---|---|
| [数据同步](../../src/rgw/driver/rados/rgw_data_sync.cc#L2290) | 排空后按取页时记录的失标和丢锁标志决定是否写进度。 |
| [垃圾回收](../../src/rgw/driver/rados/rgw_gc.cc#L156) | 单独登记回收链与等待时间。 |

[回到总图](#map)　·　[第 24 章](24-gateway.md)　·　[第 25 章](25-put.md)　·　[第 26 章](26-multisite.md)

<a id="role-u"></a>

## Buffer · 字节视图与寿命

数据面 · 可选代理与共享设施　/　[缓冲链](#layer-u1)　·　[载荷视图](#layer-u2)

[![Buffer内部职责](images/role-U.svg)](images/role-U.svg)

**buffer::list → buffer::ptr**　[构造共享切片](../../src/common/buffer.cc#L471)。新视图保留底层引用。

<a id="layer-u1"></a>

### 缓冲链

| 实现入口 | 状态、条件和交接 |
|---|---|
| [buffer::list](../../src/common/buffer.cc#L2032) | 保存节点和区间，跨节点时重置段内偏移。 |

<a id="layer-u2"></a>

### 载荷视图

| 实现入口 | 状态、条件和交接 |
|---|---|
| [buffer::ptr](../../src/common/buffer.cc#L471) | 切片保留原始内存引用，在已有偏移上累加。 |

[回到总图](#map)　·　[第 30 章](30-buffers.md)

<a id="role-n"></a>

## Messenger · 连接级可靠性

数据面 · 可选代理与共享设施　/　[帧管理](#layer-n1)

[![Messenger内部职责](images/role-N.svg)](images/role-N.svg)

**ProtocolV2 → 待释放批次**　[移出已确认的队首消息](../../src/msg/async/ProtocolV2.cc#L782)。仅可靠模式，每轮还受批量上限约束。

<a id="layer-n1"></a>

### 帧管理

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ProtocolV2](../../src/msg/async/ProtocolV2.cc#L763) | 按连接策略处理 ACK。 |
| [重连队列](../../src/msg/async/ProtocolV2.cc#L262) | 将待发消息交回重发路径，业务重试由上层决定。 |

[回到总图](#map)　·　[第 02 章](02-objecter.md)　·　[第 04 章](04-messenger.md)

<a id="role-p"></a>

## libcephfs_proxy · 本地代理库

数据面 · 可选代理与共享设施　/　[客户端连接](#layer-p1)

[![libcephfs_proxy内部职责](images/role-P.svg)](images/role-P.svg)

**代理库 → libcephfsd**　[发送 MOUNT 请求](../../src/libcephfs_proxy/libcephfs_proxy.c#L1186)。直接使用 libcephfs 时绕过代理。

<a id="layer-p1"></a>

### 客户端连接

| 实现入口 | 状态、条件和交接 |
|---|---|
| [proxy_link_client](../../src/libcephfs_proxy/libcephfs_proxy.c#L108) | 可选代理以本地连接请求守护进程，直接链接 libcephfs 时绕过。 |

[回到总图](#map)　·　[第 20 章](20-striper.md)

<a id="role-a"></a>

## libcephfsd · 独立代理进程

数据面 · 可选代理与共享设施　/　[服务分派](#layer-a1)　·　[实际挂载](#layer-a2)

[![libcephfsd内部职责](images/role-A.svg)](images/role-A.svg)

**libcephfsd → proxy_mount_mount**　[分派挂载请求](../../src/libcephfs_proxy/libcephfsd.c#L413)。实际挂载交给 libcephfs。

<a id="layer-a1"></a>

### 服务分派

| 实现入口 | 状态、条件和交接 |
|---|---|
| [libcephfsd_mount](../../src/libcephfs_proxy/libcephfsd.c#L413) | 服务端检查句柄并将根路径交给挂载层。 |

<a id="layer-a2"></a>

### 实际挂载

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ceph_create](../../src/libcephfs_proxy/proxy_mount.c#L1021) | 初始化实际客户端句柄。 |
| [ceph_mount](../../src/libcephfs_proxy/proxy_mount.c#L1439) | 在进程中挂载，后续文件操作走 CephFS 客户端。 |

[回到总图](#map)　·　[第 20 章](20-striper.md)

<a id="role-l"></a>

## BlueStore · 本地对象事务

数据面 · 两套执行路径　/　[本地提交](#layer-l1)　·　[文件支撑](#layer-l2)

[![BlueStore内部职责](images/role-L.svg)](images/role-L.svg)

**BlueStore → 提交队列或 finisher**　[排入提交回调](../../src/os/bluestore/BlueStore.cc#L11927)。入队后仍需执行回调。

<a id="layer-l1"></a>

### 本地提交

| 实现入口 | 状态、条件和交接 |
|---|---|
| [TransContext](../../src/os/bluestore/BlueStore.cc#L11927) | 键值提交后把回调排入集合队列或 finisher。 |
| [延迟写](../../src/os/bluestore/BlueStore.cc#L13156) | 用键值事务记录尚待执行的写。 |

<a id="layer-l2"></a>

### 文件支撑

| 实现入口 | 状态、条件和交接 |
|---|---|
| [BlueRocksEnv](../../src/os/bluestore/BlueRocksEnv.cc#L298) | 使用 BlueFS 时区分刷新和同步。 |
| [BlueFS](../../src/os/bluestore/BlueFS.cc#L5191) | 比较日志稳定序号和本文件的脏序号。 |

[回到总图](#map)　·　[第 07 章](07-replication.md)　·　[第 08 章](08-bluestore.md)　·　[第 09 章](09-bluefs.md)

<a id="role-o"></a>

## 经典 OSD · 分片状态与提交

数据面 · 两套执行路径　/　[请求调度](#layer-o1)　·　[对象语义](#layer-o2)　·　[后端提交](#layer-o3)　·　[恢复维护](#layer-o4)

[![经典 OSD内部职责](images/role-O.svg)](images/role-O.svg)

**PrimaryLogPG → PGBackend**　[提交对象事务](../../src/osd/PrimaryLogPG.cc#L13711)。复制池和纠删池各自汇合。

**PGBackend → PrimaryLogPG**　[复制池收齐后触发总回调](../../src/osd/ReplicatedBackend.cc#L906)，再看[接收后的处理](../../src/osd/PrimaryLogPG.cc#L13694)。

<a id="layer-o1"></a>

### 请求调度

| 实现入口 | 状态、条件和交接 |
|---|---|
| [OSD](../../src/osd/OSD.cc#L11236) | 按分片排入工作队列，执行前复查映射。 |
| [OSDCap](../../src/osd/OSDCap.cc#L485) | 结合会话授权与操作需求检查权限。 |

<a id="layer-o2"></a>

### 对象语义

| 实现入口 | 状态、条件和交接 |
|---|---|
| [PrimaryLogPG](../../src/osd/PrimaryLogPG.cc#L2802) | 根据版本决定立即回复或保留等待项。 |
| [对象类](../../src/osd/PrimaryLogPG.cc#L7544) | 按调用前后的读写增量检查方法声明。 |

<a id="layer-o3"></a>

### 后端提交

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ReplicatedBackend](../../src/osd/ReplicatedBackend.cc#L827) | 为本轮参与者建立等待集合。 |
| [ECCommon](../../src/osd/ECCommon.cc#L1510) | 纠删路径还要检查缓存待办，不能用可解码数替代。 |

<a id="layer-o4"></a>

### 恢复维护

| 实现入口 | 状态、条件和交接 |
|---|---|
| [PeeringState](../../src/osd/PeeringState.cc#L10113) | 检查日志覆盖能否接续。 |
| [回填](../../src/osd/PrimaryLogPG.cc#L17044) | 对照待更新项和最早在途对象推进边界。 |

[回到总图](#map)　·　[第 01 章](01-aio.md)　·　[第 03 章](03-placement.md)　·　[第 05 章](05-dispatch.md)　·　[第 06 章](06-primary.md)　·　[第 07 章](07-replication.md)　·　[第 08 章](08-bluestore.md)　·　[第 10 章](10-peering.md)　·　[第 11 章](11-backfill.md)　·　[第 12 章](12-erasure.md)　·　[第 15 章](15-caps.md)　·　[第 27 章](27-cls.md)

<a id="role-x"></a>

## Crimson · 异步 OSD 与事务

数据面 · 两套执行路径　/　[事务管理](#layer-x1)　·　[存储选择](#layer-x2)

[![Crimson内部职责](images/role-X.svg)](images/role-X.svg)

**ReplicatedBackend → 待确认事务**　[依事务号核对分片](../../src/crimson/osd/replicated_backend.cc#L373)。参与集合变化使旧等待异常结束。

<a id="layer-x1"></a>

### 事务管理

| 实现入口 | 状态、条件和交接 |
|---|---|
| [ReplicatedBackend](../../src/crimson/osd/replicated_backend.cc#L175) | 在本实现的事务表中按编号登记等待。 |
| [集合变更](../../src/crimson/osd/replicated_backend.cc#L345) | 用异常结束原等待，隔离旧分片集合。 |

<a id="layer-x2"></a>

### 存储选择

| 实现入口 | 状态、条件和交接 |
|---|---|
| [FuturizedStore](../../src/crimson/os/futurized_store.cc#L20) | 按实际类型名创建后端，只有对应分支才进入 SeaStore。 |

[回到总图](#map)　·　[第 28 章](28-crimson.md)　·　[第 29 章](29-seastore.md)

<a id="role-s"></a>

## SeaStore · 原生事务与回收

数据面 · 两套执行路径　/　[事务提交](#layer-s1)　·　[空间回收](#layer-s2)

[![SeaStore内部职责](images/role-S.svg)](images/role-S.svg)

**TransactionManager → Journal**　[提交日志记录](../../src/crimson/os/seastore/transaction_manager.cc#L1110)。提交结果提供记录基址。

<a id="layer-s1"></a>

### 事务提交

| 实现入口 | 状态、条件和交接 |
|---|---|
| [TransactionManager](../../src/crimson/os/seastore/transaction_manager.cc#L1053) | 先处理外置区间，再更新映射和提交日志。 |
| [日志提交](../../src/crimson/os/seastore/transaction_manager.cc#L1110) | 由提交结果提取位置，供后续收尾。 |

<a id="layer-s2"></a>

### 空间回收

| 实现入口 | 状态、条件和交接 |
|---|---|
| [AsyncCleaner](../../src/crimson/os/seastore/async_cleaner.h#L696) | 综合尾部约束确定可回收范围，避免越过仍有依赖的记录。 |

[回到总图](#map)　·　[第 29 章](29-seastore.md)

<a id="questions"></a>

## 从实现反查系统位置

先选正在看的文件和判断。左边回到组件，中间直达源码，右边回到完整场景。

| 位置 | 核对判断 | 场景 |
|---|---|
| [RADOS 客户端 / 提交接口](#layer-r1) | [IoCtxImpl.cc · 队首是否已经越过 7](../../src/librados/IoCtxImpl.cc#L477) | [01　异步写已经返回 0，应用现在知道什么？](01-aio.md) |
| [RADOS 客户端 / 对象路由](#layer-r2) | [Objecter.cc · 应答带的非负尝试号是否仍匹配](../../src/osdc/Objecter.cc#L5788) | [02　同一笔写换了目标，迟到的回复还算数吗？](02-objecter.md) |
| [RADOS 客户端 / 对象路由](#layer-r2) | [OSDMap.cc · 过滤后的 acting 是否为空](../../src/osd/OSDMap.cc#L4080) | [03　为什么 CRUSH 给出的第一个 OSD 可能没有收到写入？](03-placement.md) |
| [Messenger / 帧管理](#layer-n1) | [ProtocolV2.cc · 连接策略是否为 lossy](../../src/msg/async/ProtocolV2.cc#L763) | [04　收到连接确认，就能通知用户写成功吗？](04-messenger.md) |
| [经典 OSD / 请求调度](#layer-o1) | [OSD.cc · 非旧路径且支持拆分后重发吗](../../src/osd/OSD.cc#L8753) | [05　消息已到 OSD，为什么还没有开始执行对象操作？](05-dispatch.md) |
| [经典 OSD / 对象语义](#layer-o2) | [PrimaryLogPG.cc · already_complete 是否成立](../../src/osd/PrimaryLogPG.cc#L2802) | [06　丢了回包再写一次，主 PG 会重新修改对象吗？](06-primary.md) |
| [经典 OSD / 后端提交](#layer-o3) | [ReplicatedBackend.cc · 本地提交移除 A 后集合是否为空](../../src/osd/ReplicatedBackend.cc#L901) | [07　本地和两份副本，谁最后触发写回包？](07-replication.md) |
| [BlueStore / 本地提交](#layer-l1) | [BlueStore.cc · 集合是否配置了提交队列](../../src/os/bluestore/BlueStore.cc#L11927) | [08　BlueStore 在什么位置交回本地提交？](08-bluestore.md) |
| [BlueStore / 文件支撑](#layer-l2) | [BlueFS.cc · 全局稳定序号是否仍小于 12](../../src/os/bluestore/BlueFS.cc#L5191) | [09　BlueFS 同步一个文件，要等到哪一版日志？](09-bluefs.md) |
| [经典 OSD / 恢复维护](#layer-o4) | [PeeringState.cc · 本地 last_update 能否接上日志尾](../../src/osd/PeeringState.cc#L10113) | [10　重新选主后，哪份 PG 历史可以用来恢复？](10-peering.md) |
| [经典 OSD / 恢复维护](#layer-o4) | [PrimaryLogPG.cc · 还有待结算的回填更新吗](../../src/osd/PrimaryLogPG.cc#L17044) | [11　回填扫描已经走到末尾，为什么还不能宣布完成？](11-backfill.md) |
| [经典 OSD / 后端提交](#layer-o3) | [ECCommon.cc · pending_cache_ops 也为零吗](../../src/osd/ECCommon.cc#L1510) | [12　纠删池里，能读出对象和写入已提交有何区别？](12-erasure.md) |
| [MON / 一致性](#layer-m2) | [Paxos.cc · accepted 与本轮成员集合相等吗](../../src/mon/Paxos.cc#L970) | [13　三台 Monitor 在线，收到几份接受消息才会提交？](13-quorum.md) |
| [RADOS 客户端 / 对象路由](#layer-r2) | [Objecter.cc · 手里的增量能否接上本地地图](../../src/osdc/Objecter.cc#L1781) | [14　集群已发布新图，客户端为什么还按旧图发包？](14-epochs.md) |
| [经典 OSD / 对象语义](#layer-o2) | [PrimaryLogPG.cc · 会话权限覆盖本次操作吗](../../src/osd/PrimaryLogPG.cc#L2524) | [15　身份已确认，为什么这笔对象操作仍然返回 EPERM？](15-caps.md) |
| [MGR / 均衡策略](#layer-g2) | [module.py · 自动均衡或优化仍在运行吗](../../src/pybind/mgr/balancer/module.py#L828) | [16　管理服务已经切换，均衡计划也会立刻执行吗？](16-manager.md) |
| [librbd / 镜像请求](#layer-b1) | [AioCompletion.cc · pending_count 扣减前是多少](../../src/librbd/io/AioCompletion.cc#L271) | [17　一笔镜像读为什么会等两份对象结果？](17-rbd.md) |
| [librbd / 独占协调](#layer-b2) | [ExclusiveLock.cc · 检查的是内部操作还是普通管理请求](../../src/librbd/ExclusiveLock.cc#L100) | [18　镜像锁已经拿到，为什么管理操作仍要等待？](18-exclusive.md) |
| [rbd-mirror / 回放进度](#layer-i2) | [Replayer.cc · 上一条的本地提交是否成功](../../src/tools/rbd_mirror/image_replayer/journal/Replayer.cc#L1455) | [19　镜像复制正在处理下一条，上一条已经安全了吗？](19-mirror.md) |
| [CephFS 客户端 / 文件请求](#layer-f1) | [Striper.cc · 能否并入同一对象的前一个区间](../../src/osdc/Striper.cc#L313) | [20　一次文件读取经过三个条带，为什么只需要两个对象区间？](20-striper.md) |
| [CephFS 客户端 / 文件请求](#layer-f1) | [Client.cc · 这条回复是否标成安全](../../src/client/Client.cc#L3538) | [21　为什么元数据操作能在日志安全之前回复？](21-mds.md) |
| [MDS / 事件日志](#layer-d2) | [Journaler.cc · 调用者是否传入 onsafe](../../src/osdc/Journaler.cc#L1005) | [22　MDS 日志写指针前进了，等待者可以被唤醒吗？](22-journal.md) |
| [MDS / 元数据](#layer-d1) | [Migrator.cc · 目录、迁移阶段与事务号都匹配吗](../../src/mds/Migrator.cc#L2484) | [23　目录导出收到 ACK 后，为什么还不能解冻？](23-migration.md) |
| [RGW / 协议入口](#layer-w1) | [rgw_process.cc · 处理路径本身是否留下负值](../../src/rgw/rgw_process.cc#L813) | [24　为什么同一个上传请求会在四个不同位置提前结束？](24-gateway.md) |
| [RGW / 对象提交](#layer-w2) | [rgw_rados.cc · 错误是否为 ETIMEDOUT](../../src/rgw/driver/rados/rgw_rados.cc#L4211) | [25　最后一段数据被接收后，桶索引何时能看见新对象？](25-put.md) |
| [RGW / 后台同步](#layer-w3) | [rgw_data_sync.cc · 先前记录的 lost_bid 或 lost_lock 已置位吗](../../src/rgw/driver/rados/rgw_data_sync.cc#L2290) | [26　全量同步已经遍历最后一个键，为什么还不能切到增量？](26-multisite.md) |
| [经典 OSD / 对象语义](#layer-o2) | [PrimaryLogPG.cc · 新增读写是否违反方法的权限声明](../../src/osd/PrimaryLogPG.cc#L7544) | [27　对象类方法返回了结果，OSD 为什么还能改写它？](27-cls.md) |
| [Crimson / 事务管理](#layer-x1) | [replicated_backend.cc · 等待期间 acting 集合是否变化](../../src/crimson/osd/replicated_backend.cc#L345) | [28　Crimson 的本地事务与远端回复，谁负责完成这笔写？](28-crimson.md) |
| [SeaStore / 事务提交](#layer-s1) | [transaction_manager.cc · 能否补足差额](../../src/crimson/os/seastore/transaction_manager.cc#L866) | [29　SeaStore 已经写完外置数据，为什么事务还要等待日志？](29-seastore.md) |
| [Buffer / 缓冲链](#layer-u1) | [buffer.cc · 从首段偏移 3 截取 8 字节，如何分配](../../src/common/buffer.cc#L2032) | [30　拼接两个缓冲链，再截取中间一段，会复制多少数据？](30-buffers.md) |

静态走读基线为 [d84db77f9a](https://github.com/JeffPhoneix/mastering-storage-ceph/tree/d84db77f9a42469e60211f8808a3db04dd3605bc)。源码链接指向本阅读分支，点击图片可放大。 图中覆盖本书所读生产路径。外部系统只说明可见接口，未依据部署配置推断实例数量。

[返回首页](README.md)　·　[图与版本记录](../.repo-knowledge/README.md)
