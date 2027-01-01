# 16　管理服务已经切换，均衡计划也会立刻执行吗？

上一篇 [15 认证、会话与授权](15-caps.md)　·　[目录](README.md)　·　下一篇 [17 RBD 镜像读写与缓存](17-rbd.md)

[交接依据](architecture.md#arrows)　/　[G MGR 详图](images/role-G.svg)　/　[G2 均衡策略](architecture.md#layer-g2)　｜　相关角色　[MON](architecture.md#role-m)

[![Ceph 系统定位 · MGR](images/loc-16.svg)](images/loc-16.svg)

选举与映射由 Monitor 维护，Manager 消费集群状态，还可通过模块发起调节。把角色变更、状态收集、执行策略拆开，才能解释已经选出活动实例时，为什么并非每项管理工作都已经可用。

[![G2 均衡策略 · 自动均衡或优化仍在运行吗](images/manager.svg)](images/manager.svg)

手工执行计划时，自动均衡和优化状态都先于名称查找。先确定当前是否允许执行，再追踪计划是否存在以及命令能否成功。

从[用全局编号判断本机角色](../../src/mgr/MgrStandby.cc#L534)进入。关键判断见[依次核对运行状态和计划名](../../src/pybind/mgr/balancer/module.py#L828)。被选为活动实例后，继续追到实际工作何时允许开始。

## 从收到映射到具备服务能力

**[用全局编号判断本机角色 · MgrStandby.cc L534–537](../../src/mgr/MgrStandby.cc#L534)**

<a href="../../src/mgr/MgrStandby.cc#L534">

```cpp
auto &map = mmap->get_map();
dout(4) << "received map epoch " << map.get_epoch() << dendl;
// 以认证全局编号判定是否被选中，同名旧进程和新进程可能编号不同。
const bool active_in_map = map.active_gid == monc.get_global_id();
```

</a>

一个进程能收到映射，不代表它就是当前活动者。先检查 map.active_gid 与 Monitor 客户端的编号，再看 [模块集合变化时的处理](../../src/mgr/MgrStandby.cc#L544)。本例假设不需要重新启动进程。

**[初始化活动实例 · MgrStandby.cc L552–561](../../src/mgr/MgrStandby.cc#L552)**

<a href="../../src/mgr/MgrStandby.cc#L552">

```cpp
  if (active_in_map) {
    // 首次接任只创建一次，初始化期间收到新地图也会复用该对象。
    if (!active_mgr) {
      dout(1) << "Activating!" << dendl;
      // 将本轮地图和共享客户端交给主实例，后续由它启动 DaemonServer。
      active_mgr.reset(new Mgr(&monc, map, &py_module_registry,
                               client_messenger.get(), &objecter,
			       clog, audit_clog));
      // 将初始化排到主实例的工作队列，分派线程无需等待模块全部启动。
      active_mgr->background_init(new LambdaContext(
```

</a>

还没有 active_mgr 才需要构造它。注意 background_init 和 [回调里的信标](../../src/mgr/MgrStandby.cc#L566)。刚创建对象时就宣布服务都已可用，会漏掉这段后台工作。

**[决定是否在信标中公布服务地址 · MgrStandby.cc L393–401](../../src/mgr/MgrStandby.cc#L393)**

<a href="../../src/mgr/MgrStandby.cc#L393">

```cpp
bool available = false;
// 备用实例不参与初始化超时判断，始终报告尚不可用。
if (active_mgr != nullptr) {
  // 正常初始化未完成时才检查超时，超过期限会把主实例置为已初始化。
  available = active_mgr->is_initialized() || active_mgr->exceeded_initialization_expiration();
}

// 只有准备通告可用时才附上服务端地址，其他情况发送空地址集。
auto addrs = available ? active_mgr->get_server_addrs() : entity_addrvec_t();
```

</a>

available 有两个成立条件。初始化正常结束时可以发布，初始化超过期限时同样可能发布。用后者作为反例，收到带地址的活动信标仍不足以断定每个管理模块都已经正常启动。

## 谁提供调节所依赖的状态？

**[给一份上报确定来源身份 · DaemonServer.cc L918–925](../../src/mgr/DaemonServer.cc#L918)**

<a href="../../src/mgr/DaemonServer.cc#L918">

```cpp
DaemonKey key;
// 具名服务用服务名定位，否则取连接对端类型。
if (!m->service_name.empty()) {
  key.type = m->service_name;
} else {
  key.type = ceph_entity_type_name(m->get_connection()->get_peer_type());
}
key.name = m->daemon_name;
```

</a>

服务名存在时用它决定类型，否则还要查对端种类。后面还有 [拒绝不符合条件的报告](../../src/mgr/DaemonServer.cc#L930)。一条消息被接收不保证它会被用于更新集群视图，也不能推断各来源都处在同一采样时刻。

## 手工均衡计划什么时候能执行？

**[依次核对运行状态和计划名 · module.py L828–838](../../src/pybind/mgr/balancer/module.py#L828)**

<a href="../../src/pybind/mgr/balancer/module.py#L828">

```python
if self.active:
    return (-errno.EINVAL, '', 'Balancer enabled, disable to execute a plan')
if self.optimizing:
    return (-errno.EINVAL, '', 'Balancer finishing up....try again')
# 只执行已保存的计划，不重新优化或核对创建时的图版本。
plan_ = self.plans.get(plan)
# 名称不存在时没有可下发的增量。
if not plan_:
    return (-errno.ENOENT, '', f'plan {plan} not found')
# 等待执行路径返回状态码和 MON 的错误说明。
r, detail = self.execute(plan_)
```

</a>

自动均衡启用或上一轮优化尚未结束时，显式执行计划会提前返回。都满足后，才查找命名计划。计划不存在时报 -ENOENT。若执行函数正常返回，还要看 [删除计划并返回本次状态](../../src/pybind/mgr/balancer/module.py#L843)。仅看到计划从列表消失不能证明目标布局已经生效。

**换一个条件推演**　故意传入不存在的名字。自动均衡开启时先得到 EINVAL，关掉且优化结束后才可能得到 ENOENT。接管成功、计划存在与下发成功是三个独立条件。

对照[初始化活动实例](../../src/mgr/MgrStandby.cc#L552)，再回到[G2 均衡策略](architecture.md#layer-g2)。

## 谁能让兼容权重集的创建真正生效？

**[一条实际发给 MON 的命令 · module.py L1850–1855](../../src/pybind/mgr/balancer/module.py#L1850)**

<a href="../../src/pybind/mgr/balancer/module.py#L1850">

```python
self.send_command(result, 'mon', '', json.dumps({
    'prefix': 'osd crush weight-set create-compat',
    'format': 'json',
}), '')
# 等待回调写入返回码，成功后才读取更新后的图。
r, outb, outs = result.wait()
```

</a>

这里选取创建兼容权重集的路径。MGR 发送命令，等待命令结果。它不是每种均衡策略的必经步骤，也不表示对象已经迁移完毕。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [用全局编号判断本机角色](../../src/mgr/MgrStandby.cc#L534)
- [初始化活动实例](../../src/mgr/MgrStandby.cc#L552)
- [决定是否在信标中公布服务地址](../../src/mgr/MgrStandby.cc#L393)
- [给一份上报确定来源身份](../../src/mgr/DaemonServer.cc#L918)
- [依次核对运行状态和计划名](../../src/pybind/mgr/balancer/module.py#L828)

</details>

一份计划已经执行返回，所有对象都到了新位置吗？还要核查服务端记录的映射、各端实际采用的版本和回填进度。沿第 14、3、11 章继续。

**关联阅读**　[14　集群已发布新图，客户端为什么还按旧图发包？](14-epochs.md)　·　[回到 MGR](architecture.md#role-g)

上一篇 [15 认证、会话与授权](15-caps.md)　·　[目录](README.md)　·　下一篇 [17 RBD 镜像读写与缓存](17-rbd.md)
