# 15　身份已确认，为什么这笔对象操作仍然返回 EPERM？

上一篇 [14 集群映射变更与订阅](14-epochs.md)　·　[目录](README.md)　·　下一篇 [16 Manager 与集群调节](16-manager.md)

[交接依据](architecture.md#arrows)　/　[O 经典 OSD 详图](images/role-O.svg)　/　[O2 对象语义](architecture.md#layer-o2)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · 经典 OSD](images/loc-15.svg)](images/loc-15.svg)

假设客户端已正常建立会话，随后尝试在指定池和命名空间内修改 ledger。这个例子只看普通 MOSDOp 在经典 OSD 的授权判断。身份、连接和当前操作各有独立的检查位置。

[![O2 对象语义 · 会话权限覆盖本次操作吗](images/caps.svg)](images/caps.svg)

身份确认只回答连接属于谁。把同一对象上的读改成写，观察 PG 怎样结合操作需求与会话授权作出决定。

从[由收到消息的连接取出会话](../../src/osd/PG.cc#L419)进入。关键判断见[在主 PG 把未获许可转换成错误回复](../../src/osd/PrimaryLogPG.cc#L2524)。沿一次普通对象操作核对会话、目标对象、操作种类和匹配规则。

## 业务操作从哪里取得权限？

**[由收到消息的连接取出会话 · PG.cc L419–426](../../src/osd/PG.cc#L419)**

<a href="../../src/osd/PG.cc#L419">

```cpp
auto req = op->get_req<MOSDOp>();
// 临时持有连接私有数据以取得会话。
auto priv = req->get_connection()->get_priv();
auto session = static_cast<Session*>(priv.get());
// 连接已失去会话时无法确认权限，拒绝请求。
if (!session) {
  dout(0) << "op_has_sufficient_caps: no session for op " << *req << dendl;
  return false;
```

</a>

前面有[消息类型判断](../../src/osd/PG.cc#L416)。本例需要从连接的私有对象取得 Session。没有会话时返回 false，这条路径没有新的业务事务可以提交。会话可用时则继续读取其中的能力描述。

## 判断用到的不只有池名

**[组合定位信息和当前操作所需权限 · PG.cc L432–443](../../src/osd/PG.cc#L432)**

<a href="../../src/osd/PG.cc#L432">

```cpp
  const string &key = req->get_hobj().get_key().empty() ?
    req->get_oid().name :
    req->get_hobj().get_key();

  // 同时核对池、命名空间、应用元数据、读写和类方法权限及来源地址。
  bool cap = caps.is_capable(pool.name, req->get_hobj().nspace,
			     pool.info.application_metadata,
			     key,
			     op->need_read_cap(),
			     op->need_write_cap(),
			     op->classes(),
			     session->get_peer_socket_addr());
```

</a>

先看 key 是否为空。普通场景以对象名为比较对象，显式提供定位键时要核对上面三行。再看传给 is_capable 的池名、命名空间、应用元数据、读写需求、对象类操作和来源地址。即使读和写针对同一个对象，需要满足的动作条件也可能不同。

**[逐项检查会话持有的授权 · OSDCap.cc L485–497](../../src/osd/OSDCap.cc#L485)**

<a href="../../src/osd/OSDCap.cc#L485">

```cpp
  std::vector<bool> class_allowed(classes.size(), false);
  // 按顺序尝试规则，保留前面已满足的类调用位置。
  for (auto &grant : grants) {
    // 将本次普通读写需求、对端地址和同一份类调用结果一起传入。
    if (grant.is_capable(pool_name, ns, application_metadata,
			 object, op_may_read, op_may_write, classes, addr,
			 &class_allowed)) {
      // 任一规则确认全部需求后立即放行。
      return true;
    }
  }
  // 没有规则使检查完整通过，PG 对客户端操作回复权限错误。
  return false;
```

</a>

类调用的允许状态按调用项分配，同一组状态传给每次规则判断。可以把单纯的对象读取和对象类调用并排比较。两者的实际需求由本次操作描述给出，不能只按函数名猜测。

## 失败从哪里回到客户端？

**[在主 PG 把未获许可转换成错误回复 · PrimaryLogPG.cc L2524–2526](../../src/osd/PrimaryLogPG.cc#L2524)**

<a href="../../src/osd/PrimaryLogPG.cc#L2524">

```cpp
if (!op_has_sufficient_caps(op)) {
  osd->reply_op_error(op, -EPERM);
  return;
```

</a>

此处已经具备发送明确拒绝的条件，与请求发出后没有任何响应的超时不同。若客户端收到这条 -EPERM，沿刚才的条件检查授权范围即可。第 7 章的副本提交集合还没有在这个分支建立。

这里的判断在 O2 的 PrimaryLogPG 内，权限匹配另看 [O1 的 OSDCap](architecture.md#layer-o1)。同一条请求跨过这两个位置时，操作需要哪些权限和当前会话授予哪些权限要分别检查。

**换一个条件推演**　保持用户和对象名不变，把读改成写。授权若只覆盖读，原连接仍然有效，PG 却会拒绝新操作。再把普通写换成对象类调用，核对方法所需权限。

对照[逐项检查会话持有的授权](../../src/osd/OSDCap.cc#L485)，再回到[O2 对象语义](architecture.md#layer-o2)。

**[从连接取出权限并决定如何建立会话能力 · OSD.cc L8804–8812](../../src/osd/OSD.cc#L8804)**

<a href="../../src/osd/OSD.cc#L8804">

```cpp
auto& caps_info = con->get_peer_caps_info();
// 显式全权授权无需再解析权限串。
if (caps_info.allow_all) {
  s->caps.set_allow_all();
  return true;
// 普通授权必须先从二进制载荷解出字符串。
} else if (caps_info.caps.length() > 0) {
  bufferlist::const_iterator p = caps_info.caps.cbegin();
  string str;
```

</a>

显式 allow_all 在这里直接生效。普通权限串还需解码并[解析为会话权限](../../src/osd/OSD.cc#L8823)，解析失败和未提供有效权限串各有返回 false 的出口。身份核验完成后，仍需完成这次会话初始化，才能继续沿上面的对象权限判断阅读。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [由收到消息的连接取出会话](../../src/osd/PG.cc#L419)
- [组合定位信息和当前操作所需权限](../../src/osd/PG.cc#L432)
- [逐项检查会话持有的授权](../../src/osd/OSDCap.cc#L485)
- [在主 PG 把未获许可转换成错误回复](../../src/osd/PrimaryLogPG.cc#L2524)
- [从连接取出权限并决定如何建立会话能力](../../src/osd/OSD.cc#L8804)

</details>

为什么“已连上集群”和“可以修改某个对象”不能相互替代？连接给出当前会话，操作给出本次所需能力。两份信息到 PG 才在同一处比较。

**关联阅读**　[27　对象类方法返回了结果，OSD 为什么还能改写它？](27-cls.md)　·　[回到 经典 OSD](architecture.md#role-o)

上一篇 [14 集群映射变更与订阅](14-epochs.md)　·　[目录](README.md)　·　下一篇 [16 Manager 与集群调节](16-manager.md)
