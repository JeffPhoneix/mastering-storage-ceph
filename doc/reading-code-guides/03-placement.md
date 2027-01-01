# 03　为什么 CRUSH 给出的第一个 OSD 可能没有收到写入？

上一篇 [02 Objecter 路由、重发与响应](02-objecter.md)　·　[目录](README.md)　·　下一篇 [04 消息传输与连接](04-messenger.md)

[交接依据](architecture.md#arrows)　/　[R RADOS 客户端 详图](images/role-R.svg)　/　[R2 对象路由](architecture.md#layer-r2)　｜　相关角色　[经典 OSD](architecture.md#role-o)

[![Ceph 系统定位 · RADOS 客户端](images/loc-03.svg)](images/loc-03.svg)

保持 ledger、池和命名空间不变，先只改偏移。为什么普通对象内从 8192 改写到 12288，不需要因此改变 PG？因为进入这一层的是对象身份。第 20 章的文件偏移则可能先被换成另一个对象名。

[![R2 对象路由 · 过滤后的 acting 是否为空](images/placement.svg)](images/placement.svg)

先看候选向量怎样经过过滤，再看是否回退到 up。没有可用设备和向量长度为零是两种判断，保留占位的池尤其容易混淆。

从[定位器可直接提供放置哈希](../../src/osd/OSDMap.cc#L3400)进入。关键判断见[过滤后的临时向量为空才沿用 up](../../src/osd/OSDMap.cc#L4080)。对比原始集合、可用集合和当前实际负责请求的集合。

## 先分清名字、定位键和显式哈希

**[定位器可直接提供放置哈希 · OSDMap.cc L3400–3409](../../src/osd/OSDMap.cc#L3400)**

<a href="../../src/osd/OSDMap.cc#L3400">

```cpp
if (loc.hash >= 0) {
  // 即使哈希已知也要确认当前图仍有这个池。
  if (!get_pg_pool(loc.get_pool())) {
    return -ENOENT;
  }
  pg = pg_t(loc.hash, loc.get_pool());
  return 0;
}
// 透传池查找错误，让调用方决定是否等待新图。
return map_to_pg(loc.get_pool(), oid.name, loc.key, loc.nspace, &pg);
```

</a>

即使给出哈希仍要能查到池。走普通分支时，[映射函数](../../src/osd/OSDMap.cc#L3385) 在非空 key 与对象名之间选择，并把命名空间交给池的哈希函数。两个名字用了相同定位键，不能只凭名字不同断言它们落在不同 PG。

**[把放置输入、副本目标和权重交给规则 · OSDMap.cc L3463–3475](../../src/osd/OSDMap.cc#L3463)**

<a href="../../src/osd/OSDMap.cc#L3463">

```cpp
ps_t pps = pool.raw_pg_to_pps(pg);  // placement ps
// 池要求的放置宽度是规则输出上限，实际结果可能更短。
unsigned size = pool.get_size();

// what crush rule?
int ruleno = pool.get_crush_rule();
// 负规则号跳过执行，此分支本身不会清空传入向量。
if (ruleno >= 0)
  // 传入逐盘权重并以池号查选择参数，包装层把规则执行负返回转为空结果。
  crush->do_rule(ruleno, pps, *osds, size, osd_weight, pg.pool());

// 规则树可能仍引用地图中已删除的设备，先按池类型修正空缺。
_remove_nonexistent_osds(pool, *osds);
```

</a>

不要把原始哈希直接对磁盘数取模。代码先用池规则得到放置输入，再取目标数量和规则号。选到传统的层次规则时，可分别追 [TAKE](../../src/crush/mapper.c#L1026)、[CHOOSELEAF](../../src/crush/mapper.c#L1077) 和 [EMIT](../../src/crush/mapper.c#L1191)。一条规则可以约束副本跨主机，还会受权重等条件影响。没有实际集群的图与规则，算不出确定的 OSD 编号。

## 一张图上为什么会有两组结果？

**[先取临时映射，再按需计算 up · OSDMap.cc L4066–4078](../../src/osd/OSDMap.cc#L4066)**

<a href="../../src/osd/OSDMap.cc#L4066">

```cpp
_get_temp_osds(*pool, pg, &_acting, &_acting_primary);
// 只求 acting 且临时向量非空时可跳过 CRUSH，全为空槽的定长向量也算非空。
if (_acting.empty() || up || up_primary) {
  // 由池规则和设备权重得到原始候选，同时保存选主所需种子。
  _pg_to_raw_osds(*pool, pg, &raw, &pps);
  // 先应用持久覆盖，此时仍可能包含已下线的设备。
  _apply_upmap(*pool, pg, &raw);
  // 按当前在线状态压紧复制组或为纠删码分片保留空槽。
  _raw_to_up_osds(*pool, raw, &_up);
  // 这条完整映射路径从已过滤的 up 选择初始主。
  _up_primary = _pick_primary(_up);
  // 主亲和力仍可改变经过持久主覆盖后的选择。
  _apply_primary_affinity(pps, *pool, &_up, &_up_primary);
```

</a>

假定本轮要求同时返回 up 和 acting。原始候选还会经过 upmap、在线筛选和主节点亲和处理。把 up 暂记作 [B,C,D]，再假设已经存在有效临时集合 [A,B,C]，临时主节点为 A。新图希望数据去 D，不等于 D 已经接管服务。

**[过滤后的临时向量为空才沿用 up · OSDMap.cc L4080–4084](../../src/osd/OSDMap.cc#L4080)**

<a href="../../src/osd/OSDMap.cc#L4080">

```cpp
if (_acting.empty()) {
  _acting = _up;
  // 即使成员继承 up，单独设置的临时主仍然有效。
  if (_acting_primary == -1) {
    _acting_primary = _up_primary;
```

</a>

如果去掉临时集合，还要问临时主节点是否已单独指定。只有对应值为 -1 时才拿 up_primary 填补。读这几行时分别画四个格子，up、up_primary、acting、acting_primary 各填一个。

**换一个条件推演**　让临时向量中唯一成员下线。允许移位时它会被跳过，禁止移位时槽位可能留着 CRUSH_ITEM_NONE。先数向量长度，再数可服务成员，两者可能不同。

对照[同一个下线成员有两种去向](../../src/osd/OSDMap.cc#L3893)，再回到[R2 对象路由](architecture.md#layer-r2)。

**[同一个下线成员有两种去向 · OSDMap.cc L3893–3902](../../src/osd/OSDMap.cc#L3893)**

<a href="../../src/osd/OSDMap.cc#L3893">

```cpp
  if (p != pg_temp->end()) {
    for (unsigned i=0; i<p->second.size(); i++) {
      // 临时成员同样要过滤已删除和已下线的设备。
      if (!exists(p->second[i]) || is_down(p->second[i])) {
	// 复制池可直接跳过，纠删码池必须留下分片空槽。
	if (pool.can_shift_osds()) {
	  continue;
	} else {
	  temp.push_back(CRUSH_ITEM_NONE);
	}
```

</a>

若布局允许成员移位，三个成员全部下线可能让临时向量变空。但在保留分片位置的布局里，三个位置可以全部留下 CRUSH_ITEM_NONE。此时向量长度仍是 3，不能把所有成员都不可用等同于空向量。另查[临时主节点选择](../../src/osd/OSDMap.cc#L3910)，没有单独指定的主节点时，遍历也可能找不到合格成员。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [定位器可直接提供放置哈希](../../src/osd/OSDMap.cc#L3400)
- [把放置输入、副本目标和权重交给规则](../../src/osd/OSDMap.cc#L3463)
- [先取临时映射，再按需计算 up](../../src/osd/OSDMap.cc#L4066)
- [过滤后的临时向量为空才沿用 up](../../src/osd/OSDMap.cc#L4080)
- [同一个下线成员有两种去向](../../src/osd/OSDMap.cc#L3893)

</details>

同一请求两次选择的主节点不同，先查哈希函数还是 epoch？在对象与定位参数不变的前提下，先比较映射版本和临时覆盖。接着查看 Objecter 实际使用的会话，才能知道报文发给谁。

**关联阅读**　[05　消息已到 OSD，为什么还没有开始执行对象操作？](05-dispatch.md)　·　[回到 RADOS 客户端](architecture.md#role-r)

上一篇 [02 Objecter 路由、重发与响应](02-objecter.md)　·　[目录](README.md)　·　下一篇 [04 消息传输与连接](04-messenger.md)
