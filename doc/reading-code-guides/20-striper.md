# 20　一次文件读取经过三个条带，为什么只需要两个对象区间？

上一篇 [19 块镜像与日志复制](19-mirror.md)　·　[目录](README.md)　·　下一篇 [21 MDS 请求、缓存与锁](21-mds.md)

[交接依据](architecture.md#arrows)　/　[F CephFS 客户端 详图](images/role-F.svg)　/　[F1 文件请求](architecture.md#layer-f1)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)　·　[libcephfs_proxy](architecture.md#role-p)　·　[libcephfsd](architecture.md#role-a)

[![Ceph 系统定位 · CephFS 客户端](images/loc-20.svg)](images/loc-20.svg)

选择绕过客户端文件缓存的同步读路径。设布局的条带单元为 64 KiB、条带数为 2、对象大小为 4 MiB。在文件偏移 60 KiB 开始读 72 KiB。文件区间结束于 132 KiB，跨过 64 和 128 两个边界。

[![F1 文件请求 · 能否并入同一对象的前一个区间](images/striper.svg)](images/striper.svg)

先把文件范围换算成对象区间，再把每个区间对应的缓冲位置单独记录。相邻的对象字节可能落到用户缓冲的两端。

从[用条带号和槽位计算对象号](../../src/osdc/Striper.cc#L267)进入。关键判断见[不同对象或不连续范围新建一项](../../src/osdc/Striper.cc#L313)。用文件区间、对象区间和接收缓冲区间三列核对每一段。

## 从文件坐标算到对象坐标

**[用条带号和槽位计算对象号 · Striper.cc L267–279](../../src/osdc/Striper.cc#L267)**

<a href="../../src/osdc/Striper.cc#L267">

```cpp
uint64_t blockno = cur / su; // which block
// which horizontal stripe (Y)
// 组内所有对象各分到一个单元后，行号增加一。
uint64_t stripeno = blockno / stripe_count;
// which object in the object set (X)
// 余数选出该行内承接当前单元的对象列。
uint64_t stripepos = blockno % stripe_count;
// which object set
// 一组的所有行填满后，下一行从新的一组对象开始。
uint64_t objectsetno = stripeno / stripes_per_object;
// object id
// 跳过前面各组的全部对象，再加当前列得到全局对象号。
uint64_t objectno = objectsetno * stripe_count + stripepos;
```

</a>

每对象容纳 64 个条带单元。同一对象组内，连续的文件条带轮流归属对象 0 和 1。先把每一段列出来，所有数值均用 KiB。

| 文件区间 | 对象编号 | 对象区间 | 调用者缓冲区间 |
|---|---:|---|---|
| [60,64) | 0 | [60,64) | [0,4) |
| [64,128) | 1 | [0,64) | [4,68) |
| [128,132) | 0 | [64,68) | [68,72) |

[![对象内连续与接收区间分离](images/stripe.svg)](images/stripe.svg)

**[不同对象或不连续范围新建一项 · Striper.cc L313–320](../../src/osdc/Striper.cc#L313)**

<a href="../../src/osdc/Striper.cc#L313">

```cpp
if (rev_it == object_extents->rend() ||
    rev_it->object_no != objectno ||
    rev_it->offset + rev_it->length != x_offset) {
  // expect up to "stripe-width - 1" vector shifts in the worst-case
  // 在同号记录之后插入新段，并将文件截断点换算为该对象的保留长度。
  ex = &(*object_extents->emplace(
    it, objectno, x_offset, x_len,
    object_truncate_size(cct, layout, objectno, trunc_size)));
```

</a>

第一段与第三段在文件里不相邻，在对象 0 里却首尾相接。程序可以[增加已有区间的长度](../../src/osdc/Striper.cc#L330)，让对象 0 只读 [60,68)。此时千万别把它当成一个连续的用户缓冲区。

选用代理挂载时，入口多了[本地代理请求](../../src/libcephfs_proxy/libcephfs_proxy.c#L1186)和[守护进程分派](../../src/libcephfs_proxy/libcephfsd.c#L413)。这里的条带计算仍在文件客户端路径上，代理不负责选择目标对象。

**换一个条件推演**　对象 0 的前后两段在对象内相邻，却要回填到缓冲区两端。若只保留合并后的长度，会覆盖中间属于对象 1 的数据。对照 buffer_extents 找回每一段。

对照[单独保存每段的缓冲区目标](../../src/osdc/Striper.cc#L334)，再回到[F1 文件请求](architecture.md#layer-f1)。

**[单独保存每段的缓冲区目标 · Striper.cc L334–334](../../src/osdc/Striper.cc#L334)**

<a href="../../src/osdc/Striper.cc#L334">

```cpp
ex->buffer_extents.emplace_back(cur - offset + buffer_offset, x_len);
```

</a>

对象 0 的 8 KiB 要分给用户缓冲区的首尾两处，对象 1 再填中间。[Filer 交给 Objecter](../../src/osdc/Filer.cc#L86) 时还携带截断边界与序号，避免把一次布局换算当成读取的全部约束。

## 两个对象的错误会怎样交回？

**[只有一段时直接交出原回调 · Objecter.h L5527–5532](../../src/osdc/Objecter.h#L5527)**

<a href="../../src/osdc/Objecter.h#L5527">

```cpp
    if (extents.size() == 1) {
      // 截断大小来自该段，截断序列由整次调用提供。
      read_trunc(extents[0].oid, extents[0].oloc, extents[0].offset,
		 extents[0].length, snap, bl, flags, extents[0].truncate_size,
		 trunc_seq, onfinish, 0, 0, op_flags);
    } else {
```

</a>

当前算例有两段对象区间，会为每一段分配一份结果，并由[汇聚回调](../../src/osdc/Objecter.h#L5545)统一收尾。对照下面这个参数 r 的去向。

**[进入组装时没有传下汇总错误码 · Objecter.h L5517–5519](../../src/osdc/Objecter.h#L5517)**

<a href="../../src/osdc/Objecter.h#L5517">

```cpp
void finish(int r) override {
  objecter->_sg_read_finish(extents, resultbl, bl, onfinish);
}
```

</a>

**[依据缓冲区间合并，末尾不主动补零 · Objecter.cc L7323–7327](../../src/osdc/Objecter.cc#L7323)**

<a href="../../src/osdc/Objecter.cc#L7323">

```cpp
  r.add_partial_result(cct, *bit, eit->buffer_extents);
}
bl->clear();
// 清空原输出后按条带布局组装，单片段则直接移交缓冲区。
r.assemble_result(cct, *bl, false);
```

</a>

假设对象 0 的首尾结果完整，对象 1 没有返回数据。[组装器](../../src/osdc/Striper.cc#L616)在后面遇到实际数据时才填上前面的空缺，所以两个 4 KiB 片段中间可补出 64 KiB 的零。若末尾也没有后续数据，[尾部开关](../../src/osdc/Striper.cc#L635)为假，空缺不会在这一步补齐。最终回调收到[组装后的字节数](../../src/osdc/Objecter.cc#L7340)，不能认为所有子读错误都会原样传到文件层。

## 某一段没有对象怎么办？

**[等待读取结果并单独处理不存在 · Client.cc L13375–13383](../../src/client/Client.cc#L13375)**

<a href="../../src/client/Client.cc#L13375">

```cpp
auto wait_and_copy = [&](C_SaferCond &onfinish, bufferlist &tbl, int wanted) {
  int r = onfinish.wait();

  // if we get ENOENT from OSD, assume 0 bytes returned
  // 仅对传到这里的 -ENOENT 按零字节处理，多区间读由 Objecter 按拼接长度回调。
  if (r == -ENOENT)
    r = 0;
  if (r < 0)
    return r;
```

</a>

若文件层确实收到了负值，这里把 -ENOENT 当成零长度再判断，其他负值直接返回。这个判断对单区间直接回调尤其重要。若出现短读，还要看[当前有效文件长度](../../src/client/Client.cc#L13396)。只凭对象缺失不能区分空洞和文件末尾。

**[保留已读前缀，重新取文件长度 · Client.cc L13035–13044](../../src/client/Client.cc#L13035)**

<a href="../../src/client/Client.cc#L13035">

```cpp
if (checkeof) {
  offset += rc;
  size -= rc;

  // 先归还读引用并清空标志，已有授权覆盖长度时 _getattr 可直接使用缓存。
  put_cap_ref(in, CEPH_CAP_FILE_RD);
  have = 0;
  // reverify size
  {
    auto r = _getattr(in, CEPH_STAT_CAP_SIZE, f->actor_perms);
```

</a>

需要核对 EOF 时，把偏移前移、剩余长度扣掉已经收到的部分，再查属性。[更新后仍在文件内](../../src/client/Client.cc#L13053) 时可以继续读取。若从原始偏移再读一次，就会错算已交付的前缀。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [用条带号和槽位计算对象号](../../src/osdc/Striper.cc#L267)
- [不同对象或不连续范围新建一项](../../src/osdc/Striper.cc#L313)
- [单独保存每段的缓冲区目标](../../src/osdc/Striper.cc#L334)
- [只有一段时直接交出原回调](../../src/osdc/Objecter.h#L5527)
- [进入组装时没有传下汇总错误码](../../src/osdc/Objecter.h#L5517)
- [依据缓冲区间合并，末尾不主动补零](../../src/osdc/Objecter.cc#L7323)
- [等待读取结果并单独处理不存在](../../src/client/Client.cc#L13375)
- [保留已读前缀，重新取文件长度](../../src/client/Client.cc#L13035)

</details>

若只把条带数改为 1，还能按原表演算吗？先看 [单条带的特殊处理](../../src/osdc/Striper.cc#L249)，此时会把计算用的单元大小改成对象大小。

**关联阅读**　[17　一笔镜像读为什么会等两份对象结果？](17-rbd.md)　·　[回到 CephFS 客户端](architecture.md#role-f)

上一篇 [19 块镜像与日志复制](19-mirror.md)　·　[目录](README.md)　·　下一篇 [21 MDS 请求、缓存与锁](21-mds.md)
