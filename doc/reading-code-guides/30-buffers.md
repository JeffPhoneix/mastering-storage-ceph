# 30　拼接两个缓冲链，再截取中间一段，会复制多少数据？

上一篇 [29 SeaStore 的事务与回收](29-seastore.md)　·　[目录](README.md)　·　下一篇 [回到总图](README.md)

[交接依据](architecture.md#arrows)　/　[U Buffer 详图](images/role-U.svg)　/　[U1 缓冲链](architecture.md#layer-u1)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · Buffer](images/loc-30.svg)](images/loc-30.svg)

设源链由长度为 4、6、3 字节的三个非空节点组成，目标链与源链是不同对象。先比较两种拼接，再回到原来的源链推演偏移 3、长度 8 的切片。这里统计的是载荷字节，节点分配和引用计数另算。

[![U1 缓冲链 · 从首段偏移 3 截取 8 字节，如何分配](images/buffers.svg)](images/buffers.svg)

把偏移写在节点内部。首段取完后，剩余长度减少，段内偏移归零。后续节点可以复用原始存储，新增的只是描述各段范围的视图。

从[直接接走节点后清空源链](../../src/common/buffer.cc#L1615)进入。关键判断见[取到当前节点末尾后将偏移归零](../../src/common/buffer.cc#L2032)。按节点重新计算偏移和长度，同时跟踪底层字节的引用关系。

## 谁继续拥有节点？

**[直接接走节点后清空源链 · buffer.cc L1615–1620](../../src/common/buffer.cc#L1615)**

<a href="../../src/common/buffer.cc#L1615">

```cpp
_len += bl._len;
_num += bl._num;
// 直接拼接节点，避免为每段新建视图或复制字节。
_buffers.splice_back(bl._buffers);
// 源链已移空，清除它的追加指针和统计值。
bl.clear();
```

</a>

这是[claim_append](../../src/common/buffer.cc#L1608)的路径。目标追加 13 字节、3 个节点，源链变空。如果调用者还要保留源链，就得看另一条路径。

**[常量引用版本逐节点创建新节点 · buffer.cc L1818–1825](../../src/common/buffer.cc#L1818)**

<a href="../../src/common/buffer.cc#L1818">

```cpp
void buffer::list::append(const list& bl)
{
  // 源节点逐个对应目标新节点，先累计两项统计值。
  _len += bl._len;
  _num += bl._num;
  // 每个新节点独立持有原块，源链释放后目标仍可引用其内容。
  for (const auto& node : bl._buffers) {
    _buffers.push_back(*ptr_node::create(node).release());
```

</a>

这里多了节点创建。[指针复制构造](../../src/common/buffer.cc#L456)会增加底层引用计数，不能把三个新节点读成复制了 13 字节的载荷。

## 从偏移 3 开始取 8 字节

**[长度检查在清空目标之前 · buffer.cc L1995–2002](../../src/common/buffer.cc#L1995)**

<a href="../../src/common/buffer.cc#L1995">

```cpp
void buffer::list::substr_of(const list& other, unsigned off, unsigned len)
{
  // 越界先抛异常，原有目标此时尚未清空。
  if (off + len > other.length())
    throw end_of_buffer();

  // 先释放目标旧节点，因此源链须独立于目标。
  clear();
```

</a>

这里的 off 与 len 都是无符号数，推演以它们的和可表示为前提。在这个例子中，结束位置为 11，小于总长 13。若改成取 11 字节，结束位置变成 14，先抛出 end_of_buffer，原目标还没被清空。

**[取到当前节点末尾后将偏移归零 · buffer.cc L2032–2040](../../src/common/buffer.cc#L2032)**

<a href="../../src/common/buffer.cc#L2032">

```cpp
unsigned howmuch = curbuf->length() - off;
// 追加共享视图并分别累计逻辑字节和节点数。
_buffers.push_back(*ptr_node::create(*curbuf, off, howmuch).release());
_len += howmuch;
_num += 1;
// 后续节点从零偏移开始，只需继续满足剩余长度。
len -= howmuch;
off = 0;
++curbuf;
```

</a>

第一个节点只取 1 字节，还剩 7 字节。第二个取满 6 字节，只剩 1 字节。第三个节点内就能结束，转入[部分区间分支](../../src/common/buffer.cc#L2020)。

**换一个条件推演**　如果第二段错误地沿用偏移 3，会平白丢掉三个字节。切片只改变节点视图，底层引用仍要存活。把节点数、视图长度和实际载荷复制量分三栏记录。

对照[切片继承底层引用并累加已有偏移](../../src/common/buffer.cc#L471)，再回到[U1 缓冲链](architecture.md#layer-u1)。

**[切片继承底层引用并累加已有偏移 · buffer.cc L471–478](../../src/common/buffer.cc#L471)**

<a href="../../src/common/buffer.cc#L471">

```cpp
buffer::ptr::ptr(const ptr& p, unsigned o, unsigned l)
  : _raw(p._raw), _off(p._off + o), _len(l)
{
  // 切片必须落在父视图内且有可引用的控制块。
  ceph_assert(o+l <= p._len);
  ceph_assert(_raw);
  // 独立持有引用，父视图先销毁也不影响切片。
  _raw->nref++;
```

</a>

结果由 1、6、1 字节的三段组成。新建节点，沿用原始载荷，此处复制的载荷为 0 字节。后续若调用者显式要求连续化，需要单独核算那一步的开销。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [直接接走节点后清空源链](../../src/common/buffer.cc#L1615)
- [常量引用版本逐节点创建新节点](../../src/common/buffer.cc#L1818)
- [长度检查在清空目标之前](../../src/common/buffer.cc#L1995)
- [取到当前节点末尾后将偏移归零](../../src/common/buffer.cc#L2032)
- [切片继承底层引用并累加已有偏移](../../src/common/buffer.cc#L471)

</details>

若改从偏移 4 开始，首段来自哪里？[跳过完整前缀](../../src/common/buffer.cc#L2007)时条件包含等号，首段将从第二个节点起始位置开始。

**关联阅读**　[01　异步写已经返回 0，应用现在知道什么？](01-aio.md)　·　[回到 Buffer](architecture.md#role-u)

上一篇 [29 SeaStore 的事务与回收](29-seastore.md)　·　[目录](README.md)　·　下一篇 [回到总图](README.md)
