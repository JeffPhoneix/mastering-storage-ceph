# 09　BlueFS 同步一个文件，要等到哪一版日志？

上一篇 [08 对象事务与 BlueStore](08-bluestore.md)　·　[目录](README.md)　·　下一篇 [10 Peering、日志与恢复](10-peering.md)

[交接依据](architecture.md#arrows)　/　[L BlueStore 详图](images/role-L.svg)　/　[L2 文件支撑](architecture.md#layer-l2)

[![Ceph 系统定位 · BlueStore](images/loc-09.svg)](images/loc-09.svg)

第 8 章讨论对象事务，这里缩小到采用 BlueRocksEnv 的本地 KV 文件。假设一次文件写使文件元数据发生变化。待解决的问题是文件内容和描述它的元数据分别在哪一步被处理。

[![L2 文件支撑 · 全局稳定序号是否仍小于 12](images/bluefs.svg)](images/bluefs.svg)

比较本文件要求的日志位置与全局稳定位置。即使两者相等，也只能说明这里没有额外的元数据差距，数据写入和前面的错误检查仍需单独核对。

从[对照 Flush 与 Sync](../../src/os/bluestore/BlueRocksEnv.cc#L298)进入。关键判断见[比较已经稳定的序号与文件目标](../../src/os/bluestore/BlueFS.cc#L5191)。分别标出文件数据的刷新与文件系统日志的同步目标。

## 两个名字接近的接口

**[对照 Flush 与 Sync · BlueRocksEnv.cc L298–308](../../src/os/bluestore/BlueRocksEnv.cc#L298)**

<a href="../../src/os/bluestore/BlueRocksEnv.cc#L298">

```cpp
rocksdb::Status Flush() override {
  // 默认不强制写回，缓冲小于最小写回阈值时可以原样保留。
  fs->flush(h);
  return rocksdb::Status::OK();
}

// 强制提交缓冲数据，等待设备写入并按文件的脏序号决定是否同步日志。
rocksdb::Status Sync() override { // sync data
  // 异步写模式下由 BlueFS 等待在途请求再刷设备，本层未转交同步错误码。
  fs->fsync(h);
  return rocksdb::Status::OK();
```

</a>

同一个文件句柄可以走不同入口。Flush 调用 flush，Sync 调用 fsync。在这个适配函数内，两条路径最后都直接构造 OK。下一段里即使有整数错误返回，也不能假定它已经被这个包装函数翻译进 Status。静态阅读到这里，尚不能据此判断某种设备错误在真实部署中如何到达用户。

**[写句柄加锁后走普通同步 · BlueFS.cc L5163–5164](../../src/os/bluestore/BlueFS.cc#L5163)**

<a href="../../src/os/bluestore/BlueFS.cc#L5163">

```cpp
std::unique_lock hl(h->lock);
return _fsync(h, false);
```

</a>

这里 force_dirty 为假。再看 [内部刷新](../../src/os/bluestore/BlueFS.cc#L5177) 的另一个 true，它属于 _flush_F。不要把两个参数混成同一开关。

**[选择异步写时的显式等待 · BlueFS.cc L5229–5233](../../src/os/bluestore/BlueFS.cc#L5229)**

<a href="../../src/os/bluestore/BlueFS.cc#L5229">

```cpp
if (!cct->_conf->bluefs_sync_write) {
  list<aio_t> completed_ios;
  _claim_completed_aios(h, &completed_ios);
  _wait_for_aio(h);
  completed_ios.clear();
```

</a>

向外看一层编译条件。这里要求包含 libaio 支持且没有开启 bluefs_sync_write，才会接管完成链并显式等待。[刷新设备](../../src/os/bluestore/BlueFS.cc#L5237)在条件块之后，不能因为未走这次等待就认为跳过了设备刷新。

## 数据刷新后还欠谁一次通知？

**[先处理数据再登记脏元数据 · BlueFS.cc L5177–5187](../../src/os/bluestore/BlueFS.cc#L5177)**

<a href="../../src/os/bluestore/BlueFS.cc#L5177">

```cpp
int r = _flush_F(h, true);
if (r < 0)
  return r;
// 按写句柄刷新涉及的设备，是否在这里显式等待在途请求取决于编译选项和写入模式。
_flush_bdev(h);
// 封装文件关闭时即使没有新分配，也要强制记录结束状态。
if (h->file->is_dirty || force_dirty) {
  // 数据刷新调用返回后再登记元数据，已解除最后链接的节点会跳过登记。
  _signal_dirty_to_log_D(h);
  // 清除本地标志只结束本次登记，日志是否稳定仍看文件序号。
  h->file->is_dirty = false;
```

</a>

文件刷新返回负值时提前返回。其余情况先刷新相关设备，文件仍脏或被强制标脏时把变更交给日志。留意 is_dirty 已经被清零，下面却还有一段序号比较。

**[比较已经稳定的序号与文件目标 · BlueFS.cc L5191–5194](../../src/os/bluestore/BlueFS.cc#L5191)**

<a href="../../src/os/bluestore/BlueFS.cc#L5191">

```cpp
      std::lock_guard dl(dirty.lock);
      if (dirty.seq_stable < h->file->dirty_seq) {
	// 记住本次必须等到的序号，释放脏集合锁后再走日志锁路径。
	old_dirty_seq = h->file->dirty_seq;
```

</a>

假定稳定序号为 51，这个文件为 53。当前线程记住 53，在离开 dirty.lock 的保护范围后才[进入日志同步](../../src/os/bluestore/BlueFS.cc#L5203)。如果另一线程已经把进度推到 54，[内部再次检查](../../src/os/bluestore/BlueFS.cc#L4411) 就有机会省掉一次重复工作。若最初看到的进度已经足够，old_dirty_seq 则保持为零。

**换一个条件推演**　用相同文件先调用 Flush，再调用 Sync。即使数据已经提交给设备，仍要分别检查异步等待与日志目标。序号相等只消除本处的差距，不能替代前面的错误检查。

对照[选择异步写时的显式等待](../../src/os/bluestore/BlueFS.cc#L5229)，再回到[L2 文件支撑](architecture.md#layer-l2)。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [对照 Flush 与 Sync](../../src/os/bluestore/BlueRocksEnv.cc#L298)
- [写句柄加锁后走普通同步](../../src/os/bluestore/BlueFS.cc#L5163)
- [选择异步写时的显式等待](../../src/os/bluestore/BlueFS.cc#L5229)
- [先处理数据再登记脏元数据](../../src/os/bluestore/BlueFS.cc#L5177)
- [比较已经稳定的序号与文件目标](../../src/os/bluestore/BlueFS.cc#L5191)

</details>

文件的 is_dirty 为假，能断言对应日志已经稳定吗？不能。还需要比较两个序号。上层的对象提交、这里的文件同步、底层每种设备的持久化行为，分别需要各自的证据。

**关联阅读**　[08　BlueStore 在什么位置交回本地提交？](08-bluestore.md)　·　[回到 BlueStore](architecture.md#role-l)

上一篇 [08 对象事务与 BlueStore](08-bluestore.md)　·　[目录](README.md)　·　下一篇 [10 Peering、日志与恢复](10-peering.md)
