# 01　异步写已经返回 0，应用现在知道什么？

上一篇 [回到总图](README.md)　·　[目录](README.md)　·　下一篇 [02 Objecter 路由、重发与响应](02-objecter.md)

[交接依据](architecture.md#arrows)　/　[R RADOS 客户端 详图](images/role-R.svg)　/　[R1 提交接口](architecture.md#layer-r1)　｜　相关角色　[经典 OSD](architecture.md#role-o)

[![Ceph 系统定位 · RADOS 客户端](images/loc-01.svg)](images/loc-01.svg)

假设对普通复制池里的对象 ledger 发起一次异步覆盖，从偏移 8192 开始写 4096 字节。对象坐标是 [8192, 12288)。这里没有文件条带、块设备镜像或 S3 网关，传入的是对象名和对象内偏移。先把问题分成两次返回。调用者能否交出请求？这笔请求最终是否成功？

[![R1 提交接口 · 队首是否已经越过 7](images/aio.svg)](images/aio.svg)

先记录等待开始时的写序号，再沿队首移动。判断依据是这个序号之前的写是否全部退出，后来加入的写不能无限延长当前等待。

从[长度检查和负载封装](../../src/librados/librados_c.cc#L3088)进入。关键判断见[按进入时的序号划定等待范围](../../src/librados/IoCtxImpl.cc#L477)。受理、对象操作完成和应用收到通知，是三个可以分开观察的时刻。

## 哪些错误会在入队前发现？

**[长度检查和负载封装 · librados_c.cc L3088–3099](../../src/librados/librados_c.cc#L3088)**

<a href="../../src/librados/librados_c.cc#L3088">

```cpp
  if (len > UINT_MAX/2)
    return -E2BIG;
  // 从池句柄取回操作上下文，后续定位和快照检查都使用它的状态。
  librados::IoCtxImpl *ctx = (librados::IoCtxImpl *)io;
  // 对象名与上下文中的池和命名空间共同确定写入目标。
  object_t oid(o);
  bufferlist bl;
  // 将 len 字节复制进请求缓冲区，异步发送不再依赖原始 buf。
  bl.append(buf, len);
  // IoCtxImpl 先拒绝历史快照写，再在写链表锁下取序号并入链，随后才向 Objecter 提交。
  int retval = ctx->aio_write(oid, (librados::AioCompletionImpl*)completion,
			bl, len, off);
```

</a>

本例通过长度门槛。入口把数据追加到 bufferlist，并把完成对象指针交给 IoCtxImpl。读取 [aio_write 的检查](../../src/librados/IoCtxImpl.cc#L1281) 时再加一个条件。若把同一上下文指向一个读快照，返回值会变成 -EROFS，执行到这里还没有本次写的排队记录。不要等待一个从未交出的请求。

**[写入登记、提交和立即返回 · IoCtxImpl.cc L1299–1313](../../src/librados/IoCtxImpl.cc#L1299)**

<a href="../../src/librados/IoCtxImpl.cc#L1299">

```cpp
c->io = this;
// 登记取得的是上下文引用和本地序号，此刻尚未向 OSD 发包。
queue_aio_write(c);

// 构造写子操作并关联完成入口及版本地址，这条直写路径未附加版本断言。
Objecter::Op *o = objecter->prepare_write_op(
  oid, oloc,
  // 偏移和长度均以字节计，写快照集合描述应保留的历史视图。
  off, len, snapc, bl, ut, extra_op_flags,
  oncomplete, &c->objver, nullptr, 0, &trace);
// Objecter 可能先等限流额度，暂停发送时仍可登记事务号，期间这笔写已计入刷新范围。
objecter->op_submit(o, &c->tid);

// 若定位时发现池带 FLAG_EIO，引擎可在回填事务号前以 -EIO 完成请求，这里仍返回零。
return 0;
```

</a>

从准备参数里圈出 off、len、snapc、bl。同时记下两个正常路径会用到的字段，tid 用来关联操作，objver 留给对象版本。函数在 op_submit 之后直接返回 0。这里找不到等待三个 OSD 完成的条件。图按常见异步顺序展开，函数返回与回调执行之间没有由这个返回语句建立的先后保证。

**[有完成处理时，池错误可直接交还给调用者 · Objecter.cc L4017–4025](../../src/osdc/Objecter.cc#L4017)**

<a href="../../src/osdc/Objecter.cc#L4017">

```cpp
case RECALC_OP_TARGET_POOL_EIO:
  // 只有存在接收方时才分派错误，资源回收与是否有回调无关。
  if (op->has_completion()) {
    op->complete(make_error_code(osdc_errc::pool_eio), -EIO,
                 service.get_executor());
  }
  // 此时尚未挂入会话，按实际取得的预算和名额清理。
  _finish_unsent_op(op);
  return;
```

</a>

如果首次定位已经判定池处于 I/O 错误状态，Objecter 可以在发包前以 -EIO 完成并回收未发送的操作。这一支连正常发送路径的 tid 回填都没有走到。看到外层返回 0，不能据此断定已经有可以在网络上查找的请求。

## 一次 flush 要等后来发出的写吗？

**[在同一把锁下分配序号并登记 · IoCtxImpl.cc L392–400](../../src/librados/IoCtxImpl.cc#L392)**

<a href="../../src/librados/IoCtxImpl.cc#L392">

```cpp
  std::scoped_lock l{aio_write_list_lock};
  // 完成时按这个指针返回原队列，不能跨上下文登记。
  ceph_assert(c->io == this);
  // 预增使首笔写取得一，零留给不参与刷新的请求。
  c->aio_write_seq = ++aio_write_seq;
  ldout(client->cct, 20) << "queue_aio_write " << this << " completion " << c
			 << " write_seq " << aio_write_seq << dendl;
  // 从尾部加入，队首始终代表最小的未完成写序号。
  aio_write_list.push_back(&c->aio_write_list_item);
```

</a>

同一个 IoCtx 连交 A、B 两次写，拿到序号 5、6。此时执行同步 flush，随后 C 取得序号 7。设 B 先完成，[完成路径摘除当前项](../../src/librados/IoCtxImpl.cc#L412) 后留下 A、C。只要队头仍是 5，flush 还得继续等。

**[按进入时的序号划定等待范围 · IoCtxImpl.cc L477–482](../../src/librados/IoCtxImpl.cc#L477)**

<a href="../../src/librados/IoCtxImpl.cc#L477">

```cpp
  std::unique_lock l{aio_write_list_lock};
  // 按值固定边界，睡眠时让出锁供写完成路径摘链，醒后持锁重查。
  aio_write_cond.wait(l, [seq=aio_write_seq, this] {
    // 空队列或只剩后来登记的写即可返回，不等待用户回调执行完毕。
    return (aio_write_list.empty() ||
	    aio_write_list.front()->aio_write_seq > seq);
```

</a>

A 随后退出，队头变为 7，大于捕获的 6，即使 C 没有完成也可以结束等待。这里只判断先前写入是否离开在途列表。要知道某次写的业务错误，仍然需要读取各自的完成结果。

**换一个条件推演**　在 flush 释放锁等待后再插入第 8 笔。只要旧前缀退完，第 8 笔仍挂着也不妨碍这次等待结束。返回到应用时，还应从各自的完成对象读取每笔结果。

对照[写回返回值并发出通知](../../src/librados/IoCtxImpl.cc#L2689)，再回到[R1 提交接口](architecture.md#layer-r1)。

## 谁把等待者叫醒？

**[写回返回值并发出通知 · IoCtxImpl.cc L2689–2697](../../src/librados/IoCtxImpl.cc#L2689)**

<a href="../../src/librados/IoCtxImpl.cc#L2689">

```cpp
c->lock.lock();
// Leave an existing rval unless r != 0
// 非零状态覆盖已有结果，零则允许保留子操作预先写入的错误。
if (r)
  c->rval = r; // This clears the error set in C_ObjectOperation_scrub_ls::finish()
// 无论成功失败都标记结束，完成位本身不表达成功。
c->complete = true;
// 先唤醒等待线程，线程还需重获锁才能读取下方修正后的返回值。
c->cond.notify_all();
```

</a>

继续向下看 [回调排入 finish_strand](../../src/librados/IoCtxImpl.cc#L2716) 与 [归还写入登记](../../src/librados/IoCtxImpl.cc#L2723)。完成标志、用户回调已经执行、在途写已经全部排空，这三个观察点分别使用不同条件。读操作还要另外检查拷贝和有效长度。

## 原位置读回，谁把数据交到应用手里？

写入完成后，假设没有并发修改，仍从 ledger 的 8192 开始，给 rados_aio_read 一个能容纳 4096 字节的缓冲区。[C 接口传入当前快照序号](../../src/librados/librados_c.cc#L3055)，这里选择接收 char 指针的重载，别跳到上面的 bufferlist 版本。

**[记录接收地址，同时建立借用外部内存的缓冲视图 · IoCtxImpl.cc L1131–1138](../../src/librados/IoCtxImpl.cc#L1131)**

<a href="../../src/librados/IoCtxImpl.cc#L1131">

```cpp
c->is_read = true;
c->io = this;
// 清空旧列表后借用用户内存，包装不会延长该内存的寿命。
c->bl.clear();
c->bl.push_back(buffer::create_static(len, buf));
// 记录实际返回列表和原地址，供完成时判断是否需要拷回。
c->blp = &c->bl;
c->out_buf = buf;
```

</a>

异步提交返回后，调用者仍须保持这段存储有效。[交给 Objecter](../../src/librados/IoCtxImpl.cc#L1145)时，操作携带的偏移和长度与写入时相同。服务端的长度裁剪放在第 6 章，本地介质与缓存的读取放在第 8 章。现在先快进到请求已经返回。

**[区分直接填充、需要拷贝与无法交付 · IoCtxImpl.cc L2700–2711](../../src/librados/IoCtxImpl.cc#L2700)**

<a href="../../src/librados/IoCtxImpl.cc#L2700">

```cpp
if (r == 0 && c->blp && c->blp->length() > 0) {
  // 裸缓冲区路径遇到非连续结果时报告范围错误，列表接口不受此限制。
  if (c->out_buf && !c->blp->is_contiguous()) {
    c->rval = -ERANGE;
  } else {
    // 返回数据已落在用户地址时省去复制，否则将连续结果拷回。
    if (c->out_buf && !c->blp->is_provided_buffer(c->out_buf))
      // 复制长度取自返回列表，调用方提供的地址在这一刻仍须可写。
      c->blp->begin().copy(c->blp->length(), c->out_buf);

    // 以实际字节数报告短读等情况，不使用提交时的请求长度。
    c->rval = c->blp->length();
```

</a>

假定 r 为 0，结果非空且连续。若已经用上原缓冲，不再复制。若落在另一块连续内存，才按实际长度复制到 out_buf。带外部目标而结果不连续时会得到 -ERANGE。结果长度若为 2048，不能把后面另 2048 字节算进返回值。

前面已经看见 notify_all，为什么等待线程不会在复制前直接读到一半？对照[进入完成处理时加锁](../../src/librados/IoCtxImpl.cc#L2689)和[最后放开锁](../../src/librados/IoCtxImpl.cc#L2732)。[走同一把锁的等待者](../../src/librados/AioCompletionImpl.h#L87)仍要等到重新获得锁。绕过完成协议直接查看外部内存，不能得到这个保证。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [长度检查和负载封装](../../src/librados/librados_c.cc#L3088)
- [写入登记、提交和立即返回](../../src/librados/IoCtxImpl.cc#L1299)
- [有完成处理时，池错误可直接交还给调用者](../../src/osdc/Objecter.cc#L4017)
- [在同一把锁下分配序号并登记](../../src/librados/IoCtxImpl.cc#L392)
- [按进入时的序号划定等待范围](../../src/librados/IoCtxImpl.cc#L477)
- [写回返回值并发出通知](../../src/librados/IoCtxImpl.cc#L2689)
- [记录接收地址，同时建立借用外部内存的缓冲视图](../../src/librados/IoCtxImpl.cc#L1131)
- [区分直接填充、需要拷贝与无法交付](../../src/librados/IoCtxImpl.cc#L2700)

</details>

假设 A 返回了错误，B 成功，C 仍未结束。flush 可以返回吗？可以，只要前两次写的登记已撤下。要找 A 的结果，用 A 的完成对象，继续沿下一章的 tid 查找响应。

**关联阅读**　[02　同一笔写换了目标，迟到的回复还算数吗？](02-objecter.md)　·　[回到 RADOS 客户端](architecture.md#role-r)

上一篇 [回到总图](README.md)　·　[目录](README.md)　·　下一篇 [02 Objecter 路由、重发与响应](02-objecter.md)
