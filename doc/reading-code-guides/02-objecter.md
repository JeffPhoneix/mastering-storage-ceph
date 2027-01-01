# 02　同一笔写换了目标，迟到的回复还算数吗？

上一篇 [01 RADOS 客户端提交与异步完成](01-aio.md)　·　[目录](README.md)　·　下一篇 [03 CRUSH 放置与 OSDMap](03-placement.md)

[交接依据](architecture.md#arrows)　/　[R RADOS 客户端 详图](images/role-R.svg)　/　[R2 对象路由](architecture.md#layer-r2)　｜　相关角色　[Messenger](architecture.md#role-n)

[![Ceph 系统定位 · RADOS 客户端](images/loc-02.svg)](images/loc-02.svg)

继续追踪 ledger 的 4096 字节。现在把两张纸放在一起，一张记对象和不可随重发改变的写入范围，另一张记本次路由、会话、请求标识与尝试号。映射可能变化，旧连接也可能迟到。

[![R2 对象路由 · 应答带的非负尝试号是否仍匹配](images/objecter.svg)](images/objecter.svg)

事务号能定位操作，尝试号才区分同一操作的多次发送。固定请求身份，交换两次回包顺序，就能看出旧响应会在哪个判断被挡住。

从[普通写进入目标计算](../../src/osdc/Objecter.cc#L4008)进入。关键判断见[拦下带有旧尝试号的回复](../../src/osdc/Objecter.cc#L5788)。把同一个在途请求与一次具体的发包尝试分开看。

## 在锁外换了图，能继续用刚才选的连接吗？

**[普通写进入目标计算 · Objecter.cc L4008–4015](../../src/osdc/Objecter.cc#L4008)**

<a href="../../src/osdc/Objecter.cc#L4008">

```cpp
if ((op->target.flags & CEPH_OSD_FLAG_EC_DIRECT_READ) == 0 ||
    op->target.epoch != osdmap->get_epoch()) {
  r = _calc_target(&op->target, op->snapid);
  switch(r) {
  // 本地看不到池可能只是映射落后，待登记后再向监视器核实。
  case RECALC_OP_TARGET_POOL_DNE:
    check_for_latest_map = true;
    break;
```

</a>

本章不启用 EC 直接读。映射结果说池消失时，代码设置检查最新映射的标志。[池错误分支](../../src/osdc/Objecter.cc#L4017) 却会完成操作并清理未发出的请求。池不存在与当前不能读写，处理动作各自不同。

**[再拿锁后比较 epoch · Objecter.cc L4044–4054](../../src/osdc/Objecter.cc#L4044)**

<a href="../../src/osdc/Objecter.cc#L4044">

```cpp
    if (orig_epoch != osdmap->get_epoch()) {
      // map changed; recalculate mapping
      ldout(cct, 10) << __func__ << " relock raced with osdmap, recalc target"
		     << dendl;
      check_for_latest_map = _calc_target(&op->target, op->snapid)
	== RECALC_OP_TARGET_POOL_DNE;
      // 丢弃旧图下取得的临时引用，强制下方按新目标查找。
      if (s) {
	put_session(s);
	s = NULL;
	r = -EAGAIN;
```

</a>

假设进入时为 epoch 91，[解锁换锁](../../src/osdc/Objecter.cc#L4037) 时发布了 92。旧映射算出主 OSD 为 A，新映射却要求发给 B。重算后若还拿着旧会话，代码会放掉这份引用，把结果改成 -EAGAIN。这里的重试用于内部选择会话，还没有证据证明业务数据包已发到 A。

注意重算处保存的是与 RECALC_OP_TARGET_POOL_DNE 比较后的布尔值。把第 1 章的[首次定位错误出口](../../src/osdc/Objecter.cc#L4017)同这里对照，重算语句没有在原地再次执行整套 switch。想判断重算后何时结束请求，需要继续看会话释放和重试。

## 关联到了 tid，为什么还要核对轮次？

**[给报文填写本次尝试号 · Objecter.cc L5408–5408](../../src/osdc/Objecter.cc#L5408)**

<a href="../../src/osdc/Objecter.cc#L5408">

```cpp
m->set_retry_attempt(op->attempts++);
```

</a>

假定计数从 0 开始。第一次报文带 0，发送端计数变成 1。若同一操作随后再发，第二个报文带 1，本地计数为 2。此时旧报文的回复先到。

**[拦下带有旧尝试号的回复 · Objecter.cc L5788–5797](../../src/osdc/Objecter.cc#L5788)**

<a href="../../src/osdc/Objecter.cc#L5788">

```cpp
  if (m->get_retry_attempt() >= 0) {
    // 发包后计数已加一，旧轮次不得覆盖新尝试的输出。
    if (m->get_retry_attempt() != (op->attempts - 1)) {
      ldout(cct, 7) << " ignoring reply from attempt "
		    << m->get_retry_attempt()
		    << " from " << m->get_source_inst()
		    << "; last attempt " << (op->attempts - 1) << " sent to "
		    << op->session->con->get_peer_addr() << dendl;
      sl.unlock();
      return;
```

</a>

当前期望为 2 − 1 = 1。回复里的 0 不匹配，释放锁后直接退出。这个比较有前提，只有回复携带非负尝试号才进入这里。后面还有[重置 tid 的分支](../../src/osdc/Objecter.cc#L5972)，不能假设所有重定向和重新提交都沿用最初的编号。

**换一个条件推演**　初值为 0 时，首次发出 0，重发带 1，此时 attempts 为 2。先收到 0 会被过滤。若对端没有携带有效尝试号，则不会进入这层比较，仍有其他身份检查。

对照[给报文填写本次尝试号](../../src/osdc/Objecter.cc#L5408)，再回到[R2 对象路由](architecture.md#layer-r2)。

## 操作从表中消失就表示用户回调已运行吗？

**[取出完成处理，再收尾操作 · Objecter.cc L6091–6102](../../src/osdc/Objecter.cc#L6091)**

<a href="../../src/osdc/Objecter.cc#L6091">

```cpp
if (op->has_completion()) {
  num_in_flight--;
  onfinish = std::move(op->onfinish);
  op->onfinish = nullptr;
}
/* get it before we call _finish_op() */
// 请求销毁前根据基础对象名选好延迟加锁的锁槽。
auto completion_lock = s->get_lock(op->target.base_oid);

ldout(cct, 15) << "handle_osd_op_reply completed tid " << op->tid << dendl;
// 零值让收尾路径按非超时处理，最终结果还要结合返回码和处理器错误。
_finish_op(op, 0);
```

</a>

完成处理已经被移到局部变量。继续读 [释放会话锁](../../src/osdc/Objecter.cc#L6112)，再看 [把结果交给上层](../../src/osdc/Objecter.cc#L6116)。即使远端返回成功，处理回复时发生的 handler_error 也可能使上层得到 -EIO。只看 _finish_op 的第二个实参会遗漏这条路径。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [普通写进入目标计算](../../src/osdc/Objecter.cc#L4008)
- [再拿锁后比较 epoch](../../src/osdc/Objecter.cc#L4044)
- [给报文填写本次尝试号](../../src/osdc/Objecter.cc#L5408)
- [拦下带有旧尝试号的回复](../../src/osdc/Objecter.cc#L5788)
- [取出完成处理，再收尾操作](../../src/osdc/Objecter.cc#L6091)

</details>

为什么不能在换图时简单清空全部在途请求？已发出的写可能在旧目标上完成。客户端需要重新选择目的地，服务端还得根据请求身份处理重复到达。下一章先解释新目标从何而来。

**关联阅读**　[06　丢了回包再写一次，主 PG 会重新修改对象吗？](06-primary.md)　·　[回到 RADOS 客户端](architecture.md#role-r)

上一篇 [01 RADOS 客户端提交与异步完成](01-aio.md)　·　[目录](README.md)　·　下一篇 [03 CRUSH 放置与 OSDMap](03-placement.md)
