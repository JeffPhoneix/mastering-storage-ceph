# 18　镜像锁已经拿到，为什么管理操作仍要等待？

上一篇 [17 RBD 镜像读写与缓存](17-rbd.md)　·　[目录](README.md)　·　下一篇 [19 块镜像与日志复制](19-mirror.md)

[交接依据](architecture.md#arrows)　/　[B librbd 详图](images/role-B.svg)　/　[B2 独占协调](architecture.md#layer-b2)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · librbd](images/loc-18.svg)](images/loc-18.svg)

只看支持独占锁的可写镜像。假设底层拿锁成功，镜像还在做获取后的处理。分别从一个管理请求和一项内部工作出发，两者能否继续，要读两套判断。

[![B2 独占协调 · 检查的是内部操作还是普通管理请求](images/exclusive.svg)](images/exclusive.svg)

固定状态在取得锁之后、后处理结束之前，并排除关闭状态。内部操作和普通管理请求使用不同准入条件，必须先选对调用入口。

从[核对特性、只读、快照和已有锁](../../src/librbd/image/RefreshRequest.cc#L1094)进入。关键判断见[内部操作可在获取后阶段进入](../../src/librbd/ExclusiveLock.cc#L100)。获取独占权是其中一步，接着要看后处理和当前状态。

## 创建锁对象与取得权限分开

**[核对特性、只读、快照和已有锁 · RefreshRequest.cc L1094–1099](../../src/librbd/image/RefreshRequest.cc#L1094)**

<a href="../../src/librbd/image/RefreshRequest.cc#L1094">

```cpp
if ((m_features & RBD_FEATURE_EXCLUSIVE_LOCK) == 0 ||
    m_read_only || !m_image_ctx.snap_name.empty() ||
    m_image_ctx.exclusive_lock != nullptr) {
  // 即使不创建锁，仍需检查现有视图是否可以加载对象映射。
  send_v2_open_object_map();
  return;
```

</a>

这些条件中任意一个成立，就跳到对象映射打开步骤。创建初始化对象只是准备工作。即使下一步看见了 exclusive_lock 指针，仍要问它处于哪个状态。

**[保存期望状态，再把后处理排队 · ManagedLock.cc L654–660](../../src/librbd/ManagedLock.cc#L654)**

<a href="../../src/librbd/ManagedLock.cc#L654">

```cpp
m_post_next_state = (r < 0 ? STATE_UNLOCKED : STATE_LOCKED);

// 捕获原始结果并在工作队列启动后处理，动作此时尚未完成。
m_work_queue->queue(new LambdaContext([this, r](int ret) {
  post_acquire_lock_handler(r, create_context_callback<
      ManagedLock<I>, &ManagedLock<I>::handle_post_acquire_lock>(this));
}));
```

</a>

拿锁结果非负时，下一状态记作 LOCKED，真正的后处理仍交给工作队列。假设初始化过程失败，[回退路径](../../src/librbd/ManagedLock.cc#L672) 将继续撤销这次获取。把下一状态当成已经完成的交接，会漏掉这段恢复。

## 两位调用者的判断不同

**[普通管理请求还要核对阻塞策略 · ExclusiveLock.cc L65–71](../../src/librbd/ExclusiveLock.cc#L65)**

<a href="../../src/librbd/ExclusiveLock.cc#L65">

```cpp
if (!ML<I>::is_state_shutdown() && ML<I>::is_state_locked()) {
  // 没有限制时直接接收，否则按操作类型询问策略是否豁免。
  if (m_request_blocked_count == 0 ||
      m_image_ctx.get_exclusive_lock_policy()->accept_blocked_request(
        request_type)) {
    accept_request = true;
    *ret_val = 0;
```

</a>

即便已锁定，如果阻塞计数非零，仍要由策略决定是否允许这一类请求。若不处于所需状态，另一个分支甚至可以[返回 false 且输出值为零](../../src/librbd/ExclusiveLock.cc#L80)。调用者必须先读布尔结果。

**[内部操作可在获取后阶段进入 · ExclusiveLock.cc L100–102](../../src/librbd/ExclusiveLock.cc#L100)**

<a href="../../src/librbd/ExclusiveLock.cc#L100">

```cpp
bool ExclusiveLock<I>::accept_ops(const ceph::mutex &lock) const {
  return (!ML<I>::is_state_shutdown() &&
          (ML<I>::is_state_locked() || ML<I>::is_state_post_acquiring()));
```

</a>

没有进入关停的前提下，这里还接受 post_acquiring。假如进入该状态后，内部初始化工作也必须等到管理请求完全放行，完成获取所需的工作就可能迟迟无法推进。具体哪项工作能进入，还要核对调用点选择了哪种接口。

**换一个条件推演**　固定状态为 post_acquiring 且没有关闭。分别代入 accept_ops 和普通请求检查。同一时刻两者可以给出不同答案。再到日志打开的回调核实何时结束中间状态。

对照[普通管理请求还要核对阻塞策略](../../src/librbd/ExclusiveLock.cc#L65)，再回到[B2 独占协调](architecture.md#layer-b2)。

**[获取后的中间通知先于日志开启 · PostAcquireRequest.cc L130–137](../../src/librbd/exclusive_lock/PostAcquireRequest.cc#L130)**

<a href="../../src/librbd/exclusive_lock/PostAcquireRequest.cc#L130">

```cpp
void PostAcquireRequest<I>::send_open_journal() {
  // alert caller that we now own the exclusive lock
  // 独占锁由此进入可接受内部操作的阶段，尚未解除此前的读写限制。
  m_on_acquire->complete(0);
  // 完成操作已消费回调，析构时不得再次销毁。
  m_on_acquire = nullptr;

  bool journal_enabled;
```

</a>

若需要开启日志，[创建日志对象](../../src/librbd/exclusive_lock/PostAcquireRequest.cc#L163)、应用状态和[提交打开请求](../../src/librbd/exclusive_lock/PostAcquireRequest.cc#L170)都在这个中间回调之后。内部工作获准推进时，面向普通调用者的后续初始化可能还没有完成。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [核对特性、只读、快照和已有锁](../../src/librbd/image/RefreshRequest.cc#L1094)
- [保存期望状态，再把后处理排队](../../src/librbd/ManagedLock.cc#L654)
- [普通管理请求还要核对阻塞策略](../../src/librbd/ExclusiveLock.cc#L65)
- [内部操作可在获取后阶段进入](../../src/librbd/ExclusiveLock.cc#L100)
- [获取后的中间通知先于日志开启](../../src/librbd/exclusive_lock/PostAcquireRequest.cc#L130)

</details>

只检查 is_lock_owner 能否推断快照或克隆请求一定立即获准？还得检查镜像是否是可写头、锁状态、阻塞计数和操作策略。锁的存在只是判断的起点。

**关联阅读**　[19　镜像复制正在处理下一条，上一条已经安全了吗？](19-mirror.md)　·　[回到 librbd](architecture.md#role-b)

上一篇 [17 RBD 镜像读写与缓存](17-rbd.md)　·　[目录](README.md)　·　下一篇 [19 块镜像与日志复制](19-mirror.md)
