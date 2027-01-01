# 27　对象类方法返回了结果，OSD 为什么还能改写它？

上一篇 [26 网关多站点同步与回收](26-multisite.md)　·　[目录](README.md)　·　下一篇 [28 Crimson 的分片执行](28-crimson.md)

[交接依据](architecture.md#arrows)　/　[O 经典 OSD 详图](images/role-O.svg)　/　[O2 对象语义](architecture.md#layer-o2)

[![Ceph 系统定位 · 经典 OSD](images/loc-27.svg)](images/loc-27.svg)

以锁对象类为例。先区分方法是否存在、输入能否解码、方法执行是否符合声明这三类问题。沿请求方向阅读时，注册发生在请求抵达前。

[![O2 对象语义 · 新增读写是否违反方法的权限声明](images/cls.svg)](images/cls.svg)

方法返回以后比较读写计数的增量。只检查本次方法实际增加的操作，先前已有的计数不归它负责。新增读或写缺少相应声明都会导致错误。

从[同一个类登记加锁和解锁方法](../../src/cls/lock/cls_lock.cc#L768)进入。关键判断见[用计数增量核对读写声明](../../src/osd/PrimaryLogPG.cc#L7544)。对照调用前后的计数。旧操作留下的计数不会触发本次增量检查。

## 类名和方法名各解决什么问题？

**[同一个类登记加锁和解锁方法 · cls_lock.cc L768–775](../../src/cls/lock/cls_lock.cc#L768)**

<a href="../../src/cls/lock/cls_lock.cc#L768">

```cpp
cls_register(ClassId::name, &h_class);
// 注册器从方法描述取读写标志，供 OSD 核对实际访问。
ClassRegistrar<ClassId> cls(h_class);

// 申请需要读取旧表并写回新表。
cls.register_cxx_method(method::lock, lock_op, &h_lock_op);
// 普通解锁从请求来源确定目标实体。
cls.register_cxx_method(method::unlock, unlock_op, &h_unlock_op);
```

</a>

类名确定要查询哪张表。主 PG 取得类之后，还要用方法名取出这一次的执行入口。两个调用都能找到同一个类，仍有可能只有一个方法可用。

**[查无方法时直接结束该分支 · PrimaryLogPG.cc L7524–7528](../../src/osd/PrimaryLogPG.cc#L7524)**

<a href="../../src/osd/PrimaryLogPG.cc#L7524">

```cpp
ClassHandler::ClassMethod *method = cls->get_method(mname);
if (!method) {
  dout(10) << "call method " << cname << "." << mname << " does not exist" << dendl;
  result = -EOPNOTSUPP;
  break;
```

</a>

这里的 -EOPNOTSUPP 发生在进入方法之前。更早的[操作分类](../../src/osd/osd_op_util.cc#L277)也会查方法标志，查不到时同样可能返回 -EOPNOTSUPP。仅凭这个错误码不能确定请求已经到达主 PG 的执行分支。若找到了加锁方法但参数无法解码，观察到的会是另一个错误。

**[由加锁方法解释输入字节 · cls_lock.cc L327–334](../../src/cls/lock/cls_lock.cc#L327)**

<a href="../../src/cls/lock/cls_lock.cc#L327">

```cpp
cls_lock_lock_op op;
try {
  auto iter = in->cbegin();
  // 按客户端锁请求的字段顺序解码输入。
  decode(op, iter);
} catch (const ceph::buffer::error &err) {
  // 请求报文不完整时直接拒绝，尚未读取对象状态。
  return -EINVAL;
```

</a>

## 为什么保存旧计数？

**[以本次调用为边界取样 · PrimaryLogPG.cc L7539–7541](../../src/osd/PrimaryLogPG.cc#L7539)**

<a href="../../src/osd/PrimaryLogPG.cc#L7539">

```cpp
int prev_rd = ctx->num_read;
int prev_wr = ctx->num_write;
result = method->exec((cls_method_context_t)&ctx, indata, outdata);
```

</a>

假设同一上下文先前写过一次，进入方法前 num_write 已经是 1。离开时仍为 1，不会因这一笔旧写而触发本次检查。若增至 2，就要查当前方法是否声明了写权限。

**[用计数增量核对读写声明 · PrimaryLogPG.cc L7544–7553](../../src/osd/PrimaryLogPG.cc#L7544)**

<a href="../../src/osd/PrimaryLogPG.cc#L7544">

```cpp
if (ctx->num_read > prev_rd && !(flags & CLS_METHOD_RD)) {
  derr << "method " << cname << "." << mname << " tried to read object but is not marked RD" << dendl;
  result = -EIO;
  break;
}
// 方法产生写入但没有写标志也要报错，避免在错误的锁模式下提交。
if (ctx->num_write > prev_wr && !(flags & CLS_METHOD_WR)) {
  derr << "method " << cname << "." << mname << " tried to update object but is not marked WR" << dendl;
  result = -EIO;
  break;
```

</a>

两条分支都能把结果覆盖为 -EIO。这里只能证明检测到了声明与实际操作的差异。要判断后续对象变更如何处理，还得回到整个 OSD 请求的事务路径。

**换一个条件推演**　令调用前写计数为 3。调用后仍为 3 时，该检查不会追究更早的写。若变为 4 且缺少写标记，即便方法自身报告成功，外层也会改写结果。

对照[以本次调用为边界取样](../../src/osd/PrimaryLogPG.cc#L7539)，再回到[O2 对象语义](architecture.md#layer-o2)。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [同一个类登记加锁和解锁方法](../../src/cls/lock/cls_lock.cc#L768)
- [查无方法时直接结束该分支](../../src/osd/PrimaryLogPG.cc#L7524)
- [由加锁方法解释输入字节](../../src/cls/lock/cls_lock.cc#L327)
- [以本次调用为边界取样](../../src/osd/PrimaryLogPG.cc#L7539)
- [用计数增量核对读写声明](../../src/osd/PrimaryLogPG.cc#L7544)

</details>

一个带写标志的方法没有实际写入会在这里失败吗？两个条件都先检查计数是否增加，单有声明不会触发。

**关联阅读**　[15　身份已确认，为什么这笔对象操作仍然返回 EPERM？](15-caps.md)　·　[回到 经典 OSD](architecture.md#role-o)

上一篇 [26 网关多站点同步与回收](26-multisite.md)　·　[目录](README.md)　·　下一篇 [28 Crimson 的分片执行](28-crimson.md)
