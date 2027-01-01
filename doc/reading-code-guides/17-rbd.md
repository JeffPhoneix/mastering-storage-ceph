# 17　一笔镜像读为什么会等两份对象结果？

上一篇 [16 Manager 与集群调节](16-manager.md)　·　[目录](README.md)　·　下一篇 [18 RBD 锁、快照和克隆](18-exclusive.md)

[交接依据](architecture.md#arrows)　/　[B librbd 详图](images/role-B.svg)　/　[B1 镜像请求](architecture.md#layer-b1)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · librbd](images/loc-17.svg)](images/loc-17.svg)

取一个无父层的普通镜像，设数据区基址为 0，读取没有被持久写日志缓存接管。数据区按单条带布局、4 MiB 对象大小演算。假定镜像足够长，从 4 MiB 前的 4096 字节开始读 8192 字节，不靠缓存直接满足。这样对象 0 的尾部和对象 1 的头部各承担 4096 字节。

[![B1 镜像请求 · pending_count 扣减前是多少](images/rbd.svg)](images/rbd.svg)

让两个对象按相反顺序结束。记录每次扣减前的值，最后一个回调才能汇总。结果还要看累计的有效长度与错误，回调到达顺序不决定成功。

从[先校验再提交数据区读取](../../src/librbd/api/Io.cc#L301)进入。关键判断见[最后一次扣减触发汇总](../../src/librbd/io/AioCompletion.cc#L271)。把每段数据的来源和目标缓冲偏移写在一起，观察倒序完成。

## 镜像坐标在哪一层改变？

**[先校验再提交数据区读取 · Io.cc L301–312](../../src/librbd/api/Io.cc#L301)**

<a href="../../src/librbd/api/Io.cc#L301">

```cpp
if (!is_valid_io(image_ctx, aio_comp)) {
  return;
}

// 以单个镜像字节区间和当前数据上下文进入分派，保留读结果的接收方式。
auto req = io::ImageDispatchSpec::create_read(
    image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
    {{off, len}}, io::ImageArea::DATA, std::move(read_result),
    image_ctx.get_data_io_context(), op_flags, 0, trace);
// 后续由镜像请求按条带映射对象，再由完成对象汇总各段。
// 对象读可能由已注册的缓存层接手，各段按缓冲区偏移放回原位置。
req->send();
```

</a>

入口仍以一对 off、len 表达工作，read_result 一起移入分派对象。走到 [ImageReadRequest](../../src/librbd/io/ImageRequest.cc#L489) 时，还要区分预读和本次需要交付的内容。这里跟踪本次读。

**[按镜像范围转换为对象区间 · ImageRequest.cc L507–518](../../src/librbd/io/ImageRequest.cc#L507)**

<a href="../../src/librbd/io/ImageRequest.cc#L507">

```cpp
for (auto &extent : image_extents) {
  // 空段不产生对象请求，也不推进缓冲偏移。
  if (extent.second == 0) {
    continue;
  }

  // 按区域和条带布局记录对象范围及其对应的缓冲片段。
  util::area_to_object_extents(&image_ctx, extent.first, extent.second,
                               this->m_image_area, buffer_ofs,
                               &object_extents);
  // 下一段紧接前一段有效数据，跳过镜像地址之间的空隙。
  buffer_ofs += extent.second;
```

</a>

先看[数据区偏移到原始偏移的转换](../../src/librbd/io/Utils.cc#L318)。如果镜像有非零数据区基址，先加上它再算对象范围。这里整个 8192 字节只占一个输入区间，循环只推进一次 buffer_ofs。第二片段在缓冲区中的偏移由[条带换算](../../src/osdc/Striper.cc#L334)写入。算例中第一段位于对象内 4,190,208，目标缓冲区起点 0。第二段位于下一对象的 0，目标缓冲区起点 4096。只记录对象偏移，第二段就失去了应放回的位置。

## 第二段先回来会覆盖第一段吗？

**[读结果对象接管缓冲区间 · ImageRequest.cc L535–544](../../src/librbd/io/ImageRequest.cc#L535)**

<a href="../../src/librbd/io/ImageRequest.cc#L535">

```cpp
auto req_comp = new io::ReadResult::C_ObjectReadRequest(
  aio_comp, {{oe.offset, oe.length, std::move(oe.buffer_extents)}});
// 从首个对象层开始，允许缓存接管，普通读不索取对象版本。
auto req = ObjectDispatchSpec::create_read(
  &image_ctx, OBJECT_DISPATCH_LAYER_NONE, oe.object_no,
  &req_comp->extents, m_io_context, m_op_flags, m_read_flags,
  this->m_trace, nullptr, req_comp);
// 成功或对象缺失时，回调先在完成对象的锁内合并稀疏结果，解锁后再减计数。
// 其他读错误也会扣减计数，最终结果为负时跳过读缓冲组装。
req->send();
```

</a>

两个子读分别携带 buffer_extents。先回哪一项不会改变预定的目标范围。还有一个容易错过的顺序，[设定请求总数](../../src/librbd/io/ImageRequest.cc#L527) 在循环发出子请求之前，避免第一项很快返回时被误判成最后一项。

**[区分有效字节数与错误 · AioCompletion.cc L259–267](../../src/librbd/io/AioCompletion.cc#L259)**

<a href="../../src/librbd/io/AioCompletion.cc#L259">

```cpp
if (r > 0) {
  rval += r;
// 此处明确忽略分段返回的已存在错误，其他负值参与裁决。
} else if (r < 0 && r != -EEXIST) {
  // might race w/ another thread setting an error code but
  // first one wins
  int zero = 0;
  // 只有首次把零替换为错误码的回报能决定最终错误。
  error_rval.compare_exchange_strong(zero, r);
```

</a>

正值累加。此处负值还要排除 -EEXIST，使用比较交换保留首次写入的错误。仅凭已经返回的 4096 字节，不足以认定全部成功。

**[最后一次扣减触发汇总 · AioCompletion.cc L271–281](../../src/librbd/io/AioCompletion.cc#L271)**

<a href="../../src/librbd/io/AioCompletion.cc#L271">

```cpp
uint32_t previous_pending_count = pending_count--;
// 重复回报或少计请求会破坏剩余数约束。
ceph_assert(previous_pending_count > 0);
auto pending_count = previous_pending_count - 1;

ldout(cct, 20) << "cb=" << complete_cb << ", "
               << "pending=" << pending_count << dendl;
// 只有本次递减得到零的线程负责整笔收尾。
if (pending_count == 0) {
  // 先确定错误优先级并组装成功读。
  finalize();
```

</a>

从 2 降到 1 仍有一项未交付，从 1 降到 0 才触发 finalize。若改成非默认条带，先重新计算 object_extents，本例中的“两项”就不再是固定前提。

**换一个条件推演**　让后一段先成功，前一段最后返回 EIO。两个回调都要扣减，正字节累计和错误记录却分开维护。不能把先完成那段的长度当成镜像读的最终返回值。

对照[区分有效字节数与错误](../../src/librbd/io/AioCompletion.cc#L259)，再回到[B1 镜像请求](architecture.md#layer-b1)。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [先校验再提交数据区读取](../../src/librbd/api/Io.cc#L301)
- [按镜像范围转换为对象区间](../../src/librbd/io/ImageRequest.cc#L507)
- [读结果对象接管缓冲区间](../../src/librbd/io/ImageRequest.cc#L535)
- [区分有效字节数与错误](../../src/librbd/io/AioCompletion.cc#L259)
- [最后一次扣减触发汇总](../../src/librbd/io/AioCompletion.cc#L271)

</details>

两个对象读各自都返回正确字节数，若交换缓冲偏移，结果会怎样？总长度仍是 8192，内容次序却错了。因此应同时核对范围映射与完成计数。

**关联阅读**　[20　一次文件读取经过三个条带，为什么只需要两个对象区间？](20-striper.md)　·　[回到 librbd](architecture.md#role-b)

上一篇 [16 Manager 与集群调节](16-manager.md)　·　[目录](README.md)　·　下一篇 [18 RBD 锁、快照和克隆](18-exclusive.md)
