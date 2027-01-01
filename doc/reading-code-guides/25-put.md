# 25　最后一段数据被接收后，桶索引何时能看见新对象？

上一篇 [24 RGW 协议入口与鉴权](24-gateway.md)　·　[目录](README.md)　·　下一篇 [26 网关多站点同步与回收](26-multisite.md)

[交接依据](architecture.md#arrows)　/　[W RGW 详图](images/role-W.svg)　/　[W2 对象提交](architecture.md#layer-w2)　｜　相关角色　[RADOS 客户端](architecture.md#role-r)

[![Ceph 系统定位 · RGW](images/loc-25.svg)](images/loc-25.svg)

限定为走 RADOS 驱动的一次普通原子 PUT。排除分段上传和追加写，沿着[选择原子写入器](../../src/rgw/rgw_op.cc#L5567)、[准备写入](../../src/rgw/rgw_op.cc#L5576)开始读。下面分开检查过滤器的偏移、驱动的对象写入和索引的收尾。

[![W2 对象提交 · 错误是否为 ETIMEDOUT](images/put.svg)](images/put.svg)

索引准备后若对象写超时，调用者无法断言写入没有生效。这里保留准备项。其他错误会尝试取消，取消操作本身也可能失败。

从[过滤器成功后才增加偏移](../../src/rgw/rgw_op.cc#L5842)进入。关键判断见[超时分支保留待定项](../../src/rgw/driver/rados/rgw_rados.cc#L4211)。对象数据已交付时，条件写和索引更新仍有各自的错误出口。

## 交付数据后还保留什么条件？

**[过滤器成功后才增加偏移 · rgw_op.cc L5842–5851](../../src/rgw/rgw_op.cc#L5842)**

<a href="../../src/rgw/rgw_op.cc#L5842">

```cpp
op_ret = filter->process(std::move(data), ofs);
// 处理链报错时不能继续推进偏移，也不能调用写入器完成接口。
if (op_ret < 0) {
  ldpp_dout(this, 20) << "processor->process() returned ret="
      << op_ret << dendl;
  return;
}

// 按输入字节数推进，压缩或加密后的存储长度由下游维护。
ofs += len;
```

</a>

假设前两段分别长 8 KiB 和 4 KiB，第二段按 8192 的偏移交付。若它失败，函数直接返回。只有成功接收全部数据，才会在末尾[用空数据触发收尾](../../src/rgw/rgw_op.cc#L5857)。

**[完成阶段带入条件头与属性 · rgw_op.cc L6083–6093](../../src/rgw/rgw_op.cc#L6083)**

<a href="../../src/rgw/rgw_op.cc#L6083">

```cpp
  op_ret =
    processor->complete(s->obj_size, etag, &mtime, real_time(), attrs,
			cksum, (delete_at ? *delete_at : real_time()),
			if_match, if_nomatch,
			(user_data.empty() ? nullptr : &user_data),
			nullptr, nullptr, rctx, complete_flags);
  // 写入器返回时索引回调可能尚未执行，不能据此确定新名字何时出现在列表中。
  tracepoint(rgw_op, processor_complete_exit, s->req_id.c_str());
  // 完成失败不确认通知，RADOS 写头超时时保留待定索引项，供列桶核对实际状态。
  if (op_ret < 0) {
    return;
```

</a>

这里仍传入 if_match 和 if_nomatch。即使正文已交付，条件写也可能失败。继续读 RADOS 驱动时，分别跟踪头对象上的写结果和桶索引的准备记录。

## 用同一次更新串起两处存储

**[已有准备记录时不重复准备 · rgw_rados.cc L4082–4089](../../src/rgw/driver/rados/rgw_rados.cc#L4082)**

<a href="../../src/rgw/driver/rados/rgw_rados.cc#L4082">

```cpp
if (!index_op->is_prepared()) {
  tracepoint(rgw_rados, prepare_enter, req_id.c_str());
  // 先以写标签登记待添加项，此时还不能据此认定新正文已写入。
  r = index_op->prepare(rctx.dpp, CLS_RGW_OP_ADD, &state->write_tag, rctx.y);
  tracepoint(rgw_rados, prepare_exit, req_id.c_str());
  // 准备失败时还没有提交头写，直接把错误交回写入器。
  if (r < 0)
    return r;
```

</a>

随后才[对目标对象发起操作](../../src/rgw/driver/rados/rgw_rados.cc#L4096)。若原来假设对象不存在却收到 -EEXIST，[使缓存状态失效后返回](../../src/rgw/driver/rados/rgw_rados.cc#L4102)。这条路径绕过了公共取消段。

**[用池号、版本和对象属性完成索引 · rgw_rados.cc L4144–4153](../../src/rgw/driver/rados/rgw_rados.cc#L4144)**

<a href="../../src/rgw/driver/rados/rgw_rados.cc#L4144">

```cpp
  r = index_op->complete(rctx.dpp, poolid, epoch, index_size, index_accounted_size,
                        meta.set_mtime, etag, content_type,
                        storage_class, meta.owner,
			 meta.category, meta.remove_objs, rctx.y,
			 meta.user_data, meta.appendable, log_op,
			 idx_restore_status, idx_restore_expiry_date);
  tracepoint(rgw_rados, complete_exit, req_id.c_str());
  // 头写已成功，索引提交或后续数据日志报错都不能靠取消索引撤销头写。
  if (r < 0)
    goto done_cancel;
```

</a>

头对象操作和索引更新分属两次调用。这里看到的是索引完成请求的调用边界，不能据此推出任何一次并发 LIST 的观测时刻。

**[超时分支保留待定项 · rgw_rados.cc L4211–4221](../../src/rgw/driver/rados/rgw_rados.cc#L4211)**

<a href="../../src/rgw/driver/rados/rgw_rados.cc#L4211">

```cpp
if (r != -ETIMEDOUT) {
  // 用原事务标识提交取消，不等待索引回调。
  int ret = index_op->cancel(rctx.dpp, meta.remove_objs, rctx.y, log_op);
  // 取消失败也不覆盖原错误，未清掉的待定项可能仍需列举时核对。
  if (ret < 0) {
    ldpp_dout(rctx.dpp, 0) << "ERROR: index_op.cancel() returned ret=" << ret << dendl;
  }

  // 即使取消提交失败也置位，竞争错误转为成功后原子写入器仍保留待清理的尾对象。
  meta.canceled = true;
}
```

</a>

先找最后的右花括号。到达这个出口时，-ETIMEDOUT 会跳过整个条件块，既不调用 cancel，也不在这里设置 meta.canceled。网关此时无法确定对象操作是否生效，保留待定索引项，留给后续列举核对磁盘状态。

**换一个条件推演**　让写入实际生效，但回复丢失。超时只能说明调用方不知道最终状态，贸然取消可能抹掉后续核对所需的线索。再换成明确失败，检查 cancel 自己的返回值。

对照[已有准备记录时不重复准备](../../src/rgw/driver/rados/rgw_rados.cc#L4082)，再回到[W2 对象提交](architecture.md#layer-w2)。

反过来，若进入非超时分支，即使 cancel 自身失败，代码仍会设置 meta.canceled。所以观察到这个标志只能说明走过本地取消分支，不能证明索引取消成功。

**[区分对象操作成功与通知送达 · rgw_op.cc L6097–6102](../../src/rgw/rgw_op.cc#L6097)**

<a href="../../src/rgw/rgw_op.cc#L6097">

```cpp
auto ret = res->publish_commit(this, s->obj_size, mtime, etag, s->object->get_instance());
// 通知错误只记日志，不覆盖已经返回的写入结果。
if (ret < 0) {
  ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
  // too late to rollback operation, hence op_ret is not set here
}
```

</a>

回到 PUT 调用者。写入器完成成功后，通知提交把返回值放在另一个局部变量 ret 中。若这个调用失败，这一段记录错误，未把失败覆盖到 op_ret。即使客户端看到成功，也不能据此推断通知接收方已经看到了事件。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [过滤器成功后才增加偏移](../../src/rgw/rgw_op.cc#L5842)
- [完成阶段带入条件头与属性](../../src/rgw/rgw_op.cc#L6083)
- [已有准备记录时不重复准备](../../src/rgw/driver/rados/rgw_rados.cc#L4082)
- [用池号、版本和对象属性完成索引](../../src/rgw/driver/rados/rgw_rados.cc#L4144)
- [超时分支保留待定项](../../src/rgw/driver/rados/rgw_rados.cc#L4211)
- [区分对象操作成功与通知送达](../../src/rgw/rgw_op.cc#L6097)

</details>

若头对象操作已有结果而索引完成调用超时，应在记录中区分哪两件事？保留头对象已返回的版本信息，把索引最终状态标为待核实。

**关联阅读**　[26　全量同步已经遍历最后一个键，为什么还不能切到增量？](26-multisite.md)　·　[回到 RGW](architecture.md#role-w)

上一篇 [24 RGW 协议入口与鉴权](24-gateway.md)　·　[目录](README.md)　·　下一篇 [26 网关多站点同步与回收](26-multisite.md)
