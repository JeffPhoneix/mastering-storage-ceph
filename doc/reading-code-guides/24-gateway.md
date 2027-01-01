# 24　为什么同一个上传请求会在四个不同位置提前结束？

上一篇 [23 目录迁移、快照和隔离](23-migration.md)　·　[目录](README.md)　·　下一篇 [25 对象网关写入与索引](25-put.md)

[交接依据](architecture.md#arrows)　/　[W RGW 详图](images/role-W.svg)　/　[W1 协议入口](architecture.md#layer-w1)

[![Ceph 系统定位 · RGW](images/loc-24.svg)](images/loc-24.svg)

从一个普通用户发来的 PUT 入手。已选中协议处理器时，请求方法仍可能没有对应操作。沿着提前返回的位置读，比从 HTTP 状态码反推更容易找到原因。

[![W1 协议入口 · 处理路径本身是否留下负值](images/gateway.svg)](images/gateway.svg)

操作和处理器的归还和函数返回码的选择是两件事。保留处理路径的 ret 与请求状态里的结果，直到最后一行再判断哪一个交回调用者。

从[缺少操作时终止请求](../../src/rgw/rgw_process.cc#L615)进入。关键判断见[归还操作和处理器后决定函数返回值](../../src/rgw/rgw_process.cc#L813)。同一个限流错误可以出现在身份验证前，也可以出现在验证后。

## 先确定要执行哪种操作

**[缺少操作时终止请求 · rgw_process.cc L615–619](../../src/rgw/rgw_process.cc#L615)**

<a href="../../src/rgw/rgw_process.cc#L615">

```cpp
op = handler->get_op();
// 当前资源没有对应操作时，交由处理器定制方法不允许的响应。
if (!op) {
  abort_early(s, NULL, -ERR_METHOD_NOT_ALLOWED, handler, yield);
  goto done;
```

</a>

此时不会进入写入器。拿到操作后才[尝试调度](../../src/rgw/rgw_process.cc#L622)。这里的 -EAGAIN 会被转换为 -ERR_RATE_LIMITED，整个请求连身份验证都没走到。

**[核验请求者的身份 · rgw_process.cc L639–647](../../src/rgw/rgw_process.cc#L639)**

<a href="../../src/rgw/rgw_process.cc#L639">

```cpp
try {
  ldpp_dout(op, 2) << "verifying requester" << dendl;
  // 默认由协议处理器认证请求者，特定操作也可自行使用注册表选择策略。
  ret = op->verify_requester(*penv.auth_registry, yield);
  // 认证未通过时由当前操作参与错误回包，不进入身份兼容转换。
  if (ret < 0) {
    dout(10) << "failed to authorize request" << dendl;
    abort_early(s, op, ret, handler, yield);
    goto done;
```

</a>

这一步通过后，还要看[目标资源上的操作权限](../../src/rgw/rgw_process.cc#L469)。对三类授权错误，代码另查管理员身份。读普通用户路径时沿 return ret 往下追，避免把管理员分支套用到所有请求。

## 身份有效，为什么仍然没开始写？

**[参数检查通过才做预处理 · rgw_process.cc L491–499](../../src/rgw/rgw_process.cc#L491)**

<a href="../../src/rgw/rgw_process.cc#L491">

```cpp
ret = op->verify_params();
// 参数不合法时不执行准备钩子，也不申请限流令牌。
if (ret < 0) {
  return ret;
}

ldpp_dout(op, 2) << "pre-executing" << dendl;
// 先运行操作专属的准备钩子，后面的限流检查仍可能拒绝请求。
op->pre_exec();
```

</a>

**[第二处限流与授权后的脚本 · rgw_process.cc L503–511](../../src/rgw/rgw_process.cc#L503)**

<a href="../../src/rgw/rgw_process.cc#L503">

```cpp
if (rate_limit(driver, s)) {
  return -ERR_RATE_LIMITED;
}

// 进入操作前给授权后脚本最后一次拒绝机会。
ret = execute_post_auth_lua_script(op, s);
// 脚本拒绝时直接返回，此处没有退还已申请的操作令牌。
if (ret < 0) {
  return ret;
```

</a>

调度器拒绝和这里限流可以产生相同错误。要分清两者，可回看是否已经执行 verify_requester 和 pre_exec。脚本出口还要看返回码的来源。[没有脚本或读取失败](../../src/rgw/rgw_process.cc#L324)时，这个辅助函数返回零。[执行调用自身失败](../../src/rgw/rgw_process.cc#L337)会写日志，真正拒绝请求的条件是[脚本返回的整数等于 -EPERM](../../src/rgw/rgw_process.cc#L345)。

**[执行操作并进入协议完成阶段 · rgw_process.cc L519–528](../../src/rgw/rgw_process.cc#L519)**

<a href="../../src/rgw/rgw_process.cc#L519">

```cpp
  op->execute(y);
  std::swap(span, s->trace);
}

ldpp_dout(op, 2) << "completing" << dendl;
// 执行返回后调用操作的完成钩子，默认实现调用 send_response。
op->complete();

// 零表示已走完分派流程，实际操作结果仍须从操作或请求错误状态取得。
return 0;
```

</a>

最下面的 0 只描述外层调度走到了末尾。PUT 在[写入器完成时](../../src/rgw/rgw_op.cc#L6083)把结果存入 op_ret，负值会让 execute 提前结束。回到本层仍会调用 complete，具体响应要继续读协议实现。

## 响应写完后还留下几个结果？

**[分开观察操作与协议状态 · rgw_process.cc L787–791](../../src/rgw/rgw_process.cc#L787)**

<a href="../../src/rgw/rgw_process.cc#L787">

```cpp
if (op) {
  // 操作自身的结果供日志使用，不直接作为函数返回值。
  op_ret = op->get_ret();
  ldpp_dout(op, 2) << "op status=" << op_ret << dendl;
  ldpp_dout(op, 2) << "http status=" << s->err.http_ret << dendl;
```

</a>

调用者若传入 http_ret，[这里填回 HTTP 状态](../../src/rgw/rgw_process.cc#L773)。操作自身的 op_ret 在释放操作对象之前取出并用于记录。两者可以描述同一件事，但取值域不同。

**[归还操作和处理器后决定函数返回值 · rgw_process.cc L813–819](../../src/rgw/rgw_process.cc#L813)**

<a href="../../src/rgw/rgw_process.cc#L813">

```cpp
if (handler)
  handler->put_op(op);
// 最后归还协议处理器，路由失败时传入空指针。
rest->put_handler(handler);

// 优先返回流程中保留的负值，否则返回请求错误状态中的内部结果。
return (ret < 0 ? ret : s->err.ret);
```

</a>

例如 ret 为 0 而请求错误状态中仍有负值时，process_request 会把后者交给调用者。若流程本身已经返回负值，则优先保留那个错误。这样就能解释为什么上面那段 return 0 不能独自说明 PUT 的结果。

**换一个条件推演**　把 HTTP 201 代入下一段。即使流程返回 0，函数仍可能返回内部编号的负值。再把流程结果改成 -EPERM，后者会优先返回。只看符号无法区分成功状态编码和权限失败。

对照[执行操作并进入协议完成阶段](../../src/rgw/rgw_process.cc#L519)，再回到[W1 协议入口](architecture.md#layer-w1)。

**[成功的 PUT 也可以带有内部状态编号 · rgw_rest_s3.cc L3717–3721](../../src/rgw/rgw_rest_s3.cc#L3717)**

<a href="../../src/rgw/rgw_rest_s3.cc#L3717">

```cpp
    if (s->cct->_conf->rgw_s3_success_create_obj_status) {
      op_ret = get_success_retcode(
	s->cct->_conf->rgw_s3_success_create_obj_status);
      // 成功状态也按内部编号的负值写入 s->err.ret，例如 HTTP 201 对应 -STATUS_CREATED。
      set_req_state_err(s, op_ret);
```

</a>

若配置成功创建对象返回 201，[状态转换](../../src/rgw/rgw_rest_s3.cc#L3700)会选取 STATUS_CREATED。[内部状态](../../src/rgw/rgw_common.cc#L386)按负值保存，[协议映射](../../src/rgw/rgw_common.cc#L51)却是 HTTP 201 Created。只看整数的正负不能判定客户端收到失败响应。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [缺少操作时终止请求](../../src/rgw/rgw_process.cc#L615)
- [核验请求者的身份](../../src/rgw/rgw_process.cc#L639)
- [参数检查通过才做预处理](../../src/rgw/rgw_process.cc#L491)
- [第二处限流与授权后的脚本](../../src/rgw/rgw_process.cc#L503)
- [执行操作并进入协议完成阶段](../../src/rgw/rgw_process.cc#L519)
- [分开观察操作与协议状态](../../src/rgw/rgw_process.cc#L787)
- [归还操作和处理器后决定函数返回值](../../src/rgw/rgw_process.cc#L813)
- [成功的 PUT 也可以带有内部状态编号](../../src/rgw/rgw_rest_s3.cc#L3717)

</details>

若看到 -ERR_RATE_LIMITED，能否断定用户已经通过认证？先比较[调度器的错误转换](../../src/rgw/rgw_process.cc#L626)与上面的第二处限流。

**关联阅读**　[25　最后一段数据被接收后，桶索引何时能看见新对象？](25-put.md)　·　[回到 RGW](architecture.md#role-w)

上一篇 [23 目录迁移、快照和隔离](23-migration.md)　·　[目录](README.md)　·　下一篇 [25 对象网关写入与索引](25-put.md)
