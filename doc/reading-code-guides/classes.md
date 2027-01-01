# Ceph · 从字段找回对象寿命

[导读首页](README.md) · [架构与层次](architecture.md)

<a id="topics"></a>

## 先选一个持有关系

1. [RADOS 客户端 / 对象路由　重发时目标和连接分别在哪里？](#type-1)

2. [经典 OSD / 后端提交　谁保留尚欠提交的分片集合？](#type-2)

本页只展开下列两个问题直接涉及的类型及字段。实心菱形贴在按值持有者一侧，箭头从指针持有者指向被引用对象。指针本身不说明谁释放，嵌套声明也不代表按值持有。表中直接基类按当前头文件的声明列出。

### 命名空间与作用域

- 全局作用域 → `Objecter` 类作用域 → `Op`、`op_target_t`、`OSDSession`。
- 全局作用域 → `ReplicatedBackend` 类作用域 → `InProgressOp`。这里讨论经典 OSD，Crimson 同名实现另见[第 28 章](28-crimson.md)。

<a id="type-1"></a>

## RADOS 客户端 / 对象路由　重发时目标和连接分别在哪里？

[![重发时目标和连接分别在哪里？](images/types-1.svg)](images/types-1.svg)

Objecter 的嵌套类型共享声明作用域。单次 Op 内嵌目标信息，并用指针关联会话。换连接、重算目标和改变尝试号是不同事件，检查迟到回复时要保留同一笔 Op 的上下文。

| 定义 | 直接基类 | 状态与边界 |
|---|---|---|
| [`Objecter::Op`](../../src/osdc/Objecter.h#L2567) | RefCountedObject | 保存发包轮次和完成处理。 |
| [`Objecter::op_target_t`](../../src/osdc/Objecter.h#L2358) | — | 保存定位输入和当前路由结果。 |
| [`Objecter::OSDSession`](../../src/osdc/Objecter.h#L3344) | RefCountedObject | 承接连接及关联的在途请求。 |

核对成员　[target](../../src/osdc/Objecter.h#L2574) · [session](../../src/osdc/Objecter.h#L2569)

[回到RADOS 客户端 / 对象路由](architecture.md#layer-r2) · [沿请求继续读](02-objecter.md) · [返回问题](#topics)

<a id="type-2"></a>

## 经典 OSD / 后端提交　谁保留尚欠提交的分片集合？

[![谁保留尚欠提交的分片集合？](images/types-2.svg)](images/types-2.svg)

每个在途事务保留待提交成员的值集合和完成回调指针。外层后端用事务号查表。回调被消费后清空指针并撤销索引，下一份迟到回复要重新查找事务。

| 定义 | 直接基类 | 状态与边界 |
|---|---|---|
| [`ReplicatedBackend::InProgressOp`](../../src/osd/ReplicatedBackend.h#L493) | RefCountedObject | 保存事务号、版本、回调和待确认集合。 |
| [`pg_shard_t`](../../src/osd/osd_types.h#L213) | — | 成员身份同时包含 OSD 和分片编号。 |
| [`Context`](../../src/include/Context.h#L104) | — | 完成接口，具体回调由提交者提供。 |

核对成员　[waiting_for_commit](../../src/osd/ReplicatedBackend.h#L497) · [on_commit](../../src/osd/ReplicatedBackend.h#L499)

[回到经典 OSD / 后端提交](architecture.md#layer-o3) · [沿请求继续读](07-replication.md) · [返回问题](#topics)
