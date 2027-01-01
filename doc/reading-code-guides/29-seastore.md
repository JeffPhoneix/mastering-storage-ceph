# 29　SeaStore 已经写完外置数据，为什么事务还要等待日志？

上一篇 [28 Crimson 的分片执行](28-crimson.md)　·　[目录](README.md)　·　下一篇 [30 公共缓冲、编码与并发](30-buffers.md)

[交接依据](architecture.md#arrows)　/　[S SeaStore 详图](images/role-S.svg)　/　[S1 事务提交](architecture.md#layer-s1)　｜　相关角色　[Crimson](architecture.md#role-x)

[![Ceph 系统定位 · SeaStore](images/loc-29.svg)](images/loc-29.svg)

本章假定 Crimson 启动时明确选择了 SeaStore。新建 OSD 的通用默认值是 BlueStore。SeaStore 是为 Seastar 异步分片架构开发的原生后端，在这个版本仍处于早期阶段。如果你追的是默认配置，第 8 章才是核对本地事务的入口。这里选一个带延迟分配区间、已有空间预留的修改事务。跟踪预计占用、逻辑地址映射以及日志位置三个量。它们分别回答还要预留多少、数据写在哪里、哪次提交确认了这些变化。

[![S1 事务提交 · 能否补足差额](images/seastore.svg)](images/seastore.svg)

外置写结束后重新估算空间，用差额再申请一次。申请失败会留下超额统计，日志是否最终提交还要继续看后面的异步结果。

从[新建 OSD 的后端配置与候选值](../../src/common/options/global.yaml.in#L4227)进入。关键判断见[尝试补足失败时记录超量](../../src/crimson/os/seastore/transaction_manager.cc#L866)。区分预留、外置写入、逻辑映射和日志确认。

## 从 Crimson 到 SeaStore 需要什么配置？

**[新建 OSD 的后端配置与候选值 · global.yaml.in L4227–4237](../../src/common/options/global.yaml.in#L4227)**

<a href="../../src/common/options/global.yaml.in#L4227">

```yaml
- name: osd_objectstore
  type: str
  level: advanced
  desc: Default back end for new OSDs
  default: bluestore
  enum_values:
  - bluestore
  - filestore
  - memstore
  - seastore
  - cyanstore
```

</a>

这里列出的值针对通用配置。要确认一台 OSD 的实际路径，继续追启动入口与构建时包含的后端。

**[将有效配置和数据目录交给工厂 · main.cc L251–254](../../src/crimson/osd/main.cc#L251)**

<a href="../../src/crimson/osd/main.cc#L251">

```cpp
auto store = crimson::os::FuturizedStore::create(
  local_conf().get_val<std::string>("osd_objectstore"),
  local_conf().get_val<std::string>("osd_data"),
  local_conf().get_config_values());
```

</a>

**[按名称直接构造原生后端 · futurized_store.cc L20–26](../../src/crimson/os/futurized_store.cc#L20)**

<a href="../../src/crimson/os/futurized_store.cc#L20">

```cpp
if (type == "cyanstore") {
  using crimson::os::CyanStore;
  return std::make_unique<CyanStore>(data);
// 只有显式选择 SeaStore 才走其原生工厂，用同一路径构造文件元数据存储。
} else if (type == "seastore") {
  return crimson::os::seastore::make_seastore(
    data);
```

</a>

参数为 seastore 才调用 make_seastore。若取默认值 bluestore，工厂会走[编入 BlueStore 支持时的适配分支](../../src/crimson/os/futurized_store.cc#L30)，通过 AlienStore 接入已有存储接口。若没有编入该支持，遇到这里无法处理的类型就会[终止并报告不支持](../../src/crimson/os/futurized_store.cc#L34)。因此，仅知道上层采用 Crimson，还不能断定下面的日志流程一定参与。

## 预留不足时按哪种资源补？

**[进入预留阶段后重新估算用量 · transaction_manager.cc L833–841](../../src/crimson/os/seastore/transaction_manager.cc#L833)**

<a href="../../src/crimson/os/seastore/transaction_manager.cc#L833">

```cpp
co_await trans_intr::make_interruptible(
  t.get_handle().enter(write_pipeline.reserve_projected_usage)
);

// 分派延迟分配的区间后才能知道内联、主层和冷层各自的开销。
auto dispatch_result = epm->dispatch_delayed_extents(t);
auto projected_usage = dispatch_result.usage;
// 调用者已在取得写权限前预留额度，持有期间不能阻塞等待后台回收。
if (reserved) {
```

</a>

**[分别计算三个维度的正差 · transaction_manager.cc L848–860](../../src/crimson/os/seastore/transaction_manager.cc#L848)**

<a href="../../src/crimson/os/seastore/transaction_manager.cc#L848">

```cpp
auto excess = [](std::size_t used, std::size_t have) {
  return used > have ? used - have : 0;
};
io_usage_t extra;
// 日志内联空间与两层清理额度分别补差，不能互相抵扣。
extra.inline_usage =
  excess(projected_usage.inline_usage, reserved->inline_usage);
extra.cleaner_usage.main_usage = excess(
  projected_usage.cleaner_usage.main_usage,
  reserved->cleaner_usage.main_usage);
extra.cleaner_usage.cold_ool_usage = excess(
  projected_usage.cleaner_usage.cold_ool_usage,
  reserved->cleaner_usage.cold_ool_usage);
```

</a>

设日志内联用量从预留的 8 KiB 变成 12 KiB，主清理器的用量从预留的 16 KiB 降到 12 KiB。内联仍有 4 KiB 缺口，另一项没有缺口，两者不会抵消。

**[尝试补足失败时记录超量 · transaction_manager.cc L866–874](../../src/crimson/os/seastore/transaction_manager.cc#L866)**

<a href="../../src/crimson/os/seastore/transaction_manager.cc#L866">

```cpp
if (has_extra && !epm->try_reserve_projected_usage(extra)) {
  ++(shard_stats.writer_overcommits);
  if (!warned_overcommit) {
    warned_overcommit = true;
    SUBWARNT(seastore_t, "overcommit {}: projected {} exceeds reserved {}",
             t, extra, projected_usage, *reserved);
  }
  // 放置层已回滚本次补差中获批的各项，退出时不能再归还差额。
  has_extra = false;
```

</a>

这条已有预留的路径把 has_extra 复位，随后[按标志决定退出时释放哪些额外预留](../../src/crimson/os/seastore/transaction_manager.cc#L879)，并继续[提交事务](../../src/crimson/os/seastore/transaction_manager.cc#L885)。不能把这段行为推广到首次预留。

**换一个条件推演**　把预留设为 8 个单位，重新估算成 11。计算差额得到 3。这里补足失败会留下超额记录，不能直接推导整笔事务已经失败或完成。日志位置还要从提交结果取。

对照[从提交结果提取日志序号和记录基址](../../src/crimson/os/seastore/transaction_manager.cc#L1110)，再回到[S1 事务提交](architecture.md#layer-s1)。

## 从外置写入到日志确认

**[等待延迟分配的外置区间写完，再更新逻辑映射 · transaction_manager.cc L1053–1063](../../src/crimson/os/seastore/transaction_manager.cc#L1053)**

<a href="../../src/crimson/os/seastore/transaction_manager.cc#L1053">

```cpp
co_await epm->write_delayed_ool_extents(
  tref, dispatch_result.alloc_map
);
tref.get_phase_durations().ool_write +=
  std::chrono::steady_clock::now() - ool_start;

// 筛掉事务执行期间已失效的预分配区间。
auto allocated_extents = tref.get_valid_pre_alloc_list();
auto lba_start = std::chrono::steady_clock::now();
// 在写预分配节点之前把最终地址和校验值写入映射。
co_await update_lba_mappings(tref, allocated_extents);
```

</a>

注意预分配区间的顺序不同。allocated_extents 从有效预分配列表取出，在更新映射后才[写入预分配区间](../../src/crimson/os/seastore/transaction_manager.cc#L1071)。这两类外置写分别位于映射更新的两侧。要找提交边界，继续看缓存如何[准备记录](../../src/crimson/os/seastore/transaction_manager.cc#L1094)，再看提交回调使用了哪些新值。

**[从提交结果提取日志序号和记录基址 · transaction_manager.cc L1110–1124](../../src/crimson/os/seastore/transaction_manager.cc#L1110)**

<a href="../../src/crimson/os/seastore/transaction_manager.cc#L1110">

```cpp
co_await journal->submit_record(
  std::move(record),
  tref.get_handle(),
  tref.get_src(),
  // 两种日志都在写入成功并进入完成阶段后回调，此时才能用实际记录位置记账。
  [this, FNAME, &tref](record_locator_t submit_result) {
  SUBDEBUGT(seastore_t, "committed with {}", tref, submit_result);
  auto start_seq = submit_result.write_result.start_seq;
  // 用此次写入的起始序号推进裁剪器的日志头。
  journal->get_trimmer().set_journal_head(start_seq);
  // 缓存用记录基址解析内联地址，并结算退役空间和新版本。
  cache->complete_commit(
    tref,
    submit_result.record_block_base,
    start_seq);
```

</a>

回调用 start_seq 推进日志头，并把记录基址和序号交给缓存。紧跟着[更新日志尾部](../../src/crimson/os/seastore/transaction_manager.cc#L1127)时，普通脏数据和反向引用各有自己的最早位置。两条记录的保留需求可能不同。

**[两种尾部位置何时共同约束回收 · async_cleaner.h L696–703](../../src/crimson/os/seastore/async_cleaner.h#L696)**

<a href="../../src/crimson/os/seastore/async_cleaner.h#L696">

```cpp
journal_seq_t get_journal_tail() const {
  // 任一类记录仍被依赖就必须保留，取两个尾中较早者。
  if (tail_include_alloc) {
    return std::min(get_alloc_tail(), get_dirty_tail());
  } else {
    // 无需保留分配记录时只看脏尾。
    return get_dirty_tail();
  }
```

</a>

假设分配尾为 80，脏数据尾为 100。只有开启 tail_include_alloc 才取较早的 80，关闭时使用 100。[构造日志回收器](../../src/crimson/os/seastore/transaction_manager.cc#L2404)会看缓存与数据后端是不是纯随机块布局，还会检查是否强制启用相应行为。看到两个位置都被更新，不代表两者都在限制回收。

## 顺着源码复盘

<details>
<summary>按正文顺序查阅全部断点（含互斥分支）</summary>

- [新建 OSD 的后端配置与候选值](../../src/common/options/global.yaml.in#L4227)
- [将有效配置和数据目录交给工厂](../../src/crimson/osd/main.cc#L251)
- [按名称直接构造原生后端](../../src/crimson/os/futurized_store.cc#L20)
- [进入预留阶段后重新估算用量](../../src/crimson/os/seastore/transaction_manager.cc#L833)
- [分别计算三个维度的正差](../../src/crimson/os/seastore/transaction_manager.cc#L848)
- [尝试补足失败时记录超量](../../src/crimson/os/seastore/transaction_manager.cc#L866)
- [等待延迟分配的外置区间写完，再更新逻辑映射](../../src/crimson/os/seastore/transaction_manager.cc#L1053)
- [从提交结果提取日志序号和记录基址](../../src/crimson/os/seastore/transaction_manager.cc#L1110)
- [两种尾部位置何时共同约束回收](../../src/crimson/os/seastore/async_cleaner.h#L696)

</details>

能否在外置写结束时直接完成流水线句柄？回查[句柄完成的位置](../../src/crimson/os/seastore/transaction_manager.cc#L1145)，它位于等待日志提交和处理返回结果之后。

**关联阅读**　[28　Crimson 的本地事务与远端回复，谁负责完成这笔写？](28-crimson.md)　·　[回到 SeaStore](architecture.md#role-s)

上一篇 [28 Crimson 的分片执行](28-crimson.md)　·　[目录](README.md)　·　下一篇 [30 公共缓冲、编码与并发](30-buffers.md)
