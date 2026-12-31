// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "futurized_store.h"
#include "cyanstore/cyan_store.h"
#ifdef WITH_BLUESTORE
#include "alienstore/alien_store.h"
#endif
#include "seastore/seastore.h"

namespace crimson::os {

// OSD 传入对象存储类型和数据目录，工厂只构造后端，启动和挂载另行执行。
std::unique_ptr<FuturizedStore>
FuturizedStore::create(const std::string& type,
                       const std::string& data,
                       const ConfigValues& values)
{
  // 精确匹配配置名，选择 CyanStore 时直接使用数据目录。
  if (type == "cyanstore") {
    using crimson::os::CyanStore;
    return std::make_unique<CyanStore>(data);
  // 只有显式选择 SeaStore 才走其原生工厂，用同一路径构造文件元数据存储。
  } else if (type == "seastore") {
    return crimson::os::seastore::make_seastore(
      data);
  } else {
    // 其余类型在启用 BlueStore 时连同配置交给 AlienStore 适配，否则直接中止。
    using crimson::os::AlienStore;
#ifdef WITH_BLUESTORE
    // use AlienStore as a fallback. It adapts e.g. BlueStore.
    return std::make_unique<AlienStore>(type, data, values);
#else
    ceph_abort_msgf("unsupported objectstore type: %s", type.c_str());
    return {};
#endif
  }
}

// 把事务送到集合所属的存储分片，成功后在发起核执行调用方登记的回调。
seastar::future<> with_store_do_transaction(
  BackendStore store,
  FuturizedStore::Shard::CollectionRef ch,
  ceph::os::Transaction&& txn)
{
  // 依次摘出应用、提交和同步应用回调，避免它们随事务在目标核执行。
  std::unique_ptr<Context> on_commit(
    ceph::os::Transaction::collect_all_contexts(txn));
  // 先记住发起核，跨核分支完成时仍按此位置通知上层。
  const auto original_core = seastar::this_shard_id();
  // 全局后端也能在当前核调用，无需把特殊核号交给调度器。
  if (is_store_local(store)) {
    // 用核内索引选分片，SeaStore 返回的期约要等所在批次提交后才成功。
    return store.f_store.get_sharded_store(store.store_index).do_transaction_no_callbacks(
      std::move(ch), std::move(txn)
    ).then([on_commit=std::move(on_commit)]() mutable {
      // 只有成功才进入此处，异常沿期约传播时捕获的智能指针负责销毁回调。
      auto c = on_commit.release();
      // 未登记回调时指针为空，有回调时 complete 执行完会自行删除上下文。
      if (c) c->complete(0);
      return seastar::now();
    });
  } else {
    // 只把路由、集合引用和事务交给目标核，回调留在提交操作的后续步骤里。
    return seastar::smp::submit_to(
      store.shard_id,
      [store, ch=std::move(ch), txn=std::move(txn)]() mutable {
      // 到达目标核后才能按索引取得该核的分片，返回其期约以等待实际提交。
      return store.f_store.get_sharded_store(store.store_index).do_transaction_no_callbacks(
        std::move(ch), std::move(txn));
    }).then([original_core, on_commit=std::move(on_commit)]() mutable {
      // 目标操作失败会跳过此步骤，成功时外层期约还要等发起核完成通知。
      return seastar::smp::submit_to(original_core, [on_commit=std::move(on_commit)]() mutable {
        // 交出唯一所有权，避免和回调自身的销毁动作重复释放。
        auto c = on_commit.release();
        // 没有回调也正常结束，有回调则以零报告本地存储事务成功。
        if (c) c->complete(0);
        return seastar::now();
      });
    });
  }
}
}
