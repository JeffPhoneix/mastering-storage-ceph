// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string.h>

#include "crimson/common/log.h"

#include "include/buffer.h"
#include "include/stringify.h"
#include "crimson/os/seastore/collection_manager/flat_collection_manager.h"
#include "crimson/os/seastore/collection_manager/collection_flat_node.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_seastore);
  }
}

namespace crimson::os::seastore::collection_manager {

// 初始集合表占 4 KiB，后续按编码所需空间扩容。
constexpr static extent_len_t MIN_FLAT_BLOCK_SIZE = 4<<10;
// 扩容后的块必须严格小于 4 MiB，恰好翻倍到该值也会触发断言。
[[maybe_unused]] constexpr static extent_len_t MAX_FLAT_BLOCK_SIZE = 4<<20;

// 绑定分片已有的事务管理器，实际分配延后到格式化阶段。
FlatCollectionManager::FlatCollectionManager(
  TransactionManager &tm)
  : tm(tm) {}

// 在格式化事务中建立空集合表并返回定位信息。
FlatCollectionManager::mkfs_ret
FlatCollectionManager::mkfs(Transaction &t)
{

  logger().debug("FlatCollectionManager: {}", __func__);
  // 按全局元数据地址提示分配一个最小集合块。
  return tm.alloc_non_data_extent<FlatCollectionNode>(
    t, laddr_hint_t::create_global_md_hint(), MIN_FLAT_BLOCK_SIZE
  ).si_then([](auto&& root_extent) {
    // 分配成功后用逻辑地址和块字节数构造根描述。
    coll_root_t coll_root = coll_root_t(
      root_extent->get_laddr(),
      MIN_FLAT_BLOCK_SIZE
    );
    // 将根描述交还分片，由其写入根块并提交格式化事务。
    return mkfs_iertr::make_ready_future<coll_root_t>(coll_root);
  });
}

// 按根描述读取整个集合块并检查映射类型。
FlatCollectionManager::get_root_ret
FlatCollectionManager::get_coll_root(const coll_root_t &coll_root, Transaction &t)
{
  logger().debug("FlatCollectionManager: {}", __func__);
  // 调用方必须已取得有效的集合根，空地址不能用来初始化新表。
  assert(coll_root.get_location() != L_ADDR_NULL);
  // 保持读块和后续节点修改处于同一事务视图。
  auto cc = get_coll_context(t);
  // 读取长度取自根描述，扩容后不能继续使用初始块大小。
  return cc.tm.read_extent<FlatCollectionNode>(
    cc.t,
    coll_root.get_location(),
    coll_root.get_size()
  ).si_then([](auto maybe_indirect_extent) {
    // 集合块要求直接映射，不接受指向其他映射子区间的结果。
    assert(!maybe_indirect_extent.is_indirect());
    // 即使为直接映射，也要求该块没有被克隆共享。
    assert(!maybe_indirect_extent.is_clone);
    // 将缓存引用移出映射结果，回调结束后节点仍由接收方持有。
    return get_root_iertr::make_ready_future<FlatCollectionNodeRef>(
        std::move(maybe_indirect_extent.extent));
  });
}

// 向只依赖集合节点接口的调用方提供同一份缓存引用。
FlatCollectionManager::get_coll_node_ret
FlatCollectionManager::get_coll_node(const coll_root_t &coll_root, Transaction &t)
{
  // 复用根块读取和映射检查，读失败时不会进入引用转换。
  return get_coll_root(coll_root, t
  ).si_then([](auto extent) -> CollectionNode::CollectionNodeRef {
    // 向上转换保留节点身份，无需复制解码表。
    return extent;
  });
}

// 先尝试在原块创建，空间不足时在同一事务内迁移整张表。
FlatCollectionManager::create_ret
FlatCollectionManager::create(coll_root_t &coll_root, Transaction &t,
                              coll_t cid, coll_info_t info)
{
  logger().debug("FlatCollectionManager: {}", __func__);
  // 先读取当前根，异步链中按引用保留调用方的根描述和事务。
  return get_coll_root(coll_root, t
  ).si_then([=, this, &coll_root, &t] (auto &&extent) {
    // 把分裂位数和初始树根一并传给节点，普通新集合的树根此时为空。
    return extent->create(
      get_coll_context(t), cid, coll_value_t{info.split_bits, info.onode_root}
    ).si_then([=, this, &coll_root, &t] (auto ret) {
      // 只有节点正常返回容量判断时才选择是否换块。
      switch (ret) {
      // 试插已撤销，原表仍可作为迁移来源。
      case FlatCollectionNode::create_result_t::OVERFLOW: {
        logger().debug("FlatCollectionManager: {} overflow!", __func__);
        // 将根描述中的字节长度翻倍，每次创建至多尝试一次扩容。
	auto new_size = coll_root.get_size() * 2; // double each time

	// TODO return error probably, but such a nonsensically large number of
	// collections would create a ton of other problems as well
        // 达到上界触发断言，当前没有向调用者返回容量错误的分支。
	assert(new_size < MAX_FLAT_BLOCK_SIZE);
        // 按全局元数据提示另建大块，保留旧块供复制和后续移除。
        return tm.alloc_non_data_extent<FlatCollectionNode>(
	  t, laddr_hint_t::create_global_md_hint(), new_size
	).si_then([=, this, &coll_root, &t] (auto &&root_extent) {
          // 先更新调用方持有的地址和实际长度，置位后由上层在成功回调中写回根。
          coll_root.update(root_extent->get_laddr(), root_extent->get_length());

          // 复制原有集合项，新块不继承旧块的待提交增量。
	  root_extent->decoded = extent->decoded;
          // 在新表上重试同一键值，成功时节点会编码包含旧项的整张表。
	  return root_extent->create(
	    get_coll_context(t), cid, coll_value_t{info.split_bits, info.onode_root}
	  ).si_then([=, this, &t](auto result) {
            // 此路径假定一次翻倍即可容纳新项，不会循环扩容。
	    assert(result == FlatCollectionNode::create_result_t::SUCCESS);
            // 按旧逻辑地址减少映射引用，最后一个引用消失时由事务管理器安排退役。
	    return tm.remove(t, extent->get_laddr());
	  }).si_then([] (auto) {
            // 等旧映射移除完成后才报告创建成功，此处不使用剩余引用数。
            return create_iertr::make_ready_future<>();
          });
        }).handle_error_interruptible(
          // 扩容分配返回 ENOSPC 时按意外错误断言，不能当成节点溢出重试。
	  crimson::ct_error::enospc::assert_failure("unexpected enospc"),
          // 其余接口允许的错误继续交给上层事务路径。
	  create_iertr::pass_further{}
	);
      }
      // 原块已容纳新项，无需更改根描述或移除映射。
      case FlatCollectionNode::create_result_t::SUCCESS: {
        return create_iertr::make_ready_future<>();
      }
      }
      __builtin_unreachable();
    });
  });
}

// 读取本事务可见的集合表并返回独立列表。
FlatCollectionManager::list_ret
FlatCollectionManager::list(const coll_root_t &coll_root, Transaction &t)
{
  logger().debug("FlatCollectionManager: {}", __func__);
  // 等待读块成功后再访问解码表。
  return get_coll_root(coll_root, t)
    .si_then([] (auto extent) {
    // 直接传递节点生成的集合信息列表。
    return extent->list();
  });
}

// 在原集合块中替换指定集合的完整元数据。
FlatCollectionManager::update_ret
FlatCollectionManager::update(const coll_root_t &coll_root, Transaction &t,
                              coll_t cid, coll_info_t info)
{
  logger().debug("FlatCollectionManager: {}", __func__);
  // 等待读取时按值保存集合标识和新信息，事务仍由外层持有。
  return get_coll_root(coll_root, t)
    .si_then([this, &t, cid, info] (auto extent) {
      // 两个字段同时写入，只改分裂位数时上层须带回原树根。
      return extent->update(get_coll_context(t), cid,
                             coll_value_t{info.split_bits, info.onode_root});
  });
}

// 从现有集合表中移除一项，保留集合表所在的逻辑块。
FlatCollectionManager::remove_ret
FlatCollectionManager::remove(const coll_root_t &coll_root, Transaction &t,
                              coll_t cid )
{
  logger().debug("FlatCollectionManager: {}", __func__);
  // 读取成功后在同一事务中定位待删除的键。
  return get_coll_root(coll_root, t).si_then([this, &t, cid] (auto extent) {
    // 将节点删除结果交回分片，后者再清理该集合的内存跟踪。
    return extent->remove(get_coll_context(t), cid);
  });
}

}
