// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/logging.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/fltree_onode_manager.h"

SET_SUBSYS(seastore_onode);

namespace crimson::os::seastore::onode {

// 节点层已按值头偏移定位载荷，这里只消费一条 onode 增量，无需再用逻辑地址寻址。
void FLTreeOnode::Recorder::apply_value_delta(
  ceph::bufferlist::const_iterator &bliter,
  NodeExtentMutable &value,
  laddr_offset_t value_addr_offset)
{
  LOG_PREFIX(FLTreeOnode::Recorder::apply_value_delta);
  delta_op_t op;
  try {
    // 先读操作码，后续字段的长度由该操作的编码约定决定。
    ceph::decode(op, bliter);
    // 直接改写重放目标中的紧凑布局，后续增量会看到本次结果。
    auto &mlayout = *reinterpret_cast<onode_layout_t*>(value.get_write());
    switch (op) {
    // 解除写时复制也携带清除后的标志值，必须消费对应字节才能对齐下一条记录。
    case delta_op_t::UNSET_NEED_COW:
      DEBUG("setting need_cow");
      bliter.copy(
	sizeof(mlayout.need_cow),
	(char *)&mlayout.need_cow);
      break;
    // 恢复写时复制要求，实际迁移映射由后续写路径执行。
    case delta_op_t::SET_NEED_COW:
      DEBUG("setting need_cow");
      bliter.copy(
	sizeof(mlayout.need_cow),
	(char *)&mlayout.need_cow);
      break;
    // 按盘上字节序覆盖对象逻辑长度，不改变数据预留范围。
    case delta_op_t::UPDATE_ONODE_SIZE:
      DEBUG("update onode size");
      bliter.copy(sizeof(mlayout.size), (char *)&mlayout.size);
      break;
    // 恢复普通键值或日志共用的根描述符。
    case delta_op_t::UPDATE_OMAP_ROOT:
      DEBUG("update omap root");
      bliter.copy(sizeof(mlayout.omap_root), (char *)&mlayout.omap_root);
      break;
    // 扩展属性有独立的树根，不能覆盖普通键值根。
    case delta_op_t::UPDATE_XATTR_ROOT:
      DEBUG("update xattr root");
      bliter.copy(sizeof(mlayout.xattr_root), (char *)&mlayout.xattr_root);
      break;
    // 恢复预留区的逻辑起址和长度，记录中没有对象内容。
    case delta_op_t::UPDATE_OBJECT_DATA:
      DEBUG("update object data");
      bliter.copy(sizeof(mlayout.object_data), (char *)&mlayout.object_data);
      break;
    // 即使对象信息很短，也要先读完整的定长槽。
    case delta_op_t::UPDATE_OBJECT_INFO:
      DEBUG("update object info");
      bliter.copy(onode_layout_t::MAX_OI_LENGTH, (char *)&mlayout.oi[0]);
      // 槽后的字节数才限定上层可读的有效内容。
      ceph::decode(mlayout.oi_size, bliter);
      break;
    // 快照集合按自己的槽宽读取，不能沿用对象信息的容量。
    case delta_op_t::UPDATE_SNAPSET:
      DEBUG("update snapset");
      bliter.copy(onode_layout_t::MAX_SS_LENGTH, (char *)&mlayout.ss[0]);
      // 恢复有效长度后才可按该长度解释快照集合。
      ceph::decode(mlayout.ss_size, bliter);
      break;
    // 清除操作没有附带长度，按此前重放出的有效范围清零。
    case delta_op_t::CLEAR_OBJECT_INFO:
      DEBUG("clear object info");
      memset(&mlayout.oi[0], 0, mlayout.oi_size);
      // 长度归零后上层不再从此槽读取对象信息。
      mlayout.oi_size = 0;
      break;
    // 先用旧长度覆盖快照集合的有效字节，再将槽标为空。
    case delta_op_t::CLEAR_SNAPSET:
      DEBUG("clear snapset");
      memset(&mlayout.ss[0], 0, mlayout.ss_size);
      mlayout.ss_size = 0;
      break;
    // 创建记录只含操作码，由默认构造恢复空根和初始字段。
    case delta_op_t::CREATE_DEFAULT:
      mlayout = onode_layout_t{};
      break;
    // 未知操作没有可跳过的通用长度，继续解码会错位。
    default:
      ceph_abort();
    }
  // 缓冲区读取失败会终止重放，不能把已部分覆盖的布局当作成功结果。
  } catch (buffer::error& e) {
    ceph_abort();
  }
}

// 把已写入事务视图的字段追加到所属节点的增量流。
void FLTreeOnode::Recorder::encode_update(
  NodeExtentMutable &payload_mut, delta_op_t op)
{
  LOG_PREFIX(FLTreeOnode::Recorder::encode_update);
  // 从修改后的载荷取盘上表示，避免重复转换字段字节序。
  auto &layout = *reinterpret_cast<const onode_layout_t*>(
    payload_mut.get_read());
  // 先写节点子操作和值头相对节点起点的字节偏移，供重放定位。
  auto &encoded = get_encoded(payload_mut);
  // 随后写入值级操作码，使同一节点上的多次修改可依次解析。
  ceph::encode(op, encoded);
  switch(op) {
  // 解除标志时仍追加布尔字段，与重放端的定长读取配对。
  case delta_op_t::UNSET_NEED_COW:
    DEBUG("setting need_cow");
    encoded.append(
      (const char *)&layout.need_cow,
      sizeof(layout.need_cow));
    break;
  // 置位也记录实际字段值，重放时无需推算旧状态。
  case delta_op_t::SET_NEED_COW:
    DEBUG("setting need_cow");
    encoded.append(
      (const char *)&layout.need_cow,
      sizeof(layout.need_cow));
    break;
  // 只追加逻辑大小的盘上字节，预留区另有操作码。
  case delta_op_t::UPDATE_ONODE_SIZE:
    DEBUG("update onode size");
    encoded.append(
      (const char *)&layout.size,
      sizeof(layout.size));
    break;
  // 把根地址、深度和类型一起保存，区分普通键值与日志。
  case delta_op_t::UPDATE_OMAP_ROOT:
    DEBUG("update omap root");
    encoded.append(
      (const char *)&layout.omap_root,
      sizeof(layout.omap_root));
    break;
  // 单独编码扩展属性根，允许两棵树独立更新。
  case delta_op_t::UPDATE_XATTR_ROOT:
    DEBUG("update xattr root");
    encoded.append(
      (const char *)&layout.xattr_root,
      sizeof(layout.xattr_root));
    break;
  // 记录数据预留区描述符，数据写入由其他区间承载。
  case delta_op_t::UPDATE_OBJECT_DATA:
    DEBUG("update object data");
    encoded.append(
      (const char *)&layout.object_data,
      sizeof(layout.object_data));
    break;
  // 先写完整对象信息槽，短值也不缩短这段记录。
  case delta_op_t::UPDATE_OBJECT_INFO:
    DEBUG("update object info");
    encoded.append(
      (const char *)&layout.oi[0],
      onode_layout_t::MAX_OI_LENGTH);
    // 有效字节数跟在槽后，重放端按相同顺序读取。
    ceph::encode(layout.oi_size, encoded);
    break;
  // 快照集合用固定容量编码，未使用的尾部不计入有效长度。
  case delta_op_t::UPDATE_SNAPSET:
    DEBUG("update snapset");
    encoded.append(
      (const char *)&layout.ss[0],
      onode_layout_t::MAX_SS_LENGTH);
    // 追加实际长度，使读取者能区分空槽与有效快照集合。
    ceph::encode(layout.ss_size, encoded);
    break;
  // 初始化与两种清除都只写操作码，贯穿分支不会追加其他操作。
  case delta_op_t::CREATE_DEFAULT:
    DEBUG("create default layout");
    [[fallthrough]];
  case delta_op_t::CLEAR_OBJECT_INFO:
    DEBUG("clear object info");
    [[fallthrough]];
  case delta_op_t::CLEAR_SNAPSET:
    DEBUG("clear snapset");
    break;
  // 拒绝生成重放端无法解释的字段记录。
  default:
    ceph_abort();
  }
}

// 在指定集合的事务视图中只判断键是否存在，省去构造 onode 句柄。
FLTreeOnodeManager::contains_onode_ret FLTreeOnodeManager::contains_onode(
  Transaction &trans,
  const coll_t &cid,
  const ghobject_t &hoid)
{
  return tree_for(cid).contains(trans, hoid);
}

// 精确查找已有对象，缺失时由上层按操作类型决定能否忽略。
FLTreeOnodeManager::get_onode_ret FLTreeOnodeManager::get_onode(
  Transaction &trans,
  const coll_t &cid,
  const ghobject_t &hoid)
{
  LOG_PREFIX(FLTreeOnodeManager::get_onode);
  // 等待树按完整对象键查找，保留快照和代次的区别。
  auto cursor = co_await tree_for(cid).find(trans, hoid);
  // 结束游标没有可读载荷，必须在取值前传播缺失错误。
  if (cursor.is_end()) {
    DEBUGT("no entry for {} in {}", trans, hoid, cid);
    // 让等待方收到 ENOENT，避免只读查找意外创建空项。
    co_await get_onode_iertr::future<>(crimson::ct_error::enoent::make());
  }
  // 对象身份取自请求，值视图通过游标跟踪树内载荷。
  auto val = OnodeRef(new FLTreeOnode(hoid.hobj, cursor.value()));
  // 已有对象应能从非空树根或数据预留区得到一致的克隆前缀。
  assert(val->get_clone_prefix());
  co_return val;
}

namespace {
// 查找兄弟版本时同时判断对象归属和完整键是否相等。
struct ghobj_cmp_t {
  // 忽略快照号和代次后是否属于同一对象。
  bool same_object;
  // 完整键相等意味着找到了新插入的项自身。
  bool equal;
};
// 在副本上统一版本字段，保留原键供精确比较。
ghobj_cmp_t compare_ghobj(ghobject_t &identity, const ghobject_t &base) {
  auto normalized = identity;
  // 仅替换快照号和代次，其他键字段仍参与对象归属判断。
  normalized.hobj.snap = base.hobj.snap;
  normalized.generation = base.generation;
  bool same_object = (normalized == base);
  // 用未归一化的键排除自身。
  bool equal = (identity == base);
  return {same_object, equal};
}
}

// 在当前事务中取回或初始化树项，新项还要寻找可复用的兄弟对象编号。
FLTreeOnodeManager::get_or_create_onode_ret
FLTreeOnodeManager::get_or_create_onode(
  Transaction &trans,
  const coll_t &cid,
  const ghobject_t &hoid)
{
  LOG_PREFIX(FLTreeOnodeManager::get_or_create_onode);
  // 先按集合选树，后续邻键查找也限定在这棵树内。
  auto &tree = tree_for(cid);
  // 一次插入同时返回定位游标和是否新建，重复键沿用原有载荷。
  auto [cursor, created] = co_await tree.insert(
    trans, hoid,
    // 按实际布局字节数申请新值空间，树配置给出的是容量上限。
    OnodeTree::tree_value_config_t{sizeof(onode_layout_t)});

  // 将返回的值视图绑定到请求对象，供新旧两条路径共用。
  auto flonode = new FLTreeOnode(hoid.hobj, cursor.value());
  // 命中旧项时直接返回，重新初始化会丢掉原数据和元数据根。
  if (!created) {
    DEBUGT("onode exists for {}", trans, hoid);
    // 复用旧项前检查它已有可用于分配的克隆前缀。
    assert(flonode->get_clone_prefix());
    co_return flonode;
  }
  // 插入成功应指向刚创建的值，不能停在树尾。
  assert(!cursor.is_end());
  // new onode created
  DEBUGT("created onode for entry for {}", trans, hoid);
  // 先在事务内建立默认布局，再从其他版本推导地址提示。
  flonode->create_default_layout(trans);

  // handle object id from sibling
  // 在下一次挂起前交给引用计数句柄持有，中断退出也能释放本地引用。
  auto onode = OnodeRef(flonode);
  // 只有无代次的头版本跳过后继探测，其他键先看紧邻的下一项。
  if (!hoid.hobj.is_head() || !hoid.is_no_gen()) {
    // cur onode is not head, move to next onode to check if it's
    // the clone sibling under the same object.
    // 利用插入游标前进一次，不扫描整组版本。
    auto next_cursor = co_await tree.get_next(trans, cursor);
    // 到达树尾时仍可能有更早的兄弟版本。
    if (!next_cursor.is_end()) {
      auto nxt_oid = next_cursor.get_ghobj();
      // 对照完整键和忽略版本后的键，防止借用下一对象的编号。
      auto ret = compare_ghobj(nxt_oid, hoid);
      // 后继必须严格越过刚插入的键。
      assert(!ret.equal);
      // 只在同一对象内复用编号，命中后无需再查快照下界。
      if (ret.same_object) {
        auto nxt_onode = next_cursor.value();
        // 从兄弟布局已有的克隆前缀提取本地对象编号。
        auto prefix = nxt_onode.get_clone_prefix();
        auto object_id = prefix->get_local_object_id();
        // 暂存编号供后续生成分配提示，不复制兄弟的数据映射。
        onode->set_sibling_object_id(object_id);
        co_return onode;
      } // not same object, fallthrough to search prev onode
    } // is end, fallthrough to search prev onode
  } // is head, fallthrough to search prev onode

  // 保留原代次，只把快照号降到零以构造查找下界。
  auto hint = hoid;
  hint.hobj.snap = 0;
  // 取首个不小于提示键的项，并非将插入游标向前移动一格。
  auto prev_cursor = co_await tree.lower_bound(trans, hint);

  // 新键本身不小于下界，因此查找至少能命中它。
  assert(!prev_cursor.is_end());
  auto prv_oid = prev_cursor.get_ghobj();
  auto ret = compare_ghobj(prv_oid, hoid);
  // 下界可能正好命中自己，只有不同键的同对象版本才可提供编号。
  if (!ret.equal && ret.same_object) {
    // sibling clone onode exists
    auto prv_onode = prev_cursor.value();
    // 使用下界命中项的布局推导编号，与后继命中路径一致。
    auto prefix = prv_onode.get_clone_prefix();
    auto object_id = prefix->get_local_object_id();
    onode->set_sibling_object_id(object_id);
  } // else sibling clone onode not found, hoid is the first clone
  // 未找到兄弟时保留空提示，首次分配可按自身键生成地址。
  co_return onode;
}

// 在同一事务中按输入顺序取得一组引用，全部成功后才交付结果。
FLTreeOnodeManager::get_or_create_onodes_ret
FLTreeOnodeManager::get_or_create_onodes(
  Transaction &trans,
  const coll_t &cid,
  const std::vector<ghobject_t> &hoids)
{
  // 让结果容器跨异步迭代存活，输入和事务由调用方保持有效。
  return seastar::do_with(
    std::vector<OnodeRef>(),
    [this, &hoids, &trans, &cid](auto &ret) {
      // 按输入项数预留引用空间，迭代时不必反复扩容。
      ret.reserve(hoids.size());
      // 逐个等待查找或创建，失败或事务中断时停止后续迭代。
      return trans_intr::do_for_each(
        hoids,
        [this, &trans, &cid, &ret](auto &hoid) {
          // 沿用单项初始化与兄弟编号查找规则。
          return get_or_create_onode(trans, cid, hoid
          ).si_then([&ret](auto &&onoderef) {
            // 仅在本项成功后移入引用，保持返回顺序与输入一致。
            ret.push_back(std::move(onoderef));
          });
        }).si_then([&ret] {
          // 移交完整向量，失败路径不会返回部分结果或在此提交事务。
          return std::move(ret);
        });
    });
}

// 使当前句柄失效，再把树项删除交给事务内的树操作。
FLTreeOnodeManager::erase_onode_ret FLTreeOnodeManager::erase_onode(
  Transaction &trans,
  const coll_t &cid,
  OnodeRef &onode)
{
  // 调用方须传入本管理器产生、属于该集合的树值句柄。
  auto &flonode = static_cast<FLTreeOnode&>(*onode);
  // 同一句柄不能重复删除。
  assert(flonode.is_alive());
  // 先阻止该句柄继续读写布局，异步删除失败时这里不会恢复标志。
  flonode.mark_delete();
  // 向上返回树删除的完成或错误，区间释放仍取决于事务退役与提交。
  return tree_for(cid).erase(trans, flonode);
}

// 按键序列出左闭右开范围内的对象，并返回下一页的起点。
FLTreeOnodeManager::list_onodes_ret FLTreeOnodeManager::list_onodes(
  Transaction &trans,
  const coll_t cid,
  const ghobject_t start,
  const ghobject_t end,
  uint64_t limit)
{
  LOG_PREFIX(FLTreeOnodeManager::list_onodes);
  DEBUGT("start {}, end {}, limit {}", trans, start, end, limit);
  auto &tree = tree_for(cid);
  std::vector<ghobject_t> objects;
  // 从首个不小于起点的键开始，允许上页未消费的键再次命中。
  auto cursor = co_await tree.lower_bound(trans, start);
  // 每收录一个键消耗一个名额，名额耗尽时仍检查下一项是否越界。
  for (auto to_list = limit; ; --to_list) {
    // 到达树尾优先返回全局最大键，表示树中已无后继。
    if (cursor.is_end()) {
      DEBUGT("reached the onode tree end", trans);
      co_return list_onodes_bare_ret{std::move(objects), ghobject_t::get_max()};
    }
    auto ghobj = cursor.get_ghobj();
    // 右端点不计入本页，越界时以请求的终点结束该范围。
    if (ghobj >= end) {
      DEBUGT("reached the end {} >= {}", trans, ghobj, end);
      co_return list_onodes_bare_ret{std::move(objects), end};
    }
    // 页满时返回尚未收录的当前键，零限额也不会跳过首项。
    if (to_list == 0) {
      DEBUGT("reached the limit", trans);
      co_return list_onodes_bare_ret{std::move(objects), std::move(ghobj)};
    }
    DEBUGT("found onode for {}", trans, ghobj);
    // 只收录范围内且有剩余名额的键。
    objects.emplace_back(std::move(ghobj));
    // we intentionally hold the current cursor during get_next() to
    // accelerate tree lookup.
    // 等待后继定位完成再替换当前游标，跨叶读取失败则向上传播。
    cursor = co_await tree.get_next(trans, cursor);
  }
}

// 析构时由成员释放内存树实例，不在此发起持久树删除。
FLTreeOnodeManager::~FLTreeOnodeManager() {}

}
