// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "node.h"

#include <cassert>
#include <exception>
#include <sstream>

#include <fmt/std.h>  // for fmt::formatter<std::error_code>

#include "common/likely.h"
#include "crimson/common/utility.h"
#include "crimson/os/seastore/logging.h"

#include "node_extent_manager.h"
#include "node_impl.h"
#include "stages/node_stage_layout.h"

SET_SUBSYS(seastore_onode);

namespace fmt {
template <typename T>
const void* ptr(const ::boost::intrusive_ptr<T>& p) {
  return p.get();
}
}

namespace crimson::os::seastore::onode {
/*
 * tree_cursor_t
 */

// create from insert
// 新插入的槽位尚无完整键视图，先靠叶引用和分阶段位置定位。
tree_cursor_t::tree_cursor_t(Ref<LeafNode> node, const search_position_t& pos)
      : ref_leaf_node{node}, position{pos}, cache{ref_leaf_node}
{
  assert(is_tracked());
  // 登记游标地址，让后续结构变更能原地修正用户持有的同一对象。
  ref_leaf_node->do_track_cursor<true>(*this);
  // do not account updates for the inserted values
  // 初始化新值已计入插入，后续通过此游标写载荷不再增加更新次数。
  is_mutated = true;
}

// create from lookup
// 查找已解出键和值头，可直接用这对视图填充缓存。
tree_cursor_t::tree_cursor_t(
    Ref<LeafNode> node, const search_position_t& pos,
    const key_view_t& key_view, const value_header_t* p_value_header)
      : ref_leaf_node{node}, position{pos}, cache{ref_leaf_node}
{
  assert(is_tracked());
  // 绑定当前版本后再登记，登记时可按位置复核缓存。
  update_cache_same_node(key_view, p_value_header);
  ref_leaf_node->do_track_cursor<true>(*this);
}

// lookup reaches the end, contain leaf node for further insert
// 全树末尾仍保留最右叶，便于把大于所有现有键的记录追加到该叶。
tree_cursor_t::tree_cursor_t(Ref<LeafNode> node)
      : ref_leaf_node{node}, position{search_position_t::end()}, cache{ref_leaf_node}
{
  assert(is_end());
  // 末尾没有实际槽位，不能加入普通游标表。
  assert(ref_leaf_node->is_level_tail());
}

// create an invalid tree_cursor_t
// 最后一个引用释放时，清除叶中指向本游标的借用指针。
tree_cursor_t::~tree_cursor_t()
{
  // 末尾从未登记，被删除的游标也已由删除路径摘除。
  if (is_tracked()) {
    ref_leaf_node->do_untrack_cursor(*this);
  }
}

// 从当前跟踪位置求后继，跨叶时可能需要异步读节点。
eagain_ifuture<Ref<tree_cursor_t>>
tree_cursor_t::get_next(context_t c)
{
  assert(is_tracked());
  return ref_leaf_node->get_next_cursor(c, position);
}

// 调试时同叶检查位置相邻，跨叶检查键递增且后继位于新叶起点。
void tree_cursor_t::assert_next_to(
    const tree_cursor_t& prv, value_magic_t magic) const
{
#ifndef NDEBUG
  assert(!prv.is_end());
  if (is_end()) {
    assert(ref_leaf_node == prv.ref_leaf_node);
    assert(ref_leaf_node->is_level_tail());
  } else if (is_tracked()) {
    auto key = get_key_view(magic);
    auto prv_key = prv.get_key_view(magic);
    assert(key > prv_key);
    if (ref_leaf_node == prv.ref_leaf_node) {
      position.assert_next_to(prv.position);
    } else {
      assert(!prv.ref_leaf_node->is_level_tail());
      assert(position == search_position_t::begin());
    }
  } else {
    assert(is_invalid());
    ceph_abort_msg("impossible");
  }
#endif
}

// 删除当前记录，由叶按请求决定是否预取并保留后继。
template <bool FORCE_MERGE>
eagain_ifuture<Ref<tree_cursor_t>>
tree_cursor_t::erase(context_t c, bool get_next)
{
  assert(is_tracked());
  // 直接传递叶的完成结果，事务中断时不在已移动的槽位上重试。
  return ref_leaf_node->erase<FORCE_MERGE>(c, position, get_next);
}
template eagain_ifuture<Ref<tree_cursor_t>>
tree_cursor_t::erase<true>(context_t, bool);
template eagain_ifuture<Ref<tree_cursor_t>>
tree_cursor_t::erase<false>(context_t, bool);

// 按树内顺序比较游标，只有两个实际记录跨叶时才需读取键。
std::strong_ordering tree_cursor_t::compare_to(
    const tree_cursor_t& o, value_magic_t magic) const
{
  // 此处把末尾与已失效游标归为同一等价类，二者的可用操作仍不同。
  if (!is_tracked() && !o.is_tracked()) {
    return std::strong_ordering::equal;
  // 只有左侧无记录时，它排在所有实键之后。
  } else if (!is_tracked()) {
    return std::strong_ordering::greater;
  // 右侧无记录时，当前实键在前。
  } else if (!o.is_tracked()) {
    return std::strong_ordering::less;
  }

  assert(is_tracked() && o.is_tracked());
  // all tracked cursors are singletons
  // 同一叶的同一槽位共享游标，指针相同即可判等。
  if (this == &o) {
    return std::strong_ordering::equal;
  }

  std::strong_ordering ret = std::strong_ordering::equal;
  // 分阶段下标只在同一叶内可直接比较。
  if (ref_leaf_node == o.ref_leaf_node) {
    ret = position <=> o.position;
  } else {
    // 跨叶先刷新各自视图，避免比较写时复制前的地址所指内容。
    auto key = get_key_view(magic);
    auto o_key = o.get_key_view(magic);
    ret = key <=> o_key;
  }
  // 在同一棵树中，不同的受跟踪游标不能代表同一键。
  assert(ret != 0);
  return ret;
}

// 将要增加的载荷字节数交给当前叶，叶端扩容尚未实现。
eagain_ifuture<>
tree_cursor_t::extend_value(context_t c, value_size_t extend_size)
{
  assert(is_tracked());
  return ref_leaf_node->extend_value(c, position, extend_size);
}

// 缩减量按字节传递，当前叶端调用会终止。
eagain_ifuture<>
tree_cursor_t::trim_value(context_t c, value_size_t trim_size)
{
  assert(is_tracked());
  return ref_leaf_node->trim_value(c, position, trim_size);
}

// 在旧表项移除后重新绑定位置，保留外部引用和更新计数标志。
template <bool VALIDATE>
void tree_cursor_t::update_track(
    Ref<LeafNode> node, const search_position_t& pos)
{
  // I must be already untracked
  // 此时游标仍有叶引用，旧叶的反向表已不再登记它。
  assert(is_tracked());
  assert(!ref_leaf_node->check_is_tracking(*this));
  // track the new node and new pos
  // 迁移只适用于仍有键值的槽位。
  assert(!pos.is_end());
  ref_leaf_node = node;
  position = pos;
  // we lazy update the key/value information until user asked
  // 即使两叶版本号恰好相同，旧视图也不能跨叶复用。
  cache.invalidate();
  // 分裂中间态可延后校验，待插入引起的偏移也修正后再检查。
  ref_leaf_node->do_track_cursor<VALIDATE>(*this);
}
template void tree_cursor_t::update_track<true>(Ref<LeafNode>, const search_position_t&);
template void tree_cursor_t::update_track<false>(Ref<LeafNode>, const search_position_t&);

// 用本次查找得到的同叶视图替换缓存，避免再次按位置解码。
void tree_cursor_t::update_cache_same_node(const key_view_t& key_view,
                                           const value_header_t* p_value_header) const
{
  assert(is_tracked());
  cache.update_all(ref_leaf_node->get_version(), key_view, p_value_header);
  // 复核当前槽位与这对视图确实对应。
  cache.validate_is_latest(position);
}

// 删除时断开向上的强引用，让仍被用户持有的游标能报告失效。
void tree_cursor_t::invalidate()
{
  assert(is_tracked());
  // 调用者负责从叶的反向表移除该对象。
  ref_leaf_node.reset();
  assert(is_invalid());
  // I must be removed from LeafNode
}

/*
 * tree_cursor_t::Cache
 */

// 引用游标的叶成员，游标迁移后缓存也能找到新叶。
tree_cursor_t::Cache::Cache(Ref<LeafNode>& ref_leaf_node)
  : ref_leaf_node{ref_leaf_node} {}

// 一次替换同一版本的节点基址、键视图和值头。
void tree_cursor_t::Cache::update_all(const node_version_t& current_version,
                                      const key_view_t& _key_view,
                                      const value_header_t* _p_value_header)
{
  assert(_p_value_header);

  // 记录这批指针所对应的布局和区间状态。
  needs_update_all = false;
  version = current_version;

  // 保存旧基址，后续仅复制区间时可按相对偏移重定位。
  p_node_base = ref_leaf_node->read();
  key_view = _key_view;
  p_value_header = _p_value_header;
  // 值头起点必须落在该节点的字节范围内。
  assert((const char*)p_value_header > p_node_base);
  assert((const char*)p_value_header - p_node_base <
         (int)ref_leaf_node->get_node_size());

  // 旧的可写子区间和记录器与原缓冲区配套，必须一并丢弃。
  value_payload_mut.reset();
  p_value_recorder = nullptr;
}

// 布局未变时按区间状态判断是否需要重定位所有借用指针。
void tree_cursor_t::Cache::maybe_duplicate(const node_version_t& current_version)
{
  assert(!needs_update_all);
  assert(version.layout == current_version.layout);
  // 两个版本分量均相同，可继续使用已缓存的写视图。
  if (version.state == current_version.state) {
    // cache is already latest.
  // 写时复制保留各字段偏移，但底层缓冲区已更换。
  } else if (version.state < current_version.state) {
    // the extent has been copied but the layout has not been changed.
    assert(p_node_base != nullptr);
    assert(key_view.has_value());
    assert(p_value_header != nullptr);

    // 取得新基址和节点字节数，供指针换算时检查边界。
    auto current_p_node_base = ref_leaf_node->read();
    assert(current_p_node_base != p_node_base);
    auto node_size = ref_leaf_node->get_node_size();

    // 只推进区间状态，布局版本保持不变。
    version.state = current_version.state;
    // 值头按原偏移落到新副本。
    reset_ptr(p_value_header, p_node_base,
              current_p_node_base, node_size);
    // 键的各段也可能引用节点内存，须同时换址。
    key_view->reset_to(p_node_base, current_p_node_base, node_size);
    // 下次写入需重新向新副本取得可写范围和记录器。
    value_payload_mut.reset();
    p_value_recorder = nullptr;

    // 所有依赖旧基址的换算结束后才能覆盖它。
    p_node_base = current_p_node_base;
  } else {
    // It is impossible to change state backwards, see node_types.h.
    // 同一布局下状态倒退违反区间状态约束，不能用旧偏移继续访问。
    ceph_abort_msg("impossible");
  }
}

// 读取键或值之前，按失效原因选择重新定位槽位或仅换基址。
void tree_cursor_t::Cache::make_latest(
    value_magic_t magic, const search_position_t& pos)
{
  auto current_version = ref_leaf_node->get_version();
  // 首次访问、重新登记或布局变化都可能使旧偏移无效。
  if (needs_update_all || version.layout != current_version.layout) {
    // 用游标已修正的位置重新提取成对的键和值头。
    auto [_key_view, _p_value_header] = ref_leaf_node->get_kv(pos);
    update_all(current_version, _key_view, _p_value_header);
  } else {
    // 位置布局仍可信，只检查底层副本是否更换。
    maybe_duplicate(current_version);
  }
  // 确认值头的类型标记符合调用方使用的值布局。
  assert(p_value_header->magic == magic);
  validate_is_latest(pos);
}

// 调试时从叶重新取槽，核对缓存版本、基址和实际键值。
void tree_cursor_t::Cache::validate_is_latest(const search_position_t& pos) const
{
#ifndef NDEBUG
  assert(!needs_update_all);
  assert(version == ref_leaf_node->get_version());

  auto [_key_view, _p_value_header] = ref_leaf_node->get_kv(pos);
  assert(p_node_base == ref_leaf_node->read());
  assert(key_view ==_key_view);
  assert(p_value_header == _p_value_header);
#endif
}

// 为当前值取得受载荷范围限制的写视图和可选增量记录器。
std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
tree_cursor_t::Cache::prepare_mutate_value_payload(
    context_t c, const search_position_t& pos)
{
  // 先按值构造器的类型标记刷新只读视图。
  make_latest(c.vb.get_header_magic(), pos);
  // 同一缓存有效期内重复写入可复用已准备的载荷范围。
  if (!value_payload_mut.has_value()) {
    assert(!p_value_recorder);
    // 准备写入本身可能触发节点区间的写时复制。
    auto value_mutable = ref_leaf_node->prepare_mutate_value_payload(c);
    auto current_version = ref_leaf_node->get_version();
    // 复制后先重定位值头，再由它计算载荷在新缓冲区内的位置。
    maybe_duplicate(current_version);
    // 只将值头描述的载荷字节暴露给上层。
    value_payload_mut = p_value_header->get_payload_mutable(value_mutable.first);
    // 新分配的区间直接写完整内容，记录器可以为空。
    p_value_recorder = value_mutable.second;
    validate_is_latest(pos);
  }
  // 返回的引用依赖本缓存，布局变化后须重新取得。
  return {*value_payload_mut, p_value_recorder};
}

/*
 * Node
 */

// 基类独占节点布局实现，派生类只借用对应类型的指针。
Node::Node(NodeImplURef&& impl) : impl{std::move(impl)} {}

// 析构仅解除内存跟踪，区间退役由结构删除路径显式发起。
Node::~Node()
{
  // 已删除或装载、分配后因事务中断而未挂接的节点无需再摘除。
  if (!is_tracked()) {
    // possible scenarios:
    //   a. I'm erased;
    //   b. Eagain happened after the node extent is allocated/loaded
    //      and before the node is initialized correctly;
  } else {
    assert(!impl->is_extent_retired());
    // 根向当前事务的 Super 注销，普通节点向直接父节点注销。
    if (is_root()) {
      super->do_untrack_root(*this);
    } else {
      _parent_info->ptr->do_untrack_child(*this);
    }
  }
}

// 从节点实现读取层号，叶为零，向根逐层递增。
level_t Node::level() const
{
  return impl->level();
}

// 从当前子树查找首个不小于目标键的槽位。
eagain_ifuture<Node::search_result_t> Node::lower_bound(
    context_t c, const key_hobj_t& key)
{
#ifdef CRIMSON_DETAILED_SAMPLING
  ++c.t.get_onode_tree_stats().lookup_count;
#endif
  // 让分阶段匹配历史存活到异步下降结束。
  return seastar::do_with(
    MatchHistory(), [this, c, &key](auto& history) {
      // 每层共用同一份历史，最后由叶生成游标和匹配结果。
      return lower_bound_tracked(c, key, history);
    }
  );
}

// 先查下界判重，未命中时复用查找路径上的匹配信息插入。
eagain_ifuture<std::pair<Ref<tree_cursor_t>, bool>> Node::insert(
    context_t c,
    const key_hobj_t& key,
    value_config_t vconf,
    Ref<Node>&& this_ref)
{
#ifdef CRIMSON_DETAILED_SAMPLING
  ++c.t.get_onode_tree_stats().lookup_count;
#endif
  // 保留匹配历史和入口节点引用，直到查找把路径交给结果游标。
  return seastar::do_with(
    MatchHistory(), [this, c, &key, vconf,
                     this_ref = std::move(this_ref)] (auto& history) mutable {
      // 在同一事务视图中下降到目标叶。
      return lower_bound_tracked(c, key, history
      ).si_then([c, &key, vconf, &history,
                   this_ref = std::move(this_ref)] (auto result) mutable {
        // the cursor in the result should already hold the root node upwards
        // 游标已沿父链保活根，释放多余引用以便结构调整。
        this_ref.reset();
        // 精确命中时保留原值，返回原游标和未新建标志。
        if (result.match() == MatchKindBS::EQ) {
          return eagain_iertr::make_ready_future<std::pair<Ref<tree_cursor_t>, bool>>(
              std::make_pair(result.p_cursor, false));
        } else {
          // 未命中时即使游标在末尾，也能取得负责插入的叶。
          auto leaf_node = result.p_cursor->get_leaf_node();
          // 传入下界位置、匹配历史和匹配阶段，让叶计算实际插入开销。
          return leaf_node->insert_value(
              c, key, vconf, result.p_cursor->get_position(), history, result.mstat
          ).si_then([](auto p_cursor) {
            // 叶及必要的父索引更新完成后才报告新建成功。
            return seastar::make_ready_future<std::pair<Ref<tree_cursor_t>, bool>>(
                std::make_pair(p_cursor, true));
          });
        }
      });
    }
  );
}

// 按键删除返回实际删除数，查到较大的相邻键不能算命中。
eagain_ifuture<std::size_t> Node::erase(
    context_t c,
    const key_hobj_t& key,
    Ref<Node>&& this_ref)
{
  // 查询完成前由回调持有入口节点。
  return lower_bound(c, key
  ).si_then([c, this_ref = std::move(this_ref)] (auto result) mutable {
    // the cursor in the result should already hold the root node upwards
    // 后续由结果游标维持路径，避免多余引用妨碍空节点退役。
    this_ref.reset();
    // 下界不等时不触碰叶布局。
    if (result.match() != MatchKindBS::EQ) {
      return eagain_iertr::make_ready_future<std::size_t>(0);
    }
    auto ref_cursor = result.p_cursor;
    // 按键删除只关心数量，关闭后继查找。
    return ref_cursor->erase(c, false
    ).si_then([ref_cursor] (auto next_cursor) {
      // 保留原游标直到删除结束，此时它应已失效且无后继返回。
      assert(ref_cursor->is_invalid());
      assert(!next_cursor);
      return std::size_t(1);
    });
  });
}

eagain_ifuture<tree_stats_t> Node::get_tree_stats(context_t c)
{
  return seastar::do_with(
    tree_stats_t(), [this, c](auto& stats) {
      return do_get_tree_stats(c, stats).si_then([&stats] {
        return stats;
      });
    }
  );
}

std::ostream& Node::dump(std::ostream& os) const
{
  return impl->dump(os);
}

std::ostream& Node::dump_brief(std::ostream& os) const
{
  return impl->dump_brief(os);
}

const std::string& Node::get_name() const
{
  return impl->get_name();
}

void Node::test_make_destructable(
    context_t c, NodeExtentMutable& mut, Super::URef&& _super)
{
  impl->test_set_tail(mut);
  make_root(c, std::move(_super));
}

// 创建空叶根作为空树的持久入口。
eagain_ifuture<> Node::mkfs(context_t c, RootNodeTracker& root_tracker)
{
  LOG_PREFIX(OTree::Node::mkfs);
  // 分配和根地址登记都成功后才计入事务的节点净增量。
  return LeafNode::allocate_root(c, root_tracker
  ).si_then([c, FNAME](auto ret) {
    c.t.get_onode_tree_stats().extents_num_delta++;
    INFOT("allocated root {}", c.t, ret->get_name());
  });
}

// 通过本事务的 Super 找到根，允许集合对应的树尚不存在。
eagain_ifuture<Ref<Node>> Node::load_root(context_t c, RootNodeTracker& root_tracker)
{
  LOG_PREFIX(OTree::Node::load_root);
  // 向节点管理器请求与跟踪器关联的根元数据。
  return c.nm.get_super(c.t, root_tracker
  ).handle_error_interruptible(
    // 冲突向上传递，由调用路径决定如何收尾，读取元数据的输入输出错误触发断言。
    eagain_iertr::pass_further{},
    crimson::ct_error::input_output_error::assert_failure(
        "{} EIO during get_super()", FNAME)
  ).si_then([c, &root_tracker, FNAME](auto&& _super)
              -> eagain_ifuture<Ref<Node>> {
    // A continuation, not a coroutine: si_then() checks for interruption
    // first, so a null super from an injected eagain does not reach here.
    // 正常延续收到空 Super 时返回空根，交由上层决定是否建树。
    if (!_super) {
      TRACET("the tree does not exist", c.t);
      return eagain_iertr::make_ready_future<Ref<Node>>();
    }
    // 已存在的树必须有有效根逻辑地址。
    auto root_addr = _super->get_root_laddr();
    assert(root_addr != L_ADDR_NULL);
    TRACET("loading root_addr={} ...", c.t, root_addr);
    // 根独占一层，读取时要求节点头带层尾标志。
    return Node::load(c, root_addr, true
    ).si_then([c, _super = std::move(_super),
                 &root_tracker, FNAME](auto root) mutable {
      TRACET("loaded {}", c.t, root->get_name());
      // 根必须采用完整的 N0 布局，载入已有根只登记引用。
      assert(root->impl->field_type() == field_type_t::N0);
      root->as_root(std::move(_super));
      std::ignore = c; // as only used in an assert
      std::ignore = root_tracker;
      // 事务跟踪器应立即能按当前事务找回同一根对象。
      assert(root == root_tracker.get_root(c.t));
      return seastar::make_ready_future<Ref<Node>>(root);
    });
  });
}

// 创建或更换根时同时维护事务根地址、内存跟踪和树深。
void Node::make_root(context_t c, Super::URef&& _super)
{
  // 先写入新逻辑地址，挂接时会对照它校验节点。
  _super->write_root_laddr(c, impl->laddr());
  as_root(std::move(_super));
  // 层号从零开始，树深按包含叶层的层数计。
  c.t.get_onode_tree_stats().depth = static_cast<uint64_t>(level()) + 1;
}

// 将地址已匹配的独立节点挂入当前事务的根跟踪器。
void Node::as_root(Super::URef&& _super)
{
  assert(!is_tracked());
  assert(_super->get_root_laddr() == impl->laddr());
  assert(impl->is_level_tail());
  // 根独占 Super，Super 反向登记根对象。
  super = std::move(_super);
  super->do_track_root(*this);
  assert(is_root());
}

// 升降树高前注销旧根，并把 Super 所有权交给换根流程。
Super::URef Node::deref_super()
{
  assert(is_root());
  assert(super->get_root_laddr() == impl->laddr());
  assert(impl->is_level_tail());
  // 注销时仍需原根引用关系，随后才能移出 Super。
  super->do_untrack_root(*this);
  auto ret = std::move(super);
  assert(!is_tracked());
  return ret;
}

// 满根分裂前先增高一层，使原根可以走普通子节点分裂流程。
eagain_ifuture<> Node::upgrade_root(context_t c, laddr_hint_t hint)
{
  LOG_PREFIX(OTree::Node::upgrade_root);
  assert(impl->field_type() == field_type_t::N0);
  // 旧根先退出跟踪，分配期间由新根创建流程持有 Super。
  auto super_to_move = deref_super();
  // 新根以旧根层号和地址初始化唯一的尾子项。
  return InternalNode::allocate_root(
      c, hint, impl->level(), impl->laddr(), std::move(super_to_move)
  ).si_then([this, c, FNAME](auto new_root) {
    // 此时旧根仍覆盖整层，用无键的末尾位置登记。
    as_child(search_position_t::end(), new_root);
    INFOT("upgraded from {} to {}",
          c.t, get_name(), new_root->get_name());
  });
}

// 把子节点的位置和向上引用同时切换到新的父槽位。
template <bool VALIDATE>
void Node::as_child(const search_position_t& pos, Ref<InternalNode> parent_node)
{
  assert(!is_tracked() || !is_root());
#ifndef NDEBUG
  // Although I might have an outdated _parent_info during fixing,
  // I must be already untracked.
  if (_parent_info.has_value()) {
    assert(!_parent_info->ptr->check_is_tracking(*this));
  }
#endif
  // 原反向表项必须已摘除，才可覆盖旧的父信息。
  _parent_info = parent_info_t{pos, parent_node};
  // 修索引期间可暂缓核对分隔键，仍须登记位置以跟随分裂。
  parent_info().ptr->do_track_child<VALIDATE>(*this);
  assert(!is_root());
}
template void Node::as_child<true>(const search_position_t&, Ref<InternalNode>);
template void Node::as_child<false>(const search_position_t&, Ref<InternalNode>);

// 解除父子双向关系并把父引用交给继续修改父节点的调用者。
Ref<InternalNode> Node::deref_parent()
{
  assert(!is_root());
  // 保留父节点，避免清除本节点的父信息时父节点被析构。
  auto parent_ref = std::move(parent_info().ptr);
  // 注销需要旧槽位，因此必须先注销再清空父信息。
  parent_ref->do_untrack_child(*this);
  _parent_info.reset();
  assert(!is_tracked());
  return parent_ref;
}

// 将分裂后的左右节点一起交给父节点更新路由。
eagain_ifuture<> Node::apply_split_to_parent(
    context_t c,
    Ref<Node>&& this_ref,
    Ref<Node>&& split_right,
    bool update_right_index)
{
  assert(!is_root());
  assert(this == this_ref.get());
  // TODO(cross-node string dedup)
  // 右侧若继承了已过期的上界，父层插入左索引后还要修正它。
  return parent_info().ptr->apply_child_split(
      c, std::move(this_ref), std::move(split_right), update_right_index);
}

// 当前子树耗尽时，从父节点中本子树所在的位置继续向右找。
eagain_ifuture<Ref<tree_cursor_t>>
Node::get_next_cursor_from_parent(context_t c)
{
  // 层尾节点已无右侧子树，调用者须在本地处理全树末尾。
  assert(!impl->is_level_tail());
  assert(!is_root());
  return parent_info().ptr->get_next_cursor(c, parent_info().position);
}

// 删除或缩短索引后检查同父相邻节点能否合并。
template <bool FORCE_MERGE>
eagain_ifuture<>
Node::try_merge_adjacent(
    context_t c, bool update_parent_index, Ref<Node>&& this_ref)
{
  LOG_PREFIX(OTree::Node::try_merge_adjacent);
  assert(this == this_ref.get());
  impl->validate_non_empty();
  assert(!is_root());
  // 强制模式仅绕过欠满判断，仍受实际容量限制。
  if constexpr (!FORCE_MERGE) {
    // 常规路径在键值区占用不超过容量四分之一或只剩一个值时才寻找邻居。
    if (!impl->is_size_underflow() &&
        !impl->has_single_value()) {
      // skip merge
      // 即使跳过合并，最大键变化仍要求修正父索引。
      if (update_parent_index) {
        return fix_parent_index(c, std::move(this_ref), false);
      } else {
        // 上界未变时复核父子映射即可结束。
        parent_info().ptr->validate_child_tracked(*this);
        return eagain_iertr::now();
      }
    }
  }

  // 查找同父左右邻居，等待加载期间保留当前节点。
  return parent_info().ptr->get_child_peers(c, parent_info().position
  ).si_then([c, this_ref = std::move(this_ref), this, FNAME,
               update_parent_index] (auto lr_nodes) mutable -> eagain_ifuture<> {
    auto& [lnode, rnode] = lr_nodes;
    Ref<Node> left_for_merge;
    Ref<Node> right_for_merge;
    // 引用会被移入候选对，记住哪一项仍代表当前节点以便合并失败时修索引。
    Ref<Node>* p_this_ref;
    bool is_left = false; // read only when left_for_merge is set below
    // 父节点可能只有这一个子项，此时只能走后面的索引修复。
    if (!lnode && !rnode) {
      // XXX: this is possible before node rebalance is implemented,
      // when its parent cannot merge with its peers and has only one child
      // (this node).
      p_this_ref = &this_ref;
    // 没有左邻时当前节点充当合并目标。
    } else if (!lnode) {
      left_for_merge = std::move(this_ref);
      p_this_ref = &left_for_merge;
      right_for_merge = std::move(rnode);
      is_left = true;
    // 只有左邻时当前节点的内容将并入左邻。
    } else if (!rnode) {
      left_for_merge = std::move(lnode);
      right_for_merge = std::move(this_ref);
      p_this_ref = &right_for_merge;
      is_left = false;
    } else { // lnode && rnode
      // 两侧都有时选空闲字节更多的一侧，相等时选右邻。
      if (lnode->impl->free_size() > rnode->impl->free_size()) {
        left_for_merge = std::move(lnode);
        right_for_merge = std::move(this_ref);
        p_this_ref = &right_for_merge;
        is_left = false;
      } else { // lnode free size <= rnode free size
        left_for_merge = std::move(this_ref);
        p_this_ref = &left_for_merge;
        right_for_merge = std::move(rnode);
        is_left = true;
      }
    }

    // 只有形成有序的左右节点对才能估算合并布局。
    if (left_for_merge) {
      assert(right_for_merge);
      // 根据边界键的共享部分求合并阶段和合并后的总字节数。
      auto [merge_stage, merge_size] = left_for_merge->impl->evaluate_merge(
          *right_for_merge->impl);
      // 合并结果必须能装进单个左节点。
      if (merge_size <= left_for_merge->impl->total_size()) {
        // proceed merge
        bool update_index_after_merge;
        // 当前节点在左时，合并后的上界取自未改变的右邻。
        if (is_left) {
          update_index_after_merge = false;
        } else {
          // 当前节点在右时，其上界变化会传给合并后的节点。
          update_index_after_merge = update_parent_index;
        }
        DEBUGT("merge {} and {} at merge_stage={}, merge_size={}B, "
               "update_index={}, is_left={} ...",
               c.t, left_for_merge->get_name(), right_for_merge->get_name(),
               merge_stage, merge_size, update_index_after_merge, is_left);
        // we currently cannot generate delta depends on another extent content,
        // so use rebuild_extent() as a workaround to rebuild the node from a
        // fresh extent, thus no need to generate delta.
        // 保存重建前的逻辑地址，父槽此时仍指向它。
        auto left_addr = left_for_merge->impl->laddr();
        // 跨区间合并不能靠单节点增量重放，取得可直接写完整内容的左区间。
        return left_for_merge->rebuild_extent(c
        ).si_then([c, update_index_after_merge,
                     left_addr,
                     merge_stage = merge_stage,
                     merge_size = merge_size,
                     left_for_merge = std::move(left_for_merge),
                     right_for_merge = std::move(right_for_merge)] (auto left_mut) mutable {
          // 叶内偏移即将变化，即使留在左叶的游标也要刷新缓存。
          if (left_for_merge->impl->node_type() == node_type_t::LEAF) {
            auto& left = *static_cast<LeafNode*>(left_for_merge.get());
            left.on_layout_change();
          }
          // 把右侧内容并入左侧，取得原左侧末项位置作为迁移基准。
          search_position_t left_last_pos = left_for_merge->impl->merge(
              left_mut, *right_for_merge->impl, merge_stage, merge_size);
          // 先迁移所有活动子节点或游标，右节点才可退出跟踪。
          left_for_merge->track_merge(right_for_merge, merge_stage, left_last_pos);
	  // 两个节点合成一个，事务内节点净数减一。
	  --(c.t.get_onode_tree_stats().extents_num_delta);
          // 交给父层重定向右槽、移除旧左槽并退役右区间。
          return left_for_merge->parent_info().ptr->apply_children_merge(
              c, std::move(left_for_merge), left_addr,
              std::move(right_for_merge), update_index_after_merge);
        });
      } else {
        // size will overflow if merge
      }
    }

    // cannot merge
    // 没有邻居或合并超容时，仍需处理当前节点过期的上界。
    if (update_parent_index) {
      return fix_parent_index(c, std::move(*p_this_ref), false);
    } else {
      // 无需修键时保留现有结构，不再尝试重新分配两侧内容。
      parent_info().ptr->validate_child_tracked(*this);
      return eagain_iertr::now();
    }
    // XXX: rebalance
  });
}
template eagain_ifuture<> Node::try_merge_adjacent<true>(context_t, bool, Ref<Node>&&);
template eagain_ifuture<> Node::try_merge_adjacent<false>(context_t, bool, Ref<Node>&&);

// 删除无下级引用的非根节点，由父层负责移除子项和递归收缩。
eagain_ifuture<> Node::erase_node(context_t c, Ref<Node>&& this_ref)
{
  // To erase a node:
  // 1. I'm supposed to have already untracked any children or cursors
  // 2. unlink parent/super --ptr-> me
  // 3. unlink me --ref-> parent/super
  // 4. retire extent
  // 5. destruct node
  assert(this_ref.get() == this);
  assert(!is_tracking());
  assert(!is_root());
  // 调用方必须已收回所有其他强引用，才能移交最后一个引用。
  assert(this_ref->use_count() == 1);
  return parent_info().ptr->erase_child(c, std::move(this_ref));
}

// 请求父层用当前节点的新最大键替换旧索引。
template <bool FORCE_MERGE>
eagain_ifuture<> Node::fix_parent_index(
    context_t c, Ref<Node>&& this_ref, bool check_downgrade)
{
  assert(!is_root());
  assert(this == this_ref.get());
  // 同时传递是否需检查降根，供合并后子项数减少的路径使用。
  return parent_info().ptr->fix_index<FORCE_MERGE>(
      c, std::move(this_ref), check_downgrade);
}
template eagain_ifuture<> Node::fix_parent_index<true>(context_t, Ref<Node>&&, bool);
template eagain_ifuture<> Node::fix_parent_index<false>(context_t, Ref<Node>&&, bool);

// 按逻辑地址读取节点，先核对头部和长度再选择布局实现。
eagain_ifuture<Ref<Node>> Node::load(
    context_t c, laddr_t addr, bool expect_is_level_tail)
{
  LOG_PREFIX(OTree::Node::load);
  // 在当前事务可见的区间上读取，尚不建立父子关系。
  return c.nm.read_extent(c.t, addr
  ).handle_error_interruptible(
    // 只向上传递可重试的冲突，其他读取错误记录后终止。
    eagain_iertr::pass_further{},
    crimson::ct_error::all_same_way(
      [FNAME, c, addr, expect_is_level_tail](const auto &e) {
      ERRORT("{} -- addr={}, is_level_tail={}",
        c.t, e, addr, expect_is_level_tail);
      ceph_abort();
      return eagain_iertr::make_ready_future<NodeExtentRef>();
    })
  ).si_then([FNAME, c, addr, expect_is_level_tail](auto extent)
	      -> eagain_ifuture<Ref<Node>> {
    assert(extent);
    // 从区间头提取字段布局，未知编码无法安全解释槽位。
    auto header = extent->get_header();
    auto field_type = header.get_field_type();
    if (unlikely(!field_type)) {
      ERRORT("load addr={}, is_level_tail={} error, "
             "got invalid header -- {}",
             c.t, addr, expect_is_level_tail, fmt::ptr(extent));
      ceph_abort_msg("fatal error");
    }
    // 层尾标志必须符合父槽或根入口对该节点的预期。
    if (unlikely(header.get_is_level_tail() != expect_is_level_tail)) {
      ERRORT("load addr={}, is_level_tail={} error, "
             "is_level_tail mismatch -- {}",
             c.t, addr, expect_is_level_tail, fmt::ptr(extent));
      ceph_abort_msg("fatal error");
    }

    auto node_type = header.get_node_type();
    // 叶和内部节点可配置不同的字节长度，需分别验证。
    if (node_type == node_type_t::LEAF) {
      if (unlikely(extent->get_length() != c.vb.get_leaf_node_size())) {
        ERRORT("load addr={}, is_level_tail={} error, "
               "leaf length mismatch -- {}",
               c.t, addr, expect_is_level_tail, fmt::ptr(extent));
        ceph_abort_msg("fatal error");
      }
      // 按字段类型装载叶布局，基类接管实现的所有权。
      auto impl = LeafNodeImpl::load(extent, *field_type);
      auto *derived_ptr = impl.get();
      return eagain_iertr::make_ready_future<Ref<Node>>(
	new LeafNode(derived_ptr, std::move(impl)));
    } else if (node_type == node_type_t::INTERNAL) {
      // 内部节点按其独立配置检查区间长度。
      if (unlikely(extent->get_length() != c.vb.get_internal_node_size())) {
        ERRORT("load addr={}, is_level_tail={} error, "
               "internal length mismatch -- {}",
               c.t, addr, expect_is_level_tail, fmt::ptr(extent));
        ceph_abort_msg("fatal error");
      }
      // 建立解释子逻辑地址的内部节点实现。
      auto impl = InternalNodeImpl::load(extent, *field_type);
      auto *derived_ptr = impl.get();
      return eagain_iertr::make_ready_future<Ref<Node>>(
	new InternalNode(derived_ptr, std::move(impl)));
    } else {
      // 未知节点种类没有可用的路由或值布局。
      ceph_abort_msg("impossible path");
    }
  });
}

// 合并前让左节点使用新鲜区间，地址变化留给父层统一修正。
eagain_ifuture<NodeExtentMutable> Node::rebuild_extent(context_t c)
{
  LOG_PREFIX(OTree::Node::rebuild_extent);
  DEBUGT("{} ...", c.t, get_name());
  assert(!is_root());
  // assume I'm already ref counted by caller

  // note: laddr can be changed after rebuild, but we don't fix the parent
  // mapping as it is part of the merge process.
  // 已是新鲜区间时可直接复用，否则复制内容并退役原区间。
  return impl->rebuild_extent(c);
}

// 上下两侧的跟踪关系都解除后，才能退役节点持有的区间。
eagain_ifuture<> Node::retire(context_t c, Ref<Node>&& this_ref)
{
  LOG_PREFIX(OTree::Node::retire);
  DEBUGT("{} ...", c.t, get_name());
  assert(this_ref.get() == this);
  assert(!is_tracking());
  assert(!is_tracked());
  // 最后一个强引用随异步退役请求保留至延续结束。
  assert(this_ref->use_count() == 1);

  // 此处只完成事务内移除，物理空间的释放记账还要等提交。
  return impl->retire_extent(c
  ).si_then([this_ref = std::move(this_ref)]{ /* deallocate node */});
}

// 将最右侧幸存节点改成层尾，内部节点还需调整末子项的登记位置。
void Node::make_tail(context_t c)
{
  LOG_PREFIX(OTree::Node::make_tail);
  assert(!impl->is_level_tail());
  assert(!impl->is_keys_empty());
  DEBUGT("{} ...", c.t, get_name());
  // 修改尾标志前准备可写区间及所需的增量记录。
  impl->prepare_mutate(c);
  // 布局转换返回原末槽位置，供内部节点迁移无键尾指针。
  auto tail_pos = impl->make_tail();
  // 叶的末键仍是普通记录，无需改成无键子项。
  if (impl->node_type() == node_type_t::INTERNAL) {
    auto& node = *static_cast<InternalNode*>(this);
    node.track_make_tail(tail_pos);
  }
}

/*
 * InternalNode
 */

// 基类持有实现，内部节点保留对同一实现的专用访问指针。
InternalNode::InternalNode(InternalNodeImpl* impl, NodeImplURef&& impl_ref)
  : Node(std::move(impl_ref)), impl{impl} {}

// 从已遍历完的子树向右找下一棵子树，再下降到其最小键。
eagain_ifuture<Ref<tree_cursor_t>>
InternalNode::get_next_cursor(context_t c, const search_position_t& pos)
{
  impl->validate_non_empty();
  // 此分支要求本节点是层尾，而上溯函数要求非层尾，正常遍历应在最右叶结束。
  if (pos.is_end()) {
    assert(impl->is_level_tail());
    return get_next_cursor_from_parent(c);
  }

  // 在位置副本上前进，避免改动子节点保存的父槽位。
  search_position_t next_pos = pos;
  const laddr_packed_t* p_child_addr = nullptr;
  // 尝试取得紧邻的有键子项。
  impl->get_next_slot(next_pos, nullptr, &p_child_addr);
  // 非层尾节点用尽本地槽位后，下一棵子树归上层其他分支。
  if (next_pos.is_end() && !impl->is_level_tail()) {
    return get_next_cursor_from_parent(c);
  } else {
    // 层尾的最后一个有键槽之后还有一个无键子指针。
    if (next_pos.is_end()) {
      p_child_addr = impl->get_tail_value();
    }
    assert(p_child_addr);
    // 复用或载入该子节点，再沿最左路径返回后继。
    return get_or_track_child(c, next_pos, p_child_addr->value
    ).si_then([c](auto child) {
      return child->lookup_smallest(c);
    });
  }
}

// 子节点分裂后让右半接管原槽，再补入左半的精确上界。
eagain_ifuture<> InternalNode::apply_child_split(
    context_t c, Ref<Node>&& left_child, Ref<Node>&& right_child,
    bool update_right_index)
{
  LOG_PREFIX(OTree::InternalNode::apply_child_split);
  // 这里引用旧父槽位置，后续替换跟踪关系会清除左子的父信息。
  auto& left_pos = left_child->parent_info().position;

#ifndef NDEBUG
  assert(left_child->parent_info().ptr.get() == this);
  assert(!left_child->impl->is_level_tail());
  if (left_pos.is_end()) {
    assert(impl->is_level_tail());
    assert(right_child->impl->is_level_tail());
    assert(!update_right_index);
  }

  // right_child has not assigned parent yet
  assert(!right_child->is_tracked());
#endif

  // 改写子地址前先取得本事务可写的父布局。
  impl->prepare_mutate(c);

  DEBUGT("apply {}'s child {} to split to {}, update_index={} ...",
         c.t, get_name(), left_child->get_name(),
         right_child->get_name(), update_right_index);

  // update layout from left_pos => left_child_addr to right_child_addr
  // 原槽的上界通常仍覆盖右半，无键尾槽也由右半继承。
  auto left_child_addr = left_child->impl->laddr();
  auto right_child_addr = right_child->impl->laddr();
  // 用旧左地址核对被替换的映射，写入右节点逻辑地址。
  impl->replace_child_addr(left_pos, right_child_addr, left_child_addr);

  // update track from left_pos => left_child to right_child
  // 让内存跟踪表同步换成右子，必要时暂缓验证其上界。
  replace_track(right_child, left_child, update_right_index);

  // 左半最大键成为新增的分隔键。
  auto left_key = *left_child->impl->get_pivot_index();
  Ref<Node> this_ref = this;
  // 父节点也可能装不下新索引，插入时一并处理分裂。
  return insert_or_split(
      c, left_pos, left_key, left_child,
      // 传入上界待修的右子，便于移动槽位时保留它的跟踪关系。
      (update_right_index ? right_child : nullptr)
  ).si_then([this, c,
             this_ref = std::move(this_ref)] (auto split_right) mutable {
    // 父节点再分裂时先向上安装新结构，此时右子旧键尚未改写。
    if (split_right) {
      // even if update_right_index could be true,
      // we haven't fixed the right_child index of this node yet,
      // so my parent index should be correct now.
      return apply_split_to_parent(
          c, std::move(this_ref), std::move(split_right), false);
    } else {
      // 本层容纳了新增索引，无需向上增加子项。
      return eagain_iertr::now();
    }
  }).si_then([c, update_right_index,
                right_child = std::move(right_child)] () mutable {
    // 等所有分裂结束后按右子最新的父位置修键。
    if (update_right_index) {
      // XXX: might not need to call validate_tracked_children() in fix_index()
      return right_child->fix_parent_index(c, std::move(right_child), false);
    } else {
      // there is no need to call try_merge_adjacent() because
      // the filled size of the inserted node or the split right node
      // won't be reduced if update_right_index is false.
      // 上界沿用成功，父层无需再因换键而检查欠满。
      return eagain_iertr::now();
    }
  });
}

// 移除整棵空子树，必要时把前驱提升为层尾并递归压缩父层。
eagain_ifuture<> InternalNode::erase_child(context_t c, Ref<Node>&& child_ref)
{
  LOG_PREFIX(OTree::InternalNode::erase_child);
  // this is a special version of recursive merge
  impl->validate_non_empty();
  assert(child_ref->use_count() == 1);
  // 删除前核对父槽、子地址和反向登记仍一致。
  validate_child_tracked(*child_ref);

  // fix the child's previous node as the new tail,
  // and trigger prv_child_ref->try_merge_adjacent() at the end
  // 仅删除无键尾子且还有有键子项时，才存在可接替的前驱。
  bool fix_tail = (child_ref->parent_info().position.is_end() &&
                   !impl->is_keys_empty());
  return eagain_iertr::now().si_then([c, this, fix_tail] {
    // 先加载前驱，避免改写父槽之后丢失其原位置。
    if (fix_tail) {
      search_position_t new_tail_pos;
      const laddr_packed_t* new_tail_p_addr = nullptr;
      // 最大有键槽紧邻无键尾槽。
      impl->get_largest_slot(&new_tail_pos, nullptr, &new_tail_p_addr);
      // 持有前驱直到尾标志和父映射调整结束。
      return get_or_track_child(c, new_tail_pos, new_tail_p_addr->value);
    } else {
      // 普通子项或唯一尾子被删时，没有待转换的同父前驱。
      return eagain_iertr::make_ready_future<Ref<Node>>();
    }
  }).si_then([c, this, child_ref = std::move(child_ref), FNAME]
               (auto&& new_tail_child) mutable {
    // 按值保存旧位置，解除父关系后仍要用它删除布局项。
    auto child_pos = child_ref->parent_info().position;
    if (new_tail_child) {
      DEBUGT("erase {}'s child {} at pos({}), "
             "and fix new child tail {} at pos({}) ...",
             c.t, get_name(), child_ref->get_name(), child_pos,
             new_tail_child->get_name(), new_tail_child->parent_info().position);
      assert(!new_tail_child->impl->is_level_tail());
      // 先让接替者的布局具备层尾语义。
      new_tail_child->make_tail(c);
      assert(new_tail_child->impl->is_level_tail());
      // 叶只变尾标志，占用不变，无需留到最后检查合并。
      if (new_tail_child->impl->node_type() == node_type_t::LEAF) {
        // no need to proceed merge because the filled size is not changed
        new_tail_child.reset();
      }
    } else {
      DEBUGT("erase {}'s child {} at pos({}) ...",
             c.t, get_name(), child_ref->get_name(), child_pos);
    }

    // 从父表摘除被删子节点，同时保留当前父节点。
    Ref<Node> this_ref = child_ref->deref_parent();
    assert(this_ref == this);
    // 子区间退役成功后再收缩父布局，冲突会中断后续修改。
    return child_ref->retire(c, std::move(child_ref)
    ).si_then([c, this, child_pos, FNAME,
                 this_ref = std::move(this_ref)] () mutable {
      // 父布局尚未删槽，若原本只有一个子地址就可直接删除整层中的这个节点。
      if (impl->has_single_value()) {
        // fast path without mutating the extent
        DEBUGT("{} has one value left, erase ...", c.t, get_name());
#ifndef NDEBUG
        if (impl->is_level_tail()) {
          assert(child_pos.is_end());
        } else {
          assert(child_pos == search_position_t::begin());
        }
#endif

        // 内部根只剩一个孩子时本应已降根，不能在此删成空内部根。
        if (is_root()) {
          // Note: if merge/split works as expected, we should never encounter the
          // situation when the internal root has <=1 children:
          //
          // A newly created internal root (see Node::upgrade_root()) will have 2
          // children after split is finished.
          //
          // When merge happens, children will try to merge each other, and if the
          // root detects there is only one child left, the root will be
          // down-graded to the only child.
          //
          // In order to preserve the invariant, we need to make sure the new
          // internal root also has at least 2 children.
          ceph_abort_msg("trying to erase the last item from the internal root node");
        }

        // track erase
        assert(tracked_child_nodes.empty());

        // no child should be referencing this node now, this_ref is the last one.
        assert(this_ref->use_count() == 1);
        // 无存活子项时向上递归删除，省去即将退役的区间上的删槽操作。
        return Node::erase_node(c, std::move(this_ref));
      }

      // 父节点仍有其他子项，须实际改写布局。
      impl->prepare_mutate(c);
      // 删除阶段决定哪些下标前移，第二个返回值的含义取决于是否删尾。
      auto [erase_stage, next_or_last_pos] = impl->erase(child_pos);
      // 删除尾指针时把原末项的跟踪位置换成末尾哨兵。
      if (child_pos.is_end()) {
        // next_or_last_pos as last_pos
        track_make_tail(next_or_last_pos);
      } else {
        // next_or_last_pos as next_pos
        // 普通槽删除仅影响同一阶段范围内的后续子项。
        track_erase(child_pos, erase_stage);
      }
      // 位置调整完再统一核对存活子项。
      validate_tracked_children();

      // 根失去一个子项后可能只剩尾子，可直接降低树高。
      if (is_root()) {
        return try_downgrade_root(c, std::move(this_ref));
      } else {
        bool update_parent_index;
        // 层尾在上级没有对应的分隔键。
        if (impl->is_level_tail()) {
          update_parent_index = false;
        } else {
          // next_or_last_pos as next_pos
          // 非层尾删除末键才会改变上级记录的最大键。
          next_or_last_pos.is_end() ? update_parent_index = true
                                    : update_parent_index = false;
        }
        // 非根检查能否与同父邻居合并，并传递修键要求。
        return try_merge_adjacent(c, update_parent_index, std::move(this_ref));
      }
    }).si_then([c, new_tail_child = std::move(new_tail_child)] () mutable {
      // finally, check if the new tail child needs to merge
      // 父层调整可能已把新尾子升为根，此时不能再找兄弟。
      if (new_tail_child && !new_tail_child->is_root()) {
        assert(new_tail_child->impl->is_level_tail());
        // 新尾内部节点去掉了末键，需检查空间占用，但没有父键要改。
        return new_tail_child->try_merge_adjacent(
            c, false, std::move(new_tail_child));
      } else {
        return eagain_iertr::now();
      }
    });
  });
}

// 以删旧键再插新键的方式修复父索引，允许变长键引起分裂或收缩。
template <bool FORCE_MERGE>
eagain_ifuture<> InternalNode::fix_index(
    context_t c, Ref<Node>&& child, bool check_downgrade)
{
  LOG_PREFIX(OTree::InternalNode::fix_index);
  impl->validate_non_empty();

  // 只允许分隔键过期，子逻辑地址及跟踪关系仍须正确。
  validate_child_inconsistent(*child);
  // 此处绑定父信息内的位置引用，下一步解除关系会重置该可选对象。
  auto& child_pos = child->parent_info().position;
  // 摘下待修子节点，其他子项仍可独立校验。
  Ref<Node> this_ref = child->deref_parent();
  assert(this_ref == this);
  validate_tracked_children();

  // 删除旧索引前准备可写副本。
  impl->prepare_mutate(c);

  // 新索引必须精确取自子节点当前的最大键。
  key_view_t new_key = *child->impl->get_pivot_index();
  DEBUGT("fix {}'s index of child {} at pos({}), new_key={} ...",
         c.t, get_name(), child->get_name(), child_pos, new_key);

  // erase the incorrect item
  // 按旧位置删除索引并取得重插位置，此处依赖先前借用的位置仍然有效。
  auto [erase_stage, next_pos] = impl->erase(child_pos);
  // 先让现存子项填补空位，再按新键布局重新插入。
  track_erase(child_pos, erase_stage);
  validate_tracked_children();

  // find out whether there is a need to fix parent index recursively
  bool update_parent_index;
  // 层尾只向上提供无键地址，不传播最大键变化。
  if (impl->is_level_tail()) {
    update_parent_index = false;
  } else {
    // 非层尾若被替换的是末键，上一层的分隔键也会过期。
    next_pos.is_end() ? update_parent_index = true
                      : update_parent_index = false;
  }

  // 新键编码长度可能增加，重插复用普通插入和分裂逻辑。
  return insert_or_split(c, next_pos, new_key, child
  ).si_then([this, c, update_parent_index, check_downgrade,
               this_ref = std::move(this_ref)] (auto split_right) mutable {
    // 分裂后上级原槽归右半，修键责任随右半向上传递。
    if (split_right) {
      // after split, the parent index to the split_right will be incorrect
      // if update_parent_index is true.
      return apply_split_to_parent(
          c, std::move(this_ref), std::move(split_right), update_parent_index);
    } else {
      // no split path
      // 未分裂的根无需向上传播，是否降根取决于此前是否减少子项。
      if (is_root()) {
        if (check_downgrade) {
          // 合并后换键还需检查根是否只剩尾子。
          return try_downgrade_root(c, std::move(this_ref));
        } else {
          // no need to call try_downgrade_root() because the number of keys
          // has not changed, and I must have at least 2 keys.
          assert(!impl->is_keys_empty());
          // 单纯换键未减少子项数，根结构已稳定。
          return eagain_iertr::now();
        }
      } else {
        // for non-root, maybe need merge adjacent or fix parent,
        // because the filled node size may be reduced.
        // 新键更短可能造成欠满，非根仍要经过合并判断。
        return try_merge_adjacent<FORCE_MERGE>(
            c, update_parent_index, std::move(this_ref));
      }
    }
  });
}

// 把父层的两个相邻映射折叠为指向合并后左节点的一项。
template <bool FORCE_MERGE>
eagain_ifuture<> InternalNode::apply_children_merge(
    context_t c, Ref<Node>&& left_child, laddr_t origin_left_addr,
    Ref<Node>&& right_child, bool update_index)
{
  LOG_PREFIX(OTree::InternalNode::apply_children_merge);
  // 复制左槽位置供摘除后使用，左地址则取重建后的当前值。
  auto left_pos = left_child->parent_info().position;
  auto left_addr = left_child->impl->laddr();
  // 右槽提供合并后的上界或尾位置，原地址用于核对替换目标。
  auto& right_pos = right_child->parent_info().position;
  auto right_addr = right_child->impl->laddr();
  DEBUGT("apply {}'s child {} (was {}) at pos({}), "
         "to merge with {} at pos({}), update_index={} ...",
         c.t, get_name(), left_child->get_name(), origin_left_addr, left_pos,
         right_child->get_name(), right_pos, update_index);

#ifndef NDEBUG
  assert(left_child->parent_info().ptr == this);
  assert(!left_pos.is_end());
  const laddr_packed_t* p_value_left;
  impl->get_slot(left_pos, nullptr, &p_value_left);
  assert(p_value_left->value == origin_left_addr);

  assert(right_child->use_count() == 1);
  assert(right_child->parent_info().ptr == this);
  const laddr_packed_t* p_value_right;
  if (right_pos.is_end()) {
    assert(right_child->impl->is_level_tail());
    assert(left_child->impl->is_level_tail());
    assert(impl->is_level_tail());
    assert(!update_index);
    p_value_right = impl->get_tail_value();
  } else {
    assert(!right_child->impl->is_level_tail());
    assert(!left_child->impl->is_level_tail());
    impl->get_slot(right_pos, nullptr, &p_value_right);
  }
  assert(p_value_right->value == right_addr);
#endif

  // XXX: we may jump to try_downgrade_root() without mutating this node.

  // update layout from right_pos => right_addr to left_addr
  // 先改写右槽，保留合并后仍适用的路由边界。
  impl->prepare_mutate(c);
  // 右槽现在指向承载两边内容的左区间。
  impl->replace_child_addr(right_pos, left_addr, right_addr);

  // update track from right_pos => right_child to left_child
  // 左节点必须先退出旧槽，才能接管右槽。
  left_child->deref_parent();
  // 右节点随替换解除父关系，左节点继续受跟踪。
  replace_track(left_child, right_child, update_index);

  // erase left_pos from layout
  // 删除冗余左槽，让合并项回移到删除后的后继位置。
  auto [erase_stage, next_pos] = impl->erase(left_pos);
  // 上界可能尚未修正，移动时暂缓完整校验。
  track_erase<false>(left_pos, erase_stage);
  assert(next_pos == left_child->parent_info().position);

  // All good to retire the right_child.
  // I'm already ref-counted by left_child.
  // 右节点已无下级引用或父登记，等待其区间退役。
  return right_child->retire(c, std::move(right_child)
  ).si_then([c, this, update_index,
               left_child = std::move(left_child)] () mutable {
    // 右侧原上界过期时，由修键路径一并检查降根或继续合并。
    if (update_index) {
      // I'm all good but:
      // - my number of keys is reduced by 1
      // - my size may underflow, but try_merge_adjacent() is already part of fix_index()
      return left_child->fix_parent_index<FORCE_MERGE>(c, std::move(left_child), true);
    } else {
      validate_tracked_children();
      // 单独保留父引用，释放局部子引用以免妨碍后续结构收缩。
      Ref<Node> this_ref = this;
      left_child.reset();
      // I'm all good but:
      // - my number of keys is reduced by 1
      // - my size may underflow
      // 根少一个子项后检查能否由唯一子项接替。
      if (is_root()) {
        return try_downgrade_root(c, std::move(this_ref));
      } else {
        // 非根上界没变，仍可能因少了一个分隔键而欠满。
        return try_merge_adjacent<FORCE_MERGE>(
            c, false, std::move(this_ref));
      }
    }
  });
}
template eagain_ifuture<> InternalNode::apply_children_merge<true>(
    context_t, Ref<Node>&&, laddr_t, Ref<Node>&&, bool);
template eagain_ifuture<> InternalNode::apply_children_merge<false>(
    context_t, Ref<Node>&&, laddr_t, Ref<Node>&&, bool);

// 查找同一个父节点内的直接左右邻居，缺失的一侧返回空引用。
eagain_ifuture<std::pair<Ref<Node>, Ref<Node>>> InternalNode::get_child_peers(
    context_t c, const search_position_t& pos)
{
  // assume I'm already ref counted by caller
  // 分别保存两侧位置和地址指针，空指针表示该侧不存在。
  search_position_t prev_pos;
  const laddr_packed_t* prev_p_child_addr = nullptr;
  search_position_t next_pos;
  const laddr_packed_t* next_p_child_addr = nullptr;

  // 无键尾子已在最右边，只可能有左邻。
  if (pos.is_end()) {
    assert(impl->is_level_tail());
    // 有普通键时最大槽对应尾子的前驱，否则本层父项下仅有尾子。
    if (!impl->is_keys_empty()) {
      // got previous child only
      impl->get_largest_slot(&prev_pos, nullptr, &prev_p_child_addr);
      assert(prev_pos < pos);
      assert(prev_p_child_addr != nullptr);
    } else {
      // no keys, so no peer children
    }
  } else { // !pos.is_end()
    // 首槽没有同父前驱，其余槽位可向左退一步。
    if (pos != search_position_t::begin()) {
      // got previous child
      prev_pos = pos;
      // 在副本上取得前驱位置及其逻辑地址。
      impl->get_prev_slot(prev_pos, nullptr, &prev_p_child_addr);
      assert(prev_pos < pos);
      assert(prev_p_child_addr != nullptr);
    } else {
      // is already the first child, so no previous child
    }

    next_pos = pos;
    // 向右推进一个槽，可能越过最后一个有键项。
    impl->get_next_slot(next_pos, nullptr, &next_p_child_addr);
    if (next_pos.is_end()) {
      // 仅层尾允许从末尾哨兵解出额外的子地址。
      if (impl->is_level_tail()) {
        // the next child is the tail
        next_p_child_addr = impl->get_tail_value();
        assert(pos < next_pos);
        assert(next_p_child_addr != nullptr);
      } else {
        // next child doesn't exist
        // 非层尾越界表示没有同父右邻，不跨父层搜索。
        assert(next_p_child_addr == nullptr);
      }
    } else {
      // got the next child
      assert(pos < next_pos);
      assert(next_p_child_addr != nullptr);
    }
  }

  // 先取得左邻，再携带其引用等待右邻，任一步冲突均向上传递。
  return eagain_iertr::now().si_then([this, c, prev_pos, prev_p_child_addr] {
    if (prev_p_child_addr != nullptr) {
      // 已跟踪的左邻可直接复用，否则读入对应区间。
      return get_or_track_child(c, prev_pos, prev_p_child_addr->value);
    } else {
      return eagain_iertr::make_ready_future<Ref<Node>>();
    }
  }).si_then([this, c, next_pos, next_p_child_addr] (Ref<Node> lnode) {
    // 右地址存在时才发起第二次加载。
    if (next_p_child_addr != nullptr) {
      return get_or_track_child(c, next_pos, next_p_child_addr->value
      ).si_then([lnode] (Ref<Node> rnode) {
        // 按键序返回相邻节点，供调用者比较可用空间。
        return seastar::make_ready_future<std::pair<Ref<Node>, Ref<Node>>>(
            lnode, rnode);
      });
    } else {
      // 保留左侧结果并明确表示右侧缺失。
      return eagain_iertr::make_ready_future<std::pair<Ref<Node>, Ref<Node>>>(
          lnode, nullptr);
    }
  });
}

// 为旧根增加一个只有尾地址的新内部根，随后由分裂补齐分隔键。
eagain_ifuture<Ref<InternalNode>> InternalNode::allocate_root(
    context_t c, laddr_hint_t hint, level_t old_root_level,
    laddr_t old_root_addr, Super::URef&& super)
{
  // support tree height up to 256
  // 增高前防止层号超出可表示范围。
  ceph_assert(old_root_level < MAX_LEVEL);
  // 新根采用完整字段布局，层号比旧根大一且独占该层。
  return InternalNode::allocate(c, hint, field_type_t::N0, true, old_root_level + 1
  ).si_then([c, old_root_addr,
               super = std::move(super)](auto fresh_node) mutable {
    auto root = fresh_node.node;
    assert(root->impl->is_keys_empty());
    // 新鲜区间尚无普通键，直接定位其尾地址存储位置。
    auto p_value = root->impl->get_tail_value();
    // 将旧根逻辑地址写入新根的唯一子项。
    fresh_node.mut.copy_in_absolute(
        const_cast<laddr_packed_t*>(p_value), old_root_addr);
    // 核对 Super 仍指向旧根后再切换根地址。
    root->make_root_from(c, std::move(super), old_root_addr);
    // 额外根节点单独计数，不与分裂出的右节点混计。
    ++(c.t.get_onode_tree_stats().extents_num_delta);
    return root;
  });
}

// 沿每层首槽递归寻找最小实键。
eagain_ifuture<Ref<tree_cursor_t>>
InternalNode::lookup_smallest(context_t c)
{
  impl->validate_non_empty();
  auto position = search_position_t::begin();
  const laddr_packed_t* p_child_addr;
  // 首槽给出最左子树的逻辑地址。
  impl->get_slot(position, nullptr, &p_child_addr);
  // 取得子节点后把查找继续交给其具体类型。
  return get_or_track_child(c, position, p_child_addr->value
  ).si_then([c](auto child) {
    return child->lookup_smallest(c);
  });
}

// 从层尾内部节点沿无键尾指针寻找全树最大键。
eagain_ifuture<Ref<tree_cursor_t>>
InternalNode::lookup_largest(context_t c)
{
  // NOTE: unlike LeafNode::lookup_largest(), this only works for the tail
  // internal node to return the tail child address.
  impl->validate_non_empty();
  assert(impl->is_level_tail());
  // 最大分隔键只覆盖尾子之前的子树，必须另取尾地址。
  auto p_child_addr = impl->get_tail_value();
  // 用末尾哨兵登记尾子，继续向右下方查找。
  return get_or_track_child(c, search_position_t::end(), p_child_addr->value
  ).si_then([c](auto child) {
    return child->lookup_largest(c);
  });
}

// 按分隔键下界选择子树，并把本层匹配历史传给下一层。
eagain_ifuture<Node::search_result_t>
InternalNode::lower_bound_tracked(
    context_t c, const key_hobj_t& key, MatchHistory& history)
{
#ifdef CRIMSON_DETAILED_SAMPLING
  auto& tstats = c.t.get_onode_tree_stats();
  ++tstats.nodes_visited;
  auto cmp0 = key.ncmp_str;
  auto result = impl->lower_bound(key, history);
  tstats.string_cmp_count += key.ncmp_str - cmp0;
#else
  auto result = impl->lower_bound(key, history);
#endif
  // 内部槽值是子逻辑地址，按结果位置复用或加载对应节点。
  return get_or_track_child(c, result.position, result.p_value->value
  ).si_then([c, &key, &history](auto child) {
    // XXX(multi-type): pass result.mstat to child
    // 命中父层上界仍需下探到叶，才能返回实际值游标。
    return child->lower_bound_tracked(c, key, history);
  });
}

eagain_ifuture<> InternalNode::do_get_tree_stats(
    context_t c, tree_stats_t& stats)
{
  impl->validate_non_empty();
  auto nstats = impl->get_stats();
  stats.size_persistent_internal += nstats.size_persistent;
  stats.size_filled_internal += nstats.size_filled;
  stats.size_logical_internal += nstats.size_logical;
  stats.size_overhead_internal += nstats.size_overhead;
  stats.size_value_internal += nstats.size_value;
  stats.num_kvs_internal += nstats.num_kvs;
  stats.num_nodes_internal += 1;

  Ref<Node> this_ref = this;
  return seastar::do_with(
    search_position_t(), (const laddr_packed_t*)(nullptr),
    [this, this_ref, c, &stats](auto& pos, auto& p_child_addr) {
      pos = search_position_t::begin();
      impl->get_slot(pos, nullptr, &p_child_addr);
      return trans_intr::repeat(
        [this, this_ref, c, &stats, &pos, &p_child_addr]()
        -> eagain_ifuture<seastar::stop_iteration> {
        return get_or_track_child(c, pos, p_child_addr->value
        ).si_then([c, &stats](auto child) {
          return child->do_get_tree_stats(c, stats);
        }).si_then([this, this_ref, &pos, &p_child_addr] {
          if (pos.is_end()) {
            return seastar::stop_iteration::yes;
          } else {
            impl->get_next_slot(pos, nullptr, &p_child_addr);
            if (pos.is_end()) {
              if (impl->is_level_tail()) {
                p_child_addr = impl->get_tail_value();
                return seastar::stop_iteration::no;
              } else {
                return seastar::stop_iteration::yes;
              }
            } else {
              return seastar::stop_iteration::no;
            }
          }
        });
      });
    }
  );
}

// 合并内部节点后，把右侧仍在内存中的子节点按阶段重新挂到左侧。
void InternalNode::track_merge(
    Ref<Node> _right_node, match_stage_t stage, search_position_t& left_last_pos)
{
  assert(level() == _right_node->level());
  assert(impl->node_type() == _right_node->impl->node_type());
  auto& right_node = *static_cast<InternalNode*>(_right_node.get());
  // 右侧没有活动子节点时无需改动反向表。
  if (right_node.tracked_child_nodes.empty()) {
    return;
  }

  match_stage_t curr_stage = STAGE_BOTTOM;

  // prepare the initial left_last_pos for offset
  // 低于合并阶段的局部下标从零开始，不继承左侧末项的偏移。
  while (curr_stage < stage) {
    left_last_pos.index_by_stage(curr_stage) = 0;
    ++curr_stage;
  }
  // 在合并阶段从左侧末项之后开始安放右侧首项。
  ++left_last_pos.index_by_stage(curr_stage);

  // fix the tracked child nodes of right_node, stage by stage.
  auto& right_tracked_children = right_node.tracked_child_nodes;
  auto rit = right_tracked_children.begin();
  // 从合并阶段逐级向外，逐批处理共享相同偏移的子项。
  while (curr_stage <= STAGE_TOP) {
    auto right_pos_until = search_position_t::begin();
    right_pos_until.index_by_stage(curr_stage) = INDEX_UPPER_BOUND;
    // 当前阶段的上界将本轮待移项和更高阶段的项分开。
    auto rend = right_tracked_children.lower_bound(right_pos_until);
    // 每移走一个子项就从原表取得下一迭代位置。
    while (rit != rend) {
      auto new_pos = rit->second->parent_info().position;
      assert(new_pos == rit->first);
      assert(rit->second->parent_info().ptr == &right_node);
      // 用仍有效的各阶段偏移换算合并后的位置。
      new_pos += left_last_pos;
      auto p_child = rit->second;
      // 先移除右侧登记，再切换父引用和左侧登记。
      rit = right_tracked_children.erase(rit);
      p_child->as_child(new_pos, this);
    }
    // 下一批已跨过当前阶段的前缀，不能再叠加本阶段偏移。
    left_last_pos.index_by_stage(curr_stage) = 0;
    ++curr_stage;
  }

  // fix the end tracked child node of right_node, if exists.
  // 无键尾指针不参与普通下标运算，单独迁移。
  if (rit != right_tracked_children.end()) {
    assert(rit->first == search_position_t::end());
    assert(rit->second->parent_info().position == search_position_t::end());
    assert(right_node.impl->is_level_tail());
    assert(impl->is_level_tail());
    auto p_child = rit->second;
    // 右侧尾子在新父中仍以末尾位置登记。
    rit = right_tracked_children.erase(rit);
    p_child->as_child(search_position_t::end(), this);
  }
  // 右侧已无子项持有它，随后才能退役。
  assert(right_tracked_children.empty());

  validate_tracked_children();
}

eagain_ifuture<> InternalNode::test_clone_root(
    context_t c_other, RootNodeTracker& tracker_other) const
{
  assert(is_root());
  assert(impl->is_level_tail());
  assert(impl->field_type() == field_type_t::N0);
  Ref<const Node> this_ref = this;
  return InternalNode::allocate(
    c_other, laddr_hint_t::create_global_md_hint(),
    field_type_t::N0, true, impl->level()
  ).si_then([this, c_other, &tracker_other](auto fresh_other) {
    impl->test_copy_to(fresh_other.mut);
    auto cloned_root = fresh_other.node;
    return c_other.nm.get_super(c_other.t, tracker_other
    ).handle_error_interruptible(
      eagain_iertr::pass_further{},
      crimson::ct_error::assert_all("Invalid error during test clone")
    ).si_then([c_other, cloned_root](auto&& super_other) {
      assert(super_other);
      cloned_root->make_root_new(c_other, std::move(super_other));
      return cloned_root;
    });
  }).si_then([this_ref, this, c_other](auto cloned_root) {
    // clone tracked children
    // In some unit tests, the children are stubbed out that they
    // don't exist in NodeExtentManager, and are only tracked in memory.
    return trans_intr::do_for_each(
      tracked_child_nodes.begin(),
      tracked_child_nodes.end(),
      [this_ref, c_other, cloned_root](auto& kv) {
        assert(kv.first == kv.second->parent_info().position);
        return kv.second->test_clone_non_root(c_other, cloned_root);
      }
    );
  });
}

// 根只剩一个尾地址时让该子节点接替根。
eagain_ifuture<> InternalNode::try_downgrade_root(
    context_t c, Ref<Node>&& this_ref)
{
  LOG_PREFIX(OTree::InternalNode::try_downgrade_root);
  assert(this_ref.get() == this);
  assert(is_root());
  assert(impl->is_level_tail());
  // 还有分隔键说明至少存在两个子项，保留当前高度。
  if (!impl->is_keys_empty()) {
    // I have more than 1 values, no need to downgrade
    return eagain_iertr::now();
  }

  // proceed downgrade root to the only child
  // 无键并不意味着空树，尾地址指向唯一幸存子树。
  laddr_t child_addr = impl->get_tail_value()->value;
  // 异步载入唯一子节点时继续持有旧根。
  return get_or_track_child(c, search_position_t::end(), child_addr
  ).si_then([c, this, FNAME,
               this_ref = std::move(this_ref)] (auto child) mutable {
    INFOT("downgrade {} to new root {}",
          c.t, get_name(), child->get_name());
    // Invariant, see InternalNode::erase_child()
    // the new internal root should have at least 2 children.
    assert(child->impl->is_level_tail());
    // 若接替者仍是内部节点，必须拥有尾子之外的至少一个子项。
    if (child->impl->node_type() == node_type_t::INTERNAL) {
      ceph_assert(!child->impl->is_keys_empty());
    }

    assert(tracked_child_nodes.size() == 1);
    // 先解除父子关系，使接替者成为独立节点。
    child->deref_parent();
    // 从旧根取出 Super，转交给新根更新事务根地址。
    auto super_to_move = deref_super();
    child->make_root_from(c, std::move(super_to_move), impl->laddr());
    // 树高降低一层，同时少占用一个根区间。
    --(c.t.get_onode_tree_stats().extents_num_delta);
    // 等旧根退役后结束本次降根。
    return retire(c, std::move(this_ref));
  });
}

// 插入子索引，返回空表示本层已完成，否则返回待上报的右半节点。
eagain_ifuture<Ref<InternalNode>> InternalNode::insert_or_split(
    context_t c,
    const search_position_t& pos,
    const key_view_t& insert_key,
    Ref<Node> insert_child,
    Ref<Node> outdated_child)
{
  LOG_PREFIX(OTree::InternalNode::insert_or_split);
  // XXX: check the insert_child is unlinked from this node
#ifndef NDEBUG
  auto _insert_key = *insert_child->impl->get_pivot_index();
  assert(insert_key == _insert_key);
#endif
  // 索引值使用子节点逻辑地址，位置用副本承接阶段调整。
  auto insert_value = insert_child->impl->laddr();
  auto insert_pos = pos;
  DEBUGT("insert {} with insert_key={}, insert_child={}, insert_pos({}), "
         "outdated_child={} ...",
         c.t, get_name(), insert_key, insert_child->get_name(),
         insert_pos, (outdated_child ? "True" : "False"));
  // 按键的共享前缀估算新增字节并确定插入阶段。
  auto [insert_stage, insert_size] = impl->evaluate_insert(
      insert_key, insert_value, insert_pos);
  auto free_size = impl->free_size();
  // 空间恰好够用也能在原节点内完成。
  if (free_size >= insert_size) {
    // proceed to insert
    // 将分隔键和子地址一起写入已准备的布局。
    [[maybe_unused]] auto p_value = impl->insert(
        insert_key, insert_value, insert_pos, insert_stage, insert_size);
    // 实际占用增量必须与估算一致，返回槽值须指向目标子节点。
    assert(impl->free_size() == free_size - insert_size);
    assert(insert_pos <= pos);
    assert(p_value->value == insert_value);

    // 有待修右子时，后移过程中不能要求所有旧分隔键都已正确。
    if (outdated_child) {
      track_insert<false>(insert_pos, insert_stage, insert_child);
      // 单独核对待修子项仍保持地址正确、键过期的状态。
      validate_child_inconsistent(*outdated_child);
#ifndef NDEBUG
      do_untrack_child(*outdated_child);
      validate_tracked_children();
      do_track_child<false>(*outdated_child);
#endif
    } else {
      // 常规插入直接校验移位和新挂接的子节点。
      track_insert(insert_pos, insert_stage, insert_child);
      validate_tracked_children();
    }

    // 空右节点通知上层无需继续分裂。
    return eagain_iertr::make_ready_future<Ref<InternalNode>>(nullptr);
  }

  // proceed to split with insert
  // assume I'm already ref-counted by caller
  laddr_hint_t left_hint, right_hint;
  {
    key_view_t left_key;
    // 以当前最小键生成增高时的分配提示。
    impl->get_slot(search_position_t::begin(), &left_key, nullptr);
    left_hint = left_key.create_onode_hint();
    key_view_t right_key;
    // 以当前最大键生成右节点的分配提示。
    impl->get_largest_slot(nullptr, &right_key, nullptr);
    right_hint = right_key.create_onode_hint();
  }
  // 若本层是根，先准备好接收分裂结果的新父层。
  return (is_root() ? upgrade_root(c, left_hint) : eagain_iertr::now()
  ).si_then([this, c, right_hint] {
    // 右半与本层同高、同布局，并继承原层尾属性。
    return InternalNode::allocate(
        c, right_hint, impl->field_type(), impl->is_level_tail(), impl->level());
  }).si_then([this, insert_key, insert_child, insert_pos,
                insert_stage=insert_stage, insert_size=insert_size,
                outdated_child, c, FNAME](auto fresh_right) mutable {
    // I'm the left_node and need to split into the right_node
    auto right_node = fresh_right.node;
    DEBUGT("proceed split {} to fresh {} with insert_child={},"
           " outdated_child={} ...",
           c.t, get_name(), right_node->get_name(),
           insert_child->get_name(),
           (outdated_child ? outdated_child->get_name() : "N/A"));
    auto insert_value = insert_child->impl->laddr();
    // 一次确定分界和插入归属，返回新槽实际所在的地址字段。
    auto [split_pos, is_insert_left, p_value] = impl->split_insert(
        fresh_right.mut, *right_node->impl, insert_key, insert_value,
        insert_pos, insert_stage, insert_size);
    assert(p_value->value == insert_value);
    // 先按原分界迁移旧子节点，再处理插入造成的下标偏移。
    track_split(split_pos, right_node);

    // 待修子项可能随分裂换父，两边都须容忍其旧上界。
    if (outdated_child) {
      if (is_insert_left) {
        // 新索引落左侧时仅调整左侧受影响的跟踪项。
        track_insert<false>(insert_pos, insert_stage, insert_child);
      } else {
        // 新索引落右侧时使用右节点内的相对插入位置。
        right_node->template track_insert<false>(insert_pos, insert_stage, insert_child);
      }
#ifndef NDEBUG
      auto& _parent = outdated_child->parent_info().ptr;
      _parent->validate_child_inconsistent(*outdated_child);
      _parent->do_untrack_child(*outdated_child);
      validate_tracked_children();
      right_node->validate_tracked_children();
      _parent->do_track_child<false>(*outdated_child);
#endif
    } else {
      // 没有过期键时可在目标半边直接校验新的父子关系。
      if (is_insert_left) {
        track_insert(insert_pos, insert_stage, insert_child);
      } else {
        right_node->track_insert(insert_pos, insert_stage, insert_child);
      }
      // 检查两半的子节点是否都与分裂后的布局一致。
      validate_tracked_children();
      right_node->validate_tracked_children();
    }
    // 新增一个右区间，由调用者继续把分裂结果安装到父层。
    ++(c.t.get_onode_tree_stats().extents_num_delta);
    return right_node;
  });
}

// 按父槽复用同一事务中的活动子节点，未命中才读逻辑区间。
eagain_ifuture<Ref<Node>> InternalNode::get_or_track_child(
    context_t c, const search_position_t& position, laddr_t child_addr)
{
  LOG_PREFIX(OTree::InternalNode::get_or_track_child);
  // 跨越异步读取保留父对象，直至最终核对完成。
  Ref<Node> this_ref = this;
  return [this, position, child_addr, c, FNAME] {
    auto found = tracked_child_nodes.find(position);
    // 表中只存借用指针，命中后转成强引用交给调用者。
    if (found != tracked_child_nodes.end()) {
      TRACET("loaded child tracked {} at pos({}) addr={}",
              c.t, found->second->get_name(), position, child_addr);
      return eagain_iertr::make_ready_future<Ref<Node>>(found->second);
    }
    // the child is not loaded yet
    TRACET("loading child at pos({}) addr={} ...",
           c.t, position, child_addr);
    // 只有无键尾槽指向下一层的层尾节点。
    bool level_tail = position.is_end();
    // 加载时把尾标志预期传下去核验节点头。
    return Node::load(c, child_addr, level_tail
    ).si_then([this, position, c, FNAME] (auto child) {
      TRACET("loaded child untracked {}",
             c.t, child->get_name());
      // 父子层号必须恰差一层，否则终止以免按错误高度遍历。
      if (child->level() + 1 != level()) {
        ERRORT("loaded child {} error from parent {} at pos({}), level mismatch",
               c.t, child->get_name(), get_name(), position);
        ceph_abort_msg("fatal error");
      }
      // 确认层号后才建立父引用和反向登记。
      child->as_child(position, this);
      return child;
    });
  }().si_then([this_ref, this, position, child_addr] (auto child) {
    // 复用和新读入两条路径都应与请求地址及父槽一致。
    assert(child_addr == child->impl->laddr());
    assert(position == child->parent_info().position);
    std::ignore = position;
    std::ignore = child_addr;
    validate_child_tracked(*child);
    return child;
  });
}

// 仅后移与插入点共享上级前缀的已加载子节点。
template <bool VALIDATE>
void InternalNode::track_insert(
      const search_position_t& insert_pos, match_stage_t insert_stage,
      Ref<Node> insert_child, Ref<Node> nxt_child)
{
  // update tracks
  auto pos_upper_bound = insert_pos;
  // 以插入阶段的上界截断区间，避免移动其他前缀或尾指针。
  pos_upper_bound.index_by_stage(insert_stage) = INDEX_UPPER_BOUND;
  auto first = tracked_child_nodes.lower_bound(insert_pos);
  auto last = tracked_child_nodes.lower_bound(pos_upper_bound);
  std::vector<Node*> nodes;
  // 暂存受影响的借用指针，便于统一移除旧位置。
  std::for_each(first, last, [&nodes](auto& kv) {
    nodes.push_back(kv.second);
  });
  // 先清空旧键，避免逐个后移时覆盖相邻登记。
  tracked_child_nodes.erase(first, last);
  // 按原位置逐项重建父信息，只增加发生插入的那一级下标。
  for (auto& node : nodes) {
    auto _pos = node->parent_info().position;
    assert(!_pos.is_end());
    ++_pos.index_by_stage(insert_stage);
    // 修键中间态允许推迟分隔键校验。
    node->as_child<VALIDATE>(_pos, this);
  }
  // track insert
  // 旧项让出位置后，再登记新插入的子节点。
  insert_child->as_child(insert_pos, this);

#ifndef NDEBUG
  // validate left_child is before right_child
  if (nxt_child) {
    auto iter = tracked_child_nodes.find(insert_pos);
    ++iter;
    assert(iter->second == nxt_child);
  }
#endif
}
template void InternalNode::track_insert<true>(const search_position_t&, match_stage_t, Ref<Node>, Ref<Node>);
template void InternalNode::track_insert<false>(const search_position_t&, match_stage_t, Ref<Node>, Ref<Node>);

// 在不改变槽序的情况下把旧子节点的跟踪位置交给新子节点。
void InternalNode::replace_track(
    Ref<Node> new_child, Ref<Node> old_child, bool is_new_child_outdated)
{
  assert(!new_child->is_tracked());
  // 此引用指向旧子的父信息，解除父关系时该信息会被重置。
  auto& pos = old_child->parent_info().position;
  auto this_ref = old_child->deref_parent();
  assert(this_ref == this);
  // 新子的最大键与槽键暂不匹配时仍须跟踪其位置变化。
  if (is_new_child_outdated) {
    // we need to keep track of the outdated child through
    // insert and split.
    // 暂缓校验并沿用旧槽，后续修键路径再恢复精确上界。
    new_child->as_child<false>(pos, this);
  } else {
    // 上界已正确时按普通子项挂接并校验。
    new_child->as_child(pos, this);
  }

#ifndef NDEBUG
  if (is_new_child_outdated) {
    validate_child_inconsistent(*new_child);
  } else {
    validate_child_tracked(*new_child);
  }
#endif
}

// 分裂点及其右侧的所有活动子节点都改由右节点跟踪。
void InternalNode::track_split(
    const search_position_t& split_pos, Ref<InternalNode> right_node)
{
  // 从首个不小于分界的位置开始，左侧登记保持原样。
  auto iter = tracked_child_nodes.lower_bound(split_pos);
  while (iter != tracked_child_nodes.end()) {
    auto new_pos = iter->first;
    auto p_node = iter->second;
    // 移除原表项并取得下一项，避免继续使用被擦除的迭代器。
    iter = tracked_child_nodes.erase(iter);
    // 减去分界得到右侧局部位置，插入移位完成前暂缓校验。
    new_pos -= split_pos;
    p_node->as_child<false>(new_pos, right_node);
  }
}

// 删除子索引后，将同一阶段范围内的后继子项前移。
template <bool VALIDATE>
void InternalNode::track_erase(
    const search_position_t& erase_pos, match_stage_t erase_stage)
{
  // 被删子节点应已解除父关系，此处只处理剩余项。
  auto first = tracked_child_nodes.lower_bound(erase_pos);
  assert(first == tracked_child_nodes.end() ||
         first->first != erase_pos);
  auto pos_upper_bound = erase_pos;
  // 上级前缀不同的子项不共享本次删除的下标。
  pos_upper_bound.index_by_stage(erase_stage) = INDEX_UPPER_BOUND;
  auto last = tracked_child_nodes.lower_bound(pos_upper_bound);
  std::vector<Node*> p_nodes;
  // 收集要改位置的节点，避免边遍历边重插。
  std::for_each(first, last, [&p_nodes](auto& kv) {
    p_nodes.push_back(kv.second);
  });
  // 批量摘下旧表项，随后按新位置重新挂接。
  tracked_child_nodes.erase(first, last);
  for (auto& p_node: p_nodes) {
    auto new_pos = p_node->parent_info().position;
    // 后继在删除阶段的下标必须可减一。
    assert(new_pos.index_by_stage(erase_stage) > 0);
    --new_pos.index_by_stage(erase_stage);
    // 合并后若仍有旧上界，由调用者推迟完整校验。
    p_node->as_child<VALIDATE>(new_pos, this);
  }
}
template void InternalNode::track_erase<true>(const search_position_t&, match_stage_t);
template void InternalNode::track_erase<false>(const search_position_t&, match_stage_t);

// 把原最大有键子项的内存登记改为无键尾位置。
void InternalNode::track_make_tail(const search_position_t& last_pos)
{
  // assume I'm ref counted by the caller.
  assert(impl->is_level_tail());
  assert(!last_pos.is_end());
  // 原尾子必须已解除登记，才能复用末尾哨兵。
  assert(tracked_child_nodes.find(search_position_t::end()) ==
         tracked_child_nodes.end());
  auto last_it = tracked_child_nodes.find(last_pos);
  // 只迁移已加载的末子项，未加载的子项以后按新布局读取。
  if (last_it != tracked_child_nodes.end()) {
    assert(std::next(last_it) == tracked_child_nodes.end());
    auto p_last_child = last_it->second;
    // 摘除旧槽登记后，以末尾位置重新挂接同一个孩子。
    tracked_child_nodes.erase(last_it);
    p_last_child->as_child(search_position_t::end(), this);
  } else {
    // 未命中时还应确认没有比原末槽更靠后的登记。
    assert(tracked_child_nodes.lower_bound(last_pos) ==
           tracked_child_nodes.end());
  }
}

// 调试时核对父子层号、逻辑地址及普通槽的精确上界。
void InternalNode::validate_child(const Node& child) const
{
#ifndef NDEBUG
  assert(impl->level() - 1 == child.impl->level());
  assert(this == child.parent_info().ptr);
  auto& child_pos = child.parent_info().position;
  if (child_pos.is_end()) {
    assert(impl->is_level_tail());
    assert(child.impl->is_level_tail());
    assert(impl->get_tail_value()->value == child.impl->laddr());
  } else {
    assert(!child.impl->is_level_tail());
    key_view_t index_key;
    const laddr_packed_t* p_child_addr;
    impl->get_slot(child_pos, &index_key, &p_child_addr);
    assert(index_key == *child.impl->get_pivot_index());
    assert(p_child_addr->value == child.impl->laddr());
  }
  // XXX(multi-type)
  assert(impl->field_type() <= child.impl->field_type());
#endif
}

// 修键前只允许普通槽的键不匹配，地址和父子关系必须仍正确。
void InternalNode::validate_child_inconsistent(const Node& child) const
{
#ifndef NDEBUG
  assert(impl->level() - 1 == child.impl->level());
  assert(check_is_tracking(child));
  auto& child_pos = child.parent_info().position;
  // the tail value has no key to fix
  assert(!child_pos.is_end());
  assert(!child.impl->is_level_tail());

  key_view_t current_key;
  const laddr_packed_t* p_value;
  impl->get_slot(child_pos, &current_key, &p_value);
  key_view_t new_key = *child.impl->get_pivot_index();
  assert(current_key != new_key);
  assert(p_value->value == child.impl->laddr());
#endif
}

// 按目标层号和字段布局分配内部区间，返回节点及其初始写视图。
eagain_ifuture<InternalNode::fresh_node_t> InternalNode::allocate(
    context_t c, laddr_hint_t hint, field_type_t field_type, bool is_level_tail, level_t level)
{
  return InternalNodeImpl::allocate(c, hint, field_type, is_level_tail, level
  ).si_then([](auto&& fresh_impl) {
    // 在移交实现所有权之前取得派生类型指针。
    auto *derived_ptr = fresh_impl.impl.get();
    auto node = Ref<InternalNode>(new InternalNode(
          derived_ptr, std::move(fresh_impl.impl)));
    // 调用方可直接填入尾地址或分裂内容，无需再次准备写入。
    return fresh_node_t{node, fresh_impl.mut};
  });
}

/*
 * LeafNode
 */

// 叶节点借用专用布局指针，底层实现由基类持有。
LeafNode::LeafNode(LeafNodeImpl* impl, NodeImplURef&& impl_ref)
  : Node(std::move(impl_ref)), impl{impl} {}

// 从布局头判断本叶是否位于整层最右端。
bool LeafNode::is_level_tail() const
{
  return impl->is_level_tail();
}

// 同时返回槽位布局版本和区间状态，供游标区分移位和复制。
node_version_t LeafNode::get_version() const
{
  return {layout_version, impl->get_extent_state()};
}

// 暴露当前只读缓冲区基址，供缓存计算相对偏移。
const char* LeafNode::read() const
{
  return impl->read();
}

// 节点总字节数限定指针重定位范围。
extent_len_t LeafNode::get_node_size() const
{
  return impl->get_node_size();
}

// 从同一槽位同时提取键视图和值头，二者都借用当前区间。
std::tuple<key_view_t, const value_header_t*>
LeafNode::get_kv(const search_position_t& pos) const
{
  key_view_t key_view;
  const value_header_t* p_value_header;
  // 按分阶段位置定位记录，调用者必须排除末尾哨兵。
  impl->get_slot(pos, &key_view, &p_value_header);
  return {key_view, p_value_header};
}

// 查找后继时先试本叶，只有跨叶才沿父链查找。
eagain_ifuture<Ref<tree_cursor_t>>
LeafNode::get_next_cursor(context_t c, const search_position_t& pos)
{
  impl->validate_non_empty();
  // 复制原位置，推进时不能改写当前游标。
  search_position_t next_pos = pos;
  key_view_t index_key;
  const value_header_t* p_value_header = nullptr;
  // 同时取得后继位置、键视图和值头。
  impl->get_next_slot(next_pos, &index_key, &p_value_header);
  // 用尽本叶槽位并不一定到达全树末尾。
  if (next_pos.is_end()) {
    // 最右叶已无后继，返回保留叶引用的末尾游标。
    if (unlikely(is_level_tail())) {
      return eagain_iertr::make_ready_future<Ref<tree_cursor_t>>(
          tree_cursor_t::create_end(this));
    } else {
      // 其他叶从父层寻找下一棵子树的最小记录。
      return get_next_cursor_from_parent(c);
    }
  } else {
    // 本叶命中时复用该位置已有游标或登记新游标。
    return eagain_iertr::make_ready_future<Ref<tree_cursor_t>>(
        get_or_track_cursor(next_pos, index_key, p_value_header));
  }
}

// 删除实际槽位，按需在结构变化前取得后继并跟踪其迁移。
template <bool FORCE_MERGE>
eagain_ifuture<Ref<tree_cursor_t>>
LeafNode::erase(context_t c, const search_position_t& pos, bool get_next)
{
  LOG_PREFIX(OTree::LeafNode::erase);
  assert(!pos.is_end());
  assert(!impl->is_keys_empty());
  // 即使被删游标释放叶引用，也要保活节点直至移交删除流程。
  Ref<Node> this_ref = this;
  DEBUGT("erase {}'s pos({}), get_next={} ...",
         c.t, get_name(), pos, get_next);
  // 此时已确认存在目标记录，按事务累计删除次数。
  ++(c.t.get_onode_tree_stats().num_erases);

  // get the next cursor
  return eagain_iertr::now().si_then([c, &pos, get_next, this] {
    // 请求后继时先查找，删除后原位置可能已不再对应原键。
    if (get_next) {
      return get_next_cursor(c, pos);
    } else {
      // 不需要后继时跳过可能发生的跨叶读取。
      return eagain_iertr::make_ready_future<Ref<tree_cursor_t>>();
    }
  }).si_then([c, &pos, this_ref = std::move(this_ref),
                this, FNAME] (Ref<tree_cursor_t> next_cursor) mutable {
    // 删除接口以空引用表示无后继，避免末尾游标阻止本叶退役。
    if (next_cursor && next_cursor->is_end()) {
      // reset the node reference from the end cursor
      next_cursor.reset();
    }
    // 内层延续负责修改树，外层继续持有真正的后继游标。
    return eagain_iertr::now().si_then(
        [c, &pos, this_ref = std::move(this_ref), this, FNAME] () mutable {
      assert_moveable(this_ref);
#ifndef NDEBUG
      assert(!impl->is_keys_empty());
      if (impl->has_single_value()) {
        assert(pos == search_position_t::begin());
      }
#endif
      // 非根叶只剩目标一项时直接删除整个节点，空树则必须保留叶根。
      if (!is_root() && impl->has_single_value()) {
        // we need to keep the root as an empty leaf node
        // fast path without mutating the extent
        // track_erase
        DEBUGT("{} has one value left, erase ...", c.t, get_name());
        // 唯一记录只对应一个共享游标，所有持有者都会看到失效。
        assert(tracked_cursors.size() == 1);
        auto iter = tracked_cursors.begin();
        assert(iter->first == pos);
        // 先断开游标的强引用，再清除叶中借用的指针。
        iter->second->invalidate();
        tracked_cursors.clear();

        // no cursor should be referencing this node now, this_ref is the last one.
        assert(this_ref->use_count() == 1);
        // 把最后一个叶引用交给父层删除，不再改写本叶内容。
        return Node::erase_node(c, std::move(this_ref));
      }

      // 删槽可能移动其他键值，即使位置不变也要使缓存版本过期。
      on_layout_change();
      // 获取本事务可写布局后执行删除，返回变化阶段和后继位置。
      impl->prepare_mutate(c);
      auto [erase_stage, next_pos] = impl->erase(pos);
      // 令目标游标失效，并按删除阶段移动其余受影响的游标。
      track_erase(pos, erase_stage);
      validate_tracked_cursors();

      // 叶根没有父索引，即便已空也可结束删除。
      if (is_root()) {
        return eagain_iertr::now();
      } else {
        bool update_parent_index;
        // 层尾叶由无键尾地址引用，删除最大键无需修父键。
        if (impl->is_level_tail()) {
          update_parent_index = false;
        } else {
          // 普通叶删到本地末尾说明原最大键被移除。
          next_pos.is_end() ? update_parent_index = true
                            : update_parent_index = false;
        }
        // 检查是否可与邻叶合并，同时处理可能过期的父索引。
        return try_merge_adjacent<FORCE_MERGE>(
            c, update_parent_index, std::move(this_ref));
      }
    }).si_then([next_cursor] {
      // 整条结构调整链成功后，返回已随移位或合并更新的后继。
      return next_cursor;
    });
  });
}
template eagain_ifuture<Ref<tree_cursor_t>>
LeafNode::erase<true>(context_t, const search_position_t&, bool);
template eagain_ifuture<Ref<tree_cursor_t>>
LeafNode::erase<false>(context_t, const search_position_t&, bool);

// 扩展载荷尚无实现，调用会终止，不能依赖下方的就绪返回。
eagain_ifuture<> LeafNode::extend_value(
    context_t c, const search_position_t& pos, value_size_t extend_size)
{
  ceph_abort_msg("not implemented");
  return eagain_iertr::now();
}

// 缩减载荷同样未实现，不会产生可提交的布局修改。
eagain_ifuture<> LeafNode::trim_value(
    context_t c, const search_position_t& pos, value_size_t trim_size)
{
  ceph_abort_msg("not implemented");
  return eagain_iertr::now();
}

// 由布局层准备节点写视图，游标再截取具体值的载荷范围。
std::pair<NodeExtentMutable&, ValueDeltaRecorder*>
LeafNode::prepare_mutate_value_payload(context_t c)
{
  return impl->prepare_mutate_value_payload(c);
}

// 返回叶内首记录，空叶根以末尾游标表示空树。
eagain_ifuture<Ref<tree_cursor_t>>
LeafNode::lookup_smallest(context_t)
{
  // 只有根允许没有键，不能从空布局读取首槽。
  if (unlikely(impl->is_keys_empty())) {
    assert(is_root());
    return seastar::make_ready_future<Ref<tree_cursor_t>>(
        tree_cursor_t::create_end(this));
  }
  auto pos = search_position_t::begin();
  key_view_t index_key;
  const value_header_t* p_value_header;
  // 用首槽已有视图建立或刷新跟踪游标。
  impl->get_slot(pos, &index_key, &p_value_header);
  return seastar::make_ready_future<Ref<tree_cursor_t>>(
      get_or_track_cursor(pos, index_key, p_value_header));
}

// 从本叶的最大实键建立游标，叶没有额外的无键尾子项。
eagain_ifuture<Ref<tree_cursor_t>>
LeafNode::lookup_largest(context_t)
{
  // 空树的最大键查询与最小键查询返回相同的末尾语义。
  if (unlikely(impl->is_keys_empty())) {
    assert(is_root());
    return seastar::make_ready_future<Ref<tree_cursor_t>>(
        tree_cursor_t::create_end(this));
  }
  search_position_t pos;
  key_view_t index_key;
  const value_header_t* p_value_header = nullptr;
  // 布局层同时返回最大键的位置和值头，以便按位置复用游标。
  impl->get_largest_slot(&pos, &index_key, &p_value_header);
  return seastar::make_ready_future<Ref<tree_cursor_t>>(
      get_or_track_cursor(pos, index_key, p_value_header));
}

// 在叶内完成下界查找，将阶段匹配结果与游标一起交还上层。
eagain_ifuture<Node::search_result_t>
LeafNode::lower_bound_tracked(
    context_t c, const key_hobj_t& key, MatchHistory& history)
{
  // 布局查找会填入命中槽的键视图，末尾结果无需读取它。
  key_view_t index_key;
#ifdef CRIMSON_DETAILED_SAMPLING
  auto& tstats = c.t.get_onode_tree_stats();
  ++tstats.nodes_visited;
  auto cmp0 = key.ncmp_str;
  auto result = impl->lower_bound(key, history, &index_key);
  tstats.string_cmp_count += key.ncmp_str - cmp0;
#else
  auto result = impl->lower_bound(key, history, &index_key);
#endif
  Ref<tree_cursor_t> cursor;
  // 无对应槽位时值头为空，末尾游标仍保留追加所需的叶引用。
  if (result.position.is_end()) {
    assert(!result.p_value);
    cursor = tree_cursor_t::create_end(this);
  } else {
    // 有槽位时即使键不相等，也要返回较大键的跟踪游标。
    cursor = get_or_track_cursor(result.position, index_key, result.p_value);
  }
  // 保留精细匹配状态，未命中插入还需据此计算共享前缀。
  search_result_t ret{cursor, result.mstat};
  // 复核下界与输入相等、严格更大或已到末尾这三种结果。
  ret.validate_input_key(key, c.vb.get_header_magic());
  return seastar::make_ready_future<search_result_t>(ret);
}

eagain_ifuture<> LeafNode::do_get_tree_stats(context_t, tree_stats_t& stats)
{
  auto nstats = impl->get_stats();
  stats.size_persistent_leaf += nstats.size_persistent;
  stats.size_filled_leaf += nstats.size_filled;
  stats.size_logical_leaf += nstats.size_logical;
  stats.size_overhead_leaf += nstats.size_overhead;
  stats.size_value_leaf += nstats.size_value;
  stats.num_kvs_leaf += nstats.num_kvs;
  stats.num_nodes_leaf += 1;
  return eagain_iertr::now();
}

// 将合并前右叶的活动游标迁到左叶，外部持有的游标对象保持不变。
void LeafNode::track_merge(
    Ref<Node> _right_node, match_stage_t stage, search_position_t& left_last_pos)
{
  assert(level() == _right_node->level());
  // assert(impl->node_type() == _right_node->impl->node_type());
  auto& right_node = *static_cast<LeafNode*>(_right_node.get());
  // 右叶没有活动游标时无需换算位置。
  if (right_node.tracked_cursors.empty()) {
    return;
  }

  match_stage_t curr_stage = STAGE_BOTTOM;

  // prepare the initial left_last_pos for offset
  // 合并阶段以下的局部下标重新从零开始。
  while (curr_stage < stage) {
    left_last_pos.index_by_stage(curr_stage) = 0;
    ++curr_stage;
  }
  // 右叶首项在合并阶段紧跟左叶原末项。
  ++left_last_pos.index_by_stage(curr_stage);

  // fix the tracked child nodes of right_node, stage by stage.
  auto& right_tracked_cursors = right_node.tracked_cursors;
  auto rit = right_tracked_cursors.begin();
  // 由内向外分批计算偏移，直到覆盖最高阶段。
  while (curr_stage <= STAGE_TOP) {
    auto right_pos_until = search_position_t::begin();
    right_pos_until.index_by_stage(curr_stage) = INDEX_UPPER_BOUND;
    // 用当前阶段的上界划出仍需叠加此级偏移的游标。
    auto rend = right_tracked_cursors.lower_bound(right_pos_until);
    // 每轮从右表摘下一个游标，保留下一个未迁移项的迭代器。
    while (rit != rend) {
      auto new_pos = rit->second->get_position();
      assert(new_pos == rit->first);
      assert(rit->second->get_leaf_node().get() == &right_node);
      // 右叶原位置加上当前仍共享的前缀偏移得到合并后位置。
      new_pos += left_last_pos;
      auto p_cursor = rit->second;
      // 先删除旧登记，重新绑定时才能校验新叶并使旧缓存失效。
      rit = right_tracked_cursors.erase(rit);
      p_cursor->update_track<true>(this, new_pos);
    }
    // 后续批次进入新的前缀，不再继承本阶段偏移。
    left_last_pos.index_by_stage(curr_stage) = 0;
    ++curr_stage;
  }
  // 末尾游标不在表中，普通阶段处理完后右表应为空。
  assert(right_tracked_cursors.empty());

  // 复核原左叶和新迁入游标都指向合并后的实际记录。
  validate_tracked_cursors();
}

eagain_ifuture<> LeafNode::test_clone_root(
    context_t c_other, RootNodeTracker& tracker_other) const
{
  assert(is_root());
  assert(impl->is_level_tail());
  assert(impl->field_type() == field_type_t::N0);
  Ref<const Node> this_ref = this;
  return LeafNode::allocate(
    c_other, laddr_hint_t::create_global_md_hint(), field_type_t::N0, true
  ).si_then([this, c_other, &tracker_other](auto fresh_other) {
    impl->test_copy_to(fresh_other.mut);
    auto cloned_root = fresh_other.node;
    return c_other.nm.get_super(c_other.t, tracker_other
    ).handle_error_interruptible(
      eagain_iertr::pass_further{},
      crimson::ct_error::assert_all("Invalid error during test clone")
    ).si_then([c_other, cloned_root](auto&& super_other) {
      assert(super_other);
      cloned_root->make_root_new(c_other, std::move(super_other));
    });
  }).si_then([this_ref]{});
}

// 用下界查找留下的匹配信息计算新记录开销，必要时分裂叶。
eagain_ifuture<Ref<tree_cursor_t>> LeafNode::insert_value(
    context_t c, const key_hobj_t& key, value_config_t vconf,
    const search_position_t& pos, const MatchHistory& history,
    match_stat_t mstat)
{
  LOG_PREFIX(OTree::LeafNode::insert_value);
#ifndef NDEBUG
  if (pos.is_end()) {
    assert(impl->is_level_tail());
  }
#endif
  DEBUGT("insert {} with insert_key={}, insert_value={}, insert_pos({}), "
         "history={}, mstat({}) ...",
         c.t, get_name(), key, vconf, pos, history, mstat);
  // 只有判重未命中才进入此处，计入本事务的新建次数。
  ++(c.t.get_onode_tree_stats().num_inserts);
  // 保留原下界，允许布局层调整实际插入位置。
  search_position_t insert_pos = pos;
  // 根据共享键段和值配置求插入阶段及新增字节数。
  auto [insert_stage, insert_size] = impl->evaluate_insert(
      key, vconf, history, mstat, insert_pos);
  auto free_size = impl->free_size();
  // 可用字节数足够时无需分配右叶。
  if (free_size >= insert_size) {
    // proceed to insert
    // 原叶内存即将重排，先使所有旧布局视图过期。
    on_layout_change();
    // 准备事务写副本，再写入键与按配置初始化的值头。
    impl->prepare_mutate(c);
    auto p_value_header = impl->insert(key, vconf, insert_pos, insert_stage, insert_size);
    // 校验实际消耗的字节数、调整后位置和载荷长度。
    assert(impl->free_size() == free_size - insert_size);
    assert(insert_pos <= pos);
    assert(p_value_header->payload_size == vconf.payload_size);
    // 先给旧游标让位，再为新记录建立唯一的跟踪游标。
    auto ret = track_insert(insert_pos, insert_stage, p_value_header);
    validate_tracked_cursors();
    // 原叶上界的路由仍成立，直接返回插入结果。
    return eagain_iertr::make_ready_future<Ref<tree_cursor_t>>(ret);
  }
  // split and insert
  // 空间不足时持有原叶，跨越可能的升根和右区间分配。
  Ref<Node> this_ref = this;
  laddr_hint_t left_hint, right_hint;
  {
    key_view_t left_key;
    // 以当前最小键产生升根时使用的分配提示。
    impl->get_slot(search_position_t::begin(), &left_key, nullptr);
    left_hint = left_key.create_onode_hint();
    key_view_t right_key;
    // 用当前最大键提示新右叶的逻辑地址分配。
    impl->get_largest_slot(nullptr, &right_key, nullptr);
    right_hint = right_key.create_onode_hint();
  }
  // 根叶分裂前先建立内部根，使两半都有父层接纳。
  return (is_root() ? upgrade_root(c, left_hint) : eagain_iertr::now()
  ).si_then([this, c, right_hint] {
    // 新右叶继承原字段布局及层尾属性。
    return LeafNode::allocate(c, right_hint, impl->field_type(), impl->is_level_tail());
  }).si_then([this_ref = std::move(this_ref), this, c, &key, vconf, FNAME,
                insert_pos, insert_stage=insert_stage, insert_size=insert_size](auto fresh_right) mutable {
    auto right_node = fresh_right.node;
    DEBUGT("proceed split {} to fresh {} ...",
           c.t, get_name(), right_node->get_name());
    // no need to bump version for right node, as it is fresh
    // 只有原叶可能残留旧视图，新右叶尚无缓存需要失效。
    on_layout_change();
    // 为左侧准备可写布局，右侧直接使用分配返回的初始写视图。
    impl->prepare_mutate(c);
    // 将插入纳入分裂计算，取得分界、落点所在半边和值头。
    auto [split_pos, is_insert_left, p_value_header] = impl->split_insert(
        fresh_right.mut, *right_node->impl, key, vconf,
        insert_pos, insert_stage, insert_size);
    assert(p_value_header->payload_size == vconf.payload_size);
    // 先按旧槽分界重新归属游标，暂不计新记录引起的偏移。
    track_split(split_pos, right_node);
    Ref<tree_cursor_t> ret;
    // 只在实际落点一侧移动后续游标并登记新记录。
    if (is_insert_left) {
      ret = track_insert(insert_pos, insert_stage, p_value_header);
    } else {
      // 落在右侧时插入位置已换算为新叶内坐标。
      ret = right_node->track_insert(insert_pos, insert_stage, p_value_header);
    }
    // 两侧移位都已完成，此时才能按最终布局核验游标。
    validate_tracked_cursors();
    right_node->validate_tracked_cursors();

    // 本次分裂新增一叶，可能的升根另行计数。
    ++(c.t.get_onode_tree_stats().extents_num_delta);
    // 右半沿用原上界或尾位置，父层只需为左半补入索引。
    return apply_split_to_parent(
        c, std::move(this_ref), std::move(right_node), false
    ).si_then([ret] {
      // 父层递归调整成功后才把新记录游标交回调用者。
      return ret;
    });
    // TODO (optimize)
    // try to acquire space from siblings before split... see btrfs
  });
}

// 用全局元数据分配提示创建空树的首个叶根。
eagain_ifuture<Ref<LeafNode>> LeafNode::allocate_root(
    context_t c, RootNodeTracker& root_tracker)
{
  LOG_PREFIX(OTree::LeafNode::allocate_root);
  // 初始根使用完整 N0 键布局，同时是唯一的层尾。
  return LeafNode::allocate(
    c, laddr_hint_t::create_global_md_hint(), field_type_t::N0, true
  ).si_then([c, &root_tracker, FNAME](auto fresh_node) {
    auto root = fresh_node.node;
    // 分配后读取当前事务的 Super，等待期间保留新叶引用。
    return c.nm.get_super(c.t, root_tracker
    ).handle_error_interruptible(
      // 冲突向上传递，读取根元数据的输入输出错误视为断言失败。
      eagain_iertr::pass_further{},
      crimson::ct_error::input_output_error::assert_failure(
        "{} EIO during get_super()", FNAME)
    ).si_then([c, root](auto&& super) {
      assert(super);
      // 要求原根地址为空，再写入新地址并登记根。
      root->make_root_new(c, std::move(super));
      return root;
    });
  });
}

// 同一叶位置只登记一个活动游标，重复查找共享其身份。
Ref<tree_cursor_t> LeafNode::get_or_track_cursor(
    const search_position_t& position,
    const key_view_t& key, const value_header_t* p_value_header)
{
  // 末尾没有值头，必须走单独的末尾构造路径。
  assert(!position.is_end());
  assert(p_value_header);
  Ref<tree_cursor_t> p_cursor;
  auto found = tracked_cursors.find(position);
  // 首次查到该位置时以现成键值视图创建并登记游标。
  if (found == tracked_cursors.end()) {
    p_cursor = tree_cursor_t::create_tracked(
        this, position, key, p_value_header);
  } else {
    // 命中时把表中借用指针转成强引用，沿用原有更新计数状态。
    p_cursor = found->second;
    assert(p_cursor->get_leaf_node() == this);
    assert(p_cursor->get_position() == position);
    // 用本次查到的视图刷新同一对象，丢弃可能过时的载荷写视图。
    p_cursor->update_cache_same_node(key, p_value_header);
  }
  return p_cursor;
}

// 调试校验会读取区间内容，调用者须在提交事务前释放游标。
void LeafNode::validate_cursor(const tree_cursor_t& cursor) const
{
#ifndef NDEBUG
  assert(this == cursor.get_leaf_node().get());
  assert(cursor.is_tracked());
  assert(!impl->is_extent_retired());

  // We need to make sure user has freed all the cursors before submitting the
  // according transaction. Otherwise the below checks will have undefined
  // behaviors.
  auto [key, p_value_header] = get_kv(cursor.get_position());
  auto magic = p_value_header->magic;
  assert(key == cursor.get_key_view(magic));
  assert(p_value_header == cursor.read_value_header(magic));
#endif
}

// 局部插入后修正受影响的活动游标，再返回新记录的游标。
Ref<tree_cursor_t> LeafNode::track_insert(
    const search_position_t& insert_pos, match_stage_t insert_stage,
    const value_header_t* p_value_header)
{
  // update cursor position
  auto pos_upper_bound = insert_pos;
  // 上界限制在插入阶段的同一前缀内，其他分组下标不变。
  pos_upper_bound.index_by_stage(insert_stage) = INDEX_UPPER_BOUND;
  // 从原插入位置起收集需要后移的半开区间。
  auto first = tracked_cursors.lower_bound(insert_pos);
  auto last = tracked_cursors.lower_bound(pos_upper_bound);
  std::vector<tree_cursor_t*> p_cursors;
  // 暂存游标指针，防止直接改表时覆盖尚未迁移的邻项。
  std::for_each(first, last, [&p_cursors](auto& kv) {
    p_cursors.push_back(kv.second);
  });
  // 先统一移除旧登记，随后逐项按新位置插回。
  tracked_cursors.erase(first, last);
  for (auto& p_cursor : p_cursors) {
    search_position_t new_pos = p_cursor->get_position();
    // 只增加实际插入阶段的下标，并使原键值缓存失效。
    ++new_pos.index_by_stage(insert_stage);
    p_cursor->update_track<true>(this, new_pos);
  }

  // track insert
  // TODO: getting key_view_t from stage::proceed_insert() and
  // stage::append_insert() has not supported yet
  // 仅凭值头无法填满键值缓存，新游标按位置延迟取键。
  return tree_cursor_t::create_inserted(
      this, insert_pos);
}

// 按分裂前的位置把分界及其右侧的活动游标移交新叶。
void LeafNode::track_split(
    const search_position_t& split_pos, Ref<LeafNode> right_node)
{
  // update cursor ownership and position
  // 从首个落入右半的登记开始，左半位置不受分界影响。
  auto iter = tracked_cursors.lower_bound(split_pos);
  while (iter != tracked_cursors.end()) {
    auto new_pos = iter->first;
    auto p_cursor = iter->second;
    // 摘除旧表项的同时保留下一项，避免迭代已删除的位置。
    iter = tracked_cursors.erase(iter);
    // 减去分界得到右叶局部坐标，插入偏移尚未计入故暂缓校验。
    new_pos -= split_pos;
    p_cursor->update_track<false>(right_node, new_pos);
  }
}

// 删除时先让目标游标失效，再前移同组后继。
void LeafNode::track_erase(
    const search_position_t& erase_pos, match_stage_t erase_stage)
{
  // erase tracking and invalidate the erased cursor
  // 删除入口持有目标游标，因此反向表中必须有该位置。
  auto to_erase = tracked_cursors.find(erase_pos);
  assert(to_erase != tracked_cursors.end());
  // 断开叶引用后摘除表项，外部持有者仍可识别失效状态。
  to_erase->second->invalidate();
  auto first = tracked_cursors.erase(to_erase);

  // update cursor position
  assert(first == tracked_cursors.lower_bound(erase_pos));
  auto pos_upper_bound = erase_pos;
  // 以实际消失的键段为界，只移动共享更高层前缀的后继。
  pos_upper_bound.index_by_stage(erase_stage) = INDEX_UPPER_BOUND;
  auto last = tracked_cursors.lower_bound(pos_upper_bound);
  std::vector<tree_cursor_t*> p_cursors;
  // 暂存受影响的游标，保证重建登记时不碰到旧表项。
  std::for_each(first, last, [&p_cursors](auto& kv) {
    p_cursors.push_back(kv.second);
  });
  // 成批移除旧位置后，再逐一计算前移后的下标。
  tracked_cursors.erase(first, last);
  for (auto& p_cursor : p_cursors) {
    search_position_t new_pos = p_cursor->get_position();
    // 后继下标应大于零，减一即可填补被删阶段的空位。
    assert(new_pos.index_by_stage(erase_stage) > 0);
    --new_pos.index_by_stage(erase_stage);
    // 在同一叶重新登记并作废旧视图，随后可按新位置读取。
    p_cursor->update_track<true>(this, new_pos);
  }
}

// 按字段类型和层尾要求分配叶区间，并交回可直接填充的视图。
eagain_ifuture<LeafNode::fresh_node_t> LeafNode::allocate(
    context_t c, laddr_hint_t hint, field_type_t field_type, bool is_level_tail)
{
  return LeafNodeImpl::allocate(c, hint, field_type, is_level_tail
  ).si_then([](auto&& fresh_impl) {
    // 先借用叶布局指针，再让节点基类接管实现所有权。
    auto *derived_ptr = fresh_impl.impl.get();
    auto node = Ref<LeafNode>(new LeafNode(
          derived_ptr, std::move(fresh_impl.impl)));
    // 节点引用保活底层区间，写视图供初始化或分裂使用。
    return fresh_node_t{node, fresh_impl.mut};
  });
}

}
