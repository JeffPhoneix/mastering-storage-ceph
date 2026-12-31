// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <ostream>

#include "common/hobject.h"
#include "crimson/common/coroutine.h"
#include "crimson/common/type_helpers.h"
#include "crimson/os/seastore/logging.h"

#include "fwd.h"
#include "node.h"
#include "node_extent_manager.h"
#include "stages/key_layout.h"
#include "super.h"
#include "value.h"

/**
 * tree.h
 *
 * A special-purpose and b-tree-based implementation that:
 * - Fulfills requirements of OnodeManager to index ordered onode key-values;
 * - Runs above seastore block and transaction layer;
 * - Specially optimized for onode key structures and seastore
 *   delta/transaction semantics;
 *
 * Note: Cursor/Value are transactional, they cannot be used outside the scope
 * of the according transaction, or the behavior is undefined.
 */

namespace crimson::os::seastore::onode {

class Node;
class tree_cursor_t;

// 每棵树绑定一个节点后端，值类型决定叶值格式及大小限制。
template <typename ValueImpl>
class Btree {
 public:
  // 接管后端，并按它提供的读隔离能力选择根跟踪方式。
  Btree(NodeExtentManagerURef&& _nm)
    : nm{std::move(_nm)},
      root_tracker{RootNodeTracker::create(nm->is_read_isolated())} {}
  // 销毁树前所有已登记的根入口都应退出。
  ~Btree() { assert(root_tracker->is_clean()); }

  // 游标借用树地址，树在使用期间必须保持原址。
  Btree(const Btree&) = delete;
  Btree(Btree&&) = delete;
  Btree& operator=(const Btree&) = delete;
  Btree& operator=(Btree&&) = delete;

  // 在调用方事务中建立初始根，提交由上层负责。
  eagain_ifuture<> mkfs(Transaction& t) {
    return Node::mkfs(get_context(t), *root_tracker);
  }

  // 游标借用树并共享底层位置跟踪，只在对应事务内使用。
  class Cursor {
   public:
    // 复制后共享跟踪对象，删除同一条目会使其关联游标失效。
    Cursor(const Cursor&) = default;
    Cursor(Cursor&&) noexcept = default;
    Cursor& operator=(const Cursor&) = default;
    Cursor& operator=(Cursor&&) = default;
    ~Cursor() = default;

    // 对外把不再跟踪叶节点的无效对象用作末尾哨兵。
    bool is_end() const {
      // 仍由叶节点跟踪说明指向真实条目。
      if (p_cursor->is_tracked()) {
        return false;
      } else if (p_cursor->is_invalid()) {
        // 默认哨兵和已删除的位置都没有叶引用。
        return true;
      } else {
        // we don't actually store end cursor because it will hold a reference
        // to an end leaf node and is not kept updated.
        // 内部末尾游标应在构造时被折叠，不能保留到这里。
        assert(p_cursor->is_end());
        ceph_abort_msg("impossible");
      }
    }

    /// Invalidate the Cursor before submitting transaction.
    // 提交前释放本句柄的引用，此后不能再通过它查询位置。
    void invalidate() {
      p_cursor.reset();
    }

    // XXX: return key_view_t to avoid unecessary ghobject_t constructions
    // 在当前叶布局上重新取键，并生成脱离缓冲区的对象标识。
    ghobject_t get_ghobj() const {
      assert(!is_end());
      // 通过值类型魔数核对游标所指的槽。
      auto view = p_cursor->get_key_view(
          p_tree->value_builder.get_header_magic());
      // 名称空间和对象名各自受树配置的字节上限约束。
      assert(view.nspace().size() <=
             p_tree->value_builder.get_max_ns_size());
      assert(view.oid().size() <=
             p_tree->value_builder.get_max_oid_size());
      return view.to_ghobj();
    }

    // 从有效条目构造带跟踪关系的事务值。
    ValueImpl value() {
      assert(!is_end());
      // 将对象标识、后端和值构造器与同一底层游标交给值实现。
      return p_tree->value_builder.build_value(
        get_ghobj().hobj, *p_tree->nm, p_tree->value_builder, p_cursor);
    }

    // 相等性沿用同树游标的排序规则。
    bool operator==(const Cursor& o) const { return operator<=>(o) == 0; }

    // 取得严格后继，跨叶时可能需要异步加载节点。
    eagain_ifuture<Cursor> get_next(Transaction& t) {
      assert(!is_end());
      // 复制句柄以保持当前位置活到后继查找完成。
      auto this_obj = *this;
      // 下传原事务，确保跨节点读取沿用相同视图。
      return p_cursor->get_next(p_tree->get_context(t)
      ).si_then([this_obj] (Ref<tree_cursor_t> next_cursor) {
        // 用仍被持有的旧位置验证后继，再转换为外部表示。
        next_cursor->assert_next_to(
            *this_obj.p_cursor, this_obj.p_tree->value_builder.get_header_magic());
        auto ret = Cursor{this_obj.p_tree, next_cursor};
        // 即使结果是末尾哨兵也应排在当前位置之后。
        assert(this_obj < ret);
        return ret;
      });
    }

    // 按位置删除并请求返回后继，默认沿用节点的合并策略。
    template <bool FORCE_MERGE = false>
    eagain_ifuture<Cursor> erase(Transaction& t) {
      assert(!is_end());
      // 副本保活底层游标，回调还通过 this 访问原句柄，调用方须保留它直到完成。
      auto this_obj = *this;
      // 传入真值要求底层在删除后定位下一条记录。
      return p_cursor->erase<FORCE_MERGE>(p_tree->get_context(t), true
      ).si_then([this_obj, this] (Ref<tree_cursor_t> next_cursor) {
        // 原位置应已解除跟踪，返回值另行包装。
        assert(p_cursor->is_invalid());
        // 非空引用表示确有后继条目。
        if (next_cursor) {
          assert(!next_cursor->is_end());
          return Cursor{p_tree, next_cursor};
        } else {
          // 已删去最后一项时返回本树的末尾哨兵。
          return Cursor{p_tree};
        }
      });
    }

   private:
    // 把内部游标转换为外部句柄，仅保留真实条目的叶引用。
    Cursor(Btree* p_tree, Ref<tree_cursor_t> _p_cursor) : p_tree(p_tree) {
      // 已失效的输入不能当成正常的查找结果。
      if (_p_cursor->is_invalid()) {
        // we don't create Cursor from an invalid tree_cursor_t.
        ceph_abort_msg("impossible");
      } else if (_p_cursor->is_end()) {
        // 遇到内部末尾时保留默认哨兵，避免长期持有末叶。
        // we don't actually store end cursor because it will hold a reference
        // to an end leaf node and is not kept updated.
      } else {
        // 正常条目必须已加入叶节点的跟踪结构。
        assert(_p_cursor->is_tracked());
        p_cursor = _p_cursor;
      }
    }
    // 只绑定树并沿用默认无效对象，表示末尾。
    Cursor(Btree* p_tree) : p_tree{p_tree} {}

    // 比较只在同一棵树内有意义，底层按位置和键确定顺序。
    std::strong_ordering operator<=>(const Cursor& o) const {
      assert(p_tree == o.p_tree);
      return p_cursor->compare_to(
          *o.p_cursor, p_tree->value_builder.get_header_magic());
    }

    // 构造末尾不需要加载根或末叶。
    static Cursor make_end(Btree* p_tree) {
      return {p_tree};
    }

    // 借用树以取得事务上下文和键值格式。
    Btree* p_tree;
    // 默认对象没有叶引用，真实查找命中后才替换。
    Ref<tree_cursor_t> p_cursor = tree_cursor_t::get_invalid();

    friend class Btree;
  };

  /*
   * lookup
   *
   * The lookups find nothing if the tree does not exist (see
   * NodeExtentManager::get_super()).
   */

  // 取最小条目，未注册的集合表现为空序列。
  eagain_ifuture<Cursor> begin(Transaction& t) {
    // 在当前事务下允许查不到根。
    auto root = co_await get_root_if_exists(t);
    // 无树时直接返回哨兵，避免访问空根。
    if (!root) {
      co_return Cursor::make_end(this);
    }
    // 沿最左路径取得首个游标，空树由游标构造处理。
    auto cursor = co_await root->lookup_smallest(get_context(t));
    co_return Cursor{this, cursor};
  }

  // 取最大条目，沿最右路径定位末叶。
  eagain_ifuture<Cursor> last(Transaction& t) {
    auto root = co_await get_root_if_exists(t);
    // 集合尚未建立时也没有最后一项。
    if (!root) {
      co_return Cursor::make_end(this);
    }
    // 等待末叶查找完成再包装返回位置。
    auto cursor = co_await root->lookup_largest(get_context(t));
    co_return Cursor(this, cursor);
  }

  // 直接生成可与本树游标比较的结束位置。
  Cursor end() {
    return Cursor::make_end(this);
  }

  // 只判断对象键是否存在，不构造值对象。
  eagain_ifuture<bool> contains(Transaction& t, const ghobject_t& obj) {
    // 将对象标识转换为分阶段比较使用的键。
    key_hobj_t key{obj};
    auto root = co_await get_root_if_exists(t);
    // 集合缺失与查无此键都返回假。
    if (!root) {
      co_return false;
    }
    // TODO: improve lower_bound()
    // 下界还可能指向更大的键，因此只接受精确匹配。
    auto result = co_await root->lower_bound(get_context(t), key);
    co_return MatchKindBS::EQ == result.match();
  }

  // 精确查找失败时统一返回末尾。
  eagain_ifuture<Cursor> find(Transaction& t, const ghobject_t& obj) {
    key_hobj_t key{obj};
    auto root = co_await get_root_if_exists(t);
    // 无根时跳过节点查找。
    if (!root) {
      co_return Cursor::make_end(this);
    }
    // TODO: improve lower_bound()
    // 保留下界搜索的匹配类型，不能只检查游标是否有效。
    auto result = co_await root->lower_bound(get_context(t), key);
    // 精确命中才向调用者交付该位置。
    if (result.match() == MatchKindBS::EQ) {
      co_return Cursor(this, result.p_cursor);
    } else {
      // 大于目标的后继也属于查找未命中。
      co_return Cursor::make_end(this);
    }
  }

  /**
   * lower_bound
   *
   * Returns a Cursor pointing to the element that is equal to the key, or the
   * first element larger than the key, or the end Cursor if that element
   * doesn't exist.
   */
  // 为范围遍历保留首个大于等于目标的条目。
  eagain_ifuture<Cursor> lower_bound(Transaction& t, const ghobject_t& obj) {
    key_hobj_t key{obj};
    auto root = co_await get_root_if_exists(t);
    // 集合尚未登记时范围为空。
    if (!root) {
      co_return Cursor::make_end(this);
    }
    // 无需筛选相等结果，直接包装候选位置或末尾。
    auto result = co_await root->lower_bound(get_context(t), key);
    co_return Cursor(this, result.p_cursor);
  }

  // 沿指定游标的跟踪关系查后继，无需重新按键定位。
  eagain_ifuture<Cursor> get_next(Transaction& t, Cursor& cursor) {
    return cursor.get_next(t);
  }

  /*
   * modifiers
   */

  // 插入时只由调用方指定值载荷大小，值头类型由树补齐。
  struct tree_value_config_t {
    // 默认预留二百五十六字节载荷，不含值头。
    value_size_t payload_size = 256;
  };
  // 尺寸超限直接返回专门的错误，异步路径仍沿用可中断的基础错误类型。
  using insert_iertr = eagain_iertr::extend<
    crimson::ct_error::value_too_large>;
  // 返回定位条目的游标和是否实际新增的标记。
  insert_iertr::future<std::pair<Cursor, bool>>
  insert(Transaction& t, const ghobject_t& obj, tree_value_config_t _vconf) {
    LOG_PREFIX(OTree::insert);
    // 在加载根之前拒绝超过该值类型容量的载荷。
    if (_vconf.payload_size > value_builder.get_max_value_payload_size()) {
      SUBERRORT(seastore_onode, "value payload size {} too large to insert {}",
                t, _vconf.payload_size, key_hobj_t{obj});
      return crimson::ct_error::value_too_large::make();
    }
    // 独立检查命名空间的字节长度。
    if (obj.hobj.nspace.size() > value_builder.get_max_ns_size()) {
      SUBERRORT(seastore_onode, "namespace size {} too large to insert {}",
                t, obj.hobj.nspace.size(), key_hobj_t{obj});
      return crimson::ct_error::value_too_large::make();
    }
    // 对象名也有单独的存储上限，超长时不修改树。
    if (obj.hobj.oid.name.size() > value_builder.get_max_oid_size()) {
      SUBERRORT(seastore_onode, "oid size {} too large to insert {}",
                t, obj.hobj.oid.name.size(), key_hobj_t{obj});
      return crimson::ct_error::value_too_large::make();
    }
    // 由值构造器提供类型魔数，与请求的载荷长度一起传入叶层。
    value_config_t vconf{value_builder.get_header_magic(), _vconf.payload_size};
    // do_with 保活键直到查找和分裂结束，树和事务仍由调用方保活。
    return seastar::do_with(
      key_hobj_t{obj},
      [this, &t, vconf](auto& key) -> eagain_ifuture<std::pair<Cursor, bool>> {
        // 校验对象键符合可插入范围。
        ceph_assert(key.is_valid());
        // 修改要求已存在根，不能通过普通插入隐式创建集合。
        return get_root(t).si_then([this, &t, &key, vconf](auto root) {
          // 把根引用交给节点路径，查找定位后由游标维持节点关系。
          return root->insert(get_context(t), key, vconf, std::move(root));
        }).si_then([this](auto ret) {
          // 重复键返回原游标和假值，只有新增槽才需要调用方初始化 onode。
          auto& [cursor, success] = ret;
          return std::make_pair(Cursor(this, cursor), success);
        });
      }
    );
  }

  // 按键删除返回实际删除条数，未匹配时为零。
  eagain_ifuture<std::size_t> erase(Transaction& t, const ghobject_t& obj) {
    // 为异步下界查找保留键对象。
    return seastar::do_with(
      key_hobj_t{obj},
      [this, &t](auto& key) -> eagain_ifuture<std::size_t> {
        // 要求集合已有根，随后由节点按精确匹配决定是否删除。
        return get_root(t).si_then([this, &t, &key](auto root) {
          // 移交根引用，底层只返回计数，无需查找后继。
          return root->erase(get_context(t), key, std::move(root));
        });
      }
    );
  }

  // 按已有位置删除时保留后继，便于继续遍历。
  eagain_ifuture<Cursor> erase(Transaction& t, Cursor& pos) {
    return pos.erase(t);
  }

  // 通过值对象删除时复用跟踪位置，省去第二次按键搜索。
  eagain_ifuture<> erase(Transaction& t, Value& value) {
    // 值必须仍关联当前事务中的有效条目。
    assert(value.is_tracked());
    // 保留底层引用直到删除完成，即使外部值句柄先释放。
    auto ref_cursor = value.p_cursor;
    // 传入假值省去后继查找，完成时原游标必须失效。
    return ref_cursor->erase(get_context(t), false
    ).si_then([ref_cursor] (auto next_cursor) {
      assert(ref_cursor->is_invalid());
      assert(!next_cursor);
    });
  }

  /*
   * stats
   */

  eagain_ifuture<size_t> height(Transaction& t) {
    return get_root(t).si_then([](auto root) {
      return size_t(root->level() + 1);
    });
  }

  eagain_ifuture<tree_stats_t> get_stats_slow(Transaction& t) {
    return get_root(t).si_then([this, &t](auto root) {
      unsigned height = root->level() + 1;
      return root->get_tree_stats(get_context(t)
      ).si_then([height](auto stats) {
        stats.height = height;
        return seastar::make_ready_future<tree_stats_t>(stats);
      });
    });
  }

  std::ostream& dump(Transaction& t, std::ostream& os) {
    auto root = root_tracker->get_root(t);
    if (root) {
      root->dump(os);
    } else {
      os << "empty tree!";
    }
    return os;
  }

  std::ostream& print(std::ostream& os) const {
    return os << "BTree-" << *nm;
  }

  /*
   * test_only
   */

  bool test_is_clean() const {
    return root_tracker->is_clean();
  }

  eagain_ifuture<> test_clone_from(
      Transaction& t, Transaction& t_from, Btree& from) {
    // Note: assume the tree to clone is tracked correctly in memory.
    // In some unit tests, parts of the tree are stubbed out that they
    // should not be loaded from NodeExtentManager.
    return from.get_root(t_from
    ).si_then([this, &t](auto root_from) {
      return root_from->test_clone_root(get_context(t), *root_tracker);
    });
  }

 private:
  // 将树持有的后端、值构造器和调用者的事务组合为借用上下文。
  context_t get_context(Transaction& t) {
    return {*nm, value_builder, t};
  }

  // Null if the tree does not exist, see NodeExtentManager::get_super().
  // 查询允许集合不存在，只有跟踪未命中时才访问后端。
  eagain_ifuture<Ref<Node>> get_root_if_exists(Transaction& t) {
    // 优先复用同一事务已绑定的根对象。
    auto root = root_tracker->get_root(t);
    if (root) {
      // 命中后直接交付引用，保留已发生的事务内修改。
      return seastar::make_ready_future<Ref<Node>>(root);
    } else {
      // 加载续体先检查事务中断，只有正常返回的空根才表示集合未登记。
      return Node::load_root(get_context(t), *root_tracker);
    }
  }

  // For the modifiers and stats: the tree must exist.
  // 修改路径要求根存在，加载后必须核实这一前提。
  eagain_ifuture<Ref<Node>> get_root(Transaction& t) {
    auto root = root_tracker->get_root(t);
    // 已跟踪的根可以直接用于本次修改。
    if (root) {
      return seastar::make_ready_future<Ref<Node>>(root);
    } else {
      // 未命中时异步加载并由节点建立根跟踪关系。
      return Node::load_root(get_context(t), *root_tracker
      ).si_then([](auto root) {
        // 集合缺失违反修改前提，不能视为普通键未命中。
        ceph_assert(root);
        return root;
      });
    }
  }

  // 树独占节点管理器，管理器再借用分片的存储服务。
  NodeExtentManagerURef nm;
  // 固定叶值格式、容量限制和增量记录器的创建方式。
  const ValueBuilderImpl<ValueImpl> value_builder;
  // 跟踪当前仍存活的根入口，树析构前必须清空。
  RootNodeTrackerURef root_tracker;

  friend class DummyChildPool;
};

template <typename ValueImpl>
inline std::ostream& operator<<(std::ostream& os, const Btree<ValueImpl>& tree) {
  return tree.print(os);
}

}
