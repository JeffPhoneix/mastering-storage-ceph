// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <vector>

//#include <boost/iterator/counting_iterator.hpp>

#include "crimson/common/log.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/omap_manager.h"
#include "crimson/os/seastore/omap_manager/btree/omap_types.h"

namespace crimson::os::seastore::omap_manager{

// 空字符串充当全树的包含性下界，也是最左路由项的键。
const std::string BEGIN_KEY = "";
// 用六十四个全一字节标记全树的排除性上界。
const std::string END_KEY(64, (char)(-1));

// 一次下树所需的事务引用和根寻址信息随递归传递。
struct omap_context_t {
  // 分配、读区间和获取可写版本都走同一管理器。
  TransactionManager &tm;
  // 当前事务决定可见版本，并累计节点和键的变化量。
  Transaction &t;
  // 分裂或合并时沿用对象元数据的逻辑地址分配提示。
  laddr_hint_t hint;
  // 叶块长度随树类型选择。
  omap_type_t type;
  // 取根地址的前缀与路由项中的块偏移组合出子地址。
  laddr_t root;
};

// 节点状态用于决定父层动作，异步错误另由返回类型传递。
enum class mutation_status_t : uint8_t {
  // 当前层无需父节点改动路由。
  SUCCESS = 0,
  // 原节点已被两个节点替代，需要上层接入分隔键。
  WAS_SPLIT = 1,
  // 节点占用过低，交给父层判断合并或重新分配。
  NEED_MERGE = 2,
  // 删除未找到目标时也会返回此状态。
  FAIL = 3
};

// 内部节点和叶节点共享逻辑区间的事务生命周期与键域信息。
struct OMapNode : LogicalChildNode {
  // 缓存引用让递归返回的节点在上层完成接替前保持存活。
  using OMapNodeRef = TCachedExtentRef<OMapNode>;

  // 由状态判定哪一组可选数据可用，构造时并不强制互斥。
  struct mutation_result_t {
    // 父层先检查状态再解引用对应的结果。
    mutation_status_t status;
    // 分裂携带左节点、右节点和属于右侧的分隔键。
    /// Only populated if WAS_SPLIT, indicates the newly created left and right nodes
    /// from splitting the target entry during insertion.
    std::optional<std::tuple<OMapNodeRef, OMapNodeRef, std::string>> split_tuple;
    // 欠满时保留修改后的节点，父层还需选取相邻兄弟。
    /// only sopulated if need merged, indicate which entry need be doing merge in upper layer.
    std::optional<OMapNodeRef> need_merge;

    // 将结构调整所需的引用随结果带出当前异步调用。
    mutation_result_t(mutation_status_t s, std::optional<std::tuple<OMapNodeRef,
                      OMapNodeRef, std::string>> tuple, std::optional<OMapNodeRef> n_merge)
    : status(s),
      split_tuple(tuple),
      need_merge(n_merge) {}
  };

  // 接管已有区间缓冲区，由具体布局解释节点字节。
  explicit OMapNode(ceph::bufferptr &&ptr) : LogicalChildNode(std::move(ptr)) {}
  // 仅有长度时等待读全后再绑定布局。
  explicit OMapNode(extent_len_t length) : LogicalChildNode(length) {}
  // 复制事务版本时保留原节点的根身份与键域。
  OMapNode(const OMapNode &other)
  : LogicalChildNode(other),
    root(other.root),
    begin(other.begin),
    end(other.end) {}

  // 点查沿用管理器的可选值返回约定。
  using get_value_iertr = base_iertr;
  using get_value_ret = OMapManager::omap_get_value_ret;
  // 内部节点继续路由，叶节点才判断键是否存在。
  virtual get_value_ret get_value(
    omap_context_t oc,
    std::string key) = 0;

  // 写入比普通读取多出单个键或键值组合超限的错误。
  using insert_iertr = base_iertr::extend<
    crimson::ct_error::value_too_large>;
  using insert_ret = insert_iertr::future<mutation_result_t>;
  // 写入成功仍须检查分裂结果，决定是否改父层。
  virtual insert_ret insert(
    omap_context_t oc,
    std::string key,
    ceph::bufferlist value) = 0;

  // 删除用结构状态报告缺键，读取失败仍走异步错误通道。
  using rm_key_iertr = base_iertr;
  using rm_key_ret = rm_key_iertr::future<mutation_result_t>;
  // 按精确键删除，返回可能需要父层修复的节点。
  virtual rm_key_ret rm_key(
    omap_context_t oc,
    std::string key) = 0;

  // 区间删除同时返回结构变化并原地推进范围游标。
  using rm_key_range_iertr = base_iertr;
  using rm_key_range_ret = rm_key_range_iertr::future<mutation_result_t>;
  using key_range_t = OMapManager::key_range_t;
  // 每轮定位一片叶域，祖先通过共享游标传回下一起点。
  virtual rm_key_range_ret rm_key_range(
    omap_context_t oc,
    key_range_t &key_range) = 0;

  // 迭代结果把回调要求的停止信号逐层送回调用者。
  using iterate_iertr = base_iertr;
  using iterate_ret = OMapManager::omap_iterate_ret;
  using omap_iterate_cb_t = OMapManager::omap_iterate_cb_t;
  // 定位对象跨叶复用，回调按键序接收键和值。
  virtual iterate_ret iterate(
    omap_context_t oc,
    ObjectStore::omap_iter_seek_t &start_from,
    omap_iterate_cb_t callback) = 0;

  // 列举配置同时控制两端是否包含以及最大条数。
  using omap_list_config_t = OMapManager::omap_list_config_t;
  using list_iertr = base_iertr;
  // 异步操作完成后返回的结果由完成标记和有序键值集合组成。
  using list_bare_ret = OMapManager::omap_list_bare_ret;
  using list_ret = OMapManager::omap_list_ret;
  // 缺省端点表示扫描到当前子树对应的一侧边界。
  virtual list_ret list(
    omap_context_t oc,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    omap_list_config_t config) = 0;

  // 清空只等待下属区间解除引用，本节点交给调用者移除。
  using clear_iertr = base_iertr;
  using clear_ret = clear_iertr::future<>;
  // 叶节点没有子树，内部节点须递归清理后代。
  virtual clear_ret clear(omap_context_t oc) = 0;

  // 完全合并只产生一个新的区间引用。
  using full_merge_iertr = base_iertr;
  using full_merge_ret = full_merge_iertr::future<OMapNodeRef>;
  // 当前节点在左，右邻居的条目按序接到其后。
  virtual full_merge_ret make_full_merge(
    omap_context_t oc,
    OMapNodeRef right) = 0;

  // 重平衡仍返回两个节点，另带父层要替换的分隔键。
  using make_balanced_iertr = base_iertr;
  using make_balanced_ret = make_balanced_iertr::future
          <std::tuple<OMapNodeRef, OMapNodeRef, std::string>>;
  // 分界下标按左右条目拼接后的序列计算。
  virtual make_balanced_ret make_balanced(
    omap_context_t oc,
    OMapNodeRef _right,
    uint32_t pivot_idx) = 0;

  // 从节点布局读取自叶向上计算的深度。
  virtual omap_node_meta_t get_node_meta() const = 0;
  // 以字节数估算再插一项能否放下，叶层还需值长度。
  virtual bool extent_will_overflow(
    size_t ksize,
    std::optional<size_t> vsize) const = 0;
  // 检查右兄弟的全部已用空间能否放进当前节点的空闲区。
  virtual bool can_merge(OMapNodeRef right) const = 0;
  // 空闲字节超过可用容量的一半才算欠满。
  virtual bool extent_is_below_min() const = 0;
  // 返回路由项或键值项的数量，区别于区间字节数。
  virtual uint32_t get_node_size() = 0;

  // 通过基类释放节点时也要执行派生类的父子解绑。
  virtual ~OMapNode() = default;

  // 单项大小限制独立于当前节点还剩多少空间。
  virtual bool exceeds_max_kv_limit(
    const std::string &key,
    const ceph::bufferlist &value) const = 0;

  // 新建或首次挂接节点时建立内存中的左闭右开键域。
  void init_range(std::string _begin, std::string _end) {
    // 两端尚未设置才允许初始化，避免覆盖现有路由边界。
    assert(begin.empty());
    assert(end.empty());
    // 完整覆盖两个哨兵之间的范围时标为根。
    if (_begin == BEGIN_KEY && _end == END_KEY) {
      root = true;
    }
    // 接管边界字符串，避免依赖父层迭代器的寿命。
    begin = std::move(_begin);
    end = std::move(_end);
  }
  // 返回本节点负责的最小路由边界。
  const std::string &get_begin() const {
    return begin;
  }
  // 最后一个孩子沿用此排除性上界。
  const std::string &get_end() const {
    return end;
  }
  // 根身份决定缓存查找方式和是否需要父跟踪器。
  bool is_btree_root() const { return root; }

  // The onode refers to the tree root by laddr and the root has no parent
  // node, so each transaction finds the root by laddr. The other nodes are
  // found through their parent's pointer, so only the root is in Cache's
  // laddr index. root is set before the extent is first linked (on load
  // by init_range(), or as a fresh root) and is copied to each new version,
  // so it does not change while the extent is linked.
  // 只有根通过逻辑地址索引查找，其余节点由父槽定位。
  bool is_laddr_indexed() const final { return is_btree_root(); }
protected:
  // 重写提交前可从旧版本重新同步根身份。
  void set_root(bool is_root) {
    root = is_root;
  }
private:
  // 初始按非根处理，完整键域或旧版本会确定最终身份。
  bool root = false;
  // 包含的下界可早于节点实际存放的第一个键。
  std::string begin;
  // 排除的上界来自右邻居的起点或父节点的上界。
  std::string end;
};

// 对外统一持有两种节点，按实际深度选择具体布局。
using OMapNodeRef = OMapNode::OMapNodeRef;

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::omap_manager::OMapNode> : fmt::ostream_formatter {};
#endif
