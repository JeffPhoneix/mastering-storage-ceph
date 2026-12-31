// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
#pragma once

#include <algorithm>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "include/denc.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/omap_manager.h"
#include "log_node.h"

namespace crimson::os::seastore::log_manager{

// 管理器通过事务缓存引用持有链节点，跨等待点仍能读取节点内容。
class LogNode;
// 引用固定具体版本，事务内有新副本时仍需重新取回。
using LogNodeRef = TCachedExtentRef<LogNode>;
// 快速覆盖只识别一条版本日志和一条 _fastinfo 组成的两键批次。
constexpr uint8_t OW_SIZE = 2;
// 键数严格超过 50 时才分别维护两条链的批量写入位置。
constexpr uint8_t BATCH_CREATE_SIZE = 50;

/**
 * pending_keys_t
 *
 * The set of keys remove_kv_set() is still looking for. It is probed once per
 * live entry of every LogNode it walks - a chain of a hundred nodes holding
 * ~62 entries each is thousands of probes per traversal - so the layout
 * matters more than the interface:
 *
 *  - the keys are views into storage the caller already owns, so building the
 *    set copies no strings and allocates once,
 *  - they sit in a single sorted vector, so a probe is a binary search over
 *    contiguous memory rather than a walk down a red-black tree whose nodes
 *    (and, for keys past the SSO limit, whose key buffers) are scattered,
 *  - striking a key off flips a bit instead of shifting the tail, so clearing
 *    all K keys is O(K) rather than the O(K^2) a flat_set erase() would cost.
 *
 * The referenced keys must outlive the pending_keys_t.
 */
// 一轮遍历共用一份待删集合，键字节由调用协程中的容器持有。
class pending_keys_t {
public:
  // 接管视图数组并建立固定下标，后续命中只改对应标记。
  explicit pending_keys_t(std::vector<std::string_view> &&keys)
    : keys(std::move(keys)) {
    // Sources are ordered containers, so this is a scan in the common case.
    // 二分查找依赖字典序，重复键会使同一位置被重复计数。
    std::sort(this->keys.begin(), this->keys.end());
    assert(std::adjacent_find(this->keys.begin(), this->keys.end()) ==
      this->keys.end());
    // 初始每个键都待查，计数随首次命中递减。
    live.assign(this->keys.size(), true);
    remaining = this->keys.size();
  }

  // 所有键都已归类时可以提前结束整条链的扫描。
  bool empty() const { return remaining == 0; }
  // 返回仍未命中的键数，已转交分片删除的键也不再计入。
  size_t size() const { return remaining; }

  // Strike @key off the set, reporting whether it was still in it.
  // 仅首次命中返回真，让调用方决定就地标记还是延后拆分片链。
  bool take(std::string_view key) {
    // 定位首个不小于目标的候选，必须再验证完全相等。
    auto iter = std::lower_bound(keys.begin(), keys.end(), key);
    if (iter == keys.end() || *iter != key) {
      return false;
    }
    // 视图不移动，迭代器距离就是标志位下标。
    auto index = iter - keys.begin();
    // 已在较新节点命中过的键无需再加入删除列表。
    if (!live[index]) {
      return false;
    }
    // 先撤销待查标记，确保一个键只扣减一次。
    live[index] = false;
    --remaining;
    return true;
  }

private:
  // 排序后只借用键的内容，原字符串须活到异步扫描结束。
  std::vector<std::string_view> keys;
  // 每个下标为真表示还需在更老的节点中寻找。
  std::vector<bool> live;
  // 独立计数使每次判断能否停扫都无需遍历标志位。
  size_t remaining = 0;
};

/*
 * 
 * LogManager aims to handle key-value pairs for pgmeta_oid,
 * specialized in handling pg_log_entry_t.
 *
 *
 * To support ranged operations (insertion and deletion),
 * LogManager maintains two singl linked lists:
 *
 *   1) pg_log_entry_t list (including all KV entries except pg_log_dup_t)
 *   2) pg_log_dup_t list (duplicate entries only)
 *
 * Head and tail have the same meaning as in pg_log_t: the head is the
 * newest LogNode of a list and the tail is the oldest one. Each LogNode
 * points to the next older LogNode with its prev address, so a walk from
 * the head goes back in time and ends at the tail, whose prev address is
 * L_ADDR_NULL. New entries are always written to the head, either
 * appended or, for _fastinfo, overwritten in place.
 *
 * The ONode (omap_root_t::addr) points to the head of the pg_log_entry_t
 * list. That LogNode, in turn, holds the address of the head of the
 * pg_log_dup_t list (dup head).
 *
 * Layout:
 *
 *                +----------------+
 *                |     ONode      |
 *                +----------------+
 *                        |
 *                        v
 *        +----------------------------------+
 *    <-  | LogNode (latest pg_log_entry_t)  |  head of the log list
 *        +----------------------------------+
 *                        |
 *                        v
 *        +----------------------------------+
 *    <-  | LogNode (latest pg_log_dup_t)    |  head of the dup list
 *        +----------------------------------+
 *
 *    <-  : prev address, to the next older LogNode of the same list
 *
 * This separation allows efficient ranged updates while
 * avoiding full traversal of duplicate entries.
 */
// 为 LOG 类型的 OMAP 根实现两条倒序链，事务提交由 SeaStore 负责。
class LogManager : public OMapManager {
public:
  // 借用分片的事务管理器，所有节点操作沿用调用方事务。
  LogManager(TransactionManager &tm);
  // 创建主链和 dup 链的空头，返回待写回 Onode 的主链根。
  initialize_omap_ret initialize_omap(
    Transaction &t,
    laddr_hint_t hint,
    omap_type_t type) final;

  /**
   * omap_set_keys
   *
   *  Load the LOG head extent and, for each (key, value):
   *    - If the key belongs to the LOG node, write via _log_set_key().
   *
   * @param root   LOG root the higher layer passed in.
   * @param t      Transaction context
   * @param _kvs   Batch of keys to set
   */
  // 批量设置可能更换主链头，调用方须在成功后检查根的更新标记。
  omap_set_keys_ret omap_set_keys(omap_root_t &log_root,
    Transaction &t, std::map<std::string, ceph::bufferlist> kvs) final;

  // see omap_set_keys
  // 单键也走批量入口，沿用非日志键去重和分片规则。
  omap_set_key_ret omap_set_key(
    omap_root_t &log_root,
    Transaction &t,
    std::string key,
    ceph::bufferlist value) final;

  /**
   * omap_get_value
   *
   * get a key-value pair in either object's LOG root
   *
   * @param root       LOG root the higher layer passed in.
   * @param t          Transaction context 
   * @param key        The key to retrieve
   *
   */
  // 按键所属的链点查，缺失用空可选值表示，区别于长度为零的值。
  omap_get_value_ret
  omap_get_value(const omap_root_t &log_root, Transaction &t,
    std::string key) final;

  /**
   * omap_list
   *
   *  1) Resolve LOG from onode.
   *  2) Collect LOG list's key–values in the range [first, last] with find_kvs().
   *  3) Initialize an output pair (complete flag, result map), seed it with LOG entries.
   *  4) Merge base entries into the result map.
   *
   * @param root    LOG root the higher layer passed in.
   * @param t       Transaction context
   * @param first   Optional lower bound key
   * @param last    Optional upper bound key
   * @param config  see OMapManager
   */
  // 两链合入同一个有序表，当前实现未用配置截断结果且完成标志固定为假。
  omap_list_ret omap_list(
    const omap_root_t &log_root,
    Transaction &t,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    OMapManager::omap_list_config_t config =
    OMapManager::omap_list_config_t()) final;

  /**
   * omap_rm_key_range
   *
   * - Remove entries in the LOG list within [first, last] by walking the LOG list.
   *
   * @param root    LOG root the higher layer passed in.
   * @param t       Transaction context 
   * @param first   Lower key bound for removal.
   * @param last    Upper key bound for removal.
   * @param config  see OMapManager
   */

  // 对两链应用同一对边界，正常非空上界也包含在删除范围内。
  omap_rm_key_range_ret omap_rm_key_range(
    omap_root_t &log_root,
    Transaction &t,
    const std::string &first,
    const std::string &last) final;

  /**
   * omap_rm_key
   *
   * clear a key in either object's LOG list 
   *
   *  - If the key can be satisfied by the LOG list — i.e., the LOG list
   *    contains the relevant entry — remove from the LOG by walking the
   *    list and stop.
   *
   * @param root       LOG root the higher layer passed in.
   * @param t          Transaction context 
   * @param key        The key to remove.
   *
   */
  // 在目标链上移除单键，缺失时也正常结束。
  omap_rm_key_ret omap_rm_key(
    omap_root_t &log_root,
    Transaction &t,
    std::string key) final;


  // 先按 dup_ 前缀分组，再分别判断能否按连续区间删除。
  omap_rm_keys_ret omap_rm_keys(
    omap_root_t &omap_root,
    Transaction &t,
    std::set<std::string> keys) final;

  /**
   * omap_clear
   *
   * clear all entires in object's LOG list 
   *
   * @param root       LOG root the higher layer passed in.
   * @param t          Transaction context 
   *
   */
  // 清空入口移除两处头映射并重置根，旧节点是否遍历取决于下界参数。
  omap_clear_ret omap_clear(omap_root_t &log_root,
    Transaction &t) final;


  /**
   * omap_iterate
   *
   * This routine first consults the LOG list (omap_type_t::LOG) to
   * perform a traveral, invoking the user-provided callback on
   * those entries
   *
   * Ordering & range:
   *  - If start_from.seek_type == LOWER_BOUND, we fetch keys in the half-open
   *    range [s, end) from the LOG list.
   *  - If start_from.seek_type == UPPER_BOUND, we fetch keys in the range
   *    (start, s] from the LOG list.
   *
   * @param root       LOG root the higher layer passed in.
   * @param t          Transaction context 
   * @param start_from Seek hint: position string and LOWER/UPPER bound type.
   * @param callback  
   *
   */
  // 两种定位都向较大键迭代，UPPER_BOUND 额外排除等于起点的键。
  omap_iterate_ret omap_iterate(
    const omap_root_t &log_root,
    Transaction &t,
    ObjectStore::omap_iter_seek_t &start_from,
    omap_iterate_cb_t callback
  ) final;


  // 从指定逻辑地址向旧节点收集结果，缺省边界表示该方向不限。
  omap_list_iertr::future<>
  find_kvs(Transaction &t, laddr_t dst, const std::optional<std::string> &first,
    const std::optional<std::string> &last, std::map<std::string, bufferlist> &kvs);

  // 读节点沿用 OMAP 基础错误集合。
  using log_load_extent_iertr = base_iertr;
  // 仅加载直接映射的 LogNode，首次装入时附加内存中的键范围。
  template <typename T>
  requires std::is_same_v<LogNode, T>
  log_load_extent_iertr::future<TCachedExtentRef<T>> log_load_extent(
    Transaction &t, laddr_t laddr, std::string begin, std::string end);

  // 从较新节点开始查找，遇到目标分片时先组装完整值。
  omap_get_value_ret find_kv(Transaction &t, laddr_t dst, const std::string &key);

  /**
   * _log_set_key
   *
   *  - Fast path: if the current LOG node (head) has enough space for (key,value),
   *    get a mutable view within this transaction and append in place.
   *  - Split path: if appending would overflow the LOG node, allocate
   *  	a fresh LogNode extent, append the KV there, and link @head via
   *    prev_addr. For a normal log key, the new node becomes the new LOG
   *    head (update log_root) and inherits the dup head address. For a dup
   *    key, log_root does not change: the new node becomes the dup head,
   *    and the LOG head records its address.
   *
   * @param log_root  LOG root descriptor
   * @param t         Transaction context
   * @param head      Current append target
   * @param key       Key to set/append.
   * @param value     Value to set/append.
   *
   */
  // 处理单节点装得下的键值，当前头不足时按链类型改入口。
  omap_set_key_ret _log_set_key(omap_root_t &log_root,
    Transaction &t, LogNodeRef head, const std::string &key,
    const ceph::bufferlist &value);

  /**
   * remove_kv
   *
   * This function searches for the given @key starting from the LogNode
   * identified by @dst and recursively traverses the prev chain until
   * the key is found or the chain is exhausted.
   *
   * When the key is found, the corresponding entry is marked as removed
   * in the node's deletion bitmap. If the node becomes empty as a result,
   * it may be removed from the chain via remove_node().
   * For a single-block key, the search stops at the first (newest) match,
   * so callers must make sure that no duplicate copies of a non-log
   * (non-time-series) key are left in the chain. For a multi-block key,
   * every chunk node of the key is removed, including the chunks of older
   * multi-block copies, and the search continues until it removes a
   * single-block copy of the key or reaches the end of the chain.
   *
   * @param t     Transaction context.
   * @param dst   Logical address of the LogNode to start searching from.
   * @param key   The key to be removed.
   * @param next  The next newer LogNode, whose prev address is @dst
   *              (nullptr if @dst is the head).
   */

  // next 指向较新的保留节点，传空表示从链头开始。
  omap_rm_key_ret remove_kv(Transaction &t, laddr_t dst, const std::string &key,
    LogNodeRef next);

  /**
   * remove_kv_set
   *
   * Batched form of remove_kv() for an arbitrary (non-contiguous) key set:
   * traverses the prev chain from @dst exactly once instead of once per key,
   * and stops as soon as every key has been accounted for. Removing K keys
   * with remove_kv() costs O(K * chain length) - and a miss always walks the
   * whole chain - which dominates large pgmeta transactions.
   *
   * Unlike remove_kvs(), this does not delete a key range: only keys present
   * in @keys are removed, so keys that merely sort between them are left
   * alone.
   *
   * @param t                Transaction context.
   * @param dst              Logical address of the LogNode to start from.
   * @param keys             In/out. Keys to remove; each key found and
   *                         removed is struck off, so on return the set holds
   *                         the keys that were not present.
   * @param multi_block_keys Out. Keys whose value spans several LogNodes.
   *                         These are not touched here; the caller must pass
   *                         each of them to remove_kv(), which knows how to
   *                         unlink an entire chunk chain.
   * @param next             The next newer LogNode, whose prev address is
   *                         @dst (nullptr if @dst is the head).
   */
  // 一次扫描标记普通键并交回需逐键处理的分片键名。
  omap_rm_key_ret remove_kv_set(Transaction &t, laddr_t dst,
    pending_keys_t &keys,
    std::vector<std::string> &multi_block_keys,
    LogNodeRef next);

  /**
   * remove_kvs
   *
   * Starting at logical address dst, this loads a LogNode extent,
   * gathers entries in the [first, last] range, and decides
   * whether the current extent can be removed
   * If so, it removes the extent and fixes the prev address of
   * @next; if @next is nullptr (@dst is the head), the head is
   * reinitialized in place instead (see remove_node()). Then it
   * recurses to the next older extent, unless @first is a log key and
   * every log entry in this extent is older than @first.
   *
   * @param t       Transaction context.
   * @param dst     Logical address of the starting extent
   * @param first   lower key bound (optional).
   * @param last    upper key bound (optional). Empty string => unbounded.
   * @param next    The next newer LogNode, whose prev address is dst (used to
   *                fix the link when dst is removed). For the initial call at
   *                the head, pass nullptr.
   *
   * @return omap_rm_key_ret 
   */
  // 缺失下界会直接返回，不能用它表示从最小键开始删除。
  omap_rm_key_ret remove_kvs(Transaction &t, laddr_t dst,
    std::optional<std::string> first, 
    std::optional<std::string> last,
    LogNodeRef next);

  
  /**
   * remove_node
   *
   * If @next is nullptr, the node is the head of the chain. In this case,
   * the node is not physically removed; instead, it is re-initialized
   * while preserving its prev pointer (if any) and its dup head address.
   *
   * Otherwise, the node is physically removed from the transaction manager,
   * and the next newer node (@next) is updated to bypass the removed node
   * by inheriting its prev address.
   *
   * @param t     Transaction context.
   * @param mut   The LogNode to be removed or re-initialized.
   * @param next  The next newer LogNode, whose prev address is @mut
   *              (nullptr if @mut is the head).
   */
  // 链头就地重置，内部节点交给事务管理器减引用并由较新节点跨过。
  LogManager::omap_rm_key_ret remove_node(Transaction &t,
    LogNodeRef mut,
    LogNodeRef next);

  // 从主链头解析当前事务可见的 dup 链入口。
  base_iertr::future<laddr_t> get_dup_addr_from_root(Transaction &t, laddr_t addr);

  /**
   *
   * Support for multi-block KV pairs
   *
   * Each log_key_t contains a chunk_idx field to manage values
   * that span multiple LogNodes when the value size exceeds the
   * maximum capacity of a single LogNode.
   * For simplicity, we always create separate blocks for each chunk,
   * even if this may introduce some internal fragmentation.
   * TODO: Implement block packing to improve space efficiency.
   *
   * Layout example:
   *
   *                     log_root
   *                         |
   *                         v
   *        +-------------------------------+
   *        |  LogNode (1 KV, chunk_idx:2)  |
   *        |        (later chunk)          |
   *        +-------------------------------+
   *                         |
   *                         v
   *        +-------------------------------+
   *        |  LogNode (1 KV, chunk_idx:1)  |
   *        |        (earlier chunk)        |
   *        +-------------------------------+
   *
   */
  // 先递归到编号一的分片，返回时按原值顺序追加字节。
  omap_get_value_iertr::future<>
  find_multi_block_kv(Transaction &t, const std::string &key,
    LogNodeRef extent, bufferlist &buf);
  // 列举时把先读到的高编号分片保存在结果中，供后续低编号分片前插。
  omap_list_iertr::future<>
  find_multi_block_kvs(Transaction &t, LogNodeRef extent,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    std::map<std::string, bufferlist> &kvs);
  // The address to chain a new node to, in front of node: node itself, or,
  // if node has no live entries, node's prev after node is removed.
  // 新头接入前确定应保留的旧链起点，可能在事务中移除空头。
  omap_set_key_iertr::future<laddr_t>
  link_new_node_to(Transaction &t, LogNodeRef node);

  // 每个分片新建一个节点，最后一个分片成为对应链的新头。
  omap_set_key_ret
  _log_set_multi_block_key(omap_root_t &log_root,
    Transaction &t, LogNodeRef head,
    const std::string &key, const ceph::bufferlist &value);


  // 借用 SeaStore 分片持有的事务管理器，节点读写和映射变更都交给它。
  TransactionManager &tm;
};

// length of eversion_t::get_key_name(), "%010u.%020llu"
// 版本键的固定字节数包含十位纪元、分隔点和二十位序号。
constexpr size_t PG_LOG_KEY_LEN = 10 + 1 + 20;

// 日志排序优化按长度和首位数字或 dup_ 前缀识别，未校验完整格式。
inline bool is_log_key(std::string_view s) {
  return (s.size() == PG_LOG_KEY_LEN &&
      (s[0] >= (0 + '0') && s[0] <= (9 + '0'))) ||
      s.starts_with("dup_");
}

// 仅匹配主链版本键的外形，供两键覆盖路径筛选。
inline bool is_pg_log_key(const std::string &s) {
  return (s.size() == PG_LOG_KEY_LEN &&
      (s[0] >= (0 + '0') && s[0] <= (9 + '0')));
}

// 重复请求记录由前缀分流到独立的 dup 链。
inline bool is_dup_log_key(const std::string &s) {
  return s.starts_with("dup_");
}

// 只有 _fastinfo 可以作为下一条日志的覆盖位置。
inline bool is_ow_key(const std::string &s) {
  return s == fastinfo_key;
}

// 返回自有字符串，供找不到可覆盖尾项时跨等待点查删。
inline std::string get_ow_key() {
  return std::string(fastinfo_key);
}

// 对非空有序集合按首尾键和数量推断连续性，未逐项验证中间键。
bool is_continuous_fixed_width(const std::set<std::string>& keys);

}
