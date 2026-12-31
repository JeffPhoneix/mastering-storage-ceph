// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iostream>
#include <fmt/format.h>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>

#include <seastar/core/future.hh>

#include "crimson/osd/exceptions.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "os/ObjectStore.h" // for ObjectStore::omap_iter_seek_t


//TODO: calculate the max key and value sizes the current layout supports,
//	and return errors during insert if the max is exceeded.
// 内部节点按 8 KiB 布局，扣除头部和子地址后才能确定键长上限。
#define OMAP_INNER_BLOCK_SIZE 8192
// 普通叶节点与日志叶节点的容量不同，单位均为字节。
#define OMAP_LEAF_BLOCK_SIZE 65536
// 日志叶节点使用较小的独立块长。
#define LOG_LEAF_BLOCK_SIZE 16384

template <>
struct fmt::formatter<ObjectStore::omap_iter_seek_t> {
  constexpr auto parse(format_parse_context& ctx) const {
    return ctx.begin();
  }

  auto format(const ObjectStore::omap_iter_seek_t& seek, format_context& ctx) const {
    return fmt::format_to(
      ctx.out(),
      "omap_iter_seek_t{{seek_position='{}', seek_type={}}}",
      seek.seek_position,
      seek.seek_type == ObjectStore::omap_iter_seek_t::LOWER_BOUND ? "LOWER_BOUND" : "UPPER_BOUND"
    );
  }
};

namespace crimson::os::seastore {

std::ostream &operator<<(std::ostream &out, const std::list<std::string> &rhs);
std::ostream &operator<<(std::ostream &out, const std::map<std::string, std::string> &rhs);

// 分片根据根类型选择普通树或日志管理器，按值传入的键可由异步实现接管。
class OMapManager {
 /* all OMapManager API use reference to transfer input string parameters,
  * the upper caller should guarantee the referenced string values alive (not freed)
  * until these functions future resolved.
  */
public:
  /**
   * allocate omap tree root node
   *
   * @param Transaction &t, current transaction
   * @retval return the omap_root_t structure.
   */
  // 初始化返回根描述，由调用者关联到对象布局。
  using initialize_omap_iertr = base_iertr;
  using initialize_omap_ret = initialize_omap_iertr::future<omap_root_t>;
  // 用逻辑分配提示和树类型建立根，实际位置随结果返回。
  virtual initialize_omap_ret initialize_omap(
    Transaction &t,
    laddr_hint_t hint,
    omap_type_t type) = 0;

  /**
   * get value(string) by key(string)
   *
   * @param omap_root_t &omap_root,  omap btree root information
   * @param Transaction &t,  current transaction
   * @param string &key, omap string key
   * @retval return string key->string value mapping pair.
   */
  // 缺键由空可选值表达，区别于读失败和长度为零的值。
  using omap_get_value_iertr = base_iertr;
  using omap_get_value_ret = omap_get_value_iertr::future<
    std::optional<bufferlist>>;
  // 在指定事务版本中查询一个按值传入的键。
  virtual omap_get_value_ret omap_get_value(
    const omap_root_t &omap_root,
    Transaction &t,
    std::string key) = 0;

  /**
   * set key value mapping in omap
   *
   * @param omap_root_t &omap_root,  omap btree root information
   * @param Transaction &t,  current transaction
   * @param string &key, omap string key
   * @param string &value, mapped value corresponding key
   */
  // 单项插入额外允许报告键值过大。
  using omap_set_key_iertr = base_iertr::extend<
    crimson::ct_error::value_too_large>;
  using omap_set_key_ret = omap_set_key_iertr::future<>;
  // 写入或替换一项，树结构变化可经可变根描述返回。
  virtual omap_set_key_ret omap_set_key(
    omap_root_t &omap_root,
    Transaction &t,
    std::string key,
    ceph::bufferlist value) = 0;

  // 批量写继承单项的大小错误。
  using omap_set_keys_iertr = omap_set_key_iertr;
  using omap_set_keys_ret = omap_set_keys_iertr::future<>;
  // 接管有序键值集合，在同一事务中更新同一棵树。
  virtual omap_set_keys_ret omap_set_keys(
    omap_root_t &omap_root,
    Transaction &t,
    std::map<std::string, ceph::bufferlist> keys) = 0;

  /**
   * remove key value mapping in omap tree
   *
   * @param omap_root_t &omap_root,  omap btree root information
   * @param Transaction &t,  current transaction
   * @param string &key, omap string key
   */
  // 删除单键的返回值只表示操作完成。
  using omap_rm_key_iertr = base_iertr;
  using omap_rm_key_ret = omap_rm_key_iertr::future<>;
  // 移除指定键，根收缩时调用者能取得变化后的根。
  virtual omap_rm_key_ret omap_rm_key(
    omap_root_t &omap_root,
    Transaction &t,
    std::string key) = 0;

  // 多键删除共享同一事务错误通道。
  using omap_rm_keys_iertr = base_iertr;
  using omap_rm_keys_ret = omap_rm_keys_iertr::future<>;
  // 接管已去重的键集合，连续变更共用可写根。
  virtual omap_rm_keys_ret omap_rm_keys(
    omap_root_t& root,
    Transaction& t,
    std::set<std::string> keys) = 0;

  /**
   * omap_iterate
   *
   * scan key/value pairs and give key/value from start_from.seek_poistion to function f
   *
   * @param omap_root: omap btree root information
   * @param t: current transaction
   * @param start_from: seek start key and seek type
   *                    Upon transaction conflict, start_from will be updated to the
   *                    upper bound of the last key of the last visited omap leaf node.
   * @param f: function is called for each seeked key/value pair
   *
   */
   // 键值视图只在本次回调内有效，需要留到异步操作中使用时须复制内容。
   using omap_iterate_cb_t = std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)>;
   using omap_iterate_iertr = base_iertr;
   // 异步结果把遍历控制值交还给上层。
   using omap_iterate_ret = omap_iterate_iertr::future<ObjectStore::omap_iter_ret_t>;
   // 普通树遍历完一叶后将起点改为该叶的排他上界，重试时从此键起查，日志实现不改起点。
   // 分片重试前可调用冲突回调，若返回 STOP 就不再进入遍历。
   virtual omap_iterate_ret omap_iterate(
     const omap_root_t &omap_root,
     Transaction &t,
     ObjectStore::omap_iter_seek_t &start_from,
     omap_iterate_cb_t callback
   ) = 0;

  /**
   * omap_list
   *
   * Scans key/value pairs in order.
   * // TODO: omap_list() is deprecated in favor of omap_iterate()
   * // TODO: omap_rm_key_range() that omap_list_config_t needs to be dropped from that interface
   *
   * @param omap_root: omap btree root information
   * @param t: current transaction
   * @param first: range start, nullopt sorts before any string,
   * 	    behavior based on config.inclusive,
   * 	    must alive during the call
   * @param last: range end, nullopt sorts after any string,
   * 	    behavior based on config.inclusive,
   * 	    must alive during the call
   * @param config: see below for params
   * @retval listed key->value and bool indicating complete
   */
  // 普通树按配置限制条数和两端是否包含等值键，日志实现查询两条链时不使用此配置。
  struct omap_list_config_t {
    /// max results to return
    // 默认一批最多返回 128 个键，额度按条数计算。
    size_t max_result_size = 128;

    /// true denotes behavior like lower_bound, upper_bound otherwise
    /// range start behavior
    // 默认跳过起点本身，适合用上一批末键续查。
    bool first_inclusive = false;
    /// range end behavior
    // 默认排除终点，置真才纳入等值键。
    bool last_inclusive = false;

    // 显式构造时分别指定数量和两端的包含规则。
    omap_list_config_t(
      size_t max_result_size,
      bool first_inclusive,
      bool last_inclusive)
      : max_result_size(max_result_size),
	first_inclusive(first_inclusive),
	last_inclusive(last_inclusive) {}
    // 无参构造沿用字段默认值。
    omap_list_config_t() {}
    // 复制和移动都保留这一批的边界与额度设置。
    omap_list_config_t(const omap_list_config_t &) = default;
    omap_list_config_t(omap_list_config_t &&) = default;
    omap_list_config_t &operator=(const omap_list_config_t &) = default;
    omap_list_config_t &operator=(omap_list_config_t &&) = default;

    // 修改当前额度并返回配置副本，便于继续指定边界。
    auto with_max(size_t max) {
      this->max_result_size = max;
      return *this;
    }

    // 用可表示的最大条数解除通常的分页限制。
    auto without_max() {
      this->max_result_size = std::numeric_limits<size_t>::max();
      return *this;
    }

    // 两端的包含规则可以独立设置。
    auto with_inclusive(
      bool first_inclusive,
      bool last_inclusive) {
      this->first_inclusive = first_inclusive;
      this->last_inclusive = last_inclusive;
      return *this;
    }

    // 跨子树继续列举时从原额度扣除已返回条数，原配置保持不变。
    auto with_reduced_max(size_t reduced_by) const {
      // 先检查已用条数，避免无符号减法下溢。
      assert(reduced_by <= max_result_size);
      return omap_list_config_t(
	max_result_size - reduced_by,
	first_inclusive,
	last_inclusive);
    }
  };
  using omap_list_iertr = base_iertr;
  // 普通树凑满额度时沿用当前子树的完成标志，日志实现合并两条链后固定返回假。
  using omap_list_bare_ret = std::tuple<
    bool,
    std::map<std::string, bufferlist, std::less<>>>;
  using omap_list_ret = omap_list_iertr::future<omap_list_bare_ret>;
  // 两端缺省分别表示无下界和无上界，引用参数须保持到异步完成。
  virtual omap_list_ret omap_list(
    const omap_root_t &omap_root,
    Transaction &t,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    omap_list_config_t config = omap_list_config_t()) = 0;

  /**
   * remove key value mappings in a key range from omap tree
   *
   * @param omap_root_t &omap_root,  omap btree root information
   * @param Transaction &t,  current transaction
   * @param string &first, range start
   * @param string &last, range end
   */
  // 树实现跨叶删除时携带下一轮搜索位置和停止条件。
  struct key_range_t{
    // 首轮包含起始键，跨叶后可改为下一段的起点。
    std::string first;
    // 终点不参与删除，普通树的范围删除入口要求它非空。
    std::string last;
    // 用根深度判断当前节点是否还有父层可继续查找。
    depth_t root_depth;
    // 当前叶已走完时请上层寻找下一子树。
    bool get_next;
    // 整段结束后阻止管理器再次从根下降。
    bool total_complete;
  };

  // 范围删除通过事务错误通道报告失败。
  using omap_rm_key_range_iertr = base_iertr;
  using omap_rm_key_range_ret = omap_rm_key_range_iertr::future<>;
  // 普通树按左闭右开范围跨叶删除，日志实现依次清理主链和重复记录链。
  virtual omap_rm_key_range_ret omap_rm_key_range(
    omap_root_t &omap_root,
    Transaction &t,
    const std::string &first,
    const std::string &last) = 0;

  /**
   * clear all omap tree key->value mapping
   *
   * @param omap_root_t &omap_root,  omap btree root information
   * @param Transaction &t,  current transaction
   */
  // 清空完成后仍由外层提交根和节点变更。
  using omap_clear_iertr = base_iertr;
  using omap_clear_ret = omap_clear_iertr::future<>;
  // 清除整棵树的内容，调用方持有可更新的根信息。
  virtual omap_clear_ret omap_clear(omap_root_t &omap_root, Transaction &t) = 0;

  // 通过统一接口销毁具体键值管理器。
  virtual ~OMapManager() {}
};
// 工厂交出独占所有权，事务管理器仍由分片持有。
using OMapManagerRef = std::unique_ptr<OMapManager>;

namespace omap_manager {

// 工厂构造普通树，日志根在分片调用点另行选择实现。
OMapManagerRef create_omap_manager (
  TransactionManager &trans_manager);

/// Largest key + value, in bytes, that one leaf entry of an OMAP or
/// XATTR tree accepts. See OMapLeafNode::exceeds_max_kv_limit().
// 校验普通叶节点中单项键和值合计的字节上限。
uint64_t get_max_kv_length();

/// Largest key, in bytes, that an inner node of an OMAP or XATTR tree
/// accepts. See OMapInnerNode::exceeds_max_kv_limit().
// 内部节点只保存分隔键，因此还需独立检查键长。
uint64_t get_max_key_length();
}

}
