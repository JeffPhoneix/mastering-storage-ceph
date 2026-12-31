// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <memory>
#include <string>
#include <boost/container/flat_set.hpp>

#include "include/expected.hpp"
#include "include/rados.h"

#include "crimson/os/futurized_store.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/acked_peers.h"
#include "crimson/common/shared_lru.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "os/Transaction.h"
#include "osd/osd_types.h"
#include "crimson/os/futurized_store.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/osd_operations/osdop_params.h"

struct hobject_t;
struct ECListener;
class PGLog;

namespace ceph::os {
  class Transaction;
}

namespace crimson::osd {
class ShardServices;
class PG;
class ObjectContextLoader;

// PG 为每种池布局选择一个后端，客户端路径由加载器先锁定对象上下文，再由执行器逐项调用后端。
class PGBackend
{
protected:
  // 集合引用随后端保留，存储调用凭它限定对象所属的 PG。
  using CollectionRef = crimson::os::CollectionRef;
  // 纠删码配置按参数名传给具体编码实现。
  using ec_profile_t = std::map<std::string, std::string>;
  // low-level read errorator
  // 底层读取保留存储分片定义的错误集合。
  using ll_read_errorator = crimson::os::FuturizedStore::Shard::read_errorator;
  // 把存储错误接入可因 PG 生命周期变化而中断的读取链。
  using ll_read_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      ll_read_errorator>;

public:
  // 加载元数据区分对象缺失与已有对象元数据损坏。
  using load_metadata_ertr = crimson::errorator<
    crimson::ct_error::object_corrupted,
    crimson::ct_error::enoent>;
  // 让对象加载器在原 PG 区间失效后停止使用旧结果。
  using load_metadata_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      load_metadata_ertr>;
  // 请求开始的纪元早于新区间起点或 PG 正在停止时，中断后续步骤。
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;
  // 普通异步结果也沿用同一 PG 中断条件。
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;
  // 复制池依次返回发送完成和全部提交完成，客户端进入等待复制阶段后再等后者。
  using rep_op_ret_t = 
    // 纠删码后端启动读改写后首项立即就绪，第二项由全部子写提交的回调完成。
    std::tuple<interruptible_future<>,
	       interruptible_future<>>;
  // 外层就绪只表示已取得两个等待对象，不能据此回复客户端。
  using rep_op_fut_t = interruptible_future<rep_op_ret_t>;
  // 保存本地 PG 成员身份，并通过分片服务绑定指定存储分区。
  PGBackend(pg_shard_t whoami, CollectionRef coll,
            crimson::osd::ShardServices &shard_services,
            store_index_t store_index,
            DoutPrefixProvider &dpp);
  // PG 经基类指针释放所选的具体后端。
  virtual ~PGBackend() = default;
  // PG 初始化时按池类型创建复制或纠删码后端。
  static std::unique_ptr<PGBackend> create(pg_t pgid,
					   const pg_shard_t whoami,
					   const pg_pool_t& pool,
					   crimson::osd::PG &pg,
					   crimson::os::CollectionRef coll,
					   crimson::osd::ShardServices& shard_services,
					   const ec_profile_t& ec_profile,
					   DoutPrefixProvider &dpp,
					   ECListener &eclistener);
  // MissingLoc's recoverable and readable predicates; the caller owns them.
  // 为缺失位置跟踪提供能否重建目标版本的规则。
  virtual IsPGRecoverablePredicate *get_is_recoverable_predicate() const;
  // 单独判断当前成员能否读到该版本，远端可恢复不代表本地可读。
  virtual IsPGReadablePredicate *get_is_readable_predicate() const;
  // 以内部属性名为键保存编码值，支持按不同字符串类型查找。
  using attrs_t =
    std::map<std::string, ceph::bufferptr, std::less<>>;
  // 除存储错误外，完整读还可能发现对象摘要不一致。
  using read_errorator = ll_read_errorator::extend<
    crimson::ct_error::object_corrupted>;
  // 成功回调受 PG 中断条件约束，校验失败沿读错误通道返回。
  using read_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      read_errorator>;
  // 普通读按可见大小裁剪范围，实际读取成功后更新回复与读量。
  read_ierrorator::future<> read(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  // 稀疏读返回区间表和数据，纠删码池按连续逻辑区间表示。
  read_ierrorator::future<> sparse_read(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  // 分块校验还需报告无效范围、算法和初值。
  using checksum_errorator = ll_read_errorator::extend<
    crimson::ct_error::object_corrupted,
    crimson::ct_error::invarg>;
  // 将校验结果的生成置于 PG 可中断的读取链中。
  using checksum_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      checksum_errorator>;
  // 将校验块数和各块结果写入子操作输出。
  checksum_ierrorator::future<> checksum(
    const ObjectState& os,
    OSDOp& osd_op);
  // 用专门的错误类型通知上层比较失败，首个差异位置另存于子操作。
  using cmp_ext_errorator = ll_read_errorator::extend<
    crimson::ct_error::invarg,
    crimson::ct_error::cmp_fail>;
  // 比较前的异步读可随当前 PG 区间结束而中断。
  using cmp_ext_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      cmp_ext_errorator>;
  // 读不到的尾部按零比较，首个差异位置编码在子操作返回值中。
  cmp_ext_ierrorator::future<> cmp_ext(
    const ObjectState& os,
    OSDOp& osd_op);
  // 从对象状态查询时只显式报告对象缺失。
  using stat_errorator = crimson::errorator<crimson::ct_error::enoent>;
  // 让内存状态查询能与其他可中断子操作串接。
  using stat_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      stat_errorator>;
  // 将逻辑大小与修改时间编码到客户端结果中。
  stat_ierrorator::future<> stat(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);

  // TODO: switch the entire write family to errorator.
  // 普通写、整写和截断共用范围过大和参数非法两类错误。
  using write_ertr = crimson::errorator<
    crimson::ct_error::file_too_large,
    crimson::ct_error::invarg>;
  // 写路径的就绪结果表示已构造事务内容，尚需由执行器提交。
  using write_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      write_ertr>;
  // 排他创建冲突与旧版载荷解码失败分别返回。
  using create_ertr = crimson::errorator<
    crimson::ct_error::invarg,
    crimson::ct_error::eexist>;
  // 创建操作沿用调用方当前的 PG 中断上下文。
  using create_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      create_ertr>;
  // 排他模式下拒绝已有可见对象，普通创建允许复用。
  create_iertr::future<> create(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats);
  // 删除时用对象缺失表示没有可删除的目标。
  using remove_ertr = crimson::errorator<
    crimson::ct_error::enoent>;
  // 回滚可在同一中断链中处理删除时的缺失错误。
  using remove_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      remove_ertr>;
  // 按是否保留删除标记更新对象数，克隆可只扣除调用方算出的独占字节。
  remove_iertr::future<> remove(
    ObjectState& os,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats,
    bool whiteout,
    int num_bytes);
  // 简化删除只重置对象并修改事务，不代替上层统计。
  interruptible_future<> remove(
    ObjectState& os,
    ceph::os::Transaction& txn);
  // 将对象和单次写的预期大小及分配标志一并记入事务。
  interruptible_future<> set_allochint(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats);
  // 根据写请求携带的截断序号决定先截断还是裁掉旧写尾部。
  write_iertr::future<> write(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  // 将完整模式重复到目标字节数后按一次写入记账。
  interruptible_future<> write_same(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  // 从零偏移替换整个对象，载荷为空也可将已有内容截空。
  write_iertr::future<> writefull(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  // 追加显式检查声明长度与载荷是否一致。
  using append_errorator = crimson::errorator<
    crimson::ct_error::invarg>;
  // 向执行器提供符合当前中断上下文的追加结果。
  using append_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      append_errorator>;
  // 以更新前的对象大小为起点，追加时可移走输入缓冲。
  append_ierrorator::future<> append(
    ObjectState& os,
    OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  // 回滚查找快照时可能缺失目标，需要转入删除头对象的分支。
  using rollback_ertr = crimson::errorator<
    crimson::ct_error::enoent>;
  // 解析和加载目标克隆期间继续检查 PG 是否换区间。
  using rollback_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      rollback_ertr>;
  // 复用已锁定的头对象，成功解析到克隆时通过引用保留源上下文供提交使用。
  rollback_iertr::future<> rollback(
    ObjectState& os,
    const SnapSet &ss,
    const OSDOp& osd_op,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats,
    crimson::osd::ObjectContextRef head,
    crimson::osd::ObjectContextLoader& obc_loader,
    const SnapContext &snapc,
    crimson::osd::ObjectContextRef& rollback_to);
  // 缺失对象无需截断，带序号的旧请求也可直接完成。
  write_iertr::future<> truncate(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  // 内部区间按范围清零，覆盖末尾时改为截断。
  write_iertr::future<> zero(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);

  // 分页列举逻辑对象，过滤内部条目后仍以返回的游标继续。
  /**
   * list_objects
   *
   * List a prefix of length up to limit of the ordered set of logical
   * librados objects in [start, end) stored by the PG.
   *
   * Output excludes objects maintained locally on each pg instance such as:
   * - pg_meta object (see hobject_t::is_pgmeta, ghobject_t::make_pgmeta)
   * - snap mapper
   * as well as
   * - temp objects (see hobject_t::is_temp(), hobject_t::make_temp_hobject())
   * - ec rollback objects (see ghobject_t::is_no_gen)
   *
   * @param [in] start inclusive beginning of range
   * @param [in] end exclusive end of range
   * @param [in] limit upper bound on number of objects to return
   * @return pair<object_list, next> where object_list is the output list
   *         above and next is > the elements in object_list and <= the
   *         least eligible object in the pg > the elements in object_list
   */
  interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>> list_objects(
    const hobject_t& start,
    const hobject_t& end,
    uint64_t limit) const;
  // 从指定对象起扫描至最大边界，保留单页数量限制。
  interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>> list_objects(
    const hobject_t& start,
    uint64_t limit) const {
    return list_objects(start, hobject_t::get_max(), limit);
  }
  // 指定左右边界时使用最大计数作为扫描上限。
  interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>> list_objects(
    const hobject_t& start,
    const hobject_t& end) {
    return list_objects(start, end, std::numeric_limits<uint64_t>::max());
  }

  // 属性名过长与值或整条记录过大对应不同错误。
  using setxattr_errorator = crimson::errorator<
    crimson::ct_error::file_too_large,
    crimson::ct_error::enametoolong>;
  // 等待存储限制时允许中断尚未排入事务的属性写。
  using setxattr_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      setxattr_errorator>;
  // 验证属性名和值的字节限制后将带前缀的属性写入事务。
  setxattr_ierrorator::future<> setxattr(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats);
  // 沿用存储的对象缺失和属性缺失等错误语义。
  using get_attr_errorator = crimson::os::FuturizedStore::Shard::get_attr_errorator;
  // 缓存查询与后端取属性共用可中断的返回类型。
  using get_attr_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      get_attr_errorator>;
  /// xattr reads of an obc use its attr_cache, not the store. The ops of
  /// a request do not change attr_cache (it changes when the request is
  /// submitted), so these reads see the xattrs as they were before the
  /// request, as on the classic OSD. exists is also the value from before
  /// the request.
  // 使用请求开始前的存在位和缓存，以内部名称查找单项属性。
  get_attr_ierrorator::future<ceph::bufferlist> get_xattr_from_cache(
    const hobject_t& soid,
    bool exists,
    const ObjectContext::attr_cache_t& attr_cache,
    std::string&& name) const;
  // 将客户端名称转换为内部键，返回原始值和实际长度。
  get_attr_ierrorator::future<> getxattr(
    const hobject_t& soid,
    bool exists,
    const ObjectContext::attr_cache_t& attr_cache,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats) const;
  // 由具体后端读取指定对象的属性，不要求调用者提供对象上下文缓存。
  virtual get_attr_ierrorator::future<ceph::bufferlist> getxattr(
    const hobject_t& soid,
    std::string&& key) const = 0;
  // 枚举用户属性时剥掉内部前缀并过滤元数据键。
  get_attr_ierrorator::future<> get_xattrs(
    const hobject_t& soid,
    bool exists,
    const ObjectContext::attr_cache_t& attr_cache,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats) const;
  // 属性比较另外区分条件不成立和比较参数非法。
  using cmp_xattr_errorator = get_attr_errorator::extend<
    crimson::ct_error::ecanceled,
    crimson::ct_error::invarg>;
  // 允许在比较链内单独处理缺键的兼容语义。
  using cmp_xattr_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      cmp_xattr_errorator>;
  // 以请求值为左操作数，按指定模式与缓存值比较。
  cmp_xattr_ierrorator::future<> cmp_xattr(
    const hobject_t& soid,
    bool exists,
    const ObjectContext::attr_cache_t& attr_cache,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats) const;
  // 移除属性前先检查目标对象是否可见。
  using rm_xattr_ertr = crimson::errorator<crimson::ct_error::enoent>;
  // 属性删除结果可直接接回执行器的写操作链。
  using rm_xattr_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      rm_xattr_ertr>;
  // 排入用户属性删除，不提前改动请求前的缓存。
  rm_xattr_iertr::future<> rm_xattr(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans);
  // 物理对象状态查询保留存储层的错误集合。
  using store_stat_ertr = crimson::os::FuturizedStore::Shard::stat_ertr;
  // 在 PG 中断条件下等待存储的状态查询结果。
  using store_stat_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      store_stat_ertr>;
  // 按集合和物理对象标识取得底层状态。
  store_stat_iertr::future<struct stat> stat(
    CollectionRef c,
    const ghobject_t& oid) const;
  // 返回指定范围的字节偏移到区间长度的映射。
  read_errorator::future<std::map<uint64_t, uint64_t>> fiemap(
    CollectionRef c,
    const ghobject_t& oid,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags = 0);

  // 按旧式映射格式整理输入后整体替换对象数据。
  write_iertr::future<> tmapput(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats,
    osd_op_params_t& osd_op_params);

  // 映射更新命令还可能要求键必须存在或必须不存在。
  using tmapup_ertr = write_ertr::extend<
    crimson::ct_error::enoent,
    crimson::ct_error::eexist>;
  // 将旧映射读取和新映射构造串在同一条可中断链中。
  using tmapup_iertr = ::crimson::interruptible::interruptible_errorator<
    ::crimson::osd::IOInterruptCondition,
    tmapup_ertr>;
  // 读出原对象后应用更新命令，全部成功才排入整写。
  tmapup_iertr::future<> tmapup(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats,
    osd_op_params_t& osd_op_params);

  // 将整个对象数据作为旧式映射返回。
  read_ierrorator::future<> tmapget(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);

  // OMAP
  // 从排他起点分页列键，回复末尾标明是否还有未返回的键。
  ll_read_ierrorator::future<> omap_get_keys(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  // OMAP 断言失败可取消操作，无法识别的断言则属于参数错误。
  using omap_cmp_ertr =
    crimson::os::FuturizedStore::Shard::read_errorator::extend<
      crimson::ct_error::ecanceled,
      crimson::ct_error::invarg>;
  // 在同一 PG 区间内衔接批量取值和条件判断。
  using omap_cmp_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_cmp_ertr>;
  // 以实际值为左操作数，任一断言不成立就终止比较。
  omap_cmp_iertr::future<> omap_cmp(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  // 结合前缀和上页末键确定扫描起点，分页返回键值对。
  ll_read_ierrorator::future<> omap_get_vals(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  // 批量查询指定键集合，缺少 OMAP 时兼容空映射回复。
  ll_read_ierrorator::future<> omap_get_vals_by_keys(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  // 写前分别校验键长和键值合计长度，头部有独立上限。
  using omap_set_errorator = crimson::errorator<
    crimson::ct_error::file_too_large,
    crimson::ct_error::enametoolong>;
  // 异步取得存储限制后才可继续构造 OMAP 写事务。
  using omap_set_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_set_errorator>;
  // 整批键值通过检查后一次排入事务。
  omap_set_ierrorator::future<> omap_set_vals(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  /// Always reads the store.
  // 按集合与物理对象直接读取头部，缺失头部按空值返回。
  ll_read_ierrorator::future<ceph::bufferlist> omap_get_header(
    const crimson::os::CollectionRef& c,
    const ghobject_t& oid,
    uint32_t op_flags = 0) const;
  /// Reads cached_header (the omap_header of the obc) if it is set, and
  /// the store if not.
  // 已缓存的空头部也可命中，未缓存才走后端读取。
  ll_read_ierrorator::future<> omap_get_header(
    const ObjectState& os,
    const std::optional<ceph::bufferlist>& cached_header,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats,
    uint32_t op_flags = 0);
  // 替换头部并维护 OMAP 对象计数与摘要。
  omap_set_ierrorator::future<> omap_set_header(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  // 删除键前可报告对象缺失，无需每个键都存在。
  using omap_remove_ertr = crimson::errorator<crimson::ct_error::enoent>;
  // 范围和集合两种删除共用可中断结果。
  using omap_remove_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_remove_ertr>;
  // 直接将起止键交给存储执行区间删除。
  omap_remove_iertr::future<> omap_remove_range(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats);
  // 将编码后的待删键集合一次排入事务并标记 OMAP 已修改。
  omap_remove_iertr::future<> omap_remove_key(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t &osd_op_params,
    object_stat_sum_t &delta_stats);
  // 清空已有对象的空映射可成功，目标对象缺失则返回错误。
  using omap_clear_ertr = crimson::errorator<crimson::ct_error::enoent>;
  // 与其他 OMAP 操作共用 PG 的中断条件。
  using omap_clear_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_clear_ertr>;
  // 清空后撤销 OMAP 标志并更新对象计数。
  omap_clear_iertr::future<> omap_clear(
    ObjectState& os,
    OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);

  /// sets oi and (for head) ss attrs in trans
  // 同步构造内部属性写，可选返回编码结果以便提交时快速更新缓存。
  void set_metadata(
    const hobject_t &obj,
    object_info_t &oi,
    const SnapSet *ss /* non-null iff head */,
    ceph::os::Transaction& trans,
    pending_meta_attrs_t* pending_attrs = nullptr);

  /// clone from->to and clear ss attribute on to
  // 保留写前版本，移除克隆从头对象继承的快照集属性。
  void clone_for_write(
    const hobject_t &from,
    const hobject_t &to,
    ceph::os::Transaction& trans);

  /// Also applies the xattr changes of txn to the attr_cache of obc,
  /// new_clone, rollback_to and head_obc, before the first suspension
  /// point.
  /// head_obc: the head of clone obc, when txn also changes it (snap trim).
  // PG 在提交锁内交出事务和日志，复制路径的锁随发送阶段结束而释放，全部提交另行等待。
  virtual rep_op_fut_t
  submit_transaction(const std::set<pg_shard_t> &pg_shards,
       crimson::osd::ObjectContextRef&& obc,
       crimson::osd::ObjectContextRef&& new_clone,
       crimson::osd::ObjectContextRef&& rollback_to,
       crimson::osd::ObjectContextRef&& head_obc,
       ceph::os::Transaction&& txn,
       osd_op_params_t&& osd_op_p,
       // PG 分别传入上次对等重置和本次提交时的地图纪元。
       epoch_t min_epoch, epoch_t max_epoch,
       std::vector<pg_log_entry_t>&& log_entries,
       const PGLog &pg_log) = 0;

  // 复制后端按事务编号接收副本回复，纠删码读写使用独立消息路径。
  virtual void got_rep_op_reply(const MOSDRepOpReply&) {}
  // PG 停止时由具体后端结束仍在等待的操作。
  virtual seastar::future<> stop() = 0;
  // 成员区间切换时中止旧等待，是否仍为主决定上层能否重新排队。
  virtual void on_actingset_changed(bool same_primary) = 0;
  // 供 PG 判断后端是否支持自动修复，默认关闭。
  virtual bool auto_repair_supported() const { return false; }

  /// The allocation unit of the store. The store is asked only once.
  // 返回存储最小分配粒度，单位为字节。
  seastar::future<uint64_t> get_store_min_alloc_size();
protected:
  // 当前 OSD 在 PG 中的成员身份，包含数据分片号。
  const pg_shard_t whoami;
  // 绑定该 PG 的存储集合，随异步调用传递引用。
  CollectionRef coll;
  // 借用执行分片上的服务来获取事务编号、路由存储和发送副本消息。
  crimson::osd::ShardServices &shard_services;
  // 由外部提供 PG 作用域的日志上下文。
  DoutPrefixProvider &dpp; ///< provides log prefix context
  // 记录存储实例、执行核和分区索引，供 with_store 判断是否跨核。
  crimson::os::BackendStore store;

  /// Size limits of the store for one xattr or one omap entry. They do
  /// not change, so get_store_kv_limits() asks the store only once.
  // 每个长度限制按字节计，属性、OMAP 键和头部各有边界。
  using store_kv_limits_t = crimson::os::FuturizedStore::Shard::kv_limits_t;
  // 未赋值表示尚未取得存储限制。
  std::optional<store_kv_limits_t> store_kv_limits;
  // 返回缓存值或向所属存储分片发起查询。
  seastar::future<store_kv_limits_t> get_store_kv_limits();
  // 缓存最小分配字节数，空值触发首次查询。
  std::optional<uint64_t> store_min_alloc_size;
  // 重复请求复用结果前调用此接口，复制后端等待在途版本，纠删码实现直接返回就绪。
  virtual seastar::future<> request_committed(
    const osd_reqid_t& reqid,
    const eversion_t& at_version) = 0;
  // 物理对象标识使用成员的数据分片号，与 Seastar 执行核编号无关。
  const shard_id_t& get_shard() const {
    return whoami.shard;
  }

  // The omap reads of client ops. An EC backend reads the object of its
  // shard and adds the updates of its ECOmapJournal.
  // 用 ENODATA 表示没有 OMAP，具体客户端操作再决定是否转为空结果。
  using omap_read_ertr = ll_read_errorator::extend<crimson::ct_error::enodata>;
  // 在可中断链中保留无数据和其他底层读错误的区别。
  using omap_read_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_read_ertr>;
  // 每次收到一个键值对，回调返回继续扫描或停止。
  using omap_iterate_cb_t =
    crimson::os::FuturizedStore::Shard::omap_iterate_cb_t;
  /// enodata if the object has no omap
  // 从指定边界有序迭代，调用方须让回调借用的结果存活至完成。
  virtual omap_read_iertr::future<ObjectStore::omap_iter_ret_t>
  omap_iterate(
    const object_info_t& oi,
    ObjectStore::omap_iter_seek_t start_from,
    omap_iterate_cb_t callback);
  /// enodata if the object has no omap
  // 按指定键集合取值，结果按实际命中的键组织。
  virtual omap_read_iertr::future<
    crimson::os::FuturizedStore::Shard::omap_values_t>
  omap_get_values(
    const object_info_t& oi,
    const std::set<std::string>& keys);
  // 按对象布局读取头部，允许派生后端提供自己的逻辑视图。
  virtual ll_read_ierrorator::future<ceph::bufferlist> omap_get_header(
    const object_info_t& oi,
    uint32_t op_flags);
public:
  // 聚合一次加载得到的状态和缓存，整体交给对象上下文加载器。
  struct loaded_object_md_t {
    // 包含对象信息和存在位，缺失对象也能携带合法标识。
    ObjectState os;
    // 头对象加载快照集，普通克隆随后由加载器关联头对象的上下文。
    crimson::osd::SnapSetContextRef ssc;
    // 保存编码后的内部属性和用户属性，供请求开始时读取。
    crimson::os::FuturizedStore::Shard::attrs_t attr_cache;
    /// see ObjectContext::omap_header
    // 未赋值表示尚需查询，已赋值但长度为零表示已知为空。
    std::optional<ceph::bufferlist> omap_header;
    // 单一所有者负责在加载失败或交接完成后回收元数据容器。
    using ref = std::unique_ptr<loaded_object_md_t>;
  };

  // 同步解析属性表，缺少对象信息和缺少头对象快照集返回不同错误。
  tl::expected<typename loaded_object_md_t::ref, std::error_code>
  decode_metadata2(
    const hobject_t& oid,
    crimson::os::FuturizedStore::Shard::attrs_t attrs);

  // 异步加载当前分片的正常版本，缺失时生成不存在的对象状态。
  load_metadata_iertr::future<loaded_object_md_t::ref>
  load_metadata(
    const hobject_t &oid);

private:
  // 按存储最大对象字节数检查起点、长度和区间右端。
  bool is_offset_and_length_valid(
    std::uint64_t offset, std::uint64_t length) const;

  // 由具体后端按布局读取逻辑区间，原对象大小与实际读取长度分别传入。
  virtual ll_read_ierrorator::future<ceph::bufferlist> _read(
    const hobject_t& hoid,
    size_t object_size,
    size_t offset,
    size_t length,
    uint32_t flags) = 0;
  // 共用整写实现，统一维护摘要、净容量变化和快照修改范围。
  write_iertr::future<> _writefull(
    ObjectState& os,
    const bufferlist& bl,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats,
    unsigned flags);
  // 依据截断序号过滤旧请求，并按新末尾更新工作状态。
  write_iertr::future<> _truncate(
    ObjectState& os,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats,
    size_t offset,
    size_t truncate_size,
    uint32_t truncate_seq);

  // 返回原来是否有物理对象，清除删除标记也返回真。
  bool maybe_create_new_object(ObjectState& os,
    ceph::os::Transaction& txn,
    object_stat_sum_t& delta_stats);
  // 合并写入范围，整写还需计入被替换掉的旧尾部。
  void update_size_and_usage(object_stat_sum_t& delta_stats,
    interval_set<uint64_t>& modified,
    object_info_t& oi, uint64_t offset,
    uint64_t length, bool write_full = false);
  // 截断按新旧长度差调整逻辑容量，调用方另计写次数。
  void truncate_update_size_and_usage(
    object_stat_sum_t& delta_stats,
    object_info_t& oi,
    uint64_t truncate_size);
  // 允许复制恢复路径访问后端内部的对象操作。
  friend class ReplicatedRecoveryBackend;
  // PG 可直接协调提交等待和后端内部状态。
  friend class ::crimson::osd::PG;

protected:
  // 将恢复中途生成的临时对象登记到当前 PG 的集合中。
  template <class... Args>
  void add_temp_obj(Args&&... args) {
    temp_contents.insert(std::forward<Args>(args)...);
  }
  // 只撤销跟踪记录，实际存储删除由调用方安排。
  void clear_temp_obj(const hobject_t &oid) {
    temp_contents.erase(oid);
  }
  // 批量撤销本次操作已移除的临时对象记录。
  template <class T>
  void clear_temp_objs(const T &cont) {
    // 逐个按逻辑标识删除，保留其他恢复操作仍使用的条目。
    for (const auto& oid : cont) {
      clear_temp_obj(oid);
    }
  }
  // 恢复清理时遍历剩余记录，为每个临时对象安排删除。
  template <typename Func>
  void for_each_temp_obj(Func &&f) {
    std::for_each(temp_contents.begin(), temp_contents.end(), f);
  }
  // 清理事务已记录删除动作后清空内存登记。
  void clear_temp_objs() {
    temp_contents.clear();
  }
private:
  // 以逻辑对象标识去重，跟踪尚待清理的临时对象。
  boost::container::flat_set<hobject_t> temp_contents;

  // 恢复后端在中断清理时共用这份临时对象登记。
  friend class RecoveryBackend;

  // 默认按复制布局处理，纠删码后端覆盖此判断以切换读和缓存策略。
  virtual bool is_erasure() const { return false; }
};

}
