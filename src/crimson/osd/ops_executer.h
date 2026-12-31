// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>
#include <type_traits>
#include <utility>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <fmt/os.h>
#include <seastar/core/chunked_fifo.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>

#include "common/dout.h"
#include "common/map_cacher.hpp"
#include "common/static_ptr.h"
#include "messages/MOSDOp.h"
#include "os/Transaction.h"
#include "osd/osd_types.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/errorator.h"
#include "crimson/common/interruptible_future.h"
#include "crimson/common/type_helpers.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/shard_services.h"

struct ObjectState;
struct OSDOp;
class OSDriver;
class SnapMapper;

namespace crimson::osd {
class PG;

// OpsExecuter -- a class for executing ops targeting a certain object.
// 在 PG 所属核为一次对象请求累积事务、统计和完成后执行的动作。
class OpsExecuter {
  // 快照裁剪事件可直接访问准备对象变更所需的内部状态。
  friend class SnapTrimObjSubEvent;

  // 对象类方法既能返回任意错误码，也能转发嵌套对象操作的错误。
  using call_errorator = crimson::errorator<
    crimson::stateful_ec,
    crimson::ct_error::enoent,
    crimson::ct_error::eexist,
    crimson::ct_error::enospc,
    crimson::ct_error::edquot,
    crimson::ct_error::cmp_fail,
    crimson::ct_error::eagain,
    crimson::ct_error::invarg,
    crimson::ct_error::erange,
    crimson::ct_error::ecanceled,
    crimson::ct_error::enametoolong,
    crimson::ct_error::permission_denied,
    crimson::ct_error::operation_not_supported,
    crimson::ct_error::input_output_error,
    crimson::ct_error::value_too_large,
    crimson::ct_error::file_too_large>;
  // 数据读取沿用后端声明的错误集合。
  using read_errorator = PGBackend::read_errorator;
  // 变更事务时保留后端写错误类型。
  using write_ertr = PGBackend::write_ertr;
  // 属性读取单独传播缺失等属性错误。
  using get_attr_errorator = PGBackend::get_attr_errorator;
  // 订阅协议区分对象不存在、参数错误、未登记和超时。
  using watch_errorator = crimson::errorator<
    crimson::ct_error::enoent,
    crimson::ct_error::invarg,
    crimson::ct_error::not_connected,
    crimson::ct_error::timed_out>;

  // 类方法执行期间仍受 PG 区间切换和停止条件约束。
  using call_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, call_errorator>;
  // 读取等待可被 PG 中断，调用者另行处理读错误。
  using read_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, read_errorator>;
  // 写入准备使用同一请求的中断条件。
  using write_iertr =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, write_ertr>;
  // 属性查询返回后仍须检查原 PG 区间是否有效。
  using get_attr_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, get_attr_errorator>;
  // 订阅协议错误与 PG 中断分别传播。
  using watch_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, watch_errorator>;

  // 将具体操作的错误集合和结果类型绑定到当前请求的中断条件。
  template <typename Errorator, typename T = void>
  using interruptible_errorated_future =
    ::crimson::interruptible::interruptible_errorated_future<
      IOInterruptCondition, Errorator, T>;
  // 为异步调用和循环沿用外层请求的 PG 中断上下文。
  using interruptor =
    ::crimson::interruptible::interruptor<IOInterruptCondition>;
  // 提交阶段返回可中断的结果，不携带子操作的错误集合。
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      IOInterruptCondition, T>;

public:
  // ExecutableMessage -- an interface class to allow using OpsExecuter
  // with other message types than just the `MOSDOp`. The type erasure
  // happens in the ctor of `OpsExecuter`.
  // 客户端消息与内部请求共用此接口提供事务和订阅身份。
  struct ExecutableMessage {
    // 日志查重和订阅键均使用原请求身份。
    virtual osd_reqid_t get_reqid() const = 0;
    // 提供写入对象信息的请求修改时间。
    virtual utime_t get_mtime() const = 0;
    // 通知编号使用请求携带的地图纪元。
    virtual epoch_t get_map_epoch() const = 0;
    // 还原请求来源实体及地址。
    virtual entity_inst_t get_orig_source_inst() const = 0;
    // 列出订阅者时据此选择兼容编码。
    virtual uint64_t get_features() const = 0;
    // 查询容量检查等路径需要的协议标志。
    virtual bool has_flag(uint32_t flag) const = 0;
    // 取得发送消息的实体名。
    virtual entity_name_t get_source() const = 0;
    // 快照列表检查目标是否为快照目录。
    virtual snapid_t get_snapid() const = 0;
  };

  // 让不同消息类型以相同接口参与一次对象操作。
  template <class ImplT>
  class ExecutableMessagePimpl final : ExecutableMessage {
    // 借用调用者保存的消息，执行期间必须保持有效。
    const ImplT* pimpl;
    // In crimson, conn is independently maintained outside Message.
    // 单独持有跨核连接以便读取对端地址。
    const crimson::net::ConnectionXcoreRef conn;
  public:
    // 只保存消息地址和连接引用，避免复制请求载荷。
    ExecutableMessagePimpl(const ImplT* pimpl,
                           const crimson::net::ConnectionXcoreRef conn)
      : pimpl(pimpl), conn(conn) {
    }

    // 从原消息取出查重编号。
    osd_reqid_t get_reqid() const final {
      return pimpl->get_reqid();
    }
    // 保留不同消息类型各自的标志判断。
    bool has_flag(uint32_t flag) const final {
      return pimpl->has_flag(flag);
    }
    // 沿用请求时间，区别于提交时的本地时钟。
    utime_t get_mtime() const final {
      return pimpl->get_mtime();
    };
    // 取消息纪元，不随当前地图推进而改变。
    epoch_t get_map_epoch() const final {
      return pimpl->get_map_epoch();
    }
    // 用当前保存的连接地址与消息来源组合出实例。
    entity_inst_t get_orig_source_inst() const final {
      // We can't get the origin source address from the message
      // since (In Crimson) the connection is maintained
      // outside of the Message.
      return entity_inst_t(get_source(), conn->get_peer_addr());
    }
    // 实体身份来自消息本身。
    entity_name_t get_source() const final {
      return pimpl->get_source();
    }
    // 转发请求支持的特性位集合。
    uint64_t get_features() const final {
      return pimpl->get_features();
    }
    // 保留请求指定的快照目标。
    snapid_t get_snapid() const final {
      return pimpl->get_snapid();
    }
  };

  // because OpsExecuter is pretty heavy-weight object we want to ensure
  // it's not copied nor even moved by accident. Performance is the sole
  // reason for prohibiting that.
  // 提交接口接收右值引用时仍使用原执行器实例。
  OpsExecuter(OpsExecuter&&) = delete;
  // 不复制已经积累的事务和回调队列。
  OpsExecuter(const OpsExecuter&) = delete;

  // 汇合所有分派分支可能向 PG 返回的业务错误。
  using osd_op_errorator = crimson::compound_errorator_t<
    call_errorator,
    read_errorator,
    write_ertr,
    get_attr_errorator,
    watch_errorator,
    PGBackend::stat_errorator>;
  // 子操作入口同时保留业务错误和外层中断语义。
  using osd_op_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, osd_op_errorator>;

  // 全请求共用统计增量，等克隆重叠区间更新后再计入 PG。
  object_stat_sum_t delta_stats;

  // 请求统计取提交前的事务编码字节数，包含索引等开销，后续追加的元数据尚未计入。
  size_t get_bytes_written() {
    return txn.get_num_bytes();
  }
private:
  // with_effect can be used to schedule operations to be performed
  // at commit time.  effects will be discarded if the operation does
  // not commit.
  // 将运行时对象变更推迟到完成链，未进入该链时随队列释放。
  struct effect_t {
    // an effect can affect PG, i.e. create a watch timeout
    // 返回的异步结果决定何时能执行下一项动作。
    virtual seastar::future<> execute(Ref<PG> pg) = 0;
    // 允许通过基类指针销毁具体动作持有的上下文。
    virtual ~effect_t() = default;
  };

  // 持有执行请求的 PG，供后端和对象类查询使用。
  Ref<PG> pg; // for the sake of object class
  // 多个子操作共享上游已加锁的对象上下文。
  ObjectContextRef obc;
  // 借用整条请求的读写分类和返回值策略。
  const OpInfo& op_info;
  // 在固定大小的内联空间容纳不同消息适配器。
  using abstracted_msg_t =
    ceph::static_ptr<ExecutableMessage,
                     sizeof(ExecutableMessagePimpl<void>)>;
  // 保存统一消息视图，底层消息由调用者持有。
  abstracted_msg_t msg;
  // 登记订阅和回送通知时将连接传给延迟动作。
  crimson::net::ConnectionXcoreRef conn;
  // 第一次需要写参数时才建立，后续子操作共享版本和修改范围。
  std::optional<osd_op_params_t> osd_op_params;
  // 整条请求只积累一份待提交的对象存储事务。
  ceph::os::Transaction txn;

  // 读入口调用次数用于核对对象类的读声明。
  size_t num_read = 0;    ///< count read ops
  // 写入口调用次数也决定出错时是否恢复共享对象。
  size_t num_write = 0;   ///< count update ops
  // 写前脏标记用于避免重复增加脏对象数。
  bool initial_obs_dirty = false; ///< FLAG_DIRTY on the object before this op

  /// obc->obs.exists as it was before the first op of this request.
  /// The ops of a request change obc->obs, but not obc->attr_cache:
  /// the backend updates attr_cache when the request is submitted. Xattr
  /// reads use this value with attr_cache, so they see the object as it
  /// was before the request, as on the classic OSD.
  // 属性缓存仍对应请求开始时的对象，存在性必须使用同一时刻的值。
  const bool initial_obs_exists;
  // 只要有一个子操作超出白名单，本请求就放弃元数据缓存捷径。
  bool attr_cache_fast_path = true;

  // 写方快照序列决定是否需要先保存旧对象。
  SnapContext snapc; // writer snap context
  // 暂存写前克隆与待安装的快照集合。
  struct CloningContext {
    /// id of new clone, populated in prepare_cloning_ctx
    // 用写方快照序号标识新克隆。
    hobject_t coid;
    /// new snapset, populated in prepare_cloning_ctx
    // 在副本上计算新映射，准备头对象日志时再安装。
    SnapSet new_snapset;
    /// populated in complete_cloning_ctx
    // 持有新登记的克隆上下文直到提交或出错清理。
    ObjectContextRef clone_obc;
  };
  // 空指针表示无需为新克隆单独生成日志。
  std::unique_ptr<CloningContext> cloning_ctx;

  /// the clone that a ROLLBACK op copies to the head, populated in
  /// PGBackend::rollback()
  // 快照回滚读取的源克隆随事务交给后端更新缓存。
  ObjectContextRef rollback_to;

  /**
   * prepare_cloning_ctx
   *
   * If snapc contains a snap which occurred logically after the last write
   * seen by this object (see OpsExecuter::should_clone()), we first need
   * make a clone of the object at its current state.  prepare_cloning_ctx
   * primes txn with that clone operation and populates cloning_ctx with
   * an obc for the clone and a new snapset reflecting the clone.
   *
   * complete_cloning_ctx later uses the information from cloning_ctx to
   * generate a log entry and object_info versions for the clone.
   *
   * Note that this strategy differs from classic, which instead performs this
   * work at the end and reorders the transaction.  See
   * PrimaryLogPG::make_writeable
   *
   * @param snapc [in] snapc for this operation (from the client if from the
   *                   client, from the pool otherwise)
   * @param initial_obs [in] objectstate for the object at operation start
   * @param initial_snapset [in] snapset for the object at operation start
   * @param backend [in,out] interface for generating mutations
   * @param txn [out] transaction for the operation
   */
  // 在写子操作之前把克隆排入事务，保留修改前的数据。
  void prepare_cloning_ctx(
    const SnapContext& snapc,
    const ObjectState& initial_obs,
    const SnapSet& initial_snapset,
    PGBackend& backend,
    ceph::os::Transaction& txn);

  /// complete clone, populate clone_obc, return log entry
  // 为新克隆生成独立日志并推进头对象可用的版本。
  pg_log_entry_t complete_cloning_ctx();

  /**
   * should_clone
   *
   * Predicate returning whether a user write with snap context snapc
   * contains a snap which occurred prior to the most recent write
   * on the object reflected in initial_obc.
   *
   * @param initial_obc [in] obc for object to be mutated
   * @param snapc [in] snapc for this operation (from the client if from the
   *                   client, from the pool otherwise)
   */
  // 只有最新快照晚于对象已有快照序号才需要保存旧内容。
  static bool should_clone(
    const ObjectContext& initial_obc,
    const SnapContext& snapc) {
    // clone?
    // 对象还必须实际存在且未被白化，空快照列表不能访问首项。
    return initial_obc.obs.exists                       // both nominally and...
      && !initial_obc.obs.oi.is_whiteout()              // ... logically exists
      && snapc.snaps.size()                             // there are snaps
      && snapc.snaps[0] > initial_obc.ssc->snapset.seq; // existing obj is old
  }

  /**
  * update_clone_overlap
  *
  * We need to update the most recent snapshot and the overlapping
  * part of the head object for each write operation.
  */
  // 从最近克隆的共享范围中扣除头对象本次改写的字节。
  void update_clone_overlap();

private:
  // this gizmo could be wrapped in std::optional for the sake of lazy
  // initialization. we don't need it for ops that doesn't have effect
  // TODO: verify the init overhead of chunked_fifo
  // 按子操作登记顺序保存动作，提交阶段统一串行执行。
  seastar::chunked_fifo<std::unique_ptr<effect_t>> op_effects;

  // 主函数现在运行，延迟函数通过同一上下文取得准备结果。
  template <class Context, class MainFunc, class EffectFunc>
  auto with_effect_on_obc(
    Context&& ctx,
    MainFunc&& main_func,
    EffectFunc&& effect_func);

  // 执行对象类方法并核对声明权限与实际读写次数。
  call_ierrorator::future<> do_op_call(OSDOp& osd_op);
  // 按协议子类型选择订阅状态转换。
  watch_ierrorator::future<> do_op_watch(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  // 分别登记对象信息里的订阅和运行时连接。
  watch_ierrorator::future<> do_op_watch_subop_watch(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  // 只允许恢复仍有持久记录的订阅。
  watch_ierrorator::future<> do_op_watch_subop_reconnect(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  // 取消已有记录，重复取消允许成功。
  watch_ierrorator::future<> do_op_watch_subop_unwatch(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  // 检查登记及连接后立即续期。
  watch_ierrorator::future<> do_op_watch_subop_ping(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  // 从对象信息编码订阅列表，包含尚未重连的记录。
  watch_ierrorator::future<> do_op_list_watchers(
    OSDOp& osd_op,
    const ObjectState& os);
  // 先将编号编码到操作输出，延迟动作发起投递后，客户端请求才进入回包阶段。
  watch_ierrorator::future<> do_op_notify(
    OSDOp& osd_op,
    const ObjectState& os);
  // 从确认中提取订阅身份、通知编号和可选回复。
  watch_ierrorator::future<> do_op_notify_ack(
    OSDOp& osd_op,
    const ObjectState& os);
  // 比较请求指定版本与对象用户版本。
  call_errorator::future<> do_assert_ver(
    OSDOp& osd_op,
    const ObjectState& os);
  // 按版本化协议选择分片键和响应封装。
  call_errorator::future<> do_get_internal_versions(
    OSDOp& osd_op,
    const ObjectState& os,
    bool v2);

  // 非快照目录或不完整的快照映射也会触发参数错误。
  using list_snaps_ertr = read_errorator::extend<
    crimson::ct_error::invarg>;
  // 列举快照沿用请求的区间中断条件。
  using list_snaps_iertr = ::crimson::interruptible::interruptible_errorator<
    ::crimson::osd::IOInterruptCondition,
    list_snaps_ertr>;
  // 汇总各克隆对应的快照、共享区间及长度。
  list_snaps_iertr::future<> do_list_snaps(
    OSDOp& osd_op,
    const ObjectState& os,
    const SnapSet& ss);

  // 提供只读对象视图，不自动增加读计数。
  template <class Func>
  auto do_const_op(Func&& f);

  // 需计入对象类读权限检查的操作从这里进入。
  template <class Func>
  auto do_read_op(Func&& f) {
    // 在调用后端之前记下这次尝试，即使读取稍后失败。
    ++num_read;
    // TODO: pass backend as read-only
    return do_const_op(std::forward<Func>(f));
  }

  // 让属性查询使用与缓存匹配的写前存在性。
  template <class Func>
  auto do_read_attr_cache(Func&& f);

  // 快照查询同时借用对象与快照集合的只读视图。
  template <class Func>
  auto do_snapset_op(Func&& f) {
    // 遍历快照也属于一次读操作。
    ++num_read;
    return std::invoke(
      std::forward<Func>(f),
      std::as_const(obc->obs),
      std::as_const(obc->ssc->snapset));
  }

  // 首次初始化写参数时区分用户和系统变更。
  enum class modified_by {
    // 用户修改允许推进对象用户版本。
    user,
    // 系统变更单独初始化时只推进内部版本。
    sys,
  };

  // 先登记写尝试，再把可变对象与事务交给回调。
  template <class Func>
  auto do_write_op(Func&& f, modified_by m = modified_by::user);

  // 遗留操作可显式返回协议不支持错误。
  decltype(auto) dont_do_legacy_op() {
    return crimson::ct_error::operation_not_supported::make();
  }

  // 统一修正旧协议字段并检查目标存储容量。
  interruptible_errorated_future<osd_op_errorator>
  do_execute_op(OSDOp& osd_op);
  // 在通过容量检查后按操作码调用具体实现。
  interruptible_errorated_future<osd_op_errorator>
  do_execute_op_body(OSDOp& osd_op);
  // 存储归属其他核时等待远端容量结果。
  interruptible_errorated_future<osd_op_errorator>
  do_execute_op_remote_full_checked(OSDOp& osd_op);

  // 建立请求的初始状态，并在需要时预置克隆事务。
  OpsExecuter(Ref<PG> pg,
              ObjectContextRef obc,
              const OpInfo& op_info,
              abstracted_msg_t&& msg,
              crimson::net::ConnectionXcoreRef conn,
              const SnapContext& snapc);

public:
  // 把外部消息和内部请求适配到同一执行入口。
  template <class MsgT>
  OpsExecuter(Ref<PG> pg,
              ObjectContextRef obc,
              const OpInfo& op_info,
              const MsgT& msg,
              crimson::net::ConnectionXcoreRef conn,
              const SnapContext& snapc)
    : OpsExecuter(
        std::move(pg),
        std::move(obc),
        op_info,
        // 适配器借用原消息，连接则保留自己的引用。
        abstracted_msg_t{
          std::in_place_type_t<ExecutableMessagePimpl<MsgT>>{},
          &msg,
          conn},
        conn,
        snapc) {
  }

  // 完成链结束后随执行器释放队列中持有的上下文。
  ~OpsExecuter();

  // 将执行器写计数和 PG 提供的恢复动作配对。
  template <class Func>
  struct RollbackHelper;

  // 返回供 PG 退出守卫使用的回滚助手。
  template <class Func>
  RollbackHelper<Func> create_rollbacker(Func&& func);

  // 执行一个子操作，按协议决定错误是否中止整批。
  interruptible_errorated_future<osd_op_errorator>
  execute_op(OSDOp& osd_op);

  // PG 用第一项控制提交锁，客户端依次等待两项成功后才进入正常回包阶段。
  using rep_op_fut_tuple =
    std::tuple<interruptible_future<>, interruptible_future<>>;
  // 异步取得两个阶段的等待句柄，取得句柄时复制可能仍在进行。
  using rep_op_fut_t =
    interruptible_future<rep_op_fut_tuple>;
  // 由持有 PG 提交锁的调用者生成日志并移交事务。
  rep_op_fut_t flush_changes_and_submit(
    const std::vector<OSDOp>& ops,
    SnapMapper& snap_mapper,
    OSDriver& osdriver);
  // 完成头对象版本更新并保留重试所需的请求结果。
  pg_log_entry_t prepare_head_update(
    const std::vector<OSDOp>& ops,
    ceph::os::Transaction &txn);

  // 延迟建立写参数，让纯读请求省去写状态。
  void check_init_op_params(OpsExecuter::modified_by m) {
    // 已初始化时保留首次写入口选择的修改类型。
    if (!osd_op_params) {
      osd_op_params.emplace();
      // 将原始请求编号和时间关联到本次写入。
      osd_op_params->req_id = msg->get_reqid();
      osd_op_params->mtime = msg->get_mtime();
      // 只有用户修改才要求重设对象用户版本。
      osd_op_params->user_modify = (m == modified_by::user);
    }
  }

  // 返回共享对象引用，允许调用方持有上下文。
  ObjectContextRef get_obc() const {
    return obc;
  }

  // 查询当前子操作已经修改过的对象信息。
  const object_info_t &get_object_info() const {
    return obc->obs.oi;
  }
  // 以对象信息中的完整标识定位后端目标。
  const hobject_t &get_target() const {
    return get_object_info().soid;
  }

  // 访问统一消息接口，无需知道请求类型。
  const auto& get_message() const {
    return *msg;
  }

  // 汇总经过计数入口的读写尝试次数。
  size_t get_processed_rw_ops_num() const {
    return num_read + num_write;
  }

  // 返回池条带宽度，单位为字节。
  uint32_t get_pool_stripe_width() const;

  // the properties of the cluster and of the store that the object
  // classes ask for
  // 查询当前地图中在线 OSD 的特性集合。
  uint64_t get_up_osd_features() const;
  // 返回地图要求的 OSD 发行版本。
  ceph_release_t get_require_osd_release() const;
  // 读取集群要求的最低兼容客户端版本。
  ceph_release_t get_require_min_compat_client() const;
  // 异步查询后端最小分配粒度，单位为字节。
  seastar::future<uint64_t> get_store_min_alloc_size();

  // 判断是否进入过写路径，不能用事务是否为空代替。
  bool has_seen_write() const {
    return num_write > 0;
  }

  // 允许对象类操作累加本次请求统计。
  object_stat_sum_t& get_stats(){
    return delta_stats;
  }

  // 读取 PG 记录的最近用户版本。
  version_t get_last_user_version() const;

  // 失败清理前判断是否准备过新克隆。
  bool has_cloning_ctx() const {
    return cloning_ctx != nullptr;
  }

  // 提供注册表定点清理所需的克隆对象名。
  const hobject_t& get_cloning_coid() const {
    // 仅在克隆上下文仍存在时才允许解引用。
    ceph_assert(has_cloning_ctx());
    return cloning_ctx->coid;
  }

  // PG 回滚时先按克隆标识清理注册表，再释放这里暂存的克隆和快照集合。
  void reset_cloning_ctx() {
    cloning_ctx.reset();
  }

  // 从写前对象派生克隆状态并在主 PG 注册。
  ObjectContextRef prepare_clone(
    const hobject_t& coid,
    const ObjectState& initial_obs);

  // 将累计增量记入当前目标所在的 PG。
  void apply_stats();
};

// 把即时步骤和延迟步骤通过同一份任务数据连接起来。
template <class Context, class MainFunc, class EffectFunc>
auto OpsExecuter::with_effect_on_obc(
  Context&& ctx,
  MainFunc&& main_func,
  EffectFunc&& effect_func)
{
  // 去掉引用限定，让任务拥有跨越异步边界的数据。
  using context_t = std::decay_t<Context>;
  // the language offers implicit conversion to pointer-to-function for
  // lambda only when it's closureless. We enforce this restriction due
  // the fact that `flush_changes()` std::moves many executer's parts.
  // 延迟函数只能通过参数取得上下文、对象和 PG。
  using allowed_effect_func_t =
    seastar::future<> (*)(context_t&&, ObjectContextRef, Ref<PG>);
  // 禁止捕获局部引用，避免准备函数退出后回调访问失效栈帧。
  static_assert(std::is_convertible_v<EffectFunc, allowed_effect_func_t>,
                "with_effect function is not allowed to capture");
  // 每个动作独立拥有其运行所需的状态。
  struct task_t final : effect_t {
    // 即时步骤可以填充稍后消费的任务内容。
    context_t ctx;
    // 保存通过无捕获检查的延迟函数。
    EffectFunc effect_func;
    // 主事务移走对象引用后，任务仍能访问对象。
    ObjectContextRef obc;

    // 构造时接管准备上下文和对象引用。
    task_t(Context&& ctx, EffectFunc&& effect_func, ObjectContextRef obc)
       : ctx(std::move(ctx)),
         effect_func(std::move(effect_func)),
         obc(std::move(obc)) {
    }
    // 从队列调用时一次性移交各项引用。
    seastar::future<> execute(Ref<PG> pg) final {
      return std::move(effect_func)(std::move(ctx),
                                    std::move(obc),
                                    std::move(pg));
    }
  };
  // 在堆上固定任务地址，队列只移动所有权指针。
  auto task =
    std::make_unique<task_t>(std::move(ctx), std::move(effect_func), obc);
  // 先取得任务内部引用，移交指针后仍可填入结果。
  auto& ctx_ref = task->ctx;
  // 先入队再执行即时函数，此处没有单独撤销队列尾项。
  op_effects.emplace_back(std::move(task));
  // 即时结果直接传回子操作的错误处理链。
  return std::forward<MainFunc>(main_func)(ctx_ref);
}

// 助手保存 PG 提供的恢复回调，按执行器的写计数决定是否调用。
// 只在 PG 执行子操作和检查池容量期间生效，通过检查后退出守卫就会撤销。
template <class Func>
struct OpsExecuter::RollbackHelper {
  // 在执行阶段异常退出时由 PG 的退出守卫调用。
  void rollback_obc_if_modified();
  // 借用仍存活的执行器以读取写计数。
  OpsExecuter *ox;
  // 回调携带对象旧状态和克隆清理逻辑。
  Func func;
};

// 返回轻量助手，恢复动作由外层守卫决定何时触发。
template <class Func>
inline OpsExecuter::RollbackHelper<Func>
OpsExecuter::create_rollbacker(Func&& func) {
  return {this, std::forward<Func>(func)};
}

// 丢弃未提交事务后还要检查内存中的对象是否曾被修改。
template <class Func>
void OpsExecuter::RollbackHelper<Func>::rollback_obc_if_modified()
{
  // Oops, an operation had failed. do_osd_ops() altogether with
  // OpsExecuter already dropped the ObjectStore::Transaction if
  // there was any. However, this is not enough to completely
  // rollback as we gave OpsExecuter the very single copy of `obc`
  // we maintain and we did it for both reading and writing.
  // Now all modifications must be reverted.
  //
  // The conditional's purpose is to efficiently handle hot errors
  // which may appear as a result of e.g. CEPH_OSD_OP_CMPXATTR or
  // CEPH_OSD_OP_OMAP_CMP. These are read-like ops and clients
  // typically append them before any write. If OpsExecuter hasn't
  // seen any modifying operation, `obc` is supposed to be kept
  // unchanged.
  assert(ox);
  // 使用写尝试数覆盖写到一半才失败的路径。
  const auto need_rollback = ox->has_seen_write();
  crimson::get_logger(ceph_subsys_osd).debug(
    "{}: object {} got error, need_rollback={}",
    __func__,
    ox->obc->get_oid(),
    need_rollback);
  // 纯读比较失败无需重装对象状态。
  if (need_rollback) {
    // 由 PG 恢复对象与快照，并清掉准备过的克隆。
    func(ox->obc);
  }
}

// PgOpsExecuter -- a class for executing ops targeting a certain PG.
// PG 级列举直接借用消息和 PG，无需创建单对象事务或取得对象锁。
class PgOpsExecuter {
  // 列举跨越后端等待时沿用 PG 中断条件。
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      IOInterruptCondition, T>;

public:
  // 借用请求的命名空间，调用方需保留原消息。
  PgOpsExecuter(const PG& pg, const MOSDOp& msg)
    : pg(pg), m(&msg), nspace(msg.get_hobj().nspace) {
  }

  // 根据列举协议选择游标解码及过滤路径。
  interruptible_future<> execute_op(OSDOp& osd_op);

private:
  // 通过只读 PG 查询键范围与后端。
  const PG& pg;
  // 保留原消息供需要完整请求的分支读取。
  const MOSDOp* m;
  // 命名空间引用指向原消息中的对象标识。
  const std::string& nspace;
};

} // namespace crimson::osd
