// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ops_executer.h"

#include <boost/range/adaptor/filtered.hpp>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/adaptor/transformed.hpp>
#include <boost/range/algorithm_ext/push_back.hpp>
#include <boost/range/algorithm/max_element.hpp>
#include <boost/range/numeric.hpp>

#include <fmt/format.h>
#include <fmt/ostream.h>

#include <seastar/core/thread.hh>

#include "common/snap_fmt.h"
#include "crimson/common/log.h"
#include "crimson/osd/exceptions.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/watch.h"
#include "osd/ClassHandler.h"
#include "osd/SnapMapper.h"

SET_SUBSYS(osd);

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }

  // 列出需要预查目标存储容量的操作码，和后端实际分派范围分别维护。
  bool op_may_allocate(uint16_t op) {
    switch (op) {
    // 创建、数据写入、追加及指定复制操作可能需要新空间。
    case CEPH_OSD_OP_CREATE:
    case CEPH_OSD_OP_WRITE:
    case CEPH_OSD_OP_WRITEFULL:
    case CEPH_OSD_OP_WRITESAME:
    case CEPH_OSD_OP_APPEND:
    // COPY_FROM2 也列入预查范围，但进入下方分派后会落入默认分支。
    case CEPH_OSD_OP_COPY_FROM2:
      return true;
    // 其他操作绕过这层预查，仍受后续池容量策略约束。
    default:
      return false;
    }
  }
}

namespace crimson::osd {

// workaround for clang 19
// when a .cc file includes ops_executer.h but doesn't include the pg.h,
// it seems that clang++-19 can't retrieve the type hierarchy of PG, so
// that the destructor of boost::intrusive_ptr<PG> could not find the hidden
// friend of intrusive_ptr_release.
// Moving the destructor invocation of intrusive_ptr to this file could
// solve this issue.
// 在 PG 类型完整的位置释放执行器持有的引用。
OpsExecuter::~OpsExecuter() {}

// 解码对象类调用，在可中断上下文执行并检查实际访问权限。
OpsExecuter::call_ierrorator::future<> OpsExecuter::do_op_call(OSDOp& osd_op)
{
  std::string cname, mname;
  ceph::bufferlist indata;
  try {
    // 按各字段声明的字节数依次拆出类名、方法名和参数。
    auto bp = std::begin(osd_op.indata);
    bp.copy(osd_op.op.cls.class_len, cname);
    bp.copy(osd_op.op.cls.method_len, mname);
    bp.copy(osd_op.op.cls.indata_len, indata);
  // 缓冲区无法满足声明的长度时直接报参数错误。
  } catch (buffer::error&) {
    logger().warn("call unable to decode class + method + indata");
    return crimson::ct_error::invarg::make();
  }

  // NOTE: opening a class can actually result in dlopen(), and thus
  // blocking the entire reactor. Thankfully to ClassHandler's cache
  // this is supposed to be extremely infrequent.
  ClassHandler::ClassData* cls;
  // 通过类处理器取得已注册的方法集合。
  int r = ClassHandler::get_instance().open_class(cname, &cls);
  // 打开失败时先把加载错误转换成操作协议错误。
  if (r) {
    logger().warn("class {} open got {}", cname, cpp_strerror(r));
    // 找不到类时向客户端报告不支持该操作。
    if (r == -ENOENT) {
      return crimson::ct_error::operation_not_supported::make();
    // 加载策略拒绝时保留权限错误。
    } else if (r == -EPERM) {
      // propagate permission errors
      return crimson::ct_error::permission_denied::make();
    }
    // 其他加载失败统一作为输入输出错误。
    return crimson::ct_error::input_output_error::make();
  }

  // 只在成功打开的类中查找指定方法。
  ClassHandler::ClassMethod* method = cls->get_method(mname);
  // 类存在但方法缺失也视为不支持。
  if (!method) {
    logger().warn("call method {}.{} does not exist", cname, mname);
    return crimson::ct_error::operation_not_supported::make();
  }

  // 先保存方法声明，稍后与嵌套操作的实际计数对照。
  const auto flags = method->get_flags();

  // 声明可写的方法可能构造事务，先准备用户写参数。
  if (flags & CLS_METHOD_WR) {
    check_init_op_params(modified_by::user);
  }

  logger().debug("calling method {}.{}, num_read={}, num_write={}",
                 cname, mname, num_read, num_write);
  // 用调用前的计数作基线，排除同一请求更早的子操作。
  const auto prev_rd = num_read;
  const auto prev_wr = num_write;
  // 当前核的 Seastar 线程沿用请求的中断条件，回调接管输入并借用执行器。
  return interruptor::async(
    [this, method, indata=std::move(indata)]() mutable {
      ceph::bufferlist outdata;
      // 对象类回调通过这个上下文重新访问当前执行器。
      auto cls_context = reinterpret_cast<cls_method_context_t>(this);
      // 方法返回码和输出缓冲一起交回后续步骤。
      const auto ret = method->exec(cls_context, indata, outdata);
      return std::make_pair(ret, std::move(outdata));
    }
  // 在原 PG 中断条件下继续，区间变化可阻止后续结果处理。
  ).then_interruptible(
    [this, prev_rd, prev_wr, &osd_op, flags]
    (auto outcome) -> call_errorator::future<> {
      auto& [ret, outdata] = outcome;
      // 先保留方法原始结果，权限或长度校验失败时再覆盖。
      osd_op.rval = ret;

      logger().debug("do_op_call: method returned ret={}, outdata.length()={}"
                     " while num_read={}, num_write={}",
                     ret, outdata.length(), num_read, num_write);
      // 发生实际读取却未声明读权限时按方法实现错误处理。
      if (num_read > prev_rd && !(flags & CLS_METHOD_RD)) {
        logger().error("method tried to read object but is not marked RD");
        osd_op.rval = -EIO;
        return crimson::ct_error::input_output_error::make();
      }
      // 嵌套写入也必须有写声明，否则向上返回输入输出错误。
      if (num_write > prev_wr && !(flags & CLS_METHOD_WR)) {
        logger().error("method tried to update object but is not marked WR");
        osd_op.rval = -EIO;
        return crimson::ct_error::input_output_error::make();
      }
      // ceph-osd has this implemented in `PrimaryLogPG::execute_ctx`,
      // grep for `ignore_out_data`.
      using crimson::common::local_conf;
      // 只限制允许逐项返回的成功写请求，按输出字节数比较上限。
      if (op_info.allows_returnvec() &&
          op_info.may_write() &&
          ret >= 0 &&
          outdata.length() > local_conf()->osd_max_write_op_reply_len) {
        // the justification of this limit it to not inflate the pg log.
        // that's the reason why we don't worry about pure reads.
        logger().error("outdata overflow due to .length()={}, limit={}",
                       outdata.length(),
                       local_conf()->osd_max_write_op_reply_len);
        // 超限时不追加结果数据，子操作记录溢出错误。
        osd_op.rval = -EOVERFLOW;
        return crimson::ct_error::value_too_large::make();
      }
      // for write calls we never return data expect errors or RETURNVEC.
      // please refer cls/cls_hello.cc to details.
      // 普通成功写省略输出，读请求、逐项返回或方法失败时保留输出。
      if (!op_info.may_write() || op_info.allows_returnvec() || ret < 0) {
        // 记录本次输出长度并把缓冲内容转给子操作。
        osd_op.op.extent.length = outdata.length();
        osd_op.outdata.claim_append(outdata);
      }
      // 负返回码转换成携带具体错误号的错误结果。
      if (ret < 0) {
        return crimson::stateful_ec{
          std::error_code(-ret, std::generic_category()) };
      } else {
        // 非负返回值留在子操作中，允许 PG 继续执行下一项。
        return seastar::now();
      }
    }
  );
}

// 以请求中的订阅标识和连接地址构造对象信息里的登记记录。
static watch_info_t create_watch_info(const OSDOp& osd_op,
                                      const OpsExecuter::ExecutableMessage& msg,
                                      entity_addr_t peer_addr)
{
  using crimson::common::local_conf;
  // 请求超时为零时使用本核配置的默认心跳期限，单位为秒。
  const uint32_t timeout =
    osd_op.op.watch.timeout == 0 ? local_conf()->osd_client_watch_timeout
                                 : osd_op.op.watch.timeout;
  // 地址来自调用者提供的连接，实体身份另存于订阅键。
  return {
    osd_op.op.watch.cookie,
    timeout,
    peer_addr
  };
}

// 先准备对象信息变更，完成阶段再建立运行时订阅。
OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch_subop_watch(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  logger().debug("{}", __func__);
  // 用同一份上下文衔接事务准备与连接登记。
  struct connect_ctx_t {
    // 对象内用订阅 cookie 和请求实体联合定位。
    ObjectContext::watch_key_t key;
    // 保留连接直到延迟动作真正接入。
    crimson::net::ConnectionXcoreRef conn;
    // 保存生成订阅记录需要的期限和地址。
    watch_info_t info;

    // 从请求和连接提取信息，延迟动作无需再借用消息。
    connect_ctx_t(
      const OSDOp& osd_op,
      const ExecutableMessage& msg,
      crimson::net::ConnectionXcoreRef conn)
      : key(osd_op.op.watch.cookie, msg.get_reqid().name),
        conn(conn),
        info(create_watch_info(osd_op, msg, conn->get_peer_addr())) {
    }
  };

  // 将连接动作排队，同时执行持久记录的插入。
  return with_effect_on_obc(
    connect_ctx_t{ osd_op, get_message(), conn },
    [&](auto& ctx) {
      const auto& entity = ctx.key.second;
      // 仅插入新键时移动 ctx.info，重复登记保留原记录，仍会执行连接动作。
      auto [it, emplaced] =
        os.oi.watchers.try_emplace(ctx.key, std::move(ctx.info));
      // 只有新增记录才需要让事务体现这次元数据修改。
      if (emplaced) {
        logger().info("registered new watch {} by {}", it->second, entity);
        // 用空操作让事务非空，提交时才会写出对象信息。
        txn.nop();
      } else {
        logger().info("found existing watch {} by {}", it->second, entity);
      }
      return seastar::now();
    },
    // 在完成链上操作对象上下文中的运行时表。
    [](auto&& ctx, ObjectContextRef obc, Ref<PG> pg) {
      assert(pg);
      // 先按键查重，避免重连时丢失原订阅缓存的通知。
      // 区间切换后主 PG 也可能已从持久记录重建离线实例，此时直接复用。
      auto [it, emplaced] = obc->watchers.try_emplace(ctx.key, nullptr);
      // 尚无运行时实例才创建绑定当前对象与 PG 的订阅。
      if (emplaced) {
        const auto& [cookie, entity] = ctx.key;
        // 这里读取任务里的 info，未从持久表回读，新登记时该字段已作为移动源。
        it->second = crimson::osd::Watch::create(
          obc, ctx.info, entity, std::move(pg));
        logger().info("op_effect: added new watcher: {}", ctx.key);
      } else {
        logger().info("op_effect: found existing watcher: {}", ctx.key);
      }
      // 新旧实例都需接入请求连接，并等待可能的缓存重放。
      return it->second->connect(std::move(ctx.conn), true /* will_ping */);
    }
  );
}

// 重连只恢复已有订阅，不能借重连创建新的持久记录。
OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch_subop_reconnect(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  // 使用请求实体和客户端 cookie 复原原登记键。
  const entity_name_t& entity = get_message().get_reqid().name;
  const auto& cookie = osd_op.op.watch.cookie;
  // 对象信息已无对应键时返回未连接，提示重新登记。
  if (!os.oi.watchers.count(std::make_pair(cookie, entity))) {
    return crimson::ct_error::not_connected::make();
  } else {
    logger().info("found existing watch by {}", entity);
    // 复用登记路径的运行时连接步骤，已有记录不会再加入空操作。
    return do_op_watch_subop_watch(osd_op, os, txn);
  }
}

// 取消订阅时分别移除对象信息和运行时表中的同一键。
OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch_subop_unwatch(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  logger().info("{}", __func__);

  // 延迟清理只需要身份，无需保留整条请求。
  struct disconnect_ctx_t {
    // 保存将来从运行时表提取订阅所需的键。
    ObjectContext::watch_key_t key;
    // 内部超时请求也用原客户端实体及 cookie。
    disconnect_ctx_t(const OSDOp& osd_op, const ExecutableMessage& msg)
      : key(osd_op.op.watch.cookie, msg.get_reqid().name) {
    }
  };
  // 即使记录已不在对象信息中，仍安排运行时清理。
  return with_effect_on_obc(disconnect_ctx_t{ osd_op, get_message() },
    [&] (auto& ctx) {
      const auto& entity = ctx.key.second;
      // 提取成功表示本次确实改变了需要持久化的订阅集。
      if (auto nh = os.oi.watchers.extract(ctx.key); !nh.empty()) {
        logger().info("removed watch {} by {}", nh.mapped(), entity);
        // 强制进入元数据提交路径，使删除随对象信息写出。
        txn.nop();
      } else {
        logger().info("can't remove: no watch by {}", entity);
      }
      return seastar::now();
    },
    [] (auto&& ctx, ObjectContextRef obc, Ref<PG>) {
      // 先从运行时表摘除实例，后续查找不再把它当成有效订阅。
      if (auto nh = obc->watchers.extract(ctx.key); !nh.empty()) {
        // 跨越通知收尾的等待期持有已摘除的订阅。
        return seastar::do_with(std::move(nh.mapped()),
                         [ctx](auto&& watcher) {
          logger().info("op_effect: disconnect watcher {}", ctx.key);
          // 退出各通知等待集合后取消计时并解除连接登记。
          return watcher->remove();
        });
      } else {
        logger().info("op_effect: disconnect failed to find watcher {}", ctx.key);
        // 重复取消没有剩余实例可清理，按成功结束。
        return seastar::now();
      }
    });
}

// 心跳只续订当前连接，不为此单独写日志。
OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch_subop_ping(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  const entity_name_t& entity = get_message().get_reqid().name;
  const auto& cookie = osd_op.op.watch.cookie;
  // 必须同时匹配客户端和订阅编号。
  const auto key = std::make_pair(cookie, entity);

  // Note: WATCH with PING doesn't cause may_write() to return true,
  // so if there is nothing else in the transaction, this is going
  // to run do_osd_op_effects, but not write out a log entry */
  // 持久登记已消失时返回未连接。
  if (!os.oi.watchers.count(key)) {
    return crimson::ct_error::not_connected::make();
  }
  // 有记录还要查运行时实例，区分断线与未登记。
  auto it = obc->watchers.find(key);
  // 运行时缺失或已断线都报超时，不自动恢复连接。
  if (it == std::end(obc->watchers) || !it->second->is_connected()) {
    return crimson::ct_error::timed_out::make();
  }
  logger().info("found existing watch by {}", entity);
  // 当场重置订阅定时器，无需等待事务完成。
  it->second->got_ping(ceph_clock_now());
  return seastar::now();
}

// 检查对象存在性后分派订阅子协议。
OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_watch(
  OSDOp& osd_op,
  ObjectState& os,
  ceph::os::Transaction& txn)
{
  logger().debug("{}", __func__);
  // 对象不存在时所有订阅子操作都返回对象缺失。
  if (!os.exists) {
    return crimson::ct_error::enoent::make();
  }
  switch (osd_op.op.watch.op) {
    case CEPH_OSD_WATCH_OP_WATCH:
      // 普通登记允许增加持久记录。
      return do_op_watch_subop_watch(osd_op, os, txn);
    case CEPH_OSD_WATCH_OP_RECONNECT:
      // 重连先验证原订阅仍在。
      return do_op_watch_subop_reconnect(osd_op, os, txn);
    case CEPH_OSD_WATCH_OP_PING:
      // 心跳要求有可用的运行时连接。
      return do_op_watch_subop_ping(osd_op, os, txn);
    case CEPH_OSD_WATCH_OP_UNWATCH:
      // 取消同时覆盖客户端请求和内部超时请求。
      return do_op_watch_subop_unwatch(osd_op, os, txn);
    case CEPH_OSD_WATCH_OP_LEGACY_WATCH:
      logger().warn("ignoring CEPH_OSD_WATCH_OP_LEGACY_WATCH");
      // 旧版登记方式在这里按参数错误拒绝。
      return crimson::ct_error::invarg::make();
  }
  logger().warn("unrecognized WATCH subop: {}", osd_op.op.watch.op);
  // 未知子类型同样不能进入变更流程。
  return crimson::ct_error::invarg::make();
}

// 将请求地图纪元左移三十二位后与递增计数按位合并。
static uint64_t get_next_notify_id(epoch_t e)
{
  // FIXME
  // 计数器是函数静态量，代码没有按分片拆分或显式加锁。
  static std::uint64_t next_notify_id = 0;
  return (((uint64_t)e) << 32) | ((uint64_t)(next_notify_id++));
}

// 准备通知编号和载荷，在完成阶段枚举运行时订阅。
OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_notify(
  OSDOp& osd_op,
  const ObjectState& os)
{
  logger().debug("{}, msg epoch: {}", __func__, get_message().get_map_epoch());

  // 对象不存在时不创建通知任务。
  if (!os.exists) {
    return crimson::ct_error::enoent::make();
  }
  // 保存发起端信息，完成事件仍沿原连接回送。
  struct notify_ctx_t {
    // 对应通知发起者，与各订阅者的连接分开持有。
    crimson::net::ConnectionXcoreRef conn;
    // 即时步骤填入通知编号、期限、cookie 和载荷。
    notify_info_t ninfo;
    // 消息携带发起客户端的数字编号。
    const uint64_t client_gid;
    // 使用发起消息的纪元生成编号。
    const epoch_t epoch;

    // 从消息复制所需身份，后续投递不再读取原请求。
    notify_ctx_t(const ExecutableMessage& msg,
                 crimson::net::ConnectionXcoreRef conn)
      : conn(conn),
        client_gid(msg.get_reqid().name.num()),
        epoch(msg.get_map_epoch()) {
    }
  };
  // 将即时编码编号与稍后的通知投递分开。
  return with_effect_on_obc(
    notify_ctx_t{ get_message(), conn },
    [&](auto& ctx) {
      try {
        auto bp = osd_op.indata.cbegin();
        // 先消费兼容字段，再解码等待秒数和通知内容。
        uint32_t ver; // obsolete
        ceph::decode(ver, bp);
        ceph::decode(ctx.ninfo.timeout, bp);
        ceph::decode(ctx.ninfo.bl, bp);
      // 解码失败时将超时置零，走默认值分支。
      } catch (const buffer::error&) {
        ctx.ninfo.timeout = 0;
      }
      // 显式零值也使用本核配置的默认通知期限。
      if (!ctx.ninfo.timeout) {
        using crimson::common::local_conf;
        ctx.ninfo.timeout = local_conf()->osd_default_notify_timeout;
      }
      // 编号用于匹配后续确认，cookie 用于发起端匹配完成事件。
      ctx.ninfo.notify_id = get_next_notify_id(ctx.epoch);
      ctx.ninfo.cookie = osd_op.op.notify.cookie;
      // return our unique notify id to the client
      // 操作响应只写编号，汇总回复另由完成事件传送。
      ceph::encode(ctx.ninfo.notify_id, osd_op.outdata);
      return seastar::now();
    },
    [](auto&& ctx, ObjectContextRef obc, Ref<PG>) {
      // 延迟动作执行时再从对象上下文取订阅实例。
      auto alive_watchers = obc->watchers | boost::adaptors::map_values
        | boost::adaptors::filtered(
          [] (const auto& w) {
            // FIXME: filter as for the `is_ping` in `Watch::start_notify`
            // 当前存活检查固定为真，离线订阅也会进入缓存路径。
            return w->is_alive();
          });
      // 传入订阅范围及此时的对象用户版本，无人订阅时直接回送完成事件。
      return crimson::osd::Notify::create_n_propagate(
        std::begin(alive_watchers),
        std::end(alive_watchers),
        std::move(ctx.conn),
        ctx.ninfo,
        ctx.client_gid,
        obc->obs.oi.user_version);
    }
  );
}

// 从对象信息构建订阅列表，结果不依赖当前连接是否在线。
OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_list_watchers(
  OSDOp& osd_op,
  const ObjectState& os)
{
  logger().debug("{}", __func__);

  obj_list_watch_response_t response;
  // 每个持久登记键生成一个客户端可见的条目。
  for (const auto& [key, info] : os.oi.watchers) {
    logger().debug("{}: key cookie={}, entity={}",
                   __func__, key.first, key.second);
    // 记录中的 cookie 必须匹配索引键，且实体必须是客户端。
    assert(key.first == info.cookie);
    assert(key.second.is_client());
    // 返回实体、订阅标识、超时秒数及登记地址。
    response.entries.emplace_back(watch_item_t{
      key.second, info.cookie, info.timeout_seconds, info.addr});
  }
  // 采用请求声明的特性编码列表。
  response.encode(osd_op.outdata, get_message().get_features());
  return watch_ierrorator::now();
}

// 解析通知确认，再在完成链中交给身份匹配的订阅。
OpsExecuter::watch_ierrorator::future<> OpsExecuter::do_op_notify_ack(
  OSDOp& osd_op,
  const ObjectState& os)
{
  logger().debug("{}", __func__);

  // 延迟匹配所需的数据都由任务持有。
  struct notifyack_ctx_t {
    // 从请求身份限定回复方，避免仅按 cookie 匹配。
    const entity_name_t entity;
    // 标识该实体下的目标订阅。
    uint64_t watch_cookie;
    // 定位订阅内正在等待的通知。
    uint64_t notify_id;
    // 可选的确认载荷随任务保留。
    ceph::bufferlist reply_bl;

    // 订阅实体采用请求编号中的来源。
    notifyack_ctx_t(const ExecutableMessage& msg)
      : entity(msg.get_reqid().name) {
    }
  };
  // 即时步骤解码输入，延迟步骤再遍历订阅。
  return with_effect_on_obc(notifyack_ctx_t{ get_message() },
    [&] (auto& ctx) -> watch_errorator::future<> {
      try {
        auto bp = osd_op.indata.cbegin();
        // 通知编号在前，订阅 cookie 在后。
        ceph::decode(ctx.notify_id, bp);
        ceph::decode(ctx.watch_cookie, bp);
        // 没有尾部数据时允许空回复。
        if (!bp.end()) {
          ceph::decode(ctx.reply_bl, bp);
        }
      // 必需字段或附带缓冲解码失败时返回参数错误。
      } catch (const buffer::error&) {
        // here we behave differently than ceph-osd. For historical reasons,
        // it falls back to using `osd_op.op.watch.cookie` as `ctx.notify_id`.
        // crimson just returns EINVAL if the data cannot be decoded.
        // 此处不回退到旧版 cookie，若 FAILOK 放过错误，先前入队的动作仍在。
        return crimson::ct_error::invarg::make();
      }
      return watch_errorator::now();
    },
    [] (auto&& ctx, ObjectContextRef obc, Ref<PG>) {
      logger().info("notify_ack watch_cookie={}, notify_id={}",
                    ctx.watch_cookie, ctx.notify_id);
      // 逐个检查当前订阅，找不到匹配项时遍历自然结束。
      return seastar::do_for_each(obc->watchers,
        [ctx=std::move(ctx)] (auto& kv) {
          const auto& [key, watchp] = kv;
          // 约束表值为共享订阅引用，回调通过它访问运行时状态。
          static_assert(
            std::is_same_v<std::decay_t<decltype(watchp)>,
                           seastar::shared_ptr<crimson::osd::Watch>>);
          auto& [cookie, entity] = key;
          // 其他实体即使复用相同 cookie 也跳过。
          if (ctx.entity != entity) {
            logger().debug("skipping watch {}; entity name {} != {}",
                           key, entity, ctx.entity);
            return seastar::now();
          }
          // 同一实体的其他订阅不能消费这份确认。
          if (ctx.watch_cookie != cookie) {
            logger().debug("skipping watch {}; cookie {} != {}",
                           key, ctx.watch_cookie, cookie);
            return seastar::now();
          }
          logger().info("acking notify on watch {}", key);
          // 两部分身份都匹配后才按通知编号提交回复。
          return watchp->notify_ack(ctx.notify_id, ctx.reply_bl);
        });
  });
}

// Defined here because there is a circular dependency between OpsExecuter and PG
// 给不需要修改对象状态的操作提供当前后端与只读视图。
template <class Func>
auto OpsExecuter::do_const_op(Func&& f) {
  // TODO: pass backend as read-only
  return std::forward<Func>(f)(pg->get_backend(), std::as_const(obc->obs));
}

// 属性查询使用请求开始时的存在性，匹配尚未更新的缓存。
template <class Func>
auto OpsExecuter::do_read_attr_cache(Func&& f) {
  // 即使缓存命中也算一次读尝试。
  ++num_read;
  // TODO: pass backend as read-only
  // 把缓存、对象名及原始存在性一起交给属性操作。
  return std::invoke(
    std::forward<Func>(f),
    pg->get_backend(),
    std::as_const(obc->attr_cache),
    obc->obs.oi.soid,
    initial_obs_exists);
}

// Defined here because there is a circular dependency between OpsExecuter and PG
// 所有写回调共用当前对象和同一份未提交事务。
template <class Func>
auto OpsExecuter::do_write_op(Func&& f, OpsExecuter::modified_by m) {
  // 先计数，使回调中途失败也能触发内存恢复。
  ++num_write;
  // 仅首次写入建立请求级参数。
  check_init_op_params(m);
  // 后端可同步修改共享对象并向事务追加操作。
  return std::forward<Func>(f)(pg->get_backend(), obc->obs, txn);
}
// 按用户可见版本检验调用方的前置条件。
OpsExecuter::call_errorator::future<> OpsExecuter::do_assert_ver(
  OSDOp& osd_op,
  const ObjectState& os)
{
  // 零不是可接受的断言版本。
  if (!osd_op.op.assert_ver.ver) {
    return crimson::ct_error::invarg::make();
  // 目标落后于对象时报告范围错误。
  } else if (osd_op.op.assert_ver.ver < os.oi.user_version) {
    return crimson::ct_error::erange::make();
  // 目标超前于对象时报告数值过大。
  } else if (osd_op.op.assert_ver.ver > os.oi.user_version) {
    return crimson::ct_error::value_too_large::make();
  }
  // 只有非零且相等的版本能通过。
  return seastar::now();
}

// as the classic PrimaryLogPG::get_internal_versions{,_v2}()
// 按池类型、PG 角色与请求格式返回内部版本。
OpsExecuter::call_errorator::future<> OpsExecuter::do_get_internal_versions(
  OSDOp& osd_op,
  const ObjectState& os,
  bool v2)
{
  // 没有对象就无法提供分片版本。
  if (!os.exists) {
    return crimson::ct_error::enoent::make();
  }
  const pg_pool_t& pool = pg->get_pool();
  std::map<shard_id_t, eversion_t> versions;
  // 纠删码池的新版查询以及主分片的旧版查询从对象信息取分片版本。
  if (pool.is_erasure() && (v2 || pg->is_primary())) {
    versions = os.oi.get_shard_versions(pool);
  } else if (v2) {
    // 其余新版查询用无分片标识表示对象版本。
    versions[shard_id_t::NO_SHARD] = os.oi.version;
  } else {
    // 旧版回退路径使用当前 PG 的分片号。
    versions[pg->get_pg_whoami().shard] = os.oi.version;
  }
  // 新版增加响应结构封装，旧版直接编码映射。
  if (v2) {
    encode(internal_versions_v2_response_t{versions}, osd_op.outdata);
  } else {
    encode(versions, osd_op.outdata);
  }
  return seastar::now();
}

// 依据快照集合重建克隆列表，任何缺失的配套映射都会使查询失败。
OpsExecuter::list_snaps_iertr::future<> OpsExecuter::do_list_snaps(
  OSDOp& osd_op,
  const ObjectState& os,
  const SnapSet& ss)
{
  // 只有快照目录目标允许列举对象的快照。
  if (msg->get_snapid() != CEPH_SNAPDIR) {
    logger().debug("LIST_SNAPS with incorrect context");
    return crimson::ct_error::invarg::make();
  }

  obj_list_snap_response_t resp;
  // 为全部历史克隆及可能存在的头对象预留空间。
  resp.clones.reserve(ss.clones.size() + 1);
  // 按快照集合中的克隆顺序逐项组装结果。
  for (auto &clone: ss.clones) {
    clone_info ci;
    ci.cloneid = clone;

    {
      // 查找该克隆实际代表的快照编号集合。
      auto p = ss.clone_snaps.find(clone);
      // 缺少快照归属时拒绝返回不完整的列表。
      if (p == ss.clone_snaps.end()) {
	logger().error(
	  "OpsExecuter::do_list_snaps: {} has inconsistent "
	  "clone_snaps, missing clone {}",
	  os.oi.soid,
	  clone);
	return crimson::ct_error::invarg::make();
      }
      // 逆序复制内部快照列表，转换成应答要求的顺序。
      ci.snaps.reserve(p->second.size());
      ci.snaps.insert(ci.snaps.end(), p->second.rbegin(), p->second.rend());
    }

    {
      // 取该克隆与后继版本仍共享的字节区间。
      auto p = ss.clone_overlap.find(clone);
      // 缺少区间记录与存在空区间含义不同，前者报错。
      if (p == ss.clone_overlap.end()) {
	logger().error(
	  "OpsExecuter::do_list_snaps: {} has inconsistent "
	  "clone_overlap, missing clone {}",
	  os.oi.soid,
	  clone);
	return crimson::ct_error::invarg::make();
      }
      // 按区间个数预留并复制重叠范围。
      ci.overlap.reserve(p->second.num_intervals());
      ci.overlap.insert(ci.overlap.end(), p->second.begin(), p->second.end());
    }

    {
      // 每个历史克隆都有自己的字节长度。
      auto p = ss.clone_size.find(clone);
      // 缺失长度时不能用当前头对象大小代替。
      if (p == ss.clone_size.end()) {
	logger().error(
	  "OpsExecuter::do_list_snaps: {} has inconsistent "
	  "clone_size, missing clone {}",
	  os.oi.soid,
	  clone);
	return crimson::ct_error::invarg::make();
      }
      ci.size = p->second;
    }
    // 三种映射均齐全后才追加该克隆。
    resp.clones.push_back(std::move(ci));
  }

  // 头对象未白化时用无快照标识追加当前长度。
  if (!os.oi.is_whiteout()) {
    clone_info ci;
    ci.cloneid = CEPH_NOSNAP;
    ci.size = os.oi.size;
    resp.clones.push_back(std::move(ci));
  }
  // 返回快照集合序号，供客户端识别这份视图。
  resp.seq = ss.seq;
  logger().error(
    "OpsExecuter::do_list_snaps: {}, resp.clones.size(): {}",
    os.oi.soid,
    resp.clones.size());
  // 完整组装后一次性编码，避免中途失败输出部分结果。
  resp.encode(osd_op.outdata);
  return read_ierrorator::now();
}

// 将单项业务错误写回请求，并决定 PG 是否继续执行后续子操作。
OpsExecuter::interruptible_errorated_future<OpsExecuter::osd_op_errorator>
OpsExecuter::execute_op(OSDOp& osd_op)
{
  // 只在可中断错误链中转换业务结果，区间变化由外层请求处理。
  return do_execute_op(osd_op).handle_error_interruptible(
    osd_op_errorator::all_same_way([&osd_op](auto e, auto&& e_raw)
      -> OpsExecuter::osd_op_errorator::future<> {
        // All ops except for CMPEXT should have rval set to -e.value(),
        // CMPEXT sets rval itself and shouldn't be overridden.
        // 比较失败时保留后端已写入的差异位置，其他错误改为负错误号。
        if (e.value() != ct_error::cmp_fail_error_value) {
          osd_op.rval = -e.value();
        }
        // 允许失败只放过普通错误，要求重试或仍在进行的结果必须传播。
        if ((osd_op.op.flags & CEPH_OSD_OP_FLAG_FAILOK) &&
	  e.value() != EAGAIN && e.value() != EINPROGRESS) {
          // 保留单项返回码，但让顺序执行循环进入下一项。
          return osd_op_errorator::now();
        } else {
          // 将原始错误交还 PG，使执行阶段的退出守卫有机会恢复对象。
          return std::move(e_raw);
	}
      }));
}

// PG 与存储不在同一核时异步核对实际目标的容量。
OpsExecuter::interruptible_errorated_future<OpsExecuter::osd_op_errorator>
OpsExecuter::do_execute_op_remote_full_checked(OSDOp& osd_op)
{
  // This reactor does not host the SeaStore shard. Asking it locally hits
  // an inactive shard and aborts in get_sharded_store(). Query the reactor
  // that owns the PG's data, then continue on this reactor.
  // 等待所属核回答期间，PG 区间变化或停止可以中断此链。
  if (co_await interruptor::make_interruptible(pg->is_store_full())) {
    logger().debug(
      "handling op {} on object {}: store full, returning EAGAIN",
      ceph_osd_op_name(osd_op.op.op),
      get_target());
    // 已满时让客户端重试，避免继续向事务追加该项数据写。
    // 客户端路径不为此错误提交失败日志，必要时先同步较新的地图再回错。
    co_await interruptible_errorated_future<osd_op_errorator>(
      crimson::ct_error::eagain::make());
    co_return;
  }
  // 远端确认未满后才进入操作分派。
  co_await do_execute_op_body(osd_op);
}

// 在执行每个子操作前兼容旧截断字段并检查存储空间。
OpsExecuter::interruptible_errorated_future<OpsExecuter::osd_op_errorator>
OpsExecuter::do_execute_op(OSDOp& osd_op)
{
  // TODO: dispatch via call table?
  // TODO: we might want to find a way to unify both input and output
  // of each op.
  logger().debug(
    "handling op {} on object {}",
    ceph_osd_op_name(osd_op.op.op),
    get_target());
  // alter a -1 truncate to a 0 truncate, taken from
  // PrimaryLogPG::do_osd_ops(). cephfs sends truncate_seq 1 and
  // truncate_size -1 for a file that was never truncated.
  // 只对使用区间字段且带有从未截断哨兵组合的操作改写参数。
  if (ceph_osd_op& op = osd_op.op;
      ceph_osd_op_uses_extent(op.op) &&
      op.extent.truncate_seq == 1 &&
      op.extent.truncate_size == (-1ULL)) {
    // 将全一的截断大小和初始序号一起归零。
    op.extent.truncate_size = 0;
    op.extent.truncate_seq = 0;
  }
  // Best-effort capacity gate (failsafe): drop data-allocating ops before a
  // transaction is created if the store that will receive the write is full.
  // This is Crimson's analog to classic's osd_failsafe_full_ratio check
  // (PrimaryLogPG::do_op()), preventing allocator exhaustion assert aborts
  // when the store fills before the monitor's pool FLAG_FULL has propagated.
  // We reply -EAGAIN so the client resends, matching both classic's silent
  // drop and Crimson's own mon-driven full path (PG::run_executer, pg.cc).
  //
  // When crimson has more reactors than seastore shards, the PG runs on an
  // alien reactor whose local store shard is inactive. Fullness lives on the
  // owning reactor; resident_store_full() is nullopt in that case.
  // FULL_TRY 跳过存储预查，FULL_FORCE 单独出现时仍要检查。
  // PG 随后还会对字节数或对象数净增的请求检查池满标志，FULL_TRY 仍可能收到配额或空间错误。
  if (op_may_allocate(osd_op.op.op) &&
      !get_message().has_flag(CEPH_OSD_FLAG_FULL_TRY)) {
    // 可在本核取得容量状态时直接使用，空可选值表示需要跨核查询。
    if (auto full = pg->resident_store_full()) {
      // 本核明确已满就返回重试错误，不能被允许失败标志吞掉。
      if (*full) {
        logger().debug(
          "handling op {} on object {}: store full, returning EAGAIN",
          ceph_osd_op_name(osd_op.op.op),
          get_target());
        return crimson::ct_error::eagain::make();
      }
    } else {
      // PG 所属核未承载该存储时，不能把缺失状态当作未满。
      return do_execute_op_remote_full_checked(osd_op);
    }
  }
  // 本地未满或不需预查时直接分派。
  return do_execute_op_body(osd_op);
}

namespace {
// 只允许不会要求重放额外属性变更的操作使用元数据缓存捷径。
constexpr bool is_pure_data_or_read_op(uint16_t op) {
  switch (op) {
  // 这些读操作和数据变更可沿用已有属性缓存。
  case CEPH_OSD_OP_READ:
  case CEPH_OSD_OP_SYNC_READ:
  case CEPH_OSD_OP_SPARSE_READ:
  case CEPH_OSD_OP_CHECKSUM:
  case CEPH_OSD_OP_CMPEXT:
  case CEPH_OSD_OP_STAT:
  case CEPH_OSD_OP_WRITE:
  case CEPH_OSD_OP_WRITEFULL:
  case CEPH_OSD_OP_APPEND:
  case CEPH_OSD_OP_ZERO:
  case CEPH_OSD_OP_TRUNCATE:
  case CEPH_OSD_OP_SETALLOCHINT:
    return true;
  // 未列出的操作保守地要求后端检查完整事务。
  default:
    return false;
  }
}
} // anonymous namespace

// 将同一请求的各项操作接入后端或对象级协议处理。
OpsExecuter::interruptible_errorated_future<OpsExecuter::osd_op_errorator>
OpsExecuter::do_execute_op_body(OSDOp& osd_op)
{
  // 任一项超出白名单即关闭整批快速路径，后续普通写不会重开。
  if (!is_pure_data_or_read_op(osd_op.op.op)) {
    attr_cache_fast_path = false;
  }
  // 按子操作码选择读写计数入口和事务参与方式。
  switch (const ceph_osd_op& op = osd_op.op; op.op) {

  case CEPH_OSD_OP_SYNC_READ:
    // 同步读沿用普通读的后端路径。
    [[fallthrough]];
  case CEPH_OSD_OP_READ:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      // 后端按请求范围填充输出并累计读统计。
      return backend.read(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_SPARSE_READ:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      // 稀疏读还需返回实际数据所在的区间。
      return backend.sparse_read(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_CHECKSUM:
    return do_read_op([&osd_op](auto& backend, const auto& os) {
      // 按操作参数计算目标范围的校验值。
      return backend.checksum(os, osd_op);
    });
  case CEPH_OSD_OP_CMPEXT:
    return do_read_op([&osd_op](auto& backend, const auto& os) {
      // 比较指定字节范围，失配位置由后端记录到本项返回码。
      return backend.cmp_ext(os, osd_op);
    });
  case CEPH_OSD_OP_GETXATTR:
    // 读取单个属性时沿用提交前缓存对应的存在性。
    return do_read_attr_cache([this, &osd_op](auto& backend,
					      const auto& attr_cache,
					      const auto& soid,
					      bool exists) {
      // 将对象标识与属性视图一起交给后端查值。
      return backend.getxattr(soid, exists, attr_cache, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_GETXATTRS:
    // 枚举属性同样使用请求开始时的缓存。
    return do_read_attr_cache([this, &osd_op](auto& backend,
					      const auto& attr_cache,
					      const auto& soid,
					      bool exists) {
      // 后端负责筛选并编码可返回的属性。
      return backend.get_xattrs(soid, exists, attr_cache, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_CMPXATTR:
    // 属性比较使用写前视图，可作为后续写入的前置条件。
    return do_read_attr_cache([this, &osd_op](auto& backend,
					      const auto& attr_cache,
					      const auto& soid,
					      bool exists) {
      // 比较结果进入统一的单项错误处理。
      return backend.cmp_xattr(soid, exists, attr_cache, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_RMXATTR:
    return do_write_op([&osd_op](auto& backend, auto& os, auto& txn) {
      // 删除属性记入事务，缓存更新留给提交阶段。
      return backend.rm_xattr(os, osd_op, txn);
    });
  case CEPH_OSD_OP_CREATE:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 根据创建标志处理已有对象并累计对象统计。
      return backend.create(os, osd_op, txn, delta_stats);
    });
  case CEPH_OSD_OP_WRITE:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 区间写共享请求的修改范围，后续据此更新克隆重叠。
      return backend.write(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_WRITESAME:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 按目标长度重复写入给定数据模式。
      return backend.write_same(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_WRITEFULL:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 整体覆盖由后端同时处理原对象长度变化。
      return backend.writefull(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_ROLLBACK:
    return do_write_op([this, &head=obc, &osd_op](
      auto& backend, auto& os, auto& txn) {
      // 快照回滚必须能访问头对象关联的快照集合。
      ceph_assert(obc->ssc);
      // 后端借助加载器定位源克隆，并将源上下文留给提交阶段。
      return backend.rollback(os, obc->ssc->snapset,
			      osd_op, txn, *osd_op_params, delta_stats,
                              head, pg->obc_loader, snapc, rollback_to);
    });
  case CEPH_OSD_OP_APPEND:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 追加位置由后端根据当前对象长度确定。
      return backend.append(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_TRIMTRUNC:
    // a trimtrunc is a truncate to truncate_size, taken from
    // PrimaryLogPG::do_osd_ops(). the mds sends it for every object of a
    // file it truncates (Filer::truncate()).
    // 将目标字节长度放入普通截断读取的偏移字段。
    osd_op.op.extent.offset = osd_op.op.extent.truncate_size;
    [[fallthrough]];
  case CEPH_OSD_OP_TRUNCATE:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // FIXME: rework needed. Move this out to do_write_op(), introduce
      // do_write_op_no_user_modify()...
      // 截断与其他写操作共用修改范围和统计增量。
      return backend.truncate(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_ZERO:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 把指定范围清零产生的变化纳入同一事务。
      return backend.zero(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_SETALLOCHINT:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 分配提示也经写路径提交，交由后端解释提示参数。
      return backend.set_allochint(os, osd_op, txn, delta_stats);
    });
  case CEPH_OSD_OP_SETXATTR:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 更新扩展属性后需由后端按事务刷新缓存。
      return backend.setxattr(os, osd_op, txn, delta_stats);
    });
  case CEPH_OSD_OP_DELETE:
  {
    // 默认执行实际删除，快照引用可能要求留下白化记录。
    bool whiteout = false;
    // 已有克隆或写方含更新快照时需要保留头对象的快照信息。
    if (should_whiteout(obc->ssc->snapset, snapc)) {  // existing obj is old
      logger().debug("{} has or will have clones, will whiteout {}",
                     __func__, obc->obs.oi.soid);
      whiteout = true;
    }
    // 把白化选择传给写回调，删除与订阅清理分阶段执行。
    return do_write_op([this, whiteout](
      auto& backend, auto& os, auto& txn) {
      // 清理所需的订阅都在对象上下文中，无需额外载荷。
      struct emptyctx_t {};
      // 即时准备删除，待完成链再移除运行时订阅。
      return with_effect_on_obc(
	emptyctx_t{},
	[&](auto &ctx) {
	  int num_bytes = 0;
	  // Calculate num_bytes to be removed
	  // 历史克隆只扣除由它独占的字节。
	  if (obc->obs.oi.soid.is_snap()) {
	    // 计算独占量前必须有该克隆的重叠记录。
	    ceph_assert(obc->ssc->snapset.clone_overlap.count(
			  obc->obs.oi.soid.snap));
	    // 从快照集合取得扣除共享区间后的长度。
	    num_bytes = obc->ssc->snapset.get_clone_bytes(
	      obc->obs.oi.soid.snap);
	  } else {
	    // 头对象按当前逻辑字节数计入删除。
	    num_bytes = obc->obs.oi.size;
	  }
	  // 将删除形式及统计长度一起交给后端。
	  return backend.remove(os, txn, *osd_op_params,
				delta_stats, whiteout, num_bytes);
	},
	[](auto &&ctx, ObjectContextRef obc, Ref<PG>) {
	  // 逐个等待订阅退出通知集合，跨核注销由各订阅自行发起，无需等它返回。
	  return seastar::do_for_each(
	    obc->watchers,
	    [](auto &p) { return p.second->remove(); }
	  ).then([obc] {
	    // 所有移除操作成功后才清空运行时表。
	    obc->watchers.clear();
	    return seastar::now();
	  });
	});
    });
  }
  case CEPH_OSD_OP_CALL:
    // 对象类可重新进入读写入口，因此单独核查调用前后的计数。
    return this->do_op_call(osd_op);
  case CEPH_OSD_OP_STAT:
    // note: stat does not require RD
    // 查询对象状态只取只读视图，不经过读计数包装。
    return do_const_op([this, &osd_op] (/* const */auto& backend, const auto& os) {
      // 后端将状态编码到输出并更新统计。
      return backend.stat(os, osd_op, delta_stats);
    });

  case CEPH_OSD_OP_TMAPPUT:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 整体写入旧式映射，记入对象数据变更。
      return backend.tmapput(os, osd_op, txn, delta_stats, *osd_op_params);
    });
  case CEPH_OSD_OP_TMAPUP:
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto &txn) {
      // 增量修改旧式映射时共享本请求的写参数。
      return backend.tmapup(os, osd_op, txn, delta_stats, *osd_op_params);
    });
  case CEPH_OSD_OP_TMAPGET:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      // 读取旧式映射内容并计入读统计。
      return backend.tmapget(os, osd_op, delta_stats);
    });

  // OMAP
  case CEPH_OSD_OP_OMAPGETKEYS:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      // 只列出对象映射的键。
      return backend.omap_get_keys(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAPGETVALS:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      // 按请求范围列出键和值。
      return backend.omap_get_vals(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAP_CMP:
    return  do_read_op([this, &osd_op](auto& backend, const auto& os) {
      // 比较映射内容，失败由统一入口决定是否终止后续操作。
      return backend.omap_cmp(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAPGETHEADER:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      // 读取映射头时另传对象上下文中的只读头缓存。
      return backend.omap_get_header(
	os, std::as_const(obc->omap_header), osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAPGETVALSBYKEYS:
    return do_read_op([this, &osd_op](auto& backend, const auto& os) {
      // 只返回请求指定键对应的映射内容。
      return backend.omap_get_vals_by_keys(os, osd_op, delta_stats);
    });
  case CEPH_OSD_OP_OMAPSETVALS:
    // 池不支持对象映射时拒绝写键值，不进入写回调。
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 将键值更新并入当前事务。
      return backend.omap_set_vals(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_OMAPSETHEADER:
    // 写映射头之前同样要求池具备映射能力。
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 由后端记录头部变更，供提交阶段刷新缓存。
      return backend.omap_set_header(os, osd_op, txn, *osd_op_params,
        delta_stats);
    });
  case CEPH_OSD_OP_OMAPRMKEYRANGE:
    // 不支持映射的池不能执行区间删除。
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 按请求给出的键区间删除，无需逐键构造子操作。
      return backend.omap_remove_range(os, osd_op, txn, delta_stats);
    });
  case CEPH_OSD_OP_OMAPRMKEYS:
    // 删除指定键之前先检查池能力。
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([&osd_op, this](auto& backend, auto& os, auto& txn) {
      // 后端解析键集合并将删除记入事务。
      return backend.omap_remove_key(os, osd_op, txn, *osd_op_params, delta_stats);
    });
  case CEPH_OSD_OP_OMAPCLEAR:
    // 整体清空也必须通过池的映射能力检查。
    if (!pg->get_pgpool().info.supports_omap()) {
      return crimson::ct_error::operation_not_supported::make();
    }
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 清空映射时同步维护对象状态和统计增量。
      return backend.omap_clear(os, osd_op, txn, *osd_op_params, delta_stats);
    });

  // watch/notify
  case CEPH_OSD_OP_WATCH:
    // 订阅走系统写入口，单独的心跳虽增加写计数却不会因此生成事务日志。
    return do_write_op([this, &osd_op](auto& backend, auto& os, auto& txn) {
      // 在同一个对象状态上区分登记、重连、心跳和取消。
      return do_op_watch(osd_op, os, txn);
    }, modified_by::sys);
  case CEPH_OSD_OP_LIST_WATCHERS:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      // 按对象信息列举登记，无需查询远端连接。
      return do_op_list_watchers(osd_op, os);
    });
  case CEPH_OSD_OP_NOTIFY:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      // 通知按读操作计数，实际投递交给延迟动作。
      return do_op_notify(osd_op, os);
    });
  case CEPH_OSD_OP_NOTIFY_ACK:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      // 确认也不改持久对象，由动作队列更新等待集合。
      return do_op_notify_ack(osd_op, os);
    });
  case CEPH_OSD_OP_ASSERT_VER:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      // 仅比较用户版本，失败可阻止后续写入。
      return do_assert_ver(osd_op, os);
    });
  case CEPH_OSD_OP_GET_INTERNAL_VERSIONS:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      // 旧格式直接返回分片版本映射。
      return do_get_internal_versions(osd_op, os, false);
    });
  case CEPH_OSD_OP_GET_INTERNAL_VERSIONS_V2:
    return do_read_op([this, &osd_op](auto&, const auto& os) {
      // 新格式使用版本化响应，并调整分片选择。
      return do_get_internal_versions(osd_op, os, true);
    });
  case CEPH_OSD_OP_LIST_SNAPS:
    return do_snapset_op([this, &osd_op](const auto &os, const auto &ss) {
      // 一并读取对象与快照集合以组装克隆列表。
      return do_list_snaps(osd_op, os, ss);
    });

  default:
    logger().warn("unknown op {}", ceph_osd_op_name(op.op));
    // 未覆盖的操作码抛出运行时异常，不进入普通错误码转换。
    throw std::runtime_error(
      fmt::format("op '{}' not supported", ceph_osd_op_name(op.op)));
  }
}

// 在 PG 提交锁内生成有序日志，分别交回提交和最终完成的等待句柄。
OpsExecuter::rep_op_fut_t
OpsExecuter::flush_changes_and_submit(
  const std::vector<OSDOp>& ops,
  SnapMapper& snap_mapper,
  OSDriver& osdriver)
{
  // 以事务是否非空决定是否提交，不能仅看写计数或写参数。
  const bool want_mutate = !txn.empty();
  // osd_op_params are instantiated by every wr-like operation.
  // 一旦有事务变更，就必须能取到生成日志所需的参数。
  assert(osd_op_params || !want_mutate);
  assert(obc);

  // 空事务默认两个阶段都就绪，后面仍可能追加延迟动作。
  auto submitted = interruptor::now();
  auto all_completed = interruptor::now();

  // 已预置克隆就必须连同事务提交。
  if (cloning_ctx) {
    ceph_assert(want_mutate);
  }

  // 只有实际变更才在提交锁保护下分配版本。
  if (want_mutate) {
    // 以 PG 当前下一版本为起点，避免其他对象的提交插入日志序列。
    // 这把 PG 级锁串行化不同对象的版本分配和提交，不能由单个对象的锁替代。
    osd_op_params->at_version = pg->get_next_version();
    // 保存裁剪与提交水位，PG 提交前还会刷新裁剪边界。
    osd_op_params->pg_trim_to = pg->get_pg_trim_to();
    osd_op_params->pg_committed_to = pg->get_pg_committed_to();
    // 携带提交前的完整版本水位供后端完成写入时使用。
    osd_op_params->last_complete = pg->get_info().last_complete;

    std::vector<pg_log_entry_t> log_entries;

    // 新克隆必须先占一个日志版本，随后才轮到头对象。
    if (cloning_ctx) {
      log_entries.emplace_back(complete_cloning_ctx());
    }

    // 生成头对象日志时一起修正共享字节和对象元数据。
    log_entries.emplace_back(prepare_head_update(ops, txn));

    // must follow prepare_head_update(): it accounts for the bytes the newest
    // clone now holds on to.
    // 共享范围修正后才能将完整增量交给 PG。
    apply_stats();

    // 最后一条日志的版本必须与本次提交的最终版本相等。
    if (auto log_rit = log_entries.rbegin(); log_rit != log_entries.rend()) {
      ceph_assert(log_rit->version == osd_op_params->at_version);
    }
    // PG 正常提交时先登记投影日志，再把对象引用、事务和日志交给具体后端。
    // 若 PG 已在停止，提交信号携带关机异常，单看此时就绪的第二项无法判断写入成功。
    auto [_submitted, _all_completed] = co_await pg->submit_transaction(
      std::move(obc),
      // 只有新克隆和快照回滚才各自携带额外对象引用。
      cloning_ctx ? std::move(cloning_ctx->clone_obc) : nullptr,
      std::move(rollback_to),
      nullptr,  // head_obc: only a snap trim gives one
      std::move(txn),
      std::move(*osd_op_params),
      std::move(log_entries)
    );

    // 复制池等各发送完成，纠删码池启动读改写流水线后第一项即就绪。
    // PG 把解锁守卫交给第一项的回调，回调销毁时释放提交锁，其他对象才可分配版本。
    submitted = std::move(_submitted);
    // 复制池等本地事务与远端确认，纠删码池等队首操作的提交和缓存计数都归零后回调。
    all_completed = std::move(_all_completed);
  } else {
    // 无事务的读操作也有统计需要汇入 PG。
    apply_stats();
  }

  // 即使没有写事务，通知等操作也可能有待执行的动作。
  if (op_effects.size()) [[unlikely]] {
    // need extra ref pg due to apply_stats() which can be executed after
    // informing snap mapper
    // 只延长最终完成链，提交锁无需等到订阅消息发送结束。
    all_completed =
      // 回调持有 PG 引用，借用的执行器由等待完成的客户端请求协程保活。
      std::move(all_completed).then_interruptible([this, pg=this->pg] {
      // let's do the cleaning of `op_effects` in destructor
      // 在原区间仍有效时按登记顺序逐项等待，前项失败会阻止后续动作。
      // 同一请求的订阅登记与通知因此保持先后顺序，动作失败也不会撤回已完成的后端写入。
      return interruptor::do_for_each(op_effects,
        [pg=std::move(pg)](auto& op_effect) {
        // 动作消费自己的上下文和对象引用。
        return op_effect->execute(pg);
      });
    });
  }

  // 分开交回两个信号，调用方在应答前还要等待最终完成。
  co_return std::make_tuple(
    std::move(submitted),
    std::move(all_completed));
}

// 将本次变更落实为头对象日志及同一事务中的元数据。
pg_log_entry_t OpsExecuter::prepare_head_update(
  const std::vector<OSDOp>& ops,
  ceph::os::Transaction &txn)
{
  LOG_PREFIX(OpsExecuter::prepare_head_update);
  // 克隆日志另行生成，此处只接受头对象。
  assert(obc->obs.oi.soid.snap >= CEPH_MAXSNAP);
  assert(obc->obs.oi.soid.is_head());

  // 在安装快照集合之前先扣除本次改写造成的重叠减少。
  update_clone_overlap();
  // 有新克隆时将修正后的快照副本移入共享上下文。
  if (cloning_ctx) {
    obc->ssc->snapset = std::move(cloning_ctx->new_snapset);
  }
  // 快照序号只能前进，旧客户端上下文不能令其回退。
  if (snapc.seq > obc->ssc->snapset.seq) {
     // update snapset with latest snap context
     obc->ssc->snapset.seq = snapc.seq;
  }

  // 在改写对象版本前保留前驱，并按对象是否仍存在选择修改或删除。
  pg_log_entry_t ret{
    obc->obs.exists ?
      pg_log_entry_t::MODIFY : pg_log_entry_t::DELETE,
    obc->obs.oi.soid,
    osd_op_params->at_version,
    obc->obs.oi.version,
    // 系统变更的日志用户版本填零，用户修改使用新版本序号。
    osd_op_params->user_modify ? osd_op_params->at_version.version : 0,
    osd_op_params->req_id,
    osd_op_params->mtime,
    // 允许逐项返回且确有子操作时才取末项返回码。
    op_info.allows_returnvec() && !ops.empty() ? ops.back().rval.code : 0};

  // 需要逐项重放时将各项结果写进日志。
  if (op_info.allows_returnvec()) {
    // also the per-op values are recorded in the pg log
    ret.set_op_returns(ops);
    DEBUGDPP("op returns: {}", *pg, ret.op_returns);
  }
  // 移交干净区间信息，供后续按范围判断变更。
  ret.clean_regions = std::move(osd_op_params->clean_regions);


  // 对象仍存在时才需要把新版本写入对象属性。
  if (obc->obs.exists) {
    // 先保存旧版本，再安装本次提交的内部版本。
    obc->obs.oi.prior_version = obc->obs.oi.version;
    obc->obs.oi.version = osd_op_params->at_version;
    // 仅用户修改同步推进用户可见版本。
    if (osd_op_params->user_modify)
      obc->obs.oi.user_version = osd_op_params->at_version.version;
    // 记录最后请求身份及请求给出的修改时间。
    obc->obs.oi.last_reqid = osd_op_params->req_id;
    obc->obs.oi.mtime = osd_op_params->mtime;
    // 本地修改时间按执行节点此刻的时钟填写。
    obc->obs.oi.local_mtime = ceph_clock_now();

    // Mark the object dirty if it was clean before this write transaction.
    // This mirrors classic OSD's make_writeable() and must happen exactly once
    // per transaction, based on the object's state at operation start.
    // 只有原先不脏的对象才增加一次脏对象统计。
    if (!initial_obs_dirty) {
      obc->obs.oi.set_flag(object_info_t::FLAG_DIRTY);
      ++delta_stats.num_objects_dirty;
    }

    // 头对象存在时也标记其快照上下文存在。
    obc->ssc->exists = true;
    pending_meta_attrs_t* pending_attrs = nullptr;
    // 仅简单操作且没有新克隆和回滚源时才缓存编码后的元数据。
    if (attr_cache_fast_path && !cloning_ctx && !rollback_to) {
      // 复制后端可直接用这两份属性更新缓存，省去遍历事务。
      pending_attrs = &osd_op_params->pending_meta_attrs.emplace();
    }
    // 将对象信息和头对象的快照集合编码到同一事务。
    pg->get_backend().set_metadata(
      obc->obs.oi.soid,
      obc->obs.oi,
      obc->obs.oi.soid.is_head() ? &(obc->ssc->snapset) : nullptr,
      txn,
      pending_attrs);
  } else {
    // reset cached ObjectState without enforcing eviction
    // 这里只重置对象信息并保留标识，独立的属性缓存由后端在提交时处理。
    obc->obs.oi = object_info_t(obc->obs.oi.soid);
  }

  DEBUGDPP("entry: {}", *pg, ret);
  // 将已构造的条目交给提交方按版本排列。
  return ret;
}

// Defined here because there is a circular dependency between OpsExecuter and PG
// 从当前 PG 的池配置取得条带宽度，供对象类按字节对齐。
uint32_t OpsExecuter::get_pool_stripe_width() const {
  return pg->get_pgpool().info.get_stripe_width();
}

// Defined here because there is a circular dependency between OpsExecuter and PG
// 从 PG 使用的地图查询在线 OSD 的特性位。
uint64_t OpsExecuter::get_up_osd_features() const {
  return pg->get_osdmap()->get_up_osd_features();
}

// Defined here because there is a circular dependency between OpsExecuter and PG
// 读取地图对 OSD 发行版本的要求。
ceph_release_t OpsExecuter::get_require_osd_release() const {
  return pg->get_osdmap()->require_osd_release;
}

// Defined here because there is a circular dependency between OpsExecuter and PG
// 通过地图取得最低兼容客户端版本。
ceph_release_t OpsExecuter::get_require_min_compat_client() const {
  return pg->get_osdmap()->get_require_min_compat_client();
}

// Defined here because there is a circular dependency between OpsExecuter and PG
// 分配粒度来自承载该 PG 的后端，调用者需等待查询结果。
seastar::future<uint64_t> OpsExecuter::get_store_min_alloc_size() {
  return pg->get_backend().get_store_min_alloc_size();
}

// Defined here because there is a circular dependency between OpsExecuter and PG
// 取 PG 的用户版本水位，范围大于当前单个对象。
version_t OpsExecuter::get_last_user_version() const
{
  return pg->get_last_user_version();
}

// 在首个用户子操作前保存写前内容，提交时再分配正式日志版本。
void OpsExecuter::prepare_cloning_ctx(
  const SnapContext& snapc,
  const ObjectState& initial_obs,
  const SnapSet& initial_snapset,
  PGBackend& backend,
  ceph::os::Transaction& txn)
{
  LOG_PREFIX(OpsExecuter::prepare_cloning_ctx);
  // 以写前头对象的完整标识派生克隆。
  const hobject_t& soid = initial_obs.oi.soid;
  logger().debug("{} {} snapset={} snapc={}",
                 __func__, soid,
                 initial_snapset, snapc);

  // 在临时上下文中复制快照集合，暂不替换头对象的集合。
  cloning_ctx = std::make_unique<CloningContext>();
  cloning_ctx->new_snapset = initial_snapset;

  // clone object, the snap field is set to the seq of the SnapContext
  // at its creation.
  // 保留对象键和命名空间，仅以本次快照序号替换快照字段。
  cloning_ctx->coid = soid;
  cloning_ctx->coid.snap = snapc.seq;

  // existing snaps are stored in descending order in snapc,
  // cloned_snaps vector will hold all the snaps stored until snapset.seq
  // 新克隆只覆盖上次记录序号之后产生的快照。
  const std::vector<snapid_t> cloned_snaps = [&] {
    // 输入按降序排列，遇到不晚于旧序号的首项即可停止。
    auto last = std::find_if(
      std::begin(snapc.snaps), std::end(snapc.snaps),
      [&](snapid_t snap_id) { return snap_id <= initial_snapset.seq; });
    // 截取该位置之前的前缀，不重复归属旧快照。
    return std::vector<snapid_t>{std::begin(snapc.snaps), last};
  }();

  // make clone here, but populate in metadata in complete_cloning_ctx
  // 先将克隆及移除克隆快照集合属性的操作写入事务，再执行头对象写入。
  backend.clone_for_write(soid, cloning_ctx->coid, txn);

  // 同步准备缓存中的克隆，失败时 PG 可按克隆标识清理它。
  cloning_ctx->clone_obc = prepare_clone(cloning_ctx->coid, initial_obs);

  // 新克隆计作一个对象，初始共享的内容暂不重复计入字节数。
  delta_stats.num_objects++;
  // 依据克隆实际保留的脏标记补计脏对象。
  if (cloning_ctx->clone_obc->obs.oi.is_dirty()) {
    delta_stats.num_objects_dirty++;
  }
  // 带对象映射的克隆也占一个映射对象名额。
  if (cloning_ctx->clone_obc->obs.oi.is_omap()) {
    delta_stats.num_objects_omap++;
  }
  // 克隆保留缓存固定标志时增加对应计数。
  if (cloning_ctx->clone_obc->obs.oi.is_cache_pinned()) {
    delta_stats.num_objects_pinned++;
  }
  // 携带清单的克隆纳入清单对象统计。
  if (cloning_ctx->clone_obc->obs.oi.has_manifest()) {
    delta_stats.num_objects_manifest++;
  }
  // 另记克隆数，便于从全部对象中区分快照副本。
  delta_stats.num_object_clones++;
  // newsnapset is obc's ssc
  // 依次记录克隆序号、写前字节长度和覆盖的快照列表。
  cloning_ctx->new_snapset.clones.push_back(cloning_ctx->coid.snap);
  cloning_ctx->new_snapset.clone_size[cloning_ctx->coid.snap] = initial_obs.oi.size;
  cloning_ctx->new_snapset.clone_snaps[cloning_ctx->coid.snap] = cloned_snaps;

  // clone_overlap should contain an entry for each clone
  // (an empty interval_set if there is no overlap)
  // 即使原对象为空也建立区间映射，列举快照时要求该键存在。
  auto &overlap = cloning_ctx->new_snapset.clone_overlap[cloning_ctx->coid.snap];
  // 非空对象最初从零到原长度全部共享，改写部分稍后扣除。
  if (initial_obs.oi.size) {
    overlap.insert(0, initial_obs.oi.size);
  }

  // log clone
  DEBUGDPP("cloning v {} to {} v {} snaps={} snapset={}", *pg,
	   initial_obs.oi.version, cloning_ctx->coid,
	   osd_op_params->at_version, cloned_snaps, cloning_ctx->new_snapset);
}

// 在 PG 已分配版本后补齐克隆元数据和日志。
pg_log_entry_t OpsExecuter::complete_cloning_ctx()
{
  // 只有先排入过克隆事务才有对应的对象和快照映射。
  ceph_assert(cloning_ctx);
  const auto &coid = cloning_ctx->coid;
  // 克隆使用当前分配的首个版本。
  cloning_ctx->clone_obc->obs.oi.version = osd_op_params->at_version;

  // 同一请求的头对象紧接着使用下一序号。
  osd_op_params->at_version.version++;

  // 克隆只写对象信息，快照集合由头对象保存。
  pg->get_backend().set_metadata(
    cloning_ctx->coid,
    cloning_ctx->clone_obc->obs.oi,
    nullptr /* snapset */,
    txn);

  // 克隆日志保留源版本关系和用户版本，主请求编号留给头对象日志。
  pg_log_entry_t ret{
    pg_log_entry_t::CLONE,
    coid,
    cloning_ctx->clone_obc->obs.oi.version,
    cloning_ctx->clone_obc->obs.oi.prior_version,
    cloning_ctx->clone_obc->obs.oi.user_version,
    osd_reqid_t(),
    cloning_ctx->clone_obc->obs.oi.mtime, // will be replaced in `apply_to()`
    0
  };
  // 必须先有克隆到快照列表的映射，才能编码日志里的快照归属。
  ceph_assert(cloning_ctx->new_snapset.clone_snaps.count(coid.snap));
  encode(cloning_ctx->new_snapset.clone_snaps[coid.snap], ret.snaps);
  // 新克隆在自身日志中将整个数据范围标为脏。
  ret.clean_regions.mark_data_region_dirty(0, cloning_ctx->clone_obc->obs.oi.size);
  // 日志时间沿用克隆对象的修改时间。
  ret.mtime = cloning_ctx->clone_obc->obs.oi.mtime;
  return ret;
}

// 只对最新克隆仍与头对象共享且本次被改写的字节增加用量。
void OpsExecuter::update_clone_overlap() {
  interval_set<uint64_t> *newest_overlap;
  // 新建克隆时修正即将安装的集合，避免修改旧集合后又被覆盖。
  if (cloning_ctx) {
    // 没有任何重叠记录就没有共享量可扣。
    if (cloning_ctx->new_snapset.clone_overlap.empty()) {
      return;
    }
    // 取序号最大的克隆，它直接与当前头对象相邻。
    newest_overlap =
      &cloning_ctx->new_snapset.clone_overlap.rbegin()->second;
  // 未创建克隆时，只对仍存在且有克隆及重叠记录的可写对象更新。
  } else if (op_info.may_write()
    && obc->obs.exists
    && !obc->ssc->snapset.clones.empty()
    && !obc->ssc->snapset.clone_overlap.empty()) {
    // 在原快照集合上直接缩减最近克隆的共享范围。
    newest_overlap =
      &obc->ssc->snapset.clone_overlap.rbegin()->second;
  } else {
    // 不具备上述条件时保持字节统计不变。
    return;
  }

  // 修改范围来自同一请求中已经执行的写操作。
  assert(osd_op_params);
  // 原地取交集，排除过去已经分离或超出旧对象的写入。
  osd_op_params->modified_ranges.intersection_of(*newest_overlap);
  // 从共享集合扣掉交集，避免以后重复计费。
  newest_overlap->subtract(osd_op_params->modified_ranges);
  // 交集总字节数就是克隆新增的独占空间。
  delta_stats.num_bytes += osd_op_params->modified_ranges.size();
}

// 在主 PG 为尚未提交的新克隆建立对象上下文。
ObjectContextRef OpsExecuter::prepare_clone(
  const hobject_t& coid,
  const ObjectState& initial_obs)
{
  // 此路径只允许主分片主动创建克隆。
  ceph_assert(pg->is_primary());
  // 用克隆标识构造独立状态并标记存在。
  ObjectState clone_obs{coid};
  clone_obs.exists = true;
  // clone_obs.oi.version will be populated in complete_cloning_ctx
  // 保存头对象旧版本为前驱，复制用户属性并清除白化位。
  clone_obs.oi.prior_version = initial_obs.oi.version;
  clone_obs.oi.copy_user_bits(initial_obs.oi);
  clone_obs.oi.clear_flag(object_info_t::FLAG_WHITEOUT);

  // 这里推进的是准备期序号，提交时会从 PG 重新取得正式起点。
  osd_op_params->at_version.version++;

  // 在 PG 对象注册表中取得新槽位，预期没有同名缓存实例。
  auto [clone_obc, existed] = pg->obc_registry.get_cached_obc(std::move(coid));
  ceph_assert(!existed);

  // 安装克隆状态并共享头对象的快照上下文。
  clone_obc->set_clone_state(std::move(clone_obs));
  clone_obc->ssc = obc->ssc;
  // The backend fills clone_obc->attr_cache from the clone op in txn
  // when the request is submitted.
  // 返回引用供完成阶段写入版本，属性缓存由后端提交时补齐。
  return clone_obc;
}

// 趁对象引用尚未移交后端，把累计增量记到目标对象所属 PG。
void OpsExecuter::apply_stats()
{
  pg->apply_stats(get_target(), delta_stats);
}

// 在上游锁定对象后构造请求执行器，预置必要的写前克隆。
OpsExecuter::OpsExecuter(Ref<PG> _pg,
                         ObjectContextRef _obc,
                         const OpInfo& op_info,
                         abstracted_msg_t&& msg,
                         crimson::net::ConnectionXcoreRef conn,
                         const SnapContext& _snapc)
  // 接管 PG 和对象引用，多个子操作都访问这份状态。
  : pg(std::move(_pg)),
    // 客户端路径由加载器管理锁，有序且可读的请求取独占锁，其余有序请求取写锁，普通读取读锁。
    obc(std::move(_obc)),
    // 调用方的对象管理器跨越执行和应答等待，退出处理作用域时按持有模式解锁。
    op_info(op_info),
    msg(std::move(msg)),
    conn(conn),
    // 以对端共同支持的特性初始化事务。
    txn(pg->min_peer_features()),
    // 固定请求开始时的脏位和存在性，防止后续子操作改写判断依据。
    initial_obs_dirty(obc->obs.oi.is_dirty()),
    initial_obs_exists(obc->obs.exists),
    // 复制写方快照上下文供克隆和删除判断共用。
    snapc(_snapc)
{
  // 可写且存在更新快照时，在 PG 开始遍历子操作前准备克隆。
  // 经典 OSD 在收尾时调用 make_writeable，这里在遍历子操作前把克隆放入事务。
  if (op_info.may_write() && should_clone(*obc, snapc)) {
    // 经写入口初始化事务参数，后续失败也能识别这次写尝试。
    do_write_op([this](auto& backend, auto& os, auto& txn) {
      // 此时对象和快照集合仍是写前视图，克隆必须先于实际数据修改。
      prepare_cloning_ctx(
	std::as_const(snapc),
	std::as_const(obc->obs),
	std::as_const(obc->ssc->snapset),
	backend,
	txn);
    });
  }
}

// 根据过滤器类型构造实例并消费输入中紧随其后的初始化参数。
static inline std::unique_ptr<const PGLSFilter> get_pgls_filter(
  const std::string& type,
  bufferlist::const_iterator& iter)
{
  // storing non-const PGLSFilter for the sake of ::init()
  std::unique_ptr<PGLSFilter> filter;
  // 内建普通过滤器不需要动态打开对象类。
  if (type.compare("plain") == 0) {
    filter = std::make_unique<PGLSPlainFilter>();
  } else {
    // 其他类型以第一个点分隔类名和过滤器名。
    std::size_t dot = type.find(".");
    // 缺少分隔符或任一侧为空都会使描述无效。
    if (dot == type.npos || dot == 0 || dot == type.size() - 1) {
      throw crimson::osd::invalid_argument{};
    }

    // 按分隔位置提取两段，后续点号保留在过滤器名中。
    const std::string class_name = type.substr(0, dot);
    const std::string filter_name = type.substr(dot + 1);
    ClassHandler::ClassData *cls = nullptr;
    // 从对象类注册表加载提供过滤器的类。
    int r = ClassHandler::get_instance().open_class(class_name, &cls);
    if (r != 0) {
      logger().warn("can't open class {}: {}", class_name, cpp_strerror(r));
      // 显式禁止加载时保留权限错误。
      if (r == -EPERM) {
        // propogate permission error
        throw crimson::osd::permission_denied{};
      } else {
        // 其余打开失败视为无效的过滤描述。
        throw crimson::osd::invalid_argument{};
      }
    } else {
      // 成功加载必须取得可用类实例。
      ceph_assert(cls);
    }

    // 按点号后的名称查询过滤器工厂。
    ClassHandler::ClassFilter * const class_filter = cls->get_filter(filter_name);
    // 类已加载也可能未注册该过滤器。
    if (class_filter == nullptr) {
      logger().warn("can't find filter {} in class {}", filter_name, class_name);
      throw crimson::osd::invalid_argument{};
    }

    // 接管工厂返回的实例，后续通过独占指针管理生命周期。
    filter.reset(class_filter->fn());
    // 工厂未能产生实例时不继续解析。
    if (!filter) {
      // Object classes are obliged to return us something, but let's
      // give an error rather than asserting out.
      logger().warn("buggy class {} failed to construct filter {}",
                    class_name, filter_name);
      throw crimson::osd::invalid_argument{};
    }
  }

  ceph_assert(filter);
  // 初始化会推进输入游标，剩余部分才是分页起点。
  int r = filter->init(iter);
  // 初始化返回负值时拒绝本次过滤请求。
  if (r < 0) {
    logger().warn("error initializing filter {}: {}", type, cpp_strerror(r));
    throw crimson::osd::invalid_argument{};
  }

  // successfully constructed and initialized, return it.
  // 将已初始化的过滤器交给异步列举路径持有。
  return filter;
}

// 对单个候选对象求匹配结果，以最小对象标识代表未命中。
static PG::interruptible_future<hobject_t> pgls_filter(
  const PGLSFilter& filter,
  const PGBackend& backend,
  const hobject_t& sobj)
{
  // 只有过滤器指定了属性名才需要异步读取属性。
  if (std::string xattr = filter.get_xattr(); !xattr.empty()) {
    logger().debug("pgls_filter: filter is interested in xattr={} for obj={}",
                   xattr, sobj);
    // 等待后端属性结果，保留对象标识供成功和错误分支使用。
    return backend.getxattr(sobj, std::move(xattr)).safe_then_interruptible(
      [&filter, sobj] (ceph::bufferlist val) {
        logger().debug("pgls_filter: got xvalue for obj={}", sobj);

        // 用实际属性值匹配，命中才保留原对象。
        const bool filtered = filter.filter(sobj, val);
        return seastar::make_ready_future<hobject_t>(filtered ? sobj : hobject_t{});
      // 属性读取的业务错误统一交给空属性策略决定。
      }, PGBackend::get_attr_errorator::all_same_way([&filter, sobj] {
        logger().debug("pgls_filter: got error for obj={}", sobj);

        // 要求拒绝空属性时直接返回未命中标记。
        if (filter.reject_empty_xattr()) {
          return seastar::make_ready_future<hobject_t>();
        }
        // 允许空值时仍需调用过滤器，由它决定是否接受对象。
        ceph::bufferlist val;
        const bool filtered = filter.filter(sobj, val);
        return seastar::make_ready_future<hobject_t>(filtered ? sobj : hobject_t{});
      }));
  } else {
    // 无属性依赖时省去后端读取，直接用空缓冲判断。
    ceph::bufferlist empty_lvalue_bl;
    const bool filtered = filter.filter(sobj, empty_lvalue_bl);
    return seastar::make_ready_future<hobject_t>(filtered ? sobj : hobject_t{});
  }
}

// 列举包含命名空间的对象页，保留后端扫描位置供下一页续读。
static PG::interruptible_future<ceph::bufferlist> do_pgnls_common(
  const hobject_t& pg_start,
  const hobject_t& pg_end,
  const PGBackend& backend,
  const hobject_t& lower_bound,
  const std::string& nspace,
  const uint64_t limit,
  const PGLSFilter* const filter)
{
  // 除最小和最大哨兵外，分页起点必须在当前 PG 的左闭右开范围内。
  if (!(lower_bound.is_min() ||
        lower_bound.is_max() ||
        (lower_bound >= pg_start && lower_bound < pg_end))) {
    // this should only happen with a buggy client.
    throw std::invalid_argument("outside of PG bounds");
  }

  // as in the classic OSD: the client does not get to decide how many
  // entries are listed (and held in memory) by a single request.
  // 取客户端数量和服务端上限的较小值，限制过滤前的候选数。
  const auto list_size = std::min<uint64_t>(
    crimson::common::local_conf()->osd_max_pgls, limit);
  // 后端同时返回候选对象和扫描游标，过滤后不会再取一页补足。
  return backend.list_objects(lower_bound, pg_end, list_size).then_interruptible(
    [&backend, filter, nspace](auto&& ret)
    -> PG::interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>> {
      auto& [objects, next] = ret;
      // 先做命名空间筛选，减少可能需要的属性读取。
      auto in_my_namespace = [&nspace](const hobject_t& obj) {
        using crimson::common::local_conf;
        // 内部命中集命名空间即使在全空间查询中也不可见。
        if (obj.get_namespace() == local_conf()->osd_hit_set_namespace) {
          return false;
        // 全空间标识接受其他所有命名空间。
        } else if (nspace == librados::all_nspaces) {
          return true;
        } else {
          // 指定空间时要求字符串完全相等。
          return obj.get_namespace() == nspace;
        }
      };
      // 为每个通过命名空间检查的对象构造异步匹配结果。
      auto to_pglsed = [&backend, filter] (const hobject_t& obj)
		       -> PG::interruptible_future<hobject_t> {
        // this transformation looks costly. However, I don't have any
        // reason to think PGLS* operations are critical for, let's say,
        // general performance.
        //
        // from tchaikov: "another way is to use seastar::map_reduce(),
        // to 1) save the effort to filter the already filtered objects
        // 2) avoid the space to keep the tuple<bool, object> even if
        // the object is filtered out".
        // 请求带过滤器时才进一步判断属性条件。
        if (filter) {
          return pgls_filter(*filter, backend, obj);
        } else {
          // 未指定过滤器就直接保留原对象。
          return seastar::make_ready_future<hobject_t>(obj);
        }
      };

      // 先缩小候选范围，再发起逐对象过滤。
      auto range = objects | boost::adaptors::filtered(in_my_namespace)
                           | boost::adaptors::transformed(to_pglsed);
      logger().debug("do_pgnls_common: finishing the 1st stage of pgls");
      // 等全部匹配结果成功后统一组装页面。
      return seastar::when_all_succeed(std::begin(range),
                                       std::end(range)).then(
        // 单独保留后端游标，即使整页被过滤也能推进。
        [next=std::move(next)] (auto items) mutable {
          // the sole purpose of this chaining is to pass `next` to 2nd
          // stage altogether with items
          logger().debug("do_pgnls_common: 1st done");
          return seastar::make_ready_future<
            std::tuple<std::vector<hobject_t>, hobject_t>>(
              std::move(items), std::move(next));
      });
  // 在可中断的后续步骤里生成客户端响应。
  }).then_interruptible(
    [pg_end] (auto&& ret) {
      auto& [items, next] = ret;
      // 去掉过滤器以最小对象标识表示的未命中项。
      auto is_matched = [] (const auto& obj) {
        return !obj.is_min();
      };
      // 新格式同时携带命名空间、对象名和定位键。
      auto to_entry = [] (const auto& obj) {
        return librados::ListObjectImpl{
          obj.get_namespace(), obj.oid.name, obj.get_key()
        };
      };

      pg_nls_response_t response;
      // 只转换有效匹配项，结果数可以小于扫描数。
      boost::push_back(response.entries, items | boost::adaptors::filtered(is_matched)
                                               | boost::adaptors::transformed(to_entry));
      // 后端报告遍历结束时返回当前 PG 上界，否则沿用下一位置。
      response.handle = next.is_max() ? pg_end : next;
      ceph::bufferlist out;
      // 编码条目与游标，交给外层子操作接收。
      encode(response, out);
      logger().debug("do_pgnls_common: response.entries.size()= {}",
                     response.entries.size());
      return seastar::make_ready_future<ceph::bufferlist>(std::move(out));
  });
}

// 无过滤的新版列举直接从输入解码起始对象。
static PG::interruptible_future<> do_pgnls(
  const PG& pg,
  const std::string& nspace,
  OSDOp& osd_op)
{
  hobject_t lower_bound;
  try {
    // 整个输入从分页句柄开始。
    ceph::decode(lower_bound, osd_op.indata);
  // 游标解码失败时在访问后端前抛出参数异常。
  } catch (const buffer::error&) {
    throw std::invalid_argument("unable to decode PGNLS handle");
  }
  // 用当前池的 PG 数量计算本 PG 的扫描边界。
  const auto pg_start = pg.get_pgid().pgid.get_hobj_start();
  const auto pg_end = \
    pg.get_pgid().pgid.get_hobj_end(pg.get_pgpool().info.get_pg_num());
  // 空过滤器仍保留命名空间与分页限制。
  return do_pgnls_common(pg_start,
                         pg_end,
                         pg.get_backend(),
                         lower_bound,
                         nspace,
                         osd_op.op.pgls.count,
                         nullptr /* no filter */)
    .then_interruptible([&osd_op](bufferlist bl) {
      // 完成后把编码页移入当前子操作输出。
      osd_op.outdata = std::move(bl);
      return seastar::now();
  });
}

// 带过滤的新格式先解析过滤描述，再读取分页句柄。
static PG::interruptible_future<> do_pgnls_filtered(
  const PG& pg,
  const std::string& nspace,
  OSDOp& osd_op)
{
  std::string cname, mname, type;
  auto bp = osd_op.indata.cbegin();
  try {
    // 依次消费类名、方法名及决定实际过滤器的类型串。
    ceph::decode(cname, bp);
    ceph::decode(mname, bp);
    ceph::decode(type, bp);
  // 描述字段不完整时返回 Crimson 参数错误。
  } catch (const buffer::error&) {
    throw crimson::osd::invalid_argument{};
  }

  // 初始化过滤器后才能确定剩余游标所在位置。
  auto filter = get_pgls_filter(type, bp);

  hobject_t lower_bound;
  try {
    // 从已推进的迭代器解码起点。
    lower_bound.decode(bp);
  // 句柄损坏时抛出标准参数异常。
  } catch (const buffer::error&) {
    throw std::invalid_argument("unable to decode PGNLS_FILTER description");
  }

  logger().debug("{}: cname={}, mname={}, type={}, lower_bound={}, filter={}",
                 __func__, cname, mname, type, lower_bound,
                 static_cast<const void*>(filter.get()));
  // 异步匹配借用过滤器指针，外层必须持有实例到整页完成。
  return seastar::do_with(std::move(filter),
    [&, lower_bound=std::move(lower_bound)](auto&& filter) {
      // 按当前 PG 标识与池大小限定扫描区间。
      const auto pg_start = pg.get_pgid().pgid.get_hobj_start();
      const auto pg_end = pg.get_pgid().pgid.get_hobj_end(pg.get_pgpool().info.get_pg_num());
      // 复用新版分页流程，同时传入初始化好的过滤器。
      return do_pgnls_common(pg_start,
                             pg_end,
                             pg.get_backend(),
                             lower_bound,
                             nspace,
                             osd_op.op.pgls.count,
                             filter.get())
        .then_interruptible([&osd_op](bufferlist bl) {
          // 等待全部过滤结束后再发布本项输出。
          osd_op.outdata = std::move(bl);
          return seastar::now();
      });
  });
}

// 旧格式限定一个命名空间，结果条目只携带对象名和定位键。
static PG::interruptible_future<ceph::bufferlist> do_pgls_common(
  const hobject_t& pg_start,
  const hobject_t& pg_end,
  const PGBackend& backend,
  const hobject_t& lower_bound,
  const std::string& nspace,
  const uint64_t limit,
  const PGLSFilter* const filter)
{
  // 允许两端哨兵，普通起点不能落在其他 PG 内。
  if (!(lower_bound.is_min() ||
        lower_bound.is_max() ||
        (lower_bound >= pg_start && lower_bound < pg_end))) {
    // this should only happen with a buggy client.
    throw std::invalid_argument("outside of PG bounds");
  }

  // 直接以旧响应的条目容器作为归并结果。
  using entries_t = decltype(pg_ls_response_t::entries);
  // as in the classic OSD: the client does not get to decide how many
  // entries are listed (and held in memory) by a single request.
  // 服务端上限限制每次扫描的候选数。
  const auto list_size = std::min<uint64_t>(
    crimson::common::local_conf()->osd_max_pgls, limit);
  // 从给定游标列到当前 PG 的排他上界。
  return backend.list_objects(lower_bound, pg_end, list_size).then_interruptible(
    [&backend, filter, nspace](auto&& ret) {
      auto& [objects, next] = ret;
      // 将异步过滤结果与原始下一页游标一同传递。
      return PG::interruptor::when_all(
        // 消费候选集合，逐对象判断并归并为旧格式条目。
        PG::interruptor::map_reduce(std::move(objects),
          [&backend, filter, nspace](const hobject_t& obj)
	  -> PG::interruptible_future<hobject_t>{
            // 旧协议按命名空间精确匹配，不展开全空间标志。
            if (obj.get_namespace() == nspace) {
              // 同空间对象有额外过滤条件时才调用过滤器。
              if (filter) {
                return pgls_filter(*filter, backend, obj);
              } else {
                // 没有额外条件就接受当前对象。
                return seastar::make_ready_future<hobject_t>(obj);
              }
            } else {
              // 其他空间用最小对象标记跳过。
              return seastar::make_ready_future<hobject_t>();
            }
          },
          entries_t{},
          // 每轮接收前面累积的条目和本轮过滤结果。
          [](entries_t entries, hobject_t obj) {
            // 只有实际匹配的对象才追加名称和定位键。
            if (!obj.is_min()) {
              entries.emplace_back(obj.oid, obj.get_key());
            }
            return entries;
          }),
        // 无论匹配数多少都传递后端提供的继续位置。
        seastar::make_ready_future<hobject_t>(next));
    }).then_interruptible([pg_end](auto&& ret) {
      // 取出归并结果和游标，异步失败也会在取值时传播。
      auto entries = std::get<0>(ret).get();
      auto next = std::get<1>(std::move(ret)).get();
      pg_ls_response_t response;
      // 后端遍历结束标志转换成当前 PG 上界。
      response.handle = next.is_max() ? pg_end : next;
      // 直接转移已归并的条目，避免再次逐项复制。
      response.entries = std::move(entries);
      ceph::bufferlist out;
      // 将旧格式页面编码成子操作响应。
      encode(response, out);
      logger().debug("{}: response.entries.size()=",
                     __func__, response.entries.size());
      return seastar::make_ready_future<ceph::bufferlist>(std::move(out));
  });
}

// 普通旧格式请求不含过滤描述，直接读取分页位置。
static PG::interruptible_future<> do_pgls(
   const PG& pg,
   const std::string& nspace,
   OSDOp& osd_op)
{
  hobject_t lower_bound;
  auto bp = osd_op.indata.cbegin();
  try {
    // 从输入起点解码对象句柄。
    lower_bound.decode(bp);
  // 畸形句柄不能回退到首页重新扫描。
  } catch (const buffer::error&) {
    throw std::invalid_argument{"unable to decode PGLS handle"};
  }
  // 用当前 PG 数量计算旧格式列举的起止边界。
  const auto pg_start = pg.get_pgid().pgid.get_hobj_start();
  const auto pg_end =
    pg.get_pgid().pgid.get_hobj_end(pg.get_pgpool().info.get_pg_num());
  // 在指定命名空间内列举，不附加属性过滤。
  return do_pgls_common(pg_start,
			pg_end,
			pg.get_backend(),
			lower_bound,
			nspace,
			osd_op.op.pgls.count,
			nullptr /* no filter */)
    .then_interruptible([&osd_op](bufferlist bl) {
      // 把完成的页面交给 PG 统一收集应答。
      osd_op.outdata = std::move(bl);
      return seastar::now();
    });
}

// 旧格式过滤列举也按描述、参数、游标的顺序消费输入。
static PG::interruptible_future<> do_pgls_filtered(
  const PG& pg,
  const std::string& nspace,
  OSDOp& osd_op)
{
  std::string cname, mname, type;
  auto bp = osd_op.indata.cbegin();
  try {
    // 读取协议头部，实际工厂由类型字符串选择。
    ceph::decode(cname, bp);
    ceph::decode(mname, bp);
    ceph::decode(type, bp);
  // 描述解码失败时不再尝试创建过滤器。
  } catch (const buffer::error&) {
    throw crimson::osd::invalid_argument{};
  }

  // 从同一输入迭代器消费过滤器专属参数。
  auto filter = get_pgls_filter(type, bp);

  hobject_t lower_bound;
  try {
    // 剩余输入才对应客户端上次收到的继续位置。
    lower_bound.decode(bp);
  // 句柄字段不完整时终止本次列举。
  } catch (const buffer::error&) {
    throw std::invalid_argument("unable to decode PGLS_FILTER description");
  }

  logger().debug("{}: cname={}, mname={}, type={}, lower_bound={}, filter={}",
                 __func__, cname, mname, type, lower_bound,
                 static_cast<const void*>(filter.get()));
  // 保持过滤器存活，直到旧格式归并和输出转移都完成。
  return seastar::do_with(std::move(filter),
    [&, lower_bound=std::move(lower_bound)](auto&& filter) {
      // 根据本 PG 的标识与池布局计算扫描范围。
      const auto pg_start = pg.get_pgid().pgid.get_hobj_start();
      const auto pg_end = pg.get_pgid().pgid.get_hobj_end(pg.get_pgpool().info.get_pg_num());
      // 让旧格式归并流程对命名空间匹配项应用此过滤器。
      return do_pgls_common(pg_start,
                            pg_end,
                            pg.get_backend(),
                            lower_bound,
                            nspace,
                            osd_op.op.pgls.count,
                            filter.get())
        .then_interruptible([&osd_op](bufferlist bl) {
          // 输出移入子操作后，外层才可释放过滤器。
          osd_op.outdata = std::move(bl);
          return seastar::now();
      });
  });
}

static PG::interruptible_future<> do_scrub_ls(
  const PG& pg,
  const MOSDOp* m,
  OSDOp& osd_op)
{
  int r = pg.do_scrub_ls(m, &osd_op);

  if (r < 0) {
    if (r == -EINVAL) {
      throw crimson::osd::invalid_argument{};
    } else if (r == -EAGAIN) {
      throw crimson::osd::error(std::errc::resource_unavailable_try_again);
    } else if (r == -ENOENT) {
      throw crimson::osd::object_not_found{};
    } else {
      throw crimson::osd::make_error(r);
    }
  }

  return seastar::now();
}

// 按 PG 级操作码分派列举，整批输出由 PG 收集。
PgOpsExecuter::interruptible_future<>
PgOpsExecuter::execute_op(OSDOp& osd_op)
{
  logger().debug("handling op {}", ceph_osd_op_name(osd_op.op.op));
  switch (const ceph_osd_op& op = osd_op.op; op.op) {
  case CEPH_OSD_OP_PGLS:
    // 旧格式只列举给定空间。
    return do_pgls(pg, nspace, osd_op);
  case CEPH_OSD_OP_PGLS_FILTER:
    // 旧格式带过滤时还需消费过滤参数。
    return do_pgls_filtered(pg, nspace, osd_op);
  case CEPH_OSD_OP_PGNLS:
    // 新格式在条目中携带命名空间。
    return do_pgnls(pg, nspace, osd_op);
  case CEPH_OSD_OP_PGNLS_FILTER:
    // 新格式过滤保留独立于匹配数的扫描游标。
    return do_pgnls_filtered(pg, nspace, osd_op);
  case CEPH_OSD_OP_SCRUBLS:
    return do_scrub_ls(pg, m, osd_op);
  default:
    logger().warn("unknown op {}", ceph_osd_op_name(op.op));
    // 未识别的 PG 操作码抛出运行时异常。
    throw std::runtime_error(
      fmt::format("op '{}' not supported", ceph_osd_op_name(op.op)));
  }
}

} // namespace crimson::osd
