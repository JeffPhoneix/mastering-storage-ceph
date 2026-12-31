#include "crimson/common/coroutine.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/shard_services.h"
#include "ec_backend.h"
#include "include/Context.h"

#include "osd/PGTransaction.h"
#include "osd/ECTransaction.h"

SET_SUBSYS(osd);

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

// 从池的纠删码配置取得供整个后端共用的编码器。
ceph::ErasureCodeInterfaceRef ECBackend::create_ec_impl(
  const ec_profile_t& ec_profile)
{
  using crimson::common::local_conf;
  ceph::ErasureCodeInterfaceRef ec_impl;
  std::stringstream ss;
  // 直接解引用插件配置并使用本地配置目录，调用处假定插件存在且工厂成功。
  ceph::ErasureCodePluginRegistry::instance().factory(
    ec_profile.find("plugin")->second,
    local_conf()->erasure_code_dir,
    const_cast<ec_profile_t&>(ec_profile),
    &ec_impl,
    &ss);
  // 这里只返回输出引用，未将工厂状态或错误文本传给上层。
  return ec_impl;
}

// 为一个 PG 的本地分片组装存储入口和两条共享流水线。
ECBackend::ECBackend(pg_shard_t whoami,
                     ECBackend::CollectionRef coll,
                     crimson::osd::ShardServices& shard_services,
                     store_index_t store_index,
                     const ec_profile_t& ec_profile,
                     uint64_t stripe_width,
                     bool fast_read,
                     bool allows_ecoverwrites,
		     DoutPrefixProvider &dpp,
		     ECListener &eclistener)
  // 分片身份决定物理对象后缀，存储索引决定经哪个存储实例访问集合。
  : PGBackend{whoami, coll, shard_services, store_index, dpp},
    ECCommon(dpp),
    ec_impl{create_ec_impl(ec_profile)},
    // 用插件布局、池信息及每条带的逻辑字节数建立换算关系。
    sinfo(ec_impl, &(eclistener.get_pool()), stripe_width),
    fast_read{fast_read},
    allows_ecoverwrites{allows_ecoverwrites},
    // 读写共用 PG 监听器，写流水线另接入当前执行分片的区间缓存。
    read_pipeline{shard_services.get_cct(), ec_impl, sinfo, &eclistener, *this},
    rmw_pipeline{shard_services.get_cct(), ec_impl, sinfo, &eclistener, *this, shard_services.lookup_ec_extent_cache_lru()}
{
}

// 把一次逻辑对象读转换成重构请求，再从结果切出客户端所需字节。
ECBackend::ll_read_ierrorator::future<ceph::bufferlist>
ECBackend::_read(const hobject_t& hoid,
                 const uint64_t object_size,
                 const uint64_t off,
                 const uint64_t req_len,
                 const uint32_t flags)
{
  LOG_PREFIX(ECBackend::_read);
  // As a store read: nothing past the end of the object.
  // 先判断起点再做无符号减法，避免越过末尾时剩余长度回绕。
  const uint64_t len =
    off < object_size ? std::min(req_len, object_size - off) : 0;
  // 上层普通读已将客户端的零长度展开为整对象读，这里只看裁剪后的实际长度。
  // 零长度或起点已到末尾时直接成功，不派发分片请求。
  if (len == 0) {
    return ll_read_ierrorator::make_ready_future<ceph::bufferlist>();
  }
  std::map<hobject_t, std::list<ec_align_t>> reads;
  // 这里只登记一个逻辑区间，条带对齐交给读流水线。
  reads[hoid].emplace_back(ec_align_t{off, len, flags});
  seastar::promise<ceph::bufferlist> promise;
  // 先取等待端，再把唯一的兑现端移入完成回调。
  auto ret = promise.get_future();
  // 快速读策略和对象实际大小参与选择分片及末端填充。
  objects_read_and_reconstruct(
    reads,
    fast_read,
    object_size,
    make_gen_lambda_context<ec_extents_t &&>(
      [hoid, off, len, promise=std::move(promise), FNAME,
       &dpp=this->dpp](auto&& results) mutable {
        // 单对象请求只能收到该对象的一份汇总结果。
        ceph_assert(results.size() == 1);
        ceph_assert(results.count(hoid) == 1);
        auto& got = results.at(hoid);
        // 重构失败在此直接中止，尚未把负错误码转换为读异常。
        if (got.err < 0) {
          ceph_abort_msg("implement error handling");
          return;
        }
	// 对齐后返回的区间可能比请求大，先定位覆盖请求起点的区间。
	auto range = got.emap.get_containing_range(off, len);
	ceph_assert(range.first != range.second);
	ceph_assert(range.first.get_off() <= off);
        DEBUGDPP("hoid={} offset={}", dpp, hoid, off);
        DEBUGDPP("hoid={} range_offset={}", dpp, hoid, range.first.get_off());
        DEBUGDPP("hoid={} length={}", dpp, hoid, len);
        DEBUGDPP("hoid={} range_length={}", dpp, hoid, range.first.get_len());
	// 后续只从第一段取数据，因此它还必须覆盖请求终点。
	ceph_assert(
	  (off + len) <=
	  (range.first.get_off() + range.first.get_len()));
        ceph::bufferlist clients_bl;
	// 将对象偏移换算成重构缓冲区内的相对字节偏移。
	clients_bl.substr_of(
	  range.first.get_val(),
	  off - range.first.get_off(),
	  len);
        // 切片完成才唤醒等待读结果的协程。
        promise.set_value(std::move(clients_bl));
      }));
  return ret;
}

// The shard's omap merged with its ECOmapJournal.

// 在本分片存储的有序键流中合并尚在日志里的修改。
ECBackend::ll_read_ierrorator::future<ObjectStore::omap_iter_ret_t>
ECBackend::iterate_omap(
  const hobject_t& hoid,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback)
{
  // 合并器持有调用方回调，并从同一个查找边界筛选日志项。
  ec_omap::IterateMerger merger(
    ec_omap_journal.get_value_updates(hoid),
    start_from,
    std::move(callback));
  // 读取当前分片未指定历史代号的对象，协程等待期间保留合并器。
  const auto ret = co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::omap_iterate>(
      store, coll, ghobject_t{hoid, ghobject_t::NO_GEN, get_shard()},
      start_from,
      [&merger](std::string_view key, std::string_view value) {
        // 逐键处理覆盖和删除，并将停止信号传回存储迭代器。
        return merger.on_store_entry(key, value);
      },
      0, nullptr);
  // 回调要求停止时不能再追加剩余日志键。
  if (ret == ObjectStore::omap_iter_ret_t::STOP) {
    co_return ret;
  }
  // 存储键已耗尽，继续交付只出现在日志中的尾部键。
  co_return merger.finish();
}

// 客户端遍历先用对象标志判断是否有键值元数据。
ECBackend::omap_read_iertr::future<ObjectStore::omap_iter_ret_t>
ECBackend::omap_iterate(
  const object_info_t& oi,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback)
{
  // 缺少标志时以无数据结束，避免查询底层集合。
  if (!oi.is_omap()) {
    co_await omap_read_iertr::future<>(crimson::ct_error::enodata::make());
  }
  // 把迭代起点和回调一起交给合并器。
  co_return co_await iterate_omap(oi.soid, start_from, std::move(callback));
}

// 先根据日志筛选请求键，再批量查询剩下的键。
ECBackend::omap_read_iertr::future<
  crimson::os::FuturizedStore::Shard::omap_values_t>
ECBackend::omap_get_values(
  const object_info_t& oi,
  const std::set<std::string>& keys)
{
  // 无键值标志时沿用遍历接口的无数据错误。
  if (!oi.is_omap()) {
    co_await omap_read_iertr::future<>(crimson::ct_error::enodata::make());
  }
  // Updates in update_map take priority over removed_ranges
  // 同时取得单键更新和区间删除，以免读出被遮蔽的旧值。
  auto [update_map, removed_ranges] =
    ec_omap_journal.get_value_updates(oi.soid);
  crimson::os::FuturizedStore::Shard::omap_values_t out;
  std::set<std::string> keys_still_to_get;
  // 每个请求键至多进入结果集或待查集合之一。
  for (const auto& key : keys) {
    // 显式更新优先，即使该键也落在删除区间内。
    if (auto it = update_map.find(key); it != update_map.end()) {
      // 无值代表单键删除，既不输出也不回查存储。
      if (it->second.value) {
        out.emplace(key, *it->second.value);
      }
    } else if (!ec_omap::should_be_removed(removed_ranges, key)) {
      // 没有显式更新且不在删除区间的键才需要回查。
      keys_still_to_get.insert(key);
    }
  }
  // 日志已覆盖全部请求时省去一次存储访问。
  if (!keys_still_to_get.empty()) {
    auto stored = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::omap_get_values>(
        store, coll, ghobject_t{oi.soid, ghobject_t::NO_GEN, get_shard()},
        keys_still_to_get, 0);
    // 合入查到的旧有键，保留已选定的日志值。
    out.merge(stored);
  }
  co_return out;
}

// 头部更新独立于普通键值查询。
ECBackend::ll_read_ierrorator::future<ceph::bufferlist>
ECBackend::get_omap_header(
  const hobject_t& hoid,
  uint32_t op_flags)
{
  // 只看可选值是否存在，空头部也能覆盖存储中的旧头部。
  if (auto header = ec_omap_journal.get_updated_header(hoid)) {
    co_return std::move(*header);
  }
  // 日志未覆盖时把读标志传给基类的物理对象读。
  co_return co_await PGBackend::omap_get_header(
    coll, ghobject_t{hoid, ghobject_t::NO_GEN, get_shard()}, op_flags);
}

// 将上层对象信息转换成恢复路径也能使用的对象标识。
ECBackend::ll_read_ierrorator::future<ceph::bufferlist>
ECBackend::omap_get_header(
  const object_info_t& oi,
  uint32_t op_flags)
{
  return get_omap_header(oi.soid, op_flags);
}

// The primary takes nothing else of an object that failed.
// 对象的任一部分失败时撤回同一回复中该对象的全部成功结果。
static void set_sub_read_error(
  ECSubReadReply& reply,
  const hobject_t& hoid,
  int err)
{
  // 清掉数据和属性，其他对象的结果仍可交给主分片。
  reply.buffers_read.erase(hoid);
  reply.attrs_read.erase(hoid);
  // 头部、键批次和结束标志必须一起撤回。
  reply.omap_headers_read.erase(hoid);
  reply.omap_entries_read.erase(hoid);
  reply.omaps_complete.erase(hoid);
  // 保留负错误码供主分片选择其他来源。
  reply.errors[hoid] = err;
}

// 在数据和属性子读之后按恢复请求补读键值元数据。
ECBackend::ll_read_ierrorator::future<>
ECBackend::sub_read_omaps(
  const ECSubRead& op,
  ECSubReadReply& reply)
{
  LOG_PREFIX(ECBackend::sub_read_omaps);
  // 池不支持此能力时无需检查对象标志。
  if (!read_pipeline.get_parent()->get_pool().supports_omap()) {
    co_return;
  }
  // Recovery asks before it knows if the object has omap.
  // 第一轮只利用已经读回的对象信息识别无键值的对象。
  for (const auto& hoid : op.omap_headers_to_read) {
    // 先前已经失败的对象不能再写入完成标志。
    if (reply.errors.contains(hoid)) {
      continue;
    }
    auto attrs = reply.attrs_read.find(hoid);
    // 缺少属性集合时无法排除键值存在，留到下一轮查询。
    if (attrs == reply.attrs_read.end()) {
      continue;
    }
    auto oi_attr = attrs->second.find(OI_ATTR);
    // 没拿到对象信息也不推断遍历已经结束。
    if (oi_attr == attrs->second.end()) {
      continue;
    }
    try {
      object_info_t oi;
      auto p = oi_attr->second.cbegin();
      // 解码对象信息以区分无需读键值和仍需读取的对象。
      decode(oi, p);
      if (!oi.is_omap()) {
        DEBUGDPP("tid={} hoid={} has no omap", dpp, op.tid, hoid);
        // 明确没有键值时将空集标为完整，后两轮都会跳过它。
        reply.omaps_complete[hoid] = true;
      }
    } catch (ceph::buffer::error& e) {
      ERRORDPP("tid={} hoid={} cannot decode the object info: {}",
               dpp, op.tid, hoid, e.what());
      // 损坏的对象信息使该对象整项失败，继续处理其他对象。
      set_sub_read_error(reply, hoid, -EIO);
    }
  }

  // 第二轮仅为尚未判定且未失败的对象取头部。
  for (const auto& hoid : op.omap_headers_to_read) {
    if (reply.errors.contains(hoid) ||
        reply.omaps_complete.contains(hoid)) {
      continue;
    }
    DEBUGDPP("tid={} hoid={} reading the omap header", dpp, op.tid, hoid);
    // 恢复读不附加操作标志，等待合并日志后的头部。
    co_await get_omap_header(hoid, 0).safe_then_interruptible(
      [&reply, &hoid](ceph::bufferlist&& header) {
        // 将结果移入回复，使其在本轮回调结束后仍有效。
        reply.omap_headers_read[hoid] = std::move(header);
        return ll_read_errorator::now();
      }, ll_read_errorator::all_same_way([&reply, &hoid](const auto& e) {
        // 存储错误转为对象级负错误码，允许继续构造整批回复。
        set_sub_read_error(reply, hoid, -e.value());
        return ll_read_errorator::now();
      }));
  }

  // 条目上限取自当前执行分片配置，字节预算由每个请求单独给出。
  const uint64_t max_entries =
    crimson::common::local_conf()->osd_recovery_max_omap_entries_per_chunk;
  // 第三轮按对象续读键值，起始键是上批最后一个键。
  for (const auto& [hoid, read_from] : op.omap_read_from) {
    const auto& [start_key, max_bytes] = read_from;
    // 头部读取失败或已知无键值时也跳过本轮。
    if (reply.errors.contains(hoid) ||
        reply.omaps_complete.contains(hoid)) {
      continue;
    }
    DEBUGDPP("tid={} hoid={} reading the omap after key {}",
             dpp, op.tid, hoid, start_key);
    std::map<std::string, ceph::buffer::list> batch;
    uint64_t available = max_bytes;
    // 从严格大于起始键的位置继续，避免重复返回边界键。
    co_await iterate_omap(
      hoid,
      ObjectStore::omap_iter_seek_t{
        .seek_position = start_key,
        .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
      },
      // as classic handle_sub_read()
      [max_entries, &available, &batch]
      (std::string_view key, std::string_view value) {
        // 预算只计算键和值的字节数。
        const auto num_new_bytes = key.size() + value.size();
        // 首项总能进入空批次，避免大键值使恢复永远停在同一位置。
        if (const auto num_entries = batch.size(); num_entries > 0) {
          // 配置为零时不按条目数截断。
          if (max_entries > 0 && num_entries >= max_entries) {
            return ObjectStore::omap_iter_ret_t::STOP;
          }
          // 从第二项起，恰好用尽余量也要留到下一批。
          if (num_new_bytes >= available) {
            return ObjectStore::omap_iter_ret_t::STOP;
          }
        }
        ceph::buffer::list val_bl;
        // 复制迭代器借出的视图，批次需要在回调之后保留这些字节。
        val_bl.append(value);
        batch.emplace(key, std::move(val_bl));
        // 首项可能超过预算，最多扣到零以免无符号回绕。
        available -= std::min<uint64_t>(available, num_new_bytes);
        return ObjectStore::omap_iter_ret_t::NEXT;
      }
    ).safe_then_interruptible(
      [&reply, &hoid, &batch](ObjectStore::omap_iter_ret_t ret) {
        // 自然遍历结束才标为完整，提前停止表示还要续读。
        reply.omaps_complete[hoid] = (ret == ObjectStore::omap_iter_ret_t::NEXT);
        reply.omap_entries_read[hoid] = std::move(batch);
        return ll_read_errorator::now();
      }, ll_read_errorator::all_same_way([&reply, &hoid](const auto& e) {
        // 迭代失败时连同本对象已取得的头部一起作废。
        set_sub_read_error(reply, hoid, -e.value());
        return ll_read_errorator::now();
      }));
  }
}

// 将 Crimson 存储事务适配为共享读改写流水线可调度的操作。
struct ECCrimsonOp : ECCommon::RMWPipeline::Op {
  // 持有转换后的对象级修改及关联上下文，供规划和生成分片事务使用。
  PGTransactionUPtr t;
  // 借用 PG 日志，生成分片事务时仍需查询它。
  const PGLog &pg_log;

  // 当前实现不给流水线提供迁移水位更新目标。
  std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) override {
    // TODO: Implement migration watermark logic
    return std::nullopt;  // For now, return empty (no migration)
  }

  // 按原操作顺序把存储事务翻译为以逻辑对象为单位的修改。
  static PGTransactionUPtr translate_transaction(
    ceph::os::Transaction&& t,
    crimson::osd::ObjectContextRef &&obc,
    crimson::osd::ObjectContextRef &&new_clone,
    crimson::osd::ObjectContextRef &&rollback_to,
    crimson::osd::ObjectContextRef &&head_obc)
  {
    auto t_pg = std::make_unique<PGTransaction>();
    // 先登记目标上下文，让编码阶段可访问对象状态与属性缓存。
    t_pg->add_obc(std::move(obc));
    // as PrimaryLogPG::issue_repop() does, so that ECTransaction
    // updates the attr_cache of the clone too
    // 新建克隆也要接收本次事务引起的属性缓存变化。
    if (new_clone) {
      t_pg->add_obc(std::move(new_clone));
    }
    // as PrimaryLogPG::_rollback_to() does, so that ECTransaction
    // can read the OI and the xattrs of the source of the clone op
    // 回滚时提供源克隆的对象信息和属性。
    if (rollback_to) {
      t_pg->add_obc(std::move(rollback_to));
    }
    // as classic issue_repop() does with ctx->head_obc
    // 操作涉及独立的头对象时一并保留它的上下文。
    if (head_obc) {
      t_pg->add_obc(std::move(head_obc));
    }
    auto i = std::begin(t);
    // 每轮解出一条操作，再按操作类型消费对应的变长负载。
    while (i.have_op()) {
      auto* op = i.decode_op();
      logger().debug("ECBackend::{} decoded op={} ghobj={} dest_ghobj={}",
		     __func__,
		     static_cast<uint32_t>(op->op),
		     i.get_oid(op->oid),
		     i.get_oid(op->dest_oid));
      switch (op->op) {
      // 空操作没有对象参数，无法映射成带对象的占位操作。
      case ceph::os::Transaction::OP_NOP:
	// please notice PG::Transaction nop() takes hoid but
	// the os::Transaction::nop() is parameterless.
	continue;
      case ceph::os::Transaction::OP_CREATE:
	// 只取逻辑对象标识，物理分片由编码阶段分配。
	t_pg->create(i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_TOUCH:
	// 触碰对象也按创建语义登记。
	t_pg->create(i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_REMOVE:
	// 将删除纳入同一对象的修改序列。
	t_pg->remove(i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_SETATTR:
	{
	// 单属性负载先编码名称，再编码值。
	auto name = i.decode_string();
	ceph::bufferlist bl;
        i.decode_bl(bl);
	// 将解出的名称和值关联到当前操作的目标对象。
	t_pg->setattr(i.get_oid(op->oid).hobj,
		      name,
		      bl);
	}
	break;
      case ceph::os::Transaction::OP_SETATTRS:
	{
	std::map<std::string, ceph::bufferlist, std::less<>> aset;
        // 批量属性按整张映射解码后交给对象事务。
        i.decode_attrset(aset);
	t_pg->setattrs(i.get_oid(op->oid).hobj, aset);
	}
	break;
      case ceph::os::Transaction::OP_RMATTR:
	// 删除只消费属性名，不读取值。
	t_pg->rmattr(i.get_oid(op->oid).hobj, i.decode_string());
	break;
      case ceph::os::Transaction::OP_RMATTRS:
	// 对象事务没有整组删除属性的对应操作，遇到即中止。
	ceph_abort_msg("Not present in PGTransaction");
	break;
      case ceph::os::Transaction::OP_OMAP_CLEAR:
	// 清空该对象的键值映射。
	t_pg->omap_clear(i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_OMAP_SETKEYS:
	{
	std::map<std::string, ceph::bufferlist> aset;
	// 把批量设置的键和值还原为映射。
	i.decode_attrset(aset);
	t_pg->omap_setkeys(i.get_oid(op->oid).hobj, aset);
	}
	break;
      case ceph::os::Transaction::OP_OMAP_RMKEYS:
	{
	bufferlist keys_bl;
        // 删除键集合沿用编码后的缓冲区交给对象事务。
        i.decode_keyset_bl(&keys_bl);
	t_pg->omap_rmkeys(i.get_oid(op->oid).hobj, keys_bl);
	}
	break;
      case ceph::os::Transaction::OP_OMAP_RMKEYRANGE:
	{
	// 按编码顺序取删除范围的两端，避免颠倒边界。
	std::string first = i.decode_string();
	std::string last = i.decode_string();
	t_pg->omap_rmkeyrange(i.get_oid(op->oid).hobj, first, last);
	}
	break;
      case ceph::os::Transaction::OP_OMAP_SETHEADER:
	{
	ceph::bufferlist bl;
	// 头部使用独立缓冲区，无须解码成键值对。
	i.decode_bl(bl);
	t_pg->omap_setheader(i.get_oid(op->oid).hobj, bl);
	}
	break;
      case ceph::os::Transaction::OP_WRITE:
	{
	ceph::bufferlist bl;
	// 取出本次写入的负载，保留逻辑字节偏移、长度和访问提示。
	i.decode_bl(bl);
	t_pg->write(i.get_oid(op->oid).hobj,
		    op->off,
		    op->len,
		    bl,
		    i.get_fadvise_flags());
	}
	break;
      case ceph::os::Transaction::OP_ZERO:
	// 记录应清零的逻辑区间，交给写计划拆分。
	t_pg->zero(i.get_oid(op->oid).hobj, op->off, op->len);
	break;
      case ceph::os::Transaction::OP_TRUNCATE:
	// 截断操作的偏移字段表示新的对象字节长度。
	t_pg->truncate(i.get_oid(op->oid).hobj, op->off);
	break;
      case ceph::os::Transaction::OP_SETALLOCHINT:
	// 转交预期对象大小、写入大小及分配提示位。
	t_pg->set_alloc_hint(i.get_oid(op->oid).hobj,
			     op->expected_object_size,
			     op->expected_write_size,
			     op->hint);
        break;
      case ceph::os::Transaction::OP_CLONERANGE2:
	// 范围克隆先传源再传目标，两个偏移分别属于各自对象。
	t_pg->clone_range(i.get_oid(op->oid).hobj,
			  i.get_oid(op->dest_oid).hobj,
			  op->off,
			  op->len,
			  op->dest_off);
	break;
      case ceph::os::Transaction::OP_CLONE:
	// 整对象克隆接口将目标放在源之前，参数顺序与范围克隆不同。
	t_pg->clone(i.get_oid(op->dest_oid).hobj, i.get_oid(op->oid).hobj);
        break;
      // 集合管理操作不能下沉为单个 PG 的对象修改。
      case ceph::os::Transaction::OP_MKCOLL:
      case ceph::os::Transaction::OP_RMCOLL:
      case ceph::os::Transaction::OP_COLL_REMOVE:
      case ceph::os::Transaction::OP_COLL_SETATTR:
      case ceph::os::Transaction::OP_COLL_RMATTR:
      case ceph::os::Transaction::OP_COLL_SETATTRS:
      case ceph::os::Transaction::OP_COLL_HINT:
      case ceph::os::Transaction::OP_COLL_SET_BITS:
      case ceph::os::Transaction::OP_COLL_ADD:
      case ceph::os::Transaction::OP_COLL_MOVE_RENAME:
      case ceph::os::Transaction::OP_TRY_RENAME:
      case ceph::os::Transaction::OP_SPLIT_COLLECTION2:
      case ceph::os::Transaction::OP_MERGE_COLLECTION:
        ceph_abort_msg("Coll-related ops shouldn't be associated with PGTransaction");
      default:
        // 未识别操作直接中止，避免静默丢弃部分事务。
        ceph_abort_msg("Unknown OP");
      }
    }
    return t_pg;
  }

  // 构造时完成事务转换，之后由流水线持有参与对象。
  ECCrimsonOp(ceph::os::Transaction&& t,
              crimson::osd::ObjectContextRef &&obc,
              crimson::osd::ObjectContextRef &&new_clone,
              crimson::osd::ObjectContextRef &&rollback_to,
              crimson::osd::ObjectContextRef &&head_obc,
              const PGLog &pg_log,
       ECCommon::RMWPipeline& rmw_pipeline)
    : Op(rmw_pipeline),
      t(translate_transaction(std::move(t), std::move(obc),
                              std::move(new_clone),
                              std::move(rollback_to),
                              std::move(head_obc))),
      pg_log(pg_log) {
  }

  // 写前读准备好后按既定计划生成各分片的实际存储事务。
  void generate_transactions(
      ceph::ErasureCodeInterfaceRef &ec_impl,
      pg_t pgid,
      const ECUtil::stripe_info_t &sinfo,
      std::map<hobject_t, ECUtil::shard_extent_map_t> *written,
      shard_id_map<ceph::os::Transaction> *transactions,
      DoutPrefixProvider *dpp,
      const OSDMapRef &osdmap,
      bool &first_write_in_interval,
      ECOmapJournal &ec_omap_journal) final
  {
    assert(t);
    // 结合远端区间和日志生成写入范围、分片事务及临时对象增删记录。
    ECTransaction::generate_transactions(
      t.get(),
      plan,
      ec_impl,
      pgid,
      sinfo,
      remote_shard_extent_map,
      log_entries,
      written,
      transactions,
      &temp_added,
      &temp_cleared,
      dpp,
      osdmap,
      first_write_in_interval,
      ec_omap_journal,
      pg_log);
  }

  // 决定该分片是否需要参与本轮事务及后续日志前滚。
  bool skip_transaction(
      std::set<shard_id_t> &pending_roll_forward,
      shard_id_t shard,
      ceph::os::Transaction &transaction) final {
    // 仅在流水线允许跳过时才调用此判断，恢复中仍可能发送只带日志的空事务。
    if (transaction.empty()) {
      return true;
    }
    // 非空分片保留在待前滚集合中并继续派发。
    pending_roll_forward.insert(shard);
    return false;
  }
};

// 将共享流水线的全体提交回调转换成 Crimson 可等待的完成信号。
class C_AllSubWritesCommited : public Context {
  // 兑现端由回调对象独占。
  seastar::promise<> on_complete;
public:
  C_AllSubWritesCommited() = default;

  // 流水线结束队首写操作时调用，此实现不检查整数参数。
  void finish(int) override {
    on_complete.set_value();
  }

  // PG 通过这个等待端跟踪整笔写的完成。
  PGBackend::interruptible_future<> get_future() {
    return on_complete.get_future();
  }
};

// Each shard's snap mapper must know the clones, as in classic
// log_operation(). See: https://tracker.ceph.com/issues/84624
// 只要日志中有实际快照编号，就需要考虑更新克隆索引。
static bool has_clone_entries(const std::vector<pg_log_entry_t> &log_entries)
{
  return std::any_of(
    log_entries.begin(), log_entries.end(),
    [](const pg_log_entry_t &e) { return e.soid.snap < CEPH_MAXSNAP; });
}

// 主分片接管 PG 事务，启动读改写并分别返回启动和完成信号。
ECBackend::rep_op_fut_t
ECBackend::submit_transaction(const std::set<pg_shard_t> &pg_shards,
                              crimson::osd::ObjectContextRef&& obc,
			      crimson::osd::ObjectContextRef&& new_clone,
			      crimson::osd::ObjectContextRef&& rollback_to,
			      crimson::osd::ObjectContextRef&& head_obc,
                              ceph::os::Transaction&& txn,
                              osd_op_params_t&& osd_op_p,
                              epoch_t min_epoch, epoch_t max_epoch,
			      std::vector<pg_log_entry_t>&& log_entries,
                              const PGLog &pg_log)
{
  LOG_PREFIX(ECBackend::submit_transaction);
  // 在移交上下文前取得目标标识，后续由转换后的事务保留上下文。
  const hobject_t& hoid = obc->obs.oi.soid;
  DEBUGDPP("hoid={} attr_cache={}", dpp, hoid, obc->attr_cache);
  // 这里不按传入的分片集合和纪元自行派发，读改写流水线通过 PG 监听器选取目标。
  // 将可能参与克隆或回滚的上下文一起移入操作。
  auto op =
    std::make_unique<ECCrimsonOp>(
      std::move(txn), std::move(obc), std::move(new_clone),
      std::move(rollback_to), std::move(head_obc), pg_log, rmw_pipeline);
  op->hoid = hoid;
  //op->delta_stats = delta_stats;
  // 本次版本和裁剪边界来自 PG 已准备好的操作参数。
  op->version = osd_op_p.at_version;
  op->trim_to = osd_op_p.pg_trim_to;
  // 取两个已提交边界的较大值，避免落后于流水线已知进度。
  op->pg_committed_to =
    std::max(osd_op_p.pg_committed_to, rmw_pipeline.committed_to);
  // 关联本次日志条目以便各分片同步记录版本。
  op->log_entries = std::move(log_entries);
  //std::swap(op->updated_hit_set_history, hset_history);
  // 注册全体提交回调，由共享流水线按队列顺序完成。
  auto on_all_commit = new C_AllSubWritesCommited;
  op->on_all_commit = on_all_commit;
  // 本地事务号关联子写回复，客户端请求号另行保存。
  op->tid = shard_services.get_tid();
  op->reqid = osd_op_p.req_id;
  // 此处没有经典 OSD 的请求指针。
  op->client_op = nullptr; //client_op;
  //if (client_op) {
  //  op->trace = client_op->pg_trace;
  //}
  // 结合条带布局和缓存状态规划需要预读及覆盖的区间。
  op->plan = ECCommon::get_write_plan(
    sinfo,
    *(op->t),
    read_pipeline,
    rmw_pipeline,
    &dpp);
  const auto tid = op->tid;
  INFODPP("tid={} hoid={} starting", dpp, tid, op->hoid);
  // 移交所有权后由流水线调度，不能再经原指针访问操作。
  rmw_pipeline.start_rmw(std::move(op));
  DEBUGDPP("tid={} started ec op", dpp, tid);
  // 第一个等待项立即就绪，第二个要等队首提交和缓存操作都结束。
  return make_ready_future<rep_op_ret_t>(
    seastar::now(),
    on_all_commit->get_future().then_interruptible([FNAME, tid, &dpp=this->dpp] {
      DEBUGDPP("tid={} finished completely", dpp, tid);
      return seastar::now();
    })
  );
}

// 本地与远端子写共用同一套分片事务组装和提交顺序。
ECBackend::write_iertr::future<>
ECBackend::handle_sub_write(
  pg_shard_t from,
  ECSubWrite &&op,
  ECListener& pg,
  std::optional<ceph::os::Transaction> &&snap_txn)
{
  LOG_PREFIX(ECBackend::handle_sub_write);
  INFODPP("tid={} hoid={} from={}", dpp, op.tid, op.soid, from);
  // 先登记本轮新增的临时对象，供后续清理跟踪。
  if (!op.temp_added.empty()) {
    add_temp_obj(std::begin(op.temp_added), std::end(op.temp_added));
  }
  // txn.append(op.t) requires matching data_features
  // 沿用子事务的数据特性，满足追加事务的兼容要求。
  ceph::os::Transaction txn{op.t.get_data_features()};
  // As the classic ECBackend::handle_sub_write() does, apply the write
  // before the log update: rolling the log forward can apply the omap
  // updates of an older entry to the object that this write stashes
  // (see pg_log_trim::Trimmer::ec_omap()).
  // 先写对象再推进日志，以便旧日志的键值更新落到正确的暂存版本。
  txn.append(op.t);
  // 回填或异步恢复路径可能收不到常规删除事务。
  if (op.backfill_or_async_recovery) {
    // 为每个待移除的临时对象显式追加本分片删除操作。
    for (const auto& obj : op.temp_removed) {
      INFODPP("tid={} hoid={} removing object since we won't get the transaction",
	      dpp, op.tid, obj);
      txn.remove(coll->get_cid(),
		 ghobject_t{obj, ghobject_t::NO_GEN, get_shard()});
    }
  }
  // 从后端跟踪集合撤销这些临时对象，此时事务尚未提交。
  clear_temp_objs(op.temp_removed);
  DEBUGDPP("tid={} hoid={} missing before", dpp, op.tid, op.soid);

  // Primary-capable shards journal the deletes too, as classic
  // handle_sub_write().
  // 池支持键值时，只有当前不是主分片但可担任主分片的副本在这里补记删除。
  if (pg.get_pool().supports_omap() &&
      !pg.pgb_is_primary() &&
      !sinfo.is_nonprimary_shard(pg.whoami_shard().shard)) {
    // 逐条识别删除、丢失删除、替换及目标非快照的克隆。
    for (const auto& e : op.log_entries) {
      if (e.is_delete() || e.is_lost_delete() || e.is_replace() ||
          (e.is_clone() && !e.soid.is_snap())) {
        // 回填或异步恢复子写不在此追加删除日志。
        if (!op.backfill_or_async_recovery) {
          DEBUGDPP("tid={} appending delete to journal: {} version={}",
                   dpp, op.tid, e.soid, e.version.version);
          // 用对象版本区分删除代次，并单独标识丢失删除。
          ec_omap_journal.append_delete(
            e.soid, e.version.version, e.is_lost_delete());
        }
      }
    }
  }

  // flag set to true during async recovery
  bool async = false;
  // 本地仍缺失目标时按异步恢复情形记账。
  if (pg.is_missing_object(op.soid)) {
    async = true;
    DEBUGDPP("tid={} hoid={} is missing", dpp, op.tid, op.soid);
    // 逐条推进本地缺失对象的事件记录，再移交整批日志。
    for (const auto& e: op.log_entries) {
      DEBUGDPP("tid={} add_next_event entry={} is_delete={}",
	       dpp, op.tid, e, e.is_delete());
      pg.add_local_next_event(e);
    }
  }
  // 将日志与对象变更放入同一事务，区分是否带实际修改和本地是否缺失。
  pg.log_operation(
    std::move(op.log_entries),
    op.updated_hit_set_history,
    op.trim_to,
    op.pg_committed_to,
    op.pg_committed_to,
    !op.backfill_or_async_recovery,
    txn,
    async);
  // snap mapper keys are not log keys: their place after the log is fine
  // 快照索引已准备好时追加到同一次提交。
  if (snap_txn) {
    txn.append(*snap_txn);
  }
  DEBUGDPP("line={}", dpp, __LINE__);
  // 空版本的前滚占位事务不能推进已应用版本。
  if (op.at_version != eversion_t()) {
    // dummy rollforward transaction doesn't get at_version
    // (and doesn't advance it)
    // 这里通知 PG 已应用，存储提交仍在后面。
    pg.op_applied(op.at_version);
  }
  DEBUGDPP("line={}", dpp, __LINE__);
  // op is the caller's: copy what is needed after the commit
  // 只保留跨等待所需的值，调用者的子写引用可能先失效。
  const auto tid = op.tid;
  const auto at_version = op.at_version;
  // submitted before the first suspension, as the callers count on
  // 首次挂起前发起事务，调用方据此释放日志顺序许可。
  co_await interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(store, coll, std::move(txn)));
  DEBUGDPP("tid={} transaction commited!", dpp, tid);
  // Only now is the write (including backfill/async-recovery sub-writes)
  // actually durable in the local object store; let a waiting scrub
  // chunk scan on this shard proceed against it.
  // 本地提交成功且版本有效后，才通知等待该版本的 PG 清洗任务。
  if (at_version != eversion_t()) {
    pg.on_sub_write_applied(at_version);
  }
}

// 主分片直接执行自己的子读，使用与远端相同的结果合并路径。
ECBackend::ll_read_ierrorator::future<>
ECBackend::local_sub_read(ECSubRead op)
{
  auto read = handle_rep_read_op(op);
  // 等待前记录是否已经就绪，区分本次等待是否会让出执行权。
  const bool ready = read.available();
  auto reply = co_await std::move(read);
  // 即时完成时主动让出当前调用栈，避免回复重入仍在遍历的缓存。
  if (ready) {
    // Don't reply on the caller's stack: ECExtentCache may still be
    // iterating its ops.
    co_await interruptor::make_interruptible(seastar::yield());
  }
  // 合并结果可能触发补读或整个读请求的完成回调。
  co_await handle_rep_read_reply(reply);
}

// 将共享流水线的同步入口转成拥有子读参数的协程。
void ECBackend::handle_sub_read_n_reply(
  pg_shard_t from,
  ECSubRead &op,
  const ZTracer::Trace &)
{
  // 入口不等待返回值，读进度由回复路径推进。
  std::ignore = local_sub_read(std::move(op));
}

// 从共享流水线接收主分片自己的子写。
void ECBackend::handle_sub_write(
  pg_shard_t from,
  OpRequestRef msg,
  ECSubWrite &op,
  const ZTracer::Trace &trace,
  ECListener& eclistener)
{
  LOG_PREFIX(ECBackend::handle_sub_write);
  const auto tid = op.tid;
  DEBUGDPP("tid={} hoid={}", dpp, tid, op.soid);
  // ECCommon's listener is the PG (PGBackend::create())
  // 监听器由本 PG 提供，异步执行结束后由本地回复推进写队列。
  std::ignore = handle_local_sub_write(
    from, op, static_cast<crimson::osd::PG&>(eclistener)
  ).handle_error_interruptible(
    // 未预期的写错误在此按断言处理。
    crimson::ct_error::assert_all("unexpected error"));
}

// 在主分片串行安排日志写入，提交等待可与后继子写重叠。
ECBackend::write_iertr::future<>
ECBackend::handle_local_sub_write(
  pg_shard_t from,
  ECSubWrite &op,
  crimson::osd::PG& pg)
{
  LOG_PREFIX(ECBackend::handle_local_sub_write);
  const auto tid = op.tid;
  // 只为常规写中涉及克隆的日志更新快照索引。
  const bool update_snaps = !op.backfill_or_async_recovery &&
    has_clone_entries(op.log_entries);
  std::optional<seastar::semaphore_units<>> in_order;
  // 无需异步准备索引时才尝试立即取得唯一许可。
  if (!update_snaps) {
    in_order = seastar::try_get_units(local_log_order, 1);
  }
  // 已获许可即可在调用方的子写仍然有效时直接发起提交。
  if (in_order) {
    // none waits: apply it at once
    auto committed = handle_sub_write(from, std::move(op), pg, std::nullopt);
    // 日志已登记且事务已发起，先归还许可再等本地持久化。
    in_order->return_all();
    co_await std::move(committed);
  } else {
    // update_snap_map() can wait; op is on the caller's stack, so take it
    ECSubWrite held;
    // 排队或更新索引可能挂起，先把调用栈上的内容接管到协程。
    held.claim(op);
    // 等待与其他本地子写及 PG 直接写日志共用的许可。
    auto units = co_await interruptor::make_interruptible(
      seastar::get_units(local_log_order, 1));
    std::optional<ceph::os::Transaction> snap_txn;
    // 持有许可准备快照索引，防止后来的日志越过本次写。
    if (update_snaps) {
      snap_txn.emplace(held.t.get_data_features());
      co_await pg.update_snap_map(held.log_entries, *snap_txn);
    }
    // 预备事务随子写一同提交，等待期间不再占用许可。
    auto committed = handle_sub_write(
      from, std::move(held), pg, std::move(snap_txn));
    units.return_all();
    co_await std::move(committed);
  }
  ECListener& listener = pg;
  // 只有主分片才通过此路径给自己确认。
  assert(listener.pgb_is_primary());
  ECSubWriteReply reply;
  // 沿用原事务号，在提交成功后同时确认应用和提交。
  reply.tid = tid;
  //reply.last_complete = last_complete;
  reply.committed = true;
  reply.applied = true;
  // 用本地 PG 分片身份标记回复来源。
  reply.from = listener.whoami_shard();
  DEBUGDPP("tid={} reply_from={}", dpp, tid, reply.from);
  // 自身确认也计入同一笔写的待提交计数。
  co_await handle_rep_write_reply(std::move(reply));
}

// 让 PG 的其他日志写入路径排在先前本地子写之后。
ECBackend::interruptible_future<seastar::semaphore_units<>>
ECBackend::order_local_log()
{
  // 将许可交给调用方持有，等待受 PG 中断条件约束。
  return interruptor::make_interruptible(seastar::get_units(local_log_order, 1));
}

// 非主分片接收网络子写，在有序处理阶段内完成日志登记。
ECBackend::interruptible_future<ECBackend::rep_write_ret_t>
ECBackend::handle_rep_write_op(
  Ref<MOSDECSubOpWrite> m,
  crimson::osd::PG& pg)
{
  LOG_PREFIX(ECBackend::handle_rep_write_op);
  const auto tid = m->op.tid;
  DEBUGDPP("tid={} hoid={} from={}", dpp, tid, m->op.soid, m->op.from);
  std::optional<ceph::os::Transaction> snap_txn;
  // 仅常规克隆操作需要先异步组装快照映射事务。
  if (!m->op.backfill_or_async_recovery &&
      has_clone_entries(m->op.log_entries)) {
    // update_snap_map() can wait; ECRepRequest holds the process stage, so
    // the log order is kept
    snap_txn.emplace(m->op.t.get_data_features());
    // 调用方仍占用处理阶段，等待索引更新不会让后续子写抢先记日志。
    co_await pg.update_snap_map(m->op.log_entries, *snap_txn);
  }
  // 外层返回后可进入并发等待阶段，发送回复前仍须等待元组内的提交。
  co_return rep_write_ret_t(
    handle_sub_write(
      m->op.from, std::move(m->op), pg, std::move(snap_txn)
    ).handle_error_interruptible(
      crimson::ct_error::assert_all("unexpected error")
    ).then_interruptible([&pg] {
      std::ignore = pg;
      // 正常提交的此条路径要求本地仍为非主分片。
      assert(!pg.pgb_is_primary());
    }));
}

// 按事务号查找主分片在途写并推进提交队列。
ECBackend::write_iertr::future<>
ECBackend::handle_rep_write_reply(ECSubWriteReply&& op)
{
  LOG_PREFIX(ECBackend::handle_rep_write_reply);
  DEBUGDPP("tid={} handling reply from osd={}", dpp, op.tid, op.from.osd);
  // 写回复要求事务仍在表中，没有像迟到读回复那样的忽略分支。
  assert(rmw_pipeline.tid_to_op_map.contains(op.tid));
  const auto& from = op.from;
  auto& wop = *rmw_pipeline.tid_to_op_map.at(op.tid);
  // 单独的已应用标志不能抵扣持久化确认。
  if (op.committed) {
    // TODO: trace.event("sub write committed");
    DEBUGDPP("tid={} hoid={} from={} pending_commits={}",
	     dpp, op.tid, wop.hoid, from, wop.pending_commits);
    // 计数必须为正，此处没有按来源去重。
    ceph_assert(wop.pending_commits > 0);
    --wop.pending_commits;
    // update_peer_last_complete_ondisk() is called by the higher
    // layer handler: PG::handle_rep_write_reply().
  }
  // 归零后还要检查队首顺序和未完成缓存操作。
  if (wop.pending_commits == 0) {
    rmw_pipeline.try_finish_rmw();
  }
  return write_iertr::now();
}

// 按分片物理区间读本地集合，本实现不再拆分区间。
ECBackend::ll_read_errorator::future<ceph::bufferlist>
ECBackend::maybe_chunked_read(
  const hobject_t& obj,
  const ECSubRead& op,
  const uint64_t off,
  const uint64_t size,
  const uint32_t flags)
{
  LOG_PREFIX(ECBackend::maybe_chunked_read);
  DEBUGDPP("tid={} hoid={} off={} size={} flags={}", dpp, op.tid, obj, off, size, flags);
  DEBUGDPP("tid={} ghobj={}", dpp, op.tid, ghobject_t{obj, ghobject_t::NO_GEN, get_shard()});
  // 使用本地分片号和当前代对象，把字节偏移、长度和标志原样下传。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
    store,
    coll, ghobject_t{obj, ghobject_t::NO_GEN, get_shard()}, off, size, flags);
}

// 委托共享读流水线选择分片、重构并调用结果回调。
void ECBackend::objects_read_and_reconstruct(
  const std::map<hobject_t, std::list<ec_align_t>> &reads,
  bool fast_read,
  uint64_t object_size,
  GenContextURef<ec_extents_t &&> &&func)
{
  return read_pipeline.objects_read_and_reconstruct(
    reads, fast_read, object_size, std::move(func));
}

// 写前读直接移交已规划的请求及其完成回调。
void ECBackend::objects_read_and_reconstruct_for_rmw(
  std::map<hobject_t, ECCommon::read_request_t> &&to_read,
  GenContextURef<ECCommon::ec_extents_t&&> &&func)
{
  return read_pipeline.objects_read_and_reconstruct_for_rmw(
    std::move(to_read), std::move(func));
}

// 网络子读在成功或异常结束前都要保留承载区间列表的消息。
ECBackend::ll_read_ierrorator::future<ECSubReadReply>
ECBackend::handle_rep_read_op(Ref<MOSDECSubOpRead> m)
{
  return handle_rep_read_op(m->op).finally([m=std::move(m)] {});
}

// 汇集本分片的区间数据、属性和恢复所需键值，按对象隔离错误。
ECBackend::ll_read_ierrorator::future<ECSubReadReply>
ECBackend::handle_rep_read_op(ECSubRead& op)
{
  LOG_PREFIX(ECBackend::handle_rep_read_op);
  using read_ertr = crimson::os::FuturizedStore::Shard::read_errorator;
  ECSubReadReply reply;
  // 回复携带本地 PG 分片身份和主分片分配的事务号。
  reply.from = whoami;
  reply.tid = op.tid;
  DEBUGDPP("tid={} to_read={}", dpp, op.tid, op.to_read);
  // op holds the extent lists across the reads; the caller keeps it alive.
  // See: https://tracker.ceph.com/issues/84439
  // 先按对象再按物理区间顺序读取，等待期间由调用方保留请求。
  for (const auto& [obj, op_list] : op.to_read) {
    for (const auto& [off, size, flags] : op_list) {
      // `obj=obj` is workaround for Clang's bug:
      // https://www.reddit.com/r/LLVM/comments/s0ykcj/why_does_clang_fail_with_error_reference_to_local/?rdt=36162
      // 将存储读及其结果处理纳入可中断等待。
      co_await interruptor::make_interruptible(maybe_chunked_read(
        obj, op, off, size, flags
      ).safe_then([&reply, obj=obj, off=off, size=size, FNAME,
                   &dpp=this->dpp] (auto&& result_bl) {
        DEBUGDPP("tid={} hoid={} requested={} len={}", dpp, reply.tid, obj, size, result_bl.length());
        // 同一对象已有失败时丢弃后续成功数据。
        if (reply.errors.contains(obj)) {
          // another extent failed: send only the error, as classic
          return read_ertr::now();
        }
        // 记录分片内字节偏移，供主分片定位返回数据。
        reply.buffers_read[obj].emplace_back(off, std::move(result_bl));
        return read_ertr::now();
      }).handle_error(read_ertr::all_same_way([&reply, obj=obj, FNAME, this] (const auto& e) {
        assert(e.value() > 0);
        // 快速读遇到尚未恢复的对象只改变日志级别，仍会记入错误。
        if (e.value() == ENOENT && fast_read) {
          // a fast read asks every shard, and one being recovered may not
          // have the object yet
          INFODPP("tid={} hoid={} ENOENT reading, fast read, probably ok", dpp, reply.tid, obj);
        } else {
          ERRORDPP("tid={} hoid={} error={} reading", dpp, reply.tid, obj, e.value());
          // TODO: clog error logging
        }
        // send the first error and no data, as classic
        // 删除先前成功的区间，用插入语义保留第一次失败的负错误码。
        reply.buffers_read.erase(obj);
        reply.errors.emplace(obj, -e.value());
        return read_ertr::now();
      })));
    }
  }
  DEBUGDPP("tid={} attrs_to_read={}", dpp, op.tid, op.attrs_to_read.size());
  // 数据读完后仅为明确要求属性的对象访问存储。
  for (const auto& obj_attr : op.attrs_to_read) {
    DEBUGDPP("tid={} hoid={} fulfilling attr request", dpp, reply.tid, obj_attr);
    // 已失败对象不能再混入成功属性。
    if (reply.errors.count(obj_attr)) {
      continue;
    }
    // 按当前物理分片取得整组属性，读完后移交给回复。
    co_await interruptor::make_interruptible(
      crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attrs>(
        store, coll, ghobject_t{obj_attr, ghobject_t::NO_GEN, get_shard()}, 0
      ).safe_then([&reply, obj_attr] (auto&& attrs) {
        reply.attrs_read[obj_attr] = std::move(attrs);
        return read_ertr::now();
      }, read_ertr::all_same_way([&reply, obj_attr] (const auto& e) {
        assert(e.value() > 0);
        // 属性失败会同时撤回该对象的数据，避免主分片使用不完整结果。
        reply.attrs_read.erase(obj_attr);
        reply.buffers_read.erase(obj_attr);
        reply.errors[obj_attr] = -e.value();
        return read_ertr::now();
      })));
  }
  // 最后利用已读属性决定恢复还需读取哪些键值。
  co_await sub_read_omaps(op, reply);
  co_return std::move(reply);
}

// 合并消息内的回复时保留消息引用至等待链结束。
ECBackend::ll_read_ierrorator::future<>
ECBackend::handle_rep_read_reply(Ref<MOSDECSubOpReadReply> m)
{
  return handle_rep_read_reply(m->op).finally([m=std::move(m)] {});
}

// 主分片每收到一个子读回复就更新在途索引并判断能否解码。
ECBackend::ll_read_ierrorator::future<>
ECBackend::handle_rep_read_reply(ECSubReadReply& mop)
{
  LOG_PREFIX(ECBackend::handle_rep_read_reply);
  const auto& from = mop.from;
  DEBUGDPP("from={} reply={}", dpp, from, mop);
  // 请求已取消或冗余读已提前结束时直接忽略迟到回复。
  if (!read_pipeline.tid_to_read_map.contains(mop.tid)) {
    //canceled
    DEBUGDPP("tid={} canceled", dpp, mop.tid);
    return ll_read_ierrorator::now();
  }
  auto& rop = read_pipeline.tid_to_read_map.at(mop.tid);
  // 依条带布局汇入数据与错误，按池能力处理键值结果。
  merge_sub_read_reply(
    sinfo, read_pipeline.get_parent()->get_pool().supports_omap(), mop,
    rop.to_read, rop.complete, rop.debug_log, &dpp);
  {
    // 从来源分片的反向索引中注销本次事务。
    auto it = read_pipeline.shard_to_read_map.find(from);
    assert(it != std::end(read_pipeline.shard_to_read_map));
    // second is a set of all ongoing requests
    auto& txc_registry = it->second;
    // 事务仍在途时要求该来源确有未完成请求，重复回复会违反断言。
    assert(txc_registry.contains(mop.tid));
    txc_registry.erase(mop.tid);
  }
  // 同时从事务自己的等待集合中移除来源。
  assert(rop.in_progress.contains(from));
  rop.in_progress.erase(from);
  // For redundant reads check for completion as each shard comes in,
  // or in a non-recovery read check for completion once all the shards read.
  unsigned is_complete = 0;
  bool need_resend = false;
  bool all_sub_reads_done = rop.in_progress.empty();
  // 冗余读逐份检查能否提前完成，普通读等本轮回复收齐。
  if (rop.do_redundant_reads || all_sub_reads_done) {
    // 同一事务可包含多个对象，逐个核对解码输入和元数据。
    for (auto &&[oid, read_result]: rop.complete) {
      shard_id_set have;
      // 从已处理请求提取可用的分片编号。
      read_result.processed_read_requests.populate_shard_id_set(have);
      shard_id_set dummy_minimum;
      shard_id_set want_to_read;
      // 目标分片集合由原读计划决定。
      rop.to_read.at(oid).shard_want_to_read.
          populate_shard_id_set(want_to_read);

      // If all reads are done, we can safely assume that zero buffers can
      // be applied.
      // 本轮全部返回后才把允许补零的分片计入可用集合。
      if (all_sub_reads_done) {
        rop.to_read.at(oid).zeros_for_decode.populate_shard_id_set(have);
      }

      // 元数据不足时保留输入输出错误，不进入解码判定。
      int err = -EIO; // If attributes or the omap needed but not read.
      const auto& to_read = rop.to_read.at(oid);
      const auto& complete = rop.complete.at(oid);
      // 只有明确要求属性时才检查属性是否已取得。
      const bool attrs_satisfied = !to_read.want_attrs || complete.attrs;
      // the omap comes from one shard: it must not have failed
      bool omap_satisfied = true;
      // 池支持键值且请求了头部或键时，检查指定来源是否失败。
      if (read_pipeline.get_parent()->get_pool().supports_omap() &&
          (to_read.want_omap_header || to_read.want_omap_keys)) {
        for (const auto& [shard, shard_read] : to_read.shard_reads) {
          // 键值只取自一个来源，找到它即可停止查找。
          if (shard_read.omap_source) {
            if (complete.errors.contains(shard_read.pg_shard)) {
              omap_satisfied = false;
            }
            break;
          }
        }
      }
      // 元数据条件满足后由编码插件判定现有组合能否还原目标。
      if (attrs_satisfied && omap_satisfied) {
        err = ec_impl->minimum_to_decode(want_to_read, have, dummy_minimum);
      }

      if (err) {
	DEBUGDPP("tid={} hoid={} minimum_to_decode failed err={}", dpp, mop.tid, oid, err);
        // 仍有回复在途时先等它们，收齐后才寻找替代来源。
        if (all_sub_reads_done) {
          // If we don't have enough copies, try other pg_shard_ts if available.
          // During recovery there may be multiple osds with copies of the same shard,
          // so getting EIO from one may result in multiple passes through this code path.
          // 重新规划剩余来源，恢复期间同一分片编号可能对应多个节点。
          int r = read_pipeline.send_all_remaining_reads(oid, rop);
          // 普通读有补读方案时暂不计入完成数。
          if (r == 0 && !rop.do_redundant_reads) {
            // We found that new reads are required to do a decode.
            need_resend = true;
            continue;
           }
          // else insufficient shards are available, keep the errors.

          // Couldn't read any additional shards so handle as completed with errors
          // We don't want to confuse clients / RBD with objectstore error
          // values in particular ENOENT.  We may have different error returns
          // from different shards, so we'll return minimum_to_decode() error
          // (usually EIO) to reader.  It is likely an error here is due to a
          // damaged pg.
          // 无法继续时保留汇总错误，避免把单个分片缺失当作整个对象不存在。
          rop.complete.at(oid).r = err;
          ++is_complete;
        }
      }

      // 能够解码仍需按配置决定是否接受部分分片失败。
      if (!err) {
        ceph_assert(rop.complete.at(oid).r == 0);
        if (!rop.complete.at(oid).errors.empty()) {
	  using crimson::common::local_conf;
	  // 开启错误检查时取错误映射首项作为该对象的结果。
	  if (local_conf()->osd_read_ec_check_for_errors) {
            err = rop.complete.at(oid).errors.begin()->second;
	    INFODPP("tid={} hoid={} not ignoring errors, use one shard err={}",
		    dpp, mop.tid, oid, err);
            rop.complete.at(oid).r = err;
	  } else {
	    INFODPP("tid={} hoid={} error(s) ignored, enough copies available",
		    dpp, mop.tid, oid);
            // 允许容错时清除已被可用分片弥补的错误。
            rop.complete.at(oid).errors.clear();
	  }
        }
        // avoid re-read for completed object as we may send remaining reads for uncopmpleted objects
        // 清除已完成对象的分片计划和属性需求，避免其他对象补读时重复发送。
        rop.to_read.at(oid).shard_reads.clear();
        rop.to_read.at(oid).want_attrs = false;
        ++is_complete;
      }
    }
  }
  // 补读优先于完成判定，统一派发本轮更新后的请求。
  if (need_resend) {
    read_pipeline.do_read_op(rop);
  } else if (rop.in_progress.empty() ||
             is_complete == rop.complete.size()) {
    // 无在途请求或所有对象均已得出结果时进入收尾。
    DEBUGDPP("complete readop={}", dpp, rop);
    /* If do_redundant_reads is set then there might be some in progress
     * reads remaining.  We need to make sure that these non-read shards
     * do not get padded. If there was no in progress read, then the zero
     * padding is allowed to stay.
     */
    // 提前结束时逐个排除仍在途的来源，不能把未返回的数据视为零。
    for (auto pg_shard : rop.in_progress) {
      for (auto &&[oid, read] : rop.to_read) {
        // 先转换成条带相对分片号再移除对应填充位置。
        read.zeros_for_decode.erase(sinfo.get_rel_shard(pg_shard.shard));
      }
    }
    // 共享流水线逐对象交付结果，执行结束回调并清理事务索引。
    read_pipeline.complete_read_op(std::move(rop));
  } else {
    INFODPP("readop={} not completed yet", dpp, rop);
  }
  // 当前回复处理结束并不代表整笔读已完成。
  return ll_read_ierrorator::now();
}

// 纠删码扩展属性由上下文缓存提供，绕到此接口只会得到无数据错误。
PGBackend::get_attr_ierrorator::future<ceph::bufferlist>
ECBackend::getxattr(
  const hobject_t& soid,
  std::string&& key) const
{
  // ENOSUPP! ECBackend reads xattr solely from the ObjectContext::attr_cache
  return crimson::ct_error::enodata::make();
}

} // namespace crimson::osd
