// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "pg_backend.h"

#include <charconv>
#include <optional>
#include <fmt/format.h>
#include <fmt/ostream.h>
#include "include/err.h" // for MAX_ERRNO
#include "include/utime_fmt.h"
#include <seastar/core/print.hh>

#include "messages/MOSDOp.h"
#include "os/Transaction.h"
#include "common/Checksummer.h"
#include "common/Clock.h"
#include "erasure-code/ErasureCodeInterface.h"
#include "erasure-code/ErasureCodePlugin.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/errorator-utils.h"
#include "crimson/common/tmap_helpers.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/pg.h"
#include "replicated_backend.h"
#include "replicated_recovery_backend.h"
#include "ec_backend.h"
#include "exceptions.h"
#include "osd/object_state_fmt.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

using std::runtime_error;
using std::string;
using std::string_view;
using crimson::common::local_conf;

namespace crimson::osd {

// PG 构造时确定数据布局，同一 PG 的对象操作复用这个后端。
std::unique_ptr<PGBackend>
PGBackend::create(pg_t pgid,
		  const pg_shard_t whoami,
		  const pg_pool_t& pool,
		  crimson::osd::PG& pg,
		  crimson::os::CollectionRef coll,
		  crimson::osd::ShardServices& shard_services,
		  const ec_profile_t& ec_profile,
		  DoutPrefixProvider &dpp,
		  ECListener &eclistener)
{
  // 按池类型选择读路径和事务提交协议。
  switch (pool.type) {
  case pg_pool_t::TYPE_REPLICATED:
    // 复制后端借用 PG，以便用副本回执推进写入版本。
    return std::make_unique<ReplicatedBackend>(pgid, whoami, pg,
					       coll, shard_services,
					       dpp);
  case pg_pool_t::TYPE_ERASURE:
    // 纠删码后端还需存储分区、条带布局、读写策略和 PG 事件接口。
    return std::make_unique<ECBackend>(whoami, coll, shard_services, pg.get_store_index(),
                                       std::move(ec_profile),
                                       pool.stripe_width,
				       pool.fast_read,
				       pool.allows_ecoverwrites(),
				       dpp,
				       eclistener);
  default:
    // 未知布局无法解释对象内容，直接中止构造。
    throw runtime_error(seastar::format("unsupported pool type '{}'",
                                        pool.type));
  }
}

namespace {

// The replicated rules: an object is recoverable if any shard has it and
// readable if this OSD has it.
// 复制池只需找到一份可用副本就有恢复来源。
class RecoverablePredicate : public IsPGRecoverablePredicate {
public:
  // 由缺失位置跟踪逻辑传入持有目标版本的分片集合。
  bool operator()(const std::set<pg_shard_t> &have) const override {
    return !have.empty();
  }
};

// 本地可读要求持有者中包含当前 PG 成员。
class ReadablePredicate : public IsPGReadablePredicate {
  // 保存 OSD 和数据分片身份，不能用执行线程编号代替。
  pg_shard_t whoami;
public:
  // 构造时固定本地身份，后续对不同对象复用判断。
  explicit ReadablePredicate(pg_shard_t whoami) : whoami(whoami) {}
  // 仅远端持有时仍需恢复，本地不能直接读。
  bool operator()(const std::set<pg_shard_t> &have) const override {
    return have.count(whoami);
  }
};

}

// 将新建的恢复条件交给调用方管理。
IsPGRecoverablePredicate *PGBackend::get_is_recoverable_predicate() const
{
  return new RecoverablePredicate();
}

// 为当前成员生成可读条件，纠删码后端可覆盖此规则。
IsPGReadablePredicate *PGBackend::get_is_readable_predicate() const
{
  return new ReadablePredicate(whoami);
}

// PG 映射已选定执行核，后端在该核借用分片服务，并另行绑定存储分区。
PGBackend::PGBackend(pg_shard_t whoami,
                     CollectionRef coll,
                     crimson::osd::ShardServices &shard_services,
                     store_index_t store_index,
		     DoutPrefixProvider &dpp)
  // 成员身份决定数据分片，集合引用限定本 PG 的存储范围。
  : whoami{whoami},
    coll{coll},
    shard_services{shard_services},
    dpp{dpp},
    // 按分区索引取得存储路由，with_store 本地直调或跨核执行后把结果送回原核。
    store{shard_services.get_store(store_index)}
{
}

// 将一次取回的属性拆成对象状态、快照上下文和缓存，尚未发布给对象上下文。
tl::expected<PGBackend::loaded_object_md_t::ref, std::error_code>
PGBackend::decode_metadata2(
  const hobject_t& oid,
  crimson::os::FuturizedStore::Shard::attrs_t attrs)
{
  // 解码途中退出时由唯一所有者回收已构造的部分。
  loaded_object_md_t::ref ret(new loaded_object_md_t());
  // 对象信息属性决定能否把该对象视为存在。
  if (auto oiiter = attrs.find(OI_ATTR); oiiter != attrs.end()) {
    // keep the encoded OI in attr_cache too
    bufferlist bl = oiiter->second;
    try {
      // 只有解码成功才构造存在状态，并核对落盘对象标识。
      ret->os = ObjectState(object_info_t(bl), true);
      ceph_assert(oid == ret->os.oi.soid);
    } catch (const buffer::error&) {
      logger().warn("unable to decode ObjectState");
      // 编码损坏抛出异常，不能按缺少属性创建空对象。
      throw crimson::osd::invalid_argument();
    }
  } else {
    logger().error(
      "load_metadata: object {} present but missing object info",
      oid);
    // 缺少对象信息走 ENOENT，外层会构造不存在的状态。
    return tl::unexpected(
      ErrorHelper<load_metadata_ertr>::to_error(
        crimson::ct_error::enoent::make()));
  }

  // 只有头对象负责保存整组快照关系。
  if (oid.is_head()) {
    // Returning object_corrupted when the object exsits and the
    // Snapset is either not found or empty.
    // 默认按损坏处理，找到非空快照属性才可继续。
    bool object_corrupted = true;
    if (auto ssiter = attrs.find(SS_ATTR); ssiter != attrs.end()) {
      object_corrupted = false;
      bufferlist bl = ssiter->second;
      if (bl.length()) {
        // 用快照目录标识建立这组版本共享的上下文。
        ret->ssc = new crimson::osd::SnapSetContext(oid.get_snapdir());
        try {
          // 先解码快照关系，再标记上下文有效。
          ret->ssc->snapset = SnapSet(bl);
          ret->ssc->exists = true;
          logger().debug(
            "load_metadata: object {} and snapset {} present",
             oid, ret->ssc->snapset);
        } catch (const buffer::error&) {
          logger().warn("unable to decode SnapSet");
          // 非空但不可解码的快照集走异常路径。
          throw crimson::osd::invalid_argument();
        }
      } else {
        // 空属性与缺少快照集一样无法还原克隆关系。
        object_corrupted = true;
      }
    }
    if (object_corrupted) {
      logger().error(
        "load_metadata: object {} present but missing snapset",
        oid);
      // 保留损坏错误，避免外层将已有头对象当成新对象。
      return tl::unexpected(
        ErrorHelper<load_metadata_ertr>::to_error(
          crimson::ct_error::object_corrupted::make()));
    }
  }
  // A store that keeps the omap header with the xattrs gives it to us
  // here. Keep it apart from the xattrs: on replicated pools,
  // update_attr_cache() keeps it up to date.
  // 仅在存储以属性承载头部且为复制池时启用独立头部缓存。
  if (const auto header_attr = store.f_store.get_omap_header_attr_name();
      header_attr && !is_erasure()) {
    if (auto it = attrs.find(*header_attr); it != attrs.end()) {
      // 移走后从属性表删除，避免两份缓存各自更新。
      ret->omap_header = std::move(it->second);
      attrs.erase(it);
    } else {
      // 已知头部为空也要填充可选值，后续读取无需再访问存储。
      ret->omap_header.emplace();
    }
  }
  // 剩余属性连同编码后的对象信息一起移交。
  ret->attr_cache = std::move(attrs);
  return loaded_object_md_t::ref(std::move(ret));
}

// 从当前集合加载对象元数据，在可中断的后续步骤中解释存储结果。
PGBackend::load_metadata_iertr::future
  <PGBackend::loaded_object_md_t::ref>
PGBackend::load_metadata(const hobject_t& oid)
{
  // PG 换区间或停止可打断后续处理，已发出的存储调用有自己的完成时机。
  return interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attrs>(
    store,
    coll,
    // NO_GEN 选择正常对象，分片号来自 PG 成员身份。
    ghobject_t{oid, ghobject_t::NO_GEN, get_shard()}, 0)).safe_then_interruptible(
      [oid, this](auto &&attrs) -> load_metadata_iertr::future<PGBackend::loaded_object_md_t::ref> {
        // 按值保留请求的对象标识，收到属性后再核对并解码。
        if (auto maybe_decoded = decode_metadata2(oid, std::move(attrs));
            maybe_decoded.has_value()) {
          // 成功时将整组元数据的所有权交回加载方。
          return load_metadata_ertr::make_ready_future<loaded_object_md_t::ref>(
            std::move(*maybe_decoded));
        } else {
          // 将同步解码错误接回异步错误通道。
          return ErrorHelper<load_metadata_ertr>\
	    ::from_error<PGBackend::loaded_object_md_t::ref>(maybe_decoded.error());
        }
      }
    ).handle_error_interruptible(
      // 存储未找到对象和解码时缺少对象信息都在这里收敛。
      crimson::ct_error::enoent::handle([oid] {
        logger().debug(
          "load_metadata: object {} doesn't exist, returning empty metadata",
          oid);
        // 为后续创建保留对象标识，同时明确标记不存在。
        return load_metadata_ertr::make_ready_future<loaded_object_md_t::ref>(
          new loaded_object_md_t{
            ObjectState(
              object_info_t(oid),
              false),
            // 只有头对象预建空快照上下文，克隆另从头对象取得关系。
            oid.is_head() ? (new crimson::osd::SnapSetContext(oid)) : nullptr
          });
      }),
      // 损坏等其余错误继续上交。
      load_metadata_iertr::pass_further{}
    );
}

// 仅在有完整对象摘要且读回字节数等于对象大小时验证数据。
static inline bool _read_verify_data(
  const object_info_t& oi,
  const ceph::bufferlist& data)
{
  if (oi.is_data_digest() && oi.size == data.length()) {
    // whole object?  can we verify the checksum?
    // 使用与整对象写入相同的 CRC32C 初值。
    if (auto crc = data.crc32c(-1); crc != oi.data_digest) {
      logger().error("full-object read crc {} != expected {} on {}",
                     crc, oi.data_digest, oi.soid);
      // todo: mark soid missing, perform recovery, and retry
      // 校验失败交给读路径报告，此处没有启动恢复或重读。
      return false;
    }
  }
  // 缺少摘要或只读部分内容也会放行。
  return true;
}

// 按请求可见的文件尾裁剪字节范围，异步读成功后填充子操作结果。
PGBackend::read_ierrorator::future<>
PGBackend::read(const ObjectState& os, OSDOp& osd_op,
                object_stat_sum_t& delta_stats)
{
  const auto& oi = os.oi;
  const ceph_osd_op& op = osd_op.op;
  const uint64_t offset = op.extent.offset;
  uint64_t length = op.extent.length;
  logger().trace("read: {} {}~{}", oi.soid, offset, length);

  // 物理对象仍在但已标记删除时也向客户端报告不存在。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  // are we beyond truncate_size?
  size_t size = oi.size;
  // 客户端已看到更新的截断且读区间跨过新边界时，暂时缩短可读范围。
  if ((op.extent.truncate_seq > oi.truncate_seq) &&
      (op.extent.truncate_size < offset + length) &&
      (op.extent.truncate_size < size)) {
    size = op.extent.truncate_size;
  }
  // 零长度先按整个可见大小展开，再受起点限制。
  if (!length) {
    // read the whole object if length is 0
    length = size;
  }
  // 起点已到文件尾时直接成功，不发起读也不累加下方统计。
  if (offset >= size) {
    // read size was trimmed to zero and it is expected to do nothing,
    return read_errorator::now();
  } else if (offset + length > size) {
    // 只保留起点至可见末尾的字节。
    length = size - op.extent.offset;
    // 裁剪为空时避免向底层传递有特殊含义的零长度。
    if (!length) {
      // this is the second trimmed_read case
      return read_errorator::now();
    }
  }
  // 后端仍收到原始对象大小和请求标志，实际读区间用裁剪后的长度。
  return _read(oi.soid, oi.size, offset, length, op.flags).safe_then_interruptible_tuple(
    [&delta_stats, &oi, &osd_op](auto&& bl) -> read_errorator::future<> {
    // 校验通过前不发布数据，也不累计成功读取量。
    if (!_read_verify_data(oi, bl)) {
      // crc mismatches
      return crimson::ct_error::object_corrupted::make();
    }
    logger().debug("read: data length: {}", bl.length());
    // 用实际返回的字节数覆盖请求长度。
    osd_op.op.extent.length = bl.length();
    osd_op.rval = 0;
    // 读次数按操作累计，流量按本次字节数向上取整到 KiB。
    delta_stats.num_rd++;
    delta_stats.num_rd_kb += shift_round_up(bl.length(), 10);
    // 将缓冲区移入回复，避免再次复制数据。
    osd_op.outdata = std::move(bl);
    return read_errorator::now();
  }, crimson::ct_error::input_output_error::handle([] {
    // 此处将底层 EIO 归为对象损坏，其余错误原样传递。
    return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
  }),
  read_errorator::pass_further{});
}

// 稀疏读按协议先返回区间表，再返回这些区间拼接的数据。
PGBackend::read_ierrorator::future<>
PGBackend::sparse_read(const ObjectState& os, OSDOp& osd_op,
                object_stat_sum_t& delta_stats)
{
  // 缺失对象或删除标记不能当作全空洞文件。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }

  const auto& op = osd_op.op;
  /* clients (particularly cephfs) may send truncate operations out of order
   * w.r.t. reads.  op.extent.truncate_seq and op.extent.truncate_size allow
   * the OSD to determine whether the client submitted read needs to be
   * adjusted to compensate for a truncate the OSD hasn't seen yet.
   */
  uint64_t adjusted_size = os.oi.size;
  const uint64_t offset = op.extent.offset;
  uint64_t adjusted_length = op.extent.length;
  // 只在较新的截断缩小可读区且请求跨界时采用新末尾。
  if ((os.oi.truncate_seq < op.extent.truncate_seq) &&
       (op.extent.offset + op.extent.length > op.extent.truncate_size) &&
       (adjusted_size > op.extent.truncate_size)) {
    adjusted_size = op.extent.truncate_size;
  }
  // 超出末尾先置零，避免无符号长度相减下溢。
  if (offset > adjusted_size) {
    adjusted_length = 0;
  } else if (offset + adjusted_length > adjusted_size) {
    // 部分越界仅保留仍可读取的前缀。
    adjusted_length = adjusted_size - offset;
  }
  logger().trace("sparse_read: {} {}~{}",
                 os.oi.soid, (uint64_t)op.extent.offset, (uint64_t)op.extent.length);

  // 纠删码路径按逻辑范围读取，不能用单个数据分片的布局描述整对象。
  if (is_erasure()) {
    // TODO: implement sparse read properly for EC pools with direct reads.
    // 空范围也需编码空区间表和空数据两项。
    if (!adjusted_length) {
      std::map<uint64_t, uint64_t> extents;
      ceph::encode(extents, osd_op.outdata);
      ceph::encode(ceph::bufferlist{}, osd_op.outdata);
      osd_op.op.extent.length = 0;
      return read_errorator::now();
    }
    // 非空范围交给具体后端读取并等待逻辑数据。
    return _read(os.oi.soid, os.oi.size, offset, adjusted_length, op.flags
    ).safe_then_interruptible_tuple(
      [&delta_stats, &os, &osd_op, offset](auto&& bl) -> read_errorator::future<> {
      // 完整数据摘要不符时拒绝生成区间表。
      if (!_read_verify_data(os.oi, bl)) {
        return crimson::ct_error::object_corrupted::make();
      }
      osd_op.op.extent.length = bl.length();
      // 将实际返回的连续数据描述成一个从请求偏移开始的区间。
      std::map<uint64_t, uint64_t> extents = {{offset, bl.length()}};
      ceph::encode(extents, osd_op.outdata);
      // 把数据缓冲移到区间表之后。
      encode_destructively(bl, osd_op.outdata);
      logger().trace("sparse_read got {} bytes from object {}",
                     (uint64_t)osd_op.op.extent.length, os.oi.soid);
      // 按返回数据计费，区间表开销不计入读量。
      delta_stats.num_rd++;
      delta_stats.num_rd_kb += shift_round_up(osd_op.op.extent.length, 10);
      return read_errorator::make_ready_future<>();
    }, crimson::ct_error::input_output_error::handle([] {
      // 和普通读一样把数据读取的 EIO 转为损坏。
      return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
    }),
    read_errorator::pass_further{});
  }

  // 复制池先向存储查询范围内有数据的区间，跳过空洞。
  return interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::fiemap>(
    store, coll, ghobject_t{os.oi.soid},
    static_cast<uint64_t>(offset),
    static_cast<uint64_t>(adjusted_length),static_cast<uint32_t>(0))).safe_then_interruptible(
    [&delta_stats, &os, &osd_op, this](auto&& m) {
    // 让区间集合存活到异步向量读及其结果编码全部结束。
    return seastar::do_with(interval_set<uint64_t>{std::move(m)},
			    [&delta_stats, &os, &osd_op, this](auto&& extents) {
      // 将区间按引用交给存储，读取时沿用客户端标志。
      return interruptor::make_interruptible(
        crimson::os::with_store<&crimson::os::FuturizedStore::Shard::readv>(
          store, coll, ghobject_t{os.oi.soid},
          std::ref(extents), osd_op.op.flags)).safe_then_interruptible_tuple(
        [&delta_stats, &os, &osd_op, &extents](auto&& bl) -> read_errorator::future<> {
        // 校验的是拼接后的数据，长度不足整对象时不做整对象校验。
        if (_read_verify_data(os.oi, bl)) {
          osd_op.op.extent.length = bl.length();
          // re-encode since it might be modified
          // 按读取结束后的区间重新编码，使描述与数据一致。
          ceph::encode(extents, osd_op.outdata);
          encode_destructively(bl, osd_op.outdata);
          logger().trace("sparse_read got {} bytes from object {}",
                         (uint64_t)osd_op.op.extent.length, os.oi.soid);
         // 读量只按实际数据字节向上折算为 KiB。
         delta_stats.num_rd++;
         delta_stats.num_rd_kb += shift_round_up(osd_op.op.extent.length, 10);
          return read_errorator::make_ready_future<>();
        } else {
          // crc mismatches
          // 摘要不符时不返回成功的稀疏读结果。
          return crimson::ct_error::object_corrupted::make();
        }
      }, crimson::ct_error::input_output_error::handle([] {
        // 此处只转换向量读的 EIO，外层区间查询有独立的错误路径。
        return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
      }),
      read_errorator::pass_further{});
    });
  });
}

namespace {

  // 按所选算法的初值和结果宽度生成逐块校验值。
  template<class CSum>
  PGBackend::checksum_errorator::future<>
  do_checksum(ceph::bufferlist& init_value_bl,
	      size_t chunk_size,
	      const ceph::bufferlist& buf,
	      ceph::bufferlist& result)
  {
    typename CSum::init_value_t init_value;
    auto init_value_p = init_value_bl.cbegin();
    try {
      // 从请求载荷取出该算法要求的初值。
      decode(init_value, init_value_p);
    } catch (const ceph::buffer::end_of_buffer&) {
      logger().warn("{}: init value not provided", __func__);
      // 初值字节不足属于请求参数错误。
      return crimson::ct_error::invarg::make();
    }
    // 调用前已核对非零块长和整除关系，按完整块数分配结果。
    const uint32_t chunk_count = buf.length() / chunk_size;
    ceph::bufferptr csum_data{
      ceph::buffer::create(sizeof(typename CSum::value_t) * chunk_count)};
    // 输入缓冲已从请求偏移开始，计算时从缓冲区零偏移取数。
    Checksummer::calculate<CSum>(
      init_value, chunk_size, 0, buf.length(), buf, &csum_data);
    // 回复先编码块数，再紧接各块的定宽校验值。
    encode(chunk_count, result);
    result.append(std::move(csum_data));
    return PGBackend::checksum_errorator::now();
  }
}

// 规范化校验范围并检查分块条件，避免短读产生不完整的校验数组。
PGBackend::checksum_ierrorator::future<>
PGBackend::checksum(const ObjectState& os, OSDOp& osd_op)
{
  // sanity tests and normalize the argments
  auto& checksum = osd_op.op.checksum;
  // 只有偏移和长度同时为零才展开到整对象。
  if (checksum.offset == 0 && checksum.length == 0) {
    // zeroed offset+length implies checksum whole object
    checksum.length = os.oi.size;
  } else if (checksum.offset >= os.oi.size) {
    // read size was trimmed to zero, do nothing,
    // see PGBackend::read()
    // 其他起点已到末尾的请求直接成功，不再读取。
    return checksum_errorator::now();
  }
  // 显式指定块长时必须覆盖正整数个块。
  if (checksum.chunk_size > 0) {
    if (checksum.length == 0) {
      logger().warn("{}: length required when chunk size provided", __func__);
      return crimson::ct_error::invarg::make();
    }
    // 末块不足一整块时拒绝请求。
    if (checksum.length % checksum.chunk_size != 0) {
      logger().warn("{}: length not aligned to chunk size", __func__);
      return crimson::ct_error::invarg::make();
    }
  } else {
    // 未指定块长时把整个范围当作一个块。
    checksum.chunk_size = checksum.length;
  }
  // 空对象在此返回零个结果，避免进入按块长相除的代码。
  if (checksum.length == 0) {
    uint32_t count = 0;
    encode(count, osd_op.outdata);
    return checksum_errorator::now();
  }

  // read the chunk to be checksum'ed
  // 异步取回指定字节范围，成功回调中再选择算法。
  return _read(os.oi.soid, os.oi.size, checksum.offset, checksum.length, osd_op.op.flags)
  .safe_then_interruptible(
    [&osd_op](auto&& read_bl) mutable -> checksum_errorator::future<> {
    auto& checksum = osd_op.op.checksum;
    // 实际长度与请求不符时拒绝按原块数计算。
    if (read_bl.length() != checksum.length) {
      logger().warn("checksum: bytes read {} != {}",
                        read_bl.length(), (uint64_t)checksum.length);
      return crimson::ct_error::invarg::make();
    }
    // calculate its checksum and put the result in outdata
    // 算法编号决定如何解码初值以及每块占用的结果字节数。
    switch (checksum.type) {
    case CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH32:
      return do_checksum<Checksummer::xxhash32>(osd_op.indata,
                                                checksum.chunk_size,
                                                read_bl,
                                                osd_op.outdata);
    case CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64:
      return do_checksum<Checksummer::xxhash64>(osd_op.indata,
                                                checksum.chunk_size,
                                                read_bl,
                                                osd_op.outdata);
    case CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C:
      return do_checksum<Checksummer::crc32c>(osd_op.indata,
                                              checksum.chunk_size,
                                              read_bl,
                                              osd_op.outdata);
    default:
      // 未知算法无法确定输出格式，返回参数错误。
      logger().warn("checksum: unknown crc type ({})",
		    static_cast<uint32_t>(checksum.type));
      return crimson::ct_error::invarg::make();
    }
  });
}

// 从给定偏移比较客户端数据，将首个差异位置保存在子操作返回值中。
PGBackend::cmp_ext_ierrorator::future<>
PGBackend::cmp_ext(const ObjectState& os, OSDOp& osd_op)
{
  const ceph_osd_op& op = osd_op.op;
  uint64_t obj_size = os.oi.size;
  // 较新的截断边界落在请求末尾之前时据此重算比较范围。
  if (os.oi.truncate_seq < op.extent.truncate_seq &&
      op.extent.offset + op.extent.length > op.extent.truncate_size) {
    obj_size = op.extent.truncate_size;
  }
  uint64_t ext_len;
  // 起点已越界时无需读盘，后面仍要逐字节比较。
  if (op.extent.offset >= obj_size) {
    ext_len = 0;
  } else if (op.extent.offset + op.extent.length > obj_size) {
    // 与末尾相交时只读对象内的部分。
    ext_len = obj_size - op.extent.offset;
  } else {
    ext_len = op.extent.length;
  }
  // 默认提供空缓冲，零长度、缺失对象和删除标记共用补零逻辑。
  auto read_ext = ll_read_ierrorator::make_ready_future<ceph::bufferlist>();
  if (ext_len == 0) {
    logger().debug("{}: zero length extent", __func__);
  } else if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
  } else {
    // 仅存在且区间非空时才以零标志发起后端读。
    read_ext = _read(os.oi.soid, os.oi.size, op.extent.offset, ext_len, 0);
  }
  return read_ext.safe_then_interruptible([&osd_op](auto&& read_bl)
    -> cmp_ext_errorator::future<> {
    // 以输入载荷长度为准遍历，读回数据以外的字节按零比较。
    for (unsigned index = 0; index < osd_op.indata.length(); index++) {
      char byte_in_op = osd_op.indata[index];
      char byte_from_disk = (index < read_bl.length() ? read_bl[index] : 0);
      // 首个不同字节即结束比较，索引相对于输入起点。
      if (byte_in_op != byte_from_disk) {
        logger().debug("cmp_ext: mismatch at {}", index);
        // Unlike other ops, we set osd_op.rval here and return a different
        // error code via ct_error::cmp_fail.
        // ClientRequest 从 rval 取精确错误值，异步链用 cmp_fail 标识失败类别。
        osd_op.rval = -MAX_ERRNO - index;
        return crimson::ct_error::cmp_fail::make();
      }
    }
    // 全部相等后才把子操作标为成功。
    osd_op.rval = 0;
    return cmp_ext_errorator::make_ready_future<>();
  });
}

// 直接读取对象状态中的大小和修改时间，无需再查存储。
PGBackend::stat_ierrorator::future<>
PGBackend::stat(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats)
{
  // 此处只检查存在位，尚未单独过滤删除标记。
  if (os.exists/* TODO: && !os.is_whiteout() */) {
    logger().debug("stat os.oi.size={}, os.oi.mtime={}", os.oi.size, os.oi.mtime);
    // 按协议先编码字节数，再编码修改时间。
    encode(os.oi.size, osd_op.outdata);
    encode(os.oi.mtime, osd_op.outdata);
  } else {
    logger().debug("stat object does not exist");
    // 对象不存在时不增加成功读次数。
    return crimson::ct_error::enoent::make();
  }
  delta_stats.num_rd++;
  return stat_errorator::now();
}

// 将整对象替换写入事务，并同步维护摘要、修改范围和容量差额。
PGBackend::write_iertr::future<> PGBackend::_writefull(
  ObjectState& os,
  const bufferlist& bl,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats,
  unsigned flags)
{
  // 返回值区分已有底层对象和刚排入创建的对象。
  const bool existing = maybe_create_new_object(os, txn, delta_stats);
  // 已有纠删码对象先清零长度，再从头写入新内容。
  if (existing && is_erasure()) {
    txn.truncate(coll->get_cid(), ghobject_t{os.oi.soid}, 0);
  } else if (existing && bl.length() < os.oi.size) {
    // update_size_and_usage() below needs the old size
    // 复制池只在新内容更短时裁去旧尾部。
    txn.truncate(coll->get_cid(), ghobject_t{os.oi.soid}, bl.length());
  }
  // 空载荷仍执行前后的创建、截断和统计步骤。
  if (bl.length()) {
    txn.write(
      coll->get_cid(), ghobject_t{os.oi.soid}, 0, bl.length(),
      bl, flags);
  }
  // writefull always rewrites the whole object from offset 0, so the digest
  // must be refreshed even for a zero-length write (which truncates the
  // object to 0).  Matches PrimaryLogPG's CEPH_OSD_OP_WRITEFULL, where this
  // is done outside the length check.
  // 允许摘要时即使新内容为空也重新计算。
  if (!local_conf().get_val<bool>("osd_skip_data_digest"_ckey)) {
    os.oi.set_data_digest(bl.crc32c(-1));
  } else {
    // 跳过计算时必须清掉已失效的旧摘要。
    os.oi.clear_data_digest();
  }
  // 脏区覆盖新旧长度的较大者，包含被删除的旧尾部。
  osd_op_params.clean_regions.mark_data_region_dirty(
    0,
    std::max((uint64_t)bl.length(), os.oi.size));
  // 整写允许缩小对象，交给统一记账逻辑比较新旧大小。
  update_size_and_usage(
    delta_stats,
    osd_op_params.modified_ranges,
    os.oi, 0,
    bl.length(), true); 
  // 就绪仅表示事务构造完毕，复制提交由上层另行发起。
  return seastar::now();
}

// 依据截断序号消除乱序影响，按新末尾调整对象和增量统计。
PGBackend::write_iertr::future<> PGBackend::_truncate(
  ObjectState& os,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats,
  size_t offset,
  size_t truncate_size,
  uint32_t truncate_seq)
{
  // 带序号的截断要求操作偏移和声明的新大小一致。
  if (truncate_seq) {
    assert(offset == truncate_size);
    // 旧序号或重复序号直接成功，避免覆盖更新的写入。
    if (truncate_seq <= os.oi.truncate_seq) {
      logger().debug("{} truncate seq {} <= current {}, no-op",
                     __func__, truncate_seq, os.oi.truncate_seq);
      return write_ertr::make_ready_future<>();
    } else {
      logger().debug("{} truncate seq {} > current {}, truncating",
                     __func__, truncate_seq, os.oi.truncate_seq);
      // 记住新序号及边界，后到的旧写将按当前大小裁剪。
      os.oi.truncate_seq = truncate_seq;
      os.oi.truncate_size = truncate_size;
    }
  }
  // 在排入截断前确保事务中已有目标对象。
  maybe_create_new_object(os, txn, delta_stats);
  // 大小不变时无需发出存储截断，也无需丢弃摘要。
  if (os.oi.size != offset) {
    txn.truncate(
      coll->get_cid(),
      ghobject_t{os.oi.soid}, offset);
    // 缩短时把删除的尾段并入修改集合并标脏。
    if (os.oi.size > offset) {
      interval_set<uint64_t> trim;
      trim.insert(offset, os.oi.size - offset);
      osd_op_params.modified_ranges.union_of(trim);
      osd_op_params.clean_regions.mark_data_region_dirty(
        offset,
	os.oi.size - offset);
    } else {
      // os.oi.size < offset
      // 扩展时只把新增空间标脏，没有旧数据需要从重叠区扣除。
      osd_op_params.clean_regions.mark_data_region_dirty(
        os.oi.size,
        offset - os.oi.size);
    }
    // 更新容量后旧的整对象摘要不再适用。
    truncate_update_size_and_usage(delta_stats, os.oi, offset);
    os.oi.clear_data_digest();
  }
  // 即使大小相同，未被序号过滤的截断也计作一次写。
  delta_stats.num_wr++;
  return write_ertr::now();
}

// 返回是否已有底层对象，恢复删除标记也算已有。
bool PGBackend::maybe_create_new_object(
  ObjectState& os,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  // 仅真正缺失时初始化对象信息并增加对象数。
  if (!os.exists) {
    ceph_assert(!os.oi.is_whiteout());
    // 先更新本次请求的对象状态，执行器失败时由 PG 恢复先前保存的状态。
    os.exists = true;
    os.oi.new_object();

    // 先排入 touch，后续属性操作和空写也能有存储目标。
    txn.touch(coll->get_cid(), ghobject_t{os.oi.soid});
    delta_stats.num_objects++;
    return false;
  } else if (os.oi.is_whiteout()) {
    // 复用删除标记对应的对象，只减少标记数。
    os.oi.clear_flag(object_info_t::FLAG_WHITEOUT);
    delta_stats.num_whiteouts--;
  }
  return true;
}

// 合并快照修改范围，并分别统计对象净增长和实际写入量。
void PGBackend::update_size_and_usage(object_stat_sum_t& delta_stats,
  interval_set<uint64_t>& modified,
  object_info_t& oi, uint64_t offset,
  uint64_t length, bool write_full)
{
  interval_set<uint64_t> ch;
  // 整写覆盖旧对象全部内容，空写也可能移除旧数据。
  if (write_full) {
    if (oi.size) {
      ch.insert(0, oi.size);
    }
  } else if (length) {
    // 局部非空写只记本次覆盖的字节区间。
    ch.insert(offset, length);
  }
  // 同一请求的多个子操作合并区间，重叠部分只记一次。
  modified.union_of(ch);
  // 整写直接替换大小，局部写只有非空且越过旧末尾才扩容。
  if (write_full ||
      (offset + length > oi.size && length)) {
    uint64_t new_size = offset + length;
    // 先扣旧字节数再加新值，保留本次请求的净变化。
    delta_stats.num_bytes -= oi.size;
    delta_stats.num_bytes += new_size;
    oi.size = new_size;
  }
  // 每次写单独向上取整到 KiB，覆盖已有字节也算写流量。
  delta_stats.num_wr++;
  delta_stats.num_wr_kb += shift_round_up(length, 10);
}

// 截断只调整逻辑容量，写次数由外层操作计入。
void PGBackend::truncate_update_size_and_usage(object_stat_sum_t& delta_stats,
  object_info_t& oi,
  uint64_t truncate_size)
{
  // 大小变化时同步更新统计差额和后续操作看到的末尾。
  if (oi.size != truncate_size) {
    delta_stats.num_bytes -= oi.size;
    delta_stats.num_bytes += truncate_size;
    oi.size = truncate_size;
  }
}

// 对照存储允许的最大对象字节数校验写范围。
bool PGBackend::is_offset_and_length_valid(
    const std::uint64_t offset,
    const std::uint64_t length) const
{
  // 起点必须严格小于上限，区间右端可以恰好等于上限。
  if (const std::uint64_t max = store.f_store.get_max_object_size();
      offset >= max || length > max || offset + length > max) {
    logger().debug("{} max_object_size: {}, offset: {}, len: {}; "
        "Hard limit of object size is 4GB",
        __func__, max, offset, length);
    return false;
  } else {
    return true;
  }
}

// 记录期望对象大小和写入粒度，供存储选择分配策略。
PGBackend::interruptible_future<> PGBackend::set_allochint(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  // 即使只设置提示也要让事务具备目标对象。
  maybe_create_new_object(os, txn, delta_stats);

  // 在对象信息中保留两个字节数和策略标志。
  os.oi.expected_object_size = osd_op.op.alloc_hint.expected_object_size;
  os.oi.expected_write_size = osd_op.op.alloc_hint.expected_write_size;
  os.oi.alloc_hint_flags = osd_op.op.alloc_hint.flags;
  // 将同一组提示加入事务，实际分配由存储决定。
  txn.set_alloc_hint(coll->get_cid(),
                     ghobject_t{os.oi.soid},
                     os.oi.expected_object_size,
                     os.oi.expected_write_size,
                     os.oi.alloc_hint_flags);
  return seastar::now();
}

// 将普通写与可能乱序到达的截断合并到同一事务。
PGBackend::write_iertr::future<> PGBackend::write(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats)
{
  const ceph_osd_op& op = osd_op.op;
  uint64_t offset = op.extent.offset;
  uint64_t length = op.extent.length;
  // 保留一份可裁剪的缓冲列表，避免改动原请求的载荷描述。
  bufferlist buf = osd_op.indata;
  // 声明长度与实际输入不一致时先拒绝，防止后续按错误范围裁剪。
  if (op.extent.length != osd_op.indata.length()) {
    return crimson::ct_error::invarg::make();
  }

  // 校验原始写范围，越界不会因稍后裁剪而被接受。
  if (!is_offset_and_length_valid(op.extent.offset, op.extent.length)) {
    return crimson::ct_error::file_too_large::make();
  }

  // 本地已处理更新的截断时，旧写只能覆盖仍存在的范围。
  if (auto seq = os.oi.truncate_seq;
      seq != 0 && op.extent.truncate_seq < seq) {
    // old write, arrived after trimtrunc
    // 只有跨过当前末尾才需要删减输入。
    if (offset + length > os.oi.size) {
      // no-op
      // 起点在末尾之后时丢弃全部载荷，继续走零长度分支。
      if (offset > os.oi.size) {
	length = 0;
	buf.clear();
      } else {
	// truncate
	// 保留末尾之前的前缀，并同步缩短写入字节数。
	auto len = os.oi.size - offset;
	buf.splice(len, length - len);
	length = len;
      }
    }
  } else if (op.extent.truncate_seq > seq) {
    // 写比对应的截断先到，先在事务中补上截断。
    // write arrives before trimtrunc
    // 只有实际存在且可见的对象需要预先截断。
    if (os.exists && !os.oi.is_whiteout()) {
      txn.truncate(coll->get_cid(),
                   ghobject_t{os.oi.soid}, op.extent.truncate_size);
      // 缩短时把丢弃的旧尾部同时记入快照修改范围和脏区。
      if (op.extent.truncate_size < os.oi.size) {
        interval_set<uint64_t> trim;
        trim.insert(op.extent.truncate_size,
          os.oi.size - op.extent.truncate_size);
        osd_op_params.modified_ranges.union_of(trim);
        osd_op_params.clean_regions.mark_data_region_dirty(
          op.extent.truncate_size, os.oi.size - op.extent.truncate_size);
      }
      // 边界变化会改变容量并使旧摘要失效。
      if (op.extent.truncate_size != os.oi.size) {
        truncate_update_size_and_usage(
          delta_stats, os.oi, op.extent.truncate_size);
        os.oi.clear_data_digest();
      }
    }
    // 即使无需预截断也记录序号，让后到的同序号截断可被识别。
    os.oi.truncate_seq = op.extent.truncate_seq;
    os.oi.truncate_size = op.extent.truncate_size;
  }
  // 正式写入前补建缺失对象或清除删除标记。
  maybe_create_new_object(os, txn, delta_stats);
  // 零长度不写数据，但符合序号条件时仍可扩展对象。
  if (length == 0) {
    // an old write that arrives after a truncate must not extend the object
    // 只有偏移越过当前末尾且写序号不旧时才扩展到该偏移。
    if (offset > os.oi.size && op.extent.truncate_seq >= os.oi.truncate_seq) {
      txn.truncate(coll->get_cid(), ghobject_t{os.oi.soid}, op.extent.offset);
      // 扩展改变逻辑容量，也使原摘要失效。
      truncate_update_size_and_usage(delta_stats, os.oi, op.extent.offset);
      os.oi.clear_data_digest();
    } else {
      // 不扩展时仅排入空操作，旧写不会恢复已截掉的数据。
      txn.nop();
    }
  } else {
    // Compute data digest before the write consumes buf
    bool skip_data_digest = local_conf().get_val<bool>("osd_skip_data_digest"_ckey);
    // 从头覆盖全部旧内容时可直接用本次载荷重建摘要。
    if (offset == 0 && length >= os.oi.size && !skip_data_digest) {
      // Writing whole object from start: fresh digest
      os.oi.set_data_digest(buf.crc32c(-1));
    } else if (offset == os.oi.size && os.oi.is_data_digest()) {
      // 只有紧接旧末尾且已有摘要时才可续算。
      // Appending to end with an existing digest
      // 禁用计算时清掉旧值，避免下次完整读校验过期摘要。
      if (skip_data_digest) {
        os.oi.clear_data_digest();
      } else {
        // 用旧 CRC 作为初值，只计算追加的字节。
        os.oi.set_data_digest(buf.crc32c(os.oi.data_digest));
      }
    } else {
      // Partial write or overwrite: digest no longer valid
      // 局部覆盖无法仅靠旧摘要和新片段算出整对象摘要。
      os.oi.clear_data_digest();
    }

    // 把裁剪后的缓冲交给事务，保留请求的写标志。
    txn.write(coll->get_cid(), ghobject_t{os.oi.soid},
              offset, length, std::move(buf), op.flags);
    // 按实际写入范围更新快照重叠信息和写量。
    update_size_and_usage(delta_stats, osd_op_params.modified_ranges,
                          os.oi, offset, length);
  }
  // 脏区采用原请求范围，即使旧写被裁短也按原范围标记。
  osd_op_params.clean_regions.mark_data_region_dirty(op.extent.offset,
                                                     op.extent.length);
  logger().debug("{} clean_regions modified", __func__);

  return seastar::now();
}

// 将重复模式展开成一次写入，摘要和统计按展开后的数据计算。
PGBackend::interruptible_future<> PGBackend::write_same(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  const ceph_osd_op& op = osd_op.op;
  const uint64_t len = op.writesame.length;
  // 总长度为零直接成功，连对象创建也跳过。
  if (len == 0) {
    return seastar::now();
  }
  // 模式必须非空、与载荷等长且能完整重复到目标长度。
  if (op.writesame.data_length == 0 ||
      len % op.writesame.data_length != 0 ||
      op.writesame.data_length != osd_op.indata.length()) {
    throw crimson::osd::invalid_argument();
  }
  ceph::bufferlist repeated_indata;
  // 每轮追加一份模式，累计到指定字节数。
  for (uint64_t size = 0; size < len; size += op.writesame.data_length) {
    repeated_indata.append(osd_op.indata);
  }
  // 校验和展开完成后才改变对象存在状态。
  maybe_create_new_object(os, txn, delta_stats);

  // Compute data digest before the write consumes repeated_indata
  bool skip_data_digest = local_conf().get_val<bool>("osd_skip_data_digest"_ckey);
  const uint64_t offset = op.writesame.offset;
  // 展开后覆盖整个旧对象时可重新计算完整摘要。
  if (offset == 0 && len >= os.oi.size && !skip_data_digest) {
    // Writing whole object from start: fresh digest
    os.oi.set_data_digest(repeated_indata.crc32c(-1));
  } else if (offset == os.oi.size && os.oi.is_data_digest()) {
    // 追加时已有摘要，仍需检查是否允许继续计算。
    // Appending to end with an existing digest
    // 禁用摘要时撤销旧值，否则从旧摘要继续累加。
    if (skip_data_digest) {
      os.oi.clear_data_digest();
    } else {
      os.oi.set_data_digest(repeated_indata.crc32c(os.oi.data_digest));
    }
  } else {
    // Partial write or overwrite: digest no longer valid
    // 其他覆盖方式需要使原来的整对象校验值失效。
    os.oi.clear_data_digest();
  }

  // 将展开后的缓冲一次移交给事务。
  txn.write(coll->get_cid(), ghobject_t{os.oi.soid},
            op.writesame.offset, len,
            std::move(repeated_indata), op.flags);
  // 记录完整写入区间及流量，不能只计一份模式的大小。
  update_size_and_usage(delta_stats, osd_op_params.modified_ranges,
                        os.oi, op.writesame.offset, len);
  // 恢复所需的脏区也覆盖所有重复片段。
  osd_op_params.clean_regions.mark_data_region_dirty(op.writesame.offset, len);
  return seastar::now();
}

// 校验整写请求，再复用从零偏移替换内容的实现。
PGBackend::write_iertr::future<> PGBackend::writefull(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  const ceph_osd_op& op = osd_op.op;
  // 拒绝载荷和声明长度不符的整写。
  if (op.extent.length != osd_op.indata.length()) {
    return crimson::ct_error::invarg::make();
  }
  // 入口按请求给出的偏移和长度检查存储上限。
  if (!is_offset_and_length_valid(op.extent.offset, op.extent.length)) {
    return crimson::ct_error::file_too_large::make();
  }

  // 实际整写只传入载荷和标志，由内部实现从头覆盖。
  return _writefull(
    os,
    osd_op.indata,
    txn,
    osd_op_params,
    delta_stats,
    op.flags);
}

// 将头对象恢复到指定快照解析出的版本，保留源上下文供提交时更新缓存。
PGBackend::rollback_iertr::future<> PGBackend::rollback(
  ObjectState& os,
  const SnapSet &ss,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats,
  crimson::osd::ObjectContextRef head,
  crimson::osd::ObjectContextLoader& obc_loader,
  const SnapContext &snapc,
  crimson::osd::ObjectContextRef& rollback_to)
{
  const ceph_osd_op& op = osd_op.op;
  snapid_t snapid = (uint64_t)op.snap.snapid;
  // 回滚的修改目标只能是头对象。
  assert(os.oi.soid.is_head());
  logger().debug("{} deleting {} and rolling back to old snap {}",
                  __func__, os.oi.soid ,snapid);
  // 用请求中的快照号构造查找键，实际克隆编号由快照集解析。
  hobject_t target_coid = os.oi.soid;
  target_coid.snap = snapid;
  // 调用方已锁住头对象，虽传入写模式，实际克隆由加载器持读锁供回调取用，退出时由管理器释放。
  return obc_loader.with_clone_obc_only<RWState::RWWRITE>(
    head, target_coid,
    // 首次加载克隆时先独占填充元数据再降为读锁，加载失败由加载器清理锁状态。
    [this, &os, &txn, &delta_stats, &osd_op_params, snapid, &rollback_to]
    (auto head_obc, auto resolved_obc) {
    // 快照仍指向头对象时直接成功，同一请求先前的修改也可能因此保留。
    if (resolved_obc->obs.oi.soid.is_head()) {
      // no-op: The resolved oid returned the head object
      logger().debug("PGBackend::rollback: loaded head_obc: {}"
                     " do nothing",
                     resolved_obc->obs.oi.soid);
      return rollback_iertr::now();
    }
    /* TODO: https://tracker.ceph.com/issues/59114 This implementation will not
     * behave correctly for a rados operation consisting of a mutation followed
     * by a rollback to a snapshot since the last mutation of the object.
     * The correct behavior would be for the rollback to undo the mutation
     * earlier in the operation by resolving to the clone created at the start
     * of the operation (see resolve_oid).
     * Instead, it will select HEAD leaving that mutation intact since the SnapSet won't
     * yet contain that clone. This behavior exists in classic as well.
     */
    logger().debug("PGBackend::rollback: loaded clone_obc: {}",
                   resolved_obc->obs.oi.soid);
    // 1) Delete current head
    // 先移除存在的旧头，避免克隆时目标已有内容。
    if (os.exists) {
      txn.remove(coll->get_cid(), ghobject_t{os.oi.soid,
                                  ghobject_t::NO_GEN, get_shard()});
    }
    // 2) Clone correct snapshot into head
    // 在同一事务中把解析出的版本复制回头对象标识。
    txn.clone(coll->get_cid(), ghobject_t{resolved_obc->obs.oi.soid},
                               ghobject_t{os.oi.soid});
    //    The backend needs the clone obc, as PrimaryLogPG::_rollback_to()
    //    adds it to the PGTransaction. When the request is submitted, the
    //    backend copies the xattrs of the clone obc to the attr_cache of
    //    the head.
    // 将源对象引用交给执行器保留，提交时需要从它恢复属性缓存。
    rollback_to = resolved_obc;
    //    Copy clone obc.os.oi to os.oi, including the size
    // 覆盖对象信息前记下旧大小，用于计算净变化和快照重叠。
    const uint64_t old_size = os.oi.size;
    // 旧头若是删除标记，恢复后撤销对应计数。
    if (os.oi.is_whiteout()) {
      delta_stats.num_whiteouts--;
    }
    // 先扣去原头对象占用的 OMAP 计数。
    if (os.oi.is_omap()) {
      delta_stats.num_objects_omap--;
    }
    // 再按克隆的标志补入恢复后的计数。
    if (resolved_obc->obs.oi.is_omap()) {
      delta_stats.num_objects_omap++;
    }
    // 复制用户可见状态并按新旧大小差更新字节数。
    os.oi.copy_user_bits(resolved_obc->obs.oi);
    delta_stats.num_bytes -= old_size;
    delta_stats.num_bytes += os.oi.size;
    // 回滚可能缩短或扩展对象，数据脏区覆盖两者并集。
    osd_op_params.clean_regions.mark_data_region_dirty(0,
      std::max(old_size, os.oi.size));
    // 克隆也替换整份 OMAP，恢复时不能继续假定其未改动。
    osd_op_params.clean_regions.mark_omap_dirty();

    // 3) Calculate clone_overlaps by following overlaps
    const auto& clone_overlap =
      head_obc->ssc->snapset.clone_overlap;
    // 从覆盖目标快照的首个克隆开始追踪共享范围。
    auto iter = clone_overlap.lower_bound(snapid);
    ceph_assert(iter != clone_overlap.end());
    interval_set<uint64_t> overlaps = iter->second;
    // 逐代取交集，只保留一路共享到头对象的区间。
    for (; iter != clone_overlap.end(); ++iter) {
      overlaps.intersection_of(iter->second);
    }

    // 旧头非空时才有原数据需要从快照重叠中扣除。
    if (old_size > 0) {
      interval_set<uint64_t> modified;
      modified.insert(0, old_size);
      // 先把共享区裁到旧头范围内，才能从旧头全集中减去。
      overlaps.intersection_of(modified);
      modified.subtract(overlaps);
      // 只把不再共享的字节并入本次修改范围。
      osd_op_params.modified_ranges.union_of(modified);
    }
    return rollback_iertr::now();
  }).safe_then_interruptible([] {
    logger().debug("PGBackend::rollback succefully");
    // 正常返回表示回滚操作已排入事务或无需修改。
    return rollback_iertr::now();
  },// there's no snapshot here, or there's no object.
    // if there's no snapshot, we delete the object;
    // otherwise, do nothing.
    // 快照查找报告不存在时，尝试把头对象也恢复为不存在。
    crimson::ct_error::enoent::handle(
    [this, &os, snapid, &txn, &delta_stats, &snapc, &ss, &osd_op_params] {
      logger().debug("PGBackend::rollback: deleting head on {}"
                     " with snap_id of {}"
                     " because got ENOENT|whiteout on obc lookup",
                     os.oi.soid, snapid);
      // 根据快照关系决定是否保留删除标记，按头对象原大小扣减容量。
      return remove(os, txn, osd_op_params, delta_stats,
                    should_whiteout(ss, snapc), os.oi.size
      ).handle_error_interruptible(
	// 头和目标都不存在已满足回滚要求，吞掉这次删除的缺失错误。
	crimson::ct_error::enoent::handle([] {
	  // We consider rolling back a non-existing head to
	  // non-existing clone as a no-op.
	  return rollback_iertr::now();
	})
      );
    }),
    // 约定以外的错误由末尾断言捕获。
    rollback_ertr::pass_further{},
    crimson::ct_error::assert_all("unexpected error in rollback")
  );
}

// 总是从本次操作看到的对象末尾追加数据。
PGBackend::append_ierrorator::future<> PGBackend::append(
  ObjectState& os,
  OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  const ceph_osd_op& op = osd_op.op;
  // 追加长度必须与载荷字节数匹配。
  if (op.extent.length != osd_op.indata.length()) {
    return crimson::ct_error::invarg::make();
  }
  // 零长度追加也会补建对象，但跳过数据写入。
  maybe_create_new_object(os, txn, delta_stats);
  if (op.extent.length) {
    // Compute data digest before the write consumes osd_op.indata.
    // Append always writes at the current end of the object (offset == os.oi.size),
    // so follow the same branch logic as write() with offset == os.oi.size.
    bool skip_data_digest = local_conf().get_val<bool>("osd_skip_data_digest"_ckey);
    // 仅在已有有效摘要且允许计算时续算追加部分。
    if (os.oi.is_data_digest() && !skip_data_digest) {
      // Incrementally extend an existing digest
      os.oi.set_data_digest(osd_op.indata.crc32c(os.oi.data_digest));
    } else {
      // No prior digest or digest tracking is disabled: invalidate
      // 缺少原摘要时不能仅凭新增内容代表整个对象。
      os.oi.clear_data_digest();
    }

    // update_size_and_usage() changes the size
    // 在更新大小前保存起点，写入和标脏都使用同一旧末尾。
    const uint64_t offset = os.oi.size;
    // 将请求载荷所有权移给追加写事务。
    txn.write(coll->get_cid(), ghobject_t{os.oi.soid},
              offset, op.extent.length,
              std::move(osd_op.indata), op.flags);
    // 追加后更新大小、修改区间及本次写入量。
    update_size_and_usage(delta_stats,
                          osd_op_params.modified_ranges,
                          os.oi, offset, op.extent.length);
    // 仅新增的数据需要标脏。
    osd_op_params.clean_regions.mark_data_region_dirty(offset,
                                                       op.extent.length);
  }
  return seastar::now();
}

// 对可见对象验证截断边界，再按序号执行截断。
PGBackend::write_iertr::future<> PGBackend::truncate(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  // 目标缺失或已有删除标记时直接成功，不会创建对象。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{} object dne, truncate is a no-op", __func__);
    return write_ertr::now();
  }
  const ceph_osd_op& op = osd_op.op;
  // 范围超过存储上限时不进入序号处理。
  if (!is_offset_and_length_valid(op.extent.offset, op.extent.length)) {
    return crimson::ct_error::file_too_large::make();
  }
  // 操作偏移是新末尾，另传截断大小和序号供乱序检查。
  return _truncate(
    os, txn, osd_op_params, delta_stats,
    op.extent.offset, op.extent.truncate_size, op.extent.truncate_seq);
}

// 按清零区间是否覆盖对象末尾选择清零或缩短对象。
PGBackend::write_iertr::future<> PGBackend::zero(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  // 缺失或被删除的对象没有需要清零的数据。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{} object dne, zero is a no-op", __func__);
    return write_ertr::now();
  }
  const ceph_osd_op& op = osd_op.op;
  // 先检查存储范围上限，再判断是否与对象相交。
  if (!is_offset_and_length_valid(op.extent.offset, op.extent.length)) {
    return crimson::ct_error::file_too_large::make();
  }

  // 空区间和完全位于末尾之后的请求都不扩容。
  if (op.extent.offset >= os.oi.size || op.extent.length == 0) {
    return write_iertr::now(); // noop
  }

  // 到达或越过末尾时直接截到区间起点，沿用截断序号规则。
  if (op.extent.offset + op.extent.length >= os.oi.size) {
    return _truncate(
      os, txn, osd_op_params, delta_stats,
      op.extent.offset, op.extent.truncate_size, op.extent.truncate_seq);
  }

  // 仅内部区间排入原地清零，保留后面的字节。
  txn.zero(coll->get_cid(),
           ghobject_t{os.oi.soid},
           op.extent.offset,
           op.extent.length);
  interval_set<uint64_t> ch;
  // 合并清零范围并标脏，供快照和恢复分别使用。
  ch.insert(op.extent.offset, op.extent.length);
  osd_op_params.modified_ranges.union_of(ch);
  osd_op_params.clean_regions.mark_data_region_dirty(op.extent.offset,
						     op.extent.length);
  // 逻辑大小未变，计一次写并丢弃旧数据摘要。
  delta_stats.num_wr++;
  os.oi.clear_data_digest();
  return write_ertr::now();
}

// 按排他标志决定能否复用可见对象，并兼容旧请求编码。
PGBackend::create_iertr::future<> PGBackend::create(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  logger().debug("{} obc existed: {}, osd_op {}", __func__, os, osd_op);
  // 排他创建只与可见对象冲突，删除标记允许重新创建。
  if (os.exists && !os.oi.is_whiteout() &&
      (osd_op.op.flags & CEPH_OSD_OP_FLAG_EXCL)) {
    // this is an exclusive create
    return crimson::ct_error::eexist::make();
  }

  // 非空输入仍须能解出旧版类别字段。
  if (osd_op.indata.length()) {
    // handle the legacy. `category` is no longer implemented.
    try {
      auto p = osd_op.indata.cbegin();
      std::string category;
      decode(category, p);
    } catch (buffer::error&) {
      // 编码损坏时拒绝创建，避免先改变存在状态。
      return crimson::ct_error::invarg::make();
    }
  }
  // 非排他创建可直接复用已有对象。
  maybe_create_new_object(os, txn, delta_stats);
  return seastar::now();
}

// 仅排入物理删除并重置工作状态，此重载不维护请求统计。
PGBackend::interruptible_future<>
PGBackend::remove(ObjectState& os, ceph::os::Transaction& txn)
{
  // todo: snapset
  // 删除当前数据分片的正常版本，保留其他代际。
  txn.remove(coll->get_cid(),
	     ghobject_t{os.oi.soid, ghobject_t::NO_GEN, get_shard()});
  // 清零长度并将后续操作看到的对象改为不存在。
  os.oi.size = 0;
  os.oi.new_object();
  os.exists = false;
  // todo: update watchers
  // 不存在的对象不应再携带删除标记。
  if (os.oi.is_whiteout()) {
    os.oi.clear_flag(object_info_t::FLAG_WHITEOUT);
  }
  return seastar::now();
}

// 删除头或克隆并记账，按快照需要选择是否重建空的删除标记。
PGBackend::remove_iertr::future<>
PGBackend::remove(ObjectState& os, ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats,
  bool whiteout,
  int num_bytes)
{
  // 物理对象已缺失时不能再次扣减统计。
  if (!os.exists) {
    logger().debug("{} {} does not exist",__func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  // 要保留标记且目标已是标记时按逻辑不存在返回。
  if (whiteout && os.oi.is_whiteout()) {
    logger().debug("{} whiteout set on {} ",__func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  // 先排入删除，保留标记时再在同一事务内重建。
  txn.remove(coll->get_cid(),
	     ghobject_t{os.oi.soid, ghobject_t::NO_GEN, get_shard()});

  // 原对象承载 OMAP 时撤销标志和对象计数。
  if (os.oi.is_omap()) {
    os.oi.clear_flag(object_info_t::FLAG_OMAP);
    delta_stats.num_objects_omap--;
  }

  // 非空数据全部视为修改，旧字节不再与快照共享。
  if (os.oi.size > 0) {
    interval_set<uint64_t> ch;
    ch.insert(0, os.oi.size);
    osd_op_params.modified_ranges.union_of(ch);
    osd_op_params.clean_regions.mark_data_region_dirty(0, os.oi.size);
  }

  // 删除也使键值内容失效，即便对象数据长度为零。
  osd_op_params.clean_regions.mark_omap_dirty();
  delta_stats.num_wr++;
  // num_bytes of the removed clone or head object
  // 按调用方算出的头对象大小或克隆独占字节数扣减，再重置大小。
  delta_stats.num_bytes -= num_bytes;
  os.oi.size = 0;
  os.oi.new_object();

  // todo: update watchers

  // 需要保留快照关系时，物理对象数量维持不变。
  if (whiteout) {
    logger().debug("{} setting whiteout on {} ",__func__, os.oi.soid);
    os.oi.set_flag(object_info_t::FLAG_WHITEOUT);
    delta_stats.num_whiteouts++;
    // 以相同标识重建空对象承载删除标记。
    txn.create(coll->get_cid(),
               ghobject_t{os.oi.soid, ghobject_t::NO_GEN, get_shard()});
    return seastar::now();
  }

  // delete the head
  // 彻底删除时才扣减对象总数。
  delta_stats.num_objects--;
  // 快照版本还要扣减克隆数。
  if (os.oi.soid.is_snap()) {
    delta_stats.num_object_clones--;
  }
  // 移除已有标记时同步清除标志和计数。
  if (os.oi.is_whiteout()) {
    logger().debug("{} deleting whiteout on {}", __func__, os.oi.soid);
    os.oi.clear_flag(object_info_t::FLAG_WHITEOUT);
    delta_stats.num_whiteouts--;
  }
  // 后续子操作不再看到该对象存在。
  os.exists = false;
  return seastar::now();
}

// 将存储返回的一页物理对象筛成逻辑对象，并保留原有续查位置。
PGBackend::interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>>
PGBackend::list_objects(
  const hobject_t& start, const hobject_t &end, uint64_t limit) const
{
  // 普通边界带入本地数据分片，最小和最大哨兵保持全域语义。
  auto gstart = start.is_min() ? ghobject_t{} : ghobject_t{start, 0, get_shard()};
  auto gend = end.is_max() ? ghobject_t::get_max() : ghobject_t{end, 0, get_shard()};
  // 数量上限先作用于存储扫描，过滤后本页可能不足额。
  auto [gobjects, next] = co_await interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::list_objects>(
      store, coll, gstart, gend, limit, 0));

  std::vector<hobject_t> objects;
  objects.reserve(gobjects.size());
  // 按原有顺序逐项剔除不属于客户端对象空间的条目。
  for (const auto& o : gobjects) {
    // 跳过 PG 自身元数据。
    if (o.is_pgmeta()) {
      continue;
    } else if (o.hobj.is_temp()) {
      // 恢复过程中的临时对象不能暴露给客户端。
      continue;
    } else if (o.is_internal_pg_local()) {
      // 排除仅供本地 PG 使用的内部对象。
      continue;
    } else if (!o.is_no_gen()) {
      // 带代际号的回滚版本不作为独立逻辑对象返回。
      continue;
    }
    // 对外只保留逻辑标识，去掉存储分片和代际信息。
    objects.push_back(o.hobj);
  }
  // 即使整页被过滤也返回存储游标，调用方可据此继续扫描。
  co_return std::make_tuple(objects, next.hobj);
}

// 在创建对象和排入属性写之前校验配置与存储两层限制。
PGBackend::setxattr_ierrorator::future<> PGBackend::setxattr(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  // 正数配置才限制属性值字节数，零值仍受下方存储限制。
  if (local_conf()->osd_max_attr_size > 0 &&
      osd_op.op.xattr.value_len > local_conf()->osd_max_attr_size) {
    return crimson::ct_error::file_too_large::make();
  }
  // 等待存储限制后再修改事务，期间允许 PG 中断后续步骤。
  return interruptor::make_interruptible(
    setxattr_errorator::future<store_kv_limits_t>(get_store_kv_limits())
  ).safe_then_interruptible([this, &os, &osd_op, &txn, &delta_stats](
      store_kv_limits_t limits) -> setxattr_ierrorator::future<> {
    // 属性名须同时满足配置和存储两者中较小的上限。
    const auto max_name_len = std::min<uint64_t>(
      limits.max_attr_name_len, local_conf()->osd_max_attr_name_len);
    // 单独报告名称过长，区别于整条记录过大。
    if (osd_op.op.xattr.name_len > max_name_len) {
      return setxattr_ierrorator::future<>(crimson::ct_error::enametoolong::make());
    }
    // The store keeps the name with a "_" prefix. A store transaction
    // cannot fail, so reject an entry that the store cannot keep here.
    // 合计时包含用户属性名前的一个下划线字节。
    const uint64_t kv_len =
      uint64_t(1) + osd_op.op.xattr.name_len + osd_op.op.xattr.value_len;
    // 名称和值分别合规也可能超过单条键值记录的容量。
    if (kv_len > limits.max_kv_len) {
      logger().info("setxattr on obj={}: name + value {} > store limit {}",
                    os.oi.soid, kv_len, limits.max_kv_len);
      return setxattr_ierrorator::future<>(crimson::ct_error::file_too_large::make());
    }

    // 校验通过才为属性写创建或恢复对象。
    maybe_create_new_object(os, txn, delta_stats);

    // 用户属性统一加前缀，与内部元数据属性分开。
    std::string name{"_"};
    ceph::bufferlist val;
    {
      auto bp = osd_op.indata.cbegin();
      // 按协议长度先取名称再取二进制值。
      bp.copy(osd_op.op.xattr.name_len, name);
      bp.copy(osd_op.op.xattr.value_len, val);
    }
    logger().debug("setxattr on obj={} for attr={}", os.oi.soid, name);
    // 本步只把属性加入事务，缓存要到提交阶段才更新。
    txn.setattr(coll->get_cid(), ghobject_t{os.oi.soid}, name, val);
    delta_stats.num_wr++;
    return setxattr_ierrorator::future<>(seastar::now());
  });
}

// 从请求开始时的对象视图查属性，区分对象缺失和键缺失。
PGBackend::get_attr_ierrorator::future<ceph::bufferlist>
PGBackend::get_xattr_from_cache(
  const hobject_t& soid,
  bool exists,
  const ObjectContext::attr_cache_t& attr_cache,
  std::string&& name) const
{
  // 先检查请求前的存在位，同一请求内的新建不会改变这里的结果。
  if (!exists) {
    logger().debug("getxattr: object {} does not exist", soid);
    return crimson::ct_error::enoent::make();
  }
  // 属性缓存覆盖全部已加载属性，命中时直接返回相应缓冲。
  if (auto cache_it = attr_cache.find(name); cache_it != std::end(attr_cache)) {
    return get_attr_ierrorator::make_ready_future<ceph::bufferlist>(
      cache_it->second);
  }
  logger().debug("getxattr on obj={} for attr={}", soid, name);
  // 对象存在但没有该键时返回 ENODATA，无需回源查找。
  return crimson::ct_error::enodata::make();
}

// 将用户属性名还原为缓存键并把命中值交给回复。
PGBackend::get_attr_ierrorator::future<> PGBackend::getxattr(
  const hobject_t& soid,
  bool exists,
  const ObjectContext::attr_cache_t& attr_cache,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  std::string name;
  {
    auto bp = osd_op.indata.cbegin();
    std::string aname;
    // 按请求指定长度提取名称，再补上存储前缀。
    bp.copy(osd_op.op.xattr.name_len, aname);
    name = "_" + aname;
  }
  // 使用执行器提供的旧视图，避免读到本次事务尚未提交的改动。
  return get_xattr_from_cache(
    soid, exists, attr_cache, std::move(name)
  ).safe_then_interruptible(
    [&delta_stats, &osd_op] (ceph::bufferlist&& val) {
    // 成功后按实际值长度填充回复并累计读量。
    osd_op.outdata = std::move(val);
    osd_op.op.xattr.value_len = osd_op.outdata.length();
    delta_stats.num_rd++;
    delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
    return get_attr_errorator::now();
  });
}

// 从属性缓存筛出客户端可见的键值对。
PGBackend::get_attr_ierrorator::future<> PGBackend::get_xattrs(
  const hobject_t& soid,
  bool exists,
  const ObjectContext::attr_cache_t& attr_cache,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  // 不存在的对象与存在但没有用户属性的对象返回不同结果。
  if (!exists) {
    logger().debug("getxattrs: object {} does not exist", soid);
    return crimson::ct_error::enoent::make();
  }
  std::vector<std::pair<std::string, bufferlist>> user_xattrs;
  uint64_t total_len = 0;
  // 遍历完整缓存，只保留带前缀且前缀后还有名称的键。
  for (const auto& [key, val] : attr_cache) {
    if (key.size() > 1 && key[0] == '_') {
      // 流量只累计属性值字节数，对外名称去掉首字符。
      total_len += val.length();
      user_xattrs.emplace_back(key.substr(1), val);
    }
  }
  // 将筛选结果一次编码，读量按合计值长度折算成 KiB。
  ceph::encode(user_xattrs, osd_op.outdata);
  delta_stats.num_rd++;
  delta_stats.num_rd_kb += shift_round_up(total_len, 10);
  return get_attr_ierrorator::now();
}

namespace {

// 按请求给定的关系比较两个操作数，保留非法操作码这一独立结果。
template<typename U, typename V>
int do_cmp_xattr(int op, const U& lhs, const V& rhs)
{
  // 左侧是客户端期望值，右侧是已有属性值，大小比较不可交换。
  switch (op) {
  case CEPH_OSD_CMPXATTR_OP_EQ:
    return lhs == rhs;
  case CEPH_OSD_CMPXATTR_OP_NE:
    return lhs != rhs;
  case CEPH_OSD_CMPXATTR_OP_GT:
    return lhs > rhs;
  case CEPH_OSD_CMPXATTR_OP_GTE:
    return lhs >= rhs;
  case CEPH_OSD_CMPXATTR_OP_LT:
    return lhs < rhs;
  case CEPH_OSD_CMPXATTR_OP_LTE:
    return lhs <= rhs;
  default:
    // 未支持的比较关系不能按条件不成立处理。
    return -EINVAL;
  }
}

} // anonymous namespace

// 将属性中的十进制文本转为无符号整数后再与请求值比较。
static int do_xattr_cmp_u64(int op, uint64_t lhs, bufferlist& rhs_xattr)
{
  uint64_t rhs;

  // 非空属性按显式字节范围解析，只检查转换错误码。
  if (rhs_xattr.length() > 0) {
    const char* first = rhs_xattr.c_str();
    if (auto [p, ec] = std::from_chars(first, first + rhs_xattr.length(), rhs);
	ec != std::errc()) {
      // 无法读出数字或数值越界都归为参数错误。
      return -EINVAL;
    }
  } else {
    // 已有属性的值为空时按数字零比较。
    rhs = 0;
  }
  logger().debug("do_xattr_cmp_u64 '{}' vs '{}' op {}", lhs, rhs, op);
  // 保持请求值在左侧，沿用通用关系判断。
  return do_cmp_xattr(op, lhs, rhs);
}

// 按字符串或整数模式比较请求前的属性，决定复合操作能否继续。
PGBackend::cmp_xattr_ierrorator::future<> PGBackend::cmp_xattr(
  const hobject_t& soid,
  bool exists,
  const ObjectContext::attr_cache_t& attr_cache,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats) const
{
  // 加上用户属性前缀后从输入开头取键名。
  std::string name{"_"};
  auto bp = osd_op.indata.cbegin();
  bp.copy(osd_op.op.xattr.name_len, name);
 
  logger().debug("cmpxattr on obj={} for attr={}", soid, name);
  // 查找失败时仅键缺失进入下方的空字符串兼容逻辑。
  return get_xattr_from_cache(
    soid, exists, attr_cache, std::move(name)
  ).safe_then_interruptible(
    [&delta_stats, &osd_op] (auto &&xattr) -> cmp_xattr_ierrorator::future<> {
    // 命中后按请求比较值的长度计读量，即使比较最终失败。
    delta_stats.num_rd++;
    delta_stats.num_rd_kb += shift_round_up(osd_op.op.xattr.value_len, 10);

    int result = 0;
    auto bp = osd_op.indata.cbegin();
    // 跳过名称字节，后面才是左操作数。
    bp += osd_op.op.xattr.name_len;

    // 模式决定请求值和缓存值各自的解码方式。
    switch (osd_op.op.xattr.cmp_mode) {
    case CEPH_OSD_CMPXATTR_MODE_STRING:
      {
        string lhs;
        // 双方都使用明确长度，字符串中间的零字节也参与比较。
        bp.copy(osd_op.op.xattr.value_len, lhs);
        string_view rhs(xattr.c_str(), xattr.length());
        result = do_cmp_xattr(osd_op.op.xattr.cmp_op, lhs, rhs);
        logger().debug("cmpxattr lhs={}, rhs={}", lhs, rhs);
      }
    break;
    case CEPH_OSD_CMPXATTR_MODE_U64:
      {
        uint64_t lhs;
        try {
          // 请求整数使用二进制解码，属性端稍后按十进制文本解析。
          decode(lhs, bp);
	} catch (ceph::buffer::error& e) {
          logger().info("cmp_xattr: buffer error expection");
          // 请求载荷不够解出整数时终止该分支。
          result = -EINVAL;
          break;
	}
        // 保留整数转换失败和关系不成立的区别。
        result = do_xattr_cmp_u64(osd_op.op.xattr.cmp_op, lhs, xattr);
      }
    break;
    default:
      logger().info("bad cmp mode {}", osd_op.op.xattr.cmp_mode);
      // 未识别的模式与非法操作码都走参数错误。
      result = -EINVAL;
    }
    // 关系为假时取消条件操作，不把它当成格式错误。
    if (result == 0) {
      logger().info("cmp_xattr: comparison returned false");
      return crimson::ct_error::ecanceled::make();
    } else if (result == -EINVAL) {
      // 解析或比较方式非法时返回 EINVAL。
      return crimson::ct_error::invarg::make();
    } else {
      // 比较为真时子操作以一表示成立。
      osd_op.rval = 1;
      return cmp_xattr_ierrorator::now();
    }
  }).handle_error_interruptible(
    // 仅处理对象存在但缺少属性的情况，ENOENT 继续上交。
    crimson::ct_error::enodata::handle([&delta_stats, &osd_op] ()
      ->cmp_xattr_errorator::future<> {
      // 缺键也计一次读，按期望值长度累计流量。
      delta_stats.num_rd++;
      delta_stats.num_rd_kb += shift_round_up(osd_op.op.xattr.value_len, 10);

      // RGW delete uses cmpxattr with an empty expected value and expects a
      // missing xattr to compare equal (classic OSD behavior).
      // 仅等值比较允许缺失属性匹配空字符串。
      if (osd_op.op.xattr.cmp_op == CEPH_OSD_CMPXATTR_OP_EQ) {
        auto bp = osd_op.indata.cbegin();
        bp += osd_op.op.xattr.name_len;
        // 该兼容规则不适用于整数零。
        if (osd_op.op.xattr.cmp_mode == CEPH_OSD_CMPXATTR_MODE_STRING) {
          string lhs;
          bp.copy(osd_op.op.xattr.value_len, lhs);
          // 期望字符串确实为空才设置比较成功。
          if (lhs.empty()) {
            osd_op.rval = 1;
            return cmp_xattr_errorator::now();
          }
        }
      }
      logger().debug("cmpxattr: xattr does not exist, comparison failed");
      // 其他缺键情形统一视为条件不成立。
      return crimson::ct_error::ecanceled::make();
    }),
    cmp_xattr_errorator::pass_further{}
  );
}

// 对可见对象排入用户属性删除，保留当前请求读取的缓存视图。
PGBackend::rm_xattr_iertr::future<>
PGBackend::rm_xattr(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn)
{
  // 对象缺失或有删除标记时拒绝删除属性。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  auto bp = osd_op.indata.cbegin();
  // 还原用户属性的内部键名，避免直接使用客户端名称。
  string attr_name{"_"};
  bp.copy(osd_op.op.xattr.name_len, attr_name);
  // 无需预读键值，属性删除随整个事务提交。
  txn.rmattr(coll->get_cid(), ghobject_t{os.oi.soid}, attr_name);
  return rm_xattr_iertr::now();
}

// 按指定键集合批量读值，由具体后端决定是否还需合入日志。
PGBackend::omap_read_iertr::future<
  crimson::os::FuturizedStore::Shard::omap_values_t>
PGBackend::omap_get_values(
  const object_info_t& oi,
  const std::set<std::string>& keys)
{
  // 对象标记表明存在 OMAP 时才向存储请求这些键。
  if (oi.is_omap()) {
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_values>(
      store, coll, ghobject_t{oi.soid}, keys, 0);
  } else {
    logger().error("{} on {}: backend has no OMAP support",__func__, oi.soid);
    // 没有 OMAP 时让上层按具体操作决定返回空结果还是比较失败。
    return crimson::ct_error::enodata::make();
  }
}

// 把有序扫描起点和逐项回调交给存储分片。
PGBackend::omap_read_iertr::future<ObjectStore::omap_iter_ret_t>
PGBackend::omap_iterate(
  const object_info_t& oi,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback)
{
  // 只对已有 OMAP 的对象开始扫描，停止条件由回调提供。
  if (oi.is_omap()) {
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_iterate>(
      store, coll, ghobject_t{oi.soid}, start_from, callback, 0, nullptr);
  } else {
    logger().error("{} on {}: backend has no OMAP support",__func__, oi.soid);
    // 未设置标志时以 ENODATA 跳过存储访问。
    return crimson::ct_error::enodata::make();
  }
}

// 从对象信息构造当前集合内的存储标识，转给直接读头接口。
PGBackend::ll_read_ierrorator::future<ceph::bufferlist>
PGBackend::omap_get_header(
  const object_info_t& oi,
  uint32_t op_flags)
{
  return omap_get_header(coll, ghobject_t{oi.soid}, op_flags);
}

// 直接向存储读取指定物理对象的 OMAP 头部。
PGBackend::ll_read_ierrorator::future<ceph::bufferlist>
PGBackend::omap_get_header(
  const crimson::os::CollectionRef& c,
  const ghobject_t& oid,
  uint32_t op_flags) const
{
  // 透传调用方指定的集合、对象分片和读标志。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_header>(
    store, c, oid, op_flags)
    .handle_error(
      // 头部不存在时返回空缓冲，其他存储错误继续传播。
      crimson::ct_error::enodata::handle([] {
	return seastar::make_ready_future<bufferlist>();
      }),
      ll_read_errorator::pass_further{}
    );
}

// 为客户端读取 OMAP 头部，优先采用对象上下文已经知道的值。
PGBackend::ll_read_ierrorator::future<>
PGBackend::omap_get_header(
  const ObjectState& os,
  const std::optional<ceph::bufferlist>& cached_header,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats,
  uint32_t op_flags)
{
  // 即使缓存中的头部长度为零，也属于有效命中。
  if (os.oi.is_omap() && cached_header) {
    osd_op.outdata = *cached_header;
    // 命中时按头部实际字节数折算读量。
    delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
    delta_stats.num_rd++;
    return seastar::now();
  } else if (os.oi.is_omap()) {
    // 仅有 OMAP 且头部未缓存时才走后端读取。
    return omap_get_header(
      // 固定使用读后无需保留的提示，不透传形参中的读标志。
      os.oi, CEPH_OSD_OP_FLAG_FADVISE_DONTNEED
    ).safe_then_interruptible(
      [&delta_stats, &osd_op] (ceph::bufferlist&& header) {
        // 异步读取成功后移交头部并按相同口径记账。
        osd_op.outdata = std::move(header);
        delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
        delta_stats.num_rd++;
        return seastar::now();
      });
  } else {
    // no omap? return empty data but not ENOENT. This is imporant for
    // the case when the object is being creating due to to may_write().
    logger().error("{} on {}: backend has no OMAP support",__func__, os.oi.soid);
    // 未设置 OMAP 标志时直接成功，不累计上面两条路径的读次数。
    return seastar::now();
  }
}

// 从上次返回的键之后分页枚举，只编码键和续页标志。
PGBackend::ll_read_ierrorator::future<>
PGBackend::omap_get_keys(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats)
{
  // 缺失对象或删除标记返回 ENOENT，区别于存在对象的空键集。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("object does not exist: {}", os.oi.soid);
    co_await ll_read_ierrorator::future<>(crimson::ct_error::enoent::make());
  }
  std::string start_after;
  uint64_t max_return;
  try {
    auto p = osd_op.indata.cbegin();
    // 输入依次给出排他起点和希望返回的最大键数。
    decode(start_after, p);
    decode(max_return, p);
  } catch (buffer::error&) {
    // 无法解出分页参数时抛出参数异常。
    throw crimson::osd::invalid_argument{};
  }
  uint64_t max_omap_entries = local_conf()->osd_max_omap_entries_per_request;
  // 客户端要求再多也不能超过本地每次请求的条目上限。
  max_return =
    std::min(max_return, max_omap_entries);

  ceph::bufferlist result;
  uint32_t num = 0;
  bool truncated = false;
  // 严格从大于上页末键的位置继续，避免跨页重复。
  ObjectStore::omap_iter_seek_t start_from{start_after, ObjectStore::omap_iter_seek_t::UPPER_BOUND};
  // 回调借用协程帧中的结果和计数，字节限额按值保留。
  omap_iterate_cb_t callback = [&result, &num, &truncated, max_return,
    max_bytes=local_conf()->osd_max_omap_bytes_per_request]
    (std::string_view key, std::string_view value)
  {
    // 加入下一个键前才检查已编码长度，最后一个键可能使结果超过字节限额。
    if (num >= max_return || result.length() >= max_bytes) {
      // 遇到尚未返回的键才置续页标志并停止。
      truncated = true;
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    // 编码当前键后增加条数，忽略回调中的值。
    encode(key, result);
    ++num;
    return ObjectStore::omap_iter_ret_t::NEXT;
  };

  // 等待所有回调结束后再将页内容移入回复。
  co_await omap_iterate(os.oi, start_from, callback
  ).safe_then_interruptible([&delta_stats, &osd_op, &result, &num, &truncated](auto ret){
    if (ret != ObjectStore::omap_iter_ret_t::STOP) {
      logger().warn("omap_iterate not meet a stop condition");
    }
    // 回复按条数、键序列、是否截断的顺序组装。
    encode(num, osd_op.outdata);
    osd_op.outdata.claim_append(result);
    encode(truncated, osd_op.outdata);
    // 按包含分页字段的完整输出长度累计读量。
    delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
    delta_stats.num_rd++;
  }).handle_error_interruptible(
    // 没有 OMAP 时编码零条且无需续页，客户端仍收到成功。
    crimson::ct_error::enodata::handle([&osd_op] {
      uint32_t num = 0;
      bool truncated = false;
      encode(num, osd_op.outdata);
      encode(truncated, osd_op.outdata);
      osd_op.rval = 0;
      return seastar::now();
    }),
    ll_read_errorator::pass_further{}
  );
}

// 逐键检查 OMAP 断言，首个失败即决定本次条件操作的结果。
static
PGBackend::omap_cmp_ertr::future<> do_omap_val_cmp(
  std::map<std::string, bufferlist, std::less<>> out,
  std::map<std::string, std::pair<bufferlist, int>> assertions)
{
  bufferlist empty;
  // 每个断言携带期望值和该键自己的比较方式。
  for (const auto &[akey, avalue] : assertions) {
    const auto [abl, aflag] = avalue;
    auto out_entry = out.find(akey);
    // 在已有 OMAP 中查不到某个键时，用空缓冲参与比较。
    bufferlist &bl = (out_entry != out.end()) ? out_entry->second : empty;
    // 实际值放在左侧，方向与上面的扩展属性比较不同。
    switch (aflag) {
      case CEPH_OSD_CMPXATTR_OP_EQ:
        // 等值断言遇到不同字节即取消。
        if (!(bl == abl)) {
          return crimson::ct_error::ecanceled::make();
        }
      break;
      case CEPH_OSD_CMPXATTR_OP_LT:
        // 小于断言不接受相等的值。
        if (!(bl < abl)) {
          return crimson::ct_error::ecanceled::make();
        }
      break;
      case CEPH_OSD_CMPXATTR_OP_GT:
        // 大于断言要求实际值严格大于期望值。
        if (!(bl > abl)) {
          return crimson::ct_error::ecanceled::make();
        }
      break;
      default:
        // 不支持的关系属于非法请求。
        return crimson::ct_error::invarg::make();
    }
  }
  // 全部断言通过才允许继续执行。
  return PGBackend::omap_cmp_ertr::now();
}
// 批量取回断言涉及的键再比较，区分对象缺失和条件不成立。
PGBackend::omap_cmp_iertr::future<>
PGBackend::omap_cmp(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats)
{
  // 不存在或已逻辑删除时没有可比较对象。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("object does not exist: {}", os.oi.soid);
    return crimson::ct_error::enoent::make();
  }

  auto bp = osd_op.indata.cbegin();
  std::map<std::string, std::pair<bufferlist, int> > assertions;
  try {
    // 将输入还原为按键索引的期望值和操作码。
    decode(assertions, bp);
  } catch (buffer::error&) {
    // 编码错误通过参数错误通道返回。
    return crimson::ct_error::invarg::make();
  }

  // 已解码的比较计一次读，即使没有 OMAP 也计入。
  delta_stats.num_rd++;
  if (os.oi.is_omap()) {
    std::set<std::string> to_get;
    // 只收集断言引用的键，避免枚举整个映射。
    for (auto &i: assertions) {
      to_get.insert(i.first);
    }
    // 批量读取后再对同一组结果执行全部比较。
    return omap_get_values(os.oi, to_get
    ).handle_error_interruptible(
      // is_omap() is checked above
      // 已确认存在 OMAP，此处再报无数据被视为违背前提。
      crimson::ct_error::enodata::assert_failure("omap_cmp: no omap"),
      ll_read_errorator::pass_further{}
    ).safe_then_interruptible([=, &osd_op] (auto&& out) -> omap_cmp_iertr::future<> {
      osd_op.rval = 0;
      // 由逐键比较结果决定异步链成功或取消。
      return  do_omap_val_cmp(out, assertions);
    });
  } else {
    logger().error("{} on {}: backend has no OMAP support", __func__, os.oi.soid);
    // 整个 OMAP 不存在时直接取消，不能套用单键缺失的空值规则。
    return crimson::ct_error::ecanceled::make();
  }
}
// 在有序键空间中按前缀和续查位置分页返回键值对。
PGBackend::ll_read_ierrorator::future<>
PGBackend::omap_get_vals(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats)
{
  // 缺失或逻辑删除的对象不能返回成功空页。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("object does not exist: {}", os.oi.soid);
    co_await ll_read_ierrorator::future<>(crimson::ct_error::enoent::make());
  }
  std::string start_after;
  uint64_t max_return;
  std::string filter_prefix;
  try {
    auto p = osd_op.indata.cbegin();
    // 解出上页末键、条数上限和本次过滤前缀。
    decode(start_after, p);
    decode(max_return, p);
    decode(filter_prefix, p);
  } catch (buffer::error&) {
    // 请求缺少必要字段时停止扫描并报告参数异常。
    throw crimson::osd::invalid_argument{};
  }

  // 用服务端配置限制本页最多允许返回的条目数。
  uint64_t max_omap_entries = local_conf()->osd_max_omap_entries_per_request;
  max_return = \
    std::min(max_return, max_omap_entries);

  ceph::bufferlist result;
  uint32_t num = 0;
  bool truncated = false;
  ObjectStore::omap_iter_seek_t start_from = ObjectStore::omap_iter_seek_t::min_lower_bound();
  // 从前缀和上页末键中字典序较大的一项开始查找。
  start_from.seek_position = filter_prefix > start_after ? filter_prefix : start_after;
  // 前缀更大时包含前缀本身，否则严格跳过上页末键。
  start_from.seek_type = filter_prefix > start_after ?
                         ObjectStore::omap_iter_seek_t::LOWER_BOUND :
                         ObjectStore::omap_iter_seek_t::UPPER_BOUND;
  // 按值保留过滤条件，借用结果缓冲直到迭代完成。
  omap_iterate_cb_t callback = [filter_prefix, max_return, &result, &num, &truncated,
    max_bytes=local_conf()->osd_max_omap_bytes_per_request]
    (std::string_view key, std::string_view value)
  {
    // 有序扫描离开前缀区间即可结束，此时无需续页。
    if (key.substr(0, filter_prefix.size()) != filter_prefix) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    // 仍有匹配项但条数或已有编码长度达到限额才标记截断。
    if (num >= max_return || result.length() >= max_bytes) {
      truncated = true;
      return ObjectStore::omap_iter_ret_t::STOP;
    }

    // 同一项的键和值连续编码，计数只增加一次。
    encode(key, result);
    encode(value, result);
    ++num;
    return ObjectStore::omap_iter_ret_t::NEXT;
  };

  // 等待迭代结束再消费回调写入的缓冲和续页状态。
  co_await omap_iterate(os.oi, start_from, callback
  ).safe_then_interruptible([&osd_op, &delta_stats, &result, &num, &truncated](auto ret) {
    if (ret != ObjectStore::omap_iter_ret_t::STOP) {
      logger().warn("omap_iterate not meet a stop condition");
    }
    // 先写实际条数，再移交键值序列并追加续页标志。
    encode(num, osd_op.outdata);
    osd_op.outdata.claim_append(result);
    encode(truncated, osd_op.outdata);
    // 以完整编码长度向上取整到 KiB。
    delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
    delta_stats.num_rd++;
  }).handle_error_interruptible(
    // 对象没有 OMAP 时返回合法的空末页。
    crimson::ct_error::enodata::handle([&osd_op] {
      encode(uint32_t{0} /* num */, osd_op.outdata);
      encode(bool{false} /* truncated */, osd_op.outdata);
      osd_op.rval = 0;
      return ll_read_errorator::now();
    }),
    ll_read_errorator::pass_further{}
  );
}

// 按客户端给定的键集合读取，回复只包含查到的键值。
PGBackend::ll_read_ierrorator::future<>
PGBackend::omap_get_vals_by_keys(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats)
{
  std::set<std::string> keys_to_get;
  try {
    auto p = osd_op.indata.cbegin();
    // 解码为集合，同一键只查一次。
    decode(keys_to_get, p);
  } catch (buffer::error&) {
    // 键集合格式错误不会发起存储读取。
    throw crimson::osd::invalid_argument();
  }
  // 这里在编码结果之前就累计读量，使用的是当时的输出长度。
  delta_stats.num_rd_kb += shift_round_up(osd_op.outdata.length(), 10);
  delta_stats.num_rd++;
  // 由后端按对象标志选择实际查询或返回无数据。
  return omap_get_values(os.oi, keys_to_get)
  .safe_then_interruptible(
    [&osd_op] (crimson::os::FuturizedStore::Shard::omap_values_t&& vals) {
      // 成功时直接编码映射，不附加分页标志。
      encode(vals, osd_op.outdata);
      return ll_read_errorator::now();
    }).handle_error_interruptible(
      // 兼容经典 OSD，仅将 ENODATA 转成成功的空映射。
      crimson::ct_error::enodata::handle([&osd_op] {
        uint32_t num = 0;
        encode(num, osd_op.outdata);
        // Although an error should be expected here since the object doesn't exist,
        // we want to match classic's behavior as clients possibly rely on it.
        // Return an empty, but successful return instead.
        osd_op.rval = 0;
        return ll_read_errorator::now();
      }),
      // 其他读错误不会被空结果掩盖。
      ll_read_errorator::pass_further{}
    );
}

// 缓存本后端存储分区的单条键值限制，供属性和 OMAP 写共用。
seastar::future<PGBackend::store_kv_limits_t>
PGBackend::get_store_kv_limits()
{
  // 已取得限制时直接返回就绪结果，避免重复跨核查询。
  if (store_kv_limits) {
    return seastar::make_ready_future<store_kv_limits_t>(*store_kv_limits);
  }
  // 首次未命中时将查询路由到相应存储分片。
  return crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::get_kv_limits
  >(store).then([this](store_kv_limits_t limits) {
    // 查询成功后才发布缓存，失败不会留下默认上限。
    store_kv_limits = limits;
    return limits;
  });
}

// 按需取得存储最小分配单元的字节数。
seastar::future<uint64_t>
PGBackend::get_store_min_alloc_size()
{
  // 尚无缓存时等待目标存储分片返回，再保存供后续调用复用。
  if (!store_min_alloc_size) {
    store_min_alloc_size = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::get_min_alloc_size>(store);
  }
  co_return *store_min_alloc_size;
}

// 在一次事务中写入整批 OMAP 键值，先验证每项都能被存储接受。
PGBackend::omap_set_ierrorator::future<>
PGBackend::omap_set_vals(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  ceph::bufferlist to_set_bl;
  // Largest key and largest key + value in the request, for the store
  // limits below
  uint64_t max_key_len = 0;
  uint64_t max_kv_len = 0;
  try {
    auto p = osd_op.indata.cbegin();
    // 保留可直接交给事务的编码形式，减少逐项重建开销。
    decode_str_str_map_to_bl(p, &to_set_bl);
    // to_set_bl holds the encoded map<string, bufferlist>: read only the
    // length of each key and value, and skip their bytes.
    auto q = to_set_bl.cbegin();
    uint32_t num;
    // 读出条目数，用它控制后续长度扫描。
    decode(num, q);
    // 每轮跳过一对键值的内容，只读取长度字段。
    while (num--) {
      uint32_t klen, vlen;
      decode(klen, q);
      q += klen;
      decode(vlen, q);
      q += vlen;
      // 分别累计最大键长和最大单项总长，两者可能来自不同条目。
      max_key_len = std::max<uint64_t>(max_key_len, klen);
      max_kv_len = std::max<uint64_t>(max_kv_len, uint64_t(klen) + vlen);
    }
  } catch (buffer::error&) {
    // 长度或内容不完整时终止整批写入。
    throw crimson::osd::invalid_argument{};
  }

  // 等待限制期间将编码缓冲移入回调，避免引用已经离开的局部变量。
  return interruptor::make_interruptible(
    omap_set_errorator::future<store_kv_limits_t>(get_store_kv_limits())
  ).safe_then_interruptible([this, &os, &txn, &osd_op_params, &delta_stats,
                             max_key_len, max_kv_len,
                             to_set_bl=std::move(to_set_bl)](
      store_kv_limits_t limits) mutable -> omap_set_ierrorator::future<> {
    // A store transaction cannot fail, so reject an entry that the
    // store cannot keep here, before the transaction has any of it.
    // 任一键过长就拒绝整批操作，尚未修改对象。
    if (max_key_len > limits.max_omap_key_len) {
      logger().info("omap_set_vals on obj={}: key {} > store limit {}",
                    os.oi.soid, max_key_len, limits.max_omap_key_len);
      return crimson::ct_error::enametoolong::make();
    }
    // 键名合规后仍需验证该键与值合计的字节数。
    if (max_kv_len > limits.max_kv_len) {
      logger().info("omap_set_vals on obj={}: key + value {} > store limit {}",
                    os.oi.soid, max_kv_len, limits.max_kv_len);
      return crimson::ct_error::file_too_large::make();
    }

    // 所有条目通过验证后才补建对象并把整批写入事务。
    maybe_create_new_object(os, txn, delta_stats);
    txn.omap_setkeys(coll->get_cid(), ghobject_t{os.oi.soid}, to_set_bl);
    // 键值修改使原 OMAP 不再干净。
    osd_op_params.clean_regions.mark_omap_dirty();
    delta_stats.num_wr++;
    // 流量按编码后的整批长度折算为 KiB。
    delta_stats.num_wr_kb += shift_round_up(to_set_bl.length(), 10);
    // 仅首次设置 OMAP 标志时增加具有 OMAP 的对象数。
    if (!os.oi.is_omap()) {
      os.oi.set_flag(object_info_t::FLAG_OMAP);
      delta_stats.num_objects_omap++;
    }
    // 批量更新后旧摘要不能再用于验证。
    os.oi.clear_omap_digest();
    return omap_set_ierrorator::future<>(seastar::now());
  });
}

// 校验并替换整个 OMAP 头部，维护对象标志和摘要。
PGBackend::omap_set_ierrorator::future<>
PGBackend::omap_set_header(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  // 先异步取得存储对头部的独立长度限制。
  return interruptor::make_interruptible(
    omap_set_errorator::future<store_kv_limits_t>(get_store_kv_limits())
  ).safe_then_interruptible([this, &os, &osd_op, &txn, &osd_op_params,
                             &delta_stats](
      store_kv_limits_t limits) -> omap_set_ierrorator::future<> {
    // A store transaction cannot fail, so reject a header that the
    // store cannot keep here.
    // 头部超过字节上限时拒绝写入，不改变目标对象。
    if (osd_op.indata.length() > limits.max_omap_header_len) {
      logger().info("omap_set_header on obj={}: header {} > store limit {}",
                    os.oi.soid, osd_op.indata.length(),
                    limits.max_omap_header_len);
      return crimson::ct_error::file_too_large::make();
    }
    // 允许只写头部就创建对象，随后将原始载荷排入事务。
    maybe_create_new_object(os, txn, delta_stats);
    txn.omap_setheader(coll->get_cid(), ghobject_t{os.oi.soid}, osd_op.indata);
    // 标记 OMAP 已修改并计一次写。
    osd_op_params.clean_regions.mark_omap_dirty();
    delta_stats.num_wr++;
    // 仅有头部也算具有 OMAP，重复设置不重复计数。
    if (!os.oi.is_omap()) {
      os.oi.set_flag(object_info_t::FLAG_OMAP);
      delta_stats.num_objects_omap++;
    }
    // 头部变更同样使原 OMAP 摘要失效。
    os.oi.clear_omap_digest();
    return omap_set_ierrorator::future<>(seastar::now());
  });
}

// 按键区间排入范围删除，保留对象的 OMAP 标志。
PGBackend::omap_remove_iertr::future<>
PGBackend::omap_remove_range(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats)
{
  // 无可见对象时不执行范围删除。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  std::string key_begin, key_end;
  try {
    auto p = osd_op.indata.cbegin();
    // 依次取出起始键和结束键交给存储解释。
    decode(key_begin, p);
    decode(key_end, p);
  } catch (buffer::error& e) {
    // 边界编码损坏时在事务变更前退出。
    throw crimson::osd::invalid_argument{};
  }
  // 将范围删除直接记入事务，此路径未像按键删除那样调用脏区标记。
  txn.omap_rmkeyrange(coll->get_cid(), ghobject_t{os.oi.soid}, key_begin, key_end);
  // 删除范围计一次写，并使原摘要失效。
  delta_stats.num_wr++;
  os.oi.clear_omap_digest();
  return omap_remove_iertr::now();
}

// 将待删键集合整体交给事务，不逐键发起查找。
PGBackend::omap_remove_iertr::future<>
PGBackend::omap_remove_key(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t &osd_op_params,
  object_stat_sum_t &delta_stats)
{
  // 目标缺失或已有删除标记时返回对象不存在。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("{}: {} DNE", __func__, os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  ceph::bufferlist to_rm_bl;
  try {
    auto p = osd_op.indata.cbegin();
    // 保留事务接口需要的键集合编码。
    decode_str_set_to_bl(p, &to_rm_bl);
  } catch (buffer::error& e) {
    // 输入不能还原为键集合时拒绝本次删除。
    throw crimson::osd::invalid_argument{};
  }
  // 批量排入删除并标记 OMAP 需要更新。
  txn.omap_rmkeys(coll->get_cid(), ghobject_t{os.oi.soid}, to_rm_bl);
  osd_op_params.clean_regions.mark_omap_dirty();
  delta_stats.num_wr++;
  // 即使不知道实际删掉多少键也撤销旧摘要。
  os.oi.clear_omap_digest();
  return omap_remove_iertr::now();
}

// 清空整个 OMAP，同步撤销对象上的 OMAP 标志。
PGBackend::omap_clear_iertr::future<>
PGBackend::omap_clear(
  ObjectState& os,
  OSDOp& osd_op,
  ceph::os::Transaction& txn,
  osd_op_params_t& osd_op_params,
  object_stat_sum_t& delta_stats)
{
  // 先区分不存在的对象和没有 OMAP 的可见对象。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("object does not exist: {}", os.oi.soid);
    return crimson::ct_error::enoent::make();
  }
  // 已无 OMAP 时成功返回，避免重复扣减对象数。
  if (!os.oi.is_omap()) {
    return omap_clear_ertr::now();
  }
  // 清空操作随事务提交，并将 OMAP 标为已修改。
  txn.omap_clear(coll->get_cid(), ghobject_t{os.oi.soid});
  osd_op_params.clean_regions.mark_omap_dirty();
  delta_stats.num_wr++;
  // 清掉摘要和存在标志，减少持有 OMAP 的对象计数。
  os.oi.clear_omap_digest();
  os.oi.clear_flag(object_info_t::FLAG_OMAP);
  delta_stats.num_objects_omap--;
  return omap_clear_ertr::now();
}

// 按物理标识查询存储状态，与客户端从对象信息取得的逻辑大小分开。
PGBackend::store_stat_iertr::future<struct stat>
PGBackend::stat(
  CollectionRef c,
  const ghobject_t& oid) const
{
  // 按指定集合和代际定位对象，查询标志固定为零。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::stat>(
    store, c, oid, 0);
}

// 返回指定字节范围内的区间表，键是起点，值是长度。
PGBackend::read_errorator::future<std::map<uint64_t, uint64_t>>
PGBackend::fiemap(
  CollectionRef c,
  const ghobject_t& oid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags)
{
  // 转发偏移和长度时固定传零标志，这里没有使用 op_flags。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::fiemap>(
    store, c, oid, off, len, 0);
}

// 将旧式 TMAP 载荷规范化后作为整对象内容写回。
PGBackend::write_iertr::future<> PGBackend::tmapput(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats,
  osd_op_params_t& osd_op_params)
{
  logger().debug("PGBackend::tmapput: {}", os.oi.soid);
  // 先让公共辅助函数解析并整理输入。
  auto ret = crimson::common::do_tmap_put(osd_op.indata.cbegin());
  // 编码不合法时返回参数错误，不排入任何写。
  if (!ret.has_value()) {
    logger().debug("PGBackend::tmapup: {}, ret={}", os.oi.soid, ret.error());
    ceph_assert(ret.error() == -EINVAL);
    return crimson::ct_error::invarg::make();
  } else {
    auto bl = std::move(ret.value());
    // 以零标志走整写路径，统一更新摘要、大小和修改范围。
    return _writefull(
      os,
      std::move(bl),
      txn,
      osd_op_params,
      delta_stats,
      0);
  }
}

// 先读取整个旧式映射，在内存应用更新后再整体替换。
PGBackend::tmapup_iertr::future<> PGBackend::tmapup(
  ObjectState& os,
  const OSDOp& osd_op,
  ceph::os::Transaction& txn,
  object_stat_sum_t& delta_stats,
  osd_op_params_t& osd_op_params)
{
  logger().debug("PGBackend::tmapup: {}", os.oi.soid);
  return PGBackend::write_iertr::now(
  ).si_then([this, &os] {
    // 以对象当前逻辑大小为读取长度，从零偏移取原内容。
    return _read(os.oi.soid, os.oi.size, 0, os.oi.size, 0);
  }).handle_error_interruptible(
    // 对象缺失时以空缓冲为初始内容，允许更新命令创建键。
    crimson::ct_error::enoent::handle([](auto &) {
      return seastar::make_ready_future<bufferlist>();
    }),
    PGBackend::write_iertr::pass_further{},
    // 超出可传播错误集合的读失败触发断言。
    crimson::ct_error::assert_all(
      "read error in mutate_object_contents of {}", os.oi.soid)).si_then([this, &os, &osd_op, &txn,
	     &delta_stats, &osd_op_params]
	    (auto &&bl) mutable -> PGBackend::tmapup_iertr::future<> {
    // 把旧内容移交给更新函数，按输入指令生成完整新映射。
    auto result = crimson::common::do_tmap_up(
      osd_op.indata.cbegin(),
      std::move(bl));
    // 更新失败时不写回部分结果。
    if (!result.has_value()) {
      int ret = result.error();
      logger().debug("PGBackend::tmapup: {}, ret={}", os.oi.soid, ret);
      // 区分键已存在、键不存在和指令无效，分别返回对应错误。
      switch (ret) {
      case -EEXIST:
	return crimson::ct_error::eexist::make();
      case -ENOENT:
	return crimson::ct_error::enoent::make();
      case -EINVAL:
	return crimson::ct_error::invarg::make();
      default:
	// 辅助函数返回未约定的错误时触发断言。
	ceph_assert(0 == "impossible error");
	return crimson::ct_error::invarg::make();
      }
    }

    logger().debug(
      "PGBackend::tmapup: {}, result.value.length()={}, ret=0",
      os.oi.soid, result.value().length());
    // 只有全部更新成功才排入整对象替换。
    return _writefull(
      os,
      result.value(),
      txn,
      osd_op_params,
      delta_stats,
      0);
  });
}

// 从对象数据区读取完整 TMAP 编码，无需遍历 OMAP。
PGBackend::read_ierrorator::future<> PGBackend::tmapget(
  const ObjectState& os,
  OSDOp& osd_op,
  object_stat_sum_t& delta_stats)
{
  logger().debug("PGBackend::tmapget: {}", os.oi.soid);
  const auto& oi = os.oi;
  logger().debug("PGBackend::tmapget: read {} 0~{}", oi.soid, oi.size);
  // 缺失或已删除时返回 ENOENT，与更新时允许空初值不同。
  if (!os.exists || os.oi.is_whiteout()) {
    logger().debug("PGBackend::tmapget: {} DNE", os.oi.soid);
    return crimson::ct_error::enoent::make();
  }

  // 读取整个逻辑对象，成功后直接交付原始编码。
  return _read(oi.soid, os.oi.size, 0, oi.size, 0).safe_then_interruptible_tuple(
    [&delta_stats, &osd_op](auto&& bl) -> read_errorator::future<> {
      logger().debug("PGBackend::tmapget: data length: {}", bl.length());
      // 以实际读回长度填写子操作结果并累计读次数和 KiB。
      osd_op.op.extent.length = bl.length();
      osd_op.rval = 0;
      delta_stats.num_rd++;
      delta_stats.num_rd_kb += shift_round_up(bl.length(), 10);
      // 把缓冲区所有权交给回复。
      osd_op.outdata = std::move(bl);
      return read_errorator::now();
    }, crimson::ct_error::input_output_error::handle([] {
      // 底层 EIO 映射为对象损坏，其余错误继续传播。
      return read_errorator::future<>{crimson::ct_error::object_corrupted::make()};
    }),
    read_errorator::pass_further{});
}

// 将对象信息与头对象的快照集放入同一事务，可选保留编码结果供缓存更新。
void PGBackend::set_metadata(
  const hobject_t &obj,
  object_info_t &oi,
  const SnapSet *ss /* non-null iff head */,
  ceph::os::Transaction& txn,
  pending_meta_attrs_t* pending_attrs)
{
  // 只有头对象必须携带快照集，克隆不能重复存放。
  ceph_assert((obj.is_head() && ss) || (!obj.is_head() && !ss));
  {
    ceph::bufferlist bv;
    // 用完整特性集编码对象信息，再作为内部属性写入。
    oi.encode(bv, CEPH_FEATURES_ALL);
    txn.setattr(coll->get_cid(), ghobject_t{obj}, OI_ATTR, bv);
    // 调用方启用快速更新时复用相同编码，提交阶段无需重新解析事务。
    if (pending_attrs) {
      pending_attrs->oi = std::move(bv);
    }
  }
  // 克隆跳过此段，快照关系由头对象统一维护。
  if (ss) {
    ceph::bufferlist bss;
    // 把快照集编码成独立属性，与对象信息一起提交。
    encode(*ss, bss);
    txn.setattr(coll->get_cid(), ghobject_t{obj}, SS_ATTR, bss);
    // 快速路径还需保留这份快照集编码供属性缓存使用。
    if (pending_attrs) {
      pending_attrs->ss = std::move(bss);
    }
  }
}

// 写前保存旧版本，同时避免克隆独立维护快照集。
void PGBackend::clone_for_write(
  const hobject_t &from,
  const hobject_t &to,
  ceph::os::Transaction &txn)
{
  // See OpsExecuter::execute_clone documentation
  // 先在事务中克隆原对象及其属性，保留修改前的内容。
  txn.clone(coll->get_cid(), ghobject_t{from}, ghobject_t{to});
  // 克隆也复制了头对象的快照集，必须随后从目标移除该属性。
  txn.rmattr(coll->get_cid(), ghobject_t{to}, SS_ATTR);
}

}
