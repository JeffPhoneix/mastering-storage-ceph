// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_SCRUB_TYPES_H
#define CEPH_SCRUB_TYPES_H

#include <cstdint>
#include <map>
#include <vector>

#include <fmt/ranges.h>

#include "include/buffer.h"
#include "include/types.h" // for epoch_t
#include "osd/osd_types.h"

// wrappers around scrub types to offer the necessary bits other than
// the minimal set that the lirados requires
// 用公共对象字段承载扫描标识，包装层只补充构造和编解码行为。
struct object_id_wrapper : public librados::object_id_t {
  // 保留显式定位键及快照号，避免把同名克隆归到头对象。
  explicit object_id_wrapper(const hobject_t& hoid)
    : object_id_t{hoid.oid.name, hoid.nspace, hoid.get_key(), hoid.snap}
  {}
  // 将完整标识追加到报告缓冲区。
  void encode(ceph::buffer::list& bl) const;
  // 从当前游标读出标识并推进到本段末尾。
  void decode(ceph::buffer::list::const_iterator& bl);
};

WRITE_CLASS_ENCODER(object_id_wrapper)

namespace librados {
// 让公共结构中的对象成员直接接收解码结果。
inline void decode(object_id_t& obj, ceph::buffer::list::const_iterator& bp) {
  reinterpret_cast<object_id_wrapper&>(obj).decode(bp);
}
}

// 将 OSD 与分片编号组合为报告明细的键。
struct osd_shard_wrapper : public librados::osd_shard_t {
  // 依次写入节点和分片编号。
  void encode(ceph::buffer::list& bl) const;
  // 从映射项的键部分还原来源。
  void decode(ceph::buffer::list::const_iterator& bp);
};

WRITE_CLASS_ENCODER(osd_shard_wrapper)

namespace librados {
  // 供通用映射解码器填充公共键类型。
  inline void decode(librados::osd_shard_t& shard, ceph::buffer::list::const_iterator& bp) {
    reinterpret_cast<osd_shard_wrapper&>(shard).decode(bp);
  }
}

// 在单个分片上累积错误位，彼此独立的故障可以共存。
struct shard_info_wrapper : public librados::shard_info_t {
public:
  // 先建立空报告，允许在取得扫描对象前记录错误。
  shard_info_wrapper() = default;
  // 已有扫描条目时直接提取本分片证据。
  explicit shard_info_wrapper(const ScrubMap::object& object) {
    set_object(object);
  }
  // 覆盖属性和大小，仅更新扫描表中有效的摘要。
  void set_object(const ScrubMap::object& object);
  // 标记扫描表中缺少对象，编码时随之省略扫描内容。
  void set_missing() {
    errors |= err_t::SHARD_MISSING;
  }
  // 实测 OMAP 摘要与对象信息中的记录不符。
  void set_omap_digest_mismatch_info() {
    errors |= err_t::OMAP_DIGEST_MISMATCH_INFO;
  }
  // 实测字节数与权威对象信息换算出的落盘大小不符。
  void set_size_mismatch_info() {
    errors |= err_t::SIZE_MISMATCH_INFO;
  }
  // 实测数据摘要与对象信息不符，后续可单独撤销此位。
  void set_data_digest_mismatch_info() {
    errors |= err_t::DATA_DIGEST_MISMATCH_INFO;
  }
  // 记录读取内容失败，避免将读失败误判成对象缺失。
  void set_read_error() {
    errors |= err_t::SHARD_READ_ERR;
  }
  // 对象状态查询失败与读取内容失败分别计位。
  void set_stat_error() {
    errors |= err_t::SHARD_STAT_ERR;
  }
  // 记录纠删码分片的哈希校验失败。
  void set_ec_hash_mismatch() {
    errors |= err_t::SHARD_EC_HASH_MISMATCH;
  }
  // 标记纠删码布局下的分片长度异常。
  void set_ec_size_mismatch() {
    errors |= err_t::SHARD_EC_SIZE_MISMATCH;
  }
  // 缺少对象信息属性时无法以该信息作为比较依据。
  void set_info_missing() {
    errors |= err_t::INFO_MISSING;
  }
  // 属性解码失败或其中的对象身份不符都可触发此位。
  void set_info_corrupted() {
    errors |= err_t::INFO_CORRUPTED;
  }
  // 标记应携带快照集的分片缺少相应属性。
  void set_snapset_missing() {
    errors |= err_t::SNAPSET_MISSING;
  }
  // 快照集属性存在但解析失败。
  void set_snapset_corrupted() {
    errors |= err_t::SNAPSET_CORRUPTED;
  }
  // 用候选分片自己的对象信息检查大小，区别于与权威信息比较。
  void set_obj_size_info_mismatch() {
    errors |= err_t::OBJ_SIZE_INFO_MISMATCH;
  }
  // 标记缺失纠删码校验所需的哈希信息。
  void set_hinfo_missing() {
    errors |= err_t::HINFO_MISSING;
  }
  // 标记已有哈希信息无法正常解析。
  void set_hinfo_corrupted() {
    errors |= err_t::HINFO_CORRUPTED;
  }
  // 副本摘要一致时，修复路径还要求权威分片只有这一项错误。
  bool only_data_digest_mismatch_info() const {
    return errors == err_t::DATA_DIGEST_MISMATCH_INFO;
  }
  // 安排修正摘要后只撤销对应错误位，此时修正尚未落盘。
  void clear_data_digest_mismatch_info() {
    errors &= ~err_t::DATA_DIGEST_MISMATCH_INFO;
  }
  // 按缺失位选择仅写公共字段或追加完整证据。
  void encode(ceph::buffer::list& bl) const;
  // 解码时先恢复错误掩码，再判断是否读取属性。
  void decode(ceph::buffer::list::const_iterator& bp);
};

WRITE_CLASS_ENCODER(shard_info_wrapper)

namespace librados {
  // 直接向公共分片值解码，供对象报告的映射使用。
  inline void decode(librados::shard_info_t& shard,
		     ceph::buffer::list::const_iterator& bp) {
    reinterpret_cast<shard_info_wrapper&>(shard).decode(bp);
  }
}

// 将跨分片的差异与各分片自身的错误分开记录。
struct inconsistent_obj_wrapper : librados::inconsistent_obj_t {
  // 为结果库读取已有报告提供解码目标。
  inconsistent_obj_wrapper() = default;
  // 新建报告时只需内部对象标识，版本在选取权威信息后填写。
  explicit inconsistent_obj_wrapper(const hobject_t& hoid);

  // 只合并对象级错误，分片明细另行添加。
  void merge(obj_err_t other) {
    errors |= other.errors;
  }

  // 标记不同分片的对象信息存在差异。
  void set_object_info_inconsistency() {
    errors |= obj_err_t::OBJECT_INFO_INCONSISTENCY;
  }
  // 各份扫描结果的 OMAP 摘要不一致。
  void set_omap_digest_mismatch() {
    errors |= obj_err_t::OMAP_DIGEST_MISMATCH;
  }
  // 分片间的数据摘要差异独立于单片与元数据的差异。
  void set_data_digest_mismatch() {
    errors |= obj_err_t::DATA_DIGEST_MISMATCH;
  }
  // 标记候选大小与权威分片大小不同。
  void set_size_mismatch() {
    errors |= obj_err_t::SIZE_MISMATCH;
  }
  // 同名属性存在但值不同。
  void set_attr_value_mismatch() {
    errors |= obj_err_t::ATTR_VALUE_MISMATCH;
  }
  // 属性键集合不同，无法逐一比较所有值。
  void set_attr_name_mismatch() {
    errors |= obj_err_t::ATTR_NAME_MISMATCH;
  }
  // 标记分片间的快照集记录不同。
  void set_snapset_inconsistency() {
    errors |= obj_err_t::SNAPSET_INCONSISTENCY;
  }
  // 标记分片间的纠删码哈希信息不同。
  void set_hinfo_inconsistency() {
    errors |= obj_err_t::HINFO_INCONSISTENCY;
  }
  // 标记对象超过允许的大小上限。
  void set_size_too_large() {
    errors |= obj_err_t::SIZE_TOO_LARGE;
  }
  // 追加一个来源的明细并累计分片错误掩码。
  void add_shard(const pg_shard_t& pgs, const shard_info_wrapper& shard);
  // 无权威来源时补全每份扫描表对应的明细，并累加调用方的两类计数。
  void set_auth_missing(const hobject_t& hoid,
                        const std::map<pg_shard_t, ScrubMap>&,
			std::map<pg_shard_t, shard_info_wrapper>&,
			int &shallow_errors, int &deep_errors,
			const pg_shard_t &primary);
  // 记录权威对象的用户版本，未选出权威来源时调用方传零。
  void set_version(uint64_t ver) { version = ver; }
  // 把一条对象报告追加到已有缓冲区。
  void encode(ceph::buffer::list& bl) const;
  // 返回独立编码值供结果库按键暂存。
  ceph::buffer::list encode() const;
  // 拒绝早于版本二的对象报告。
  void decode(ceph::buffer::list::const_iterator& bp);
};

WRITE_CLASS_ENCODER(inconsistent_obj_wrapper)

// 允许客户端将记录直接解入公共对象报告。
inline void decode(librados::inconsistent_obj_t& obj,
		   ceph::buffer::list::const_iterator& bp) {
  reinterpret_cast<inconsistent_obj_wrapper&>(obj).decode(bp);
}

// 汇集头对象与克隆之间的快照集异常，分别保留多出和缺少的编号。
struct inconsistent_snapset_wrapper : public librados::inconsistent_snapset_t {
  // 默认实例用于读取已有快照集报告。
  inconsistent_snapset_wrapper() = default;
  // 用发起检查的对象标识关联报告。
  explicit inconsistent_snapset_wrapper(const hobject_t& head);
  // 对已找到的克隆记录缺少头对象的事实。
  void set_headless();
  // soid claims that it is a head or a snapdir, but its SS_ATTR
  // is missing.
  // 标记缺少预期的快照集属性。
  void set_snapset_missing();
  // 标记检查所需的对象信息不可用。
  void set_info_missing();
  // 标记取得的快照集属性无法解码。
  void set_snapset_corrupted();
  // 保留对象信息解析失败的原因。
  void set_info_corrupted();
  // snapset with missing clone
  // 追加预期存在却没有找到的快照号。
  void set_clone_missing(snapid_t);
  // Clones that are there
  // 追加扫描多出的克隆编号。
  void set_clone(snapid_t);
  // the snapset is not consistent with itself
  // 记录快照集本身的约束冲突。
  void set_snapset_error();
  // 记录大小或克隆重叠范围不一致。
  void set_size_mismatch();

  // 追加版本化报告及原始快照集内容。
  void encode(ceph::buffer::list& bl) const;
  // 返回可按键存入快照集结果库的缓冲列表。
  ceph::buffer::list encode() const;
  // 允许读取没有原始属性字段的版本一记录。
  void decode(ceph::buffer::list::const_iterator& bp);
};

WRITE_CLASS_ENCODER(inconsistent_snapset_wrapper)

namespace librados {
  // 让客户端的公共快照集类型复用同一解码路径。
  inline void decode(librados::inconsistent_snapset_t& snapset,
		     ceph::buffer::list::const_iterator& bp) {
    reinterpret_cast<inconsistent_snapset_wrapper&>(snapset).decode(bp);
  }
}

// 客户端与主 PG 之间一次扫描错误分页查询的输入。
struct scrub_ls_arg_t {
  // 首次可传零，续查时非零值必须匹配当前 PG 区间起始纪元。
  uint32_t interval;
  // 零查询对象错误，非零查询快照集错误。
  uint32_t get_snapsets;
  // 从该对象之后继续，线上只传名称、命名空间和快照号。
  librados::object_id_t start_after;
  // 限制本页记录条数，不限制编码后的字节数。
  uint64_t max_return;
  // 将请求追加到扫描查询操作的输入列表。
  void encode(ceph::buffer::list& bl) const;
  // 解码查询参数，区间有效性留给主 PG 判断。
  void decode(ceph::buffer::list::const_iterator& bl);
};

WRITE_CLASS_ENCODER(scrub_ls_arg_t);

// 分页响应只携带区间和记录，由请求上下文决定解码类型。
struct scrub_ls_result_t {
  // 成功查询时返回当前区间起始纪元，供续页使用。
  epoch_t interval;
  // 每个列表承载一条对象或快照集报告。
  std::vector<ceph::buffer::list> vals;
  // 把整页记录写入操作输出。
  void encode(ceph::buffer::list& bl) const;
  // 先恢复外层列表，调用方再逐项解码。
  void decode(ceph::buffer::list::const_iterator& bl);
};

WRITE_CLASS_ENCODER(scrub_ls_result_t);

template <>
struct fmt::formatter<librados::object_id_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const auto &oid, FormatContext& ctx) const
  {
    return fmt::format_to(ctx.out(), "{}/{}/{}", oid.locator, oid.nspace, oid.name);
  }
};

template <>
struct fmt::formatter<librados::err_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const auto &err, FormatContext& ctx) const
  {
    bool first = true;
#define F(FLAG_NAME)					\
    if (err.errors & librados::err_t::FLAG_NAME) {	\
      if (!first) {					\
	fmt::format_to(ctx.out(), "|");			\
      } else {						\
	first = false;					\
      }							\
      fmt::format_to(ctx.out(), #FLAG_NAME);		\
    }
    F(SHARD_MISSING);
    F(SHARD_STAT_ERR);
    F(SHARD_READ_ERR);
    F(DATA_DIGEST_MISMATCH_INFO);
    F(OMAP_DIGEST_MISMATCH_INFO);
    F(SIZE_MISMATCH_INFO);
    F(SHARD_EC_HASH_MISMATCH);
    F(SHARD_EC_SIZE_MISMATCH);
    F(INFO_MISSING);
    F(INFO_CORRUPTED);
    F(SNAPSET_MISSING);
    F(SNAPSET_CORRUPTED);
    F(OBJ_SIZE_INFO_MISMATCH);
    F(HINFO_MISSING);
    F(HINFO_CORRUPTED);
#undef F
    return ctx.out();
  }
};

template <>
struct fmt::formatter<librados::shard_info_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const auto &err, FormatContext& ctx) const
  {
    return fmt::format_to(
      ctx.out(),
      "shard_info_t(error: {}, "
      "size: {}, "
      "omap_digest_present: {}, "
      "omap_digest: {}, "
      "data_digest_present: {}, "
      "data_digest: {}, "
      "selected_io: {}, "
      "primary: {})",
      static_cast<librados::err_t>(err),
      err.size,
      err.omap_digest_present,
      err.omap_digest,
      err.data_digest_present,
      err.data_digest,
      err.selected_oi,
      err.primary);
  }
};

template <>
struct fmt::formatter<shard_info_wrapper> :
  fmt::formatter<librados::shard_info_t> {};

template <>
struct fmt::formatter<librados::obj_err_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const auto &err, FormatContext& ctx) const
  {
    bool first = true;
#define F(FLAG_NAME)					\
    if (err.errors & librados::obj_err_t::FLAG_NAME) {	\
      if (!first) {					\
	fmt::format_to(ctx.out(), "|");			\
      } else {						\
	first = false;					\
      }							\
      fmt::format_to(ctx.out(), #FLAG_NAME);		\
    }
    F(OBJECT_INFO_INCONSISTENCY);
    F(DATA_DIGEST_MISMATCH);
    F(OMAP_DIGEST_MISMATCH);
    F(SIZE_MISMATCH);
    F(ATTR_VALUE_MISMATCH);
    F(ATTR_NAME_MISMATCH);
    F(SNAPSET_INCONSISTENCY);
    F(HINFO_INCONSISTENCY);
    F(SIZE_TOO_LARGE);
#undef F
    return ctx.out();
  }
};

template <>
struct fmt::formatter<librados::osd_shard_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const auto &shard, FormatContext& ctx) const
  {
    return fmt::format_to(
      ctx.out(),
      "osd_shard_t(osd: {}, shard: {})",
      shard.osd, shard.shard);
  }
};

template <>
struct fmt::formatter<librados::inconsistent_obj_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const auto &err, FormatContext& ctx) const
  {
    return fmt::format_to(
      ctx.out(),
      "inconsistent_obj_t(error: {}, "
      "object: {}, "
      "version: {}, "
      "shards: {}, "
      "union_shards: {})",
      static_cast<librados::obj_err_t>(err),
      err.object,
      err.version,
      err.shards,
      err.union_shards);
  }
};

template <>
struct fmt::formatter<inconsistent_obj_wrapper> :
  fmt::formatter<librados::inconsistent_obj_t> {};

template <>
struct fmt::formatter<librados::inconsistent_snapset_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const auto &err, FormatContext& ctx) const
  {
    fmt::format_to(ctx.out(), "inconsistent_snapset_t(errors: ");
    bool first = true;
#define F(FLAG_NAME)							\
    if (err.errors & librados::inconsistent_snapset_t::FLAG_NAME) {	\
      if (!first) {							\
	fmt::format_to(ctx.out(), "|");					\
      } else {								\
	first = false;							\
      }									\
      fmt::format_to(ctx.out(), #FLAG_NAME);				\
    }
    F(SNAPSET_MISSING);
    F(SNAPSET_CORRUPTED);
    F(CLONE_MISSING);
    F(SNAP_ERROR);
    F(HEAD_MISMATCH);
    F(HEADLESS_CLONE);
    F(SIZE_MISMATCH);
    F(OI_MISSING);
    F(INFO_MISSING);
    F(OI_CORRUPTED);
    F(INFO_CORRUPTED);
    F(EXTRA_CLONES);
#undef F
    return fmt::format_to(
      ctx.out(),
      ", object: {}, clones: {}, missing: {}",
      err.object, err.clones, err.missing);
  }
};

template <>
struct fmt::formatter<inconsistent_snapset_wrapper> :
  fmt::formatter<librados::inconsistent_snapset_t> {};

#endif
