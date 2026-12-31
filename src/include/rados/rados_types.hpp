#ifndef CEPH_RADOS_TYPES_HPP
#define CEPH_RADOS_TYPES_HPP

#include <map>
#include <utility>
#include <vector>
#include <stdint.h>
#include <string>

#include "buffer.h"
#include "rados_types.h"

namespace librados {

// 快照编号还保留两个特殊值，调用方可用它们选择对象头或快照目录。
typedef uint64_t snap_t;

enum {
  // 指向当前可写版本，列举克隆时也用它标识对象头。
  SNAP_HEAD = (uint64_t)(-2),
  // 列举对象的快照关系时将读视图切到快照目录。
  SNAP_DIR = (uint64_t)(-1)
};

// 多个快照可共享同一份克隆，列举结果按克隆分组。
struct clone_info_t {
  // 标识这份克隆，对象头条目使用 SNAP_HEAD。
  snap_t cloneid;
  // 按编号升序列出读取时会落到此克隆的快照。
  std::vector<snap_t> snaps;          // ascending
  // 每个数对记录与相邻较新版本共享的区间，依次为字节偏移和长度。
  std::vector< std::pair<uint64_t,uint64_t> > overlap;  // with next newest
  // 该版本的逻辑字节数，包含与其他版本共享的部分。
  uint64_t size;
  // 先清零标量，解码时再从对应克隆条目填入。
  clone_info_t() : cloneid(0), size(0) {}
};

// 一次列举同时返回克隆关系和对象见过的最新快照序号。
struct snap_set_t {
  // 按克隆编号升序排列，返回对象头时它排在最后。
  std::vector<clone_info_t> clones;   // ascending
  // 取自响应的序号，不能用当前克隆数推算。
  snap_t seq;   // newest snapid seen by the object
  // 未填入响应时序号从零开始。
  snap_set_t() : seq(0) {}
};

// 巡检分页用这四项重建上一条记录的键，存储池由查询的 PG 提供。
struct object_id_t {
  // 名称为空时从首条开始，否则从指定键之后继续。
  std::string name;
  // 区分同一存储池内名称相同的对象。
  std::string nspace;
  // 保留原对象的定位键，续页时与名称一起参与构造索引键。
  std::string locator;
  // 区分对象头和快照版本，默认零与 SNAP_HEAD 取值不同。
  snap_t snap = 0;
  // 默认构造留下空名称，可直接作为首轮查询的起点。
  object_id_t() = default;
  // 从巡检对象复制完整标识，返回结果无需借用源对象的字符串。
  object_id_t(const std::string& name,
              const std::string& nspace,
              const std::string& locator,
              snap_t snap)
    : name(name),
      nspace(nspace),
      locator(locator),
      snap(snap)
  {}
};

// 每个分片独立累计错误，旧的 OI 和 SS 名称与对应的新名称共用位值。
struct err_t {
  // 各位可同时置位，解码时必须沿用原编号。
  enum : uint64_t {
    // 预期的分片没有对应对象记录。
    SHARD_MISSING        = 1 << 1,
    // 读取分片状态失败，不能据此认定对象缺失。
    SHARD_STAT_ERR       = 1 << 2,
    // 深度巡检读取对象内容时遇到错误。
    SHARD_READ_ERR       = 1 << 3,
    // 实算数据摘要与对象信息中记录的摘要不同。
    DATA_DIGEST_MISMATCH_OI = 1 << 9,   // Old
    DATA_DIGEST_MISMATCH_INFO = 1 << 9,
    // OMAP 内容的摘要与对象信息不符。
    OMAP_DIGEST_MISMATCH_OI = 1 << 10,  // Old
    OMAP_DIGEST_MISMATCH_INFO = 1 << 10,
    // 实际大小与按权威对象信息换算的分片大小不同。
    SIZE_MISMATCH_OI        = 1 << 11,  // Old
    SIZE_MISMATCH_INFO        = 1 << 11,
    // 纠删码分片的内容校验未通过。
    SHARD_EC_HASH_MISMATCH  = 1 << 12,
    // 纠删码分片未通过长度检查。
    SHARD_EC_SIZE_MISMATCH  = 1 << 13,
    // 没有找到用于判定版本的对象信息。
    OI_ATTR_MISSING         = 1 << 14, // Old
    INFO_MISSING         = 1 << 14,
    // 存在对象信息但无法正确解析或与对象标识不符。
    OI_ATTR_CORRUPTED       = 1 << 15, // Old
    INFO_CORRUPTED       = 1 << 15,
    // 缺少记录克隆关系的快照集。
    SS_ATTR_MISSING         = 1 << 16, // Old
    SNAPSET_MISSING         = 1 << 16,
    // 快照集存在但内容无效。
    SS_ATTR_CORRUPTED       = 1 << 17, // Old
    SNAPSET_CORRUPTED       = 1 << 17,
    // 选择权威分片时，实测大小与该分片自身的对象信息不符。
    OBJ_SIZE_OI_MISMATCH      = 1 << 18, // Old
    OBJ_SIZE_INFO_MISMATCH      = 1 << 18,
    // 缺少纠删码校验所需的哈希信息。
    HINFO_MISSING         = 1 << 19,
    // 已有哈希信息无法正常解析。
    HINFO_CORRUPTED       = 1 << 20
    // When adding more here add to either SHALLOW_ERRORS or DEEP_ERRORS
  };
  // 零表示尚未记录错误，后续检查按位合并结果。
  uint64_t errors = 0;
  // 只靠分片状态和元数据即可发现的错误归入浅层集合。
  static constexpr uint64_t SHALLOW_ERRORS = SHARD_MISSING|SHARD_STAT_ERR|SIZE_MISMATCH_INFO|INFO_MISSING|INFO_CORRUPTED|SNAPSET_MISSING|SNAPSET_CORRUPTED|OBJ_SIZE_INFO_MISMATCH|HINFO_MISSING|HINFO_CORRUPTED;
  // 读取内容或核对摘要才能发现的错误归入深层集合。
  static constexpr uint64_t DEEP_ERRORS = SHARD_READ_ERR|DATA_DIGEST_MISMATCH_INFO|OMAP_DIGEST_MISMATCH_INFO|SHARD_EC_HASH_MISMATCH|SHARD_EC_SIZE_MISMATCH;
  // 检查巡检记录中是否缺少预期分片。
  bool has_shard_missing() const {
    return errors & SHARD_MISSING;
  }
  // 区分状态获取失败与后续内容读取失败。
  bool has_stat_error() const {
    return errors & SHARD_STAT_ERR;
  }
  // 判断深度读取是否出错，即使没有可比摘要也能报告。
  bool has_read_error() const {
    return errors & SHARD_READ_ERR;
  }
  // 旧接口沿用对象信息的数据摘要错误位。
  bool has_data_digest_mismatch_oi() const {   // Compatibility
    return errors & DATA_DIGEST_MISMATCH_OI;
  }
  // 检查本分片数据摘要与对象信息的比较结果。
  bool has_data_digest_mismatch_info() const {
    return errors & DATA_DIGEST_MISMATCH_INFO;
  }
  // 旧接口沿用对象信息的 OMAP 摘要错误位。
  bool has_omap_digest_mismatch_oi() const {   // Compatibility
    return errors & OMAP_DIGEST_MISMATCH_OI;
  }
  // 检查本分片 OMAP 摘要与对象信息的比较结果。
  bool has_omap_digest_mismatch_info() const {
    return errors & OMAP_DIGEST_MISMATCH_INFO;
  }
  // 兼容按 OI 命名的权威大小检查。
  bool has_size_mismatch_oi() const {   // Compatibility
    return errors & SIZE_MISMATCH_OI;
  }
  // 判断分片是否偏离权威对象信息给出的大小。
  bool has_size_mismatch_info() const {
    return errors & SIZE_MISMATCH_INFO;
  }
  // 检查纠删码分片哈希校验结果。
  bool has_ec_hash_error() const {
    return errors & SHARD_EC_HASH_MISMATCH;
  }
  // 单独查询纠删码长度错误，避免混同于哈希错误。
  bool has_ec_size_error() const {
    return errors & SHARD_EC_SIZE_MISMATCH;
  }
  // 旧调用方以 OI 属性名查询对象信息缺失。
  bool has_oi_attr_missing() const {    // Compatibility
    return errors & OI_ATTR_MISSING;
  }
  // 检查分片是否缺少对象信息。
  bool has_info_missing() const {
    return errors & INFO_MISSING;
  }
  // 旧调用方以 OI 属性名查询内容损坏。
  bool has_oi_attr_corrupted() const {	 // Compatibility
    return errors & OI_ATTR_CORRUPTED;
  }
  // 检查分片的对象信息是否无效。
  bool has_info_corrupted() const {
    return errors & INFO_CORRUPTED;
  }
  // 兼容用 SS 属性名查询快照集缺失的调用方。
  bool has_ss_attr_missing() const {	// Compatibility
    return errors & SS_ATTR_MISSING;
  }
  // 判断分片是否缺少快照集。
  bool has_snapset_missing() const {
    return errors & SNAPSET_MISSING;
  }
  // 旧查询入口复用快照集损坏位。
  bool has_ss_attr_corrupted() const {	// Compatibility
    return errors & SS_ATTR_CORRUPTED;
  }
  // 判断分片保存的快照集是否解析失败。
  bool has_snapset_corrupted() const {
    return errors & SNAPSET_CORRUPTED;
  }
  // 任意一位置位即报告该分片有错。
  bool has_errors() const {
    return errors;
  }
  // 只需命中一个浅层错误，允许同时还有深层错误。
  bool has_shallow_errors() const {
    return errors & SHALLOW_ERRORS;
  }
  // 独立检查深层掩码，不因已有浅层错误而跳过。
  bool has_deep_errors() const {
    return errors & DEEP_ERRORS;
  }
  // 旧名称也查询分片自身的大小一致性。
  bool has_obj_size_oi_mismatch() const {   // Compatibility
    return errors & OBJ_SIZE_OI_MISMATCH;
   }
  // 检查分片与自身对象信息的大小差异。
  bool has_obj_size_info_mismatch() const {
    return errors & OBJ_SIZE_INFO_MISMATCH;
  }
  // 判断纠删码哈希信息是否缺失。
  bool has_hinfo_missing() const {
    return errors & HINFO_MISSING;
  }
  // 区分哈希信息损坏与分片数据哈希不符。
  bool has_hinfo_corrupted() const {
    return errors & HINFO_CORRUPTED;
  }
};

// 在分片错误位之外保留参与比较的属性、长度、摘要和角色。
struct shard_info_t : err_t {
  // 按属性名保留巡检时看到的原始二进制值。
  std::map<std::string, ceph::bufferlist> attrs;
  // 分片长度以字节计，尚未取得时使用无符号最大值。
  uint64_t size = -1;
  // 先检查有效位，避免把未计算的 OMAP 摘要当成零。
  bool omap_digest_present = false;
  // 保存巡检返回的 OMAP 摘要值。
  uint32_t omap_digest = 0;
  // 数据摘要与 OMAP 摘要可分别缺省。
  bool data_digest_present = false;
  // 只有前一标志置位时才可参与数据摘要比较。
  uint32_t data_digest = 0;
  // 标明本轮是否选用该分片的对象信息作为比较依据。
  bool selected_oi = false;
  // 标明该分片是否位于主 OSD，与权威信息的选择分开记录。
  bool primary = false;
};

// 以 OSD 和分片号共同标识一份巡检结果。
struct osd_shard_t {
  // 记录承载该分片的 OSD 编号。
  int32_t osd;
  // 纠删码池用分片下标区分各片，副本池保留无分片标记。
  int8_t shard;
};

// 为分片结果映射提供先按 OSD、再按分片号的稳定顺序。
inline bool operator<(const osd_shard_t &lhs, const osd_shard_t &rhs) {
  // 较小的 OSD 编号直接排在前面。
  if (lhs.osd < rhs.osd)
    return true;
  // 编号较大时即使分片号较小也不排在前面。
  else if (lhs.osd > rhs.osd)
    return false;
  else
    // 只有 OSD 相同才需要比较分片号。
    return lhs.shard < rhs.shard;
}

// 对象级错误描述各分片之间的差异以及对象整体限制，另存于分片错误之外。
struct obj_err_t {
  // 这些位只在对象级掩码中解释，与分片掩码的同一位含义不同。
  enum : uint64_t {
    // 分片保存的对象信息彼此不一致。
    OBJECT_INFO_INCONSISTENCY   = 1 << 1,
    // XXX: Can an older rados binary work if these bits stay the same?
    // 不同数据副本的内容校验结果不一致。
    DATA_DIGEST_MISMATCH = 1 << 4,
    // 各副本的 OMAP 摘要不同。
    OMAP_DIGEST_MISMATCH = 1 << 5,
    // 在要求等长的布局中发现分片大小不同。
    SIZE_MISMATCH        = 1 << 6,
    // 同名属性具有不同的值。
    ATTR_VALUE_MISMATCH  = 1 << 7,
    // 分片间缺少对应属性或多出属性。
    ATTR_NAME_MISMATCH    = 1 << 8,
    // 各分片保存的快照集不一致。
    SNAPSET_INCONSISTENCY   = 1 << 9,
    // 分片间的纠删码哈希信息不同。
    HINFO_INCONSISTENCY   = 1 << 10,
    // 巡检发现对象大小超过允许上限。
    SIZE_TOO_LARGE        = 1 << 11,
    // When adding more here add to either SHALLOW_ERRORS or DEEP_ERRORS
  };
  // 只累计对象级错误，分片的并集另存于 union_shards。
  uint64_t errors = 0;
  // 对象属性和大小比较不要求读取完整数据。
  static constexpr uint64_t SHALLOW_ERRORS = OBJECT_INFO_INCONSISTENCY|SIZE_MISMATCH|ATTR_VALUE_MISMATCH
	  |ATTR_NAME_MISMATCH|SNAPSET_INCONSISTENCY|HINFO_INCONSISTENCY|SIZE_TOO_LARGE;
  // 对象级深层比较覆盖数据和 OMAP 两种摘要。
  static constexpr uint64_t DEEP_ERRORS = DATA_DIGEST_MISMATCH|OMAP_DIGEST_MISMATCH;
  // 查询对象信息的跨分片差异。
  bool has_object_info_inconsistency() const {
    return errors & OBJECT_INFO_INCONSISTENCY;
  }
  // 检查对象数据摘要比较是否失败。
  bool has_data_digest_mismatch() const {
    return errors & DATA_DIGEST_MISMATCH;
  }
  // 检查 OMAP 摘要比较是否失败。
  bool has_omap_digest_mismatch() const {
    return errors & OMAP_DIGEST_MISMATCH;
  }
  // 检查要求等长的分片之间是否存在长度差异。
  bool has_size_mismatch() const {
    return errors & SIZE_MISMATCH;
  }
  // 同名属性值不同才命中此项。
  bool has_attr_value_mismatch() const {
    return errors & ATTR_VALUE_MISMATCH;
  }
  // 检查各分片的属性名集合是否有差异。
  bool has_attr_name_mismatch() const {
    return errors & ATTR_NAME_MISMATCH;
  }
  // 筛出至少有一项浅层差异的对象。
  bool has_shallow_errors() const {
    return errors & SHALLOW_ERRORS;
  }
  // 筛出至少有一类摘要不一致的对象。
  bool has_deep_errors() const {
    return errors & DEEP_ERRORS;
  }
  // 检查快照集的跨分片比较结果。
  bool has_snapset_inconsistency() const {
    return errors & SNAPSET_INCONSISTENCY;
  }
  // 判断各分片记录的哈希信息是否存在差异。
  bool has_hinfo_inconsistency() const {
    return errors & HINFO_INCONSISTENCY;
  }
  // 单独报告超过对象大小上限的情况。
  bool has_size_too_large() const {
    return errors & SIZE_TOO_LARGE;
  }
};

// PG 异步查询逐条追加到结果向量，调用方须保留向量和 interval 直到请求完成。
// 中途解码失败会留下已追加的条目，重试同一页前应先排除这部分结果。
struct inconsistent_obj_t : obj_err_t {
  // 默认构造供解码使用，读取版本前须完成填充。
  inconsistent_obj_t() = default;
  // 已知对象时先复制标识，尚未确定权威版本就保留零。
  inconsistent_obj_t(const object_id_t& object)
    : object{object}, version(0)
  {}
  // 续查下一页时可把末项的完整标识传给 start_after。
  object_id_t object;
  // 采用权威对象信息中的用户版本，无法选出权威副本时可为零。
  uint64_t version;  // XXX: Redundant with object info attr
  // 按物理位置查找具体分片的错误和原始属性。
  std::map<osd_shard_t, shard_info_t> shards;
  // 逐片按位或汇总，快速判断某类错误是否至少发生过一次。
  err_t union_shards;
};

// 快照关系单独分页返回，记录克隆缺失、多余和元数据错误。
struct inconsistent_snapset_t {
  // 先构造空记录，再由解码器填充对象和异常列表。
  inconsistent_snapset_t() = default;
  // 从给定标识建立记录，随后可累计多个克隆问题。
  inconsistent_snapset_t(const object_id_t& head)
    : object{head}
  {}
  // 快照关系使用独立位表，旧 OI 名称继续共享原位。
  enum {
    // 没有可供核对的快照集属性。
    SNAPSET_MISSING = 1 << 0,
    // 已有快照集无法正确解析。
    SNAPSET_CORRUPTED = 1 << 1,
    // 快照集声明的克隆未找到。
    CLONE_MISSING  = 1 << 2,
    // 例如快照集已列出克隆，序号却仍为零。
    SNAP_ERROR  = 1 << 3,
    // 保留旧编号，兼容查询固定返回假。
    HEAD_MISMATCH  = 1 << 4,  // Unused
    // 遇到预期之外的克隆，对象头存在但快照集不可读时也可能置位。
    HEADLESS_CLONE = 1 << 5,
    // 克隆大小或相关区间未通过检查。
    SIZE_MISMATCH  = 1 << 6,
    // 缺少用于核对对象状态的对象信息。
    OI_MISSING   = 1 << 7,    // Old
    INFO_MISSING   = 1 << 7,
    // 对象信息存在但已损坏。
    OI_CORRUPTED = 1 << 8,    // Old
    INFO_CORRUPTED = 1 << 8,
    // 实际找到的克隆超出快照集记录。
    EXTRA_CLONES = 1 << 9,
  };
  // 同一条记录允许同时报告缺失和多余的克隆。
  uint64_t errors = 0;
  // 标识本条快照关系错误所对应的对象。
  object_id_t object;
  // Extra clones
  // 仅收集多余克隆的编号，不代表全部克隆。
  std::vector<snap_t> clones;
  // 另列应当存在却未找到的克隆编号。
  std::vector<snap_t> missing;
  // 保留原始快照集内容，版本一的响应没有此字段。
  ceph::bufferlist ss_bl;

  // 旧属性接口也检查快照集缺失位。
  bool ss_attr_missing() const {     // Compatibility
    return errors & SNAPSET_MISSING;
  }
  // 判断是否完全缺少快照集。
  bool snapset_missing() const {
    return errors & SNAPSET_MISSING;
  }
  // 兼容以属性名查询快照集损坏的旧接口。
  bool ss_attr_corrupted() const {   // Compatibility
    return errors & SNAPSET_CORRUPTED;
  }
  // 判断已有快照集是否损坏。
  bool snapset_corrupted() const {
    return errors & SNAPSET_CORRUPTED;
  }
  // 命中时可从 missing 查找缺失的编号。
  bool clone_missing() const  {
    return errors & CLONE_MISSING;
  }
  // 旧接口的 mismatch 对应通用快照错误位。
  bool snapset_mismatch() const {    // Compatibility
    return errors & SNAP_ERROR;
  }
  // 检查快照关系异常，具体的克隆缺失另有标志。
  bool snapset_error() const {
    return errors & SNAP_ERROR;
  }
  // 此兼容入口始终返回假，检查孤立克隆应使用 headless。
  bool head_mismatch() const {      // Compatibility
    return false;
  }
  // 检查克隆是否未能匹配对象头所描述的快照关系。
  bool headless() const {
    return errors & HEADLESS_CLONE;
  }
  // 检查快照关系中的大小约束是否被破坏。
  bool size_mismatch() const {
    return errors & SIZE_MISMATCH;
  }
  // 兼容旧版对象信息缺失查询。
  bool oi_attr_missing() const {   // Compatibility
    return errors & OI_MISSING;
  }
  // 检查当前记录是否缺少对象信息。
  bool info_missing() const {
    return errors & INFO_MISSING;
  }
  // 兼容旧版对象信息损坏查询。
  bool oi_attr_corrupted() const {  // Compatibility
    return errors & OI_CORRUPTED;
  }
  // 检查当前记录的对象信息是否损坏。
  bool info_corrupted() const {
    return errors & INFO_CORRUPTED;
  }
  // 命中时可从 clones 取得多余的克隆编号。
  bool extra_clones() const {
    return errors & EXTRA_CLONES;
  }
};

// 把 C 接口的特殊枚举值传给 IoCtx，遍历时覆盖所有命名空间。
/**
 * @var all_nspaces
 * Pass as nspace argument to IoCtx::set_namespace()
 * before calling nobjects_begin() to iterate
 * through all objects in all namespaces.
 */
const std::string all_nspaces(LIBRADOS_ALL_NSPACES);

// 通知响应解码后，每个已应答的监听登记对应一项。
struct notify_ack_t {
  // 来自应答监听者的客户端编号，与接收通知时的发送者编号含义不同。
  uint64_t notifier_id;
  // 同一客户端上的多个监听通过此标识区分。
  uint64_t cookie;
  // 由缓冲链持有二进制应答，长度为零也表示已应答。
  ceph::bufferlist payload_bl;
};

// 通知超时后单列未应答者，调用方可按登记逐项核对。
struct notify_timeout_t {
  // 标识未按时应答的监听客户端。
  uint64_t notifier_id;
  // 与客户端编号共同定位未应答的监听。
  uint64_t cookie;
};
}
#endif
