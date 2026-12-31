#pragma once

#include <memory>
#include <string>
#include <vector>

#include "common/ceph_json.h"
#include "common/io_exerciser/OpType.h"
#include "include/types.h"

class JSONObj;

namespace ceph {
namespace messaging {
namespace osd {
// 按池、对象名和命名空间查询对象在某一版映射中的放置位置。
struct OSDMapRequest {
  // 监视器先用池名查出数值编号，找不到池就无法计算放置组。
  std::string pool;
  // 只传对象自身的名称，命名空间由下一字段单独携带。
  std::string object;
  // 空串选择默认命名空间，非空值参与对象定位。
  std::string nspace;
  // 新请求默认索取结构化回包，便于按键提取放置结果。
  std::string format = "json";

  // 写入查询参数，外层负责关闭对象并取出命令文本。
  void dump(Formatter* f) const;
  // 从请求恢复定位信息，缺少格式键时会清空初始格式。
  void decode_json(JSONObj* obj);
};

// 保存监视器在同一版映射上算出的目标集合与实际服务集合。
struct OSDMapReply {
  // 映射版本号，用于辨别两次查询是否基于同一版集群布局。
  epoch_t epoch;
  // 回显查询使用的池名。
  std::string pool;
  // 池名在该版映射中对应的数值编号。
  uint64_t pool_id;
  // 命名空间非空时，回包把它和对象名用斜线连接。
  std::string objname;
  // 对象哈希生成的原始放置组标识，尚未按池的放置组数归并。
  std::string raw_pgid;
  // 归并后用于查找服务集合的放置组标识。
  std::string pgid;
  // 目标放置对应的有序 OSD 编号列表。
  std::vector<int> up;
  // 目标主 OSD 的编号，不能当作列表下标。
  int up_primary;
  // 实际服务集合保留槽位顺序，纠删码分片号可用于索引该数组。
  std::vector<int> acting;
  // 当前服务的主 OSD 编号，须与目标主节点区分。
  int acting_primary;

  // 按回包字段重编码已有快照，不重新查询集群。
  void dump(Formatter* f) const;
  // 将解析树中的字符串和数组复制到本对象，调用方仍需检查编号和下标。
  void decode_json(JSONObj* obj);
};

// 选择一个池并指定要读取的属性范围。
struct OSDPoolGetRequest {
  // 目标池由名称定位。
  std::string pool;
  // 指定单个属性名，使用 all 可查询该池适用的多项属性。
  std::string var;
  // 默认要求返回可逐键读取的 JSON 对象。
  std::string format = "json";

  // 编码属性查询，不预先展开 all 所代表的属性。
  void dump(Formatter* f) const;
  // 提取查询条件，不校验属性是否适用于目标池。
  void decode_json(JSONObj* obj);
};

// 属性可能未被选中或不适用于该池，用可选值保留缺键状态。
struct OSDPoolGetReply {
  // 复制池的副本数或纠删码池的分片总数。
  std::optional<int> size;
  // 允许提供 I/O 所需的最少副本或分片数。
  std::optional<int> min_size;
  // 池当前的放置组数量。
  std::optional<int> pg_num;
  // 计算数据放置时使用的放置组数量，可与当前总数不同。
  std::optional<int> pgp_num;
  // 优先保存规则名称，规则不存在时监视器返回编号的字符串形式。
  std::optional<std::string> crush_rule;
  // 标记纠删码池是否允许覆盖写。
  std::optional<bool> allow_ec_overwrites;
  // 为真时阻止删除该池。
  std::optional<bool> nodelete;
  // 为真时限制更改池的放置组数量。
  std::optional<bool> nopgchange;
  // 为真时限制更改池的副本数。
  std::optional<bool> nosizechange;
  // 控制池级常规巡检的禁用状态。
  std::optional<bool> noscrub;
  // 单独记录深度巡检禁用状态，协议键中含连字符。
  std::optional<bool> nodeep_scrub;
  // 供后续按名称查询纠删码参数，复制池可能没有此项。
  std::optional<std::string> erasure_code_profile;
  // 监视器用整数输出快速读取开关，零值与未返回有别。
  std::optional<int> fast_read;
  // 标记池是否允许纠删码优化，缺键时由消费者决定默认策略。
  std::optional<bool> allow_ec_optimizations;

  // 只输出本对象中有值的属性，保留显式的零和假值。
  void dump(Formatter* f) const;
  // 逐项更新可选值，本次回包未提供的属性会被清除。
  void decode_json(JSONObj* obj);
};

// 请求修改指定池的一项属性。
struct OSDPoolSetRequest {
  // 池名界定修改范围，与集群级标志命令分开。
  std::string pool;
  // 属性名决定监视器采用哪种值解析和限制检查。
  std::string var;
  // 结构允许省略值，但监视器的命令声明要求提供 val。
  std::optional<std::string> val;
  // 仅在调用方明确提供时携带风险确认选项。
  std::optional<bool> yes_i_really_mean_it = std::nullopt;

  // 按池属性设置协议写出参数，实际修改由监视器执行。
  void dump(Formatter* f) const;
  // 恢复原始参数，不把缺失的确认选项补成同意。
  void decode_json(JSONObj* obj);
};

// 按配置名称读取纠删码插件及布局参数。
struct OSDECProfileGetRequest {
  // 使用池属性给出的配置名查询，无需再次传池名。
  std::string name;
  // 默认请求 JSON，选择 plain 时需按行解析键值对。
  std::string format = "json";

  // 编码配置名和期望的回包格式。
  void dump(Formatter* f) const;
  // 读取查询参数，不从配置名猜测插件类型。
  void decode_json(JSONObj* obj);
};

// 保存纠删码配置中已识别的参数，兼容旧版故障域键名。
struct OSDECProfileGetReply {
  // 限定放置规则选取的设备类别。
  std::string crush_device_class;
  // 表示区域层级的故障域类型，与区域内的 OSD 故障域分开。
  std::string crush_zone_failure_domain;
  // 指定分散放置 OSD 时使用的故障域类型，例如主机。
  std::string crush_osd_failure_domain;
  // 指定要选取的 OSD 故障域个数，缺少新旧两种键时解为零。
  int crush_num_osd_failure_domains;
  // 约束每个故障域内选取的 OSD 数量。
  int crush_osds_per_failure_domain;
  // 指定放置规则开始查找设备的 CRUSH 根节点。
  std::string crush_root;
  // 插件名决定后续编码参数的解释方式。
  std::string plugin;
  // 每组编码的数据分片数。
  int k;
  // 每组编码的校验分片数。
  int m;
  // 局部重构码用于划分局部修复组的参数。
  std::optional<int> l;
  // 编码插件使用的字长，以位计。
  std::optional<int> w;
  // 保存 SHEC 插件的冗余参数。
  std::optional<int> c;
  // 分组编码使用的数据包大小，以字节计。
  std::optional<uint64_t> packetsize;
  // 指定插件内部的编码算法。
  std::optional<std::string> technique;
  // 以文本保存分层编码的定义。
  std::optional<std::string> layers;
  // 保留分片角色与位置的映射描述。
  std::optional<std::string> mapping;
  // 指示 Jerasure 是否按单个分片计算对齐要求。
  std::optional<bool> jerasure_per_chunk_alignment;

  // 使用新版故障域键名输出规范化后的字段。
  void dump(Formatter* f) const;
  // 允许域类型和域数量分别从不同版本的键读取。
  void decode_json(JSONObj* obj);
};

// 按名称提交纠删码配置的参数列表。
struct OSDECProfileSetRequest {
  // 配置名称供创建池时引用。
  std::string name;
  // 每个元素是一项命令参数，例如 k=4，保持独立的字符串边界。
  std::vector<std::string> profile;
  // 允许放宽条带单元对齐限制，不能替代修改在用配置所需的额外确认。
  bool force;

  // 写出配置参数数组和明确的强制开关。
  void dump(Formatter* f) const;
  // 恢复参数列表，具体键值规则由接收端解析。
  void decode_json(JSONObj* obj);
};

// 将建池所需的放置组参数和纠删码配置放在同一请求中。
struct OSDECPoolCreateRequest {
  // 待创建的池名。
  std::string pool;
  // 调用方须明确指定池类型，结构名称不会自动填入 erasure。
  std::string pool_type;
  // 请求创建的放置组数量。
  int pg_num;
  // 初次计算数据放置时采用的放置组数量。
  int pgp_num;
  // 引用已命名的纠删码配置，无需在请求中展开插件参数。
  std::string erasure_code_profile;

  // 按通用建池命令格式提交纠删码池参数。
  void dump(Formatter* f) const;
  // 读取建池参数，不检查池类型和配置名是否匹配。
  void decode_json(JSONObj* obj);
};

// 描述池迁移请求，监视器根据参数是否出现判断能否继承源池设置。
struct OSDPoolMigrateRequest {
    // 指定发起迁移的池名。
    std::string pool;
    // 显式指定迁移目标的放置组数。
    std::optional<int> pg_num;
    // 控制目标池是否开启纠删码优化，显式为假也算提供了参数。
    std::optional<bool> enable_ec_optimizations = std::nullopt;
    // 表示调用方是否确认迁移风险。
    std::optional<bool> yes_i_really_mean_it = std::nullopt;
    // 为真时要求沿用源池参数，不能同时指定目标池参数。
    std::optional<bool> inherit_params = std::nullopt;
    // 目标可选复制池或纠删码池。
    std::optional<std::string> pool_type = std::nullopt;
    // 目标采用纠删码时引用的配置名。
    std::optional<std::string> erasure_code_profile = std::nullopt;
    // 为目标池指定副本数量。
    std::optional<int> size = std::nullopt;

    // 只写出已提供的迁移选项，不在本地消解冲突。
    void dump(Formatter* f) const;
    // 保留各项是否出现的信息，供区分继承和显式设置。
    void decode_json(JSONObj* obj);
};

// 设置集群范围的 OSD 标志，无需指定单个池。
struct OSDSetRequest {
  // 标志名决定监视器要设置的状态位或执行的特殊操作。
  std::string key;
  // 为需要额外确认的标志保留调用方选择。
  std::optional<bool> yes_i_really_mean_it = std::nullopt;

  // 以设置命令配合标志名表示启用操作。
  void dump(Formatter* f) const;
  // 恢复标志名与确认选项，不应用状态变更。
  void decode_json(JSONObj* obj);
};

  // 请求在指定池上登记应用，启用操作与写入应用元数据分开。
  struct OSDEnableApplicationRequest {
    // 监视器按名称查找要登记应用的池。
    std::string pool;
    // 应用名作为池内应用元数据表的索引。
    std::string app;
    // 池已有其他应用时，新增应用需要显式确认。
    std::optional<bool> yes_i_really_mean_it;
    // 可携带元数据键，启用分支不会用它建立键值对。
    std::optional<std::string> key;
    // 与键分别编码，提供此值不会把命令切换成元数据设置操作。
    std::optional<std::string> value;

    // 固定使用启用前缀，按需附加确认和元数据字段。
    void dump(Formatter* f) const;
    // 读取应用参数，是否允许新增应用由监视器依据池状态决定。
    void decode_json(JSONObj* obj);
  };

// These structures are sent directly to the relevant OSD
// rather than the monitor
template <io_exerciser::InjectOpType op_type>
struct InjectECErrorRequest {
  std::string pool;
  std::string objname;
  int shardid;
  std::optional<uint64_t> type;
  std::optional<uint64_t> when;
  std::optional<uint64_t> duration;

  void dump(Formatter* f) const {
    switch (op_type) {
      case io_exerciser::InjectOpType::ReadEIO:
        [[fallthrough]];
      case io_exerciser::InjectOpType::ReadMissingShard:
        ::encode_json("prefix", "injectecreaderr", f);
        break;
      case io_exerciser::InjectOpType::WriteFailAndRollback:
        [[fallthrough]];
      case io_exerciser::InjectOpType::WriteOSDAbort:
        ::encode_json("prefix", "injectecwriteerr", f);
        break;
      default:
        ceph_abort_msg("Unsupported Inject Type");
    }
    ::encode_json("pool", pool, f);
    ::encode_json("objname", objname, f);
    ::encode_json("shardid", shardid, f);
    ::encode_json("type", type, f);
    ::encode_json("when", when, f);
    ::encode_json("duration", duration, f);
  }
  void decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("pool", pool, obj);
    JSONDecoder::decode_json("objname", objname, obj);
    JSONDecoder::decode_json("shardid", shardid, obj);
    JSONDecoder::decode_json("type", type, obj);
    JSONDecoder::decode_json("when", when, obj);
    JSONDecoder::decode_json("duration", duration, obj);
  }
};

template <io_exerciser::InjectOpType op_type>
struct InjectECClearErrorRequest {
  std::string pool;
  std::string objname;
  int shardid;
  std::optional<uint64_t> type;

  void dump(Formatter* f) const {
    switch (op_type) {
      case io_exerciser::InjectOpType::ReadEIO:
        [[fallthrough]];
      case io_exerciser::InjectOpType::ReadMissingShard:
        ::encode_json("prefix", "injectecclearreaderr", f);
        break;
      case io_exerciser::InjectOpType::WriteFailAndRollback:
        [[fallthrough]];
      case io_exerciser::InjectOpType::WriteOSDAbort:
        ::encode_json("prefix", "injectecclearwriteerr", f);
        break;
      default:
        ceph_abort_msg("Unsupported Inject Type");
    }
    ::encode_json("pool", pool, f);
    ::encode_json("objname", objname, f);
    ::encode_json("shardid", shardid, f);
    ::encode_json("type", type, f);
  }
  void decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("pool", pool, obj);
    JSONDecoder::decode_json("objname", objname, obj);
    JSONDecoder::decode_json("shardid", shardid, obj);
    JSONDecoder::decode_json("type", type, obj);
  }
};
struct InjectECParityRead {
  std::string pool;
  std::string objname;

  void dump(Formatter* f) const;
  void decode_json(JSONObj* obj);
};
struct InjectECClearParityRead {
  std::string pool;
  std::string objname;

  void dump(Formatter* f) const;
  void decode_json(JSONObj* obj);
};
}  // namespace osd
}  // namespace messaging
}  // namespace ceph