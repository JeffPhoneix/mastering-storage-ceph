// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_USER_OPS_H
#define CEPH_CLS_USER_OPS_H

#include "cls_user_types.h"
#include "include/rados/cls_traits.hpp"

// 一批桶更新共用一个操作模式和一个客户端时间戳。
struct cls_user_set_buckets_op {
  // 按列表顺序处理的桶快照，RGW 的单桶写入也使用该列表。
  std::list<cls_user_bucket_entry> entries;
  // 真值允许新增或刷新身份，假值只给已有桶替换统计。
  bool add;
  // 供服务端与头部最近更新时间比较的客户端时刻。
  ceph::real_time time; /* op time */

  // 默认采用统计更新模式，避免无意补建已删目录项。
  cls_user_set_buckets_op() : add(false) {}

  // 把整批条目和统一的更新条件装入一次类调用。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 条目列表后依次是添加标志和请求时间。
    encode(entries, bl);
    encode(add, bl);
    encode(time, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端在访问目录前先完整还原批次参数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 每项按桶条目自身版本解码，再读取批次共用字段。
    decode(entries, bl);
    decode(add, bl);
    decode(time, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_set_buckets_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_set_buckets_op)

// 解绑请求携带桶描述，服务端按其中的名称查找旧记录。
struct cls_user_remove_bucket_op {
  // 删除时从目录读取原用量，无须在请求中提供统计。
  cls_user_bucket bucket;

  // 默认构造的桶名为空，调用方需在发送前填入。
  cls_user_remove_bucket_op() {}

  // 沿用桶描述的兼容编码封装删除目标。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bucket, bl);
    ENCODE_FINISH(bl);
  }

  // 还原桶描述，名称有效性由服务端查键时检查。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bucket, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_remove_bucket_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_remove_bucket_op)

// 列桶请求用两个排他边界限定按名称扫描的区间。
struct cls_user_list_buckets_op {
  // 从该桶名之后开始，首轮通常传空串。
  std::string marker;
  // 到达此名称便停止，空串表示不设终点。
  std::string end_marker;
  // 限制单页候选键数，坏值和范围裁剪会减少实际返回量。
  int max_entries; /* upperbound to returned num of entries
                      might return less than that and still be truncated */

  // 默认请求零条，调用方需明确给出本页大小。
  cls_user_list_buckets_op()
    : max_entries(0) {}

  // 第二版把终点追加到第一版字段之后，保持旧版前缀可读。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    // 线上顺序是起点、数量、终点，与成员声明顺序不同。
    encode(marker, bl);
    encode(max_entries, bl);
    encode(end_marker, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本区分是否携带排他终点。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(marker, bl);
    decode(max_entries, bl);
    // 第一版请求没有尾部终点，新建请求对象沿用空串。
    if (struct_v >= 2) {
      decode(end_marker, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_list_buckets_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_list_buckets_op)

// 桶列表响应同时交付有效条目和扫描进度。
struct cls_user_list_buckets_ret {
  // 仅包含范围内成功解码的桶记录。
  std::list<cls_user_bucket_entry> entries;
  // 截断时返回最后扫描的键，可能对应一条坏记录。
  std::string marker;
  // 指示是否应继续扫描，不能用返回数量代替。
  bool truncated;

  // 默认视为结束，取页结果可改写该状态。
  cls_user_list_buckets_ret() : truncated(false) {}

  // 按列表、游标、截断标志的顺序编码一页。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(marker, bl);
    encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端先还原整页，再把各项交给调用方。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(marker, bl);
    decode(truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_list_buckets_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_list_buckets_ret)


// 读头目标由外层对象操作指定，请求内部无业务字段。
struct cls_user_get_header_op {
  // 默认实例即可用于同步或异步读头。
  cls_user_get_header_op() {}

  // 空请求也要写版本和长度，不能直接发送空缓冲区。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端检查请求封装并越过兼容的扩展字段。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_get_header_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_get_header_op)

// 旧版重算在单次调用内扫描整个目录，只需提供时间。
struct cls_user_reset_stats_op {
  // 替换头部时直接写入的最近更新时间。
  ceph::real_time time;
  // 客户端构造后在提交前设置请求时刻。
  cls_user_reset_stats_op() {}

  // 将重算时刻作为唯一业务字段发给旧方法。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(time, bl);
    ENCODE_FINISH(bl);
  }

  // 先取出时间，完整扫描成功后才用于写头。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(time, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_reset_stats_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_reset_stats_op);

// 分页重算请求携带本次时间和上轮响应中的续读状态。
struct cls_user_reset_stats2_op {
  // RGW 每轮重新取时，末轮的值用于新头。
  ceph::real_time time;
  // 从上一轮扫描的末键之后继续。
  std::string marker;
  // 协议传递上轮统计，但当前服务端没有用它初始化本轮合计。
  cls_user_stats acc_stats;

  // 首轮使用空游标和默认零统计。
  cls_user_reset_stats2_op() {}

  // 把本轮时间、续读键及上轮统计装入同一请求。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(time, bl);
    encode(marker, bl);
    encode(acc_stats, bl);
    ENCODE_FINISH(bl);
  }

  // 完整恢复续读状态，字段被解码不表示已参与汇总。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(time, bl);
    decode(marker, bl);
    // 当前重算方法读取此字段后仍从零统计开始累加。
    decode(acc_stats, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_reset_stats2_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_reset_stats2_op);

// 每轮重算都返回进度，末轮另有写头结果码。
struct cls_user_reset_stats2_ret {
  // 中间页返回最后扫描的桶名，末页保留空值。
  std::string marker;
  // 当前实现只累加本轮读到的桶快照。
  cls_user_stats acc_stats; /* 0-initialized */
  // 真值要求再次调用，假值表示已进入写头分支。
  bool truncated;

  // 新响应默认未截断，实际状态由读取 OMAP 的结果决定。
  cls_user_reset_stats2_ret()
    : truncated(false) {}

  // RGW 在每次发起请求前用上轮响应更新续读参数。
  void update_call(cls_user_reset_stats2_op& call) {
    // 复制扫描位置，保留调用方刚设置的本轮时间。
    call.marker = marker;
    // 将统计原样带回请求，客户端本身不做跨页加法。
    call.acc_stats = acc_stats;
  }

  // 依次返回续读键、本页统计和是否需继续。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    encode(acc_stats, bl);
    encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  // RGW 解码后以截断标志决定是否发起下一轮。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(marker, bl);
    decode(acc_stats, bl);
    decode(truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_reset_stats2_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_reset_stats2_ret);

// 读头响应在持久化头部外增加独立的消息版本。
struct cls_user_get_header_ret {
  // 直接携带目录中的汇总及两个时间戳。
  cls_user_header header;

  // 默认头也能表示读取成功但尚无头部内容的目录。
  cls_user_get_header_ret() {}

  // 按响应协议封装完整头部，不能只返回裸统计。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(header, bl);
    ENCODE_FINISH(bl);
  }

  // 同步和异步完成上下文均从此处还原嵌套头。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(header, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_get_header_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_get_header_ret)

// 全量同步完成通知与逐桶统计更新分别发送。
struct cls_user_complete_stats_sync_op {
  // 用于推进最近一次完整同步的完成时刻。
  ceph::real_time time;

  // 发送方在构造后填入客户端当前时间。
  cls_user_complete_stats_sync_op() {}

  // 仅传递完成时刻，无须再次上传各桶统计。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(time, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端取得通知时间后与已有同步时间比较。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(time, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_user_complete_stats_sync_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_complete_stats_sync_op)


// 账户资源写请求把待存值、同名策略和数量上限一起交给对象类。
struct cls_user_account_resource_add_op {
  // 名称决定索引键，路径和元数据随值保存。
  cls_user_account_resource entry;
  // 默认为非排他写入，允许替换同名值。
  bool exclusive = false;
  // 只约束新键数量，零意味着不允许增加资源。
  uint32_t limit = 0;

  // 将资源与两项写入约束绑定到同一次调用。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    encode(exclusive, bl);
    encode(limit, bl);
    ENCODE_FINISH(bl);
  }
  // 还原写入条件后，服务端先查名称再决定校验哪项约束。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    decode(exclusive, bl);
    decode(limit, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<cls_user_account_resource_add_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_account_resource_add_op)

// 点查只需账户索引内的资源名称。
struct cls_user_account_resource_get_op {
  // 请求保留原始拼写，服务端转换为小写键。
  std::string name;

  // 将名称封装为点查输入，无须提供资源路径。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(name, bl);
    ENCODE_FINISH(bl);
  }
  // 读取查询名，后续查找与添加共用键转换规则。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(name, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<cls_user_account_resource_get_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_account_resource_get_op)

// 资源点查成功时返回完整的通用资源结构。
struct cls_user_account_resource_get_ret {
  // 包含保留大小写的名称、路径和未解释的专属元数据。
  cls_user_account_resource entry;

  // 在索引值外加点查响应封装，供客户端按消息类型读取。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }
  // 客户端只解开通用结构，类型专属内容交给 RGW。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<cls_user_account_resource_get_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_account_resource_get_ret)

// 删除按名称指定资源，服务端自行确认存在性。
struct cls_user_account_resource_rm_op {
  // 名称的大小写差异不会改变删除目标。
  std::string name;

  // 只编码名称，删除不依赖调用方持有旧资源值。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(name, bl);
    ENCODE_FINISH(bl);
  }
  // 从请求恢复待删名称，缺键错误由后续点查产生。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(name, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<cls_user_account_resource_rm_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_account_resource_rm_op)

// 账户资源列表按名称分页，按路径前缀筛选页内记录。
struct cls_user_account_resource_list_op {
  // 上页最后扫描的规范化名称键，续读时排除该键。
  std::string marker;
  // 对值中的原始路径做前缀匹配，空串匹配全部路径。
  std::string path_prefix;
  // 限制筛选前的扫描数量，零不会自动扩为默认页长。
  uint32_t max_entries = 0;

  // 把分页位置、路径条件和扫描上限一起发给服务端。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    encode(path_prefix, bl);
    encode(max_entries, bl);
    ENCODE_FINISH(bl);
  }
  // 服务端分别取出键扫描参数和解码后才生效的路径条件。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(marker, bl);
    decode(path_prefix, bl);
    decode(max_entries, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<cls_user_account_resource_list_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_account_resource_list_op)

// 资源列表响应将匹配结果与底层扫描位置分开表示。
struct cls_user_account_resource_list_ret {
  // 仅保存路径前缀匹配的资源，顺序沿用名称键顺序。
  std::vector<cls_user_account_resource> entries;
  // 过滤前的截断状态，即使没有匹配项也可能为真。
  bool truncated = false;
  // 本页最后扫描的键，即使已到末页也可能非空。
  std::string marker;

  // 资源页先写截断标志再写游标，与桶列表响应顺序不同。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(truncated, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }
  // 客户端还原匹配向量及扫描进度，再决定是否继续取页。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(truncated, bl);
    decode(marker, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const;
  static std::list<cls_user_account_resource_list_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_user_account_resource_list_ret)

// 客户端追加调用和服务端注册共用以下类名及方法描述。
namespace cls::user {
// 用同一类型把各方法绑定到用户对象类。
struct ClassId {
  // OSD 按此名称找到已加载的对象类。
  static constexpr auto name = "user";
};
// 读写标签描述方法可能触发的对象访问，具体分支可以只读。
namespace method {
// 读取旧桶值并同时更新条目和汇总头。
constexpr auto set_buckets_info = ClsMethod<RdWrTag, ClassId>("set_buckets_info");
// 读出旧头后推进全量同步时间。
constexpr auto complete_stats_sync = ClsMethod<RdWrTag, ClassId>("complete_stats_sync");
// 解绑时读取旧用量，再删键并按需扣账。
constexpr auto remove_bucket = ClsMethod<RdWrTag, ClassId>("remove_bucket");
// 按桶名范围只读扫描目录值。
constexpr auto list_buckets = ClsMethod<RdTag, ClassId>("list_buckets");
// 只读取得已经保存的用户统计。
constexpr auto get_header = ClsMethod<RdTag, ClassId>("get_header");
// 旧方法在一次请求内扫描并重写汇总。
constexpr auto reset_user_stats = ClsMethod<RdWrTag, ClassId>("reset_user_stats");
// 分页方法只有末页写头，仍需声明写能力。
constexpr auto reset_user_stats2 = ClsMethod<RdWrTag, ClassId>("reset_user_stats2");
// 先检查名称和名额，再写账户索引。
constexpr auto account_resource_add = ClsMethod<RdWrTag, ClassId>("account_resource_add");
// 只读点查规范化名称对应的资源。
constexpr auto account_resource_get = ClsMethod<RdTag, ClassId>("account_resource_get");
// 删除资源时需读旧计数并写回。
constexpr auto account_resource_rm = ClsMethod<RdWrTag, ClassId>("account_resource_rm");
// 读取一页后在内存中过滤路径，不修改索引。
constexpr auto account_resource_list = ClsMethod<RdTag, ClassId>("account_resource_list");
}
}

#endif
