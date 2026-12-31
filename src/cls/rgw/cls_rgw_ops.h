// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "cls/rgw/cls_rgw_types.h"
#include "include/rados/librados_fwd.hpp"

// 设置桶索引分片上待完成操作的超时策略。
struct rgw_cls_tag_timeout_op
{
  // 单位为秒，零让索引修正逻辑继续查配置值和默认值。
  uint64_t tag_timeout = 0;

  // 请求只传超时长度，过期判断还要用各标签的登记时间。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(tag_timeout, bl);
    ENCODE_FINISH(bl);
  }
  // 解出后由 bucket_set_tag_timeout 写入分片头。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(tag_timeout, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_tag_timeout_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_tag_timeout_op)

// 准备阶段把修改意图登记到索引项，数据写入后再凭标签完成或取消。
struct rgw_cls_obj_prepare_op
{
  // 服务端把操作类型连同登记时间放入 pending_map。
  RGWModifyOp op;
  // 对象名和实例共同定位要挂起修改的索引项。
  cls_rgw_obj_key key;
  // 准备标签不能为空，否则返回 -EINVAL，完成请求凭它匹配待处理记录。
  std::string tag;
  // 索引项缺失时用这个定位符初始化新条目。
  std::string locator;
  // 以下三个日志字段仅为兼容旧布局保留，准备阶段不据此记日志。
  bool log_op{false}; // i'm useless, but i'm here for compatibility
  uint16_t bilog_flags{0}; // i'm useless, but i'm here for compatibility
  rgw_zone_set zones_trace; // i'm useless, but i'm here for compatibility

  // 尚未指定动作时保留未知类型，由调用方填入实际意图。
  rgw_cls_obj_prepare_op() : op(CLS_RGW_OP_UNKNOWN) {}

  // 第七版仍按第五版起的完整对象键布局写入。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(7, 5, bl);
    // 操作码固定占一个字节，避免依赖枚举的内存宽度。
    uint8_t c = (uint8_t)op;
    encode(c, bl);
    // 标签和定位符先于完整对象键，不能按成员声明顺序读取。
    encode(tag, bl);
    encode(locator, bl);
    encode(log_op, bl);
    encode(key, bl);
    // 在键后保留日志标志和站点轨迹的槽位。
    encode(bilog_flags, bl);
    encode(zones_trace, bl);
    ENCODE_FINISH(bl);
  }
  // 旧请求在第三版以前还没有兼容版本和结构长度。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(7, 3, 3, bl);
    uint8_t c;
    decode(c, bl);
    // 将线上单字节操作码还原为待登记的修改类型。
    op = (RGWModifyOp)c;
    // 第五版以前对象名紧跟操作码，未携带实例。
    if (struct_v < 5) {
      decode(key.name, bl);
    }
    // 读完可选的旧名称后才到各版共有的标签。
    decode(tag, bl);
    // 第一版没有定位符。
    if (struct_v >= 2) {
      decode(locator, bl);
    }
    // 从第四版起要消费日志开关，后面的键才能对齐。
    if (struct_v >= 4) {
      decode(log_op, bl);
    }
    // 新布局把名称与实例一起放到日志开关之后。
    if (struct_v >= 5) {
      decode(key, bl);
    }
    // 第六版在完整键后追加日志标志。
    if (struct_v >= 6) {
      decode(bilog_flags, bl);
    }
    // 第七版再追加同步经过的站点集合。
    if (struct_v >= 7) {
      decode(zones_trace, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_obj_prepare_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_obj_prepare_op)

// common bilog-related fields shared across bucket index write operations.
// wire structs (rgw_cls_obj_complete_op, rgw_cls_link_olh_op,
// rgw_cls_unlink_instance_op) inherit from this to provide a uniform
// interface for both InIndex (cls_rgw CLS) and FIFO bilog writing.
// 索引写入和独立 FIFO 日志共用这些信息，各请求自行决定线上字段顺序。
struct cls_rgw_bi_log_related_op {
  // 请求记录变更，实际写入还受分片同步状态等条件限制。
  bool log_op{false};
  // 日志指向本次变更的对象及其版本实例。
  cls_rgw_obj_key key;
  // 关联一次具体操作，区别于标识逻辑头代次的 olh_tag。
  std::string op_tag;
  // 记录同步已走过的站点，供后续复制判断是否跳过。
  rgw_zone_set zones_trace;
  // 附加版本操作等日志标志，零表示未设置标志位。
  uint16_t bilog_flags{0};
  // 完成请求直接传操作码，链接请求则由删除标记推导动作。
  RGWModifyOp op{CLS_RGW_OP_UNKNOWN};
};

// 数据操作结束后，用此请求更新桶索引、统计和相关日志。
struct rgw_cls_obj_complete_op : cls_rgw_bi_log_related_op
{
  // 需要补建条目时保存数据对象定位符。
  std::string locator;
  // 同池且非零的传入 epoch 不大于已有值时，服务端按取消处理。
  rgw_bucket_entry_ver ver;
  // 新增或覆盖时用这些元数据更新列表信息及分类统计。
  rgw_bucket_dir_entry_meta meta;
  // 随主操作清理的其他索引键，不是待删除的数据对象内容。
  std::list<cls_rgw_obj_key> remove_objs;

  // 默认动作是新增，删除和取消调用方需显式覆盖。
  rgw_cls_obj_complete_op() { op = CLS_RGW_OP_ADD; }

  // 第九版请求保留早期的单独 epoch，并在后面再写完整版本。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(9, 7, bl);
    // 操作码沿用准备阶段的单字节表示。
    uint8_t c = (uint8_t)op;
    encode(c, bl);
    // 即使后面还有池号和版本，也要保留这个旧位置。
    encode(ver.epoch, bl);
    encode(meta, bl);
    // 完成标签用于匹配准备记录，非空却找不到时服务端返回 -EINVAL。
    encode(op_tag, bl);
    encode(locator, bl);
    // 附带清理列表先于包含池号的版本。
    encode(remove_objs, bl);
    encode(ver, bl);
    // 完整对象键位于日志开关和扩展日志标志之间。
    encode(log_op, bl);
    encode(key, bl);
    encode(bilog_flags, bl);
    encode(zones_trace, bl);
    ENCODE_FINISH(bl);
  }
  // 按发送版本恢复对象键、清理列表和版本来源。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(9, 3, 3, bl);
    uint8_t c;
    decode(c, bl);
    op = (RGWModifyOp)c;
    // 第七版以前先读纯对象名，再读旧版 epoch。
    if (struct_v < 7) {
      decode(key.name, bl);
    }
    // 先保留所有版本都有的 epoch，后续完整版本可覆盖它。
    decode(ver.epoch, bl);
    decode(meta, bl);
    decode(op_tag, bl);
    // 从第二版起元数据和标签后还有定位符。
    if (struct_v >= 2) {
      decode(locator, bl);
    }
    // 第四至第六版把附带删除目标存为名称列表。
    if (struct_v >= 4 && struct_v < 7) {
      std::list<std::string> old_remove_objs;
      decode(old_remove_objs, bl);

      // 按原顺序逐个补成实例为空的键，保留同名项。
      for (auto  iter = old_remove_objs.begin();
           iter != old_remove_objs.end(); ++iter) {
        cls_rgw_obj_key k;
        k.name = *iter;
        // 旧格式转换结果追加到请求的清理列表。
        remove_objs.push_back(k);
      }
    } else {
      // 其余版本直接按对象键列表解码。
      decode(remove_objs, bl);
    }
    // 第五版起完整版本同时提供池号和 epoch。
    if (struct_v >= 5) {
      decode(ver, bl);
    } else {
      // 缺少完整版本时用负池号表示来源未知，保留前面读到的 epoch。
      ver.pool = -1;
    }
    // 第六版起才携带是否请求记录日志的开关。
    if (struct_v >= 6) {
      decode(log_op, bl);
    }
    // 第七版开始从这个位置取带实例的主键。
    if (struct_v >= 7) {
      decode(key, bl);
    }
    // 第八版增加日志标志位。
    if (struct_v >= 8) {
      decode(bilog_flags, bl);
    }
    // 第九版补充跨站同步轨迹。
    if (struct_v >= 9) {
      decode(zones_trace, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_obj_complete_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_obj_complete_op)

// 把指定实例或删除标记链接到逻辑对象头，服务端还要判断时序和代次。
struct rgw_cls_link_olh_op : cls_rgw_bi_log_related_op {
  // 用于识别调用方看到的逻辑头，防止旧请求改动已重建的头。
  std::string olh_tag;
  // 为真时链接的是删除标记，日志操作码也随之改变。
  bool delete_marker{false};
  // 调用方提供的目录元数据可用于构造删除标记条目。
  rgw_bucket_dir_entry_meta meta;
  // 非零时采用同步传入的候选代次，零时由服务端取本地值。
  uint64_t olh_epoch{0};
  // 已有实例且门限非零时，修改时间达到或超过门限就记为过时并跳过链接。
  ceph::real_time unmod_since; /* only create delete marker if newer than this */
  // 关闭时把双方的纳秒部分清零后再比较。
  bool high_precision_time{false};

  // 默认链接普通实例，不指定远端代次。
  rgw_cls_link_olh_op() {}

  // 链接动作由方法和删除标记确定，无需另传基类的操作码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(5, 1, bl);
    // 先标识实例和逻辑头，再用操作标签关联待处理日志。
    encode(key, bl);
    encode(olh_tag, bl);
    encode(delete_marker, bl);
    encode(op_tag, bl);
    encode(meta, bl);
    // 候选代次和日志选项位于条件时间之前。
    encode(olh_epoch, bl);
    encode(log_op, bl);
    encode(bilog_flags, bl);
    // 保留第二版的整秒时间槽，后面再写带小数秒的时间。
    uint64_t t = ceph::real_clock::to_time_t(unmod_since);
    encode(t, bl);
    encode(unmod_since, bl);
    // 时间值之后另传比较精度和同步轨迹。
    encode(high_precision_time, bl);
    encode(zones_trace, bl);
    ENCODE_FINISH(bl);
  }

  // 先取各版共有的链接参数，再按版本解释时间条件。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(5, bl);
    decode(key, bl);
    decode(olh_tag, bl);
    decode(delete_marker, bl);
    decode(op_tag, bl);
    decode(meta, bl);
    decode(olh_epoch, bl);
    decode(log_op, bl);
    decode(bilog_flags, bl);
    // 仅第二版需要用整秒值重建时间点。
    if (struct_v == 2) {
      uint64_t t;
      decode(t, bl);
      unmod_since = ceph::real_clock::from_time_t(static_cast<time_t>(t));
    }
    // 第三版起仍须读过旧秒值，实际门限取紧随其后的完整时间。
    if (struct_v >= 3) {
      uint64_t t;
      decode(t, bl);
      decode(unmod_since, bl);
    }
    // 第四版以前沿用整秒比较。
    if (struct_v >= 4) {
      decode(high_precision_time, bl);
    }
    // 第五版才提供已同步站点集合。
    if (struct_v >= 5) {
      decode(zones_trace, bl);
    }
    DECODE_FINISH(bl);
  }

  static std::list<rgw_cls_link_olh_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_link_olh_op)

// 把已更新的版本实例信息复制到独立列表项，不重复调整统计或切换逻辑头。
struct rgw_cls_refresh_instance_op {
  // 服务端按此键读取实例，缺失或非版本项都可直接成功返回。
  cls_rgw_obj_key key;

  // 请求只需调用方填入目标实例。
  rgw_cls_refresh_instance_op() {}

  // 只发送键，避免用客户端旧元数据覆盖索引内容。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复查询键后，列表索引位置由服务端根据现有条目计算。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    DECODE_FINISH(bl);
  }

  static std::list<rgw_cls_refresh_instance_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_refresh_instance_op)

// 解除指定实例的链接，当前版本被移除时服务端再选择后继。
struct rgw_cls_unlink_instance_op : cls_rgw_bi_log_related_op {
  // this represents a remote epoch during multisite sync
  // 零表示使用服务端本地候选代次。
  uint64_t olh_epoch{0};
  // cls ops include olh_tag so the OLH class code can guard sensitive updates—only proceed if op.olh_tag equals
  // the OLH’s stored tag. If it doesn’t, the op fails and the caller refreshes state/retries.
  // for context: in real clusters, out‑of‑order replication or topology changes can recreate/move an OLH
  // (eg, resharding or certain multisite flows). The tag changes with that new OLH “generation,” so stale
  // writers carrying the old tag get refused instead of overwriting the new state. A concrete example of failures
  // tied to OLH attributes shows how wrong attributes/tags cause bad GET behavior, which is why the guard exists.
  // 当前解除路径可用此标签初始化逻辑头，不能据此推断每次都会比较标签。
  std::string olh_tag;

  // 方法已确定解除动作，构造时直接设置日志类型。
  rgw_cls_unlink_instance_op() { op = CLS_RGW_OP_UNLINK_INSTANCE; }

  // 先写目标和操作标签，再写代次、日志选项及后加的逻辑头标签。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    encode(key, bl);
    encode(op_tag, bl);
    encode(olh_epoch, bl);
    encode(log_op, bl);
    encode(bilog_flags, bl);
    // 两种标签位置不同，后者标识逻辑头而非单次操作。
    encode(olh_tag, bl);
    encode(zones_trace, bl);
    ENCODE_FINISH(bl);
  }

  // 第一版共有字段到日志标志为止。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(key, bl);
    decode(op_tag, bl);
    decode(olh_epoch, bl);
    decode(log_op, bl);
    decode(bilog_flags, bl);
    // 第二版才传逻辑头标签。
    if (struct_v >= 2) {
      decode(olh_tag, bl);
    }
    // 第三版追加同步轨迹。
    if (struct_v >= 3) {
      decode(zones_trace, bl);
    }
    DECODE_FINISH(bl);
  }

  static std::list<rgw_cls_unlink_instance_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_unlink_instance_op)

// 分页读取某一代逻辑头尚待应用的日志。
struct rgw_cls_read_olh_log_op
{
  // 逻辑头按名称定位，携带非空实例会返回 -EINVAL。
  cls_rgw_obj_key olh;
  // 从严格大于此版本的第一组开始读取。
  uint64_t ver_marker;
  // 服务端核对当前头标签，避免跨代续读。
  std::string olh_tag;
  // 为假时服务端删去过时记录，并移除因此变空的版本组。
  bool get_stales;

  // 默认从版本零之后开始，兼容不认识过时记录的调用方。
  rgw_cls_read_olh_log_op() : ver_marker(0), get_stales(false) {}

  // 在原有键、游标和代次标签后追加过滤选项。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(2, 1, bl);
    encode(olh, bl);
    encode(ver_marker, bl);
    encode(olh_tag, bl);
    encode(get_stales, bl);
    ENCODE_FINISH(bl);
  }
  // 先恢复续读位置和代次约束，再判断能否读取过滤选项。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(2, bl);
    decode(olh, bl);
    decode(ver_marker, bl);
    decode(olh_tag, bl);
    // 第一版缺少开关，新建请求保留默认过滤行为。
    if (struct_v >= 2) {
      decode(get_stales, bl);
    }
    DECODE_FINISH(bl);
  }
  static std::list<rgw_cls_read_olh_log_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_read_olh_log_op)


// 返回按版本分组的一页逻辑头日志。
struct rgw_cls_read_olh_log_ret
{
  // 同一版本可以包含多个动作，向量保留组内顺序。
  std::map<uint64_t, std::vector<rgw_bucket_olh_log_entry> > log;
  // 分页发生在过滤过时记录之前，返回组数不能代替截断标志。
  bool is_truncated;

  // 默认没有后续页，服务端分批读取时再设置截断状态。
  rgw_cls_read_olh_log_ret() : is_truncated(false) {}

  // 将分组内容和是否还有后续版本一起返回。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(log, bl);
    encode(is_truncated, bl);
    ENCODE_FINISH(bl);
  }
  // 读取方按版本应用动作，并根据截断标志决定是否续读。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(log, bl);
    decode(is_truncated, bl);
    DECODE_FINISH(bl);
  }
  static std::list<rgw_cls_read_olh_log_ret> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_read_olh_log_ret)

// 裁剪指定逻辑头已经处理的日志前缀。
struct rgw_cls_trim_olh_log_op
{
  // 裁剪对象是逻辑头，实例字段必须为空。
  cls_rgw_obj_key olh;
  // 删除所有小于或等于此版本的分组，包含边界。
  uint64_t ver;
  // 只有标签仍匹配才允许删除旧日志。
  std::string olh_tag;

  // 默认边界为零，调用方填入已处理的版本。
  rgw_cls_trim_olh_log_op() : ver(0) {}

  // 同时传入裁剪上界和标签，将进度限定在同一代头内。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(olh, bl);
    encode(ver, bl);
    encode(olh_tag, bl);
    ENCODE_FINISH(bl);
  }
  // 服务端从请求恢复目标、包含式上界和代次校验值。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(olh, bl);
    decode(ver, bl);
    decode(olh_tag, bl);
    DECODE_FINISH(bl);
  }
  static std::list<rgw_cls_trim_olh_log_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_trim_olh_log_op)

// 请求清除指定代次的逻辑头索引。
struct rgw_cls_bucket_clear_olh_op {
  // 按名称清理逻辑头和版本占位项，实例字段必须为空。
  cls_rgw_obj_key key;
  // 与当前头标签不符时返回 -ECANCELED，保留新一代逻辑头。
  std::string olh_tag;

  // 构造后由调用方配对填写键和标签。
  rgw_cls_bucket_clear_olh_op() {}

  // 把清除目标与调用方观察到的代次一起发送。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(olh_tag, bl);
    ENCODE_FINISH(bl);
  }

  // 解出标签后还要和索引中的当前值比较。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    decode(olh_tag, bl);
    DECODE_FINISH(bl);
  }

  static std::list<rgw_cls_bucket_clear_olh_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_cls_bucket_clear_olh_op)

// 从一个桶索引分片读取目录头和符合条件的对象页。
struct rgw_cls_list_op
{
  // 从该对象键之后继续，版本列表还需区分同名实例。
  cls_rgw_obj_key start_obj;
  // 当前页条数上限，零只取目录头。
  uint32_t num_entries;
  // 只扫描指定名称前缀下的对象。
  std::string filter_prefix;
  // 为假时隐藏非当前版本等不可见项。
  bool list_versions;
  // 非空时从过滤前缀之后查找分隔符，合并同一公共前缀。
  std::string delimiter;

  // 默认只请求头信息，且不列历史版本。
  rgw_cls_list_op() : num_entries(0), list_versions(false) {}

  // 第六版把条数放在首位，完整起点位于前缀之后。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(6, 4, bl);
    encode(num_entries, bl);
    encode(filter_prefix, bl);
    encode(start_obj, bl);
    // 在起点后依次附加版本列表开关和分隔符。
    encode(list_versions, bl);
    encode(delimiter, bl);
    ENCODE_FINISH(bl);
  }
  // 根据请求版本区分早期名称游标与完整对象键。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(6, 2, 2, bl);
    // 第四版以前名称在条数之前，不能再读后面的完整键。
    if (struct_v < 4) {
      decode(start_obj.name, bl);
    }
    decode(num_entries, bl);
    // 第三版开始支持服务端前缀筛选。
    if (struct_v >= 3) {
      decode(filter_prefix, bl);
    }
    // 第四版起游标可定位到具体实例。
    if (struct_v >= 4) {
      decode(start_obj, bl);
    }
    // 第五版以前没有列出历史版本的选项。
    if (struct_v >= 5) {
      decode(list_versions, bl);
    }
    // 第六版才允许服务端按分隔符合并前缀。
    if (struct_v >= 6) {
      decode(delimiter, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_list_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_list_op)

// 分片列举结果同时携带目录内容和扫描进度。
struct rgw_cls_list_ret {
  // 目录头包含分片统计，条目集合可以为空。
  rgw_bucket_dir dir;
  // 是否还有内容要扫描，不能由本页是否为空推断。
  bool is_truncated;

  // if is_truncated is true, starting marker for next iteration; this
  // is necessary as it's possible after maximum number of tries we
  // still might have zero entries to return, in which case we have to
  // at least move the ball forward
  // 空页被截断时服务端返回 RGWBIAdvanceAndRetryError，回调仍须解码游标以推进扫描。
  cls_rgw_obj_key marker;

  // cls_filtered is not transmitted; it is assumed true for versions
  // on/after 3 and false for prior versions; this allows the rgw
  // layer to know when an older osd (cls) does not do the filtering
  // 本地标记用于判断旧服务端是否需要客户端补做过滤。
  bool cls_filtered;

  // 新建响应默认已过滤且未截断，解码旧响应时再修正。
  rgw_cls_list_ret() :
    is_truncated(false),
    cls_filtered(true)
  {}

  // 线上只传目录、截断状态和游标，过滤能力由版本表达。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(4, 2, bl);
    encode(dir, bl);
    encode(is_truncated, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }
  // 先读取目录和截断状态，再恢复版本隐含的信息。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START_LEGACY_COMPAT_LEN(4, 2, 2, bl);
    decode(dir, bl);
    decode(is_truncated, bl);
    // 第三版起认为对象类已经执行过滤，不额外消耗字节。
    cls_filtered = struct_v >= 3;
    // 第四版才显式返回下次扫描起点。
    if (struct_v >= 4) {
      decode(marker, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_list_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_list_ret)

// 索引检查把已存头和重算头一起返回，供调用方比较。
struct rgw_cls_check_index_ret
{
  // 读取时分片实际保存的统计。
  rgw_bucket_dir_header existing_header;
  // 遍历索引后重算出的统计，返回结果本身不会修复分片。
  rgw_bucket_dir_header calculated_header;

  // 两份头各自初始化，随后由检查方法填充。
  rgw_cls_check_index_ret() {}

  // 先写原值再写重算值，二者类型相同且位置决定含义。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(existing_header, bl);
    encode(calculated_header, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序还原两份头，便于逐类比较。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(existing_header, bl);
    decode(calculated_header, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_check_index_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_check_index_ret)

// 在同一次分片头更新中按对象类别调整统计。
struct rgw_cls_bucket_update_stats_op
{
  // 为真时覆盖给定类别，为假时按增减量更新。
  bool absolute{false};
  // 每类的目标值或增量，未列出的类别不会被这一步覆盖。
  std::map<RGWObjCategory, rgw_bucket_category_stats> stats;
  // 仅增量模式可扣减，绝对模式携带非空扣减表会返回 -EINVAL。
  std::map<RGWObjCategory, rgw_bucket_category_stats> dec_stats;

  // 默认以增量方式更新，两个分类表初始为空。
  rgw_cls_bucket_update_stats_op() {}

  // 模式和增加表维持原位置，第二版在末尾追加扣减表。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(2, 1, bl);
    encode(absolute, bl);
    encode(stats, bl);
    encode(dec_stats, bl);
    ENCODE_FINISH(bl);
  }
  // 先恢复模式和分类值，组合是否合法由更新方法判断。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(2, bl);
    decode(absolute, bl);
    decode(stats, bl);
    // 第一版没有扣减表，新建请求无需扣减。
    if (struct_v >= 2)
      decode(dec_stats, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_cls_bucket_update_stats_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_cls_bucket_update_stats_op)

// 删除对象时允许按名称前缀保留部分扩展属性。
struct rgw_cls_obj_remove_op {
  // 空列表不要求保留属性，非空时服务端筛选匹配项。
  std::list<std::string> keep_attr_prefixes;

  // 传递筛选规则，属性值由服务端从原对象读取。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(keep_attr_prefixes, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复前缀列表后，删除方法据此选择是否需要读取属性。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(keep_attr_prefixes, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    encode_json("keep_attr_prefixes", keep_attr_prefixes, f);
  }

  static std::list<rgw_cls_obj_remove_op> generate_test_instances() {
    std::list<rgw_cls_obj_remove_op> o;
    o.emplace_back();
    o.back().keep_attr_prefixes.push_back("keep_attr_prefixes1");
    o.back().keep_attr_prefixes.push_back("keep_attr_prefixes2");
    o.back().keep_attr_prefixes.push_back("keep_attr_prefixes3");
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_obj_remove_op)

// 请求把执行上下文中的当前版本写入对象扩展属性。
struct rgw_cls_obj_store_pg_ver_op {
  // 目标属性名由调用方指定，版本值取自 cls_current_version。
  std::string attr;

  // 只编码属性名，不允许请求携带替代版本值。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(attr, bl);
    ENCODE_FINISH(bl);
  }

  // 解出写入位置后，服务端再编码版本并设置属性。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(attr, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("attr", attr);
  }

  static std::list<rgw_cls_obj_store_pg_ver_op> generate_test_instances() {
    std::list<rgw_cls_obj_store_pg_ver_op> o;
    o.emplace_back();
    o.back().attr = "attr";
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_obj_store_pg_ver_op)

// 用匹配前缀的扩展属性是否存在作为后续操作的条件。
struct rgw_cls_obj_check_attrs_prefix {
  // 前缀不能为空，否则服务端返回 -EINVAL。
  std::string check_prefix;
  // 为真时存在即取消，为假时不存在即取消，均返回 -ECANCELED。
  bool fail_if_exist;

  // 默认要求至少有一个匹配的属性。
  rgw_cls_obj_check_attrs_prefix() : fail_if_exist(false) {}

  // 将前缀与触发失败的存在状态一起发送。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(check_prefix, bl);
    encode(fail_if_exist, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端按解出的极性比较扫描结果。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(check_prefix, bl);
    decode(fail_if_exist, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("check_prefix", check_prefix);
    f->dump_bool("fail_if_exist", fail_if_exist);
  }

  static std::list<rgw_cls_obj_check_attrs_prefix> generate_test_instances() {
    std::list<rgw_cls_obj_check_attrs_prefix> o;
    o.emplace_back();
    o.back().check_prefix = "prefix";
    o.back().fail_if_exist = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_obj_check_attrs_prefix)

// 请求按给定关系比较对象修改时间与时间门限。
struct rgw_cls_obj_check_mtime {
  // 作为比较右侧的实时时间点。
  ceph::real_time mtime;
  // 对象时间在左侧，未知比较类型返回 -EINVAL，条件不成立返回 -ECANCELED。
  RGWCheckMTimeType type;
  // 为假时去掉双方纳秒部分，按整秒比较。
  bool high_precision_time;

  // 默认检查修改时间是否在同一秒内。
  rgw_cls_obj_check_mtime() : type(CLS_RGW_CHECK_TIME_MTIME_EQ), high_precision_time(false) {}

  // 按时间、单字节关系码和精度开关的顺序编码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(mtime, bl);
    encode((uint8_t)type, bl);
    encode(high_precision_time, bl);
    ENCODE_FINISH(bl);
  }

  // 解码只恢复比较参数，具体关系由服务端分派。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(mtime, bl);
    uint8_t c;
    decode(c, bl);
    // 把单字节值转回枚举，此处不校验取值范围。
    type = (RGWCheckMTimeType)c;
    // 第一版没有精度位，沿用整秒比较。
    if (struct_v >= 2) {
      decode(high_precision_time, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_cls_obj_check_mtime)

// 把一批用量增量交给对象类合并到时间索引和用户索引。
struct rgw_cls_usage_log_add_op {
  // 每条记录按付款人优先、所有者兜底的规则确定记账用户。
  rgw_usage_log_info info;
  // 协议附带的用户字段，当前写入方法从各条记录选择记账身份。
  rgw_user user;

  // 第二版在用量批次之后写入用户的字符串表示。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(info, bl);
    encode(user.to_str(), bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复可独立用于记账的批次，再读取附加身份。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(info, bl);
    // 第一版只有记录集合，不能继续读取用户字符串。
    if (struct_v >= 2) {
      std::string s;
      decode(s, bl);
      // 从协议字符串恢复用户标识的组成部分。
      user.from_str(s);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_object("info", info);
    f->dump_string("user", user.to_str());
  }

  static std::list<rgw_cls_usage_log_add_op> generate_test_instances() {
    std::list<rgw_cls_usage_log_add_op> o;
    o.emplace_back();
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_usage_log_add_op)

// 按命名空间查找单条原始桶索引记录。
struct rgw_cls_bi_get_op {
  // 同一个对象名可对应普通项、版本实例和逻辑头。
  cls_rgw_obj_key key;
  // 类型决定服务端如何把对象键转换为实际的 OMAP 键。
  BIIndexType type; /* namespace: plain, instance, olh */

  // 未指定类型时直接以普通对象名查询。
  rgw_cls_bi_get_op() : type(BIIndexType::Plain) {}

  // 在对象键后用单字节固定命名空间编号。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode((uint8_t)type, bl);
    ENCODE_FINISH(bl);
  }

  // 还原逻辑键和类型，实际索引键由查找方法构造。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(key, bl);
    uint8_t c;
    decode(c, bl);
    // 枚举转换不检查合法性，未知类型交给服务端拒绝。
    type = (BIIndexType)c;
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_stream("key") << key;
    f->dump_int("type", (int)type);
  }

  static std::list<rgw_cls_bi_get_op> generate_test_instances() {
    std::list<rgw_cls_bi_get_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().key.name = "key";
    o.back().key.instance = "instance";
    o.back().type = BIIndexType::Plain;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_get_op)

// 返回原始索引键值，保留条目所属的命名空间。
struct rgw_cls_bi_get_ret {
  // 数据仍是对应类型的编码内容，调用方可据类型继续解析。
  rgw_cls_bi_entry entry;

  // 新建结果等待查询填入实际索引项。
  rgw_cls_bi_get_ret() {}

  // 用统一外层结构封装不同命名空间的记录。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端取出条目后仍能访问原始值缓冲区。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("entry", entry.idx);
  }

  static std::list<rgw_cls_bi_get_ret> generate_test_instances() {
    std::list<rgw_cls_bi_get_ret> o;
    o.emplace_back();
    o.back().entry.idx = "entry";
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_get_ret)

// 直接按索引键写入或移除一条记录。
struct rgw_cls_bi_put_op {
  // 重分片删除标记要求移除该键，其余类型使用携带的数据覆盖。
  rgw_cls_bi_entry entry;

  // 由调用方提供已构造的原始索引条目。
  rgw_cls_bi_put_op() {}

  // 将类型、实际索引键和数据作为一个条目发送。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端按解出的条目类型选择删除或写值。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("entry", entry.idx);
  }

  static std::list<rgw_cls_bi_put_op> generate_test_instances() {
    std::list<rgw_cls_bi_put_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().entry.idx = "entry";
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_put_op)

// 批量导入索引并更新分类统计，超过单次 OMAP 条数限制会返回 -E2BIG。
struct rgw_cls_bi_put_entries_op {
  // 删除标记单独移除，其他项汇入批量写入集合。
  std::vector<rgw_cls_bi_entry> entries;
  // 为真时预读同键旧值并扣除已计入的统计，避免覆盖时重复累计。
  bool check_existing = false;

  // 整批条目共用末尾的旧值检查开关。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(check_existing, bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复整批数据，再确定是否需要读取目标分片的旧记录。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(check_existing, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;

  static std::list<rgw_cls_bi_put_entries_op> generate_test_instances() {
    std::list<rgw_cls_bi_put_entries_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().entries.push_back({.idx = "entry"});
    o.back().check_existing = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_put_entries_op)

// 分页读取原始桶索引或重分片期间记录的变更。
struct rgw_cls_bi_list_op {
  // 请求条数受服务端 MAX_BI_LIST_ENTRIES 限制。
  uint32_t max;
  // 普通扫描时可限定对象名，重分片日志分支不使用此过滤条件。
  std::string name_filter; // limit result to one object and its instances
  // 传回上次扫描的键，避免在多个索引区间从头遍历。
  std::string marker;
  // 为真时只走重分片日志路径，跳过普通项、实例和逻辑头的分段扫描。
  bool reshardlog;

  // 默认读取普通索引，调用方需给出页大小。
  rgw_cls_bi_list_op() : max(0), reshardlog(false) {}

  // 在原有条数、名称和位置之后追加扫描来源。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(max, bl);
    encode(name_filter, bl);
    encode(marker, bl);
    encode(reshardlog, bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复两种扫描共用的分页参数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(max, bl);
    decode(name_filter, bl);
    decode(marker, bl);
    // 第一版没有来源开关，新建请求继续读取普通索引。
    if (struct_v >= 2) {
      decode(reshardlog, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("max", max);
    f->dump_string("name_filter", name_filter);
    f->dump_string("marker", marker);
    f->dump_bool("reshardlog", reshardlog);
  }

  static std::list<rgw_cls_bi_list_op> generate_test_instances() {
    std::list<rgw_cls_bi_list_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().max = 100;
    o.back().name_filter = "name_filter";
    o.back().marker = "marker";
    o.back().reshardlog = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_list_op)

// 返回保留类型和原始键值的一页索引记录。
struct rgw_cls_bi_list_ret {
  // 按服务端扫描顺序保存，续读时可取末项的索引键。
  std::list<rgw_cls_bi_entry> entries;
  // 额外探测到记录或底层仍有后续键时标记截断。
  bool is_truncated;

  // 默认视为末页，由列举方法根据扫描进度修正。
  rgw_cls_bi_list_ret() : is_truncated(false) {}

  // 除条目外只传截断状态，没有独立的下页游标字段。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(is_truncated, bl);
    ENCODE_FINISH(bl);
  }

  // 还原有序记录和是否需要继续扫描的标志。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(is_truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_bool("is_truncated", is_truncated);
    encode_json("entries", entries, f);
  }

  static std::list<rgw_cls_bi_list_ret> generate_test_instances() {
    std::list<rgw_cls_bi_list_ret> o;
    o.emplace_back();
    o.emplace_back();
    o.back().entries.push_back(rgw_cls_bi_entry());
    o.back().entries.push_back(rgw_cls_bi_entry());
    o.back().entries.back().idx = "entry";
    o.back().is_truncated = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_bi_list_ret)

// 按时间区间分页汇总用量，可进一步限定记账用户和桶。
struct rgw_cls_usage_log_read_op {
  // 起始时间为纪元秒，包含相等的记录。
  uint64_t start_epoch;
  // 结束时间为纪元秒，到达该值即停止计入。
  uint64_t end_epoch;
  // 空字符串走时间索引，指定用户则走用户索引。
  std::string owner;
  // 为空时不限制桶，非空时逐条对照桶名。
  std::string bucket;

  // 首次置空，续读原样传回响应中的扫描位置。
  std::string iter;  // should be empty for the first call, non empty for subsequent calls
  // 限制扫描条数，零取服务端默认值，聚合后的结果数可能更少。
  uint32_t max_entries;

  // 保留第一版的游标和上限位置，把桶过滤条件追加到尾部。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(start_epoch, bl);
    encode(end_epoch, bl);
    encode(owner, bl);
    encode(iter, bl);
    encode(max_entries, bl);
    encode(bucket, bl);
    ENCODE_FINISH(bl);
  }

  // 依次恢复时间范围、用户和分页状态，不能按字段声明顺序取桶名。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(start_epoch, bl);
    decode(end_epoch, bl);
    decode(owner, bl);
    decode(iter, bl);
    decode(max_entries, bl);
    // 第二版起才可指定单桶查询。
    if (struct_v >= 2) {
      decode(bucket, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("start_epoch", start_epoch);
    f->dump_unsigned("end_epoch", end_epoch);
    f->dump_string("owner", owner);
    f->dump_string("bucket", bucket);
    f->dump_string("iter", iter);
    f->dump_unsigned("max_entries", max_entries);
  }

  static std::list<rgw_cls_usage_log_read_op> generate_test_instances() {
    std::list<rgw_cls_usage_log_read_op> o;
    o.emplace_back();
    o.back().start_epoch = 1;
    o.back().end_epoch = 2;
    o.back().owner = "owner";
    o.back().bucket = "bucket";
    o.back().iter = "iter";
    o.back().max_entries = 100;
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_usage_log_read_op)

// 返回本页汇总值以及继续扫描原始记录所需的位置。
struct rgw_cls_usage_log_read_ret {
  // 按记账用户和桶归并，同一组的多条时间记录累加到一起。
  std::map<rgw_user_bucket, rgw_usage_log_entry> usage;
  // 指示底层扫描是否还有后续记录。
  bool truncated;
  // 截断时提供下一次请求的 iter，不能由聚合键推算。
  std::string next_iter;

  // 在汇总表后写入截断状态和实际扫描位置。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(usage, bl);
    encode(truncated, bl);
    encode(next_iter, bl);
    ENCODE_FINISH(bl);
  }

  // 读取方依据分页状态续读，跨页同组数据仍可能需要合并。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(usage, bl);
    decode(truncated, bl);
    decode(next_iter, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_bool("truncated", truncated);
    f->dump_string("next_iter", next_iter);
    encode_json("usage", usage, f);
  }

  static std::list<rgw_cls_usage_log_read_ret> generate_test_instances() {
    std::list<rgw_cls_usage_log_read_ret> o;
    o.emplace_back();
    o.back().next_iter = "123";
    o.back().truncated = true;
    o.back().usage.clear();
    o.emplace_back();
    o.back().usage[rgw_user_bucket("user1", "bucket1")] = rgw_usage_log_entry();
    o.back().usage[rgw_user_bucket("user2", "bucket2")] = rgw_usage_log_entry();
    o.back().truncated = true;
    o.back().next_iter = "next_iter";
    return o;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_usage_log_read_ret)

// 按范围分批清理用量记录，同步客户端重复调用直到收到 -ENODATA。
struct rgw_cls_usage_log_trim_op {
  // 起点按纪元秒指定，包含该秒。
  uint64_t start_epoch;
  // 终点按纪元秒指定，保留该秒及之后的数据。
  uint64_t end_epoch;
  // 指定用户时从用户索引定位，空值按时间遍历。
  std::string user;
  // 仅清理匹配的桶，空值不加桶限制。
  std::string bucket;

  // 第三版沿用第二版的时间和用户字段，在末尾增加桶名。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 2, bl);
    encode(start_epoch, bl);
    encode(end_epoch, bl);
    encode(user, bl);
    encode(bucket, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复裁剪范围，服务端据匹配记录同时删除时间键和用户键。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(start_epoch, bl);
    decode(end_epoch, bl);
    decode(user, bl);
    // 旧版请求没有单桶限制。
    if (struct_v >= 3) {
      decode(bucket, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("start_epoch", start_epoch);
    f->dump_unsigned("end_epoch", end_epoch);
    f->dump_string("user", user);
    f->dump_string("bucket", bucket);
  }

  static std::list<rgw_cls_usage_log_trim_op> generate_test_instances() {
    std::list<rgw_cls_usage_log_trim_op> ls;
    rgw_cls_usage_log_trim_op m;
    m.start_epoch = 1;
    m.end_epoch = 2;
    m.user = "user";
    m.bucket = "bucket";
    ls.push_back(std::move(m));
    return ls;
  }
};
WRITE_CLASS_ENCODER(rgw_cls_usage_log_trim_op)

// 登记待回收的对象链，旧式双索引和队列入队共用此请求。
struct cls_rgw_gc_set_entry_op {
  // 相对服务端当前时间的等待秒数，零表示不额外延迟。
  uint32_t expiration_secs;
  // 标签标识整条链，服务端重新计算其中的到期时间。
  cls_rgw_gc_obj_info info;
  // 默认延迟为零，提交前由调用方填入对象链。
  cls_rgw_gc_set_entry_op() : expiration_secs(0) {}

  // 先传固定宽度的等待秒数，再传长度随链变化的回收信息。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(expiration_secs, bl);
    encode(info, bl);
    ENCODE_FINISH(bl);
  }

  // 两种后端都从这里取得延迟和对象链，再按自己的存储方式登记。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(expiration_secs, bl);
    decode(info, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_set_entry_op> generate_test_instances();

  // 供 RGW 拆分长链时估算请求字节数，不需要先生成整个缓冲区。
  size_t estimate_encoded_size() const {
    // 外层头含版本、兼容版本和四字节长度。
    constexpr size_t start_overhead = sizeof(__u8) + sizeof(__u8) + sizeof(ceph_le32); // version and length prefix
    // 延迟字段固定占四字节，与等待时长无关。
    constexpr size_t expr_secs_overhead = sizeof(__u32); // expiration_seconds_overhead
    // 标签和链中各对象的变长开销由嵌套结构估算。
    return start_overhead + expr_secs_overhead + info.estimate_encoded_size();
  }
};
WRITE_CLASS_ENCODER(cls_rgw_gc_set_entry_op)

// 旧式回收索引通过标签找到原链并重排到期时间。
struct cls_rgw_gc_defer_entry_op {
  // 从本次处理时刻重新计算延迟秒数，不在旧到期时间上累加。
  uint32_t expiration_secs;
  // 查询名称索引所需的标签，找不到原记录时返回查找错误。
  std::string tag;
  // 默认按当前时间重新排期。
  cls_rgw_gc_defer_entry_op() : expiration_secs(0) {}

  // 延期只需传秒数和标签，无需再次发送整条链。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(expiration_secs, bl);
    encode(tag, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端读回原链后复用登记逻辑，时间索引写入失败时尝试清理名称键并返回原错误。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(expiration_secs, bl);
    decode(tag, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_defer_entry_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_gc_defer_entry_op)

// 旧式时间索引和回收队列共用分页请求，游标只在对应后端解释。
struct cls_rgw_gc_list_op {
  // 首次为空，旧索引续读使用完整时间键，队列续读使用队列位置。
  std::string marker;
  // 零让后端选择默认页大小，旧索引默认取 128 条。
  uint32_t max;
  // 为真时只列到期项，旧索引扫描到当前时间键即停止。
  bool expired_only;

  // 默认只看已到期的链，兼容没有过滤位的第一版请求。
  cls_rgw_gc_list_op() : max(0), expired_only(true) {}

  // 第二版将到期过滤开关放在游标和上限之后。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(marker, bl);
    encode(max, bl);
    encode(expired_only, bl);
    ENCODE_FINISH(bl);
  }

  // 先读取各版共有的扫描位置和条数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(marker, bl);
    decode(max, bl);
    // 只有第二版及以后能够明确请求列出未到期项。
    if (struct_v >= 2) {
      decode(expired_only, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_list_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_gc_list_op)

// 一页待回收链及续读状态，收到此响应时尚未执行链内对象的回收。
struct cls_rgw_gc_list_ret {
  // 按扫描顺序交给回收器逐链处理，每条链可含多个数据对象。
  std::list<cls_rgw_gc_obj_info> entries;
  // 截断时保存后端给出的续读位置，不能用链标签替代。
  std::string next_marker;
  // 到达时间边界也会结束本次扫描，即使还有未到期记录。
  bool truncated;

  // 默认视为扫描结束，后端有更多候选项时再标记截断。
  cls_rgw_gc_list_ret() : truncated(false) {}

  // 第二版把游标插在列表和原有截断位之间。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(entries, bl);
    encode(next_marker, bl);
    encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端完整解码后才交出条目和进度，缓冲区异常映射为 -EIO。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(entries, bl);
    // 第一版列表后直接跟截断位，不能把它当成字符串长度。
    if (struct_v >= 2)
      decode(next_marker, bl);
    // 两个版本都需要读取末尾的截断状态。
    decode(truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_list_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_gc_list_ret)

// 按标签批量清理旧式回收索引，链内对象的引用由回收器另行释放。
struct cls_rgw_gc_remove_op {
  // 逐个查名称索引以确定时间键，标签已不存在时继续处理下一项。
  std::vector<std::string> tags;

  // 空批次不会触发任何索引删除。
  cls_rgw_gc_remove_op() {}

  // 回收器等待同标签的尾对象操作成功或报缺失后才批量提交，空链可直接排队。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(tags, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复标签序列后逐项先删时间键再删名称键，缺键以外的错误会中止处理。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(tags, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_gc_remove_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_gc_remove_op)

// 从分片内的桶索引变更日志读取一页操作。
struct cls_rgw_bi_log_list_op {
  // 服务端补上日志命名空间前缀，从该位置之后取键。
  std::string marker;
  // 传给底层 OMAP 扫描的记录数上限。
  uint32_t max;

  // 上限初始为零，由请求方填写实际页大小。
  cls_rgw_bi_log_list_op() : max(0) {}

  // 依次发送日志位置和本轮读取预算。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    encode(max, bl);
    ENCODE_FINISH(bl);
  }

  // 还原相对位置，日志键前缀由服务端添加。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(marker, bl);
    decode(max, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_bi_log_list_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_bi_log_list_op)

// 请求删除分片日志中起点之后、终点以内的记录。
struct cls_rgw_bi_log_trim_op {
  // 先查找严格大于起点的首键，避免重复删除边界。
  std::string start_marker;
  // 非空终点会追加零字节以包含该键，空值延伸到下一命名空间之前。
  std::string end_marker;

  // 默认两端为空，可覆盖整个日志区间。
  cls_rgw_bi_log_trim_op() {}

  // 只发送相对标记，由服务端补齐日志前缀和删除区间的排他上界。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(start_marker, bl);
    encode(end_marker, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复两端位置后服务端先探测首键，无可删记录时可返回 -ENODATA。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(start_marker, bl);
    decode(end_marker, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_bi_log_trim_op> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_bi_log_trim_op)

// 返回分片内日志记录和分页状态。
struct cls_rgw_bi_log_list_ret {
  // 保留日志顺序及每条记录的标识，供同步端推进进度。
  std::list<rgw_bi_log_entry> entries;
  // 表示日志区间内仍需继续读取。
  bool truncated;

  // 默认未截断，遍历到其他命名空间时也会结束本页。
  cls_rgw_bi_log_list_ret() : truncated(false) {}

  // 将日志列表和截断位交给同一次读操作的完成回调。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  // 回调解出记录和分页状态后交给请求方。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_bi_log_list_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_bi_log_list_ret)

// 读取生命周期分片中紧随给定位置的一条任务。
struct cls_rgw_lc_get_next_entry_op {
  // 这是排他的起点，服务端只从其后取一个键。
  std::string marker;
  // 空起点用于从分片开头查找。
  cls_rgw_lc_get_next_entry_op() {}

  // 请求只传位置，单条上限由方法固定。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }

  // 解出的标记直接作为 OMAP 范围查询的起点。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(marker, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_next_entry_op)

// 返回下一条生命周期任务，扫描结束时服务端仍可编码默认条目。
struct cls_rgw_lc_get_next_entry_ret {
  // 桶标识、开始时间和处理状态共同描述任务。
  cls_rgw_lc_entry entry;

  // 未找到后继时保留默认条目。
  cls_rgw_lc_get_next_entry_ret() {}

  // 新响应要求读端能识别第二版完整任务格式。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 兼容早期只返回桶和状态的二元组。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    // 第一版先按字符串和有符号状态值读取。
    if (struct_v < 2) {
      std::pair<std::string, int> oe;
      decode(oe, bl);
      // 旧记录缺少开始时间，补零后转换为统一的任务结构。
      entry = {oe.first, 0 /* start */, uint32_t(oe.second)};
    } else {
      // 第二版起直接恢复完整任务。
      decode(entry, bl);
    }
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_next_entry_ret)

// 按确定的桶键查询生命周期任务。
struct cls_rgw_lc_get_entry_op {
  // 此处标记就是要读取的键，与取下一条的排他游标不同。
  std::string marker;
  // 默认构造供服务端从输入缓冲区填入键。
  cls_rgw_lc_get_entry_op() {}
  // 客户端复制查找键，构造后不依赖原字符串的生命周期。
  cls_rgw_lc_get_entry_op(const std::string& _marker) : marker(_marker) {}

  // 发送精确查找所需的完整键。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }

  // 解出后直接读取该键，缺失时由查询方法返回错误。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(marker, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_entry_op)

// 返回精确命中的生命周期任务，兼容第一版曾使用的两种布局。
struct cls_rgw_lc_get_entry_ret {
  // 统一保存新旧响应转换后的任务字段。
  cls_rgw_lc_entry entry;

  // 客户端先创建接收对象，再解析返回缓冲区。
  cls_rgw_lc_get_entry_ret() {}
  // 服务端把已读出的任务移入响应，省去桶名复制。
  cls_rgw_lc_get_entry_ret(cls_rgw_lc_entry&& _entry)
    : entry(std::move(_entry)) {}

  // 第二版明确要求接收端支持完整条目。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 只有第一版需要试读和回退，第二版的解码错误直接向外传播。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    // 第一版版本号不足以区分完整条目和旧二元组。
    if (struct_v < 2) {
      /* there was an unmarked change in the encoding during v1, so
       * if the sender version is v1, try decoding both ways (sorry) */
      // 保存正文起点，因为失败的试读可能已经消耗部分字节。
      ceph::buffer::list::const_iterator save_bl = bl;
      try {
	// 优先尝试带开始时间的结构。
	decode(entry, bl);
      // 仅缓冲区解码异常触发旧格式重试。
      } catch (ceph::buffer::error& e) {
	std::pair<std::string, int> oe;
	// 回到试读前的位置，避免从失败处误读桶名长度。
	bl = save_bl;
	// 若二元组也无法解码，异常继续交给调用方。
	decode(oe, bl);
	entry.bucket = oe.first;
	// 旧数据没有开始时间，保留桶名和状态并显式补零。
	entry.start_time = 0;
	entry.status = oe.second;
      }
    } else {
      // 新版无需猜测格式，直接读取完整条目。
      decode(entry, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<cls_rgw_lc_get_entry_ret> generate_test_instances();
};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_entry_ret)

// 从生命周期分片删除一条桶任务。
struct cls_rgw_lc_rm_entry_op {
  // 请求携带整个条目，服务端仅用桶键删除，不比较状态。
  cls_rgw_lc_entry entry;
  // 调用方需填入要删除的桶标识。
  cls_rgw_lc_rm_entry_op() {}

  // 新请求沿用完整任务的第二版表示。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 先统一新旧任务格式，再交给按桶键删除的逻辑。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    // 旧请求只提供桶名和状态。
    if (struct_v < 2) {
      std::pair<std::string, int> oe;
      decode(oe, bl);
      // 补齐缺失的开始时间，删除目标仍由第一项确定。
      entry = {oe.first, 0 /* start */, uint32_t(oe.second)};
    } else {
      // 新请求直接提供可提取桶键的完整条目。
      decode(entry, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_rm_entry_op)

// 按桶键写入生命周期任务的最新状态。
struct cls_rgw_lc_set_entry_op {
  // 桶字段既是 OMAP 键，也保存在编码后的任务值中。
  cls_rgw_lc_entry entry;
  // 由调用方填入要持久化的任务进度。
  cls_rgw_lc_set_entry_op() {}

  // 第二版发送包含开始时间的完整任务。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 2, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 对象类先把请求转换成可统一写入的任务结构。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    // 第一版使用桶名与状态的二元组。
    if (struct_v < 2) {
      std::pair<std::string, int> oe;
      decode(oe, bl);
      // 把旧状态转为无符号值并将缺失的开始时间置零。
      entry = {oe.first, 0 /* start */, uint32_t(oe.second)};
    } else {
      // 新版保留调用方提供的开始时间。
      decode(entry, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("bucket", entry.bucket);
    f->dump_int("start_time", entry.start_time);
    f->dump_int("status", entry.status);
  }

  static std::list<cls_rgw_lc_set_entry_op> generate_test_instances() {
    std::list<cls_rgw_lc_set_entry_op> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().entry.bucket = "foo";
    ls.back().entry.start_time = 123;
    ls.back().entry.status = 456;
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_set_entry_op)

// 保存生命周期分片的整体扫描进度。
struct cls_rgw_lc_put_head_op {
  // 分片头记录扫描日期和位置，独立于各桶任务的状态。
  cls_rgw_lc_obj_head head;


  // 调用方在提交前设置本轮扫描进度。
  cls_rgw_lc_put_head_op() {}

  // 用请求结构包裹分片头，便于单独演进协议版本。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(head, bl);
    ENCODE_FINISH(bl);
  }

  // 解包后服务端只将内部头结构写入 OMAP 头部。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(head, bl);
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(cls_rgw_lc_put_head_op)

// 读取生命周期分片头的结果。
struct cls_rgw_lc_get_head_ret {
  // 若底层头部为空，服务端把开始日期置零并清空游标。
  cls_rgw_lc_obj_head head;

  // 为服务端填值或客户端解码预留头结构。
  cls_rgw_lc_get_head_ret() {}

  // 将恢复扫描所需的分片进度放入读响应。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(head, bl);
    ENCODE_FINISH(bl);
  }

  // 取回上次记录的扫描位置和日期。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(head, bl);
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(cls_rgw_lc_get_head_ret)

// 分页列举生命周期任务，请求版本还决定响应中的集合格式。
struct cls_rgw_lc_list_entries_op {
  // 从此桶键之后继续遍历。
  std::string marker;
  // 直接传给 OMAP 的条数上限，调用方按本页需求填写。
  uint32_t max_entries = 0;
  // 服务端解码时记下请求版本，不单独占用正文。
  uint8_t compat_v{0};

  // 构造时尚未从请求头取得对端版本。
  cls_rgw_lc_list_entries_op() {}

  // 当前客户端固定发送第三版，正文仍只有起点和条数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    encode(marker, bl);
    encode(max_entries, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端在读取分页参数时同时获取响应格式依据。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    // 保存实际发送版本，构造返回值时据此选择旧映射或新向量。
    compat_v = struct_v;
    decode(marker, bl);
    decode(max_entries, bl);
    DECODE_FINISH(bl);
  }

};
WRITE_CLASS_ENCODER(cls_rgw_lc_list_entries_op)

// 在内存中统一使用任务向量，线上布局按请求版本选择。
struct cls_rgw_lc_list_entries_ret {
  // 保存扫描顺序和每个桶的完整任务状态。
  std::vector<cls_rgw_lc_entry> entries;
  // 第一版读端不取此字段，默认认为没有后续页。
  bool is_truncated{false};
  // 控制返回的结构版本及任务集合表示。
  uint8_t compat_v;

// 服务端传入请求版本，未指定时使用第三版。
cls_rgw_lc_list_entries_ret(uint8_t compat_v = 3)
  : compat_v(compat_v) {}

  // 版本头和正文布局必须使用同一个兼容版本。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(compat_v, 1, bl);
    // 前两版读端只认识桶名到状态的映射。
    if (compat_v <= 2) {
      std::map<std::string, int> oes;
      // 逐项投影到旧映射，开始时间无法随该格式传递。
      std::for_each(entries.begin(), entries.end(),
                   [&oes](const cls_rgw_lc_entry& elt)
                     {oes.insert({elt.bucket, elt.status});});
      // 按桶键顺序发送旧格式集合。
      encode(oes, bl);
    } else {
      // 第三版起保留包含开始时间的完整任务向量。
      encode(entries, bl);
    }
    // 写端总在集合后追加截断位，第一版读端不显式取它。
    encode(is_truncated, bl);
    ENCODE_FINISH(bl);
  }

  // 以响应头中的版本为准恢复任务列表。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(3, bl);
    // 保存实际收到的格式，覆盖构造时选择的版本。
    compat_v = struct_v;
    // 前两版先读取按桶名排序的状态表。
    if (struct_v <= 2) {
      std::map<std::string, int> oes;
      decode(oes, bl);
      // 逐桶追加任务，旧格式缺失的开始时间统一补零。
      std::for_each(oes.begin(), oes.end(),
		    [this](const std::pair<std::string, int>& oe)
		      {entries.push_back({oe.first, 0 /* start */,
					  uint32_t(oe.second)});});
    } else {
      // 第三版可直接解出完整任务序列。
      decode(entries, bl);
    }
    // 第二版起显式读取截断位，当前客户端封装排序后只交出条目。
    if (struct_v >= 2) {
      decode(is_truncated, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_rgw_lc_list_entries_ret)

// 更新分段上传的单个分段，服务端合并历史前缀以识别过时写入。
struct cls_rgw_mp_upload_part_info_update_op {
  // 上传元数据对象中定位该分段的 OMAP 键。
  std::string part_key;
  // 新清单前缀若已在合并后的历史集合中，服务端返回 -EEXIST。
  RGWUploadPartInfo info;

  // 构造后需配对设置分段键和新清单信息。
  cls_rgw_mp_upload_part_info_update_op() {}

  // 一次发送目标键与替换内容，旧清单由服务端读取。
  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(part_key, bl);
    encode(info, bl);
    ENCODE_FINISH(bl);
  }

  // 解出两者后按同一个键读取旧值、检查前缀并写回。
  void decode(buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(part_key, bl);
    decode(info, bl);
    DECODE_FINISH(bl);
  }

  static std::list<cls_rgw_mp_upload_part_info_update_op> generate_test_instances();
  void dump(Formatter* f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_mp_upload_part_info_update_op)

// 向重分片任务表登记任务，可要求仅在键不存在时创建。
struct cls_rgw_reshard_add_op {
  // 任务中的租户和桶名用于生成查找键。
  cls_rgw_reshard_entry entry;

  // true -> will not overwrite existing entry
  // 开启时同键任务已存在会返回 -EEXIST。
  bool create_only {false};

  // 默认允许更新已有任务。
  cls_rgw_reshard_add_op() {}

  // 第二版在任务正文后增加防覆盖选项。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(entry, bl);
    encode(create_only, bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复任务，再决定是否要在写入前检查已有键。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(entry, bl);
    // 显式清掉旧值，避免复用对象解码第一版时误启防覆盖。
    create_only = false;
    // 第二版才从请求中取调用方指定的策略。
    if (struct_v >= 2) {
      decode(create_only, bl);
    }
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_add_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_add_op)

// 按任务键顺序分页读取重分片队列。
struct cls_rgw_reshard_list_op {
  // 零虽让底层按默认上限取键，但装填循环仍以原值为界，因此不会返回任务。
  uint32_t max{0};
  // 从上轮最后一个任务键之后开始。
  std::string marker;

  // 默认起点为空，调用方需设置正数页大小才能取得条目。
  cls_rgw_reshard_list_op() {}

  // 先发送页大小，再发送排他的任务游标。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(max, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端解出原始上限后另行限制底层取键数量。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(max, bl);
    decode(marker, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_list_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_list_op)


// 返回一批已解码的重分片任务。
struct cls_rgw_reshard_list_ret {
  // 按任务键顺序排列，可从末项重建续读位置。
  std::list<cls_rgw_reshard_entry> entries;
  // 来自底层取键操作，和最终装入列表的数量分开计算。
  bool is_truncated{false};

  // 初始化为空页，实际截断状态由 OMAP 查询填入。
  cls_rgw_reshard_list_ret() {}

  // 将任务列表和底层分页状态一起返回。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(is_truncated, bl);
    ENCODE_FINISH(bl);
  }

  // 读取方据截断标志判断是否还需查询当前任务分片。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entries, bl);
    decode(is_truncated, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_list_ret> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_list_ret)

// 根据任务描述中的桶身份查找已有重分片任务。
struct cls_rgw_reshard_get_op {
  // 服务端调用 get_key 生成查找键，其余任务内容以存储值为准。
  cls_rgw_reshard_entry entry;

  // 请求方只需准备生成任务键所需的字段。
  cls_rgw_reshard_get_op() {}

  // 使用任务结构传递查找条件，避免另定键编码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 解码后按生成的键精确读取任务。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_get_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_get_op)

// 返回任务表中实际保存的重分片计划。
struct cls_rgw_reshard_get_ret {
  // 包括当前记录所指的桶实例，可能和查询模板不同。
  cls_rgw_reshard_entry entry;

  // 查找成功后才填入存储的任务。
  cls_rgw_reshard_get_ret() {}

  // 将命中记录封装到单条查询响应中。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端恢复完整任务，后续可据桶实例校验删除目标。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_get_ret> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_get_ret)

// 删除重分片任务时可限定桶实例，避免误删同名新桶的任务。
struct cls_rgw_reshard_remove_op {
  // 租户限定任务键所属的命名空间。
  std::string tenant;
  // 桶名与租户共同构成查找键。
  std::string bucket_name;
  // 非空时额外比对记录中的实例标识，不匹配则成功返回并保留任务。
  std::string bucket_id;

  // 默认实例标识为空，未填写时不会校验桶代次。
  cls_rgw_reshard_remove_op() {}

  // 把定位字段与可选的实例校验值分开发送。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(tenant, bl);
    encode(bucket_name, bl);
    encode(bucket_id, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端先取记录再校验实例，当前实现即使删键报错也记日志并返回成功。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(tenant, bl);
    decode(bucket_name, bl);
    decode(bucket_id, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_reshard_remove_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_reshard_remove_op)

// 设置桶索引分片头上的重分片状态。
struct cls_rgw_set_bucket_resharding_op  {
  // 虽传入实例结构，当前方法只取其中的 reshard_status。
  cls_rgw_bucket_instance_entry entry;

  // 将状态随实例结构发送，目标分片由外层对象操作选定。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entry, bl);
    ENCODE_FINISH(bl);
  }

  // 解码后服务端读取现有分片头，只更新其中的状态。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(entry, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_set_bucket_resharding_op> generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_set_bucket_resharding_op)

// 清空目标分片头中的新实例信息。
struct cls_rgw_clear_bucket_resharding_op {
  // 无需额外参数，仍写出版本和长度供服务端检查。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ENCODE_FINISH(bl);
  }

  // 空正文也要消费结构头，再由清除方法读改分片头。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    DECODE_FINISH(bl);
  }
  static std::list<cls_rgw_clear_bucket_resharding_op>generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_clear_bucket_resharding_op)

// 通过只读检查决定是否允许复合操作继续。
struct cls_rgw_guard_bucket_resharding_op  {
  // 重分片进行中或记录阶段日志量达阈值时原样返回该值，零不会报告失败。
  int ret_err{0};

  // 让调用方指定阻止后续操作时所需的错误码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(ret_err, bl);
    ENCODE_FINISH(bl);
  }

  // 读出返回码后，是否触发仍由当前分片头和配置决定。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(ret_err, bl);
    DECODE_FINISH(bl);
  }

  static std::list<cls_rgw_guard_bucket_resharding_op>generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_guard_bucket_resharding_op)

// 查询目标分片记录的重分片信息。
struct cls_rgw_get_bucket_resharding_op  {

  // 分片由目标对象指定，查询正文无需重复传入桶名。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    ENCODE_FINISH(bl);
  }

  // 先校验空请求的协议头，再读取分片头。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    DECODE_FINISH(bl);
  }

  static std::list<cls_rgw_get_bucket_resharding_op>generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_get_bucket_resharding_op)

// 返回分片头中新实例字段的快照。
struct cls_rgw_get_bucket_resharding_ret  {
  // 来自分片头的状态，区别于任务队列中待执行的计划。
  cls_rgw_bucket_instance_entry new_instance;

  // 仅发送新实例信息，无需返回分片全部分类统计。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(new_instance, bl);
    ENCODE_FINISH(bl);
  }

  // 调用方从响应中取得查询时的实例状态。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(new_instance, bl);
    DECODE_FINISH(bl);
  }

  static std::list<cls_rgw_get_bucket_resharding_ret>generate_test_instances();
  void dump(ceph::Formatter *f) const;
};
WRITE_CLASS_ENCODER(cls_rgw_get_bucket_resharding_ret)

// OpIssuer types: carry bilog metadata and issue the CLS bucket index op.
// used by with_bilog<CLSRGWOpType>() in rgw_rados.cc to dispatch both the
// in-index CLS operation and (for FIFO buckets) the bilog FIFO write.

// base for CLSRGWCompleteModifyOp — holds all bilog fields and issues the
// cls_rgw_bucket_complete_op() call.
// 保存完成阶段需要复用的日志上下文，实际目录元数据在追加操作时传入。
struct CLSRGWCompleteModifyOpBase : cls_rgw_bi_log_related_op {
  // 按值接收键和标签，允许调用方移交字符串所有权。
  CLSRGWCompleteModifyOpBase(bool log_data, cls_rgw_obj_key key_,
                             std::string tag_, const rgw_zone_set* zones_trace_,
                             uint16_t bilog_flags_,
                             RGWModifyOp op_ = CLS_RGW_OP_UNKNOWN) {
    // 分片内记日志时开启，FIFO 路径由调用方另写日志。
    log_op = log_data;
    // 把对象身份和本次修改的标签保存在同一个请求构造器中。
    key = std::move(key_);
    op_tag = std::move(tag_);
    // 可空指针仅在构造时借用，非空就复制轨迹以供后续组装请求。
    if (zones_trace_) zones_trace = *zones_trace_;
    // 保存附加标志和操作类型，派生类还可按模板参数指定动作。
    bilog_flags = bilog_flags_;
    op = op_;
  }
  // 把版本、目录元数据、可选清理列表和定位符追加到写操作，提交和完成通知由调用方负责。
  void complete_op(librados::ObjectWriteOperation& o,
                   const rgw_bucket_entry_ver& ver,
                   const rgw_bucket_dir_entry_meta& dir_meta,
                   const std::list<cls_rgw_obj_key>* remove_objs,
                   const std::string& locator) const;
};

// typed complete-op issuer.
// 用模板参数固定本次索引修改的动作，供日志与完成请求共同使用。
template <RGWModifyOp OpType>
struct CLSRGWCompleteModifyOp : CLSRGWCompleteModifyOpBase {
  // 其余参数转交基类，构造结束前用模板动作覆盖基类默认值。
  template <class... Args>
  explicit CLSRGWCompleteModifyOp(Args&&... args)
    : CLSRGWCompleteModifyOpBase(std::forward<Args>(args)...) { op = OpType; }
};

// base for CLSRGWLinkOLH
// 链接请求私有继承日志字段，通过受限接口提供标签和只读日志视图。
struct CLSRGWLinkOLHBase : private cls_rgw_bi_log_related_op {
  // 保存链接目标和日志选项，逻辑头代次在实际调用时传入。
  CLSRGWLinkOLHBase(bool log_data, cls_rgw_obj_key key_,
                    std::string tag_, const rgw_zone_set* zones_trace_,
                    uint16_t bilog_flags_) {
    // 此开关控制是否请求分片内日志，独立日志由上层安排。
    log_op = log_data;
    // 移入实例键和操作标签，供后续构造链接请求。
    key = std::move(key_);
    op_tag = std::move(tag_);
    // 传入站点集合时复制一份，空指针保留空轨迹。
    if (zones_trace_) zones_trace = *zones_trace_;
    // 标志保存在日志视图中，当前链接封装没有把它转给底层链接函数。
    bilog_flags = bilog_flags_;
  }
  // 已知运行时删除标记时据此选择日志动作。
  static RGWModifyOp get_bilog_op_type(bool delete_marker) {
    // 删除标记有独立动作码，便于同步端与普通链接区分。
    return delete_marker ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH;
  }
  // 返回内部标签的可写引用，修改会反映到随后组装的请求。
  std::string& get_op_tag_ref() { return op_tag; }
  // 只借出基类视图，引用的有效期受构造器对象限制。
  const cls_rgw_bi_log_related_op& get_bilog_op() const { return *this; }

  // 把链接条件加入写操作，元数据可空，若接收候选代次则输出缓冲区须保留到操作完成。
  void link_olh(librados::ObjectWriteOperation& o,
                const ceph::bufferlist& olh_tag,
                bool delete_marker,
                const rgw_bucket_dir_entry_meta* meta,
                uint64_t olh_epoch,
                ceph::real_time unmod_since,
                bool high_precision_time,
                ceph::bufferlist* epoch_out_bl = nullptr) const;
};

// typed OLH-link issuer. DeleteMarkerV selects LINK_OLH vs LINK_OLH_DM.
// 将删除标记固化为类型参数，供日志路径在编译期选择动作。
template <bool DeleteMarkerV>
struct CLSRGWLinkOLH : CLSRGWLinkOLHBase {
  // 两类链接沿用同一组目标和日志参数。
  using CLSRGWLinkOLHBase::CLSRGWLinkOLHBase;
  // 此处只选择日志类型，调用链接方法时仍需传入匹配的布尔值。
  static constexpr RGWModifyOp get_bilog_op_type() {
    return DeleteMarkerV ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH;
  }
};

// issuer for unlink-instance ops. always carries CLS_RGW_OP_UNLINK_INSTANCE.
// 解除实例时复用目标键和同步上下文，动作固定为解除链接。
struct CLSRGWUnlinkInstance : cls_rgw_bi_log_related_op {
  // 先保存与具体逻辑头代次无关的请求信息。
  CLSRGWUnlinkInstance(bool log_data, cls_rgw_obj_key key_,
                       std::string tag_, const rgw_zone_set* zones_trace_,
                       uint16_t bilog_flags_) {
    // 指定是否由对象类记录分片内的解除操作。
    log_op = log_data;
    // 接管实例键和本次请求标签，后续另传逻辑头标签。
    key = std::move(key_);
    op_tag = std::move(tag_);
    // 复制可选的同步轨迹，不保留调用方指针。
    if (zones_trace_) zones_trace = *zones_trace_;
    // 日志标志随解除请求发送，动作在此固定。
    bilog_flags = bilog_flags_;
    op = CLS_RGW_OP_UNLINK_INSTANCE;
  }
  // 无需检查删除标记，所有解除请求共用同一个日志操作码。
  static constexpr RGWModifyOp get_bilog_op_type() {
    return CLS_RGW_OP_UNLINK_INSTANCE;
  }
  // 追加解除操作，可选输出接收候选代次，需在外层操作完成后读取。
  void unlink_instance(librados::ObjectWriteOperation& o,
                       const std::string& olh_tag,
                       uint64_t olh_epoch,
                       ceph::bufferlist* epoch_out_bl = nullptr) const;
};

namespace cls::rgw {
// 用统一类标识关联客户端调用和服务端注册的方法。
struct ClassId {
  // 对象类名称与具体方法名一起确定 OSD 分派目标。
  static constexpr auto name = "rgw";
};
// 方法描述符同时指定类名、方法名及只读、只写或读写属性。
namespace method {
// Bucket Index
// 初始化空分片头，已有非空头时拒绝覆盖。
constexpr auto bucket_init_index = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_INIT_INDEX);
// 第二个入口名在服务端仍绑定同一个初始化函数。
constexpr auto bucket_init_index2 = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_INIT_INDEX2);
// 更新分片头中的待完成标签超时秒数。
constexpr auto bucket_set_tag_timeout = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_SET_TAG_TIMEOUT);
// 只读列举可在空页时返回推进游标的重试信号。
constexpr auto bucket_list = ClsMethod<RdTag, ClassId>(RGW_BUCKET_LIST);
// 只比较已有头和重算结果，不写入分片。
constexpr auto bucket_check_index = ClsMethod<RdTag, ClassId>(RGW_BUCKET_CHECK_INDEX);
// 重建路径将重算的统计写回分片头。
constexpr auto bucket_rebuild_index = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_REBUILD_INDEX);
// 按分类增减或覆盖桶统计。
constexpr auto bucket_update_stats = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_UPDATE_STATS);
// 登记本次修改的待完成标签。
constexpr auto bucket_prepare_op = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_PREPARE_OP);
// 核对标签和版本后完成或取消索引修改。
constexpr auto bucket_complete_op = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_COMPLETE_OP);
// 将实例或删除标记链接到逻辑头。
constexpr auto bucket_link_olh = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_LINK_OLH);
// 解除指定实例，必要时调整当前版本。
constexpr auto bucket_unlink_instance = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_UNLINK_INSTANCE);
// 分页读取待应用的逻辑头日志。
constexpr auto bucket_read_olh_log = ClsMethod<RdTag, ClassId>(RGW_BUCKET_READ_OLH_LOG);
// 移除已应用版本及之前的日志。
constexpr auto bucket_trim_olh_log = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_TRIM_OLH_LOG);
// 按代次校验后清理逻辑头及相应占位项。
constexpr auto bucket_clear_olh = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_CLEAR_OLH);
// 把实例元数据同步到版本列表项。
constexpr auto bucket_refresh_instance = ClsMethod<RdWrTag, ClassId>(RGW_BUCKET_REFRESH_INSTANCE);

// Object
// 删除数据前可读取并保留匹配的扩展属性。
constexpr auto obj_remove = ClsMethod<RdWrTag, ClassId>(RGW_OBJ_REMOVE);
// 直接写入当前版本，无需先读取目标属性。
constexpr auto obj_store_pg_ver = ClsMethod<WrTag, ClassId>(RGW_OBJ_STORE_PG_VER);
// 只读检查属性前缀，条件失败可取消后续操作。
constexpr auto obj_check_attrs_prefix = ClsMethod<RdTag, ClassId>(RGW_OBJ_CHECK_ATTRS_PREFIX);
// 对对象修改时间施加比较条件。
constexpr auto obj_check_mtime = ClsMethod<RdTag, ClassId>(RGW_OBJ_CHECK_MTIME);

// Bucket Index (BI) / Resharding
// 按命名空间提取一条原始索引记录。
constexpr auto bi_get = ClsMethod<RdTag, ClassId>(RGW_BI_GET);
// 直接写入单键或应用重分片删除标记。
constexpr auto bi_put = ClsMethod<RdWrTag, ClassId>(RGW_BI_PUT);
// 批量写入时还要更新分片统计。
constexpr auto bi_put_entries = ClsMethod<RdWrTag, ClassId>(RGW_BI_PUT_ENTRIES);
// 在原始索引和重分片变更日志之间选择扫描来源。
constexpr auto bi_list = ClsMethod<RdTag, ClassId>(RGW_BI_LIST);
// 清理重分片过程中积累的变更记录。
constexpr auto reshard_log_trim = ClsMethod<RdWrTag, ClassId>(RGW_RESHARD_LOG_TRIM);
// 读取分片内的同步日志页。
constexpr auto bi_log_list = ClsMethod<RdTag, ClassId>(RGW_BI_LOG_LIST);
// 按日志标记删除已消费区间。
constexpr auto bi_log_trim = ClsMethod<RdWrTag, ClassId>(RGW_BI_LOG_TRIM);
// 根据修正建议及未过期的待完成记录决定是否修改索引。
constexpr auto dir_suggest_changes = ClsMethod<RdWrTag, ClassId>(RGW_DIR_SUGGEST_CHANGES);
// 写入恢复同步的日志项并清除停止标志。
constexpr auto bi_log_resync = ClsMethod<RdWrTag, ClassId>(RGW_BI_LOG_RESYNC);
// 记录停止事件并在分片头标记同步已停。
constexpr auto bi_log_stop = ClsMethod<RdWrTag, ClassId>(RGW_BI_LOG_STOP);

// Usage Logging
// 合并已有用量并维护时间和用户两个索引。
constexpr auto user_usage_log_add = ClsMethod<RdWrTag, ClassId>(RGW_USER_USAGE_LOG_ADD);
// 按区间扫描并汇总用量，不更改计数。
constexpr auto user_usage_log_read = ClsMethod<RdTag, ClassId>(RGW_USER_USAGE_LOG_READ);
// 分批清除命中范围的用量索引键。
constexpr auto user_usage_log_trim = ClsMethod<RdWrTag, ClassId>(RGW_USER_USAGE_LOG_TRIM);
// 清空用量对象的 OMAP，对象缺失也视为已清空。
constexpr auto usage_log_clear = ClsMethod<WrTag, ClassId>(RGW_USAGE_LOG_CLEAR);

// Garbage Collection
// 通过标签和到期时间两个索引登记回收链。
constexpr auto gc_set_entry = ClsMethod<RdWrTag, ClassId>(RGW_GC_SET_ENTRY);
// 根据标签取回原链并替换到期时间键。
constexpr auto gc_defer_entry = ClsMethod<RdWrTag, ClassId>(RGW_GC_DEFER_ENTRY);
// 只扫描旧式回收时间索引，链中对象的释放由上层调度。
constexpr auto gc_list = ClsMethod<RdTag, ClassId>(RGW_GC_LIST);
// 注销标签及其对应的时间索引项。
constexpr auto gc_remove = ClsMethod<RdWrTag, ClassId>(RGW_GC_REMOVE);

// Lifecycle Bucket List
// 按桶键精确查询生命周期任务。
constexpr auto lc_get_entry = ClsMethod<RdTag, ClassId>(RGW_LC_GET_ENTRY);
// 写入单桶的生命周期处理状态。
constexpr auto lc_set_entry = ClsMethod<RdWrTag, ClassId>(RGW_LC_SET_ENTRY);
// 按桶键移除生命周期任务。
constexpr auto lc_rm_entry = ClsMethod<RdWrTag, ClassId>(RGW_LC_RM_ENTRY);
// 只读给定游标之后的首条任务。
constexpr auto lc_get_next_entry = ClsMethod<RdTag, ClassId>(RGW_LC_GET_NEXT_ENTRY);
// 将分片扫描进度保存到 OMAP 头。
constexpr auto lc_put_head = ClsMethod<RdWrTag, ClassId>(RGW_LC_PUT_HEAD);
// 获取上次保存的分片扫描位置。
constexpr auto lc_get_head = ClsMethod<RdTag, ClassId>(RGW_LC_GET_HEAD);
// 按请求版本返回生命周期任务页。
constexpr auto lc_list_entries = ClsMethod<RdTag, ClassId>(RGW_LC_LIST_ENTRIES);

// Multipart
// 读取分段旧清单并检查前缀历史后更新元数据。
constexpr auto mp_upload_part_info_update = ClsMethod<RdWrTag, ClassId>(RGW_MP_UPLOAD_PART_INFO_UPDATE);

// Resharding
// 登记任务时可禁止覆盖同键计划。
constexpr auto reshard_add = ClsMethod<RdWrTag, ClassId>(RGW_RESHARD_ADD);
// 按任务键分页读取重分片计划。
constexpr auto reshard_list = ClsMethod<RdTag, ClassId>(RGW_RESHARD_LIST);
// 按租户和桶名读取当前任务。
constexpr auto reshard_get = ClsMethod<RdTag, ClassId>(RGW_RESHARD_GET);
// 可核对桶实例后再移除任务。
constexpr auto reshard_remove = ClsMethod<RdWrTag, ClassId>(RGW_RESHARD_REMOVE);

// Resharding Attribute
// 改写索引分片头中的重分片状态。
constexpr auto set_bucket_resharding = ClsMethod<RdWrTag, ClassId>(RGW_SET_BUCKET_RESHARDING);
// 清除分片头保存的新实例信息。
constexpr auto clear_bucket_resharding = ClsMethod<RdWrTag, ClassId>(RGW_CLEAR_BUCKET_RESHARDING);
// 只读判断当前是否需要拦截后续写入。
constexpr auto guard_bucket_resharding = ClsMethod<RdTag, ClassId>(RGW_GUARD_BUCKET_RESHARDING);
// 返回分片头保存的实例状态供调用方判断进度。
constexpr auto get_bucket_resharding = ClsMethod<RdTag, ClassId>(RGW_GET_BUCKET_RESHARDING);
}
}

