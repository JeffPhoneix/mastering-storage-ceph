// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/rgw/cls_rgw_const.h"
#include "cls/rgw/cls_rgw_client.h"

#include "common/debug.h"

using std::list;
using std::map;
using std::pair;
using std::string;
using std::vector;

using ceph::real_time;

using namespace librados;
using namespace cls::rgw;

// 分片编号与该分片的续读位置用井号隔开。
const string BucketIndexShardsManager::KEY_VALUE_SEPARATOR = "#";
// 逗号分隔同一次跨分片列举的各个进度。
const string BucketIndexShardsManager::SHARDS_SEPARATOR = ",";

/**
 * This class represents the bucket index object operation callback context.
 */
// 同一套完成回调按模板参数解码桶列表、索引日志或逻辑头日志。
template <typename T>
class ClsBucketIndexOpCtx : public ObjectOperationCompletion {
private:
  // 借用调用方的结果存储，异步读结束前必须保持有效。
  T *data;
  // 可选的子操作状态输出，允许单独报告本地解码失败。
  int *ret_code;
public:
  // 结果必须有落点，即使调用方不接收独立状态码。
  ClsBucketIndexOpCtx(T* _data, int *_ret_code) : data(_data), ret_code(_ret_code) { ceph_assert(data); }
  // librados 在完成通知后删除上下文，两个输出指针仍归调用方。
  ~ClsBucketIndexOpCtx() override {}
  // 按子操作返回码决定是否读取回包，再报告最终状态。
  void handle_completion(int r, bufferlist& outbl) override {
    // if successful, or we're asked for a retry, copy result into
    // destination (*data)
    // 空页仍有后续键时服务端先编码游标再报错，其他负值不触碰结果。
    if (r >= 0 || r == RGWBIAdvanceAndRetryError) {
      try {
        // 从本次类方法的输出起点读取对应的返回结构。
        auto iter = outbl.cbegin();
        // 直接写入借用对象，解码中途失败时不能依赖已写入的部分字段。
        decode((*data), iter);
      } catch (ceph::buffer::error& err) {
        // 此处只修改回调局部状态，无法改写外层操作的返回码。
        r = -EIO;
      }
    }
    // 仅提供状态指针的调用方能从这里获知解码错误。
    if (ret_code) {
      *ret_code = r;
    }
  }
};

// 为新分片追加初始化请求，已有非空目录头会被服务端拒绝。
void cls_rgw_bucket_init_index(ObjectWriteOperation& o)
{
  bufferlist in;
  // 无需传目录内容，服务端构造初始头，目标对象由提交者指定。
  o.exec(method::bucket_init_index, in);
}

// 通过第二个方法名探测目标 OSD 是否支持重分片日志。
void cls_rgw_bucket_init_index2(ObjectWriteOperation& o)
{
  bufferlist in;
  // 本版本两个入口共用初始化实现，旧端缺少新入口时可在执行阶段报错。
  o.exec(method::bucket_init_index2, in);
}

// 为分片目录头设置待处理标签的过期策略。
void cls_rgw_bucket_set_tag_timeout(librados::ObjectWriteOperation& op,
                                    uint64_t timeout)
{
  // 单位为秒，零让服务端在处理修正建议时回退到配置值或默认值。
  const auto call = rgw_cls_tag_timeout_op{.tag_timeout = timeout};
  bufferlist in;
  // 把超时字段封装成服务端识别的版本化请求。
  encode(call, in);
  // 这里只排入写头操作，已有标签不会在设置时被逐条清理。
  op.exec(method::bucket_set_tag_timeout, in);
}

// 将按对象类别组织的统计变更交给分片头更新方法。
void cls_rgw_bucket_update_stats(librados::ObjectWriteOperation& o,
				 bool absolute,
                                 const map<RGWObjCategory, rgw_bucket_category_stats>& stats,
                                 const map<RGWObjCategory, rgw_bucket_category_stats>* dec_stats)
{
  rgw_cls_bucket_update_stats_op call;
  // 绝对模式只替换传入的类别，增量模式先加后减。
  call.absolute = absolute;
  // 每类分别携带条目数、总大小、取整大小和实际大小。
  call.stats = stats;
  // 空指针保留空扣减表，绝对模式携带非空扣减表会被服务端以 -EINVAL 拒绝。
  if (dec_stats != NULL)
    call.dec_stats = *dec_stats;
  bufferlist in;
  // 按第二版协议编码增减两表，第一版解码端只读取模式和主统计表。
  encode(call, in);
  // 重分片逐条写入路径可把统计更新排在同一对象操作末尾。
  o.exec(method::bucket_update_stats, in);
}

// 为指定索引键登记待完成的修改，数据对象写入由上层另行安排。
void cls_rgw_bucket_prepare_op(ObjectWriteOperation& o, RGWModifyOp op, const string& tag,
                               const cls_rgw_obj_key& key, const string& locator)
{
  rgw_cls_obj_prepare_op call;
  // 保存修改类型，服务端把它与登记时间一起写进待处理记录。
  call.op = op;
  // 非空标签用于完成或取消时找到本次修改，空串会被拒绝。
  call.tag = tag;
  // 名称和实例共同定位分片内的目录项。
  call.key = key;
  // 目录项尚不存在时用该定位信息初始化占位记录。
  call.locator = locator;
  bufferlist in;
  // 准备协议仍编码旧日志字段的默认值，实际修改的日志选项由完成请求提供。
  encode(call, in);
  // 上层可先追加分片存在性和重分片检查，再提交这次登记。
  o.exec(method::bucket_prepare_op, in);
}

// 组装索引完成请求，由对象类判定应用修改还是只清理待处理状态。
void cls_rgw_bucket_complete_op(ObjectWriteOperation& o, RGWModifyOp op, const string& tag,
                                const rgw_bucket_entry_ver& ver,
                                const cls_rgw_obj_key& key,
                                const rgw_bucket_dir_entry_meta& dir_meta,
				const list<cls_rgw_obj_key> *remove_objs, bool log_op,
                                uint16_t bilog_flags,
                                const rgw_zone_set *zones_trace,
				const std::string& obj_locator)
{

  bufferlist in;
  rgw_cls_obj_complete_op call;
  // 操作类型区分新增、删除和显式取消。
  call.op = op;
  // 提供标签时必须命中该键的待处理表，否则服务端返回 -EINVAL。
  call.op_tag = tag;
  // 以准备阶段使用的对象键查找待更新条目。
  call.key = key;
  // 同池非零版本号不大于已有版本时，服务端按取消处理以免旧完成覆盖新值。
  call.ver = ver;
  // 目录项缺失时可用此定位信息构造新条目。
  call.locator = obj_locator;
  // 最终元数据提供列举信息和按类别重新记账所需的大小。
  call.meta = dir_meta;
  // 请求记录索引日志，服务端还会检查分片是否已停止同步。
  call.log_op = log_op;
  // 把本次变更的日志标志与是否记日志分开传递。
  call.bilog_flags = bilog_flags;
  // 可随主条目一起清理附带的索引键，未提供时保持空列表。
  if (remove_objs)
    call.remove_objs = *remove_objs;
  // 复制已经过的区域，供跨区域同步识别传播路径。
  if (zones_trace) {
    call.zones_trace = *zones_trace;
  }
  // 完成协议先单独写入版本号，随后还编码含池号的完整版本及日志选项。
  encode(call, in);
  // 排入目标分片写操作，返回此函数时尚未得到版本检查结果。
  o.exec(method::bucket_complete_op, in);
}

// 将修改上下文中保存的身份和日志选项与数据写入结果合并。
void CLSRGWCompleteModifyOpBase::complete_op(librados::ObjectWriteOperation& o,
                                             const rgw_bucket_entry_ver& ver,
                                             const rgw_bucket_dir_entry_meta& dir_meta,
                                             const std::list<cls_rgw_obj_key>* remove_objs,
                                             const std::string& locator) const {
  // 复用原操作标签，使完成请求能找到对应的待处理记录。
  cls_rgw_bucket_complete_op(o, op, op_tag, ver, key, dir_meta,
                             remove_objs, log_op, bilog_flags,
                             &zones_trace, locator);
}

// 用已保存的实例键和操作标签构造逻辑头链接请求。
void CLSRGWLinkOLHBase::link_olh(librados::ObjectWriteOperation& o,
                                  const ceph::bufferlist& olh_tag,
                                  bool delete_marker,
                                  const rgw_bucket_dir_entry_meta* meta,
                                  uint64_t olh_epoch,
                                  ceph::real_time unmod_since,
                                  bool high_precision_time,
                                  ceph::bufferlist* epoch_out_bl) const {
  // 传递本次时间条件及可选的版本回包位置，供上层在操作结束后读取。
  cls_rgw_bucket_link_olh(o, key, olh_tag, delete_marker, op_tag, meta,
                          olh_epoch, unmod_since, high_precision_time,
                          log_op, zones_trace, epoch_out_bl);
}

// 复用修改上下文为指定版本实例构造解链请求。
void CLSRGWUnlinkInstance::unlink_instance(librados::ObjectWriteOperation& o,
                                           const std::string& olh_tag,
                                           uint64_t olh_epoch,
                                           ceph::bufferlist* epoch_out_bl) const {
  // 解链也要携带原日志标志和区域轨迹，避免丢失同步上下文。
  cls_rgw_bucket_unlink_instance(o, key, op_tag, olh_tag, olh_epoch,
                                 log_op, bilog_flags, zones_trace,
                                 epoch_out_bl);
}

// 为单个分片构造桶列表读取，结果由子操作完成回调填充。
void cls_rgw_bucket_list_op(librados::ObjectReadOperation& op,
                            const cls_rgw_obj_key& start_obj,
                            const std::string& filter_prefix,
                            const std::string& delimiter,
                            uint32_t num_entries,
                            bool list_versions,
                            rgw_cls_list_ret* result)
{
  bufferlist in;
  rgw_cls_list_op call;
  // 起点可来自上一轮空页返回的游标，实例部分也要保留。
  call.start_obj = start_obj;
  // 前缀限制候选键，分隔符用于把同一层级的键合成公共前缀。
  call.filter_prefix = filter_prefix;
  call.delimiter = delimiter;
  // 条数限制作用于当前分片，取零可只读目录头。
  call.num_entries = num_entries;
  // 是否列出历史版本决定服务端对可见条目的筛选。
  call.list_versions = list_versions;
  // 将分页条件作为一次类调用的输入。
  encode(call, in);

  // 回调借用结果且没有独立状态槽，外层调用方依据操作返回码决定是否续读。
  op.exec(method::bucket_list, in,
	  new ClsBucketIndexOpCtx<rgw_cls_list_ret>(result, NULL));
}

// 删除数据对象时允许按扩展属性名前缀保留部分元数据。
void cls_rgw_remove_obj(librados::ObjectWriteOperation& o, list<string>& keep_attr_prefixes)
{
  bufferlist in;
  rgw_cls_obj_remove_op call;
  // 仅匹配到需保留的属性时，服务端才在删除后重建对象并恢复这些属性。
  call.keep_attr_prefixes = keep_attr_prefixes;
  // 序列化前缀列表，由对象类在删除前读取属性。
  encode(call, in);
  // 将筛选和删除放在同一次对象类调用中。
  o.exec(method::obj_remove, in);
}

// 请求把放置组版本写到指定的对象扩展属性。
void cls_rgw_obj_store_pg_ver(librados::ObjectWriteOperation& o, const string& attr)
{
  bufferlist in;
  rgw_cls_obj_store_pg_ver_op call;
  // 这里只指定属性名，版本值由执行操作的 OSD 提供。
  call.attr = attr;
  // 编码属性名以便服务端定位写入位置。
  encode(call, in);
  // 让版本记录随当前对象写操作执行。
  o.exec(method::obj_store_pg_ver, in);
}

// 为复合操作添加基于扩展属性前缀的前置条件。
void cls_rgw_obj_check_attrs_prefix(librados::ObjectOperation& o, const string& prefix, bool fail_if_exist)
{
  bufferlist in;
  rgw_cls_obj_check_attrs_prefix call;
  // 按属性名开头匹配，服务端会以 -EINVAL 拒绝空前缀。
  call.check_prefix = prefix;
  // 为真时命中即失败，为假时没有命中才失败。
  call.fail_if_exist = fail_if_exist;
  // 将前缀和失败条件一起交给服务端判断。
  encode(call, in);
  // 检查不通过时返回 -ECANCELED，可阻止后续子操作。
  o.exec(method::obj_check_attrs_prefix, in);
}

// 按指定比较关系校验目标对象的修改时间。
void cls_rgw_obj_check_mtime(librados::ObjectOperation& o, const real_time& mtime, bool high_precision_time, RGWCheckMTimeType type)
{
  bufferlist in;
  rgw_cls_obj_check_mtime call;
  // 服务端以对象时间为左值，以传入时间为右值。
  call.mtime = mtime;
  // 关闭高精度时双方都去掉纳秒部分再比较。
  call.high_precision_time = high_precision_time;
  // 比较类型选择等于或大小关系，未知类型会返回 -EINVAL。
  call.type = type;
  // 时间值与精度约定一起编码，避免客户端先行截断。
  encode(call, in);
  // 条件不成立时由类方法返回 -ECANCELED。
  o.exec(method::obj_check_mtime, in);
}

// 同步读取一个指定类型的底层索引条目。
int cls_rgw_bi_get(librados::IoCtx& io_ctx, const string oid,
                   BIIndexType index_type, const cls_rgw_obj_key& key,
                   rgw_cls_bi_entry *entry)
{
  bufferlist in, out;
  rgw_cls_bi_get_op call;
  // 对象键给出名称和实例，索引类型决定查找哪类记录。
  call.key = key;
  call.type = index_type;
  // 将键和类型打包，分片对象名另由执行接口接收。
  encode(call, in);
  // 此处直接在指定对象上执行并等待类方法回包。
  int r = io_ctx.exec(oid, method::bi_get, in, out);
  // 查找失败时保留调用方原有条目并透传错误。
  if (r < 0)
    return r;

  rgw_cls_bi_get_ret op_ret;
  auto iter = out.cbegin();
  try {
    // 先解到临时返回结构，避免残缺回包污染输出。
    decode(op_ret, iter);
  } catch (ceph::buffer::error& err) {
    // 成功应答无法还原为索引条目时报告读错误。
    return -EIO;
  }

  // 完整解码后才覆盖调用方提供的条目。
  *entry = op_ret.entry;

  return 0;
}

// 同步写入单条底层索引记录并返回提交结果。
int cls_rgw_bi_put(librados::IoCtx& io_ctx, const string oid, const rgw_cls_bi_entry& entry)
{
  bufferlist in, out;
  rgw_cls_bi_put_op call;
  // 条目类型决定写入原值还是按重分片删除标记移除键，统计另行调整。
  call.entry = entry;
  // 包装条目以匹配单条写方法的输入格式。
  encode(call, in);
  librados::ObjectWriteOperation op;
  // 在本地写操作中登记方法，尚未发给 OSD。
  op.exec(method::bi_put, in);
  // 在指定分片执行该写操作并等待返回。
  int r = io_ctx.operate(oid, &op);
  // 这里只能透传外层负值，当前单条方法对底层设键或删键失败仅记日志。
  if (r < 0)
    return r;

  return 0;
}

// 把单条写入附加到外部操作，此重载不使用传入的对象名。
void cls_rgw_bi_put(ObjectWriteOperation& op, const string oid, const rgw_cls_bi_entry& entry)
{
  bufferlist in, out;
  rgw_cls_bi_put_op call;
  // 复制原始条目，使请求构造不改变调用方的记录。
  call.entry = entry;
  // 编码后可与后续统计更新组合提交。
  encode(call, in);
  // 最终目标由上层执行该操作时指定。
  op.exec(method::bi_put, in);
}

// 将多条索引写入与分片统计调整合并成一次类调用。
void cls_rgw_bi_put_entries(librados::ObjectWriteOperation& op,
                            std::vector<rgw_cls_bi_entry> entries,
                            bool check_existing)
{
  const auto call = rgw_cls_bi_put_entries_op{
    // 接管按值传入的批次，避免再复制整组索引数据。
    .entries = std::move(entries),
    // 可能覆盖旧键时要先扣除旧统计，确定全是新键时可省去查旧。
    .check_existing = check_existing
  };

  bufferlist in;
  // 将整批编码为一个请求，条数超过服务端单次映射操作上限会返回 -E2BIG。
  encode(call, in);

  // 重放时删除标记触发删键，其余可记账条目由该方法更新统计。
  op.exec(method::bi_put_entries, in);
}

/* nb: any entries passed in are replaced with the results of the cls
 * call, so caller does not need to clear entries between calls
 */
// 同步分页读取普通底层索引或重分片期间记录的变更。
int cls_rgw_bi_list(librados::IoCtx& io_ctx, const std::string& oid,
		    const std::string& name_filter, const std::string& marker, uint32_t max,
		    std::list<rgw_cls_bi_entry> *entries, bool *is_truncated, bool reshardlog)
{
  bufferlist in, out;
  rgw_cls_bi_list_op call;
  // 名称过滤与续读位置分别传递，按名查找仍可分页。
  call.name_filter = name_filter;
  call.marker = marker;
  // 限制本次返回的条目数。
  call.max = max;
  // 打开此开关时改从重分片日志列举。
  call.reshardlog = reshardlog;
  // 将筛选范围及所选索引来源编码为同一请求。
  encode(call, in);
  // 在目标分片同步执行，输出暂存到本地缓冲区。
  int r = io_ctx.exec(oid, method::bi_list, in, out);
  // 执行失败时不替换上一页及其截断标记。
  if (r < 0)
    return r;

  rgw_cls_bi_list_ret op_ret;
  auto iter = out.cbegin();
  try {
    // 按底层索引列表格式解出记录和分页状态。
    decode(op_ret, iter);
  } catch (ceph::buffer::error& err) {
    // 回包损坏时返回 -EIO，不发布不完整的一页。
    return -EIO;
  }

  // 交换整页以替换旧内容，截断标记随新页一同交付。
  entries->swap(op_ret.entries);
  *is_truncated = op_ret.is_truncated;

  return 0;
}

// 同步链接实例到对象逻辑头，此入口不收集候选版本回包。
int cls_rgw_bucket_link_olh(librados::IoCtx& io_ctx, const string& oid,
                            const cls_rgw_obj_key& key, const bufferlist& olh_tag,
                            bool delete_marker, const string& op_tag, const rgw_bucket_dir_entry_meta *meta,
                            uint64_t olh_epoch, ceph::real_time unmod_since, bool high_precision_time, bool log_op, const rgw_zone_set& zones_trace)
{
  librados::ObjectWriteOperation op;
  // 复用只构造请求的重载，沿用调用方给出的时间条件。
  cls_rgw_bucket_link_olh(op, key, olh_tag, delete_marker, op_tag, meta,
                          olh_epoch, unmod_since, high_precision_time, log_op,
                          zones_trace);

  // 直接返回指定索引对象的执行状态。
  return io_ctx.operate(oid, &op);
}


// 构造把普通版本或删除标记链接到逻辑头的请求。
void cls_rgw_bucket_link_olh(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& key,
                            const bufferlist& olh_tag, bool delete_marker,
                            const string& op_tag, const rgw_bucket_dir_entry_meta *meta,
                            uint64_t olh_epoch, ceph::real_time unmod_since, bool high_precision_time, bool log_op, const rgw_zone_set& zones_trace,
                            bufferlist* epoch_out_bl)
{
  bufferlist in;
  rgw_cls_link_olh_op call;
  // 使用含实例号的键定位待链接版本。
  call.key = key;
  // 把逻辑头标签从缓冲区转成协议字符串，与单次操作标签分开。
  call.olh_tag = olh_tag.to_str();
  call.op_tag = op_tag;
  // 删除标记允许在没有原实例记录时初始化相应条目。
  call.delete_marker = delete_marker;
  // 仅在提供元数据时复制，供服务端初始化删除标记。
  if (meta) {
    call.meta = *meta;
  }
  // 非零值可传入远端版本，零让服务端按当前时间的纳秒数选取候选值。
  call.olh_epoch = olh_epoch;
  // 控制本次链接是否请求写入桶索引日志。
  call.log_op = log_op;
  // 已有实例且条件时间非零时，修改时间达到或超过该值会记为过期操作。
  call.unmod_since = unmod_since;
  // 关闭高精度时按整秒判断上述时间条件。
  call.high_precision_time = high_precision_time;
  // 带上已访问区域，供同步日志沿用。
  call.zones_trace = zones_trace;
  // 一次编码链接条件及日志上下文。
  encode(call, in);
  // 调用方需要候选版本时须保留输出缓冲区直至写操作完成。
  if (epoch_out_bl) {
    // 时间条件可能使回包为空，即便收到候选版本也不能据此断定该实例已成为当前版本。
    op.exec(method::bucket_link_olh, in, epoch_out_bl, nullptr);
  } else {
    // 无需版本结果时只排入链接操作。
    op.exec(method::bucket_link_olh, in);
  }
}

// 让版本列表反映已由完成操作更新的实例元数据。
void cls_rgw_bucket_refresh_instance(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& key)
{
  bufferlist in;
  rgw_cls_refresh_instance_op call;
  // 服务端按实例键查数据项，缺失或未启用版本标志时直接跳过。
  call.key = key;
  // 只传键，由服务端读取最新条目作为刷新来源。
  encode(call, in);
  // 将数据项复制到独立列表项，无需再次调整统计或切换逻辑头。
  op.exec(method::bucket_refresh_instance, in);
}

// 同步解除实例链接，仅向调用方报告执行状态。
int cls_rgw_bucket_unlink_instance(librados::IoCtx& io_ctx, const string& oid,
                                   const cls_rgw_obj_key& key, const string& op_tag,
                                   const string& olh_tag, uint64_t olh_epoch, bool log_op,
                                   uint16_t bilog_flags, const rgw_zone_set& zones_trace)
{
  librados::ObjectWriteOperation op;
  // 通过构造重载传入实例身份、版本和日志条件。
  cls_rgw_bucket_unlink_instance(op, key, op_tag, olh_tag, olh_epoch, log_op, bilog_flags, zones_trace);
  // 对给定分片执行解链，不请求候选版本输出。
  int r = io_ctx.operate(oid, &op);
  // 保留执行错误，成功时统一返回零。
  if (r < 0)
    return r;

  return 0;
}

// 构造移除版本实例链接及相应逻辑头变更的请求。
void cls_rgw_bucket_unlink_instance(librados::ObjectWriteOperation& op,
                                   const cls_rgw_obj_key& key, const string& op_tag,
                                   const string& olh_tag, uint64_t olh_epoch, bool log_op,
                                   uint16_t bilog_flags, const rgw_zone_set& zones_trace,
                                   bufferlist* epoch_out_bl)
{
  bufferlist in;
  rgw_cls_unlink_instance_op call;
  // 实例键定位待移除版本，操作标签标识本次解链。
  call.key = key;
  call.op_tag = op_tag;
  // 未指定版本时由服务端按当前时间生成纳秒级候选值。
  call.olh_epoch = olh_epoch;
  // 单独传递逻辑头标签，区分不同代的逻辑头。
  call.olh_tag = olh_tag;
  // 日志开关、区域轨迹及标志随同一次解链传播。
  call.log_op = log_op;
  call.zones_trace = zones_trace;
  call.bilog_flags = bilog_flags;
  // 编码实例和逻辑头两侧的信息。
  encode(call, in);
  // 根据是否需要候选版本选择带输出的类调用。
  if (epoch_out_bl) {
    // 由调用方在操作完成后解码原始版本缓冲区。
    op.exec(method::bucket_unlink_instance, in, epoch_out_bl, nullptr);
  } else {
    // 不关心候选值时省去回包存储。
    op.exec(method::bucket_unlink_instance, in);
  }
}

// 请求读取逻辑头中尚待应用的版本日志。
void cls_rgw_get_olh_log(librados::ObjectReadOperation& op, const cls_rgw_obj_key& olh, uint64_t ver_marker, const string& olh_tag, rgw_cls_read_olh_log_ret& log_ret, int& op_ret)
{
  bufferlist in;
  rgw_cls_read_olh_log_op call;
  // 指定逻辑头键，按版本号而非对象名分页。
  call.olh = olh;
  // 服务端从严格大于该版本号的日志组开始返回。
  call.ver_marker = ver_marker;
  // 用逻辑头标签防止把另一代的日志应用到当前对象。
  call.olh_tag = olh_tag;
  // 显式要求保留过期操作，否则服务端会为旧客户端过滤这些记录。
  call.get_stales = true;
  // 把续读版本和兼容选项一起编码。
  encode(call, in);
  // 日志和子操作状态均由回调写入，两个引用都须活到读操作结束。
  op.exec(method::bucket_read_olh_log, in, new ClsBucketIndexOpCtx<rgw_cls_read_olh_log_ret>(&log_ret, &op_ret));
}

// 同步读日志并合并外层执行与回调解码两处状态。
int cls_rgw_get_olh_log(IoCtx& io_ctx, string& oid, const cls_rgw_obj_key& olh, uint64_t ver_marker,
                        const string& olh_tag,
                        rgw_cls_read_olh_log_ret& log_ret)
{
  // 为回调准备独立返回码，初值表示尚未报告错误。
  int op_ret = 0;
  librados::ObjectReadOperation op;
  // 将局部状态槽和调用方的日志对象绑定到读请求。
  cls_rgw_get_olh_log(op, olh, ver_marker, olh_tag, log_ret, op_ret);
  // 等待操作结束，回包已交给子操作回调。
  int r = io_ctx.operate(oid, &op, NULL);
  // 外层读失败优先返回，不能用回调初值掩盖错误。
  if (r < 0) {
    return r;
  }
  // 外层成功后仍需检查子操作及解码是否失败。
  if (op_ret < 0) {
    return op_ret;
  }

 return r;
}

// 清除已应用到指定版本的逻辑头日志。
void cls_rgw_trim_olh_log(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& olh, uint64_t ver, const string& olh_tag)
{
  bufferlist in;
  rgw_cls_trim_olh_log_op call;
  // 按逻辑头键找到待裁剪的日志表。
  call.olh = olh;
  // 删除范围包含该版本，更高版本留待下轮处理。
  call.ver = ver;
  // 标签不匹配时服务端返回 -ECANCELED，避免误删新一代日志。
  call.olh_tag = olh_tag;
  // 编码裁剪上界和身份校验条件。
  encode(call, in);
  // 追加写回缩减后日志表的请求。
  op.exec(method::bucket_trim_olh_log, in);
}

// 同步执行逻辑头清理并透传底层状态。
int cls_rgw_clear_olh(IoCtx& io_ctx, string& oid, const cls_rgw_obj_key& olh, const string& olh_tag)
{
  librados::ObjectWriteOperation op;
  // 复用带标签校验的逻辑头清理请求。
  cls_rgw_clear_olh(op, olh, olh_tag);

  // 在指定索引分片上执行本次清理。
  return io_ctx.operate(oid, &op);
}

// 按键和标签限定要移除的逻辑头记录。
void cls_rgw_clear_olh(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& olh, const string& olh_tag)
{
  bufferlist in;
  rgw_cls_bucket_clear_olh_op call;
  // 逻辑头键的实例字段必须为空，标签不匹配时服务端返回 -ECANCELED。
  call.key = olh;
  call.olh_tag = olh_tag;
  // 将两项身份信息一起交给对象类检查。
  encode(call, in);
  // 追加清理操作，区别于只裁剪部分待处理日志。
  op.exec(method::bucket_clear_olh, in);
}

// 为单分片索引日志读取安装类型化完成回调。
void cls_rgw_bilog_list(librados::ObjectReadOperation& op,
                        const std::string& marker, uint32_t max,
                        cls_rgw_bi_log_list_ret *pdata, int *ret)
{
  cls_rgw_bi_log_list_op call;
  // 使用该分片自己的日志游标和本页条数限制。
  call.marker = marker;
  call.max = max;

  bufferlist in;
  // 序列化续读条件，分片由外层读操作选定。
  encode(call, in);
  // 结果必须有效，只有传入状态指针才能单独接收解码错误。
  op.exec(method::bi_log_list, in, new ClsBucketIndexOpCtx<cls_rgw_bi_log_list_ret>(pdata, ret));
}

// 追加对指定区间的桶索引日志裁剪。
void cls_rgw_bilog_trim(librados::ObjectWriteOperation& op,
                        const std::string& start_marker,
                        const std::string& end_marker)
{
  cls_rgw_bi_log_trim_op call;
  // 服务端从起始标记之后的首个键开始删除。
  call.start_marker = start_marker;
  // 非空结束标记包含在删除范围内，空串表示到该日志区间末尾。
  call.end_marker = end_marker;

  bufferlist in;
  // 将两端标记作为一组边界传入。
  encode(call, in);
  // 服务端找不到可删日志时可返回 -ENODATA。
  op.exec(method::bi_log_trim, in);
}

// 请求清理重分片变更日志，不影响用于跨区域同步的索引日志。
void cls_rgw_bucket_reshard_log_trim(librados::ObjectWriteOperation& op)
{
  bufferlist in;
  // 无需指定游标，调用方通过 -ENODATA 判断清理已结束。
  op.exec(method::reshard_log_trim, in);
}

// 读取分片现有统计与按条目重新计算的统计以供核对。
void cls_rgw_bucket_check_index(librados::ObjectReadOperation& op,
                                bufferlist& out)
{
  bufferlist in;
  // 保留原始回包，外层读完成后再交给配套解码函数。
  op.exec(method::bucket_check_index, in, &out, nullptr);
}

// 还原索引检查结果，缓冲区异常交由调用者处理。
void cls_rgw_bucket_check_index_decode(const bufferlist& out,
                                       rgw_cls_check_index_ret& result)
{
  auto p = out.cbegin();
  // 从回包起点解出原目录头和计算所得的目录头。
  decode(result, p);
}

// 让服务端按索引内容重算并写回目录头。
void cls_rgw_bucket_rebuild_index(librados::ObjectWriteOperation& op)
{
  bufferlist in;
  // 使用无参写方法，统计变更发生在目标分片上。
  op.exec(method::bucket_rebuild_index, in);
}

// 向同一个缓冲区追加一条目录修正建议。
void cls_rgw_encode_suggestion(char op, rgw_bucket_dir_entry& dirent, bufferlist& updates)
{
  // 先写一个字节的操作码，让服务端区分删除和更新等动作。
  updates.append(op);
  // 紧接着编码对应目录项，下一条建议可直接追加在其后。
  encode(dirent, updates);
}

// 将已串联的建议批次交给服务端核对当前索引状态。
void cls_rgw_suggest_changes(ObjectWriteOperation& o, bufferlist& updates)
{
  // 直接使用既有字节序列，服务端还要检查未过期的待处理记录。
  o.exec(method::dir_suggest_changes, updates);
}

// 请求恢复该分片的索引日志同步。
void cls_rgw_bilog_start(ObjectWriteOperation& op)
{
  bufferlist in;
  // 通过重新同步方法记录恢复事件并更新分片状态。
  op.exec(method::bi_log_resync, in);
}

// 请求停止该分片的索引日志同步。
void cls_rgw_bilog_stop(ObjectWriteOperation& op)
{
  bufferlist in;
  // 停止标记会影响后续变更的日志记录，历史日志由裁剪接口清理。
  op.exec(method::bi_log_stop, in);
}

// 从零条目列表应答中提取单个分片的目录头。
class GetDirHeaderCompletion : public ObjectOperationCompletion {
  // 持有接收者的引用，多个分片的完成上下文可以共享同一接收者。
  boost::intrusive_ptr<RGWGetDirHeader_CB> cb;
public:
  // 接管传入引用，使异步回调不依赖提交函数的局部变量。
  explicit GetDirHeaderCompletion(boost::intrusive_ptr<RGWGetDirHeader_CB> cb)
    : cb(std::move(cb)) {}

  // 无论子操作状态如何都尝试解码，再向接收者报告一次结果。
  void handle_completion(int r, bufferlist& outbl) override {
    rgw_cls_list_ret ret;
    try {
      auto iter = outbl.cbegin();
      // 即使只取目录头，回包外层仍采用桶列表格式。
      decode(ret, iter);
    } catch (ceph::buffer::error& err) {
      // 失败回包若也无法解码，原错误码会被 -EIO 覆盖。
      r = -EIO;
    }
    // 头引用仅在通知期间有效，桶统计接收者在自己的锁内汇总成功分片并递减待完成数。
    cb->handle_response(r, ret.dir.header);
  }
};

// 发起单分片异步读头，函数返回值仅表示提交状态。
int cls_rgw_get_dir_header_async(IoCtx& io_ctx, const string& oid,
                                 boost::intrusive_ptr<RGWGetDirHeader_CB> cb)
{
  bufferlist in, out;
  rgw_cls_list_op call;
  // 零条目让服务端读完目录头就返回，跳过索引键扫描。
  call.num_entries = 0;
  // 复用桶列表协议，无需单独定义读头方法。
  encode(call, in);
  ObjectReadOperation op;
  // 把业务回调交给类子操作，由它负责解码和通知。
  op.exec(method::bucket_list, in,
          new GetDirHeaderCompletion(std::move(cb)));
  // 外层异步完成句柄不再安装第二个结果回调。
  AioCompletion *c = librados::Rados::aio_create_completion(nullptr, nullptr);
  // 向指定分片提交读请求，结果通过上面的完成上下文传递。
  int r = io_ctx.aio_operate(oid, c, &op, NULL);
  // 提交后释放本地句柄引用，无需等待其他分片完成。
  c->release();
  // 立即提交失败直接上报，上层据此停止继续派发。
  if (r < 0)
    return r;

  return 0;
}

// 同步读取一页用量记录，按用户和桶交付汇总结果。
int cls_rgw_usage_log_read(IoCtx& io_ctx, const string& oid, const string& user, const string& bucket,
                           uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
                           string& read_iter, map<rgw_user_bucket, rgw_usage_log_entry>& usage,
                           bool *is_truncated)
{
  // 截断标记可省略，提供时先清零，执行失败也不会保留旧页的真值。
  if (is_truncated)
    *is_truncated = false;

  bufferlist in, out;
  rgw_cls_usage_log_read_op call;
  // 以纪元秒指定查询区间，结束时间对应的记录不计入本页。
  call.start_epoch = start_epoch;
  call.end_epoch = end_epoch;
  // 用户为空时按时间索引扫描，否则走用户索引。
  call.owner = user;
  // 限制扫描条数，零使用服务端默认的千条上限。
  call.max_entries = max_entries;
  // 桶名进一步限定范围，游标接续上次返回的位置。
  call.bucket = bucket;
  call.iter = read_iter;
  // 将过滤条件和当前进度一起编码。
  encode(call, in);
  // 直接在所选用量日志对象上读取并等待结果。
  int r = io_ctx.exec(oid, method::user_usage_log_read, in, out);
  // 执行失败时不推进游标，也不覆盖旧汇总。
  if (r < 0)
    return r;

  try {
    rgw_cls_usage_log_read_ret result;
    auto iter = out.cbegin();
    // 先完整解出临时结果，再更新调用方的分页状态。
    decode(result, iter);
    // 服务端只在截断时设置下一页游标，结束时会用空串覆盖旧值。
    read_iter = result.next_iter;
    // 只有请求截断提示的调用方才接收该标志。
    if (is_truncated)
      *is_truncated = result.truncated;

    // 本页汇总替换原映射，跨页累加由上层负责。
    usage = result.usage;
  } catch (ceph::buffer::error& e) {
    // 此接口把损坏的用量回包映射为 -EINVAL。
    return -EINVAL;
  }

  return 0;
}

// 在同一用量日志对象上反复裁剪，直到指定范围耗尽。
int cls_rgw_usage_log_trim(IoCtx& io_ctx, const string& oid, const string& user, const string& bucket,
			   uint64_t start_epoch, uint64_t end_epoch)
{
  bufferlist in;
  rgw_cls_usage_log_trim_op call;
  // 确定按秒计算的起止时间，结束边界不包含在内。
  call.start_epoch = start_epoch;
  call.end_epoch = end_epoch;
  // 限制本次裁剪涉及的用户和桶。
  call.user = user;
  call.bucket = bucket;
  // 所有批次复用同一份范围，已删除记录不会再次被扫描到。
  encode(call, in);

  bool done = false;
  // 每轮重新构造写操作，避免把已执行的方法重复排入。
  do {
    ObjectWriteOperation op;
    // 服务端单次迭代有条数上限，成功后仍需再次检查。
    op.exec(method::user_usage_log_trim, in);
    // 每批单独提交，后续错误不会撤回此前成功的批次。
    int r = io_ctx.operate(oid, &op);
    // 没有剩余记录时把 -ENODATA 视为正常结束。
    if (r == -ENODATA)
      done = true;
    // 其他负值立即交还调用方，避免在同一错误上无限循环。
    else if (r < 0)
      return r;
  } while (!done);

  return 0;
}

// 只追加一批用量裁剪，循环和结束判断由外部提交者负责。
void cls_rgw_usage_log_trim(librados::ObjectWriteOperation& op, const string& user, const string& bucket, uint64_t start_epoch, uint64_t end_epoch)
{
  bufferlist in;
  rgw_cls_usage_log_trim_op call;
  // 用纪元秒限定要移除的时间范围。
  call.start_epoch = start_epoch;
  call.end_epoch = end_epoch;
  // 传递用户和桶筛选，避免扩大到其他用量记录。
  call.user = user;
  call.bucket = bucket;
  // 编码本轮筛选条件，不携带跨批游标。
  encode(call, in);

  // 调用方可根据执行时的 -ENODATA 停止裁剪。
  op.exec(method::user_usage_log_trim, in);
}

// 清空目标用量日志对象的全部映射记录。
void cls_rgw_usage_log_clear(ObjectWriteOperation& op)
{
  bufferlist in;
  // 空请求不带过滤条件，服务端将对象不存在也视为已清空。
  op.exec(method::usage_log_clear, in);
}

// 请求把一批用量数据合并到现有日志。
void cls_rgw_usage_log_add(ObjectWriteOperation& op, rgw_usage_log_info& info)
{
  bufferlist in;
  rgw_cls_usage_log_add_op call;
  // 复制本批用量明细，供服务端按记录键累加。
  call.info = info;
  // 按用量追加协议编码整批记录。
  encode(call, in);
  // 将更新加入调用方选定的日志对象写操作。
  op.exec(method::user_usage_log_add, in);
}

/* garbage collection */

// 将待回收对象链及其到期策略登记到回收索引。
void cls_rgw_gc_set_entry(ObjectWriteOperation& op, uint32_t expiration_secs, cls_rgw_gc_obj_info& info)
{
  bufferlist in;
  cls_rgw_gc_set_entry_op call;
  // 传递相对秒数，服务端以执行时刻为基准计算到期时间。
  call.expiration_secs = expiration_secs;
  // 对象链信息包含按名称定位回收任务的标签。
  call.info = info;
  // 将延迟和对象链编码到同一登记请求。
  encode(call, in);
  // 服务端维护标签和到期时间两套索引，便于查询和顺序回收。
  op.exec(method::gc_set_entry, in);
}

// 按标签重新安排已有回收链的到期时间。
void cls_rgw_gc_defer_entry(ObjectWriteOperation& op, uint32_t expiration_secs, const string& tag)
{
  bufferlist in;
  cls_rgw_gc_defer_entry_op call;
  // 延迟从服务端当前时间起算，单位为秒。
  call.expiration_secs = expiration_secs;
  // 用标签查回已登记的链，调用方无需重传对象列表。
  call.tag = tag;
  // 编码新的等待时长和既有任务身份。
  encode(call, in);
  // 在服务端重排对应的时间索引。
  op.exec(method::gc_defer_entry, in);
}

// 请求按到期时间顺序分页读取回收链。
void cls_rgw_gc_list(ObjectReadOperation& op, const string& marker,
                     uint32_t max, bool expired_only, bufferlist& out)
{
  bufferlist in;
  cls_rgw_gc_list_op call;
  // 使用上页给出的续读标记定位时间索引。
  call.marker = marker;
  // 零让服务端采用默认的每页一百二十八条。
  call.max = max;
  // 为真时只列到期记录，为假时也允许返回将来的任务。
  call.expired_only = expired_only;
  // 将扫描位置和到期筛选条件一起编码。
  encode(call, in);
  // 由外层读操作填充缓冲区，完成后再解析本页。
  op.exec(method::gc_list, in, &out, nullptr);
}

// 解出同一批回收链、截断状态和下一次扫描位置。
int cls_rgw_gc_list_decode(const bufferlist& out,
                           std::list<cls_rgw_gc_obj_info>& entries,
                           bool& truncated, std::string& next_marker)
{
  cls_rgw_gc_list_ret ret;
  try {
    auto iter = out.cbegin();
    // 在局部结果中还原整页，避免部分解码更新外部游标。
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    // 回包格式错误时保留调用方的全部旧输出。
    return -EIO;
  }

  // 用本次回收链列表替换上一批，避免重复处理旧任务。
  entries.swap(ret.entries);

  // 是否还有后续记录与下一页起点必须配套使用。
  truncated = ret.truncated;
  next_marker = std::move(ret.next_marker);
  return 0;
}

// 批量移除已处理的回收任务记录。
void cls_rgw_gc_remove(librados::ObjectWriteOperation& op, const vector<string>& tags)
{
  bufferlist in;
  cls_rgw_gc_remove_op call;
  // 用标签集合指定任务，实际数据对象由回收执行方另行删除。
  call.tags = tags;
  // 将多个任务标识合并为一次方法输入。
  encode(call, in);
  // 请求清理对应的名称索引和时间索引。
  op.exec(method::gc_remove, in);
}

// 请求读取生命周期分片记录的扫描进度。
void cls_rgw_lc_get_head(ObjectReadOperation& op, bufferlist& out)
{
  bufferlist in;
  // 无需桶键，读取的是目标对象的公共头。
  op.exec(method::lc_get_head, in, &out, nullptr);
}

// 从生命周期头应答提取扫描状态。
int cls_rgw_lc_get_head_decode(const bufferlist& out, cls_rgw_lc_obj_head& head)
{
  cls_rgw_lc_get_head_ret ret;
  try {
    auto iter = out.cbegin();
    // 先按读头返回结构解码，避免把外层封装当作头字段。
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    // 无法还原进度时返回 -EIO，调用方原头保持不变。
    return -EIO;
  }
  // 解码成功后才移交新的扫描状态。
  head = std::move(ret.head);

  return 0;
}

// 请求更新生命周期分片的公共进度。
void cls_rgw_lc_put_head(ObjectWriteOperation& op, const cls_rgw_lc_obj_head& head)
{
  bufferlist in;
  cls_rgw_lc_put_head_op call;
  // 复制整个头，调用方负责确定要保存的扫描位置。
  call.head = head;
  // 按写头请求格式编码进度。
  encode(call, in);
  // 目标由外层操作指定，不会逐桶改写处理状态。
  op.exec(method::lc_put_head, in);
}

// 从生命周期索引中读取严格位于标记之后的一项。
void cls_rgw_lc_get_next_entry(ObjectReadOperation& op, const string& marker,
                               bufferlist& out)
{
  bufferlist in;
  cls_rgw_lc_get_next_entry_op call;
  // 标记是上次处理的键，服务端最多取一个后继。
  call.marker = marker;
  // 对续读位置编码，空标记用于从头查找。
  encode(call, in);
  // 在读完成前保留原始回包的存储。
  op.exec(method::lc_get_next_entry, in, &out, nullptr);
}

// 提取后继条目，服务端没有后继时也能返回默认构造的条目。
int cls_rgw_lc_get_next_entry_decode(const bufferlist& out, cls_rgw_lc_entry& entry)
{
  cls_rgw_lc_get_next_entry_ret ret;
  try {
    auto iter = out.cbegin();
    // 按取下一项的返回格式读取，不能仅凭成功码判断存在后继。
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    // 解码异常时不把默认条目当作扫描终点交付。
    return -EIO;
  }
  // 成功后移交条目，调用方可检查桶字段判断是否读到记录。
  entry = std::move(ret.entry);

  return 0;
}

// 请求从生命周期队列中删除指定桶的记录。
void cls_rgw_lc_rm_entry(ObjectWriteOperation& op,
                         const cls_rgw_lc_entry& entry)
{
  bufferlist in;
  cls_rgw_lc_rm_entry_op call;
  // 传入条目中的桶标识供服务端定位映射键。
  call.entry = entry;
  // 编码删除目标，保留协议要求的条目结构。
  encode(call, in);
  // 只移除该生命周期记录，桶内对象不由此方法删除。
  op.exec(method::lc_rm_entry, in);
}

// 为指定桶写入生命周期处理状态。
void cls_rgw_lc_set_entry(ObjectWriteOperation& op,
                          const cls_rgw_lc_entry& entry)
{
  bufferlist in, out;
  cls_rgw_lc_set_entry_op call;
  // 用完整条目传递桶键、开始时间和当前状态。
  call.entry = entry;
  // 将状态快照编码到写入请求。
  encode(call, in);
  // 由对象类按桶键写入生命周期索引。
  op.exec(method::lc_set_entry, in);
}

// 精确读取生命周期键对应的条目。
void cls_rgw_lc_get_entry(ObjectReadOperation& op, const std::string& marker,
                          bufferlist& out)
{
  bufferlist in;
  // 此处标记就是目标键，取后继需走另一方法。
  cls_rgw_lc_get_entry_op call{marker};
  // 将目标键编码为单条查询。
  encode(call, in);
  // 注册原始输出位置，待执行成功后解码。
  op.exec(method::lc_get_entry, in, &out, nullptr);
}

// 解出精确查询返回的生命周期记录。
int cls_rgw_lc_get_entry_decode(const bufferlist& out, cls_rgw_lc_entry& entry)
{
  cls_rgw_lc_get_entry_ret ret;
  try {
    auto iter = out.cbegin();
    // 使用单条查询的响应结构读取缓冲区。
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    // 数据格式错误时不覆盖已有处理状态。
    return -EIO;
  }

  // 将已验证可解码的条目移交上层。
  entry = std::move(ret.entry);
  return 0;
}

// 从指定标记之后批量读取生命周期桶记录。
void cls_rgw_lc_list(ObjectReadOperation& op, const string& marker,
                     uint32_t max_entries, bufferlist& out)
{
  bufferlist in;
  cls_rgw_lc_list_entries_op call;
  // 提供上次扫描的键以及本轮允许返回的条目数。
  call.marker = marker;
  call.max_entries = max_entries;

  // 把分页边界编码到列表请求中。
  encode(call, in);

  // 读取整页原始数据，排序留给下方解码阶段。
  op.exec(method::lc_list_entries, in, &out, nullptr);
}

// 将生命周期列表还原成按桶键升序排列的向量。
int cls_rgw_lc_list_decode(const bufferlist& out, std::vector<cls_rgw_lc_entry>& entries)
{
  cls_rgw_lc_list_entries_ret ret;
  try {
    auto iter = out.cbegin();
    // 先完整读取响应，再对这一页排序。
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    // 解码失败时不对调用方的旧列表进行排序或替换。
    return -EIO;
  }

  // 按桶字段而非状态或开始时间排序，末项可用于按键续读。
  std::sort(std::begin(ret.entries), std::end(ret.entries),
	    [](const cls_rgw_lc_entry& a, const cls_rgw_lc_entry& b)
	      { return a.bucket < b.bucket; });
  // 只交付排序后的记录，此接口没有截断标记输出。
  entries = std::move(ret.entries);
  return 0;
}

// 请求更新分段上传的单个分段信息并保留历史数据前缀。
void cls_rgw_mp_upload_part_info_update(librados::ObjectWriteOperation& op,
                                        const std::string& part_key,
                                        const RGWUploadPartInfo& info)
{
  cls_rgw_mp_upload_part_info_update_op call;
  // 分段键用于查找旧记录，新信息携带本次上传的数据布局。
  call.part_key = part_key;
  call.info     = info;

  buffer::list in;
  // 把同一分段的键和新元数据一同编码。
  encode(call, in);

  // 服务端合并历史前缀，当前前缀与历史冲突时返回 -EEXIST。
  op.exec(method::mp_upload_part_info_update, in);
}

// 向重分片任务队列登记桶和目标布局。
void cls_rgw_reshard_add(librados::ObjectWriteOperation& op,
			 const cls_rgw_reshard_entry& entry,
			 const bool create_only)
{
  bufferlist in;
  cls_rgw_reshard_add_op call;
  // 任务记录提供租户、桶名和实例等调度信息。
  call.entry = entry;
  // 仅创建模式下同键任务已存在会返回 -EEXIST，避免覆盖原任务。
  call.create_only = create_only;
  // 将任务与覆盖策略编码到同一请求。
  encode(call, in);
  // 追加的是排队操作，实际索引迁移由任务处理方执行。
  op.exec(method::reshard_add, in);
}

// 同步读取重分片队列的一页任务。
int cls_rgw_reshard_list(librados::IoCtx& io_ctx, const string& oid, string& marker, uint32_t max,
                         list<cls_rgw_reshard_entry>& entries, bool* is_truncated)
{
  bufferlist in, out;
  cls_rgw_reshard_list_op call;
  // 这里只读取传入标记，下一轮起点需由调用方自行推进。
  call.marker = marker;
  // 请求条数受服务端每次最多读取一千条的限制。
  call.max = max;
  // 编码待扫描的起点和页大小。
  encode(call, in);
  // 对指定队列分片执行同步查询。
  int r = io_ctx.exec(oid, method::reshard_list, in, out);
  // 读取失败直接返回，保留旧任务列表和截断标志。
  if (r < 0)
    return r;

  cls_rgw_reshard_list_ret op_ret;
  auto iter = out.cbegin();
  try {
    // 将任务页和是否还有后续键解到临时结果。
    decode(op_ret, iter);
  } catch (ceph::buffer::error& err) {
    // 响应损坏时不向调用方交付部分任务。
    return -EIO;
  }

  // 替换整页并写入配套的截断标记，两个输出均须有效。
  entries.swap(op_ret.entries);
  *is_truncated = op_ret.is_truncated;

  return 0;
}

// 根据输入条目标识同步查找已登记的重分片任务。
int cls_rgw_reshard_get(librados::IoCtx& io_ctx, const string& oid, cls_rgw_reshard_entry& entry)
{
  bufferlist in, out;
  cls_rgw_reshard_get_op call;
  // 传入记录中的租户和桶名用于生成队列键。
  call.entry = entry;
  // 按查询协议包装输入记录。
  encode(call, in);
  // 在持有该任务的队列对象上直接执行。
  int r = io_ctx.exec(oid, method::reshard_get, in, out);
  // 包括任务不存在在内的查询错误原样返回。
  if (r < 0)
    return r;

  cls_rgw_reshard_get_ret op_ret;
  auto iter = out.cbegin();
  try {
    // 用独立返回结构接收服务端存储的完整任务。
    decode(op_ret, iter);
  } catch (ceph::buffer::error& err) {
    // 解码失败时保留用于查询的原条目。
    return -EIO;
  }

  // 仅查询和解码均成功后才以存储值替换输入。
  entry = op_ret.entry;

  return 0;
}

// 请求按桶身份删除重分片队列记录。
void cls_rgw_reshard_remove(librados::ObjectWriteOperation& op, const cls_rgw_reshard_entry& entry)
{
  bufferlist in;
  cls_rgw_reshard_remove_op call;
  // 租户和桶名共同构成查找任务的键。
  call.tenant = entry.tenant;
  call.bucket_name = entry.bucket_name;
  // 非空实例号不匹配时服务端跳过删除，避免旧任务误删新实例任务。
  call.bucket_id = entry.bucket_id;
  // 仅序列化查找与核验身份所需的字段。
  encode(call, in);
  // 服务端在实例不符或底层删键失败时也可能返回零，不能据此断定任务已经移除。
  op.exec(method::reshard_remove, in);
}

// 请求清除索引分片头的重分片状态。
void cls_rgw_clear_bucket_resharding(librados::ObjectWriteOperation& op)
{
  bufferlist in;
  cls_rgw_clear_bucket_resharding_op call;
  // 即使没有显式参数也按协议编码清理请求。
  encode(call, in);
  // 交由对象类重置头中记录的新实例信息。
  op.exec(method::clear_bucket_resharding, in);
}

// 读取分片目录头中保存的重分片信息。
void cls_rgw_get_bucket_resharding(librados::ObjectReadOperation& op,
                                   bufferlist& out)
{
  bufferlist in;
  cls_rgw_get_bucket_resharding_op call;
  // 编码无额外筛选条件的状态查询。
  encode(call, in);
  // 返回的是封装后的字节流，外层读成功后才能解码。
  op.exec(method::get_bucket_resharding, in, &out, nullptr);
}

// 从查询应答中取出新实例记录，解码异常由调用者处理。
void cls_rgw_get_bucket_resharding_decode(const bufferlist& out,
                                          cls_rgw_bucket_instance_entry& entry)
{
  cls_rgw_get_bucket_resharding_ret op_ret;
  auto iter = out.cbegin();
  // 先读外层返回结构，再提取其中的实例字段。
  decode(op_ret, iter);

  // 将状态记录移交调用方供后续判断。
  entry = std::move(op_ret.new_instance);
}

// 在复合操作中插入重分片检查，供上层识别需要重试的写入。
void cls_rgw_guard_bucket_resharding(librados::ObjectOperation& op, int ret_err)
{
  bufferlist in, out;
  cls_rgw_guard_bucket_resharding_op call;
  // 由提交者指定写入受阻时要返回的错误码。
  call.ret_err = ret_err;
  // 将错误约定编码给读取目录头的服务端。
  encode(call, in);
  // 检查应排在受保护的写入之前，等待和重试由上层安排。
  op.exec(method::guard_bucket_resharding, in);
}

// 仅为已存在的索引分片设置重分片阶段。
void cls_rgw_set_bucket_resharding(librados::ObjectWriteOperation& op,
                                   cls_rgw_reshard_status status)
{
  bufferlist in;
  cls_rgw_set_bucket_resharding_op call;
  // 通过实例记录传送目标状态，服务端在原目录头上更新该字段。
  call.entry.reshard_status = status;
  // 编码阶段变更，保留方法约定的请求结构。
  encode(call, in);

  // 先断言目标存在，防止分片被删除后由状态写入重新创建。
  op.assert_exists(); // the shard must exist; if not fail rather than recreate
  // 只有前置检查通过后才执行分片头更新。
  op.exec(method::set_bucket_resharding, in);
}
