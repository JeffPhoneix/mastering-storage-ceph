// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include "include/str_list.h"
#include "include/rados/librados.hpp"
#include "cls_rgw_ops.h"
#include "cls_rgw_const.h"
#include "common/RefCountedObj.h"
#include "common/strtol.h"
#include "include/compat.h"
#include "common/ceph_time.h"
#include "common/ceph_mutex.h"


// 按引用计数共享分片读头接收者，允许多次异步读取汇入同一个统计上下文。
class RGWGetDirHeader_CB : public boost::intrusive_ref_counter<RGWGetDirHeader_CB> {
public:
  // 最后一个引用释放时通过基类析构具体接收者。
  virtual ~RGWGetDirHeader_CB() {}
  // 每个分片独立通知，成功时应在返回前消费头字段，共享汇总状态由实现自行同步。
  virtual void handle_response(int r, const rgw_bucket_dir_header& header) = 0;
};

// 在分片编号和各自的日志进度之间建立映射，支持拆分和合成跨分片游标。
class BucketIndexShardsManager {
private:
  // Per shard setting manager, for example, marker.
  // 按分片号有序保存字符串，使合成结果不受各分片完成顺序影响。
  std::map<int, std::string> value_by_shards;
public:
  // 分隔十进制分片号与该分片的值。
  const static std::string KEY_VALUE_SEPARATOR;
  // 分隔同一游标内的相邻分片记录。
  const static std::string SHARDS_SEPARATOR;

  // 更新单个分片的进度，其他分片的值保持不变。
  void add(int shard, const std::string& value) {
    // 同一编号再次写入时以最后一次提供的值为准。
    value_by_shards[shard] = value;
  }

  // 返回借用引用，查无记录时调用方需保证默认值在使用期间有效。
  const std::string& get(int shard, const std::string& default_value) const {
    // 只查找而不创建记录，以便区分缺失和已记录空值。
    auto iter = value_by_shards.find(shard);
    // 已有键即使值为空也优先使用该值。
    return (iter == value_by_shards.end() ? default_value : iter->second);
  }

  // 提供只读视图，供调用方遍历全部分片的进度。
  const std::map<int, std::string>& get() const {
    return value_by_shards;
  }
  // 允许调用方直接修改维护中的分片映射。
  std::map<int, std::string>& get() {
    return value_by_shards;
  }

  // 判断是否记录过分片，单个空字符串也算一条记录。
  bool empty() const {
    return value_by_shards.empty();
  }

  // 将当前各分片的位置合成为可传回上层的游标。
  void to_string(std::string *out) const {
    // 未请求字符串输出时跳过整个拼接过程。
    if (!out) {
      return;
    }
    // 先丢弃旧内容，空映射应产生空字符串。
    out->clear();
    // 按分片号递增逐项追加编号和值。
    for (auto iter = value_by_shards.begin();
	 iter != value_by_shards.end(); ++iter) {
      // 仅已有前项时加逗号，避免首项前出现空字段。
      if (out->length()) {
        // Not the first item, append a separator first
        out->append(SHARDS_SEPARATOR);
      }
      char buf[16];
      // 把编号写成十进制文本，供解析端按相同进制还原。
      snprintf(buf, sizeof(buf), "%d", iter->first);
      out->append(buf);
      // 井号之后直接附原值，不对值内的分隔符做转义。
      out->append(KEY_VALUE_SEPARATOR);
      out->append(iter->second);
    }
  }

  // 快速判断是否带编号前缀，不验证编号是否为合法数字。
  static bool is_shards_marker(const std::string& marker) {
    return marker.find(KEY_VALUE_SEPARATOR) != std::string::npos;
  }

  /*
   * convert from std::string. There are two options of how the std::string looks like:
   *
   * 1. Single shard, no shard id specified, e.g. 000001.23.1
   *
   * for this case, if passed shard_id >= 0, use this shard id, otherwise assume that it's a
   * bucket with no shards.
   *
   * 2. One or more shards, shard id specified for each shard, e.g., 0#00002.12,1#00003.23.2
   *
   */
  // 解析单分片旧游标或显式编号的复合游标，失败时可能已写入部分记录。
  int from_string(std::string_view composed_marker, int shard_id) {
    // 本次解析替换原映射，不能在出错后继续使用先前的进度。
    value_by_shards.clear();
    std::vector<std::string> shards;
    // 先按分片之间的逗号拆开各项。
    get_str_vec(composed_marker, SHARDS_SEPARATOR.c_str(), shards);
    // 指定了单一目标分片时拒绝多项输入。
    if (shards.size() > 1 && shard_id >= 0) {
      return -EINVAL;
    }
    // 每轮解析一项，已带编号的值会累积进映射。
    for (auto iter = shards.begin(); iter != shards.end(); ++iter) {
      // 只以第一个井号划分编号和值。
      size_t pos = iter->find(KEY_VALUE_SEPARATOR);
      // 未找到井号时按不带编号的旧格式解释。
      if (pos == std::string::npos) {
        // 已读过显式编号后不允许再混入无编号项。
        if (!value_by_shards.empty()) {
          return -EINVAL;
        }
        // 未指定分片时把旧格式的值归入编号零。
        if (shard_id < 0) {
          add(0, *iter);
        } else {
          // 外部指定了分片就用该编号补齐旧格式。
          add(shard_id, *iter);
        }
        // 首项无编号时在这里结束，即使拆分结果还有后续项也不会继续校验。
        return 0;
      }
      // 取井号前的字段作为显式编号，其优先于外部单分片参数。
      std::string shard_str = iter->substr(0, pos);
      std::string err;
      // 按十进制严格转换编号，另用错误串区分失败和合法零值。
      int shard = (int)strict_strtol(shard_str.c_str(), 10, &err);
      // 转换出错立即返回，前面已插入的分片不会回滚。
      if (!err.empty()) {
        return -EINVAL;
      }
      // 保留首个井号后的全部内容，重复编号覆盖较早的值。
      add(shard, iter->substr(pos + 1));
    }
    // 空输入没有可解析的项时也可成功返回空映射。
    return 0;
  }

  // trim the '<shard-id>#' prefix from a single shard marker if present
  // 提取单个分片的实际标记，调用方应先拆开复合游标。
  static std::string get_shard_marker(const std::string& marker) {
    auto p = marker.find(KEY_VALUE_SEPARATOR);
    // 没有编号时直接沿用原标记。
    if (p == marker.npos) {
      return marker;
    }
    // 从首个井号之后截取，保留值中其余井号。
    return marker.substr(p + 1);
  }
};

/* bucket index */
// 为分片追加初始目录头写入，创建及提交由调用方安排。
void cls_rgw_bucket_init_index(librados::ObjectWriteOperation& o);
// 需要探测重分片日志能力时使用第二个初始化方法名。
void cls_rgw_bucket_init_index2(librados::ObjectWriteOperation& o);

// 设置待处理标签的有效秒数，零表示采用服务端的后备超时值。
void cls_rgw_bucket_set_tag_timeout(librados::ObjectWriteOperation& op,
                                    uint64_t timeout);

// 按类别覆盖或增量更新统计，只有增量模式允许非空扣减表。
void cls_rgw_bucket_update_stats(librados::ObjectWriteOperation& o,
                                 bool absolute,
                                 const std::map<RGWObjCategory, rgw_bucket_category_stats>& stats,
                                 const std::map<RGWObjCategory, rgw_bucket_category_stats>* dec_stats = nullptr);

// 以非空标签登记待处理操作，供后续完成或取消时匹配。
void cls_rgw_bucket_prepare_op(librados::ObjectWriteOperation& o, RGWModifyOp op, const std::string& tag,
                               const cls_rgw_obj_key& key, const std::string& locator);

// 传入数据版本和目录元数据完成修改，可附带待删除键、日志选项和区域轨迹。
void cls_rgw_bucket_complete_op(librados::ObjectWriteOperation& o, RGWModifyOp op, const std::string& tag,
                                const rgw_bucket_entry_ver& ver,
                                const cls_rgw_obj_key& key,
                                const rgw_bucket_dir_entry_meta& dir_meta,
				const std::list<cls_rgw_obj_key> *remove_objs, bool log_op,
                                uint16_t bilog_op, const rgw_zone_set *zones_trace,
				const std::string& obj_locator = ""); // ignored if it's the empty string

// 删除对象并按给定前缀保留扩展属性，匹配时可能重建空数据对象。
void cls_rgw_remove_obj(librados::ObjectWriteOperation& o, std::list<std::string>& keep_attr_prefixes);
// 将服务端当前版本编码写入指定扩展属性。
void cls_rgw_obj_store_pg_ver(librados::ObjectWriteOperation& o, const std::string& attr);
// 指定匹配前缀的属性存在时失败还是缺失时失败。
void cls_rgw_obj_check_attrs_prefix(librados::ObjectOperation& o, const std::string& prefix, bool fail_if_exist);
// 按给定关系比较对象修改时间，关闭高精度时只比较整秒。
void cls_rgw_obj_check_mtime(librados::ObjectOperation& o, const ceph::real_time& mtime, bool high_precision_time, RGWCheckMTimeType type);

// 同步按类型和实例键取底层索引记录，返回零后使用输出条目。
int cls_rgw_bi_get(librados::IoCtx& io_ctx, const std::string oid,
                   BIIndexType index_type, const cls_rgw_obj_key& key,
                   rgw_cls_bi_entry *entry);
// 在指定分片同步写入一条原始索引记录。
int cls_rgw_bi_put(librados::IoCtx& io_ctx, const std::string oid, const rgw_cls_bi_entry& entry);
// 仅追加单条写入，真正的目标分片取决于外层提交时的对象名。
void cls_rgw_bi_put(librados::ObjectWriteOperation& op, const std::string oid, const rgw_cls_bi_entry& entry);
// Write the given array of index entries and update bucket stats accordingly.
// If existing entries may be overwritten, pass check_existing=true to decrement
// their stats first.
// 批量写入自带统计调整，重放可能覆盖已有条目时须开启查旧。
void cls_rgw_bi_put_entries(librados::ObjectWriteOperation& op,
                            std::vector<rgw_cls_bi_entry> entries,
                            bool check_existing);
// 同步列出一页底层记录，两个输出指针均须有效，可切换到重分片日志。
int cls_rgw_bi_list(librados::IoCtx& io_ctx, const std::string& oid,
                   const std::string& name, const std::string& marker, uint32_t max,
                   std::list<rgw_cls_bi_entry> *entries, bool *is_truncated, bool reshardlog = false);

// 将实例或删除标记链接到逻辑头，可选缓冲区接收编码的候选版本。
void cls_rgw_bucket_link_olh(librados::ObjectWriteOperation& op,
                            const cls_rgw_obj_key& key, const ceph::buffer::list& olh_tag,
                            bool delete_marker, const std::string& op_tag, const rgw_bucket_dir_entry_meta *meta,
                            uint64_t olh_epoch, ceph::real_time unmod_since, bool high_precision_time, bool log_op, const rgw_zone_set& zones_trace,
                            ceph::buffer::list* epoch_out_bl = nullptr);
// 请求解除指定版本的链接，可在操作完成后读取候选版本回包。
void cls_rgw_bucket_unlink_instance(librados::ObjectWriteOperation& op,
                                   const cls_rgw_obj_key& key, const std::string& op_tag,
                                   const std::string& olh_tag, uint64_t olh_epoch, bool log_op, uint16_t bilog_flags, const rgw_zone_set& zones_trace,
                                   ceph::buffer::list* epoch_out_bl = nullptr);
// 从指定版本之后读取逻辑头日志，结果和独立返回码都需保留至完成。
void cls_rgw_get_olh_log(librados::ObjectReadOperation& op, const cls_rgw_obj_key& olh, uint64_t ver_marker, const std::string& olh_tag, rgw_cls_read_olh_log_ret& log_ret, int& op_ret);
// 在逻辑头标签匹配时裁剪到指定版本，包含该版本。
void cls_rgw_trim_olh_log(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& olh, uint64_t ver, const std::string& olh_tag);
// 清理逻辑头时键的实例字段应为空，标签须与现有记录一致。
void cls_rgw_clear_olh(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& olh, const std::string& olh_tag);
// 将版本实例的新元数据同步到列表项，不重复记账。
void cls_rgw_bucket_refresh_instance(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& key);

// 下列同步重载直接执行链接、解链、日志读取、逻辑头清理或循环裁剪用量记录。
// these overloads which call io_ctx.operate() should not be called in the rgw.
// rgw_rados_operate() should be called after the overloads w/o calls to io_ctx.operate()
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_rgw_bucket_link_olh(librados::IoCtx& io_ctx, const std::string& oid,
                            const cls_rgw_obj_key& key, const ceph::buffer::list& olh_tag,
                            bool delete_marker, const std::string& op_tag, const rgw_bucket_dir_entry_meta *meta,
                            uint64_t olh_epoch, ceph::real_time unmod_since, bool high_precision_time, bool log_op, const rgw_zone_set& zones_trace);
int cls_rgw_bucket_unlink_instance(librados::IoCtx& io_ctx, const std::string& oid,
                                   const cls_rgw_obj_key& key, const std::string& op_tag,
                                   const std::string& olh_tag, uint64_t olh_epoch, bool log_op,
                                   uint16_t bilog_flags, const rgw_zone_set& zones_trace);
int cls_rgw_get_olh_log(librados::IoCtx& io_ctx, std::string& oid, const cls_rgw_obj_key& olh, uint64_t ver_marker,
                        const std::string& olh_tag, rgw_cls_read_olh_log_ret& log_ret);
int cls_rgw_clear_olh(librados::IoCtx& io_ctx, std::string& oid, const cls_rgw_obj_key& olh, const std::string& olh_tag);
int cls_rgw_usage_log_trim(librados::IoCtx& io_ctx, const std::string& oid, const std::string& user, const std::string& bucket,
                           uint64_t start_epoch, uint64_t end_epoch);
#endif

// 追加分片列举，结果须保持到读完成，遇到特殊空页错误仍应检查返回游标。
void cls_rgw_bucket_list_op(librados::ObjectReadOperation& op,
                            const cls_rgw_obj_key& start_obj,
                            const std::string& filter_prefix,
			    const std::string& delimiter,
                            uint32_t num_entries,
                            bool list_versions,
                            rgw_cls_list_ret* result);

// 按分片游标读取索引日志，可额外提供状态槽接收回调解码错误。
void cls_rgw_bilog_list(librados::ObjectReadOperation& op,
                        const std::string& marker, uint32_t max,
                        cls_rgw_bi_log_list_ret *pdata, int *ret = nullptr);

// 请求删除起始标记之后直到结束标记的日志，结束标记为空时裁到末尾。
void cls_rgw_bilog_trim(librados::ObjectWriteOperation& op,
                        const std::string& start_marker,
                        const std::string& end_marker);

// 读取原有与重算的目录头，调用方须保留回包缓冲区直至完成。
void cls_rgw_bucket_check_index(librados::ObjectReadOperation& op,
                                bufferlist& out);
// decode the response; may throw buffer::error
// 解析两份目录头供比较，解码异常由调用方捕获。
void cls_rgw_bucket_check_index_decode(const bufferlist& out,
                                       rgw_cls_check_index_ret& result);

// 请求重算并写回分片统计，区别于只读核对。
void cls_rgw_bucket_rebuild_index(librados::ObjectWriteOperation& op);

// 恢复记录索引变更并写入重新同步事件。
void cls_rgw_bilog_start(librados::ObjectWriteOperation& op);
// 写入停止事件并设置分片的停止同步标志。
void cls_rgw_bilog_stop(librados::ObjectWriteOperation& op);

// 异步提交单分片读头，提交成功后由接收者处理最终状态。
int cls_rgw_get_dir_header_async(librados::IoCtx& io_ctx, const std::string& oid,
                                 boost::intrusive_ptr<RGWGetDirHeader_CB> cb);

// 追加一个操作码及对应目录项，可反复调用组成一批修正建议。
void cls_rgw_encode_suggestion(char op, rgw_bucket_dir_entry& dirent, ceph::buffer::list& updates);

// 把已编码的修正建议加入写操作，由服务端决定哪些仍可应用。
void cls_rgw_suggest_changes(librados::ObjectWriteOperation& o, ceph::buffer::list& updates);

/* usage logging */
// 同步用量查询用同一字符串接收下页游标，截断标记可以省略。
// these overloads which call io_ctx.operate() should not be called in the rgw.
// rgw_rados_operate() should be called after the overloads w/o calls to io_ctx.operate()
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_rgw_usage_log_read(librados::IoCtx& io_ctx, const std::string& oid, const std::string& user, const std::string& bucket,
                           uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries, std::string& read_iter,
			   std::map<rgw_user_bucket, rgw_usage_log_entry>& usage, bool *is_truncated);
#endif

// 追加一次按用户、桶和时间范围裁剪的操作，外层可循环至 -ENODATA。
void cls_rgw_usage_log_trim(librados::ObjectWriteOperation& op, const std::string& user, const std::string& bucket, uint64_t start_epoch, uint64_t end_epoch);

// 清除整个用量日志对象的映射内容，不按时间过滤。
void cls_rgw_usage_log_clear(librados::ObjectWriteOperation& op);
// 将一批用量明细加入日志写操作。
void cls_rgw_usage_log_add(librados::ObjectWriteOperation& op, rgw_usage_log_info& info);

/* garbage collection */
// 按距当前时刻的秒数登记待回收对象链。
void cls_rgw_gc_set_entry(librados::ObjectWriteOperation& op, uint32_t expiration_secs, cls_rgw_gc_obj_info& info);
// 按已有标签重设回收期限，等待时长以秒为单位。
void cls_rgw_gc_defer_entry(librados::ObjectWriteOperation& op, uint32_t expiration_secs, const std::string& tag);
// 按标签批量移除回收索引记录。
void cls_rgw_gc_remove(librados::ObjectWriteOperation& op, const std::vector<std::string>& tags);
// 分页读取回收链，可要求仅列出已到期的任务。
void cls_rgw_gc_list(librados::ObjectReadOperation& op, const std::string& marker,
                     uint32_t max, bool expired_only, bufferlist& bl);
// 成功时一起替换回收链、截断状态和续读标记，格式错误返回 -EIO。
int cls_rgw_gc_list_decode(const bufferlist& bl,
                           std::list<cls_rgw_gc_obj_info>& entries,
                           bool& truncated, std::string& next_marker);

/* lifecycle */
// 异步或同步读操作均可借此取得生命周期分片的原始头应答。
void cls_rgw_lc_get_head(librados::ObjectReadOperation& op, bufferlist& bl);
// 解出生命周期扫描进度，失败时保留旧头。
int cls_rgw_lc_get_head_decode(const bufferlist& bl, cls_rgw_lc_obj_head& head);
// 将扫描进度写入生命周期对象头。
void cls_rgw_lc_put_head(librados::ObjectWriteOperation& op, const cls_rgw_lc_obj_head& head);
// 获取标记之后的第一条生命周期记录。
void cls_rgw_lc_get_next_entry(librados::ObjectReadOperation& op, const std::string& marker, bufferlist& bl);
// 解码后继查询，无后继时成功结果也可能是默认条目。
int cls_rgw_lc_get_next_entry_decode(const bufferlist& bl, cls_rgw_lc_entry& entry);
// 按桶键移除生命周期处理记录。
void cls_rgw_lc_rm_entry(librados::ObjectWriteOperation& op, const cls_rgw_lc_entry& entry);
// 登记或更新一个桶的生命周期处理进度。
void cls_rgw_lc_set_entry(librados::ObjectWriteOperation& op, const cls_rgw_lc_entry& entry);
// 按精确桶键查询生命周期记录。
void cls_rgw_lc_get_entry(librados::ObjectReadOperation& op, const std::string& marker, bufferlist& bl);
// 将按键查询的应答还原成单个条目。
int cls_rgw_lc_get_entry_decode(const bufferlist& bl, cls_rgw_lc_entry& entry);
// 请求从标记之后读取至多指定条数的桶记录。
void cls_rgw_lc_list(librados::ObjectReadOperation& op,
                     const std::string& marker, uint32_t max_entries,
                     bufferlist& bl);
// 按桶键升序交付一页记录，接口不单独返回截断标志。
int cls_rgw_lc_list_decode(const bufferlist& bl, std::vector<cls_rgw_lc_entry>& entries);

/* multipart */
// 更新分段元数据并由服务端合并该分段先前使用过的前缀。
void cls_rgw_mp_upload_part_info_update(librados::ObjectWriteOperation& op, const std::string& part_key, const RGWUploadPartInfo& info);

/* resharding */
// 登记重分片任务，仅创建模式遇到已有任务返回 -EEXIST。
void cls_rgw_reshard_add(librados::ObjectWriteOperation& op,
			 const cls_rgw_reshard_entry& entry,
			 const bool create_only);
// 按租户和桶名定位任务，非空实例号可防止误删其他实例的任务。
void cls_rgw_reshard_remove(librados::ObjectWriteOperation& op, const cls_rgw_reshard_entry& entry);
// 同步列举只读入标记而不推进它，单项查询用查到的任务覆盖输入记录。
// these overloads which call io_ctx.operate() should not be called in the rgw.
// rgw_rados_operate() should be called after the overloads w/o calls to io_ctx.operate()
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_rgw_reshard_list(librados::IoCtx& io_ctx, const std::string& oid, std::string& marker, uint32_t max,
                         std::list<cls_rgw_reshard_entry>& entries, bool* is_truncated);
int cls_rgw_reshard_get(librados::IoCtx& io_ctx, const std::string& oid, cls_rgw_reshard_entry& entry);
#endif

// If writes to the bucket index should be blocked during resharding, fail with
// the given error code. RGWRados::guard_reshard() calls this in a loop to retry
// the write until the reshard completes.
//
// As of the T release, all index write ops in cls_rgw perform this check
// themselves. RGW can stop issuing this call in the T+2 (V) release once it
// knows that OSDs are running T at least. The call can be safely removed from
// cls_rgw in the T+4 (X) release.
// 在受保护的子操作之前检查分片是否阻止写入，阻止时返回指定错误。
void cls_rgw_guard_bucket_resharding(librados::ObjectOperation& op, int ret_err);

// 要求分片已存在，再更新分片头中的重分片阶段。
void cls_rgw_set_bucket_resharding(librados::ObjectWriteOperation& op,
                                   cls_rgw_reshard_status status);
// 清除分片头的新实例信息，与删除队列任务分开执行。
void cls_rgw_clear_bucket_resharding(librados::ObjectWriteOperation& op);
// 将重分片状态查询的原始应答写到调用方保留的缓冲区。
void cls_rgw_get_bucket_resharding(librados::ObjectReadOperation& op,
                                   bufferlist& out);
// decode the entry; may throw buffer::error
// 取出头中的新实例记录，缓冲区异常直接向上传播。
void cls_rgw_get_bucket_resharding_decode(const bufferlist& out,
                                          cls_rgw_bucket_instance_entry& entry);

// Try to remove all reshard log entries from the bucket index. Return success
// if any entries were removed, and -ENODATA once they're all gone.
// 清理重分片日志，调用方可用 -ENODATA 确认没有剩余条目。
void cls_rgw_bucket_reshard_log_trim(librados::ObjectWriteOperation& op);
