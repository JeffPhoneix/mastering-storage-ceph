// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <cstdint>
#include "rgw_sal_fwd.h"
#include "rgw_bucket_types.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "common/async/yield_context.h"
#include "rgw_s3_filter.h"
#include "rgw_arn.h"

class XMLObj;
namespace ceph { class Formatter; }
class DoutPrefixProvider;
struct req_state;
struct RGWObjVersionTracker;
class RGWOp;

namespace rgw::bucketlogging {
/* S3 bucket logging configuration
 * based on: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketLogging.html
 * with ceph extensions
<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
   <LoggingEnabled>
      <TargetBucket>string</TargetBucket>
      <TargetGrants>
         <Grant>
            <Grantee>
               <DisplayName>string</DisplayName>
               <EmailAddress>string</EmailAddress>
               <ID>string</ID>
               <xsi:type>string</xsi:type>
               <URI>string</URI>
            </Grantee>
            <Permission>string</Permission>
         </Grant>
      </TargetGrants>
      <TargetObjectKeyFormat>
         <PartitionedPrefix>
            <PartitionDateSource>DeliveryTime|EventTime</PartitionDateSource>
         </PartitionedPrefix>
         <SimplePrefix>
         </SimplePrefix>
      </TargetObjectKeyFormat>
      <TargetPrefix>string</TargetPrefix>
      <LoggingType>Standard|Journal</LoggingType>       <!-- Ceph extension -->
      <ObjectRollTime>integer</ObjectRollTime>          <!-- Ceph extension -->
      <RecordsBatchSize>integer</RecordsBatchSize>      <!-- Ceph extension -->
      <Filter>
        <S3Key>
          <FilterRule>
            <Name>suffix/prefix/regex</Name>
            <Value></Value>
          </FilterRule>
        </S3Key>
      </Filter>
   </LoggingEnabled>
</BucketLoggingStatus>
*/

// 简单格式直接拼时间戳，分区格式额外按来源和日期组织路径。
enum class KeyFormat {Partitioned, Simple};
// Standard 和 Journal 决定记录列，Any 仅供调用者匹配任一配置。
enum class LoggingType {Standard, Journal, Any};
// 保存分区日期来源选项，当前命名实现对两者都使用生成时刻。
enum class PartitionDateSource {DeliveryTime, EventTime};

// 源桶属性保存投递规则，目标桶另存向它投递的源桶集合。
struct configuration {
  // 配置更新据此判断是否需要改写属性及轮转旧日志，解析用的默认秒数不参与比较。
  bool operator==(const configuration& rhs) const {
    return enabled == rhs.enabled &&
           target_bucket == rhs.target_bucket &&
           obj_key_format == rhs.obj_key_format &&
           target_prefix == rhs.target_prefix &&
           obj_roll_time == rhs.obj_roll_time &&
           logging_type == rhs.logging_type &&
           records_batch_size == rhs.records_batch_size &&
           date_source == rhs.date_source &&
           key_filter == rhs.key_filter;
  }
  // XML 缺少轮转周期时使用此秒数，REST 层可在解析前覆盖它。
  uint32_t default_obj_roll_time = 300;
  // XML 由 LoggingEnabled 节点决定开关，二进制读取方根据属性是否存在另设此值。
  bool enabled = false;
  // 目标可带租户限定，省略时由调用方提供默认租户。
  std::string target_bucket;
  // 未指定键格式时直接在前缀后拼时间和唯一后缀。
  KeyFormat obj_key_format = KeyFormat::Simple;
  // target object key formats:
  // Partitioned: [DestinationPrefix][SourceAccountId]/[SourceRegion]/[SourceBucket]/[YYYY]/[MM]/[DD]/[YYYY]-[MM]-[DD]-[hh]-[mm]-[ss]-[UniqueString]
  // Simple: [DestinationPrefix][YYYY]-[MM]-[DD]-[hh]-[mm]-[ss]-[UniqueString]
  // 同一目标桶下相同前缀共用当前日志名，分隔斜杠也由配置提供。
  std::string target_prefix; // a prefix for all log object keys. 
                             // useful when multiple bucket log to the same target 
                             // or when the target bucket is used for other things than logs
  // 有效轮转间隔以秒计，由 XML 或桶属性解码填入。
  uint32_t obj_roll_time; // time in seconds to move object to bucket and start another object
  // 默认生成含请求详情的标准访问记录。
  LoggingType logging_type = LoggingType::Standard;
  // in case of "Standard: logging type, all bucket operations are logged
  // in case of "Journal" logging type only the following operations are logged: PUT, COPY, MULTI/DELETE, Complete MPU
  // 配置保留批量条数，当前写入路径逐条调用驱动，异步与否由调用方指定。
  uint32_t records_batch_size = 0; // how many records to batch in memory before writing to the object
                                   // if set to zero, records are written syncronously to the object.
                                   // if obj_roll_time is reached, the batch of records will be written to the object
                                   // regardless of the number of records
  // 该选项随配置回显，生成分区路径时尚未区分事件时间。
  PartitionDateSource date_source = PartitionDateSource::DeliveryTime;
  // EventTime: use only year, month, and day. The hour, minutes and seconds are set to 00 in the key
  // DeliveryTime: the time the log object was created
  // Journal 在装载目标桶之前用此规则筛选对象键。
  rgw_s3_key_filter key_filter;
  // 缺少启用节点表示关闭日志，非法选项由 XML 解码异常报告。
  bool decode_xml(XMLObj *obj);
  // 由调用者创建状态根节点，此处只输出启用部分。
  void dump_xml(Formatter *f) const;
  // 输出含状态外层的 JSON 配置，关闭时也保留外层。
  void dump(Formatter *f) const; // json
  // 将格式化器中的配置完整导出为字符串。
  std::string to_json_str() const;

  // 按版本一的固定顺序写源桶属性，启用标志和解析默认值均不入串。
  void encode(ceph::bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    // 先写投递位置和键格式，枚举按整数持久化。
    encode(target_bucket, bl);
    encode(static_cast<int>(obj_key_format), bl);
    encode(target_prefix, bl);
    // 保存已解析的秒数，后续修改系统默认值不会改变这份配置。
    encode(obj_roll_time, bl);
    // 记录类型决定公共字段之后是否还有过滤规则。
    encode(static_cast<int>(logging_type), bl);
    encode(records_batch_size, bl);
    encode(static_cast<int>(date_source), bl);
    // 仅 Journal 追加过滤器，即使规则为空也保留对应编码。
    if (logging_type == LoggingType::Journal) {
      encode(key_filter, bl);
    }
    ENCODE_FINISH(bl);
  }

  // 按写入顺序恢复配置，调用者负责从属性存在性判断是否启用。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(target_bucket, bl);
    int type;
    // 临时整数依次承接键格式、日志类型和日期来源。
    decode(type, bl);
    obj_key_format = static_cast<KeyFormat>(type);
    // 先还原前缀和周期，再读决定尾部布局的类型。
    decode(target_prefix, bl);
    decode(obj_roll_time, bl);
    decode(type, bl);
    logging_type = static_cast<LoggingType>(type);
    // 批量条数与日期来源在两种日志格式中都存在。
    decode(records_batch_size, bl);
    decode(type, bl);
    date_source = static_cast<PartitionDateSource>(type);
    // 标准配置没有过滤器尾部，继续解码会越过本条配置。
    if (logging_type == LoggingType::Journal) {
      decode(key_filter, bl);
    }
    DECODE_FINISH(bl);
  }
};
// 让桶属性的通用编解码入口转调上述成员函数。
WRITE_CLASS_ENCODER(configuration)

// 目标桶策略授权给日志投递服务，源请求者的身份不代替它。
static const std::string service_principal = "logging.s3.amazonaws.com";

// 目标桶用去重集合记录来源，删除桶时据此反查各自的前缀。
using source_buckets = std::set<rgw_bucket>;

// 固定记录数组的容量按记录条数计算。
constexpr unsigned MAX_BUCKET_LOGGING_BUFFER = 1000;

// 数组每个槽位保存一条字符串，类型本身不记录已用槽位数。
using bucket_logging_records = std::array<std::string, MAX_BUCKET_LOGGING_BUFFER>;

// 将输入范围内每条记录转为一行，包括最后一行的换行符。
template <typename Records>
inline std::string to_string(const Records& records) {
  std::string str_records;
  // 遍历整个传入范围，调用方须自行限定有效记录。
  for (const auto& record : records) {
    str_records.append(to_string(record)).append("\n");
  }
  return str_records;
}

// Per-record input metadata for log_record(). Full definition lives in
// rgw_bucket_logging_types.h; callers that only pass it by reference need
// just this forward declaration.
// 仅传引用时无需引入完整的请求字段定义。
struct record_input;

// log a bucket logging record according to the configuration
// 已有配置时从请求提取字段，直接投递而不再按类型筛选。
int log_record(rgw::sal::Driver* driver,
    const sal::Object* obj,
    req_state* s,
    const std::string& op_name,
    const std::string& etag,
    size_t size,
    const configuration& conf,
    const DoutPrefixProvider *dpp,
    optional_yield y,
    bool async_completion,
    bool log_source_bucket,
    bool bucket_deleted);

// no-req_state variant of the log_record(req_state*, ..., configuration&) overload above
// 调用者提供有效源桶及已选配置，删除桶的末条记录始终同步写入。
int log_record(rgw::sal::Driver* driver,
    const sal::Object* obj,
    const record_input& input,
    const std::string& op_name,
    const std::string& etag,
    size_t size,
    const configuration& conf,
    const DoutPrefixProvider *dpp,
    optional_yield y,
    bool async_completion,
    bool log_source_bucket,
    bool bucket_deleted);

// commit the pending log objec to the log bucket
// and create a new pending log object
// if "must_commit" is "false" the function will return success even if the pending log object was not committed
// if "last_committed" is not null, it will be set to the name of the last committed object
// optional error message is returned by reference
// 先切换当前名再提交旧对象，异步提交成功仅表示驱动已接收任务。
int rollover_logging_object(const configuration& conf,
    const std::unique_ptr<rgw::sal::Bucket>& bucket,
    std::string& obj_name,
    const DoutPrefixProvider *dpp,
    const std::string& region,
    rgw::sal::Bucket* source_bucket,
    optional_yield y,
    bool must_commit,
    RGWObjVersionTracker* objv_tracker,
    bool async,
    std::string* last_committed,
    std::string* err_message = nullptr);

// return the oid of the object holding the name of the temporary logging object
// bucket - log bucket
// prefix - logging prefix from configuration. should be used when multiple buckets log into the same log bucket
// 生成保存当前日志名的系统对象标识，供驱动按目标桶实例与前缀查找。
std::string object_name_oid(const rgw::sal::Bucket* bucket, const std::string& prefix);

// log a bucket logging record according to type
// configuration is fetched from bucket attributes
// if no configuration exists, or if type does not match the function return zero (success)
// 从请求桶属性筛选日志，零返回值也可能表示本次无需记录。
int log_record(rgw::sal::Driver* driver,
    LoggingType type,
    const sal::Object* obj,
    req_state* s,
    const std::string& op_name,
    const std::string& etag,
    size_t size,
    const DoutPrefixProvider *dpp,
    optional_yield y,
    bool async_completion,
    bool log_source_bucket,
    bool bucket_deleted);

// no-req_state variant of the log_record(LoggingType, ..., req_state*) overload above
// 后台任务借用输入中的桶查配置，键过滤器存在时无对象的操作也会跳过。
int log_record(rgw::sal::Driver* driver,
    LoggingType type,
    const sal::Object* obj,
    const record_input& input,
    const std::string& op_name,
    const std::string& etag,
    size_t size,
    const DoutPrefixProvider *dpp,
    optional_yield y,
    bool async_completion,
    bool log_source_bucket,
    bool bucket_deleted);

// return (by ref) an rgw_bucket object with the bucket name and tenant name
// fails if the bucket name is not in the format: [tenant name:]<bucket name>
// 仅解析租户和桶名，成功不代表目标桶存在。
int get_bucket_id(const std::string& bucket_name, const std::string& tenant_name, rgw_bucket& bucket_id);

// update (add or remove) a source bucket from the list of source buckets in the target bucket
// use this function when the target bucket is already loaded
// 已持有目标桶时按 add 增删来源，版本冲突后刷新桶属性再尝试。
int update_bucket_logging_sources(const DoutPrefixProvider* dpp, std::unique_ptr<rgw::sal::Bucket>& bucket, 
    const rgw_bucket& src_bucket, bool add, optional_yield y);

// update (add or remove) a source bucket from the list of source buckets in the target bucket
// use this function when the target bucket is not known and needs to be loaded
// 只有目标标识时先加载桶，加载失败直接交回调用者。
int update_bucket_logging_sources(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, const rgw_bucket& target_bucket_id, 
    const rgw_bucket& src_bucket_id, bool add, optional_yield y);

// when source bucket is deleted, all pending log objects should be comitted to the log bucket
// when the target bucket is deleted, all pending log objects should be deleted, as well as the object holding the pending log object name
// 删目标桶时丢弃临时日志，删源桶时尝试将已有日志提交到目标桶。
int bucket_deletion_cleanup(const DoutPrefixProvider* dpp,
                                   sal::Driver* driver,
                                   sal::Bucket* bucket,
                                   optional_yield y);

// if bucket has bucket logging configuration associated with it then:
// if "remove_attr" is true, the bucket logging configuration should be removed from the bucket
// in addition:
// any pending log objects should be comitted to the log bucket
// and the log bucket should be updated to remove the bucket as a source
// if "last_committed" is not null, it will be set to the name of the last committed object
// 停用时可先移除配置，后续清理失败可能仍返回成功且不填提交名。
int source_bucket_cleanup(const DoutPrefixProvider* dpp,
                                   sal::Driver* driver,
                                   sal::Bucket* bucket,
                                   bool remove_attr,
                                   optional_yield y,
                                   std::string* last_committed);

// verify that the target bucket has the correct policy to allow the source bucket to log to it
// note that this function adds entries to the request state environment
// optional error message is returned by reference
// 从请求桶提取来源条件，实际求值使用独立环境，不改写请求环境。
int verify_target_bucket_policy(const DoutPrefixProvider* dpp,
    rgw::sal::Bucket* target_bucket,
    const rgw::ARN& target_resource_arn,
    req_state* s,
    std::string* err_message = nullptr);

// no-req_state variant of the verify_target_bucket_policy(req_state*) overload above.
// source_bucket_arn and source_account are the ARN of the source bucket
// and the id of its owner; they are used as aws:SourceArn / aws:SourceAccount when evaluating the target (log) bucket's policy
// 显式传入来源条件，目标策略必须允许日志服务向指定资源写对象。
int verify_target_bucket_policy(const DoutPrefixProvider* dpp,
    rgw::sal::Bucket* target_bucket,
    const rgw::ARN& target_resource_arn,
    CephContext* cct,
    std::string source_bucket_arn,
    std::string source_account,
    std::string* err_message = nullptr);

// verify that target bucket does not have:
// - bucket logging
// - requester pays
// - encryption
// optional error message is returned by reference
// 拒绝请求者付费、已开启桶日志或具有默认加密算法的目标桶。
int verify_target_bucket_attributes(const DoutPrefixProvider* dpp,
    rgw::sal::Bucket* target_bucket,
    std::string* err_message = nullptr);

// return true if at least one source bucket logs into this bucket,
// based on the logging sources attribute of the bucket
// 空来源集合不算投递目标，属性损坏时保守地按目标桶处理。
bool is_logging_target(const DoutPrefixProvider* dpp,
    const rgw::sal::Attrs& attrs);

// given a source bucket this function is parsing the configuration object
// extracting the target bucket and load it
// the log bucket tenant is taken from configuration
// however, if not explicitly set there, it is taken from the tenant parameter
// both configuration and target bucket are returned by reference
// 显式刷新日志时解析配置并加载目标桶，源桶未配置返回缺少数据错误。
int get_target_and_conf_from_source(
    const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver,
    rgw::sal::Bucket* src_bucket,
    const std::string& tenant,
    configuration& configuration,
    std::unique_ptr<rgw::sal::Bucket>& target_bucket,
    optional_yield y);

} // namespace rgw::bucketlogging

