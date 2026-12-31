// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "services/svc_zone.h"
#include "rgw_account.h"
#include "rgw_b64.h"
#include "rgw_sal.h"
#include "rgw_pubsub.h"
#include "rgw_string.h"
#include "rgw_xml.h"
#include "rgw_arn.h"
#include "rgw_bucket.h"
#include "driver/rados/rgw_notify.h"
#include "common/errno.h"
#include "include/function2.hpp"
#include <regex>
#include <algorithm>

#define dout_subsys ceph_subsys_rgw

// 主题元数据键以冒号隔开命名空间和主题名。
static constexpr std::string_view topic_tenant_delim = ":";
// 队列分片编号以点号附在基础名称后。
static constexpr std::string_view topic_shard_delim = "."; 

// format and parse topic metadata keys as tenant:name
// 拼接主题元数据键，空租户也保留分隔符。
std::string get_topic_metadata_key(std::string_view tenant,
                                   std::string_view topic_name)
{
  return string_cat_reserve(tenant, topic_tenant_delim, topic_name);
}

// 从主题所有者推导存储命名空间。
std::string get_topic_metadata_key(const rgw_pubsub_topic& topic)
{
  // use account id or tenant name
  // 用户取所属租户，账户直接用账户标识，不把用户名当成租户。
  std::string_view tenant = std::visit(fu2::overload(
      [] (const rgw_user& u) -> std::string_view { return u.tenant; },
      [] (const rgw_account_id& a) -> std::string_view { return a; }
      ), topic.owner);
  // 使用同一拼接规则生成后端查询键。
  return get_topic_metadata_key(tenant, topic.name);
}

// 从元数据键或队列分片名还原所属租户及基础主题名。
void parse_topic_metadata_key(const std::string& key,
                              std::string& tenant,
                              std::string& name)
{
  // expected format: tenant_name:topic_name*
  // expected format: tenant_name:topic_name.<shard_id>
  // 以第一个冒号划分命名空间，允许前缀为空。
  auto pos = key.find(topic_tenant_delim);
  if (pos != std::string::npos) {
    tenant = key.substr(0, pos);
    name = key.substr(pos + 1);
  } else {
    // 兼容没有租户段的旧名称，并清掉输出参数里的旧租户。
    tenant.clear();
    name = key;
  }
  //remove shard id if present
  // 截去最后一个点及其后缀，这里没有检查后缀是否为数字。
  pos = name.find_last_of(topic_shard_delim);
  if(pos != std::string::npos){
    name = name.substr(0, pos);
  } 
}

// 将时间戳和传入的对象摘要拼成事件标识。
void set_event_id(std::string& id, const std::string& hash, const utime_t& ts) {
  char buf[64];
  // 秒和微秒分别补齐最小宽度，通知构造路径把 ETag 作为末段。
  const auto len = snprintf(buf, sizeof(buf), "%010ld.%06ld.%s", (long)ts.sec(), (long)ts.usec(), hash.c_str());
  // 仅在格式化长度为正时赋值，使用返回长度要求完整结果能装入缓冲区。
  if (len > 0) {
    id.assign(buf, len);
  }
}

// 检查当前事件是否被该条桶通知订阅。
bool match(const rgw::notify::EventTypeList& events, rgw::notify::EventType event) {
  // if event list exists, and none of the events in the list matches the event type, filter the message
  // 空列表直接放行，非空列表借助事件位交集查找任一匹配项。
  if (!events.empty() && std::find(events.begin(), events.end(), event) == events.end()) {
    return false;
  }
  return true;
}

// 解码同名的多个事件节点，保留配置顺序。
void do_decode_xml_obj(rgw::notify::EventTypeList& l, const std::string& name, XMLObj *obj) {
  // 先清除上次解析结果，便于区分本次是否省略事件。
  l.clear();

  // 只遍历传入名称对应的子节点。
  XMLObjIter iter = obj->find(name);
  XMLObj *o;

  while ((o = iter.get_next())) {
    std::string val;
    // 先解出节点文本，再将未知名称也作为枚举值交给上层校验。
    decode_xml_obj(val, o);
    l.push_back(rgw::notify::from_string(val));
  }
}

// 将一条 S3 主题通知配置转换为桶过滤规则所需字段。
bool rgw_pubsub_s3_notification::decode_xml(XMLObj *obj) {
  const auto throw_if_missing = true;
  // 缺少通知标识或主题 ARN 时由 XML 解码器抛错。
  RGWXMLDecoder::decode_xml("Id", id, obj, throw_if_missing);
  
  RGWXMLDecoder::decode_xml("Topic", topic_arn, obj, throw_if_missing);
  
  // 未提供过滤器时不要求存在 Filter 节点。
  RGWXMLDecoder::decode_xml("Filter", filter, obj);

  // 汇集全部 Event 子节点后才决定是否补默认值。
  do_decode_xml_obj(events, "Event", obj);
  // 省略事件只补创建和删除两组，不会自动订阅同步或生命周期事件。
  if (events.empty()) {
    // if no events are provided, we assume all events
    events.push_back(rgw::notify::ObjectCreated);
    events.push_back(rgw::notify::ObjectRemoved);
  }
  return true;
}

// 按 S3 查询接口的节点结构回写单条通知配置。
void rgw_pubsub_s3_notification::dump_xml(Formatter *f) const {
  ::encode_xml("Id", id, f);
  ::encode_xml("Topic", topic_arn.c_str(), f);
  // 空过滤器不输出，避免产生无规则的 Filter 节点。
  if (filter.has_content()) {
      ::encode_xml("Filter", filter, f);
  }
  // 每个订阅项单独写一个带完整事件名的节点。
  for (const auto& event : events) {
    ::encode_xml("Event", rgw::notify::to_string(event), f);
  }
}

// 收集根节点下所有主题通知，空集合也能完成解码。
bool rgw_pubsub_s3_notifications::decode_xml(XMLObj *obj) {
  do_decode_xml_obj(list, "TopicConfiguration", obj);
  return true;
}

// 将桶内保存的过滤项投影为查询响应，使用主题 ARN 对外标识目标。
rgw_pubsub_s3_notification::rgw_pubsub_s3_notification(const rgw_pubsub_topic_filter& topic_filter) :
    id(topic_filter.s3_id), events(topic_filter.events), topic_arn(topic_filter.topic.arn), filter(topic_filter.s3_filter) {} 

// 在同一个通知配置根节点下逐条输出主题配置。
void rgw_pubsub_s3_notifications::dump_xml(Formatter *f) const {
  do_encode_xml("NotificationConfiguration", list, "TopicConfiguration", f);
}

// 将实际投递的事件组织为 S3 通知记录。
void rgw_pubsub_s3_event::dump(Formatter *f) const {
  encode_json("eventVersion", eventVersion, f);
  encode_json("eventSource", eventSource, f);
  encode_json("awsRegion", awsRegion, f);
  // 将事件携带的时间转为通知 JSON 使用的时间表示。
  utime_t ut(eventTime);
  encode_json("eventTime", ut, f);
  encode_json("eventName", eventName, f);
  {
    // 触发者身份与下方的桶所有者分别输出。
    Formatter::ObjectSection s(*f, "userIdentity");
    encode_json("principalId", userIdentity, f);
  }
  {
    Formatter::ObjectSection s(*f, "requestParameters");
    encode_json("sourceIPAddress", sourceIPAddress, f);
  }
  {
    // 把原请求标识和网关标识放在响应信息中。
    Formatter::ObjectSection s(*f, "responseElements");
    encode_json("x-amz-request-id", x_amz_request_id, f);
    encode_json("x-amz-id-2", x_amz_id_2, f);
  }
  {
    // 在同一 S3 节点下关联命中的通知配置、桶实例和对象版本。
    Formatter::ObjectSection s(*f, "s3");
    encode_json("s3SchemaVersion", s3SchemaVersion, f);
    encode_json("configurationId", configurationId, f);
    {
        Formatter::ObjectSection sub_s(*f, "bucket");
        encode_json("name", bucket_name, f);
        {
            Formatter::ObjectSection sub_sub_s(*f, "ownerIdentity");
            encode_json("principalId", bucket_ownerIdentity, f);
        }
        encode_json("arn", bucket_arn, f);
        encode_json("id", bucket_id, f);
    }
    {
        // 对象明细同时携带顺序标识和过滤时可用的元数据、标签。
        Formatter::ObjectSection sub_s(*f, "object");
        encode_json("key", object_key, f);
        encode_json("size", object_size, f);
        encode_json("eTag", object_etag, f);
        encode_json("versionId", object_versionId, f);
        encode_json("sequencer", object_sequencer, f);
        encode_json("metadata", x_meta_map, f);
        encode_json("tags", tags, f);
    }
  }
  // 事件标识和主题透传数据位于记录顶层。
  encode_json("eventId", id, f);
  encode_json("opaqueData", opaque_data, f);
}

namespace rgw::notify {
    void event_entry_t::dump(Formatter *f) const {
      Formatter::ObjectSection s(*f, "entry");
      {
        Formatter::ObjectSection sub_s(*f, "event");
        event.dump(f);
      }
      encode_json("pushEndpoint", push_endpoint, f);
      encode_json("pushEndpointArgs", push_endpoint_args, f);
      encode_json("topic", arn_topic, f);
      encode_json("creationTime", creation_time, f);
      encode_json("TTL", time_to_live, f);
      encode_json("maxRetries", max_retries, f);
      encode_json("retrySleepDuration", retry_sleep_duration, f);
    }
}

// 将所有者、投递目标和策略一起编码为主题 JSON。
void rgw_pubsub_topic::dump(Formatter *f) const
{
  encode_json("owner", owner, f);
  encode_json("name", name, f);
  encode_json("dest", dest, f);
  encode_json("arn", arn, f);
  encode_json("opaqueData", opaque_data, f);
  encode_json("policy", policy_text, f);
}

// 生成主题 XML，目标以嵌套节点表示。
void rgw_pubsub_topic::dump_xml(Formatter *f) const
{
  encode_xml("User", to_string(owner), f);
  encode_xml("Name", name, f);
  encode_xml("EndPoint", dest, f);
  encode_xml("TopicArn", arn, f);
  encode_xml("OpaqueData", opaque_data, f);
  encode_xml("Policy", policy_text, f);
}

// 将一项主题属性包装成键值条目。
void encode_xml_key_value_entry(const std::string& key, const std::string& value, Formatter *f) {
  f->open_object_section("entry");
  encode_xml("key", key, f);
  encode_xml("value", value, f);
  f->close_section(); // entry
}

// 以属性列表形式返回主题，供按属性查询的接口使用。
void rgw_pubsub_topic::dump_xml_as_attributes(Formatter *f) const
{
  f->open_array_section("Attributes");
  encode_xml_key_value_entry("User", to_string(owner), f);
  encode_xml_key_value_entry("Name", name, f);
  // 属性值只能放一段文本，先将投递目标序列化成 JSON。
  encode_xml_key_value_entry("EndPoint", dest.to_json_str(), f);
  encode_xml_key_value_entry("TopicArn", arn, f);
  encode_xml_key_value_entry("OpaqueData", opaque_data, f);
  encode_xml_key_value_entry("Policy", policy_text, f);
  std::ostringstream stream;
  f->close_section(); // Attributes
}

// 从主题 JSON 恢复所有者、目标配置和访问策略。
void rgw_pubsub_topic::decode_json(JSONObj* f) {
  JSONDecoder::decode_json("owner", owner, f);
  JSONDecoder::decode_json("name", name, f);
  JSONDecoder::decode_json("dest", dest, f);
  JSONDecoder::decode_json("arn", arn, f);
  JSONDecoder::decode_json("opaqueData", opaque_data, f);
  JSONDecoder::decode_json("policy", policy_text, f);
}

// 按配置名输出订阅列表，保留通配项的文本表示。
void encode_json(const char *name, const rgw::notify::EventTypeList& l, Formatter *f)
{
  f->open_array_section(name);
  for (auto iter = l.cbegin(); iter != l.cend(); ++iter) {
    f->dump_string("obj", rgw::notify::to_string(*iter));
  }
  f->close_section();
}

// 桶通知仅引用主题 ARN，同时返回通知标识和两层过滤条件。
void rgw_pubsub_topic_filter::dump(Formatter *f) const
{
  encode_json("TopicArn", topic.arn, f);
  encode_json("Id", s3_id, f);
  encode_json("Events", events, f);
  encode_json("Filter", s3_filter, f);
}

// 将桶内每条主题绑定编码为一项通知配置。
void rgw_pubsub_bucket_topics::dump(Formatter *f) const
{
  Formatter::ArraySection s(*f, "notifications");
  for (auto& t : topics) {
    encode_json(t.first.c_str(), t.second, f);
  }
}

// 输出主题集合时按目标主题名过滤自动生成的副本。
void rgw_pubsub_topics::dump(Formatter *f) const
{
  Formatter::ArraySection s(*f, "topics");
  for (auto& t : topics) {
    auto& topic = t.second;
    // 名称与目标主题名不一致的绑定副本不进入此 JSON 列表。
    if (topic.name == topic.dest.arn_topic) {
      encode_json(t.first.c_str(), topic, f);
    }
  }
}

// XML 列表遍历全部条目，此处未执行 JSON 路径的同名筛选。
void rgw_pubsub_topics::dump_xml(Formatter *f) const
{
  for (auto& t : topics) {
    encode_xml("member", t.second, f);
  }
}

// 导出用于主题 JSON 的目标配置，包含队列基础名和分片数。
void rgw_pubsub_dest::dump(Formatter *f) const
{
  using rgw::notify::DEFAULT_GLOBAL_VALUE;
  using rgw::notify::DEFAULT_CONFIG;
  encode_json("push_endpoint", push_endpoint, f);
  encode_json("push_endpoint_args", push_endpoint_args, f);
  encode_json("push_endpoint_topic", arn_topic, f);
  encode_json("stored_secret", stored_secret, f);
  encode_json("persistent", persistent, f);
  encode_json("persistent_queue", persistent_queue, f);
  // 各项独立判断是否继承全局配置，继承时输出 None 而非哨兵数值。
  encode_json("time_to_live", time_to_live!=DEFAULT_GLOBAL_VALUE? std::to_string(time_to_live): DEFAULT_CONFIG, f);
  encode_json("max_retries", max_retries!=DEFAULT_GLOBAL_VALUE? std::to_string(max_retries): DEFAULT_CONFIG, f);
  encode_json("retry_sleep_duration", retry_sleep_duration!=DEFAULT_GLOBAL_VALUE? std::to_string(retry_sleep_duration): DEFAULT_CONFIG, f);
  encode_json("num_shards", num_shards, f);
}

// 按 XML 接口字段名输出端点和持久投递参数。
void rgw_pubsub_dest::dump_xml(Formatter *f) const
{
  using rgw::notify::DEFAULT_GLOBAL_VALUE;
  using rgw::notify::DEFAULT_CONFIG;
  encode_xml("EndpointAddress", push_endpoint, f);
  encode_xml("EndpointArgs", push_endpoint_args, f);
  encode_xml("EndpointTopic", arn_topic, f);
  encode_xml("HasStoredSecret", stored_secret, f);
  encode_xml("Persistent", persistent, f);
  // 时间和次数都按文本给出，未覆盖的配置统一显示 None。
  encode_xml("TimeToLive", time_to_live!=DEFAULT_GLOBAL_VALUE? std::to_string(time_to_live): DEFAULT_CONFIG, f);
  encode_xml("MaxRetries", max_retries!=DEFAULT_GLOBAL_VALUE? std::to_string(max_retries): DEFAULT_CONFIG, f);
  encode_xml("RetrySleepDuration", retry_sleep_duration!=DEFAULT_GLOBAL_VALUE? std::to_string(retry_sleep_duration): DEFAULT_CONFIG, f);
}

// 为主题属性生成使用 XML 属性命名习惯的 JSON 字符串。
std::string rgw_pubsub_dest::to_json_str() const
{
  using rgw::notify::DEFAULT_GLOBAL_VALUE;
  using rgw::notify::DEFAULT_CONFIG;
  JSONFormatter f;
  f.open_object_section("");
  encode_json("EndpointAddress", push_endpoint, &f);
  encode_json("EndpointArgs", push_endpoint_args, &f);
  encode_json("EndpointTopic", arn_topic, &f);
  encode_json("HasStoredSecret", stored_secret, &f);
  encode_json("Persistent", persistent, &f);
  encode_json("TimeToLive", time_to_live!=DEFAULT_GLOBAL_VALUE? std::to_string(time_to_live): DEFAULT_CONFIG, &f);
  encode_json("MaxRetries", max_retries!=DEFAULT_GLOBAL_VALUE? std::to_string(max_retries): DEFAULT_CONFIG, &f);
  encode_json("RetrySleepDuration", retry_sleep_duration!=DEFAULT_GLOBAL_VALUE? std::to_string(retry_sleep_duration): DEFAULT_CONFIG, &f);
  f.close_section();
  std::stringstream ss;
  // 整个端点对象封闭后再取出文本，作为一个属性值返回。
  f.flush(ss);
  return ss.str();
}

// 按主题 JSON 的下划线字段名还原目标和持久队列设置。
void rgw_pubsub_dest::decode_json(JSONObj* f) {
  using rgw::notify::DEFAULT_CONFIG;
  using rgw::notify::DEFAULT_GLOBAL_VALUE;
  JSONDecoder::decode_json("push_endpoint", push_endpoint, f);
  JSONDecoder::decode_json("push_endpoint_args", push_endpoint_args, f);
  JSONDecoder::decode_json("push_endpoint_topic", arn_topic, f);
  JSONDecoder::decode_json("stored_secret", stored_secret, f);
  JSONDecoder::decode_json("persistent", persistent, f);
  JSONDecoder::decode_json("persistent_queue", persistent_queue, f);
  std::string ttl;
  JSONDecoder::decode_json("time_to_live", ttl, f);
  // 将 None 还原为全局配置哨兵，其他文本交给无符号整数转换。
  time_to_live = ttl == DEFAULT_CONFIG ? DEFAULT_GLOBAL_VALUE : std::stoul(ttl);

  std::string max_retry;
  JSONDecoder::decode_json("max_retries", max_retry, f);
  // 最大重试次数单独继承，显式零值保留为零。
  max_retries = max_retry == DEFAULT_CONFIG ? DEFAULT_GLOBAL_VALUE
                                            : std::stoul(max_retry);

  std::string sleep_dur;
  JSONDecoder::decode_json("retry_sleep_duration", sleep_dur, f);
  // 重试间隔同样允许继承，数值转换异常未在此捕获。
  retry_sleep_duration = sleep_dur == DEFAULT_CONFIG ? DEFAULT_GLOBAL_VALUE
                                                     : std::stoul(sleep_dur);

  // if no "num_shards" field found in the JSON blob, num_shards defaults to 1
  // (in the member initializer) for backward compatibility with pre-sharding
  // persistent topics. Non-persistent topics don't use "num_shards".
  // 读取持久队列分片数，供选择目标分片和遍历删除使用。
  JSONDecoder::decode_json("num_shards", num_shards, f);
}

// 返回按需生成队列对象名的视图。
ShardNamesView rgw_pubsub_dest::get_shard_names() const {
  // 按值捕获基础名称，迭代时无需再访问原目标对象。
  const std::string base_name = persistent_queue; 
  // 零号分片沿用原队列名，其余分片追加点号和十进制序号。
  auto get_shard_name = [base_name](uint64_t i){return i != 0 ? fmt::format("{}.{}", base_name, i) : base_name;};
  // 半开区间不包含分片总数，零个分片时不会生成任何名字。
  return std::ranges::views::iota(uint64_t{0}, num_shards) | std::ranges::views::transform(std::function<std::string(uint64_t)>(get_shard_name));
}

// 绑定本次操作的租户和存储驱动，按站点能力选择通知布局。
RGWPubSub::RGWPubSub(rgw::sal::Driver* _driver,
                     const std::string& _tenant,
                     const rgw::SiteConfig& site)
    : driver(_driver), tenant(_tenant),
      // 所有区域组都支持新版通知才启用，租户迁移状态另行检查。
      use_notification_v2(rgw::all_zonegroups_support(site, rgw::zone_features::notification_v2))
{
}

// 从起始游标列举一页主题，结果可能少于底层返回的键数。
int RGWPubSub::get_topics_v2(const DoutPrefixProvider* dpp,
                             const std::string& start_marker, int max_items,
                             rgw_pubsub_topics& result, std::string& next_marker,
                             optional_yield y) const
{
  // 账户标识走专用主题索引，普通租户才扫描主题元数据。
  if (rgw::account::validate_id(tenant)) {
    // if our tenant is an account, return the account listing
    return list_account_topics(dpp, start_marker, max_items,
                               result, next_marker, y);
  }
 
  // TODO: prefix filter on 'tenant:'
  void* handle = NULL;
  // 从传入位置打开主题键迭代器，此处未按租户前缀限缩扫描。
  int ret = driver->meta_list_keys_init(dpp, "topic", start_marker, &handle);
  // 初始化失败时没有可供后续读取的迭代句柄。
  if (ret < 0) {
    return ret;
  }
  // 成功取得句柄后登记退出清理，翻页出错也要释放迭代资源。
  auto g = make_scope_guard(
      [this, handle] { driver->meta_list_keys_complete(handle); });

  // 普通租户单页最多扫描一千个原始键。
  if (max_items > 1000) {
    max_items = 1000;
  }
  std::list<std::string> topics;
  bool truncated = false;
  // 只取一页，同时取得底层是否还有后续键的标志。
  ret = driver->meta_list_keys_next(dpp, handle, max_items, topics, &truncated);
  // 列键失败直接返回驱动错误，由作用域守卫关闭句柄。
  if (ret < 0) {
    ldpp_dout(dpp, 1)
        << "ERROR: lists_keys_next(): " << cpp_strerror(-ret) << dendl;
    return ret;
  }
  // 逐键拆出命名空间和主题名，再决定是否需要读取主题正文。
  for (const auto& key : topics) {
    std::string topic_name;
    std::string topic_tenant;
    parse_topic_metadata_key(key, topic_tenant, topic_name);
    // 其他租户的键也占本页扫描额度，跳过后不补取。
    if (tenant != topic_tenant) {
      continue;
    }
    rgw_pubsub_topic topic;
    // 列表只需主题详情，不请求桶反向映射。
    int r = get_topic(dpp, topic_name, topic, y, nullptr);
    // 单个主题读取失败只跳过该项，不中断本页。
    if (r < 0) {
      continue;
    }
    // 按主题名放入结果，同名键会覆盖已有项。
    result.topics[topic_name] = std::move(topic);
  }
  // 是否续页取决于底层截断标志，即使本页过滤后为空也可能有下一页。
  if (truncated) {
    // 在释放句柄之前取得扫描游标，不能用最后一个命中的主题名代替。
    next_marker = driver->meta_get_marker(handle);
  } else {
    // 到末页时清掉调用方上一次的续页位置。
    next_marker.clear();
  }
  return ret;
}

// 旧版列表直接读取租户整张主题表，无需跟踪写版本。
int RGWPubSub::get_topics_v1(const DoutPrefixProvider* dpp,
                             rgw_pubsub_topics& result,
                             optional_yield y) const
{
  return read_topics_v1(dpp, result, nullptr, y);
}

// 走账户索引列出一页名称，再逐个补齐主题详情。
int RGWPubSub::list_account_topics(const DoutPrefixProvider* dpp,
                                   const std::string& start_marker,
                                   int max_items, rgw_pubsub_topics& result,
                                   std::string& next_marker,
                                   optional_yield y) const
{
  // 账户路径同样将单次列举上限压到一千项。
  if (max_items > 1000) {
    max_items = 1000;
  }

  rgw::sal::TopicList listing;
  // 将账户标识和起始游标一起交给驱动定位该页。
  int ret = driver->list_account_topics(dpp, y, tenant, start_marker,
                                        max_items, listing);
  // 索引读取失败时不尝试逐个加载主题。
  if (ret < 0) {
    return ret;
  }

  // 遍历账户索引返回的名称，不再做普通租户的全局键过滤。
  for (const auto& topic_name : listing.topics) {
    rgw_pubsub_topic topic;
    // 逐个读取主题而不加载订阅桶集合。
    int r = get_topic(dpp, topic_name, topic, y, nullptr);
    // 主题详情读取失败不改变索引给出的续页位置。
    if (r < 0) {
      continue;
    }
    result.topics[topic_name] = std::move(topic);
  }

  // 直接转交账户索引的下一页游标。
  next_marker = std::move(listing.next_marker);
  return 0;
}

// 读取旧版租户主题表，按需把读取版本交给后续修改。
int RGWPubSub::read_topics_v1(const DoutPrefixProvider *dpp, rgw_pubsub_topics& result,
                              RGWObjVersionTracker *objv_tracker, optional_yield y) const
{
  // 传入可空版本跟踪器，纯查询无需保存版本。
  const int ret = driver->read_topics(tenant, result, objv_tracker, y, dpp);
  // 包括表不存在在内的错误都交给上层按具体操作解释。
  if (ret < 0) {
    ldpp_dout(dpp, 10) << "WARNING: failed to read topics info: ret=" << ret << dendl;
    return ret;
  }
  return 0;
}

// 将修改后的整张旧版租户主题表连同版本信息交给驱动。
int RGWPubSub::write_topics_v1(const DoutPrefixProvider *dpp, const rgw_pubsub_topics& topics,
                               RGWObjVersionTracker *objv_tracker, optional_yield y) const
{
  // 使用读取阶段留下的版本跟踪器提交整表更新。
  const int ret = driver->write_topics(tenant, topics, objv_tracker, y, dpp);
  // 此包装层把写入返回的 ENOENT 也归为成功，其他负值才上抛。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write topics info: ret=" << ret << dendl;
    return ret;
  }
  return 0;
}

// 读取旧版桶通知对象，缺失时允许调用方从空集合开始。
int RGWPubSub::Bucket::read_topics(const DoutPrefixProvider *dpp, rgw_pubsub_bucket_topics& result,
    RGWObjVersionTracker *objv_tracker, optional_yield y) const
{
  // 从桶句柄读取绑定表，修改路径还会接收本次读取版本。
  const int ret = bucket->read_topics(result, objv_tracker, y, dpp);
  // 只忽略对象不存在，其他错误不能当作没有订阅。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 1) << "ERROR: failed to read bucket topics info: ret=" << ret << dendl;
    return ret;
  }
  return 0;
}

// 写回桶通知前确认迁移窗口允许更新。
int RGWPubSub::Bucket::write_topics(const DoutPrefixProvider *dpp, const rgw_pubsub_bucket_topics& topics,
					RGWObjVersionTracker *objv_tracker,
					optional_yield y) const
{
  // 仅启用新版特性时检查桶所属租户的旧表。
  if (ps.use_notification_v2) { 
    // 只有明确返回 ENOENT 才继续，旧表仍在或查询异常均要求稍后再试。
    if (const auto ret = ps.driver->stat_topics_v1(bucket->get_tenant(), y, dpp); ret != -ENOENT) {
      ldpp_dout(dpp, 1) << "WARNING: " << (ret == 0 ? "topic migration in process" : "cannot determine topic migration status. ret = " + std::to_string(ret))
        << ". please try again later" << dendl; 
      return -ERR_SERVICE_UNAVAILABLE;
    }
  }
  // 将完整绑定表与原读取版本一起提交给桶实现。
  const int ret = bucket->write_topics(topics, objv_tracker, y, dpp);
  // 写入失败原样返回，本层不重读或重试。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write bucket topics info: ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 根据站点能力与租户迁移状态选择单主题读取路径。
int RGWPubSub::get_topic(const DoutPrefixProvider* dpp,
                         const std::string& name,
                         rgw_pubsub_topic& result,
                         optional_yield y,
                         std::set<std::string>* subscribed_buckets) const {
  // 必须明确查不到旧表才读新版对象，旧表存在或探测出错均回到旧版。
  if (use_notification_v2 && driver->stat_topics_v1(tenant, y, dpp) == -ENOENT) {
    // in case of v1 or during migration we use v1 topics
    // 按主题名和租户直接读取新版主题，不申请写入版本。
    int ret = driver->read_topic_v2(name, tenant, result, nullptr, y, dpp);
    // 主题读取失败时不能再按它查询订阅桶。
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "failed to read topic info for name: " << name
                        << " tenant: " << tenant << ", ret=" << ret << dendl;
      return ret;
    }
    // 仅在调用方提供输出集合时读取主题到桶的反向映射。
    if (subscribed_buckets) {
      ret =
          driver->get_bucket_topic_mapping(result, *subscribed_buckets, y, dpp);
      // 反向查询失败时主题正文可能已经填好，但最终仍返回映射错误。
      if (ret < 0) {
        ldpp_dout(dpp, 1)
            << "failed to fetch bucket topic mapping info for topic: " << name
            << " tenant: " << tenant << ", ret=" << ret << dendl;
      }
    }
    return ret;
  }
  rgw_pubsub_topics topics;
  // 旧版先加载整个租户的主题表，不额外查询反向映射。
  const int ret = read_topics_v1(dpp, topics, nullptr, y);
  // 整表读取失败时保留底层错误。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to read topics info: ret=" << ret << dendl;
    return ret;
  }

  // 在已加载的表内按名称定位单条主题。
  auto iter = topics.topics.find(name);
  // 表存在但没有该名称时显式报告主题不存在。
  if (iter == topics.topics.end()) {
    ldpp_dout(dpp, 1) << "ERROR: topic not found" << dendl;
    return -ENOENT;
  }

  // 将命中的主题复制出去，局部主题表随后释放。
  result = iter->second;
  return 0;
}

// 从桶句柄已有属性解码新版通知集合。
int get_bucket_notifications(const DoutPrefixProvider* dpp,
                             rgw::sal::Bucket* bucket,
                             rgw_pubsub_bucket_topics& bucket_topics) {
  // 借用桶的属性表，本函数不重新从后端读取桶。
  const rgw::sal::Attrs& attrs = bucket->get_attrs();
  auto iter = attrs.find(RGW_ATTR_BUCKET_NOTIFICATION);
  // 没有通知属性时直接成功，不主动清空调用方已有结果。
  if (iter == attrs.end()) {
    return 0;
  }
  try {
    const auto& bl = iter->second;
    auto biter = bl.cbegin();
    // 用缓冲区迭代器按持久格式还原桶主题过滤表。
    bucket_topics.decode(biter);
  // 损坏的编码转换为 I/O 错误，不能当成空配置继续删除。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 1) << "ERROR: failed to decode bucket topics for bucket: "
                      << bucket->get_name() << dendl;
    return -EIO;
  }
  return 0;
}

// 用通知标识和主题名拼出桶内绑定键，通知标识排在前面。
std::string topic_to_unique(const std::string& topic,
                            const std::string& notification) {
  return notification + "_" + topic;
}

// from list of bucket topics, find the one that was auto-generated by a notification
// 按通知标识寻找首个关联主题，返回过滤项副本。
std::optional<rgw_pubsub_topic_filter> find_unique_topic(
    const rgw_pubsub_bucket_topics& bucket_topics,
    const std::string& notification_id) {
  // 比较规则中保存的 S3 标识，无需从复合键反向拆分。
  auto it = std::find_if(bucket_topics.topics.begin(), bucket_topics.topics.end(),
                         [&](const auto& val) { return notification_id == val.second.s3_id; });
  // 副本在原表元素被删除后仍可用于清理反向映射。
  if (it != bucket_topics.topics.end())
    return it->second;
  // 未命中时由新旧删除路径各自决定是否报错。
  return std::nullopt;
}

// 单条通知删除后先保存桶属性，再按剩余规则数量决定是否清理映射。
int store_bucket_attrs_and_update_mapping(
    const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver,
    rgw::sal::Bucket* bucket,
    rgw_pubsub_bucket_topics& bucket_topics,
    const rgw_pubsub_topic& topic,
    optional_yield y) {
  // 直接修改桶句柄持有的属性，保存失败时此处没有还原内存副本。
  rgw::sal::Attrs& attrs = bucket->get_attrs();
  // 还有任何规则时都重编码整张表。
  if (!bucket_topics.topics.empty()) {
    bufferlist bl;
    bucket_topics.encode(bl);
    // 用新缓冲区替换原通知属性，保留其他桶属性。
    attrs[RGW_ATTR_BUCKET_NOTIFICATION] = std::move(bl);
  } else {
    // 最后一条规则移除后删除属性本身。
    auto it = attrs.find(RGW_ATTR_BUCKET_NOTIFICATION);
    // 只有找到属性才擦除迭代器指向的项。
    if (it != attrs.end()) {
      attrs.erase(it);
    }
  }
  // 先提交桶侧变更，反向映射更新不在同一次写入内。
  auto ret = bucket->merge_and_store_attrs(dpp, attrs, y);
  // 桶属性保存失败立即返回，不能继续删除反向记录。
  if (ret < 0) {
    ldpp_dout(dpp, 1)
        << "Failed to store RGW_ATTR_BUCKET_NOTIFICATION on bucket="
        << bucket->get_name() << " returned err= " << ret << dendl;
    return ret;
  }
  // 判断的是全桶规则是否清空，其他主题仍有规则时也会跳过映射删除。
  if (bucket_topics.topics.empty()) {
    // remove the bucket name from  the topic-bucket omap
    // 用带租户的桶名从当前主题映射中移除此桶，布尔参数表示删除。
    auto op_ret = driver->update_bucket_topic_mapping(
        topic,
        rgw_make_bucket_entry_name(bucket->get_tenant(), bucket->get_name()),
        /*add_mapping=*/false, y, dpp);
    // 映射失败不覆盖已成功的属性写入结果，也没有回滚。
    if (op_ret < 0) {
      // TODO: should the error be reported, as attrs are already deleted.
      // ret = op_ret;
    }
  }
  return ret;
}

// 清空桶上的整项通知属性，反向映射由调用方另行清理。
int delete_notification_attrs(const DoutPrefixProvider* dpp,
                              rgw::sal::Bucket* bucket,
                              optional_yield y) {
  auto& attrs = bucket->get_attrs();
  auto iter = attrs.find(RGW_ATTR_BUCKET_NOTIFICATION);
  // 属性已不存在时无需写回。
  if (iter == attrs.end()) {
    return 0;
  }
  // delete all notifications of on a bucket
  // 只移除通知字段，其他桶属性继续保留。
  attrs.erase(iter);
  // 将删除后的属性表交给桶实现保存。
  auto ret = bucket->merge_and_store_attrs(dpp, attrs, y);
  // 保存失败仍返回原错误，调用方据此停止后续清理。
  if (ret < 0) {
    ldpp_dout(dpp, 1)
        << "Failed to remove RGW_ATTR_BUCKET_NOTIFICATION attr on bucket="
        << bucket->get_name() << " ret= " << ret << dendl;
  }
  return ret;
}

// 新版按通知标识删除单条绑定，空标识表示清空该桶。
int remove_notification_v2(const DoutPrefixProvider* dpp,
                           rgw::sal::Driver* driver,
                           rgw::sal::Bucket* bucket,
                           const std::string& notification_id,
                           optional_yield y) {
  rgw_pubsub_bucket_topics bucket_topics;
  // 先取得原规则集合，删除属性后仍要用它定位相关主题。
  auto ret = get_bucket_notifications(dpp, bucket, bucket_topics);
  // 无法解码时保留错误，不按无通知处理。
  if (ret < 0) {
    return ret;
  }
  // no notifications on the bucket.
  // 空集合直接成功，不再尝试修复可能残留的反向映射。
  if (bucket_topics.topics.empty()) {
    return 0;
  }
  // delete all notifications
  // 空标识选择批量删除路径。
  if (notification_id.empty()) {
    // 先删除桶通知属性，成功后才处理所有相关主题。
    ret = delete_notification_attrs(dpp, bucket, y);
    // 属性写失败时停止，避免提前删掉反向引用。
    if (ret < 0) {
      return ret;
    }
    // 用原集合和带租户的桶名批量清理主题侧映射。
    int op_ret = driver->remove_bucket_mapping_from_topics(
        bucket_topics,
        rgw_make_bucket_entry_name(bucket->get_tenant(), bucket->get_name()), y,
        dpp);
    // 此处保留属性删除的成功结果，映射清理报错不会传给调用方。
    if (op_ret < 0) {
      // TODO: should the error be reported, as attrs are already deleted.
      // ret = op_ret;
    }
    return ret;
  }

  // delete a specific notification
  // 指定标识时先取规则副本，从中获得真实主题名。
  const auto unique_topic = find_unique_topic(bucket_topics, notification_id);
  // 新版将找不到通知视为已经删除，重复调用直接成功。
  if (!unique_topic) {
    // notification to be removed is not found - considered success
    ldpp_dout(dpp, 20) << "notification '" << notification_id
                       << "' already removed" << dendl;
    return 0;
  }
  const auto& topic_name = unique_topic->topic.name;
  // 以通知标识和主题名重建复合键，只擦除对应绑定。
  bucket_topics.topics.erase(topic_to_unique(topic_name, notification_id));
  // 保存剩余规则并按全桶是否为空决定是否清理该主题映射。
  return store_bucket_attrs_and_update_mapping(
      dpp, driver, bucket, bucket_topics, unique_topic->topic, y);
}

// 旧版桶通知通过读取、修改、写回整表建立主题绑定。
int RGWPubSub::Bucket::create_notification(const DoutPrefixProvider *dpp, const std::string& topic_name,
    const rgw::notify::EventTypeList& events, OptionalFilter s3_filter, const std::string& notif_name, optional_yield y) const {
  rgw_pubsub_topic topic_info;

  // 先确认主题可读，取其配置作为绑定快照。
  int ret = ps.get_topic(dpp, topic_name, topic_info, y, nullptr);
  // 无法取得主题时不改桶通知表。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to read topic '" << topic_name << "' info: ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "successfully read topic '" << topic_name << "' info" << dendl;

  // 同一个版本跟踪器贯穿桶表读取和写回。
  RGWObjVersionTracker objv_tracker;
  rgw_pubsub_bucket_topics bucket_topics;

  // 载入已有规则，以便更新一项时保留其他主题。
  ret = read_topics(dpp, bucket_topics, &objv_tracker, y);
  // 读取出错时不得用空表覆盖原配置。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to read topics from bucket '" << 
      bucket->get_name() << "': ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "successfully read " << bucket_topics.topics.size() << " topics from bucket '" << 
    bucket->get_name() << "'" << dendl;

  // 按主题名新建或复用绑定，替换主题快照、事件列表和通知标识。
  auto& topic_filter = bucket_topics.topics[topic_name];
  topic_filter.topic = topic_info;
  topic_filter.events = events;
  topic_filter.s3_id = notif_name;
  // 仅显式传入过滤器时覆盖，复用旧项且参数为空会保留旧过滤规则。
  if (s3_filter) {
    topic_filter.s3_filter = *s3_filter;
  }

  // 带上读取版本提交修改，冲突或其他写错误由调用方处理。
  ret = write_topics(dpp, bucket_topics, &objv_tracker, y);
  // 内存表已更新仍需检查存储结果，失败时不报告创建成功。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write topics to bucket '" << bucket->get_name() << "': ret=" << ret << dendl;
    return ret;
  }
    
  ldpp_dout(dpp, 20) << "successfully wrote " << bucket_topics.topics.size() << " topics to bucket '" << bucket->get_name() << "'" << dendl;

  return 0;
}

// 按主题名删除，传假表示无需先查 S3 通知标识。
int RGWPubSub::Bucket::remove_notification(const DoutPrefixProvider *dpp, const std::string& topic_name, optional_yield y) const
{
  return remove_notification_inner(dpp, topic_name, false, y);
}

// 共用旧版单条删除流程，按参数含义选择查找方式。
int RGWPubSub::Bucket::remove_notification_inner(const DoutPrefixProvider *dpp, const std::string& notification_id,
                                  bool is_notification_id, optional_yield y) const
{
  RGWObjVersionTracker objv_tracker;
  rgw_pubsub_bucket_topics bucket_topics;

  // 获取当前绑定表和对应版本，供删除对象或覆盖写回使用。
  auto ret = read_topics(dpp, bucket_topics, &objv_tracker, y);
  // 读取失败时无法确认要移除的绑定，直接返回。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to read bucket topics info: ret=" << ret << dendl;
    return ret;
  }


  // 默认把输入作为表键，按通知标识删除时再替换成主题名。
  std::unique_ptr<std::string> topic_name = std::make_unique<std::string>(notification_id);
  // 只有按通知标识调用才需遍历规则查找主题。
  if(is_notification_id) {
    auto iter = find_unique_topic(bucket_topics, notification_id);
    // 旧版按标识查找未命中返回 ENOENT，与新版幂等成功不同。
    if (!iter) {
      ldpp_dout(dpp, 1) << "ERROR: notification was not found" << dendl;
      return -ENOENT;
    }
    // 从匹配项取出旧表实际使用的主题名称。
    topic_name = std::make_unique<std::string>(iter->topic.name);
  }

  // 按主题键擦除未命中时直接成功，无需写回。
  if (bucket_topics.topics.erase(*topic_name) == 0) {
    ldpp_dout(dpp, 1) << "INFO: no need to remove, topic does not exist" << dendl;
    return 0;
  }

  // 删除最后一项后移除整个桶通知对象。
  if (bucket_topics.topics.empty()) {
    // no more topics - delete the notification object of the bucket
    // 用读取版本约束删除，避免无条件清除后来写入的配置。
    ret = bucket->remove_topics(&objv_tracker, y, dpp);
    // 并发删除导致对象已不存在可以接受，其他错误仍需上报。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 1) << "ERROR: failed to remove bucket topics: ret=" << ret << dendl;
      return ret;
    }
    return 0;
  }

  // write back the notifications without the deleted one
  // 还有绑定时带原版本写回剩余规则。
  ret = write_topics(dpp, bucket_topics, &objv_tracker, y);
  // 写入失败交给调用方，不在本次调用中重放。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write topics info: ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 按通知标识删除，传真要求先解析出关联主题。
int RGWPubSub::Bucket::remove_notification_by_id(const DoutPrefixProvider *dpp, const std::string& notif_id, optional_yield y) const
{
  return remove_notification_inner(dpp, notif_id, true, y);
}

// 旧版批量清理先逐个尝试删除关联主题，再移除桶通知对象。
int RGWPubSub::Bucket::remove_notifications(const DoutPrefixProvider *dpp, optional_yield y) const
{
  // get all topics on a bucket
  rgw_pubsub_bucket_topics bucket_topics;
  // 获取待清理的主题名称，本路径未保留读取版本。
  auto ret  = get_topics(dpp, bucket_topics, y);
  // 无记录可按空表继续，其他读取错误中止清理。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 1) << "ERROR: failed to get list of topics from bucket '" << bucket->get_name() << "', ret=" << ret << dendl;
    return ret ;
  }

  // remove all auto-generated topics
  // 逐项使用表键清理主题，前一项失败不阻止后面的尝试。
  for (const auto& topic : bucket_topics.topics) {
    const auto& topic_name = topic.first;
    // 交给租户主题删除路径处理可能存在的持久队列。
    ret = ps.remove_topic(dpp, topic_name, y);
    // 非缺失错误仅告警，最终结果由桶通知对象删除决定。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(dpp, 5) << "WARNING: failed to remove auto-generated topic '" << topic_name << "', ret=" << ret << dendl;
    }
  }

  // delete the notification object of the bucket
  // 这里传空版本指针，不依赖前面读取的对象版本。
  ret = bucket->remove_topics(nullptr, y, dpp);
  // 桶通知对象已经不存在也视为清理完成。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 1) << "ERROR: failed to remove bucket topics: ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 以新写版本提交单个新版主题对象。
int RGWPubSub::create_topic_v2(const DoutPrefixProvider* dpp,
                               const rgw_pubsub_topic& topic,
                               optional_yield y) const {
  RGWObjVersionTracker objv_tracker;
  // 生成本次写入版本，没有在此读取同名对象的旧版本。
  objv_tracker.generate_new_write_ver(dpp->get_cct());
  // 非排他写允许更新已有主题，不能据此推断同名创建必然无操作。
  constexpr bool exclusive = false;
  // 交由驱动持久化主题并将写入结果原样返回。
  auto ret = driver->write_topic_v2(topic, exclusive, objv_tracker, y, dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write topic info: ret=" << ret
                      << dendl;
  }
  return ret;
}

// 根据站点特性选择单主题写入或租户整表更新。
int RGWPubSub::create_topic(const DoutPrefixProvider* dpp,
                            const std::string& name,
                            const rgw_pubsub_dest& dest, const std::string& arn,
                            const std::string& opaque_data,
                            const rgw_owner& owner,
                            const std::string& policy_text,
                            optional_yield y) const {
  // 站点已启用新版时仍需确认该租户的迁移状态。
  if (use_notification_v2) {
    // 旧表存在或状态不明都拒绝写入，返回服务暂不可用供稍后重试。
    if (const auto ret = driver->stat_topics_v1(tenant, y, dpp); ret != -ENOENT) {
      ldpp_dout(dpp, 1) << "WARNING: " << (ret == 0 ? "topic migration in process" : "cannot determine topic migration status. ret = " + std::to_string(ret))
        << ". please try again later" << dendl; 
      return -ERR_SERVICE_UNAVAILABLE;
    }
    // 构造独立主题对象，将所有者、端点、透传数据和策略一起保存。
    rgw_pubsub_topic new_topic;
    new_topic.owner = owner;
    new_topic.name = name;
    new_topic.dest = dest;
    new_topic.arn = arn;
    new_topic.opaque_data = opaque_data;
    new_topic.policy_text = policy_text;
    // 进入新版非排他写路径，返回驱动结果。
    return create_topic_v2(dpp, new_topic, y);
  }
  RGWObjVersionTracker objv_tracker;
  rgw_pubsub_topics topics;

  // 旧版读取整张表并记录版本，后续要保留其他主题。
  int ret = read_topics_v1(dpp, topics, &objv_tracker, y);
  // 仅表不存在时允许从空表创建，其他读错误直接返回。
  if (ret < 0 && ret != -ENOENT) {
    // its not an error if not topics exist, we create one
    ldpp_dout(dpp, 1) << "ERROR: failed to read topics info: ret=" << ret << dendl;
    return ret;
  }
 
  // 同名条目会被复用并重新填写所有主题配置。
  rgw_pubsub_topic& new_topic = topics.topics[name];
  new_topic.owner = owner;
  new_topic.name = name;
  new_topic.dest = dest;
  new_topic.arn = arn;
  new_topic.opaque_data = opaque_data;
  new_topic.policy_text = policy_text;

  // 用本次读取的版本提交更新后的租户主题表。
  ret = write_topics_v1(dpp, topics, &objv_tracker, y);
  // 包装层报告写入失败时结束，不自动重试整表修改。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to write topics info: ret=" << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 1) << "INFO: successfully created v1 topic" << dendl;

  return 0;
}

// 删除新版主题时先清理其持久队列，再删除主题元数据。
int RGWPubSub::remove_topic_v2(const DoutPrefixProvider* dpp,
                               const std::string& name,
                               optional_yield y) const {
  RGWObjVersionTracker objv_tracker;
  rgw_pubsub_topic topic;
  // 先读取目标配置取得队列名和分片数，此查询未填充下方删除用的版本跟踪器。
  int ret = get_topic(dpp, name, topic, y, nullptr);
  // 除不存在外的查询错误都阻止后续删除。
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  // 查询时主题已不存在就按成功结束。
  } else if (ret == -ENOENT) {
    // it's not an error if no topics exist, just a no-op
    ldpp_dout(dpp, 10) << "WARNING: topic name:" << name
                       << " does not exist, deletion is a no-op: ret=" << ret
                       << dendl;
    return 0;
  }

  const rgw_pubsub_dest& dest = topic.dest;
  // 只对有推送地址、启用持久化且队列名非空的目标清理队列。
  if (!dest.push_endpoint.empty() && dest.persistent &&
      !dest.persistent_queue.empty()) {

    // 逐个遍历零号原名及带编号后缀的其余分片。
    for(const auto& q: dest.get_shard_names()) {
      // 每次仅删除一个分片，之前完成的删除不会回滚。
      ret = driver->remove_persistent_topic(dpp, y, q);
      // 忽略已不存在的分片，其他失败保留主题元数据以便再次尝试。
      if (ret < 0 && ret != -ENOENT) {
        ldpp_dout(dpp, 1) << "ERROR: failed to remove shards for "
            "persistent topic: " << cpp_strerror(ret) << dendl;
        return ret;
      }
    }
    ldpp_dout(dpp, 20) << "Successfully removed " << dest.num_shards << " shards for topic: " + name << dendl;
  }

  // 队列清理通过后才删除主题对象，元数据失败不会重建队列。
  ret = driver->remove_topic_v2(name, tenant, objv_tracker, y, dpp);
  // 最终删除的负值直接返回，包括此阶段的 ENOENT。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to remove topic info: ret=" << ret
                      << dendl;
    return ret;
  }
  return 0;
}

// 对外主题删除入口，迁移中禁止改写新版主题。
int RGWPubSub::remove_topic(const DoutPrefixProvider *dpp, const std::string& name, optional_yield y) const
{
  // 启用新版后不再通过此入口修改旧表。
  if (use_notification_v2) {
    // 旧表仍在或探测失败时返回暂不可用，避免与迁移同时删除。
    if (const auto ret = driver->stat_topics_v1(tenant, y, dpp); ret != -ENOENT) {
      ldpp_dout(dpp, 1) << "WARNING: " << (ret == 0 ? "topic migration in process" : "cannot determine topic migration status. ret = " + std::to_string(ret))
        << ". please try again later" << dendl; 
      return -ERR_SERVICE_UNAVAILABLE;
    }
    // 确认旧表不存在后按新版队列及元数据顺序清理。
    return remove_topic_v2(dpp, name, y);
  }
  RGWObjVersionTracker objv_tracker;
  rgw_pubsub_topics topics;

  // 旧版先保留整表的读取版本，供删除指定主题后写回。
  int ret = read_topics_v1(dpp, topics, &objv_tracker, y);
  // 查询异常时无法确定队列归属，不继续删除。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 1) << "ERROR: failed to read topics info: ret=" << ret << dendl;
    return ret;
  // 整张租户表缺失时删除视为成功。
  } else if (ret == -ENOENT) {
      // its not an error if no topics exist, just a no-op
      ldpp_dout(dpp, 10) << "WARNING: failed to read topics info, deletion is a no-op: ret=" << ret << dendl;
      return 0;
  }

  // 表存在时再按名称查找目标。
  auto t = topics.topics.find(name);
  // 仅名称缺失会返回 ENOENT，与整表缺失的结果不同。
  if (t == topics.topics.end()) {
    return -ENOENT;
  }
  // 具备推送端点和队列名称的持久主题才需要清理分片。
  if (!t->second.dest.push_endpoint.empty() && t->second.dest.persistent &&
      !t->second.dest.persistent_queue.empty()) {
      // 依次遍历此目标保存的全部队列名。
      for(const auto& q: t->second.dest.get_shard_names()) {
        // 删除当前分片后才能继续下一个分片。
        ret = driver->remove_persistent_topic(dpp, y, q);
        // 允许重试时跳过已删分片，其他错误中止且不回滚先前删除。
        if (ret < 0 && ret != -ENOENT) {
          ldpp_dout(dpp, 1) << "ERROR: failed to remove shards for "
              "persistent topic: " << cpp_strerror(ret) << dendl;
          return ret;
        }
      }
      ldpp_dout(dpp, 20) << "Successfully removed " << t->second.dest.num_shards << " shards for topic: " + name << dendl;
  }
  // 队列清理完成后才从内存表移除主题。
  topics.topics.erase(t);

  // 以原版本写回剩余主题，失败时队列可能已被清理。
  ret = write_topics_v1(dpp, topics, &objv_tracker, y);
  // 将整表写入包装层返回的错误交给调用者。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to remove topics info: ret=" << ret << dendl;
    return ret;
  }
  return 0;
}
