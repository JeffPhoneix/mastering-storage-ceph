// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/versioned_variant.h"
#include "rgw_sal_fwd.h"
#include "rgw_zone.h"
#include "rgw_notify_event_type.h"
#include <boost/container/flat_map.hpp>
#include "rgw_s3_filter.h"
#include <ranges>

class XMLObj;

// 区分未传过滤器与显式传空规则，更新旧绑定时前者保留原过滤器。
using OptionalFilter = std::optional<rgw_s3_filter>;

struct rgw_pubsub_topic_filter;
/* S3 notification configuration
 * based on: https://docs.aws.amazon.com/AmazonS3/latest/API/RESTBucketPUTnotification.html
<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <TopicConfiguration>
    <Filter>
      <S3Key>
        <FilterRule>
          <Name>suffix</Name>
          <Value>jpg</Value>
        </FilterRule>
      </S3Key>
      <S3Metadata>
        <FilterRule>
          <Name></Name>
          <Value></Value>
        </FilterRule>
      </S3Metadata>
      <S3Tags>
        <FilterRule>
          <Name></Name>
          <Value></Value>
        </FilterRule>
      </S3Tags>
    </Filter>
    <Id>notification1</Id>
    <Topic>arn:aws:sns:<region>:<account>:<topic></Topic>
    <Event>s3:ObjectCreated:*</Event>
    <Event>s3:ObjectRemoved:*</Event>
  </TopicConfiguration>
</NotificationConfiguration>
*/
// 一条桶通知指定哪些对象事件发往哪个主题。
struct rgw_pubsub_s3_notification {
  // notification id
  // 桶内规则标识，投递时写入事件的配置标识。
  std::string id;
  // types of events
  // 任一订阅类型命中即可继续检查对象条件。
  rgw::notify::EventTypeList events;
  // topic ARN
  // 目标主题的完整资源名，与桶内通知标识分开保存。
  std::string topic_arn;
  // filter rules
  // 进一步限定对象键、元数据和标签。
  rgw_s3_filter filter;

  // 标识和主题必填，省略事件时补入创建和删除两组。
  bool decode_xml(XMLObj *obj);
  // 逐个输出事件节点，空过滤器省略。
  void dump_xml(Formatter *f) const;

  // 先构造空配置供 XML 解码填充。
  rgw_pubsub_s3_notification() = default;
  // construct from rgw_pubsub_topic_filter (used by get/list notifications)
  // 从桶绑定快照还原查询响应字段。
  explicit rgw_pubsub_s3_notification(const rgw_pubsub_topic_filter& topic_filter);
};

// return true if the key matches the prefix/suffix/regex rules of the key filter
// 非空前缀、后缀和正则条件都须满足，正则匹配整个键。
bool match(const rgw_s3_key_filter& filter, const std::string& key);

// return true if the key matches the metadata rules of the metadata filter
// 对象元数据须包含过滤器的全部键值对，允许额外字段。
bool match(const rgw_s3_key_value_filter& filter, const KeyValueMap& kv);

// return true if the key matches the tag rules of the tag filter
// 每条标签规则都须在同名标签候选值中找到匹配。
bool match(const rgw_s3_key_value_filter& filter, const KeyMultiValueMap& kv);

// return true if the event type matches (equal or contained in) one of the events in the list
// 空列表放行，否则须与至少一个订阅掩码相交。
bool match(const rgw::notify::EventTypeList& events, rgw::notify::EventType event);

// 单个桶的 S3 通知配置文档。
struct rgw_pubsub_s3_notifications {
  // 按文档顺序保存各主题规则。
  std::list<rgw_pubsub_s3_notification> list;
  // 收集根节点下的全部主题配置。
  bool decode_xml(XMLObj *obj);
  // 将规则封装到同一通知配置根节点。
  void dump_xml(Formatter *f) const;
};

/* S3 event records structure
 * based on: https://docs.aws.amazon.com/AmazonS3/latest/dev/notification-content-structure.html
{  
"Records":[  
  {
    "eventVersion":""
    "eventSource":"",
    "awsRegion":"",
    "eventTime":"",
    "eventName":"",
    "userIdentity":{  
      "principalId":""
    },
    "requestParameters":{
      "sourceIPAddress":""
    },
    "responseElements":{
      "x-amz-request-id":"",
      "x-amz-id-2":""
    },
    "s3":{
      "s3SchemaVersion":"1.0",
      "configurationId":"",
      "bucket":{
        "name":"",
        "ownerIdentity":{
          "principalId":""
        },
        "arn":""
        "id": ""
      },
      "object":{
        "key":"",
        "size": ,
        "eTag":"",
        "versionId":"",
        "sequencer": "",
        "metadata": ""
        "tags": ""
      }
    },
    "eventId":"",
  }
]
}*/

// 投递给订阅端的事件正文，持久队列也会编码这份记录。
struct rgw_pubsub_s3_event {
  // 批量 JSON 外层的数组字段名。
  constexpr static const char* const json_type_plural = "Records";
  // 通知协议版本与二进制编码版本独立演进。
  std::string eventVersion = "2.2";
  // aws:s3
  // 默认来源标识指明事件来自 Ceph 的 S3 接口。
  std::string eventSource = "ceph:s3";
  // zonegroup
  // 区域组的 API 名称，也用于桶资源名的区域字段。
  std::string awsRegion;
  // time of the request
  // 发布时传入的事件时间，与队列条目创建时间分开。
  ceph::real_time eventTime;
  // type of the event
  // 去掉 s3 前缀的动作名。
  std::string eventName;
  // user that sent the request
  // 触发变更的主体，可与桶所有者不同。
  std::string userIdentity;
  // IP address of source of the request (empty for non-request events)
  // 取自预留上下文，后台事件可能没有客户端地址。
  std::string sourceIPAddress;
  // request ID (not implemented)
  // 当前构造路径从预留上下文复制原请求标识。
  std::string x_amz_request_id;
  // radosgw that received the request
  // 处理变更的网关主机标识。
  std::string x_amz_id_2;
  // 内嵌 S3 数据的结构版本。
  std::string s3SchemaVersion = "1.0";
  // ID received in the notification request
  // 记录此次匹配到的桶通知规则。
  std::string configurationId;
  // bucket name
  // 发生变更的桶名称。
  std::string bucket_name;
  // bucket owner
  // 桶所有者的字符串表示。
  std::string bucket_ownerIdentity;
  // bucket ARN
  // 桶资源名包含发布区域组信息。
  std::string bucket_arn;
  // object key
  // 优先使用预留时指定的名称，否则从对象句柄读取。
  std::string object_key;
  // object size
  // 发布者提供的对象字节大小。
  uint64_t object_size = 0;
  // object etag
  // 对象 ETag 也参与生成事件标识。
  std::string object_etag;
  // object version id bucket is versioned
  // 区分同一对象键下发生变更的版本。
  std::string object_versionId;
  // hexadecimal value used to determine event order for specific key
  // 由当前时间戳字节转成十六进制，不充当队列游标。
  std::string object_sequencer;
  // this is an rgw extension (not S3 standard)
  // used to store a globally unique identifier of the event
  // that could be used for acking or any other identification of the event
  // 由时间和 ETag 生成，与订阅规则标识分开使用。
  std::string id;
  // this is an rgw extension holding the internal bucket id
  // 内部实例标识用于区分同名桶。
  std::string bucket_id;
  // meta data
  // 随事件传出的对象元数据键值表。
  KeyValueMap x_meta_map;
  // tags
  // 多值表保留同名标签的候选值。
  KeyMultiValueMap tags;
  // opaque data received from the topic
  // could be used to identify the gateway
  // 命中主题提供的透传内容。
  std::string opaque_data;

  // 持久化时先写公共字段，再依次追加扩展数据。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 1, bl);
    encode(eventVersion, bl);
    encode(eventSource, bl);
    encode(awsRegion, bl);
    encode(eventTime, bl);
    encode(eventName, bl);
    // 触发者、来源地址和响应标识组成原请求上下文。
    encode(userIdentity, bl);
    encode(sourceIPAddress, bl);
    encode(x_amz_request_id, bl);
    encode(x_amz_id_2, bl);
    // 在对象信息之前保存规则标识与桶归属。
    encode(s3SchemaVersion, bl);
    encode(configurationId, bl);
    encode(bucket_name, bl);
    encode(bucket_ownerIdentity, bl);
    encode(bucket_arn, bl);
    // 同时保存对象版本和事件顺序标识。
    encode(object_key, bl);
    encode(object_size, bl);
    encode(object_etag, bl);
    encode(object_versionId, bl);
    encode(object_sequencer, bl);
    // 版本一公共字段截至事件标识。
    encode(id, bl);
    encode(bucket_id, bl);
    encode(x_meta_map, bl);
    encode(tags, bl);
    encode(opaque_data, bl);
    ENCODE_FINISH(bl);
  }

  // 按队列内事件的编码版本恢复正文。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(4, bl);
    decode(eventVersion, bl);
    decode(eventSource, bl);
    decode(awsRegion, bl);
    decode(eventTime, bl);
    decode(eventName, bl);
    decode(userIdentity, bl);
    decode(sourceIPAddress, bl);
    decode(x_amz_request_id, bl);
    decode(x_amz_id_2, bl);
    decode(s3SchemaVersion, bl);
    decode(configurationId, bl);
    decode(bucket_name, bl);
    decode(bucket_ownerIdentity, bl);
    decode(bucket_arn, bl);
    decode(object_key, bl);
    decode(object_size, bl);
    decode(object_etag, bl);
    decode(object_versionId, bl);
    decode(object_sequencer, bl);
    decode(id, bl);
    // 版本二起增加桶实例与元数据。
    if (struct_v >= 2) {
      decode(bucket_id, bl);
      decode(x_meta_map, bl);
    }
    // 版本三才保存对象标签。
    if (struct_v >= 3) {
      decode(tags, bl);
    }
    // 版本四补充主题透传内容。
    if (struct_v >= 4) {
      decode(opaque_data, bl);
    }
    DECODE_FINISH(bl);
  }

  // 按 S3 通知协议组织事件正文。
  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_pubsub_s3_event)

// setting a unique ID for an event based on object hash and timestamp
// 将秒、微秒和对象摘要拼成事件标识。
void set_event_id(std::string& id, const std::string& hash, const utime_t& ts);

// 按从零开始的序号惰性生成队列分片名。
using ShardNamesView = std::ranges::transform_view<std::ranges::iota_view<uint64_t, uint64_t>, std::function<std::string(uint64_t)>>; 

namespace rgw::notify {
  // Denotes that the topic has not overridden the global configurations for (time_to_live / max_retries / retry_sleep_duration)
  // defaults: (rgw_topic_persistency_time_to_live / rgw_topic_persistency_max_retries / rgw_topic_persistency_sleep_duration)
  // 最大无符号三十二位值表示继承全局配置，显式零另有含义。
  constexpr uint32_t DEFAULT_GLOBAL_VALUE = UINT32_MAX;
  // Used in case the topic is using the default global value for dumping in a formatter
  // 以 None 对外表示继承，解码时转换回数值哨兵。
  constexpr static const std::string_view DEFAULT_CONFIG{"None"};
} // namespace rgw::notify

// 主题投递目标决定直接推送还是先提交持久队列。
struct rgw_pubsub_dest {
  // 创建推送端点所需的地址。
  std::string push_endpoint;
  // 端点参数以字符串保存，建连时再解析。
  std::string push_endpoint_args;
  // 目标主题名，自动生成的绑定可据此加载原主题。
  std::string arn_topic;
  // 标记配置中保存了敏感凭据，供读取接口判断。
  bool stored_secret = false;
  // 为真时先预留队列空间，否则直接向端点发送。
  bool persistent = false;
  // rados object name of the persistent queue in the 'notif' pool
  // 持久队列基础对象名，零号分片直接使用此名。
  std::string persistent_queue;
  // 条目有效期按秒计，最终配置为零时不按年龄淘汰。
  uint32_t time_to_live = rgw::notify::DEFAULT_GLOBAL_VALUE;
  // 最大重试次数，最终配置为零时不按次数淘汰。
  uint32_t max_retries = rgw::notify::DEFAULT_GLOBAL_VALUE;
  // 相邻投递尝试之间等待的秒数。
  uint32_t retry_sleep_duration = rgw::notify::DEFAULT_GLOBAL_VALUE;
  // naming convention of sharded queues in the 'notif' pool -> persistent_queue, persistent_queue.1, persistent_queue.(num_shards -1)...
  // 队列分片总数，旧主题默认继续使用单分片。
  uint64_t num_shards = 1; // Default to 1 shard for backward compatibility with pre-sharding persistent topics.

  
  // 写入版本八的目标配置，旧字段仍须占位。
  void encode(bufferlist& bl) const {
    ENCODE_START(8, 1, bl);
    // 两个历史字符串写为空值，让后面的端点字段保持对齐。
    encode("", bl);
    encode("", bl);
    encode(push_endpoint, bl);
    encode(push_endpoint_args, bl);
    encode(arn_topic, bl);
    encode(stored_secret, bl);
    encode(persistent, bl);
    // 三项投递参数之后依次追加队列名和分片数。
    encode(time_to_live, bl);
    encode(max_retries, bl);
    encode(retry_sleep_duration, bl);
    encode(persistent_queue, bl);
    encode(num_shards, bl);
    ENCODE_FINISH(bl);
  }

  // 读取不同版本的目标配置，兼容没有租户前缀的旧队列。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(8, bl);
    std::string dummy;
    // 先消费两个废弃字符串，再取实际推送地址。
    decode(dummy, bl);
    decode(dummy, bl);
    decode(push_endpoint, bl);
    // 版本二开始附带端点参数。
    if (struct_v >= 2) {
      decode(push_endpoint_args, bl);
    }
    // 版本三引入目标主题名称。
    if (struct_v >= 3) {
      decode(arn_topic, bl);
    }
    // 版本四保存是否包含凭据的标志。
    if (struct_v >= 4) {
      decode(stored_secret, bl);
    }
    // 版本五开始区分直接推送和持久投递。
    if (struct_v >= 5) {
      decode(persistent, bl);
    }
    // 版本六引入有效期、次数上限和间隔。
    if (struct_v >= 6) {
      decode(time_to_live, bl);
      decode(max_retries, bl);
      decode(retry_sleep_duration, bl);
    }
    // 版本七起直接使用存储的队列名。
    if (struct_v >= 7) {
      decode(persistent_queue, bl);
    } 
    // 旧持久主题沿用原主题名寻址，避免改名后找不到积压事件。
    else if (persistent) {
      // persistent topics created before v7 did not support tenant namespacing.
      // continue to use 'arn_topic' alone as the queue's rados object name
      persistent_queue = arn_topic;
    }
    // 版本八才存分片数，新建实例读取旧记录时保留单分片初值。
    if (struct_v >= 8) {
      // for struct_v < 8, num_shards defaults to 1 (single shard for pre-sharding persistent topics)
      decode(num_shards, bl);
    }

    DECODE_FINISH(bl);
  }

  // 输出包含队列名和分片数的目标 JSON。
  void dump(Formatter *f) const;
  // 输出主题 XML 中的端点配置。
  void dump_xml(Formatter *f) const;
  // 生成可嵌入主题属性值的 JSON 文本。
  std::string to_json_str() const;
  // 解析投递设置并识别继承标志。
  void decode_json(JSONObj* obj);

  // get the names of the shards in the persistent queue
  // 首个队列名无编号，后续追加点号和序号。
  ShardNamesView get_shard_names() const; 
};
WRITE_CLASS_ENCODER(rgw_pubsub_dest)

// 主题元数据关联所有者、投递目标和访问策略。
struct rgw_pubsub_topic {
  // 用户取租户，账户取账户标识，决定主题命名空间。
  rgw_owner owner;
  // 命名空间内的主题名称，自动生成的副本可有不同名称。
  std::string name;
  // 目标端点和持久化策略快照。
  rgw_pubsub_dest dest;
  // S3 通知引用的完整主题资源名。
  std::string arn;
  // 发布时复制到事件正文的自定义字符串。
  std::string opaque_data;
  // 主题访问策略文本。
  std::string policy_text;

  // 按版本四保存主题，所有者使用兼容旧用户类型的变体编码。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 1, bl);
    // converted from rgw_user to rgw_owner
    ceph::converted_variant::encode(owner, bl);
    encode(name, bl);
    encode(dest, bl);
    encode(arn, bl);
    encode(opaque_data, bl);
    encode(policy_text, bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复所有者和名称，再读取版本扩展。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(4, bl);
    // converted from rgw_user to rgw_owner
    ceph::converted_variant::decode(owner, bl);
    decode(name, bl);
    // 版本二开始保存投递目标和完整资源名。
    if (struct_v >= 2) {
      decode(dest, bl);
      decode(arn, bl);
    }
    // 版本三增加透传内容。
    if (struct_v >= 3) {
      decode(opaque_data, bl);
    }
    // 版本四增加主题访问策略。
    if (struct_v >= 4) {
      decode(policy_text, bl);
    }
    DECODE_FINISH(bl);
  }

  // 生成带投递目标与策略的主题 JSON。
  void dump(Formatter *f) const;
  // 按主题节点形式编码 XML 响应。
  void dump_xml(Formatter *f) const;
  // 展开为键值属性，端点以 JSON 文本嵌入。
  void dump_xml_as_attributes(Formatter *f) const;
  // 从主题 JSON 中恢复配置。
  void decode_json(JSONObj* obj);
};
WRITE_CLASS_ENCODER(rgw_pubsub_topic)

// this struct deprecated and remain only for backward compatibility
// 旧版集合将主题及其订阅名包装在一起。
struct rgw_pubsub_topic_subs {
  // 升级旧集合时只提取此主题主体。
  rgw_pubsub_topic topic;
  // 旧订阅名仍须解码以推进读取位置。
  std::set<std::string> subs;

  // 保留旧格式的主题和订阅集合顺序。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(topic, bl);
    encode(subs, bl);
    ENCODE_FINISH(bl);
  }

  // 读完主题后还要消费旧订阅名集合。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(topic, bl);
    decode(subs, bl);
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_pubsub_topic_subs)

// 桶内的一条主题绑定，先按事件类型再按对象条件筛选。
struct rgw_pubsub_topic_filter {
  // 保存绑定时的主题快照，发布预留阶段还会尝试重载主题。
  rgw_pubsub_topic topic;
  // 与候选事件逐个按位匹配的订阅集合。
  rgw::notify::EventTypeList events;
  // 按 S3 通知标识查找绑定并填充投递记录。
  std::string s3_id;
  // 对象键、元数据和标签须满足这里配置的规则。
  rgw_s3_filter s3_filter;

  // 持久化绑定时用协议字符串表示事件，避免直接写入枚举位值。
  void encode(bufferlist& bl) const {
    ENCODE_START(3, 1, bl);
    // 绑定内嵌主题快照，发布时若主题查询返回不存在会跳过该候选项。
    encode(topic, bl);
    // events are stored as a vector of std::strings
    std::vector<std::string> tmp_events;
    // 逐个转为带前缀的配置名后按原顺序编码。
    std::transform(events.begin(), events.end(), std::back_inserter(tmp_events), rgw::notify::to_string);
    encode(tmp_events, bl);
    encode(s3_id, bl);
    encode(s3_filter, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复绑定和事件掩码，旧记录可能缺少通知标识或对象过滤器。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(topic, bl);
    // events are stored as a vector of std::strings
    // 清掉旧事件，防止后面的追加操作混入上次解码结果。
    events.clear();
    std::vector<std::string> tmp_events;
    decode(tmp_events, bl);
    // 名称无法识别时保留未知枚举，此处没有 REST 的拒绝步骤。
    std::transform(tmp_events.begin(), tmp_events.end(), std::back_inserter(events), rgw::notify::from_string);
    // 版本二才有 S3 通知标识。
    if (struct_v >= 2) {
      decode(s3_id, bl);
    }
    // 版本三开始保存对象过滤条件。
    if (struct_v >= 3) {
      decode(s3_filter, bl);
    }
    DECODE_FINISH(bl);
  }

  // 输出规则引用的主题资源名及筛选条件。
  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_pubsub_topic_filter)

// 一个桶当前关联的通知规则表。
struct rgw_pubsub_bucket_topics {
  // 旧版按主题名寻址，新版按通知标识和主题名组成的键寻址。
  std::map<std::string, rgw_pubsub_topic_filter> topics;

  // 将整张规则表封装为一份可保存的桶通知数据。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(topics, bl);
    ENCODE_FINISH(bl);
  }

  // 从同一缓冲区恢复各绑定及其内嵌主题配置。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(topics, bl);
    DECODE_FINISH(bl);
  }

  // 按通知集合输出桶的各条绑定。
  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_pubsub_bucket_topics)

// 租户主题集合，旧版整体存储，新版也用它承接列表结果。
struct rgw_pubsub_topics {
  // 由主题名索引配置，不包含桶内过滤条件。
  std::map<std::string, rgw_pubsub_topic> topics;

  // 版本二直接编码主题表，不再写旧订阅集合。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 2, bl);
    encode(topics, bl);
    ENCODE_FINISH(bl);
  }

  // 读取主题表时兼容旧版嵌套的订阅包装。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    // 版本二及以后可直接还原当前映射类型。
    if (struct_v >= 2) {
      decode(topics, bl);
    } else {
      // 旧格式先完整读取包装对象，以免丢失后续条目的边界。
      std::map<std::string, rgw_pubsub_topic_subs> v1topics;
      decode(v1topics, bl);
      // 逐条保留名称和主题，舍弃废弃的订阅名集合。
      std::transform(v1topics.begin(), v1topics.end(), std::inserter(topics, topics.end()),
          [](const auto& entry) {
            return std::pair<std::string, rgw_pubsub_topic>(entry.first, entry.second.topic); 
          });
    }
    DECODE_FINISH(bl);
  }

  // JSON 列表只展示名称与目标主题名一致的条目。
  void dump(Formatter *f) const;
  // XML 列表逐项输出集合中的主题。
  void dump_xml(Formatter *f) const;
};
WRITE_CLASS_ENCODER(rgw_pubsub_topics)

// 在指定租户或账户下管理主题及旧版桶通知。
class RGWPubSub
{
  friend class Bucket;

  // 借用存储驱动，实例存活期间指向固定。
  rgw::sal::Driver* const driver;
  // 保存本次查询和写入使用的命名空间。
  const std::string tenant;
  // 按全部区域组能力初始化，实际写入还要检查迁移状态。
  bool use_notification_v2 = false;

  // 旧版整表读取可回传版本，表缺失也向上传递。
  int read_topics_v1(const DoutPrefixProvider *dpp, rgw_pubsub_topics& result,
                     RGWObjVersionTracker* objv_tracker, optional_yield y) const;
  // 带原版本写回整表，包装层忽略 ENOENT。
  int write_topics_v1(const DoutPrefixProvider *dpp, const rgw_pubsub_topics& topics,
                      RGWObjVersionTracker* objv_tracker, optional_yield y) const;

  // remove a topic according to its name
  // if the topic does not exists it is a no-op (considered success)
  // return 0 on success, error code otherwise
  // 查询已缺失视为成功，否则先清队列再删主题对象。
  int remove_topic_v2(const DoutPrefixProvider* dpp,
                      const std::string& name,
                      optional_yield y) const;
  // create a topic with a name only
  // if the topic already exists it is a no-op (considered success)
  // return 0 on success, error code otherwise
  // 为新版主题生成写版本并以非排他方式提交。
  int create_topic_v2(const DoutPrefixProvider* dpp,
                      const rgw_pubsub_topic& topic,
                      optional_yield y) const;

  // 从账户索引按游标取一页名称，再尽力加载详情。
  int list_account_topics(const DoutPrefixProvider* dpp,
                          const std::string& start_marker, int max_items,
                          rgw_pubsub_topics& result, std::string& next_marker,
                          optional_yield y) const;

public:
  // 从站点配置确定是否具备新版通知能力。
  RGWPubSub(rgw::sal::Driver* _driver,
            const std::string& _tenant,
            const rgw::SiteConfig& site);

  // 旧版桶通知操作借用外层主题服务和指定桶句柄。
  class Bucket {
    friend class RGWPubSub;
    // 通过外层服务读取或删除租户主题。
    const RGWPubSub& ps;
    // 绑定表读写均针对这个桶，调用方负责维持其生命周期。
    rgw::sal::Bucket* const bucket;

    // read the list of topics associated with a bucket and populate into result
    // use version tacker to enforce atomicity between read/write
    // return 0 on success or if no topic was associated with the bucket, error code otherwise
    // 读取桶规则并按需跟踪版本，缺失对象视为空配置。
    int read_topics(const DoutPrefixProvider *dpp, rgw_pubsub_bucket_topics& result, 
        RGWObjVersionTracker* objv_tracker, optional_yield y) const;
    // set the list of topics associated with a bucket
    // use version tacker to enforce atomicity between read/write
    // return 0 on success, error code otherwise
    // 通过迁移检查后再带版本提交整张绑定表。
    int write_topics(const DoutPrefixProvider *dpp, const rgw_pubsub_bucket_topics& topics,
		     RGWObjVersionTracker* objv_tracker, optional_yield y) const;
    // 布尔值为真时按通知标识反查主题，否则直接使用主题名。
    int remove_notification_inner(const DoutPrefixProvider *dpp, const std::string& notification_id,
                                  bool notif_id_or_topic, optional_yield y) const;
  public:
    // 仅保存两个借用引用，不复制桶或服务。
    Bucket(const RGWPubSub& _ps, rgw::sal::Bucket* _bucket) : 
      ps(_ps), bucket(_bucket)
    {}

    // get the list of topics associated with a bucket and populate into result
    // return 0 on success or if no topic was associated with the bucket, error code otherwise
    // 纯查询不取写入所需的版本信息。
    int get_topics(const DoutPrefixProvider *dpp, rgw_pubsub_bucket_topics& result, optional_yield y) const {
      return read_topics(dpp, result, nullptr, y);
    }
    // adds a topic + filter (event list, and possibly name metadata or tags filters) to a bucket
    // assigning a notification name is optional (needed for S3 compatible notifications)
    // if the topic already exist on the bucket, the filter event list may be updated
    // for S3 compliant notifications the version with: s3_filter and notif_name should be used
    // return -ENOENT if the topic does not exists
    // return 0 on success, error code otherwise
    // 按主题名新增或更新绑定，未传过滤器时保留已有规则。
    int create_notification(const DoutPrefixProvider *dpp, const std::string& topic_name,
        const rgw::notify::EventTypeList& events, OptionalFilter s3_filter, const std::string& notif_name, optional_yield y) const;
    // remove a topic and filter from bucket
    // if the topic does not exists on the bucket it is a no-op (considered success)
    // return -ENOENT if the notification-id/topic does not exists
    // return 0 on success, error code otherwise
    // 按标识查不到规则时旧版返回 ENOENT。
    int remove_notification_by_id(const DoutPrefixProvider *dpp, const std::string& notif_id, optional_yield y) const;
    // 按主题名删除时缺少该键视为成功。
    int remove_notification(const DoutPrefixProvider *dpp, const std::string& topic_name, optional_yield y) const;
    // remove all notifications (and autogenerated topics) associated with the bucket
    // return 0 on success or if no topic was associated with the bucket, error code otherwise
    // 尝试逐个清理关联主题后删除整个桶通知对象。
    int remove_notifications(const DoutPrefixProvider *dpp, optional_yield y) const;
  };

  // get a paginated list of topics
  // return 0 on success, error code otherwise
  // 按底层扫描游标分页，结果为空仍应检查下一页标识。
  int get_topics_v2(const DoutPrefixProvider* dpp,
                    const std::string& start_marker, int max_items,
                    rgw_pubsub_topics& result, std::string& next_marker,
                    optional_yield y) const;

  // return 0 on success, error code otherwise
  // 一次读取旧版租户主题集合，不使用分页游标。
  int get_topics_v1(const DoutPrefixProvider* dpp,
                 rgw_pubsub_topics& result,
                 optional_yield y) const;

  // get a topic with by its name and populate it into "result"
  // return -ENOENT if the topic does not exists
  // return 0 on success, error code otherwise.
  // if |subscribed_buckets| valid, then for notification_v2 read the bucket
  // topic mapping object.
  // 迁移期间回读旧表，新版按需查询订阅桶，反查失败也会返回错误。
  int get_topic(const DoutPrefixProvider* dpp,
                const std::string& name,
                rgw_pubsub_topic& result,
                optional_yield y,
                std::set<std::string>* subscribed_buckets) const;
  // create a topic with a name only
  // if the topic already exists it is a no-op (considered success)
  // return 0 on success, error code otherwise
  // 提交完整配置，同名条目可能更新，迁移未完成时返回暂不可用。
  int create_topic(const DoutPrefixProvider* dpp, const std::string& name,
                   const rgw_pubsub_dest& dest, const std::string& arn,
                   const std::string& opaque_data, const rgw_owner& owner,
                   const std::string& policy_text, optional_yield y) const;
  // remove a topic according to its name
  // if the topic does not exists it is a no-op (considered success)
  // return 0 on success, error code otherwise
  // 删除持久主题前逐片清队列，旧表存在但无此名称时返回 ENOENT。
  int remove_topic(const DoutPrefixProvider *dpp, const std::string& name, optional_yield y) const;
};

namespace rgw::notify {
  // 持久队列内的一项投递任务，包含事件正文和投递配置快照。
  struct event_entry_t {
    // 真正发送给订阅端的事件内容。
    rgw_pubsub_s3_event event;
    // 预留时选定的推送地址。
    std::string push_endpoint;
    // 创建投递端点时所需的参数文本。
    std::string push_endpoint_args;
    // 标识该投递目标使用的主题。
    std::string arn_topic;
    // 按粗粒度墙钟记录入队构造时刻，零值标识需迁移的旧条目。
    ceph::coarse_real_time creation_time;
    // 保存入队时的有效秒数，消费时还会套用加载到的主题设置。
    uint32_t time_to_live = DEFAULT_GLOBAL_VALUE;
    // 保存重试上限，实际已尝试次数由消费端另行跟踪。
    uint32_t max_retries = DEFAULT_GLOBAL_VALUE;
    // 入队时记录的重试等待秒数。
    uint32_t retry_sleep_duration = DEFAULT_GLOBAL_VALUE;
    
    // 以版本三保存可供后台重新投递的事件和目标参数。
    void encode(bufferlist& bl) const {
      ENCODE_START(3, 1, bl);
      // 先保存可投递的正文，再保存后台恢复端点所需的信息。
      encode(event, bl);
      encode(push_endpoint, bl);
      encode(push_endpoint_args, bl);
      encode(arn_topic, bl);
      // 创建时间与三项重试策略跟在目标信息之后。
      encode(creation_time, bl);
      encode(time_to_live, bl);
      encode(max_retries, bl);
      encode(retry_sleep_duration, bl);
      ENCODE_FINISH(bl);
    }

    // 解码队列条目，兼容缺少创建时间和重试策略的历史数据。
    void decode(bufferlist::const_iterator& bl) {
      DECODE_START(3, bl);
      // 从队列记录恢复原正文，重新尝试时无需再次读取源对象。
      decode(event, bl);
      decode(push_endpoint, bl);
      decode(push_endpoint_args, bl);
      decode(arn_topic, bl);
      // 版本二开始可按记录的创建时间判断过期。
      if (struct_v > 1) {
        decode(creation_time, bl);
      } else {
        // 版本一缺时间时用零值提示消费端走迁移分支。
        creation_time = ceph::coarse_real_clock::zero();
      }
      // 版本三才读取独立的有效期、最大重试次数与间隔。
      if (struct_v > 2) {
        decode(time_to_live, bl);
        decode(max_retries, bl);
        decode(retry_sleep_duration, bl);
      }
      DECODE_FINISH(bl);
    }

    void dump(Formatter *f) const;
  };
  WRITE_CLASS_ENCODER(event_entry_t)
}

// 用通知标识、下划线和主题名组合桶内绑定键。
std::string topic_to_unique(const std::string& topic,
                            const std::string& notification);

// 按保存的通知标识返回第一条匹配规则的副本。
std::optional<rgw_pubsub_topic_filter> find_unique_topic(
    const rgw_pubsub_bucket_topics& bucket_topics,
    const std::string& notif_name);

// Delete the bucket notification if |notification_id| is passed, else delete
// all the bucket notifications for the given |bucket| and update the topic
// bucket mapping.
// 空标识清空桶通知，非空只删指定项，映射错误不覆盖属性保存结果。
int remove_notification_v2(const DoutPrefixProvider* dpp,
                           rgw::sal::Driver* driver,
                           rgw::sal::Bucket* bucket,
                           const std::string& notification_id,
                           optional_yield y);

// 从已加载的桶属性解析规则，属性缺失时不改输出对象。
int get_bucket_notifications(const DoutPrefixProvider* dpp,
                             rgw::sal::Bucket* bucket,
                             rgw_pubsub_bucket_topics& bucket_topics);

// format and parse topic metadata keys as tenant:name
// 拼出带命名空间分隔符的主题元数据键。
std::string get_topic_metadata_key(std::string_view tenant,
                                   std::string_view topic_name);
// 由主题所有者推导租户名或账户标识后组键。
std::string get_topic_metadata_key(const rgw_pubsub_topic& topic);
// 按首个冒号拆分租户，再从名称去掉最后一个点起的后缀。
void parse_topic_metadata_key(const std::string& key,
                              std::string& tenant_name,
                              std::string& topic_name);
