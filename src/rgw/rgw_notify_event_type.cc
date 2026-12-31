// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_notify_event_type.h"
#include "include/str_list.h"

namespace rgw::notify {

  // 将事件值映射为订阅配置使用的完整名称。
  std::string to_string(EventType t) {
    // 按具体数值选取名称，不使用下方按位相交的比较运算。
    switch (t) {
    // 创建类通配项保留星号，具体写入方式分别输出。
    case ObjectCreated:
      return "s3:ObjectCreated:*";
    case ObjectCreatedPut:
      return "s3:ObjectCreated:Put";
    case ObjectCreatedPost:
      return "s3:ObjectCreated:Post";
    case ObjectCreatedCopy:
      return "s3:ObjectCreated:Copy";
    case ObjectCreatedCompleteMultipartUpload:
      return "s3:ObjectCreated:CompleteMultipartUpload";
    // 删除对象和创建删除标记有独立配置名。
    case ObjectRemoved:
      return "s3:ObjectRemoved:*";
    case ObjectRemovedDelete:
      return "s3:ObjectRemoved:Delete";
    case ObjectRemovedDeleteMarkerCreated:
      return "s3:ObjectRemoved:DeleteMarkerCreated";
    // 生命周期总类、过期子类与转换子类各有通配名称。
    case ObjectLifecycle:
      return "s3:ObjectLifecycle:*";
    case ObjectExpiration:
      return "s3:ObjectLifecycle:Expiration:*";
    case ObjectExpirationCurrent:
      return "s3:ObjectLifecycle:Expiration:Current";
    // 两个非当前版本别名在输出时统一为 NonCurrent。
    case ObjectExpirationNoncurrent:
      return "s3:ObjectLifecycle:Expiration:NonCurrent";
    case ObjectExpirationDeleteMarker:
      return "s3:ObjectLifecycle:Expiration:DeleteMarker";
    // 此处输出短名 AbortMPU，反向解析仅接受长名 AbortMultipartUpload。
    case ObjectExpirationAbortMPU:
      return "s3:ObjectLifecycle:Expiration:AbortMPU";
    // 转换子组也将历史版本统一写成 NonCurrent。
    case ObjectTransition:
      return "s3:ObjectLifecycle:Transition:*";
    case ObjectTransitionCurrent:
      return "s3:ObjectLifecycle:Transition:Current";
    case ObjectTransitionNoncurrent:
      return "s3:ObjectLifecycle:Transition:NonCurrent";
    // 同步扩展使用 ObjectSynced 前缀，与复制组分开编码。
    case ObjectSynced:
      return "s3:ObjectSynced:*";
    case ObjectSyncedCreate:
      return "s3:ObjectSynced:Create";
    case ObjectSyncedDelete:
      return "s3:ObjectSynced:Delete";
    case ObjectSyncedDeletionMarkerCreated:
      return "s3:ObjectSynced:DeletionMarkerCreated";
    // 独立的生命周期过期组区分直接删除和创建删除标记。
    case LifecycleExpiration:
      return "s3:LifecycleExpiration:*";
    case LifecycleExpirationDelete:
      return "s3:LifecycleExpiration:Delete";
    case LifecycleExpirationDeleteMarkerCreated:
      return "s3:LifecycleExpiration:DeleteMarkerCreated";
    // 独立转换事件不追加冒号和星号。
    case LifecycleTransition:
      return "s3:LifecycleTransition";
    // 复制事件沿用 Replication 名称，即使和同步扩展来自同一操作。
    case Replication:
      return "s3:Replication:*";
    case ReplicationCreate:
      return "s3:Replication:Create";
    case ReplicationDelete:
      return "s3:Replication:Delete";
    case ReplicationDeletionMarkerCreated:
      return "s3:Replication:DeletionMarkerCreated";
    // 恢复的发起和到期分别映射到 Post 与 Delete。
    case ObjectRestore:
      return "s3:ObjectRestore:*";
    case ObjectRestoreInitiated:
      return "s3:ObjectRestore:Post";
    case ObjectRestoreCompleted:
      return "s3:ObjectRestore:Completed";
    case ObjectRestoreExpired:
      return "s3:ObjectRestore:Delete";
    case UnknownEvent:
        return "s3:UnknownEvent";
    }
    // 未列出的枚举值同样回退到未知名称。
    return "s3:UnknownEvent";
  }

  // 生成投递正文的事件名，去掉配置名称开头的三个字符。
  std::string to_event_string(EventType t) {
    return to_string(t).substr(3);
  }

  // 按完整字符串识别订阅，只有显式列出的拼写才会命中。
  EventType from_string(const std::string& s) {
    // 创建通配项返回组掩码，单项名称只设置对应位。
    if (s == "s3:ObjectCreated:*")
        return ObjectCreated;
    if (s == "s3:ObjectCreated:Put")
        return ObjectCreatedPut;
    if (s == "s3:ObjectCreated:Post")
        return ObjectCreatedPost;
    if (s == "s3:ObjectCreated:Copy")
        return ObjectCreatedCopy;
    if (s == "s3:ObjectCreated:CompleteMultipartUpload")
        return ObjectCreatedCompleteMultipartUpload;
    // 删除通配项也能命中删除标记创建。
    if (s == "s3:ObjectRemoved:*")
        return ObjectRemoved;
    if (s == "s3:ObjectRemoved:Delete")
        return ObjectRemovedDelete;
    if (s == "s3:ObjectRemoved:DeleteMarkerCreated")
        return ObjectRemovedDeleteMarkerCreated;
    // 总类掩码包含过期和转换两个子组。
    if (s == "s3:ObjectLifecycle:*")
        return ObjectLifecycle;
    if (s == "s3:ObjectLifecycle:Expiration:*")
        return ObjectExpiration;
    if (s == "s3:ObjectLifecycle:Expiration:Current")
        return ObjectExpirationCurrent;
    // 非当前版本过期兼容两种大小写，均映射到同一位。
    if (s == "s3:ObjectLifecycle:Expiration:NonCurrent")
        return ObjectExpirationNonCurrent;
    if (s == "s3:ObjectLifecycle:Expiration:Noncurrent")
        return ObjectExpirationNonCurrent;
    if (s == "s3:ObjectLifecycle:Expiration:DeleteMarker")
        return ObjectExpirationDeleteMarker;
    // 这里只识别长名，序列化产生的 AbortMPU 会落入未知分支。
    if (s == "s3:ObjectLifecycle:Expiration:AbortMultipartUpload")
        return ObjectExpirationAbortMPU;
    // 转换通配项不包含过期事件。
    if (s == "s3:ObjectLifecycle:Transition:*")
        return ObjectTransition;
    if (s == "s3:ObjectLifecycle:Transition:Current")
        return ObjectTransitionCurrent;
    // 转换同样接受两种历史版本拼写。
    if (s == "s3:ObjectLifecycle:Transition:NonCurrent")
        return ObjectTransitionNonCurrent;
    if (s == "s3:ObjectLifecycle:Transition:Noncurrent")
        return ObjectTransitionNonCurrent;
    // 同步订阅只选择 ObjectSynced 位组。
    if (s == "s3:ObjectSynced:*")
        return ObjectSynced;
    if (s == "s3:ObjectSynced:Create")
        return ObjectSyncedCreate;
    if (s == "s3:ObjectSynced:Delete")
        return ObjectSyncedDelete;
    if (s == "s3:ObjectSynced:DeletionMarkerCreated")
        return ObjectSyncedDeletionMarkerCreated;
    // 独立生命周期名称不会转成 RGW 扩展的过期掩码。
    if (s == "s3:LifecycleExpiration:*")
      return LifecycleExpiration;
    if (s == "s3:LifecycleExpiration:Delete")
      return LifecycleExpirationDelete;
    if (s == "s3:LifecycleExpiration:DeleteMarkerCreated")
      return LifecycleExpirationDeleteMarkerCreated;
    // 此处要求不带星号的转换名称。
    if (s == "s3:LifecycleTransition")
      return LifecycleTransition;
    // 复制组单独解析，避免与同步扩展混用事件位。
    if (s == "s3:Replication:*")
      return Replication;
    if (s == "s3:Replication:Create")
      return ReplicationCreate;
    if (s == "s3:Replication:Delete")
      return ReplicationDelete;
    if (s == "s3:Replication:DeletionMarkerCreated")
      return ReplicationDeletionMarkerCreated;
    // 恢复事件按外部动作名还原内部阶段。
    if (s =="s3:ObjectRestore:*")
      return ObjectRestore;
    if (s == "s3:ObjectRestore:Post")
      return ObjectRestoreInitiated;
    if (s == "s3:ObjectRestore:Completed")
      return ObjectRestoreCompleted;
    if (s == "s3:ObjectRestore:Delete")
      return ObjectRestoreExpired;
    // 保留无法识别的配置项，让 REST 层能拒绝无效订阅。
    return UnknownEvent;
  }

// 事件过滤借助按位交集让具体事件命中通配订阅。
bool operator==(EventType lhs, EventType rhs) {
  return lhs & rhs;
}

// 用逗号拆分配置并逐项转换为事件类型。
void from_string_list(const std::string& string_list, EventTypeList& event_list) {
  // 覆盖旧的选择，避免多次解析时叠加订阅。
  event_list.clear();
  ceph::for_each_substr(string_list, ",", [&event_list] (auto token) {
    // 按原顺序追加解析结果，这一步不去重也不剔除未知项。
    event_list.push_back(rgw::notify::from_string(std::string(token.begin(), token.end())));
  });
}
}
