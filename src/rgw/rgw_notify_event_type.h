// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
#include <string>
#include <vector>

namespace rgw::notify {
  // 具体事件占独立位，订阅类别用覆盖多个事件的掩码表示。
  enum EventType {
    // 创建类通配订阅覆盖下列四种写入方式。
    ObjectCreated                        = 0xF,
    // 通过 PUT 创建对象。
    ObjectCreatedPut                     = 0x1,
    // 通过 POST 提交对象。
    ObjectCreatedPost                    = 0x2,
    // 复制操作在目标端创建对象。
    ObjectCreatedCopy                    = 0x4,
    // 分段上传完成后生成对象，区别于单个分段上传。
    ObjectCreatedCompleteMultipartUpload = 0x8,
    // 删除类同时覆盖直接删除与产生删除标记。
    ObjectRemoved                        = 0xF0,
    // 删除对象或指定版本。
    ObjectRemovedDelete                  = 0x10,
    // 删除操作产生新的删除标记。
    ObjectRemovedDeleteMarkerCreated     = 0x20,
    // lifecycle events (RGW extension)
    // RGW 生命周期总掩码同时覆盖过期和存储类别转换。
    ObjectLifecycle                       = 0xFF00,
    // 过期子组还包含删除标记清理和未完成上传中止。
    ObjectExpiration                     = 0xF00,
    // 当前对象版本到期。
    ObjectExpirationCurrent              = 0x100,
    // 非当前版本过期，两种大小写拼法共用一位。
    ObjectExpirationNoncurrent           = 0x200,
    // 兼容 NonCurrent 拼写，匹配时无法区分两个别名。
    ObjectExpirationNonCurrent           = 0x200,
    // 生命周期清理删除标记。
    ObjectExpirationDeleteMarker         = 0x400,
    // 生命周期成功中止未完成的分段上传后发出。
    ObjectExpirationAbortMPU             = 0x800,
    // 生命周期转换子组覆盖当前与历史版本。
    ObjectTransition                     = 0xF000,
    // 当前版本转换存储类别。
    ObjectTransitionCurrent              = 0x1000,
    // 历史版本转换存储类别。
    ObjectTransitionNoncurrent           = 0x2000,
    // 保留另一种大小写拼法，沿用历史版本转换位。
    ObjectTransitionNonCurrent           = 0x2000,
    // RGW 同步事件组与下方 Replication 组各自匹配。
    ObjectSynced                         = 0xF0000,
    // 远端对象同步到目标桶时的创建事件。
    ObjectSyncedCreate                   = 0x10000,
    // 同步删除对象时使用的事件位。
    ObjectSyncedDelete                   = 0x20000,
    // 为同步产生删除标记保留的事件位。
    ObjectSyncedDeletionMarkerCreated    = 0x40000,
    // 独立的生命周期过期订阅组，不与 ObjectLifecycle 掩码相交。
    LifecycleExpiration                    = 0xF00000,
    // 生命周期直接删除对象的通知。
    LifecycleExpirationDelete              = 0x100000,
    // 到期处理创建删除标记的通知。
    LifecycleExpirationDeleteMarkerCreated = 0x200000,
    // 此转换事件名本身不带通配后缀。
    LifecycleTransition                    = 0xF000000,
    // 复制事件使用独立位组，同一同步操作可同时提供两组事件。
    Replication                            = 0xF0000000,
    // 复制创建与 ObjectSyncedCreate 可由同一拉取操作产生。
    ReplicationCreate                      = 0x10000000,
    // 复制删除与 ObjectSyncedDelete 分开匹配。
    ReplicationDelete                      = 0x20000000,
    // 表示复制产生删除标记的事件类型。
    ReplicationDeletionMarkerCreated       = 0x40000000,
    // 恢复类掩码已超出低三十二位，匹配须保留高位。
    ObjectRestore                          = 0xF00000000,
    // 发起恢复，对外动作名为 Post。
    ObjectRestoreInitiated                 = 0x100000000,
    // 恢复完成，可与发起阶段分别订阅。
    ObjectRestoreCompleted                 = 0x200000000,
    // 恢复副本到期，对外动作名为 Delete。
    ObjectRestoreExpired                   = 0x400000000,
    // 无法识别的输入保留独立位，供配置校验拒绝。
    UnknownEvent                           = 0x1000000000
};

  // 顺序保留各订阅项，匹配时命中任一项即可。
  using EventTypeList = std::vector<EventType>;

  // two event types are considered equal if their bits intersect
  // 按掩码交集判断命中，通配组可以同时命中两个互不匹配的子项。
  bool operator==(EventType lhs, EventType rhs);

  // 返回带 s3 前缀的配置名称，用于保存和回显订阅。
  std::string to_string(EventType t);

  // 返回通知正文 eventName 使用的无前缀名称。
  std::string to_event_string(EventType t);

  // 按完整配置名解析，未识别的名称返回未知事件。
  EventType from_string(const std::string& s);
 
  // create a vector of event types from comma separated list of event types
  // 以解析出的事件替换原列表，保留未知项供上层判断。
  void from_string_list(const std::string& string_list, EventTypeList& event_list);
}

