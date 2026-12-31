// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <functional>
#include <map>
#include <string>
#include "include/buffer_fwd.h"

namespace rgw {
// 列举回调可检查原名、改写输出键，返回值决定是否接纳该项。
using AccessListFilter =
  std::function<bool(const std::string&, std::string&)>;

// 为系统对象枚举构造只筛选键前缀的谓词。
inline auto AccessListFilterPrefix(std::string prefix) {
  // 闭包持有前缀副本，调用方的临时字符串可先销毁。
  return [prefix = std::move(prefix)](const std::string& name,
				      std::string& key) {
    // 比较的是当前键而非原名，空前缀匹配全部，短键无法匹配更长前缀。
    return (prefix.compare(key.substr(0, prefix.size())) == 0);
  };
}

namespace sal {

/** A list of key-value attributes */
// 属性名映射到二进制缓冲链，值可包含编码后的结构。
using Attrs = std::map<std::string, ceph::buffer::list>;

  // 驱动提供存储入口和各类操作句柄的工厂。
  class Driver;
  // 用户句柄承载身份与可加载的元数据。
  class User;
  // 用户枚举通过此结构交回一页结果。
  struct UserList;
  // 桶句柄限定对象所属的存储空间。
  class Bucket;
  // Vector buckets use a separate entrypoint namespace and the same object API.
  // 向量桶沿用桶接口，类型别名本身不负责选择入口命名空间。
  using VectorBucket = Bucket;
  // 桶枚举的分页结果与单个桶句柄分开传递。
  struct BucketList;
  // 对象句柄用于定位键及版本并创建读写操作。
  class Object;
  // 一次分段上传由独立句柄关联各段与上传标识。
  class MultipartUpload;
  // 生命周期接口管理待处理桶及进度。
  class Lifecycle;
  // 恢复接口管理从云端取回对象的任务。
  class Restore;
  // 通知句柄衔接事件预留与提交。
  class Notification;
  // 写入器接收数据块并提供独立的完成步骤。
  class Writer;
  // 放置层描述目标存储类别对应的分层配置。
  class PlacementTier;
  // 区域组提供区域和放置目标的查询入口。
  class ZoneGroup;
  // 区域句柄描述单个站点的配置。
  class Zone;
  // 脚本管理器提供脚本及依赖包的存储接口。
  class LuaManager;
  // 角色句柄供身份与访问管理操作使用。
  class RGWRole;
  // 角色列表承接分页查询结果。
  struct RoleList;
  // 用户组列表按查询范围返回成员组信息。
  struct GroupList;
  // 主题列表承接通知主题的枚举结果。
  struct TopicList;
  // 数据处理节点接收缓冲链和字节偏移。
  class DataProcessor;
  // 对象处理器在数据处理之外定义准备与完成阶段。
  class ObjectProcessor;
  // 统计读取可经回调交回结果。
  class ReadStatsCB;

  // 配置存储入口独立于对象数据写入器。
  class ConfigStore;
  // 域配置通过专用写入器更新。
  class RealmWriter;
  // 区域组配置有独立的更新句柄。
  class ZoneGroupWriter;
  // 单个区域的配置写入由此句柄承接。
  class ZoneWriter;

} } // namespace rgw::sal
