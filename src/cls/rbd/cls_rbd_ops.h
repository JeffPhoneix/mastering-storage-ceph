/*
* Ceph - scalable distributed file system
 *
 * Copyright (C) The Ceph Foundation and contributors
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include "include/rados/cls_traits.hpp"

namespace cls::rbd {
// 客户端构造 CALL 和服务端注册方法共用这个类标识。
struct ClassId {
  // 类名随方法名发给 OSD，用于查找已装载的对象类。
  static constexpr auto name = "rbd";
};
// 客户端只允许把无写标记的方法加入读操作，服务端注册时从同一标签提取权限。
// OSD 执行后核对实际读写计数，超出声明的权限返回 -EIO。
namespace method {
// 在镜像头对象上初始化大小、对象布局和特性等元数据。
constexpr auto create = ClsMethod<RdWrTag, ClassId>("create");
// 按调用方的读写需求返回特性集及不兼容位。
constexpr auto get_features = ClsMethod<RdTag, ClassId>("get_features");
// 用掩码限定本次允许改变的镜像特性位。
constexpr auto set_features = ClsMethod<RdWrTag, ClassId>("set_features");
// 返回对象大小的二进制阶数和指定版本的镜像字节数。
constexpr auto get_size = ClsMethod<RdTag, ClassId>("get_size");
// 调整当前镜像的逻辑字节数，已有快照保留各自的大小。
constexpr auto set_size = ClsMethod<RdWrTag, ClassId>("set_size");
// 读取快照序列号及快照编号列表，供客户端构造写入上下文。
constexpr auto get_snapcontext = ClsMethod<RdTag, ClassId>("get_snapcontext");
// 取得组成数据对象名的公共前缀。
constexpr auto get_object_prefix = ClsMethod<RdTag, ClassId>("get_object_prefix");
// 查询数据对象所在的池，以便与元数据池分开寻址。
constexpr auto get_data_pool = ClsMethod<RdTag, ClassId>("get_data_pool");
// 按快照编号解析名称，供只需要名称的调用方使用。
constexpr auto get_snapshot_name = ClsMethod<RdTag, ClassId>("get_snapshot_name");
// 读取指定快照的创建时间。
constexpr auto get_snapshot_timestamp = ClsMethod<RdTag, ClassId>("get_snapshot_timestamp");
// 用 SnapshotInfo 一次返回快照身份、大小、时间和子镜像数。
constexpr auto snapshot_get = ClsMethod<RdTag, ClassId>("snapshot_get");
// 在镜像头登记快照，并更新快照序列。
constexpr auto snapshot_add = ClsMethod<RdWrTag, ClassId>("snapshot_add");
// 删除前检查保护状态和子镜像依赖。
constexpr auto snapshot_remove = ClsMethod<RdWrTag, ClassId>("snapshot_remove");
// 按快照编号修改名称，保留编号对应的历史版本。
constexpr auto snapshot_rename = ClsMethod<RdWrTag, ClassId>("snapshot_rename");
// 保存原名称和命名空间类型，再改用随机名称移入快照回收站。
constexpr auto snapshot_trash_add = ClsMethod<RdWrTag, ClassId>("snapshot_trash_add");
// 查询服务端实现支持的全部特性位，具体镜像只启用其中一部分。
constexpr auto get_all_features = ClsMethod<RdTag, ClassId>("get_all_features");

// NOTE: deprecate v1 parent APIs after mimic EOLed
// 旧接口把父池、镜像、快照与重叠字节数一起返回。
constexpr auto get_parent = ClsMethod<RdTag, ClassId>("get_parent");
// 旧格式设置父引用时没有独立的池命名空间参数。
constexpr auto set_parent = ClsMethod<RdWrTag, ClassId>("set_parent");
// 通过旧接口解除当前镜像的父关联。
constexpr auto remove_parent = ClsMethod<RdWrTag, ClassId>("remove_parent");

// Parent/Layering (V2 APIs)
// 读取包含池命名空间的父快照定位信息。
constexpr auto parent_get = ClsMethod<RdTag, ClassId>("parent_get");
// 按版本单独查询从父镜像继承的字节范围。
constexpr auto parent_overlap_get = ClsMethod<RdTag, ClassId>("parent_overlap_get");
// 将父快照身份与继承范围关联到子镜像。
constexpr auto parent_attach = ClsMethod<RdWrTag, ClassId>("parent_attach");
// 解除父关联时依照快照引用情况处理父信息。
constexpr auto parent_detach = ClsMethod<RdWrTag, ClassId>("parent_detach");

// 写入快照保护阶段，包括解除保护的中间态。
constexpr auto set_protection_status = ClsMethod<RdWrTag, ClassId>("set_protection_status");
// 查询保护阶段，供调用方判断能否继续解除保护或删除。
constexpr auto get_protection_status = ClsMethod<RdTag, ClassId>("get_protection_status");
// 同时读取条带单元字节数及每组条带跨越的对象数。
constexpr auto get_stripe_unit_count = ClsMethod<RdTag, ClassId>("get_stripe_unit_count");
// 一并设置条带单元和条带数，供数据偏移映射使用。
constexpr auto set_stripe_unit_count = ClsMethod<RdWrTag, ClassId>("set_stripe_unit_count");
// 读取镜像创建时记录的时间。
constexpr auto get_create_timestamp = ClsMethod<RdTag, ClassId>("get_create_timestamp");
// 取回最近一次登记的访问时间。
constexpr auto get_access_timestamp = ClsMethod<RdTag, ClassId>("get_access_timestamp");
// 取回最近一次登记的修改时间。
constexpr auto get_modify_timestamp = ClsMethod<RdTag, ClassId>("get_modify_timestamp");
// 按快照编号或当前版本读取标志位。
constexpr auto get_flags = ClsMethod<RdTag, ClassId>("get_flags");
// 按掩码修改目标版本的标志，保留未选中的位。
constexpr auto set_flags = ClsMethod<RdWrTag, ClassId>("set_flags");
// 查询需要客户端识别的操作特性。
constexpr auto op_features_get = ClsMethod<RdTag, ClassId>("op_features_get");
// 更新操作特性并维护镜像对应的特性标记。
constexpr auto op_features_set = ClsMethod<RdWrTag, ClassId>("op_features_set");
// 从给定键之后分页返回用户元数据键值对。
constexpr auto metadata_list = ClsMethod<RdTag, ClassId>("metadata_list");
// 将一批用户键值写入元数据专用键空间。
constexpr auto metadata_set = ClsMethod<RdWrTag, ClassId>("metadata_set");
// 按用户键移除单项元数据。
constexpr auto metadata_remove = ClsMethod<RdWrTag, ClassId>("metadata_remove");
// 读取指定用户键对应的二进制值。
constexpr auto metadata_get = ClsMethod<RdTag, ClassId>("metadata_get");
// 获取镜像允许保留的快照数上限。
constexpr auto snapshot_get_limit = ClsMethod<RdTag, ClassId>("snapshot_get_limit");
// 更改后续新增快照时检查的数量限制。
constexpr auto snapshot_set_limit = ClsMethod<RdWrTag, ClassId>("snapshot_set_limit");
// 在父快照登记子镜像并维护子引用计数。
constexpr auto child_attach = ClsMethod<RdWrTag, ClassId>("child_attach");
// 从指定父快照的子集合撤销引用并更新计数。
constexpr auto child_detach = ClsMethod<RdWrTag, ClassId>("child_detach");
// 按父快照编号读取包含池命名空间的子镜像集合。
constexpr auto children_list = ClsMethod<RdTag, ClassId>("children_list");
// 在镜像头保存迁移角色及另一端的定位信息。
constexpr auto migration_set = ClsMethod<RdWrTag, ClassId>("migration_set");
// 只更新迁移阶段与说明，保留已有迁移参数。
constexpr auto migration_set_state = ClsMethod<RdWrTag, ClassId>("migration_set_state");
// 读取迁移记录以恢复源端和目标端的对应关系。
constexpr auto migration_get = ClsMethod<RdTag, ClassId>("migration_get");
// 清除镜像头上的迁移记录。
constexpr auto migration_remove = ClsMethod<RdWrTag, ClassId>("migration_remove");

// 由服务端更新时间戳，记录镜像修改。
constexpr auto set_modify_timestamp = ClsMethod<RdWrTag, ClassId>("set_modify_timestamp");

// 在镜像头记录访问时间，因而需要写权限。
constexpr auto set_access_timestamp = ClsMethod<RdWrTag, ClassId>("set_access_timestamp");

// 旧克隆接口在共享子镜像索引中按父快照登记子镜像编号。
constexpr auto add_child = ClsMethod<RdWrTag, ClassId>("add_child");
// 从旧索引中移除指定父快照下的一个子镜像编号。
constexpr auto remove_child = ClsMethod<RdWrTag, ClassId>("remove_child");
// 查旧索引时由父池、父镜像和父快照共同定位。
constexpr auto get_children = ClsMethod<RdTag, ClassId>("get_children");

/* methods for the rbd_id.$image_name objects */
// 从按镜像名称寻址的独立对象读取镜像编号。
constexpr auto get_id = ClsMethod<RdTag, ClassId>("get_id");
// 在名称对应的对象中登记镜像编号。
constexpr auto set_id = ClsMethod<RdWrTag, ClassId>("set_id");

/* methods for the rbd_directory object */
// 从目录的名称索引查镜像编号。
constexpr auto dir_get_id = ClsMethod<RdTag, ClassId>("dir_get_id");
// 从反向索引按镜像编号查当前名称。
constexpr auto dir_get_name = ClsMethod<RdTag, ClassId>("dir_get_name");
// 按名称游标分页读取镜像名和编号。
constexpr auto dir_list = ClsMethod<RdTag, ClassId>("dir_list");
// 在目录中建立双向映射，需检查目录状态时由调用方在同一操作中先追加状态断言。
constexpr auto dir_add_image = ClsMethod<RdWrTag, ClassId>("dir_add_image");
// 核对名称与编号的对应关系后删除目录项。
constexpr auto dir_remove_image = ClsMethod<RdWrTag, ClassId>("dir_remove_image");
// 在同一目录对象上切换名称并更新反向映射。
constexpr auto dir_rename_image = ClsMethod<RdWrTag, ClassId>("dir_rename_image");
// 比较预期目录状态，状态不符时返回 -ENOENT。
constexpr auto dir_state_assert = ClsMethod<RdTag, ClassId>("dir_state_assert");
// 设置目录能否接受新增条目。
constexpr auto dir_state_set = ClsMethod<RdWrTag, ClassId>("dir_state_set");

/* methods for the rbd_object_map.$image_id object */
// 读取表示各数据对象状态的双位位图。
constexpr auto object_map_load = ClsMethod<RdTag, ClassId>("object_map_load");
// 用调用方提供的位图保存完整对象状态。
constexpr auto object_map_save = ClsMethod<RdWrTag, ClassId>("object_map_save");
// 按对象个数调整位图，新条目使用指定初值。
constexpr auto object_map_resize = ClsMethod<RdWrTag, ClassId>("object_map_resize");
// 在指定对象区间内按可选的原状态条件更新位图。
constexpr auto object_map_update = ClsMethod<RdWrTag, ClassId>("object_map_update");
// 建立快照后把已存在的对象标为相对新快照未改变。
constexpr auto object_map_snap_add = ClsMethod<RdWrTag, ClassId>("object_map_snap_add");
// 删除快照时根据被删位图撤销不再可靠的未改变标记。
constexpr auto object_map_snap_remove = ClsMethod<RdWrTag, ClassId>("object_map_snap_remove");

/* methods for the old format */
// 从旧版镜像头解析快照序列和快照表。
constexpr auto snap_list = ClsMethod<RdTag, ClassId>("snap_list");
// 把快照记录和名称写入旧版镜像头。
constexpr auto snap_add = ClsMethod<RdWrTag, ClassId>("snap_add");
// 从旧版镜像头中移除快照记录及对应名称。
constexpr auto snap_remove = ClsMethod<RdWrTag, ClassId>("snap_remove");
// 更新旧版快照名称区并维护其长度。
constexpr auto snap_rename = ClsMethod<RdWrTag, ClassId>("snap_rename");

/* methods for the rbd_mirroring object */
// 获取本地镜像复制域的唯一标识。
constexpr auto mirror_uuid_get = ClsMethod<RdTag, ClassId>("mirror_uuid_get");
// 登记本地复制标识，供对端识别本站。
constexpr auto mirror_uuid_set = ClsMethod<RdWrTag, ClassId>("mirror_uuid_set");
// 读取当前池命名空间的镜像复制策略。
constexpr auto mirror_mode_get = ClsMethod<RdTag, ClassId>("mirror_mode_get");
// 切换复制策略时检查已有对端等约束。
constexpr auto mirror_mode_set = ClsMethod<RdWrTag, ClassId>("mirror_mode_set");
// 解析复制目标使用的远端命名空间。
constexpr auto mirror_remote_namespace_get = ClsMethod<RdTag, ClassId>("mirror_remote_namespace_get");
// 配置本地与远端池命名空间的对应关系。
constexpr auto mirror_remote_namespace_set = ClsMethod<RdWrTag, ClassId>("mirror_remote_namespace_set");
// 接收远端发送方向的探测，更新对端身份与最近联系时间。
constexpr auto mirror_peer_ping = ClsMethod<RdWrTag, ClassId>("mirror_peer_ping");
// 读取对端集合并编码为 MirrorPeer 向量。
constexpr auto mirror_peer_list = ClsMethod<RdTag, ClassId>("mirror_peer_list");
// 新增对端时编号碰撞返回 -ESTALE 以便换号重试，站点重名返回 -EEXIST。
constexpr auto mirror_peer_add = ClsMethod<RdWrTag, ClassId>("mirror_peer_add");
// 按本地分配的对端编号移除配置。
constexpr auto mirror_peer_remove = ClsMethod<RdWrTag, ClassId>("mirror_peer_remove");
// 更新接收数据时访问对端所用的客户端名。
constexpr auto mirror_peer_set_client = ClsMethod<RdWrTag, ClassId>("mirror_peer_set_client");
// 沿用旧方法名修改对端的站点名称。
constexpr auto mirror_peer_set_cluster = ClsMethod<RdWrTag, ClassId>("mirror_peer_set_cluster");
// 读取既有对端后改写复制方向。
constexpr auto mirror_peer_set_direction = ClsMethod<RdWrTag, ClassId>("mirror_peer_set_direction");
// 分页返回本地镜像编号到全局编号的映射。
constexpr auto mirror_image_list = ClsMethod<RdTag, ClassId>("mirror_image_list");
// 由跨站点全局编号反查本地镜像编号。
constexpr auto mirror_image_get_image_id = ClsMethod<RdTag, ClassId>("mirror_image_get_image_id");
// 按本地编号读取复制模式、全局编号和启用阶段。
constexpr auto mirror_image_get = ClsMethod<RdTag, ClassId>("mirror_image_get");
// 保存镜像复制记录并维护全局编号索引。
constexpr auto mirror_image_set = ClsMethod<RdWrTag, ClassId>("mirror_image_set");
// 删除镜像复制登记及对应的反向索引。
constexpr auto mirror_image_remove = ClsMethod<RdWrTag, ClassId>("mirror_image_remove");
// 状态上报要记录请求来源，Promote 标签禁止代理到底层存储池。
constexpr auto mirror_image_status_set = ClsMethod<RdWrPromoteTag, ClassId>("mirror_image_status_set");
// 清除指定镜像的复制状态记录。
constexpr auto mirror_image_status_remove = ClsMethod<RdWrTag, ClassId>("mirror_image_status_remove");
// 读取各站点状态，并用观察者集合判断上报者是否在线。
constexpr auto mirror_image_status_get = ClsMethod<RdTag, ClassId>("mirror_image_status_get");
// 分页汇集镜像复制配置及对应状态。
constexpr auto mirror_image_status_list = ClsMethod<RdTag, ClassId>("mirror_image_status_list");
// 按复制状态汇总镜像数量。
constexpr auto mirror_image_status_get_summary = ClsMethod<RdTag, ClassId>("mirror_image_status_get_summary");
// 清除来源已不在观察者集合中的状态。
constexpr auto mirror_image_status_remove_down = ClsMethod<RdWrTag, ClassId>("mirror_image_status_remove_down");
// 查本地站点的上报实例，来源已不在观察者集合时返回 -ESTALE。
constexpr auto mirror_image_instance_get = ClsMethod<RdTag, ClassId>("mirror_image_instance_get");
// 分页列出镜像与状态上报实例的对应关系。
constexpr auto mirror_image_instance_list = ClsMethod<RdTag, ClassId>("mirror_image_instance_list");
// 枚举登记在复制对象中的守护进程实例。
constexpr auto mirror_instances_list = ClsMethod<RdTag, ClassId>("mirror_instances_list");
// 注册实例时要求在当前层处理，不能代理到底层池。
constexpr auto mirror_instances_add = ClsMethod<RdWrPromoteTag, ClassId>("mirror_instances_add");
// 撤销指定守护进程实例的登记。
constexpr auto mirror_instances_remove = ClsMethod<RdWrTag, ClassId>("mirror_instances_remove");
// 按全局镜像编号分页读取任务分配记录。
constexpr auto mirror_image_map_list = ClsMethod<RdTag, ClassId>("mirror_image_map_list");
// 直接写入实例分配值，纯写标签不允许在方法内额外读对象。
constexpr auto mirror_image_map_update = ClsMethod<WrTag, ClassId>("mirror_image_map_update");
// 按全局镜像编号直接移除分配键。
constexpr auto mirror_image_map_remove = ClsMethod<WrTag, ClassId>("mirror_image_map_remove");
// 从镜像快照的关联集合中移除一个对端。
constexpr auto mirror_image_snapshot_unlink_peer = ClsMethod<RdWrTag, ClassId>("mirror_image_snapshot_unlink_peer");
// 更新复制完成标记，只有非主端快照同时记录已复制对象号。
constexpr auto mirror_image_snapshot_set_copy_progress = ClsMethod<RdWrTag, ClassId>("mirror_image_snapshot_set_copy_progress");

/* methods for the groups feature */
// 分页读取组名到组编号的目录映射。
constexpr auto group_dir_list = ClsMethod<RdTag, ClassId>("group_dir_list");
// 在组目录登记组名和编号。
constexpr auto group_dir_add = ClsMethod<RdWrTag, ClassId>("group_dir_add");
// 依据名称与编号删除对应组目录项。
constexpr auto group_dir_remove = ClsMethod<RdWrTag, ClassId>("group_dir_remove");
// 更新组名并保留原组编号。
constexpr auto group_dir_rename = ClsMethod<RdWrTag, ClassId>("group_dir_rename");
// 删除组对象中按池和镜像编号定位的成员键。
constexpr auto group_image_remove = ClsMethod<RdWrTag, ClassId>("group_image_remove");
// 从成员键还原镜像身份，再与值中的关联状态合并返回。
constexpr auto group_image_list = ClsMethod<RdTag, ClassId>("group_image_list");
// 在组侧写入成员关联阶段，可先登记未完成状态。
constexpr auto group_image_set = ClsMethod<RdWrTag, ClassId>("group_image_set");
// 在镜像头保存反向组引用。
constexpr auto image_group_add = ClsMethod<RdWrTag, ClassId>("image_group_add");
// 核对组身份后移除镜像侧引用。
constexpr auto image_group_remove = ClsMethod<RdWrTag, ClassId>("image_group_remove");
// 从镜像头查所属组编号和所在池。
constexpr auto image_group_get = ClsMethod<RdTag, ClassId>("image_group_get");
// 保存组快照及其成员快照清单。
constexpr auto group_snap_set = ClsMethod<RdWrTag, ClassId>("group_snap_set");
// 删除组快照及其顺序记录。
constexpr auto group_snap_remove = ClsMethod<RdWrTag, ClassId>("group_snap_remove");
// 按组快照编号读取成员快照定位信息。
constexpr auto group_snap_get_by_id = ClsMethod<RdTag, ClassId>("group_snap_get_by_id");
// 按游标分页读取组快照记录。
constexpr auto group_snap_list = ClsMethod<RdTag, ClassId>("group_snap_list");
// 单独返回组快照编号到顺序号的映射。
constexpr auto group_snap_list_order = ClsMethod<RdTag, ClassId>("group_snap_list_order");

/* rbd_trash object methods */
// 按镜像编号保存移入来源、原名和保留期限。
constexpr auto trash_add = ClsMethod<RdWrTag, ClassId>("trash_add");
// 删除回收站登记项，镜像数据清理由其他操作完成。
constexpr auto trash_remove = ClsMethod<RdWrTag, ClassId>("trash_remove");
// 分页读取镜像编号及回收站记录。
constexpr auto trash_list = ClsMethod<RdTag, ClassId>("trash_list");
// 按镜像编号读取一条回收站记录。
constexpr auto trash_get = ClsMethod<RdTag, ClassId>("trash_get");
// 对照预期状态推进移入、删除或恢复流程。
constexpr auto trash_state_set = ClsMethod<RdWrTag, ClassId>("trash_state_set");

/* rbd_namespace object methods */
// 在池的命名空间目录中登记名称。
constexpr auto namespace_add = ClsMethod<RdWrTag, ClassId>("namespace_add");
// 从目录撤销指定命名空间名称。
constexpr auto namespace_remove = ClsMethod<RdWrTag, ClassId>("namespace_remove");
// 按名称游标分页列举已登记的命名空间。
constexpr auto namespace_list = ClsMethod<RdTag, ClassId>("namespace_list");

/* data object methods */
// 子对象已存在时直接成功，避免父数据覆盖子对象的新写入。
constexpr auto copyup = ClsMethod<RdWrTag, ClassId>("copyup");
// 根据区间表把紧凑排列的数据写到子对象对应偏移。
constexpr auto sparse_copyup = ClsMethod<RdWrTag, ClassId>("sparse_copyup");
// 比较请求快照序列和对象快照集序列，条件不符返回 -ERANGE。
constexpr auto assert_snapc_seq = ClsMethod<RdWrTag, ClassId>("assert_snapc_seq");
// 按指定粒度跳过零区间重写数据，全零对象可选择删除或截为空。
constexpr auto sparsify = ClsMethod<RdWrTag, ClassId>("sparsify");
}
}