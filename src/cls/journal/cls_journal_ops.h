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

namespace cls::journal {
// 用同一类型约束客户端构造请求与服务端注册方法时选用的对象类。
struct ClassId {
  // 该名字随方法名发送，OSD 用它定位已加载的类。
  static constexpr auto name = "journal";
};
// 只读标记用于查询，读写标记允许方法读取现状后修改目标对象。
namespace method {
// 先探测创建标记再初始化头键，需要读写权限。
constexpr auto create = ClsMethod<RdWrTag, ClassId>("create");
// 查询数据对象容量的二进制指数。
constexpr auto get_order = ClsMethod<RdTag, ClassId>("get_order");
// 查询每组可并行写入的对象数量。
constexpr auto get_splay_width = ClsMethod<RdTag, ClassId>("get_splay_width");
// 查询日志数据所在池的有符号编号。
constexpr auto get_pool_id = ClsMethod<RdTag, ClassId>("get_pool_id");
// 获取裁剪后最早保留的对象组。
constexpr auto get_minimum_set = ClsMethod<RdTag, ClassId>("get_minimum_set");
// 核对活动组和旧下界后才能更新保留范围。
constexpr auto set_minimum_set = ClsMethod<RdWrTag, ClassId>("set_minimum_set");
// 读取当前写入方使用的对象组。
constexpr auto get_active_set = ClsMethod<RdTag, ClassId>("get_active_set");
// 先检查现有组边界再推进写入组号。
constexpr auto set_active_set = ClsMethod<RdWrTag, ClassId>("set_active_set");
// 按标识查询完整客户端记录。
constexpr auto get_client = ClsMethod<RdTag, ClassId>("get_client");
// 查重并从现有客户端进度选取注册起点。
constexpr auto client_register = ClsMethod<RdWrTag, ClassId>("client_register");
// 读回旧记录后仅替换私有数据。
constexpr auto client_update_data = ClsMethod<RdWrTag, ClassId>("client_update_data");
// 修改后续回收判断所用的连接状态。
constexpr auto client_update_state = ClsMethod<RdWrTag, ClassId>("client_update_state");
// 删除客户端并扫描剩余记录以回收标签。
constexpr auto client_unregister = ClsMethod<RdWrTag, ClassId>("client_unregister");
// 核对组宽并更新客户端的整组位置。
constexpr auto client_commit = ClsMethod<RdWrTag, ClassId>("client_commit");
// 按标识顺序读取一页注册记录。
constexpr auto client_list = ClsMethod<RdTag, ClassId>("client_list");
// 查询全局候选序号，不产生分配写入。
constexpr auto get_next_tag_tid = ClsMethod<RdTag, ClassId>("get_next_tag_tid");
// 按序号获取包含实际类别的标签。
constexpr auto get_tag = ClsMethod<RdTag, ClassId>("get_tag");
// 校验序号、更新计数器并保存标签。
constexpr auto tag_create = ClsMethod<RdWrTag, ClassId>("tag_create");
// 依据客户端历史和类别过滤标签页。
constexpr auto tag_list = ClsMethod<RdTag, ClassId>("tag_list");
// 前置检查按读写方法注册，兼容路径另行追加数据。
constexpr auto guard_append = ClsMethod<RdWrTag, ClassId>("guard_append");
// 在数据对象上检查旧长度并写入整批条目。
constexpr auto append = ClsMethod<RdWrTag, ClassId>("append");
}
}