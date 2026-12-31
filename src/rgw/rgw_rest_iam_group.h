// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "include/buffer_fwd.h"

// IAM 处理器按 Action 取得操作基类指针，请求结束后由处理器回收。
class RGWOp;

// IAM Group op factory functions
// 创建组时保留原始表单，非主区域还要从转发结果取回组 ID。
RGWOp* make_iam_create_group_op(const ceph::bufferlist& post_body);
// 查询组及一页成员，参数已在请求上下文中，无需转发表单。
RGWOp* make_iam_get_group_op(const ceph::bufferlist& unused);
// 修改已有组的名称或路径，转发时仍需原组名。
RGWOp* make_iam_update_group_op(const ceph::bufferlist& post_body);
// 请求删除指定组，由元数据主区域检查策略与成员。
RGWOp* make_iam_delete_group_op(const ceph::bufferlist& post_body);
// 按账户和路径前缀列组，响应可以分块发送。
RGWOp* make_iam_list_groups_op(const ceph::bufferlist& unused);

// 把目标组 ID 加入指定用户的成员关系。
RGWOp* make_iam_add_user_to_group_op(const ceph::bufferlist& post_body);
// 移除用户与组的关联，保留两端实体。
RGWOp* make_iam_remove_user_from_group_op(const ceph::bufferlist& post_body);
// 按用户资源授权后列出该用户所属的组。
RGWOp* make_iam_list_groups_for_user_op(const ceph::bufferlist& unused);

// IAM GroupPolicy op factory functions
// 用策略名在组内新增或覆盖一份内联文档。
RGWOp* make_iam_put_group_policy_op(const ceph::bufferlist& post_body);
// 读取组属性中指定名称对应的策略原文。
RGWOp* make_iam_get_group_policy_op(const ceph::bufferlist& unused);
// 按名称删除内联策略，不操作托管策略集合。
RGWOp* make_iam_delete_group_policy_op(const ceph::bufferlist& post_body);
// 分页列出内联策略名，续页标记也是策略名。
RGWOp* make_iam_list_group_policies_op(const ceph::bufferlist& unused);
// 按 ARN 关联可识别的托管策略，组内仅保存引用。
RGWOp* make_iam_attach_group_policy_op(const ceph::bufferlist& post_body);
// 从组的托管策略集合中移除指定 ARN。
RGWOp* make_iam_detach_group_policy_op(const ceph::bufferlist& post_body);
// 按 ARN 分页返回组已关联的托管策略。
RGWOp* make_iam_list_attached_group_policies_op(const ceph::bufferlist& unused);
