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

// 分派表只依赖操作基类，请求结束时由处理器通过 put_op 释放实例。
class RGWOp;

// IAM User op factory functions
// 创建用户时保留原始表单，供非主区转发并取回用户标识。
RGWOp* make_iam_create_user_op(const ceph::bufferlist& post_body);
// 查询从请求状态选择本人或指定用户，无需保存请求体。
RGWOp* make_iam_get_user_op(const ceph::bufferlist& unused);
// 更新操作将改名和路径变更作为同一份请求转发。
RGWOp* make_iam_update_user_op(const ceph::bufferlist& post_body);
// 删除操作保留请求体，由元数据主区检查删除前提。
RGWOp* make_iam_delete_user_op(const ceph::bufferlist& post_body);
// 列表从请求参数读取路径前缀与游标，不转发请求体。
RGWOp* make_iam_list_users_op(const ceph::bufferlist& unused);

// AccessKey op factory functions
// 创建访问密钥时需从主区响应还原同一对凭据。
RGWOp* make_iam_create_access_key_op(const ceph::bufferlist& post_body);
// 状态变更沿用原表单中的目标密钥和启停值。
RGWOp* make_iam_update_access_key_op(const ceph::bufferlist& post_body);
// 删除密钥时保留表单以便主区先执行删除。
RGWOp* make_iam_delete_access_key_op(const ceph::bufferlist& post_body);
// 列举操作只读取目标用户的密钥元数据。
RGWOp* make_iam_list_access_keys_op(const ceph::bufferlist& unused);
