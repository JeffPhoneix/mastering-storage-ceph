// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// 对象映射按对象编号索引，每项用两位保存下列四种互斥状态，客户端与对象类共用这套编码。
// OBJECT_NONEXISTENT 允许在映射有效时跳过本镜像的对象读取，克隆仍可能从父镜像读到数据。
// OBJECT_EXISTS 在普通写入前即可设置，表示对象可能存在且内容可能已修改。
// OBJECT_PENDING 表示删除尚未确认，读取仍按可能存在处理，删除收尾时只将仍为该状态的项改为缺失。
// 启用快速差异时，创建快照后将当前映射中的 OBJECT_EXISTS 转为 OBJECT_EXISTS_CLEAN，标记相对该快照未变。
#ifndef CEPH_RBD_OBJECT_MAP_TYPES_H
#define CEPH_RBD_OBJECT_MAP_TYPES_H

#include "include/int_types.h"

static const uint8_t OBJECT_NONEXISTENT  = 0;
static const uint8_t OBJECT_EXISTS       = 1;
static const uint8_t OBJECT_PENDING      = 2;
static const uint8_t OBJECT_EXISTS_CLEAN = 3;

#endif // CEPH_RBD_OBJECT_MAP_TYPES_H
