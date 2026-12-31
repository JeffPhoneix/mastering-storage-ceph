// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

/* This feature set defines a set of features supported by OSDs once a PG has
 * gone active.
 * Mechanically, pretty much the same as include/ceph_features.h */

// 每位代表一种 PG 能力，PeeringState 从本地支持集出发与 acting 成员通告的能力取交集。
using pg_feature_vec_t = uint64_t;
// 第一代不要求附加标记位，因此这一代的检测掩码只包含能力位。
static constexpr pg_feature_vec_t PG_FEATURE_INCARNATION_1 = 0ull;

// 分别生成声明支持时使用的单个位和检查支持时包含代际标记的掩码。
#define DEFINE_PG_FEATURE(bit, incarnation, name)			\
  static constexpr pg_feature_vec_t PG_FEATURE_##name = (1ull << bit);	\
  static constexpr pg_feature_vec_t PG_FEATUREMASK_##name =		\
    (1ull << bit) | PG_FEATURE_INCARNATION_##incarnation;

// 必须具备掩码内的全部位，额外支持其他能力不影响判断。
#define PG_HAVE_FEATURE(x, name)				\
  (((x) & (PG_FEATUREMASK_##name)) == (PG_FEATUREMASK_##name))

// 复制后端仅在没有在途操作、共同支持 PCT 且池配置了延迟时，才可定时通告 PG 提交进度。
DEFINE_PG_FEATURE(0, 1, PCT)

// 空集合不声明任何能力，参与求交后也不会保留本地独有的能力。
static constexpr pg_feature_vec_t PG_FEATURE_NONE = 0ull;
// Crimson 创建 PG 时以此作为本地能力上限。
static constexpr pg_feature_vec_t PG_FEATURE_CRIMSON_ALL =
  PG_FEATURE_PCT;
// 经典 PG 同样声明支持 PCT，实际发送前仍检查本轮协商的交集。
static constexpr pg_feature_vec_t PG_FEATURE_CLASSIC_ALL =
  PG_FEATURE_PCT;
