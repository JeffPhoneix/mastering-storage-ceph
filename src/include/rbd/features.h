// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_FEATURES_H
#define CEPH_RBD_FEATURES_H

// 克隆可从父快照读取重叠范围内尚未写入子镜像的数据。
#define RBD_FEATURE_LAYERING            (1ULL<<0)
// 非默认条带布局需要按条带单元和轮转对象数换算镜像偏移。
#define RBD_FEATURE_STRIPINGV2          (1ULL<<1)
// 写客户端通过独占锁协调所有权，供对象映射和日志等功能使用。
#define RBD_FEATURE_EXCLUSIVE_LOCK      (1ULL<<2)
// 按对象号记录存在状态，映射有效时可跳过确定不存在的本地对象。
#define RBD_FEATURE_OBJECT_MAP          (1ULL<<3)
// 依赖对象映射记录变化，供快照差异查询缩小扫描范围。
#define RBD_FEATURE_FAST_DIFF           (1ULL<<4)
// 深度扁平化时连同快照一起解除对父镜像的依赖。
#define RBD_FEATURE_DEEP_FLATTEN        (1ULL<<5)
// 启用日志能力后，写路径仅在日志处于追加状态时记录事件。
#define RBD_FEATURE_JOURNALING          (1ULL<<6)
// 数据对象可放在另一个池，打开镜像时需单独建立数据池上下文。
#define RBD_FEATURE_DATA_POOL           (1ULL<<7)
// 提示客户端还要检查独立的操作特性位，才能判断可执行的管理操作。
#define RBD_FEATURE_OPERATIONS          (1ULL<<8)
// 迁移中的镜像需要识别迁移源及尚未迁入的数据。
#define RBD_FEATURE_MIGRATING           (1ULL<<9)
// 标记镜像处于非主角色，限制普通客户端写入。
#define RBD_FEATURE_NON_PRIMARY         (1ULL<<10)
// 持久写回缓存初始化时置位，提示可能需要恢复，不能据此判断内存缓存是否启用。
#define RBD_FEATURE_DIRTY_CACHE         (1ULL<<11)

// 特性字符串去除空白后为空时采用这组默认值，实际创建还要结合配置和布局。
#define RBD_FEATURES_DEFAULT             (RBD_FEATURE_LAYERING | \
                                         RBD_FEATURE_EXCLUSIVE_LOCK | \
                                         RBD_FEATURE_OBJECT_MAP | \
                                         RBD_FEATURE_FAST_DIFF | \
                                         RBD_FEATURE_DEEP_FLATTEN)

// 以下名称供特性掩码与逗号分隔的名称列表互转。
#define RBD_FEATURE_NAME_LAYERING        "layering"
// 对外沿用 striping 这个名字，解析时对应第二版布局位。
#define RBD_FEATURE_NAME_STRIPINGV2      "striping"
// 独占锁的名称也用于声明对象映射和日志所需的写入协调能力。
#define RBD_FEATURE_NAME_EXCLUSIVE_LOCK  "exclusive-lock"
// 该名称选择对象映射功能，映射当前是否有效另查镜像标志。
#define RBD_FEATURE_NAME_OBJECT_MAP      "object-map"
// 解析此名称得到快速差异位，创建时还会根据对象映射重新确定该位。
#define RBD_FEATURE_NAME_FAST_DIFF       "fast-diff"
// 此名称对应可动态关闭的深度扁平化能力。
#define RBD_FEATURE_NAME_DEEP_FLATTEN    "deep-flatten"
// 日志特性名只标识功能，日志池和分片参数另由创建选项提供。
#define RBD_FEATURE_NAME_JOURNALING      "journaling"
// 数据池名称另行指定，此字符串仅代表特性位。
#define RBD_FEATURE_NAME_DATA_POOL       "data-pool"
// 该名称表示存在操作特性，具体操作由另一组位描述。
#define RBD_FEATURE_NAME_OPERATIONS      "operations"
// 此名称用于表达迁移状态，普通创建请求不能直接指定该内部位。
#define RBD_FEATURE_NAME_MIGRATING       "migrating"
// 该名称描述镜像角色，不能通过公开的特性更新接口切换主从。
#define RBD_FEATURE_NAME_NON_PRIMARY     "non-primary"
// 该名称对应持久缓存状态，内存缓存策略由打开镜像时的配置决定。
#define RBD_FEATURE_NAME_DIRTY_CACHE     "dirty-cache"

// 不识别这些位时连读取位置或最新数据都无法可靠确定。
/// features that make an image inaccessible for read or write by
/// clients that don't understand them
#define RBD_FEATURES_INCOMPATIBLE       (RBD_FEATURE_LAYERING       | \
                                         RBD_FEATURE_STRIPINGV2     | \
                                         RBD_FEATURE_DATA_POOL      | \
                                         RBD_FEATURE_DIRTY_CACHE)

// 写客户端还必须理解锁、日志和角色等约束，才能维护对应元数据。
/// features that make an image unwritable by clients that don't understand them
#define RBD_FEATURES_RW_INCOMPATIBLE    (RBD_FEATURES_INCOMPATIBLE  | \
                                         RBD_FEATURE_EXCLUSIVE_LOCK | \
                                         RBD_FEATURE_OBJECT_MAP     | \
                                         RBD_FEATURE_FAST_DIFF      | \
                                         RBD_FEATURE_DEEP_FLATTEN   | \
                                         RBD_FEATURE_JOURNALING     | \
                                         RBD_FEATURE_OPERATIONS     | \
                                         RBD_FEATURE_MIGRATING      | \
                                         RBD_FEATURE_NON_PRIMARY)

// 数字掩码解析用此集合筛出未知位，已知位中仍有内部专用位。
#define RBD_FEATURES_ALL                (RBD_FEATURE_LAYERING       | \
                                         RBD_FEATURE_STRIPINGV2     | \
                                         RBD_FEATURE_EXCLUSIVE_LOCK | \
                                         RBD_FEATURE_OBJECT_MAP     | \
                                         RBD_FEATURE_FAST_DIFF      | \
                                         RBD_FEATURE_DEEP_FLATTEN   | \
                                         RBD_FEATURE_JOURNALING     | \
                                         RBD_FEATURE_DATA_POOL      | \
                                         RBD_FEATURE_OPERATIONS     | \
                                         RBD_FEATURE_MIGRATING      | \
                                         RBD_FEATURE_NON_PRIMARY    | \
                                         RBD_FEATURE_DIRTY_CACHE)

// 运行中可变的集合包含内部状态，公开更新还会排除下方的内部可变位。
/// features that may be dynamically enabled or disabled
#define RBD_FEATURES_MUTABLE            (RBD_FEATURE_EXCLUSIVE_LOCK | \
                                         RBD_FEATURE_OBJECT_MAP     | \
                                         RBD_FEATURE_FAST_DIFF      | \
                                         RBD_FEATURE_JOURNALING     | \
                                         RBD_FEATURE_NON_PRIMARY    | \
                                         RBD_FEATURE_DIRTY_CACHE)

// 角色切换和持久缓存生命周期自行维护这两位，调用者不能直接开关。
#define RBD_FEATURES_MUTABLE_INTERNAL   (RBD_FEATURE_NON_PRIMARY    | \
                                         RBD_FEATURE_DIRTY_CACHE)

// 已有镜像可关闭深度扁平化，不能用同一更新接口重新开启。
/// features that may be dynamically disabled
#define RBD_FEATURES_DISABLE_ONLY       (RBD_FEATURE_DEEP_FLATTEN)

// 这些机制要求同一时刻由单个写客户端维护一致状态。
/// features that only work when used with a single client
/// using the image for writes
#define RBD_FEATURES_SINGLE_CLIENT (RBD_FEATURE_EXCLUSIVE_LOCK | \
                                    RBD_FEATURE_OBJECT_MAP     | \
                                    RBD_FEATURE_FAST_DIFF      | \
                                    RBD_FEATURE_JOURNALING     | \
                                    RBD_FEATURE_DIRTY_CACHE)

// 创建时先清除此组位，再按对象映射、条带布局和数据池等条件补回所需位。
/// features that will be implicitly enabled
#define RBD_FEATURES_IMPLICIT_ENABLE  (RBD_FEATURE_STRIPINGV2  | \
                                       RBD_FEATURE_DATA_POOL   | \
                                       RBD_FEATURE_FAST_DIFF   | \
                                       RBD_FEATURE_OPERATIONS  | \
                                       RBD_FEATURE_MIGRATING   | \
                                       RBD_FEATURE_NON_PRIMARY | \
                                       RBD_FEATURE_DIRTY_CACHE)

// 这两位由内部操作维护，普通创建路径会在校验前从初始掩码中清除它们。
/// features that cannot be controlled by the user
#define RBD_FEATURES_INTERNAL         (RBD_FEATURE_OPERATIONS | \
                                       RBD_FEATURE_MIGRATING)

// 以下位从零重新编号，属于操作特性掩码，不能与镜像特性按位混用。
// 标记父端存在需要跟踪的克隆子关系。
#define RBD_OPERATION_FEATURE_CLONE_PARENT      (1ULL<<0)
// 标记子端使用需要识别的克隆父关系。
#define RBD_OPERATION_FEATURE_CLONE_CHILD       (1ULL<<1)
// 镜像加入组后，管理操作需要顾及组成员关系。
#define RBD_OPERATION_FEATURE_GROUP             (1ULL<<2)
// 快照进入回收站后仍需跟踪其依赖，不能仅凭原名称消失判断已删除。
#define RBD_OPERATION_FEATURE_SNAP_TRASH        (1ULL<<3)

// 父端和子端分别命名，便于区分克隆关系的两侧。
#define RBD_OPERATION_FEATURE_NAME_CLONE_PARENT "clone-parent"
// 该名称指向子端操作位，与通用分层能力分开表示。
#define RBD_OPERATION_FEATURE_NAME_CLONE_CHILD  "clone-child"
// 该名称标识组成员关系，不包含组名或组编号。
#define RBD_OPERATION_FEATURE_NAME_GROUP        "group"
// 该名称标识快照回收站，区别于整幅镜像移入回收站。
#define RBD_OPERATION_FEATURE_NAME_SNAP_TRASH   "snap-trash"

// 用此掩码判断操作特性中是否含有当前客户端无法识别的位。
/// all valid operation features
#define RBD_OPERATION_FEATURES_ALL (RBD_OPERATION_FEATURE_CLONE_PARENT | \
                                    RBD_OPERATION_FEATURE_CLONE_CHILD  | \
                                    RBD_OPERATION_FEATURE_GROUP        | \
                                    RBD_OPERATION_FEATURE_SNAP_TRASH)

#endif
