/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2010 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_RBD_TYPES_H
#define CEPH_RBD_TYPES_H

#include "include/byteorder.h" // for ceph_le*
#include "rbd/features.h"

/* New-style rbd image 'foo' consists of objects
 *   rbd_id.foo              - id of image
 *   rbd_header.<id>         - image metadata
 *   rbd_object_map.<id>     - optional image object map
 *   rbd_data.<id>.00000000
 *   rbd_data.<id>.00000001
 *   ...                     - data
 */

// v2 用镜像 ID 定位元数据头，改名后仍可沿用同一个头对象。
#define RBD_HEADER_PREFIX      "rbd_header."
// 对象映射按镜像 ID 命名，快照版本还要追加十六进制快照 ID。
#define RBD_OBJECT_MAP_PREFIX  "rbd_object_map."
// 指定独立数据池时，在此前缀和镜像 ID 之间插入元数据池 ID，区分共享数据池的镜像。
#define RBD_DATA_PREFIX        "rbd_data."
// 按名称打开 v2 镜像时，先在此前缀后拼接镜像名，读取对应的镜像 ID。
#define RBD_ID_PREFIX          "rbd_id."

/*
 * old-style rbd image 'foo' consists of objects
 *   foo.rbd      - image metadata
 *   rb.<idhi>.<idlo>.00000000
 *   rb.<idhi>.<idlo>.00000001
 *   ...          - data
 */

// v1 直接在镜像名后追加此后缀，得到存放定长头及快照表的对象名。
#define RBD_SUFFIX	 	".rbd"
// v1 在目录的 tmap 中登记镜像名，v2 可通过目录查询名称对应的 ID。
#define RBD_DIRECTORY           "rbd_directory"
// 池级配置以键值形式保存在此对象上，刷新镜像时可从这里读取配置覆盖项。
#define RBD_INFO                "rbd_info"
// 命名空间目录集中记录池中已登记的 RBD 命名空间。
#define RBD_NAMESPACE           "rbd_namespace"
// 删除命名空间时，任务对象也在该命名空间的清理清单中。
#define RBD_TASK                "rbd_task"

/*
 * rbd_children object in each pool contains omap entries
 * that map parent (poolid, imageid, snapid) to a list of children
 * (imageids; snapids aren't required because we get all the snapshot
 * info from a read of the child's header object anyway).
 *
 * The clone operation writes a new item to this child list, and rm or
 * flatten removes an item, and may remove the whole entry if no children
 * exist after the rm/flatten.
 *
 * When attempting to remove a parent, all pools are searched for
 * rbd_children objects with entries referring to that parent; if any
 * exist (and those children exist), the parent removal is prevented.
 */
// 克隆格式为 1 时，子镜像在自己所在的池中用此对象登记父快照引用。
#define RBD_CHILDREN		"rbd_children"
// 镜像头和对象映射可以使用同一锁名，锁的作用范围由各自的目标对象限定。
#define RBD_LOCK_NAME		"rbd_lock"

/**
 * rbd_mirroring object in each pool contains pool-specific settings
 * for configuring mirroring.
 */
// 池的镜像复制模式和对端信息通过此对象读写。
#define RBD_MIRRORING       "rbd_mirroring"

/**
 * rbd_mirror_leader and rbd_mirror_instance.<instance id> objects are used
 * for pool-level coordination between rbd-mirror daemons.
 */
// 同一池的复制进程监听这个公共对象，协调主实例选举。
#define RBD_MIRROR_LEADER               "rbd_mirror_leader"
// 追加实例 ID 后得到单个复制实例的通知目标。
#define RBD_MIRROR_INSTANCE_PREFIX      "rbd_mirror_instance."

// 格式化完整数据对象名时，前缀、分隔符、对象号和末尾空字符都要放进此缓冲区。
#define RBD_MAX_OBJ_NAME_SIZE	96
// v1 头为数据对象前缀固定留出 24 字节，写入时须为末尾空字符留位。
#define RBD_MAX_BLOCK_NAME_SIZE 24

/**
 * Maximum string length of the RBD v2 image id (not including
 * null termination). This limit was derived from the existing
 * RBD_MAX_BLOCK_NAME_SIZE limit which needs to hold the "rbd_data."
 * prefix and null termination.
 */
// 生成的 v2 镜像 ID 超长时只保留末尾 14 个字符。
#define RBD_MAX_IMAGE_ID_LENGTH 14

/**
 * Maximum string length of the RBD block object name prefix (not including
 * null termination).
 *
 * v1 format: rb.<max 8-byte high id>.<max 8-byte low id>.<max 8-byte extra>
 * v2 format: rbd_data.[<max 19-byte pool id>.]<max 14-byte image id>
 *
 * Note: new features might require increasing this maximum prefix length.
 */
// v2 创建时检查拼好的前缀，超过此长度就以 -EINVAL 回退并清理 ID 对象。
#define RBD_MAX_BLOCK_NAME_PREFIX_LENGTH 43

// 初始化 v1 头时用零表示未启用压缩。
#define RBD_COMP_NONE		0
// v1 头的加密类型也以零表示未启用。
#define RBD_CRYPT_NONE		0

// 刷新 v1 镜像时按包含末尾空字符的长度比对头标记，匹配后走普通快照读取路径。
#define RBD_HEADER_TEXT		"<<< Rados Block Device Image >>>\n"
// 迁移标记与普通标记等长，可原位替换，读到它时需先查询迁移信息。
#define RBD_MIGRATE_HEADER_TEXT	"<<< Migrating RBD Image      >>>\n"
// 创建 v1 镜像时将签名连同末尾空字符写满四字节字段。
#define RBD_HEADER_SIGNATURE	"RBD"
// 此版本串随 v1 头写入，刷新时依据头部文本识别普通或迁移状态。
#define RBD_HEADER_VERSION	"001.005"

// 查询镜像所属组时以此池号表示镜像未加入组。
#define RBD_GROUP_INVALID_POOL (-1)

// 用组 ID 拼出组头对象名，定位该组的成员和组快照。
#define RBD_GROUP_HEADER_PREFIX "rbd_group_header."

// 组目录维护组名与组 ID 的映射，供按名称查找组头。
#define RBD_GROUP_DIRECTORY "rbd_group_directory"

// 回收站按镜像 ID 保存移入时的名称等信息，恢复时可据此重建目录项。
#define RBD_TRASH "rbd_trash"

/**
 * MON config-key prefix for storing optional remote cluster connectivity
 * parameters
 */
// 下列键共享监视器配置键空间中的复制配置前缀。
#define RBD_MIRROR_CONFIG_KEY_PREFIX          "rbd/mirror/"
// 站点名由集群共享，键中不附加池 ID。
#define RBD_MIRROR_SITE_NAME_CONFIG_KEY       RBD_MIRROR_CONFIG_KEY_PREFIX "site_name"
// 引导对端连接时由此键取得要使用的 CephX 客户端身份。
#define RBD_MIRROR_PEER_CLIENT_ID_CONFIG_KEY  RBD_MIRROR_CONFIG_KEY_PREFIX "peer_client_id"
// 追加池 ID、斜线和对端 UUID，分别定位各池的对端连接参数。
#define RBD_MIRROR_PEER_CONFIG_KEY_PREFIX     RBD_MIRROR_CONFIG_KEY_PREFIX "peer/"

// 这个紧凑结构只描述一个固定宽度的 ID 字段，池级配置另按键读取。
struct rbd_info {
	// 最大 ID 以小端 64 位整数表示，当前 v1 创建路径从 RADOS 实例取得命名所用的 ID。
	ceph_le64 max_id;
} __attribute__ ((packed));

// v1 每条快照记录占 16 字节，名称按相同顺序集中存放在全部记录之后。
struct rbd_obj_snap_ondisk {
	// 列举快照时将此 ID 与名称区中同一序号的字符串配对。
	ceph_le64 id;
	// 创建快照时复制当时的镜像字节数，之后调整当前镜像大小不改此值。
	ceph_le64 image_size;
} __attribute__((packed));

// v1 按紧凑布局直接读写 112 字节定长头，快照记录和名称区另计长度。
struct rbd_obj_header_ondisk {
	// 刷新时若定长头不完整则返回 -EIO，头部文本两种标记都不匹配则返回 -ENXIO。
	char text[40];
	// 刷新后用此前缀构造数据对象名，v1 在点号后追加至少 12 位的十六进制对象号。
	char block_name[RBD_MAX_BLOCK_NAME_SIZE];
	// 保存创建时写入的 RBD 签名及末尾空字符。
	char signature[4];
	// 此处记录头格式版本，快照序列号在后面的 snap_seq 中单独维护。
	char version[8];
	// 四个单字节选项紧排，使后面的镜像大小可按固定偏移单独改写。
	struct {
		// 每个对象容纳 2 的 order 次方字节，默认条带单元也取这个大小。
		__u8 order;
		// v1 创建时写入 RBD_CRYPT_NONE。
		__u8 crypt_type;
		// v1 创建时写入 RBD_COMP_NONE。
		__u8 comp_type;
		// 创建时随整个头清零，保留这一字节以维持选项区宽度。
		__u8 unused;
	} __attribute__((packed)) options;
	// 当前镜像的逻辑字节数，v1 调整容量时只覆盖此处的八个小端字节。
	ceph_le64 image_size;
	// 新增快照时拒绝小于此序列号的 ID，删除快照只缩减表和名称区，不回退序列号。
	ceph_le64 snap_seq;
	// 现存记录数决定名称区的起点，读头时若与预估值不同就按新长度重读。
	ceph_le32 snap_count;
	// 创建时置零的四字节保留位也计入定长头。
	ceph_le32 reserved;
	// 名称区的总字节数包含每个名称的末尾空字符，空表初始为零。
	ceph_le64 snap_names_len;
	// 零长数组标出变长区起点，新增快照时记录和名称分别插入各自区域的最前端。
	struct rbd_obj_snap_ondisk snaps[0];
} __attribute__((packed));

// 快照保护状态由对象类校验，解除保护期间仍须阻止删除快照。
enum {
  // 只有完全解除保护才通过删除时的保护状态检查。
  RBD_PROTECTION_STATUS_UNPROTECTED  = 0,
  // 先写入过渡状态再查找依赖该快照的子镜像，检查失败时尝试恢复保护。
  RBD_PROTECTION_STATUS_UNPROTECTING = 1,
  // 已保护的快照可供依赖保护机制的克隆使用。
  RBD_PROTECTION_STATUS_PROTECTED    = 2,
  // 读写状态时拒绝大于或等于此上界的值。
  RBD_PROTECTION_STATUS_LAST         = 3
};

#endif
