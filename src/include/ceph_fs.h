/*
 * ceph_fs.h - Ceph constants and data types to share between kernel and
 * user space.
 *
 * Most types in this file are defined as little-endian, and are
 * primarily intended to describe data structures that pass over the
 * wire or that are stored on disk.
 *
 * LGPL-2.1 or LGPL-3.0
 */

#ifndef CEPH_FS_H
#define CEPH_FS_H

#include "msgr.h"
#include "rados.h"
#include "include/buffer.h" // for ceph::buffer::list
#include "include/cephfs/snap_types.h"

/*
 * The data structures defined here are shared between Linux kernel and
 * user space.  Also, those data structures are maintained always in
 * little-endian byte order, even on big-endian systems.  This is handled
 * differently in kernel vs. user space.  For use as kernel headers, the
 * little-endian fields need to use the __le16/__le32/__le64 types.  These
 * are markers that indicate endian conversion routines must be used
 * whenever such fields are accessed, which can be verified by checker
 * tools like "sparse".  For use as user-space headers, the little-endian
 * fields instead use types ceph_le16/ceph_le32/ceph_le64, which are C++
 * classes that implement automatic endian conversion on every access.
 * To still allow for header sharing, this file uses the __le types, but
 * redefines those to the ceph_ types when compiled in user space.
 */
#ifndef __KERNEL__
#include "byteorder.h"
#define __le16 ceph_le16
#define __le32 ceph_le32
#define __le64 ceph_le64
#endif

/*
 * subprotocol versions.  when specific messages types or high-level
 * protocols change, bump the affected components.  we keep rev
 * internal cluster protocols separately from the public,
 * client-facing protocol.
 */
// 连接协商按服务角色选用不同的客户端协议版本，不能混用消息编码版本。
#define CEPH_OSDC_PROTOCOL   24 /* server/client */
#define CEPH_MDSC_PROTOCOL   32 /* server/client */
#define CEPH_MONC_PROTOCOL   15 /* server/client */


// 文件系统根节点使用固定编号，便于从已知入口解析路径。
#define CEPH_INO_ROOT             1
/*
 * hidden .ceph dir, which is no longer created but
 * recognised in existing filesystems so that we
 * don't try to fragment it.
 */
// 内部目录、全局快照域和恢复目录各自保留编号。
#define CEPH_INO_CEPH             2
#define CEPH_INO_GLOBAL_SNAPREALM 3
#define CEPH_INO_LOST_AND_FOUND   4 /* reserved ino for use in recovery */

/* arbitrary limit on max # of monitors (cluster of 3 is typical) */
#define CEPH_MAX_MON   31

/*
 * ceph_file_layout - describe data layout for a file/inode
 */
// 旧文件布局为固定小端结构，未协商新版布局时直接复制，无法携带池命名空间。
struct ceph_file_layout {
	/* file -> object mapping */
	// 文件按此字节数切块，合法值为 64 KiB 的正整数倍。
	__le32 fl_stripe_unit;     /* stripe unit, in bytes.  must be multiple
				      of page size. */
	// 一轮条带跨越的对象数，块号除以它的余数决定组内位置。
	__le32 fl_stripe_count;    /* over this many objects */
	// 单对象容量按字节计，必须容纳整数个条带单元，填满后转到下一组。
	__le32 fl_object_size;     /* until objects are this big, then move to
				      new objects */
	// 旧内容散列槽在转换为旧格式时写零。
	__le32 fl_cas_hash;        /* UNUSED.  0 = none; 1 = sha256 */

	/* pg -> disk layout */
	// 对象内部校验条带槽也写零，不能拿来代替文件条带单元。
	__le32 fl_object_stripe_unit;  /* UNUSED.  for per-object parity, if any */

	/* object -> pg layout */
	// 已废弃的首选主设备槽仍占四字节。
	__le32 fl_unused;       /* unused; used to be preferred primary for pg (-1 for none) */
	// 按有符号池号还原，只有池号和三个布局参数全零时才将零池号改为未指定。
	__le32 fl_pg_pool;      /* namespace, crush rule, rep level */
} __attribute__ ((packed));

// 布局校验同时用此粒度约束条带单元和对象大小。
#define CEPH_MIN_STRIPE_UNIT 65536

// 目录布局决定目录项名称如何映射到分片。
struct ceph_dir_layout {
	// 元数据服务在编号为零时回退到 Linux 散列，再用名称散列的前缀选择分片。
	__u8   dl_dir_hash;   /* see ceph_hash.h for ids */
	// 后三项为保留空间，随固定布局复制，不参与散列。
	__u8   dl_unused1;
	__u16  dl_unused2;
	__u32  dl_unused3;
} __attribute__ ((packed));

/* crypto algorithms */
// 算法编号与后面的身份认证协议、连接保护模式各自独立。
#define CEPH_CRYPTO_NONE       0x0
#define CEPH_CRYPTO_AES        0x1
#define CEPH_CRYPTO_AES256KRB5 0x2 /* AES256-CTS-HMAC384-192 */

#define CEPH_AES_IV "cephsageyudagreg"

/* security/authentication protocols */
// 尚未确定认证方式与显式选择无认证使用不同编号。
#define CEPH_AUTH_UNKNOWN	0x0
#define CEPH_AUTH_NONE	 	0x1
#define CEPH_AUTH_CEPHX	 	0x2

/* msgr2 protocol modes */
// 连接保护模式区分未协商、校验和安全传输。
#define CEPH_CON_MODE_UNKNOWN 0x0
#define CEPH_CON_MODE_CRC     0x1
#define CEPH_CON_MODE_SECURE  0x2

// 返回连接保护模式对应的名称。
extern const char *ceph_con_mode_name(int con_mode);

/*  For options with "_", like: GSS_GSS
    which means: Mode/Protocol to validate "authentication_authorization",
    where:
      - Authentication: Verifying the identity of an entity.
      - Authorization:  Verifying that an authenticated entity has
                        the right to access a particular resource.
*/ 
// 两个名称共用同一认证协议编号。
#define CEPH_AUTH_GSS     0x4
#define CEPH_AUTH_GSS_GSS CEPH_AUTH_GSS

// 全一值代表默认身份，不能作为普通用户编号解释。
#define CEPH_AUTH_UID_DEFAULT ((__u64) -1)


/*********************************************
 * message layer
 */

/*
 * message types
 */

/* misc */
// 下列编号用于选择消息解码器，与消息正文中的具体操作码分开。
#define CEPH_MSG_SHUTDOWN               1
#define CEPH_MSG_PING                   2

/* client <-> monitor */
// 监视器地图、地图请求和对象存储地图请求有各自的消息类型。
#define CEPH_MSG_MON_MAP                4
#define CEPH_MSG_MON_GET_MAP            5
#define CEPH_MSG_MON_GET_OSDMAP         6
#define CEPH_MSG_MON_METADATA           7
// 容量查询和订阅都有独立的应答类型。
#define CEPH_MSG_STATFS                 13
#define CEPH_MSG_STATFS_REPLY           14
#define CEPH_MSG_MON_SUBSCRIBE          15
#define CEPH_MSG_MON_SUBSCRIBE_ACK      16
// 认证交换与版本查询分别配对。
#define CEPH_MSG_AUTH			17
#define CEPH_MSG_AUTH_REPLY		18
#define CEPH_MSG_MON_GET_VERSION        19
#define CEPH_MSG_MON_GET_VERSION_REPLY  20

/* client <-> mds */
// 元数据地图描述服务分工，会话与重连消息据此送达相应服务。
#define CEPH_MSG_MDS_MAP                21

#define CEPH_MSG_CLIENT_SESSION         22
#define CEPH_MSG_CLIENT_RECONNECT       23

// 元数据请求可能先收到转发指示，最终结果由回复消息携带。
#define CEPH_MSG_CLIENT_REQUEST         24
#define CEPH_MSG_CLIENT_REQUEST_FORWARD 25
#define CEPH_MSG_CLIENT_REPLY           26
// 状态回收有独立的请求和确认。
#define CEPH_MSG_CLIENT_RECLAIM		27
#define CEPH_MSG_CLIENT_RECLAIM_REPLY   28
#define CEPH_MSG_CLIENT_METRICS         29
// 权限、目录项租约和快照变更可独立于原请求到达。
#define CEPH_MSG_CLIENT_CAPS            0x310
#define CEPH_MSG_CLIENT_LEASE           0x311
#define CEPH_MSG_CLIENT_SNAP            0x312
// 批量归还权限使用单独消息，不能按授权更新头解码。
#define CEPH_MSG_CLIENT_CAPRELEASE      0x313
#define CEPH_MSG_CLIENT_QUOTA           0x314
#define CEPH_MSG_CLIENT_QUARANTINE_DISABLE     0x315

/* pool ops */
// 池操作由监视器处理，回复和请求各有编号。
#define CEPH_MSG_POOLOP_REPLY           48
#define CEPH_MSG_POOLOP                 49


/* osd */
// 地图更新、对象操作与应答分别进入客户端的不同处理路径。
#define CEPH_MSG_OSD_MAP                41
#define CEPH_MSG_OSD_OP                 42
#define CEPH_MSG_OSD_OPREPLY            43
// 监听通知与退避指令均可由服务端主动发送。
#define CEPH_MSG_WATCH_NOTIFY           44
#define CEPH_MSG_OSD_BACKOFF            61

/* FSMap subscribers (see all MDS clusters at once) */
// 文件系统总图与面向用户的地图采用不同消息类型。
#define CEPH_MSG_FS_MAP                 45
/* FSMapUser subscribers (get MDS clusters name->ID mapping) */
#define CEPH_MSG_FS_MAP_USER		103

/* watch-notify operations */
// 事件决定消息交给监听者还是原通知方。
enum {
	// 监听者收到待处理的通知。
	CEPH_WATCH_EVENT_NOTIFY		  = 1, /* notifying watcher */
	// 原通知方收到本轮通知的完成事件。
	CEPH_WATCH_EVENT_NOTIFY_COMPLETE  = 2, /* notifier notified when done */
	// 断连事件提示监听关系已受影响。
	CEPH_WATCH_EVENT_DISCONNECT       = 3, /* we were disconnected */
};

const char *ceph_watch_event_name(int o);

/* pool operations */
// 池管理操作区分池本身、具名快照与调用方管理的快照编号。
enum {
  // 创建和删除池直接影响池的生命周期。
  POOL_OP_CREATE			= 0x01,
  POOL_OP_DELETE			= 0x02,
  POOL_OP_AUID_CHANGE			= 0x03,
  // 具名池快照与下面单独分配编号的快照分开处理。
  POOL_OP_CREATE_SNAP			= 0x11,
  POOL_OP_DELETE_SNAP			= 0x12,
  // 非托管模式由上层维护快照上下文。
  POOL_OP_CREATE_UNMANAGED_SNAP		= 0x21,
  POOL_OP_DELETE_UNMANAGED_SNAP		= 0x22,
};

// 旧监视器请求共用版本和会话关联信息。
struct ceph_mon_request_header {
	// 表示请求方已掌握的版本。
	__le64 have_version;
	// 记录请求会话所属的监视器。
	__le16 session_mon;
	// 在对应监视器会话内标识本次事务。
	__le64 session_mon_tid;
} __attribute__ ((packed));

// 容量查询以集群标识限定目标。
struct ceph_mon_statfs {
	// 沿用监视器请求的版本与会话字段。
	struct ceph_mon_request_header monhdr;
	// 接收方可核对请求是否属于本集群。
	struct ceph_fsid fsid;
} __attribute__ ((packed));

// 空间和对象数采用不同计量单位。
struct ceph_statfs {
	// 总量、已用和可用空间均以一千零二十四字节为单位。
	__le64 kb, kb_used, kb_avail;
	// 对象个数独立计量，不能从空间占用推算。
	__le64 num_objects;
} __attribute__ ((packed));

// 容量应答把统计结果与所属集群及版本绑定。
struct ceph_mon_statfs_reply {
	// 对应查询所针对的集群。
	struct ceph_fsid fsid;
	// 标识这份统计所关联的版本。
	__le64 version;
	// 固定结构内直接携带空间与对象计数。
	struct ceph_statfs st;
} __attribute__ ((packed));

const char *ceph_pool_op_name(int op);

// 旧池操作头用操作码决定名称和快照号的含义。
struct ceph_mon_poolop {
	// 保留原监视器会话信息。
	struct ceph_mon_request_header monhdr;
	// 限定操作所在集群。
	struct ceph_fsid fsid;
	// 标识要修改的池。
	__le32 pool;
	// 选择创建、删除或快照管理分支。
	__le32 op;
	// 旧所有者字段已废弃，仍占原有字节。
	__le64 __old_auid;  // obsolete
	// 针对特定快照时提供其编号。
	__le64 snapid;
	// 指明后续名称占用的字节数。
	__le32 name_len;
} __attribute__ ((packed));

// 池操作回复允许附加变长结果。
struct ceph_mon_poolop_reply {
	// 会话事务信息用于匹配请求。
	struct ceph_mon_request_header monhdr;
	// 回复所属集群的标识。
	struct ceph_fsid fsid;
	// 先检查操作结果，再解释可能附带的数据。
	__le32 reply_code;
	// 对应操作关联的地图时期。
	__le32 epoch;
	// 指示固定头之后是否还有返回数据。
	char has_data;
	// 零长数组只标出数据起点，不分配负载空间。
	char data[0];
} __attribute__ ((packed));

// 非托管快照的返回体只保存分配的编号。
struct ceph_mon_unmanaged_snap {
	// 调用者用该编号更新自己的快照上下文。
	__le64 snapid;
} __attribute__ ((packed));

// 请求从指定时期开始获取对象存储地图。
struct ceph_osd_getmap {
	// 携带请求方已有版本和事务信息。
	struct ceph_mon_request_header monhdr;
	// 将地图请求限定在指定集群。
	struct ceph_fsid fsid;
	// 需要的起始地图时期。
	__le32 start;
} __attribute__ ((packed));

// 元数据地图请求沿用公共头中的已有版本。
struct ceph_mds_getmap {
	// 提供会话和版本信息。
	struct ceph_mon_request_header monhdr;
	// 标识要查询的集群。
	struct ceph_fsid fsid;
} __attribute__ ((packed));

// 旧挂载请求仅封装公共监视器请求头。
struct ceph_client_mount {
	struct ceph_mon_request_header monhdr;
} __attribute__ ((packed));

// 只需要一次更新时设置此位，持续订阅不设置。
#define CEPH_SUBSCRIBE_ONETIME    1  /* i want only 1 update after have */

// 每个订阅主题单独维护起始版本和更新方式。
struct ceph_mon_subscribe_item {
	// 指定希望接收的起始版本。
	__le64 start;
	// 按位选择是否在一次更新后结束订阅。
	__u8 flags;
} __attribute__ ((packed));

// 订阅确认携带续订所需的期限和集群身份。
struct ceph_mon_subscribe_ack {
	// 按秒计的订阅有效期，区别于目录租约的毫秒单位。
	__le32 duration;         /* seconds */
	// 确认所属的集群。
	struct ceph_fsid fsid;
} __attribute__ ((packed));

/*
 * mdsmap flags
 */
// 禁止备用进程加入与拒绝客户端会话是两个独立开关。
#define CEPH_MDSMAP_NOT_JOINABLE                 (1<<0)  /* standbys cannot join */
#define CEPH_MDSMAP_DOWN                         (CEPH_MDSMAP_NOT_JOINABLE) /* backwards compat */
// 允许创建快照与允许多活环境的快照分别控制。
#define CEPH_MDSMAP_ALLOW_SNAPS                  (1<<1)  /* cluster allowed to create snapshots */
/* deprecated #define CEPH_MDSMAP_ALLOW_MULTIMDS (1<<2) cluster allowed to have >1 active MDS */
/* deprecated #define CEPH_MDSMAP_ALLOW_DIRFRAGS (1<<3) cluster allowed to fragment directories */
#define CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS	     (1<<4)  /* cluster alllowed to enable MULTIMDS
                                                            and SNAPS at the same time */
// 备用跟随日志和拒绝新会话各有开关。
#define CEPH_MDSMAP_ALLOW_STANDBY_REPLAY         (1<<5)  /* cluster alllowed to enable MULTIMDS */
#define CEPH_MDSMAP_REFUSE_CLIENT_SESSION        (1<<6)  /* cluster allowed to refuse client session
                                                            request */
// 可限制使用为其他文件系统准备的备用进程。
#define CEPH_MDSMAP_REFUSE_STANDBY_FOR_ANOTHER_FS (1<<7) /* fs is forbidden to use standby
                                                            for another fs */
#define CEPH_MDSMAP_BALANCE_AUTOMATE             (1<<8)  /* automate metadata balancing */
// 默认组合只包含快照和多活快照许可。
#define CEPH_MDSMAP_DEFAULTS (CEPH_MDSMAP_ALLOW_SNAPS | \
			      CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS)

/*
 * mds states
 *   > 0 -> in
 *  <= 0 -> out
 */
// 从未存在的服务编号与已经有序停止的编号状态不同。
#define CEPH_MDS_STATE_DNE          0  /* down, does not exist. */
#define CEPH_MDS_STATE_STOPPED     -1  /* down, once existed, but no subtrees.
					  empty log. */
// 启动通告后可成为备用进程，也可获派新建或恢复已有服务。
#define CEPH_MDS_STATE_BOOT        -4  /* up, boot announcement. */
#define CEPH_MDS_STATE_STANDBY     -5  /* up, idle.  waiting for assignment. */
#define CEPH_MDS_STATE_CREATING    -6  /* up, creating MDS instance. */
#define CEPH_MDS_STATE_STARTING    -7  /* up, starting previously stopped mds */
// 备用重放跟随活动端日志，尚未接管客户端请求。
#define CEPH_MDS_STATE_STANDBY_REPLAY -8 /* up, tailing active node's journal */
#define CEPH_MDS_STATE_REPLAYONCE   -9 /* Legacy, unused */
#define CEPH_MDS_STATE_NULL         -10

// 接管后先重放本地日志，再与其他服务协调跨节点操作。
#define CEPH_MDS_STATE_REPLAY       8  /* up, replaying journal. */
#define CEPH_MDS_STATE_RESOLVE      9  /* up, disambiguating distributed
					  operations (import, rename, etc.) */
// 客户端重连、分布式缓存重建与客户端请求重放是不同阶段。
#define CEPH_MDS_STATE_RECONNECT    10 /* up, reconnect to clients */
#define CEPH_MDS_STATE_REJOIN       11 /* up, rejoining distributed cache */
#define CEPH_MDS_STATE_CLIENTREPLAY 12 /* up, replaying client operations */
// 正常服务、停机迁出和损坏待修复不能按数值大小判断可用性。
#define CEPH_MDS_STATE_ACTIVE       13 /* up, active */
#define CEPH_MDS_STATE_STOPPING     14 /* up, but exporting metadata */
#define CEPH_MDS_STATE_DAMAGED      15 /* rank not replayable, need repair */

extern const char *ceph_mds_state_name(int s);


/*
 * metadata lock types.
 *  - these are bitmasks.. we can compose them
 *  - they also define the lock ordering by the MDS
 *  - a few of these are internal to the mds
 */
// 目录项内容与目录项版本占据独立锁位，排在索引节点锁之前。
#define CEPH_LOCK_DN          (1 << 0)
#define CEPH_LOCK_DVERSION    (1 << 1)
// 索引节点锁从静默控制开始，快照与目录策略另有锁位。
#define CEPH_LOCK_IQUIESCE    (1 << 4)  /* mds internal */
#define CEPH_LOCK_ISNAP       (1 << 5)  /* snapshot lock. MDS internal */
#define CEPH_LOCK_IPOLICY     (1 << 6)  /* policy lock on dirs. MDS internal */
// 文件状态、递归统计与目录分片树可以分别协调。
#define CEPH_LOCK_IFILE       (1 << 7)
#define CEPH_LOCK_INEST       (1 << 8)  /* mds internal */
#define CEPH_LOCK_IDFT        (1 << 9)  /* dir frag tree */
// 权属、链接计数、扩展属性分别对应不同缓存权限。
#define CEPH_LOCK_IAUTH       (1 << 10)
#define CEPH_LOCK_ILINK       (1 << 11)
#define CEPH_LOCK_IXATTR      (1 << 12)
// 文件建议锁状态与节点版本锁分开，位号也参与元数据锁排序。
#define CEPH_LOCK_IFLOCK      (1 << 13)  /* advisory file locks */
#define CEPH_LOCK_IVERSION    (1 << 14)  /* mds internal */

// 首尾常量圈定单个索引节点锁的类型范围。
#define CEPH_LOCK_IFIRST      CEPH_LOCK_IQUIESCE
#define CEPH_LOCK_ILAST       CEPH_LOCK_IVERSION

// 供锁管理器按单个类型选择索引节点或目录项路径。
static inline bool is_inode_lock(int l) {
  // 只比较数值上下界，不验证输入是否仅有一位置位。
  return (CEPH_LOCK_IFIRST <= l && l <= CEPH_LOCK_ILAST);
}


/* client_session ops */
// 会话请求和确认共用操作字段，按枚举顺序确定线值。
enum {
	// 打开与关闭都由请求和对端确认组成。
	CEPH_SESSION_REQUEST_OPEN,
	CEPH_SESSION_OPEN,
	CEPH_SESSION_REQUEST_CLOSE,
	CEPH_SESSION_CLOSE,
	// 续期请求和回复配对，过期通知另行标识。
	CEPH_SESSION_REQUEST_RENEWCAPS,
	CEPH_SESSION_RENEWCAPS,
	CEPH_SESSION_STALE,
	// 回收缓存状态与要求冲刷在途消息分开处理。
	CEPH_SESSION_RECALL_STATE,
	CEPH_SESSION_FLUSHMSG,
	// 消息冲刷确认不等于元数据日志已落盘。
	CEPH_SESSION_FLUSHMSG_ACK,
	// 服务端可要求现有会话转入只读。
	CEPH_SESSION_FORCE_RO,
    // A response to REQUEST_OPEN indicating that the client should
    // permanently desist from contacting the MDS
	// 永久拒绝区别于可重试的临时断连。
	CEPH_SESSION_REJECT,
        // 请求服务端冲刷元数据日志。
        CEPH_SESSION_REQUEST_FLUSH_MDLOG
};

// flags for state reclaim
// 回收状态时可要求重置旧状态。
#define CEPH_RECLAIM_RESET	1

extern const char *ceph_session_op_name(int op);

// 同一头部承载会话控制、续期和缓存回收请求。
struct ceph_mds_session_head {
	// 根据会话操作码解释下面的序号与额度。
	__le32 op;
	// 关联相应会话操作的请求和回复。
	__le64 seq;
	// 随会话消息传递的时间戳。
	struct ceph_timespec stamp;
	// 回收状态时分别限制权限和租约数量。
	__le32 max_caps, max_leases;
} __attribute__ ((packed));

/* client_request */
/*
 * metadata ops.
 *  & 0x001000 -> write op
 *  & 0x010000 -> follow symlink (e.g. stat(), not lstat()).
 &  & 0x100000 -> use weird ino/path trace
 */
// 该位用于操作分类，不能单凭名字判断是否带写位。
#define CEPH_MDS_OP_WRITE        0x001000
// 操作码决定路径参数以及请求联合体的有效成员。
enum {
	// 查找可从名称、散列、父节点或节点号等不同线索进入。
	CEPH_MDS_OP_LOOKUP     = 0x00100,
	CEPH_MDS_OP_GETATTR    = 0x00101,
	CEPH_MDS_OP_LOOKUPHASH = 0x00102,
	CEPH_MDS_OP_LOOKUPPARENT = 0x00103,
	CEPH_MDS_OP_LOOKUPINO  = 0x00104,
	CEPH_MDS_OP_LOOKUPNAME = 0x00105,
	CEPH_MDS_OP_GETVXATTR  = 0x00106,
	CEPH_MDS_OP_DUMMY = 0x00107,

	// 修改扩展属性、布局与普通属性使用不同参数分支。
	CEPH_MDS_OP_SETXATTR   = 0x01105,
	CEPH_MDS_OP_RMXATTR    = 0x01106,
	CEPH_MDS_OP_SETLAYOUT  = 0x01107,
	CEPH_MDS_OP_SETATTR    = 0x01108,
	// 查询锁与变更锁分别编码，后者可要求等待冲突解除。
	CEPH_MDS_OP_SETFILELOCK= 0x01109,
	CEPH_MDS_OP_GETFILELOCK= 0x00110,
	CEPH_MDS_OP_SETDIRLAYOUT=0x0110a,

	// 建立新节点和为已有节点增加硬链接需要区别对待。
	CEPH_MDS_OP_MKNOD      = 0x01201,
	CEPH_MDS_OP_LINK       = 0x01202,
	CEPH_MDS_OP_UNLINK     = 0x01203,
	// 重命名涉及源与目标路径，目录增删和符号链接各有独立操作。
	CEPH_MDS_OP_RENAME     = 0x01204,
	CEPH_MDS_OP_MKDIR      = 0x01220,
	CEPH_MDS_OP_RMDIR      = 0x01221,
	CEPH_MDS_OP_SYMLINK    = 0x01222,

	// 创建与打开分开编号，打开是否截断还要检查打开标志。
	CEPH_MDS_OP_CREATE     = 0x01301,
	CEPH_MDS_OP_OPEN       = 0x00302,
	// 目录枚举按分片和续读位置分批返回。
	CEPH_MDS_OP_READDIR    = 0x00305,

	// 快照名查找、创建、删除、列举和改名独立于普通目录项操作。
	CEPH_MDS_OP_LOOKUPSNAP = 0x00400,
	CEPH_MDS_OP_MKSNAP     = 0x01400,
	CEPH_MDS_OP_RMSNAP     = 0x01401,
	CEPH_MDS_OP_LSSNAP     = 0x00402,
	CEPH_MDS_OP_RENAMESNAP = 0x01403,
	// 目录差异和文件块差异使用不同的续扫参数。
	CEPH_MDS_OP_READDIR_SNAPDIFF   = 0x01404,
	CEPH_MDS_OP_FILE_BLOCKDIFF = 0x01405,
	CEPH_MDS_OP_SNAP_METADATA = 0x1406,

	// internal op
	// 分片和迁出属于服务内部操作。
	CEPH_MDS_OP_FRAGMENTDIR= 0x01500,
	CEPH_MDS_OP_EXPORTDIR  = 0x01501,
	CEPH_MDS_OP_FLUSH      = 0x01502,
	CEPH_MDS_OP_ENQUEUE_SCRUB  = 0x01503,
	CEPH_MDS_OP_REPAIR_FRAGSTATS = 0x01504,
	CEPH_MDS_OP_REPAIR_INODESTATS = 0x01505,
	CEPH_MDS_OP_RDLOCK_FRAGSSTATS = 0x01507,
	// 路径静默与单节点静默作用范围不同。
	CEPH_MDS_OP_QUIESCE_PATH = 0x01508,
	CEPH_MDS_OP_QUIESCE_INODE = 0x01509,
	CEPH_MDS_OP_LOCK_PATH = 0x0150a,
	// 取消内联和隔离任务有各自的内部请求类型。
	CEPH_MDS_OP_UNINLINE_DATA = 0x0150b,
	CEPH_MDS_OP_QUARANTINEDIR_AUTH = 0x0150c,
	CEPH_MDS_OP_QUARANTINE_INODE = 0x0150e,
	CEPH_MDS_OP_QUARANTINEDIR_WORK = 0x0150f
};

// 只识别可能新建节点的四类操作，硬链接复用已有节点号。
#define IS_CEPH_MDS_OP_NEWINODE(op) (op == CEPH_MDS_OP_CREATE     || \
				     op == CEPH_MDS_OP_MKNOD      || \
				     op == CEPH_MDS_OP_MKDIR      || \
				     op == CEPH_MDS_OP_SYMLINK)

extern const char *ceph_mds_op_name(int op);

// setattr mask is an int
// 设置掩码区分未提供字段和显式写零，也可请求取当前时间或清除特殊权限位。
#ifndef CEPH_SETATTR_MODE
#define CEPH_SETATTR_MODE		(1 << 0)
#define CEPH_SETATTR_UID		(1 << 1)
#define CEPH_SETATTR_GID		(1 << 2)
#define CEPH_SETATTR_MTIME		(1 << 3)
#define CEPH_SETATTR_ATIME		(1 << 4)
#define CEPH_SETATTR_SIZE		(1 << 5)
#define CEPH_SETATTR_CTIME		(1 << 6)
#define CEPH_SETATTR_MTIME_NOW		(1 << 7)
#define CEPH_SETATTR_ATIME_NOW		(1 << 8)
#define CEPH_SETATTR_BTIME		(1 << 9)
#define CEPH_SETATTR_KILL_SGUID		(1 << 10)
#define CEPH_SETATTR_FSCRYPT_AUTH	(1 << 11)
#define CEPH_SETATTR_FSCRYPT_FILE	(1 << 12)
#define CEPH_SETATTR_KILL_SUID		(1 << 13)
#define CEPH_SETATTR_KILL_SGID		(1 << 14)
#endif

// attr mask bits in an int
// 快照差异比较使用自己的字段掩码，不能复用属性更新位号。
#ifndef CEPH_SNAPDIFF_MODE
#define CEPH_SNAPDIFF_MODE		(1 << 0)
#define CEPH_SNAPDIFF_UID		(1 << 1)
#define CEPH_SNAPDIFF_GID		(1 << 2)
#define CEPH_SNAPDIFF_SIZE		(1 << 3)
#define CEPH_SNAPDIFF_NLINK		(1 << 4)
#define CEPH_SNAPDIFF_MTIME		(1 << 5)
#define CEPH_SNAPDIFF_ATIME		(1 << 6)
#define CEPH_SNAPDIFF_CTIME		(1 << 7)
#define CEPH_SNAPDIFF_BTIME		(1 << 8)
#endif

/*
 * open request flags
 */
// 协议只读模式为零，需按访问模式掩码比较，不能测试某个只读位。
#define CEPH_O_RDONLY          00000000
#define CEPH_O_WRONLY          00000001
#define CEPH_O_RDWR            00000002
// 创建、排他和截断可与访问模式组合，目录与不跟随链接另设限制。
#define CEPH_O_CREAT           00000100
#define CEPH_O_EXCL            00000200
#define CEPH_O_TRUNC           00001000
#define CEPH_O_LAZY            00020000
#define CEPH_O_DIRECTORY       00200000
#define CEPH_O_NOFOLLOW        00400000

// 将平台打开标志转换为固定协议位值后再发送。
int ceph_flags_sys2wire(int flags);

/*
 * Ceph setxattr request flags.
 */
// 只创建与只替换对属性是否已存在有相反要求。
#define CEPH_XATTR_CREATE  (1 << 0)
#define CEPH_XATTR_REPLACE (1 << 1)
// 两个高位用于区分删除语义，不能作为普通属性值解释。
#define CEPH_XATTR_REMOVE2 (1 << 30)
#define CEPH_XATTR_REMOVE  (1 << 31)

/*
 * readdir/readdir_snapdiff request flags;
 */
// 请求端据此声明能解释回复中的组合标志。
#define CEPH_READDIR_REPLY_BITFLAGS	(1<<0)

/*
 * readdir/readdir_snapdiff reply flags.
 */
// 读到当前片末尾不代表从片首读完了整个片。
#define CEPH_READDIR_FRAG_END		(1<<0)
// 服务端在本批同时覆盖片首和片尾时设置完整标志。
#define CEPH_READDIR_FRAG_COMPLETE	(1<<8)
// 按散列排序时可结合最后名称或显式散列偏移继续读取。
#define CEPH_READDIR_HASH_ORDER		(1<<9)
#define CEPH_READDIR_OFFSET_HASH       (1<<10)

/* Note that this is embedded wthin ceph_mds_request_head_legacy. */
// 旧参数区与新头共享前缀，必须由操作码选择一种布局解释。
union ceph_mds_request_args_legacy {
	struct {
		// 属性查询按所需权限掩码选择需要刷新的信息。
		__le32 mask;                 /* CEPH_CAP_* */
	} __attribute__ ((packed)) getattr;
	// 旧属性更新没有创建时间字段。
	struct {
		// 文件模式和所属用户、组各由掩码决定是否更新。
		__le32 mode;
		__le32 uid;
		__le32 gid;
		// 修改和访问时间各占一个协议时间戳。
		struct ceph_timespec mtime;
		struct ceph_timespec atime;
		// 截断同时携带目标与原有字节数。
		__le64 size, old_size;       /* old_size needed by truncate */
		// 只接受掩码明确选中的字段。
		__le32 mask;                 /* CEPH_SETATTR_* */
	} __attribute__ ((packed)) setattr;
	// 旧目录枚举按片定位，并以条目和字节两种预算限制回复。
	struct {
		// 目标片由前缀长度和起始值编码。
		__le32 frag;                 /* which dir fragment */
		// 限制本次返回的目录项数量。
		__le32 max_entries;          /* how many dentries to grab */
		// 限制回复字节量，长名称也会消耗预算。
		__le32 max_bytes;
		// 标记客户端可识别的枚举回复方式。
		__le16 flags;
               // 在按散列排序的目录中提供续读位置。
               __le32 offset_hash;
	} __attribute__ ((packed)) readdir;
	// 创建设备节点需要同时给出类型权限和设备号。
	struct {
		__le32 mode;
		__le32 rdev;
	} __attribute__ ((packed)) mknod;
	// 创建目录只需传入目录模式。
	struct {
		__le32 mode;
	} __attribute__ ((packed)) mkdir;
	// 打开和创建共用此区，创建布局与截断参数按标志取用。
	struct {
		// 打开选项采用协议位值。
		__le32 flags;
		// 新建文件时应用的模式。
		__le32 mode;
		// 条带单元按字节指定，条带数决定一轮跨越多少对象。
		__le32 stripe_unit;          /* layout for newly created file */
		__le32 stripe_count;         /* ... */
		// 指定每个对象的字节容量。
		__le32 object_size;
		// 仅在对端支持创建时指定池且池号按有符号解释非负时才采用它。
		__le32 pool;                 /* if >= 0 and CREATEPOOLID feature */
		// 表示希望随打开取得的权限。
		__le32 mask;                 /* CEPH_CAP_* */
		// 截断时保留原文件的字节大小。
		__le64 old_size;             /* if O_TRUNC */
	} __attribute__ ((packed)) open;
	// 扩展属性还可用于修改布局。
	struct {
		// 指定创建、替换或删除要求。
		__le32 flags;
		// 设置布局时携带池信息所依据的地图时期。
		__le32 osdmap_epoch; 	    /* use for set file/dir layout */
	} __attribute__ ((packed)) setxattr;
	// 直接设置布局使用旧定长文件布局。
	struct {
		struct ceph_file_layout layout;
	} __attribute__ ((packed)) setlayout;
	// 文件锁请求区分锁规则、冲突类型和等待策略。
	struct {
		// 选择记录锁或整文件锁规则。
		__u8 rule; /* currently fcntl or flock */
		// 共享、独占与解除锁使用不同类型。
		__u8 type; /* shared, exclusive, remove*/
		// 锁所有者标识与进程号独立传递。
		__le64 owner; /* who requests/holds the lock */
		__le64 pid; /* process id requesting the lock */
		// 范围从指定字节偏移起算，长度为零表示延伸到文件末尾以后。
		__le64 start; /* initial location to lock */
		__le64 length; /* num bytes to lock from start */
		// 非零表示冲突时允许等待。
		__u8 wait; /* will caller wait for lock to become available? */
	} __attribute__ ((packed)) filelock_change;
} __attribute__ ((packed));

// 重放标志让服务端能将本次请求与原操作关联。
#define CEPH_MDS_FLAG_REPLAY        1  /* this is a replayed op */
// 要求返回目录项与异步发送是独立标志。
#define CEPH_MDS_FLAG_WANT_DENTRY   2  /* want dentry in reply */
#define CEPH_MDS_FLAG_ASYNC         4  /* request is async */

// 旧头从最早在途事务号开始，不含新头起始的版本字段。
struct ceph_mds_request_head_legacy {
	// 服务端可据此清理早于该事务号的已完成请求记录。
	__le64 oldest_client_tid;
	// 客户端路由请求时所见的元数据地图版本。
	__le32 mdsmap_epoch;           /* on client */
	// 标识重放、目录项需求和异步请求。
	__le32 flags;                  /* CEPH_MDS_FLAG_* */
	// 旧重试和转发次数各只有八位。
	__u8 num_retry, num_fwd;       /* count retry, fwd attempts */
	// 指示随请求携带多少条权限或租约释放记录。
	__le16 num_releases;           /* # include cap/lease release records */
	// 决定末尾参数区的解释方式。
	__le32 op;                     /* mds op code */
	// 旧协议缺少独立所有者字段，接收端会沿用调用者身份。
	__le32 caller_uid, caller_gid;
	// 重放创建操作时可指定已经分配的节点号。
	__le64 ino;                    /* use this ino for openc, mkdir, mknod,
					  etc. (if replaying) */
	// 按旧联合体大小结束固定头，后面才是路径等变长信息。
	union ceph_mds_request_args_legacy args;
} __attribute__ ((packed));

/*
 * Note that this is embedded wthin ceph_mds_request_head. Also, compatibility
 * with the ceph_mds_request_args_legacy must be maintained!
 */
// 扩展参数区保留旧成员偏移，新增字段不能改变旧头复制所依赖的前缀。
union ceph_mds_request_args {
	struct {
		// 查询掩码使用缓存权限位选择属性组。
		__le32 mask;                 /* CEPH_CAP_* */
	} __attribute__ ((packed)) getattr;
	// 属性修改按掩码取值，新格式末尾增加创建时间。
	struct {
		// 分别提供目标模式、用户号和组号。
		__le32 mode;
		__le32 uid;
		__le32 gid;
		// 修改时间与访问时间可以独立更新。
		struct ceph_timespec mtime;
		struct ceph_timespec atime;
		// 新旧大小均以字节计，截断需知道此前范围。
		__le64 size, old_size;       /* old_size needed by truncate */
		// 字段未被选中时，即便对应值非零也不表示请求更新。
		__le32 mask;                 /* CEPH_SETATTR_* */
		// 旧请求缺少该时间，消息层转换时会清除对应掩码位。
		struct ceph_timespec btime;
	} __attribute__ ((packed)) setattr;
	// 普通目录枚举与快照差异枚举共用相同布局的起始字段。
	struct {
		// 选定本次读取的目录分片。
		__le32 frag;                 /* which dir fragment */
		// 请求允许返回的目录项数量。
		__le32 max_entries;          /* how many dentries to grab */
		// 按字节限制本次结果规模。
		__le32 max_bytes;
		// 声明能够接收的目录枚举标志。
		__le16 flags;
               // 无上一条名称时可用散列位置续读。
               __le32 offset_hash;
	} __attribute__ ((packed)) readdir;
	// 新建特殊节点时模式指明类型，设备号指明具体设备。
	struct {
		__le32 mode;
		__le32 rdev;
	} __attribute__ ((packed)) mknod;
	// 目录创建按给定模式申请权限。
	struct {
		__le32 mode;
	} __attribute__ ((packed)) mkdir;
	// 打开已有文件与指定新文件布局共用这个成员。
	struct {
		// 访问模式和截断等选项按协议解释。
		__le32 flags;
		// 创建时采用的文件模式。
		__le32 mode;
		// 每个条带单元的字节长度。
		__le32 stripe_unit;          /* layout for newly created file */
		// 一轮条带的对象数量。
		__le32 stripe_count;         /* ... */
		// 达到该字节数后切换对象组。
		__le32 object_size;
		// 显式指定池还要求对端支持该能力，服务端地图落后时须等地图更新再重试。
		__le32 pool;                 /* if >= 0 and CREATEPOOLID feature */
		// 随打开请求的权限掩码。
		__le32 mask;                 /* CEPH_CAP_* */
		// 请求截断时提供旧文件长度。
		__le64 old_size;             /* if O_TRUNC */
	} __attribute__ ((packed)) open;
	// 通过扩展属性设置布局时需要核对地图新旧。
	struct {
		// 属性存在性约束与删除标志。
		__le32 flags;
		// 客户端据以选择布局的对象存储地图时期。
		__le32 osdmap_epoch; 	    /* use for set file/dir layout */
	} __attribute__ ((packed)) setxattr;
	// 直接设置布局仍内嵌旧结构，不能在这里追加命名空间。
	struct {
		struct ceph_file_layout layout;
	} __attribute__ ((packed)) setlayout;
	// 加锁、查询和中断等待用规则和类型共同区分。
	struct {
		// 区分记录锁、整文件锁及相应中断操作。
		__u8 rule; /* currently fcntl or flock */
		// 指示共享、排他或解锁。
		__u8 type; /* shared, exclusive, remove*/
		// 所有者用于判断锁归属，进程号另行保留。
		__le64 owner; /* who requests/holds the lock */
		__le64 pid; /* process id requesting the lock */
		// 起点是文件内的字节偏移。
		__le64 start; /* initial location to lock */
		// 零长度表示从起点往后的全部范围。
		__le64 length; /* num bytes to lock from start */
		// 是否允许等待只影响冲突处理，不改变锁类型。
		__u8 wait; /* will caller wait for lock to become available? */
	} __attribute__ ((packed)) filelock_change;
	// 按节点编号查找时可提供父目录与名称散列线索。
	struct {
		// 指定期望取得的权限集合。
		__le32 mask;                 /* CEPH_CAP_* */
		// 限定要查找的快照视图。
		__le64 snapid;
		// 提供父目录节点编号。
		__le64 parent;
		// 用目录项名称散列缩小候选分片范围。
		__le32 hash;
	} __attribute__ ((packed)) lookupino;
	// 快照差异在普通分片枚举位置之外还需指定另一视图。
	struct {
		// 当前比较的目录片。
		__le32 frag;                 /* which dir fragment */
		// 本批差异的条目上限。
		__le32 max_entries;          /* how many dentries to grab */
		// 限制本批编码结果的字节量。
		__le32 max_bytes;
		// 选择目录枚举的回复方式。
		__le16 flags;
                // 按散列续读时沿用上次位置。
                __le32 offset_hash;
		// 与当前视图比较的另一快照号。
		__le64 snap_other;
		// 选择差异比较关注的属性，位号取自快照差异掩码。
		__le32 mask;                 /*CEPH_SNAPDIFF_*/
	} __attribute__ ((packed)) snapdiff;
        // 文件块差异按数据对象批次推进。
        struct {
                // latest scan "pointer"
                // 当前位置是对象序号，不能当成文件字节偏移。
                __le64 scan_idx;
                // how many data objects to scan in one invocation (capped by the mds).
                // 限制本轮要扫描的对象数量，服务端仍可进一步收紧。
                __le64 max_objects;
        } __attribute__ ((packed)) blockdiff;
} __attribute__ ((packed));

// 该版本只描述嵌入请求头，外层消息另有版本。
#define CEPH_MDS_REQUEST_HEAD_VERSION	3

/*
 * Note that any change to this structure must ensure that it is compatible
 * with ceph_mds_request_head_legacy.
 */
// 新头在公共前缀前加版本，尾部按版本扩展计数和所有者。
struct ceph_mds_request_head {
	// 版本一仅用窄计数，版本二增加宽计数，版本三增加总长和所有者。
	__le16 version;
	// 旧头从此字段开始对齐，客户端用它标明最早在途请求。
	__le64 oldest_client_tid;
	// 记录选择目标服务时看到的地图时期。
	__le32 mdsmap_epoch;           /* on client */
	// 组合重放、异步和回复内容要求。
	__le32 flags;                  /* CEPH_MDS_FLAG_* */
	// 新编码器仍将宽计数的低八位写到兼容位置。
	__u8 num_retry, num_fwd;       /* legacy count retry and fwd attempts */
	// 统计释放记录条数，名称长度另存于各记录。
	__le16 num_releases;           /* # include cap/lease release records */
	// 选择参数联合体分支。
	__le32 op;                     /* mds op code */
	// 发起操作的身份可与新节点所有者不同。
	__le32 caller_uid, caller_gid;
	// 创建被重放时沿用原节点编号。
	__le64 ino;                    /* use this ino for openc, mkdir, mknod,
					  etc. (if replaying) */
	// 参数区按完整联合体大小复制，实际有效内容由操作码决定。
	union ceph_mds_request_args args;

	// 宽重试计数避免八位计数回绕后丢失高位。
	__le32 ext_num_retry;          /* new count retry attempts */
	// 转发次数独立于客户端重试次数。
	__le32 ext_num_fwd;            /* new count fwd attempts */

	// 从头部起点计算总字节数，接收端用它跳过未知尾字段。
	__le32 struct_len;             /* to store size of struct ceph_mds_request_head */
	// 创建节点时单独指定归属，旧版本解码时回退到调用者。
	__le32 owner_uid, owner_gid;   /* used for OPs which create inodes */
} __attribute__ ((packed));

// 按头版本选择扩展字段，版本三起写入结构总长。
void encode(const struct ceph_mds_request_head& h, ceph::buffer::list& bl);
// 已读位置超过声明末尾时抛出格式异常，未到末尾则跳过未知字段。
void decode(struct ceph_mds_request_head& h, ceph::buffer::list::const_iterator& bl);

/* cap/lease release record */
// 将不再需要的权限或目录项租约随下一次请求归还。
struct ceph_mds_request_release {
	// 节点号和权限编号共同定位本次归还的授权。
	__le64 ino, cap_id;            /* ino and unique cap id */
	// 分别报告调整后的持有位和仍期望取得的位。
	__le32 caps, wanted;           /* new issued, wanted */
	// 当前序号、发放序号和迁移序号用于识别过时释放。
	__le32 seq, issue_seq, mseq;
	// 归还目录项租约时携带对应租约序号。
	__le32 dname_seq;              /* if releasing a dentry lease, a */
	// 后续名称按此字节数读取，不再带独立长度前缀。
	__le32 dname_len;              /* string follows. */
} __attribute__ ((packed));

// 把旧请求头导入新结构，新增字段由外层解码器补齐。
static inline void
copy_from_legacy_head(struct ceph_mds_request_head *head,
			struct ceph_mds_request_head_legacy *legacy)
{
	// 跳过新头开头的版本字段，定位布局与旧头一致的起点。
	struct ceph_mds_request_head_legacy *embedded_legacy =
		(struct ceph_mds_request_head_legacy *)&head->oldest_client_tid;
	// 只写旧结构覆盖的字节，不能据此认为扩展计数已经初始化。
	*embedded_legacy = *legacy;
}

// 向旧对端发送时只提取公共部分。
static inline void
copy_to_legacy_head(struct ceph_mds_request_head_legacy *legacy,
			struct ceph_mds_request_head *head)
{
	// 从最早事务号开始取旧视图，排除前置版本字段。
	struct ceph_mds_request_head_legacy *embedded_legacy =
		(struct ceph_mds_request_head_legacy *)&head->oldest_client_tid;
	// 复制在旧参数区末尾停止，不会自动把扩展计数转换到旧字段。
	*legacy = *embedded_legacy;
}

/* client reply */
// 客户端先按消息事务号找到在途请求，再按这里的提交标志决定能否注销。
struct ceph_mds_reply_head {
	// 结果在线上占四字节，由回复消息按错误码语义解释。
	using code_t = __le32;
	// 标明原请求的操作类型。
	__le32 op;
	// the result field is interpreted by MClientReply message as errorcode32_t
	// 业务成功与否独立于下方安全提交状态。
	code_t result;
	// 应答端处理请求时的元数据地图时期。
	__le32 mdsmap_epoch;
	// 非安全回复也可首次唤醒调用者，安全回复才结束在途跟踪并通知提交等待者。
	__u8 safe;                     /* true if committed to disk */
	// 分别指明后续轨迹中是否包含目录项和目标节点记录。
	__u8 is_dentry, is_target;     /* true if dentry, target inode records
					  are included with reply */
} __attribute__ ((packed));

/* one for each node split */
// 用一次分裂的父片和新增位数描述分片树变化。
struct ceph_frag_tree_split {
	// 被细分的原前缀。
	__le32 frag;                   /* this frag splits... */
	// 每增加一位，直接子范围数量翻倍。
	__le32 by;                     /* ...by this many bits */
} __attribute__ ((packed));

// 树头后紧跟定长分裂记录，叶片可由这些记录推导。
struct ceph_frag_tree_head {
	// 数量按分裂点计，不是最终叶片数。
	__le32 nsplits;                /* num ceph_frag_tree_split records */
	// 柔性数组从头部末尾开始，不包含单独指针。
	struct ceph_frag_tree_split splits[];
} __attribute__ ((packed));

/* capability issue, for bundling with mds reply */
// 随节点回复授予缓存权限，客户端据此更新本地授权。
struct ceph_mds_reply_cap {
	// 已授予位与客户端期望位可能不同。
	__le32 caps, wanted;           /* caps issued, wanted */
	// 标识这一份授权，后续归还时需带回。
	__le64 cap_id;
	// 权限序号和迁移序号分别跟踪更新与跨服务转移。
	__le32 seq, mseq;
	// 标出该节点使用的快照域。
	__le64 realm;                  /* snap realm */
	// 标明权威来源或请求客户端释放授权。
	__u8 flags;                    /* CEPH_CAP_FLAG_* */
} __attribute__ ((packed));

// 权威标志用于识别负责该节点的服务端。
#define CEPH_CAP_FLAG_AUTH	(1 << 0)	/* cap is issued by auth mds */
#define CEPH_CAP_FLAG_RELEASE	(1 << 1)        /* ask client to release the cap */

/* reply_lease follows dname, and reply_inode */
// 目录项租约按类型、有效期和序号授予。
struct ceph_mds_reply_lease {
	// 选择本次租约覆盖的内容。
	__le16 mask;            /* lease type(s) */
	// 租期以毫秒计，不能按会话订阅的秒数解释。
	__le32 duration_ms;     /* lease duration */
	// 续期和撤销时用序号区分新旧租约。
	__le32 seq;
} __attribute__ ((packed));

// 同时识别历史和当前有效位，主链接属性另占一位。
#define CEPH_LEASE_VALID	(1 | 2) /* old and new bit values */
#define CEPH_LEASE_PRIMARY_LINK	4	/* primary linkage */

// 目录分片回复为后续请求提供权威服务和副本分布。
struct ceph_mds_reply_dirfrag {
	// 标识这份路由信息适用的前缀。
	__le32 frag;            /* fragment */
	// 委派点处给出负责该片的元数据服务编号。
	__le32 auth;            /* auth mds, if this is a delegation point */
	// 后续副本位置数组的元素数。
	__le32 ndist;           /* number of mds' this is replicated on */
	// 每项保存一个元数据服务编号。
	__le32 dist[];
} __attribute__ ((packed));

// 记录锁和整文件锁各自配有中断等待的操作。
#define CEPH_LOCK_FCNTL		1
#define CEPH_LOCK_FLOCK		2
#define CEPH_LOCK_FCNTL_INTR	3
#define CEPH_LOCK_FLOCK_INTR	4

// 共享和独占说明请求的冲突模式，解锁表示撤销已有范围。
#define CEPH_LOCK_SHARED   1
#define CEPH_LOCK_EXCL     2
#define CEPH_LOCK_UNLOCK   4

// 保存可跨消息传递的文件锁记录，实际互斥由锁管理器执行。
struct ceph_filelock {
	// 锁区间从此文件字节位置开始。
	__le64 start;/* file offset to start lock at */
	// 长度为零时覆盖起点之后的全部位置，文件增长也在范围内。
	__le64 length; /* num bytes to lock; 0 for all following start */
	// 客户端身份区分不同主机上相同的所有者编号。
	__le64 client; /* which client holds the lock */
	// 同一客户端内用所有者标识关联同源锁。
	__le64 owner; /* who requests/holds the lock */
	// 保留持锁进程号供冲突查询使用。
	__le64 pid; /* process id holding the lock on the client */
	// 记录共享、排他或解锁动作。
	__u8 type; /* shared lock, exclusive lock, or unlock */
} __attribute__ ((packed));


/* file access modes */
// 目录打开可只固定节点，零是有效模式。
#define CEPH_FILE_MODE_PIN        0
// 读写位可以组合，延迟读写另占一位。
#define CEPH_FILE_MODE_RD         1
#define CEPH_FILE_MODE_WR         2
#define CEPH_FILE_MODE_RDWR       3  /* RD | WR */
#define CEPH_FILE_MODE_LAZY       4  /* lazy io */
// 三个位共有八种组合，供按模式索引的计数使用。
#define CEPH_FILE_MODE_NUM        8  /* bc these are bit fields.. mostly */

// 从协议打开选项推导读写模式，目录优先返回仅固定节点的模式。
int ceph_flags_to_mode(int flags);

/* inline data state */
// 全一版本号表示没有内联数据，与长度为零的内联内容不同。
#define CEPH_INLINE_NONE	((__u64)-1)
// 内联数据上限沿用最小条带单元的字节数。
#define CEPH_INLINE_MAX_SIZE	CEPH_MIN_STRIPE_UNIT

/* capability bits */
// 仅固定节点不授予读写数据或更新属性的权限。
#define CEPH_CAP_PIN         1  /* no specific capabilities beyond the pin */

/* generic cap bits */
/* note: these definitions are duplicated in mds/locks.c */
// 通用共享与排他位按属性组移位后才成为具体权限。
#define CEPH_CAP_GSHARED     1  /* client can reads */
#define CEPH_CAP_GEXCL       2  /* client can read and update */
// 允许缓存读取结果与允许读数据是两项权限。
#define CEPH_CAP_GCACHE      4  /* (file) client can cache reads */
#define CEPH_CAP_GRD         8  /* (file) client can read */
// 直接写入、缓冲写入和扩展文件末尾分别占位。
#define CEPH_CAP_GWR        16  /* (file) client can write */
#define CEPH_CAP_GBUFFER    32  /* (file) client can buffer writes */
#define CEPH_CAP_GWREXTEND  64  /* (file) client can extend EOF */
// 延迟读写需独立授权。
#define CEPH_CAP_GLAZYIO   128  /* (file) client can perform lazy io */

// 普通属性组各占两位，文件组还需容纳数据访问权限。
#define CEPH_CAP_SIMPLE_BITS  2
#define CEPH_CAP_FILE_BITS    8

/* per-lock shift */
// 各组起始位用于把相同的通用权限映射到不同元数据锁。
#define CEPH_CAP_SAUTH      2
#define CEPH_CAP_SLINK      4
#define CEPH_CAP_SXATTR     6
#define CEPH_CAP_SFILE      8

/* composed values */
// 权属组覆盖所有者、组号和文件模式。
#define CEPH_CAP_AUTH_SHARED  (CEPH_CAP_GSHARED  << CEPH_CAP_SAUTH)
#define CEPH_CAP_AUTH_EXCL     (CEPH_CAP_GEXCL     << CEPH_CAP_SAUTH)
// 链接组控制链接计数的缓存和更新。
#define CEPH_CAP_LINK_SHARED  (CEPH_CAP_GSHARED  << CEPH_CAP_SLINK)
#define CEPH_CAP_LINK_EXCL     (CEPH_CAP_GEXCL     << CEPH_CAP_SLINK)
// 扩展属性组独立协调属性内容的读写。
#define CEPH_CAP_XATTR_SHARED (CEPH_CAP_GSHARED  << CEPH_CAP_SXATTR)
#define CEPH_CAP_XATTR_EXCL    (CEPH_CAP_GEXCL     << CEPH_CAP_SXATTR)
// 将通用文件权限移到文件组，避免与权属等低位冲突。
#define CEPH_CAP_FILE(x)       ((x) << CEPH_CAP_SFILE)
// 文件元数据共享与排他权限独立于具体数据读写。
#define CEPH_CAP_FILE_SHARED   (CEPH_CAP_GSHARED   << CEPH_CAP_SFILE)
#define CEPH_CAP_FILE_EXCL     (CEPH_CAP_GEXCL     << CEPH_CAP_SFILE)
// 缓存读取结果和发起数据读取分别判断。
#define CEPH_CAP_FILE_CACHE    (CEPH_CAP_GCACHE    << CEPH_CAP_SFILE)
#define CEPH_CAP_FILE_RD       (CEPH_CAP_GRD       << CEPH_CAP_SFILE)
// 写入与允许保留脏缓冲分开授权，撤回缓冲权限时需处理待写数据。
#define CEPH_CAP_FILE_WR       (CEPH_CAP_GWR       << CEPH_CAP_SFILE)
#define CEPH_CAP_FILE_BUFFER   (CEPH_CAP_GBUFFER   << CEPH_CAP_SFILE)
// 文件扩展与延迟读写使用文件组中的高位。
#define CEPH_CAP_FILE_WREXTEND (CEPH_CAP_GWREXTEND << CEPH_CAP_SFILE)
#define CEPH_CAP_FILE_LAZYIO   (CEPH_CAP_GLAZYIO   << CEPH_CAP_SFILE)

/* cap masks (for getattr) */
// 节点号、类型和符号链接内容只要求节点仍被固定。
#define CEPH_STAT_CAP_INODE    CEPH_CAP_PIN
#define CEPH_STAT_CAP_TYPE     CEPH_CAP_PIN  /* mode >> 12 */
#define CEPH_STAT_CAP_SYMLINK  CEPH_CAP_PIN
// 用户、组和模式查询依赖共享权属权限。
#define CEPH_STAT_CAP_UID      CEPH_CAP_AUTH_SHARED
#define CEPH_STAT_CAP_GID      CEPH_CAP_AUTH_SHARED
#define CEPH_STAT_CAP_MODE     CEPH_CAP_AUTH_SHARED
// 链接数变化由链接组跟踪。
#define CEPH_STAT_CAP_NLINK    CEPH_CAP_LINK_SHARED
// 布局、时间与大小查询映射到文件共享权限。
#define CEPH_STAT_CAP_LAYOUT   CEPH_CAP_FILE_SHARED
#define CEPH_STAT_CAP_MTIME    CEPH_CAP_FILE_SHARED
#define CEPH_STAT_CAP_SIZE     CEPH_CAP_FILE_SHARED
#define CEPH_STAT_CAP_ATIME    CEPH_CAP_FILE_SHARED  /* fixme */
// 读取扩展属性需单独请求其共享位。
#define CEPH_STAT_CAP_XATTR    CEPH_CAP_XATTR_SHARED
// 常规全属性查询合并固定节点和各组共享权限。
#define CEPH_STAT_CAP_INODE_ALL (CEPH_CAP_PIN |			\
				 CEPH_CAP_AUTH_SHARED |	\
				 CEPH_CAP_LINK_SHARED |	\
				 CEPH_CAP_FILE_SHARED |	\
				 CEPH_CAP_XATTR_SHARED)
// 读取内联内容还需要数据读取位，只有文件共享位不够。
#define CEPH_STAT_CAP_INLINE_DATA (CEPH_CAP_FILE_SHARED | \
				   CEPH_CAP_FILE_RD)
// 递归统计请求复用文件扩展位，须按查询语境解释。
#define CEPH_STAT_RSTAT        CEPH_CAP_FILE_WREXTEND

// 聚合各属性组共享位，便于一次检查是否持有任意共享权限。
#define CEPH_CAP_ANY_SHARED (CEPH_CAP_AUTH_SHARED |			\
			      CEPH_CAP_LINK_SHARED |			\
			      CEPH_CAP_XATTR_SHARED |			\
			      CEPH_CAP_FILE_SHARED)
// 读相关集合还包括数据读取和读缓存。
#define CEPH_CAP_ANY_RD   (CEPH_CAP_ANY_SHARED | CEPH_CAP_FILE_RD |	\
			   CEPH_CAP_FILE_CACHE)

// 各组排他位允许分别识别元数据修改权限。
#define CEPH_CAP_ANY_EXCL (CEPH_CAP_AUTH_EXCL |		\
			   CEPH_CAP_LINK_EXCL |		\
			   CEPH_CAP_XATTR_EXCL |	\
			   CEPH_CAP_FILE_EXCL)
// 文件读集合包含共享元数据、数据读取和缓存。
#define CEPH_CAP_ANY_FILE_RD (CEPH_CAP_FILE_RD | CEPH_CAP_FILE_CACHE | \
                              CEPH_CAP_FILE_SHARED)
// 文件写集合包括写入、缓冲和文件排他位。
#define CEPH_CAP_ANY_FILE_WR (CEPH_CAP_FILE_WR | CEPH_CAP_FILE_BUFFER |	\
			      CEPH_CAP_FILE_EXCL)
// 任一组排他权限都算入写相关集合。
#define CEPH_CAP_ANY_WR   (CEPH_CAP_ANY_EXCL | CEPH_CAP_ANY_FILE_WR)
// 综合集合显式加入延迟读写和节点固定，不能简单按所有位全一构造。
#define CEPH_CAP_ANY      (CEPH_CAP_ANY_RD | CEPH_CAP_ANY_EXCL | \
			   CEPH_CAP_ANY_FILE_WR | CEPH_CAP_FILE_LAZYIO | \
			   CEPH_CAP_PIN)

// 这些是对应的元数据锁类型位，与上面的客户端权限位属于不同编号空间。
#define CEPH_CAP_LOCKS (CEPH_LOCK_IFILE | CEPH_LOCK_IAUTH | CEPH_LOCK_ILINK | \
			CEPH_LOCK_IXATTR)

/* cap masks async dir operations */
// 目录复用普通文件的缓存和读取位来表达创建与删除权限。
#define CEPH_CAP_DIR_CREATE    CEPH_CAP_FILE_CACHE
#define CEPH_CAP_DIR_UNLINK    CEPH_CAP_FILE_RD
// 目录操作集合还包含另外两个复用位，不能只检查创建和删除。
#define CEPH_CAP_ANY_DIR_OPS   (CEPH_CAP_FILE_CACHE | CEPH_CAP_FILE_RD | \
				CEPH_CAP_FILE_WREXTEND | CEPH_CAP_FILE_LAZYIO)


// 根据打开模式计算所需权限，读模式请求缓存，写模式还请求写缓冲、权属和扩展属性权限。
int ceph_caps_for_mode(int mode);

// 操作码标明授权变化方向和需要等待的确认种类。
enum {
	// 元数据服务可发放、收回权限或通知文件截断。
	CEPH_CAP_OP_GRANT,         /* mds->client grant */
	CEPH_CAP_OP_REVOKE,        /* mds->client revoke */
	CEPH_CAP_OP_TRUNC,         /* mds->client trunc notify */
	// 导出与导入描述同一授权在两端的迁移。
	CEPH_CAP_OP_EXPORT,        /* mds has exported the cap */
	CEPH_CAP_OP_IMPORT,        /* mds has imported the cap */
	// 客户端可更新需求或主动丢弃部分授权位。
	CEPH_CAP_OP_UPDATE,        /* client->mds update */
	CEPH_CAP_OP_DROP,          /* client->mds drop cap bits */
	// 当前元数据写回与快照元数据写回各有对应确认。
	CEPH_CAP_OP_FLUSH,         /* client->mds cap writeback */
	CEPH_CAP_OP_FLUSH_ACK,     /* mds->client flushed */
	CEPH_CAP_OP_FLUSHSNAP,     /* client->mds flush snapped metadata */
	CEPH_CAP_OP_FLUSHSNAP_ACK, /* mds->client flushed snapped metadata */
	// 归还干净授权与续期请求作用相反。
	CEPH_CAP_OP_RELEASE,       /* client->mds release (clean) cap */
	CEPH_CAP_OP_RENEW,         /* client->mds renewal request */
};

extern const char *ceph_cap_op_name(int op);

/* extra info for cap import/export */
// 迁移时记录另一端的授权身份，便于关联导出与导入。
struct ceph_mds_cap_peer {
	// 对端分配的权限编号。
	__le64 cap_id;
	// 对端发放这份权限时的序号。
	__le32 issue_seq;
	// 区分先后发生的迁移。
	__le32 mseq;
	// 接手或转出授权的服务编号。
	__le32 mds;
	// 传递这份对端授权的附加标志。
	__u8   flags;
} __attribute__ ((packed));

/*
 * caps message, used for capability callbacks, acks, requests, etc.
 */
// 所有权限消息先读取此头，正文格式由操作码决定。
struct ceph_mds_caps_head {
	// 导出操作使用短正文并补齐长度，其他操作按文件状态解码。
	__le32 op;                  /* CEPH_CAP_OP_* */
	// 同时定位目标节点及其所属快照域。
	__le64 ino, realm;
	// 标识本次更新针对的具体授权。
	__le64 cap_id;
	// 区分当前消息顺序和发放权限时的顺序。
	__le32 seq, issue_seq;
	// 已发放、期望获得和已修改待写回的权限分别传递。
	__le32 caps, wanted, dirty; /* latest issued/wanted/dirty */
	// 辨别消息属于迁移前还是迁移后的授权。
	__le32 migrate_seq;
	// 指明本次状态所跟随的快照序列。
	__le64 snap_follows;
	// 指明后续快照轨迹占用的字节数。
	__le32 snap_trace_len;

	/* authlock */
	// 权属组携带用户、组与文件模式。
	__le32 uid, gid, mode;

	/* linklock */
	// 链接组携带当前硬链接计数。
	__le32 nlink;

	/* xattrlock */
	// 接收方要求消息中间段长度与扩展属性字节数一致。
	__le32 xattr_len;
	// 用版本区分缓存中的新旧扩展属性。
	__le64 xattr_version;
} __attribute__ ((packed));

// 除导出外的权限消息用此正文携带文件状态。
struct ceph_mds_caps_non_export_body {
    /* all except export */
    /* filelock */
    // 依次为当前大小、授权的大小上限和截断目标，均按字节计。
    __le64 size, max_size, truncate_size;
    // 截断代次用于区分新旧大小更新。
    __le32 truncate_seq;
    // 分别保存修改、访问和状态变更时间。
    struct ceph_timespec mtime, atime, ctime;
    // 此处只含旧布局，较新消息在扩展区另传池命名空间。
    struct ceph_file_layout layout;
    // 显式调整时间时用序号识别允许回退的时间更新。
    __le32 time_warp_seq;
} __attribute__ ((packed));

// 导出正文比普通正文短，发送方补零，接收方跳过相同差额。
struct ceph_mds_caps_export_body {
    /* export message */
    // 用接手方记录替代普通文件状态。
    struct ceph_mds_cap_peer peer;
} __attribute__ ((packed));

/* cap release msg head */
// 批量归还时先传固定头，再逐条读取授权标识。
struct ceph_mds_cap_release {
	// 指定紧随其后的归还条目数量。
	__le32 num;                /* number of cap_items that follow */
} __attribute__ ((packed));

// 每一项精确指向某个节点上的一代授权。
struct ceph_mds_cap_item {
	// 定位被缓存的节点。
	__le64 ino;
	// 指定要归还的权限实例。
	__le64 cap_id;
	// 用迁移和发放序号区分迟到的释放请求。
	__le32 migrate_seq, issue_seq;
} __attribute__ ((packed));

// 服务端撤销需客户端确认，客户端也可主动归还或申请续期。
#define CEPH_MDS_LEASE_REVOKE           1  /*    mds  -> client */
#define CEPH_MDS_LEASE_RELEASE          2  /* client  -> mds    */
#define CEPH_MDS_LEASE_RENEW            3  /* client <-> mds    */
#define CEPH_MDS_LEASE_REVOKE_ACK       4  /* client  -> mds    */

extern const char *ceph_lease_op_name(int o);

/* lease msg header */
// 租约控制消息按节点、快照范围和序号标识本次操作。
struct ceph_mds_lease {
	// 区分撤销、主动释放、续期与撤销确认。
	__u8 action;            /* CEPH_MDS_LEASE_* */
	// 选择要处理的租约类型。
	__le16 mask;            /* which lease */
	// 目录项租约以所在目录节点定位。
	__le64 ino;
	// 两端编号界定适用的快照范围。
	__le64 first, last;     /* snap range */
	// 将确认与相应代次的租约关联。
	__le32 seq;
	// 续期期限按毫秒计。
	__le32 duration_ms;     /* duration of renewal */
} __attribute__ ((packed));
/* followed by a __le32+string for dname */

/* client reconnect */
// 重连时客户端报告原先持有和仍需的权限，供服务端恢复缓存关系。
struct ceph_mds_cap_reconnect {
	// 沿用断连前的授权编号。
	__le64 cap_id;
	// 当前仍希望取得的权限。
	__le32 wanted;
	// 客户端记录的已发放权限，可能与期望集合不同。
	__le32 issued;
	// 标明重建快照上下文所需的域。
	__le64 snaprealm;
	// 以该节点为起点解释随附路径。
	__le64 pathbase;        /* base ino for our path to this ino */
	// 后续锁状态按此字节数直接读取，零表示没有锁数据。
	__le32 flock_len;       /* size of flock state blob, if any */
} __attribute__ ((packed));
/* followed by flock blob */

// 初版重连记录携带文件大小与时间，不能按带锁长度的新记录切分。
struct ceph_mds_cap_reconnect_v1 {
	// 指定旧会话中的权限实例。
	__le64 cap_id;
	// 分别报告希望取得和已经发放的权限。
	__le32 wanted;
	__le32 issued;
	// 旧格式直接携带文件字节数。
	__le64 size;
	// 保存修改和访问时间以恢复旧客户端状态。
	struct ceph_timespec mtime, atime;
	// 关联快照域及相对路径的起始节点。
	__le64 snaprealm;
	__le64 pathbase;        /* base ino for our path to this ino */
} __attribute__ ((packed));

// 重连时单独报告快照域的层次和已知版本。
struct ceph_mds_snaprealm_reconnect {
	// 域根节点号标识当前域。
	__le64 ino;     /* snap realm base */
	// 客户端掌握的域序列用于判断是否落后。
	__le64 seq;     /* snap seq for this snap realm */
	// 父域编号用于恢复继承关系。
	__le64 parent;  /* parent realm */
} __attribute__ ((packed));

/*
 * snaps
 */
// 快照通知可表达一般更新，也可明确区分创建、销毁和域分裂。
enum {
	CEPH_SNAP_OP_UPDATE,  /* CREATE or DESTROY */
	CEPH_SNAP_OP_CREATE,
	CEPH_SNAP_OP_DESTROY,
	// 分裂会改变部分节点和子域的归属。
	CEPH_SNAP_OP_SPLIT,
};

extern const char *ceph_snap_op_name(int o);

/* snap msg header */
// 消息头界定分裂列表以及其后的快照轨迹。
struct ceph_mds_snap_head {
	// 选择普通更新或分裂处理路径。
	__le32 op;                /* CEPH_SNAP_OP_* */
	// 发生分裂时给出新域根节点号。
	__le64 split;             /* ino to split off, if any */
	// 指定迁入新域的节点编号个数。
	__le32 num_split_inos;    /* # inos belonging to new child realm */
	// 另行统计要重新挂接的子域数量。
	__le32 num_split_realms;  /* # child realms udner new child realm */
	// 快照轨迹按字节切分，不能当作记录个数。
	__le32 trace_len;         /* size of snap trace blob */
} __attribute__ ((packed));
/* followed by split ino list, then split realms, then the trace blob */

/*
 * encode info about a snaprealm, as viewed by a client
 */
// 每个域记录本地快照和从历史父域继承的快照数量。
struct ceph_mds_snap_realm {
	// 域根节点编号。
	__le64 ino;           /* ino */
	// 以快照编号标记域创建边界，不是创建时间戳。
	__le64 created;       /* snap: when created */
	// 当前父域的根节点号。
	__le64 parent;        /* ino: parent realm */
	// 记录从哪个快照编号开始继承当前父域。
	__le64 parent_since;  /* snap: same parent since */
	// 域版本序列用于比较本地轨迹新旧。
	__le64 seq;           /* snap: version */
	// 紧随记录的本域快照编号数。
	__le32 num_snaps;
	// 另计从过去父域继承的快照编号数。
	__le32 num_prior_parent_snaps;
} __attribute__ ((packed));
/* followed by my snap list, then prior parent snap list */

#ifndef __KERNEL__
#undef __le16
#undef __le32
#undef __le64
#endif

#endif
