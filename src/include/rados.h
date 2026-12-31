#ifndef CEPH_RADOS_H
#define CEPH_RADOS_H

/*
 * Data types for the Ceph distributed object storage layer RADOS
 * (Reliable Autonomic Distributed Object Store).
 */

#include <string.h>
#include <stdbool.h>
#include "msgr.h"

/* See comment in ceph_fs.h.  */
#ifndef __KERNEL__
#include "byteorder.h"
#define __le16 ceph_le16
#define __le32 ceph_le32
#define __le64 ceph_le64
#endif

/*
 * fs id
 */
// 集群标识在协议中占固定宽度，比较时无需解析文本形式。
struct ceph_fsid {
	// 十六个原始字节允许包含零值。
	unsigned char fsid[16];
};

// 按字节顺序比较两个完整标识，调用方只应使用结果的符号。
static inline int ceph_fsid_compare(const struct ceph_fsid *a,
				    const struct ceph_fsid *b)
{
	// 全部字节相等才返回零。
	return memcmp(a, b, sizeof(*a));
}

/*
 * ino, object, etc.
 */
// 快照号按小端六十四位传输，最高两个值留给特殊视图。
typedef __le64 ceph_snapid_t;
// 隐藏快照目录和可写当前版本各占一个不同的保留值。
#define CEPH_SNAPDIR ((__u64)(-1))  /* reserved for hidden .snap dir */
#define CEPH_NOSNAP  ((__u64)(-2))  /* "head", "live" revision */
// 实际快照编号上界排除前两个哨兵。
#define CEPH_MAXSNAP ((__u64)(-3))  /* largest valid snapid */

// 固定宽度的时间表示避免依赖本机时间结构的布局。
struct ceph_timespec {
	// 整秒部分只占三十二位。
	__le32 tv_sec;
	// 秒内余量以纳秒表示。
	__le32 tv_nsec;
} __attribute__ ((packed));


/*
 * object layout - how objects are mapped into PGs
 */
// 对象到放置组的映射方式与放置组到设备的选择分层编号。
#define CEPH_OBJECT_LAYOUT_HASH     1
#define CEPH_OBJECT_LAYOUT_LINEAR   2
#define CEPH_OBJECT_LAYOUT_HASHINO  3

/*
 * pg layout -- how PGs are mapped onto (sets of) OSDs
 */
// 这里的零值代表采用集群放置规则。
#define CEPH_PG_LAYOUT_CRUSH  0
#define CEPH_PG_LAYOUT_HASH   1
#define CEPH_PG_LAYOUT_LINEAR 2
#define CEPH_PG_LAYOUT_HYBRID 3

#define CEPH_PG_MAX_SIZE      16  /* max # osds in a single pg */

/*
 * placement group.
 * we encode this into one __le64.
 */
// 旧放置组标识的种子与池号宽度有限，不能直接覆盖新版标识。
struct ceph_pg {
	// 历史布局保留首选主设备位置。
	__le16 preferred; /* preferred primary osd */
	// 放置种子仅有十六位。
	__le16 ps;        /* placement seed */
	// 相同种子在不同池中仍对应不同放置组。
	__le32 pool;      /* object pool */
} __attribute__ ((packed));

/*
 * pg pool types
 *
 * NOTE: These map 1:1 on to the pg_pool_t::TYPE_* values.  They are
 * duplicated here only for CrushCompiler's benefit.
 */
// 副本池保留完整副本，纠删码池按分片组织数据。
#define CEPH_PG_TYPE_REPLICATED 1
/* #define CEPH_PG_TYPE_RAID4   2   never implemented */
#define CEPH_PG_TYPE_ERASURE 3

/*
 * stable_mod func is used to control number of placement groups.
 * similar to straight-up modulo, but produces a stable mapping as b
 * increases over time.  b is the number of bins, and bmask is the
 * containing power of 2 minus 1.
 *
 * b <= bmask and bmask=(2**n)-1
 * e.g., b=12 -> bmask=15, b=123 -> bmask=127
 *
 * ** This function is released to the public domain by the author. **
 */
// 将散列映射到正数个桶，掩码取覆盖桶数的最小二次幂减一。
static inline int ceph_stable_mod(int x, int b, int bmask)
{
	// 先保留掩码允许的全部低位，判断对应桶是否已存在。
	if ((x & bmask) < b)
		// 已存在的桶沿用原编号，扩容时这部分键无需改映射。
		return x & bmask;
	else
		// 越界时少取一位，例如十二个桶、掩码十五时，候选十三回落到五。
		return x & (bmask >> 1);
}

/*
 * object layout - how a given object should be stored.
 */
// 旧对象布局把原始放置组信息与对象条带参数一起传输。
struct ceph_object_layout {
	// 种子尚需按池的放置组数量收缩。
	struct ceph_pg ol_pgid;   /* raw pg, with _full_ ps precision. */
	// 保留对象内的条带单元字节数。
	__le32 ol_stripe_unit;    /* for per-object parity, if any */
} __attribute__ ((packed));

/*
 * compound epoch+version, used by storage layer to serialize mutations
 */
// 用地图时期和版本序号共同标识一次更新。
struct ceph_eversion {
	// 记录产生版本时的地图时期。
	__le32 epoch;
	// 保存更新序号，重放时与时期一起解释。
	__le64 version;
} __attribute__ ((packed));

/*
 * osd map bits
 */

/* status bits */
// 存在、在线和是否参与放置是不同状态，存在位不能单独证明可接收请求。
#define CEPH_OSD_EXISTS       (1<<0)
#define CEPH_OSD_UP           (1<<1)
// 自动移出和从未加入过的设备需要区分。
#define CEPH_OSD_AUTOOUT      (1<<2)  /* osd was automatically marked out */
#define CEPH_OSD_NEW          (1<<3)  /* osd is new, never marked in */
// 满、接近满和回填满分别限制不同阶段的操作。
#define CEPH_OSD_FULL         (1<<4)  /* osd is at or above full threshold */
#define CEPH_OSD_NEARFULL     (1<<5)  /* osd is at or above nearfull threshold */
#define CEPH_OSD_BACKFILLFULL (1<<6)  /* osd is at or above backfillfull threshold */
// 已销毁状态仍可随设备编号保留在地图中。
#define CEPH_OSD_DESTROYED    (1<<7)  /* osd has been destroyed */
// 这四位按设备禁止特定状态转换，作用范围小于全局地图标志。
#define CEPH_OSD_NOUP         (1<<8)  /* osd can not be marked up */
#define CEPH_OSD_NODOWN       (1<<9)  /* osd can not be marked down */
#define CEPH_OSD_NOIN         (1<<10) /* osd can not be marked in */
#define CEPH_OSD_NOOUT        (1<<11) /* osd can not be marked out */
// 显式停止与普通故障离线由不同状态表达。
#define CEPH_OSD_STOP         (1<<12) /* osd has been stopped by admin */

extern const char *ceph_osd_state_name(int s);

/* osd weights.  fixed point value: 0x10000 == 1.0 ("in"), 0 == "out" */
// 归一化权重以六万五千五百三十六为满值，零表示移出放置。
#define CEPH_OSD_IN  0x10000
#define CEPH_OSD_OUT 0

// 主副本亲和性单独计量，默认值等于上限。
#define CEPH_OSD_MAX_PRIMARY_AFFINITY 0x10000
#define CEPH_OSD_DEFAULT_PRIMARY_AFFINITY 0x10000


/*
 * osd map flag bits
 */
// 旧地图的全局容量标记与设备容量状态分开解释。
#define CEPH_OSDMAP_NEARFULL         (1<<0)  /* sync writes (near ENOSPC), deprecated since mimic*/
#define CEPH_OSDMAP_FULL             (1<<1)  /* no data writes (ENOSPC), deprecated since mimic */
// 读写暂停可分别设置，被暂停的请求需要等待地图状态变化。
#define CEPH_OSDMAP_PAUSERD          (1<<2)  /* pause all reads */
#define CEPH_OSDMAP_PAUSEWR          (1<<3)  /* pause all writes */
#define CEPH_OSDMAP_PAUSEREC         (1<<4)  /* pause recovery */
// 全局限制上线、下线和自动移入移出，位号与单设备状态不同。
#define CEPH_OSDMAP_NOUP             (1<<5)  /* block osd boot */
#define CEPH_OSDMAP_NODOWN           (1<<6)  /* block osd mark-down/failure */
#define CEPH_OSDMAP_NOOUT            (1<<7)  /* block osd auto mark-out */
#define CEPH_OSDMAP_NOIN             (1<<8)  /* block osd auto mark-in */
// 禁止恢复覆盖回填，单独禁止回填的范围较窄。
#define CEPH_OSDMAP_NOBACKFILL       (1<<9)  /* block osd backfill */
#define CEPH_OSDMAP_NORECOVER        (1<<10) /* block osd recovery and backfill */
// 周期巡检和深度巡检可分别暂停。
#define CEPH_OSDMAP_NOSCRUB          (1<<11) /* block periodic scrub */
#define CEPH_OSDMAP_NODEEP_SCRUB     (1<<12) /* block periodic deep-scrub */
#define CEPH_OSDMAP_NOTIERAGENT      (1<<13) /* disable tiering agent */
// 停止再均衡仍为降级放置组保留回填路径。
#define CEPH_OSDMAP_NOREBALANCE      (1<<14) /* block osd backfill unless pg is degraded */
// 对象遍历按位排序关系到放置组分裂后的范围划分。
#define CEPH_OSDMAP_SORTBITWISE      (1<<15) /* use bitwise hobject_t sort */
// 旧版最低启动版本用独立的地图位表达。
#define CEPH_OSDMAP_REQUIRE_JEWEL    (1<<16) /* require jewel for booting osds */
#define CEPH_OSDMAP_REQUIRE_KRAKEN   (1<<17) /* require kraken for booting osds */
#define CEPH_OSDMAP_REQUIRE_LUMINOUS (1<<18) /* require l for booting osds */
// 该位决定恢复删除的执行阶段，双方需理解同一处理方式。
#define CEPH_OSDMAP_RECOVERY_DELETES (1<<19) /* deletes performed during recovery instead of peering */
#define CEPH_OSDMAP_PURGED_SNAPDIRS  (1<<20) /* osds have converted snapsets */
// 暂停快照清理与禁止自动调整放置组数量互不替代。
#define CEPH_OSDMAP_NOSNAPTRIM       (1<<21) /* disable snap trimming */
#define CEPH_OSDMAP_PGLOG_HARDLIMIT  (1<<22) /* put a hard limit on pg log length */
#define CEPH_OSDMAP_NOAUTOSCALE      (1<<23)  /* block pg autoscale */
// 跨区域放置和跟随池迁移分别占用地图标志。
#define CEPH_OSDMAP_STRETCH_ZONES    (1<<24)  /* pools may span zones; set at the upgrade commit */
#define CEPH_OSDMAP_REQUIRE_POOL_MIGRATION (1<<25) /* clients must be able to follow a pool migration */

/* these are hidden in 'ceph status' view */
#define CEPH_OSDMAP_SEMIHIDDEN_FLAGS (CEPH_OSDMAP_REQUIRE_JEWEL|	\
				      CEPH_OSDMAP_REQUIRE_KRAKEN |	\
				      CEPH_OSDMAP_REQUIRE_LUMINOUS |	\
				      CEPH_OSDMAP_RECOVERY_DELETES |	\
				      CEPH_OSDMAP_SORTBITWISE |		\
				      CEPH_OSDMAP_PURGED_SNAPDIRS |     \
                                      CEPH_OSDMAP_PGLOG_HARDLIMIT |     \
                                      CEPH_OSDMAP_STRETCH_ZONES |       \
                                      CEPH_OSDMAP_REQUIRE_POOL_MIGRATION)
// 旧版本门槛的集合只包含这三个历史版本位。
#define CEPH_OSDMAP_LEGACY_REQUIRE_FLAGS (CEPH_OSDMAP_REQUIRE_JEWEL |	\
					  CEPH_OSDMAP_REQUIRE_KRAKEN |	\
					  CEPH_OSDMAP_REQUIRE_LUMINOUS)

/*
 * major ceph release numbers
 */
// 发布代号按协议序号排列，允许按最低兼容版本比较。
#define CEPH_RELEASE_ARGONAUT    1
#define CEPH_RELEASE_BOBTAIL     2
#define CEPH_RELEASE_CUTTLEFISH  3
#define CEPH_RELEASE_DUMPLING    4
#define CEPH_RELEASE_EMPEROR     5
#define CEPH_RELEASE_FIREFLY     6
#define CEPH_RELEASE_GIANT       7
#define CEPH_RELEASE_HAMMER      8
#define CEPH_RELEASE_INFERNALIS  9
#define CEPH_RELEASE_JEWEL      10
#define CEPH_RELEASE_KRAKEN     11
#define CEPH_RELEASE_LUMINOUS   12
#define CEPH_RELEASE_MIMIC      13
#define CEPH_RELEASE_NAUTILUS   14
#define CEPH_RELEASE_OCTOPUS    15
#define CEPH_RELEASE_PACIFIC    16
#define CEPH_RELEASE_QUINCY     17
#define CEPH_RELEASE_REEF       18
#define CEPH_RELEASE_SQUID      19
#define CEPH_RELEASE_TENTACLE   20
#define CEPH_RELEASE_UMBRELLA   21
#define CEPH_RELEASE_VAMPIRE    22
// 此值比最后一个有效版本大一，只作范围上界。
#define CEPH_RELEASE_MAX        23  /* highest + 1 */

/*
 * The error code to return when an OSD can't handle a write
 * because it is too large.
 */
// 写入过大使用消息长度错误码，调用方可据此区别空间不足。
#define OSD_WRITETOOBIG EMSGSIZE

/*
 * osd ops
 *
 * WARNING: do not use these op codes directly.  Use the helpers
 * defined below instead.  In certain cases, op code behavior was
 * redefined, resulting in special-cases in the helpers.
 */
// 操作码高四位表示访问模式，读改写同时含读位和写位。
#define CEPH_OSD_OP_MODE       0xf000
#define CEPH_OSD_OP_MODE_RD    0x1000
#define CEPH_OSD_OP_MODE_WR    0x2000
#define CEPH_OSD_OP_MODE_RMW   0x3000
#define CEPH_OSD_OP_MODE_SUB   0x4000
#define CEPH_OSD_OP_MODE_CACHE 0x8000

// 次高四位描述操作对象类别，剩余低字节在类别内编号。
#define CEPH_OSD_OP_TYPE       0x0f00
#define CEPH_OSD_OP_TYPE_DATA  0x0200
#define CEPH_OSD_OP_TYPE_ATTR  0x0300
#define CEPH_OSD_OP_TYPE_EXEC  0x0400
#define CEPH_OSD_OP_TYPE_PG    0x0500
//      LEAVE UNUSED           0x0600 used to be multiobject ops

// 内部子操作只拼接模式和序号，不带普通对象类型。
#define __CEPH_OSD_OP1(mode, nr) \
	(CEPH_OSD_OP_MODE_##mode | (nr))

// 相同低位序号可在不同模式和类别下复用。
#define __CEPH_OSD_OP(mode, type, nr) \
	(CEPH_OSD_OP_MODE_##mode | CEPH_OSD_OP_TYPE_##type | (nr))

// 操作表同时提供名称、协议码和文本，新增项须保持已有线值不变。
#define __CEPH_FORALL_OSD_OPS(f)					    \
	/** data **/							    \
	/* read */							    \
	f(READ,		__CEPH_OSD_OP(RD, DATA, 1),	"read")		    \
	f(STAT,		__CEPH_OSD_OP(RD, DATA, 2),	"stat")		    \
	f(MAPEXT,	__CEPH_OSD_OP(RD, DATA, 3),	"mapext")	    \
	f(CHECKSUM,	__CEPH_OSD_OP(RD, DATA, 31),	"checksum")	    \
									    \
	/* fancy read */						    \
	f(MASKTRUNC,	__CEPH_OSD_OP(RD, DATA, 4),	"masktrunc")	    \
	f(SPARSE_READ,	__CEPH_OSD_OP(RD, DATA, 5),	"sparse-read")	    \
									    \
	f(NOTIFY,	__CEPH_OSD_OP(RD, DATA, 6),	"notify")	    \
	f(NOTIFY_ACK,	__CEPH_OSD_OP(RD, DATA, 7),	"notify-ack")	    \
									    \
	/* versioning */						    \
	f(ASSERT_VER,	__CEPH_OSD_OP(RD, DATA, 8),	"assert-version")   \
									    \
	f(LIST_WATCHERS, __CEPH_OSD_OP(RD, DATA, 9),	"list-watchers")    \
									    \
	f(LIST_SNAPS,	__CEPH_OSD_OP(RD, DATA, 10),	"list-snaps")	    \
										\
	/* deprecated: use GET_INTERNAL_VERSIONS_V2 instead */ \
	f(GET_INTERNAL_VERSIONS, __CEPH_OSD_OP(RD, DATA, 33), "get-internal-versions") \
                                                                            \
	f(GET_INTERNAL_VERSIONS_V2, __CEPH_OSD_OP(RD, DATA, 34), "get-internal-versions-v2") \
										\
	/* sync */							    \
	f(SYNC_READ,	__CEPH_OSD_OP(RD, DATA, 11),	"sync_read")	    \
									    \
	/* write */							    \
	f(WRITE,	__CEPH_OSD_OP(WR, DATA, 1),	"write")	    \
	f(WRITEFULL,	__CEPH_OSD_OP(WR, DATA, 2),	"writefull")	    \
	f(TRUNCATE,	__CEPH_OSD_OP(WR, DATA, 3),	"truncate")	    \
	f(ZERO,		__CEPH_OSD_OP(WR, DATA, 4),	"zero")		    \
	f(DELETE,	__CEPH_OSD_OP(WR, DATA, 5),	"delete")	    \
									    \
	/* fancy write */						    \
	f(APPEND,	__CEPH_OSD_OP(WR, DATA, 6),	"append")	    \
	f(STARTSYNC,	__CEPH_OSD_OP(WR, DATA, 7),	"startsync")	    \
	f(SETTRUNC,	__CEPH_OSD_OP(WR, DATA, 8),	"settrunc")	    \
	f(TRIMTRUNC,	__CEPH_OSD_OP(WR, DATA, 9),	"trimtrunc")	    \
									    \
	f(TMAPUP,	__CEPH_OSD_OP(RMW, DATA, 10),	"tmapup")	    \
	f(TMAPPUT,	__CEPH_OSD_OP(WR, DATA, 11),	"tmapput")	    \
	f(TMAPGET,	__CEPH_OSD_OP(RD, DATA, 12),	"tmapget")	    \
									    \
	f(CREATE,	__CEPH_OSD_OP(WR, DATA, 13),	"create")	    \
	f(ROLLBACK,	__CEPH_OSD_OP(WR, DATA, 14),	"rollback")	    \
									    \
	f(WATCH,	__CEPH_OSD_OP(WR, DATA, 15),	"watch")	    \
									    \
	/* omap */							    \
	f(OMAPGETKEYS,	__CEPH_OSD_OP(RD, DATA, 17),	"omap-get-keys")    \
	f(OMAPGETVALS,	__CEPH_OSD_OP(RD, DATA, 18),	"omap-get-vals")    \
	f(OMAPGETHEADER, __CEPH_OSD_OP(RD, DATA, 19),	"omap-get-header")  \
	f(OMAPGETVALSBYKEYS, __CEPH_OSD_OP(RD, DATA, 20), "omap-get-vals-by-keys") \
	f(OMAPSETVALS,	__CEPH_OSD_OP(WR, DATA, 21),	"omap-set-vals")    \
	f(OMAPSETHEADER, __CEPH_OSD_OP(WR, DATA, 22),	"omap-set-header")  \
	f(OMAPCLEAR,	__CEPH_OSD_OP(WR, DATA, 23),	"omap-clear")	    \
	f(OMAPRMKEYS,	__CEPH_OSD_OP(WR, DATA, 24),	"omap-rm-keys")	    \
	f(OMAPRMKEYRANGE, __CEPH_OSD_OP(WR, DATA, 44),	"omap-rm-key-range") \
	f(OMAP_CMP,	__CEPH_OSD_OP(RD, DATA, 25),	"omap-cmp")	    \
									    \
	/* tiering */							    \
	f(COPY_FROM,	__CEPH_OSD_OP(WR, DATA, 26),	"copy-from")	    \
	f(COPY_FROM2,	__CEPH_OSD_OP(WR, DATA, 45),	"copy-from2")	    \
	/* was copy-get-classic */					\
	f(UNDIRTY,	__CEPH_OSD_OP(WR, DATA, 28),	"undirty")	    \
	f(ISDIRTY,	__CEPH_OSD_OP(RD, DATA, 29),	"isdirty")	    \
	f(COPY_GET,	__CEPH_OSD_OP(RD, DATA, 30),	"copy-get")	    \
	f(CACHE_FLUSH,	__CEPH_OSD_OP(CACHE, DATA, 31),	"cache-flush")	    \
	f(CACHE_EVICT,	__CEPH_OSD_OP(CACHE, DATA, 32),	"cache-evict")	    \
	f(CACHE_TRY_FLUSH, __CEPH_OSD_OP(CACHE, DATA, 33), "cache-try-flush") \
									    \
	/* convert tmap to omap */					    \
	f(TMAP2OMAP,	__CEPH_OSD_OP(RMW, DATA, 34),	"tmap2omap")	    \
									    \
	/* hints */							    \
	f(SETALLOCHINT,	__CEPH_OSD_OP(WR, DATA, 35),	"set-alloc-hint")   \
                                                                            \
	/* cache pin/unpin */						    \
	f(CACHE_PIN,	__CEPH_OSD_OP(WR, DATA, 36),	"cache-pin")        \
	f(CACHE_UNPIN,	__CEPH_OSD_OP(WR, DATA, 37),	"cache-unpin")      \
									    \
	/* ESX/SCSI */							    \
	f(WRITESAME,	__CEPH_OSD_OP(WR, DATA, 38),	"write-same")	    \
	f(CMPEXT,	__CEPH_OSD_OP(RD, DATA, 32),	"cmpext")	    \
									    \
	/* Extensible */						    \
	f(SET_REDIRECT,	__CEPH_OSD_OP(WR, DATA, 39),	"set-redirect")	    \
	f(SET_CHUNK,	__CEPH_OSD_OP(CACHE, DATA, 40),	"set-chunk")	    \
	f(TIER_PROMOTE,	__CEPH_OSD_OP(WR, DATA, 41),	"tier-promote")	    \
	f(UNSET_MANIFEST, __CEPH_OSD_OP(WR, DATA, 42),	"unset-manifest")   \
	f(TIER_FLUSH, __CEPH_OSD_OP(CACHE, DATA, 43),	"tier-flush")	    \
	f(TIER_EVICT, __CEPH_OSD_OP(CACHE, DATA, 44),	"tier-evict")	    \
									    \
	/** attrs **/							    \
	/* read */							    \
	f(GETXATTR,	__CEPH_OSD_OP(RD, ATTR, 1),	"getxattr")	    \
	f(GETXATTRS,	__CEPH_OSD_OP(RD, ATTR, 2),	"getxattrs")	    \
	f(CMPXATTR,	__CEPH_OSD_OP(RD, ATTR, 3),	"cmpxattr")	    \
									    \
	/* write */							    \
	f(SETXATTR,	__CEPH_OSD_OP(WR, ATTR, 1),	"setxattr")	    \
	f(SETXATTRS,	__CEPH_OSD_OP(WR, ATTR, 2),	"setxattrs")	    \
	f(RESETXATTRS,	__CEPH_OSD_OP(WR, ATTR, 3),	"resetxattrs")	    \
	f(RMXATTR,	__CEPH_OSD_OP(WR, ATTR, 4),	"rmxattr")	    \
									    \
	/** subop **/							    \
	f(PULL,		__CEPH_OSD_OP1(SUB, 1),		"pull")		    \
	f(PUSH,		__CEPH_OSD_OP1(SUB, 2),		"push")		    \
	f(BALANCEREADS,	__CEPH_OSD_OP1(SUB, 3),		"balance-reads")    \
	f(UNBALANCEREADS, __CEPH_OSD_OP1(SUB, 4),	"unbalance-reads")  \
	f(SCRUB,	__CEPH_OSD_OP1(SUB, 5),		"scrub")	    \
	f(SCRUB_RESERVE, __CEPH_OSD_OP1(SUB, 6),	"scrub-reserve")    \
	f(SCRUB_UNRESERVE, __CEPH_OSD_OP1(SUB, 7),	"scrub-unreserve")  \
	/* 8 used to be scrub-stop */					\
	f(SCRUB_MAP,	__CEPH_OSD_OP1(SUB, 9),		"scrub-map")	    \
									    \
	/** exec **/							    \
	/* note: the RD bit here is wrong; see special-case below in helper */ \
	f(CALL,		__CEPH_OSD_OP(RD, EXEC, 1),	"call")		    \
									    \
	/** pg **/							    \
	f(PGLS,		__CEPH_OSD_OP(RD, PG, 1),	"pgls")		    \
	f(PGLS_FILTER,	__CEPH_OSD_OP(RD, PG, 2),	"pgls-filter")	    \
	f(PG_HITSET_LS,	__CEPH_OSD_OP(RD, PG, 3),	"pg-hitset-ls")	    \
	f(PG_HITSET_GET, __CEPH_OSD_OP(RD, PG, 4),	"pg-hitset-get")    \
	f(PGNLS,	__CEPH_OSD_OP(RD, PG, 5),	"pgnls")	    \
	f(PGNLS_FILTER,	__CEPH_OSD_OP(RD, PG, 6),	"pgnls-filter")     \
	f(SCRUBLS,      __CEPH_OSD_OP(RD, PG, 7),       "scrubls")          \
	f(PG_POOL_MIGRATION_RESERVE, __CEPH_OSD_OP(WR, PG, 8), "pg-pool-migration-reserve") \
	f(PG_POOL_MIGRATION_RELEASE, __CEPH_OSD_OP(WR, PG, 9), "pg-pool-migration-release") \

// 枚举值来自显式组合的操作码，不能按列表位置推算。
enum {
#define GENERATE_ENUM_ENTRY(op, opcode, str)	CEPH_OSD_OP_##op = (opcode),
__CEPH_FORALL_OSD_OPS(GENERATE_ENUM_ENTRY)
#undef GENERATE_ENUM_ENTRY
};

// 只判断数据类别，读取和删除都属于这一类。
static inline int ceph_osd_op_type_data(int op)
{
	return (op & CEPH_OSD_OP_TYPE) == CEPH_OSD_OP_TYPE_DATA;
}
// 按类型位识别扩展属性操作，是否写入另查模式。
static inline int ceph_osd_op_type_attr(int op)
{
	return (op & CEPH_OSD_OP_TYPE) == CEPH_OSD_OP_TYPE_ATTR;
}
// 对象类调用需要进一步检查方法权限。
static inline int ceph_osd_op_type_exec(int op)
{
	return (op & CEPH_OSD_OP_TYPE) == CEPH_OSD_OP_TYPE_EXEC;
}
// 放置组级操作可在没有单一目标对象的情况下执行。
static inline int ceph_osd_op_type_pg(int op)
{
	return (op & CEPH_OSD_OP_TYPE) == CEPH_OSD_OP_TYPE_PG;
}

// 只有整个模式字段为子操作时才命中。
static inline int ceph_osd_op_mode_subop(int op)
{
	return (op & CEPH_OSD_OP_MODE) == CEPH_OSD_OP_MODE_SUB;
}
// 读改写也含读位，类方法则需另查方法声明才能确定读写行为。
static inline int ceph_osd_op_mode_read(int op)
{
	// 排除类调用后才把读位作为读取依据。
	return (op & CEPH_OSD_OP_MODE_RD) &&
		op != CEPH_OSD_OP_CALL;
}
// 检查写位即可同时覆盖纯写与读改写。
static inline int ceph_osd_op_mode_modify(int op)
{
	// 返回掩码值，判断非零即可。
	return op & CEPH_OSD_OP_MODE_WR;
}
// 缓存控制模式独立于普通读写位。
static inline int ceph_osd_op_mode_cache(int op)
{
	return op & CEPH_OSD_OP_MODE_CACHE;
}
// 主副本只对下列操作检查通用范围中的旧截断哨兵。
static inline bool ceph_osd_op_uses_extent(int op)
{
	switch(op) {
	// 普通读、稀疏读和范围查询共用截断信息。
	case CEPH_OSD_OP_READ:
	case CEPH_OSD_OP_MAPEXT:
	case CEPH_OSD_OP_MASKTRUNC:
	case CEPH_OSD_OP_SPARSE_READ:
	case CEPH_OSD_OP_SYNC_READ:
	// 写入和截断等操作也需要识别旧截断哨兵。
	case CEPH_OSD_OP_WRITE:
	case CEPH_OSD_OP_WRITEFULL:
	case CEPH_OSD_OP_TRUNCATE:
	case CEPH_OSD_OP_ZERO:
	case CEPH_OSD_OP_APPEND:
	case CEPH_OSD_OP_TRIMTRUNC:
	// 范围比较虽然只读，也使用相同字段。
	case CEPH_OSD_OP_CMPEXT:
		return true;
	// 重复写和校验各有专用布局，即使带偏移也不能读取通用截断序号。
	default:
		return false;
	}
}

/*
 * note that the following tmap stuff is also defined in the ceph librados.h
 * and objclass.h. Any modification here needs to be updated there
 */
// 旧键值更新流用单字节指令区分头部、写入、创建和删除。
#define CEPH_OSD_TMAP_HDR 'h'
#define CEPH_OSD_TMAP_SET 's'
#define CEPH_OSD_TMAP_CREATE 'c' /* create key */
#define CEPH_OSD_TMAP_RM  'r'
#define CEPH_OSD_TMAP_RMSLOPPY 'R'

extern const char *ceph_osd_op_name(int op);

/*
 * osd op flags
 *
 * An op may be READ, WRITE, or READ|WRITE.
 */
// 整个请求共用这些标志，单个子操作的选项另有字段。
enum {
	// 普通确认和持久化确认表达不同进度，需按回复标志区分。
	CEPH_OSD_FLAG_ACK =            0x0001,  /* want (or is) "ack" ack */
	CEPH_OSD_FLAG_ONNVRAM =        0x0002,  /* want (or is) "onnvram" ack */
	CEPH_OSD_FLAG_ONDISK =         0x0004,  /* want (or is) "ondisk" ack */
	// 重发标志描述尝试状态，读写位描述整批操作可能访问的内容。
	CEPH_OSD_FLAG_RETRY =          0x0008,  /* resend attempt */
	CEPH_OSD_FLAG_READ =           0x0010,  /* op may read */
	CEPH_OSD_FLAG_WRITE =          0x0020,  /* op may write */
	// 强制快照顺序时，写入方的上下文落后会得到旧快照上下文错误。
	CEPH_OSD_FLAG_ORDERSNAP =      0x0040,  /* EOLDSNAP if snapc is out of order */
	CEPH_OSD_FLAG_PEERSTAT_OLD =   0x0080,  /* DEPRECATED msg includes osd_peer_stat */
	// 均衡读允许从副本读取，不能由此推断请求一定到了主副本。
	CEPH_OSD_FLAG_BALANCE_READS =  0x0100,
	CEPH_OSD_FLAG_PARALLELEXEC =   0x0200,  /* execute op in parallel */
	// 放置组级请求不以单个对象作为操作目标。
	CEPH_OSD_FLAG_PGOP =           0x0400,  /* pg op, no object */
	CEPH_OSD_FLAG_EXEC =           0x0800,  /* op may exec */
	CEPH_OSD_FLAG_EXEC_PUBLIC =    0x1000,  /* DEPRECATED op may exec (public) */
	// 就近读取与要求并发读写有序分别控制选址和顺序。
	CEPH_OSD_FLAG_LOCALIZE_READS = 0x2000,  /* read from nearby replica, if any */
	CEPH_OSD_FLAG_RWORDERED =      0x4000,  /* order wrt concurrent reads */
	// 绕过缓存处理、跳过读写锁和忽略覆盖池分别作用于不同阶段。
	CEPH_OSD_FLAG_IGNORE_CACHE =   0x8000,  /* ignore cache logic */
	CEPH_OSD_FLAG_SKIPRWLOCKS =   0x10000,  /* skip rw locks */
	CEPH_OSD_FLAG_IGNORE_OVERLAY =0x20000,  /* ignore pool overlay */
	CEPH_OSD_FLAG_FLUSH =         0x40000,  /* this is part of flush */
	// 直接定位克隆时按克隆编号解释快照。
	CEPH_OSD_FLAG_MAP_SNAP_CLONE =0x80000,  /* map snap direct to clone id
						 */
	// 即使池自行管理快照，也要求采用请求携带的上下文。
	CEPH_OSD_FLAG_ENFORCE_SNAPC    =0x100000,  /* use snapc provided even if
						      pool uses pool snaps */
	// 只有已知重定向位生效时才能可靠解释重定向状态。
	CEPH_OSD_FLAG_REDIRECTED   = 0x200000,  /* op has been redirected */
	CEPH_OSD_FLAG_KNOWN_REDIR = 0x400000,  /* redirect bit is authoritative */
	// 容量已满时尝试执行和强制执行使用不同标志。
	CEPH_OSD_FLAG_FULL_TRY =    0x800000,  /* try op despite full flag */
	CEPH_OSD_FLAG_FULL_FORCE = 0x1000000,  /* force op despite full flag */
	CEPH_OSD_FLAG_IGNORE_REDIRECT = 0x2000000,  /* ignore redirection */
	// 允许逐项返回非负结果及对应数据，整批返回值无法替代逐项结果。
	CEPH_OSD_FLAG_RETURNVEC = 0x4000000, /* allow overall result >= 0, and return >= 0 and buffer for each op in opvec */
	CEPH_OSD_FLAG_SUPPORTSPOOLEIO = 0x8000000,   /* client understands pool EIO flag */
	// 纠删码直读可只访问目标分片。
	CEPH_OSD_FLAG_EC_DIRECT_READ = 0x10000000,  /* Erasure code doing a partial read direct to OSD. */
	// 置位后把暂时不可用返回调用方，否则客户端可清除直读标志后重新提交。
	CEPH_OSD_FLAG_FAIL_ON_EAGAIN = 0x20000000,  /* -EAGAIN will not retry, but fail IO. */
	// 强制目标生效时才按指定设备发送。
	CEPH_OSD_FLAG_FORCE_OSD = 0x40000000,  /* osd field contains a forced target. */
};

// Indicates an IO which is direct-to-OSD and may not be on the primary.
// 重新走主副本路径时需一起清除这三类直读选择。
#define CEPH_OSD_FLAGS_DIRECT_READ (CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS | CEPH_OSD_FLAG_EC_DIRECT_READ)

// 以下标志只影响操作向量中的当前一项。
enum {
	// 排他创建要求对象此前不存在。
	CEPH_OSD_OP_FLAG_EXCL = 0x1,      /* EXCL object create */
	// 保留子项错误并允许后续操作继续，但暂时不可用和仍在执行不会被吞掉。
	CEPH_OSD_OP_FLAG_FAILOK = 0x2,    /* continue despite failure */
	// 访问模式与预计复用情况给存储层作缓存提示。
	CEPH_OSD_OP_FLAG_FADVISE_RANDOM     = 0x4, /* the op is random */
	CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL = 0x8, /* the op is sequential */
	CEPH_OSD_OP_FLAG_FADVISE_WILLNEED   = 0x10,/* data will be accessed in the near future */
	CEPH_OSD_OP_FLAG_FADVISE_DONTNEED   = 0x20,/* data will not be accessed in the near future */
	CEPH_OSD_OP_FLAG_FADVISE_NOCACHE   = 0x40, /* data will be accessed only once by this client */
	// 需要引用计数时由该位标识相关操作。
	CEPH_OSD_OP_FLAG_WITH_REFERENCE   = 0x80, /* need reference couting */
	CEPH_OSD_OP_FLAG_SCRUB = 0x100,	/* hint ObjectStore for deep-scrub ops
									 * Marks op as scrub or deep-scrub operations.
									 * This flag allows ObjectStore to identify scrub-originated ops
									 * and handle them separately from normal ops,
									 * apply scrub-specific behavior (e.g. bypassing clean cache)
									 */
};

// 快照上下文过旧需要更新上下文，原样重发无法改变顺序。
#define EOLDSNAPC    85  /* ORDERSNAP flag set; writer has old snapc*/
// 新旧封禁名称沿用同一错误编号。
#define EBLOCKLISTED 108 /* blocklisted */
#define EBLACKLISTED 108 /* deprecated */
#define EQUARANTINED 1000

/* xattr comparison */
// 比较条件单独编码，大小关系还取决于下方值类型。
enum {
	CEPH_OSD_CMPXATTR_OP_EQ  = 1,
	CEPH_OSD_CMPXATTR_OP_NE  = 2,
	CEPH_OSD_CMPXATTR_OP_GT  = 3,
	CEPH_OSD_CMPXATTR_OP_GTE = 4,
	CEPH_OSD_CMPXATTR_OP_LT  = 5,
	CEPH_OSD_CMPXATTR_OP_LTE = 6
};

// 同一串字节可按字符串或无符号整数解释，比较前须选择一致的模式。
enum {
	CEPH_OSD_CMPXATTR_MODE_STRING = 1,
	CEPH_OSD_CMPXATTR_MODE_U64    = 2
};

// 复制操作对源端读取有独立选项，不能直接套用目标请求标志。
enum {
	// 回刷来源、覆盖池和缓存处理可分别指定。
	CEPH_OSD_COPY_FROM_FLAG_FLUSH = 1,     /* part of a flush operation */
	CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY = 2,  /* ignore pool overlay */
	CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE = 4, /* ignore osd cache logic */
	CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE = 8, /* map snap direct to
						     * cloneid */
	// 有序复制和携带截断信息是两项独立要求。
	CEPH_OSD_COPY_FROM_FLAG_RWORDERED = 16, /* order with write */
	CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ = 32, /* use provided truncate_{seq,size} (copy-from2 only) */
	// 池迁移区分普通复制、必须已有预留以及需更新克隆集合的情况。
	CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION = 64, /* pool migration copy */
	CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION_HAS_RES = 128, /* pool migration copy which must have reservations */
	// 该位超出旧八位字段，只能通过扩展标志传递。
	CEPH_OSD_COPY_FROM_FLAG2_POOL_MIGRATION_HAS_CLONES = 256, /* pool migration copy head object and update snapset */
};

// 服务端用此集合排除未知复制标志，再合并新旧字段。
#define CEPH_OSD_COPY_FROM_FLAGS                            \
	(CEPH_OSD_COPY_FROM_FLAG_FLUSH |                    \
	 CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY |           \
	 CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE |             \
	 CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE |           \
	 CEPH_OSD_COPY_FROM_FLAG_RWORDERED |                \
	 CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ |             \
	 CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION |           \
	 CEPH_OSD_COPY_FROM_FLAG_POOL_MIGRATION_HAS_RES |   \
	 CEPH_OSD_COPY_FROM_FLAG2_POOL_MIGRATION_HAS_CLONES)

// 转换时允许缺少旧键值数据，避免把空数据当成转换失败。
enum {
	CEPH_OSD_TMAP2OMAP_NULLOK = 1,
};

// 注销为零，其余操作保留低位一以兼容旧监听协议。
enum {
	CEPH_OSD_WATCH_OP_UNWATCH = 0,
	CEPH_OSD_WATCH_OP_LEGACY_WATCH = 1,
	/* note: use only ODD ids to prevent pre-giant code from
	   interpreting the op as UNWATCH */
	// 新建注册、恢复已有注册和保活分别使用不同操作码。
	CEPH_OSD_WATCH_OP_WATCH = 3,
	CEPH_OSD_WATCH_OP_RECONNECT = 5,
	CEPH_OSD_WATCH_OP_PING = 7,
};

// 算法编号决定每块返回值的宽度，零也是有效选择。
enum {
	CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH32 = 0,
	CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64 = 1,
	CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C   = 2
};

const char *ceph_osd_watch_op_name(int o);

// 分配提示描述预计访问方式和寿命，不能据此推算实际写入长度。
enum {
	// 读写方向各有顺序和随机提示。
	CEPH_OSD_ALLOC_HINT_FLAG_SEQUENTIAL_WRITE = 1,
	CEPH_OSD_ALLOC_HINT_FLAG_RANDOM_WRITE = 2,
	CEPH_OSD_ALLOC_HINT_FLAG_SEQUENTIAL_READ = 4,
	CEPH_OSD_ALLOC_HINT_FLAG_RANDOM_READ = 8,
	// 追加、不可变及寿命提示可供后端选择分配方式。
	CEPH_OSD_ALLOC_HINT_FLAG_APPEND_ONLY = 16,
	CEPH_OSD_ALLOC_HINT_FLAG_IMMUTABLE = 32,
	CEPH_OSD_ALLOC_HINT_FLAG_SHORTLIVED = 64,
	CEPH_OSD_ALLOC_HINT_FLAG_LONGLIVED = 128,
	// 可压缩性提示独立于是否为日志数据。
	CEPH_OSD_ALLOC_HINT_FLAG_COMPRESSIBLE = 256,
	CEPH_OSD_ALLOC_HINT_FLAG_INCOMPRESSIBLE = 512,
	CEPH_OSD_ALLOC_HINT_FLAG_LOG = 1024,
};

const char *ceph_osd_alloc_hint_flag_name(int f);

// 退避按对象范围生效，客户端登记、确认和解除分三步。
enum {
	// 收到阻塞通知后按放置组和起点登记，并另建编号索引。
	CEPH_OSD_BACKOFF_OP_BLOCK = 1,
	// 回送原地图时期，使服务端能识别分裂前的旧确认。
	CEPH_OSD_BACKOFF_OP_ACK_BLOCK = 2,
	// 按编号移除退避记录，再检查范围内待重发的请求。
	CEPH_OSD_BACKOFF_OP_UNBLOCK = 3,
};

const char *ceph_osd_backoff_op_name(int op);

/*
 * an individual object operation.  each may be accompanied by some data
 * payload
 */
// 每个操作占固定长度的描述符，可变负载按操作顺序另行拼接。
struct ceph_osd_op {
	// 操作码决定下方联合体中哪组字段有效。
	__le16 op;           /* CEPH_OSD_OP_* */
	// 逐项标志只控制当前描述符。
	__le32 flags;        /* CEPH_OSD_OP_FLAG_* */
	// 所有参数共享一块空间，不能按出现顺序依次解码。
	union {
		// 通用范围操作可同时携带截断边界和代次。
		struct {
			// 对象内字节偏移与操作长度，不一定等于随包数据量。
			__le64 offset, length;
			// 同一截断代次对应的对象大小，以字节计。
			__le64 truncate_size;
			// 区分新旧截断，防止把过期写入按新边界处理。
			__le32 truncate_seq;
		} __attribute__ ((packed)) extent;
		// 名称和值按各自字节数从负载中取出。
		struct {
			// 属性名长度不依赖终止符。
			__le32 name_len;
			// 属性值可含零字节。
			__le32 value_len;
			// 指定相等或大小比较条件。
			__u8 cmp_op;       /* CEPH_OSD_CMPXATTR_OP_* */
			// 决定比较字符串还是整数。
			__u8 cmp_mode;     /* CEPH_OSD_CMPXATTR_MODE_* */
		} __attribute__ ((packed)) xattr;
		// 类调用负载先给出类和方法，再给方法输入。
		struct {
			// 类名长度只占一字节。
			__u8 class_len;
			// 方法名紧随类名，按此字节数截取。
			__u8 method_len;
			// 参数个数字段与输入字节长度分开保存。
			__u8 argc;
			// 方法输入长度不含前面的名称。
			__le32 indata_len;
		} __attribute__ ((packed)) cls;
		// 放置组枚举按批次返回对象。
		struct {
			// 本次要求的条目数量。
			__le64 count;
			// 标记枚举序列开始时的地图版本。
			__le32 start_epoch; /* for the pgls sequence */
		} __attribute__ ((packed)) pgls;
	        // 回滚等操作单独指定目标快照。
	        struct {
		        // 快照编号占满六十四位，保留特殊值。
		        __le64 snapid;
	        } __attribute__ ((packed)) snap;
		// 监听请求携带注册身份和连接存活参数。
		struct {
			// 客户端用此标识关联监听和后续通知。
			__le64 cookie;
			// 历史版本槽保留以维持后续字段偏移。
			__le64 ver;     /* no longer used */
			// 区分注册、注销、重连和保活。
			__u8 op;	/* CEPH_OSD_WATCH_OP_* */
			// 同一监听的不同注册代次可据此区分。
			__u32 gen;      /* registration generation */
			// 超时按秒计，传零时服务端采用配置值。
			__u32 timeout; /* connection timeout */
		} __attribute__ ((packed)) watch;
		// 通知使用独立的回传标识。
		struct {
			// 通知方据此匹配异步完成事件。
			__le64 cookie;
		} __attribute__ ((packed)) notify;
		// 版本断言要求对象符合预期版本。
		struct {
			// 保留前八字节以兼容既有参数布局。
			__le64 unused;
			// 比较用的版本位于第二个整数槽。
			__le64 ver;
		} __attribute__ ((packed)) assert_ver;
		// 旧范围克隆同时描述源和目标位置。
		struct {
			// 目标起点和复制量均以字节计。
			__le64 offset, length;
			// 源起点独立于目标偏移。
			__le64 src_offset;
		} __attribute__ ((packed)) clonerange;
		// 分批拉取复制数据时限制单次回复。
		struct {
			// 给出本次允许返回的数据字节预算。
			__le64 max;     /* max data in reply */
		} __attribute__ ((packed)) copy_get;
		// 复制源的快照和版本共同限定读取视图。
		struct {
			// 指定源对象所属快照。
			__le64 snapid;
			// 用预期源版本检查分批复制期间对象是否变化。
			__le64 src_version;
			// 老字段只能容纳低八位选项。
			__u8 flags; /* CEPH_OSD_COPY_FROM_FLAG_* */
			/*
			 * CEPH_OSD_OP_FLAG_FADVISE_*: fadvise flags
			 * for src object, flags for dest object are in
			 * ceph_osd_op::flags.
			 */
			// 只提示源端读取行为，目标端使用描述符公共标志。
			__le32 src_fadvise_flags;
			// 扩展字段可携带超过八位的迁移选项。
			__le32 flags2; /* CEPH_OSD_COPY_FROM_FLAG2_* */
		} __attribute__ ((packed)) copy_from;
		// 按时间查找目标命中集。
		struct {
			// 以秒和纳秒表示查询时间。
			struct ceph_timespec stamp;
		} __attribute__ ((packed)) hit_set_get;
		// 旧映射转换选项单独占一字节。
		struct {
			// 允许空数据时可接受源映射缺失。
			__u8 flags;
		} __attribute__ ((packed)) tmap2omap;
		// 分配提示将对象总量与单次写入规模分开。
		struct {
			// 预计最终对象大小，单位为字节。
			__le64 expected_object_size;
			// 预计每次写入的字节数。
			__le64 expected_write_size;
			// 组合访问方式、寿命和压缩倾向。
			__le32 flags;  /* CEPH_OSD_OP_ALLOC_HINT_FLAG_* */
		} __attribute__ ((packed)) alloc_hint;
		// 重复写只传一份模式数据。
		struct {
			// 开始展开模式的对象内字节位置。
			__le64 offset;
			// 展开后需要覆盖的总字节数。
			__le64 length;
			// 随包发送的一份模式长度，可小于总覆盖范围。
			__le64 data_length;
		} __attribute__ ((packed)) writesame;
		// 分块校验使用专用参数，不能套用截断字段。
		struct {
			// 从对象内指定字节位置开始校验。
			__le64 offset;
			// 指定待校验范围的字节数。
			__le64 length;
			// 分块大小为零时把读得的数据作为一块，非零时需检查整除关系。
			__le32 chunk_size;
			// 按算法编号解释初值和结果宽度。
			__u8 type;              /* CEPH_OSD_CHECKSUM_OP_TYPE_* */
		} __attribute__ ((packed)) checksum;
		// 池迁移同时申请容量和对象数量额度。
		struct {
		        // 所需空间按字节计。
		        __le64 num_bytes;
		        // 对象数量单独计数，不能由总字节数推得。
		        __le64 num_objects;
		} __attribute__ ((packed)) pool_migration_reserve;
	} __attribute__ ((packed));
	// 请求按输入长度、回复按输出长度切分数据，零长度项不推进数据游标。
	__le32 payload_len;
} __attribute__ ((packed));

/*
 * Check the compatibility of struct ceph_osd_op
 *  (2+4+(2*8+8+4)+4) = (sizeof(ceph_osd_op::op) +
 *                     sizeof(ceph_osd_op::flags) +
 *                     sizeof(ceph_osd_op::extent) +
 *                     sizeof(ceph_osd_op::payload_len))
 */
// 固定描述符必须保持三十八字节，改变联合体大小会破坏相邻操作的边界。
#ifdef __cplusplus
static_assert(sizeof(ceph_osd_op) == (2+4+(2*8+8+4)+4),
              "sizeof(ceph_osd_op) breaks the compatibility");
#endif

// 旧回复头后依次放操作数组和对象名，二者都不计入固定头大小。
struct ceph_osd_reply_head {
	// 区分客户端不同运行实例。
	__le32 client_inc;                /* client incarnation */
	// 指明本次回复代表的确认阶段。
	__le32 flags;
	// 携带旧格式对象放置参数。
	struct ceph_object_layout layout;
	// 处理请求时所用的对象存储地图版本。
	__le32 osdmap_epoch;
	// 重放未提交请求时保留原更新版本。
	struct ceph_eversion reassert_version; /* for replaying uncommitted */

	// 整体操作结果按协议错误码解释。
	__le32 result;                    /* result code */

	// 操作数组之后的对象名字节数。
	__le32 object_len;                /* length of object name */
	// 记录数组元素个数，不能当作字节数。
	__le32 num_ops;
	// 从固定头末尾开始按操作数定位后续名称。
	struct ceph_osd_op ops[0];  /* ops[], object */
} __attribute__ ((packed));

#ifndef __KERNEL__
#undef __le16
#undef __le32
#undef __le64
#endif

#endif
