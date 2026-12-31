#ifndef CEPH_MSGR_H
#define CEPH_MSGR_H

#ifndef __KERNEL__
#include <sys/socket.h> // for struct sockaddr_storage
#endif

#include "include/int_types.h"

/* See comment in ceph_fs.h.  */
#ifndef __KERNEL__
#include "byteorder.h"
#define __le16 ceph_le16
#define __le32 ceph_le32
#define __le64 ceph_le64
#endif

/*
 * Data types for message passing layer used by Ceph.
 */

// 监视器的一代和二代默认监听端口不同，选址时须结合地址协议类型。
#define CEPH_MON_PORT_LEGACY    6789  /* legacy default monitor port */
#define CEPH_MON_PORT_IANA      3300  /* IANA monitor port */

/*
 * tcp connection banner.  include a protocol version. and adjust
 * whenever the wire protocol changes.  try to keep this string length
 * constant.
 */
// 一代连接先核对固定版本串，再解释后续地址和握手结构。
#define CEPH_BANNER "ceph v027"


/*
 * messenger V2 connection banner prefix.
 * The full banner string should have the form: "ceph v2\n<le16>"
 * the 2 bytes are the length of the remaining banner.
 */
// 二代前缀后先读小端十六位长度，再按字节数接收剩余握手内容。
#define CEPH_BANNER_V2_PREFIX "ceph v2\n"

/*
 * messenger V2 features
 */
// 二代传输特性独立编号，首代位无需附加代际标记。
#define CEPH_MSGR2_INCARNATION_1 (0ull)

// 单个位用于通告，完整掩码用于识别复用后的语义。
#define DEFINE_MSGR2_FEATURE(bit, incarnation, name)               \
	const static uint64_t CEPH_MSGR2_FEATURE_##name = (1ULL << bit); \
	const static uint64_t CEPH_MSGR2_FEATUREMASK_##name =            \
			(1ULL << bit | CEPH_MSGR2_INCARNATION_##incarnation);

// 只有业务位及所属代际标记全部存在时才启用该能力。
#define HAVE_MSGR2_FEATURE(x, name) \
	(((x) & (CEPH_MSGR2_FEATUREMASK_##name)) == (CEPH_MSGR2_FEATUREMASK_##name))

// 修订版决定帧格式，压缩位只表示允许继续协商压缩。
DEFINE_MSGR2_FEATURE(0, 1, REVISION_1)   // msgr2.1
DEFINE_MSGR2_FEATURE(1, 1, COMPRESSION)  // on-wire compression

/*
 * Features supported.  Should be everything above.
 */
// 同时通告修订版和压缩支持，不意味着每帧都会压缩。
#define CEPH_MSGR2_SUPPORTED_FEATURES \
	(CEPH_MSGR2_FEATURE_REVISION_1 | \
	 CEPH_MSGR2_FEATURE_COMPRESSION | \
	 0ULL)

// 此处没有强制要求的传输特性，连接策略仍可另设要求。
#define CEPH_MSGR2_REQUIRED_FEATURES (0ULL)



/*
 * Rollover-safe type and comparator for 32-bit sequence numbers.
 * Comparator returns -1, 0, or 1.
 */
// 三十二位序号用于会发生回绕的协议计数。
typedef __u32 ceph_seq_t;

// 调用方应判断差值符号，结果未归一化为正负一。
static inline __s32 ceph_seq_cmp(__u32 a, __u32 b)
{
       // 这里先转有符号数再相减，跨符号边界时需留意有符号溢出。
       return (__s32)a - (__s32)b;
}


/*
 * entity_name -- logical name for a process participating in the
 * network, e.g. 'mds0' or 'osd3'.
 */
// 逻辑身份与网络地址分开传递，同一编号需结合角色解释。
struct ceph_entity_name {
	// 类型位区分监视器、元数据服务、对象服务和客户端等角色。
	__u8 type;      /* CEPH_ENTITY_TYPE_* */
	// 角色内的数字标识按小端保存。
	__le64 num;
} __attribute__ ((packed));

// 用一字节表示角色集合。
typedef uint8_t entity_type_t;

// 单个角色各占一位，便于组合允许的对端类型。
#define CEPH_ENTITY_TYPE_MON    0x01
#define CEPH_ENTITY_TYPE_MDS    0x02
#define CEPH_ENTITY_TYPE_OSD    0x04
#define CEPH_ENTITY_TYPE_CLIENT 0x08
#define CEPH_ENTITY_TYPE_MGR    0x10
#define CEPH_ENTITY_TYPE_AUTH   0x20

// 通配值覆盖所有角色位。
#define CEPH_ENTITY_TYPE_ANY    0xFF

// 将角色编号映射为对应名称。
extern const char *ceph_entity_type_name(int type);

/*
 * entity_addr -- network address
 */
// 旧地址记录固定携带协议类别、进程标记和套接字地址。
struct ceph_entity_addr {
	// 地址协议类型与下方套接字的地址族分开。
	__le32 type;
	// 即便地址端口相同，也可据此区分不同进程实例。
	__le32 nonce;  /* unique id for process (e.g. pid) */
	// 固定空间容纳不同地址族的地址和端口。
	struct sockaddr_storage in_addr;
} __attribute__ ((packed));

// 把逻辑实体绑定到一个具体通信端点。
struct ceph_entity_inst {
	// 角色与编号标识消息主体。
	struct ceph_entity_name name;
	// 地址和进程标记指明该主体的具体实例。
	struct ceph_entity_addr addr;
} __attribute__ ((packed));


/* used by message exchange protocol */
// 一代握手成功可开始传消息，重置则要求丢弃旧会话状态再协商。
#define CEPH_MSGR_TAG_READY         1  /* server->client: ready for messages */
#define CEPH_MSGR_TAG_RESETSESSION  2  /* server->client: reset, try again */
// 双向同时建连时等待竞争连接完成，避免两边各保留一条。
#define CEPH_MSGR_TAG_WAIT          3  /* server->client: wait for racing
					  incoming connection */
// 会话重试只推进本会话计数，全局重试则更新主机连接序号。
#define CEPH_MSGR_TAG_RETRY_SESSION 4  /* server->client + cseq: try again
					  with higher cseq */
#define CEPH_MSGR_TAG_RETRY_GLOBAL  5  /* server->client + gseq: try again
					  with higher gseq */
// 进入消息交换后按标签区分关闭、消息正文和累计确认。
#define CEPH_MSGR_TAG_CLOSE         6  /* closing pipe */
#define CEPH_MSGR_TAG_MSG           7  /* message */
// 确认的是传输序号，不能作为对象写入已落盘的依据。
#define CEPH_MSGR_TAG_ACK           8  /* message ack */
#define CEPH_MSGR_TAG_KEEPALIVE     9  /* just a keepalive byte! */
// 版本、认证和必需能力不匹配分别返回不同握手结果。
#define CEPH_MSGR_TAG_BADPROTOVER  10  /* bad protocol version */
#define CEPH_MSGR_TAG_BADAUTHORIZER 11 /* bad authorizer */
#define CEPH_MSGR_TAG_FEATURES      12 /* insufficient features */
// 恢复会话时交换已经看到的序号，发送方据此裁掉无需重发的消息。
#define CEPH_MSGR_TAG_SEQ           13 /* 64-bit int follows with seen seq number */
// 新保活探测可用应答携回的时间关联原请求。
#define CEPH_MSGR_TAG_KEEPALIVE2     14
#define CEPH_MSGR_TAG_KEEPALIVE2_ACK 15  /* keepalive reply */
#define CEPH_MSGR_TAG_CHALLENGE_AUTHORIZER 16  /* ceph v2 doing server challenge */

/*
 * connection negotiation
 */
// 一代发起方给出连接身份和能力，认证数据紧随定长部分。
struct ceph_msg_connect {
	// 接收端用本地必需集合找出对端缺少的能力。
	__le64 features;     /* supported feature bits */
	// 对端角色决定适用的连接策略。
	__le32 host_type;    /* CEPH_ENTITY_TYPE_* */
	// 跨会话比较发起端的新旧连接。
	__le32 global_seq;   /* count connections initiated by this host */
	// 在同一会话内区分各次重连尝试。
	__le32 connect_seq;  /* count connections initiated in this session */
	// 使用双方角色对应的上层协议版本。
	__le32 protocol_version;
	// 指定随附认证数据的解释方式。
	__le32 authorizer_protocol;
	// 后续认证数据的字节数，不含本头。
	__le32 authorizer_len;
	// 通告是否允许丢弃发送中的消息。
	__u8  flags;         /* CEPH_MSG_CONNECT_* */
} __attribute__ ((packed));

// 发起方先按返回标签区分成功、重试或拒绝，再使用相应字段。
struct ceph_msg_connect_reply {
	// 指示下一步握手动作，不能仅凭收到回复判定连通。
	__u8 tag;
	// 成功路径还要检查应答是否覆盖本端必需能力。
	__le64 features;     /* feature bits for this session */
	// 全局重试以返回值为依据更新发起端序号。
	__le32 global_seq;
	// 会话重试使用该计数避开过时的连接尝试。
	__le32 connect_seq;
	// 供对端核对所选通信协议。
	__le32 protocol_version;
	// 确定固定回复头后应读取多少认证字节。
	__le32 authorizer_len;
	// 传递应答方选择的连接行为。
	__u8 flags;
} __attribute__ ((packed));

// 允许丢失的连接不要求按可靠会话方式重发未确认消息。
#define CEPH_MSG_CONNECT_LOSSY  1  /* messages i send may be safely dropped */


/*
 * message header
 */
// 旧格式保留完整来源和原始来源实例，不能按精简头大小读取。
struct ceph_msg_header_old {
	// 会话序号跟踪传输进度，事务号关联业务请求与回复。
	__le64 seq;       /* message seq# for this session */
	__le64 tid;       /* transaction id */
	// 消息种类、调度优先级与正文编码版本分别解释。
	__le16 type;      /* message type */
	__le16 priority;  /* priority.  higher value == higher priority */
	__le16 version;   /* version of message encoding */

	// 三段字节数按主负载、中间段、数据段顺序排列。
	__le32 front_len; /* bytes in main payload */
	__le32 middle_len;/* bytes in middle payload */
	__le32 data_len;  /* bytes of data payload */
	// 接收方只需低位页内偏移来安排数据对齐。
	__le16 data_off;  /* sender: include full offset;
			     receiver: mask against ~PAGE_MASK */

	// 转发时可分别表达当前来源和初始来源。
	struct ceph_entity_inst src, orig_src;
	// 保留槽仍占空间，末尾校验覆盖其前面的头部字节。
	__le32 reserved;
	__le32 crc;       /* header crc32c */
} __attribute__ ((packed));

// 一代精简头按固定布局传输，接收方据三段长度安排缓冲和限流。
struct ceph_msg_header {
	// 会话序号用于去重和确认，重连时还可判断重发范围。
	__le64 seq;       /* message seq# for this session */
	// 请求与回复用事务号配对，独立于传输顺序。
	__le64 tid;       /* transaction id */
	// 消息工厂据此选择具体解码器。
	__le16 type;      /* message type */
	// 优先级数值越高，调度优先级越高。
	__le16 priority;  /* priority.  higher value == higher priority */
	// 描述当前正文格式，最低兼容版本另列。
	__le16 version;   /* version of message encoding */

	// 主负载字节数界定消息专用字段。
	__le32 front_len; /* bytes in main payload */
	// 中间段单独计长，空段不占正文空间。
	__le32 middle_len;/* bytes in middle payload */
	// 数据段长度按字节计，不包含后面的消息尾。
	__le32 data_len;  /* bytes of data payload */
	// 对齐提示只影响数据落在接收页内的位置。
	__le16 data_off;  /* sender: include full offset;
			     receiver: mask against ~PAGE_MASK */

	// 仅保留来源的逻辑名称，地址由连接上下文提供。
	struct ceph_entity_name src;

	/* oldest code we think can decode this.  unknown if zero. */
	// 高于本地可读版本时不能按旧格式解码，零表示未知。
	__le16 compat_version;
	// 保留字段也占据头部校验之前的固定位置。
	__le16 reserved;
	// 头部校验与尾部三段负载校验各自独立。
	__le32 crc;       /* header crc32c */
} __attribute__ ((packed));

// 二代帧另行描述各段长度，消息头可捎带反方向的累计确认。
struct ceph_msg_header2 {
	// 发送侧为本消息分配递增序号。
	__le64 seq;       /* message seq# for this session */
	// 沿用业务事务号，使应答能找到原请求。
	__le64 tid;       /* transaction id */
	// 类型、优先级和编码版本从通用消息头转入。
	__le16 type;      /* message type */
	__le16 priority;  /* priority.  higher value == higher priority */
	__le16 version;   /* version of message encoding */

	// 预留数据前填充长度，当前二代发送路径填零。
	__le32 data_pre_padding_len;
	// 保留原数据段的对齐提示。
	__le16 data_off;  /* sender: include full offset;
			     receiver: mask against ~PAGE_MASK */

	// 发送方在连接锁内读取已收序号并清空待确认计数，避免与接收更新交错。
	__le64 ack_seq;
	// 从通用消息尾带入标志位。
	__u8 flags;
	/* oldest code we think can decode this.  unknown if zero. */
	// 沿用正文的最低兼容版本和保留字段。
	__le16 compat_version;
	__le16 reserved;
} __attribute__ ((packed));

// 常用优先级按数值递增，默认档低于高优先级消息。
#define CEPH_MSG_PRIO_LOW     64
#define CEPH_MSG_PRIO_DEFAULT 127
#define CEPH_MSG_PRIO_HIGH    196
#define CEPH_MSG_PRIO_HIGHEST 255

/*
 * follows data payload
 * ceph_msg_footer_old does not support digital signatures on messages PLR
 */

// 未协商消息认证时按短尾读取，转为通用尾时签名补零。
struct ceph_msg_footer_old {
	// 三项依次对应主负载、中间段和数据段。
	__le32 front_crc, middle_crc, data_crc;
	// 短尾在校验值后立即给出完成标记。
	__u8 flags;
} __attribute__ ((packed));

// 支持消息认证时按长尾收发，即使签名槽为空也占八字节。
struct ceph_msg_footer {
	// 接收方可分别核对三段负载。
	__le32 front_crc, middle_crc, data_crc;
	// sig holds the 64 bits of the digital signature for the message PLR
	// 是否实际签名还要看下方标志。
	__le64  sig;
	// 同时表达发送是否完成、数据校验与签名状态。
	__u8 flags;
} __attribute__ ((packed));

// 一代接收方发现完成位缺失会进入连接故障处理，不把残缺消息交给业务层。
#define CEPH_MSG_FOOTER_COMPLETE  (1<<0)   /* msg wasn't aborted */
// 免校验位只针对数据段，不代表头部和其他段都免检。
#define CEPH_MSG_FOOTER_NOCRC     (1<<1)   /* no data crc */
// 标明发送方已为本消息签名。
#define CEPH_MSG_FOOTER_SIGNED	  (1<<2)   /* msg was signed */

#ifndef __KERNEL__
#undef __le16
#undef __le32
#undef __le64
#endif

#endif
