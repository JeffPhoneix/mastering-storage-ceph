
#ifndef __LIBCEPHFS_PROXY_LINK_H__
#define __LIBCEPHFS_PROXY_LINK_H__

#include <sys/socket.h>
#include <sys/un.h>
#include <endian.h>

#include "proxy.h"

// 尚未绑定停止回调和套接字的初始状态。
#define PROXY_LINK_DISCONNECTED { NULL, -1 }

/* To define newer versions of the negotiate structure, look for comments
 * starting with "NEG_VERSION" and do the appropriate changes in each place. */

/* NEG_VERSION: Update this value to the latest implemented version. */
// 协商结构最高到第二版，独立于业务报文协议版本。
#define PROXY_LINK_NEGOTIATE_VERSION 2

/* Known versions for communication protocol. */
// 初始业务协议不支持内嵌权限。
#define PROXY_PROTOCOL_V0 0
// 第一版业务协议可承载内嵌权限。
#define PROXY_PROTOCOL_V1 1

/* The maximum supported protocol version. */
// 服务端用此上限检查客户端最终选定的协议。
#define PROXY_LINK_PROTOCOL_VERSION PROXY_PROTOCOL_V1

/* Flags for the proxy_link_negotiate_v0_t structure. */
// 首部标记决定能否按新布局交换操作数。
enum {
	/* If set, the v0 structure is using the new layout. */
	PROXY_NEG_V0_OPS = 1
};

/* Version 0 structure will be used to handle legacy clients that don't support
 * negotiation. */
// 各版协商报文共用此前缀，旧端点也用零版本在本地表示。
typedef struct _proxy_link_negotiate_v0 {
	/* Size of the entire structure. Don't use sizeof() to compute it, use
	 * NEG_VERSION_SIZE() to avoid alignement issues. */
	// 从结构起点到最后一个扩展末尾的字节数。
	uint16_t size;

	/* We keep the previous structure definition as 'legacy' for backward
	 * compatibility. It will be used in the initial negotiation request
	 * sent by the client. The flag PROXY_NEG_V0_OPS indicates if the
	 * new layout is supported. More details in proxy_link_negotiate_*
	 * functions. */
	// 首次请求用旧布局写版本，收到后转换成紧凑布局。
	union {
		struct {
			/* Version of the negotiation structure. */
			// 旧布局用十六位表示最高协商版本。
			uint16_t version;

			/* Minimum version that the peer needs to support to
			 * proceed. */
			// 旧布局的最低可接受版本占用新布局的操作数字段。
			uint16_t min_version;
		} legacy;
		struct {
			/* Version of the negotiation structure. */
			// 新布局在一个字节中保存协商版本。
			uint8_t version;

			/* Minimum version that the peer needs to support to
			 * proceed. */
			// 版本裁剪后仍须满足这一最低要求。
			uint8_t min_version;

			/* Total number of operations supported. */
			// 服务端提供的操作编号上界，不包含该值。
			uint16_t num_ops;
		};
	};

	/* Total number of callbacks supported. */
	// 客户端支持的回调编号上界，不包含该值。
	uint8_t num_cbks;

	/* Flags of the v0 structure. */
	// 标明是否能解释带操作数的布局。
	uint8_t flags;
} proxy_link_negotiate_v0_t;

// 第一版扩展分别表达可支持、必须支持和希望启用的功能。
typedef struct _proxy_link_negotiate_v1 {
	// 协商前为本端能力，协商后收窄为共同能力。
	uint32_t supported;
	// 缺少任一必需位就应拒绝连接。
	uint32_t required;
	// 客户端回传最终启用集合，服务端再次核验。
	uint32_t enabled;
} proxy_link_negotiate_v1_t;

// 第二版扩展单独协商后续业务报文的格式。
typedef struct _proxy_link_negotiate_v2 {
	// 初始为可用协议上限，最终保存选定版本。
	uint32_t protocol;
} proxy_link_negotiate_v2_t;

/* NEG_VERSION: Add typedefs for new negotiate extensions above this comment. */

// 按版本依次追加扩展，使较旧端点能只解析已知前缀。
struct _proxy_link_negotiate {
	// 固定首部给出总长和布局信息。
	proxy_link_negotiate_v0_t v0;
	// 旧端点不交换功能掩码。
	proxy_link_negotiate_v1_t v1;
	// 未收到此扩展时按零版业务协议处理。
	proxy_link_negotiate_v2_t v2;

	/* NEG_VERSION: Add newly defined typedefs above this comment. */
};

// 可选检查函数返回负值即可中止协商，服务端可能调用两次。
typedef int32_t (*proxy_link_negotiate_cbk_t)(proxy_link_negotiate_t *);

// 连接对象保存中断处理策略和本端套接字。
struct _proxy_link {
	// 定长读写被信号打断时查询是否停止。
	proxy_link_stop_t stop;
	// 客户端保存连接描述符，服务端保存监听描述符。
	int32_t sd;
};

// 所有操作专用请求头都以此公共部分开头。
typedef struct _proxy_link_req {
	// 首个向量的总字节数，含公共头。
	uint16_t header_len;
	// 服务端用此编号选择请求处理函数。
	uint16_t op;
	// 其余向量的合计字节数，不含首向量。
	uint32_t data_len;
} proxy_link_req_t;

// 应答将远端执行结果与本地传输返回值分开保存。
typedef struct _proxy_link_ans {
	// 公共头及操作专用字段占用的字节数。
	uint16_t header_len;
	// 当前发送端固定清零。
	uint16_t flags;
	// 远端操作返回值，可在报文完整收到时仍为负。
	int32_t result;
	// 应答头之后还需接收的数据字节数。
	uint32_t data_len;
} proxy_link_ans_t;

// 用最后一个已知扩展的末尾计算长度，排除整个结构的尾部填充。
#define NEG_VERSION_SIZE_1(_ver) \
	(offset_of(proxy_link_negotiate_t, v##_ver) + \
	 sizeof(proxy_link_negotiate_v##_ver##_t))
// 先展开版本宏再拼接成员名。
#define NEG_VERSION_SIZE(_ver) NEG_VERSION_SIZE_1(_ver)

// 一次填好协商长度、版本范围、两个方向的编号上界及布局标记。
#define proxy_link_negotiate_init_v0(_neg, _ver, _min, _ops, _cbks) \
	do { \
		(_neg)->v0.size = NEG_VERSION_SIZE(_ver); \
		(_neg)->v0.version = (_ver); \
		(_neg)->v0.min_version = (_min); \
		(_neg)->v0.num_ops = (_ops); \
		(_neg)->v0.num_cbks = (_cbks); \
		(_neg)->v0.flags = PROXY_NEG_V0_OPS; \
	} while (0)

// 操作从零编号，等于总数就已越界。
#define proxy_op_supported(_neg, _op) ((_neg)->v0.num_ops > (_op))
// 回调按客户端通告的数量单独判断。
#define proxy_cbk_supported(_neg, _cbk) ((_neg)->v0.num_cbks > (_cbk))

/* NEG_VERSION: Add new arguments and initialize the link->neg.vX with them. */
// 握手前填入本端能力，协商过程会原地更新这些字段。
static inline void proxy_link_negotiate_init(proxy_link_negotiate_t *neg,
					     uint32_t min_version,
					     uint32_t supported,
					     uint32_t required,
					     uint32_t enabled,
					     uint32_t protocol,
					     uint32_t num_ops,
					     uint32_t num_cbks)
{
	// 按本地最高协商版本选择发送长度。
	proxy_link_negotiate_init_v0(neg, PROXY_LINK_NEGOTIATE_VERSION,
				     min_version, num_ops, num_cbks);

	// 分开保存支持范围、硬性要求和期望启用集合。
	neg->v1.supported = supported;
	neg->v1.required = required;
	neg->v1.enabled = enabled;

	// 业务协议上限随第二版扩展发送。
	neg->v2.protocol = protocol;
}

// 只判断描述符是否非负，不能探测对端是否仍在线。
static inline bool proxy_link_is_connected(proxy_link_t *link)
{
	return link->sd >= 0;
}

// 建立 Unix 流连接并返回描述符，握手由调用方另行发起。
int32_t proxy_link_client(proxy_link_t *link, const char *path,
			  proxy_link_stop_t stop);

// 关闭描述符并把连接标记为断开。
void proxy_link_close(proxy_link_t *link);

// 监听到停止条件成立，每个已接受的描述符交给启动回调。
int32_t proxy_link_server(proxy_link_t *link, proxy_settings_t *settings,
			  proxy_link_start_t start, proxy_link_stop_t stop);

// 发送全部向量，成功返回累计字节数并保留原向量布局。
int32_t proxy_link_send(int32_t sd, struct iovec *iov, int32_t count);

// 填满目标向量，尚未收到字节就遇到流结束时返回零。
int32_t proxy_link_recv(int32_t sd, struct iovec *iov, int32_t count);

// 在首向量写入操作号和长度后发送整帧。
int32_t proxy_link_req_send(int32_t sd, int32_t op, struct iovec *iov,
			    int32_t count);

// 接收时会改写向量，第二段容量不足时调用方须接管新缓冲区。
int32_t proxy_link_req_recv(int32_t sd, struct iovec *iov, int32_t count);

// 将操作结果写入应答头，返回值反映发送情况。
int32_t proxy_link_ans_send(int32_t sd, int32_t result, struct iovec *iov,
			    int32_t count);

// 按已有容量接收应答，等待期间断开连接返回负错误码。
int32_t proxy_link_ans_recv(int32_t sd, struct iovec *iov, int32_t count);

// 顺序发送请求并等待应答，远端结果由调用方从应答头取出。
int32_t proxy_link_request(int32_t sd, int32_t op, struct iovec *req_iov,
			   int32_t req_count, struct iovec *ans_iov,
			   int32_t ans_count);

// 一次发送普通数据和指定类型的套接字控制消息。
int32_t proxy_link_ctrl_send(int32_t sd, void *data, int32_t size, int32_t type,
			     void *ctrl, int32_t ctrl_size);

// 控制长度传入期望字节数，缺少控制消息时写回零。
int32_t proxy_link_ctrl_recv(int32_t sd, void *data, int32_t size, int32_t type,
			     void *ctrl, int32_t *ctrl_size);

// 识别客户端是否支持协商并核验其最终选择。
int32_t proxy_link_handshake_server(proxy_link_t *link, int32_t sd,
				    proxy_link_negotiate_t *neg,
				    proxy_link_negotiate_cbk_t cbk);

// 以旧格式兼容的探测报文开始握手，原地更新协商结果。
int32_t proxy_link_handshake_client(proxy_link_t *link, int32_t sd,
				    proxy_link_negotiate_t *neg,
				    proxy_link_negotiate_cbk_t cbk);

#endif
