
#include <stdio.h>
#include <unistd.h>
#include <sys/uio.h>

#include "proxy_link.h"
#include "proxy_manager.h"
#include "proxy_requests.h"
#include "proxy_helpers.h"
#include "proxy_log.h"

// 初次应答只交换这两个版本号，之后才决定是否继续协商。
typedef struct _proxy_version {
	// 主版本必须与客户端常量一致。
	uint16_t major;
	// 次版本区分旧端点和支持协商的端点。
	uint16_t minor;
} proxy_version_t;

// 以版本为下标登记该版完整前缀的字节数。
#define DEFINE_VERSION(_num) [_num] = NEG_VERSION_SIZE(_num)

// 下标零仅供本地表示旧端点，线上协商从第一版开始。
static uint32_t negotiation_sizes[PROXY_LINK_NEGOTIATE_VERSION + 1] = {
	DEFINE_VERSION(1),
	DEFINE_VERSION(2)

	/* NEG_VERSION: Add newly defined versions above this comment. */
};

// 汇总指定向量范围的字节数，调用方跳过首段报文头。
static int32_t iov_length(struct iovec *iov, int32_t count)
{
	int32_t len;

	len = 0;
	// 每次计入一段并前移，只有头部时直接得到零。
	while (count > 0) {
		len += iov->iov_len;
		iov++;
		count--;
	}

	return len;
}

// 为连接端和监听端准备同一种 Unix 流套接字地址。
static int32_t proxy_link_prepare(struct sockaddr_un *addr, const char *path)
{
	struct sigaction action;
	int32_t sd, len, err;

	memset(&action, 0, sizeof(action));
	// 忽略进程级断管信号，使写端能通过返回值处理断连。
	action.sa_handler = SIG_IGN;
	err = proxy_signal_set(SIGPIPE, &action, NULL);
	// 信号动作设置失败时尚未创建描述符。
	if (err < 0) {
		return err;
	}

	// 清零整个地址，后续连接和绑定都传递完整结构。
	memset(addr, 0, sizeof(*addr));
	addr->sun_family = AF_UNIX;
	// 路径放不下时返回负值，避免连接到截断后的名字。
	len = proxy_snprintf(addr->sun_path, sizeof(addr->sun_path), "%s",
			     path);
	if (len < 0) {
		return len;
	}

	// 字节流没有报文边界，接收方按协议长度拆分。
	sd = socket(AF_UNIX, SOCK_STREAM, 0);
	// 创建失败时将系统错误转为负值交回调用方。
	if (sd < 0) {
		return proxy_log(LOG_ERR, errno,
				 "Failed to create a Unix socket");
	}

	return sd;
}

// 从指定连接读满一个握手字段，成功返回零。
static int32_t proxy_link_read(proxy_link_t *link, int32_t sd, void *buffer,
			       int32_t size)
{
	ssize_t len;

	// 每轮只请求尚缺的字节，允许字段跨多次读取。
	while (size > 0) {
		len = read(sd, buffer, size);
		if (len < 0) {
			// 只有信号中断才查询停止策略。
			if (errno == EINTR) {
				// 已请求停止时保留中断错误，交给上层结束握手。
				if (link->stop(link)) {
					return -EINTR;
				}
				// 继续使用原位置和剩余长度，保留已收到的前缀。
				continue;
			}
			// 其他读错误直接结束本轮握手。
			return proxy_log(LOG_ERR, errno,
					 "Failed to read from socket");
		}
		// 定长字段尚未收齐就遇到流结束，按断管报告。
		if (len == 0) {
			return proxy_log(LOG_ERR, EPIPE, "Partial read");
		}

		// 按本轮实际字节数推进写入位置并扣减余量。
		buffer = (char *)buffer + len;
		size -= len;
	}

	return 0;
}

// 将一个握手字段写完，调用方只检查是否返回负值。
static int32_t proxy_link_write(proxy_link_t *link, int32_t sd, void *buffer,
				int32_t size)
{
	ssize_t len;

	// 短写后循环发送剩余部分。
	while (size > 0) {
		len = write(sd, buffer, size);
		if (len < 0) {
			// 被信号打断时才允许停止回调决定是否放弃。
			if (errno == EINTR) {
				if (link->stop(link)) {
					return -EINTR;
				}
				// 未要求停止则从本轮起点重试。
				continue;
			}
			// 其他错误可能发生在部分写入之后，不回放整个字段。
			return proxy_log(LOG_ERR, errno,
					 "Failed to write to socket");
		}
		// 仍有数据却没有进展时按断管退出。
		if (len == 0) {
			return proxy_log(LOG_ERR, EPIPE, "Partial write");
		}

		// 跳过已经交给套接字的字节，防止重复发送。
		buffer = (char *)buffer + len;
		size -= len;
	}

	return 0;
}

// 把控制信息和普通载荷放入同一次发送。
int32_t proxy_link_ctrl_send(int32_t sd, void *data, int32_t size, int32_t type,
			     void *ctrl, int32_t ctrl_size)
{
	// 栈上为控制头、内容和对齐填充预留空间。
	char buffer[CMSG_SPACE(ctrl_size)];
	struct msghdr msg;
	struct iovec iov;
	struct cmsghdr *cmsg;
	ssize_t len;

	// 使用已连接的套接字，无需另给目标地址。
	msg.msg_name = NULL;
	msg.msg_namelen = 0;

	// 普通数据单独占一段，发送返回长度按这一段计算。
	iov.iov_base = data;
	iov.iov_len = size;
	msg.msg_iov = &iov;
	msg.msg_iovlen = 1;

	cmsg = (struct cmsghdr *)buffer;
	// 控制头记录有效长度，外层缓冲区长度另含对齐空间。
	cmsg->cmsg_len = CMSG_LEN(ctrl_size);
	cmsg->cmsg_level = SOL_SOCKET;
	// 握手用描述符探测协商能力，异步服务则用同一接口移交回调套接字的一端。
	cmsg->cmsg_type = type;
	// 将控制内容复制到头部之后的对齐位置。
	memcpy(CMSG_DATA(cmsg), ctrl, ctrl_size);
	msg.msg_control = buffer;
	msg.msg_controllen = sizeof(buffer);

	msg.msg_flags = 0;

	// 单次发送并抑制断管信号。
	len = sendmsg(sd, &msg, MSG_NOSIGNAL);
	// 系统调用失败时返回负错误码。
	if (len < 0) {
		return proxy_log(LOG_ERR, errno,
				 "Failed to send a control message");
	}

	// 短写分支传入错误码零，因此只记录消息，返回值仍为零。
	if (len != size) {
		return proxy_log(LOG_ERR, 0,
				 "Control message not sent completely");
	}

	return 0;
}

// 接收普通数据和至多一条符合预期的控制消息。
int32_t proxy_link_ctrl_recv(int32_t sd, void *data, int32_t size, int32_t type,
			     void *ctrl, int32_t *ctrl_size)
{
	// 传入的控制长度决定本次预留容量。
	char buffer[CMSG_SPACE(*ctrl_size)];
	struct msghdr msg;
	struct iovec iov;
	struct cmsghdr *cmsg;
	ssize_t len;
	int32_t clen;

	msg.msg_name = NULL;
	msg.msg_namelen = 0;

	// 普通载荷直接写入调用方的缓冲区。
	iov.iov_base = data;
	iov.iov_len = size;
	msg.msg_iov = &iov;
	msg.msg_iovlen = 1;

	// 控制部分先写入临时区，验证后才复制给调用方。
	msg.msg_control = buffer;
	msg.msg_controllen = sizeof(buffer);

	msg.msg_flags = 0;

	// 对收到的描述符设置执行新程序时自动关闭的标志。
	len = recvmsg(sd, &msg, MSG_NOSIGNAL | MSG_CMSG_CLOEXEC);
	// 接收失败直接传播系统错误，不在此重试。
	if (len < 0) {
		return proxy_log(LOG_ERR, errno,
				 "Failed to received a control message");
	}

	// 普通数据长度不符时返回零，尚未解析或回写控制长度。
	if (len != size) {
		return proxy_log(LOG_ERR, 0,
				 "Message data not received completely");
	}

	// 控制信息被截断时拒绝使用不完整的内容。
	if ((msg.msg_flags & MSG_CTRUNC) != 0) {
		return proxy_log(LOG_ERR, ENOSPC,
				 "Message data is larger than expected");
	}

	// 从控制区取得第一条消息，旧客户端可能只发送普通数据。
	cmsg = CMSG_FIRSTHDR(&msg);
	if (cmsg == NULL) {
		// 用零长度表示没有控制消息，仍返回普通数据字节数。
		*ctrl_size = 0;
		return len;
	}

	// 只接受套接字层的控制信息。
	if (cmsg->cmsg_level != SOL_SOCKET) {
		return proxy_log(LOG_ERR, EINVAL,
				 "Unexpected control message level");
	}

	// 类型必须与调用方期待的用途一致。
	if (cmsg->cmsg_type != type) {
		return proxy_log(LOG_ERR, EINVAL,
				 "Unexpected control message type");
	}

	// 扣除对齐后的控制头，只比较实际内容字节数。
	clen = cmsg->cmsg_len - CMSG_LEN(0);
	// 这里要求长度相等，即使缓冲区更大也会拒绝。
	if (clen != *ctrl_size) {
		return proxy_log(LOG_ERR, EINVAL,
				 "Unexpected control message size");
	}

	// 多余的控制消息不在当前接口契约内。
	if (CMSG_NXTHDR(&msg, cmsg) != NULL) {
		return proxy_log(LOG_ERR, EINVAL, "Too many control messages");
	}

	// 校验通过才把控制内容交给调用方。
	memcpy(ctrl, CMSG_DATA(cmsg), clen);

	return len;
}

// 将首个客户端请求或旧服务端应答转换为统一的首部布局。
static void proxy_link_negotiate_v0_prepare(proxy_link_negotiate_v0_t *v0,
					    bool legacy)
{
	uint16_t version, min_version;

	// 客户端首包总按旧格式编码，先暂存两个字段再覆盖联合体。
	if (legacy) {
		version = v0->legacy.version;
		min_version = v0->legacy.min_version;
		v0->version = version;
		v0->min_version = min_version;

		/* This comes from the client. It doesn't support any operation,
		 * just callbacks. */
		// 客户端只声明回调能力，旧布局没有有效的操作数。
		v0->num_ops = 0;
		// 缺少新布局标记时按历史最后一个回调编号推算数量。
		if ((v0->flags & PROXY_NEG_V0_OPS) == 0) {
			v0->num_cbks = LIBCEPHFSD_CBK_LL_NONBLOCKING_FSYNC + 1;
			v0->flags = 0;
		}
	// 服务端回复若没有布局标记，也要从旧版宽字段取出版本。
	} else if ((v0->flags & PROXY_NEG_V0_OPS) == 0) {
		version = v0->legacy.version;
		min_version = v0->legacy.min_version;
		v0->version = version;
		v0->min_version = min_version;
		// 旧服务端的可用操作截止到非阻塞同步操作。
		v0->num_ops = LIBCEPHFSD_OP_LL_NONBLOCKING_FSYNC + 1;
		/* This comes from the daemon. It doesn't support any callback,
		 * just operations. */
		v0->num_cbks = 0;
		v0->flags = 0;
	}
}

// 只在发送副本中展开旧版字段，保留本地紧凑布局供后续检查。
static void proxy_link_negotiate_v0_legacy(proxy_link_negotiate_t *src,
					   proxy_link_negotiate_t *dst)
{
	// 连同扩展一起复制，再重写共用存储的版本字段。
	memcpy(dst, src, sizeof(proxy_link_negotiate_t));

	dst->v0.legacy.version = src->v0.version;
	dst->v0.legacy.min_version = src->v0.min_version;
}

// 先解析固定前缀，再按已知版本读取扩展并消费未知尾部。
static int32_t proxy_link_negotiate_read(proxy_link_t *link, int32_t sd,
					 proxy_link_negotiate_t *neg,
					 bool legacy)
{
	char buffer[128];
	char *ptr;
	uint32_t size, len;
	int32_t err;

	// 旧版本缺少的扩展保持为零，尤其是业务协议号。
	memset(neg, 0, sizeof(proxy_link_negotiate_t));

	ptr = (char *)neg;

	// 首部未完整到达时还不能使用其中的长度。
	err = proxy_link_read(link, sd, ptr, sizeof(neg->v0));
	if (err < 0) {
		return err;
	}

	// 按报文方向和布局标志统一版本及操作数字段。
	proxy_link_negotiate_v0_prepare(&neg->v0, legacy);

	ptr += sizeof(neg->v0);
	// 单独保存对端声明的总长，版本裁剪后仍要据此跳过尾部。
	size = neg->v0.size;

	/* Version 0 is only used to represent legacy peers that don't use any
	 * negotiation requests. */
	// 不参与协商的端点由初始握手识别，显式零版本无效。
	if (neg->v0.version == 0) {
		return proxy_log(LOG_ERR, EINVAL, "Invalid negotiate version");
	}

	/* Ignore data from future versions. */
	// 高版本只保留本端能解释的前缀长度。
	if (neg->v0.version > PROXY_LINK_NEGOTIATE_VERSION) {
		neg->v0.version = PROXY_LINK_NEGOTIATE_VERSION;
		neg->v0.size = NEG_VERSION_SIZE(PROXY_LINK_NEGOTIATE_VERSION);
	}

	// 对照版本表检查裁剪后的长度，已知版本必须精确匹配。
	if (negotiation_sizes[neg->v0.version] != neg->v0.size) {
		return proxy_log(LOG_ERR, EINVAL,
				 "Negotiation structure doesn't have the "
				 "expected size");
	}

	// 若本端能读的版本低于对端下限，无法继续协商。
	if (neg->v0.version < neg->v0.min_version) {
		return proxy_log(LOG_ERR, ENOTSUP,
				 "Negotiation requires an unsupported version");
	}

	/* Read remaining negotiation data. */
	// 从首部末尾开始补齐已知扩展。
	err = proxy_link_read(link, sd, ptr, neg->v0.size - sizeof(neg->v0));
	if (err < 0) {
		return err;
	}

	/* Ignore any additional data belonging to unsupported negotiation
	 * structures. */
	// 这里依赖原始声明长度至少覆盖已读前缀，差值按无符号数计算。
	size -= neg->v0.size;
	// 分块丢弃未来扩展，让下一次读取从下一个字段开始。
	while (size > 0) {
		len = sizeof(buffer);
		// 最后一块只读剩余字节，避免跨过协商边界。
		if (len > size) {
			len = size;
		}
		// 丢弃过程断连同样会使握手失败。
		err = proxy_link_read(link, sd, buffer, len);
		if (err < 0) {
			return err;
		}
		size -= len;
	}

	return 0;
}

// 将本端参数收窄到双方可用的版本和功能，并执行可选检查。
static int32_t proxy_link_negotiate_check(proxy_link_negotiate_t *local,
					  proxy_link_negotiate_t *remote,
					  proxy_link_negotiate_cbk_t cbk,
					  bool client)
{
	uint32_t supported, enabled;
	int32_t err;

	// 对端版本较低时同步缩短回复长度。
	if (local->v0.version > remote->v0.version) {
		local->v0.version = remote->v0.version;
		local->v0.size = remote->v0.size;
	}

	// 客户端接收服务端的操作上界，服务端接收客户端的回调上界。
	if (client) {
		local->v0.num_ops = remote->v0.num_ops;
	} else {
		local->v0.num_cbks = remote->v0.num_cbks;
	}

	// 只保留双方都能解释的布局标记。
	local->v0.flags &= remote->v0.flags;

	// 本地构造的零版本代表没有功能协商的旧端点。
	if (remote->v0.version == 0) {
		/* Legacy peer. If we require any feature, the peer won't
		 * support it, so we can't continue */
		// 本端有硬性功能要求时禁止退回旧模式。
		if (local->v1.required != 0) {
			return proxy_log(LOG_ERR, ENOTSUP,
					 "The peer doesn't support any "
					 "features");
		}

		/* NEG_VERSION: Check if there's any incompatibility with new
		 *              extensions that are not supported by an old
		 *              peer. */

		/* The peer is running the old version, but it is compatible
		 * with us, so everything is fine and the connection can be
		 * completed successfully with all features disabled. */

		// 兼容旧端点时关闭扩展功能并使用零版业务协议。
		local->v1.enabled = 0;
		local->v2.protocol = 0;

		/* NEG_VERSION: Initialize default values for new extensions. */

		proxy_log(LOG_INFO, 0,
			  "Connected to legacy peer. No features enabled");

		// 旧端点仍须通过调用方提供的最终检查。
		goto validate;
	}

	// 业务协议独立取较低版本，缺少第二版扩展时对端值为零。
	if (local->v2.protocol > remote->v2.protocol) {
		local->v2.protocol = remote->v2.protocol;
	}

	// 零版协议无法表达内嵌权限，先从本端能力中剔除该位。
	if (local->v2.protocol < PROXY_PROTOCOL_V1) {
		/* Embedded permissions feature requires protocol version 1 */
		local->v1.supported &= ~PROXY_FEAT_EMBEDDED_PERMS;
	}

	// 取共同支持集合，供后续必需位和最终确认检查使用。
	supported = local->v1.supported & remote->v1.supported;
	local->v1.supported = supported;

	// 本端要求的每一位都须在交集中。
	if ((local->v1.required & ~supported) != 0) {
		return proxy_log(LOG_ERR, ENOTSUP,
				 "Required features are not supported by the "
				 "peer");
	}
	// 对端要求也要对照同一交集检查。
	if ((remote->v1.required & ~supported) != 0) {
		return proxy_log(LOG_ERR, ENOTSUP,
				 "The peer requires some features that are "
				 "not supported");
	}

	/* For now just combine the desired features from each side. In the
	 * future, if there are two features to implement the same, they may
	 * be chosen here and enable just one of them. */

	// 任一方希望启用且双方均支持的功能进入候选集合。
	enabled = (local->v1.enabled | remote->v1.enabled) & supported;
	local->v1.enabled = enabled;

	/* NEG_VERSION: Implement handling of negotiate extensions. */

validate:
	// 调用方可以继续检查或调整已经写回的协商结果。
	if (cbk != NULL) {
		err = cbk(local);
		// 回调拒绝时不再进行后续交换。
		if (err < 0) {
			return err;
		}
	}

	return 0;
}

// 客户端先发送兼容首包，再按服务端回复逐项确认。
static int32_t proxy_link_negotiate_client(proxy_link_t *link, int32_t sd,
					   proxy_link_negotiate_t *neg,
					   proxy_link_negotiate_cbk_t cbk)
{
	proxy_link_negotiate_t legacy, remote;
	int32_t err;

	/* Convert the negotiation structure to legacy for the first
	 * nogotiation packet. */
	// 在副本中改写首部，避免覆盖本端协商状态。
	proxy_link_negotiate_v0_legacy(neg, &legacy);

	// 发送范围由版本对应的有效大小决定。
	err = proxy_link_write(link, sd, &legacy, legacy.v0.size);
	if (err < 0) {
		return err;
	}

	// 服务端可直接回复新布局，读取时根据标记判断。
	err = proxy_link_negotiate_read(link, sd, &remote, false);
	if (err < 0) {
		return err;
	}

	// 以客户端身份合并能力，检查失败则不发送确认。
	err = proxy_link_negotiate_check(neg, &remote, cbk, true);
	if (err < 0) {
		return err;
	}

	// 保留零版本的提前返回分支，常规读取已拒绝线上零版本。
	if (remote.v0.version == 0) {
		return 0;
	}

	/* For version 1 and higher, send the agreed enabled features. */
	// 首先回传最终功能位，写失败就终止交换。
	err =  proxy_link_write(link, sd, &neg->v1.enabled,
				sizeof(neg->v1.enabled));
	if (err < 0) {
		return err;
	}

	// 第一版到此结束，不能多写一个协议号。
	if (remote.v0.version == 1) {
		return 0;
	}

	/* For version 2 and higher, send the agreed protocol. */
	// 第二版还需回传业务协议，写完后此处不再等待确认。
	err = proxy_link_write(link, sd, &neg->v2.protocol,
			       sizeof(neg->v2.protocol));
	if (err < 0) {
		return err;
	}

	/* NEG_VERSION: Send any extension related information to the server.
	 *              Make the changes above this line. */

	return 0;
}

// 服务端先给出可用能力，再核对客户端回传的最终值。
static int32_t proxy_link_negotiate_server(proxy_link_t *link, int32_t sd,
					   proxy_link_negotiate_t *neg,
					   proxy_link_negotiate_cbk_t cbk)
{
	proxy_link_negotiate_t remote, legacy;
	int32_t err;

	// 按旧版首部布局读取首次请求。
	err = proxy_link_negotiate_read(link, sd, &remote, true);
	if (err < 0) {
		return err;
	}

	// 合并客户端回调上界和共同能力，首次检查发生在回复之前。
	err = proxy_link_negotiate_check(neg, &remote, cbk, false);
	if (err < 0) {
		return err;
	}

	// 对端未声明支持新布局时，回复也要使用宽版本字段。
	if ((remote.v0.flags & PROXY_NEG_V0_OPS) == 0) {
		proxy_link_negotiate_v0_legacy(neg, &legacy);
		err = proxy_link_write(link, sd, &legacy, legacy.v0.size);
	} else {
		// 新布局可直接传递本端操作上界。
		err = proxy_link_write(link, sd, neg, neg->v0.size);
	}
	// 回复未写完时不再等待客户端确认。
	if (err < 0) {
		return err;
	}

	// 从第一版起由客户端回填实际启用集合。
	if (remote.v0.version > 0) {
		/* Read finally enabled features from client. */
		err = proxy_link_read(link, sd, &neg->v1.enabled,
				      sizeof(neg->v1.enabled));
		if (err < 0) {
			return err;
		}

		// 若回填包含交集以外的功能位，则拒绝连接。
		if ((neg->v1.enabled & ~neg->v1.supported) != 0) {
			return proxy_log(LOG_ERR, EINVAL,
					 "The client tried to enable an "
					 "unsupported feature");
		}

		// 即使双方支持也不能关闭服务端明确要求的功能。
		if ((neg->v1.required & ~neg->v1.enabled) != 0) {
			return proxy_log(LOG_ERR, EINVAL,
					 "The client tried to disable a "
					 "required feature");
		}
	}

	// 只有第二版及以后才从流中再取业务协议号。
	if (remote.v0.version > 1) {
		/* Read the agreed protocol version. */
		err = proxy_link_read(link, sd, &neg->v2.protocol,
				      sizeof(neg->v2.protocol));
		if (err < 0) {
			return err;
		}

		// 回填的业务协议不能超过本端实现上限。
		if (neg->v2.protocol > PROXY_LINK_PROTOCOL_VERSION) {
			return proxy_log(LOG_ERR, EINVAL,
					 "The client tried to use an "
					 "unsupported protocol");
		}
	}

	// 对最终回填的两项联合检查，防止内嵌权限与旧协议并用。
	if (((neg->v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) != 0) &&
	    (neg->v2.protocol < PROXY_PROTOCOL_V1)) {
		return proxy_log(LOG_ERR, EINVAL,
				 "The client tried to enable embedded perms "
				 "with an unsupported protocol version");
	}

	/* NEG_VERSION: Implement any required handling for new negotiate
	 *              extensions. */

	// 再次调用检查函数，此时看到的是客户端确认后的值。
	if (cbk != NULL) {
		err = cbk(neg);
		if (err < 0) {
			return err;
		}
	}

	return 0;
}

// 客户端以兼容旧服务端的身份报文探测协商能力。
int32_t proxy_link_handshake_client(proxy_link_t *link, int32_t sd,
				    proxy_link_negotiate_t *neg,
				    proxy_link_negotiate_cbk_t cbk)
{
	proxy_link_negotiate_t legacy;
	proxy_version_t version;
	uint32_t id;
	int32_t err;

	/* To make negotiation backward compatible, we send the same data that
	 * the previous version was sending, so if the server is still running
	 * the old version it will get the correct message and accept the
	 * connection.
	 *
	 * We use ancillary data to tell the server that further negotiation
	 * will happen. If the server runs the old version, it will ignore
	 * this data and return the normal answer, containing an old version
	 * number. If the server supports negotiation, it will answer with the
	 * new version number.
	 */

	// 普通载荷保持原有客户端标识。
	id = LIBCEPHFS_LIB_CLIENT;

	// 随同发送当前描述符，支持协商的服务端会识别并关闭收到的副本。
	err = proxy_link_ctrl_send(sd, &id, sizeof(id), SCM_RIGHTS, &sd,
				   sizeof(sd));
	if (err < 0) {
		return err;
	}

	// 读满固定版本应答后才能决定后续报文布局。
	err = proxy_link_read(link, sd, &version, sizeof(version));
	if (err < 0) {
		return proxy_log(LOG_ERR, -err,
				 "Failed to get initial answer from server");
	}

	// 主版本不一致时不尝试兼容分支。
	if (version.major != LIBCEPHFSD_MAJOR) {
		return proxy_log(LOG_ERR, ENOTSUP,
				 "Unsupported major version received from "
				 "server");
	}

	// 旧次版本只能用历史操作范围在本地模拟协商。
	if (version.minor == LIBCEPHFSD_MINOR) {
		/* The server doesn't support negotiation. */
		proxy_link_negotiate_init_v0(&legacy, 0, 0,
			LIBCEPHFSD_OP_LL_NONBLOCKING_FSYNC + 1, 0);

		// 仍检查本端是否有旧服务端无法满足的要求。
		return proxy_link_negotiate_check(neg, &legacy, cbk, true);
	}

	// 除已知的两种次版本外均拒绝连接。
	if (version.minor != LIBCEPHFSD_MINOR_NEG) {
		return proxy_log(LOG_ERR, ENOTSUP,
				 "Unsupported minor version recevied from "
				 "server");
	}

	/* The server supports negotiation. Let's do it. */

	// 只有明确支持协商时才继续发送扩展报文。
	return proxy_link_negotiate_client(link, sd, neg, cbk);
}

// 服务端通过首包是否携带描述符选择兼容路径。
int32_t proxy_link_handshake_server(proxy_link_t *link, int32_t sd,
				    proxy_link_negotiate_t *neg,
				    proxy_link_negotiate_cbk_t cbk)
{
	proxy_link_negotiate_t legacy;
	proxy_version_t version;
	uint32_t id;
	int32_t err, size, dummy;

	/* To make negotiation backward compatible, we try to receive the same
	 * data that the previous version was sending, so if the client is still
	 * running the old version, we will get the correct message and accept
	 * the connection. In this case we'll disable all features and return
	 * the old version.
	 *
	 * We'll check if the first message contains ancilliary data. If so, it
	 * means that the client understands negotiation, so we'll reply with
	 * the new version and start the negotiation procedure.
	 */

	// 预期至多接收一个描述符，未收到时保留无效初值。
	dummy = -1;
	size = sizeof(dummy);
	// 同时读取客户端标识和协商标记。
	err = proxy_link_ctrl_recv(sd, &id, sizeof(id), SCM_RIGHTS, &dummy,
				   &size);
	// 此处只排除负值，短读返回零不会命中该分支。
	if (err < 0) {
		return err;
	}

	/* If the client has passed a file descriptor, just close it. We don't
	 * need it for anything, only to know that it supports negotiation. */
	// 收到的副本仅用于探测，先关闭再检查身份。
	if (size > 0) {
		close(dummy);
	}

	// 拒绝不属于代理客户端的标识。
	if (id != LIBCEPHFS_LIB_CLIENT) {
		return proxy_log(LOG_ERR, EINVAL, "Unsupported client id");
	}

	// 没有辅助数据时按历史回调上界构造旧客户端能力。
	if (size == 0) {
		proxy_link_negotiate_init_v0(&legacy, 0, 0, 0,
			LIBCEPHFSD_CBK_LL_NONBLOCKING_FSYNC + 1);

		// 先验证能否禁用所有功能，再向旧客户端回答。
		err = proxy_link_negotiate_check(neg, &legacy, cbk, false);
		if (err < 0) {
			return err;
		}

		version.major = LIBCEPHFSD_MAJOR;
		version.minor = LIBCEPHFSD_MINOR;

		// 旧客户端只等待固定版本号，发完即结束握手。
		return proxy_link_write(link, sd, &version, sizeof(version));
	}

	// 新次版本通知客户端可以开始发送协商结构。
	version.major = LIBCEPHFSD_MAJOR;
	version.minor = LIBCEPHFSD_MINOR_NEG;

	// 初始应答失败时不再读后续协商数据。
	err = proxy_link_write(link, sd, &version, sizeof(version));
	if (err < 0) {
		return err;
	}

	/* The client supports negotiation. Let's do it. */

	// 继续交换能力并验证客户端的最终选择。
	return proxy_link_negotiate_server(link, sd, neg, cbk);
}

// 建立客户端连接，成功后才把描述符发布给连接对象。
int32_t proxy_link_client(proxy_link_t *link, const char *path,
			  proxy_link_stop_t stop)
{
	struct sockaddr_un addr;
	int32_t sd, err;

	// 保留中断策略供后续握手使用，连接完成前标为断开。
	link->stop = stop;
	link->sd = -1;

	// 地址或套接字准备失败时直接返回负值。
	sd = proxy_link_prepare(&addr, path);
	if (sd < 0) {
		return sd;
	}

	err = 0;
	// 连接被信号打断时继续尝试，此循环不调用停止回调。
	while (err >= 0) {
		if (connect(sd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
			if (errno == EINTR) {
				continue;
			}

			// 其他连接错误转为负值，使循环退出。
			err = proxy_log(LOG_ERR, errno,
					"Failed to connect to libcephfsd");
		} else {
			// 连接成功后由调用方负责握手及关闭。
			link->sd = sd;
			return sd;
		}
	}

	// 失败时释放尚未交给调用方的套接字。
	close(sd);

	return err;
}

// 关闭当前套接字并恢复断开标记。
void proxy_link_close(proxy_link_t *link)
{
	close(link->sd);
	link->sd = -1;
}

// 绑定本地监听地址，将每条新连接交给启动回调。
int32_t proxy_link_server(proxy_link_t *link, proxy_settings_t *settings,
			  proxy_link_start_t start, proxy_link_stop_t stop)
{
	struct sockaddr_un addr;
	const char *path;
	socklen_t len;
	int32_t cd, err;

	// 监听对象的停止策略也供连接握手检查中断时使用。
	link->stop = stop;
	link->sd = -1;

	// 从守护进程设置取得套接字文件路径。
	path = settings->socket_path;

	// 返回非负值时才持有需要清理的监听描述符。
	err = proxy_link_prepare(&addr, path);
	if (err < 0) {
		return err;
	}
	link->sd = err;

	// 先移除旧路径，路径不存在或中间分量非目录时继续尝试绑定。
	if ((unlink(path) < 0) && (errno != ENOENT) && (errno != ENOTDIR)) {
		err = proxy_log(LOG_ERR, errno,
				"Failed to remove existing socket");
		goto done;
	}

	// 绑定失败后统一关闭已经创建的描述符。
	if (bind(link->sd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
		err = proxy_log(LOG_ERR, errno, "Failed to bind Unix socket");
		goto done;
	}

	// 使用系统的监听队列上限，失败时不进入接收循环。
	if (listen(link->sd, SOMAXCONN) < 0) {
		err = proxy_log(LOG_ERR, errno,
				"Failed to listen from Unix socket");
		goto done;
	}

	// 每次接收前重查停止条件，信号中断后也会回到这里。
	while (!stop(link)) {
		// 每轮恢复地址容量，接受调用会回写实际长度。
		len = sizeof(addr);
		cd = accept(link->sd, (struct sockaddr *)&addr, &len);
		if (cd < 0) {
			// 中断以外的接收失败只记录错误，下一轮仍可接收。
			if (errno != EINTR) {
				proxy_log(LOG_ERR, errno,
					  "Failed to accept a connection");
			}
		} else {
			// 回调接管连接，启动失败也由回调关闭，监听端不消费其返回值。
			start(link, settings, cd);
		}
	}

	// 停止条件成立表示正常离开监听循环。
	err = 0;

done:
	// 此处只关闭监听描述符，没有将保存的数值重置为负数。
	close(link->sd);

	return err;
}

// 把所有向量作为连续字节流发送，返回本次累计写入量。
int32_t proxy_link_send(int32_t sd, struct iovec *iov, int32_t count)
{
	struct iovec iov_copy[count];
	ssize_t len;
	int32_t total;

	// 仅复制向量描述符，短写时移动副本而不修改调用方布局。
	memcpy(iov_copy, iov, sizeof(struct iovec) * count);
	iov = iov_copy;

	total = 0;
	// 每轮从第一段尚未发送的数据开始写。
	while (count > 0) {
		len = writev(sd, iov, count);
		// 写入失败直接返回负值，即使先前已有部分字节送出。
		if (len < 0) {
			return proxy_log(LOG_ERR, errno, "Failed to send data");
		}
		// 仍有向量却写入零字节时按缓冲区不足退出。
		if (len == 0) {
			return proxy_log(LOG_ERR, ENOBUFS, "Partial write");
		}
		// 先累计本轮总量，再把本轮长度拆到各个向量。
		total += len;

		// 逐段扣除完整写出的部分，余数是下一段已写的前缀。
		while ((count > 0) && (iov->iov_len <= len)) {
			len -= iov->iov_len;
			iov++;
			count--;
		}

		// 若还有未写完的段，只调整该段的起点和长度。
		if (count > 0) {
			iov->iov_base = (char *)iov->iov_base + len;
			iov->iov_len -= len;
		}
	}

	return total;
}

// 顺序填满接收向量，区分起始断开和半途断开。
int32_t proxy_link_recv(int32_t sd, struct iovec *iov, int32_t count)
{
	struct iovec iov_copy[count];
	ssize_t len;
	int32_t total;

	// 副本保存接收进度，数据仍写入调用方提供的存储。
	memcpy(iov_copy, iov, sizeof(struct iovec) * count);
	iov = iov_copy;

	total = 0;
	// 每轮尝试填充剩余向量，短读后继续。
	while (count > 0) {
		len = readv(sd, iov, count);
		// 系统错误直接上报，包含信号中断。
		if (len < 0) {
			return proxy_log(LOG_ERR, errno,
					 "Failed to receive data");
		}
		// 零字节表示流结束，须结合本次累计量判断帧是否残缺。
		if (len == 0) {
			// 已经读到前缀就不能把断开当作正常结束。
			if (total > 0) {
				return proxy_log(LOG_ERR, EPIPE,
						 "Partial read");
			}
			// 尚未读到数据时由上一层根据是否正等应答决定含义。
			return 0;
		}
		total += len;

		// 跳过本轮已填满的段，算出落在下一个段内的字节数。
		while ((count > 0) && (iov->iov_len <= len)) {
			len -= iov->iov_len;
			iov++;
			count--;
		}

		// 只让未填部分参与下一次读取，避免覆盖已收数据。
		if (count > 0) {
			iov->iov_base = (char *)iov->iov_base + len;
			iov->iov_len -= len;
		}
	}

	return total;
}

// 将操作专用头与后续数据段编码成一帧请求。
int32_t proxy_link_req_send(int32_t sd, int32_t op, struct iovec *iov,
			    int32_t count)
{
	proxy_link_req_t *req;

	// 调用方在第一段起始处预留公共请求头。
	req = iov[0].iov_base;

	// 第一段包含操作参数，后续各段单独合计为数据长度。
	req->header_len = iov[0].iov_len;
	req->op = op;
	req->data_len = iov_length(iov + 1, count - 1);

	// 返回整帧传输字节数，尚未等待操作完成。
	return proxy_link_send(sd, iov, count);
}

// 分两次读取请求，先用公共头决定专用头和数据的接收范围。
int32_t proxy_link_req_recv(int32_t sd, struct iovec *iov, int32_t count)
{
	proxy_link_req_t *req;
	void *buffer;
	int32_t err, len, total;

	// 保存首段原容量，再把首次读取限定在公共头内。
	len = iov->iov_len;
	iov->iov_len = sizeof(proxy_link_req_t);
	err = proxy_link_recv(sd, iov, 1);
	// 请求之间遇到流结束可原样返回零，供服务循环退出。
	if (err <= 0) {
		return err;
	}
	total = err;

	req = iov->iov_base;

	// 请求头声明了非空载荷时才需要第二个向量槽位。
	if (req->data_len > 0) {
		// 缺少槽位时无法把新增缓冲区交给调用方。
		if (count == 1) {
			return proxy_log(LOG_ERR, ENOBUFS,
					 "Request data is too long");
		}
		// 请求超过常备缓冲区时按本帧长度临时分配。
		if (iov[1].iov_len < req->data_len) {
			buffer = proxy_malloc(req->data_len);
			if (buffer == NULL) {
				return -ENOMEM;
			}
			// 调用方通过与原地址比较识别并释放临时存储。
			iov[1].iov_base = buffer;
		}
		// 收缩到声明长度，避免把下一帧读入本帧。
		iov[1].iov_len = req->data_len;
	} else {
		// 无数据时排除预留的数据段。
		count = 1;
	}

	// 首段超出公共部分的字节属于具体操作参数。
	if (req->header_len > sizeof(proxy_link_req_t)) {
		// 原头部空间不足时返回错误，此前可能已替换数据缓冲区。
		if (len < req->header_len) {
			return proxy_log(LOG_ERR, ENOBUFS,
					 "Request is too long");
		}
		// 首段改为只接收公共头之后的部分。
		iov->iov_base = (char *)iov->iov_base + sizeof(proxy_link_req_t);
		iov->iov_len = req->header_len - sizeof(proxy_link_req_t);
	} else {
		// 无扩展头时跳过已经读完的首段。
		iov++;
		count--;
		// 没有剩余数据时仅返回公共头字节数。
		if (count == 0) {
			return total;
		}
	}

	// 一次接收剩余头部和数据，底层负责处理短读。
	err = proxy_link_recv(sd, iov, count);
	if (err <= 0) {
		// 公共头已收到，此时即使第二次读取一开始就断开也算残帧。
		if (err == 0) {
			return proxy_log(LOG_ERR, EPIPE, "Partial read");
		}
		return err;
	}

	// 合并两次读取量交给分发循环。
	return total + err;
}

// 将远端操作返回值随应答头发回。
int32_t proxy_link_ans_send(int32_t sd, int32_t result, struct iovec *iov,
			    int32_t count)
{
	proxy_link_ans_t *ans;

	ans = iov->iov_base;

	// 首段含操作专用字段，当前不设置额外标志。
	ans->header_len = iov->iov_len;
	ans->flags = 0;
	// 即使业务结果为负，仍可成功发送应答帧。
	ans->result = result;
	ans->data_len = iov_length(iov + 1, count - 1);

	// 此返回值仅描述传输结果。
	return proxy_link_send(sd, iov, count);
}

// 等待完整应答，使用调用方事先准备的固定容量。
int32_t proxy_link_ans_recv(int32_t sd, struct iovec *iov, int32_t count)
{
	proxy_link_ans_t *ans;
	int32_t err, len, total;

	// 暂存首段容量，先接收包含结果和各段长度的公共头。
	len = iov->iov_len;
	iov->iov_len = sizeof(proxy_link_ans_t);
	err = proxy_link_recv(sd, iov, 1);
	if (err <= 0) {
		// 请求已经发出，尚未收到应答就断开也要返回断管错误。
		if (err == 0) {
			return proxy_log(LOG_ERR, EPIPE,
					 "Connection closed while waiting for "
					 "an answer");
		}
		return err;
	}
	total = err;

	ans = iov->iov_base;

	// 只有携带数据的应答才检查第二段。
	if (ans->data_len > 0) {
		// 缺少数据槽或容量不足时直接失败，不为应答另行分配。
		if ((count == 1) || (iov[1].iov_len < ans->data_len)) {
			return proxy_log(LOG_ERR, ENOBUFS,
					 "Answer data is too long");
		}
		// 限定接收长度，保留下一帧的字节。
		iov[1].iov_len = ans->data_len;
	} else {
		// 空载荷只需考虑头部。
		count = 1;
	}

	// 操作专用应答字段紧跟公共头。
	if (ans->header_len > sizeof(proxy_link_ans_t)) {
		// 首段容量必须容纳对端声明的整个头。
		if (len < ans->header_len) {
			return proxy_log(LOG_ERR, ENOBUFS,
					 "Answer is too long");
		}
		// 移过已经收到的公共头，剩余区域接收专用字段。
		iov->iov_base = (char *)iov->iov_base + sizeof(proxy_link_ans_t);
		iov->iov_len = ans->header_len - sizeof(proxy_link_ans_t);
	} else {
		// 没有专用字段时直接转向数据段。
		iov++;
		count--;
		// 只有公共头的应答至此已经完整。
		if (count == 0) {
			return total;
		}
	}

	// 读取剩余部分，未收齐时不能使用本帧作为完整应答。
	err = proxy_link_recv(sd, iov, count);
	if (err <= 0) {
		// 两次读取之间断开也按残缺应答上报。
		if (err == 0) {
			return proxy_log(LOG_ERR, EPIPE, "Partial read");
		}
		return err;
	}

	// 成功返回全帧字节数，业务结果仍在应答头中。
	return total + err;
}

// 在同一描述符上同步完成一次请求和应答交换。
int32_t proxy_link_request(int32_t sd, int32_t op, struct iovec *req_iov,
			   int32_t req_count, struct iovec *ans_iov,
			   int32_t ans_count)
{
	int32_t err;

	// 发送阶段失败就返回，避免等待无法确认的应答。
	err = proxy_link_req_send(sd, op, req_iov, req_count);
	if (err < 0) {
		return err;
	}

	// 客户端的 proxy_check 在传输失败时断开连接，否则取应答头中的操作结果。
	return proxy_link_ans_recv(sd, ans_iov, ans_count);
}
